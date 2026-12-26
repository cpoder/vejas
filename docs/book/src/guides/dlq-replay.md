# Handle failures: DLQ & replay

The delivery contract ends in one of two places: the message is processed,
or it is **parked with a verdict** — never silently dropped (ADR-0015).

## How a message dies

A flow error → redelivery (after `VEJAS_ACK_WAIT_SECS`) → up to 5 attempts
→ the dead-letter queue. Unparseable input (bad JSON) is direct poison —
no pointless retries. The dead letter lands on `vxdlq.<unit>`, the unit that
gave up on it, wrapped in a **death envelope**: original subject and
payload, error, attempt count,
timestamps, and the **flow version** that killed it (ADR-0021) — so a
post-mortem knows *which* logic failed, even after a promote. The envelope
also keeps the `traceparent` of the event, and a replay continues that
trace (see [observability](observability.md)).

While a system is down, a flow that calls it and a sink that delivers to it
make no dead letter of the message: they **hold** it until the system answers
([Composing services](../concepts/composition.md#while-a-system-is-down-the-hold),
[Connectors](../concepts/connectors.md#while-its-system-is-down-a-sink-holds)).
A sink's message is a dead letter when its system refuses it for what it is
(a 400), when the system answers it an error and takes the message after it,
or when a person releases it.

An emit the stream refuses to store (a stream full that discards new
messages, a full disk, no leader in a cluster) fails its run the same way. A
refusal no delivery changes, a message over the stream's own size limit or
over the server's `max_payload`, is a dead letter at the first delivery.

Some emits get no answer at all, as on a subject that the runtime's bus user
may not publish on. Their message comes back, runs alone from then on, and at
its fifth run it is a dead letter: `its emits were never confirmed: …`.
When that letter is not stored either, the bus is what does not answer, and
the message comes back.

A flow counts the runs of a message, not its deliveries: a message given back
by a reload or a stop was delivered and never ran. A message that comes back
gets a mark before its run, in the bucket `<stream>_RUNS`, kept 7 days at
most: how many runs of it began. The mark goes once the message is
acknowledged. The five tries, `ATTEMPTS`, the delivery a `catch` waits for and
the letter's `attempts` go by that count. After five runs marked, with the
message still there, the flow writes its letter without running it:
`at least 5 runs of it began, and the last did not end: the process stopped, or
was stopped, during it, or its instance lost the bus: look for its output before
you replay it`. This is what becomes of a message whose run ends the process,
for want of memory for instance. The run of a first delivery is marked only when
it fails, so the process may stop six times on one message before it is a
letter. A flow that takes one message at a time across instances waits
meanwhile, as the message comes back first and runs alone. Any other flow goes
on with the messages behind, and runs it again, alone, when it comes back after
its ack wait. The other flows run. A run that a stop cuts
(`VEJAS_STOP_SECS`) began, and counts. A message held while a system is down
counts no run for its hold. A message that is in the middle of its run when
another one ends the process counts that run too; its letter can be replayed.
When the bucket does not answer, or refuses, the message waits 2 s at most for
it, and the bucket is then left alone for 30 s: messages run and are counted by
their deliveries meanwhile. A NATS user with a list of permissions needs
`$KV.<stream>_RUNS.>` and `$JS.API.*` on `KV_<stream>_RUNS`. Sinks count
deliveries.

A run that fails without returning an error starts the flow again a second
later (ADR-0015, Amendment E), and the message comes back at once, behind
the runs of its round that were not settled. The flow then runs that
message once more, alone: the runs before it in its round are settled
first, their emits stored and their messages acked, and its own run is
settled as soon as it ends. A second failure on it makes it a dead letter at
its next delivery, with `attempts: 2` and `the flow panicked on it 2 times`
in its error, and the flow goes on with the next message. The flow knows a
message by its stream sequence and the time the stream stored it, so a
stream made again inherits no failure, and it counts up to 16 failing
messages at a time, each on its own. Every letter of a flow carries a fixed
`Nats-Msg-Id`, made of the consumer that gave the message (named after the
flow), the version and the message's stream, sequence and stored time, so that a runtime stopped between a letter and its
ack writes no second one within the queue's duplicate window (2 minutes). So
does every letter of a sink, whose id names the unit and the message. A letter
that was replayed or discarded within the window is written again if its
message comes back. The flow keeps
the messages it panicked on in memory: a new version, a reload of the flow, or a restart
of the runtime gives each two tries of its own. `last_error` says when a
message became a letter, and `vejas_flow_panics_total` on `/metrics` counts
these failures, each one a restart.

Three dead letters of this kind in a row, with no run passing since the
first, point at the flow or at a service it calls more than at the
messages. The flow then writes no fourth letter. It holds the fourth
message, unacked, and takes no message behind it: its status is `held`,
and `last_error` says that the last three messages failed in a row. `held`
is published on `<root>.flow.events` with `service` null and `in_a_row`,
and `vejas_flow_held{unit,service=""}` is 1 until the hold ends, as for a
hold on a system that is down. Fix the cause, then reload the flow, which
gives the message two tries of its own (`stopped` is published). Or release
the hold (`POST /hold/release` with `{"unit": "flow:name"}`): the message
becomes a dead letter and the flow goes on (`released`). A detect unit in
the same case waits at the message, status `waiting`, until a reload, and
says so the same way. `vejas_breaker_trips_total` counts these stops, and
the count starts again at each run that passes.

With several instances, each counts its own letters: up to three per
instance are written, and the messages behind a held one go back to the
bus, where another instance can run them. When the instance that holds a
message stops, another one gets it, at once after a clean stop, after its
ack wait otherwise, gives it two tries of its own and makes it a dead
letter if both fail, with no release.

A message run again this way is redelivered like any other, and so are the
runs of its round that were not settled: what a run did before the failure
may be done again, its calls (`invoke`) and what they wrote. Its emits
leave only once its run is settled, so a run that fails sends none of them.
A run that fails as it is settled, after they were stored, sends them
again; an emit sent again as it was carries the same id, and the stream
drops it within its duplicate window (ADR-0043).

A detect unit's engine has taken a message in once it ran: delivered again,
it would count twice. So its message is acked, and an alert a stream refuses
is a dead letter of its own, marked `"emit": true`, whose subject is where the
alert was going. When an alert is too large for the server, none of that
run's alerts leave, and each is a dead letter. A payload too large for a
letter is cut to fit, and the letter says so (`"cut": true`): it can be read,
not replayed.

### When the stream lets go first

A message that a unit gives back to the bus, and that the stream would let go of
before the bus gives it again, is a dead letter. This applies to a flow's failed
run, to a run whose emit the stream refused and to the message of a sink that
does not hold, at once, whatever the number of attempts. The letter's error ends
with `the stream lets go of it before its next run`, or `before its next
delivery` for a sink.

When the bus gives a message again is an estimate. The bus does so at the unit's
next request for messages, once the wait is over, so after what the unit takes
meanwhile. The runtime counts the wait, plus the time of one message for each
of the messages that the bus holds behind it when it fails, up to what the unit takes at once: a
sink what it has in hand, a flow two rounds, one message for a flow that takes
one at a time. The time of one message is the longer of what this one took and
the mean of the round so far; for a sink that delivers in batches, it is the
batch's time divided by its messages. A unit that is up to date has nothing
behind, and only the wait counts.

The runtime then goes by what the stream says of itself, at most once a second:

- it holds the message no more;
- its age limit (`VEJAS_STREAM_MAX_AGE_SECS`) ends before the message comes
  again;
- a limit in messages or in bytes is reached to a tenth, and what the message
  has left is at most twice the time until it comes again: the time to fill the
  room at the pace the stream filled so far, plus the time between the first
  message it holds and this one. A stream that discards new messages lets go of
  nothing for these limits. This stays an estimate: with a limit in messages or
  in bytes, a burst can still take a message before its next run.

A flow or a sink that stops gives back what it took and did not run or send. What
the stream holds no more, or lets go of within a second, nobody would be given:
it is a dead letter, whose error says `the unit stopped before its run: the
stream holds it no more`, or `before it was sent` for a sink. When the stream or
the bus does not answer, or does not take the letter, the messages are given
back. What ages out while no runtime runs is not looked at.

A message in hand of a runtime that is killed, and one whose batch the bus did
not confirm, are given again only if the stream still holds them.

## When the queue refuses a letter

A flow that the queue refuses a letter keeps the message in hand: in progress
on the bus, not run again, and given to no other instance. It goes on with the
messages behind. The letters that wait are tried again after 1 s, first to
last, then 2, 4 and so on up to 30 s while the queue takes none. One that it
refuses alone, for its size, stops none of the others. Once a letter is written
its message is acked, and its trace gets a hop with `vejas.dlq`. Its run counts
as failed once.

The flow keeps 64 messages or 16 MB at most. At that bound it asks for no more
messages until the queue takes a letter. While letters wait, `last_error` says
why the oldest died, what the queue answers, when it is tried next and how many
wait, and the log says it at the first refusal, then every minute at most. A
stop of the flow or of the runtime gives the messages back: whoever reads them
next runs each once more, and writes its letter. A flow that holds writes them
meanwhile. One that calls a service that holds takes
[one message at a time](../concepts/composition.md#while-a-system-is-down-the-hold), as
any flow does after a hold: with a letter in hand it takes no new message until
that letter is written.

A detect unit keeps its letters the same way (with state), or gives the message
back for the pause (without). A sink keeps its one message in hand.

A letter is made to fit the server's limit for a message, or the queue's own
(`max_msg_size` of its stream) when that is smaller. A long error is cut
first. When the letter still does not fit it says `cut`: it is read, not
replayed. The key and headers that came with the message go if the payload is
then whole, or if they take over an eighth of the limit, then the payload keeps
its beginning.

## What a letter keeps

A letter holds the message as it came. `first_seen` is when the stream
stored it, `dead_at` when it became a letter. `carried` holds its key, time,
id and headers, as a flow reads them in `envelope` (64 headers and 16 KB at
most); a header given several times reads joined in
`carried.headers`, and `carried.repeats` holds each value. `tracestate` is
kept beside `traceparent`. A letter too large goes without its `tracestate`.

A payload that is not UTF-8 text is held whole in `payload_base64`, beside
`payload`, the text one can read. When both do not fit, `payload` keeps its
first kilobyte. When the bytes still do not fit, the letter is cut and holds
no `payload_base64`. What shows letters (`GET /dlq`, `vejas_dlq`, the panel)
leaves `payload_base64` out and says its length in `bytes`.

A payload is kept whole, for the replay, a secret it holds included. The
letter also keeps where: `masked` is `[[start, length], …]`, in characters of
`payload`, or `"whole"` past 64 places. What shows the letter masks it with
the values known by then, then takes what those places hold out of its payload
and of what it carried beside it, so that a secret rotated since stays hidden
there. A letter written by an earlier version has no `masked`.

## Seeing and replaying

- Panel: the **To review** page; API: `GET /dlq`; agent: `vejas_dlq`. The list
  holds the newest 200 letters, and `letters` beside it says how many the queue
  holds; the page says it too, before it acts on all of them.
- A replay or a purge of a unit's letters, or of all, takes `up_to`, a
  sequence: a letter after it stays. The panel sends the newest sequence of the
  list it shows, so a letter that came since waits to be seen.
- Replay is **explicit** — `POST /dlq/replay` (`vejas_dlq_replay`), never
  automatic: if the logic was wrong, replaying before fixing just kills the
  message again. Purge (`/dlq/purge`) is equally explicit. Both are recorded
  in `<stream>_AUDIT` with the actor and the count; a replay's record says in
  `died_under` how many of its letters died under each version, for those that
  have one (a sink's letter has none).
- A replay of several letters, and a purge that takes them one by one (a unit
  whose letters share a subject with another's), write two records: one with
  `"state": "begun"` and `letters`, how many were chosen, before the first
  letter, and one with `"state": "done"` and `count` at the end. A runtime that
  is told to stop ends the replay at the letter it is at: the record says
  `done` with what was sent, the answer says in `left` how many it did not
  take, and they stay. A `begun` with no `done` after it is a runtime that was
  killed, or that lost the bus: what it sent is no longer in the queue, and the
  rest still is, so compare `letters` with what the queue holds.
- A request names its letters with exactly one of `{"seq": 5}` (one letter),
  `{"unit": "flow:orders"}` (a unit's) or `{"all": true}`. Anything else is
  refused: 400 on the routes, an error from the tools.
- A replay is the same event. The flow reads the same `envelope.id` as at the
  first delivery, along with the key, the time, each header and the bytes. It
  is published under an id of the letter's own, so the stream keeps one of
  two replays of a letter sent within its duplicate window: the second one
  answers that another replay has just sent it. If a letter was sent again
  and could not be removed, `errors` says so: discard it, as a second replay
  would run it twice.
- A replay goes back on the original subject **for the unit whose letter it
  is** (`Vejas-Replay-For`): the other consumers of that subject, which
  handled the event the first time, do not run it again. It names the
  message that died (`Vejas-Replay-Of`), so the panel and the trace read the
  letter and its replays as one event. A letter that no unit would take
  stays, and the answer's `errors` says why: its unit is no longer declared,
  or no longer reads that subject. The letter of a unit whose file was renamed
  goes to it under its new name, also when a new file has the former name
  since. When several units had that name in turn, it goes to the one that had
  it when the message died.
  An `emit` letter goes back on its subject for every reader, since no reader
  has had it.
- Several letters go back in the order their events first came on the bus,
  whatever order they died in, so a flow that takes its messages one by one
  runs them in that order. The `emit` letters come after.
- In [governed mode](governed-mode.md) both are human acts: `vejas_dlq_replay`
  and `vejas_dlq_purge` are refused, and the HTTP routes want the
  `X-Approval-Token` header, which the panel sends.

## Being told

Each dead letter is announced on `vx.dlq.events`, an ordinary subject, so what
happens next is a flow or a sink like any other:

```json
{"transition": "dead-lettered", "ts": 1793980000, "unit": "flow:orders",
 "subject": "vx.orders.in", "attempts": 5, "version": "d5768a2de6e8cbb0",
 "count": 1, "trace_id": "4bf92f3577b34da6a3ce929d0e0e4736"}
```

- **Metadata only.** The payload and the error text stay in the DLQ: a dead
  letter is untrusted content, and this event is what wakes a person or an
  agent. Read the letter with `vejas_dlq`. `trace_id` is the trace of the
  last letter the event stands for, and the event travels in that trace.
- **One event per unit per window** (`VEJAS_DLQ_EVENT_SECS`, 60 s). The first
  letter is news at once; `count` says how many letters the next event stands
  for, so a burst wakes a reader once and loses nothing. Each instance of a
  cluster keeps its own window.
- **It cannot feed itself.** A reader of these events that keeps failing
  dead-letters them, and those letters are not announced.
- An event that could not be published counts again, and is tried 5 s later.
  At a stop, the runtime publishes what its windows still hold.

The queue keeps its last 100,000 letters and drops the oldest past that. The
runtime looks at it every 30 s and says two things on the same subject:

```json
{"transition": "filling", "ts": 1793980000, "letters": 80000, "limit": 100000}
{"transition": "dropped", "ts": 1793990000, "count": 120, "letters": 100000, "limit": 100000}
```

`filling` comes at 80 % of the bound, in letters or in bytes, and again only
after the queue went under 70 %. `dropped` counts the letters a full queue
dropped since it was last said, at most every ten minutes; letters that a purge
or a replay of this runtime took away are not counted. Each has a
`Nats-Msg-Id`, so that several instances leave one `filling` on the stream. An
instance that starts later says it again while the queue is over 80 %.

A stream with a limit of age or size lets go of messages whether a unit read
them or not. The runtime [says it](observability.md#what-waits-near-the-streams-limits)
on the same subject, before and after:

```json
{"transition": "waiting", "ts": 1794000000, "unit": "flow:orders", "since": "2026-12-18T08:01:00Z", "gone_at": "2026-12-25T08:01:00Z"}
{"transition": "let_go", "ts": 1794600000, "unit": "flow:orders", "from": "2026-12-18T08:01:00Z", "to": "2026-12-18T09:30:00Z"}
```

[`dlq_webhook.vjs.example`](https://github.com/cpoder/vejas/blob/master/docs/examples/dlq_webhook.vjs.example)
posts the event to a URL: a chat channel, or a runner that starts your agent
with its own credential, `VEJAS_AGENT_TOKEN`, alone. Do not start an agent from an `exec-*` connector:
the runtime's credentials are out of a child's environment, but it runs as the
runtime's user and reaches the same bus, far more than a proposal needs.

## The loop that makes it self-healing

1. A message dies; the envelope carries version `v3`, and `vx.dlq.events` says
   so.
2. An agent reads `vejas_dlq`, drafts a candidate flow, proves it: replay
   yesterday's real traffic through it
   ([time-travel](change-safely.md)), watch it shadow live traffic
   (canary).
3. In governed mode it *proposes* with that evidence; you approve — the
   promote fans out cluster-wide in 20 ms.
4. Replay from the panel, or `vejas_dlq_replay` outside governed mode — the
   dead messages pass under the new version, and their envelopes record the
   transition.

The human owns exactly one step: the meaning.
