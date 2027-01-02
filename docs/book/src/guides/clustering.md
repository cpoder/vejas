# Cluster & zero-downtime

Run N instances of the runtime against the same bus. There is no
coordinator to install and no quorum to configure — **the bus is the
coordination** (ADR-0020). Turn it on with one variable:

```
VEJAS_CLUSTER=1
```

The bus is then what must not be lost: on a cluster of three NATS servers, set
[`VEJAS_REPLICAS=3`](#a-bus-of-three-servers) as well.

To start a new runtime while the former one still runs, as in a deploy that
overlaps, set `VEJAS_CLUSTER=1` on both.

The instances of one deployment share its stream and its subject root; two
deployments on one bus each have their own of both
([SUBJECTS.md](https://github.com/cpoder/vejas/blob/master/docs/SUBJECTS.md#two-deployments-on-one-bus)).

## What scales, and what stays single

| Unit | In a cluster | Why |
|---|---|---|
| Flows, sinks | **All N run** — a shared JetStream durable load-balances | Competing consumers: each message goes to exactly one instance. While a system is down, each instance of its sink [holds](../concepts/connectors.md#while-its-system-is-down-a-sink-holds) what it has in hand, and `/topology` on that instance says so |
| `http-in` | **All N run** behind your load balancer | Each has its own listener; ingestion is stateless |
| Singleton sources (`interval`, `poll`, `exec`, `stream`, `mqtt`) | **Exactly one runs** | N timers/getters would produce N× the events |
| Detect units without state (a filter, a threshold) | **All N run** on a shared durable | Competing consumers, as for flows |
| Detect units with state (`->`, windows, joins, timers) | **Exactly one runs**, under a lease | N instances would each see part of the events and lose matches |

A [folder of files](files.md) is one that all the instances mount: on a folder of
each machine's own, `file-out` spreads its files over the machines, and
`file-poll` looks at the one of the machine that has its turn.

A singleton source takes a **lease** in a JetStream KV bucket
(`<stream>_LEASES`) before it runs:

- **acquire** = atomic create-if-absent — exactly one instance wins.
- **renew** = compare-and-set — a paused leader that wakes with a stale
  revision stands down (fencing: two instances never *keep* running the
  same unit).
- **release** = delete on graceful shutdown — instant handoff.
- **failover** = the bucket's TTL (`VEJAS_LEASE_TTL_SECS`, default 10 s)
  ages a crashed leader's lease out; a stand-by acquires. A key that the bus
  still keeps though nobody has renewed it for a TTL is taken over three
  seconds later.

The bucket keeps the TTL of the instance that made it, and every instance
renews at that pace. The standalone IBM MQ and AMQP connectors take their
source's lease in the same bucket, the same way. The log says
`lease acquired`, `lease released`, `lease lost` (the instance stops the
unit and stands by again; the line says whether the key aged out, that
another instance wrote it, what the bus answered, or that no renewal came
back in time) and `lease renewed late` (a renewal came back more than half
the TTL after the one before it: the instance stalled, or the bus was slow,
and it came close to losing it). A renewal refused because another instance
wrote the key, or the key aged out, loses the lease at once. After any other
error it is tried again every second. An instance whose renewals stop coming
back, or keep failing, counts its lease lost a fifth of the TTL before its key
could age out, 8 s after the last renewal that was stored at the default TTL,
error or not: cut off from the bus, it is told to stop before another instance
can take the unit. What an `exec` command prints after that is not published.
What it had already handed to the network may still reach the bus once the link
is back, after what the new holder published. A message whose id the bus holds
is dropped. A former state of a record that an API gives, or of a file that was
replaced, has an id of its own and can so come after the newer one. These
sources give no `Vejas-Time`: only a time that the record itself holds says which
is newer. The [`sql-poll`](rows-of-a-table.md#once) source orders the two itself,
for rows whose statement returns their primary key.
A machine that is paused whole for longer than the TTL (a snapshot of a virtual
machine with its memory, a laptop that sleeps) does not know that time went by:
as it goes on, it can run its units beside their new holders for up to a third
of the TTL, until its next renewal is refused. What both publish carries the
same id where the source gives one (a tick, a file, a row, a Kafka record).
A renewal goes out once the one before it is back, so on a bus that answers
every write late, each answer must come back within about 0.4 TTL, 4 s at the
default. Past that an instance loses its lease though its writes land, and the unit moves:
raise the TTL on such a bus. A TTL under 4 s leaves too short a margin, and
the log says so once. The bucket's TTL is read as an instance starts: to change
it, stop every instance, edit the bucket
(`nats kv edit <stream>_LEASES --ttl 30s`), and start them again. Restarted one
after the other, some would take over after the former TTL.

Without `VEJAS_CLUSTER`, a singleton source runs on through an outage of the
bus. It takes its lease again once the bus answers, and stops and stands by
only if another instance holds the key by then, as during a rolling deploy,
or one with the same `VEJAS_INSTANCE`, which it tells by the writes of the
key. When the bus comes back without what it held, its store new, the source
starts again. In a cluster the source stops when its lease counts as lost. An `exec` command
is then killed: the lines it had printed are published if the bus takes them
within the time of the stop, and counted in the log otherwise. What it had
taken and not printed yet is
[lost unless it prints it again](../connectors/exec.md#the-lines-of-a-source).
Detect units with state, `kafka-in` and the standalone connectors stop in
both cases.

A unit stops when its driver returns, and a driver blocked inside a call
returns when the call does: `http-poll` within 30 s (its HTTP timeout), the
IBM MQ and AMQP sources within their get's wait, 3 s by default
(`VEJAS_MQ_WAIT_SECS`, `VEJAS_AMQP_WAIT_SECS`). An instance that lost its
lease may so finish one call while another instance runs the unit: one more
poll, published if the bus takes it, or two readers on a queue for one get,
which can change the order of its messages and duplicates none, since a
source publishes a message before it takes it off the queue. A
[`file-poll`](files.md#once-and-when-twice) that sees another instance at work
on its folder leaves its turn, and a file that both published has one id. An AMQP source
has taken up to 64 messages, which the broker gives back once its connection
ends: frozen for longer than its lease, it holds them until it runs again,
and they come after later ones that the next holder read. These are the
bounded duplicates of ADR-0020: at-least-once stays the contract.

A detect unit with state takes a lease of its own in the same bucket, under
its full name (`detect=3Aseq` for `detect:seq`), and stands by as a
singleton does. Its holder reads a consumer named after its holding of
the key, which the next holder deletes, so an instance that stalled past
its lease takes none of the next holder's messages: see
[Detects, several runtimes](../concepts/detects.md#several-runtimes).

In a cluster, a singleton never runs without its lease. When the bucket
cannot be opened (the bus is connected but does not answer, say), the
instance stands by, tries again every second, and says so once:
`the bucket <stream>_LEASES cannot be opened (…); in a cluster a singleton
never runs without its lease`. Without `VEJAS_CLUSTER`, a single instance
runs the unit without a lease. A source says `running without it, and taking it
once the bus answers`: it then takes the key when it is free, and stops if
another instance holds it. It asks for the bucket each second, and once an hour
where its user of the bus has no right to it. A detect unit and the two bridges
say `running unleased` and take no lease until they start again. After a lost
lease the two bridges stand by again rather than exit. When the bucket is
deleted while no instance holds a unit's key, the instance that stands by says
`the bucket <stream>_LEASES is gone, so no instance can take the lease: it is
made again`, makes it again, and takes the key.

## Rolling a deploy with no loss

Because every publish is confirmed by JetStream **before** the source acks
its input, a killed instance loses nothing — the message redelivers to a
survivor, as long as the stream keeps it ([its limits](observability.md#what-waits-near-the-streams-limits)). When the server that leads a stream dies, the stream has no leader
until another is elected: an emit or an alert for it is tried again until the
stream has stored it.

- Instance `kill -9` under load: **20 000/20 000, zero loss** — measured at
  two instances and again at **three** (`bench/cluster.sh 3 20000`,
  2026-09-22): everything delivered, the singleton timer ticked once per
  second and not three times, and the two survivors shared the rest of the
  work between them.
- Singleton failover at the default TTL of 10 s: **2.3 s graceful** (4.2 s
  at worst), 9 s crash (7.5 to 14.7 s, while the dead holder's key ages
  out). Measured twice with `LEASE_TTL=10 e2e/lease-handoff.sh`, whose
  comment derives the bounds.

([benchmarks](../reference/benchmarks.md).) Graceful shutdown rides
`SIGTERM` (a k8s rolling restart): the lease hands off, each flow ends the
run it is in and gives back what it did not run, which another instance takes
at once, and the instance exits. It waits `VEJAS_STOP_SECS` at most (5 by
default), then names each unit still running. Give the orchestrator's own
delay (`docker stop -t`, `terminationGracePeriodSeconds`) at least 5 s more
than `VEJAS_STOP_SECS`. A second `SIGTERM` or `SIGINT` changes nothing.

A reload is for the instance that is asked: a deploy that changes files
without restarting the instances sends `POST /reload` to each of them.

**A deploy that changes what a unit reads** (a flow's `source`, a sink's
`SUBJECT`, the `.from()`s of a detect unit without state). The two versions
run side by side, and each reads its own subjects: an instance never changes
what a durable reads, and makes one more for a subject that none reads
([Durable consumers](https://github.com/cpoder/vejas/blob/master/docs/SUBJECTS.md#durable-consumers)).
The new one starts after where the unit stands. The durable of the subject
that is left keeps its place: a version put back goes on from there, and so
reads what came meanwhile. On a subject that the other version read too, a
version put back reads on where that one stopped, once no instance has read
its own durable for a minute. A unit that comes back to a subject after a
month reads that month. Once you will not go back, forget the place with
`nats consumer rm`, as the log says, once no instance runs the version that reads
it. A detect unit with state deletes the durables of the version without, and
the places kept with them. A durable removed by hand is made again, at the
stream's end when another of the unit is read to the end
([Durable consumers](https://github.com/cpoder/vejas/blob/master/docs/SUBJECTS.md#durable-consumers)).
A durable made for several `.from()`s, at a unit's first start or by an earlier
release, is read only by a version that reads them all. A version
that reads fewer has a durable of its own for each, and what both versions read
is judged by both while they run side by side. The same holds for a subject
and a wildcard: while a version that reads `vx.in.a` and one that reads
`vx.in.*` run side by side, a message of `vx.in.a` is run by each. Their
emits have the same ids, so the stream keeps one when both come within its
duplicate window (two minutes by default, with `VEJAS_EMIT_IDS` on); a
sink's system gets the message twice, and a service is called by each. A new
durable starts after the part of its subject that is read the least, so
messages of a part read further are read again.

**A deploy that renames a file.** The first instance with the new name starts
where the old one stands ([durable
consumers](https://github.com/cpoder/vejas/blob/master/docs/SUBJECTS.md#durable-consumers)).
While an instance still runs the old files, its consumer stays, and both names
run what comes, each message once for each name. The last instance that takes
the new files removes the old consumer. When all of them stop at once with a
message in hand, it stays until the unit is loaded again. A deploy taken back
goes on where the new name stopped, also when the old consumer is still there.

A source keeps its place through a rename. While an instance still runs the old
file, the instance with the new name shares the work (`kafka-in`), or waits for
the lease (the other sources), as two instances of one name do. A release
before this one knows a source by its file's name alone: see [the
upgrade](upgrading.md).

**A rolling upgrade from an earlier release:** finish it before a subject
changes. An earlier release changes a unit's shared durable to its own
subject, and what comes on the other subject in between is read by nobody. An
upgraded instance that gets a message it does not read gives it back, and
starts again with a durable that reads its own.

**An upgrade to detect units under a lease.** For this upgrade, stop
every earlier runtime first, then start the upgraded ones: in a rolling
restart, an earlier runtime would read a unit's durable, which an
upgraded runtime deletes as it takes the unit's key. To go back, stop every
upgraded runtime first too: a unit whose rule was not edited since goes on
from the snapshot that the earlier release stored, which the upgraded
runtime keeps. See
[Detects, several runtimes](../concepts/detects.md#several-runtimes).

**A deploy that changes the proposal queue.** While a deploy rolls, the
instances of two releases share one queue, and only the newer one keeps
what its release adds. When a release changes how the queue is read,
bounded or decided, as the one that bounds it does (ADR-0045 point 8), let
the cluster upgrade fully before anyone decides again: pause the agent and
the decisions until every instance runs it. Until then an older instance
leaves `GET /proposals` open in governed mode, and admits submissions with
neither the cap nor the room kept for decisions, so it can fill the
bucket and leave the newer instances unable to record a decision. It also
decides without a compare-and-set, and its events carry the whole record.

## Values of each machine

Each machine has its own [file of the environment](two-machines.md), and none
is written through the cluster. Compare `vejas_environment_info{name,digest}`
in the `/metrics` of the machines: one digest means that they give the same
values.

## Changing meaning across the cluster

In cluster mode a local file write is **refused** (`409`) — a split where
one instance fixed a rule and the others did not is the worst failure for a
business surface. Change flows through GitOps, or through a **version** that
publishes cluster-wide and every instance converges on in **20 ms,
lossless** ([change safely](change-safely.md)): each flow ends the run it is
in and gives back what it did not run, which the new version takes at once,
in its order.

## Scaling past one getter

A singleton source is single by *correctness*, not capacity. When one
getter is a bottleneck, **partition**: one manifest per key range (e.g. one
Kafka consumer per partition set, each its own offset key). Ordered by
default; throughput is a choice you make on purpose.

## Clocks

Keep the time of every host by NTP. A mark of
[`remember`](../reference/vejascript.md) carries the hour of the host that wrote
it, and is read by the hour of the host that asks: a window shorter than the
difference between two hosts holds nothing for the one that is ahead. A timer
of a rule that moves to a host that is behind is silent for that difference.
The queue of proposals reads a record's age by the host's clock too: a runtime
says at start when its own is 2 s or more from the bus's.

## Behind a load balancer

With two instances behind a load balancer, the balancer asks each of them
`GET /readyz` and sends requests to those that answer `200`. Ask it on the port
that requests are sent to: an `http-in`'s own port for events, the runtime's
(`VEJAS_HTTP_ADDR`) for the `/api/…` routes, the panel and `/mcp`. `/healthz`
says that the process is alive, which is what an orchestrator restarts on;
it does not say that the instance can take a request.

| `/readyz` answers | when |
|---|---|
| `200 ready` | the instance takes requests |
| `503 not ready: starting` | its units are not loaded yet |
| `503 not ready: stopping` | a stop was asked |
| `503 not ready: the bus is not reached` | its connection to the bus is down |
| `503 not ready: the bus does not answer` | the server it is connected to gives nothing back within a second: a server that is frozen, a machine that is gone |
| `503 not ready: the published versions are not read yet` | in a cluster, after a start: no flow runs on this instance, and its `/api` routes take no request, before it has read them from the bus |
| `503 not ready: the bus has no leader` | in a cluster: the JetStream API, which answered before, has given no good answer for 10 s, as on a machine that is cut from the others. An election of a few seconds changes nothing |

An `http-in` gives the same answers in JSON: `{"ok":true}`, or
`{"error":"not ready: stopping"}`. The bus is asked once a second at most,
whatever asks `/readyz`. A read token does not close it. In a cluster
(`VEJAS_CLUSTER`), `/readyz` also asks the JetStream API for the account's
information (`$JS.API.INFO`), every two seconds at most and only while somebody
asks `/readyz`, with one second to answer. A NATS user with a list of
permissions needs that subject: without it, `/readyz` does not see that a
machine is cut from the others.

`/readyz` speaks of this instance alone. What all the instances share is not in
it: a stream that elects its leader, a full disk, a store that refuses. A
balancer whose instances all answered `503` would refuse at once what a wait of
two seconds serves. A cluster that has had no leader for 10 s is the exception:
every instance says it. For the deployment, look at `/metrics`
(`vejas_bus_connected` among them) and `/topology`.

On [a bus of three servers](#a-bus-of-three-servers), an instance whose server
is killed goes over to another at once, and is not ready for that moment alone.
The others it knows from `NATS_URL` and from the servers themselves: ten
seconds after it connected, then once a minute, later every ten minutes, it
opens a second connection, reads which servers the cluster has, and closes it.
One whose server is frozen, or whose machine is gone without closing the
connection, answers `503` within 2 s and until it has gone over, about half a
minute later. The other instances stay ready, and streams that elect new
leaders change no answer.

Two instances on one machine, their `http-in` ports 8787 and 8788, behind
Caddy on 8080. This is the `Caddyfile`:

```
:8080 {
	reverse_proxy 127.0.0.1:8787 127.0.0.1:8788 {
		health_uri /readyz
		health_interval 1s
		lb_try_duration 5s
	}
}
```

```sh
caddy run --config Caddyfile
```

On two machines, give their two addresses in place of these.
`health_interval` is how often Caddy asks, and `lb_try_duration` how long a
request waits for an instance when none is ready.

On the runtime's port, every request then comes from the balancer's address, and
one address has a share alone of the connections and of the requests in flight.
Set `VEJAS_HTTP_MAX_CONNECTIONS_PER_ADDRESS=0` on each instance, and let the
balancer bound its clients. An instance whose request slots are all taken
(`VEJAS_HTTP_MAX_INFLIGHT`) answers `503` to `/readyz` as to anything else.

So that a deploy refuses no request, a stop has to be seen before it begins.
Set `VEJAS_DRAIN_SECS` on each instance to a little more than the balancer
takes to notice, which is its interval times the failures it waits for: 1 s
here.

```sh
export VEJAS_DRAIN_SECS=3
```

At `SIGTERM`, `/readyz` answers `503` at once, the instance serves and runs as
before for that time, and then it stops. A second `SIGTERM` ends the wait. Give
the orchestrator longer than the drain and `VEJAS_STOP_SECS` (5) together, with
5 s to spare: `docker stop -t 15`, `stop_grace_period: 15s` in a Compose file,
`terminationGracePeriodSeconds: 15` in Kubernetes. Stop one instance, start it,
wait for its `200`, then do the next.

A connection that is open is not drained: a client that goes to an instance
directly, past the balancer, is cut at the stop.

## A bus of three servers

A NATS cluster of three servers with JetStream goes on when one of them is
lost, its disk included, when what it holds has three copies. [Three
machines](three-machines.md) makes such a cluster with `vejas-runtime cluster`.
By hand, in order:

1. Give every runtime the three of them:
   `NATS_URL=nats://a:4222,nats://b:4222,nats://c:4222`. With one name, a
   runtime starts only if that server is up.
2. Set `VEJAS_REPLICAS=3` on every instance and on the standalone bridges, and
   have the three servers up at the first start. Every stream, bucket and store
   is then made with three copies, those made at their first use too. Each
   copy takes its disk: three times that of one.

   The values are 1, 3 and 5. An even number is refused: two copies stop as
   soon as one does, and four as soon as three do.

   What cannot be made with that many is not made with fewer. The log says why,
   and the runtime asks again. A NATS server before 2.12 can refuse to make one
   while one of the three is down.
3. On a bus that Vejas already uses, nothing is raised by itself: a stream,
   bucket or store that is there keeps the copies it has, and the start names
   those of the deployment that have fewer. Raise them. On a bus that is
   Vejas's alone:

   ```sh
   for s in $(nats -s "$NATS_URL" stream ls --all --names); do
     nats -s "$NATS_URL" stream edit "$s" --replicas 3 --force
   done
   ```

   Run it in a terminal: the `nats` command asks before it edits the stream of
   a bucket, and the answer is `y`. Wait until `nats stream info` shows the
   three replicas of each one current, then two minutes more, before you stop
   a server.
4. Give each server a `max_file_store`, the same on the three, and the streams
   limits below it (`VEJAS_STREAM_MAX_BYTES` for that of the messages). A server
   that is past its limit follows no stream any more, not even a purge
   ([nats-server 9047](https://github.com/nats-io/nats-server/issues/9047)). A
   limit that is written can be raised while the server runs, not lowered. A
   stream with a limit in bytes keeps that room on its server, whether it is full
   or not: leave room for the other streams.
5. What a lost server costs. Units go on after about 10 s when one server is
   lost. It takes about half a minute when that server is the one a runtime was
   connected to and its machine vanished without closing the connection. With
   two servers lost nothing goes on until one of them is back. A message whose
   runs all fall in an outage is a dead letter, to
   [replay](dlq-replay.md).
