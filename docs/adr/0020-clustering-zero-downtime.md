# 0020 — Clustering and zero-downtime, the NATS-native way

- Status: Accepted
- Date: 2026-08-23

## Validated on the bench (before the build)

`bench/cluster.sh` measured the taxonomy directly, and it holds:

- **Competing-safe is free and lossless.** Two instances on the same durables,
  `kill -9` one at 1.5s under load → **20000/20000 processed, zero duplicates,
  zero loss**; the survivor takes over the whole stream.
- **The flow unavailability window is `ack_wait`, not the crash.** In-flight
  un-acked messages of a killed instance only redeliver after `ack_wait`: the
  30s default drains in ~31.5s, `VEJAS_ACK_WAIT_SECS=1` drains the same scenario
  in ~2.1–2.5s at 8–9.6k/s aggregated. This is why the deployment note below
  recommends a low ack-wait in a cluster.
- **Singleton duplication is real and measured.** Two instances running a 1s
  timer produced ~16 ticks in 8s vs the ~8 expected — the concrete case the KV
  lease closes.

## Context

The runtime is single-instance today: one process supervises every flow and
every connector. That is fine for a demo and for a small deployment, but "I can
run this in production" means *more than one* — for throughput, for rolling
deploys without a gap, for surviving a lost node. This is exactly the kind of
capability that is expensive to copy, so it is where we should invest.

The instinct from most stacks is a coordination service — a sticky leader, a
Zookeeper/etcd quorum, consistent-hash routing. Varpulis, for instance, runs
three sticky coordinators. We should not import that machinery, for the same
reason we run no Redis and no Postgres: **NATS is the only infrastructure
dependency (ADR-0002)**, and JetStream already *is* a replicated, consistent
log with a Key-Value store on top. The coordination we need is mostly already
done by the bus; the design is about naming the small part that isn't.

The key observation: **most of the runtime is already horizontally scalable and
we have not been using it.** A flow consumes through a *durable pull consumer*
keyed by the flow's name. JetStream delivers each message on a durable to exactly
one of its pull subscribers. So N runtime instances binding the *same* durable is
a competing-consumer group for free — no code, no router, no stickiness. The same
is true of every sink (also a durable pull consumer). What is *not* automatically
safe is a **singleton source**: a timer, a poller, an inbound registration. Run
that on all N instances and you get N× the polls, N× the publishes.

So clustering reduces to a taxonomy and one small mechanism.

## Decision (proposed)

Classify every supervised unit into one of three regimes, and add leader-election
only for the third.

### 1. Competing-safe — free horizontal scale (no new code)

Flows (`supervise_vjs`) and sinks (`run_sink`) are durable pull consumers. N
instances with the same `VEJAS_ROOT` bind the same durables and JetStream
load-balances messages across them. Throughput scales with instances; a lost
instance's in-flight (un-acked) messages redeliver to the survivors
(at-least-once, ADR-0002). This already works — the task is to *prove* it (the
multi-instance bench) and document it, not to build it.

One unit in this regime needs a **one-line** change: the RPC responder
(`exec-rpc`, `rpc:exec`) today subscribes with a plain core subscription
(`nc.subscribe`), so N instances would each answer every request — duplicate
replies. It must join a NATS **queue group** (`nc.queue_subscribe(subject,
"vejas")`) so exactly one instance answers each request, load-shared across the
group. That is competing-safe like the durables, not a singleton — no lease, each
instance keeps its own child process (e.g. its own SAP logon).

### 2. LB-safe — run everywhere behind a load balancer

`http-in` (webhook), the synchronous `/api` path, and the panel/HTTP surface are
stateless per request. Every instance runs its own listener; an external load
balancer fronts them. `http-in` binds its own port on its own node, so there is
no bind conflict in a real (multi-node) cluster. No lease needed.

### 3. Singleton — exactly-one via a JetStream KV lease

A source whose trigger is **not** the bus must run on exactly one instance:
`timer` (`source:interval`), `http-poll` (`source:poll`), `oauth-poll`, the SAP
IDoc inbound registration (`idoc-server`), and `exec-source` /
`exec-stream-source`. These acquire a **lease** before running:

- A KV bucket `VEJAS_LEASES` (its own sibling root, like the DLQ and audit
  streams — ADR-0015/0018) with `max_age` = the lease TTL (e.g. 10s).
- **Acquire** with `Store::create(connector_name, instance_id)` — an atomic
  create-if-absent. Exactly one instance wins; it runs the connector. Losers
  stand by and retry.
- **Renew** with `Store::update(key, instance_id, revision)` — a compare-and-set
  on the revision, every T < TTL. Renewal keeps the value younger than `max_age`,
  so the key stays present while the leader lives.
- **Fencing** falls out of the CAS: if a paused leader (GC, slow disk) wakes and
  tries to renew with its stale revision, the `update` fails because a new leader
  already wrote a newer revision — the stale leader learns it lost and stops. Two
  instances never *keep* running the same singleton.
- **Failover on crash** (`kill -9`, no chance to release): the leader stops
  renewing, the value ages out after `max_age`, a stand-by's `create` succeeds,
  and it takes over. Bounded by the TTL.
- **Handoff on graceful shutdown** (rolling restart): the leaving leader
  `Store::delete`s its lease on the way out, so a stand-by acquires *immediately*
  — no TTL wait. This is what makes a rolling restart gap-free for singletons.

Each instance gets a unique `instance_id` at boot (hostname + pid, or a random
token) — `VEJAS_INSTANCE` overridable for tests.

**Amendment (2026-12-02): the holder's deadline** (ADR-0044 step 2). A
holder whose renewals stop coming back, error or not, counts its lease lost
a fifth of a TTL before its key could age out: 8 s after the send of its last
renewal that came back, at a TTL of 10 s. The server stored that renewal
after it went out, and the key ages out a TTL after it was stored, so a
holder cut off from the bus stops before another instance can take the unit,
as long as its unit stops within that fifth: the timer does, and a driver
blocked in a call stops when the call returns (the clustering guide says how
long). A renewal goes out once the one before it is back, so on a bus whose
answers come more than about 0.4 TTL late, a holder loses its lease though
its writes land: such a bus needs a longer TTL.

**Amendment (2026-12-10): detect units with state.** A detect unit that
keeps state (a sequence, a window, a join, a timer) is a singleton too. It
holds a key of its own, its full name escaped (`detect=3Aseq`), through
`stand_by` and `Lease::watcher`, with the holder's deadline above, and
stands by until it holds it: `/topology` says `standby`. A stateless
detect unit keeps sharing its durable, with no lease.

The CAS fences the key, and a detect unit must fence its consumer too: a
holder that stalls past its TTL and wakes would pull its next batch from
the new holder's consumer, of the same name, and both would lose matches.
Each holding of the key therefore has a name of its own,
`Lease::holding`: the revision its key was taken at, then 64 random bits
(`41-9f3a2c1b0e7d6a54`). The revision alone does not do: the bucket made
again numbers its writes from 1 again, and a holding before and one after
could have the same. The holder reads a consumer named after its holding
(`detect-seq-41-9f3a2c1b0e7d6a54`, a name no durable has) and keeps its
snapshot under an object of its holding (`detect:seq/41-9f3a2c1b0e7d6a54`):
no two holdings share a consumer or an object, whatever becomes of the
bucket. A check of the lease before each pull and each ack would leave a
window between the check and the pull, and a holder stopped there
(SIGSTOP, a long pause) would pull from the new holder's consumer when it
resumed.

Nothing is ordered by holding. A start restores the snapshot of its
program's version that stands furthest on the stream: the stream it names
first, by when the server made it, then its sequence; one that names no
stream stands lowest. Of two at the same place, the one taken last
(`vejas_taken_at`), then the one whose object's name comes last. Each
snapshot is the whole state up to where it stands, so the furthest
replays the least, and of two at one place, the one taken last holds its
timers' schedule as it was last. A snapshot carries its header in its
object's metadata too, so the choice reads one listing and the bytes of
one snapshot; one stored before this amendment carries none, and its
header is read from its bytes, as it is for metadata with a field that
does not read. An object of the unit's name that holds no snapshot is left
aside, and the log says so. Once a holder stored its first snapshot, it
deletes those of the unit that stand behind it, and those at its place
taken before it, of any version and any holding, and none past it nor at
its place taken after it, once a renewal of the key says it still holds
it (`Lease::fence`). A unit that stands still, a timer's alone or one
whose stream is quiet, then keeps one snapshot or two, not one a start.
What it deletes it listed before that renewal, so a holder that stalls
past its lease deletes none of a later holder's, of any version. It
prunes once an attempt.

As it takes the key, the holder lists every consumer of the unit (those
their metadata names, and its durable) and notes where each acked. It
makes its own, renews the key once more (`Lease::fence`), then deletes the
others. What it deletes it listed before that renewal, when no holding
after its own had made a consumer: a holder that stalls past its lease
between the renewal and the deletes deletes none of the next holder's. When
that renewal says the key is lost, the holder deletes the consumer it made
and stands by: the next holder may have listed the unit's consumers before
it came. A consumer a holder reads that goes all the same (by hand, say)
only starts its attempt again from its snapshot (#125): duplicates, never a
loss. With no snapshot of its version to restore, the holder starts after
the furthest point the unit reached on the stream as it is now: the
furthest sequence a snapshot of that stream stands for, of any version, and
the furthest a consumer of the unit acked. A unit edited to keep no state
starts its durable there too. A unit with state that cannot list the
stream's consumers (a NATS user without `$JS.API.CONSUMER.LIST.<stream>`)
fails its attempt, with why, and tries again. A stateless unit reads its
durable alone then, as before this amendment, and says so.

On a lost lease the unit feeds nothing more, settles what it fed, takes
its last snapshot and stands by again. Its consumer stays, for the next
holder to read where it got to, and that holder deletes it. On a clean
stop it releases the key after that snapshot, so the next holder starts at
once from it. A renewal that goes out past the holder's deadline counts
the lease lost, whatever its answer: past it, another instance may hold
the key, in a bucket made again where the revision the holder renews names
another's write. A unit that runs unleased deletes no consumer and no
snapshot of a holding: it may be a holder's that runs beside it.

A stand-by whose take fails while the bucket is gone, deleted while no
instance held the key, says so and opens the bucket again, which makes
it, then takes the key. A singleton source stands by through the same
code and does the same.

An instance of a release before this amendment runs a unit with state on
its durable, with no lease. Beside an upgraded instance, which deletes
that durable as it takes the key, it reads the stream again from its
start. Stop every instance of an earlier release before the first upgraded
one starts. A holder never deletes the snapshot under the unit's name
alone that names no stream: the earlier release stored it, and a runtime put
back to that release goes on from it, once every upgraded instance is
stopped. It reads again what came after that snapshot. A unit with state
whose rule was edited since finds no snapshot of its version, and reads the
stream from its start. A NATS user with a publish allow-list needs
`$JS.API.CONSUMER.LIST.<stream>` on it.

Two units whose names give one durable (`detect:pkg:x` and `detect:pkg_x`)
are not loaded when both make it, a flow with a `source` or a detect unit
with a `.from()`: a holder deletes the consumers its durable names. Nor are two
sinks, `to-erp` and `to_erp`: each would send part of the other's messages. A
unit not loaded serves no api route and no tool.

**Amendment (2026-12-24): where a detect unit with state stands.** A detect
unit with state reads its stream in order, once, from where its engine
stands: at the last message the engine took in, or that is a dead letter,
by its sequence and by when the stream stored it. Neither the server's
count of deliveries nor the consumer's acks say it. What follows from it is
in `detects/position.rs`, as functions that need no bus.

- *A delivery that never came.* A consumer numbers its deliveries, and the
  unit makes its consumer at each start, so it knows the next number. With
  another one the attempt ends: it takes a snapshot of what it holds, and the
  next one makes a consumer after it. To wait for the redelivery instead
  would feed the message behind those stored after it.
- *A copy* is a message at or before where the unit stands, stored no later
  than the last it took. It is acked and not fed.
- *A stream that lost its last messages* gives their sequences to others.
  Each start asks the stream when it stored the message at the unit's
  sequence, and so does the reader once its connection was replaced: a server
  that kept its consumers' state and lost the stream's last writes numbers
  what it delivers without a gap, and never delivers what it stores under the
  sequences it lost. When the answer is another time, or the stream ends
  before, the unit reads what was stored after the time it knows. It keeps
  its state, says so, and counts 1 in `streams_reset`.
- *Which stream it is.* A server tells a stream from another of its name by
  when it made it, and two servers of a cluster can give one stream two
  times: the stream was asked for by several requests at once, or put back
  from a backup. The message that the unit took last decides: a stream made
  before it was stored, or that holds one stored no later, is the stream that
  stored it. The snapshots of one stream keep one name, whichever server
  answers. Only where nothing says when that message was stored do two times
  say two streams.
- *A snapshot's place* is the stream it is of, by when the server made it,
  then an era, then its sequence. The era grows by one each time the unit
  goes back to a lower sequence of the same stream, so that the snapshots
  taken before do not stand further than those after. Stored times do not
  order them: the server's clock can step back. The header gains the stored
  time, the era once it is not 0, and the last message that the engine was fed
  when the unit stands past it, at a dead letter or after what the stream let
  go: silence is named after that message (ADR-0043, point 1). A header
  without them, of a release before, is read as it was: it resumes after its
  sequence.
- *What the stream let go unread* is counted in sequences, from how far the
  unit read to the stream's first message, and said. The header says how far
  that is, past the unit's last message: as it ends and once a minute, a unit
  that has fed all its reader handed over asks its consumer whether it holds
  anything more. The numbers of the last consumer do not say it at the next
  start: an ack moves its floor past what others published, a purge past what
  was not read, and the stream's age past what was given and never acked. A
  quiet unit takes a snapshot for it only once more than half of what the
  stream holds came after. While the unit runs its reader counts, from the
  last place where it had received all that was for the unit: a pull that
  waits for each message misses none, so it asks where the stream starts only
  while more waits for it than it received, at each snapshot cadence.
- *Which snapshot decides.* The furthest, of any version and any holding;
  at one place, one whose bytes are there, one of the unit's version, then
  the one taken last. When it is of the unit's version it is restored, and
  otherwise the unit starts after it. It replaces "the furthest of its
  version" above, by which a rule put back as it was restored a snapshot
  from before the edit when one was still there. A snapshot of the stream as
  it is now comes before any of another stream of its name: a stream put back
  from a backup keeps the time it was first made at, and one made meanwhile
  is younger. One that names no stream was taken by 0.8.0 or earlier. Taken
  before all the others, it stands before them; taken after them, by a runtime
  put back to that release, it decides. A unit of timers alone reads no
  stream: the last of its version decides, and no place is compared. A
  holder deletes every other snapshot that stands no further than its first,
  whenever it was taken, and every one of another stream than the one it
  reads, description and bytes. One of timers alone leaves those that name a
  stream: a version that read it, put back, goes on from its own.
- *When one is taken.* One place decides, at the end of each turn: whatever
  moved the state since the last one, a message, a timer or an alert that
  silence raised, is owed one, at the cadence and at each way out. None is
  taken while a message waits for its dead letter.
- *The store.* A unit with state does not run without it: it would set aside
  what its snapshots hold, then find them at a later start and raise it all
  again. A snapshot whose bytes are gone (the description counts more parts
  than the store holds) is one that cannot be put back (amendment of
  2026-12-25); a store that does not answer fails the attempt, which tries
  again.
- *The start's backlog* ends when the consumer holds nothing more, by what
  the server says of it, not when nothing comes for a while.
- *Silence* is counted by the bus's clock. The engine is given each message
  with the time the stream stored it, and first told that nothing came
  before: what silence closed by then goes out ahead of what the message
  raises, in the same batch. While nothing comes, the unit asks for its
  consumer every quarter of the grace, between half a second and 5 s. Once
  that holds nothing more, the engine is told the time at which the server
  answered. While messages wait, while the connection is down, and on a new
  one until the reader found what it read last on the stream, it is told
  nothing, as the messages that would break the silence may be stored
  already. A server of a cluster that stood still answers that nothing is
  left before it has caught up with the others. As it goes on it can make the
  stream elect a leader, without which it does not catch up: 0.4 to 0.9 s as
  measured. There the engine is told the time of the latest answer that is at
  least 5 s old, once another says the same. The snapshot holds since when
  each type has been silent. So what a unit raises does not depend on when it
  read its messages, and what silence raises has an id (ADR-0043, point 1).

A NATS user with a publish allow-list needs `$JS.API.STREAM.MSG.GET.<stream>`,
`$JS.API.STREAM.INFO.<stream>` and `$JS.API.CONSUMER.INFO.<stream>.*` on it
too, and the same `STREAM.INFO` of the snapshots' store,
`OBJ_<stream>_DETECT_STATE`: a unit with state does not
start without an answer, and its error names the subject.

This holds for what a unit reads. What it raises can be raised again: when
the process ends with no stop, or when the bus does not confirm a batch of
alerts, the unit replays what came since its last snapshot (ADR-0002). An
alert that a message or silence raised then has the id it had, and the stream
drops the copy (ADR-0043, point 1, amended the same day).

Three losses are not seen, and the detects page says so. A stream of one
replica whose server came back without its last writes, while the runtime
stayed connected to another server: the unit does not read the messages that
take the lost sequences. A stream cut back, for a start that has no snapshot
to restore, as only a snapshot says when the message it stands at was
stored. And, after a cut, messages stored by a server whose clock was set
back: the stored times decide what is read again.

**Amendment (2026-12-25): a state that cannot be put back.** The bus stream
holds what a snapshot was made of. So a snapshot of the unit's version that the
engine refuses, or fails on twice, or whose bytes are damaged or gone, does not
stop the unit, and neither does a store that holds none while a consumer of the
unit says how far it read:

- *Where from.* The engine says how far back its rule reaches
  (`Program::reach`): the longest `within` or join window. The unit reads what
  the stream stored since its own last message at or before the one it stood
  at, less that length, less the idle grace, less one hour for events that come
  late. A reader starts at a sequence, never at a time. The engine judges how
  late an event is, and how long a source has been silent, by that source's
  last events, however old. So the last hour of each source before that point
  is read too, and the first event of all. Without an idle grace, a silent
  source holds the rule where it was: the unit counts from the source that has
  been silent the longest.
- *How.* A consumer of its own, with no acks, up to the message the unit stood
  at. What the engine gives is dropped: it was published when the messages
  were read first. At the end the engine is told the time that it had been told
  last, which the snapshot's description says, so that what silence had closed
  is closed. A snapshot always says it, also when its engine had been told
  nothing. For one of an earlier release, which does not say, it is a minute
  before the snapshot was taken, if the unit had read by then all that was
  stored for it. It is never past the arrival of the first message still to be
  read. With no snapshot at all, nothing is told. The unit then takes a
  snapshot, before it reads on.
- *When not.* A rule with no such length (a window, a timer, a pattern without
  `within`, a trend) and a stream made again or cut back: the unit starts after
  where it stood without what it held, and `streams_reset` counts it. A snapshot
  of another version is not rebuilt either: the state of one program is not
  that of another.
- *What it costs.* Nothing for a start that restores. For one that rebuilds, a
  read of the stream over that length, while the other units go on.

### Zero-downtime rolling restart

Draining one instance at a time: its flows/sinks stop pulling (survivors already
hold the durables, so consumption never pauses), its singleton leases are
released and handed off, and any message it had un-acked redelivers elsewhere.
Bring the new version up, it rejoins the competing groups and stands by for
leases. No gap, no loss — the bus is the only shared state.

**Amendment (2026-12-24): a deployment is its stream and its root.** Instances
that share a lease are those of one deployment: the same `VEJAS_STREAM` and
`VEJAS_SUBJECT_ROOT`. The two name the lease bucket (`<stream>_LEASES`) and
everything else the deployment keeps on the bus, so that two deployments on
one bus do not meet. [SUBJECTS.md](../SUBJECTS.md) has the names.

## Consequences

- Horizontal scale is real and nearly free; the only genuinely new code is the
  KV lease around singleton sources — a small, self-contained module.
- **Per-instance local state — but not the replay.** The trace ring (`/events`)
  and the metrics counters live in each instance's memory. Prometheus already
  scrapes per-target, so `/metrics` aggregates correctly across instances. Only
  the panel's `/events` *view* is local — it shows the instance that served the
  page. Crucially, **shadow-replay is not affected**: it hydrates from JetStream
  (ADR-0018), which is cluster-global, so previewing a change replays the real
  cluster-wide traffic regardless of which instance answers. Aggregating the ring
  view (or a sticky panel) is a follow-up, called out rather than hidden.
- **Live promotes vs. the cluster — fail loud, never split-brain.** The
  business-surface live edit (`/surface/set`, ADR-0005/0018) writes *one*
  instance's local file; the others would not see it. Silently mutating one
  instance is the **worst** failure mode for the whole thesis: the expert
  believes they corrected the meaning while half the traffic still applies the
  old rule. So in cluster mode — declared explicitly by `VEJAS_CLUSTER=1` — every
  endpoint that mutates a **local file** REFUSES with a didactic error
  (`clustered: promote via git — see ADR-0020`): `/surface/set`, the
  `vejas_set_literal` MCP tool, `/file/set`, `/fixture/set`, provisioning, and
  `/secrets/set` when it is backed by the local `FileStore`. What stays allowed:
  `/reload` (per-instance, and *needed* after a GitOps pull), DLQ replay
  (bus-side, cluster-safe), and secret writes to a **shared** Vault backend.
  Promotes in a cluster flow through **GitOps** (the repo is the shared source of
  truth — already the git half of the ADR-0018 audit trail); live panel promotes
  remain a single-instance / development affordance.

  This GitOps-only state is an **intermediate**, not the destination: an
  enterprise panel that cannot promote live loses its reason to exist. The
  **versioning ADR (next) MUST solve cluster-wide live promotion** — a promote
  that fans out to every instance atomically (the `VEJAS_AUDIT` stream is the
  likely seam, and versioning needs the same fan-out for a candidate rollout).
  It is deferred there deliberately, because doing it here without the version
  machinery would bolt on a half-answer.
- **Duplicates are bounded, not impossible.** During a crash failover a singleton
  can double-publish for at most the TTL window. The pollers were already
  designed for this — `fetched_at` and the idempotency keys derived from it
  (oauth-poll, http-poll ENVELOPE) make a replayed fact byte-identical, so a
  downstream idempotent sink absorbs the duplicate. At-least-once was always the
  contract; clustering does not weaken it.
- No new dependency: the lease is JetStream KV, already in the client we link.
- **LB-safe means between machines.** Each instance binds its own `http-in` /
  `/api` / panel ports, which is conflict-free across nodes. Two instances on the
  *same* host collide on the port — a clustered same-host deploy must give each
  instance its own `VEJAS_HTTP_ADDR` / connector `PORT` (env override). Real
  clusters run one instance per node/pod and never hit this.

## Deployment notes

- **`VEJAS_ACK_WAIT_SECS=3–5` in a cluster.** The bench shows the drain window
  after a lost instance is the ack-wait, so a low value makes failover fast. The
  **30s default stays** for single-instance runs (safe for slow sinks that need
  the time) — a stated tradeoff, tuned per deployment, not changed globally.
- **Lease TTL ~10s** matches the real pollers (`INTERVAL_SECS ≥ 60`), so a normal
  failover loses at most one poll cycle's slack. The two handoff windows, both
  measured on the bench (TTL=3s, a 1s timer):
  - **graceful (SIGTERM / rolling restart) ≈ interval + retry** — the leaving
    leader releases the lease, a stand-by's next `create` (retry 1s) picks it up,
    plus the in-flight tick. Measured **2.6s**; there is *no* TTL term, the lease
    is deleted not aged out.
  - **crash (`kill -9`) ≈ TTL + retry + interval** — no release, so the value
    must age out (TTL) before a stand-by acquires. Measured **5.9s** worst case.
  The crash window is TTL-dominated, so the stand-by retry stays at 1s (no knob:
  lowering it would not move the crash number and would only add config surface
  for a sub-second handoff nobody has asked for; a real need would ship with its
  use case). For a fast timer the crash gap is the TTL — bounded and documented,
  so nobody is surprised by a ~10s pause of a 1s timer after a hard kill.

## Interactions

- **ADR-0013 (control plane over leaf nodes):** orthogonal. A controlled tenant
  may now be N instances; the control channel targets the tenant, and the
  singleton among the control handlers (if any) takes a lease like the rest.
- **ADR-0018 (audit trail / promote):** the git path is the cluster-safe promote
  channel; the `VEJAS_AUDIT` stream is the seam for future live-promote fan-out.
- **Versioning / canary (next ADR):** a candidate version is itself a
  consumer-group question (a second durable on a sampled subject, or a replay of
  a JetStream window through the candidate). It builds directly on this taxonomy,
  which is why this ADR lands first.

## Future refinements (noted, not built)

- **A fifth regime: competing-safe *by the remote*.** Some singletons are only
  singletons because *we* serialise them; the remote can fan out. The SAP gateway
  load-balances N servers registered on the *same* Program ID — so
  `idoc-server` (exec-stream-source) could one day register N instances and let
  SAP distribute the IDocs, moving it from singleton to a remote-coordinated
  competing group. Not built: enable it only if a real IDoc volume demands it,
  and only per-driver where the remote genuinely supports it.
- **When a singleton becomes the bottleneck, partition — don't un-singleton it.**
  The doctrinal answer to "one poller can't keep up" is several manifests that
  split the domain (each polling its slice, each holding its own lease), not one
  instance racing another on the same source. Same shape the future CEP work will
  use. Keeps the exactly-once-per-slice guarantee while scaling out.

## Rejected

- **A sticky coordinator / external quorum (Zookeeper, etcd, consistent-hash
  routing).** It reintroduces an infrastructure dependency the platform exists to
  avoid, and the bus already provides the replicated log and the KV the design
  needs. Stickiness is the thing to delete, not to add.
- **Leader-election by a bespoke stream + expected-last-sequence CAS.** Workable,
  but it is re-implementing KV by hand; the client already ships KV built on
  exactly that primitive. Use it.
- **A shared external cache for the trace ring / promotes.** That is a Redis by
  another name. Metrics go to Prometheus per-instance; ring aggregation, if it is
  ever needed, rides the bus.
