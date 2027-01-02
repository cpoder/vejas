# 0046 — A cluster loses a machine and nothing else

- Status: Proposed; points 2, 3, 4 and 6 are built. The bench of point 7 gives
  the numbers before it is accepted.
- Date: 2026-12-16
- Amends: ADR-0020 (the bus itself is replicated, and how a machine joins)

Amendment, 2026-12-31. Points 2 and 3 are built. What exists with fewer copies
is not raised by the runtime (point 2). For point 3, `NATS_URL` takes the
servers, a connection pings its server every 10 s and reconnects to another,
and a message whose emit no server stored is not acked: it comes again, within
the unit's attempts, and the run that failed is counted.

Amendment, 2026-12-31. Point 4 is built. `/readyz` is on the runtime's port and
on an `http-in` port. It answers `503` while the units load, once a stop is
asked, while the connection to the bus is down, and when the server of that
connection gives nothing back within a second to a round trip of the connection
(a message to its own inbox), asked once a second at most. In a cluster it
answers `503` until the instance has read the published versions, which are part
of what it serves (2027-01-01). It does not say what every instance shares, a
stream's leader for one. `VEJAS_DRAIN_SECS` keeps an
instance serving for that long once a stop is asked. The address that moves is
the operator's balancer.

Amendment, 2027-01-01. Point 6 is built. A person runs the commands where the
cluster's files are, and no tool of an agent issues an invitation: it holds
every password of the cluster, and whoever approved it on a page would not see
where it goes. `cluster invite` prints it and waits; it works once, for
fifteen minutes unless `--for` says otherwise, and no file keeps it. `cluster
join` writes the folder of the new machine and starts nothing: a command in a
container cannot start others without the host's docker socket, which would
give it the whole machine. To leave, `docker compose down` is enough: a
runtime that is asked to stop hands its work over, and `cluster forget` on
another machine takes the name out of the servers' count. A machine that
replaces a lost one gets a name of its own, and the servers forget the lost
one, so that the two never have one name. A server before 2.15 can count the lost
one again when it is started with what it had: `cluster status` compares what
each group of servers counts with the copies that there are, and `cluster forget`
has them count those copies. When fewer than a majority are left,
nothing can be counted nor forgotten, and the lost ones come again, empty, under
their own names. A machine that may have the only copy of something is not
replaced, by either way, before a person has written that it can be lost.
`cluster status` says who is there, what waits and what to do.

## Context

ADR-0020 makes instances interchangeable. Flows and sinks share durables, and
a singleton source runs under a lease. A detect also runs under a lease, and
resumes from its snapshot. The bus is the only shared state. Its bench killed
an instance under load and lost nothing.

The bus is then what must survive, and today it cannot lose a machine:

- **One replica of everything.** No stream, key-value bucket or object store
  that the runtime or the SDK creates sets a replica count, so the server's
  default of one holds. In a NATS cluster, a server that stops takes with it
  the streams it holds, and a lost disk takes their data.
- **One server.** `NATS_URL` names one server, `nats://127.0.0.1:4222` by
  default.
- **A machine's address.** http-in, the panel, the API and the MCP endpoint
  are reached at the address of one machine. `/healthz` answers `ok` whatever
  the bus does.
- **A manual install.** Adding a machine means installing it by hand.

The need, in order: survive the loss of a machine, then add capacity.

## Decision

1. **Three machines at least.** Each runs a NATS server and a Vejas instance,
   and the servers form one cluster with JetStream. JetStream keeps a stream
   while a majority of its replicas answer. With three replicas one machine
   can stop; with two machines, the loss of either stops the majority.

2. **Every stream, bucket and object store has a replica count.**
   - `VEJAS_REPLICAS` sets it: 1 by default, 3 in a cluster.
   - It is set in one place, the SDK's bus layer, so every unit, connector and
     store gets it.
   - What exists with fewer replicas is left as it is, and the runtime names it
     at its start. A person raises it and waits, since a copy that has just
     been added is not yet as good as the others.
   - With 1, a single instance is unchanged.

3. **The client knows every server.**
   - `NATS_URL` takes the servers, comma-separated, and an instance whose
     server stops reconnects to another.
   - A JetStream call that fails while a stream elects its new leader is
     retried within a bound, and counted. Past the bound it fails as it does
     today.

4. **One address that moves.**
   - The http-in listeners, the panel, the API and the MCP endpoint stay
     LB-safe (ADR-0020): every instance serves them.
   - The address senders and users reach sits in front of them: a provider's
     load balancer, or a floating IP with a health check.
   - It sends only to a machine whose `/readyz` answers 200. `/readyz` answers
     200 only while the instance is connected to the bus. `/healthz` keeps
     saying that the process is alive.

5. **Secrets.** A cluster already needs a shared backend (ADR-0020), Vault
   today. A store on the bus, replicated and encrypted, would remove that
   dependency: not decided here.

6. **A machine joins; nothing reaches into it** (amended below).
   - **Issuing a token.** A tool issues a join token. It is a tool that acts,
     so it waits for a human (ADR-0045). The token is single-use and expires
     after 15 minutes. It names the cluster's servers and carries a
     credential that can do one thing: fetch, once, what an instance needs to
     start. That is the servers, the replica count, and where the manifests
     and the secrets are.
   - **Joining.** On the new machine, `vejas join <token>` fetches that,
     starts the NATS server in the cluster, then the instance. It reports when
     both are up.
   - **Leaving.** A machine leaves with `vejas leave`. Its instance drains as
     in a rolling restart (ADR-0020), then its server leaves the cluster.
   - **Removing a lost machine.** A machine that is gone for good is removed
     by a tool that acts. The tool takes its server out of the cluster's
     peers, so its replicas move to the others.
   - **No keys to other machines.** No instance holds a key to another
     machine: no SSH, no remote command.

7. **The proof, before Accepted.**
   - **The bench.** Three machines, or three containers on one host with
     their own disks and addresses. A fixed load goes through http-in and a
     stream, to flows, a detect with a window and a singleton source.
   - **What it does.**
     - It stops a whole machine, one at a time: `kill -9` of its server and
       its instance, first with its disk kept, then with it lost.
     - It runs a graceful leave.
   - **What it measures.**
     - The time until every flow, detect and singleton runs again.
     - The messages lost. There must be none.
     - The duplicates, counted. Ack-wait and the lease's TTL bound them.
     - The write latency of three replicas against one.
   - **The target.** No loss, and every unit back within ack-wait, the lease's
     TTL and one election. With ADR-0020's settings that is about 15 to 20 s;
     the measured figures go in this ADR.

## Amendment (02/01/2027): the room of a server is written

A NATS server past its own limit of storage follows no stream, not even a purge
([nats-server 9047](https://github.com/nats-io/nats-server/issues/9047)). Without
a setting, that limit is a share of what was free on its disk when it started,
which differs from one machine to another and cannot be raised while it runs.

- `cluster init` writes a limit (`--store`, half of the free disk by default, 2 GB
  at least) as `max_file_store` on every machine, the same.
- The runtime's stream has a limit below it (`VEJAS_STREAM_MAX_BYTES`, with
  `discard: new`): the store less a quarter, or less 1 GB when a quarter is
  smaller. Full, it refuses what comes and loses nothing. The rest is for the
  other streams, of which the traces and the proposals have limits of their own
  (256 MiB and 128 MiB); the dead letters, the audit trail and the buckets have
  none in bytes.
- `cluster status` reads what each server holds: past its limit, a machine counts
  as a lost one.
- A limit is raised while the cluster runs, and not lowered.

## Amendment (02/01/2027): sources leave a tenth of the stream

From 90 % of the limit of the runtime's stream on, what a source brings is not
published to it: a webhook gets 503 and the sources try again later. What is left
is for the emits of flows, rules and approved actions and for dead letters. With
an age limit, the room that old messages give back then goes to what flows send
before it goes to sources. The mark is read at a look, so a fast source can pass
it, and a program that publishes on the bus by itself is not held back.

## Consequences

- A cluster costs three machines. Three replicas write each message three
  times; point 7 measures the disk and the latency.
- A single instance is unchanged: one replica, one server, the same addresses.
- The trace ring and the metrics stay per instance (ADR-0020).
- This ADR does not split one detect's keys across machines for capacity.
  Until a later ADR does, ADR-0020's answer holds: several manifests, each
  on a slice, each under its own lease.
- Order of work:
  1. points 2 and 3, with the bench of point 7;
  2. point 4;
  3. point 6;
  4. point 5, when a cluster without Vault is asked for.

## Alternatives considered

- **Installing from the runtime over SSH.** It gives a runtime the keys to
  every machine, and a runtime taken over gives them all away. A machine that
  joins with a single-use token gives nothing away.
- **Two machines.** JetStream needs a majority of a stream's replicas, which
  two machines lose when either stops.
- **An orchestrator as a requirement.** Kubernetes or Nomad can run the same
  nodes, and `vejas join` fits a cloud-init script or an init container. The
  runtime needs neither.
- **Another store for the state.** A database or a cache that replicates on
  its own is a second system to run and keep in step, where the bus already
  replicates.
