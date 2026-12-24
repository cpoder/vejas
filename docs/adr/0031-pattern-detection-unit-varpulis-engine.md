# 0031 — Pattern detection as a unit type: the Varpulis engine embedded

- Status: Accepted (partial) — the unit is built and gated (points 1–5,
  6 by construction, 8 in part); the panel graph and the business surface
  of a VPL program (point 7) are not. Amended by ADR-0044 on event time
  (point 2), and on 2026-12-24 on arrival and silence (point 2).
- Date: 2026-09-21 (unit built 2026-09-22, snapshot and resume the same day)

## Context

A flow is a pure, per-event program (ADR-0001): no state, no clock, no window.
That purity is load-bearing — it is what makes replay, time-travel and canary
structurally safe (ADR-0018, ADR-0021) — and it is also why Vejas cannot say
"three failed logins then a success from the same host within two minutes",
"an SMB connection followed by a remote service start within 120 s", or "an
order that was never shipped". Every one of those is a pattern over *several*
events and *time*, and every one is the shape of the detections a security or
operations team actually wants from an integration platform that already sees
the events.

That capability exists, in the same house, in Rust: Varpulis is a complex
event processing engine built around SASE+ pattern matching — sequences,
Kleene closures, negation, `within` bounds evaluated in event time, tumbling
and sliding windows, joins, trend aggregates and a probabilistic-suffix-tree
forecast — with published, reproducible comparisons against Arroyo and Proton
and a validated APT29 detection set.

*2026-12-22:* the forecast is withdrawn until it is rewritten: the engine
refuses `.forecast()` at load.

On 2026-09-21 the two products were evaluated for a merge, on adoption alone
(best stack, simplicity, robustness, performance; neither has users). The
evaluation's verdict is the decision below. The facts that carried it:

- **Surface.** Vejas: 1 crate, 11 526 lines, 175 packages, 7 direct
  dependencies, no async runtime, 5.9 MB, clean release build 106 s. Varpulis:
  36 crates, 158 691 lines, 947 packages, tokio, 82 features, 23.8 MB, 485 s.
- **The engine is portable and the platform is not.** The engine crates
  (`varpulis-core`, `-parser`, `-sase`, `-hamlet`, `-pst`, `-zdd`, `-simd`,
  28 800 lines) have no tokio dependency, and `varpulis-runtime` builds with
  its default features off — `cargo tree` then shows 91 packages and zero
  `tokio` — which is how its WASM build already works.
- **Bus semantics.** Same machine, same events, same workload: after a
  `kill -9` mid-stream and a restart, Vejas emitted 20 000 of 20 000 (durable
  consumer, ack after emit); the Varpulis NATS path, core NATS with no ack,
  emitted 10 754 and lost 9 246. Bus-to-bus throughput was 8 100–9 400 evt/s
  for Vejas, bound by its one-ack-per-message consumer path, and above 20 000
  evt/s for Varpulis on a path that promises less. Cold start 11 ms vs 13 ms.

So the fast part of Varpulis is a library, and the slow, duplicated and
fragile part is everything Vejas already is.

## Decision (proposed)

Add a third unit type next to flows and connectors: **`detect`**. A detect
unit is a file `detects/<name>.vpl` — a VPL program, with its `event`
declarations and its streams — run by the Varpulis engine embedded in the
runtime as a library, `varpulis-engine`, taken as a git dependency. The
platform around that engine (its cluster, its server, its CLI, its
connectors, its SaaS layer) is not imported. That platform has since been
retired at the source — Varpulis ADR-008, 2026-09-22 — so `varpulis-engine`
is not a slice of a larger product any more; it is what the repository is.

The contract, in eight points:

1. **Source.** The program's `.from()` bindings name the subjects. The unit
   gets one durable JetStream consumer per unit, exactly like a flow, so
   *stopped is not losing*.
2. **Execution.** One supervisor thread per unit, the engine driven
   synchronously (`Engine::new_sync`, `process_batch_sync_collect`) in
   **event time**: an event's `timestamp` field is its time, arrival order is
   not. No tokio enters the binary.
   *Amended by ADR-0044 (point 4, built 2026-12-09):* an event's time is
   the message's `Vejas-Time` when its `Vejas-Time-Source` is `field`, then
   the payload's time fields, then the message's `Vejas-Time` (its record's
   time), then the arrival time. The headers are stored with the message,
   so a replay still reads the same times.
   *Amended on 2026-12-24:* a message's arrival is when the stream stored
   it. No event is read later than that, and the silence of a type is counted
   on the same clock (ADR-0020, amendment of 2026-12-24).
3. **Emission.** The program's `.emit()` and `.to()` publish on the bus
   **before** the acknowledgement, the same contract as `emit` in a flow
   (ADR-0002): a crash re-delivers, it never loses an alert.
4. **State.** The engine's state is snapshotted to the JetStream object
   store every N acknowledgements, together with the consumer's stream
   sequence at that point.
5. **Restart.** Restore the last snapshot, then resume the consumer at the
   recorded sequence. Events between the snapshot and the crash are replayed;
   because the engine is deterministic in event time, that replay produces
   the same alerts it produced before, and the only visible effect is a
   duplicate alert the downstream already has to dedupe (ADR-0002, ADR-0015).
6. **Partition.** A program's `partition_by` key is the slice key of
   ADR-0020: one unit per slice, one lease per unit. "Partition, don't
   un-singleton" applies unchanged.
7. **Business surface.** The numeric and string literals of a VPL program
   (thresholds, `within` bounds, names) are the unit's business surface, the
   way UPPERCASE constants are a flow's (ADR-0005): visible in the panel,
   corrected in place, replayed against persisted traffic before promotion.
8. **Tooling.** `vejas-runtime vpl-check <file>` beside `vjs-check`; an MCP
   tool `vejas_vpl_check` and a `vejas_vpl_language` contract beside
   `vejas_language`, so the agent that writes flows writes detections the
   same way. The Varpulis LSP and VS Code grammar keep working on `.vpl`
   files as they are.

The first engineering step is not the unit: it is the consumer path. When
this ADR was written Vejas topped out around 9 000 evt/s per unit, and the
engine it is about to host processes hundreds of thousands.

*Done the same day, measured with the evaluation's harness.* The ceiling was
not the acknowledgements: it was the loop waiting on itself — the pull
request buffered behind the sync client's 5 ms flusher floor, then a batch
collected in full before any of it was processed. With the request flushed
on the spot, messages processed as they arrive, the next pull kept in flight
and acks on their own connection, the same flow runs at **16 133 evt/s**
(bench flow: 8 110 → 13 652). What remains is ~33 µs of loop time per
message and two round-trips per batch; the Go client pulls 72 000 msgs/s
from the same server, so the next lever is the client, not the server —
and past that, partition (point 6). The engine will still be faster than
the bus per unit; the unit is sized by the slice it owns.

## What is built (2026-09-22)

`detects/<name>.vpl` is a unit (`Kind::Detect`): one durable pull consumer
over every `.from()` subject (a multi-filter consumer, NATS 2.10, created
through the raw JetStream API because the sync client predates it), read by
one thread into one channel; the engine (`varpulis-engine`, a git
dependency, no async runtime) runs on the unit's thread in event time over
the stream's order. The first cut had one consumer per subject: a backlog
then arrived subject by subject and a `->` across two subjects broke (CI
saw 1 match of 20; the backlog round of D2 now pins this). Emits are
published before their source messages are acked, to the stream's `.to()`
subject or to `<root>.detect.<unit>.<stream>`; poison is dead-lettered like
a flow's. `vejas-runtime vpl-check` and the MCP tool `vejas_vpl_check` give
the engine's verdict; `/topology` lists the units under `detects`; CI checks
every `.vpl` and runs `e2e/detect/run.sh` (D1 stateless no-loss under
`kill -9`, D2 two-source sequence in event time, consumed live and as one
backlog, D3 verdicts, D4 topology, D5 a stateful sequence across `kill -9`).
Payloads follow the connectors' rules — `event_type`, `@timestamp`, `ts` —
decoded by the connectors' own decoder, moved into `varpulis-core` for it.

Snapshot and resume (points 4–5, 2026-09-22): a unit with state keeps one
object in the object store `VEJAS_DETECT_STATE` — the engine's state under
a header with the program's version and the stream sequence it stands for —
written at batch boundaries every `VEJAS_SNAPSHOT_SECS` (5) or
`VEJAS_SNAPSHOT_ACKS` (10 000), never while a message awaits redelivery, on
a clean stop, and once at start. On restart it restores the snapshot,
deletes its durable and re-creates it at the sequence after the snapshot
(the server cannot move a consumer, the sync client cannot update one):
what was acked since replays, at least once. Another program version's
snapshot is ignored; a stateless program keeps none and resumes at its ack
floor. *Amended on 2026-12-24:* an alert that a message raises has an id
(ADR-0043, point 1), so the stream drops the copies a replay raises within
its duplicate window; and which snapshot decides of a start is in ADR-0020,
amendment of the same day. The engine's side is `Program::snapshot`/`restore` (varpulis#266).
D5: twenty sequences opened, `kill -9`, closed after the restart — from the
snapshot (round A) and, with the cadence set to an hour, from the bus
replay (round B).

Measured on the evaluation's harness (16 publishers, 64 000 events, same
box): the detect unit runs the evaluation's program at **18 643 evt/s**,
the flow unit the same program at 16 182 evt/s; the engine's own share is
about 20 (under 10 in isolation) µs per event.

## Consequences

**Easier.** The platform gains the one capability its language deliberately
cannot express, from a tested engine, without a second runtime, a second
broker or a second process model. A detection is a file in the user's git
repository, written by an agent from a contract, tested on a fixture,
replayed against real traffic — everything a flow already is.

**Harder.** Two languages in one binary: VejasScript for transformation, VPL
for correlation. This is accepted rather than avoided: folding SASE+ into a
language that is pure by construction would break ADR-0001, and rewriting a
benchmarked engine to save a syntax would be the "Varpulis-mirror risk" of
ADR-0011 in reverse.

**Constrained.** A detect unit is stateful, so the guarantees of ADR-0018 and
ADR-0021 change shape for it: replay is *deterministic in event time from a
sequence*, not *pure per event*. Snapshot and resume (points 4 and 5) were
the design work of this ADR; built the day after the unit, they are what
lets a detect unit be trusted with a sequence.

**Costs.** The binary grows by the engine (its dependency tree is 91
packages; the size will be measured, not claimed), and the release build gets
longer. The engine carries its own open items from the September 2026 audit
of Varpulis (a Kleene precondition, a synchronous path with few unit tests);
they come with it and are tracked here from now on.

## Alternatives considered

- **Express patterns in VejasScript.** Rejected: contradicts ADR-0001 and
  re-implements an engine that already exists and is measured.
- **Keep Varpulis as a separate product beside Vejas.** Rejected by the
  evaluation: two overlapping tools, two languages, two launches at zero users
  each, and a doubled verification surface — the failure mode the
  "distribution before build" guardrail exists to prevent.
- **Fold Vejas into Varpulis instead.** Rejected: keeps 158 000 lines, tokio
  and 947 packages as the base, and a bus path that is at-most-once until
  someone writes the JetStream consumer Vejas already has.
- **Run Varpulis as an exec-bridge process.** Considered, since that is how
  SAP and Salesforce attach (ADR-0011). Rejected for this capability: the
  engine is a library with no I/O of its own, and a bridge would have kept
  the whole Varpulis platform alive as a second runtime with its own
  delivery semantics — a platform that has since been retired. Bridges are
  for vendor SDKs, not for our own code.

## Interactions

ADR-0001 (purity stays the flow contract; detect units are the one stateful
kind, by design), ADR-0002 (emit before ack), ADR-0005 (literals as the
business surface), ADR-0006 (MCP: `vejas_vpl_check`), ADR-0015 (a poison
event for a detect unit is parked the same way), ADR-0018 / ADR-0021 (replay
and time-travel semantics for stateful units), ADR-0020 (partition by slice).
