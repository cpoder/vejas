# Change safely: versions, time-travel, canary

The business surface is meant to be edited live — a threshold, a mapping
table, a routing rule (see [the rules view](rules-view.md)). The point of
this guide is the *safety around* that edit: you never change meaning
blind. You preview the change against **real traffic**, promote it
atomically, and can roll it back — all without a redeploy (ADR-0005,
ADR-0021).

## Preview before you promote

Shadow-replay reruns the flow's last real events through the *proposed*
change and shows you the before/after diff — nothing is published, nothing
is committed.

- Panel: click the yellow value, change it → **Check on recent events**
  shows which events would change and how → **Make it live** or **Undo**.
- API: `POST /surface/replay`; agent: `vejas_replay_literal`.

If there is no recent traffic to replay against, the panel says so and offers
**Make it live anyway** — there is nothing to preview.

## Promote and roll back

A promote rewrites one literal in place, hot-reloads the flow, and records
an audit entry — no process restart.

- Promote: `POST /surface/set` (`vejas_set_literal`).
- Roll back: `POST /surface/rollback` (`vejas_rollback_literal`) — itself a
  forward-only, audited promote, one step back. History is never rewritten.

A rollback reads the audit's records of that file and that key, and takes
back the newest promote that no rollback took back yet. So after 1, then 2,
then 3, a first rollback gives 2, a second gives 1, and a third says that
there is nothing before. To go forward again, promote the value. A key that
a promote added is removed by its rollback. A rollback that would change
nothing says so.

A whole version approved in the proposal queue is no step of a rollback: it
is a change of its own. To undo it, approve the version before it, or edit
the file.

A step that is undone already, its value of before being what the flow holds,
is passed over, and the one before it is taken back. A rollback takes back a
promote only while the flow holds what it wrote. When a deploy or an edit of
the file changed the value since, it says so and writes nothing.

A rollback reads the last 500 audit records of the flow, and says so when it
finds nothing in them.

A rollback puts back no value recorded before a later write of the whole
file (the file editor, `vejas_write_flow`, a provisioning, an approved
version): it says which write came since, and when. The changes of the literal
made after that write are rolled back as usual. It knows what the audit has: a
change made while the bus is away leaves no record, only a line in the log.

A rollback writes what a promote writes: the file, or a version in a cluster
and where the flow runs one. When the version has nothing else of its own,
the rollback removes it, and the flow runs its file again. A version that a
deploy replaced is not rolled back: the promotes before the deploy are over.
The audit's record of a change made as a version says which file it was made
from (`parent`), so this holds too when a later promote replaced the version
before it was evicted.
An instance whose file is not the one the version was made from refuses the
rollback (409): an instance that still has that file can roll it back. When
none does, no instance runs the version: promote the value.

The audit record goes through the masks: a value that reads as a credential
is not kept in it, and a rollback to such a value writes nothing and asks you
to set it by hand. The record names in `masked` which of `before` and `after`
were not kept.

## What is checked, and when

A change is checked as the file it makes would load: its invokes against the
services, what its emits set against the sinks, a connector's settings. A
change that would not load is not written. While a file that changed on the
disk waits for a reload, a change is not written either (409, the units
named), since the reload that follows a write would run that file with it:
reload, look again, then change. A proposal is checked when it is
made and again when it is approved; an approval that the check refuses leaves
the proposal pending, with the reason beside it, for another try.

While the instances of a cluster run different files, as during a deploy, an
instance whose file is not the one a proposal was made on writes nothing of
it: its list shows the proposal pending with that as its reason, and an
approval there is refused (409). Approve it on an instance that has the file.
When no instance has it any more, reject it and propose again.

## Bigger changes: time-travel and canary

For a change that touches a whole *version* of a flow (not one literal),
two tools let you judge it against reality before it goes live:

| | Time-travel | Canary |
|---|---|---|
| Against | A **window of past** persisted traffic | **Live** traffic, as it arrives |
| What it does | Replays that window through the candidate version, diffs vs. current | Shadow-follows the flow, diffs each live event |
| Read | `vejas_time_travel` / `POST /surface/timetravel` | `vejas_canary_status`, `GET /surface/canary?file=<path>` |
| Start/stop | one-shot | `vejas_canary_start` / `_stop` |

Both obey the **shadow invariant**: the candidate runs in a shadow engine
and its emits are *never* published. You are comparing outcomes, not
double-sending them.

A recorded message gives both versions the same `received()`, the time the
stream stored it, in a canary as in a time travel or a replayed literal: a flow
that sends it shows no change for that.

Both take a flow's file, `flows/<name>.vjs` or
`packages/<pkg>/flows/<name>.vjs` of an enabled package, and refuse any
other.

## In a cluster, a promote is a version

With `VEJAS_CLUSTER=1`, a local file write is refused — a promote instead
publishes a **version** into a shared JetStream KV overlay that every
instance converges on ([benchmarks](../reference/benchmarks.md): 20 ms
convergence, lossless mid-burst): the run under way ends on the version it
started with, and the messages behind it run on the new one, in their order.

A version is made from one file. An instance whose file is another does not
run it: it runs its file, and says that the version **waits**. In a cluster,
once an instance has seen a version wait for ten minutes without a break, it
evicts it: git wins, **loudly**. So a promote made during a deploy that
replaces the instances one by one lives through it, and a version that a later
deploy replaced is removed. A deploy that lasts longer than ten minutes ends
the version for the instances that still have the older file too: promote it
again. A restart counts the ten minutes again. The content is kept in the
version history to promote again, and `GET /evictions` of the instance that
evicted it names that instance and says why. During a deploy, the instances of
the two files run two sources, as they do without a promote.

### What runs is what answers

A promoted version is what every reader of the flow gets, not only its
consumer: its `api` route and its MCP `tool`, `vejas_run_flow`, the surface,
the graph, the file and its code view, the preview on its fixture, a
replayed literal, time travel and the canary. A flow with a `source` and an
`api` runs one version. `GET /surface` and `GET /topology` say which:
`"version"` (`revision`, `promoted_at`, `by`), null when the file runs, and
`"waits"`, a version made from another file, which does not run. The panel
shows "promoted" beside the flow's name.

Each instance keeps what the version bucket holds, fed by its watch of it.
While the bus is away it goes on with the versions it had. An instance that
has not read them yet, started without its bus, does not fall back to the
files: its `api` routes, and every read above, answer 503 with
`Retry-After: 1` until the bus answers.

What stays on the file is what belongs to git: `vjs-check`, `vjs-test`, the
golden cases, and the name of a flow's durable consumer.

Without a cluster a promote writes the file, and the file runs. A version
left from a time in a cluster goes on running, and is what is shown and
edited, until its file changes: it is then evicted at once. A promote over
such a version writes a version. Until such an instance has read the
versions, it shows the files.

A version is kept under its flow's file path, hashed, so two files never
share one. A renamed file runs its own values. The version of
the former path is evicted as one whose file changed is, at once or in a
cluster after ten minutes, by an instance that runs the renamed flow, and the
log, the audit record and `/evictions` say that its file is gone. Without a
cluster, so is the version of a file that a reload finds gone. In a cluster it
stays, for another instance may run it: a file missing from one of them takes
no value from the others. Reading a flow's version changes nothing: time travel, the canary
and the proposal queue read it and leave it, and so does a flow as it
starts. An eviction is written to the audit stream (`<stream>_AUDIT`, kind
`overlay-evicted`).

**Upgrading from a release before 2026-12.** Versions used to be keyed by the
flow's name. When this release starts, it evicts each version under an old
key once, with an audit record (reason `changeover`) and a line at
`GET /evictions`, and the flow runs its file. The content stays in the
version history: promote it again once every instance runs this release, and
promote nothing while instances of both releases run, since an older one
reads only the old keys.

Only a flow reads its version. The engine reads a service from its file and a
connector from its manifest, so in a cluster a promote, a proposal or an
approval for one of them is refused with that reason: change it through git.

## The whole loop

Fix a [dead letter](dlq-replay.md): read the failure, draft the change,
**prove it** (time-travel yesterday's traffic, canary today's), promote —
and in [governed mode](governed-mode.md) that proof is the evidence a human
approves. The human owns one decision: the meaning.
