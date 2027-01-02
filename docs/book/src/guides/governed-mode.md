# Governed mode: proposals & approvals

An agent is good at *how* — reading a dead letter, drafting the fix,
proving it against real traffic. It should not be the one who decides *what
a rule means* in production. Governed mode draws that line in the runtime:
agents **propose**, a human **approves** (ADR-0024).

## Turn it on

```
VEJAS_REQUIRE_APPROVAL=1
VEJAS_TOKEN=<the operator's credential>
VEJAS_APPROVAL_TOKEN=<the human's credential, for approvals>
VEJAS_AGENT_TOKEN=<the agent's credential, for /mcp>
```

The runtime **refuses to start** in governed mode unless `VEJAS_TOKEN` and
`VEJAS_APPROVAL_TOKEN` are both set and differ. Without `VEJAS_TOKEN`, the
business API (`/api`) and every write take no credential at all, and with
one value for both, whoever deploys also approves. Earlier versions checked
only that `VEJAS_APPROVAL_TOKEN` was set, although this page said they
refused a shared one.

`VEJAS_AGENT_TOKEN`, when set, must differ from the two others and needs
`VEJAS_TOKEN`, in every mode, or the runtime refuses to start: without
`VEJAS_TOKEN` every route that writes is open, and the agent's credential
would confine nothing. Without it, governed mode keeps `/mcp` closed, and
says why at start and to each request.

`VEJAS_READ_TOKEN`, when set, closes the reads to whoever holds none of these
and not this one (ADR-0048): it differs from the three, and the proposal queue
still takes `VEJAS_TOKEN` or the approval token alone.

## The agent's credential

- **It opens `/mcp` and nothing else.** In governed mode `/mcp` takes it
  alone and refuses `VEJAS_TOKEN`. Every other route refuses it with `403`:
  the routes that write, the business API (`/api`), the approval routes and
  the reads. Earlier versions gave the agent `VEJAS_TOKEN`: an MCP client set
  up that way must now present `VEJAS_AGENT_TOKEN`. Outside governed mode
  `/mcp` takes either.
- **No process the runtime starts inherits it.** A connector's command and
  the agent CLI get neither it, nor `VEJAS_TOKEN`, nor the approval token.
  On Linux they cannot read them from the runtime either: the runtime makes
  itself not dumpable as it starts, so its `/proc/<pid>/environ` and its
  memory are root's. No process of its user reads them or attaches to it, a
  debugger or a profiler included, and a crash leaves no core, which would
  hold them too. A profiler attaches as root, or starts the runtime
  (`perf stat -- vejas-runtime`). Root reads them all the same: in a
  container, where the image runs the runtime as root, they hold as long
  as the container has no `CAP_SYS_PTRACE`, which Docker does not give by
  default.
- **It has a rate**, `VEJAS_AGENT_RATE` calls a minute: 60 by default, a
  whole number from 1 to 10000, and any other value stops the start. Each
  call counts, each call of a batch too. Past the rate a call is refused
  with the reason and the time until the next one is taken: `429` for a
  single call, an error for each call of a batch. Nothing waits. Each
  instance of a cluster counts its own.
- **A batch holds 10 calls at most.** In governed mode a longer JSON-RPC
  batch is refused whole, with `400`, and none of its calls runs.
- **It holds a few requests in flight, and never the last request slot.**
  `VEJAS_AGENT_INFLIGHT` sets how many, 2 by default, a whole number from 1
  to `VEJAS_HTTP_MAX_INFLIGHT`: a call may hold a run's memory, so this
  bounds what the agent's calls take at once. Whatever the value, the
  agent holds `VEJAS_HTTP_MAX_INFLIGHT` less one at most, so that a person's
  approval, the panel and the business API always find a slot. Past its
  share a request is refused with `429` and the reason. A call runs to its
  end when its client goes away: the budget of each run bounds how long a
  call that runs code holds its slot, and a call that waits on something
  else holds it until that answers.
- **Two canaries run at once.** A canary runs its candidate on each message
  of its flow, in a thread of its own, after the call that started it has
  ended, so the requests in flight do not bound it. `VEJAS_CANARIES` sets
  how many run at once, whoever starts them, 2 by default, a whole number
  from 1 to 64, and any other value stops the start. Past it a start is
  refused with the reason, and nothing waits: `429` on the panel's route.
  A canary stopped gives its place back once its current run ends.
- **Each call leaves a trace.** Each call and each request on the agent's
  credential, a refused one included, leaves a line in the log: the tool,
  the method or the route, and what became of it, never an argument.
  `vejas_agent_calls_total` counts them by outcome: `served`; refused by
  the `door`, past the `rate`, as a `batch` past its bound, on a route
  `closed` to it, or with its share of the request `slots` taken, or every
  slot, or every place of a canary; and `budget`, served while a bound of its code or of its runs
  stopped it. A refusal the rate does not bound (`rate`, `batch`, `closed`,
  `slots`) writes 20 lines a minute at most: past that, a line says the
  next ones that minute are counted and not written. The line says which
  tool was called, not what it read.
- **Its code has a bound.** A call takes at most 1 MiB of code, the flow a
  literal patches included, code nests at most 64 levels, and each run, a
  time travel's or a canary's as a live one, has a budget of steps, memory
  and stack: past it the run fails with an error that names the budget,
  and the runtime goes on (see [VejasScript](../reference/vejascript.md)).

## What changes

**The agent's door is a list.** In governed mode `/mcp` serves each built-in
tool as the runtime's list says, and refuses a built-in tool the list does not
name. `tools/list` shows the tools served and the tools flows declare, and
nothing else:

- **Served:** the tools that read the runtime's state or run in shadow:
  `vejas_topology`, `vejas_graph`, `vejas_surface`, `vejas_language`,
  `vejas_vpl_check`, `vejas_read`, `vejas_events`, `vejas_time_travel`, the
  canary tools, `vejas_replay_literal`, `vejas_preview`, `vejas_run_flow`,
  `vejas_drivers`, `vejas_secrets` (statuses, never values), `vejas_trace`,
  `vejas_dlq`, `vejas_propose`, `vejas_proposals`, and `sap_list` and
  `sap_describe`, which read the remote system's catalog. A tool a flow
  declares (`tool "…"`) that only reads
  [runs, and is recorded](../concepts/agents-mcp.md#a-call-of-a-tool-that-reads):
  with the trace record off it is refused. One that acts
  [waits for a person](#actions-a-tool-that-acts). A tool lives in a file the runtime runs: a file of a disabled package,
  or whose name starts with `_`, gives no tool. When two files give one name,
  neither is served, and a call names both
  ([MCP tools](../reference/mcp-tools.md)).
- **Proposed instead:** the tools that change a literal
  (`vejas_set_literal`, `vejas_rollback_literal`) answer:

  ```
  approval required: submit a proposal (the vejas_propose tool)
  ```

- **Made by a human:** a proposal sets a literal or replaces the file of a
  flow that exists, so the other changes are refused with who makes them.
  `vejas_new_flow`, `vejas_new_connector` and `vejas_provision` add files: a
  human adds them in the repository and deploys them. `vejas_write_flow`
  says that a flow's file that exists is proposed whole (`vejas_propose`,
  kind `version`), and that a human makes any other write in the
  repository. `vejas_set_secret` says that a human writes the secret in the
  secret store itself. No proposal takes the file of an
  [environment](two-machines.md): it is changed where the project is deployed,
  and read at the next reload.

- **Refused, with the reason:** the tools that reach a system and can act
  there, and the one that changes what runs. `sap_call` runs a remote
  function and `sap_send_idoc` sends a business document; a flow does that,
  as code a human approved. `vejas_test_connector` runs a probe, and a probe
  can act (an `http-out` probe POSTs its `TEST_BODY`, an exec probe runs its
  `CMD`). `vejas_reload` starts, stops and restarts units; an approved change
  reloads on its own.

The HTTP routes that write a file or start code (`/surface/set`,
`/surface/rollback`, `/flows/new`, `/connectors/new`, `/secrets/set`,
`/provision`, `/file/set`, `/fixture/set`, `/events/golden`) answer `409` with
the same refusal. A direct write is never silently accepted; it is turned
into a request.

Some acts cannot be proposed, so they sit on the approval token instead:
replaying and discarding dead letters, releasing a held message or probing its
system, and testing a connector. `vejas_dlq_replay` and `vejas_dlq_purge` are
refused, and `POST /dlq/replay|purge`, `/units/start`, `/hold/release|probe` and
`/connectors/test` answer 409 without the `X-Approval-Token` header. The panel
asks for the token when it needs it.

## What stays open to the agent

The line holds while the agent holds its credential and nothing else: no
`VEJAS_TOKEN`, no NATS credential, no shell on the runtime's host, and no
way to post to an `http-in` source or to publish on a subject a connector
consumes. A publish on a sink's subject is an action.

The reads take no credential, so an agent that reaches the port can call
them. Its own credential is refused there, as everywhere but `/mcp`.

| Read | What it shows |
|---|---|
| `GET /`, `GET /panel` | the panel |
| `GET /healthz`, `GET /readyz`, `GET /metrics`, `GET /evictions` | health, readiness, metrics, version evictions |
| `GET /topology`, `GET /graph`, `GET /drivers` | what runs, how it connects, the drivers |
| `GET /surface`, `GET /surface/canary` | the business surface, the canary's state |
| `GET /file`, `GET /fixture`, `GET /preview`, `GET /rules`, `GET /shape` | a file under the root as written, its fixture, and what the runtime reads of it |
| `GET /events`, `GET /dlq`, `GET /traces`, `GET /traces/{id}` | recent messages, dead letters, the trace record |
| `GET /secrets` | each secret's status, never its value |
| `GET /proposals` | the queue, with a credential (below) |
| `GET /api/openapi.json`, an `api` flow on `GET` that writes nothing to the bus | the business API's reads |

`GET /proposals` is the exception: it takes `VEJAS_TOKEN`
(`Authorization: Bearer`) or the approval token (`X-Approval-Token`), and
answers 401 without one. The panel sends the approval token it holds, and
its review page asks for it. The agent reads the queue with
`vejas_proposals`.

`GET /file` shows a credential written in a file: keep credentials in the
secret store. Where these reads must stay out of the agent's reach, put a
proxy in front that lets the agent's network reach `/mcp` alone.

## The flow

1. **Agent proposes** — `vejas_propose` with the change and its *evidence*
   (a shadow-replay diff, a canary result). It cannot approve. `vejas_proposals`
   lists the queue. A proposal takes at most 512 KiB of JSON, its evidence
   included, and at most `VEJAS_PROPOSALS_PENDING_MAX` proposals (20 by
   default) wait at once: past either, or when the queue keeps too little
   room for the decisions, it is refused with the reason. A person proposes
   too: in the panel, **Propose this change** sends a literal to the same
   queue (`POST /proposals`, with `VEJAS_TOKEN`), and it waits like any other.
2. **Human decides** — in the panel's **To review** page, or
   `POST /proposals/{id}/approve|reject` with the `X-Approval-Token`
   header, which is enough on its own even when `VEJAS_TOKEN` is set. The page
   shows the whole change before Approve, against the source the flow runs:
   every line it makes, raw, the characters that print nothing or move text
   shown as escapes, a character outside ASCII on a changed line marked, a
   credential masked at its own value. While a unit's file that changed on
   the disk waits for a reload, an approval that writes a file is refused
   (409, the units named; `POST /reload`, then read the change again): the
   proposal stays pending. A credential is masked when it is a
   string: a constant, or what the code gives a name that reads as a
   credential's (`apiToken = "…"`, `TOKEN = "…" + ""`, an f-string,
   `{password: "…"}`). No proposal changes one, and `GET /proposals` and
   `vejas_proposals` give `payload.candidate` with the same values masked;
   the queue keeps it whole, since an approval writes it. A number is never masked, even under a name such as
   `DB_PASSWORD`: `DB_PASSWORD = 87654321` shows as it is in every change to
   its file, so keep a credential as a string, or better in the secret
   store. Below the change comes the evidence, marked
   as the agent's. A proposal with none is flagged loudly ("No evidence
   attached") — approving blind is a deliberate act. The page does not move
   on its own: a new proposal waits behind "N new: show", and joins the end
   of the page when you ask, below every card already drawn. Each card shows
   its proposal's id. Approve opens a confirmation that names the proposal,
   its id included, and its own button approves. An
   approval names the change it read: `{"diff_sha256": "<hex>"}`, the
   SHA-256 of the change shown (`change.sha256` in `GET /proposals`).
   Without it the approval is refused; with another one, or on a source that
   moved since, the proposal expires. Of two decisions at once, on one
   instance or two, one is taken and the other is refused with what the
   proposal became. The audit records who decided: the channel, `panel`, or
   the name an auth proxy sends in `X-Vejas-Actor` on a request that also
   carries `VEJAS_TOKEN`, the proxy's credential. A name sent without it is
   not recorded.
3. **On approve** — the change shown executes as a normal promote would
   (hot-reload, or a [cluster-wide version](change-safely.md) in 20 ms) and
   is recorded. It is written where the source the flow runs comes from: a
   version where one runs, otherwise the file. A version whose candidate
   does not parse, a change past 500 lines or 64 KiB, a file whose values
   have more than 4 MiB of paths between them or a path longer than 4 KiB, and
   a change to a credential are refused when proposed. Of a name or a key written twice the
   last one runs, so a change that adds, removes or moves a definition of a
   credential among the others is refused as well. A person changes a
   credential in the secret store or in the repository. A proposal names a
   flow's file, `flows/<name>.vjs` or
   `packages/<pkg>/flows/<name>.vjs` of an enabled package, or outside a
   cluster a service's file, `services/<name>.vjs` or
   `packages/<pkg>/services/<name>.vjs`. Any other is refused, and a change
   to it goes through git. The proposal keeps the file's path from the root,
   as the runtime names it: `flows//route.vjs` is kept as `flows/route.vjs`.
   A file that is a link stays one: approving writes the file it leads to,
   and a link that leads out of the root is refused. A file that declares a `driver` is refused too, in
   every mode: a connector's manifest, or an answering service such as an
   `http-rpc` or a `sql-rpc` one. A driver decides what a unit reaches and with which
   credentials, and a version cannot add one to a file. In a cluster only a
   flow reads its version, so a change to a service goes through git too.

## Actions: a tool that acts

A call of a [flow's tool that acts](../concepts/agents-mcp.md#a-call-of-a-tool-that-acts)
is queued beside the proposals, as an action. It takes `VEJAS_APPROVAL_TOKEN`,
in governed mode or not. **An approved action does what its card lists, once,
and nothing else.**

**Who approves.** A person with the approval token, in the panel's **To
review** page or with `POST /proposals/{id}/approve|reject`, with the token in
the header `X-Approval-Token`, naming the card
they read: `{"diff_sha256": "<hex>"}`, the SHA-256 the queue gives in
`change.sha256`. An agent's credential cannot approve.

**What the card shows.** First what approving does, whole: the call that acts
with its arguments, each message with its subject, payload and options, and each
`remember` mark. Then what the preview went by: the files of the tool, the
arguments, and each read with its time and its answer. Values that the
[masks](../concepts/secrets.md) hide are hidden there.

**What the panel shows.** The actions that wait come first on **To review**,
each with what approving it does and the time it has left. What the preview went
by is folded under that, and **Show all of it** reads what a card cuts.
**Approve…** asks once more, with the call, the messages' subjects, the marks
and the time left. Once decided, the card stays where it stands and says what
became of it: `done`, `failed`, `unknown`, `rejected` or `expired`. An action of
the last 24 hours that failed, or whose end is not known, comes first under
**Decided recently**.

**What is cut.** The card holds 500 lines and 64 KiB at most. What the action
does is never cut: an action too big to show is refused. What it read gives way:
a line is cut at 200 characters, a value at 40 lines, and what has no room is
counted in one line. While the action waits or runs, `GET /proposals/{id}` gives
the rest: what the agent gave, each read and each file, whole, behind the same
masks and the same credentials as the queue.

**How long it waits.** `VEJAS_ACTION_TTL_SECS`, 15 minutes by default. Past it
the action expires, audited and announced. It expires too when the code of its
tool, or a value of its environment that it reads with
[`config`](two-machines.md), changed since the call, as soon as it is
listed or approved: the agent asks again. With several instances
(`VEJAS_CLUSTER=1`), an instance whose files or values are not those of the call
does not expire it: it refuses a yes (409) and makes nothing, and the action
stays in the queue until its time is over, or until an instance that holds them
takes a yes.

**What is recorded.** The audit takes the approval, with the call, the messages
and the marks, before anything runs (`proposal-running`), then the outcome
(`proposal-done` or `proposal-failed`). Of two approvals at once, one runs the
action, and `proposal-not-run` follows the record of one that ran nothing. An
outcome that the audit or the queue does not take is sent again for 30 s; when
the audit refused it, the entry says so in `audit`. While the action waits or runs, the queue keeps
its arguments and what it read as they are; once it ends, the record keeps the
card that was read, and nothing of these, and the bucket keeps no earlier
revision of it.

**What is announced.** `vx.proposals.events` says `submitted`, then how the
action ended. It does not say `running`. The event of the end may be missing
when the runtime was killed in between, or when the bus was away at that moment:
the queue and the audit have it.

**When the outcome is not known.** An action is `unknown` when whether it was
made cannot be told, and nothing runs it again: look at the system it acts on.
A store of the bus put back from a copy made before a yes is the exception, for
any action: it brings the card back, and a second yes runs the action again, with
the same `envelope.id` ([what the bus keeps](../concepts/bus.md#what-the-bus-keeps)).
It has four causes:

- The runtime stopped during the action, which stays `running` until the claim's
  life is past: ten minutes, or half `VEJAS_PROPOSALS_MAX_AGE_SECS` when that is
  shorter. The audit then says `proposal-unknown`.
- The run lasts longer than that. When it ends, its outcome replaces `unknown`,
  in the queue, in the audit and on `vx.proposals.events`.
- The system gave no answer to the call.
- The system answered a status that the service does not take and that is not
  a 4xx, as a gateway's 502 or 504 is.

**Outside governed mode** an approval guards against a mistake, and not against
the agent: there its `/mcp` also writes files, those of a tool among them.

## Three safeguards

- **Audit outlives the queue.** The live queue is a JetStream KV
  (`<stream>_PROPOSALS`), bounded: it keeps a record
  `VEJAS_PROPOSALS_MAX_AGE_SECS` after its last change (7 days by default)
  and holds at most `VEJAS_PROPOSALS_MAX_BYTES` (128 MiB by default), with
  room kept for the decisions on every proposal that waits. A pending
  proposal expires, audited, once it waited half that age, before the queue
  drops it. The durable proof of who approved what is a separate audit
  stream (`<stream>_AUDIT`), and an approval writes there what it will apply
  before anything moves: when the audit refuses that record, the approval
  writes nothing and the proposal stays pending (503). A proposal aging
  out of the queue never takes its approval record with it.
- **No stale approvals.** The baseline is re-checked at approve time: if the
  surface moved since the proposal was made, it **auto-expires** —
  re-propose against the current state.
- **One decision per proposal, across instances.** Every move of a record is
  a compare-and-set on the revision read: a submission creates its key and
  never replaces a record, and approve, reject and expiry each move it from
  `pending`. An approval first records in the audit what it will apply
  (`proposal-approving`), then claims the proposal (`approving`), writes the
  change and records the outcome, `approved`, or `failed` with the reason,
  audited before it is recorded.
  A write whose answer was lost is read back before anything is recorded. A
  claim lives ten minutes. One whose approval did not record its outcome,
  because its instance stopped or the bus did not take the write, is then
  resolved by what became of the change: `approved`, "found applied", when
  it runs, or "found applied, replaced since", when the flow's versions hold
  it, and `failed`, "not applied", otherwise, audited either way
  (`proposal-resolved`). Before it says "not applied", the sweep writes the
  flow's version over the one the approval read, so that a write of the
  approval still on its way is refused, and names that fence in the audit
  first (`proposal-fencing`). Nothing applies it again. Each claim,
  rejection, expiry, fence and resolution is named in the audit before it
  is written (`proposal-approving`, `proposal-rejecting`,
  `proposal-expiring`, `proposal-fencing`, `proposal-resolving`), and a
  promote in a cluster too (`promote-intent`): when the audit refuses that
  record, nothing is written. While the audit refuses records, nothing in
  the queue moves, and a record the queue drops meanwhile leaves no outcome
  in the audit. A proposal of
  a kind the runtime does not know, made by a later release, expires,
  audited, when it is listed or decided, or once it waited like any other.
  In a cluster, upgrade every instance before deciding again
  ([rolling a deploy](clustering.md#rolling-a-deploy-with-no-loss)).

## Where it fits

Governed mode is the seam of the whole [change-safely](change-safely.md)
loop: the agent does the work and the proving, the human owns the meaning,
and every step is on the record. Leave it off for a single-operator dev box;
turn it on where a wrong meaning is a real incident.
