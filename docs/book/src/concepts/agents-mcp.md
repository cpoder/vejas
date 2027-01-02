# Agents & MCP

There is no builder UI to click together — the flow-writing interface *is*
an agent, and the runtime *is* the MCP server (`POST /mcp`, ADR-0006). No
sidecar, no plugin: the platform's own write path, test path and telemetry
are the [MCP tools](../reference/mcp-tools.md).
When the runtime serves TLS itself
([without a proxy](../guides/protected-deployment.md#without-a-proxy)), the
address is `https://<host>:8686/mcp`.

The loop an agent follows (enforced by the tool descriptions themselves —
the generation contract):

1. `vejas_language` — read the language and its rules first.
2. `vejas_drivers` / `vejas_surface` / `vejas_topology` — see what exists.
3. Write: `vejas_write_flow` / `vejas_new_connector` — literals for
   anything a human may want to change, `secret()` for anything
   confidential.
4. Prove: fixture + `vejas_run_flow` (pure, no side effects), probe
   connectors with `vejas_test_connector`.
5. Ship — or in governed mode, **propose**: `vejas_propose` carries the
   change *plus the evidence* (time-travel result, canary stats), and a
   human approves in the panel
   ([governed mode](../guides/governed-mode.md)).

Flows themselves can face agents: `tool "description"` exposes a flow as an
MCP tool — the platform grows its own tool surface as flows are written.
And the self-healing loop closes the circle: a dead letter → the agent
reads `vejas_dlq`, drafts a candidate, proves it on real traffic
(`vejas_time_travel`, `vejas_canary_start`), proposes with evidence → human
approves → cluster-wide promote in 20 ms → replay, from the panel in governed
mode, `vejas_dlq_replay` otherwise. A replay or a purge names its letters:
one by `seq`, a unit's by `unit`, or `all: true`.

A tool whose flow has an [`EVENT`](flows.md#what-a-flow-takes) gives it as its
`inputSchema`, so the agent knows what to send. A call with other arguments is
a failed call whose text holds every reason, which the agent can correct. A
tool that acts refuses it before anything waits for a person.

## Tools that only read

The runtime says of each flow's tool whether it only reads: it emits nothing,
remembers nothing, and every service it can call, on any branch, is code that
does the same or a
[declaration that says `READS = true`](composition.md#a-service-that-only-reads).
A service that cannot be read, that calls itself, or a chain deeper than a run
goes (32 services) counts as acting.

`vejas-runtime check` prints a line for each tool, `tool flow_order: reads` or
`tool flow_close: acts:` with the first thing found, its file and line, and
`tools/list` gives it as `annotations.readOnlyHint`. The description of a tool
that acts ends there with `A call waits for a person's approval: its answer
names an action, whose outcome vejas_proposals gives.`, where one can approve.

### A call of a tool that reads

`tools/call` over `/mcp` runs it, on the files as they were judged, with the
arguments as its message, and `received()` gives when the call came. The result's text is the body of its `respond`, `{}`
without one. A status of 400 or more, and a run that fails, give a result with
`isError: true`. A run emits nothing and remembers nothing, calls a system
`VEJAS_TOOL_CALLS_MAX` times at most (20), and a call that gets no answer is
not tried again. It begins no call once 60 s have passed (`VEJAS_RUN_SECS` when
that is lower), and a call that is out ends by the service's `TIMEOUT_MS`. A file
changed during a run changes nothing of it.

Each run is a hop in the [trace record](../guides/observability.md),
whatever the sampler and the flags of the caller's `traceparent` say. It begins
a trace of its own and keeps the tool's name (`vejas.tool`) and the caller's
trace id (`vejas.caller.trace_id`). The answer leaves once the record has taken
the run: with the record off (`VEJAS_TRACES=off`), or while the bus refuses the
record's stream, nothing is called and the call is an error, and a run that the
record's queue has no room for is not answered. When the runtime stops during a
run, the caller gets no answer and the record no hop, though the system may have
been read. A record that the stream then does not take is counted in
`vejas_trace_records_dropped_total`. With `VEJAS_TRACES_PAYLOADS=off` the hop
is kept without data. A call is refused while a secret of the workspace has not
been read.

In the code of a tool, and in a service of code that it calls, `secret()` gives
the placeholder `<secret:path/key>`, also when the value is passed on as an
argument: a secret that a system needs goes in the settings of its
declaration. The answer goes through the
[masks](secrets.md) of the record, which know the values of the secrets as they
are. A tool that rewrites one before answering gets past them, so do not write
`READS = true` on a system that sends a secret back.

### A call of a tool that acts

With `VEJAS_APPROVAL_TOKEN` set, in governed mode or not, a call that acts waits
for a person. **An approved action does what its card lists, once, and nothing
else.**

1. The agent calls the tool. The runtime runs it up to the call that acts: the
   reads are made, and nothing is sent, remembered or acted on. A run that ends
   with no such call, no message and no mark answers as a tool that reads.
2. The runtime keeps the action in the [proposal queue](../guides/governed-mode.md)
   and answers `{"action", "status": "pending", "expires_at", "preview",
   "read_it_with": "vejas_proposals"}`. `preview` is the card as text, and
   `expires_at` is in seconds since the epoch. The same tool with the same
   arguments, while that action waits or runs, answers that action and reads
   nothing. Its `status` says which, and one that runs has no `expires_at`.
3. A person reads the card, in the panel's **To review** page or in
   `GET /proposals`, and approves or rejects it with the approval token. The
   page shows what approving does and the time left, then keeps on the card
   what became of it
   ([what the card shows](../guides/governed-mode.md#actions-a-tool-that-acts)).
4. Approved, the action runs on the arguments and on what the preview read. It
   makes its call, once, then sends its messages and writes its `remember`
   marks. Nothing runs it a second time, unless a store of the bus is put back
   from a copy made before the yes: the card comes back, and a second yes runs it
   again, with the same id ([what the bus keeps](bus.md#what-the-bus-keeps)).
   Both runs read the action's id in
   `envelope.id`, and in `envelope.time` when it was asked: sent in the URL or
   the body, as in `invoke close(id: event.ticket, body: {request: envelope.id})`,
   the id is an idempotency key, by which the system knows a request that it
   already took. `received()` gives both runs the instant of `envelope.time`,
   when the call came. It cannot go in a header: a service's `HEADERS` are settings of
   its declaration, which take no argument of the call. For a service of
   `sql-rpc`, the call is its transaction: it is run once, on a connection
   opened for it.
5. The agent reads what became of it with `vejas_proposals` and the action's
   `id`: its `status` is `pending`, `running`, `done`, `failed`, `rejected`,
   `expired` or `unknown`, and `outcome` says
   [what was made](#what-the-outcome-says).

The card lists everything, so a tool that acts is written for it. It makes one
call that acts, on a line of its own and not in the values of an `emit` or a
`remember`, and after that call it reads and answers. A second call that
acts, an `emit` or a `remember` there fails the approved run: the first call was
made, no message is sent and the action is `failed`. A message written before the
call is on the card, and is sent when the approved run ends well. A tool that
[catches](composition.md) the failure of its call ends well: its messages
leave, though the action is `failed` or `unknown`. What a `try` sent and
remembered before its `catch` ran is dropped, and the action is not `done`.

A `seen` that the card found new is asked again when the approved action runs.
When a run has remembered the key since, or the memory does not answer, the
action is `failed` and makes nothing. A yes on the card is taken as it was. Two
actions that hold one key and are approved at the same moment can both act:
when the system takes an idempotency key, send the key with the call itself, in
its URL or its body.

An action is refused, and nothing is kept:

- when the masks would change something it does, or when that is nested too deep
  to be shown;
- when its card is past 500 lines or 64 KiB;
- when what is to be kept until a person decides is past 512 KiB: what was read
  is kept twice, as it came and masked, so a tool may read some 250 KiB;
- when an answer that it read is nested too deep to keep.

`VEJAS_TOOL_CALLS_MAX` bounds each run by itself. The preview makes that many
reads at most. The approved run takes those from what was read, then makes its
call that acts, which is not counted, and as many calls after it. A setting that
a declaration takes from the secret store with `secret()` is read by each run
and is not on the card: the action uses the one in force when it runs.

As for a tool that reads, the runs are recorded: while the record cannot take
them, the call is refused and nothing is called.

Without `VEJAS_APPROVAL_TOKEN` no one can approve, and the run is shown: the
answer lists what it would emit (`emits`) and a `note` that says why, nothing is
sent and no system is called, so a run that needs a system's answer is an error.
`vejas_run_flow` shows a tool's run in every case. A public runtime has no
`/mcp`.

#### What the outcome says

`outcome.status` is the action's `status`: `done`, `failed` or `unknown`.
`outcome.call` gives the `service` of the card's call, the `status` that the
system answered, the `error`, and `went`:

| `went` | What happened | The action is |
|---|---|---|
| `accepted` | The system answered a status that the service takes: one of its `ANSWERS`, or else a 2xx. | `done` when every message and mark of the card got there and the tool answered under 400, else `failed` |
| `refused` | The system answered a 4xx that the service does not take, or a database refused. The call was not made. | `failed`, also when a `catch` took the failure |
| `unclear` | The system answered another status that the service does not take: a 500, a gateway's 502 or 504, a redirect, a 2xx that `ANSWERS` does not list. It does not say whether the call was made: look at the system. | `unknown`, also when a `catch` took the failure |
| `no answer` | The request left and no answer came: a timeout, a connection cut, an answer that is not HTTP or is over 8 MiB. Whether the call was made is not known: look at the system. | `unknown` |
| `not sent` | No request left: the run did not get to the call, or no request could be made of it (a name not resolved, a refused connection, TLS, a proxy, the certificates). The call was not made. | `failed` |

`call` is `null` when the card lists no call: the action is then `done` when its
messages and marks got there and the tool answered under 400, else `failed`.

Beside it, `sent`, `not_sent` and `unconfirmed` list the subjects of the card's
messages (stored by the bus, or read by it on a subject that no stream stores;
not sent; published with no confirmation),
`remembered` and `not_remembered` the keys of its marks (written, not known to
be), `answered` the tool's own `status` and `body` when its run ended well, and
`error` why the run failed, or else why a message or a mark did not get there
(the call's own failure is in `call.error`). A message or a mark that the bus
does not take is tried again, for 30 s in all.
