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
arguments as its message. The result's text is the body of its `respond`, `{}`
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
   arguments, while that action waits, answers that action and reads nothing.
3. A person reads the card, in the panel's **To review** page or in
   `GET /proposals`, and approves or rejects it with the approval token
   ([what the card shows](../guides/governed-mode.md#actions-a-tool-that-acts)).
4. Approved, the action runs on the arguments and on what the preview read. It
   makes its call, once, then sends its messages and writes its `remember`
   marks. Nothing runs it a second time. Both runs read the action's id in
   `envelope.id`, and in `envelope.time` when it was asked: sent in the URL or
   the body, as in `invoke close(id: event.ticket, body: {request: envelope.id})`,
   the id lets the system know a request that it already took.
5. The agent reads what became of it with `vejas_proposals` and the action's
   `id`: its `status` is `pending`, `running`, `done`, `failed`, `rejected`,
   `expired` or `unknown`, and `outcome` says what was made, what the system
   answered and which messages left.

The card lists everything, so a tool that acts is written for it. It makes one
call that acts, and after that call it reads and answers. A second call that
acts, an `emit` or a `remember` there fails the approved run: the first call was
made, no message is sent and the action is `failed`. A message written before the
call is on the card, and is sent once the call was made and the run ended well.
An action is refused, and nothing is kept, when the masks would change something
it does or when its card is past 500 lines or 64 KiB.

As for a tool that reads, the runs are recorded: while the record cannot take
them, the call is refused and nothing is called.

Without `VEJAS_APPROVAL_TOKEN` no one can approve, and the run is shown: the
answer lists what it would emit (`emits`) and a `note` that says why, nothing is
sent and no system is called, so a run that needs a system's answer is an error.
`vejas_run_flow` shows a tool's run in every case. A public runtime has no
`/mcp`.
