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
`tools/list` gives it as `annotations.readOnlyHint`. The verdict changes
nothing in how a tool runs: a call of it is a run that is shown, which emits
nothing and calls no system.
