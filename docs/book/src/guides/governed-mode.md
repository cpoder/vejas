# Governed mode: proposals & approvals

An agent is good at *how* — reading a dead letter, drafting the fix,
proving it against real traffic. It should not be the one who decides *what
a rule means* in production. Governed mode draws that line in the runtime:
agents **propose**, a human **approves** (ADR-0024).

## Turn it on

```
VEJAS_REQUIRE_APPROVAL=1
VEJAS_TOKEN=<the agent's credential>
VEJAS_APPROVAL_TOKEN=<the human's credential, a different value>
```

The runtime **refuses to start** in governed mode unless both tokens are set
and differ. The agent holds `VEJAS_TOKEN` to reach `/mcp`, so with one value
for both it would approve its own change. Without `VEJAS_TOKEN`, the business
API (`/api`), `/mcp` and every write take no credential at all. Earlier
versions checked only that `VEJAS_APPROVAL_TOKEN` was set, although this page
said they refused a shared one.

## What changes

**The agent's door is a list.** In governed mode `/mcp` serves each built-in
tool as the runtime's list says, and refuses a built-in tool the list does not
name:

- **Served:** the tools that read the runtime's state or run in shadow:
  `vejas_topology`, `vejas_graph`, `vejas_surface`, `vejas_language`,
  `vejas_vpl_check`, `vejas_read`, `vejas_events`, `vejas_time_travel`, the
  canary tools, `vejas_replay_literal`, `vejas_preview`, `vejas_run_flow`,
  `vejas_drivers`, `vejas_secrets` (statuses, never values), `vejas_trace`,
  `vejas_dlq`, `vejas_propose`, `vejas_proposals`, and `sap_list` and
  `sap_describe`, which read the remote system's catalog. A tool a flow
  declares (`tool "…"`) runs in shadow, a dry run.
- **Proposed instead:** the tools that change a literal
  (`vejas_set_literal`, `vejas_rollback_literal`) answer:

  ```
  approval required: submit a proposal (vejas_propose, or the panel)
  ```

- **Made by a human:** a proposal sets a literal or replaces the file of a
  flow that exists, so the other changes are refused with who makes them.
  `vejas_new_flow`, `vejas_new_connector` and `vejas_provision` add files: a
  human adds them in the repository and deploys them. `vejas_write_flow`
  says that a flow's file that exists is proposed whole (`vejas_propose`,
  kind `version`), and that a human makes any other write in the
  repository. `vejas_set_secret` says that a human writes the secret in the
  secret store itself.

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
refused, and `POST /dlq/replay|purge`, `/hold/release|probe` and
`/connectors/test` answer 409 without the `X-Approval-Token` header. The panel
asks for the token when it needs it.

**What it does not gate yet.** `VEJAS_TOKEN` also opens the business API,
where an `api` flow runs live, and `POST /reload`, the operator's reload after
a deploy. An agent that holds `VEJAS_TOKEN` and reaches the port over plain
HTTP can call both. Keep the port off the agent's network until the agent has
a credential of its own.

## The flow

1. **Agent proposes** — `vejas_propose` with the change and its *evidence*
   (a shadow-replay diff, a canary result). It cannot approve. `vejas_proposals`
   lists the queue.
2. **Human decides** — in the panel's **To review** page, or
   `POST /proposals/{id}/approve|reject` with the `X-Approval-Token`
   header, which is enough on its own even when `VEJAS_TOKEN` is set. The page
   shows the whole change before Approve, against the source the flow runs:
   every line it makes, raw, the characters that print nothing or move text
   shown as escapes, a character outside ASCII on a changed line marked, a
   credential masked at its own value. A credential is masked when it is a
   string. A number is never masked, even under a name such as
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
   moved since, the proposal expires.
3. **On approve** — the change shown executes as a normal promote would
   (hot-reload, or a [cluster-wide version](change-safely.md) in 20 ms) and
   is recorded. It is written where the source the flow runs comes from: a
   version where one runs, otherwise the file. A version whose candidate
   does not parse, a change past 500 lines or 64 KiB, and a change to a
   credential are refused when proposed. Of a name or a key written twice the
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
   `http-rpc` one. A driver decides what a unit reaches and with which
   credentials, and a version cannot add one to a file. In a cluster only a
   flow reads its version, so a change to a service goes through git too.

## Two safeguards

- **Audit outlives the queue.** The live queue is a bounded JetStream KV
  (`VEJAS_PROPOSALS`); the durable proof of who approved what is a separate
  audit stream (`VEJAS_AUDIT`) — a proposal aging out of the queue never
  takes its approval record with it.
- **No stale approvals.** The baseline is re-checked at approve time: if the
  surface moved since the proposal was made, it **auto-expires** —
  re-propose against the current state.

## Where it fits

Governed mode is the seam of the whole [change-safely](change-safely.md)
loop: the agent does the work and the proving, the human owns the meaning,
and every step is on the record. Leave it off for a single-operator dev box;
turn it on where a wrong meaning is a real incident.
