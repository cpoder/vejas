# 0045 — A tool reads at once, and a tool that acts waits for a human

- Status: Accepted, not built yet
- Date: 2026-12-03
- Amends: ADR-0006 (what calling a tool does), ADR-0024 (a new kind in the
  queue, and atomic decisions)

## Context

**A tool does nothing today.** ADR-0006 says that calling a flow that
declares `tool "…"` runs it and returns its emits. The run is a shadow
(`run_flow_on_input` builds `Engine::shadow`). Its emits are listed and
never sent. An invoke of a system fails with `not recorded`, because a
shadow run never calls a system (ADR-0032, point 4). A tool is therefore a
dry run. Through a tool, an agent can neither read a system nor act on one.

**An agent handling an incident needs both.** It reads the CMDB, the
tickets and the directory. Then it acts: it opens a ticket, disables an
account, isolates a host or pages someone. The product claim is that an
agent acts in the open, under a governance a human can prove afterwards.
Today the only way for an agent to act is to write a flow with a source,
which is a code change, and nothing shows the effect on the case at hand.

**What exists.**
- The proposal queue (ADR-0024): a KV bucket, a card in the panel, a
  distinct approval credential, the baseline re-checked when the approval
  executes, the audit stream, and events on `vx.proposals.events`.
- The trace record (ADR-0034), and `invoke` of a connector-backed service
  (ADR-0032).
- The emit id (ADR-0043).

**Four gaps in what exists.**
1. Nothing tells a tool that reads from a tool that acts.
2. The agent holds `VEJAS_TOKEN`, since it reaches `/mcp` with it
   (ADR-0024). That token also runs any `/api` flow that writes, live. In
   governed mode this is an action nobody approved, reachable through the
   other door.
3. Deciding a proposal is not atomic. `decide_proposal` checks that the
   proposal is pending, applies it, then writes its new status. Two approvals
   at once both apply. For `set_literal` and `version`, that writes the same
   thing twice. For an action, it would act twice.
4. A proposal id is `p-<second>-<counter of the process>`, and `submit`
   overwrites its key. Two instances that take a proposal in the same second
   give it the same id, and the second one replaces the first.

## Decision

### 1. The runtime tells a tool that reads from a tool that acts

A tool acts when its run can change something outside itself. That is the
case when:
- it emits, anywhere in its code (as `writes_bus` reads it);
- or it invokes a service that acts. A VejasScript service acts by the same
  rule, read through its own invokes. A connector-backed service acts,
  unless its driver is `http-rpc` and its `METHOD` is `GET` or `HEAD`.

What the check cannot resolve acts:
- a service it does not find;
- a declaration that does not parse;
- a driver other than `http-rpc`, such as `exec-rpc`.

The check reads the effective source when the tool is called, because
`METHOD` is a business literal and can change live.

`remember` does not make a tool act: it writes the tool's own memory, which
no other unit reads.

This check carries the same tripwire as the write gate. A new primitive with
an effect must be counted here, or a tool that acts passes as a read.

### 2. A tool that reads runs at once, live, and answers

- Called over MCP, it runs live. Its invokes reach the systems, as those of
  an `api` flow do.
- It answers with its `respond` body, as an `api` flow answers its caller,
  and with `{}` when it has none. An invoke that fails answers the agent with
  the error. There is no retry, since there is no message to redeliver.
- The answer reaches the agent masked as the trace record masks a payload:
  credential names masked, vault values taken out. An agent never reads a
  secret through a tool.
- The run is a hop in the trace record, unit `tool:<name>`. Activity and
  `vejas_trace` show it: the channel that called, the input, the calls and
  their answers.
- It runs in governed mode too, since a read changes nothing.

### 3. A tool that acts becomes an action, and waits

Called over MCP, a tool that acts makes no effect. The runtime does three
things.
1. **It previews the run.**
   - The reads are made, live, as in point 2.
   - The emits are listed.
   - The run stops at the first invoke of a service that acts, which is
     listed with its arguments. A `catch` does not catch that stop.
   - The preview remembers nothing, and it is a hop in the trace record.
2. **It stores an action** in the proposal queue (`VEJAS_PROPOSALS`), of kind
   `action`. The record holds:
   - the tool, its file, the baseline (the hash of the effective source) and
     the input;
   - the preview, with the answers of its reads as they came back;
   - the channel that called, `created_at` and `expires_at`.

   The record is capped at 512 KB. A preview that read more is refused, and
   the tool call says so.
3. **It answers the agent at once** with `{action, status: "pending",
   preview, expires_at}`, the preview masked. The agent reads the outcome
   later with `vejas_proposals`, which takes an `id`.

At most 20 actions wait at once (`VEJAS_ACTIONS_PENDING_MAX`). Past that, a
tool that acts is refused and says why, so an agent cannot bury the human
under requests.

The queue stays one list (ADR-0024). An operator reads proposals and actions
in the same card, and a flow can route `vx.proposals.events` to whoever is
on call.

### 4. A human approves, with the approval credential, in every mode

- Approve and reject stay panel actions, `POST /proposals/{id}/approve`
  and `/reject`, with `VEJAS_APPROVAL_TOKEN`. No MCP tool approves.
- This holds in every mode: the approve route already wants the approval
  credential, governed or not. Outside governed mode, an agent can still
  write a flow with a source that acts on its own, so there the approval
  guards against a mistake and not against a hostile agent. Governed mode
  makes it a boundary (point 7).
- The panel shows:
  - the tool's description and the input;
  - the reads with their answers, and when they were made;
  - the effects with their arguments;
  - where the preview stopped, and the lines of code that run after that
    point on the answer;
  - the flow version, and the time left.
- An action that waits too long expires: after `VEJAS_ACTION_TTL` seconds
  (900 by default), or when the flow's baseline moves. The expiry is audited
  and announced like a proposal's. An action is a decision about the
  present, and an hour later the incident has moved on.

### 5. An approved action runs once, on what the preview read

- **Once.** Approve moves the action from `pending` to `running` with a
  compare-and-set on its KV revision. Only the request that wins runs it,
  whichever instance it reaches.
- **Recorded first.** Before the action runs, the approval is written to
  `VEJAS_AUDIT`, with:
  - the approver, from `X-Vejas-Actor` (ADR-0030);
  - the action id;
  - the hash of the preview.

  If the audit refuses the write, nothing runs. An action without its proof
  does not happen.
- **On the approved version.** The baseline is checked again at that
  moment, as ADR-0024 does for a proposal. If it moved, the action expires.
- **On what the preview read.** The run takes the approved input. Its reads,
  up to the point where the preview stopped, take the answers the preview
  got, in the same order. The effects it makes up to that point are then the
  ones the human saw. The runtime checks this:
  - same subject and payload for an emit;
  - same service and arguments for an invoke.

  It stops before any read or effect that differs, and the action fails
  with the difference. Past the point where the preview stopped, the calls are live,
  as the approved code says.
- **Its id goes with it.** The run's `envelope.id` is the action id, so a
  flow can pass it to the system it calls as an idempotency key.
- **Its outcome is kept.** The outcome is `done` or `failed`, with:
  - the effects made, and the error if any;
  - the `respond` body, masked;
  - the trace id.

  It goes to the queue, to `VEJAS_AUDIT` and to `vx.proposals.events`.
- **At most once.** Nothing retries an action. If it fails, the agent
  proposes it again and a human approves again. An instance that dies while
  an action runs leaves it `running`. The panel then shows it as "outcome
  unknown, see the trace", and nothing runs it again on its own.

### 6. The dry run stays, under its own name

A tool no longer returns the emits of a dry run. `vejas_run_flow` keeps
doing that for any flow: it runs the flow in shadow on an input and
returns its emits. ADR-0006 is amended to say so.

### 7. In governed mode, the agent has its own credential and one door

- **`VEJAS_AGENT_TOKEN`** opens `/mcp` and nothing else. In governed mode,
  `/mcp` takes only this token. The other two keep their roles:
  - `VEJAS_TOKEN` stays with the systems that call the business API, and
    with the operator;
  - `VEJAS_APPROVAL_TOKEN` stays with the human who approves.
- **The three must differ.** Otherwise governed mode refuses to start, as
  ADR-0024 refuses a shared approval credential. Without
  `VEJAS_AGENT_TOKEN`, governed mode keeps `/mcp` closed and says why, at
  start and on each request.
- **A tool that acts cannot also be an `api` flow.** The runtime refuses to
  load such a flow. Otherwise the business door would run, unapproved, what
  the agent's door holds back.
- **Outside governed mode, nothing changes.** `/mcp` takes `VEJAS_TOKEN`, or
  `VEJAS_AGENT_TOKEN` when it is set.
- **The boundary assumes the agent holds nothing else**: no NATS
  credential, since a publish on a sink's subject is an action; no
  `VEJAS_TOKEN`; no shell on the runtime's host. The governed-mode guide says
  so.

### 8. Fixes to the queue, for every kind

- Every decision moves its proposal with a compare-and-set on its revision,
  so that two approvals at once apply it once.
- A new id carries a random part, and `submit` creates its key and fails if
  the key exists.

### 9. Order of the work

1. The queue fixes of point 8, in a small PR of their own.
2. Tools that read: the check of point 1, the live run, the masked answer
   and the hop.
3. Actions:
   - the preview and the stored answers;
   - the kind in the queue;
   - the approve path, with the compare-and-set, the audit written first,
     the replayed reads and the check of the effects;
   - the outcome, and the card in the panel.
4. The agent's credential, and the refusal of a tool that acts and is also
   an `api` flow.
5. `e2e/tool-actions.sh`. It checks that:
   - a call to a tool that acts stays pending, with nothing sent;
   - an approval without the approval credential is refused;
   - two approvals at once run the action once;
   - an expired action never runs;
   - a run whose effect differs from the preview stops before it;
   - governed mode refuses `VEJAS_TOKEN` on `/mcp`;
   - the answer of a tool that reads carries no secret.

Steps 3 and 4 open a new way to write, so each gets an independent security
review before it merges.

## Consequences

- An agent reads systems through tools, and acts through actions a human
  approves. The trace record and the audit prove both, case by case.
- **Breaking:**
  - a tool that emits no longer returns its emits: it becomes an action,
    and dry runs move to `vejas_run_flow`;
  - in governed mode, the agent needs `VEJAS_AGENT_TOKEN`, so an MCP client
    set up with `VEJAS_TOKEN` must change.

  `docs/MCP.md`, `concepts/agents-mcp.md`, `reference/vejascript.md` and the
  governed-mode guide change with the code.
- Every action costs a human a click. Version 1 has no list of tools that
  act without approval. Something that must act without a human is a flow
  with a source, written and approved as code.
- The check trusts the declared `METHOD`. A `GET` that changes something on
  the remote side passes for a read. The declaration is code like the rest,
  and in governed mode a human approved it.
- A preview cannot show what happens after the first call that acts. The
  human approves that part as code, and the panel shows it.
- An action acts on facts read when the agent called, up to 15 minutes
  earlier by default. The panel shows their age. A human who finds them too
  old rejects the action, and the agent proposes it again.
- The queue keeps the raw answers of a preview, which can be business data,
  and shows them masked. The bus already keeps raw business events in its
  streams, so the KV adds no new kind of data at rest.
- A tool that reads loads the systems it reads, at the pace of the agent.
  Version 1 has no rate limit.
- Decisions in the queue become atomic for `set_literal` and `version` too.

## Alternatives considered

- **Keep tools as dry runs, and have the agent act through a flow with a
  source.** Every action would be a code change, approved as code, with no
  preview of its effect on the case. The grain is wrong, and it is slow
  during an incident.
- **Re-read at execution, and fail when an effect differs from the
  preview.** A value that changes from one read to the next, such as a
  "last seen" field, would fail actions that are sound, and the agent would
  propose them again in a loop. Acting on the facts the human saw is what an
  approval means, and the TTL bounds their age.
- **One approval per effect, pausing the run at each call that acts.** The
  run would wait minutes for a human, which means holding its state across
  instances and making flows resumable. That is too heavy for version 1.
- **A list of tools that act without approval**, in the manner of
  `VEJAS_AUTO_APPROVE`. The agent's reach would then depend on a list that
  is reviewed apart from the flows. Rejected for version 1.
- **Approval in the MCP client**, through its own confirmation dialog. The
  human would approve on the agent's side and from the agent's display, and
  Vejas would record nothing. A client's confirmation is welcome on top of
  this, and never in place of it.
- **No reads in a preview.** ADR-0032 keeps a shadow run away from systems
  so that a replay of the past gives the same answer twice. A preview replays
  nothing: it is a dry run now, and its reads are what a tool that reads
  does anyway. Replays, time travel and the canary keep the rule.
- **Act at once, and let the human undo.** Most actions have no undo: a page
  sent, or an account disabled during a meeting.
