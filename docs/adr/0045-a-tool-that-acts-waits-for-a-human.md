# 0045 — A tool reads at once, and a tool that acts waits for a human

- Status: Accepted, not built yet
- Date: 2026-12-03
- Amends: ADR-0006 (what calling a tool does), ADR-0024 (a new kind in the
  queue, atomic transitions, retention)

## Context

**A flow tool does nothing today.** ADR-0006 says that calling a flow that
declares `tool "…"` runs it and returns its emits. The run is a shadow
(`run_flow_on_input` builds `Engine::shadow`). Its emits are listed and
never sent. An invoke of a system fails with `not recorded`, because a
shadow run never calls a system (ADR-0032, point 4). Through a flow tool,
an agent can neither read a system nor act on one.

**An agent handling an incident needs both.** It reads the CMDB, the
tickets and the directory. Then it acts: it opens a ticket, disables an
account, isolates a host or pages someone. The product claim is that an
agent acts in the open, under a governance a human can prove afterwards.

**What exists.**
- The proposal queue (ADR-0024): a KV bucket, a card in the panel, an
  approval credential, the baseline re-checked when the approval executes,
  the audit stream, and events on `vx.proposals.events`.
- The trace record (ADR-0034), `invoke` of a connector-backed service
  (ADR-0032), and the emit id (ADR-0043).

**What an independent review of this ADR found in the code today**, at
master 7662d49:
1. **Built-in tools reach systems.** `sap_call`, `sap_send_idoc` and
   `vejas_test_connector`, and `POST /connectors/test`, stay open in
   governed mode. An agent acts through them with no approval.
2. **The business API is the agent's.**
   - The agent holds `VEJAS_TOKEN` to reach `/mcp` (ADR-0024), and that
     token runs any `/api` flow that writes.
   - Governed mode starts without `VEJAS_TOKEN`, and then the business API
     takes no credential at all.
   - Nothing checks that the approval credential differs from the agent's.
3. **Reading a source can delete a promoted version.**
   `versions::resolve_source` deletes an overlay whose parent does not
   match, and overlays are keyed by a file's stem. An agent that proposes
   a change to `flows/fixtures/x.json` deletes the promoted version of
   `flows/x.vjs`, cluster-wide, with no audit record.
4. **In a cluster, the engine never reads a service's overlay.** A
   promoted literal of a service has no effect there.
5. **The queue.**
   - Deciding is not atomic: approve, reject and expiry race, and two
     approvals both apply.
   - Two instances can give two proposals the same id, and the second
     replaces the first.
   - The bucket has no retention bound.

Points 1 to 4 exist without this ADR. They are fixed first, by their own
PRs (point 9).

## Decision

### 1. A tool reads only when everything it reaches reads

A tool reads when the whole of its run can change nothing:
- no `emit` and no `remember`, anywhere in its code;
- every invoke reaches a read:
  - a VejasScript service that reads, by the same rule;
  - or a connector-backed service whose declaration says `READS = true`.

`READS = true` holds only under these conditions:
- the driver is `http-rpc`;
- `METHOD` is written as the literal `GET` or `HEAD`;
- `READS` and `METHOD` are each assigned once;
- no header names a method, as a method override would.

Adding `READS = true` is a change like any other, approved by a human in
governed mode, and the panel lists the services that carry it. An existing
`GET` declaration gives the agent nothing until someone adds the line.

Everything else acts. That includes:
- a service the check cannot resolve, read or parse;
- a cycle;
- a depth past the engine's limit.

**The check walks every statement and expression** with exhaustive matches,
as `writes_bus` does, so a new variant of the language fails to compile
there until someone classifies it. It resolves services with the engine's
resolver (packages, exports), and keeps a visited set. It does not build on
`Program::invokes` or `Engine::systems`, which under-approximate. A test
gives the verdict for each variant.

This check carries the same tripwire as the write gate. A new primitive with
an effect must be counted here, or a tool that acts passes as a read.

### 2. One snapshot of the code

The check, the preview and the run read one set of sources: the tool's file
and every service it can reach. Each file is read once, through the
resolver the engine uses, overlays included once the engine reads them for
services.

The action's baseline is a SHA-256 over each path and its content, in a
fixed order.
- A tool that reads runs on the snapshot its check read.
- Approval reads the set again, and expires the action if any file in it
  moved.

### 3. A tool that reads runs at once, and answers

- **Live.** Called over MCP, it runs live, and its invokes reach the
  systems.
- **Bounded.** A run makes at most `VEJAS_TOOL_CALLS_MAX` invokes (20 by
  default), and fails past that.
- **No secret in its code.** The run resolves secrets only in connector
  declarations, where the engine resolves them today. `secret()` in the
  tool's code, and in the VejasScript services it reaches, yields the
  placeholder of a shadow run.
- **Its answer.** It answers with its `respond` body, as an `api` flow
  answers its caller, and with `{}` when it has none. The answer reaches the
  agent masked as the trace record masks a payload. That is a second line of
  defence. An invoke that fails answers the agent with the error, without
  retry.
- **Always recorded.** The run is a hop in the trace record, recorded
  whatever the sampler says and whatever flags the caller sends. It starts
  its own trace, and keeps the caller's trace id as a link. Governed mode
  refuses to start with the trace record off.
- **Allowed in governed mode.** A read crosses the boundary by design, and
  the record proves it after the fact. A system whose data must not reach
  another system gets no service with `READS = true` on the other side.

### 4. A tool that acts becomes an action, and waits

Called over MCP, a tool that acts makes no effect. The runtime takes these
steps.
1. **It fixes the action's id and envelope first.** The id is the action
   id, the time is now. The preview and the run both get them, so a flow
   that passes `envelope.id` on as an idempotency key sends the same
   arguments in both.
2. **It previews the run.** The preview is a run of its own;
   `vejas_preview` stays a shadow run.
   - The reads are made, live.
   - The preview records, in order, everything the run takes from outside:
     each read with its answer or its failure, and each `seen` with its
     result. This includes those inside services.
   - The emits are listed with their subject, payload and options.
   - The run stops at the first invoke that acts, wherever it sits, inside
     a service too. That invoke is listed with its arguments. A `catch`
     does not catch the stop.
   - The preview remembers nothing.

   A preview that lists no emit and reaches no invoke that acts answers as
   a read (point 3), and nothing is stored.
3. **It stores the action** in the proposal queue (`VEJAS_PROPOSALS`), kind
   `action`, with:
   - the tool, the snapshot's baseline, the input and the envelope;
   - the preview;
   - the channel that called, `created_at` (the time the bus stamped on the
     record's first revision) and `expires_at`.

   The raw answers serve the replay only. The instance that made the preview
   stores a masked copy beside them, and every display on every instance
   shows that copy. Every write of the record is capped at 512 KB, and a
   cut is said.
4. **It answers the agent at once** with `{action, status: "pending",
   preview, expires_at}`, the preview masked. The agent reads the outcome
   later with `vejas_proposals`, which takes an `id`.

At most 20 records wait in the queue at once, all kinds counted
(`VEJAS_PROPOSALS_PENDING_MAX`). Past that, the call is refused and says
why. The bound is soft: two instances can each admit one record past it.

### 5. A human approves, with the approval credential, in every mode

- **The panel decides.** Approve and reject stay panel actions, with
  `VEJAS_APPROVAL_TOKEN`. No MCP tool approves. Outside governed mode, an
  agent can still write a flow that acts on its own, so there the approval
  guards against a mistake. Governed mode makes it a boundary (point 7).
- **The human approves what they saw.** The approve request carries the
  SHA-256 of the preview the human saw, and the runtime refuses a mismatch.
- **The card shows:**
  - the tool's description and the input;
  - the reads, with their answers and when they were made;
  - the effects with their arguments;
  - where the preview stopped, and the code that runs after that point;
  - the files of the snapshot, and the time left.

  It shows text from the agent and from systems as raw text, with control
  characters made visible and lengths given, so that one host name cannot
  pass for another.
- **An action expires** `VEJAS_ACTION_TTL` seconds (900 by default) after
  `created_at`, or when its snapshot moves. The expiry is audited and
  announced. An action is a decision about the present.

### 6. An approved action runs once, on what the preview read

- **Every transition is a compare-and-set** on the revision read with the
  record: approve, reject, expiry and outcome alike. A lost race changes
  nothing and says so. Approve moves the action from `pending` to `running`
  only while `expires_at` has not passed and the snapshot still matches,
  checked in the same step.
- **Recorded first.** Before the run, the approval is written to
  `VEJAS_AUDIT` with:
  - the channel, and the actor only when the auth proxy set it (ADR-0030);
  - the action id;
  - the preview's hash.

  If the audit refuses the write, the action moves to `failed` ("not run:
  the audit refused it").
- **On what the preview read.** The run takes the action's input and
  envelope. Its reads take the recorded answers and failures, and its
  `seen` the recorded results, in order. The runtime compares, up to and
  including the first invoke that acts:
  - each emit with the preview's: subject, payload and options, as
    canonical JSON;
  - each invoke with the preview's: service and arguments.

  A difference, or a run that ends before that invoke, fails the action
  before anything that differs is made.
- **One effect that acts.** In version 1, an action makes the listed emits
  and one invoke that acts. After that invoke, the run computes and
  answers. It may emit only to subjects written as literals in its code,
  which the card lists, and at most `VEJAS_TOOL_CALLS_MAX` times. A second
  invoke that acts fails the run before it is made.
- **Each effect is audited.** Each invoke that acts is written to
  `VEJAS_AUDIT` before it is made, and again with its answer. The proof of
  an effect does not depend on the trace record's retention.
- **Its outcome is kept.** The outcome is `done` or `failed`, with:
  - the emits published and the invoke made;
  - the error, if any;
  - the masked `respond`;
  - the trace id.

  It goes to the queue (capped), to `VEJAS_AUDIT` and to
  `vx.proposals.events`. The raw answers are deleted when the action
  reaches a final state.
- **At most once.** Nothing retries an action. If it fails, the agent
  proposes it again and a human approves again. An instance that dies while
  an action runs leaves it `running`. The panel then shows it as "outcome
  unknown, see the audit", and nothing runs it again on its own.

### 7. The agent's door in governed mode

- **Two credentials are required.** `VEJAS_TOKEN` and
  `VEJAS_APPROVAL_TOKEN` must both be set and differ, or governed mode
  refuses to start (point 9).
- **The agent gets its own.**
  - `VEJAS_AGENT_TOKEN` opens `/mcp` and nothing else. In governed mode,
    `/mcp` takes only this token.
  - If set, it must differ from the other two.
  - Without it, governed mode keeps `/mcp` closed and says why, at start
    and on each request.
  - It is a runtime credential: no child process inherits it.
- **The door is a list.** In governed mode, `/mcp` serves:
  - the flow tools of point 1;
  - the built-in tools that read Vejas's own state or run in shadow;
  - `vejas_propose` and `vejas_proposals`.

  A built-in tool that reaches a system (`sap_call`, `sap_send_idoc`,
  `vejas_test_connector`) is refused there. A built-in tool added later is
  refused until someone places it on the list (point 9).
- **The door has a rate.** Governed `/mcp` takes at most 10 calls per
  JSON-RPC batch. The agent's credential has a rate, `VEJAS_AGENT_RATE`
  (60 calls a minute by default).
- **A tool's name is unique.**
  - A collision refuses both tools and says why.
  - A tool lives in a file the runtime runs: not in a disabled package,
    nor a file whose name starts with `_`.
- **A tool that acts cannot also be an `api` flow.** This is checked at
  load and again at each call.
- **Outside governed mode,** `/mcp` takes `VEJAS_TOKEN`, or
  `VEJAS_AGENT_TOKEN` when it is set.
- **The boundary assumes the agent holds nothing else**:
  - no NATS credential, since a publish on a sink's subject is an action;
  - no `VEJAS_TOKEN`, and no shell on the runtime's host;
  - no way to post to an `http-in` source, or to publish on a subject a
    connector consumes.

  The GET routes stay open to it, and the governed-mode guide lists them.

### 8. The queue, for every kind

- Every transition is a compare-and-set (point 6). A new id carries a random
  part, and `submit` creates its key and fails if it exists.
- `VEJAS_PROPOSALS` gets a `max_age` (7 days by default) and a `max_bytes`.
  The audit keeps the proof. This answers ADR-0024's open question 3.
- `vx.proposals.events` carries the id, the kind, the tool, the status and
  the times. It never carries the input, the preview or the outcome.
- `GET /proposals` takes `VEJAS_TOKEN` or the approval credential in
  governed mode, and shows only masked copies.
- The sdk's KV gets a read that returns the revision.

### 9. Fixed first, on master, before this ADR's code

- **`fix/governed-doors`:**
  - governed mode requires `VEJAS_TOKEN` and `VEJAS_APPROVAL_TOKEN`, set
    and different;
  - governed `/mcp` serves a list, refuses the built-in tools that reach a
    system, and `POST /connectors/test` takes the approval credential;
  - `vejas_vpl_check` reads only under `detects/`, up to 1 MiB, in every
    mode (it read any file on the host);
  - in a cluster, a promoted literal or version of a service is refused
    until the engine reads service overlays.
- **`fix/versions-resolver`:**
  - reading a source changes nothing: `resolve_source` never deletes, and
    the supervisor of an overlay's own flow evicts it and audits that;
  - an overlay's key is its unit's file path, hashed;
  - the baseline of a proposal, time travel and the canary takes a flow's
    file and refuses any other.

### 10. Order of the work

1. The queue (point 8).
2. The check, the snapshot and tools that read (points 1 to 3).
3. Actions, and the card (points 4 to 6).
4. The agent's door (point 7).
5. `e2e/tool-actions.sh`. It checks that:
   - a call to a tool that acts stays pending, with nothing sent;
   - an approval without the approval credential, or with the hash of
     another preview, is refused;
   - two approvals at once run the action once;
   - an expired action never runs;
   - a service changed after the preview expires the action;
   - a run whose read or effect differs from the preview stops before it;
   - a second invoke that acts fails the run before it is made;
   - a preview with no effect stores nothing;
   - a tool that reads is recorded even with `traceparent` flags `00`;
   - its answer carries no secret;
   - in governed mode, every built-in tool called with the agent's
     credential is served or refused as the list says, and `/mcp` refuses
     `VEJAS_TOKEN`.

Steps 3 and 4 open a new way to write, so each gets an independent security
review before it merges.

## Consequences

- An agent reads systems through tools, and acts through actions a human
  approves. The trace record and the audit prove both, case by case.
- **Breaking:**
  - A tool that emits no longer returns its emits: it becomes an action.
    Dry runs move to `vejas_run_flow`.
  - In governed mode, the agent needs `VEJAS_AGENT_TOKEN`, so an MCP client
    set up with `VEJAS_TOKEN` must change. Governed mode also needs
    `VEJAS_TOKEN`, distinct from the approval credential.
  - A flow that acts cannot be a tool and an `api` flow at once. The shipped
    `docs/examples/rest-api/flows/orders_create.vjs` declares both and
    emits, and changes with the code. ADR-0006's "one declaration, multiple
    surfaces" no longer holds for a flow that acts.

  `docs/MCP.md`, `concepts/agents-mcp.md`, `reference/vejascript.md` and
  the governed-mode guide change with the code.
- Every action costs a human a click. Version 1 has no list of tools that
  act without approval. Something that must act without a human is a flow
  with a source, written and approved as code.
- No existing service becomes callable by the agent on its own:
  `READS = true` is a line someone writes and a human approves.
- A preview cannot show what happens after the invoke that acts. Version 1
  bounds that part to computing, answering and emitting to literal subjects.
- An action acts on facts read when the agent called, up to 15 minutes
  earlier by default. The card shows their age.
- Raw answers sit in the KV only while their action is pending or running,
  and the bucket is bounded.
- A tool that reads loads the systems it reads, within the rate of the
  agent's credential and the bound per run.
- Governed mode needs the trace record on.
- Decisions in the queue become atomic for `set_literal` and `version` too.

## Alternatives considered

- **Keep tools as dry runs, and have the agent act through a flow with a
  source.** Every action would be a code change, approved as code, with no
  preview of its effect on the case. The grain is wrong, and it is slow
  during an incident.
- **Classify a service by its `METHOD` alone** (this ADR's first draft).
  Every existing `GET` declaration would become callable by the agent with
  its own arguments, and a computed or doubled `METHOD` could hide a POST.
  The opt-in costs one line per service.
- **Re-read at execution, and fail when an effect differs from the
  preview.** A value that changes from one read to the next, such as a
  "last seen" field, would fail actions that are sound, and the agent would
  propose them again in a loop. Acting on the facts the human saw is what an
  approval means, and the TTL bounds their age.
- **One approval per effect, pausing the run at each call that acts.** The
  run would wait minutes for a human, which means holding its state across
  instances and making flows resumable. Version 1 allows one call that acts
  instead.
- **A list of tools that act without approval**, in the manner of
  `VEJAS_AUTO_APPROVE`. The agent's reach would then depend on a list that
  is reviewed apart from the flows. Rejected for version 1.
- **Approval in the MCP client**, through its own confirmation dialog. The
  human would approve on the agent's side and from the agent's display, and
  Vejas would record nothing. A client's confirmation is welcome on top of
  this, and never in place of it.
- **No reads in a preview.** ADR-0032 keeps a shadow run away from systems
  so that a replay of the past gives the same answer twice, and because a
  call can carry a value out. A preview replays nothing: it is a run now,
  and its reads are what a tool that reads does anyway. The opt-in of point
  1 decides which systems an agent may read, and the record proves each
  read. Replays, time travel and the canary keep the rule.
- **Act at once, and let the human undo.** Most actions have no undo: a page
  sent, or an account disabled during a meeting.
