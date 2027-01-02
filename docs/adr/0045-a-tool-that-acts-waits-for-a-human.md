# 0045 — A tool reads at once, and a tool that acts waits for a human

- Status: Accepted. Point 9 is built (#92, #94), point 8 for the kinds
  `set_literal` and `version` (step 1 of point 10), points 1 to 3, and part of
  point 7; the rest is not. See the amendment of 2026-12-31.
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
- The agent's door as a list (`AGENT_DOOR`, #92). A version keyed by its
  file, and a read of a source that changes nothing (#94).
- The review card of a change, an approval bound to the SHA-256 of what was
  shown, two steps to approve, and a lock per file (#97, ADR-0024's
  amendment of 2026-12-03).

**What an independent review of this ADR found in the code**, at master
7662d49:
1. **Built-in tools reached systems.** `sap_call`, `sap_send_idoc` and
   `vejas_test_connector`, and `POST /connectors/test`, stayed open in
   governed mode. An agent acted through them with no approval.
2. **The business API is the agent's.**
   - The agent holds `VEJAS_TOKEN` to reach `/mcp` (ADR-0024), and that
     token runs any `/api` flow that writes.
   - Governed mode started without `VEJAS_TOKEN`, and then the business
     API took no credential at all.
   - Nothing checked that the approval credential differed from the
     agent's.
3. **Reading a source could delete a promoted version.**
   `versions::resolve_source` deleted an overlay whose parent did not
   match, and overlays were keyed by a file's stem. An agent that proposed
   a change to `flows/fixtures/x.json` deleted the promoted version of
   `flows/x.vjs`, cluster-wide, with no audit record.
4. **In a cluster, the engine never reads a service's overlay.** A
   promoted literal of a service had no effect there; #92 refuses it.
5. **The queue.**
   - Deciding is not atomic across instances: approve, reject and expiry
     race there, and two approvals on two instances both apply. Within one
     runtime, #97's lock orders the decisions on one file.
   - Two instances can give two proposals the same id, and the second
     replaces the first.
   - The bucket has no retention bound.

Points 1 to 4 were fixed first, on 2026-12-03, by their own PRs (point 9):
1, 4 and the last two bullets of 2 by #92, and 3 by #94. The first bullet
of 2 holds until the agent has a credential of its own (point 7). Of point
5, #97 orders the decisions on one file within one runtime, with a lock per
file. Across instances they are not ordered, ids can collide, and the
bucket has no bound.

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
- `HEADERS`, if present, is a table whose names are written as literals,
  and none of them names a method (`X-HTTP-Method-Override`,
  `X-HTTP-Method`, `X-Method-Override`, in any case). With a `HEADERS`
  built any other way, the service acts.

Adding `READS = true` changes a file that declares a driver, so it is made
in the repository and deployed, never proposed (ADR-0024, amendment of
2026-12-03). The panel lists the services that carry it. An existing `GET`
declaration gives the agent nothing until someone adds the line.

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

The check, the preview and the run read one set of sources: the tool's
source and every service it can reach. Each file is read once.
- The tool's own source is the one its flow runs: its version when one
  runs, otherwise its file (ADR-0021, and ADR-0024's amendment of
  2026-12-03). Tool discovery, the tool's name and its description read the
  same source.
- A service is read from its file, which is what the engine runs
  (`Engine::service`).
- The run's engine takes every source from the snapshot and reads no file.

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
- **No secret in a tool's code.** Every run of a tool resolves secrets
  only in connector declarations, where the engine resolves them today: a
  read, the preview of an action and its approved run alike. `secret()` in
  the tool's code, and in the VejasScript services it reaches, yields the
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
   - The reads are made, live. Secrets resolve as point 3 says.
   - The preview records, in order, everything the run takes from outside:
     each read with its answer or its failure, and each `seen` with its
     result. This includes those inside services.
   - The emits are listed with their subject, payload and options, and
     each `remember` with its key and its window.
   - The run stops at the first invoke that acts, wherever it sits, inside
     a service too. That invoke is listed with its arguments. A `catch`
     does not catch the stop.
   - The preview writes no memory.
   - What is masked cannot be read, so it cannot be approved (ADR-0024). A
     preview whose emits, `remember`s or invoke that acts would carry a
     value the card masks is refused. Nothing is stored, and the agent is
     told which path, never the value. The masking is the review card's: at
     the value, with a flag, a number and `null` shown.

   A preview that lists no emit and no `remember`, and reaches no invoke
   that acts, answers as a read (point 3), and nothing is stored.
3. **It stores the action** in the proposal queue (`VEJAS_PROPOSALS`), kind
   `action`, with:
   - the tool, the snapshot's baseline, the input and the envelope;
   - the preview;
   - the channel that called, `created_at` (the time the bus stamped on the
     record's first revision) and `expires_at`.

   The raw answers serve the replay only. The instance that made the preview
   stores a masked copy beside them, and every display on every instance
   shows that copy. A preview whose record would pass 512 KB, or whose card
   would pass the bound of a change (500 lines or 64 KiB of text,
   ADR-0024), is refused: nothing is stored, and the agent is told why. A
   tool whose reads answer more narrows them at the source. Nothing an
   approval covers is cut.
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
- **The human approves what they saw.**
  - **The text of an action** is `action {tool}`, then the snapshot's
    SHA-256, then one line per part of the card, in a fixed order: the
    input, each read with its answer and its time, each emit, each
    `remember`, and the invoke that acts. Each part is canonical JSON, and a
    masked value reads as `hidden`.
  - **The hash the approval carries.** The panel computes the SHA-256 of
    the text it renders. `POST /proposals/{id}/approve` carries it in
    `diff_sha256`, as for a change.
  - **The check.** The runtime recomputes the text from the stored masked
    copy and the snapshot as it is now, never from a stored hash.
  - **The answers.** Without the hash, the approval is refused and the
    action stays pending. With another hash, or on a moved snapshot, it is
    refused and the action expires, audited with both hashes or both
    baselines, and announced.
- **Approve takes two steps**, as for a change.
  - The first click opens a confirmation in a fixed place. It names the
    action: its tool, its id, the invoke that acts with its arguments, the
    subjects of the emits, and the time left.
  - The confirmation is bound to the id and to the SHA-256 taken at that
    click. Its own button approves. It closes when the action is decided
    elsewhere or expires.
  - A click does nothing within a second of a draw, of a decision or of the
    confirmation opening. Neither does the second click of a double click.
  - Actions come first on the review page, since they expire. One that
    arrives while the page is open waits behind "N new: show", then joins
    at the end of the page. One decided or expired elsewhere is greyed
    where it stands.
- **The card shows:**
  - the tool's description and the input;
  - the reads, with their answers and when they were made;
  - the effects with their arguments;
  - where the preview stopped, and the code that runs after that point;
  - the files of the snapshot, and the time left.

  It shows text from the agent and from systems as the review card shows a
  change (ADR-0024, amendment of 2026-12-03):
  - every line whole and raw, with nothing cut;
  - the same escapes;
  - each character outside ASCII marked, and a combining mark escaped;
  - a word in two scripts flagged.

  So one host name cannot pass for another. What the agent wrote is marked
  as the agent's, and the card shows the action's id.
- **An action expires** `VEJAS_ACTION_TTL` seconds (900 by default) after
  `created_at`, or when its snapshot moves. The expiry is audited and
  announced, as a change's expiry is (`expire_with`). An action is a
  decision about the present.

### 6. An approved action runs once, on what the preview read

- **Every transition is a compare-and-set** on the revision read with the
  record: approve, reject, expiry and outcome alike. A lost race changes
  nothing and says so. Approve moves the action from `pending` to `running`
  only while `expires_at` has not passed and the snapshot still matches,
  checked in the same step.
- **The files hold still.** Approve takes the lock of each file in the
  snapshot (ADR-0024's `decision_lock`, keyed on the file itself), in the
  order of the paths. It holds them from the snapshot check to the move to
  `running`, and the run executes the snapshot it checked. So no approved
  change to one of those files lands between the check and the run. The
  locks are not held while the run calls a system. They hold within one
  runtime; across instances, the compare-and-set orders the action's own
  transitions. The snapshot names its files as the runtime does
  (`proposal_name`).
- **Recorded first.** Before the run, the approval is written to
  `VEJAS_AUDIT` with:
  - the channel, and the actor from `X-Vejas-Actor` only on a request that
    also carries `VEJAS_TOKEN`, the credential the auth proxy holds
    (ADR-0030). Without it, the channel alone;
  - the action id;
  - the hash of the text the human approved.

  If the audit refuses the write, the action moves to `failed` ("not run:
  the audit refused it").
- **On what the preview read.** The run takes the action's input and
  envelope. Its reads take the recorded answers and failures, and its
  `seen` the recorded results, in order. The runtime compares, up to and
  including the first invoke that acts:
  - each emit with the preview's: subject, payload and options, as
    canonical JSON;
  - each `remember` with the preview's: key and window. It is written when
    the run ends, with the emits;
  - each invoke with the preview's: service and arguments.

  A difference, or a run that ends before that invoke, fails the action
  before anything that differs is made.
- **One effect that acts.** In version 1, an action makes the listed emits
  and one invoke that acts. After that invoke, the run computes and
  answers. It may emit only to subjects written as literals in its code,
  which the card lists, and at most `VEJAS_TOOL_CALLS_MAX` times. A read
  is made live, as a tool that reads makes it, within the same bound. The
  run writes no memory there: a `remember` after that invoke fails the run,
  and the outcome says so. A second invoke that acts fails the run before
  it is made.
- **Each effect is audited.** Each invoke that acts is written to
  `VEJAS_AUDIT` before it is made, and again with its answer. The proof of
  an effect does not depend on the trace record's retention.
- **Its outcome is kept.** The outcome is `done` or `failed`, with:
  - the emits published and the invoke made;
  - the error, if any;
  - the masked `respond`;
  - the trace id.

  The masked `respond` is the only part cut, and the cut is said. The
  outcome goes to the queue and to `VEJAS_AUDIT`, and
  `vx.proposals.events` announces the new status (point 8). The raw
  answers are deleted when the action reaches a final state.
- **At most once.** Nothing retries an action. If it fails, the agent
  proposes it again and a human approves again. An instance that dies while
  an action runs leaves it `running`. The panel then shows it as "outcome
  unknown, see the audit", and nothing runs it again on its own.

### 7. The agent's door in governed mode

- **Two credentials are required.** `VEJAS_TOKEN` and
  `VEJAS_APPROVAL_TOKEN` must both be set and differ, or governed mode
  refuses to start (built, #92).
- **The agent gets its own.**
  - `VEJAS_AGENT_TOKEN` opens `/mcp` and nothing else. In governed mode,
    `/mcp` takes only this token.
  - If set, it must differ from the other two.
  - Without it, governed mode keeps `/mcp` closed and says why, at start
    and on each request.
  - It is a runtime credential: no child process inherits it.
- **The door is a list**, `AGENT_DOOR` (#92). In governed mode, `/mcp`
  serves:
  - the flow tools of point 1;
  - the built-in tools that read Vejas's own state or run in shadow;
  - `vejas_propose` and `vejas_proposals`;
  - two tools that read a system's metadata through a fixed operation,
    `sap_list` and `sap_describe`. Once tools that read exist, these two
    are recorded as reads are (point 3), or refused.

  A built-in tool that reaches a system and can act there (`sap_call`,
  `sap_send_idoc`, `vejas_test_connector`) is refused, and so is
  `vejas_reload`. A built-in tool added later is refused until someone
  places it on the list, and a test fails until they do
  (`the_governed_list_classifies_every_builtin_tool`).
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
- `VEJAS_PROPOSALS` gets a `max_age` (7 days by default) and a `max_bytes`,
  set on a bucket that exists too, by an update of its stream that the
  upgrade note names.
  - A pending record expires, audited, before `max_age` removes it.
  - A full bucket refuses every write, decisions included. So `max_bytes`
    leaves room for the decisions on every record the cap admits, and a
    submission past it is refused with the reason.
  - The audit keeps the proof. This answers ADR-0024's open question 3.
- `vx.proposals.events` carries the id, the kind, the file or the tool, the
  status and the times. It never carries the input, the preview or the
  outcome.
- `GET /proposals` takes `VEJAS_TOKEN` or the approval credential in
  governed mode, and shows an action's preview only as its masked copy. A
  change's payload is shown as submitted, as today.
- **The checks of the listing and of a decision are per kind.** The file's
  rules (`proposal_refusal`), the change (`UNSHOWN`) and the file's lock
  belong to `set_literal` and `version`. An action has its own checks: its
  TTL, its snapshot and its effects (point 5). An instance from before this
  ADR expires every action it lists, so a cluster takes actions once every
  instance runs a release that knows them.
- **The actor**, for every kind, comes from `X-Vejas-Actor` only on a
  request that also carries `VEJAS_TOKEN` (point 6).
- The sdk's KV has a read that returns the revision (`Kv::entry`, #94). It
  also returns the time the bus stamped on that revision, for `created_at`.

### 9. Fixed first, on master (done)

- **#92 (`fix/governed-doors`, d393659):**
  - governed mode requires `VEJAS_TOKEN` and `VEJAS_APPROVAL_TOKEN`, set
    and different;
  - governed `/mcp` serves a list, refuses the built-in tools that reach a
    system, and `POST /connectors/test` takes the approval credential;
  - `vejas_vpl_check` reads only under `detects/`, up to 1 MiB, in every
    mode (it read any file on the host);
  - in a cluster, a promoted literal or version of a service is refused
    until the engine reads service overlays.
- **#94 (`fix/versions-resolver`, 020ad6c):**
  - reading a source changes nothing: `resolve_source` never deletes, and
    the supervisor of an overlay's own flow evicts it and audits that;
  - an overlay's key is its unit's file path, hashed;
  - time travel and the canary take a flow's file. A proposal takes a
    flow's file, or outside a cluster a service's, and never a file that
    declares a driver. Any other is refused.

  #94 left open what point 2 meets: an `api` or `tool` flow served its
  file, never its version. It serves the version that runs since ADR-0021's
  amendment of 2026-12-24, so an approval of such a flow's version changes
  what it answers.
- **#97 (`fix/approval-shows-change`, d51bec1):** the review card shows the
  whole change, the approval is bound to the SHA-256 of what was shown and
  takes two steps, and a lock per file orders the decisions within one
  runtime. Point 5 reuses the card for actions.
- **#98 (73d12cb):** a refused tool says who makes the change instead, and
  the bridges read `VEJAS_CLUSTER` strictly.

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
   - a preview whose effect would carry a masked value, or past the bound
     of point 4, is refused, and nothing is stored;
   - a `remember` is on the card, and a run whose `remember` differs from
     the preview's stops before it;
   - listing the queue leaves an action pending;
   - a tool that reads is recorded even with `traceparent` flags `00`;
   - its answer carries no secret;
   - in governed mode, `/mcp` refuses `VEJAS_TOKEN`, and serves or refuses
     each flow tool as point 1 says.

Steps 3 and 4 open a new way to write, so each gets an independent security
review before it merges.

## Consequences

- An agent reads systems through tools, and acts through actions a human
  approves. The trace record and the audit prove both, case by case.
- **Breaking:**
  - A tool that emits no longer returns its emits: it becomes an action.
    Dry runs move to `vejas_run_flow`.
  - In governed mode, the agent needs `VEJAS_AGENT_TOKEN`, so an MCP client
    set up with `VEJAS_TOKEN` must change.
  - `vx.proposals.events` no longer carries a proposal's record. A
    notification flow reads the id, the kind, the file, the status and the
    times, and asks `GET /proposals` for the rest.
  - A flow that acts cannot be a tool and an `api` flow at once. The shipped
    `docs/examples/rest-api/flows/orders_create.vjs` declares both and
    emits, and changes with the code. ADR-0006's "one declaration, multiple
    surfaces" no longer holds for a flow that acts.
  - The audit takes a decision's actor from `X-Vejas-Actor` only on a
    request that also carries `VEJAS_TOKEN` (point 8). A name sent without
    it is no longer recorded, for a change as for an action.

  `docs/MCP.md`, `concepts/agents-mcp.md`, `reference/vejascript.md` and
  the governed-mode guide change with the code.
- Every action costs a human an approval, in two clicks. Version 1 has no
  list of tools that act without approval. Something that must act without
  a human is a flow with a source, written and approved as code.
- No existing service becomes callable by the agent on its own:
  `READS = true` is a line someone writes in the repository.
- A preview cannot show what happens after the invoke that acts. Version 1
  bounds that part to computing, answering and emitting to literal subjects.
- An action acts on facts read when the agent called, up to 15 minutes
  earlier by default. The card shows their age.
- Raw answers sit in the KV only while their action is pending or running,
  and the bucket is bounded.
- A tool that reads loads the systems it reads, within the rate of the
  agent's credential and the bound per run.
- Governed mode needs the trace record on.
- Decisions in the queue become atomic across instances for `set_literal`
  and `version` too. Within one runtime, #97's lock already orders those on
  one file.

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

## Amendment, 2026-12-31: tools that read are built

- **The record off.** Governed mode starts with the trace record off, and its
  tools that read are refused then, before anything is called, in place of
  "refuses to start" (point 3). A runtime that already runs goes on starting.
  Outside governed mode they are refused too, and so is every call while the
  bus refuses the record's stream.
- **A run's time.** A run begins no call once 60 s have passed
  (`VEJAS_RUN_SECS` when it is lower), and a call that is out ends by the
  service's `TIMEOUT_MS`.
- **A stop of the runtime** during a run gives the caller no answer and the
  record no hop, though the system may have been read.
- **A second guard.** Beside the walk of point 1, the engine of a tool's run
  refuses by itself an `emit`, a `remember`, and a call of a declaration that
  does not say `READS = true`.
- **The public mode** has no `/mcp`; every tool there is one that is shown.
- **Taken by the record** means held in its queue. A record that the stream
  then does not take is counted, as any hop's is.

## Amendment, 2026-12-31: actions are built

Where this differs from points 4 to 8, this holds. **An approved action does
what its card lists, once, and nothing else.**

- **After the call that acts, a run reads and answers.** It sends and remembers
  nothing more: an `emit` or a `remember` there fails the run. A message written
  before the call is on the card, and is sent once the run ended well. A message
  that holds the call's own answer cannot be written.
- **No lock**, on the files or on the action. The run executes the texts that
  the approval checked, held in memory, and the compare-and-set of the record
  orders its transitions.
- **A flow can be a tool that acts and an `api` route.** The agent's credential
  opens `/mcp` alone, so the door says who acts with an approval and who by the
  API.
- **One mask.** What the trace record hides is hidden in every part of the card.
- **Two records in the audit**: the approval, with the call and the messages,
  before anything runs, then the outcome. One without the other is an outcome
  unknown. An approval that ran nothing, another having come first, is followed
  by a record that says so (`proposal-not-run`).
- **A `running` action whose runtime stopped** becomes `unknown` after the
  claim's life, audited and announced. Nothing runs it again.
- **Who can ask.** Without `VEJAS_APPROVAL_TOKEN`, and on a public runtime, a
  tool that acts is shown, and its answer says why.
- **The setting** of an action's wait is `VEJAS_ACTION_TTL_SECS` (900, from 30
  to half `VEJAS_PROPOSALS_MAX_AGE_SECS`).
- **The same call while one waits is that one**: the same tool with the same
  arguments, on the same files. Two calls that arrive together, before either
  is queued, can give two actions.
- **The card gives way.** The effects are whole, within 500 lines and 64 KiB,
  or the action is refused. What was read is cut: a line at 200 characters, a
  value at 40 lines, and the rest is counted in one line. `GET /proposals/{id}`
  gives it whole while the action waits or runs. An ended action keeps its card
  and nothing of what it read.
- **The outcome** has a `status` (`done`, `failed` or `unknown`) and the `call`,
  with `went`: `accepted`, `refused`, `unclear`, `no answer` or `not sent`. A
  status that the service does not take is `refused` when it is a 4xx and else
  `unclear`, and the action `unknown`: it may have been made. It is noted
  where the call is made, so a `catch` does not hide it. `done` is all that the
  card lists made and an answer under 400. It lists the messages and the marks
  that got there and those that did not.
- **Four causes of `unknown`**: the runtime stopped during the action; the
  system gave no answer to the call; it answered a status that is `unclear`;
  the run lasts longer than the claim, and its outcome then replaces
  `unknown`.
- **The messages leave when the run ends well**, which a tool that catches the
  failure of its call does.
- **The id of the action** is made before the preview, and both runs read it in
  `envelope.id`: a tool can send it in the URL or the body as an idempotency
  key. `HEADERS` are settings and take no argument.
- **An action cannot be asked** when the masks would change what it does, when
  that is nested too deep to be shown, when its card is past its bound, when what
  is to be kept is past 512 KiB (what was read is kept twice), or when an answer
  read is nested too deep to keep.
- **`VEJAS_TOOL_CALLS_MAX` counts each run**, the preview's and the action's
  apart. A setting from the secret store is read by each run and is not on the
  card.

The page of an action is built.

## Amendment, 2027-01-02: what has changed since the card

Point 6: a `seen` that the preview found new is asked of the memory again, and
a key remembered since ends the run with nothing made. The same call while its
action waits or runs is that action. An approval is also bound to the values of
the environment that the tool's files read (ADR-0063).
