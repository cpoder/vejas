# MCP tools

The runtime **is** the MCP server: JSON-RPC 2.0 over `POST /mcp` (ADR-0006).
Point any MCP client at `http://<host>:8686/mcp`, with its credential as
`Authorization: Bearer <token>`. It is `https` when the runtime serves TLS
itself ([without a proxy](../guides/protected-deployment.md#without-a-proxy)).

`/mcp` takes a `POST`: a `GET` or a `DELETE` is answered 405 with
`Allow: POST`.

`vejas_set_literal`, `vejas_replay_literal`, `vejas_rollback_literal` and a
`set_literal` proposal read the fields of their schema and no other: a field
that is wanted and absent, or that is not one of them, is an error that names
it. A `value` of null is a value.

## Which credential `/mcp` takes

- **Outside governed mode**, `VEJAS_TOKEN`, or the agent's own credential,
  `VEJAS_AGENT_TOKEN`, when it is set. With neither set, `/mcp` is open, as
  every write is.
- **In governed mode** (`VEJAS_REQUIRE_APPROVAL=1`), `VEJAS_AGENT_TOKEN`
  only: `/mcp` refuses `VEJAS_TOKEN`. Without `VEJAS_AGENT_TOKEN`, `/mcp` is
  closed, and the runtime says why at start and to each request.
- The agent's credential opens `/mcp` and nothing else. Every other route
  refuses it, the reads, the `api` flows and the approval routes included.
  Outside governed mode it does on `/mcp` what `VEJAS_TOKEN` does, the
  tools that write included: only governed mode confines it to the door.
  When set, it must differ from `VEJAS_TOKEN` and `VEJAS_APPROVAL_TOKEN`,
  and `VEJAS_TOKEN` must be set too, or the runtime refuses to start. No
  process the runtime starts inherits it.
- Each call made with the agent's credential counts against its rate,
  `VEJAS_AGENT_RATE` (60 calls a minute by default). Past it, the call is
  refused with the reason, and nothing waits. In governed mode a JSON-RPC
  batch holds 10 calls at most, and a longer one is refused whole.
- Each call and request made with the agent's credential leaves a line in
  the log, with the tool, the method or the route and what became of it,
  never an argument, and counts in `vejas_agent_calls_total`
  ([governed mode](../guides/governed-mode.md)).

## What `tools/list` shows

Outside governed mode, every tool below. In governed mode, only the tools the
agent may call ([governed mode](../guides/governed-mode.md)). In both, the
tools flows declare.

A flow or a service that declares `tool "…"` is a tool named after its file:
`flow_<file>`, or `flow_<package>_<file>` in a package. It lives in a file the
runtime runs, so a file in a disabled package (`ENABLED = false`) or whose
name starts with `_` gives no tool. A name is what MCP clients take: letters,
digits, `_` and `-`, 64 characters at most, since a client may refuse
another name and the whole server with it. A file whose name gives another
is no tool. A name is unique, even to a client that ignores case: when two
files give the same name, or two that differ only in case, neither is
served. The runtime says why at start, and so does a call of the name.

`tools/list` marks each of them with `annotations.readOnlyHint`: true when its
code and every service it can call only read
([tools that only read](../concepts/agents-mcp.md#tools-that-only-read)).
A call of a tool that only reads runs it and answers the body of its
`respond`; a call of one that acts answers what it would emit, and sends
nothing.

`vejas_new_flow` and `vejas_new_connector` are listed only where an agent CLI
is installed (`VEJAS_AGENT_CMD`). The program has 5 minutes to answer: past
them it is stopped with all it started, and the tool's error says so.

## The built-in tools

Each section is the description the agent reads, word for word. A unit test
fails when they drift apart (`the_book_lists_the_tools_agents_see`).

## `vejas_topology`

List running flows, connectors and detect units with their status. Each unit has its `health` (`ok`, `failing`, `held`, `waiting`, `standby`, `stopped`), `failures` in a row, `failing_since`, `last_error_at`, `last_ok_at` and `last_error`, null once it works again. `bus` says whether the connection to the bus is up (`connected`), which nats-server it is (`server`, its version) and, when it is not, `since` when and why the last try failed (`error`). A flow or a sink that holds its message while a system is down has its `hold`: the service, since when, the last error, the probes, the next one, the messages behind (ADR-0040). A detect unit has the consumer it reads, which a unit with state names after its holding of its lease; its status says `standby` while another instance holds that lease (ADR-0020), and `held_by` names that instance, for a singleton source too. A unit that a reload or a restart starts says `waiting`, with since when, until the run it replaces has ended: it takes nothing meanwhile. `dead_letters` says how full the dead-letter queue is: `letters`, `limit` and `oldest`, when its first was stored.

## `vejas_graph`

The pipeline graph: sources, flows, composed services, destinations, connectors. A connector has the name of its unit without `connector:` (`out`, or `acme:out` in the package `acme`) and its `file` from the root. It shows the files of every package, whether or not they run: `vejas_topology` says which do.

## `vejas_surface`

The business surface of every flow: mappings, transcoding tables, constants. It shows the files of every package, whether or not they run: `vejas_topology` says which do. Each entry says the `hash` of the text it was read from.

## `vejas_language`

The VejasScript reference: grammar, builtins, and the rules for flow files and connector manifests. Read this before writing any .vjs.

## `vejas_vpl_check`

Check a detect unit (a VPL program in detects/ or in a package's detects/, run by the embedded Varpulis engine — ADR-0031): the engine's own verdict, the same refusal a running unit would give. Reads a .vpl file of 1 MiB at most in those directories, and no other file. Returns {ok, warnings}, the engine's warnings as it writes them, or {ok:false, error}.

## `vejas_read`

Read a script file (.vjs) or fixture (.json), then its SHA-256: the `baseline` that vejas_write_flow takes.

## `vejas_write_flow`

Create or overwrite a .vjs script (checked as its unit would load it, hot-reloaded, 1 MiB at most) or a .json fixture. path under flows/, connectors/, or packages/\<pkg>/flows|services|fixtures. `baseline`, when given, is the SHA-256 (hex) of the file as you read it: the write is refused when the file says something else now, with its hash. The answer holds the script's `warnings`, when it has some. A new text written out under a name that ends as a credential's is refused, unless it is a plain word, which is warned: store it and give `secret("path/key")`. Refused while a file that changed on the disk waits for a reload, the file's own unit left aside. When the unit of the file does not run, the answer says so in `not_running` with why, or `starting: true` when it has not said within 3 s: do not say then that it runs.

## `vejas_set_literal`

Rewrite one literal of the business surface in place. Leave `key` out for a whole constant. A `key` is the row of that name in a table, else `{row}/map/{field}` for a rule of a mapping, else a new row (`-` and the empty key, when no row has that name, are the whole constant). The text of that value alone is rewritten. A value that is there already writes nothing and answers `{"ok": true, "unchanged": true}`. With `baseline`, the `hash` of the entry read in vejas_surface, a file that changed since is left as it is and the answer says so, with the new hash. Refused while a file that changed on the disk waits for a reload: reload first. When the unit of the file does not run, the answer says so in `not_running` with why, or `starting: true` when it has not said within 3 s: do not say then that it runs.

## `vejas_rollback_literal`

Roll a business-surface literal back one promote (from the audit trail): each rollback takes back one more, and says when there is nothing before. Rollback is itself an audited promote — forward-only, hot-reloaded, a version in a cluster, previewable first with vejas_replay_literal. A key the promote added is removed. Returns {restored, was, rolled_back_promote_ts}. The audit goes through the masks: its record names in masked which of before and after it did not keep, and a rollback to a value that was not kept writes nothing and answers so. Refused while a file that changed on the disk waits for a reload: reload first. When the unit of the file does not run, the answer says so in `not_running` with why, or `starting: true` when it has not said within 3 s: do not say then that it runs.

## `vejas_time_travel`

Time-travel (ADR-0021): replay a window of REAL persisted traffic through a whole CANDIDATE version of a flow and diff its emissions against the current effective version, joined by stream sequence. Read-only, the bus untouched, a candidate's emits never reach a real subject. Use to preview an arbitrary rewrite (not just one literal) before promoting it. Returns {events, changed, not_recorded, results:[{seq, before, after, changed, hidden?}], differences_shown?, differences?, stopped?}: `not_recorded` counts the events left out of the comparison because a run called a system whose answer is not recorded, named in that run's `not_recorded`. A run that the shared bound refuses (VEJAS_RUNS_MAX_BYTES) ends the call with that error: nothing is compared. The replayed events are masked as the record masks them, flags and nulls kept: `hidden` names a field the code reads that the run did not see, and a rule on it may go another way live. Each run has the budget any run has (vejas_language), and the runs of one call share 10000000 steps and 30 s: once they took either, the call runs no more events, and `stopped` says how many of how many were compared. Events are read, run and let go one at a time. The results take 64 MiB of JSON at most, the events that changed nothing half of it: past it no more result is listed, the counts go on, and `differences_shown` and `differences` say how many of the changes are listed. The candidate takes at most 1 MiB. `file` is a flow's file, flows/\<name>.vjs or packages/\<pkg>/flows/\<name>.vjs: any other is refused.

## `vejas_canary_start`

Start a canary (ADR-0021): shadow-follow a flow's LIVE traffic and diff a candidate version against the current effective version as events arrive, accumulating a diff. Read-only (shadow — no real emit). Refuses if a canary is already running for the flow. At most VEJAS_CANARIES canaries run at once, 2 by default: past that a start is refused with the reason, and nothing waits; a stopped canary gives its place back once its current run ends. Auto-stops if the live version changes under it (reason in status). Each run has the budget any run has (vejas_language), and the canary keeps its last 500 results. The canaries keep 64 MiB of results' JSON at most between them: when room is needed, a stopped canary's results go first, oldest first, then a running one's. The candidate takes at most 1 MiB. `file` is a flow's file, flows/\<name>.vjs or packages/\<pkg>/flows/\<name>.vjs: any other is refused.

## `vejas_canary_status`

Read a canary's accumulating diff: {running, events, changed, not_recorded, dropped, stop_reason, results_kept, results:[{seq, before, after, changed, hidden?}]}. `results` lists a hundred at most, those that changed first, then the others, the newest first in each; `results_kept` says how many there are. `not_recorded` counts the events left out of the comparison because a run called a system whose answer is not recorded, or because the shared bound refused a run (VEJAS_RUNS_MAX_BYTES). `dropped` counts its results let go to keep the canaries' results within 64 MiB. The replayed events are masked as the record masks them, flags and nulls kept: `hidden` names a field the code reads that the run did not see, and a rule on it may go another way live.

## `vejas_canary_stop`

Stop a running canary for a flow (its shadow consumer exits; the last diff stays readable).

## `vejas_propose`

Submit a governed change PROPOSAL for a human to approve in the panel (ADR-0024) — you can propose but never approve. kind='set_literal' (payload {file, name, key, value}) or kind='version' (payload {file, candidate: whole source}). `file` is a flow's file, flows/\<name>.vjs or packages/\<pkg>/flows/\<name>.vjs, or outside a cluster a service's file, services/\<name>.vjs or packages/\<pkg>/services/\<name>.vjs: any other is refused, and so is a file that declares a driver, or a version whose candidate declares one. The proposal is kept under the file's path from the root, as the runtime names it (flows//x.vjs is kept as flows/x.vjs). A version's candidate must parse. A proposal takes at most 512 KiB of JSON, its candidate and its evidence included, and at most VEJAS_PROPOSALS_PENDING_MAX proposals (20 by default) wait at once: past either, or when the queue's bucket is full, it is refused with the reason. The proposal carries the change a person reads before approving it: a line diff of what approving writes against the source the flow runs (its version when one runs, otherwise its file), every line, a credential masked at its own value; approving writes where that source comes from. A change past 500 lines or 64 KiB is refused, so propose it in smaller parts, and so is a file whose values have more than 4 MiB of paths between them, or a path longer than 4 KiB. A proposal never changes a value the panel masks, a credential, nor which of two definitions of one runs: it is refused, and a person changes one in the secret store or in the repository. Attach `evidence` you gathered (vejas_time_travel results, vejas_canary stats) — the panel shows it below the change, marked as yours, and flags 'no evidence' loudly. The proposal is pinned to the current baseline and auto-expires if a deploy/promote moves it, or once it waited half the age the queue keeps a record (3.5 days by default). Returns the stored proposal (id, status:pending, change, created_at), with the candidate's `warnings` when it has some.

## `vejas_proposals`

List the proposal queue with status (pending/approving/approved/failed/rejected/expired) and evidence, or with `id` that one entry alone. The action of a tool that acts goes pending/running/done/failed/rejected/expired/unknown, and shows its card as `change` and, once made, its `outcome`; an expired or failed one says why in `reason`, and so does a pending one that an approval did not apply, or that was made on another file than the one here. For an `unknown` one, whether its call was made is not known: look at the system it acts on, and do not propose it again before. Read-only. Approve/reject are human panel actions, not tools.

## `vejas_replay_literal`

Shadow-replay a proposed literal change against REAL persisted traffic: hydrate the flow's recent events from JetStream (read-only, the bus untouched — falls back to the in-memory trace ring when the stream is empty or the flow has no bus source), rerun them against the current AND the patched script, and return the before/after emit diff (with `source`: jetstream|trace-ring). `not_recorded` counts the events left out of the comparison because a run called a system whose answer is not recorded. A run that the shared bound refuses (VEJAS_RUNS_MAX_BYTES) ends the call with that error: nothing is compared. The replayed events are masked as the record masks them, flags and nulls kept: `hidden` names a field the code reads that the run did not see, and a rule on it may go another way live. Each run has the budget any run has (vejas_language), and the runs of one call share 10000000 steps and 30 s: once they took either, the call runs no more events, and `stopped` says how many of how many were compared. Events are read, run and let go one at a time. The results take 64 MiB of JSON at most, the events that changed nothing half of it: past it no more result is listed, the counts go on, and `differences_shown` and `differences` say how many of the changes are listed. Nothing is written — promote with vejas_set_literal.

## `vejas_preview`

Run a flow on its fixture and return the emitted messages, `respond` (what it answers, or null) and the final pipeline.

## `vejas_run_flow`

Run any flow on a supplied input event and return its emits with their options, and `respond` ({status, body, type, base64}) when it answers (does not touch the bus). A flow that reads `envelope` is given the optional envelope ({key, headers, time, id, subject}), else an empty one. A flow that reads `received()` is given `received` (an instant, as `2027-01-01T00:39:12.123Z`), else the moment, and the answer says which.

## `vejas_events`

The most recent events processed by the flows — subject, ok/error, emitted subjects, payload preview — newest first: the newest 100 of all units, or 50 of one, since the runtime started. Optional filter: flow (e.g. "flow:stripe_alerts").

## `vejas_reload`

Rescan flows and packages; start new, stop removed, restart changed. It waits on no run: a unit restarted starts once the run it replaces has ended, and says `waiting` until then. Refused in governed mode, where a human decides when code starts: a change an approval applies reloads on its own. A unit runs the text it was loaded with until a reload takes its file. With VEJAS_API_CLIENTS_FILE set, it reads that file again too and answers `api_clients`.

## `vejas_drivers`

List the available connector drivers (name, kind, description) for writing connector manifests.

## `vejas_secrets`

The secret references declared by flows and connectors, who uses each, and whether it RESOLVES against the store — references and statuses only, never values.

## `vejas_set_secret`

Write one secret value into the store (rotation included) and restart the units that reference it. WRITE-ONLY: no surface ever returns the value.

## `vejas_test_connector`

Synchronously test one connector instance: evaluate its manifest with the real secrets and reach the remote side with the driver's probe, which can act there (an http-out probe POSTs its TEST_BODY, an exec probe runs its CMD). Returns {ok, detail} in plain words. Refused in governed mode: a human tests a connector from the panel, with the approval token.

## `vejas_provision`

Instantiate a tenant package from a template (templates/\<name>/, ${param} substitution, every file checked as its unit would load it, hot-started). Returns created files, the units `started` and those `refused` with the reason, waiting 3 s at most (a unit that has not said by then is in `starting`), and the secret references left to write. Refuses an existing package unless force (which overwrites template-rendered files). A template that writes a credential out is refused (it takes `secret()`), and a param that a `CMD` holds takes letters, digits and `_./:=@%+,-`, and does not begin with `-`. Refused while a file that changed on the disk waits for a reload and is not of a file it writes.

## `sap_list`

List SAP function modules (BAPIs/RFCs) on the live system whose name matches a pattern (SAP wildcards, e.g. "BAPI_USER*"). Needs one exec-rpc connector whose CMD starts the SAP bridge, vejas-sap-rfc: with none, or with several, the sap_* tools are refused.

## `sap_describe`

Describe a SAP function module's interface: every parameter's name, direction (import/export/changing/tables), type and length. Read this before sap_call.

## `sap_call`

Call a SAP function module (BAPI/RFC) on the live system and return its outputs. `import` values may be scalars, structures (a JSON object) or tables (an array of row objects); every EXPORT/CHANGING scalar & structure and every TABLES parameter comes back auto-marshalled from metadata. `max_rows` caps table output. E.g. func="RFC_READ_TABLE", import={"QUERY_TABLE":"T000"}. A BAPI that changes something needs `commit: true`: without it SAP saves nothing. With it, a RETURN of type E or A is rolled back and answered `ok:false`, else the change is committed. Refused in governed mode: a function can change the system, and no human approved the call.

## `sap_send_idoc`

Send an IDoc INTO SAP via transactional RFC, once for one `tid`. `control` is the EDI_DC40 control record (e.g. {TABNAM:"EDI_DC40", IDOCTYP:"MATMAS05", MESTYP:"MATMAS", SNDPRN, SNDPRT:"LS", RCVPRN, RCVPRT:"LS", DIRECT:"2"}); `data` is the array of EDI_DD40 segments ({SEGNAM, SDATA}). SAP takes one IDoc for one `tid`: pass the same one, derived from an idempotency key, each time the same IDoc is sent; a `tid` that is not 24 characters is sent as 24 digits of its SHA-256. Omit it for a new one. Returns the transaction id. Refused in governed mode: no human approved the send.

## `vejas_trace`

What happened to one business event, end to end, from the trace record (ADR-0034). With `trace_id` (32 hex digits, as /events, vejas_events and every dead letter give it): the hops the event went through, in the order they started (200 and 1 MB at most: those that failed, then the first and the last; `hops_in_record`, `not_shown` and `failed` count them all, and `read` says where the reading of a longer trace stopped), each with unit, subject, delivery attempt, flow version, the subjects it emitted, the payload it received (credential-named keys masked, vault values taken out), the statements each flow ran with their line of code, a sink's downstream answer, the error and whether it was dead-lettered. With `search` instead (an order number, a customer id, any text): the latest traces whose payloads, subjects, units or errors mention it (a tool's run also by the tool's name and by its caller's trace id), newest first; read one of them by its trace_id. `ok`, `error` and `failed` (the unit) of each are those of its whole event, `found` says how many events mention the text, whatever `limit` is, and `cut` how many of the hops read carried a long message, of which the record keeps the first 2 KB: what comes after is not searched. `unread` counts the hops of the traces listed that were not read: an event that failed there still shows `ok`. Answer from the record, not from a guess.

## `vejas_dlq`

List dead letters — poison messages parked in the DLQ (ADR-0015) instead of dropped: unit, original subject, attempts, last error, payload, each with a `seq` for replay/purge, and a `trace_id` for `vejas_trace`. Newest first, 100 unless `limit` says, at most 200; `letters` is how many the queue holds. A payload past 16 KB is cut there, and one that is not text shows its length in `bytes`.

## `vejas_dlq_replay`

Replay dead letters — re-inject each to its ORIGINAL subject, for the unit it died in alone (no other consumer of the subject runs it), so the (now corrected) flow reprocesses it, then remove it from the DLQ. The letter of an alert a stream refused (`emit`) goes to its subject for every reader. A letter that no unit would take (its unit removed, or reading another subject now) stays, and `errors` says why, as does one whose payload was cut to fit (`cut`). Name them with exactly one of `seq` (one letter), `unit` (a unit's) or `all: true`; several go back in the order their events came on the bus. `unit` and `all` take `up_to`, the last sequence to touch: a letter after it stays. Do this AFTER fixing the cause (vejas_set_literal, previewed with vejas_replay_literal). Refused in governed mode: a human replays them in the panel, after approving the fix.

## `vejas_dlq_purge`

Discard dead letters without replaying. Name them with exactly one of `seq` (one letter), `unit` (a unit's) or `all: true`. `unit` and `all` take `up_to`, the last sequence to touch: a letter after it stays. Refused in governed mode: a human discards them in the panel.

## `vejas_new_flow`

Ask the agent to write a new VejasScript flow from a natural-language request; it lands running. Refused while a file that changed on the disk waits for a reload; if one changes while the agent writes, the new file is written and does not run, and `not_running` says why.

## `vejas_new_connector`

Ask the agent to write a new connector manifest from a natural-language request (picks a driver, writes config, uses secret() for credentials); it lands running. Refused while a file that changed on the disk waits for a reload; if one changes while the agent writes, the new file is written and does not run, and `not_running` says why.
