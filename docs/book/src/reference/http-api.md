# HTTP API

One listener (`VEJAS_HTTP_ADDR`, default `127.0.0.1:8686`) serves the panel, the API
and MCP. With `VEJAS_TOKEN` set, every mutating route requires
`Authorization: Bearer <token>`. In governed mode (ADR-0024) mutating routes
answer with a didactic refusal pointing at the proposal queue. The agent's
credential, `VEJAS_AGENT_TOKEN`, opens `/mcp` and nothing else: every other
route answers it `403` (ADR-0045).

The reads are open unless `VEJAS_READ_TOKEN` is set (ADR-0048). Then every `GET`
and `HEAD` but `/healthz`, `/readyz`, `/` and `/panel` asks for `Authorization: Bearer` with
`VEJAS_READ_TOKEN` or `VEJAS_TOKEN`, or for the approval token. Without one the
answer is `401`, with `WWW-Authenticate: Bearer realm="vejas-reads"`.

With `VEJAS_API_CLIENTS_FILE` set (ADR-0049), `/api/…` asks every request for a
credential: a [client's key](../guides/expose-an-api.md#who-may-call), or a
[token of the identity provider](../guides/expose-an-api.md#with-an-identity-provider)
that names a client (ADR-0051), on the client's own routes, `VEJAS_TOKEN`, or, for a `GET` flow that writes nothing, the read token or
the approval token. Without one the answer is `401`, with
`WWW-Authenticate: Bearer realm="vejas-api"`; a client on another's route gets
`403`. A client's key or token opens nothing else. A refused token carries
`error="invalid_token"` in that header; while the provider's keys are not at hand,
a token is answered `503` with `Retry-After`.

A route that reads a JSON body answers 400, with the reason, to one that is
not JSON, is cut, too long or too slow. An empty body is no body. Time travel
and the canary need `candidate`, a golden case `flow` and `seq`.

## What is refused before a route reads it

| Request | Answer |
|---|---|
| A body that ends before its `Content-Length` | 400, `the body ended before its Content-Length`: nothing runs |
| A request line with a byte past ASCII, or that is not `METHOD target HTTP/x.y` | 400 |
| A line of the head that begins with a space or a tab (a folded header), or a header that is not `name: value` | 400 |
| A query parameter with a `%` that two hex digits do not follow, or escapes that give no UTF-8 text (the built-in routes, not `/api/…`) | 400 |
| `GET /mcp`, `DELETE /mcp` | 405, with `Allow: POST` |

A header value holds the bytes it was sent: past ASCII they are read as
Latin-1. `Connection: Upgrade` changes nothing: nothing is upgraded, and the
request is answered in HTTP/1.1. The scheme of `Authorization` (`Bearer`) is
read whatever its case.

What the API gives of the bus (`/events`, `/dlq`, the last errors in
`/topology`, shadow replays, time travel and canary results, the evidence of
proposals, `/connectors/test`) is masked as the trace record is:
credential-named keys and pairs, and every value the secret stores handed
out ([Secrets](../concepts/secrets.md)). A dead letter's payload past 16 KB
is given as its start.

## Request headers

| Header | On | Purpose |
|---|---|---|
| `Authorization: Bearer <token>` | every mutating route, and `/mcp` | Write protection, when `VEJAS_TOKEN` is set. `/mcp` takes `VEJAS_TOKEN` or `VEJAS_AGENT_TOKEN`, and in governed mode `VEJAS_AGENT_TOKEN` alone. |
| `Authorization: Bearer <token>` | every `GET` and `HEAD` but `/healthz`, `/readyz`, `/` and `/panel`, when `VEJAS_READ_TOKEN` is set | Read protection: `VEJAS_READ_TOKEN` or `VEJAS_TOKEN`. `X-Approval-Token` with the approval token reads too. |
| `Authorization: Bearer <key>` | `/api/…`, when `VEJAS_API_CLIENTS_FILE` is set | A client of the API flows (ADR-0049). |
| `Authorization: Bearer <token>` | `/api/…`, when that file has `@tokens` | A token of the identity provider that names a client (ADR-0051). |
| `X-Approval-Token: <token>` | `/proposals/{id}/approve\|reject`; in governed mode `/dlq/replay\|purge`, `/units/start`, `/hold/release\|probe`, `/connectors/test` | The human approval credential, distinct from `VEJAS_TOKEN` (ADR-0024). |
| `X-Vejas-Actor: <id>` | any mutating route | *Optional.* Records **who** made the change in the audit trail, on a request that also carries `Authorization: Bearer <VEJAS_TOKEN>`, the credential the enterprise auth proxy holds; it sets the header after authenticating a user (ADR-0030, ADR-0045 point 6). Without that credential, or without the header, the actor is `panel`. Trimmed, capped at 128 chars. |

## What a write is held to

A file is checked as its unit would load it before it is written, as
`vjs-check` and `vpl-check` do: by `/file/set`, `/surface/set`,
`/surface/rollback`, `/provision`, the generated flows and connectors, their
MCP tools, and a proposal, which is checked when it is made and again when it
is approved. What the check refuses is not written, and the answer is its
text. While a file that changed on the disk waits for a reload, the doors
that write code answer 409 with the units that wait (`not_reloaded` in
`GET /topology`), and write nothing: `POST /reload` first. The unit of the file
written does not stand in its way, unless the switch of its package
(`package.vjs`) is not the one loaded. The look comes right before the write, and
a file copied between the look and the reload that follows is taken by that
reload. A value, a rollback or a read (`GET /file`, `vejas_read`) of a file that
is not there answers 404 `there is no flows/x.vjs`. A `/provision` with `force`
that meets a package made while it ran says `was made meanwhile: try again`. The generated flows
and connectors are looked at again once the agent program has answered: if a
file changed meanwhile, the new one is written and no reload is made, and the
answer says `not_running`. A `package.vjs` is held to what its package reads of it. The files of a
template that goes over a package are each checked by themselves, since they
replace those they would be checked against; a unit that does not start then
is in `refused`. Changes to one file run one at a time on an instance.

`/file/set`, `/fixture/set`, `/provision`, `/secrets/set`, `/flows/new`,
`/connectors/new`, the canary routes and `/surface/timetravel`, and their
tools, refuse a field they do not know, by name (422). The `n` of
`/surface/replay` and `/surface/timetravel` is a whole number above 0.

Each write leaves one record in the audit (`<stream>_AUDIT`) for each file or
secret written: `kind` (`file-written`, `file-generated`, `provisioned`,
`version-applied`, `fixture-written`, `secret-set`), `actor`, the `file`,
`sha256_before` and `sha256_after`, and `bytes`, never the text; a secret's
record has its `name` alone. As for a literal, the write stands when the audit
does not take the record, and the log says so.

## Names and pages

The panel, the API and `/mcp` share one port.

- A runtime that listens on the loopback alone answers to `localhost`, the names under it, `127.0.0.0/8`, `[::1]` and the names of [`VEJAS_HOSTS`](env-vars.md). One that listens beyond the loopback answers to any name until `VEJAS_HOSTS` is set. Another `Host` is a 403. `GET /healthz` and `GET /readyz` answer by any name.
- A request that writes, on `/mcp` or by any method but `GET` and `HEAD`, is taken from the runtime's own pages, from the pages of the names in `VEJAS_HOSTS` and from a client that is no browser. A page of another site gets a 403, with a token too. An `api` flow is held to this only when it is asked by a loopback name, and takes the pages of this machine there.

Behind a proxy, pass `Host` on (nginx: `proxy_set_header Host $host;`) and add the name it serves to `VEJAS_HOSTS`. For the panel and the built-in routes a proxy may send a loopback name instead; a browser on a plain `http` address does not say which site its page is of, so the name it serves stands in `VEJAS_HOSTS` then too. An `api` flow that the pages of other sites call needs the `Host` header passed on. The [public mode](../guides/public-demo.md) serves its reads by any name.

## Health & introspection

| Route | Purpose |
|---|---|
| `GET /healthz` | Liveness. |
| `GET /readyz` · `HEAD /readyz` | Whether this instance takes a request: `200 ready`, or `503 not ready: <why>`, never cached. See ["Behind a load balancer"](../guides/clustering.md#behind-a-load-balancer). |
| `GET /metrics` | Prometheus text format — hand-rolled, always on. |
| `GET /` · `GET /panel` | The panel (single embedded HTML). |
| `GET /topology` | Units and their wiring. Each unit has its `status`, its `health` (`ok`, `failing`, `held`, `waiting`, `standby` or `stopped`), `failures` in a row, `failing_since`, `last_error_at`, `last_ok_at` and `last_error`, null once it works again ([health and failures](../guides/observability.md#health-and-failures)). A unit whose lease the bus does not write, so that no instance can take it, is `failing` and not `standby`. A detect unit whose `status` is `rebuilding` says how far it is under `rebuilding`: the messages `read`, the sequence it is `at` and the one it goes `to`. A detect unit that took a snapshot says under `snapshot_seconds` how long the last one took ([snapshot and resume](../concepts/detects.md#snapshot-and-resume)). `bus` says whether the connection to the bus is up (`connected`), `since` when it is not, and the version of its nats-server (`server`). `not_reloaded` lists the units that a reload would start, start again or stop, such as one whose file changed on the disk; it is empty when the files are what runs. Each flow says the `version` it runs and the one that `waits`, null when there is none. In a cluster whose instance has not read the versions yet, a flow says why in `version_error` instead. Each unit that reads the bus says `waits_since` and `waiting_messages` ([a unit that is behind](../guides/observability.md#a-unit-that-is-behind)). While the stream has a limit, each unit says them, and `let_go`, with how many `messages` at least went ([what waits near the stream's limits](../guides/observability.md#what-waits-near-the-streams-limits)). Each unit says when its file was last written as it was `loaded`, and `services` gives each service's file with its time and `version`: they move when a page drawn from them is out of date. A declaration that [only reads](../concepts/composition.md#a-service-that-only-reads) has `reads: true` there. One that [keeps its answers](../concepts/composition.md#an-answer-that-is-kept) also has `keeps_secs`, when its file writes the number, and since the start `from_system`, the calls made, and `from_kept`, the answers given without one. A unit that takes turns (a timer or a poll) says `turns`: `next`, and `last` once one was taken, as RFC 3339 instants. A connector, and a detect unit with state, has a `place`, the name of the file it was made for, under which it keeps what it has on the bus; a connector's is null when it keeps nothing, and a detect unit without state has none. A project with an `environments/` folder or `VEJAS_ENVIRONMENT` also has [`environment`](../guides/two-machines.md): its `name`, its `file`, how many `names` have a value, a `digest` of what they give, and `error` while the file of the last reload is not taken |
| `GET /graph` | The flow graph (drives the panel's map). A connector has the `name` of its unit without `connector:` (`out`, or `acme:out` in the package `acme`), its `file` from the root, and the subjects it reads or publishes as NATS patterns. The files of every package are shown, whether or not they run: `/topology` says which do. |
| `GET /events` | Recent traced events (ring), since the runtime started: the newest 100 of all units, or the newest 50 of one unit with `?flow=<unit>` (`flow:order_sync`, `connector:http_in`). With `&paths=1`, that unit's events come with the other hops of each one (the entries that share its trace id, the newest 200), so a page reads each path whole. Each entry names the unit, the subject, `ok` and the error, what it sent (`emits`), the beginning of its payload, its `trace_id`, and for a hop that consumed a JetStream message, that message (`stream_seq`) and which delivery of it this was (`attempt`): a retry shares its message, and a dead letter's replay names the message that died (`replay_of`). |
| `GET /traces/{trace id}` | One event end to end from the trace record (ADR-0034): its hops in the order they started, 500 and 8 MB at most (those that failed, then the first and the last), with `hops_in_record`, `not_shown` and `failed`, and `read` when the reading stopped before the end; each flow hop with the statements it ran and their code, while the file (or, for a flow promoted in a cluster, the version store) still holds the version that ran. 404 when none is, 503 when the record cannot be kept. |
| `GET /traces?search=<text>&limit=20` | The latest traces with a hop that mentions the text (payload, subject, unit, emits, error, answer, and a tool's run by its name and its caller's trace id), newest first, among the last 50 000 hops; `searched_hops` says how many it read. `ok` and `error` of each are those of its whole event, and `failed` names the unit when one did: of a message tried several times the last attempt decides, and the traces listed are read whole (50 000 hops and 5 s at most between them). `found` says how many events mention the text, whatever `limit` is. The record keeps of a message past 16 KB its size and the first 2 KB, so a text that stands further is not found: `cut` says how many of the hops read are kept so. `unread`, there when the reading of the traces listed stopped, counts their hops that were not read: an event that failed there still shows `ok`. |
| `GET /drivers` | Live driver catalog with config contracts. |
| `GET /rules?file=<path>` | The rules view (ADR-0019): N1 parameters, N2 read-only projection. |
| `GET /surface` | The business surface: editable literals, tables, spans, and the comment written above each literal (`doc`). A flow's entries are read from the source that runs, and say its `version` and the one that `waits`. An entry is read from the file, or from the version that runs: `not_reloaded` in `GET /topology` names the units whose file is newer than what runs. The files of every package are shown, whether or not they run: `/topology` says which do. Each entry says the `hash` of the text it was read from, the `baseline` of `/surface/set`. An entry that holds values of the [environment](../guides/two-machines.md) has `from`: for each, `at`, its place inside the constant (`.` between keys and places in a list, empty for the whole), `name`, then `file` when something of the value is the environment file's, and `variables`, the list of the variables that gave all or part of it. `/surface/set`, `/surface/replay` and `/surface/rollback` refuse a change of such a value. |
| `GET /shape?file=<path>` | A flow's or a service's shape, for the panel's flow page: the event fields it reads, each value it computes with the business literals it uses, its calls, its checks (the rules projection), what it sends, and the comment above each literal. |
| `GET /evictions` | Version-overlay evictions (git-wins, loud — ADR-0021). |

`POST /file/set` of a script answers its `warnings`, when it has some. The
routes are those of the files that run: [expose an API](../guides/expose-an-api.md)
says which flow has a path, and what it is answered.

In a cluster an `api` route runs the flow's promoted version when there is
one ([change safely](../guides/change-safely.md)). An instance that has not
read the versions yet answers 503 with `Retry-After: 1` and
`{"error": "..."}`, and so does every route that reads a flow.

## Files & surface

| Route | Purpose |
|---|---|
| `GET /file` · `POST /file/set` | Read / write a flow or connector file (guarded paths): `{"path", "content", "baseline"}`. `GET /file` gives `hash`, the SHA-256 of the text it answers. Sent back as `baseline`, it makes the write over what was read: 409 `{"error": "the file has changed since it was read", "hash"}` when the file says something else now. Without it the file is written whatever it says. The answer of a write gives the `hash` of what it wrote. The answer waits for the unit of the file to say whether it runs, 3 s at most: `not_running: {"unit", "reason"}` when it does not, a switched-off package included, and `starting: true` when it has not said. The answer waits until the unit runs again: about half a second for a flow, three seconds at most. Refused (409) while a file that changed on the disk waits for a reload, the file's own unit left aside. |
| `POST /surface/set` | Edit one literal through the product write path (targeted restart): `{"file", "name", "key", "value"}`, with `key` as below. In a cluster it writes the flow's version over the entry it read: 422 when another write came since, 503 when the bus did not answer the write, which can land later (read the flow's version before promoting again). Without a cluster it writes the file, or a version when the flow runs one. The answer is `{"ok": true, "file", "name", "key"}`, `key` null for the whole constant, or `{"ok": true, "unchanged": true}` when the value is there already and nothing was written. A write says `not_running` or `starting` as `/file/set` does. Refused (409) while a file that changed on the disk waits for a reload: any unit's, the flow's own included; where a version is written, the flow's own only. With `baseline`, the `hash` of the entry as `/surface` gave it, a file that says something else now is left as it is: 409 `{"error": "the file has changed since it was read", "hash"}`. |
| `GET /fixture` · `POST /fixture/set` | Per-flow test fixtures. |
| `GET /preview?file=<path>` | Run a flow against its fixture without publishing: its `emits`, and `respond`, what it answers, or null. |
| `POST /flows/new` · `POST /connectors/new` | Create from the panel/agent. The agent program has 5 minutes to answer: past them it is stopped with all it started, and the answer (422) says so. Refused (409) while a file that changed on the disk waits for a reload, before the agent is asked. A file that changes while the program is at work makes no reload: the new file is written and does not run, and `not_running` names the units that wait. Else the answer says `not_running` or `starting` as any write does. |
| `POST /connectors/test` | Connector probe: reaches the system with the real secrets, and some probes act there (an `http-out` probe POSTs its `TEST_BODY`, an exec probe runs its `CMD`). In governed mode it wants `X-Approval-Token`. |
| `POST /reload` | Reads the file of the [environment](../guides/two-machines.md) again, then the units whose files or values changed start again. While that file cannot be read as meant, the former values run and the answer says `environment`: `{"error": "..."}`. With `VEJAS_API_CLIENTS_FILE` set, reads that file again too, and answers `api_clients`: `{"clients": 2}`, or `{"kept": true, "why": "..."}` when the file is wrong; `vejas_reload` and the control subject's `reload` answer the same, and the reload that follows a write reads the file too, its refusal in the log. Reload units after a change of files on the disk. A unit runs the text that the start of the runtime, or the last reload that took its file, read, and whatever starts it again (a secret set, a version written, a restart) keeps that text. A service, and what a flow answers over `api` or `tool`, are read at each call. |

## Failure handling

| Route | Purpose |
|---|---|
| `GET /dlq` | Dead letters with death envelopes (version-tagged), newest first, each with its `traceparent` and, beside it, the `trace_id` that `/traces` takes. A payload that is not text shows its length in `bytes`. The list holds the newest 200 (fewer on a public demo); `letters`, beside `dead_letters`, is how many the queue holds. |
| `POST /dlq/replay` · `POST /dlq/purge` | Explicit replay / purge (ADR-0015), audited. The body is exactly one of `{"seq": 5}`, `{"unit": "flow:orders"}` or `{"all": true}`; anything else is 400. The last two take `up_to`, a sequence: a letter after it is not touched. A replay goes to the unit whose letter it is, and no other consumer of its subject runs it; a letter that no unit would take (its unit removed, or reading another subject now) stays, and `errors` says why. In governed mode they want `X-Approval-Token`. |
| `POST /units/start` | Give a flow, a sink or a detect unit without state what its subjects hold from a place on (ADR-0047): `{"unit": "flow:orders", "from": "first"}`, or `{"seq": 900}` or `{"time": "2026-12-01T00:00:00Z"}` for `from`. Answers `{"ok": true, "unit": …, "from": <seq>, "messages": <how many wait>}`. 404 when the unit has no consumer, 409 for a unit with state, 422 for any other `from` or a sequence past the stream's end. Audited; in governed mode a person's, as a replay of dead letters. |
| `POST /hold/release` · `POST /hold/probe` | On a flow or a sink that holds its message while a system is down (`{"unit": "flow:pay"}`, `{"unit": "connector:crm_out"}`; ADR-0040): let go of the message, which its catch or the dead letters take, or try now. Audited, and answered once the unit took it. 409 when it holds nothing on this instance. In governed mode they want `X-Approval-Token`. |

## Versions, time-travel, canary (ADR-0021)

| Route | Purpose |
|---|---|
| `POST /surface/timetravel` | Candidate vs live over a window of persisted real traffic. Its runs have 30 s together, and its results 64 MiB: past either the answer says so (`stopped`; `differences_shown` of `differences`). `/surface/replay` answers the same way. |
| `POST /surface/canary/start` · `/stop` · `GET /surface/canary?file=<path>` | Shadow canary on live traffic. At most `VEJAS_CANARIES` canaries run at once, 2 by default: past that a start is refused (429) with the reason, and nothing waits. `GET` lists a hundred results at most, those that changed first, then the others, the newest first in each; `results_kept` says how many there are. |
| `POST /surface/replay` | Replay literal history (ADR-0018): `{"file", "name", "key", "value", "n"}`, with `key` as below. |
| `POST /surface/rollback` | Forward-only rollback of a literal: `{"file", "name", "key"}`, with `key` as below, one promote at a time; in a cluster it writes the flow's version, or removes it. 422 when there is nothing to take back, 409 when this instance's file is not the version's, 503 when the bus did not take a write. Refused (409) while a file that changed on the disk waits for a reload, as `/surface/set` is. Says `not_running` or `starting` as `/file/set` does. |

`key` says which value of the constant `name`. Left out or null, it is the
whole constant. Otherwise it is the row of that name in a table, whatever
the name; else `<row>/map/<field>`, the rule of the mapping that row holds;
else `-` or the empty key, the whole constant; else a new row of the table.
A key with `/map/` that names no rule is refused, and so is a `key` that is
neither a text nor null. Only the text of that
value is rewritten.

`/surface/set`, `/surface/replay` and `/surface/rollback`, their MCP tools and
a `set_literal` proposal read `file`, `name`, `key` and `value` (a rollback no
`value`, a replay `n` too). `file` and `name` are wanted, and `value` where it
is read: null, written, is a value. A field that is wanted and absent, or that
is not of these, is refused by name: 422, or the tool's error.

## Governance (ADR-0024)

| Route | Purpose |
|---|---|
| `GET /proposals` | The proposal queue. Each proposal carries `change`: the line diff approving writes (`lines`), and the SHA-256 of its text (`sha256`). Its `status` is `pending`, `approving`, `approved`, `failed`, `rejected` or `expired`; a failed or expired one says why in `reason`. `payload.candidate` is given with the credentials that the change masks read as `<masked>`. An entry of kind `action` (a [tool that acts](../guides/governed-mode.md#actions-a-tool-that-acts)) has `tool`, `about`, `version`, `trace_id`, `change` (its card), `expires_at` while `pending`, `outcome` once it ran, and `audit` when the audit refused the record of that outcome; its `status` is `pending`, `running`, `done`, `failed`, `rejected`, `expired` or `unknown`. In governed mode it takes `VEJAS_TOKEN` or `X-Approval-Token`, and answers 401 without either. |
| `GET /proposals/{id}` | One entry of the queue, as `GET /proposals` gives it, behind the same credentials; 404 when the queue holds none of this id. An action that waits or runs has beside it what its card may cut, whole and masked: `input`, what the agent gave; `reads`, each read with its `service`, `args`, `at` (seconds since 1970) and its `answer` or how it `failed`, and each key `seen` with whether it was `held`; and `files`, each with its `path` and `sha256`. |
| `POST /proposals` | Submit a proposal, as the `vejas_propose` tool does, from the panel: `{"kind", "payload", "evidence"}`, with the same kinds, bounds and refusals (422). It takes the write token, as every route that changes something, in governed mode too, and writes no file. The author is `X-Vejas-Actor`, else `panel`. The answer is the proposal, with its `id` and `status`. |
| `POST /proposals/{id}/approve` · `/reject` | Human decision — requires `X-Approval-Token` (distinct credential). Approve takes `{"diff_sha256": "<hex>"}`, the SHA-256 of the change shown: without it the approval is refused (422), and with another one, on a source that moved, or on a change to a masked value, the proposal expires (422). Approvals of one file run one at a time. A file that changes while its approval is made is not written, and the proposal fails. An approval that was applied says `not_running` or `starting` as a write does. While a file that changed on the disk waits for a reload, an approval that writes a file is refused (409) with the units' names, ten at most, nothing is written and the proposal stays pending: `POST /reload`, then read the change again. An approval that writes a version looks at the proposal's own unit alone. In a cluster, 409 is also the answer of an instance whose file is not the one the change was made on. Of two decisions at once, on one instance or two, one is taken and the other is refused (422) with what the proposal became. An approval writes to the audit what it will apply before it claims the proposal: when the audit refuses that record, nothing is written, the proposal stays pending, and the approval answers 503. It answers 503 too when the bus did not answer its write, which can land later, and the change does not run yet, when what the flow runs could not be read, or when the audit refuses the record of its failure: the proposal stays `approving` until the queue resolves its claim, ten minutes at most, by what the flow runs. When the audit refuses the record of a change applied, the answer is 200 with an `outcome` that says so, and the queue resolves the claim the same way. For an action, `diff_sha256` is that of its card, an approval answers 200 `{"ok", "proposal"}` once the action ran, whatever its outcome (`ok` is true when it is `done`, and `recorded` says why when the queue did not take the outcome), and it answers 503, the action still pending, when the run would not be recorded or the audit refuses the record of the approval. |

## Curation & provisioning

| Route | Purpose |
|---|---|
| `POST /events/golden` | Capture a ring event as a curated test case (golden traffic): `{"flow", "seq", "ts"}`. `seq` is the event's place in the ring, which starts again with the runtime: with `ts`, its time, 409 `this event is no longer kept: nothing was saved` when the place names another event. Without `ts` the event at the place is taken. |
| `POST /provision` | Instantiate a tenant package from a template. In a file whose driver has a `CMD`, a param that the `CMD`, or a constant it names, holds takes letters, digits and `_./:=@%+,-` and does not begin with `-`; a template gives a credential with `secret()`, and the slug is not `default`. It waits 3 s at most for each unit it made: `started` names those that run, `refused` those that do not, each with its `reason`, and `starting`, when present, those that have not said yet. A new package takes its name once all its files are written, in `packages/.<slug>.new` before. With `force`, a package that is there is written over file by file: the same request with `force` puts right one that a stop cut. Refused (409) while a file that changed on the disk waits for a reload and is not of a file it writes. |
| `GET /secrets` · `POST /secrets/set` | Secret paths (values never returned). A set starts again the units whose running text names the secret, a unit whose file waits for a reload on the text it had. |

## Agents

| Route | Purpose |
|---|---|
| `POST /mcp` | JSON-RPC 2.0 — the runtime **is** the MCP server. It takes `VEJAS_TOKEN` or `VEJAS_AGENT_TOKEN`. In governed mode it takes `VEJAS_AGENT_TOKEN` alone, is closed (403) without it, and refuses a batch of more than 10 calls (400). A call on the agent's credential past `VEJAS_AGENT_RATE` is refused (429). So is a request on the agent's credential while it holds its share of the request slots, with the reason: `VEJAS_AGENT_INFLIGHT` (2 by default), and never `VEJAS_HTTP_MAX_INFLIGHT` less one, so that one slot stays for a request that is not the agent's. A call runs to its end when its client goes away; each run it makes has a budget (see [VejasScript](vejascript.md)). Each call and request on the agent's credential, a refused one included, leaves a line in the log and counts in `vejas_agent_calls_total`. See [MCP tools](mcp-tools.md). |
| `POST /ingest/<suffix>` *(http-in connector, own port)* | Webhook ingestion → `vx.<suffix>` on the bus, 202 after the JetStream pub-ack, answering `{"published":"vx.<suffix>","trace_id":"…"}`; a caller's `traceparent` is continued. At most `MAX_CONNECTIONS` at once (default 512), then a 503, or a closed connection when many ask at once; nothing is taken in either case. The path ends at the first `?`: a query is no part of the subject. The body is what `Content-Length` says. A `POST /ingest/…` without a `Content-Length`, or with a chunked body, gets 411; a body that stops before that length 408, and nothing of it is read or checked; a request over 1 MiB, head and body, 413; a `Content-Length` that is not one number 400; and the connection closes. Once the connector stops or starts again (a reload, a changed or removed manifest, a changed secret), a connection that is open takes nothing more: a request read whole after that gets 503 with `Retry-After: 1` and `Connection: close`, and is not published. Sent again, it meets the settings of now, if the connector still runs. Every answer to a request is JSON, but the 503 past `MAX_CONNECTIONS`, which has no body. A body larger than the bus takes (its server's `max_payload`) gets 413 too; the request headers that go on the bus with it (ADR-0042) give way first. With `SIGNATURE` in the manifest, a request without its sender's valid signature gets 401 and is not published (see [expose an API](../guides/expose-an-api.md)). |
