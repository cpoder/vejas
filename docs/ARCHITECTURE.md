# Vejas — Architecture

This describes the system **as built**. Target-state components not
yet implemented are marked _(planned)_ and specified in the ADRs and ROADMAP.

## Repository layout

```
sdk/                      the connector crate, vejas-connector (ADR-0038): what every driver is
                          written against, the runtime's and the standalone ones alike
  src/lib.rs              Config, Ctx, the Driver trait
  src/hop.rs              the Host and the hop event: what a connector reports of each hop
  src/sink.rs             the sink loop: what a sink has in hand, whose fault a failure is, dead letters
  src/hold.rs             the hold of a flow or a sink while a system is down (ADR-0040)
  src/bus.rs              the bus (ADR-0035)
  src/trace.rs            the trace context (ADR-0034)
  src/span.rs             a hop's span
  src/dlq.rs, offsets.rs, pull.rs, clock.rs
core/                     the runtime (Rust, one binary)
  Cargo.toml
  src/main.rs             the start of the process
  src/command_line.rs     the commands: their table, the usage, what each does
  src/units.rs            what runs: the scan, start, replace, reload, connectors' supervisor
  src/flows.rs, flows/    a flow's loop, the hold, what becomes of a run
  src/detects.rs, detects/ the rules' units; an attempt's phases: start, reader, turns, batch, end;
                          where its engine stands (position), its dead letters that wait (letters)
  src/guard.rs, faults.rs marks, panics, letters written once; test faults
  src/files.rs            the files of units: paths, fixtures, promotes, refusals
  src/decide.rs, access.rs proposals; tokens, agents' limits, gates
  src/travel.rs, canary.rs replay, time travel, canaries
  src/events.rs, traces.rs recent events and how a value is shown; a trace's view
  src/http.rs, api.rs, mcp.rs the HTTP server and its routes, flows over HTTP, MCP
  src/panel.rs, letters.rs the panel's page, secrets' doors, dead letters' doors
  src/topology.rs         topology, graph, surface, shapes, previews
  src/provision.rs        generated files, templates, probes
  src/tests/              the unit tests of these modules
  src/vjs.rs              VejasScript: lexer, parser, interpreter, editing, tests
  src/connectors.rs       what the runtime adds to the connector crate, and the host that records hops
  src/connectors/         what in-process drivers share: HTTP client, child processes, thread pool
  src/connectors/drivers/ the bundled drivers, one module per protocol (sources, sinks, exec bridges)
  src/control.rs          the remote-control channel (leaf-node collectors, ADR-0013)
  src/secrets.rs          the SecretStore trait + Vault/File/Env backends
  src/panel.html          the dashboard (embedded at compile time)
connectors/*.vjs          bundled connector instances (declarative manifests)
connectors/sap-rfc/       SAP connector: its own crate, run as an exec process (ADR-0014)
connectors/salesforce/    Salesforce connector (OAuth2 + Bulk API 2.0), same model
flows/*.vjs               the "default" package's flows
flows/fixtures/*.json     one sample input per flow (name-matched)
services/*.vjs            composable services (default package)
packages/<pkg>/           a package: package.vjs + flows/ + services/ + fixtures/
tests/vjs/*.json          golden end-to-end cases (vejas-runtime vjs-test)
docs/                     VISION, ARCHITECTURE, ROADMAP, MCP, SUBJECTS, adr/
Dockerfile                one binary on debian-slim (curl for webhooks)
docker-compose.yml        two containers: nats + vejas
```

## Runtime processes and threads

The runtime is a single OS process. Inside it:

- **one supervisor thread per flow** — creates a durable pull consumer on the
  flow's `source`, and loops: fetch a bounded batch (the pull carries a
  server-side expiry so a stopped flow actually stops), run each event through
  the interpreter, publish the emits **before** acking (at-least-once; a crash
  means redelivery, never a lost emit), and record the
  event in the in-memory trace ring (last 50 per flow, `/events`, bounded in
  bytes too: the event's bytes are kept internally as shadow-replay fuel, and a
  large one is read back on the stream). A message that still fails
  after 5 deliveries is dropped (acked) and the drop is traced — redelivery is
  the retry mechanism, not an infinite loop for poison messages. Restarts
  with backoff on error; restarts on file change (mtime).
- **native connector threads** — `http-in` (a threaded HTTP server; `POST
  /ingest/<suffix>` → publish `vx.<suffix>`) and `slack-out` (durable pull
  consumer on `vx.slack.out` → webhook or DRY-RUN).
- **the HTTP server thread** — serves the panel, the JSON introspection
  endpoints, the editing endpoints, and the MCP endpoint. One request = one
  thread (so a slow `/flows/new` never blocks monitoring), at most
  `VEJAS_HTTP_MAX_INFLIGHT` at once; past it the request gets a 503. The
  server is tiny_http, vendored and patched (`third_party/tiny_http`): a body
  and how long it pauses, a request, its head, an idle connection, the
  connections and those of one client address are bounded
  (`VEJAS_HTTP_MAX_BODY_BYTES`, `VEJAS_HTTP_BODY_PAUSE_SECS`,
  `VEJAS_HTTP_TIMEOUT_SECS`, `VEJAS_HTTP_HEAD_TIMEOUT_SECS`,
  `VEJAS_HTTP_IDLE_TIMEOUT_SECS`, `VEJAS_HTTP_MAX_CONNECTIONS`,
  `VEJAS_HTTP_MAX_CONNECTIONS_PER_ADDRESS`). One client address holds a
  quarter of the requests in flight at most, past which a request gets a 429;
  a request on one of the runtime's credentials is not counted there. A
  request whose handling stops on an error of the runtime's own is answered
  500, counted in `vejas_http_requests_failed_total` and given one line in the
  log; what it held is given back. The accept loop goes on through any error,
  running out of file descriptors included. At start the runtime raises its
  soft limit on open files to the hard one, and holds no more connections
  than its descriptors allow once a reserve is kept for its other work.
- **the bus** (`sdk/src/bus.rs`, ADR-0035) — the only thread that speaks NATS.
  One tokio worker runs the `async-nats` client on one connection, shared by the
  whole process. Everything above stays synchronous: a thread that needs the bus
  calls a blocking function and parks until it returns. No other module sees
  tokio or a NATS type, and the interpreter has no access to the bus.

A panic in a unit's supervisor is caught around each attempt and takes the path
of any other failure: `restarting`, the error in `last_error`, backoff, another
attempt. `http-in` holds one thread per connection, at most `MAX_CONNECTIONS`,
and when the OS refuses a thread it drops that one connection.

There is no database. NATS JetStream holds the stream `VEJAS` bound to `vx.>`,
the durable consumers, and (later) KV/object state.

## VejasScript (`core/src/vjs.rs`)

A small flow language, interpreted in-process by the runtime. See ADR-0001.

- **Pipeline model:** the incoming event's top-level fields are the
  variable space; `event` also holds the whole document.
- **Statements:** the trigger directives `source "vx…"` (bus), `tool "…"` (MCP
  tool), `api "VERB /path"` (HTTP endpoint) and `driver "…"` (connector
  manifest); `NAME = <literal>`, assignment (`a.b = …`), `if/elif/else/end`,
  `for … in … end`, `emit subject, expr`, `respond status, expr` (the
  synchronous answer of an `api` flow), `invoke svc(args)`.
- **Expressions:** literals, `{doc: …}`, `[arrays]`, f-strings, dotted paths,
  `?.` null-safe, `??` coalesce, comparisons + `in`, `and/or/not`, `+ - * /`
  (with array concatenation), indexing, `xs[].field` projection, `xs[cond]`
  filtering, builtins (`upper lower trim len str num split join replace round
  abs`).
- **Side effects are only `emit` and `invoke`.** No imports, no I/O, no clock —
  which is what makes a script safe to edit from the dashboard and exactly
  analyzable (business surface & graph are derived from the AST, never a
  registry).
- **Editing:** `set_literal` rewrites exactly one literal in place (byte spans
  from the parser), then re-parses; it refuses to write a file that no longer
  parses.

## Composition & packages (ADR-0003, ADR-0004)

- `invoke fmt(args)` runs `services/fmt.vjs` in the **caller's package** and
  merges its final pipeline into the caller; `x = invoke fmt(args)` captures it
  as a document.
- `invoke pkg:fmt(args)` crosses packages, allowed **only if** `pkg`'s
  `package.vjs` lists `fmt` in `EXPORTS` (private by default). While a service
  runs, invokes resolve within **its** package.
- A package is a directory `packages/<pkg>/` with `package.vjs` (`ENABLED`,
  `EXPORTS = […]`), `flows/`, `services/`. Hot-addable via `POST /reload`.

## Business surface (ADR-0005)

The literals of a flow are its business surface: `MAPPING*` dict literals
(field mappings), other UPPERCASE dict literals (transcoding tables), and
UPPERCASE scalar/list literals (constants). `surface_json` extracts them by
AST; the panel renders them; corrections go through `set_literal` +
targeted reload. Sample runs execute the real flow on the fixture and show the
emitted payloads — how a non-developer validates behavior without reading code.

A correction is **shadow-replayed before promotion**: `/surface/replay` (and
the `vejas_replay_literal` MCP tool) applies the change in memory, reruns the
flow's last real events (from the trace ring) against the current and the
patched script, and returns the before/after emit diff — nothing written, bus
untouched. The panel's Apply shows that diff with Promote / Discard; with no
recent traffic the change applies directly.

## HTTP surface

| Method / path | Purpose |
|---|---|
| `GET /` `/panel` | the dashboard |
| `GET /healthz` | liveness |
| `GET /topology` | flows (status) + connectors |
| `GET /graph` | pipeline graph (sources, flows, services, destinations) |
| `GET /surface` | business surface of every flow |
| `GET /events?flow=` | the last events processed (in-memory ring, 50 per unit; sinks include the downstream response summary) |
| `GET /drivers` | the connector driver catalog |
| `GET /secrets` · `POST /secrets/set` | secret references + resolve-status (never values) · write one value (write-only) and restart its users |
| `POST /connectors/test` | probe one connector instance end to end (real secrets, remote reached; some probes act there: an `http-out` probe POSTs its `TEST_BODY`). The approval token in governed mode |
| `POST /provision` | instantiate a tenant package from a template (render, parse-check, hot-start) |
| `GET /preview?file=` | run a flow on its fixture → emits + pipeline |
| `GET /file?path=` · `POST /file/set` | read / write a script (parse-validated) |
| `GET /fixture?file=` · `POST /fixture/set` | read / write a sample input |
| `POST /surface/replay` | shadow-replay a proposed literal change on the last real events (diff, no write) |
| `POST /surface/set` | rewrite one literal in place |
| `POST /flows/new` | agent writes a new flow from a prompt |
| `POST /reload` | rescan; start new, stop removed, restart changed |
| `/api/<path>` | flows declaring `api "VERB /path"`, served synchronously (`respond`) |
| `GET /api/openapi.json` | auto-generated OpenAPI 3.0 for every `api` flow |
| `POST /mcp` | JSON-RPC 2.0 MCP server (see `MCP.md`) |

MCP tools include `vejas_drivers` (connector driver catalog), `vejas_secrets`
(declared secret references, values never returned), `vejas_language` (the
VejasScript reference for agents) and `vejas_events` (the trace ring).

When `VEJAS_TOKEN` is set, every POST (the whole mutating surface, `/mcp`
included) requires `Authorization: Bearer <token>`; reads stay open. `/mcp`
also takes the agent's own credential, `VEJAS_AGENT_TOKEN`, which opens
nothing else, and in governed mode takes that one alone (ADR-0045). The binary
listens on `127.0.0.1:8686` unless `VEJAS_HTTP_ADDR` says otherwise, and the
bundled compose publishes 8686 (panel/MCP) on localhost only, since that surface
can write flows and run commands (exec connectors). 8787 (webhook ingest,
publish-only) stays exposed.

## MCP server (ADR-0006)

`POST /mcp` speaks JSON-RPC 2.0 (`initialize`, `tools/list`, `tools/call`,
`ping`, batches). The `vejas_*` platform tools drive the whole system (the
`sap_*` family joins them when an `exec-rpc` SAP connector is running); any
flow/service declaring `tool "…"` becomes a first-class MCP tool whose call
runs the flow on the arguments and returns its emits, and the same file gains
an HTTP endpoint by declaring `api "VERB /path"`. Details and the tool table:
`MCP.md`.

## Connectors (ADR-0007)

A connector is a native Rust **driver** + a declarative **instance manifest**.
Drivers implement `connectors::Driver` (`kind()`, `about()`, `run(ctx)`) in two
families — Source (pushes onto the bus) and Sink (consumes it); Source kinds are
`webhook` / `interval` / `poll` / `exec` / `stream`, plus a third `rpc` family
(request/reply into an external program). Shipped:
`http-in`, `timer`, `http-poll`, `oauth-poll` (generic OAuth2 client-credentials
REST poller: token cache, Bearer, cursor pagination, client-side `EXPAND`, one
`{endpoint, fetched_at, body}` message per page), `slack-out`, `http-out`, and
the exec bridges — `exec-source` / `exec-sink` (any-language over stdio),
`exec-stream-source` (a long-lived streaming program, e.g. SAP IDoc inbound),
`exec-rpc` (request/reply into an external program, e.g. `sap_call`). The HTTP-speaking drivers
accept an optional `HEADERS` doc (values via `secret()`), and every HTTP call
goes through an argv-safe curl wrapper: URL and headers travel in a 0600
`--config` file, never in argv, because `/proc/<pid>/cmdline` is world-readable.

An instance is a `.vjs` manifest under `connectors/` (or
`packages/<pkg>/connectors/`): a `driver "name"` directive plus UPPERCASE literal
config. It is scanned, supervised (restart/backoff, restart on mtime change),
and reported in `/topology` and `/graph` like a flow — and its config is
editable via `set_literal` / the panel, hot-addable via `/reload`. Config maps
straight from the manifest's surface literals into the driver's `Config`.

The **subject convention** (`SUBJECTS.md`) remains the whole interface, so an
**external connector in any language** is a first-class citizen over the bus.
Secret references in manifests use secret() (ADR-0008). Connector-by-prompt is built (vejas_new_connector / POST /connectors/new).

## Secrets (ADR-0008)

A `SecretStore` trait (`core/src/secrets.rs`): `VaultStore` (HashiCorp Vault KV
v2 when `VAULT_ADDR` is set), `FileStore` (a 0600 JSON file when
`VEJAS_SECRETS_FILE` is set — the on-prem collector's backend, written from the
panel's Secrets card) or `EnvStore` (dev: `secret("a/b")` → env
`VEJAS_SECRET_A_B`). Stores may implement `set` (write-only: no surface ever
returns a value); setting a secret restarts the units that reference it. The
panel lists references with a resolve-status probed against the store, value
discarded. The `secret("path/key")` builtin resolves at run time,
fail-closed. The value is never a literal, so it never enters the business
surface, the file, or the panel; a connector's config is produced by evaluating
its manifest, so `WEBHOOK_URL = secret("…")` yields the real value to the driver
while the file holds only the reference. Static references are captured
(`Program.secret_refs`) and exposed via `/graph` and the `vejas_secrets` MCP
tool — references only.

## Build, run, test

```
docker compose up                         # nats + vejas, nothing else
cargo test --manifest-path core/Cargo.toml # the language unit tests
vejas-runtime vjs-test tests/vjs           # the golden end-to-end cases
vejas-runtime vjs-check <file.vjs>         # parse-check one script
vejas-runtime vjs-run <file.vjs> <in.json> # run one script on an input
```
