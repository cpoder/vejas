# Vejas

An integration platform with no builder UI. Flows are **VejasScript** — plain,
readable code written by your coding agent, reviewed in git, and run natively by
a single Rust binary on NATS. Humans keep two screens: monitoring for operators,
and a business panel where non-technical experts validate and correct
transcoding tables and thresholds. The agent owns *how*; the human owns *what it
means*. The whole platform is drivable over MCP. Detection over time — a
sequence of events, a window, an absence — is a **detect unit**: a VPL program
run by the Varpulis CEP engine, embedded as a library
([ADR-0031](docs/adr/0031-pattern-detection-unit-varpulis-engine.md)).

Vėjas is the old Baltic god of the wind. Wind moves things without anyone
drawing the route.

**Status: young.** Vejas is the evidence-collection engine of Reglyze (NIS2
compliance) and has run in its production since August 2026: Microsoft 365 and
EDR (SentinelOne, CrowdStrike) collectors, mapped to the national laws of Italy,
Portugal, Croatia and Poland. No customer has connected a source yet.
Interfaces still move fast. Start here: **[the documentation](https://vejas.dev/docs/)** ·
[COOKBOOK](docs/COOKBOOK.md) · [VISION](docs/VISION.md) ·
[ARCHITECTURE](docs/ARCHITECTURE.md) · [ROADMAP](docs/ROADMAP.md) ·
[ADRs](docs/adr/). The bet, long-form:
[MANIFESTO.md](MANIFESTO.md).

**The demo, 45 seconds** — a real SAP NetWeaver and a real Salesforce org,
bridged both ways by two readable flows; a domain expert corrects a business
rule on screen, the change is shadow-replayed on the real events, promoted,
and the next IDoc lives the corrected rule. The recording is also a green
end-to-end test ([the script](e2e/bridge-film.mjs)) — the video cannot lie.
[Full video (mp4)](docs/demo/vejas-bridge-film.mp4).

![The expert corrects the meaning; the pipes never move](docs/demo/bridge-teaser.gif)

**Measured, not claimed** — reproducible on an 8-core dev machine
([methodology and comparisons](bench/)): cold start **11–13 ms**, **10 MB**
RSS under load (38 MB with fifty live flows), **11.2 MB** binary / **40 MB**
image to pull, end-to-end p50 **2 ms** uncongested / p50 14 ms at a paced 1 900/s
sustained with **every event hop persisted** in JetStream, **2 070/s** through a
real MQTT broker and back (QoS 1 both ways, PUBACK-gated). Same order of
magnitude as engines that persist nothing, in ~20× less memory.

![The map: connectors, subjects, flows and services, drawn from the code itself](docs/screenshots/panel-top.png)

Below: a flow an agent wrote in VejasScript, as the panel reads it, top to
bottom: what it receives, what it computes with the sample event, what it checks,
what it sends. The yellow values are the business rules. A domain expert changes
one in place, sees on the last real events what would change, and makes it live
without touching code:

![A flow read top to bottom; a threshold being changed and checked on recent events](docs/screenshots/panel-vjs-editor.png)

## How it works

- **Runtime** — one Rust binary. Runs VejasScript flows in-process (a durable
  NATS consumer + the interpreter per flow), hot-reloads on edit, serves the
  panel and the MCP server. No Python, no subprocess. (ADR-0001, ADR-0009)
- **Transport** — NATS with JetStream, the only infrastructure dependency
  (persistence, KV, object store). Two containers, one `docker compose up`.
  (ADR-0002)
- **Clustering** — run N runtimes on the same NATS: flows load-balance and
  fail over natively (measured: an instance kill -9'd under load, every
  message still delivered exactly-all), singleton sources take a KV lease
  (graceful handoff at most 2 s, crash failover bounded by the TTL), and a
  clustered instance refuses local-file mutations — a live promote instead
  publishes a **version** every instance converges on (measured: 20 ms
  convergence, lossless mid-burst). (ADR-0020/0021, measured in
  [bench/](bench/))
- **Language** — VejasScript: `source` in, `emit` out, `invoke` to compose
  services (pipeline-merge composition), transcoding tables and thresholds
  as editable literals.
- **Packages** — group flows and services, hot-addable; cross-package calls go
  through `EXPORTS` (private by default) or the bus. (ADR-0003, ADR-0004)
- **Connectors** — a typed Rust **driver SDK** (`Driver` trait, Source/Sink).
  Bundled drivers: `http-in`, `timer`, `http-poll`, `oauth-poll` (a generic
  OAuth2 REST poller that stands in for much of a SaaS catalog), `mqtt-in`,
  `mqtt-out`, `slack-out`, `http-out`, plus the exec bridges
  (`exec-source`/`exec-sink`/`exec-stream-source`/`exec-rpc`), which wrap a
  program in **any language** over stdio, isolated by process. That is how the
  **SAP connector** ships:
  native Rust over the official `libsapnwrfc` C library — BAPI/RFC calls,
  IDocs in and out over tRFC, no JVM (ADR-0014) — and the **Salesforce**
  connector (OAuth2 + Bulk API 2.0, streaming). Brokers that need their own
  transactional loop are standalone binaries (`connectors/amqp`,
  `connectors/mq`). An instance is a declarative `.vjs` manifest, hot-addable,
  and an agent can write one from a prompt. The subject convention stays the
  whole interface, so an out-of-process connector is first-class. (ADR-0007,
  ADR-0011, ADR-0014)
- **Secrets** — `secret("path/key")` resolves at run time from a Vault
  (HashiCorp KV v2), a local file, or an env backend for dev. A secret is never
  a literal, so it never lands in git, the panel, or the business surface, and
  every path that shows a run (preview, replay, time-travel, canary) gets a
  placeholder instead of the value. (ADR-0008)
- **UI** — no builder. Monitoring (pipeline graph, statuses, a live feed of the
  last processed events) + a business panel where experts review and correct
  the business surface (rendered from literals in the code). A correction is
  **shadow-replayed on the flow's last real events** — before/after diff, then
  promote or discard. You never click to draw a flow. (ADR-0005)
- **Versioning** — a candidate version of a flow replays **yesterday's
  real traffic** (time-travel) or shadow-follows **live** traffic (canary),
  diffed side by side per event; unproven code never emits for real. Promote
  publishes the version cluster-wide (measured: 20 ms, lossless), audited,
  rollback included. (ADR-0021)
- **Dead letters** — a message that keeps failing is parked with its error and
  the flow version that killed it, never dropped. Replay is explicit, and each
  dead letter is announced on `vx.dlq.events`, so a flow can wake someone.
  (ADR-0015)
- **Governed mode** — with `VEJAS_REQUIRE_APPROVAL=1`, agents propose and a
  human approves. Every mutating path, MCP and HTTP, refuses a direct write, and
  approval takes a token the agent never holds. (ADR-0024)
- **MCP & API** — the runtime is its own MCP server; a flow that declares
  `tool "…"` becomes a first-class MCP tool, and one that declares
  `api "VERB /path"` becomes a synchronous HTTP endpoint with an auto-generated
  OpenAPI document. The platform grows its own tool and API surface as you
  write flows. (ADR-0006, [docs/MCP.md](docs/MCP.md))

## Quickstart

```bash
git clone --depth 1 https://github.com/cpoder/vejas && cd vejas
docker compose up                              # nats + the last release, about 45 MB to pull
claude mcp add --transport http vejas http://localhost:8686/mcp   # or any MCP client
# then ask your agent for a flow: it reads the language reference over MCP
# (vejas_language), writes the .vjs, tests it, and it lands running.
# The panel: http://localhost:8686 — a webhook entry: POST :8787/ingest/<subject>
```

`docker compose up` runs the last release's image, `ghcr.io/cpoder/vejas-runtime`;
`docker compose up --build` builds this checkout instead. A Linux x86_64 binary is
on [Releases](https://github.com/cpoder/vejas/releases/latest).

Develop and test:

```bash
cargo test --manifest-path core/Cargo.toml     # language unit tests
cargo test --manifest-path sdk/Cargo.toml      # the connector crate (bus, trace, sink loop)
core/target/release/vejas-runtime vjs-test tests/vjs   # golden end-to-end cases
```

Security defaults: the panel/MCP port (8686) stays on this machine, because that
surface can write flows and run commands (exec connectors). The binary listens on
`127.0.0.1:8686` unless `VEJAS_HTTP_ADDR` says otherwise, and the bundled compose
publishes the port on localhost only. The image binds `0.0.0.0` inside the
container, so a bare `docker run -p 8686:8686` exposes it: set `VEJAS_TOKEN` first,
and the runtime warns at boot if you did not. With `VEJAS_TOKEN` set, every write
(POST, `/mcp` included) requires `Authorization: Bearer <token>`. The webhook port
(8787) only publishes events onto the bus.

## License

Apache-2.0. A platform that argues against proprietary formats has to start with
itself.
