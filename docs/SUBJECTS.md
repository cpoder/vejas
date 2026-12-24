# The subject convention (this is the whole connector interface)

Everything on the bus lives under one subject root: `vx.` (configurable via
`VEJAS_SUBJECT_ROOT`). One JetStream stream named `VEJAS` (`VEJAS_STREAM`)
binds `vx.>`.

Bundled connectors are **native Rust drivers** run from a declarative manifest
(`connectors/<name>.vjs`: `driver "..."` + literal config, editable in the panel,
hot-addable). No Python, and no subprocess outside the exec drivers, whose job
is to run one. Drivers today:

- **http-in** (source:webhook) — `POST /ingest/<suffix>` → `vx.<suffix>`. Config: PORT, MAX_CONNECTIONS.
- **timer** (source:interval) — emits PAYLOAD on SUBJECT every INTERVAL_SECS
  (an object payload gains a `ts` field, ISO 8601 UTC, the time the tick was
  due, when absent). It keeps its [schedule](book/src/concepts/connectors.md#the-schedule-of-a-poll-and-of-a-timer)
  over a restart. A tick has the id `timer:<unit>:<due, in milliseconds>`,
  which the stream drops a copy by.
- **http-poll** (source:poll) — GETs URL every INTERVAL_SECS → SUBJECT. Optional HEADERS; optional `ENVELOPE = true` publishes `{endpoint, fetched_at, body}` (like oauth-poll) so a stateless flow gets a `collected_at`; `endpoint` is the URL without its user info and its query. Like http-out and oauth-poll, it follows no redirect: a 3xx is an error. An answer that is not JSON is a failure; a byte order mark before the JSON is passed over.
- **oauth-poll** (source:poll) — OAuth2 client-credentials REST poller: token from
  TOKEN_URL (CLIENT_SECRET via `secret()`), GETs each of ENDPOINTS with the Bearer,
  pagination via NEXT_LINK_FIELD (default `@odata.nextLink`; a next page on
  another scheme, host or port than its page is not followed, since the token
  would go along) capped by MAX_PAGES (10; a next page left unread is a
  failure that is shown), publishes one `{endpoint, fetched_at, body}` message
  per page on SUBJECT. SCOPE is optional (omitted from the token form when empty —
  e.g. CrowdStrike). `EXPAND = [{name, list, detail, key, as, list_field?}]` adds a
  client-side $expand — every item of the list array (`list_field`, default
  `value`; a bare-string item becomes `{key: id}`, so CrowdStrike's
  `resources: [ids]` → per-id detail works) enriched with its detail call, the
  page shipped as one envelope — for list APIs without a server-side expand.
  An id is a text or a number. An item whose detail is missing has `null`
  under `as`, and a page says once how many are.
  One generic OAuth+REST driver stands in for most of a connector catalog.
- **slack-out** (sink) — consumes vx.slack.out → Slack webhook / DRY-RUN.
- **http-out** (sink) — consumes SUBJECT → POST to URL. Optional HEADERS doc for
  authenticated pushes, values via `secret()`:
  `HEADERS = {"Authorization": f"Bearer {secret("acme/api_token")}"}`.
- **mqtt-in** (source) / **mqtt-out** (sink) — a hand-rolled synchronous MQTT
  3.1.1 client, in-binary, zero dependency (ADR-0025). QoS 1 maps our
  at-least-once natively: the source holds the broker's PUBACK until the bus
  publish is confirmed; the sink acks the bus only after the broker's PUBACK.
  `TLS = true` connects over rustls (public CA roots only); QoS 2 / MQTT 5 → the
  mosquitto exec-bridge escape hatch.
- **mq source/sink** (standalone binary, `connectors/mq`) — IBM MQ as a
  first-class transactional citizen (ADR-0023): MQGET under syncpoint → bus
  publish (await pub-ack) → MQCMIT, and the mirror for the sink. Hand-declared
  MQI FFI, `dlopen` of the MQ client at runtime — builds with no MQ present.
  Configured by env (`VEJAS_MQ_*`, see the recipe), not by a manifest.
- **amqp source/sink** (standalone binary, `connectors/amqp`) — RabbitMQ /
  AMQP 0-9-1 as a first-class citizen (ADR-0026): pure Rust, a sync broker client,
  TLS via rustls over amiquip's mio loop (no OpenSSL). Source acks AMQP only
  after the bus pub-ack; sink acks the bus only after the publisher confirm.
  Configured by env (`VEJAS_AMQP_*`, see the recipe). Certified against a
  real RabbitMQ in CI.
- **exec-source** / **exec-sink** — bridge an external program in ANY language over stdio (source prints JSON on stdout; sink reads JSON on stdin). The hot-add path for new connector types without recompiling the core or loading native libs (ADR-0011).

An **external connector** in any language is still a first-class citizen: it is
just a process that follows these rules on the same bus. Language, host and
supervisor are irrelevant.

1. Publish JSON, UTF-8, on `vx.<domain>.<name>`.
2. Consume with a **durable pull consumer** whose durable name identifies you.
3. Ack a message only after its side effect succeeded; on failure, `nak` with a
   delay. Redelivery is the retry mechanism; make side effects idempotent.
4. Ensure the `VEJAS` stream exists before first use (idempotent create).
5. Expose nothing else. No registry, no manifest, no RPC handshake.

Flows (VejasScript) follow the same contract; the runtime does the boring parts
and guarantees every `emit` is published before the incoming message is acked,
so a crash means redelivery, never a lost emit.

One sibling root is reserved: `vxc.<tenant>.>` — the remote-collector
control channel (leaf-node uplink, closed command allowlist, local approval
for content changes). It lives OUTSIDE `vx.>` on purpose: control traffic is
transient and must never be captured by a stream (a stream on the command
subject would hijack request/reply with its pub-ack). Specification:
[CONTROL.md](CONTROL.md), decision: ADR-0013.

The runtime keeps its own records on three more sibling roots, each in a
stream of its own, so no flow consumes them by accident: `vxdlq.>` for dead
letters (`VEJAS_DLQ`, ADR-0015), `vxaudit.>` for the promote audit trail
(`VEJAS_AUDIT`, ADR-0018) and `vxtrace.<trace id>` for the trace record
(`VEJAS_TRACES`, ADR-0034), one subject per trace.

## Two deployments on one bus

A deployment is its stream (`VEJAS_STREAM`) and its subject root
(`VEJAS_SUBJECT_ROOT`): give each one its own of both. They name everything it
keeps: the buckets `<stream>_LEASES`, `<stream>_OFFSETS`,
`<stream>_DETECT_STATE`, `<stream>_VERSIONS`, `<stream>_PROPOSALS` and
`<stream>_SEEN_…`, and the streams `<stream>_DLQ` on `<root>dlq.>`,
`<stream>_AUDIT` on `<root>audit.>` and `<stream>_TRACES` on `<root>trace.>`.
A `VEJAS_` stream of records that already holds a deployment's subjects stays
the one it uses.

## Events the platform publishes

Ordinary subjects under the same root, so a flow or a sink reacts to them like to
anything else. They carry metadata the runtime wrote itself.

- `vx.dlq.events`: a message reached the DLQ (ADR-0015 Amendment A). `{transition,
  ts, unit, subject, attempts, version, count}`, at most one per unit per
  `VEJAS_DLQ_EVENT_SECS`, with `count` for the letters it stands for. Never the
  payload or the error text.
- `vx.flow.events`: a flow or a sink holds its message while a system is down, and
  goes on (ADR-0040). `{transition, ts, unit, service, subject, stream_seq,
  since, held_secs, probes, status, trace_id}`, `transition` one of `held`,
  `resumed`, `failed`, `released` and `stopped`, each once a hold. `service` is
  the declared service a flow calls, a sink's own name, or null with `in_a_row`
  for a unit stopped after dead letters in a row (ADR-0015, Amendment E). The
  detect units say there what their engine lost.
- `vx.proposals.events`: a proposal changed state (ADR-0024, ADR-0045 point
  8). `{transition, ts, id, kind, status, created_at, file, decided_at}`,
  `transition` one of `submitted`, `approved`, `failed`, `rejected` and
  `expired`; `decided_at` once decided. Never the payload, the evidence or
  the change: a notification reads them with `GET /proposals`.
