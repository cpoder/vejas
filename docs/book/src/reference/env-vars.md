# Environment variables

Everything below is read from the environment at process start. Nothing is
mandatory for a dev run: `vejas-runtime` with a local NATS and a `VEJAS_ROOT`
directory is a complete system.

## Core runtime

| Variable | Default | Purpose |
|---|---|---|
| `NATS_URL` | `nats://127.0.0.1:4222` | The bus. The only infrastructure dependency (ADR-0002). A user and a password, or a token, stand in it as in any URL: `nats://user:password@host:4222`, `nats://token@host:4222`, where `@` is written `%40`, `/` is `%2F`, `,` is `%2C` and `%` is `%25`. |
| `VEJAS_ROOT` | `.` | Root directory: `flows/`, `connectors/`, `services/`, `packages/`, `tests/vjs/`. |
| `VEJAS_ENVIRONMENT` | `default` | The environment of this runtime: `config("erp/url")` reads `environments/<name>.json` under the root. Letters, digits, `_` and `-`. A name whose file is not there gives no value. |
| `VEJAS_CONFIG_*` | | The value of one name, laid over the file: `VEJAS_CONFIG_ERP_URL` for `erp/url`, made as a secret's variable is. `config("erp")` holds it too, `VEJAS_CONFIG_ERP` gives the whole document `erp`, and the more precise name wins. A text; where the file, or the variable of a document above, holds a number, true or false, a list or a document under the name, it is read as JSON of that kind. Empty or blank, it is none. No credential: that is a secret. |
| `VEJAS_LOG_FORMAT` | `text` | `json` writes each line of the runtime's log as one JSON object, with its `time`, its `unit` and its `message` ([the log](../guides/observability.md#the-log)). Any other value than `text` or `json`, an empty one included, stops the start. The commands (`check`, `vjs-run`…) and the standalone bridges write text. |
| `VEJAS_HTTP_ADDR` | `127.0.0.1:8686` (the image sets `0.0.0.0:8686`) | Panel + HTTP API + `/mcp` listen address. Past loopback with no `VEJAS_TOKEN`, the runtime warns at boot. An address that another process holds, or that is not there yet, is tried again every second; one that cannot be listened on at all stops the start. |
| `VEJAS_HOSTS` | *(unset)* | Names the panel, the API and `/mcp` are asked by, separated by commas: `vejas.example,vejas.internal`. No scheme, port or path; an IPv6 address in brackets. A runtime that listens on the loopback answers to loopback names and to these; one that listens beyond it answers to any name until this is set. The pages of these names write. See [Names and pages](http-api.md#names-and-pages). |
| `VEJAS_TLS_CERT_FILE` | *(unset)* | A PEM certificate chain, the server's own certificate first. With `VEJAS_TLS_KEY_FILE`, the listener of `VEJAS_HTTP_ADDR` speaks TLS 1.2 and 1.3 and nothing else; a request in clear is answered 400. The two go together: one alone, an empty value, a file that cannot be read or holds no certificate, or a pair that does not match stops the start. The two files are read again once a minute and at each reload: a renewed pair serves the new connections, and until both files hold it the former one stays. The ports of `http-in` sources stay in clear. |
| `VEJAS_TLS_KEY_FILE` | *(unset)* | The private key of that certificate, in PEM (PKCS#8, PKCS#1 or SEC1), one key, not encrypted. A command that a connector starts does not get it. |
| `VEJAS_TLS_CLIENT_CA_FILE` | *(unset)* | One or more PEM certificate authorities, beside the two files above. Every client then presents a certificate for client authentication that one of them signed, or the handshake ends: it says who may connect, and the tokens stay as they are. Read again as the two others. A client refused for its certificate is logged, one line a minute at most. No revocation list is read. |
| `SSL_CERT_FILE` | *(unset)* | A PEM file of certificate authorities. It takes the place of the machine's store: what the runtime calls over TLS, with no `CA` of the connector's own, trusts the authorities in it beside the public ones that the binary carries ([Certificates](../concepts/connectors.md#certificates)). Read once, at the first use. When it cannot be read or holds no certificate, the log says so with its path, and the public ones serve. The bus's connection over TLS reads it too, without the public authorities, and does not open when the file cannot be read. |
| `SSL_CERT_DIR` | *(unset)* | Folders of certificate authorities in PEM, separated by `:`. Every file of each is read. As `SSL_CERT_FILE`, it takes the place of the machine's store, for the bus's connection too; with both set, both are read. |
| `VEJAS_TOKEN` | *(unset)* | When set, the whole mutating surface (including `/mcp`) requires `Authorization: Bearer`. In governed mode `/mcp` refuses it and takes `VEJAS_AGENT_TOKEN` alone. |
| `VEJAS_READ_TOKEN` | *(unset)* | A credential for the reads alone (ADR-0048). When set, every `GET` and `HEAD` but `/healthz`, `/` and `/panel` asks for one: `Authorization: Bearer` with this value or with `VEJAS_TOKEN`, or the approval token in `X-Approval-Token`. It opens no write and not `/mcp`. It needs `VEJAS_TOKEN`, and differs from it, from `VEJAS_APPROVAL_TOKEN` and from `VEJAS_AGENT_TOKEN`; the runtime refuses to start otherwise, with it in the public mode, or with one that is set and empty. Unset: the reads are open. |
| `VEJAS_API_CLIENTS_FILE` | *(unset)* | A JSON file of the clients of the API flows, each with the SHA-256 of its keys, or the claims of its [identity provider's token](../guides/expose-an-api.md#with-an-identity-provider) (ADR-0051), and its routes ([who may call](../guides/expose-an-api.md#who-may-call), ADR-0049). When set, every request to `/api/…` asks for a credential. It needs `VEJAS_TOKEN` and does not go with the public mode. Read at the start and at every reload (`POST /reload`, `vejas_reload`, the control subject, and the one that follows a write through the runtime); a wrong file refuses the start, and at a reload the former list holds. Unset: `/api/…` follows `VEJAS_TOKEN` and `VEJAS_READ_TOKEN`. |
| `VEJAS_SUBJECT_ROOT` | `vx` | Bus subject prefix. With the stream, it names the deployment: its dead letters, audit and traces are on `<root>dlq.>`, `<root>audit.>` and `<root>trace.>`. One token or several (`acme.prod`), none empty, `*` or `>`, no white space, not beginning with `$`: the start refuses any other. |
| `VEJAS_STREAM` | `VEJAS` | JetStream stream name the runtime creates/uses. It starts the name of every bucket and stream the deployment keeps (`<stream>_LEASES`, `<stream>_DLQ`, …): letters, digits, `-` and `_` only. |
| `VEJAS_ACK_WAIT_SECS` | `30` | Redelivery window per consumer: how long the bus waits for word of a message before it delivers it again. A flow that calls a system, a sink and a held unit say that theirs is in progress, so it bounds no call of theirs; a flow that only computes settles a round of 64 within it. Floor is 1s — JetStream silently rejects less. Cluster guidance: 3–5s. |
| `VEJAS_STOP_SECS` | `5` | How long a stop of the runtime (`SIGTERM`, `SIGINT`) waits for the runs of flows, the last snapshots of detect units and the answers to `kafka-out`'s requests: a whole number from 1 to 600, anything else stops the start. A unit still running then is named in the log, and a flow's message is run again at the next start. A reload of `kafka-out` waits as long for its answers. Give the orchestrator's own delay (`docker stop -t`, `terminationGracePeriodSeconds`) at least 5 s more than this. |
| `VEJAS_DRAIN_SECS` | `0` | How long the runtime goes on once a stop is asked (`SIGTERM`, `SIGINT`), before the stop begins: `GET /readyz` answers 503 from the start of that time, and requests are served and units run as before. A second signal ends the wait. A whole number from 0 to 300, anything else stops the start. With a load balancer in front, give it a little more than the balancer takes to notice, and the orchestrator's own delay more than this and `VEJAS_STOP_SECS` together (["Behind a load balancer"](../guides/clustering.md#behind-a-load-balancer)). |
| `VEJAS_RUN_SECS` | `300` | The time a live run has, a whole number of seconds: of a flow on the bus, and of an `api` route, which has 60 at most. Past it, the run is not cut: its next `invoke`, `seen`, `remember` or `secret` calls nothing and the run fails there, as a failure that a later try may change. A call that is out is not cut: the service's `TIMEOUT_MS` bounds it. |
| `VEJAS_RUNS_MAX_BYTES` | `1073741824` (1 GiB) | What the runs of the process may hold together, in bytes, counted a MiB at a time for each run that holds one or more; `vejas_runs_held_bytes` gives it. Past it, the run that asks for more stops: an `api` route, a shown run or a tool answers 503 with `Retry-After: 1`; a flow's message comes back a second later, then less and less often, 30 s apart at most, with no try counted, and the calls that the run had made are made again; a release waits for room. A run that holds more than this by itself fails as one past its budget. |
| `VEJAS_TOOL_CALLS_MAX` | `20` | The calls of a system that one run of a flow's tool makes at most, a whole number from 1 to 1000. The call past it is not made, and fails the run: a `catch` does not take it. A [tool that acts](../concepts/agents-mcp.md#a-call-of-a-tool-that-acts) has the whole bound in its preview and again in its approved run, after its call that acts, which is not counted. |
| `VEJAS_EVENTS_MAX_BYTES` | `33554432` (32 MiB) | What the rings of recent events (`GET /events`) hold in all, in bytes. A unit holds 50 events and an eighth of this at most; past the total, the unit that holds the most loses its oldest. An event of more than 256 KiB (less under a setting below 8 MiB) is not kept: its entry shows its beginning, and a replay or a golden case reads it on the stream. |
| `VEJAS_STATUS_SECS` | `60` | Status heartbeat cadence, 5 s at the closest. |
| `VEJAS_TENANT` | *(unset)* | Tenant label for provisioned packages. |
| `VEJAS_BUNDLE` | *(unset)* | Bundle path for provisioning (`vejas_provision`). |
| `VEJAS_AGENT_CMD` | *(unset)* | Command the panel uses for its agent-assist box. |
| `VEJAS_DLQ_EVENT_SECS` | `60` | At most one dead-letter event per unit per this many seconds on `vx.dlq.events`. `0` announces every letter. |
| `VEJAS_HTTP_MAX_INFLIGHT` | `256` | Requests handled at once on the panel/MCP port, one thread each. Past it: 503, and the connection closes. The agent's credential (`VEJAS_AGENT_TOKEN`) holds `VEJAS_AGENT_INFLIGHT` at most, and never more than this less one, so that one stays for a request that is not the agent's: past that, 429 with the reason. At 1, every request of the agent is refused. |
| `VEJAS_HTTP_MAX_BODY_BYTES` | `8388608` | Largest request body on the panel/MCP/`api` port, declared or chunked (a chunked body's framing counts, up to 64 KiB more). Past it: 413. At most 1 GiB. |
| `VEJAS_HTTP_TIMEOUT_SECS` | `30` | On that port: how long a request's head and body together may take from its first byte (past it: 408, or the connection closes): the whole upload, so a body of 8 MiB needs about 280 KB/s at 30 s; a response gets it plus one second per 16 KiB the client has taken in (on Linux; elsewhere, per 16 KiB written). The three settings below are at most this one. At most a day. |
| `VEJAS_HTTP_HEAD_TIMEOUT_SECS` | `10` | How long a request's head may take from its first byte. Past it: 408. Over TLS, the head of a connection's first request, the handshake included, is due within this time from the moment the connection is accepted. |
| `VEJAS_HTTP_IDLE_TIMEOUT_SECS` | `15` | How long a connection waits for a request, once accepted and after each answer. Past it the connection closes with no answer. To keep idle connections longer than `VEJAS_HTTP_TIMEOUT_SECS`, raise both: a request then has that much longer for its head and body too. Over TLS, the head of a connection's first request, the handshake included, is due within the head's time (this one if it is shorter) from the moment the connection is accepted. |
| `VEJAS_HTTP_BODY_PAUSE_SECS` | `10` | How long a request body may go without a byte. Past it: 408. |
| `VEJAS_HTTP_MAX_CONNECTIONS` | `512` | Connections served at once on that port, one thread each, one request in flight each. Past it a new connection closes as it is accepted. At most 65536, and at most what the limit on open files holds: two descriptors a connection, once a quarter of the limit (256 at least) is kept for the rest of the runtime. The runtime says so at start when that is fewer. |
| `VEJAS_HTTP_MAX_CONNECTIONS_PER_ADDRESS` | half of `VEJAS_HTTP_MAX_CONNECTIONS` | Connections one client address holds at once, an IPv6 address counted by its /64. Past it a new connection closes as it is accepted. The address also holds a quarter of `VEJAS_HTTP_MAX_INFLIGHT` requests in flight, one at least and no more than this setting; past it: 429. A request on `VEJAS_TOKEN`, the approval token or `VEJAS_AGENT_TOKEN` is not counted in that share. `0`: no share of either. Behind a reverse proxy every request comes from the proxy's address: set `0` there and let the proxy bound its clients. |
| `VEJAS_PUBLIC` | *(unset)* | `1`: the public mode (ADR-0041). The console's reads only, 404 for every write, `/mcp`, the `api` flows and the secrets, whatever the credential; no agent, no control channel; capped reads. See [A public demo](../guides/public-demo.md). |
| `VEJAS_STREAM_MAX_AGE_SECS` | *(unset)* | How long the stream keeps a message, in seconds, read or not. Unset or `0`: for ever. Applied to an existing stream at start. What has waited longer than this for a unit, one held or switched off, is gone: set it above the longest stop that you accept. [The runtime says it](../guides/observability.md#what-waits-near-the-streams-limits). |
| `VEJAS_STREAM_MAX_BYTES` | *(unset)* | How many bytes the stream holds at most. From nine tenths of it on, webhooks get 503 and sources wait, and the rest is for what flows send. Full, it refuses what comes and lets go of nothing: it is set with `discard: new`. `0`: no limit. Applied to an existing stream at start, whatever it holds. Unset, the stream is not touched. [The runtime says it](../guides/observability.md#a-stream-that-fills) before it is full. |
| `VEJAS_REPLICAS` | `1` | How many copies every stream, bucket and object store that is made has: 1, 3 or 5, on a cluster of that many NATS servers at least ([a bus of three servers](../guides/clustering.md#a-bus-of-three-servers)). Set it on every instance and on the standalone bridges. One that exists keeps the copies it has, and the runtime names at its start those with fewer. |
| `VEJAS_IDLE_CLOSE_SECS` | `60` | The grace of detect units, in seconds by the bus's clock. Once an event type has sent nothing for that long, what waits for it closes: an absence after its deadline, a window after its end. `0`: silence closes nothing. See [Detect units](../concepts/detects.md#the-contract). |
| `VEJAS_EMIT_IDS` | `on` | `off`: the emits of bus flows, and the alerts that a message or silence raises in a detect unit, carry no id (`Nats-Msg-Id`, ADR-0043), and a redelivery or a restart stores them again. On, the server holds each id for the stream's duplicate window: about 250 to 300 bytes an id (measured: 100 000 ids of 60 characters, 25 MB of the server's memory), so 3 minutes of 1 000 emits a second are some 50 MB. The stream that the runtime makes has a window of six times `VEJAS_ACK_WAIT_SECS`, two minutes at least (3 minutes with the default 30 s). A stream that exists keeps its own, 2 minutes when it was made with no other: `nats stream edit VEJAS --dupe-window=3m` raises it, and the runtime keeps that setting. Keep the window at least six times the ack wait, as a message that runs five times does so over more than four of them, and longer than a restart takes: a message that runs again after the window has passed stores its emits again. An outage longer than the window, of the runtime or of the bus, replays without dedupe. |
| `VEJAS_KAFKA_DECODE_BYTES` | `33554432` | The most one fetch of `kafka-in` takes once decoded: a power of two, 1 MiB or more. A batch past it is a dead letter. The runtime refuses to start on any other value. |
| `VEJAS_KAFKA_DECODES` | `2` | Fetches of `kafka-in` that decode at once in the instance, from 1 to 64. The runtime refuses to start on any other value. |

These variables, set together behind a proxy with TLS, are in
[a protected deployment](../guides/protected-deployment.md).

## Numbers and their bounds

A variable that is a number takes it within these bounds. No value, or an
empty one, is the value unless set. Any other one ends the runtime at its
start, before anything runs, with the variable's name and what it takes; the
MQ and AMQP bridges do the same for those they read (`VEJAS_ACK_WAIT_SECS`,
`VEJAS_DLQ_EVENT_SECS`, `VEJAS_LEASE_TTL_SECS`, `VEJAS_STREAM_MAX_AGE_SECS`,
`VEJAS_STREAM_MAX_BYTES`,
`OTEL_TRACES_SAMPLER_ARG`, and each its own `VEJAS_AMQP_WAIT_SECS` and
`VEJAS_STOP_SECS`, or `VEJAS_MQ_WAIT_SECS`). `VEJAS_AGENT_INFLIGHT` is also at most
`VEJAS_HTTP_MAX_INFLIGHT`, and `VEJAS_KAFKA_DECODE_BYTES` a power of two. A
`VEJAS_ACK_WAIT_SECS` under 1 is taken as 1, and a `VEJAS_STATUS_SECS` under 5
as 5.

A detect unit takes a snapshot every `VEJAS_SNAPSHOT_SECS` only as long as
its snapshots take at most a tenth of the time: a slow one comes less often
([snapshot and resume](../concepts/detects.md#snapshot-and-resume)).

A variable that begins with `VEJAS_` and is within two letters of a name the
runtime reads is named once on the log at the start, with the name it may stand
for. It stops nothing.

| Variable | Takes | Unless set |
|---|---|---|
| `VEJAS_ACK_WAIT_SECS` | a number of seconds from 0.1 to 86400 | 30 |
| `VEJAS_DLQ_EVENT_SECS` | a whole number of seconds from 0 to 31536000 | 60 |
| `VEJAS_LEASE_TTL_SECS` | a whole number of seconds from 1 to 31536000 | 10 |
| `VEJAS_STREAM_MAX_AGE_SECS` | a whole number of seconds from 0 to 3153600000 | for ever |
| `VEJAS_STREAM_MAX_BYTES` | a whole number of bytes, 0 or more | no limit |
| `OTEL_TRACES_SAMPLER_ARG` | a fraction from 0 to 1 | 1 |
| `VEJAS_REPLICAS` | 1, 3 or 5 | 1 |
| `VEJAS_STATUS_SECS` | a whole number of seconds from 1 to 31536000 | 60 |
| `VEJAS_BEHIND_SECS` | a whole number of seconds from 1 to 31536000 | 600 |
| `VEJAS_SNAPSHOT_SECS` | a whole number of seconds from 1 to 31536000 | 5 |
| `VEJAS_SNAPSHOT_ACKS` | a whole number of messages, 1 or more | 10000 |
| `VEJAS_IDLE_CLOSE_SECS` | a whole number of seconds from 0 to 31536000 | 60 |
| `VEJAS_DETECT_MAX_RUNS` | a whole number of runs, 1 or more | 10000 |
| `VEJAS_RUN_SECS` | a whole number of seconds from 1 to 31536000 | 300 |
| `VEJAS_RUNS_MAX_BYTES` | a whole number of bytes, 1 or more | 1073741824 |
| `VEJAS_TOOL_CALLS_MAX` | a whole number of calls from 1 to 1000 | 20 |
| `VEJAS_EVENTS_MAX_BYTES` | a whole number of bytes, 1 or more | 33554432 |
| `VEJAS_HTTP_MAX_INFLIGHT` | a whole number of requests from 1 to 65536 | 256 |
| `VEJAS_HTTP_MAX_BODY_BYTES` | a whole number of bytes from 1 to 1073741824 | 8388608 |
| `VEJAS_HTTP_TIMEOUT_SECS` | a whole number of seconds from 1 to 86400 | 30 |
| `VEJAS_HTTP_HEAD_TIMEOUT_SECS` | a whole number of seconds from 1 to 86400 | 10 |
| `VEJAS_HTTP_IDLE_TIMEOUT_SECS` | a whole number of seconds from 1 to 86400 | 15 |
| `VEJAS_HTTP_BODY_PAUSE_SECS` | a whole number of seconds from 1 to 86400 | 10 |
| `VEJAS_HTTP_MAX_CONNECTIONS` | a whole number of connections from 1 to 65536 | 512 |
| `VEJAS_HTTP_MAX_CONNECTIONS_PER_ADDRESS` | a whole number of connections from 0 to 65536 | half of the connections |
| `VEJAS_TRACES_MAX_HOPS` | a whole number of hops, 1 or more | 100000 |
| `VEJAS_TRACES_MAX_BYTES` | a whole number of bytes, 1 or more | 268435456 |
| `VEJAS_TRACES_MAX_AGE_SECS` | a whole number of seconds from 1 to 3153600000 | 604800 |
| `OTEL_BSP_SCHEDULE_DELAY` | a whole number of milliseconds from 0 to 86400000 | 1000 |
| `OTEL_BSP_MAX_QUEUE_SIZE` | a whole number of spans from 1 to 1048576 | 4096 |
| `OTEL_BSP_MAX_EXPORT_BATCH_SIZE` | a whole number of spans from 1 to 1048576 | 512 |
| `OTEL_EXPORTER_OTLP_TIMEOUT` | a whole number of milliseconds from 1 to 86400000 | 10000 |
| `OTEL_EXPORTER_OTLP_TRACES_TIMEOUT` | a whole number of milliseconds from 1 to 86400000 | 10000 |
| `VEJAS_STOP_SECS` | a whole number of seconds from 1 to 600 | 5 |
| `VEJAS_DRAIN_SECS` | a whole number of seconds from 0 to 300 | 0 |
| `VEJAS_AMQP_WAIT_SECS` | a whole number of seconds from 1 to 3600 | 3 |
| `VEJAS_MQ_WAIT_SECS` | a whole number of seconds from 1 to 3600 | 3 |
| `VEJAS_AGENT_RATE` | a whole number of calls a minute from 1 to 10000 | 60 |
| `VEJAS_AGENT_INFLIGHT` | a whole number of requests from 1 to 65536 | 2 |
| `VEJAS_CANARIES` | a whole number of canaries from 1 to 64 | 2 |
| `VEJAS_PROPOSALS_PENDING_MAX` | a whole number of proposals from 1 to 10000 | 20 |
| `VEJAS_PROPOSALS_MAX_AGE_SECS` | a whole number of seconds from 10 to 315360000 | 604800 |
| `VEJAS_PROPOSALS_MAX_BYTES` | a whole number of bytes, 1 or more | 134217728 |
| `VEJAS_ACTION_TTL_SECS` | a whole number of seconds from 30 to 157680000 | 900 |
| `VEJAS_KAFKA_DECODE_BYTES` | a whole number of bytes, 1048576 or more | 33554432 |
| `VEJAS_KAFKA_DECODES` | a whole number of fetches from 1 to 64 | 2 |

## Secrets (ADR-0008)

| Variable | Purpose |
|---|---|
| `VEJAS_SECRETS_FILE` | File-backed secret store (dev), in place of the `VEJAS_SECRET_<PATH>` entries of the environment. |
| `VAULT_ADDR` / `VAULT_TOKEN` / `VEJAS_VAULT_MOUNT` | HashiCorp Vault backend for `secret("path/key")`. |

## Clustering (ADR-0020)

| Variable | Default | Purpose |
|---|---|---|
| `VEJAS_CLUSTER` | *(off)* | Enables the cluster guard: local file mutations are refused (409) — changes go through versions or proposals. It says nothing of the bus: the copies of what is made there are `VEJAS_REPLICAS`. A singleton source, or a detect unit with state, never runs without its lease: when the lease bucket cannot be opened, it stands by and tries again. The MQ and AMQP bridges read it too. `1` or `true` turns it on, `0`, `false` or no value leaves it off, and the runtime and both bridges refuse to start on any other value. |
| `VEJAS_INSTANCE` | host and pid | Instance identity for leases and audit. |
| `VEJAS_LEASE_TTL_SECS` | `10` | Lease TTL of singleton sources and detect units with state: crash-failover bound. The lease bucket keeps the TTL of the instance that made it. |

## Governed mode (ADR-0024)

| Variable | Purpose |
|---|---|
| `VEJAS_REQUIRE_APPROVAL=1` | Agents propose, a human approves: a change through `/mcp` or HTTP is refused, a tool says what to do instead (a proposal, or a change a human makes in the repository or the secret store), and `/mcp` serves its list of tools ([governed mode](../guides/governed-mode.md)). Needs `VEJAS_TOKEN` and `VEJAS_APPROVAL_TOKEN`, set and different. `1` or `true` turns it on, `0`, `false` or no value leaves it off, and the runtime refuses to start on any other value. |
| `VEJAS_APPROVAL_TOKEN` | The **human** approval credential (`X-Approval-Token` header). In governed mode the runtime refuses to start without it, without `VEJAS_TOKEN`, or with the two equal. |
| `VEJAS_AGENT_TOKEN` | The **agent's** credential (`Authorization: Bearer`, ADR-0045). It opens `/mcp` and nothing else: every other route answers it 403. In governed mode `/mcp` takes it alone, and stays closed without it. Outside governed mode `/mcp` takes it or `VEJAS_TOKEN`, and it does there what `VEJAS_TOKEN` does: only governed mode confines it. When set, `VEJAS_TOKEN` must be set too, and it must differ from `VEJAS_TOKEN` and `VEJAS_APPROVAL_TOKEN`, in every mode, or the runtime refuses to start. No process the runtime starts inherits it. Each call on it leaves a line in the log and a count in `vejas_agent_calls_total`. |
| `VEJAS_AGENT_RATE` | Calls a minute on the agent's credential, each call of a batch included: `60` by default, a whole number from 1 to 10000, and the runtime refuses to start on any other value. Past it a call is refused with the reason (429), and nothing waits. Each instance of a cluster counts its own. In governed mode a batch holds 10 calls at most. |
| `VEJAS_AGENT_INFLIGHT` | Requests the agent's credential holds in flight at once: `2` by default, a whole number from 1 to `VEJAS_HTTP_MAX_INFLIGHT`, and the runtime refuses to start on any other value. A call may hold the memory of the two runs it makes of an event, 256 MiB each, and the results it shows, 64 MiB of text. It never holds the last request slot, whatever the value. Past it a request is refused with the reason (429), and nothing waits. |
| `VEJAS_PROPOSALS_PENDING_MAX` | Proposals that wait at once, pending or being approved, every kind counted: `20` by default, a whole number from 1 to 10000. Past it a submission is refused with the reason, and a decision never is. An instance admits one submission at a time, so the cap holds on one instance whatever it answers at once. The instances of a cluster admit at the same moment, one each, each without the others' new records, so with `N` instances up to `N - 1` more may wait. The bucket's reserve keeps room for their decisions with up to `VEJAS_PROPOSALS_PENDING_MAX + 1` instances, 21 with the default and 3 with a cap of 2 (ADR-0045 point 8). |
| `VEJAS_PROPOSALS_MAX_AGE_SECS` | How long the queue's bucket, `<stream>_PROPOSALS`, keeps a record after its last change: `604800` (seven days) by default, from 10 s to ten years. A pending proposal expires, with an audit record, once it waited half of it, before the bucket drops it; the audit keeps the proof. An approval's claim lives ten minutes, or as long as a proposal waits when that is shorter: past that, an approval that did not record its outcome is resolved by what the file runs, `approved` or `failed`, with an audit record. The runtime looks for both every sixteenth of the wait, from a second to an hour, and twice in a claim's life at least: every 5 minutes by default. Applied to an existing bucket at start. Under 120 a claim lives less than a minute, and the runtime says so at start: keep it at 120 or more outside tests. |
| `VEJAS_PROPOSALS_MAX_BYTES` | The most the queue's bucket holds: `134217728` (128 MiB) by default. A full bucket refuses every write, a decision's too, so the queue keeps five writes of a proposal at its bound, 529 KiB each, for each proposal `VEJAS_PROPOSALS_PENDING_MAX` lets wait, and refuses a submission that would leave less. The runtime refuses to start when that reserve and one proposal more do not fit (5 958 656 bytes at the least for 2 waiting, 54 711 296 for 20). Decided records stay until they age out, three copies of a proposal for an approval, so with the defaults about 50 proposals at the 512 KiB bound fit in a week, and many more of a usual size; past that a submission is refused until records age out. A submission, a listing and the sweep each read every record. Applied to an existing bucket at start: set the three alike on every instance of a cluster, as the last one started gives the bucket its own. |
| `VEJAS_ACTION_TTL_SECS` | How long an action that a tool asked for waits for its approval: `900` (15 minutes) by default, from 30 s to half `VEJAS_PROPOSALS_MAX_AGE_SECS`, which it takes when that half is shorter than the default. Past it the action expires, with an audit record. |
| `VEJAS_CANARIES` | Canaries that run at once, whoever starts them: `2` by default, a whole number from 1 to 64, and the runtime refuses to start on any other value. Each runs its candidate on each message of its flow in a thread of its own, after the call that started it, and a run may hold 256 MiB. Past it a start is refused with the reason (429 on the panel's route), and nothing waits; the agent's trace says `slots`. A canary stopped gives its place back once its current run ends. A canary whose thread held more than 16 MiB gives the memory its runs freed back to the system when it ends, and a flow thread that allocates at that moment can wait for it, some tens of ms for each 256 MiB given back. A canary the bus refuses a reader stops, and its status says why. |

## Observability (ADR-0016)

| Variable | Purpose |
|---|---|
| `OTEL_EXPORTER_OTLP_ENDPOINT` | OTLP/HTTP-JSON span export to `<endpoint>/v1/traces` (hand-rolled, no SDK tree). `/metrics` (Prometheus) is always on. |
| `OTEL_EXPORTER_OTLP_TRACES_ENDPOINT` | The full URL for spans, used as given; wins over the generic endpoint. |
| `OTEL_EXPORTER_OTLP_HEADERS` / `OTEL_EXPORTER_OTLP_TRACES_HEADERS` | `key=value,…` (percent-encoded) sent with each export, for a backend token. Never logged. |
| `OTEL_EXPORTER_OTLP_TIMEOUT` / `OTEL_EXPORTER_OTLP_TRACES_TIMEOUT` | Milliseconds per export request (10000). |
| `OTEL_SERVICE_NAME` | Service name for exported spans (`vejas`). |
| `OTEL_RESOURCE_ATTRIBUTES` | Extra resource attributes, `key=value,…`. |
| `OTEL_TRACES_SAMPLER` / `OTEL_TRACES_SAMPLER_ARG` | Sampler (`parentbased_always_on`) and its ratio; failures are exported whatever it says. |
| `OTEL_BSP_SCHEDULE_DELAY` / `OTEL_BSP_MAX_EXPORT_BATCH_SIZE` / `OTEL_BSP_MAX_QUEUE_SIZE` | Export batching: 1000 ms, 512 spans per request, 4096 spans queued. |
| `VEJAS_TRACES` | The trace record (ADR-0034): `on` (default) keeps each hop in the `<stream>_TRACES` stream for the panel, `GET /traces` and `vejas_trace`; `off` records nothing. |
| `VEJAS_TRACES_PAYLOADS` | `off` keeps the record free of payloads and answers (default `on`, scrubbed). Errors stay, scrubbed too. Forced `off` with `VEJAS_PUBLIC`, whose record goes to a stream of its own, `<stream>_TRACES_PUBLIC`. |
| `VEJAS_TRACES_MAX_HOPS` / `VEJAS_TRACES_MAX_BYTES` / `VEJAS_TRACES_MAX_AGE_SECS` | The record's retention: 100000 hops, 268435456 bytes, 604800 s (seven days), whichever comes first. |

See [observability](../guides/observability.md) for what a trace holds.

## API flows

| Variable | Purpose |
|---|---|
| `VEJAS_API_TITLE` / `VEJAS_API_VERSION` / `VEJAS_API_DESCRIPTION` | OpenAPI metadata for flows exposed as APIs. |

## Standalone connector binaries

Each first-class connector binary reads its own `VEJAS_<NAME>_*` family plus
`NATS_URL` and `VEJAS_STREAM`. The certified recipes under
[`docs/examples/connectors/`](https://github.com/cpoder/vejas/tree/master/docs/examples/connectors)
are the authoritative, linted reference for: **IBM MQ** (`VEJAS_MQ_*`, plus
`VEJAS_MQ_LIB` to point at the redistributable client and `VEJAS_MQ_USER` /
`VEJAS_MQ_PASSWORD` for MQCSP auth, set both or neither;
`VEJAS_MQ_DURABLE`, required for a sink, the name of its place on the bus, one
for each sink; `VEJAS_MQ_DEDUP_FIELD` for the body field that gives a put its
CorrelId; `VEJAS_MQ_DEDUPE_MESSAGE_ID=1` for a source that gives the bus
`mq:<unit>:<queue>:<hex message id>` as the id; it and `VEJAS_MQ_COMPETING` take
`1`, `true`, `0` or `false`, and another value stops the start), **AMQP/RabbitMQ** (`VEJAS_AMQP_*`,
TLS via `VEJAS_AMQP_TLS_CA` / `VEJAS_AMQP_TLS_SERVER_NAME`;
`VEJAS_AMQP_URL`, `amqp[s]://user:password@host:port/vhost`, user,
password and vhost percent-decoded, with the parameters `heartbeat`,
`connection_timeout` and `channel_max` and no other;
`VEJAS_AMQP_DURABLE`, required for a sink, the name of its place on the
bus, one for each sink;
`VEJAS_AMQP_EXCHANGE` for the exchange a sink publishes on, checked at start;
`VEJAS_AMQP_KEY_ROUTES=1`, which needs it, for a sink that publishes with a
message's key as its routing key, ADR-0042; `VEJAS_AMQP_DEDUPE_MESSAGE_ID=1`
for a source that gives the bus `amqp:<unit>:<queue>:<message_id>` as the
id, ADR-0043; those two and `VEJAS_AMQP_COMPETING` take `1`, `true`, `0` or
`false`, and another value stops the start; `VEJAS_AMQP_UNIT` for the unit, `connector:<durable>` for a
sink and `connector:<subject>` for a source by default), **SAP**
(`SAP_*`), and **Salesforce** (`SF_*`, listed on the page
[Salesforce](../connectors/salesforce.md)).
