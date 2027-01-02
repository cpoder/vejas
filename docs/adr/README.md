# Architecture Decision Records

Each ADR captures one decision: its context, the decision, its status, and its
consequences. Format after Michael Nygard. New decisions get the next number
and never rewrite history — a reversed decision is a new ADR that supersedes
the old one.

**Status legend:** `Accepted` (decided & implemented) · `Accepted (partial)`
(decided, partly built) · `Proposed` (decided direction, not yet built) ·
`Superseded by NNNN`.

| # | Title | Status |
|---|---|---|
| [0001](0001-vejascript-native-language.md) | VejasScript as the native flow language | Accepted |
| [0002](0002-nats-only-infrastructure.md) | NATS JetStream as the only infrastructure dependency | Accepted |
| [0003](0003-package-model.md) | The package model | Accepted |
| [0004](0004-service-composition-exports.md) | Service composition & EXPORTS visibility | Accepted |
| [0005](0005-business-surface.md) | Business surface: literals, corrected in place | Accepted |
| [0006](0006-runtime-is-mcp-server.md) | The runtime is its own MCP server; flow-as-tool | Accepted, amended by 0045 |
| [0007](0007-connectors.md) | Connectors: native drivers + declarative manifests + bus contract | Accepted |
| [0008](0008-secrets-vault.md) | Secrets via a Vault, never in literals | Accepted |
| [0009](0009-all-rust-no-python.md) | All-Rust runtime, no Python | Accepted |
| [0010](0010-transformation-doctrine.md) | Transformation doctrine: small registry + code-by-example | Accepted |
| [0011](0011-connector-extensibility.md) | Connector extensibility: external process, not native libs; WASM later | Accepted |
| [0012](0012-deployment-topologies.md) | Deployment topologies: cells and outbound-only collectors | Accepted |
| [0013](0013-control-plane-leafnodes.md) | Remote control plane over NATS leaf nodes | Accepted (partial) |
| [0014](0014-sap-native-rust-nwrfc.md) | SAP connector: native Rust over the NW RFC SDK, no JVM | Accepted |
| [0015](0015-dead-letter-queue.md) | Persistent dead-letter queue with operator replay | Accepted |
| [0016](0016-observability-metrics-otlp.md) | Observability: hand-rolled Prometheus `/metrics` and OTLP trace export | Accepted |
| [0017](0017-connector-admission-test.md) | The connector admission test | Accepted |
| [0018](0018-shadow-replay-on-persisted-traffic.md) | Shadow-replay on persisted traffic (+ promote audit trail) | Accepted |
| [0019](0019-rules-view-read-only-projection.md) | Rules-view: read-only rule projection (N1/N2/N3 doctrine) | Accepted |
| [0020](0020-clustering-zero-downtime.md) | Clustering & zero-downtime: competing durables + KV singleton leases | Accepted, amended by 0046 |
| [0021](0021-versioning-canary-timetravel.md) | Versioning, canary & time-travel (cluster-wide promotion) | Accepted |
| [0022](0022-kafka-connector-exec-bridge.md) | Kafka connector: exec-bridge over kcat (offsets in our KV) | Superseded by 0044, except for Kerberos |
| [0023](0023-ibm-mq-transactional-connector.md) | IBM MQ: first-class transactional connector (destructive get, syncpoint) | Accepted |
| [0024](0024-proposal-queue.md) | The proposal queue: governed change, from agents and the fleet | Accepted, amended by 0045 |
| [0025](0025-mqtt-hand-rolled-sync-client.md) | MQTT: hand-rolled sync client (3.1.1, QoS 0/1, in-binary) | Accepted |
| [0026](0026-amqp-connector-amiquip-spike.md) | AMQP 0-9-1 (RabbitMQ): a sync connector on amiquip | Accepted |
| [0027](0027-pulsar-connector-spike.md) | Apache Pulsar: spike, and a deliberate defer | Proposed |
| [0028](0028-open-core-boundary.md) | The open-core boundary | Accepted |
| [0029](0029-failure-mode-guardrails.md) | The failure-mode guardrails | Accepted |
| [0030](0030-enterprise-repo-architecture.md) | How the enterprise tier attaches: seams, not plugins | Proposed |
| [0031](0031-pattern-detection-unit-varpulis-engine.md) | Pattern detection as a unit type: the Varpulis engine embedded | Accepted (partial): the unit built; the panel graph and the business surface of a VPL program not; amended by 0044 on event time |
| [0032](0032-invoke-calls-any-service.md) | `invoke` calls any service: code, or a connector that answers | Accepted (partial): http-rpc built; recorded answers not |
| [0034](0034-observability-as-the-trust-surface.md) | Observability as the trust surface: one trace per event, an end-to-end view with provenance | Accepted (partial): one trace per event and the trace record built; statement snapshots and provenance not |
| [0035](0035-async-nats-bus-island.md) | The NATS client moves to async-nats, behind one synchronous module | Accepted |
| [0036](0036-integration-agent-separate-binary.md) | The integration agent is a separate binary, a client of `/mcp` | Accepted, not built |
| [0037](0037-how-the-connector-catalog-grows.md) | How the connector catalog grows: vendors as certified recipes on protocol drivers | Accepted (partial) |
| [0038](0038-one-connector-contract-two-packagings.md) | One connector contract, two packagings: a crate, in the runtime or standalone | Accepted (partial): the split and the crate built; standalone packaging not |
| [0039](0039-a-flow-sees-its-message-and-owns-its-failures.md) | A flow sees its message as it came, and owns its failures | Accepted: the request as sent, messages that are not JSON, `try`/`catch` and `seen`/`remember` built |
| [0040](0040-a-flow-holds-its-source-while-a-system-is-down.md) | A flow holds its source while a system it calls is down | Accepted (partial); amended: a sink holds too |
| [0041](0041-the-playground.md) | The playground: the language in the browser, and a live runtime shown read-only | Accepted (partial) |
| [0042](0042-an-emit-carries-a-key-headers-and-a-time.md) | An emit carries a key, headers and a time, and a flow reads those of its message | Accepted (partial), amended by 0043: built but for IBM MQ message properties |
| [0043](0043-an-emit-has-an-id-and-its-options-are-never-dropped-in-silence.md) | An emit has an id that drops its duplicates, and its options are never dropped in silence | Accepted (partial): built but for IBM MQ message properties |
| [0044](0044-the-runtime-speaks-kafka-itself.md) | The runtime speaks Kafka itself, on a pure-Rust client | Accepted: steps 1 to 6 built |
| [0045](0045-a-tool-that-acts-waits-for-a-human.md) | A tool reads at once, and a tool that acts waits for a human | Accepted, partly built |
| [0046](0046-a-cluster-loses-a-machine-and-nothing-else.md) | A cluster loses a machine and nothing else | Proposed |
| [0047](0047-where-a-unit-starts.md) | Where a unit starts: a new one with what comes next, a renamed one where it stopped | Accepted |
| [0048](0048-the-reads-take-a-credential.md) | The reads take a credential of their own, `VEJAS_READ_TOKEN` | Accepted |
| [0049](0049-the-clients-of-the-api-flows-have-a-key-each.md) | The clients of the API flows have a key each | Accepted |
| [0050](0050-the-runtime-serves-tls.md) | The runtime serves TLS from a certificate and its key | Accepted |
| [0051](0051-a-token-of-an-identity-provider-names-a-client.md) | A token of an identity provider names a client | Accepted |
| [0052](0052-whom-the-runtime-trusts-when-it-calls.md) | Whom the runtime trusts when it calls, and how it says who it is | Accepted |
| [0053](0053-a-flow-computes-on-dates-and-has-no-clock.md) | A flow computes on dates, and has no clock | Accepted |
| [0054](0054-a-flow-says-the-shape-of-a-text.md) | A flow says the shape of a text | Proposed |
| [0055](0055-sql-statements-are-declared-and-their-values-bound.md) | SQL statements are declared, and their values are bound | Proposed |
| [0056](0056-a-file-is-taken-once-and-written-whole.md) | A file is taken once, and written whole | Proposed |
| [0057](0057-helm-chart.md) | A Helm chart: instances against a bus of its own release, files from ConfigMaps or an image | Accepted |
| [0058](0058-messages-are-written-in-a-database-by-a-sink.md) | Messages are written in a database by a sink | Proposed |
| [0059](0059-rows-are-taken-by-a-source-in-the-transaction-that-publishes-them.md) | Rows are taken by a source in the transaction that publishes them | Proposed |
| [0060](0060-turns-at-the-times-of-a-calendar.md) | Turns at the times of a calendar | Proposed |
| [0061](0061-a-flow-says-the-shape-of-what-it-takes.md) | A flow says the shape of what it takes | Accepted |
| [0062](0062-a-service-that-only-reads-keeps-its-answers.md) | A service that only reads keeps its answers for a while | Accepted |
| [0063](0063-values-that-differ-between-machines.md) | Values that differ between machines come from one file an environment | Accepted |

## Template

```markdown
# NNNN — Title

- Status: Proposed | Accepted | Accepted (partial) | Superseded by NNNN
- Date: YYYY-MM-DD

## Context
What forces are at play? What problem or tension prompts a decision?

## Decision
What we decided, stated plainly.

## Consequences
What becomes easier, harder, or constrained. Include the negative ones.

## Alternatives considered
What else was on the table and why it lost.
```
