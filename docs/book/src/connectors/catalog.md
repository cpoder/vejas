# The certified catalog

**Twenty-one recipes**, every one *admitted* by CI — not "documented", proven:
credential lint (no literal secrets, single-sourced pattern), parse, then a
real data-flow check. The recipes live in
[`docs/examples/connectors/`](https://github.com/cpoder/vejas/tree/master/docs/examples/connectors)
— copy the manifest, fill your instance URL, set the secret it references,
wire a flow.

| Family | Recipes | Certified against |
|---|---|---|
| SaaS (http-poll / oauth-poll / http-out) | ServiceNow ×2, Jira ×2, Slack, Workday RaaS, Stripe, SendGrid, GitHub, PagerDuty, Discord | A mock through the product's own write path — data must flow |
| Webhook in | Shopify orders, scoped ingest (`ALLOW`) | Its own ingest: POST the fixture, see it on the bus |
| MQTT | source + sink | **A real mosquitto on every CI run** (incl. a 50-message QoS-1 burst) |
| AMQP/RabbitMQ | source + sink | **A real RabbitMQ on every CI run** (through the broker and back) |
| Kafka | source (`kafka-in`, the runtime's own client) | **A real Apache Kafka on every CI run** (a SCRAM login, one record through the broker) |
| Kafka | sink (`kafka-out`, the runtime's own client) | `e2e/kafka.sh` against a real Apache Kafka on every CI run: a round trip through `kafka-in`, a `kill -9`, a record refused for good, two instances |
| Kafka | sink (kcat bridge, the `kafka_sink` recipe) | Stated exception + the exec-sink stdio contract in the transport suite |
| IBM MQ | source + sink (transactional binary) | Stated exception + a real-queue-manager verification transcript (MQCSP auth, live backout) |

Three certification regimes, honestly labeled:

- **Mock-certified**: the admission boots a throwaway runtime + the
  recipe's mock; the probe must pass and a real message must flow.
- **Real-broker-certified**: the recipe ships `broker.sh` (a throwaway
  container) and `dataflow.sh`; CI sends messages through the actual
  broker.
- **Stated exception**: when a meaningful mock would *be* the system
  (a Kafka broker, a queue manager), the exception file says exactly what
  CI proves instead and what to verify against a dev instance — the first
  line is printed in the CI log, never silent.
