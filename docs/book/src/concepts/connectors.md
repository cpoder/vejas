# Connectors

A connector puts external systems on the bus. There are three shapes, by
escalating need (ADR-0007/0011):

1. **A manifest on a built-in driver** — most SaaS is this: a `.vjs` file
   with `driver "http-poll"` (or `oauth-poll`, `http-out`, `http-in`,
   `mqtt-in/out`, `timer`, `slack-out`…) and UPPERCASE config. No code.
   The driver catalog with each config contract: `GET /drivers` or the
   `vejas_drivers` MCP tool.
2. **An exec bridge** — `exec-source` / `exec-sink` / `exec-stream-source`
   / `rpc:exec` run a child program in any language over stdio. Kafka rides
   this (kcat carries the full librdkafka auth matrix); the generic
   offset-resume (`OFFSET_KV`) gives publish-before-commit resume in our
   KV, kill -9-proof (CI-tested).
3. **A first-class standalone binary** — when the ordering that guarantees
   no-loss must live in one process with its own bus client: IBM MQ
   (MQGET-under-syncpoint → bus pub-ack → MQCMIT) and AMQP/RabbitMQ
   (consume→pub-ack→ack; publish→confirm→ack). Configured by env, not by
   manifest. See [Brokers](../connectors/brokers.md).

Whatever the shape, the same rules hold: subjects under `vx.`, at-least-once
with the ack *after* the side effect, credentials through `secret()` or the
deployment's secret machinery — never a literal (a CI lint enforces it on
every certified recipe), and an admission test that proves data actually
flows ([the certified catalog](../connectors/catalog.md)).

## What a message carries beside its body

A flow's `emit` can set a key, headers and an event time
(`emit "vx.out", body, {key: id, headers: {eventType: "x"}, time: at}`,
ADR-0042), and each emit of a bus flow has an id that the stream reads to
drop a duplicate (ADR-0043). On the bus they are NATS headers: the key as
`Vejas-Key`, the time as `Vejas-Time` (milliseconds), the id as
`Nats-Msg-Id`, each header under its own name. A connector maps them where
its protocol has a place, and says where it has none:

| Connector | Key | Headers | Time | Emit id |
|---|---|---|---|---|
| `http-out` | no | request headers (the manifest's `HEADERS` win; `Host`, `Content-Length`, `Expect` and the hop-by-hop headers never come from a message) | no | no |
| `exec-sink` | `VEJAS_KEY` | `VEJAS_HEADERS`, a JSON doc | `VEJAS_TIME`, ms | `VEJAS_EMIT_ID` |
| `mqtt-out`, `slack-out` | no | no | no | no |
| AMQP (standalone) | the routing key, with `VEJAS_AMQP_KEY_ROUTES=1` | application headers | `timestamp`, seconds | `message_id` |
| IBM MQ (standalone) | no | not yet: properties are not built | no | no |

Sources do the reverse. `http-in` puts on the bus the request headers an
`api` flow would be given: `accept`, `content-type`, `idempotency-key`,
`user-agent`, `x-correlation-id`, `x-request-id`, and those its `API_HEADERS`
list names, never one whose name reads as a credential. The AMQP source gives
the application headers, the `timestamp` as the time, and `message_id` as the
id, so the bus drops a message the broker delivered twice.

Nothing is dropped in silence. A flow whose emit sets a part that a sink of
the same project has no place for does not start, and its error names the
line, the sink and the part. A sink whose manifest says `OPTIONS = "body"`
sends the body alone, knowingly. What the check at load cannot see, a
subject computed at run time or a sink added later, the sink names on its
hop: `vejas.not_sent` in the trace record, `not sent: key` in `/events`, and
once on the log.
