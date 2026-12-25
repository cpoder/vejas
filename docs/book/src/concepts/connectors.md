# Connectors

A connector puts external systems on the bus. There are three shapes, by
escalating need (ADR-0007/0011):

1. **A manifest on a built-in driver** — most SaaS is this: a `.vjs` file
   with `driver "http-poll"` (or `oauth-poll`, `http-out`, `http-in`,
   `mqtt-in/out`, `kafka-in/out`, `timer`, `slack-out`…) and UPPERCASE config.
   No code.
   The driver catalog with each config contract: `GET /drivers` or the
   `vejas_drivers` MCP tool.
2. **An exec bridge** — `exec-source` / `exec-sink` / `exec-stream-source`
   / `rpc:exec` run a child program in any language over stdio. A Kafka
   cluster that requires Kerberos is read and written this way, with kcat
   ([Exec bridges](../connectors/exec.md)); the generic offset-resume
   (`OFFSET_KV`) gives publish-before-commit resume in our KV,
   kill -9-proof (CI-tested).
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

## The schedule of a poll and of a timer

`timer`, `http-poll`, `oauth-poll` and `exec-source` take turns, one every
`INTERVAL_SECS`.
The schedule is kept on the bus, in `<stream>_OFFSETS` under `schedule.<unit>`,
so it holds over a restart, and for the instance that takes over in a
cluster.

- A turn is due one interval after the last one was.
- A turn that fell due while nothing ran goes at once: one, however many were
  missed. The next ones keep the beat of the first.
- With no record, or with an edited manifest (a comment counts), a poll or an
  `exec-source` goes
  at once and a timer waits one interval, counted from that start.
- A turn counts once it went through: a timer's event is stored, or each
  endpoint of a poll has been asked, whatever it answered, or the command of
  an `exec-source` has ended. A run that ends
  before that, a token endpoint that refuses for one, takes the turn again.
- A clock set back puts the next turn one interval away at most.
- When `<stream>_OFFSETS` does not answer, a start waits for it, 30 s at most,
  as for a bus that starts beside the runtime. Past that, and while the unit
  runs, the turns go on and the log says so once.

A tick or a page that the bus does not confirm is tried again, 0.5 s to 30 s
apart, and the unit's `last_error` says so until it is through. One that the
bus refuses for good, over the stream's size limit or on a sealed stream, is a
failure of the unit, and the schedule goes on. A poll shows what it leaves out as a failure of the unit and a line on
the log: a page over what the bus takes (the next ones follow), a next page
past `MAX_PAGES`, the missing details of an `EXPAND`, an answer that is not
JSON. An answer takes 8 MiB at most, or what the bus takes if that is more; a
token endpoint's takes 64 KiB.

## While its system is down, a sink holds

A sink does what a flow does while a system it calls is down
([the hold](composition.md#while-a-system-is-down-the-hold), ADR-0040): it
keeps its message, tries again until the system answers, and goes on in
order. The messages behind it wait on the bus. What a sink does with a
message depends on what its system said of it:

| What the system said | What the sink does |
|---|---|
| It took the message: a 2xx, whatever comes of the rest of the answer; a command that exits 0. | The message is acked. |
| It refuses this message for what it is: a 4xx outside the lines below, a 3xx (no redirect is followed), a header HTTP cannot carry, a key with a NUL byte for a command's environment. | A [dead letter](../guides/dlq-replay.md) at once. |
| It takes nothing now: no connection, a 408, 425, 429 or 503, a status that `RETRY_ON` lists; a broker that is not there; a command that does not start. | The message is tried again, then the sink holds. |
| Something that does not say whose fault it is: a 401, 403 or 407, which speaks of the sink's credential and may speak of this one message; a 500 or another 5xx, a gateway's 504 among them; a connection closed once it was made; no answer within `TIMEOUT_MS`; a broker that took the session and does not acknowledge the message; a command that exits with another status. | The message is tried again, then the message after it says. |

```
driver "http-out"
SUBJECT = "crm.contacts"
URL = "https://crm.example/api/contacts"
HEADERS = {"Authorization": secret("env://CRM_AUTH")}
TIMEOUT_MS = 30000
ATTEMPTS = 3
DELAY_MS = 1000
PROBE_MAX_MS = 60000
HEALTH_URL = "https://crm.example/health"
```

- **A `SUBJECT` that changes** is read through [another durable
  consumer](https://github.com/cpoder/vejas/blob/master/docs/SUBJECTS.md#durable-consumers);
  the first keeps its place, and a manifest put back goes on from there.
- **A refused credential** costs no message. On a 401, 403 or 407 the runtime
  reads its [secret store](secrets.md) at once, at most once every 5 seconds,
  and a sink whose secret changed starts again with it: what it had in hand
  goes out with the new value. Until the system takes it, the sink holds, as
  below. A 403 may also be about one message: when the message behind it
  passes, it is a dead letter. With `RETRY_ON = [403]` the sink waits on it
  all the same, and with `WHEN_DOWN = "dead-letter"` every message keeps
  moving.
- A number may be written as a text, `"9"`, as `secret()` or an f-string
  gives it. `ATTEMPTS` and `DELAY_MS` are 0 or more, `PROBE_MAX_MS` and
  `TIMEOUT_MS` are 1 or more. A sink does not start with anything else: its
  state says which setting and why. Nor does it start with a `HEALTH_URL`
  that is not an http or https URL.
- `TIMEOUT_MS` bounds the command of `exec-sink` (5 minutes, see
  [exec bridges](../connectors/exec.md#when-the-command-of-a-sink-fails)).
  It bounds the connection and the answer of `http-out` and
  `slack-out` (30 s). A message whose answer comes later is sent again, and
  is a dead letter in the end when the messages after it pass: give a system
  that takes longer a higher value.
- The message is tried in hand `ATTEMPTS` times (3), `DELAY_MS` apart (1 s),
  or when the system asked to be tried again (`Retry-After`). Nothing is
  announced: a blip costs a delay. A message that the system refuses with a
  500 costs the messages behind it the same delay, `(ATTEMPTS - 1) x
  DELAY_MS`, 2 s with the defaults: the price of keeping the order. For a
  system that often answers 500 to what it refuses, take `ATTEMPTS = 1`: the
  next message is asked at once, and nothing waits.
- Then the sink is **held**. It probes after `DELAY_MS`, then twice as long
  each time, up to `PROBE_MAX_MS` (60 s). A probe is the message itself;
  with `HEALTH_URL`, it is first a GET with the sink's headers, and the
  message is sent once that answers 2xx.
- **Whose fault an error is.** After a 500, the last try of the message is
  followed at once by the first try of the message behind it. If that one
  passes, the system is well: the first is a dead letter, whose error ends
  with "the system takes the messages after it", and the sink goes on. If it
  fails too, the sink holds, and each probe tries one message more than the
  last, in order, ten at most, until one passes: those before it are then
  dead letters. It goes past the second one for a second at most, so that a
  system slow to answer seldom comes back in the middle of a probe; one probe
  in ten tries ten messages however long that takes. That one alone asks the
  messages behind when the first one's error took ten seconds or more, since
  a system that hung may be back by then. So a message that a system never
  answers in time holds the others for about twelve minutes with the defaults,
  or until a person releases it. A message is never sent after one that was
  behind it. When the system stops taking messages in the middle of a probe,
  none is a dead letter. With nothing behind it, the message waits for the
  next one that comes. Up to nine bad messages in a row are found so. Ten or
  more hold the sink until a person comes (see the table below).
- **A status that always means that your system is down** belongs in
  `RETRY_ON`: with `RETRY_ON = [500, 502]` the sink holds on them as on a 503,
  sends nothing but the first message, and makes no dead letter. Without it, a
  system that answers 500 to everything while it is down may come back in the
  middle of a probe. The messages it refused a moment before are then dead
  letters, and nothing is wrong with them:
  [replay](../guides/dlq-replay.md) them. The longer it takes to answer its
  errors, the likelier that is: list the ones that take a second or more.
- **What it has in hand is its own.** A sink takes up to 64 messages at a
  time and keeps them in progress on the bus until each is settled, so no
  other instance is given one, however long the system takes. An instance
  that dies gives them back after the ack wait (`VEJAS_ACK_WAIT_SECS`): the
  messages that follow them go out first.
- **The bus away, nothing is sent.** A message sent then could not be acked,
  and the bus would give it again. The sink waits: its `status` is `waiting`,
  `last_error` says why, and it goes on once the connection is back. When the
  bus has not answered for two thirds of the ack wait, what the sink has in
  hand may soon be another instance's: it drops it, sends none of it, and
  takes it again from the bus, first and in order, if no other instance did.
  So a cut costs a delay, and the message that was under way as it began may
  be sent twice.
- **A stop waits for no system.** What the sink has in hand goes back to the
  bus at once, first to last, and comes before the messages after it. A
  request under way as the runtime stops may be made again at the next
  start: delivery is at least once.
- With several instances, each holds what it has in hand and says so. The
  messages go out in order within an instance.

A hold is seen as a flow's is: the `status` is `held`, and `hold` in
`GET /topology` and `vejas_topology` gives the sink's name as `service`,
since when, the last error, the tries, the probes, the next probe, the
message and how many wait behind it. The panel says it on the connector's
page. `held`, then `resumed`, `failed`, `released` or `stopped`, is published
on `vx.flow.events` with `unit: "connector:crm_out"`, once each and not at
every probe, and `/metrics` has `vejas_flow_held{unit,service}` and
`vejas_hold_probes_total{unit}`.

**Woken by a `held`.** The hold's `last_error` says which case it is:

| `last_error` | What it means | What to do |
|---|---|---|
| No connection, or a 408, 425, 429 or 503. | The system takes nothing now. | See to the system. The sink goes on by itself, in order, and loses nothing. `POST /hold/probe` spares it the wait for its next probe. |
| An error, and that the message after it failed too, or the 2 to 9 after it. | The system answers an error to each message it is sent: it is down, or all these messages are bad. | If the system is down, nothing on the sink. If it is well, release the first message, or see to them all at once (below). |
| An error alone. | Nothing says yet whose fault it is: there is no message behind it, or the error took ten seconds or more to come, and one probe in ten asks the next message. | Nothing: that message tells. Or release the first. |
| The unit is `waiting`, not `held`. | The bus is away, does not answer, or takes no dead letter. | See to the bus. |

Ten bad messages in a row look like an outage: a SOAP service answers 500 to
every order it refuses, and a bad file is enough. Set
`WHEN_DOWN = "dead-letter"` in the manifest and reload: the good messages pass
at once, and each bad one is a dead letter within a minute. Then set it back.

A person ends a hold with `POST /hold/release` and
`{"unit": "connector:crm_out"}`: the message is a dead letter now, with no
request more, and the sink goes on with the next one. `POST /hold/probe` has
the sink try now. Both take the write token, are human acts in governed
mode, and are in the audit.

A dead letter that the bus does not take, because its stream is full or the
bus is away, is tried again, and the messages behind wait for it: the sink's
`status` is `waiting`, and `last_error` says why until the letter is written.

**Without the hold.** `WHEN_DOWN = "dead-letter"` lets no message wait for
another: one that failed goes back to the bus and comes again after
`DELAY_MS`, then after 5, 15 and 30 s, while the others pass it, and it is a
dead letter at its fifth delivery. Take it for a sink whose messages do not
depend on one another and age badly, and expect dead letters to
[replay](../guides/dlq-replay.md) after an outage longer than a minute.

`kafka-out` holds by partition: a request the cluster does not take is tried
again, 200 ms to 5 s apart, before the ones after it
([Brokers](../connectors/brokers.md)). It has no `WHEN_DOWN`; its hold is seen
and ended as above. The standalone AMQP and IBM MQ connectors have loops of
their own.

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
| `http-out` | no | request headers (the manifest's `HEADERS` win, and a URL's user and password count as its `Authorization`; `Host`, `Content-Length`, `Expect` and the hop-by-hop headers never come from a message, nor one whose name reads as a credential unless `FORWARD_HEADERS` names it, and a header it leaves out is refused at load when a flow names it, else named on the hop and once on the log; a value that is not ASCII is a dead letter at once) | no | no |
| `exec-sink` | `VEJAS_KEY` | `VEJAS_HEADERS`, a JSON doc | `VEJAS_TIME`, ms | `VEJAS_EMIT_ID` |
| `mqtt-out`, `slack-out` | no | no | no | no |
| AMQP (standalone) | the routing key, with `VEJAS_AMQP_KEY_ROUTES=1` on the exchange `VEJAS_AMQP_EXCHANGE` names, published as mandatory | application headers | `timestamp`, seconds, from 1970 | `message_id`, its SHA-256 past 255 bytes |
| IBM MQ (standalone) | no | not yet: properties are not built | no | no |

`exec-sink` sets its variables only for the parts its manifest names in
`OPTIONS` (`OPTIONS = "key,headers"`): the command is the operator's, and
only its recipe knows what it reads. Without `OPTIONS` it sends the body
alone, and a flow that sets a part on its subject does not start. A
manifest's `ENV` may not set them.

Sources do the reverse. `http-in` puts on the bus the request headers an
`api` flow would be given: `accept`, `content-type`, `idempotency-key`,
`user-agent`, `x-correlation-id`, `x-request-id`, and those its `API_HEADERS`
list names, never one whose name reads as a credential. They are the
request's: a flow reads them in `envelope.headers`, and a sink sends them on
only when a flow sets them on its emit, so a relay from `http-in` to a sink
sends what it sent before. When they do not fit on the bus with the body,
they give way and the log says so once; a body that does not fit alone is
answered 413. The AMQP source gives the application headers, the
message's as http-in's are the request's, and the `timestamp` as the time.
It keeps `message_id` out of the bus's dedupe unless
`VEJAS_AMQP_DEDUPE_MESSAGE_ID=1` asks for it, as
`amqp:<unit>:<queue>:<message_id>`.

Nothing is dropped in silence. A flow whose emit, or one of a service it
invokes, sets a part that a sink of the same project does not send does not
start, and its error names the line, the sink and the part; an `api` flow
refused so answers 503. A sink whose manifest says `OPTIONS = "body"` sends
the body alone, knowingly. What the check at load cannot see, a
subject computed at run time or a sink added later, the sink names on its
hop: `vejas.not_sent` in the trace record, `not sent: key` in `/events`, and
once on the log.
