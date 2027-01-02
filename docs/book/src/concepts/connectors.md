# Connectors

A connector puts external systems on the bus. There are three shapes, by
escalating need (ADR-0007/0011):

1. **A manifest on a built-in driver** — most SaaS is this: a `.vjs` file
   with `driver "http-poll"` (or `oauth-poll`, `http-out`, `http-in`,
   `mqtt-in/out`, `kafka-in/out`, `file-poll`, `file-out`, `timer`, `slack-out`…)
   and UPPERCASE config. No code.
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

`timer`, `http-poll`, `oauth-poll`, `exec-source`,
[`file-poll`](../guides/files.md) and
[`sql-poll`](../guides/rows-of-a-table.md) take turns, one every
`INTERVAL_SECS`, or [at the times of a calendar](#at-the-times-of-a-calendar)
(`CRON`).
The schedule is kept on the bus, in `<stream>_OFFSETS` under
`schedule.<place>`, so it holds over a restart, and for the instance that takes
over in a cluster. The place is the name of the file that the unit was made for:
the schedule holds over a new name too.

- A turn is due one interval after the last one was.
- A turn that fell due while nothing ran goes at once: one, however many were
  missed. The next ones keep the beat of the first.
- With no record, or with an edited manifest (a comment counts), a poll or an
  `exec-source` goes
  at once and a timer waits one interval, counted from that start.
- A turn counts once it went through: a timer's event is stored, or each
  endpoint of a poll has been asked, whatever it answered, the command of
  an `exec-source` has ended, `file-poll` has gone through its folder or
  failed to, or `sql-poll` has taken until nothing was left or a take failed.
  With `CRON`, a poll that failed is taken again, as
  [below](#at-the-times-of-a-calendar).
  A run that ends
  before that, a token endpoint that refuses for one, takes the turn again.
- A clock set back puts the next turn one interval away at most.
- When `<stream>_OFFSETS` does not answer, a start waits for it, 30 s at most,
  as for a bus that starts beside the runtime. Past that, and while the unit
  runs, the turns go on and the log says so once. A timer by interval whose
  start got no answer asks for the record again until the bus gives it or a turn
  is over, as a calendar does: a tick that fell due while nothing ran goes then.

### At the times of a calendar

`CRON`, with `TIMEZONE`, stands instead of `INTERVAL_SECS`; a guide shows it
[at work](../guides/calendar.md). Its five fields are the minute, the hour, the
day of the month, the month and the day of the week.

- A field takes `*`, a number, a range (`1-5`), a step (`*/15`, `8-18/2`) and a
  list of these (`1,15,20-25`). Months and weekdays have their English names too
  (`JAN`, `MON-FRI`), and 0 and 7 are both Sunday.
- `L` in the day of the month is its last day. `MON#1` to `MON#5` in the day of
  the week are the first to the fifth Monday of the month.
- The day of the month and the day of the week are not both other than `*`, and
  there are no seconds and no `@daily`. What is refused says what to write.
- `TIMEZONE` is a zone's name, as `Europe/Paris`, `UTC` or an offset. There is
  no default one.
- A time that the clocks skip is read as if they had not moved yet. One that
  they show twice is the first of the two, and both when the hour field begins by
  `*`.
- The first turn waits for the calendar's next time, a poll's too. An edit of
  anything but `CRON` and `TIMEZONE` keeps the schedule; an edit of one of the
  two starts it from now, and the log says of the last turn taken that those
  missed since are not looked at.
- A turn that is past when the unit looks (it did not run, or the turn before
  took long) goes at once: one, however many there were. A timer's `MISSED`
  says `"all"` (each tick, 1,000 at most) or `"none"` instead of `"last"`.
- A poll's turn in which something failed, or that left a file that is not
  whole, is taken again after one minute, then after twice as long each time,
  30 minutes at most, until one goes through or the calendar's next time comes.
  The record does not move meanwhile, so a restart takes it at once. An
  `exec-source` is not run again.
- A record more than a day ahead of the clock is left aside, and the log says
  both times. It is kept, and holds again once the clock is set right: less than
  a day before it, with more than a day of turns missing since the last one.
- When the bus does not answer at a start, the record is asked for again until it
  does or a turn is over.

A file is refused for its calendar when it is loaded, and when it is written
through `vejas_write_flow`, `vejas_propose` or the panel. `vejas_write_flow` and
`vejas_propose` answer with the next five turns (`next_turns`). `GET /topology`
says the `turns` of each unit that takes them, and the panel shows the next one.

A tick or a page that the bus does not confirm is tried again, 0.5 s to 30 s
apart, and the unit's `last_error` says so until it is through. Each try carries
the same id, and the bus drops a copy while it remembers the id, three minutes
on the stream that the runtime makes, with the default ack wait. A bus that goes
away just after it stored one, and comes back later than that, stores it once
more under the same id. One that the bus refuses for good, over the stream's
size limit or on a sealed stream, is a failure of the unit, and the schedule
goes on.

A poll shows what it leaves out as a failure of the unit and a line on the log:
a page over what the bus takes (the next ones follow), a next page past
`MAX_PAGES`, the missing details of an `EXPAND`, an answer that is not JSON. A
page of an `EXPAND` whose details get no answer three times in a row (a time
limit, a connection that fails) is not published: it is asked again as a page
that cannot be read. Its details are asked for while the page fits a message of
the bus, and an answer with no list in `list_field` goes out as it is, with a
line that says so. The `body` of an envelope is the JSON as the API wrote it,
its spacing and the digits of its numbers included. A page of an `EXPAND` is
written anew, and there a number of more than 17 digits is rounded. An answer
takes 8 MiB at most, or what the bus takes if that is more; a token endpoint's
takes 64 KiB. An `oauth-poll` unit reads `failing` until a turn of the endpoint,
or of the `EXPAND`, that left something out leaves nothing out. A next link that
begins with `/` is read under `BASE_URL`, its path included. `Retry-After` is
not looked at: a 429 is a failure of the turn, and the next turn, or the next
try of a calendar's turn, comes at its own time. An API that answers 200 with an
error in its body is published as any page: the flow looks at it.

## While its system is down, a sink holds

A sink does what a flow does while a system it calls is down
([the hold](composition.md#while-a-system-is-down-the-hold), ADR-0040): it
keeps its message, tries again until the system answers, and goes on in
order. The messages behind it wait on the bus, as long as the stream keeps them
([its limits](../guides/observability.md#what-waits-near-the-streams-limits)). What a sink does with a
message depends on what its system said of it:

| What the system said | What the sink does |
|---|---|
| It took the message: a 2xx, whatever comes of the rest of the answer; a command that exits 0. | The message is acked. |
| It refuses this message for what it is: a 4xx outside the lines below, a 3xx (no redirect is followed), a header HTTP cannot carry, a key with a NUL byte for a command's environment. | A [dead letter](../guides/dlq-replay.md) at once. |
| It takes nothing now: no connection, a 401 or 407, which refuses the sink's credential (not with `FORWARD_HEADERS`, below), a 408, 425, 429 or 503, a status that `RETRY_ON` lists; a broker that is not there; a command that does not start. | The message is tried again, then the sink holds. |
| Something that does not say whose fault it is: a 403, which speaks of the sink's credential and may speak of this one message, as a 401 or 407 does with `FORWARD_HEADERS`; a 500 or another 5xx, a gateway's 504 among them; a connection closed once it was made; no answer within `TIMEOUT_MS`; a broker that took the session and does not acknowledge the message; a command that exits with another status. | The message is tried again, then the message after it says. |

```
driver "http-out"
SUBJECT = "crm.contacts"
URL = "https://crm.example/api/contacts"
HEADERS = {"Authorization": secret("crm/auth")}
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
  below. On a 401 or a 407 no message can pass: the sink sends the first one
  alone at each probe. A 403 may also be about one message: when the message
  behind it passes, it is a dead letter. So may a 401 or a 407 of a sink whose
  manifest has `FORWARD_HEADERS`, as a message may bring its own credential.
  With `RETRY_ON = [403]` the sink waits on it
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
  message is sent once that answers 2xx ([which certificates](#certificates)
  it goes by).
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
- **What it has in hand is its own.** A sink takes up to 64 messages or
  2 MiB at a time, a larger message by itself, and keeps them in progress on
  the bus until each is settled, so no other instance is given one, however
  long the system takes. An instance that dies gives them back after the ack
  wait (`VEJAS_ACK_WAIT_SECS`): the messages that follow them go out first.
  A restart of the bus's server is the exception: it gives again at once what
  an instance had in hand and that was stored longer ago than the ack wait, to
  whichever instance asks first. With several instances such a message can be
  sent twice.
- **Its name is its place on the bus.** Two sinks named `to-erp` and `to_erp`
  would read one durable consumer, and each send part of the other's messages:
  neither is loaded, and `/topology` says why. Rename one of the two files.
  A sink that is new on the bus sends what comes from the load of its file on,
  and a renamed one goes on where it stopped. To send it the past, ask
  `POST /units/start` ([durable
  consumers](https://github.com/cpoder/vejas/blob/master/docs/SUBJECTS.md#durable-consumers)).
- **The bus away, nothing is sent.** A message sent then could not be acked,
  and the bus would give it again. The sink waits: its `status` is `waiting`,
  `last_error` says why, and it goes on once the connection is back. When the
  bus has not answered for two thirds of the ack wait, what the sink has in
  hand may soon be another instance's: it drops it, sends none of it, and
  takes it again from the bus, first and in order, if no other instance did.
  So a cut costs a delay, or a [dead
  letter](../guides/dlq-replay.md#when-the-stream-lets-go-first) for a message
  that the stream lets go of meanwhile. At a cut, the message under way may be
  sent twice, and so may the last ones sent, whose acks were on the way. The
  same holds for the last ones sent before the server of the bus is stopped,
  or killed before it wrote that they were acked.
- **What the bus had sent into a closed connection comes back at once.** After
  a cut, or a stop of the bus's server, the sink sees by the consumer's
  delivery numbers that some never came. It gives them back with what it just
  received, so they are sent first and in order, and the log says `gives back N
  messages that the bus sent into the connection that closed`. Flows and rules
  without state do the same. In a cluster (`VEJAS_CLUSTER=1`) a missing number
  may be another instance's, so what was given at that moment comes after the
  ack wait. It does too where another runtime reads beside this one without it:
  nothing is given back for five minutes after a start that finds messages
  under way or a request waiting, nor for an hour after the other reader
  showed. So does all of it when more than 64 messages are missing; the log
  says in both cases how many are `left to the ack wait`. What is missing when
  the first message that comes after the cut is one given again waits as well.
  Two runtimes without `VEJAS_CLUSTER` that start together with messages
  waiting know of each other from their second round of messages on: a cut
  before that can send some of them twice. A message that was
  under way, or among the last ones sent, before a cut, a stop or a kill of the
  bus's server may be sent twice, up to some tens of them after a stop.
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
| No connection, or a 401, 407, 408, 425, 429 or 503. | The system takes nothing now: on a 401 or 407, it refuses the sink's credential. | See to the system, or to the credential. The sink goes on by itself, in order, and loses nothing. `POST /hold/probe` spares it the wait for its next probe. |
| An error, and that the message after it failed too, or the 2 to 9 after it. | The system answers an error to each message it is sent: it is down, or all these messages are bad. | If the system is down, nothing on the sink. If it is well, release the first message, or see to them all at once (below). |
| An error, and that the message after it found the system down. | The system fell after it answered the first message: it went down by itself, or that message makes it fall each time. | See to the system. If it falls again at each try, release the first message. |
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
and ended as above. The standalone AMQP sink runs on the same loop, in
batches ([Brokers](../connectors/brokers.md)); the IBM MQ connector has a
loop of its own.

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
| `http-out` | no | request headers (the manifest's `HEADERS` win; a user and a password in the URL are sent as `Authorization`, each read without its percent escapes: `p%40ss` is `p@ss`; `Host`, `Content-Length`, `Expect` and the hop-by-hop headers never come from a message, nor one whose name reads as a credential unless `FORWARD_HEADERS` names it, and a header it leaves out is refused at load when a flow names it, else named on the hop and once on the log; a value that is not ASCII is a dead letter at once) | no | no |
| `exec-sink` | `VEJAS_KEY` | `VEJAS_HEADERS`, a JSON doc | `VEJAS_TIME`, ms | `VEJAS_EMIT_ID` |
| `mqtt-out`, `slack-out` | no | no | no | no |
| `sql-out` | `{@key}` in its SQL | no | `{@time}` in its SQL | `{@id}` in its SQL |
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

`http-out` posts each message as it is on the bus: the JSON of an emit, or the bytes
that a source published. With `BODY = "text"` the message is a JSON string and
the request holds its characters, in UTF-8; with `BODY = "base64"` it holds the
bytes of that string's base64. `HEADERS` then says the `Content-Type`, and the
unit does not start without it; with `BODY = "text"` a `charset` there that is
not UTF-8 is refused. A message that says no such body never leaves: it is a
dead letter at once, and those behind it go on
([texts that are not JSON](../guides/files-and-documents.md)).

## Certificates

### Whom the runtime trusts

Every TLS connection that the runtime opens to call a system trusts the public
certificate authorities that the binary carries and, beside them, those of the
machine's store: the HTTP drivers and services, the services of a database,
MQTT and Kafka over TLS, the
OTLP export and the Vault secret store. So a system whose certificate is signed
by your company's authority is called with no setting on a machine that trusts
it.

[`SSL_CERT_FILE` and `SSL_CERT_DIR`](../reference/env-vars.md) take the place of
the machine's store, not of the public authorities. In a container, mount your
authority's file and name it with `SSL_CERT_FILE`. The store is read once, at
its first use: after a change to it, restart the runtime.

The bus connection goes by the machine's store or by these two variables alone,
and the [standalone bridges](../connectors/brokers.md) have settings of their
own.

### A connector's own authority and certificate

`http-poll`, `oauth-poll`, `http-rpc`, `sql-rpc`, `sql-out`, `sql-poll`,
`http-out`, `mqtt-in`, `mqtt-out`, `kafka-in` and `kafka-out` take three settings:

| Setting | What it is |
|---|---|
| `CA` | A PEM file of the authority that signed the system's certificate. It alone then says who signs: neither the public authorities nor the machine's. |
| `CLIENT_CERT` | The certificate the runtime presents to a system that asks for one: a PEM file, or its text. |
| `CLIENT_KEY` | Its key: the PEM text, given with `secret()`. A path is refused. |

```
# connector: crm_out
driver "http-out"
URL = "https://crm.internal/events"
SUBJECT = "vx.crm.out"
CA = "/etc/vejas/company-ca.pem"
CLIENT_CERT = "/etc/vejas/crm-client.pem"
CLIENT_KEY = secret("crm/client-key")
```

A file that `CA` or `CLIENT_CERT` names is a file of the machine or the
container that runs the runtime. The three go with `https://`, with
`TLS = true` for MQTT, with `sql-rpc`, `sql-out` and `sql-poll` unless they say
`TLS = false`, and with `SECURITY = SSL` or `SASL_SSL` for Kafka: where nothing
would read them, the unit does not start, and a call of the service fails.
`oauth-poll` uses them
for `TOKEN_URL` and `BASE_URL` alike. With Kafka they are the brokers': the
`TOKEN_URL` of `OAUTHBEARER` goes by the first rule above. So does the
`HEALTH_URL` of `mqtt-out`, `kafka-out` and `sql-rpc`, whose settings are the
broker's or the database's, while `http-out` and `http-rpc` ask theirs with
these settings, as they call.

### Renewed files

The HTTP drivers and services read the files again within the hour, with no
restart, and within a minute once a certificate was refused, the system's or
theirs. MQTT reads them at each connection, and `sql-rpc`, `sql-out` and
`sql-poll` each time they open one. Kafka reads them when the unit starts: restart the runtime,
or change the manifest (a comment counts).

**A certificate with a new key**: write the file first, then the secret. Until
the secret changes, a connector that runs over HTTP goes on with the pair it has,
and so do the calls of a service. When it changes, in Vault or in the secrets
file, the connector [is started again](secrets.md) within 30 seconds, the
service reads it at its next call, and both read the file then. The other way
round they stop until the file is there. With the environment store, a new key
takes a restart of the runtime.

**Another authority**: put the new one in the file of `CA` beside the former,
then change the system's certificate, and take the former out after that.

### What an error says

An error of HTTP or MQTT begins with the host and port called, and so does one
of a database before it is connected (`Postgres at db.example:5432: …`). The
OTLP export
says the sentence alone on the log. Kafka's errors keep the words of its client.

| The error | What to do |
|---|---|
| `its certificate is signed by no authority this runtime knows: name it with CA in the connector, or for every connection with SSL_CERT_FILE; if that is done, the system does not send its intermediate certificate` | Give the authority's certificate with `CA`, or `SSL_CERT_FILE` for every connection. If you gave it, have the system send its intermediate certificates, or add them to that file. |
| `its certificate is for another name than the one called` | Call the system by a name its certificate has, or have it issued for this one. |
| `its certificate has ended` | Renew it at the system. |
| `its certificate is not valid yet` | Look at the clocks of the two machines, and at the certificate's first day. |
| `its certificate is an authority's own (CA:TRUE), which is refused as a server's: give the system one with CA:FALSE` | Give the system a certificate with `CA:FALSE`, as below. |
| `CA "…" cannot be read`, `holds no certificate` or `holds no PEM certificate` | Check the path and the file, on the machine that runs the runtime. |
| `received fatal alert: CertificateRequired`, or another alert about the certificate | The system asks for a client certificate, or does not take yours: check `CLIENT_CERT` and `CLIENT_KEY`. |

### A self-signed certificate

A system with no authority can sign its own certificate. Name that certificate
with `CA`, or with `SSL_CERT_FILE`. It has to say `CA:FALSE`, which
`openssl req -x509` does not say by itself:

```
openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:P-256 -noenc -days 825 \
  -subj /CN=crm.internal -addext subjectAltName=DNS:crm.internal \
  -addext basicConstraints=critical,CA:FALSE -keyout key.pem -out cert.pem
```

`subjectAltName` lists the names the system is called by (`DNS:`, or `IP:` for
an address).

## The settings of each driver

A manifest's settings are its names in capitals. Each driver reads the ones of
its table, and a name in capitals that the file itself reads (`TENANT = "acme"`
then `URL = f"https://{TENANT}.example.com"`, or a `{TENANT}` of a
`HEALTH_URL`) is the file's own. A unit whose manifest sets anything else,
writes a setting in small letters, or gives one a value of another kind or out
of its bounds, does not start: it reads `failed`, with the reason in
`last_error`. A needed setting that is null is absent.

```
INTERVAL_SEC is no setting of http-poll; did you mean INTERVAL_SECS?
INTERVAL_SECS is a whole number, 1 to 31536000, not -1
TLS is true or false, not a text
SUBJECT is needed: where it publishes the body
```

A whole number and `true` or `false` may be written as a text, as `secret()`
gives them. An error never quotes a text. A setting that is `null` is absent.

The same is checked on what a file writes out, before it runs: by
`vejas-runtime vjs-check`, for a proposal, a generated connector, a template, a
file that is written over the API and an edit of a literal.

A service's `RETRY_ON` takes the place of the list it replaces; a sink's adds to
its own.

`http-rpc` and `sql-rpc` are the drivers that a service declares (`services/`).
For `http-rpc`, the settings that its URL names are its own. `sql-rpc` is a
[PostgreSQL database](../guides/databases.md): it takes the settings of its
table and no other. The sink that writes
[messages into a database](../guides/messages-to-a-database.md) is `sql-out`,
and the source that makes [messages of the rows of a
table](../guides/rows-of-a-table.md) is `sql-poll`.

On its port, `http-in` answers `GET /healthz`, that it listens, and
`GET /readyz`, whether the instance takes a request, for a load balancer in
front of several
([behind a load balancer](../guides/clustering.md#behind-a-load-balancer)).
Neither asks for a signature.

### `http-in`

| Setting | Value | Unless set | What it does |
|---|---|---|---|
| `PORT` | a whole number, 1 to 65535 | `8787` | the port it listens on |
| `MAX_CONNECTIONS` | a whole number, 1 to 65535 | `512` | past it, a 503, or a closed connection when many ask at once |
| `ALLOW` | a list of texts |  | the subject suffixes a request may publish to, each with what is under it; unset, any; [] allows none |
| `API_HEADERS` | a list of texts |  | request headers that go on the bus beside accept, content-type, idempotency-key, user-agent, x-correlation-id and x-request-id, never one whose name reads as a credential |
| `SIGNATURE` | github, stripe, slack, shopify, standard-webhooks, svix, gitlab, hmac-sha256 or token |  | each request carries its sender's signature, or gets 401; unset, the port is unauthenticated |
| `SIGNING_SECRET` | a text |  | the secret the sender signs with, given with secret() |
| `SIGNATURE_HEADER` | a text |  | the header that holds it, for hmac-sha256 and token |
| `SIGNATURE_ENCODING` | hex or base64 |  | how hmac-sha256 writes it (hex when unset) |
| `SIGNATURE_PREFIX` | a text |  | what the header holds before it, for hmac-sha256 |
| `SIGNATURE_TOLERANCE_SECS` | a whole number, 0 to 31536000 |  | how far a signed timestamp may be from now (300 when unset) |

### `timer`

| Setting | Value | Unless set | What it does |
|---|---|---|---|
| `SUBJECT` | a text | needed | where it emits |
| `INTERVAL_SECS` | a whole number, 1 to 31536000 |  | the seconds between two ticks (60 when unset); not with CRON |
| `CRON` | a text |  | the turns at the times of a calendar, five fields: minute, hour, day, month, day of the week; not with INTERVAL_SECS |
| `TIMEZONE` | a text |  | the zone of CRON, as "Europe/Paris": needed with it |
| `MISSED` | a text |  | what is done with turns of CRON that were missed: "last" (when unset), "all" or "none" |
| `PAYLOAD` | any value |  | what a tick carries; an object gains a ts field when it has none, and a date field with CRON |

### `http-poll`

| Setting | Value | Unless set | What it does |
|---|---|---|---|
| `CA` | a text |  | a PEM file of the authority that signed the system's certificate; the public ones and the machine's when unset |
| `CLIENT_CERT` | a text |  | the client certificate of mutual TLS, a PEM file or its text |
| `CLIENT_KEY` | a text |  | its key, the PEM text given with secret() |
| `URL` | a text | needed | what it GETs |
| `SUBJECT` | a text | needed | where it publishes the body |
| `INTERVAL_SECS` | a whole number, 1 to 31536000 |  | the seconds between two turns (60 when unset); not with CRON |
| `CRON` | a text |  | the turns at the times of a calendar, five fields: minute, hour, day, month, day of the week; not with INTERVAL_SECS |
| `TIMEZONE` | a text |  | the zone of CRON, as "Europe/Paris": needed with it |
| `HEADERS` | a map of texts, numbers and booleans |  | the headers of the request |
| `ENVELOPE` | true or false | `false` | publish {endpoint, fetched_at, body} and not the body alone: the language has no clock |

### `oauth-poll`

| Setting | Value | Unless set | What it does |
|---|---|---|---|
| `CA` | a text |  | a PEM file of the authority that signed the system's certificate; the public ones and the machine's when unset |
| `CLIENT_CERT` | a text |  | the client certificate of mutual TLS, a PEM file or its text |
| `CLIENT_KEY` | a text |  | its key, the PEM text given with secret() |
| `TOKEN_URL` | a text | needed | where the token is asked |
| `CLIENT_ID` | a text | needed | who asks for it |
| `CLIENT_SECRET` | a text | needed | its secret, given with secret() |
| `SCOPE` | a text |  | the scope asked for; left out of the request when unset |
| `BASE_URL` | a text | needed | what the endpoints are under |
| `ENDPOINTS` | a list of texts |  | the paths it GETs; ENDPOINTS, EXPAND or both |
| `EXPAND` | any value |  | [{name, list, detail, key, as, list_field?}]: each item of the list answer's array (list_field, "value" when unset) is given the answer of its detail call, {key} filled in the detail path |
| `NEXT_LINK_FIELD` | a text | `@odata.nextLink` | the field that links to the next page, or the way to it through the answer, as in paging.next |
| `MAX_PAGES` | a whole number, 1 to 1000000 | `10` | the most pages of one endpoint in a turn |
| `SUBJECT` | a text | needed | where it publishes each page |
| `INTERVAL_SECS` | a whole number, 1 to 31536000 |  | the seconds between two turns (300 when unset); not with CRON |
| `CRON` | a text |  | the turns at the times of a calendar, five fields: minute, hour, day, month, day of the week; not with INTERVAL_SECS |
| `TIMEZONE` | a text |  | the zone of CRON, as "Europe/Paris": needed with it |

### `slack-out`

| Setting | Value | Unless set | What it does |
|---|---|---|---|
| `SUBJECT` | a text | `slack.out` | what it consumes |
| `WEBHOOK_URL` | a text |  | the Slack webhook, given with secret(); SLACK_WEBHOOK_URL when unset, and with neither a dry run |
| `HEADERS` | a map of texts, numbers and booleans |  | the headers of the request to HEALTH_URL |
| `TIMEOUT_MS` | a whole number, 1 to 86400000 | `30000` | how long a request waits for its answer |
| `RETRY_ON` | a list of statuses, 100 to 599 |  | statuses that say the system is down, beside 408, 425, 429 and 503 |
| `WHEN_DOWN` | hold or dead-letter | `hold` | what becomes of a message while the system is down |
| `ATTEMPTS` | a whole number, 1 to 1000000 | `3` | the tries in hand, the first one included, before the unit says that it holds |
| `DELAY_MS` | a whole number, 1 to 86400000 | `1000` | the wait between two tries in hand, and before the first probe |
| `PROBE_MAX_MS` | a whole number, 1 to 86400000 | `60000` | the longest wait between two probes (an hour at most is waited) |
| `HEALTH_URL` | a text |  | a URL asked before a try while the system is down: 2xx says that it is up |

### `http-out`

| Setting | Value | Unless set | What it does |
|---|---|---|---|
| `SUBJECT` | a text | needed | what it consumes |
| `URL` | a text | needed | where it POSTs each message |
| `HEADERS` | a map of texts, numbers and booleans |  | the headers of each request: credentials go here, with secret() |
| `FORWARD_HEADERS` | a text |  | the credential headers a message may set, comma-separated ("Authorization"); none when unset |
| `OPTIONS` | a text |  | "body" sends the body alone, without the headers a flow set |
| `TEST_BODY` | any value |  | a harmless payload, which makes the test probe possible |
| `BODY` | text or base64 |  | the body as it is, from a text or from the base64 of its bytes; HEADERS then says the Content-Type |
| `CA` | a text |  | a PEM file of the authority that signed the system's certificate; the public ones and the machine's when unset |
| `CLIENT_CERT` | a text |  | the client certificate of mutual TLS, a PEM file or its text |
| `CLIENT_KEY` | a text |  | its key, the PEM text given with secret() |
| `TIMEOUT_MS` | a whole number, 1 to 86400000 | `30000` | how long a request waits for its answer |
| `RETRY_ON` | a list of statuses, 100 to 599 |  | statuses that say the system is down, beside 408, 425, 429 and 503 |
| `WHEN_DOWN` | hold or dead-letter | `hold` | what becomes of a message while the system is down |
| `ATTEMPTS` | a whole number, 1 to 1000000 | `3` | the tries in hand, the first one included, before the unit says that it holds |
| `DELAY_MS` | a whole number, 1 to 86400000 | `1000` | the wait between two tries in hand, and before the first probe |
| `PROBE_MAX_MS` | a whole number, 1 to 86400000 | `60000` | the longest wait between two probes (an hour at most is waited) |
| `HEALTH_URL` | a text |  | a URL asked before a try while the system is down: 2xx says that it is up |

### `exec-source`

| Setting | Value | Unless set | What it does |
|---|---|---|---|
| `CMD` | a text | needed | the command, one JSON object a line on its standard output |
| `SUBJECT` | a text | needed | where each line is published |
| `INTERVAL_SECS` | a whole number, 1 to 31536000 |  | the seconds between two runs (10 when unset); not with CRON |
| `CRON` | a text |  | the turns at the times of a calendar, five fields: minute, hour, day, month, day of the week; not with INTERVAL_SECS |
| `TIMEZONE` | a text |  | the zone of CRON, as "Europe/Paris": needed with it |
| `TIMEOUT_SECS` | a whole number, 1 to 31536000 | `3600` | a run that has not ended by then is killed, its whole group |
| `ENV` | a map of texts, numbers and booleans |  | handed to CMD's environment, never to its arguments |

### `exec-sink`

| Setting | Value | Unless set | What it does |
|---|---|---|---|
| `CMD` | a text | needed | the command; a message's body is its standard input |
| `SUBJECT` | a text | needed | what it consumes |
| `ENV` | a map of texts, numbers and booleans |  | handed to CMD's environment, never to its arguments |
| `OPTIONS` | a text |  | what CMD reads beside the body, among key, headers, time and id ("key,headers"), in VEJAS_KEY, VEJAS_HEADERS, VEJAS_TIME and VEJAS_EMIT_ID; unset, the body alone |
| `TIMEOUT_MS` | a whole number, 1 to 86400000 |  | a run that has not ended by then is killed, its whole group (300000, 5 minutes, when unset) |
| `HEADERS` | a map of texts, numbers and booleans |  | the headers of the request to HEALTH_URL |
| `WHEN_DOWN` | hold or dead-letter | `hold` | what becomes of a message while the system is down |
| `ATTEMPTS` | a whole number, 1 to 1000000 | `3` | the tries in hand, the first one included, before the unit says that it holds |
| `DELAY_MS` | a whole number, 1 to 86400000 | `1000` | the wait between two tries in hand, and before the first probe |
| `PROBE_MAX_MS` | a whole number, 1 to 86400000 | `60000` | the longest wait between two probes (an hour at most is waited) |
| `HEALTH_URL` | a text |  | a URL asked before a try while the system is down: 2xx says that it is up |

### `exec-stream-source`

| Setting | Value | Unless set | What it does |
|---|---|---|---|
| `CMD` | a text | needed | the long-running command, one JSON object a line on its standard output |
| `SUBJECT` | a text | needed | where each line is published |
| `ENV` | a map of texts, numbers and booleans |  | handed to CMD's environment, never to its arguments |
| `RESTART_SECS` | a whole number, 1 to 31536000 | `2` | the wait before CMD is started again |
| `CONFIRM` | true or false | `false` | CMD is told of each line it prints, on its standard input, once the bus has it |
| `OFFSET_KV` | a text |  | the key its offset is kept under: CMD is then given $OFFSET at each start |
| `OFFSET_FIELD` | a text | `offset` | the field of a record that says its offset |
| `OFFSET_START` | a text | `end` | $OFFSET at the first start |
| `OFFSET_COMMIT_MS` | a whole number, 1 to 86400000 | `100` | the wait between two commits of the offset |

### `exec-rpc`

| Setting | Value | Unless set | What it does |
|---|---|---|---|
| `CMD` | a text | needed | the long-running command: one JSON request a line in, one reply a line out |
| `REQUEST_SUBJECT` | a text | needed | where the requests come by NATS request/reply, outside the runtime's subjects ("vxrpc.sap") |
| `ENV` | a map of texts, numbers and booleans |  | handed to CMD's environment, never to its arguments |
| `TIMEOUT_MS` | a whole number, 1 to 86400000 | `30000` | a program that has not answered by then is stopped and started again |
| `READY_MS` | a whole number, 0 to 86400000 | `5000` | how long its ready line (not JSON, or "ready": true) is awaited before requests are served |

### `mqtt-in`

| Setting | Value | Unless set | What it does |
|---|---|---|---|
| `BROKER` | a text | needed | host:port of the broker |
| `TOPIC` | a text | needed | the topic |
| `SUBJECT` | a text | needed | the subject on this side |
| `QOS` | a whole number, 0 to 1 | `1` | the quality of service |
| `CLIENT_ID` | a text |  | default `vejas-<unit>`, which a renamed file keeps; in a cluster a sink adds its instance's name |
| `USERNAME` | a text |  | the user |
| `PASSWORD` | a text |  | its password, given with secret() |
| `KEEPALIVE_SECS` | a whole number, 1 to 65535 | `30` | the keepalive of the session |
| `TLS` | true or false | `false` | speak TLS |
| `CA` | a text |  | a PEM file of the authority that signed the system's certificate; the public ones and the machine's when unset |
| `CLIENT_CERT` | a text |  | the client certificate of mutual TLS, a PEM file or its text |
| `CLIENT_KEY` | a text |  | its key, the PEM text given with secret() |

### `mqtt-out`

| Setting | Value | Unless set | What it does |
|---|---|---|---|
| `BROKER` | a text | needed | host:port of the broker |
| `TOPIC` | a text | needed | the topic |
| `SUBJECT` | a text | needed | the subject on this side |
| `QOS` | a whole number, 0 to 1 | `1` | the quality of service |
| `CLIENT_ID` | a text |  | default `vejas-<unit>`, which a renamed file keeps; in a cluster a sink adds its instance's name |
| `USERNAME` | a text |  | the user |
| `PASSWORD` | a text |  | its password, given with secret() |
| `KEEPALIVE_SECS` | a whole number, 1 to 65535 | `30` | the keepalive of the session |
| `TLS` | true or false | `false` | speak TLS |
| `CA` | a text |  | a PEM file of the authority that signed the system's certificate; the public ones and the machine's when unset |
| `CLIENT_CERT` | a text |  | the client certificate of mutual TLS, a PEM file or its text |
| `CLIENT_KEY` | a text |  | its key, the PEM text given with secret() |
| `HEADERS` | a map of texts, numbers and booleans |  | the headers of the request to HEALTH_URL |
| `TIMEOUT_MS` | a whole number, 1 to 86400000 |  | how long the request to HEALTH_URL waits (30000 when unset) |
| `WHEN_DOWN` | hold or dead-letter | `hold` | what becomes of a message while the system is down |
| `ATTEMPTS` | a whole number, 1 to 1000000 | `3` | the tries in hand, the first one included, before the unit says that it holds |
| `DELAY_MS` | a whole number, 1 to 86400000 | `1000` | the wait between two tries in hand, and before the first probe |
| `PROBE_MAX_MS` | a whole number, 1 to 86400000 | `60000` | the longest wait between two probes (an hour at most is waited) |
| `HEALTH_URL` | a text |  | a URL asked before a try while the system is down: 2xx says that it is up |

### `kafka-in`

| Setting | Value | Unless set | What it does |
|---|---|---|---|
| `TOPIC` | a text | needed | the topic it reads |
| `SUBJECT` | a text | needed | where it publishes each record |
| `START` | earliest or latest | `earliest` | where the unit's first start reads from |
| `TIME_FIELD` | a text |  | a top-level field of the records' JSON values that gives their time; the record's time when unset |
| `FETCH_MAX_BYTES` | a whole number, 1024 to 67108864 | `1048576` | the most bytes of batches one fetch takes |
| `BROKERS` | a text | needed | host:port of one broker or more, comma-separated |
| `SECURITY` | PLAINTEXT, SSL, SASL_PLAINTEXT or SASL_SSL | `PLAINTEXT` | how the brokers are spoken to |
| `SASL_MECHANISM` | a text |  | PLAIN, SCRAM-SHA-256, SCRAM-SHA-512 or OAUTHBEARER, with a SASL_… SECURITY |
| `USERNAME` | a text |  | the user, with PLAIN or SCRAM |
| `PASSWORD` | a text |  | its password, given with secret() |
| `TOKEN_URL` | a text |  | where OAUTHBEARER asks its token |
| `CLIENT_ID` | a text |  | who asks for it |
| `CLIENT_SECRET` | a text |  | its secret, given with secret() |
| `SCOPE` | a text |  | the scope asked for |
| `CA` | a text |  | a PEM file of the authority that signed the system's certificate; the public ones and the machine's when unset |
| `CLIENT_CERT` | a text |  | the client certificate of mutual TLS, a PEM file or its text |
| `CLIENT_KEY` | a text |  | its key, the PEM text given with secret() |

### `kafka-out`

| Setting | Value | Unless set | What it does |
|---|---|---|---|
| `TOPIC` | a text | needed | the topic it writes |
| `SUBJECT` | a text | needed | what it consumes |
| `COMPRESSION` | none, gzip, lz4, snappy or zstd | `lz4` | how the batches are compressed |
| `BATCH` | a whole number, 1 to 1000 | `500` | the most messages of a batch |
| `BROKERS` | a text | needed | host:port of one broker or more, comma-separated |
| `SECURITY` | PLAINTEXT, SSL, SASL_PLAINTEXT or SASL_SSL | `PLAINTEXT` | how the brokers are spoken to |
| `SASL_MECHANISM` | a text |  | PLAIN, SCRAM-SHA-256, SCRAM-SHA-512 or OAUTHBEARER, with a SASL_… SECURITY |
| `USERNAME` | a text |  | the user, with PLAIN or SCRAM |
| `PASSWORD` | a text |  | its password, given with secret() |
| `TOKEN_URL` | a text |  | where OAUTHBEARER asks its token |
| `CLIENT_ID` | a text |  | who asks for it |
| `CLIENT_SECRET` | a text |  | its secret, given with secret() |
| `SCOPE` | a text |  | the scope asked for |
| `CA` | a text |  | a PEM file of the authority that signed the system's certificate; the public ones and the machine's when unset |
| `CLIENT_CERT` | a text |  | the client certificate of mutual TLS, a PEM file or its text |
| `CLIENT_KEY` | a text |  | its key, the PEM text given with secret() |
| `HEADERS` | a map of texts, numbers and booleans |  | the headers of the request to HEALTH_URL |
| `TIMEOUT_MS` | a whole number, 1 to 86400000 |  | how long the request to HEALTH_URL waits (30000 when unset) |
| `WHEN_DOWN` | hold or dead-letter | `hold` | what becomes of a message while the system is down |
| `ATTEMPTS` | a whole number, 1 to 1000000 | `3` | the tries in hand, the first one included, before the unit says that it holds |
| `DELAY_MS` | a whole number, 1 to 86400000 | `1000` | the wait between two tries in hand, and before the first probe |
| `PROBE_MAX_MS` | a whole number, 1 to 86400000 | `60000` | the longest wait between two probes (an hour at most is waited) |
| `HEALTH_URL` | a text |  | a URL asked before a try while the system is down: 2xx says that it is up |

### `http-rpc`

| Setting | Value | Unless set | What it does |
|---|---|---|---|
| `METHOD` | a text | `GET` | the method of the request |
| `URL` | a text | needed | the URL, each {name} an argument of the call or a setting |
| `HEADERS` | a map of texts, numbers and booleans |  | the headers of the request: credentials go here, with secret() |
| `READS` | true or false | `false` | true: the call changes nothing at its system; METHOD is then GET or HEAD |
| `CACHE_SECS` | a whole number, 1 to 604800 |  | how long an answer is kept and given again without a call; it goes with READS = true |
| `TIMEOUT_MS` | a whole number, 1 to 86400000 | `10000` | how long a call waits for its answer |
| `ANSWERS` | a list of statuses, 100 to 599 |  | the statuses that are an answer; 200 to 299 when unset |
| `RETRY_ON` | a list of statuses, 100 to 599 |  | the statuses a later delivery may pass, in place of 401, 407, 429 and 500 and over |
| `BODY` | text or base64 |  | the body as it is, from a text or from the base64 of its bytes; HEADERS then says the Content-Type |
| `CA` | a text |  | a PEM file of the authority that signed the system's certificate; the public ones and the machine's when unset |
| `CLIENT_CERT` | a text |  | the client certificate of mutual TLS, a PEM file or its text |
| `CLIENT_KEY` | a text |  | its key, the PEM text given with secret() |
| `WHEN_DOWN` | hold or dead-letter | `hold` | what becomes of a message while the system is down |
| `ATTEMPTS` | a whole number, 1 to 1000000 | `3` | the tries in hand, the first one included, before the unit says that it holds |
| `DELAY_MS` | a whole number, 1 to 86400000 | `1000` | the wait between two tries in hand, and before the first probe |
| `PROBE_MAX_MS` | a whole number, 1 to 86400000 | `60000` | the longest wait between two probes (an hour at most is waited) |
| `HEALTH_URL` | a text |  | a URL asked before a try while the system is down: 2xx says that it is up |

### `sql-rpc`

| Setting | Value | Unless set | What it does |
|---|---|---|---|
| `URL` | a text | needed | the database: postgres://host:port/database |
| `USERNAME` | a text | needed | the role that logs in |
| `PASSWORD` | a text |  | its password, given with secret() |
| `TLS` | true or false | `true` | false: everything goes in clear, for a server on this machine or a private network |
| `SQL` | any value | needed | a statement, or a list of statements run in one transaction; {name} is a value of the call |
| `READS` | true or false | `false` | true: the transaction is read only, and a tool that only reads may call the service |
| `CACHE_SECS` | a whole number, 1 to 604800 |  | how long an answer is kept and given again without a call; it goes with READS = true |
| `ROWS_MAX` | a whole number, 1 to 100000 | `1000` | the most rows that a statement may give |
| `TIMEOUT_MS` | a whole number, 1 to 86400000 | `10000` | how long a call takes at most |
| `CONNECTIONS_MAX` | a whole number, 1 to 100 | `4` | the most connections open at once on an instance |
| `CA` | a text |  | a PEM file of the authority that signed the system's certificate; the public ones and the machine's when unset |
| `CLIENT_CERT` | a text |  | the client certificate of mutual TLS, a PEM file or its text |
| `CLIENT_KEY` | a text |  | its key, the PEM text given with secret() |
| `WHEN_DOWN` | hold or dead-letter | `hold` | what becomes of a message while the system is down |
| `ATTEMPTS` | a whole number, 1 to 1000000 | `3` | the tries in hand, the first one included, before the unit says that it holds |
| `DELAY_MS` | a whole number, 1 to 86400000 | `1000` | the wait between two tries in hand, and before the first probe |
| `PROBE_MAX_MS` | a whole number, 1 to 86400000 | `60000` | the longest wait between two probes (an hour at most is waited) |
| `HEALTH_URL` | a text |  | a URL asked before a try while the system is down: 2xx says that it is up |

### `sql-out`

| Setting | Value | Unless set | What it does |
|---|---|---|---|
| `SUBJECT` | a text | needed | what it consumes |
| `URL` | a text | needed | the database: postgres://host:port/database |
| `USERNAME` | a text | needed | the role that logs in |
| `PASSWORD` | a text |  | its password, given with secret() |
| `TLS` | true or false | `true` | false: everything goes in clear, for a server on this machine or a private network |
| `SQL` | any value | needed | a statement, or a list of statements that are all done or none; {name} is a value of the message, and {@body} the message itself |
| `ONCE` | a text |  | a table that keeps the name of each message that is written, in the same transaction: one that comes again is not written again |
| `OPTIONS` | body |  | body: what a flow sets on a message and the SQL does not name is left out, knowingly |
| `TIMEOUT_MS` | a whole number, 1 to 86400000 | `10000` | how long a transaction takes at most |
| `CA` | a text |  | a PEM file of the authority that signed the system's certificate; the public ones and the machine's when unset |
| `CLIENT_CERT` | a text |  | the client certificate of mutual TLS, a PEM file or its text |
| `CLIENT_KEY` | a text |  | its key, the PEM text given with secret() |
| `WHEN_DOWN` | hold or dead-letter | `hold` | what becomes of a message while the system is down |
| `ATTEMPTS` | a whole number, 1 to 1000000 | `3` | the tries in hand, the first one included, before the unit says that it holds |
| `DELAY_MS` | a whole number, 1 to 86400000 | `1000` | the wait between two tries in hand, and before the first probe |
| `PROBE_MAX_MS` | a whole number, 1 to 86400000 | `60000` | the longest wait between two probes (an hour at most is waited) |

### `sql-poll`

| Setting | Value | Unless set | What it does |
|---|---|---|---|
| `URL` | a text | needed | the database: postgres://host:port/database |
| `USERNAME` | a text | needed | the role that logs in |
| `PASSWORD` | a text |  | its password, given with secret() |
| `TLS` | true or false | `true` | false: everything goes in clear, for a server on this machine or a private network |
| `SQL` | a text | needed | the statement that takes rows and gives them: delete ... returning, or update ... returning of those that a mark says are to be sent |
| `SUBJECT` | a text | needed | where each row is published |
| `INTERVAL_SECS` | a whole number, 1 to 31536000 |  | the seconds between two turns; a turn takes until nothing is left (60 when unset); not with CRON |
| `CRON` | a text |  | the turns at the times of a calendar, five fields: minute, hour, day, month, day of the week; not with INTERVAL_SECS |
| `TIMEZONE` | a text |  | the zone of CRON, as "Europe/Paris": needed with it |
| `KEY_FIELD` | a text |  | a column that gives the key of the messages |
| `TIME_FIELD` | a text |  | a column that gives their time |
| `ROWS_MAX` | a whole number, 1 to 10000 | `1000` | the most rows that one take may give |
| `TIMEOUT_MS` | a whole number, 1 to 86400000 | `10000` | how long a take lasts at most, with its publishing |
| `CA` | a text |  | a PEM file of the authority that signed the system's certificate; the public ones and the machine's when unset |
| `CLIENT_CERT` | a text |  | the client certificate of mutual TLS, a PEM file or its text |
| `CLIENT_KEY` | a text |  | its key, the PEM text given with secret() |

### `file-poll`

| Setting | Value | Unless set | What it does |
|---|---|---|---|
| `URL` | a text | needed | the folder: file:///data/in, or sftp://host/in on a server |
| `SUBJECT` | a text | needed | where it publishes each file |
| `BODY` | text, json or base64 | needed | what `body` holds of the file: its text, its JSON document, or the base64 of its bytes |
| `CHARSET` | a text |  | the encoding of the file with BODY = "text", as decode() and encode() name it; utf-8 when unset |
| `PATTERN` | a text | `*` | the names it takes, with `*` and `?`; a name that begins with a dot only by a pattern that does |
| `INTERVAL_SECS` | a whole number, 1 to 31536000 |  | the seconds between two turns (60 when unset); not with CRON |
| `CRON` | a text |  | the turns at the times of a calendar, five fields: minute, hour, day, month, day of the week; not with INTERVAL_SECS |
| `TIMEZONE` | a text |  | the zone of CRON, as "Europe/Paris": needed with it |
| `SETTLE_SECS` | a whole number, 0 to 31536000 |  | a file is taken once its size and its time have not changed for that long (10 when unset); 0: files come whole; not with READY |
| `READY` | a text |  | the name of the file that says one is whole, as "{name}.done": no wait then, and it is removed with its file |
| `AFTER` | a text | needed | what becomes of a file once published: "done", or the name of another folder inside this one, it is moved there; "delete" |
| `FAILED` | a text | `failed` | the folder inside this one for a file that cannot be published |
| `SPLIT` | a whole number, 1 to 1000000 |  | the most records in one message: a file is published in parts, in order; only with BODY = "text" |
| `HEADER` | true or false |  | needed with SPLIT: true where the first record names the columns, and stands at the head of each part |
| `QUOTES` | true or false |  | with SPLIT: false where no field is between quotes, and each line is a record (true when unset) |
| `SEPARATOR` | a text |  | with SPLIT: what stands between two fields, asked to know where a quote opens one ("," when unset) |
| `USERNAME` | a text |  | with sftp://, the user that logs in |
| `PASSWORD` | a text |  | with sftp://, their password, given with secret(); or else KEY |
| `KEY` | a text |  | with sftp://, their private key, its text given with secret(); or else PASSWORD |
| `KEY_PASSWORD` | a text |  | the passphrase of KEY when it has one, given with secret() |
| `HOST_KEY` | a text |  | with sftp://, the server's public key, as "ssh-ed25519 AAAA…"; several with commas between them. The connector test without it says which keys the server shows |
| `TIMEOUT_MS` | a whole number, 1 to 86400000 |  | with sftp://, how long the server may take to answer (30000 when unset) |

### `file-out`

| Setting | Value | Unless set | What it does |
|---|---|---|---|
| `URL` | a text | needed | the folder: file:///data/in, or sftp://host/in on a server |
| `SUBJECT` | a text | needed | what it consumes |
| `BODY` | text, json or base64 | needed | what `body` holds of the file: its text, its JSON document, or the base64 of its bytes |
| `CHARSET` | a text |  | the encoding of the file with BODY = "text", as decode() and encode() name it; utf-8 when unset |
| `EXISTS` | replace or refuse | `replace` | what becomes of a file of the same name; "refuse": one with another content is a dead letter, with the same one the message is done |
| `USERNAME` | a text |  | with sftp://, the user that logs in |
| `PASSWORD` | a text |  | with sftp://, their password, given with secret(); or else KEY |
| `KEY` | a text |  | with sftp://, their private key, its text given with secret(); or else PASSWORD |
| `KEY_PASSWORD` | a text |  | the passphrase of KEY when it has one, given with secret() |
| `HOST_KEY` | a text |  | with sftp://, the server's public key, as "ssh-ed25519 AAAA…"; several with commas between them. The connector test without it says which keys the server shows |
| `TIMEOUT_MS` | a whole number, 1 to 86400000 |  | with sftp://, how long the server may take to answer (30000 when unset) |
| `WHEN_DOWN` | hold or dead-letter | `hold` | what becomes of a message while the system is down |
| `ATTEMPTS` | a whole number, 1 to 1000000 | `3` | the tries in hand, the first one included, before the unit says that it holds |
| `DELAY_MS` | a whole number, 1 to 86400000 | `1000` | the wait between two tries in hand, and before the first probe |
| `PROBE_MAX_MS` | a whole number, 1 to 86400000 | `60000` | the longest wait between two probes (an hour at most is waited) |
