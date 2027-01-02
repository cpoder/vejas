# The subject convention (this is the whole connector interface)

Everything on the bus lives under one subject root: `vx.` (configurable via
`VEJAS_SUBJECT_ROOT`). One JetStream stream named `VEJAS` (`VEJAS_STREAM`)
binds `vx.>`.

What a unit reads and what it sends is under `<root>.`, and nowhere else. A
subject that is published on begins with the root and holds one token or more
after it: none empty, none `*` or `>`, no white space nor control character,
1,024 bytes at most. A subject that is read may hold `*` for a token and `>`
for the last one. A flow's `source` and `emit`, a detect's `.from()` and
`.to()`, a connector's `SUBJECT` and the path under http-in's `/ingest/` all
follow this rule.

`vejas-runtime vjs-check` and `vpl-check` take the root from
`VEJAS_SUBJECT_ROOT`. Where the deployment has another root than `vx`, set it
for the check too.

Bundled connectors are **native Rust drivers** run from a declarative manifest
(`connectors/<name>.vjs`: `driver "..."` + literal config, editable in the panel,
hot-addable). No Python, and no subprocess outside the exec drivers, whose job
is to run one. Drivers today:

- **http-in** (source:webhook) — `POST /ingest/<suffix>` → `vx.<suffix>`. Config: PORT, MAX_CONNECTIONS.
- **timer** (source:interval) — emits PAYLOAD on SUBJECT every INTERVAL_SECS, or at the times of CRON in TIMEZONE
  (an object payload gains a `ts` field, ISO 8601 UTC, the time the tick was
  due, when absent, and with CRON a `date`, that day in TIMEZONE, `2027-01-04`;
  MISSED says what is done with ticks that were missed, ADR-0060). It keeps its [schedule](book/src/concepts/connectors.md#the-schedule-of-a-poll-and-of-a-timer)
  over a restart. A tick has the id `timer:<place>:<due, in milliseconds>`,
  which the stream drops a copy by; the place is the name of the file that the
  timer was made for ([ADR-0047](adr/0047-where-a-unit-starts.md)), its unit's
  unless the file was renamed.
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
- **sql-poll** (source:poll) — takes rows out of a PostgreSQL table with the
  statement of SQL, publishes each one on SUBJECT, then commits (ADR-0059).
  INTERVAL_SECS, KEY_FIELD, TIME_FIELD, ROWS_MAX. The id of a row is
  `sql:<place>:<32 hex>`; a row whose take was undone comes again under it
  while it is as it was.
- **sql-out** (sink) — consumes SUBJECT → writes each message in a PostgreSQL
  database by the statements of SQL, in one transaction (ADR-0058). `ONCE`
  names a table that keeps the name of each message that is written.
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
letters (`<stream>_DLQ`, ADR-0015), `vxaudit.>` for the promote audit trail
(`<stream>_AUDIT`, ADR-0018) and `vxtrace.<trace id>` for the trace record
(`<stream>_TRACES`, ADR-0034), one subject per trace.

## Durable consumers

The runtime's flows, sinks, `kafka-out` and detect units without state read
the bus stream through durable consumers that the instances of a deployment
share. An instance never changes what one of them reads, so two versions of a
unit, as a rolling deploy runs them, each read their own subjects. (The sinks
of the AMQP and IBM MQ bridges, processes of their own, give their durable the
subject of the day.)

- A unit's own durable is its name with `_` for `:` and `.` (and for `-`, a
  connector's): `flow_orders`, `detect_shop_pairs`, `connector_crm_out`. It
  is made when the unit has no durable on the bus, one for all the subjects
  the unit reads then.
- **A unit that is new on the bus starts with what comes next** (ADR-0047):
  the messages stored after its file was loaded, at the start of the process
  or by the reload that brought it, by the bus's clock. All the units of one
  load share that moment. A bridge: from the start of its program. The log
  says once how many older messages are there, `GET /topology` gives the
  count as `older_left`, and `POST /units/start` gives them. A sink that
  cannot start yet (a secret that is missing, a setting that is refused) has
  its place all the same, unless its `SUBJECT` is computed.
- **A renamed source or rule with state goes on** where the old one stopped,
  also with what it keeps outside the bus stream: a rule with state goes on
  with what it held. It has a place, the name of the file it was
  made for, which never changes: its Kafka offsets and shares, its schedule,
  its lease and its MQTT client id are under it, and so are a rule's
  snapshots, the ids of its alerts and its consumers, which say it
  (`vejas_place`). The key `places` of `<stream>_OFFSETS` records which text
  ran under which name at which place (ADR-0047). A new rule under a former
  name of another is new. A rule without state has a place too, for the ids
  of its alerts and dead letters and for where it starts: it reads that key
  and makes neither it nor its bucket, and its place is its name where there
  is none or the bus refuses the read.
- **A renamed file goes on** where the old one stopped. A durable of a flow, a
  sink or a detect unit without state says in its metadata (`vejas_text`) a
  digest of the file without its comment lines and blank lines, then the unit's
  name. A former unit, one that no file gives, is known by those of its
  consumers that carry the new unit's text: when they read the new unit's
  subjects, it looks at them for 3 s at most, has them say that it goes on from
  them (`vejas_now`: how many deliveries they had made, and the unit that goes
  on), makes its own where they stand, and deletes all that the former unit has
  when nobody read it meanwhile. When another instance may still do, its
  consumers stay: both read what comes until that instance runs the new files.
  Once nobody asks for messages under that name, the next instance that loads
  the unit deletes those of the unit's text, and one of an older text says
  again how many deliveries it had made; the log gives the `nats consumer rm`
  that does it at once. A unit that finds a consumer of its own left in this
  way, on whatever subject, goes on where the furthest of the two names
  stopped, whatever the text and the subjects were then. A part of its subjects
  that neither name read is read from its load on. The new unit starts after
  the last message with none in hand before it, so what the former unit had
  acked after a message still in hand comes again. A file that takes back a
  name it had goes on the same way. A detect unit with state goes on by its
  place and its snapshots, as said above.
- **Two files that give both names are two units**, also when one of them goes
  or is renamed later: each goes on at its own consumer, and the word that ties
  the two (`vejas_now`) is taken from all their consumers as either is loaded.
  Where nobody read under one of the names since it was left, what is there is
  the other unit's past, and the unit that finds it is new.
- **A renamed unit answers to its former names.** Its consumers say them in
  their metadata (`vejas_was`, a JSON object: each name and until when the unit
  had it, in seconds since 1970, null while an instance may still run it). A
  dead letter's replay that names one of them is its own, and a letter of one
  of them that is replayed goes to it. When several units had a name in turn,
  each has what was stored in its time: a new unit under a former name, what is
  stored since its consumers were made first (`vejas_since` on one that was
  made again, in the same seconds). A detect unit with state says both on the
  consumers of its place, and takes a name from the unit that a consumer
  there names.
- A subject that none of the unit's durables reads gets one of its own,
  `<kind>-<name>-<12 hex>`: the kind and name of the durable above, then the
  low 48 bits of the FNV-1a of the subject (`flow_orders` reading `vx.a`:
  `flow-orders-b3011a2e0b62`). It starts after where the unit stands (a unit that has nothing
  left stands where the stream was when its file was loaded, and a
  rule with state that takes up a subject stands no earlier). That is
  asked for each part of the subject that a durable of the unit reads, a
  wildcard included: a part is read as far as the furthest of the durables
  that read all of it, which is the stream's end for one that has nothing left
  and was asked for messages or made 30 seconds ago or more, else its last ack
  (or where it was made, if it acked nothing). The new durable starts
  after the part that is read the least, or after the furthest of all the
  unit's durables when none reads any of the subject. Its metadata names the
  unit (`vejas_unit`, nats-server 2.10.25 or newer).
- A durable whose subject the unit does not read any more keeps its place,
  and a unit that reads that subject again goes on from there. The log says
  so at a start of a version that reads a durable of a subject, when no pull
  waits on the one that is kept and nothing was delivered nor acked there for
  a minute. After going back to the first version, which reads the unit's own
  durable alone, `nats consumer ls <stream>` shows what is left of the other.
  `nats consumer rm <stream> <name>` forgets it, once no instance runs the
  version that reads it. A detect unit with state deletes the durables of the
  version without, and the places kept with them.
- The unit's own durable of several subjects is read by a version that wants
  them all, unless another durable of the unit read one of them further, and no
  pull waits on the own one and nothing was delivered nor acked there for a
  minute. Then each of its subjects has a durable of its own, the one that is
  there or a new one that starts by the rule above, and the own one is kept.
- A durable that is removed by hand is made again by the rules above: when
  another durable of the unit is read to the end, at the stream's end, so what
  came on its subject in between is read by nobody; when the unit has no other,
  from the moment the unit was loaded.
- **To have a flow, a sink or a detect unit without state read its subjects
  again**, ask `POST /units/start` with `{"unit": "flow:orders", "from":
  "first"}`, or `{"seq": 900}` or `{"time": "2026-12-01T00:00:00Z"}` for
  `from`. Its durables are deleted and its own is made from there, with all
  their subjects. What runs finds its consumer gone and binds the new one. A
  sink that holds still sends what it has in hand, and may send it again. A
  bridge's sink is named `connector:<durable>`.

A NATS user with a publish allow-list needs, for these units (`<stream>` is
`VEJAS` by default): `$JS.API.CONSUMER.INFO.<stream>.*`,
`$JS.API.CONSUMER.DURABLE.CREATE.<stream>.*`,
`$JS.API.CONSUMER.MSG.NEXT.<stream>.*`, `$JS.ACK.<stream>.*.>`,
`$JS.API.STREAM.INFO.<stream>` and `$JS.API.CONSUMER.NAMES.<stream>`. A unit
that is new on the bus needs `$JS.API.CONSUMER.CREATE.<stream>`, without which
it does not start and says so. With a limit on the stream, a user with a subscribe
allow-list needs `$JS.ACK.<stream>.>`, to say what the stream let go of before a
unit was given it; once refused, it is asked for again after ten minutes. A rename and `POST /units/start` need
`$JS.API.CONSUMER.LIST.<stream>` and `$JS.API.CONSUMER.DELETE.<stream>.*`.
To go on after a version of it that had state, a unit without state asks
`$JS.API.CONSUMER.LIST.<stream>` and
`$JS.API.STREAM.INFO.OBJ_<stream>_DETECT_STATE`: without them it starts as one
that is new on the bus, and says so.
Without `$JS.API.CONSUMER.NAMES.<stream>` a unit reads as if it had no durable of
a subject beside its own, and says so once. A rule of permissions cannot name the durables of
one unit alone: their names differ in one token.

A rule with state needs more, for its snapshots and the record of its place:
[the page on rules](book/src/concepts/detects.md#several-runtimes) has the list.

## Sending outside the root

A listener that lives on other subjects reads them from the bus stream. A unit
publishes under the root, `vx.ext.` here, and the server takes it from there.

With a stream of your own that sources the bus stream and renames the
subjects. Put this in `ext.json`:

```json
{"name": "EXT", "storage": "file", "retention": "limits", "num_replicas": 1,
 "sources": [{"name": "VEJAS",
              "subject_transforms": [{"src": "vx.ext.>", "dest": "partner.>"}]}]}
```

```sh
nats stream add EXT --config ext.json
```

What a unit emits on `vx.ext.orders` is then in `EXT` on `partner.orders`.

For a listener that reads no stream, republish from the bus stream:

```sh
nats stream edit VEJAS --republish-source='vx.ext.>' --republish-destination='ext.>' -f
```

A subscriber of `ext.>` then receives what is emitted on `vx.ext.>`. A stream
has one republish rule.

## Reading from outside the root

A publisher that writes on other subjects, `partner.` here, stays as it is: the
bus stream takes those subjects and renames them as they come in, with its own
subject transform (nats-server 2.10):

```sh
nats stream edit VEJAS --subjects='vx.>' --subjects='partner.>' \
  --transform-source='partner.>' --transform-destination='vx.partner.>' -f
```

A message published on `partner.orders` is stored on `vx.partner.orders`, which
a flow reads with `source "vx.partner.orders"`. What is published under `vx.`
is stored as before. `--subjects` gives the whole list, so name every subject
the stream already holds. A stream has one transform. The runtime keeps the
settings of a stream it finds, this one and the republish rule, when it starts
again.

## Two deployments on one bus

A deployment is its stream (`VEJAS_STREAM`) and its subject root
(`VEJAS_SUBJECT_ROOT`): give each one its own of both. They name everything it
keeps: the buckets `<stream>_LEASES`, `<stream>_OFFSETS`,
`<stream>_DETECT_STATE`, `<stream>_VERSIONS`, `<stream>_PROPOSALS`,
`<stream>_RUNS` and `<stream>_SEEN_…`, and the streams `<stream>_DLQ` on `<root>dlq.>`,
`<stream>_AUDIT` on `<root>audit.>` and `<stream>_TRACES` on `<root>trace.>`.
A NATS user with a list of permissions needs, for the runs of a flow's message,
`$KV.<stream>_RUNS.>` and `$JS.API.*` on `KV_<stream>_RUNS`: without them
deliveries are counted. In a cluster it needs `$JS.API.INFO` too: without it,
`/readyz` does not see that a machine is cut from the others.
A `VEJAS_` stream of records that already holds a deployment's subjects stays
the one it uses.

A stream whose deployment changed its root gains the subjects of the new one and
keeps those of the former one. To remove them, list every subject the stream has
to keep: `nats stream edit <stream> --subjects <subject>,<subject>` (for the
dead letters of the default stream under the root `a`,
`nats stream edit VEJAS_DLQ --subjects 'adlq.>'`).

## Events the platform publishes

Ordinary subjects under the same root, so a flow or a sink reacts to them like to
anything else. They carry metadata the runtime wrote itself.

- `vx.dlq.events`: a message reached the DLQ (ADR-0015 Amendment A). `{transition,
  ts, unit, subject, attempts, version, count}`, at most one per unit per
  `VEJAS_DLQ_EVENT_SECS`, with `count` for the letters it stands for. Never the
  payload or the error text. Two more are the queue's own: `{transition:
  "filling", ts, letters, limit}` and `{transition: "dropped", ts, count,
  letters, limit}`. Two are the stream's: `{transition: "stream_filling", ts,
  bytes, limit}` and `{transition: "stream_full", ts, bytes, limit}`, for a
  stream that refuses what comes past its limit in bytes or in messages: at
  80 % of the nearer one, and at 90 %, from where sources wait. When that is the
  limit in messages, both also have `messages` and `max_msgs`, and `limit` is
  null without a limit in bytes.
  The looks at what waits add `{transition: "starved", ts, unit, consumer,
  server, since}`: in a cluster, the bus gives a consumer nothing though the
  stream holds a message for it, stored at `since`, and another leader than
  `server` is asked for. Said at once and every five minutes while it lasts,
  with one message id, which makes the copies of several instances one.
  A folder of the machine that does not answer adds `{transition: "silent", ts,
  unit, since, folder}`: an operation of the unit on `folder`, its path as the
  unit's file writes it, began at `since` and has not returned. Said once, and
  nothing when it returns.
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
