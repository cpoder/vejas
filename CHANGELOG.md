# Changelog

All notable changes to Vejas are recorded here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/); versions follow
[Semantic Versioning](https://semver.org/spec/v2.0.0.html). While the major
is `0`, minor versions may carry breaking changes — they are called out here.

## [Unreleased]

**From 0.8.0, read [Upgrade from 0.8](docs/book/src/guides/upgrading.md)
before the first start**: what is refused, what is read otherwise, and the
way back.

### Added
- **Bounds on a request's head and body, an idle connection and one
  client address** for the panel and API server. A request's headers
  arrive within `VEJAS_HTTP_HEAD_TIMEOUT_SECS` (10) of their first byte, or
  the answer is 408. A body that pauses `VEJAS_HTTP_BODY_PAUSE_SECS` (10)
  is 408. A connection waits `VEJAS_HTTP_IDLE_TIMEOUT_SECS` (15) at most for
  a request, once accepted and after each answer, then closes with no
  answer. One client address holds `VEJAS_HTTP_MAX_CONNECTIONS_PER_ADDRESS`
  connections at most, by default half of `VEJAS_HTTP_MAX_CONNECTIONS`, and
  a quarter of the requests in flight (`VEJAS_HTTP_MAX_INFLIGHT`), one at
  least; past it a request is 429. A request on one of the runtime's
  credentials is not counted in that share. An IPv6 address counts for its
  /64. 0 turns both shares off: behind a reverse proxy, where every request
  comes from the proxy's address, set 0 and let the proxy bound its
  clients. A head holds 64 KiB at most in all, or the answer is 431.
- **The connections fit the limit on open files.** At start the runtime
  holds no more connections than its descriptors allow, two a connection,
  once a quarter of them (256 at least) is kept for the rest of its work,
  and says so when that is fewer than `VEJAS_HTTP_MAX_CONNECTIONS`.
- **`vejas_http_requests_failed_total`** counts the requests of the panel
  and API server whose handling stopped on an error of the runtime's own.
  The HTTP server's own warnings and errors are in the log, as
  `[vejas] http server: ...`.
- **`kafka-out` writes a subject to a Kafka topic** (ADR-0044, point 5).
  The sink takes its subject's messages in batches through the durable
  consumer its instances share, and produces them with `acks=all`, one
  request at a time per partition. A message is acked once the broker has
  answered for its record. A key goes to the partition the Java client's
  default partitioner gives it, pinned by vectors that client computed; a
  message with no key goes to one partition per batch, in turn. Headers
  keep a name set twice as two headers, in order, and the record carries
  `Vejas-Emit-Id` and the trace. A message with no time takes the time of
  the produce, and its hop says so. A refusal that may clear holds the
  batch, kept in progress on the bus; a record refused for good is a dead
  letter with the broker's reason. The topic is never created. Settings
  are kafka-in's, with `COMPRESSION` (lz4) and `BATCH` (500). Metrics
  `vejas_kafka_records_out_total`, `vejas_kafka_bytes_out_total` and
  `vejas_kafka_produce_errors_total`, a probe that writes nothing, and the
  topic in `/topology`. The sdk's `Ctx::consume_batches` is the batch loop
  it stands on. `e2e/kafka.sh` phase 10 runs it against a real broker.
- **The kcat route to a Kafka cluster that requires Kerberos** (ADR-0044,
  point 8). `docs/examples/kafka-kerberos` reads one partition a manifest
  with kcat through `exec-stream-source`. Its `kcat-source.sh` starts kcat,
  and refuses a command that pins no partition with `-p` on a topic of
  several partitions, which it counts with `kcat -L`: the driver keeps one
  offset for a command, and one offset for several partitions would skip
  or repeat records in silence. The refusal is in the log at each start.
  The book's new page, Exec bridges, describes the route. `e2e/kafka.sh`
  runs the route against the broker, and the CI job installs the
  distribution's kcat.
- **`kafka-in` has a probe and a place in the topology** (ADR-0044, point 6).
  Its test connects, logs in, reads the topic's metadata, and says for each
  partition where its commit stands: within the log and how far behind,
  below the log start with the records lost to retention, past the high
  watermark, or not committed yet. A refused login, a missing topic and a
  broker that does not answer fail with their own message, after one try.
  It writes nothing. `/topology` shows a `kafka-in` unit's topic, the
  instance that holds each partition's lease, and the lag of the partitions
  held there. A probe now runs under its unit's name and with the bus's
  URL, so that a driver's probe reads what its unit keeps on the bus. The
  connector crate gains `Share::holders` and `JetStream::open_key_value`,
  which makes no bucket.
- **The proposal queue has bounds** (ADR-0045 point 8).
  `VEJAS_PROPOSALS_PENDING_MAX` proposals wait at once (20 by default);
  the queue's bucket keeps a record `VEJAS_PROPOSALS_MAX_AGE_SECS` after its
  last change (7 days by default), and holds at most
  `VEJAS_PROPOSALS_MAX_BYTES` (128 MiB by default). Past the cap, or when
  the bucket would keep too little room for the decisions on the proposals
  that wait, a submission is refused with the reason, and a decision never
  is. An instance admits one submission at a time, so the cap holds on one
  instance whatever it answers at once; the instances of a cluster admit
  one each at the same moment, so with `N` of them up to `N - 1` more may
  wait, and the room kept covers their decisions up to
  `VEJAS_PROPOSALS_PENDING_MAX + 1` instances. A pending proposal expires,
  with an audit record, once it waited half the bucket's age, before the
  bucket drops it: the audit keeps the proof, which answers ADR-0024's open
  question 3. The runtime refuses to start on a value out of range, or a
  `max_bytes` too small for the decisions the cap admits.
  `e2e/proposal-queue.sh` checks the queue across two instances, and
  `e2e/approval-faults.sh` an approval killed at each step, refused or
  answered late by the bus, through a proxy (`e2e/nats-proxy.py`).
- **An approval makes live the change that was read, and no other.** While a
  unit's file that changed on the disk waits for a reload, approving a
  proposal that writes a file is refused (409, the units named), and the
  proposal stays pending: `POST /reload`, then read the change again. An
  approval that writes a version looks at its own unit. `GET /topology` lists
  those units in `not_reloaded`. If you deploy files (a `git pull`, a mounted
  volume), reload before approving. A file that changes while its approval is
  made is not written, and the proposal fails. An approval that was applied
  says `not_running` or `starting` when the flow does not run.
- **Breaking: a write takes no other file with it.** While a file that
  changed on the disk waits for a reload, a value made live or rolled back, a
  file saved, a provisioning and a generation answer 409 with the units that
  wait, and write nothing. `/surface` gives each entry the `hash` of its
  text, and `/surface/set` takes it as `baseline`: a file that changed since
  is left as it is. A write of a file of a package whose switch
  (`package.vjs`) is not the one loaded is refused too. A value, a rollback or
  a read of a file that is not there answers 404 with its name. What to change:
  a program that writes files on the disk sends `POST /reload` before it changes
  something over the API or MCP.
- **A unit runs the text it was loaded with until a reload.** Flows,
  connectors and rules keep the text that the start of the runtime, or the
  last reload that took their file, read, whatever starts them again: a secret
  set, a version written, a restart. A service, and what a flow answers over
  `api` or `tool`, are read at each call. An instance that has not reloaded a
  version's file yet does not evict that version from the others. A flow or a
  connector the agent writes while another file comes to wait is written and
  not run, and the answer says `not_running`. What to change: to correct a
  unit that does not start, correct its file on the disk, then `POST /reload`.
- **A value written right after a deploy can be rolled back.** On one
  instance, a version that waits for the flow's file is evicted, and audited,
  before the value is written.
- **A renamed flow runs its own values.** The version of its former file is
  evicted, after ten minutes in a cluster: the log, the audit record and
  `/evictions` say that its file is gone. An instance that never had a file
  leaves its version to the others.
- **A proposal masks what the code gives a credential's name** (`apiToken =
  "…"`, `TOKEN = "…" + ""`, an f-string), in its change as a constant is, and
  no proposal changes it. `GET /proposals` and `vejas_proposals` give
  `payload.candidate` with the values the change masks read as `<masked>`;
  the queue keeps it whole. A client that read the candidate back to submit it
  again keeps its own copy.
- **Breaking: an edit of a literal changes the value that was chosen, and
  nothing else** (`/surface/set`, `/surface/replay`, `/surface/rollback`,
  their MCP tools and `set_literal` proposals). No `key` is the whole
  constant. A `key` is the row of that name, whatever the name, `-` and the
  empty one included; else the rule `<row>/map/<field>` of a row's mapping;
  else `-` and the empty key are the whole constant, and any other key is a
  new row. A key with `/map/` that names no rule is refused, and so is a `key` that
  is neither a text nor null. The text of the
  value alone is rewritten: comments and commas stay. An edit to the value
  that is there already writes nothing and answers
  `{"ok": true, "unchanged": true}`. The audit and the answers of an edit and
  of a rollback name a whole constant with `"key": null`: a script that filters
  on `"-"` takes null too.
- **Breaking: a request that changes a value holds the fields that the route
  reads, and no other** (`/surface/set`, `/surface/replay`,
  `/surface/rollback`, their MCP tools and `set_literal` proposals). `file` and
  `name` are wanted, `value` too except by a rollback, and null, written, is a
  value. A field that is wanted and absent, or that the route does not know, is
  refused by name (422, or the tool's error). What to change: send `file`,
  `name`, `key`, `value`, and `n` to a replay; remove any other field.
- **The rules view names each statement of a branch that acts**: `invoke
  refund`, `remember`, and an emit with what its options set, as in
  `→ vx.big.out (key, headers)`, or `(options)` when the code computes them.
- **An emit carries a key, headers and a time** (ADR-0042):
  `emit "vx.out", body, {key: id, headers: {eventType: "x"}, time: at}`. The
  time is milliseconds or an RFC 3339 text with its offset. A literal options
  doc that breaks a rule (another field, a reserved name such as `Nats-…`,
  `Vejas-…` or `traceparent`, more than 64 headers, more than 16 KiB) is
  refused at load; computed options that break one fail the run. They travel
  as NATS headers (`Vejas-Key`, `Vejas-Time`, each header under its name),
  and the payload does not change. A bus flow reads those of its message in
  `envelope` (`{subject, key, headers, time, id}`); nothing is forwarded on
  its own. Dead letters keep them and their replay sends them back; time
  travel, the canary and a literal's replay run a flow on the envelope its
  message came with, masked as its event is; a shown run lists each emit's
  options.
- **Each emit of a bus flow has an id** (ADR-0043),
  `<stream>:<sequence>:<position>:<flow>:<hash>`, sent as `Nats-Msg-Id`. The
  hash is FNV-1a over the emit's subject, payload and options, so a stream
  drops a true copy within its duplicate window: a redelivery, a restart or
  another instance that took the message stores nothing twice, and a run
  that takes another branch the second time stores what it emits. Each copy
  dropped counts in `vejas_emit_duplicates_total{flow}` and shows as
  `duplicate: true` on its emit in the trace record, sampled or not. `VEJAS_EMIT_IDS=off`
  turns ids off. A dead letter's replay of a message keeps the id.
- **Connectors map them where their protocol has a place.** `http-out`
  sends the headers as request headers: the manifest's win, a URL's user
  and password count as its `Authorization`, framing headers never come
  from a message, nor credential headers unless `FORWARD_HEADERS` names
  them, and a value that is not ASCII is a dead letter at once. A header
  it leaves out is refused at load when a flow names it, else named on the
  hop and once on the log. `exec-sink`
  gives the child `VEJAS_KEY`, `VEJAS_HEADERS`, `VEJAS_TIME` and
  `VEJAS_EMIT_ID` for the parts its manifest names in `OPTIONS` (none
  without it), and the Kafka recipe passes the key and the headers to
  `kcat`. `http-in` puts the request headers an `api` flow would get on the
  bus for flows to read; a sink sends them on only when a flow sets them,
  so a relay sends what it sent before, and they give way when the body
  needs the room (413 when the body alone does not fit). The AMQP bridge
  maps application headers, `timestamp` and `message_id` both ways, and the
  key as routing key with `VEJAS_AMQP_KEY_ROUTES=1`, which needs
  `VEJAS_AMQP_EXCHANGE`. The sink publishes every message as mandatory: one
  no queue takes goes again, then is a dead letter with the broker's reason,
  and the log counts the broker's nacks. Its source puts no id on the bus
  unless `VEJAS_AMQP_DEDUPE_MESSAGE_ID=1` asks for
  `amqp:<unit>:<queue>:<message_id>`, and the headers it lets in are sent on
  only when a flow sets them. A message that fits the bus only without them
  goes without them, said once. One the bus can never store is a dead letter
  without its body and goes back to the broker without requeue, for its
  queue's dead-letter exchange; a refusal that may clear sends it back after
  a pause. A value past AMQP's 255 bytes never closes the connection (a long
  `message_id` goes as its SHA-256, a long key is a dead letter at once),
  both ends reconnect after a loss, and the sink writes and replays its own
  dead letters.
- **Never dropped in silence.** A flow whose emit, or one of a service it
  invokes, sets a part that a sink of its project does not send does not
  start, unless the sink's manifest says `OPTIONS = "body"`; `vjs-check`
  says the same, and an `api` flow refused so answers 503. A sink that gets
  a part it cannot send names it on its hop (`vejas.not_sent`, `not sent: …`
  in `/events`) and once on the log. The IBM MQ bridge puts the body alone
  for now, and says so.
- **`vejas-runtime check [<dir>]` reads a whole workspace**, `VEJAS_ROOT` or
  else the current folder, with no bus and no secret: each flow, service,
  connector manifest, `package.vjs`, detect and JSON file as the runtime
  would load it, those of a disabled package too, and what shows only when
  they are read together (an `invoke` of a service that is not there or not
  exported, two units on one durable consumer, a route written twice). One
  line a problem, `<file>:<line>: <reason>`, then the count; it ends with 1
  when a file is refused and 2 for a folder that cannot be read. Before an
  upgrade, run it with the new image on the workspace.
- **The trace record shows them**: `emit_options` lists each emit's id, key,
  headers and time, `envelope` what the message carried, masked as the
  payload is and, by its name, as a request's header is (`Authorization`,
  `Cookie`, `X-Session-Id` show `<masked>`); a public record keeps none of
  it. Dead letters show what they carried masked the same way, and a public
  page none of its headers and not its key. `e2e/emit-options.sh` checks them end to end
  through NATS, and that a restart that runs the same messages again stores
  no duplicate.
- **Detect units run `timer()` sources**, on the runtime's wall clock. The
  unit waits for its next message or the next deadline, whichever comes
  first, and publishes what a timer emits as it publishes any emit (same
  subjects, a trace of its own, the same dead letters). A timer can feed a
  pattern, and a unit of timers alone needs no `.from()`. A timer late by
  more than a period fires once, and the periods it skipped are a loss,
  `timer_periods_skipped`, on `/metrics`, in `/topology` and said on
  `<root>.flow.events` within the once-a-minute limit. The schedule is in
  the unit's snapshot, so a restart resumes it rather than starting over.
  `vpl-check` and `vejas_vpl_check` accept a `timer()` as the unit runs it.
  Timers fire after the batch the unit has read, and wait while the unit
  replays the backlog it found at start, so an event acked after the last
  snapshot replays before the beats that came due while it was down. Beats
  still follow the wall clock: a consumer that lags sees them ahead of its
  data. A wall clock that steps back stalls the timers by the size of the
  step; the unit says it once per start, on the log and as a `clock_back`
  event on `<root>.flow.events`. Timer emits are also counted apart, as
  `vejas_detect_timer_emits_total`. A unit that drops its last `.from()`
  deletes its old consumer. `e2e/detect/run.sh` D11 checks the beats, a
  timer in a pattern, and the restart; D12 the replay before the catch-up
  beat.
- **What a detect unit's engine loses is counted.**
  `vejas_detect_losses_total{unit, kind}` on `/metrics` and `losses` under
  each detect in `/topology`: sequences never opened at the cap
  (`runs_dropped`), sequences evicted (`runs_evicted`), and events a
  `.where()` could not judge (`filters_without_value`). They never go back
  across a restart or a reload. A loss of runs is also said, the first then
  at most one a minute, as a log line and a `losses` event on
  `<root>.flow.events`. `e2e/detect-losses.sh` checks it.
- **`VEJAS_DETECT_MAX_RUNS`**: how many sequences a detect pattern keeps
  open at once (10 000 by default, per partition).
- **`and` and `or` between the steps of a detect pattern** (engine
  0d1c7b0). `A and B` waits for both events in either order within the
  pattern's `within`, `A or B` for either; `and` binds tighter than `or`,
  which binds tighter than `->`. See the detects page for the two traps
  (`A -> B or C` is `A -> (B or C)`; a `where` takes a following `and`
  unless its step ends with its alias). `e2e/detect/run.sh` D10 checks
  them on the bus.
- **Detect units run `join()`**, `left_join()`, `right_join()` and
  `full_join()`: events of several types paired by key within a window, with
  `lag:` for a source that runs behind. What a join holds is in the unit's
  snapshot.

### Changed — detects, from the Varpulis engine (varpulis #343, #345)

The Varpulis engine moves from 534fc96 to c7d2344. With this move alone, a
detect that loaded still loads (from 0.8.0, see
[Upgrade from 0.8](docs/book/src/guides/upgrading.md)). Some judge their
events otherwise, as below. The detects of the demo, of the book and of the
e2e suites give the results they gave.

- **A sequence no longer takes a step stamped before its run's latest
  event.** In `Login as l -> Payment where user == l.user as p`, a
  `Payment` stamped before its run's `Login` does not follow it, whatever
  the order they arrive in; it was taken, and passed the `.within()`. Two
  events at the same time are in order, by arrival. Such an event can still
  start a run, and a run whose latest event is not later than it can still
  take it. The operands of an `and` come in either order, both at or after
  the step before the `and`, and a `NOT` is not cancelled by an event
  stamped before the step it follows. A snapshot taken by the earlier
  engine restores, and its runs go by the times of the events they hold.
- **A time outside the years 1677 to 2262 is read as unreadable**, in every
  accepted form: `ts` or `timestamp` in epoch milliseconds, `@timestamp`,
  `timestamp`, `UtcTime` or `TimeCreated` in RFC 3339. The field gives no
  time, as a field in no accepted form does, and the next one is read. An
  event left with none takes its message's record time
  (`times_unreadable_replaced`), or else goes at the latest time the unit
  has read, marked `@time_unreadable` (`times_unreadable`), and moves no
  clock. Such a time was read as given before. A `Vejas-Time` outside
  these years already counted as none.
- **A deadline past the range never expires.** A `.within()` or an absence
  whose deadline would fall after 2262 waits at the last instant of the
  range, which no event's time passes, and a snapshot keeps it there.
- **A `timer()` whose next fire would fall after 2262 does not fire**, and
  the unit does not wait on it.
- **A new loss kind, `sequence_steps_out_of_order`**: the events a
  sequence's runs did not take because they were stamped before the run's
  latest event, when a run could have taken them in a step. It is on
  `/metrics`, in `/topology`, on the log and in the `losses` event, as the
  other kinds are, and it is said, not only counted. A detect that merges
  a source with no time field and a stamped source that lags sees it grow:
  the detects page says how to stamp every source.

### Changed
- **A secret that changes is used within 30 seconds** (ADR-0008, amendment of
  2026-12-24). The runtime keeps the value of each reference in use in one
  table, and reads the store again every 30 s, Vault with one request for
  each path. A flow reads the new value at its next run; a connector whose
  settings name the reference is restarted, as after a set from the panel. A
  secrets file that changes is read at once. A store that gives no answer (no
  connection, 401, 403, 429, 5xx, a sealed Vault, a file that is not JSON)
  changes nothing: the value read last stands, and `GET /secrets` says
  `unreadable` with why. `status` there is `ok`, `missing` or `unreadable`,
  with `error` for the last two.
- **Breaking: a system that refuses the credential is waited for** (ADR-0040).
  A sink that gets a 403 tries the message again, then the message
  behind it: when that one passes, the first is a dead letter; when it is
  refused too, the sink holds and probes. A flow holds on a 401 or 407 from a
  service it invokes, as on a 503, and an `api` flow answers 503 to it; a 403
  stays final for a flow. On any of the three the secret store is read at once,
  at most once every 5 s, so a key changed there is used without waiting for
  the 30 s. To keep every message moving, give the unit
  `WHEN_DOWN = "dead-letter"`, or give a service a `RETRY_ON` of its own,
  which lists what may change in place of the defaults.
- **Breaking: a sink holds on a 401 or a 407.** They refuse the sink's own
  credential: the sink holds as for a 503, and sends the first message alone at
  each probe. No `RETRY_ON` is needed for it. A sink whose manifest has
  `FORWARD_HEADERS` reads a 401 or a 407 as a 403, as a message may bring its
  own credential. To have refused messages made dead letters while the others
  go on, give the sink `WHEN_DOWN = "dead-letter"`.
- **Breaking: a Vault reference holds no `..`, `#`, `?`, `%` nor control
  character.** Such a reference is refused, with its name. Rename the path or
  the key in Vault and in the `secret()` that reads it.
- **Breaking: an empty secret is missing**, in the environment, the file and
  Vault. Set a value, or remove the `secret()` that reads it.
- **Breaking: a file that is written gives a credential by `secret()`.**
  `/file/set`, `/surface/set`, `/provision`, the version of a cluster and their
  MCP tools refuse a text written out under a name that ends as a credential's
  does (`…password`, `…secret`, `…api_key`, `…_token`): in a constant or an
  assignment, under a key of a document, as a named argument of an `invoke`. A
  plain word (`guest`, `oauth2`) is taken with a warning. What a file held
  already does not refuse a save of it. A file read from the disk runs as
  before, and `check` and the log warn. What to change: store the value
  (`POST /secrets/set`) and write `secret("path/key")`, in templates too
  ([secrets](docs/book/src/concepts/secrets.md#at-the-doors-that-write)).
- **Breaking: two references that read one environment variable are both an
  error** (`client-a/key` and `client_a/key` read
  `VEJAS_SECRET_CLIENT_A_KEY`). Write them the same way, or name them so that
  they differ by a letter or a digit.
- A number or a boolean in Vault or in the secrets file is read as its text.
  A set into a secrets file mounted alone reserves its room first, so a full
  file system leaves the file as it was. A set through a link writes the file
  the link points to.
- **Breaking: the statuses 65, 75 and 77 of a command are read** (ADR-0011).
  A command of `exec-sink` that exits 65 makes a dead letter of its message at
  once, 75 holds the sink without asking the message behind it, and 77 holds
  it and runs the command again after 10 minutes. A command of
  `exec-stream-source` or `exec-rpc` that ends with 77 is started again after
  10 minutes, or at a reload. A command that exits with one of these for
  reasons of its own has to exit with another status. In the connector crate,
  `Failed` has one more variant, `Failed::Part`.
- **Breaking: the SAP connector confirms to SAP what the bus has, and says
  what SAP refused** (ADR-0014). The manifest of `vejas-sap-rfc idoc-server`
  needs `CONFIRM = true`: a call is answered to SAP once the bus has it, and
  without the setting the program does not register. A sink's `CMD` is now
  `vejas-sap-rfc sink`, with `OPTIONS = "id"`: it ends with 65, 75, 77 or 1
  when SAP did not take the message, and sends one IDoc for a message that is
  tried again. A BAPI is saved with `"commit": true` in its call (`commit` in
  `sap_call`); `BAPI_TRANSACTION_COMMIT` and `_ROLLBACK` as calls of their own
  are refused. In answers and events, numbers are JSON numbers, a table is
  always `{"rows","total","returned"}`, and a field that cannot be read is an
  error: change what compares such a value with a text. `null` sets nothing,
  and a boolean is `X` or empty.
- **What an exec command can say, and what it is told.** A sink's command that
  took a part of its message exits 65 with `{"rest": …}` on its standard
  output, which the dead letter holds in place of the message. It is given
  `VEJAS_MESSAGE`, its message's stream and sequence. With `CONFIRM = true`,
  the command of `exec-stream-source` is told on its standard input what the
  bus has. A request carries `Vejas-Expires`, and `exec-rpc` does not run one
  whose caller stopped waiting; a caller whose time passed reads that the
  request may still be done.
- **Breaking: a row exported by the Salesforce connector has typed values**:
  `row.IsActive == "true"` becomes `row.IsActive`. A boolean is true or false, a
  number a number, an empty cell null, as the object's describe says.
- **The Salesforce connector gives back the rows that the org refuses, and asks
  again what failed.** A batch that is partly refused is a dead letter of the
  refused rows alone, each with its reason, and a replay sends only those.
  Requests that fail on the network, or with 408, 429 or 5xx, are made again,
  and a job is aborted after `SF_JOB_TIMEOUT_SECS`. It ends with 65, 75 or 77
  where those fit. In an `update` or an `upsert` a null now sets the field to
  null. **Breaking**: `SF_OPERATION` is required, a setting that cannot be read
  is refused, and so is a body that is not rows. The recipes now export by
  `exec-source`. See the book, "Salesforce".
- **Breaking: `exec-sink` ends a command after `TIMEOUT_MS`**, 5 minutes by
  default. Past it, the command's whole process group is killed and the
  message is answered an error. Give a command that takes longer a higher
  `TIMEOUT_MS`. A command may write its output while it reads its input. Its
  outputs are read to their end, and 64 KiB of each are kept: the start of
  what it answers, the end of its errors.
- **Changed: a command of `exec-sink` has its whole message from its
  start.** Its standard input is a file that holds the body, written whole
  before the command starts, with no name. A command that runs on after a
  `kill -9` of the runtime reads all of it. A program of `exec-rpc` takes a
  last line with no line break as no request.
- **Changed: an exec source loses no record.** `exec-source` and
  `exec-stream-source` publish each line as their command prints it. A record
  the bus does not take is tried again, the command waiting meanwhile, and one
  it takes at no later try is a dead letter. A line that is not UTF-8, not
  JSON or too long is skipped, and is a failure of the unit with its start,
  masked. A command that closed its output and runs on is stopped after 5 s.
  One that ended while something it started holds its output is stopped once
  no line came for 1 s: a command that leaves a program behind to print the
  records has to `wait` for it, or `exec` it. An offset that is a text is
  committed and given back as it is, its spaces included: such a command is
  given the last record's own offset and must start after it. An offset that
  cannot be read is an error of the unit, which is started again. Each record
  needs an offset of its own: two in a row with one are named on the log. A
  stop of the runtime waits for a record that the bus has not taken, and an
  offset that is not stored is said.
- **Breaking: `exec-source` ends a command after `TIMEOUT_SECS`**, 1 hour by
  default, its whole process group. Give a command that takes longer a higher
  value.
- **Changed: `exec-source` keeps its schedule on the bus**, as a poll does: a
  restart waits for the unit's turn. Edit its manifest, a comment is enough,
  to have it run at once.
- **Breaking: the first line of an `exec-rpc` program is its ready line only
  if it is not JSON or has `"ready": true`.** A program that says
  `{"status": "connected"}` when it is ready has to say
  `{"status": "connected", "ready": true}`, or a line that is not JSON.
- **Breaking: the start and the answers of an `exec-rpc` program have a time.**
  Requests are served once the ready line came, or after `READY_MS` (5000),
  and a program that has not answered after `TIMEOUT_MS` (30000) is stopped
  and started again.
- **Changed: each caller of `exec-rpc` gets the answer to its own request.** A
  request is read as JSON and written on one line; one that is not JSON is
  answered `{"error": …}` and not given to the program. When a program is
  late, or ends, its caller is answered an error, and so are the callers that
  wait when the connector stops. The ready line is optional. An answer larger
  than the bus takes is answered an error. A line that no request is waiting
  for is dropped; the first one of each start is named on the log. The
  connector's test has the same bounds.
- **Breaking: the command of an exec driver no longer inherits `NATS_URL`,
  `SLACK_WEBHOOK_URL`, `OTEL_EXPORTER_OTLP_HEADERS`,
  `OTEL_EXPORTER_OTLP_TRACES_HEADERS`, `VEJAS_AMQP_URL` or
  `VEJAS_MQ_PASSWORD`**, nor does the agent CLI. A command of an exec driver
  that needs one is given it in `ENV`, which `exec-source` now takes too.
- **A stopped command leaves no dead process** where the runtime is the first
  one of its container, and `docker-compose.yml` runs it with an init.
- **Breaking: `docker-compose.yml` keeps the bus in a volume**, `bus`, which
  `docker compose down` leaves. A bus that runs with the file of 0.8.0 is moved
  into it by hand, before the new file is taken: [the
  commands](docs/book/src/guides/upgrading.md#the-bus-of-docker-composeyml). What
  the bus keeps through a restart, a container made again, a power cut or a lost
  disk is on [its page](docs/book/src/concepts/bus.md#what-the-bus-keeps).
- **Changed: what a command wrote on its standard error is masked** in the
  errors of `exec-sink` and `exec-source`, which quote its end. A dead letter
  keeps the first 4 KB of its error, whatever unit parked it.
- **Breaking, the connector crate: `offsets::offset_get` and
  `offsets::offset_put` give a `Result`.**
- **Breaking: a sink does not start with a setting that cannot be.**
  `ATTEMPTS`, `DELAY_MS`, `PROBE_MAX_MS` and `TIMEOUT_MS` are whole numbers,
  1 or more; `HEALTH_URL`, once filled, is an http or https URL; an
  `exec-sink`'s `CMD` and `ENV` hold no NUL byte.
  The unit's state names the setting: correct it in the manifest. A number
  written as a text, `"9"`, is read as that number, by every connector and
  service, and `RETRY_ON` and `ANSWERS` take texts too.
- A sink's dead letter and hops name the subject the message came on, also
  when the sink's `SUBJECT` has a wildcard. A replay publishes on it.
- A sink's dead letter has an id made of its message: a message that comes
  again while the queue holds its letter, within the queue's duplicate window,
  is acked with no second letter. A letter of a flow, a rule or a sink whose
  copy was replayed or discarded within that window is written again.
- **Breaking: a manifest with a setting that nothing reads does not start.**
  Each driver has one table of its settings, with what each may be, its bounds
  and its default (the connectors page, `/drivers`, `vejas_drivers`). A name in
  capitals that the table lacks and that the file does not read itself, a
  setting written in small letters (`timeout_ms = 1`), a value of another kind,
  a value out of its bounds and a needed setting that is absent or null stop
  the unit, which reads `failed` with the reason:
  `INTERVAL_SEC is no setting of http-poll; did you mean INTERVAL_SECS?`,
  `INTERVAL_SECS is a whole number, 1 to 31536000, not -1`,
  `TLS is true or false, not a text`, `SUBJECT is needed: …`. `vjs-check`, a
  proposal, a generated connector, a template, a file written over the API and
  an edit of a literal say the same before anything runs (an edit of a file
  that did not pass is refused for the value it writes alone). The way out is
  in the error: rename or remove the setting, or give it a value of its kind.
  Also: a `0` for a time or a count that needs one at least is refused;
  `ALLOW = []` allows no subject; `"true"` and `"false"` as texts are read as
  the switches they write (`TLS`, `ENVELOPE`).
- **Breaking: a number of the environment has bounds, and the start refuses
  one out of them.** A value that is no number, or out of the bounds that
  [the environment variables](docs/book/src/reference/env-vars.md#numbers-and-their-bounds)
  give, ends the runtime, or the MQ or AMQP bridge, with the variable's name.
  No value, or an empty one, is the value unless set. A variable that begins
  with `VEJAS_` and is within two letters of a name the runtime reads is named
  on the log. What to change: give each variable a number within its bounds.
  Among them: a time in seconds is at most a year (31536000), and the age limit
  of the stream or of the trace record at most a hundred years;
  `VEJAS_ACK_WAIT_SECS` is from 0.1 to 86400, so leave it unset for the
  server's 30 s; a `VEJAS_HTTP_*` value past its most is no longer cut down to
  it.
- **Breaking, the connector crate: `Driver` gives its `settings()`**, and
  `Config` holds them as `settings::read` gives them: `whole(key)` and
  `need(key)` in place of `u64_or`, `str_or`, `headers` and `env_vars`
  (`fields(key)`).
- **Breaking: a replay or a purge of dead letters names its letters.** The
  routes `/dlq/replay` and `/dlq/purge` and the tools `vejas_dlq_replay` and
  `vejas_dlq_purge` take exactly one of `{"seq": 5}`, `{"unit":
  "flow:orders"}` or `{"all": true}`. A script or an agent that sent nothing,
  to act on every letter, sends `{"all": true}`.
- **Breaking: a request body that cannot be read is a 400**, on every route
  that reads one: not JSON, cut, too long or too slow. An empty body is no
  body. Time travel and the canary need `candidate`, a golden case `flow`
  and `seq`.
- **Breaking: a request whose body ends before its `Content-Length` is a 400**
  (`the body ended before its Content-Length`), and its flow does not run.
  What to change: a client sends the length of what it sends.
- **Breaking: the runtime takes its HTTP address when it is free.** An
  address that another process holds at the start, or that is not there yet,
  is tried again every second. A `VEJAS_HTTP_ADDR` that does not parse, or
  that the runtime may not take, stops the start with status 1: give it a
  host and a port that the runtime's user may listen on.
- **The API reads a request as HTTP writes it.** `Connection: Upgrade` changes
  nothing, so a client that asks for HTTP/2 on a clear connection, as Java's
  `HttpClient` does, is answered in HTTP/1.1. A header value past ASCII is read
  as Latin-1; a raw byte past ASCII in the request line, or a line of the head
  that begins with a space or a tab, is a 400. The scheme of `Authorization` is
  read whatever its case. `GET /mcp` and `DELETE /mcp` answer 405 with
  `Allow: POST`. A query parameter has all its percent escapes read, so a file
  whose name holds an accent or a space opens in the panel; one that is no
  escape, or gives no UTF-8 text, is a 400.
- **Breaking: the panel, API and `/mcp` server answers to its own names, and
  takes a browser's writes from its own pages.** A runtime that listens on the
  loopback alone answers to loopback names and to the names of the new
  `VEJAS_HOSTS`; one that listens beyond it answers to any name until
  `VEJAS_HOSTS` is set; another `Host` is a 403, and `GET /healthz` answers by
  any name. A write from a page of another site is a 403; a client that is no
  browser writes as before, and an `api` flow asked for by a public name is
  called as before. What to change: behind a proxy, pass `Host` on (nginx:
  `proxy_set_header Host $host;`) and add the name it serves to `VEJAS_HOSTS`;
  for the panel alone a proxy may send a loopback name instead. A script that
  sends a `Host` of its own sends one of these names.
- **Breaking: a `VEJAS_TOKEN` that is set and holds nothing refuses the
  start.** What to change: give it a value, or leave it out.
- **The agent program has five minutes to answer** `/flows/new`,
  `/connectors/new` and their tools. Past them it is stopped with everything it
  started, and the answer says so.
- **Breaking: an `api` flow answers once.** `respond` does not end a run, and
  a second `respond` in one run fails it: nothing it emitted leaves. One in a
  `try` that failed is undone with the `try`. At load, a `respond` that a run
  may reach after another is a warning, and one that follows another with
  nothing in between is refused; `vjs-check`, the log, `vejas_write_flow`,
  `vejas_propose` and `/file/set` give the warnings. What to change: put what
  follows a guard under an `else`.
- **Breaking: a `respond` status is a whole number from 200 to 599.** Anything
  else fails the run, and a literal that is none does not load. What to
  change: give a status for a value that may be null, as
  `respond e.status ?? 503, {...}` does.
- **Breaking: a run that reaches no `respond` is answered `202 {"ok": true}`**,
  without the run's emits, and `openapi.json` says 202 for a flow that has no
  `respond`. What to change: a caller that reads `emits` in the answer is
  given them by a `respond`.
- **Breaking: the `api` routes are those of the files that run.** A file of a
  package switched off, a file whose name starts with `_` and a unit that is
  not loaded serve no route and no tool.
- **Breaking: a package whose `package.vjs` is not read as meant does not
  run.** `ENABLED` is `true` or `false`; any other value, a manifest that does
  not parse or one that cannot be read refuses the package, and its units say
  why. What to change: write `ENABLED = true` or `ENABLED = false`.
- **Breaking: `EXPORTS` is a list of texts, and a name close to a manifest's
  two is refused.** Another kind of value, or `enabled`, `ENABELD` or `EXPORT`
  in a `package.vjs`, refuses the package, and a call of one of its services
  fails with the manifest's name. What to change: write `EXPORTS = ["a", "b"]`,
  and spell the two names as they are.
- **Breaking: no package is called `default`.** `packages/default/` is refused,
  with the reason in the log, in `check` and for each of its units in
  `/topology`; `/provision` refuses the slug, and no door writes under it.
  Two files that give one unit name (a `:` in a file's name does it) are not
  loaded, and both are named. What to change: rename the folder or the file.
- **Breaking: a template is read inside its own folder.** A link in
  `templates/<name>/` that leads out of it is refused by its name, as one that
  leads to nothing is, and a folder is gone into once. What to change: copy
  into the template what such a link leads to.
- **Breaking: a param that a template puts in a `CMD` is one word.** A shell
  reads a `CMD`: in its texts, and in those of the constants it names, a param takes letters, digits and `_./:=@%+,-`, and does
  not begin with `-`. Any other value refuses the whole `/provision`, before
  anything is written. Elsewhere in a file the characters are as they were. What
  to change: give such a param another value, or give it in `ENV` and write
  `"$NAME"` in the `CMD`.
- **Breaking: one route, one flow.** Of two routes that match a path, a
  literal segment wins over a parameter, from the left. Of two files with one
  verb and one shape, the first in the order of the files keeps the route and
  the other is refused, with the reason in `/topology` and in the log. What to
  change: give the second file a route of its own.
- **A dead letter keeps the message as it came.** A payload that is not UTF-8
  text is held whole in `payload_base64` and replayed byte for byte;
  `GET /dlq`, `vejas_dlq` and the panel show its length in `bytes`. A letter
  keeps when the stream stored the message (`first_seen`), its `tracestate`
  and each value of a header given several times. A letter that an earlier
  version wrote of such a payload holds U+FFFD in place of its bytes, and is
  replayed with it.
- **A replay is the same event, once.** A flow reads the same `envelope.id`
  as at the first delivery. The stream keeps one of two replays of a letter
  sent within its duplicate window, and a letter that was sent again but
  could not be removed is listed in `errors`. The audit's record of a replay
  says under which versions its letters died (`died_under`).
- A replay or a purge by unit reads that unit's letters, one at a time.
- **The queue's letters are counted whole.** `GET /dlq` and `vejas_dlq` answer
  `letters`, how many the queue holds, beside the 200 newest at most that they
  list. A replay or a purge of a unit's letters, or of all, takes `up_to`, the
  last sequence to touch. The review page says the true count, names it on its
  buttons and before it acts on letters it does not show, and leaves those that
  came after its list.
- **A replay in two records.** A replay of several letters, and a purge that
  takes them one by one, write `"state": "begun"` in the audit before the first
  letter and `"state": "done"` at the end. A runtime told to stop ends the
  replay there and answers how many letters are left (`left`).
- A canary passes over the replay of another unit's dead letter, as its flow
  does. `GET /graph`, `GET /surface` and their tools say in their pages that
  they show the files of every package, whether or not they run.
- **Update `nats-server`.** The repository's `docker-compose.yml` takes the 2.14
  line, which reads the data that 2.10 wrote: `docker compose pull nats`, then
  `docker compose up -d`. The runtime runs on 2.10.25 and newer. An older one can
  pass over dead letters that it holds. One before 2.11.11, and 2.12.0, can
  forget how far a unit has read when it is killed as it writes it: the unit then
  reads the stream from its first message. The runtime says either in its log as
  it starts, and `/topology` gives the server's version in `bus.server`. With
  2.11.11 and later, a unit asks for its next messages as soon as the server
  says that it has no more to give, as it does with the older ones.
- A large batch of publishes waits for the stream's answers group by group.
- **Two versions of a unit each read their own subjects, and lose none**, as
  in a rolling deploy: a flow whose `source` changes, a sink whose `SUBJECT`
  does, a detect unit without state whose `.from()`s do. An instance never
  changes what a durable reads. It reads its subjects through the unit's
  durables that read them already, and makes one more for a subject that
  none reads, `<kind>-<name>-<12 hex>` (`flow-orders-b3011a2e0b62`), which
  starts after where the unit stands (one with nothing left stands where the
  stream was when its file was loaded). A durable whose subject a version does
  not read keeps its place, the log says so at a start of the version that
  reads a durable of a subject once nothing was read there for a minute, and
  a version put back goes on from there; `nats consumer rm` forgets it. On a
  subject that the other version read too, a version put back reads on where
  that one stopped, once no instance has read its own durable for a minute.
  So a unit that comes back to a subject after a month reads that month. A
  unit whose subjects do not change reads what it read, through the same
  durable. A replay of a dead letter asks which subjects the unit reads now.
  `e2e/subject-change.sh` runs it.
- **Breaking: a unit that is new on the bus starts with what comes next**
  (ADR-0047). A flow, a sink or a rule that is added reads what is published
  from the load of its file on, not what the stream holds; the log and
  `older_left` in `/topology` say how many older messages are there, and
  `POST /units/start` gives them from the first message, a sequence or a time.
  A sink that cannot start yet (a secret that is missing, a setting that is
  refused) has its place all the same, unless its `SUBJECT` is computed.
  Whoever adds an output to catch up on the past asks for it, and so does a
  script that publishes before its unit is there. A renamed file whose text is
  the same goes on where it stopped; consumers made by 0.8.0 say no text until
  their unit has started once, so upgrade first and rename after. A renamed
  unit also takes the replays and the dead letters that its former names left
  in its time, and goes on in the same way when it takes back one of them, also
  when all the instances stopped at once. A NATS user with a list of
  permissions also gives `$JS.API.CONSUMER.CREATE.<stream>`,
  `$JS.API.CONSUMER.LIST.<stream>` and `$JS.API.CONSUMER.DELETE.<stream>.*`.
- **Breaking, the connector crate: `Ctx` has the field `load`**
  (`durable::Load`).
- **Breaking, for a NATS user with a list of permissions**: a new flow or
  sink, and a unit whose subjects change, ask where the stream ends
  (`$JS.API.STREAM.INFO.<stream>`). A unit whose subjects change makes a
  consumer of another name and asks for the names of the stream's consumers
  (`$JS.API.CONSUMER.NAMES.<stream>`). Give it those, and the create, info and
  pull requests and the acks of any consumer of the bus stream
  (`docs/SUBJECTS.md`).
- **Breaking: two event types of a detect unit on overlapping subjects do not
  load.** `vpl-check` and the start name both types and both subjects. Read
  them as one type and tell them apart with `.where()`. One type on two
  `.from()`s of which one subject covers the other reads the wider one; on two
  that overlap with neither covering the other, it does not load either.
- **Breaking: what a unit reads and what it sends is under the subject
  root**, `vx` by default (`VEJAS_SUBJECT_ROOT`), and nowhere else
  (`docs/SUBJECTS.md`). A flow with a `source` or an `emit` outside it, a
  detect with a `.from()` or `.to()` topic outside it, and a connector whose
  `SUBJECT` is no subject do not load, and say why; the unit's `last_error`,
  `vjs-check`, `vpl-check` and the doors that write a flow give the same
  reason. An `emit` whose subject is computed fails its run. `http-in`
  answers 400 to a path that is no subject. A subject is 1,024 bytes at most.
  An `api` is a verb in capitals (GET, POST, PUT, PATCH, DELETE), one space
  and a path that begins with `/`.
  The AMQP and IBM MQ bridges check their subject the same way, against
  their own `VEJAS_SUBJECT_ROOT`: one that serves a stream of its own under
  other subjects sets it.
  What to change: move such a subject under the root. To send outside it,
  emit under `vx.ext.` and let the server take it from there, with a stream
  of your own (`ext.json` holds `{"name": "EXT", "storage": "file",
  "retention": "limits", "num_replicas": 1, "sources": [{"name": "VEJAS",
  "subject_transforms": [{"src": "vx.ext.>", "dest": "partner.>"}]}]}`):
  `nats stream add EXT --config ext.json`; or, for a listener that reads no
  stream: `nats stream edit VEJAS --republish-source='vx.ext.>'
  --republish-destination='ext.>' -f`. To read subjects outside the root, the
  bus stream takes and renames them as they come in (nats-server 2.10):
  `nats stream edit VEJAS --subjects='vx.>' --subjects='partner.>'
  --transform-source='partner.>' --transform-destination='vx.partner.>' -f`.
  A CI that checks a deployment with
  another root sets `VEJAS_SUBJECT_ROOT` for `vjs-check` and `vpl-check`.
- **A detect's `.to()` may compute its topic from the event**,
  `.to(Bus, topic: queue)`. It is published when it is a subject under the
  root. An alert whose topic is not is, alone, a dead letter with the reason,
  which a replay does not publish; the other alerts go out.
- `vjs-check` and the unit's log warn of an `emit` that the flow's own
  `source` matches.
- **Breaking: VejasScript refuses what it would read in part.** A flow, a
  service or a connector manifest with one of these does not load, and the
  error names the line and what to write:
  - something after the value of an f-string's hole: `{total:.2f}`,
    `{first last}`, `{a if b else c}`;
  - a letter or `_` that touches a number: `1_000` is written `1000`, and
    `5m` or `10ms` as a text (`"5m"`);
  - two items of a list, a document or the arguments of a function or of an
    `invoke` with no comma between them (in a list and a document a line break
    does);
  - a function given more or fewer arguments than it takes: `upper(a, b)`;
  - an argument given twice to an `invoke`, or one named `event`: write
    `order: event`;
  - `??` with a comparison or arithmetic on its right, or a comparison on its
    left, without parentheses: write `(a ?? 0) > 5` or `a ?? (0 > 5)`;
  - two comparisons in a row: write `0 < x and x < 10`, or put the first in
    parentheses, `(x in LIST) == false`;
  - a second `else:`, or an `elif` after the `else:`;
  - a second `source`, `api`, `tool` or `driver` line;
  - a constant written twice or given a value above its line, or a key
    written twice in one document.

  To find them, run the new runtime's `vjs-check <file>` (its image, or its
  binary beside the one that runs) on each `.vjs` of the project before the
  upgrade. In a cluster a promoted version is a text too: promote it again, or
  look at `/topology` after the upgrade.
- **Breaking: five readings give another value.**
  - `not` takes the whole comparison (`not x in LIST` is `not (x in LIST)`,
    `not a == b` is `not (a == b)`, `not a ?? b` is `not (a ?? b)`), with the
    arithmetic in it (`not a + 1` is `not (a + 1)`). Write `(not x) in LIST`
    where that was meant.
  - `[]` and a filter on a list of lists go one level in:
    `orders[].lines[].sku` is the list of the skus.
  - `[1 -1]` is a subtraction wherever it stands, so `[0]`, also where a
    constant was written so: write `[1, -1]`.
  - The constants of a file are set before its first line runs, so one used
    above its line has its value, and an event's field of that name does not
    take its place.
  - An `invoke` never writes over a constant of the file that calls it. A flow
    that gives a default as a constant and takes the value from a service
    writes `o = invoke prioritize(…)` and reads `o.PRIORITY`, or writes the
    default in lower case (`priority = "P3"`, the service giving `priority`).
    `vjs-check`, the load of the flow and `vejas_write_flow` name each such
    flow, service and constant.
- **Breaking: VejasScript computes numbers as they are written.**
  `0.1 + 0.2` is `0.3`, `num("19.99") * 100` is `1999` and `round(1.005, 2)`
  is `1.01`. An integer keeps all its digits, up to 18446744073709551615, in
  a constant, in `num("…")`, in arithmetic and in a comparison. `0.0` and `0`
  are one number in `==`, `!=`, `in` and a filter. A table is read by a number
  as by its text (`LABELS[404]`, `404 in LABELS`). A float of 16 digits or
  more, and an integer above that bound that an event brings, are rounded to
  binary.
  What to change: an integer literal that no number keeps is refused at load,
  so write it as a text. `seen` and `remember` take `5` and `5.0` as one key,
  `5`: a value remembered as `5.0` is seen once more.
- **Breaking: a run fails on a field set in a value that has none**
  (`customer.email = x` where `customer` is a text, a number, a boolean or a
  list), and on an index that is a boolean, a list or a doc (`orders[x]`).
- **Breaking: an operation that VejasScript cannot do is an error that names
  its values** (`cannot compare null with 0: total_eur >= MIN_TOTAL_EUR`, with
  its line). `catch` takes it, and a message is otherwise a dead letter.
  - `<`, `<=`, `>`, `>=` compare two numbers or two texts; `-`, `*`, `/`, a
    sign, `round` and `abs` take numbers, and a division by zero fails; `+`
    adds numbers, joins lists and makes a text with a text. `==`, `!=` and `in`
    never fail. Where a value may be missing, write what it is worth:
    `(total ?? 0) > LIMIT`, `subtotal + (shipping ?? 0)`, `n = (n ?? 0) + 1`.
  - `for` and a filter take a list or null. One line sent alone is written as a
    list by its sender, or wrapped by the flow: `[lines]`.
  - In a filter a name is the item's own field, null when it has none: a value
    of the flow is a path (`event.status`, `line.sku`) or an UPPERCASE name. A
    name that could be both does not load (`lines[qty > min]` after `min = 5`,
    one name on both sides of a comparison) or fails the run (a name that no
    item has and that the event has, `lines[country == "FR"]`, unless
    `(country ?? null)` says that an item may lack it), and the error says what
    to write.
  - A list takes a whole number between its brackets, or a condition:
    `orders[paid]` with no number in `paid` fails the run, and
    `orders[paid == true]` is the filter.
  - A function given a value of another kind fails: `replace` of a number is
    written `replace(str(price), …)`.
  - An error quotes a text when it reads as an amount or a date, and gives any
    other by its size. An error of a service names it.
  - An `emit` of a name or a path that is null fails: write `v ?? null` to
    publish null.
  - A replay or a canary counts an event whose two runs both fail as unchanged.
  - `True`, `False`, `None` and a function that does not exist do not load, and
    `check` refuses an argument of `invoke` that the service never reads.
- **Breaking: `http-in` answers 411 to a `POST /ingest/…` without a
  `Content-Length`** (RFC 9112 reads such a request as one with no body).
  A client that sends a body sends its length.
- **`http-in` takes a request whole, and a connection ends with its unit.**
  A body that stops before its `Content-Length` is 408, and nothing is
  published or checked. A query is cut from the path. On a connection that
  was open before, a request read after the connector stopped or started
  again is 503 with `Retry-After`. Every answer to a request is JSON. A
  connection that cannot be accepted is counted and logged as a refused one
  is.
- **Breaking: a key or a header value with white space at an end does not
  go on the bus**, whose headers are trimmed when they are read. An `emit`
  that sets one is refused, at load when it is written in the flow, else its
  run fails. `kafka-in` leaves it out of the message and the hop names it;
  `mqtt-in` and the AMQP bridge leave such a header out. To carry such a
  code, put it in the body, or `trim()` it in the flow before the emit.
- **Breaking, the connector crate: `Ctx::subject` gives a `Result`**, and
  `Ctx::filter` is its twin for what a sink reads. `vejas_connector::subject`
  holds the check.
- **Breaking: a sink holds while its system is down, as a flow does**
  (ADR-0040, amendment of 2026-12-24). `http-out`, `slack-out`, `exec-sink`
  and `mqtt-out` keep the message their system does not take. They try it
  `ATTEMPTS` times (3), `DELAY_MS` apart (1 s) or when the system's
  `Retry-After` says, then hold and probe, up to `PROBE_MAX_MS` apart
  (60 s), with `HEALTH_URL` first when the manifest has one. The messages
  behind it wait on the bus and go out in order once the system answers. No
  connection, a 408, 425, 429 or 503, and the statuses `RETRY_ON` lists hold
  the sink, and make no dead letter. A 2xx is a message sent, whatever comes
  of the rest of the answer. Another 4xx is a dead letter at once, and so is
  a message whose key no command can take, for its NUL byte. After
  another 5xx, a connection closed once it was made, no answer within
  `TIMEOUT_MS`, or a command that fails, the message behind says whose fault
  it is: when it passes, the first is a dead letter; when it fails too, the
  sink holds. For a system whose 500 always means that it is down,
  `RETRY_ON = [500]` holds on it as on a 503. A message that a system refuses
  with a 500 stops the ones behind for its tries in hand, `(ATTEMPTS - 1) x
  DELAY_MS`, 2 s by default: `ATTEMPTS = 1` is for a system that does so
  often. Ten or more in a row hold the sink until a person comes: the
  connectors page says what to do. A sink whose messages must not
  wait for one another says `WHEN_DOWN = "dead-letter"`: a message that
  failed comes back `DELAY_MS`, 5, 15 and 30 s later while the others pass it,
  and is a dead letter at its fifth delivery. A rule that wakes someone on
  `vx.dlq.events` when a system is down has to read the `held` events of
  `vx.flow.events` too.
- **A sink's hold is seen, and a person can end it.** The sink is `held` in
  `/topology`, with the last error, the probes and the messages behind, and on
  its page of the panel, as a held flow is on its own. `held` and `resumed`,
  `failed`, `released` or `stopped` are published once each on
  `vx.flow.events`, and `vejas_flow_held` and `vejas_hold_probes_total` count
  sinks. `POST /hold/release` and `POST /hold/probe` take
  `{"unit": "connector:crm_out"}`; `{"flow": …}` says the same. `kafka-out`
  says its hold the same way after two seconds, and a release makes a dead
  letter of the first message it holds. `e2e/sink-holds.sh` runs all this
  against systems that are down, slow or wrong.
- **A unit that fails says so, and says when it works again.** `/topology`
  and `vejas_topology` give each unit its `health` (`ok`, `failing`, `held`,
  `waiting`, `standby`, `stopped`), `failures` in a row, `failing_since`,
  `last_error_at` and `last_ok_at`, and `last_error` is null once the unit
  works again: a client that read an old error there reads `last_error_at`
  and the events. An `api` flow's run, a rule's message that is not JSON and
  the alerts of its timers are in `/events`. An `exec-stream-source` command
  that ends with a status other than 0 is a failure of its unit, and what it
  writes on its standard error is masked in the log. `/metrics` gives
  `vejas_unit_failing` (1 while a unit is `failing`, `held` or `waiting`),
  `vejas_unit_up` and `vejas_requests_refused_total`, counts rules apart from
  flows in `vejas_units`, and counts a source's events in
  `vejas_events_processed_total`. The control channel's `status` lists rules,
  gives the number of proposals that wait, and gives back the request's id, a
  text or a number. While the bus is away a unit that needs it is `waiting`,
  since the bus went away, and `/topology` and the status push say
  `bus: {connected, since, error}`, with the gauge `vejas_bus_connected`; a
  unit that failed meanwhile starts again as soon as the bus is back. A connector
  whose run ended with an error stays `failing` until a run works, and a
  trouble of one message or record ends by itself after a minute. A unit whose
  file is gone, or whose package is switched off, is in no list once its run
  has ended. The panel says once that the connection to the bus is down, and
  why.
- **The panel says which unit does not work, and when it hears nothing.** The
  rail counts flows, connectors and rules that work and names the others,
  worst first, each a link to its page; rules are listed and drawn on the map.
  When the runtime gives no answer twice in a row, a band says since when and
  what is shown is greyed. When the bus does not answer, the review page says
  so. A token that the runtime refuses is forgotten and asked again, in a
  field that hides it, and what was typed stays. Above the dead letters, one
  line says that their queue is nearly full, once `/topology` gives its size.
- **The panel keeps what a value was, and saves over what it read.** A list
  is typed on one line only when its items are all texts or all numbers, none
  empty, with a comma, a line break or a space at an end; any other list shows
  one item a line and is changed in the code. A mapping's value keeps its type,
  and a `|` in a text is a character: a list of paths is typed with commas.
  **Save the code** says when the file changed since it was read, shows on
  request what saving over it would change, and writes over it only on
  **Save over it**. In governed mode the button that changes a value reads
  **Propose this change** and puts the proposal in the queue, through the new
  `POST /proposals`, which takes what `vejas_propose` takes, with the write
  token. On a narrow screen a value stands under its name, and its editor
  stays in its card.
- **The panel says which files do not run yet, and shows the values of now.**
  One line above every page and a note on the unit's page name the files that
  changed on the disk, with a button to reload. A page is read again when it
  opens, and an open one says when its file changed. The check before **Make
  it live** shows every field that changes, up to twelve, an emit's key and
  headers included. What is typed stays over a redraw, and nothing is made
  live while the code is open with changes that are not saved. A change is
  called live only when its unit runs, and a unit that waits for the run it
  replaces is said to. A page with something typed says that its file changed
  while the runtime did not answer. The count of dead letters and the buttons
  for all follow the letters handled elsewhere. A time that is not of today
  says its day.
- **A write says when its unit does not run.** `/file/set`, `/surface/set`,
  `/surface/rollback` and their tools answer `not_running` with the unit and
  the reason, or `starting: true` when it has not said within 3 s. In the panel,
  Activity draws every step the runtime keeps at hand and says how far it goes,
  and how many messages a subject was sent; "Save as a test" saves nothing when
  the event is no longer kept (`POST /events/golden` takes its `ts`); a letter
  that only entered the newest 200 is not called new; the banner of a replaced
  change closes. A canary's status lists the results that changed first, and
  says how many it keeps (`results_kept`).
- **Breaking: `/graph` names a connector by its unit, and gives its `file`.**
  A connector of a package reads `acme:out`, not `out`, and `file` is its path
  from the root. The panel's page of a connector shows, saves, tests and lists
  the events of that unit. What to change: a program that reads `/graph`
  matches these names.
- **What a sink has in hand is its own until it is settled.** Its messages
  are kept in progress on the bus however long its system takes, and no other
  instance is given one meanwhile. A stop, a reload or a failure gives back at
  once those not settled, first to last, and a stop waits for no answer. A
  crash gives them back after the ack wait, and the messages that follow them
  go out first. While its connection to the bus is down, a sink sends
  nothing: it is `waiting`, and `last_error` says why. When the bus has not
  answered for two thirds of the ack wait, a sink drops what it has in hand
  and takes it again from the bus, in order: another instance may have some of
  it. A flow that holds does the same with its message.
- **Breaking: the AMQP sink keeps a message in hand until the broker has it
  on disk.** It runs on the loop of the other sinks: batches of 64 messages
  or 1 MiB, every message persistent, acked on the bus once the broker
  confirms it, which for a durable queue is once it is on disk. The messages
  stay in progress until then and come back first to last at a stop; while
  the connection is away the sink holds; while the broker blocks its
  publishers (a memory or disk alarm) it says so and waits. A message the
  broker refuses, returns or closes the channel on goes again 1, 5, 15 and
  30 s later and is a dead letter at its fifth failure, with the broker's
  words; no other message counts a failure for it. The headers `CC` and
  `BCC` are not sent. `VEJAS_AMQP_URL` is read the same for `amqp://` and
  `amqps://`, its user, password and vhost percent-decoded, and no line of
  the bridge shows a password. What changes:
  `VEJAS_AMQP_DURABLE` is required for a sink, one name for each (a sink that
  ran without it reads on with `VEJAS_AMQP_DURABLE=vejas_amqp`); a URL with a
  parameter other than `heartbeat`, `connection_timeout` and `channel_max`,
  or a `VEJAS_AMQP_COMPETING`, `_KEY_ROUTES` or `_DEDUPE_MESSAGE_ID` other
  than `1`, `true`, `0` or `false`, stops the start; `VEJAS_AMQP_WAIT_SECS`
  and `VEJAS_MQ_WAIT_SECS` take 1 to 3600 and nothing else.
- **Breaking: the AMQP source reads a queue as its owner made it, in order,
  with all that a message says.** It declares the queue passively: it makes
  none, so a queue that is not there stops the start, and quorum queues and
  queues with arguments are read. `VEJAS_AMQP_QUEUE` is required for a source.
  It takes 64 messages at most before it acks them. A message the bus may take
  later stays in hand and is tried again, and nothing behind it goes before
  it. The properties (`content-type`, `content-encoding`, the `amqp-*` names)
  go on the bus as headers, and a sink sends those a flow sets as properties;
  decimals, lists, tables and bytes in application headers go too, and a
  string that is not UTF-8 is read as `hex:` and its bytes. A source that
  takes over a lease while the broker is down tries again instead of ending.
  What changes: make the queues before the sources start; a flow that reads
  `envelope.headers` now finds the properties among them.
- **Breaking: the IBM MQ bridge reads and writes text as text, and opens its
  connection again.** A source asks for UTF-8 without the message's properties,
  and gives the message id, correlation id, reply queue and user as headers
  (`mq-message-id`, ...) and the put's time as the message's time; what cannot
  be converted goes as it is with `mq-ccsid`, `mq-encoding` and `mq-format`.
  `VEJAS_MQ_DEDUPE_MESSAGE_ID=1` makes the message id the id on the bus. A sink
  runs on the loop of the other sinks: a batch of 64 messages or 1 MiB is one
  unit of work of persistent messages, a full queue holds it, and a message the
  queue never takes is a dead letter of `connector:<durable>`. It writes CCSID
  1208 (`MQSTR`) for UTF-8 and the emit's id as message id, and takes
  `mq-correlation-id` and `mq-reply-to-queue` from a flow. No line shows
  `VEJAS_MQ_PASSWORD`. What changes: `VEJAS_MQ_DURABLE` is required for a sink
  (one that ran without it reads on with `VEJAS_MQ_DURABLE=vejas_mq`); with
  `VEJAS_MQ_DEDUP_FIELD`, a body without the field is a dead letter; a flow that
  converted a code page or cut an `MQRFH2` header off the body itself stops
  doing so; a user without a password, a name over IBM MQ's length, or
  `VEJAS_MQ_COMPETING` with another value than `1`, `true`, `0` or `false`,
  stops the start.
- **A flow that holds gives back in order what it took behind the message.**
  A flow that calls no system takes its messages in rounds. When it holds in
  one, on a call an edit just gave it or after dead letters in a row, it first
  ends its pull requests on the bus, in three quarters of a second at most.
  The messages behind then go back first to last, for the next that asks, this
  instance or another (ADR-0040).
- **A flow holds again after the bus was out of reach.** A hold that the bus
  is away from for most of an ack wait ends, and the bus gives its message
  again. The flow keeps that message and those after it in progress, and holds
  them while their system is down (ADR-0040).
- **A flow keeps the message it calls a system for, however long the call
  takes.** A flow that takes its messages one by one says that the one it runs
  is in progress, so a call may last longer than `VEJAS_ACK_WAIT_SECS`, and a
  stop of the runtime gives the message back once its run has ended.
- **A message that comes back runs alone**, and is settled as soon as it
  ends. At its fifth run, emits that the bus still does not confirm make it
  a dead letter: `its emits were never confirmed: …`.
- **A message whose run ends the process becomes a dead letter.** A flow
  counts the runs of a message, not its deliveries: a message that comes back
  gets a mark before its run, in the bucket `<stream>_RUNS`, and after five
  runs marked, with the message still there, it is a dead letter and is not
  run again: `at least 5 runs of it began, and the last did not end: …`. The
  run of a first delivery is marked when it fails, not when it ends the
  process. A delivery
  that never ran (given back by a reload or a stop) counts for nothing:
  `ATTEMPTS`, the delivery a `catch` waits for, the fifth that makes a dead
  letter and the letter's `attempts` go by runs. A message held for a system
  that is down counts no run for its hold. A message that passes at its first
  delivery costs no read and no write.
- **Every dead letter of a flow has its message's id** (`Nats-Msg-Id`), as
  the letter of a message the flow panicked on has: a letter whose ack is lost
  is not written again within the queue's duplicate window (ADR-0015).
- **Breaking, for a NATS user with a list of permissions**: the runs of a
  flow's message are in the bucket `<stream>_RUNS`. The user needs
  `$KV.<stream>_RUNS.>` and `$JS.API.*` on `KV_<stream>_RUNS`. Without them
  deliveries are counted, as 0.8.0 does. The same holds while the bucket does
  not answer: it is then left alone for 30 s, which the log says once.
- **The stream that the runtime makes drops copies for longer**: its duplicate
  window is six ack waits, two minutes at least, three with the default 30 s,
  so that a run repeated up to the fifth stores its emits once. A stream that
  exists keeps its window: `nats stream edit VEJAS --dupe-window=3m` raises
  it, for more of the server's memory (`env-vars.md`).
- **`seen` and `remember` go on when their bucket is removed** under a
  running flow: it is opened again in the same call, and made again by the
  next mark.
- **A connector that ran for a minute starts again after a second** when it
  fails, as a flow does.
- **Breaking: a call counts wherever a flow writes it**, in an emit's body, a
  condition, an argument, a text's hole or a list as well as in a statement.
  Such a flow takes its messages one by one, one at a time across instances
  when the service holds, and `/graph` and the topology show the call. It does
  not start when an emit of that service sets a part that a sink does not send
  (ADR-0043): change the sink's `OPTIONS` as the refusal says. A service that
  says `WHEN_DOWN = "dead-letter"` holds no flow.
- **A flow that stops gives back at once what it did not run.** On an edit, a
  promote, a reload or a stop of the runtime, what the flow ran is settled,
  and the other messages it took go back to the bus, first to last, to be
  taken without waiting for their ack wait. A promoted version that a flow
  runs already does not start it again.
- **The stop of the runtime waits for the runs of flows**, as for the last
  snapshots of detect units, `VEJAS_STOP_SECS` at most: 5 by default, 1 to
  600, and any other value stops the start. A unit still running then is
  named in the log. Give the orchestrator's own delay (`docker stop -t`,
  `terminationGracePeriodSeconds`) at least 5 s more than `VEJAS_STOP_SECS`.
- **A stop of `kafka-out` waits for the answers of what it sent.** On a stop
  of the runtime, a reload or a removal, it begins no request more, and waits
  for the answers to those in flight, `VEJAS_STOP_SECS` at most (5 by
  default); each message is settled by its answer. Past it the messages with
  no answer go back to the bus, may be written twice, and the log says how
  many they are.
- **A `TIME_FIELD` number below 100000000000 is named on the hop**, which
  says the date it gives read as milliseconds: a time written in seconds
  reads as January 1970.
- **A request for messages brings 64 messages or 2 MiB at most**, a larger
  message by itself, so that units that read large messages at once stay
  within what the bus server may have on the way to a connection
  (`max_pending`). A sink that sends in batches asks again until its batch is
  full. A shadow replay and a time travel compare every event they counted,
  also when the connection closes meanwhile, or end with an error. A limit
  that you gave a unit's consumer (`max_batch`, `max_expires`, `max_bytes`)
  under what the unit asks for is the unit's error, which names it.
- **A unit has one request for messages on the bus at a time**, and a flow that
  calls no system a second one, for the round after (ADR-0035, amendment of
  2026-12-24). That holds when the bus stalls too: as it goes on, a sink, a
  detect unit or a bridge is given the messages of one round, and the others
  stay on the bus for the instance that asks next.
- **Breaking: `http-out` and `slack-out` wait `TIMEOUT_MS` for an answer**,
  30 s by default, the connection included. A system that takes longer needs
  a higher value in the manifest: past it, the message is sent again. A `URL`
  that is no http or https one, and a header of `HEADERS` that HTTP cannot
  carry, are refused as the sink starts.
- **Breaking: a URL's user and password are read without their percent
  escapes**, and sent as `Authorization`: `p%40ss` is `p@ss`. To send `%40`
  itself, write `%2540`. A header of that name replaces it. The masks know the
  `Authorization` that a URL's user and password make.
- **Changed: `timer`, `http-poll` and `oauth-poll` keep their schedule on the
  bus, over a restart and from one instance to another.** A turn is due one
  interval after the last one was. One that fell due while nothing ran goes
  at once, one however many were missed, and the next ones keep the same
  beat. A poll that is restarted therefore waits for its turn: edit its
  manifest, a comment is enough, to have it go at once. A timer counts its
  first interval from its first start. The schedule is in `VEJAS_OFFSETS`,
  under `schedule.<unit>`. A tick has the id
  `timer:<unit>:<due, in milliseconds>`, its `ts` is the time it was due, and
  one the bus does not take is tried again until it does, `last_error` saying
  so meanwhile; one it refuses for good is a failure, and the schedule goes
  on.
- **Changed: a poll goes to its end and shows what it leaves out**, as a
  failure of the unit and a line: a page over what the bus takes, a next page
  past `MAX_PAGES`, the `EXPAND` details that are missing (once a page), and a
  200 that is not JSON. A byte order mark before the JSON is passed over. An
  `EXPAND` id may be a number. A page the bus does not confirm is tried again.
  The answer of a polled system takes 8 MiB at most, or what the bus takes if
  that is more, a token endpoint's 64 KiB, and any other request of the
  runtime 8 MiB. The connector crate's `Host` has a `manifest` method, a
  digest that a schedule is tied to, and `publish_answered` says whether a
  later try may store what the bus refused.
- **Breaking, the connector crate: `Ctx::consume_batches` gives `deliver`
  whether the messages are still the unit's**, beside them. A driver sends
  none after that says no.
- **Breaking, the connector crate: a handler of `Ctx::consume` says whose
  fault a failure is.** `Failed` is `Lasting`, `Down` or `Answered`, and an
  error given as a text is `Down`: the sink holds. A driver whose messages can
  fail for what they are says `Lasting` or `Answered`. `Ctx` has two more
  fields, `acts` and `health`, `Taken` has the message's `subject` and
  `stream_seq`, and a batching sink says `Settled::Released` of a message a
  person let go of. `hold` holds a unit; `Host::hold` is told of it.
- **mqtt-in reads what its broker session kept, and both MQTT ends see a
  broker that is gone** (ADR-0025, amendment of 2026-12-24). `mqtt-in` takes
  messages from the first packet on, those sent before the answer to its
  SUBSCRIBE included. It pings whenever one is due, and a ping or a
  SUBSCRIBE that nothing answers within 10 s makes it connect again, and
  after 10 s without a session `/topology` shows why as its last error. A
  packet that has begun is read to its end. A message of a topic that
  `TOPIC` does not ask for, which the session still sends after `TOPIC`
  changed, is acknowledged and not published. A message larger than the bus
  takes is a dead letter with its topic, its size and its beginning. Each
  message carries the header `mqtt-topic`, and `mqtt-retained: true` when the
  broker had kept it for new subscribers. At `QOS = 0`, `mqtt-out` replaces a
  session idle for `KEEPALIVE_SECS` before it sends on it.
- **Breaking: in a cluster, each `mqtt-out` instance has its own client id**,
  `<client id>-<instance>`, a `CLIENT_ID` of the manifest included. A broker
  whose ACL or quota names the exact id of an `mqtt-out` has to allow the
  suffix (`VEJAS_INSTANCE` sets the instance's name). `mqtt-in` keeps its id,
  and without a cluster nothing changes.
- **Breaking: with an argument, `vejas-runtime` runs the one command it
  names, or says what it did not understand.** With no argument it starts
  the runtime, and no other writing starts one or connects to the bus. An
  unknown command or option, or an argument missing, empty or one too many,
  gets one line that says so, with the closest command when one is within two
  letters. The usage follows it, on stderr, and the status is 2. `--help`,
  `-h` and `help` print the usage, and `version` the version. `vjs-check` and
  `vpl-check` take several files: each line they print then begins with the
  file's name, and the status is 1 if one file is refused or cannot be read.
  `vjs-test` runs the cases of `tests/vjs` when no folder is given. A case
  that is no JSON, names no `flow` or has an `input_file` that cannot be read
  fails under its own name, and the others run. A folder with no case is an
  error, status 1. `vjs-run` says which file it cannot read or take, status 1.
  A script that passed an argument the runtime did not know, and counted on
  its starting all the same, has to drop it. A script that runs `vjs-test` on
  a folder with no case has to drop that too. The book's new page, The command
  line, gives the commands, and `e2e/command-line.sh` runs each writing in CI.
- **Breaking: `.forecast()` is refused at load** (E090), until it is
  rewritten. The probability it gave counted the types of the events and not
  the conditions of the pattern's steps. To be warned before a pattern's last
  step, write a detect on its first steps.
- **A detect unit counts silence by the bus's clock** (ADR-0020, amendment of
  2026-12-24). Silence closes an absence nobody answered, or a window whose
  sources went quiet, once `VEJAS_IDLE_CLOSE_SECS` have passed with no message
  of their types. It is counted from when the bus stored one message to when
  it stored the next and, once the unit has read all that the bus stored for
  it, up to the bus's time now. So the alerts do not depend on when the unit
  read its messages: a backlog raises what the same messages raised live, the
  time a unit was down counts, and nothing closes while the bus is out of
  reach. An absence can take longer to be raised than it did, by up to a
  quarter of `VEJAS_IDLE_CLOSE_SECS`, 5 s at most; in a cluster, by 5 to
  10 s. On a NATS server older than
  2.10, which does not say its time, the machine's clock counts while no
  message comes. At the first start after an upgrade from 0.8.0, silence
  counts from the first message the unit reads, or from the start when none
  comes: an absence that is open at the upgrade waits for its whole `within`
  again, once. `e2e/detect-silence.sh` takes a unit through these.
- **In a detect unit, an event with no time of its own takes the time the bus
  stored it**, the same at each reading. One stamped later than that is read
  at the time the bus stored it. More than a minute ahead, it counts in the
  new loss kind `times_ahead`.
- **Breaking: in a detect unit, one message is one event.** A payload that is
  JSON and no object, an array, a text, a number, a boolean or `null`, is a
  dead letter at once. A source that sends its events in batches goes through
  a flow that emits one message an event: the detects page shows one, and
  what an alert holds, for a rule on another rule's alerts.
- **A unit whose pulls the bus refuses says so** in its `last_error`: a
  detect, a flow or a sink whose NATS user may not ask for messages.
- **The Varpulis engine moves to 7a59f22a.** It refuses at load some rules
  that the one before took: run `vejas-runtime vpl-check` on each detect
  before upgrading. It counts eight new kinds of loss, which the detects page
  lists with the others.
- **Breaking: the Varpulis engine moves to 3a52f17f: a duration and a date
  leave a detect as milliseconds.** In an alert's payload a duration is its
  number of milliseconds, where it was nanoseconds, and a date is its
  milliseconds since 1970: whatever reads one has to change, a division by
  1,000,000 first of all. In a rule, a number or a text beside a duration or
  a date is read as one, and a few such operations are refused at load
  (E062). A new loss kind, `late_runs_cut`. A rule that ends with a `NOT` no
  longer raises what was answered by an event read earlier. A join's `.on()`
  on a field declared `timestamp` or `duration` compares the time, however
  each source writes it. A pattern at its cap of open sequences keeps those
  whose next event is on its way, and `runs_dropped` counts each sequence
  not opened, or let go of while its alert could still come: the detects page
  says when.
- **A detect unit whose file is refused at load is stopped until the file has
  other text**, with the status `failed` and the refusal in its `last_error`.
  It is not started again meanwhile, and keeps its snapshot.
- **Breaking: a detect unit with state asks the bus where it stands**
  (ADR-0020, amendment of 2026-12-24), at each start and once its connection
  to the bus was replaced: what the stream holds, the message the unit stands
  at, and whether its consumer holds more. A NATS user with a publish
  allow-list needs `$JS.API.STREAM.INFO.<stream>`,
  `$JS.API.STREAM.MSG.GET.<stream>` and `$JS.API.CONSUMER.INFO.<stream>.*` on
  it (`<stream>` is `VEJAS` by default). Without one of them, a unit with state
  does not start, and `last_error` on `/topology` names the subject. The
  detects page lists all that such a user needs.
- **Breaking: a detect unit with state does not run without its snapshot
  store.** While the object store `VEJAS_DETECT_STATE` does not open, the
  unit is `restarting`, with why in `last_error`, and it starts once the
  store opens. It takes `$JS.API.STREAM.INFO.OBJ_VEJAS_DETECT_STATE`, and
  `$JS.API.STREAM.CREATE.OBJ_VEJAS_DETECT_STATE` where the bucket is not
  there. A bus whose account may not make that bucket has to be given it:
  `nats object add VEJAS_DETECT_STATE`.
- **A detect unit with state reads each event once, in the stream's order**,
  from where its engine stands: the last message the engine took in, by its
  sequence and by when the stream stored it. A delivery that never came, as
  when the connection ends with it, starts the unit again after what its
  engine holds, `last_error` says which, and the message is read before
  those that follow it. A message delivered twice is acked and not fed
  again. A bus server that comes back without its last writes gives their
  sequences to other messages: the unit keeps what it holds, reads what was
  stored since, says so and counts it in `streams_reset`.
  `e2e/detect-position.sh` takes a unit through these, a server killed under
  load, and a rule edited and put back.
- **An alert that a message or silence raises in a detect unit has an id, and
  the bus stream drops its copies** (ADR-0043, point 1, amended).
  `<stream>:<sequence>:<number>:<unit>:<hash>` goes out as `Nats-Msg-Id`, as a
  flow's emit does; the hash is of what the alert says and of when its message
  was stored, and the number counts the alerts of that message that say the
  same, whatever the order they are raised in. After a crash, of the runtime
  or of the bus, a unit raises again the alerts since its last snapshot, and
  the stream drops those it stored within its duplicate window, two minutes
  by default. So it does for a stateless unit whose message is delivered
  again.
  `vejas_emit_duplicates_total{flow="detect:<name>"}` counts the copies, and
  the trace record shows them. An alert that silence raises names the last
  message before it: `<stream>:<sequence>:t:<number>:<unit>:<hash>`. One that a
  timer raises has no id: it can come twice after a crash. A flow that
  reads alerts finds the id in `envelope.id`. `VEJAS_EMIT_IDS=off` turns
  these ids off too.
- **A number keeps each of its digits**, in a payload that is read and written
  again and in a detect unit's snapshot: an average of `61.236000000000004`
  held over a restart is raised as that.
- **The furthest snapshot of a detect unit decides of a start, whatever its
  version.** One of the unit's version is restored. One of another version is
  not, and the unit starts after it: a rule edited, then put back as it was,
  reads and raises nothing again. A snapshot of the stream as it is now comes
  before those of another stream of its name. A snapshot that 0.8.0 took after
  those of this release, on a runtime put back to it, decides once this release
  runs again. A unit of timers alone restores the last snapshot of its version.
- **A rule put back starts after what a version without state read.** Where a
  rule was edited to one without state, then put back, and that version read
  further than the rule's last snapshot, the rule starts after it, without
  what it held, counted in `streams_reset`: what was raised meanwhile is not
  raised again. A rule that is given a state starts right before the first
  message left to its version without state, on a subject where little comes
  too. 0.8.0 kept nothing of a join: a unit with one reads its state again from
  the stream where all of it can be, and else goes on from what 0.8.0 saved
  with its joins empty, counted in `streams_reset`. A unit also logs the
  engine's warnings as it loads a text, and a unit without state says when it
  cannot ask whether a version with state ran before it.
- **A detect unit takes a snapshot whenever its state moved**, by a message,
  a timer or a window that silence closed, every `VEJAS_SNAPSHOT_SECS` or
  `VEJAS_SNAPSHOT_ACKS`, and as it stops: a restart raises none again of what
  a quiet unit raised. A store that refuses a snapshot is tried again after
  `VEJAS_SNAPSHOT_SECS`, and from the second refusal in a row on `last_error`
  says it. A store that does not answer within 10 s starts the unit again.
- **A detect unit whose snapshot cannot be put back reads its state again from
  the stream** (ADR-0020, amendment of 2026-12-25): one that the engine
  refuses, one that is damaged or gone from the store, or a store that holds
  none of a unit that read the stream. The unit publishes nothing of what it
  reads again, and goes on from the last message it had read. It reads back
  from the last message of its own topics by the longest `within` or join
  window of its rule, plus `VEJAS_IDLE_CLOSE_SECS`, plus one hour for events
  that come late: keep the stream (`VEJAS_STREAM_MAX_AGE_SECS`) longer than
  that. A unit that holds a window, a `timer()`, a pattern without a `within`,
  a trend or `.stnm()` starts again without what it held, counted in
  `streams_reset`. `/topology` says `rebuilding` meanwhile, with how far the
  unit is, and `vejas_detect_rebuilt_total{unit}` counts it. Such a start, and
  one that finds the bus stream cut back, asks for
  `$JS.API.CONSUMER.CREATE.<stream>`: add it to the publish allow-list of a
  NATS user that has one. `e2e/detect-lease-bucket.sh` and
  `e2e/detect-poison.sh` take a unit through it.
- **An emit over the server's `max_payload` is a dead letter at the first
  delivery**, since no delivery can make it smaller.
- **A dead letter that the queue refuses is tried again after 1 s, then 2, 4,
  and so on up to 30 s**, for a payload that is not an event and for an
  engine error. `last_error` says what the queue answered. A detect unit with
  state goes on meanwhile and takes no snapshot; a stateless one gives the
  message back to its consumer for that long.
- **A message whose headers cannot be read is a dead letter of a detect unit
  with state**, with its payload and without its headers: a header that is not
  UTF-8, a space in a header's name. The unit starts again after it.
- **`vejas_detect_aged_out_total{unit}`** counts the sequences of the bus
  stream that went, by age, by size or by a purge, before a detect unit with
  state read up to them, while the unit was down or too slow for its traffic.
  The log says which.
- **A detect unit's timers, and the windows that silence closes, wait until
  its consumer says that the backlog of its start is read.** A pause in what
  the bus delivers does not end it.
- **Breaking: a deployment is its stream and its subject root.**
  `VEJAS_STREAM` and `VEJAS_SUBJECT_ROOT` name everything a deployment keeps
  on the bus, so that two deployments on one bus keep their own leases,
  state and letters. With the defaults no name changes. With another stream
  name, the buckets are `<stream>_LEASES`, `<stream>_OFFSETS`,
  `<stream>_DETECT_STATE`, `<stream>_VERSIONS`, `<stream>_PROPOSALS` and
  `<stream>_SEEN_…`. Dead letters, the audit and the traces are in
  `<stream>_DLQ`, `<stream>_AUDIT` and `<stream>_TRACES`, on `<root>dlq.>`,
  `<root>audit.>` and `<root>trace.>`. What a deployment with another stream
  name or another root has to do:
  - Stop its instances before the first one of this version starts. Those of
    an earlier version hold their leases elsewhere, and two instances would
    read one Kafka partition or one source.
  - At its first start with this version, a deployment with another stream
    name copies the current value of every key of the offsets, versions,
    proposals and remembered keys it kept under the `VEJAS_` names, and the
    detect snapshots of its own stream. It does so when its own stream holds a
    message or a consumer. A detect snapshot that 0.8.0 took names no stream,
    so it is not copied: a sequence open at the upgrade is not finished there.
    Leases are not copied. A deployment that shared its
    buckets with another one takes the versions, proposals and remembered keys
    of both with it; the ones of units it does not have change nothing.
  - A `VEJAS_DLQ`, `VEJAS_AUDIT` or `VEJAS_TRACES` stream that holds the
    subjects of the deployment's root stays its letters', audit's or traces'
    stream. A deployment of the stream `VEJAS` with another root adds its
    subjects to them. A deployment that changed both reads what it left there
    with `nats stream view VEJAS_DLQ` (`VEJAS_AUDIT`, `VEJAS_TRACES`).
  - A NATS user with restricted permissions: a `*` does not stand inside a
    token of a subject, so each name is written out. What the list grants on a
    name that begins with `VEJAS_` (`$KV.VEJAS_LEASES.>`,
    `$JS.API.STREAM.INFO.KV_VEJAS_LEASES`) has to be granted on the
    deployment's own name too (`$KV.<stream>_LEASES.>`,
    `$JS.API.STREAM.INFO.KV_<stream>_LEASES`, …), with `<root>dlq.>`,
    `<root>audit.>` and `<root>trace.>`. Those on the `VEJAS_` names stay: the
    copy reads them, and the runtime asks which stream holds its records.
  - A stream keeps the subjects of a root it had before. To remove them, list
    every subject it has to keep:
    `nats stream edit <stream> --subjects <subject>,<subject>`.
  - A stream name that holds anything but letters, digits, `-` and `_` stops
    the runtime, and the AMQP and IBM MQ bridges, at their start.
- **Breaking: the default subject of a packaged rule names its package.** It
  is `<root>.detect.<package>.<unit>.<stream>`; a rule outside a package keeps
  `<root>.detect.<unit>.<stream>`. To keep a subject, name it with `.to()`.
- `/topology` gives `held_by`, the instance that holds the lease, for a unit
  that stands by, and the panel shows it beside the status.
- **The AMQP and IBM MQ sources take a lease of their own each.** Its key
  names the queue, the bridge's name on the bus (`connector:<subject>`, or
  `VEJAS_AMQP_UNIT`) and the vhost or the queue manager, so bridges whose
  queues have the same name each read theirs. A bridge stands by while an
  instance of an earlier version holds its queue, and says so: upgrade or
  stop every instance of the earlier version. To go back, stop every instance
  of this version first.
- **A detect unit with state runs under a lease** (ADR-0020, amendment of
  2026-12-10). Runtimes on one bus can run the same detect units: one runs
  each unit with state, and the others stand by (`standby` in
  `/topology`). Two runtimes used to share such a unit's consumer, each
  saw part of its events, and most of its matches were lost without an
  error. The holder reads a consumer named after its holding of the key,
  `detect-<name>-<revision>-<random>` where it read `detect_<name>`, which
  `/topology` names under `consumer`; no two holdings share a name, even
  when the lease bucket is made again. A new holder notes where each of
  the unit's consumers acked, then deletes all but its own, so a runtime
  that stalled past its lease takes none of the new holder's messages. A
  clean stop hands the unit over at once, from its last snapshot; a
  process that ends with no stop, after the TTL, and a lone runtime
  started again after a `kill -9` waits as long. A reload starts the new
  version from the snapshot the old one took as it stopped: the two no
  longer run at once. A unit's snapshots are kept under
  `<unit>/<holding>`, with where each stands in the object's metadata; the
  one that stands furthest on the stream decides of a start, and a holder
  that still holds its key deletes those that stand no further than the
  first it stores, so a unit that stands still, a timer's alone or one
  whose stream is quiet, keeps one. An object of a unit's name that holds
  no snapshot is left aside, and the log says so. When it restores none, a
  holder starts after the furthest point the unit reached on the stream:
  the furthest snapshot, and the furthest ack of its consumers. A holder
  that loses its lease while it runs leaves its consumer for the next one to
  read. A dead letter replays to the consumer that reads the unit now. A
  stateless unit shares its consumers, `detect_<name>` the first, as before; a
  unit edited to keep no more state starts them after the furthest point the
  unit reached. A runtime that runs a unit
  unleased deletes no consumer and no snapshot of a holding. A script that
  names a unit's consumer reads it from `/topology`. To upgrade, stop
  every runtime of an earlier release before the first upgraded one
  starts: an earlier release runs the unit on its durable, which an
  upgraded runtime deletes as it takes the key, and then reads the stream
  again from its start. A NATS user with a publish allow-list needs
  `$JS.API.CONSUMER.LIST.<stream>` on it (`$JS.API.CONSUMER.LIST.VEJAS`
  by default): a unit with state lists the stream's consumers at each
  start, and without it does not start, with why in `/topology`; a
  stateless unit then reads its durable alone, as before, and the log
  says so.
  An upgraded runtime keeps, in `VEJAS_DETECT_STATE`, the snapshot that
  the earlier release stored under the unit's name. To go back, stop every
  upgraded runtime first: a unit whose rule was not edited since goes on
  from it, and raises again, without ids, what came after it. A unit with
  state whose rule was edited since reads the stream again from its first
  message. Once you will not go back, `nats object rm VEJAS_DETECT_STATE
  detect:<name> -f` removes that snapshot.
- **A detect unit takes an event's time from its message's record time**
  (ADR-0044, step 6). The order is now: the message's `Vejas-Time` when
  `Vejas-Time-Source: field` says kafka-in read it from the field its
  `TIME_FIELD` names; the payload's time fields; the message's `Vejas-Time`,
  its record's time; the arrival time. A backlog of events with no time
  field, read after an outage or from `earliest`, keeps its order and
  spacing, which its arrival times would squeeze into a few seconds. A time
  read from a field now wins over a payload's `@timestamp`. A payload whose
  time fields hold no time in an accepted form takes the record's time,
  unmarked, and the new loss kind `times_unreadable_replaced` counts it on
  `/metrics`, in `/topology`, on the log and in the `losses` event. A
  `Vejas-Time` that is not an integer, a record's time below 0 and a time
  outside the years 1677 to 2262 count as none, and never fail a message.
  The headers are stored with the message, so a replay gives the same
  alerts. A flow cannot set `Vejas-Time-Source`; whatever publishes on the
  bus directly can. A detect's own alerts carry no `Vejas-Time`. The
  connector crate's `envelope::time_of` reads the two headers for the
  envelope and the detect alike. `e2e/detect-record-time.sh` runs it on the
  bus.
- **The Varpulis engine moves from ea82701 to 534fc96** (varpulis #342):
  `Program::feed_json_with_time` and the loss kind
  `times_unreadable_replaced`. A program it loaded before still loads, and
  without a time from the host it judges as before.
- **The `kafka_source` recipe is a manifest on `kafka-in`, certified
  against a real broker** (ADR-0044, §7). It logs in with SCRAM-SHA-256
  over TLS. Its `broker.sh` runs one Apache Kafka node, its `dataflow.sh`
  writes one record and waits for it on the bus, and the admission
  requires a green probe first. Its stated exception goes, and the kcat
  source example left the catalog for the Kerberos route.
- **The `kafka_sink` recipe is a manifest on `kafka-out`, certified against
  a real broker** (ADR-0044, step 5). It logs in with SCRAM-SHA-256 over
  TLS. Its `broker.sh` makes the topic on one Apache Kafka node, and its
  `dataflow.sh` sends one bus message and reads the record back from the
  topic: the key, the value and `Vejas-Emit-Id`. Its stated exception goes,
  and no kcat recipe is left in the catalog. The kcat sink joins the
  Kerberos route in `docs/examples/kafka-kerberos`, behind `kcat-sink.sh`,
  which refuses an empty body and a body with a line break: kcat would
  write no record for the first and one record a line for the second, and
  exit 0 for both. Its command sets `partitioner=murmur2_random`, which puts
  a key where the Java client and `kafka-out` put it, and `e2e/kafka.sh`
  phase 11 runs it. Ubuntu's kcat 1.7.1, with librdkafka 2.3.0, failed a
  SCRAM-SHA-256 login to Apache Kafka 4.4.0 that `kafka-in` and `kafka-out`
  passed, so SCRAM goes through `kafka-out`. ADR-0022 is superseded by
  ADR-0044, except for Kerberos.
- **Breaking: the Varpulis engine moves from 9d53204 to ea82701**
  (varpulis #338 to #341). A detect that loaded may now be refused at load,
  and one that runs may give other results. Run `vejas-runtime vpl-check`
  on each detect before upgrading: what it refuses no longer starts. Vejas's
  own detects, those of the book and those of the e2e suites give the
  verdict they gave.
  - New refusals, at load and in `vpl-check`:
    - E048: an output field named `timestamp`. An output carries the
      event's time under `timestamp`, so `.emit(timestamp: a.ts)` published
      the event's time and dropped `a.ts`. Name the field otherwise,
      `event_time` for example. `.select(timestamp)` reads the event's
      time: leave it out of the list.
    - E049: two fields of one output with one name, `.emit(y: x, y: 7)`,
      which kept the last. The refusal gives the place of both.
    - E048 and E049 hold in `.emit()`, `.emit as T()`, an `emit`
      statement, `.select()` and `.aggregate()`. `event_type:` is not
      refused: it names the type the output is published with (see the
      fix below).
    - `if`, `then` and `else` are keywords. In a function body,
      `if amount > 10000.0 then return true` was read as separate
      statements, so the function returned true on every call. It is
      refused, with a hint. A field named `if`, `then` or `else` is read
      between backticks, and `.emit()` takes such a name between
      backticks, `` .emit(`else`: x) ``. An event field, an aggregate or a
      map key without quotes can no longer be named so.
    - A `.log()` at the end of a step's or a source's `where`, on its
      line, `-> B where v > a.v.log()`: the step tested `v > a.v` and
      `.log()` logged the stream. Write `log(a.v)` for the function, or
      `.log()` on a line of its own for the operator.
    - A duration literal past 292 years, `106752d`, is a parse error. It
      had a value.
  - Results that change:
    - A window size given by a constant whose name starts with `session`,
      `.window(session_len)`, made a session window of that gap and
      dropped a `sliding:` after it. It is the window of that size, with
      its `sliding:`. A session window is `.window(session: d)`.
    - A partitioned session window drops, and counts in `late_events`, an
      event out of order that its key's sessions are past: one within the
      gap of a session the key already gave, or one stamped more than two
      gaps before the clock at which the key's session opened. A chain of
      such events joined a session in silence. Without `.partition_by()`
      nothing changes.
    - A comment glued between the words of `not in` or `is not`,
      `k not/* deny */in ["u", "v"]`, made the test `==`. It is the test
      written.
    - A refused detect's message carries its hint on a second line. The
      engine's diagnostics had theirs already, and a parse error gave its
      message alone. The log writes the hint on the line under the unit's;
      `/topology` (`last_error`), `vejas_vpl_check` (`error`) and
      `vpl-check` (stderr) keep it after a newline.
  - Fixed: an output's `event_type` is published once, with the field's
    value. An `.emit()` that names an `event_type` field was published
    with two `event_type` keys, the stream's name and then the field: a
    reader that keeps the first key saw the stream's name, and a strict
    reader refused the alert. The demo's two detects do so,
    `e2e/detect-demo/detect-demo-root/detects/lateral_movement.vpl`
    (`KillChainAlert`) and `sigma_psexec.vpl` (`SigmaAlert`). The payload
    now has one `event_type`, first, with the field's value as written, or
    the stream's name when the emit names none. `e2e/detect-demo/run.sh`
    checks the bytes of each alert for it.
  - The engine's CHANGELOG lists the other changes.
- **Breaking: the Varpulis engine moves from 98183c7 to 9d53204**
  (varpulis #332 to #337). A detect that loaded may now be refused at load,
  and one that runs may give or count other results. Run
  `vejas-runtime vpl-check` on each detect before upgrading: what it
  refuses no longer starts, and each refusal names its code and the form to
  write instead. Vejas's own detects, those of the book and those of the
  e2e suites load and run as before.
  - New refusals, at load and in `vpl-check`:
    - E064: `x == null` and `x != null`. For an event without `x` they had
      no value, and a `.where()` dropped the event. Write `x is null` and
      `x is not null`, which hold as written. E063: `is` with anything but
      `null` on its right.
    - E062: an operation on literals that has no value: a division by
      zero, `sum(x) / 0` in an `.aggregate()` included, an integer past 64
      bits, a shift by 64 places or more, a bit operator on a float, a
      duration plus a number.
    - E047: two aliases of one match, one of which is the other followed
      by `_` (`a` and `a_b`): the engine read their fields as one.
    - E020: `all A as b` on a stream with no `->`, which ran as a plain
      stream.
    - E024 on more streams: `.allowed_lateness()` on a stream that reads,
      in a later step or a `.not()`, what another stream emits, where it
      dropped nothing.
    - A timestamp literal that is not a time (`@2026-02-31` was 3 March)
      is a parse error. A `.forecast()` argument the engine cannot read,
      a `max_depth` above 32 among them, is refused (E061, E081).
  - Results that change:
    - `sum(x)` over no number is `null`, as `avg`, `min` and `max` are. It
      was 0.0, so `.having(s < 1)` let such a window through, and now
      drops it. The numeric aggregates pass over an event without `x`, or
      with `x` null, and skip one where `x` is not a number, counted in
      `values_left_out`.
    - A `.having()` whose condition has no value drops the window's result
      and counts it in `filters_without_value`. It dropped it uncounted.
    - Arithmetic between aggregates has no value on a division by zero, an
      integer past 64 bits or a side with no value: the field is left out
      of the result and counted in `values_left_out`. A division by zero
      gave 0 between integers and `null` between floats, and an integer
      past 64 bits wrapped. Between two integers `/` truncates, as it did:
      `count(x) / count()` is 0 or 1.
    - `first(x)` and `last(x)` over a NaN leave the field out and count
      it; they wrote `null`. An aggregate's expression calls the program's
      functions: `max(sq(x))` was `null` on every window.
    - Expressions take the value their docs describe. `x is null` holds
      when `x` is null or missing, the bit operators have a value, integer
      arithmetic past 64 bits has none, `in` and `contains()` compare as
      `==` does, `to_string()` and `join()` write a string without quotes,
      `to_string()` of a timestamp has no `@`, `len()` counts characters,
      and `if c then a else b` has no value when `c` is not `true` or
      `false`, where it took `else`. On a stream with no `->`, the
      source's alias names its event: `A as a .where(a.x > 5)` reads `x`.
  - The engine's CHANGELOG lists the other results that change.
- **A detect unit reports each kind of loss the engine counts**, nine with
  this engine. `values_left_out` is new: a field an `.emit()` or a
  `.select()` left out, or an event an aggregate skipped, because the
  expression had no value on it. It reaches `/metrics`, `/topology`, the
  log line and the `losses` event as the others do, and is counted, not
  said, as `filters_without_value` is: on a source that mixes event shapes
  both are the normal course. Vejas takes the kinds from the engine
  (`LossCounters::iter`), so a kind a later engine adds is reported, and
  said, with no change to Vejas.
- **A claim the sweep finds not applied stays so** (ADR-0045 point 8). The
  claim names where its change is written and the write of the flow's
  version its approval read. Before the sweep records "not applied", it
  writes the flow's version over that write itself, so that the approval's
  write, still on its way, is refused when it comes; it said "not applied"
  and the change could land after. A change written and replaced since is
  "found applied, replaced since", where it was "not applied". A version
  write is a compare-and-set on the key's last write, a delete marker's
  included. An approval's claim, a rejection, an expiry and the sweep's
  resolution write their intent to the audit before their write
  (`proposal-approving`, `proposal-rejecting`, `proposal-expiring`,
  `proposal-resolving`) and nothing when the audit refuses it, and a
  promote in a cluster too (`promote-intent`), which a rollback reads past.
  An approval whose intent the audit refuses leaves the proposal pending
  (503), where it failed it after claiming it. An approval's outcome is
  audited before it is recorded; when the audit refuses that record, the
  claim waits for the sweep, where a failure was recorded unaudited. The
  sweep names its fence in the audit before it writes it
  (`proposal-fencing`), the fence carries that name, and the resolution
  names it, also after a sweep that stopped past its fence. In a cluster a
  promote whose intent the audit refuses answers 503 (ADR-0018, amended).
  A rejection or a claim whose answer timed out says
  that it may land still (503), where it said the bus did not take it. A
  sweep that cannot read what it needs says so in the log. At start the
  runtime says when its clock is ahead of the bus's by 2 s or more, and when
  `VEJAS_PROPOSALS_MAX_AGE_SECS` is under 120.
- **Decisions on a proposal hold across instances** (ADR-0045 point 8).
  Every transition is a compare-and-set on the revision read: a submission
  creates its key and never replaces a record, and approve, reject and
  expiry each move a record from `pending`. Of two approvals of one
  proposal on two instances, one applies, once, and the other is refused
  with what the proposal became. An approval first claims the proposal,
  `approving`, then writes to the audit what it will apply
  (`proposal-approving`), then the change, then its outcome: `approved`, or
  `failed` with the reason when the write fails. When the audit refuses
  that first record, nothing is written: the proposal fails, and the
  approval answers 503. A write whose answer was lost is read back, and a
  write the bus refused says so, where it said the proposal had changed. A
  version write the bus did not answer within its timeout can land after:
  when its change does not run yet, the approval answers 503 and the
  proposal stays `approving`, where it failed with "nothing was written",
  and a promote in a cluster answers 503, where it answered 422. A
  claim lives ten minutes (`VEJAS_PROPOSALS_MAX_AGE_SECS` sets less): past
  that, a claim whose approval did not record its outcome, its instance
  stopped or its outcome refused, is resolved by what the file runs,
  `approved`, "found applied", or `failed`, "not applied", with an audit
  record (`proposal-resolved`), and nothing applies it again. The queue
  looks for such claims every 5 minutes by default. Approving writes a
  flow's version over the entry the change was read against, so of two
  proposals of one flow approved at once on two instances, one is written
  and the other fails; one read against a version the flow's supervisor
  evicted since fails with that reason. A promote in a cluster that is not
  governed writes over the entry it read too.
  An id carries 64 random bits, so two instances never give one id twice.
  `created_at` is the time the bus stamped on the record. A proposal of a
  kind this release does not know, made by a later release, expires with an
  audit record when it is listed or decided, or once it waited like any
  other, and the queue shows it by the fields every kind has.
- **Upgrade: the queue's bucket takes its bounds.** A runtime of this
  release updates the stream of `VEJAS_PROPOSALS` when it starts, with a
  `max_age` and a `max_bytes`, and keeps the records it holds; those whose
  last change is older than `max_age` leave it then. A bucket that holds
  more than its new `max_bytes` takes no write, a decision's included,
  until older records leave it: the runtime says so when it starts. Raise
  `VEJAS_PROPOSALS_MAX_BYTES` if that happens. In a cluster, upgrade every
  instance before deciding again: pause the agent and the decisions while
  the deploy rolls. An instance from before this release decides without a
  compare-and-set, leaves `GET /proposals` open and admits submissions
  without bounds ([clustering](docs/book/src/guides/clustering.md)).
- **Breaking: a pending proposal expires** once it waited half
  `VEJAS_PROPOSALS_MAX_AGE_SECS`, 3.5 days by default, with an audit record.
  It used to wait until it was decided or its baseline moved.
- **Breaking: a decided proposal leaves the queue**
  `VEJAS_PROPOSALS_MAX_AGE_SECS` after its last change, 7 days by default,
  at the first start of this release too. The audit keeps its decision.
- **Breaking: two new statuses, `approving` and `failed`**, in the queue,
  `GET /proposals`, `vejas_proposals` and the events. A client that knows
  `pending`, `approved`, `rejected` and `expired` only must take them.
- **Breaking: `vejas_propose` is refused** past
  `VEJAS_PROPOSALS_PENDING_MAX` proposals waiting, or when the bucket would
  keep too little room for the decisions, with the reason. It used to
  store every proposal.
- **Breaking, governed mode: `GET /proposals` takes a credential**,
  `VEJAS_TOKEN` (`Authorization: Bearer`) or the approval token
  (`X-Approval-Token`), and answers 401 without one. The panel sends the
  approval token it holds, and its review page asks for it; until the page
  holds it, the review badge shows a key in place of a count. The agent
  reads the queue with `vejas_proposals`, as before.
- **Breaking: `vx.proposals.events` no longer carries the proposal's
  record.** An event is `{transition, ts, id, kind, status, created_at,
  file, decided_at}`, never the payload, the evidence or the change: a
  notification flow reads the rest with `GET /proposals`. A failed approval
  emits `failed`.
- **Breaking: the audit takes the actor from `X-Vejas-Actor` only on a
  request that also carries `VEJAS_TOKEN`** (ADR-0045 point 6), the
  credential an auth proxy holds, on every route that records an actor.
  Without it, and on a runtime without `VEJAS_TOKEN`, the audit records the
  channel, `panel`: a name anyone could send is not recorded as who decided.
- **Breaking: in a cluster, a promoted version is what every reader of a
  flow gets** (ADR-0021, amended). An `api` or `tool` flow with a promoted
  version now runs it: its routes, its MCP tool and `vejas_run_flow` answer
  as the version says, and a route or a tool the version declares is the one
  served. The surface, the graph, the file, the shape and rules views, the
  preview, a replayed literal, time travel and the canary read it too.
  `GET /surface` and `GET /topology` say `version` and `waits`, and the panel
  shows "promoted" beside the flow's name. An instance that has not read the
  versions yet answers 503 with `Retry-After: 1` rather than serve its files.
  A flow whose start cannot read its version says so in `last_error` and
  tries again a second later. Without a cluster a promote writes the file,
  and the file runs. A version left from a time in a cluster goes on running,
  and is what is shown and edited, until its file changes, which evicts it at
  once. What to check
  before upgrading: the versions your cluster holds for `api` and `tool`
  flows. To have such a flow answer as its file says, promote the file's
  value again, or change the file through git.
- **Breaking: a rollback takes back one promote at a time** (ADR-0018,
  amended). A second rollback goes one step further back, and says when there
  is nothing before; to go forward again, promote the value. A key that a
  promote added is removed. A step that is undone already is passed over. A
  whole version approved in the queue is no step: approve the one before it.
  In a cluster, `POST /surface/rollback` and `vejas_rollback_literal` now
  work, and write a version.
- **Breaking: a rollback takes back a promote only while the flow holds what
  it wrote** (ADR-0018). When a deploy or an edit of the file changed the
  value since, `POST /surface/rollback` and `vejas_rollback_literal` say so
  and write nothing. Promote the value you want.
- **A change is checked as it will run, made one at a time, and recorded.**
  A file is checked as its unit would load it, as `vjs-check` does, before
  any door writes it, and at both ends of a proposal; an approval that the
  check refuses leaves the proposal pending, with the reason. Changes of one
  file run one at a time. `GET /file` and `vejas_read` give a `hash`;
  `/file/set` and `vejas_write_flow` take it as `baseline` and answer 409 when
  the file moved.
  Each write of a file or a secret leaves a record in the audit, and a
  rollback puts back no value recorded before a later write of the whole
  file. A test saved from an event takes a free number. `/provision` says
  which units `started` and which were `refused`, detects included. In a
  cluster, an instance whose file is not the one a proposal was made on
  neither expires nor applies it.
- **Breaking: the routes and tools that change something refuse a field they
  do not know** (`/file/set`, `/fixture/set`, `/provision`, `/secrets/set`,
  `/flows/new`, `/connectors/new`, the canary, time travel), and `n` must be a
  whole number above 0. Send only the fields the HTTP API page names. A change
  that would not load, such as a literal that makes an emit set what its sink
  cannot carry, is now refused (422) where it was written.
- **A promoted value lives through a deploy** (ADR-0021, amended). In a
  cluster, a version made from another file than an instance's waits for ten
  minutes before the instance evicts it; without a cluster it is evicted at
  once. A flow's start leaves it. `GET /evictions` names the instance.
- **A version promoted in a cluster before this release stops running at
  the upgrade** (ADR-0021, amended). A version's key came from its flow's
  name and is now the flow's file path, hashed. The version watch evicts
  each entry under an old key once, with an audit record
  (`overlay-evicted`, reason `changeover`) and a line at `GET /evictions`,
  and the flow runs its file. The content stays in `VEJAS_VERSIONS`
  history: promote it again once every instance runs this release, and
  promote nothing while both releases run.
- **A proposal no longer takes a file that declares a driver, in any mode**
  (ADR-0024, amended): a connector's manifest, or an answering service such
  as an `http-rpc` one (ADR-0032). Change it in the repository. A driver
  decides what a unit reaches and with which credentials, and a `version`
  whose candidate declares one is refused too. Outside a cluster a proposal
  used to take both, and approving it rewrote the file. A pending proposal
  the rules now refuse expires, with an audit record (`proposal-expired`,
  with `refused`).
- **`envelope` is the runtime's name in a bus flow** (ADR-0042): a flow
  that read an event field named `envelope` as a bare variable now reads its
  message's key, headers, time and id there, and reads the field as
  `event.envelope`. In `vejas-connector`, `to_dlq` and `emit_to_dlq` take
  the envelope a letter keeps, and the reader `hydrate_recent_with` is given
  takes the message's envelope beside its payload.
- **A public runtime's trace record keeps no text an event made**
  (`VEJAS_PUBLIC`, ADR-0041): no payload or answer whatever
  `VEJAS_TRACES_PAYLOADS` says (said at start); an error as its kind only
  (`HTTP 503`, `timed out`, `failed`); a subject as the code declares it, or
  the wildcard it falls under, or `<computed>`; text attributes only when the
  runtime writes them from its own state. A search there finds a trace by
  its id, a flow or a declared subject, never by a value in the data. The
  record goes to a stream of its own, `VEJAS_TRACES_PUBLIC`, and a public
  runtime never reads `VEJAS_TRACES`, so hops a private runtime wrote on the
  same store stay out of it; it shows only hops its own renderer marked.
- **A public runtime refuses HEAD**, as it serves none: it used to pass the
  gate on a listed read and answer 404 after it.
- A unit test reads every path `main.rs` routes on (match arms, `==`,
  `strip_prefix`, `starts_with`) and checks the gate refuses each one the
  allowlist does not name, so `cargo test` catches a new route as the e2e
  suite does. The public guide says what the proxy must do about slow
  clients.
- **The Varpulis engine moves from edee746 to 98183c7** (varpulis #311
  to #331). What changes for a detect unit:
  - Its load gives the verdict `vpl-check` gives. The load skipped the
    engine's validator, so a detect that `vpl-check` refused could still
    load and run otherwise than written, `.distinct()`, `.limit()`,
    `.first()` and `.order_by()` among them (E090). It now stops at load
    and says why. Run `vejas-runtime vpl-check` on each detect before
    upgrading: what it refuses no longer starts.
  - New refusals, at load and in `vpl-check`:
    - E023: an operator that computes after `.emit()` (`.where()`,
      `.window()`, `.aggregate()`, a second `.emit()`), which acted on
      nothing the stream outputs, and `.partition_by()` after `.emit()` on
      a stream without a sequence, which counted every key together;
    - E024: `.allowed_lateness()` on a stream that reads another stream,
      which was never applied;
    - E045: a closure that nothing ends, `A -> all B` without `.within()`,
      whose runs stayed open until the run cap dropped new ones;
    - E046: `first(b.x)` or `last(b.x)` after the last step, which had no
      value (write `first(b).x`);
    - E090: `.trend_aggregate()`, whose count was not the one its tutorial
      describes.
  - An alert's `timestamp` is the later of the time its pattern completed
    and the latest event it holds. It was the time the pattern completed,
    which could be before its last event.
  - A time window files an event where its time puts it, and drops one
    that comes after its window gave its result, counted in `late_events`.
    A late event went into the window open when it came, or for a session
    window into the open session or a session of its own.
  - An event's time is also read from `timestamp` in RFC 3339, `UtcTime`
    and `TimeCreated`. One whose time fields hold no time in an accepted
    form goes at the latest time the unit has read, where it went at its
    arrival, and the alert it raises carries `@time_unreadable: true`.
  - The engine's CHANGELOG lists the other results that change, in
    patterns and in windows.
- **A detect unit reports eight loss kinds**, four more than before, on
  `/metrics`, under `losses` in `/topology`, and said on the log and as a
  `losses` event: `calls_cut` (an evaluation cut at the function call
  depth limit), `times_unreadable` (an event with no usable time),
  `late_events` (an event dropped for coming late) and `streams_reset` (a
  stream that started again without what it held, when a start drops a
  snapshot of another version of the program). The log line names each
  kind lost, with its total.
- **`vpl-check` and `vejas_vpl_check` give the engine's warnings**, which
  they dropped. `vpl-check` writes each on stderr before its `ok`, and
  `vejas_vpl_check` returns them in `warnings`. The CI check of every
  `.vpl` in the repo fails on a warning as on a refusal.
- **The Varpulis engine moves from 9f11a92 to edee746** (varpulis #309,
  #310). A `NOT` between two steps now works: in `A -> NOT B -> C` the C
  that comes next closes the absence, and a B before it ends the sequence
  without a match. A pattern that starts with `NOT` is refused (E038).
  `e2e/detect/run.sh` D13 checks it on the bus. When one event takes two
  alternatives of an `or` at once, the one that loses the tie no longer
  survives through the engine's index and matches too
  (`A -> ((C -> D) or D) -> E`: one match, not two). A snapshot keeps when
  each sequence started to the nanosecond, so a run cap evicts the same
  sequence before and after a restart; a snapshot taken by 9f11a92 has no
  such field and restores as before (a unit test restores one).
- **The Varpulis engine moves from b09ff7e to 9f11a92** (varpulis #307):
  `timer()` runs in the embedded engine when the host names a clock. Without
  one it is still refused (E102), and so is a period or `initial_delay` that
  is not a duration literal, or a zero period, whatever the clock. A
  snapshot carries the timers' schedule; one taken before has none, and the
  timers start fresh.
- **The Varpulis engine moves from 0d1c7b0 to b09ff7e** (varpulis #306).
  A partitioned detect (`.partition_by`) now gets the index the
  non-partitioned ones got in 6d40466, one per partition: a partition with
  8 sequences waiting or more looks up the ones an event can advance
  instead of visiting each, and goes back to visiting them under 4. A
  partition of one or two sequences, the usual `partition_by id` shape,
  never builds one. Behaviour change: the matches one event completes in a
  partition now come out in the order their sequences opened, and so do
  those a deadline confirms (a negated step). They used to come out in the
  order of the partition's run list, which removals reshuffled. When one
  event completes several sequences, a `.limit()`, `.distinct()` or count
  window after the pattern can keep different matches than before. Nothing
  in the suites depended on the old order.
- **The Varpulis engine moves from 6d40466 to 0d1c7b0.** Besides `and` and
  `or`: a pattern that one event completes emits its match at once, where
  it used to wait for the unit's next event. A named pattern the engine
  cannot compile is a load error, where it used to be dropped with a log
  line. `A -> all B -> NOT C` and `A -> all B -> all C` now emit; they used
  to emit nothing. An event whose type none of a waiting sequence's next
  steps takes now passes that sequence by without advancing it, which is
  cheaper when many are open (under `.strict()` it still ends it).
- **The Varpulis engine moves from 1cb201b to 6d40466.** It refuses at load,
  with codes E100 to E104, what it used to ignore with a warning or in
  silence: `import`, `context`, a `timer()` source, `.enrich()` and
  `.alert(webhook: ...)`. A detect unit that used one stops at load and says
  why. It also carries the dependency security updates of that range, and
  a predicate index: once a pattern has 8 sequences waiting or more, an
  event looks up the sequences it can advance instead of visiting each one,
  so a correlation with many open sequences no longer slows down with their
  number. It applies without `.partition_by`, without a negation spanning
  the pattern, and to equality, order and range conditions. The matches one
  event completes are now emitted in the order their sequences opened.

### Fixed
- **A `kafka-in` offset names the Kafka log it belongs to** (ADR-0044,
  point 2): the cluster's id and the topic's id, in a header of the commit.
  The value stays the bare number, and a value written without the header,
  by hand or by an earlier build, is read on from. A topic deleted and
  made again is read from its earliest record; when `BROKERS` names another
  cluster, the unit takes a first start there, by `START`. Either is the
  event `log_changed`. The vendored Kafka client asks for metadata up to
  version 12.
- **A value in `VEJAS_OFFSETS` that is no offset holds its
  partition.** It is said in `last_error` with its key. A value set by hand
  is a whole number of 0 or more (`nats kv put`), spaces around it apart.
- **`kafka-in` commits what a stream stored, and nothing else.** A
  unit whose `SUBJECT` no stream stores holds its partitions and says why:
  give the subject to a stream. The runtime's stream and the unit's buckets
  are made again when they are gone. A unit that was running when its offsets
  were lost goes on where it was under `START=latest`.
- **A record that fits the bus only without its headers** goes without them,
  and its hop names them.
- **The `vejas_kafka_*` counts of a unit are those of its run**: they start
  from 0 when the unit starts again, the refused logins apart.
- **`kafka-in` takes a record with a null header** and one with a header name
  that is not UTF-8 text. The null header goes on the bus with an empty value,
  the name that is no text stays in Kafka, and the record's hop names either.
- **A Kafka broker given by an IPv6 address is reached over TLS**: the
  server's name is the address without its port and its brackets.
- **The Kafka client finds a partition's leader again.** A leader it has
  cached is dropped when the entry names none, or when the broker it names
  leads no more, so that `kafka-in` reads and `kafka-out` writes once the
  partition has a leader, without a restart.
- **A `kafka-in` unit says which partition it cannot read**: after 10 s, its
  `last_error` names the partition and the client's reason, until it is read.
- **Secrets set at once on the file store are all kept, and the file stays
  whole.** A set on the file store (`VEJAS_SECRETS_FILE`), from the panel,
  `POST /secrets/set` or `vejas_set_secret`, holds a lock beside the file,
  `<file>.lock` (0600), from its read of the file to its write: sets that
  reach the file through its directory take turns, in one process or in
  several, and each keeps what the others set. It writes the new text to a
  file of its own beside the file, syncs it, renames it over the file and
  syncs the directory. A get reads the file whole. Where the file cannot be
  renamed over (a single-file bind mount), the set takes the file itself,
  reads it again and writes it in place: containers that each mount the file
  take turns on it, a get waits for the write and its sync, and the set for
  the gets under way. In one runtime, the gets that come after the set wait
  behind it, on a turn the runtime keeps for each secrets file, so a steady
  stream of gets holds no set back there; between runtimes that mount the
  same file, a stream of gets in one can hold back a set in another, and the
  gets that come after the set there. Once the file is renamed in or written
  in place, the set stands: when the directory, or the file written in
  place, cannot be synced after it, the set is answered 200 with a `note`
  that says so, the runtime logs it, and, as after any set, the units that
  read the secret restart and a rotation asked for it is cleared. A file
  that does not parse is left as it is: the set is answered 422, and a get
  fails, each naming the file and why. A set that cannot make or take the
  lock, in a directory it cannot write in for one, writes nothing and says
  so. A set passes over a name for its file of its own that a file an
  earlier process with the same number left has taken, and the store removes
  the files such a process left at its first set. Building the runtime takes
  Rust 1.91 or later, which `rust-version` says. `e2e/secrets-file.sh`
  checks it, and a test that CI runs in a release build checks the turn.
- **One reload runs at a time, and one supervisor reads a durable consumer
  at a time.** A reload asked while another runs, by the API, an MCP call
  or the control channel, waits for it, and the reloads asked meanwhile
  then run as one: each caller gets the answer of a reload that started
  after its request. The restart of one unit, after a promoted version or a
  secret set again, takes its turn with the reloads. A reload waits on no
  run: it stops the runs it replaces, starts the units and answers. A unit
  started takes nothing until every run stopped before it that reads its
  durable consumer has ended, its own and that of a unit whose file was
  renamed to its name, however long that run lasts. Until then `/topology`
  and the panel say `waiting`, "the run it replaces has not ended", with
  since when, and the log says so after a second, then every 5 minutes. A
  detect unit's reader stops pulling, and is waited for, before its run
  ends. A unit waiting on its backoff after a failure stops at once. A
  command of the control channel that fails, a reload among them, is
  answered `ok: false` with why. `e2e/reload-serial.sh` checks it.
- **A promoted version runs at once on the instance that wrote it.** Its
  flow starts again as the version is written, or as a rollback takes it
  away, and once for each change; the other instances start theirs when
  their watch of the versions says it. An eviction whose record the audit
  does not take is said by a line of the log.
- **A request of the panel and API server that fails ends that request
  alone.** Whatever stops the handling of one request, an MCP call, an
  `api` flow's run and a shown run (time travel, replay, preview)
  included, answers 500 when it was not answered yet, counts in
  `vejas_http_requests_failed_total`, and has one line in the log: its
  method, its path without the query, and where its handling stopped.
  What it held is given back: its slots, the marks its run held while
  its emits waited (the next request with the same key runs), and the
  runtime's locks, which every reader takes as a stopped holder left them.
  Once its emits are stored, its marks are written, or held for their
  window, so that the request sent again reads as seen.
  A canary whose runs stop on an error ends, with the reason in its status.
- **A raw snappy length header is read as the reference decoder reads it.**
  `kafka-in` reads the records of a batch compressed with snappy from after
  the bytes its length header takes in the input, redundant continuation
  bytes included, as other consumers of the topic read them. The vendored
  client's patch is in `third_party/rskafka/PATCHES.md`.
- **A `TE` header whose weights are not numbers is ignored.** A `q` that is
  not a finite number counts as 1, as one that does not parse, and the
  codings are sorted in a total order: the response is written as without
  the header.
- **The IBM MQ source publishes each message whole.** A message longer than
  the source's read buffer stays on the queue, and is read again with a
  buffer of its length, up to the largest message the bus takes; the first
  buffer is within that limit too. A message the bus never takes, past the
  server's limit or the stream's, holds the source: the message stays on
  the queue, the source takes no more messages, and it says why in one log
  line and in a `held` event on `<root>.flow.events`, with the message's
  length and the reason. A reload of the bridge (`SIGHUP`) resumes the
  source, with a `resumed` event: it connects to the bus again, which reads
  the server's limit as it is now, so a raised `max_payload` lets the
  message through, and it holds again if the bus still does not take it; a
  stop while it holds publishes `stopped`. In `vejas-connector`, a bus of
  its own (`bus::connect_own`) closes its connection once nothing holds it,
  so a source that connects again keeps one connection.
- **The masks know every secret of the workspace before the runtime shows
  anything.** Each reference a file or a running version names is read at the
  start and after a reload, waited for 2 s at most. Until each has had an
  answer (a value, or that there is none), `/dlq`, `/events`, `/traces`, time
  travel, a preview, a replayed literal, the canary, "save as a test" and
  their MCP tools answer `503`. A path that the token may not read, while it
  reads others, holds nothing up: what it holds was given to no run of this
  process, and the log and the Secrets page name it. The runtime's own
  credentials are masked too: its tokens, `VAULT_TOKEN`, the passwords of the
  bus, AMQP and MQ, the key of `SLACK_WEBHOOK_URL` and the exporter's key. A
  trace is masked again as it is read. A dead letter keeps in `masked` the
  places of its payload that held a secret, and what is there is taken out of
  what is shown, after a rotation too. Its headers and key are masked with the
  values known when they are shown, and a letter replayed after a rotation and
  a restart runs again as its message was, so its new run, its trace and a
  letter it may leave show the former value. A runtime credential that is a
  plain word (`root`, `nats`) is taken out wherever that word stands alone:
  give it a value of its own. A cut text or an error that ends in the first
  word of a value (`write` of `write-…`) keeps that word. A text with `%XX`
  and another kind of escape is also read without its `%XX`.
- **The masks take a short word or number out where it stands alone.** A
  value the store handed out that is fewer than 12 characters of letters of
  one case (a capital first or not) or of digits alone, such as `user` or
  `5432`, is taken out where no letter or digit of any alphabet touches it (a
  terminal's colour code and an option's letter, `-p`, are no part of it),
  from a number of JSON only when the number is that value, and never from an
  object key, a subject or a unit's name. Every other value is taken out
  wherever it appears.
- **A value that holds escapes is also looked for with them read**: a
  credential with a `%`, a `\`, an `&` or a space is found with its escapes of
  JSON, of a URL and of XML read, and with `+` for its spaces.
- **A value with white space at its ends is found without it**, as `trim()`
  leaves it, in a `base64()` of it too.
- **A bare `<secret>` is read as the masks' own mark** when nothing closes it,
  the text was not cut, no element stands in the text, and what follows the
  tag does not read as the rest of a value. A reason that quotes the mark is
  then shown whole.
- **An `api` request's path is recorded without the parameters that are
  credentials**: a parameter named as one (`{token}`, `{api_key}`) is
  `<masked>` in `request.path`, as it is in `request.params`, and so is one
  that the masks take out of the parameters.
- **The audit's records go through the masks**: the values a promote and a
  rollback name, and the texts of a proposal. `masked` says which of
  `before` and `after` were not kept, and a rollback to a value that was not
  kept writes nothing and says to set it by hand. The version before does
  not read `masked`: after going back to it, set such a literal by hand, do
  not roll it back.
- **The log, a letter's error and an answer are masked as the trace record
  is.** Every line of the runtime's log goes through the masks. A dead letter
  keeps its `last_error` masked, 4 KB at most, and its payload whole. An
  answer that says an error is masked; what an `api` flow answers with
  `respond` is left as it is. `exec-source`, `exec-stream-source` and
  `exec-rpc` name their command by its first word and the count of the
  others. An error of a flow's code quotes a text only when it was read by a
  path that names no credential, and otherwise gives its size
  (`a text of 22 characters`, `a list of 3`). The audit keeps no value of a
  pair that names a credential when that value is promoted alone. On a public
  runtime a missing secret reads `a secret is not set`, and a page's code
  writes `secret("…")`. A few messages about tokens are worded anew.
- **Breaking: an `api` flow whose own code fails answers
  `500 {"error": "the flow failed", "trace_id": "…"}`**, and no more the
  text of its error. Read it on the log, in the unit's `last_error` or in the
  trace, which `trace_id` names. A caller that read the text reads the status.
- **A text past the masks' credential bound is masked to its end**,
  whatever its last value, in the dead letters, a time travel and the
  trace record alike.
- **The server keeps accepting connections when it runs out of file
  descriptors.** A connection it cannot set up is closed, an `accept()`
  error is retried after a wait that grows from 10 ms to 1 s, and the log
  says so at most once every 10 s, with how many since. At start the
  runtime raises its soft limit on open files to the hard one and says
  both. The commands of the exec drivers get the soft limit it started
  with from their shell, and start as before, without a fork of the
  runtime; the agent CLI gets it as it starts.
- **A request answered before its body came frees its handler at once.**
  What is left of the body is read on the connection's thread.
- **A connection whose peer address cannot be read is served**, without
  one.
- **No `Date` header when the clock is before 1970 or past 9999**, the
  years an HTTP date can hold.
- **A response whose writing stops on an error ends in an error** for the
  thread answering, and its connection closes.
- **A singleton runs again once its lease bucket is deleted** (ADR-0020).
  When `VEJAS_LEASES` was deleted while no instance held a singleton's
  key, every instance kept trying to take the key in the bucket that was
  gone, with nothing on its log, until it was started again. The instance
  that stands by now says the bucket is gone, makes it again, and takes
  the key: the singleton sources (interval, poll, exec, stream, MQTT), the
  IBM MQ and AMQP bridges, and detect units with state alike. A renewal
  that goes out past the holder's deadline now counts the lease lost
  whatever its answer.
- **Two units whose names give the same durable are not loaded.**
  `detect:pkg:x` and `detect:pkg_x` both read `detect_pkg_x`, as do two
  flows named so, and two sinks named `to-erp` and `to_erp`: each took part
  of the other's messages. Neither is loaded now when both read the bus, a
  flow with a `source`, a detect unit with a `.from()` or a sink;
  `/topology` lists each as `failed`, with why, and the log says it once. A
  flow not loaded serves no api route and no tool. A flow that only answers
  its api, a detect unit of timers alone, or a source, reads no durable, and
  runs as before.
- **A detect unit that starts without a snapshot to restore keeps its
  place in the stream.** A unit with state that has no snapshot of its
  version to restore (on its first start with a new version, or when its
  snapshot is dropped) starts empty at its ack floor, and takes a snapshot
  there. Since 0.8.0 that snapshot recorded stream sequence 0: the unit
  makes its consumer again at each start, and the server reads 0 as the ack
  floor of a consumer made at a start sequence until its first ack. A
  runtime that stopped before the unit's next snapshot then replayed the
  unit's subjects from the oldest message the stream keeps. The floor of
  such a consumer is now read as the sequence below where it starts, and
  the snapshot never stands below the consumer's start. After the bus
  stream is made again, a unit that restores a snapshot of the stream that
  was, which does not name its stream (see the next entry), now makes its
  consumer at the new stream's end, where the server started it anyway,
  and takes a snapshot there at once: its snapshots stand for the new
  stream's sequences. They stood for the old snapshot's sequence until the
  new stream passed it, and a runtime stopped meanwhile skipped, at its
  next start, the messages published while it was down.
- **A detect unit reads a bus stream made again from its first message.**
  A unit's snapshot now names the bus stream its sequence is of, by the
  time the server made the stream, which a stream deleted and made again
  under the same name does not share. When the stream was made again while
  the runtime was down, the unit keeps its state, reads the new stream from
  its first message, takes a snapshot of it at once, says so on its log and
  counts it in `streams_reset`. It resumed after the snapshot's sequence
  instead, or at the stream's end when the stream ended before it: the
  messages the new stream took while the runtime was down were skipped up
  to that sequence, and the log said only that the snapshot was restored.
  What the old stream held after the snapshot, if anything, is not read. A
  snapshot taken by 0.8.0 or earlier names no stream and resumes as before;
  the next snapshot names it.
- **On a bus of several servers, a detect unit with state goes on from where
  it stands whichever server leads the stream.** Two servers can give one
  stream two times at which it was made. A stream made before the last message
  that the unit took was stored, or that holds one as old, is the stream that
  stored it, whatever time a server gives.
- **On a bus of several servers, an emit or an alert whose stream has no
  leader for a moment is tried again until the stream has stored it.** A
  publish that no one answers, on a subject that a stream takes, leaves its
  batch unconfirmed: a flow and a detect take their messages again. For a
  detect no delivery counts against them. For a flow each such run counts, and
  a message whose fifth run is not confirmed is a dead letter, `its emits were
  never confirmed: …`, when the letter is stored. It is refused when the server, asked for that
  stream (`$JS.API.STREAM.INFO`), says that there is none or that it does not
  take the subject. A list of the streams that names one as missing keeps
  what was known of it; one never known, other than the runtime's own, is
  named once on the log.
- **A detect unit whose consumer is deleted while it runs starts again.**
  When its consumer was deleted, alone or with the bus stream, the unit
  stayed `running` with no error and read nothing more. The unit now ends
  its attempt and goes to `restarting`, `last_error` saying the consumer is
  gone. A unit with state first takes a snapshot at what it acked, so the
  next start makes its consumer again after it, or reads a stream made
  again from its first message, without losing the state it held. A
  consumer deleted while no pull waited on it is learned too: a pull that no
  consumer answers, which the server drops or answers with a 503 depending
  on its version, makes the unit ask whether the consumer is still there.
  A flow learns it the same way. A 503 alone no longer makes a consumer
  gone: only the server's word that it has no such consumer, or no such
  stream, does. A stateless unit, a flow and a sink make their consumer
  again from the stream's first message, so what the stream still holds is
  read again, and a sink sends again what it sent.
- **A project under a folder named `packages/`** is read as any other: the
  package of a file is what its path from the project's root says. For the
  command line it sets `VEJAS_ROOT`.
- **A relative `VEJAS_ROOT`** such as `./my-root` works from the panel and the
  API: each path the runtime shows is one it takes back.
- **The first file of a new folder** is written by `/file/set` and
  `vejas_write_flow`: `flows/`, `services/` or `connectors/`, at the root or
  in a package that is there.
- **A detect unit without state gives back at once what it did not feed.**
  At a clean stop, the messages it read and did not run go back to the bus, as
  a flow's do, and the next reader has them without the ack wait.
- **A detect unit takes its last snapshot as it stops.** A clean stop was
  to take a snapshot at what the unit acked, so that the next start would
  replay none of it. The unit's reader usually ended first, and the unit
  ended on "the consumer reader stopped" without it; a stop in the middle of
  a batch ended without it too. The next start replayed everything acked
  since the last snapshot on the cadence, and the alerts raised meanwhile
  were raised again. The unit now settles what it fed of the batch, takes
  the snapshot, and says it on its log, or why it took none. The runtime
  waits for these snapshots, `VEJAS_STOP_SECS` at most, and names each unit it did not
  wait for. While the connection to the bus is down, a unit takes none, and
  the stop stays prompt.
- **A message a detect unit's engine fails on twice is a dead letter, and
  the unit goes on** (ADR-0015, amendment D). When the engine failed on a
  message without returning an error, the unit started again on that same
  message, again and again, and the messages behind it waited. The unit now
  feeds it once more, alone, after the messages before it: their alerts are
  sent and they are acked, and a unit with state feeds the message again
  only once a snapshot stands for them. When that snapshot cannot be taken,
  because the store refuses it or the queue refuses the letter of an
  earlier message, the unit waits at the message, with status `waiting`
  and the reason in `last_error`, and tries again on its backoff, without
  a replay, so no alert is raised again meanwhile. A second failure on
  the message, in the same version of the program, makes it a dead letter
  in `VEJAS_DLQ`, with `attempts: 2` and its stream sequence; a unit with
  state takes a snapshot that stands for it, and the unit goes on with the
  next message. The restart after the first failure can raise again the
  alerts of the messages acked since the last snapshot, as any restart can;
  the restart after the second failure feeds none of them again. A
  snapshot the engine fails on twice as the unit restores it is left aside,
  and the unit reads its state again from the stream.
  `vejas_detect_panics_total` counts these failures. Each dead letter a
  detect unit writes for a message now carries a fixed `Nats-Msg-Id`, made
  of the unit, the version, and the message's stream, sequence and stored
  time; JetStream drops a second letter with that id inside the duplicate
  window of `VEJAS_DLQ`, 2 minutes by default. After a second failure, the
  snapshot or the ack that follows the letter keeps a restart from writing
  it again; the id covers a runtime that stops between the two and starts
  again within the window (for a unit without state, the restart and three
  ack waits must fit in it). A letter for a payload that is not an event,
  or for an engine error, waits for the snapshot cadence, as before. Until
  a snapshot stands for a letter, a unit with state keeps it in memory: a
  restart of the unit after another message failed writes no letter again,
  and feeds again only a message the engine took in. A runtime that stops
  before that snapshot and starts again after the window can write a letter
  a second time, which adds noise and loses nothing. `e2e/detect-poison.sh`
  runs a sequence, a filter, a restore, a store that refuses snapshots, a
  queue that refuses letters, two failing messages in a row and a bus
  stream made again through these cases, on a build with test faults (the
  `test-faults` feature) that CI makes for it alone. A build without debug
  assertions refuses the feature, and CI
  checks that the release build and the image hold none of its faults.
- **A message a flow fails on twice is a dead letter, and the flow goes
  on** (ADR-0015, amendment E). When a flow's run failed on a message
  without returning an error, the flow started again on that same message,
  again and again: the runs of its round were lost with it each time,
  their emits unsent and their messages unacked, and the messages behind it
  waited. The flow now starts again a second later and gives the message
  back, behind the runs of its round it had not settled, so that they come
  back at once, in order. It runs the message once more, alone, after the
  runs before it in its round are settled, their emits stored and their
  messages acked. A second failure on it, in the same version of the flow,
  makes it a dead letter in `VEJAS_DLQ`, with `attempts: 2` and its stream
  sequence, then an ack, and the flow goes on with the next message. A
  message is known by its stream sequence and the time the stream stored
  it, so a stream made again inherits no failure, and up to 16 failing
  messages are counted at a time, each on its own. The letter carries a
  fixed `Nats-Msg-Id`, as a detect unit's does, which names that time too.
  A letter the queue refuses is tried again after 1 s, then twice as late
  each time up to 30 s, and its run counts as failed once. Three such
  letters in a row, with no run passing since the first, stop the flow
  before a fourth: it holds that message, status `held`, until a reload, or
  a release (`POST /hold/release`) that makes it a dead letter. A detect
  unit waits at it until a reload. `vejas_breaker_trips_total` counts these
  stops. Each is announced as a hold for a system is: `held`, then
  `released` or `stopped`, on `<root>.flow.events`, with `service` null and
  `in_a_row`, and `vejas_flow_held{unit,service=""}` is 1 while it lasts.
  Each instance counts its own letters, so up to three per instance are
  written, and the messages behind a held one can run on another instance;
  when the instance that holds one stops, the next gives the message two
  tries of its own and makes it a dead letter if both fail.
  The flow keeps the messages in memory: a new version, a reload or
  a restart gives each two tries of its own. A message run again this way
  may repeat what its run did before the failure, its calls and what they
  wrote, as any redelivery may. `vejas_flow_panics_total` counts these
  failures. Other failures keep the backoff, which starts again at a second
  for a flow that ran a minute or more, and what the attempt took goes back
  to the bus a second after the failure. The detect units and the flows
  share the guard that keeps the messages, and a detect unit starts again
  after a second too. `e2e/flow-poison.sh` runs one failing message among
  five, a flow that fails on each of its messages, a reload between two
  failures, two failing messages at once, four in a row, a queue that
  refuses letters and a stream made again, on the build with test faults,
  in the same CI job as `e2e/detect-poison.sh`.
- **What waits near a limit of the stream is said, and what the stream lets
  go of before a unit was given it.** With a limit of age, messages or bytes,
  the runtime looks at the units' durable consumers. A message that has waited
  more than half of `VEJAS_STREAM_MAX_AGE_SECS` is said once; messages that
  went unread are said at once, then every ten minutes at most. Both are on
  the log and on `<root>.dlq.events` (`waiting`, `let_go`), in `/metrics`
  (`vejas_unit_oldest_waiting_seconds`, `vejas_unit_unread_let_go_total`) and
  in `/topology` (`waits_since`, `let_go`).
- **A dead letter that the queue refuses waits in hand, and the queue says
  how full it is** (ADR-0015, amendment G). A flow keeps the message of a
  refused letter in progress and goes on: it is not run again nor given to
  another instance, and the letters that wait are tried after 1, 2, 4 …
  30 s, in order; one refused for its size stops none of the others. It
  keeps 64 messages or 16 MB, then asks for no more. A stop gives them back.
  A letter is made to fit the server's limit, or the smaller `max_msg_size`
  of the queue's stream: large headers go before the payload is cut.
  `/metrics` has `vejas_dead_letter_queue_letters`, `_limit`,
  `_dropped_total` and `vejas_dead_letters_refused_total{unit}`, the
  topology has `dead_letters`, and `<root>.dlq.events` says `filling` at 80 %
  of the queue's bound and `dropped` when a full queue lost its oldest. A
  dead-letter event that could not be published is tried again, and a stop
  publishes those not yet due. `e2e/letters-owed.sh` runs a flow against a
  queue that refuses.
- **`vejas_dead_letter_queue_dropped_total` and the `dropped` event count
  the letters the queue dropped**: of those gone since the last look that
  this runtime did not take away, no more than the queue's limit in letters
  did not hold. With a limit in bytes, at nine tenths of it, they count all
  that went.
- **A flow runs the messages of a bus stream made again during one of its
  runs.** A flow acks without running a copy of a message it settled, one
  delivered again after its ack wait, and it knew those messages by stream
  sequence alone. When the stream and the flow's durable were deleted and
  made again while a run went on with no pull of the flow waiting, as
  another instance's start can make them, the flow read the new stream in
  the same attempt and acked unrun, with no log line, each new message at a
  sequence it had settled. It now knows them by stream sequence and the
  time the stream stored them, as it knows a failing message, and a detect
  unit keeps the messages it wrote as dead letters the same way.
  `e2e/flow-poison.sh` stands the runtime still for 2 s while the stream
  and the durable are made again: seven new messages, five of them at the
  sequences of messages settled before, run once each.
- **An exec unit's stop reaches its whole command.** `CMD` runs with
  `sh -c`, and dash, the `sh` of Debian and Ubuntu, runs the command as its
  child: the stop killed the shell alone, and the program, both sides of a
  pipeline among them, ran on. The shell now starts in a process group of
  its own, and every stop kills the group with SIGKILL, then reaps the
  shell: a reload that stops the unit, a restart after an error,
  `exec-rpc`'s probe, and the runtime's stop on SIGTERM or SIGINT, which
  also kills a command that an `exec-source` or an `exec-sink` waits on.
  The group's id is released only once the stop is done, so a kill never
  reaches another process. A `kill -9` of the runtime still leaves its
  commands running. `e2e/exec-stop.sh` checks a pipeline without `exec`
  after a reload, a SIGTERM and a SIGINT.
- **`kafka-in` dead-letters the batches it used to count lost, and a
  stopped partition says how to go on** (ADR-0044, amendment B, after the
  last review of #96). A batch the partition has no letter of now gets one
  from the offset fetched, even when it starts before that offset: after a
  restart, or with an offset inside a batch the process never met, those
  offsets were counted lost with no letter. The first batch of a response
  whose length field goes past the response holds the partition at that
  offset, dead-lettered once (the client sets it aside as `LengthPastEnd`):
  every fetch failed there, and the partition went from one instance to the
  next. A partition that cannot move past a batch ending its segment logs
  once a minute that it stopped, with its key in `VEJAS_OFFSETS` and the
  steps to go on, which the brokers page gives too. A frame shorter than any
  batch no longer has a letter saying its CRC failed, since it has none.
- **The HTTP reference gives `GET /preview?file=<path>`**, the route the
  runtime serves. It said `POST /preview`.
- **The panel's page no longer waits 30 s on some loads.** The HTTP
  server's pool queued a new connection whenever one of its threads waited,
  even a thread already woken for another connection. Of the six
  connections a browser opens at once, one or two then waited with no
  thread until a connection being served closed, at the 30 s timeout: some
  loads of the panel, about one in ten in a headless browser, showed
  nothing for 30 s. A connection now gets a thread of its own when no free
  one is left.
- **The trace view shows the code of a version promoted in a cluster.** It
  looked the version up under a key no promote wrote, so the steps of a
  promoted flow kept their line numbers without code.
- **Breaking: a view of a long trace is bounded.** `GET /traces/{id}` gives
  500 hops and 8 MB at most, `vejas_trace` 200 and 1 MB: those that failed,
  then the first and the last ones, with `hops_in_record`, `not_shown`,
  `failed`, and `read` when the reading stopped before the end (50 000 hops,
  five seconds). A client that needs every hop reads the stream.
- **A hop's time is its own.** A flow's or a detect unit's hop lasts as long
  as its run, and `vejas.confirmed_after_ms` says how long it then waited for
  its round's confirmation. A sink that sends in batches gives each message
  the time of its own request, in the record, in OTLP and in
  `vejas_event_duration_seconds`.
- **One event, one trace.** A message that comes without a `traceparent`
  takes its trace id from its stream and its sequence, so every reader and
  every delivery writes to one trace. `http-in` samples a request that its
  caller did not sample as the runtime's sampler says.
- **A held message has a hop** from the start of its hold, with
  `vejas.hold: true`, and its trace id is in the event ring and in the `hold`
  of `/topology`.
- **The trace record says what it does not keep.** A hop of more than 256 KB
  is cut and names what was left out in `cut`; a stream that cannot be made
  is said, and `/traces` answers 503; a batch whose last acknowledgement does
  not come counts its other records as kept.
- **A search of the trace record judges the whole event.** `ok`, `error` and
  `failed` of each event listed come from all its hops, `found` says how many
  events mention the text, and `cut` how many of the hops read keep only the
  start of their message, past which nothing is searched.
- **`GET /dlq` and `vejas_dlq` give `trace_id`** beside `traceparent`.
- **The memory of large messages goes back to the system** on Linux with
  glibc, once: ten seconds after the last message of 128 KB or more.
- **In governed mode a tool whose change no proposal makes says who makes
  it.** `vejas_new_flow`, `vejas_new_connector`, `vejas_provision`,
  `vejas_write_flow` and `vejas_set_secret` answered "submit a proposal",
  and a proposal cannot add a file, take a connector or set a secret. They
  now say that a human adds the file in the repository, or writes the
  secret in the secret store; `vejas_write_flow` also says that a flow's
  file that exists is proposed whole (`vejas_propose`, kind `version`).
- **A provisioning makes a new package whole, or not at all.** Its files are
  written in `packages/.<slug>.new`, which is then renamed to
  `packages/<slug>`. With `force`, a package that is there is written over
  file by file: the same request puts right one that was stopped in the
  middle.
- **A hold in the round after a flow's first call settles what ran before
  it** (ADR-0040). A flow that takes its messages in rounds turns to one at
  a time after the round of its first call, and the round after it was
  already asked for in rounds. A hold in that round neither settled the
  runs before the held message nor gave the rest back: their emits and
  acks waited on the hold, and the rest stayed in the flow's hands. A hold
  now settles and gives back in any round.
- **The MCP tools reference is what an agent reads.** Seven of its entries
  had drifted from the descriptions `tools/list` gives. The page now carries
  them word for word, and a unit test fails when they drift apart.

### Security
- **serde_json 1.0.151 → 1.0.157** in the runtime, the connector crate and
  the amqp, mq, salesforce and sap-rfc connectors, for RUSTSEC-2026-0650
  (parsing a `Value` from untrusted input can overflow the stack), -0649
  (a `RawValue` deserialized from a map skips JSON validation) and -0659
  (a `bool` map key can produce an error message that is not UTF-8). Each
  lockfile moves serde_json alone.
- **Breaking: a proposal takes at most 512 KiB of JSON, its evidence included.** One
  with 900 KiB of evidence was stored, and the queue's bucket had no bound
  of age or size. Past the bound `vejas_propose` is refused with the size
  of each part, and nothing is stored. A version's candidate counts in it,
  so a version of a flow takes a little less than 512 KiB, where a
  proposal took 1 MiB. A decision keeps the outcome or the
  reason it records on the proposal within 4 KiB, cut and said so, and the
  audit keeps it whole.
- **A value cut short is masked whole.** A text cut inside a longer one ends
  what it kept with `…`: an error that names a value did already, and now an
  excerpt of an answer in an error and a dry run's answer do too. Wherever
  such a cut ends in a value handed out, as it is or once its escapes are
  read, the masks take out the start of it, whenever the value was handed
  out. A dead letter's payload cut to fit the letter is masked as the start
  of a longer text, and ends with `…`, as one past 16 KiB did. The call a
  shown run could not make is masked as an error is.
- **A value masked in part before it was handed out is found.** A rule on
  names masks a credential's value up to where such a value ends, an `&`
  after `password=` or an `@` in a URL's user info, and a longer value kept
  the rest shown. A result kept before the value was handed out now finds
  it in that form when it is masked again, and masks it whole. A form that
  shows fewer than 4 bytes of the value, a mask and the `&` or line break
  the value ends with, is not looked for: texts that hold none of the
  value keep the byte after each mask. A value that holds more than three
  values handed out before it is found too: a text masked again is read
  again while a pass changes it, four times at most.
- **A span leaves the process masked as its record is.** The OTLP exporter
  sends a span's error cut to 1,024 characters, the cut marked with `…`,
  then masked as the trace record masks an error, and its text attributes
  masked as the record writes them, the subject included. On a public
  runtime it sends what the public record keeps: an error's kind, the
  subject as the code declares it, and no other text an event may have
  made. The exporter used to send both as they were.
- **Each call of the agent leaves a trace** (the review of ADR-0045 point
  7). Each call and each request on `VEJAS_AGENT_TOKEN`, a refused one
  included, leaves a line in the log, with the tool, the method or the
  route and what became of it, never an argument, and counts in
  `vejas_agent_calls_total{outcome}`: `served`, `door`, `rate`, `batch`,
  `closed` (a route other than `/mcp`), `slots` (the agent held its share
  of the request slots, or others held every slot) and `budget` (served,
  and a bound of its code or its runs stopped it). A refusal its rate does not bound writes 20
  lines a minute at most, then one line that says the next ones are
  counted only. An agent that probed the door used to leave no trace until
  it proposed something.
- **The agent's credential needs `VEJAS_TOKEN`.** Set without it, the
  runtime refuses to start: every route that writes was open, and the
  agent's credential confined nothing. The reference now says that outside
  governed mode it does on `/mcp` what `VEJAS_TOKEN` does. **Breaking:** a
  runtime started with `VEJAS_AGENT_TOKEN` alone must set `VEJAS_TOKEN`
  too.
- **No process the runtime starts reads its credentials from `/proc`.** On
  Linux the runtime makes itself not dumpable as it starts: its
  `/proc/<pid>/environ` and memory are root's, no process of its user
  attaches to it, and a crash leaves no core. A connector's command could
  read the three credentials from its parent's environment. In a container
  this holds as long as it has no `CAP_SYS_PTRACE`. A profiler attaches as
  root, or starts the runtime.
- **The `sap_*` tools reach the connector that runs the SAP bridge, and no
  other.** They take an `exec-rpc` connector whose `CMD` starts
  `vejas-sap-rfc`, and refuse with none or with several, saying why. They
  used to send their caller's text to the first `exec-rpc` connector found,
  whatever program it ran. **Breaking:** an `exec-rpc` connector that runs
  the bridge under another name is no longer reached.
- **A flow tool's name is what MCP clients take**: letters, digits, `_` and
  `-`, 64 characters at most. A file whose name gives another is no tool,
  and the start and a call of the name say why: a client may refuse such a
  name, and the whole server with it. Two names that differ only in case
  are one name, so neither is served. **Breaking:** a tool from a file
  named outside those characters must be renamed.
- **Each run has a budget, and the agent never takes the last request slot**
  (the review of ADR-0045 point 7). A run, live or shown, takes at most
  10,000,000 steps (an expression, a statement, a KiB allocated, or a KiB an
  operation walks where it is: a text that `len` or `==` reads, that `in`,
  `split` or `replace` searches, or that `trim`, `upper`, `lower` or
  `base64` reads, a list that `in` searches, a value written as JSON; a
  search and a change of case count what they cost, several KiB for one
  where it reads back or goes through the tables of Unicode), holds at most
  256 MiB at once with the JSON of its emits, builds no value past 16 MiB, a
  text, a list or a doc, nor sends one past it as the JSON of an emit or a
  response, nests a list or a doc at most 128 levels, and takes at most 512
  KiB of stack. A value is measured before it is built, since a process
  aborts on an allocation that fails: a text doubled in a loop used to grow
  until one failed. A read copies only the
  value it keeps, and `x = x + [..]` grows the list or the text in `x` where
  it is: a batch flow that reads `event.currency` in its loop over 10,000
  lines, or builds its list line by line, takes steps in proportion to its
  lines. A run past its budget fails with an error that names it, a `catch`
  does not take that error, and a live run takes the path of any run that
  fails. The runs of one call share 10,000,000 steps, and its results show
  64 MiB of JSON at most. The canaries keep 64 MiB of results between them:
  when room is needed, a stopped canary's results go first, oldest first,
  and a canary's status counts its results let go (`dropped`). The results
  of a call and those of the canaries are kept as their JSON text, masked
  when they are made, so that 64 MiB bounds what they hold: a shown run's
  emits go into its result without a copy, and a status is written from the
  texts kept. A result kept before a store handed out a value it holds is
  masked again when it is shown, outside the canaries' lock, and the
  canaries' results stay within their 64 MiB when it comes out longer. A
  value handed out later that holds one masked before goes whole. A result
  that cannot be read back to be masked again is withheld, its brief in its
  place, and an answer is measured again once its results are masked again:
  past 64 MiB, the results past it are shown by their briefs. The agent's
  requests in flight are at most `VEJAS_AGENT_INFLIGHT`, 2 by default, since
  each may hold a run's memory, and never `VEJAS_HTTP_MAX_INFLIGHT` less
  one, so that one slot stays for a request that is not the agent's; past
  that, the agent gets `429` with the reason. A value of
  `VEJAS_AGENT_INFLIGHT` outside 1 to `VEJAS_HTTP_MAX_INFLIGHT` stops the
  start. Two slow calls of the agent used to take both slots of a runtime
  set to two, and a person's approval got `503`. A call runs to its end when
  its client goes away. `e2e/run-budget.sh` checks each rule under a memory
  limit.
- **Breaking: the recent events, a time travel and a review keep a bounded
  number of bytes.** The rings behind `GET /events` hold 4 MiB a unit and
  32 MiB in all, with the 50 events a unit as before:
  `VEJAS_EVENTS_MAX_BYTES` sets the total, a unit has an eighth of it. An
  event of more than 256 KiB is not kept: a literal's replay and a golden
  case read it on the stream, and say `event 1234 is no longer on the stream`
  when it is not there. A time travel and a literal's replay take one event at
  a time and give their runs 30 s together (`stopped` says how many events
  were compared of how many). Past the room of their results they list no
  more, and answer `differences_shown` and `differences`. A proposal is
  refused when its values have more than 4 MiB of paths, or one path of more
  than 4 KiB: change such a file in the repository. A panic as one hop's
  trace record or span is written loses that hop alone, counted under
  `reason="render_failed"`. A search of the trace record takes a time that
  grows with what it reads, not with the length of what it looks for.
- **A run pays for all that it does, and has a time.** A field read on a
  list and a variable's name count in a run's steps, and so do the settings
  of a declared service, which run on the budget of the run that invokes it;
  a declaration that does not load is read once, as one that does. A live
  run has `VEJAS_RUN_SECS`, 300 by default for a flow on the bus and 60 at
  most for an `api` route. The run is not cut at that time: its next
  `invoke`, `seen`, `remember` or `secret` calls nothing and the run fails
  there, as a failure that a later try may change. A call that is out is not
  cut either, its own `TIMEOUT_MS` bounds it.
  What the runs of the process hold together is bounded by
  `VEJAS_RUNS_MAX_BYTES`, 1 GiB by default: past it, the run that asks for
  more stops. An `api` route, a preview, `vejas_run_flow`, a replay, a time
  travel and a tool answer `503` with `Retry-After: 1`, and nothing is
  compared; a canary leaves the event out and counts it with
  `not_recorded`; a flow's message comes back a second later, then less and
  less often, 30 s apart at most, with no try counted, and the calls that
  the run had made are made again; a release of a held message waits for
  room. A run that holds more than the bound by itself fails as one past its
  budget. `vejas_runs_held_bytes` gives what the runs hold, and
  `vejas_runs_refused_total` counts the refusals. A step of `/shape` no
  longer takes in the constants written on the lines after it.
  **Breaking:** a run that has taken longer than its time fails at its next
  `invoke`, `seen`, `remember` or `secret`: give a flow that needs more a
  larger `VEJAS_RUN_SECS`.
- **At most two canaries run at once** (the review of ADR-0045 point 7). A
  canary runs its candidate on each message of its flow, in a thread of its
  own, after the call that started it has ended: the agent's requests in
  flight did not bound it, and canaries on twelve flows could each hold a
  run's memory at once. `VEJAS_CANARIES` sets how many run at once, whoever
  starts them, 2 by default, a whole number from 1 to 64; any other value
  stops the start. Past it a start is refused with the reason, `429` on the
  panel's route, and nothing waits; the agent's trace says `slots`. A canary
  stopped gives its place back once its current run ends. A canary whose
  thread held more than 16 MiB gives the memory its runs freed back to the
  system when it ends, and a flow thread that allocates at that moment can
  wait for it, some tens of ms for each 256 MiB given back. A canary the bus
  refuses a reader stops, and its status says why. `e2e/run-budget.sh`
  checks each rule.
- **Code nests at most 64 levels, and a call takes at most 1 MiB of code**
  (the review of ADR-0045 point 7). Code nested deeper is refused as it is
  read, with an error that names the limit: a block, a bracket and each
  operator of an expression is a level. Deeply nested code used to overflow
  the parser's stack, which stopped the process, and an agent's candidate is
  code the runtime reads. `vejas_time_travel`, `vejas_canary_start`, a
  version's `vejas_propose`, `vejas_write_flow` and the panel's editor take
  at most 1 MiB of code, and `vejas_replay_literal`, `vejas_set_literal`,
  `vejas_rollback_literal` and the panel's literal routes refuse a literal
  that makes its flow pass it, in a cluster too. `e2e/run-budget.sh` and
  `e2e/cluster-overlays.sh` check each rule.
- **The agent holds a credential of its own** (ADR-0045 point 7).
  `VEJAS_AGENT_TOKEN` opens `/mcp` and nothing else: every other route
  answers it `403`, the reads, the `api` flows and the approval routes
  included. In governed mode `/mcp` takes it alone and refuses
  `VEJAS_TOKEN`; without it `/mcp` stays closed and says why, at start and
  to each request. Outside governed mode `/mcp` takes either. When set, it
  must differ from `VEJAS_TOKEN` and `VEJAS_APPROVAL_TOKEN`, in every mode,
  or the runtime refuses to start, and no process the runtime starts
  inherits it. Its calls have a rate, `VEJAS_AGENT_RATE` (60 a minute by
  default, a whole number from 1 to 10000, any other value stops the
  start): past it a call is refused with the reason, and nothing waits. In
  governed mode a JSON-RPC batch holds 10 calls at most, and `tools/list`
  shows only the tools served and the flow tools. A flow tool lives in a
  file the runtime runs: a file of a disabled package, or whose name starts
  with `_`, gives none, and when two files give one name neither is served
  and a call names both. The first one found used to run. **Breaking:** an
  MCP client set up with `VEJAS_TOKEN` on a governed runtime must present
  `VEJAS_AGENT_TOKEN` instead, and set it on the runtime; until then
  governed `/mcp` refuses it. `e2e/agent-door.sh` checks each rule.
- **A response's time on the HTTP port follows what the client takes in.**
  A response gets the timeout, plus a second per 16 KiB that has left the
  socket since it began: on Linux, what was written less what the socket
  still holds unacknowledged (`TIOCOUTQ`). It counted what the server's
  kernel accepted, which a client need not take in, so a response could hold
  its connection and its `VEJAS_HTTP_MAX_INFLIGHT` slot well past the
  timeout, the longer the larger it was. Elsewhere, and over TLS, it counts
  what was written, as before. `e2e/http-limits.sh` checks it with clients
  that never read, one of them asking for 4 MB: all are closed at the
  timeout.
- **Governed mode serves an agent a list of tools, and starts only on two
  tokens** (the review of ADR-0045). `/mcp` serves the tools its list names
  and refuses any other, so a tool added later is refused until the list
  classifies it. `sap_call`, `sap_send_idoc`, `vejas_test_connector` and
  `vejas_reload` are refused with the reason: each one reaches a system or
  changes what runs with no human in the loop. `POST /connectors/test`
  takes `X-Approval-Token`, as `/hold/probe` does, and the panel asks for
  it. **Breaking:** a governed runtime refuses to start unless `VEJAS_TOKEN`
  and `VEJAS_APPROVAL_TOKEN` are both set and differ. It used to start
  without `VEJAS_TOKEN`, which left `/api` and `/mcp` open, and the guide
  said it refused a shared token when it did not. `VEJAS_TOKEN` still opens
  `/api` and `POST /reload`: the governed-mode guide lists what stays open.
- **`VEJAS_REQUIRE_APPROVAL` and `VEJAS_CLUSTER` take `1`, `true`, `0` or
  `false`, or no value.** **Breaking:** the runtime refuses to start on any
  other value and names the variable and the value it read. `yes`, `TRUE`,
  or `1 ` with a space from an env file used to read as off without a word:
  a runtime with no governance, or one instance running its files while its
  peers ran promoted versions. The AMQP and MQ bridges refuse to start on
  such a value of `VEJAS_CLUSTER` too, exit code 2: one that could not open
  the lease's bucket ran its queue unleased.
- **`vejas_vpl_check` reads a `.vpl` file in `detects/` or a package's
  `detects/`, 1 MiB at most.** It used to read any path the host allowed,
  `/etc/passwd`, or `/dev/zero` until the instance ran out of memory, and
  said whether a file outside the project existed.
- **In a cluster, promoting, proposing or approving a change to a file that
  is not a flow is refused, with the reason.** Only a flow reads its promoted
  version: the engine reads a service from its file and a connector reads
  its manifest, so these changes ran nowhere while the audit and the queue
  said they had.
- **Reading a flow's effective source changes nothing** (the review of
  ADR-0045, H4). In a cluster every reader of a flow's effective source
  deleted the flow's promoted version when it had not forked from the file
  it was handed, and a version's key came from the flow's name, which a
  fixture, a service or another package's flow could share. `vejas_propose`
  on a flow's fixture deleted the flow's promoted version with no audit
  record, and the panel's poll of the queue deleted each new one. A reader
  now leaves a stale version where it is; the flow's own supervisor evicts
  it on the revision it read and audits it. A version's key is its flow's
  file path, hashed, so two files never share one. Time travel and the
  canary take the file of a flow that runs, in `flows/` or an enabled
  package's `flows/`, and refuse any other. A proposal takes such a file,
  or outside a cluster a service's file.
- **A person approves the change they read, all of it** (ADR-0024,
  amended). When a proposal is submitted the runtime computes what
  approving it writes and keeps the line diff with it, against the source
  the flow runs: its version when one runs, otherwise its file. Approving
  writes there: a version where one runs, and in a cluster always a
  version; otherwise the file, whole, through a temporary file and a
  rename. A version whose candidate does not parse, and a change past 500
  lines or 64 KiB, are refused then, with the reason. A credential is
  masked at its own value, at any depth of a table or a list, and the rest
  of its entry shows; a flag, a number and `null` are never masked, even
  under a credential's name. A proposal that changes a masked value is
  refused when submitted and again at approval, on the values themselves,
  and so is one that adds, removes or moves a definition of a credential
  where its name or key is written twice, as the last one runs: a person
  changes a credential in the secret store or in the repository. The panel shows the whole change
  before Approve: every line, raw and wrapped, the control, format and
  invisible characters and the specials from U+FFF0 as escapes
  (`\u{202E}`), and on a changed line each character outside ASCII
  marked, a combining mark escaped and a word in two scripts flagged; the
  agent's evidence comes below, marked as the agent's. The review page no
  longer draws its lists again on its own: what arrives waits behind
  "N new: show" and joins the end of the page when asked, below every
  card drawn, the changes first and the dead letters after them; what is
  decided elsewhere is greyed where it stands. A card shows its proposal's id, and on a narrow screen the
  review count keeps its width. Approve takes two steps, a confirmation
  that names the proposal (file, kind, id, line counts) and is bound to the
  change shown; a click within a second of a draw or a decision, and a
  double click's second, do nothing, on a dead letter's buttons too. A
  proposal is kept under its file's path from the root, as the runtime
  names it, and approvals of one file run one at a time, whatever name or
  link reaches it. A flow file that is a link stays a link: approving
  writes the file it leads to. **Breaking:**
  `POST /proposals/{id}/approve` takes `{"diff_sha256": "<hex>"}`, the
  SHA-256 of the change shown. The runtime recomputes it from the source
  and the proposal: without it the approval is refused and the proposal
  stays pending; with another one, on a source that moved since, or on a
  change to a masked value, the proposal expires with an audit record. A
  proposal queued before this change expires the same way, as no one was
  shown its change. In a cluster, upgrade every instance before approving
  again: an instance from before this change approves without the hash.

## [0.8.0] — 2026-11-27

### Added
- **A public mode** (ADR-0041). `VEJAS_PUBLIC=1` serves the console's reads
  and answers 404 to everything else, whatever the credential: every write,
  `/mcp`, the `api` flows, the secrets, the samples, the previews, the
  proposals and the metrics. No agent starts, nor the control channel. Reads
  are capped, and the panel shows no action and says it is a read-only
  demo. The allowlist sits in one place, and `e2e/public-mode.sh` tries
  every route the runtime serves against it. See the guide "A public demo,
  read only".
- **`VEJAS_STREAM_MAX_AGE_SECS`**: how long the runtime's stream keeps a
  message. Unset, it keeps them for ever, as before; set, an existing stream
  takes the age at the next start.
- **A flow holds its source while a system it calls is down** (ADR-0040).
  When a call fails in a way a later try may change (429, a 5xx, a timeout,
  the network), a flow on the bus keeps the message in hand: it runs it
  again `DELAY_MS` apart up to `ATTEMPTS` runs, then is held and probes,
  after `DELAY_MS` and twice as long each time up to `PROBE_MAX_MS` (60 s),
  with the service's `HEALTH_URL` when it has one. The messages behind it
  wait; none becomes a dead letter, and the held one runs first once the
  system answers. Probes are not deliveries; the message is told to the bus
  as still in progress (`+WPI`) from its first failure until it is settled,
  through its runs and probes. A flow that calls a service that holds takes one
  message at a time across instances (`max_ack_pending = 1`). A stop gives
  the held message back at once. The flow's `hold` is in `/topology` and
  `vejas_topology`; `held`, `resumed`, `failed`, `released` and `stopped`
  go to `vx.flow.events`;
  `/metrics` has `vejas_flow_held` and `vejas_hold_probes_total`; the trace
  record carries `vejas.hold.*`. `POST /hold/release` (the held service
  answers with its failure and is not called again: the catch runs, or a
  dead letter; calls before it in the flow are made again) and `POST /hold/probe` take `{"flow": ...}`, the write token,
  the approval token in governed mode, and are audited. The sdk gains
  `Message::in_progress()` and a consumer's `max_ack_pending`.
  **Behaviour change**: hold is the default for every declared service
  (decided by the founder, 2026-11-27). A 5xx used to bring the message back
  up to `ATTEMPTS` deliveries, then make it a dead letter or run its catch;
  a service that wants that says `WHEN_DOWN = "dead-letter"`. An `api` flow
  is unchanged.
- **A flow can catch a failure** (ADR-0039). `try:` ... `catch e:` ... `end`
  runs the catch instead of failing the run, for a failure no later delivery
  may change: an error in the code, a call the service does not try again,
  or a call on the delivery that spends the service's `ATTEMPTS`. Until then
  the message comes back as before: retries stay deliveries. A `secret()`
  or `seen()` whose store does not answer waits for the last delivery too;
  in an `api` flow, such a failure answers 503 (a `secret()` one answered
  500). A secret the store says it does not have stays an error in the
  code; in a service's declaration, the call to that service now fails
  without a retry, where it was tried three times, a second apart. An `api` flow's catch takes the failure at once. `e` holds
  `{error, service, status, attempts}`. What the `try` emitted, remembered or responded before
  the failure is dropped; the variables it set stay. The trace record writes
  the step that failed as `caught`. A flow can so publish its own business
  reject when a system stays down, where the message became a dead letter.
- **`base64()`**, a builtin: the base64 of a text's UTF-8 bytes; a value
  that is not a string is read as `str` gives it, and null stays null. With
  it, `unreadable.base64 ?? base64(unreadable.text)` is a message that is
  not JSON in base64, whatever its bytes are (ADR-0039). The base64 of a
  short text (256 bytes at most) that holds a secret is masked as the
  secret is.
- **A flow can drop a duplicate** (ADR-0039). `seen(key)` is true when a run
  of the flow said `remember key for "7d"` and the window has not passed.
  The runtime keeps the keys in a JetStream key-value bucket of the flow's,
  `VEJAS_SEEN_<flow>_<hash>`, under their SHA-256, and writes a run's marks
  once its emits are stored: a run that fails marks nothing, and a copy in
  the same batch finds the first one's mark. The bucket keeps a key as long
  as the flow's longest window; a constant that holds a window is set
  once. A sampled run's trace record counts the
  marks it wrote (`vejas.remembered`). A mark that cannot be written is
  logged, and is in the record whether the run was sampled or not
  (`vejas.remember.error`); the message is acked, since its emits are
  stored. `remember` is a write for the write gate. A run that is shown
  reads every key as new. A memory that does not answer fails the run as a
  call that may answer later does; an `api` flow answers 503. Two copies
  that run at the same instant on two instances can both pass, as can a
  copy on another instance in the second after a flow's first mark.
- **A flow can take a message that is not JSON** (ADR-0039). A flow that reads
  the variable `unreadable` runs such a message instead of leaving it to the
  dead letter queue: its event is `{unreadable: {error, text, base64}}`, why
  it is not JSON, and the message once: its text when its bytes are UTF-8
  text, its bytes in base64 when they are not, the other null. The flow can
  then publish its own reject with the original value, under a key that ends
  in `base64` (`raw_base64`) for the bytes, since the masks read base64 there
  only. An `api` flow that reads it
  takes such a body instead of answering 400. A flow that does not read it is
  unchanged. Time travel, the canary and a literal's replay run such messages
  in the versions that read `unreadable`; a version that does not leaves
  them to the dead letters, and the two count as changed.
- **`invoke` calls a service that answers from a system** (ADR-0032). A file in
  `services/` may declare `driver "http-rpc"` instead of holding code: `URL`
  with `{arg}` placeholders, `METHOD`, `HEADERS` (with `secret()`),
  `TIMEOUT_MS`, `ATTEMPTS`, `DELAY_MS`, `ANSWERS`, `RETRY_ON`. A flow writes
  `o = invoke get_order(id: x)` and reads `o.status`, `o.body`, `o.headers`.
  A call that gets no answer fails the run with the service's name and the
  cause; when a later try may change it, the message comes back after the
  service's delay, up to its attempts (a delayed nak, not `ack_wait`), and
  otherwise it is a dead letter at once. An `api` flow answers 502, or 504
  after a timeout. The call carries the message's `traceparent`. A run that
  is shown (preview, replay, time travel, canary, golden) calls no system and
  says so; replay, time travel and the canary count an event whose two runs
  reach the same call as `not_recorded` instead of comparing it, and the
  panel says which events it could not check. A candidate that calls with
  other arguments, calls another service or fails before its call counts as
  changed. Replaying recorded answers comes next. An argument fills a
  `{name}` of the URL, may not take a setting's name, and may not make a
  segment of the path empty, `.` or `..`; `vjs-check` and a preview report
  one the service does not take. A call follows no redirect. Its error names no URL and no
  header and is masked as the record masks one. A flow that calls a system
  takes its messages one by one, so none waits in the client past
  `ack_wait` and runs twice. A message whose run outlived `ack_wait` and
  comes back to its loop is acked without running again. A declaration holds settings only (an `invoke`
  there is refused), is read again at most once a second, and a secret store
  that does not answer while reading it is a failure a later delivery may
  get past. No new crate: the call uses the runtime's HTTP client. e2e
  `invoke-http.sh` checks it in CI.

- **Signed webhooks on `http-in`** (ADR-0037, the first driver it calls for).
  A manifest names its sender's scheme in `SIGNATURE` (`github`, `stripe`,
  `slack`, `shopify`, `standard-webhooks`, `gitlab`, or `hmac-sha256` and
  `token` for any other sender) and gives `SIGNING_SECRET = secret("…")`.
  Each request must then carry a valid signature, checked in constant time
  over the raw body before anything else is read, or it gets 401 with the
  reason and is not published. Where a timestamp is signed, one more than
  `SIGNATURE_TOLERANCE_SECS` (300) from the runtime's clock is refused. Slack's
  check of a Request URL gets its challenge back and is not published.
  Refusals are counted on `/metrics` (`vejas_signature_failures_total{unit,reason}`).
  A manifest that names a key of the check without a check the runtime can run
  (an unknown scheme, no secret it can read, `SIGNING_SECRET` without
  `SIGNATURE`) does not start. No new crate in the build: `ring` and `base64`
  were in it already. e2e `http-in-signed.sh` checks it in CI.

- **`GET /shape?file=<path>`**: a flow's or a service's shape for the panel's
  flow page. The event fields it reads, each value it computes with the
  business literals it uses, the services it calls and what they give back,
  its checks (the rules projection), what it sends and where, and the comment
  written above each literal. `/surface` entries carry that comment as `doc`.
- **`GET /events?flow=<unit>&paths=1`**: one unit's events, each with the other
  hops of its path (same trace id). Activity for one flow reads it, and the
  flow and connector pages read `?flow=<unit>`, so a unit that sends often (a
  timer) no longer pushes a quiet flow's events out of its page, as it did out
  of the newest hundred of all units. The unit's own events are all there; the
  other hops are capped at the newest 200.
- An event in the ring names the JetStream message its hop consumed and which
  delivery it was (`stream_seq`, `attempt`; null for a source's publish). A
  retry shares its message; the other messages a flow's loop sends in the same
  trace do not, so one of them that failed is no longer hidden by the others
  that went through.
- A dead letter's replay names the message that died (ADR-0015 Amendment B):
  `original_seq` in the envelope, a `Vejas-Replay-Of` header on the replay,
  `replay_of` in the ring and `vejas.replay_of` on its span. An event whose
  replay went through no longer shows as failed.

### Changed
- **Breaking: the `endpoint` of an `http-poll` envelope (`ENVELOPE = true`)
  is the URL without its user info and its query, and that of an
  `oauth-poll` page is the endpoint without its query**, and without its
  user info when it is a whole URL, since a credential often rides there
  (`api_key`, an Azure Functions `code`). It is `a URL a secret store holds`
  when the URL comes from a secret store, whose host may be the credential. A flow that told two `http-poll`
  URLs apart by their query reads the subject instead: each connector has
  its own. Two `oauth-poll` endpoints on the same path now carry the same
  `endpoint`.
- **An `api` flow sees the request as it came** (ADR-0039). Breaking. Its
  `event` is the JSON body as sent: an object, an array, or null when there is
  none. Before, a body that was not an object was dropped, and the path
  parameters and the query string were written into the event, over the
  body's fields of the same name: a body field named `query` was lost. A path
  parameter is now a variable of its own, over a body field of the same name,
  and `event.id` is the body's; one named `event` or `request` is read as
  `request.params.event`. `request` holds `{method, path, params, query,
  headers}`. `headers` holds `accept`, `content-type`, `idempotency-key`,
  `user-agent`, `x-correlation-id` and `x-request-id`, and those an
  `API_HEADERS` list of the flow names, in lower case; a header whose name
  reads as a credential, as written or with camelCase read as snake_case, is
  never given, even when the list names it. The trace record masks the value
  of each header the list names, and says which it named and did not get. `query`
  and a body field named `request` are no longer variables: read
  `request.query` and `event.request`. A body that is not JSON answers 400
  instead of running the flow on an empty event; it is the caller's error and
  fails no hop. A field read on a body that is no object (`event.id` on `42`)
  fails the run: 500. The OpenAPI document describes the body as any JSON,
  not required, any bytes for a flow that reads `unreadable` and a 400 for
  the others, the headers `API_HEADERS` names as parameters, and an
  `API_REQUEST` list as an array. The trace record keeps what the flow was
  given, the event and the request. e2e `message-as-sent.sh` checks it in
  CI.
- **The panel is redesigned around two people.** A menu on the left; a page
  per flow for the domain expert, read top to bottom (receives, computes,
  calls, checks, sends), with the business values in yellow where the flow
  uses them, each checked on recent real events before it goes live; Activity
  (one row per event, end to end) and To review (dead letters, proposals) for
  the operator; a map of what runs. Still one HTML file with no dependency.
  Every function of the previous panel is kept. e2e `demo.mjs` and
  `bridge-film.mjs` follow the new screens.
- **`/graph` gives a connector's subjects as NATS patterns.** A webhook
  without `SUBJECT` publishes on `vx.>` (it was `vx.*`, which missed any
  subject of three tokens), and within its `ALLOW` list when it has one,
  under `VEJAS_SUBJECT_ROOT` when it is set, as the webhook itself does.
- `POST /flows/new` and `/connectors/new` answer with the name the file got.
  When the name the agent chose was taken, the file is `<name>_2.vjs` and the
  answer said `<name>`, the existing unit.
- **Connectors are written against one crate, `vejas-connector`** (`sdk/`,
  ADR-0038): the bus, the trace context, `Config`, `Ctx`, the `Driver` trait,
  and the services every driver shares (a source's publish as the first hop of
  its trace, the sink loop with its retries and dead-letter queue, offsets).
  Each hop a driver makes is reported to a `Host`, which in the runtime writes
  the events ring, the trace record and the metrics, as before. The runtime,
  the IBM MQ connector and the AMQP connector build on it; MQ and AMQP no
  longer compile the runtime's `bus.rs` through a path. No change for a
  manifest or a recipe. One detail of the trace record: a source's publish
  that fails no longer lists its subject under `emits` (nothing was
  published; the subject is still on the span).
- **The credential mask reads camelCase as snake_case.** `accessToken`,
  `refreshToken`, `idToken` and their kind were shown in the clear in trace
  records; they are masked as `ACCESS_TOKEN` is, in the record, the panel
  and the admission lint alike. On 43 labelled camelCase names, credentials
  missed go from 18 to 3, against 9 false masks, pagination tokens such as
  `nextPageToken` among them, as `next_page_token` already was (ADR-0017,
  decided by the founder). The record also masks the value of a pair whose
  name names a credential: `{"name":"Authorization","value":"…"}` in a
  header list, an environment list or tags.
- `http-in` takes a request's body as long as its `Content-Length` says;
  bytes read after it are no longer part of the body. A request without
  `Content-Length` is taken as before, its body what came with its head. A
  request over 1 MiB, head and body, gets 413, a `Content-Length` that is not
  one number 400, a chunked body 411, and the connection closes. A request over
  1 MiB used to be cut at 1 MiB and refused as JSON that does not parse, and a
  chunked body was refused the same way.

### Fixed
- **A replay sends dead letters back in the order their events came.** A
  replay of a unit's letters, or of all of them, published the newest first,
  so a flow that takes its messages one by one ran them in reverse: three
  payments that died while a system was down came back last first. Letters
  now go back in the order their messages first came on the bus, whatever
  order they died in; those that name no message (an emit's) come after.
- **An `api` flow reads its query and its path parameters decoded.**
  `request.query` held each value as it was sent, so
  `?now=2026-03-01T10%3A00%3A00.000Z` read as `2026-03-01T10%3A00%3A00.000Z`
  and a `+` stayed a `+`. A path parameter kept its `%20`, and an `invoke`
  that put it in a URL encoded it a second time (`a%2520b`). Both now arrive
  decoded: `%XX` is a byte of UTF-8 text, `+` in the query is a space, and
  an encoded `/` stays inside its parameter. Everything after the first `?`
  is the query, so a value may hold a `?`.
- **An emit a stream does not store fails its run.** Before acking a batch's
  messages, the runtime checked that the server had read their emits, not that
  a stream had stored them. A stream that was full and discarded new messages,
  a full disk or a cluster with no leader for the stream dropped the emit, and
  the message was acked and recorded as a success: the event was lost without
  a trace. An emit to a subject a stream stores, `VEJAS` or any other, now
  waits for that stream's answer. One the stream refuses fails its run: the
  message comes back after `ack_wait`, then is a dead letter that names the
  refusal (`publish vx.orders.ready: maximum messages exceeded`). A refusal no
  delivery changes, a message over the stream's own size limit, is a dead
  letter at the first delivery, and an `api` flow answers 500 for it, where it
  answers 503 for any other refusal. A sealed stream is one too; a full
  stream, account or disk is not. The batch's other runs stand, and the
  refused run's other emits may be stored already, so they leave again with
  it. A flow's success is recorded in `/events` once its emits are confirmed.
  The runtime reads the account's streams when a unit starts and every 30 s
  after, in the background, which takes the permission to list them
  (`$JS.API.STREAM.LIST`); without it, the subjects under the root are taken
  for stored. A stream that stores without answering (`no_ack`) keeps the
  check of before. A runtime that runs only `api` flows makes `VEJAS` before their
  first emit, and again within 30 s when it is deleted: before, those emits
  were lost when no unit on the bus had made it. Waiting for the stream costs
  a flow 4 % of its rate when it drains a backlog, and nothing that shows with
  publishers in the loop (ADR-0035, amendment).
- **A detect unit no longer feeds its engine a message twice.** A batch the
  bus did not confirm was delivered again to the same engine, which had taken
  every event of it in: a window counted them twice. Such a batch now starts
  the unit again with a new engine, from its snapshot when it keeps one, whose
  replay sends the alerts again. A message the server delivers again, its ack
  lost or late, is acked without being fed when the program keeps state: the
  unit's consumer is made again at each start, after what its engine holds. A
  stateless program alerts again for it, at least once. An alert a stream
  refuses is a dead letter of its own, marked `"emit": true`, and its message
  is acked; its replay publishes the alert where it was going, for every
  reader. An event the engine fails on is a dead letter at once.
  When an alert is too large for the server, none of the run's alerts leave
  and each is a dead letter. Alerts that time closes, with no message behind
  them, are confirmed the same way: before, nothing checked that they left.
- **A dead letter never fails for its size.** A payload that would take its
  letter past the server's limit is cut to fit, and the letter says so
  (`"cut": true`). A replay refuses it, since it holds only the start.
- **The Vault store never writes over the keys it could not read.** A KV v2
  write replaces the whole path, so the store reads the path's keys first and
  writes them back with the new one. A read that failed, a 500 or no answer,
  was taken for an empty path, and the write dropped every other key. Only
  Vault's own 404 is taken for an empty path now, not a proxy's: any other
  failure stops the write and says so. The write goes over the version read
  only (check-and-set), so one made in between is no longer dropped: ours
  fails and says to write again.
- **An `api` flow answers 503 when the bus does not confirm its emits.** It
  answered 200, or what the flow said, without knowing whether its emits had
  left: with the bus down, the caller was told the event was taken and it was
  lost. The emits now leave before the answer, and when the bus does not
  confirm them the caller gets 503, with the reason and "send the request
  again"; the hop is recorded as failed. `http-in` answers the same 503 where it
  answered 502. An emit the server refuses, over its limit, answers 500
  instead: none of the request's events left, and sending it again changes
  nothing. A failed request no longer counts its emits in the metrics.
- **A run's emits leave all together or not at all.** When the bus refused one
  emit of a run (a payload over the server's limit), the emits held before it
  still left, at every delivery of the message, until it was dead-lettered:
  five copies of the first emit and none of the others. They now go back out
  of the batch with the run. A detect unit did worse: the event was never
  dead-lettered and its other emits left at every delivery, without end. It
  now fails as an event the engine refuses does, dead-lettered after its
  deliveries.
- **Strings read JSON's escapes.** A string read only `\n` and `\t`, and kept
  the letter of any other escape: a business value set live to a CR came back
  as an `r`, since `/surface/set` writes JSON. `\r`, `\b`, `\f`, `\/` and
  `\u` with four hex digits (a pair for a character above U+FFFF) now read as
  JSON reads them, and `\{` `\}` give a brace in an f-string. Any other escape
  is an error that says how a backslash is written: a flow that relied on one
  must write `\\` instead (breaking). `vejas_language`, the text agents
  read, says so. An error in an f-string's `{…}` says the line it is on (it
  said line 1), and a table set live gains a key whatever its text holds: an
  escape JSON does not read, keys without quotes, a comment after it.
- **Docs**: a dead letter lands on `vxdlq.<unit>`, not on its original subject;
  the runtime reads no `tables/` folder; `rpc:exec` serves the MCP tools, and
  no flow can read its answer yet (ADR-0032). The detect page says what the
  engine keeps of an event: 256 KiB of a string, 10 000 elements of an array,
  1 024 fields. It cuts the rest and the runtime is not told.
- **A dead letter's replay runs again only in the unit whose letter it is**
  (ADR-0015 Amendment C). It went back on the subject the letter came from,
  where every consumer of that subject ran it again: a flow that had handled
  the event the first time sent it on a second time. The replay now carries
  its unit (`Vejas-Replay-For`), and every other consumer acks it unread: the
  runtime's flows and sinks, the MQ and AMQP bridges, and `rpc:exec`. A letter
  that no unit would take stays, with the reason, instead of being replayed to
  no one: its unit is no longer declared, or no longer reads the letter's
  subject (the envelope now keeps the unit's `consumer`). The panel shows that
  reason instead of "Replayed.".

### Security
- **One HTTP request could abort the runtime, and slow clients could pin it.**
  `GET /healthz` with `Content-Length: 1099511627776` was answered, then the
  process aborted: tiny_http 0.12.0, the last release, drained the unread
  body with one allocation of its declared length. It also read with no
  timeout, gave each connection a thread with no bound, read a chunked body
  with no bound and never drained one, and the accept loop's 503 drained a
  body inline. tiny_http is now vendored under `third_party/tiny_http` with
  those fixed (its `README.md` lists every change), and the panel and `api`
  server holds every client to three bounds: a body of at most
  `VEJAS_HTTP_MAX_BODY_BYTES` (8 MiB; a declared length past it is answered
  413 before it is read, a chunked one past it 413), `VEJAS_HTTP_TIMEOUT_SECS`
  (30) for a socket read or write, a request head and a body (408 past it),
  and `VEJAS_HTTP_MAX_CONNECTIONS` (512) served at once, past which a
  connection closes as accepted. A body left unread is drained into a fixed
  buffer under those bounds, or the connection closes: a body is never read
  as the next request. A `Content-Length` that is not one number is 400, a
  head line past 8 KiB or more than 100 headers 431. The 503 for a request
  past `VEJAS_HTTP_MAX_INFLIGHT` closes its connection instead of reading
  its body. An `api` flow no longer receives a body cut short: one too large,
  too slow or broken is answered 413, 408 or 400. An `accept()` error no
  longer stops the server, nor a refused thread its accept loop.
  A review then found three more paths, also closed: a chunked body is read
  by a bounded parser (chunked_transfer's decoder grew memory on an endless
  chunk-size line), every byte on the wire counted; a request's head and
  body share one deadline, the timeout from its first byte, which every
  socket read honours (a chunk extension sent a byte at a time no longer
  holds a drain); and a connection has one request in flight at most, a
  response gets the timeout plus a second per 16 KiB written, and the
  dispatch loop never writes (a client that pipelined and never read
  stalled every slot). A `Transfer-Encoding` other than `chunked` is 501,
  one with a `Content-Length` 400, a bare LF 400, an idle head 408, and an
  early refusal reads a little of what the client still sends so it is not
  lost to a reset. The three variables are capped (1 GiB, a day, 65536).
  `e2e/http-limits.sh` holds it.
- **`http-out`, `http-poll`, `oauth-poll` and `invoke` keep a credential that
  rides in a URL, or that a system echoes, out of the log, the events and the
  dead letters.** A system that echoes the request, as a 400 page often does,
  carried a key from the URL into the log, the unit's last error and the dead
  letter stored in the stream. An answer outside 2xx is now quoted in the
  error under the record's mask (ADR-0017), then with what of the URL could
  carry a credential masked wherever the answer echoes it: the user info and
  each value of the query, of 6 bytes or more, and a segment of the path of
  16 bytes or more with a digit in it, as a webhook's address carries its
  token, or of letters that read as random, base64url's `-` and `_` among
  them. A date, a time or a version is no credential
  (`api-version=2024-02-01`, `2.0.0-rc.1`); a number is one, since a PIN or
  a key may be, and so is a UUID in the path, as a webhook's is
  (`/webhook/6f7b288e-…`). Each part of a URL a secret store handed out, or
  of one built on it (a `BASE_URL`), is one, its host and each segment of 6
  bytes or more, and the errors and the log name none of them. A shorter
  token in the path, or one in words, is not found. Each is found as it is, decoded, and through
  the escapes the answer wraps it in, JSON's, a URL's or HTML's, the named
  signs of HTML5 among them (`&sol;`), as the record finds the values the
  stores handed out; one that starts before the excerpt's cut is masked
  whole, however long. The same for a token endpoint that echoes the client
  secret, and for what the system of an `http-out` sink answers with a 2xx,
  which the trace record, the events and the sink's test keep. The access
  token `oauth-poll` fetches is masked wherever the values the stores handed
  out are: each connector's last two, apart from those values, so that
  however many tokens come, none pushes a store's value out of the masks. On
  a 401, another token is fetched, unless the endpoint refused one fetched
  for its 401 already, until it answers otherwise, or for an `EXPAND`'s
  details, which answer by item, while the token lives: a client the
  endpoint refuses got a new token per endpoint and per tick. A token is used no
  longer than the token endpoint says it lives, less a tenth of that and a
  minute at most, 5 s at least; it was used 30 s at least. `http-out`, `http-poll` and `oauth-poll` read 64 KiB at most of
  an answer outside 2xx. `http-poll` logs its host instead of its URL,
  `oauth-poll` names its endpoints and an item's link without their query
  and their user info in its errors and its test, and the `http-out` test
  names the host it was refused by.
- **`http-out`, `http-poll`, `oauth-poll`, the Vault store and the OTLP
  exporter follow no redirect**, as the calls of a flow do not (ADR-0032).
  The HTTP client dropped `Authorization` on a redirect and took the other
  headers along, an `X-Api-Key`, `X-Vault-Token` or the headers of
  `OTEL_EXPORTER_OTLP_HEADERS` among them, to wherever the answer pointed. A
  301, 302, 303, 307 or 308 is now an error that names the host and says to
  set the URL to the address it points to; the OTLP exporter counts the
  spans it sent as dropped. A Vault standby node answers 307: `VAULT_ADDR`
  names the active node, or a balancer that reaches it.
- **`oauth-poll` takes its token to no other host than the page's.** It
  followed an absolute next page link, `@odata.nextLink`, wherever it
  pointed, with the Bearer token. A next page at another scheme, host or
  port than the page it came from is now an error that names both, and the
  endpoint waits for the next tick. A relative link reads against the
  endpoint's origin when the endpoint is a whole URL elsewhere than
  `BASE_URL`, and a query alone (`?p=2`) against the page. An `EXPAND` detail
  that is an item's field alone (`detail = "{href}"`) is the item's link,
  held to the list page's origin the same way; an id in a detail path is
  percent-encoded as one segment of it, so that a `/` or `../` of the id no
  longer moves the call, and an id that is empty, `.` or `..` leaves its
  item's detail null.
- **The masks read bytes in base64** (ADR-0017). A value under a key that
  ends or starts with `base64` (`data_base64`, `contentBase64`, a message that
  is not JSON) or `contentBytes`, or an array of them, is decoded: bytes that
  read as a text are read as one, and the value is masked whole when a mask
  finds a credential or a value the stores handed out in it, or, cut short in
  a preview, ends in the start of one; bytes that read as no text (UTF-16
  or UTF-32, four characters of it behind an ASCII envelope too, EBCDIC
  however many spaces pad it, compressed) are masked whole.
  Whitespace and padding are read past, as producers fold and join base64.
  Under another key, or in another form (base64 of base64), no mask reads
  them. A message that is not JSON and reads as no text is masked whole
  where the record, the events and the dead letters showed it as text, NULs
  between its letters.
- **The events ring writes no more of an event than its preview shows.** A
  large string, a 600 KB base64, was read whole under the ring's lock for
  each preview: `/events` took 40 ms for 50 such messages.
- **A request of `http-out`, `http-poll` or `oauth-poll` that does not get
  through names its host in its error, not its URL.** The HTTP client's text
  starts with the whole URL, its query and user info included, and quotes a
  header it cannot send, value included. A credential placed in either
  reached the unit's last error and the log.
- **The runtime masks what it shows of the bus, as the trace record does**
  (ADR-0034). The events ring (`/events`, `vejas_events`: a hop's preview, a
  sink's answer, an error), dead letters (`/dlq`, `vejas_dlq`: the payload and
  the last error), each unit's last error in `/topology`, the events a shadow
  replay, a time travel or a canary replays, the evidence of proposals and the
  detail of a connector test were given as they came. The panel masked what
  it shows; an agent reading the MCP tools saw it all. Credential-named keys
  and pairs are now masked, and the values the secret stores handed out taken
  out, before the answer leaves. Units, sequences, times and trace ids stay
  as they are. The control channel's status and probe are masked the same
  way. A dead letter's payload past 16 KB is shown as its start, and
  `vejas_dlq` gives 200 letters at most.
- **A shadow run never reads a credential of the events it replays.** Time
  travel and the canary run an agent's candidate on real events: one that
  copied `event.password` under another name got the value back past any
  mask on names. The shadow replay, time travel, the canary and golden
  capture now read the events masked, as they already read `secret()`. A
  golden case no longer writes an event's credentials into the repository.
  Flags and nulls stay as they are, so a branch on them goes as live; a
  number stays as the record shows it. A result names in `hidden` the fields
  its code may read that the run did not see, and the panel says so under
  its verdict.
- A cut JSON text is read as JSON as far as it goes, so a pair
  (`{"name": "Authorization", "value": "Bearer …"}`) is masked in an event's
  preview, and in the record's preview of a payload past 16 KB, as it is in
  whole JSON. A text that came cut, such as a payload a producer truncated,
  is read the same way and keeps its end, in the record too.

## [0.7.0] — 2026-11-26

### Added
- **One trace per business event** (ADR-0034, lot A). The runtime carries a W3C
  `traceparent` in a NATS header on every message it publishes, so the spans of
  one event, from the source or webhook through each flow and `invoke` to the
  sink, form one trace with parent links. `http-in` and `api` flows continue a
  caller's trace, and `http-in` answers with the trace id. `http-out` and
  `slack-out` send `traceparent` downstream, and an `exec` sink gets it as
  `TRACEPARENT`. A dead letter keeps its trace and a replay continues it. The
  event ring and the `dead-lettered` event show the trace id. Transport test T6
  checks the chain in CI against a stub collector, a graceful stop included.
- **The OTLP exporter reads the standard variables:** the traces endpoint,
  headers (never logged) and timeout, `OTEL_RESOURCE_ATTRIBUTES`, the six
  samplers of `OTEL_TRACES_SAMPLER`, and the batch variables `OTEL_BSP_*`. It
  retries connection errors, 429, 502, 503 and 504 with backoff, flushes its
  queue on a graceful stop, and counts on `/metrics` what it sends and what it
  loses (`vejas_spans_exported_total`, `vejas_spans_dropped_total{reason}`).
- **The trace record** (ADR-0034, lot B, first part). Each hop the sampler
  keeps, and every hop that fails, is written to a new JetStream stream,
  `VEJAS_TRACES`, under `vxtrace.<trace id>`: the span plus the subjects the
  hop emitted, the payload it received and what a sink or an `api` flow
  answered. Before it is written, each record loses the values of
  credential-named keys (the panel's pattern), in JSON at any depth, JSON held
  in a string included, and in text that names a key and gives its value (a
  query, a form or a connection string, a header or a YAML line or block,
  XML, a URL's userinfo, a Python, Ruby or PHP dump, HCL, a command line),
  escaped or not, and every value a secret store handed out, in any string,
  key or number, however a text escapes it (JSON, `%XX`, XML entities, one
  inside the other). A
  record is written on a NATS connection of its own, from a queue bounded in
  hops and in bytes, and the stream acknowledges each batch; a stream removed
  by hand comes back on the next batch. The panel's new **Trace** card
  shows one event hop by hop, opened from **Recent events** or found by id or
  by what the event carried; `GET /traces/{id}`, `GET /traces?search=` and the
  MCP tool `vejas_trace` read the same record. On by default; `VEJAS_TRACES=off`
  turns it off, `VEJAS_TRACES_PAYLOADS=off` keeps payloads out, and
  `VEJAS_TRACES_MAX_HOPS`, `_MAX_BYTES` and `_MAX_AGE_SECS` bound it (100 000
  hops, 256 MB, seven days). Counted on `/metrics`
  (`vejas_trace_records_total`, `vejas_trace_records_dropped_total{reason}`).
  Recording every hop costs 17.5 to 20 µs of CPU per flow hop over two
  benchmark series, about 13 of them on the record's own thread, and about
  4 µs at one trace in ten (see the benchmarks page). e2e `trace-record.sh` checks it in CI.
- **A flow hop's record says which statements it ran** (ADR-0034, point 8,
  first part): each line in order, the service a line is in, the subject an
  `emit` sent to, the status a flow's `respond` set, and the version of an
  invoked service where it starts; the record also lists the services the
  run invoked with their versions. A run keeps its first 192 steps and its
  last 64, with the count of those between. A failed run ends on the
  statement that failed, marked `"failed": true` and said again after the
  steps of a service it invoked before failing. Steps carry no payload, so
  they stay with payloads off.
  Reading a trace (`GET /traces/{id}`, `vejas_trace`, the panel's Trace card)
  gives each step its line of code when the file, or the version store for a
  flow promoted in a cluster, still has the version that ran. A read drops
  any code a record carries and stops at 64 files, 257 steps a hop and 1 MB
  of code. Spans carry `code.file.path`. On the benchmark's flow, eleven
  statements per event, the steps add 3.5 to 5.5 µs of CPU per hop, about 2
  of them on the record's own thread (two series of eight alternating pairs,
  `bench/pairs.sh`, new); with the record off, the interpreter does no more
  work than before.

### Changed
- Spans have a new shape. The name is still the unit and the old attributes
  stay, but the kind now says what the hop was (`SERVER`, `PRODUCER`,
  `CONSUMER`, `CLIENT`, `INTERNAL` instead of `CONSUMER` everywhere), new
  attributes follow the OpenTelemetry semantic conventions (`messaging.*`,
  `error.type`) and carry the flow version, and a success leaves the status
  unset instead of `OK`. A query or dashboard that filters on kind or status
  may need updating.
- The trace context travels even without an exporter, so a downstream system
  and the event ring get it. It costs about 3 µs of CPU per flow hop; exporting
  every span about 10 µs (see the benchmarks page).

### Fixed
- **The file guard took a folder's name as a prefix.** `flows_old/a.vjs` or a
  `services.json` at the project root passed the check that confines
  `GET /file` and the file writes to `flows/`, `services/`, `connectors/` and
  `packages/`. A folder must now be the path's whole first component.
- **A character of several bytes outside a string crashed the parser.** An
  em dash or a byte-order mark in a flow's code panicked the lexer, and the
  unit restarted in a loop. A byte-order mark at the start of a file is now
  skipped, and any other such character is a parse error that names it.
- The MCP tools reference showed twelve dashes as broken characters and left
  out `vejas_vpl_check` and the four SAP tools.
- **A read-only cursor stopped after 1 000 messages.** The ephemeral consumers
  behind the shadow replay's history, the canary and the trace search asked for
  acks and never gave any, so the server stopped delivering at its default of
  1 000 pending messages. A shadow replay asked for more than about 125 events
  read the oldest 1 000 messages of its window instead of the newest, and a
  canary stopped comparing after its first 1 000 live events, without a word.
  These cursors now take no acks.

### Corrected
- Up to 0.6.0, the observability guide said an end-to-end request shows up as a
  trace across the pipeline. It did not: every span carried a fresh trace id and
  no parent, so a request that crossed three flows made three unrelated traces in
  the collector. This release builds that trace (see Added), and the guide now
  describes what a trace holds and what it costs.

### Security
- **url 2.5.8 → 2.5.9** in the runtime and in the `mq` and `amqp` connectors, for
  RUSTSEC-2026-0592 (stack overflow in `Url::origin()` on nested `blob:` URLs).
  The `amqp` connector still carries url 1.7.2 through amiquip, which only parses
  the broker URL the operator configures and never calls `origin()`; that one is
  ignored in `.cargo/audit.toml` with this reason, and leaves with amiquip.

## [0.6.0] — 2026-11-07

If you reach a raw binary from another machine, set `VEJAS_HTTP_ADDR` before you
upgrade, and `VEJAS_TOKEN` with it: see Security. Containers do not change.

### Security
- **The binary listens on `127.0.0.1:8686` by default.** It was `0.0.0.0:8686`, with
  no token, on a port that writes flows and runs commands. To reach a raw binary from
  elsewhere, set `VEJAS_HTTP_ADDR`, and `VEJAS_TOKEN` with it. The image sets
  `0.0.0.0:8686` itself, so containers do not change. Past loopback with no token, the
  runtime now warns at boot.

### Changed
- Published numbers corrected against v0.5.1: cluster promote 20 ms, graceful handoff
  at most 2 s, crash failover 4–5 s, image 40 MB to pull (100 MB unpacked), and against
  Redpanda Connect ~20× less memory and a ~30× smaller binary.

## [0.5.1] — 2026-11-07

If an `exec` recipe read a runtime credential by inheritance, it now has to declare
it: see Security.

### Security
- **Exec children no longer inherit the runtime's credentials.** `sh -c` children of
  the `exec-*` drivers and the agent CLI got `VEJAS_APPROVAL_TOKEN`, `VEJAS_TOKEN`,
  `VAULT_TOKEN` and every `VEJAS_SECRET_*`. They now get what the manifest declares
  in `ENV`, so a recipe that read one of these by inheritance has to declare it. An
  exec connector stays trusted code: this is hygiene, not a sandbox.

### Fixed
- **The panel can write when `VEJAS_TOKEN` is set.** Only Approve and Reject worked
  there: every other write got a 401, with no way to give the token. The panel now
  asks once and keeps it in the page's memory.
- `http-in` writes its response in one segment instead of one per piece of the
  format string.
- `bench/flow-only.sh` and `bench/detect.sh` no longer leave the runtime and NATS
  running: under `set -e`, the status of the first killed process ended the trap.

### Changed
- `scripts/deploy-docs.sh` publishes the book from a commit, and `RELEASING.md` gains
  the step: the book at vejas.dev/docs had not moved since 2026-08-24. A release now
  pushes master first and tags once CI is green. Site and book backups stay outside
  the served directory, where a stale page was reachable.

## [0.5.0] — 2026-11-07

The runtime leaves the deprecated sync NATS client. If your NATS user has a publish
allow-list, read the upgrade note under Changed first.

### Added
- **Dead letters announce themselves** on `vx.dlq.events`, an ordinary subject,
  so that a flow or a sink can wake a person or an agent (ADR-0015 Amendment A).
  The event carries metadata only, never the payload or the error text, and
  `VEJAS_DLQ_EVENT_SECS` (default 60) groups a burst into one event per unit,
  with `count` for the letters it stands for. `docs/examples/dlq_webhook.vjs.example`
  posts it to a URL.

### Security
- **Seven advisories leave `.cargo/audit.toml`**: RUSTSEC-2026-0049, -0098, -0099,
  -0104, -0346, -0349 and -0382, all held by the sync `nats` client's rustls 0.22
  and rustls-webpki 0.102. Every lockfile is now on rustls 0.23.46 and
  rustls-webpki 0.103.16, `connectors/amqp` included.

### Fixed
- **A burst of connections during boot could end the version watch for good.** Its
  first connection panicked when the OS had no thread to give: nothing showed it,
  and a promoted version no longer reached that instance until a restart. It
  needs a thread limit and a burst at that moment. The watch and the control loop
  now carry a name and start again after a panic.
- **A consumer deleted under a running flow no longer leaves a zombie.** The flow
  stayed `running` for good, consuming nothing, and two empty dead letters from an
  `_INBOX` subject landed in the queue. It now restarts and recreates the consumer.
- **An emit the server cannot take no longer redelivers forever.** A publish
  refused before it leaves, for a payload over the server's limit, left its source
  message un-acked with no cap on deliveries. It is now a failed run, dead-lettered
  after `MAX_DELIVERIES` like any other. Detect units keep the old behaviour here:
  their emits are small and their engine state makes a redelivery a different case.

### Changed
- **The NATS client is now `async-nats`, behind one module (ADR-0035).** `nats` 0.25
  is deprecated. `core/src/bus.rs` runs `async-nats` on one tokio worker and gives
  the rest of the runtime a blocking API: no other module sees tokio or a NATS type,
  and flows, connectors and supervisors stay threads. A process now holds one
  connection, where it held two per flow. At 200 flows that is 210 threads against
  1 011, 1 connection against 401, and 26 MB against 140. A flow is running 11 ms
  after spawn, against 1.7 s. The flow hop holds its rate, ten flows run about 10 %
  faster, and the 5 ms flusher floor is gone, with `publish_confirmed`,
  `fetch_iter_flushed` and the second connection for acks. The costs: the binary
  grows from 9.9 to 11.2 MB, RSS at one flow from 9.2 to 10.2 MB, and the MQTT
  loopback falls from about 2 400 to 2 070 round-trips/s. Existing streams,
  consumers, buckets and snapshots work as they are, and v0.3.6 reads back what this
  version writes. **To upgrade:** a NATS user with a publish allow-list needs
  `_INBOX.>` on it. Without it nothing is ever acked and everything redelivers; the
  log names the permissions violation.
- **`connectors/mq` and `connectors/amqp` compile the same module**, and
  `connectors/amqp` moves to rustls 0.23.

## [0.4.0] — 2026-11-06

A security release: upgrade from any 0.3.x, and rotate any secret a shared or
agent-facing deployment could have exposed. It is a minor release because of one
breaking change to the HTTP API in governed mode, under Changed.

### Security
- **An event field in an `emit` subject could inject NATS protocol.** The subject
  reached the wire as it was, so a line break in a field of an event turned the
  rest of that field into protocol commands, within the permissions of the
  runtime's NATS user. Through `http-in` this needed no credential: a flow that
  builds a subject from an event field let an anonymous POST publish anywhere or
  purge a stream. No shipped flow or template does this; check the flows of your
  own that do. `emit` now refuses a subject with whitespace or a control
  character: the run fails and the message reaches the DLQ. `http-in` answers 400
  on such a suffix.
- **Secret values left through every path that shows a run.** In v0.3.6
  preview, `vejas_run_flow`, flow-as-tool, shadow-replay, time-travel, canary
  and golden capture evaluated flows with the real secret store and returned
  the result. `GET /preview`, which needs no token, returned any variable
  holding a secret. In governed mode, `vejas_time_travel` handed the value to an
  agent holding only `VEJAS_TOKEN`, through a candidate that emits it. These
  paths now evaluate `secret()` to the placeholder `<secret:path/key>`,
  fail-closed as before, and a real run still gets the value. Rotate any secret
  that a shared or agent-facing deployment could have exposed this way. A branch
  comparing with a secret now takes the not-equal path in shadow.
- **rustls-webpki 0.103.15 → 0.103.16 and webpki-roots 1.0.9 → 1.0.11**, for
  RUSTSEC-2026-0382 and -0381 (certificate paths through distrusted emSign
  intermediates). The TLS stack of the runtime's HTTP client and of MQTT over
  TLS rejects them again. The sync `nats` client keeps rustls-webpki 0.102 and
  its OS trust store, so -0382 stays ignored there, with the reason in
  `.cargo/audit.toml`, until the move to async-nats.

### Fixed
- **A burst of connections could silently kill `http-in`.** When the OS refused
  a thread (a pids limit, memory), `thread::spawn` panicked in the accept loop:
  the connector stopped for good, while `/healthz` said 200 and the topology said
  `running`, `restarts: 0`, `last_error: null`. Reproduced on the v0.3.6 image
  with `--pids-limit=64` and 300 idle connections. `http-in` now holds at most
  `MAX_CONNECTIONS` (default 512) and answers 503 past it, gives a request 30 s
  to arrive, and drops one connection when no thread is available. The panel
  port has the same bound (`VEJAS_HTTP_MAX_INFLIGHT`, default 256). Refusals
  count in `vejas_http_rejected_total`.
- **A panic in a unit no longer ends its supervision.** It takes the path of
  any other failure: `restarting`, the message in `last_error`, backoff, another
  attempt. Supervisor threads carry the unit's name, so a panic in the log says
  which unit it was.
- **The panel could not approve when `VEJAS_TOKEN` was set.** Approve and Reject
  got a 401 from the write gate, because the panel holds the approval token and
  never the agent's. A valid `X-Approval-Token` now answers the write gate on
  the routes that belong to the human.

### Changed
- **Breaking, governed mode only: replaying and discarding dead letters are human
  acts.**
  `vejas_dlq_replay` and `vejas_dlq_purge` are refused, and `POST /dlq/replay`
  and `/dlq/purge` answer 409 without `X-Approval-Token`. They used to accept
  `VEJAS_TOKEN`, which the agent holds. The last step of the self-healing loop
  moves to the panel in governed mode (ADR-0024 Amendment A). Outside governed
  mode nothing changes.
- Replays and purges are now recorded in `VEJAS_AUDIT`, as the guide already said.

### Corrected
- The production line (README, vejas.dev, launch kit) claimed two production
  customers collecting NIS2 supplier-compliance evidence across eight EU
  countries. Checked in Reglyze's production on 2026-10-15: the collection cell
  has run there since August, with Microsoft 365 and EDR collectors mapped to
  four national laws (IT, PT, HR, PL), and no customer has connected a source
  yet. The line now says that.

## [0.3.6] — 2026-10-14

### Added
- **`vejas-runtime --version`** (or `-V`) prints the version and exits. It
  used to start a runtime, like any argument the binary does not know, so
  `docker run IMAGE vejas-runtime --version` stayed up instead of answering.
  `e2e/detect` D3 checks it.

### Security
- **rustls 0.23.43 → 0.23.46** in the runtime, for RUSTSEC-2026-0285 (TLS 1.3
  handshake messages accepted across encryption levels), -0346, -0348 and
  -0349. rustls is the TLS stack of the runtime's HTTP client (http-poll,
  oauth-poll, webhooks, Vault) and of MQTT over TLS.
- **Dependency advisories are checked in CI.** `scripts/audit.sh` runs
  cargo-audit on every `Cargo.lock` in the repo, the runtime and each
  connector, on every push and once a day. Six advisories against rustls 0.22
  and rustls-webpki 0.102 remain: they come with the sync `nats` 0.25 client,
  which has no patched release, and moving to async-nats removes them.
  `.cargo/audit.toml` lists them with the reason none is reachable here, as
  well as idna 0.1.5 in the AMQP connector (via amiquip).

## [0.3.5] — 2026-09-24

### Changed — no cliff past ten thousand open correlations (varpulis #289)
- **A correlation with many sequences open at once no longer falls off a
  cliff.** The engine swept every partition's open runs on each event, to
  expire them and confirm absences; since varpulis #289 it keeps their
  deadlines in order and visits only the partitions with one due.
  `bench/detect.sh` (`PROGRAM=sequence`), against v0.3.4 in the same
  session: 30 000 open went from 2 080 to 14 500 events/s (and 145 to about
  100 MB), 10 000 from 11 900 to 22 000, 1 000 from 19 600 to 26 000; a
  hundred thousand open now runs at 11 000 events/s in 450 MB. The sizing in
  `bench/README.md` and `concepts/detects.md` is re-measured: what bounds a
  unit is memory, about 4 KB an open sequence.

### Fixed — a cancellation on a named pattern (varpulis #288)
- **`.not(C)` on a stream that reads a named pattern cancels its runs.** It
  was accepted and silently did nothing, so `Unacked.not(Cancel)` still
  raised the cancelled orders. It now cancels them as it does on an inline
  sequence, per partition when the pattern has one.

## [0.3.4] — 2026-09-24

### Fixed — an absence is raised when its deadline passes (varpulis #287)
- **"An order not acknowledged within 4h" (`-> NOT Ack ... within 4h`) is
  raised when the four hours are over**, by the first event that takes the
  event time of the pattern's types past them or, when nothing more comes at
  all, about a grace (`VEJAS_IDLE_CLOSE_SECS`) after them. It used to wait
  for the next event that reached the pattern itself: on subjects that went
  quiet after the order, never. `e2e/detect` D8 covers it: an order, an
  acknowledged order, then silence; the previous runtime raises nothing.
- **An absence the unit was waiting out when it stopped is still raised
  after the restart.** The snapshot kept the open sequence but not what its
  negated step waited for, so after a restore the acknowledgement no longer
  cancelled it and the deadline dropped it without an alert. `e2e/detect`
  D9 covers it: an order, kill -9 with the order in the snapshot, restart,
  silence; the previous runtime never raises it.

## [0.3.3] — 2026-09-24

### Fixed — a window on a quiet source closes
- **A window fed by a source that goes quiet closes**: a detect unit sets an
  idle grace, `VEJAS_IDLE_CLOSE_SECS` (60 seconds by default, 0 turns it
  off). Once a subject's type has sent nothing that long, its event time
  moves on with the wall clock, less the grace, and the unit checks while it
  has nothing to read. A brute force on a sparse source (VPN logons, one
  application's log) was raised only when that source spoke again; it is now
  raised about a grace after its window ends. The types' clocks are in the
  unit's snapshot, so a restarted unit closes the windows it restored on time
  too (varpulis #286). `e2e/detect` D7 covers it: three VPN failures, then
  silence; the previous runtime never raises it.

## [0.3.2] — 2026-09-23

### Fixed — detect units, from the Varpulis engine (varpulis #284, #285)
- **A time window closes when event time passes its end**, on the next event
  of the types feeding it, not only when a later event reaches that same
  window. A window over a filtered stream used to wait for the next event
  passing the filter, a partitioned one for the next event of the same
  partition: a brute force counted per address that ended in a successful
  logon never raised its count in a running unit. A window fed by several
  types waits for the slowest of them; a type that goes quiet holds back only
  the windows it feeds (with `.watermark()` it used to hold back every
  window). Windows close upstream first, so a count's alert reaches the
  windows and correlations above it in time.
- **A sequence step that names a derived stream reads what that stream
  outputs**: over an aggregate it matched the raw events instead of the
  results, a second `.where()` of the stream was lost, and a first step's own
  filter replaced the stream's instead of adding to it.

## [0.3.1] — 2026-09-23

### Fixed — detect units, from the Varpulis engine (varpulis #277, #279, #281)
- **A sequence with a closure followed by a step** (`A -> all B -> C`) no
  longer matches before C. Under the default `.each()` it emitted a complete
  match at every B, with or without a C; the brute-force example alerted on
  failed logins alone. Matches now come when C arrives, one per closure event.
- **`.stnm()` now keeps an event from opening a second run** when a run
  already took it, so `.stnm().longest()` makes one alert of a brute force of
  any length.
- **A condition on a field the event does not carry is false** in `.where()`,
  as it was in a sequence step: `a == "x" or ends_with(b, "y")` fired only
  when `b` was present, and `selection and not filter` dropped events lacking
  the filter's field.
- **A program with a lambda (`arr.filter(x => ...)`), `a?.b` or a timestamp
  literal no longer aborts the process** with a stack overflow, which took
  every unit of the runtime down with it.
- **`vejas-runtime vpl-check` and the MCP tool `vejas_vpl_check` run the
  engine's semantic validator**: an unknown function (E050), a misspelled
  event type once types are declared (E033), a regular expression that cannot
  compile (E052) and an unbounded closure (W003, a warning) are reported with
  their line. They checked parse and load only.

### Added — in VPL
- Single-quoted raw strings (`'\AppData\Local\Temp\'`, `''` for a quote),
  `regex_match(s, pattern)`, and backticked field names (`` `cs-uri-query` ``)
  for web and proxy logs. With them, rules converted from Sigma by
  `sigma convert -t varpulis`
  ([pySigma-backend-varpulis](https://github.com/varpulis/pySigma-backend-varpulis))
  run as detect units.

## [0.3.0] — 2026-09-22

### Added
- **The detect demo** (`e2e/detect-demo/`): a signature and a behavioural
  sequence on the same Sysmon bus, four asserted beats — both fire on PsExec
  under its own name, the signature alone goes quiet when the binary is
  renamed, and a `kill -9` between the two halves of a sequence does not cost
  the alert. Runs in CI.
- **Detect units** (ADR-0031): a VPL program under `detects/`, run by the
  Varpulis CEP engine embedded as a library — sequences, Kleene closures,
  negation, `.within()` in event time, windows, joins, forecast — with the
  contract a flow has: one durable consumer over its `.from()` subjects
  (stream order, so a sequence across subjects survives a backlog; several
  subjects need NATS 2.10), emit before ack, poison to the DLQ. `vejas-runtime vpl-check <file>` and the MCP tool
  `vejas_vpl_check` give the engine's verdict; `/topology` lists the units
  under `detects`; CI checks every `.vpl` and runs `e2e/detect/run.sh`. The
  engine adds no async runtime to the binary (5.9 → 8.1 MB). Measured:
  18 643 evt/s on the merge evaluation's program (16 publishers,
  64 000 events; the flow unit runs it at 16 182). A unit with state (a
  sequence, a window, a join) snapshots it to the object store
  `VEJAS_DETECT_STATE` with the stream sequence it stands for
  (`VEJAS_SNAPSHOT_SECS`, `VEJAS_SNAPSHOT_ACKS`) and, on restart, restores it
  and resumes its consumer after that sequence: what was acked since replays,
  at least once. Not yet: the panel graph and the business surface of a VPL
  program. See the book, *Detect units*.

### Changed
- The flow consumer loop no longer waits on itself: the pull request is
  flushed the moment it is made instead of sitting behind the sync client's
  5 ms flusher floor, messages are processed as they arrive instead of after
  the whole batch has landed, the next pull is kept in flight while a batch is
  processed, acks go out on a connection of their own, and the trace ring
  derives an event's preview on read instead of serialising every message a
  second time. Isolated flow hop 8 110 → 13 652 evt/s; the merge evaluation's
  flow 9 003 → 16 133 evt/s (16 publishers, 64 000 events, same box). The
  contract is unchanged — publish before ack, at-least-once (transport
  invariants T1–T5 pass; kill -9 mid-stream: 20 000/20 000 with 4
  duplicates, 0 lost). New on `/metrics`: `vejas_fetch_rounds_total`,
  `vejas_fetch_messages_total` and `vejas_round_seconds_sum{phase}` say where
  a unit's time goes. See `bench/README.md`, findings #6 and #7.

### Fixed
- `vejas-sap-rfc` (connectors/sap-rfc): a lost RFC conversation no longer
  poisons the connector for the rest of its life. The gateway (or a NAT in
  between) closes RFC connections left idle for a while; every later call then
  failed with `RFC_COMMUNICATION_FAILURE … no conversation found` until the
  process was restarted. The connector now pings a connection idle for more
  than a minute before using it, and when a call still finds the conversation
  gone (`RFC_COMMUNICATION_FAILURE`, `RFC_CLOSED`, `RFC_INVALID_HANDLE`) it
  reopens the connection and replays the call once. `SAP_RFC_TEST_HOOKS=1`
  enables `{"op":"_drop"}` to exercise that path.

## [0.2.0] — 2026-08-24

A security-hardening release. The write gate is now keyed on what a flow
actually *does* to the bus — not the HTTP verb — closing four HIGH findings from
an independent adversarial audit (R7). Adds the service-composition guide with an
executable CI guarantee, and corrects the published production numbers.

### Security — R7 audit (four HIGH, all fixed and frozen in CI)
- The write gate authorizes by **mutation, not HTTP verb**: it keys on
  `Program::writes_bus()`, an exhaustive AST walk over `emit` *and* `invoke`, so
  a bus write can no longer slip through a non-POST route (Finding A), a dynamic
  emit subject (Finding A′), or an invoke-mediated read (Finding A″). The
  fail-closed guarantees are frozen as end-to-end tests.
- `/connectors/new` is gated behind governed mode + the cluster guard, closing a
  connector-bypass path to command execution (Finding B).
- The three-way audit pass (A / A′ / A″ / B, plus the S4-1 secret-exposure note)
  is recorded in the security-audit scope.

### Language & docs
- **Composing services**: a new concept page for `invoke` (pipeline-merge
  composition) and cross-package `EXPORTS`, backed by an executable guarantee in
  CI — a service invoked from a flow merges its output into the caller, and the
  doc-contracts leg fails if that ever drifts.

### Corrected & honest
- Published numbers re-measured, not claimed (binary size, cold start, latency
  percentiles), each linked to its bench script.
- The Reglyze production line made accurate: young but real — two production
  customers, collecting NIS2 supplier-compliance evidence across eight EU
  countries today.
- Launch distribution kit added (`docs/launch/`): Show HN as a URL post + a
  seeded first comment.

## [0.1.0] — 2026-08-23

First tagged release. The platform is public, measured, certified and in
production (NIS2 evidence collection across four EU countries).

### Runtime & language
- One Rust binary on NATS/JetStream — the only infrastructure dependency.
- VejasScript: a pure per-event language; the business surface (thresholds,
  transcoding tables, rules) is extracted from the code and edited by domain
  experts in the panel, no code touched (ADR-0001, ADR-0005, ADR-0019).
- The runtime **is** the MCP server: agents read the language, write flows,
  test them, and they land running (ADR-0006).

### Delivery & operations
- At-least-once, every hop persisted; dead-letter queue with explicit replay
  (ADR-0015). Observability: Prometheus `/metrics` + optional OTLP (ADR-0016).
- Clustering with no coordinator: competing consumers, singleton leases,
  cluster-wide version promote measured at 60 ms, lossless (ADR-0020/0021).
- Change safely: time-travel over real traffic, shadow canary, audited
  promote/rollback; governed mode where agents propose and a human approves
  with a distinct credential (ADR-0021, ADR-0024).

### Connectors
- Twenty-one certified recipes admitted by CI; brokers as first-class
  citizens — MQTT and AMQP/RabbitMQ certified against real brokers each run,
  Kafka and IBM MQ under stated exceptions with real-instance verification
  (ADR-0022/0023/0025/0026). SAP and Salesforce standalone binaries (ADR-0014).

### Container image
- The release image is published to `ghcr.io/cpoder/vejas-runtime`
  (`:v0.1.0` and `:latest`).

### Measured (8-core dev machine; `bench/`)
- Cold start 11 ms · 6–8 MB RSS · end-to-end p50 2 ms uncongested ·
  2 285 rt/s through a real MQTT broker · cluster promote 60 ms, lossless.

### Security
- Secrets never literal (ADR-0008). Write surface behind an optional bearer
  token; governed mode adds a distinct approval token. Path traversal
  (including symlink escape) contained and regression-tested in CI.

[Unreleased]: https://github.com/cpoder/vejas/compare/v0.7.0...HEAD
[0.7.0]: https://github.com/cpoder/vejas/releases/tag/v0.7.0
[0.6.0]: https://github.com/cpoder/vejas/releases/tag/v0.6.0
[0.5.1]: https://github.com/cpoder/vejas/releases/tag/v0.5.1
[0.5.0]: https://github.com/cpoder/vejas/releases/tag/v0.5.0
[0.4.0]: https://github.com/cpoder/vejas/releases/tag/v0.4.0
[0.3.6]: https://github.com/cpoder/vejas/releases/tag/v0.3.6
[0.3.5]: https://github.com/cpoder/vejas/releases/tag/v0.3.5
[0.3.4]: https://github.com/cpoder/vejas/releases/tag/v0.3.4
[0.3.3]: https://github.com/cpoder/vejas/releases/tag/v0.3.3
[0.3.2]: https://github.com/cpoder/vejas/releases/tag/v0.3.2
[0.3.1]: https://github.com/cpoder/vejas/releases/tag/v0.3.1
[0.3.0]: https://github.com/cpoder/vejas/releases/tag/v0.3.0
[0.1.0]: https://github.com/cpoder/vejas/releases/tag/v0.1.0
