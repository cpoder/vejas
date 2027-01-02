# Changelog

All notable changes to Vejas are recorded here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/); versions follow
[Semantic Versioning](https://semver.org/spec/v2.0.0.html). While the major
is `0`, minor versions may carry breaking changes — they are called out here.

## [Unreleased]

### Security

- **The HTTP server has the two fixes of tiny_http 0.12.2** (RUSTSEC-2026-0729,
  RUSTSEC-2026-0730), in the copy of that library that the runtime is built
  with. A request whose header holds a control character other than a tab, a CR
  alone included, is answered 400. So is one whose header's name is no token,
  such as `X[0]` or `X@y` (a client that sends one has to rename it), a request
  line with a CR, and a chunked HTTP/1.0 request. 0.10.0 already answers 501 to
  a `Transfer-Encoding` other than `chunked`, and puts no text of a request in a
  header of its answers.

### Added

- **Sort, patterns, digests and ids in a flow.** `sort(list, path, "down")`,
  `matches`, `capture` and `rewrite` with a pattern written in the file
  (`capture` takes one that names a group), `hash`, `hmac` and `uuid`. A
  search of a long text with a long pattern is refused. See the language
  reference and "Signing a request" in the guide "Texts that are not JSON".
- **Files in a folder** (ADR-0056). `driver "file-poll"` publishes each file
  that comes into a folder once, as `{name, size, modified, body}`, then moves
  or removes it; `driver "file-out"` writes a file from a message, which a
  reader of the folder never sees half written. A file that has waited ten
  minutes to be taken is said, with the reason, and so is a ready file whose
  file is not there. A name that the pattern takes and is no file, as a link or
  a folder, is said and counted by the connector's test. While the folder takes
  nothing, `file-out` holds its
  messages. See the guide "Files in a folder". A text larger than a message of the bus is published in parts
  with `SPLIT`, in order, each a run of its records with the header before them.
  `file-out` refuses a part of such a file, and writes a file in one part. A
  change of rights or of times alone does not end a take in parts. A folder of
  the machine that does not answer is said by a line, in `/topology` and by a
  `silent` event, and the connector test of one ends after 30 s.
- **Files on an SFTP server**: `URL = "sftp://files.example.com/in"` in
  `file-poll` and `file-out`, with a password or a key, and always with the key
  of the server, which the connector test shows. It goes through the system's
  `ssh`, which the image now has. See the guide's section "On an SFTP server".
- **Turns at the times of a calendar** (ADR-0060). `timer`, `http-poll`,
  `oauth-poll`, `exec-source`, `file-poll` and `sql-poll` take `CRON`, five
  fields, with `TIMEZONE`, instead of `INTERVAL_SECS`. A timer's tick then has
  the `date` of its turn in the zone, and `MISSED` says what is done with turns
  that were missed. A poll's turn that fails is taken again within the hour.
  `GET /topology` and the panel say the next turn. See the guide "Work at given
  times".
  A turn of `oauth-poll` that is taken again reads only the pages that could not
  be read.
- **A PostgreSQL database from a flow** (ADR-0055). A service that declares
  `driver "sql-rpc"` runs the statements written in it, in one transaction, and
  a flow calls it with `invoke`: each `{name}` is bound as a value, and
  `e.code` says in a `catch` what the server refused. `READS = true` makes the
  transaction read only. A flow on the bus keeps its message while the database
  is down or refuses the login. See the guide "A database from a flow".
- **Values that differ between machines** (ADR-0063): `URL = config("erp/url")`
  reads `environments/<name>.json`, `VEJAS_ENVIRONMENT` naming the file, with
  the variables of the process laid over it: `VEJAS_CONFIG_ERP_URL` gives
  `erp/url`, also in `config("erp")`. An empty variable is none, and the log
  names one that no file reads. A reload starts again the units whose values
  changed, `check` reads the project under each environment, and the panel
  shows each value with its name, its file and its variables. The Helm chart
  takes `environment`. See
  [A test machine and production](docs/book/src/guides/two-machines.md).
- **A service that only reads can keep its answers for a while**:
  `CACHE_SECS = 600` beside `READS = true`, in `http-rpc` and `sql-rpc`. Calls
  that ask the same in that time are answered without calling the system. The
  trace of a run, `/metrics` (`vejas_service_answers_total`,
  `vejas_service_kept_bytes`), `/topology` and the panel say it. See "An answer
  that is kept" in the book.
- **A connector writes each message in a PostgreSQL database** (ADR-0058).
  `driver "sql-out"` runs the statements of its manifest for each message of a
  subject, without a flow. The messages that wait are written together, in one
  transaction. `ONCE` names a table that keeps a message from being written
  twice. While the database is down the connector holds its messages. See the
  guide "Messages into a database".
- **A connector makes a message of each row of a PostgreSQL table** (ADR-0059).
  `driver "sql-poll"` runs one statement that takes rows out of their table and
  returns them (`delete … returning`, or an `update` that marks them), publishes
  each one, and commits once the bus has them all. A row whose take is undone
  comes again under the same id; one that changed since is offered under its
  former ids first, so that a message that comes late is dropped. `KEY_FIELD` and `TIME_FIELD` give the key and
  the time of the messages. See the guide "Rows of a table into messages".
- **A Helm chart** (ADR-0057), in `deploy/helm/vejas`. It runs instances of the
  runtime on a Kubernetes cluster, against a NATS server installed on its own:
  flows from ConfigMaps or from an image built on the published one, governed
  mode, an optional Ingress. It needs Kubernetes 1.27 and Vejas 0.11.0 or later.
  A pod has the time that `VEJAS_DRAIN_SECS` and `VEJAS_STOP_SECS` add up to,
  and 5 s more, to stop, 15 s at least. See the guide "Kubernetes".
- **A shown run says what the flow answers.** `vjs-run` prints a `respond` line
  after the emits, a golden case holds the answer under `expect_respond`,
  `vejas_run_flow`, `GET /preview` and `vejas_preview` give `respond`, a case
  captured from an event keeps it, and the page of an `api` flow shows what it
  answers its sample.
- **Bodies that are not JSON** (ADR-0054). A flow sends and reads CSV, XML,
  text in another encoding than UTF-8 and files, and says what each one is.
  - `BODY`, a setting of `http-out` and of a service on `http-rpc`, sends the
    characters of a JSON string (`"text"`) or the bytes that its base64 holds
    (`"base64"`), under the `Content-Type` that `HEADERS` say.
  - `decode(base64, encoding)` and `encode(text, encoding)` read and write
    `utf-8`, `us-ascii`, `iso-8859-1`, `iso-8859-15`, `windows-1252`,
    `utf-16le`, `utf-16be` and `utf-16`.
  - A service's answer is read by the charset that its `Content-Type` names.
    Where the bytes are not UTF-8 and no such charset reads them, the answer
    also holds `base64`, the bytes.
  - In an `api` flow, the third part of `respond` gives the answer its type:
    `respond 200, text, {type: "text/csv"}`, with `base64: true` for bytes. A
    browser shows HTML and XML as a page of another site.
  - Refused, with a sentence that says it: `BODY` with no `Content-Type`, a
    text under a `charset` that is not UTF-8, a value that `BODY` cannot send,
    a byte or a character that an encoding does not have, and a third part of
    `respond` outside an `api` flow.
  See [Texts that are not JSON](https://vejas.dev/docs/guides/files-and-documents.html).
- **A flow reads and writes an XML** (ADR-0054). `read_xml(text, model)` gives
  the document that the model makes of the text, and `write_xml(value, model)`
  writes it, in the model's order. A key is an element's name, `"@id"` an
  attribute, `"#text"` the element's own text, `[ … ]` what comes several times,
  and `"@xmlns:s"` the address that a prefix stands for. A text that is no XML,
  a document type and a document that contradicts the model are refused with
  their line and their place in the model. There is no XSD, XPath nor XSLT.
- **`vejas-runtime model <file>` prints the model of a sample**, an XML or a CSV,
  to paste into a flow (ADR-0054). Every kind is `"string"`, and for an XML the
  command names the elements that came once: what a sample cannot tell is left
  to you. The sample stays on your machine.
- **A flow reads and writes a CSV** (ADR-0054). `read_csv(text)` gives a list of
  documents, one a row, with every value a text. `read_csv(text, model)` gives
  the columns of the model, each a `string`, a `number`, an `integer` or a
  `boolean`, and `write_csv(rows, model)` writes the text, in the model's order.
  Both take `{separator: ";", header: false}` after the model. What does not
  hold is refused with its line or its row: lines of unequal width, a quote left
  open, a carriage return alone, a column that the file lacks, a cell that is
  not of its kind, and a key of a row that the model does not have.
- **`received()`: when the message, the request or the call arrived** (ADR-0053),
  an instant such as `2027-01-01T00:39:12.123Z`. A flow writes "received at" or
  "due in 15 minutes" and gives the same at each run: a bus message has the time
  the stream stored it, at every delivery, at the replay of its dead letter, on
  a canary and in a time travel; a tool that acts sends what its card showed,
  however late it is approved; an `api` flow has the time its request came. A
  golden case says it (`"received"`, which a captured case holds), `vjs-run`
  takes it as a third argument and `vejas_run_flow` as `received`. The trace
  record of a run that asked for it has `vejas.received`, and a dead letter
  keeps `received`. A connector's or a service's settings and an UPPERCASE
  constant cannot call it.
- **Dates, amounts and pieces of text in a flow** (ADR-0053). `time`, `day`,
  `format`, `later`, `earlier` and `between` read a date by a pattern in a
  zone, move it, count from one to another and write it; `format` also writes a
  number (`#,##0.00`, `000000`), and `slice` takes characters out of a text. An
  instant and a day are texts that compare as time does. No zone, unit or
  format is guessed, a literal pattern that would give a wrong date
  (`dd/mm/yyyy`) does not load, the zone database is the one built into the
  program, and a flow still has no clock. See
  [Dates and amounts](https://vejas.dev/docs/guides/dates-and-amounts.html).
- **The room of a cluster is written.** `cluster init --store <size>` says how
  much each server of the bus keeps at most (`max_file_store`, half of the free
  disk by default), `join` gives the new machine the same, and the stream of the
  messages has a limit below it. `cluster status` says when a server is near that
  limit, and names one that is past it, with what to do.
  [How much it keeps](https://vejas.dev/docs/guides/three-machines.html#how-much-it-keeps)
- **`VEJAS_STREAM_MAX_BYTES`** bounds the runtime's stream: full, it refuses what
  comes and lets go of nothing. A line and an event say it from 80 % on and when
  it is full, and `vejas_stream_bytes` and `vejas_stream_max_bytes` are its
  figures.
- **A cluster of three machines, made by commands.** `vejas-runtime cluster
  init` writes the folder of the first machine, `cluster invite` and `cluster
  join` bring each of the others with the passwords, the settings and the
  workspace, `cluster status` says in a sentence how the cluster is and what to
  do, and `cluster forget` takes out a machine that will not come back, or
  replaces it with `invite --in-place-of`, and with `--with-its-name` lost
  machines come again when too few are left to forget one. What a removal would
  lose is said and asked before. No certificate is made and no file is copied
  by hand. The guide
  [Three machines](https://vejas.dev/docs/guides/three-machines.html) goes from
  nothing, or from one machine that runs, to such a cluster. See
  [a cluster of three machines](https://vejas.dev/docs/reference/command-line.html#a-cluster-of-three-machines)
  and ADR-0046.
- **The runtime's log as JSON.** With `VEJAS_LOG_FORMAT=json`, each line of the
  log is one object with its time, its unit and its message, masked as in the
  text log, for a log collector. In both formats a panic is now one line of the
  log, masked like the others. See
  [the log](https://vejas.dev/docs/guides/observability.html#the-log).
- **Named clients of the API flows.** `VEJAS_API_CLIENTS_FILE`, optional, names
  each client with the SHA-256 of its keys and the routes it may call. With it,
  `/api/…` asks every request for a credential, and a client's key opens its own
  routes and nothing else. The flow reads `request.caller`, the trace of a run
  holds `vejas.caller`, and every reload (`POST /reload`, `vejas_reload`, the
  control subject's `reload`) reads the file again. `vejas-runtime check` counts
  a wrong file as refused. See
  [who may call](https://vejas.dev/docs/guides/expose-an-api.html#who-may-call)
  and ADR-0049.
- **A flow's tool that only reads runs, and answers** (ADR-0045). The runtime
  says of each flow's tool whether it only reads: `vejas-runtime check` prints a
  line for it, `tools/list` gives `annotations.readOnlyHint`, and a service of
  `http-rpc` that says `READS = true` (with `METHOD` `"GET"` or `"HEAD"`) has
  `reads: true` in `/topology` and a mark on its page in the panel. A call of
  such a tool over `/mcp` runs it: it calls its systems and answers the body of
  its `respond`, `{}` without one, in place of `{"emits": []}`, with
  `isError: true` for a status of 400 or more and for a run that fails. Each run
  is in the trace record whatever the sampler says, and with `VEJAS_TRACES=off`,
  or while the bus refuses the record's stream, the call is refused and nothing
  is called. A search of the record finds a run by the tool's name and by the
  caller's trace id. One run calls a system
  `VEJAS_TOOL_CALLS_MAX` times at most (20). A tool that acts: below. A
  declaration that already sets a name `READS` of its own now sets this
  setting.
- **A flow's tool that acts waits for a person** (ADR-0045). With
  `VEJAS_APPROVAL_TOKEN` set, a call over `/mcp` runs the tool up to the call
  that acts and answers an action, with the card a person reads: the call, the
  messages and the marks, and what was read. Approved once, it makes the call,
  sends and remembers, and the queue and the audit say what was done. The same
  call made again while its action waits or runs answers that action. The
  outcome is `done`, `failed` or `unknown`, and says what became of the call
  (`accepted`, `refused`, `unclear`, `no answer`, `not sent`) and which
  messages and marks got there. A status that the service does not take is
  `refused` when it is a 4xx; else it is `unclear`, and the action `unknown`.
  `GET /proposals/{id}` gives whole what a card may cut while the action waits
  or runs; an ended action keeps its card, and nothing it read. An action
  expires after `VEJAS_ACTION_TTL_SECS` (900), and when the code of its tool or
  a value of its environment that it reads changed since the call; what runs
  reads the values that were checked. It fails, and makes nothing, when a key
  that `seen` found new for the card was remembered since. `vejas_proposals`
  takes an `id`. Without the token the run is shown, with a `note`. In a
  cluster, upgrade every instance before an agent asks. In the panel's **To
  review** page, an action's card says what approving does and the time left,
  and once decided what became of it.
- **Tokens of an identity provider on the API's routes.** In the file of
  clients, `@tokens` names a provider (`issuer`, `audience`, `keys`) and a client
  says with `token` which claims are its own. An `RS256` or `ES256` token of the
  provider then opens that client's routes, and nothing else. The metric
  `vejas_api_token_keys_read_timestamp_seconds` says when the provider's keys
  were last read. See
  [with an identity provider](https://vejas.dev/docs/guides/expose-an-api.html#with-an-identity-provider)
  and ADR-0051.
- **Three copies of every stream, bucket and store: `VEJAS_REPLICAS`**
  (ADR-0046). 1 by default, 3 or 5 on a cluster of that many NATS servers at
  least; set it on every instance and on the standalone bridges. What is made
  then has that many copies, and a deployment goes on when one server of three
  is lost. What exists keeps the copies it has: the runtime names at its start
  those of the deployment that have fewer, and the guide "A bus of three
  servers" says how to raise them.
- **`GET /readyz`, for a load balancer** (ADR-0046). On the runtime's port and
  on an `http-in` port: `200` when the instance takes requests, or `503` with
  why (starting, stopping, the bus is not reached, the bus does not answer, and
  in a cluster the published versions are not read yet).
  `VEJAS_DRAIN_SECS`, 0 by default, keeps an instance serving for that long once
  a stop is asked, `/readyz` answering `503` from its start: with a balancer in
  front, set it, and give the orchestrator longer than the drain and the stop
  together. See
  [behind a load balancer](https://vejas.dev/docs/guides/clustering.html#behind-a-load-balancer).
- **The runtime serves TLS from a certificate and its key**
  (`VEJAS_TLS_CERT_FILE`, `VEJAS_TLS_KEY_FILE`): the panel, the API and `/mcp`
  speak TLS 1.2 and 1.3, under the same limits as in clear. The handshake
  counts in the time of the first request's head. A certificate that is renewed
  on disk is taken with no restart, within a minute or at `POST /reload`.
  With `VEJAS_TLS_CLIENT_CA_FILE`, every client presents a certificate that one
  of its authorities signed. The ports of `http-in` sources stay in clear.
  A change of those authorities reaches the connections that are open, and the
  log and `/metrics` say when the served certificate ends.
- **A connector's own authority and client certificate** (ADR-0052). `CA`,
  `CLIENT_CERT` and `CLIENT_KEY`, the settings of `kafka-in` and `kafka-out`,
  are now read by `http-poll`, `oauth-poll`, `http-rpc`, `http-out`, `mqtt-in`
  and `mqtt-out` too. The HTTP drivers take renewed files within the hour, or
  within a minute once a certificate was refused. An error of a system's
  certificate says what to do. See
  [certificates](https://vejas.dev/docs/concepts/connectors.html#certificates).
- **A trace says why a message was tried again.** The hop of a message that
  passed after a try that failed, or after a hold, has the error of the last
  try that failed in `vejas.hold.last_error`, beside `vejas.hold.tries`.

- **A flow says the shape of what it takes** (ADR-0061). `EVENT = {id:
  "string", qty: "integer", note?: "string"}` is checked before the first
  statement: a message of another shape is a dead letter at once, an `api`
  request gets 400 and a tool a failed call, each with every reason.
  `check(value, MODEL)` does the same for any value. The tool's `inputSchema`
  and the API's description come from it. See
  [what a flow takes](https://vejas.dev/docs/concepts/flows.html#what-a-flow-takes).

### Changed

- **The program is smaller: 19.3 MB**, 26.2 in 0.10.0, and the runtime takes about a
  fifth less memory. It is built for size, and CI holds the 20 MB of ADR-0037. A
  message costs it 12 to 13 % more instructions.
- **The check refuses what a start refuses.** `vejas-runtime check`, the panel and
  the tools refuse what a connector refuses from its settings alone, as `READY`
  beside `SETTLE_SECS`, or a `CA` with `TLS = false`, where the file writes the
  values out. A value that is computed, or a secret, is left to the start.
- **A constant named `EVENT` is the shape of what a flow takes**: a file that
  gives that name another use does not load. Give the constant another name
  ([upgrading](https://vejas.dev/docs/guides/upgrading.html)).
- **The start of a computed subject is looked at whole when the flow loads**: an
  `emit f"vx.a b.{x}"` is refused as the same literal is. Each of its runs
  failed.
- **A service's answer is read by the charset that its `Content-Type` names**,
  where that is one of the encodings of `decode`, and no longer as UTF-8
  whatever it says. JSON in UTF-8 is read as before. A flow that calls a system
  whose type names one charset and that sends another has to read the bytes again
  ([upgrading](https://vejas.dev/docs/guides/upgrading.html)).
- **An answer in gzip is decompressed by the runtime itself**: one with no byte,
  a 204 or the answer to a `HEAD` among them, is an empty body whatever its
  `Content-Encoding` says.
- **A status that a service does not take refuses the call, whatever comes of the
  answer's body**: one cut short or over its bound changes nothing there.
- **A byte order mark of UTF-8 is none of an answer's `body`**, and a body that
  is one whole number too long to keep all its digits, under a type that is not
  JSON, is its text.
- **The API's description lists the statuses that a flow answers**: those its
  `respond`s write, with their usual reasons, and `default` where one is
  computed. `API_RESPONSE` types the lowest of the 2xx, else what is computed.
  A client generated from the description sees these statuses.
- **A unit waits when the bus has no room for what it emits.** A stream that is
  full and discards new messages, a server with no storage left or a stream with
  no leader no longer fails the run: a flow or a detect unit holds on `the bus`,
  sends the same emit again until it is stored, and acks its message then. The
  run is not run again. Alerts on dead letters no longer tell that the bus is
  full: watch holds (`vejas_flow_held{service="the bus"}`). A refusal about the
  emit itself, or about one subject of its stream, is handled as before.
- **Sources leave room for what flows send.** From nine tenths of the limit of
  the runtime's stream on, webhooks get 503 and sources wait; a hold on the bus
  probes every 5 s at most; and the letter of a message whose emits waited says
  that it ran
  ([how it is said](https://vejas.dev/docs/guides/observability.html#a-stream-that-fills)).
- **The log says that a flow does not start** (`flow:x: does not start: line 3:
  …`), apart from what it says of a run that failed.
- **On a narrow screen the panel shows the page first.** The bar at the top holds
  the name, the line of health, `Map`, `To review` and a button `Units` that
  opens the lists of flows, rules and connectors and the other pages.
- **A yes whose answer did not come is not offered again at once.** When the
  request of an approval gets no answer, the card of the panel says so and shows
  neither `Approve…` nor `Reject` until the queue has been read again.
- **The proposal queue is listed in a few round trips to the bus**, however
  many records it has. A record that the bus does not give fails the listing,
  with the reason.
- **The Varpulis engine moves from 3a52f17f to 98c7784f**, the code of 0.13.0.
  No rule has to change. A rule with an `and` between steps counts an event
  that comes late, as a sequence does, and a closure (`all`) ends at the time of
  the step after it, so on late events such rules can raise other alerts than
  before. `.latest()` gives one alert for an event that completes many matches,
  `each` and `strict` say which events a step takes, and `until` which event
  closes a closure. Of the losses of a unit, `events_by_one_name` is new, and
  `late_runs_cut` counts more cases. Before going back to 0.10.0, remove the
  snapshots of the units that have an `and`
  ([upgrading](docs/book/src/guides/upgrading.md#the-rules-engine)).
- **What the runtime calls over TLS trusts the machine's certificate
  authorities** beside the public ones (ADR-0052): the HTTP drivers and
  services, MQTT and Kafka over TLS where no `CA` is given, the OTLP export and
  the Vault secret store. `SSL_CERT_FILE` and `SSL_CERT_DIR` take the place of
  the machine's store.
- **Under a key `headers`, the masks read a name as a header's**: the value of
  `Set-Cookie`, `Cookie` or `X-Session-Id`, in an object or in a list of
  `{name, value}` pairs, is masked in what is shown, recorded and told to an
  agent. A flow reads it as before.
- **The runtime learns the other servers of a cluster while it is connected.**
  Beside its connection to the bus it opens a second one and closes it at once,
  once a minute, and every ten minutes after ten looks with nothing new. The
  servers that the greeting names are then tried as the ones of `NATS_URL` are.
  While the connection is down, the log and `/topology` give what refuses it,
  such as a certificate that has ended.

### Fixed

- **A whole quotient keeps all its digits**: `1234567890123456780 / 10` is
  `123456789012345678`. `round` gives a number back as it is at a place past its
  digits.
- **A cluster where one server answers that it knows no leader** (error
  10008), as one with no room left may: what the runtime only reads of its
  buckets, objects and streams is asked again, of this server and of the
  others, those that the servers name at that moment. A request that changes
  something is sent once.
- **What the connection to the bus has to say is written apart**: a log that
  takes no line for a while, as a full pipe, holds no message.
- **A watch of a shared unit's keys that gives nothing is opened again**: when
  an instance does not see its own member key for a lease's length, it says so
  and watches anew. The parts it holds stay with it.
- **A part whose work keeps failing stays with an instance that is alone**,
  such as a partition of `kafka-in` whose fetches fail: it is tried on there,
  and given up once another instance is there to try it.
- **A start in a cluster waits for the whole list of the consumers.** A
  consumer that elects its leader does not answer the list for some seconds. A
  start or a replay that decides on that consumer asks again for ten seconds,
  then fails with `the consumers of <stream> cannot be listed whole: <name> does
  not answer` and is tried again. `POST /units/start` answers 503 with that
  line, and the looks at what waits keep what they knew of the consumer.
- **A rule of timers alone that is edited to read a subject is new on the
  bus**: it reads what is published from that load on, says on its log how many
  older messages are there, and `POST /units/start` gives them.
- **A unit that the bus gives nothing** is seen, said and healed. In a cluster,
  a server that has stopped following the stream could go on leading a unit's
  consumer, which then said that it had nothing to give. The looks at what
  waits ask the stream too, say which unit and which server, on the log, on
  `<root>.dlq.events` (`starved`) and in the unit's health, and ask for another
  leader, for it and for the other consumers that this server leads.
- **A watch of the published versions that hears nothing** is opened again. In
  a cluster, the server that carried it could stop following the bucket, and a
  version published meanwhile did not reach the instance, and an instance that
  started then could go without its versions, so that no flow ran on it.
- **`/readyz` on a machine that is cut from the others** of its cluster answers
  `503 not ready: the bus has no leader`, once the JetStream API has given no
  good answer for 10 s. Without `$JS.API.INFO` in a NATS user's list of
  permissions, `/readyz` does not see that a machine is cut from the others.
- **A holder reads the date of its lease itself**, so that it stops at its
  deadline also while its log takes no line.
- **A stand-by whose take of a lease the bus refuses says it** (a full store, a
  limit on the bucket, no leader): a line once it has lasted the lease's time,
  and the unit is `failing` in `/topology` and the metrics until the key is
  written again.
- **A source that started without its lease takes it once the bus answers**,
  when no cluster is declared, and stops if another instance holds the key.
- **A message counts as stored once its stream has given it a sequence.** An
  answer "duplicate" with no sequence, which a cluster can give while the first
  copy is being stored, is read as "duplicate message id is in process"
  (10158), and the publish is tried again.
- **Nothing is handed to the bus while the connection is known to be down.** A
  publish that waits for its stream, and a write or a delete of a key that no
  revision guards, wait for the connection within their 5 s, and are not sent
  when it does not come back in that time.
- **A source whose file is renamed goes on where it stopped**: the offsets and
  shares of `kafka-in`, the schedule of a timer or a poll, the lease and the
  MQTT session follow the file (ADR-0047). `GET /topology` gives each
  connector's `place`, the name under which they are kept. Upgrade first and
  rename after; a release before this one knows a source by its file's name
  alone. Two sources that run on one instance and whose names read alike to a
  lease or an MQTT session (`:`, `.`, `-` and `_` are one there) share a turn:
  a file renamed there starts at a place of its own, and the log names two
  that share one.
- **A rule with state keeps what it holds as its file is renamed**, and as a
  comment or a blank line is added to it: a half-made sequence, a window, a
  join. It takes a `place` as a source does: its snapshots, its lease, its
  consumers and the ids of its alerts are under it, and the dead letters of its
  former names are its own. A new rule under a former name starts with what
  comes after its load, its alerts under ids of their own. A rule whose text and
  name change at once is new. A NATS allow-list for a rule with state now lets
  it read and write the key `places` of `<stream>_OFFSETS`, and one for a rule
  without state lets it read it.
- **A rename that a kill of the runtime cuts short is finished at the next
  start**, for flows, sinks and rules without state. The consumer of the former
  name says which unit goes on from it before the new one is made, so a file
  given its first name back goes on where the other name stopped.
- **A password of the bus may hold any character.** The user, the password and the
  token of `NATS_URL` are read as a URL writes them: `p@ss` is given as
  `p%40ss`, and the `=` that ends a base64 may stand as it is. A password that
  holds a `%` before two hexadecimal digits is now written with `%25`.
- A replayed letter is deleted without the server writing over it first, and a
  replay of many letters is far quicker. A letter discarded one by one is
  still written over.
- **A replay waits for a unit that was just loaded** to say which subjects it
  reads, five seconds at most for the whole request. Past that the letter
  stays, and the answer says to replay it again in a moment.
- **`oauth-poll` finds a next page inside the answer.** `NEXT_LINK_FIELD` may
  give the way to it, as in `paging.next` or `_links.next.href`. A field that
  holds something else than a link is a failure of the endpoint, and the
  connector test says whether the first page names a next one.
- **An endpoint of `oauth-poll` ends at a page that its turn has read.** A next
  link that leads back to one, the same answer under the same address, ends the
  endpoint, and the unit says so.
- **A turn of `oauth-poll` at a calendar's time keeps what it has read while no
  token comes.** The try fails and the turn is taken again.
- **`oauth-poll` asks for another token ten minutes after an endpoint refused
  a new one**, however long the token in use lives.
- **An `EXPAND` of `oauth-poll` does not wait for every detail of a system
  that does not answer.** After three in a row, the page is not published and is
  asked again. No detail is asked for once the page is over what the bus takes,
  and an answer without the list in `list_field` is said.
- **The `body` of an envelope of `oauth-poll` and `http-poll` is the JSON as the
  API wrote it**: a long number keeps its digits. The spacing of an
  indented answer counts in what the bus takes. A page of an `EXPAND` is
  written anew.
- **A page of `http-poll` that the bus stored ends its turn**, at a calendar's
  time too, when the bus made it wait.
- **A timer by interval whose start gets no answer from the bus asks for its
  record again,** until the bus gives it or a tick is sent: a tick that fell due
  while nothing ran then goes.
- **A unit whose `CRON` or `TIMEZONE` is another than the one of its last turn
  says so on the log** at its start: the turns missed since are not looked at.
- `kafka-in` says where it starts at a first start on a topic, and `mqtt-in`
  says when the broker has no session for it.
- **A `kafka-in` partition held at a record** sends that record again at each
  try, and not the ones behind it that the stream has stored.
- **A `kafka-in` offset that cannot be committed is said**: after 60 s of it,
  the unit's `last_error` names the partition, since when, and the bus's words,
  until the commits are written again.
- **A `kafka-in` unit on a bus that came back empty** goes on where it was under
  `START=latest`, whoever made the buckets again, and says the event
  `offsets_lost`: it knows what it kept on the bus by the record of its first
  start, which it looks at every 30 s.
- A run of a rule whose alerts the bus did not confirm counts in
  `vejas_events_processed_total{result="error"}`, and `GET /drivers` and the
  tool `vejas_drivers` list `http-rpc`.
- The dead letter of an alert carries the alert's id: a message that is read
  again writes no second letter.
- A detect rule that takes over asks again, while it runs, for the removal of
  a former holder's consumer that got no answer.
- A reload takes a file whose text changed, whatever its time.
- A flow that stops, for a reload or a deploy, gives back every message that
  the bus had sent it and that it did not run, so the next version takes them
  at once, in their order.
- **The IBM MQ and AMQP sources store a message once when they try it again.**
  Each delivery has an id on the bus that every try to store it carries, also
  when the dedupe setting is off, so a flow's `envelope.id` is no longer null
  for these messages. Where the broker's own id is the id on the bus, a try
  that the stream had already taken is not counted as a copy.
- **A record of an `exec-source` or an `exec-stream-source` has an id on the
  bus,** the same at every try to store it. A flow reads it in `envelope.id`,
  and a sink that reads the source's subject sends it on.
- **An `api` flow's first requests find the stream made.** In a project with
  no unit that makes it, the first request does, and those that come meanwhile
  wait for it. As long as the stream cannot be made, a request whose flow
  emits is answered 503, to be sent again.
- **The start refuses a `VEJAS_SUBJECT_ROOT` that cannot begin a subject**
  (white space, `*`, `>`, an empty token, a `$` at its beginning) and says why.
  A root of several tokens, such as `acme.prod`, is taken.
- **Over `amqps://` the whole of a message leaves at once**, whatever its size
  and the room of the socket: the end of a large one waits for no other word
  between the bridge and the broker.
- **An AMQP sink asks a broker that confirms nothing whether it is there**,
  each 30 s. While the broker answers, the sink holds, sends nothing again and
  can be released; with no answer within 10 s, it opens the connection again.
- **The AMQP bridge gets through to a broker behind a name of several
  addresses**, each of which has its share of the 10 s, 3 s at least, **and sees a connection
  that is cut without a word** when heartbeats are off.
- **The MQ and RabbitMQ bridges refuse their own numbers at the start**:
  `VEJAS_AMQP_WAIT_SECS`, `VEJAS_MQ_WAIT_SECS` and, for RabbitMQ,
  `VEJAS_STOP_SECS` take what the page of the variables says, and any other
  value stops the bridge with the variable's name.
- **A unit that is behind is said, with or without a limit on the stream.**
  `/topology` has `waits_since` and `waiting_messages` for each unit that reads
  the bus, `/metrics` has `vejas_unit_oldest_waiting_seconds` and
  `vejas_unit_waiting_messages`, and the panel shows since when on the unit's
  page. When the oldest message of a unit has waited more than ten minutes
  (`VEJAS_BEHIND_SECS`) and longer than at the look before, the log says it
  once, with a `behind` event on `vx.dlq.events`. With no limit on the stream, a
  look comes every 30 s. What a unit keeps for a subject that it reads no more
  is not counted with it: under a limit on the stream, that consumer goes by its
  own name, as that of a removed unit.
- **What a unit lost is counted more closely and said to its end.** The number
  of messages that the stream let go of before a unit was given them comes
  closer to what went, still as a lower bound, where a unit goes on with later
  messages or new ones come during a look. After the first line of the log and
  its `let_go` event, the rest is said once no look has seen a loss for 30 s,
  every ten minutes while it goes on, and as the runtime stops.
- **A slow snapshot makes the next one wait.** After a snapshot of a rule with
  state, the next one waits nine times as long as that one took, a minute at
  most: a tenth of the rule's time goes to them, more where one takes longer
  than 7 s. Then it comes `VEJAS_SNAPSHOT_SECS` after the last, or at
  `VEJAS_SNAPSHOT_ACKS` messages, as before. A large state, or a bus far
  away, then costs a longer stretch to read again after a crash, instead of the
  rule's pace. The log says when the pause is longer than
  `VEJAS_SNAPSHOT_SECS`, and `/topology` has `snapshot_seconds`, how long the
  rule's last snapshot took.
- **What the bus sent into a connection that closed comes back at once.**
  Sinks, flows and rules without state give it back before the messages that
  follow, and the log says `gives back N messages`. Not when more than 64 are
  missing, not in a cluster (`VEJAS_CLUSTER`), nor where another runtime reads
  beside this one: nothing is given back for five minutes after a start that
  finds messages under way or a request waiting, nor for an hour after another
  reader showed. What is not given back comes after its ack wait; the log says
  how many are `left to the ack wait`, but in a cluster.
- **A snapshot is written faster to a bus that is far.** Up to 16 of its parts
  of 128 KB are on their way at once, fewer on a thin link, where each waited
  for the bus's answer.
  What the bucket holds is the same: the `nats` command and 0.10.0 read it.
- **Parts of a snapshot that nothing names are taken away.** A runtime stopped
  as it writes or deletes a snapshot can leave parts of it in
  `<stream>_DETECT_STATE`. A runtime with a unit with state purges those that
  are more than a day old, at its start and then once a day, and the log says
  how many MB.
- **A lease is renewed while a rule restores on a thin link.** A snapshot is
  read as it is written, a few parts at a time, and all the snapshots of a
  runtime share those places. A NATS user with a publish allow-list adds, for a
  unit with state, `$JS.API.CONSUMER.MSG.NEXT.OBJ_<stream>_DETECT_STATE.*` and
  `$JS.API.CONSUMER.DELETE.OBJ_<stream>_DETECT_STATE.*`. Without the first a
  snapshot is read all at once; without the second the consumer of a read goes
  by itself after 30 s. The log says either.
- `exec-rpc` reads to its end what its program wrote on its own before it asks
  it for anything, also when that was more than a pipe holds and the machine has
  much to do.

## [0.10.0] — 2026-12-27

The reads can ask for a credential, a deployment with TLS and passwords can be
copied, and a release says where it was built. Then corrections: a stream with a
limit, an outage of the bus, and a bus of three servers. Nothing to change in a
project that runs on 0.9.1. If you deploy the repository's `docker-compose.yml`,
read **Changed**. From 0.9.0, a NATS user with a subscribe allow-list has a line
to add ([0.9.1](https://github.com/cpoder/vejas/releases/tag/v0.9.1)). From 0.8, read
[Upgrade from 0.8](https://vejas.dev/docs/guides/upgrading.html) first.

### Added

- **A security policy**, [SECURITY.md](https://github.com/cpoder/vejas/blob/master/SECURITY.md):
  how to report a vulnerability in private, what is in scope, and what the
  runtime trusts.
- The binary and the image of a release carry a signed statement of the commit
  and the workflow that built them, which `gh attestation verify` checks.
- `VEJAS_READ_TOKEN`, optional: when set, every `GET` and `HEAD` of the HTTP API
  and of the panel's data asks for a credential, but `/healthz`, `/` and
  `/panel`. It opens reads only. The panel asks for it. Give it to whatever
  reads `/metrics` too. See ADR-0048.
- [`examples/protected`](https://github.com/cpoder/vejas/tree/master/examples/protected),
  a deployment to copy: Caddy with TLS in front, the runtime as its own user on
  a read-only file system, a bus with a password and encryption at rest, and
  [its guide](https://vejas.dev/docs/guides/protected-deployment.html).

### Changed

- The `docker-compose.yml` of the repository publishes the bus (4222) and the
  webhook port (8787) on `127.0.0.1` only. If another machine reached them,
  write `"4222:4222"` or `"8787:8787"` again in your copy. The bus of that file
  has no password: give it one before you open it
  ([a protected deployment](https://vejas.dev/docs/guides/protected-deployment.html)).

### Fixed

- What came and went while the runtime did not reach the bus is said: when the
  stream let go of messages that no look saw, a line of the log, an `unseen`
  event on `<root>.dlq.events` and `vejas_stream_unseen_total` say how many at
  most.
- With a limit on the stream, what it lets go of before a unit was given it is
  counted message by message, also on a stream that other units fill, and the
  number is said: at the end of the log line, and as `messages` in the `let_go`
  event and in `let_go` of `/topology`.
- A message that a flow, a sink or a rule without state was given and did not
  ack is kept in memory until the bus gives it again. If the stream lets go of
  it first, it is a dead letter, whose error says so: after a failure, a
  burst, a cut of the bus, or a stop. A unit whose file is renamed takes what
  is kept to its new name; a removed unit's is kept for a minute. The runtime
  keeps 16 MiB of payloads and headers at most; past that the loss is a line of
  the log, and so is, with its count, what is still kept at a stop.
- An `oauth-poll` unit reads `failing` while an endpoint or an `EXPAND` leaves
  something out (a page over what the bus takes, missing details, `MAX_PAGES`),
  until a turn of it leaves nothing out.
- A rule that has not ended when the time of a stop is over says what its engine
  lost last on the log.
- **A bus of three servers.** A runtime moves to another server 20 to 30 s after
  the last word of one whose machine vanished. A lease is kept through answers
  that say nothing of its key, as while the bus elects a leader: its renewal is
  tried again every second until its deadline. A rule with state finds its
  snapshots by the names that the bucket's leader gives. The
  [clustering guide](https://vejas.dev/docs/guides/clustering.html) says how to
  run on three servers.

## [0.9.1] — 2026-12-26

Corrections only: an outage of the bus, a stream with a limit, and what a unit
says as it stops. The two known limits of 0.9.0 are corrected. Nothing to change
in a project that runs on 0.9.0, but for a NATS user with a subscribe allow-list
(below). From 0.8, read
[Upgrade from 0.8](https://vejas.dev/docs/guides/upgrading.html) first.

### Fixed

- **A lease that nobody renews is taken over**, also when the bus dates it
  ahead of its clock and keeps it: a stand-by takes it a few seconds after its
  TTL. When the bus's clock was set back while a unit had messages in hand,
  the unit says at its start when they come again, and how to run them now.
- **An outage of the bus and the lines of a command.** Without
  `VEJAS_CLUSTER`, a singleton source runs on through the outage and takes its
  lease again once the bus answers. When a command is stopped, the lines it
  had printed are still published within the time of the stop, and what is
  left is counted. A last line with no newline is a record only if the command
  ended by itself. A source starts again when the bus comes back without what
  it held. At a stop, a source waits for the bus within `VEJAS_STOP_SECS`, and
  counts the lines left before it makes a dead letter of the record in hand.
- With a limit on the stream, what it lets go of before a unit was given it is
  said also while the unit goes on with later messages: the log line, `let_go`
  and `vejas_unit_unread_let_go_total`. The looks come at a tenth of what the
  stream keeps, whatever its limit. A NATS user with a subscribe allow-list
  needs `$JS.ACK.<stream>.>`.
- A message that a unit gives back to the bus, and that the stream would let go
  of before the bus gives it again, is a dead letter, with the reason in its
  error. This applies to a flow's failed run, to a sink that does not hold, and
  to what a flow or a sink has in hand as it stops and the stream holds no more.
  When the bus gives it again is estimated from the wait and from what the bus
  holds behind it.
- What a rule's engine lost in the minute before the rule stops is said as it
  stops.
- An `exec-rpc` program that ends in the middle of its answer has not
  answered: its caller is told so, and the next request goes to a program that
  runs. A last line with no line break is an answer when it is JSON to its end.

## [0.9.0] — 2026-12-26

This release comes from a line-by-line reading of the runtime and of its
detection engine. What it changes in one sentence: a message that came in is
run, what a unit holds outlives a restart, and what cannot be done is said.

**From 0.8.0, read [Upgrade from 0.8](https://vejas.dev/docs/guides/upgrading.html)
before the first start.** Some projects have files to change, and
`vejas-runtime check <dir>` names them.

### New

- **Rules keep their state.** A rule that holds something runs on one instance
  at a time, saves what it holds, and takes it up after a stop, a crash or an
  upgrade. ([detects](https://vejas.dev/docs/concepts/detects.html))
- **Sources that lag.** A sequence gives the matches of the events' own times,
  whichever source comes last. Joins, `and`, `or`, timers and absences run in a
  detect. ([sources that lag](https://vejas.dev/docs/concepts/detects.html#sources-that-lag-sources-that-catch-up))
- **Kafka without a helper.** `kafka-in` and `kafka-out` speak to the brokers
  themselves. ([Kafka](https://vejas.dev/docs/connectors/brokers.html#kafka-the-settings-of-kafka-in))
- **A sink waits while its system is down**, in order, and says so. A message
  that the system refuses for good is a dead letter with its reason.
  ([sinks](https://vejas.dev/docs/concepts/connectors.html#while-its-system-is-down-a-sink-holds))
- **An emit carries a key, headers and a time**, and has an id: a message run
  twice after a crash stores each of its emits once.
- **`vejas-runtime check`** reads a workspace without a bus, and names each file
  that would not run.
- **An approval puts live the change that was read**, and no other.
  ([governed mode](https://vejas.dev/docs/guides/governed-mode.html))
- **What is lost is counted** and said: in the log, in `/metrics`, in
  `/topology`, and as events that a flow can read.
  ([observability](https://vejas.dev/docs/guides/observability.html))
- **Two deployments share one bus** without meeting.

### Change these first

1. **The bus of `docker-compose.yml`**: its data moves to a volume. Take it out
   before you take the new file.
   ([how](https://vejas.dev/docs/guides/upgrading.html#the-bus-of-docker-composeyml))
2. **`nats-server`**: that file now takes 2.14, which reads the data of 2.10. The
   oldest one that the runtime runs on is 2.10.25.
3. **A flow, a sink or a rule that is added starts with what comes next**, not
   with what the stream holds. `POST /units/start` gives it the past. Rename a
   file after the upgrade, not with it.
4. **VejasScript**: arithmetic or a comparison on a missing value fails the run.
   Write what it is worth: `(total ?? 0) > LIMIT`.
5. **A sink holds on an error of its system**, a refused credential included,
   and the messages behind it wait.
6. **Governed mode** takes two different tokens.

[Every change, one by one](https://github.com/cpoder/vejas/blob/v0.9.0/docs/changes/0.9.0.md):
298 entries.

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

[Unreleased]: https://github.com/cpoder/vejas/compare/v0.10.0...HEAD
[0.10.0]: https://github.com/cpoder/vejas/releases/tag/v0.10.0
[0.9.1]: https://github.com/cpoder/vejas/releases/tag/v0.9.1
[0.9.0]: https://github.com/cpoder/vejas/releases/tag/v0.9.0
[0.8.0]: https://github.com/cpoder/vejas/releases/tag/v0.8.0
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
