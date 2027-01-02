# VejasScript

The language reference below is extracted from the runtime's own
`vejas_language` contract — the exact text every agent reads before writing
a flow. It is the source of truth; if this page and the tool ever disagree,
the tool wins.

```text
VejasScript in 20 lines:
  # comment
  source "vx.domain.name"            <- the flow's input subject, REQUIRED, line 1
  SEVERITY_CODES = {"critique": "P1", "haute": "P2"}   <- UPPERCASE literal dicts are transcoding tables the business expert edits
  ALERT_LEVELS = ["P1", "P2"]        <- UPPERCASE literal lists/scalars are editable constants
  x = priority                       <- the incoming event's top-level fields are variables; `event` is the whole document
  code = SEVERITY_CODES[priority] ?? "P3"
  email = lower(requester?.email)    <- builtins: upper lower trim len str num split join replace round abs base64 decode encode, and those below; ?. is null-safe
  ids = orders[].id                  <- array projection
  big = orders[total > 100]          <- filtering: a name here is the item's field
  out = out + [{sku: l.sku}]         <- array concatenation builds lists inside a for
  fact = {source: "graph", in: 2}    <- doc keys and .field names may be ANY word, keywords included
  invoke format_alert(sev: code)     <- compose a service from services/<name>.vjs; its outputs MERGE into this pipeline
  d = invoke format_alert(sev: code) <- or capture its whole pipeline as a document
  invoke pkg:svc(k: v)               <- cross-package composition (the target package must list svc in its EXPORTS)
  key = secret("slack/webhook")      <- credentials resolve from the Vault at run time; NEVER a literal
  URL = config("erp/url")            <- this machine's value (environments/<name>.json), for an UPPERCASE constant alone
  if code in ALERT_LEVELS:
      emit "vx.slack.out", {text: f"[{code}] {subject}"}
  end                                <- every if/for/try closes with `end`
  try:
      o = invoke get_quote(id: id)   <- a failure no later delivery may change runs the catch, not a failed run
  catch e:                           <- e = {error, service, status, code, attempts}; `catch:` when the flow does not read it
      emit "vx.quote.rejected", {id: id, status: e.status, why: e.error}
  end
  emit "vx.orders.out", order, {key: customer, headers: {eventType: "order.accepted"}, time: placed_at}   <- optional: the key, headers and event time the message carries
  if seen(event.key):                <- true when a run of this flow remembered the key and its window has not passed
      emit "vx.quote.duplicate", {key: event.key}
  else:
      remember event.key for "7d"    <- marks the key once the run's emits are stored
  end

Dates, amounts and pieces of text. There is no clock: a time is what the flow was given, or when what it runs arrived. An instant is a text such as "2026-11-27T10:15:00.000Z" (UTC) and a day one such as "2026-11-27": two instants, or two days, compare with == < > as time does. Pass a time that an event brings through time() before it is compared.
  received()                          <- an instant: when the message, the request or the call arrived, the same at each run of it
  time(x)                             <- an RFC 3339 text with its offset, as an instant
  time(x, "dd/MM/yyyy HH:mm", "Europe/Paris")   <- a text read on the clocks of a zone; a pattern that holds the offset (XXX) takes no zone
  time(n, "seconds")                  <- or "milliseconds", since 1970-01-01 UTC: time(envelope.time, "milliseconds")
  day(x)   day(x, "dd/MM/yyyy")       <- a day
  format(t, "yyyyMMdd", "Europe/Paris")   <- an instant as the clocks of a zone show it; format(d, "dd/MM/yyyy") writes a day
  format(n, "#,##0.00")               <- a number: `0` a digit always written, `#` one written if there is one, rounded as round does
  later(t, "3 days")   earlier(t, "12h")   <- s m h d w, or a word up to years; on an instant a day is 24 hours; months and years move a day, not an instant
  between(a, b, "hours")              <- from a to b, two instants or two days, below 0 when b is before
  slice(text, from, to)               <- the characters from `from` (the first is 0) up to, not including, `to`; below 0 counts from the end; a shorter text gives what it has
  Patterns: yyyy yy MM M MMM dd d DDD EEE HH H hh h (with a) mm m ss s S XXX XX; 'T' between quotes stands for itself. A zone is an IANA name, "UTC" or "+01:00", from the database in the program. A wrong literal pattern, zone, duration or unit does not load (`mm` is the minutes, `MM` the month).
  sort(list, "customer.name", "down") <- items in order, by themselves (sort(list)) or by what they hold at a path; `up` unless `down`; two numbers or two texts compare as `<` does, `"Z"` before `"a"`; an item with nothing there fails the run; equal items keep their order
  matches(text, "^INV-[0-9]+$")       <- true when the pattern is found anywhere: `^` and `$` say the whole. A pattern is a text in the call or an UPPERCASE constant, the regex crate's syntax (no look-around, no back reference), `\` written `\\`
  capture(text, "(?<n>[0-9]+)")       <- the named groups of the first match, null when none; a group that took no part is null; a pattern that names no group does not load
  rewrite(text, "\\s+", " ")          <- each match replaced; `$name` is a named group, `$$` a dollar
  hash(text, "sha256")                <- the digest in hex: sha256 sha512, and sha1 md5 for who asks (they protect nothing); hmac(text, secret("p/k"), "sha256") the same with a key
    a last document: {from: "base64"} when the value is the base64 of bytes, {key: "base64"} when the key is (hmac), {to: "base64"} for the digest
  uuid(text)                          <- UUID version 5 of the text in the namespace of URLs: the same text gives the same one; there is no random one
  null as first value gives null. A search of a long text with a long pattern is refused: it could take more than a second. A shown run gives a secret's name for its value, so its hmac differs
  check(value, ORDER)                 <- the value as it is when it has the shape of the model, else a failure with every reason, which a catch takes

Exposing a flow (instead of, or besides, `source`):
  tool "what calling this flow does" <- exposes the flow as an MCP tool
  api "POST /orders"                 <- expose the flow as a SYNCHRONOUS HTTP endpoint under /api (POST /api/orders)
  api "GET /orders/{id}"             <- a REST resource = several flows, ONE per verb; {path params} become variables (here `id`)
  EVENT = {id: "string", note?: "string", lines: [{qty: "integer"}]}   <- optional: the shape of what the flow takes (message, body or arguments), checked before the first statement
  API_REQUEST = {customer: "string", total: "number"}   <- optional: typed request schema for the generated OpenAPI, which checks nothing; not beside EVENT
  API_RESPONSE = {id: "string", status: "string"}       <- optional: typed 2xx response schema
  respond 201, {id: id, status: "created"}   <- the SYNCHRONOUS HTTP response (status code + JSON body); `emit` still fires bus side-effects. It does not end the run: write a guard with `else`
  respond 200, csv, {type: "text/csv"}   <- the same under a type of its own: a text, or the bytes of a base64

Rules:
- Known sinks: vx.slack.out (payload {text: "..."}). A `source` and an `emit` are under the subject root, "vx." by default (`VEJAS_SUBJECT_ROOT`).
- Put every business-meaningful value (thresholds, tables, queue names) in UPPERCASE literals.
- A constant is written once and holds for the whole file.
- A comma parts two items of a list, a document or a call; in a list and a document a line break does too.
- `not` takes a whole comparison: `not x in LIST` is `not (x in LIST)`. Two comparisons do not follow each other: write `0 < x and x < 10`.
- `??` beside a comparison or arithmetic takes parentheses: `(a ?? 0) > 5`.
- `<`, `<=`, `>`, `>=` compare two numbers or two texts; `-`, `*`, `/`, `round`, `abs` take numbers, and a division by zero fails; `+` adds two numbers, joins two lists and, with a text, makes a text, where a missing value is nothing. Anything else fails the run and names the operation and its values: `??` says what a missing value is worth, `(total ?? 0) > LIMIT`. `==`, `!=` and `in` never fail: ask `x == null`.
- `for` and a filter take a list, or null (no turn, an empty list). In a filter a name is the item's own field, null when the item has none: a value of the flow is a path (`event.status`, `line.sku`) or an UPPERCASE name.
- A list takes a whole number between its brackets, or a condition: `lines[1]`, `orders[paid == true]`. A document read by a key it lacks, or by null, gives null: `LABELS[status] ?? "?"`.
- A function given a value of another kind fails (`str(…)` makes a text); null in gives null out (`str(null)` is `""`), and `len(null)` is 0. On dates and in `slice`, null as the first value gives null, and a null pattern, zone, duration, unit or bound fails. An `emit` of a name or a path that is null fails: write `v ?? null` where null is meant.
- A number is computed as on paper: `0.1 + 0.2` is `0.3`, `round(1.005, 2)` is `1.01`, and `0.0` and `0` are one number. An integer keeps all its digits, from -9223372036854775808 to 18446744073709551615, and a table is read by a number as by its text: `LABELS[404]`, `404 in LABELS`. A float of 16 digits or more is rounded to binary, and so is an integer beyond those bounds that an event brings: send a longer one as a text.
- A flow file's first line is `# flow: <snake_case_name>`; it lives under flows/ (or packages/<pkg>/flows/).
- Its sample input lives at flows/fixtures/<flow>.json (or packages/<pkg>/fixtures/) — one JSON event.
- A flow is triggered by ONE of: `source "vx…"` (bus), `tool "…"` (MCP), or `api "VERB /path"` (HTTP). An `api` flow answers with `respond <status>, {body}`; `event` is the request's JSON body as sent (an object, an array, or null when there is none), {path params} are variables, and `request` holds {method, path, params, query, headers} and, on a runtime with named API clients, `caller`, the name of the client that asked, null for another credential (`headers`: accept, content-type, idempotency-key, user-agent, x-correlation-id, x-request-id, and those an `API_HEADERS` list names, in lower case, never one whose name reads as a credential, in any spelling; the trace record masks the value of each header the list names, where the request shows it). A path parameter named `event` or `request` is read as `request.params.<name>`, and a body field named `request` as `event.request`. Path parameters and the query arrive decoded: `%3A` is `:`, and a `+` in the query is a space. A body that is not JSON answers 400. The whole API is described at GET /api/openapi.json.
- `respond <status>, <body>`: the status is a whole number from 200 to 599 (`404.0` and `"404"` are 404, as a value read from an event may be written so). Anything else fails the run, and a literal that is none is refused at load. In a `catch`, `e.status` is null when the system gave no answer: write `respond e.status ?? 503, {why: e.error}`. A run answers once, and `respond` does not end it: a second `respond` fails the run, so put what follows a guard under an `else`. One in a `try` that failed is undone with the rest of the `try`. A `respond` that a run may reach after another is a warning at load, and one that follows another with nothing in between is refused. A run of an `api` flow that reaches no `respond` is answered 202 `{"ok": true}`.
- `respond <status>, <value>, {type: "text/csv"}` sends the value under that type, in an `api` flow only: anywhere else the file does not load. The third part is a document written in the call, with `type` (a text that holds a `/`) and, for bytes, `base64: true`, and no other key. Under a type that is not JSON (neither `application/json` nor one that ends with `+json`) the value is a text, sent as it is in UTF-8: another value fails the run, and so does a type that names another `charset`. `; charset=utf-8` is added to a `text/` type that names none. With `base64: true` the value is the base64 of the bytes to send: `respond 200, pdf, {type: "application/pdf", base64: true}`. Under a JSON type the value is sent as JSON (`application/problem+json`). A browser shows HTML and XML as a page of another site: its scripts run, and read nothing of what the runtime serves. `vjs-run`, `vejas_run_flow`, the preview and the trace show the status and the value, as for any `respond`.
- Two `api` routes may match one path: a literal segment wins over a `{parameter}`, from the left (`/users/search` before `/users/{id}`). Of two files with one verb and one shape, `/users/{id}` and `/users/{uid}` say, the first in the order of the files keeps the route and the other is refused, with the reason in `/topology` and in the log.
- A message that is not JSON is a dead letter, unless the flow reads `unreadable`: its event is then {unreadable: {error, text, base64}}: `text` when the bytes are UTF-8 text, `base64` when they are not, the other null. An `api` flow that reads it takes such a body instead of answering 400. A JSON event with its own `unreadable` field sets the variable too. `unreadable.base64 ?? base64(unreadable.text)` is the message in base64 whatever its bytes are, since `base64()` gives a text's UTF-8 bytes. To forward the bytes, keep them under a key that ends in `base64` (`raw_base64`): the masks read base64 under such a key only. The base64 of a short text (256 bytes at most) that holds a secret is masked as the secret is.
- `decode(base64, "windows-1252")` is the text that those bytes are, and `encode(text, "windows-1252")` the base64 of the text in that encoding. The encodings, whatever the case: `utf-8`, `us-ascii`, `iso-8859-1`, `iso-8859-15`, `windows-1252`, `utf-16le`, `utf-16be`, and `utf-16`, read by its byte order mark and written little-endian with it. Nothing is replaced: a byte that the encoding does not have, and a character that it cannot write (`encode("€", "iso-8859-1")`), fail the run and are named. A mark at the start is left out by `decode` from `utf-8` and the three `utf-16`. A literal encoding that is none of these is refused at load. The base64 is the standard one, with its padding and no white space. Null gives null. What `encode` makes of a secret is masked as the secret is, as `base64()` is.
- `read_csv(text)` gives a list of documents, one a row, each value a text, the first line naming the columns; `read_csv(text, MODEL)` gives the columns of the model, each of its kind, `"string"`, `"number"`, `"integer"` or `"boolean"`, and `write_csv(rows, MODEL)` gives the text, the line of names first, in the model's order. A model is a document written in the flow, in the call or as an UPPERCASE constant: `{id: "integer", name: "string"}`. Both take `{separator: ";", header: false}` after the model. The names of a model, those of an XML too, are written in the flow, in their order: `config(…)` may give a kind or the options. A number is written with its digits, without an exponent. What does not hold fails and says where.
- `read_xml(text, MODEL)` gives the document by the model, and `write_xml(value, MODEL)` the text, the elements in the model's order. The model names the root, then what each element holds: an element by its name, `"@id"` an attribute, `"#text"` the element's own text, `[ … ]` for what may come twice, and `"@xmlns:s": "http://…"` for the names written `s:…`: `{order: {"@id": "string", line: [{sku: "string", qty: "number"}]}}`. The value has the keys of the model; what does not hold fails and says where.
- The model of a shape (`EVENT`, `check`, `API_RESPONSE`) gives each name its kind, `"string"`, `"number"`, `"integer"`, `"boolean"`, `"instant"`, `"day"` or `"any"`, or a document, or `[item]`. A name has to be there and not null, unless written `name?:`; one that the model lacks passes. The message stays as it came: give an `"instant"` to `time(x)` before it is compared or sorted. A message of another shape is a dead letter at once, an `api` request gets 400 with `problems`, a tool gets a failed call, and a service with an `EVENT` fails its `invoke`. A GET takes none.
- A string is in double quotes and reads JSON's escapes: `\n`, `\t`, `\r`, `\"`, `\\`, `\/`, `\b`, `\f`, and `\u` with four hex digits. In an f-string, `\{` and `\}` give a brace, as `{{` and `}}` do. Any other escape is an error.
- An `emit` subject begins with the subject root and a dot, then holds one token or more: none empty, none `*` or `>`, no whitespace nor control character, 1024 bytes at most. A literal, a constant the flow sets once and the first part of an f-string are looked at when the flow loads, and one that breaks the rule refuses the flow. A subject computed from an event is checked when the flow runs: a value that breaks the rule fails the run, so the message reaches the DLQ after its deliveries. Map such a field through a table rather than trusting it. An `emit` that the flow's own `source` matches is a warning, at load and in `vjs-check`.
- A `source` follows the same rule, with `*` for a token and `>` for the last one. An `api` is a verb (GET, POST, PUT, PATCH, DELETE), one space and a path that begins with `/`, each segment a text or `{name}`.
- An `emit`'s third part is optional: `{key, headers, time}` (ADR-0042). `key` is a text, and a number becomes its text. `headers` holds names and values: a value is a text, a number or a boolean becomes its text as `str()` writes it, and null sets no header. `time` is when the event happened: milliseconds since 1970-01-01 UTC, or an RFC 3339 text with its offset (`2026-11-27T10:15:00.123Z`). An emit without a time has none: the runtime does not put the processing time in its place. A key or a header value holds no line break, and has no space, tab or other white space at either end: whoever reads the bus would trim it. A header name is a token (letters, digits and `!#$%&'*+-.^_`|~`), at most 128 bytes; the names that start with `Nats-` or `Vejas-`, `traceparent` and `tracestate` are the bus's and the runtime's. At most 64 headers, and the key, the names and the values together at most 16 KiB. A literal options doc that breaks a rule is refused at load; computed options (`meta = {key: id}` then `emit "vx.out", body, meta`) that break one fail the run. A header value written in the flow is ASCII text: an HTTP request carries no other. A flow whose emit, or one of a service it invokes, sets a part that a sink of its project does not send does not start, and says which (ADR-0043): `http-out` sends headers, `exec-sink` the parts its manifest names in `OPTIONS` (`"key,headers"`; none without it), `mqtt-out` and `slack-out` the body alone. A manifest that says `OPTIONS = "body"` takes the body alone knowingly. An `api` flow refused so answers 503.
- A bus flow reads the message it runs in `envelope`: `{subject, key, headers, time, id}`. `key`, `time` and `id` are null when the message has none (one from an IBM MQ or AMQP source always has an `id`, which a delivery that the broker makes again does not keep unless the source is set to take the broker's; a record of `exec-source` or `exec-stream-source` has one too, unless the bus or its stream has room for the record only without it); `headers` holds its own, not the bus's or the runtime's, by name, a header sent twice joined with ", ". The headers `http-in` puts on the bus are the request's: a sink sends them on only when a flow sets them on its emit. Nothing is forwarded on its own: `emit "vx.next", out, {key: envelope.key, headers: envelope.headers}` passes them on. An event field named `envelope` stays readable as `event.envelope`. An `api` flow has `request`, and no `envelope`.
- `received()` is when what the flow runs arrived. For a bus flow it is when the stream stored the message: the same at each delivery, at the replay of its dead letter, on each side of a canary, in a time travel and in a replayed literal. For an `api` flow it is when the request came, and for a tool when the call came: a tool that acts gets, once approved, what its card showed. A service gets its caller's. A golden case says it (`"received"`), `vjs-run` takes it as its third argument and `vejas_run_flow` as `received`; the preview of a fixture takes the moment and says it. A connector's or a service's settings and an UPPERCASE constant have none. It is not when the flow runs: a message that waited arrived before.
- Each emit of a bus flow has an id, the same at every run of its message that emits the same: `<stream>:<sequence>:<position>:<flow>:<hash>`, the hash of its subject, payload and options (ADR-0043). The stream drops a copy within its duplicate window (three minutes on the stream the runtime makes, with the default ack wait), so a redelivery or a restart stores nothing twice, and a run that takes another branch the second time stores what it emits; past the window, a flow downstream can `remember envelope.id`. The trace record shows each emit's id, key, headers and time, masked as the payload is and a header named as a credential as a request's is, and `duplicate: true` on an emit the stream dropped as a copy.
- `secret()` never yields the value where a run is SHOWN instead of performed (preview, vejas_run_flow, shadow-replay, time-travel, canary, golden capture), nor in a call of a flow's tool, shown or run: it stays fail-closed and evaluates to the placeholder `<secret:path/key>`, so a branch comparing with a secret takes the not-equal path there.
- `config("erp/url")` gives an UPPERCASE constant, or any part of its table or list, the value of this machine: that of `environments/<name>.json` under the root, `VEJAS_ENVIRONMENT` naming the file (`default` when unset), with the variables of the process laid over it: `VEJAS_CONFIG_ERP_URL` gives `erp/url`, also in `config("erp")`, and `VEJAS_CONFIG_ERP` the document `erp`; the more precise name wins. Nowhere else: name the constant, then use it. A name without a value refuses the file, so the value is written first. A credential is a `secret()`, never a value of these files. In governed mode no proposal takes an environment's file.
- A service in `services/` is VejasScript, or the declaration of a system that answers: `driver "http-rpc"`, `URL = "{BASE_URL}/orders/{id}"` and its settings (see Composing services). `o = invoke get_order(id: x)` then gives `{status, body, headers}` with the arguments, and a call that gets no answer fails the run with the service's name and the cause. A flow on the bus holds its message while the system is down (`WHEN_DOWN = "hold"`, the default; `HEALTH_URL`, `PROBE_MAX_MS`), or sends it back until it is a dead letter (`WHEN_DOWN = "dead-letter"`) (ADR-0040). Every argument but `body` fills a `{name}` of the URL, and none takes the name of a setting. `body` is sent as JSON; with `BODY = "text"` or `"base64"` it is sent as it is, from a text or from the base64 of its bytes, and `HEADERS` says the `Content-Type`. An answer whose bytes are not UTF-8, in no `charset` that `decode` knows, also has `base64`, the bytes.
- A service can also be a database: `driver "sql-rpc"`, with `URL = "postgres://host:port/database"`, `USERNAME`, `PASSWORD = secret("…")` and `SQL`, a statement or a list of statements run in one transaction. A `{name}` of a statement is the argument `name`, bound as a value and never pasted into the SQL; `{name?}` may be left out and is then NULL. `invoke` gives `{rows, count}` with the arguments, or `{results: [{rows, count}, …]}` for a list. In a `catch`, `e.code` is the code of PostgreSQL (`"23505"`: a unique value is already there) and `e.status` is null; `e.code` is null for any other failure.
- `try:` ... `catch e:` ... `end`: the catch takes a failure no later delivery may change: an error in the code, a call the service does not try again, or, for a service that says `WHEN_DOWN = "dead-letter"`, a call on the run that spends the service's `ATTEMPTS` (5 runs of the message at most). Before that the run fails and the message comes back after the service's delay, as without `try`. A service that holds (the default) keeps the message in hand while its system is down, and the catch takes the failure when a person releases it (ADR-0040): the run is made again, the held service answers with the failure it gave and is not called, and the calls before it in the flow are made again. A `secret()` or a `seen()` whose store does not answer is a failure a later delivery may change: the catch takes it on the fifth run. A secret the store says it does not have is an error in the code. An `api` flow's request has no later delivery: its catch takes the failure at once. In `e`, `service` is null for an error in the code, `status` is null when the system gave no answer, and `attempts` is the run's number (1 for a request). What the `try` emitted, remembered or responded before the failure is dropped; the variables it set stay. A failure in the catch fails the run, or goes to the `try` around it. A run that is SHOWN makes no call, so its catch takes no call's failure.
- `seen(key)` is true when a run of this flow said `remember key for "<window>"` and the window has not passed. The mark is written once the run's emits are stored: a run that fails marks nothing, so a message that comes back is processed again, and a catch marks only what it remembers. While the emits wait for the bus there is no mark yet: a copy that another instance runs stores its emits too. A run cut short after its mark, before its message is acknowledged, comes again and finds its own mark: what it emitted is stored. The window is a number and s, m, h or d, up to 3650d, written in the statement or in an UPPERCASE constant that the flow sets once. A key is any value but null; a number or a document is read as its JSON text. A copy of a message finds the mark of a run before it, also in the same batch, but two copies that run at the same instant, on two instances or as two requests, can both pass. Where a run is SHOWN, `seen` is false for every key. `remember` is a write: a read-method `api` flow that remembers needs the token, as one that emits. A flow whose memory does not answer fails its run, as a call that may answer later does (an `api` flow answers 503).
- A run has a budget, live and shown alike: 10000000 steps (each expression and statement is one, and so is each KiB the run allocates, or walks where it is: a text that `len` or `==` reads, that `in`, `split` or `replace` searches, or that `trim`, `upper`, `lower`, `base64`, `decode` or `encode` reads, a list that `in` searches, a value written as JSON; a search and a change of case count what they cost, several KiB for one where it reads back or goes through the tables of Unicode), 256 MiB held at once, the JSON of its emits included, 16 MiB for a text, a list or a doc it builds and for the JSON of an emit or a response, 128 levels for a list or a doc, and 512 KiB of stack for the expressions, blocks and invoked services it is in. A field read on a list counts the field's name once for each item, a variable read counts its name, and the settings of a declared service count in the run that invokes it. A run past one fails with an error that names it, and no `catch` takes that error: a live run fails as one with an error in its code does, and its message reaches the DLQ after its deliveries. Two other bounds are the deployment's. A live run has a time (VEJAS_RUN_SECS), looked at before each invoke, seen, remember and secret and nowhere else: past it the next of those is not made and the run fails there, as for a service that does not answer, so its catch takes it on a message's last delivery, and at once in a request. The runs of the process hold at most VEJAS_RUNS_MAX_BYTES together: past it the run that asks for more stops, a request gets 503, and a flow's message comes back a second later, then less and less often, with no try counted; the calls that the run had made are made again. A run that holds more than that by itself fails as one past its budget. A read copies only the value it keeps: `event.currency` in a loop copies the currency, never the event, and `x = x + [..]` or `x = x + ".."` adds to the list or the text in `x` where it is, so a loop over 10000 lines takes steps in proportion to them. Code nests at most 64 levels (a block, a bracket and each operator of an expression is one), and a call takes at most 1 MiB of code.
- A connector manifest's first line is `# connector: <name>`, then `driver "<name>"` (catalog: vejas_drivers) and UPPERCASE literal config; any credential uses secret("path/key"), never a literal. A sink holds its message while its system is down, as a flow does (`WHEN_DOWN = "hold"`, the default; `ATTEMPTS`, `DELAY_MS`, `PROBE_MAX_MS`, `HEALTH_URL`), or sends it back until it is a dead letter (`WHEN_DOWN = "dead-letter"`) (ADR-0040). `http-out` posts the message as it is on the bus; with `BODY = "text"` or `"base64"` the message is a JSON string, and the request holds its characters or the bytes of its base64, under the `Content-Type` that `HEADERS` says.
```

## How an expression is read

From what binds the tightest to what binds the loosest:

| | |
|---|---|
| `a.b`, `a?.b`, `a[..]`, `a[]`, `f(..)` | field, index, filter, projection, call |
| `-a` | |
| `*` `/` | |
| `+` `-` | |
| `==` `!=` `<` `<=` `>` `>=` `in` | two comparisons do not follow each other: write `0 < x and x < 10`, or put the first in parentheses, `(x in LIST) == false` |
| `??` | with parentheses beside a comparison or arithmetic on its right, and beside a comparison on its left: `(a ?? 0) > 5` |
| `not` | |
| `and` | |
| `or` | |

A text that the parser does not read to its end, or that has two readings, is
an error when the file loads, with its line and what to write. A hole of an
f-string holds one expression.

- `not` takes the whole comparison: `not country in ALLOWED` is
  `not (country in ALLOWED)`, and `not a ?? b` is `not (a ?? b)`.
  `not a and b` is `(not a) and b`. After another operator, `not` takes what
  follows it alone: `a == not b` is `a == (not b)`.
- The constants of a file (an UPPERCASE name given a literal at the top
  level) are set before its first line runs, in the order written. An event's
  field of that name does not take their place; it stays readable as
  `event.NAME`. An UPPERCASE name whose value is computed is a statement, in
  its place. A service that gives such a name leaves the constant as it is,
  and `vjs-check` warns of it.
- `[]` and a filter on a list of lists go one level in:
  `orders[].lines[].sku` lists every sku, and `orders[].lines[qty > 1]` the
  lines that pass. An item that is not a list stays an item. `[]` reads the
  whole list it stands on.
- A number is written as JSON writes one (`1000`, `2.5E-7`): no letter and no
  `_` touches it.
- A comma parts two items of a list, a document, the arguments of a function
  or of an `invoke`. In a list and a document a line break does too. `[1 -1]`
  is a subtraction: `[0]`.
- A function takes the number of arguments it has (`round` takes one or two),
  and an argument of `invoke` is given once.
- `x.a = v` makes a document where `x` has no value or is null, and fails the
  run where `x` is a text, a number, a boolean or a list. An index is a number
  or a text.

## What an operation takes

| | takes | else |
|---|---|---|
| `==` `!=` `in` | anything: a missing value is not equal to a number, and `x == null` asks for it | never fails |
| `<` `<=` `>` `>=` | two numbers, or two texts | the run fails |
| `-` `*` `/` `-a` `round` `abs` | numbers, and no division by zero | the run fails |
| `+` | two numbers (added), two lists (joined), or a text and anything (a text, where null is nothing, as in an f-string) | the run fails |
| `for`, a filter | a list; null is no turn and an empty list | the run fails |
| `upper` `lower` `trim` `replace` `split` | texts; null gives null | the run fails |
| `join` | a list and a text; null gives null | the run fails |
| `len` | a text, a list or a document; 0 for null | the run fails |
| `num` | a number, a text or a boolean; null, or a text that is no number, gives null | the run fails |
| `str` | anything; null is `""`, a text | |
| `base64` | anything; null gives null | |
| `decode` | the base64 of bytes and an encoding; null gives null | the run fails |
| `encode` | anything, as `base64` takes it, and an encoding; null gives null | the run fails |
| `time` `day` | a text, and for `time` a number with its unit; a null first value gives null, a null pattern, unit or zone fails | the run fails |
| `format` | a number, an instant or a day, and a pattern; a null first value gives null, a null pattern or zone fails | the run fails |
| `later` `earlier` | an instant or a day, and a duration; a null first value gives null, a null duration fails | the run fails |
| `between` | two instants or two days, and a unit; a null first value gives null, a null second one or unit fails | the run fails |
| `slice` | a text and whole numbers; a null text gives null, a null bound fails | the run fails |
| `received` | nothing; a connector's or a service's settings and an UPPERCASE constant, read before there is a message, cannot call it | the file does not load |

The error is one of the run's, as any other: `catch` takes it, the message
comes back, then it is a dead letter. It gives the line, the operation as the
file writes it and its values, `cannot compare null with 0: total_eur >= MIN_TOTAL_EUR`;
a text is quoted when it reads as an amount or a date; any other is given by
its size, as is all that a credential's name holds. An error of a service names
it. `??` says what a missing value is worth: `(total ?? 0) > LIMIT`.

A list takes a whole number between its brackets, or a condition. `lines[1.0]`
is the second item, a place past the end is null, and anything else (null, a
boolean, a text, `1.5`) fails the run: `orders[paid]: paid is null, and a list
takes a whole number or a condition (orders[paid == true])`. A document read by
a key that it lacks, or by null, gives null: `LABELS[status] ?? "?"` asks.

In a filter a name is the item's own field, and null when the item has none. A
value of the flow is a path, `event.status` or `line.sku`, or an UPPERCASE name
that the flow sets, `LIMIT`. A name that could be both is not guessed:

| written | |
|---|---|
| `lines[qty > min]` after `min = 5` | does not load: write `MIN = 5`, or a path (`limits.min`) |
| `prices[sku == sku]` | does not load: write `prices[sku == line.sku]` |
| `lines[country == "FR"]`, no line has a `country` and the event has one | fails the run: write `event.country`, or `(country ?? null)` where a line may lack it |
| `lines[qty > LIMIT]`, `lines[sku == cfg.sku]` after `invoke limits()`, which gives `LIMIT` and `cfg` | read what the service gave |
| `logs[event == "login"]`, `logs[request.status == 500]`, `shops[address.city == "Paris"]`, the items having those fields | read the item's |
| `lines[sku == event.sku]`, `prices[sku == line.sku]`, an item having an `event.sku`, a `line.sku` of its own | fails the run: write `e = event` before the filter, then `e.sku` |

A name that the flow or a service gave, and that the items have too, is the
item's where nothing of the item is compared with it, and fails the run beside
an item's field. For a path, an item has it when its field holds the next step:
a line whose `event` is `"login"` leaves `event.sku` to the flow.

In a filter written inside another, the fields of the outer item are read with a
`for`.

`emit` of a payload written as a name or a path that is null fails; `event`
goes on as it came, and `null` or `v ?? null` are published. `True`, `False`,
`None` and a function that does not exist are refused when the file loads, and
`vejas-runtime check` refuses an argument of `invoke` that the service never
reads.

## Design notes

- **Dates with no clock** (ADR-0053): the patterns, the zones and some
  recipes are in [Dates and amounts](../guides/dates-and-amounts.md).
- **Pure by construction** (ADR-0001): no I/O, clock, or network exists in
  the language. Effects happen only at the edges (`emit`, `respond`,
  `remember`), and what a run reads beyond its event (a system's answer
  through `invoke`, `seen`) is the runtime's: a run that is shown reads
  neither, which is what makes replay, time-travel and canary structurally
  safe.
- **UPPERCASE literals are the contract with humans**: anything a domain
  expert may want to change belongs in one
  ([the business surface](../concepts/business-surface.md)).
- **Files are the deployment unit**: `flows/<name>.vjs`,
  `connectors/<name>.vjs`, fixtures next to them, golden tests under
  `tests/vjs/`. Git is the source of truth; the runtime supervises the
  directory.
