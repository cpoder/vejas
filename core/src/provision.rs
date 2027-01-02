//! Contracts, generated files, templates, probes and SAP's names.

use super::*;

// ───────────────────────── agent generation ─────────────────────────

/// The single-source VejasScript reference: served to agents over MCP
/// (`vejas_language`) and embedded in the generation prompts below.
pub(crate) const LANGUAGE_VJS: &str = r##"VejasScript in 20 lines:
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
- A connector manifest's first line is `# connector: <name>`, then `driver "<name>"` (catalog: vejas_drivers) and UPPERCASE literal config; any credential uses secret("path/key"), never a literal. A sink holds its message while its system is down, as a flow does (`WHEN_DOWN = "hold"`, the default; `ATTEMPTS`, `DELAY_MS`, `PROBE_MAX_MS`, `HEALTH_URL`), or sends it back until it is a dead letter (`WHEN_DOWN = "dead-letter"`) (ADR-0040). `http-out` posts the message as it is on the bus; with `BODY = "text"` or `"base64"` the message is a JSON string, and the request holds its characters or the bytes of its base64, under the `Content-Type` that `HEADERS` says."##;

pub(crate) const CONTRACT_VJS: &str = r#"You write ONE VejasScript file for the Vejas integration platform. Reply with ONLY the file content (no markdown fences, no commentary).

{language}

Task rules:
- First line must be: # flow: <snake_case_name>
- Existing flows (do not reuse names): {existing}

Task: {task}"#;

/// Is the agent CLI reachable in THIS deployment? The stock container ships
/// no CLI, so the generation tools must not be advertised there — an external
/// agent writes the .vjs itself (vejas_language + vejas_write_flow).
pub(crate) fn agent_available() -> bool {
    // A public runtime starts no agent (ADR-0041), whatever is installed.
    if public::on() {
        return false;
    }
    let agent = env::var("VEJAS_AGENT_CMD").unwrap_or_else(|_| "claude".into());
    if agent.contains('/') {
        return Path::new(&agent).exists();
    }
    env::var("PATH")
        .unwrap_or_default()
        .split(':')
        .any(|dir| !dir.is_empty() && Path::new(dir).join(&agent).exists())
}

pub(crate) const NO_AGENT_CLI: &str = "this deployment has no agent CLI (VEJAS_AGENT_CMD): write the file yourself — vejas_language gives the syntax, vejas_write_flow deploys it";

/// The most the agent program has to answer. Past it, it is stopped with all
/// that it started.
const AGENT_WAIT: Duration = Duration::from_secs(5 * 60);
/// The most that is read of an answer: the code one call takes.
const AGENT_ANSWER_MAX: usize = 1 << 20;

/// Ask the agent CLI for a file and return its content (markdown fences stripped).
pub(crate) fn ask_agent(prompt: String) -> Result<String, String> {
    if public::on() {
        return Err("a public runtime starts no agent".into());
    }
    let agent = env::var("VEJAS_AGENT_CMD").unwrap_or_else(|_| "claude".into());
    let mut command = Command::new(agent);
    connectors::without_runtime_credentials(&mut command);
    connectors::with_started_limits(&mut command);
    command.arg("-p").arg(prompt);
    answer_of(command, AGENT_WAIT)
}

fn answer_of(mut command: Command, within: Duration) -> Result<String, String> {
    let (out, late) = connectors::output_within(&mut command, within, AGENT_ANSWER_MAX + 1)
        .map_err(|e| format!("agent spawn: {e}"))?;
    // one that ended well has answered, whatever it left running
    if late && !out.status.success() {
        return Err(format!("agent: no answer within {} s, so the program was stopped", within.as_secs()));
    }
    if out.stdout.len() > AGENT_ANSWER_MAX {
        return Err("agent: the answer is larger than 1 MiB".into());
    }
    if !out.status.success() {
        return Err(format!("agent: {}", String::from_utf8_lossy(&out.stderr)));
    }
    let mut code = String::from_utf8_lossy(&out.stdout).trim().to_string();
    if code.starts_with("```") {
        code = code
            .trim_start_matches(|c| c != '\n')
            .trim_start_matches('\n')
            .trim_end_matches("```")
            .trim()
            .to_string();
    }
    code.push('\n');
    Ok(code)
}

pub(crate) fn stem_of(path: &Path) -> Option<String> {
    path.file_stem().map(|s| s.to_string_lossy().into_owned())
}

pub(crate) fn unique_target(dir: &Path, name: &str) -> PathBuf {
    let mut target = dir.join(format!("{name}.vjs"));
    let mut n = 2;
    while target.exists() {
        target = dir.join(format!("{name}_{n}.vjs"));
        n += 1;
    }
    target
}

/// Write a generated script under a name no file of `dir` has, checked as any
/// write is, and recorded.
fn write_new(root: &Path, dir: &Path, name: &str, code: &str, actor: &str) -> Result<PathBuf, String> {
    // one at a time: the name is found, then taken
    let lock = decision_lock(root, &relative_to(root, dir));
    let _held = lock.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
    let target = unique_target(dir, name);
    checked(root, &target, code)?;
    no_credential(code)?;
    write_whole(&target, code)?;
    record_write(root, FILE_GENERATED, &target, actor, None, code);
    Ok(target)
}

pub(crate) fn first_line_name(code: &str, prefix: &str, fallback: &str) -> String {
    code.lines()
        .next()
        .and_then(|l| l.strip_prefix(prefix))
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty() && s.chars().all(|c| c.is_ascii_alphanumeric() || c == '_'))
        .unwrap_or_else(|| format!("{fallback}_{}", now_secs() % 100000))
}

pub(crate) fn generate_flow(root: &Path, prompt: &str, actor: &str) -> Result<Value, String> {
    if !agent_available() {
        return Err(NO_AGENT_CLI.into());
    }
    let existing: Vec<String> = scan_all(root).iter().map(|s| s.name.clone()).collect();
    let full = CONTRACT_VJS
        .replace("{language}", LANGUAGE_VJS)
        .replace("{existing}", &existing.join(", "))
        .replace("{task}", prompt);
    let code = ask_agent(full)?;
    let prog = vjs::parse(&code)?;
    if prog.source.is_none() {
        return Err("generated flow has no `source` declaration".into());
    }
    let name = first_line_name(&code, "# flow:", "flow");
    let target = write_new(root, &root.join("flows"), &name, &code, actor)?;
    // the name it runs under: the file's, which a taken name made order_sync_2
    let name = stem_of(&target).unwrap_or(name);
    Ok(json!({"ok": true, "file": target.display().to_string(), "flow": name, "lang": "vjs"}))
}

pub(crate) const CONTRACT_CONNECTOR: &str = r#"You write ONE Vejas connector manifest (.vjs). Reply with ONLY the file content (no markdown fences, no commentary).

A connector manifest binds a driver to config. Structure:
  # connector: <snake_case_name>       <- REQUIRED first line
  driver "<driver-name>"               <- REQUIRED, exactly one of the catalog below
  UPPERCASE_KEY = <literal>            <- config values (strings, numbers, {docs})
  SOME_SECRET = secret("path/key")     <- credentials: NEVER a literal, ALWAYS secret("...")

Available drivers (pick ONE; its description lists the config keys it needs):
{drivers}

Rules:
- Every bus subject starts with "vx.". A sink reads a SUBJECT; a source publishes to a SUBJECT.
- Any credential (token, password, a webhook URL that is secret) MUST use secret("path/key"), never a literal.
- If no built-in driver fits, use `exec-source` (CMD prints one JSON object per line on stdout, any language) or `exec-sink` (CMD reads a JSON body on stdin). Keep CMD to a single shell command.
- First line MUST be: # connector: <snake_case_name>
- Existing connectors (do not reuse names): {existing}

Task: {task}"#;

pub(crate) fn generate_connector(root: &Path, prompt: &str, actor: &str) -> Result<Value, String> {
    if !agent_available() {
        return Err(NO_AGENT_CLI.into());
    }
    let drivers = connectors::catalog()
        .into_iter()
        .map(|(n, k, a)| format!("- {n} ({k}): {a}"))
        .collect::<Vec<_>>()
        .join("\n");
    let existing: Vec<String> = connector_graph(root)
        .iter()
        .filter_map(|c| c["name"].as_str().map(|s| s.to_string()))
        .collect();
    let full = CONTRACT_CONNECTOR
        .replace("{drivers}", &drivers)
        .replace("{existing}", &existing.join(", "))
        .replace("{task}", prompt);
    let code = ask_agent(full)?;
    let prog = vjs::parse(&code)?;
    let driver = prog
        .driver
        .clone()
        .ok_or("generated connector has no `driver` declaration")?;
    if connectors::driver_for(&driver).is_none() {
        return Err(format!("generated connector uses unknown driver {driver:?}"));
    }
    connectors::manifest::check(&prog)?;
    let name = first_line_name(&code, "# connector:", "connector");
    let dir = root.join("connectors");
    let _ = fs::create_dir_all(&dir);
    let target = write_new(root, &dir, &name, &code, actor)?;
    let name = stem_of(&target).unwrap_or(name);
    Ok(json!({"ok": true, "file": target.display().to_string(), "connector": name, "driver": driver}))
}

/// Run what a door of the agent program wrote. It looked at what waits before
/// the program was asked, which takes minutes: a file changed since would be
/// taken by the reload, so none is made and the answer says why the unit does
/// not run.
pub(crate) fn run_generated(registry: &Registry, root: &Path, mut answer: Value) -> Value {
    let path = PathBuf::from(answer["file"].as_str().unwrap_or(""));
    let own = own_units(registry, root, std::slice::from_ref(&path));
    match unless_waiting(registry, root, vec![path.clone()], |name| !own.contains(name)) {
        Ok(writing) => {
            let (_, started, _) = reload(registry, root);
            drop(writing);
            eprintln!("[vejas] the agent's file landed ({started} started)");
            say_whether_it_runs(registry, root, &path, &mut answer);
        }
        Err(names) => {
            let reason = format!("it waits for a reload, with files changed on the disk since: {names}");
            eprintln!("[vejas] the agent's file is written and not loaded: {reason}");
            answer["not_running"] = json!({"unit": own.iter().next(), "reason": reason});
        }
    }
    answer
}

// ───────────────────────── provision (templates) ─────────────────────────
//
// Instantiate a tenant package from a template directory: files under
// templates/<name>/ are rendered with ${param} substitution, parse-checked,
// written under packages/<tenant_slug>/, and started. This is the machine
// behind an operator's "connect your account" button — the runtime stays
// declarative (files on disk), the operator's app calls one operation.

pub(crate) fn valid_slug(s: &str) -> bool {
    s != ROOT_PACKAGE
        && !s.is_empty()
        && s.len() <= 64
        && s.chars().next().map(|c| c.is_ascii_lowercase()).unwrap_or(false)
        && s.chars().all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_')
}

/// The package of the root's units: no tenant takes its name.
pub(crate) const ROOT_PACKAGE: &str = "default";

pub(crate) fn valid_template_name(s: &str) -> bool {
    !s.is_empty()
        && s.len() <= 64
        && s.chars().all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_')
}

/// Params land inside executed .vjs files: a hostile value must not be able
/// to break out of a string literal or smuggle statements (that path ends at
/// an exec-source manifest). Whitelist, not blacklist.
pub(crate) fn valid_param_value(s: &str) -> bool {
    s.len() <= 512
        && s.chars().all(|c| {
            c.is_ascii_alphanumeric() || "-_./:?=&%$@#+, ".contains(c)
        })
}

/// What a param that a `CMD` holds takes: a shell reads it as one word, and as
/// no option.
fn valid_command_value(s: &str) -> bool {
    !s.starts_with('-') && s.chars().all(|c| c.is_ascii_alphanumeric() || "_./:=@%+,-".contains(c))
}

/// Refuse a param that a `CMD` of `body`, a file rendered from `template`,
/// holds and a shell would read as more than a word. Which params it holds is
/// read from the file rendered with a marker in the place of each: those whose
/// marker stands in a text of `CMD`, or of a constant that it names.
fn params_in_command(template: &str, body: &str, slug: &str, params: &serde_json::Map<String, Value>) -> Result<(), String> {
    let Some(driver) = vjs::parse(body)?.driver else { return Ok(()) };
    let table = connectors::driver_for(&driver).map(|d| d.settings()).or_else(|| connectors::answer::settings_of(&driver));
    if !table.is_some_and(|table| table.iter().any(|setting| setting.name == "CMD")) {
        return Ok(());
    }
    let markers: serde_json::Map<String, Value> =
        params.keys().enumerate().map(|(n, name)| (name.clone(), format!("vxparam{n}_").into())).collect();
    let prog = vjs::parse(&render_template(template, slug, &markers)?)?;
    let command = prog.texts_of("CMD");
    for (name, value) in params {
        let held = markers[name].as_str().is_some_and(|marker| command.iter().any(|text| text.contains(marker)));
        if held && !value.as_str().is_some_and(valid_command_value) {
            return Err(format!(
                "param {name:?} is in CMD, which a shell reads: it takes letters, digits and _./:=@%+,- there, \
                 and does not begin with -; give any other value in ENV, and write \"$NAME\" in the CMD"
            ));
        }
    }
    Ok(())
}

pub(crate) fn render_template(src: &str, slug: &str, params: &serde_json::Map<String, Value>) -> Result<String, String> {
    let mut out = src.replace("${tenant_slug}", slug);
    for (k, v) in params {
        let Some(v) = v.as_str() else {
            return Err(format!("param {k:?} must be a string"));
        };
        out = out.replace(&format!("${{{k}}}"), v);
    }
    // an unfilled ${placeholder} means a missing param — refuse loudly
    let mut rest = out.as_str();
    while let Some(i) = rest.find("${") {
        let tail = &rest[i + 2..];
        if let Some(j) = tail.find('}') {
            let name = &tail[..j];
            if !name.is_empty()
                && name.chars().all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_')
            {
                return Err(format!("missing param {name:?}"));
            }
        }
        rest = &rest[i + 2..];
    }
    Ok(out)
}

/// The files of the template in `base`, by their path in it. A folder is gone
/// into once, whatever links lead to it. A link that leads out of the template
/// and what cannot be read are refused by name: a package made without them
/// would not say so.
pub(crate) fn template_files(base: &Path) -> Result<Vec<PathBuf>, String> {
    let named = |path: &Path, why: String| format!("{}: {why}", path.strip_prefix(base).unwrap_or(path).display());
    let home = base.canonicalize().map_err(|e| e.to_string())?;
    let mut out = Vec::new();
    let mut seen = std::collections::HashSet::from([home.clone()]);
    let mut folders = VecDeque::from([base.to_path_buf()]);
    while let Some(folder) = folders.pop_front() {
        let entries = fs::read_dir(&folder).and_then(|entries| entries.collect::<Result<Vec<_>, _>>());
        let mut entries = entries.map_err(|e| named(&folder, format!("cannot be read: {e}")))?;
        // a folder under its own name before the links to it
        entries.sort_by_key(|e| (e.file_type().is_ok_and(|t| t.is_symlink()), e.file_name()));
        for path in entries.iter().map(|e| e.path()) {
            let real = path.canonicalize().map_err(|e| named(&path, format!("cannot be read: {e}")))?;
            if !real.starts_with(&home) {
                return Err(named(&path, "a link that leads out of the template; copy what it leads to into the template".into()));
            }
            if real.is_dir() {
                if seen.insert(real) {
                    folders.push_back(path);
                }
            } else if let Ok(rel) = path.strip_prefix(base) {
                out.push(rel.to_path_buf());
            }
        }
    }
    Ok(out)
}

/// The files of the template in `tdir` as `pkg_dir` is to hold them, each
/// checked. Over a package that is there a file is checked by itself: what it
/// asks of its neighbours is not said by those that it comes to replace, and a
/// unit that does not start is in the answer.
pub(crate) fn rendered(
    root: &Path,
    tdir: &Path,
    pkg_dir: &Path,
    slug: &str,
    params: &serde_json::Map<String, Value>,
) -> Result<Vec<(PathBuf, String)>, String> {
    let there = pkg_dir.exists();
    let render = |rel: &Path| {
        let template = fs::read_to_string(tdir.join(rel)).map_err(|e| e.to_string())?;
        let body = render_template(&template, slug, params)?;
        // a file of another kind (a note, say) is copied as it is
        if rel.extension().is_some_and(|ext| ["vjs", "vpl", "json"].iter().any(|kind| ext == *kind)) {
            let path = pkg_dir.join(rel);
            if there {
                checked_alone(&path, &body)?;
            } else {
                checked(root, &path, &body)?;
            }
        }
        if rel.extension().is_some_and(|ext| ext == "vjs") {
            params_in_command(&template, &body, slug, params)?;
            no_credential(&body)?;
        }
        Ok(body)
    };
    let mut files = Vec::new();
    for rel in template_files(tdir)? {
        let body = render(&rel).map_err(|why: String| format!("{}: {why}", rel.display()))?;
        files.push((rel, body));
    }
    Ok(files)
}

fn already_there(slug: &str) -> String {
    format!(
        "package {slug:?} already exists — pass force to overwrite the template-rendered files (local corrections in them will be lost)"
    )
}

/// Make the package `pkg_dir` of `files` at once: written [`aside`], and the
/// folder then renamed.
fn put_whole(root: &Path, slug: &str, pkg_dir: &Path, files: &[(PathBuf, String)], force: bool) -> Result<(), String> {
    let tmp = aside(root, slug);
    // one request at a time writes it, so what is there as one begins is what
    // a stop left
    let lock = decision_lock(root, &relative_to(root, &tmp));
    let _held = lock.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
    match fs::remove_dir_all(&tmp) {
        Err(e) if e.kind() != std::io::ErrorKind::NotFound => return Err(format!("{}: {e}", tmp.display())),
        _ => {}
    }
    let written = files.iter().try_for_each(|(rel, body)| {
        let path = tmp.join(rel);
        path.parent().map_or(Ok(()), fs::create_dir_all)?;
        fs::write(path, body)
    });
    written.and_then(|()| fs::rename(&tmp, pkg_dir)).map_err(|e| {
        let _ = fs::remove_dir_all(&tmp);
        // another request made the package meanwhile
        match pkg_dir.exists() {
            true if force => format!("package {slug:?} was made meanwhile: try again"),
            true => already_there(slug),
            false => e.to_string(),
        }
    })
}

pub(crate) fn provision(
    registry: &Registry,
    root: &Path,
    template: &str,
    slug: &str,
    params: &serde_json::Map<String, Value>,
    force: bool,
    actor: &str,
) -> Result<Value, Refused> {
    if !valid_template_name(template) {
        return Err("invalid template name".into());
    }
    if slug == ROOT_PACKAGE {
        return Err("invalid tenant_slug: default is the root's".into());
    }
    if !valid_slug(slug) {
        return Err("invalid tenant_slug (lowercase [a-z0-9_], starts with a letter)".into());
    }
    for (k, v) in params {
        if !k.chars().all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_') {
            return Err(format!("invalid param name {k:?}").into());
        }
        match v.as_str() {
            Some(s) if valid_param_value(s) => {}
            Some(_) => return Err(format!("param {k:?} contains forbidden characters").into()),
            None => return Err(format!("param {k:?} must be a string").into()),
        }
    }
    let tdir = root.join("templates").join(template);
    if !tdir.is_dir() {
        return Err(format!("unknown template {template:?} (no templates/{template}/)").into());
    }
    let pkg_dir = root.join("packages").join(slug);
    if pkg_dir.exists() && !force {
        return Err(already_there(slug).into());
    }
    // two phases: render + validate EVERYTHING in memory, then write
    let rendered = rendered(root, &tdir, &pkg_dir, slug, params).map_err(|why| format!("template {template:?}: {why}"))?;
    if rendered.is_empty() {
        return Err(format!("template {template:?} is empty").into());
    }
    let targets: Vec<PathBuf> = rendered.iter().map(|(rel, _)| pkg_dir.join(rel)).collect();
    let own = own_units(registry, root, &targets);
    let writing = refuse_unreloaded(registry, root, targets, |name| !own.contains(name))?;
    // a new package takes its name with all its files in it; one that is there
    // is written over, file by file
    let new = !pkg_dir.exists();
    if new {
        put_whole(root, slug, &pkg_dir, &rendered, force)?;
    }
    let mut created = Vec::new();
    for (rel, body) in &rendered {
        let target = pkg_dir.join(rel);
        let lock = decision_lock(root, &relative_to(root, &target));
        let _held = lock.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        let mut before = None;
        if !new {
            if let Some(dir) = target.parent() {
                fs::create_dir_all(dir).map_err(|e| e.to_string())?;
            }
            before = fs::read_to_string(&target).ok();
            write_whole(&target, body)?;
        }
        record_write(root, PROVISIONED, &target, actor, before.as_deref(), body);
        created.push(format!("packages/{slug}/{}", rel.display()));
    }
    reload(registry, root);
    drop(writing);
    let mine = ["flow", "connector", "detect"].map(|kind| format!("{kind}:{slug}:"));
    let made: Vec<String> = scan_all(root)
        .into_iter()
        .map(|s| s.name)
        .filter(|name| mine.iter().any(|unit| name.starts_with(unit)))
        .collect();
    let Outcomes { started, refused, starting } = outcomes(registry, made, Duration::from_secs(3));
    // the provisioner's next step is writing these — hand it the exact list
    let store = secrets::default_store();
    let mut secret_refs = Vec::new();
    let mut warnings = Vec::new();
    for (rel, body) in &rendered {
        if rel.to_string_lossy().ends_with(".vjs") {
            if let Ok(prog) = vjs::parse(body) {
                warnings.extend(credential_warnings(&prog).into_iter().map(|w| format!("{}: {w}", rel.display())));
                for (_, r) in prog.secret_refs {
                    if !secret_refs.iter().any(|e: &Value| e["ref"] == r.as_str()) {
                        let (status, _) = secrets::status(&*store, &r);
                        secret_refs.push(json!({"ref": r, "status": status}));
                    }
                }
            }
        }
    }
    let mut answer = json!({
        "ok": true, "tenant": slug, "template": template,
        "created": created, "started": started, "refused": refused, "secret_refs": secret_refs,
    });
    if !starting.is_empty() {
        answer["starting"] = json!(starting);
    }
    if !warnings.is_empty() {
        answer["warnings"] = json!(warnings);
    }
    Ok(answer)
}

/// Why a manifest's driver runs no connector: a driver a service declares
/// answers a flow's invoke from `services/` (ADR-0032).
pub(crate) fn unknown_driver(driver: &str) -> String {
    if connectors::answer::DRIVERS.contains(&driver) {
        format!("driver {driver:?} answers a flow's invoke: declare it in services/, and invoke the service")
    } else {
        format!("unknown driver {driver:?}")
    }
}

/// One synchronous test of a connector instance: evaluate its manifest with
/// the REAL secrets (a missing one fails here, in words), then run the
/// driver's probe — reach the remote side, touch nothing.
pub(crate) fn probe_connector(root: &Path, file: &str) -> Value {
    let verdict = (|| -> Result<String, String> {
        let path = guard_path(root, file).ok_or("path not allowed")?;
        let src = fs::read_to_string(&path).map_err(|e| e.to_string())?;
        let prog = vjs::parse(&src)?;
        let driver_name = prog.driver.clone().ok_or("not a connector manifest (no `driver`)")?;
        let mut engine = vjs::Engine::live(root.to_path_buf(), pkg_of_path(root, &path));
        // a service of sql-rpc is tested as a connector is
        if driver_name == "sql-rpc" {
            let table = connectors::answer::settings_of(&driver_name).unwrap_or_default();
            let config = connectors::manifest::read(&prog, &driver_name, table, &mut engine)
                .map_err(|e| connectors::humanize(&e))??;
            let stem = path.file_stem().map(|s| s.to_string_lossy().to_string()).unwrap_or_default();
            return connectors::answer::probe_declared(&driver_name, &stem, &config);
        }
        let driver = connectors::driver_for(&driver_name)
            .ok_or_else(|| unknown_driver(&driver_name))?;
        let config = connectors::manifest::read(&prog, &driver_name, driver.settings(), &mut engine)
            .map_err(|e| connectors::humanize(&e))??;
        let stem = path
            .file_stem()
            .map(|s| s.to_string_lossy().to_string())
            .unwrap_or_default();
        // the unit's own name and bus: a probe reads what its unit keeps
        // there, kafka-in its commits, and writes nothing
        let pkg = pkg_of_path(root, &path);
        let name = if pkg == "default" { format!("connector:{stem}") } else { format!("connector:{pkg}:{stem}") };
        let ctx = connectors::Ctx {
            place: connectors::places::FILES.known(&name),
            name,
            nats_url: vejas_connector::bus_url!(),
            stream: String::new(),
            subj_root: vejas_connector::names::here().root.clone(),
            config,
            running: Arc::new(AtomicBool::new(true)),
            host: connectors::host(),
            acts: Arc::default(),
            health: None,
            durable_as: None,
            load: vejas_connector::durable::Load::now(),
        };
        driver.probe(&ctx)
    })();
    match verdict {
        Ok(detail) => json!({"ok": true, "detail": detail}),
        Err(detail) => json!({"ok": false, "detail": detail}),
    }
}

/// Connector manifest paths (root connectors/ + packages/<pkg>/connectors/).
pub(crate) fn connector_manifest_paths(root: &Path) -> Vec<PathBuf> {
    let mut out = Vec::new();
    let mut scan = |dir: PathBuf| {
        if let Ok(entries) = fs::read_dir(&dir) {
            for e in entries.flatten() {
                let p = e.path();
                let named = p.file_name().map(|f| f.to_string_lossy().to_string()).unwrap_or_default();
                if p.extension().map(|x| x == "vjs").unwrap_or(false) && !named.starts_with('_') {
                    out.push(p);
                }
            }
        }
    };
    scan(root.join("connectors"));
    for dir in package_folders(root) {
        scan(dir.join("connectors"));
    }
    out
}

/// The program the `sap_*` tools speak to: the SAP bridge of
/// `connectors/sap-rfc`, which reads each request as one of its operations.
pub(crate) const SAP_BRIDGE: &str = "vejas-sap-rfc";

/// Whether a connector's CMD starts the SAP bridge: its first word names the
/// program.
pub(crate) fn starts_sap_bridge(cmd: &str) -> bool {
    cmd.split_whitespace().next().and_then(|program| Path::new(program).file_name()).is_some_and(|name| name == SAP_BRIDGE)
}

/// The REQUEST_SUBJECT of the one connector the `sap_*` tools reach: an
/// `exec-rpc` connector the runtime runs whose CMD starts the SAP bridge.
/// The tools send their caller's text, so they reach no other program.
/// Read from the manifests' literals, with no secret resolved. With none, or
/// with several, the call is refused, with why.
pub(crate) fn sap_subject(root: &Path) -> Result<String, String> {
    let mut enabled: HashMap<PathBuf, bool> = HashMap::new();
    let mut found = Vec::new();
    for path in connector_manifest_paths(root) {
        // connectors/ of the root or of a package, which runs when enabled
        let unit_root = path.parent().and_then(Path::parent).unwrap_or(root).to_path_buf();
        if unit_root != root && !*enabled.entry(unit_root.clone()).or_insert_with(|| package_enabled(&unit_root)) {
            continue;
        }
        let Ok(src) = fs::read_to_string(&path) else { continue };
        let Ok(prog) = vjs::parse(&src) else { continue };
        let literal = |name: &str| prog.surface.iter().find(|e| e.name == name).and_then(|e| e.value.as_str().map(str::to_string));
        if prog.driver.as_deref() != Some("exec-rpc") || !literal("CMD").is_some_and(|cmd| starts_sap_bridge(&cmd)) {
            continue;
        }
        found.push((from_root(root, &path.display().to_string()), literal("REQUEST_SUBJECT")));
    }
    match found.as_slice() {
        [] => Err(format!(
            "no connector runs the SAP bridge: the sap_* tools reach only an exec-rpc connector \
             whose CMD starts {SAP_BRIDGE}, with its REQUEST_SUBJECT (see \
             docs/examples/sap_rpc.vjs.example)"
        )),
        [(_, Some(subject))] => Ok(subject.clone()),
        [(file, None)] => Err(format!("{file} runs the SAP bridge with no REQUEST_SUBJECT given as a text")),
        several => Err(format!(
            "{} connectors run the SAP bridge, {}: the sap_* tools reach one, and would not know \
             which system they reach. Keep one",
            several.len(),
            several.iter().map(|(file, _)| file.as_str()).collect::<Vec<_>>().join(" and ")
        )),
    }
}

/// Drive the interactive SAP connector over the bus: send one JSON op to the
/// REQUEST_SUBJECT of the connector that runs the SAP bridge (`sap_subject`)
/// via NATS request/reply, return its reply. This is how the sap_* MCP tools
/// reach the live SAP without holding any state here.
pub(crate) fn sap_rpc_request(root: &Path, op: &Value) -> Result<Value, String> {
    let subject = sap_subject(root)?;
    let url = vejas_connector::bus_url!();
    let nc = bus::connect(&url)?;
    let payload = serde_json::to_vec(op).map_err(|e| e.to_string())?;
    let msg = nc
        .request(&subject, payload, Duration::from_secs(30))
        .map_err(|e| format!("SAP connector did not answer on {subject}: {e}"))?;
    serde_json::from_slice::<Value>(&msg.data).map_err(|e| e.to_string())
}

#[cfg(test)]
mod agent_tests {
    use super::*;

    #[test]
    fn an_agent_program_that_does_not_answer_is_stopped() {
        let sh = |script: &str| {
            let mut command = Command::new("sh");
            command.args(["-c", script]);
            command
        };
        let start = Instant::now();
        // what it started holds its output too
        let why = answer_of(sh("sleep 30 & sleep 30"), Duration::from_millis(300)).unwrap_err();
        assert!(why.starts_with("agent: no answer within"), "{why}");
        assert!(start.elapsed() < Duration::from_secs(10), "{:?}", start.elapsed());
        assert_eq!(answer_of(sh("echo '# flow: a'"), Duration::from_secs(30)).as_deref(), Ok("# flow: a\n"));
        // one that ended well has answered, though something it left holds its output
        let left = answer_of(sh("sleep 30 & echo '# flow: b'"), Duration::from_secs(1));
        assert_eq!(left.as_deref(), Ok("# flow: b\n"));
    }
}

#[cfg(test)]
mod template_tests {
    use super::*;

    /// A project with one template, of one file.
    fn project(name: &str, file: &str, src: &str) -> PathBuf {
        let root = std::env::temp_dir().join(format!("vejas-template-{name}-{}", std::process::id()));
        let _ = fs::remove_dir_all(&root);
        let path = root.join("templates/t").join(file);
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        fs::write(path, src).unwrap();
        root
    }

    fn made(root: &Path, params: Value) -> Result<String, String> {
        let params = params.as_object().unwrap().clone();
        let files = rendered(root, &root.join("templates/t"), &root.join("packages/acme"), "acme", &params)?;
        Ok(files.into_iter().map(|(_, body)| body).collect())
    }

    #[test]
    fn a_param_that_a_command_holds_is_one_word_and_no_option() {
        let root = project(
            "command",
            "connectors/pull.vjs",
            "driver \"exec-source\"\nSUBJECT = \"vx.${tenant_slug}.in\"\nCMD = \"pull.sh ${account}\"\nENV = {ACCOUNT_NAME: \"${label}\"}\n",
        );
        for value in ["a b", "a&b", "$HOME", "a#b", "-rf", "a?b"] {
            let why = made(&root, json!({"account": value, "label": "x"})).unwrap_err();
            assert_eq!(
                why,
                "connectors/pull.vjs: param \"account\" is in CMD, which a shell reads: it takes letters, digits and \
                 _./:=@%+,- there, and does not begin with -; give any other value in ENV, and write \"$NAME\" in the CMD",
                "{value}"
            );
            // elsewhere in the same file the value is taken
            assert!(made(&root, json!({"account": "x", "label": value})).is_ok(), "{value}");
        }
        for value in ["", "eu-1", "a_b.c/d:e=f@g%h+i,j"] {
            let body = made(&root, json!({"account": value, "label": "A B"})).unwrap();
            assert!(body.contains(&format!("pull.sh {value}\"")), "{body}");
            assert!(!body.contains("vxparam"), "{body}");
        }
        let _ = fs::remove_dir_all(&root);
    }

    #[test]
    fn a_command_put_together_holds_the_params_of_its_texts_and_of_the_constants_it_names() {
        // (the settings after the driver, whether the command holds the param)
        let rows = [
            ("BIN = \"true\"\nCMD = f\"{BIN} x\"\nENV = {A: \"${label}\"}\n", false),
            ("BIN = \"true\"\nCMD = BIN + \" x\"\n# for ${label}\n", false),
            ("HOST = \"${label}\"\nCMD = \"pull.sh \" + HOST\n", true),
            ("HOST = \"${label}\"\nCMD = f\"pull.sh {HOST}\"\n", true),
            ("A = \"${label}\"\nB = \"-h \" + A\nCMD = \"pull.sh \" + B\n", true),
            ("T = {host: \"${label}\"}\nCMD = \"pull.sh \" + T.host\n", true),
            ("B = \"x\"\nA = B + \"${label}\"\nENV = {V: A}\nCMD = \"pull.sh\"\n", false),
            ("CMD = \"pull.sh \" + lower(\"${label}\")\n", true),
        ];
        for (n, (settings, held)) in rows.into_iter().enumerate() {
            let src = format!("driver \"exec-source\"\nSUBJECT = \"vx.in\"\n{settings}");
            let root = project(&format!("composed-{n}"), "connectors/pull.vjs", &src);
            let answer = made(&root, json!({"label": "a b"}));
            assert_eq!(answer.as_ref().is_err_and(|why| why.contains("param \"label\" is in CMD")), held, "{src} {answer:?}");
            assert_eq!(answer.is_ok(), !held, "{src} {answer:?}");
            assert!(made(&root, json!({"label": "a.b"})).is_ok(), "{src}");
            let _ = fs::remove_dir_all(&root);
        }
    }

    #[test]
    fn a_template_gives_a_credential_by_secret() {
        let src = |token: &str| format!("source \"vx.in\"\nTOKEN = {token}\nemit \"vx.out\", {{n: 1}}\n");
        let root = project("credential", "flows/a.vjs", &src("\"${token}\""));
        let why = made(&root, json!({"token": "made-up-plain-1"})).unwrap_err();
        assert_eq!(
            why,
            "flows/a.vjs: TOKEN reads as a credential, and a file never holds one: store it (POST /secrets/set, \
             vejas_set_secret) and give secret(\"path/key\") in its place"
        );
        fs::write(root.join("templates/t/flows/a.vjs"), src("secret(\"${tenant_slug}/token\")")).unwrap();
        assert!(made(&root, json!({})).unwrap().contains("secret(\"acme/token\")"));
        let _ = fs::remove_dir_all(&root);
        for (file, src) in [
            ("services/s.vjs", "out.h = {Authorization: \"Bearer ${token}\"}\n"),
            ("connectors/c.vjs", "driver \"http-out\"\nURL = \"http://x\"\nSUBJECT = \"vx.out\"\nHEADERS = {Authorization: \"Bearer ${token}\", E: secret(\"a/b\")}\n"),
            ("package.vjs", "API_TOKEN = \"${token}\"\n"),
        ] {
            let root = project("credential-kind", file, src);
            let why = made(&root, json!({"token": "made-up-plain-1"})).unwrap_err();
            assert!(why.starts_with(&format!("{file}: ")) && why.contains("reads as a credential"), "{why}");
            let _ = fs::remove_dir_all(&root);
        }
    }

    #[test]
    fn no_tenant_has_the_name_of_the_roots_package() {
        assert!(!valid_slug("default"));
        let registry: Registry = Arc::default();
        let none = serde_json::Map::new();
        let why = provision(&registry, Path::new("/nowhere"), "t", "default", &none, false, "test").unwrap_err();
        assert_eq!(why.1, "invalid tenant_slug: default is the root's");
    }
}
