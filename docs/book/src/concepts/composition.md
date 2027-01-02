# Composing services

A flow does one job end to end. When it needs something it does not hold, it
calls a **service** with `invoke`: a piece of logic several flows share
(format an alert, classify a ticket, shape a payload), or a system that
answers (the current state of an order, from an API or a database). The flow
writes the
call the same way in both cases, and a service can move from one to the
other without touching the flows that call it.

## A service is a flow without a trigger

A service lives in `services/<name>.vjs` (or `packages/<pkg>/services/`). It
looks like a flow but declares no `source`, `api`, or `tool` — it never runs
on its own. It receives named arguments, and produces variables. Real
example (`services/format_alert.vjs`):

```
# service: format_alert — Inputs: sev, subj, email. Output: alert_text.
alert_text = f"[{sev}] {subj} - {lower(email)}"
```

A service written in VejasScript is pure, and everything true of a flow
holds: its literals are part of the [business surface](business-surface.md),
it is statically analyzable, and it has no I/O of its own.

## A service that answers from a system

A service can declare a connector instead of holding code (ADR-0032).
`services/get_order.vjs`:

```
driver "http-rpc"
BASE_URL = "https://orders.example"
URL = "{BASE_URL}/orders/{id}"
HEADERS = {Authorization: f"Bearer {secret("orders/token")}"}
TIMEOUT_MS = 5000
ATTEMPTS = 3
DELAY_MS = 500
```

A flow invokes it as it invokes any service, and reads what came back:

```
o = invoke get_order(id: data.orderId)
emit "vx.orders.ready", {id: data.orderId, state: o.body.status}
```

### A service that only reads

A declaration whose call changes nothing at its system says so with
`READS = true`, and a [tool](agents-mcp.md#tools-that-only-read) that calls it
can then be one that only reads. The runtime takes the line only as the file
writes it:

- `READS` and `METHOD` are each written once, at the top of the file, as they
  are: `READS = true`, and `METHOD` `"GET"` or `"HEAD"`, written even though
  `GET` is the default;
- `HEADERS`, when the file has it, is one table with its names written out,
  none of them `X-HTTP-Method-Override`, `X-HTTP-Method` or
  `X-Method-Override`.

Otherwise the service counts as acting, and `vejas-runtime check` and the load
say why (`READS = true does not hold: METHOD is POST`). It answers flows as
before. The runtime cannot know what a `GET` does at the other end: the line is
its author's word for that. Do not write it for a system that sends a secret
back: a tool that calls it answers an agent, and the masks know a secret only
as it is.

- `{name}` in `URL` takes the argument `name`, percent-encoded, or the
  setting `name` as written. Every argument must appear in the URL, except
  `body`, which is sent as the JSON body. `METHOD` is `GET` unless set.
- `BODY = "text"` or `BODY = "base64"` sends the argument `body` as it is, for
  a system that does not read JSON: the characters of a text, in UTF-8, or the
  bytes that a base64 holds. A call without `body` sends none. Anything else
  is refused before a request is made, and `catch` takes it. `HEADERS` then
  has to say the `Content-Type`: without it, the flow that calls the service
  does not load ([texts that are not JSON](../guides/files-and-documents.md)).
- The settings are the service's own. An argument may not have the name of
  one, so a flow cannot choose the host its credentials go to. An argument
  may not make a segment of the path empty, `.` or `..`, which would reach
  another resource; in the query, any value goes. A setting goes in as written, so
  a secret placed in the query must hold only characters a URL takes as
  they are.
- `vejas-runtime vjs-check` reports an argument the service does not take,
  when the declaration writes its `URL` as a literal. So does a preview.
- The answer is `{status, body, headers}`, with the arguments the flow
  passed, as a service of code gives them back. `body` is parsed when it is
  JSON and is text otherwise, without the byte order mark that UTF-8 may have
  at its head; a body that is one whole number too long to keep all its digits,
  under a type that is not JSON, is its text. Header names are in lower case.
- Where the answer's `Content-Type` names a `charset` that `decode` knows
  (`text/xml; charset=ISO-8859-1`), `body` is the text that it says. An answer
  whose bytes are not UTF-8, with no such charset, also has `base64`, the
  bytes; in `body`, each byte that does not fit is then `�`. JSON in UTF-8 is
  read as such, whatever the type says.
- A status listed in `ANSWERS` is an answer; by default, any 2xx.
  `ANSWERS = [200, 404]` lets the flow decide what a 404 means. A call
  follows no redirect, which would take the service's headers elsewhere: a
  3xx is an answer only if `ANSWERS` lists it, and the flow reads
  `location`.
- Any other status, a timeout (`TIMEOUT_MS`, 10 s by default) or a network
  error fails the run, with an error that names the service and the cause:
  `get_order: HTTP 503`. A failure that may change later (401 or 407, which
  speak of the credential, 429, a 5xx, a timeout, the network) means the
  system is down: a flow on the bus **holds** its message until it answers
  (below). `RETRY_ON`, when a service has it, lists the statuses that may
  change in place of these. A failure no later try changes (another 4xx, 403
  among them: a service may refuse one resource) is a
  [dead letter](../guides/dlq-replay.md) at once, replayed once the cause is
  fixed. A run's emits leave only when it succeeds, so a message tried again
  emits once.
- `WHEN_DOWN = "dead-letter"` keeps the path a call took before the hold:
  the message comes back after `DELAY_MS` (1 s, at most an hour), until it
  has run `ATTEMPTS` times (3), and never past the five runs of any
  message; then it is a dead letter. A secret store that
  does not answer when the declaration is read takes that path whatever the
  service says.
- A flow that knows what such a failure means writes the call in a `try`:
  its `catch` runs instead of the dead letter (ADR-0039): at once when the
  service does not try again; for a service that says `"dead-letter"`, on
  the run that spends the attempts; for one that holds, when a person
  releases the held message. `e.status` holds the status the system
  answered, null when it gave none.
- The error names no URL and no header, and is masked as the trace record
  masks one, so a credential reaches no log, span, answer or dead letter.
- A flow that calls a system takes its messages one by one: it asks for the
  next once it has acked the last. Its messages then wait in no queue while
  calls run. It keeps the one it runs in progress on the bus, from before its
  first call until it is settled, so a call may last longer than the
  consumer's `ack_wait` (30 s) and no other instance is given the message. A
  stop of the runtime gives it back only once its run has ended, within
  `VEJAS_STOP_SECS`. A call counts wherever the flow writes it: a statement,
  an emit's body, a condition, a text's hole. A flow that only computes takes
  them 64 at a time.
- A message that comes back, on a second delivery or later, runs alone: what
  ran before it is settled first, and it is settled as soon as it ends. Emits
  the bus does not confirm then hold no other message, and at its fifth
  run they make it a [dead letter](../guides/dlq-replay.md).
- A flow on the bus reads the declaration again at most once a second: an
  edit of it is picked up within that time, and a secret changed in its store
  within 30 seconds ([Secrets](secrets.md)). An `api` flow reads it at each
  request.
- `TIMEOUT_MS` bounds the connection, TLS and the answer. The name lookup is
  outside it.
- In an `api` flow, a failed call answers the caller 502, or 504 after a
  timeout.
- The call carries the message's trace (`traceparent`): a system that reads
  it continues the trace.
- A call is made at least once. When a later step of the run fails, the
  message's next delivery calls again. A service that changes something must
  be idempotent, with a key the flow passes, such as the event's id.
- A run that is shown (a preview, `vejas_run_flow`, a replay, time travel,
  the canary, a golden capture) calls no system: such an invoke fails there
  and says why. A replay, time travel and the canary leave out an event whose
  two runs reach the same call, and count it as `not_recorded`. A candidate
  that calls with other arguments, calls another service or fails before
  its call has changed what the event does, and counts as changed. An
  event whose two runs both fail sends nothing either way: it does not count as
  changed, and its results keep both errors. Reading the answers
  recorded with the event instead is the next step of ADR-0032.
- A run refused because the runs together hold all they may
  (`VEJAS_RUNS_MAX_BYTES`) says nothing of the flow. A preview,
  `vejas_run_flow`, a replay and a time travel end with that error (503 with
  `Retry-After: 1`), and the canary leaves the event out, counted with
  `not_recorded`.
- The credentials stay in the declaration, through `secret()`; the flow
  never sees them.


### An answer that is kept

Some questions are asked again and again, and their answer holds for a while:
the rate of a currency or the label of a product, asked for each line of each
order. A service that only reads can keep what its system answered:

```
driver "http-rpc"
URL = "https://rates.example.com/latest/{currency}"
METHOD = "GET"
READS = true
CACHE_SECS = 600
```

For ten minutes, `invoke rate(currency: "CHF")` gets the answer of the first
call without another one, in every flow that calls the service. `CACHE_SECS` is
1 to 604800 seconds (seven days), counted from when the answer arrived. It is a
setting of `http-rpc` and of `sql-rpc`, and needs `READS = true`: without that
line the file is refused. Where `READS = true` does not hold (a `METHOD` of
`POST`), nothing is kept, and the load says why.

- A good answer is kept whole: `status`, `body` and `headers`, or the rows of a
  database. What is an answer is what `ANSWERS` says: a 404 listed there is kept
  too. A failure is not kept: the next one to ask calls.
- An answer is given until its time is over, a token among them, also when
  another system refuses it before; `POST /reload` empties what is kept.
- The answer is that of one request. Another argument, another setting (the
  `URL`, a header, the `SQL`) or a secret with a new value asks for another
  one.
- Those who ask for the same at the same time make one call. The others wait
  for it, `TIMEOUT_MS` of the service at most, and get its failure if it fails.
- A reload (`POST /reload`) empties what is kept, and nothing is kept over a
  restart.
- A preview and an approved action ask the system each time, and keep nothing:
  what a person approves rests on what the system says then.
- Each instance keeps its own answers, in its memory.
- An instance keeps at most 20,000 answers and 64 MiB of them, for all its
  services together. The one unused for longest goes first. An answer over
  1 MiB is given and not kept.

A run's trace says which of its calls were answered so, and how old the answer
was. [`/metrics`](../guides/observability.md#every-family) counts both kinds,
and the panel says it on the page of the service.

### A service that is a database

A declaration with `driver "sql-rpc"` is a statement on a PostgreSQL database,
or a list of statements run in one transaction
([a database from a flow](../guides/databases.md)):

```
driver "sql-rpc"
URL = "postgres://db.example:5432/shop"
USERNAME = "vejas"
PASSWORD = secret("shop/password")
READS = true
SQL = "select id, total from orders where customer = {customer}"
```

`o = invoke orders_of(customer: id)` then gives `{rows, count}` with the
arguments. Each `{name}` of the statement is an argument, bound as a value. The
hold, the `catch`, the flow that takes its messages one by one, the call made
at least once and the run that is shown without a call are as above and below.
In a `catch`, `e.code` is the code of PostgreSQL and `e.status` is null.
`READS = true`, written once as it is, makes the transaction read only, and is
all that a tool that only reads asks of it. There is no `traceparent` for a
database, and no `ANSWERS` or `RETRY_ON`: what is tried again goes by the code
of the error.

## While a system is down: the hold

A declared service holds by default (`WHEN_DOWN = "hold"`, ADR-0040). When a
run fails on a call a later try may change, the flow keeps the message in
hand instead of sending it back. A sink does the same for the system it
delivers to ([Connectors](connectors.md#while-its-system-is-down-a-sink-holds)).

```
driver "http-rpc"
BASE_URL = "https://payments.example"
URL = "{BASE_URL}/payments/{id}"
HEALTH_URL = "{BASE_URL}/health"
ATTEMPTS = 3
DELAY_MS = 1000
PROBE_MAX_MS = 60000
```

- The run is tried again in hand, `DELAY_MS` apart, up to `ATTEMPTS` runs.
  Nothing is announced: a blip costs a delay.
- Then the flow is **held**. It probes after `DELAY_MS`, then twice as long
  each time, up to `PROBE_MAX_MS` (60 s by default). With `HEALTH_URL`, a
  probe is a GET that answers 2xx when the system is up, with the service's
  headers; without it, the probe is the held message's run itself, which
  calls again what the run called before the failing call.
- A flow held on a 401 or a 407 reads its secrets again at each run: once the
  credential is changed in the [secret store](secrets.md), the next probe has
  the new one. A 401 or 407 from the `HEALTH_URL` lets the run be tried.
- When the system answers, the held message runs first, then the ones
  behind it, in the order they came. No message behind it was called during
  the outage, and none became a dead letter. They wait as long as the stream
  keeps them ([its limits](../guides/observability.md#what-waits-near-the-streams-limits)).
- A failure no later try changes ends the hold for that message: its catch
  runs, or it is a dead letter, and the flow goes on.
- Tries during a hold are not runs of the message: neither the five-run cap nor
  a catch's last run fires during a hold. The message is told to the bus as still in
  progress while it waits.
- A flow that calls a service that holds takes one message at a time across
  all instances (`max_ack_pending = 1` on its consumer): while one holds a
  message, the others wait. A flow that calls such a system for only some of
  its messages holds the others too: that is the price of order. Such a
  service says `WHEN_DOWN = "dead-letter"`.
- A stop gives the held message back to the bus at once, first in line for
  the next instance.
- What is seen: the flow's `status` is `held` and its `hold` in
  `GET /topology` and `vejas_topology` gives the service, since when, the
  last error, the runs, the probes, the next probe and the messages behind.
  `held`, `resumed`, `failed`, `released` and `stopped` are published on `vx.flow.events`, an
  ordinary subject, as dead letters are on `vx.dlq.events`. `/metrics` has
  `vejas_flow_held{unit,service}` and `vejas_hold_probes_total{unit}`. The
  trace record of the run that ends the hold carries `vejas.hold.ms`, its
  runs, its probes, and why the last run that failed did
  (`vejas.hold.last_error`). A flow or a detect unit stopped after three dead
  letters in a row (ADR-0015, Amendment E) is seen the same way: `held`,
  then `released` or `stopped`, with `service` null and `in_a_row`, and
  `vejas_flow_held` with `service=""`.
- A person can `POST /hold/release` with `{"unit": "flow:pay"}`: the held
  message runs once more, the held service answers it with the failure it
  gave and is not called, so its catch runs now, or it is a dead letter.
  Calls the flow makes before that one are made again: a service that
  changes something must take the same call twice. `POST /hold/probe` has
  the flow probe now. Both take the write token, are human acts in governed
  mode (the approval token, as a DLQ replay), and are written to the audit
  with who asked. They are answered once the flow took them, between two
  probes; a flow that holds nothing on this instance, or whose hold ended
  meanwhile, answers 409, and an act the audit could not record answers 500.
- A probe that ends in a failure no later try changes (a 404) ends the hold:
  `failed` on `vx.flow.events`, and its catch runs or it is a dead letter. A
  stop announces `stopped`. While held, the flow probes the service that
  failed last.
- The message stays in progress for the bus (`+WPI`, every third of the
  `ack_wait`) from its first failure, or from before its first call when the
  flow takes its messages one by one, until it is settled, through the runs
  and the probes. A flow that took its messages in rounds settles the runs
  before the held message in its round and gives the others back, first to
  last, in the round after its first call too. While the connection to the
  bus is down, no probe is made. When the bus has not answered for two
  thirds of the `ack_wait`, the message may soon be another instance's: the
  hold ends (`stopped`), and the flow runs the message again only once the
  bus gives it again.
- An `api` flow is never held: it answers at once, 502 or 504, or its catch
  runs. A run that is shown makes no call.

## An emit the bus has no room for

A flow or a detect unit also holds when the stream of one of its emits has no
room for it now: full and discarding new messages, no storage or resources
left, no leader, no server that answers for it, or a copy under the same id that
it is still storing. The run is done, so what
waits is the emit: it is sent again, the same bytes under the same id, until
the stream stores it. The emits of the run that are stored are not sent again.

- The hold shows as any other, with `the bus` in place of a service, and its
  `last_error` says what the stream answered. It probes after a second, then
  twice as long each time, up to 5 s, and after a second again once a probe had
  something stored. `POST /hold/probe` sends at once.
- A stream that is removed during the hold keeps it, with `no stream stores this
  subject`, until the stream is there again.
- The messages whose emits wait stay in progress, and none behind them goes
  first. The runs of the same batch whose emits are all stored are acked
  before the wait.
- `POST /hold/release` makes a dead letter of each message whose emits wait,
  and the flow goes on. A detect unit has no release.
- A stop or a reload gives a flow's messages back to the bus, first to last,
  and they run again, with none of their runs counted. A detect unit's alerts
  that still wait become dead letters, which a replay publishes.
- An `api` flow does not wait: it answers 503, and its caller sends again.

## `invoke` — merge, or capture

A flow calls a service with named arguments, two ways:

```
# merge: the service's outputs land in THIS flow's variables
invoke format_alert(sev: code, subj: subject, email: requester.email)
emit "vx.slack.out", {text: alert_text}          # alert_text came from the service

# capture: take the service's whole pipeline as one document
d = invoke format_alert(sev: code, subj: subject, email: requester.email)
emit "vx.slack.out", {text: d.alert_text}
```

Merge is the common case — the service extends the caller's pipeline.
Every variable the service ends with lands in the caller's, except one that
the calling file declares as a constant (an UPPERCASE literal at its top
level): that one keeps the caller's value. A service reads all its arguments
as `event`, so no argument is named `event`.
Capture is for when you want the result as a self-contained document (to
nest, compare, or pass on).

## Across packages: `EXPORTS`

[Packages](../reference/vejascript.md) group flows and services. A service
is **package-private by default**. To call one from another package, the
owning package must export it in its `package.vjs`:

```
# packages/notifications/package.vjs
ENABLED = true
EXPORTS = ["notify_slack"]     # callable from other packages; the rest stays private
```

`ENABLED` is `true` or `false`, and `EXPORTS` a list of texts, each written once
as it is. A package switched off runs no unit and serves no `api` route and no
tool. A `package.vjs` that gives one of the two another kind of value, or a name
close to one of them (`enabled`, `ENABLE`, `EXPORT`), or that does not parse or
cannot be read, refuses the whole package: its units are listed as failed, with
the reason, and a call of one of its services fails with the same reason. Once
the file is corrected, they start at the next reload (`POST /reload`, or a
restart). Another name is left alone. With no `package.vjs`, or no `ENABLED` in
it, the package runs.

No package is called `default`: it is the name of the root, and its units would
have the names of the root's. Such a folder is refused, and the root's units run
as if it were not there. Likewise, two files that give one unit name are not
loaded, and the reason names both.

Then, from another package:

```
invoke notifications:notify_slack(message: alert_text)
```

## When to compose, and when to use the bus

- **`invoke`** when it's *synchronous shared logic* inside one processing
  step — formatting, classification, a lookup shape — or a question the step
  needs a system to answer: enrichment, a lookup. It runs in the caller's
  pipeline, same event, no persistence boundary.
- **The bus** (`emit` to a subject another flow `source`s) when it's a
  *separate stage* that deserves its own delivery guarantee, retry/replay, or
  independent scaling — the persisted, at-least-once path. Between packages,
  prefer the bus; `EXPORTS` is the deliberate exception for genuinely shared
  synchronous helpers.

A rule of thumb: if you'd want the step to survive a crash and replay on its
own, it's a bus hop, not an `invoke`.
