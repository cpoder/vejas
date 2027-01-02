# Upgrade

Most of this page is for a deployment that runs 0.8.0 and takes 0.10.0. One
that runs 0.10.0 reads [the last
part](#from-0100-to-the-next-release) alone. Read yours once before you start
the new runtime.

## Before

Run the new release's `check` on the whole workspace: flows, services,
connectors, packages and detects. It needs no bus and no secret, and it can
run beside the deployment that is up
([Checking a workspace](../reference/command-line.md#checking-a-workspace)).

```sh
vejas-runtime check my-root
```

Each refused file is a line that says why. Correct a copy and keep the files
of 0.8.0: [the way back](#the-way-back) wants them. Set `VEJAS_SUBJECT_ROOT`
for the command when yours is not `vx`. `check` does not read the runtime's environment: see the settings under
[Flows and connectors](#flows-and-connectors).

A NATS user with a publish allow-list needs more subjects than with 0.8.0. Add
them first: the lists for
[detects](../concepts/detects.md#several-runtimes), for
[flows and sinks](https://github.com/cpoder/vejas/blob/master/docs/SUBJECTS.md#durable-consumers),
for the bucket `<stream>_RUNS`, which the runtime now makes by itself
([how a message dies](dlq-replay.md#how-a-message-dies)), and, with a stream
or a root of its own, for
[the deployment's names](https://github.com/cpoder/vejas/blob/master/docs/SUBJECTS.md#two-deployments-on-one-bus).

Update the bus's server with the runtime: nats-server 2.10.25 or newer, best
2.14, which the repository's `docker-compose.yml` takes and which reads the data
that 2.10 wrote. A server older than 2.10.25 can pass over dead letters that it
holds, so that a list, a replay or a purge misses them. One before 2.11.11, and
2.12.0, can forget how far a unit has read when it is killed as it writes it: the
unit then reads the stream from its first message. The runtime says either in
its log as it starts. With the repository's file it is `docker compose pull nats`
and a restart, the data being in its volume (first time: see below).

## The bus of `docker-compose.yml`

This is for a bus that the repository's `docker-compose.yml` runs. The file of
0.8.0 keeps its data inside its container, and a container that is made again
starts with none. The file of this release keeps it in a volume, and makes the
container again as it starts: take the data out before you take the file.

```sh
docker compose stop
docker compose cp nats:/tmp/nats/jetstream ./bus-data
git pull                                    # brings the new docker-compose.yml
docker compose pull nats                    # the newest server of the 2.14 line
docker compose up --no-start
docker compose cp ./bus-data nats:/data/jetstream
docker compose up -d
```

`nats stream ls -a` lists what it did before. Then remove `./bus-data`.
[What the bus keeps](../concepts/bus.md#what-the-bus-keeps) is the rest of the
subject, a power cut included.

## Detects

### Refused at load now

0.8.0 loaded each of these.

| Code | A rule that meets it | What to write |
|---|---|---|
| | `.from(Bus, topic: "orders")` or `.to(...)` outside the subject root | a subject under the root: `vx.orders` ([outside the root](https://github.com/cpoder/vejas/blob/master/docs/SUBJECTS.md#reading-from-outside-the-root)) |
| | two event types read `vx.auth` and `vx.>` | one type for the two, told apart with `.where()` |
| E013 | `join(A, B)` with no `.window()`; `.window(5s, sliding: 10s)` | `.window(5m)` after the join; a slide no longer than the window |
| E015 | `.within()` twice on one stream | one `.within()` |
| E016 | `join(stream X = EventX, ...)`; `.aggregate()` on a join | declare `X` above, then `join(X, ...)`; aggregate in a second stream with a `.window()` |
| E020 | `.each()`, or `all A as x`, with no `->` | a sequence, or a named `pattern` |
| E023 | `.emit(...)` then `.where(...)` | `.where()` before `.emit()` |
| E024 | `.allowed_lateness()` on a stream that reads another stream's output | declare it on the stream that reads the input events |
| E044 | a `pattern` and a `stream` of one name | another name for one of them |
| E045 | `A as a -> all B as b` with no `.within()` | add `.within()` |
| E047 | the aliases `a` and `a_b` in one sequence | rename `a_b` |
| E048, E049 | `.emit(timestamp: a.ts)`; `.emit(y: a.v, y: b.v)` | another name, as `event_time`; a name for each field |
| E055 | a field that the operator before does not give | give it there: `last(threshold)` in an `.aggregate()` |
| E062 | `.emit(v: 1 / 0)` | an expression that has a value |
| E063, E064 | `v is 1`, `v == null`, `v != null` | `v == 1`, `v is null`, `v is not null` |
| E090 | `.forecast()` | a stream on the first steps of the pattern, to be warned early |
| E090 | `.trend_aggregate()` after a pattern | `count()`, `sum()` and the other aggregates over the closure |
| E100, E101 | `import "other.vpl"`; `context`, `.context()` | the declarations in the same program; no context |
| E102 | `timer(0s)` | a period above zero |
| E103, E104 | `.enrich(...)`, `.alert(webhook: ...)` | `.to()` a subject that a flow reads, and call the system there |
| | an output field `if`, `then` or `else`; `where v > a.v.log()` on one line | the name between backticks; `log(a.v)`, or `.log()` on its own line |

### Read otherwise

These rules load, and give other results than with 0.8.0.

- **Durations and dates in a payload are milliseconds.** `90s` is `90000`, and
  `b.timestamp - a.timestamp` is a number of milliseconds. Change what reads
  the alerts.
- **A step stamped before the one before it is not taken.** A `B` stamped
  earlier than its run's `A` does not follow it, counted in
  `sequence_steps_out_of_order`. Stamp every source a sequence reads
  ([the contract](../concepts/detects.md#the-contract)).
- **Each event of a closure waits for its own.** In
  `Login -> all Purchase as p -> Refund where order == p.order`, each purchase
  gives its match at its own refund. `-> NOT Refund` there gives one match for
  each purchase that no refund answered. Write `.longest()` for one match.
- **A window's result is dated at the end of its window**, not at its last
  event.
- **A sliding window gives one result for each slide**, once the event time
  passes its end, not one for each event.
- **A late event is not added to a window that gave its result.** It is
  counted in `late_events`. `.watermark(out_of_order: 30s)` waits longer
  ([sources that lag](../concepts/detects.md#sources-that-lag-sources-that-catch-up)).
- **A `join()` gives its results**: check what reads them
  ([Joins](../concepts/detects.md#joins)). So does an absence in the middle of
  a sequence (`A -> NOT B -> C`).
- **One message is one event.** An array is a dead letter: a flow splits a
  batch ([the contract](../concepts/detects.md#the-contract)).
- **The default subject of a packaged rule names its package**:
  `vx.detect.<package>.<unit>.<stream>`. To keep the old subject, write it in
  `.to()`.

The [engine's CHANGELOG](https://github.com/varpulis/varpulis/blob/98c7784fe389d35df7e0d864f0afdcaf0d59a40d/CHANGELOG.md)
has every change of the rules.

## Flows and connectors

`check` names what a file must change:

- what the parser would read in part, such as a missing comma or `5m` as a number: [expressions](../reference/vejascript.md#how-an-expression-is-read);
- a `source`, an `emit` or a `SUBJECT` outside the subject root: [subjects](https://github.com/cpoder/vejas/blob/master/docs/SUBJECTS.md);
- a manifest setting that nothing reads or that is out of bounds: [settings](../concepts/connectors.md#the-settings-of-each-driver);
- a `respond` that follows another, or a status outside 200 to 599; two files with one route: [APIs](expose-an-api.md#sync-a-flow-that-is-an-api);
- `ENABLED` or `EXPORTS` written otherwise in a package: [packages](../concepts/composition.md#across-packages-exports);
- `True`, `False`, `None`, a function that does not exist, a name of a filter that could be the item's or the flow's, and an argument of `invoke` that its service never reads: [what an operation takes](../reference/vejascript.md#what-an-operation-takes).

Look at these yourself:

- A comparison or arithmetic on a field that may be missing, or that may hold a text, now fails the run: write what it is worth, `(total ?? 0) > LIMIT`, or `num(total)`. So do `for` and a filter on one item sent alone, and a list read by anything but a whole number.
- A filter that reads the event, an argument or a path parameter by its short name (`lines[country == "FR"]`, `prices[sku == wanted]`) fails the run, and the error says what to write: `event.country`. Where some items have a field of that name, an item without one reads null. [What an operation takes](../reference/vejascript.md#what-an-operation-takes).
- `not a in B` is now `not (a in B)`, `[]` goes one level into lists of lists, `[1 -1]` is a subtraction, and a constant has its value everywhere: [expressions](../reference/vejascript.md#how-an-expression-is-read).
- A division by zero fails the run, where 0.8.0 gave null: after five runs the message is a dead letter.
- An `api` flow answers once, and one that reaches no `respond` answers 202 without its emits: [APIs](expose-an-api.md#sync-a-flow-that-is-an-api).
- A flow, an output or a rule that you add starts with what is published from then on, not with the history the stream holds. To catch up on the past, ask `POST /units/start`; a script that publishes before its unit is there does the same ([durable consumers](https://github.com/cpoder/vejas/blob/master/docs/SUBJECTS.md#durable-consumers)).
- Consumers made by 0.8.0 do not say their unit's text until the unit has started once on the new release. A file renamed in the same deploy as the upgrade counts as new: upgrade first, rename after. 0.8.0 also leaves on the bus the consumer of a file that was renamed or removed: a file that takes that name again goes on where it stopped. For a unit that starts with the new messages, remove that consumer first (`nats consumer rm VEJAS flow_<name>`).
- A sink now waits while its system is down, and `http-out` and `slack-out` wait 30 s for an answer: [sinks](../concepts/connectors.md#while-its-system-is-down-a-sink-holds).
- In a URL's user and password, a `%` followed by two hexadecimal digits is an escape: write `%25` for a `%` that is meant.
- Exec commands have time limits, meaningful exit statuses 65, 75 and 77, a ready line, and no longer inherit `NATS_URL`: [exec bridges](../connectors/exec.md).
- SAP needs `CONFIRM = true` and another sink command: [SAP](../connectors/sap.md). Salesforce needs `SF_OPERATION` and gives typed values: [Salesforce](../connectors/salesforce.md).
- AMQP and IBM MQ want their queue or durable named, and `mqtt-out` adds the instance to its client id in a cluster: [brokers](../connectors/brokers.md).
- Numbers compute as they are written, `0.0` is equal to `0`, a number reads a table, and `seen` takes `5.0` as `5`: [expressions](../reference/vejascript.md).
- An empty secret is missing: [secrets](../concepts/secrets.md).
- A credential written out as a text is refused at `/provision` and at every door that writes a file: give it with `secret()` ([secrets](../concepts/secrets.md#at-the-doors-that-write)).
- A package called `default` is refused: rename its folder ([packages](../concepts/composition.md#across-packages-exports)).
- `/graph` names a connector of a package `acme:out`, and gives its `file` ([HTTP API](../reference/http-api.md)).
- A `VEJAS_HTTP_ADDR` that cannot be listened on, such as one with no port or a port the user may not take, stops the start.
- A number in the environment that is out of bounds stops the start: [bounds](../reference/env-vars.md#numbers-and-their-bounds). `VEJAS_CLUSTER` and `VEJAS_REQUIRE_APPROVAL` take `1`, `true`, `0` or `false`.
- A runtime that listens on `127.0.0.1` behind a proxy of the same machine: add the name the proxy serves to `VEJAS_HOSTS`, and have it pass `Host` on (nginx: `proxy_set_header Host $host;`), which an `api` flow that other sites' pages call needs: [names and pages](../reference/http-api.md#names-and-pages).
- `VEJAS_TOKEN` set to nothing refuses the start.
- Governed mode needs two different tokens, the agent has its own, and an approval names the change it read: [governed mode](governed-mode.md).
- A program that writes files on the disk and then changes something over the API or MCP sends `POST /reload` in between, or is answered 409: [what a write is held to](../reference/http-api.md#what-a-write-is-held-to).
- A unit runs the text it was loaded with until a reload: to correct a unit that does not start, correct its file on the disk, then send `POST /reload` ([HTTP API](../reference/http-api.md)).
- A replay or a purge of dead letters says which: [dead letters](dlq-replay.md#seeing-and-replaying).
- A rollback writes nothing when a deploy or an edit of the file changed the value since the promote: [promote and roll back](change-safely.md#promote-and-roll-back).
- `vejas-runtime` with an argument it does not know ends with status 2: [command line](../reference/command-line.md).
- A program that calls the HTTP API or the MCP tools sends only the fields a route reads: [HTTP API](../reference/http-api.md#what-a-write-is-held-to).

A program that reads the runtime's own answers, or that is built on the
connector crate, has more to read in the CHANGELOG.

## The first start

Stop every 0.8.0 instance before the first new one starts.

- **A detect takes up the state that 0.8.0 saved**: a sequence that was open
  can close. A rule that you edited, to pass `check` for example, starts again
  without what it held, counted in `streams_reset`.
- 0.8.0 kept nothing of a join. A file whose patterns all have a `.within()`,
  and whose joins all have a `.window()`, is read again from the stream. One
  that also has a window beside its join, a `timer()` or a pattern without a
  `.within()` goes on from what 0.8.0 saved, its joins empty: a pair whose first
  event came before the upgrade is not found, counted in `streams_reset`
  ([what is read again](../concepts/detects.md#when-a-snapshot-cannot-be-put-back)).
- The dead letters that 0.8.0 wrote for a rule with a join give pairs when they
  are replayed on the new release, some of them twice: discard them, or replay
  them on purpose.
- When the saved state cannot be put back, the unit reads it again from the
  stream
  ([when a snapshot cannot be put back](../concepts/detects.md#when-a-snapshot-cannot-be-put-back)).
- A sequence that was open and had taken an event out of the order of time can
  give one match more or one less.
- An absence that was open waits for its whole `within` again, once.
- An alert that 0.8.0 raised within the seconds before its stop can be stored
  a second time by the new version, since 0.8.0 gave its alerts no id. So can
  one that silence raised since the unit's last message (an absence, a window
  closed by time), however long ago.
- A deployment whose stream is not `VEJAS` does not take over the detect state
  of 0.8.0 ([several runtimes](../concepts/detects.md#several-runtimes)).
- A poll or a timer waits for its turn
  ([schedule](../concepts/connectors.md#the-schedule-of-a-poll-and-of-a-timer)).
- In a cluster, a version promoted with 0.8.0 stops running: promote it again
  ([versions](change-safely.md#in-a-cluster-a-promote-is-a-version)).
- A proposal that was waiting at the upgrade expires: propose it again
  ([governed mode](governed-mode.md)).

## The way back

1. Stop every new instance.
2. Put back the workspace as 0.8.0 read it.
3. Start 0.8.0.

There is nothing to remove from the bus first: 0.8.0 reads the detect state it
saved itself, and leaves what the new release added.

- Flows and sinks go on from where they are.
- A detect whose rule is the same as before the upgrade goes on from the state
  0.8.0 saved. It reads again what came since, and **raises those alerts a
  second time**.
- A detect that was added or edited since reads the stream from its first
  message, and raises again all that its rule finds there.
- A detect can only read again what the stream still holds: keep it
  (`VEJAS_STREAM_MAX_AGE_SECS`) longer than you may want to go back.

Make whatever receives the alerts ready for copies. Upgrading again takes up
the state where 0.8.0 left it.

## From 0.10.0 to the next release

A source whose file is renamed goes on where it stopped: its offsets, its
schedule, its lease and its MQTT session follow the file. So does a rule with
state, with what it holds. A NATS allow-list for such a rule has
[a few subjects more](../concepts/detects.md#several-runtimes): those of the
record of places, and two for the read of a snapshot.
A deploy that starts the new runtime while the former one still runs takes
[one setting on both](clustering.md).

1. **Upgrade first, rename after.** A file renamed in the same deploy as the
   upgrade counts as new.
2. **Going back to 0.10.0 after a rename**, a source starts under its file's
   name, as 0.10.0 starts a renamed file: `kafka-in` from its `START`, `mqtt-in`
   with a new session, which holds nothing of what came before. A rule with
   state finds no snapshot under its new name, and reads its state again from
   the stream, as far as the stream holds it, without raising those alerts
   again.
3. **Upgrading again after that**, delete the key `places` before the new
   release starts: `nats kv del <stream>_OFFSETS places -f`. Each source and rule
   then goes on from where 0.10.0 left it. With the key, a file renamed since goes on
   from where the new release had stopped, and reads again what 0.10.0 read; a
   rule raises a second time the alerts of what it reads again.

### The machine's certificate authorities

What the runtime calls over TLS trusts the authorities of the machine's store,
or of `SSL_CERT_FILE`, beside the public ones; a connector with a `CA` trusts
that one alone ([Certificates](../concepts/connectors.md#certificates)).

### A constant named `EVENT`

`EVENT` now says [the shape of what a flow takes](../concepts/flows.md#what-a-flow-takes).
A flow or a service in which `EVENT` is a constant of another use, such as
`EVENT = "push"`, does not load: give the constant another name.
`vejas-runtime check <folder>` names the file and the line.

### The answer of a service, and its charset

The answer of an `http-rpc` service whose `Content-Type` names a charset, such
as `text/xml; charset=ISO-8859-1`, is read by it. 0.10.0 reads every answer as
UTF-8, and puts `�` for the bytes that are not. JSON in UTF-8 is read as before,
whatever the type says. Where a system names one charset and sends another, the
flow can read the bytes again:
`decode(encode(o.body, "iso-8859-1"), "utf-8")`.

An answer whose bytes are not UTF-8, and whose type names no such charset, has
one more field, `base64`, with the bytes. A flow that emits or answers the whole
answer (`emit "vx.out", o`) sends it too, which can take a large message past
what the bus accepts: name the fields that the next one reads,
`{status: o.status, body: o.body}`.

### Tools that only read

A call over `/mcp` of a [flow's tool that only
reads](../concepts/agents-mcp.md#a-call-of-a-tool-that-reads) runs it and
answers the body of its `respond`. A client that reads the list `emits` from
such a tool reads the body instead. With `VEJAS_TRACES=off` those calls are
refused: keep the trace record on to make them.

### The rules' engine

The engine of the detect units moves to the code of Varpulis 0.13. No rule has to
change, and a unit goes on from the snapshot 0.10.0 wrote. A rule with an `and`
between steps now counts an event that comes late, as a sequence of plain steps
does ([Sources that lag](../concepts/detects.md#sources-that-lag-sources-that-catch-up)),
and a closure (`all`) ends at the time of the step after it, whichever of the two
is read first. On late events, such rules can raise alerts that 0.10.0 did not,
and leave out some that it did.

Going back to 0.10.0: rules without an `and` between steps go on from their
snapshot. For a rule that has one, remove its snapshot before 0.10.0 starts: it
then reads its state again from the stream
([When a snapshot cannot be put back](../concepts/detects.md#when-a-snapshot-cannot-be-put-back)).
Left there, the snapshot can be refused, which does the same, or be taken with
matches missing where events had come out of time order. With the runtime
stopped, list the snapshots and remove those of each such unit, where `VEJAS` is
your `VEJAS_STREAM`:

```sh
nats object ls VEJAS_DETECT_STATE
nats object rm VEJAS_DETECT_STATE detect:pair/2-babf60375d91f638 -f
```

A name is the unit's, `detect:<file>` (the `place` that `/topology` gives a
renamed rule), then `/` and the holding of its lease.

### A tool that acts waits for a person

With `VEJAS_APPROVAL_TOKEN` set, a call over `/mcp` of a [tool that
acts](../concepts/agents-mcp.md#a-call-of-a-tool-that-acts) no longer answers
`emits`: it answers an action that waits for an approval, and the approved
action makes the call and sends the messages. A client that wants to see what a
run would emit calls `vejas_run_flow`. In a cluster, upgrade every instance
before an agent asks: an instance of an earlier release expires an action that
it lists.

### The time of a dead letter's message

A dead letter made by 0.10.1 or before keeps its message's time to the second, so
[`received()`](dates-and-amounts.md) in its replay has no fraction.
