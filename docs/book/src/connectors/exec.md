# Exec bridges

The exec drivers run a program in any language as a child of the runtime,
and talk to it over its standard input and output (ADR-0011). Each
driver's settings are in `GET /drivers` and the `vejas_drivers` MCP tool.

| Driver | What it does |
|---|---|
| `exec-source` | Runs `CMD` every `INTERVAL_SECS` and publishes each JSON line it prints, as it comes. |
| `exec-stream-source` | Runs `CMD` as a long-running process and publishes each JSON line it prints, with back-pressure. With `OFFSET_KV`, it hands the child the last committed offset as `$OFFSET` at each start ([offsets](#offsets)). |
| `exec-sink` | Runs `CMD` for each message of its subject, the body on its standard input. |
| `exec-rpc` | Keeps `CMD` running and serves its request and reply lines over NATS request/reply. |

`ENV = {"KEY": secret("…")}`, which each of the four drivers takes, puts values in the
child's environment and never on its command line. The child inherits
none of the runtime's own credentials: `NATS_URL`, which may hold a
password, `VEJAS_TOKEN`, `VEJAS_APPROVAL_TOKEN`, `VEJAS_AGENT_TOKEN`,
every `VEJAS_SECRET_*`, `VAULT_TOKEN`, `SLACK_WEBHOOK_URL`,
`OTEL_EXPORTER_OTLP_HEADERS`, `OTEL_EXPORTER_OTLP_TRACES_HEADERS`,
`VEJAS_AMQP_URL` and `VEJAS_MQ_PASSWORD`. A command that needs one is
given it on purpose: `ENV = {"NATS_URL": "nats://127.0.0.1:4222"}`, with
`secret("…")` for a value that holds a password.

An error that says a command of `exec-sink` or `exec-source` failed quotes
the end of what the command said on its standard error, masked as the record
masks a text, 1900 bytes at most. A dead letter keeps the first 4096 bytes
of its error. What an `exec-rpc` program writes on its standard error goes
to the runtime's log as it is.

`CMD` runs with `sh -c`, in a process group of its own. The group holds
the shell and every process the command starts: both sides of a pipeline,
and the program that dash, the `sh` of Debian and Ubuntu, runs as its
child instead of becoming it. A stop kills the whole group with SIGKILL:
a reload that stops the unit, a restart after an error, and the runtime's
own stop on SIGTERM or SIGINT. That last one also kills a command that an
`exec-source` or an `exec-sink` waits on. `exec` at the head of a
long-running command, as in `CMD = "exec kcat …"`, is still a good habit,
since it spares a shell that only waits, but the stop no longer needs it
to reach the program.

A command that leaves processes behind wants an init in a container
(`docker run --init`, or `init: true` in Compose): the runtime reaps those of a
group it stops, and no others.

What a stop does not reach:

- A `kill -9` of the runtime stops no command. They run on, as they did
  before process groups, until they end or write to a pipe the runtime no
  longer reads. A command of `exec-sink` that runs on has its whole message,
  and the message comes again at the next start. Stop the runtime with
  SIGTERM or SIGINT.
- A process that leaves the group, with `setsid` as a daemon does, is out
  of reach.
- A terminal's Ctrl-C reaches the runtime alone, since the group is not the
  terminal's. The runtime's stop then stops the commands.

At its start the log names a command by its first word and the count of the
others, since what a command is given may be a credential. The standard error
of an `exec-stream-source` or an `exec-rpc` command is the runtime's own: what
it writes there is on the log as it is, unmasked.

## The lines of a source

A record is a line of standard output that holds JSON, up to its newline.
`exec-source` and `exec-stream-source` publish it as soon as the command
prints it. A blank line is passed over.

A line that is not UTF-8, not JSON or too long is skipped. Each one is a
failure of the unit, with its first 200 bytes, masked as the record masks a
text, and the log names the first one, then the second, the fourth and so
on. A line is too long past 8 MiB, or past the largest message the server
takes if that is more.

A record that a command printed is on the bus, or is a dead letter, or
comes again. At a stop the command is killed, its whole group, and the lines
it had printed are still published, within the time of the stop
(`VEJAS_STOP_SECS` less a second, and half of it at least). The lines that
the bus did not take in that time are counted in the log and as a failure of the unit, and come again
only if the command prints them again. With a stored offset, or with
`CONFIRM`, they are not read: the command prints them again.

What is lost is what the bus did not take within the time of the stop, what a
crash (a kill of the runtime) finds in the pipe, and what the command had
taken, from a queue for instance, and not printed yet. The last line of an
output, when it has no newline, is a record only if the command ended by
itself: after a kill it may be the beginning of a longer one, and is skipped.

- While the bus does not take a record and may later (no answer, no leader,
  a full stream or account), the source tries it again after 1 s, 2 s, 4 s,
  up to 30 s apart, and the unit's `last_error` says so. Nothing after it is
  published meanwhile, and the command waits on its pipe. Every try of a record
  has the same id, its `envelope.id`, so the stream stores it once within its
  duplicate window; a record that has room only without the id goes without.
- A record that the bus takes at no later try, over its size limit or on a
  sealed stream, is a dead letter with the reason, and its offset when it has
  one. The letter keeps what fits of the record, to be read; it cannot be
  replayed. The source goes on. A command that is
  [told of its records](#a-source-that-is-told) is told that this one was not
  taken, and there is no letter.
- A stop while a record waits ends the run, and the stop of the runtime
  waits for it, `VEJAS_STOP_SECS` at most. A record that was between two tries
  is tried once more, at once. Once the source is told to stop, it waits for an
  answer of the bus half of the time of the stop at most, and not past the end
  of that time. With offsets, once one is stored, the record is not committed
  and the command prints it again. Otherwise the log names the record, then
  counts the lines behind it, and then the record is a dead letter, which a
  replay publishes; if the bus confirms neither, the log says that the record
  may be lost. A run of `exec-source` that was stopped is taken again at the
  next start: a replay of the letter then gives the record twice.

## The runs of `exec-source`

The runs are on a schedule that is kept on the bus, as
[a poll's](../concepts/connectors.md#the-schedule-of-a-poll-and-of-a-timer)
is. With no record of one, or with an edited manifest, the command runs at
once. A run that lasts longer than `INTERVAL_SECS` takes the place of the
turns it covers: the next one is on the beat. In a cluster one instance runs
the unit.

A command that has not ended after `TIMEOUT_SECS` (3600, 1 hour) is killed,
its whole group, and the run is a failure of the unit. The records it had
printed are published. The time the source waits for the bus is not counted.

Both sources stop the group of a command that closed its standard output and
has not ended 5 s later, and of one that ended while something it started
still holds its output, once no line came for 1 s: a command that leaves a
program behind to print the records has to `wait` for it, or `exec` it.

## The command of `exec-stream-source`

A command that ends, or fails, is started again after `RESTART_SECS` (2), and
resumes at the last committed offset with `OFFSET_KV`. What it writes on its
standard error goes to the runtime's log line by line, masked as the rest of
the log is, and so does the status it ended with. A command that ends with a
status other than 0 is a failure of the unit: its error is the end of what it
wrote there.

A command that ends with 77, its system refusing the credential, is started
again after 10 minutes, not after `RESTART_SECS`, and the unit's error says
so. A reload, an edit of the manifest and a change of a secret it reads start
it at once.

## A source that is told

A program that answers for its records to somebody else, a server that
acknowledges to its client or a consumer of a queue, needs to know what the
bus has. With `CONFIRM = true`, the command's standard input is a pipe, and for
each line the command prints, blank ones left out, in their order, the source
writes one line there:

- `{"ok":true}` once the record is on the bus;
- `{"ok":false,"error":"…"}` for a record that the bus takes at no later try,
  one larger than its largest message for instance, and for a line that is
  skipped (not UTF-8, not JSON, too long), the error masked as the log's is.
  Vejas keeps nothing of either, with no dead letter: the program has it still,
  and says so to its client.

While the bus does not take a record there is no answer: the program waits,
and whoever it serves with it. With `OFFSET_KV` too, the answer comes once the
record is stored, and the offset is committed as without `CONFIRM`.

When the source stops, and when the runtime is gone whatever the way, a
`kill -9` too, the pipe closes. **What has no answer by then was not taken**:
the program says so to its client, or keeps it, and ends. A record can be on
the bus with its answer not written: what is sent again may be there twice.

- At a stop, the command has `VEJAS_STOP_SECS` less 1 s, and half of it at
  least, to end by itself; then it is killed, its whole group.
- After a `kill -9` of the runtime, a write on the standard output or error
  raises `SIGPIPE`. A program that has work left then ignores that signal.
- Read the answers as they come, not after the last record. A command that
  does not read them fills its pipe, the source waits for it and reads no more
  of its records, and the log says so once.

```python
import json, sys

for record in records():
    print(json.dumps(record), flush=True)
    answer = sys.stdin.readline()
    if not answer:
        break                      # not taken: say so, and end
    acknowledge(record, json.loads(answer)["ok"])
```

## Offsets

With `OFFSET_KV`, a record's offset is committed once the record is stored or
is a dead letter. A line that is skipped is passed with the offset of the
next record. The offset is the field `OFFSET_FIELD` (`offset`) of the record:

- a whole number is committed as the number after it, which the command is
  given as `$OFFSET` to start at;
- a text, a cursor for one, is committed as it is. The command is given the
  offset of the last record itself, and must start after it. A text of more
  than 4096 bytes is not taken for an offset.

Each record has an offset of its own, after the one before it. Two records
with one offset are one place: a stop between them would lose the second, and
the log says so, once a start, when a record has the offset of the record
before it. For rows with a date, print the date and the row's key together
and list what comes after both, or start at the date (`>=`) and take the
repeats. With `OFFSET_START = "1970-01-01T00:00:00 0"` and
`CMD = "psql -At -v offset=\"$OFFSET\" -f orders.sql"`, this `orders.sql`
prints a record a line (`psql` reads `:'offset'` in a file, not in `-c`):

```sql
SELECT row_to_json(r) FROM (
  SELECT to_char(paid_at, 'YYYY-MM-DD"T"HH24:MI:SS.US') || ' ' || id AS "offset", amount FROM orders
  WHERE (paid_at, id) > (split_part(:'offset', ' ', 1)::timestamp, split_part(:'offset', ' ', 2)::bigint)
  ORDER BY paid_at, id
) r;
```

A record with no such field, or with another kind of value in it, moves no
offset. The first one since the unit started is said on the log and as the
unit's `last_error`. Before the first commit the command is given `OFFSET_START`
(`end`). An offset that cannot be read is an error of the unit, which is
started again: it never starts at `OFFSET_START` for that. An offset that was
removed is one that was never committed: the command is given
`OFFSET_START`. An offset that the bus does not store is said on the log and
as `last_error` while the source goes on.

## The program of `exec-rpc`

The program reads one request on a line of its standard input and writes
one answer, a line of JSON, on its standard output. It is given one request
at a time. Only answers go on its standard output: what it logs goes on
standard error. What it writes there before a request is dropped, the first
line of each start named on the log and the others counted, the count said
when the program is stopped; a line it writes there while a request waits is
taken for its answer, as is the first of two lines for one request. One that
writes there without end is not given the request, and its caller is answered
an error.

```python
import json, sys

print(json.dumps({"ready": True}), flush=True)   # optional
for line in sys.stdin:
    if not line.endswith("\n"):
        break                      # a cut line is no request
    request = json.loads(line)
    print(json.dumps({"ok": True, "got": request}), flush=True)
```

- **The ready line** is optional. The program's first line, when it is not
  JSON or says `"ready": true`, is the ready line whenever it comes, and is
  never taken for an answer. It is
  awaited `READY_MS` (5000), after which requests are served all the same.
  A program that takes longer to start spends the rest of its start within a
  request's `TIMEOUT_MS`. If it had said nothing at all when that request is
  late, its next start is given twice the time, up to a minute: a program
  that takes up to a minute and a half to start is served with no setting.
  Instances of a cluster serve their share once their program is ready.
- **A request** is JSON. It is written on one line: line breaks between its
  values become spaces. One that is not JSON, an empty one among them, is
  answered `{"error": "the request is not JSON: …"}` and the program does not
  see it.
- **A last line with no line break** is no request: the runtime died while it
  wrote it. The program ends there.
- **A request whose caller gave up** is not run. A request says in its
  `Vejas-Expires` header until when its caller waits, in milliseconds since
  1970; the requests of the runtime's own tools carry it. One whose time has
  passed by more than a second, the clocks of two machines being what they
  are, is answered `{"error": "the request came 12 s after its caller stopped
  waiting: it is not run"}` and is not given to the program. One without the
  header, of a client of your own or one that asked for no answer, is given to
  the program in its turn. A caller of the runtime whose time passed reads
  `no answer within 30 s: it may still be done; look before asking again`.
- **The answer** is waited for `TIMEOUT_MS` (30000). Without one, the caller
  is answered `{"error": "no answer within 30 s"}`, and the program is
  stopped and started again, so that what it says later answers nobody. The
  same when it ends before it answered, or in the middle of its answer: a last
  line with no line break is an answer only when it is JSON to its end. A
  program that ends while no request is waiting is an error of the unit, which
  is started again.
- An answer larger than the largest message the server takes (1 MB by
  default) is not sent: the caller is answered
  `{"error": "the answer is N bytes, more than the bus takes (M)"}`.

A program that ends with 77, its system refusing the credential, is started
again after 10 minutes, and the unit's error says so. A reload, an edit of the
manifest and a change of a secret it reads start it at once.

A request that waits its turn when the connector stops, or cannot start its
program again, is answered an error too: a caller is always told.

Each of the errors above is also a failure of the unit, in the events. The test
of the connector (`vejas_test_connector`) starts the program, sends
`{"op":"ping"}` and expects `"ok": true`, within the same bounds.

## When the command of a sink fails

A command that exits with a status other than 0 did not take its message.
Some statuses, after `sysexits.h`, say why:

| status | what it says | what the sink does |
|---|---|---|
| 0 | the message is taken | acks it |
| 65, `EX_DATAERR` | this message cannot pass, however often it is tried | a dead letter at once |
| 75, `EX_TEMPFAIL` | the system takes nothing now | holds, and does not ask the message behind it |
| 77, `EX_NOPERM` | the system refuses the credential | holds, and runs the command again after 10 minutes: many systems lock an account after a few refused logons |
| any other, a signal | not known | tries again, then the next message tells |

A release or a probe that a person asks for does not wait the 10 minutes.
With `WHEN_DOWN = "dead-letter"`, a message answered 75 or 77 comes back
later, after 10 minutes at least for 77.

**A part.** A command that took a part of its message, and can never take the
rest, exits 65 and writes on its standard output one JSON object with the one
key `rest`: `{"rest": <JSON>}`. The dead letter then holds the value of `rest`
as its payload, as the command wrote it, in place of the message, and a replay
sends that alone. Anything else on the standard output of a command that exits
65 is ignored, and so is a `rest` in more than 8 MiB of output: the letter
holds the message.

For any other status the message may be a bad one, or the system the command
speaks to may be down, and the next message tells
([a sink holds](../concepts/connectors.md#while-its-system-is-down-a-sink-holds)).
`exec-sink` runs the command again for the same message, `ATTEMPTS` times (3),
`DELAY_MS` apart (1 s), then once for the message behind it. When that one
passes, the first is a dead letter with what the command wrote on its
standard error. When it fails too, the sink holds, and probes until a
command exits 0. A command that does not start holds the sink.

The sink waits for its command, and keeps its messages meanwhile, for
`TIMEOUT_MS` at most (300000, 5 minutes). Past that, the whole group is
killed and the message is answered an error, `no end within 300 s: the
command is stopped`, which is taken as an exit status other than 0 is. A
command that takes longer needs a higher value.

The standard input of the command is a file that holds the body, written
whole before the command starts and read from its beginning: the command has
all of it from its start, whatever happens to the runtime. The file has no
name. On Linux it is in memory (`memfd_create`), elsewhere it is a file of
the temporary folder that is removed as soon as it is open. A body that
cannot be put in it holds the sink, as a command that does not start does.
The command may write what it reads, as `tee` does. A
command that has exited and left a child holding its output or its errors
keeps the sink until then too: the child is killed, and the command's own
status says whether it took the message.

The command is given `VEJAS_MESSAGE`, the stream and the sequence of its
message, as in `VEJAS:1042`: the same at each delivery of one message, another
for a replay. A system that takes an id of its caller can be given it, to tell
a message that is sent again. `ENV` cannot set it.

`HEALTH_URL` asks the system itself before each probe. `WHEN_DOWN =
"dead-letter"` lets the other messages pass one that fails, which comes back
later and is a dead letter at its fifth delivery.

## A Kafka cluster that requires Kerberos

`kafka-in` and `kafka-out`, the runtime's own Kafka client (ADR-0044), log
in with PLAIN, SCRAM, OAUTHBEARER or a client certificate. Kerberos (SASL
GSSAPI) needs a C library the runtime does not carry, so a cluster that
requires it is read with `kcat` through `exec-stream-source`, and written
with `kcat` through `exec-sink`. The examples are in
[`docs/examples/kafka-kerberos`](https://github.com/cpoder/vejas/tree/master/docs/examples/kafka-kerberos):
the manifests `kafka_orders_p0.vjs.example` and `kafka_orders_out.vjs.example`,
and the scripts `kcat-source.sh` and `kcat-sink.sh`.

The driver keeps one offset for a command, so a manifest reads one
partition, which kcat's `-p` names. A topic of six partitions takes six
manifests, each with its own `-p` and its own `OFFSET_KV`, and a partition
added later takes one more. A command that pins no partition would read
them all from that one offset, which would skip or repeat records in
silence. `kcat-source.sh` starts kcat, and refuses such a command: without
`-p`, it counts the topic's partitions with `kcat -L` and the command's own
`-b`, `-X` and `-F` settings, and starts kcat only on a topic of one
partition. It refuses `-p -1` too, which kcat reads as every partition.
It says why in the runtime's log, at each start:

```text
kcat-source.sh: refused: topic orders has 3 partitions and the command pins none with -p. The exec driver keeps one offset for the command (OFFSET_KV), and one offset for several partitions would skip or repeat records in silence. Write one manifest per partition, each with its -p and its own OFFSET_KV.
```

The host needs kcat with GSSAPI (on Debian and Ubuntu, the `kcat` package,
`libsasl2-modules-gssapi-mit`, and `krb5-user` for `kinit`), a keytab for
the service's principal, and `kcat-source.sh`. librdkafka gets the ticket
with `kinit` and the keytab, and renews it. The bus gets kcat's JSON
envelope: the record's value is its `payload` field, a string, beside its
`topic`, `partition`, `offset`, `key` and `ts`.

`exec-sink` runs the command once for each message, the body on its
standard input, and acks the message when the command exits 0. `kcat -P`
writes one record for each line of its input, and on an empty input it
writes nothing and exits 0: a body with a line break would be several
records, and an empty body would be acked with no record. `kcat-sink.sh`
starts kcat, and refuses both, with the reason in the runtime's log. A
refused message is tried again, then becomes a dead letter with the reason
once the message after it passes (see below):

```text
kcat-sink.sh: refused: the body holds a line break, and kcat -P writes one record for each line, so the message would be several records.
```

The sink's command passes the key a flow set on its emit as `-k`, and each
header as `-H name=value`, quoted by `jq`: they are on kcat's command
line, which `ps` shows on the host. kcat has no option for a record's
time, so a flow that sets one on the subject does not start.
`-X partitioner=murmur2_random` puts a key on the partition the Java client
and `kafka-out` give it. Without it, in a check by hand, librdkafka's
default partitioner put 12 keys out of 13 on another partition of a topic
of 7.

For SCRAM, use `kafka-out`. Ubuntu's kcat 1.7.1, with librdkafka 2.3.0,
failed a SCRAM-SHA-256 login over SASL_PLAINTEXT to Apache Kafka 4.4.0 that
`kafka-in` and `kafka-out` passed with the same user and password. The
broker answered that the credentials were invalid.

CI runs the examples' commands through their drivers against a real
broker, without Kerberos (`e2e/kafka.sh`, phases 9 and 11). A pinned
partition and a topic of one partition reach the bus with their commits.
The command without `-p` on a topic of three partitions is refused at each
start and puts nothing on the bus. The sink's command puts 40 keys each on
the partition the Java producer and `kafka-out` gave it, with its header,
and its guard refuses an empty body and a body of two lines, with no
record written. The Kerberos login itself is not tested in CI: check it
against your cluster before production.
