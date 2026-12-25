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

`ENV = {"KEY": secret("…")}`, where a driver takes it, puts values in the
child's environment and never on its command line. The child inherits
none of the runtime's own credentials.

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

What a stop does not reach:

- A `kill -9` of the runtime stops no command. They run on, as they did
  before process groups, until they end or write to a pipe the runtime no
  longer reads. Stop the runtime with SIGTERM or SIGINT.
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
comes again.

- While the bus does not take a record and may later (no answer, no leader,
  a full stream or account), the source tries it again after 1 s, 2 s, 4 s,
  up to 30 s apart, and the unit's `last_error` says so. Nothing after it is
  published meanwhile, and the command waits on its pipe.
- A record that the bus takes at no later try, over its size limit or on a
  sealed stream, is a dead letter with the reason, and its offset when it has
  one. The letter keeps what fits of the record, to be read; it cannot be
  replayed. The source goes on.
- A stop while a record waits ends the run. With offsets, the record is not
  committed and the command prints it again. Without, it is a dead letter,
  which a replay publishes; if the bus takes no letter either, the log names
  the record.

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
has not ended 5 s later.

## Offsets

With `OFFSET_KV`, a record's offset is committed once the record is stored or
is a dead letter. A line that is skipped is passed with the offset of the
next record. The offset is the field `OFFSET_FIELD` (`offset`) of the record:

- a whole number is committed as the number after it, which the command is
  given as `$OFFSET` to start at;
- a text, a cursor or a date for one, is committed as it is. The command is
  given the offset of the last record itself, and must start after it. A text
  of more than 4096 bytes is not taken for an offset.

A record with no such field, or with another kind of value in it, moves no
offset. The first one of a run is said on the log and as the unit's
`last_error`. Before the first commit the command is given `OFFSET_START`
(`end`). An offset that cannot be read is an error of the unit, which is
started again: it never starts at `OFFSET_START` for that.

## When the command of a sink fails

A command that exits with a status other than 0 did not take its message, and
its status does not say why: the message may be a bad one, or the system the
command speaks to may be down. The next message tells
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
command that takes longer needs a higher value. The command reads its body
while its output is read, so it may write what it reads, as `tee` does. A
command that has exited and left a child holding its output or its errors
keeps the sink until then too: the child is killed, and the command's own
status says whether it took the message.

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
