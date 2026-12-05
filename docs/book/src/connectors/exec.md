# Exec bridges

The exec drivers run a program in any language as a child of the runtime,
and talk to it over its standard input and output (ADR-0011). Each
driver's settings are in `GET /drivers` and the `vejas_drivers` MCP tool.

| Driver | What it does |
|---|---|
| `exec-source` | Runs `CMD` every `INTERVAL_SECS` and publishes each JSON line it prints. |
| `exec-stream-source` | Runs `CMD` as a long-running process and publishes each JSON line it prints, with back-pressure. With `OFFSET_KV`, it hands the child the last committed offset as `$OFFSET` at each start, and commits a record's offset once the record is on the bus. |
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

## A Kafka cluster that requires Kerberos

`kafka-in`, the runtime's own Kafka client (ADR-0044), logs in with PLAIN,
SCRAM, OAUTHBEARER or a client certificate. Kerberos (SASL GSSAPI) needs a
C library the runtime does not carry, so a cluster that requires it is read
with `kcat` through `exec-stream-source`. The example is in
[`docs/examples/kafka-kerberos`](https://github.com/cpoder/vejas/tree/master/docs/examples/kafka-kerberos):
the manifest `kafka_orders_p0.vjs.example` and the script `kcat-source.sh`.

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

CI runs the example's command through the driver against a real broker,
without Kerberos (`e2e/kafka.sh`, phase 9). A pinned partition and a topic
of one partition reach the bus with their commits. The command without
`-p` on a topic of three partitions is refused at each start and puts
nothing on the bus. The Kerberos login itself is not tested in CI: check
it against your cluster before production.
