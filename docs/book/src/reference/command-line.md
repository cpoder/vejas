# The command line

`vejas-runtime` with no argument starts the runtime, set by its
[environment](env-vars.md). With arguments it runs the one command they name,
and ends. No command starts a runtime.

| Command | What it does |
|---|---|
| `check [<dir>]` | [Checks a whole workspace](#checking-a-workspace), `VEJAS_ROOT` or else the current folder when none is given. |
| `vjs-check <file>...` | Checks each VejasScript file: its text, the arguments of the systems it invokes, and what its emits set that a sink of its project would not send. Says `ok`, or the error. |
| `vpl-check <file>...` | Checks each detect as its unit loads it: `ok`, or the refusal. The engine's warnings come before the `ok`, on stderr. |
| `vjs-run <file> <input.json> [<instant>]` | Runs a flow once on an input and prints its emits, which are not sent, then what it answers, if it does: `respond 201 {"id":7}`, followed by `{"type":…}` where the flow gives a type. `received()` gives the instant, or the moment when none is given, which a line on the standard error then says. The systems it invokes are called for real, with their credentials. |
| `vjs-test [<dir>]` | Runs the golden cases of a folder, `tests/vjs` when none is given. |
| `model [--charset <name>] <file>` | Prints the model of a sample, an XML or a CSV, for `read_xml` or `read_csv`, and on stderr what to look at in it. The sample stays on the machine. The encoding is the one named, or else the one an XML says, or else UTF-8. |
| `cluster <command>...` | Prepares and looks at [a cluster of three machines](#a-cluster-of-three-machines). |
| `secret-pattern` | Prints the pattern of the names whose values are masked. |
| `--version`, `-V`, `version` | Prints the version. |
| `--help`, `-h`, `help` | Prints the usage, with a line for each command. |

It ends with one of these statuses:

| Status | When |
|---|---|
| 0 | The command did what it says. |
| 1 | A file is refused or cannot be read, a run or a case failed, the folder holds no case, or `cluster init` wrote nothing. A line on stderr says why. `cluster status` ends with 1 too when the cluster is not all well. |
| 2 | The command line was not understood: an unknown command or option, a value that an option does not take, an argument missing, empty or one too many. A line on stderr says which, and the usage follows it. |

Given several files, `vjs-check` and `vpl-check` put the file's name before
each line they print. A file whose name begins with `-` is written `./-name`.

A project that lies in a folder named `packages` sets `VEJAS_ROOT` to its own
folder for `vjs-check`, `vjs-run` and `vjs-test`.

## Checking a workspace

`vejas-runtime check [<dir>]` reads every file of a workspace as the runtime
would load it, with no bus and no secret: the flows, services, connector
manifests, `package.vjs` files, detects and JSON files, those of a disabled
package too. It also refuses what shows only when they are read together: an
`invoke` of a service that is not there or that its package does not export,
two units on one durable consumer, a route written twice.

```
$ vejas-runtime check my-root
connectors/poll.vjs: INTERVAL_SECS is a whole number, 1 to 31536000, not 0
flows/orders.vjs:4: unexpected RParen in expression
12 files read, 2 refused
```

Each `environments/*.json` is an
[environment](../guides/two-machines.md), and the files are read under each of
them in turn, without `VEJAS_ENVIRONMENT` or a `VEJAS_CONFIG_*` of the shell.
A problem that some of them give alone names them: `flows/orders.vjs:2: in
environments/test.json: config("erp/page") has no value`. A value that nothing
reads is a warning. `vjs-check` reads one script the same way. `vjs-run` and
`vjs-test` take the values as a runtime of the shell would.

After the problems, each [tool](../concepts/agents-mcp.md#tools-that-only-read)
has a line: `tool flow_order: reads`, or `tool flow_close: acts:` and why.

Each problem is a line, `<file>:<line>: <reason>`, with no line number when
the reason has none. The last line counts the files read and those refused.
Warnings go to stderr. It ends with 0 when nothing is refused, 1 when a file
is, and 2 when a folder cannot be read. With `VEJAS_API_CLIENTS_FILE` set, a
wrong [file of clients](../guides/expose-an-api.md#who-may-call) is one refused
more.

A secret is not read, so what needs one is not judged: the names of the
settings are checked, and the values that are written out, with what a connector
refuses from them alone, as `READY` beside `SETTLE_SECS`. A rule that reads a
value that is computed, or a secret, is left to the start of its unit, and so is
what needs a file or a system. Give the command
the `VEJAS_SUBJECT_ROOT` of the deployment when it is not `vx`.

**Before an upgrade**, run it with the new image on the workspace:

```bash
docker run --rm --network none -v "$PWD/my-root:/w:ro" \
    ghcr.io/cpoder/vejas-runtime:<new version> vejas-runtime check /w
```

## Golden cases

A case is a `.json` file:

```json
{
  "flow": "flows/orders.vjs",
  "input": {"id": 7, "total": 120},
  "expect_emits": [{"subject": "vx.orders.large", "payload": {"id": 7}}]
}
```

- `input_file` names a JSON file, in place of `input`.
- `envelope` is what a flow that reads `envelope` is given.
- `received` is the instant that `received()` gives, as
  `"2027-01-01T00:39:12.123Z"`. A case whose flow reads it has to say it.
- An emit that sets options lists them under `options`.
- `expect_respond` is what the flow answers: `{"status": 201, "body": {"id": 7}}`,
  with `type`, as it is sent, where the flow gives one, and `"base64": true`
  where the body is the base64 of bytes. It is compared whole, and `null` says
  that the flow answers nothing. A case without it does not look at the answer.
  A case that has it and no `expect_emits` expects no emit.
- `expect_error`, in place of `expect_emits`, is a part of the error the run
  ends with.

The paths are read from the current folder: run the command from the root of
the project. A case that is no JSON, names no `flow`, or has an `input_file`
that cannot be read fails under its own name, and the others run.

## A cluster of three machines

Three machines whose buses hold the same streams go on when one of them is
lost. Each has a folder, which starts it: its containers, its settings, the
configuration of its NATS server, and what that server keeps.

| After `vejas-runtime cluster` | What it does |
|---|---|
| `init <address>` | Writes the folder of the first machine. The address is the one that the others reach it at, on a private network. |
| `--name <name>` | The name of the cluster, `vejas` by default. |
| `--dir <dir>` | The folder, the current one by default. |
| `--bus-port <port>` | The port of the bus, 4222 by default. Each port is the same on the three machines. |
| `--route-port <port>` | The port that the bus's servers speak to each other on, 6222 by default. |
| `--http-port <port>` | The port of the runtime, 8686 by default. |
| `--store <size>` | What each server of the bus keeps at most, `500MB`, `40GB` or `2TB`, in powers of ten: a whole number, 2 GB at least. Half of what is free on the disk of the folder by default, in whole GB. The other machines are given the same. |
| `--clear-on-a-public-network` | Takes an address that is not of a private network. The machines speak to each other in clear, their passwords too. |
| `invite` | Invites a new machine: prints the line to run on it, gives it the files, and ends once it is in the cluster and its runtime is ready, or has only to wait for another machine. |
| `--in-place-of <name>` | The new machine takes the place of this one, which is lost and is then forgotten. |
| `--with-its-name` | The new machine takes its name too, and begins empty: for when fewer than a majority of the machines are left, which can forget nobody. |
| `--with-its-only-copies` | With `--with-its-name`: does so even when no other machine has what that one held, which is then lost. |
| `--for <time>` | How long the invitation serves, `15m` by default, from `1m` to `24h`. |
| `--dir <dir>` | The folder of the machine that invites, the current one by default. |
| `join <invitation>` | Writes the folder of a new machine, on that machine. |
| `--address <address>` | The address that the others reach it at. By default, the one that it reaches the inviting machine from. |
| `--dir <dir>` | The folder, the current one by default. |
| `status` | Says how the cluster is, from the folder of one of its machines. |
| `--dir <dir>` | The folder, the current one by default. |
| `forget <name>` | Has the servers forget a machine that will not come back: they make its copies again on the others. |
| `--with-its-only-copies` | Forgets it even when a stream or a consumer has its only copy there, which then begins again with nothing, or waits for it, which then goes on from the copies that are left. |
| `--dir <dir>` | The folder of another machine, the current one by default. |

`cluster init` changes nothing that is there: it refuses a folder that has one
of its files, and keeps a `workspace/` as it is. It looks first whether the
address is one of this machine and whether the three ports are free.

```
compose.yml          the two containers                         the same on every machine
vejas.env            the settings of the runtime: add yours     the same on every machine
cluster.json         the cluster's name, ports and passwords    the same on every machine
workspace/           flows, connectors, services, packages      the same on every machine
.env                 the images, and whose files these are
machine/nats.conf    the configuration of its server
machine/machine.env  its address and its name, for its runtime
machine/data/        what its server keeps
```

`cluster.json` keeps what each server keeps at most (`store`, in bytes).
`machine/nats.conf` has it as `max_file_store`, and `vejas.env` gives the
stream a limit below it (`VEJAS_STREAM_MAX_BYTES`): the store less a quarter,
or less 1 GB when a quarter is smaller.

`cluster.json`, `vejas.env` and what is in `machine/` hold passwords: they are
made for their owner alone to read.

`cluster invite` is run on a machine of the cluster, once all of them are up. It
prints the line to run on the new machine, says what happens, and ends with what
`status` says. Start each machine before you invite the next, since a new one
dials every other:

```
10.0.0.2 asks to join: it is m2
sent: 214 files, 1.2 MiB
m2: its server is in the cluster
m2: its runtime runs, and waits for another machine
```

- **An invitation is a secret**: whoever has it gets the passwords of the
  cluster. `invite` keeps it in no file. It serves one run of `join`, which must
  begin before its time is over; `Ctrl+C` withdraws it. The line with it stays in
  the shell's history and, while `join` runs, in the list of processes: it is
  worth nothing to one who comes second, and everything to one who has recorded
  the exchange, who can read with it what was sent.
- **What is sent** is `compose.yml`, `cluster.json`, `vejas.env`, `.env` and all of
  `workspace/`, hidden files too: 64 MiB at most, and no symbolic link. It goes
  over the bus of the cluster, sealed with a key that is in the invitation alone.
- `cluster join` **writes nothing before it has everything**, its three ports are
  free, and it reaches each of the other machines. It refuses a folder that has a
  `workspace/` or one of the files. It says so when the clocks of the two machines
  are more than 2 seconds apart. When its disk has less free than a server keeps
  at most, it says so and goes on.
- **When `join` is stopped, or fails once it has its name**, make another
  invitation: the first one answers no other run. A machine that is refused for
  its address can ask again with `--address`, and the same invitation.
- `join` that is killed as it moves the files into place is run again in the same
  folder: it ends the move. Killed before that, it leaves `.cluster.new`, which
  holds the passwords and is its owner's alone to read: the next `join` in that
  folder removes it. Remove it by hand if the machine goes elsewhere.

**A machine that is lost** is replaced by one with a name of its own: after `m1`,
`m2` and `m3`, `cluster invite --in-place-of m2` invites `m4`. The other machines
must be up, and their copies current. Once `m4` is there, `m2` is forgotten: the
servers stop counting it and make its copies on `m4`. A stream or a consumer whose
only copy was on `m2` is named before: it begins again with nothing.

`cluster forget <name>` does the forgetting alone: for an `invite` that was stopped
before its end, or for one machine too many. It is run on another machine, once the
one to forget is down (`docker compose down` there). As many machines must be up as
a stream has copies, three at least, and their copies current. When another machine
is gone too, that number is not asked, since no new machine can come before one of
the two is forgotten. When the machine that was forgotten has the highest number,
the next new machine is given its name.

**A server past what it may keep** takes nothing more, not even a purge. `status`
names the machine, what its bus holds and what it may, counts the machine as a
lost one, and ends with 1. What to do, on that machine: raise `max_file_store` in
`machine/nats.conf`, then `docker compose kill -s HUP nats`. With two of three in
that state, nothing is taken and nothing goes out: the same, on each. From 80 %
on, a line gives the figures, and `status` ends as it would without it.

**While a machine is gone**, `status` says whether another one can stop, or whether
some streams would then wait: their three copies are not made again on the others
before the lost machine is forgotten.

**When two machines of five are lost** at once, a stream that had two of its three
copies on them takes nothing: one copy is left, and no copy leads it. `status` names
those streams. If one of the two machines can be started again, start it: the
streams go on with all their messages. If both are lost for good, forget them one
after the other, say `m2` and `m3`:

```
vejas-runtime cluster forget m2 --with-its-only-copies
vejas-runtime cluster status
vejas-runtime cluster forget m3
```

Without its option the first command is refused, and says what it costs: each
stream goes on from the copy that is left, and the servers make the others again.
What that copy did not have yet is lost, even if its sender was told that it was
stored, and nobody can tell from the machines that are left what that was. The
second needs no option once `status` no longer names a stream that waits for `m3`.
Then invite two new machines.

Streams of five copies go on: the three that are left are a majority. Forget one of
the two machines, then invite two new ones, one after the other, each of them
`--in-place-of` the other lost machine: it is forgotten once five machines are up.

**When two machines of three are lost** at once, everything waits: no message is
taken, and the servers can forget nobody, since that takes a majority of the
machines. `status`, on the machine that is left, says so. If the disk of one of
the two can be read, start that machine: everything goes on with all its
messages.

If both are lost for good, they come again, empty, each with the name that it
had, one after the other. Say `m2` and `m3` are lost. On `m1`:

```
vejas-runtime cluster invite --in-place-of m2 --with-its-name
```

Run the line that it prints on a new machine, and `docker compose up -d` there.
Once the command has ended, do the same for `m3`:

```
vejas-runtime cluster invite --in-place-of m3 --with-its-name
```

Nothing goes on before `m3` has come too. The streams then go on from what `m1`
had, and have their copies again.

Until then `m1` alone has what is left. If it stops meanwhile, start it again:
nothing is lost. If its disk is lost too, `status` on another machine says what
only `m1` held, and `invite` refuses to give its name again before you add
`--with-its-only-copies`. What `m1` held is then lost, and the cluster goes on
without it.

- What `m1` did not have yet when the others stopped is lost, even if its sender
  was told that it was stored, and nobody can tell from `m1` what that was.
- The former `m2` and `m3` must never start again: two machines would have one
  name. If they still run somewhere out of reach, they go on without this one.

With five machines of which three are lost, the three come again in the same way.

**Never lower the number of copies of a stream that no copy leads**
(`num_replicas`): the servers delete the copy that is left, with its messages.

**A former machine that is started again** comes back as one more machine, and the
servers remove what it kept. Its containers start with the machine.

- To take it away, run `docker compose down` on it, then `cluster forget` on
  another one.
- Some streams and consumers may count it among their copies, though it has none:
  they then wait when one of the others stops. `status` names them, and `cluster
  forget` has them count their own copies alone. If the machine is to stay, start
  it again once it is forgotten.
- Its `workspace/` is what it was when it stopped, so its runtime would run former
  flows beside the others: bring it up to date first, or do not start it. The same
  holds for any machine that was away while flows changed.

`status` says when two machines have one name, which a folder that is copied or an
invitation that is given twice can do, and `invite` waits until one of them is
stopped.

`cluster status` asks the servers, then `/readyz` of each runtime. It begins
with a sentence on what the state means, then has a line for each machine, the
streams, and what there is to do:

```
2 machines of 3 are up. If another one stops, everything waits.
  m1  10.0.0.1  up      ready   (this machine)
  m2            gone    last heard 14 s ago
  m3  10.0.0.3  up      ready
4 streams with three copies: those on m1 and m3 are current.
On m2: `docker compose up -d`, then `docker compose logs nats`.
```

It ends with 0 when every machine is up and ready and every copy is current,
and with 1 otherwise. A machine that does not answer delays it a few seconds at
most. A runtime that answers over TLS is not asked.
