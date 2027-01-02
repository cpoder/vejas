# Random lives of a cluster

A life is one minute or two of a cluster of three NATS servers and two or three
runtimes, with traffic, while its bus is in trouble. Then the streams are read
and each message is accounted for, by its id. `.github/workflows/lives.yml`
plays them each night.

Each life has user, network, mount and pid namespaces of its own (Linux, no
root): three machines on a bridge, each with a server and a copy of the project
(webhooks, publishers, a flow that calls a system, a sink, an HTTP route, a
flow that always fails, a rule with state and one without). It needs Python 3
(standard library), `ip`, `unshare` and `nats-server`. On Ubuntu 24.04:
`sudo sysctl -w kernel.apparmor_restrict_unprivileged_userns=0`.

```bash
scripts/nats-server.sh ~/bin                    # the server that CI uses
e2e/lives/lives.py core/target/release/vejas-runtime 1 20 jobs=2
```

`lives.py <runtime> <first seed> <how many>`, then any of: `jobs=2` (at once),
`out=<folder>` (or `LIVES_OUT`; `lives-results` by default), `minutes=45` (no
new life after that), `keep=1` (keep green folders), `limit=420` (seconds a life
may take). `NATSD` names the server when it is not in the `PATH`. The exit
status is 1 when a life is red, 2 when no life has a verdict.

## What is drawn

The seed alone gives the settings (instances, ack wait, lease time, one server
URL or all three, traces, the stream of the rules' alerts, a slow system) and
one to four troubles:

| trouble | what happens |
|---|---|
| `fill=<stream>/<way>` | `VEJAS`, `OPS` or the dead-letter queue is filled to its last bytes; a purge, an age limit of 20 s or a higher limit makes room |
| `store=<server\|all>` | a server has no disk left for the streams, until it gets more |
| `kill`, `freeze`, `cut` | a server is killed, stopped (`SIGSTOP`) or cut from the network; two at most in a life |
| `term`, `kill9`, `stall` | a runtime is stopped, killed and started again, or frozen |
| `reload`, `edit`, `remove`, `rename` | a unit's file changes on every instance, which reloads |
| `probe`, `release` | a person acts on a held unit |

A trouble is written `kind=what@at+duration`, in seconds.
`lives.py draws <first> <how many>` prints the draws without playing. `need=fill`
draws again until the text is there, `more=1` gives three or four troubles,
`set="ack=30 inst=2"` changes a setting and `draws="kill=1@3+12"` replaces the
troubles.

## What is judged

A life is red when one of these lines is given. The page is the one of
`docs/book/src/` that makes the promise.

| line | rule | page |
|---|---|---|
| `NOWHERE` | each stored input has all its outputs or a letter; with an age limit, what the log says the stream let go of is allowed | `concepts/bus.md` (delivery), `guides/dlq-replay.md` (when the stream lets go first) |
| `TAKEN, NOT STORED` | what a sender was told is taken is in a stream | `reference/http-api.md` (`/ingest`) |
| `TWICE` | no output is stored more often than its input. Only noted: a copy stored once the duplicate window has passed, which an age limit of 20 s makes that short | `concepts/detects.md` (each alert once), `guides/dlq-replay.md` |
| `LETTER` | only the failing flow leaves letters. Allowed: alerts that wait when their rule stops, a message a person released, what the age limit took | `guides/dlq-replay.md` |
| `DONE AND A LETTER` | a message is not both done and in a letter | `concepts/bus.md` |
| `CALLED TWICE AT ONCE` | no call for a message begins while another is under way: what is in hand is kept in progress | `concepts/bus.md` |
| `THE LAST WEBHOOK`, `AT THE END NOT DONE` | once the troubles are over, new inputs are taken and done | `concepts/bus.md` |
| `READYZ` | every instance is ready again | `guides/clustering.md` (behind a load balancer) |
| `HEALTH` | every unit is `ok` or `standby`; `failing` is only noted, since it lasts until the next event | `guides/observability.md` (health) |
| `NO HOLDER`, `TWO HOLDERS` | a unit that runs in one place runs in exactly one | `guides/clustering.md`, `concepts/detects.md` (several runtimes) |
| `SAID TO WAIT`, `LEFT` | nothing waits at a unit or a consumer at the end; the consumer of a former name is only noted | `guides/observability.md` (a unit that is behind) |
| `panicked` | no runtime panics | |

A life whose harness fails (a server that does not start, no verdict in time) is
`VOID`, neither red nor green, and is played once more (`<seed>.again`).

## Playing a seed again

```bash
e2e/lives/lives.py <runtime> <seed> 1 keep=1
```

The draws and the senders' choices come from the seed. The machine's timing does
not, so a red seed may need several plays: `only=<seed>` with a count, as in
`lives.py <runtime> 0 10 only=<seed> jobs=2`.

A life leaves `<out>/<seed>.json` (`bad`: the red lines; `info`; `met`: what
each trouble found at work) and, when red or void, the folder `<out>/<seed>/`:
`life.log` (the troubles, with times), `run<i>.log` and `server<i>.log`,
`rec.txt` (each message read from a stream: sequence, time, subject, id,
message id), `w<i>/` (the project as instance `i` had it), `harness.log`.

## That the judge sees

`wrong=drop` deletes a stored input from its stream, `wrong=double` stores an
output a second time, `wrong=holder` takes a rule's lease for a runtime that
does not exist. Each must be red, with `NOWHERE`, `TWICE` and `NO HOLDER`, and
the run then exits 0. The workflow does this before it plays the lives:

```bash
e2e/lives/lives.py <runtime> 1 1 wrong=drop draws=fill=OPS/purge@1+20
e2e/lives/lives.py <runtime> 1 1 wrong=double draws=
e2e/lives/lives.py <runtime> 1 1 wrong=holder draws=
```
