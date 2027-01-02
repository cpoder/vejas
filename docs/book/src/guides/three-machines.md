# Three machines

Three machines that each run a NATS server, the bus, and a runtime go on when one
of them is lost, its disk included. What the bus stored is still there, the two
others take over the work, and a new machine takes the place of the lost one with
one command on each side.

`vejas-runtime cluster` writes the folder that starts each machine, and starts
nothing by itself. This page goes in the order of the work. The
[reference](../reference/command-line.md#a-cluster-of-three-machines) has every
option, and what each command refuses. If you have one machine that runs already,
read [From one machine that already runs](#from-one-machine-that-already-runs)
first.

## Before you start

- **Three Linux machines** with Docker and Compose, on one private network: they
  speak to each other in clear. Three virtual machines on one host are lost
  together with it.
- **Three ports** open between them: 4222 for the bus, 6222 for the bus's servers
  between themselves, 8686 for the runtime.
- **Disks**: the smallest of the three decides how much the cluster keeps
  ([How much it keeps](#how-much-it-keeps)).
- **Clocks** kept by NTP.
- **Something in front** that sends each request to a machine that is ready: a load
  balancer or a proxy. See [One address](#one-address).

## The first machine

In a folder that will be its own, with the address that the others will reach it
at:

```sh
mkdir ~/vejas && cd ~/vejas
docker run --rm --network host --user "$(id -u):$(id -g)" -v "$PWD":/node -w /node \
  ghcr.io/cpoder/vejas-runtime:latest vejas-runtime cluster init 10.0.0.1
```

Before you go on, put your flows, connectors, services, packages and detects in
`workspace/`, and your settings in `vejas.env`: both go to the other machines with
their invitation. The tokens of the panel and of the API are already in
`vejas.env`. Then start it:

```sh
docker compose up -d
docker compose run --rm cluster status
```

`status` says that one machine of three is there. Nothing is stored before the
third one is: every stream, which is where the bus stores, has three copies.

## The second and the third

On the first machine:

```sh
docker compose run --rm cluster invite
```

It prints the line to run in an empty folder of the new machine, and waits. The
line is a secret, since whoever has it gets the passwords of the cluster: send it
by a private way. It works once, for fifteen minutes, and stays a secret after
that: it opens what was sent. On the new machine, run it, then start the machine
from that folder:

```sh
docker compose up -d
```

`invite` ends once the new machine is in the cluster and its runtime runs. Then
invite the third one in the same way: nothing is done before it is there.
`status` exits with code 0 when all is well:

```
3 machines, all up. 3 streams with three copies, all current.
  m1  10.0.0.1  up      ready   (this machine)
  m2  10.0.0.2  up      ready
  m3  10.0.0.3  up      ready
```

## One address

Each machine serves the panel, the API, `/mcp` and the `http-in` connectors. Put a
load balancer in front, which asks each of them `GET /readyz` and sends requests to
those that answer 200. With Caddy, for the runtime's port:

```
:80 {
	reverse_proxy 10.0.0.1:8686 10.0.0.2:8686 10.0.0.3:8686 {
		health_uri /readyz
		health_interval 1s
		lb_try_duration 5s
	}
}
```

The name that clients ask for goes in `VEJAS_HOSTS`, in the `vejas.env` of each
machine ([change a setting](#change-a-setting-or-the-version)). A proxy on a
single machine is lost with it: take the load balancer of your provider, or two
proxies that share an address.
[Behind a load balancer](clustering.md#behind-a-load-balancer) has the details.

## Change a flow

The files of `workspace/` are on each machine, and a runtime in a cluster does not
write them. To change one, bring the same files to the three machines, with `git
pull` or `rsync`, then tell each runtime, from the folder of one machine:

```sh
token=$(sed -n 's/^VEJAS_TOKEN=//p' vejas.env | tail -n 1)
for m in 10.0.0.1 10.0.0.2 10.0.0.3; do
  curl -fsS -X POST -H "Authorization: Bearer $token" "http://$m:8686/reload"
done
```

A version published from the panel, or proposed by an agent and approved, goes to
the three at once: [Change safely](change-safely.md).

## Change a setting, or the version

One machine after the other, so that two are always there. Every machine has the
same `vejas.env`, and its own `.env`, which names the images. Change the one or the
other on a machine, then there:

```sh
docker compose up -d
docker compose run --rm cluster status
```

Go on to the next one once `status` ends with 0. With
`VEJAS_TLS_CLIENT_CA_FILE` set, `status` has no certificate of a client to show
the runtimes: it says so and ends with 1, and each `/readyz` is asked by hand,
with a client's certificate. Read [Upgrade](upgrading.md)
before you change the version.

## How much it keeps

Two limits are written when the cluster is made, the same on the three machines:

- each server of the bus keeps `--store` at most (`max_file_store` in
  `machine/nats.conf`), by default half of what was free on the disk of `m1`;
- the stream of the messages holds less (`VEJAS_STREAM_MAX_BYTES` in
  `vejas.env`): the rest is for the other streams.

The last tenth of that stream is for what flows send. The runtime looks at how
full it is every 30 s, and sooner while it fills:

- from 80 % of the limit on, it says that the stream is filling, in a line and an
  event;
- from 90 % on, sources wait: a webhook gets 503, and timers, polls, MQTT, Kafka,
  files and SQL try again later. Flows, rules, approved actions and dead letters
  go on;
- at the limit, the stream refuses every message. A flow or a detect unit then
  [holds on the bus](../concepts/composition.md#an-emit-the-bus-has-no-room-for)
  until what it emits is stored.

The stream lets go of nothing to stay under this limit. A fast source can take it
past nine tenths before the next look. A program that publishes on the bus by
itself is not held back: it is refused when the message does not fit. The IBM MQ
and AMQP connectors are such programs.

Set an age limit (`VEJAS_STREAM_MAX_AGE_SECS`) so that old messages make room by
themselves. It lets go of a message whether a flow has run it or not, and the log
says how many each unit lost
([what waits near the stream's limits](observability.md#what-waits-near-the-streams-limits)).

What a server's store holds beside this stream is for the other streams: the
record of the traces, the dead letters, the published versions. A raised
`VEJAS_TRACES_MAX_BYTES` takes of that room: raise `--store` with it, as below.

A server that is past its own limit takes nothing more, and `status` says it.

To keep more, here 100 GB with a stream of 75 GB, on each of the three machines:

1. write `max_file_store: 100000000000` in `machine/nats.conf`, then
   `docker compose kill -s HUP nats`. It can be raised, not lowered;
2. write `"store": 100000000000` in `cluster.json`, for the machines to come;
3. write `VEJAS_STREAM_MAX_BYTES=75000000000` in `vejas.env`;
4. then, one machine after the other: `docker compose up -d`, and go on once
   `status` ends with 0.

## When a machine stops

The two others go on, after a pause of
[about ten seconds](clustering.md#a-bus-of-three-servers), half a minute when the
machine vanishes. `status` says which one is gone, and what to do there. Started
again, it takes what it missed from the others. Until then, and until `status`
says that every copy is current, a second machine that stops makes everything
wait.

## When a machine is lost for good

On one of the two others:

```sh
docker compose run --rm cluster invite --in-place-of m2
```

and the printed line on the new machine, as before. Just after the loss,
`invite` can answer that you should ask again in a few seconds: do so. The new
machine has a name of its own, `m4`, and `m2` is forgotten once `m4` is there; its
copies are made on `m4`.

Do not start the former machine again with its folder. If it is started all the
same, it is one machine more, empty, which adds no tolerance, and some streams may
then wait when one of the others stops: `status` says so. Run
`docker compose down` on it, then on another one:

```sh
docker compose run --rm cluster forget m2
```

**Two machines lost at once**: nothing is taken any more, and the one that is left
can forget nobody. Start one of the two again if its disk can be read: everything
goes on. If both are lost for good, they come again empty, each under its own
name, one after the other:

```sh
docker compose run --rm cluster invite --in-place-of m2 --with-its-name
```

Until the second one is there too, only the machine that was left has your
messages: do not stop it, and do not replace it.

[What can be lost, and what must never start again](../reference/command-line.md#a-cluster-of-three-machines).

## From one machine that already runs

The streams of one server do not move into a cluster by themselves. You save them,
then restore them with three copies, while Vejas is stopped. What the bus holds
comes along: the messages not yet read, how far each flow has read, the state of
the detects, what `seen` remembers, the dead letters, the versions and the audit.

1. Bring the machine that runs to the version of the cluster first:
   [Upgrade](upgrading.md).
2. Build the cluster as above on other machines, with your settings in `vejas.env`
   and **nothing in `workspace/`**, until `status` ends with 0. Leave out
   `NATS_URL`, `VEJAS_ROOT`, `VEJAS_INSTANCE`, `VEJAS_HTTP_ADDR`,
   `VEJAS_REPLICAS` and `VEJAS_CLUSTER`: the cluster sets its own. If your callers
   should keep their tokens, put these in the place of the new ones.
3. On the former machine, in the folder of its Compose file, stop Vejas and leave
   the bus up:

   ```sh
   docker compose stop vejas
   ```

   From here on nothing comes in: who calls Vejas must try again later, and what
   publishes straight on the bus must be stopped too. A queue, a Kafka topic or a
   file that Vejas reads keeps what it has.
4. Save the bus, with the `nats` command of the image `natsio/nats-box`. `nats` is
   the name of the service that runs the bus in your Compose file, and a bus with
   a password takes it in the address, `nats://user:password@127.0.0.1:4222`:

   ```sh
   docker run --rm --network "container:$(docker compose ps -q nats)" \
     --user "$(id -u):$(id -g)" -e HOME=/tmp -v "$PWD":/w -w /w natsio/nats-box:0.20.2 \
     nats -s nats://127.0.0.1:4222 account backup backup -f
   ```

   The folder `backup/` holds every message: keep it as private as the bus. Copy it
   into the folder of the first machine of the cluster.
5. On each of the three machines:

   ```sh
   docker compose stop vejas
   ```
6. Once, in the folder of the first machine:

   ```sh
   docker run --rm --network host --env-file machine/machine.env \
     --user "$(id -u):$(id -g)" -e HOME=/tmp -v "$PWD":/w -w /w natsio/nats-box:0.20.2 sh -ec '
   for dir in backup/*; do
     stream=${dir#backup/}
     nats stream rm -f "$stream" 2>/dev/null || true
     nats stream restore "$dir" --replicas 3 --no-progress
   done'
   ```

   Each stream of the cluster gives way to yours. The cluster made them when it
   started, with an empty `workspace/`, and nothing has gone through them, which is
   true at this point only. `nats stream rm` deletes what a stream holds, so never
   run this on a cluster that has served.
7. Copy `flows/`, `connectors/`, `services/`, `packages/`, `detects/` and what else
   your flows read into the `workspace/` of each of the three, as they are on the
   former machine: what the panel changed is in them. A secrets file goes there
   too, with `VEJAS_SECRETS_FILE=workspace/secrets.json` in each `vejas.env`.
8. Start each of the three, check with `status`, then give your callers the new
   address:

   ```sh
   docker compose up -d
   docker compose run --rm cluster status
   ```
9. Do not start the runtime of the former machine again: it would read the same
   sources a second time. Remove `backup/` once the cluster does its work.

The former machine can be the third one. Build the cluster with two others, and
after step 4 run `docker compose down` on it, then invite it, into an empty
folder. Then go on with step 5.

## What it does not protect from

A purge, a flow that emits wrong messages, a stream deleted by hand: the three
copies do the same. Keep a backup, made with `nats account backup`.
