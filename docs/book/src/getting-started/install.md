# Install & first run

## The published image (recommended)

Every release pushes a container image; nothing is built on your machine:

```bash
docker pull ghcr.io/cpoder/vejas-runtime:latest
docker run --rm -v "$PWD:/w" ghcr.io/cpoder/vejas-runtime:latest \
    vejas-runtime vpl-check /w/detects/my_rule.vpl        # prints ok, or the error
```

Before you deploy a workspace, or upgrade one that runs, have the image you
are about to run [check it whole](../reference/command-line.md#checking-a-workspace):

```bash
docker run --rm --network none -v "$PWD/my-root:/w:ro" \
    ghcr.io/cpoder/vejas-runtime:latest vejas-runtime check /w
```

Beside a NATS with JetStream on (nats-server 2.14, or at least 2.10.25: [what an
older one can lose](../concepts/bus.md)), that image is the whole runtime:
mount your root, point `NATS_URL` at the bus, publish the ports. Everything a deployment
must not lose is on the bus, so give that server a directory or a volume that
stays ([what the bus keeps](../concepts/bus.md#what-the-bus-keeps)).

```bash
docker run --rm -v "$PWD/my-root:/root" -e VEJAS_ROOT=/root \
    -e NATS_URL=nats://nats:4222 -p 127.0.0.1:8686:8686 -p 8787:8787 \
    ghcr.io/cpoder/vejas-runtime:latest
```

Port 8686 writes flows and runs commands, so it is published on localhost here.
Before publishing it wider, set `VEJAS_TOKEN`.

The release also carries a stripped Linux binary and its SHA-256:
<https://github.com/cpoder/vejas/releases/latest>. It listens on
`127.0.0.1:8686` until `VEJAS_HTTP_ADDR` says otherwise.

## Docker compose, to try it in one command

```bash
git clone --depth 1 https://github.com/cpoder/vejas && cd vejas
docker compose up          # nats + the last release, about 50 MB to pull
```

This one runs the last release's image, so the first start takes seconds.
`docker compose up --build` builds the image from the checkout instead, so it
follows your working tree.

What the bus keeps is in the volume `bus`: `docker compose down` leaves it, and
`docker compose down -v` removes it. Coming from the file of 0.8.0, move it
[first](../guides/upgrading.md#the-bus-of-docker-composeyml).

The panel is at <http://localhost:8686>. The webhook entry listens on
`:8787` — `POST /ingest/<subject>` publishes the JSON body on the bus.

For three machines that go on when one of them is lost, see
[Three machines](../guides/three-machines.md).

## From source

```bash
cargo build --release --manifest-path core/Cargo.toml
# nats-server 2.14, or at least 2.10.25
nats-server -js -sd ./bus &   # the only dependency, and where it keeps its data
VEJAS_ROOT=./my-root core/target/release/vejas-runtime
```

`VEJAS_ROOT` is a plain directory: `flows/`, `connectors/`, `tables/`,
`tests/`. Everything is a file; git is the source of truth.

## Connect an agent

```bash
claude mcp add --transport http vejas http://localhost:8686/mcp
```

Any MCP client works — the runtime is the MCP server, no separate process.
Ask the agent for a flow in plain words; it reads `vejas_language` over MCP,
writes the `.vjs`, tests it against a fixture, and the supervisor picks it
up.

## Security defaults

The panel/MCP port (8686) binds to **localhost** by default — that surface
writes flows and can run commands (exec connectors), so expose it
deliberately. Set `VEJAS_TOKEN` and every write (`/mcp` included) requires
`Authorization: Bearer`. An agent can hold its own credential,
`VEJAS_AGENT_TOKEN`, which opens `/mcp` and nothing else. The webhook port
(8787) only publishes events.
On localhost the runtime answers to loopback names and takes a browser's writes
from its own pages: [names and pages](../reference/http-api.md#names-and-pages).
For a "no agent lands anything alone" posture, see
[governed mode](../guides/governed-mode.md).
