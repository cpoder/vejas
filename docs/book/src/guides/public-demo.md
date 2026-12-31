# A public demo, read only

A runtime can face the public and show its console without letting anyone
change it (ADR-0041). Start it with `VEJAS_PUBLIC=1`: its flows run as on any
runtime, and the public sees them run.

## What it serves

GET on the reads the console makes, and nothing else. HEAD is refused, except on
`/readyz`:

| Read | For |
|---|---|
| `/`, `/panel` | the console |
| `/healthz` | the probe a proxy or an orchestrator polls |
| `/readyz` | what a load balancer asks, with `HEAD` too |
| `/topology`, `/graph` | the map: the units, their state, how they connect |
| `/surface` | the business values each flow carries, shown, never changed, masked by the runtime as the trace record masks (ADR-0017) |
| `/events` | what went through the bus, masked as the console masks it |
| `/dlq` | the dead letters, the newest 50, without replay or purge |
| `/traces?search=`, `/traces/{id}` | the trace record |
| `/file`, `/shape`, `/rules` | a flow's, a service's or a connector's code (`.vjs` in `flows/`, `services/`, `connectors/`) and what its page derives from it; a file whose literals or code those masks would change is not served |
| `/drivers`, `/evictions` | the drivers there are, the versions a promote evicted |

Everything else answers `404 not found`, the same for a route that exists and
one that does not, and whatever credential comes with it:

- every write (`POST`, and any other method that is not a read), with
  `VEJAS_TOKEN` or the approval token as well;
- `/mcp`, so no agent reaches the runtime;
- the `api` flows and their OpenAPI document;
- the secrets, the samples, the previews and every shown run;
- the proposals and the metrics.

The list lives in one place, `core/src/public.rs`. The suite
`e2e/public-mode.sh` reads every route the runtime serves from its code and
checks that each one outside the list answers 404, with and without the
tokens: a route added later is refused until it is listed.

## What else changes

- The runtime starts no agent, whatever `VEJAS_AGENT_CMD` says, and no
  control channel, even with `VEJAS_TENANT` set.
- A read asks for little: a trace search is 200 characters and 20 traces at
  most, a trace id 64 characters, and the runtime handles 32 requests at once
  at most (`VEJAS_HTTP_MAX_INFLIGHT` can lower it, not raise it).
- The trace record keeps no text an event made, whatever
  `VEJAS_TRACES_PAYLOADS` says:
  - no payload and no answer;
  - an error is kept as its kind only: `HTTP 503`, `timed out` or `failed`.
    The text of an error quotes what it met (a computed subject, the excerpt
    of an answer, a process's output), so it is not kept. The step a run
    failed on still says where;
  - a subject is kept as the code declares it: a flow's source, a literal
    emit, a connector's subject, or the wildcard it falls under. A subject
    the code computed from the event is `<computed>`;
  - a text attribute is kept only when the runtime writes it from its own
    state (the unit, the file, the message's sequence).

  A search reads what the record kept, so it finds a trace by its id, a
  flow or a declared subject, never by a value in the data.
- The record has a stream of its own, `<stream>_TRACES_PUBLIC` (subjects
  `vxtrace_public.>`, the same limits as `<stream>_TRACES`). A public runtime
  never reads `<stream>_TRACES`, so the hops a private runtime wrote with their
  data, before on the same store or beside it on the same NATS, stay out of
  its traces and its search. It leaves that stream as it is: delete it by
  hand if the store held private hops and should not. As a second barrier, a
  public runtime shows only the hops its own renderer marked.
- `/events` and `/dlq` still show the messages, masked: they are what the
  demo is for, so the flows must carry invented data only. A dead letter
  shows its error as written.
- The console shows no action: no edit, replay, purge, approval, test or new
  flow, and a line at the top says it is a read-only demo. It reads the code,
  without saving it.

## What a visitor sees, and what not

| Seen | Not seen |
|---|---|
| the units, their state, how they connect | the secrets, even their names; which secret a connector reads |
| the messages on the bus and the dead letters, masked (ADR-0017) | in the trace record: the payloads, the answers, the text of an error, a subject computed from the data |
| the code of a flow, a service or a connector, unless it holds a credential, a `secret("…")` in it naming nothing | the samples, the packages, any file outside `flows/`, `services/`, `connectors/` |
| the business values, masked | the metrics, the proposals, the previews and shown runs |
| paths relative to the root | the host's paths, the environment, `/mcp` |

## Keep the history short

A demo runs for days. Set `VEJAS_STREAM_MAX_AGE_SECS` so the bus keeps an hour
of it:

```bash
VEJAS_PUBLIC=1 VEJAS_STREAM_MAX_AGE_SECS=3600 vejas-runtime
```

The setting is not tied to the public mode. Any runtime can bound its stream
this way; unset, or `0`, the stream keeps its messages for ever, as before. A
stream made by an earlier start takes the new age at the next start, and only
the age: its other limits stay as they were.

Lowering the age deletes the older messages at once, including those a
stopped consumer has not read yet: a flow that was down meanwhile never sees
them.

## Ports

A public runtime opens one port, the console's. A connector with the
`http-in` driver would open one of its own, so it does not start: the unit
fails with a line that says why, and the demo must not ship one.

## In front of it

The mode is the barrier that does not depend on anything else. Put a second
one in front:

- a reverse proxy with TLS that passes only GET on the same reads, and limits
  each client's rate and connections (below);
- a container that runs as a non-root user, on a read-only file system, with
  CPU and memory limits;
- a host apart from any production, with no secret configured.

An independent security review tries every route of the mode before it faces
the public.

### Slow clients

The runtime's HTTP server holds 512 connections. A connection waits 15 s at
most for a request (`VEJAS_HTTP_IDLE_TIMEOUT_SECS`), a request's headers take
10 s at most from their first byte (`VEJAS_HTTP_HEAD_TIMEOUT_SECS`), a body
goes 10 s at most without a byte (`VEJAS_HTTP_BODY_PAUSE_SECS`), and a
request takes 30 s in all, head and body (`VEJAS_HTTP_TIMEOUT_SECS`). One
client address holds half the connections and a quarter of the requests in
flight at most (`VEJAS_HTTP_MAX_CONNECTIONS_PER_ADDRESS`; `0` turns both
shares off).

Behind a reverse proxy every request comes from the proxy's address, and the
runtime cannot tell its clients apart. Set
`VEJAS_HTTP_MAX_CONNECTIONS_PER_ADDRESS=0` there, so that the proxy is held
to the server's own bounds alone, and let the proxy bound its clients. It
must:

- read the headers within a few seconds, and close the connection otherwise;
- cap the connections each client holds at once;
- keep its own connections to the runtime few and reused, and close one it
  keeps idle before `VEJAS_HTTP_IDLE_TIMEOUT_SECS`, when the runtime closes it.

`VEJAS_HTTP_IDLE_TIMEOUT_SECS` is at most `VEJAS_HTTP_TIMEOUT_SECS`: to keep
idle connections longer than 30 s, raise both. A request then has as long for
its head and body together, and a body that comes slowly holds its request
slot that much longer.

With Caddy, the timeouts are global options:

```caddyfile
{
	servers {
		timeouts {
			read_header 5s
			read_body 10s
			write 30s
			idle 60s
		}
		max_header_size 16KB
	}
}
```

Caddy does not cap connections per client by itself. Do it at the host's
firewall, for instance with nftables:

```
set per_client { type ipv4_addr; flags dynamic; }
tcp dport 443 ct state new add @per_client { ip saddr ct count over 20 } drop
```

and limit the request rate with the `rate_limit` module, if it is in the
Caddy build.
