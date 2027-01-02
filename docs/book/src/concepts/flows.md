# Flows & VejasScript

A flow is one file under `flows/`: a **pure, per-event program**. One
trigger (`source` subject, `api` route, or MCP `tool`), transformations,
`emit`s and/or a `respond`. The language has no I/O, no clock and no
network. What a run reads beyond its event, a system's answer through
`invoke` or what an earlier run remembered (`seen`), comes from the
runtime, and a run that is shown (a preview, `vejas_run_flow`, a replay,
the canary) reads neither. That purity is load-bearing:

- the **business surface** (UPPERCASE literals) can be extracted, shown and
  edited safely — a change is a literal swap plus a unit restart;
- any persisted event can be **replayed** through any version of the flow
  with zero side effects — which is what makes
  [time-travel and canary](../guides/change-safely.md) structural rather
  than bolted on;
- a fixture plus `vejas_run_flow` is a complete test of a flow that reads
  only its event: it gives what the flow sends and what it answers. That run makes no call: an `invoke` of a service that
  answers from a system fails there and says why
  ([composing services](composition.md)), and `seen` is false for every
  key.

What a run remembers is kept before the bus hears that its message is done
with. Should the run stop between the two, the message is handed out once
more and `seen` answers true for it: by then the run's emits are already on
the bus.

The language fits in 20 lines — see the
[VejasScript reference](../reference/vejascript.md). Highlights: null-safe
access (`requester?.email`), array projection/filtering
(`orders[total > 100]`), f-strings, transcoding via literal dicts,
`invoke` to compose services (`services/<name>.vjs`, cross-package with
EXPORTS), `secret("path/key")` for credentials — never a literal.

## What a flow takes

`EVENT` says the shape of the document that a flow takes: a message of its
`source`, the body of an `api` request, or the arguments of a `tool`.

```
# flow: order_in
source "vx.orders.in"
EVENT = {id: "string", qty: "integer", note?: "string", lines: [{sku: "string"}]}

emit "vx.orders.checked", {id: id, qty: qty}
```

Each name has its kind: `"string"`, `"number"`, `"integer"`, `"boolean"`,
`"instant"` (a text that `time` reads), `"day"` (a text that `day` reads) or
`"any"`. A document and a list (`[item]`) hold their own. A name has to be
there and not null, unless it is written `name?:`, or `"name?":`. A name that
the model does not have passes, and stays in the document.

The check is made before the first statement. It gives every reason at once,
20 at most and then how many more, and no value:

```
what came is not what this flow takes: qty: a text, and an integer is expected; lines: missing
```

A message of another shape is a dead letter at its first delivery, and its
replay is checked by the model as it is then. A flow that reads `unreadable`
still gets what is not JSON, unchecked. A preview, `vejas_run_flow`, a canary,
a time travel and a golden case check the same. The masks of the log apply to
the reasons too: in a letter and in the log, what follows a name such as
`password:` is hidden.

`check(value, MODEL)` does the same for any value, such as the answer of a
system before it is used: `o = check(invoke get_order(id: id), ORDER)`. It
gives the value as it is, or fails with the reasons, which a `catch` takes. A
service written in VejasScript that has an `EVENT` checks its arguments the
same way: the `invoke` fails, and a `catch` takes it.

## Lifecycle

The supervisor runs the files of `VEJAS_ROOT`: it reads them at its start and
at each reload (`POST /reload`, and every write through the panel, the API or
the tools). A new or changed file then becomes a running unit; a broken one
fails loudly without taking the rest down. Each
flow gets a durable consumer on its `source` subject, so **stopped is not
losing**: events accumulate on the stream and drain on restart, as long as the
stream keeps them ([its limits](../guides/observability.md#what-waits-near-the-streams-limits)). A flow whose
`source` changes reads the new one through [another
durable](https://github.com/cpoder/vejas/blob/master/docs/SUBJECTS.md#durable-consumers),
and the first keeps its place. A flow that
stops ends the run it is in and settles it, and gives back at once the
messages it took and did not run, so the next run takes them first. A run that
outlives the [stop of the process](../reference/env-vars.md) is run again at
the next start. Tests live
next to the code (`tests/vjs/` golden cases, per-flow fixtures) and run in
CI with `vejas-runtime vjs-test`.

**A flow that is new on the bus starts with what comes next** (ADR-0047): the
messages published from the load that brought its file on, not the history
that the stream holds. The log says how many older messages are there, and
`POST /units/start` gives them ([durable
consumers](https://github.com/cpoder/vejas/blob/master/docs/SUBJECTS.md#durable-consumers)).
A renamed file, or one moved into a package, goes on where it stopped, as long
as its text, comments and blank lines aside, is the same. What a flow
remembered (`remember`, `seen`) stays under its old name. A name that another
file had before has a consumer of its own on the bus: the file that takes the
name reads on from there, not from where it stopped itself. Remove that
consumer first (`nats consumer rm VEJAS flow_orders`), and give a name that a
load frees to a new file in the next one.
