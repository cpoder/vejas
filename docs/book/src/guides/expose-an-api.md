# Expose an API — sync and async

Vejas gives you **both interaction semantics**, chosen per endpoint — not a
global mode:

| | Async ingestion | Sync API flow |
|---|---|---|
| Entry | `http-in` connector: `POST :8787/ingest/<subject>` | `api "VERB /path"` in the flow: `/api/...` on the panel port |
| Caller gets | `202` after the JetStream pub-ack | The flow's `respond <status>, {body}` |
| Durability | Persisted **before** processing; at-least-once through the whole pipeline | Computed in the request; a crash mid-request is the caller's retry (plain HTTP semantics) |
| Backpressure | The stream absorbs bursts; consumers drain at their pace | The caller waits |
| Use for | Webhooks, events, anything fire-and-forget | Lookups, validations, request/response REST |

To put both behind TLS and credentials, see
[a protected deployment](protected-deployment.md).

## Async: a webhook that cannot lose

```
# connector: orders_webhook
driver "http-in"
PORT = 8787
```

`POST /ingest/shop.orders` publishes the JSON body on `vx.shop.orders` and
answers `202` only after JetStream confirmed the write — the caller's
success means *persisted* ([what the bus keeps](../concepts/bus.md#what-the-bus-keeps)
says through what), not *processed*. Flows consume from there with
the full delivery contract (redelivery, DLQ). The answer carries the event's
`trace_id`; send a `traceparent` header and the event continues your trace,
on this webhook as on an API flow (see [observability](observability.md)).

**Lock the port to its subjects.** The `/ingest` port is unauthenticated
unless the sender signs (see below), and it only publishes. Without a limit, any caller can publish to any
`vx.*` subject, a sink's subject included, triggering an outbound side
effect with no flow in between. Set `ALLOW` to the subject suffixes this
webhook is for:

```
driver "http-in"
PORT = 8787
ALLOW = ["shop"]          # shop, shop.orders, shop.refunds … — 403 for anything else
```

Match is by subject segment: `"shop"` allows `shop` and `shop.orders`, not
`shop_internal`. Absent, the port stays open to any `vx.*` (backward
compatible) — set it whenever the port is reachable by anyone but the
operator (ADR-0029). It is defence in depth, not authentication: put the
port behind your ingress trust boundary as you would any webhook.

**Make the sender prove itself.** `ALLOW` limits where a request goes, not
who sent it. When the sender signs its webhooks, as GitHub, Stripe, Slack,
Shopify and the senders of the Standard Webhooks specification do, name its
scheme and give the port the secret you share with it:

```
# connector: stripe_webhook
driver "http-in"
PORT = 8787
ALLOW = ["stripe"]
SIGNATURE = "stripe"
SIGNING_SECRET = secret("stripe/webhook")
```

Each request is then checked before anything else is read from it. One whose
signature is missing, does not parse or does not match gets `401` with the
reason, `{"error":"signature: the signature does not match"}`, and nothing
reaches the bus. A caller without the secret gets `401` whatever the subject,
so it learns nothing of `ALLOW`. The secret stays in the secret store, and
neither the answer nor the log shows it.

| `SIGNATURE` | The sender sends | Signed |
|---|---|---|
| `github` | `X-Hub-Signature-256: sha256=<hex>` | the body |
| `stripe` | `Stripe-Signature: t=<ts>,v1=<hex>` | `<ts>.<body>`; any `v1` may match (two while a secret is rolled) |
| `slack` | `X-Slack-Signature: v0=<hex>` and `X-Slack-Request-Timestamp` | `v0:<ts>:<body>` |
| `shopify` | `X-Shopify-Hmac-Sha256: <base64>` | the body |
| `standard-webhooks` | `webhook-id`, `webhook-timestamp` and `webhook-signature: v1,<base64>` (or their `svix-` names); the secret is written `whsec_…` | `<id>.<ts>.<body>` |
| `gitlab` | `X-Gitlab-Token: <the secret>` | nothing: the token is the secret |
| `hmac-sha256` | `SIGNATURE_HEADER`, after an optional `SIGNATURE_PREFIX`, in `SIGNATURE_ENCODING` `hex` (default) or `base64` | the body |
| `token` | the secret itself, in `SIGNATURE_HEADER` | nothing |

Every HMAC is SHA-256. Where a timestamp is signed, a request more than
`SIGNATURE_TOLERANCE_SECS` (300) away from the runtime's clock is refused,
which bounds how long a captured request can be played again. GitHub and
Shopify sign no timestamp: a flow that must not act twice keys on what names
the event in its body, an order's `id` and `updated_at` for instance, since the
delivery id these senders put in a header does not reach a flow. The path is
not signed either: keep `ALLOW`, so that a signed request reaches only the
subjects it is for.

GitHub posts a form unless the webhook's content type is `application/json`:
choose it, since `http-in` takes JSON only. Slack checks a Request URL before
it sends events to it; once the signature passes and `ALLOW` takes the
subject, `http-in` answers that check with its challenge and publishes
nothing. Slack's Events API then posts JSON, and its slash commands post a
form, which `http-in` does not take.

Refusals are counted on `/metrics` as
`vejas_signature_failures_total{unit,reason}`, the reason being `missing`,
`malformed`, `stale` or `mismatch`, and the log counts them too. A manifest
that names a key of the check (`SIGNATURE`, `SIGNING_SECRET`, `SIGNATURE_…`)
and does not give the runtime a check it can run does not start: no scheme it
knows, no secret it can read, a `whsec_` key under 16 bytes. The port stays
closed rather than open without its check.

## Sync: a flow that is an API

```
# flow: order_status
api "GET /orders/{id}"
API_RESPONSE = {id: "string", status: "string"}

respond 200, {id: id, status: "shipped"}
```

- One flow per verb: a REST resource is several small flows.
- `event` is the JSON body as sent: an object, whose fields are also
  variables, an array, or null when there is none. A body that is not JSON
  answers 400, unless the flow reads `unreadable` (see the
  [language reference](../reference/vejascript.md)).
- `{path params}` are variables (`id` above), over a body field of the same
  name; `event.id` stays the body's. A parameter arrives decoded:
  `/orders/a%20b` gives `a b`, and an encoded `/` stays inside it.
- `request` holds the rest: `request.method`, `request.path`,
  `request.params`, `request.query` (the query string's values, decoded:
  `%3A` is `:` and `+` a space) and
  `request.headers`, names in lower case: `accept`, `content-type`,
  `idempotency-key`, `user-agent`, `x-correlation-id`, `x-request-id`, and
  those the flow names in a list, `API_HEADERS = ["x-github-event"]`. A
  header whose name reads as a credential (`authorization`, `cookie`,
  `x-api-key`, a token, a key, a session, a signature, a PIN) is never given,
  even when the list names it, in any spelling. The trace record is open to
  read: it masks the value of each header the list names, and lists those
  it named and the flow was not given in `request.withheld_headers`. A value
  the flow passes on, in its answer or an emit, shows there as the flow
  wrote it, masked by its key as any value is: name a header for what the
  flow reads in it, not to forward it. In the record's `request.path`, a
  parameter whose name reads as a credential's (`/reset/{token}`), or that
  the masks take out of `request.params`, is `<masked>`; the flow reads it as
  sent.
- A path parameter named `event` or `request` is read as
  `request.params.event`, and a body field named `request` as
  `event.request`: those two names are the runtime's.
- A run answers once, and `respond` does not end it: a second `respond` fails
  the run, and nothing it emitted leaves. Write a guard with an `else`:

  ```
  # flow: order_create
  api "POST /orders"

  if customer == null:
    respond 400, {error: "no customer"}
  else:
    emit "vx.orders.created", {customer: customer}
    respond 201, {customer: customer}
  end
  ```

  A `respond` in a `try` that failed is undone with the rest of the `try`, so
  its `catch` may answer. The check of a flow warns about a `respond` that a
  run may reach after another, and refuses one that follows another with
  nothing in between.
- The status is a whole number from 200 to 599; anything else fails the run,
  and a literal that is none is refused at load. In a `catch`, `e.status` is
  null when the system gave no answer: `respond e.status ?? 503, {why: e.error}`.
- A run that reaches no `respond` is answered `202 {"ok": true}`, and
  `openapi.json` says 202 for a flow that has none.
- Of two routes that match a path, the one with a literal segment where the
  other has a parameter wins, from the left: `/users/search` before
  `/users/{id}`. Two files with one verb and one shape are one route: the first
  in the order of the files keeps it, and the other is refused, with the reason
  in `/topology` and in the log.
- A file whose name starts with `_`, a file of a package switched off
  (`ENABLED = false` in its `package.vjs`) and a unit that is not loaded serve
  no route and no tool.
- `respond` is the HTTP answer, sent once the bus has confirmed the run's
  `emit`s, so a caller told 2xx can count on them. When the bus does not
  confirm them, the answer is 503 and the caller sends the request again;
  an emit the bus can never take (a payload over its limit, say) answers
  500.
- A run whose own code fails answers
  `500 {"error": "the flow failed", "trace_id": "…"}`. The caller is not told
  why: the error is on the runtime's log, in the flow's `last_error` in
  `/topology` and in the trace of that id. A service that failed the run
  answers 502 or 504 with its error, masked.
- The whole API self-describes at `GET /api/openapi.json`
  (`API_REQUEST`/`API_RESPONSE` literals type it; `VEJAS_API_TITLE` and
  friends fill the metadata). An operation lists the statuses that the flow's
  `respond`s write, and `default` where one is computed.

## Who may call

`VEJAS_API_CLIENTS_FILE` names a JSON file of clients, each with keys and
routes of its own:

```json
{
  "crm":     {"keys": ["<sha256 of the key>"], "routes": ["GET /orders/*", "POST /orders"]},
  "shop-eu": {"keys": ["<sha256 of the key>"], "routes": ["POST /orders"]}
}
```

The file holds the SHA-256 of each key, never the key. Draw a key at random,
since one chosen by hand can be found from its hash:

```bash
KEY=$(openssl rand -hex 32); echo "$KEY"; printf %s "$KEY" | sha256sum | cut -d' ' -f1
```

Give the first line to the client, which sends it as
`Authorization: Bearer <key>`, and put the second in the file.

A route is the verb and the path as the flow declares them: `api "GET
/orders/{id}"` is written `GET /orders/{id}`. A path that ends with `/*` takes
every declared path that begins with what is before the star: `GET /orders/*`
takes `/orders/{id}`, and not `/orders`. The verb is always written.

With the file, every request to `/api/…` asks for a credential:

| Sent | Opens |
|---|---|
| a client's key | the client's routes, and nothing else of the runtime |
| `VEJAS_TOKEN` | every flow |
| the read token, or the approval token | a `GET` flow that writes nothing |

With none of them the answer is `401`, whether the route exists or not. A
client on a route that is not its own gets `403`, which names the route.
`GET /api/openapi.json` gives a client its own routes.

A flow reads who called in `request.caller`: the client's name, or null for
another credential. The trace of the run holds it too, as `vejas.caller`, and a
search of the traces finds it.

The runtime reads the file at its start and at every reload: `POST /reload`,
the agents' `vejas_reload`, the control subject's `reload`, and the reload that
follows a write made through the runtime.

- To change a client's key, add the new hash beside the old one, reload, move
  the client, then take the old hash out and reload.
- A client taken out of the file is refused from the reload on.
- A file that is wrong stops the start. At a reload the former list holds and
  the log says why; `POST /reload`, `vejas_reload` and the control subject say
  it in their answer too, as `api_clients`.
- A refusal does not show what may be a key: a client whose name is 32
  hexadecimal digits or more, or does not follow the rule of names (1 to 64
  letters, digits, `.`, `_` or `-`), is given by its place in the file.
- A route that no flow declares is a line of the log, and of
  `vejas-runtime check`.
- `vejas-runtime check` counts a wrong file as refused, and ends with 1.

The file needs `VEJAS_TOKEN`, and does not go with the public mode.

## Mixing them

A common shape: `POST /api/orders` (sync) validates and answers `201` with
an id, and emits `vx.orders.accepted` — everything downstream (ERP sync,
notifications) rides the async pipeline with its delivery guarantees. You
choose the boundary per flow, and can move it later without changing
infrastructure.
