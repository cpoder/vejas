# ADR-0049: the clients of the API flows have a key each

Status: Accepted. Date: 2026-12-31.

## Context

`/api/…` knows two credentials: the read token, for a `GET` flow that writes
nothing, and `VEJAS_TOKEN`, for every other flow. A client that posts an order
must then hold `VEJAS_TOKEN`, which also writes flows, sets secrets and
reloads. And the trace of a run does not say who asked.

## Decision

1. **`VEJAS_API_CLIENTS_FILE`, optional**, a JSON file that names each client
   with `keys` and `routes`:

   ```json
   {
     "crm":     {"keys": ["<sha256 of the key>"], "routes": ["GET /orders/*", "POST /orders"]},
     "shop-eu": {"keys": ["<sha256 of the key>"], "routes": ["POST /orders"]}
   }
   ```

2. **The file holds the SHA-256 of each key, never a key.** A key is drawn at
   random: one chosen by hand can be found from its hash. Two hashes serve
   while a client changes its key.
3. **A route** is the verb and the path as the flow declares them, or a path
   that ends with `/*`, for every declared path that begins with what is before
   the star. It is compared with the flow's declared route, not with the path
   sent.
4. **With the file, `/api/…` asks everybody for a credential**: a client's key,
   or `VEJAS_TOKEN` (every flow), or the read token or the approval token (a
   `GET` flow that writes nothing). No known credential is a 401 with
   `WWW-Authenticate: Bearer realm="vejas-api"`, the same whether the route
   exists or not. A client on a route that is not its own is a 403 that names
   the route as declared.
5. **A client's key opens `/api/…` and nothing else.**
   `GET /api/openapi.json` gives it its own routes.
6. **Who called** is in the span of the run, `vejas.caller`, and in the flow's
   `request.caller`, null for another credential. No key and no hash is in a
   log, a trace or an answer.
7. **The file is read at the start and at every reload**, by whatever way it
   comes: `POST /reload`, the agents' `vejas_reload`, the control subject's
   `reload`, and the reload that follows a write made through the runtime. A
   wrong file refuses the start. At a reload the former list holds and the log
   says why; the three ways of asking for a reload answer it too, as
   `api_clients`. `vejas-runtime check` counts a wrong file as refused. The file
   needs `VEJAS_TOKEN` and does not go with the public mode.
8. **A route that no flow declares** is a line of the log, never a refusal:
   flows come and go.
9. **What may be a key is not shown.** A refusal names the client, or gives its
   place in the file when its name is 32 hexadecimal digits or more, or does not
   follow the rule of names. An unknown field is shown only when it is 1 to 20
   letters or `_`. A field written twice in one client is refused.

## Consequences

- A client holds a credential that calls its routes and does nothing else.
- Each client has a shared secret to keep and to change. There are no users or
  roles, no quota for each client, and `http-in` keeps its own check of who
  sends (`SIGNATURE`).
- A change of the file takes a reload on each instance.
- A client known by a token of an identity provider has the same list of routes
  (ADR-0051).

## Alternatives considered

- **Roles in a proxy in front.** It knows the path sent, not the route a flow
  declares, and the trace would not say who asked.
- **The keys themselves in the file.** Whoever reads the file or its backup
  would hold every key.
