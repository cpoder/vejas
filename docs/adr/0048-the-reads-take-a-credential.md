# ADR-0048: the reads take a credential of their own

Status: Accepted. Date: 2026-12-27.

## Context

With `VEJAS_TOKEN` set, every write asks for it. The reads of the listener
(the panel, `/topology`, `/events`, `/traces`, `/dlq`, `/file` and the others)
show messages and code. A company that runs Vejas beside its SIEM wants them
closed too, without giving every reader the credential that writes.

## Decision

1. **`VEJAS_READ_TOKEN`, optional.** Unset, the reads are open.
2. **Set, every `GET` and `HEAD` asks for a credential**: `Authorization:
   Bearer` with `VEJAS_READ_TOKEN` or `VEJAS_TOKEN` (who writes may read), or
   the approval token in `X-Approval-Token` (who approves sees what they
   approve). Each is compared in constant time.
3. **Closed by default.** One function names what stays open: `/healthz`, an
   orchestrator's probe, and `/` and `/panel`, the page, which holds nothing of
   the workspace. Every other path is closed, `/metrics`,
   `/api/openapi.json`, the `api` flows' reads and a path that does not exist
   among them, and so is a route added later.
4. **It opens reads only.** No write, no `/mcp`, no human route. A read-method
   flow that writes keeps asking for `VEJAS_TOKEN`. In governed mode
   `GET /proposals` keeps its stricter door: `VEJAS_TOKEN` or the approval
   token. The agent's credential opens `/mcp` and nothing else.
5. **The refusal** is a 401 that says what to send, with
   `WWW-Authenticate: Bearer realm="vejas-reads"`. The panel knows it by that
   realm. It asks for the token once, keeps it in the page's memory, never in
   storage, and asks nothing more when the question is closed.
6. **A start that cannot hold is refused**: `VEJAS_READ_TOKEN` set and empty,
   as for `VEJAS_TOKEN`; without `VEJAS_TOKEN`; equal to `VEJAS_TOKEN`, `VEJAS_APPROVAL_TOKEN` or
   `VEJAS_AGENT_TOKEN`; or with the public mode, whose reads are for everybody.
7. **A runtime that listens past loopback** with `VEJAS_TOKEN` and no read
   token says at its start that the reads are open.

## Consequences

- One value for all readers: no users and no roles. A proxy in front of the
  runtime names them (ADR-0030).
- A probe or a scraper of `/metrics` needs the token once it is set.
- The `api` flows' own clients, a credential for each of them, come later.
- The listener speaks HTTP: TLS is the proxy's (ADR-0050 has since let the
  listener serve its own). There is no limit on tries, so
  the token is a long random value.
