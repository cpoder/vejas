# ADR-0051: a token of an identity provider names a client

Status: Accepted. Date: 2026-12-31.

## Context

A company that has an identity provider (Keycloak, Entra ID, Okta, Auth0 and
others) gives its programs short-lived tokens that the provider signs, and wants
no shared secret to keep and change on each side. ADR-0049 names the clients of
the API flows, their keys and their routes. A client can be known by such a
token too.

## Decision

1. **The same file, `VEJAS_API_CLIENTS_FILE`.** `@tokens`, a name that no client
   can have, says whose tokens are taken: `issuer`, `audience` and `keys`, all
   three. A client has `keys`, `token` or both. `token` names one claim or more,
   each a text, and all must hold; a claim that is a list holds the text when one
   of its items is it. `iss`, `aud`, `exp`, `nbf`, `iat` and `jti` name no
   client. Two clients whose claims are equal, or one a part of the other, are
   refused; otherwise the first of the file that a token satisfies is taken.
2. **What a client may call stays in the file**, never in the token.
3. **A token** (RFC 7519, 8725, 9068) is checked in this order: three parts, 8 KB
   at most (the server's header line leaves 8,169 bytes); `alg` `RS256` or `ES256` and no `crit`; its signature, by the
   provider's key that `kid` names, of the type of that `alg` (RSA of 2048 to
   8192 bits, P-256), or by the only key of that type; `iss` equal to `issuer`;
   `aud` equal to `audience` or a list that holds it; `exp`, required, and `nbf`,
   with 60 s between the clocks; then the client's claims. Nothing of the payload
   is used or said before the signature is verified.
4. **The keys** are a JWK Set, at an `https://` address (`http://` on the
   loopback alone) or in a file. One reading at a time, in a thread of its own:
   5 s once the name is resolved, 1 MB, no redirect, the authorities of every connection (ADR-0052). They
   are read at the start, at each reload, every hour, and for an unknown key
   unless a reading began in the minute before. A failed reading keeps them for a day after the last good
   one.
5. **The runtime starts whether the provider answers or not.** With no key, a
   token is answered 503 with `Retry-After: 10`, and no request waits.
6. **The answers** are those of ADR-0049: 401 before anything is said of the
   route, 403 that names the route for a known client. A token whose signature is
   not verified is told `invalid_token` and nothing more. One that the provider
   did sign is told what is wrong. The log has one line a minute at most for each
   reason, with no token and no claim.
7. **A token opens `/api/…` and nothing else**, as a client's key.
   `request.caller` and `vejas.caller` hold the client's name.

## Why

- One file says who opens what. A right written in a token would be set in
  another system, by other people.
- Two algorithms with public keys: the runtime holds nothing that could sign a
  token.
- The check is a few hundred lines over `ring` and `base64`, which are in the
  binary already: no added crate.

## Consequences

- A client with a token has no secret in the file and none to change on the
  runtime's side.
- The runtime reads an address outside it. While the provider is away, the keys
  read before hold for a day; a runtime started then takes no token.
- A token is good until its `exp`. To stop a client, take it out of the file and
  reload.
- A provider with a private authority has it in the machine's store or in
  `SSL_CERT_FILE` (ADR-0052), or gives its keys as a file.
- A key that the provider takes out is taken until the next reading, an hour
  later when the readings succeed.

## Left out

- A second provider.
- `scope` or roles read as rights, and claims inside claims.
- Introspection and revocation.
- A person's login to the panel.
- HS256, PS256 and EdDSA.
- Claims given to the flow. A list of them named in the file could come later.
