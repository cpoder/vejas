# ADR-0050: the runtime serves TLS from a certificate and its key

Status: Accepted. Date: 2026-12-31.

## Context

The panel, the API and `/mcp` carry tokens. With a proxy in front they go out
under TLS, and `examples/protected` stays the way for a public address: names,
a certificate that is obtained and renewed by itself. A runtime on one machine
of a plant or an office has no proxy. Two files, a certificate and its key,
are enough there. rustls 0.23 with ring and `rustls-pki-types` are in the
binary already, so TLS adds no crate.

## Decision

1. **`VEJAS_TLS_CERT_FILE` and `VEJAS_TLS_KEY_FILE`, both or neither.** With
   them the listener of `VEJAS_HTTP_ADDR` speaks TLS 1.2 and 1.3 and nothing
   else. Without them it speaks in clear.
2. **A start that cannot hold is refused** with a sentence that names the
   setting and the file and prints nothing that the file holds: one of the two
   alone, an empty value, a file that cannot be read, holds no certificate, no
   key or several keys, or a pair that does not match.
3. **A request in clear on that port is answered 400** and the connection
   closes. No redirect: what was sent went out in clear.
4. **The limits of the listener hold over TLS.** The connection's clock
   holds the socket under the TLS stream. The handshake counts in the time of
   the first head, and none of it happens in the thread that accepts.
5. **A renewed certificate is taken with no restart.** The files are read
   again once a minute and at each reload. A pair that matches replaces the
   whole TLS configuration, so no session resumes across a change. Otherwise
   the former one stays, and the log says why at the second look.
6. **`VEJAS_TLS_CLIENT_CA_FILE`**, beside the two: every client presents a
   certificate that one of these authorities signed. It says who may connect;
   the tokens say what they may do. A refused client is logged, one line a
   minute at most.

## Consequences

- A certificate comes from an authority, `certbot` or a proxy: no ACME.
- No second port in clear, no HTTP/2, no revocation lists.
- The ports of `http-in` sources stay in clear.
- With client certificates, a health probe needs one too.
- Nothing warns before a certificate ends.
- The vendored `tiny_http` takes rustls 0.23.

## Alternatives considered

- A proxy only: two processes to run on a machine that needs one.
- A redirect from a port in clear: a second listener, and the first request
  still goes out in clear.
