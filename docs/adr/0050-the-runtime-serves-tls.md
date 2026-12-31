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
   the former one stays, and the log says why at the second look. Open
   connections keep the pair they were opened with.
6. **`VEJAS_TLS_CLIENT_CA_FILE`**, beside the two: every client presents a
   certificate that one of these authorities signed. It says who may connect;
   the tokens say what they may do. A refused client is logged, one line a
   minute at most. No session is resumed, so that every connection is asked
   for its certificate. When the file changes, a connection opened before
   serves no more requests: it closes after the answer it is on, and a request
   that comes on it is answered 421, which a client may send again on a new
   connection whatever its method (RFC 9110, 15.5.20).
7. **The end of the server's certificate is said.** When it ends within 14
   days and the last fifth of its life, has ended or has not begun, the log
   says so at the start, when a new pair is taken and once a day.
   `vejas_tls_certificate_end_timestamp_seconds` gives its end to an alert. Its
   two dates are read by a short walk of its DER, with no added crate.

## Consequences

- A certificate comes from an authority, `certbot` or a proxy: no ACME.
- No second port in clear, no HTTP/2, no revocation lists.
- The ports of `http-in` sources stay in clear.
- With client certificates, a health probe needs one too.
- A client's certificate that ends while its connection is open is served
  until the connection closes.
- With client certificates, every connection pays a full handshake.
- The vendored `tiny_http` takes rustls 0.23.

## Alternatives considered

- A proxy only: two processes to run on a machine that needs one.
- A redirect from a port in clear: a second listener, and the first request
  still goes out in clear.
