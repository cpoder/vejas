# tiny_http 0.12.0, patched for Vejas

This is [tiny_http](https://github.com/tiny-http/tiny-http) 0.12.0 as published
on crates.io (upstream commit `212b1c45852fef2093dc1374875a9393c55eb4b9`), the
last release when it was vendored (2026-11-27). The runtime takes it through
`[patch.crates-io]` in `core/Cargo.toml`. It is MIT OR Apache-2.0, like
upstream: `LICENSE-MIT` and `LICENSE-APACHE` are upstream's, unchanged.

Only `src/`, the licenses and the changelog were copied: no benches, examples,
integration tests or dev-dependencies. The first commit that added this
directory holds the published source unchanged, so `git log -p` on it shows the
patch alone. Every changed place carries a `Vejas patch` comment.

## Why

Upstream 0.12.0 let one request take the runtime down or pin it:

- An unread body was drained on drop with `vec![0; remaining]`, one allocation
  of the whole declared `Content-Length`. `GET /healthz` with
  `Content-Length: 1099511627776` answered, then aborted the process.
- No socket timeout and no thread bound: a client sending one byte at a time
  (slowloris) kept a thread for good, as many times as it opened connections.
- A chunked body had no size bound, and was never drained: what the handler
  left unread was parsed as the next request. The decoder it used
  (chunked_transfer 1.5) read a chunk-size line into memory with no bound and
  no clock: an endless line of `1`s grew memory for as long as it came.
- A connection parsed pipelined requests ahead with no bound while its
  responses waited on one another: one client that pipelined and never read
  filled every handler slot.
- A request line or a header line had no length bound and the headers no count.
- One `accept()` error (`EMFILE`) stopped the accept loop for good, and a
  refused thread panicked it.
- The task pool queued a new connection whenever one of its threads waited,
  even a thread already woken for another connection. Of the connections a
  browser opens at once, some waited with no thread until a connection being
  served closed, at the timeout: the panel's page waited 30 s.

## What changed

- `Limits` (in `ServerConfig`, and `Server::from_listener_with_limits`): the
  largest body (default 8 MiB), one timeout (default 30 s), the connections
  served at once (default 512), how long a request's head may take from its
  first byte (`head_timeout`, default 10 s), how long a connection waits for a
  request (`idle_timeout`, default 15 s) and how long a request body may pause
  (`body_pause_timeout`, default 10 s), all three at most the timeout, and the
  connections served at once from one client address
  (`max_connections_per_address`, default 0: no bound of its own; the runtime
  sets half of `max_connections`).
- `ClientConnection` answers before the body is read, then closes: 413 for a
  declared `Content-Length` past the bound, 400 for one that is not one number
  (or two that differ), for a `Content-Length` or HTTP/1.0 with a
  `Transfer-Encoding`, or for
  a line that ends in a bare LF, 501 for a `Transfer-Encoding` other than
  `chunked` (`identity` before it is allowed), 431 for a line past 8 KiB, more
  than 100 headers or a head past 64 KiB in all, 400 for a request line that is
  not ASCII, begins with a space or a tab or holds a CR, for a header line that
  begins with a space or a tab (no folding), whose name is no token or that
  holds a control character other than a tab, and for a body that ends before
  its `Content-Length`, 408
  for a head that does not
  arrive within the head timeout from its first byte. A connection that sends
  no byte of a request within the idle timeout, once accepted or after an
  answer, closes with no answer. After a 400, 413, 431 or 501 it reads and throws away
  up to 64 KiB, for at most 2 s and until the client pauses 250 ms, so the
  answer is not lost to a reset while the client is still sending.
- A body that ends before its `Content-Length` is an error of kind
  `UnexpectedEof` (`EqualReader`), never a shorter body; a small one, which is
  read before the request is handed over, is answered 400. Each such 400, and
  each 400 for a head, has its line on the log, one of a kind every 10 s.
- `Request::received_at` gives when the request's first byte came. A small
  body is read before the request is handed over, so the handler's own clock
  is later; a flow's `received()` takes this one.
- `Connection: Upgrade` changes nothing: nothing is upgraded, the length or the
  chunks frame the body, and the connection goes on. `Request::upgrade` is not
  used by the runtime.
- Bytes past ASCII in a header's value are read as Latin-1, so `Header::value`
  is a `String`; `Header::from_bytes`, which builds a response's, takes ASCII
  alone, as before.
- One deadline per request (`Clock`, `src/util/refined_tcp_stream.rs`): the
  timeout from the first byte of its head, for the head and the body together.
  Every read from the socket waits at most until then (the socket timeout is set
  to what is left before each read), the body's reads and its drain included, so
  a body never takes more than the timeout. While a body is read, each read
  also waits at most the body's pause bound for its next byte, past which it
  fails with `TimedOut`. Before the first byte, the connection
  waits the idle timeout at most. A socket timeout (`WouldBlock` on Linux) reads as
  `TimedOut`.
- A response may take the timeout, plus one second per 16 KiB that has left
  the socket since it began, up to its flush; each write waits at most the
  timeout. On Linux, what has left is what was written less what the socket
  still holds (`TIOCOUTQ`, through `libc`), the bytes the client has not
  acknowledged: a client that takes nothing in gets the timeout, however much
  the kernel's send buffer took. Elsewhere, what was written counts. A response that could not be written ends the connection. That
  `ioctl` is the crate's one `unsafe` call: the crate denies `unsafe_code`
  (upstream forbade it) and allows it there.
- No request head is read before the previous response on the connection is
  written: a connection has at most one request in flight.
- A chunked body is read by `ChunkedReader` (`src/util/chunked.rs`), in place of
  chunked_transfer's decoder: each line (size and extensions, each trailer) at
  most 4 KiB (a size of at most 16 hex digits past its leading zeros), the trailers 8 KiB, CRLF only, the deadline checked before every
  read, and every wire byte (sizes, extensions, CRLFs, data, trailers) counted
  against the bound plus the drain's 64 KiB grace; the data alone is held to the
  bound.
- Every body read from the socket goes through `BodyGuard`
  (`src/util/body_guard.rs`): at most the bound (past it, the read fails with
  `BodyTooLarge`), within the timeout (past it, `TimedOut`). What the handler
  left unread goes back, as the request drops, to the connection's thread,
  which drains it before it reads the next head: the handler's thread is free
  once it answered. The drain reads into a fixed 8 KiB buffer, within the
  timeout and up to 64 KiB past the bound (so a 413 for a body a little over it
  is not lost to a reset). A body it does not read to its end closes the connection: the next
  request is never read from the middle of a body. `EqualReader` no longer
  drains on its own drop.
- `Request::respond_and_close`: answers, then closes the connection without
  draining. `Request::close_without_response`: closes it unanswered (a dropped
  request answers 500). The runtime answers its 503 with the first on a thread
  of its own, and closes a request that gets no thread with the second, so its
  dispatch loop never writes.
- The socket gets the timeout as its read and write timeout, before the TLS
  handshake. Past `max_connections`, or past `max_connections_per_address` from
  one client address (an IPv6 one counted by its /64, an IPv4-mapped one as its
  IPv4), a new connection is closed as accepted.
- The task pool spawns with `thread::Builder` and drops the connection when the
  OS refuses a thread.
- The accept loop (`src/util/accepting.rs`) ends with the server and nothing
  else. A connection it cannot set up, for want of a descriptor for its second
  handle among others, is closed; an `accept()` error is retried. After either
  it waits, 10 ms at first, twice as long at each failure in a row, 1 s at
  most. What stops the setup of one connection closes that connection alone
  (`catch_unwind`). Each kind of line it logs, a failure or a connection
  closed at a bound, goes to the log at most once every 10 s, with how many
  were not logged since. Its thread is named `http-accept`; when the system
  gives none, the server is not made and says why.
- A connection whose peer address cannot be read is served without one
  (`Request::remote_addr` is `None`).
- A `q` weight that is not a finite number is ignored, as one that does not
  parse is (`parse_header_value`), and the transfer codings are sorted with
  `f32::total_cmp`.
- No `Date` header when the clock is before 1970 or past 9999, the years an
  HTTP date can hold.
- `Header::from_bytes` refuses a name that is no token and a value that holds a
  control character other than a tab. A response with such a header, made
  without it, is sent as an empty 500, and `Request::respond` returns an error.
  With this and the 400s above, the copy has the two fixes of upstream 0.12.2
  (RUSTSEC-2026-0729, RUSTSEC-2026-0730).
- `Request::respond` returns an error, and the connection closes, when writing
  the response stops on an error of its own: the thread answering goes on. An
  HTTPS connection ends when a request is dropped unanswered.
- The crate logs through `log`: the runtime prints its warnings and errors as
  `[vejas] http server: ...`.
- `ByAddress` and `AddressSlot` are public: what is held at once from each
  client address, an IPv6 one counted by its /64. The server counts its
  connections with them, and the runtime its requests in flight.
- The task pool counts a waiting thread as free only when no queued task is
  promised to it (a woken thread counts as waiting until it takes its task),
  and otherwise gives the connection a thread of its own.

A request holds a handler for at most the timeout to read its body, a body
that pauses for the pause bound ending its read sooner, and its response for
the timeout plus its write allowance. The timeout bounds the whole
request, head and body: at 30 s, a body of 8 MiB needs about 280 KB/s.

A request line in HTTP/2.0 or 3.0 is answered 505 through the request itself,
and the connection closes. Upstream wrote the 505 with the writer after the
request's own, while the request lived, so that write waited for good and held
the connection's thread and slot. As a backstop, a response's writer now waits
at most the timeout for the one before it, then fails with `TimedOut`.

## TLS

The `ssl-rustls` feature takes rustls 0.23, after upstream 0.12.2's
`src/ssl/rustls.rs`, the release that module comes from. `SslConfig` holds a
`rustls::ServerConfig` that the caller makes, behind a lock: a connection takes
the one that is there when it is accepted. Its `refused` is told why a rustls
error ended a connection, with the client's address. `ssl-openssl` is as
published.

- `SslConfig::epoch` is raised by the caller when the new configuration no
  longer admits the same clients. A connection accepted before waits for no
  more requests, and one whose head came all the same is answered `421
  Misdirected Request` with `Connection: close`, its body unread; the request
  in hand is served whole. The caller writes the configuration, then raises
  the epoch; an accept reads the epoch, then the configuration.

- The clock above holds the socket under the TLS stream: every read and write,
  the handshake's included, and `TIOCOUTQ` counts the bytes that cross it.
- A new connection's handshake and first head are due within the head timeout
  (the idle timeout if it is shorter), from the accept. Nothing of a handshake
  happens in the accept thread.
- The socket has `TCP_NODELAY`: the first answer would otherwise wait for the
  client's delayed acknowledgement of the session tickets.
- A connection whose first byte is a letter is answered `400`, `this port
  speaks TLS`, in clear, and closes.
- A connection closed by the server says so (`close_notify`), without waiting
  for a client that takes nothing in. One closed by the client without it ends
  as in clear.

## Upgrading

If upstream releases a version with an equivalent fix, drop this directory and
the `[patch.crates-io]` entry, and keep the runtime's tests in
`core/src/tests/http_limits.rs` (`http_limits_tests`), `e2e/http-limits.sh`,
`e2e/http-accept.sh` and `e2e/http-contained.sh` green.
