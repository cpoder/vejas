//! http-in: the webhook source. POST /ingest/<suffix> publishes the body on
//! vx.<suffix>, signed or not (ADR-0037).

use crate::connectors::manifest::Rule;
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::thread;
use std::time::{Duration, Instant};

use serde_json::{Value, json};
use vejas_connector::clock::epoch_secs;
use vejas_connector::{publish_with, subject, Host, RUNNING};

use std::sync::LazyLock;
use vejas_connector::settings::{joined, setting, whole, Kind as Takes, Setting};
use crate::signature::SIGNATURE;
use crate::bus;
use crate::connectors::slot::Slot;
use crate::connectors::{Ctx, Driver};
use crate::metrics::Kind;
use crate::trace;

pub(super) struct HttpIn;
static HTTP_IN: LazyLock<Vec<Setting>> = LazyLock::new(|| {
    let own = [
        whole("PORT", 1, 65_535, 8787, "the port it listens on"),
        whole("MAX_CONNECTIONS", 1, 65_535, 512, "past it, a 503, or a closed connection when many ask at once"),
        setting(
            "ALLOW",
            Takes::Texts,
            "the subject suffixes a request may publish to, each with what is under it; unset, any; [] allows none",
        ),
        setting(
            "API_HEADERS",
            Takes::Texts,
            "request headers that go on the bus beside accept, content-type, idempotency-key, user-agent, \
             x-correlation-id and x-request-id, never one whose name reads as a credential",
        ),
    ];
    joined(&[&own, SIGNATURE])
});

pub(super) const RULES: &[Rule] = &[Rule {
    reads: &["SIGNATURE", "SIGNING_SECRET", "SIGNATURE_HEADER", "SIGNATURE_ENCODING", "SIGNATURE_PREFIX", "SIGNATURE_TOLERANCE_SECS"],
    of: |config| crate::signature::Verifier::from_config(config).map(drop),
}];

impl Driver for HttpIn {
    fn kind(&self) -> &'static str {
        "source:webhook"
    }
    fn about(&self) -> &'static str {
        "HTTP webhook: POST /ingest/<suffix> publishes the JSON body on vx.<suffix>. Without SIGNATURE the port is unauthenticated."
    }
    fn settings(&self) -> &'static [Setting] {
        &HTTP_IN
    }
    fn run(&self, ctx: &Ctx) -> Result<(), String> {
        let port = ctx.config.whole("PORT")? as u16;
        // One OS thread per connection on an unauthenticated port: bounded, so a
        // burst costs a 503 rather than the thread budget of the whole runtime.
        let max_connections = ctx.config.whole("MAX_CONNECTIONS")? as usize;
        let open = Arc::new(AtomicUsize::new(0));
        let mut refused = 0u64;
        let js = ctx.jetstream()?;
        // Optional ALLOW: the subjects this unauthenticated surface may publish to.
        // Absent = any suffix (compat); set = only these (defence in depth, ADR-0029
        // R7 F2 — recommended when the port is reachable by anyone but the operator).
        let allow = Arc::new(ctx.config.texts("ALLOW"));
        // Optional SIGNATURE (ADR-0037): each request must carry its sender's
        // signature. A manifest that asks for one the runtime cannot check stops
        // here, before the port opens.
        let signature: Option<Arc<crate::signature::Verifier>> =
            crate::signature::Verifier::from_config(&ctx.config)?.map(Arc::new);
        // The request headers that go on the bus with the body (ADR-0042, point
        // 4): those an `api` flow is given unasked, and those API_HEADERS names,
        // never one whose name reads as a credential.
        let wanted = Arc::new(ctx.config.texts("API_HEADERS").unwrap_or_default());
        let listener = TcpListener::bind(("0.0.0.0", port)).map_err(|e| e.to_string())?;
        listener.set_nonblocking(true).ok();
        ctx.host.works(&ctx.name);
        eprintln!(
            "[{}] http-in on :{port}, publishing under {}.*{}{}",
            ctx.name,
            ctx.subj_root,
            allow.as_ref().as_ref().map(|allow| format!(" (ALLOW {allow:?})")).unwrap_or_default(),
            signature
                .as_ref()
                .map(|v| format!(", {} signature required", v.scheme()))
                .unwrap_or_default()
        );
        for s in listener.incoming() {
            if !ctx.alive() {
                break;
            }
            match s {
                Ok(mut sock) => {
                    let Some(slot) = Slot::try_take(&open, max_connections) else {
                        note_refused(&ctx.name, &mut refused, format_args!("MAX_CONNECTIONS is {max_connections}"));
                        refuse(sock);
                        continue;
                    };
                    let js = js.clone();
                    let root = ctx.subj_root.clone();
                    let name = ctx.name.clone();
                    let allow = allow.clone();
                    let signature = signature.clone();
                    let wanted = wanted.clone();
                    let host = ctx.host.clone();
                    let running = ctx.running.clone();
                    // `thread::spawn` panics when the OS has no thread to give (a
                    // pids limit, memory), which here killed the connector and left
                    // it reported as running. The closure drops with the error,
                    // which closes this one connection and frees its slot.
                    let spawned = thread::Builder::new().name(format!("{name}:conn")).spawn(
                        move || {
                            let _slot = slot;
                            // `Ctx::alive`, for a thread that may outlive the run
                            let alive = || running.load(Ordering::SeqCst) && RUNNING.load(Ordering::SeqCst);
                            handle_http_in(&*host, &name, &mut sock, &js, &root, allow.as_deref(), signature.as_deref(), &wanted, &alive)
                        },
                    );
                    if let Err(e) = spawned {
                        note_refused(&ctx.name, &mut refused, e);
                        thread::sleep(Duration::from_millis(20));
                    }
                }
                Err(ref e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                    // Poll responsively (stop is re-checked each turn) without a
                    // busy spin; keep-alive connections (below) reuse a socket, so
                    // this only bounds NEW-connection accept latency.
                    thread::sleep(Duration::from_millis(5));
                }
                // No file descriptor left, mostly: the connection waits in the
                // backlog, and accept would fail again at once.
                Err(e) => {
                    note_refused(&ctx.name, &mut refused, format_args!("accept: {e}"));
                    thread::sleep(Duration::from_millis(100));
                }
            }
        }
        Ok(())
    }
}

/// A request suffix is permitted if it exactly matches an ALLOW entry or sits
/// under it as a subject-segment prefix (entry "shop" allows "shop.orders").
fn suffix_allowed(suffix: &str, allow: &[String]) -> bool {
    allow
        .iter()
        .any(|e| suffix == e || suffix.starts_with(&format!("{e}.")))
}

/// Count a connection that is not served, and say it at the first, the second,
/// the fourth and so on.
fn note_refused(name: &str, refused: &mut u64, why: impl std::fmt::Display) {
    crate::metrics::inc_rejected(name);
    *refused += 1;
    if refused.is_power_of_two() {
        eprintln!("[{name}] {refused} connection(s) refused so far: {why}");
    }
}

/// Past the bound: tell the client, without a thread, then close.
fn refuse(mut sock: TcpStream) {
    sock.set_write_timeout(Some(Duration::from_millis(200))).ok();
    let _ = sock.write_all(
        b"HTTP/1.1 503 Service Unavailable\r\nRetry-After: 1\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
    );
}

/// How long one request may take to arrive. The 5 s read timeout restarts on
/// every byte, so without this a client trickling bytes keeps its slot for good.
const REQUEST_READ_LIMIT: Duration = Duration::from_secs(30);

/// The largest request `http-in` takes, head and body: past it, 413 and the
/// connection closes, rather than a body cut short that would fail its JSON or
/// its signature with a reason that is not the real one.
const MAX_REQUEST_BYTES: usize = 1_048_576;

#[allow(clippy::too_many_arguments)]
fn handle_http_in(
    host: &dyn Host,
    name: &str,
    sock: &mut std::net::TcpStream,
    js: &bus::JetStream,
    subj_root: &str,
    allow: Option<&[String]>,
    signature: Option<&crate::signature::Verifier>,
    wanted: &[String],
    alive: &dyn Fn() -> bool,
) {
    // TCP_NODELAY: without it, the small response write + the client's delayed
    // ACK collide with Nagle for a ~40ms stall on every keep-alive request.
    sock.set_nodelay(true).ok();
    // The 5s read timeout doubles as the keep-alive idle-session end.
    sock.set_read_timeout(Some(Duration::from_secs(5))).ok();
    // Keep-alive: serve successive requests on the same socket (HTTP/1.1) until
    // the client closes or idles out — so a keep-alive client reuses one socket
    // instead of reconnecting per request. Each iteration reads its OWN request
    // (and its own Content-Length).
    loop {
        let mut buf = Vec::new();
        let mut tmp = [0u8; 4096];
        let mut header_end = None;
        let mut framing = Framing::Unframed;
        let mut eof = false;
        let deadline = Instant::now() + REQUEST_READ_LIMIT;
        loop {
            if Instant::now() >= deadline {
                eof = true;
                break;
            }
            match sock.read(&mut tmp) {
                Ok(0) => {
                    eof = true;
                    break;
                }
                Ok(n) => {
                    buf.extend_from_slice(&tmp[..n]);
                    if header_end.is_none() {
                        // Only the bytes just read, and the three before them, can
                        // complete the blank line that ends the head.
                        let from = buf.len().saturating_sub(n + 3);
                        if let Some(pos) = buf[from..].windows(4).position(|w| w == b"\r\n\r\n") {
                            let he = from + pos + 4;
                            header_end = Some(he);
                            framing = Framing::of(&String::from_utf8_lossy(&buf[..he]));
                        }
                    }
                    if let Some(he) = header_end {
                        // A request declared past the bound is not read any further,
                        // and one whose length is not known is taken as it came.
                        let Framing::Length(len) = framing else { break };
                        let end = he.saturating_add(len);
                        if buf.len() >= end || end > MAX_REQUEST_BYTES {
                            break;
                        }
                    }
                    if buf.len() > MAX_REQUEST_BYTES {
                        break;
                    }
                }
                Err(_) => {
                    eof = true;
                    break;
                }
            }
        }
        let Some(he) = header_end else {
            break; // no complete request (client closed or idled out)
        };
        // The head is decoded on its own: an index into the lossy text of the
        // whole buffer could fall inside a character.
        let head = String::from_utf8_lossy(&buf[..he]);
        // Saturating: a forged Content-Length must not wrap. Without a length no
        // body is read.
        let end = match framing {
            Framing::Length(len) => he.saturating_add(len),
            Framing::Unframed | Framing::Chunked | Framing::BadLength => he,
        };
        let too_big = end > MAX_REQUEST_BYTES;
        // The client stopped, or took too long, before the body was whole.
        let short = !too_big && buf.len() < end;
        let mut parts = head.split("\r\n").next().unwrap_or("").split(' ');
        let method = parts.next().unwrap_or("");
        // A query is no part of the subject, and nothing here reads one.
        let path = parts.next().unwrap_or("").split('?').next().unwrap_or("");
        let ingest = method == "POST" && path.starts_with("/ingest/");
        let readiness = (method == "GET" || method == "HEAD") && path == "/readyz";
        // The run that opened this connection is over: its ALLOW and SIGNATURE
        // may not be the ones of now, so nothing more is taken with them.
        let stopped = !alive();
        // Where this request ends on the wire is not known, or not all of it was
        // read: what follows is not a next request, and the connection closes.
        let close = stopped
            || too_big
            || short
            || matches!(framing, Framing::Chunked | Framing::BadLength)
            || (ingest && framing == Framing::Unframed);
        let (code, json): (&str, String) = {
            // The body is what Content-Length says: a signature covers those
            // bytes, and nothing read past them.
            let body = &buf[he..end.min(buf.len())];
            if short {
                let why = format!("the body stopped at {} of {} bytes", buf.len() - he, end - he);
                ("408 Request Timeout", error(why))
            } else if stopped {
                ("503 Service Unavailable", error("http-in is stopping: send it again"))
            } else if method == "GET" && path == "/healthz" {
                ("200 OK", json!({ "ok": true }).to_string())
            } else if readiness {
                match crate::ready::not_ready() {
                    None => ("200 OK", json!({ "ok": true }).to_string()),
                    Some(why) => ("503 Service Unavailable", error(format!("not ready: {why}"))),
                }
            } else if !ingest {
                ("404 Not Found", error("POST /ingest/<subject-suffix>"))
            } else if framing == Framing::Chunked {
                ("411 Length Required", error("send the body with a Content-Length: a chunked body is not read here"))
            } else if framing == Framing::Unframed {
                ("411 Length Required", error("send the body with a Content-Length"))
            } else if framing == Framing::BadLength {
                ("400 Bad Request", error("Content-Length is not one number"))
            } else if too_big {
                (
                    "413 Payload Too Large",
                    error(format!("a request is at most {MAX_REQUEST_BYTES} bytes, head and body")),
                )
            } else if let Some((verifier, refusal)) = signature.and_then(|v| {
                // Before anything else is read from the request, so a caller without
                // the secret learns nothing of the subjects ALLOW lets through.
                v.check(|name| header_value(&head, name), body, epoch_secs())
                    .err()
                    .map(|refusal| (v, refusal))
            }) {
                let refused = verifier.note_refusal();
                crate::metrics::inc_signature_failure(name, refusal.reason());
                if refused.is_power_of_two() {
                    eprintln!(
                        "[{name}] {refused} request(s) refused so far for their signature, the last because {refusal}"
                    );
                }
                ("401 Unauthorized", error(format!("signature: {refusal}")))
            } else {
                let suffix = path.trim_start_matches("/ingest/").trim_matches('/');
                if suffix.is_empty() {
                    ("400 Bad Request", error("missing subject suffix"))
                } else if let Err(e) = subject::own(subj_root, &format!("{subj_root}.{suffix}")) {
                    ("400 Bad Request", error(e))
                } else {
                    match serde_json::from_slice::<Value>(body) {
                        Err(_) => ("400 Bad Request", error("body must be JSON")),
                        // ALLOW set: this unauthenticated surface may only publish to the
                        // declared subjects (defence in depth — without ALLOW a caller can
                        // inject any vx.* event, a SINK subject included; ADR-0029 R7 F2).
                        Ok(_) if allow.is_some_and(|allow| !suffix_allowed(suffix, allow)) => (
                            "403 Forbidden",
                            error(format!("subject {suffix:?} not permitted by ALLOW")),
                        ),
                        Ok(event) => match signature.and_then(|v| v.handshake(&event)) {
                            // A sender checking this URL before it sends events to it:
                            // its challenge goes back, and nothing is published.
                            Some(answer) => ("200 OK", answer),
                            None => {
                                let subject = format!("{subj_root}.{suffix}");
                                // A caller that traces sends its context; the event's trace
                                // then starts in the caller's (ADR-0034). One the
                                // caller did not sample is sampled as this runtime
                                // samples: its record is not the caller's to choose.
                                let incoming = header_value(&head, trace::TRACEPARENT)
                                    .and_then(|tp| trace::Context::parse(tp, header_value(&head, trace::TRACESTATE)))
                                    .map(|caller| if caller.sampled { caller } else { caller.sampled_here() });
                                let mut envelope = request_envelope(&head, wanted);
                                // The request's headers give way to its body, as the trace
                                // does: a body that fits the bus alone goes without them,
                                // and the log says so once. One that does not fit alone
                                // is refused for good: no later try changes it.
                                if !envelope.is_empty() && !js.fits(body.len(), &envelope) {
                                    if !HEADERS_GAVE_WAY.swap(true, Ordering::Relaxed) {
                                        eprintln!(
                                            "[{name}] a request's headers did not fit on the bus with its body ({} bytes at most): its body went without them, here and on such requests from now on",
                                            js.max_payload()
                                        );
                                    }
                                    envelope = vejas_connector::Envelope::default();
                                }
                                if !js.fits(body.len(), &envelope) {
                                    (
                                        "413 Payload Too Large",
                                        error(format!(
                                            "the event is {} bytes, more than the bus takes ({} bytes at most)",
                                            body.len(),
                                            js.max_payload()
                                        )),
                                    )
                                } else {
                                match publish_with(host, name, js, &subject, body, incoming, Kind::Server, &envelope) {
                                    (hop, Ok(_)) => (
                                        "202 Accepted",
                                        json!({ "published": subject, "trace_id": hop.trace_hex() }).to_string(),
                                    ),
                                    // The bus did not confirm the event: the sender keeps
                                    // it and sends it again, as a 503 says.
                                    (_, Err(e)) => (
                                        "503 Service Unavailable",
                                        error(format!("the bus did not confirm the event ({e}): send it again")),
                                    ),
                                }
                                }
                            }
                        },
                    }
                }
            }
        };
        // the caller's fault: counted, and no failure of the unit
        if code.starts_with('4') {
            crate::metrics::inc_refused(name, &code[..3]);
        }
        // One buffer, one write: with TCP_NODELAY `write!` puts each piece of the
        // format string in a segment of its own.
        let response = format!(
            "HTTP/1.1 {code}\r\n{}{}Content-Type: application/json\r\nContent-Length: {}\r\nConnection: {}\r\n\r\n{}",
            if stopped && !short { "Retry-After: 1\r\n" } else { "" },
            if readiness { "Cache-Control: no-store\r\n" } else { "" },
            json.len(),
            if close { "close" } else { "keep-alive" },
            // a HEAD is answered with the head alone
            if method == "HEAD" { "" } else { &json }
        );
        let _ = sock.write_all(response.as_bytes());
        if close {
            // The rest of the request may still be on its way, and it is not a
            // next request.
            linger_close(sock);
            break;
        }
        if eof {
            break; // client sent its last request, then closed
        }
    }
}

/// The body of an answer that says why.
fn error(why: impl std::fmt::Display) -> String {
    json!({ "error": why.to_string() }).to_string()
}

/// Close after an answer the client may still be sending into: the write side
/// first, then what keeps coming is read and dropped for at most two seconds.
/// Closed at once, the socket would answer the unread bytes with a reset, and
/// the client could lose the answer before it reads it.
fn linger_close(sock: &mut TcpStream) {
    let _ = sock.shutdown(std::net::Shutdown::Write);
    sock.set_read_timeout(Some(Duration::from_millis(200))).ok();
    let deadline = Instant::now() + Duration::from_secs(2);
    let mut dropped = [0u8; 8192];
    while Instant::now() < deadline {
        match sock.read(&mut dropped) {
            Ok(0) | Err(_) => break,
            Ok(_) => {}
        }
    }
}

/// Whether a request's headers gave way to its body yet: the log says it once.
static HEADERS_GAVE_WAY: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);

/// The request headers that go on the bus with its body (ADR-0042, point 4),
/// as an `api` flow would be given them (ADR-0039): in lower case, a repeat
/// joined with ", ", none whose name reads as a credential. They are the
/// request's, not a flow's (`implicit`): a flow reads them in
/// `envelope.headers`, and no sink sends them on unless a flow sets them on
/// an emit, so that a relay from http-in to a sink sends what it did before.
fn request_envelope(head: &str, wanted: &[String]) -> vejas_connector::Envelope {
    let sent: Vec<(String, String)> = head
        .split("\r\n")
        .skip(1)
        .filter_map(|line| {
            let (k, v) = line.split_once(':')?;
            Some((k.trim().to_string(), v.trim().to_string()))
        })
        .collect();
    let (given, _) = crate::request_headers(&sent, wanted);
    let headers = given
        .as_object()
        .map(|o| {
            o.iter()
                .filter_map(|(n, v)| {
                    // a repeat joined with an empty value ends with a space
                    let v = v.as_str()?.trim();
                    vejas_connector::envelope::check_header(n, v).is_ok().then(|| (n.clone(), v.to_string()))
                })
                .collect()
        })
        .unwrap_or_default();
    vejas_connector::Envelope { headers, implicit: true, ..Default::default() }
}

/// A request header's value, its name matched without regard to case.
fn header_value<'a>(head: &'a str, name: &str) -> Option<&'a str> {
    head.split("\r\n").skip(1).find_map(|line| {
        let (k, v) = line.split_once(':')?;
        k.trim().eq_ignore_ascii_case(name).then(|| v.trim())
    })
}

/// Where a request's body ends, as its head says.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Framing {
    /// `Content-Length`: the body is that many bytes. Digits past what a `usize`
    /// holds count as the largest length, which is too large, not malformed.
    Length(usize),
    /// Neither `Content-Length` nor `Transfer-Encoding`: the request has no
    /// body (RFC 9112, 6.3). `POST /ingest/…` asks for a length.
    Unframed,
    /// A `Transfer-Encoding`: a chunked body is not read here.
    Chunked,
    /// A `Content-Length` that is not one number, or two that differ.
    BadLength,
}

impl Framing {
    fn of(head: &str) -> Framing {
        let mut length = None;
        for line in head.split("\r\n").skip(1) {
            let Some((name, value)) = line.split_once(':') else { continue };
            let name = name.trim();
            if name.eq_ignore_ascii_case("transfer-encoding") {
                return Framing::Chunked;
            }
            if !name.eq_ignore_ascii_case("content-length") {
                continue;
            }
            // Sent twice, or as a list, it must still say one number (RFC 9110, 8.6).
            for item in value.split(',').map(str::trim) {
                if item.is_empty() || !item.bytes().all(|b| b.is_ascii_digit()) {
                    return Framing::BadLength;
                }
                let len = item.parse::<usize>().unwrap_or(usize::MAX);
                if length.is_some_and(|known| known != len) {
                    return Framing::BadLength;
                }
                length = Some(len);
            }
        }
        length.map_or(Framing::Unframed, Framing::Length)
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use std::process::Child;
    use std::sync::atomic::AtomicBool;

    #[test]
    fn the_request_headers_a_flow_reads_go_on_the_bus() {
        let head = "POST /ingest/a HTTP/1.1\r\nHost: x\r\nContent-Type: application/json\r\nX-Correlation-Id: c-1\r\n\
                    Authorization: Bearer s3cr3t\r\nX-Tenant: t1\r\nX-Api-Key: k\r\n\r\n";
        let wanted = vec!["X-Tenant".to_string(), "X-Api-Key".to_string()];
        let envelope = super::request_envelope(head, &wanted);
        assert_eq!(
            envelope.headers,
            vec![
                ("content-type".to_string(), "application/json".to_string()),
                ("x-correlation-id".into(), "c-1".into()),
                ("x-tenant".into(), "t1".into()),
            ]
        );
        assert!(super::request_envelope(head, &[]).headers.iter().all(|(n, _)| n != "x-tenant"));
        // the request's, not a flow's: no sink sends them on (ADR-0042)
        assert!(envelope.implicit);
        let all = vejas_connector::Carries::ALL;
        assert!(envelope.sent_by(all).is_empty() && envelope.not_carried(vejas_connector::Carries::NOTHING).is_empty());
    }

    #[test]
    fn a_request_header_is_found_whatever_its_case() {
        let head = "POST /ingest/orders HTTP/1.1\r\nHost: x\r\nTraceParent:  00-ab  \r\nContent-Length: 2\r\n\r\n";
        assert_eq!(header_value(head, "traceparent"), Some("00-ab"));
        assert_eq!(header_value(head, "content-length"), Some("2"));
        assert_eq!(header_value(head, "tracestate"), None);
        // The request line is not a header, whatever it holds.
        assert_eq!(header_value("GET /a:b HTTP/1.1\r\n\r\n", "get /a"), None);
    }

    #[test]
    fn http_in_allow_matching() {
        let allow = vec!["shop.orders".to_string(), "helpdesk".to_string()];
        assert!(suffix_allowed("shop.orders", &allow)); // exact
        assert!(suffix_allowed("shop.orders.eu", &allow)); // segment prefix
        assert!(suffix_allowed("helpdesk.tickets", &allow)); // segment prefix
        assert!(!suffix_allowed("slack.out", &allow)); // the F2 sink-injection case
        assert!(!suffix_allowed("shop", &allow)); // a prefix of an entry is NOT under it
        assert!(!suffix_allowed("shop.ordersX", &allow)); // segment boundary respected
    }

    #[test]
    fn a_body_ends_where_its_head_says() {
        let head = |lines: &str| format!("POST /ingest/a HTTP/1.1\r\nHost: h\r\n{lines}\r\n");
        assert_eq!(Framing::of(&head("Content-Length: 7\r\n")), Framing::Length(7));
        assert_eq!(Framing::of(&head("content-length:007\r\n")), Framing::Length(7));
        // Sent twice, or as a list, the same number is one length.
        assert_eq!(Framing::of(&head("Content-Length: 5\r\nContent-Length: 5\r\n")), Framing::Length(5));
        assert_eq!(Framing::of(&head("Content-Length: 5, 5\r\n")), Framing::Length(5));
        assert_eq!(Framing::of(&head("Content-Length: 5, 6\r\n")), Framing::BadLength);
        assert_eq!(Framing::of(&head("Content-Length: 5\r\nContent-Length: 6\r\n")), Framing::BadLength);
        for bad in ["abc", "", "+5", "-1", "5 5", "0x10", "1e3"] {
            assert_eq!(Framing::of(&head(&format!("Content-Length: {bad}\r\n"))), Framing::BadLength, "{bad:?}");
        }
        // Digits a usize cannot hold: too large, which the bound refuses.
        assert_eq!(
            Framing::of(&head("Content-Length: 18446744073709551616\r\n")),
            Framing::Length(usize::MAX)
        );
        assert_eq!(Framing::of(&head("Transfer-Encoding: chunked\r\n")), Framing::Chunked);
        assert_eq!(
            Framing::of(&head("Content-Length: 5\r\nTransfer-Encoding: chunked\r\n")),
            Framing::Chunked
        );
        assert_eq!(Framing::of(&head("")), Framing::Unframed);
        // The request line is not a header, whatever it holds.
        assert_eq!(Framing::of("POST /content-length:5 HTTP/1.1\r\n\r\n"), Framing::Unframed);
    }

    /// A `nats-server` of the test's own, on a port that it chooses, with the
    /// stream of `vx.>`: what is on it is what `http-in` published. The tests
    /// that need one are ignored by default:
    /// `cargo test http_in::tests -- --ignored`.
    struct Server {
        child: Child,
        store: std::path::PathBuf,
        js: bus::JetStream,
    }

    impl Server {
        fn start() -> Server {
            static STARTED: AtomicUsize = AtomicUsize::new(0);
            let nth = STARTED.fetch_add(1, Ordering::Relaxed);
            let store = std::env::temp_dir().join(format!("vejas-http-in-{}-{nth}", std::process::id()));
            let (child, port) = crate::flows::hold::tests::nats_server(&store, &[]);
            let js = bus::connect(&format!("nats://127.0.0.1:{port}")).unwrap().jetstream();
            js.add_stream(&bus::StreamConfig::bus("T", "vx")).unwrap();
            Server { child, store, js }
        }

        fn published(&self) -> u64 {
            self.js.stream_state("T").unwrap().messages
        }

        /// The client's end of a connection that `handle_http_in` serves.
        fn connection(&self, allow: &[&str], signature: Option<crate::signature::Verifier>) -> TcpStream {
            self.connection_of(allow, signature, Arc::new(AtomicBool::new(true)))
        }

        /// The same, for a run that goes on while `running` says so.
        fn connection_of(
            &self,
            allow: &[&str],
            signature: Option<crate::signature::Verifier>,
            running: Arc<AtomicBool>,
        ) -> TcpStream {
            let listener = TcpListener::bind("127.0.0.1:0").unwrap();
            let client = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
            client.set_read_timeout(Some(Duration::from_secs(20))).unwrap();
            let (mut served, _) = listener.accept().unwrap();
            let js = self.js.clone();
            let allow: Vec<String> = allow.iter().map(|a| a.to_string()).collect();
            thread::spawn(move || {
                let alive = || running.load(Ordering::SeqCst);
                handle_http_in(&Quiet, "connector:t", &mut served, &js, "vx", (!allow.is_empty()).then_some(&allow[..]), signature.as_ref(), &[], &alive)
            });
            client
        }
    }

    impl Drop for Server {
        fn drop(&mut self) {
            let _ = self.child.kill();
            let _ = self.child.wait();
            let _ = std::fs::remove_dir_all(&self.store);
        }
    }

    /// The client's end of a connection that `http-in` serves on `js`.
    pub(crate) fn served(js: &bus::JetStream) -> TcpStream {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let client = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
        client.set_read_timeout(Some(Duration::from_secs(20))).unwrap();
        let (mut sock, _) = listener.accept().unwrap();
        let js = js.clone();
        thread::spawn(move || handle_http_in(&Quiet, "connector:t", &mut sock, &js, "vx", None, None, &[], &|| true));
        client
    }

    /// The status of the answer to a `POST` of `body` to `path`, and its body.
    pub(crate) fn posted(js: &bus::JetStream, path: &str, body: &str) -> (u16, Value) {
        let (head, said) = ask(&mut served(js), &post(path, body));
        (head[9..12].parse().unwrap(), said)
    }

    struct Quiet;
    impl Host for Quiet {
        fn observing(&self) -> bool {
            false
        }
        fn hop(&self, _: vejas_connector::HopEvent<'_>) {}
    }

    fn post(path: &str, body: &str) -> String {
        format!("POST {path} HTTP/1.1\r\nContent-Length: {}\r\n\r\n{body}", body.len())
    }

    /// The next answer on the connection: its head, and its body read as JSON.
    fn answer(client: &mut TcpStream) -> (String, Value) {
        let mut buf = Vec::new();
        let mut byte = [0u8];
        while !buf.ends_with(b"\r\n\r\n") {
            client.read_exact(&mut byte).expect("an answer");
            buf.push(byte[0]);
        }
        let head = String::from_utf8(buf).unwrap();
        let len = header_value(&head, "content-length").unwrap().parse().unwrap();
        let mut body = vec![0; len];
        client.read_exact(&mut body).unwrap();
        (head, serde_json::from_slice(&body).expect("a body in JSON"))
    }

    fn ask(client: &mut TcpStream, request: &str) -> (String, Value) {
        client.write_all(request.as_bytes()).unwrap();
        answer(client)
    }

    fn closed(client: &mut TcpStream) -> bool {
        matches!(client.read(&mut [0u8]), Ok(0))
    }

    #[test]
    #[ignore = "starts a nats-server"]
    fn once_its_run_stops_a_connection_takes_nothing_more() {
        let server = Server::start();
        let stopping = json!({ "error": "http-in is stopping: send it again" });
        let is_503 = |head: &str| {
            head.starts_with("HTTP/1.1 503 ") && head.contains("Retry-After: 1\r\n") && head.contains("Connection: close")
        };
        // a second request, on a connection that served one
        let running = Arc::new(AtomicBool::new(true));
        let mut client = server.connection_of(&[], None, running.clone());
        let (head, _) = ask(&mut client, &post("/ingest/a", "{}"));
        assert!(head.starts_with("HTTP/1.1 202 "), "{head}");
        running.store(false, Ordering::SeqCst);
        let (head, body) = ask(&mut client, &post("/ingest/a", "{}"));
        assert!(is_503(&head), "{head}");
        assert_eq!(body, stopping);
        assert!(closed(&mut client));
        // a request that was being read when the stop came
        let running = Arc::new(AtomicBool::new(true));
        let mut client = server.connection_of(&[], None, running.clone());
        client.write_all(b"POST /ingest/a HTTP/1.1\r\nContent-Length: 2\r\n\r\n{").unwrap();
        running.store(false, Ordering::SeqCst);
        let (head, body) = ask(&mut client, "}");
        assert!(is_503(&head), "{head}");
        assert_eq!(body, stopping);
        assert_eq!(server.published(), 1);
    }

    #[test]
    #[ignore = "starts a nats-server"]
    fn a_body_shorter_than_its_length_is_no_request() {
        let server = Server::start();
        let config = serde_json::from_value(json!({ "SIGNATURE": "token", "SIGNING_SECRET": "s", "SIGNATURE_HEADER": "x-token" })).unwrap();
        let signature = crate::signature::Verifier::from_config(&crate::connectors::Config(config)).unwrap();
        for signature in [None, signature] {
            // cut inside a number, which would read as another one
            let mut client = server.connection(&[], signature);
            client.write_all(b"POST /ingest/a HTTP/1.1\r\nContent-Length: 7\r\n\r\n123").unwrap();
            client.shutdown(std::net::Shutdown::Write).unwrap();
            let (head, body) = answer(&mut client);
            assert!(head.starts_with("HTTP/1.1 408 "), "{head}");
            assert!(head.contains("Connection: close"), "{head}");
            assert_eq!(body, json!({ "error": "the body stopped at 3 of 7 bytes" }));
        }
        assert_eq!(server.published(), 0);
    }

    #[test]
    #[ignore = "starts a nats-server"]
    fn an_ingest_without_a_length_is_411() {
        let server = Server::start();
        // a request with no body needs none, and the connection goes on
        let mut client = server.connection(&[], None);
        for _ in 0..2 {
            let (head, body) = ask(&mut client, "GET /healthz HTTP/1.1\r\n\r\n");
            assert!(head.starts_with("HTTP/1.1 200 ") && head.contains("Connection: keep-alive"), "{head}");
            assert_eq!(body, json!({ "ok": true }));
        }
        let (head, body) = ask(&mut client, "POST /ingest/a HTTP/1.1\r\n\r\n{\"n\":1}");
        assert!(head.starts_with("HTTP/1.1 411 ") && head.contains("Connection: close"), "{head}");
        assert_eq!(body, json!({ "error": "send the body with a Content-Length" }));
        assert!(closed(&mut client));
        assert_eq!(server.published(), 0);
    }

    #[test]
    #[ignore = "starts a nats-server"]
    fn a_query_is_no_part_of_the_subject() {
        let server = Server::start();
        let mut client = server.connection(&["shop"], None);
        for path in ["/ingest/shop.orders?source=x", "/ingest/shop.orders/?a=1?b=2"] {
            let (head, body) = ask(&mut client, &post(path, "{}"));
            assert!(head.starts_with("HTTP/1.1 202 "), "{head}");
            assert_eq!(body["published"], "vx.shop.orders");
        }
        assert_eq!(server.published(), 2);
    }

    #[test]
    #[ignore = "starts a nats-server"]
    fn every_answer_is_json_whatever_the_path_holds() {
        let server = Server::start();
        let mut client = server.connection(&["a\"b"], None);
        let (head, body) = ask(&mut client, &post("/ingest/a\"b", "{}"));
        assert!(head.starts_with("HTTP/1.1 202 "), "{head}");
        assert_eq!(body["published"], "vx.a\"b");
        assert_eq!(body["trace_id"].as_str().map(str::len), Some(32));
        let (head, body) = ask(&mut client, &post("/ingest/c\"d\\e", "{}"));
        assert!(head.starts_with("HTTP/1.1 403 "), "{head}");
        assert!(body["error"].as_str().unwrap().contains("not permitted by ALLOW"), "{body}");
        // an empty token is the caller's to correct
        let (head, _) = ask(&mut client, &post("/ingest/a..b", "{}"));
        assert!(head.starts_with("HTTP/1.1 400 "), "{head}");
        assert_eq!(server.published(), 1);
    }
}
