use super::*;
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
use rustls_pki_types::pem::PemObject;
use rustls_pki_types::{CertificateDer, PrivateKeyDer};

fn limits(max_body: usize, timeout_ms: u64) -> tiny_http::Limits {
    tiny_http::Limits {
        max_body_bytes: max_body,
        timeout: Some(Duration::from_millis(timeout_ms)),
        max_connections: 64,
        ..tiny_http::Limits::default()
    }
}

/// A server, in clear or over TLS with the test pair.
#[derive(Clone, Copy)]
struct Served {
    addr: SocketAddr,
    tls: bool,
}

/// A connection to one of them: every test of a limit plays with both, by
/// one function (`in_clear_and_over_tls`).
enum Client {
    Clear(TcpStream),
    Tls(Box<rustls::StreamOwned<rustls::ClientConnection, TcpStream>>),
}

fn test_pem(name: &str) -> Vec<u8> {
    std::fs::read(format!("{}/src/tests/tls/{name}", env!("CARGO_MANIFEST_DIR"))).unwrap()
}

fn certificates(name: &str) -> Vec<CertificateDer<'static>> {
    CertificateDer::pem_slice_iter(&test_pem(name)).collect::<Result<_, _>>().unwrap()
}

fn server_config() -> Arc<std::sync::RwLock<Arc<rustls::ServerConfig>>> {
    let config = rustls::ServerConfig::builder_with_provider(Arc::new(rustls::crypto::ring::default_provider()))
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_no_client_auth()
        .with_single_cert(certificates("server.pem"), PrivateKeyDer::from_pem_slice(&test_pem("server-key.pem")).unwrap())
        .unwrap();
    Arc::new(std::sync::RwLock::new(Arc::new(config)))
}

/// The TLS of a client that trusts the test authority.
fn client_tls() -> rustls::ClientConnection {
    let mut roots = rustls::RootCertStore::empty();
    roots.add(certificates("ca.pem").remove(0)).unwrap();
    let config = rustls::ClientConfig::builder_with_provider(Arc::new(rustls::crypto::ring::default_provider()))
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_root_certificates(roots)
        .with_no_client_auth();
    rustls::ClientConnection::new(Arc::new(config), "localhost".try_into().unwrap()).unwrap()
}

impl Client {
    fn sock(&self) -> &TcpStream {
        match self {
            Client::Clear(s) => s,
            Client::Tls(s) => &s.sock,
        }
    }
}

impl Read for Client {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        match self {
            Client::Clear(s) => s.read(buf),
            Client::Tls(s) if s.conn.is_handshaking() => s.read(buf),
            // what the server sent is read whether or not what is left to
            // write can still go, as a socket is read in clear
            Client::Tls(s) => loop {
                match s.conn.reader().read(buf) {
                    Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {}
                    read => return read,
                }
                s.conn.read_tls(&mut s.sock)?;
                s.conn.process_new_packets().map_err(std::io::Error::other)?;
            },
        }
    }
}

impl Write for Client {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        match self {
            Client::Clear(s) => s.write(buf),
            Client::Tls(s) => s.write(buf),
        }
    }

    fn flush(&mut self) -> std::io::Result<()> {
        match self {
            Client::Clear(s) => s.flush(),
            Client::Tls(s) => s.flush(),
        }
    }
}

impl Served {
    fn over(self, sock: TcpStream) -> Client {
        match self.tls {
            false => Client::Clear(sock),
            // the handshake goes with the first write
            true => Client::Tls(Box::new(rustls::StreamOwned::new(client_tls(), sock))),
        }
    }

    fn connect(self) -> Client {
        self.over(TcpStream::connect(self.addr).unwrap())
    }
}

/// A server whose every request goes to `handler` on a thread of its own.
fn serve(tls: bool, limits: tiny_http::Limits, handler: fn(tiny_http::Request)) -> Served {
    serve_under(Arc::default(), tls, limits, handler)
}

/// As `serve`, with the epoch of the client authorities in the test's hands.
fn serve_under(epoch: Arc<AtomicU64>, tls: bool, limits: tiny_http::Limits, handler: fn(tiny_http::Request)) -> Served {
    let config = tiny_http::ServerConfig {
        addr: tiny_http::ConfigListenAddr::from_socket_addrs("127.0.0.1:0").unwrap(),
        ssl: tls.then(|| tiny_http::SslConfig { config: server_config(), epoch: epoch.clone(), refused: |_, _| () }),
        limits,
    };
    let server = tiny_http::Server::new(config).unwrap();
    let addr = server.server_addr().to_ip().unwrap();
    thread::spawn(move || {
        for request in server.incoming_requests() {
            thread::spawn(move || handler(request));
        }
    });
    Served { addr, tls }
}

fn ok(request: tiny_http::Request) {
    respond(request, 200, "ok".into(), "text/plain");
}

fn echo_len(mut request: tiny_http::Request) {
    match read_raw_body(&mut request) {
        Ok(body) => respond(request, 200, body.len().to_string(), "text/plain"),
        Err((code, e)) => respond(request, code, e, "application/json"),
    }
}

/// What the server sends until it closes, or until the socket's read times out.
fn until_closed(s: &mut Client) -> (String, bool) {
    let mut got = Vec::new();
    let mut buf = [0u8; 4096];
    let closed = loop {
        match s.read(&mut buf) {
            Ok(0) => break true,
            Ok(n) => got.extend_from_slice(&buf[..n]),
            Err(e) if matches!(e.kind(), std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut) => break false,
            Err(_) => break true,
        }
    };
    (String::from_utf8_lossy(&got).into_owned(), closed)
}

/// Writes `bytes`, then reads until the server closes or `wait` passes.
fn exchange(served: Served, bytes: &[u8], wait: Duration) -> (String, bool) {
    let mut s = served.connect();
    s.sock().set_read_timeout(Some(wait)).unwrap();
    let _ = s.write_all(bytes);
    until_closed(&mut s)
}

fn healthz(served: Served) -> String {
    exchange(served, b"GET /healthz HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n", Duration::from_secs(5)).0
}

#[test]
fn a_failed_request_is_named_by_its_method_and_path_alone() {
    assert_eq!(request_named("GET", "/dlq?token=s3cr3t"), "GET /dlq");
    assert_eq!(request_named("POST", "/api/a\nb"), "POST /api/a\\nb");
    let long = request_named("GET", &format!("/{}", "x".repeat(400)));
    assert_eq!(long.chars().count(), 201);
    assert!(long.ends_with('…'), "{long}");
    assert_eq!(one_line("a\nb\u{7}"), "a\\nb\\u{7}");
    assert_eq!(one_line(&"y".repeat(600)).chars().count(), 501);
}

#[test]
fn the_limits_come_from_the_environment() {
    let env: HashMap<&str, &str> = [
        ("VEJAS_HTTP_MAX_BODY_BYTES", "1024"),
        ("VEJAS_HTTP_TIMEOUT_SECS", "3"),
        ("VEJAS_HTTP_MAX_CONNECTIONS", "nope"),
    ]
    .into();
    let l = http_limits(|k| env.get(k).map(|v| v.to_string()), None);
    assert_eq!(l.max_body_bytes, 1024);
    assert_eq!(l.timeout, Some(Duration::from_secs(3)));
    assert_eq!(l.max_connections, tiny_http::Limits::default().max_connections);
    let d = http_limits(|_| None, None);
    assert_eq!(d.max_body_bytes, 8 * 1024 * 1024);
    assert_eq!(d.timeout, Some(Duration::from_secs(30)));
    assert_eq!(http_limits(|_| Some("0".into()), None).max_body_bytes, d.max_body_bytes);
    // a head in 10 s, an idle connection for 15 s, half the connections
    // for one address
    assert_eq!(d.head_timeout, Some(Duration::from_secs(10)));
    assert_eq!(d.idle_timeout, Some(Duration::from_secs(15)));
    assert_eq!(d.max_connections_per_address, 256);
    let env: HashMap<&str, &str> = [
        ("VEJAS_HTTP_HEAD_TIMEOUT_SECS", "4"),
        ("VEJAS_HTTP_IDLE_TIMEOUT_SECS", "6"),
        ("VEJAS_HTTP_MAX_CONNECTIONS", "40"),
    ]
    .into();
    let l = http_limits(|k| env.get(k).map(|v| v.to_string()), None);
    assert_eq!(l.head_timeout, Some(Duration::from_secs(4)));
    assert_eq!(l.idle_timeout, Some(Duration::from_secs(6)));
    assert_eq!(l.max_connections_per_address, 20, "half of the connections");
    let per = |v: &str| http_limits(|k| (k == "VEJAS_HTTP_MAX_CONNECTIONS_PER_ADDRESS").then(|| v.to_string()), None);
    assert_eq!(per("8").max_connections_per_address, 8);
    assert_eq!(per("0").max_connections_per_address, 0, "0 sets no share");
    assert_eq!(per("nope").max_connections_per_address, 256);
    // a body pauses 10 s at most
    assert_eq!(d.body_pause_timeout, Some(Duration::from_secs(10)));
    let pause = http_limits(|k| (k == "VEJAS_HTTP_BODY_PAUSE_SECS").then(|| "3".to_string()), None);
    assert_eq!(pause.body_pause_timeout, Some(Duration::from_secs(3)));
}

#[test]
fn the_connections_fit_the_limit_on_open_files() {
    // two descriptors a connection, a reserve of a quarter, 256 at least
    assert_eq!(descriptor_reserve(1024), 256);
    assert_eq!(connections_within(1024), 384);
    assert_eq!(descriptor_reserve(512), 256);
    assert_eq!(connections_within(512), 128);
    assert_eq!(descriptor_reserve(200), 100);
    assert_eq!(connections_within(200), 50);
    assert_eq!(connections_within(4096), 1536);
    assert_eq!(connections_within(1), 1);
    let fit = |files: u64| http_limits(|_| None, Some(files));
    // the default of 512 holds from 1365 descriptors on
    assert_eq!(fit(1365).max_connections, 512);
    assert_eq!(fit(1364).max_connections, 511);
    assert_eq!(fit(524_288).max_connections, 512);
    // below, fewer connections, and the share of one address follows
    let l = fit(1024);
    assert_eq!((l.max_connections, l.max_connections_per_address), (384, 192));
    // a share set stays as set
    let set = http_limits(|k| (k == "VEJAS_HTTP_MAX_CONNECTIONS_PER_ADDRESS").then(|| "100".to_string()), Some(1024));
    assert_eq!((set.max_connections, set.max_connections_per_address), (384, 100));
}

#[test]
fn one_address_holds_a_quarter_of_the_request_slots() {
    assert_eq!(request_share(256, 256), 64);
    assert_eq!(request_share(256, 8), 8, "no more than its connections");
    assert_eq!(request_share(2, 256), 1, "one at least");
    assert_eq!(request_share(256, 0), 0, "no share of connections, none of requests");
    let slots = tiny_http::ByAddress::new(request_share(8, 4));
    let one: SocketAddr = "127.0.0.1:5000".parse().unwrap();
    let other: SocketAddr = "127.0.0.2:5000".parse().unwrap();
    let first = slots.take(Some(one)).unwrap();
    let _second = slots.take(Some(one)).unwrap();
    assert!(slots.take(Some(one)).is_none(), "a third from the same address");
    assert!(slots.take(Some(other)).is_some(), "another address has its own");
    drop(first);
    assert!(slots.take(Some(one)).is_some(), "a slot given back is taken again");
}

fn a_body_that_stops_coming_is_408_at_its_pause_bound(tls: bool) {
    let mut l = limits(8192, 10_000);
    l.body_pause_timeout = Some(Duration::from_millis(400));
    let addr = serve(tls, l, echo_len);
    let mut s = addr.connect();
    s.sock().set_read_timeout(Some(Duration::from_secs(8))).unwrap();
    let start = Instant::now();
    s.write_all(b"POST /x HTTP/1.1\r\nHost: x\r\nContent-Length: 4000\r\n\r\n0123456789").unwrap();
    let mut out = String::new();
    let _ = s.read_to_string(&mut out);
    assert!(out.starts_with("HTTP/1.1 408"), "{out}");
    assert!(start.elapsed() < Duration::from_secs(3), "{:?}", start.elapsed());
    // a body that keeps coming, a byte well within each pause, is read whole
    let mut s = addr.connect();
    s.sock().set_read_timeout(Some(Duration::from_secs(8))).unwrap();
    s.write_all(b"POST /x HTTP/1.1\r\nHost: x\r\nConnection: close\r\nContent-Length: 2000\r\n\r\n").unwrap();
    for _ in 0..8 {
        s.write_all(&[b'a'; 250]).unwrap();
        thread::sleep(Duration::from_millis(150));
    }
    let mut out = String::new();
    let _ = s.read_to_string(&mut out);
    assert!(out.starts_with("HTTP/1.1 200") && out.ends_with("2000"), "{out}");
}

fn a_terabyte_content_length_is_413_before_any_body(tls: bool) {
    let addr = serve(tls, limits(1024, 5000), ok);
    let (out, closed) = exchange(
        addr,
        b"GET /healthz HTTP/1.1\r\nHost: x\r\nContent-Length: 1099511627776\r\n\r\n",
        Duration::from_secs(5),
    );
    assert!(out.starts_with("HTTP/1.1 413"), "{out}");
    assert!(closed, "the connection closes");
    assert!(healthz(addr).contains("200 OK"), "the server still answers");
}

fn a_content_length_that_is_not_one_number_is_400(tls: bool) {
    let addr = serve(tls, limits(1024, 5000), ok);
    for cl in ["99999999999999999999999999", "+5", "5, 6", "-1"] {
        let req = format!("POST /x HTTP/1.1\r\nHost: x\r\nContent-Length: {cl}\r\n\r\n");
        let (out, closed) = exchange(addr, req.as_bytes(), Duration::from_secs(5));
        assert!(out.starts_with("HTTP/1.1 400"), "{cl}: {out}");
        assert!(closed);
    }
    let two = b"POST /x HTTP/1.1\r\nHost: x\r\nContent-Length: 5\r\nContent-Length: 6\r\n\r\n";
    assert!(exchange(addr, two, Duration::from_secs(5)).0.starts_with("HTTP/1.1 400"));
}

fn a_body_within_the_bound_is_read_whole(tls: bool) {
    let addr = serve(tls, limits(4096, 5000), echo_len);
    let mut req = b"POST /x HTTP/1.1\r\nHost: x\r\nConnection: close\r\nContent-Length: 4096\r\n\r\n".to_vec();
    req.extend(std::iter::repeat(b'a').take(4096));
    let (out, _) = exchange(addr, &req, Duration::from_secs(5));
    assert!(out.starts_with("HTTP/1.1 200") && out.ends_with("4096"), "{out}");
}

fn a_chunked_body_past_the_bound_is_413(tls: bool) {
    let addr = serve(tls, limits(1024, 5000), echo_len);
    let mut req = b"POST /x HTTP/1.1\r\nHost: x\r\nTransfer-Encoding: chunked\r\n\r\n".to_vec();
    for _ in 0..4 {
        req.extend_from_slice(b"200\r\n");
        req.extend(std::iter::repeat(b'a').take(0x200));
        req.extend_from_slice(b"\r\n");
    }
    req.extend_from_slice(b"0\r\n\r\n");
    // A body a little over the bound is drained, and the connection goes on.
    let mut next = req.clone();
    next.extend_from_slice(b"GET /healthz HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n");
    let (out, closed) = exchange(addr, &next, Duration::from_secs(5));
    assert!(out.starts_with("HTTP/1.1 413"), "{out}");
    assert!(out.contains("HTTP/1.1 200") && closed, "{out}");
    // One far over it closes the connection after the 413.
    let mut big = b"POST /x HTTP/1.1\r\nHost: x\r\nTransfer-Encoding: chunked\r\n\r\n".to_vec();
    for _ in 0..200 {
        big.extend_from_slice(b"400\r\n");
        big.extend(std::iter::repeat(b'a').take(0x400));
        big.extend_from_slice(b"\r\n");
    }
    let (out, closed) = exchange(addr, &big, Duration::from_secs(5));
    assert!(out.is_empty() || out.starts_with("HTTP/1.1 413"), "{out}");
    assert!(closed, "a body read only in part closes the connection");
    assert!(healthz(addr).contains("200 OK"));
}

fn a_head_too_long_is_431(tls: bool) {
    let addr = serve(tls, limits(1024, 5000), ok);
    let mut req = b"GET /healthz HTTP/1.1\r\nX-Long: ".to_vec();
    req.extend(std::iter::repeat(b'a').take(20_000));
    req.extend_from_slice(b"\r\n\r\n");
    let (out, closed) = exchange(addr, &req, Duration::from_secs(5));
    assert!(out.starts_with("HTTP/1.1 431"), "{out}");
    assert!(closed);
}

fn a_slow_head_is_cut_off_at_the_timeout(tls: bool) {
    let addr = serve(tls, limits(1024, 500), ok);
    let mut s = addr.connect();
    s.sock().set_read_timeout(Some(Duration::from_secs(5))).unwrap();
    let start = Instant::now();
    // one byte every 200 ms: each read is in time, the head as a whole is not
    let mut cut = false;
    for b in b"GET /healthz HTTP/1.1\r\nHost: x\r\nX-Slow: aaaaaaaaaaaaaaaaaaaaa".iter() {
        if s.write_all(&[*b]).is_err() {
            cut = true;
            break;
        }
        thread::sleep(Duration::from_millis(200));
        if start.elapsed() > Duration::from_secs(4) {
            break;
        }
    }
    let mut out = String::new();
    let _ = s.read_to_string(&mut out);
    assert!(cut || out.starts_with("HTTP/1.1 408") || out.is_empty(), "{out}");
    assert!(start.elapsed() < Duration::from_secs(4), "cut off in {:?}", start.elapsed());
    assert!(healthz(addr).contains("200 OK"));
}

fn a_slow_body_is_408_within_the_timeout(tls: bool) {
    let addr = serve(tls, limits(4096, 500), echo_len);
    let mut s = addr.connect();
    s.sock().set_read_timeout(Some(Duration::from_secs(5))).unwrap();
    s.write_all(b"POST /x HTTP/1.1\r\nHost: x\r\nContent-Length: 4000\r\n\r\n").unwrap();
    let start = Instant::now();
    for _ in 0..10 {
        if s.write_all(b"a").is_err() {
            break;
        }
        thread::sleep(Duration::from_millis(200));
    }
    let mut out = String::new();
    let _ = s.read_to_string(&mut out);
    assert!(out.starts_with("HTTP/1.1 408"), "{out}");
    assert!(start.elapsed() < Duration::from_secs(4));
}

fn an_unread_body_is_drained_and_cannot_smuggle_a_request(tls: bool) {
    // The handler reads nothing; the body holds what looks like a request.
    let addr = serve(tls, limits(4096, 2000), ok);
    let hidden = b"GET /smuggled HTTP/1.1\r\nHost: x\r\n\r\n";
    let mut req = format!("POST /x HTTP/1.1\r\nHost: x\r\nContent-Length: {}\r\n\r\n", hidden.len() + 2000).into_bytes();
    req.extend_from_slice(hidden);
    req.extend(std::iter::repeat(b' ').take(2000));
    req.extend_from_slice(b"GET /healthz HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n");
    let (out, _) = exchange(addr, &req, Duration::from_secs(5));
    assert_eq!(out.matches("HTTP/1.1 200").count(), 2, "{out}");
}

fn a_body_that_never_comes_closes_the_connection_not_a_next_request(tls: bool) {
    // Content-Length promises 4000 bytes, 100 come, then a "request".
    let addr = serve(tls, limits(4096, 500), ok);
    let mut s = addr.connect();
    s.sock().set_read_timeout(Some(Duration::from_secs(5))).unwrap();
    let mut req = b"POST /x HTTP/1.1\r\nHost: x\r\nContent-Length: 4000\r\n\r\n".to_vec();
    req.extend(std::iter::repeat(b' ').take(1100));
    s.write_all(&req).unwrap();
    thread::sleep(Duration::from_millis(1500));
    let _ = s.write_all(b"GET /smuggled HTTP/1.1\r\nHost: x\r\n\r\n");
    let mut out = String::new();
    let _ = s.read_to_string(&mut out);
    assert_eq!(out.matches("HTTP/1.1 200").count(), 1, "{out}");
}

fn respond_and_close_does_not_wait_on_the_body(tls: bool) {
    fn shed(request: tiny_http::Request) {
        let start = Instant::now();
        let _ = request.respond_and_close(tiny_http::Response::from_string("busy").with_status_code(503));
        assert!(start.elapsed() < Duration::from_millis(500), "{:?}", start.elapsed());
    }
    let addr = serve(tls, limits(1 << 20, 10_000), shed);
    let start = Instant::now();
    let (out, closed) = exchange(
        addr,
        b"POST /x HTTP/1.1\r\nHost: x\r\nContent-Length: 100000\r\n\r\n",
        Duration::from_secs(5),
    );
    assert!(out.starts_with("HTTP/1.1 503"), "{out}");
    assert!(closed && start.elapsed() < Duration::from_secs(3), "{:?}", start.elapsed());
}

/// Writes `chunk` again and again until the server stops taking it;
/// the time that took, or None if it took everything for `max`.
fn send_until_cut(s: &mut Client, chunk: &[u8], every: Duration, max: Duration) -> Option<Duration> {
    let start = Instant::now();
    s.sock().set_write_timeout(Some(Duration::from_millis(200))).unwrap();
    while start.elapsed() < max {
        match s.write(chunk) {
            Ok(0) | Err(_) => return Some(start.elapsed()),
            Ok(_) => {}
        }
        // a closed connection also shows as EOF on read
        s.sock().set_nonblocking(true).unwrap();
        let mut b = [0u8; 4096];
        let eof = loop {
            match s.read(&mut b) {
                Ok(0) => break true,
                Ok(_) => continue,
                Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => break false,
                Err(_) => break true,
            }
        };
        s.sock().set_nonblocking(false).unwrap();
        if eof {
            return Some(start.elapsed());
        }
        thread::sleep(every);
    }
    None
}

fn an_endless_chunk_size_line_is_cut_at_its_bound(tls: bool) {
    // The handler does not read the body; the drain after its answer meets
    // a chunk-size line that never ends.
    let addr = serve(tls, limits(1 << 20, 5000), ok);
    let mut s = addr.connect();
    s.write_all(b"GET /healthz HTTP/1.1\r\nHost: x\r\nTransfer-Encoding: chunked\r\n\r\n").unwrap();
    let cut = send_until_cut(&mut s, &[b'1'; 1024], Duration::from_millis(5), Duration::from_secs(4));
    assert!(cut.map_or(false, |t| t < Duration::from_secs(2)), "{cut:?}");
}

fn a_slow_chunk_extension_is_cut_at_the_timeout_from_the_head(tls: bool) {
    let addr = serve(tls, limits(1 << 20, 1000), ok);
    let mut s = addr.connect();
    let start = Instant::now();
    s.write_all(b"GET /healthz HTTP/1.1\r\nHost: x\r\nTransfer-Encoding: chunked\r\n\r\n1;").unwrap();
    let cut = send_until_cut(&mut s, b"a", Duration::from_millis(200), Duration::from_secs(5));
    assert!(cut.is_some(), "never cut");
    // one timeout from the head, not two
    assert!(start.elapsed() < Duration::from_millis(1900), "{:?}", start.elapsed());
}

static PIPELINED: [AtomicUsize; 2] = [AtomicUsize::new(0), AtomicUsize::new(0)];

fn a_client_that_pipelines_and_never_reads_holds_one_request_at_most(tls: bool) {
    fn big(request: tiny_http::Request) {
        PIPELINED[usize::from(request.secure())].fetch_add(1, Ordering::SeqCst);
        respond(request, 200, "x".repeat(8 << 20), "text/plain");
    }
    let addr = serve(tls, limits(1024, 500), big);
    let mut s = addr.connect();
    let mut req = Vec::new();
    for _ in 0..20 {
        req.extend_from_slice(b"GET /big HTTP/1.1\r\nHost: x\r\n\r\n");
    }
    s.write_all(&req).unwrap();
    thread::sleep(Duration::from_secs(3));
    let n = PIPELINED[usize::from(tls)].load(Ordering::SeqCst);
    assert!(n <= 2, "{n} requests handled for a client that read nothing");
    assert!(healthz(addr).contains("200 OK"));
    drop(s);
}

fn transfer_codings_and_line_ends_are_strict(tls: bool) {
    let addr = serve(tls, limits(1024, 5000), ok);
    let cases: [(&[u8], &str); 5] = [
        (b"POST /x HTTP/1.1\r\nHost: x\r\nTransfer-Encoding: gzip\r\n\r\n", "501"),
        (b"POST /x HTTP/1.1\r\nHost: x\r\nTransfer-Encoding: chunked, gzip\r\n\r\n", "501"),
        (b"POST /x HTTP/1.1\r\nHost: x\r\nTransfer-Encoding: chunked\r\nContent-Length: 5\r\n\r\n", "400"),
        (b"GET /x HTTP/1.1\nHost: x\r\n\r\n", "400"),
        (b"GET /x HTTP/1.1\r\nHost: x\nX: y\r\n\r\n", "400"),
    ];
    for (req, code) in cases {
        let (out, closed) = exchange(addr, req, Duration::from_secs(5));
        assert!(out.starts_with(&format!("HTTP/1.1 {code}")), "{}: {out}", String::from_utf8_lossy(req));
        assert!(closed);
    }
    let te_10 = b"POST /x HTTP/1.0\r\nHost: x\r\nTransfer-Encoding: chunked\r\n\r\n0\r\n\r\n";
    let (out, closed) = exchange(addr, te_10, Duration::from_secs(5));
    assert!(out.starts_with("HTTP/1.0 400") && closed, "{out}");
    let ok_te = b"POST /x HTTP/1.1\r\nHost: x\r\nConnection: close\r\nTransfer-Encoding: CHUNKED\r\n\r\n0\r\n\r\n";
    assert!(exchange(addr, ok_te, Duration::from_secs(5)).0.starts_with("HTTP/1.1 200"));
}

fn a_request_header_holds_no_control_character(tls: bool) {
    let addr = serve(tls, limits(1024, 5000), ok);
    let get = |line: &[u8], header: &[u8]| {
        let req = [line, b"\r\nHost: x\r\nConnection: close\r\n", header, b"\r\n\r\n"].concat();
        exchange(addr, &req, Duration::from_secs(5))
    };
    let line = b"GET /x HTTP/1.1";
    let refused: [&[u8]; 9] =
        [b"X: a\rb", b"X: \ra", b"X: a\r", b"X: a\0b", b"X: a\x7fb", b"X\r: a", b"X\t: a", b"X(y): a", b": a"];
    for header in refused {
        let (out, closed) = get(line, header);
        assert!(out.starts_with("HTTP/1.1 400") && closed, "{header:?}: {out}");
    }
    assert!(get(b"GET /x\r HTTP/1.1", b"X: a").0.contains(" 400 "));
    for header in [&b"X: a\tb"[..], b"X: caf\xe9", b"X:", b"x!#$%&'*+-.^_`|~9: a"] {
        let out = get(line, header).0;
        assert!(out.starts_with("HTTP/1.1 200"), "{header:?}: {out}");
    }
}

fn a_response_header_holds_no_control_character(tls: bool) {
    let of = |name: &str, value: &str| tiny_http::Header::from_bytes(name, value);
    assert!(of("X", "a\r\nY: b").is_err() && of("X\r\nY", "a").is_err() && of("X", "a\tb").is_ok());
    fn split(request: tiny_http::Request) {
        // The fields of a header are public: this one never saw `from_bytes`.
        let header = tiny_http::Header { field: "X".parse().unwrap(), value: "a\r\nY: b".into() };
        let sent = request.respond(tiny_http::Response::from_string("body").with_header(header));
        assert_eq!(sent.unwrap_err().kind(), std::io::ErrorKind::InvalidInput);
    }
    let addr = serve(tls, limits(1024, 5000), split);
    let (out, closed) = exchange(addr, b"GET /x HTTP/1.1\r\nHost: x\r\n\r\n", Duration::from_secs(5));
    assert!(out.starts_with("HTTP/1.1 500") && out.ends_with("Content-Length: 0\r\n\r\n") && closed, "{out}");
    assert!(!out.contains("Y: b"), "{out}");
}

fn an_idle_head_is_408(tls: bool) {
    let addr = serve(tls, limits(1024, 500), ok);
    let (out, closed) = exchange(addr, b"GET /healthz HTTP/1.1\r\n", Duration::from_secs(5));
    assert!(out.starts_with("HTTP/1.1 408"), "{out}");
    assert!(closed);
}

fn an_early_413_reaches_a_client_still_sending(tls: bool) {
    let addr = serve(tls, limits(1024, 5000), ok);
    let mut req = b"POST /x HTTP/1.1\r\nHost: x\r\nContent-Length: 2000000\r\n\r\n".to_vec();
    req.extend(std::iter::repeat(b'a').take(60_000));
    let (out, _) = exchange(addr, &req, Duration::from_secs(5));
    assert!(out.starts_with("HTTP/1.1 413"), "{out}");
}

fn the_limits_are_capped(tls: bool) {
    let l = http_limits(|_| Some(u64::MAX.to_string()), None);
    assert_eq!(l.timeout, Some(Duration::from_secs(86_400)));
    assert_eq!(l.max_body_bytes, 1 << 30);
    assert_eq!(l.max_connections, 65_536);
    // and a server with them starts and answers
    let addr = serve(tls, l, ok);
    assert!(healthz(addr).contains("200 OK"));
}

fn an_http2_request_line_is_505_and_frees_its_connection(tls: bool) {
    let mut l = limits(1024, 2000);
    l.max_connections = 4;
    let addr = serve(tls, l, ok);
    let start = Instant::now();
    // as many as the server serves, each held open by the client
    let held: Vec<(String, bool)> = (0..4)
        .map(|_| exchange(addr, b"GET /healthz HTTP/2.0\r\nHost: x\r\n\r\n", Duration::from_secs(5)))
        .collect();
    for (out, closed) in &held {
        assert!(out.starts_with("HTTP/1.1 505"), "{out}");
        assert!(closed, "closed by the server");
    }
    assert!(start.elapsed() < Duration::from_secs(4), "{:?}", start.elapsed());
    thread::sleep(Duration::from_millis(200));
    assert!(healthz(addr).contains("200 OK"), "the slots came back");
}

fn past_max_connections_a_connection_is_closed_at_once(tls: bool) {
    let mut l = limits(1024, 3000);
    l.max_connections = 4;
    let addr = serve(tls, l, ok);
    let held: Vec<TcpStream> = (0..4).map(|_| TcpStream::connect(addr.addr).unwrap()).collect();
    thread::sleep(Duration::from_millis(200));
    let (out, closed) = exchange(addr, b"GET /healthz HTTP/1.1\r\nHost: x\r\n\r\n", Duration::from_secs(2));
    assert!(out.is_empty() && closed, "{out}");
    drop(held);
    thread::sleep(Duration::from_millis(200));
    assert!(healthz(addr).contains("200 OK"), "back once they are gone");
}

/// How long each answer to a client that reads nothing took to end, in ms, in
/// clear and over TLS.
static ENDED_AFTER: [AtomicUsize; 2] = [AtomicUsize::new(0), AtomicUsize::new(0)];

/// A client whose socket takes in 4 KiB or so: its receive buffer is set
/// before it connects.
#[cfg(target_os = "linux")]
#[allow(unsafe_code)]
fn narrow_socket(addr: SocketAddr) -> TcpStream {
    use std::os::fd::FromRawFd;
    let size: libc::c_int = 4096;
    let to = libc::sockaddr_in {
        sin_family: libc::AF_INET as libc::sa_family_t,
        sin_port: addr.port().to_be(),
        sin_addr: libc::in_addr { s_addr: u32::from_ne_bytes([127, 0, 0, 1]) },
        sin_zero: [0; 8],
    };
    // SAFETY: a socket of the test's own, and a size and an address that live
    // across the calls reading them; the stream then owns the socket.
    unsafe {
        let fd = libc::socket(libc::AF_INET, libc::SOCK_STREAM | libc::SOCK_CLOEXEC, 0);
        assert!(fd >= 0, "socket");
        let len = std::mem::size_of::<libc::c_int>() as libc::socklen_t;
        let set = libc::setsockopt(fd, libc::SOL_SOCKET, libc::SO_RCVBUF, std::ptr::from_ref(&size).cast(), len);
        assert_eq!(set, 0, "SO_RCVBUF");
        let len = std::mem::size_of::<libc::sockaddr_in>() as libc::socklen_t;
        assert_eq!(libc::connect(fd, std::ptr::from_ref(&to).cast(), len), 0, "connect");
        TcpStream::from_raw_fd(fd)
    }
}

/// An answer that its client does not take in ends at the timeout, however
/// much the server's kernel took, the client taking in next to nothing.
#[cfg(target_os = "linux")]
fn an_answer_nothing_reads_ends_at_the_timeout(tls: bool) {
    fn big(request: tiny_http::Request) {
        let over = usize::from(request.secure());
        let start = Instant::now();
        let _ = request.respond(tiny_http::Response::from_string("x".repeat(8 << 20)));
        ENDED_AFTER[over].store(start.elapsed().as_millis() as usize, Ordering::SeqCst);
    }
    let addr = serve(tls, limits(1024, 1000), big);
    let mut s = addr.over(narrow_socket(addr.addr));
    s.write_all(b"GET /big HTTP/1.1\r\nHost: x\r\n\r\n").unwrap();
    thread::sleep(Duration::from_secs(5));
    let took = ENDED_AFTER[usize::from(tls)].load(Ordering::SeqCst);
    assert!((900..2600).contains(&took), "ended after {took} ms");
    drop(s);
}

/// Each test of a limit, played in clear and over TLS.
macro_rules! in_clear_and_over_tls {
    ($($(#[$only:meta])* $name:ident),* $(,)?) => {
        mod in_clear {
            $($(#[$only])* #[test] fn $name() { super::$name(false) })*
        }
        mod over_tls {
            $($(#[$only])* #[test] fn $name() { super::$name(true) })*
        }
    };
}

in_clear_and_over_tls!(
    a_body_that_stops_coming_is_408_at_its_pause_bound,
    a_terabyte_content_length_is_413_before_any_body,
    a_content_length_that_is_not_one_number_is_400,
    a_body_within_the_bound_is_read_whole,
    a_chunked_body_past_the_bound_is_413,
    a_head_too_long_is_431,
    a_slow_head_is_cut_off_at_the_timeout,
    a_slow_body_is_408_within_the_timeout,
    an_unread_body_is_drained_and_cannot_smuggle_a_request,
    a_body_that_never_comes_closes_the_connection_not_a_next_request,
    respond_and_close_does_not_wait_on_the_body,
    an_endless_chunk_size_line_is_cut_at_its_bound,
    a_slow_chunk_extension_is_cut_at_the_timeout_from_the_head,
    a_client_that_pipelines_and_never_reads_holds_one_request_at_most,
    transfer_codings_and_line_ends_are_strict,
    a_request_header_holds_no_control_character,
    a_response_header_holds_no_control_character,
    an_idle_head_is_408,
    an_early_413_reaches_a_client_still_sending,
    the_limits_are_capped,
    an_http2_request_line_is_505_and_frees_its_connection,
    past_max_connections_a_connection_is_closed_at_once,
    #[cfg(target_os = "linux")] an_answer_nothing_reads_ends_at_the_timeout,
);

/// Over TLS alone: a client that stops before its first head, in the
/// handshake or before it, is closed within the time of a head, and a request
/// beside it is answered meanwhile.
fn head_in(ms: u64) -> tiny_http::Limits {
    tiny_http::Limits {
        max_connections: 400,
        head_timeout: Some(Duration::from_millis(ms)),
        ..limits(1024, 20_000)
    }
}

/// The first record of a client's handshake.
fn client_hello() -> Vec<u8> {
    let mut hello = Vec::new();
    client_tls().write_tls(&mut hello).unwrap();
    hello
}

/// Whether the server closed `s`, waiting until it does or `wait` passes.
fn closed(s: &TcpStream, wait: Duration) -> bool {
    s.set_read_timeout(Some(wait.max(Duration::from_millis(1)))).unwrap();
    until_closed(&mut Client::Clear(s.try_clone().unwrap())).1
}

#[test]
fn a_client_that_says_nothing_is_closed_within_the_time_of_a_head() {
    let addr = serve(true, head_in(700), ok);
    let start = Instant::now();
    let silent = TcpStream::connect(addr.addr).unwrap();
    assert!(healthz(addr).contains("200 OK"), "a request beside it");
    assert!(closed(&silent, Duration::from_secs(5)));
    assert!((600..2500).contains(&start.elapsed().as_millis()), "{:?}", start.elapsed());
}

#[test]
fn a_first_record_a_byte_at_a_time_is_cut_at_the_time_of_a_head() {
    let addr = serve(true, head_in(700), ok);
    let start = Instant::now();
    let mut slow = TcpStream::connect(addr.addr).unwrap();
    let mut answered = false;
    let cut = client_hello().iter().any(|byte| {
        let refused = slow.write_all(&[*byte]).is_err();
        answered = answered || healthz(addr).contains("200 OK");
        refused || closed(&slow, Duration::from_millis(100))
    });
    assert!(cut && answered);
    assert!(start.elapsed() < Duration::from_millis(2500), "{:?}", start.elapsed());
}

#[test]
fn three_hundred_handshakes_that_stop_hold_nothing_past_the_time_of_a_head() {
    let addr = serve(true, head_in(2000), ok);
    let hello = client_hello();
    let start = Instant::now();
    let held: Vec<TcpStream> = (0..300)
        .map(|_| {
            let mut s = TcpStream::connect(addr.addr).unwrap();
            s.write_all(&hello[..hello.len() / 2]).unwrap();
            s
        })
        .collect();
    assert!(healthz(addr).contains("200 OK"), "a request beside them");
    assert!(start.elapsed() < Duration::from_secs(2), "while they are held: {:?}", start.elapsed());
    for s in &held {
        assert!(closed(s, Duration::from_secs(6).saturating_sub(start.elapsed())));
    }
    assert!(start.elapsed() < Duration::from_secs(5), "{:?}", start.elapsed());
}

#[test]
fn a_request_in_clear_on_the_tls_port_is_400_and_closed() {
    let addr = serve(true, limits(1024, 5000), ok);
    let clear = Served { tls: false, ..addr };
    let mut long = b"POST /x HTTP/1.1\r\nHost: x\r\nContent-Length: 60000\r\n\r\n".to_vec();
    long.resize(long.len() + 60_000, b'a');
    for request in [&b"GET /healthz HTTP/1.1\r\nHost: x\r\n\r\n"[..], &long] {
        let start = Instant::now();
        let (out, closed) = exchange(clear, request, Duration::from_secs(5));
        assert!(out.starts_with("HTTP/1.1 400") && out.ends_with("this port speaks TLS: use https://\n"), "{out}");
        assert!(closed && start.elapsed() < Duration::from_secs(2), "{:?}", start.elapsed());
    }
    assert!(healthz(addr).contains("200 OK"));
}

#[test]
fn a_connection_opened_under_other_client_authorities_serves_no_more_requests() {
    fn slow(request: tiny_http::Request) {
        if request.url() == "/slow" {
            thread::sleep(Duration::from_millis(600));
        }
        ok(request);
    }
    let epoch = Arc::<AtomicU64>::default();
    let addr = serve_under(epoch.clone(), true, limits(1024, 5000), slow);
    // a connection that has had an answer and waits for its next request
    let waiting = || {
        let mut s = addr.connect();
        s.sock().set_read_timeout(Some(Duration::from_secs(8))).unwrap();
        s.write_all(b"GET /x HTTP/1.1\r\nHost: x\r\n\r\n").unwrap();
        let (mut got, mut buf) = (Vec::new(), [0u8; 1024]);
        while !got.ends_with(b"ok") {
            let n = s.read(&mut buf).unwrap();
            assert!(n > 0);
            got.extend_from_slice(&buf[..n]);
        }
        thread::sleep(Duration::from_millis(200));
        s
    };
    let text = "this connection was opened under other client authorities: open a new one";
    for (request, body) in [
        (&b"GET /x HTTP/1.1\r\nHost: x\r\n\r\n"[..], text),
        (b"POST /x HTTP/1.1\r\nHost: x\r\nContent-Length: 500\r\n\r\nonly a part", text),
        (b"HEAD /x HTTP/1.1\r\nHost: x\r\n\r\n", ""),
    ] {
        let mut s = waiting();
        epoch.fetch_add(1, Ordering::SeqCst);
        let start = Instant::now();
        s.write_all(request).unwrap();
        let (out, closed) = until_closed(&mut s);
        assert!(out.starts_with("HTTP/1.1 421 Misdirected Request\r\n"), "{out}");
        assert!(out.contains("\r\nConnection: close\r\n") && out.ends_with(&format!("\r\n\r\n{body}")), "{out}");
        assert!(closed && start.elapsed() < Duration::from_secs(4), "{:?}", start.elapsed());
    }
    // the request in hand is answered whole, and nothing is waited for after
    let mut s = waiting();
    s.write_all(b"GET /slow HTTP/1.1\r\nHost: x\r\n\r\n").unwrap();
    thread::sleep(Duration::from_millis(200));
    epoch.fetch_add(1, Ordering::SeqCst);
    let start = Instant::now();
    let (out, closed) = until_closed(&mut s);
    assert!(out.starts_with("HTTP/1.1 200") && out.ends_with("ok"), "{out}");
    assert!(closed && start.elapsed() < Duration::from_secs(4), "{:?}", start.elapsed());
    assert!(healthz(addr).contains("200 OK"), "a new connection is served");
}

#[test]
fn a_connection_the_server_closes_says_that_the_stream_ends() {
    let addr = serve(true, limits(1024, 5000), ok);
    let mut s = addr.connect();
    s.write_all(b"GET /x HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n").unwrap();
    let mut out = String::new();
    s.read_to_string(&mut out).expect("close_notify, then the end");
    assert!(out.starts_with("HTTP/1.1 200"), "{out}");
}
