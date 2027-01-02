use std::io::{Read as _, Write as _};
use std::net::TcpListener;

use rustls::pki_types::pem::PemObject as _;
use rustls::pki_types::PrivateKeyDer;

use super::*;

/// What [`runtime`] makes of a runtime that answers `answer`.
fn answered(answer: &'static str) -> Runtime {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let at = listener.local_addr().unwrap();
    let server = thread::spawn(move || {
        let (mut asked, _) = listener.accept().unwrap();
        let mut request = [0; 1024];
        let read = asked.read(&mut request).unwrap();
        assert!(request[..read].starts_with(b"GET /readyz "));
        asked.write_all(answer.as_bytes()).unwrap();
    });
    let runtime = runtime(at, Door::Clear);
    server.join().unwrap();
    runtime
}

#[test]
fn what_a_runtime_answers() {
    let ok = "HTTP/1.1 200 OK\r\nContent-Length: 5\r\nConnection: close\r\n\r\nready";
    assert_eq!(answered(ok), Runtime::Ready);
    let stopping = "HTTP/1.1 503 Service Unavailable\r\nContent-Length: 19\r\nConnection: close\r\n\r\nnot ready: stopping";
    assert_eq!(answered(stopping), Runtime::NotReady("stopping".into()));
    let other = "HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";
    assert_eq!(answered(other), Runtime::NotReady("it answers 404".into()));
    // nothing listens on the port of a listener that is gone
    let at = TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap();
    assert_eq!(runtime(at, Door::Clear), Runtime::Silent);
}

/// What [`runtime`] makes, over TLS, of a runtime that serves the certificate
/// `pair` of the tests and answers `503`.
fn answered_over_tls(listen: &str, pair: &str) -> Runtime {
    let file = |name: String| format!("{}/src/tests/tls/{name}", env!("CARGO_MANIFEST_DIR"));
    let chain = CertificateDer::pem_file_iter(file(format!("{pair}.pem"))).unwrap().collect::<Result<_, _>>().unwrap();
    let key = PrivateKeyDer::from_pem_file(file(format!("{pair}-key.pem"))).unwrap();
    let config = rustls::ServerConfig::builder_with_provider(Arc::new(ring::default_provider()))
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_no_client_auth()
        .with_single_cert(chain, key)
        .unwrap();
    let listener = TcpListener::bind(listen).unwrap();
    let at = listener.local_addr().unwrap();
    let server = thread::spawn(move || {
        let (asked, _) = listener.accept().unwrap();
        let mut asked = rustls::StreamOwned::new(rustls::ServerConnection::new(Arc::new(config)).unwrap(), asked);
        let mut request = [0; 1024];
        let read = asked.read(&mut request).unwrap();
        assert!(request[..read].starts_with(b"GET /readyz "));
        let answer = "HTTP/1.1 503 Service Unavailable\r\nContent-Length: 19\r\nConnection: close\r\n\r\nnot ready: stopping";
        asked.write_all(answer.as_bytes()).unwrap();
        asked.conn.send_close_notify();
        let _ = asked.flush();
    });
    let runtime = runtime(at, Door::Tls);
    server.join().unwrap();
    runtime
}

#[test]
fn a_runtime_that_speaks_tls_is_asked_over_tls() {
    let stopping = Runtime::NotReady("stopping".into());
    // its certificate is for the name that callers use, and this one has ended:
    // neither is looked at
    assert_eq!(answered_over_tls("127.0.0.1:0", "ended"), stopping);
    assert_eq!(answered_over_tls("[::1]:0", "server"), stopping);
    let at = "127.0.0.1:1".parse().unwrap();
    assert_eq!(runtime(at, Door::ClientCertificates), Runtime::AsksCertificate);
}

#[test]
fn the_settings_say_how_the_runtimes_are_asked() {
    assert_eq!(Door::of("VEJAS_TOKEN=t\n# VEJAS_TLS_CERT_FILE=/c\n"), Door::Clear);
    let cert = "VEJAS_TLS_CERT_FILE=/c\n VEJAS_TLS_KEY_FILE=/k\n";
    assert_eq!(Door::of(cert), Door::Tls);
    assert_eq!(Door::of(&format!("{cert}VEJAS_TLS_CLIENT_CA_FILE=/a\n")), Door::ClientCertificates);
}

/// The health check of `compose.yml`, as the container's shell runs it, on a
/// listener that answers the status `code`.
fn healthy(code: &str) -> bool {
    let compose = include_str!("../../machines/compose.yml");
    let (_, check) = compose.split_once("- >-\n").unwrap();
    let (check, _) = check.split_once("interval:").unwrap();
    let check = check.split_whitespace().collect::<Vec<_>>().join(" ").replace("$$", "$");
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let at = listener.local_addr().unwrap();
    let answer = format!("HTTP/1.1 {code}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n");
    let server = thread::spawn(move || {
        let (mut asked, _) = listener.accept().unwrap();
        let mut request = Vec::new();
        while !request.ends_with(b"\r\n\r\n") {
            let mut byte = [0];
            asked.read_exact(&mut byte).unwrap();
            request.push(byte[0]);
        }
        asked.write_all(answer.as_bytes()).unwrap();
    });
    let shell = std::process::Command::new("bash").args(["-c", &check]).env("VEJAS_HTTP_ADDR", at.to_string()).status();
    server.join().unwrap();
    shell.unwrap().success()
}

/// A server that speaks TLS answers 400 to a request in clear, and is alive.
#[test]
fn the_health_check_takes_a_server_in_clear_and_one_over_tls() {
    assert!(healthy("200 OK"));
    assert!(healthy("400 Bad Request"));
    assert!(!healthy("503 Service Unavailable"));
    assert!(!healthy("404 Not Found"));
}

/// The answers are those of a server (2.14.11), but for the one that is not
/// understood.
#[test]
fn what_the_servers_answer_when_one_is_to_be_forgotten() {
    let answer = |more: &str| removed(&serde_json::from_str(&format!(r#"{{"type":"io.nats.jetstream.api.v1.meta_server_remove_response",{more}}}"#)).unwrap());
    assert_eq!(answer(r#""success":true"#), Ok(()));
    assert_eq!(answer(r#""error":{"code":400,"err_code":10044,"description":"server is not a member of the cluster"}"#), Ok(()));
    let busy = answer(r#""error":{"code":400,"err_code":10202,"description":"cluster member change is in progress"}"#);
    assert_eq!(busy, Err("the servers answer: cluster member change is in progress".into()));
    assert_eq!(answer(r#""success":false"#), Err("the servers answer: nothing that is understood".into()));
}

#[test]
fn a_folder_that_is_not_a_machines_is_said() {
    let why = status(Path::new("/nonexistent")).unwrap_err();
    assert!(why.contains("`cluster.json` cannot be read") && why.contains("--dir"), "{why}");
}
