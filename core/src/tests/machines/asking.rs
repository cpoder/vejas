use std::io::{Read as _, Write as _};
use std::net::TcpListener;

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
    let runtime = runtime(at);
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
    assert_eq!(runtime(at), Runtime::Silent);
}

#[test]
fn a_folder_that_is_not_a_machines_is_said() {
    let why = status(Path::new("/nonexistent")).unwrap_err();
    assert!(why.contains("`cluster.json` cannot be read") && why.contains("--dir"), "{why}");
}
