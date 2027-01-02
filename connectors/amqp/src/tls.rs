//! Pure-Rust TLS for amqps:// (ADR-0026 Q1): rustls over amiquip's mio-0.6 stream.
//!
//! amiquip's `IoStream` is `Read + Write + mio::Evented + Send + 'static`, and its
//! own TLS path is native-tls (openssl-sys — C). We instead wrap a mio-0.6
//! `TcpStream` in a rustls `StreamOwned` and delegate `Evented` to the inner
//! socket: amiquip drives its event loop against a plain readable/writable stream,
//! but every byte is TLS. No C — the same transport-wrapping the MQTT connector
//! does (ADR-0025), plus the mio delegation. The TLS handshake runs lazily inside
//! rustls on the first reads/writes amiquip's loop performs, propagating WouldBlock
//! from the non-blocking socket so the loop re-polls until it completes.

use std::io::{self, BufReader, Read, Write};
use std::sync::Arc;

/// A rustls TLS stream over a mio-0.6 `TcpStream`, presented to amiquip as an
/// `IoStream`. `Evented` is delegated to the inner socket (rustls itself is not
/// pollable; the fd is).
pub struct RustlsMioStream {
    tls: rustls::StreamOwned<rustls::ClientConnection, mio::net::TcpStream>,
    /// How many bytes of a write that would block rustls has taken already:
    /// amiquip makes that write again, and it begins with them.
    taken: usize,
}

impl RustlsMioStream {
    /// Give the socket all that rustls holds for it.
    fn push(&mut self) -> io::Result<()> {
        while self.tls.conn.wants_write() {
            match self.tls.conn.write_tls(&mut self.tls.sock) {
                Ok(0) => return Err(io::ErrorKind::WriteZero.into()),
                Ok(_) => {}
                Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
                Err(e) => return Err(e),
            }
        }
        Ok(())
    }
}

impl Read for RustlsMioStream {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        self.tls.read(buf)
    }
}
impl Write for RustlsMioStream {
    /// What is said written has left for the socket. rustls says written what
    /// it took, whether the socket has room for it or not, and amiquip asks to
    /// be told of room only after a write that would block: the end of a
    /// message would stay here until the broker's next word.
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        if self.taken == 0 {
            if self.tls.conn.is_handshaking() {
                self.tls.conn.complete_io(&mut self.tls.sock)?;
            }
            if self.tls.conn.is_handshaking() {
                return Err(io::ErrorKind::WouldBlock.into());
            }
            self.push()?;
            self.taken = self.tls.conn.writer().write(buf)?;
        }
        self.push()?;
        Ok(std::mem::take(&mut self.taken))
    }
    fn flush(&mut self) -> io::Result<()> {
        self.tls.flush()
    }
}
impl mio::Evented for RustlsMioStream {
    fn register(
        &self,
        poll: &mio::Poll,
        token: mio::Token,
        interest: mio::Ready,
        opts: mio::PollOpt,
    ) -> io::Result<()> {
        self.tls.sock.register(poll, token, interest, opts)
    }
    fn reregister(
        &self,
        poll: &mio::Poll,
        token: mio::Token,
        interest: mio::Ready,
        opts: mio::PollOpt,
    ) -> io::Result<()> {
        self.tls.sock.reregister(poll, token, interest, opts)
    }
    fn deregister(&self, poll: &mio::Poll) -> io::Result<()> {
        self.tls.sock.deregister(poll)
    }
}

/// Build the rustls root store: a caller-provided CA PEM (`VEJAS_AMQP_TLS_CA`, e.g.
/// a self-signed broker) when set, otherwise the bundled webpki roots.
fn root_store(ca_file: Option<&str>) -> Result<rustls::RootCertStore, String> {
    let mut roots = rustls::RootCertStore::empty();
    if let Some(ca) = ca_file {
        let f = std::fs::File::open(ca).map_err(|e| format!("open CA {ca}: {e}"))?;
        let certs = rustls_pemfile::certs(&mut BufReader::new(f))
            .collect::<Result<Vec<_>, _>>()
            .map_err(|e| format!("parse CA {ca}: {e}"))?;
        let (added, _) = roots.add_parsable_certificates(certs);
        if added == 0 {
            return Err(format!("no usable certificates in {ca}"));
        }
    } else {
        roots.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
    }
    Ok(roots)
}

/// TLS over `sock`, verifying the server against the CA (or the webpki roots)
/// with `server_name` as the SNI / certificate name.
pub fn wrap(sock: mio::net::TcpStream, server_name: &str, ca_file: Option<&str>) -> Result<RustlsMioStream, String> {
    let config = rustls::ClientConfig::builder()
        .with_root_certificates(root_store(ca_file)?)
        .with_no_client_auth();
    let name = rustls::pki_types::ServerName::try_from(server_name.to_string())
        .map_err(|_| format!("invalid TLS server name {server_name}"))?;
    let conn = rustls::ClientConnection::new(Arc::new(config), name)
        .map_err(|e| format!("rustls client init: {e}"))?;
    Ok(RustlsMioStream {
        tls: rustls::StreamOwned::new(conn, sock),
        taken: 0,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs::File;
    use std::net::{TcpListener, TcpStream};
    use std::thread;
    use std::time::{Duration, Instant};

    /// A certificate for localhost, its key and its authority: those of the
    /// runtime's tests.
    fn pem(name: &str) -> String {
        format!("{}/../../core/src/tests/tls/{name}", env!("CARGO_MANIFEST_DIR"))
    }

    /// A peer that shakes hands, reads nothing for a moment, then `len` bytes.
    fn slow_reader(listener: TcpListener, len: usize) -> thread::JoinHandle<Vec<u8>> {
        let open = |name: &str| BufReader::new(File::open(pem(name)).unwrap());
        let certs = rustls_pemfile::certs(&mut open("server.pem")).collect::<Result<Vec<_>, _>>().unwrap();
        let key = rustls_pemfile::private_key(&mut open("server-key.pem")).unwrap().unwrap();
        let config = rustls::ServerConfig::builder().with_no_client_auth().with_single_cert(certs, key).unwrap();
        thread::spawn(move || {
            let (sock, _) = listener.accept().unwrap();
            let mut tls = rustls::StreamOwned::new(rustls::ServerConnection::new(Arc::new(config)).unwrap(), sock);
            while tls.conn.is_handshaking() {
                tls.conn.complete_io(&mut tls.sock).unwrap();
            }
            thread::sleep(Duration::from_millis(300));
            let mut read = vec![0; len];
            tls.read_exact(&mut read).unwrap();
            read
        })
    }

    /// Written as amiquip writes, to a socket that has little room: what is
    /// said written is not here any more, and the peer reads each byte once.
    #[test]
    fn what_is_said_written_has_left_for_the_socket() {
        let sent: Vec<u8> = (0..1_000_000u32).map(|i| (i % 251) as u8).collect();
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let socket = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
        let reader = slow_reader(listener, sent.len());
        socket.set_nonblocking(true).unwrap();
        let socket = mio::net::TcpStream::from_stream(socket).unwrap();
        socket.set_send_buffer_size(8 << 10).unwrap();
        let mut stream = wrap(socket, "localhost", Some(&pem("ca.pem"))).unwrap();

        let (mut at, mut blocked, began) = (0, 0, Instant::now());
        while at < sent.len() {
            match stream.write(&sent[at..]) {
                Ok(n) => {
                    at += n;
                    assert!(!stream.tls.conn.wants_write(), "{at} bytes are said written, and the last ones are still here");
                }
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                    blocked += 1;
                    assert!(began.elapsed() < Duration::from_secs(60), "{at} bytes written in a minute");
                    thread::sleep(Duration::from_millis(1));
                }
                Err(e) => panic!("after {at} bytes: {e}"),
            }
        }
        assert!(blocked > 0, "the socket had room for all of it");
        assert!(reader.join().unwrap() == sent, "the peer did not read what was written");
    }
}
