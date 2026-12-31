//! Vejas patch: rustls 0.23, after upstream 0.12.2's module, with a
//! `ServerConfig` that the caller makes, and the limits of the listener held
//! over TLS: the connection's clock holds every read and write of the socket
//! under the stream, the handshake's included.

use crate::client::Opened;
use crate::connection::Connection;
use crate::util::refined_tcp_stream::{Clock, Stream as RefinedStream};
use std::error::Error;
use std::io::{Error as IoError, ErrorKind, Read, Write};
use std::net::{Shutdown, SocketAddr};
use std::sync::atomic::AtomicU64;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

/// Answered to what begins as a plain HTTP request, a letter, where a TLS
/// record begins with 0x16. No redirect: what was sent went out in clear.
const NOT_TLS: &[u8] = b"HTTP/1.1 400 Bad Request\r\nContent-Type: text/plain; charset=utf-8\r\n\
Content-Length: 35\r\nConnection: close\r\n\r\nthis port speaks TLS: use https://\n";

/// How long, and how much of, what a client in clear still sends is read
/// before its connection closes, so that the answer is not lost to a reset.
const NOT_TLS_LINGER: Duration = Duration::from_secs(1);
const NOT_TLS_PAUSE: Duration = Duration::from_millis(200);
const NOT_TLS_BYTES: usize = 64 * 1024;

/// The socket under a TLS stream.
pub(crate) struct Socket {
    conn: Connection,
    clock: Arc<Clock>,
    /// The stream is writing a response: its writes have a response's
    /// allowance, and nothing is read meanwhile. Otherwise a write is part of
    /// a read (the handshake, an alert) and is due by the read's deadline.
    writing: bool,
    /// Nothing was looked at yet of what the client sends.
    unseen: bool,
    /// Told why TLS ended the connection, once.
    refused: Option<Refused>,
}

/// Told the client's address, when it is still known, and rustls's error.
pub(crate) type Refused = fn(Option<SocketAddr>, &rustls::Error);

impl Socket {
    /// The first byte of the connection, on the connection's own thread.
    fn look(&mut self) -> std::io::Result<()> {
        let tcp = match &self.conn {
            Connection::Tcp(tcp) => tcp,
            #[cfg(unix)]
            Connection::Unix(_) => return Ok(()),
        };
        let mut first = [0u8; 1];
        if tcp.peek(&mut first)? == 0 || !first[0].is_ascii_alphabetic() {
            self.unseen = false;
            return Ok(());
        }
        self.conn.set_write_timeout(NOT_TLS_PAUSE);
        if self.conn.write_all(NOT_TLS).is_ok() {
            self.conn.shutdown(Shutdown::Write).ok();
            self.conn.set_read_timeout(NOT_TLS_PAUSE);
            let by = Instant::now() + NOT_TLS_LINGER;
            let (mut chunk, mut thrown) = ([0u8; 4096], 0);
            while thrown < NOT_TLS_BYTES && Instant::now() < by {
                match self.conn.read(&mut chunk) {
                    Ok(0) | Err(_) => break,
                    Ok(n) => thrown += n,
                }
            }
        }
        Err(IoError::new(ErrorKind::ConnectionAborted, "a request in clear"))
    }
}

impl Read for Socket {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        if self.writing {
            return Err(ErrorKind::WouldBlock.into());
        }
        if let Some(wait) = self.clock.read_budget()? {
            self.conn.set_read_timeout(wait);
        }
        if self.unseen {
            self.look()?;
        }
        self.conn.read(buf)
    }
}

impl Write for Socket {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        let conn = &self.conn;
        let wait = if self.writing {
            self.clock.write_budget(|| conn.unsent())?
        } else {
            self.clock.read_budget()?
        };
        if let Some(wait) = wait {
            self.conn.set_write_timeout(wait);
        }
        let n = self.conn.write(buf)?;
        if self.writing {
            self.clock.wrote(n);
        }
        Ok(n)
    }

    fn flush(&mut self) -> std::io::Result<()> {
        self.conn.flush()
    }
}

type Tls = rustls::StreamOwned<rustls::ServerConnection, Socket>;

/// A TLS connection, shared by its reading half and its writing half. A read
/// holds the lock: the connection's thread reads no next request before the
/// last one is answered (`client.secure()`).
#[derive(Clone)]
pub(crate) struct RustlsStream(Arc<Mutex<Tls>>);

impl RustlsStream {
    fn lock(&self) -> MutexGuard<'_, Tls> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    pub(crate) fn peer_addr(&mut self) -> std::io::Result<Option<SocketAddr>> {
        self.lock().sock.conn.peer_addr()
    }

    pub(crate) fn shutdown(&mut self, how: Shutdown) -> std::io::Result<()> {
        let mut tls = self.lock();
        let tls = &mut *tls;
        // the end of the stream is said, with no wait for a client that takes
        // nothing in
        if how == Shutdown::Write && !tls.conn.is_handshaking() {
            tls.conn.send_close_notify();
            if tls.sock.conn.set_nonblocking(true).is_ok() {
                tls.conn.write_tls(&mut tls.sock.conn).ok();
                tls.sock.conn.set_nonblocking(false).ok();
            }
        }
        tls.sock.conn.shutdown(how)
    }
}

impl Read for RustlsStream {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        let mut tls = self.lock();
        tls.sock.writing = false;
        match tls.read(buf) {
            // closed with no close_notify: the end, as in clear, where a
            // request's framing says whether it came whole
            Err(e) if e.kind() == ErrorKind::UnexpectedEof => Ok(0),
            Err(e) => {
                if let Some(why) = e.get_ref().and_then(|e| e.downcast_ref::<rustls::Error>()) {
                    if let Some(tell) = tls.sock.refused.take() {
                        tell(tls.sock.conn.peer_addr().ok().flatten(), why);
                    }
                }
                Err(e)
            }
            read => read,
        }
    }
}

impl Write for RustlsStream {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        let mut tls = self.lock();
        tls.sock.writing = true;
        loop {
            match tls.write(buf)? {
                // the stream's buffer is full: it goes out first
                0 if !buf.is_empty() => tls.flush()?,
                n => return Ok(n),
            }
        }
    }

    fn flush(&mut self) -> std::io::Result<()> {
        let mut tls = self.lock();
        tls.sock.writing = true;
        tls.flush()
    }
}

pub(crate) struct RustlsContext {
    config: Arc<std::sync::RwLock<Arc<rustls::ServerConfig>>>,
    epoch: Arc<AtomicU64>,
    refused: Refused,
}

impl RustlsContext {
    pub(crate) fn new(
        config: Arc<std::sync::RwLock<Arc<rustls::ServerConfig>>>,
        epoch: Arc<AtomicU64>,
        refused: Refused,
    ) -> Self {
        RustlsContext { config, epoch, refused }
    }

    /// Nothing is read or written here: the handshake is made by the first
    /// read, on the connection's thread.
    pub(crate) fn accept(
        &self,
        conn: Connection,
        clock: Arc<Clock>,
    ) -> Result<(RustlsStream, Opened), Box<dyn Error + Send + Sync + 'static>> {
        // The epoch FIRST, then the configuration: the caller writes the one
        // and then raises the other (`SslConfig::epoch`).
        let opened = Opened::under(&self.epoch);
        let config = self.config.read().unwrap_or_else(PoisonError::into_inner).clone();
        let connection = rustls::ServerConnection::new(config)?;
        // TLS 1.3's session tickets leave before the first answer, and a
        // client acknowledges them some 40 ms later.
        conn.set_nodelay();
        let socket = Socket {
            conn,
            clock,
            writing: false,
            unseen: true,
            refused: Some(self.refused),
        };
        let stream = RustlsStream(Arc::new(Mutex::new(rustls::StreamOwned::new(
            connection, socket,
        ))));
        Ok((stream, opened))
    }
}

impl From<RustlsStream> for RefinedStream {
    fn from(stream: RustlsStream) -> Self {
        Self::Https(stream)
    }
}
