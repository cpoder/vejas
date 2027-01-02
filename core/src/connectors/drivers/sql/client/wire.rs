//! The connection's bytes: a TCP socket, in clear or under TLS, where every
//! wait ends at one instant, and the messages that come on it.

use std::io::{self, Read, Write};
use std::net::{IpAddr, Shutdown, SocketAddr, TcpStream, ToSocketAddrs};
use std::sync::{mpsc, Arc};
use std::time::{Duration, Instant};

use rustls::pki_types::ServerName;
use rustls::{ClientConfig, ClientConnection};

/// The longest message of a server that is read.
pub(super) const LONGEST: usize = 64 << 20;
/// How long a write waits before it looks for what the server has said.
const SLICE: Duration = Duration::from_millis(20);
/// The most that is read ahead while writing.
const AHEAD: usize = LONGEST;

pub(super) struct Wire {
    socket: TcpStream,
    tls: Option<Box<ClientConnection>>,
    /// What has come and is not read yet begins at `at`.
    got: Vec<u8>,
    at: usize,
    /// Where every wait ends.
    pub(super) until: Instant,
}

/// What is left of the time, or the error of its end.
fn left(until: Instant) -> io::Result<Duration> {
    let left = until.saturating_duration_since(Instant::now());
    if left.is_zero() {
        return Err(io::ErrorKind::TimedOut.into());
    }
    Ok(left)
}

fn closed() -> io::Error {
    io::ErrorKind::UnexpectedEof.into()
}

fn tls_error(e: rustls::Error) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, e)
}

fn no_message(kind: u8, length: usize) -> io::Error {
    let why = format!("a message {:?} of {length} bytes, which is none of the protocol's", kind as char);
    io::Error::new(io::ErrorKind::InvalidData, why)
}

/// A socket whose every read and write ends at `until`: what the handshake of
/// TLS calls as many times as it needs.
struct Timed<'a> {
    socket: &'a TcpStream,
    until: Instant,
}

impl Read for Timed<'_> {
    fn read(&mut self, out: &mut [u8]) -> io::Result<usize> {
        self.socket.set_read_timeout(Some(left(self.until)?))?;
        self.socket.read(out).map_err(timed)
    }
}

impl Write for Timed<'_> {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.socket.set_write_timeout(Some(left(self.until)?))?;
        self.socket.write(bytes).map_err(timed)
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

/// The end of a socket's own time limit, said as the end of ours.
fn timed(e: io::Error) -> io::Error {
    match e.kind() {
        io::ErrorKind::WouldBlock => io::ErrorKind::TimedOut.into(),
        _ => e,
    }
}

/// The addresses of a name. The system's resolver takes no time limit: it is
/// asked on a thread of its own, which is left behind when it is too slow.
fn resolve(host: &str, port: u16, until: Instant) -> io::Result<Vec<SocketAddr>> {
    if let Ok(ip) = host.parse::<IpAddr>() {
        return Ok(vec![SocketAddr::new(ip, port)]);
    }
    let (said, heard) = mpsc::channel();
    let host = host.to_string();
    std::thread::Builder::new().name("sql-resolve".into()).spawn(move || {
        let _ = said.send((host.as_str(), port).to_socket_addrs().map(|found| found.collect::<Vec<_>>()));
    })?;
    heard.recv_timeout(left(until)?).map_err(|_| io::Error::from(io::ErrorKind::TimedOut))?
}

impl Wire {
    /// A socket to `host`, whose addresses share the time that is left.
    pub(super) fn connect(host: &str, port: u16, until: Instant) -> io::Result<Wire> {
        let addresses = resolve(host, port, until)?;
        let mut failed = io::Error::new(io::ErrorKind::NotFound, "the name has no address");
        for (i, address) in addresses.iter().enumerate() {
            let share = left(until)? / (addresses.len() - i) as u32;
            match TcpStream::connect_timeout(address, share.max(Duration::from_millis(1))) {
                Ok(socket) => {
                    socket.set_nodelay(true)?;
                    return Ok(Wire { socket, tls: None, got: Vec::new(), at: 0, until });
                }
                Err(e) => failed = e,
            }
        }
        Err(failed)
    }

    /// A wire on which `got` has come already.
    #[cfg(test)]
    pub(super) fn given(socket: TcpStream, got: Vec<u8>, until: Instant) -> Wire {
        Wire { socket, tls: None, got, at: 0, until }
    }

    /// The memory that what was read takes.
    #[cfg(test)]
    pub(super) fn held(&self) -> usize {
        self.got.capacity()
    }

    /// The one byte that answers the request of TLS. No more is read: what
    /// comes before the handshake is not protected.
    pub(super) fn byte(&mut self) -> io::Result<u8> {
        let mut byte = [0u8; 1];
        let mut socket = Timed { socket: &self.socket, until: self.until };
        match socket.read(&mut byte)? {
            0 => Err(closed()),
            _ => Ok(byte[0]),
        }
    }

    /// The handshake of TLS; the certificate is for `host`.
    pub(super) fn secure(&mut self, config: Arc<ClientConfig>, host: &str) -> io::Result<()> {
        let name = ServerName::try_from(host.to_string())
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "the host is no name that a certificate can be for"))?;
        let mut tls = ClientConnection::new(config, name).map_err(tls_error)?;
        let mut socket = Timed { socket: &self.socket, until: self.until };
        while tls.is_handshaking() {
            left(self.until)?;
            tls.complete_io(&mut socket)?;
        }
        self.tls = Some(Box::new(tls));
        Ok(())
    }

    pub(super) fn secured(&self) -> bool {
        self.tls.is_some()
    }

    /// Writes all of `bytes`. A server that answers while it is still being
    /// written to stops reading when nobody reads its answers: they are read
    /// ahead whenever the write has to wait.
    pub(super) fn send(&mut self, bytes: &[u8]) -> io::Result<()> {
        if self.tls.is_none() {
            let mut sent = 0;
            while sent < bytes.len() {
                self.socket.set_write_timeout(Some(left(self.until)?.min(SLICE)))?;
                match self.socket.write(&bytes[sent..]) {
                    Ok(0) => return Err(closed()),
                    Ok(n) => sent += n,
                    Err(e) => self.waited(e)?,
                }
            }
            return Ok(());
        }
        for part in bytes.chunks(16 * 1024) {
            if let Some(tls) = self.tls.as_mut() {
                tls.writer().write_all(part)?;
            }
            while self.tls.as_ref().is_some_and(|tls| tls.wants_write()) {
                self.socket.set_write_timeout(Some(left(self.until)?.min(SLICE)))?;
                let Some(tls) = self.tls.as_mut() else { break };
                match tls.write_tls(&mut self.socket) {
                    Ok(0) => return Err(closed()),
                    Ok(_) => {}
                    Err(e) => self.waited(e)?,
                }
            }
        }
        Ok(())
    }

    /// A write that did not go through: to be tried again, or the end.
    fn waited(&mut self, e: io::Error) -> io::Result<()> {
        match e.kind() {
            io::ErrorKind::Interrupted => Ok(()),
            io::ErrorKind::WouldBlock | io::ErrorKind::TimedOut => self.read_ahead(),
            _ => Err(e),
        }
    }

    /// Takes in what is there to read now, without a wait.
    fn read_ahead(&mut self) -> io::Result<()> {
        self.socket.set_nonblocking(true)?;
        let read = self.take_in();
        self.socket.set_nonblocking(false)?;
        match read {
            // nothing more there; an end is found by the write, or by the next read
            Err(e) if e.kind() != io::ErrorKind::InvalidData => Ok(()),
            other => other,
        }
    }

    fn take_in(&mut self) -> io::Result<()> {
        let mut chunk = [0u8; 16 * 1024];
        while self.got.len() - self.at < AHEAD {
            left(self.until)?;
            match self.tls.as_mut() {
                None => match self.socket.read(&mut chunk)? {
                    0 => break,
                    n => self.got.extend_from_slice(&chunk[..n]),
                },
                Some(tls) => {
                    let n = tls.read_tls(&mut self.socket)?;
                    tls.process_new_packets().map_err(tls_error)?;
                    while let Ok(n @ 1..) = tls.reader().read(&mut chunk) {
                        self.got.extend_from_slice(&chunk[..n]);
                    }
                    if n == 0 {
                        break;
                    }
                }
            }
        }
        Ok(())
    }

    /// Waits for more bytes, and adds them.
    fn fill(&mut self) -> io::Result<()> {
        let mut chunk = [0u8; 16 * 1024];
        loop {
            let wait = left(self.until)?;
            let read = match self.tls.as_mut() {
                None => {
                    self.socket.set_read_timeout(Some(wait))?;
                    self.socket.read(&mut chunk)
                }
                Some(tls) => match tls.reader().read(&mut chunk) {
                    Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                        let mut socket = Timed { socket: &self.socket, until: self.until };
                        if tls.wants_write() {
                            tls.write_tls(&mut socket)?;
                        }
                        // its end is told by the reader, at the next turn
                        match tls.read_tls(&mut socket) {
                            Ok(_) => {
                                tls.process_new_packets().map_err(tls_error)?;
                            }
                            Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
                            Err(e) => return Err(e),
                        }
                        continue;
                    }
                    read => read,
                },
            };
            match read {
                Ok(0) => return Err(closed()),
                Ok(n) => {
                    self.got.extend_from_slice(&chunk[..n]);
                    return Ok(());
                }
                Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
                Err(e) => return Err(timed(e)),
            }
        }
    }

    /// The type of the next message and the length that it says, which stands
    /// before its body and counts itself. Nothing is taken.
    pub(super) fn head(&mut self) -> io::Result<(u8, usize)> {
        while self.got.len() - self.at < 5 {
            self.fill()?;
        }
        let head = &self.got[self.at..self.at + 5];
        Ok((head[0], u32::from_be_bytes([head[1], head[2], head[3], head[4]]) as usize))
    }

    /// The next message: its type and its body. The memory it takes grows with
    /// what has come, never with the length that it says.
    pub(super) fn message(&mut self) -> io::Result<(u8, Vec<u8>)> {
        let (kind, length) = self.head()?;
        if !(4..=LONGEST).contains(&length) {
            return Err(no_message(kind, length));
        }
        while self.got.len() - self.at < 1 + length {
            self.fill()?;
        }
        let body = self.got[self.at + 5..self.at + 1 + length].to_vec();
        self.read(1 + length);
        Ok((kind, body))
    }

    /// Passes over the next message, however long it is: none of it is kept.
    pub(super) fn skip(&mut self) -> io::Result<()> {
        let (kind, length) = self.head()?;
        if length < 4 {
            return Err(no_message(kind, length));
        }
        let mut rest = 1 + length;
        loop {
            let here = rest.min(self.got.len() - self.at);
            self.read(here);
            rest -= here;
            if rest == 0 {
                return Ok(());
            }
            self.fill()?;
        }
    }

    /// The next `n` bytes, which have come, are read: what was read is let go
    /// once it is half of what is held.
    fn read(&mut self, n: usize) {
        self.at += n;
        if self.at * 2 >= self.got.len() {
            self.got.drain(..self.at);
            self.at = 0;
            if self.got.capacity() > 1 << 20 && self.got.len() < 1 << 16 {
                self.got.shrink_to(1 << 16);
            }
        }
    }

    /// The next message, when one has come or has begun to. None when nothing
    /// has: it is not waited for. An error when the connection has ended.
    pub(super) fn heard(&mut self) -> io::Result<Option<(u8, Vec<u8>)>> {
        if self.at == self.got.len() {
            self.socket.set_nonblocking(true)?;
            let read = self.take_in();
            self.socket.set_nonblocking(false)?;
            if self.at == self.got.len() {
                return match read {
                    Err(e) if matches!(e.kind(), io::ErrorKind::WouldBlock | io::ErrorKind::Interrupted) => Ok(None),
                    read => Err(read.err().unwrap_or_else(closed)),
                };
            }
        }
        self.message().map(Some)
    }

    /// Whether nothing waits to be read: no byte, and no end.
    pub(super) fn quiet(&mut self) -> bool {
        if self.at < self.got.len() || self.socket.set_nonblocking(true).is_err() {
            return false;
        }
        let quiet = matches!(self.socket.peek(&mut [0u8; 1]), Err(e) if e.kind() == io::ErrorKind::WouldBlock);
        self.socket.set_nonblocking(false).is_ok() && quiet
    }

    /// Ends the connection.
    pub(super) fn close(&mut self) {
        let _ = self.socket.shutdown(Shutdown::Both);
    }

    /// Says goodbye if that can be done at once.
    pub(super) fn part(&mut self, bytes: &[u8]) {
        self.until = Instant::now() + SLICE;
        if self.send(bytes).is_ok() {
            if let Some(tls) = self.tls.as_mut() {
                tls.send_close_notify();
                let _ = tls.write_tls(&mut self.socket);
            }
        }
    }
}
