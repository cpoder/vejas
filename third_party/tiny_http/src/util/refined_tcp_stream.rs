use std::convert::TryFrom;
use std::io::Result as IoResult;
use std::io::{Error as IoError, ErrorKind, Read, Write};
use std::net::{Shutdown, SocketAddr};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use crate::connection::Connection;
#[cfg(any(feature = "ssl-openssl", feature = "ssl-rustls"))]
use crate::ssl::SslStream;

pub(crate) enum Stream {
    Http(Connection),
    #[cfg(any(feature = "ssl-openssl", feature = "ssl-rustls"))]
    Https(SslStream),
}

impl Stream {
    /// Vejas patch: a second handle on the same socket, or the error that
    /// kept the system from making one (no descriptor left, `EMFILE`). The
    /// accept loop then closes that connection and goes on accepting.
    fn try_clone(&self) -> IoResult<Stream> {
        match self {
            Stream::Http(tcp_stream) => tcp_stream.try_clone().map(Stream::Http),
            #[cfg(any(feature = "ssl-openssl", feature = "ssl-rustls"))]
            Stream::Https(ssl_stream) => Ok(Stream::Https(ssl_stream.clone())),
        }
    }
}

impl From<Connection> for Stream {
    fn from(tcp_stream: Connection) -> Self {
        Stream::Http(tcp_stream)
    }
}

impl Stream {
    /// Vejas patch: the socket's timeouts. Over TLS the socket under the
    /// stream sets them (ssl/rustls.rs); a no-op over OpenSSL.
    fn set_read_timeout(&self, t: Duration) {
        match self {
            Stream::Http(c) => c.set_read_timeout(t),
            #[cfg(any(feature = "ssl-openssl", feature = "ssl-rustls"))]
            Stream::Https(_) => (),
        }
    }

    fn set_write_timeout(&self, t: Duration) {
        match self {
            Stream::Http(c) => c.set_write_timeout(t),
            #[cfg(any(feature = "ssl-openssl", feature = "ssl-rustls"))]
            Stream::Https(_) => (),
        }
    }

    /// Vejas patch: what the socket still holds of what was written to it;
    /// None over TLS, where the socket under the stream asks for itself.
    fn unsent(&self) -> Option<u64> {
        match self {
            Stream::Http(c) => c.unsent(),
            #[cfg(any(feature = "ssl-openssl", feature = "ssl-rustls"))]
            Stream::Https(_) => None,
        }
    }

    /// Vejas patch: the clock is applied to the socket under the stream, to
    /// the bytes that cross it, not to what is given to the stream.
    fn clocked_below(&self) -> bool {
        cfg!(feature = "ssl-rustls") && self.secure()
    }

    fn secure(&self) -> bool {
        match self {
            Stream::Http(_) => false,
            #[cfg(any(feature = "ssl-openssl", feature = "ssl-rustls"))]
            Stream::Https(_) => true,
        }
    }

    fn peer_addr(&mut self) -> IoResult<Option<SocketAddr>> {
        match self {
            Stream::Http(tcp_stream) => tcp_stream.peer_addr(),
            #[cfg(any(feature = "ssl-openssl", feature = "ssl-rustls"))]
            Stream::Https(ssl_stream) => ssl_stream.peer_addr(),
        }
    }

    fn shutdown(&mut self, how: Shutdown) -> IoResult<()> {
        match self {
            Stream::Http(tcp_stream) => tcp_stream.shutdown(how),
            #[cfg(any(feature = "ssl-openssl", feature = "ssl-rustls"))]
            Stream::Https(ssl_stream) => ssl_stream.shutdown(how),
        }
    }
}

impl Read for Stream {
    fn read(&mut self, buf: &mut [u8]) -> IoResult<usize> {
        match self {
            Stream::Http(tcp_stream) => tcp_stream.read(buf),
            #[cfg(any(feature = "ssl-openssl", feature = "ssl-rustls"))]
            Stream::Https(ssl_stream) => ssl_stream.read(buf),
        }
    }
}

impl Write for Stream {
    fn write(&mut self, buf: &[u8]) -> IoResult<usize> {
        match self {
            Stream::Http(tcp_stream) => tcp_stream.write(buf),
            #[cfg(any(feature = "ssl-openssl", feature = "ssl-rustls"))]
            Stream::Https(ssl_stream) => ssl_stream.write(buf),
        }
    }

    fn flush(&mut self) -> IoResult<()> {
        match self {
            Stream::Http(tcp_stream) => tcp_stream.flush(),
            #[cfg(any(feature = "ssl-openssl", feature = "ssl-rustls"))]
            Stream::Https(ssl_stream) => ssl_stream.flush(),
        }
    }
}

pub struct RefinedTcpStream {
    stream: Stream,
    close_read: bool,
    close_write: bool,
    clock: Option<Arc<Clock>>,
}

/// Vejas patch: the slowest a response may be written, once its first byte is,
/// on top of the timeout: a client must take in at least this many bytes a
/// second.
const MIN_WRITE_RATE: u64 = 16 * 1024;

/// Vejas patch: the deadlines a connection's reads and writes are held to.
///
/// A read waits at most until the read deadline the connection set (for the
/// request head and body together), never past it: the socket's timeout is
/// set to what is left before each read. While a body is read, each read
/// also waits at most the body's pause bound for its first byte. A write (a
/// response, up to its flush) may take the timeout plus one second per
/// `MIN_WRITE_RATE` bytes that have left the socket since it began, in all,
/// however it is spread. What has left is what was written, less what the
/// socket still holds (`Connection::unsent`), so a client that takes nothing
/// in gets the timeout, however much the server's kernel took. Where the
/// socket does not say what it holds (off Linux), what was written counts.
/// Each read and write also waits at most the timeout. Over TLS the same
/// clock holds the socket under the stream, and counts its bytes
/// (ssl/rustls.rs); over OpenSSL, nothing applies but what was set when the
/// connection was accepted.
pub(crate) struct Clock {
    base: Instant,
    timeout: Option<Duration>,
    /// nanoseconds after `base`, plus one; 0: none
    read_by: AtomicU64,
    /// the longest one read waits, in nanoseconds plus one; 0: no bound of
    /// its own
    read_pause: AtomicU64,
    /// when the write in progress began (as above); 0: none
    write_from: AtomicU64,
    written: AtomicU64,
    /// what the socket held unsent when the write in progress began, plus
    /// one; 0: it did not say
    held_from: AtomicU64,
}

/// Vejas patch: what has left a socket since a write began: what it held
/// unsent then, and what was written since, less what it holds now. Bytes an
/// earlier response left in the socket count when they leave during this
/// one. Where the socket does not say what it holds, what was written.
fn sent(written: u64, held_then: Option<u64>, held_now: Option<u64>) -> u64 {
    match (held_then, held_now) {
        (Some(then), Some(now)) => then.saturating_add(written).saturating_sub(now),
        _ => written,
    }
}

impl Clock {
    pub(crate) fn new(timeout: Option<Duration>) -> Arc<Clock> {
        Arc::new(Clock {
            base: Instant::now(),
            timeout,
            read_by: AtomicU64::new(0),
            read_pause: AtomicU64::new(0),
            write_from: AtomicU64::new(0),
            written: AtomicU64::new(0),
            held_from: AtomicU64::new(0),
        })
    }

    fn stamp(&self, at: Instant) -> u64 {
        let n = at.saturating_duration_since(self.base).as_nanos();
        u64::try_from(n).unwrap_or(u64::MAX - 1).saturating_add(1)
    }

    fn at(&self, stamp: u64) -> Option<Instant> {
        match stamp {
            0 => None,
            n => self.base.checked_add(Duration::from_nanos(n - 1)),
        }
    }

    /// Reads from now on must be done within `d` (the timeout when `None`).
    /// Returns the deadline set.
    pub(crate) fn read_within(&self, d: Option<Duration>) -> Option<Instant> {
        let by = d
            .or(self.timeout)
            .and_then(|d| Instant::now().checked_add(d));
        self.read_until(by, None);
        by
    }

    /// Reads from now on must be done by `by` (none: no deadline of their
    /// own), and each waits at most `pause` for its first byte (none: no
    /// bound of its own).
    pub(crate) fn read_until(&self, by: Option<Instant>, pause: Option<Duration>) {
        self.read_by.store(by.map_or(0, |b| self.stamp(b)), Ordering::SeqCst);
        let pause = pause.map_or(0, |p| {
            u64::try_from(p.as_nanos()).unwrap_or(u64::MAX - 1).saturating_add(1)
        });
        self.read_pause.store(pause, Ordering::SeqCst);
    }

    /// What a read may still wait; past the deadline, `TimedOut`.
    pub(crate) fn read_budget(&self) -> IoResult<Option<Duration>> {
        let left = match self.at(self.read_by.load(Ordering::SeqCst)) {
            Some(by) => match by.checked_duration_since(Instant::now()) {
                Some(left) if !left.is_zero() => Some(left),
                _ => return Err(IoError::new(ErrorKind::TimedOut, "read deadline passed")),
            },
            None => None,
        };
        let pause = match self.read_pause.load(Ordering::SeqCst) {
            0 => None,
            n => Some(Duration::from_nanos(n - 1)),
        };
        Ok(min_some(min_some(left, self.timeout), pause))
    }

    /// What a write may still wait; past the allowance, `TimedOut`. `unsent`
    /// asks the socket what it still holds of what was written to it.
    pub(crate) fn write_budget(&self, unsent: impl FnOnce() -> Option<u64>) -> IoResult<Option<Duration>> {
        let timeout = match self.timeout {
            Some(t) => t,
            None => return Ok(None),
        };
        let held = unsent();
        let now = Instant::now();
        let from = match self.at(self.write_from.load(Ordering::SeqCst)) {
            Some(from) => from,
            None => {
                self.write_from.store(self.stamp(now), Ordering::SeqCst);
                self.written.store(0, Ordering::SeqCst);
                self.held_from
                    .store(held.map_or(0, |h| h.saturating_add(1)), Ordering::SeqCst);
                now
            }
        };
        let left_socket = sent(
            self.written.load(Ordering::SeqCst),
            self.held_from.load(Ordering::SeqCst).checked_sub(1),
            held,
        );
        let rate = Duration::from_secs(left_socket / MIN_WRITE_RATE);
        let by = from.checked_add(timeout.saturating_add(rate));
        match by.and_then(|by| by.checked_duration_since(now)) {
            Some(left) if !left.is_zero() => Ok(Some(left.min(timeout))),
            None if by.is_none() => Ok(Some(timeout)),
            _ => Err(IoError::new(ErrorKind::TimedOut, "write deadline passed")),
        }
    }
}

impl Clock {
    /// Bytes of the write in progress that the socket took.
    pub(crate) fn wrote(&self, n: usize) {
        self.written.fetch_add(n as u64, Ordering::SeqCst);
    }
}

fn min_some(a: Option<Duration>, b: Option<Duration>) -> Option<Duration> {
    match (a, b) {
        (Some(a), Some(b)) => Some(a.min(b)),
        (a, None) => a,
        (None, b) => b,
    }
}

/// Vejas patch: a socket timeout on Linux reads as `WouldBlock`; it is a timeout.
fn timed_out(e: IoError) -> IoError {
    if e.kind() == ErrorKind::WouldBlock {
        IoError::new(ErrorKind::TimedOut, e)
    } else {
        e
    }
}

impl RefinedTcpStream {
    /// The read half and the write half of a connection.
    ///
    /// Vejas patch: an error when the socket cannot be duplicated (see
    /// `Stream::try_clone`).
    pub(crate) fn new<S>(
        stream: S,
        clock: Option<Arc<Clock>>,
    ) -> IoResult<(RefinedTcpStream, RefinedTcpStream)>
    where
        S: Into<Stream>,
    {
        let stream: Stream = stream.into();

        let (read, write) = (stream.try_clone()?, stream);

        let read = RefinedTcpStream {
            stream: read,
            close_read: true,
            close_write: false,
            clock: clock.clone(),
        };

        let write = RefinedTcpStream {
            stream: write,
            close_read: false,
            close_write: true,
            clock,
        };

        Ok((read, write))
    }

    /// Returns true if this struct wraps around a secure connection.
    #[inline]
    pub(crate) fn secure(&self) -> bool {
        self.stream.secure()
    }

    pub(crate) fn peer_addr(&mut self) -> IoResult<Option<SocketAddr>> {
        self.stream.peer_addr()
    }

    /// Vejas patch: the clock this connection's reads and writes are held to.
    pub(crate) fn clock(&self) -> Option<Arc<Clock>> {
        self.clock.clone()
    }
}

impl Drop for RefinedTcpStream {
    fn drop(&mut self) {
        if self.close_read {
            self.stream.shutdown(Shutdown::Read).ok();
        }

        if self.close_write {
            self.stream.shutdown(Shutdown::Write).ok();
        }
    }
}

impl Read for RefinedTcpStream {
    fn read(&mut self, buf: &mut [u8]) -> IoResult<usize> {
        if let Some(clock) = &self.clock {
            if let Some(wait) = clock.read_budget()? {
                self.stream.set_read_timeout(wait);
            }
        }
        self.stream.read(buf).map_err(timed_out)
    }
}

impl Write for RefinedTcpStream {
    fn write(&mut self, buf: &[u8]) -> IoResult<usize> {
        if let Some(clock) = self.clock.as_ref().filter(|_| !self.stream.clocked_below()) {
            let stream = &self.stream;
            if let Some(wait) = clock.write_budget(|| stream.unsent())? {
                self.stream.set_write_timeout(wait);
            }
        }
        let n = self.stream.write(buf).map_err(timed_out)?;
        if let Some(clock) = self.clock.as_ref().filter(|_| !self.stream.clocked_below()) {
            clock.wrote(n);
        }
        Ok(n)
    }

    fn flush(&mut self) -> IoResult<()> {
        let done = self.stream.flush().map_err(timed_out);
        // the write in progress is over: the next one has its own allowance
        if let Some(clock) = &self.clock {
            clock.write_from.store(0, Ordering::SeqCst);
        }
        done
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const K: u64 = 1024;

    #[test]
    fn what_left_a_socket_is_what_it_no_longer_holds() {
        // the kernel took a MiB, and the peer took in none of it
        assert_eq!(sent(1024 * K, Some(0), Some(1024 * K)), 0);
        // the peer took in 32 KiB of it
        assert_eq!(sent(1024 * K, Some(0), Some(992 * K)), 32 * K);
        // held from an earlier response, taken in during this one: it left
        assert_eq!(sent(64 * K, Some(512 * K), Some(0)), 576 * K);
        // where the socket does not say what it holds, what was written
        assert_eq!(sent(1024 * K, None, None), 1024 * K);
        assert_eq!(sent(1024 * K, None, Some(0)), 1024 * K);
        assert_eq!(sent(1024 * K, Some(0), None), 1024 * K);
    }

    #[test]
    fn a_write_gets_a_second_for_each_16_kib_that_left_since_it_began() {
        let timeout = Duration::from_millis(50);
        let budget = |clock: &Clock, held: u64| clock.write_budget(|| Some(held));
        let pause = || std::thread::sleep(Duration::from_millis(80));
        // The kernel took 32 KiB and still holds them all: past the timeout,
        // the write is over.
        let clock = Clock::new(Some(timeout));
        assert_eq!(budget(&clock, 0).unwrap(), Some(timeout));
        clock.written.fetch_add(32 * K, Ordering::SeqCst);
        pause();
        assert_eq!(
            budget(&clock, 32 * K).unwrap_err().kind(),
            ErrorKind::TimedOut
        );
        // The client took the 32 KiB in: two seconds more.
        let clock = Clock::new(Some(timeout));
        assert_eq!(budget(&clock, 0).unwrap(), Some(timeout));
        clock.written.fetch_add(32 * K, Ordering::SeqCst);
        pause();
        assert_eq!(budget(&clock, 0).unwrap(), Some(timeout));
        // The next write (after a flush) starts from what the socket holds
        // then: 500 KiB of the response before, of which 32 KiB leave during
        // this one, with its own 16 KiB still held.
        clock.write_from.store(0, Ordering::SeqCst);
        assert_eq!(budget(&clock, 500 * K).unwrap(), Some(timeout));
        clock.written.fetch_add(16 * K, Ordering::SeqCst);
        pause();
        assert_eq!(budget(&clock, 484 * K).unwrap(), Some(timeout));
        // ... and none of it leaves during the next one.
        clock.write_from.store(0, Ordering::SeqCst);
        assert_eq!(budget(&clock, 484 * K).unwrap(), Some(timeout));
        clock.written.fetch_add(16 * K, Ordering::SeqCst);
        pause();
        assert_eq!(
            budget(&clock, 500 * K).unwrap_err().kind(),
            ErrorKind::TimedOut
        );
    }

    /// A client that never reads, whose socket takes in 4 KiB or so: its
    /// receive buffer is set before it connects, as a client may set it.
    #[cfg(target_os = "linux")]
    #[allow(unsafe_code)]
    fn client_that_never_reads(port: u16) -> std::net::TcpStream {
        use std::os::unix::io::FromRawFd;
        let size: libc::c_int = 4096;
        let addr = libc::sockaddr_in {
            sin_family: libc::AF_INET as libc::sa_family_t,
            sin_port: port.to_be(),
            sin_addr: libc::in_addr {
                s_addr: u32::from_ne_bytes([127, 0, 0, 1]),
            },
            sin_zero: [0; 8],
        };
        // SAFETY: a socket of the test's own, and a size and an address that
        // live across the calls reading them; the stream then owns the socket.
        unsafe {
            let fd = libc::socket(libc::AF_INET, libc::SOCK_STREAM | libc::SOCK_CLOEXEC, 0);
            assert!(fd >= 0, "socket");
            let set = libc::setsockopt(
                fd,
                libc::SOL_SOCKET,
                libc::SO_RCVBUF,
                &size as *const libc::c_int as *const libc::c_void,
                std::mem::size_of::<libc::c_int>() as libc::socklen_t,
            );
            assert_eq!(set, 0, "SO_RCVBUF");
            let connected = libc::connect(
                fd,
                &addr as *const libc::sockaddr_in as *const libc::sockaddr,
                std::mem::size_of::<libc::sockaddr_in>() as libc::socklen_t,
            );
            assert_eq!(connected, 0, "connect");
            std::net::TcpStream::from_raw_fd(fd)
        }
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn a_client_that_takes_nothing_in_gets_the_timeout_however_much_was_written() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let client = client_that_never_reads(listener.local_addr().unwrap().port());
        let (server, _) = listener.accept().unwrap();
        let timeout = Duration::from_secs(1);
        let (_read, mut write) =
            RefinedTcpStream::new(Connection::from(server), Some(Clock::new(Some(timeout)))).unwrap();
        let chunk = vec![b'x'; 64 * 1024];
        let (start, mut written) = (Instant::now(), 0u64);
        // A response's writers write again after a write fails (a flush on
        // drop does), and each try may wait: the allowance bounds them all.
        let spent = loop {
            match write.write(&chunk) {
                Ok(n) => written += n as u64,
                Err(e) if e.to_string() == "write deadline passed" => break start.elapsed(),
                Err(_) => {}
            }
            assert!(
                start.elapsed() < Duration::from_secs(10),
                "still writing after 10 s, with {} bytes written",
                written
            );
        };
        let held = write
            .stream
            .unsent()
            .expect("the socket says what it holds");
        let taken_in = written.saturating_sub(held);
        // The kernel took far more than the client: counting what was written,
        // the allowance would be some seconds longer than what is spent here.
        assert!(
            written > taken_in + 8 * MIN_WRITE_RATE,
            "the kernel took {} bytes and the client {}: too close to tell",
            written,
            taken_in
        );
        let allowance = timeout + Duration::from_secs(taken_in / MIN_WRITE_RATE);
        assert!(
            spent < allowance + Duration::from_millis(1500),
            "{:?} spent for a client that took in {} of {} bytes (allowance {:?})",
            spent,
            taken_in,
            written,
            allowance
        );
        drop(client);
    }
}
