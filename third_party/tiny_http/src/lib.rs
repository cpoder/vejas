//! # Simple usage
//!
//! ## Creating the server
//!
//! The easiest way to create a server is to call `Server::http()`.
//!
//! The `http()` function returns an `IoResult<Server>` which will return an error
//! in the case where the server creation fails (for example if the listening port is already
//! occupied).
//!
//! ```no_run
//! let server = tiny_http::Server::http("0.0.0.0:0").unwrap();
//! ```
//!
//! A newly-created `Server` will immediately start listening for incoming connections and HTTP
//! requests.
//!
//! ## Receiving requests
//!
//! Calling `server.recv()` will block until the next request is available.
//! This function returns an `IoResult<Request>`, so you need to handle the possible errors.
//!
//! ```no_run
//! # let server = tiny_http::Server::http("0.0.0.0:0").unwrap();
//!
//! loop {
//!     // blocks until the next request is received
//!     let request = match server.recv() {
//!         Ok(rq) => rq,
//!         Err(e) => { println!("error: {}", e); break }
//!     };
//!
//!     // do something with the request
//!     // ...
//! }
//! ```
//!
//! In a real-case scenario, you will probably want to spawn multiple worker tasks and call
//! `server.recv()` on all of them. Like this:
//!
//! ```no_run
//! # use std::sync::Arc;
//! # use std::thread;
//! # let server = tiny_http::Server::http("0.0.0.0:0").unwrap();
//! let server = Arc::new(server);
//! let mut guards = Vec::with_capacity(4);
//!
//! for _ in (0 .. 4) {
//!     let server = server.clone();
//!
//!     let guard = thread::spawn(move || {
//!         loop {
//!             let rq = server.recv().unwrap();
//!
//!             // ...
//!         }
//!     });
//!
//!     guards.push(guard);
//! }
//! ```
//!
//! If you don't want to block, you can call `server.try_recv()` instead.
//!
//! ## Handling requests
//!
//! The `Request` object returned by `server.recv()` contains informations about the client's request.
//! The most useful methods are probably `request.method()` and `request.url()` which return
//! the requested method (`GET`, `POST`, etc.) and url.
//!
//! To handle a request, you need to create a `Response` object. See the docs of this object for
//! more infos. Here is an example of creating a `Response` from a file:
//!
//! ```no_run
//! # use std::fs::File;
//! # use std::path::Path;
//! let response = tiny_http::Response::from_file(File::open(&Path::new("image.png")).unwrap());
//! ```
//!
//! All that remains to do is call `request.respond()`:
//!
//! ```no_run
//! # use std::fs::File;
//! # use std::path::Path;
//! # let server = tiny_http::Server::http("0.0.0.0:0").unwrap();
//! # let request = server.recv().unwrap();
//! # let response = tiny_http::Response::from_file(File::open(&Path::new("image.png")).unwrap());
//! let _ = request.respond(response);
//! ```
// Vejas patch: denied, not forbidden, so that the one system call the crate
// makes itself (`Connection::unsent`, a socket's send queue) is allowed where
// it is, and nowhere else.
#![deny(unsafe_code)]
#![deny(rust_2018_idioms)]
#![allow(clippy::match_like_matches_macro)]

#[cfg(feature = "ssl-openssl")]
use zeroize::Zeroizing;

use std::error::Error;
use std::io::Error as IoError;
use std::io::ErrorKind as IoErrorKind;
use std::io::Result as IoResult;
use std::net::{Shutdown, TcpStream, ToSocketAddrs};
use std::panic::{self, AssertUnwindSafe};
use std::sync::atomic::{AtomicBool, AtomicUsize};
use std::sync::atomic::Ordering::Relaxed;
use std::sync::mpsc;
use std::sync::Arc;
use std::thread;
use std::time::Duration;

use client::ClientConnection;
use connection::Connection;
use util::MessagesQueue;

pub use common::{HTTPVersion, Header, HeaderField, Method, StatusCode};
pub use connection::{ConfigListenAddr, ListenAddr, Listener};
pub use request::{ReadWrite, Request};
pub use response::{Response, ResponseBox};
pub use test::TestRequest;
pub use util::BodyTooLarge;
pub use util::{AddressSlot, ByAddress};

mod client;
mod common;
mod connection;
mod request;
mod response;
mod ssl;
mod test;
mod util;

/// The main class of this library.
///
/// Destroying this object will immediately close the listening socket and the reading
///  part of all the client's connections. Requests that have already been returned by
///  the `recv()` function will not close and the responses will be transferred to the client.
pub struct Server {
    // should be false as long as the server exists
    // when set to true, all the subtasks will close within a few hundreds ms
    close: Arc<AtomicBool>,

    // queue for messages received by child threads
    messages: Arc<MessagesQueue<Message>>,

    // result of TcpListener::local_addr()
    listening_addr: ListenAddr,
}

enum Message {
    Error(IoError),
    NewRequest(Request),
}

impl From<IoError> for Message {
    fn from(e: IoError) -> Message {
        Message::Error(e)
    }
}

impl From<Request> for Message {
    fn from(rq: Request) -> Message {
        Message::NewRequest(rq)
    }
}

/// Vejas patch: what the accept loop did with a connection it accepted.
enum Taken {
    /// Given to a thread, or closed by a TLS handshake that failed.
    Served,
    /// Closed at once: a bound is reached, for this reason.
    Refused(&'static str),
}

// this trait is to make sure that Server implements Share and Send
#[doc(hidden)]
trait MustBeShareDummy: Sync + Send {}
#[doc(hidden)]
impl MustBeShareDummy for Server {}

pub struct IncomingRequests<'a> {
    server: &'a Server,
}

/// Represents the parameters required to create a server.
#[derive(Debug, Clone)]
pub struct ServerConfig {
    /// The addresses to try to listen to.
    pub addr: ConfigListenAddr,

    /// If `Some`, then the server will use SSL to encode the communications.
    pub ssl: Option<SslConfig>,

    /// Vejas patch: the bounds every connection is held to.
    pub limits: Limits,
}

/// Vejas patch (README.md at the crate root): what one client may cost.
#[derive(Debug, Clone)]
pub struct Limits {
    /// The largest request body, declared or chunked. A `Content-Length` past it
    /// is answered 413 before the body is read, and the connection closes; a
    /// chunked body past it fails its read with [`BodyTooLarge`].
    pub max_body_bytes: usize,
    /// How long a socket read or write may wait, and how long a request may
    /// take to arrive, its head and its body, from its first byte. `None`: no
    /// bound, as upstream.
    pub timeout: Option<Duration>,
    /// Connections served at once, one thread each. Past it a new connection
    /// is closed as soon as it is accepted.
    pub max_connections: usize,
    /// How long the request line and the headers may take to arrive, from
    /// their first byte; past it, 408 and the connection closes. At most the
    /// timeout; `None`: the timeout.
    pub head_timeout: Option<Duration>,
    /// How long a connection may wait for the first byte of a request: once
    /// accepted, and after each response on a kept-alive connection. Past it
    /// the connection closes, with no answer. At most the timeout; `None`:
    /// the timeout.
    pub idle_timeout: Option<Duration>,
    /// Connections served at once from one client address, an IPv6 address
    /// counting for its /64. Past it a new connection from that address is
    /// closed as soon as it is accepted. 0: no bound of its own.
    pub max_connections_per_address: usize,
    /// The longest a request body may pause: a read of the body that gets no
    /// byte for that long fails with `TimedOut`. At most the timeout;
    /// `None`: the timeout.
    pub body_pause_timeout: Option<Duration>,
}

impl Default for Limits {
    fn default() -> Self {
        Limits {
            max_body_bytes: 8 * 1024 * 1024,
            timeout: Some(Duration::from_secs(30)),
            max_connections: 512,
            head_timeout: Some(Duration::from_secs(10)),
            idle_timeout: Some(Duration::from_secs(15)),
            max_connections_per_address: 0,
            body_pause_timeout: Some(Duration::from_secs(10)),
        }
    }
}

impl Limits {
    /// How long a connection waits for the first byte of a request.
    pub(crate) fn idle(&self) -> Option<Duration> {
        within(self.idle_timeout, self.timeout)
    }

    /// How long a request's head may take, from its first byte.
    pub(crate) fn head(&self) -> Option<Duration> {
        within(self.head_timeout, self.timeout)
    }

    /// How long a read of a request's body may wait for its next byte.
    pub(crate) fn body_pause(&self) -> Option<Duration> {
        within(self.body_pause_timeout, self.timeout)
    }
}

/// `d`, at most `timeout`; `timeout` when `d` is not set.
fn within(d: Option<Duration>, timeout: Option<Duration>) -> Option<Duration> {
    match (d, timeout) {
        (Some(d), Some(t)) => Some(d.min(t)),
        (Some(d), None) => Some(d),
        (None, t) => t,
    }
}

/// Configuration of the server for SSL.
#[derive(Debug, Clone)]
pub struct SslConfig {
    /// Contains the public certificate to send to clients.
    #[cfg(not(feature = "ssl-rustls"))]
    pub certificate: Vec<u8>,
    /// Contains the ultra-secret private key used to decode communications.
    #[cfg(not(feature = "ssl-rustls"))]
    pub private_key: Vec<u8>,
    /// Vejas patch: the configuration the caller made. A connection takes the
    /// one that is there when it is accepted, and keeps it: the caller puts
    /// another in its place when its certificate is renewed.
    #[cfg(feature = "ssl-rustls")]
    pub config: Arc<std::sync::RwLock<Arc<rustls::ServerConfig>>>,
    /// Vejas patch: raised by the caller when the configuration it has just
    /// put in `config` no longer admits the same clients: a connection
    /// accepted before serves no more requests. The caller writes `config`
    /// FIRST and raises this after; an accept reads this FIRST and `config`
    /// after, so that no connection made with a former configuration ever
    /// counts as one made with the new.
    #[cfg(feature = "ssl-rustls")]
    pub epoch: Arc<std::sync::atomic::AtomicU64>,
    /// Vejas patch: told of a connection that a rustls error ended (a client's
    /// certificate that is refused, say), so that the caller can log it: the
    /// server has nothing else to tell it with.
    #[cfg(feature = "ssl-rustls")]
    pub refused: fn(Option<std::net::SocketAddr>, &rustls::Error),
}

impl Server {
    /// Shortcut for a simple server on a specific address.
    #[inline]
    pub fn http<A>(addr: A) -> Result<Server, Box<dyn Error + Send + Sync + 'static>>
    where
        A: ToSocketAddrs,
    {
        Server::new(ServerConfig {
            addr: ConfigListenAddr::from_socket_addrs(addr)?,
            ssl: None,
            limits: Limits::default(),
        })
    }

    /// Shortcut for an HTTPS server on a specific address.
    #[cfg(any(feature = "ssl-openssl", feature = "ssl-rustls"))]
    #[inline]
    pub fn https<A>(
        addr: A,
        config: SslConfig,
    ) -> Result<Server, Box<dyn Error + Send + Sync + 'static>>
    where
        A: ToSocketAddrs,
    {
        Server::new(ServerConfig {
            addr: ConfigListenAddr::from_socket_addrs(addr)?,
            ssl: Some(config),
            limits: Limits::default(),
        })
    }

    #[cfg(unix)]
    #[inline]
    /// Shortcut for a UNIX socket server at a specific path
    pub fn http_unix(
        path: &std::path::Path,
    ) -> Result<Server, Box<dyn Error + Send + Sync + 'static>> {
        Server::new(ServerConfig {
            addr: ConfigListenAddr::unix_from_path(path),
            ssl: None,
            limits: Limits::default(),
        })
    }

    /// Builds a new server that listens on the specified address.
    pub fn new(config: ServerConfig) -> Result<Server, Box<dyn Error + Send + Sync + 'static>> {
        let listener = config.addr.bind()?;
        Self::from_listener_with_limits(listener, config.ssl, config.limits)
    }

    /// Builds a new server using the specified TCP listener.
    ///
    /// This is useful if you've constructed TcpListener using some less usual method
    /// such as from systemd. For other cases, you probably want the `new()` function.
    pub fn from_listener<L: Into<Listener>>(
        listener: L,
        ssl_config: Option<SslConfig>,
    ) -> Result<Server, Box<dyn Error + Send + Sync + 'static>> {
        Self::from_listener_with_limits(listener, ssl_config, Limits::default())
    }

    /// Vejas patch: `from_listener`, with the bounds every connection is held to.
    pub fn from_listener_with_limits<L: Into<Listener>>(
        listener: L,
        ssl_config: Option<SslConfig>,
        limits: Limits,
    ) -> Result<Server, Box<dyn Error + Send + Sync + 'static>> {
        let listener = listener.into();
        // building the "close" variable
        let close_trigger = Arc::new(AtomicBool::new(false));

        // building the TcpListener
        let (server, local_addr) = {
            let local_addr = listener.local_addr()?;
            log::debug!("Server listening on {}", local_addr);
            (listener, local_addr)
        };

        // building the SSL capabilities
        #[cfg(all(feature = "ssl-openssl", feature = "ssl-rustls"))]
        compile_error!(
            "Features 'ssl-openssl' and 'ssl-rustls' must not be enabled at the same time"
        );
        #[cfg(not(any(feature = "ssl-openssl", feature = "ssl-rustls")))]
        type SslContext = ();
        #[cfg(any(feature = "ssl-openssl", feature = "ssl-rustls"))]
        type SslContext = crate::ssl::SslContextImpl;
        let ssl: Option<SslContext> = {
            match ssl_config {
                #[cfg(feature = "ssl-rustls")]
                Some(config) => Some(SslContext::new(config.config, config.epoch, config.refused)),
                #[cfg(feature = "ssl-openssl")]
                Some(config) => Some(SslContext::from_pem(
                    config.certificate,
                    Zeroizing::new(config.private_key),
                )?),
                #[cfg(not(any(feature = "ssl-openssl", feature = "ssl-rustls")))]
                Some(_) => return Err(
                    "Building a server with SSL requires enabling the `ssl` feature in tiny-http"
                        .into(),
                ),
                None => None,
            }
        };

        // creating a task where server.accept() is continuously called
        // and ClientConnection objects are pushed in the messages queue
        let messages = MessagesQueue::with_capacity(8);

        let inside_close_trigger = close_trigger.clone();
        let inside_messages = messages.clone();
        // Vejas patch: a thread with a name, and an error here when the
        // system refuses it.
        let spawned = thread::Builder::new().name("http-accept".into()).spawn(move || {
            // a tasks pool is used to dispatch the connections into threads
            let tasks_pool = util::TaskPool::new();
            // Vejas patch: connections being served, one thread each, in all
            // and by client address.
            let open = Arc::new(AtomicUsize::new(0));
            let by_address = util::ByAddress::new(limits.max_connections_per_address);
            // Vejas patch: what the loop meets in a burst is logged a line at
            // a time, and after a failure it waits a little before it accepts
            // again. Nothing ends the loop but the server's drop.
            let mut failing = util::Quiet::new();
            let mut refusing = util::Quiet::new();
            let mut backoff = util::Backoff::new();

            log::debug!("Running accept thread");
            while !inside_close_trigger.load(Relaxed) {
                let failed = match server.accept() {
                    Ok((sock, addr)) => {
                        // Vejas patch: whatever stops the setup of one
                        // connection closes that connection only.
                        let set_up = panic::catch_unwind(AssertUnwindSafe(|| -> IoResult<Taken> {
                            use util::RefinedTcpStream;
                            // Vejas patch: past a bound, the connection closes
                            // here, before a thread or a byte is spent on it.
                            if open.load(Relaxed) >= limits.max_connections {
                                return Ok(Taken::Refused("the server holds as many connections as it may"));
                            }
                            let address_slot = match by_address.take(addr) {
                                Some(slot) => slot,
                                None => {
                                    return Ok(Taken::Refused(
                                        "the client's address holds as many connections as one address may",
                                    ))
                                }
                            };
                            // Vejas patch: no read or write waits for good, the
                            // TLS handshake included.
                            sock.set_timeouts(limits.timeout);
                            let clock = util::Clock::new(limits.timeout);
                            // Vejas patch: the two halves of a connection take
                            // two descriptors; with none left, that connection
                            // closes and the loop goes on.
                            let ((read_closable, write_closable), opened) = match ssl {
                                None => (RefinedTcpStream::new(sock, Some(clock))?, Default::default()),
                                #[cfg(any(feature = "ssl-openssl", feature = "ssl-rustls"))]
                                Some(ref ssl) => {
                                    // trying to apply SSL over the connection
                                    // if an error occurs, we just close the socket and resume listening
                                    #[cfg(feature = "ssl-rustls")]
                                    let accepted = ssl.accept(sock, clock.clone());
                                    #[cfg(feature = "ssl-openssl")]
                                    let accepted = ssl.accept(sock).map(|s| (s, Default::default()));
                                    let (sock, opened) = match accepted {
                                        Ok(s) => s,
                                        Err(_) => return Ok(Taken::Served),
                                    };

                                    (RefinedTcpStream::new(sock, Some(clock))?, opened)
                                }
                                #[cfg(not(any(feature = "ssl-openssl", feature = "ssl-rustls")))]
                                Some(ref _ssl) => unreachable!(),
                            };

                            let client = ClientConnection::new(write_closable, read_closable, limits.clone()).opened(opened);
                            let messages = inside_messages.clone();
                            let mut client = Some(client);
                            let mut slots = Some((util::Slot::take(&open), address_slot));
                            tasks_pool.spawn(Box::new(move || {
                                let _slots = slots.take();
                                if let Some(client) = client.take() {
                                    // Synchronization is needed for HTTPS requests to avoid a deadlock
                                    if client.secure() {
                                        let (sender, receiver) = mpsc::channel();
                                        for rq in client {
                                            messages.push(rq.with_notify_sender(sender.clone()).into());
                                            // Vejas patch: a request gone unanswered ends the connection
                                            if receiver.recv().is_err() {
                                                break;
                                            }
                                        }
                                    } else {
                                        for rq in client {
                                            messages.push(rq.into());
                                        }
                                    }
                                }
                            }));
                            Ok(Taken::Served)
                        }));
                        match set_up {
                            Ok(Ok(taken)) => {
                                backoff.reset();
                                if let Taken::Refused(why) = taken {
                                    if let Some(more) = refusing.due() {
                                        log::warn!("a connection was closed as it was accepted: {}{}", why, util::quiet_more(more));
                                    }
                                }
                                None
                            }
                            Ok(Err(e)) => Some(format!("a connection was closed as it was accepted: {}", e)),
                            Err(_) => Some("a connection was closed as it was accepted: its setup stopped on an error".to_owned()),
                        }
                    }
                    // Vejas patch: upstream pushed the error and stopped
                    // accepting for good. The error is logged and accepting
                    // resumes after a short wait.
                    Err(e) => Some(format!("accept() failed: {}", e)),
                };
                if let Some(e) = failed {
                    if let Some(more) = failing.due() {
                        log::error!("{}{}", e, util::quiet_more(more));
                    }
                    thread::sleep(backoff.next());
                }
            }
            log::debug!("Terminating accept thread");
        });
        spawned?;

        // result
        Ok(Server {
            messages,
            close: close_trigger,
            listening_addr: local_addr,
        })
    }

    /// Returns an iterator for all the incoming requests.
    ///
    /// The iterator will return `None` if the server socket is shutdown.
    #[inline]
    pub fn incoming_requests(&self) -> IncomingRequests<'_> {
        IncomingRequests { server: self }
    }

    /// Returns the address the server is listening to.
    #[inline]
    pub fn server_addr(&self) -> ListenAddr {
        self.listening_addr.clone()
    }

    /// Returns the number of clients currently connected to the server.
    pub fn num_connections(&self) -> usize {
        unimplemented!()
        //self.requests_receiver.lock().len()
    }

    /// Blocks until an HTTP request has been submitted and returns it.
    pub fn recv(&self) -> IoResult<Request> {
        match self.messages.pop() {
            Some(Message::Error(err)) => Err(err),
            Some(Message::NewRequest(rq)) => Ok(rq),
            None => Err(IoError::new(IoErrorKind::Other, "thread unblocked")),
        }
    }

    /// Same as `recv()` but doesn't block longer than timeout
    pub fn recv_timeout(&self, timeout: Duration) -> IoResult<Option<Request>> {
        match self.messages.pop_timeout(timeout) {
            Some(Message::Error(err)) => Err(err),
            Some(Message::NewRequest(rq)) => Ok(Some(rq)),
            None => Ok(None),
        }
    }

    /// Same as `recv()` but doesn't block.
    pub fn try_recv(&self) -> IoResult<Option<Request>> {
        match self.messages.try_pop() {
            Some(Message::Error(err)) => Err(err),
            Some(Message::NewRequest(rq)) => Ok(Some(rq)),
            None => Ok(None),
        }
    }

    /// Unblock thread stuck in recv() or incoming_requests().
    /// If there are several such threads, only one is unblocked.
    /// This method allows graceful shutdown of server.
    pub fn unblock(&self) {
        self.messages.unblock();
    }
}

impl Iterator for IncomingRequests<'_> {
    type Item = Request;
    fn next(&mut self) -> Option<Request> {
        self.server.recv().ok()
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        self.close.store(true, Relaxed);
        // Connect briefly to ourselves to unblock the accept thread
        let maybe_stream = match &self.listening_addr {
            ListenAddr::IP(addr) => TcpStream::connect(addr).map(Connection::from),
            #[cfg(unix)]
            ListenAddr::Unix(addr) => {
                // TODO: use connect_addr when its stabilized.
                let path = addr.as_pathname().unwrap();
                std::os::unix::net::UnixStream::connect(path).map(Connection::from)
            }
        };
        if let Ok(stream) = maybe_stream {
            let _ = stream.shutdown(Shutdown::Both);
        }

        #[cfg(unix)]
        if let ListenAddr::Unix(addr) = &self.listening_addr {
            if let Some(path) = addr.as_pathname() {
                let _ = std::fs::remove_file(path);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{Limits, Response, Server, StatusCode};
    use std::io::{self, Read, Write};
    use std::net::{SocketAddr, TcpListener, TcpStream};
    use std::thread;
    use std::time::{Duration, Instant};

    /// A server on a port of its own, held to `limits`.
    fn server(limits: Limits) -> (Server, SocketAddr) {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        (Server::from_listener_with_limits(listener, None, limits).unwrap(), addr)
    }

    /// A server that answers every request "ok" on a thread of its own.
    fn serve(limits: Limits) -> SocketAddr {
        let (server, addr) = server(limits);
        thread::spawn(move || {
            for rq in server.incoming_requests() {
                thread::spawn(move || {
                    let _ = rq.respond(Response::from_string("ok"));
                });
            }
        });
        addr
    }

    /// What the server sends until it closes, or until `wait` passes.
    fn read_until_closed(s: &mut TcpStream, wait: Duration) -> (String, bool) {
        s.set_read_timeout(Some(wait)).unwrap();
        let mut got = Vec::new();
        let mut buf = [0u8; 4096];
        let closed = loop {
            match s.read(&mut buf) {
                Ok(0) => break true,
                Ok(n) => got.extend_from_slice(&buf[..n]),
                Err(e) if e.kind() == io::ErrorKind::ConnectionReset => break true,
                Err(_) => break false,
            }
        };
        (String::from_utf8_lossy(&got).into_owned(), closed)
    }

    fn timeout(secs: u64) -> Limits {
        Limits {
            timeout: Some(Duration::from_secs(secs)),
            ..Limits::default()
        }
    }

    /// A socket whose close resets the connection (SO_LINGER 0).
    #[cfg(target_os = "linux")]
    #[allow(unsafe_code)]
    fn reset_on_close(s: &TcpStream) {
        use std::os::unix::io::AsRawFd;
        let linger = libc::linger {
            l_onoff: 1,
            l_linger: 0,
        };
        // SAFETY: a socket the test holds open, and a struct that lives
        // across the call that reads it.
        let set = unsafe {
            libc::setsockopt(
                s.as_raw_fd(),
                libc::SOL_SOCKET,
                libc::SO_LINGER,
                &linger as *const libc::linger as *const libc::c_void,
                std::mem::size_of::<libc::linger>() as libc::socklen_t,
            )
        };
        assert_eq!(set, 0, "SO_LINGER");
    }

    /// A client sends a request, then resets its connection before the
    /// server accepts it. The system keeps the connection and its bytes for
    /// the server to accept, but can no longer say the client's address: the
    /// request is served, with no address.
    #[cfg(target_os = "linux")]
    #[test]
    fn a_connection_reset_before_it_is_accepted_is_served_without_an_address() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let mut client = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
        client.write_all(b"GET /reset HTTP/1.1\r\nHost: x\r\n\r\n").unwrap();
        reset_on_close(&client);
        drop(client);
        // the reset reaches the connection while it waits to be accepted
        thread::sleep(Duration::from_millis(200));
        let server = Server::from_listener(listener, None).unwrap();
        let rq = server
            .recv_timeout(Duration::from_secs(5))
            .unwrap()
            .expect("the request is served");
        assert_eq!(rq.url(), "/reset");
        assert!(rq.remote_addr().is_none(), "{:?}", rq.remote_addr());
    }

    /// A request whose declared body never comes is answered at once, and the
    /// thread that answers is free at once: what is left of the body is
    /// drained on the connection's own thread, within the timeout.
    #[test]
    fn answering_a_request_whose_body_never_comes_returns_at_once() {
        let (server, addr) = server(timeout(5));
        let mut client = TcpStream::connect(addr).unwrap();
        client
            .write_all(b"GET /healthz HTTP/1.1\r\nHost: x\r\nContent-Length: 4096\r\n\r\n")
            .unwrap();
        let rq = server.recv_timeout(Duration::from_secs(5)).unwrap().unwrap();
        let start = Instant::now();
        rq.respond(Response::from_string("ok")).unwrap();
        let took = start.elapsed();
        assert!(took < Duration::from_secs(1), "respond returned after {:?}", took);
        client.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
        let mut answer = [0u8; 12];
        client.read_exact(&mut answer).unwrap();
        assert_eq!(&answer, b"HTTP/1.1 200");
    }

    /// A head of more than 64 KiB in all is 431, whatever its lines and
    /// their count.
    #[test]
    fn a_head_past_64_kib_is_431() {
        let addr = serve(timeout(5));
        let mut head = String::from("GET /healthz HTTP/1.1\r\nHost: x\r\n");
        for i in 0..20 {
            head.push_str(&format!("X-Big-{}: {}\r\n", i, "a".repeat(4000)));
        }
        head.push_str("\r\n");
        let mut client = TcpStream::connect(addr).unwrap();
        client.write_all(head.as_bytes()).unwrap();
        let (out, closed) = read_until_closed(&mut client, Duration::from_secs(5));
        assert!(out.starts_with("HTTP/1.1 431"), "{}", out);
        assert!(closed);
        // a head of 40 KB is served
        let mut head = String::from("GET /healthz HTTP/1.1\r\nHost: x\r\nConnection: close\r\n");
        for i in 0..10 {
            head.push_str(&format!("X-Big-{}: {}\r\n", i, "a".repeat(4000)));
        }
        head.push_str("\r\n");
        let mut client = TcpStream::connect(addr).unwrap();
        client.write_all(head.as_bytes()).unwrap();
        let (out, _) = read_until_closed(&mut client, Duration::from_secs(5));
        assert!(out.starts_with("HTTP/1.1 200"), "{}", out);
    }

    /// A body reader that stops on an error of its own while it is read.
    struct Unreadable;

    impl Read for Unreadable {
        fn read(&mut self, _: &mut [u8]) -> io::Result<usize> {
            panic!("this body cannot be read");
        }
    }

    /// A response whose body stops on an error while it is written ends with
    /// an error, on the thread that answered, and its connection closes.
    #[test]
    fn a_response_that_cannot_be_written_ends_in_an_error_and_closes() {
        let (server, addr) = server(timeout(5));
        let mut client = TcpStream::connect(addr).unwrap();
        client.write_all(b"GET /x HTTP/1.1\r\nHost: x\r\n\r\n").unwrap();
        let rq = server.recv_timeout(Duration::from_secs(5)).unwrap().unwrap();
        let response = Response::new(StatusCode(200), Vec::new(), Unreadable, Some(10), None);
        assert!(rq.respond(response).is_err());
        let (_, closed) = read_until_closed(&mut client, Duration::from_secs(5));
        assert!(closed, "the connection closes");
        // the server goes on
        let mut client = TcpStream::connect(addr).unwrap();
        client.write_all(b"GET /y HTTP/1.1\r\nHost: x\r\n\r\n").unwrap();
        let rq = server.recv_timeout(Duration::from_secs(5)).unwrap().unwrap();
        assert_eq!(rq.url(), "/y");
    }

    fn quick(idle_ms: u64, head_ms: u64) -> Limits {
        Limits {
            timeout: Some(Duration::from_secs(5)),
            idle_timeout: Some(Duration::from_millis(idle_ms)),
            head_timeout: Some(Duration::from_millis(head_ms)),
            ..Limits::default()
        }
    }

    /// A connection that sends nothing closes at the idle timeout, with no
    /// answer.
    #[test]
    fn a_connection_that_sends_nothing_closes_at_the_idle_timeout() {
        let addr = serve(quick(300, 5000));
        let mut client = TcpStream::connect(addr).unwrap();
        let start = Instant::now();
        let (out, closed) = read_until_closed(&mut client, Duration::from_secs(4));
        assert!(closed && out.is_empty(), "{:?} {:?}", closed, out);
        assert!(start.elapsed() < Duration::from_secs(2), "{:?}", start.elapsed());
    }

    /// A kept-alive connection that sends no next request closes at the idle
    /// timeout, with nothing after its last answer.
    #[test]
    fn a_kept_alive_connection_closes_once_idle() {
        let addr = serve(quick(300, 5000));
        let mut client = TcpStream::connect(addr).unwrap();
        client.write_all(b"GET /a HTTP/1.1\r\nHost: x\r\n\r\n").unwrap();
        let start = Instant::now();
        let (out, closed) = read_until_closed(&mut client, Duration::from_secs(4));
        assert!(closed, "the connection closes");
        assert!(out.starts_with("HTTP/1.1 200") && out.ends_with("\r\n\r\nok"), "{}", out);
        assert!(start.elapsed() < Duration::from_secs(2), "{:?}", start.elapsed());
    }

    /// A head that comes a byte at a time is cut at the head timeout, well
    /// before the timeout: 408, and the connection closes.
    #[test]
    fn a_slow_head_is_cut_at_the_head_timeout() {
        let addr = serve(quick(5000, 500));
        let mut client = TcpStream::connect(addr).unwrap();
        let start = Instant::now();
        for b in b"GET /healthz HTTP/1.1\r\nHost: x\r\nX-Slow: aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa".iter() {
            if client.write_all(&[*b]).is_err() || start.elapsed() > Duration::from_secs(4) {
                break;
            }
            thread::sleep(Duration::from_millis(100));
        }
        let (out, closed) = read_until_closed(&mut client, Duration::from_secs(4));
        assert!(closed);
        assert!(out.is_empty() || out.starts_with("HTTP/1.1 408"), "{}", out);
        assert!(start.elapsed() < Duration::from_millis(2500), "{:?}", start.elapsed());
    }

    fn pausing(pause_ms: u64) -> Limits {
        Limits {
            timeout: Some(Duration::from_secs(5)),
            body_pause_timeout: Some(Duration::from_millis(pause_ms)),
            ..Limits::default()
        }
    }

    /// A body that stops coming fails its read with `TimedOut` once it has
    /// paused for the body's pause bound, well before the timeout.
    #[test]
    fn a_body_that_pauses_past_its_bound_ends_in_a_timeout() {
        let (server, addr) = server(pausing(300));
        let mut client = TcpStream::connect(addr).unwrap();
        client
            .write_all(b"POST /body HTTP/1.1\r\nHost: x\r\nContent-Length: 4000\r\n\r\n0123456789")
            .unwrap();
        let mut rq = server.recv_timeout(Duration::from_secs(5)).unwrap().unwrap();
        let start = Instant::now();
        let mut body = Vec::new();
        let e = rq.as_reader().read_to_end(&mut body).unwrap_err();
        assert_eq!(e.kind(), io::ErrorKind::TimedOut, "{:?}", e);
        assert!(start.elapsed() < Duration::from_secs(2), "{:?}", start.elapsed());
        assert_eq!(body, b"0123456789");
    }

    /// A small body, read before the request is handed over, is held to the
    /// same bound: 408, well before the timeout.
    #[test]
    fn a_small_body_that_pauses_past_its_bound_is_408() {
        let addr = serve(pausing(300));
        let mut client = TcpStream::connect(addr).unwrap();
        let start = Instant::now();
        client
            .write_all(b"POST /small HTTP/1.1\r\nHost: x\r\nContent-Length: 500\r\n\r\n0123456789")
            .unwrap();
        let (out, closed) = read_until_closed(&mut client, Duration::from_secs(4));
        assert!(closed && out.starts_with("HTTP/1.1 408"), "{:?} {:?}", closed, out);
        assert!(start.elapsed() < Duration::from_secs(2), "{:?}", start.elapsed());
    }

    /// A body that keeps coming, each part well within the pause bound, is
    /// read whole, however long it takes within the timeout.
    #[test]
    fn a_body_that_keeps_coming_is_read_whole() {
        let (server, addr) = server(pausing(500));
        let mut client = TcpStream::connect(addr).unwrap();
        client
            .write_all(b"POST /slow HTTP/1.1\r\nHost: x\r\nContent-Length: 2000\r\n\r\n")
            .unwrap();
        let mut rq = server.recv_timeout(Duration::from_secs(5)).unwrap().unwrap();
        let sender = thread::spawn(move || {
            for _ in 0..8 {
                client.write_all(&[b'a'; 250]).unwrap();
                thread::sleep(Duration::from_millis(200));
            }
            client
        });
        let mut body = Vec::new();
        rq.as_reader().read_to_end(&mut body).unwrap();
        assert_eq!(body.len(), 2000);
        drop(sender.join().unwrap());
    }

    /// One address holds at most its share of the connections: the next one
    /// from it closes as soon as it is accepted, and a share given back is
    /// served again.
    #[test]
    fn an_address_past_its_share_is_closed_at_once() {
        let addr = serve(Limits {
            max_connections_per_address: 2,
            ..timeout(5)
        });
        let first = TcpStream::connect(addr).unwrap();
        let _second = TcpStream::connect(addr).unwrap();
        // both are counted once accepted
        thread::sleep(Duration::from_millis(200));
        let mut third = TcpStream::connect(addr).unwrap();
        third.write_all(b"GET /3 HTTP/1.1\r\nHost: x\r\n\r\n").ok();
        let (out, closed) = read_until_closed(&mut third, Duration::from_secs(4));
        assert!(closed && out.is_empty(), "{:?} {:?}", closed, out);
        drop(first);
        thread::sleep(Duration::from_millis(200));
        let mut again = TcpStream::connect(addr).unwrap();
        again.write_all(b"GET /4 HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n").unwrap();
        let (out, _) = read_until_closed(&mut again, Duration::from_secs(4));
        assert!(out.starts_with("HTTP/1.1 200"), "{}", out);
    }

    /// A server that answers with the body it read and the `X-Note` header, or
    /// with the error of the read.
    fn echo(limits: Limits) -> SocketAddr {
        let (server, addr) = server(limits);
        thread::spawn(move || {
            for mut rq in server.incoming_requests() {
                let note = rq.headers().iter().find(|h| h.field.equiv("X-Note")).map(|h| h.value.clone());
                let mut body = String::new();
                let said = match rq.as_reader().read_to_string(&mut body) {
                    Ok(_) => format!("[{}][{}]", body, note.unwrap_or_default()),
                    Err(e) => e.to_string(),
                };
                let _ = rq.respond(Response::from_string(said));
            }
        });
        addr
    }

    /// What the server answers to `sent`, the client having no more to send.
    fn answered(addr: SocketAddr, sent: &[u8]) -> String {
        let mut client = TcpStream::connect(addr).unwrap();
        client.write_all(sent).unwrap();
        client.shutdown(std::net::Shutdown::Write).unwrap();
        read_until_closed(&mut client, Duration::from_secs(5)).0
    }

    /// A body that stops short of its `Content-Length` is never read as a
    /// whole one: a small one is answered 400, a larger one fails its read.
    #[test]
    fn a_body_that_ends_before_its_length_is_not_a_body() {
        let addr = echo(timeout(5));
        let small = answered(addr, b"POST / HTTP/1.1\r\nHost: x\r\nContent-Length: 100\r\n\r\nhalf");
        assert!(small.starts_with("HTTP/1.1 400"), "{}", small);
        assert!(small.ends_with("the body ended before its Content-Length"), "{}", small);
        let large = answered(addr, b"POST / HTTP/1.1\r\nHost: x\r\nContent-Length: 4000\r\n\r\nhalf");
        assert!(large.ends_with("the body ended before its Content-Length"), "{}", large);
        assert!(!large.contains("[half]"), "{}", large);
    }

    /// `Connection: Upgrade` changes nothing: the length and the chunks frame
    /// the body, and the connection serves the next request.
    #[test]
    fn a_request_that_asks_for_an_upgrade_is_framed_as_any_other() {
        let addr = echo(timeout(5));
        let start = Instant::now();
        let got = answered(
            addr,
            b"POST / HTTP/1.1\r\nHost: x\r\nConnection: Upgrade, HTTP2-Settings\r\nUpgrade: h2c\r\n\
              Content-Length: 3\r\n\r\none\
              POST / HTTP/1.1\r\nHost: x\r\nConnection: upgrade\r\nTransfer-Encoding: chunked\r\n\r\n\
              3\r\ntwo\r\n0\r\n\r\n\
              GET / HTTP/1.1\r\nHost: x\r\n\r\n",
        );
        assert!(start.elapsed() < Duration::from_secs(3), "{:?}", start.elapsed());
        for body in ["[one][]", "[two][]", "[][]"] {
            assert!(got.contains(body), "{}", got);
        }
    }

    /// Bytes past ASCII in a header's value are read as Latin-1, and only
    /// ASCII's spaces are trimmed from it.
    #[test]
    fn a_header_value_past_ascii_is_read_as_latin_1() {
        let addr = echo(timeout(5));
        let got = answered(addr, b"GET / HTTP/1.1\r\nHost: x\r\nX-Note: \tZo\xe9\xa0 \r\n\r\n");
        assert!(got.ends_with("[][Zo\u{e9}\u{a0}]"), "{}", got);
    }

    #[test]
    fn a_head_that_is_not_one_is_400() {
        let addr = echo(timeout(5));
        for head in [
            &b"GET /Zo\xc3\xa9 HTTP/1.1\r\nHost: x\r\n\r\n"[..],
            b" GET / HTTP/1.1\r\nHost: x\r\n\r\n",
            b"\tGET / HTTP/1.1\r\nHost: x\r\n\r\n",
            b"GET / HTTP/1.1\r\nHost: x\r\nX-Note: a\r\n b\r\n\r\n",
            b"GET / HTTP/1.1\r\n\tHost: x\r\n\r\n",
            b"GET / HTTP/1.1\r\nX-N\xe9: a\r\n\r\n",
        ] {
            let got = answered(addr, head);
            assert!(got.starts_with("HTTP/1.1 400"), "{:?}: {}", String::from_utf8_lossy(head), got);
        }
    }
}
