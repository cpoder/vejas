//! The broker's URL, the connection to it and the channel the sink publishes
//! on, on amiquip. Every wait here is bounded, and looks at whether the bridge
//! is to stop.

use std::io;
use std::net::{SocketAddr, TcpStream, ToSocketAddrs};
use std::sync::mpsc;
use std::thread;
use std::time::{Duration, Instant};

use amiquip::{
    Auth, Channel, Confirm, Connection, ConnectionBlockedNotification, ConnectionOptions, ConnectionTuning, Publish, Return,
};
use crossbeam_channel::{Receiver, RecvTimeoutError};
use percent_encoding::percent_decode_str;

use crate::sink::{Broke, Broker, Outgoing, Said};
use crate::tls;

/// Opening a connection or a channel, the handshake included.
const OPEN_WAIT: Duration = Duration::from_secs(10);
/// What is kept of it to say what each address of a name did.
const NAMED: Duration = Duration::from_millis(500);
/// The least an address has: its TCP connection, TLS handshake and login are
/// several exchanges with a broker that may be far.
const LEAST: Duration = Duration::from_secs(3);
/// How long a connection is quiet before the system probes it.
const KEEPALIVE: Duration = Duration::from_secs(60);
/// Closing a connection.
pub const CLOSE_WAIT: Duration = Duration::from_secs(5);
/// How often a wait looks at whether to stop.
const LOOK: Duration = Duration::from_millis(100);
/// What amiquip holds before a publish waits: over any batch, so that a
/// broker that stops reading never makes the sink wait inside a publish.
const BUFFERED: usize = 128 << 20;

/// `VEJAS_AMQP_URL`, read once for both schemes.
#[derive(Clone, Debug, PartialEq)]
pub struct Address {
    pub tls: bool,
    /// A name or an address, without the brackets of an IPv6 one.
    pub host: String,
    pub port: u16,
    pub user: String,
    pub password: String,
    pub vhost: String,
    heartbeat: Option<u16>,
    channel_max: Option<u16>,
    connection_timeout: Option<Duration>,
    /// The name of the broker's certificate, the CA it is checked against.
    pub server_name: String,
    pub ca: Option<String>,
}

impl Address {
    pub fn read(url: &str, server_name: Option<String>, ca: Option<String>) -> Result<Address, String> {
        let refused = |why: String| format!("VEJAS_AMQP_URL {why}");
        // the parser's error says nothing of the text it read
        let url = url::Url::parse(url).map_err(|e| refused(format!("is not a URL: {e}")))?;
        let tls = match url.scheme() {
            "amqp" => false,
            "amqps" => true,
            other => return Err(refused(format!("begins with {other}://, and amqp:// or amqps:// is read"))),
        };
        let host = url.host_str().unwrap_or_default();
        let host = host.strip_prefix('[').and_then(|h| h.strip_suffix(']')).unwrap_or(host);
        if host.is_empty() {
            return Err(refused("names no host".into()));
        }
        let decoded = |text: &str| percent_decode_str(text).decode_utf8_lossy().into_owned();
        let (user, password) = match (url.username(), url.password()) {
            ("", None) => ("guest".to_string(), "guest".to_string()),
            (user, password) => {
                let user = if user.is_empty() { "guest" } else { user };
                (decoded(user), decoded(password.unwrap_or("guest")))
            }
        };
        let path = url.path().strip_prefix('/').unwrap_or(url.path());
        if path.contains('/') {
            return Err(refused("has a path of several parts: a / in a vhost's name is written %2F".into()));
        }
        let vhost = if path.is_empty() { "/".to_string() } else { decoded(path) };
        let (mut heartbeat, mut channel_max, mut connection_timeout) = (None, None, None);
        for (name, value) in url.query_pairs() {
            let number = || value.parse::<u64>().map_err(|_| refused(format!("parameter {name} is not a whole number")));
            let short = || number()?.try_into().map_err(|_| refused(format!("parameter {name} is over 65535")));
            match name.as_ref() {
                "heartbeat" => heartbeat = Some(short()?),
                "channel_max" => channel_max = Some(short()?),
                "connection_timeout" => connection_timeout = Some(Duration::from_millis(number()?)),
                other => {
                    return Err(refused(format!(
                        "has the parameter {other}, which is not read: heartbeat, connection_timeout and channel_max are"
                    )))
                }
            }
        }
        Ok(Address {
            tls,
            host: host.to_string(),
            port: url.port().unwrap_or(if tls { 5671 } else { 5672 }),
            user,
            password,
            vhost,
            heartbeat,
            channel_max,
            connection_timeout,
            server_name: server_name.unwrap_or_else(|| host.to_string()),
            ca,
        })
    }

    /// `left` is what the opening of this connection has at most.
    fn options(&self, left: Duration) -> ConnectionOptions<Auth> {
        let auth = Auth::Plain { username: self.user.clone(), password: self.password.clone() };
        let within = self.connection_timeout.map_or(left, |given| given.min(left));
        let mut options = ConnectionOptions::default().auth(auth).virtual_host(self.vhost.clone()).connection_timeout(Some(within));
        if let Some(seconds) = self.heartbeat {
            options = options.heartbeat(seconds);
        }
        if let Some(most) = self.channel_max {
            options = options.channel_max(most);
        }
        options
    }

    /// A connection, each address of the host tried in turn. Blocking: see
    /// [`bounded`].
    fn connect(&self) -> Result<Connection, String> {
        let addresses = (self.host.as_str(), self.port).to_socket_addrs().map_err(|e| format!("cannot resolve {}: {e}", self.host))?;
        let addresses: Vec<SocketAddr> = addresses.collect();
        // with several, ended before [`bounded`] gives up, so that the error
        // says what each one did
        let within = if addresses.len() > 1 { OPEN_WAIT - NAMED } else { OPEN_WAIT };
        self.connect_to(&addresses, within)
    }

    /// A connection to the first of `addresses` that gives one, `within` in
    /// all: each has its [`share`] of what is left, for its TCP connection and
    /// its opening.
    fn connect_to(&self, addresses: &[SocketAddr], within: Duration) -> Result<Connection, String> {
        let until = Instant::now() + within;
        let one = addresses.len() == 1;
        let mut failed = Vec::new();
        for (at, address) in addresses.iter().enumerate() {
            let began = Instant::now();
            let share = share(until.saturating_duration_since(began), addresses.len() - at);
            if share.is_zero() {
                break;
            }
            let socket = match socket(address, share) {
                Ok(socket) => socket,
                Err(e) if one => return Err(format!("tcp connect to {address}: {e}")),
                Err(e) => {
                    failed.push(format!("{address}: tcp connect: {e}"));
                    continue;
                }
            };
            let options = self.options(share.saturating_sub(began.elapsed()).max(Duration::from_millis(1)));
            let tuning = ConnectionTuning { buffered_writes_high_water: BUFFERED, ..ConnectionTuning::default() };
            let opened = match self.tls {
                true => {
                    // what is wrong here is wrong whatever the address
                    let stream = tls::wrap(socket, &self.server_name, self.ca.as_deref())?;
                    Connection::insecure_open_stream(stream, options, tuning)
                }
                false => Connection::insecure_open_stream(socket, options, tuning),
            };
            match opened {
                Ok(connection) => return Ok(connection),
                Err(e) if one => return Err(unopened(e)),
                Err(e) => failed.push(format!("{address}: {}", unopened(e))),
            }
        }
        match failed.is_empty() {
            true => Err(format!("{} has no address", self.host)),
            false => Err(failed.join("; ")),
        }
    }
}

/// What an address has of the time `left` with `to_come` addresses still to
/// try, itself included: an equal share, and [`LEAST`] at least as far as
/// there is that much.
fn share(left: Duration, to_come: usize) -> Duration {
    (left / to_come.max(1) as u32).max(LEAST.min(left))
}

/// What an opening that failed says. amiquip says `InvalidCredentials` of any
/// end of the link while it logs in.
fn unopened(e: amiquip::Error) -> String {
    match e {
        amiquip::Error::InvalidCredentials => "the broker ended the connection at the login: it refuses the user or the password, or it stopped".into(),
        e => e.to_string(),
    }
}

/// A TCP connection to `address`, as amiquip takes it. The system probes one
/// that is quiet for [`KEEPALIVE`], so that a cut that nobody announces is
/// seen without heartbeats too.
fn socket(address: &SocketAddr, within: Duration) -> io::Result<mio::net::TcpStream> {
    let socket = TcpStream::connect_timeout(address, within)?;
    socket.set_nonblocking(true)?;
    socket.set_nodelay(true)?;
    let socket = mio::net::TcpStream::from_stream(socket)?;
    socket.set_keepalive(Some(KEEPALIVE))?;
    Ok(socket)
}

/// Run `work` in a thread of its own, for `bound` at most: Ok(None) when
/// `stop` said so meanwhile. What is left to finish alone is dropped there.
pub fn bounded<T: Send + 'static>(
    bound: Duration,
    stop: &dyn Fn() -> bool,
    work: impl FnOnce() -> Result<T, String> + Send + 'static,
) -> Result<Option<T>, String> {
    let (done, wait) = mpsc::channel();
    thread::spawn(move || {
        let _ = done.send(work());
    });
    let until = Instant::now() + bound;
    loop {
        match wait.recv_timeout(LOOK) {
            Ok(worked) => return worked.map(Some),
            Err(mpsc::RecvTimeoutError::Disconnected) => return Err("the thread that opens ended without a word".into()),
            Err(mpsc::RecvTimeoutError::Timeout) if stop() => return Ok(None),
            Err(mpsc::RecvTimeoutError::Timeout) if Instant::now() >= until => {
                return Err(format!("no answer within {}s", bound.as_secs()))
            }
            Err(mpsc::RecvTimeoutError::Timeout) => {}
        }
    }
}

/// A connection to `address` and a channel on it that `ready` made ready,
/// within ten seconds in all: Ok(None) when `stop` said so.
pub fn open(
    address: &Address,
    stop: &dyn Fn() -> bool,
    ready: impl FnOnce(&Channel) -> Result<(), String> + Send + 'static,
) -> Result<Option<(Channel, Connection)>, String> {
    let address = address.clone();
    bounded(OPEN_WAIT, stop, move || {
        let mut connection = address.connect()?;
        // dropped before its connection when it is not ready
        let channel = connection.open_channel(None).map_err(|e| format!("cannot open a channel: {e}"))?;
        ready(&channel)?;
        Ok((channel, connection))
    })
}

/// Close a channel and its connection in a thread of their own, waited for
/// `within` at most: a broker that reads nothing answers no close.
pub fn close(channel: Option<Channel>, connection: Connection, within: Duration) -> Option<String> {
    let (done, wait) = mpsc::channel();
    thread::spawn(move || {
        // the channel first: its drop asks the broker through the connection
        drop(channel);
        let _ = done.send(connection.close().err().map(|e| e.to_string()));
    });
    wait.recv_timeout(within).ok().flatten()
}

/// A connection, and what the broker says of blocking its publishers.
struct Open {
    connection: Connection,
    blocked: Receiver<ConnectionBlockedNotification>,
}

/// A channel with publisher confirms, its confirms and what comes back.
struct Publishing {
    channel: Channel,
    confirms: Receiver<Confirm>,
    returns: Receiver<Return>,
    /// The broker numbers the publishes of a channel from 1.
    published: u64,
    /// A confirm read before a return that was there already.
    held: Option<Confirm>,
    /// What a publish that failed said of the channel.
    broke: Option<Broke>,
}

/// The broker over amiquip.
pub struct Link {
    address: Address,
    exchange: Option<String>,
    open: Option<Open>,
    publishing: Option<Publishing>,
}

impl Link {
    pub fn new(address: Address, exchange: Option<String>) -> Link {
        Link { address, exchange, open: None, publishing: None }
    }

    /// Close what is open, within `within`.
    pub fn close(&mut self, within: Duration) {
        let channel = self.publishing.take().map(|p| p.channel);
        if let Some(open) = self.open.take() {
            close(channel, open.connection, within);
        }
    }
}

/// A channel to publish on, the exchange checked, on `open` or on a new
/// connection. Blocking: see [`bounded`].
fn publishing(address: &Address, exchange: Option<&str>, open: Option<Open>) -> Result<(Open, Publishing), String> {
    let mut open = match open {
        Some(open) => open,
        None => {
            let mut connection = address.connect()?;
            let blocked = connection.listen_for_connection_blocked().map_err(|e| e.to_string())?;
            Open { connection, blocked }
        }
    };
    let channel = open.connection.open_channel(None).map_err(|e| format!("cannot open a channel: {e}"))?;
    if let Some(name) = exchange {
        channel
            .exchange_declare_passive(name)
            .map(drop)
            .map_err(|e| format!("the exchange {name:?} (VEJAS_AMQP_EXCHANGE) is not one the broker has: {e}"))?;
    }
    let failed = |e: amiquip::Error| e.to_string();
    let confirms = channel.listen_for_publisher_confirms().map_err(failed)?;
    let returns = channel.listen_for_returns().map_err(failed)?;
    channel.enable_publisher_confirms().map_err(failed)?;
    Ok((open, Publishing { channel, confirms, returns, published: 0, held: None, broke: None }))
}

/// What an error on the sink's channel says. A channel closed for an exchange
/// that is not there (404) is no message's fault.
fn broke(e: amiquip::Error) -> Broke {
    match e {
        amiquip::Error::ServerClosedChannel { code, message, .. } if code != 404 => Broke::Closed(format!("{code} {message}")),
        e => Broke::Lost(format!("the connection is lost: {e}")),
    }
}

fn said(confirm: Confirm) -> Said {
    match confirm {
        Confirm::Ack(p) => Said::Ack { tag: p.delivery_tag, multiple: p.multiple },
        Confirm::Nack(p) => Said::Nack { tag: p.delivery_tag, multiple: p.multiple },
    }
}

fn came_back(back: Return) -> Said {
    Said::Returned {
        why: format!("{} {}", back.reply_code, back.reply_text),
        message_id: back.properties.message_id().clone(),
        routing_key: back.routing_key,
        body: back.content,
    }
}

impl Broker for Link {
    fn ready(&mut self, stop: &dyn Fn() -> bool) -> Result<bool, String> {
        if self.publishing.is_some() {
            return Ok(true);
        }
        let (address, exchange, open) = (self.address.clone(), self.exchange.clone(), self.open.take());
        let Some((open, publishing)) = bounded(OPEN_WAIT, stop, move || publishing(&address, exchange.as_deref(), open))? else {
            return Ok(false);
        };
        (self.open, self.publishing) = (Some(open), Some(publishing));
        Ok(true)
    }

    fn publish(&mut self, message: &Outgoing) -> (u64, bool) {
        let Some(on) = &mut self.publishing else { return (0, false) };
        on.published += 1;
        // whatever the exchange and the key: a message no queue takes comes
        // back, and is never lost in silence
        let publish = Publish {
            body: message.body,
            routing_key: message.routing_key.clone(),
            mandatory: true,
            immediate: false,
            properties: message.properties.clone(),
        };
        let sent = on.channel.basic_publish(self.exchange.as_deref().unwrap_or(""), publish);
        let there = sent.is_ok();
        if let Err(e) = sent {
            on.broke = Some(broke(e));
        }
        (on.published, there)
    }

    fn hear(&mut self, within: Duration) -> Option<Result<Said, Broke>> {
        match self.open.as_ref().map(|open| open.blocked.try_recv()) {
            Some(Ok(ConnectionBlockedNotification::Blocked(reason))) => return Some(Ok(Said::Blocked(reason))),
            Some(Ok(ConnectionBlockedNotification::Unblocked)) => return Some(Ok(Said::Unblocked)),
            _ => {}
        }
        let on = self.publishing.as_mut()?;
        if let Ok(back) = on.returns.try_recv() {
            return Some(Ok(came_back(back)));
        }
        if let Some(confirm) = on.held.take() {
            return Some(Ok(said(confirm)));
        }
        match on.confirms.recv_timeout(within) {
            // the broker returns a message before it confirms it
            Ok(confirm) => Some(Ok(match on.returns.try_recv() {
                Ok(back) => {
                    on.held = Some(confirm);
                    came_back(back)
                }
                Err(_) => said(confirm),
            })),
            Err(RecvTimeoutError::Timeout) if on.broke.is_none() => None,
            Err(_) => {
                let on = self.publishing.take()?;
                let why = match on.broke {
                    Some(why) => why,
                    None => on.channel.close().map_or_else(broke, |()| Broke::Lost("the channel closed".into())),
                };
                if matches!(why, Broke::Lost(_)) {
                    self.lose();
                }
                Some(Err(why))
            }
        }
    }

    fn lose(&mut self) {
        self.close(Duration::ZERO);
    }

    fn there(&mut self, within: Duration, stop: &dyn Fn() -> bool) -> Result<bool, String> {
        let (Some(mut open), Some(on)) = (self.open.take(), self.publishing.take()) else {
            self.lose();
            return Ok(true);
        };
        // Asked on a channel of its own: the one that is published on may wait,
        // at the broker, for the queue that does not confirm, and answers
        // nothing until then. Where one channel is all there may be
        // (`channel_max`), that one is asked; `basic.qos` changes nothing for
        // what it publishes. Both go into the thread that asks and are dropped
        // there if they are not given back: their drop waits for the broker.
        let asked = bounded(within, stop, move || {
            let answer = match open.connection.open_channel(None) {
                Ok(another) => another.close(),
                Err(amiquip::Error::ExhaustedChannelIds) => on.channel.qos(0, 0, false),
                Err(e) => Err(e),
            };
            // the channel first, for the drop
            Ok((on, open, answer))
        });
        match asked {
            Ok(Some((mut on, open, answer))) => {
                if let Err(e) = answer {
                    on.broke = Some(Broke::Lost(format!("the connection is lost: {e}")));
                }
                (self.open, self.publishing) = (Some(open), Some(on));
                Ok(true)
            }
            Ok(None) => Ok(false),
            Err(_) => Err(format!("no answer from the broker within {}s", within.as_secs())),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn read(url: &str) -> Result<Address, String> {
        Address::read(url, None, None)
    }

    #[test]
    fn a_url_is_read_the_same_for_both_schemes() {
        let a = read("amqp://broker").unwrap();
        assert_eq!((a.tls, a.host.as_str(), a.port, a.user.as_str(), a.password.as_str(), a.vhost.as_str()), (false, "broker", 5672, "guest", "guest", "/"));
        assert_eq!(a.server_name, "broker");
        let a = read("amqps://u%40x:p%3Aw@[::1]/a%2Fb?heartbeat=5&channel_max=9&connection_timeout=1500").unwrap();
        assert_eq!((a.tls, a.host.as_str(), a.port, a.user.as_str(), a.password.as_str(), a.vhost.as_str()), (true, "::1", 5671, "u@x", "p:w", "a/b"));
        assert_eq!((a.heartbeat, a.channel_max, a.connection_timeout), (Some(5), Some(9), Some(Duration::from_millis(1500))));
        assert_eq!(read("amqp://broker:5000/").unwrap().vhost, "/");
        assert_eq!(read("amqp://only@broker").unwrap().password, "guest");
        assert_eq!(Address::read("amqps://10.0.0.1", Some("broker.example".into()), None).unwrap().server_name, "broker.example");
    }

    #[test]
    fn what_is_not_read_is_refused_by_its_name_and_no_password_is_shown() {
        for (url, part) in [
            ("amqp://u:hunter2@broker?frame_max=10", "frame_max"),
            ("amqp://u:hunter2@broker?auth_mechanism=external", "auth_mechanism"),
            ("amqp://u:hunter2@broker?heartbeat=x", "heartbeat"),
            ("amqp://u:hunter2@broker/a/b", "%2F"),
            ("http://u:hunter2@broker", "http://"),
            ("amqp://u:hunter2@broker:port", "not a URL"),
            ("amqp://", "host"),
        ] {
            let why = read(url).unwrap_err();
            assert!(why.contains(part) && !why.contains("hunter2"), "{url}: {why}");
        }
    }

    #[test]
    fn a_wait_ends_at_a_stop_or_at_its_bound() {
        let slow = || bounded(Duration::from_millis(300), &|| false, || Ok(thread::sleep(Duration::from_secs(2))));
        assert!(slow().unwrap_err().starts_with("no answer"));
        assert_eq!(bounded(OPEN_WAIT, &|| true, || Ok(thread::sleep(Duration::from_secs(2)))), Ok(None));
        assert_eq!(bounded(OPEN_WAIT, &|| false, || Ok(1)), Ok(Some(1)));
    }

    /// A listener on a port of its own, and what `serve` does with the first
    /// connection it takes. The other end says when it was taken.
    fn listener(serve: impl FnOnce(std::net::TcpStream) + Send + 'static) -> (SocketAddr, mpsc::Receiver<()>) {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        let (taken, took) = mpsc::channel();
        thread::spawn(move || {
            if let Ok((socket, _)) = listener.accept() {
                let _ = taken.send(());
                serve(socket);
            }
        });
        (address, took)
    }

    /// Takes the connection and says nothing, until the other end leaves.
    fn silent(mut socket: std::net::TcpStream) {
        let _ = std::io::copy(&mut socket, &mut std::io::sink());
    }

    /// Answers the opening of an AMQP connection, and no more.
    fn answering(mut socket: std::net::TcpStream) {
        use std::io::{Read, Write};
        let frame = |class: u16, method: u16, arguments: &[u8]| {
            let mut frame = vec![1, 0, 0];
            frame.extend((arguments.len() as u32 + 4).to_be_bytes());
            frame.extend(class.to_be_bytes());
            frame.extend(method.to_be_bytes());
            frame.extend(arguments);
            frame.push(0xce);
            frame
        };
        fn next(socket: &mut std::net::TcpStream) {
            let mut head = [0; 7];
            socket.read_exact(&mut head).unwrap();
            let size = u32::from_be_bytes([head[3], head[4], head[5], head[6]]);
            socket.read_exact(&mut vec![0; size as usize + 1]).unwrap();
        }
        socket.read_exact(&mut [0; 8]).unwrap();
        // start: version 0.9, no property, "PLAIN", "en_US"
        socket.write_all(&frame(10, 10, b"\x00\x09\0\0\0\0\0\0\0\x05PLAIN\0\0\0\x05en_US")).unwrap();
        next(&mut socket);
        // tune: no most channels, frames of 128 KiB, no heartbeat
        socket.write_all(&frame(10, 30, &[0, 0, 0, 2, 0, 0, 0, 0])).unwrap();
        next(&mut socket);
        next(&mut socket);
        socket.write_all(&frame(10, 41, &[0])).unwrap();
        // the close, whose answer is the end of the socket
        next(&mut socket);
    }

    #[test]
    fn a_silent_address_takes_its_share_and_the_next_one_is_tried() {
        let (first, asked_first) = listener(silent);
        let (second, asked_second) = listener(answering);
        let opened = read("amqp://broker").unwrap().connect_to(&[first, second], 2 * LEAST);
        assert!(opened.is_ok(), "{:?}", opened.err());
        assert_eq!((asked_first.try_recv(), asked_second.try_recv()), (Ok(()), Ok(())));
    }

    #[test]
    fn an_error_names_each_address_that_was_tried() {
        let (first, _took) = listener(silent);
        let (second, _took_too) = listener(drop);
        let why = read("amqp://broker").unwrap().connect_to(&[first, second], 2 * LEAST).err().unwrap();
        let named: Vec<&str> = why.split("; ").collect();
        assert!(named.len() == 2 && named[0].starts_with(&format!("{first}: ")) && named[1].starts_with(&format!("{second}: ")), "{why}");
        // alone, an address is not named before its error
        let (alone, _took) = listener(drop);
        let why = read("amqp://broker").unwrap().connect_to(&[alone], Duration::from_secs(2)).err().unwrap();
        assert!(!why.contains(&alone.to_string()), "{why}");
    }

    #[test]
    fn a_connected_socket_is_probed_after_a_minute_of_quiet() {
        let (address, _took) = listener(silent);
        assert_eq!(socket(&address, OPEN_WAIT).unwrap().keepalive().unwrap(), Some(Duration::from_secs(60)));
    }

    #[test]
    fn a_link_that_ends_at_the_login_is_not_said_to_be_the_password_alone() {
        use std::io::{Read, Write};
        // its `connection.start`, then the end once the login came
        let (address, _took) = listener(|mut socket| {
            socket.read_exact(&mut [0; 8]).unwrap();
            let start = b"\x01\0\0\0\0\0\x1c\0\x0a\0\x0a\x00\x09\0\0\0\0\0\0\0\x05PLAIN\0\0\0\x05en_US\xce";
            socket.write_all(start).unwrap();
            let _ = socket.read(&mut [0; 512]);
        });
        let why = read("amqp://broker").unwrap().connect_to(&[address], Duration::from_secs(2)).err().unwrap();
        assert_eq!(why, "the broker ended the connection at the login: it refuses the user or the password, or it stopped");
    }

    #[test]
    fn an_address_has_an_equal_share_and_three_seconds_at_least() {
        let ms = Duration::from_millis;
        assert_eq!(share(ms(9500), 2), ms(4750));
        assert_eq!(share(ms(9500), 8), ms(3000));
        assert_eq!(share(ms(500), 5), ms(500));
    }
}
