//! The other servers of a cluster, and why the bus is away.
//!
//! The client learns the servers of a cluster from the greeting of a connection
//! that opens, and not from what a server says later to an open one. And of a
//! try that fails once a connection has been up it says `IO error` alone. So,
//! beside the shared connection of a URL, a second one is opened now and then
//! and closed at once: the servers its greeting names are added to those that
//! are tried, and what refuses it is the reason given while the shared one is
//! down. A connection that nothing shares (`connect_own`) is told these servers
//! too.
//!
//! This is a task of the bus's own runtime and no thread more: a try may take
//! some seconds for each server, which a task waits out while nothing of a unit
//! waits for it, and the connectors have it too, which have none of the
//! runtime's threads that look now and then.

use super::*;
use std::sync::Weak;

/// How often the task sees whether a look is due.
const TICK: Duration = Duration::from_secs(5);

/// How long after the shared connection opened the first look is due: it may
/// have opened as its server started, before that one had its routes.
const FIRST: Duration = Duration::from_secs(10);

/// How long lies between two looks.
const EVERY: Duration = Duration::from_secs(60);

/// And once [`NOTHING_NEW`] looks in a row had nothing to learn, while the
/// shared connection is up.
const RARELY: Duration = Duration::from_secs(600);
const NOTHING_NEW: u32 = 10;

/// How long a connection is given to take its new list: one that has just gone
/// down takes it when it is back.
const HANDED: Duration = Duration::from_secs(5);

/// The servers that greetings named, by the URL that did not name them.
static LEARNED: Mutex<Vec<(String, ServerAddr)>> = Mutex::new(Vec::new());

pub(super) fn learned(url: &str) -> Vec<ServerAddr> {
    let all = LEARNED.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
    all.iter().filter(|(of, _)| of == url).map(|(_, server)| server.clone()).collect()
}

/// The connections that nothing shares, by their URL.
static APART: Mutex<Vec<(String, Weak<Link>)>> = Mutex::new(Vec::new());

/// Tell this connection too what the looks of `url` learn, for as long as
/// something holds it.
pub(super) fn tell_too(url: &str, link: &Arc<Link>) {
    let mut all = APART.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
    all.retain(|(_, link)| link.strong_count() > 0);
    all.push((url.to_string(), Arc::downgrade(link)));
}

fn apart(url: &str) -> Vec<Arc<Link>> {
    let all = APART.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
    all.iter().filter(|(of, _)| of == url).filter_map(|(_, link)| link.upgrade()).collect()
}

/// Whether `servers` has the server at the host and port of `one`.
fn listed<'a>(servers: impl IntoIterator<Item = &'a ServerAddr>, one: &ServerAddr) -> bool {
    servers.into_iter().any(|server| (server.host(), server.port()) == (one.host(), one.port()))
}

/// When the next look is due.
struct Pace {
    /// The last look with the shared connection up, or when it opened.
    up: Instant,
    /// There was one.
    looked: bool,
    /// The last one of the present outage.
    down: Option<Instant>,
    nothing_new: u32,
}

impl Pace {
    fn from(now: Instant) -> Pace {
        Pace { up: now, looked: false, down: None, nothing_new: 0 }
    }

    fn due(&mut self, up: bool, now: Instant) -> bool {
        if !up {
            return self.down.is_none_or(|at| now.duration_since(at) >= EVERY);
        }
        self.down = None;
        let between = match self.nothing_new {
            _ if !self.looked => FIRST,
            ..NOTHING_NEW => EVERY,
            _ => RARELY,
        };
        now.duration_since(self.up) >= between
    }

    /// A look with the connection up ended, and had something to learn or not.
    fn looked(&mut self, now: Instant, learned: bool) {
        (self.up, self.looked) = (now, true);
        self.nothing_new = if learned { 0 } else { self.nothing_new.saturating_add(1) };
    }
}

/// Look after the shared connection of `url` for as long as the process lives.
pub(super) fn look_after(url: String, link: Arc<Link>) {
    runtime().spawn(async move {
        let mut pace = Pace::from(Instant::now());
        loop {
            tokio::time::sleep(TICK).await;
            let up = link.up();
            if !pace.due(up, Instant::now()) {
                continue;
            }
            if up {
                let learned = look(&url, &link).await;
                pace.looked(Instant::now(), learned);
            } else {
                pace.down = Some(Instant::now());
                look_down(&url).await;
            }
        }
    });
}

/// A connection of its own to one of `servers`, with what the shared one is
/// opened with: `configured`, the servers of the URL, name the credentials.
/// Dropping the client closes it. It tries each server once: one whose server
/// goes as it is closed would else try for ever.
pub(super) async fn dial(configured: &[ServerAddr], servers: Vec<ServerAddr>) -> Result<Client, String> {
    options(configured).max_reconnects(servers.len()).connect(servers).await.map_err(|e| e.to_string())
}

/// The addresses that a greeting names, under the scheme of the URL, whose
/// servers `configured` are: `tls://` stays asked for.
pub(super) fn named(configured: &[ServerAddr], urls: &[String]) -> Vec<ServerAddr> {
    // what a greeting names is no address of a WebSocket
    if configured.iter().any(ServerAddr::is_websocket) {
        return Vec::new();
    }
    let Some(scheme) = configured.first().map(ServerAddr::scheme) else { return Vec::new() };
    urls.iter().filter_map(|at| format!("{scheme}://{at}").parse().ok()).collect()
}

/// With the shared connection up: add the servers that a greeting names and
/// that are not known, to its list, to those of the connections apart and to
/// what a new connection is opened with. Whether there was one. A server that
/// does not take this connection, for its number of connections for one, says
/// nothing of the shared one.
async fn look(url: &str, link: &Link) -> bool {
    let Ok(configured) = written(url) else { return false };
    let Ok(known) = servers_of(url) else { return false };
    let Ok(client) = dial(&configured, known.clone()).await else { return false };
    let named = client.server_info().connect_urls;
    drop(client);
    let named = self::named(&configured, &named);
    if named.is_empty() {
        return false;
    }
    let mut found = false;
    {
        let mut all = LEARNED.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        for server in &named {
            let had = all.iter().filter(|(of, _)| of == url).map(|(_, server)| server);
            if !listed(&known, server) && !listed(had, server) {
                all.push((url.to_string(), server.clone()));
                found = true;
            }
        }
    }
    found |= hand(link, &named).await;
    for link in apart(url) {
        found |= hand(&link, &named).await;
    }
    found
}

/// Add to the servers that `link` goes to those of `named` that it does not
/// have. Whether there was one.
async fn hand(link: &Link, named: &[ServerAddr]) -> bool {
    // a connection that is down takes no new list before it is up again
    if !link.up() {
        return false;
    }
    let Ok(Ok(pool)) = timeout(HANDED, link.client.server_pool()).await else { return false };
    let mut list: Vec<ServerAddr> = pool.into_iter().map(|server| server.addr).collect();
    let before = list.len();
    for server in named {
        if !listed(&list, server) {
            list.push(server.clone());
        }
    }
    if list.len() == before {
        return false;
    }
    // it replaces the list alone: the connection that is up stays
    let _ = timeout(HANDED, link.client.set_server_pool(list.as_slice())).await;
    true
}

/// With the shared connection down: why each server does not take one, and
/// the reason of the last one kept. Those of the URL are tried last.
async fn look_down(url: &str) {
    let Ok(configured) = written(url) else { return };
    let mut servers = learned(url);
    servers.extend(configured.iter().cloned());
    let several = servers.len() > 1;
    let mut why = None;
    for server in servers {
        let at = format!("{}:{}", server.host(), server.port());
        match dial(&configured, vec![server]).await {
            // one takes it: the shared connection will be there
            Ok(_) => return note_named(url, None),
            Err(error) => {
                let error = said_once(&error);
                why = Some(if several { format!("{error} ({at})") } else { error.to_string() });
            }
        }
    }
    note_named(url, why);
}

#[cfg(test)]
pub(super) mod tests {
    use super::*;
    use std::io::{BufRead, BufReader, Write};
    use std::net::{Shutdown, TcpListener, TcpStream};
    use std::sync::atomic::AtomicUsize;

    /// As much of a server as a connection asks for: a greeting that names
    /// `others`, and a pong for each ping.
    pub struct Greeter {
        port: u16,
        pub others: Arc<Mutex<Vec<String>>>,
        taken: Arc<Mutex<Vec<TcpStream>>>,
        closed: Arc<AtomicUsize>,
        gone: Arc<AtomicBool>,
    }

    impl Greeter {
        pub fn start() -> Greeter {
            let listener = TcpListener::bind("127.0.0.1:0").unwrap();
            let port = listener.local_addr().unwrap().port();
            let greeter = Greeter {
                port,
                others: Arc::default(),
                taken: Arc::default(),
                closed: Arc::default(),
                gone: Arc::default(),
            };
            let (others, taken, closed, gone) =
                (greeter.others.clone(), greeter.taken.clone(), greeter.closed.clone(), greeter.gone.clone());
            std::thread::spawn(move || {
                for stream in listener.incoming() {
                    if gone.load(Ordering::Relaxed) {
                        return;
                    }
                    let Ok(mut stream) = stream else { return };
                    let named = serde_json::to_string(&*others.lock().unwrap()).unwrap();
                    let info = format!(
                        "INFO {{\"server_id\":\"{port}\",\"version\":\"2.14.11\",\"max_payload\":1048576,\"connect_urls\":{named}}}\r\n"
                    );
                    stream.write_all(info.as_bytes()).unwrap();
                    taken.lock().unwrap().push(stream.try_clone().unwrap());
                    let closed = closed.clone();
                    std::thread::spawn(move || {
                        for line in BufReader::new(stream.try_clone().unwrap()).lines() {
                            let Ok(line) = line else { break };
                            if line == "PING" && stream.write_all(b"PONG\r\n").is_err() {
                                break;
                            }
                        }
                        closed.fetch_add(1, Ordering::Relaxed);
                    });
                }
            });
            greeter
        }

        pub fn at(&self) -> String {
            format!("127.0.0.1:{}", self.port)
        }

        /// The connections taken so far, and those of them that ended.
        pub fn connections(&self) -> (usize, usize) {
            (self.taken.lock().unwrap().len(), self.closed.load(Ordering::Relaxed))
        }

        fn stop(&self) {
            self.gone.store(true, Ordering::Relaxed);
            // wakes the listener, which then ends
            let _ = TcpStream::connect(self.at());
            for stream in self.taken.lock().unwrap().iter() {
                let _ = stream.shutdown(Shutdown::Both);
            }
        }
    }

    fn until(what: impl Fn() -> bool) -> bool {
        let end = Instant::now() + Duration::from_secs(10);
        while !what() {
            if Instant::now() > end {
                return false;
            }
            std::thread::sleep(Duration::from_millis(20));
        }
        true
    }

    #[test]
    fn a_server_named_later_is_where_the_connection_goes_when_its_own_is_gone() {
        let (first, other) = (Greeter::start(), Greeter::start());
        let url = format!("nats://{}", first.at());
        let bus = connect(&url).unwrap();
        let link = bus.0.link.clone();
        // a lone server names nobody: nothing is learned and nothing changes
        assert!(!wait(look(&url, &link)));
        assert!(until(|| first.connections() == (2, 1)), "{:?}", first.connections());
        assert!(learned(&url).is_empty());
        // the other comes, after the connection opened
        *first.others.lock().unwrap() = vec![first.at(), other.at()];
        *other.others.lock().unwrap() = vec![first.at(), other.at()];
        assert!(wait(look(&url, &link)));
        // each look closed what it opened, and the shared one stayed
        let both = || (first.connections(), other.connections());
        let open = || first.connections().0 - first.connections().1 + other.connections().0 - other.connections().1;
        assert!(until(|| link.up() && open() == 1), "{:?}", both());
        assert_eq!(first.connections().0 + other.connections().0, 3, "{:?}", both());
        assert_eq!(servers_of(&url).unwrap().len(), 2);
        first.stop();
        assert!(until(|| link.up() && other.connections().0 > other.connections().1), "{:?}", both());
        assert!(!wait(look(&url, &link)), "learned twice");
    }

    #[test]
    fn a_connection_apart_goes_to_a_server_named_later_too() {
        let (first, other) = (Greeter::start(), Greeter::start());
        let url = format!("nats://{}", first.at());
        let (shared, own) = (connect(&url).unwrap(), connect_own(&url).unwrap());
        let ended = connect_own(&url).unwrap();
        let links = [shared.0.link.clone(), own.0.link.clone()];
        drop(ended);
        assert_eq!(apart(&url).len(), 1, "one that nothing holds is told nothing");
        for greeter in [&first, &other] {
            *greeter.others.lock().unwrap() = vec![first.at(), other.at()];
        }
        assert!(wait(look(&url, &links[0])));
        first.stop();
        let open = || other.connections().0 - other.connections().1;
        assert!(until(|| links.iter().all(|link| link.up()) && open() == 2), "{:?}", other.connections());
    }

    #[test]
    fn a_connection_that_is_down_says_what_refused_the_last_try() {
        // nobody listens there
        let one = "nats://127.0.0.1:1";
        note_down(one, None);
        note_down(one, Some("IO error"));
        wait(look_down(one));
        let why = away_because(one).unwrap();
        assert!(why.contains("refused"), "{why}");
        assert!(!why.contains("127.0.0.1"), "{why}");
        // the client's next try says less, and does not replace it
        note_down(one, Some("IO error"));
        assert_eq!(away_because(one), Some(why));
        note_up(one);
        assert_eq!(away_because(one), None);

        let two = "nats://user:hidden@127.0.0.1:1,nats://user:hidden@127.0.0.1:2";
        note_down(two, None);
        wait(look_down(two));
        let why = away_because(two).unwrap();
        assert!(why.contains("refused") && why.ends_with("(127.0.0.1:2)"), "{why}");
        assert!(!why.contains("hidden"), "{why}");
        note_up(two);
        // a look that ends after the connection is back says nothing
        wait(look_down(two));
        assert_eq!((away_since(two), away_because(two)), (None, None));
    }

    /// A server that takes no user.
    fn refusing() -> u16 {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        std::thread::spawn(move || {
            for stream in listener.incoming() {
                let Ok(mut stream) = stream else { return };
                let _ = stream.write_all(b"INFO {\"server_id\":\"no\",\"version\":\"2.14.11\",\"max_payload\":1048576,\"auth_required\":true}\r\n");
                let mut heard = BufReader::new(stream.try_clone().unwrap());
                let _ = heard.read_line(&mut String::new());
                let _ = stream.write_all(b"-ERR 'Authorization Violation'\r\n");
                // closed once its client has: what it sent is read until then
                let _ = std::io::copy(&mut heard, &mut std::io::sink());
            }
        });
        port
    }

    #[test]
    fn a_server_that_takes_no_user_says_so_once() {
        let port = refusing();
        let one = format!("nats://127.0.0.1:{port}");
        note_down(&one, None);
        wait(look_down(&one));
        assert_eq!(away_because(&one).as_deref(), Some("authorization violation"));
        note_up(&one);

        let two = format!("nats://127.0.0.1:1,nats://127.0.0.1:{port}");
        note_down(&two, None);
        wait(look_down(&two));
        assert_eq!(away_because(&two), Some(format!("authorization violation (127.0.0.1:{port})")));
        note_up(&two);
    }

    #[test]
    fn a_look_is_due_soon_then_each_minute_and_after_ten_with_nothing_new_each_ten() {
        let start = Instant::now();
        let mut pace = Pace::from(start);
        assert!(!pace.due(true, start + FIRST - TICK) && pace.due(true, start + FIRST));
        let mut now = start + FIRST;
        pace.looked(now, false);
        for _ in 1..NOTHING_NEW {
            assert!(!pace.due(true, now + EVERY - TICK));
            now += EVERY;
            assert!(pace.due(true, now));
            pace.looked(now, false);
        }
        assert!(!pace.due(true, now + RARELY - TICK));
        assert!(pace.due(true, now + RARELY));
        pace.looked(now + RARELY, true);
        assert!(pace.due(true, now + RARELY + EVERY), "something new brings the minute back");
        // down: at once, then each minute
        assert!(pace.due(false, now));
        pace.down = Some(now);
        assert!(!pace.due(false, now + EVERY - TICK));
        assert!(pace.due(false, now + EVERY));
        assert!(!pace.due(true, now) && pace.down.is_none());
    }
}
