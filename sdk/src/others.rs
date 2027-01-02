//! What one server of a cluster cannot say, asked of the others.
//!
//! A server that knows no leader of a stream or a consumer answers `10008` to a
//! question about it at once, and the bus delivers one answer to a question of
//! its API: the leader's is then not heard, and listening longer brings
//! nothing. So the question is asked again, of this server and of the others,
//! each over a connection of its own. These connections are opened when a
//! question first needs them, one to a server for the whole process, and closed
//! once none has for [`KEPT_FOR`].

use super::*;
use futures_util::stream::FuturesUnordered;

/// How long the connections to the other servers are kept after their last use.
const KEPT_FOR: Duration = if cfg!(test) { Duration::from_secs(3) } else { Duration::from_secs(60) };

/// How long a server is given to take a connection.
const OPENED_WITHIN: Duration = Duration::from_millis(500);

/// How long a server that took no connection is left out.
const AGAIN_AFTER: Duration = Duration::from_secs(5);

/// The pause before a server is asked again, twice as long each time.
const FIRST_PAUSE: Duration = Duration::from_millis(50);

/// The connections of one URL.
struct Kept {
    url: String,
    used: Instant,
    /// Held while connections are opened: the questions that come meanwhile
    /// take those, and open none.
    servers: Arc<futures_util::lock::Mutex<Vec<Other>>>,
}

static KEPT: Mutex<Vec<Kept>> = Mutex::new(Vec::new());

/// One server that a connection of the URL may go to.
struct Other {
    address: ServerAddr,
    /// The identity that its last greeting gave: a server can be named twice.
    id: Option<String>,
    client: Option<Client>,
    /// When the last try that opened no connection to it ended.
    tried: Option<Instant>,
}

impl Other {
    /// The identity of the server at the end of its connection, which is up.
    fn up(&self) -> Option<String> {
        let up = |client: &&Client| client.connection_state() == State::Connected;
        self.client.as_ref().filter(up).map(|client| client.server_info().server_id)
    }
}

/// The first answer that is not a `10008`, of the server that `link` is on or of
/// another one: each is asked on its own, again and again. None when none came
/// within [`ANOTHER_ANSWER_WITHIN`].
pub(super) async fn asked(link: &Link, subject: String, body: Bytes) -> Option<async_nats::Message> {
    let any = async {
        let others = connections(link).await;
        let every = std::iter::once(&link.client).chain(&others);
        let mut asking: FuturesUnordered<_> = every.map(|client| until_good(client, &subject, &body)).collect();
        asking.next().await
    };
    timeout(ANOTHER_ANSWER_WITHIN, any).await.ok().flatten()
}

/// The first answer of the server of `client` that is not a `10008`: the
/// question is asked again after a pause, twice as long each time.
async fn until_good(client: &Client, subject: &str, body: &Bytes) -> async_nats::Message {
    let mut pause = FIRST_PAUSE;
    loop {
        match client.request(subject.to_string(), body.clone()).await {
            Ok(answer) if answer.status.is_none() && !not_available(&answer.payload) => return answer,
            _ => {}
        }
        tokio::time::sleep(pause).await;
        pause *= 2;
    }
}

/// A connection to each server of the URL of `link` but the one it is on. Those
/// that are missing are opened, all at once. A server that does not take one is
/// left out for [`AGAIN_AFTER`].
async fn connections(link: &Link) -> Vec<Client> {
    let (Ok(configured), Ok(mut known)) = (written(&link.url), servers_of(&link.url)) else { return Vec::new() };
    // those that the link's own greeting names: no look may have been due yet
    known.extend(look::named(&configured, &link.client.server_info().connect_urls));
    let kept = kept_for(&link.url);
    let mut servers = kept.lock().await;
    let own = link.client.server_info().server_id;
    // That greeting may be older than the routes of the server it came from: a
    // link that opened as its server started. What is opened now is greeted
    // now, the link's own server too, and the servers named then are opened.
    let named = open(&mut servers, &configured, known, &own).await;
    open(&mut servers, &configured, named, &own).await;
    let mut taken = vec![own.clone()];
    let mut others = Vec::new();
    for other in servers.iter() {
        if let (Some(id), Some(client)) = (other.up(), &other.client) {
            if !taken.contains(&id) {
                taken.push(id);
                others.push(client.clone());
            }
        }
    }
    if others.is_empty() {
        // it may name one a moment later
        for server in servers.iter_mut().filter(|server| server.id.as_ref() == Some(&own)) {
            (server.id, server.tried) = (None, Some(Instant::now()));
        }
    }
    others
}

/// `named` added to `servers`, and a connection opened to each that is due one.
/// The servers that their greetings name.
async fn open(servers: &mut Vec<Other>, configured: &[ServerAddr], named: Vec<ServerAddr>, own: &str) -> Vec<ServerAddr> {
    for address in named {
        if !servers.iter().any(|other| (other.address.host(), other.address.port()) == (address.host(), address.port())) {
            servers.push(Other { address, id: None, client: None, tried: None });
        }
    }
    let mut held = vec![own.to_string()];
    for other in servers.iter_mut() {
        match other.up() {
            Some(id) => held.push(id),
            None => other.client = None,
        }
    }
    let due: Vec<usize> = (0..servers.len())
        .filter(|&at| {
            let other = &servers[at];
            other.client.is_none()
                && other.tried.is_none_or(|tried| tried.elapsed() >= AGAIN_AFTER)
                && other.id.as_ref().is_none_or(|id| !held.contains(id))
        })
        .collect();
    let dials = due.iter().map(|&at| {
        timeout(OPENED_WITHIN, look::dial(configured, vec![servers[at].address.clone()]))
    });
    let dials: Vec<_> = dials.collect();
    let mut named = Vec::new();
    for (at, dialed) in due.into_iter().zip(join_all(dials).await) {
        let Ok(Ok(client)) = dialed else {
            servers[at].tried = Some(Instant::now());
            continue;
        };
        let greeting = client.server_info();
        named.extend(look::named(configured, &greeting.connect_urls));
        let id = greeting.server_id;
        servers[at].id = Some(id.clone());
        // the link's own server, or one that has a connection: dropped
        if !held.contains(&id) {
            held.push(id);
            servers[at].client = Some(client);
        }
    }
    named
}

/// The connections of `url`, used now. The first use starts the task that
/// closes them, and ends with them.
fn kept_for(url: &str) -> Arc<futures_util::lock::Mutex<Vec<Other>>> {
    let mut all = KEPT.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
    if let Some(kept) = all.iter_mut().find(|kept| kept.url == url) {
        kept.used = Instant::now();
        return kept.servers.clone();
    }
    let servers: Arc<futures_util::lock::Mutex<Vec<Other>>> = Arc::default();
    all.push(Kept { url: url.to_string(), used: Instant::now(), servers: servers.clone() });
    let url = url.to_string();
    runtime().spawn(async move {
        let mut left = KEPT_FOR;
        loop {
            tokio::time::sleep(left).await;
            let mut all = KEPT.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
            let Some(at) = all.iter().position(|kept| kept.url == url) else { return };
            match KEPT_FOR.checked_sub(all[at].used.elapsed()) {
                Some(more) if !more.is_zero() => left = more,
                _ => {
                    all.swap_remove(at);
                    return;
                }
            }
        }
    });
    servers
}

#[cfg(test)]
#[path = "others_tests.rs"]
mod tests;
