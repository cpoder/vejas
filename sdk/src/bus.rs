// The bus island (ADR-0035): every NATS byte of the runtime goes through here.
//
// The runtime is synchronous and thread-based; the NATS client is not. So
// `async-nats` lives on one small tokio runtime owned by this module, and the
// rest of the code sees a blocking API and no NATS type. A flow, a connector or
// a supervisor is still a plain OS thread that calls a plain function.
//
// Three rules keep the island honest:
//
//   * Every call that leaves a thread for the island goes through `wait`, which
//     parks that OS thread. `wait` is never called from inside the runtime: the
//     event callback and the echo task below are the only code that runs there,
//     and neither calls back into this API. tokio panics rather than deadlocks
//     if that ever changes (a test pins it).
//   * The connection is shared. `connect` returns the one `Bus` of a URL, whoever
//     asks, so a thousand flows are a thousand threads on one socket instead of
//     two thousand sockets.
//   * What the sync client gave for free is rebuilt here on purpose, because
//     `async-nats` does not give it: see `Batch::confirm`.
//
// It lives in the connector crate (ADR-0038), which the runtime and the
// standalone connectors (IBM MQ, AMQP) depend on, and it names no other module
// of it: no `crate::` import.

use crate::names;
use std::cell::{Cell, RefCell};
use std::collections::{HashMap, VecDeque};
use std::future::Future;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::mpsc::{sync_channel, SyncSender, TrySendError};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use async_nats::client::{Request, RequestErrorKind, Statistics};
use async_nats::connection::State;
use async_nats::jetstream::{self, kv, object_store};
use async_nats::{
    Client, ClientError, ConnectOptions, Event, HeaderMap, HeaderName, ServerAddr, StatusCode, Subject, Subscriber,
};
use bytes::Bytes;
use futures_util::future::join_all;
use futures_util::{FutureExt, StreamExt, TryStreamExt};
use ring::digest;
use serde_json::{json, Value};
use tokio::runtime::Runtime;
use tokio::sync::oneshot;
use tokio::time::timeout;

use crate::clock::Moment;
use crate::envelope::{self, Envelope};
use crate::left::Left;
use crate::window::Window;

#[path = "look.rs"]
mod look;

#[path = "others.rs"]
mod others;

// ───────────────────────── the runtime ─────────────────────────

/// Worker threads of the island. One connection is one task, and the worker runs
/// nothing that blocks: a second one bought nothing at 1, 10 or 50 flows (ADR-0035).
const WORKERS: usize = 1;

/// How long a publish may wait for room in a connection's queue. Past it the
/// connection is gone for good enough reasons to say so to the caller.
const SEND_WAIT: Duration = Duration::from_secs(5);

/// How long a barrier may wait for its echo (the sync client's flush timeout).
const BARRIER_WAIT: Duration = Duration::from_secs(10);

/// How often the client asks a server that has said nothing whether it is
/// there. It gives the connection up at the third ping with no answer, 20 to
/// 30 s after the server's last word: a machine that vanishes closes nothing.
/// Not less: a server frozen, or a link slow, for some seconds is not a server
/// that is gone, and an ack wait is 30 s.
const PING: Duration = Duration::from_secs(10);

/// The answers of a stored batch awaited at a time. The JetStream context lends
/// a permit to each publish that awaits its answer and takes it back once the
/// answer is awaited: a batch that sent all its publishes before awaiting any
/// held one permit per publish, and the one past the context's limit waited
/// for a permit that only its own waiting could give back (5 000 by default).
const ANSWERS_AT_ONCE: usize = 1024;

/// The permits the JetStream context lends: more than all the batches that
/// can await `ANSWERS_AT_ONCE` answers at once will ever ask for.
const ACKS_IN_FLIGHT: usize = 1 << 24;

/// How long what the bus read of the account's streams stands before it is
/// read again, in the background (see [`Bus::batch_stored`]): a stream made or
/// deleted by someone else is seen within this time. One the runtime makes is
/// seen at once.
pub const STREAMS_SEEN_FOR: Duration = Duration::from_secs(30);

/// After a failed first connect, later callers get the same answer for this
/// long instead of queueing on the registry lock behind a dead address.
const CONNECT_MEMO: Duration = Duration::from_secs(1);

fn runtime() -> &'static Runtime {
    static RUNTIME: OnceLock<Runtime> = OnceLock::new();
    RUNTIME.get_or_init(|| {
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(WORKERS)
            .thread_name("vejas-bus")
            .enable_all()
            .build()
            .expect("the bus runtime")
    })
}

/// The lines that wait for a log that takes none, at most: past it a line is
/// dropped.
const LINES_WAITING: usize = 1024;

/// Write a line that a task of the island says, on a thread of its own, each
/// in its order: a log that takes no line would hold the only worker, and
/// every connection with it.
fn aside(line: String) {
    static LINES: OnceLock<SyncSender<String>> = OnceLock::new();
    let lines = LINES.get_or_init(|| {
        let (lines, waiting) = sync_channel::<String>(LINES_WAITING);
        let write = move || waiting.iter().for_each(|line| eprintln!("{line}"));
        // without the thread, who says a line writes it
        let _ = std::thread::Builder::new().name("bus-log".into()).spawn(write);
        lines
    });
    if let Err(TrySendError::Disconnected(line)) = lines.try_send(line) {
        eprintln!("{line}");
    }
}

/// Park this OS thread on a future of the island. Never call it from a task of
/// the runtime itself.
fn wait<F: Future>(future: F) -> F::Output {
    runtime().block_on(future)
}

/// `wait`, for at most `within`; `None` if the time ran out. The timer has to be
/// built inside the runtime, which is why this is not `wait(timeout(..))`.
fn wait_for<F: Future>(within: Duration, future: F) -> Option<F::Output> {
    wait(async { timeout(within, future).await.ok() })
}

/// `future`, bounded by `SEND_WAIT`, with its error as text.
async fn sent<T, E: std::fmt::Display>(
    future: impl Future<Output = Result<T, E>>,
) -> Result<T, String> {
    match timeout(SEND_WAIT, future).await {
        Ok(result) => result.map_err(|e| e.to_string()),
        Err(_) => Err("timed out: the bus connection is not taking writes".into()),
    }
}

/// How long a message has for its connection to be up and for its stream to
/// answer: the library's own wait for a request.
const ANSWER_WAIT: Duration = Duration::from_secs(5);

/// How often a connection that is down is looked at while a message waits for it.
const UP_EVERY: Duration = Duration::from_millis(20);

/// Run `publish`, which hands a message to `client` and awaits the stream's
/// answer, once the connection is up, both within `ANSWER_WAIT`. None: the time
/// ran out. Nothing is handed to a connection that is known to be down: the
/// library would keep the message and send it when the connection is back,
/// after its caller has been told that it was not stored. A message handed over
/// just before the connection is known to be down can still leave later.
async fn once_up<F: Future>(client: &async_nats::Client, publish: F) -> Option<F::Output> {
    let handed = async {
        while client.connection_state() != State::Connected {
            tokio::time::sleep(UP_EVERY).await;
        }
        publish.await
    };
    timeout(ANSWER_WAIT, handed).await.ok()
}

// ───────────────────────── the JetStream API ─────────────────────────
//
// In a cluster, a server that knows no leader of a stream or a consumer answers
// `10008` to what is asked of it, and the bus delivers one answer to a question
// of its API, the first: the leader's is then not heard. So what only reads is
// asked again, of this server and of the others ([`others`]). What changes
// something is sent once. A publish is left as it is: only a leader answers one.
/// How long another answer is looked for after a `10008`.
const ANOTHER_ANSWER_WITHIN: Duration = Duration::from_secs(1);

/// How long the first answer to a request that changes something is waited for:
/// as long as the client waits for a request.
const CHANGE_ANSWER_WITHIN: Duration = Duration::from_secs(10);

/// A request of the JetStream API: the first answer, unless it is a `10008`,
/// and then the first one that is not, asked of every server within
/// [`ANOTHER_ANSWER_WITHIN`]. The `10008` when no other came.
async fn ask(link: &Link, subject: String, body: Bytes) -> Result<async_nats::Message, async_nats::RequestError> {
    let client = &link.client;
    if !only_reads(&subject) {
        return ask_once(client, subject, body).await;
    }
    let first = client.request(subject.clone(), body.clone()).await?;
    if !not_available(&first.payload) {
        return Ok(first);
    }
    Ok(others::asked(link, subject, body).await.unwrap_or(first))
}

/// A request that can be made twice and changes nothing.
fn only_reads(subject: &str) -> bool {
    const READS: [&str; 7] = [
        "STREAM.INFO.", "STREAM.NAMES", "STREAM.LIST", "STREAM.MSG.GET.",
        "CONSUMER.INFO.", "CONSUMER.NAMES.", "CONSUMER.LIST.",
    ];
    let verb = subject.strip_prefix("$JS.API.").unwrap_or(subject);
    verb == "INFO" || READS.iter().any(|read| verb.starts_with(read))
}

/// A request that changes something, sent once: done twice it would say what
/// the second time did, or undo the first. Its answers all come to one inbox,
/// which is listened to for longer after a `10008`.
async fn ask_once(client: &async_nats::Client, subject: String, body: Bytes) -> Result<async_nats::Message, async_nats::RequestError> {
    use async_nats::{RequestError, RequestErrorKind};
    let sent = timeout(CHANGE_ANSWER_WITHIN, async {
        let mut answers = sent_to_an_inbox(client, subject, body).await?;
        let first = answers.next().await.ok_or_else(|| RequestError::new(RequestErrorKind::Other))?;
        Ok::<_, RequestError>((first, answers))
    });
    let (first, mut answers) = sent.await.map_err(|_| RequestError::new(RequestErrorKind::TimedOut))??;
    if first.status == Some(StatusCode::NO_RESPONDERS) {
        return Err(RequestError::new(RequestErrorKind::NoResponders));
    }
    if !not_available(&first.payload) {
        return Ok(first);
    }
    Ok(a_good_one(&mut answers).await.unwrap_or(first))
}

/// `body` published on `subject` with an inbox of its own, and what comes to it.
async fn sent_to_an_inbox(
    client: &async_nats::Client,
    subject: String,
    body: Bytes,
) -> Result<async_nats::Subscriber, async_nats::RequestError> {
    use async_nats::{RequestError, RequestErrorKind};
    // as many tokens as the client's own replies have, for the permissions
    let inbox = format!("{}.1", client.new_inbox());
    let answers = client.subscribe(inbox.clone()).await.map_err(|_| RequestError::new(RequestErrorKind::Other))?;
    let sent = client.publish_with_reply(subject, inbox, body).await;
    sent.map_err(|_| RequestError::new(RequestErrorKind::Other))?;
    Ok(answers)
}

/// The first answer to come that is not a `10008`, if one does.
async fn a_good_one(answers: &mut async_nats::Subscriber) -> Option<async_nats::Message> {
    let good = async {
        while let Some(answer) = answers.next().await {
            if answer.status.is_none() && !not_available(&answer.payload) {
                return Some(answer);
            }
        }
        None
    };
    timeout(ANOTHER_ANSWER_WITHIN, good).await.ok().flatten()
}

/// The answer is the error `10008`. An error is short: a longer answer is not
/// read for one.
fn not_available(payload: &[u8]) -> bool {
    payload.len() < 1024 && matches!(answer_of(payload), Err((Some(NOT_AVAILABLE), _)))
}

/// A message as a stream's leader gives it to who asks for it by its sequence
/// or its subject.
struct Raw {
    subject: String,
    sequence: u64,
    payload: Bytes,
    headers: HeaderMap,
    /// When the stream stored it, in nanoseconds since 1970.
    nanos: i64,
}

/// `STREAM.MSG.GET` of `stream` with `asked`: the message, None when the stream
/// holds none such.
async fn raw_message(link: &Link, stream: &str, asked: Value) -> Result<Option<Raw>, String> {
    let reply = ask(link, format!("$JS.API.STREAM.MSG.GET.{stream}"), asked.to_string().into()).await;
    match answer_of(&reply.map_err(|e| e.to_string())?.payload) {
        Ok(answer) => raw_of(&answer["message"]).map(Some),
        Err((Some(MESSAGE_NOT_FOUND), _)) => Ok(None),
        Err((_, what)) => Err(what),
    }
}

/// The message of a `STREAM.MSG.GET` answer.
fn raw_of(message: &Value) -> Result<Raw, String> {
    let bytes = |field: &str| match message[field].as_str() {
        Some(text) => from_base64(text).ok_or_else(|| format!("the server gives a message whose {field} cannot be read")),
        None => Ok(Vec::new()),
    };
    Ok(Raw {
        subject: message["subject"].as_str().unwrap_or_default().to_string(),
        sequence: message["seq"].as_u64().ok_or("the server gives a message without its sequence")?,
        payload: bytes("data")?.into(),
        headers: headers_of(&bytes("hdrs")?)?,
        nanos: message["time"]
            .as_str()
            .and_then(crate::envelope::rfc3339_nanos)
            .ok_or("the server does not say when it stored a message")?,
    })
}

/// A stored message's headers from their bytes on the wire, read as the NATS
/// client reads them; none for no bytes.
fn headers_of(wire: &[u8]) -> Result<HeaderMap, String> {
    let mut headers = HeaderMap::new();
    if wire.is_empty() {
        return Ok(headers);
    }
    let mut lines = std::str::from_utf8(wire).map_err(|_| "a message's headers are not UTF-8")?.lines().peekable();
    if !lines.next().is_some_and(|line| line.starts_with("NATS/1.0")) {
        return Err("a message's headers do not begin with NATS/1.0".into());
    }
    while let Some(line) = lines.next() {
        if line.is_empty() {
            continue;
        }
        let (name, value) = line.split_once(':').ok_or("a line of a message's headers has no colon")?;
        let mut value = value.trim().to_string();
        while let Some(more) = lines.next_if(|line| line.starts_with([' ', '\t'])) {
            value.push(' ');
            value.push_str(more.trim());
        }
        let name: HeaderName = name.parse().map_err(|_| "a message's header has a name that cannot be read")?;
        headers.insert(name, value.as_str());
    }
    Ok(headers)
}

/// A key's last write: a value, or the marker of a delete or a purge.
struct Written {
    value: Bytes,
    revision: u64,
    put: bool,
    nanos: i128,
}

impl Written {
    fn of(entry: kv::Entry) -> Written {
        Written {
            put: entry.operation == kv::Operation::Put,
            nanos: entry.created.unix_timestamp_nanos(),
            value: entry.value,
            revision: entry.revision,
        }
    }
}

/// What the headers of a stored write say: a value, not a marker.
fn is_value(headers: &HeaderMap) -> bool {
    match headers.get("KV-Operation") {
        Some(operation) => !matches!(operation.as_str(), "DEL" | "PURGE"),
        None => !matches!(headers.get("Nats-Marker-Reason").map(|why| why.as_str()), Some("MaxAge" | "Purge" | "Remove")),
    }
}

/// The key's last write, as [`kv::Store::entry`] reads it: from the stream's
/// leader, by [`ask`]. A bucket that lets any copy answer (`allow_direct`,
/// which the runtime's own do not) is read by the client, as no server without
/// a leader answers that.
async fn last_write(link: &Link, store: &kv::Store, key: &str) -> Result<Option<Written>, String> {
    let stream = &store.stream.cached_info().config;
    if stream.allow_direct {
        return Ok(store.entry(key).await.map_err(|e| e.to_string())?.map(Written::of));
    }
    // a wildcard in the subject would read another key
    let whole = !key.is_empty() && !key.starts_with('.') && !key.ends_with('.');
    if !whole || !key.bytes().all(|c| c.is_ascii_alphanumeric() || b"-/_=.".contains(&c)) {
        return Err(kv::EntryError::new(kv::EntryErrorKind::InvalidKey).to_string());
    }
    let asked = json!({"last_by_subj": format!("{}{key}", store.prefix)});
    let write = raw_message(link, &stream.name, asked).await?;
    Ok(write.map(|write| Written {
        put: is_value(&write.headers),
        value: write.payload,
        revision: write.sequence,
        nanos: write.nanos.into(),
    }))
}

// ───────────────────────── connections ─────────────────────────
//
// A public method that takes `impl Into<Bytes>`, `impl AsRef<[u8]>` or a trace
// converts its arguments and hands them to a private method that takes concrete
// types. Generic code is compiled again in every crate that calls it: the
// runtime and each connector call the bus, so the async body, with the NATS
// client code it pulls in, lives in the private method and is compiled once,
// here.

/// One NATS connection, and the way to prove the server has read it.
struct Link {
    /// The URL it was opened from, which names the other servers.
    url: String,
    client: Client,
    stats: Arc<Statistics>,
    /// An inbox only this connection listens to. What the link waits for on
    /// it comes on a subject of its own below it, its number.
    inbox: String,
    next_id: AtomicU64,
    waiting: Arc<Waiting>,
    /// What the server said it refuses this user: its permissions errors,
    /// each with when it last said so.
    refusals: Arc<Refusals>,
    made: Mutex<HashMap<String, Made>>,
    /// The parts of objects that are on their way.
    parts: Window,
    /// The consumers that a lone reader of this process has looked at, by
    /// stream and name ([`Puller::alone`]).
    beside: Mutex<HashMap<String, Beside>>,
    /// The task that hears the inbox. Its subscription holds the connection
    /// open: it ends with the link.
    hearing: tokio::task::JoinHandle<()>,
}

type Refusals = Mutex<Vec<(String, Instant)>>;

/// A shared connection that is down.
struct Away {
    url: String,
    /// In seconds of the epoch.
    since: u64,
    /// Why the last try to connect failed, in the client's words.
    why: Option<String>,
    /// What refused a connection of our own, which says more ([`look`]).
    named: Option<String>,
}

static AWAY: Mutex<Vec<Away>> = Mutex::new(Vec::new());

fn away<R>(url: &str, read: impl FnOnce(&Away) -> R) -> Option<R> {
    let all = AWAY.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
    all.iter().find(|away| away.url == url).map(read)
}

/// Since when the shared connection of `url` ([`connect`]) is down, as its own
/// events said, or its first connection that failed. None while it is up, and
/// before it is first tried. It sends nothing and waits for nothing.
pub fn away_since(url: &str) -> Option<u64> {
    away(url, |away| away.since)
}

/// Why it is still down: what refused the last look at the servers, or else
/// the client's words for the last try to connect. None while it is up, and
/// before a try has failed.
pub fn away_because(url: &str) -> Option<String> {
    away(url, |away| away.named.clone().or_else(|| away.why.clone())).flatten()
}

/// The shared connection of `url` is up.
fn note_up(url: &str) {
    AWAY.lock().unwrap_or_else(std::sync::PoisonError::into_inner).retain(|away| away.url != url);
}

/// It is down: the first word of it keeps its time, the last its reason. What
/// a look found stands for as long as the client says less of the same, and no
/// longer than that: another reason is newer.
fn note_down(url: &str, why: Option<&str>) {
    let mut all = AWAY.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
    let why = why.map(|why| said_once(why).to_string());
    match all.iter_mut().find(|away| away.url == url) {
        Some(away) => {
            if let (Some(why), Some(named)) = (&why, &away.named) {
                if !named.starts_with(why.as_str()) {
                    away.named = None;
                }
            }
            away.why = why.or(away.why.take());
        }
        None => {
            let since = SystemTime::now().duration_since(UNIX_EPOCH).map_or(0, |d| d.as_secs());
            all.push(Away { url: url.to_string(), since, why, named: None });
        }
    }
}

/// The client's reason, which may be `X: nats: X`, said once.
fn said_once(why: &str) -> &str {
    match why.split_once(": nats: ") {
        Some((reason, again)) if reason == again => reason,
        _ => why,
    }
}

/// What a look at the servers found of why it is down, None when one takes a
/// connection. Nothing is kept for a connection that is back by now.
fn note_named(url: &str, named: Option<String>) {
    let mut all = AWAY.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
    if let Some(away) = all.iter_mut().find(|away| away.url == url) {
        away.named = named;
    }
}

/// When the server made a stream, as it was last asked.
struct Made {
    asked: Instant,
    /// The connection it was asked on ([`Link::epoch`]).
    epoch: u64,
    /// None when it did not answer.
    made: Option<i64>,
}

/// How long [`Link::stream_made`] keeps an answer: a stream deleted and made
/// again under its name is seen at the latest after this.
const MADE_STANDS: Duration = Duration::from_secs(60);

/// How long a refused pull is taken to stand with no word of it: a puller
/// sends its next one at the latest after [`PULL_LOST`].
const REFUSAL_STANDS: Duration = Duration::from_secs(35);

/// How [`Link::refusals`] keeps that the server refuses this user the
/// subjects of acks ([`JetStream::first_new_ack`]).
const ACKS_REFUSED: &str = "Subscription to $JS.ACK.>";

/// How long nothing is asked for on them then: the server logs each refusal.
const ACKS_REFUSED_FOR: Duration = Duration::from_secs(600);

/// Who waits for which number of a link's inbox.
type Waiting = Mutex<HashMap<u64, oneshot::Sender<()>>>;

/// A link nothing holds any more closes its connection: the task that hears
/// its inbox ends, and with it the last hold on the connection.
impl Drop for Link {
    fn drop(&mut self) {
        self.hearing.abort();
    }
}

impl Link {
    /// When the server made `stream`, 0 when it does not say, None when it
    /// does not answer for it: `silence` is how long that stands before it is
    /// asked again.
    fn stream_made(&self, stream: &str, silence: Duration) -> Option<i64> {
        let epoch = self.epoch();
        let mut all = self.made.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        let stands = |kept: &&Made| kept.asked.elapsed() < if kept.made.is_some() { MADE_STANDS } else { silence };
        if let Some(kept) = all.get(stream).filter(|kept| kept.epoch == epoch).filter(stands) {
            return kept.made;
        }
        let ask = self.client.request(format!("$JS.API.STREAM.INFO.{stream}"), Bytes::new());
        let answered = wait_for(Duration::from_secs(2), ask).and_then(Result::ok);
        let info = answered.and_then(|reply| answer_of(&reply.payload).ok());
        let made = info.map(|info| state_of(&info).created.unwrap_or(0));
        all.insert(stream.to_string(), Made { asked: Instant::now(), epoch, made });
        made
    }

    /// `shared_as` names the server list of the connection that every unit
    /// shares, whose state [`away_since`] gives.
    async fn open(url: String, servers: Vec<ServerAddr>, shared_as: Option<String>) -> Result<Arc<Link>, String> {
        let refusals: Arc<Refusals> = Arc::default();
        let heard_refused = refusals.clone();
        let client = options(&servers)
            .event_callback(move |event| {
                let refusals = heard_refused.clone();
                let shared_as = shared_as.clone();
                async move {
                    match (&shared_as, &event) {
                        (Some(url), Event::Connected) => note_up(url),
                        (Some(url), Event::Disconnected) => note_down(url, None),
                        // a try to connect again that failed
                        (Some(url), Event::ClientError(ClientError::Other(why))) if away_since(url).is_some() => {
                            note_down(url, Some(why))
                        }
                        _ => {}
                    }
                    // of a try that failed, what a look found says more
                    let named = match (&shared_as, &event) {
                        (Some(url), Event::ClientError(ClientError::Other(_))) => {
                            away(url, |away| away.named.clone()).flatten()
                        }
                        _ => None,
                    };
                    match event {
                        Event::Connected | Event::Closed => {}
                        Event::Disconnected => aside("[bus] disconnected, reconnecting".into()),
                        other => {
                            let said = match named {
                                Some(why) => Event::ClientError(ClientError::Other(why)).to_string(),
                                None => other.to_string(),
                            };
                            // one of each, and only those that `listed_if_allowed`,
                            // `refuses` and `refuses_to_open` ask about, the pulls, and
                            // the acks: each look asks for these on a subject of its
                            // own, and their refusals are one, said once
                            let acks = said.to_ascii_lowercase().contains("violation for subscription to \"$js.ack.");
                            let kept = ["CONSUMER.NAMES.", "CONSUMER.LIST.", "CONSUMER.MSG.NEXT.", "STREAM.INFO.KV_", "STREAM.CREATE.KV_", ".GET.KV_", "\"$KV."];
                            let kept = kept.iter().any(|verb| said.contains(verb));
                            let mut said_before = false;
                            if acks || kept {
                                let refusal = if acks { ACKS_REFUSED.to_string() } else { said.clone() };
                                let mut all = refusals.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
                                match all.iter_mut().find(|(before, _)| *before == refusal) {
                                    Some((_, at)) => (*at, said_before) = (Instant::now(), acks),
                                    None => all.push((refusal, Instant::now())),
                                }
                            }
                            if !said_before {
                                aside(format!("[bus] {said}"));
                            }
                        }
                    }
                }
            })
            .connect(servers)
            .await
            .map_err(|e| e.to_string())?;
        let inbox = client.new_inbox();
        let mut heard = client
            .subscribe(format!("{inbox}.*"))
            .await
            .map_err(|e| e.to_string())?;
        let waiting: Arc<Waiting> = Arc::default();
        let waiters = waiting.clone();
        let hearing = tokio::spawn(async move {
            while let Some(answer) = heard.next().await {
                // a status says that nobody took what was asked (a 503)
                if answer.status.is_some() {
                    continue;
                }
                let waiter = number_of(&answer.subject).and_then(|id| waiters.lock().unwrap().remove(&id));
                if let Some(waiter) = waiter {
                    let _ = waiter.send(());
                }
            }
        });
        Ok(Arc::new(Link {
            url,
            stats: client.statistics(),
            client,
            inbox,
            next_id: AtomicU64::new(0),
            waiting,
            made: Mutex::default(),
            parts: Window::default(),
            beside: Mutex::default(),
            refusals,
            hearing,
        }))
    }

    /// Whether the server said that this user may not publish on `subject`.
    fn refused(&self, subject: &str) -> bool {
        self.refusal(subject).is_some()
    }

    /// The server's words for it, and when it last said them.
    fn refusal(&self, subject: &str) -> Option<(String, Instant)> {
        let all = self.refusals.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        // asked at each round of pulls: nothing is made while nothing is refused
        if all.is_empty() {
            return None;
        }
        let quoted = format!("\"{subject}\"");
        all.iter().find(|(said, _)| said.contains("Publish") && said.contains(&quoted)).cloned()
    }

    /// Whether the server refused this user the subjects of acks a short while
    /// ago.
    fn acks_refused(&self) -> bool {
        let all = self.refusals.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        all.iter().any(|(said, at)| said == ACKS_REFUSED && at.elapsed() < ACKS_REFUSED_FOR)
    }

    fn forget_refusal(&self, subject: &str) {
        let quoted = format!("\"{subject}\"");
        let mut all = self.refusals.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        all.retain(|(said, _)| !said.contains(&quoted));
    }

    fn up(&self) -> bool {
        self.client.connection_state() == State::Connected
    }

    /// Which connection this link is on: it moves on every reconnect.
    fn epoch(&self) -> u64 {
        self.stats.connects.load(Ordering::Relaxed)
    }

    /// Wait for a message on a subject of its own, which this gives.
    fn expect(&self) -> (Subject, Word) {
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let (tx, heard) = oneshot::channel();
        self.waiting.lock().unwrap().insert(id, tx);
        (format!("{}.{id}", self.inbox).into(), Word { id, heard, waiting: self.waiting.clone() })
    }

    /// Prove the server has read everything sent on this link so far: publish
    /// to ourselves and wait to hear it. A connection's messages are handled in
    /// the order they were sent, so the echo cannot overtake them.
    async fn barrier(&self) -> Result<(), String> {
        let (echo, mut word) = self.expect();
        sent(self.client.publish(echo, Bytes::new())).await?;
        match timeout(BARRIER_WAIT, &mut word.heard).await {
            Ok(Ok(())) => Ok(()),
            Ok(Err(_)) => Err("the barrier was dropped".to_string()),
            Err(_) => Err("timed out waiting for the server".to_string()),
        }
    }

    /// The barrier, on the connection `epoch` names: one that was replaced in
    /// the meantime fails it, whether or not anything was lost with it.
    async fn barrier_since(&self, epoch: u64) -> Result<(), String> {
        self.barrier().await?;
        if self.epoch() != epoch {
            return Err("the connection was replaced during the batch".into());
        }
        Ok(())
    }
}

/// A word the bus was asked for: that it took what it was told. Dropped, it is
/// waited for no longer.
pub struct Word {
    id: u64,
    heard: oneshot::Receiver<()>,
    waiting: Arc<Waiting>,
}

impl Word {
    /// Whether it came by now: true once.
    pub fn came(&mut self) -> bool {
        self.heard.try_recv().is_ok()
    }

    /// A word, and what says it, for a test without a bus.
    #[cfg(test)]
    pub(crate) fn of_test() -> (oneshot::Sender<()>, Word) {
        let (says, heard) = oneshot::channel();
        (says, Word { id: 0, heard, waiting: Arc::default() })
    }
}

impl Drop for Word {
    fn drop(&mut self) {
        self.waiting.lock().unwrap().remove(&self.id);
    }
}

/// The process's connection to one NATS deployment: a cheap handle, shared by
/// every thread that talks to it.
#[derive(Clone)]
pub struct Bus(Arc<Shared>);

struct Shared {
    /// One connection for everything: publishes, requests, subscriptions, pull
    /// rounds and acks. A connection of their own for the acks bought nothing
    /// here at any flow count (ADR-0035).
    link: Arc<Link>,
    js: jetstream::Context,
    /// How many copies what is made here has, `VEJAS_REPLICAS` (ADR-0046).
    replicas: AtomicU64,
    /// The account's streams, as last read.
    streams: Mutex<StreamsSeen>,
    /// What is left of the runtime's stream is for what flows and rules send
    /// ([`JetStream::keep_for_flows`]).
    sources_wait: AtomicBool,
}

/// The streams of the account as the bus last read them.
#[derive(Default)]
struct StreamsSeen {
    /// When a read last ended; None before the first.
    read_at: Option<Instant>,
    /// A read is under way: the others take what was read before.
    reading: bool,
    /// The streams this runtime made while a read was under way: it may have
    /// begun before them, so they join what it finds.
    made_while_reading: Vec<Stream>,
    /// None until a read succeeds.
    streams: Option<Arc<[Stream]>>,
    /// The last read failed and said so: the next failures keep quiet.
    warned: bool,
    /// The streams a list left out, said once each.
    left_out: Vec<String>,
}

/// What the server's list of the streams gave: those that answered, and the
/// names of those that did not. A cluster leaves out a stream whose leader
/// says nothing in time.
struct Listed {
    streams: Vec<Stream>,
    missing: Vec<String>,
}

/// A stream of the account: its name, and the subjects it stores.
#[derive(Clone)]
struct Stream {
    name: String,
    subjects: Vec<String>,
    /// Whether it answers a publish: one with `no_ack` stores it without a word.
    answers: bool,
    /// How many copies it has, `num_replicas`.
    replicas: u64,
}

/// The line that names the streams of the deployment `names` that have fewer
/// copies than `asked`, the first time `looked` sees a list: None afterwards,
/// with one copy asked, and when each has as many.
fn fewer_copies(looked: &AtomicBool, names: &names::Names, streams: &[Stream], asked: u64) -> Option<String> {
    if asked <= 1 || looked.swap(true, Ordering::Relaxed) {
        return None;
    }
    let fewer: Vec<String> = streams
        .iter()
        .filter(|s| s.replicas < asked && names.keeps(&s.name))
        .map(|s| format!("{} {}", s.name, s.replicas))
        .collect();
    (!fewer.is_empty()).then(|| {
        format!(
            "[vejas] VEJAS_REPLICAS is {asked} and these have fewer: {}. They stay as they are: \
             \"A bus of three servers\" in the guide says how to raise them",
            fewer.join(", ")
        )
    })
}

/// JSStreamReplicasNotSupportedErr: more than one copy asked of one server.
const NOT_CLUSTERED: u64 = 10074;
/// JSClusterNoPeersErr: not enough servers for the copies asked.
const NO_PEERS: u64 = 10005;
/// JSClusterNotAvailErr: the cluster cannot place a stream now.
const NOT_AVAILABLE: u64 = 10008;

/// What is said when the bus refuses to make `stream` with `replicas` copies,
/// and which of the two kinds of refusal it is. None for a refusal that the
/// copies have no part in.
fn refused_copies(stream: &str, replicas: u64, code: Option<u64>, why: &str) -> Option<(usize, String)> {
    if replicas <= 1 {
        return None;
    }
    match code? {
        NOT_CLUSTERED => Some((
            0,
            format!("[vejas] the bus is one server, not a cluster: it makes no stream with VEJAS_REPLICAS={replicas}"),
        )),
        NO_PEERS | NOT_AVAILABLE => {
            let servers = if replicas == 5 { "five" } else { "three" };
            Some((
                1,
                format!(
                    "[vejas] {stream} is not made yet with VEJAS_REPLICAS={replicas}, the bus says \"{why}\": \
                     {servers} servers of the cluster must be up. It is asked again"
                ),
            ))
        }
        _ => None,
    }
}

/// [`refused_copies`], each kind said once in the life of the process.
fn say_refused_copies(stream: &str, replicas: u64, code: Option<u64>, why: &str) {
    static SAID: [AtomicBool; 2] = [AtomicBool::new(false), AtomicBool::new(false)];
    if let Some((kind, line)) = refused_copies(stream, replicas, code, why) {
        if !SAID[kind].swap(true, Ordering::Relaxed) {
            eprintln!("{line}");
        }
    }
}

#[derive(Default)]
struct Registry {
    open: HashMap<String, Bus>,
    failed: HashMap<String, (Instant, String)>,
}

/// The shared connections of this process.
fn buses() -> &'static Mutex<Registry> {
    static BUSES: OnceLock<Mutex<Registry>> = OnceLock::new();
    BUSES.get_or_init(Default::default)
}

/// The version that the server of the shared connection of `url` says now: one
/// updated behind a running process says its new one. None when there is no
/// connection yet, while it is down, and while a connect holds the registry. It
/// connects nothing and waits for nothing.
pub fn server_version(url: &str) -> Option<String> {
    let registry = buses().try_lock().ok()?;
    let link = &registry.open.get(url)?.0.link;
    Some(link.client.server_info().version).filter(|version| link.up() && !version.is_empty())
}

/// The `Bus` of `url` if the process has opened it, whether or not it is up
/// now: nothing is dialled, and it waits for none that is.
pub fn opened(url: &str) -> Option<Bus> {
    let registry = buses().try_lock().ok()?;
    registry.open.get(url).cloned()
}

/// The `Bus` of `url`, connecting on first use. `url` is what `NATS_URL` holds:
/// one server or a comma-separated list, with or without a scheme. Once it has
/// connected, a `Bus` reconnects on its own for as long as the process lives,
/// and threads already holding it pick up where they were. While it is down
/// this answers an error: a unit that starts now backs off and comes back,
/// as it did when every start dialled its own connection.
pub fn connect(url: &str) -> Result<Bus, String> {
    let mut registry = buses()
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    if let Some(bus) = registry.open.get(url) {
        if !bus.0.link.up() {
            return Err("the connection to NATS is down".into());
        }
        return Ok(bus.clone());
    }
    if let Some((at, error)) = registry.failed.get(url) {
        if at.elapsed() < CONNECT_MEMO {
            return Err(error.clone());
        }
    }
    match open(url, Some(url.to_string())) {
        Ok(bus) => {
            note_up(url);
            look::look_after(url.to_string(), bus.0.link.clone());
            registry.open.insert(url.to_string(), bus.clone());
            Ok(bus)
        }
        Err(error) => {
            note_down(url, Some(&error));
            registry
                .failed
                .insert(url.to_string(), (Instant::now(), error.clone()));
            Err(error)
        }
    }
}

/// `nats://user:pass@host` and `nats://token@host`: `async-nats` parses these and
/// then connects without them, so they are handed over here, their escapes read
/// (`%40` is an `@`; the parser writes some of them itself, an `=` as `%3D`). One
/// set for the connection: the first server that names any.
fn with_url_credentials(options: ConnectOptions, servers: &[ServerAddr]) -> ConnectOptions {
    let read = |written: &str| match percent_encoding::percent_decode_str(written).decode_utf8() {
        Ok(text) => text.into_owned(),
        Err(_) => written.to_string(),
    };
    let named = servers
        .iter()
        .find_map(|server| Some((server.username()?, server.password())));
    match named {
        Some((user, Some(pass))) => options.user_and_password(read(user), read(pass)),
        Some((token, None)) => options.token(read(token)),
        None => options,
    }
}

/// What each connection of the runtime is opened with, the credentials among
/// them those that `servers` name.
fn options(servers: &[ServerAddr]) -> ConnectOptions {
    with_url_credentials(ConnectOptions::new(), servers).name("vejas-runtime").ping_interval(PING)
}

/// The servers that a connection of `url` is opened to: those it names, then
/// those a greeting of the bus has named since.
fn servers_of(url: &str) -> Result<Vec<ServerAddr>, String> {
    let mut servers = written(url)?;
    servers.extend(look::learned(url));
    Ok(servers)
}

/// The servers that `url` names.
fn written(url: &str) -> Result<Vec<ServerAddr>, String> {
    url.split(',')
        .map(|server| {
            server
                .trim()
                .parse::<ServerAddr>()
                .map_err(|e| e.to_string())
        })
        .collect()
}

/// A `Bus` on a connection of its own, outside the one every unit shares: for
/// traffic that must never queue in front of a unit's emits and acks (the
/// trace record, ADR-0034). It reconnects on its own like the shared one. Its
/// connection closes once nothing holds the bus, nor anything read through
/// it: a connection opened again for a fresh look at the server replaces it.
pub fn connect_own(url: &str) -> Result<Bus, String> {
    let bus = open(url, None)?;
    look::tell_too(url, &bus.0.link);
    Ok(bus)
}

fn open(url: &str, shared_as: Option<String>) -> Result<Bus, String> {
    let servers = servers_of(url)?;
    let url = url.to_string();
    wait(async move {
        let link = Link::open(url, servers, shared_as).await?;
        let js = jetstream::ContextBuilder::new()
            .max_ack_inflight(ACKS_IN_FLIGHT)
            .build(link.client.clone());
        let replicas = AtomicU64::new(crate::environment::number("VEJAS_REPLICAS"));
        Ok(Bus(Arc::new(Shared { link, js, replicas, streams: Mutex::default(), sources_wait: AtomicBool::new(false) })))
    })
}

impl Bus {
    fn replicas(&self) -> u64 {
        self.0.replicas.load(Ordering::Relaxed)
    }

    pub fn jetstream(&self) -> JetStream {
        JetStream(self.clone(), None)
    }

    /// Wait until the server has read all that this connection told it, its
    /// acks and the messages it gave back among them: what a process does
    /// before it ends. With the connection down there is nothing to wait for.
    pub fn read_by_the_server(&self) -> Result<(), String> {
        if !self.connected() {
            return Ok(());
        }
        wait(self.0.link.barrier())
    }

    /// The connection is up now. A write while it is down waits for it, as
    /// long as its own bound lets it, before it fails.
    pub fn connected(&self) -> bool {
        self.0.link.up()
    }

    /// Whether the server of this connection gives a round trip back within
    /// `within`. No stream takes part in it, and it says nothing of the other
    /// servers of a cluster. A server that is frozen, or a machine that went
    /// without closing anything, gives nothing back while [`Bus::connected`]
    /// still says yes.
    pub fn answers_within(&self, within: Duration) -> bool {
        wait_for(within, self.0.link.barrier()).is_some_and(|heard| heard.is_ok())
    }

    /// Whether the JetStream API answers a question about the account within
    /// `within`, and with no error. A server that is cut from the others of its
    /// cluster, and a cluster with no leader, give no such answer.
    pub fn jetstream_answers_within(&self, within: Duration) -> bool {
        let asked = self.0.link.client.request("$JS.API.INFO", Bytes::new());
        wait_for(within, asked).is_some_and(|reply| reply.is_ok_and(|reply| answer_of(&reply.payload).is_ok()))
    }

    /// Publish one message now, with no promise: for what stands for nothing to
    /// ack. An error means it was never handed to the connection.
    pub fn publish(&self, subject: &str, payload: impl Into<Bytes>) -> Result<(), String> {
        self.send(subject, None, payload.into())
    }

    /// The same, carrying the trace it belongs to (ADR-0034).
    pub fn publish_traced(
        &self,
        subject: &str,
        payload: impl Into<Bytes>,
        trace: &impl TraceContext,
    ) -> Result<(), String> {
        let payload = payload.into();
        let headers = trace_headers_within(trace, payload.len(), self.0.link.client.max_payload());
        self.send(subject, headers, payload)
    }

    fn send(&self, subject: &str, headers: Option<HeaderMap>, payload: Bytes) -> Result<(), String> {
        let client = &self.0.link.client;
        match headers {
            Some(headers) => wait(sent(client.publish_with_headers(subject.to_string(), headers, payload))),
            None => wait(sent(client.publish(subject.to_string(), payload))),
        }
    }

    /// A batch of publishes that leave together, see [`Batch`].
    pub fn batch(&self) -> Batch {
        Batch {
            bus: self.clone(),
            held: Vec::new(),
            stored: None,
            stored_only: false,
            of_a_source: false,
            wait: BARRIER_WAIT,
        }
    }

    /// The same, for a source that counts what a stream stored and nothing
    /// else: each publish waits for a stream's answer, and one to a subject
    /// no stream stores is refused, as one that may clear. Nor is one sent
    /// while sources wait ([`JetStream::keep_for_flows`]).
    pub fn batch_of_a_source(&self) -> Batch {
        Batch { stored_only: true, of_a_source: true, ..self.batch() }
    }

    /// Why a source may not publish `subject` now: sources wait, and the
    /// runtime's own stream takes it.
    pub(crate) fn kept_from_sources(&self, subject: &str) -> Option<String> {
        if !self.0.sources_wait.load(Ordering::Relaxed) {
            return None;
        }
        let names = crate::names::here();
        let taken = taker(self.streams_seen().as_deref(), &format!("{}.>", names.root), subject) == Some(names.stream.as_str());
        taken.then(|| format!("the stream {} is full for sources: what is left of it is for what flows send", names.stream))
    }

    /// The same, for the emits of units: a publish to a subject a stream
    /// stores waits for that stream's answer, and its batch is confirmed once
    /// the stream has said it stored it. The others keep the barrier. Those
    /// under `root` that no stream stores are taken for stored ones as long as
    /// the bus has not seen the runtime's stream, which holds them: until it has
    /// read the account's streams, which takes a permission to list them, and
    /// where that stream could not be made.
    pub fn batch_stored(&self, root: &str) -> Batch {
        Batch {
            bus: self.clone(),
            held: Vec::new(),
            stored: Some(format!("{root}.>")),
            stored_only: false,
            of_a_source: false,
            wait: BARRIER_WAIT,
        }
    }

    /// Whether the account has a stream named `name`, as the bus last read the
    /// streams. False until it could read them.
    pub fn has_stream(&self, name: &str) -> bool {
        self.streams_seen().is_some_and(|streams| streams.iter().any(|s| s.name == name))
    }

    /// Read the account's streams now, and wait for the answer, unless the bus
    /// has read them before. The runtime calls it once it is connected, before
    /// its units take a message: a unit whose batch waited for the first read,
    /// 5 s when the permission to list is missing, saw its messages come back
    /// meanwhile.
    pub fn read_streams(&self) {
        // a read another unit began is waited for, so that each unit's first
        // batch knows the streams
        let deadline = Instant::now() + 2 * SEND_WAIT;
        loop {
            let mut seen = self.streams_lock();
            if seen.read_at.is_some() {
                return;
            }
            if !seen.reading {
                seen.reading = true;
                drop(seen);
                let read = wait(self.list_streams());
                self.streams_read(read);
                return;
            }
            drop(seen);
            if Instant::now() >= deadline {
                return;
            }
            std::thread::sleep(Duration::from_millis(10));
        }
    }

    /// Read the account's streams now, whether or not what was read before is
    /// old: for a test that takes a stream away.
    #[cfg(feature = "test-support")]
    pub fn read_streams_again(&self) {
        self.streams_lock().read_at = None;
        self.read_streams();
    }

    /// The account's streams as last read. Past [`STREAMS_SEEN_FOR`], a call
    /// starts a read in the background and takes what was read before: no
    /// batch waits for one. Before the first read ends, None. A list the server
    /// does not give keeps what was read before.
    fn streams_seen(&self) -> Option<Arc<[Stream]>> {
        let mut seen = self.streams_lock();
        if seen.reading || seen.read_at.is_some_and(|at| at.elapsed() < STREAMS_SEEN_FOR) {
            return seen.streams.clone();
        }
        seen.reading = true;
        let streams = seen.streams.clone();
        drop(seen);
        let bus = self.clone();
        runtime().spawn(async move {
            let read = bus.list_streams().await;
            bus.streams_read(read);
        });
        streams
    }

    fn streams_lock(&self) -> std::sync::MutexGuard<'_, StreamsSeen> {
        self.0.streams.lock().unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// Keep what a read of the streams found, with the streams made here while
    /// it was under way. A stream the list names as missing stays as it was
    /// known; the runtime's own, never read, is taken for the root's.
    fn streams_read(&self, read: Result<Listed, String>) {
        let mut seen = self.streams_lock();
        seen.reading = false;
        seen.read_at = Some(Instant::now());
        let made = std::mem::take(&mut seen.made_while_reading);
        match read {
            Ok(Listed { mut streams, missing }) => {
                static LOOKED: AtomicBool = AtomicBool::new(false);
                if let Some(line) = fewer_copies(&LOOKED, crate::names::here(), &streams, self.replicas()) {
                    aside(line);
                }
                for stream in made {
                    if !streams.iter().any(|s| s.name == stream.name) {
                        streams.push(stream);
                    }
                }
                for name in missing {
                    if streams.iter().any(|s| s.name == name) {
                        continue;
                    }
                    let known = seen.streams.as_deref().and_then(|all| all.iter().find(|s| s.name == name));
                    let here = crate::names::here();
                    if let Some(stream) = known {
                        streams.push(stream.clone());
                    } else if name == here.stream {
                        let subjects = vec![format!("{}.>", here.root)];
                        streams.push(Stream { name, subjects, answers: true, replicas: self.replicas() });
                    } else if !seen.left_out.contains(&name) {
                        aside(format!(
                            "[vejas] the bus has a stream without a leader, {name}: its subjects are not known until it has one, \
                             and an emit on one of them does not wait to be stored"
                        ));
                        seen.left_out.push(name);
                    }
                }
                seen.streams = Some(streams.into());
                seen.warned = false;
            }
            Err(e) if !seen.warned => {
                seen.warned = true;
                let standing = match seen.streams {
                    Some(_) => "what was read before stands",
                    None => "an emit under the subject root is taken for stored",
                };
                aside(format!("[vejas] the streams could not be listed ({e}): {standing}"));
            }
            Err(_) => {}
        }
    }

    /// This runtime made a stream, or found it made: the next batch knows of
    /// it. One already known changes nothing.
    fn stream_made(&self, name: &str, subjects: &[String]) {
        let mut seen = self.streams_lock();
        let (name, subjects) = (name.to_string(), subjects.to_vec());
        let stream = Stream { name, subjects, answers: true, replicas: self.replicas() };
        if seen.reading && !seen.made_while_reading.iter().any(|s| s.name == stream.name) {
            seen.made_while_reading.push(stream.clone());
        }
        if let Some(streams) = &seen.streams {
            if !streams.iter().any(|s| s.name == stream.name) {
                let mut more = streams.to_vec();
                more.push(stream);
                seen.streams = Some(more.into());
            }
        }
    }

    /// The account's streams, every page of the server's list.
    async fn list_streams(&self) -> Result<Listed, String> {
        let mut streams = Vec::new();
        let mut missing = Vec::new();
        let mut offset = 0;
        loop {
            let ask = ask(&self.0.link, "$JS.API.STREAM.LIST".to_string(), json!({"offset": offset}).to_string().into());
            let reply = match timeout(SEND_WAIT, ask).await {
                Ok(reply) => reply.map_err(|e| e.to_string())?,
                Err(_) => return Err("timed out".into()),
            };
            let page: Value = serde_json::from_slice(&reply.payload).map_err(|e| format!("unreadable reply: {e}"))?;
            if let Some(error) = page.get("error") {
                return Err(error["description"].as_str().unwrap_or("error").to_string());
            }
            let listed = page["streams"].as_array().map(Vec::as_slice).unwrap_or_default();
            let silent = page["missing"].as_array().map(Vec::as_slice).unwrap_or_default();
            missing.extend(silent.iter().filter_map(Value::as_str).map(String::from));
            offset += listed.len() + silent.len();
            for stream in listed {
                let config = &stream["config"];
                streams.push(Stream {
                    name: config["name"].as_str().unwrap_or_default().to_string(),
                    subjects: subjects_of(config),
                    answers: config["no_ack"].as_bool() != Some(true),
                    replicas: config["num_replicas"].as_u64().unwrap_or(1),
                });
            }
            if (listed.is_empty() && silent.is_empty()) || offset as u64 >= page["total"].as_u64().unwrap_or(0) {
                return Ok(Listed { streams, missing });
            }
        }
    }

    /// Ack every message, in one go. An ack that does not make it only means a
    /// redelivery.
    pub fn ack_all<'a>(
        &self,
        messages: impl IntoIterator<Item = &'a Message>,
    ) -> Result<(), String> {
        self.ack_replies(messages.into_iter().inspect(|m| m.done()).filter_map(|m| m.reply.clone()).collect())
    }

    fn ack_replies(&self, replies: Vec<Subject>) -> Result<(), String> {
        let client = &self.0.link.client;
        wait(async {
            for reply in replies {
                sent(client.publish(reply, Bytes::new())).await?;
            }
            Ok(())
        })
    }

    /// The header of a request that says until when its caller waits, in
    /// milliseconds since 1970.
    pub const EXPIRES: &'static str = "Vejas-Expires";

    /// A core request: the answer, or an error when nobody answers within
    /// `within`. It says until when the caller waits ([`Bus::EXPIRES`]).
    pub fn request(
        &self,
        subject: &str,
        payload: impl Into<Bytes>,
        within: Duration,
    ) -> Result<Message, String> {
        self.request_bytes(subject, payload.into(), within)
    }

    fn request_bytes(&self, subject: &str, payload: Bytes, within: Duration) -> Result<Message, String> {
        let until = (SystemTime::now() + within).duration_since(UNIX_EPOCH).unwrap_or_default().as_millis();
        let mut headers = HeaderMap::new();
        headers.insert(Self::EXPIRES, until.to_string());
        let request = Request::new().headers(headers).payload(payload).timeout(Some(within));
        let answer = wait(
            self.0
                .link
                .client
                .send_request(subject.to_string(), request),
        )
        .map_err(|e| match e.kind() {
            // who took the request may be at work on it still
            RequestErrorKind::TimedOut => {
                format!("no answer within {} s: it may still be done; look before asking again", within.as_secs_f64())
            }
            _ => e.to_string(),
        })?;
        Ok(Message::new(answer, self.0.link.clone()))
    }

    /// A core request that several answer, as the servers of a cluster do: the
    /// answers that came until they are `enough`, or for as long as `within`.
    /// The list is empty when nobody answers.
    pub fn request_all(
        &self,
        subject: &str,
        payload: impl Into<Bytes>,
        within: Duration,
        enough: impl Fn(&[Message]) -> bool,
    ) -> Result<Vec<Message>, String> {
        self.request_all_bytes(subject, payload.into(), within, &enough)
    }

    fn request_all_bytes(
        &self,
        subject: &str,
        payload: Bytes,
        within: Duration,
        enough: &dyn Fn(&[Message]) -> bool,
    ) -> Result<Vec<Message>, String> {
        let client = &self.0.link.client;
        let inbox = client.new_inbox();
        let mut heard = wait(sent(client.subscribe(inbox.clone())))?;
        wait(sent(client.publish_with_reply(subject.to_string(), inbox, payload)))?;
        let until = Instant::now() + within;
        let mut answers = Vec::new();
        while !enough(&answers) {
            match wait_for(until.saturating_duration_since(Instant::now()), heard.next()) {
                // a status says that nobody took what was asked (a 503)
                Some(Some(answer)) if answer.status.is_none() => answers.push(Message::new(answer, self.0.link.clone())),
                _ => break,
            }
        }
        Ok(answers)
    }

    pub fn subscribe(&self, subject: &str) -> Result<Subscription, String> {
        let client = &self.0.link.client;
        let sub = wait(sent(client.subscribe(subject.to_string())))?;
        Ok(Subscription {
            sub,
            link: self.0.link.clone(),
        })
    }

    pub fn queue_subscribe(&self, subject: &str, group: &str) -> Result<Subscription, String> {
        let client = &self.0.link.client;
        let sub = wait(sent(
            client.queue_subscribe(subject.to_string(), group.to_string()),
        ))?;
        Ok(Subscription {
            sub,
            link: self.0.link.clone(),
        })
    }
}

/// The publishes of one batch, held back until [`Batch::confirm`]. A loop that
/// publishes before it acks keeps its emits here, one batch at a time.
///
/// Handing each emit to the connection as it is made costs a cross-thread wake
/// and a write per message, the most expensive thing on the hot path (~33 µs
/// each on the flow hop, measured: 20 000 evt/s fell to 12 500). Held until the
/// end of the batch they cost one of each per batch, and the batch is still
/// whatever has arrived, so a quiet flow's emit leaves as soon as it is made.
pub struct Batch {
    bus: Bus,
    held: Vec<(Subject, Option<HeaderMap>, Bytes)>,
    /// For the emits of units, the root's subjects (see [`Bus::batch_stored`]):
    /// a publish to a subject a stream stores waits for its answer.
    stored: Option<String>,
    /// Every publish waits for a stream's answer ([`Bus::batch_of_a_source`]).
    stored_only: bool,
    /// What it holds a source let in ([`Batch::as_a_source`]).
    of_a_source: bool,
    /// How long the stream has to answer a group of publishes.
    wait: Duration,
}

/// A publish of a batch that the stream refused to store: its place in the
/// batch (what [`Batch::held`] was when it was held) and why.
#[derive(Debug)]
pub struct Refused {
    pub index: usize,
    pub subject: String,
    pub error: String,
    /// No later try can change it: a message over the server's or the
    /// stream's size limit, headers over the stream's, a sealed stream. A full
    /// stream or account, or no leader, may clear.
    pub lasting: bool,
    /// It says how the bus is, and nothing of the message ([`of_the_bus`]): the
    /// stream holds its most messages or bytes and takes no new one, the server
    /// or the account has no storage or resources left, the stream has no leader
    /// or none of its servers answers. The same publish, sent again as it is,
    /// may be stored once that has changed.
    pub of_the_bus: bool,
    /// What was published, for a caller that keeps it elsewhere.
    pub payload: Bytes,
}

impl Batch {
    /// Hold a publish. An error means this one can never leave (a subject the
    /// protocol cannot carry, a payload over the server's limit), and only this
    /// one: the caller treats its source message as a failed run, and the rest of
    /// the batch goes on.
    /// Without a trace: what the runtime writes about a trace (its hop records,
    /// ADR-0034) is not part of one. Every message of a flow carries one.
    pub fn publish(&mut self, subject: &str, payload: impl Into<Bytes>) -> Result<(), String> {
        self.hold(subject, None, payload.into())
    }

    /// The same, carrying the trace it belongs to (ADR-0034).
    pub fn publish_traced(
        &mut self,
        subject: &str,
        payload: impl Into<Bytes>,
        trace: &impl TraceContext,
    ) -> Result<(), String> {
        let payload = payload.into();
        let limit = self.bus.0.link.client.max_payload();
        self.hold(subject, trace_headers_within(trace, payload.len(), limit), payload)
    }

    /// The same, with what the emit carries beside its payload (ADR-0042):
    /// its key, headers, time and id. An envelope that does not fit with the
    /// payload is refused, and only this publish.
    pub fn publish_with(
        &mut self,
        subject: &str,
        payload: impl Into<Bytes>,
        trace: &impl TraceContext,
        envelope: &Envelope,
    ) -> Result<(), String> {
        let payload = payload.into();
        let limit = self.bus.0.link.client.max_payload();
        let headers = envelope_headers(envelope, Some(trace), payload.len(), limit)?;
        self.hold(subject, headers, payload)
    }

    /// What it holds a source let in: none of it goes to the runtime's
    /// stream while sources wait ([`JetStream::keep_for_flows`]).
    pub fn as_a_source(mut self) -> Batch {
        self.of_a_source = true;
        self
    }

    /// Waits for each group of answers no longer than `wait`, for a source
    /// that holds something open meanwhile.
    pub fn wait_at_most(&mut self, wait: Duration) {
        self.wait = self.wait.min(wait);
    }

    /// How many publishes are held: the mark to give [`Batch::rollback`].
    pub fn held(&self) -> usize {
        self.held.len()
    }

    /// Let go of what was held after `mark`, unsent. A run whose emit is refused
    /// takes the emits it held before it back out, so that a run's emits leave
    /// all together or not at all (ADR-0032).
    pub fn rollback(&mut self, mark: usize) {
        self.held.truncate(mark);
    }

    fn hold(&mut self, subject: &str, headers: Option<HeaderMap>, payload: Bytes) -> Result<(), String> {
        if subject.is_empty() || subject.contains([' ', '\t', '\r', '\n']) || subject.len() > crate::subject::MAX_BYTES {
            return Err(format!("invalid subject {}", crate::subject::shown(subject)));
        }
        // The server's limit covers the headers too.
        let size = payload.len() + headers.as_ref().map(headers_len).unwrap_or(0);
        let limit = self.bus.0.link.client.max_payload();
        if size > limit {
            return Err(format!("{size} bytes is {OVER_LIMIT} {limit}"));
        }
        self.held.push((subject.to_string().into(), headers, payload));
        Ok(())
    }

    /// Send what is held and prove it arrived: the publish-before-ack barrier.
    /// Ok means the server has read every publish of the batch, so their source
    /// messages may be acked; a batch with nothing held has nothing to prove.
    /// The batch is empty afterwards, either way. Two things stand in here for
    /// what the sync client's `flush` was.
    ///
    /// `async_nats::Client::flush` only writes the socket; it proves nothing
    /// about the server. The barrier is a round-trip through it instead, see
    /// `Link::barrier`.
    ///
    /// And on a reconnect `async-nats` drops what it had not yet written: the
    /// old connection's buffer goes with it, in silence, and whatever comes next
    /// leaves on the new one. A round-trip alone would then confirm a batch that
    /// lost its first half. So a connection replaced while the batch was leaving
    /// fails the barrier, and the batch redelivers.
    pub fn confirm(&mut self) -> Result<(), String> {
        match self.confirm_each()?.into_iter().next() {
            None => Ok(()),
            Some(refused) => Err(format!("publish {}: {}", refused.subject, refused.error)),
        }
    }

    /// [`Batch::confirm_answered`], the publishes the stream refused alone.
    pub fn confirm_each(&mut self) -> Result<Vec<Refused>, String> {
        self.confirm_answered().map(|answered| answered.refused)
    }

    /// [`Batch::confirm`], saying which publishes the stream refused. A batch
    /// made by [`Bus::batch_stored`] asks for an answer to each publish whose
    /// subject a stream stores (as the bus last read the streams), the way a
    /// JetStream publish does, and awaits them `ANSWERS_AT_ONCE` at a time.
    ///
    /// The barrier proves the server read a publish, not that a stream stored
    /// it. A stream that is full and discards new messages, a disk that is
    /// full, or a cluster with no leader for the stream drops the publish, and
    /// the source message must not be acked for it.
    ///
    /// Ok lists the publishes the stream refused: there is no stream for the
    /// subject, or the stream answered an error. Each is the refusal of its
    /// own run, and the others of the batch stand. Err means the batch is not
    /// confirmed as a whole: the connection, or an answer that did not come
    /// within the barrier's wait.
    ///
    /// A publish that no one answered, on a subject a known stream takes, is
    /// refused too, and for the state of the bus ([`Refused::of_the_bus`]),
    /// unless the server, asked for that stream, says that it is not there or
    /// does not take the subject: a stream of a cluster has no leader for a
    /// moment when a server dies. For a source ([`Bus::batch_of_a_source`]) it
    /// is an answer that did not come.
    ///
    /// A publish to a subject no stream stores, or one answered by a service
    /// that listens on its subject instead of by the stream, counts as read,
    /// as with the barrier.
    ///
    /// Ok also lists the publishes the stream took for a duplicate of one it
    /// holds (ADR-0043): their id was stored within its window, and this copy
    /// was dropped. Each is stored, once.
    pub fn confirm_answered(&mut self) -> Result<Answered, String> {
        self.confirm_as(false)
    }

    /// The same, for publishes that a stream refused before for the state of
    /// the bus: each waits for a stream's answer, and that no stream stores its
    /// subject is a state of the bus too. The stream may be made again, and a
    /// publish that nothing stores would be lost with no word of it. No such
    /// publish waits as a source's does.
    pub fn confirm_sent_again(&mut self) -> Result<Answered, String> {
        self.confirm_as(true)
    }

    fn confirm_as(&mut self, again: bool) -> Result<Answered, String> {
        if self.held.is_empty() {
            return Ok(Answered::default());
        }
        let link = &self.bus.0.link;
        if !link.up() {
            self.held.clear();
            return Err("the connection is down".into());
        }
        // before the batch leaves: reading them may ask the server
        let streams = self.stored.as_deref().map(|root| (root, self.bus.streams_seen()));
        let stored_by_a_stream = |subject: &str| {
            streams.as_ref().is_some_and(|(root, streams)| taker(streams.as_deref(), root, subject).is_some())
        };
        let (epoch, group_wait) = (link.epoch(), self.wait);
        let js = &self.bus.0.js;
        let (every, of_a_source) = (self.stored_only || again, self.of_a_source && !again);
        let stored_only = self.stored_only;
        let bus = &self.bus;
        let held = &mut self.held;
        wait(async {
            let mut answered = Answered::default();
            let mut answers = Vec::new();
            // the subjects of this batch already looked up: a batch has few
            let mut known: Vec<(Subject, bool)> = Vec::new();
            let mut plain = false;
            // the publishes no one answered, by their place in the batch
            let mut no_one: Vec<(usize, Subject)> = Vec::new();
            for (index, (subject, headers, payload)) in held.drain(..).enumerate() {
                if let Some(error) = of_a_source.then(|| bus.kept_from_sources(&subject)).flatten() {
                    let subject = subject.to_string();
                    answered.refused.push(Refused { index, subject, error, lasting: false, of_the_bus: true, payload });
                    continue;
                }
                let stored = match known.iter().find(|(s, _)| *s == subject) {
                    Some((_, stored)) => *stored,
                    None => {
                        let stored = every || stored_by_a_stream(&subject);
                        if known.len() < 64 {
                            known.push((subject.clone(), stored));
                        }
                        stored
                    }
                };
                if stored {
                    // counts of the bytes they share, not copies
                    let name = subject.clone();
                    let kept = payload.clone();
                    let sending = match headers {
                        Some(headers) => timeout(SEND_WAIT, js.publish_with_headers(subject, headers, payload)).await,
                        None => timeout(SEND_WAIT, js.publish(subject, payload)).await,
                    };
                    let answer = match sending {
                        Ok(answer) => answer.map_err(|e| e.to_string())?,
                        Err(_) => return Err("timed out: the bus connection is not taking writes".into()),
                    };
                    answers.push((index, name, kept, answer));
                    if answers.len() >= ANSWERS_AT_ONCE {
                        heard(&mut answers, &mut answered, &mut no_one, group_wait, every).await?;
                    }
                } else {
                    plain = true;
                    match headers {
                        Some(headers) => sent(link.client.publish_with_headers(subject, headers, payload)).await?,
                        None => sent(link.client.publish(subject, payload)).await?,
                    }
                }
            }
            if plain {
                link.barrier_since(epoch).await?;
            }
            // the last answers and what is asked about them share one wait
            let by = tokio::time::Instant::now() + group_wait;
            heard(&mut answers, &mut answered, &mut no_one, group_wait, every).await?;
            if !no_one.is_empty() {
                let (root, streams) = match &streams {
                    Some((root, streams)) => (root.to_string(), streams.clone()),
                    // a source's batch read none before it left
                    None => (format!("{}.>", crate::names::here().root), bus.streams_seen()),
                };
                let unheard = unheard(link, &no_one, streams.as_deref(), &root, by).await;
                // a source tries its whole batch again
                if let (true, Some((_, why))) = (stored_only, unheard.first()) {
                    return Err(why.clone());
                }
                // by their place: another publish on the subject may have an
                // answer of its own
                for refused in &mut answered.refused {
                    if let Ok(at) = unheard.binary_search_by_key(&refused.index, |(index, _)| *index) {
                        (refused.error, refused.of_the_bus) = (unheard[at].1.clone(), true);
                    }
                }
            }
            if again {
                let none_stores = answered.refused.iter_mut().filter(|refused| refused.error == NO_STREAM);
                none_stores.for_each(|refused| refused.of_the_bus = true);
            }
            Ok(answered)
        })
    }
}

/// What the stream answered the publishes of a batch, beside storing them
/// ([`Batch::confirm_answered`]).
#[derive(Debug, Default)]
pub struct Answered {
    /// The publishes the stream refused to store.
    pub refused: Vec<Refused>,
    /// The places in the batch of the publishes the stream dropped for a
    /// duplicate (ADR-0043): it holds one with their id, stored within its
    /// duplicate window.
    pub duplicates: Vec<usize>,
}

/// The stream that takes `subject` and answers for it, as the bus last read the
/// streams. A subject of the root (`root` is its filter) that none takes is the
/// runtime's own stream's as long as the bus has not seen that one, or no stream
/// yet: nothing else would keep it.
fn taker<'a>(streams: Option<&'a [Stream]>, root: &str, subject: &str) -> Option<&'a str> {
    use crate::pull::subject_matches;
    let own = crate::names::here().stream.as_str();
    let streams = streams.unwrap_or_default();
    match streams.iter().find(|s| s.subjects.iter().any(|f| subject_matches(f, subject))) {
        Some(stream) => stream.answers.then_some(stream.name.as_str()),
        None if streams.iter().any(|s| s.name == own) => None,
        None => subject_matches(root, subject).then_some(own),
    }
}

/// Of the publishes no one answered, each by its place in the batch and its
/// subject, those whose stream is there, or may be, by their place, with why
/// none of its servers answers: each is refused for
/// the state of the bus ([`Refused::of_the_bus`]). The others are refused as
/// no stream stores them: the server has not the stream known to take them, or
/// that stream does not take them. Each stream is asked once, until `by` and for
/// a second at most.
async fn unheard(
    link: &Link,
    publishes: &[(usize, Subject)],
    streams: Option<&[Stream]>,
    root: &str,
    by: tokio::time::Instant,
) -> Vec<(usize, String)> {
    // each stream asked, with what it takes: None when there is no such stream,
    // an error when nothing says it
    let mut asked: Vec<(&str, Result<Option<Vec<String>>, ()>)> = Vec::new();
    let mut unheard = Vec::new();
    // a server that is there says so at once: the publish waits for no more
    let by = by.min(tokio::time::Instant::now() + Duration::from_secs(1));
    for (index, subject) in publishes {
        let Some(stream) = taker(streams, root, subject) else { continue };
        if !asked.iter().any(|(name, _)| *name == stream) {
            let ask = ask(link, format!("$JS.API.STREAM.INFO.{stream}"), Bytes::new());
            let takes = match tokio::time::timeout_at(by, ask).await {
                Ok(Ok(reply)) => match answer_of(&reply.payload) {
                    Ok(info) => Ok(Some(subjects_of(&info["config"]))),
                    Err((Some(STREAM_NOT_FOUND), _)) => Ok(None),
                    Err(_) => Err(()),
                },
                _ => Err(()),
            };
            asked.push((stream, takes));
        }
        let Some((_, takes)) = asked.iter().find(|(name, _)| *name == stream) else { continue };
        // one that does not say takes it, as far as the bus knows
        let takes_it = match takes {
            Ok(Some(all)) => all.iter().any(|f| crate::pull::subject_matches(f, subject)),
            Ok(None) => false,
            Err(()) => true,
        };
        if takes_it {
            unheard.push((*index, format!("{stream} takes {subject}, and none of its servers answers for it now")));
        }
    }
    unheard
}

/// The subjects of a stream's config, as the server writes it.
fn subjects_of(config: &Value) -> Vec<String> {
    let subjects = config["subjects"].as_array().map(Vec::as_slice).unwrap_or_default();
    subjects.iter().filter_map(Value::as_str).map(String::from).collect()
}

/// Await the answers of the publishes sent so far, for `within` at most, and
/// note which ones the stream refused, which it took for a duplicate, and
/// which ones no one answered.
/// Awaited, an answer gives its permit back.
async fn heard(
    answers: &mut Vec<(usize, Subject, Bytes, jetstream::context::PublishAckFuture)>,
    answered: &mut Answered,
    no_one: &mut Vec<(usize, Subject)>,
    within: Duration,
    stored_only: bool,
) -> Result<(), String> {
    let waiting = async {
        for (index, subject, payload, answer) in answers.drain(..) {
            match answer.await.and_then(taken) {
                Ok(ack) if ack.duplicate => answered.duplicates.push(index),
                Ok(_) => {}
                Err(error) => {
                    let unanswered = error.kind() == jetstream::context::PublishErrorKind::StreamNotFound;
                    if unanswered {
                        no_one.push((index, subject.clone()));
                    }
                    // None: counted as read, which a source does not take
                    // for stored
                    let refused = refusal(error)?.or_else(|| stored_only.then(|| Said::no_stream()));
                    if let Some(Said { error, lasting, of_the_bus }) = refused {
                        answered.refused.push(Refused { index, subject: subject.to_string(), error, lasting, of_the_bus, payload });
                    }
                }
            }
        }
        Ok(())
    };
    match tokio::time::timeout(within, waiting).await {
        Ok(done) => done,
        Err(_) => Err("timed out waiting for the stream to store the batch".into()),
    }
}

/// What an answer that refuses a publish says: why, and whether it lasts and
/// whether it says how the bus is ([`Refused`]).
struct Said {
    error: String,
    lasting: bool,
    of_the_bus: bool,
}

/// The refusal of a publish that no stream stores.
const NO_STREAM: &str = "no stream stores this subject";

impl Said {
    fn no_stream() -> Said {
        Said { error: NO_STREAM.into(), lasting: false, of_the_bus: false }
    }
}

/// What the answer that gives a publish a place in its stream says. A stored
/// message has a sequence of 1 at least: "duplicate" with 0 is from a server
/// that knows the id of a message that it has not stored yet. It is read as the
/// error 10158, which newer servers answer then.
fn taken(ack: jetstream::publish::PublishAck) -> Result<jetstream::publish::PublishAck, jetstream::context::PublishError> {
    use jetstream::context::{PublishError, PublishErrorKind};
    if !(ack.duplicate && ack.sequence == 0) {
        return Ok(ack);
    }
    let in_process = json!({"code": 409, "err_code": 10158, "description": "duplicate message id is in process"});
    Err(match serde_json::from_value::<jetstream::Error>(in_process) {
        Ok(said) => PublishError::with_source(PublishErrorKind::Other, said),
        Err(e) => PublishError::with_source(PublishErrorKind::Other, e),
    })
}

/// What the stream's error answer to one publish says: the reason it refused
/// it (see [`Refused`]), None when it counts as read after all, Err when the
/// answer did not come.
fn refusal(error: jetstream::context::PublishError) -> Result<Option<Said>, String> {
    use jetstream::context::PublishErrorKind;
    match error.kind() {
        // no one answered the publish: the stream went away since the bus read
        // the streams, or has no leader, and may be back ([`unheard`])
        PublishErrorKind::StreamNotFound => Ok(Some(Said::no_stream())),
        PublishErrorKind::TimedOut | PublishErrorKind::BrokenPipe => Err(error.to_string()),
        PublishErrorKind::MaxPayloadExceeded => Ok(Some(Said { error: error.to_string(), lasting: true, of_the_bus: false })),
        _ => {
            let stream = std::error::Error::source(&error).and_then(|source| source.downcast_ref::<jetstream::Error>());
            match stream {
                Some(said) => {
                    use jetstream::ErrorCode;
                    let lasting = [
                        ErrorCode::STREAM_MESSAGE_EXCEEDS_MAXIMUM,
                        ErrorCode::STREAM_HEADER_EXCEEDS_MAXIMUM,
                        ErrorCode::STREAM_SEALED,
                    ]
                    .contains(&said.error_code());
                    let error = said.to_string();
                    Ok(Some(Said { lasting, of_the_bus: of_the_bus(said.error_code(), &error), error }))
                }
                // a service on the subject answered first: read, as with the barrier
                None if error.kind() == PublishErrorKind::Other => Ok(None),
                None => Ok(Some(Said { error: error.to_string(), lasting: false, of_the_bus: false })),
            }
        }
    }
}

/// Whether the server refused a publish for how the bus is now, and not for
/// the message: its stream is full and discards new messages, the server or
/// the account has no storage or resources left, the stream or the cluster has
/// no leader, the stream is offline, or it is still storing a copy with this
/// id. The code says it, except that one code is that of every store
/// that did not take a message: its words say whether it is one subject that
/// has its messages, or a message too large for the store.
fn of_the_bus(code: jetstream::ErrorCode, words: &str) -> bool {
    use jetstream::ErrorCode;
    match code {
        ErrorCode::STREAM_STORE_FAILED => !words.contains("per subject") && !words.contains("too large"),
        ErrorCode::ACCOUNT_RESOURCES_EXCEEDED
        | ErrorCode::STORAGE_RESOURCES_EXCEEDED
        | ErrorCode::MEMORY_RESOURCES_EXCEEDED
        | ErrorCode::INSUFFICIENT_RESOURCES
        | ErrorCode::CLUSTER_INCOMPLETE
        | ErrorCode::CLUSTER_NOT_ACTIVE
        | ErrorCode::CLUSTER_NOT_ASSIGNED
        | ErrorCode::CLUSTER_NOT_AVAILABLE
        | ErrorCode::CLUSTER_NOT_LEADER
        // a copy with this id is being stored, and whether it will be is not known yet
        | ErrorCode::STREAM_DUPLICATE_MESSAGE_CONFLICT
        // a server too old for the stream's settings, until it is upgraded
        | ErrorCode::STREAM_OFFLINE
        | ErrorCode::STREAM_OFFLINE_REASON => true,
        _ => false,
    }
}

/// A plain subscription: the messages arrive whether or not anyone is waiting,
/// and go back with `respond`.
pub struct Subscription {
    sub: Subscriber,
    link: Arc<Link>,
}

impl Subscription {
    /// The next message, or an error if none arrives within `within`.
    pub fn next_timeout(&mut self, within: Duration) -> Result<Message, String> {
        let next = match self.sub.next().now_or_never() {
            Some(next) => next,
            None => wait_for(within, self.sub.next()).ok_or("timed out")?,
        };
        match next {
            Some(message) => Ok(Message::new(message, self.link.clone())),
            None => Err("subscription closed".into()),
        }
    }

    /// Of a subscription to the subjects a consumer's deliveries are acked on
    /// ([`JetStream::first_new_ack`]): the stream sequence of the delivery
    /// acked next, and when the stream stored it. It does not wait.
    pub fn acked(&mut self) -> Option<(u64, i64)> {
        let delivery = parse_ack_subject(&self.next_timeout(Duration::ZERO).ok()?.subject)?;
        Some((delivery.stream_seq, delivery.stored?))
    }

    /// Ask for nothing more. What was already on its way is still given by
    /// [`Subscription::next_timeout`], which then says the subscription is
    /// closed.
    pub fn drain(&mut self) -> Result<(), String> {
        wait(sent(self.sub.drain()))
    }
}

/// A message off the bus.
pub struct Message {
    pub subject: String,
    pub data: Bytes,
    reply: Option<Subject>,
    headers: Option<HeaderMap>,
    link: Arc<Link>,
    /// When the pull that brought it was asked, if one did.
    asked: Option<Moment>,
    /// Where it is kept if it is dropped unacked: set by a unit's puller.
    left: Option<Arc<Left>>,
    /// When the stream that gave it was made, asked as a unit's puller got it
    /// ([`Message::place`]).
    pub(crate) made: Option<i64>,
    acked: AtomicBool,
    why: OnceLock<String>,
}

/// A message of a unit that is dropped unacked is kept until it comes again
/// ([`crate::left`]). So a message's fields are not moved out of it.
impl Drop for Message {
    fn drop(&mut self) {
        if let Some(left) = self.left.take().filter(|_| !*self.acked.get_mut()) {
            left.keep(self);
        }
    }
}

/// The answer that says a message is still being worked on. JetStream spells
/// it `+WPI`, as async-nats sends it; `+WIP` is no answer it knows, and the
/// message is delivered again once its `ack_wait` runs out.
const IN_PROGRESS: &[u8] = b"+WPI";

/// Keeps a message in progress (`+WPI`) from any thread: see
/// [`Message::keeper`].
#[derive(Clone)]
pub struct Keeper {
    reply: Option<Subject>,
    link: Arc<Link>,
}

impl Keeper {
    /// Whether the message's connection is up now.
    pub fn connected(&self) -> bool {
        self.link.up()
    }

    /// Tell the server the message is still being worked on, as
    /// [`Message::in_progress`].
    pub fn in_progress(&self) -> Result<(), String> {
        let Some(reply) = &self.reply else {
            return Ok(());
        };
        wait(sent(self.link.client.publish(reply.clone(), Bytes::from_static(IN_PROGRESS))))
    }

    /// The same, and ask the server for its word that it took it, and what it
    /// was told of the same consumer's messages before. None: it was not told.
    pub fn in_progress_said(&self) -> Option<Word> {
        let reply = self.reply.as_ref()?;
        let (answer, word) = self.link.expect();
        let told = self.link.client.publish_with_reply(reply.clone(), answer, Bytes::from_static(IN_PROGRESS));
        wait(sent(told)).ok().map(|()| word)
    }

    /// Give the message back for redelivery now, as [`Message::nak`]. The
    /// keeper holds the message's connection, so it can answer after the
    /// loop that took the message has gone, a panic included. The server
    /// takes the answer only while the message waits for its ack: one acked
    /// since, or given back already, is left as it is.
    pub fn nak(&self) -> Result<(), String> {
        let Some(reply) = &self.reply else {
            return Ok(());
        };
        wait(sent(self.link.client.publish(reply.clone(), Bytes::from_static(b"-NAK"))))
    }
}

/// What the bus says about a delivery: JetStream's count and sequence, read
/// from its reply subject, and the dead letter it replays, from its header.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Delivery {
    /// How many times this message has been delivered, this time included.
    pub delivered: i64,
    /// The number the consumer gave this delivery: one more than the one
    /// before it, whatever message each is of, from 1. A number that is
    /// missing is a delivery that was sent and never came.
    pub number: u64,
    pub stream_seq: u64,
    /// A dead letter's replay names the message that died (its stream
    /// sequence, [`REPLAY_OF`]): a new message, the same event.
    pub replay_of: Option<u64>,
    /// When the stream stored the message, in nanoseconds since 1970, as its
    /// reply subject says. A stream deleted and made again under the same
    /// name gives its sequences to other messages, stored at other times:
    /// the sequence and this time tell one message from another.
    pub stored: Option<i64>,
    /// A dead letter's replay says when the message that died was stored
    /// ([`REPLAY_STORED`]), in milliseconds since 1970.
    pub replay_stored: Option<i64>,
    /// How many messages the consumer held for its readers behind this one,
    /// as it was sent. 0 when the reply subject does not say.
    pub more: u64,
}

impl Delivery {
    /// The message this delivery is of: the one it replays, when it is a
    /// replay. A letter that dies again keeps the first message's name.
    pub fn message(&self) -> u64 {
        self.replay_of.unwrap_or(self.stream_seq)
    }

    /// When the event arrived, in milliseconds since 1970: when the stream
    /// stored it, or, for a dead letter's replay, when it stored the message
    /// that died. The same at each delivery and each replay.
    pub fn received(&self) -> Option<i64> {
        self.replay_stored.or_else(|| self.stored.map(|nanos| nanos.div_euclid(1_000_000)))
    }
}

/// The header a dead letter's replay carries: the stream sequence of the
/// message that died (ADR-0015). The events ring reads the letter and its
/// replay as one message by it.
pub const REPLAY_OF: &str = "Vejas-Replay-Of";

/// The header a dead letter's replay carries: the unit whose letter it is
/// (ADR-0015 Amendment C). The replay goes back on the subject the letter came
/// from, where every consumer of that subject reads it; the others ack it
/// unread ([`Message::replay_elsewhere`]).
pub const REPLAY_FOR: &str = "Vejas-Replay-For";

/// The header a dead letter's replay carries: when the stream stored the
/// message that died, in milliseconds since 1970 (ADR-0053). The replay is a
/// new message, stored later; the event arrived when the first one did.
pub const REPLAY_STORED: &str = "Vejas-Replay-Stored";

/// The [`REPLAY_STORED`] of a message's headers.
pub(crate) fn replay_stored(headers: Option<&HeaderMap>) -> Option<i64> {
    headers.and_then(|headers| header(headers, REPLAY_STORED)).and_then(|v| v.trim().parse().ok())
}

impl Message {
    fn new(message: async_nats::Message, link: Arc<Link>) -> Message {
        Message {
            subject: message.subject.to_string(),
            data: message.payload,
            reply: message.reply,
            headers: message.headers,
            link,
            asked: None,
            left: None,
            made: None,
            acked: AtomicBool::new(false),
            why: OnceLock::new(),
        }
    }

    /// Why it is left to the bus, said where the failure is logged: what its
    /// letter says if the stream lets go of it first.
    pub fn because(&self, why: &str) {
        if self.left.is_some() {
            let _ = self.why.set(why.to_string());
        }
    }

    pub(crate) fn why(&self) -> Option<&str> {
        self.why.get().map(String::as_str)
    }

    pub(crate) fn headers(&self) -> Option<&HeaderMap> {
        self.headers.as_ref()
    }

    /// It is done with: it is not kept as it is dropped, nor is a copy of it.
    /// For a copy of a message in hand, and for the delivery in hand that a
    /// later one takes the place of.
    pub fn done(&self) {
        if let Some(left) = &self.left {
            self.acked.store(true, Ordering::Relaxed);
            left.acked(self);
        }
    }

    /// Since when, at the earliest, the bus counts this delivery's ack wait:
    /// it gave the message once it was asked for, and the message may have
    /// waited on its way since. Now, for one that no pull brought.
    pub fn since(&self) -> Moment {
        self.asked.unwrap_or_else(Moment::now)
    }

    /// A header of this message, whatever the case of its name: a producer
    /// outside Vejas may write `TraceParent` (ADR-0034).
    pub fn header(&self, name: &str) -> Option<&str> {
        header(self.headers.as_ref()?, name)
    }

    /// What the message carries beside its payload: its key, time, id and own
    /// headers (ADR-0042, point 3).
    pub fn envelope(&self) -> Envelope {
        envelope_of(self.headers.as_ref())
    }

    /// The envelope's headers one value at a time, as the message carries
    /// them: a name set twice is two entries, in the order they came, where
    /// the envelope joins them for a flow (ADR-0042). The names are the
    /// envelope's, in its order, so a header a sink leaves out stays out. A
    /// sink that writes headers one by one reads them so (kafka-out,
    /// ADR-0044 point 5).
    pub fn header_values(&self, envelope: &Envelope) -> Vec<(String, String)> {
        let Some(headers) = self.headers.as_ref() else {
            return envelope.headers.clone();
        };
        let mut out = Vec::with_capacity(envelope.headers.len());
        for (name, joined) in &envelope.headers {
            let mut values: Vec<&str> = Vec::new();
            for (n, vs) in headers.iter() {
                let n: &str = n.as_ref();
                if n == name {
                    values.extend(vs.iter().map(|v| v.as_str()));
                }
            }
            // the values the envelope joined, or the joined value when the
            // envelope kept other than all of them
            if values.len() > 1 && values.join(", ") == *joined {
                out.extend(values.into_iter().map(|v| (name.clone(), v.to_string())));
            } else {
                out.push((name.clone(), joined.clone()));
            }
        }
        out
    }

    /// The unit this message is the replay of a dead letter for, if it is one
    /// ([`REPLAY_FOR`]).
    pub fn replay_for(&self) -> Option<&str> {
        self.header(REPLAY_FOR)
    }

    /// A dead letter's replay for another unit than `unit`: the consumer acks
    /// it and goes on, so that a replay runs again only where the letter died,
    /// or in the unit that had that name before.
    pub fn replay_elsewhere(&self, unit: &str) -> bool {
        let stored = || self.reply.as_deref().and_then(parse_ack_subject).and_then(|delivery| delivery.stored);
        self.replay_for().is_some_and(|of| crate::durable::now_called(of, stored()).as_deref().unwrap_or(of) != unit)
    }

    /// The consumer that gave the message out, as its ack names it.
    pub fn consumer(&self) -> Option<&str> {
        let tokens: Vec<&str> = self.reply.as_deref()?.strip_prefix("$JS.ACK.")?.split('.').collect();
        let at = match tokens.len() {
            7 => 1,
            n if n >= 9 => 3,
            _ => return None,
        };
        Some(tokens[at])
    }

    /// The stream that delivered this message, when the server made that
    /// stream (nanoseconds since 1970, 0 when it does not say), and the
    /// message's sequence there. None for a message that no consumer
    /// delivered, or while the server does not answer for the stream.
    pub(crate) fn place(&self) -> Option<(&str, i64, u64)> {
        let (stream, delivery) = self.stream()?;
        Some((stream, self.link.stream_made(stream, MADE_STANDS)?, delivery.stream_seq))
    }

    /// The stream that delivered it, and the delivery.
    fn stream(&self) -> Option<(&str, Delivery)> {
        let (reply, delivery) = (self.reply.as_deref()?, self.delivery()?);
        // the tokens of `parse_ack_subject`: the stream is two before the counts
        let tokens: Vec<&str> = reply.strip_prefix("$JS.ACK.")?.split('.').collect();
        Some((tokens.get(if tokens.len() == 7 { 0 } else { 2 })?, delivery))
    }

    /// What tells this message from every other, the same at each delivery of
    /// it and for the replay of its dead letter. For one that has the id `id`
    /// ([`Envelope::id`]), that id and when its stream was made: an emit's id
    /// names the message that it came from by its sequence, and a stream that
    /// is made again gives its sequences to other messages. For one without,
    /// its stream, its sequence there and when it arrived, which are those of
    /// the message that died when it is a replay. None for a message that no
    /// consumer delivered, and for one with an id while the server does not
    /// answer for its stream.
    pub(crate) fn name(&self, id: Option<&str>) -> Option<String> {
        let (stream, delivery) = self.stream()?;
        match id {
            Some(id) => {
                let made = self.link.stream_made(stream, Duration::from_secs(1))?;
                Some(format!("{id}@{}", made.div_euclid(1_000_000)))
            }
            None => Some(format!("{stream}:{}:{}", delivery.message(), delivery.received()?)),
        }
    }

    /// The JetStream delivery behind this message, if it is one.
    pub fn delivery(&self) -> Option<Delivery> {
        let mut delivery = parse_ack_subject(self.reply.as_deref()?)?;
        delivery.replay_of = self.header(REPLAY_OF).and_then(|v| v.trim().parse().ok());
        delivery.replay_stored = replay_stored(self.headers.as_ref());
        Some(delivery)
    }

    /// When the event of this message arrived ([`Delivery::received`]). None
    /// for a message that no consumer delivered.
    pub fn received(&self) -> Option<i64> {
        self.delivery()?.received()
    }

    pub fn ack(&self) -> Result<(), String> {
        self.done();
        self.answer(Bytes::new())
    }

    pub fn nak(&self) -> Result<(), String> {
        self.answer(Bytes::from_static(b"-NAK"))
    }

    /// Tell the server the message is still being worked on, so that its
    /// `ack_wait` starts again and it is not delivered elsewhere meanwhile: a
    /// flow that holds its message while a system is down (ADR-0040).
    pub fn in_progress(&self) -> Result<(), String> {
        self.answer(Bytes::from_static(IN_PROGRESS))
    }

    /// What keeps this message in progress from another thread, for as long
    /// as it is in hand: during the calls of its runs too (ADR-0040).
    pub fn keeper(&self) -> Keeper {
        Keeper {
            reply: self.reply.clone(),
            link: self.link.clone(),
        }
    }

    /// Ask for this message again after `delay`, not at once: a call that got
    /// no answer gives its system that long (ADR-0032).
    pub fn nak_after(&self, delay: Duration) -> Result<(), String> {
        self.answer(Bytes::from(format!("-NAK {{\"delay\":{}}}", delay.as_nanos())))
    }

    /// Answer a request. A message that expects no answer is left alone.
    pub fn respond(&self, payload: impl AsRef<[u8]>) -> Result<(), String> {
        self.answer(Bytes::copy_from_slice(payload.as_ref()))
    }

    fn answer(&self, payload: Bytes) -> Result<(), String> {
        let Some(reply) = &self.reply else {
            return Ok(());
        };
        wait(sent(self.link.client.publish(reply.clone(), payload)))
    }
}

/// What a traced publish takes from a trace context: its two W3C headers
/// (ADR-0034). The runtime's `trace::Context` implements it, and reads a
/// consumed message back with [`Message::header`].
pub trait TraceContext {
    fn traceparent(&self) -> String;
    fn tracestate(&self) -> Option<&str>;
}

/// The headers that carry a trace on the bus (ADR-0034).
fn trace_headers(trace: &dyn TraceContext) -> HeaderMap {
    // Constant names: no allocation for the name on every publish.
    const TRACEPARENT: HeaderName = HeaderName::from_static("traceparent");
    const TRACESTATE: HeaderName = HeaderName::from_static("tracestate");
    let mut headers = HeaderMap::new();
    headers.insert(TRACEPARENT, trace.traceparent());
    if let Some(state) = trace.tracestate() {
        headers.insert(TRACESTATE, state);
    }
    headers
}

/// The trace headers of a payload, or none when they would push the message
/// past the server's limit. A trace is never the reason a publish fails: that
/// message goes untraced, and the next hop starts a trace (ADR-0034).
fn trace_headers_within(trace: &dyn TraceContext, payload_len: usize, limit: usize) -> Option<HeaderMap> {
    let headers = trace_headers(trace);
    (payload_len + headers_len(&headers) <= limit).then_some(headers)
}

/// The headers of a message that carries an envelope (ADR-0042, ADR-0043):
/// its key, time, id and headers, then the trace when it still fits. The
/// trace gives way first, as it does alone; an envelope that does not fit
/// with the payload is refused, as a payload too large is. An empty envelope
/// is the trace alone.
fn envelope_headers(
    envelope: &Envelope,
    trace: Option<&dyn TraceContext>,
    payload_len: usize,
    limit: usize,
) -> Result<Option<HeaderMap>, String> {
    if envelope.is_empty() {
        return Ok(trace.and_then(|t| trace_headers_within(t, payload_len, limit)));
    }
    const KEY: HeaderName = HeaderName::from_static(envelope::KEY);
    const TIME: HeaderName = HeaderName::from_static(envelope::TIME);
    const MSG_ID: HeaderName = HeaderName::from_static(envelope::MSG_ID);
    const IMPLICIT: HeaderName = HeaderName::from_static(envelope::IMPLICIT);
    const TIME_SOURCE: HeaderName = HeaderName::from_static(envelope::TIME_SOURCE);
    let time = envelope.time.map(|t| t.to_string());
    let size = payload_len + 12 + envelope_len(envelope);
    if size > limit {
        return Err(format!("{size} bytes with its key and headers is {OVER_LIMIT} {limit}"));
    }
    // the trace first, when it still fits: one map, nothing copied
    let mut headers = trace
        .map(trace_headers)
        .filter(|traced| size + headers_len(traced) - 12 <= limit)
        .unwrap_or_default();
    // appended: a name set twice, as a Kafka record may carry it, goes on
    // the bus twice, in order, and a reader joins its values
    // ([`Envelope::own_headers`])
    for (name, value) in &envelope.headers {
        let name: HeaderName = name
            .parse()
            .map_err(|_| format!("{} is not a header name", crate::envelope::quoted(name, crate::envelope::SHOWN_MAX)))?;
        headers.append(name, value.as_str());
    }
    if let Some(key) = &envelope.key {
        headers.insert(KEY, key.as_str());
    }
    if let Some(time) = time {
        headers.insert(TIME, time);
        if envelope.time_from_field {
            headers.insert(TIME_SOURCE, envelope::TIME_FROM_FIELD);
        }
    }
    if let Some(id) = &envelope.id {
        headers.insert(MSG_ID, id.as_str());
    }
    if envelope.implicit && !envelope.headers.is_empty() {
        headers.insert(IMPLICIT, IMPLICIT_HEADERS);
    }
    Ok(Some(headers))
}

/// The value of [`envelope::IMPLICIT`] on a message whose headers are its
/// source's own.
const IMPLICIT_HEADERS: &str = "headers";

/// What an envelope adds on the wire, as `headers_len` counts it, beside the
/// 12 bytes that frame any headers.
fn envelope_len(envelope: &Envelope) -> usize {
    let line = |name: &str, value_len: usize| name.len() + value_len + 4;
    let digits = |t: i64| t.unsigned_abs().checked_ilog10().map_or(1, |d| d as usize + 1) + usize::from(t < 0);
    envelope.headers.iter().map(|(n, v)| line(n, v.len())).sum::<usize>()
        + envelope.key.as_deref().map_or(0, |k| line(envelope::KEY, k.len()))
        + envelope.time.map_or(0, |t| line(envelope::TIME, digits(t)))
        + if envelope.time.is_some() && envelope.time_from_field {
            line(envelope::TIME_SOURCE, envelope::TIME_FROM_FIELD.len())
        } else {
            0
        }
        + envelope.id.as_deref().map_or(0, |i| line(envelope::MSG_ID, i.len()))
        + if envelope.implicit && !envelope.headers.is_empty() {
            line(envelope::IMPLICIT, IMPLICIT_HEADERS.len())
        } else {
            0
        }
}

/// The envelope a message carries (ADR-0042, point 3): its key, its time, its
/// id, and its own headers, those of the bus and the runtime left out. A
/// message from outside Vejas is read within an emit's bounds
/// ([`Envelope::own_headers_bounded`]): what is past them is left out, and
/// the log says so once.
pub(crate) fn envelope_of(headers: Option<&HeaderMap>) -> Envelope {
    let Some(headers) = headers else {
        return Envelope::default();
    };
    let key = header(headers, envelope::KEY).filter(|k| k.len() <= envelope::MAX_BYTES).map(str::to_string);
    let (own, left_out) = Envelope::own_headers_bounded(
        headers.iter().flat_map(|(name, values)| {
            let name: &str = name.as_ref();
            values.iter().map(move |v| (name.to_string(), v.as_str().to_string()))
        }),
        key.as_deref().map_or(0, str::len),
    );
    if left_out > 0 {
        static SAID: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);
        if !SAID.swap(true, std::sync::atomic::Ordering::Relaxed) {
            eprintln!(
                "[vejas] a message came with headers past what an envelope holds ({} headers, names of {} bytes, {} bytes in all, line breaks refused): {left_out} left out, here and on such messages from now on",
                envelope::MAX_HEADERS,
                envelope::MAX_NAME,
                envelope::MAX_BYTES
            );
        }
    }
    let (time, time_from_field) =
        envelope::time_of(header(headers, envelope::TIME), header(headers, envelope::TIME_SOURCE));
    let repeats = repeats_of(headers, &own);
    Envelope {
        repeats,
        key,
        time_from_field,
        time,
        // a dead letter's replay names the message's own id apart
        id: match header(headers, envelope::ORIGINAL_ID) {
            Some(id) => Some(id).filter(|id| !id.is_empty()),
            None => header(headers, envelope::MSG_ID),
        }
        .map(str::to_string),
        implicit: !own.is_empty() && header(headers, envelope::IMPLICIT).is_some_and(|v| v.eq_ignore_ascii_case(IMPLICIT_HEADERS)),
        headers: own,
    }
}

/// Each value of the names among `own` that the message holds more than once,
/// when `own` joins all of them.
fn repeats_of(headers: &HeaderMap, own: &[(String, String)]) -> Vec<(String, String)> {
    let mut repeats = Vec::new();
    if headers.iter().all(|(_, values)| values.len() < 2) {
        return repeats;
    }
    for (name, joined) in own {
        let values: Vec<&str> = headers
            .iter()
            .filter(|(n, _)| AsRef::<str>::as_ref(*n) == name)
            .flat_map(|(_, values)| values.iter().map(|v| v.as_str()))
            .collect();
        if values.len() > 1 && values.join(", ") == *joined {
            repeats.extend(values.iter().map(|v| (name.clone(), v.to_string())));
        }
    }
    repeats
}

/// What headers add to a message on the wire: the `NATS/1.0` line, each
/// `name: value` line, and the blank line that ends them.
fn headers_len(headers: &HeaderMap) -> usize {
    let lines: usize = headers
        .iter()
        .map(|(name, values)| {
            let name: &str = name.as_ref();
            values.iter().map(|v| name.len() + v.as_str().len() + 4).sum::<usize>()
        })
        .sum();
    10 + lines + 2
}

/// A header's first value. NATS keeps the case a header was written with, so a
/// name is matched without regard to case; the exact spelling is tried first.
pub(crate) fn header<'a>(headers: &'a HeaderMap, name: &str) -> Option<&'a str> {
    if let Some(value) = headers.get(name) {
        return Some(value.as_str());
    }
    headers
        .iter()
        .find(|(k, _)| AsRef::<str>::as_ref(*k).eq_ignore_ascii_case(name))
        .and_then(|(_, values)| values.first())
        .map(|v| v.as_str())
}

/// `$JS.ACK.<stream>.<consumer>.<delivered>.<stream seq>.<consumer seq>.<ts>.<pending>`,
/// or the same with `<domain>.<account>` in front and a token behind.
fn parse_ack_subject(reply: &str) -> Option<Delivery> {
    let tokens: Vec<&str> = reply.strip_prefix("$JS.ACK.")?.split('.').collect();
    let at = match tokens.len() {
        7 => 2,
        n if n >= 9 => 4,
        _ => return None,
    };
    Some(Delivery {
        delivered: tokens[at].parse().ok()?,
        stream_seq: tokens[at + 1].parse().ok()?,
        number: tokens[at + 2].parse().ok()?,
        replay_of: None,
        stored: tokens[at + 3].parse().ok(),
        replay_stored: None,
        more: tokens[at + 4].parse().unwrap_or(0),
    })
}

// ───────────────────────── pull rounds ─────────────────────────

/// How many deliveries never came before the one numbered `number`, of the
/// stream's message `sequence`, for a reader that runs alone: `last` is the
/// number it received last (0: none yet) and `high` the highest sequence it
/// received. None when nothing can be named: no number is missing, or no
/// message lies between.
fn never_came(last: u64, high: u64, number: u64, sequence: u64) -> Option<usize> {
    if last == 0 || sequence <= high.saturating_add(1) {
        return None;
    }
    let count = usize::try_from(number.checked_sub(last.saturating_add(1))?).ok()?;
    (count > 0).then_some(count)
}

/// The reply subject of the delivery numbered `number` of the stream's message
/// `sequence`, by that of another delivery of the same consumer: the server
/// reads the numbers from it.
fn reply_made(like: &str, sequence: u64, number: u64) -> Option<String> {
    parse_ack_subject(like)?;
    let mut tokens: Vec<String> = like.split('.').map(str::to_string).collect();
    // `$JS.ACK.` and the stream and consumer, behind a domain and an account
    // in the longer form
    let tries = if tokens.len() == 9 { 4 } else { 6 };
    tokens[tries] = "1".into();
    tokens[tries + 1] = sequence.to_string();
    tokens[tries + 2] = number.to_string();
    Some(tokens.join("."))
}

/// For how long nothing is given back once a reader starts on a consumer that
/// has messages under way or a request waiting: the time of a deploy that
/// overlaps, or of what a former process left in hand.
const UNDER_WAY_AT_START: Duration = Duration::from_secs(5 * 60);

/// For how long nothing is given back once another reader showed.
const ANOTHER_READER: Duration = Duration::from_secs(60 * 60);

/// Since when, and for how long, a consumer may have another reader.
#[derive(Clone, Copy, PartialEq)]
struct Beside {
    seen: Moment,
    counts: Duration,
}

impl Beside {
    fn new(counts: Duration) -> Beside {
        Beside { seen: Moment::now(), counts }
    }

    fn may_be(&self) -> bool {
        self.seen.elapsed() < self.counts
    }
}

/// Where a reader that runs alone is in the deliveries of its consumer.
#[derive(Clone, Copy)]
struct Followed {
    /// The number of the delivery received last, 0 before the first.
    number: u64,
    /// The highest stream sequence received.
    sequence: u64,
    /// How many connections had been made when a number was last missing.
    connections: u64,
    /// The connection the last delivery came on, when that is known.
    on: Option<u64>,
    beside: Beside,
}

impl Followed {
    /// Take the delivery numbered `number`, of the stream's message
    /// `sequence`, read while `connections` had been made and come on the
    /// connection `on`, when that is known: what never came before it, for a
    /// reader that has its consumer to itself. A number that is missing
    /// between two deliveries of one connection is another reader's.
    fn take(&mut self, number: u64, sequence: u64, connections: u64, on: Option<u64>) -> Option<Missed> {
        let at = *self;
        let gap = at.number != 0 && number != at.number + 1;
        if gap && number > at.number && on.is_some() && on == at.on {
            self.beside = Beside::new(ANOTHER_READER);
        }
        self.number = number;
        self.sequence = at.sequence.max(sequence);
        self.on = on;
        if gap {
            self.connections = connections;
        }
        if !gap || connections == at.connections {
            return None;
        }
        let count = never_came(at.number, at.sequence, number, sequence)?;
        let left = count > PULL_BATCH || self.beside.may_be();
        Some(Missed { count, number: at.number, after: at.sequence, before: sequence, left })
    }
}

/// Deliveries that never came: how many, after which number and between which
/// stream sequences.
struct Missed {
    count: usize,
    number: u64,
    after: u64,
    before: u64,
    /// Not given back: another reader may have them, or they are more than a
    /// pull brings.
    left: bool,
}

/// Messages asked for in one pull request.
pub const PULL_BATCH: usize = 64;

/// Bytes that a pull request for several messages brings at most: what the
/// server has on the way to a connection is bounded too (`max_pending`, 64 MiB
/// unless it is set), and past it the server closes the connection, which
/// every unit shares. So it also bounds what a unit holds of large messages.
/// A message larger than this, which a server takes only with a `max_payload`
/// raised above its default, is asked for by itself.
pub(crate) const PULL_BYTES: usize = 2 << 20;

/// The idle poll window (`expires`). One outstanding pull covers this whole span,
/// so a message arriving any time inside it is delivered at once: there is NO gap
/// between rounds where a message would sit unpolled. It is therefore two things
/// at once: the idle pull cadence (one pull per window when quiet) AND the
/// worst-case stop-response latency (the loop re-checks its `alive` flag each
/// time a pull returns). 500 ms keeps idle chatter to ~2 pulls/s per consumer
/// while leaving stop far inside the transport suite's 3 s bound (T5).
pub(crate) const PULL_EXPIRES_MS: u64 = 500;

/// A continuous long-poll. `no_wait` returns the instant messages are available
/// (a single message is delivered at once, no batch-fill latency, and a high-rate
/// drain still fills 64-batches in one round). When the subject is idle the pull
/// is HELD server-side for `expires` and comes back empty, so a loop paces itself
/// on the server with no client sleep and no coverage gap. Nothing parks in
/// `max_waiting`: every request resolves within `expires`, so a stopped loop is
/// never wedged on one. (An unbounded fetch parks forever on an idle subject: a
/// stopped flow's thread stayed in `recv()`, reported "running", and processed
/// one more message before dying, the zombie-consumer trap caught while
/// rehearsing the demo.)
const PULL_REQUEST: &[u8] = b"{\"batch\":64,\"expires\":500000000,\"no_wait\":true,\"max_bytes\":2097152}";

/// The pull request for `batch` messages, the window and the wait of
/// [`PULL_REQUEST`].
fn pull_request(batch: usize) -> String {
    pull_request_within(batch, Duration::from_millis(PULL_EXPIRES_MS))
}

/// The pull request for `batch` messages that the server holds `expires` at
/// most while it has none. One for a single message takes it whatever its size.
fn pull_request_within(batch: usize, expires: Duration) -> String {
    let most = if batch > 1 { format!(",\"max_bytes\":{PULL_BYTES}") } else { String::new() };
    format!("{{\"batch\":{batch},\"expires\":{},\"no_wait\":true{most}}}", expires.as_nanos())
}

/// The pull request for the message that was larger than the ones before it
/// could bring. It has no `no_wait`: the server refuses such a request while
/// others wait, and here it takes its place behind them.
fn pull_request_alone() -> String {
    format!("{{\"batch\":1,\"expires\":{}}}", Duration::from_millis(PULL_EXPIRES_MS).as_nanos())
}

/// Client-side backstop, comfortably past the server's `expires`, so that the
/// server's own status ends a round and not this timeout.
const PULL_WAIT: Duration = Duration::from_millis(PULL_EXPIRES_MS + 250);

/// A request that nothing was heard of is taken for lost after this long, when
/// the server does not say that it has read it (`Puller::unanswered`).
const PULL_LOST: Duration = Duration::from_secs(30);

/// The server's codes for a consumer, a stream and a message it does not
/// have.
const CONSUMER_NOT_FOUND: u64 = 10014;
const STREAM_NOT_FOUND: u64 = 10059;
const MESSAGE_NOT_FOUND: u64 = 10037;

/// A pull consumer, bound to one inbox of its own on the shared connection. The
/// messages of every outstanding request land in that inbox, in order, so a
/// caller can keep the next request in flight while it works through a round.
pub struct Puller {
    next: Subject,
    /// Each request is answered on a subject of its own below this one, its
    /// number: the server's word on its end says which one it ends.
    inbox: String,
    sub: RefCell<Subscriber>,
    /// The stream and the consumer this pulls from.
    stream: String,
    consumer: String,
    /// Set when a round learned that the consumer is gone: every round after
    /// it fails, and the supervisor's attempt starts over from the top.
    fault: RefCell<Option<String>>,
    /// What [`Puller::refusal_news`] said last.
    refusal: RefCell<Option<String>>,
    /// The server has answered a pull, with a message or with none.
    answered: Cell<bool>,
    /// The last round was ended by a message that did not fit in what its
    /// request may bring.
    cut: Cell<bool>,
    /// The last request, and the number of the last one known to be over.
    asked: Cell<Asked>,
    ended: Cell<u64>,
    /// The requests that may still bring something, the oldest first.
    open: RefCell<VecDeque<Open>>,
    link: Arc<Link>,
    /// The stream and name of an ephemeral consumer, deleted with this handle.
    owned: Option<(String, String)>,
    js: JetStream,
    /// Of a consumer made by [`JetStream::pull_ephemeral`]: how many messages
    /// of its filters the stream held from its start as it was made, and the
    /// sequence it starts at.
    pending: u64,
    starts_at: u64,
    /// Of a unit's puller: where its messages are kept when dropped unacked.
    left: Option<Arc<Left>>,
    /// The subjects its consumer reads, none for all of its stream.
    filters: Vec<String>,
    /// Of a reader that runs alone ([`Puller::alone`]).
    followed: Option<Cell<Followed>>,
    /// The connection on which the inbox was last found empty: what is read
    /// while that one stands came on it.
    emptied: Cell<u64>,
    /// The consumer had messages under way or a request waiting as this
    /// puller was bound to it.
    under_way: bool,
}

/// A request that may still bring something: the server serves the requests of
/// a consumer in their order, and says a request over unless it has brought all
/// it asked for.
struct Open {
    number: u64,
    /// The messages it may still bring.
    left: usize,
    /// The connection it went out on.
    epoch: u64,
}

/// How many requests are remembered as open at most: one that no server
/// answered stays until newer ones push it out.
const OPEN_KEPT: usize = 8;

/// A pull request, as its puller knows it.
#[derive(Clone, Copy)]
struct Asked {
    number: u64,
    /// When it was, or one before it that may still bring some.
    at: Moment,
    /// How many messages it may still bring.
    left: usize,
    /// It is [`pull_request_alone`].
    alone: bool,
    /// The connection it went out on: another one has none of it.
    epoch: u64,
    /// When it is over, whatever was heard of it.
    over: Instant,
}

impl Asked {
    /// True while the server may still answer it: `ended` is the last request
    /// known to be over, and `on` the connection, if there is one.
    fn open(&self, ended: u64, on: Option<u64>, now: Instant) -> bool {
        self.left > 0 && self.number > ended && on == Some(self.epoch) && now < self.over
    }
}

impl Puller {
    /// The puller of a unit: what it was given and did not ack is kept in
    /// `left` until it comes again ([`crate::left`]).
    pub fn kept_for(mut self, left: &Arc<Left>) -> Puller {
        left.asks(&self.js);
        crate::left::puller_made();
        self.left = Some(left.clone());
        self
    }

    /// The puller of the one reader of its consumer, which receives its
    /// deliveries one after the other: what the bus sent into a connection that
    /// closed comes back at once, first. Not in a cluster, where a missing
    /// number is another instance's, nor while another reader may share the
    /// consumer ([`Beside`]).
    pub fn alone(mut self) -> Puller {
        if crate::lease::clustered() {
            return self;
        }
        // what this process first found holds for its later pullers
        let counts = if self.under_way { UNDER_WAY_AT_START } else { Duration::ZERO };
        let beside = *self.beside().entry(self.named()).or_insert_with(|| Beside::new(counts));
        let none = Followed { number: 0, sequence: 0, connections: self.link.epoch(), on: None, beside };
        self.followed = Some(Cell::new(none));
        self
    }

    fn beside(&self) -> std::sync::MutexGuard<'_, HashMap<String, Beside>> {
        self.link.beside.lock().unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// The stream and the consumer, in one word.
    fn named(&self) -> String {
        format!("{}.{}", self.stream, self.consumer)
    }

    /// Note a delivery, and give what never came before it on a connection made
    /// since a number was last missing. What is left to the ack wait is said.
    fn follow(&self, message: &async_nats::Message) -> Option<Missed> {
        let followed = self.followed.as_ref()?;
        let delivery = parse_ack_subject(message.reply.as_deref()?)?;
        let (mut at, connections) = (followed.get(), self.link.epoch());
        let on = (self.emptied.get() == connections).then_some(connections);
        let before = at.beside;
        let missed = at.take(delivery.number, delivery.stream_seq, connections, on);
        if at.beside != before {
            self.beside().insert(self.named(), at.beside);
        }
        followed.set(at);
        let missed = missed?;
        if missed.left {
            eprintln!(
                "[vejas] {}: {} messages sent into the connection that closed, or to another runtime, are left to the ack wait",
                self.consumer, missed.count
            );
            return None;
        }
        Some(missed)
    }

    /// The sequences of the messages that `missed` were of, in order: those of
    /// the consumer's subjects that the stream holds between the two.
    fn between(&self, missed: &Missed) -> Vec<u64> {
        let all = [">".to_string()];
        let filters = if self.filters.is_empty() { &all[..] } else { &self.filters[..] };
        let mut found = Vec::new();
        for filter in filters {
            let mut from = missed.after + 1;
            for _ in 0..missed.count {
                match self.js.next_message(&self.stream, filter, from) {
                    Ok(Some(held)) if held.sequence < missed.before => {
                        found.push(held.sequence);
                        from = held.sequence + 1;
                    }
                    // not said: they come after their ack wait
                    _ => break,
                }
            }
        }
        found.sort_unstable();
        found.dedup();
        found.truncate(missed.count);
        found
    }

    /// A message that a request brought.
    fn brought(&self, message: async_nats::Message) -> Message {
        let mut message = Message::new(message, self.link.clone());
        message.left = self.left.clone();
        if message.left.is_some() {
            // asked now: the stream may be another by the time it is dropped
            message.made = message.place().map(|(_, made, _)| made).filter(|&made| made > 0);
            crate::copies::brought(&message);
        }
        message
    }

    /// False for a copy of a message whose dead letter is written since: it is
    /// acked, and not to be run.
    fn to_be_run(&self, message: &mut Message) -> bool {
        let run = self.left.as_ref().is_none_or(|left| left.arrived(message));
        if !run {
            message.left = None;
            let _ = message.ack();
        }
        run
    }

    pub fn pending(&self) -> u64 {
        self.pending
    }

    /// The sequence that an ephemeral consumer started at.
    pub fn starts_at(&self) -> u64 {
        self.starts_at
    }

    /// Whether the server has answered a pull, with a message or with none.
    pub fn answered(&self) -> bool {
        self.answered.get()
    }

    /// Whether the last round brought fewer messages than it asked for because
    /// of their size ([`PULL_BYTES`]), so that more may be at hand. A round
    /// that brought fewer for another reason took all there was.
    pub fn has_more(&self) -> bool {
        self.cut.get()
    }

    /// Send one pull request and return its round. The request leaves now, and
    /// the messages come back one by one as they arrive.
    ///
    /// One request is out at a time. A server that stalls answers it once it
    /// goes on: until it has, a round that is asked for goes on with it, and
    /// sends none. Sent one a round, they would all be answered then, with
    /// messages that nobody has asked for, and that nobody keeps in progress.
    ///
    /// With the connection down no request is sent: the round times out empty,
    /// and the caller's loop keeps its pace and its stop flag until the
    /// connection is back, when it picks up where it was.
    pub fn round(&self) -> Result<Round<'_>, String> {
        self.round_of(PULL_BATCH)
    }

    /// A round asked for while the one before it is being read, so that its
    /// messages are there when that one is done: a second request, behind the
    /// one that the round being read waits on.
    pub fn ahead(&self) -> Result<Round<'_>, String> {
        // the last request is the business of the round being read
        self.asked.set(Asked { left: 0, ..self.asked.get() });
        self.round()
    }

    /// A round of at most `batch` messages (1 to [`PULL_BATCH`]), as
    /// [`Puller::round`]. A loop whose messages each take long asks for one at
    /// a time, so that a message does not wait in the client while its
    /// `ack_wait` runs out. The server takes acks and pull requests on queues
    /// of their own, so an ack may still be taken after the pull that follows
    /// it, and a message whose `ack_wait` ran out comes back into that pull:
    /// the caller knows it by its sequence.
    pub fn round_of(&self, batch: usize) -> Result<Round<'_>, String> {
        let batch = batch.clamp(1, PULL_BATCH);
        let body = match batch {
            PULL_BATCH => Bytes::from_static(PULL_REQUEST),
            n => Bytes::from(pull_request(n)),
        };
        self.round_with(batch, body, PULL_WAIT)
    }

    /// A round of at most `batch` messages that the server holds `expires`
    /// at most while the consumer has none, where [`Puller::round`] holds
    /// half a second: a sink that fills a batch from several rounds asks for
    /// more this way, so that a batch whose last round came back full does
    /// not wait the half second for messages that are not there.
    pub fn round_within(&self, batch: usize, expires: Duration) -> Result<Round<'_>, String> {
        let batch = batch.clamp(1, PULL_BATCH);
        let expires = expires.clamp(Duration::from_millis(1), Duration::from_millis(PULL_EXPIRES_MS));
        let body = Bytes::from(pull_request_within(batch, expires));
        self.round_with(batch, body, expires + (PULL_WAIT - Duration::from_millis(PULL_EXPIRES_MS)))
    }

    fn round_with(&self, batch: usize, body: Bytes, wait_most: Duration) -> Result<Round<'_>, String> {
        if let Some(fault) = self.gone() {
            return Err(fault);
        }
        self.cut.set(false);
        let on = self.link.up().then(|| self.link.epoch());
        let last = self.asked.get();
        if last.open(self.ended.get(), on, Instant::now()) {
            let batch = batch.min(last.left);
            return Ok(Round { puller: self, number: last.number, at: last.at, taken: 0, batch, wait_most, sent: true });
        }
        // the last one was taken for lost, on a connection that stands
        let late = last.left > 0 && last.number > self.ended.get() && on == Some(last.epoch);
        let at = if late { last.at } else { Moment::now() };
        let number = self.ask(batch, false, body, on, at)?;
        Ok(Round { puller: self, number, at, taken: 0, batch, wait_most, sent: on.is_some() })
    }

    /// Send a pull request for `batch` messages behind the last one, on the
    /// connection `on` when there is one: its number, now the last.
    fn ask(&self, batch: usize, alone: bool, body: Bytes, on: Option<u64>, at: Moment) -> Result<u64, String> {
        let last = self.asked.get();
        let number = last.number + 1;
        if on.is_some() {
            let answers = Subject::from(format!("{}.{number}", self.inbox));
            let request = self.link.client.publish_with_reply(self.next.clone(), answers, body);
            wait(sent(request))?;
        }
        if let Some(epoch) = on {
            let mut open = self.open.borrow_mut();
            open.retain(|request| request.epoch == epoch);
            open.push_back(Open { number, left: batch, epoch });
            if open.len() > OPEN_KEPT {
                open.pop_front();
            }
        }
        self.asked.set(Asked {
            number,
            at,
            left: on.map_or(0, |_| batch),
            alone,
            epoch: on.unwrap_or(last.epoch),
            over: Instant::now() + PULL_LOST,
        });
        Ok(number)
    }

    /// Why no message comes, when the server refuses this user the pulls:
    /// each time that changes, its words, then None once it takes them again.
    pub fn refusal_news(&self) -> Option<Option<String>> {
        let now = self.link.refusal(&self.next).filter(|(_, at)| at.elapsed() < REFUSAL_STANDS).map(|(said, _)| said);
        if *self.refusal.borrow() == now {
            return None;
        }
        self.refusal.replace(now.clone());
        Some(now)
    }

    /// Whether the last request may still bring something: the server has not
    /// said that it is over, and the connection it went out on stands.
    pub fn waits(&self) -> bool {
        let on = self.link.up().then(|| self.link.epoch());
        self.asked.get().open(self.ended.get(), on, Instant::now())
    }

    /// Why the consumer is not there any more, once a round learned it: a
    /// consumer deleted, alone or with its stream, is not there again, and
    /// every round from then on fails with this.
    pub fn gone(&self) -> Option<String> {
        self.fault.borrow().clone()
    }

    /// A pull that no consumer answered. A consumer that is there answers
    /// each pull within its wait; a pull for one that is not is dropped
    /// without a word (nats-server 2.10.24) or told that no one took it (a
    /// 503, 2.10.29), which does not say why. A consumer deleted while a pull
    /// waits on it is said to that pull (a 409), but one deleted between two
    /// pulls, or while the connection was down, is said to none: the server
    /// is asked, for no longer than a pull waits. Only its word that it has no
    /// such consumer, or no such stream, makes the consumer gone. Any answer
    /// says that the server has read the pull, sent before the question: it
    /// holds it no longer than a pull waits from now on.
    fn unanswered(&self) {
        let ask = format!("$JS.API.CONSUMER.INFO.{}.{}", self.stream, self.consumer);
        let Some(Ok(reply)) = wait_for(PULL_WAIT, crate::bus::ask(&self.link, ask, Bytes::new())) else {
            return;
        };
        if let Err((Some(CONSUMER_NOT_FOUND | STREAM_NOT_FOUND), what)) = answer_of(&reply.payload) {
            *self.fault.borrow_mut() = Some(format!("consumer gone: {what}"));
        }
        let asked = self.asked.get();
        self.asked.set(Asked { over: asked.over.min(Instant::now() + PULL_WAIT), ..asked });
    }

    fn receive(&self, deadline: Instant) -> Option<async_nats::Message> {
        let mut sub = self.sub.borrow_mut();
        let on = self.link.epoch();
        let next = match sub.next().now_or_never() {
            Some(next) => next,
            None => {
                self.emptied.set(on);
                wait_for(deadline - Instant::now(), sub.next()).flatten()
            }
        };
        if let Some(message) = &next {
            self.count(message);
        }
        next
    }

    /// Note what `message` says of the open requests: a message is of the
    /// oldest one, a word of the server is on the one that it was answered to.
    fn count(&self, message: &async_nats::Message) {
        let mut open = self.open.borrow_mut();
        match classify(message) {
            Pulled::Message => {
                if let Some(oldest) = open.front_mut() {
                    oldest.left -= 1;
                    if oldest.left == 0 {
                        open.pop_front();
                    }
                }
            }
            Pulled::Over | Pulled::Larger | Pulled::NoOne => {
                let said = number_of(&message.subject);
                open.retain(|request| Some(request.number) != said);
            }
            Pulled::Gone(_) => {}
        }
    }

    /// Whether a request may still bring something. Those of an earlier
    /// connection go as the next request is sent.
    fn owes(&self) -> bool {
        !self.open.borrow().is_empty()
    }
}

impl Drop for Puller {
    fn drop(&mut self) {
        // what its inbox holds still was given to its unit: kept as it is
        // dropped, with no wait for more
        if self.left.is_some() {
            while let Some(Some(message)) = self.sub.get_mut().next().now_or_never() {
                if matches!(classify(&message), Pulled::Message) {
                    drop(self.brought(message));
                }
            }
            crate::left::puller_gone();
        }
        if let Some((stream, consumer)) = self.owned.take() {
            if self.link.up() {
                // no wait for an answer: a user that may not ask gets none,
                // and the server ends the consumer once it is left
                let ask = format!("$JS.API.CONSUMER.DELETE.{stream}.{consumer}");
                let _ = wait(sent(self.link.client.publish(ask, Bytes::new())));
            }
        }
    }
}

/// The messages of one pull request: it ends with the batch, on the server's own
/// status, or at the backstop. The status of a request sent before it, which
/// came late, does not end it. That of one sent behind it ([`Puller::ahead`])
/// does: both mean "nothing more for now". A 503, no one took the pull, waits
/// for the backstop as no answer does.
pub struct Round<'a> {
    puller: &'a Puller,
    /// The number of its request, and when it was asked.
    number: u64,
    at: Moment,
    taken: usize,
    batch: usize,
    /// The client's backstop for each message: past the server's own wait.
    wait_most: Duration,
    /// The pull went out: the connection was up to take it.
    sent: bool,
}

impl Round<'_> {
    /// End this round, and the one asked for ahead of its end, if any: the
    /// messages still to come, in the order of the stream, for a caller that
    /// gives them back to the bus and keeps one in hand. It takes until each
    /// request of the puller is over, by the server's word on it or because it
    /// brought all it asked for, three quarters of a second at most. No request
    /// waits at the server after it: one that waits there would take the
    /// messages given back, into an inbox nobody reads meanwhile. With no
    /// request open it takes only what has arrived.
    pub fn rest(&mut self, _ahead: Option<Round>) -> Vec<Message> {
        let mut rest = Vec::new();
        self.taken = self.batch;
        let (puller, over) = (self.puller, Instant::now() + PULL_WAIT);
        while let Some(message) = puller.receive(if puller.owes() { over } else { Instant::now() }) {
            match classify(&message) {
                Pulled::Message => {
                    puller.follow(&message);
                    let mut message = puller.brought(message);
                    if puller.to_be_run(&mut message) {
                        rest.push(message);
                    }
                }
                Pulled::Gone(why) => {
                    *puller.fault.borrow_mut() = Some(why);
                    break;
                }
                Pulled::NoOne | Pulled::Over | Pulled::Larger => {}
            }
        }
        puller.open.borrow_mut().clear();
        puller.ended.set(puller.asked.get().number);
        rest.sort_by_key(|msg| msg.delivery().map(|d| d.stream_seq));
        rest
    }
}

impl Round<'_> {
    /// Give back the deliveries `found` never came, then `message` and what
    /// else this round and the one ahead bring, each as a NAK: the server gives
    /// them again in that order, before the messages that follow, since no
    /// request waits there by then. The last NAK is answered once the server
    /// has taken them all, so that the next pull comes behind them.
    fn give_back_behind(&mut self, missed: &Missed, found: &[u64], message: Message, run: bool) {
        let puller = self.puller;
        let like = message.reply.clone();
        let rest = self.rest(None);
        self.taken = self.batch;
        // not `message` when it is a copy acked since
        let held: Vec<Message> = run.then_some(message).into_iter().chain(rest).collect();
        let mut replies: Vec<Subject> = Vec::new();
        if let Some(like) = like {
            let numbers = missed.number + 1..;
            let made = found.iter().zip(numbers).filter_map(|(&sequence, number)| reply_made(&like, sequence, number));
            replies.extend(made.map(Subject::from));
        }
        eprintln!(
            "[vejas] {}: gives back {} messages that the bus sent into the connection that closed",
            puller.consumer,
            replies.len()
        );
        replies.extend(held.iter().filter_map(|held| held.reply.clone()));
        let Some(last) = replies.pop() else { return };
        for reply in replies {
            let _ = wait(sent(puller.link.client.publish(reply, Bytes::from_static(b"-NAK"))));
        }
        let _ = wait_for(PULL_WAIT, puller.link.client.request(last, Bytes::from_static(b"-NAK")));
    }
}

impl Iterator for Round<'_> {
    type Item = Message;

    fn next(&mut self) -> Option<Message> {
        let puller = self.puller;
        let mut deadline = Instant::now() + self.wait_most;
        while self.taken < self.batch && puller.ended.get() < self.number {
            let Some(message) = puller.receive(deadline) else {
                if self.sent {
                    puller.unanswered();
                }
                return None;
            };
            let asked = puller.asked.get();
            let pulled = classify(&message);
            match pulled {
                Pulled::Message => {
                    puller.answered.set(true);
                    // a pull the server took: a refusal of before is over
                    if puller.refusal.borrow().is_some() {
                        puller.link.forget_refusal(&puller.next);
                    }
                    self.taken += 1;
                    if asked.number == self.number {
                        puller.asked.set(Asked { left: asked.left.saturating_sub(1), ..asked });
                    }
                    crate::large::took(message.payload.len());
                    let missed = puller.follow(&message);
                    let mut message = puller.brought(message);
                    let run = puller.to_be_run(&mut message);
                    if let Some(missed) = missed {
                        let found = puller.between(&missed);
                        if !found.is_empty() {
                            self.give_back_behind(&missed, &found, message, run);
                            return None;
                        }
                    }
                    if !run {
                        continue;
                    }
                    message.asked = Some(self.at);
                    return Some(message);
                }
                Pulled::NoOne => puller.asked.set(Asked { left: 0, ..asked }),
                Pulled::Over | Pulled::Larger => {
                    puller.answered.set(true);
                    puller.cut.set(puller.cut.get() || matches!(pulled, Pulled::Larger));
                    let ends = number_of(&message.subject).unwrap_or(self.number);
                    puller.ended.set(puller.ended.get().max(ends));
                    // The message at hand is larger than any request may
                    // bring, this round's or one sent around it: it is asked
                    // for once, behind them, and is the last of this round.
                    let on = puller.link.up().then(|| puller.link.epoch());
                    let asked_for = asked.alone && asked.open(puller.ended.get(), on, Instant::now());
                    if matches!(pulled, Pulled::Larger) && brought_nothing(&message) && !asked_for {
                        self.number = puller.ask(1, true, pull_request_alone().into(), on, self.at).ok()?;
                        (self.batch, self.sent) = (self.taken + 1, on.is_some());
                        deadline = Instant::now() + PULL_WAIT;
                    }
                }
                Pulled::Gone(why) => {
                    *puller.fault.borrow_mut() = Some(why);
                    return None;
                }
            }
        }
        None
    }
}

enum Pulled {
    Message,
    /// A request is over: a 408, or a 409 that leaves the consumer standing.
    /// Or a 404: from 2.11.11 on, the server ends so a request that brought
    /// messages, once it has no more of them; before, with a 408.
    Over,
    /// A 409: over too, before a message that is larger than what the request
    /// may still bring ([`PULL_BYTES`]).
    Larger,
    /// 503: no one took the pull. The consumer may be gone, or not there yet:
    /// the round waits as for no answer, and then the server is asked.
    NoOne,
    /// The consumer or JetStream is not there any more, or gives this unit
    /// nothing as it is set.
    Gone(String),
}

/// A list of the consumers of a stream.
#[derive(Default)]
pub struct ConsumerList {
    /// Each as the server gave it; none of those of `missing`.
    pub consumers: Vec<Value>,
    /// The names that the server counts and did not get an answer for.
    pub missing: Vec<String>,
}

/// Why there is no whole list of consumers.
#[derive(Debug)]
pub enum Unlisted {
    /// No list came.
    NoList(String),
    /// A list came without names that matter.
    NotWhole(String),
}

impl Unlisted {
    /// The line that says it.
    pub fn into_said(self) -> String {
        match self {
            Unlisted::NoList(said) | Unlisted::NotWhole(said) => said,
        }
    }
}

/// What is said of a list of the consumers of `stream` that lacks `missing`.
pub fn not_whole(stream: &str, missing: &[&str]) -> String {
    let first = missing.iter().take(3).copied().collect::<Vec<_>>().join(", ");
    let (more, answer) = match missing.len() {
        1 => (String::new(), "does not answer"),
        n if n <= 3 => (String::new(), "do not answer"),
        n => (format!(" and {} more", n - 3), "do not answer"),
    };
    format!("the consumers of {stream} cannot be listed whole: {first}{more} {answer}")
}

/// Read every page of a list of consumers, `page` giving the one that begins at
/// an offset, None when it may not be asked for.
fn pages(mut page: impl FnMut(u64) -> Result<Option<Value>, String>) -> Result<Option<ConsumerList>, String> {
    let mut listed = ConsumerList::default();
    let mut offset = 0;
    loop {
        let Some(said) = page(offset)? else { return Ok(None) };
        let got = said["consumers"].as_array().cloned().unwrap_or_default();
        let given = got.len() as u64;
        listed.consumers.extend(got);
        let missing = said["missing"].as_array().into_iter().flatten();
        listed.missing.extend(missing.filter_map(|name| name.as_str().map(str::to_string)));
        // a page gives fewer than it counted when names are missing, or none
        let next = match said["limit"].as_u64() {
            Some(limit) if limit > 0 => said["offset"].as_u64().unwrap_or(offset).saturating_add(limit),
            _ => offset + given,
        };
        if next <= offset || next >= said["total"].as_u64().unwrap_or(0) {
            break;
        }
        offset = next;
    }
    // one whose machines are all gone is given without its state, and is
    // missing: it is not one that stands at the start
    let missing = &listed.missing;
    listed.consumers.retain(|c| c["name"].as_str().is_none_or(|name| !missing.iter().any(|m| m == name)));
    Ok(Some(listed))
}

/// How long a list that lacks names that matter is asked for again, and after
/// what pause: the server takes up to four seconds to give it.
const WHOLE_WITHIN: Duration = Duration::from_secs(10);
const LIST_AGAIN_AFTER: Duration = Duration::from_secs(1);

/// The consumers of the first list of `ask` that lacks no name that `matters`.
fn whole(
    stream: &str,
    matters: &dyn Fn(&str) -> bool,
    alive: &dyn Fn() -> bool,
    mut ask: impl FnMut() -> Result<Option<ConsumerList>, String>,
) -> Result<Option<Vec<Value>>, Unlisted> {
    let first = Instant::now();
    let mut lacked: Option<String> = None;
    loop {
        let listed = match ask() {
            Ok(Some(listed)) => listed,
            Ok(None) => return Ok(None),
            Err(e) => return Err(lacked.map_or(Unlisted::NoList(e), Unlisted::NotWhole)),
        };
        let lacking: Vec<&str> = listed.missing.iter().map(String::as_str).filter(|name| matters(name)).collect();
        if lacking.is_empty() {
            return Ok(Some(listed.consumers));
        }
        let said = not_whole(stream, &lacking);
        if first.elapsed() >= WHOLE_WITHIN || !alive() {
            return Err(Unlisted::NotWhole(said));
        }
        std::thread::sleep(LIST_AGAIN_AFTER);
        lacked = Some(said);
    }
}

/// A JetStream API reply: the answer, or the server's error with its code
/// when it gave one (`err_code`).
fn answer_of(payload: &[u8]) -> Result<Value, (Option<u64>, String)> {
    let answer: Value = serde_json::from_slice(payload).map_err(|e| (None, format!("unreadable reply: {e}")))?;
    match answer.get("error") {
        None => Ok(answer),
        Some(error) => {
            let what = error.get("description").and_then(Value::as_str).unwrap_or("error");
            Err((error.get("err_code").and_then(Value::as_u64), what.to_string()))
        }
    }
}

/// The number of the request that a status answers: the last token of the
/// subject it came on.
fn number_of(subject: &str) -> Option<u64> {
    subject.rsplit('.').next()?.parse().ok()
}

/// Whether the request that ended before a larger message had all its bytes
/// left: that message fits in none.
fn brought_nothing(ends: &async_nats::Message) -> bool {
    let left = ends.headers.as_ref().and_then(|headers| header(headers, "Nats-Pending-Bytes"));
    left.is_none_or(|left| left.parse() == Ok(PULL_BYTES))
}

fn classify(message: &async_nats::Message) -> Pulled {
    let description = message.description.as_deref().unwrap_or("");
    match message.status {
        None | Some(StatusCode::OK) => Pulled::Message,
        Some(StatusCode::NOT_FOUND | StatusCode::TIMEOUT) => Pulled::Over,
        Some(StatusCode::REQUEST_TERMINATED) if description.contains("Exceeds MaxBytes") => Pulled::Larger,
        // someone gave the consumer a limit: each request like this one ends so
        Some(StatusCode::REQUEST_TERMINATED) if description.starts_with("Exceeded MaxRequest") => {
            Pulled::Gone(format!("the consumer refuses the requests of this unit, take that limit off it: {description}"))
        }
        Some(StatusCode::REQUEST_TERMINATED) if !description.contains("Deleted") => Pulled::Over,
        Some(StatusCode::NO_RESPONDERS) => Pulled::NoOne,
        Some(status) => Pulled::Gone(format!("consumer gone: {status} {description}")),
    }
}

// ───────────────────────── JetStream ─────────────────────────

/// The persisted side of a `Bus`.
#[derive(Clone)]
pub struct JetStream(Bus, Option<EndsWaits>);

/// Asked while an answer of the bus is waited for, with how long this wait
/// has lasted: true ends it ([`JetStream::ending_when`]).
type EndsWaits = Arc<dyn Fn(Duration) -> bool + Send + Sync>;

/// How often such a question is asked.
const ASKED_EVERY: Duration = Duration::from_millis(50);

/// What a deleted message leaves on the disk.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Erase {
    /// The server writes over it before it answers, which takes it tens of
    /// milliseconds: for what is deleted for what it holds.
    WrittenOver,
    /// It goes from the stream; its bytes stay until the disk is used again.
    AsItIs,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Discard {
    #[default]
    Old,
    New,
}

/// What a stream is created with. The fields not named here keep the server's
/// defaults, and `add_stream` sends these, and the number of copies when
/// `VEJAS_REPLICAS` is above 1, so that with one copy a stream comes out the
/// same as one made by any earlier release of the runtime.
#[derive(Clone, Default)]
pub struct StreamConfig {
    pub name: String,
    pub subjects: Vec<String>,
    pub max_msgs: i64,
    /// Sent only when set, so the streams that never had one keep the
    /// server's default.
    pub max_bytes: i64,
    pub max_msgs_per_subject: i64,
    pub max_age: Duration,
    pub discard: Discard,
    pub allow_rollup: bool,
    pub deny_delete: bool,
    /// How long the stream drops a copy of a message by its `Nats-Msg-Id`.
    /// Sent only when set, as `max_bytes` is.
    pub duplicate_window: Duration,
}

impl StreamConfig {
    /// The stream that holds a runtime's subjects, `<root>.>`, keeping its
    /// messages as long as `VEJAS_STREAM_MAX_AGE_SECS` says: for ever when it
    /// is unset or 0, as every release before it did. It holds as many bytes
    /// as `VEJAS_STREAM_MAX_BYTES` says ([`StreamConfig::holding`]).
    pub fn bus(name: &str, subj_root: &str) -> Self {
        StreamConfig {
            name: name.to_string(),
            subjects: vec![format!("{subj_root}.>")],
            max_age: bus_max_age().unwrap_or_default(),
            duplicate_window: duplicate_window(crate::pull::ack_wait()),
            ..Default::default()
        }
        .holding(bus_max_bytes().unwrap_or(0))
    }

    /// This stream with at most `max_bytes` bytes, 0 for no limit. Full, it
    /// refuses what comes and lets go of nothing it holds.
    pub fn holding(mut self, max_bytes: u64) -> Self {
        self.max_bytes = i64::try_from(max_bytes).unwrap_or(i64::MAX);
        if max_bytes > 0 {
            self.discard = Discard::New;
        }
        self
    }
}

/// The duplicate window of a stream the runtime makes for its subjects: six
/// ack waits, two minutes at least. A message is delivered for the fifth time
/// four ack waits after the first, and what a run emits again is then still a
/// copy. `ack_wait`: zero for the server's 30 s.
fn duplicate_window(ack_wait: Duration) -> Duration {
    let ack_wait = if ack_wait.is_zero() { Duration::from_secs(30) } else { ack_wait };
    (ack_wait * 6).max(Duration::from_secs(120))
}

/// How long the runtime's stream keeps a message, when the operator said so:
/// `VEJAS_STREAM_MAX_AGE_SECS`, in seconds, 0 for no limit. None when unset.
pub fn bus_max_age() -> Option<Duration> {
    crate::environment::set("VEJAS_STREAM_MAX_AGE_SECS").map(Duration::from_secs)
}

/// How many bytes the runtime's stream holds at most, when the operator said
/// so: `VEJAS_STREAM_MAX_BYTES`, 0 for no limit. None when unset.
pub fn bus_max_bytes() -> Option<u64> {
    crate::environment::set("VEJAS_STREAM_MAX_BYTES")
}

/// A key-value bucket. The stream behind it is the one the sync client made,
/// `allow_direct` off included, so buckets of earlier releases and new ones are
/// the same thing.
#[derive(Clone, Default)]
pub struct KvConfig {
    pub bucket: String,
    pub history: i64,
    pub max_age: Duration,
    /// The most bytes the bucket holds, every revision counted: zero for no
    /// bound. Full, it refuses every write.
    pub max_bytes: i64,
}

/// What a key holds: its value, its revision, and when the server stored that
/// revision, by the server's clock.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KvEntry {
    pub value: Bytes,
    pub revision: u64,
    pub stored: std::time::SystemTime,
}

impl KvEntry {
    /// None for a delete or purge marker.
    fn of(write: Written) -> Option<KvEntry> {
        write.put.then(|| KvEntry { stored: at_nanos(write.nanos), value: write.value, revision: write.revision })
    }
}

/// One write of a key: its value, None for a delete or purge marker, and its
/// revision ([`Kv::last`], [`Kv::history`]).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KvRevision {
    pub value: Option<Bytes>,
    pub revision: u64,
}

impl KvRevision {
    fn of(write: Written) -> KvRevision {
        KvRevision { value: write.put.then_some(write.value), revision: write.revision }
    }
}

/// What a bucket holds, in bytes, every revision counted, and the most it
/// takes: `None` when it has no bound.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct KvSize {
    pub bytes: u64,
    pub max_bytes: Option<u64>,
}

/// A consumer that is not kept: named by the server, deleted with its `Puller`,
/// reaped by the server if the process dies first.
pub struct EphemeralConfig<'a> {
    /// The subjects it reads, in the stream's order.
    pub filters: &'a [&'a str],
    pub start: Start,
    pub inactive_threshold: Duration,
}

/// Where a consumer that is not kept begins.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Start {
    /// After what the stream holds: it follows the tail.
    Tail,
    /// At this sequence.
    Seq(u64),
}

#[derive(Clone, Copy, Debug, Default)]
pub struct StreamState {
    pub first_seq: u64,
    pub last_seq: u64,
    pub messages: u64,
    pub consumers: u64,
    /// The longest the stream keeps a message: zero for no limit.
    pub max_age: Duration,
    /// When the server made the stream, in nanoseconds since 1970: a stream
    /// deleted and made again under the same name has another. An update of
    /// its config, a purge and a server restart keep it, and so does a backup
    /// put back on one server (checked on nats-server 2.10.24 and 2.10.29).
    /// The servers of a cluster can each say another time for one stream:
    /// asked for by several requests at once, or put back from a backup. None
    /// when the server does not say.
    pub created: Option<i64>,
    /// When it stored the first message that it holds, as
    /// [`Delivery::stored`]. None when it holds none.
    pub first_stored: Option<i64>,
}

/// A stream's state beside its bounds, as STREAM.INFO answers them.
#[derive(Clone, Copy, Debug)]
pub struct Fill {
    pub state: StreamState,
    pub bytes: u64,
    /// The bounds, None where there is none.
    pub max_msgs: Option<u64>,
    pub max_bytes: Option<u64>,
    /// Of one message, its headers included.
    pub max_msg_size: Option<u64>,
    /// At its limit in messages or bytes it refuses what comes, and lets go
    /// of nothing it holds.
    pub refuses_new: bool,
}

fn fill_of(info: &Value) -> Fill {
    Fill {
        state: state_of(info),
        bytes: info["state"]["bytes"].as_u64().unwrap_or(0),
        max_msgs: info["config"]["max_msgs"].as_u64(),
        max_bytes: info["config"]["max_bytes"].as_u64(),
        max_msg_size: info["config"]["max_msg_size"].as_u64(),
        refuses_new: info["config"]["discard"].as_str() == Some("new"),
    }
}

/// A consumer's ack floor, as CONSUMER.INFO answers it: the stream sequence
/// up to which it acked everything. The server answers 0 until the
/// consumer's first ack lifts it, and the floor of a consumer made at a start
/// sequence is then the sequence below that start: nothing below it ever
/// comes to the consumer. A start past the stream's end starts the consumer
/// at the end, while the config keeps the start asked for; until the first
/// delivery, `delivered` says where it starts. A consumer made past the end
/// that delivered and never acked has a floor nothing here tells, and reads
/// as the sequence below the start asked for, too high. That is a known
/// limit, for a consumer an earlier runtime made: the detect supervisor, the
/// one reader of this floor, now makes its consumers at the end instead.
/// The stream sequence up to which the consumer `info` describes, as the
/// server answers [`JetStream::consumer_info`] or lists it
/// ([`JetStream::consumers`]), has acked everything ([`floor_of`]).
pub fn consumer_floor(info: &Value) -> u64 {
    floor_of(info)
}

/// When the server made the consumer `info` describes. None from a server
/// that does not say.
pub fn consumer_created(info: &Value) -> Option<std::time::SystemTime> {
    info["created"].as_str().and_then(utc)
}

fn floor_of(info: &Value) -> u64 {
    let acked = info["ack_floor"]["stream_seq"].as_u64().unwrap_or(0);
    if acked > 0 {
        return acked;
    }
    if info["config"]["deliver_policy"].as_str() != Some("by_start_sequence") {
        return 0;
    }
    let below_start = info["config"]["opt_start_seq"].as_u64().map_or(0, |seq| seq.saturating_sub(1));
    match (info["delivered"]["consumer_seq"].as_u64(), info["delivered"]["stream_seq"].as_u64()) {
        (Some(0), Some(below)) => below_start.min(below),
        _ => below_start,
    }
}

/// A stream's state, as STREAM.INFO answers it.
fn state_of(info: &Value) -> StreamState {
    let seq = |field: &str| info["state"][field].as_u64().unwrap_or(0);
    let time = |at: &Value| at.as_str().and_then(crate::envelope::rfc3339_nanos);
    StreamState {
        first_seq: seq("first_seq"),
        last_seq: seq("last_seq"),
        messages: seq("messages"),
        consumers: seq("consumer_count"),
        max_age: Duration::from_nanos(info["config"]["max_age"].as_u64().unwrap_or(0)),
        created: time(&info["created"]),
        first_stored: time(&info["state"]["first_ts"]).filter(|_| seq("messages") > 0),
    }
}

pub struct StoredMessage {
    pub sequence: u64,
    pub subject: String,
    pub data: Bytes,
}

/// A message as the stream holds it ([`JetStream::next_message`]), read
/// without a delivery: some have headers that no delivery brings
/// ([`unreadable_headers`]).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HeldMessage {
    pub sequence: u64,
    pub subject: String,
    /// When the stream stored it, as [`Delivery::stored`].
    pub stored: Option<i64>,
    /// Its payload, and its headers as they are on the wire when it has any,
    /// in base64: so the server gives them.
    pub payload: String,
    pub headers: Option<String>,
}

/// Why no delivery brings a message with these headers, as they are on the
/// wire: the client cannot read them, or takes the message for an answer of
/// the server's own. None for headers that it reads. These are the checks the
/// client makes of what it receives, with its own types; a header's value
/// passes them whatever it holds, as long as it is UTF-8.
pub fn unreadable_headers(wire: &[u8]) -> Option<&'static str> {
    let Ok(text) = std::str::from_utf8(wire) else {
        return Some("they are not UTF-8");
    };
    let mut lines = text.lines().peekable();
    let Some(version) = lines.next().and_then(|line| line.strip_prefix("NATS/1.0")).map(str::trim) else {
        return Some("their first line does not begin with NATS/1.0");
    };
    let status = version.split_once(' ').map_or(version, |(status, _)| status.trim());
    if !status.is_empty() && status.parse::<StatusCode>().ok() != Some(StatusCode::OK) {
        return Some("their first line holds a status, as an answer of the server does");
    }
    while let Some(line) = lines.next() {
        if line.is_empty() {
            continue;
        }
        let Some((name, _)) = line.split_once(':') else {
            return Some("one of their lines has no colon");
        };
        if name.parse::<HeaderName>().is_err() {
            return Some("the name of one holds a space, or a character that is not ASCII");
        }
        // the value goes on over the lines that begin with a space
        while lines.next_if(|line| line.starts_with(char::is_whitespace)).is_some() {}
    }
    None
}

/// What the stream answered a publish it stored.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Stored {
    pub sequence: u64,
    /// The stream already held a message with this id, within its duplicate
    /// window, and dropped this one (ADR-0043): `sequence` is the first's.
    pub duplicate: bool,
}

/// Why the stream did not store a publish, and whether a later try may.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Refusal {
    pub error: String,
    /// No later try can change it: the message, or its headers, over the
    /// server's or the stream's size limit, a sealed stream, headers no
    /// message can carry. A full stream or account, no stream, no leader or
    /// no answer may clear.
    pub lasting: bool,
}

const OVER_LIMIT: &str = "over the server's limit of";

/// Whether `why`, what a batch says of a publish it does not hold, is its
/// size: no later run of what made it can make it smaller.
pub fn over_the_limit(why: &str) -> bool {
    why.contains(OVER_LIMIT)
}

/// The last net under `subject::own`: no publish that waits for its stream is
/// over the longest subject.
fn within_length(subject: &str) -> Result<(), String> {
    if subject.len() > crate::subject::MAX_BYTES {
        return Err(format!("invalid subject {}", crate::subject::shown(subject)));
    }
    Ok(())
}

impl std::fmt::Display for Refusal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.error)
    }
}

impl Refusal {
    /// What a publish's error says, read as a batch reads it ([`Refused::lasting`]).
    fn of(error: jetstream::context::PublishError) -> Refusal {
        let said = error.to_string();
        match refusal(error) {
            Ok(Some(Said { error, lasting, .. })) => Refusal { error, lasting },
            // an answer that is no stream's, or none in time: it may be one next time
            Ok(None) => Refusal { error: said, lasting: false },
            Err(error) => Refusal { error, lasting: false },
        }
    }
}

impl JetStream {
    fn shared(&self) -> &Shared {
        &(self.0).0
    }

    /// The same, whose waits for a publish's answer and for the JetStream
    /// API's end once `end` says so: the answer is then that of a time-out.
    pub fn ending_when(&self, end: impl Fn(Duration) -> bool + Send + Sync + 'static) -> JetStream {
        JetStream(self.0.clone(), Some(Arc::new(end)))
    }

    /// What `answer` gives, or None once the question ends the wait. With no
    /// question it is awaited as it is.
    async fn answered<T>(&self, answer: impl Future<Output = T>) -> Option<T> {
        let Some(end) = &self.1 else { return Some(answer.await) };
        // before anything is asked of the bus
        if end(Duration::ZERO) {
            return None;
        }
        let mut answer = std::pin::pin!(answer);
        let began = Instant::now();
        loop {
            if let Ok(answer) = timeout(ASKED_EVERY, &mut answer).await {
                return Some(answer);
            }
            if end(began.elapsed()) {
                return None;
            }
        }
    }

    /// The connection is up now ([`Bus::connected`]).
    pub fn connected(&self) -> bool {
        self.0.connected()
    }

    /// [`Bus::read_by_the_server`].
    pub fn read_by_the_server(&self) -> Result<(), String> {
        self.0.read_by_the_server()
    }

    /// The bus it publishes on: what goes out there waits for no answer of a
    /// stream.
    pub(crate) fn bus(&self) -> &Bus {
        &self.0
    }

    /// The largest message the server takes, headers included.
    pub fn max_payload(&self) -> usize {
        self.shared().link.client.max_payload()
    }

    /// The JetStream API, as the server speaks it: a request and a JSON reply.
    /// Administration goes this way rather than through the client's typed
    /// configs because each of those is free to carry defaults of its own, and
    /// an in-place upgrade must find the same streams and consumers it left.
    fn api(&self, verb: String, body: Bytes) -> Result<Value, String> {
        self.api_coded(verb, body).map_err(|(_, what)| what)
    }

    /// The same, with the server's error code when it gave one (`err_code`).
    fn api_coded(&self, verb: String, body: Bytes) -> Result<Value, (Option<u64>, String)> {
        let link = &self.shared().link;
        let reply = wait(self.answered(ask(link, format!("$JS.API.{verb}"), body)))
            .ok_or((None, "timed out".into()))?
            .map_err(|e| (None, e.to_string()))?;
        answer_of(&reply.payload)
    }

    /// Publish and wait for the stream to say it stored the message. Ok means
    /// persisted; the stream sequence comes back.
    pub fn publish(&self, subject: &str, payload: impl AsRef<[u8]>) -> Result<u64, String> {
        self.store(subject, None, Bytes::copy_from_slice(payload.as_ref()))
    }

    /// [`JetStream::publish`], telling an answer of the stream that did not
    /// come, true beside the error, from one that says it is not stored.
    pub fn publish_or_unheard(&self, subject: &str, payload: &[u8]) -> Result<(), (String, bool)> {
        within_length(subject).map_err(|error| (error, false))?;
        match self.store_answered(subject, None, Bytes::copy_from_slice(payload)) {
            Ok(_) => Ok(()),
            Err(e) => Err((e.to_string(), e.kind() == jetstream::context::PublishErrorKind::TimedOut)),
        }
    }

    /// The same, carrying the trace it belongs to (ADR-0034).
    pub fn publish_traced(
        &self,
        subject: &str,
        payload: impl AsRef<[u8]>,
        trace: &impl TraceContext,
    ) -> Result<u64, String> {
        let bytes = Bytes::copy_from_slice(payload.as_ref());
        let headers = trace_headers_within(trace, bytes.len(), self.max_payload());
        self.store(subject, headers, bytes)
    }

    /// The same, with an envelope (ADR-0042): what a source lets in with its
    /// protocol's key, headers, time or id, or a dead letter sent back as it
    /// came. Refused when the envelope does not fit with the payload.
    pub fn publish_with(
        &self,
        subject: &str,
        payload: impl AsRef<[u8]>,
        trace: &impl TraceContext,
        envelope: &Envelope,
    ) -> Result<u64, String> {
        self.publish_answered(subject, payload, trace, envelope).map(|stored| stored.sequence).map_err(|refusal| refusal.error)
    }

    /// Keep what is left of the runtime's stream for what flows and rules
    /// send, or no longer: meanwhile what a source publishes to it is refused,
    /// as a refusal that may clear. The runtime says it at each look at the
    /// stream, for the connection that its units share. A program that makes
    /// no such look is never held back.
    pub fn keep_for_flows(&self, keep: bool) {
        self.bus().0.sources_wait.store(keep, Ordering::Relaxed);
    }

    /// [`JetStream::publish_with`], saying whether the stream took it for a
    /// copy of one it holds, and, of a refusal, whether a later try may store
    /// the message.
    pub fn publish_answered(
        &self,
        subject: &str,
        payload: impl AsRef<[u8]>,
        trace: &impl TraceContext,
        envelope: &Envelope,
    ) -> Result<Stored, Refusal> {
        let bytes = Bytes::copy_from_slice(payload.as_ref());
        let headers = envelope_headers(envelope, Some(trace), bytes.len(), self.max_payload())
            .map_err(|error| Refusal { error, lasting: true })?;
        self.store_answered(subject, headers, bytes).map_err(|e| {
            // the words of the error itself, as `publish` gives them
            let error = e.to_string();
            Refusal { error, ..Refusal::of(e) }
        })
    }

    /// The same with no trace: what a standalone connector lets in, with the
    /// key, headers, time or id its protocol gave (ADR-0042, point 4). The
    /// answer says whether the stream took it for a duplicate of a message
    /// with the same id (ADR-0043), which it stored before and keeps. A
    /// refusal says whether a later try may store it: a connector that holds
    /// the message gives it back to its broker, or parks it.
    pub fn publish_carrying(&self, subject: &str, payload: impl AsRef<[u8]>, envelope: &Envelope) -> Result<Stored, Refusal> {
        within_length(subject).map_err(|error| Refusal { error, lasting: true })?;
        let bytes = Bytes::copy_from_slice(payload.as_ref());
        // an envelope that does not fit with the payload, or that no header holds
        let headers = envelope_headers(envelope, None, bytes.len(), self.max_payload())
            .map_err(|error| Refusal { error, lasting: true })?;
        self.store_answered(subject, headers, bytes).map_err(Refusal::of)
    }

    /// The bytes a payload can take within the server's limit, with what
    /// `envelope` adds on the wire.
    pub fn room(&self, envelope: &Envelope) -> usize {
        let limit = self.max_payload();
        if envelope.is_empty() {
            limit
        } else {
            limit.saturating_sub(12 + envelope_len(envelope))
        }
    }

    /// Whether a payload of `payload_len` bytes fits the server's limit with
    /// what `envelope` adds on the wire. The trace gives way on its own.
    pub fn fits(&self, payload_len: usize, envelope: &Envelope) -> bool {
        let limit = self.max_payload();
        if envelope.is_empty() {
            payload_len <= limit
        } else {
            payload_len + 12 + envelope_len(envelope) <= limit
        }
    }

    /// A dead letter's second chance (ADR-0015): for the unit whose letter it
    /// is ([`REPLAY_FOR`]), naming the message that died ([`REPLAY_OF`]), in
    /// the trace it died in. Past the server's limit, the replay keeps the unit
    /// alone; a replay that cannot say whose it is is not sent, as every
    /// consumer of the subject would run it again.
    pub fn publish_replay(
        &self,
        subject: &str,
        payload: impl AsRef<[u8]>,
        trace: &impl TraceContext,
        unit: &str,
        replay_of: Option<u64>,
    ) -> Result<u64, String> {
        self.replay(subject, payload.as_ref(), trace, unit, (replay_of, None), &Envelope::default(), None).map(|stored| stored.sequence)
    }

    /// The same, sending back when the message that died arrived
    /// ([`REPLAY_STORED`]) and the key, headers and time it came with
    /// (ADR-0042, point 5): the second chance runs on the message as it came.
    /// The trace and the message that died give way first; the unit, the
    /// envelope and the payload are the replay. It is published under
    /// `letter_id`, so that the stream keeps one copy of two replays, and the
    /// message's own id goes beside, under [`envelope::ORIGINAL_ID`].
    #[allow(clippy::too_many_arguments)]
    pub fn publish_replay_with(
        &self,
        subject: &str,
        payload: impl AsRef<[u8]>,
        trace: &impl TraceContext,
        unit: &str,
        (replay_of, received): (Option<u64>, Option<i64>),
        envelope: &Envelope,
        letter_id: &str,
    ) -> Result<Stored, String> {
        self.replay(subject, payload.as_ref(), trace, unit, (replay_of, received), envelope, Some(letter_id))
    }

    #[allow(clippy::too_many_arguments)]
    fn replay(
        &self,
        subject: &str,
        payload: &[u8],
        trace: &dyn TraceContext,
        unit: &str,
        (replay_of, received): (Option<u64>, Option<i64>),
        envelope: &Envelope,
        letter_id: Option<&str>,
    ) -> Result<Stored, String> {
        let bytes = Bytes::copy_from_slice(payload);
        let limit = self.max_payload();
        let mut headers = trace_headers(trace);
        headers.insert(REPLAY_FOR, unit);
        if let Some(millis) = received {
            headers.insert(REPLAY_STORED, millis.to_string().as_str());
        }
        if let Some(seq) = replay_of {
            headers.insert(REPLAY_OF, seq.to_string().as_str());
        }
        let mut sent = Envelope { headers: envelope.each_header(), ..envelope.clone() };
        let original = letter_id.map(|letter| sent.id.replace(letter.to_string()));
        let mut own = envelope_headers(&sent, None, 0, usize::MAX)?.unwrap_or_default();
        if let Some(id) = original {
            const ORIGINAL_ID: HeaderName = HeaderName::from_static(envelope::ORIGINAL_ID);
            own.insert(ORIGINAL_ID, id.unwrap_or_default().as_str());
        }
        // appended: each value of a name set twice goes back
        let merge = |headers: &mut HeaderMap| {
            for (name, values) in own.iter() {
                for value in values {
                    headers.append(name.clone(), value.clone());
                }
            }
        };
        merge(&mut headers);
        if bytes.len() + headers_len(&headers) > limit {
            headers = HeaderMap::new();
            headers.insert(REPLAY_FOR, unit);
            if let Some(millis) = received {
                headers.insert(REPLAY_STORED, millis.to_string().as_str());
            }
            merge(&mut headers);
            if bytes.len() + headers_len(&headers) > limit {
                return Err(format!("a replay for {unit} would pass the server's limit"));
            }
        }
        self.store_answered(subject, Some(headers), bytes).map_err(|e| e.to_string())
    }

    fn store(&self, subject: &str, headers: Option<HeaderMap>, bytes: Bytes) -> Result<u64, String> {
        within_length(subject)?;
        self.store_answered(subject, headers, bytes).map(|stored| stored.sequence).map_err(|e| e.to_string())
    }

    fn store_answered(
        &self,
        subject: &str,
        headers: Option<HeaderMap>,
        bytes: Bytes,
    ) -> Result<Stored, jetstream::context::PublishError> {
        use jetstream::context::{PublishError, PublishErrorKind};
        let publish = async {
            let js = &self.shared().js;
            let ack = match headers {
                Some(headers) => js.publish_with_headers(subject.to_string(), headers, bytes).await,
                None => js.publish(subject.to_string(), bytes).await,
            };
            let ack = taken(ack?.await?)?;
            Ok(Stored { sequence: ack.sequence, duplicate: ack.duplicate })
        };
        wait(self.answered(once_up(&self.shared().link.client, publish)))
            .flatten()
            .unwrap_or_else(|| Err(PublishError::new(PublishErrorKind::TimedOut)))
    }

    /// Create a stream, or leave it as it is: one that exists is never changed,
    /// and a different config on it is an error the caller may ignore.
    pub fn add_stream(&self, config: &StreamConfig) -> Result<(), String> {
        self.create_stream(config).map_err(|(_, what)| what)
    }

    fn create_stream(&self, config: &StreamConfig) -> Result<(), (Option<u64>, String)> {
        // whether the deployment ran before is read off its stream, so
        // before anything makes it
        if config.name == names::here().stream {
            crate::carry::ran_before(self).map_err(|why| (None, why))?;
        }
        let replicas = self.0.replicas();
        let body = create_body(config, replicas).to_string().into();
        self.api_coded(format!("STREAM.CREATE.{}", config.name), body)
            .inspect_err(|(code, why)| say_refused_copies(&config.name, replicas, *code, why))?;
        self.0.stream_made(&config.name, &config.subjects);
        Ok(())
    }

    /// Create a stream, or bring the limits of the one that exists to those of
    /// `config`: what the operator sets in the environment holds from the next
    /// start. Only the three limits change; everything else an existing stream
    /// has, replicas included, is sent back as the server reported it, but for
    /// a duplicate window longer than the new age, which the server refuses.
    pub fn put_stream(&self, config: &StreamConfig) -> Result<(), String> {
        self.put_stream_with(config, |current| {
            current["max_msgs"] = json!(unlimited(config.max_msgs));
            current["max_bytes"] = json!(unlimited(config.max_bytes));
            current["max_age"] = json!(config.max_age.as_nanos() as u64);
        })
    }

    /// Create a stream, or give the one that exists the limits of `config`
    /// that are asked for, `age` and `bytes`, and change nothing else: its
    /// other limits stay as an operator set them. A shorter age drops at once
    /// what is older, read or not. A limit in bytes comes with
    /// `discard: new`, and lets go of nothing, whatever the stream holds.
    pub fn put_stream_limits(&self, config: &StreamConfig, age: bool, bytes: bool) -> Result<(), String> {
        self.put_stream_with(config, |current| {
            if age {
                current["max_age"] = json!(config.max_age.as_nanos() as u64);
            }
            if bytes {
                current["max_bytes"] = json!(unlimited(config.max_bytes));
                if config.max_bytes > 0 {
                    current["discard"] = json!("new");
                }
            }
        })
    }

    /// Create a stream, or change the config of the one that exists as
    /// `change` says, everything else sent back as the server reported it,
    /// but for a duplicate window longer than the age, which the server
    /// refuses.
    fn put_stream_with(&self, config: &StreamConfig, change: impl FnOnce(&mut Value)) -> Result<(), String> {
        /// JSStreamNameExistErr: the name is taken, with another config.
        const NAME_IN_USE: u64 = 10058;
        // JSStorageResourcesExceededErr: no room to reserve the limit in bytes,
        // which is said of a new stream beside the one that exists
        const NO_ROOM: u64 = 10047;
        match self.create_stream(config) {
            Err((Some(code @ (NAME_IN_USE | NO_ROOM)), why)) => {
                let info = match self.api(format!("STREAM.INFO.{}", config.name), Bytes::new()) {
                    Err(_) if code == NO_ROOM => return Err(why),
                    info => info?,
                };
                let mut current = info
                    .get("config")
                    .cloned()
                    .ok_or("the server sent no stream config")?;
                change(&mut current);
                let max_age = current["max_age"].as_u64().unwrap_or(0);
                let window = current["duplicate_window"].as_u64().unwrap_or(0);
                if max_age > 0 && window > max_age {
                    current["duplicate_window"] = json!(max_age);
                }
                self.api(
                    format!("STREAM.UPDATE.{}", config.name),
                    current.to_string().into(),
                )
                .map(|_| ())
            }
            other => other.map_err(|(_, what)| what),
        }
    }

    /// How many messages `stream` holds on each subject that `filter` takes, as
    /// its leader says: a copy that is behind is not asked.
    fn subject_counts(&self, stream: &str, filter: &str) -> Result<HashMap<String, u64>, String> {
        let mut all = HashMap::new();
        loop {
            // the server gives 100,000 subjects at once at most
            let asked = json!({"subjects_filter": filter, "offset": all.len()});
            let info = self.api(format!("STREAM.INFO.{stream}"), asked.to_string().into())?;
            let Some(page) = info["state"]["subjects"].as_object().filter(|page| !page.is_empty()) else { return Ok(all) };
            all.extend(page.iter().map(|(subject, held)| (subject.clone(), held.as_u64().unwrap_or(0))));
            if all.len() as u64 >= info["total"].as_u64().unwrap_or(0) {
                return Ok(all);
            }
        }
    }

    /// The subjects that `filter` takes and `stream` holds a message on, as its
    /// leader says ([`JetStream::subject_counts`]).
    pub fn subjects_held(&self, stream: &str, filter: &str) -> Result<Vec<String>, String> {
        Ok(self.subject_counts(stream, filter)?.into_keys().collect())
    }

    /// Tests only: their own tests, and a connector's through the `test-support`
    /// feature. Nothing in a build that runs deletes a stream.
    #[cfg(any(test, feature = "test-support"))]
    pub fn delete_stream(&self, stream: &str) -> Result<(), String> {
        self.api(format!("STREAM.DELETE.{stream}"), Bytes::new())
            .map(|_| ())
    }

    pub fn stream_state(&self, stream: &str) -> Result<StreamState, String> {
        let info = self.api(format!("STREAM.INFO.{stream}"), Bytes::new())?;
        Ok(state_of(&info))
    }

    /// The same, or None when the server has no stream of that name: any
    /// other error is the bus's, and is one.
    pub fn stream_state_if_any(&self, stream: &str) -> Result<Option<StreamState>, String> {
        match self.api_coded(format!("STREAM.INFO.{stream}"), Bytes::new()) {
            Ok(info) => Ok(Some(state_of(&info))),
            Err((Some(STREAM_NOT_FOUND), _)) => Ok(None),
            Err((_, what)) => Err(what),
        }
    }

    /// How full a stream is, None when there is no such stream.
    pub fn stream_fill(&self, stream: &str) -> Result<Option<Fill>, String> {
        match self.api_coded(format!("STREAM.INFO.{stream}"), Bytes::new()) {
            Ok(info) => Ok(Some(fill_of(&info))),
            Err((Some(STREAM_NOT_FOUND), _)) => Ok(None),
            Err((_, what)) => Err(what),
        }
    }

    /// The server that leads `stream`, and those of its other copies that are
    /// up to date, by name: none of either for a server on its own.
    pub fn stream_copies(&self, stream: &str) -> Result<(Option<String>, Vec<String>), String> {
        let info = self.api(format!("STREAM.INFO.{stream}"), Bytes::new())?;
        let current = info["cluster"]["replicas"].as_array().into_iter().flatten();
        let current = current.filter(|copy| copy["current"] == true && copy["offline"] != true);
        let mut current: Vec<String> = current.filter_map(|copy| copy["name"].as_str().map(str::to_string)).collect();
        current.sort();
        Ok((info["cluster"]["leader"].as_str().map(str::to_string), current))
    }

    /// Ask for another leader of a consumer, `preferred`. Ok when the bus takes
    /// it, and when that server leads the consumer already. The error says
    /// whether the bus answered: a user who may not ask gets no answer.
    pub fn consumer_step_down(&self, stream: &str, consumer: &str, preferred: &str) -> Result<(), (bool, String)> {
        let asked = json!({"placement": {"preferred": preferred}}).to_string();
        match self.api_coded(format!("CONSUMER.LEADER.STEPDOWN.{stream}.{consumer}"), asked.into()) {
            Ok(_) => Ok(()),
            Err((_, why)) if why.contains("already leader") => Ok(()),
            Err((code, why)) => Err((code.is_some(), why)),
        }
    }

    /// The subjects a stream holds, None when there is no such stream.
    pub(crate) fn stream_subjects_if_any(&self, stream: &str) -> Result<Option<Vec<String>>, String> {
        match self.api_coded(format!("STREAM.INFO.{stream}"), Bytes::new()) {
            Ok(info) => Ok(Some(subjects_of(&info["config"]))),
            Err((Some(STREAM_NOT_FOUND), _)) => Ok(None),
            Err((_, what)) => Err(what),
        }
    }

    /// Give a stream one more subject, everything it has kept.
    pub(crate) fn add_stream_subject(&self, stream: &str, subject: &str) -> Result<(), String> {
        let config = StreamConfig { name: stream.to_string(), subjects: vec![subject.to_string()], ..Default::default() };
        self.put_stream_with(&config, |current| {
            if let Some(subjects) = current["subjects"].as_array_mut() {
                subjects.push(json!(subject));
            }
        })
    }

    /// The message at a stream sequence.
    pub fn get_message(&self, stream: &str, sequence: u64) -> Result<StoredMessage, String> {
        let read = raw_message(&self.shared().link, stream, json!({"seq": sequence}));
        let message = wait(read)?.ok_or("no message found")?;
        Ok(StoredMessage { sequence: message.sequence, subject: message.subject, data: message.payload })
    }

    /// How many times the connection was made, the first one counted: it
    /// moves on every reconnect. The server may then be another one, or the
    /// same one back without its last writes.
    pub fn connections(&self) -> u64 {
        self.shared().link.epoch()
    }

    /// When the stream stored the message it holds at `sequence`, in
    /// nanoseconds since 1970, as a delivery of it says
    /// ([`Delivery::stored`]). None when it holds none there: it ends
    /// before, or what it held there aged out or was deleted.
    pub fn message_stored(&self, stream: &str, sequence: u64) -> Result<Option<i64>, String> {
        let body = json!({"seq": sequence}).to_string();
        match self.api_coded(format!("STREAM.MSG.GET.{stream}"), body.into()) {
            Ok(reply) => reply["message"]["time"]
                .as_str()
                .and_then(crate::envelope::rfc3339_nanos)
                .map(Some)
                .ok_or_else(|| format!("the server does not say when it stored seq {sequence}")),
            Err((Some(MESSAGE_NOT_FOUND), _)) => Ok(None),
            Err((_, what)) => Err(what),
        }
    }

    /// The first message of `subject`, which may hold wildcards, that the
    /// stream holds at `from` or after it. None when it holds none.
    pub fn next_message(&self, stream: &str, subject: &str, from: u64) -> Result<Option<HeldMessage>, String> {
        let body = json!({"seq": from.max(1), "next_by_subj": subject}).to_string();
        let reply = match self.api_coded(format!("STREAM.MSG.GET.{stream}"), body.into()) {
            Ok(reply) => reply,
            Err((Some(MESSAGE_NOT_FOUND), _)) => return Ok(None),
            Err((_, what)) => return Err(what),
        };
        let message = &reply["message"];
        let text = |field: &str| message[field].as_str().map(str::to_string);
        Ok(Some(HeldMessage {
            sequence: message["seq"].as_u64().ok_or("the server gives a message without its sequence")?,
            subject: text("subject").unwrap_or_default(),
            stored: message["time"].as_str().and_then(crate::envelope::rfc3339_nanos),
            payload: text("data").unwrap_or_default(),
            headers: text("hdrs"),
        }))
    }

    /// The sequence after which the stream's messages were all stored later
    /// than `nanos` (nanoseconds since 1970): the last one before the first
    /// stored since, or the stream's end when none was. The server says it of
    /// a consumer that starts at that time, made for the question and deleted.
    /// It has no filter: with several, the server can move a start at a time
    /// past what some of them hold.
    pub fn last_stored_by(&self, stream: &str, nanos: i64) -> Result<u64, String> {
        let start = start_time(nanos.saturating_add(1));
        // not kept: the server drops it if this process does not delete it
        let config = json!({
            "ack_policy": "none",
            "deliver_policy": "by_start_time",
            "opt_start_time": start,
            "inactive_threshold": Duration::from_secs(5).as_nanos() as u64,
        });
        let made = self.ask_of_a_consumer(stream, config)?;
        made["delivered"]["stream_seq"]
            .as_u64()
            .ok_or_else(|| format!("the server does not say where a consumer that starts at {start} is"))
    }

    /// How many messages of `filters` the stream holds: what a consumer of
    /// them from the first message has to give.
    pub(crate) fn pending_from_first(&self, stream: &str, filters: &[String]) -> Result<u64, String> {
        self.pending_of(stream, filters, json!({"deliver_policy": "all"}))
    }

    /// How many messages of `filters`, of all the stream with none, it holds
    /// from the sequence `start` on: none when `start` is past its last.
    pub fn pending_from(&self, stream: &str, filters: &[String], start: u64) -> Result<u64, String> {
        self.pending_of(stream, filters, json!({"deliver_policy": "by_start_sequence", "opt_start_seq": start}))
    }

    fn pending_of(&self, stream: &str, filters: &[String], mut config: Value) -> Result<u64, String> {
        config["ack_policy"] = "none".into();
        config["inactive_threshold"] = (Duration::from_secs(5).as_nanos() as u64).into();
        if !filters.is_empty() {
            config["filter_subjects"] = filters.into();
        }
        let made = self.ask_of_a_consumer(stream, config)?;
        Ok(made["num_pending"].as_u64().unwrap_or(0))
    }

    /// What the server says of a consumer of `config` as it is made; it is
    /// deleted at once.
    fn ask_of_a_consumer(&self, stream: &str, config: Value) -> Result<Value, String> {
        let body = json!({ "stream_name": stream, "config": config }).to_string();
        let made = self.api(format!("CONSUMER.CREATE.{stream}"), body.into())?;
        if let Some(name) = made["name"].as_str() {
            let _ = self.delete_consumer(stream, name);
        }
        Ok(made)
    }

    /// Delete the message at `sequence`; `disk` says what it leaves there.
    pub fn delete_message(&self, stream: &str, sequence: u64, disk: Erase) -> Result<(), String> {
        let body = json!({"seq": sequence, "no_erase": disk == Erase::AsItIs}).to_string();
        self.api(format!("STREAM.MSG.DELETE.{stream}"), body.into())
            .map(|_| ())
    }

    /// Empty a stream; how many messages went comes back.
    pub fn purge_stream(&self, stream: &str) -> Result<u64, String> {
        self.purge(stream, Bytes::new())
    }

    /// Remove every message of a stream on the subjects `filter` takes: how
    /// many went.
    pub fn purge_subjects(&self, stream: &str, filter: &str, keep_from: Option<u64>) -> Result<u64, String> {
        let mut request = json!({"filter": filter});
        // purged up to this sequence, and not it
        if let Some(seq) = keep_from {
            request["seq"] = seq.into();
        }
        self.purge(stream, request.to_string().into())
    }

    fn purge(&self, stream: &str, body: Bytes) -> Result<u64, String> {
        let reply = self.api(format!("STREAM.PURGE.{stream}"), body)?;
        Ok(reply["purged"].as_u64().unwrap_or(0))
    }

    /// Create (or verify) a durable pull consumer that delivers every one of
    /// `filters` in stream order, from the beginning or, with `start_seq`, from
    /// that stream sequence on. Idempotent: the same request on an existing
    /// consumer is accepted, and 2.10 updates the filters of an existing one in
    /// place (its ack floor stays). The reply's filters must be exactly the ones
    /// asked for: a server that ignored `filter_subjects` would deliver the
    /// whole stream.
    pub fn create_pull_consumer(
        &self,
        stream: &str,
        durable: &str,
        filters: &[String],
        ack_wait: Duration,
        start_seq: Option<u64>,
    ) -> Result<(), String> {
        self.create_pull_consumer_with(stream, durable, filters, ack_wait, start_seq, None)
    }

    /// The same, with at most `max_ack_pending` messages delivered and not yet
    /// acked across every instance that reads the durable: 1 for a flow that
    /// holds its message while a system is down, so that the others wait
    /// (ADR-0040). None leaves the server's default. The server updates an
    /// existing durable to it.
    pub fn create_pull_consumer_with(
        &self,
        stream: &str,
        durable: &str,
        filters: &[String],
        ack_wait: Duration,
        start_seq: Option<u64>,
        max_ack_pending: Option<i64>,
    ) -> Result<(), String> {
        self.create_pull_consumer_as(stream, durable, filters, ack_wait, start_seq, max_ack_pending, &[])
    }

    /// The same, with `metadata` in its config, which the server keeps and
    /// [`JetStream::consumers`] gives back (NATS 2.10 or newer): what a
    /// consumer is for, where its name cannot say it alone.
    #[allow(clippy::too_many_arguments)]
    pub fn create_pull_consumer_as(
        &self,
        stream: &str,
        durable: &str,
        filters: &[String],
        ack_wait: Duration,
        start_seq: Option<u64>,
        max_ack_pending: Option<i64>,
        metadata: &[(&str, &str)],
    ) -> Result<(), String> {
        self.consumer_with(stream, durable, filters, ack_wait, start_seq, max_ack_pending, metadata, None)
    }

    /// The same, for a consumer that is not there yet: a server from 2.10 on
    /// refuses one that is there with another config, which an older one
    /// takes for an update.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn create_new_consumer(
        &self,
        stream: &str,
        durable: &str,
        filters: &[String],
        ack_wait: Duration,
        start_seq: Option<u64>,
        max_ack_pending: Option<i64>,
        metadata: &[(&str, &str)],
    ) -> Result<(), String> {
        self.consumer_with(stream, durable, filters, ack_wait, start_seq, max_ack_pending, metadata, Some("create"))
    }

    #[allow(clippy::too_many_arguments)]
    fn consumer_with(
        &self,
        stream: &str,
        durable: &str,
        filters: &[String],
        ack_wait: Duration,
        start_seq: Option<u64>,
        max_ack_pending: Option<i64>,
        metadata: &[(&str, &str)],
        action: Option<&str>,
    ) -> Result<(), String> {
        let mut config = json!({
            "durable_name": durable,
            "ack_policy": "explicit",
            "ack_wait": ack_wait.as_nanos() as u64,
            "deliver_policy": "all",
            "replay_policy": "instant",
        });
        // Resuming after a snapshot: start at the sequence after it. The server
        // cannot change an existing consumer's deliver policy, so the caller
        // deletes the durable first.
        if let Some(seq) = start_seq {
            config["deliver_policy"] = Value::from("by_start_sequence");
            config["opt_start_seq"] = Value::from(seq);
        }
        if let Some(max) = max_ack_pending {
            config["max_ack_pending"] = Value::from(max);
        }
        if !metadata.is_empty() {
            config["metadata"] = metadata.iter().map(|(k, v)| (k.to_string(), Value::from(*v))).collect();
        }
        match filters {
            [one] => config["filter_subject"] = Value::String(one.clone()),
            many => config["filter_subjects"] = Value::from(many.to_vec()),
        }
        let mut body = json!({ "stream_name": stream, "config": config });
        if let Some(action) = action {
            body["action"] = Value::from(action);
        }
        let body = body.to_string();
        let reply = self
            .api(
                format!("CONSUMER.DURABLE.CREATE.{stream}.{durable}"),
                body.into(),
            )
            .map_err(|e| format!("consumer {durable}: {e}"))?;
        keeps_filters(&format!("consumer {durable}"), &reply, filters.to_vec())
    }

    /// What the server says of a consumer: its config, the messages it has
    /// delivered and not had acked, those still to deliver (`num_pending`).
    pub fn consumer_info(&self, stream: &str, consumer: &str) -> Result<Value, String> {
        self.api(format!("CONSUMER.INFO.{stream}.{consumer}"), Bytes::new())
    }

    /// The same, None when the server has no consumer of that name: any other
    /// error is the bus's, and is one.
    pub(crate) fn consumer_info_if_any(&self, stream: &str, consumer: &str) -> Result<Option<Value>, String> {
        match self.api_coded(format!("CONSUMER.INFO.{stream}.{consumer}"), Bytes::new()) {
            Ok(info) => Ok(Some(info)),
            Err((Some(CONSUMER_NOT_FOUND), _)) => Ok(None),
            Err((_, what)) => Err(format!("consumer {consumer}: {what}")),
        }
    }

    /// The names of the consumers of `stream`, None when the server refused
    /// the permission to ask for them.
    pub(crate) fn consumer_names(&self, stream: &str) -> Result<Option<Vec<String>>, String> {
        let names = |all: Vec<Value>| all.iter().filter_map(|name| name.as_str().map(str::to_string)).collect();
        Ok(self.listed_if_allowed("NAMES", stream)?.map(|listed| names(listed.consumers)))
    }

    /// The same for the consumers as the server describes them, whole for the
    /// names that `matters` ([`JetStream::consumers_whole`]).
    pub(crate) fn consumers_if_allowed(
        &self,
        stream: &str,
        matters: &dyn Fn(&str) -> bool,
        alive: &dyn Fn() -> bool,
    ) -> Result<Option<Vec<Value>>, String> {
        whole(stream, matters, alive, || self.listed_if_allowed("LIST", stream)).map_err(Unlisted::into_said)
    }

    /// Every page of the consumers of `stream`, by their `NAMES` or as a
    /// `LIST`. Once refused, it is not asked again in this process.
    fn listed_if_allowed(&self, verb: &str, stream: &str) -> Result<Option<ConsumerList>, String> {
        let subject = format!("$JS.API.CONSUMER.{verb}.{stream}");
        let link = &self.shared().link;
        pages(|offset| {
            if link.refused(&subject) {
                return Ok(None);
            }
            let body = json!({ "offset": offset }).to_string();
            // a refused request gets no answer: the refusal is heard on the
            // connection, and ends the wait
            let reply = wait(async {
                let request = ask(link, subject.clone(), body.into());
                tokio::pin!(request);
                loop {
                    match timeout(Duration::from_millis(10), &mut request).await {
                        Ok(reply) => break Some(reply),
                        Err(_) if link.refused(&subject) => break None,
                        Err(_) => {}
                    }
                }
            });
            match reply.map(|reply| reply.map(|reply| answer_of(&reply.payload))) {
                Some(Ok(Ok(page))) => Ok(Some(page)),
                None => Ok(None),
                Some(_) if link.refused(&subject) => Ok(None),
                Some(Ok(Err((_, e)))) => Err(format!("the consumers of {stream} cannot be listed: {e}")),
                Some(Err(e)) => Err(format!("the consumers of {stream} cannot be listed: {e}")),
            }
        })
    }

    /// Give a consumer the `config` it has with what was changed in it. One
    /// that went meanwhile is not made again.
    pub(crate) fn update_consumer(&self, stream: &str, consumer: &str, config: &Value) -> Result<(), String> {
        let body = json!({ "stream_name": stream, "action": "update", "config": config }).to_string();
        self.api(format!("CONSUMER.DURABLE.CREATE.{stream}.{consumer}"), body.into())
            .map(|_| ())
    }

    /// How many messages a consumer has still to give out; None when the bus
    /// does not say so `within` that long.
    pub fn pending_within(&self, stream: &str, consumer: &str, within: Duration) -> Option<u64> {
        let ask = format!("$JS.API.CONSUMER.INFO.{stream}.{consumer}");
        let reply = wait_for(within, crate::bus::ask(&self.shared().link, ask, Bytes::new()))?.ok()?;
        answer_of(&reply.payload).ok()?["num_pending"].as_u64()
    }

    /// Wait until the server has read all it was told of a consumer: it
    /// answers what it is asked about it next. False when `alive` says no
    /// first, or when the connection it was told on is gone.
    pub fn has_read(&self, stream: &str, consumer: &str, alive: &dyn Fn() -> bool) -> bool {
        let (link, ask) = (&self.shared().link, format!("$JS.API.CONSUMER.INFO.{stream}.{consumer}"));
        let on = link.epoch();
        let stands = || link.up() && link.epoch() == on;
        while alive() && stands() {
            // any answer says it, an error too
            if wait_for(PULL_WAIT, crate::bus::ask(&link, ask.clone(), Bytes::new())).is_some() {
                return stands();
            }
        }
        false
    }

    /// The bus's clock now: the time the server that leads `stream` puts on
    /// what it says of it, the clock that stamps what the stream stores. None
    /// from a server that says no time, before NATS 2.10.
    pub fn stream_clock(&self, stream: &str) -> Result<Option<std::time::SystemTime>, String> {
        let info = self.api(format!("STREAM.INFO.{stream}"), Bytes::new())?;
        Ok(info["ts"].as_str().and_then(utc))
    }

    /// The consumers of `stream`, as the server describes each one (its
    /// `name`, its `config`, its state), every page of them, as one reading
    /// gives them: some can be missing. Who decides on the list takes it whole
    /// ([`JetStream::consumers_whole`]).
    pub fn consumers(&self, stream: &str) -> Result<ConsumerList, String> {
        let listed = pages(|offset| {
            let body = json!({ "offset": offset }).to_string();
            self.api(format!("CONSUMER.LIST.{stream}"), body.into()).map(Some)
        })?;
        Ok(listed.unwrap_or_default())
    }

    /// The consumers of `stream` once none of the names that `matters` is
    /// missing from the list. In a cluster a consumer that elects its leader
    /// does not answer for some seconds: the list is asked for again, for ten
    /// seconds and while `alive`.
    pub fn consumers_whole(
        &self,
        stream: &str,
        matters: &dyn Fn(&str) -> bool,
        alive: &dyn Fn() -> bool,
    ) -> Result<Vec<Value>, Unlisted> {
        let all = whole(stream, matters, alive, || self.consumers(stream).map(Some))?;
        Ok(all.unwrap_or_default())
    }

    /// A subscription that hears the ack of the consumer's delivery after its
    /// delivery number `after`, if that one is of a message never delivered
    /// before, whoever reads the consumer. A server whose ack subjects name a
    /// domain and an account is not heard. An error for ten minutes once the
    /// server refused this user one.
    pub fn first_new_ack(&self, stream: &str, consumer: &str, after: u64) -> Result<Subscription, String> {
        if self.shared().link.acks_refused() {
            return Err("this user may not subscribe to $JS.ACK.>".into());
        }
        self.0.subscribe(&format!("$JS.ACK.{stream}.{consumer}.1.*.{}.*.*", after + 1))
    }

    pub fn delete_consumer(&self, stream: &str, consumer: &str) -> Result<(), String> {
        self.api(format!("CONSUMER.DELETE.{stream}.{consumer}"), Bytes::new())
            .map(|_| ())
    }

    /// [`JetStream::delete_consumer`] of one that may be gone: ok once the
    /// server says that it holds none of this name.
    pub fn remove_consumer(&self, stream: &str, consumer: &str) -> Result<(), String> {
        match self.api_coded(format!("CONSUMER.DELETE.{stream}.{consumer}"), Bytes::new()) {
            Ok(_) | Err((Some(CONSUMER_NOT_FOUND | STREAM_NOT_FOUND), _)) => Ok(()),
            Err((_, what)) => Err(what),
        }
    }

    /// The subjects a durable consumer takes from its stream; none means all.
    pub fn consumer_filters(&self, stream: &str, consumer: &str) -> Result<Vec<String>, String> {
        let info = self.api(format!("CONSUMER.INFO.{stream}.{consumer}"), Bytes::new())?;
        Ok(filters_of(&info["config"]))
    }

    /// The stream sequence up to which a consumer has acked everything
    /// ([`floor_of`]).
    pub fn ack_floor(&self, stream: &str, consumer: &str) -> Result<u64, String> {
        let info = self.api(format!("CONSUMER.INFO.{stream}.{consumer}"), Bytes::new())?;
        Ok(floor_of(&info))
    }

    /// Bind to a durable consumer that must exist. With `filter`, it must also
    /// be the one consuming that subject.
    pub fn pull_durable(
        &self,
        stream: &str,
        durable: &str,
        filter: Option<&str>,
    ) -> Result<Puller, String> {
        let info = self
            .api(format!("CONSUMER.INFO.{stream}.{durable}"), Bytes::new())
            .map_err(|e| format!("provided durable consumer doesn't exist: {e}"))?;
        let filters = filters_of(&info["config"]);
        if let Some(filter) = filter {
            if !filters.is_empty() && filters != [filter] {
                return Err("subjects do not match".into());
            }
        }
        let mut puller = self.puller(stream, durable, None)?;
        puller.filters = filters;
        let count = |field: &str| info[field].as_u64().unwrap_or(0);
        puller.under_way = count("num_waiting") > 0 || count("num_ack_pending") > 0;
        Ok(puller)
    }

    /// A read-only cursor over a stream: a consumer of its own that takes no
    /// acks, so nothing a live consumer does or sees changes. With acks asked
    /// and never given, the server would stop after its default of 1000
    /// pending messages, and a cursor would end there unseen.
    pub fn pull_ephemeral(&self, stream: &str, config: &EphemeralConfig) -> Result<Puller, String> {
        let mut consumer = json!({
            "deliver_policy": "new",
            "ack_policy": "none",
            "replay_policy": "instant",
            "inactive_threshold": config.inactive_threshold.as_nanos() as u64,
        });
        match config.start {
            Start::Tail => {}
            Start::Seq(seq) => {
                consumer["deliver_policy"] = Value::from("by_start_sequence");
                consumer["opt_start_seq"] = Value::from(seq);
            }
        }
        match config.filters {
            [one] => consumer["filter_subject"] = Value::from(*one),
            many => consumer["filter_subjects"] = Value::from(many.to_vec()),
        }
        // what reads an object's parts needs no copy that outlives its server
        if stream.starts_with("OBJ_") {
            consumer["mem_storage"] = Value::from(true);
            consumer["num_replicas"] = Value::from(1);
        }
        let body = json!({ "stream_name": stream, "config": consumer }).to_string();
        let info = self.api(format!("CONSUMER.CREATE.{stream}"), body.into())?;
        keeps_filters("a consumer", &info, config.filters.iter().map(|filter| filter.to_string()).collect())?;
        let name = info["name"]
            .as_str()
            .ok_or("the server named no consumer")?
            .to_string();
        let mut puller = self.puller(stream, &name, Some((stream.to_string(), name.clone())))?;
        puller.pending = info["num_pending"].as_u64().unwrap_or(0);
        puller.starts_at = info["delivered"]["stream_seq"].as_u64().unwrap_or(0) + 1;
        Ok(puller)
    }

    fn puller(
        &self,
        stream: &str,
        consumer: &str,
        owned: Option<(String, String)>,
    ) -> Result<Puller, String> {
        let shared = self.shared();
        let inbox = shared.link.client.new_inbox();
        let sub = wait(sent(shared.link.client.subscribe(format!("{inbox}.*"))))?;
        Ok(Puller {
            next: format!("$JS.API.CONSUMER.MSG.NEXT.{stream}.{consumer}").into(),
            inbox,
            sub: RefCell::new(sub),
            stream: stream.to_string(),
            consumer: consumer.to_string(),
            fault: RefCell::new(None),
            refusal: RefCell::new(None),
            answered: Cell::new(false),
            cut: Cell::new(false),
            asked: Cell::new(Asked { number: 0, at: Moment::now(), left: 0, alone: false, epoch: 0, over: Instant::now() }),
            ended: Cell::new(0),
            open: RefCell::default(),
            link: shared.link.clone(),
            owned,
            pending: 0,
            starts_at: 0,
            left: None,
            filters: Vec::new(),
            followed: None,
            emptied: Cell::new(shared.link.epoch()),
            under_way: false,
            js: self.clone(),
        })
    }

    /// Open a bucket, creating it if it is not there. None if JetStream KV is
    /// unavailable.
    pub fn key_value(&self, config: &KvConfig) -> Option<Kv> {
        self.try_key_value(config).ok()
    }

    /// [`JetStream::key_value`], saying why the bucket cannot be opened: no
    /// JetStream, a permission, a server that does not answer. A bucket that
    /// exists is opened as it is, its limits included.
    pub fn try_key_value(&self, config: &KvConfig) -> Result<Kv, String> {
        let _ = self.add_stream(&kv_stream(config));
        self.open_key_value(&config.bucket)
    }

    /// Change the number `key` holds in the bucket of `config`, none being
    /// 0: what it held before. A count goes on the revision read, and one
    /// that loses is read again once. The bucket is kept in `kept`; it is
    /// made when it is not there, and opened once more when the one kept no
    /// longer answers. All within `within`.
    pub fn number(&self, kept: &mut Option<Kv>, config: &KvConfig, key: &str, change: Number, within: Duration) -> Result<u64, String> {
        let shared = self.shared();
        let (js, link) = (&shared.js, &shared.link);
        let replicas = self.0.replicas();
        let both = async {
            let mut again = false;
            loop {
                let store = match kept.as_ref() {
                    Some(kv) => kv.store.clone(),
                    None => {
                        let store = match js.get_key_value(config.bucket.clone()).await {
                            Ok(store) => store,
                            Err(_) => {
                                let made = kv_stream(config);
                                let ask = format!("$JS.API.STREAM.CREATE.{}", made.name);
                                let reply = crate::bus::ask(link, ask, create_body(&made, replicas).to_string().into()).await;
                                let refused = reply
                                    .map_err(|e| e.to_string())
                                    .and_then(|r| {
                                        answer_of(&r.payload).map_err(|(code, why)| {
                                            say_refused_copies(&made.name, replicas, code, &why);
                                            why
                                        })
                                    });
                                // another instance may have made it
                                let opened = js.get_key_value(config.bucket.clone()).await;
                                opened.map_err(|e| refused.err().unwrap_or_else(|| e.to_string()))?
                            }
                        };
                        *kept = Some(Kv { store: store.clone(), js: js.clone(), link: link.clone() });
                        store
                    }
                };
                match change_number(link, &store, key, change).await {
                    Ok(held) => return Ok(held),
                    Err(e) if again => return Err(e),
                    Err(_) => (*kept, again) = (None, true),
                }
            }
        };
        wait_for(within, both).unwrap_or_else(|| Err(format!("the bucket {} did not answer in {within:?}", config.bucket)))
    }

    /// Open a bucket, creating it with the limits of `config`, or bringing
    /// those of the one that exists to them: its `max_age` and its
    /// `max_bytes`, and nothing else it has. What the operator sets holds
    /// from the next start. A shorter age drops at once what is older, and a
    /// bucket that holds more than its new `max_bytes` takes no write until
    /// it holds less.
    pub fn put_key_value(&self, config: &KvConfig) -> Result<Kv, String> {
        self.put_stream_with(&kv_stream(config), |current| {
            current["max_age"] = json!(config.max_age.as_nanos() as u64);
            current["max_bytes"] = json!(unlimited(config.max_bytes));
        })?;
        self.open_key_value(&config.bucket)
    }

    /// The server's words when it said since `since` that this user may not
    /// read `key` of `bucket`, or write it. Such a request has no answer, as
    /// one to a bus that is away.
    pub fn refuses(&self, bucket: &str, key: &str, since: Instant) -> Option<String> {
        let (api, on) = ("$JS.API", format!("$KV.{bucket}.{key}"));
        let asks = [
            format!("{api}.STREAM.INFO.KV_{bucket}"),
            format!("{api}.STREAM.MSG.GET.KV_{bucket}"),
            format!("{api}.DIRECT.GET.KV_{bucket}.{on}"),
            on,
        ];
        let link = &self.shared().link;
        asks.iter().filter_map(|subject| link.refusal(subject)).find(|(_, at)| *at >= since).map(|(said, _)| said)
    }

    /// Whether the server said since `since` that this user may not open
    /// `bucket`, or make it.
    pub fn refuses_to_open(&self, bucket: &str, since: Instant) -> bool {
        ["INFO", "CREATE"].iter().any(|verb| {
            let refusal = self.shared().link.refusal(&format!("$JS.API.STREAM.{verb}.KV_{bucket}"));
            refusal.is_some_and(|(_, at)| at >= since)
        })
    }

    /// Open a bucket that exists, as it is: an error when there is none. It
    /// makes nothing, so a probe reads a bucket without making it.
    pub fn open_key_value(&self, bucket: &str) -> Result<Kv, String> {
        let store = wait(self.shared().js.get_key_value(bucket.to_string())).map_err(|e| e.to_string())?;
        Ok(Kv { store, js: self.shared().js.clone(), link: self.shared().link.clone() })
    }

    /// Open an object bucket, creating it if it is not there.
    pub fn object_store(&self, bucket: &str) -> Result<Objects, String> {
        let made = self.add_stream(&object_stream(bucket));
        match (wait(self.shared().js.get_object_store(bucket)), made) {
            (Ok(store), _) => Ok(Objects { store, bucket: bucket.to_string(), js: self.clone() }),
            (Err(e), Ok(_)) => Err(e.to_string()),
            (Err(_), Err(why)) => Err(why),
        }
    }
}

/// What [`JetStream::number`] does to the number of a key.
#[derive(Clone, Copy, Debug)]
pub enum Number {
    /// One more, unless it has reached `most`.
    Up { most: u64 },
    /// This one, whatever it held; 0 comes back as what it held.
    Set(u64),
}

async fn change_number(link: &Link, store: &kv::Store, key: &str, change: Number) -> Result<u64, String> {
    let most = match change {
        Number::Set(to) => return store.put(key, to.to_string().into()).await.map(|_| 0).map_err(|e| e.to_string()),
        Number::Up { most } => most,
    };
    let last = last_write(link, store, key).await?;
    // a deleted key holds none, and its marker's revision is written over
    let (held, revision) = match &last {
        Some(entry) if entry.put => {
            (std::str::from_utf8(&entry.value).ok().and_then(|v| v.parse().ok()).unwrap_or(0), entry.revision)
        }
        Some(marker) => (0, marker.revision),
        None => (0, 0),
    };
    if held < most {
        store.update(key, (held + 1).to_string().into(), revision).await.map_err(|e| e.to_string())?;
    }
    Ok(held)
}

/// The body of a request that makes the stream of `config` with `replicas`
/// copies. One copy is the server's default and is not written.
fn create_body(config: &StreamConfig, replicas: u64) -> Value {
    let discard = match config.discard {
        Discard::Old => "old",
        Discard::New => "new",
    };
    let mut body = json!({
        "name": config.name,
        "subjects": config.subjects,
        "max_msgs": config.max_msgs,
        "max_msgs_per_subject": config.max_msgs_per_subject,
        "max_age": config.max_age.as_nanos() as u64,
        "discard": discard,
        "retention": "limits",
        "storage": "file",
    });
    if config.max_bytes != 0 {
        body["max_bytes"] = json!(config.max_bytes);
    }
    if replicas > 1 {
        body["num_replicas"] = json!(replicas);
    }
    if config.allow_rollup {
        body["allow_rollup_hdrs"] = json!(true);
    }
    if config.deny_delete {
        body["deny_delete"] = json!(true);
    }
    // the server refuses a window longer than the age
    let window = match config.max_age {
        age if age.is_zero() => config.duplicate_window,
        age => config.duplicate_window.min(age),
    };
    if !window.is_zero() {
        body["duplicate_window"] = json!(window.as_nanos() as u64);
    }
    body
}

/// The stream behind an object bucket.
fn object_stream(bucket: &str) -> StreamConfig {
    StreamConfig {
        name: format!("OBJ_{bucket}"),
        subjects: vec![format!("$O.{bucket}.C.>"), format!("$O.{bucket}.M.>")],
        discard: Discard::New,
        allow_rollup: true,
        ..Default::default()
    }
}

/// The stream behind a bucket, as the sync client made it.
fn kv_stream(config: &KvConfig) -> StreamConfig {
    StreamConfig {
        name: format!("KV_{}", config.bucket),
        subjects: vec![format!("$KV.{}.>", config.bucket)],
        max_msgs_per_subject: config.history.max(1),
        max_age: config.max_age,
        max_bytes: config.max_bytes,
        discard: Discard::New,
        allow_rollup: true,
        deny_delete: true,
        ..Default::default()
    }
}

/// A limit as the server reads it: -1 for none.
fn unlimited(n: i64) -> i64 {
    if n == 0 {
        -1
    } else {
        n
    }
}

/// The consumer the server just made reads the subjects `asked`: a server
/// before 2.10 leaves several aside, and its consumer reads the whole stream.
fn keeps_filters(consumer: &str, made: &Value, mut asked: Vec<String>) -> Result<(), String> {
    let mut kept = filters_of(&made["config"]);
    kept.sort();
    asked.sort();
    if kept == asked {
        return Ok(());
    }
    Err(format!(
        "{consumer}: the server kept the filters {kept:?}, not {asked:?} (several `.from()` subjects need NATS 2.10 or newer)"
    ))
}

/// A time as a consumer that starts at it takes it, from nanoseconds since
/// 1970: one before 1970 is 1970, which no stream is older than.
fn start_time(nanos: i64) -> String {
    let nanos = u64::try_from(nanos).unwrap_or(0);
    let secs = crate::clock::iso8601_utc(nanos / 1_000_000_000);
    format!("{}.{:09}Z", secs.trim_end_matches('Z'), nanos % 1_000_000_000)
}

/// The subject filters of a consumer's config, however it holds them.
pub fn filters_of(config: &Value) -> Vec<String> {
    match config.get("filter_subjects").and_then(Value::as_array) {
        Some(all) => all
            .iter()
            .filter_map(|x| x.as_str().map(str::to_string))
            .collect(),
        None => config
            .get("filter_subject")
            .and_then(Value::as_str)
            .map(|one| vec![one.to_string()])
            .unwrap_or_default(),
    }
}

// ───────────────────────── key-value ─────────────────────────

/// A JetStream KV bucket. Revisions are stream sequences; `create` and `update`
/// are compare-and-set on them, which is what the singleton lease stands on
/// (ADR-0020).
#[derive(Clone)]
pub struct Kv {
    store: kv::Store,
    /// The context the bucket was opened on: a write with headers of its own
    /// goes out on it ([`Kv::write_with`]).
    js: jetstream::Context,
    /// The connection that this context is on: what is asked goes by it.
    link: Arc<Link>,
}

impl Kv {
    pub fn get(&self, key: &str) -> Result<Option<Bytes>, String> {
        Ok(self.entry(key)?.map(|entry| entry.value))
    }

    /// The value a key holds and its revision, for a compare-and-set on what
    /// was read ([`Kv::update`], [`Kv::delete_if`]), and when the server
    /// stored that revision. A deleted key holds none.
    pub fn entry(&self, key: &str) -> Result<Option<KvEntry>, String> {
        Ok(wait(last_write(&self.link, &self.store, key))?.and_then(KvEntry::of))
    }

    /// What each of `keys` holds, in their order, as [`Kv::entry`] reads one:
    /// several are asked at a time, and the first that cannot be read ends it.
    pub fn entries(&self, keys: &[String]) -> Result<Vec<Option<KvEntry>>, String> {
        /// How many keys the server is asked at a time.
        const AT_ONCE: usize = 32;
        let link = &self.link;
        let asked = futures_util::stream::iter(keys.iter().map(|key| last_write(link, &self.store, key)));
        let read = asked.buffered(AT_ONCE).map_ok(|write| write.and_then(KvEntry::of));
        wait(read.try_collect())
    }

    /// A key's last write, a value or a delete marker, with its revision: what
    /// a compare-and-set of the key expects ([`Kv::update_answered`], 0 when
    /// there is none). A deleted key holds no entry ([`Kv::entry`]), and its
    /// last write is its marker. None when nothing was written under the key,
    /// or the bucket keeps none of its writes.
    pub fn last(&self, key: &str) -> Result<Option<KvRevision>, String> {
        Ok(wait(last_write(&self.link, &self.store, key))?.map(KvRevision::of))
    }

    /// The writes of a key the bucket keeps, oldest first, its delete markers
    /// included: as many as the bucket's history keeps.
    /// Just after a server's return it can lack entries, which the next look
    /// gives.
    pub fn history(&self, key: &str) -> Result<Vec<KvRevision>, String> {
        let collect = async {
            let mut entries = self.store.history(key).await.map_err(|e| e.to_string())?;
            let mut all = Vec::new();
            while let Some(entry) = entries.next().await {
                all.push(KvRevision::of(Written::of(entry.map_err(|e| e.to_string())?)));
            }
            Ok(all)
        };
        wait_for(BARRIER_WAIT, collect).unwrap_or_else(|| Err(format!("timed out reading the history of {key}")))
    }

    /// What the bucket holds, in bytes, and the most it takes, as its stream
    /// reports them now.
    pub fn size(&self) -> Result<KvSize, String> {
        let info = self.info_now()?;
        Ok(KvSize {
            bytes: info["state"]["bytes"].as_u64().unwrap_or(0),
            max_bytes: info["config"]["max_bytes"].as_i64().and_then(|n| u64::try_from(n).ok()).filter(|&n| n > 0),
        })
    }

    /// When the bucket's stream was made, in nanoseconds since the epoch: a
    /// bucket deleted and made again counts its revisions from 1, and this
    /// tells it from the former.
    pub fn made(&self) -> Result<i128, String> {
        Ok(self.made_and_last()?.0)
    }

    /// [`Kv::made`], and the last sequence of the bucket's stream, from one
    /// answer of the server.
    pub fn made_and_last(&self) -> Result<(i128, u64), String> {
        let info = self.info_now()?;
        let last = info["state"]["last_seq"].as_u64().ok_or("the server does not say how far the bucket goes")?;
        let made = info["created"].as_str().and_then(utc).ok_or("the server does not say when the bucket was made")?;
        let since = made.duration_since(std::time::UNIX_EPOCH).unwrap_or_default();
        Ok((since.as_nanos() as i128, last))
    }

    /// The revision of the first write that the bucket holds after
    /// `revision`, asked of its stream now: None when it holds none there.
    pub fn written_after(&self, revision: u64) -> Result<Option<u64>, String> {
        let stream = &self.store.stream.cached_info().config.name;
        let asked = json!({"seq": revision.saturating_add(1), "next_by_subj": format!("{}>", self.store.prefix)});
        Ok(wait(raw_message(&self.link, stream, asked))?.map(|message| message.sequence))
    }

    /// Whether the bucket holds no write at all, asked now.
    pub fn empty(&self) -> Result<bool, String> {
        Ok(self.info_now()?["state"]["bytes"].as_u64() == Some(0))
    }

    /// The stream's info from the server: `status` gives what it was as the
    /// bucket was opened.
    fn info_now(&self) -> Result<Value, String> {
        let asked = format!("$JS.API.STREAM.INFO.{}", self.store.stream.cached_info().config.name);
        let reply = wait(ask(&self.link, asked, Bytes::new())).map_err(|e| e.to_string())?;
        answer_of(&reply.payload).map_err(|(_, what)| what)
    }

    pub fn put(&self, key: &str, value: impl AsRef<[u8]>) -> Result<u64, String> {
        self.put_bytes(key, Bytes::copy_from_slice(value.as_ref()))
    }

    fn put_bytes(&self, key: &str, value: Bytes) -> Result<u64, String> {
        self.handed_over(self.store.put(key, value))
    }

    /// A write that no revision guards, handed over only while the connection
    /// is up ([`once_up`]): one that left late would go over what was written
    /// since. The compare-and-sets need no such wait, a late one is refused.
    fn handed_over<T, E: std::fmt::Display>(&self, write: impl Future<Output = Result<T, E>>) -> Result<T, String> {
        use jetstream::context::{PublishError, PublishErrorKind};
        match wait(once_up(&self.js.client(), write)) {
            Some(written) => written.map_err(|e| e.to_string()),
            None => Err(PublishError::new(PublishErrorKind::TimedOut).to_string()),
        }
    }

    /// [`Kv::put`], with `headers` on the same write, which
    /// [`Kv::last_with`] reads back.
    pub fn put_with(&self, key: &str, value: impl AsRef<[u8]>, headers: &[(&str, &str)]) -> Result<u64, String> {
        let mut sent = HeaderMap::new();
        for (name, value) in headers {
            sent.insert(*name, *value);
        }
        let payload = Bytes::copy_from_slice(value.as_ref());
        let written = async { self.js.publish_with_headers(self.write_subject(key), sent, payload).await?.await };
        self.handed_over(written).map(|ack| ack.sequence)
    }

    /// The value of the key's last write, with its header `name` when it
    /// carries one, as the stream's leader holds it: a direct get may be
    /// answered by a replica that is behind. None when nothing was written
    /// under the key, or its last write is a delete or a purge.
    pub fn last_with(&self, key: &str, name: &str) -> Result<Option<(Bytes, Option<String>)>, String> {
        let stream = &self.store.stream.cached_info().config.name;
        let asked = json!({"last_by_subj": format!("{}{key}", self.store.prefix)});
        let write = wait(raw_message(&self.link, stream, asked))?;
        Ok(write.filter(|write| write.headers.get("KV-Operation").is_none()).map(|write| {
            let header = write.headers.get(name).map(|value| value.as_str().to_string());
            (write.payload, header)
        }))
    }

    /// The subject async-nats writes a key on: the runtime's buckets are
    /// under the default API prefix, with no domain.
    fn write_subject(&self, key: &str) -> String {
        format!("{}{key}", self.store.put_prefix.as_deref().unwrap_or(&self.store.prefix))
    }

    /// Atomic create-if-absent: a deleted key counts as absent. The revision
    /// comes back; a key that exists is an error.
    pub fn create(&self, key: &str, value: impl AsRef<[u8]>) -> Result<u64, String> {
        self.create_bytes(key, Bytes::copy_from_slice(value.as_ref()))
    }

    fn create_bytes(&self, key: &str, value: Bytes) -> Result<u64, String> {
        wait(create(&self.link, &self.store, key, value)).0.map_err(|e| e.error)
    }

    /// [`Kv::create`], saying whether the bus answered when the key was not
    /// written ([`KvUnwritten`]).
    pub fn create_answered(&self, key: &str, value: impl AsRef<[u8]>) -> Result<u64, KvUnwritten> {
        wait(create(&self.link, &self.store, key, Bytes::copy_from_slice(value.as_ref()))).0
    }

    /// Compare-and-set: fails unless `revision` is still the key's latest.
    pub fn update(&self, key: &str, value: impl AsRef<[u8]>, revision: u64) -> Result<u64, String> {
        self.update_bytes(key, Bytes::copy_from_slice(value.as_ref()), revision).map_err(|e| e.error)
    }

    /// [`Kv::update`], saying whether the bus answered when the key was not
    /// written ([`KvUnwritten`]).
    pub fn update_answered(&self, key: &str, value: impl AsRef<[u8]>, revision: u64) -> Result<u64, KvUnwritten> {
        self.update_bytes(key, Bytes::copy_from_slice(value.as_ref()), revision)
    }

    /// [`Kv::update_answered`], whose answer is waited for `within` at most.
    pub fn update_within(&self, key: &str, value: impl AsRef<[u8]>, revision: u64, within: Duration) -> Result<u64, KvUnwritten> {
        self.update_bytes_within(key, Bytes::copy_from_slice(value.as_ref()), revision, within)
    }

    fn update_bytes_within(&self, key: &str, value: Bytes, revision: u64, within: Duration) -> Result<u64, KvUnwritten> {
        match wait_for(within, self.store.update(key, value, revision)) {
            Some(written) => written.map_err(|e| KvUnwritten::of(&e)),
            None => Err(KvUnwritten { error: "timed out".into(), answered: false }),
        }
    }

    fn update_bytes(&self, key: &str, value: Bytes, revision: u64) -> Result<u64, KvUnwritten> {
        wait(self.store.update(key, value, revision)).map_err(|e| KvUnwritten::of(&e))
    }

    pub fn delete(&self, key: &str) -> Result<(), String> {
        self.handed_over(self.store.delete(key))
    }

    /// Compare-and-delete: fails unless `revision` is still the key's latest,
    /// so that a holder never deletes what another one wrote since.
    pub fn delete_if(&self, key: &str, revision: u64) -> Result<(), String> {
        wait(self.store.delete_expect_revision(key, Some(revision))).map_err(|e| e.to_string())
    }

    /// A delete marker, written only over the key's write `expected` names,
    /// its revision, or where the key holds none (0): a compare-and-set, as
    /// [`Kv::update_answered`] makes one, saying whether the bus answered when
    /// it was not written ([`KvUnwritten`]).
    pub fn delete_answered(&self, key: &str, expected: u64) -> Result<(), KvUnwritten> {
        wait(self.store.delete_expect_revision(key, Some(expected))).map_err(|e| KvUnwritten::of(&e))
    }

    /// A write that carries headers of its own, `headers`, which
    /// [`Kv::header_after`] reads back: `value`, or a delete marker for None,
    /// written only over the key's write `expected` names, its revision, or
    /// where the key holds none (0), as [`Kv::update_answered`] and
    /// [`Kv::delete_answered`] write them. Its revision comes back; when it
    /// was not written, whether the bus answered ([`KvUnwritten`]).
    pub fn write_with(&self, key: &str, value: Option<&[u8]>, expected: u64, headers: &[(&str, &str)]) -> Result<u64, KvUnwritten> {
        let subject = self.write_subject(key);
        let mut sent = HeaderMap::new();
        sent.insert("Nats-Expected-Last-Subject-Sequence", expected.to_string().as_str());
        if value.is_none() {
            sent.insert("KV-Operation", "DEL");
        }
        for (name, value) in headers {
            sent.insert(*name, *value);
        }
        let payload = value.map(Bytes::copy_from_slice).unwrap_or_default();
        let written = async { self.js.publish_with_headers(subject, sent, payload).await?.await };
        wait(written)
            .map(|ack| ack.sequence)
            .map_err(|e| KvUnwritten { error: e.to_string(), answered: publish_answered(&e) })
    }

    /// The key's first write after `revision` (0: its first write): its
    /// revision, and the value of its header `name` when it carries one
    /// ([`Kv::write_with`]). None when the bucket keeps no write of the key
    /// after `revision`.
    pub fn header_after(&self, key: &str, revision: u64, name: &str) -> Result<Option<(u64, Option<String>)>, String> {
        let stream = &self.store.stream.cached_info().config.name;
        let asked = json!({"seq": revision + 1, "next_by_subj": format!("{}{key}", self.store.prefix)});
        let write = wait(raw_message(&self.link, stream, asked))?;
        Ok(write.map(|write| (write.sequence, write.headers.get(name).map(|value| value.as_str().to_string()))))
    }

    /// Send one write, as [`Kv::create`], [`Kv::update`], [`Kv::put`],
    /// [`Kv::delete`] or [`Kv::delete_if`] makes it, with `value` for those
    /// that write one, and return at once: writes sent one after the other are
    /// on the bus together, and none waits for another. `then` gets the
    /// outcome when it comes, the revision written (0 for a delete) or the
    /// error, within the write's own timeout, and the time the write that made
    /// it went out: the server stored it later. A create over a deleted key
    /// takes three steps, and that time is the last one's. `then` runs on the
    /// bus's runtime and must not block: hand the outcome to a channel.
    pub fn send(&self, value: &[u8], write: KvWrite, then: impl FnOnce(Result<u64, String>, Instant) + Send + 'static) {
        let (link, store, value) = (self.link.clone(), self.store.clone(), Bytes::copy_from_slice(value));
        runtime().spawn(async move {
            let sent = Instant::now();
            let (outcome, sent) = match write {
                KvWrite::Create(key) => {
                    let (outcome, sent) = create(&link, &store, &key, value).await;
                    (outcome.map_err(|e| e.error), sent)
                }
                KvWrite::Update(key, revision) => (store.update(key, value, revision).await.map_err(|e| e.to_string()), sent),
                KvWrite::Put(key) => (store.put(key, value).await.map_err(|e| e.to_string()), sent),
                KvWrite::Delete(key) => (store.delete(key).await.map(|()| 0).map_err(|e| e.to_string()), sent),
                KvWrite::DeleteIf(key, revision) => (
                    store.delete_expect_revision(key, Some(revision)).await.map(|()| 0).map_err(|e| e.to_string()),
                    sent,
                ),
            };
            then(outcome, sent);
        });
    }

    /// How long the bucket keeps a value that is not written again: its
    /// stream's `max_age`, as the server reported it when the bucket opened.
    pub fn max_age(&self) -> Duration {
        wait(self.store.status()).map(|status| status.max_age()).unwrap_or_default()
    }

    /// Every change to the keys under `prefix.`, starting with their current
    /// values: one consumer, for as long as the watch lives.
    pub fn watch_under(&self, prefix: &str) -> Result<KvWatch, String> {
        let watch = wait(self.store.watch_with_history(format!("{prefix}.>"))).map_err(|e| e.to_string())?;
        Ok(KvWatch { watch })
    }

    /// The keys that hold a value now. Just after a server's return the listing
    /// can lack one, which the next look gives.
    pub fn keys(&self) -> Result<Vec<String>, String> {
        let collect = async {
            let mut keys = self.store.keys().await.map_err(|e| e.to_string())?;
            let mut all = Vec::new();
            while let Some(key) = keys.next().await {
                all.push(key.map_err(|e| e.to_string())?);
            }
            Ok(all)
        };
        wait_for(BARRIER_WAIT, collect).unwrap_or_else(|| Err("timed out listing keys".into()))
    }

    /// Every change to the bucket, starting with its current keys. Just after a
    /// server's return it can lack one, which the next watch gives.
    pub fn watch_all(&self) -> Result<KvWatch, String> {
        let watch = wait(self.store.watch_with_history(">")).map_err(|e| e.to_string())?;
        Ok(KvWatch { watch })
    }
}

/// A time as the server writes it, RFC 3339 in UTC, `2026-12-04T12:11:01.79Z`.
fn utc(text: &str) -> Option<std::time::SystemTime> {
    let (date, time) = text.strip_suffix('Z')?.split_once('T')?;
    let mut ymd = date.splitn(3, '-').map(|n| n.parse::<i64>().ok());
    let (year, month, day) = (ymd.next()??, ymd.next()??, ymd.next()??);
    let (hms, fraction) = time.split_once('.').unwrap_or((time, ""));
    let mut hms = hms.splitn(3, ':').map(|n| n.parse::<u64>().ok());
    let (hour, minute, second) = (hms.next()??, hms.next()??, hms.next()??);
    if !(1..=12).contains(&month) || !(1..=31).contains(&day) || hour > 23 || minute > 59 || second > 60 {
        return None;
    }
    if !fraction.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    // the days since 1970-01-01 of a date of the Gregorian calendar
    let year = if month <= 2 { year - 1 } else { year };
    let era = year.div_euclid(400);
    let of_era = year - era * 400;
    let of_year = (153 * ((month + 9) % 12) + 2) / 5 + day - 1;
    let days = u64::try_from(era * 146_097 + of_era * 365 + of_era / 4 - of_era / 100 + of_year - 719_468).ok()?;
    let nanos = format!("{fraction:0<9}")[..9].parse::<u32>().ok()?;
    Some(std::time::UNIX_EPOCH + Duration::new(days * 86_400 + hour * 3_600 + minute * 60 + second, nanos))
}

/// How long before the server answered `info` the time `at` was, one of those
/// the answer holds. None without it, or without the time of the answer.
pub(crate) fn age(info: &Value, at: &Value) -> Option<Duration> {
    let at = utc(at.as_str()?)?;
    Some(utc(info["ts"].as_str()?)?.duration_since(at).unwrap_or_default())
}

/// How far the time `at` is after `info`'s answer, on the server's clock.
/// None when it is not.
pub(crate) fn ahead(info: &Value, at: &Value) -> Option<Duration> {
    utc(at.as_str()?)?.duration_since(utc(info["ts"].as_str()?)?).ok()
}

/// A time the server stamped, in nanoseconds since the epoch.
fn at_nanos(nanos: i128) -> std::time::SystemTime {
    std::time::UNIX_EPOCH + Duration::from_nanos(nanos.clamp(0, i128::from(u64::MAX)) as u64)
}

/// A write of a key that did not come back written ([`Kv::create_answered`],
/// [`Kv::update_answered`]).
#[derive(Clone, Debug)]
pub struct KvUnwritten {
    /// Why, in the words [`Kv::create`] and [`Kv::update`] use.
    pub error: String,
    /// The bus answered, and did not store the write: it refused it, or the
    /// write never left. False when what became of the write is not known:
    /// no answer came, within the write's timeout or before its connection
    /// dropped, and the bus may have stored it, or may store it still,
    /// later, whatever the key holds now.
    pub answered: bool,
}

impl KvUnwritten {
    fn of(error: &kv::UpdateError) -> KvUnwritten {
        KvUnwritten { error: error.to_string(), answered: kv_answered(error) }
    }
}

/// Whether the bus answered a compare-and-set of a key it did not store
/// ([`KvUnwritten::answered`]).
fn kv_answered(error: &kv::UpdateError) -> bool {
    match error.kind() {
        kv::UpdateErrorKind::InvalidKey | kv::UpdateErrorKind::WrongLastRevision => true,
        kv::UpdateErrorKind::TimedOut => false,
        kv::UpdateErrorKind::Other => std::error::Error::source(error)
            .and_then(|source| source.downcast_ref::<jetstream::context::PublishError>())
            .is_some_and(publish_answered),
    }
}

/// Whether a publish to a stream that failed was answered, or never left:
/// either way the stream does not store it later. A publish whose answer
/// did not come, or came unreadable, may be stored still.
fn publish_answered(error: &jetstream::context::PublishError) -> bool {
    use jetstream::context::PublishErrorKind;
    match error.kind() {
        PublishErrorKind::TimedOut | PublishErrorKind::BrokenPipe => false,
        PublishErrorKind::StreamNotFound
        | PublishErrorKind::WrongLastMessageId
        | PublishErrorKind::WrongLastSequence
        | PublishErrorKind::MaxAckPending
        | PublishErrorKind::MaxPayloadExceeded => true,
        // the stream's own refusal, as it answered it
        PublishErrorKind::Other => {
            std::error::Error::source(error).is_some_and(|source| source.is::<jetstream::Error>())
        }
    }
}

/// Create-if-absent in async-nats's three steps, its errors too, and the time
/// the write that stored the value went out. First an update on revision 0,
/// which a key that holds nothing takes. Else the key's entry: a delete
/// marker, and an update on the marker's revision takes the key; a value, and
/// the key exists. What became of the create is known when the bus answered
/// each write it made: a first one that was not answered may have been
/// stored, the value read since or before it, and when the entry cannot be
/// read, nothing is known of the first.
async fn create(
    link: &Link,
    store: &kv::Store,
    key: &str,
    value: Bytes,
) -> (Result<u64, KvUnwritten>, Instant) {
    let sent = Instant::now();
    let first = match store.update(key, value.clone(), 0).await {
        Ok(revision) => return (Ok(revision), sent),
        Err(e) => e,
    };
    let outcome = match last_write(link, store, key).await {
        Ok(Some(entry)) if !entry.put => {
            let sent = Instant::now();
            let stored = store.update(key, value, entry.revision).await;
            let answered = kv_answered(&first);
            return (
                stored.map_err(|e| KvUnwritten {
                    answered: answered && kv_answered(&e),
                    error: kv::CreateError::from(e).to_string(),
                }),
                sent,
            );
        }
        // with the revision the key is at, as a refused update says it
        Ok(Some(entry)) => Err(KvUnwritten {
            error: format!("{}: wrong last sequence: {}", kv::CreateError::new(kv::CreateErrorKind::AlreadyExists), entry.revision),
            answered: kv_answered(&first),
        }),
        Ok(None) => Err(KvUnwritten { answered: kv_answered(&first), error: kv::CreateError::from(first).to_string() }),
        Err(why) => {
            let unread = kv::CreateError::new(kv::CreateErrorKind::Other);
            Err(KvUnwritten { error: format!("{unread}: {why}"), answered: false })
        }
    };
    (outcome, sent)
}

pub struct KvWatch {
    watch: kv::Watch,
}

impl KvWatch {
    /// The next key that changed, `None` if nothing did within `within`, an
    /// error when the watch has ended and must be opened again.
    pub fn next_timeout(&mut self, within: Duration) -> Result<Option<String>, String> {
        match wait_for(within, self.watch.next()) {
            None => Ok(None),
            Some(Some(Ok(entry))) => Ok(Some(entry.key)),
            Some(Some(Err(e))) => Err(e.to_string()),
            Some(None) => Err("the watch ended".into()),
        }
    }

    /// The next change, as [`KvWatch::next_timeout`], with what it did.
    pub fn next_change(&mut self, within: Duration) -> Result<Option<KvChange>, String> {
        match wait_for(within, self.watch.next()) {
            None => Ok(None),
            Some(Some(Ok(entry))) => {
                let now = std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .map_or(0, |since| since.as_nanos() as i128);
                let age = (now - entry.created.unix_timestamp_nanos()).clamp(0, i128::from(u64::MAX));
                Ok(Some(KvChange {
                    put: entry.operation == kv::Operation::Put,
                    pending: entry.delta,
                    revision: entry.revision,
                    age: Duration::from_nanos(age as u64),
                    key: entry.key,
                    value: entry.value.to_vec(),
                }))
            }
            Some(Some(Err(e))) => Err(e.to_string()),
            Some(None) => Err("the watch ended".into()),
        }
    }
}

/// One change a watch saw.
pub struct KvChange {
    pub key: String,
    /// A value was written; false for a delete or a purge.
    pub put: bool,
    /// What the watch still had to deliver behind this change when it came:
    /// 0 once it has caught up with the bucket.
    pub pending: u64,
    /// Its revision, as [`Kv::last`] gives it.
    pub revision: u64,
    /// How long ago the server stored it, by this host's clock: zero when the
    /// server's clock is ahead. A watch that opens delivers the keys already
    /// there, each written some time before.
    pub age: Duration,
    /// What was written; empty for a delete or a purge.
    pub value: Vec<u8>,
}

/// A write of a key, for [`Kv::send`].
#[derive(Clone, Debug)]
pub enum KvWrite {
    /// [`Kv::create`].
    Create(String),
    /// [`Kv::update`], on a revision.
    Update(String, u64),
    /// [`Kv::put`].
    Put(String),
    /// [`Kv::delete`].
    Delete(String),
    /// [`Kv::delete_if`], on a revision.
    DeleteIf(String, u64),
}

// ───────────────────────── objects ─────────────────────────

/// An object of a bucket, as [`Objects::held`] describes it.
#[derive(Clone, Debug, Default)]
pub struct ObjectEntry {
    pub name: String,
    pub metadata: HashMap<String, String>,
    /// When it was stored, in nanoseconds since 1970 on the clock of who
    /// stored it.
    pub stored: Option<i64>,
}

/// What [`Objects::purge_unnamed`] took away.
#[derive(Debug, Default, PartialEq)]
pub struct Purged {
    pub objects: u64,
    pub bytes: u64,
    /// Why it ended before all were looked at.
    pub stopped: Option<String>,
}

/// A JetStream object bucket.
#[derive(Clone)]
pub struct Objects {
    store: object_store::ObjectStore,
    bucket: String,
    js: JetStream,
}

/// The size of the parts an object is stored in, the NATS client's own.
const PART: usize = 128 * 1024;

/// How many parts of an object wait for the bus's answer at most: 2 MB.
const PARTS_IN_FLIGHT: usize = 16;

/// How many parts may wait for their answer from now on, after one that was
/// answered `took` after it was sent, the `quickest` of this object so far
/// included: one more while the parts do not queue, half once they do.
///
/// The parts go on the one connection that also carries the renewals of the
/// leases, the emits and the acks, and each of those waits behind the parts on
/// their way. On a thin link 2 MB would hold it longer than a lease lives, so
/// the number follows the link. A part that took 100 ms or less held nothing
/// up.
pub(crate) fn in_flight(now: usize, took: Duration, quickest: Duration) -> usize {
    if took <= Duration::from_millis(100) || took < quickest.saturating_mul(3) / 2 {
        (now + 1).min(PARTS_IN_FLIGHT)
    } else {
        (now / 2).max(1)
    }
}

/// From this many reads in a row that could not be made part by part, a
/// bucket is read all at once: one lost answer says nothing of a permission.
const UNREAD_BY_PARTS: u32 = 2;

/// How long a read of a bucket waits for the next part of its answer.
const NO_PROGRESS: Duration = Duration::from_secs(10);

/// Why an object's bytes were not read.
#[derive(Debug, PartialEq, Eq)]
pub enum Unread {
    /// The bucket describes the object in `chunks` parts and holds `held` of
    /// them: its bytes are gone, and no later read gives them.
    Gone { held: u64, chunks: u64 },
    /// The bucket gives bytes that are not those that were stored, or that
    /// their reader takes for nothing it stores: no later read gives others.
    Damaged(String),
    /// The bus did not answer, or answered with an error.
    Failed(String),
}

impl Unread {
    /// No later read gives the bytes.
    pub fn for_good(&self) -> bool {
        !matches!(self, Unread::Failed(_))
    }
}

impl std::fmt::Display for Unread {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Unread::Gone { held, chunks } => write!(f, "its bytes are gone: the bucket holds {held} of its {chunks} parts"),
            Unread::Damaged(why) => write!(f, "its bytes are damaged: {why}"),
            Unread::Failed(why) => write!(f, "{why}"),
        }
    }
}

impl Objects {
    pub fn put(&self, name: &str, bytes: &[u8]) -> Result<(), String> {
        self.put_with(name, bytes, &[])
    }

    /// Store an object with `metadata`, which [`Objects::held`] reads back
    /// with its name, without its bytes.
    ///
    /// The bytes and their description are stored as the NATS client's own
    /// `put` stores them, and read by it. That one waits for the bus's answer
    /// after each part, a round trip every 128 KB: here up to
    /// `PARTS_IN_FLIGHT` parts go before one is answered, as many as the link
    /// takes ([`in_flight`]). The description is written once the bus has
    /// answered for all of them.
    pub fn put_with(&self, name: &str, bytes: &[u8], metadata: &[(&str, &str)]) -> Result<(), String> {
        let former = self.info(name).ok().flatten();
        let mut nuid = [0; 16];
        getrandom::getrandom(&mut nuid).map_err(|e| e.to_string())?;
        let info = object_store::ObjectInfo {
            name: name.to_string(),
            description: None,
            metadata: metadata.iter().map(|(k, v)| (k.to_string(), v.to_string())).collect(),
            headers: None,
            options: Some(object_store::ObjectOptions { link: None, max_chunk_size: Some(PART) }),
            bucket: self.bucket.clone(),
            nuid: format!("{:032x}", u128::from_ne_bytes(nuid)),
            size: bytes.len(),
            chunks: bytes.len().div_ceil(PART),
            modified: Some(async_nats::datetime::now()),
            digest: Some(format!("SHA-256={}", base64_url(digest::digest(&digest::SHA256, bytes).as_ref()))),
            deleted: false,
        };
        if let Err(e) = self.put_parts(&self.chunks_of(&info), bytes) {
            // nothing names them; a bus that is away is not waited for long
            let brief = self.js.ending_when(|waited| waited >= Duration::from_secs(2));
            let _ = self.purge_by(&brief, &self.chunks_of(&info));
            return Err(e);
        }
        let record = serde_json::to_vec(&info).map_err(|e| e.to_string())?;
        let subject = format!("$O.{}.M.{}", self.bucket, base64_url(name.as_bytes()));
        let mut rollup = HeaderMap::new();
        rollup.insert("Nats-Rollup", "sub");
        let js = &self.js.shared().js;
        wait(async { js.publish_with_headers(subject, rollup, record.into()).await?.await }).map_err(|e| e.to_string())?;
        match former {
            Some(former) => self.purge(&self.chunks_of(&former)),
            None => Ok(()),
        }
    }

    /// Publish an object's bytes on `subject`, in their order, and see the bus
    /// answer for each part.
    fn put_parts(&self, subject: &str, bytes: &[u8]) -> Result<(), String> {
        let js = &self.js.shared().js;
        let subject = Subject::from(subject);
        let link = &self.js.shared().link;
        wait(async {
            let mut parts = bytes.chunks(PART).peekable();
            let mut unanswered = std::collections::VecDeque::with_capacity(PARTS_IN_FLIGHT);
            loop {
                while parts.peek().is_some() {
                    let place = match unanswered.is_empty() {
                        true => link.parts.place().await,
                        false => match link.parts.try_place() {
                            Some(place) => place,
                            None => break,
                        },
                    };
                    let Some(part) = parts.next() else { break };
                    let at = Instant::now();
                    let sent = js.publish(subject.clone(), Bytes::copy_from_slice(part)).await;
                    unanswered.push_back((at, part.len(), place, sent.map_err(|e| e.to_string())?));
                }
                let Some((at, length, place, answer)) = unanswered.pop_front() else { return Ok(()) };
                if let Err(e) = answer.await {
                    // the parts behind it first: one stored after the purge
                    // that follows would stay. Together, so that a bus that
                    // is away is waited for once, not once a part.
                    join_all(unanswered.into_iter().map(|(.., behind)| std::future::IntoFuture::into_future(behind))).await;
                    return Err(e.to_string());
                }
                place.back(at.elapsed(), length == PART, link.epoch());
            }
        })
    }

    /// The objects whose name `of` takes, each with the metadata it was stored
    /// with ([`Objects::put_with`]): their descriptions are read, none of their
    /// bytes. The bucket's leader names them. A listing is served by any copy of
    /// the bucket, and one whose server has just come back lacks some, for good
    /// to who decides on an absence. An error when a copy does not give one that
    /// the leader named.
    pub fn held(&self, of: impl Fn(&str) -> bool) -> Result<Vec<ObjectEntry>, String> {
        let prefix = format!("$O.{}.M.", self.bucket);
        let mut held = Vec::new();
        for subject in self.js.subjects_held(&format!("OBJ_{}", self.bucket), &format!("{prefix}*"))? {
            let Some(name) = subject.strip_prefix(&prefix).and_then(from_base64_url).filter(|name| of(name)) else { continue };
            let info = self.info(&name).map_err(|e| format!("{name}: {e}"))?;
            let info = info.ok_or_else(|| format!("{name}: object info not found"))?;
            // the NATS client's own delete leaves a description, marked
            if !info.deleted {
                let stored = info.modified.and_then(|at| i64::try_from(at.unix_timestamp_nanos()).ok());
                held.push(ObjectEntry { name, metadata: info.metadata, stored });
            }
        }
        Ok(held)
    }

    /// Delete the object `name`, its description then its bytes. The NATS
    /// client's own delete keeps a description marked deleted for ever,
    /// which every listing reads: this leaves nothing. Stopped between the
    /// two, it leaves bytes that nothing names, never an object without them.
    pub fn delete(&self, name: &str) -> Result<(), String> {
        let info = self.info(name)?.ok_or("object info not found")?;
        self.purge(&format!("$O.{}.M.{}", self.bucket, base64_url(name.as_bytes())))?;
        self.purge(&self.chunks_of(&info))
    }

    /// Purge the parts that no description names, the last of which the bus
    /// stored more than `older_than` ago: a write or a delete that stopped
    /// half-way leaves such. `older_than` is longer than any write lasts.
    ///
    /// An error when what is named cannot be told: nothing is purged then. A
    /// failure after that ends the look and is in [`Purged::stopped`].
    pub fn purge_unnamed(&self, older_than: Duration) -> Result<Purged, String> {
        let stream = format!("OBJ_{}", self.bucket);
        let parts = format!("$O.{}.C.", self.bucket);
        // the parts before the descriptions: one written meanwhile is read
        let mut unnamed = self.js.subject_counts(&stream, &format!("{parts}*"))?;
        let mut purged = Purged::default();
        if unnamed.is_empty() {
            return Ok(purged);
        }
        for subject in self.js.subjects_held(&stream, &format!("$O.{}.M.*", self.bucket))? {
            // of the leader, as a copy that is behind names former parts
            // one deleted since the listing names nothing
            let Some(held) = self.last_held(&subject)? else { continue };
            let nuid = (|| {
                let record = from_base64_url(&held["data"].as_str()?.replace('+', "-").replace('/', "_"))?;
                serde_json::from_str::<Value>(&record).ok()?["nuid"].as_str().map(str::to_string)
            })();
            let Some(nuid) = nuid else { return Err(format!("the description on {subject} cannot be read")) };
            unnamed.remove(&format!("{parts}{nuid}"));
        }
        // the server's time, taken before the parts are asked for theirs
        let now = self.js.api(format!("STREAM.INFO.{stream}"), Bytes::new())?;
        for (subject, count) in unnamed {
            match self.purge_if_older(&subject, count, &now, older_than) {
                Ok(Some(bytes)) => {
                    purged.objects += 1;
                    purged.bytes += bytes;
                }
                Ok(None) => {}
                Err(why) => {
                    purged.stopped = Some(why);
                    break;
                }
            }
        }
        Ok(purged)
    }

    /// Purge `subject`, of `count` parts, if its last one was stored more than
    /// `older_than` before the server answered `now`: the bytes it held.
    fn purge_if_older(&self, subject: &str, count: u64, now: &Value, older_than: Duration) -> Result<Option<u64>, String> {
        let Some(last) = self.last_held(subject)? else { return Ok(None) };
        let old = age(now, &last["time"]).ok_or_else(|| format!("the server does not say when it stored {subject}"))?;
        if old <= older_than {
            return Ok(None);
        }
        // every part but the last is as long as the first
        let first = self.js.next_message(&format!("OBJ_{}", self.bucket), subject, 1)?;
        let Some(first) = first else { return Ok(None) };
        let bytes = count.saturating_sub(1) * decoded_len(&first.payload) + decoded_len(last["data"].as_str().unwrap_or_default());
        self.purge(subject)?;
        Ok(Some(bytes))
    }

    /// The last message of `subject` in the bucket's stream, as its leader
    /// gives it. None when it holds none.
    fn last_held(&self, subject: &str) -> Result<Option<Value>, String> {
        let body = json!({"last_by_subj": subject}).to_string();
        match self.js.api_coded(format!("STREAM.MSG.GET.OBJ_{}", self.bucket), body.into()) {
            Ok(mut reply) => Ok(Some(reply["message"].take())),
            Err((Some(MESSAGE_NOT_FOUND), _)) => Ok(None),
            Err((_, what)) => Err(what),
        }
    }

    fn purge(&self, subject: &str) -> Result<(), String> {
        self.purge_by(&self.js, subject)
    }

    fn purge_by(&self, js: &JetStream, subject: &str) -> Result<(), String> {
        js.api(format!("STREAM.PURGE.OBJ_{}", self.bucket), json!({"filter": subject}).to_string().into())
            .map(|_| ())
    }

    /// The description of the object `name`, as the client's `info` reads it:
    /// the last message of its subject, asked of the stream's leader by
    /// [`ask`]. None when there is none.
    fn info(&self, name: &str) -> Result<Option<object_store::ObjectInfo>, String> {
        if name.is_empty() {
            return Err("an object has a name".into());
        }
        let asked = json!({"last_by_subj": format!("$O.{}.M.{}", self.bucket, base64_url(name.as_bytes()))});
        let Some(held) = wait(raw_message(&self.js.shared().link, &format!("OBJ_{}", self.bucket), asked))? else { return Ok(None) };
        serde_json::from_slice(&held.payload).map(Some).map_err(|e| format!("its description cannot be read: {e}"))
    }

    /// The subject an object's bytes are stored under.
    fn chunks_of(&self, info: &object_store::ObjectInfo) -> String {
        format!("$O.{}.C.{}", self.bucket, info.nuid)
    }

    /// The object's bytes, or `None` if there is no such object. An object
    /// whose bytes are gone is told from a bus that does not answer: the
    /// description says in how many parts they are, and the stream how many
    /// of them it holds. So is one whose bytes have another digest than the
    /// one described.
    pub fn get(&self, name: &str) -> Result<Option<Vec<u8>>, Unread> {
        let failed = |why: String| Unread::Failed(why);
        let info = match self.info(name).map_err(failed)? {
            Some(info) if !info.deleted => info,
            _ => return Ok(None),
        };
        let subject = self.chunks_of(&info);
        let counts = self.js.subject_counts(&format!("OBJ_{}", self.bucket), &subject).map_err(failed)?;
        let held = counts.get(&subject).copied().unwrap_or(0);
        let chunks = info.chunks as u64;
        // unless it was stored again since it was described: its bytes are others
        let nuid = info.nuid.clone();
        let for_good = |unread: Unread| match self.info(name) {
            Ok(Some(now)) if now.nuid == nuid => unread,
            Ok(_) => failed("it was stored again as it was read".into()),
            Err(e) => failed(e),
        };
        if held < chunks {
            return Err(for_good(Unread::Gone { held, chunks }));
        }
        // how many reads in a row of this bucket could not be made part by part
        let plain = &self.js.shared().link.parts.plain;
        let plain = || plain.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        if plain().get(&self.bucket).is_none_or(|&unread| unread < UNREAD_BY_PARTS) {
            if let Some(bytes) = self.read_parts(&info).map_err(failed)? {
                plain().remove(&self.bucket);
                let digest = format!("SHA-256={}", base64_url(digest::digest(&digest::SHA256, &bytes).as_ref()));
                if bytes.len() != info.size || info.digest.as_ref() != Some(&digest) {
                    return Err(for_good(Unread::Damaged("they are not the bytes that were described".into())));
                }
                return Ok(Some(bytes));
            }
        }
        let read = self.get_by_the_client(name, &for_good);
        let unread = read.is_ok().then(|| {
            let mut plain = plain();
            let unread = plain.entry(self.bucket.clone()).or_default();
            *unread = unread.saturating_add(1);
            *unread
        });
        if unread == Some(UNREAD_BY_PARTS) {
            eprintln!(
                "[bus] {bucket}: its objects are read all at once, which holds a thin link; to read them a few parts \
                 at a time, allow $JS.API.CONSUMER.CREATE.OBJ_{bucket} and $JS.API.CONSUMER.MSG.NEXT.OBJ_{bucket}.*",
                bucket = self.bucket
            );
        }
        read
    }

    /// The parts of the object that `info` describes, asked for one a request,
    /// as many requests at once as the connection's [`Window`] has places.
    /// None when the bus does not give them this way: no consumer is made, or
    /// the first part does not come.
    fn read_parts(&self, info: &object_store::ObjectInfo) -> Result<Option<Vec<u8>>, String> {
        let link = &self.js.shared().link;
        let mut bytes = Vec::with_capacity(info.size);
        if info.chunks == 0 {
            return Ok(Some(bytes));
        }
        let subject = self.chunks_of(info);
        let config = EphemeralConfig { filters: &[&subject], start: Start::Seq(1), inactive_threshold: 3 * NO_PROGRESS };
        let Ok(mut consumer) = self.js.pull_ephemeral(&format!("OBJ_{}", self.bucket), &config) else { return Ok(None) };
        let request = Bytes::from(format!("{{\"batch\":1,\"expires\":{}}}", NO_PROGRESS.as_nanos()));
        let mut sub = consumer.sub.borrow_mut();
        let read = wait(async {
            let mut asked = std::collections::VecDeque::with_capacity(PARTS_IN_FLIGHT);
            let (mut sent, mut came) = (0, 0);
            while came < info.chunks {
                while sent < info.chunks {
                    let place = match asked.is_empty() {
                        true => link.parts.place().await,
                        false => match link.parts.try_place() {
                            Some(place) => place,
                            None => break,
                        },
                    };
                    let reply = format!("{}.{sent}", consumer.inbox);
                    let at = Instant::now();
                    link.client.publish_with_reply(consumer.next.clone(), reply, request.clone()).await.map_err(|e| e.to_string())?;
                    asked.push_back((at, place));
                    sent += 1;
                }
                let part = match in_time(sub.next()).await {
                    // a status says that the request ends without a part
                    Ok(Some(part)) if part.status.is_none() => part,
                    _ if came == 0 => return Ok(None),
                    Ok(_) => return Err("the bus gave no more parts".into()),
                    Err(e) => return Err(e),
                };
                // the consumer's own count of what it gave: a part that was
                // lost on the way is not taken for bytes that are damaged
                let number = part.reply.as_deref().and_then(parse_ack_subject).map(|given| given.number);
                came += 1;
                if number != Some(came as u64) {
                    return Err("a part of the object went missing on the way".into());
                }
                bytes.extend_from_slice(&part.payload);
                if let Some((at, place)) = asked.pop_front() {
                    place.back(at.elapsed(), part.payload.len() == PART, link.epoch());
                }
            }
            Ok(Some(bytes))
        });
        drop(sub);
        if !matches!(read, Ok(Some(_))) {
            // a bus that gave no part is not waited for again, to delete the
            // consumer: the server does, once it is left
            consumer.owned = None;
        }
        read
    }

    /// The object's bytes as the NATS client reads them: through a consumer
    /// that sends them without being asked, 2 MB ahead.
    fn get_by_the_client(&self, name: &str, for_good: &dyn Fn(Unread) -> Unread) -> Result<Option<Vec<u8>>, Unread> {
        use object_store::GetErrorKind;
        use tokio::io::AsyncReadExt;
        let failed = |why: String| Unread::Failed(why);
        let mut object = match wait(self.store.get(name)) {
            Ok(object) => object,
            Err(e) if e.kind() == GetErrorKind::NotFound => return Ok(None),
            Err(e) => return Err(failed(e.to_string())),
        };
        let mut bytes = Vec::with_capacity(object.info.size);
        loop {
            match wait(in_time(object.read_buf(&mut bytes))).map_err(failed)? {
                Ok(0) => return Ok(Some(bytes)),
                Ok(_) => {}
                // the client's word for a digest that is not the one described
                Err(e) if e.kind() == std::io::ErrorKind::InvalidData => return Err(for_good(Unread::Damaged(e.to_string()))),
                Err(e) => return Err(failed(e.to_string())),
            }
        }
    }
}

/// `next`, the next part of an answer that comes in several, within
/// [`NO_PROGRESS`].
async fn in_time<F: Future>(next: F) -> Result<F::Output, String> {
    timeout(NO_PROGRESS, next).await.map_err(|_| format!("no answer from the bus in {} s", NO_PROGRESS.as_secs()))
}

/// How many bytes the server's base64 of a message's payload holds.
fn decoded_len(data: &str) -> u64 {
    data.trim_end_matches('=').len() as u64 * 3 / 4
}

const BASE64_URL: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";

/// Base64 with the URL alphabet, padded: how a bucket writes an object's
/// name in the subject of its description.
fn base64_url(bytes: &[u8]) -> String {
    base64_with(BASE64_URL, bytes)
}

/// The name that [`base64_url`] writes as `token`; None when it writes none so.
fn from_base64_url(token: &str) -> Option<String> {
    let mut name = Vec::with_capacity(token.len());
    let (mut bits, mut held) = (0u32, 0);
    for c in token.trim_end_matches('=').bytes() {
        bits = bits << 6 | BASE64_URL.iter().position(|&digit| digit == c)? as u32;
        held += 6;
        if held >= 8 {
            held -= 8;
            name.push((bits >> held) as u8);
        }
    }
    String::from_utf8(name).ok()
}

/// The bytes that the server writes as `text`, in padded base64; None for what
/// is not.
fn from_base64(text: &str) -> Option<Vec<u8>> {
    let mut bytes = Vec::with_capacity(text.len() / 4 * 3);
    let (mut bits, mut held) = (0u32, 0);
    for c in text.trim_end_matches('=').bytes() {
        let digit = match c {
            b'A'..=b'Z' => c - b'A',
            b'a'..=b'z' => c - b'a' + 26,
            b'0'..=b'9' => c - b'0' + 52,
            b'+' => 62,
            b'/' => 63,
            _ => return None,
        };
        bits = bits << 6 | u32::from(digit);
        held += 6;
        if held >= 8 {
            held -= 8;
            bytes.push((bits >> held) as u8);
        }
    }
    Some(bytes)
}

/// Base64, padded: how a dead letter holds bytes that are not text.
pub(crate) fn base64(bytes: &[u8]) -> String {
    base64_with(b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/", bytes)
}

fn base64_with(alphabet: &[u8; 64], bytes: &[u8]) -> String {
    let mut text = String::with_capacity(bytes.len().div_ceil(3) * 4);
    for three in bytes.chunks(3) {
        let bits = (0..3).fold(0u32, |bits, i| bits << 8 | u32::from(three.get(i).copied().unwrap_or(0)));
        for i in 0..4 {
            text.push(if i <= three.len() { alphabet[(bits >> (18 - 6 * i) & 63) as usize] as char } else { '=' });
        }
    }
    text
}

    /// A link of `rate` bytes a second and a round trip of `round`, which the
    /// parts cross one after the other: for each part answered, the most that
    /// had no answer as it was, and the number that may from then on.
    #[cfg(test)]
    fn over_a_link(rate: u64, round: Duration, parts: usize) -> Vec<(usize, usize)> {
        let crossing = Duration::from_secs_f64(PART as f64 / rate as f64);
        let (mut now, mut free) = (Duration::ZERO, Duration::ZERO);
        let mut unanswered = std::collections::VecDeque::new();
        let (mut most, mut quickest, mut seen) = (1, Duration::MAX, Vec::new());
        while seen.len() < parts {
            while unanswered.len() < most {
                free = free.max(now) + crossing;
                unanswered.push_back((now, free + round));
            }
            let waiting = unanswered.len();
            let Some((sent, answer)) = unanswered.pop_front() else { break };
            now = now.max(answer);
            quickest = quickest.min(now - sent);
            most = in_flight(most, now - sent, quickest);
            seen.push((waiting, most));
        }
        seen
    }

    #[test]
    fn the_parts_on_their_way_follow_the_link() {
        // thin: one on the wire and two behind it at most, 3 s of the link
        let thin = over_a_link(125_000, Duration::from_millis(30), 500);
        assert!(thin.iter().all(|&(unanswered, most)| unanswered <= 3 && most <= 3), "{thin:?}");
        // fast and far: all of them, soon
        let far = over_a_link(100_000_000, Duration::from_millis(100), 100);
        assert_eq!(far[19].1, PARTS_IN_FLIGHT, "{far:?}");
        assert!(far[19..].iter().all(|&(_, most)| most == PARTS_IN_FLIGHT), "{far:?}");
        let ms = Duration::from_millis;
        assert_eq!(in_flight(8, ms(100), ms(1)), 9);
        assert_eq!(in_flight(8, ms(1_499), ms(1_000)), 9);
        assert_eq!(in_flight(8, ms(1_500), ms(1_000)), 4);
        assert_eq!(in_flight(1, ms(9_000), ms(1_000)), 1);
        assert_eq!(in_flight(PARTS_IN_FLIGHT, ms(1), ms(1)), PARTS_IN_FLIGHT);
    }

#[cfg(test)]
mod tests {
    /// A consumer numbers its deliveries one after the other: whatever run of
    /// them is lost, the next one that comes says how many.
    #[test]
    fn a_missing_number_says_how_many_never_came() {
        let mut drawn = 0x2545_f491_4f6c_dd1d_u64;
        let mut draw = |below: u64| {
            drawn ^= drawn << 13;
            drawn ^= drawn >> 7;
            drawn ^= drawn << 17;
            drawn % below
        };
        for _ in 0..10_000 {
            // the reader received delivery `last`, of message `high`; then
            // `lost` deliveries of new messages, each with others of the
            // stream before it that are not the consumer's
            let (last, high, lost) = (1 + draw(1000), draw(1000), draw(2 * PULL_BATCH as u64));
            let sequence = (0..=lost).fold(high, |at, _| at + 1 + draw(3));
            let said = never_came(last, high, last + 1 + lost, sequence);
            assert_eq!(said, (lost >= 1).then_some(lost as usize), "{last} {high} {lost} {sequence}");
            // none received yet, nothing between, and a number that goes back
            assert_eq!(never_came(0, high, last + 1 + lost, sequence), None);
            assert_eq!(never_came(last, high, last + 1 + lost, draw(high + 2)), None);
            assert_eq!(never_came(last, high, draw(last + 2), sequence), None);
        }
    }

    /// A reader of its consumer since its connection 1, with nothing that
    /// speaks of another, that received delivery 1 of message 1.
    fn a_lone_reader() -> Followed {
        let mut reader = Followed { number: 0, sequence: 0, connections: 1, on: None, beside: Beside::new(Duration::ZERO) };
        assert!(reader.take(1, 1, 1, Some(1)).is_none());
        reader
    }

    fn given_back(reader: &mut Followed, number: u64, connection: u64) -> Option<usize> {
        reader.take(number, number, connection, Some(connection)).filter(|missed| !missed.left).map(|missed| missed.count)
    }

    fn seen_ago(reader: &mut Followed, ago: Duration) {
        reader.beside.seen = Moment::ago(ago);
    }

    const SECOND: Duration = Duration::from_secs(1);

    #[test]
    fn a_reader_alone_gives_back_what_a_closed_connection_took() {
        let mut reader = a_lone_reader();
        assert_eq!(given_back(&mut reader, 2, 1), None);
        assert_eq!(given_back(&mut reader, 10, 2), Some(7));
        assert_eq!(given_back(&mut reader, 11, 2), None);
        // nothing is known of where it came: what a client had at hand
        assert!(reader.take(12, 12, 3, None).is_none());
        assert_eq!(reader.take(20, 20, 3, None).map(|missed| missed.count), Some(7));
        // a pull brings no more
        assert_eq!(given_back(&mut reader, 85, 4), Some(64));
        assert_eq!(given_back(&mut reader, 151, 5), None);
    }

    #[test]
    fn what_is_left_to_the_ack_wait_is_counted_once_a_connection() {
        let left = |reader: &mut Followed, number: u64, connection: u64| {
            reader.take(number, number, connection, Some(connection)).map(|missed| (missed.left, missed.count))
        };
        let mut reader = a_lone_reader();
        assert_eq!(left(&mut reader, 100, 2), Some((true, 98)));
        let mut reader = a_lone_reader();
        reader.beside = Beside::new(ANOTHER_READER);
        assert_eq!(left(&mut reader, 10, 2), Some((true, 8)));
        assert_eq!(left(&mut reader, 20, 2), None);
        assert_eq!(left(&mut reader, 21, 3), None);
        assert_eq!(left(&mut reader, 23, 3), Some((true, 1)));
    }

    #[test]
    fn nothing_is_given_back_for_five_minutes_on_a_consumer_found_under_way() {
        for (ago, back) in [(Duration::ZERO, None), (UNDER_WAY_AT_START - SECOND, None), (UNDER_WAY_AT_START + SECOND, Some(8))] {
            let mut reader = a_lone_reader();
            reader.beside = Beside::new(UNDER_WAY_AT_START);
            seen_ago(&mut reader, ago);
            assert_eq!(given_back(&mut reader, 10, 2), back, "{ago:?}");
        }
    }

    #[test]
    fn a_number_missing_on_one_connection_stops_the_give_back_for_an_hour() {
        for (ago, back) in [(Duration::ZERO, None), (ANOTHER_READER - SECOND, None), (ANOTHER_READER + SECOND, Some(6))] {
            let mut reader = a_lone_reader();
            assert_eq!(given_back(&mut reader, 3, 1), None);
            seen_ago(&mut reader, ago);
            assert_eq!(given_back(&mut reader, 10, 2), back, "{ago:?}");
        }
        // each such number starts the hour again
        let mut reader = a_lone_reader();
        assert_eq!(given_back(&mut reader, 3, 1), None);
        seen_ago(&mut reader, ANOTHER_READER - SECOND);
        assert_eq!(given_back(&mut reader, 5, 1), None);
        assert!(reader.beside.seen.elapsed() < SECOND);
        // on the connection made after a cut as on any
        assert_eq!(given_back(&mut reader, 6, 2), None);
        seen_ago(&mut reader, ANOTHER_READER + SECOND);
        assert_eq!(given_back(&mut reader, 8, 2), None);
        assert_eq!(given_back(&mut reader, 20, 3), None);
    }

    #[test]
    fn a_consumer_made_again_says_nothing_of_another_reader() {
        let mut reader = a_lone_reader();
        assert_eq!(given_back(&mut reader, 2, 1), None);
        assert_eq!(given_back(&mut reader, 1, 1), None);
        assert_eq!(given_back(&mut reader, 10, 2), Some(8));
        // the numbers of the one made again go back: missing all the same
        assert!(reader.take(1, 11, 3, None).is_none());
        assert!(reader.take(5, 20, 3, None).is_none());
    }

    #[test]
    fn a_made_reply_subject_says_its_own_numbers() {
        for (like, made) in [
            ("$JS.ACK.T.c.3.9.9.17.0", "$JS.ACK.T.c.1.5.6.17.0"),
            ("$JS.ACK.d.a.T.c.3.9.9.17.0.r", "$JS.ACK.d.a.T.c.1.5.6.17.0.r"),
        ] {
            assert_eq!(reply_made(like, 5, 6).as_deref(), Some(made));
        }
        assert_eq!(reply_made("_INBOX.a", 5, 6), None);
    }

    #[test]
    fn an_objects_name_is_read_back_off_its_subject() {
        for name in ["a", "ab", "abc", "detect:seq/41-00ff", "é?>ÿ"] {
            assert_eq!(super::from_base64_url(&super::base64_url(name.as_bytes())).as_deref(), Some(name));
        }
        assert_eq!(super::from_base64_url("a+b="), None, "another alphabet");
    }

    use super::*;

    #[test]
    fn asking_which_server_it_is_connects_to_nothing() {
        // nobody tried this address: a connect would have noted it down
        let url = "nats://127.0.0.1:9";
        assert_eq!(server_version(url), None);
        assert_eq!(away_since(url), None);
    }

    #[test]
    fn a_consumer_made_at_a_start_has_its_floor_below_that_start() {
        // What nats-server 2.10 answers for a consumer made at stream seq 4,
        // before its first ack.
        let fresh = json!({
            "config": {"deliver_policy": "by_start_sequence", "opt_start_seq": 4},
            "delivered": {"consumer_seq": 0, "stream_seq": 3},
            "ack_floor": {"consumer_seq": 0, "stream_seq": 0}
        });
        assert_eq!(floor_of(&fresh), 3);
        let acked = json!({
            "config": {"deliver_policy": "by_start_sequence", "opt_start_seq": 4},
            "ack_floor": {"consumer_seq": 2, "stream_seq": 9}
        });
        assert_eq!(floor_of(&acked), 9);
        let at_one = json!({
            "config": {"deliver_policy": "by_start_sequence", "opt_start_seq": 1},
            "ack_floor": {"consumer_seq": 0, "stream_seq": 0}
        });
        assert_eq!(floor_of(&at_one), 0);
        let all = json!({"config": {"deliver_policy": "all"}, "ack_floor": {"consumer_seq": 0, "stream_seq": 0}});
        assert_eq!(floor_of(&all), 0);
        let all_acked = json!({"config": {"deliver_policy": "all"}, "ack_floor": {"consumer_seq": 5, "stream_seq": 12}});
        assert_eq!(floor_of(&all_acked), 12);
    }

    #[test]
    fn a_consumer_made_past_the_stream_end_has_its_floor_at_that_end() {
        // What nats-server 2.10.24 and 2.10.29 answer for a consumer made at
        // stream seq 50 on a stream that ends at 10: it starts at 11, its
        // config says 50.
        let fresh = json!({
            "config": {"deliver_policy": "by_start_sequence", "opt_start_seq": 50},
            "delivered": {"consumer_seq": 0, "stream_seq": 10},
            "ack_floor": {"consumer_seq": 0, "stream_seq": 0}
        });
        assert_eq!(floor_of(&fresh), 10);
        // 11 delivered and acked
        let acked = json!({
            "config": {"deliver_policy": "by_start_sequence", "opt_start_seq": 50},
            "delivered": {"consumer_seq": 1, "stream_seq": 11},
            "ack_floor": {"consumer_seq": 1, "stream_seq": 11}
        });
        assert_eq!(floor_of(&acked), 11);
    }

    #[test]
    fn a_stream_says_when_it_was_made() {
        // What nats-server 2.10.29 answers for a stream made again, then
        // given 4 messages.
        let info = json!({
            "config": {"name": "VEJAS", "max_age": 0},
            "created": "2026-12-10T02:51:48.037928507Z",
            "state": {"messages": 4, "first_seq": 1, "first_ts": "2026-12-10T02:51:49.1Z", "last_seq": 4},
            "ts": "2026-12-10T02:51:50.2Z"
        });
        let st = state_of(&info);
        assert_eq!((st.first_seq, st.last_seq, st.messages), (1, 4, 4));
        assert_eq!(st.created, Some(1_796_871_108_037_928_507));
        assert_eq!(st.first_stored, Some(1_796_871_109_100_000_000));
        // made again a millisecond later, still empty: another stream
        let again = state_of(&json!({"created": "2026-12-10T02:51:48.038928507Z", "state": {"first_seq": 0, "last_seq": 0}}));
        assert_ne!(again.created, st.created);
        assert_eq!((again.first_seq, again.last_seq), (0, 0));
        assert_eq!(state_of(&json!({"state": {}})).created, None, "a server that does not say");
        // purged: what it says of a first message is of none that it holds
        for first_ts in ["0001-01-01T00:00:00Z", "2026-12-10T02:51:49.1Z"] {
            let purged = json!({"state": {"messages": 0, "first_seq": 5, "first_ts": first_ts, "last_seq": 4}});
            assert_eq!(state_of(&purged).first_stored, None, "{first_ts}");
        }
    }

    #[test]
    fn an_objects_name_is_written_as_the_bucket_writes_it() {
        // the vectors of RFC 4648, then the two characters of the URL alphabet
        for (bytes, text) in [
            (&b""[..], ""),
            (b"f", "Zg=="),
            (b"fo", "Zm8="),
            (b"foo", "Zm9v"),
            (b"foob", "Zm9vYg=="),
            (b"detect:seq/41-00ff", "ZGV0ZWN0OnNlcS80MS0wMGZm"),
            (b"\xfb\xff\xbf", "-_-_"),
        ] {
            assert_eq!(base64_url(bytes), text);
        }
    }

    #[test]
    fn an_ack_subject_gives_its_delivery() {
        let short = "$JS.ACK.VEJAS.flow_x.3.17.9.1793984542000000000.0";
        assert_eq!(
            parse_ack_subject(short),
            Some(Delivery {
                delivered: 3,
                number: 9,
                stream_seq: 17,
                replay_of: None,
                stored: Some(1_793_984_542_000_000_000),
                replay_stored: None,
                more: 0,
            })
        );
        let long = "$JS.ACK.dom.ACC.VEJAS.flow_x.2.41.9.1793984542000000001.5.token";
        assert_eq!(
            parse_ack_subject(long),
            Some(Delivery {
                delivered: 2,
                number: 9,
                stream_seq: 41,
                replay_of: None,
                stored: Some(1_793_984_542_000_000_001),
                replay_stored: None,
                more: 5,
            })
        );
        // a time that is not a number says none, and the delivery stands
        let odd = "$JS.ACK.VEJAS.flow_x.3.17.9.soon.0";
        assert_eq!(parse_ack_subject(odd).map(|d| (d.stream_seq, d.stored)), Some((17, None)));
        assert_eq!(parse_ack_subject("_INBOX.abc"), None);
        assert_eq!(parse_ack_subject("$JS.ACK.too.few"), None);
        // the event arrived when the stream stored it, to the millisecond; a
        // replay says when the message that died was
        let mut delivery = parse_ack_subject(long).unwrap();
        assert_eq!(delivery.received(), Some(1_793_984_542_000));
        delivery.replay_stored = Some(7);
        assert_eq!(delivery.received(), Some(7));
    }

    #[test]
    fn a_write_of_a_key_says_whether_the_bus_answered() {
        use jetstream::context::{PublishError, PublishErrorKind};
        let said = |answer: Value| serde_json::from_value::<jetstream::Error>(answer).unwrap();
        let wrong = said(json!({"code": 400, "err_code": 10071, "description": "wrong last sequence: 3"}));
        let full = said(json!({"code": 503, "err_code": 10077, "description": "maximum bytes exceeded"}));
        let other = |source: PublishError| kv::UpdateError::with_source(kv::UpdateErrorKind::Other, source);
        let cases = [
            // no answer: the write may be stored still
            (kv::UpdateError::new(kv::UpdateErrorKind::TimedOut), false),
            (other(PublishError::new(PublishErrorKind::BrokenPipe)), false),
            (other(PublishError::with_source(PublishErrorKind::Other, "an answer that is not JSON")), false),
            // answered, or never sent
            (kv::UpdateError::with_source(
                kv::UpdateErrorKind::WrongLastRevision,
                PublishError::with_source(PublishErrorKind::WrongLastSequence, wrong),
            ), true),
            (other(PublishError::with_source(PublishErrorKind::Other, full)), true),
            (other(PublishError::new(PublishErrorKind::StreamNotFound)), true),
            (other(PublishError::new(PublishErrorKind::MaxPayloadExceeded)), true),
        ];
        for (error, answered) in cases {
            assert_eq!(KvUnwritten::of(&error).answered, answered, "{error}");
        }
    }

    #[test]
    fn a_request_is_open_until_it_is_known_to_be_over() {
        let now = Instant::now();
        let asked = Asked { number: 3, at: Moment::now(), left: 64, alone: false, epoch: 1, over: now + PULL_LOST };
        assert!(asked.open(2, Some(1), now));
        assert!(!asked.open(3, Some(1), now), "the server said so");
        assert!(!Asked { left: 0, ..asked }.open(2, Some(1), now), "it brought all it was sent for");
        assert!(!asked.open(2, Some(2), now), "another connection has none of it");
        assert!(!asked.open(2, None, now));
        assert!(!asked.open(2, Some(1), now + PULL_LOST), "nothing was heard of it");
        assert_eq!(number_of("_INBOX.f8Jk2.12"), Some(12));
        assert_eq!(number_of("_INBOX.f8Jk2"), None);
    }

    #[test]
    fn the_pull_request_says_what_the_constants_say() {
        let request: Value = serde_json::from_slice(PULL_REQUEST).unwrap();
        assert_eq!(request["batch"], PULL_BATCH);
        assert_eq!(request["expires"], PULL_EXPIRES_MS * 1_000_000);
        assert_eq!(request["no_wait"], true);
        // a smaller round asks for less, with the same window
        let one: Value = serde_json::from_str(&pull_request(1)).unwrap();
        assert_eq!((&one["batch"], &one["expires"], &one["no_wait"]), (&json!(1), &request["expires"], &json!(true)));
        assert_eq!(pull_request(PULL_BATCH).as_bytes(), PULL_REQUEST);
    }

    #[test]
    fn a_url_is_one_server_or_a_list() {
        assert_eq!(servers_of("nats://127.0.0.1:4222").unwrap().len(), 1);
        assert_eq!(servers_of("127.0.0.1:4222").unwrap().len(), 1);
        assert_eq!(servers_of("nats://a:4222, nats://b:4222").unwrap().len(), 2);
        assert!(servers_of("http://a:4222").is_err());
    }

    /// A trace context as a connector would hold one: the two header values.
    pub(super) struct Carried(pub &'static str, pub Option<&'static str>);
    impl TraceContext for Carried {
        fn traceparent(&self) -> String {
            self.0.to_string()
        }
        fn tracestate(&self) -> Option<&str> {
            self.1
        }
    }

    #[test]
    fn the_runtime_stream_holds_its_root() {
        let c = StreamConfig::bus("VEJAS", "vx");
        assert_eq!(c.subjects, vec!["vx.>".to_string()]);
    }

    #[test]
    fn a_message_reads_its_envelope_within_an_emits_bounds() {
        let mut headers = HeaderMap::new();
        headers.insert("Vejas-Key", "k");
        headers.insert("x-correlation-id", "c-1");
        headers.insert("Vejas-Implicit", "headers");
        let read = envelope_of(Some(&headers));
        assert_eq!(read.headers, vec![("x-correlation-id".to_string(), "c-1".to_string())]);
        assert!(read.implicit, "the source's own headers");
        // the mark alone, with no header, marks nothing
        let mut alone = HeaderMap::new();
        alone.insert("Vejas-Implicit", "headers");
        assert!(!envelope_of(Some(&alone)).implicit);
        // what an emit could not carry is left out
        let mut many = HeaderMap::new();
        for i in 0..envelope::MAX_HEADERS + 3 {
            many.insert(format!("h{i:03}").as_str(), "v");
        }
        many.insert("n".repeat(envelope::MAX_NAME + 1).as_str(), "v");
        let read = envelope_of(Some(&many));
        assert_eq!(read.headers.len(), envelope::MAX_HEADERS);
        assert_eq!(read.headers[0].0, "h000");
        // and written back, the mark goes with the headers it marks
        let marked = envelope_headers(&Envelope { headers: vec![("a".into(), "b".into())], implicit: true, ..Envelope::default() }, None, 0, usize::MAX)
            .unwrap()
            .unwrap();
        assert_eq!(header(&marked, envelope::IMPLICIT), Some(IMPLICIT_HEADERS));
        assert_eq!(headers_len(&marked) - 12, envelope_len(&Envelope { headers: vec![("a".into(), "b".into())], implicit: true, ..Envelope::default() }));
        let timed = Envelope { time: Some(-1_000), key: Some("k".into()), id: Some("i".into()), ..Envelope::default() };
        assert_eq!(headers_len(&envelope_headers(&timed, None, 0, usize::MAX).unwrap().unwrap()) - 12, envelope_len(&timed));
    }

    #[test]
    fn a_repeated_header_goes_on_the_wire_twice_and_reads_joined() {
        let repeated = Envelope {
            headers: vec![("h".into(), "1".into()), ("g".into(), "x".into()), ("h".into(), "2".into())],
            ..Envelope::default()
        };
        let wire = envelope_headers(&repeated, None, 0, usize::MAX).unwrap().unwrap();
        let values: Vec<&str> = wire.get_all("h").map(|v| v.as_str()).collect();
        assert_eq!(values, vec!["1", "2"], "both values, in order");
        assert_eq!(headers_len(&wire) - 12, envelope_len(&repeated));
        let read = envelope_of(Some(&wire));
        assert_eq!(read.headers, vec![("g".to_string(), "x".to_string()), ("h".into(), "1, 2".into())]);
    }

    #[test]
    fn a_time_read_from_the_payload_says_so_on_the_bus() {
        let field = Envelope { time: Some(1_795_774_500_123), time_from_field: true, ..Envelope::default() };
        let wire = envelope_headers(&field, None, 0, usize::MAX).unwrap().unwrap();
        assert_eq!(header(&wire, envelope::TIME_SOURCE), Some(envelope::TIME_FROM_FIELD));
        assert_eq!(headers_len(&wire) - 12, envelope_len(&field));
        assert_eq!(envelope_of(Some(&wire)), field);
        // the protocol's time: no mark, and none read
        let given = Envelope { time_from_field: false, ..field.clone() };
        let wire = envelope_headers(&given, None, 0, usize::MAX).unwrap().unwrap();
        assert_eq!(header(&wire, envelope::TIME_SOURCE), None);
        assert_eq!(headers_len(&wire) - 12, envelope_len(&given));
        assert_eq!(envelope_of(Some(&wire)), given);
        // a mark with no time means nothing, either way
        let untimed = Envelope { key: Some("k".into()), time: None, time_from_field: true, ..Envelope::default() };
        let wire = envelope_headers(&untimed, None, 0, usize::MAX).unwrap().unwrap();
        assert_eq!(header(&wire, envelope::TIME_SOURCE), None);
        assert_eq!(headers_len(&wire) - 12, envelope_len(&untimed));
        let mut alone = HeaderMap::new();
        alone.insert(envelope::TIME_SOURCE, envelope::TIME_FROM_FIELD);
        assert!(!envelope_of(Some(&alone)).time_from_field);
        // and it is never one of the message's own headers
        alone.insert(envelope::TIME, "5");
        let read = envelope_of(Some(&alone));
        assert!(read.time_from_field && read.headers.is_empty());
    }

    #[test]
    fn a_trace_header_is_read_whatever_its_case() {
        let tp = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";
        let written = trace_headers(&Carried(tp, Some("k=v")));
        assert_eq!(header(&written, "traceparent"), Some(tp));
        assert_eq!(header(&written, "tracestate"), Some("k=v"));
        // "NATS/1.0\r\n" + "traceparent: <55>\r\n" + "tracestate: k=v\r\n" + "\r\n"
        assert_eq!(headers_len(&written), 10 + (11 + 55 + 4) + (10 + 3 + 4) + 2);
        // Near the server's limit the message goes untraced rather than fail.
        let carried = Carried(tp, Some("k=v"));
        let room = headers_len(&written);
        assert!(trace_headers_within(&carried, 1000 - room, 1000).is_some());
        assert!(trace_headers_within(&carried, 1001 - room, 1000).is_none());
        let mut foreign = HeaderMap::new();
        foreign.insert("TraceParent", tp);
        assert_eq!(header(&foreign, "traceparent"), Some(tp));
        assert_eq!(header(&foreign, "tracestate"), None);
    }

    #[test]
    fn a_connection_that_is_down_says_since_when_and_why() {
        let url = "nats://down.test:1";
        assert_eq!((away_since(url), away_because(url)), (None, None));
        note_down(url, None);
        let since = away_since(url);
        assert!(since.is_some());
        note_down(url, Some("authorization violation"));
        note_down(url, None);
        assert_eq!((away_since(url), away_because(url).as_deref()), (since, Some("authorization violation")));
        // a look says more of a failure, and nothing of another one since
        note_down(url, Some("IO error"));
        note_named(url, Some("IO error: Connection refused (os error 111)".into()));
        note_down(url, Some("IO error"));
        assert_eq!(away_because(url).as_deref(), Some("IO error: Connection refused (os error 111)"));
        note_down(url, Some("authorization violation"));
        assert_eq!(away_because(url).as_deref(), Some("authorization violation"));
        // the same reason said twice is not a longer one
        note_down(url, Some("authorization violation: nats: authorization violation"));
        assert_eq!(away_because(url).as_deref(), Some("authorization violation"));
        note_down(url, Some("IO error"));
        assert_eq!((away_since(url), away_because(url).as_deref()), (since, Some("IO error")));
        note_up(url);
        assert_eq!((away_since(url), away_because(url)), (None, None));
    }

    #[test]
    fn statuses_end_a_round_or_a_consumer() {
        let status = |code: StatusCode, description: &str| async_nats::Message {
            subject: "_INBOX.x".into(),
            reply: None,
            payload: Bytes::new(),
            headers: None,
            status: Some(code),
            description: Some(description.to_string()),
            length: 0,
        };
        let verdict = |m: async_nats::Message| match classify(&m) {
            Pulled::Message => "message",
            Pulled::Over => "over",
            Pulled::Larger => "larger",
            Pulled::NoOne => "no one",
            Pulled::Gone(_) => "gone",
        };
        assert_eq!(verdict(status(StatusCode::NOT_FOUND, "No Messages")), "over");
        assert_eq!(
            verdict(status(StatusCode::TIMEOUT, "Request Timeout")),
            "over"
        );
        assert_eq!(
            verdict(status(
                StatusCode::REQUEST_TERMINATED,
                "Exceeded MaxWaiting"
            )),
            "over"
        );
        assert_eq!(verdict(status(StatusCode::REQUEST_TERMINATED, "Message Size Exceeds MaxBytes")), "larger");
        for limit in ["MaxRequestBatch of 10", "MaxRequestExpires of 100ms", "MaxRequestMaxBytes of 1048576"] {
            let refused = status(StatusCode::REQUEST_TERMINATED, &format!("Exceeded {limit}"));
            assert!(matches!(classify(&refused), Pulled::Gone(why) if why.contains(limit)), "{limit}");
        }
        assert_eq!(
            verdict(status(StatusCode::REQUEST_TERMINATED, "Consumer Deleted")),
            "gone"
        );
        assert_eq!(verdict(status(StatusCode::NO_RESPONDERS, "")), "no one");
    }

    /// `wait` inside a task of the island would deadlock a worker; tokio refuses.
    #[test]
    fn blocking_inside_the_runtime_panics_instead_of_deadlocking() {
        let task = runtime().spawn(async { wait(async {}) });
        assert!(wait(task).unwrap_err().is_panic());
    }
}

/// Against a real server: each test starts a `nats-server` of its own, so that
/// it can also kill it. Excluded from CI like every test that needs one. Run:
/// `cargo test bus::live -- --ignored`. The lease tests start theirs here too.
#[cfg(test)]
mod window {
    use super::*;

    #[test]
    fn a_runtimes_stream_drops_copies_for_six_ack_waits_two_minutes_at_least() {
        let s = Duration::from_secs;
        assert_eq!(duplicate_window(Duration::ZERO), s(180));
        assert_eq!(duplicate_window(s(3)), s(120));
        assert_eq!(duplicate_window(s(60)), s(360));
        let config = StreamConfig { max_age: s(60), duplicate_window: s(180), ..Default::default() };
        assert_eq!(create_body(&config, 1)["duplicate_window"], json!(60_000_000_000_u64), "no longer than the age");
        assert!(create_body(&StreamConfig::default(), 1).get("duplicate_window").is_none());
    }

    #[test]
    fn the_copies_are_written_above_one_alone() {
        let stream = StreamConfig::bus("T", "vx");
        let bucket = kv_stream(&KvConfig { bucket: "B".into(), history: 1, ..Default::default() });
        for (config, one) in [(stream, STREAM), (bucket, BUCKET), (object_stream("O"), OBJECTS)] {
            assert_eq!(create_body(&config, 1).to_string(), one);
            for copies in [3, 5] {
                let mut made = create_body(&config, copies);
                let written = made.as_object_mut().unwrap().remove("num_replicas");
                assert_eq!((written, made.to_string()), (Some(json!(copies)), one.to_string()));
            }
        }
    }

    const STREAM: &str = r#"{"discard":"old","duplicate_window":180000000000,"max_age":0,"max_msgs":0,"max_msgs_per_subject":0,"name":"T","retention":"limits","storage":"file","subjects":["vx.>"]}"#;
    const BUCKET: &str = r#"{"allow_rollup_hdrs":true,"deny_delete":true,"discard":"new","max_age":0,"max_msgs":0,"max_msgs_per_subject":1,"name":"KV_B","retention":"limits","storage":"file","subjects":["$KV.B.>"]}"#;
    const OBJECTS: &str = r#"{"allow_rollup_hdrs":true,"discard":"new","max_age":0,"max_msgs":0,"max_msgs_per_subject":0,"name":"OBJ_O","retention":"limits","storage":"file","subjects":["$O.O.C.>","$O.O.M.>"]}"#;
}

#[cfg(test)]
pub(crate) mod live {
    use super::tests::Carried;
    use super::*;
    use std::path::PathBuf;
    use std::process::{Child, Command, Stdio};

    /// A log that takes no line holds neither an answer of the bus nor another
    /// connection: what a connection that lost its server says waits apart.
    #[test]
    #[ignore]
    fn a_log_that_takes_no_line_does_not_hold_the_bus() {
        let (stops, stays) = (Server::start(), Server::start());
        let _lost = connect(&stops.url()).unwrap();
        let js = connect(&stays.url()).unwrap().jetstream();
        js.add_stream(&StreamConfig::bus("T", "vx")).unwrap();
        let (tx, rx) = std::sync::mpsc::channel();
        let log = crate::said::taking_no_line();
        drop(stops);
        std::thread::spawn(move || {
            let answered = (0..20).take_while(|_| {
                std::thread::sleep(Duration::from_millis(20));
                js.stream_state("T").is_ok()
            });
            let _ = tx.send(answered.count());
        });
        let answered = rx.recv_timeout(Duration::from_secs(5));
        // let go first: the other tests of this process write on it too
        drop(log);
        assert_eq!(answered, Ok(20));
    }

    /// A handle that is told to ends its wait at once, for a publication and
    /// for a request of the API; one that is not told waits.
    #[test]
    #[ignore]
    fn a_wait_ends_when_its_handle_is_told() {
        let server = Server::start();
        let js = connect(&server.url()).unwrap().jetstream();
        js.add_stream(&StreamConfig::bus("T", "vx")).unwrap();
        server.freeze(true);
        let told = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let asked = told.clone();
        let ends = js.ending_when(move |_| asked.load(Ordering::SeqCst));
        for request in [false, true] {
            told.store(false, Ordering::SeqCst);
            let ends = ends.clone();
            let waits = std::thread::spawn(move || {
                let failed = if request {
                    ends.stream_state("T").is_err()
                } else {
                    ends.publish("vx.a", b"a").is_err()
                };
                (failed, Instant::now())
            });
            std::thread::sleep(Duration::from_secs(1));
            assert!(!waits.is_finished(), "not told, it waits ({request})");
            let at = Instant::now();
            told.store(true, Ordering::SeqCst);
            let (failed, ended) = waits.join().unwrap();
            assert!(failed, "{request}");
            assert!(ended - at < Duration::from_millis(100), "{request}: {:?}", ended - at);
        }
        let began = Instant::now();
        assert!(js.publish("vx.a", b"a").is_err());
        assert!(began.elapsed() > Duration::from_secs(3), "with no question it waits as before: {:?}", began.elapsed());
        server.freeze(false);
    }

    /// `count` messages of `size` bytes, and how many the stream took.
    fn published(js: &JetStream, count: u64, size: usize) -> u64 {
        (0..count).filter(|_| js.publish("vx.a", vec![b'x'; size]).is_ok()).count() as u64
    }

    #[test]
    #[ignore = "starts a nats-server"]
    fn a_limit_in_bytes_refuses_what_comes_and_lets_go_of_nothing() {
        let server = Server::start();
        let js = connect(&server.url()).unwrap().jetstream();
        let limits = |js: &JetStream| {
            let fill = js.stream_fill("T").unwrap().unwrap();
            (fill.max_bytes, fill.refuses_new, fill.state.messages, fill.state.first_seq)
        };
        // a new stream
        js.add_stream(&StreamConfig::bus("T", "vx").holding(100_000)).unwrap();
        assert_eq!(limits(&js), (Some(100_000), true, 0, 0));
        let took = published(&js, 20, 10_000);
        assert_eq!((took, limits(&js)), (9, (Some(100_000), true, 9, 1)));

        // unset, it is not touched
        let unset = StreamConfig::bus("T", "vx");
        js.put_stream_limits(&unset, true, false).unwrap();
        assert_eq!(limits(&js), (Some(100_000), true, 9, 1));
        // 0 takes it away
        js.put_stream_limits(&unset, false, true).unwrap();
        assert_eq!(published(&js, 21, 10_000), 21);
        assert_eq!(limits(&js), (None, true, 30, 1));

        // a stream that holds more already keeps all that it holds
        js.put_stream_limits(&unset.clone().holding(100_000), false, true).unwrap();
        assert_eq!(limits(&js), (Some(100_000), true, 30, 1));
        assert_eq!(published(&js, 3, 10_000), 0);
        assert_eq!(limits(&js), (Some(100_000), true, 30, 1));
        // raised, it takes again
        js.put_stream_limits(&unset.holding(1_000_000), false, true).unwrap();
        assert_eq!(published(&js, 3, 10_000), 3);
        assert_eq!(limits(&js), (Some(1_000_000), true, 33, 1));
    }

    /// A limit in bytes is room that the server keeps for the stream: a higher
    /// one is taken where it fits beside what the other streams keep, not
    /// beside the limit that it replaces.
    #[test]
    #[ignore = "starts a nats-server"]
    fn a_limit_is_raised_within_what_the_server_keeps() {
        let file = std::env::temp_dir().join(format!("vejas-store-{}.conf", std::process::id()));
        std::fs::write(&file, "jetstream { max_file_store: 10000000 }\n").unwrap();
        let server = Server::start_with(&["-c", file.to_str().unwrap()]);
        let js = connect(&server.url()).unwrap().jetstream();
        let config = |bytes| StreamConfig::bus("T", "vx").holding(bytes);
        js.add_stream(&config(4_000_000)).unwrap();
        js.put_stream_limits(&config(8_000_000), false, true).unwrap();
        assert_eq!(js.stream_fill("T").unwrap().unwrap().max_bytes, Some(8_000_000));
        assert!(js.put_stream_limits(&config(11_000_000), false, true).is_err());
        assert_eq!(js.stream_fill("T").unwrap().unwrap().max_bytes, Some(8_000_000));
        let _ = std::fs::remove_file(file);
    }

    const NO_JETSTREAM: &str = "no JetStream";

    pub(crate) struct Server {
        child: Child,
        port: u16,
        store: PathBuf,
    }

    impl Server {
        pub(crate) fn start() -> Server {
            Server::start_with(&[])
        }

        /// A server with no JetStream, where a test answers for it
        /// ([`Cluster`]).
        pub(crate) fn without_jetstream() -> Server {
            Server::start_with(&[NO_JETSTREAM])
        }

        /// The same, started with `more`.
        pub(crate) fn without_jetstream_and(more: &[&str]) -> Server {
            Server::start_with(&[&[NO_JETSTREAM], more].concat())
        }

        pub(crate) fn start_with(args: &[&str]) -> Server {
            static STARTED: AtomicU64 = AtomicU64::new(0);
            let store = std::env::temp_dir().join(format!(
                "vejas-bus-{}-{}",
                std::process::id(),
                STARTED.fetch_add(1, Ordering::Relaxed)
            ));
            // `connect` keeps one connection for each address as long as the
            // process lives: on a port that an earlier test's server had, a
            // test would be given that one's connection, which is down
            static HAD: Mutex<Vec<u16>> = Mutex::new(Vec::new());
            loop {
                let (mut child, port) = Server::spawn(None, &store, args);
                let mut had = HAD.lock().unwrap_or_else(|e| e.into_inner());
                if !had.contains(&port) {
                    had.push(port);
                    return Server { child, port, store };
                }
                let _ = child.kill();
                let _ = child.wait();
            }
        }

        /// The server chooses its port the first time, and says it: a port
        /// picked here and freed for it could go to another test's server
        /// first, and the two tests would share one, until one killed it.
        fn spawn(port: Option<u16>, store: &PathBuf, args: &[&str]) -> (Child, u16) {
            use std::io::BufRead;
            let args = match args {
                [NO_JETSTREAM, more @ ..] => more.to_vec(),
                more => [&["-js"], more].concat(),
            };
            let mut child = Command::new("nats-server")
                .args(["-a", "127.0.0.1", "-p", &port.map_or("-1".into(), |p| p.to_string())])
                .args(args)
                .arg("-sd")
                .arg(store)
                .stdout(Stdio::null())
                .stderr(Stdio::piped())
                .spawn()
                .expect("nats-server on PATH");
            let stderr = child.stderr.take().expect("its log");
            let (ready, said) = std::sync::mpsc::channel();
            // read to the end, so that the server never waits on a full pipe
            std::thread::spawn(move || {
                let mut listening = None;
                for line in std::io::BufReader::new(stderr).lines().map_while(Result::ok) {
                    if let Some(at) = line.split("Listening for client connections on ").nth(1) {
                        listening = at.rsplit(':').next().and_then(|p| p.trim().parse::<u16>().ok());
                    }
                    if line.contains("Server is ready") {
                        let _ = ready.send(listening);
                    }
                }
            });
            match said.recv_timeout(Duration::from_secs(5)) {
                Ok(Some(port)) => (child, port),
                _ => {
                    let _ = child.kill();
                    let _ = child.wait();
                    panic!("nats-server did not come up");
                }
            }
        }

        pub(crate) fn url(&self) -> String {
            format!("nats://127.0.0.1:{}", self.port)
        }

        pub(crate) fn port(&self) -> u16 {
            self.port
        }

        /// Stop the server (SIGSTOP), or let it go on (SIGCONT). Stopped, it
        /// keeps its connections and answers nothing, as a server whose
        /// machine or storage stalls: the clients' links stay up.
        pub(crate) fn freeze(&self, frozen: bool) {
            let (signal, id) = (if frozen { "-STOP" } else { "-CONT" }, self.child.id().to_string());
            let done = Command::new("kill").args([signal, &id]).status().expect("kill");
            assert!(done.success(), "kill {signal}");
            // until the signal is there, it takes what it is sent
            let stands = || Command::new("ps").args(["-o", "state=", "-p", &id]).output().expect("ps").stdout.starts_with(b"T");
            if frozen {
                until("the server stands still", stands);
            }
        }

        pub(crate) fn stop(&mut self) {
            self.child.kill().unwrap();
            self.child.wait().unwrap();
        }

        pub(crate) fn start_again(&mut self) {
            self.child = Server::spawn(Some(self.port), &self.store, &[]).0;
        }

        fn restart(&mut self) {
            self.stop();
            self.start_again();
        }
    }

    impl Drop for Server {
        fn drop(&mut self) {
            let _ = self.child.kill();
            let _ = self.child.wait();
            let _ = std::fs::remove_dir_all(&self.store);
        }
    }

    fn until(what: &str, done: impl Fn() -> bool) {
        let start = Instant::now();
        while !done() {
            assert!(
                start.elapsed() < Duration::from_secs(15),
                "never happened: {what}"
            );
            std::thread::sleep(Duration::from_millis(10));
        }
    }

    /// The connections open to `port` on this machine, as the system lists
    /// them: their client ends, established.
    #[cfg(target_os = "linux")]
    fn connections_to(port: u16) -> usize {
        let table = std::fs::read_to_string("/proc/net/tcp").unwrap_or_default();
        let to = format!(":{port:04X}");
        table
            .lines()
            .skip(1)
            .filter(|line| {
                let fields: Vec<&str> = line.split_whitespace().collect();
                fields.len() > 3 && fields[2].ends_with(&to) && fields[3] == "01"
            })
            .count()
    }

    /// A bus of its own that nothing holds any more closes its connection:
    /// one opened again and again, for a fresh look at the server, leaves
    /// one connection open.
    #[cfg(target_os = "linux")]
    #[test]
    #[ignore]
    fn a_bus_of_its_own_closes_its_connection_once_dropped() {
        let server = Server::start();
        let kept = connect_own(&server.url()).unwrap();
        for _ in 0..3 {
            let own = connect_own(&server.url()).unwrap();
            own.publish("own.x", "x").unwrap();
            drop(own);
        }
        let start = Instant::now();
        while connections_to(server.port()) != 1 && start.elapsed() < Duration::from_secs(15) {
            std::thread::sleep(Duration::from_millis(10));
        }
        assert_eq!(connections_to(server.port()), 1, "the connections left open: the kept one alone");
        kept.publish("own.x", "x").unwrap();
        assert!(kept.connected());
    }

    /// Each of the subscriptions of a subject answers a request, and all the
    /// answers come back, or those that came in time.
    #[test]
    #[ignore]
    fn a_request_that_several_answer_gives_each_answer() {
        let server = Server::start();
        let (asker, answerer) = (connect_own(&server.url()).unwrap(), connect_own(&server.url()).unwrap());
        let mut subscriptions: Vec<Subscription> = (0..3).map(|_| answerer.subscribe("several.x").unwrap()).collect();
        answerer.publish("several.none", "").unwrap();
        answerer.read_by_the_server().unwrap();
        let answering = std::thread::spawn(move || {
            for _ in 0..2 {
                for (n, subscription) in subscriptions.iter_mut().enumerate() {
                    let asked = subscription.next_timeout(Duration::from_secs(5)).unwrap();
                    asked.respond(format!("{} {n}", String::from_utf8_lossy(&asked.data))).unwrap();
                }
            }
        });
        let ask = |within: u64, enough: usize| {
            let start = Instant::now();
            let answers = asker.request_all("several.x", "hello", Duration::from_millis(within), |all| all.len() >= enough).unwrap();
            let mut texts: Vec<String> = answers.iter().map(|a| String::from_utf8_lossy(&a.data).into_owned()).collect();
            texts.sort();
            (texts, start.elapsed())
        };
        let (texts, took) = ask(20_000, 3);
        assert_eq!(texts, ["hello 0", "hello 1", "hello 2"]);
        assert!(took < Duration::from_secs(10), "{took:?}: three are enough");
        let (texts, took) = ask(700, 4);
        assert_eq!(texts.len(), 3);
        assert!(took >= Duration::from_millis(700), "{took:?}: a fourth is waited for");
        answering.join().unwrap();
        let start = Instant::now();
        let nobody = asker.request_all("several.none", "", Duration::from_secs(20), |all| !all.is_empty()).unwrap();
        assert!(nobody.is_empty() && start.elapsed() < Duration::from_secs(10), "{:?}: the server says it at once", start.elapsed());
    }

    #[test]
    #[ignore]
    fn consumer_from_a_sequence_is_counted_what_of_its_filters_came_since() {
        let server = Server::start();
        let bus = connect(&server.url()).unwrap();
        let js = bus.jetstream();
        js.add_stream(&StreamConfig { name: "T".into(), subjects: vec!["t.>".into()], ..Default::default() }).unwrap();
        for subject in ["t.a", "t.b", "t.c", "t.a", "t.c", "t.b"] {
            js.publish(subject, "x").unwrap();
        }
        let from = |filters: &[&str], start| {
            let filters: Vec<String> = filters.iter().map(|one| one.to_string()).collect();
            js.pending_from("T", &filters, start).unwrap()
        };
        assert_eq!(from(&["t.a"], 2), 1);
        assert_eq!(from(&["t.a", "t.b"], 3), 2);
        assert_eq!(from(&[], 3), 4, "no filter");
        assert_eq!(from(&["t.a", "t.b"], 7), 0, "past the last");
        assert_eq!(from(&["t.a"], 70), 0, "far past it");
        // what the stream let go of is not counted
        js.purge_subjects("T", ">", Some(5)).unwrap();
        assert_eq!(from(&["t.a", "t.c"], 2), 1, "before the first it holds");
        assert_eq!(js.consumers("T").unwrap().consumers.len(), 0, "none is left behind");
    }

    /// A server that refuses this user the subjects of acks is asked for one,
    /// then for none: the ask is an error.
    #[test]
    #[ignore]
    fn an_ack_of_the_first_new_delivery_that_is_refused_is_not_asked_for_again() {
        let conf = std::env::temp_dir().join(format!("vejas-bus-noacks-{}.conf", std::process::id()));
        let users = "authorization {\n  users = [\n    { user: \"rt\", password: \"rt\", permissions: { subscribe: [\"_INBOX.>\"] } }\n  ]\n}\n";
        std::fs::write(&conf, users).unwrap();
        let server = Server::start_with(&["-c", conf.to_str().unwrap()]);
        let _ = std::fs::remove_file(&conf);
        let bus = connect(&format!("nats://rt:rt@127.0.0.1:{}", server.port())).unwrap();
        let js = bus.jetstream();
        js.add_stream(&StreamConfig { name: "T".into(), subjects: vec!["t.>".into()], ..Default::default() }).unwrap();
        let mut asked = 0;
        let start = Instant::now();
        while js.first_new_ack("T", "c", asked).is_ok() {
            asked += 1;
            bus.read_by_the_server().unwrap();
            assert!(start.elapsed() < Duration::from_secs(5), "asked {asked} times");
            std::thread::sleep(Duration::from_millis(100));
        }
        assert!((1..5).contains(&asked), "{asked}");
        assert_eq!(js.0 .0.link.refusals.lock().unwrap().len(), 1, "one refusal is kept");
    }

    #[test]
    #[ignore]
    fn an_ack_of_the_first_new_delivery_is_heard_whoever_reads_the_consumer() {
        let server = Server::start();
        let bus = connect(&server.url()).unwrap();
        let js = bus.jetstream();
        js.add_stream(&StreamConfig { name: "T".into(), subjects: vec!["t.>".into()], ..Default::default() }).unwrap();
        for body in ["one", "two", "three"] {
            bus.publish("t.in", body).unwrap();
        }
        bus.read_by_the_server().unwrap();
        js.create_pull_consumer("T", "c", &["t.in".to_string()], Duration::from_secs(30), None).unwrap();
        // another connection reads the consumer
        let reader = connect_own(&server.url()).unwrap().jetstream().pull_durable("T", "c", None).unwrap();
        let ack_one = || {
            let next = reader.round_of(1).unwrap().next().unwrap();
            next.ack().unwrap();
        };
        ack_one();
        let mut heard = js.first_new_ack("T", "c", 1).unwrap();
        let mut later = js.first_new_ack("T", "c", 2).unwrap();
        bus.read_by_the_server().unwrap();
        assert_eq!(heard.acked(), None);
        ack_one();
        let start = Instant::now();
        let acked = loop {
            if let Some(acked) = heard.acked() {
                break acked;
            }
            assert!(start.elapsed() < Duration::from_secs(5), "no ack heard");
            std::thread::sleep(Duration::from_millis(10));
        };
        assert_eq!(acked.0, 2, "the stream sequence of the delivery");
        assert!(acked.1 > 0, "when it was stored");
        assert_eq!(later.acked(), None, "the delivery after it is still to come");
    }

    #[test]
    #[ignore]
    fn every_publish_carries_its_trace_to_the_consumer() {
        let server = Server::start();
        let bus = connect(&server.url()).unwrap();
        let tp = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";
        let context = Carried(tp, Some("vendor=1"));
        let carries = |m: &Message| {
            m.header("traceparent") == Some(tp) && m.header("tracestate") == Some("vendor=1")
        };
        // Core publish and confirmed batch, read on a subscription.
        let mut sub = bus.subscribe("t.core").unwrap();
        bus.publish_traced("t.core", "one", &context).unwrap();
        let mut batch = bus.batch();
        batch.publish_traced("t.core", "two", &context).unwrap();
        batch.publish("t.core", "three").unwrap();
        batch.confirm().unwrap();
        for _ in 0..2 {
            let message = sub.next_timeout(Duration::from_secs(5)).unwrap();
            assert!(carries(&message), "the trace headers arrive");
        }
        let untraced = sub.next_timeout(Duration::from_secs(5)).unwrap();
        assert_eq!(untraced.header("traceparent"), None, "no header written");
        // JetStream publish, read by a pull consumer: the stream keeps it.
        let js = bus.jetstream();
        js.add_stream(&StreamConfig {
            name: "T".into(),
            subjects: vec!["t.js".into()],
            ..Default::default()
        })
        .unwrap();
        let filter = ["t.js".to_string()];
        js.create_pull_consumer("T", "d", &filter, Duration::ZERO, None).unwrap();
        let puller = js.pull_durable("T", "d", Some("t.js")).unwrap();
        js.publish_traced("t.js", "four", &context).unwrap();
        let pulled: Vec<Message> = puller.round().unwrap().collect();
        assert_eq!(pulled.len(), 1);
        assert!(carries(&pulled[0]), "the stream keeps the headers");
    }

    #[test]
    #[ignore]
    fn what_a_batch_lets_go_of_never_leaves() {
        let server = Server::start();
        let bus = connect(&server.url()).unwrap();
        let mut sub = bus.subscribe("t.rollback").unwrap();
        let mut batch = bus.batch();
        batch.publish("t.rollback", "kept").unwrap();
        let mark = batch.held();
        batch.publish("t.rollback", "taken back").unwrap();
        let over = vec![b'x'; bus.0.link.client.max_payload() + 1];
        assert!(batch.publish("t.rollback", over).is_err(), "over the server's limit");
        batch.rollback(mark);
        batch.publish("t.rollback", "after").unwrap();
        batch.confirm().unwrap();
        let mut seen = Vec::new();
        while let Ok(message) = sub.next_timeout(Duration::from_millis(500)) {
            seen.push(String::from_utf8_lossy(&message.data).into_owned());
        }
        assert_eq!(seen, ["kept", "after"]);
    }

    // The two requests that are out bring no more bytes than the connection
    // can carry beside those of the other units, and a message larger than one
    // of them may bring is asked for by itself and comes in its place.
    #[test]
    #[ignore]
    fn a_round_is_bounded_in_bytes_and_a_larger_message_comes_alone() {
        let conf = std::env::temp_dir().join(format!("vejas-large-{}.conf", std::process::id()));
        std::fs::write(&conf, "max_payload: 8MB\n").unwrap();
        let server = Server::start_with(&["-c", conf.to_str().unwrap()]);
        let js = connect(&server.url()).unwrap().jetstream();
        js.add_stream(&StreamConfig { name: "LARGE".into(), subjects: vec!["t.>".into()], ..Default::default() }).unwrap();
        let sizes = [900_000, 900_000, 6 << 20, 7 << 20, 10, 900_000, 900_000, 900_000, 900_000, 900_000, 3 << 20, 20, 30];
        for size in sizes {
            js.publish("t.in", vec![b'x'; size]).unwrap();
        }
        js.create_pull_consumer("LARGE", "reads", &["t.in".to_string()], Duration::from_secs(30), None).unwrap();
        let sub = js.pull_durable("LARGE", "reads", Some("t.in")).unwrap();
        let (mut rounds, mut round) = (Vec::new(), sub.round().unwrap());
        let until = Instant::now() + Duration::from_secs(20);
        while rounds.iter().map(Vec::len).sum::<usize>() < sizes.len() && Instant::now() < until {
            let ahead = sub.ahead().unwrap();
            let read: Vec<usize> = round.map(|msg| {
                msg.ack().unwrap();
                msg.data.len()
            }).collect();
            rounds.push(read);
            round = ahead;
        }
        assert_eq!(rounds.concat(), sizes, "each once, in order: {rounds:?}");
        // the server serves the two requests that are out in turn, and the
        // round being read takes what both bring until its own is over
        for read in &rounds {
            let together: usize = read.iter().filter(|size| **size <= PULL_BYTES).sum();
            assert!(together <= 2 * PULL_BYTES, "{rounds:?}");
        }
        let _ = std::fs::remove_file(&conf);
    }

    /// A relay to the server on `port` that holds each thing the server says
    /// for `late`.
    pub fn slow(port: u16, late: Duration) -> String {
        use std::io::{Read, Write};
        let relay = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let url = format!("nats://127.0.0.1:{}", relay.local_addr().unwrap().port());
        std::thread::spawn(move || {
            for mut client in relay.incoming().map_while(Result::ok) {
                let mut server = std::net::TcpStream::connect(("127.0.0.1", port)).unwrap();
                let (mut asks, mut asked) = (client.try_clone().unwrap(), server.try_clone().unwrap());
                std::thread::spawn(move || std::io::copy(&mut asks, &mut asked));
                let (said, kept) = std::sync::mpsc::channel::<(Instant, Vec<u8>)>();
                std::thread::spawn(move || {
                    let mut read = [0; 65536];
                    while let Ok(n @ 1..) = server.read(&mut read) {
                        if said.send((Instant::now() + late, read[..n].to_vec())).is_err() {
                            break;
                        }
                    }
                });
                std::thread::spawn(move || {
                    for (due, bytes) in kept {
                        std::thread::sleep(due.saturating_duration_since(Instant::now()));
                        if client.write_all(&bytes).is_err() {
                            break;
                        }
                    }
                });
            }
        });
        url
    }

    // A large batch leaves in groups, and the stream has the whole wait to
    // answer each of them: the batch may take longer than that.
    #[test]
    #[ignore]
    fn a_batch_waits_for_each_group_of_answers() {
        let server = Server::start();
        let direct = connect(&server.url()).unwrap().jetstream();
        direct.add_stream(&StreamConfig { name: "MANY".into(), subjects: vec!["t.>".into()], ..Default::default() }).unwrap();
        let bus = connect_own(&slow(server.port(), Duration::from_millis(300))).unwrap();
        bus.read_streams();
        let mut batch = bus.batch_stored("t");
        batch.wait = Duration::from_secs(1);
        let count = 5 * ANSWERS_AT_ONCE + 1;
        for n in 0..count {
            batch.publish("t.many", n.to_string()).unwrap();
        }
        let began = Instant::now();
        batch.confirm_answered().unwrap();
        assert!(began.elapsed() > batch.wait, "{:?}", began.elapsed());
        assert_eq!(direct.stream_state("MANY").unwrap().messages, count as u64);
    }

    #[test]
    #[ignore]
    fn a_batch_says_which_publish_its_stream_refused() {
        let server = Server::start();
        let bus = connect(&server.url()).unwrap();
        bus.read_streams();
        let full = |name: &str, subjects: &str| StreamConfig {
            name: name.into(),
            subjects: vec![subjects.into()],
            max_msgs: 2,
            discard: Discard::New,
            ..Default::default()
        };
        bus.jetstream().add_stream(&full("FULL", "t.>")).unwrap();
        let mut batch = bus.batch_stored("t");
        for n in 0..3 {
            batch.publish("t.full", n.to_string()).unwrap();
        }
        // no stream stores it: the barrier alone
        batch.publish("u.plain", "plain").unwrap();
        let refused = batch.confirm_each().unwrap();
        assert_eq!(refused.len(), 1, "{refused:?}");
        assert_eq!((refused[0].index, refused[0].subject.as_str()), (2, "t.full"));
        assert!(refused[0].error.starts_with("maximum messages exceeded"), "{}", refused[0].error);
        assert!(!refused[0].lasting, "a full stream may take it later");
        assert_eq!(&refused[0].payload[..], b"2");
        assert_eq!(bus.jetstream().stream_state("FULL").unwrap().messages, 2);

        // a stream outside the root is asked too, and one made here is known at once
        bus.jetstream().add_stream(&full("ELSE", "w.>")).unwrap();
        let mut batch = bus.batch_stored("t");
        for n in 0..3 {
            batch.publish("w.else", n.to_string()).unwrap();
        }
        let refused = batch.confirm_each().unwrap();
        assert_eq!(refused.iter().map(|r| r.index).collect::<Vec<_>>(), [2], "{refused:?}");

        // a message over the stream's own size limit: no later try stores it
        let made = bus.jetstream().api(
            "STREAM.CREATE.SMALL".into(),
            json!({"name": "SMALL", "subjects": ["s.>"], "max_msg_size": 16, "storage": "memory"}).to_string().into(),
        );
        made.unwrap();
        // a stream that stores and never answers, `no_ack`, keeps the barrier:
        // an answer awaited would never come
        let made = bus.jetstream().api(
            "STREAM.CREATE.QUIET".into(),
            json!({"name": "QUIET", "subjects": ["q.>"], "no_ack": true, "storage": "memory"}).to_string().into(),
        );
        made.unwrap();
        // a sealed stream takes no message again
        let sealed = json!({"name": "SEALED", "subjects": ["z.>"], "storage": "memory"});
        bus.jetstream().api("STREAM.CREATE.SEALED".into(), sealed.to_string().into()).unwrap();
        let mut seal = sealed.clone();
        seal["sealed"] = true.into();
        bus.jetstream().api("STREAM.UPDATE.SEALED".into(), seal.to_string().into()).unwrap();
        // made behind this bus's back: a bus of its own reads the streams afresh
        let fresh = connect_own(&server.url()).unwrap();
        fresh.read_streams();
        let mut batch = fresh.batch_stored("t");
        batch.publish("s.big", vec![b'x'; 100]).unwrap();
        batch.publish("q.quiet", "stored, never answered").unwrap();
        batch.publish("z.sealed", "refused for good").unwrap();
        let started = Instant::now();
        let refused = batch.confirm_each().unwrap();
        assert!(started.elapsed() < SEND_WAIT, "the batch waited for QUIET: {:?}", started.elapsed());
        assert_eq!(refused.iter().map(|r| (r.index, r.lasting)).collect::<Vec<_>>(), [(0, true), (2, true)], "{refused:?}");
        assert_eq!(fresh.jetstream().stream_state("QUIET").unwrap().messages, 1);

        // deleted by someone else: the bus counts on it until it reads the streams again
        fresh.jetstream().delete_stream("ELSE").unwrap();
        let mut batch = bus.batch_stored("t");
        batch.publish("w.else", "x").unwrap();
        let refused = batch.confirm_each().unwrap();
        assert_eq!(refused[0].error, "no stream stores this subject");
        assert!(!refused[0].lasting, "it may be made again");

        // `confirm` reads a refusal as a batch that failed
        let mut batch = bus.batch_stored("t");
        batch.publish("t.full", "again").unwrap();
        let error = batch.confirm().unwrap_err();
        assert!(error.starts_with("publish t.full: maximum messages exceeded"), "{error}");

        // a batch that asks no stream knows nothing of it
        let mut batch = bus.batch();
        batch.publish("t.full", "read by the server, dropped by the stream").unwrap();
        batch.confirm().unwrap();
    }

    #[test]
    #[ignore]
    fn a_connector_learns_whether_a_refusal_lasts() {
        let server = Server::start();
        let js = connect(&server.url()).unwrap().jetstream();
        let plain = Envelope::default();
        let full = StreamConfig {
            name: "FULL".into(),
            subjects: vec!["t.>".into()],
            max_msgs: 1,
            discard: Discard::New,
            ..Default::default()
        };
        js.add_stream(&full).unwrap();
        js.publish_carrying("t.full", "first", &plain).unwrap();
        let refused = js.publish_carrying("t.full", "second", &plain).unwrap_err();
        assert!(refused.error.starts_with("maximum messages exceeded"), "{refused}");
        assert!(!refused.lasting, "a full stream may take it later");
        let refused = js.publish_carrying("u.nowhere", "x", &plain).unwrap_err();
        assert!(!refused.lasting, "a stream for it may be made: {refused}");

        // a message over the stream's own size limit, a sealed stream: never
        let small = json!({"name": "SMALL", "subjects": ["s.>"], "max_msg_size": 16, "storage": "memory"});
        js.api("STREAM.CREATE.SMALL".into(), small.to_string().into()).unwrap();
        let refused = js.publish_carrying("s.big", vec![b'x'; 100], &plain).unwrap_err();
        assert!(refused.lasting, "{refused}");
        let sealed = json!({"name": "SEALED", "subjects": ["z.>"], "storage": "memory"});
        js.api("STREAM.CREATE.SEALED".into(), sealed.to_string().into()).unwrap();
        let mut seal = sealed.clone();
        seal["sealed"] = true.into();
        js.api("STREAM.UPDATE.SEALED".into(), seal.to_string().into()).unwrap();
        let refused = js.publish_carrying("z.sealed", "x", &plain).unwrap_err();
        assert!(refused.lasting, "{refused}");

        let long = format!("t.{}", "a".repeat(crate::subject::MAX_BYTES));
        let refused = js.publish_carrying(&long, "x", &plain).unwrap_err();
        assert!(refused.lasting && refused.error.starts_with("invalid subject"), "{refused}");

        // over the server's limit: with an envelope, or alone
        let limit = js.max_payload();
        let headers = Envelope { headers: vec![("h".into(), "v".repeat(50))], ..Envelope::default() };
        let refused = js.publish_carrying("w.big", vec![b'x'; limit - 10], &headers).unwrap_err();
        assert!(refused.lasting && refused.error.contains("key and headers"), "{refused}");
        let refused = js.publish_carrying("w.big", vec![b'x'; limit + 1], &plain).unwrap_err();
        assert!(refused.lasting, "{refused}");
    }

    #[test]
    #[ignore]
    fn a_stored_batch_past_the_answers_a_context_lends_is_confirmed() {
        // The JetStream context lends 5 000 permits by default, one to each
        // publish until its answer is awaited: a batch that sent more before
        // awaiting any waited for a permit only its own waiting could give back.
        let server = Server::start();
        let bus = connect(&server.url()).unwrap();
        let many = StreamConfig { name: "MANY".into(), subjects: vec!["m.>".into()], ..Default::default() };
        bus.jetstream().add_stream(&many).unwrap();
        let mut batch = bus.batch_stored("m");
        for n in 0..12_000 {
            batch.publish("m.n", n.to_string()).unwrap();
        }
        let started = Instant::now();
        let refused = batch.confirm_each().unwrap();
        assert!(refused.is_empty(), "{refused:?}");
        assert!(started.elapsed() < SEND_WAIT, "{:?}", started.elapsed());
        assert_eq!(bus.jetstream().stream_state("MANY").unwrap().messages, 12_000);
    }

    #[test]
    #[ignore]
    fn the_barrier_comes_back_after_everything_published_before_it() {
        let server = Server::start();
        let bus = connect(&server.url()).unwrap();
        let mut sub = bus.subscribe("t.barrier").unwrap();
        let mut batch = bus.batch();
        for i in 0..5000 {
            batch.publish("t.barrier", format!("{i}")).unwrap();
        }
        batch.confirm().unwrap();
        // The echo left the server after these: they are all here, unwaited.
        for i in 0..5000 {
            let message = sub.next_timeout(Duration::ZERO).unwrap();
            assert_eq!(&message.data[..], format!("{i}").as_bytes());
        }
    }

    #[test]
    #[ignore]
    fn a_batch_that_spans_a_reconnect_fails_its_barrier() {
        let mut server = Server::start();
        let bus = connect(&server.url()).unwrap();
        let link = &bus.0.link;
        let epoch = link.epoch();
        bus.publish("t.lost", "published before the crash").unwrap();
        server.restart();
        until("the bus is back", || link.up() && link.epoch() != epoch);
        // The echo comes back on the new connection, and proves nothing about
        // the old one.
        assert!(wait(link.barrier()).is_ok());
        assert!(
            wait(link.barrier_since(epoch)).is_err(),
            "that publish may be gone"
        );
        // The next batch stands on the new connection.
        let mut batch = bus.batch();
        batch.publish("t.lost", "published after").unwrap();
        batch.confirm().unwrap();
    }

    #[test]
    #[ignore]
    fn one_unsendable_emit_fails_alone_and_nothing_held_needs_no_barrier() {
        let server = Server::start();
        let bus = connect(&server.url()).unwrap();
        let mut batch = bus.batch();
        batch.confirm().unwrap();
        assert!(batch.publish("two words", "x").is_err());
        assert!(
            batch.publish("a\r\nPUB b 0", "x").is_err(),
            "no protocol injection"
        );
        assert!(batch.publish("", "x").is_err());
        assert!(batch.publish("t.big", vec![0u8; 2 << 20]).is_err());
        batch.publish("t.fine", "x").unwrap();
        batch.confirm().unwrap();
    }

    #[test]
    #[ignore]
    fn connect_refuses_while_the_connection_is_down_and_recovers() {
        let mut server = Server::start();
        let url = server.url();
        let bus = connect(&url).unwrap();
        server.child.kill().unwrap();
        server.child.wait().unwrap();
        until("the bus to notice", || !bus.0.link.up());
        assert!(connect(&url).is_err());
        let mut batch = bus.batch();
        batch.publish("t.x", "x").unwrap();
        assert!(batch.confirm().is_err());
        server.child = Server::spawn(Some(server.port), &server.store, &[]).0;
        until("the bus to reconnect", || bus.0.link.up());
        assert!(connect(&url).is_ok());
    }

    /// What is published, put or deleted while the connection is down never
    /// reaches the bus; what is published during a short cut waits for it.
    #[test]
    #[ignore]
    fn nothing_is_handed_to_a_connection_that_is_down() {
        let mut server = Server::start();
        let bus = connect(&server.url()).unwrap();
        let js = bus.jetstream();
        js.add_stream(&StreamConfig { name: "T".into(), subjects: vec!["t.>".into()], ..Default::default() }).unwrap();
        let kv = js.put_key_value(&KvConfig { bucket: "B".into(), ..Default::default() }).unwrap();
        let revision = kv.put("kept", "v").unwrap();
        assert_eq!(js.publish("t.a", "before").unwrap(), 1);
        server.stop();
        until("the bus to notice", || !bus.0.link.up());
        let (js, kv) = (&js, &kv);
        std::thread::scope(|scope| {
            let published: Vec<_> = (0..3).map(|_| scope.spawn(|| js.publish("t.a", "down").unwrap_err())).collect();
            let written = [
                scope.spawn(|| kv.put("put", "v").unwrap_err()),
                scope.spawn(|| kv.put_with("put_with", "v", &[("h", "x")]).unwrap_err()),
                scope.spawn(|| kv.delete("kept").unwrap_err()),
            ];
            for refused in published.into_iter().chain(written) {
                let why = refused.join().unwrap();
                assert!(why.contains("timed out"), "{why}");
            }
        });
        server.start_again();
        until("the bus to reconnect", || bus.0.link.up());
        // behind whatever the client still held
        assert_eq!(js.publish("t.a", "after").unwrap(), 2);
        assert_eq!(kv.put("after", "v").unwrap(), revision + 1);

        server.stop();
        until("the bus to notice", || !bus.0.link.up());
        std::thread::scope(|scope| {
            let published = scope.spawn(|| js.publish("t.a", "during a short cut"));
            std::thread::sleep(Duration::from_secs(1));
            server.start_again();
            assert_eq!(published.join().unwrap(), Ok(3));
        });
    }

    #[test]
    #[ignore]
    fn an_envelope_travels_and_its_id_drops_a_duplicate() {
        let server = Server::start();
        let bus = connect(&server.url()).unwrap();
        bus.read_streams();
        let js = bus.jetstream();
        js.add_stream(&StreamConfig { name: "T".into(), subjects: vec!["t.>".into()], ..Default::default() }).unwrap();
        js.create_pull_consumer("T", "e", &["t.e".to_string()], Duration::ZERO, None).unwrap();
        let puller = js.pull_durable("T", "e", Some("t.e")).unwrap();
        let tp = "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01";
        let sent = Envelope {
            repeats: Vec::new(),
            key: Some("customer-7".into()),
            headers: vec![("eventType".into(), "order.accepted".into()), ("x-correlation-id".into(), "c-1".into())],
            time: Some(1_795_774_500_123),
            id: Some("T:1:0:flow:f".into()),
            implicit: false,
            time_from_field: false,
        };
        // the same emit twice, as a redelivery would make it: stored once,
        // and the second answer says the stream dropped it for a duplicate
        for second in [false, true] {
            let mut batch = bus.batch_stored("t");
            batch.publish("t.e", "{}").unwrap();
            batch.publish_with("t.e", "{}", &Carried(tp, None), &sent).unwrap();
            let answered = batch.confirm_answered().unwrap();
            assert!(answered.refused.is_empty());
            assert_eq!(answered.duplicates, if second { vec![1] } else { vec![] }, "its place in the batch");
        }
        let other = Envelope { id: Some("T:1:1:flow:f".into()), ..Envelope::default() };
        let mut batch = bus.batch_stored("t");
        batch.publish_with("t.e", "{}", &Carried(tp, None), &other).unwrap();
        batch.confirm_each().unwrap();
        let mut got: Vec<Message> = Vec::new();
        let start = Instant::now();
        while start.elapsed() < Duration::from_secs(2) {
            got.extend(puller.round().unwrap());
        }
        assert_eq!(got.len(), 4, "the duplicate was dropped, the plain publishes kept");
        let got: Vec<Message> = got.into_iter().filter(|m| m.header("Nats-Msg-Id").is_some()).collect();
        let mut by_name = sent.clone();
        by_name.headers.sort();
        assert_eq!(got[0].envelope(), by_name, "the headers come back by name");
        assert_eq!(got[0].header("traceparent"), Some(tp), "the trace still fits");
        assert_eq!(got[1].envelope(), other);
        // a standalone connector learns of a duplicate too
        let first = js.publish_carrying("t.c", "{}", &Envelope { id: Some("amqp:q:m-1".into()), ..Envelope::default() }).unwrap();
        let again = js.publish_carrying("t.c", "{}", &Envelope { id: Some("amqp:q:m-1".into()), ..Envelope::default() }).unwrap();
        assert_eq!((first.duplicate, again.duplicate, again.sequence), (false, true, first.sequence));
        // an envelope too large for the server is refused, and only that publish
        let limit = js.max_payload();
        let small = Envelope { headers: vec![("h".into(), "v".repeat(50))], ..Envelope::default() };
        let mut batch = bus.batch_stored("t");
        let full = vec![b'x'; limit - 10];
        assert!(batch.publish_with("t.e", full, &Carried(tp, None), &small).unwrap_err().contains("key and headers"));
        // the trace gives way first: an envelope that fits alone goes untraced
        let near = vec![b'x'; limit - 100];
        batch.publish_with("t.e", near, &Carried(tp, None), &small).unwrap();
        batch.confirm_each().unwrap();
        let mut last = Vec::new();
        let start = Instant::now();
        while last.is_empty() && start.elapsed() < Duration::from_secs(2) {
            last.extend(puller.round().unwrap());
        }
        assert_eq!(last.len(), 1);
        assert_eq!(last[0].header("traceparent"), None);
        assert_eq!(last[0].envelope().headers, small.headers);
    }

    #[test]
    #[ignore]
    fn a_replay_sends_back_what_the_message_carried() {
        let server = Server::start();
        let js = connect(&server.url()).unwrap().jetstream();
        js.add_stream(&StreamConfig { name: "T".into(), subjects: vec!["t.>".into()], ..Default::default() }).unwrap();
        js.create_pull_consumer("T", "r", &["t.in".to_string()], Duration::ZERO, None).unwrap();
        let puller = js.pull_durable("T", "r", Some("t.in")).unwrap();
        let tp = "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01";
        // headers a source let in stay its own on the replay (`implicit`)
        let carried = Envelope {
            repeats: Vec::new(),
            key: Some("k".into()),
            headers: vec![("h".into(), "v".into()), ("h".into(), "w".into())],
            time: Some(5),
            id: None,
            implicit: true,
            time_from_field: true,
        };
        js.publish_replay_with("t.in", "event", &Carried(tp, None), "flow:r", (Some(3), Some(86_400_123)), &carried, "dlq:T:1:0").unwrap();
        let mut got: Vec<Message> = Vec::new();
        let start = Instant::now();
        while got.is_empty() && start.elapsed() < Duration::from_secs(5) {
            got.extend(puller.round().unwrap());
        }
        // both values of the name set twice went back, and read joined
        let joined = vec![("h".into(), "v, w".into())];
        assert_eq!(got[0].envelope(), Envelope { headers: joined, repeats: carried.headers.clone(), ..carried });
        assert_eq!(got[0].replay_for(), Some("flow:r"));
        assert_eq!(got[0].delivery().unwrap().replay_of, Some(3));
    }

    #[test]
    #[ignore]
    fn a_replay_keeps_the_id_and_the_stream_keeps_one_of_two() {
        let server = Server::start();
        let js = connect(&server.url()).unwrap().jetstream();
        js.add_stream(&StreamConfig { name: "T".into(), subjects: vec!["t.>".into()], ..Default::default() }).unwrap();
        js.create_pull_consumer("T", "r", &["t.in".to_string()], Duration::ZERO, None).unwrap();
        let puller = js.pull_durable("T", "r", Some("t.in")).unwrap();
        let trace = Carried("00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01", None);
        // one that came with an id, one that came with none
        let came = Envelope { id: Some("ext-2".into()), ..Envelope::default() };
        let send = |envelope: &Envelope, letter: &str| {
            js.publish_replay_with("t.in", "event", &trace, "flow:r", (Some(1), None), envelope, letter).unwrap()
        };
        assert!(!send(&came, "dlq:T:1:0").duplicate);
        assert!(send(&came, "dlq:T:1:0").duplicate, "a second replay of the letter");
        assert!(!send(&Envelope::default(), "dlq:T:2:0").duplicate);
        let mut got: Vec<Message> = Vec::new();
        let start = Instant::now();
        while got.len() < 2 && start.elapsed() < Duration::from_secs(5) {
            got.extend(puller.round().unwrap());
        }
        assert_eq!(got.len(), 2);
        assert_eq!(got[0].envelope().id.as_deref(), Some("ext-2"));
        assert_eq!(got[0].header(envelope::MSG_ID), Some("dlq:T:1:0"));
        assert_eq!(got[1].envelope().id, None);
        assert!(got[0].envelope().headers.is_empty(), "the runtime's header is no header of the message");
    }

    // A system that is to take each message once knows it by this name.
    #[test]
    #[ignore]
    fn a_message_has_one_name_at_each_delivery_and_for_its_replay_and_no_other_has_it() {
        let server = Server::start();
        let known = Envelope { id: Some("T:1:0:flow:f:00".into()), ..Envelope::default() };
        // a stream made for each bus, its first message without an id, its
        // second one with the same id each time
        let made = || {
            let js = connect_own(&server.url()).unwrap().jetstream();
            js.add_stream(&StreamConfig { name: "T".into(), subjects: vec!["t.>".into()], ..Default::default() }).unwrap();
            js.create_pull_consumer("T", "r", &["t.in".to_string()], Duration::ZERO, None).unwrap();
            js.publish("t.in", "bare").unwrap();
            js.publish_carrying("t.in", "known", &known).unwrap();
            js
        };
        // the names that the next `n` deliveries have, each message given back
        let names = |js: &JetStream, n: usize| {
            let puller = js.pull_durable("T", "r", Some("t.in")).unwrap();
            let (mut seen, mut came) = (std::collections::BTreeSet::new(), Vec::new());
            let start = Instant::now();
            while came.len() < n && start.elapsed() < Duration::from_secs(10) {
                for msg in puller.round().unwrap() {
                    let delivery = msg.delivery().unwrap();
                    seen.insert((String::from_utf8_lossy(&msg.data).into_owned(), msg.name(msg.envelope().id.as_deref()).unwrap()));
                    came.push((String::from_utf8_lossy(&msg.data).into_owned(), delivery));
                    msg.nak().unwrap();
                }
            }
            assert!(came.len() >= n, "{came:?}");
            (seen, came)
        };
        let js = made();
        let (seen, came) = names(&js, 6);
        assert_eq!(seen.len(), 2, "one name each, at three deliveries: {seen:?}");
        assert!(seen.iter().any(|(data, name)| data == "known" && name.starts_with("T:1:0:flow:f:00@")), "{seen:?}");
        // the replay of each, a new message
        let trace = Carried("00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01", None);
        for (data, envelope) in [("bare", Envelope::default()), ("known", known.clone())] {
            let (_, died) = came.iter().find(|(of, _)| of == data).unwrap();
            let of = (Some(died.message()), died.received());
            js.publish_replay_with("t.in", data, &trace, "u", of, &envelope, &format!("dlq:{data}")).unwrap();
        }
        let (again, came) = names(&js, 8);
        assert!(came.iter().any(|(_, delivery)| delivery.stream_seq > 2), "{came:?}");
        assert_eq!(again, seen);
        // a stream made again gives the same sequences to other messages
        js.delete_stream("T").unwrap();
        let (others, _) = names(&made(), 2);
        assert_eq!(others.len(), 2);
        assert!(others.is_disjoint(&seen), "{others:?} {seen:?}");
    }

    #[test]
    #[ignore]
    fn a_replay_names_the_message_that_died() {
        let server = Server::start();
        let js = connect(&server.url()).unwrap().jetstream();
        js.add_stream(&StreamConfig {
            name: "T".into(),
            subjects: vec!["t.>".into()],
            ..Default::default()
        })
        .unwrap();
        js.create_pull_consumer("T", "r", &["t.in".to_string()], Duration::ZERO, None)
            .unwrap();
        let puller = js.pull_durable("T", "r", Some("t.in")).unwrap();
        let tp = "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01";
        let died = js.publish_traced("t.in", "event", &Carried(tp, None)).unwrap();
        let replay = js
            .publish_replay("t.in", "event", &Carried(tp, None), "flow:r", Some(died))
            .unwrap();
        let mut got: Vec<Message> = Vec::new();
        let start = Instant::now();
        while got.len() < 2 && start.elapsed() < Duration::from_secs(5) {
            got.extend(puller.round().unwrap());
        }
        assert_eq!(got.len(), 2);
        assert_eq!(got[0].delivery().unwrap().replay_of, None);
        let d = got[1].delivery().unwrap();
        assert_eq!((d.stream_seq, d.replay_of, d.message()), (replay, Some(died), died));
        // a replay that says no time has its own
        assert_eq!(got[1].received(), d.stored.map(|nanos| nanos / 1_000_000));
        assert_eq!(got[1].header("traceparent"), Some(tp), "still in the trace it died in");
        // for the unit whose letter it is; any other consumer of the subject leaves it
        assert_eq!(got[1].replay_for(), Some("flow:r"));
        assert!(!got[1].replay_elsewhere("flow:r"));
        assert!(got[1].replay_elsewhere("connector:other"));
        assert!(!got[0].replay_elsewhere("connector:other"), "not a replay: everyone's");
        assert_eq!(js.consumer_filters("T", "r").unwrap(), ["t.in"]);
        assert!(js.consumer_filters("T", "missing").is_err());
        // too large to say whose it is: not sent
        let max = js.max_payload();
        let tight = vec![b'x'; max - 30];
        assert!(js.publish_replay("t.in", &tight, &Carried(tp, None), "flow:r", Some(died)).is_err());
    }

    /// A flow that starts again after a panic gives back the messages it took
    /// and did not settle, some of them acked since (`Keeper::nak`): the server
    /// takes the nak of a message still pending, and ignores that of a message
    /// acked, which does not come back.
    #[test]
    #[ignore]
    fn a_consumer_takes_no_nak_after_the_ack() {
        let server = Server::start();
        let js = connect(&server.url()).unwrap().jetstream();
        js.add_stream(&StreamConfig {
            name: "T".into(),
            subjects: vec!["t.>".into()],
            ..Default::default()
        })
        .unwrap();
        js.create_pull_consumer("T", "k", &["t.in".to_string()], Duration::from_secs(30), None)
            .unwrap();
        let puller = js.pull_durable("T", "k", Some("t.in")).unwrap();
        js.publish("t.in", "one").unwrap();
        js.publish("t.in", "two").unwrap();
        let mut first: Vec<Message> = Vec::new();
        let start = Instant::now();
        while first.len() < 2 && start.elapsed() < Duration::from_secs(5) {
            first.extend(puller.round().unwrap());
        }
        assert_eq!(first.len(), 2);
        let keepers: Vec<Keeper> = first.iter().map(Message::keeper).collect();
        first[0].ack().unwrap();
        wait(connect(&server.url()).unwrap().0.link.barrier()).unwrap();
        for keeper in &keepers {
            keeper.nak().unwrap();
        }
        // within 3 s, far inside the ack wait: the second comes back, once
        let mut again = Vec::new();
        let start = Instant::now();
        while start.elapsed() < Duration::from_secs(3) {
            for m in puller.round().unwrap() {
                again.push(m.delivery().unwrap().stream_seq);
                m.ack().unwrap();
            }
        }
        assert_eq!(again, [2], "the nak of the message acked is not taken");
    }

    #[test]
    #[ignore]
    fn a_durable_survives_a_restart_and_keeps_its_place() {
        let mut server = Server::start();
        let js = connect(&server.url()).unwrap().jetstream();
        js.add_stream(&StreamConfig {
            name: "T".into(),
            subjects: vec!["t.>".into()],
            ..Default::default()
        })
        .unwrap();
        let filter = ["t.in".to_string()];
        js.create_pull_consumer("T", "d", &filter, Duration::ZERO, None)
            .unwrap();
        let puller = js.pull_durable("T", "d", Some("t.in")).unwrap();
        assert!(
            js.pull_durable("T", "d", Some("t.other")).is_err(),
            "bound to its subject"
        );
        js.publish("t.in", "one").unwrap();
        let first: Vec<Message> = puller.round().unwrap().collect();
        assert_eq!(first.len(), 1);
        let delivery = first[0].delivery().unwrap();
        assert_eq!((delivery.delivered, delivery.stream_seq, delivery.replay_of), (1, 1, None));
        // the time the stream stored it, which a server gives as it delivers
        let now = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_nanos() as i64;
        let stored = delivery.stored.expect("the time the stream stored it");
        assert!((now - stored).abs() < 60_000_000_000, "stored {stored}, now {now}");
        first[0].ack().unwrap();
        // Let the server take the ack before it goes down.
        wait(connect(&server.url()).unwrap().0.link.barrier()).unwrap();
        server.restart();
        until("the bus is back", || connect(&server.url()).is_ok());
        js.publish("t.in", "two").unwrap();
        until("the next message", || {
            puller
                .round()
                .unwrap()
                .next()
                .is_some_and(|m| &m.data[..] == b"two")
        });
    }

    #[test]
    #[ignore]
    fn a_round_ends_at_the_pull_expiry_and_a_deleted_consumer_fails_the_next() {
        let server = Server::start();
        let js = connect(&server.url()).unwrap().jetstream();
        js.add_stream(&StreamConfig {
            name: "T".into(),
            subjects: vec!["t.>".into()],
            ..Default::default()
        })
        .unwrap();
        let filter = ["t.in".to_string()];
        js.create_pull_consumer("T", "d", &filter, Duration::ZERO, None)
            .unwrap();
        let puller = js.pull_durable("T", "d", None).unwrap();
        let t0 = Instant::now();
        assert_eq!(puller.round().unwrap().count(), 0);
        let idle = t0.elapsed();
        assert!(
            idle >= Duration::from_millis(400) && idle < Duration::from_millis(700),
            "{idle:?}"
        );
        // An idle round ends on the server's word: its request is over.
        assert_eq!(puller.ended.get(), puller.asked.get().number);
        // A deleted consumer is told to the request waiting on it, as a 409.
        let waiting = puller.round().unwrap();
        std::thread::sleep(Duration::from_millis(50));
        js.delete_consumer("T", "d").unwrap();
        assert_eq!(waiting.count(), 0);
        let error = puller.round().err().expect("the consumer is gone");
        assert!(error.contains("consumer gone"), "{error}");
        // and it stays gone, for every round after
        assert_eq!(puller.gone().as_deref(), Some(error.as_str()));
        assert_eq!(puller.round().err().as_deref(), Some(error.as_str()));
    }

    /// What a caller took behind the message it keeps, given back, goes to the
    /// next that asks, in order and once, although a request of the caller's
    /// own waited at the server for its whole time.
    #[test]
    #[ignore]
    fn the_rest_of_a_round_goes_to_the_next_that_asks() {
        let server = Server::start();
        let js = connect(&server.url()).unwrap().jetstream();
        js.add_stream(&StreamConfig {
            name: "T".into(),
            subjects: vec!["t.>".into()],
            ..Default::default()
        })
        .unwrap();
        let (filter, ack_wait) = (["t.in".to_string()], Duration::from_secs(20));
        js.create_pull_consumer("T", "d", &filter, ack_wait, None).unwrap();
        for n in 1..=5 {
            js.publish("t.in", n.to_string()).unwrap();
        }
        let of = |msg: &Message| (String::from_utf8_lossy(&msg.data).into_owned(), msg.delivery().unwrap().delivered);
        let (puller, other) = (js.pull_durable("T", "d", None).unwrap(), js.pull_durable("T", "d", None).unwrap());
        let first = other.round_of(1).unwrap().next().unwrap();
        let mut round = puller.round().unwrap();
        let mut kept: Vec<_> = round.by_ref().take(2).collect();
        assert_eq!(kept.iter().map(of).collect::<Vec<_>>(), [("2".into(), 1), ("3".into(), 1)]);
        // One asked for ahead, which finds nothing: with one message at a time
        // from now on, the server keeps it until it expires, and gives it what
        // another gives back.
        let ahead = puller.ahead().unwrap();
        js.create_pull_consumer_with("T", "d", &filter, ack_wait, None, Some(1)).unwrap();
        first.nak().unwrap();
        let rest = round.rest(Some(ahead));
        assert_eq!(rest.iter().map(of).collect::<Vec<_>>(), [("1".into(), 2), ("4".into(), 1), ("5".into(), 1)]);
        for msg in &rest {
            msg.nak().unwrap();
        }
        for wanted in [("1".into(), 3), ("4".into(), 2), ("5".into(), 2)] {
            let mut one = other.round_of(1).unwrap();
            let msg = one.next().expect("given back");
            assert_eq!(of(&msg), wanted);
            kept.push(msg);
            // it has the one message it asked for: no rest to wait for
            let began = Instant::now();
            assert_eq!(one.rest(None).len(), 0);
            assert!(began.elapsed() < Duration::from_millis(500), "{:?}", began.elapsed());
        }
        assert_eq!(puller.round().unwrap().count(), 0, "none came back to the one that gave them back");
        kept.iter().for_each(|msg| msg.ack().unwrap());
        js.publish("t.in", "6").unwrap();
        assert_eq!(puller.round().unwrap().next().as_ref().map(of), Some(("6".into(), 1)));
    }

    /// A flow's two requests over 40 messages, in a burst smaller than a
    /// round: the round in hand and the one behind give back all 40.
    #[test]
    #[ignore = "starts a nats-server"]
    fn a_stop_gives_back_all_of_a_burst_smaller_than_a_round() {
        let server = Server::start();
        let js = connect(&server.url()).unwrap().jetstream();
        js.add_stream(&StreamConfig { name: "T".into(), subjects: vec!["t.>".into()], ..Default::default() }).unwrap();
        for n in 1..=40 {
            js.publish("t.in", n.to_string()).unwrap();
        }
        let (filter, ack_wait) = (["t.in".to_string()], Duration::from_secs(60));
        let mut short = Vec::new();
        for go in 0..100 {
            let name = format!("d{go}");
            js.create_pull_consumer("T", &name, &filter, ack_wait, None).unwrap();
            let puller = js.pull_durable("T", &name, None).unwrap();
            let mut round = puller.round().unwrap();
            let ahead = puller.ahead().unwrap();
            let first = round.next().is_some() as usize;
            let got = first + round.rest(Some(ahead)).len();
            if got != 40 {
                short.push((go, got));
            }
            js.delete_consumer("T", &name).unwrap();
        }
        assert!(short.is_empty(), "{} of 100 were short: {:?}", short.len(), &short[..short.len().min(8)]);
    }

    /// A server played by the test, for one client and consumer `d` of stream
    /// `T`: the messages and the words on its pulls go out in the order that
    /// the test chooses.
    #[derive(Clone)]
    struct Played {
        /// The client's connection, once it has come, and the subscriptions it
        /// made with their numbers.
        to: Arc<Mutex<Option<std::net::TcpStream>>>,
        subs: Arc<Mutex<Vec<(String, String)>>>,
    }

    impl Played {
        fn send(&self, frame: &str) {
            use std::io::Write;
            self.to.lock().unwrap().as_mut().expect("a client").write_all(frame.as_bytes()).unwrap();
        }

        /// The number of the subscription that takes `subject`.
        fn sid(&self, subject: &str) -> String {
            let takes = |pattern: &str| match pattern.strip_suffix('*') {
                Some(head) => subject.starts_with(head),
                None => pattern == subject,
            };
            let subs = self.subs.lock().unwrap();
            subs.iter().find(|(pattern, _)| takes(pattern)).expect("a subscription").1.clone()
        }

        /// Answer what one client says, and hand the reply subject of each of
        /// its pull requests to `asked`.
        fn serve(self, listener: std::net::TcpListener, asked: std::sync::mpsc::Sender<String>) {
            use std::io::{BufRead, BufReader, Read};
            let to = listener.accept().unwrap().0;
            let mut from = BufReader::new(to.try_clone().unwrap());
            *self.to.lock().unwrap() = Some(to);
            let info = "{\"server_id\":\"t\",\"version\":\"2.11.10\",\"proto\":1,\"headers\":true,\"max_payload\":1048576}";
            self.send(&format!("INFO {info}\r\n"));
            let mut line = String::new();
            while from.read_line(&mut line).unwrap_or(0) > 0 {
                let words: Vec<&str> = line.split_whitespace().collect();
                match words[..] {
                    ["PING"] => self.send("PONG\r\n"),
                    ["SUB", subject, .., sid] => self.subs.lock().unwrap().push((subject.into(), sid.into())),
                    ["PUB" | "HPUB", subject, .., length] => {
                        let mut body = vec![0; length.parse::<usize>().unwrap() + 2];
                        from.read_exact(&mut body).unwrap();
                        // with a reply subject, when it has one
                        let reply = if words.len() > 3 { words[2] } else { "" };
                        match subject {
                            "$JS.API.CONSUMER.INFO.T.d" => {
                                let info = "{\"config\":{}}";
                                self.send(&format!("MSG {reply} {} {}\r\n{info}\r\n", self.sid(reply), info.len()));
                            }
                            "$JS.API.CONSUMER.MSG.NEXT.T.d" => drop(asked.send(reply.to_string())),
                            _ => {}
                        }
                    }
                    _ => {}
                }
                line.clear();
            }
        }
    }

    struct Pulls {
        server: Played,
        asked: std::sync::mpsc::Receiver<String>,
    }

    impl Pulls {
        /// A puller of `d` on a server that the test plays.
        fn played() -> (Bus, Pulls, Puller) {
            let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
            let url = format!("nats://{}", listener.local_addr().unwrap());
            let (requests, asked) = std::sync::mpsc::channel();
            let server = Played { to: Arc::default(), subs: Arc::default() };
            let serving = server.clone();
            std::thread::spawn(move || serving.serve(listener, requests));
            let bus = connect_own(&url).unwrap();
            let puller = bus.jetstream().pull_durable("T", "d", None).unwrap();
            (bus, Pulls { server, asked }, puller)
        }

        /// The subject that the next request is answered on.
        fn request(&self) -> String {
            self.asked.recv_timeout(Duration::from_secs(10)).expect("a pull request")
        }

        /// The messages `which` of the stream, brought by the request `on`.
        fn brings(&self, on: &str, which: std::ops::RangeInclusive<u64>) {
            for n in which {
                let (body, ack) = (n.to_string(), format!("$JS.ACK.T.d.1.{n}.{n}.0.0"));
                self.server.send(&format!("MSG {on} {} {ack} {}\r\n{body}\r\n", self.server.sid(on), body.len()));
            }
        }

        /// The server's word that the request `on` is over.
        fn ends(&self, on: &str, word: &str) {
            let head = format!("NATS/1.0 {word}\r\n\r\n");
            self.server.send(&format!("HMSG {on} {} {1} {1}\r\n{head}\r\n", self.server.sid(on), head.len()));
        }
    }

    const PENDING: &str = "408 Requests Pending";
    const NO_MORE: &str = "404 No Messages";

    fn bodies(messages: &[Message]) -> Vec<u64> {
        messages.iter().map(|m| String::from_utf8_lossy(&m.data).parse().unwrap()).collect()
    }

    /// The server refuses the request asked ahead while it is still bringing
    /// the messages of the first: the rest goes on until the first is over.
    #[test]
    fn the_word_on_the_request_ahead_does_not_end_the_one_before_it() {
        let (_bus, pulls, puller) = Pulls::played();
        let mut round = puller.round().unwrap();
        let ahead = puller.ahead().unwrap();
        let (n, behind) = (pulls.request(), pulls.request());
        pulls.brings(&n, 1..=1);
        pulls.ends(&behind, PENDING);
        pulls.brings(&n, 2..=40);
        pulls.ends(&n, NO_MORE);
        assert_eq!(bodies(&[round.next().unwrap()]), [1]);
        assert_eq!(bodies(&round.rest(Some(ahead))), (2..=40).collect::<Vec<_>>());
    }

    /// A request that has brought all it asked for is over with no word from
    /// the server, and the rest does not wait for one.
    #[test]
    fn a_rest_ends_as_a_request_has_brought_all_it_asked_for() {
        let rested = |_| {
            let (_bus, pulls, puller) = Pulls::played();
            let mut round = puller.round().unwrap();
            let ahead = puller.ahead().unwrap();
            let (n, behind) = (pulls.request(), pulls.request());
            pulls.brings(&n, 1..=1);
            pulls.ends(&behind, PENDING);
            pulls.brings(&n, 2..=64);
            assert_eq!(bodies(&[round.next().unwrap()]), [1]);
            let began = Instant::now();
            assert_eq!(round.rest(Some(ahead)).len(), 63);
            began.elapsed()
        };
        // one that waits takes three quarters of a second each time; a slow
        // machine has five tries to be quicker once
        let quickest = (0..5).map(rested).min().unwrap();
        assert!(quickest < Duration::from_millis(600), "{quickest:?}");
    }

    /// The request ahead still waits as the first is over: the rest goes on
    /// until its word, and has what it brings.
    #[test]
    fn a_rest_waits_for_the_request_ahead() {
        let (_bus, pulls, puller) = Pulls::played();
        let mut round = puller.round().unwrap();
        let ahead = puller.ahead().unwrap();
        let (n, behind) = (pulls.request(), pulls.request());
        pulls.brings(&n, 1..=3);
        pulls.ends(&n, NO_MORE);
        assert_eq!(bodies(&[round.next().unwrap()]), [1]);
        let later = std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(50));
            pulls.brings(&behind, 4..=4);
            pulls.ends(&behind, NO_MORE);
        });
        assert_eq!(bodies(&round.rest(Some(ahead))), [2, 3, 4]);
        later.join().unwrap();
    }

    /// A round that ended on the word of the request ahead leaves its own
    /// request bringing: a rest asked for in a later round waits for it too.
    #[test]
    fn a_rest_waits_for_a_request_of_an_earlier_round() {
        let (_bus, pulls, puller) = Pulls::played();
        let mut first = puller.round().unwrap();
        let mut second = puller.ahead().unwrap();
        let (one, two) = (pulls.request(), pulls.request());
        pulls.brings(&one, 1..=1);
        pulls.ends(&two, PENDING);
        pulls.brings(&one, 2..=30);
        assert_eq!(first.by_ref().count(), 1);
        let mut third = puller.ahead().unwrap();
        assert_eq!(second.by_ref().count(), 0);
        let three = pulls.request();
        assert_eq!(bodies(&[third.next().unwrap()]), [2]);
        let later = std::thread::spawn(move || {
            pulls.ends(&three, PENDING);
            std::thread::sleep(Duration::from_millis(50));
            pulls.brings(&one, 31..=40);
            pulls.ends(&one, NO_MORE);
        });
        assert_eq!(bodies(&third.rest(None)), (3..=40).collect::<Vec<_>>());
        later.join().unwrap();
    }

    /// A consumer deleted while no pull waits on it is said to no one, and the
    /// server drops each pull that follows without a word (nats-server
    /// 2.10.24), or answers it with a 503 (2.10.29): the puller asks whether
    /// it is still there. The same for a stream deleted, and for a stream made
    /// again in its place, which has no such consumer.
    #[test]
    #[ignore]
    fn a_consumer_deleted_between_two_pulls_fails_a_round_all_the_same() {
        let server = Server::start();
        let js = connect(&server.url()).unwrap().jetstream();
        let config = StreamConfig {
            name: "T".into(),
            subjects: vec!["t.>".into()],
            ..Default::default()
        };
        js.add_stream(&config).unwrap();
        let filter = ["t.in".to_string()];
        js.create_pull_consumer("T", "d", &filter, Duration::ZERO, None).unwrap();
        let puller = js.pull_durable("T", "d", None).unwrap();
        js.delete_consumer("T", "d").unwrap();
        let t0 = Instant::now();
        assert_eq!(puller.round().unwrap().count(), 0);
        let error = puller.round().err().expect("the consumer is gone");
        assert!(t0.elapsed() < Duration::from_secs(2), "{:?}", t0.elapsed());
        assert_eq!(error, "consumer gone: consumer not found");

        js.create_pull_consumer("T", "e", &filter, Duration::ZERO, None).unwrap();
        let puller = js.pull_durable("T", "e", None).unwrap();
        js.delete_stream("T").unwrap();
        js.add_stream(&config).unwrap();
        assert_eq!(puller.round().unwrap().count(), 0);
        let error = puller.round().err().expect("the consumer is gone");
        assert_eq!(error, "consumer gone: consumer not found");

        js.create_pull_consumer("T", "f", &filter, Duration::ZERO, None).unwrap();
        let puller = js.pull_durable("T", "f", None).unwrap();
        js.delete_stream("T").unwrap();
        assert_eq!(puller.round().unwrap().count(), 0);
        let error = puller.round().err().expect("the consumer is gone");
        assert_eq!(error, "consumer gone: stream not found");
    }

    /// A server that answers nothing for a while does not make a consumer
    /// gone: only its word that it has none does.
    #[test]
    #[ignore]
    fn a_server_that_answers_nothing_does_not_make_a_consumer_gone() {
        let server = Server::start();
        let js = connect(&server.url()).unwrap().jetstream();
        js.add_stream(&StreamConfig {
            name: "T".into(),
            subjects: vec!["t.>".into()],
            ..Default::default()
        })
        .unwrap();
        let filter = ["t.in".to_string()];
        js.create_pull_consumer("T", "d", &filter, Duration::ZERO, None).unwrap();
        let puller = js.pull_durable("T", "d", None).unwrap();
        server.freeze(true);
        assert_eq!(puller.round().unwrap().count(), 0);
        server.freeze(false);
        assert!(puller.gone().is_none());
        js.publish("t.in", "one").unwrap();
        until("the message", || puller.round().unwrap().next().is_some_and(|m| &m.data[..] == b"one"));
    }

    /// How many requests of the durable `d` wait at the server.
    fn waiting(js: &JetStream) -> i64 {
        js.api("CONSUMER.INFO.T.d".into(), Bytes::new()).unwrap()["num_waiting"].as_i64().unwrap()
    }

    /// A server that stalls for several rounds finds one request when it goes
    /// on, and the rounds after it have one each. A loop that asks for a round
    /// ahead has its two again as soon as the late ones are answered.
    #[test]
    #[ignore]
    fn a_server_that_stalled_has_no_more_requests_than_before() {
        let server = Server::start();
        let js = connect(&server.url()).unwrap().jetstream();
        js.add_stream(&StreamConfig {
            name: "T".into(),
            subjects: vec!["t.>".into()],
            ..Default::default()
        })
        .unwrap();
        let filter = ["t.in".to_string()];
        js.create_pull_consumer("T", "d", &filter, Duration::ZERO, None).unwrap();
        let puller = js.pull_durable("T", "d", None).unwrap();
        server.freeze(true);
        for _ in 0..3 {
            assert_eq!(puller.round().unwrap().count(), 0);
        }
        server.freeze(false);
        for _ in 0..20 {
            std::thread::sleep(Duration::from_millis(20));
            assert!(waiting(&js) <= 1, "one round after another");
        }
        js.publish("t.in", "one").unwrap();
        until("the message", || puller.round().unwrap().next().is_some_and(|m| &m.data[..] == b"one"));

        let mut round = puller.round().unwrap();
        server.freeze(true);
        for turn in 0..10 {
            if turn == 3 {
                server.freeze(false);
            }
            let ahead = puller.ahead().unwrap();
            if turn > 4 {
                assert!(waiting(&js) <= 2, "a round ahead");
            }
            assert_eq!(std::mem::replace(&mut round, ahead).count(), 0);
        }
    }

    /// The rounds of a loop while the bus is away ask it for nothing: no
    /// request waits there when it is back.
    #[test]
    #[ignore]
    fn a_bus_that_was_away_has_no_request_of_that_time() {
        let mut server = Server::start();
        let js = connect(&server.url()).unwrap().jetstream();
        js.add_stream(&StreamConfig {
            name: "T".into(),
            subjects: vec!["t.>".into()],
            ..Default::default()
        })
        .unwrap();
        let filter = ["t.in".to_string()];
        js.create_pull_consumer("T", "d", &filter, Duration::ZERO, None).unwrap();
        let puller = js.pull_durable("T", "d", None).unwrap();
        server.stop();
        until("the connection is down", || !puller.link.up());
        for _ in 0..3 {
            assert_eq!(puller.round().unwrap().count(), 0);
        }
        server.start_again();
        until("the connection is back", || puller.link.up());
        assert_eq!((0..10).map(|_| waiting(&js)).max(), Some(0));
        js.publish("t.in", "one").unwrap();
        assert!(puller.round().unwrap().next().is_some());
    }

    /// A round ends on the word that its own request is over, or one sent
    /// behind it, and not on that of one sent before it.
    #[test]
    #[ignore]
    fn the_end_of_an_older_request_does_not_end_a_round() {
        let server = Server::start();
        let js = connect(&server.url()).unwrap().jetstream();
        js.add_stream(&StreamConfig {
            name: "T".into(),
            subjects: vec!["t.>".into()],
            ..Default::default()
        })
        .unwrap();
        let filter = ["t.in".to_string()];
        js.create_pull_consumer("T", "d", &filter, Duration::ZERO, None).unwrap();
        let puller = js.pull_durable("T", "d", None).unwrap();
        // a request behind the last, as `ahead` sends it, that the server
        // keeps for `expires`
        let (soon, long) = (Duration::from_millis(1), Duration::from_secs(20));
        let ask = |expires| {
            puller.asked.set(Asked { left: 0, ..puller.asked.get() });
            puller.round_with(64, pull_request_within(64, expires).into(), long).unwrap()
        };
        let (_older, mut round) = (ask(soon), ask(long));
        until("the older one is over", || waiting(&js) == 1);
        js.publish("t.in", "one").unwrap();
        assert_eq!(round.next().map(|m| m.data.to_vec()), Some(b"one".to_vec()));
        assert_eq!(round.count(), 0);

        let (round, behind, began) = (ask(long), ask(soon), Instant::now());
        assert_eq!((round.count(), behind.count()), (0, 0));
        assert!(began.elapsed() < long / 2, "{:?}", began.elapsed());
    }

    /// A request that no one took, for a consumer that was not there when it
    /// came and is there again, is sent again within a few rounds.
    #[test]
    #[ignore]
    fn a_request_that_is_lost_is_sent_again() {
        let server = Server::start();
        let js = connect(&server.url()).unwrap().jetstream();
        js.add_stream(&StreamConfig {
            name: "T".into(),
            subjects: vec!["t.>".into()],
            ..Default::default()
        })
        .unwrap();
        let filter = ["t.in".to_string()];
        js.create_pull_consumer("T", "d", &filter, Duration::ZERO, None).unwrap();
        let puller = js.pull_durable("T", "d", None).unwrap();
        js.delete_consumer("T", "d").unwrap();
        let round = puller.round().unwrap();
        wait(puller.link.barrier()).unwrap();
        js.create_pull_consumer("T", "d", &filter, Duration::ZERO, None).unwrap();
        js.publish("t.in", "one").unwrap();
        assert_eq!(round.count(), 0);
        assert!(puller.gone().is_none(), "it is there");
        until("the message", || puller.round().unwrap().next().is_some_and(|m| &m.data[..] == b"one"));
    }

    /// A request that no one took is over once the server says so (a 503, as
    /// for any subject that nobody listens on): the round after it sends one
    /// of its own, and does not wait on that one.
    #[test]
    #[ignore]
    fn a_request_that_no_one_took_is_over() {
        let server = Server::start();
        let js = connect(&server.url()).unwrap().jetstream();
        js.add_stream(&StreamConfig {
            name: "T".into(),
            subjects: vec!["t.>".into()],
            ..Default::default()
        })
        .unwrap();
        let filter = ["t.in".to_string()];
        js.create_pull_consumer("T", "d", &filter, Duration::ZERO, None).unwrap();
        let mut puller = js.pull_durable("T", "d", None).unwrap();
        js.publish("t.in", "one").unwrap();
        let next = std::mem::replace(&mut puller.next, "nobody.listens".into());
        assert_eq!(puller.round().unwrap().count(), 0);
        puller.next = next;
        assert!(puller.round().unwrap().next().is_some_and(|m| &m.data[..] == b"one"));
    }

    #[test]
    #[ignore]
    fn a_durable_takes_its_max_ack_pending_and_gives_it_back() {
        let server = Server::start();
        let js = connect(&server.url()).unwrap().jetstream();
        js.add_stream(&StreamConfig {
            name: "T".into(),
            subjects: vec!["t.>".into()],
            ..Default::default()
        })
        .unwrap();
        let filter = ["t.in".to_string()];
        let pending = |js: &JetStream| {
            let info = js.api("CONSUMER.INFO.T.d".into(), Bytes::new()).unwrap();
            info["config"]["max_ack_pending"].as_i64().unwrap_or(-1)
        };
        js.create_pull_consumer_with("T", "d", &filter, Duration::from_secs(30), None, Some(1))
            .unwrap();
        assert_eq!(pending(&js), 1);
        // The same durable created again without it is updated to the default.
        js.create_pull_consumer("T", "d", &filter, Duration::from_secs(30), None)
            .unwrap();
        assert_ne!(pending(&js), 1);
        js.create_pull_consumer_with("T", "d", &filter, Duration::from_secs(30), None, Some(1))
            .unwrap();
        assert_eq!(pending(&js), 1);
        // In progress is an answer like an ack: it leaves the message pending.
        let puller = js.pull_durable("T", "d", Some("t.in")).unwrap();
        js.publish("t.in", "one").unwrap();
        let message = puller.round_of(1).unwrap().next().expect("delivered");
        message.in_progress().unwrap();
        let info = js.api("CONSUMER.INFO.T.d".into(), Bytes::new()).unwrap();
        assert_eq!(info["num_ack_pending"], 1);
        message.ack().unwrap();
    }

    /// Every consumer of a stream is listed, past a page of the server's,
    /// with the metadata it was made with.
    #[test]
    #[ignore]
    fn a_consumer_of_a_stream_is_listed_with_its_metadata() {
        let server = Server::start();
        let js = connect(&server.url()).unwrap().jetstream();
        js.add_stream(&StreamConfig {
            name: "T".into(),
            subjects: vec!["t.>".into()],
            ..Default::default()
        })
        .unwrap();
        let filter = ["t.in".to_string()];
        assert!(js.consumers("T").unwrap().consumers.is_empty(), "none yet");
        for n in 0..300 {
            js.create_pull_consumer("T", &format!("c{n}"), &filter, Duration::from_secs(30), None).unwrap();
        }
        js.create_pull_consumer_as("T", "detect-seq-41-00ff", &filter, Duration::from_secs(30), Some(1), None, &[("vejas_unit", "detect:seq"), ("vejas_term", "41-00ff")])
            .unwrap();
        let all = js.consumers("T").unwrap().consumers;
        assert_eq!(all.len(), 301, "past the server's page of 256");
        let tagged: Vec<&Value> = all.iter().filter(|c| c["config"]["metadata"]["vejas_unit"] == "detect:seq").collect();
        assert_eq!(tagged.len(), 1);
        assert_eq!(tagged[0]["name"], "detect-seq-41-00ff");
        assert_eq!(tagged[0]["config"]["metadata"]["vejas_term"], "41-00ff");
        // listed with what the floor and the age are read from
        assert_eq!(consumer_floor(tagged[0]), 0);
        assert!(consumer_created(tagged[0]).is_some(), "{}", tagged[0]["created"]);
    }

    /// The connection a consumer is read on gives up a server that says
    /// nothing and closes nothing (SIGSTOP, as a machine that vanished), and
    /// comes back once the server does.
    #[test]
    #[ignore]
    fn consumer_connection_gives_up_a_server_that_says_nothing() {
        let server = Server::start();
        let url = server.url();
        let _bus = connect(&url).unwrap();
        server.freeze(true);
        let frozen = Instant::now();
        while away_since(&url).is_none() {
            assert!(frozen.elapsed() < Duration::from_secs(35), "still taken for connected {:?} into the freeze", frozen.elapsed());
            std::thread::sleep(Duration::from_millis(200));
        }
        server.freeze(false);
        let thawed = Instant::now();
        while away_since(&url).is_some() {
            assert!(thawed.elapsed() < Duration::from_secs(10), "not connected again {:?} after the server went on", thawed.elapsed());
            std::thread::sleep(Duration::from_millis(100));
        }
    }

    /// The objects of a store, each with the metadata it was stored with, those
    /// of some names alone, and one of them deleted, here then by the NATS
    /// client, which leaves its description.
    #[test]
    #[ignore]
    fn objects_are_held_with_their_metadata_and_deleted() {
        let server = Server::start();
        let js = connect(&server.url()).unwrap().jetstream();
        let store = js.object_store("S").unwrap();
        assert!(store.held(|_| true).unwrap().is_empty(), "an empty store holds nothing");
        store.put("detect:seq", b"plain").unwrap();
        store.put_with("detect:seq/41-00ff", b"held", &[("vejas_seq", "12")]).unwrap();
        store.put("detect:other", b"another unit").unwrap();
        let names = |store: &Objects| {
            let mut names: Vec<String> = store.held(|_| true).unwrap().into_iter().map(|o| o.name).collect();
            names.sort();
            names
        };
        assert_eq!(names(&store), ["detect:other", "detect:seq", "detect:seq/41-00ff"]);
        let seq_of = |store: &Objects, name: &str| {
            store.held(|held| held == name).unwrap().pop().and_then(|o| o.metadata.get("vejas_seq").cloned())
        };
        assert_eq!(seq_of(&store, "detect:seq/41-00ff").as_deref(), Some("12"));
        assert_eq!(seq_of(&store, "detect:seq"), None, "stored without");
        // stored again: the metadata is the new one's
        store.put_with("detect:seq/41-00ff", b"later", &[("vejas_seq", "40")]).unwrap();
        assert_eq!(seq_of(&store, "detect:seq/41-00ff").as_deref(), Some("40"));
        store.delete("detect:seq").unwrap();
        assert_eq!(names(&store), ["detect:other", "detect:seq/41-00ff"], "a deleted object is not held");
        assert_eq!(store.get("detect:seq").unwrap(), None);
        assert_eq!(store.get("detect:seq/41-00ff").unwrap().as_deref(), Some(b"later".as_slice()));
        // and nothing is left of it: a description and one part for each of the two others
        assert_eq!(js.stream_state("OBJ_S").unwrap().messages, 4);
        wait(store.store.delete("detect:other")).unwrap();
        assert_eq!(js.subjects_held("OBJ_S", "$O.S.M.*").unwrap().len(), 2);
        assert_eq!(names(&store), ["detect:seq/41-00ff"]);
    }

    /// An object of more parts than go unanswered at once, stored here and by
    /// the NATS client: the same record but for its name, its id and its time,
    /// and the parts of the former are gone once it is stored again.
    #[test]
    #[ignore]
    fn objects_are_written_as_the_nats_client_writes_them() {
        let server = Server::start();
        let js = connect(&server.url()).unwrap().jetstream();
        let store = js.object_store("S").unwrap();
        for size in [0, 1, PART - 1, PART, PART + 1, 40 * PART] {
            let bytes: Vec<u8> = (0..size as u32).map(|i| (i % 251) as u8).collect();
            store.put_with("here", &bytes, &[("vejas_seq", "12")]).unwrap();
            let meta = object_store::ObjectMetadata {
                name: "there".to_string(),
                metadata: [("vejas_seq".to_string(), "12".to_string())].into(),
                ..Default::default()
            };
            wait(store.store.put(meta, &mut bytes.as_slice())).unwrap();
            let record = |name: &str| {
                let mut info = wait(store.store.info(name)).unwrap();
                (info.name, info.nuid, info.modified) = (String::new(), String::new(), None);
                info
            };
            assert_eq!(record("here"), record("there"), "{size} bytes");
            // the client's read checks the digest
            assert_eq!(store.get("here").unwrap().as_deref(), Some(bytes.as_slice()), "{size} bytes");
            assert_eq!(store.get("there").unwrap().as_deref(), Some(bytes.as_slice()), "{size} bytes");
            assert!(js.shared().link.parts.plain.lock().unwrap().is_empty(), "read a part a request");
            let parts = 2 * size.div_ceil(PART) as u64;
            assert_eq!(js.stream_state("OBJ_S").unwrap().messages, 2 + parts, "{size} bytes");
        }
    }

    /// A part that the bus refuses fails the write, and leaves no part behind.
    #[test]
    #[ignore]
    fn objects_that_the_bus_refuses_a_part_of_leave_none() {
        let server = Server::start();
        let js = connect(&server.url()).unwrap().jetstream();
        let store = js.object_store("S").unwrap();
        let mut config = wait(js.shared().js.get_stream("OBJ_S")).unwrap().cached_info().config.clone();
        config.max_bytes = 3_000_000;
        config.discard = jetstream::stream::DiscardPolicy::New;
        wait(js.shared().js.update_stream(config)).unwrap();
        store.put("kept", b"before").unwrap();
        assert!(store.put("big", &vec![7; 40 * PART]).is_err());
        assert_eq!(store.get("big").unwrap(), None);
        assert_eq!(js.stream_state("OBJ_S").unwrap().messages, 2, "the parts of the object kept, and its record");
        assert_eq!(store.get("kept").unwrap().as_deref(), Some(b"before".as_slice()));
    }

    /// A bus that stops answering while an object is on its way: the write
    /// fails after a few waits, not after one for each part on its way.
    #[test]
    #[ignore]
    fn objects_on_their_way_to_a_bus_that_stops_answering_fail_soon() {
        let server = Server::start();
        let js = connect(&server.url()).unwrap().jetstream();
        let store = js.object_store("S").unwrap();
        let bytes = vec![7; 400 * PART];
        std::thread::scope(|scope| {
            let put = scope.spawn(|| (store.put("big", &bytes), Instant::now()));
            while js.stream_state("OBJ_S").unwrap().messages < 40 {
                std::thread::sleep(Duration::from_millis(1));
            }
            server.freeze(true);
            let frozen = Instant::now();
            assert!(!put.is_finished(), "the object was stored before the bus froze");
            let (stored, ended) = put.join().unwrap();
            server.freeze(false);
            assert!(stored.is_err());
            assert!(ended - frozen < Duration::from_secs(14), "{:?}", ended - frozen);
            println!("failed {:?} after the bus froze: {stored:?}", ended - frozen);
        });
    }

    /// Read `big` while `meanwhile` runs, once the consumer of its parts is
    /// made: what the read gave, and how long after `meanwhile` began.
    fn get_while(js: &JetStream, store: &Objects, meanwhile: impl FnOnce()) -> (Result<Option<Vec<u8>>, Unread>, Duration) {
        std::thread::scope(|scope| {
            let get = scope.spawn(|| (store.get("big"), Instant::now()));
            while js.stream_state("OBJ_S").unwrap().consumers == 0 {
                assert!(!get.is_finished(), "read before it was seen");
                std::thread::sleep(Duration::from_millis(1));
            }
            let began = Instant::now();
            meanwhile();
            let (read, ended) = get.join().unwrap();
            (read, ended.saturating_duration_since(began))
        })
    }

    #[test]
    #[ignore]
    fn an_object_whose_bus_stops_answering_as_it_is_read_fails_soon() {
        let server = Server::start();
        let js = connect(&server.url()).unwrap().jetstream();
        let store = js.object_store("S").unwrap();
        store.put("big", &vec![7; 400 * PART]).unwrap();
        let (read, took) = get_while(&js, &store, || server.freeze(true));
        server.freeze(false);
        assert!(matches!(read, Err(Unread::Failed(_))), "{:?}", read.map(|bytes| bytes.map(|b| b.len())));
        // a part is waited for, and the description by the client when none came
        assert!(took < 2 * NO_PROGRESS + Duration::from_secs(4), "{took:?}");
    }

    #[test]
    #[ignore]
    fn an_object_stored_again_as_it_is_read_is_not_gone_for_good() {
        let server = Server::start();
        let js = connect(&server.url()).unwrap().jetstream();
        let store = js.object_store("S").unwrap();
        store.put("big", &vec![7; 400 * PART]).unwrap();
        let (read, _) = get_while(&js, &store, || store.put("big", b"another").unwrap());
        let error = read.map(|bytes| bytes.map(|b| b.len())).unwrap_err();
        assert!(!error.for_good(), "{error}");
        assert_eq!(store.get("big").unwrap().as_deref(), Some(&b"another"[..]));
    }

    /// A user that may make a consumer of a store and not pull from it reads
    /// its objects as the NATS client does.
    #[test]
    #[ignore]
    fn an_object_is_read_by_the_client_when_its_parts_may_not_be_asked_for() {
        let conf = std::env::temp_dir().join(format!("vejas-bus-nonext-{}.conf", std::process::id()));
        let users = "authorization {\n  users = [\n    { user: \"rt\", password: \"rt\", permissions: { publish: { deny: [\"$JS.API.CONSUMER.MSG.NEXT.OBJ_S.*\"] } } }\n  ]\n}\n";
        std::fs::write(&conf, users).unwrap();
        let server = Server::start_with(&["-c", conf.to_str().unwrap()]);
        let _ = std::fs::remove_file(&conf);
        let js = connect(&format!("nats://rt:rt@127.0.0.1:{}", server.port())).unwrap().jetstream();
        let store = js.object_store("S").unwrap();
        let bytes = vec![7; 3 * PART];
        store.put("big", &bytes).unwrap();
        assert_eq!(store.get("big").unwrap().as_deref(), Some(bytes.as_slice()));
        let unread = || js.shared().link.parts.plain.lock().unwrap().get("S").copied();
        assert_eq!(unread(), Some(1), "one read that went without says nothing yet");
        assert_eq!(store.get("big").unwrap().as_deref(), Some(bytes.as_slice()));
        assert_eq!(unread(), Some(UNREAD_BY_PARTS));
        let asked = Instant::now();
        assert_eq!(store.get("big").unwrap().as_deref(), Some(bytes.as_slice()));
        assert!(asked.elapsed() < NO_PROGRESS / 2, "waited again: {:?}", asked.elapsed());
    }

    /// A consumer with a message under way is shared for all a reader knows,
    /// and what a process first finds of a consumer holds for its later
    /// readers: a reload is not a start.
    #[test]
    #[ignore]
    fn a_reader_looks_at_its_consumer_as_it_first_starts_to_read_it() {
        let server = Server::start();
        let js = connect(&server.url()).unwrap().jetstream();
        js.add_stream(&StreamConfig { name: "T".into(), subjects: vec!["t.>".into()], ..Default::default() }).unwrap();
        for name in ["busy", "quiet"] {
            js.create_pull_consumer("T", name, &["t.in".to_string()], Duration::from_secs(30), None).unwrap();
        }
        js.publish("t.in", "one").unwrap();
        let shared_with_another = |name: &str| {
            let puller = js.pull_durable("T", name, None).unwrap().alone();
            puller.followed.as_ref().unwrap().get().beside.may_be()
        };
        assert!(!shared_with_another("quiet"));
        let former = js.pull_durable("T", "busy", None).unwrap();
        let message = former.round_of(1).unwrap().next().unwrap();
        assert!(shared_with_another("busy"));
        // given back, it is counted as under way still
        message.nak().unwrap();
        let info = js.api("CONSUMER.INFO.T.busy".into(), Bytes::new()).unwrap();
        assert_eq!(info["num_ack_pending"], 1);
        // what is under way at a later look changes nothing
        drop(former);
        let _held = js.pull_durable("T", "quiet", None).unwrap().round_of(1).unwrap().next().unwrap();
        assert!(!shared_with_another("quiet"));
    }

    /// The consumer that read an object's parts is asked away, and nobody
    /// waits for the answer: a user that may not ask reads as soon.
    #[test]
    #[ignore]
    fn an_object_read_by_its_parts_waits_for_no_answer_to_the_deletion() {
        let conf = std::env::temp_dir().join(format!("vejas-bus-nodelete-{}.conf", std::process::id()));
        let users = "authorization {\n  users = [\n    { user: \"rt\", password: \"rt\", permissions: { publish: { deny: [\"$JS.API.CONSUMER.DELETE.OBJ_S.*\"] } } }\n    { user: \"all\", password: \"all\" }\n  ]\n}\n";
        std::fs::write(&conf, users).unwrap();
        let server = Server::start_with(&["-c", conf.to_str().unwrap()]);
        let _ = std::fs::remove_file(&conf);
        let bytes = vec![7; 3 * PART];
        for (user, left) in [("all", 0), ("rt", 1)] {
            let js = connect(&format!("nats://{user}:{user}@127.0.0.1:{}", server.port())).unwrap().jetstream();
            let store = js.object_store("S").unwrap();
            store.put("big", &bytes).unwrap();
            let asked = Instant::now();
            assert_eq!(store.get("big").unwrap().as_deref(), Some(bytes.as_slice()));
            assert!(asked.elapsed() < NO_PROGRESS / 2, "{user} waited: {:?}", asked.elapsed());
            let start = Instant::now();
            while js.consumers("OBJ_S").unwrap().consumers.len() != left {
                assert!(start.elapsed() < Duration::from_secs(5), "{user}: {left} consumers are left");
                std::thread::sleep(Duration::from_millis(10));
            }
        }
    }

    /// `parts` parts of 1000 bytes and one of 10 on `$O.<bucket>.C.<nuid>`,
    /// as a write that stopped before its description leaves them.
    fn leave_parts(js: &JetStream, bucket: &str, nuid: &str, parts: usize) {
        let subject = format!("$O.{bucket}.C.{nuid}");
        for _ in 0..parts {
            js.publish(&subject, [7; 1000]).unwrap();
        }
        js.publish(&subject, [7; 10]).unwrap();
    }

    fn parts_of(js: &JetStream, bucket: &str) -> Vec<String> {
        let mut subjects = js.subjects_held(&format!("OBJ_{bucket}"), &format!("$O.{bucket}.C.*")).unwrap();
        subjects.sort();
        subjects
    }

    const OLD: Duration = Duration::from_secs(3);

    #[test]
    #[ignore]
    fn parts_that_no_description_names_are_purged_once_old() {
        let server = Server::start();
        let js = connect(&server.url()).unwrap().jetstream();
        let store = js.object_store("S").unwrap();
        js.object_store("T").unwrap();
        assert_eq!(store.purge_unnamed(OLD).unwrap(), Purged::default(), "an empty store");
        store.put("kept", &vec![1; 2 * PART + 5]).unwrap();
        store.put("lost", b"its parts go").unwrap();
        let lost = wait(store.store.info("lost")).unwrap();
        store.purge(&store.chunks_of(&lost)).unwrap();
        leave_parts(&js, "S", "old", 40);
        leave_parts(&js, "T", "other", 2);
        std::thread::sleep(OLD + Duration::from_secs(1));
        // a write under way: its parts are there, its description is not yet
        leave_parts(&js, "S", "young", 2);
        let others = parts_of(&js, "T");
        let kept = wait(store.store.info("kept")).unwrap();
        let mut asked = wait(js.shared().link.client.subscribe("$JS.API.>")).unwrap();
        let purged = store.purge_unnamed(OLD).unwrap();
        assert_eq!(purged, Purged { objects: 1, bytes: 40_010, stopped: None });
        // by pages and by object, never by part: 2 listings, 2 descriptions,
        // the time, and for the unnamed ones 2 last parts, 1 first and 1 purge
        let mut requests = 0;
        while wait(async { timeout(Duration::from_millis(500), asked.next()).await }).is_ok() {
            requests += 1;
        }
        assert_eq!(requests, 9);
        let mut left = vec![store.chunks_of(&kept), "$O.S.C.young".to_string()];
        left.sort();
        assert_eq!(parts_of(&js, "S"), left);
        assert_eq!(parts_of(&js, "T"), others, "another bucket's");
        assert!(wait(store.store.info("lost")).is_ok(), "a description without parts stays");
        assert_eq!(store.get("kept").unwrap(), Some(vec![1; 2 * PART + 5]));
    }

    #[test]
    #[ignore]
    fn nothing_is_purged_when_a_description_cannot_be_read() {
        let server = Server::start();
        let js = connect(&server.url()).unwrap().jetstream();
        let store = js.object_store("S").unwrap();
        leave_parts(&js, "S", "old", 1);
        js.publish("$O.S.M.eA==", b"no description").unwrap();
        std::thread::sleep(Duration::from_secs(1));
        let why = store.purge_unnamed(Duration::ZERO).unwrap_err();
        assert!(why.contains("$O.S.M.eA=="), "{why}");
        assert_eq!(parts_of(&js, "S"), ["$O.S.C.old"]);
    }

    #[test]
    #[ignore]
    fn a_purge_that_is_refused_ends_the_look() {
        let conf = std::env::temp_dir().join(format!("vejas-bus-nopurge-{}.conf", std::process::id()));
        let users = "authorization {\n  users = [\n    { user: \"rt\", password: \"rt\", permissions: { publish: { deny: [\"$JS.API.STREAM.PURGE.OBJ_S\"] } } }\n  ]\n}\n";
        std::fs::write(&conf, users).unwrap();
        let server = Server::start_with(&["-c", conf.to_str().unwrap()]);
        let _ = std::fs::remove_file(&conf);
        let js = connect(&format!("nats://rt:rt@127.0.0.1:{}", server.port())).unwrap().jetstream();
        let store = js.object_store("S").unwrap();
        leave_parts(&js, "S", "a", 1);
        leave_parts(&js, "S", "b", 1);
        std::thread::sleep(Duration::from_secs(1));
        let asked = Instant::now();
        let purged = store.purge_unnamed(Duration::ZERO).unwrap();
        assert_eq!((purged.objects, purged.bytes, purged.stopped.is_some()), (0, 0, true));
        // one refusal is waited for, not one for each object
        assert!(asked.elapsed() < Duration::from_secs(15), "{:?}", asked.elapsed());
        assert_eq!(parts_of(&js, "S"), ["$O.S.C.a", "$O.S.C.b"]);
    }

    /// An object whose bytes are gone is said so at once, and one the bucket
    /// does not hold is none.
    #[test]
    #[ignore]
    fn objects_whose_bytes_are_gone_are_told_from_those_that_are_there() {
        let server = Server::start();
        let js = connect(&server.url()).unwrap().jetstream();
        let store = js.object_store("S").unwrap();
        let big: Vec<u8> = (0..300_000u32).map(|i| i as u8).collect();
        store.put("detect:seq", &big).unwrap();
        store.put("detect:none", b"").unwrap();
        assert_eq!(store.get("detect:none").unwrap().as_deref(), Some(&b""[..]), "stored with no byte");
        let info = wait(store.store.info("detect:seq")).unwrap();
        assert!(info.chunks > 1, "{} parts", info.chunks);
        // one part of several, then all of them
        let first = js.stream_state("OBJ_S").unwrap().first_seq;
        js.delete_message("OBJ_S", first, Erase::WrittenOver).unwrap();
        let chunks = info.chunks as u64;
        assert_eq!(store.get("detect:seq"), Err(Unread::Gone { held: chunks - 1, chunks }));
        store.purge(&store.chunks_of(&info)).unwrap();
        let asked = Instant::now();
        assert_eq!(store.get("detect:seq"), Err(Unread::Gone { held: 0, chunks }));
        assert!(asked.elapsed() < NO_PROGRESS, "known at once");
        assert_eq!(store.held(|_| true).unwrap().len(), 2, "it is still described");
        // one byte that is another one, in the only part of another
        store.put("detect:none", b"as it was stored").unwrap();
        let part = store.chunks_of(&wait(store.store.info("detect:none")).unwrap());
        store.purge(&part).unwrap();
        js.publish(&part, b"as it was stared").unwrap();
        let read = store.get("detect:none").unwrap_err();
        assert!(matches!(read, Unread::Damaged(_)) && read.for_good(), "{read}");
        store.delete("detect:seq").unwrap();
        assert_eq!(store.get("detect:seq"), Ok(None));
        assert_eq!(store.held(|_| true).unwrap().len(), 1);
    }

    /// Headers another client can write, and whether this one takes in a
    /// message with them: `unreadable_headers` says of each what it does.
    #[test]
    #[ignore]
    fn a_consumer_brings_no_message_whose_headers_the_client_cannot_read() {
        use std::io::{Read, Write};
        let server = Server::start();
        let js = connect(&server.url()).unwrap().jetstream();
        js.add_stream(&StreamConfig { name: "T".into(), subjects: vec!["t.>".into()], ..Default::default() }).unwrap();
        // a producer that checks nothing of what it writes
        let mut out = std::net::TcpStream::connect(("127.0.0.1", server.port())).unwrap();
        out.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
        out.write_all(b"CONNECT {\"headers\":true,\"verbose\":false}\r\n").unwrap();
        let mut put = |headers: &[u8], body: &[u8]| {
            let mut wire = format!("HPUB t.in {} {}\r\n", headers.len(), headers.len() + body.len()).into_bytes();
            wire.extend([headers, body, b"\r\nPING\r\n"].concat());
            out.write_all(&wire).unwrap();
            let mut said = Vec::new();
            while !said.ends_with(b"PONG\r\n") {
                let mut some = [0u8; 4096];
                let n = out.read(&mut some).unwrap();
                assert!(n > 0, "the server ends the producer's connection");
                said.extend(&some[..n]);
            }
        };
        for (headers, reads) in [
            (&b"NATS/1.0\r\nSource: web1\r\n\r\n"[..], true),
            ("NATS/1.0\r\nSource: caf\u{e9}\r\n\r\n".as_bytes(), true),
            (b"NATS/1.0\r\nSource: a\rb\tc\x01\r\nSource:\r\n\r\n", true),
            (b"NATS/1.0\r\nSource: web1,\r\n  web2\r\n: none\r\n\r\n", true),
            (b"NATS/1.0 200 OK\r\nSource: web1\r\n\r\n", true),
            (b"NATS/1.0\r\nSource: caf\xe9\r\n\r\n", false),
            (b"NATS/1.0\r\nSource Host: web1\r\n\r\n", false),
            ("NATS/1.0\r\nH\u{f4}te: web1\r\n\r\n".as_bytes(), false),
            (b"NATS/1.0\r\nweb1\r\n\r\n", false),
            (b"NATS/1.0 503\r\n\r\n", false),
            (b"NATS/1.0 many\r\n\r\n", false),
        ] {
            let shown = String::from_utf8_lossy(headers);
            assert_eq!(unreadable_headers(headers).is_none(), reads, "{shown:?}");
            js.purge_stream("T").unwrap();
            put(headers, b"odd");
            // stored, so what the server was given before is too
            js.publish("t.in", "next").unwrap();
            let held = js.next_message("T", "t.in", 1).unwrap().unwrap();
            assert_eq!(held.payload, "b2Rk", "{shown:?}");
            // a newer server (2.14) stores no status that a producer wrote, and
            // the message comes as any other
            let reads = reads || held.headers.is_none();
            assert!(held.headers.is_some() || headers.starts_with(b"NATS/1.0 "), "{shown:?}");
            let _ = js.delete_consumer("T", "k");
            js.create_pull_consumer("T", "k", &["t.in".to_string()], Duration::from_secs(30), None).unwrap();
            let puller = js.pull_durable("T", "k", Some("t.in")).unwrap();
            // a later pull brings what is behind a message that does not come
            let mut came: Vec<Bytes> = Vec::new();
            let start = Instant::now();
            while !came.iter().any(|body| body == "next") && start.elapsed() < Duration::from_secs(10) {
                came.extend(puller.round_of(1).into_iter().flatten().map(|m| m.data.clone()));
            }
            let want: &[&str] = if reads { &["odd", "next"] } else { &["next"] };
            assert_eq!(came, want, "{shown:?}");
        }
    }

    /// What a unit with state asks of the stream where it stands: when the
    /// message there was stored, as its delivery said, and where what was
    /// stored since begins.
    #[test]
    #[ignore]
    fn a_consumer_and_the_stream_say_when_a_message_was_stored() {
        let server = Server::start();
        let js = connect(&server.url()).unwrap().jetstream();
        js.add_stream(&StreamConfig { name: "T".into(), subjects: vec!["t.>".into()], ..Default::default() }).unwrap();
        // an empty stream holds no message at its first sequence: an answer, no error
        let ends = || js.stream_state("T").map(|st| (st.first_seq, st.last_seq, st.messages)).unwrap();
        assert_eq!((js.message_stored("T", 1), ends()), (Ok(None), (0, 0, 0)));
        js.purge_stream("T").unwrap();
        assert_eq!((js.message_stored("T", 1), ends()), (Ok(None), (1, 0, 0)), "purged while empty");
        for i in 0..6 {
            js.publish("t.in", i.to_string()).unwrap();
        }
        js.create_pull_consumer("T", "k", &["t.in".to_string()], Duration::from_secs(30), None).unwrap();
        let puller = js.pull_durable("T", "k", Some("t.in")).unwrap();
        let mut got: Vec<Message> = Vec::new();
        let start = Instant::now();
        while got.len() < 6 && start.elapsed() < Duration::from_secs(5) {
            got.extend(puller.round().unwrap());
        }
        let said: Vec<Delivery> = got.iter().filter_map(Message::delivery).collect();
        assert_eq!(said.iter().map(|d| d.number).collect::<Vec<_>>(), [1, 2, 3, 4, 5, 6]);
        for d in &said {
            assert_eq!(js.message_stored("T", d.stream_seq).unwrap(), d.stored, "seq {}", d.stream_seq);
            assert_eq!(js.last_stored_by("T", d.stored.unwrap()).unwrap(), d.stream_seq);
        }
        assert_eq!(js.last_stored_by("T", said[2].stored.unwrap() - 1).unwrap(), 2);
        assert_eq!(js.last_stored_by("T", said[5].stored.unwrap() + 3_600_000_000_000).unwrap(), 6, "past the end: the end");
        // the next message, by its subject: of the wildcard, of the name, of none
        let next = |subject: &str, from| js.next_message("T", subject, from).unwrap().map(|m| (m.sequence, m.stored, m.payload, m.headers));
        assert_eq!(next("t.>", 3), Some((3, said[2].stored, "Mg==".into(), None)));
        assert_eq!(next("t.in", 0).map(|m| m.0), Some(1));
        assert_eq!((next("t.other", 1), next("t.in", 7)), (None, None));
        assert!(js.next_message("nowhere", "t.in", 1).is_err());
        js.delete_message("T", 4, Erase::WrittenOver).unwrap();
        assert_eq!(js.message_stored("T", 4).unwrap(), None, "deleted");
        assert_eq!(next("t.in", 4).map(|m| m.0), Some(5), "past the one deleted");
        assert_eq!(js.message_stored("T", 7).unwrap(), None, "past the end");
        assert!(js.message_stored("nowhere", 1).is_err());
        assert_eq!(js.consumers("T").unwrap().consumers.len(), 1, "the one made to ask is gone");
        // a purge takes the messages and keeps the sequences
        assert_eq!(js.purge_stream("T").unwrap(), 5);
        assert_eq!((js.message_stored("T", 1), js.message_stored("T", 6), ends()), (Ok(None), Ok(None), (7, 6, 0)));
        assert_eq!(js.last_stored_by("T", said[2].stored.unwrap()).unwrap(), 6, "nothing was stored since: the end");
        assert_eq!(js.connections(), 1);
    }

    #[test]
    #[ignore]
    fn a_message_kept_in_progress_is_not_delivered_again() {
        let server = Server::start();
        let js = connect(&server.url()).unwrap().jetstream();
        js.add_stream(&StreamConfig {
            name: "W".into(),
            subjects: vec!["w.>".into()],
            ..Default::default()
        })
        .unwrap();
        let filter = ["w.in".to_string()];
        js.create_pull_consumer("W", "d", &filter, Duration::from_secs(1), None).unwrap();
        let holder = js.pull_durable("W", "d", Some("w.in")).unwrap();
        let other = js.pull_durable("W", "d", Some("w.in")).unwrap();
        js.publish("w.in", "one").unwrap();
        let message = holder.round_of(1).unwrap().next().expect("delivered");
        let keeper = message.keeper();
        // four ack waits, in progress every 300 ms from another thread, while
        // another reader of the durable asks for the next
        let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let ticking = {
            let stop = stop.clone();
            std::thread::spawn(move || {
                while !stop.load(std::sync::atomic::Ordering::SeqCst) {
                    keeper.in_progress().unwrap();
                    std::thread::sleep(Duration::from_millis(300));
                }
            })
        };
        let until = Instant::now() + Duration::from_secs(4);
        let mut again = Vec::new();
        while Instant::now() < until {
            again.extend(other.round_of(1).unwrap().map(|m| m.delivery().map(|d| d.delivered)));
        }
        stop.store(true, std::sync::atomic::Ordering::SeqCst);
        ticking.join().unwrap();
        assert!(again.is_empty(), "kept in progress, not delivered again: {again:?}");
        // left alone, it comes back once its ack wait runs out
        let until = Instant::now() + Duration::from_secs(3);
        while again.is_empty() && Instant::now() < until {
            again.extend(other.round_of(1).unwrap().map(|m| m.delivery().map(|d| d.delivered)));
        }
        assert_eq!(again, vec![Some(2)]);
    }

    /// The consumer gives its word that it took a message for one in progress:
    /// once it goes on when it stalls, and never when it is not there.
    #[test]
    #[ignore]
    fn a_consumer_gives_its_word_that_a_message_is_in_progress() {
        let server = Server::start();
        let js = connect(&server.url()).unwrap().jetstream();
        js.add_stream(&StreamConfig {
            name: "W".into(),
            subjects: vec!["w.>".into()],
            ..Default::default()
        })
        .unwrap();
        let filter = ["w.in".to_string()];
        js.create_pull_consumer("W", "d", &filter, Duration::ZERO, None).unwrap();
        js.publish("w.in", "one").unwrap();
        let puller = js.pull_durable("W", "d", None).unwrap();
        let keeper = puller.round_of(1).unwrap().next().expect("delivered").keeper();
        let ask = || RefCell::new(keeper.in_progress_said().expect("told"));
        let word = ask();
        until("its word", || word.borrow_mut().came());

        server.freeze(true);
        let word = ask();
        std::thread::sleep(Duration::from_millis(300));
        assert!(!word.borrow_mut().came());
        server.freeze(false);
        until("its word, once it goes on", || word.borrow_mut().came());

        js.delete_consumer("W", "d").unwrap();
        let word = ask();
        wait(puller.link.barrier()).unwrap();
        std::thread::sleep(Duration::from_millis(100));
        assert!(!word.borrow_mut().came(), "no consumer took it");
        drop(word);
        assert!(puller.link.waiting.lock().unwrap().is_empty(), "nobody waits for it any more");
    }

    /// A message's ack wait may run since its pull was asked for, however long
    /// it waited to be read, and since the pull before, when that one was
    /// taken for lost and may have brought it.
    #[test]
    #[ignore]
    fn a_message_of_a_consumer_is_as_old_as_the_pull_that_may_have_brought_it() {
        let server = Server::start();
        let js = connect(&server.url()).unwrap().jetstream();
        js.add_stream(&StreamConfig {
            name: "W".into(),
            subjects: vec!["w.>".into()],
            ..Default::default()
        })
        .unwrap();
        let filter = ["w.in".to_string()];
        js.create_pull_consumer("W", "d", &filter, Duration::ZERO, None).unwrap();
        let puller = js.pull_durable("W", "d", None).unwrap();
        let waited = Duration::from_millis(300);
        let mut round = puller.round_of(1).unwrap();
        js.publish("w.in", "one").unwrap();
        std::thread::sleep(waited);
        let one = round.next().expect("delivered");
        assert!(one.since().elapsed() >= waited);

        js.publish("w.in", "two").unwrap();
        let mut round = puller.round_of(1).unwrap();
        assert!(round.next().expect("delivered").since().elapsed() < waited, "asked for anew");

        drop(puller.round_of(1).unwrap());
        std::thread::sleep(waited);
        puller.asked.set(Asked { over: Instant::now(), ..puller.asked.get() });
        assert!(puller.round_of(1).unwrap().at.elapsed() >= waited, "the one before may still bring one");
    }

    #[test]
    #[ignore]
    fn a_lease_is_compare_and_set() {
        let server = Server::start();
        let js = connect(&server.url()).unwrap().jetstream();
        let kv = js
            .key_value(&KvConfig {
                bucket: "T".into(),
                history: 1,
                max_age: Duration::from_secs(60),
                ..Default::default()
            })
            .unwrap();
        let rev = kv.create("lease", "a").unwrap();
        assert!(kv.create("lease", "b").is_err(), "exactly one wins");
        let renewed = kv.update("lease", "a", rev).unwrap();
        assert!(
            kv.update("lease", "a", rev).is_err(),
            "a stale revision is fenced"
        );
        assert_eq!(kv.get("lease").unwrap().as_deref(), Some(&b"a"[..]));
        kv.delete("lease").unwrap();
        assert_eq!(kv.get("lease").unwrap(), None);
        assert!(
            kv.update("lease", "a", renewed).is_err(),
            "a released lease is not renewed"
        );
        kv.create("lease", "b").unwrap();
        assert_eq!(kv.keys().unwrap(), vec!["lease".to_string()]);
    }

    #[test]
    #[ignore]
    fn an_entry_gives_the_revision_a_delete_if_fences() {
        let server = Server::start();
        let js = connect(&server.url()).unwrap().jetstream();
        let kv = js
            .key_value(&KvConfig {
                bucket: "T".into(),
                history: 4,
                ..Default::default()
            })
            .unwrap();
        assert_eq!(kv.entry("k").unwrap(), None);
        let read = |key: &str| kv.entry(key).unwrap().map(|entry| (entry.value, entry.revision));
        let before = std::time::SystemTime::now();
        let first = kv.put("k", "a").unwrap();
        let after = std::time::SystemTime::now();
        assert_eq!(read("k"), Some((Bytes::from_static(b"a"), first)));
        // the time the server stored the revision: this machine's clock,
        // between the write going out and its answer
        let stored = kv.entry("k").unwrap().unwrap().stored;
        let margin = Duration::from_millis(50);
        assert!(stored + margin >= before && stored <= after + margin, "{stored:?} not within {before:?}..{after:?}");
        std::thread::sleep(Duration::from_millis(20));
        let second = kv.put("k", "b").unwrap();
        assert!(kv.entry("k").unwrap().unwrap().stored > stored, "each revision has its own time");
        assert!(kv.delete_if("k", first).is_err(), "a value written since stays");
        assert_eq!(read("k"), Some((Bytes::from_static(b"b"), second)));
        kv.delete_if("k", second).unwrap();
        assert_eq!(kv.entry("k").unwrap(), None, "a deleted key holds none");
    }

    #[test]
    #[ignore]
    fn an_entry_gives_the_revision_of_a_marker_and_a_history_every_write() {
        let server = Server::start();
        let js = connect(&server.url()).unwrap().jetstream();
        let kv = js.key_value(&KvConfig { bucket: "H".into(), history: 8, ..Default::default() }).unwrap();
        // a key never written: no last write, no history, and a write that
        // expects none takes it
        assert_eq!(kv.last("k").unwrap(), None);
        assert_eq!(kv.history("k").unwrap(), vec![]);
        let first = kv.update_answered("k", "a", 0).unwrap();
        let again = kv.update_answered("k", "b", 0).unwrap_err();
        assert!(again.answered, "{}", again.error);
        // a delete marker is the key's last write, and the revision the next
        // write expects
        kv.delete_answered("k", first).unwrap();
        let marker = kv.last("k").unwrap().unwrap();
        assert_eq!(marker.value, None);
        assert!(marker.revision > first);
        assert_eq!(kv.entry("k").unwrap(), None, "a deleted key holds no entry");
        let over = kv.update_answered("k", "c", 0).unwrap_err();
        assert!(over.answered, "a write that expects none is refused over a marker: {}", over.error);
        // a marker over a marker, on its revision only
        assert!(kv.delete_answered("k", first).unwrap_err().answered);
        kv.delete_answered("k", marker.revision).unwrap();
        let second = kv.last("k").unwrap().unwrap().revision;
        let written = kv.update_answered("k", "c", second).unwrap();
        // on a key never written, a marker that expects none takes it, and a
        // late write that expected none is refused
        kv.delete_answered("never", 0).unwrap();
        assert!(kv.update_answered("never", "x", 0).unwrap_err().answered);
        let history: Vec<_> = kv
            .history("k")
            .unwrap()
            .into_iter()
            .map(|write| (write.value.map(|value| value.to_vec()), write.revision))
            .collect();
        assert_eq!(history, vec![
            (Some(b"a".to_vec()), first),
            (None, marker.revision),
            (None, second),
            (Some(b"c".to_vec()), written),
        ]);
        // the bus's clock, as the server that leads the bucket's stream reads it
        let clock = js.stream_clock("KV_H").unwrap().expect("NATS 2.10 says its time");
        let apart = clock.duration_since(std::time::SystemTime::now()).unwrap_or_else(|e| e.duration());
        assert!(apart < Duration::from_secs(2), "{apart:?}");
    }

    #[test]
    #[ignore]
    fn a_rollup_write_leaves_the_key_its_only_revision() {
        let server = Server::start();
        let js = connect(&server.url()).unwrap().jetstream();
        let kv = js.key_value(&KvConfig { bucket: "R".into(), history: 8, ..Default::default() }).unwrap();
        let rollup = [("Nats-Rollup", "sub")];
        let other = kv.create("other", b"o").unwrap();
        let first = kv.create("k", b"raw").unwrap();
        let second = kv.update_answered("k", b"raw too", first).unwrap();
        // refused on an earlier revision, and nothing is dropped
        assert!(kv.write_with("k", Some(b"done"), first, &rollup).unwrap_err().answered);
        assert_eq!(kv.header_after("k", 0, "None").unwrap(), Some((first, None)));
        let last = kv.write_with("k", Some(b"done"), second, &rollup).unwrap();
        assert_eq!(kv.header_after("k", 0, "None").unwrap(), Some((last, None)));
        assert_eq!(kv.entry("k").unwrap().unwrap().value.as_ref(), b"done");
        assert_eq!(kv.header_after("other", 0, "None").unwrap(), Some((other, None)));
    }

    #[test]
    #[ignore]
    fn an_entry_gives_the_revision_and_a_header_of_the_write_after_another() {
        let server = Server::start();
        let js = connect(&server.url()).unwrap().jetstream();
        let kv = js.key_value(&KvConfig { bucket: "N".into(), history: 8, ..Default::default() }).unwrap();
        let named = |name| [("Vejas-Fence", name)];
        // over no write: a marker that names itself, and the read from the
        // start gives its name
        assert_eq!(kv.header_after("k", 0, "Vejas-Fence").unwrap(), None);
        let marker = kv.write_with("k", None, 0, &named("m1")).unwrap();
        assert_eq!(kv.last("k").unwrap().unwrap(), KvRevision { value: None, revision: marker });
        assert_eq!(kv.entry("k").unwrap(), None, "a marker that names itself is a delete marker");
        assert_eq!(kv.header_after("k", 0, "Vejas-Fence").unwrap(), Some((marker, Some("m1".into()))));
        // a value over it, on its revision only, and a write that expects
        // none is refused over a marker
        let refused = kv.write_with("k", Some(b"a"), 0, &named("v0")).unwrap_err();
        assert!(refused.answered, "{}", refused.error);
        let value = kv.write_with("k", Some(b"a"), marker, &named("v1")).unwrap();
        assert_eq!(kv.get("k").unwrap().as_deref(), Some(&b"a"[..]));
        // the write after another one, whatever came since: a write that
        // names nothing gives no name
        let plain = kv.update_answered("k", "b", value).unwrap();
        assert_eq!(kv.header_after("k", marker, "Vejas-Fence").unwrap(), Some((value, Some("v1".into()))));
        assert_eq!(kv.header_after("k", value, "Vejas-Fence").unwrap(), Some((plain, None)));
        assert_eq!(kv.header_after("k", plain, "Vejas-Fence").unwrap(), None);
        // another key's writes are not this one's
        kv.write_with("other", Some(b"x"), 0, &named("o1")).unwrap();
        assert_eq!(kv.header_after("k", plain, "Vejas-Fence").unwrap(), None);
        // the marker it writes over a value is refused on a revision that is
        // not the key's last
        assert!(kv.write_with("k", None, value, &named("m2")).unwrap_err().answered);
        assert_eq!(kv.last("k").unwrap().unwrap().revision, plain);
    }

    #[test]
    #[ignore]
    fn the_last_write_of_a_key_gives_its_value_and_its_header() {
        let server = Server::start();
        let js = connect(&server.url()).unwrap().jetstream();
        let kv = js.key_value(&KvConfig { bucket: "P".into(), history: 1, ..Default::default() }).unwrap();
        let last = |key| kv.last_with(key, "Vejas-Log").unwrap().map(|(value, name)| (value.to_vec(), name));
        assert_eq!(last("k"), None);
        kv.put_with("k", "5", &[("Vejas-Log", "c/1")]).unwrap();
        assert_eq!(last("k"), Some((b"5".to_vec(), Some("c/1".into()))));
        // the value is the value, to one that reads no header
        assert_eq!(kv.get("k").unwrap().as_deref(), Some(&b"5"[..]));
        // a write without the header, and another key's with it
        kv.put("k", "6").unwrap();
        kv.put_with("other", "1", &[("Vejas-Log", "c/2")]).unwrap();
        assert_eq!(last("k"), Some((b"6".to_vec(), None)));
        // a delete marker is no write of a value
        kv.delete("k").unwrap();
        assert_eq!(last("k"), None);
    }

    #[test]
    #[ignore]
    fn a_batch_of_a_source_takes_nothing_for_stored_that_no_stream_stores() {
        let server = Server::start();
        let bus = connect(&server.url()).unwrap();
        let mut batch = bus.batch_of_a_source();
        batch.publish("s.one", "1").unwrap();
        let refused = batch.confirm_each().unwrap();
        assert_eq!(refused.len(), 1);
        assert_eq!((refused[0].error.as_str(), refused[0].lasting), ("no stream stores this subject", false));
        // one that a service answers on the subject is no more stored
        let mut service = bus.subscribe("s.one").unwrap();
        let answers = std::thread::spawn(move || service.next_timeout(Duration::from_secs(5)).unwrap().respond("ok").unwrap());
        batch.publish("s.one", "2").unwrap();
        assert_eq!(batch.confirm_each().unwrap().len(), 1);
        answers.join().unwrap();
        // a stream stores it, known to the bus or not
        bus.jetstream().add_stream(&StreamConfig::bus("S", "s")).unwrap();
        batch.publish("s.one", "3").unwrap();
        assert!(batch.confirm_each().unwrap().is_empty());
    }

    /// The JetStream API of a bus of several servers, as a test answers it:
    /// the list of the streams, and what `STREAM.INFO` says, None for no
    /// answer.
    struct Cluster {
        list: Mutex<Value>,
        info: Mutex<Option<Value>>,
        asked: Mutex<Vec<String>>,
    }

    impl Cluster {
        fn on(server: &Server, list: Value) -> Arc<Cluster> {
            let cluster = Arc::new(Cluster { list: Mutex::new(list), info: Mutex::new(None), asked: Mutex::default() });
            let bus = connect_own(&server.url()).unwrap();
            let mut asks = bus.subscribe("$JS.API.STREAM.>").unwrap();
            bus.read_by_the_server().unwrap();
            let answers = cluster.clone();
            std::thread::spawn(move || {
                while let Ok(ask) = asks.next_timeout(Duration::from_secs(60)) {
                    let what = ask.subject.trim_start_matches("$JS.API.STREAM.").to_string();
                    let said = match what.as_str() {
                        "LIST" => Some(answers.list.lock().unwrap().clone()),
                        _ => answers.info.lock().unwrap().clone(),
                    };
                    answers.asked.lock().unwrap().push(what);
                    if let Some(said) = said {
                        ask.respond(said.to_string()).unwrap();
                    }
                }
            });
            cluster
        }

        fn says(&self, info: Option<Value>) {
            *self.info.lock().unwrap() = info;
        }

        fn asked(&self) -> Vec<String> {
            std::mem::take(&mut *self.asked.lock().unwrap())
        }
    }

    /// Answer the list of the consumers of `T` with `said`, given the offset
    /// asked and the number of the ask; what it returns gives the offsets
    /// asked.
    fn played_list(server: &Server, said: impl Fn(u64, usize) -> Value + Send + 'static) -> Arc<Mutex<Vec<u64>>> {
        let asked: Arc<Mutex<Vec<u64>>> = Arc::default();
        let seen = asked.clone();
        let bus = connect_own(&server.url()).unwrap();
        let mut asks = bus.subscribe("$JS.API.CONSUMER.LIST.T").unwrap();
        bus.read_by_the_server().unwrap();
        std::thread::spawn(move || {
            let _bus = bus;
            while let Ok(ask) = asks.next_timeout(Duration::from_secs(60)) {
                let offset = serde_json::from_slice::<Value>(&ask.data).unwrap()["offset"].as_u64().unwrap();
                let nth = seen.lock().unwrap().len();
                seen.lock().unwrap().push(offset);
                ask.respond(said(offset, nth).to_string()).unwrap();
            }
        });
        asked
    }

    fn listed(total: u64, offset: u64, limit: u64, consumers: &[&str], missing: &[&str]) -> Value {
        let consumers: Vec<Value> = consumers.iter().map(|name| json!({"name": name})).collect();
        json!({"total": total, "offset": offset, "limit": limit, "consumers": consumers, "missing": missing})
    }

    fn names(all: &[Value]) -> Vec<&str> {
        all.iter().filter_map(|c| c["name"].as_str()).collect()
    }

    #[test]
    #[ignore]
    fn a_list_of_consumers_is_read_to_its_total_when_names_are_missing() {
        let server = Server::without_jetstream();
        // the first page gives none of the two it counts; one of the third is
        // given and missing at once
        let asked = played_list(&server, |offset, _| match offset {
            0 => listed(4, 0, 2, &[], &["flow_a", "flow_b"]),
            _ => listed(4, 2, 2, &["flow_c", "flow_d"], &["flow_d"]),
        });
        let all = connect(&server.url()).unwrap().jetstream().consumers("T").unwrap();
        assert_eq!(names(&all.consumers), ["flow_c"]);
        assert_eq!(all.missing, ["flow_a", "flow_b", "flow_d"]);
        assert_eq!(*asked.lock().unwrap(), [0, 2]);
    }

    #[test]
    #[ignore]
    fn a_whole_list_of_consumers_is_waited_for() {
        let flows = |name: &str| name.starts_with("flow");
        let server = Server::without_jetstream();
        let asked = played_list(&server, |_, nth| match nth {
            0 | 1 => listed(2, 0, 256, &["flow_a"], &["flow_b"]),
            _ => listed(2, 0, 256, &["flow_a", "flow_b"], &[]),
        });
        let js = connect(&server.url()).unwrap().jetstream();
        let all = js.consumers_whole("T", &flows, &|| true).unwrap();
        assert_eq!(names(&all), ["flow_a", "flow_b"]);
        assert_eq!(asked.lock().unwrap().len(), 3);

        // a name that matters to nobody is left out
        let server = Server::without_jetstream();
        let asked = played_list(&server, |_, _| listed(2, 0, 256, &["flow_a"], &["panel"]));
        let js = connect(&server.url()).unwrap().jetstream();
        assert_eq!(names(&js.consumers_whole("T", &flows, &|| true).unwrap()), ["flow_a"]);
        assert_eq!(asked.lock().unwrap().len(), 1);
    }

    #[test]
    #[ignore]
    fn a_list_of_consumers_that_stays_short_is_an_error() {
        let flows = |name: &str| name.starts_with("flow");
        let server = Server::without_jetstream();
        let asked = played_list(&server, |_, _| listed(5, 0, 256, &[], &["panel", "flow_a", "flow_b", "flow_c", "flow_d"]));
        let js = connect(&server.url()).unwrap().jetstream();
        let said = "the consumers of T cannot be listed whole: flow_a, flow_b, flow_c and 1 more do not answer";
        let start = Instant::now();
        let error = js.consumers_whole("T", &flows, &|| true).unwrap_err();
        assert!(matches!(&error, Unlisted::NotWhole(e) if e == said), "{error:?}");
        assert!((WHOLE_WITHIN..WHOLE_WITHIN * 2).contains(&start.elapsed()), "{:?}", start.elapsed());
        assert!(asked.lock().unwrap().len() >= 9);
        // one that is to stop asks no more
        asked.lock().unwrap().clear();
        assert!(js.consumers_whole("T", &flows, &|| false).is_err());
        assert_eq!(asked.lock().unwrap().len(), 1);
        assert_eq!(not_whole("T", &["flow_a"]), "the consumers of T cannot be listed whole: flow_a does not answer");
    }

    fn stream(name: &str, subjects: &str) -> Value {
        json!({"config": {"name": name, "subjects": [subjects]}})
    }

    /// `$JS.API.>` answered twice, on a bus with no JetStream: at once by a
    /// server that knows no leader, and a moment later by who says `leader`. A
    /// server holds that word back 500 ms for `STREAM.INFO`.
    fn two_answers(server: &Server, leader: impl Fn(&str) -> Option<Value> + Send + 'static) {
        let mut alone = connect_own(&server.url()).unwrap().subscribe("$JS.API.>").unwrap();
        let bus = connect_own(&server.url()).unwrap();
        let mut asks = bus.subscribe("$JS.API.>").unwrap();
        connect(&server.url()).unwrap().read_by_the_server().unwrap();
        bus.read_by_the_server().unwrap();
        std::thread::spawn(move || {
            let none = json!({"error": {"code": 503, "err_code": NOT_AVAILABLE,
                "description": "JetStream system temporarily unavailable"}});
            while let Ok(ask) = alone.next_timeout(Duration::from_secs(60)) {
                let held = ask.subject.starts_with("$JS.API.STREAM.INFO.");
                let said = none.to_string();
                std::thread::spawn(move || {
                    std::thread::sleep(Duration::from_millis(if held { 500 } else { 0 }));
                    ask.respond(said).unwrap();
                });
            }
        });
        std::thread::spawn(move || {
            while let Ok(ask) = asks.next_timeout(Duration::from_secs(60)) {
                if let Some(said) = leader(&ask.subject) {
                    std::thread::sleep(Duration::from_millis(100));
                    ask.respond(said.to_string()).unwrap();
                }
            }
        });
    }

    #[test]
    #[ignore = "starts a nats-server"]
    fn a_server_without_a_leader_does_not_have_the_last_word() {
        let real = Server::start();
        let bucket = KvConfig { bucket: "b".into(), history: 5, ..Default::default() };
        let kv = connect(&real.url()).unwrap().jetstream().key_value(&bucket).unwrap();
        let revision = kv.put("k", "5").unwrap();

        let server = Server::without_jetstream();
        let none = connect_own(&server.url()).unwrap();
        let mut asks = none.subscribe("$JS.API.>").unwrap();
        none.read_by_the_server().unwrap();
        // what the client's own opening of a bucket asks, the stream's leader
        // answers before a server says that it knows none: played on demand
        let described = connect(&real.url()).unwrap().request("$JS.API.STREAM.INFO.KV_b", "", Duration::from_secs(2)).unwrap();
        let described: Value = serde_json::from_slice(&described.data).unwrap();
        let opening = Arc::new(AtomicBool::new(false));
        let opens = opening.clone();
        std::thread::spawn(move || {
            let said = json!({"error": {"code": 503, "err_code": NOT_AVAILABLE,
                "description": "JetStream system temporarily unavailable"}});
            while let Ok(ask) = asks.next_timeout(Duration::from_secs(60)) {
                let leader = opens.load(Ordering::SeqCst) && ask.subject == "$JS.API.STREAM.INFO.KV_b";
                ask.respond(if leader { &described } else { &said }.to_string()).unwrap();
            }
        });
        // each read goes to the server that knows no leader first
        let url = format!("{},{}", server.url(), real.url());
        let js = loop {
            let bus = connect_own(&url).unwrap();
            if bus.0.link.client.server_info().port == server.port() {
                break bus.jetstream();
            }
        };
        assert_eq!(js.next_message("KV_b", "$KV.b.>", 1).unwrap().expect("held").sequence, revision);
        assert_eq!(js.get_message("KV_b", revision).unwrap().data.as_ref(), b"5");
        assert!(js.stream_state("KV_b").is_ok());
        assert_eq!(js.stream_subjects_if_any("KV_b").unwrap().unwrap(), ["$KV.b.>"]);
        opening.store(true, Ordering::SeqCst);
        let kv = js.open_key_value("b").unwrap();
        opening.store(false, Ordering::SeqCst);
        assert_eq!(kv.get("k").unwrap().unwrap().as_ref(), b"5");
        assert_eq!(kv.entry("k").unwrap().unwrap().revision, revision);
        assert_eq!(kv.entries(&["k".into()]).unwrap()[0].as_ref().unwrap().revision, revision);
        assert_eq!(kv.last("k").unwrap().unwrap().revision, revision);
        assert_eq!(kv.last_with("k", "None").unwrap().unwrap().0.as_ref(), b"5");
        assert_eq!(kv.header_after("k", 0, "None").unwrap(), Some((revision, None)));
        assert!(kv.size().is_ok() && kv.made().is_ok() && kv.empty().is_ok());
    }

    #[test]
    #[ignore = "starts a nats-server"]
    fn a_change_is_sent_once() {
        let server = Server::without_jetstream();
        let asked = Arc::new(Mutex::new(Vec::new()));
        let counted = asked.clone();
        two_answers(&server, move |subject| {
            counted.lock().unwrap().push(subject.to_string());
            Some(json!({"purged": 3}))
        });
        let js = connect(&server.url()).unwrap().jetstream();
        assert_eq!(js.purge_stream("S").unwrap(), 3);
        // what a second request would reach in, were one sent
        std::thread::sleep(Duration::from_millis(500));
        assert_eq!(*asked.lock().unwrap(), ["$JS.API.STREAM.PURGE.S"]);
    }

    #[test]
    #[ignore = "starts a nats-server"]
    fn the_api_answers_or_does_not() {
        let within = Duration::from_secs(1);
        let answers = |server: &Server| connect(&server.url()).unwrap().jetstream_answers_within(within);
        assert!(answers(&Server::start()));
        assert!(!answers(&Server::without_jetstream()), "nobody answers");

        // readiness is of the server that the connection is on: another
        // server's word is not asked for
        let beside = Server::without_jetstream();
        two_answers(&beside, |_| None);
        let real = Server::start();
        let url = format!("{},{}", beside.url(), real.url());
        let bus = loop {
            let bus = connect_own(&url).unwrap();
            if bus.0.link.client.server_info().port == beside.port() {
                break bus;
            }
        };
        assert!(!bus.jetstream_answers_within(3 * within));

        // an answer that is an error is not a good one
        let refused = Server::without_jetstream();
        two_answers(&refused, |_| Some(json!({"error": {"code": 503, "err_code": 10039, "description": "not enabled"}})));
        assert!(!answers(&refused));
    }

    #[test]
    #[ignore = "starts a nats-server"]
    fn a_step_down_says_which_server_it_prefers() {
        let server = Server::without_jetstream();
        let mut asks = connect_own(&server.url()).unwrap().subscribe("$JS.API.CONSUMER.LEADER.STEPDOWN.>").unwrap();
        connect(&server.url()).unwrap().read_by_the_server().unwrap();
        let answered = std::thread::spawn(move || {
            let ask = asks.next_timeout(Duration::from_secs(30)).unwrap();
            ask.respond(json!({"success": true}).to_string()).unwrap();
            (ask.subject.clone(), serde_json::from_slice::<Value>(&ask.data).unwrap())
        });
        let js = connect(&server.url()).unwrap().jetstream();
        // the subscription is another connection's: heard by the server first
        std::thread::sleep(Duration::from_millis(500));
        assert_eq!(js.consumer_step_down("S", "c", "m3"), Ok(()));
        let (subject, said) = answered.join().unwrap();
        assert_eq!(subject, "$JS.API.CONSUMER.LEADER.STEPDOWN.S.c");
        assert_eq!(said, json!({"placement": {"preferred": "m3"}}));
    }

    #[test]
    fn only_what_reads_is_asked_twice() {
        for read in ["INFO", "STREAM.INFO.S", "STREAM.LIST", "STREAM.MSG.GET.S", "CONSUMER.INFO.S.c", "CONSUMER.LIST.S"] {
            assert!(only_reads(&format!("$JS.API.{read}")), "{read}");
        }
        for change in [
            "STREAM.CREATE.S", "STREAM.UPDATE.S", "STREAM.DELETE.S", "STREAM.PURGE.S", "STREAM.MSG.DELETE.S",
            "CONSUMER.CREATE.S", "CONSUMER.DURABLE.CREATE.S.c", "CONSUMER.DELETE.S.c", "CONSUMER.PAUSE.S.c",
            "CONSUMER.LEADER.STEPDOWN.S.c", "STREAM.LEADER.STEPDOWN.S",
        ] {
            assert!(!only_reads(&format!("$JS.API.{change}")), "{change}");
        }
    }

    #[test]
    #[ignore = "starts a nats-server"]
    fn a_bucket_is_read_as_the_client_reads_it() {
        let server = Server::start();
        let bus = connect(&server.url()).unwrap();
        let js = bus.jetstream();
        let kv = js.key_value(&KvConfig { bucket: "c".into(), history: 10, ..Default::default() }).unwrap();
        kv.put("value", b"v").unwrap();
        kv.put("empty", b"").unwrap();
        kv.put_with("headed", b"h", &[("Vejas-Log", "m1"), ("Vejas-Two", "a: b")]).unwrap();
        kv.put("deleted", b"d").unwrap();
        kv.delete("deleted").unwrap();
        kv.put("purged", b"p").unwrap();
        wait(kv.store.purge("purged")).unwrap();
        let link = kv.link.clone();
        for key in ["value", "empty", "headed", "deleted", "purged", "never", "a.b=c/d_e-f"] {
            let ours = wait(last_write(&link, &kv.store, key)).unwrap();
            let theirs = wait(kv.store.entry(key)).unwrap().map(Written::of);
            let read = |w: Written| (w.value, w.revision, w.put, w.nanos);
            assert_eq!(ours.map(read), theirs.map(read), "{key}");
        }
        for key in ["", ".a", "a.", "a.*", ">", "a b"] {
            let theirs = wait(kv.store.entry(key)).map_err(|e| e.to_string()).unwrap_err();
            assert_eq!(kv.entry(key).unwrap_err(), theirs, "{key}");
        }
        // the headers, against the client's own reading of them
        let ours = wait(raw_message(&link, "KV_c", json!({"last_by_subj": "$KV.c.headed"}))).unwrap().unwrap();
        let theirs = wait(kv.store.stream.get_last_raw_message_by_subject("$KV.c.headed")).unwrap();
        assert_eq!(ours.headers, theirs.headers);
        assert_eq!((ours.sequence, ours.payload), (theirs.sequence, theirs.payload));
        assert_eq!(kv.header_after("headed", 0, "Vejas-Two").unwrap().unwrap().1.as_deref(), Some("a: b"));

        let objects = js.object_store("o").unwrap();
        objects.put_with("n", b"bytes", &[("k", "v")]).unwrap();
        let (ours, theirs) = (objects.info("n").unwrap().unwrap(), wait(objects.store.info("n")).unwrap());
        let read = |i: object_store::ObjectInfo| (i.name, i.nuid, i.size, i.chunks, i.digest, i.metadata, i.modified, i.deleted);
        assert_eq!(read(ours), read(theirs));
        assert!(objects.info("none").unwrap().is_none());
        assert_eq!(objects.get("n").unwrap().unwrap(), b"bytes");
    }

    #[test]
    fn the_servers_base64_is_read() {
        for bytes in [&b""[..], b"a", b"ab", b"abc", b"abcd", b"\x00\xff\xfe?>"] {
            assert_eq!(from_base64(&base64(bytes)).as_deref(), Some(bytes));
        }
        assert_eq!(from_base64("a b"), None);
    }

    #[test]
    #[ignore]
    fn the_streams_with_fewer_copies_are_named_once() {
        let server = Server::without_jetstream();
        let of = |name: &str, copies: u64| json!({"config": {"name": name, "subjects": [name], "num_replicas": copies}});
        let listed = [of("VEJAS", 1), of("KV_VEJAS_LEASES", 3), of("OBJ_VEJAS_DETECT_STATE", 1), of("B", 1), of("KV_B_LEASES", 1)];
        Cluster::on(&server, json!({"total": 5, "streams": listed}));
        let bus = connect_own(&server.url()).unwrap();
        bus.read_streams();
        let streams = bus.streams_seen().unwrap();
        let (names, looked) = (names::Names::new("VEJAS", "vx"), AtomicBool::new(false));
        assert_eq!(fewer_copies(&looked, &names, &streams, 1), None);
        assert_eq!(
            fewer_copies(&looked, &names, &streams, 3).unwrap(),
            "[vejas] VEJAS_REPLICAS is 3 and these have fewer: VEJAS 1, OBJ_VEJAS_DETECT_STATE 1. They stay as they are: \
             \"A bus of three servers\" in the guide says how to raise them"
        );
        assert_eq!(fewer_copies(&looked, &names, &streams, 3), None, "once");
        assert_eq!(fewer_copies(&AtomicBool::new(false), &names, &streams[1..2], 3), None, "none has fewer");
    }

    /// What the server says of a publish it does not store, and whether that is
    /// the state of the bus. The words are the server's own.
    #[test]
    fn a_refusal_of_a_publish_says_whether_it_is_the_state_of_the_bus() {
        use jetstream::ErrorCode;
        for (code, words, waits) in [
            (ErrorCode::STREAM_STORE_FAILED, "maximum bytes exceeded", true),
            (ErrorCode::STREAM_STORE_FAILED, "maximum messages exceeded", true),
            (ErrorCode::STREAM_STORE_FAILED, "no space left on device", true),
            (ErrorCode::STREAM_STORE_FAILED, "maximum messages per subject exceeded", false),
            (ErrorCode::STREAM_STORE_FAILED, "message too large", false),
            (ErrorCode::ACCOUNT_RESOURCES_EXCEEDED, "resource limits exceeded for account", true),
            (ErrorCode::STREAM_OFFLINE, "stream is offline", true),
            (ErrorCode::STREAM_OFFLINE_REASON, "stream is offline: unsupported - required API level: 3", true),
            (ErrorCode::STORAGE_RESOURCES_EXCEEDED, "insufficient storage resources available", true),
            (ErrorCode::MEMORY_RESOURCES_EXCEEDED, "insufficient memory resources available", true),
            (ErrorCode::INSUFFICIENT_RESOURCES, "insufficient resources", true),
            (ErrorCode::CLUSTER_NOT_AVAILABLE, "JetStream system temporarily unavailable", true),
            (ErrorCode::CLUSTER_NOT_LEADER, "JetStream cluster can not handle request", true),
            (ErrorCode::STREAM_DUPLICATE_MESSAGE_CONFLICT, "duplicate message id is in process", true),
            (ErrorCode::STREAM_MESSAGE_EXCEEDS_MAXIMUM, "message size exceeds maximum allowed", false),
            (ErrorCode::STREAM_SEALED, "invalid operation on sealed stream", false),
            (ErrorCode::STREAM_WRONG_LAST_SEQUENCE, "wrong last sequence: 3", false),
        ] {
            assert_eq!(of_the_bus(code, words), waits, "{code:?}: {words}");
        }
    }

    /// A stream that is full, in messages or in bytes, and one that holds a
    /// message for the subject and takes no second one: the server's own
    /// answers.
    #[test]
    #[ignore]
    fn a_batch_tells_a_full_stream_from_a_refusal_of_one_subject() {
        let server = Server::start();
        let bus = connect_own(&server.url()).unwrap();
        let js = bus.jetstream();
        let make = |name: &str, more: &str| {
            let config = format!(r#"{{"name":"{name}","subjects":["{}.>"],"storage":"file","discard":"new"{more}}}"#, name.to_lowercase());
            js.api(format!("STREAM.CREATE.{name}"), config.into()).unwrap();
        };
        make("MSGS", r#","max_msgs":1"#);
        make("BYTES", r#","max_bytes":300"#);
        make("SUBJ", r#","max_msgs_per_subject":1,"discard_new_per_subject":true"#);
        bus.read_streams();
        for subject in ["msgs.a", "bytes.a", "subj.a"] {
            js.publish(subject, vec![b'x'; 100]).unwrap();
        }
        let mut batch = bus.batch_stored("vx");
        for subject in ["msgs.b", "bytes.b", "subj.a", "subj.b"] {
            batch.publish(subject, vec![b'y'; 150]).unwrap();
        }
        let refused = batch.confirm_each().unwrap();
        let said: Vec<_> = refused.iter().map(|r| (r.subject.as_str(), r.error.split(" (").next().unwrap_or_default(), r.lasting, r.of_the_bus)).collect();
        assert_eq!(said, [
            ("msgs.b", "maximum messages exceeded", false, true),
            ("bytes.b", "maximum bytes exceeded", false, true),
            ("subj.a", "maximum messages per subject exceeded", false, false),
        ]);
        // sent again as it was, once there is room
        js.api("STREAM.PURGE.MSGS".into(), "{}".into()).unwrap();
        let mut batch = bus.batch_stored("vx");
        batch.publish("msgs.b", refused[0].payload.clone()).unwrap();
        assert!(batch.confirm_each().unwrap().is_empty());
    }

    #[test]
    fn a_refusal_of_the_copies_is_told_apart_from_the_others() {
        let said = |replicas, code| refused_copies("T", replicas, code, "said");
        assert_eq!(said(3, Some(10074)).unwrap().0, 0);
        assert!(said(3, Some(10005)).unwrap().1.contains("T is not made yet with VEJAS_REPLICAS=3, the bus says \"said\": three"));
        assert!(said(5, Some(10008)).unwrap().1.contains("five servers of the cluster must be up"));
        assert_eq!((said(3, Some(10058)), said(3, None), said(1, Some(10008))), (None, None, None));
    }

    /// One server makes nothing that was asked with several copies, and
    /// nothing is asked of it again with fewer.
    #[test]
    #[ignore]
    fn one_server_makes_nothing_with_three_copies() {
        let server = Server::start();
        let bus = connect_own(&server.url()).unwrap();
        bus.0.replicas.store(3, Ordering::Relaxed);
        let js = bus.jetstream();
        let bucket = KvConfig { bucket: "B".into(), history: 1, ..Default::default() };
        assert!(js.add_stream(&StreamConfig::bus("T", "vx")).unwrap_err().contains("non-clustered"));
        assert!(js.try_key_value(&bucket).is_err());
        assert!(js.object_store("O").is_err());
        let count = js.number(&mut None, &bucket, "k", Number::Up { most: 1 }, Duration::from_secs(5));
        assert!(count.unwrap_err().contains("non-clustered"));
        assert_eq!(js.api("STREAM.NAMES".into(), Bytes::new()).unwrap()["total"], json!(0));
    }

    fn error(code: u64) -> Value {
        json!({"error": {"code": 503, "err_code": code, "description": "said"}})
    }

    /// The batch of `subjects`, confirmed within a second.
    fn confirmed(mut batch: Batch, subjects: &[&str]) -> Result<Vec<String>, String> {
        batch.wait = Duration::from_secs(1);
        for subject in subjects {
            batch.publish(subject, "x").unwrap();
        }
        batch.confirm_each().map(lines)
    }

    fn lines(refused: Vec<Refused>) -> Vec<String> {
        let bus = |r: &Refused| if r.of_the_bus { ", the bus" } else { "" };
        refused.into_iter().map(|r| format!("{} {} {}{}", r.subject, r.error, r.lasting, bus(&r))).collect()
    }

    #[test]
    #[ignore]
    fn no_leader_a_publish_sent_again_takes_no_stream_for_a_state_of_the_bus() {
        let server = Server::without_jetstream();
        let cluster = Cluster::on(&server, json!({"total": 1, "streams": [stream("VEJAS", "vx.>")]}));
        let bus = connect_own(&server.url()).unwrap();
        bus.read_streams();
        cluster.says(Some(error(STREAM_NOT_FOUND)));
        // the subject of a stream that went, and one that no stream ever stored
        let subjects = ["vx.a", "u.one"];
        let none = |of_the_bus: &str| subjects.map(|s| format!("{s} no stream stores this subject false{of_the_bus}"));
        // a run's own emit to a subject that no stream stores counts as read
        assert_eq!(confirmed(bus.batch_stored("vx"), &subjects).unwrap(), none("")[..1]);
        for made in [bus.batch_stored("vx"), bus.batch_of_a_source()] {
            let mut batch = made;
            batch.wait = Duration::from_secs(1);
            subjects.iter().for_each(|subject| batch.publish(subject, "x").unwrap());
            assert_eq!(batch.confirm_sent_again().map(|answered| lines(answered.refused)).unwrap(), none(", the bus"));
        }
    }

    #[test]
    #[ignore]
    fn no_leader_a_publish_no_one_answers_waits_for_the_bus_while_its_stream_is_there() {
        let server = Server::without_jetstream();
        let cluster = Cluster::on(&server, json!({"total": 1, "streams": [stream("S", "s.>")]}));
        let bus = connect_own(&server.url()).unwrap();
        bus.read_streams();
        assert_eq!(cluster.asked(), ["LIST"]);
        let unheard = |subject: &str| format!("{subject} S takes {subject}, and none of its servers answers for it now false, the bus");
        let unheard = Ok(vec![unheard("s.one"), unheard("s.two"), unheard("s.one")]);
        let emits = ["s.one", "s.two", "s.one"];
        // no answer, "temporarily unavailable", and an answer: it is there
        for info in [None, Some(error(10008)), Some(stream("S", "s.>"))] {
            // a `10008` is asked again for as long as there is time
            let unavailable = info.as_ref().is_some_and(|said| said["error"]["err_code"] == NOT_AVAILABLE);
            let once = |asked: Vec<String>| {
                let times = if unavailable { 2..=6 } else { 1..=1 };
                assert!(times.contains(&asked.len()) && asked.iter().all(|what| what == "INFO.S"), "{asked:?}");
            };
            cluster.says(info);
            let began = Instant::now();
            assert_eq!(confirmed(bus.batch_stored("s"), &emits), unheard);
            assert!(began.elapsed() < Duration::from_secs(2), "{:?}", began.elapsed());
            once(cluster.asked());
            let of_a_source = Err("S takes s.one, and none of its servers answers for it now".to_string());
            assert_eq!(confirmed(bus.batch_of_a_source(), &emits), of_a_source);
            once(cluster.asked());
        }
        // the server has no such stream, or it does not take the subject
        for info in [error(STREAM_NOT_FOUND), stream("S", "other.>")] {
            cluster.says(Some(info));
            let refused = confirmed(bus.batch_stored("s"), &emits).unwrap();
            assert_eq!(refused, emits.map(|s| format!("{s} no stream stores this subject false")));
            assert_eq!(cluster.asked(), ["INFO.S"]);
        }
        // a subject that no known stream takes asks nothing
        assert_eq!(confirmed(bus.batch_of_a_source(), &["u.one"]).unwrap(), ["u.one no stream stores this subject false"]);
        assert!(confirmed(bus.batch_stored("s"), &["u.one"]).unwrap().is_empty());
        assert!(cluster.asked().is_empty());
    }

    /// A client of the server that takes one publish on `subject`, answers it
    /// with `said`, and is gone from the subject.
    fn answers_once(server: &Server, subject: &str, said: Value) {
        use std::io::{BufRead, BufReader, Write};
        let mut to = std::net::TcpStream::connect(("127.0.0.1", server.port())).unwrap();
        to.set_read_timeout(Some(Duration::from_secs(60))).unwrap();
        let mut from = BufReader::new(to.try_clone().unwrap());
        let hello = "CONNECT {\"verbose\":false,\"headers\":true}\r\n";
        to.write_all(format!("{hello}SUB {subject} 1\r\nUNSUB 1 1\r\nPING\r\n").as_bytes()).unwrap();
        let mut line = String::new();
        while line.trim_end() != "PONG" {
            line.clear();
            from.read_line(&mut line).unwrap();
        }
        let said = said.to_string();
        std::thread::spawn(move || {
            let mut line = String::new();
            while !line.contains("MSG ") {
                line.clear();
                if from.read_line(&mut line).unwrap_or(0) == 0 {
                    return;
                }
            }
            // MSG or HMSG: the subject, the subscription, then the reply
            let reply = line.split_whitespace().nth(3).unwrap().to_string();
            to.write_all(format!("PUB {reply} {}\r\n{said}\r\n", said.len()).as_bytes()).unwrap();
        });
    }

    /// A message that is stored has a sequence of 1 at least: "duplicate" with
    /// none is a message that is still being stored, for a publish alone as for
    /// one of a batch.
    #[test]
    #[ignore]
    fn a_duplicate_with_no_sequence_is_not_stored_yet() {
        let server = Server::without_jetstream();
        let bus = connect_own(&server.url()).unwrap();
        let js = bus.jetstream();
        let duplicate = |sequence: u64| json!({"stream": "VEJAS", "seq": sequence, "duplicate": true});
        let envelope = Envelope { id: Some("1".into()), ..Envelope::default() };
        let in_process = "duplicate message id is in process (code 409, error code 10158)";

        answers_once(&server, "s.one", duplicate(0));
        let refused = js.publish_carrying("s.one", "x", &envelope).unwrap_err();
        assert_eq!((refused.error.as_str(), refused.lasting), (in_process, false));
        answers_once(&server, "s.one", duplicate(7));
        assert_eq!(js.publish_carrying("s.one", "x", &envelope), Ok(Stored { sequence: 7, duplicate: true }));

        let sent = || {
            let mut batch = bus.batch_stored("s");
            batch.publish("s.one", "x").unwrap();
            batch.confirm_answered().unwrap()
        };
        answers_once(&server, "s.one", duplicate(0));
        let answered = sent();
        let said: Vec<_> = answered.refused.iter().map(|r| (r.error.as_str(), r.lasting, r.of_the_bus)).collect();
        assert_eq!((said, answered.duplicates), (vec![(in_process, false, true)], vec![]));
        answers_once(&server, "s.one", duplicate(7));
        let answered = sent();
        assert_eq!((answered.refused.len(), answered.duplicates), (0, vec![0]));
    }

    #[test]
    #[ignore]
    fn no_leader_a_refusal_keeps_what_it_says_beside_a_publish_no_one_answers() {
        let server = Server::without_jetstream();
        let cluster = Cluster::on(&server, json!({"total": 1, "streams": [stream("S", "s.>")]}));
        cluster.says(Some(stream("S", "s.>")));
        let bus = connect_own(&server.url()).unwrap();
        bus.read_streams();
        let too_large = json!({"error": {"code": 400, "err_code": 10054, "description": "message size exceeds maximum allowed"}});
        answers_once(&server, "s.one", too_large);
        let refused = confirmed(bus.batch_stored("s"), &["s.one", "s.one"]).unwrap();
        assert!(refused[0].starts_with("s.one message size exceeds maximum allowed"), "{refused:?}");
        assert!(refused[0].ends_with(" true"), "{refused:?}");
        assert_eq!(refused[1], "s.one S takes s.one, and none of its servers answers for it now false, the bus");
    }

    #[test]
    fn the_runtimes_own_stream_takes_the_root_until_it_is_seen() {
        let own = crate::names::here().stream.as_str();
        let stream = |name: &str, subjects: &[&str]| Stream {
            name: name.into(),
            subjects: subjects.iter().map(|s| s.to_string()).collect(),
            answers: true,
            replicas: 1,
        };
        let mute = |name: &str, subjects: &[&str]| Some(vec![Stream { answers: false, ..stream(name, subjects) }]);
        let other = || Some(vec![stream("OTHER", &["vx.other.>", "u.>"])]);
        for (streams, subject, taken) in [
            (None, "vx.a", Some(own)),
            (None, "u.a", None),
            // read, and it is not there
            (Some(Vec::new()), "vx.a", Some(own)),
            (other(), "vx.a", Some(own)),
            (other(), "vx.other.a", Some("OTHER")),
            (other(), "u.a", Some("OTHER")),
            (other(), "w.a", None),
            // it is there, and takes a part of the root
            (Some(vec![stream(own, &["vx.orders.>"])]), "vx.orders.a", Some(own)),
            (Some(vec![stream(own, &["vx.orders.>"])]), "vx.a", None),
            // one that stores without a word: no answer is waited for
            (mute(own, &["vx.>"]), "vx.a", None),
            (mute("LOGS", &["vx.logs.>"]), "vx.logs.a", None),
            (mute("LOGS", &["vx.logs.>"]), "vx.a", Some(own)),
        ] {
            assert_eq!(taker(streams.as_deref(), "vx.>", subject), taken, "{subject}");
        }
    }

    #[test]
    #[ignore]
    fn no_leader_nor_stream_an_emit_of_the_root_is_refused_until_the_stream_is_there() {
        let server = Server::start();
        let bus = connect_own(&server.url()).unwrap();
        bus.read_streams();
        let own = &crate::names::here().stream;
        assert!(!bus.has_stream(own));
        let emits = ["vx.a", "u.a"];
        assert_eq!(confirmed(bus.batch_stored("vx"), &emits).unwrap(), ["vx.a no stream stores this subject false"]);
        bus.jetstream().add_stream(&StreamConfig::bus(own, "vx")).unwrap();
        assert!(confirmed(bus.batch_stored("vx"), &emits).unwrap().is_empty());
        assert_eq!(bus.jetstream().stream_state(own).unwrap().messages, 1);

        // one that stores without a word keeps the barrier, the runtime's own or another
        bus.jetstream().delete_stream(own).unwrap();
        for name in [own.as_str(), "LOGS"] {
            let mute = json!({"name": name, "subjects": ["vx.>"], "no_ack": true, "storage": "memory"});
            bus.jetstream().api(format!("STREAM.CREATE.{name}"), mute.to_string().into()).unwrap();
            let fresh = connect_own(&server.url()).unwrap();
            fresh.read_streams();
            assert_eq!(fresh.has_stream(own), name == own);
            assert!(confirmed(fresh.batch_stored("vx"), &emits).unwrap().is_empty(), "{name}");
            assert_eq!(fresh.jetstream().stream_state(name).unwrap().messages, 1, "{name}");
            bus.jetstream().delete_stream(name).unwrap();
        }
    }

    #[test]
    #[ignore]
    fn no_leader_before_the_streams_are_read_the_runtimes_own_is_asked() {
        let server = Server::without_jetstream();
        let cluster = Cluster::on(&server, error(10008));
        let bus = connect_own(&server.url()).unwrap();
        bus.read_streams();
        let unheard = "VEJAS takes vx.a, and none of its servers answers for it now".to_string();
        assert_eq!(confirmed(bus.batch_stored("vx"), &["vx.a"]), Ok(vec![format!("vx.a {unheard} false, the bus")]));
        // a source's batch is tried again whole
        assert_eq!(confirmed(bus.batch_of_a_source(), &["vx.a"]), Err(unheard));
        cluster.says(Some(error(STREAM_NOT_FOUND)));
        assert_eq!(confirmed(bus.batch_stored("vx"), &["vx.a"]).unwrap(), ["vx.a no stream stores this subject false"]);
    }

    #[test]
    #[ignore]
    fn no_leader_a_list_that_names_missing_streams_keeps_what_was_known() {
        let server = Server::without_jetstream();
        let first = json!({"total": 3, "streams": [stream("A", "a.>")], "missing": ["B", "VEJAS"]});
        let cluster = Cluster::on(&server, first);
        let bus = connect_own(&server.url()).unwrap();
        let read = |list: Option<Value>| {
            if let Some(list) = list {
                *cluster.list.lock().unwrap() = list;
                bus.streams_lock().read_at = None;
            }
            bus.read_streams();
            let seen = bus.streams_seen().unwrap();
            seen.iter().map(|s| format!("{} {}", s.name, s.subjects.join(","))).collect::<Vec<_>>()
        };
        // those that answered, and the runtime's own; one page was enough
        assert_eq!(read(None), ["A a.>", "VEJAS vx.>"]);
        assert_eq!(cluster.asked(), ["LIST"]);
        let whole = json!({"total": 2, "streams": [stream("A", "a.>"), stream("B", "b.>")]});
        assert_eq!(read(Some(whole)), ["A a.>", "B b.>"]);
        let without = json!({"total": 2, "streams": [stream("A", "a.>")], "missing": ["B"]});
        assert_eq!(read(Some(without)), ["A a.>", "B b.>"]);
        cluster.asked();
        let unheard = "b.one B takes b.one, and none of its servers answers for it now false, the bus";
        assert_eq!(confirmed(bus.batch_stored("vx"), &["b.one"]), Ok(vec![unheard.to_string()]));
    }

    #[test]
    fn a_time_the_server_writes_is_read() {
        let at = |secs: u64, nanos: u32| std::time::UNIX_EPOCH + Duration::new(secs, nanos);
        assert_eq!(utc("1970-01-01T00:00:00Z"), Some(at(0, 0)));
        assert_eq!(utc("2026-12-04T12:11:01.791722341Z"), Some(at(1_796_386_261, 791_722_341)));
        assert_eq!(utc("2000-02-29T23:59:59.5Z"), Some(at(951_868_799, 500_000_000)));
        for bad in ["2026-12-04T12:11:01", "2026-13-04T12:11:01Z", "2026-12-04 12:11:01Z", "2026-12-04T12:11:01.x1Z", ""] {
            assert_eq!(utc(bad), None, "{bad}");
        }
    }

    /// Keys are read together, in their order, a deleted one as none; and a
    /// server that answers nothing is waited for once, not once a key.
    #[test]
    #[ignore]
    fn several_keys_are_read_at_a_time() {
        let server = Server::start();
        let js = connect(&server.url()).unwrap().jetstream();
        let kv = js.key_value(&KvConfig { bucket: "Q".into(), history: 2, ..Default::default() }).unwrap();
        let keys: Vec<String> = (0..100).map(|n| format!("k-{n}")).collect();
        for key in &keys {
            kv.put(key, key).unwrap();
        }
        kv.delete("k-40").unwrap();
        let asked: Vec<String> = keys.iter().rev().cloned().chain(["never".to_string()]).collect();
        let read = kv.entries(&asked).unwrap();
        assert_eq!(read.len(), 101);
        for (key, entry) in asked.iter().zip(&read) {
            assert_eq!(entry, &kv.entry(key).unwrap(), "{key}");
            assert_eq!(entry.is_none(), key == "k-40" || key == "never", "{key}");
        }
        assert_eq!(kv.entries(&[]).unwrap(), []);
        server.freeze(true);
        let began = Instant::now();
        assert!(kv.entries(&asked).is_err());
        assert!(began.elapsed() < Duration::from_secs(20), "{:?}", began.elapsed());
        server.freeze(false);
    }

    #[test]
    #[ignore]
    fn a_bucket_takes_its_bounds_when_it_exists_already() {
        let server = Server::start();
        let js = connect(&server.url()).unwrap().jetstream();
        // a bucket as an earlier release made it: no age, no size
        let config = KvConfig { bucket: "Q".into(), history: 8, ..Default::default() };
        let kv = js.key_value(&config).unwrap();
        kv.put("kept", "a value from before").unwrap();
        assert_eq!(kv.size().unwrap().max_bytes, None);
        let bounded = KvConfig { max_age: Duration::from_secs(3600), max_bytes: 4096, ..config.clone() };
        // opened as it is, its limits untouched
        let kv = js.try_key_value(&bounded).unwrap();
        assert_eq!((kv.size().unwrap().max_bytes, kv.max_age()), (None, Duration::ZERO));
        // put: the two limits change, and what it holds stays
        let kv = js.put_key_value(&bounded).unwrap();
        let size = kv.size().unwrap();
        assert_eq!((size.max_bytes, kv.max_age()), (Some(4096), Duration::from_secs(3600)));
        assert!(size.bytes > 0, "{size:?}");
        assert_eq!(kv.get("kept").unwrap().as_deref(), Some(&b"a value from before"[..]));
        assert_eq!(kv.entry("kept").unwrap().unwrap().revision, 1, "nothing was written again");
        // full, it refuses every write, a compare-and-set too
        let big = vec![b'x'; 1000];
        let mut refused = None;
        for n in 0..8 {
            if let Err(e) = kv.put(&format!("k{n}"), &big) {
                refused = Some(e);
                break;
            }
        }
        let refused = refused.expect("a full bucket refuses a write");
        assert!(refused.contains("maximum bytes"), "{refused}");
        let rev = kv.entry("kept").unwrap().unwrap().revision;
        assert!(kv.update("kept", &big, rev).is_err(), "an update of a full bucket");
        // and once on the server, a second put changes nothing
        js.put_key_value(&bounded).unwrap();
        // a bucket that is not there is made with them
        let fresh = js.put_key_value(&KvConfig { bucket: "R".into(), ..bounded }).unwrap();
        assert_eq!(fresh.size().unwrap().max_bytes, Some(4096));
    }

    #[test]
    #[ignore]
    fn a_watch_opens_with_what_is_there_and_follows() {
        let server = Server::start();
        let js = connect(&server.url()).unwrap().jetstream();
        let kv = js
            .key_value(&KvConfig {
                bucket: "T".into(),
                history: 4,
                ..Default::default()
            })
            .unwrap();
        assert!(kv.keys().unwrap().is_empty());
        kv.put("before", "1").unwrap();
        let mut watch = kv.watch_all().unwrap();
        let wait = Duration::from_secs(2);
        assert_eq!(watch.next_timeout(wait).unwrap().as_deref(), Some("before"));
        kv.put("after", "2").unwrap();
        assert_eq!(watch.next_timeout(wait).unwrap().as_deref(), Some("after"));
        assert_eq!(watch.next_timeout(Duration::from_millis(50)).unwrap(), None);
    }

    #[test]
    #[ignore]
    fn a_watch_goes_on_after_a_restart_or_says_it_ended() {
        let mut server = Server::start();
        let url = server.url();
        let js = connect(&url).unwrap().jetstream();
        let kv = js
            .key_value(&KvConfig {
                bucket: "T".into(),
                history: 4,
                ..Default::default()
            })
            .unwrap();
        let mut watch = kv.watch_all().unwrap();
        server.restart();
        until("the bus is back", || connect(&url).is_ok());
        kv.put("after", "1").unwrap();
        let start = Instant::now();
        loop {
            assert!(
                start.elapsed() < Duration::from_secs(30),
                "the watch went silent"
            );
            match watch.next_timeout(Duration::from_millis(500)) {
                Ok(Some(key)) => {
                    assert_eq!(key, "after");
                    break;
                }
                Ok(None) => continue,
                // `version_watch` opens it again from here, and reads what is there
                Err(_) => watch = kv.watch_all().unwrap(),
            }
        }
    }

    #[test]
    #[ignore]
    fn credentials_in_the_url_are_used() {
        let server = Server::start_with(&["--user", "alice", "--pass", "s3cret"]);
        let at = format!("127.0.0.1:{}", server.port);
        assert!(
            connect(&format!("nats://{at}")).is_err(),
            "the server wants credentials"
        );
        assert!(connect(&format!("nats://alice:wrong@{at}")).is_err());
        connect(&format!("nats://alice:s3cret@{at}")).unwrap();
        let server = Server::start_with(&["--auth", "t0ken"]);
        connect(&format!("nats://t0ken@127.0.0.1:{}", server.port)).unwrap();
    }

    /// `openssl rand -base64` ends with an `=`; a comma would end the server.
    #[test]
    #[ignore]
    fn credentials_in_the_url_are_read_as_a_url_writes_them() {
        let server = Server::start_with(&["--user", "al@ice", "--pass", "p@s=s:,%é"]);
        let at = format!("127.0.0.1:{}", server.port);
        connect(&format!("nats://al%40ice:p%40s%3Ds%3A%2C%25%C3%A9@{at}")).unwrap();
        connect(&format!("nats://al@ice:p@s=s:%2C%é@{at}")).unwrap();
        assert!(connect(&format!("nats://al%40ice:p%2540s=s:%2C%é@{at}")).is_err());
        let server = Server::start_with(&["--auth", "t0k/en="]);
        connect(&format!("nats://t0k%2Fen=@127.0.0.1:{}", server.port)).unwrap();
    }

    #[test]
    #[ignore]
    fn an_object_comes_back_whole_and_a_missing_one_is_none() {
        let server = Server::start();
        let js = connect(&server.url()).unwrap().jetstream();
        let objects = js.object_store("T").unwrap();
        assert_eq!(objects.get("detect:x").unwrap(), None);
        let big: Vec<u8> = (0..300_000u32).map(|i| i as u8).collect();
        objects.put("detect:x", &big).unwrap();
        assert_eq!(objects.get("detect:x").unwrap().as_deref(), Some(&big[..]));
        objects.put("detect:x", b"smaller").unwrap();
        assert_eq!(
            objects.get("detect:x").unwrap().as_deref(),
            Some(&b"smaller"[..])
        );
    }
}
