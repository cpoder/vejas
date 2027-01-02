//! The keys of the identity provider whose tokens open the API: where they are
//! read, when, what holds while they cannot be, and whether a token is one that
//! they signed. What a token must hold is `jwt.rs`'s.
//!
//! The keys are inside the `Tokens` of the provider they come from, so that no
//! request judges one provider's token by another's keys. One reading at a time,
//! in a thread of its own, which no request waits for unless its token names a
//! key that is not there.

use crate::connectors::{asking_gzip, decoded, trust};
use std::io::Read;
use std::path::PathBuf;
use std::sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use crate::jwt::{self, Claims, Keys, Wanted, Why};

/// A larger JWK Set is refused.
const MAX_SET: u64 = 1024 * 1024;

/// The lines of the keys left aside that a reading may write.
const ASIDE_LINES: usize = 10;

/// Where the provider's keys are read: the `keys` of `@tokens`.
#[derive(PartialEq)]
pub(crate) enum Source {
    Address(url::Url),
    File(PathBuf),
}

impl Source {
    /// An `https://` address, an `http://` one on the loopback alone, neither
    /// with a user or a password, or an absolute path. None for any other text.
    pub(crate) fn of(text: &str) -> Option<Source> {
        if text.starts_with('/') {
            return Some(Source::File(PathBuf::from(text)));
        }
        if !(text.starts_with("https://") || text.starts_with("http://")) {
            return None;
        }
        let url = url::Url::parse(text).ok()?;
        if !url.username().is_empty() || url.password().is_some() {
            return None;
        }
        // in clear, the name must need no resolver but the machine's own
        let here = match url.host()? {
            url::Host::Domain(name) => name == "localhost",
            url::Host::Ipv4(address) => address.is_loopback(),
            url::Host::Ipv6(address) => address.is_loopback(),
        };
        (url.scheme() == "https" || here).then_some(Source::Address(url))
    }

    /// How the log names it: the host of an address, never the address whole.
    fn named(&self) -> String {
        match self {
            Source::Address(url) => url.host_str().unwrap_or("the provider").to_string(),
            Source::File(path) => path.display().to_string(),
        }
    }
}

/// The durations of the readings.
#[derive(Clone, Copy)]
pub(crate) struct Pace {
    /// The most a reading of an address takes.
    pub(crate) read: Duration,
    /// From a reading that gave keys to the next one.
    pub(crate) again: Duration,
    /// From a reading that failed to the next one, while there is no key.
    pub(crate) without_keys: Duration,
    /// The same while keys hold.
    pub(crate) failed: Duration,
    /// A token that names an unknown key asks for no reading sooner than this
    /// after the last one began.
    pub(crate) unknown: Duration,
    /// How long the keys hold after the last reading that gave them.
    pub(crate) hold: Duration,
    /// The longest a request waits for a reading.
    pub(crate) wait: Duration,
    /// From a line that says a failure to the next one, while it lasts.
    pub(crate) say: Duration,
}

impl Default for Pace {
    fn default() -> Pace {
        let secs = Duration::from_secs;
        Pace {
            read: secs(5),
            again: secs(60 * 60),
            without_keys: secs(10),
            failed: secs(60),
            unknown: secs(60),
            hold: secs(24 * 60 * 60),
            wait: secs(6),
            say: secs(10 * 60),
        }
    }
}

#[derive(Default)]
struct State {
    /// Those of the last reading that gave some; `held` says if they still do.
    keys: Option<Arc<Keys>>,
    aside: Vec<String>,
    /// The last reading that gave keys, on both clocks.
    read: Option<(Instant, SystemTime)>,
    begun: Option<Instant>,
    /// When the next reading is due; none before the first one ends.
    next: Option<Instant>,
    reading: bool,
    /// A reload asked for a reading while one was under way.
    again: bool,
    /// The readings that have ended.
    ended: u64,
    waiting: usize,
    /// The last line said of the failure under way, and when.
    failing: Option<(Instant, String)>,
    /// The reading under way is one that the start or a reload asked for.
    asked: bool,
}

/// Of the request slots, half may wait for a reading, one at least.
fn most_waiting(slots: usize) -> usize {
    (slots / 2).max(1)
}

/// What the keys say of a token.
pub(crate) enum Judged {
    Claims(Claims),
    Refused(Why),
    /// No key to judge it by, or none that came in time.
    NoKeys,
}

/// The provider of `@tokens`, and its keys as last read.
pub(crate) struct Tokens {
    pub(crate) issuer: String,
    pub(crate) audience: String,
    from: Source,
    pace: Pace,
    /// The requests that may wait for a reading at once.
    most_waiting: usize,
    state: Mutex<State>,
    changed: Condvar,
}

impl Tokens {
    pub(crate) fn new(issuer: String, audience: String, from: Source) -> Tokens {
        Tokens {
            issuer,
            audience,
            from,
            pace: Pace::default(),
            most_waiting: most_waiting(crate::http::http_max_inflight()),
            state: Mutex::default(),
            changed: Condvar::new(),
        }
    }

    /// The same three settings: the keys read for one serve the other.
    pub(crate) fn same(&self, other: &Tokens) -> bool {
        self.issuer == other.issuer && self.audience == other.audience && self.from == other.from
    }

    fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// The keys that hold now.
    fn held(&self, state: &State) -> Option<Arc<Keys>> {
        state.read.filter(|(at, _)| at.elapsed() < self.pace.hold).and(state.keys.clone())
    }

    /// The last reading that gave keys, for `/metrics`.
    pub(crate) fn keys_read(&self) -> Option<SystemTime> {
        self.state().read.map(|(_, at)| at)
    }

    /// A reading now, or after the one under way: at the start and at each
    /// reload.
    pub(crate) fn read_now(self: &Arc<Self>) {
        let mut state = self.state();
        if state.reading {
            state.again = true;
        } else {
            state.asked = true;
            self.begin(state);
        }
    }

    /// The reading that is due, asked for by a loop that turns more often.
    pub(crate) fn look_if_due(self: &Arc<Self>) {
        let state = self.state();
        if !state.reading && state.next.is_none_or(|at| Instant::now() >= at) {
            self.begin(state);
        }
    }

    /// Whether `token` is one that the provider signed for this API and holds
    /// now. A token that names an unknown key waits for a reading.
    pub(crate) fn judge(self: &Arc<Self>, token: &str) -> Judged {
        let (keys, seen) = {
            let state = self.state();
            (self.held(&state), state.ended)
        };
        let judged = self.by(keys, token);
        if !matches!(judged, Judged::Refused(Why::UnknownKey)) {
            return judged;
        }
        let mut state = self.state();
        if state.ended == seen {
            if !state.reading {
                if state.begun.is_some_and(|at| at.elapsed() < self.pace.unknown) {
                    return judged;
                }
                self.begin(state);
                state = self.state();
            }
            if state.ended == seen {
                if state.waiting >= self.most_waiting {
                    return Judged::NoKeys;
                }
                state.waiting += 1;
                state = self
                    .changed
                    .wait_timeout_while(state, self.pace.wait, |s| s.ended == seen)
                    .unwrap_or_else(PoisonError::into_inner)
                    .0;
                state.waiting -= 1;
                if state.ended == seen {
                    return Judged::NoKeys;
                }
            }
        }
        let keys = self.held(&state);
        drop(state);
        self.by(keys, token)
    }

    fn by(&self, keys: Option<Arc<Keys>>, token: &str) -> Judged {
        let Some(keys) = keys else { return Judged::NoKeys };
        let wanted = Wanted { issuer: &self.issuer, audience: &self.audience };
        // a clock set before 1970 is not one to judge an end by
        let Ok(now) = SystemTime::now().duration_since(UNIX_EPOCH) else { return Judged::NoKeys };
        match jwt::verify(token, &keys, &wanted, now.as_secs()) {
            Ok(claims) => Judged::Claims(claims),
            Err(why) => Judged::Refused(why),
        }
    }

    /// Starts a reading; the caller has seen that none is under way.
    fn begin(self: &Arc<Self>, mut state: MutexGuard<'_, State>) {
        state.reading = true;
        state.begun = Some(Instant::now());
        drop(state);
        let tokens = self.clone();
        let started = std::thread::Builder::new().name("api-token-keys".into()).spawn(move || {
            // a reading that panics would leave no other one to be started
            let read = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                tokens.fetch().and_then(|text| Keys::parse(&text))
            }));
            tokens.end(read.unwrap_or_else(|_| Err("the reading stopped on an error of the runtime".into())));
        });
        if started.is_err() {
            self.end(Err("no thread could be started for it".into()));
        }
    }

    fn end(self: &Arc<Self>, read: Result<(Keys, Vec<String>), String>) {
        let mut state = self.state();
        let lines = self.ended(&mut state, read);
        state.reading = false;
        if std::mem::take(&mut state.again) {
            state.asked = true;
            self.begin(state);
        } else {
            drop(state);
        }
        self.changed.notify_all();
        for line in lines {
            eprintln!("{line}");
        }
    }

    /// What a reading that ends leaves, and the lines it has to say.
    fn ended(&self, state: &mut State, read: Result<(Keys, Vec<String>), String>) -> Vec<String> {
        let (now, from) = (Instant::now(), self.from.named());
        let counted = |n: usize| format!("{n} key{}", if n == 1 { "" } else { "s" });
        let mut lines = Vec::new();
        state.ended += 1;
        let asked = std::mem::take(&mut state.asked);
        match read {
            Ok((keys, aside)) => {
                if state.failing.take().is_some() {
                    lines.push(format!("[vejas] api tokens: the keys of {from} are read again"));
                }
                if state.keys.as_deref() != Some(&keys) || state.aside != aside {
                    lines.push(format!("[vejas] api tokens: {} of {from}", counted(keys.len())));
                    lines.extend(aside.iter().take(ASIDE_LINES).map(|why| format!("[vejas] api tokens: {from}: {why}")));
                    let more = aside.len().saturating_sub(ASIDE_LINES);
                    if more > 0 {
                        lines.push(format!("[vejas] api tokens: {from}: {more} more left aside"));
                    }
                }
                state.keys = Some(Arc::new(keys));
                state.aside = aside;
                state.read = Some((now, SystemTime::now()));
                state.next = Some(now + self.pace.again);
            }
            Err(why) => {
                let held = self.held(state);
                state.next = Some(now + if held.is_some() { self.pace.failed } else { self.pace.without_keys });
                let holds = match held.map(|keys| keys.len()) {
                    Some(1) => "the key read before holds".to_string(),
                    Some(n) => format!("the {n} keys read before hold"),
                    None => "no token is taken until then".to_string(),
                };
                let line = format!("[vejas] api tokens: the keys of {from} cannot be read, {why}; {holds}");
                let due = |(at, said): &(Instant, String)| *said != line || now.duration_since(*at) >= self.pace.say;
                if asked || state.failing.as_ref().is_none_or(due) {
                    state.failing = Some((now, line.clone()));
                    lines.push(line);
                }
            }
        }
        lines
    }

    /// The text of the provider's JWK Set. No sentence has the address.
    fn fetch(&self) -> Result<String, String> {
        match &self.from {
            Source::Address(url) => {
                let agent = ureq::AgentBuilder::new()
                    .timeout(self.pace.read)
                    .timeout_connect(self.pace.read)
                    .redirects(0)
                    .tls_config(trust::default_tls())
                    .build();
                let answer = asking_gzip(agent.get(url.as_str())).call().map_err(|e| match e {
                    ureq::Error::Status(code, _) => format!("it answers {code}"),
                    ureq::Error::Transport(t) => unreached(&t),
                })?;
                if answer.status() != 200 {
                    return Err(format!("it answers {}, and 200 alone is taken", answer.status()));
                }
                let coding = answer.all("content-encoding").join(", ");
                let body = decoded(answer.into_reader(), &coding);
                bounded(body.map_err(|e| format!("it cannot be read to its end ({})", e.kind()))?)
            }
            Source::File(path) => {
                let cannot = |e: std::io::Error| format!("the file cannot be read: {e}");
                // a pipe or a device could be read for ever
                if !std::fs::metadata(path).map_err(cannot)?.is_file() {
                    return Err("it is not a file".into());
                }
                bounded(std::fs::File::open(path).map_err(cannot)?)
            }
        }
    }
}

/// Why no answer came, never with the address. A certificate that is refused is
/// said as for a connector, but no connector's `CA` serves here.
fn unreached(t: &ureq::Transport) -> String {
    match trust::said(t) {
        Some(said) => said.replace("CA in the connector, or for every connection with ", ""),
        None => format!("it cannot be reached ({})", t.kind()),
    }
}

/// The text `from` gives, when it is no more than a set may be.
fn bounded(from: impl Read) -> Result<String, String> {
    let mut text = Vec::new();
    from.take(MAX_SET + 1).read_to_end(&mut text).map_err(|e| format!("it cannot be read to its end ({})", e.kind()))?;
    if text.len() as u64 > MAX_SET {
        return Err("it is over 1 MiB".into());
    }
    String::from_utf8(text).map_err(|_| "it is not a JWK Set".into())
}

#[cfg(test)]
#[path = "tests/tokens/tests.rs"]
pub(crate) mod tests;
