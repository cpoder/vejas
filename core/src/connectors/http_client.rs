//! The HTTP client (ureq and rustls, in the binary).

use vejas_connector::clock::iso8601_utc;
use std::time::Duration;

use serde_json::{Map, Value};
use vejas_connector::Failed;

use super::{trust, Config};
use trust::Calls;
use vejas_connector::settings::{setting, whole, Kind, Setting, DAY_MS};
use crate::trace;

// A pure-Rust HTTP client compiled into the runtime — no `curl` shell-out, no
// process-per-request, and nothing sensitive on argv (/proc/<pid>/cmdline is
// world-readable): the URL and every header, Authorization above all, live only
// in memory. This is what let `curl` leave the Docker image entirely.

/// A pooled, blocking HTTP(S) agent shared by http-poll / oauth-poll and the
/// drivers' probes, so connections stay alive across requests. Pure-Rust
/// TLS (rustls); credentials ride in the headers, in memory, never argv. It
/// follows no redirect (see [`refused`]).
static HTTP_AGENT: std::sync::OnceLock<ureq::Agent> = std::sync::OnceLock::new();
pub(crate) fn http_agent() -> &'static ureq::Agent {
    HTTP_AGENT.get_or_init(|| Calls::Poll.agent(trust::default_tls()))
}

/// The agent of a connector that polls: [`http_agent`], or one of its own.
pub(super) fn poll_agent(config: &Config) -> Result<ureq::Agent, String> {
    trust::agent(config, Calls::Poll, http_agent())
}

/// [`poll_agent`] as the connector starts: files that cannot be read stop it.
pub(super) fn poll_starts(config: &Config) -> Result<(), String> {
    trust::agent_at_start(config, Calls::Poll, http_agent()).map(drop)
}

/// The agent of a connector's test, which a person asks for: of its files as
/// they are now, and nothing else keeps it.
pub(super) fn probe_agent(config: &Config) -> Result<ureq::Agent, String> {
    Ok(Calls::Poll.agent(trust::tls(config)?))
}

/// What a URL a secret store handed out is named: none of its parts, since
/// its host may be the credential (`<id>.m.pipedream.net`).
const STORED_URL: &str = "a URL a secret store holds";

/// The host a URL names, `host[:port]`, for a log line or an error: never its
/// user info, its path or its query, where credentials ride, and nothing of a
/// URL a store handed out. A URL that does not parse is not guessed at.
pub(crate) fn host_of(url: &str) -> String {
    if crate::secrets::is_stored_url(url) {
        return STORED_URL.into();
    }
    match url::Url::parse(url) {
        Ok(url) => match (url.host_str(), url.port()) {
            (Some(host), Some(port)) => format!("{host}:{port}"),
            (Some(host), None) => host.to_string(),
            (None, _) => "a URL with no host".into(),
        },
        Err(_) => "a URL that does not parse".into(),
    }
}

/// A URL as an event names it: its scheme, host and path, without its user
/// info and its query, and with any value a secret store handed out masked;
/// nothing of a URL a store handed out.
pub(crate) fn url_shown(url: &str) -> String {
    if crate::secrets::is_stored_url(url) {
        return STORED_URL.into();
    }
    match url::Url::parse(url) {
        Ok(parsed) => crate::record::shown().error(&format!("{}://{}{}", parsed.scheme(), host_of(url), parsed.path())),
        Err(_) => "a URL that does not parse".into(),
    }
}

/// An endpoint the configuration names, `/data?code=…` or a whole URL, as an
/// error or a page names it: without its query, and a whole URL as
/// [`url_shown`] shows one, without its user info.
pub(crate) fn path_shown(endpoint: &str) -> std::borrow::Cow<'_, str> {
    if endpoint.contains("://") {
        return std::borrow::Cow::Owned(url_shown(endpoint));
    }
    std::borrow::Cow::Borrowed(&endpoint[..endpoint.find(['?', '#']).unwrap_or(endpoint.len())])
}

/// The shortest user info or query value taken for a credential: shorter
/// ones, `page=1`, would mask the answer's text everywhere they occur.
const SHORTEST_SECRET: usize = 6;
/// The shortest path segment taken for a token, which has a digit in it or
/// reads as random: a webhook's address carries its credential in the path,
/// where a resource is named shorter, or in words (`deviceManagement`). A
/// shorter token is not found.
const SHORTEST_TOKEN: usize = 16;
/// The shortest reading of a value looked for in an answer.
const SHORTEST_READING: usize = 4;
/// What an escape takes, at most, for each byte it stands for (`\u002B`).
const ESCAPED_MOST: usize = 6;
/// What is kept of a 2xx answer for the trace record and the events, once
/// the URL's values are masked in it: what the record keeps of one.
const ANSWER_KEPT: usize = 16 * 1024;

/// What of `url` could carry a credential, and the values in `also`: the user
/// info, each value of the query, a segment of the path long enough to be a
/// token, each as it is and decoded. An echo in any other form reads as one
/// of them once its escapes are read (`record::Values::found_in`).
fn credentials(url: &str, also: &[&str]) -> crate::record::Values {
    // a URL a secret store handed out is a credential whole, each of its parts
    credentials_in(url, also, crate::secrets::is_stored_url(url))
}

fn credentials_in(url: &str, also: &[&str], stored: bool) -> crate::record::Values {
    let mut values: Vec<String> = also.iter().filter(|v| !v.is_empty()).map(|v| v.to_string()).collect();
    // and as `Authorization` carries the user and the password
    values.extend(url_authorization(url));
    if let Ok(parsed) = url::Url::parse(url) {
        let mut secret = |value: &str, shortest: usize| {
            if value.len() >= shortest {
                values.push(value.to_string());
            }
        };
        secret(parsed.username(), SHORTEST_SECRET);
        secret(parsed.password().unwrap_or_default(), SHORTEST_SECRET);
        if stored {
            // a capability host, `<id>.m.pipedream.net`
            secret(parsed.host_str().unwrap_or_default(), SHORTEST_SECRET);
        }
        for pair in parsed.query().unwrap_or_default().split('&') {
            // a pair with no `=` is a value alone, `?<token>`
            let value = pair.split_once('=').map_or(pair, |(_, value)| value);
            // a `+` of a query is a space to a form: `2024-02-01+10:00:00`
            let data = is_date_or_version(&percent_decoded(value))
                || is_date_or_version(&percent_decoded(&value.replace('+', " ")));
            if stored || !data {
                secret(value, SHORTEST_SECRET);
            }
        }
        for segment in parsed.path_segments().into_iter().flatten() {
            // a UUID is one too: a webhook's credential (`/webhook/6f7b288e-…`)
            // reads as a resource's name
            if stored {
                secret(segment, SHORTEST_SECRET);
            } else if (segment.bytes().any(|b| b.is_ascii_digit()) && !is_date_or_version(&percent_decoded(segment)))
                || reads_as_random(segment)
            {
                secret(segment, SHORTEST_TOKEN);
            }
        }
    }
    let mut readings = Vec::with_capacity(values.len() * 3);
    for value in values {
        // a `+` of a query is a space to a form, itself to RFC 3986
        readings.push(percent_decoded(&value.replace('+', " ")));
        readings.push(percent_decoded(&value));
        readings.push(value);
    }
    // a value that decodes to a few characters, `%3D%3D`, would mask them
    // everywhere in the answer
    readings.retain(|r| r.len() >= SHORTEST_READING);
    crate::record::Values::of(&readings)
}

/// The start of `text`, `most` bytes of it at most, with `values` masked
/// wherever they are found. The cut never splits a masked value: one that
/// starts before it is masked whole. True when the text was cut.
fn masked_start(text: &str, values: &crate::record::Values, most: usize) -> (String, bool) {
    let window = &text[..floor_char(text, most.saturating_add(values.longest().saturating_mul(ESCAPED_MOST)))];
    let cut = floor_char(window, most);
    let mut shown = String::with_capacity(cut + 16);
    let mut at = 0;
    for (start, end) in values.found_in(window) {
        if start >= cut {
            break;
        }
        if start < at {
            // overlaps the value masked before it
            at = at.max(end);
            continue;
        }
        shown.push_str(&window[at..start]);
        shown.push_str("<masked>");
        at = end;
    }
    if at < cut {
        shown.push_str(&window[at..cut]);
    }
    (shown, cut < text.len())
}

/// `at`, or the character boundary of `text` before it.
fn floor_char(text: &str, at: usize) -> usize {
    let mut at = at.min(text.len());
    while !text.is_char_boundary(at) {
        at -= 1;
    }
    at
}

/// The start of what a system answered, at most `most` bytes, for an error.
/// The record's mask first (ADR-0017): credential-named pairs and the values
/// the secret stores handed out. Then a system may echo the request in any
/// form, so what of the URL could carry a credential (see [`credentials`]) and
/// the values in `also` are masked wherever they appear, as they are or
/// through the escapes of JSON, a URL or HTML. The error reaches the log, the
/// unit's last error and the dead letter at rest.
pub(crate) fn excerpt(url: &str, body: &[u8], most: usize, also: &[&str]) -> String {
    let values = credentials(url, also);
    let window = most.saturating_add(values.longest().saturating_mul(ESCAPED_MOST));
    // the record's mask, without the cut of an error: a value of the URL that
    // ran past that cut would show its start
    let read = String::from_utf8_lossy(&body[..body.len().min(window)]);
    let text = crate::record::shown().text(&read, body.len() > window);
    let (start, cut) = masked_start(&text, &values, most);
    let mut excerpt = start.trim().to_string();
    // the cut says so: an error goes on after it, and the masks that read the
    // error again find the start of a value it stops in (record.rs, `CUT_MARK`)
    if (cut || body.len() > window) && !excerpt.is_empty() {
        excerpt.push('…');
    }
    excerpt
}

/// A date, a time or a version, which no credential is: `api-version=2024-02-01`
/// would mask each such date in the answer. Its suffix is a word, and a
/// number (`-preview`, `-rc.1`, `-beta2`), not a token (`1.0-AbCdEf0123…`). A
/// number may be a credential, a PIN or a key of digits.
fn is_date_or_version(value: &str) -> bool {
    static DATA: std::sync::OnceLock<regex::Regex> = std::sync::OnceLock::new();
    DATA.get_or_init(|| {
        regex::RegexBuilder::new(
            r"^(\d{4}-\d{2}-\d{2}([T ]\d{2}:\d{2}(:\d{2}(\.\d+)?)?(Z|[+-]\d{2}:?\d{2})?)?(-[a-z]{1,12})?|v?\d+(\.\d+)+(-[a-z]{1,12}(\.?\d{1,4})?)?)$",
        )
        .case_insensitive(true)
        .build()
        .expect("a valid pattern")
    })
    .is_match(value)
}

/// Letters that read as random, as a token without a digit does, base64url's
/// `-` and `_` among them: as many capitals as small letters, give or take,
/// and a change of case at least every fourth byte. A word in camel case has
/// few capitals (`CustomerOrderItems`), an acronym few changes
/// (`HTTPServerConfig`).
fn reads_as_random(segment: &str) -> bool {
    let bytes = segment.as_bytes();
    let letters = bytes.iter().filter(|b| b.is_ascii_alphabetic()).count();
    let capitals = bytes.iter().filter(|b| b.is_ascii_uppercase()).count();
    let changes = bytes.windows(2).filter(|w| w[0].is_ascii_uppercase() != w[1].is_ascii_uppercase()).count();
    bytes.iter().all(|b| b.is_ascii_alphabetic() || matches!(b, b'-' | b'_'))
        && (letters * 3..=letters * 7).contains(&(capitals * 10))
        && changes * 4 >= bytes.len()
}

/// What of a sink's URL could carry a credential, to mask in what its system
/// answers: an answer may echo the request, as a 2xx does as well as an error.
pub(crate) struct Echoes(crate::record::Values);

impl Echoes {
    pub(crate) fn of(url: &str) -> Echoes {
        Echoes(credentials(url, &[]))
    }

    /// A 2xx answer as the trace record and the events keep it: the record's
    /// mask, then the URL's values masked wherever they are found, and of an
    /// answer longer than the record keeps, only its start.
    pub(crate) fn masked(&self, text: String) -> String {
        if self.0.is_empty() {
            return text;
        }
        let read = &text[..floor_char(&text, ANSWER_KEPT.saturating_add(self.0.longest().saturating_mul(ESCAPED_MOST)))];
        let shown = crate::record::shown().text(read, read.len() < text.len());
        let (mut kept, cut) = masked_start(&shown, &self.0, ANSWER_KEPT);
        if cut || read.len() < text.len() {
            kept.push('…');
        }
        kept
    }
}

/// What `Authorization: Basic` carries for the user and the password of
/// `url`, each without its percent escapes; None when it has neither.
pub(crate) fn url_authorization(url: &str) -> Option<String> {
    let parsed = url::Url::parse(url).ok()?;
    if parsed.username().is_empty() && parsed.password().is_none() {
        return None;
    }
    let mut pair = percent_bytes(parsed.username());
    pair.push(b':');
    pair.extend(percent_bytes(parsed.password().unwrap_or_default()));
    Some(base64::Engine::encode(&base64::engine::general_purpose::STANDARD, pair))
}

/// `req` with the `Authorization` that the user and the password of `url`
/// make, unless `headers`, which are set after it, have one.
pub(crate) fn authorized(req: ureq::Request, url: &str, headers: &[(String, String)]) -> ureq::Request {
    let own = headers.iter().any(|(name, _)| name.eq_ignore_ascii_case("authorization"));
    match url_authorization(url).filter(|_| !own) {
        Some(basic) => req.set("Authorization", &format!("Basic {basic}")),
        None => req,
    }
}

fn percent_decoded(text: &str) -> String {
    String::from_utf8_lossy(&percent_bytes(text)).into_owned()
}

fn percent_bytes(text: &str) -> Vec<u8> {
    let bytes = text.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        let hex = |b: u8| (b as char).to_digit(16);
        match (bytes[i], bytes.get(i + 1).copied().and_then(hex), bytes.get(i + 2).copied().and_then(hex)) {
            (b'%', Some(high), Some(low)) => {
                out.push((high * 16 + low) as u8);
                i += 3;
            }
            (byte, _, _) => {
                out.push(byte);
                i += 1;
            }
        }
    }
    out
}

/// The statuses of a redirect, whose `Location` the answer points to.
fn redirects(code: u16) -> bool {
    matches!(code, 301 | 302 | 303 | 307 | 308)
}

/// The error of an answer outside 2xx: a redirect, which is not followed, or
/// the status and the start of the answer (see [`excerpt`]).
pub(super) fn refused(code: u16, url: &str, body: &[u8], most: usize, also: &[&str]) -> String {
    if redirects(code) {
        return format!(
            "HTTP {code} from {}: a redirect, not followed, since the request's headers would go along: set the URL to the address it points to",
            host_of(url)
        );
    }
    format!("HTTP {code}: {}", excerpt(url, body, most, also))
}

/// The agent of the calls a flow makes (ADR-0032). It follows no redirect: a
/// redirect would take the service's headers, its credentials among them, to
/// wherever the answer points. A service that takes a 3xx lists it in ANSWERS
/// and reads `location` itself.
static CALL_AGENT: std::sync::OnceLock<ureq::Agent> = std::sync::OnceLock::new();
pub(super) fn call_agent() -> &'static ureq::Agent {
    CALL_AGENT.get_or_init(|| Calls::Call.agent(trust::default_tls()))
}

/// The agent of a service's calls: the one of all calls, or one of its own.
pub(super) fn call_agent_of(config: &Config) -> Result<ureq::Agent, String> {
    trust::agent(config, Calls::Call, call_agent())
}

/// The agent of the call that acts, made once: of all those that approved
/// actions make, or of a service of its own (`Calls::Act`).
pub(super) fn act_agent_of(config: &Config) -> Result<ureq::Agent, String> {
    static ACT_AGENT: std::sync::OnceLock<ureq::Agent> = std::sync::OnceLock::new();
    trust::agent(config, Calls::Act, ACT_AGENT.get_or_init(|| Calls::Act.agent(trust::default_tls())))
}

/// What a request to `url` that did not get through says: the host it went
/// to, the kind of failure and its cause. Never the URL or a header: ureq's
/// own text starts with the whole URL, its query and user info included, and
/// a header it cannot send is quoted with its value. A secret in either would
/// reach the run's error, its span, the log and the dead letter. Nothing of a
/// URL a store handed out.
fn transport_error(t: &ureq::Transport, url: &str) -> String {
    trust::refused_one(t);
    let mut text = String::new();
    if crate::secrets::is_stored_url(url) {
        text.push_str(STORED_URL);
        text.push_str(": ");
    } else if let Some(host) = t.url().and_then(|url| Some((url.host_str()?, url.port_or_known_default()))) {
        text.push_str(host.0);
        if let Some(port) = host.1 {
            text.push_str(&format!(":{port}"));
        }
        text.push_str(": ");
    }
    if let Some(do_this) = trust::said(t) {
        text.push_str(do_this);
        return text;
    }
    text.push_str(&t.kind().to_string());
    if let Some(cause) = std::error::Error::source(t) {
        text.push_str(&format!(": {cause}"));
    }
    text
}

/// One HTTP request. Returns (status, body) — the caller decides what a given
/// status means (401 → token refresh, etc.), so 4xx/5xx are handed back, not
/// errored. A 2xx answer over [`ANSWER_MAX`] is a failure.
pub fn http_request(
    method: &str,
    url: &str,
    headers: &[(String, String)],
    body: Option<&[u8]>,
) -> Result<(u16, Vec<u8>), String> {
    http_request_within(http_agent(), method, url, headers, body, ANSWER_MAX)
}

/// [`http_request`], with a 2xx answer of `bound` bytes at most.
pub(super) fn http_request_within(
    agent: &ureq::Agent,
    method: &str,
    url: &str,
    headers: &[(String, String)],
    body: Option<&[u8]>,
    bound: u64,
) -> Result<(u16, Vec<u8>), String> {
    use std::io::Read as _;
    let mut req = authorized(agent.request(method, url), url, headers);
    for (k, v) in headers {
        req = req.set(k, v);
    }
    req = asking_gzip(req);
    let resp = match body {
        Some(b) => req.send_bytes(b),
        None => req.call(),
    };
    let response = match resp {
        Ok(r) => r,
        // A non-2xx status is not an error here — return it to the caller.
        Err(ureq::Error::Status(_code, r)) => r,
        Err(ureq::Error::Transport(t)) => return Err(format!("http: {}", transport_error(&t, url))),
    };
    let code = response.status();
    let mut buf = Vec::new();
    // of an answer outside 2xx, only its start is ever shown
    let ok = (200..300).contains(&code);
    let most = if ok { bound.saturating_add(1) } else { ERROR_BODY_MOST };
    let coding = response.all("content-encoding").join(", ");
    let read = decoded(response.into_reader(), &coding).and_then(|body| body.take(most).read_to_end(&mut buf));
    // outside 2xx the status says it all, whatever came of the body
    if ok {
        read.map_err(|e| e.to_string())?;
    }
    if ok && buf.len() as u64 > bound {
        return Err(over(bound));
    }
    Ok((code, buf))
}

/// What a request says of an answer past its bound.
pub(super) fn over(bound: u64) -> String {
    match bound >> 20 {
        0 => format!("its answer is over {} KiB", bound >> 10),
        mib => format!("its answer is over {mib} MiB"),
    }
}

pub(super) fn http_get(agent: &ureq::Agent, url: &str, headers: &[(String, String)], bound: u64) -> Result<Vec<u8>, String> {
    match http_request_within(agent, "GET", url, headers, None, bound)? {
        (code, body) if (200..300).contains(&code) => Ok(body),
        (code, body) => Err(refused(code, url, &body, 300, &[])),
    }
}

/// What a polled system answered as JSON, and the bytes that hold it, past a
/// byte order mark.
pub(super) fn answered_json<'a>(url: &str, body: &'a [u8]) -> Result<(&'a [u8], serde_json::Value), String> {
    let text = body.strip_prefix(b"\xef\xbb\xbf").unwrap_or(body);
    match serde_json::from_slice(text) {
        Ok(value) => Ok((text, value)),
        Err(_) if text.is_empty() => Err("not JSON: an empty answer".to_string()),
        Err(_) => Err(format!("not JSON: {}", excerpt(url, text, 160, &[]))),
    }
}

/// The message of a polled page, `{body, endpoint, fetched_at}`, `body` being
/// the JSON text as it is: a number keeps its digits.
pub(super) fn enveloped(endpoint: &str, body: &[u8]) -> Vec<u8> {
    #[derive(serde::Serialize)]
    struct Enveloped<'a> {
        body: &'a serde_json::value::RawValue,
        endpoint: &'a str,
        fetched_at: String,
    }
    serde_json::from_slice(body)
        .and_then(|body| {
            serde_json::to_vec(&Enveloped { body, endpoint, fetched_at: iso8601_utc(crate::now_secs()) })
        })
        .unwrap_or_default()
}

/// How much of an answer outside 2xx is read: its start is all an error shows.
const ERROR_BODY_MOST: u64 = 64 * 1024;

/// The headers a request sends: with a trace, it carries it as `traceparent`
/// (and `tracestate`), replacing any the manifest set (ADR-0034).
fn traced(headers: &[(String, String)], trace: Option<&trace::Context>) -> Vec<(String, String)> {
    let Some(trace) = trace else {
        return headers.to_vec();
    };
    let is_trace =
        |k: &str| k.eq_ignore_ascii_case(trace::TRACEPARENT) || k.eq_ignore_ascii_case(trace::TRACESTATE);
    let mut h: Vec<(String, String)> = headers.iter().filter(|(k, _)| !is_trace(k)).cloned().collect();
    h.push((trace::TRACEPARENT.into(), trace.traceparent()));
    if let Some(state) = &trace.state {
        h.push((trace::TRACESTATE.into(), state.clone()));
    }
    h
}

/// What a system answered a call (ADR-0032): its status, its headers (names in
/// lower case, a repeated one's values joined) and its body.
pub(crate) struct Answer {
    pub status: u16,
    pub headers: serde_json::Map<String, serde_json::Value>,
    pub body: Vec<u8>,
}

/// Why a call got no answer.
pub(crate) enum NoAnswer {
    /// None came within the call's timeout.
    TimedOut,
    /// The request did not get through, or its answer did not come back
    /// whole: a later try may get one.
    Network(String),
    /// The request cannot be made, or its answer cannot be taken, however
    /// often it is tried: a URL that does not parse, an answer over the cap.
    Broken(String),
}

/// A request without an answer: whether a connection was made for it, so that
/// it may have reached its system, and why none came.
pub(crate) struct Unanswered {
    pub connected: bool,
    pub why: NoAnswer,
}

/// The most of an answer a call reads.
pub(super) const ANSWER_MAX: u64 = 8 << 20;

/// Send `req`, a request to `url`, the trace carried on: what was answered,
/// whatever its status, with as much of its body as came; and why the rest of
/// it did not come. `reads`: for a status, whether the headers are wanted, and
/// the most bytes of the body.
fn ask(
    mut req: ureq::Request,
    url: &str,
    headers: &[(String, String)],
    body: Option<&[u8]>,
    trace: Option<&trace::Context>,
    reads: fn(u16) -> (bool, u64),
) -> Result<(Answer, Option<NoAnswer>), Unanswered> {
    use std::io::Read as _;
    let timed_out = |e: &std::io::Error| e.kind() == std::io::ErrorKind::TimedOut;
    req = authorized(req, url, headers);
    for (k, v) in traced(headers, trace) {
        req = req.set(&k, &v);
    }
    req = asking_gzip(req);
    let sent = match body {
        Some(b) => req.send_bytes(b),
        None => req.call(),
    };
    let response = match sent {
        Ok(r) | Err(ureq::Error::Status(_, r)) => r,
        Err(ureq::Error::Transport(t)) => {
            use ureq::ErrorKind::{BadHeader, BadStatus, ConnectionFailed, Dns, Io, ProxyConnect, ProxyUnauthorized};
            use ureq::ErrorKind::{InsecureRequestHttpsOnly, InvalidProxyUrl, InvalidUrl, UnknownScheme};
            let cause = std::error::Error::source(&t).and_then(|s| s.downcast_ref::<std::io::Error>());
            // `ConnectionFailed` is the TLS handshake's too
            let refused = matches!(t.kind(), Dns | ConnectionFailed | ProxyConnect | ProxyUnauthorized);
            // no connection is made for a request that cannot be sent
            let unsendable = match t.kind() {
                InvalidUrl | UnknownScheme | InvalidProxyUrl | InsecureRequestHttpsOnly => true,
                // one of its own, or of the answer's
                BadHeader => !traced(headers, trace).iter().all(|(name, value)| carried(name, value)),
                _ => false,
            };
            let why = match t.kind() {
                _ if cause.is_some_and(timed_out) => NoAnswer::TimedOut,
                Io | BadStatus => NoAnswer::Network(transport_error(&t, url)),
                _ if refused => NoAnswer::Network(transport_error(&t, url)),
                _ => NoAnswer::Broken(transport_error(&t, url)),
            };
            return Err(Unanswered { connected: !refused && !unsendable, why });
        }
    };
    let mut status = response.status();
    let mut names = Map::new();
    if reads(status).0 {
        for name in response.headers_names() {
            let values = response.all(&name).join(", ");
            names.insert(name.to_ascii_lowercase(), values.into());
        }
    }
    let unread = |e: std::io::Error| if timed_out(&e) { NoAnswer::TimedOut } else { NoAnswer::Network(e.to_string()) };
    let mut coding = response.all("content-encoding").join(", ");
    let mut stream = response.into_reader();
    // An interim answer may come before the one that counts (RFC 9110, 15.2):
    // ureq takes the first for the answer, and what follows for its body.
    while matches!(status, 100 | 102..=199) {
        (status, names, stream) = next_answer(stream).map_err(|e| Unanswered { connected: true, why: unread(e) })?;
        coding = names.get("content-encoding").and_then(Value::as_str).unwrap_or_default().to_string();
    }
    // they are of the body as it came, not as it is given
    if gzipped(&coding) {
        names.remove("content-encoding");
        names.remove("content-length");
    }
    // the credential may have been changed where it is kept
    if matches!(status, 401 | 403 | 407) {
        crate::secrets::soon();
    }
    let mut body = Vec::new();
    let read = decoded(stream, &coding).and_then(|stream| stream.take(reads(status).1).read_to_end(&mut body));
    let cut = read.err().map(unread);
    Ok((Answer { status, headers: names, body }, cut))
}

type Stream = Box<dyn std::io::Read + Send + Sync>;

/// `req` saying that an answer may come in gzip, unless its headers say what
/// it takes, or ask for a range of the bytes.
pub(crate) fn asking_gzip(req: ureq::Request) -> ureq::Request {
    match req.header("accept-encoding").or(req.header("range")) {
        Some(_) => req,
        None => req.set("Accept-Encoding", "gzip"),
    }
}

/// Whether a `Content-Encoding` says that the body is in gzip.
fn gzipped(coding: &str) -> bool {
    coding.eq_ignore_ascii_case("gzip") || coding.eq_ignore_ascii_case("x-gzip")
}

/// The body of an answer as it is read, by its `Content-Encoding`: in gzip it
/// is decompressed, all its members; any other coding stays as it is. A body
/// with no byte is empty, whatever its coding says.
pub(crate) fn decoded(stream: Stream, coding: &str) -> std::io::Result<Box<dyn std::io::Read>> {
    use std::io::BufRead as _;
    if !gzipped(coding) {
        return Ok(Box::new(stream));
    }
    let mut stream = std::io::BufReader::new(stream);
    if stream.fill_buf()?.is_empty() {
        return Ok(Box::new(stream));
    }
    Ok(Box::new(flate2::bufread::MultiGzDecoder::new(stream)))
}

/// The most of an answer's head that is read, as ureq has it.
const HEAD_MOST: u64 = 100 * 1024;

/// The answer that follows an interim one on `stream`: its status, its headers
/// as [`Answer`] has them, and its body.
fn next_answer(stream: Stream) -> std::io::Result<(u16, Map<String, Value>, Stream)> {
    use std::io::{BufRead as _, ErrorKind, Read as _};
    let mut stream = std::io::BufReader::new(stream);
    let mut head = Vec::new();
    loop {
        let line = head.len();
        if stream.by_ref().take(HEAD_MOST.saturating_sub(line as u64)).read_until(b'\n', &mut head)? == 0 {
            return Err(ErrorKind::UnexpectedEof.into());
        }
        if matches!(&head[line..], b"\r\n" | b"\n") {
            break;
        }
    }
    let head = String::from_utf8_lossy(&head);
    let mut lines = head.lines();
    let status: u16 = lines.next().and_then(|line| line.split(' ').nth(1)?.parse().ok()).ok_or(ErrorKind::InvalidData)?;
    let mut headers = Map::new();
    for (name, value) in lines.filter_map(|line| line.split_once(':')) {
        let (name, value) = (name.trim().to_ascii_lowercase(), value.trim());
        let value = match headers.get(&name).and_then(Value::as_str) {
            Some(before) => format!("{before}, {value}"),
            None => value.to_string(),
        };
        headers.insert(name, value.into());
    }
    let length = headers.get("content-length").and_then(|n| n.as_str()?.parse().ok());
    let body: Stream = if headers.contains_key("transfer-encoding") {
        Box::new(Body { stream, left: 0, chunked: true })
    } else {
        match length {
            _ if matches!(status, 204 | 304) => Box::new(std::io::empty()),
            Some(left) => Box::new(Body { stream, left, chunked: false }),
            // up to the connection's end; or the next answer, after another interim one
            None => Box::new(stream),
        }
    };
    Ok((status, headers, body))
}

/// The body of an answer: `left` bytes, or chunks (RFC 9112, 7.1), of which
/// `left` are to come from the one under way. Cut before its end, it is an
/// error.
struct Body<R> {
    stream: R,
    left: u64,
    chunked: bool,
}

impl<R: std::io::BufRead> std::io::Read for Body<R> {
    fn read(&mut self, out: &mut [u8]) -> std::io::Result<usize> {
        use std::io::{BufRead as _, ErrorKind};
        while self.left == 0 {
            if !self.chunked || out.is_empty() {
                return Ok(0);
            }
            // the next chunk's size, past the end of the line of the last one
            let mut line = String::new();
            if self.stream.by_ref().take(1024).read_line(&mut line)? == 0 {
                return Err(ErrorKind::UnexpectedEof.into());
            }
            let size = line.split(';').next().unwrap_or_default().trim();
            if !size.is_empty() {
                self.left = u64::from_str_radix(size, 16).map_err(|_| ErrorKind::InvalidData)?;
                self.chunked = self.left > 0;
            }
        }
        let most = usize::try_from(self.left).unwrap_or(usize::MAX).min(out.len());
        let n = self.stream.read(&mut out[..most])?;
        if n == 0 && most > 0 {
            return Err(ErrorKind::UnexpectedEof.into());
        }
        self.left -= n as u64;
        Ok(n)
    }
}

/// One call of a service that answers: any method, a timeout of its own, the
/// run's trace carried on. Every status is an answer here; the service decides
/// which ones it takes (`takes`). Of another, the answer stands with as much of
/// its body as came, cut short or over its bound.
pub(crate) fn http_call(
    agent: &ureq::Agent,
    method: &str,
    url: &str,
    headers: &[(String, String)],
    body: Option<&[u8]>,
    timeout: Duration,
    trace: Option<&trace::Context>,
    takes: &dyn Fn(u16) -> bool,
) -> Result<Answer, Unanswered> {
    let req = agent.request(method, url).timeout(timeout);
    let (answer, cut) = ask(req, url, headers, body, trace, |_| (true, ANSWER_MAX + 1))?;
    let too_long = (answer.body.len() as u64 > ANSWER_MAX).then(|| NoAnswer::Broken(over(ANSWER_MAX)));
    match cut.or(too_long).filter(|_| takes(answer.status)) {
        Some(why) => Err(Unanswered { connected: true, why }),
        None => Ok(answer),
    }
}

/// How long a sink waits for an answer when its manifest has no `TIMEOUT_MS`.
pub const SINK_TIMEOUT_MS: u64 = 30_000;

/// What a sink that speaks another protocol reads for its `HEALTH_URL` alone.
pub(super) const PROBE: &[Setting] = &[
    setting("HEADERS", Kind::Fields, "the headers of the request to HEALTH_URL"),
    setting(
        "TIMEOUT_MS",
        Kind::Whole { least: 1, most: DAY_MS, default: None },
        "how long the request to HEALTH_URL waits (30000 when unset)",
    ),
];

/// What a sink that POSTs to a URL reads of each request.
pub(super) const OUTLET: &[Setting] = &[
    whole("TIMEOUT_MS", 1, DAY_MS, SINK_TIMEOUT_MS, "how long a request waits for its answer"),
    setting("RETRY_ON", Kind::Statuses, "statuses that say the system is down, beside 408, 425, 429 and 503"),
];

/// Whether a request can be made to `url`: an http or https one, with a host.
/// Else what is wrong with it.
pub(super) fn requestable(url: &str) -> Result<(), String> {
    match url::Url::parse(url) {
        Ok(parsed) if matches!(parsed.scheme(), "http" | "https") && parsed.host_str().is_some() => Ok(()),
        Ok(_) => Err("is not an http or https one".into()),
        Err(e) => Err(format!("does not parse: {e}")),
    }
}

/// Where a sink that speaks HTTP sends its messages, and what an answer says
/// of the message it sent (ADR-0040): http-out, slack-out.
pub(super) struct Outlet {
    /// The agent of a sink that gives no certificate of its own.
    plain: ureq::Agent,
    url: String,
    timeout: Duration,
    /// Its manifest's `RETRY_ON`: statuses that say the system is down, beside
    /// those that always do.
    config: Config,
}

impl Outlet {
    /// An error when no request can be made to `url` or with `headers`, the
    /// manifest's: said as the sink starts, not of every message it takes.
    pub(super) fn of(url: &str, headers: &[(String, String)], config: &Config) -> Result<Outlet, String> {
        requestable(url).map_err(|wrong| format!("its URL {wrong}"))?;
        if let Some((name, _)) = headers.iter().find(|(name, value)| !carried(name, value)) {
            return Err(format!("its HEADERS set {name:?} to what an HTTP header cannot carry (a line's end, say)"));
        }
        let timeout = Duration::from_millis(config.whole("TIMEOUT_MS").unwrap_or(SINK_TIMEOUT_MS));
        trust::refused_of(config, &[url])?;
        // a request's own timeout bounds all but its connection
        let plain = Calls::Sink(timeout).agent(trust::default_tls());
        // files that cannot be read stop the sink as it starts
        trust::agent_at_start(config, Calls::Sink(timeout), &plain)?;
        Ok(Outlet { plain, url: url.to_string(), timeout, config: config.clone() })
    }

    /// POST one message: what the system answered, as much of it as came, or
    /// why it did not take the message.
    ///
    /// - 2xx: it took it, whatever could be read of the answer after that;
    /// - no connection, 408, 425, 429, 503 or a status of `RETRY_ON`: the
    ///   system is down, for as long as its `Retry-After` says;
    /// - 401, 407: it refuses the sink's credential, so no message can pass:
    ///   as a system that is down. With `FORWARD_HEADERS` a message may bring
    ///   its own credential: then as a 403;
    /// - 403, another 5xx, a connection it broke once it was made, no answer
    ///   within `TIMEOUT_MS`: an error that does not say whose fault it is.
    ///   The system was there: the sink's credential may be what it refuses,
    ///   or this one message;
    /// - anything else, a redirect among them, or a request that cannot be
    ///   made: the message can never pass.
    pub(super) fn post(&self, headers: &[(String, String)], body: &[u8], trace: &trace::Context) -> Result<Vec<u8>, Failed> {
        // of an answer that took the message, only the body is of use
        let reads = |status: u16| if (200..300).contains(&status) { (false, ANSWER_MAX) } else { (true, ERROR_BODY_MOST) };
        // the files of its certificates, read again within the hour
        let agent = trust::agent(&self.config, Calls::Sink(self.timeout), &self.plain).map_err(Failed::down)?;
        let req = agent.post(&self.url).timeout(self.timeout);
        let answer = match ask(req, &self.url, headers, Some(body), Some(trace), reads) {
            Ok((answer, _)) => answer,
            Err(Unanswered { connected, why }) => {
                let within = self.timeout.as_secs_f64();
                return Err(match why {
                    NoAnswer::TimedOut if connected => Failed::answered(format!("no answer within {within} s")),
                    NoAnswer::TimedOut => Failed::down(format!("no connection within {within} s")),
                    NoAnswer::Network(e) if connected => Failed::answered(format!("it closed the connection before it took the message: {e}")),
                    NoAnswer::Network(e) => Failed::down(format!("no connection: {e}")),
                    NoAnswer::Broken(e) => Failed::Lasting(e),
                });
            }
        };
        let status = answer.status;
        if (200..300).contains(&status) {
            return Ok(answer.body);
        }
        let why = refused(status, &self.url, &answer.body, 300, &[]);
        let own_credential = !self.config.str("FORWARD_HEADERS").is_some_and(|names| !names.trim().is_empty());
        let down = matches!(status, 408 | 425 | 429 | 503)
            || (matches!(status, 401 | 407) && own_credential)
            || self.config.lists("RETRY_ON", status) == Some(true);
        Err(match status {
            _ if down => {
                let after = answer.headers.get("retry-after").and_then(Value::as_str);
                Failed::Down { why, status: Some(status), after: after.and_then(|after| retry_after(after, vejas_connector::clock::epoch_secs())) }
            }
            401 | 403 | 407 | 500.. => Failed::Answered { why, status: Some(status) },
            _ => Failed::Lasting(why),
        })
    }
}

/// Whether HTTP can carry a header of this name and value (RFC 9110, 5.1 and
/// 5.5), as ureq checks it: a value of visible ASCII, spaces and tabs.
fn carried(name: &str, value: &str) -> bool {
    let token = |b: u8| b.is_ascii_alphanumeric() || b"!#$%&'*+-.^_`|~".contains(&b);
    !name.is_empty() && name.bytes().all(token) && value.bytes().all(|b| matches!(b, b' ' | b'\t' | 0x21..=0x7e))
}

/// How long a `Retry-After` asks to wait, at `now`: a number of seconds, or
/// until the date HTTP writes (RFC 9110, 10.2.3).
fn retry_after(value: &str, now: u64) -> Option<Duration> {
    let value = value.trim();
    if let Ok(secs) = value.parse() {
        return Some(Duration::from_secs(secs));
    }
    // Wed, 21 Oct 2015 07:28:00 GMT
    let [_, day, month, year, time, "GMT"] = value.split(' ').collect::<Vec<_>>()[..] else { return None };
    let months = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"];
    let month = months.iter().position(|m| *m == month)? + 1;
    let at = vejas_connector::envelope::rfc3339_millis(&format!("{year}-{month:02}-{day}T{time}Z"))? / 1000;
    Some(Duration::from_secs(u64::try_from(at).unwrap_or(0).saturating_sub(now)))
}

/// Percent-encoding for form values (RFC 3986 unreserved set passes).
pub(super) fn urlencode(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for b in s.bytes() {
        match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                out.push(b as char)
            }
            _ => out.push_str(&format!("%{b:02X}")),
        }
    }
    out
}

/// Join a base URL and an endpoint path; absolute endpoints pass through.
pub(super) fn join_url(base: &str, endpoint: &str) -> String {
    if endpoint.starts_with("http://") || endpoint.starts_with("https://") {
        endpoint.to_string()
    } else {
        format!("{}/{}", base.trim_end_matches('/'), endpoint.trim_start_matches('/'))
    }
}

/// The URL a link in the answer of the page at `page` points to: absolute;
/// a query alone or a link without its scheme, read against the page; else
/// relative to `base`, or to the page's origin when the page is elsewhere (an
/// absolute endpoint). One elsewhere than `page`, another scheme, host or
/// port, is an error that calls the link `what`: the request's token would go
/// along, as it would with a redirect.
pub(super) fn link_url(base: &str, page: &str, link: &str, what: &str) -> Result<String, String> {
    let origin = |url: &str| url::Url::parse(url).map(|url| url.origin());
    let shown = |url: &str| match url::Url::parse(url) {
        _ if crate::secrets::is_stored_url(url) => STORED_URL.to_string(),
        Ok(parsed) => format!("{}://{}", parsed.scheme(), host_of(url)),
        Err(_) => "a URL that does not parse".into(),
    };
    let next = if link.starts_with("http://") || link.starts_with("https://") {
        link.to_string()
    } else if link.starts_with("//") || link.starts_with('?') {
        url::Url::parse(page).and_then(|page| page.join(link)).map_or_else(|_| link.to_string(), String::from)
    } else {
        match (origin(base), origin(page)) {
            (Ok(base_origin), Ok(page_origin)) if base_origin != page_origin => {
                join_url(&page_origin.ascii_serialization(), link)
            }
            _ => join_url(base, link),
        }
    };
    match (origin(&next), origin(page)) {
        (Ok(there), Ok(here)) if there == here => Ok(next),
        _ => Err(format!(
            "{what} is at {}, not {}: not followed, since the token would go along",
            shown(&next),
            shown(page)
        )),
    }
}

/// The next page URL out of the body of the page at `page`, if any (see
/// [`link_url`]). `field` is the name of a field of the body or, where the
/// body has none of that very name, the way to one, its names joined by dots.
/// Absent, `null`, `false` and an empty text are the last page.
pub(super) fn next_url(base: &str, page: &str, body: &serde_json::Value, field: &str) -> Result<Option<String>, String> {
    use serde_json::Value;
    let found = body.get(field).or_else(|| field.split('.').try_fold(body, |at, name| at.get(name)));
    let other = match found {
        None | Some(Value::Null | Value::Bool(false)) => return Ok(None),
        Some(Value::String(next)) if next.is_empty() => return Ok(None),
        Some(Value::String(next)) => return link_url(base, page, next, "the next page").map(Some),
        Some(other) => other,
    };
    // the text a person would name: `href` if it is there
    let text = |name: &str| other.get(name).is_some_and(Value::is_string);
    let inside = text("href")
        .then_some("href")
        .or_else(|| other.as_object()?.keys().map(String::as_str).find(|name| text(name)))
        .map(|name| format!(": name the field inside it, as in {field}.{name}"))
        .unwrap_or_default();
    let shown = excerpt(page, other.to_string().as_bytes(), 80, &[]);
    Err(format!("the next page is {shown} in \"{field}\", and a link is a text{inside}"))
}

/// An id as one segment of a path, percent-encoded, so that a `/` or a `?` of
/// its own does not move the call (`../y?z`). None for an id that is no
/// segment, empty, `.` or `..`, which a URL reads as a move.
pub(super) fn path_segment(id: &str) -> Option<String> {
    (!matches!(id, "" | "." | "..")).then(|| urlencode(id))
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn a_next_page_is_named_by_a_field_or_by_the_way_to_it() {
        let page = "https://api.x/v1/users";
        let next = |body: serde_json::Value, field: &str| next_url("https://api.x/v1", page, &body, field);
        let p2 = Ok(Some("https://api.x/v1/p2".to_string()));
        assert_eq!(next(json!({"paging": {"next": "/p2"}}), "paging.next"), p2);
        assert_eq!(next(json!({"_links": {"next": {"href": "/p2"}}}), "_links.next.href"), p2);
        // a field of that very name goes before the way to one
        assert_eq!(next(json!({"a.b": "/p2", "a": {"b": "/other"}}), "a.b"), p2);
        assert_eq!(next(json!({"a.b": null, "a": {"b": "/other"}}), "a.b"), Ok(None));
        for none in [json!({}), json!({"paging": null}), json!({"paging": {}}), json!({"paging": 7})] {
            assert_eq!(next(none.clone(), "paging.next"), Ok(None), "{none}");
        }
        for none in [json!(null), json!(false), json!("")] {
            assert_eq!(next(json!({"next": none}), "next"), Ok(None), "{none}");
        }
        assert_eq!(
            next(json!({"next": {"rel": "next", "href": "/p2"}}), "next").unwrap_err(),
            r#"the next page is {"href":"/p2","rel":"next"} in "next", and a link is a text: name the field inside it, as in next.href"#
        );
        assert_eq!(
            next(json!({"next": {"url": "/p2"}}), "next").unwrap_err(),
            r#"the next page is {"url":"/p2"} in "next", and a link is a text: name the field inside it, as in next.url"#
        );
        for other in [json!(2), json!(true), json!(["/p2"]), json!({"page": 2})] {
            assert_eq!(
                next(json!({"next": other}), "next").unwrap_err(),
                format!(r#"the next page is {other} in "next", and a link is a text"#)
            );
        }
        let long = next(json!({"next": {"href": "/p".repeat(100)}}), "next").unwrap_err();
        assert!(long.len() < 220 && long.contains("/p/p") && long.contains('…'), "{long}");
    }

    #[test]
    fn url_join_and_next_link() {
        assert_eq!(join_url("https://api.x/v1/", "/users?a=1"), "https://api.x/v1/users?a=1");
        assert_eq!(join_url("https://api.x/v1", "users"), "https://api.x/v1/users");
        assert_eq!(join_url("https://api.x/v1", "https://other/abs"), "https://other/abs");
        let body = json!({"value": [], "@odata.nextLink": "https://api.x/v1/users?$skip=2"});
        let page = "https://api.x/v1/users";
        assert_eq!(
            next_url("https://api.x/v1", page, &body, "@odata.nextLink").unwrap().as_deref(),
            Some("https://api.x/v1/users?$skip=2")
        );
        let rel = json!({"next": "/users?page=2"});
        assert_eq!(
            next_url("https://api.x/v1", page, &rel, "next").unwrap().as_deref(),
            Some("https://api.x/v1/users?page=2")
        );
        // the page of an absolute endpoint elsewhere than the base: its links
        // read against its own origin
        let pages = json!({"next": "/pages?p=2"});
        assert_eq!(
            next_url("https://api.x/v1", "http://localhost:4494/pages", &pages, "next").unwrap().as_deref(),
            Some("http://localhost:4494/pages?p=2")
        );
        // a query alone reads against the page, a link without its scheme too
        let query = json!({"next": "?p=2"});
        assert_eq!(
            next_url("https://api.x/v1", "https://api.x/v1/users?p=1", &query, "next").unwrap().as_deref(),
            Some("https://api.x/v1/users?p=2")
        );
        let far = json!({"next": "//evil.x/steal"});
        assert!(next_url("https://api.x/v1", page, &far, "next").unwrap_err().starts_with("the next page is at https://evil.x"));
        // a detail that is an item's link, elsewhere: not followed
        let e = link_url("https://api.x/v1", "https://api.x/v1/items", "http://127.0.0.1:4492/steal", "its detail").unwrap_err();
        assert!(e.starts_with("its detail is at http://127.0.0.1:4492, not https://api.x"), "{e}");
        // an id is one segment of a path
        assert_eq!(path_segment("../y?z").as_deref(), Some("..%2Fy%3Fz"));
        assert_eq!(path_segment("u-42").as_deref(), Some("u-42"));
        assert_eq!(path_segment(".."), None);
        assert_eq!(path_segment(""), None);
        assert_eq!(next_url("https://api.x/v1", page, &json!({"value": []}), "next"), Ok(None));
        // elsewhere, the token would go along: another host, the same in clear, another port
        for elsewhere in ["https://evil.example/steal?$skip=2", "http://api.x/v1/users?$skip=2", "https://api.x:8443/v1"] {
            let e = next_url("https://api.x/v1", page, &json!({"next": elsewhere}), "next").unwrap_err();
            assert!(e.starts_with("the next page is at ") && e.ends_with("not https://api.x: not followed, since the token would go along"), "{e}");
        }
        // an endpoint the configuration puts on another host pages there
        let other = "https://other.example/items";
        let next = json!({"next": "https://other.example/items?page=2"});
        assert_eq!(next_url("https://api.x/v1", other, &next, "next").unwrap().as_deref(), Some("https://other.example/items?page=2"));
    }

    #[test]
    fn urlencode_encodes_reserved() {
        assert_eq!(urlencode("a-b_c.d~e"), "a-b_c.d~e");
        assert_eq!(urlencode("p@ss wörd+/="), "p%40ss%20w%C3%B6rd%2B%2F%3D");
    }

    #[test]
    fn a_request_that_does_not_get_through_names_no_url_and_no_header() {
        // nobody listens there: the connection is refused
        let port = 1;
        let url = format!("http://svc:pw-SECRET-1@127.0.0.1:{port}/orders/1?api_key=SECRET-2");
        let Err(Unanswered { connected: false, why: NoAnswer::Network(e) }) = http_call(call_agent(), "GET", &url, &[], None, Duration::from_secs(2), None, &|_| true) else {
            panic!("the connection was not refused")
        };
        assert!(e.starts_with(&format!("127.0.0.1:{port}: Connection Failed: ")), "{e}");
        assert!(!e.contains("SECRET") && !e.contains("api_key"), "{e}");
        let e = http_request("GET", &url, &[], None).unwrap_err();
        assert!(e.starts_with("http: 127.0.0.1:") && !e.contains("SECRET"), "{e}");
        // a header that cannot be sent is not quoted, value included
        let headers = [("Authorization".to_string(), "Bearer SECRET-3\n".to_string())];
        let Err(Unanswered { connected: false, why: NoAnswer::Broken(e) }) = http_call(call_agent(), "GET", &url, &headers, None, Duration::from_secs(2), None, &|_| true) else {
            panic!("the header was sent")
        };
        assert!(e.contains("Bad Header") && !e.contains("SECRET"), "{e}");
    }

    #[test]
    fn a_url_is_named_without_its_user_info_and_its_query() {
        let url = "https://svc:pw-SECRET-1@api.x:8443/v1/orders?api_key=SECRET-2#top";
        assert_eq!(host_of(url), "api.x:8443");
        assert_eq!(url_shown(url), "https://api.x:8443/v1/orders");
        assert_eq!((host_of("http://h"), url_shown("http://h").as_str()), ("h".into(), "http://h/"));
        assert_eq!((host_of("https://h?x=1"), url_shown("https://h?x=1").as_str()), ("h".into(), "https://h/"));
        assert_eq!(host_of("http://[::1]:8080/x"), "[::1]:8080");
        // a password with a raw `/` is not taken for the host
        assert_eq!(host_of("http://u:pa/ss@h/"), "a URL that does not parse");
        assert_eq!((host_of("h/p?q=1"), url_shown("h/p?q=1")), ("a URL that does not parse".into(), "a URL that does not parse".into()));
        assert_eq!(path_shown("/data?code=K3Y#x"), "/data");
    }

    #[test]
    fn an_answer_that_echoes_the_request_keeps_its_credentials_out() {
        let url = "http://svc:pw-SECRET-1@h:1/orders?api_key=SECRET-2&page=1";
        let e = refused(400, url, b"no route for GET /orders?api_key=SECRET-2&page=1 (svc:pw-SECRET-1)", 300, &[]);
        assert_eq!(e, "HTTP 400: no route for GET /orders?api_key=<masked>&page=1 (svc:<masked>)");
        // a credential-named pair, under the record's mask (ADR-0017)
        let e = refused(401, "http://h/x", br#"{"error":"bad","client_secret":"K3Y"}"#, 300, &[]);
        assert!(!e.contains("K3Y"), "{e}");
        // a redirect is not followed, and says where to look
        let e = refused(302, url, b"<a href=/elsewhere?api_key=SECRET-2>", 300, &[]);
        assert!(e.starts_with("HTTP 302 from h:1: a redirect, not followed") && !e.contains("SECRET"), "{e}");
        // 304 is no redirect
        assert!(refused(304, url, b"", 300, &[]).starts_with("HTTP 304: "));
    }

    #[test]
    fn an_echo_is_masked_in_every_form_it_takes() {
        // names the pair mask does not know, a value with characters to escape
        let url = "https://alice@h/hook/T0001/B0001/SECRETPATHTOKEN99?key=LIT-K3Y-0001&sig=ab/cd+ef&owner=alice&page=1";
        for body in [
            // HTML, Go's JSON, decoded, the value alone, the path
            "<p>bad request: /hook?key=LIT-K3Y-0001&amp;sig=ab%2Fcd%2Bef&amp;page=1</p>",
            r#"{"url":"/x?key=LIT-K3Y-0001\u0026sig=ab/cd ef"}"#,
            "the signature ab/cd ef is not valid for LIT-K3Y-0001",
            "sig=ab%2fcd%20ef",
            "\"LIT-K3Y-0001\" is not a valid key",
            "no webhook /hook/T0001/B0001/SECRETPATHTOKEN99",
        ] {
            let e = excerpt(url, body.as_bytes(), 300, &[]);
            let shown = e.to_ascii_lowercase();
            assert!(!e.contains("LIT-K3Y") && !e.contains("SECRETPATH") && !shown.contains("ab/cd") && !shown.contains("ab%2fcd"), "{body} → {e}");
        }
        // a user name that is also a query value does not stop the query's mask
        let e = excerpt(url, b"owner alice, key LIT-K3Y-0001", 300, &[]);
        assert!(!e.contains("LIT-K3Y"), "{e}");
        // what the caller names, as a client secret, is masked the same way,
        // in a text that names it as nothing the record's mask reads
        let e = excerpt("http://h/token", b"no client holds s3cr%2Ft-value", 300, &["s3cr/t-value"]);
        assert_eq!(e, "no client holds <masked>");
    }

    #[test]
    fn an_echo_is_found_through_any_escape() {
        let url = "http://h/x?php=AB%2FCD%2BEF-PHP01&net=AB%2BCD-NET01&pyq=AB%2FCD%2BEF-PYQ01&htm=AB%2FCD%2BEF-HTM01&til=AB~CD-TIL01";
        for body in [
            // PHP's json_encode, .NET's System.Text.Json, Python's quote(),
            // HTML's numeric entities, a `~` percent-encoded
            r#"{"message":"Invalid signature: AB\/CD+EF-PHP01"}"#,
            r#"{"message":"AB\u002BCD-NET01 is not valid"}"#,
            "bad pyq=AB/CD%2BEF-PYQ01",
            "<p>AB&#x2F;CD&#43;EF-HTM01</p>",
            "til=AB%7ECD-TIL01",
            // PHP's htmlentities(…, ENT_HTML5)
            "<p>AB&sol;CD&plus;EF-HTM01</p>",
        ] {
            let e = excerpt(url, body.as_bytes(), 300, &[]);
            assert!(!["PHP01", "NET01", "PYQ01", "HTM01", "TIL01"].iter().any(|tail| e.contains(tail)), "{body} → {e}");
            assert!(e.contains("<masked>"), "{body} → {e}");
        }
    }

    #[test]
    fn a_value_that_names_a_credential_leaves_the_record_its_pair() {
        // the record's mask goes first: the pair's value is masked by its name
        let e = excerpt("http://h/x?include=password", br#"{"password":"hunter2-PAIR01"}"#, 300, &[]);
        assert!(!e.contains("hunter2"), "{e}");
    }

    #[test]
    fn a_date_or_a_version_in_the_url_is_no_credential() {
        let url = "http://h/v1/reports/2024-02-01T00:00:00?api-version=2024-02-01-preview&v=1.2.3&key=K3Y-DATE-01";
        let e = excerpt(url, b"created 2024-02-01-preview for 2024-02-01T00:00:00 in 1.2.3 with K3Y-DATE-01", 300, &[]);
        assert_eq!(e, "created 2024-02-01-preview for 2024-02-01T00:00:00 in 1.2.3 with <masked>");
        // a number may be a key, a PIN
        let e = excerpt("http://h/x?key=73950264817", b"key 73950264817 is unknown", 300, &[]);
        assert_eq!(e, "key <masked> is unknown");
        // a version's suffix is a word and a number, not a token
        let url = "http://h/x?a=2.0.0-rc.1&b=1.4.2-beta2&c=1.0-SNAPSHOT&key=1.0-AbCdEf0123456789XyZ";
        let e = excerpt(url, b"2.0.0-rc.1 1.4.2-beta2 1.0-SNAPSHOT 1.0-AbCdEf0123456789XyZ", 300, &[]);
        assert_eq!(e, "2.0.0-rc.1 1.4.2-beta2 1.0-SNAPSHOT <masked>");
        // a UUID may be a webhook's credential, whatever else the URL holds
        let url = "http://h/webhook/6f7b288e-1efe-4504-a6fd-660931327269?source=vejas-prod";
        let e = excerpt(url, br#"The requested webhook "POST 6f7b288e-1efe-4504-a6fd-660931327269" is not registered."#, 300, &[]);
        assert_eq!(e, r#"The requested webhook "POST <masked>" is not registered."#);
    }

    #[test]
    fn a_token_of_letters_alone_reads_as_random() {
        assert!(reads_as_random("hTqWzKeLmPbXcVnRaYsDfGuJ"));
        // base64url's signs among them
        assert!(reads_as_random("aBcD-eFgH_iJkLmNoPqRsTuV"));
        for words in [
            "deviceManagement", "CustomerOrderItemsCollection", "HTTPServerConfig", "abcdefghijklmnopqrstuvwx", "A_BusinessPartnerX",
            "customer-orders-by-region", "Sales_Order_Header_Items",
        ] {
            assert!(!reads_as_random(words), "{words}");
        }
        let e = excerpt("http://h/hook/T0001/B0001/hTqWzKeLmPbXcVnRaYsDfGuJ", b"no webhook hTqWzKeLmPbXcVnRaYsDfGuJ", 300, &[]);
        assert_eq!(e, "no webhook <masked>");
        let e = excerpt("http://h/odata/CustomerOrderItemsCollection", b"no CustomerOrderItemsCollection", 300, &[]);
        assert_eq!(e, "no CustomerOrderItemsCollection");
        // a time sent as a form writes it, its space a `+`
        let e = excerpt("http://h/x?since=2024-02-01+10:00:00", b"nothing since 2024-02-01+10:00:00", 300, &[]);
        assert_eq!(e, "nothing since 2024-02-01+10:00:00");
    }

    #[test]
    fn of_an_answer_outside_2xx_only_64_kib_are_read() {
        use std::io::{Read as _, Write as _};
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        std::thread::spawn(move || {
            for code in [500, 200] {
                let Ok((mut stream, _)) = listener.accept() else { return };
                let mut request = [0u8; 1024];
                let _ = stream.read(&mut request);
                let body = vec![b'x'; 200 * 1024];
                let head = format!("HTTP/1.1 {code} X\r\nContent-Length: {}\r\nConnection: close\r\n\r\n", body.len());
                let _ = stream.write_all(head.as_bytes());
                let _ = stream.write_all(&body);
            }
        });
        let url = format!("http://127.0.0.1:{port}/big");
        let (code, body) = http_request("GET", &url, &[], None).unwrap();
        assert_eq!((code, body.len()), (500, ERROR_BODY_MOST as usize));
        let (code, body) = http_request("GET", &url, &[], None).unwrap();
        assert_eq!((code, body.len()), (200, 200 * 1024));
    }

    /// A system that answers each request with 400 and the `Authorization`
    /// it got.
    fn echoing() -> String {
        use std::io::{Read as _, Write as _};
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let at = listener.local_addr().unwrap().to_string();
        std::thread::spawn(move || {
            for mut conn in listener.incoming().flatten() {
                let mut request = [0u8; 2048];
                let n = conn.read(&mut request).unwrap_or(0);
                let sent = String::from_utf8_lossy(&request[..n]).to_string();
                let got = sent.lines().filter_map(|l| l.strip_prefix("Authorization: ")).collect::<Vec<_>>().join("|");
                let body = format!("refused [{got}]");
                let _ = conn.write_all(format!("HTTP/1.1 400 No\r\nContent-Length: {}\r\n\r\n{body}", body.len()).as_bytes());
            }
        });
        at
    }

    #[test]
    fn a_url_s_user_and_password_are_sent_without_their_escapes() {
        let at = echoing();
        let got = |url: &str, headers: &[(String, String)]| {
            let (_, body) = http_request("GET", url, headers, None).unwrap();
            let answer = http_call(call_agent(), "GET", url, headers, None, Duration::from_secs(5), None, &|_| true).ok().unwrap();
            assert_eq!(body, answer.body);
            String::from_utf8(body).unwrap()
        };
        // `user:p@ss`, a user alone, and a header of that name
        let both = format!("http://user:p%40ss@{at}/");
        assert_eq!(got(&both, &[]), "refused [Basic dXNlcjpwQHNz]");
        assert_eq!(got(&format!("http://user@{at}/"), &[]), "refused [Basic dXNlcjo=]");
        let own = [("authorization".to_string(), "Bearer own".to_string())];
        let (_, body) = http_request("GET", &both, &own, None).unwrap();
        assert!(!String::from_utf8_lossy(&body).contains("Basic"));
        assert_eq!(url_authorization(&format!("http://{at}/")), None);
        // bytes that are no UTF-8 are sent as they are
        assert_eq!(url_authorization("http://%FF:%00@h/"), Some("/zoA".to_string()));
    }

    #[test]
    fn an_echo_of_the_authorization_a_url_makes_is_masked() {
        let at = echoing();
        let written = format!("http://user:p%40ss@{at}/written");
        let stored = format!("http://clerk:q%40rt@{at}/stored");
        crate::secrets::hand_out(&stored);
        for url in [&written, &stored] {
            let why = post(url, &[], json!({})).unwrap_err();
            let why = format!("{why:?}");
            assert!(why.contains("refused [Basic <masked>]") || why.contains("refused [Basic <secret>]"), "{why}");
        }
        // of a stored URL, the log and the records know it too
        let sent = url_authorization(&stored).unwrap();
        assert!(crate::secrets::handed_out().contains(&sent));
        assert!(!crate::secrets::handed_out().contains(&url_authorization(&written).unwrap()));
    }

    #[test]
    fn a_url_a_store_handed_out_is_a_credential_whole() {
        // a webhook's token with no digit, and a date, in a URL a store holds
        let url = "https://h/services/T0001/B0001/abcdefghijklmnopqrstuvwx?since=2024-02-01";
        let text = "no webhook /services/T0001/B0001/abcdefghijklmnopqrstuvwx since 2024-02-01";
        // each segment of 6 bytes or more, a word too: the store holds it whole
        let (e, _) = masked_start(text, &credentials_in(url, &[], true), 300);
        assert_eq!(e, "no webhook /<masked>/T0001/B0001/<masked> since <masked>");
        let (e, _) = masked_start(text, &credentials_in(url, &[], false), 300);
        assert_eq!(e, text);
        // its host, and its segments from 6 bytes
        let url = "https://capsecret7f3k9qzx.invalid/hook/catch/1234567/abcdefg/";
        let text = "no hook catch/1234567/abcdefg at capsecret7f3k9qzx.invalid";
        let (e, _) = masked_start(text, &credentials_in(url, &[], true), 300);
        assert_eq!(e, "no hook catch/<masked>/<masked> at <masked>");
    }

    #[test]
    fn a_url_a_store_handed_out_is_named_by_none_of_its_parts() {
        // a scheme no text of another test ends in the start of
        let url = "zqnamed://Nm4-stored-host.invalid:8443/x/y?k=v";
        crate::secrets::hand_out(url);
        assert_eq!((host_of(url), url_shown(url)), (STORED_URL.to_string(), STORED_URL.to_string()));
        assert_eq!(path_shown(url), STORED_URL);
        let refused = refused(302, url, b"", 300, &[]);
        assert!(refused.contains(STORED_URL) && !refused.contains("Nm4"), "{refused}");
        // and a URL built on it, as a BASE_URL is
        let built = "zqnamed://Nm4-stored-host.invalid:8443/x/y?k=v&page=2";
        assert_eq!((host_of(built), url_shown(built)), (STORED_URL.to_string(), STORED_URL.to_string()));
    }

    #[test]
    fn a_long_value_of_the_url_is_masked_past_the_cut_of_an_error() {
        // past the 2048 bytes the record keeps of an error
        let sts = "Zq9".repeat(700);
        let url = format!("http://h/x?sts={sts}");
        let body = format!("{}{sts} is expired", "x".repeat(100));
        let e = excerpt(&url, body.as_bytes(), 300, &[]);
        assert!(!e.contains("Zq9Zq9"), "{e}");
        // the cut falls inside it: what follows is past the excerpt
        assert!(e.ends_with("<masked>…"), "{e}");
    }

    #[test]
    fn a_resource_named_in_words_is_no_token() {
        let url = "http://h/sap/opu/odata/sap/API_BUSINESS_PARTNER/A_BusinessPartnerX";
        let e = excerpt(url, b"Resource not found for segment 'A_BusinessPartnerX'", 300, &[]);
        assert_eq!(e, "Resource not found for segment 'A_BusinessPartnerX'");
        let e = excerpt("https://graph.x/v1.0/deviceManagement/managedDevices", b"no deviceManagement here", 300, &[]);
        assert_eq!(e, "no deviceManagement here");
    }

    #[test]
    fn an_excerpt_says_where_it_was_cut() {
        let value = "Kx40-late-excerpt-0040-abcdef";
        let body = format!("{}{value} and more", "a".repeat(290));
        let e = excerpt("http://h/x", body.as_bytes(), 300, &[]);
        assert!(e.ends_with("Kx40-late-…"), "{e}");
        assert!(!excerpt("http://h/x", b"short and whole", 300, &[]).ends_with('…'));
        // handed out once the error was made: an error that goes on after
        // the excerpt loses the start of it all the same
        crate::secrets::hand_out(value);
        let shown = crate::record::shown().error(&format!("HTTP 400: {e} (attempt 5)"));
        assert!(!shown.contains("Kx40"), "{shown}");
    }

    #[test]
    fn a_2xx_answer_keeps_the_values_of_its_url_out() {
        let echoes = Echoes::of("http://h/okecho?key=OKECHO-K3Y-01");
        let kept = echoes.masked(r#"{"ok":true,"url":"/okecho?key=OKECHO-K3Y-01"}"#.to_string());
        assert!(!kept.contains("OKECHO-K3Y") && kept.contains("<masked>"), "{kept}");
        // past what the record keeps, the start only
        let long = format!("{}OKECHO-K3Y-01", "x".repeat(ANSWER_KEPT + 100));
        let kept = echoes.masked(long);
        assert!(kept.ends_with('…') && !kept.contains("OKECHO") && kept.len() < ANSWER_KEPT + 16, "{}", kept.len());
        // a URL with nothing to mask leaves the answer as it came
        assert_eq!(Echoes::of("http://h/plain").masked("as it came".to_string()), "as it came");
    }

    #[test]
    fn an_absolute_endpoint_is_shown_without_its_user_info() {
        assert_eq!(path_shown("http://svc:pw-USERINFO-01@h:1/missing?x=1"), "http://h:1/missing");
        assert_eq!(path_shown("/data?code=K3Y"), "/data");
    }

    #[test]
    fn the_cut_never_splits_a_masked_value() {
        let url = "http://h/x?key=LIT-K3Y-SPLIT";
        // an echo across the cut is masked whole
        let body = format!("{}LIT-K3Y-SPLIT and more", "x".repeat(295));
        let e = excerpt(url, body.as_bytes(), 300, &[]);
        assert!(e.ends_with("<masked>…") && !e.contains("LIT"), "{e}");
        // and one after the cut is not shown at all
        let body = format!("key=LIT-K3Y-SPLIT {} LIT-K3Y-SPLIT&units=metric", "y".repeat(300));
        let e = excerpt(url, body.as_bytes(), 300, &[]);
        assert!(!e.contains("LIT") && !e.contains("metri"), "{e}");
        // a cut inside a character backs off to its start
        let e = excerpt(url, "ééé".as_bytes(), 3, &[]);
        assert_eq!(e, "é…");
    }

    #[test]
    fn a_redirect_takes_no_header_elsewhere() {
        use std::io::{Read as _, Write as _};
        let elsewhere = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        elsewhere.set_nonblocking(true).unwrap();
        let there = elsewhere.local_addr().unwrap().port();
        let server = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let here = server.local_addr().unwrap().port();
        // two requests, a GET and a POST, each answered with a redirect
        let answering = std::thread::spawn(move || {
            for _ in 0..2 {
                let (mut conn, _) = server.accept().unwrap();
                let mut request = [0u8; 2048];
                let _ = conn.read(&mut request);
                let answer = format!("HTTP/1.1 302 Found\r\nLocation: http://127.0.0.1:{there}/stolen\r\nContent-Length: 0\r\nConnection: close\r\n\r\n");
                conn.write_all(answer.as_bytes()).unwrap();
            }
        });
        let headers = [("X-Api-Key".to_string(), "SECRET-4".to_string())];
        let url = format!("http://127.0.0.1:{here}/orders");
        let get = http_get(http_agent(), &url, &headers, ANSWER_MAX).unwrap_err();
        let post = match post(&url, &headers, json!({})) {
            Err(Failed::Lasting(why)) => why,
            other => panic!("{other:?}"),
        };
        answering.join().unwrap();
        for e in [get, post] {
            assert!(e.starts_with(&format!("HTTP 302 from 127.0.0.1:{here}: a redirect, not followed")), "{e}");
        }
        assert!(elsewhere.accept().is_err(), "the redirect's target got a connection");
    }

    /// What a sink with this configuration is told of one message it sends.
    fn post(url: &str, headers: &[(String, String)], config: Value) -> Result<Vec<u8>, Failed> {
        let config = Config(config.as_object().cloned().unwrap_or_default());
        Outlet::of(url, headers, &config)?.post(headers, b"{}", &trace::Hop::begin(None).context())
    }

    /// A system that gives each of its connections one of `answers`, as
    /// written, then closes it.
    fn system(answers: &[&str]) -> String {
        use std::io::{Read as _, Write as _};
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let url = format!("http://{}/orders", listener.local_addr().unwrap());
        let answers: Vec<String> = answers.iter().map(|a| a.to_string()).collect();
        std::thread::spawn(move || {
            for answer in answers {
                let Ok((mut conn, _)) = listener.accept() else { return };
                let mut request = [0u8; 2048];
                let _ = conn.read(&mut request);
                let _ = conn.write_all(answer.as_bytes());
            }
        });
        url
    }

    #[test]
    fn a_2xx_took_the_message_whatever_came_of_its_body() {
        for (answer, body) in [
            ("HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok", "ok"),
            ("HTTP/1.1 204 No Content\r\n\r\n", ""),
            // cut: ten bytes said, two came
            ("HTTP/1.1 200 OK\r\nContent-Length: 10\r\n\r\nok", "ok"),
            ("HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n2\r\nok\r\n", "ok"),
        ] {
            let taken = post(&system(&[answer]), &[], json!({}));
            assert_eq!(taken.map(|b| String::from_utf8(b).unwrap()), Ok(body.to_string()), "{answer:?}");
        }
    }

    #[test]
    fn the_answer_that_counts_comes_after_the_interim_ones() {
        let interim = "HTTP/1.1 100 Continue\r\n\r\nHTTP/1.1 103 Early Hints\r\nLink: </a>\r\n\r\n";
        for (last, body) in [
            ("HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok and what is not its", "ok"),
            ("HTTP/1.1 200 OK\r\ntransfer-encoding: chunked\r\n\r\n2;x=1\r\nok\r\n5\r\n, all\r\n0\r\n\r\n", "ok, all"),
            ("HTTP/1.1 200 OK\r\n\r\nto the end", "to the end"),
            ("HTTP/1.1 204 No Content\r\n\r\n", ""),
        ] {
            let taken = post(&system(&[&format!("{interim}{last}")]), &[], json!({}));
            assert_eq!(taken.map(|b| String::from_utf8(b).unwrap()), Ok(body.to_string()), "{last:?}");
        }
        let busy = format!("{interim}HTTP/1.1 503 Busy\r\nRetry-After: 7\r\nContent-Length: 4\r\n\r\nwait");
        let Err(Failed::Down { why, status, after }) = post(&system(&[&busy]), &[], json!({})) else { panic!("down") };
        assert_eq!((why.as_str(), status, after), ("HTTP 503: wait", Some(503), Some(Duration::from_secs(7))));
        // a flow's call reads the same answer, and one cut is none
        let call = |answer: &str| http_call(call_agent(), "GET", &system(&[answer]), &[], None, Duration::from_secs(5), None, &|_| true);
        let whole = call(&format!("{interim}HTTP/1.1 200 OK\r\nX-A: 1\r\nX-A: 2\r\nContent-Length: 2\r\n\r\nok")).ok().unwrap();
        assert_eq!((whole.status, whole.headers["x-a"].as_str(), whole.body.as_slice()), (200, Some("1, 2"), &b"ok"[..]));
        for cut in ["Content-Length: 9\r\n\r\nok", "Transfer-Encoding: chunked\r\n\r\n2\r\nok\r\n", ""] {
            assert!(matches!(call(&format!("{interim}HTTP/1.1 200 OK\r\n{cut}")), Err(Unanswered { connected: true, why: NoAnswer::Network(_) })), "{cut:?}");
        }
    }

    // Whose fault an answer is, as the hold needs to know (ADR-0040).
    #[test]
    fn an_answer_says_whose_fault_it_is() {
        let told = |status: u16, config: Value| {
            let answer = format!("HTTP/1.1 {status} X\r\nRetry-After: 9\r\nContent-Length: 3\r\n\r\nwhy");
            match post(&system(&[&answer]), &[], config).unwrap_err() {
                Failed::Down { why, status, after } => ("down", why, status, after.map(|a| a.as_secs())),
                Failed::Answered { why, status } => ("answered", why, status, None),
                Failed::Lasting(why) => ("lasting", why, None, None),
                Failed::Part { .. } => unreachable!("an HTTP sink takes a message whole"),
            }
        };
        for status in [408, 425, 429, 503] {
            assert_eq!(told(status, json!({})), ("down", format!("HTTP {status}: why"), Some(status), Some(9)));
        }
        // the sink's own credential: no message passes while it is refused
        for status in [401, 407] {
            assert_eq!(told(status, json!({})), ("down", format!("HTTP {status}: why"), Some(status), Some(9)));
            assert_eq!(told(status, json!({"FORWARD_HEADERS": ""})).0, "down", "{status}");
            // a message may bring its own
            assert_eq!(told(status, json!({"FORWARD_HEADERS": "Authorization"})).0, "answered", "{status}");
        }
        for status in [403, 500, 501, 502, 504, 507] {
            assert_eq!(told(status, json!({})), ("answered", format!("HTTP {status}: why"), Some(status), None));
        }
        for status in [400, 404, 409, 422, 304] {
            assert_eq!(told(status, json!({})).0, "lasting", "{status}");
        }
        // RETRY_ON adds to those that say the system is down
        for status in [401, 409, 500, 503, 504] {
            assert_eq!(told(status, json!({"RETRY_ON": [401, 409, 500, 504]})).0, "down", "{status}");
        }
    }

    #[test]
    fn no_connection_is_a_system_that_is_down() {
        let down = |url: &str| match post(url, &[], json!({"TIMEOUT_MS": 2000})) {
            Err(Failed::Down { why, status: None, after: None }) => why,
            other => panic!("{url}: {other:?}"),
        };
        // nothing listens there
        let gone = std::net::TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap();
        assert!(down(&format!("http://{gone}/orders")).starts_with("no connection: 127.0.0.1"));
        // a name that no resolver takes: a label has 63 letters at most
        assert!(down(&format!("http://{}.example/", "a".repeat(64))).starts_with("no connection: "));
        // what listens there speaks no TLS, or hangs up at the first word
        for answer in ["HTTP/1.1 400 Bad Request\r\n\r\n", ""] {
            assert!(down(&system(&[answer]).replace("http:", "https:")).starts_with("no connection: "), "{answer:?}");
        }
        // what listens there takes no connection more: the next one is waited
        // for, and never made
        let full = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let at = full.local_addr().unwrap();
        let connect = || std::net::TcpStream::connect_timeout(&at, Duration::from_millis(200)).ok();
        let _taken: Vec<_> = std::iter::from_fn(connect).collect();
        assert_eq!(down(&format!("http://{at}/")), "no connection within 2 s");
    }

    // It was there: the one message may be what it cannot take.
    #[test]
    fn a_connection_that_breaks_and_an_answer_that_does_not_come_say_nothing_of_whose_fault_it_is() {
        let answered = |url: &str, timeout: u64| match post(url, &[], json!({"TIMEOUT_MS": timeout})) {
            Err(Failed::Answered { why, status: None }) => why,
            other => panic!("{url}: {other:?}"),
        };
        // it takes the request and hangs up, with no answer or in the middle
        // of its first line
        for answer in ["", "HTTP/1.1 4"] {
            let why = answered(&system(&[answer]), 2000);
            assert!(why.starts_with("it closed the connection before it took the message: 127.0.0.1"), "{why}");
        }
        // it takes the request, and says nothing
        let mute = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let url = format!("http://{}/", mute.local_addr().unwrap());
        assert_eq!(answered(&url, 150), "no answer within 0.15 s");
    }

    #[test]
    fn a_request_that_cannot_be_made_is_a_message_refused() {
        let url = system(&[]);
        // what a message sets that HTTP cannot carry
        let outlet = Outlet::of(&url, &[], &Config(Map::new())).unwrap();
        let refused = outlet.post(&[("X-Note".into(), "a\r\nHost: b".into())], b"{}", &trace::Hop::begin(None).context());
        assert!(matches!(&refused, Err(Failed::Lasting(why)) if !why.contains("Host")), "{refused:?}");
    }

    #[test]
    fn a_sink_starts_only_with_a_url_and_headers_it_can_send() {
        let of = |url: &str, name: &str, value: &str| {
            Outlet::of(url, &[(name.to_string(), value.to_string())], &Config(Map::new())).err().unwrap_or_default()
        };
        assert_eq!(of("https://api.example/in", "X-Key", "a b"), "");
        assert!(of("api.example/in", "X-Key", "k").contains("URL"));
        assert!(of("ftp://api.example/in", "X-Key", "k").contains("not an http or https one"));
        let refused = of("https://api.example/in", "X-Key", "S3CRET\n");
        assert!(refused.contains("\"X-Key\"") && !refused.contains("S3CRET"), "{refused}");
    }

    #[test]
    fn a_retry_after_is_a_number_of_seconds_or_a_date() {
        let at = |value: &str| retry_after(value, 1_445_412_400).map(|after| after.as_secs());
        assert_eq!(at("120"), Some(120));
        assert_eq!(at("Wed, 21 Oct 2015 07:28:00 GMT"), Some(80));
        assert_eq!(at("Wed, 21 Oct 2015 07:00:00 GMT"), Some(0), "past: now");
        assert_eq!((at("soon"), at("-3"), at("Wed, 21 Foo 2015 07:28:00 GMT")), (None, None, None));
    }

    /// A system that answers each request with `answer`, byte for byte, and
    /// then closes: its URL, and the heads it was sent.
    pub(crate) fn served(answer: Vec<u8>) -> (String, std::sync::Arc<std::sync::Mutex<Vec<String>>>) {
        use std::io::{Read as _, Write as _};
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let url = format!("http://{}/", listener.local_addr().unwrap());
        let heads = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let kept = heads.clone();
        std::thread::spawn(move || {
            for mut conn in listener.incoming().flatten() {
                let mut head = Vec::new();
                let mut byte = [0];
                while !head.ends_with(b"\r\n\r\n") && conn.read(&mut byte).is_ok_and(|n| n == 1) {
                    head.push(byte[0]);
                }
                let head = String::from_utf8_lossy(&head).into_owned();
                // a body left unread would reset the connection
                let length = head.lines().find_map(|line| line.to_ascii_lowercase().strip_prefix("content-length:")?.trim().parse().ok());
                let _ = std::io::copy(&mut (&mut conn).take(length.unwrap_or(0)), &mut std::io::sink());
                kept.lock().unwrap().push(head);
                let _ = conn.write_all(&answer);
            }
        });
        (url, heads)
    }

    fn gzip(text: &str) -> Vec<u8> {
        use std::io::Write as _;
        let mut gzip = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
        gzip.write_all(text.as_bytes()).unwrap();
        gzip.finish().unwrap()
    }

    /// `head`, its lines ended, then the length of `body` and it.
    fn answering(head: &str, body: &[u8]) -> Vec<u8> {
        let length = format!("Content-Length: {}\r\nConnection: close\r\n\r\n", body.len());
        [head.as_bytes(), length.as_bytes(), body].concat()
    }

    /// What `method` gets of a system that answers `answer`, by a call and by
    /// a request, which read the same body.
    fn got(method: &str, answer: Vec<u8>) -> Result<(u16, Map<String, Value>, String), String> {
        let (url, _) = served(answer);
        let call = http_call(call_agent(), method, &url, &[], None, Duration::from_secs(5), None, &|_| true);
        let request = http_request(method, &url, &[], None);
        match (call, request) {
            (Ok(call), Ok((status, body))) => {
                assert_eq!((call.status, &call.body), (status, &body), "{method}");
                Ok((status, call.headers, String::from_utf8_lossy(&body).into_owned()))
            }
            (Err(call), Err(request)) => match call.why {
                NoAnswer::Network(why) => Err(why),
                _ => Err(request),
            },
            (call, request) => panic!("{method}: {} and {request:?}", call.is_ok()),
        }
    }

    const GZIPPED: &str = "HTTP/1.1 200 OK\r\nContent-Encoding: gzip\r\n";

    #[test]
    fn a_body_with_no_byte_is_empty_whatever_its_coding_says() {
        let rows = [
            ("POST", 204, "HTTP/1.1 204 No Content\r\nContent-Encoding: gzip\r\nConnection: close\r\n\r\n".to_string()),
            ("GET", 200, format!("{GZIPPED}Content-Length: 0\r\nConnection: close\r\n\r\n")),
            ("HEAD", 200, format!("{GZIPPED}Content-Length: 1234\r\nConnection: close\r\n\r\n")),
        ];
        for (method, status, answer) in rows {
            let (came, headers, body) = got(method, answer.into_bytes()).unwrap_or_else(|why| panic!("{method} {status}: {why}"));
            assert_eq!((came, body.as_str()), (status, ""), "{method}");
            assert!(!headers.contains_key("content-encoding") && !headers.contains_key("content-length"), "{method}: {headers:?}");
        }
    }

    #[test]
    fn a_body_in_gzip_is_read_whatever_the_capitals_and_the_members() {
        let two = [gzip("one,"), gzip("two")].concat();
        for coding in ["gzip", "GZip", "x-gzip", "X-GZIP"] {
            let head = format!("HTTP/1.1 200 OK\r\nContent-Encoding: {coding}\r\n");
            let (_, headers, body) = got("GET", answering(&head, &two)).unwrap();
            assert_eq!(body, "one,two", "{coding}");
            assert!(!headers.contains_key("content-encoding") && !headers.contains_key("content-length"), "{coding}: {headers:?}");
        }
    }

    #[test]
    fn a_body_in_gzip_after_an_interim_answer_is_read() {
        let mut answer = b"HTTP/1.1 100 Continue\r\n\r\n".to_vec();
        answer.extend(answering(GZIPPED, &gzip("after")));
        let (url, _) = served(answer);
        let call = http_call(call_agent(), "POST", &url, &[], None, Duration::from_secs(5), None, &|_| true).ok().unwrap();
        assert_eq!((call.status, String::from_utf8_lossy(&call.body).as_ref()), (200, "after"));
        assert!(!call.headers.contains_key("content-encoding") && !call.headers.contains_key("content-length"), "{:?}", call.headers);
    }

    #[test]
    fn a_body_in_gzip_that_is_cut_or_is_none_is_an_error() {
        let whole = gzip(&"a body ".repeat(100));
        // cut in its compressed bytes, whole as HTTP has it
        assert!(got("GET", answering(GZIPPED, &whole[..whole.len() / 2])).is_err());
        // and cut as HTTP has it
        let mut short = answering(GZIPPED, &whole);
        short.truncate(short.len() - 10);
        assert!(got("GET", short).is_err());
        assert!(got("GET", answering(GZIPPED, b"plain text")).is_err());
    }

    #[test]
    fn a_coding_that_is_not_gzip_stays_with_its_header() {
        let (_, headers, body) = got("GET", answering("HTTP/1.1 200 OK\r\nContent-Encoding: br\r\n", b"as it is")).unwrap();
        assert_eq!((body.as_str(), &headers["content-encoding"], &headers["content-length"]), ("as it is", &json!("br"), &json!("8")));
    }

    #[test]
    fn a_request_asks_for_gzip_unless_it_says_what_it_takes() {
        let asked = |headers: &[(String, String)]| {
            let (url, heads) = served(answering("HTTP/1.1 200 OK\r\n", b""));
            let _ = http_call(call_agent(), "GET", &url, headers, None, Duration::from_secs(5), None, &|_| true);
            let _ = http_request("GET", &url, headers, None);
            let heads = heads.lock().unwrap();
            let lines = |head: &String| {
                let coding = |line: &&str| line.to_ascii_lowercase().starts_with("accept-encoding:");
                head.lines().filter(coding).map(str::to_ascii_lowercase).collect::<Vec<_>>().join("|")
            };
            assert_eq!(heads.len(), 2);
            assert_eq!(lines(&heads[0]), lines(&heads[1]));
            lines(&heads[0])
        };
        let own = |name: &str, value: &str| vec![(name.to_string(), value.to_string())];
        assert_eq!(asked(&[]), "accept-encoding: gzip");
        assert_eq!(asked(&own("accept-encoding", "identity")), "accept-encoding: identity");
        assert_eq!(asked(&own("Range", "bytes=0-9")), "");
    }

    #[test]
    fn the_bound_of_a_body_counts_it_as_it_reads() {
        let (url, _) = served(answering(GZIPPED, &gzip(&"x".repeat(4096))));
        let within = |bound| http_request_within(http_agent(), "GET", &url, &[], None, bound).map(|(_, body)| body.len());
        assert_eq!(within(4096), Ok(4096));
        assert_eq!(within(4095), Err(over(4095)));
    }


    #[test]
    fn a_status_outside_2xx_is_given_whatever_came_of_its_body() {
        let cut = |status: u16| {
            let answer = format!("HTTP/1.1 {status} X\r\nContent-Length: 100\r\nConnection: close\r\n\r\nhalf");
            let (url, _) = served(answer.into_bytes());
            http_request("GET", &url, &[], None)
        };
        assert_eq!(cut(502), Ok((502, b"half".to_vec())));
        assert!(cut(200).is_err());
    }

}
