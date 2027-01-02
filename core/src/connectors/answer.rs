//! Services that answer (ADR-0032). A file in `services/` may declare a
//! connector instead of holding code: `driver "http-rpc"` or `driver "sql-rpc"`
//! and its settings. A
//! flow invokes it as it invokes VejasScript and gets what the system
//! answered, or its run fails with an error that names the service and the
//! cause, and says whether a later delivery of the message may try again.

use std::sync::{Arc, LazyLock};
use std::time::Duration;

use serde_json::{Map, Value};
use vejas_connector::hold::{Down, Health, Pace, HOLD};
use vejas_connector::settings::{joined, needed, setting, whole, Kind, Setting, DAY_MS};

use super::http_client::{act_agent_of, call_agent, call_agent_of, excerpt, http_call, requestable, urlencode, NoAnswer, Unanswered};
pub(crate) use super::audit::reads_the_same;
use super::trust;
use super::body;
use super::drivers::sql::rpc as sql;
use super::Config;
use crate::trace;
use crate::vjs::charsets::{self, Charset};

/// The drivers a service can declare.
pub const DRIVERS: &[&str] = &["http-rpc", "sql-rpc"];

/// A service's `TIMEOUT_MS`, when it has none.
const TIMEOUT_MS: u64 = 10_000;

/// `CACHE_SECS`, of both drivers that a service declares ([`super::kept`]).
pub(crate) const CACHE_SECS: Setting = setting(
    "CACHE_SECS",
    Kind::Whole { least: 1, most: 604_800, default: None },
    "how long an answer is kept and given again without a call; it goes with READS = true",
);

/// What a service of `http-rpc` declares, beside the settings that its URL and
/// its headers name.
pub(crate) static HTTP_RPC: LazyLock<Vec<Setting>> = LazyLock::new(|| {
    let own = [
        setting("METHOD", Kind::Text { default: Some("GET") }, "the method of the request"),
        needed("URL", "the URL, each {name} an argument of the call or a setting"),
        setting("HEADERS", Kind::Fields, "the headers of the request: credentials go here, with secret()"),
        setting("READS", Kind::Switch { default: false }, "true: the call changes nothing at its system; METHOD is then GET or HEAD"),
        CACHE_SECS,
        whole("TIMEOUT_MS", 1, DAY_MS, TIMEOUT_MS, "how long a call waits for its answer"),
        setting("ANSWERS", Kind::Statuses, "the statuses that are an answer; 200 to 299 when unset"),
        setting("RETRY_ON", Kind::Statuses, "the statuses a later delivery may pass, in place of 401, 407, 429 and 500 and over"),
        body::BODY,
    ];
    joined(&[&own, trust::SETTINGS, HOLD])
});

/// The table of a driver that a service declares.
pub(crate) fn settings_of(driver: &str) -> Option<&'static [Setting]> {
    match driver {
        "http-rpc" => Some(HTTP_RPC.as_slice()),
        "sql-rpc" => Some(sql::SQL_RPC.as_slice()),
        _ => None,
    }
}

/// The setting whose literal says which arguments a service of `driver` takes.
pub(crate) fn takes(driver: &str) -> &'static str {
    match driver {
        "sql-rpc" => "SQL",
        _ => "URL",
    }
}

/// What is wrong with the literal that a file writes for `name`, beyond what
/// its table says.
pub(crate) fn written(driver: &str, name: &str, value: &Value) -> Result<(), String> {
    match driver {
        "sql-rpc" => sql::written(name, value),
        "sql-out" => crate::connectors::drivers::sql::out::written(name, value),
        "sql-poll" => crate::connectors::drivers::sql::poll::written(name, value),
        _ => Ok(()),
    }
}

/// Why a call gave its run no answer, and what the message does next.
#[derive(Clone, Debug)]
pub struct Failure {
    /// The run's error, which names the service: `get_order: HTTP 503`.
    pub error: String,
    /// The service, as the flow named it: what a `catch` says failed.
    pub service: String,
    /// The status the system answered with, when it answered.
    pub status: Option<u16>,
    /// The code a database answered with, when it did.
    pub code: Option<String>,
    /// Whether a request left. One without a `status` may have been taken or
    /// not: nobody knows.
    pub left: bool,
    /// A later delivery may get an answer: by default after a 401, a 407, a
    /// 429, a 5xx, a timeout or a network error. The message is then delivered again after
    /// `delay`, while it has had fewer deliveries than `attempts`; otherwise it
    /// is a dead letter at once.
    pub retry: bool,
    /// No answer came within the call's `TIMEOUT_MS`: an `api` flow answers 504.
    pub timed_out: bool,
    pub attempts: i64,
    pub delay: Duration,
    /// How a flow on the bus holds its message while the system is down
    /// (ADR-0040). None: the message comes back after `delay` until it is a
    /// dead letter or its catch runs, as the service asks
    /// (`WHEN_DOWN = "dead-letter"`), and as a failure that is not a call's
    /// does: a secret store or a memory that did not answer.
    pub hold: Option<Pace>,
}

/// What a declaration's `HEALTH_URL` asks while its system is down
/// (ADR-0040): a GET with the declaration's headers, up when it answers 2xx.
/// The URL is filled from the settings: an error when it names one the
/// declaration does not have, or when no request can be made to it.
/// `timeout_ms`: its `TIMEOUT_MS`, when it has none. `own_tls`: it is asked
/// with the declaration's `CA` and client pair, as the system is called; else
/// they are another protocol's, and it goes as a call that has none.
pub fn health(config: &Config, timeout_ms: u64, own_tls: bool) -> Result<Option<Health>, String> {
    probe(config, timeout_ms, own_tls, |status| (200..300).contains(&status))
}

/// [`health`] of the connector of a sink of `driver`.
pub fn sink_health(driver: &str, config: &Config) -> Result<Option<Health>, String> {
    // the `CA` and pair of mqtt-out and kafka-out are their broker's
    health(config, crate::connectors::SINK_TIMEOUT_MS, driver == "http-out")
}

/// [`health`], `up` saying which statuses let the try be made.
fn probe(config: &Config, timeout_ms: u64, own_tls: bool, up: fn(u16) -> bool) -> Result<Option<Health>, String> {
    let Some(template) = config.str("HEALTH_URL") else { return Ok(None) };
    let url = filled(&template, &Map::new(), config).map_err(|e| format!("HEALTH_URL: {e}"))?;
    requestable(&url).map_err(|_| "HEALTH_URL is not an http or https URL".to_string())?;
    let (headers, timeout) = (config.fields("HEADERS"), Duration::from_millis(config.whole("TIMEOUT_MS").unwrap_or(timeout_ms)));
    let config = config.clone();
    Ok(Some(Arc::new(move || {
        let agent = if own_tls { call_agent_of(&config) } else { Ok(call_agent().clone()) };
        let agent = agent.map_err(|e| shown(format!("HEALTH_URL: {e}")))?;
        match http_call(&agent, "GET", &url, &headers, None, timeout, None, &|_| true).map_err(|no| no.why) {
            Ok(answer) if up(answer.status) => Ok(()),
            Ok(answer) => Err(format!("HEALTH_URL answered {}", answer.status)),
            Err(NoAnswer::TimedOut) => Err(format!("HEALTH_URL: timeout after {} ms", timeout.as_millis())),
            Err(NoAnswer::Network(e)) => Err(shown(format!("HEALTH_URL: network: {e}"))),
            Err(NoAnswer::Broken(e)) => Err(shown(format!("HEALTH_URL: {e}"))),
        }
    })))
}

/// How a flow holds while the system of this declaration is down, or None
/// when it says `"dead-letter"` (`WHEN_DOWN`, `HEALTH_URL`, `PROBE_MAX_MS`).
/// A `HEALTH_URL` that cannot be filled is no probe: the run itself is.
///
/// A `HEALTH_URL` that refuses the credential (401, 407) lets the run be tried:
/// the probe has the headers of the run that failed, and the next run reads the
/// secrets as they stand. A sink needs none of this: it starts again when one
/// of its secrets changes.
fn held(config: &Config, own_tls: bool) -> Option<Pace> {
    let up = |status| matches!(status, 200..300 | 401 | 407);
    (config.str("WHEN_DOWN").as_deref() != Some("dead-letter"))
        .then(|| Pace::of(config, probe(config, TIMEOUT_MS, own_tls, up).unwrap_or_default()))
}

impl Failure {
    /// Whether a flow on the bus holds its message on this failure: a later
    /// try may change it, and its service holds while its system is down
    /// (ADR-0040).
    pub fn holds(&self) -> bool {
        self.retry && self.hold.is_some()
    }

    /// Whether the system refused the credential: the value kept in the secret
    /// store may have been changed since it was read.
    pub fn refuses_the_credential(&self) -> bool {
        matches!(self.status, Some(401 | 407)) || self.code.as_deref().is_some_and(sql::refuses_the_login)
    }

    /// What the flow holds its message for, after a run that failed with
    /// `why`. None: it does not hold on this failure.
    pub fn down(&self, why: &str) -> Option<Down> {
        let pace = self.hold.clone().filter(|_| self.holds())?;
        Some(Down { service: self.service.clone(), why: why.to_string(), status: self.status, after: None, pace, went_on: false })
    }

    /// A declaration whose settings could not be resolved. A secret store
    /// that did not answer may answer a later delivery, at the pace a message
    /// comes back (`unanswered`); a secret the store says it does not have,
    /// or a setting its code cannot give, no delivery changes.
    pub fn unresolved(service: &str, error: String, later: bool) -> Self {
        let failure = if later {
            Failure::unanswered(error)
        } else {
            Failure {
                error: shown(error),
                service: String::new(),
                status: None,
                code: None,
                left: false,
                retry: false,
                timed_out: false,
                attempts: 1,
                delay: Duration::ZERO,
                hold: None,
            }
        };
        Failure { service: service.to_string(), ..failure }
    }
}

impl Failure {
    /// What a flow does not take (`EVENT`, ADR-0061): no later delivery
    /// changes it, and no service failed.
    pub(crate) fn unfit(error: String) -> Self {
        let mut failure = Failure::unanswered(error);
        failure.retry = false;
        failure.attempts = 1;
        failure
    }

    /// What a run needed from the runtime did not come: a secret store, or
    /// the flow's memory, did not answer. A later delivery may get it, at the
    /// pace a message comes back when nothing says otherwise, up to the last
    /// delivery the runtime makes (ADR-0039).
    pub fn unanswered(error: String) -> Self {
        Failure {
            error: shown(error),
            service: String::new(),
            status: None,
            code: None,
            left: false,
            retry: true,
            timed_out: false,
            attempts: vejas_connector::MAX_DELIVERIES,
            // the consumer's ack wait; unset, it is JetStream's 30 s, and a
            // nak with no delay would spend the deliveries at once
            delay: Some(vejas_connector::pull::ack_wait())
                .filter(|wait| !wait.is_zero())
                .unwrap_or(Duration::from_secs(30)),
            hold: None,
        }
    }
}

impl Failure {
    /// This failure of a call, for a flow that calls the service `name` and
    /// waited for the call of another.
    pub(crate) fn named(mut self, name: &str) -> Self {
        if self.service != name {
            if let Some(rest) = self.error.strip_prefix(&self.service).and_then(|rest| rest.strip_prefix(": ")) {
                self.error = shown(format!("{name}: {rest}"));
            }
            self.service = name.to_string();
        }
        self
    }
}

/// An error as it leaves a call: masked as the record masks one (ADR-0017).
/// A value a secret store handed out, or a credential-named pair a system
/// echoed in its answer, then reaches no log, span, answer or dead letter.
fn shown(error: String) -> String {
    crate::record::shown().error(&error)
}

/// What went wrong, before the service's name and its policy are added.
struct Why {
    error: String,
    retry: bool,
    timed_out: bool,
    status: Option<u16>,
    code: Option<String>,
    left: bool,
}

impl Why {
    /// A cause no later try can change, known before a request leaves.
    fn fixed(error: String) -> Self {
        Why { error, retry: false, timed_out: false, status: None, code: None, left: false }
    }
}

/// Call the service the flow names `name`, declared with `driver` and its
/// `config` (its secrets resolved), with the flow's arguments, carrying the
/// run's trace.
pub fn call(
    name: &str,
    driver: &str,
    config: &Config,
    args: &Map<String, Value>,
    trace: Option<&trace::Context>,
) -> Result<Map<String, Value>, Failure> {
    called(name, driver, config, args, trace, false)
}

/// [`call`], for the call that an approved action makes: its request is sent
/// once, whatever becomes of it.
pub fn act(
    name: &str,
    driver: &str,
    config: &Config,
    args: &Map<String, Value>,
    trace: Option<&trace::Context>,
) -> Result<Map<String, Value>, Failure> {
    called(name, driver, config, args, trace, true)
}

type AgentOf = fn(&Config) -> Result<ureq::Agent, String>;

fn called(
    name: &str,
    driver: &str,
    config: &Config,
    args: &Map<String, Value>,
    trace: Option<&trace::Context>,
    acts: bool,
) -> Result<Map<String, Value>, Failure> {
    let answered = match driver {
        "http-rpc" => http_rpc(config, args, trace, if acts { act_agent_of } else { call_agent_of }),
        "sql-rpc" => sql::call(name, config, args, acts).map_err(|no| Why {
            error: no.error,
            retry: no.retry,
            timed_out: no.timed_out,
            status: None,
            code: no.code,
            left: no.left,
        }),
        other => Err(Why::fixed(format!("no driver {other:?} answers a call; a service declares {}", DRIVERS.join(" or ")))),
    };
    answered.map_err(|why| failed(name, driver, config, why))
}

/// The failure of a call of `name`, at the pace its declaration sets.
fn failed(name: &str, driver: &str, config: &Config, why: Why) -> Failure {
    let pace = Pace::of(config, None);
    Failure {
        error: shown(format!("{name}: {}", why.error)),
        service: name.to_string(),
        status: why.status,
        code: why.code,
        left: why.left,
        retry: why.retry,
        timed_out: why.timed_out,
        attempts: pace.attempts,
        delay: pace.delay,
        // the `CA` and pair of sql-rpc are its database's
        hold: held(config, driver == "http-rpc"),
    }
}

/// How long a call of this declaration is waited for: its `TIMEOUT_MS`.
pub(crate) fn timeout(config: &Config) -> Duration {
    Duration::from_millis(config.whole("TIMEOUT_MS").unwrap_or(TIMEOUT_MS))
}

/// The failure of a flow that waited for the call of another and got nothing
/// from it: a later delivery may.
pub(crate) fn unmade(name: &str, driver: &str, config: &Config, why: String, timed_out: bool) -> Failure {
    failed(name, driver, config, Why { retry: true, timed_out, ..Why::fixed(why) })
}

/// The URL of a call with `args`, unless the declaration or they say that no
/// request can be made of it.
fn url_of(config: &Config, args: &Map<String, Value>) -> Result<String, String> {
    let template = config.str("URL").ok_or("its declaration has no URL")?;
    let url = filled(&template, args, config)?;
    trust::refused_of(config, &[&url])?;
    Ok(url)
}

/// The failure of a call of the service the flow names `name` that cannot be
/// made with `args`: the one that making it would give.
pub fn callable(name: &str, driver: &str, config: &Config, args: &Map<String, Value>) -> Result<(), Failure> {
    let made = match driver {
        "sql-rpc" => sql::callable(config, args),
        _ => url_of(config, args).and_then(|_| body_of(config, args)).map(drop),
    };
    made.map_err(|e| Failure::unresolved(name, format!("{name}: {e}"), false))
}

/// The test of a declaration of `driver`, where it has one of its own: it
/// reaches the system and runs nothing there.
pub(crate) fn probe_declared(driver: &str, service: &str, config: &Config) -> Result<String, String> {
    match driver {
        "sql-rpc" => sql::probe(service, config),
        other => Err(format!("driver {other:?} has no test of a declaration")),
    }
}

/// The bytes of the call's body: the argument `body` as JSON, or as `BODY`
/// says. None without one.
fn body_of(config: &Config, args: &Map<String, Value>) -> Result<Option<Vec<u8>>, String> {
    let Some(value) = args.get("body") else { return Ok(None) };
    match config.str("BODY") {
        Some(way) => body::bytes(&way, "the argument body", value).map(Some),
        None => Ok(Some(serde_json::to_vec(value).unwrap_or_default())),
    }
}

/// `driver "http-rpc"`: one HTTP request, its answer `{status, body, headers}`.
fn http_rpc(
    config: &Config,
    args: &Map<String, Value>,
    trace: Option<&trace::Context>,
    agent_of: AgentOf,
) -> Result<Map<String, Value>, Why> {
    let method = config.str("METHOD").unwrap_or_default().to_ascii_uppercase();
    let url = url_of(config, args).map_err(Why::fixed)?;
    let body = body_of(config, args).map_err(Why::fixed)?;
    let mut headers = config.fields("HEADERS");
    if body.is_some() && !headers.iter().any(|(k, _)| k.eq_ignore_ascii_case("content-type")) {
        headers.push(("Content-Type".into(), "application/json".into()));
    }
    let timeout = config.whole("TIMEOUT_MS").unwrap_or(TIMEOUT_MS);
    // files that cannot be read: a later delivery may find them written
    let agent = agent_of(config).map_err(|error| Why { retry: true, ..Why::fixed(error) })?;
    let takes = |status: u16| config.lists("ANSWERS", status).unwrap_or((200..300).contains(&status));
    let answer = http_call(&agent, &method, &url, &headers, body.as_deref(), Duration::from_millis(timeout), trace, &takes)
        .map_err(|Unanswered { connected, why }| {
            let why = match why {
                NoAnswer::TimedOut => Why { retry: true, timed_out: true, ..Why::fixed(format!("timeout after {timeout} ms")) },
                NoAnswer::Network(e) => Why { retry: true, ..Why::fixed(format!("network: {e}")) },
                NoAnswer::Broken(e) => Why::fixed(e),
            };
            Why { left: connected, ..why }
        })?;
    let status = answer.status;
    if !takes(status) {
        return Err(Why {
            error: format!("HTTP {status}{}", refusal(&url, &answer.body)),
            retry: config.lists("RETRY_ON", status).unwrap_or(retried(status)),
            timed_out: false,
            status: Some(status),
            code: None,
            left: true,
        });
    }
    let mut out = Map::new();
    out.insert("status".into(), status.into());
    let content_type = answer.headers.get("content-type").and_then(Value::as_str);
    let (body, bytes) = read(&answer.body, content_type);
    out.insert("body".into(), body);
    if let Some(bytes) = bytes {
        out.insert("base64".into(), bytes);
    }
    out.insert("headers".into(), Value::Object(answer.headers));
    Ok(out)
}

/// Whether a later try may get another answer than `status`, when the service
/// lists none. A 401 and a 407 speak of the credential, which may change. A
/// 403 may be about the one resource asked for.
fn retried(status: u16) -> bool {
    matches!(status, 401 | 407 | 429 | 500..)
}

/// A URL as its declaration writes it: text, and the `{name}`s to fill.
enum Piece<'a> {
    Text(&'a str),
    Name(&'a str),
}

fn pieces(template: &str) -> Result<Vec<Piece<'_>>, String> {
    let mut out = Vec::new();
    let mut rest = template;
    while let Some(open) = rest.find('{') {
        if open > 0 {
            out.push(Piece::Text(&rest[..open]));
        }
        let after = &rest[open + 1..];
        let close = after.find('}').ok_or("a { in its URL is not closed")?;
        out.push(Piece::Name(&after[..close]));
        rest = &after[close + 1..];
    }
    if !rest.is_empty() {
        out.push(Piece::Text(rest));
    }
    Ok(out)
}

/// The `{name}`s of a URL: none of one that is not well written.
pub(super) fn names(template: &str) -> Vec<String> {
    let pieces = pieces(template).unwrap_or_default().into_iter();
    pieces.filter_map(|piece| if let Piece::Name(name) = piece { Some(name.to_string()) } else { None }).collect()
}

/// Whether arguments named `args` fit a service of `driver` whose file writes
/// `literal` for [`takes`], and whose declaration names `settings`.
pub fn fits_declared(driver: &str, literal: &Value, args: &[&str], settings: &[&str]) -> Result<(), String> {
    match (driver, literal) {
        ("sql-rpc", sql) => sql::fits(sql, args, settings),
        (_, Value::String(url)) => fits(url, args, settings),
        _ => Ok(()),
    }
}

/// Whether arguments named `args` fit a service whose URL is `template` and
/// whose declaration names `settings` (ADR-0032, point 1). Each `{name}` of the
/// URL is an argument or a setting, and each argument but `body` fills one, so
/// that a misspelled argument is an error and not a request made without it.
/// No argument has the name of a setting: the settings are the service's own,
/// and a flow does not choose where the service's credentials go.
pub fn fits(template: &str, args: &[&str], settings: &[&str]) -> Result<(), String> {
    let names: Vec<&str> = pieces(template)?
        .into_iter()
        .filter_map(|piece| match piece {
            Piece::Name(name) => Some(name),
            Piece::Text(_) => None,
        })
        .collect();
    if let Some(arg) = args.iter().find(|arg| settings.contains(arg)) {
        return Err(format!("the argument {arg} has the name of a setting of the service"));
    }
    if let Some(arg) = args.iter().find(|arg| **arg != "body" && !names.contains(arg)) {
        return Err(format!("the argument {arg} appears nowhere in its URL"));
    }
    match names.iter().find(|name| !args.contains(name) && !settings.contains(name)) {
        Some(name) => Err(format!("its URL names {{{name}}}, which is no argument and no setting of the service")),
        None => Ok(()),
    }
}

/// The URL with each `{name}` filled: an argument, percent-encoded, or one of
/// the declaration's settings, as written. An argument may not be null, nor
/// make a segment of the path empty, `.` or `..`, which would move the call to
/// another resource of the system.
fn filled(template: &str, args: &Map<String, Value>, config: &Config) -> Result<String, String> {
    let given: Vec<&str> = args.keys().map(String::as_str).collect();
    let settings: Vec<&str> = config.0.keys().map(String::as_str).collect();
    fits(template, &given, &settings)?;
    let mut url = String::with_capacity(template.len() + 16);
    // where each argument went in the URL
    let mut spans: Vec<(&str, usize, usize)> = Vec::new();
    for piece in pieces(template)? {
        match piece {
            Piece::Text(text) => url.push_str(text),
            Piece::Name(name) => match args.get(name) {
                Some(Value::Null) => return Err(format!("the argument {name} is null")),
                Some(value) => {
                    let start = url.len();
                    url.push_str(&urlencode(&text(value)));
                    spans.push((name, start, url.len()));
                }
                None => url.push_str(&config.0.get(name).map(text).unwrap_or_default()),
            },
        }
    }
    // An argument is percent-encoded: no `/`, `?` or `#` comes from one, so the
    // template and the settings say where the path's segments are.
    let path = &url[..url.find(['?', '#']).unwrap_or(url.len())];
    let mut start = 0;
    for segment in path.split('/') {
        let end = start + segment.len();
        if matches!(segment, "" | "." | "..") {
            // the argument that fills most of this segment, empty ones included
            let within = spans.iter().filter(|(_, s, e)| *s <= end && *e >= start);
            if let Some((name, ..)) = within.max_by_key(|(_, s, e)| e - s) {
                return Err(format!(
                    "the argument {name} makes the path segment {segment:?}, which would move the call to another path"
                ));
            }
        }
        start = end + 1;
    }
    Ok(url)
}

/// A value as it goes into a URL: a string as it is, anything else as JSON.
fn text(value: &Value) -> String {
    match value {
        Value::String(s) => s.clone(),
        other => other.to_string(),
    }
}

/// A body as JSON where it reads as JSON, whatever its type says: JSON is UTF-8
/// (RFC 8259). Else as the text, or the JSON, that the `charset` of
/// `content_type` says, where `decode` knows it. Where the bytes are read as
/// neither and are not UTF-8, the text has U+FFFD for what does not fit, and
/// their base64 comes with it (ADR-0054). A byte order mark of UTF-8 at the
/// head is none of the body.
fn read(body: &[u8], content_type: Option<&str>) -> (Value, Option<Value>) {
    let came = body;
    let body = body.strip_prefix(b"\xef\xbb\xbf").unwrap_or(body);
    let json_type = content_type.is_some_and(is_json);
    // under another type, a number that would lose digits is a text
    let json = |text: &[u8]| (json_type || !long_number(text)).then(|| serde_json::from_slice(text).ok()).flatten();
    if let Some(value) = json(body) {
        return (value, None);
    }
    if let Some(charset) = content_type.and_then(charset_of) {
        // bytes that the charset does not have are read as without one
        if let Ok(Ok(text)) = charsets::decode(body, charset, &mut |_| Ok(())) {
            return (json(text.as_bytes()).unwrap_or(Value::String(text)), None);
        }
    }
    match std::str::from_utf8(body) {
        Ok(text) => (Value::String(text.to_string()), None),
        Err(_) => {
            let text = String::from_utf8_lossy(body).into_owned();
            let bytes = base64::Engine::encode(&base64::engine::general_purpose::STANDARD, came);
            // a credential that the system gives back is masked in both
            crate::secrets::derived(&text, &bytes);
            (Value::String(text), Some(Value::String(bytes)))
        }
    }
}

/// A whole number and nothing else, too long for an `i64` and a `u64`: read as
/// JSON, it would not keep all its digits.
fn long_number(text: &[u8]) -> bool {
    // the blanks that JSON leaves out, such as the end of the line
    let text = text.trim_ascii();
    let digits = text.strip_prefix(b"-").unwrap_or(text);
    !digits.is_empty()
        && digits.iter().all(u8::is_ascii_digit)
        && std::str::from_utf8(text).is_ok_and(|t| t.parse::<i64>().is_err() && t.parse::<u64>().is_err())
}

/// The encoding that a `Content-Type` names in its `charset`, when it is one
/// that `decode` knows.
fn charset_of(content_type: &str) -> Option<Charset> {
    charset_said(content_type).and_then(Charset::named)
}

/// The `charset` of a `Content-Type`, as it is written. A `;` between quotes
/// ends no parameter.
fn charset_said(content_type: &str) -> Option<&str> {
    let (mut quoted, mut escaped) = (false, false);
    let ends = |c: char| {
        if std::mem::take(&mut escaped) {
            return false;
        }
        escaped = quoted && c == '\\';
        quoted ^= c == '"';
        c == ';' && !quoted
    };
    content_type.split(ends).skip(1).find_map(|parameter| {
        let (name, value) = parameter.split_once('=')?;
        name.trim().eq_ignore_ascii_case("charset").then(|| value.trim().trim_matches('"'))
    })
}

/// The `charset` that a `Content-Type` names when it is not UTF-8: a text is
/// sent in UTF-8, and under such a type it would not be what the type says.
pub(crate) fn other_than_utf8(content_type: &str) -> Option<&str> {
    charset_said(content_type).filter(|named| !named.eq_ignore_ascii_case("utf-8") && !named.eq_ignore_ascii_case("utf8"))
}

/// `application/json`, or a type that ends with `+json`.
pub(crate) fn is_json(content_type: &str) -> bool {
    let essence = content_type.split(';').next().unwrap_or_default().trim().to_ascii_lowercase();
    essence == "application/json" || essence.ends_with("+json")
}

/// The start of a refused answer's body, for the error: what of the URL could
/// carry a credential is masked wherever the answer echoes it (see
/// [`excerpt`]).
fn refusal(url: &str, body: &[u8]) -> String {
    match excerpt(url, body, 200, &[]).as_str() {
        "" => String::new(),
        text => format!(": {text}"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn config(v: Value) -> Config {
        read_as_declared(v.as_object().cloned().unwrap_or_default()).unwrap()
    }

    /// A declaration's settings as its table reads them, `URL` given when the
    /// row has none, and every name its own.
    fn read_as_declared(mut given: Map<String, Value>) -> Result<Config, String> {
        given.entry("URL").or_insert_with(|| "http://h/".into());
        let own = given.keys().cloned().collect();
        vejas_connector::settings::read("http-rpc", &HTTP_RPC, given, &own)
    }

    #[test]
    fn a_service_holds_unless_it_says_dead_letter() {
        let held = |v: Value| held(&config(v), true).map(|pace| (pace.attempts, pace.delay.as_millis(), pace.max.as_secs(), pace.health.is_some()));
        assert_eq!(held(json!({})), Some((3, 1000, 60, false)));
        assert_eq!(held(json!({"WHEN_DOWN": "dead-letter"})), None);
        assert_eq!(
            held(json!({"WHEN_DOWN": "hold", "BASE_URL": "http://h:1", "HEALTH_URL": "{BASE_URL}/health", "PROBE_MAX_MS": 5000, "ATTEMPTS": 5, "DELAY_MS": 20})),
            Some((5, 20, 5, true))
        );
        // a HEALTH_URL that names no setting is no probe: the run is
        assert_eq!(held(json!({"HEALTH_URL": "{NOPE}/health"})), Some((3, 1000, 60, false)));
        assert!(health(&config(json!({"HEALTH_URL": "{NOPE}/health"})), 1000, true).err().is_some_and(|e| e.contains("{NOPE}")));
        // no request can be made to it
        for url in ["h:1/health", "ftp://h/health", "http://", "{BASE_URL}/health"] {
            let settings = json!({"BASE_URL": "orders.example", "HEALTH_URL": url});
            assert_eq!(health(&config(settings.clone()), 1000, true).err().as_deref(), Some("HEALTH_URL is not an http or https URL"), "{url}");
            // a flow's service holds all the same, with the run itself as its probe
            assert_eq!(held(json!({"HEALTH_URL": url, "BASE_URL": "orders.example"})), Some((3, 1000, 60, false)));
        }
    }

    #[test]
    fn an_answer_is_read_by_its_charset_and_keeps_bytes_that_are_not_utf_8() {
        let as_read = |body: &[u8], content_type: Option<&str>| {
            let (text, base64) = read(body, content_type);
            (text, base64.unwrap_or(Value::Null))
        };
        // UTF-8, as it has always been: JSON, else the text
        for content_type in [None, Some("application/json"), Some("text/plain; charset=utf-8"), Some("text/x; charset=klingon")] {
            assert_eq!(as_read(b"{\"a\": 1}", content_type), (json!({"a": 1}), Value::Null), "{content_type:?}");
            assert_eq!(as_read("<a>é</a>".as_bytes(), content_type), (json!("<a>é</a>"), Value::Null), "{content_type:?}");
        }
        // bytes that are not: their base64 comes with the text
        let lost = String::from_utf8_lossy(b"caf\xe9").into_owned();
        for content_type in [None, Some("text/plain"), Some("text/plain; charset=utf-8"), Some("text/plain; charset=klingon")] {
            assert_eq!(as_read(b"caf\xe9", content_type), (json!(lost), json!("Y2Fm6Q==")), "{content_type:?}");
        }
        for content_type in ["text/xml; charset=ISO-8859-1", "text/csv;header=present; Charset=\"windows-1252\""] {
            assert_eq!(as_read(b"caf\xe9", Some(content_type)), (json!("café"), Value::Null), "{content_type}");
        }
        assert_eq!(as_read(b"{\"a\": \"\xe9\"}", Some("application/json; charset=iso-8859-1")).0, json!({"a": "é"}));
        // JSON that is UTF-8 is JSON whatever its type says
        for content_type in ["application/problem+json; charset=iso-8859-1", "text/plain; charset=ISO-8859-1", "text/x; charset=utf-16"] {
            assert_eq!(as_read("{\"a\": \"é\"}".as_bytes(), Some(content_type)).0, json!({"a": "é"}), "{content_type}");
        }
        // the mark before a text in UTF-8 is none of it
        assert_eq!(as_read(b"\xef\xbb\xbf{\"a\": 1}", Some("application/json; charset=utf-8")).0, json!({"a": 1}));
        assert_eq!(as_read("é".as_bytes(), Some("text/plain; charset=iso-8859-1")).0, json!("Ã©"));
        // a byte that the charset lacks
        assert_eq!(as_read(b"\x81", Some("text/plain; charset=windows-1252")).1, json!("gQ=="));
    }

    /// What a system gives back of a credential is masked in the base64 of its
    /// answer too.
    #[test]
    fn the_base64_of_an_answer_hides_a_credential_as_its_text_does() {
        crate::secrets::hand_out("k7-echoed-secret-value-1");
        let (text, base64) = read(b"caf\xe9: k7-echoed-secret-value-1", None);
        assert_eq!(text, json!("caf\u{fffd}: k7-echoed-secret-value-1"));
        let base64 = base64.unwrap();
        assert!(crate::secrets::handed_out().iter().any(|held| base64 == held.as_str()), "{base64}");
    }

    #[test]
    fn a_charset_is_a_parameter_of_its_own() {
        for (content_type, said) in [
            ("text/csv", None),
            ("text/csv; charset=latin1", Some("latin1")),
            ("text/csv;CHARSET = \"utf-16\" ; header=present", Some("utf-16")),
            ("charset=utf-16", None),
            // between quotes it is the value of another one
            ("text/csv; name=\"a;charset=utf-16\"", None),
            ("text/csv; name=\"a;charset=utf-16\"; charset=latin1", Some("latin1")),
            ("text/csv; name=\"a\\\";charset=utf-16\"; charset=latin1", Some("latin1")),
            ("text/csv; name=\"a\\\\\"; charset=latin1", Some("latin1")),
        ] {
            assert_eq!(charset_said(content_type), said, "{content_type}");
        }
    }

    fn args(v: Value) -> Map<String, Value> {
        v.as_object().cloned().unwrap_or_default()
    }

    #[test]
    fn a_url_takes_its_arguments_encoded_and_its_settings_as_written() {
        let c = config(json!({"BASE_URL": "https://orders.example/v1", "URL": "{BASE_URL}/orders/{id}"}));
        let url = filled("{BASE_URL}/orders/{id}", &args(json!({"id": "A/1 b"})), &c).unwrap();
        assert_eq!(url, "https://orders.example/v1/orders/A%2F1%20b");
        assert_eq!(filled("/n/{n}", &args(json!({"n": 42})), &c).unwrap(), "/n/42");
        // `body` goes in the body, not in the URL.
        assert!(filled("/n/{n}", &args(json!({"n": 1, "body": {"a": 1}})), &c).is_ok());
    }

    #[test]
    fn a_url_refuses_what_it_cannot_fill() {
        let c = config(json!({}));
        let e = filled("/orders/{id}", &args(json!({"id": 1, "idd": 2})), &c).unwrap_err();
        assert_eq!(e, "the argument idd appears nowhere in its URL");
        let e = filled("/orders/{id}", &args(json!({})), &c).unwrap_err();
        assert!(e.contains("{id}") && e.contains("no argument"), "{e}");
        let e = filled("/orders/{id}", &args(json!({"id": null})), &c).unwrap_err();
        assert!(e.contains("id is null"), "{e}");
        assert!(filled("/orders/{id", &args(json!({"id": 1})), &c).unwrap_err().contains("not closed"));
    }

    #[test]
    fn an_argument_moves_the_call_nowhere_else() {
        let c = config(json!({"BASE_URL": "http://orders.example", "HOST": "orders.example"}));
        // a path the system resolves to another resource
        for bad in ["..", ".", ""] {
            let e = filled("{BASE_URL}/customers/{cid}/orders", &args(json!({"cid": bad})), &c).unwrap_err();
            assert!(e.contains("would move the call to another path"), "{bad:?}: {e}");
        }
        assert_eq!(filled("{BASE_URL}/c/{cid}", &args(json!({"cid": "..x"})), &c).unwrap(), "http://orders.example/c/..x");
        // the segment counts, not each value
        let two = |a: &str, b: &str| filled("{BASE_URL}/files/{a}{b}", &args(json!({"a": a, "b": b})), &c);
        assert_eq!(two("x", ".").unwrap(), "http://orders.example/files/x.");
        assert_eq!(two("", "x").unwrap(), "http://orders.example/files/x");
        for (a, b) in [(".", "."), ("", ".."), ("", "")] {
            assert!(two(a, b).unwrap_err().contains("makes the path segment"), "{a:?} {b:?}");
        }
        assert!(two("", "..").unwrap_err().starts_with("the argument b makes the path segment \"..\""));
        // the host and the empty segments of the template are not the flow's
        assert_eq!(filled("{BASE_URL}//c/{cid}", &args(json!({"cid": "1"})), &c).unwrap(), "http://orders.example//c/1");
        // in the query, an empty value or a dot is a value
        assert_eq!(filled("{BASE_URL}/search?q={q}", &args(json!({"q": ""})), &c).unwrap(), "http://orders.example/search?q=");
        // a setting is the service's own, whatever the flow passes
        let e = filled("http://{HOST}/orders/{id}", &args(json!({"id": 1, "HOST": "127.0.0.2"})), &c).unwrap_err();
        assert_eq!(e, "the argument HOST has the name of a setting of the service");
        // what a check reads, from the names alone
        assert!(fits("{BASE_URL}/orders/{id}", &["id", "body"], &["BASE_URL"]).is_ok());
        assert!(fits("{BASE_URL}/orders/{id}", &["idd"], &["BASE_URL"]).unwrap_err().contains("idd appears nowhere"));
        assert!(fits("{BASE_URL}/orders/{id}", &[], &["BASE_URL"]).unwrap_err().contains("{id}"));
    }

    #[test]
    fn a_failure_with_a_status_says_that_its_request_left() {
        let stand = crate::vjs::tool_tests::Stand::new(|_| Some((500, "{}".into())));
        let declared = config(json!({"METHOD": "GET", "URL": stand.url.clone()}));
        let failure = call("s", "http-rpc", &declared, &Map::new(), None).unwrap_err();
        assert_eq!((failure.status, failure.left), (Some(500), true), "{}", failure.error);
    }

    #[test]
    fn a_refused_credential_is_tried_again_and_a_refused_resource_is_not() {
        for status in [401, 407, 429, 500, 503] {
            assert!(retried(status), "{status}");
        }
        for status in [301, 400, 403, 404, 409, 422] {
            assert!(!retried(status), "{status}");
        }
    }

    #[test]
    fn what_a_service_takes_and_retries_is_its_own() {
        let c = config(json!({"ANSWERS": [200, 404], "RETRY_ON": 409}));
        assert_eq!(c.lists("ANSWERS", 404), Some(true));
        assert_eq!(c.lists("ANSWERS", 500), Some(false));
        assert_eq!(c.lists("RETRY_ON", 409), Some(true));
        assert_eq!(config(json!({})).lists("ANSWERS", 200), None);
        let texts = config(json!({"ANSWERS": ["500", 502], "RETRY_ON": "500"}));
        assert_eq!([500, 502, 503].map(|s| texts.lists("ANSWERS", s).unwrap()), [true, true, false]);
        assert_eq!(texts.lists("RETRY_ON", 500), Some(true));
        assert_eq!(read(b"{\"a\":1}", None).0, json!({"a": 1}));
        assert_eq!(read(b"plain", None).0, json!("plain"));
        assert_eq!(refusal("http://h/x", b"  "), "");
        assert_eq!(refusal("http://h/x", b"{\"error\":\"gone\"}"), ": {\"error\":\"gone\"}");
        let url = "http://h/x?key=LIT-K3Y-1234&page=1";
        assert_eq!(refusal(url, b"no key LIT-K3Y-1234 here"), ": no key <masked> here");
    }

    /// What a service gets of a system that answers `answer`, byte for byte.
    fn answered(answer: Vec<u8>) -> Result<Map<String, Value>, Failure> {
        let (url, _) = crate::connectors::served(answer);
        call("s", "http-rpc", &config(json!({"URL": url})), &Map::new(), None)
    }

    #[test]
    fn a_status_that_is_not_taken_refuses_whatever_came_of_its_body() {
        // a body cut short, one that is not the gzip it says, and one over its bound
        let cut = b"HTTP/1.1 504 X\r\nContent-Length: 100\r\nConnection: close\r\n\r\ngateway".to_vec();
        let no_gzip = b"HTTP/1.1 504 X\r\nContent-Encoding: gzip\r\nContent-Length: 7\r\nConnection: close\r\n\r\ngateway".to_vec();
        let mut long = b"HTTP/1.1 504 X\r\nConnection: close\r\n\r\ngateway".to_vec();
        long.resize(long.len() + (9 << 20), b' ');
        for (answer, error) in [(cut, "s: HTTP 504: gateway"), (no_gzip, "s: HTTP 504"), (long, "s: HTTP 504: gateway")] {
            let failure = answered(answer).unwrap_err();
            assert_eq!((failure.status, failure.retry), (Some(504), true), "{}", failure.error);
            assert!(failure.error.starts_with(error), "{}", failure.error);
        }
        // under a status that it takes, such a body is no answer
        let failure = answered(b"HTTP/1.1 200 OK\r\nContent-Length: 100\r\nConnection: close\r\n\r\nhalf".to_vec()).unwrap_err();
        assert_eq!((failure.status, failure.left, failure.retry), (None, true, true), "{}", failure.error);
        let mut long = b"HTTP/1.1 200 OK\r\nConnection: close\r\n\r\n".to_vec();
        long.resize(long.len() + (9 << 20), b' ');
        let failure = answered(long).unwrap_err();
        assert_eq!((failure.status, failure.error.as_str()), (None, "s: its answer is over 8 MiB"));
    }

    #[test]
    fn the_mark_at_the_head_of_a_body_is_none_of_it() {
        let marked = |body: &str| [b"\xef\xbb\xbf", body.as_bytes()].concat();
        for content_type in [None, Some("application/json"), Some("text/plain"), Some("text/csv; charset=utf-8"), Some("text/x; charset=klingon")] {
            assert_eq!(read(&marked("{\"a\": 1}"), content_type), (json!({"a": 1}), None), "{content_type:?}");
            assert_eq!(read(&marked("a;b"), content_type), (json!("a;b"), None), "{content_type:?}");
        }
        assert_eq!(read(&marked("a"), Some("text/plain; charset=iso-8859-1")), (json!("a"), None));
    }

    #[test]
    fn a_whole_number_too_long_to_hold_is_its_text_where_the_type_is_not_json() {
        for long in ["12345678901234567890123", "18446744073709551616", "-9223372036854775809", " 12345678901234567890123\r\n"] {
            for content_type in [None, Some("text/plain"), Some("text/plain; charset=iso-8859-1")] {
                assert_eq!(read(long.as_bytes(), content_type), (json!(long), None), "{long} {content_type:?}");
            }
            for content_type in ["application/json", "application/problem+json; charset=utf-8"] {
                assert!(read(long.as_bytes(), Some(content_type)).0.is_number(), "{long} {content_type}");
            }
        }
        let utf_16: Vec<u8> = "12345678901234567890123".encode_utf16().flat_map(u16::to_le_bytes).collect();
        assert_eq!(read(&utf_16, Some("text/plain; charset=utf-16le")).0, json!("12345678901234567890123"));
        // all else that reads as JSON is read as JSON
        for json in ["18446744073709551615", "-9223372036854775808", "-0", "1.5", "1e30", "123456789012345678901.5", "[12345678901234567890123]"] {
            assert_eq!(read(json.as_bytes(), Some("text/plain")).0, serde_json::from_str::<Value>(json).unwrap(), "{json}");
        }
    }
}
