//! Who may do what: tokens, agents' limits and gates.

use super::*;
use serde_json::value::RawValue;

use crate::jwt::{Claims, Why};
use crate::members::Members;
use crate::refusals::Refusals;
use crate::tokens::{Judged, Source, Tokens};

/// The actor to attribute a mutation to in the audit trail (ADR-0030): the
/// `X-Vejas-Actor` header, on a request that also carries `VEJAS_TOKEN`, the
/// credential the auth proxy holds; the proxy sets the header to the user it
/// authenticated. Without that credential, the channel alone, `default`: a
/// name anyone could send is not recorded as who decided (ADR-0045 point 6).
pub(crate) fn header_actor(request: &tiny_http::Request, default: &str) -> String {
    let named = request.headers().iter().find(|h| h.field.equiv("x-vejas-actor")).map(|h| h.value.as_str());
    let vouched = write_token().is_some_and(|tok| bearer_authorized(request, &tok));
    actor_of(named, vouched, default)
}

/// The actor `header_actor` records: the name sent, trimmed, on a request
/// the auth proxy's credential `vouched` for, and at most 128 bytes.
pub(crate) fn actor_of(named: Option<&str>, vouched: bool, default: &str) -> String {
    named
        .filter(|_| vouched)
        .map(str::trim)
        .filter(|s| !s.is_empty() && s.len() <= 128)
        .map_or_else(|| default.to_string(), str::to_string)
}

/// Constant-time string comparison for credentials — no early return on the first
/// differing byte, so a token/approval-token check leaks no timing side-channel
/// (ADR-0029 R7). Length mismatch folds into the accumulator, not a short-circuit.
pub(crate) fn ct_eq(a: &str, b: &str) -> bool {
    ct_eq_bytes(a.as_bytes(), b.as_bytes())
}

/// The same on bytes: a webhook's signature against the tag it should be.
pub(crate) fn ct_eq_bytes(a: &[u8], b: &[u8]) -> bool {
    let mut diff = (a.len() ^ b.len()) as u64;
    let n = a.len().max(b.len());
    for i in 0..n {
        let (x, y) = (a.get(i).copied().unwrap_or(0), b.get(i).copied().unwrap_or(0));
        diff |= (x ^ y) as u64;
    }
    diff == 0
}

/// The human's approval credential (ADR-0024), distinct from `VEJAS_TOKEN` and
/// from the agent's own: approve and reject take it, so the agent that
/// proposes never approves.
pub(crate) fn approval_token() -> Option<String> {
    env::var("VEJAS_APPROVAL_TOKEN").ok().filter(|t| !t.is_empty())
}

/// The agent's own credential (ADR-0045 point 7): `Authorization: Bearer` on
/// `/mcp`, and on no other route. In governed mode `/mcp` takes no other.
pub(crate) fn agent_token() -> Option<String> {
    env::var("VEJAS_AGENT_TOKEN").ok().filter(|t| !t.is_empty())
}

/// Why the runtime does not start with the agent's credential it was given,
/// None when it does (ADR-0045 point 7). It must differ from the two others,
/// in every mode: equal to `VEJAS_TOKEN`, the agent would hold every write;
/// equal to the approval token, it would approve its own proposals.
pub(crate) fn agent_token_refusal(agent: Option<&str>, write: Option<&str>, approval: Option<&str>) -> Option<&'static str> {
    let agent = agent?;
    let Some(write) = write else {
        return Some(
            "VEJAS_AGENT_TOKEN is set and VEJAS_TOKEN is not: refusing to start. Without \
             VEJAS_TOKEN every route that writes is open, to the agent as to anyone, and its \
             credential confines nothing. Set VEJAS_TOKEN too, to another value, and restart \
             (ADR-0045).",
        );
    };
    if ct_eq(agent, write) {
        return Some(
            "VEJAS_AGENT_TOKEN and VEJAS_TOKEN are equal: refusing to start. The agent's \
             credential opens /mcp and nothing else, and VEJAS_TOKEN opens every write: with \
             one value, the agent holds both (ADR-0045). Give them different values and restart.",
        );
    }
    if approval.is_some_and(|a| ct_eq(agent, a)) {
        return Some(
            "VEJAS_AGENT_TOKEN and VEJAS_APPROVAL_TOKEN are equal: refusing to start. With one \
             value the agent would approve its own proposals (ADR-0024). Give them different \
             values and restart.",
        );
    }
    None
}

/// What governed mode says when `/mcp` has no credential to take: at start, and
/// to each request (ADR-0045 point 7).
pub(crate) const MCP_CLOSED: &str = "/mcp is closed: in governed mode it takes the agent's own credential \
    only, VEJAS_AGENT_TOKEN, and it is not set. Set it, different from VEJAS_TOKEN and \
    VEJAS_APPROVAL_TOKEN, and restart (ADR-0045).";

/// What a route other than `/mcp` answers the agent's credential.
pub(crate) const AGENT_ONLY_MCP: &str = "refused: the agent's credential (VEJAS_AGENT_TOKEN) opens /mcp and \
    nothing else (ADR-0045)";

/// What became of a call on the agent's credential (ADR-0045 point 7): each
/// one leaves a line in the log and counts in `vejas_agent_calls_total`, by
/// the label `metrics::AGENT_OUTCOMES` gives it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum AgentOutcome {
    /// Served: what the call answered, an error included.
    Served,
    /// Refused by the door: a tool governed mode does not serve, or a name
    /// it cannot take.
    Door,
    /// Refused past the agent's rate, `VEJAS_AGENT_RATE`.
    Rate,
    /// A batch past its bound, refused whole.
    Batch,
    /// A route other than `/mcp`, which the agent's credential does not open.
    Closed,
    /// Every request slot the agent may hold was taken, or every place of a
    /// canary (`VEJAS_CANARIES`).
    Slots,
    /// Served, and a bound stopped it: its code past its size or its depth,
    /// a run past its budget, or the call past its steps.
    Budget,
}

impl AgentOutcome {
    pub(crate) fn label(self) -> &'static str {
        metrics::AGENT_OUTCOMES[self as usize]
    }

    /// Whether the rate leaves this outcome unbounded: a call past the rate
    /// or a request refused before any call is counted.
    pub(crate) fn past_the_rate(self) -> bool {
        matches!(self, AgentOutcome::Rate | AgentOutcome::Batch | AgentOutcome::Closed | AgentOutcome::Slots)
    }
}

/// The lines a minute that each outcome the rate does not bound writes: past
/// them, its calls are counted and not written, and one line says so.
pub(crate) const AGENT_LINES_A_MINUTE: u32 = 20;

/// For each outcome, when its minute started and the lines written in it.
pub(crate) static AGENT_LINES: Mutex<[(Option<Instant>, u32); 7]> = Mutex::new([(None, 0); 7]);

/// The place of a line in its outcome's minute, which starts again a minute
/// after it started.
pub(crate) fn in_its_minute(minute: &mut (Option<Instant>, u32), now: Instant) -> u32 {
    let (since, n) = minute;
    if since.is_none_or(|at| now.duration_since(at) >= Duration::from_secs(60)) {
        *since = Some(now);
        *n = 0;
    }
    *n = n.saturating_add(1);
    *n
}

/// What the agent's text names in a log line: 100 characters at most, and
/// any outside printable ASCII escaped, so that no line it writes is two.
pub(crate) fn agent_named(text: &str) -> String {
    let mut named: String = text
        .chars()
        .take(100)
        .map(|c| if c == ' ' || c.is_ascii_graphic() { c.to_string() } else { c.escape_unicode().to_string() })
        .collect();
    if text.chars().nth(100).is_some() {
        named.push_str("...");
    }
    named
}

/// The trace of a call or a request on the agent's credential: `what` it
/// was, the tool, the method or the route, and never an argument; and its
/// outcome. A line in the log, and a count in `vejas_agent_calls_total`.
pub(crate) fn agent_trace(what: &str, outcome: AgentOutcome) {
    metrics::inc_agent_call(outcome.label());
    let line = match outcome {
        AgentOutcome::Served => format!("[vejas] agent {}: served", agent_named(what)),
        AgentOutcome::Budget => format!("[vejas] agent {}: served (budget)", agent_named(what)),
        refused => format!("[vejas] agent {}: refused ({})", agent_named(what), refused.label()),
    };
    if !outcome.past_the_rate() {
        eprintln!("{line}");
        return;
    }
    let written = {
        let mut lines = AGENT_LINES.lock().unwrap_or_else(|e| e.into_inner());
        in_its_minute(&mut lines[outcome as usize], Instant::now())
    };
    if written <= AGENT_LINES_A_MINUTE {
        eprintln!("{line}");
    } else if written == AGENT_LINES_A_MINUTE + 1 {
        eprintln!(
            "[vejas] agent: more than {AGENT_LINES_A_MINUTE} refusals ({}) in a minute: the next \
             ones this minute are counted in vejas_agent_calls_total, and not written",
            outcome.label()
        );
    }
}

/// Who `/mcp` serves a request for (ADR-0045 point 7).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum McpCaller {
    /// The agent's own credential: each call counts against its rate.
    Agent,
    /// `VEJAS_TOKEN`, outside governed mode.
    Operator,
    /// No credential is set, outside governed mode: an open runtime.
    Open,
}

/// Whom `/mcp` serves a request for, or the status and the reason it refuses
/// it with. `presents(token)` says whether the request carries
/// `Authorization: Bearer <token>`. In governed mode only the agent's
/// credential opens it, and without one it is closed. Outside, it takes
/// `VEJAS_TOKEN` or the agent's credential, and is open when neither is set.
pub(crate) fn mcp_door(
    governed: bool,
    agent: Option<&str>,
    write: Option<&str>,
    presents: impl Fn(&str) -> bool,
) -> Result<McpCaller, (u16, String)> {
    if agent.is_some_and(&presents) {
        return Ok(McpCaller::Agent);
    }
    let unauthorized = |what: &str| (401, format!("unauthorized: send {what} as a bearer token in the Authorization header"));
    if governed {
        return Err(match agent {
            None => (403, MCP_CLOSED.into()),
            Some(_) if write.is_some_and(&presents) => (
                403,
                "refused: in governed mode /mcp takes the agent's own credential, \
                 VEJAS_AGENT_TOKEN, and not VEJAS_TOKEN (ADR-0045)"
                    .into(),
            ),
            Some(_) => unauthorized("VEJAS_AGENT_TOKEN"),
        });
    }
    if write.is_some_and(&presents) {
        return Ok(McpCaller::Operator);
    }
    match (agent, write) {
        (None, None) => Ok(McpCaller::Open),
        (Some(_), None) => Err(unauthorized("VEJAS_AGENT_TOKEN")),
        (None, Some(_)) => Err(unauthorized("VEJAS_TOKEN")),
        (Some(_), Some(_)) => Err(unauthorized("VEJAS_AGENT_TOKEN> or <VEJAS_TOKEN")),
    }
}

/// The calls the agent's credential may make in any minute when
/// `VEJAS_AGENT_RATE` is not set, and the most it may be set to.
pub(crate) const AGENT_RATE_DEFAULT: usize = 60;
pub(crate) const AGENT_RATE_MAX: usize = 10_000;

/// `VEJAS_AGENT_RATE`, as the runtime reads it: a whole number from 1 to
/// `AGENT_RATE_MAX`, or no value for the default. Any other value stops the
/// start, named.
pub(crate) fn agent_rate(value: Option<&str>) -> Result<usize, String> {
    match value {
        None | Some("") => Ok(AGENT_RATE_DEFAULT),
        Some(v) => v
            .parse::<usize>()
            .ok()
            .filter(|n| v.bytes().all(|b| b.is_ascii_digit()) && (1..=AGENT_RATE_MAX).contains(n))
            .ok_or_else(|| {
                format!(
                    "VEJAS_AGENT_RATE is {v:?}: it takes the calls the agent's credential may make \
                     in a minute, a whole number from 1 to {AGENT_RATE_MAX}, or no value for \
                     {AGENT_RATE_DEFAULT}. Refusing to start."
                )
            }),
    }
}

/// `VEJAS_AGENT_RATE` from the environment; one that is not text is refused.
pub(crate) fn agent_rate_set() -> Result<usize, String> {
    match env::var("VEJAS_AGENT_RATE") {
        Ok(v) => agent_rate(Some(&v)),
        Err(env::VarError::NotPresent) => agent_rate(None),
        Err(env::VarError::NotUnicode(_)) => {
            Err("VEJAS_AGENT_RATE is not text: it takes a whole number. Refusing to start.".into())
        }
    }
}

/// The requests the agent's credential may hold in flight when
/// `VEJAS_AGENT_INFLIGHT` is not set. A call may hold the memory of the two
/// runs it makes of an event and the results it shows (`budget::MEMORY`,
/// `budget::SHOWN`), so each call in flight counts (the review of ADR-0045
/// point 7).
pub(crate) const AGENT_INFLIGHT_DEFAULT: usize = 2;

/// `VEJAS_AGENT_INFLIGHT`, as the runtime reads it: a whole number from 1 to
/// the request slots, `slots` (`VEJAS_HTTP_MAX_INFLIGHT`), or no value for
/// the default. Any other value stops the start, named.
pub(crate) fn agent_inflight(value: Option<&str>, slots: usize) -> Result<usize, String> {
    match value {
        None | Some("") => Ok(AGENT_INFLIGHT_DEFAULT),
        Some(v) => v
            .parse::<usize>()
            .ok()
            .filter(|n| v.bytes().all(|b| b.is_ascii_digit()) && (1..=slots).contains(n))
            .ok_or_else(|| {
                format!(
                    "VEJAS_AGENT_INFLIGHT is {v:?}: it takes the requests the agent's credential \
                     may hold in flight, a whole number from 1 to {slots}, the request slots \
                     (VEJAS_HTTP_MAX_INFLIGHT), or no value for {AGENT_INFLIGHT_DEFAULT}. \
                     Refusing to start."
                )
            }),
    }
}

/// `VEJAS_AGENT_INFLIGHT` from the environment, for `slots` request slots;
/// one that is not text is refused.
pub(crate) fn agent_inflight_set(slots: usize) -> Result<usize, String> {
    match env::var("VEJAS_AGENT_INFLIGHT") {
        Ok(v) => agent_inflight(Some(&v), slots),
        Err(env::VarError::NotPresent) => agent_inflight(None, slots),
        Err(env::VarError::NotUnicode(_)) => {
            Err("VEJAS_AGENT_INFLIGHT is not text: it takes a whole number. Refusing to start.".into())
        }
    }
}

/// The calls the agent's credential made in the last minute, oldest first.
pub(crate) static AGENT_CALLS: Mutex<VecDeque<Instant>> = Mutex::new(VecDeque::new());

/// Take one call of the agent's credential at `now` when the calls of the
/// minute before it are fewer than `rate`; otherwise how long until one of
/// them is a minute old. A call past the rate is refused, never queued
/// (ADR-0045 point 7).
pub(crate) fn agent_call(calls: &mut VecDeque<Instant>, rate: usize, now: Instant) -> Result<(), Duration> {
    const MINUTE: Duration = Duration::from_secs(60);
    while calls.front().is_some_and(|t| now.saturating_duration_since(*t) >= MINUTE) {
        calls.pop_front();
    }
    if calls.len() >= rate {
        let oldest = calls.front().copied().unwrap_or(now);
        return Err(MINUTE.saturating_sub(now.saturating_duration_since(oldest)));
    }
    calls.push_back(now);
    Ok(())
}

/// The optional write credential. When set (and non-empty), the mutating surface
/// requires `Authorization: Bearer <it>`; None = writes are open (dev default).
/// Where the panel, the API and `/mcp` listen unless `VEJAS_HTTP_ADDR` says otherwise.
/// Loopback, because this port writes flows and runs commands and has no token until
/// one is set. The image sets `0.0.0.0:8686`: inside a container, publishing the port
/// is the deliberate act.
pub(crate) const DEFAULT_HTTP_ADDR: &str = "127.0.0.1:8686";

/// Whether `addr` takes connections from anywhere but this machine. An address that
/// does not resolve answers yes: all this feeds is a warning.
pub(crate) fn beyond_loopback(addr: &str) -> bool {
    use std::net::ToSocketAddrs;
    match addr.to_socket_addrs() {
        Ok(mut resolved) => resolved.any(|s| !s.ip().is_loopback()),
        Err(_) => true,
    }
}

pub(crate) fn write_token() -> Option<String> {
    env::var("VEJAS_TOKEN").ok().filter(|t| !t.is_empty())
}

/// The credential that opens reads and nothing else (ADR-0048). Set, every
/// read but the open ones asks for one; None = reads are open.
pub(crate) fn read_token() -> Option<String> {
    env::var("VEJAS_READ_TOKEN").ok().filter(|t| !t.is_empty())
}

/// Why the runtime does not start with the read token it was given, None when
/// it does (ADR-0048).
pub(crate) fn read_token_refusal(
    read: Option<&str>,
    write: Option<&str>,
    approval: Option<&str>,
    agent: Option<&str>,
    public: bool,
) -> Option<&'static str> {
    let read = read?;
    if public {
        return Some(
            "VEJAS_READ_TOKEN is set and the public mode is on: refusing to start. A public \
             runtime's reads are for everybody (ADR-0041). Leave one of them out and restart \
             (ADR-0048).",
        );
    }
    let Some(write) = write else {
        return Some(
            "VEJAS_READ_TOKEN is set and VEJAS_TOKEN is not: refusing to start. Without \
             VEJAS_TOKEN every route that writes is open to whatever reaches the port. Set \
             VEJAS_TOKEN too, to another value, and restart (ADR-0048).",
        );
    };
    if ct_eq(read, write) {
        return Some(
            "VEJAS_READ_TOKEN and VEJAS_TOKEN are equal: refusing to start. With one value, \
             whoever reads also writes. Give them different values and restart (ADR-0048).",
        );
    }
    if approval.is_some_and(|a| ct_eq(read, a)) {
        return Some(
            "VEJAS_READ_TOKEN and VEJAS_APPROVAL_TOKEN are equal: refusing to start. With one \
             value, whoever reads also approves. Give them different values and restart \
             (ADR-0048).",
        );
    }
    if agent.is_some_and(|a| ct_eq(read, a)) {
        return Some(
            "VEJAS_READ_TOKEN and VEJAS_AGENT_TOKEN are equal: refusing to start. The agent's \
             credential opens /mcp and nothing else. Give them different values and restart \
             (ADR-0048).",
        );
    }
    None
}

/// The reads that ask for no credential: an orchestrator's probe, and the
/// panel's page, which holds nothing of the workspace. Every other path is
/// closed, one that does not exist too.
const OPEN_READS: [&str; 4] = ["/healthz", "/readyz", "/", "/panel"];

/// Is the read of `path` refused (ADR-0048)? `presents(token)` says whether the
/// request carries `Authorization: Bearer <token>`, `approves` whether it
/// carries the approval token: who writes or approves may read.
pub(crate) fn read_refused(
    path: &str,
    read: Option<&str>,
    write: Option<&str>,
    presents: impl Fn(&str) -> bool,
    approves: bool,
) -> bool {
    let Some(read) = read else { return false };
    !(OPEN_READS.contains(&path) || approves || presents(read) || write.is_some_and(&presents))
}

/// What a read without its credential is answered, with `READ_CHALLENGE`.
pub(crate) const READS_CLOSED: &str = "unauthorized: this runtime's reads take a credential: send \
    VEJAS_READ_TOKEN as a bearer token in the Authorization header (ADR-0048)";

/// The `WWW-Authenticate` of that answer: the panel tells it from the queue's
/// by its realm.
pub(crate) const READ_CHALLENGE: &str = "Bearer realm=\"vejas-reads\"";

/// Does the request carry the human approval credential? Constant-time.
pub(crate) fn approval_authorized(request: &tiny_http::Request) -> bool {
    approval_token().is_some_and(|tok| {
        request
            .headers()
            .iter()
            .any(|h| h.field.equiv("x-approval-token") && ct_eq(h.value.as_str(), &tok))
    })
}

/// The doors that belong to the human, not to the agent: deciding a proposal,
/// replaying or discarding dead letters, releasing a held message and probing a
/// system. The panel holds the approval token, and need not hold `VEJAS_TOKEN`,
/// so on these routes a valid approval token answers the write gate too.
/// Otherwise a deployment with both tokens set, the posture governed mode
/// requires, leaves the human unable to approve from the panel.
pub(crate) fn is_human_route(path: &str) -> bool {
    matches!(path, "/dlq/replay" | "/dlq/purge" | "/hold/release" | "/hold/probe" | "/connectors/test" | "/units/start")
        || (path.starts_with("/proposals/")
            && (path.ends_with("/approve") || path.ends_with("/reject")))
}

/// May the request read the proposal queue in governed mode (ADR-0045 point
/// 8)? With `VEJAS_TOKEN`, the operator's credential, or the approval token,
/// the person's. The agent reads it with `vejas_proposals`.
pub(crate) fn queue_reader(request: &tiny_http::Request) -> bool {
    let presents = |token: &str| bearer_authorized(request, token);
    queue_opens(write_token().as_deref(), presents, approval_authorized(request))
}

/// `queue_reader` on what the request carries, as `read_refused` takes it.
pub(crate) fn queue_opens(write: Option<&str>, presents: impl Fn(&str) -> bool, approves: bool) -> bool {
    approves || write.is_some_and(presents)
}

/// What `GET /proposals` answers without a credential in governed mode.
pub(crate) const QUEUE_CLOSED: &str = "unauthorized: in governed mode the proposal queue is read with \
    VEJAS_TOKEN, sent as a bearer token, or the approval token, sent in X-Approval-Token (ADR-0045)";

/// Does the request carry a valid `Authorization: Bearer <token>`? The token
/// is compared in constant time; the scheme's name is read whatever its case
/// (RFC 9110, 11.1).
pub(crate) fn bearer_authorized(request: &tiny_http::Request, token: &str) -> bool {
    bearers(request).any(|t| ct_eq(t, token))
}

/// The tokens of the request's `Authorization: Bearer` headers.
fn bearers(request: &tiny_http::Request) -> impl Iterator<Item = &str> {
    request.headers().iter().filter(|h| h.field.equiv("authorization")).filter_map(|h| {
        let (scheme, token) = h.value.as_str().split_once(' ')?;
        scheme.eq_ignore_ascii_case("bearer").then_some(token)
    })
}

/// GET/HEAD are reads (left open by the write gate); every other verb is a
/// mutation. The one exception — a read-method /api flow that emits — is a bus
/// write and is gated in the /api branch, not here (Finding A: gate on "writes",
/// not on the POST verb; `api "DELETE /x"` and an emitting `api "GET /x"` mutate).
pub(crate) fn is_read_method(m: &tiny_http::Method) -> bool {
    matches!(m, tiny_http::Method::Get | tiny_http::Method::Head)
}

pub(crate) const DLQ_HUMAN_ACT: &str = "approval required: replaying or discarding dead letters is a human \
    action in governed mode: the panel, or X-Approval-Token (ADR-0024)";

/// Replaying or discarding dead letters in governed mode. No proposal carries
/// them, so they sit on the human credential:
/// a replay re-runs side effects, and a purge destroys what the agent would be
/// judged on. A dead letter is also untrusted content the agent reads, so these
/// are the last things it should be able to reach.
pub(crate) fn dlq_agent_gate() -> Result<(), String> {
    if require_approval() {
        Err(DLQ_HUMAN_ACT.into())
    } else {
        Ok(())
    }
}

/// The same rule on the HTTP door, where the human can present the credential.
pub(crate) fn dlq_http_gate(request: &tiny_http::Request) -> Result<(), (u16, String)> {
    if !require_approval() || approval_authorized(request) {
        return Ok(());
    }
    if request.headers().iter().any(|h| h.field.equiv("x-approval-token")) {
        return Err((401, "unauthorized: X-Approval-Token required".into()));
    }
    Err((409, DLQ_HUMAN_ACT.into()))
}

pub(crate) const HOLD_HUMAN_ACT: &str = "approval required: releasing a held message or probing its system \
    is a human action in governed mode: the panel, or X-Approval-Token (ADR-0024, ADR-0040)";

/// Releasing a held message, or probing now (ADR-0040, point 5): human acts in
/// governed mode, as a DLQ replay is.
pub(crate) fn hold_http_gate(request: &tiny_http::Request) -> Result<(), (u16, String)> {
    human_http_gate(request, HOLD_HUMAN_ACT)
}

pub(crate) const PROBE_HUMAN_ACT: &str = "approval required: testing a connector reaches its system, and a \
    probe can act there (an http-out probe POSTs its TEST_BODY, an exec probe runs its CMD): a \
    human action in governed mode: the panel, or X-Approval-Token (ADR-0024)";

/// Testing a connector (`POST /connectors/test`): its probe reaches the
/// system, as probing a held message does, so it is a human act in governed
/// mode too.
pub(crate) fn probe_http_gate(request: &tiny_http::Request) -> Result<(), (u16, String)> {
    human_http_gate(request, PROBE_HUMAN_ACT)
}

/// A door that is the human's in governed mode: open outside it, and in it
/// only to the approval credential. A wrong credential is 401, none is 409
/// with `why`.
pub(crate) fn human_http_gate(request: &tiny_http::Request, why: &str) -> Result<(), (u16, String)> {
    if !require_approval() || approval_authorized(request) {
        return Ok(());
    }
    if request.headers().iter().any(|h| h.field.equiv("x-approval-token")) {
        return Err((401, "unauthorized: X-Approval-Token required".into()));
    }
    Err((409, why.into()))
}

/// Release the message a flow or a sink holds, or have it probe now (ADR-0040,
/// point 5), recorded in the audit with who asked. The act is answered once
/// the unit took it: a hold that ended meanwhile, or a unit that holds nothing
/// here, answers 409 (in a cluster another instance may hold it), and nothing
/// is recorded. An act the audit could not record is answered 500, as taken.
pub(crate) fn hold_act(registry: &Registry, unit: Option<&str>, release: bool, actor: &str) -> Result<Value, (u16, String)> {
    let unit = unit.ok_or((400, "give the unit: {\"unit\": \"name\"}".to_string()))?;
    let handle = registry.lock().unwrap_or_else(std::sync::PoisonError::into_inner).get(unit).cloned().ok_or((404, format!("no unit {unit}")))?;
    let holds_nothing = || (409, format!("{unit} holds no message on this instance"));
    // a detect unit holds on the bus alone: its alerts wait until it stores
    // them, or a stop makes each a dead letter
    if release && handle.spec.kind == Kind::Detect {
        return Err((409, format!("{unit} is a detect unit: its alerts wait until the bus stores them, and a stop makes each a dead letter")));
    }
    let generation_now = || handle.state.lock().unwrap_or_else(std::sync::PoisonError::into_inner).hold.as_ref().and_then(|h| h["generation"].as_u64());
    let Some(hold) = handle.state.lock().unwrap_or_else(std::sync::PoisonError::into_inner).hold.clone() else {
        return Err(holds_nothing());
    };
    let generation = hold["generation"].as_u64().unwrap_or(0);
    let kind = if release { "hold-release" } else { "hold-probe" };
    let ask = if release { &handle.acts.release } else { &handle.acts.probe_now };
    let Some(word) = ask.of(generation) else {
        return Err((409, format!("a {kind} of {unit} is asked already, and not taken yet")));
    };
    // The unit takes it between two probes: a run, a delivery or a probe
    // under way finishes first, a call each within its TIMEOUT_MS.
    let until = Instant::now() + Duration::from_secs(60);
    while !ask.took(word) {
        let ended = generation_now() != Some(generation);
        if ended || Instant::now() >= until {
            if ask.withdraw(word) {
                return Err(if ended {
                    holds_nothing()
                } else {
                    (503, format!("{unit} did not take the {kind} within a minute; ask again"))
                });
            }
            // taken as we gave up: `took` says so next
            continue;
        }
        thread::sleep(Duration::from_millis(20));
    }
    let record = json!({
        "ts": now_secs(), "actor": actor, "kind": kind, "unit": unit,
        "service": hold["service"], "subject": hold["subject"],
    });
    let url = vejas_connector::bus_url!();
    let audited = bus::connect(&url).and_then(|nc| connectors::to_audit(&nc.jetstream(), unit, &record));
    if let Err(e) = audited {
        eprintln!("[vejas] {kind}: audit not written: {e}");
        return Err((500, format!("{kind} of {unit} taken, but the audit did not record it: {e}")));
    }
    Ok(json!({"ok": true, "unit": unit, "flow": unit, "action": if release { "release" } else { "probe" }, "hold": hold}))
}

/// Governed-change mode (ADR-0024): when `VEJAS_REQUIRE_APPROVAL=1`, a direct
/// mutation is refused — the caller submits a proposal a human approves instead.
/// Gates EVERY mutating path (MCP tools AND raw HTTP), not just the MCP door: an
/// agent with HTTP access would otherwise walk through the other one.
/// Governed mode (ADR-0024). A value `flag` refuses stops the start, so here
/// it is only ever 1, true, 0, false or unset.
pub(crate) fn require_approval() -> bool {
    vejas_connector::lease::flag("VEJAS_REQUIRE_APPROVAL").unwrap_or(false)
}
pub(crate) const APPROVAL_REQUIRED: &str = "approval required: submit a proposal (the vejas_propose tool) — \
     a human approves it, see ADR-0024";

/// What a governed door that writes or proposes says of an environment's
/// file: no proposal takes one.
pub(crate) const ENVIRONMENT_CHANGES: &str =
    "an environment's file is changed where the project is deployed, and read at the next reload";

pub(crate) fn approval_gate() -> Result<(), String> {
    if require_approval() {
        Err(APPROVAL_REQUIRED.into())
    } else {
        Ok(())
    }
}

/// Why governed mode does not start, if it does not (ADR-0024). Without
/// `VEJAS_TOKEN` the business API (`/api`) and every write take no credential
/// at all, so whoever reaches the port, the agent included, acts through
/// `/api` with nothing in hand. The approval token is the human's: equal to
/// `VEJAS_TOKEN`, whoever deploys also approves. The agent holds a third
/// credential, `VEJAS_AGENT_TOKEN`, which `agent_token_refusal` checks.
pub(crate) fn governed_start_refusal(write: Option<&str>, approval: Option<&str>) -> Option<&'static str> {
    match (write, approval) {
        (_, None) => Some(
            "VEJAS_REQUIRE_APPROVAL is set but VEJAS_APPROVAL_TOKEN is not: refusing to start. \
             The human approves with a credential of their own (ADR-0024). Set \
             VEJAS_APPROVAL_TOKEN, different from VEJAS_TOKEN, and restart.",
        ),
        (None, _) => Some(
            "VEJAS_REQUIRE_APPROVAL is set but VEJAS_TOKEN is not: refusing to start. Without \
             it the business API (/api) and every write take no credential, so whoever reaches \
             this port, an agent included, acts through /api with no approval (ADR-0024). Set \
             VEJAS_TOKEN, different from VEJAS_APPROVAL_TOKEN, and restart.",
        ),
        (Some(write), Some(approval)) if ct_eq(write, approval) => Some(
            "VEJAS_REQUIRE_APPROVAL is set but VEJAS_TOKEN and VEJAS_APPROVAL_TOKEN are equal: \
             refusing to start. With one value, whoever holds VEJAS_TOKEN would approve \
             proposals (ADR-0024). Give them different values and restart.",
        ),
        _ => None,
    }
}

/// What governed mode does with each built-in MCP tool (ADR-0024). The
/// agent's door is this list: a tool that reads the runtime's state or runs in
/// shadow is served; a change is refused, to be proposed instead; a human act
/// waits for the approval credential; a tool that reaches a system and can act
/// there is refused. A built-in tool the list does not name is refused too, so
/// the list fails closed, and `the_governed_list_classifies_every_builtin_tool`
/// fails on a tool `builtin_tools` lists and this does not. A tool a flow
/// declares (`flow_…`) is not built in: it runs in shadow, a dry run.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum AgentDoor {
    /// Reads the runtime's own state, or runs in shadow: served.
    Serves,
    /// A change a proposal makes: refused, and proposed instead
    /// (`approval_gate`).
    Proposes,
    /// A change no proposal makes: refused, and the reason says who makes it
    /// and where, a human in the repository or in the secret store.
    HumanChanges(&'static str),
    /// A human act, on the approval credential (`dlq_agent_gate`).
    HumanAct,
    /// Reaches a system and can act there, or changes what runs: refused,
    /// with why.
    Refused(&'static str),
}

pub(crate) const AGENT_DOOR: &[(&str, AgentDoor)] = &[
    ("vejas_topology", AgentDoor::Serves),
    ("vejas_graph", AgentDoor::Serves),
    ("vejas_surface", AgentDoor::Serves),
    ("vejas_language", AgentDoor::Serves),
    ("vejas_vpl_check", AgentDoor::Serves),
    ("vejas_read", AgentDoor::Serves),
    ("vejas_events", AgentDoor::Serves),
    ("vejas_time_travel", AgentDoor::Serves),
    ("vejas_canary_start", AgentDoor::Serves),
    ("vejas_canary_status", AgentDoor::Serves),
    ("vejas_canary_stop", AgentDoor::Serves),
    ("vejas_propose", AgentDoor::Serves),
    ("vejas_proposals", AgentDoor::Serves),
    ("vejas_replay_literal", AgentDoor::Serves),
    ("vejas_preview", AgentDoor::Serves),
    ("vejas_run_flow", AgentDoor::Serves),
    ("vejas_drivers", AgentDoor::Serves),
    ("vejas_secrets", AgentDoor::Serves),
    ("vejas_trace", AgentDoor::Serves),
    ("vejas_dlq", AgentDoor::Serves),
    ("sap_list", AgentDoor::Serves),
    ("sap_describe", AgentDoor::Serves),
    ("vejas_set_literal", AgentDoor::Proposes),
    ("vejas_rollback_literal", AgentDoor::Proposes),
    (
        "vejas_write_flow",
        AgentDoor::HumanChanges(
            "a change to a flow's file that exists, or outside a cluster a service's, is \
             proposed whole (vejas_propose, kind version) and a human approves it. No proposal \
             writes a new file, a connector's manifest or a fixture: a human changes it in the \
             repository and deploys it. An environment's file is changed where the project is \
             deployed, and read at the next reload.",
        ),
    ),
    (
        "vejas_new_flow",
        AgentDoor::HumanChanges(
            "a new flow is a new file, and no proposal adds a file: a human adds it in the \
             repository and deploys it. A change to a flow that exists is proposed \
             (vejas_propose).",
        ),
    ),
    (
        "vejas_new_connector",
        AgentDoor::HumanChanges(
            "a connector is a new file that declares a driver, and no proposal adds a file or \
             takes one that declares a driver: a human adds it in the repository and deploys it.",
        ),
    ),
    (
        "vejas_provision",
        AgentDoor::HumanChanges(
            "provisioning adds a package's files, and no proposal adds a file: a human adds the \
             package in the repository, from its template, and deploys it.",
        ),
    ),
    (
        "vejas_set_secret",
        AgentDoor::HumanChanges(
            "no proposal sets a secret: a human writes it in the secret store itself (Vault, the \
             file VEJAS_SECRETS_FILE names, or the environment), and the units that read it take \
             it when they next start.",
        ),
    ),
    ("vejas_dlq_replay", AgentDoor::HumanAct),
    ("vejas_dlq_purge", AgentDoor::HumanAct),
    (
        "sap_call",
        AgentDoor::Refused(
            "sap_call runs a function on the system behind the exec-rpc connector, and a \
             function can change that system: an effect no human approved. Here a flow calls \
             it, as code a human approved.",
        ),
    ),
    (
        "sap_send_idoc",
        AgentDoor::Refused(
            "sap_send_idoc sends a business document to the system behind the exec-rpc \
             connector: an effect no human approved. Here a flow sends it, as code a human \
             approved.",
        ),
    ),
    (
        "vejas_test_connector",
        AgentDoor::Refused(
            "a probe reaches the connector's system and can act there (an http-out probe \
             POSTs its TEST_BODY, an exec probe runs its CMD). A human tests a connector from \
             the panel, with the approval token.",
        ),
    ),
    (
        "vejas_reload",
        AgentDoor::Refused(
            "a reload starts, stops and restarts units, and in governed mode a human decides \
             when code starts: a change an approval applies reloads on its own, and after a \
             deploy the operator reloads.",
        ),
    ),
];

/// The list's word on a built-in tool, None when it names none.
pub(crate) fn agent_door(name: &str) -> Option<AgentDoor> {
    AGENT_DOOR.iter().find(|(n, _)| *n == name).map(|(_, door)| *door)
}

/// Why governed mode refuses a call of the tool `name`, None when it serves
/// it. `flow_tool` says whether a flow declares a tool of that name.
pub(crate) fn governed_refusal(name: &str, flow_tool: bool) -> Option<String> {
    match agent_door(name) {
        Some(AgentDoor::Serves) => None,
        Some(AgentDoor::Proposes) => Some(APPROVAL_REQUIRED.into()),
        Some(AgentDoor::HumanChanges(how)) => Some(format!("refused in governed mode: {how}")),
        Some(AgentDoor::HumanAct) => Some(DLQ_HUMAN_ACT.into()),
        Some(AgentDoor::Refused(why)) => Some(format!("refused in governed mode: {why}")),
        None if flow_tool => None,
        None => Some(format!(
            "refused in governed mode: {name} is not on the list of the tools an agent may call \
             (ADR-0024)"
        )),
    }
}

/// In cluster mode (`VEJAS_CLUSTER=1`), refuse any mutation of this instance's
/// LOCAL files. A promote that lands on one instance while the others keep the old
/// rule is the worst failure mode for the business-surface thesis (ADR-0020) — the
/// expert believes they fixed the meaning while half the traffic disagrees. In a
/// cluster, changes flow through GitOps or a proposal. `/reload`, DLQ replay, and
/// Vault-backed secret writes stay allowed (they are per-instance-safe or shared).
pub(crate) fn cluster_write_guard() -> Result<(), String> {
    if cluster::clustered() {
        Err("clustered: this instance will not mutate its local files — \
             promote through git (GitOps), see ADR-0020"
            .into())
    } else {
        Ok(())
    }
}

#[cfg(test)]
mod read_door_tests {
    use super::*;

    fn refused(path: &str, sent: Option<&str>, approves: bool) -> bool {
        read_refused(path, Some("r"), Some("w"), |t| sent == Some(t), approves)
    }

    #[test]
    fn each_credential_that_reads_opens_and_no_other() {
        for path in ["/topology", "/events", "/proposals", "/api/openapi.json", "/metrics"] {
            assert!(refused(path, None, false), "{path}");
            assert!(refused(path, Some("wrong"), false), "{path}");
            assert!(!refused(path, Some("r"), false), "{path}");
            assert!(!refused(path, Some("w"), false), "{path}");
            assert!(!refused(path, None, true), "{path}");
        }
    }

    #[test]
    fn three_paths_stay_open_and_any_other_is_closed() {
        for path in ["/healthz", "/readyz", "/", "/panel"] {
            assert!(!refused(path, None, false), "{path}");
        }
        for path in ["/nowhere", "/healthz/", "/healthz/x", "/panel/x", "//", ""] {
            assert!(refused(path, None, false), "{path:?}");
        }
    }

    #[test]
    fn without_a_read_token_nothing_is_refused() {
        assert!(!read_refused("/topology", None, Some("w"), |_| false, false));
        assert!(!read_refused("/topology", None, None, |_| false, false));
    }

    #[test]
    fn a_governed_queue_stays_stricter() {
        let reader = |t: &str| t == "r";
        assert!(!read_refused("/proposals", Some("r"), Some("w"), reader, false));
        assert!(!queue_opens(Some("w"), reader, false));
        assert!(queue_opens(Some("w"), |t| t == "w", false));
        assert!(queue_opens(Some("w"), |_| false, true));
    }

    #[test]
    fn a_start_is_refused_for_each_setting_that_cannot_hold() {
        let (w, a, g) = (Some("w"), Some("a"), Some("g"));
        assert_eq!(read_token_refusal(None, None, None, None, true), None);
        assert_eq!(read_token_refusal(Some("r"), w, a, g, false), None);
        assert_eq!(read_token_refusal(Some("r"), w, None, None, false), None);
        for (read, write, public, said) in [
            ("r", None, false, "VEJAS_TOKEN is not"),
            ("w", w, false, "and VEJAS_TOKEN are equal"),
            ("a", w, false, "and VEJAS_APPROVAL_TOKEN are equal"),
            ("g", w, false, "and VEJAS_AGENT_TOKEN are equal"),
            ("r", w, true, "the public mode is on"),
        ] {
            let why = read_token_refusal(Some(read), write, a, g, public).unwrap();
            assert!(why.contains(said) && why.contains("ADR-0048"), "{why}");
        }
    }
}

// ── The clients of the API flows (ADR-0049) ─────────────────────────────

/// The most `VEJAS_API_CLIENTS_FILE` holds.
const API_CLIENTS_MAX: u64 = 1 << 20;

/// The lines that name routes no flow declares, before the count of the rest.
const UNDECLARED_LINES: usize = 10;

/// A client's route: a verb, and a path or what paths begin with.
struct Route {
    verb: String,
    path: String,
    begins: bool,
}

impl Route {
    fn read(written: &str) -> Option<Route> {
        let mut words = written.split_whitespace();
        let (verb, path) = (words.next()?, words.next()?);
        if words.next().is_some() || !verb.bytes().all(|b| b.is_ascii_alphabetic()) || !path.starts_with('/') {
            return None;
        }
        let (path, begins) = match path.strip_suffix("/*") {
            Some("") => ("/", true),
            Some(before) => (before, true),
            None => (path, false),
        };
        let (verb, segs) = parse_api_spec(&format!("{verb} {path}"))?;
        let mut path = path_of(&segs);
        if begins && !path.ends_with('/') {
            path.push('/');
        }
        Some(Route { verb, path, begins })
    }

    /// Is `declared`, a flow's `VERB /path`, this route?
    fn takes(&self, declared: &str) -> bool {
        declared.split_once(' ').is_some_and(|(verb, path)| {
            verb == self.verb && if self.begins { path.starts_with(&self.path) } else { path == self.path }
        })
    }

    fn written(&self) -> String {
        format!("{} {}{}", self.verb, self.path, if self.begins { "*" } else { "" })
    }
}

/// One client of `VEJAS_API_CLIENTS_FILE`.
pub(crate) struct Client {
    pub(crate) name: String,
    /// The SHA-256 of each of its keys, in hex.
    hashes: Vec<String>,
    /// The claims of its tokens; none when empty.
    token: BTreeMap<String, String>,
    routes: Vec<Route>,
}

impl Client {
    /// Is the flow's route, `VERB /path` as declared, one of this client's?
    pub(crate) fn allows(&self, declared: &str) -> bool {
        self.routes.iter().any(|r| r.takes(declared))
    }
}

/// The clients of the API flows, in the order of their file, and the identity
/// provider whose tokens name some of them, when the file has `@tokens`.
pub(crate) struct Clients {
    clients: Vec<Client>,
    tokens: Option<Arc<Tokens>>,
}

/// A claim of these names every token alike, or says no one in particular.
const NOT_A_CLIENT: [&str; 6] = ["iss", "aud", "exp", "nbf", "iat", "jti"];

/// A field that has no place, shown only when it reads as a field's name.
fn unknown_field(field: &str, neither: &str) -> String {
    if (1..=20).contains(&field.len()) && field.bytes().all(|b| b.is_ascii_alphabetic() || b == b'_') {
        format!("unknown field \"{field}\"")
    } else {
        format!("a field that is neither {neither}")
    }
}

/// The fields of the object `text`, each one of `known` and written once. None
/// when it is not an object.
fn fields(text: &str, known: [&str; 3], neither: &str) -> Option<Result<BTreeMap<String, Box<RawValue>>, String>> {
    let Members::<Box<RawValue>>(written) = serde_json::from_str(text).ok()?;
    let mut entry = BTreeMap::new();
    for (field, value) in written {
        if !known.contains(&field.as_str()) {
            return Some(Err(unknown_field(&field, neither)));
        }
        if entry.contains_key(&field) {
            return Some(Err(format!("\"{field}\" is written twice")));
        }
        entry.insert(field, value);
    }
    Some(Ok(entry))
}

/// The provider that `@tokens` names. No sentence shows what is written there.
fn tokens_of(text: &str) -> Result<Tokens, String> {
    let known = ["issuer", "audience", "keys"];
    let entry = fields(text, known, "issuer, audience nor keys")
        .ok_or("it takes an object with \"issuer\", \"audience\" and \"keys\"")??;
    let text = |field: &str| {
        entry
            .get(field)
            .and_then(|raw| serde_json::from_str::<String>(raw.get()).ok())
            .filter(|text| !text.is_empty())
            .ok_or_else(|| format!("\"{field}\" takes a text that is not empty, and it has none"))
    };
    let (issuer, audience, keys) = (text("issuer")?, text("audience")?, text("keys")?);
    let from = Source::of(&keys).ok_or(
        "\"keys\" is neither an https:// address, an http:// one on the loopback, nor an absolute path, \
         where an address names no user",
    )?;
    Ok(Tokens::new(issuer, audience, from))
}

/// The claims of a client's `token`.
fn claims_of(text: &str) -> Result<BTreeMap<String, String>, String> {
    let Ok(Members::<Value>(written)) = serde_json::from_str(text) else {
        return Err("\"token\" takes an object of claims, as {\"azp\": \"orders\"}".into());
    };
    if written.is_empty() {
        return Err("\"token\" takes one claim or more, and it has none".into());
    }
    let mut claims = BTreeMap::new();
    for (at, (claim, value)) in written.into_iter().enumerate() {
        if NOT_A_CLIENT.contains(&claim.as_str()) {
            return Err(format!("\"token\" has \"{claim}\": iss, aud, exp, nbf, iat and jti name no client"));
        }
        let Some(text) = value.as_str().filter(|text| !text.is_empty()) else {
            return Err(format!("claim {} of \"token\" takes a text that is not empty", at + 1));
        };
        if claims.insert(claim, text.to_string()).is_some() {
            return Err(format!("claim {} of \"token\" is written twice", at + 1));
        }
    }
    Ok(claims)
}


impl Clients {
    /// The clients `text` names. `taken` are the runtime's own credentials, by
    /// name, which no client's key may be. What is wrong is said with the
    /// client's name, or its place in the file when the name may not be shown,
    /// and never with a value that may be a key. No text of these is one the
    /// log's masks would cut: a test reads each through them.
    pub(crate) fn parse(text: &[u8], taken: &[(&str, Option<String>)]) -> Result<Clients, String> {
        let Members::<Box<serde_json::value::RawValue>>(members) = serde_json::from_slice(text).map_err(|e| {
            format!("it is not a JSON object of clients (line {}, column {})", e.line(), e.column())
        })?;
        if members.is_empty() {
            return Err("it names no client".into());
        }
        let taken: Vec<(&str, String)> =
            taken.iter().filter_map(|(name, token)| Some((*name, review::sha256_hex(token.as_deref()?)))).collect();
        let mut clients: Vec<Client> = Vec::new();
        let mut tokens: Option<Tokens> = None;
        for (at, (name, entry)) in members.into_iter().enumerate() {
            if name == "@tokens" {
                let provider = match tokens {
                    Some(_) => Err("it is written twice".into()),
                    None => tokens_of(entry.get()),
                };
                tokens = Some(provider.map_err(|why| format!("\"@tokens\" is refused: {why}"))?);
                continue;
            }
            // a key written where a name goes: said by its place alone
            if name.len() >= 32 && name.bytes().all(|b| b.is_ascii_hexdigit()) {
                return Err(format!("the name of client {} reads as a key, and is not shown", at + 1));
            }
            let plain = |b: u8| b.is_ascii_alphanumeric() || b"._-".contains(&b);
            if name.is_empty() || name.len() > 64 || !name.bytes().all(plain) {
                return Err(format!(
                    "the name of client {} is not 1 to 64 letters, digits, '.', '_' or '-'",
                    at + 1
                ));
            }
            // "is refused" stands between: the log cuts what follows a
            // credential's name and a colon, and a client may be named "token"
            let wrong = |what: String| Err(format!("client {name} is refused: {what}"));
            if clients.iter().any(|c| c.name == name) {
                return wrong("it is named twice".into());
            }
            let entry = match fields(entry.get(), ["keys", "routes", "token"], "keys, routes nor token") {
                None => return wrong("it takes an object with \"routes\" and \"keys\" or \"token\"".into()),
                Some(Err(what)) => return wrong(what),
                Some(Ok(entry)) => entry,
            };
            let texts = |field: &str| -> Option<Vec<String>> { serde_json::from_str(entry.get(field)?.get()).ok() };
            let token = match entry.get("token").map(|raw| claims_of(raw.get())) {
                Some(Err(what)) => return wrong(what),
                Some(Ok(claims)) => claims,
                None => BTreeMap::new(),
            };
            let keys = match texts("keys").filter(|keys| !keys.is_empty()) {
                Some(keys) => keys,
                None if entry.contains_key("keys") => {
                    return wrong("\"keys\" takes a list of one SHA-256 or more, and it has no key".into())
                }
                None if token.is_empty() => return wrong("it has neither \"keys\" nor \"token\"".into()),
                None => Vec::new(),
            };
            // one token would be both: the second would never be named by it
            let within = |a: &BTreeMap<String, String>, b: &BTreeMap<String, String>| {
                a.iter().all(|(claim, text)| b.get(claim) == Some(text))
            };
            let both = |other: &&Client| {
                !token.is_empty() && !other.token.is_empty() && (within(&token, &other.token) || within(&other.token, &token))
            };
            if let Some(other) = clients.iter().find(both) {
                return wrong(format!(
                    "its \"token\" and that of client {} are the same, or one is a part of the other",
                    other.name
                ));
            }
            let mut hashes = Vec::new();
            for key in &keys {
                if key.len() != 64 || !key.bytes().all(|b| b.is_ascii_hexdigit()) {
                    return wrong("a key is not 64 hex digits: put the SHA-256 of the key here, never the key".into());
                }
                let hash = key.to_ascii_lowercase();
                if hashes.contains(&hash) || clients.iter().any(|c| c.hashes.contains(&hash)) {
                    return wrong("one of its keys is in the file twice".into());
                }
                if let Some((token, _)) = taken.iter().find(|(_, h)| *h == hash) {
                    return wrong(format!("a key of its own is needed, this one is that of {token}"));
                }
                hashes.push(hash);
            }
            let Some(written) = texts("routes").filter(|routes| !routes.is_empty()) else {
                return wrong("\"routes\" takes a list of one route or more, and it has no route".into());
            };
            let mut routes = Vec::new();
            for (at, route) in written.iter().enumerate() {
                let Some(route) = Route::read(route) else {
                    return wrong(format!("route {} is not a verb and a path, as \"GET /orders/{{id}}\"", at + 1));
                };
                routes.push(route);
            }
            clients.push(Client { name, hashes, token, routes });
        }
        let by_token = clients.iter().find(|c| !c.token.is_empty());
        match (&tokens, by_token) {
            (None, Some(client)) => {
                return Err(format!(
                    "client {} is refused: it has \"token\" and the file has no \"@tokens\"",
                    client.name
                ))
            }
            (Some(_), None) => return Err("\"@tokens\" is refused: no client has a \"token\"".into()),
            _ => {}
        }
        Ok(Clients { clients, tokens: tokens.map(Arc::new) })
    }

    /// The clients of the file at `path`.
    fn read(path: &Path) -> Result<Clients, String> {
        use std::io::Read;
        let mut text = Vec::new();
        std::fs::File::open(path)
            .and_then(|file| file.take(API_CLIENTS_MAX + 1).read_to_end(&mut text))
            .map_err(|e| format!("it cannot be read: {e}"))?;
        if text.len() as u64 > API_CLIENTS_MAX {
            return Err("it is over 1 MiB".into());
        }
        Clients::parse(
            &text,
            &[
                ("VEJAS_TOKEN", write_token()),
                ("VEJAS_READ_TOKEN", read_token()),
                ("VEJAS_APPROVAL_TOKEN", approval_token()),
                ("VEJAS_AGENT_TOKEN", agent_token()),
            ],
        )
    }

    /// The client whose key `presented` is: its hash is compared with every
    /// hash of the file.
    pub(crate) fn client_of(&self, presented: &str) -> Option<&Client> {
        let hash = review::sha256_hex(presented);
        let mut found = None;
        for client in &self.clients {
            for held in &client.hashes {
                if ct_eq(held, &hash) {
                    found = Some(client);
                }
            }
        }
        found
    }

    /// The provider of `@tokens`: none without it.
    pub(crate) fn tokens(&self) -> Option<&Arc<Tokens>> {
        self.tokens.as_ref()
    }

    /// The first client of the file whose `token` the claims hold.
    pub(crate) fn client_of_claims(&self, claims: &Claims) -> Option<&Client> {
        self.clients.iter().find(|client| claims.hold(&client.token))
    }

    fn named(&self) -> String {
        let each = self.clients.iter().map(|c| {
            let n = c.routes.len();
            format!("{} ({n} route{})", c.name, if n == 1 { "" } else { "s" })
        });
        let clients = each.collect::<Vec<_>>().join(", ");
        match &self.tokens {
            Some(tokens) => format!("{clients}; tokens of {} for {}", tokens.issuer, tokens.audience),
            None => clients,
        }
    }

    /// A line for each route of a client that none of `declared` is, ten at
    /// most, then the count of the others.
    pub(crate) fn undeclared(&self, declared: &[String]) -> Vec<String> {
        let unused: Vec<String> = self
            .clients
            .iter()
            .flat_map(|c| c.routes.iter().map(move |r| (c, r)))
            .filter(|(_, route)| !declared.iter().any(|d| route.takes(d)))
            .map(|(client, route)| {
                let route = agent_named(&route.written());
                format!("[vejas] api client {} has a route that no flow declares, {route}", client.name)
            })
            .collect();
        let more = unused.len().saturating_sub(UNDECLARED_LINES);
        let mut lines: Vec<String> = unused.into_iter().take(UNDECLARED_LINES).collect();
        if more > 0 {
            lines.push(format!("[vejas] api clients: {more} more routes that no flow declares"));
        }
        lines
    }
}

/// The clients that hold: None without `VEJAS_API_CLIENTS_FILE`.
static API_CLIENTS: std::sync::RwLock<Option<Arc<Clients>>> = std::sync::RwLock::new(None);

pub(crate) fn api_clients() -> Option<Arc<Clients>> {
    API_CLIENTS.read().unwrap_or_else(std::sync::PoisonError::into_inner).clone()
}

/// Hold `clients`, and read the keys of their provider: with the three
/// settings of the former list, its keys serve until that reading ends.
pub(crate) fn hold_api_clients(mut clients: Clients) {
    let mut held = API_CLIENTS.write().unwrap_or_else(std::sync::PoisonError::into_inner);
    let former = held.as_ref().and_then(|c| c.tokens.as_ref());
    if let Some(new) = &mut clients.tokens {
        if let Some(former) = former.filter(|former| former.same(new)) {
            *new = former.clone();
        }
    }
    let tokens = clients.tokens.clone();
    *held = Some(Arc::new(clients));
    drop(held);
    if let Some(tokens) = tokens {
        tokens.read_now();
    }
}

/// The reading of the provider's keys that is due, asked for by the loop of
/// `main`.
pub(crate) fn api_token_keys_look_if_due() {
    if let Some(tokens) = api_clients().and_then(|c| c.tokens.clone()) {
        tokens.look_if_due();
    }
    say_refused_tokens(&mut refused_tokens());
}

/// The last reading that gave the provider's keys, in seconds since 1970, for
/// `/metrics`.
pub(crate) fn api_token_keys_read() -> Option<u64> {
    let read = api_clients()?.tokens.as_ref()?.keys_read()?;
    Some(read.duration_since(UNIX_EPOCH).ok()?.as_secs())
}

fn api_clients_file() -> Option<PathBuf> {
    env::var_os("VEJAS_API_CLIENTS_FILE").map(PathBuf::from)
}

/// The clients of the file the environment names, None when it names none.
pub(crate) fn api_clients_of_the_file() -> Option<Result<Clients, String>> {
    let path = api_clients_file()?;
    Some(Clients::read(&path).map_err(|why| format!("VEJAS_API_CLIENTS_FILE {}: {why}", path.display())))
}

/// Why the file of the clients cannot go with the rest of the settings.
fn api_clients_setting_refusal(write: bool, public: bool) -> Option<&'static str> {
    if public {
        return Some(
            "VEJAS_API_CLIENTS_FILE is set and the public mode is on: a public runtime's /api is \
             shut (ADR-0041). Leave one of them out.",
        );
    }
    (!write).then_some(
        "VEJAS_API_CLIENTS_FILE is set and VEJAS_TOKEN is not: every other write would be open. \
         Set VEJAS_TOKEN too.",
    )
}

/// At the start: hold the clients of the file, when there is one, and say who
/// they are. An error is why the runtime does not start.
pub(crate) fn api_clients_start(public: bool) -> Result<(), String> {
    if api_clients_file().is_none() {
        return Ok(());
    }
    if let Some(why) = api_clients_setting_refusal(write_token().is_some(), public) {
        return Err(format!("{why} Refusing to start."));
    }
    if let Some(read) = api_clients_of_the_file() {
        let clients = read.map_err(|why| format!("{why}. Refusing to start."))?;
        eprintln!("[vejas] api clients: {}", clients.named());
        hold_api_clients(clients);
    }
    Ok(())
}

/// Read the file again, at a reload (`units::reload`): what the answer says
/// of it, None without a file. A file that is wrong leaves the former list in
/// place.
pub(crate) fn api_clients_reload() -> Option<Value> {
    // one reading at a time, so that an older one never replaces a newer
    static READING: std::sync::Mutex<()> = std::sync::Mutex::new(());
    let _reading = READING.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
    Some(match api_clients_of_the_file()? {
        Ok(clients) => {
            eprintln!("[vejas] api clients: {}", clients.named());
            let count = clients.clients.len();
            hold_api_clients(clients);
            json!({"clients": count})
        }
        Err(why) => {
            eprintln!("[vejas] {why}. The former list of clients holds.");
            json!({"kept": true, "why": why})
        }
    })
}

/// What a request to `/api/...` carries, of the credentials that may open it.
pub(crate) struct Presented<'a> {
    pub(crate) client: Option<&'a Client>,
    pub(crate) write: bool,
    pub(crate) read: bool,
    pub(crate) approves: bool,
    /// Why no client was named, when a request says it.
    pub(crate) refused: Option<TokenRefused>,
}

impl Presented<'_> {
    pub(crate) fn known(&self) -> bool {
        self.client.is_some() || self.write || self.read || self.approves
    }
}

/// Why the token of a request, or the want of keys to judge it by, names no
/// client.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum TokenRefused {
    NoKeys,
    Token(Why),
    /// The token holds and no client of the file has its claims.
    NoClient,
}

impl std::fmt::Display for TokenRefused {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            TokenRefused::NoKeys => f.write_str("the keys of the identity provider are not here yet"),
            TokenRefused::Token(why) => why.fmt(f),
            TokenRefused::NoClient => f.write_str("no client of this API has its claims"),
        }
    }
}

/// The client that a request's bearer texts name. Each is tried as a key; when
/// none is one, the first with two dots is judged as a token of the provider of
/// `@tokens`, if the file has one. It may wait for the provider's keys.
fn client_named<'a, 'b>(
    clients: &'a Clients,
    bearers: impl Iterator<Item = &'b str>,
) -> Result<Option<&'a Client>, TokenRefused> {
    let mut token = None;
    for bearer in bearers {
        if let Some(client) = clients.client_of(bearer) {
            return Ok(Some(client));
        }
        if token.is_none() && bearer.matches('.').count() == 2 {
            token = Some(bearer);
        }
    }
    let Some((tokens, token)) = clients.tokens().zip(token) else {
        return Ok(None);
    };
    match tokens.judge(token) {
        Judged::Claims(claims) => clients.client_of_claims(&claims).map(Some).ok_or(TokenRefused::NoClient),
        Judged::Refused(why) => Err(TokenRefused::Token(why)),
        Judged::NoKeys => Err(TokenRefused::NoKeys),
    }
}

pub(crate) fn presented<'a>(clients: &'a Clients, request: &tiny_http::Request) -> Presented<'a> {
    let (client, refused) = match client_named(clients, bearers(request)) {
        Ok(client) => (client, None),
        Err(why) => (None, Some(why)),
    };
    Presented {
        client,
        refused,
        write: write_token().is_some_and(|t| bearer_authorized(request, &t)),
        read: read_token().is_some_and(|t| bearer_authorized(request, &t)),
        approves: approval_authorized(request),
    }
}

/// What the door of `/api/...` answers.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum ApiDoor<'a> {
    /// Served, with the name of the client that asked, if one did.
    Open(Option<&'a str>),
    /// No credential that opens it: 401.
    Unknown,
    /// A client, on a route that is not its own: 403.
    NotYours,
}

/// The door of `/api/...` once a file of clients is set (ADR-0049). `route` is
/// the flow's `VERB /path` as declared, None when no flow has the path;
/// `writes` is a verb that writes, or a flow that does.
pub(crate) fn api_door<'a>(who: &Presented<'a>, route: Option<&str>, writes: bool) -> ApiDoor<'a> {
    if who.write {
        return ApiDoor::Open(None);
    }
    let client = who.client.filter(|c| route.is_none_or(|r| c.allows(r)));
    if let Some(client) = client {
        ApiDoor::Open(Some(&client.name))
    } else if !writes && (who.read || who.approves) {
        ApiDoor::Open(None)
    } else if who.client.is_some() {
        ApiDoor::NotYours
    } else {
        ApiDoor::Unknown
    }
}

/// The `WWW-Authenticate` of a request to `/api/...` with no known credential.
const API_CHALLENGE: &str = "Bearer realm=\"vejas-api\"";

/// The answer to a request to `/api/...` that no credential opens: its status,
/// its text, and the header that says what to do. Why a token is refused is
/// told only when its signature held.
fn api_refusal(refused: Option<TokenRefused>) -> (u16, String, &'static str, String) {
    let said = match refused {
        Some(why @ TokenRefused::NoKeys) => return (503, why.to_string(), "Retry-After", "10".into()),
        Some(TokenRefused::Token(why)) if !why.signed() => ", error=\"invalid_token\"".into(),
        Some(why) => format!(", error=\"invalid_token\", error_description=\"{why}\""),
        None => String::new(),
    };
    let text = "unauthorized: this API takes a credential, sent as a bearer token in the Authorization header";
    (401, text.into(), "WWW-Authenticate", format!("{API_CHALLENGE}{said}"))
}

/// The refused tokens that no line has said yet, by reason.
type RefusedTokens = BTreeMap<String, Refusals<()>>;

static REFUSED_TOKENS: std::sync::Mutex<RefusedTokens> = std::sync::Mutex::new(BTreeMap::new());

fn refused_tokens() -> std::sync::MutexGuard<'static, RefusedTokens> {
    REFUSED_TOKENS.lock().unwrap_or_else(std::sync::PoisonError::into_inner)
}

/// The lines that are due: for each reason, one a minute at most.
fn refused_token_lines(refused: &mut RefusedTokens, now: std::time::Instant) -> Vec<String> {
    let line = |(why, r): (&String, &mut Refusals<()>)| {
        r.due(now).map(|count| format!("[vejas] api tokens: {count} refused: {why}"))
    };
    refused.iter_mut().filter_map(line).collect()
}

fn say_refused_tokens(refused: &mut RefusedTokens) {
    for line in refused_token_lines(refused, std::time::Instant::now()) {
        eprintln!("{line}");
    }
}

pub(crate) fn api_unauthorized(request: tiny_http::Request, refused: Option<TokenRefused>) {
    if let Some(why) = refused {
        let mut by_reason = refused_tokens();
        by_reason.entry(why.to_string()).or_default().count += 1;
        say_refused_tokens(&mut by_reason);
    }
    let (status, text, name, value) = api_refusal(refused);
    let header = |name: &str, value: &str| tiny_http::Header::from_bytes(name.as_bytes(), value.as_bytes()).ok();
    let mut answer = tiny_http::Response::from_string(text).with_status_code(status);
    for h in [header("Content-Type", "text/plain"), header(name, &value)].into_iter().flatten() {
        answer = answer.with_header(h);
    }
    let _ = request.respond(answer);
}

#[cfg(test)]
mod api_clients_tests {
    use super::*;
    use crate::tokens::tests::{set, token_with, ISSUER};
    use std::time::Duration;

    fn hash(key: &str) -> String {
        review::sha256_hex(key)
    }

    fn two_clients() -> Clients {
        let text = json!({
            "crm": {"keys": [hash("crm-key")], "routes": ["GET /orders/*", "POST /orders"]},
            "shop-eu": {"keys": [hash("shop-1"), hash("shop-2").to_uppercase()], "routes": ["post /orders/"]},
        });
        Clients::parse(text.to_string().as_bytes(), &[]).unwrap_or_else(|e| panic!("{e}"))
    }

    #[test]
    fn a_key_names_its_client() {
        let clients = two_clients();
        let named = |key: &str| clients.client_of(key).map(|c| c.name.as_str());
        assert_eq!(named("crm-key"), Some("crm"));
        assert_eq!((named("shop-1"), named("shop-2")), (Some("shop-eu"), Some("shop-eu")));
        assert_eq!((named("crm-ke"), named(""), named(&hash("crm-key"))), (None, None, None));
        assert_eq!(clients.named(), "crm (2 routes), shop-eu (1 route)");
    }

    #[test]
    fn a_route_is_compared_with_the_one_the_flow_declares() {
        let clients = two_clients();
        let crm = clients.client_of("crm-key").unwrap();
        for (declared, allowed) in [
            ("GET /orders/{id}", true),
            ("GET /orders/{id}/lines", true),
            ("GET /orders/open", true),
            ("GET /orders", false),
            ("GET /ordersheet", false),
            ("POST /orders", true),
            ("POST /orders/{id}", false),
            ("DELETE /orders/{id}", false),
        ] {
            assert_eq!(crm.allows(declared), allowed, "{declared}");
        }
        assert!(clients.client_of("shop-1").unwrap().allows("POST /orders"));
        assert!(Route::read("GET /*").unwrap().takes("GET /") && Route::read("GET /*").unwrap().takes("GET /a/{b}"));
    }

    /// A key drawn as the guide draws one, written where it does not go.
    const DRAWN: &str = "f3a9c0d417b25e86f3a9c0d417b25e86f3a9c0d417b25e86f3a9c0d417b25e86";

    /// Files that are wrong, each with a text of its refusal. `name` is the
    /// client's, where the client has one that is shown.
    fn wrong_files(name: &str) -> Vec<(String, String)> {
        let key = hash("k");
        let secret = "not-a-hash-but-a-key";
        let one = |entry: Value| json!({ name: entry }).to_string();
        let ok = |keys: Value| one(json!({"keys": keys, "routes": ["GET /a"]}));
        let entry = json!({"keys": [key], "routes": ["GET /a"]});
        let twice = |field: &str| format!("{{\"{name}\":{{\"keys\":[\"{key}\"],\"routes\":[\"GET /a\"],\"{field}\":[\"GET /b\"]}}}}");
        let client = |why: &str| format!("client {name} is refused: {why}");
        let place = |n: usize, why: &str| format!("the name of client {n} {why}");
        let rule = "is not 1 to 64 letters, digits, '.', '_' or '-'";
        let mut cases = vec![
            ("{".to_string(), "not a JSON object".to_string()),
            ("[]".to_string(), "not a JSON object".into()),
            (format!("\"{secret}\""), "not a JSON object".into()),
            ("{}".to_string(), "no client".into()),
            (json!({"a b": {}}).to_string(), place(1, rule)),
            (json!({"": entry}).to_string(), place(1, rule)),
            (json!({"n".repeat(65): entry}).to_string(), place(1, rule)),
            (json!({format!("sk_live+{}", DRAWN.repeat(3)): entry}).to_string(), place(1, rule)),
            // the file written the wrong way round
            (json!({DRAWN: {"routes": ["GET /a"]}}).to_string(), place(1, "reads as a key, and is not shown")),
            (json!({DRAWN: "crm"}).to_string(), place(1, "reads as a key, and is not shown")),
            (json!({&DRAWN[..32]: entry}).to_string(), place(1, "reads as a key, and is not shown")),
            (format!("{{\"a\":{entry},\"{}\":{entry}}}", DRAWN.to_uppercase()), place(2, "reads as a key, and is not shown")),
            (one(json!({DRAWN: ["GET /a"]})), client("a field that is neither keys, routes nor token")),
            (one(json!({"f".repeat(21): 1})), client("a field that is neither keys, routes nor token")),
            (one(json!({"sk-live": 1})), client("a field that is neither keys, routes nor token")),
            (one(json!({"keys": [key], "routes": ["GET /a"], "quota": 1})), client("unknown field \"quota\"")),
            (one(json!({"keys": [key], "routes": ["GET /a"], "key": secret})), client("unknown field \"key\"")),
            (one(json!({"password": secret})), client("unknown field \"password\"")),
            (twice("keys"), client("\"keys\" is written twice")),
            (twice("routes"), client("\"routes\" is written twice")),
            (one(json!(secret)), client("it takes an object")),
            (one(json!({"routes": ["GET /a"]})), client("it has neither \"keys\" nor \"token\"")),
            (ok(json!([])), client("\"keys\" takes")),
            (ok(json!(secret)), client("\"keys\" takes")),
            (ok(json!([secret])), client("a key is not 64 hex digits: put the SHA-256 of the key here, never the key")),
            (ok(json!([key, key])), client("one of its keys is in the file twice")),
            (format!("{{\"{name}\":{entry},\"{name}\":{{}}}}"), client("it is named twice")),
            (one(json!({"keys": [key]})), client("\"routes\" takes a list of one route or more, and it has no route")),
            (one(json!({"keys": [key], "routes": []})), client("\"routes\" takes")),
            (one(json!({"keys": [key], "routes": ["GET /a", "/orders"]})), client("route 2 is not a verb and a path")),
            (one(json!({"keys": [key], "routes": [DRAWN]})), client("route 1 is not a verb and a path")),
        ];
        // `@tokens` and the clients that a token names
        let at = json!({"issuer": "https://login.test", "audience": "vejas", "keys": "/etc/vejas/keys.json"});
        let azp = json!({"token": {"azp": "a"}, "routes": ["GET /a"]});
        let file = |provider: Value, entry: Value| json!({"@tokens": provider, name: entry}).to_string();
        let provider = |why: &str| format!("\"@tokens\" is refused: {why}");
        let changed = |field: &str, value: Option<Value>| {
            let mut at = at.clone();
            match value {
                Some(value) => at[field] = value,
                None => drop(at.as_object_mut().unwrap().remove(field)),
            }
            file(at, azp.clone())
        };
        for field in ["issuer", "audience", "keys"] {
            let why = provider(&format!("\"{field}\" takes a text that is not empty, and it has none"));
            for value in [None, Some(json!("")), Some(json!(1)), Some(json!([secret]))] {
                cases.push((changed(field, value), why.clone()));
            }
            let again = format!("{{\"@tokens\":{{\"{field}\":\"a\",\"{field}\":\"b\"}},\"{name}\":{azp}}}");
            cases.push((again, provider(&format!("\"{field}\" is written twice"))));
        }
        for keys in [
            "keys.json",
            "http://in-the-address.example.com/keys",
            "ftp://in-the-address/keys",
            "https://in-the-address:pw@login.test/keys",
        ] {
            cases.push((changed("keys", Some(json!(keys))), provider("\"keys\" is neither an https:// address")));
        }
        cases.push((changed("jwks", Some(json!(secret))), provider("unknown field \"jwks\"")));
        cases.push((changed("sk-live", Some(json!(1))), provider("a field that is neither issuer, audience nor keys")));
        cases.push((file(json!(secret), azp.clone()), provider("it takes an object with")));
        cases.push((
            format!("{{\"@tokens\":{at},\"{name}\":{azp},\"@tokens\":{at}}}"),
            provider("it is written twice"),
        ));
        cases.push((file(at.clone(), json!({"keys": [key], "routes": ["GET /a"]})), provider("no client has a \"token\"")));
        cases.push((json!({"@tokens": at}).to_string(), provider("no client has a \"token\"")));
        cases.push((one(azp.clone()), client("it has \"token\" and the file has no \"@tokens\"")));
        let token = |claims: Value| file(at.clone(), json!({"token": claims, "routes": ["GET /a"]}));
        cases.push((token(json!(secret)), client("\"token\" takes an object of claims")));
        // keys that are written are keys, a token beside them or not
        for keys in [json!([]), json!(secret)] {
            let entry = json!({"keys": keys, "token": {"azp": "a"}, "routes": ["GET /a"]});
            cases.push((file(at.clone(), entry), client("\"keys\" takes a list of one SHA-256 or more")));
        }
        cases.push((token(json!({})), client("\"token\" takes one claim or more, and it has none")));
        for claim in ["iss", "aud", "exp", "nbf", "iat", "jti"] {
            let why = format!("\"token\" has \"{claim}\": iss, aud, exp, nbf, iat and jti name no client");
            cases.push((token(json!({"azp": "a", claim: "b"})), client(&why)));
        }
        for value in [json!(""), json!(1), json!([secret]), json!({"a": "b"})] {
            let why = "claim 2 of \"token\" takes a text that is not empty";
            cases.push((token(json!({"azp": "a", "role": value})), client(why)));
        }
        let entry = format!("{{\"token\":{{\"azp\":\"a\",\"azp\":\"b\"}},\"routes\":[\"GET /a\"]}}");
        cases.push((format!("{{\"@tokens\":{at},\"{name}\":{entry}}}"), client("claim 2 of \"token\" is written twice")));
        let entry = format!("{{\"token\":{{\"azp\":\"a\"}},\"token\":{{\"azp\":\"b\"}},\"routes\":[\"GET /a\"]}}");
        cases.push((format!("{{\"@tokens\":{at},\"{name}\":{entry}}}"), client("\"token\" is written twice")));
        for (first, second) in [
            (json!({"azp": "a"}), json!({"azp": "a"})),
            (json!({"azp": "a"}), json!({"azp": "a", "role": "r"})),
            (json!({"azp": "a", "role": "r"}), json!({"role": "r"})),
        ] {
            let text = json!({
                "@tokens": at,
                "first": {"token": first, "routes": ["GET /a"]},
                name: {"token": second, "routes": ["GET /a"]},
            });
            // written in this order: a map would sort the names
            let text = format!(
                "{{\"@tokens\":{},\"first\":{},\"{name}\":{}}}",
                text["@tokens"], text["first"], text[name]
            );
            cases.push((text, client("its \"token\" and that of client first are the same, or one is a part of the other")));
        }
        for (token, _) in taken() {
            let why = format!("a key of its own is needed, this one is that of {token}");
            cases.push((ok(json!([hash(&format!("the {token}"))])), client(&why)));
        }
        cases
    }

    fn taken() -> [(&'static str, Option<String>); 4] {
        ["VEJAS_TOKEN", "VEJAS_READ_TOKEN", "VEJAS_APPROVAL_TOKEN", "VEJAS_AGENT_TOKEN"]
            .map(|name| (name, Some(format!("the {name}"))))
    }

    fn refusal(text: &str) -> String {
        Clients::parse(text.as_bytes(), &taken()).err().unwrap_or_else(|| panic!("taken: {text}"))
    }

    #[test]
    fn a_file_that_is_wrong_is_refused_with_why() {
        for (text, why) in wrong_files("crm") {
            let said = refusal(&text);
            assert!(said.contains(&why), "{text}: {said}");
            for held in ["not-a-hash-but-a-key", &hash("k"), DRAWN, &DRAWN[..32], "sk_live", "sk-live", "in-the-address"] {
                assert!(!said.to_lowercase().contains(held), "{said}");
            }
        }
    }

    /// The log cuts what follows the name of a credential: no refusal of the
    /// file loses a word there, however the client is named.
    #[test]
    fn a_refusal_goes_to_the_log_whole() {
        for name in ["crm", "token", "password", "api_key", "client-secret", "Authorization", "VEJAS_TOKEN"] {
            let routes = json!({name: {"keys": [hash("k")], "routes": ["GET /nowhere"]}}).to_string();
            let clients = Clients::parse(routes.as_bytes(), &[]).unwrap_or_else(|e| panic!("{e}"));
            for line in clients.undeclared(&[]) {
                assert_eq!(crate::log_line(&line), line);
            }
            for (text, _) in wrong_files(name) {
                let why = format!("VEJAS_API_CLIENTS_FILE /etc/vejas/clients.json: {}", refusal(&text));
                for line in [
                    format!("[vejas] {why}. Refusing to start."),
                    format!("[vejas] {why}. The former list of clients holds."),
                    format!("[vejas] {why}"),
                ] {
                    assert_eq!(crate::log_line(&line), line, "{text}");
                }
            }
        }
    }

    #[test]
    fn a_client_has_keys_a_token_or_both() {
        let text = format!(
            r#"{{"both": {{"keys": ["{}"], "token": {{"azp": "a", "role": "r"}}, "routes": ["GET /a"]}},
                "@tokens": {{"issuer": "https://login.test", "audience": "vejas", "keys": "/k"}},
                "token": {{"token": {{"azp": "b", "role": "r"}}, "routes": ["GET /b"]}}}}"#,
            hash("k")
        );
        let clients = Clients::parse(text.as_bytes(), &[]).unwrap_or_else(|e| panic!("{e}"));
        assert_eq!(clients.client_of("k").map(|c| c.name.as_str()), Some("both"));
        assert!(clients.client_of("").is_none());
        assert_eq!(
            clients.named(),
            "both (1 route), token (1 route); tokens of https://login.test for vejas"
        );
        assert!(clients.tokens().is_some() && two_clients().tokens().is_none());
    }

    /// The line of the start and of a reload keeps the provider as written.
    #[test]
    fn the_provider_goes_to_the_log_whole() {
        for (issuer, audience) in [
            ("https://login.microsoftonline.com/9f4e2a7c-1b3d-4c8e-a5f6-0d2b7e9c4a11/v2.0", "api://9f4e2a7c-1b3d-4c8e-a5f6-0d2b7e9c4a11"),
            ("https://acme.okta.com/oauth2/default", "api://default"),
            ("https://acme.eu.auth0.com/", "https://api.acme.com"),
            ("https://keycloak.acme.com/realms/acme", "vejas"),
        ] {
            let text = json!({
                "@tokens": {"issuer": issuer, "audience": audience, "keys": "/k"},
                "crm": {"token": {"azp": "a"}, "routes": ["GET /a"]},
            });
            let clients = Clients::parse(text.to_string().as_bytes(), &[]).unwrap_or_else(|e| panic!("{e}"));
            let line = format!("[vejas] api clients: {}", clients.named());
            assert_eq!(crate::log_line(&line), line);
        }
    }

    /// Every credential, verb and kind of route at the door. Without a file
    /// nothing asks the door (`api_clients` is None).
    #[test]
    fn the_door_of_the_api() {
        let clients = two_clients();
        let crm = clients.client_of("crm-key");
        let with = |client, write, read, approves| Presented { client, write, read, approves, refused: None };
        let credentials = [
            ("none", with(None, false, false, false)),
            ("client", with(crm, false, false, false)),
            ("write", with(None, true, false, false)),
            ("read", with(None, false, true, false)),
            ("approval", with(None, false, false, true)),
            ("client and read", with(crm, false, true, false)),
        ];
        // (verb, path, the flow writes the bus)
        let routes = [
            Some(("GET", "/orders/{id}", false)),
            Some(("GET", "/orders/{id}", true)),
            Some(("POST", "/orders", true)),
            Some(("GET", "/stock", false)),
            Some(("GET", "/stock", true)),
            Some(("HEAD", "/stock", false)),
            Some(("DELETE", "/orders", false)),
            None,
        ];
        let (open, ours, no, not) = (ApiDoor::Open(None), ApiDoor::Open(Some("crm")), ApiDoor::Unknown, ApiDoor::NotYours);
        // in the order of `routes`; the last is a path that no flow declares, asked with GET
        let answers: [[&ApiDoor; 8]; 6] = [
            [&no, &no, &no, &no, &no, &no, &no, &no],
            [&ours, &ours, &ours, &not, &not, &not, &not, &ours],
            [&open, &open, &open, &open, &open, &open, &open, &open],
            [&open, &no, &no, &open, &no, &open, &no, &open],
            [&open, &no, &no, &open, &no, &open, &no, &open],
            [&ours, &ours, &ours, &open, &not, &open, &not, &ours],
        ];
        for ((who, presented), expected) in credentials.iter().zip(answers) {
            for (route, expected) in routes.iter().zip(expected) {
                let declared = route.map(|(verb, path, _)| format!("{verb} {path}"));
                let writes = route.is_some_and(|(verb, _, emits)| !matches!(verb, "GET" | "HEAD") || emits);
                assert_eq!(&api_door(presented, declared.as_deref(), writes), expected, "{who}: {route:?}");
            }
        }
        // a path that no flow declares, asked with a verb that writes
        assert_eq!(api_door(&credentials[3].1, None, true), ApiDoor::Unknown);
        assert_eq!(api_door(&credentials[1].1, None, true), ApiDoor::Open(Some("crm")));
    }

    #[test]
    fn a_file_of_clients_needs_the_write_token_and_no_public_mode() {
        assert!(api_clients_setting_refusal(true, false).is_none());
        assert!(api_clients_setting_refusal(false, false).unwrap().contains("VEJAS_TOKEN"));
        assert!(api_clients_setting_refusal(true, true).unwrap().contains("public"));
    }

    #[test]
    fn routes_that_no_flow_declares_are_ten_lines_then_a_count() {
        let routes: Vec<String> = (0..13).map(|n| format!("GET /r{n}")).collect();
        let text = json!({"crm": {"keys": [hash("k")], "routes": routes}}).to_string();
        let clients = Clients::parse(text.as_bytes(), &[]).unwrap_or_else(|e| panic!("{e}"));
        let lines = clients.undeclared(&["GET /r0".to_string()]);
        assert_eq!(lines.len(), 11);
        assert_eq!(lines[0], "[vejas] api client crm has a route that no flow declares, GET /r1");
        assert_eq!(lines[10], "[vejas] api clients: 2 more routes that no flow declares");
    }

    /// Two clients by claims, one of them by a key too, and the keys of their
    /// provider in the file `name`: there, or not there yet.
    fn token_clients(name: &str, there: bool) -> Clients {
        let keys = std::env::temp_dir().join(format!("vejas-door-{}-{name}.json", std::process::id()));
        if there {
            std::fs::write(&keys, set(&["k1"])).unwrap();
        }
        let text = json!({
            "@tokens": {"issuer": ISSUER, "audience": "vejas", "keys": keys},
            "crm": {"keys": [hash("crm-key")], "token": {"azp": "crm"}, "routes": ["GET /orders/*"]},
            "shop": {"token": {"azp": "shop"}, "routes": ["GET /stock"]},
        });
        let clients = Clients::parse(text.to_string().as_bytes(), &[]).unwrap_or_else(|e| panic!("{e}"));
        if there {
            let tokens = clients.tokens().unwrap();
            tokens.read_now();
            let deadline = std::time::Instant::now() + Duration::from_secs(20);
            while tokens.keys_read().is_none() {
                assert!(std::time::Instant::now() < deadline, "the keys were never read");
                std::thread::sleep(Duration::from_millis(2));
            }
            let _ = std::fs::remove_file(&keys);
        }
        clients
    }

    fn named_by<'a>(clients: &'a Clients, bearers: &[&str]) -> Result<Option<&'a str>, TokenRefused> {
        client_named(clients, bearers.iter().copied()).map(|c| c.map(|c| c.name.as_str()))
    }

    fn token_of(azp: &str, left: i64) -> String {
        token_with("k1", left, json!({"azp": azp}))
    }

    #[test]
    fn a_token_names_the_client_that_its_claims_are() {
        let clients = token_clients("named", true);
        let (crm, shop, old) = (token_of("crm", 600), token_of("shop", 600), token_of("shop", -600));
        let expired = Err(TokenRefused::Token(Why::Expired));
        assert_eq!(named_by(&clients, &[&crm]), Ok(Some("crm")));
        assert_eq!(named_by(&clients, &[&shop]), Ok(Some("shop")));
        assert_eq!(named_by(&clients, &[&old]), expired);
        assert_eq!(named_by(&clients, &[&token_of("other", 600)]), Err(TokenRefused::NoClient));
        // a key opens whatever the token beside it is, on either side
        assert_eq!(named_by(&clients, &["crm-key", &old]), Ok(Some("crm")));
        assert_eq!(named_by(&clients, &[&old, "crm-key"]), Ok(Some("crm")));
        // one token is judged: the first with two dots
        assert_eq!(named_by(&clients, &[&old, &shop]), expired);
        assert_eq!(named_by(&clients, &[&shop, &old]), Ok(Some("shop")));
        assert_eq!(named_by(&clients, &["one.dot", "th.ree.do.ts", &shop]), Ok(Some("shop")));
        for none in [&[][..], &["not-a-key"], &["one.dot"], &["th.ree.do.ts"]] {
            assert_eq!(named_by(&clients, none), Ok(None), "{none:?}");
        }
        assert_eq!(named_by(&clients, &["a.b.c"]), Err(TokenRefused::Token(Why::Header)));
    }

    #[test]
    fn a_file_without_tokens_judges_none() {
        let clients = two_clients();
        assert_eq!(named_by(&clients, &[&token_of("crm", 600)]), Ok(None));
        assert_eq!(named_by(&clients, &["a.b.c"]), Ok(None));
    }

    #[test]
    fn without_keys_a_token_is_not_judged() {
        let clients = token_clients("no-keys", false);
        assert_eq!(named_by(&clients, &[&token_of("crm", 600)]), Err(TokenRefused::NoKeys));
        assert_eq!(named_by(&clients, &["crm-key", &token_of("crm", 600)]), Ok(Some("crm")));
        assert_eq!(named_by(&clients, &["shop-key"]), Ok(None));
    }

    #[test]
    fn a_refusal_says_why_only_once_the_signature_held() {
        let text = "unauthorized: this API takes a credential, sent as a bearer token in the Authorization header";
        let unauthorized = |said: &str| {
            (401, text.to_string(), "WWW-Authenticate", format!("Bearer realm=\"vejas-api\"{said}"))
        };
        assert_eq!(api_refusal(None), unauthorized(""));
        for why in [Why::Header, Why::Algorithm(Some("HS256")), Why::UnknownKey, Why::Signature] {
            assert_eq!(api_refusal(Some(TokenRefused::Token(why))), unauthorized(", error=\"invalid_token\""), "{why:?}");
        }
        for (refused, sentence) in [
            (TokenRefused::Token(Why::Expired), "the token has expired"),
            (TokenRefused::Token(Why::Audience), "its audience is not this API's"),
            (TokenRefused::NoClient, "no client of this API has its claims"),
        ] {
            let said = format!(", error=\"invalid_token\", error_description=\"{sentence}\"");
            assert_eq!(api_refusal(Some(refused)), unauthorized(&said));
        }
        let later = "the keys of the identity provider are not here yet";
        assert_eq!(api_refusal(Some(TokenRefused::NoKeys)), (503, later.to_string(), "Retry-After", "10".to_string()));
    }

    #[test]
    fn a_read_token_beside_a_refused_token_does_not_write() {
        let clients = token_clients("read", true);
        let old = token_of("crm", -600);
        let refused = client_named(&clients, ["the-read-token", old.as_str()].into_iter()).err();
        assert_eq!(refused, Some(TokenRefused::Token(Why::Expired)));
        let who = Presented { client: None, write: false, read: true, approves: false, refused };
        assert_eq!(api_door(&who, Some("POST /orders"), true), ApiDoor::Unknown);
        assert_eq!(api_door(&who, Some("GET /stock"), false), ApiDoor::Open(None));
    }

    #[test]
    fn refused_tokens_are_said_once_a_minute_for_each_reason() {
        let start = std::time::Instant::now();
        let after = |secs| start + Duration::from_secs(secs);
        let mut refused = RefusedTokens::new();
        let add = |refused: &mut RefusedTokens, why: TokenRefused| {
            refused.entry(why.to_string()).or_default().count += 1;
        };
        let (expired, nobody) = (TokenRefused::Token(Why::Expired), TokenRefused::NoClient);
        add(&mut refused, expired);
        add(&mut refused, expired);
        let line = |count: u64, why: TokenRefused| format!("[vejas] api tokens: {count} refused: {why}");
        assert_eq!(refused_token_lines(&mut refused, start), [line(2, expired)]);
        add(&mut refused, expired);
        add(&mut refused, nobody);
        // another reason has its own minute
        assert_eq!(refused_token_lines(&mut refused, after(1)), [line(1, nobody)]);
        assert!(refused_token_lines(&mut refused, after(59)).is_empty());
        assert_eq!(refused_token_lines(&mut refused, after(60)), [line(1, expired)]);
        assert!(refused_token_lines(&mut refused, after(600)).is_empty());
    }

    #[test]
    fn a_line_of_refused_tokens_reaches_the_log_whole() {
        use Why::*;
        let whys = [
            TooLong, Parts, Header, Algorithm(None), Algorithm(Some("HS256")), Algorithm(Some("none")), Critical,
            UnknownKey, Signature, Payload, Issuer, Audience, NoExpiry, Expired, NotBeforeUnread, NotYet,
        ];
        for why in whys.into_iter().map(TokenRefused::Token).chain([TokenRefused::NoKeys, TokenRefused::NoClient]) {
            let line = format!("[vejas] api tokens: 12 refused: {why}");
            assert_eq!(crate::log_line(&line), line);
        }
    }

    /// The loop of `main` says what a minute's line still owes.
    #[test]
    fn the_loop_says_the_refusals_that_are_owed() {
        refused_tokens().entry("owed, in a test".into()).or_default().count = 3;
        api_token_keys_look_if_due();
        assert_eq!(refused_tokens()["owed, in a test"].count, 0);
    }
}
