//! Who may do what: tokens, agents' limits and gates.

use super::*;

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
const OPEN_READS: [&str; 3] = ["/healthz", "/", "/panel"];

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
    request.headers().iter().any(|h| {
        h.field.equiv("authorization")
            && h.value
                .as_str()
                .split_once(' ')
                .is_some_and(|(scheme, t)| scheme.eq_ignore_ascii_case("bearer") && ct_eq(t, token))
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
             repository and deploys it.",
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
        for path in ["/healthz", "/", "/panel"] {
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
