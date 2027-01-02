//! Requests, limits, routes and the HTTP server.

use super::*;
use vejas_connector::environment;
use vejas_connector::names::{self, Record};

/// The answer to what could not be read of what runs: `code` with why, and
/// for a cluster whose versions are not read yet, 503, to be asked again in a
/// second (ADR-0021).
pub(crate) fn failed(request: tiny_http::Request, code: u16, why: String) {
    if why != versions::NOT_READ {
        return respond(request, code, why, "text/plain");
    }
    unavailable(request, why)
}

/// Whether what answers a request shows the content of messages.
fn shows_messages(get: bool, path: &str) -> bool {
    match get {
        true => matches!(path, "/dlq" | "/events" | "/traces" | "/preview" | "/surface/canary") || path.starts_with("/traces/"),
        false => matches!(path, "/events/golden" | "/surface/replay" | "/surface/timetravel" | "/surface/canary/start"),
    }
}

/// A read without its credential: 401, and the realm that says which one.
fn unauthorized_read(request: tiny_http::Request) {
    let header = |name: &[u8], value: &str| tiny_http::Header::from_bytes(name, value.as_bytes()).unwrap();
    let _ = request.respond(
        tiny_http::Response::from_string(READS_CLOSED)
            .with_status_code(401)
            .with_header(header(b"Content-Type", "text/plain"))
            .with_header(header(b"WWW-Authenticate", READ_CHALLENGE)),
    );
}

/// An answer that is not there yet: 503, asked again in a second.
pub(crate) fn unavailable(request: tiny_http::Request, why: String) {
    again(request, json!({"error": why}).to_string())
}

/// 503 with `body`, to be asked again in a second.
pub(crate) fn again(request: tiny_http::Request, body: String) {
    let header = |name: &[u8], value: &[u8]| tiny_http::Header::from_bytes(name, value).unwrap();
    let _ = request.respond(
        tiny_http::Response::from_string(body)
            .with_status_code(503)
            .with_header(header(b"Content-Type", b"application/json"))
            .with_header(header(b"Retry-After", b"1")),
    );
}

/// The answer to a shown run that gave nothing: `code` with why, and 503, to
/// be asked again in a second, when the runs had no room for it.
fn not_shown(request: tiny_http::Request, code: u16, why: String) {
    if budget::crowded() {
        return again(request, json!({"error": why}).to_string());
    }
    failed(request, code, why)
}

/// An answer of the runtime's own: one that says an error is masked as the
/// trace record is.
pub(crate) fn respond(request: tiny_http::Request, code: u16, body: String, ctype: &str) {
    let body = if code >= 400 { refusal(body, ctype) } else { body };
    answer(request, code, body.into_bytes(), ctype)
}

/// `200 ready`, or `503 not ready: <why>`, which no cache keeps.
fn answer_ready(request: tiny_http::Request) {
    let (code, body) = match ready::not_ready() {
        None => (200, "ready".to_string()),
        Some(why) => (503, format!("not ready: {why}")),
    };
    let header = |name: &[u8], value: &[u8]| tiny_http::Header::from_bytes(name, value).unwrap();
    let _ = request.respond(
        tiny_http::Response::from_string(body)
            .with_status_code(code)
            .with_header(header(b"Content-Type", b"text/plain"))
            .with_header(header(b"Cache-Control", b"no-store")),
    );
}

/// A text, or the `error` of a document, as it is shown.
fn refusal(body: String, ctype: &str) -> String {
    if ctype.starts_with("text/") {
        return record::shown().error(&body);
    }
    match serde_json::from_str::<Value>(&body) {
        Ok(mut doc) if doc["error"].is_string() => {
            doc["error"] = record::shown().error(doc["error"].as_str().unwrap_or_default()).into();
            doc.to_string()
        }
        _ => body,
    }
}

/// An answer as it is given: what an `api` flow answers is the flow's.
fn answer(request: tiny_http::Request, code: u16, body: Vec<u8>, ctype: &str) {
    let header = tiny_http::Header::from_bytes(&b"Content-Type"[..], ctype.as_bytes()).unwrap();
    let _ = request.respond(
        tiny_http::Response::from_data(body)
            .with_status_code(code)
            .with_header(header),
    );
}

/// An answer under the type that the flow gives (ADR-0054).
fn answer_as(request: tiny_http::Request, code: u16, body: Vec<u8>, ctype: &str) {
    let mut response = tiny_http::Response::from_data(body).with_status_code(code);
    for (name, value) in headers_of(ctype) {
        response = response.with_header(tiny_http::Header::from_bytes(name.as_bytes(), value.as_bytes()).unwrap());
    }
    let _ = request.respond(response);
}

/// What goes with an answer of that type: a browser reads it as that type and
/// no other. What can hold a script, HTML and XML, it shows as a page of
/// another site: its scripts run, and read nothing of what this server gives.
pub(crate) fn headers_of(ctype: &str) -> Vec<(&'static str, &str)> {
    let mut headers = vec![("Content-Type", ctype), ("X-Content-Type-Options", "nosniff")];
    let essence = ctype.split(';').next().unwrap_or_default().trim().to_ascii_lowercase();
    if essence.ends_with("html") || essence.ends_with("xml") {
        let apart = "sandbox allow-downloads allow-forms allow-modals allow-popups allow-scripts";
        headers.push(("Content-Security-Policy", apart));
    }
    headers
}

/// A request's body as it came, for an `api` flow. The server bounds it
/// (`http_limits`): a body past the bound, one too slow to arrive or one cut
/// short is an answer, never a body handed to the flow truncated.
pub(crate) fn read_raw_body(request: &mut tiny_http::Request) -> Result<Vec<u8>, (u16, String)> {
    let mut body = Vec::new();
    match request.as_reader().read_to_end(&mut body) {
        Ok(_) => Ok(body),
        Err(e) => Err(body_error(&e)),
    }
}

/// The answer to a body that could not be read.
pub(crate) fn body_error(e: &std::io::Error) -> (u16, String) {
    if let Some(too) = e.get_ref().and_then(|e| e.downcast_ref::<tiny_http::BodyTooLarge>()) {
        return (413, json!({"error": too.to_string()}).to_string());
    }
    match e.kind() {
        std::io::ErrorKind::TimedOut | std::io::ErrorKind::WouldBlock => {
            (408, json!({"error": "the request body did not arrive in time"}).to_string())
        }
        _ => (400, json!({"error": format!("the request body could not be read: {e}")}).to_string()),
    }
}

/// What one HTTP client may cost the panel and `api` server: the largest body
/// (VEJAS_HTTP_MAX_BODY_BYTES, 8 MiB), how long a read, a write, a request head
/// and a body may take (VEJAS_HTTP_TIMEOUT_SECS, 30), and the connections served
/// at once (VEJAS_HTTP_MAX_CONNECTIONS, 512). Within that timeout, a request's
/// head arrives in VEJAS_HTTP_HEAD_TIMEOUT_SECS (10) from its first byte, a
/// connection waits VEJAS_HTTP_IDLE_TIMEOUT_SECS (15) at most for a request,
/// once accepted and after each answer, and a body pauses
/// VEJAS_HTTP_BODY_PAUSE_SECS (10) at most. A value that is not a number, or is
/// 0, keeps the default; one past the cap (1 GiB, a day, 65536) is the cap. The
/// connections of one client address are bounded apart
/// (VEJAS_HTTP_MAX_CONNECTIONS_PER_ADDRESS, half the connections; 0: none),
/// and so are its requests in flight (`request_share`).
/// With the runtime's limit on open files, `open_files`, the connections are
/// no more than its descriptors hold (`connections_within`).
pub(crate) fn http_limits(get: impl Fn(&str) -> Option<String>, open_files: Option<u64>) -> tiny_http::Limits {
    let num = |k: &str| {
        let most = environment::bounds(k).1;
        get(k).and_then(|v| v.trim().parse::<u64>().ok()).filter(|n| *n > 0).map(|n| n.min(most))
    };
    let mut limits = tiny_http::Limits::default();
    if let Some(n) = num("VEJAS_HTTP_MAX_BODY_BYTES") {
        limits.max_body_bytes = usize::try_from(n).unwrap_or(usize::MAX);
    }
    if let Some(n) = num("VEJAS_HTTP_TIMEOUT_SECS") {
        limits.timeout = Some(Duration::from_secs(n));
    }
    if let Some(n) = num("VEJAS_HTTP_MAX_CONNECTIONS") {
        limits.max_connections = usize::try_from(n).unwrap_or(usize::MAX);
    }
    if let Some(n) = num("VEJAS_HTTP_HEAD_TIMEOUT_SECS") {
        limits.head_timeout = Some(Duration::from_secs(n));
    }
    if let Some(n) = num("VEJAS_HTTP_IDLE_TIMEOUT_SECS") {
        limits.idle_timeout = Some(Duration::from_secs(n));
    }
    if let Some(n) = num("VEJAS_HTTP_BODY_PAUSE_SECS") {
        limits.body_pause_timeout = Some(Duration::from_secs(n));
    }
    if let Some(files) = open_files {
        limits.max_connections = limits.max_connections.min(connections_within(files));
    }
    // One client address holds half the connections at most, so that it never
    // holds them all; 0 sets no share. Behind a proxy every client comes from
    // the proxy's address: there, 0, and the proxy bounds its clients.
    limits.max_connections_per_address = match get("VEJAS_HTTP_MAX_CONNECTIONS_PER_ADDRESS")
        .and_then(|v| v.trim().parse::<u64>().ok())
    {
        Some(n) => usize::try_from(n.min(environment::bounds("VEJAS_HTTP_MAX_CONNECTIONS_PER_ADDRESS").1)).unwrap_or(usize::MAX),
        None => (limits.max_connections / 2).max(1),
    };
    limits
}

/// The descriptors the runtime keeps for its own work out of `open_files`,
/// its limit on open files: the bus, its units, the commands they start, the
/// files they write and the connections its connectors open. A quarter of the
/// limit, and at least 256 (half of it at most). A runtime of 38 units, 30
/// flows and 8 connectors, held 9 at rest and 17 while four exec commands
/// ran: the bus is one connection (ADR-0035), and a running command holds
/// two pipes. The rest is for commands that come in bursts and for the
/// connections of `http-in` connectors, which their own `MAX_CONNECTIONS`
/// bounds apart.
pub(crate) fn descriptor_reserve(open_files: u64) -> u64 {
    (open_files / 4).max(256.min(open_files / 2))
}

/// The connections the HTTP server may hold at once with `open_files`
/// descriptors: two each (the socket and a second handle on it), out of what
/// `descriptor_reserve` leaves; one at least.
pub(crate) fn connections_within(open_files: u64) -> usize {
    let left = open_files.saturating_sub(descriptor_reserve(open_files));
    usize::try_from(left / 2).unwrap_or(usize::MAX).max(1)
}

/// The runtime's soft limit on open files, as it stands once raised at start
/// (`raise_open_files`); none where it cannot be read.
pub(crate) fn open_files_limit() -> Option<u64> {
    nix::sys::resource::getrlimit(nix::sys::resource::Resource::RLIMIT_NOFILE).ok().map(|(soft, _)| soft)
}

/// The requests one client address may have in flight at once, out of
/// `slots` (`VEJAS_HTTP_MAX_INFLIGHT`): a quarter of them, one at least, and
/// no more than the connections the address may hold, `per_address`. With no
/// share of connections (`VEJAS_HTTP_MAX_CONNECTIONS_PER_ADDRESS` 0), no
/// share of requests either: 0.
pub(crate) fn request_share(slots: usize, per_address: usize) -> usize {
    match per_address {
        0 => 0,
        n => (slots / 4).max(1).min(n),
    }
}

/// The headers an `api` flow is given unasked (ADR-0039): what the request
/// is and where it comes from, none of which carries a credential.
pub(crate) const API_HEADERS_GIVEN: [&str; 6] = ["accept", "content-type", "idempotency-key", "user-agent", "x-correlation-id", "x-request-id"];

/// The headers of a request as an `api` flow sees them (ADR-0039): those of
/// [`API_HEADERS_GIVEN`] and those its `API_HEADERS` literal names, in lower
/// case, a repeated one joined with ", ". A header whose name reads as a
/// credential is withheld even when `API_HEADERS` names it, and the trace
/// record, open to read, masks the value of each one the list names
/// (`request_recorded`). The name is read as the request and as the flow
/// write it, since camelCase tells in one only (`X-MfaCode`, `x-mfacode`).
/// A name is withheld when any of its spellings reads as one, each the
/// request sends and each the list has. The names withheld come back apart,
/// in lower case.
pub(crate) fn request_headers(headers: &[(String, String)], wanted: &[String]) -> (Value, Vec<String>) {
    let named = |field: &str| wanted.iter().any(|written| written.eq_ignore_ascii_case(field));
    let credentials: Vec<String> = headers
        .iter()
        .map(|(field, _)| field.as_str())
        .filter(|field| named(field))
        .chain(wanted.iter().map(String::as_str))
        .filter(|name| header_carries_credential(name))
        .map(str::to_ascii_lowercase)
        .collect();
    let mut out = serde_json::Map::new();
    let mut withheld = Vec::new();
    for (field, value) in headers {
        let name = field.to_ascii_lowercase();
        let given = API_HEADERS_GIVEN.contains(&name.as_str()) || named(field) && !credentials.contains(&name);
        if !given {
            if named(field) && !withheld.contains(&name) {
                withheld.push(name);
            }
            continue;
        }
        match out.get_mut(&name) {
            Some(Value::String(seen)) => {
                seen.push_str(", ");
                seen.push_str(value);
            }
            _ => {
                out.insert(name, Value::String(value.clone()));
            }
        }
    }
    (Value::Object(out), withheld)
}

/// The request as the record keeps it: the value of a header the flow named
/// in `API_HEADERS` masked, since no list of names tells every credential
/// apart, those of [`API_HEADERS_GIVEN`] as sent, and the names of those it
/// named and was not given in `withheld_headers`.
pub(crate) fn request_recorded(request: &Value, withheld: &[String]) -> Value {
    let mut recorded = request.clone();
    if let Some(headers) = recorded.get_mut("headers").and_then(Value::as_object_mut) {
        for (name, value) in headers.iter_mut() {
            if !API_HEADERS_GIVEN.contains(&name.as_str()) {
                *value = Value::String(record::MASKED.into());
            }
        }
    }
    if !withheld.is_empty() {
        recorded["withheld_headers"] = json!(withheld);
    }
    recorded
}

/// The headers a flow names in its `API_HEADERS` literal, as it writes them:
/// none when it has no such list.
pub(crate) fn api_headers_wanted(prog: &vjs::Program) -> Vec<String> {
    prog.surface
        .iter()
        .find(|e| e.name == "API_HEADERS")
        .and_then(|e| e.value.as_array())
        .map(|names| names.iter().filter_map(Value::as_str).map(str::to_string).collect())
        .unwrap_or_default()
}

/// A request's JSON body, Null when it has none. One that is not JSON, is
/// cut, too long or too slow is not read: the route says why.
pub(crate) fn read_body(request: &mut tiny_http::Request) -> Result<Value, String> {
    let mut body = Vec::new();
    if let Err(e) = request.as_reader().read_to_end(&mut body) {
        return Err(format!("the request body could not be read: {e}"));
    }
    if body.iter().all(u8::is_ascii_whitespace) {
        return Ok(Value::Null);
    }
    serde_json::from_slice(&body).map_err(|e| format!("the request body is not JSON: {e}"))
}

/// The request's body, or the 400 that says why it is not read.
macro_rules! body_of {
    ($request:ident) => {
        match read_body(&mut $request) {
            Ok(body) => body,
            Err(why) => return respond($request, 400, why, "text/plain"),
        }
    };
}

/// Refuse (422) a body with another field than the route's (`only_fields`).
macro_rules! fields_of {
    ($request:ident, $body:expr, $fields:expr) => {
        if let Err(why) = only_fields(&$body, $fields) {
            return respond($request, 422, why, "text/plain");
        }
    };
}

/// A parameter of the query, its percent escapes read.
pub(crate) fn qparam(url: &str, key: &str) -> Option<String> {
    query(url).find(|(k, _)| *k == key).and_then(|(_, v)| metrics::percent_decoded(v))
}

/// The query's parameters as they were sent.
fn query(url: &str) -> impl Iterator<Item = (&str, &str)> {
    url.split_once('?').into_iter().flat_map(|(_, q)| q.split('&')).filter_map(|pair| pair.split_once('='))
}

pub(crate) fn handle_request(mut request: tiny_http::Request, registry: Registry, root: PathBuf) {
    #[cfg(feature = "test-faults")]
    faults::request(request.url());
    // what this thread ran for the request before says nothing of this one
    budget::not_crowded();
    // when the request came, for an `api` flow's `received()`: as the server
    // noted it, before its body (a small one is read before the request is
    // handed here)
    let came = millis_of(request.received_at());
    let method = request.method().clone();
    let url = request.url().to_string();
    let path_only = url.split('?').next().unwrap_or("").to_string();
    // The public mode (ADR-0041) serves the console's reads and nothing else,
    // before any credential is looked at: the same 404 for a write, `/mcp`, an
    // `api` flow, a route that is not listed and one that does not exist.
    // a balancer may probe with HEAD
    let get = method == tiny_http::Method::Get || (method == tiny_http::Method::Head && path_only == "/readyz");
    if public::on() && !public::allows(get, &path_only) {
        return respond(request, 404, "not found".into(), "text/plain");
    }
    // The name the request asks for, then the page a write comes from; an
    // `api` flow's page is looked at once its route is known. A public runtime
    // serves its reads to all.
    if !public::on() {
        // what an orchestrator asks by address
        if path_only != "/healthz" && path_only != "/readyz" {
            if let Some(why) = pages::strange_name(&request) {
                return respond(request, 403, why, "text/plain");
            }
        }
        if path_only == "/mcp" || (!is_read_method(&method) && !path_only.starts_with("/api/")) {
            if let Some(why) = pages::strange_page(&request) {
                return respond(request, 403, why, "text/plain");
            }
        }
    }
    // `/mcp` has a door of its own (ADR-0045 point 7): in governed mode it takes
    // the agent's credential only. The agent's credential opens nothing else:
    // every other route refuses it, a read, an `api` flow and a human's route
    // included.
    if path_only == "/mcp" {
        return serve_mcp(request, &registry, &root);
    }
    if agent_token().is_some_and(|t| bearer_authorized(&request, &t)) {
        agent_trace(&agent_request(&root, &method_str(&method), &path_only), AgentOutcome::Closed);
        return respond(request, 403, AGENT_ONLY_MCP.into(), "text/plain");
    }
    // With VEJAS_API_CLIENTS_FILE set, `/api/...` has one door of its own
    // (ADR-0049), further down: the two doors below let it through.
    let clients = api_clients().filter(|_| path_only.starts_with("/api/"));
    // With VEJAS_READ_TOKEN set a read asks for a credential (ADR-0048). Here,
    // before any route is named: one added later is closed too.
    if clients.is_none()
        && is_read_method(&method)
        && read_refused(
            &path_only,
            read_token().as_deref(),
            write_token().as_deref(),
            |token| bearer_authorized(&request, token),
            approval_authorized(&request),
        )
    {
        return unauthorized_read(request);
    }
    // Optional write protection: when VEJAS_TOKEN is set, every MUTATING request
    // requires `Authorization: Bearer <token>`. A mutation is any non-read method
    // — POST (the whole built-in surface but /mcp, gated above), and
    // PUT/PATCH/DELETE on the /api flow surface. GET/HEAD are reads, the read
    // door's above (they expose no secret values by design) — with ONE exception
    // handled in the /api branch: a read-method flow that emits to the bus is
    // itself a write, and is gated there.
    // (Finding A: the earlier gate keyed on the POST verb, so `api "DELETE /x"` and
    // an emitting `api "GET /x"` slipped past — a bus write with no token.)
    let wtoken = write_token();
    if let Some(tok) = &wtoken {
        if clients.is_none()
            && !is_read_method(&method)
            && !bearer_authorized(&request, tok)
            && !(is_human_route(&path_only) && approval_authorized(&request))
        {
            return respond(
                request,
                401,
                "unauthorized: send VEJAS_TOKEN as a bearer token in the Authorization header".into(),
                "text/plain",
            );
        }
    }
    // Who to attribute a mutation to in the audit (ADR-0030) — the proxy-supplied
    // X-Vejas-Actor, else "panel". Extracted once; the immutable borrow ends here.
    let actor = header_actor(&request, "panel");
    // ── HTTP API surface: flows declared `api "VERB /path"`, served under /api/ ──
    let who = clients.as_deref().map(|clients| presented(clients, &request));
    let refused = who.as_ref().and_then(|who| who.refused);
    // the same answer whether or not a route is there
    if who.as_ref().is_some_and(|who| !who.known()) {
        return api_unauthorized(request, refused);
    }
    if path_only == "/api/openapi.json" {
        let only = match who.as_ref().map(|who| (who, api_door(who, None, !is_read_method(&method)))) {
            None => None,
            // a client reads of its own routes only
            Some((who, ApiDoor::Open(caller))) => caller.and(who.client),
            Some(_) => return api_unauthorized(request, refused),
        };
        return match openapi_json(&root, only) {
            Ok(doc) => respond(request, 200, doc.to_string(), "application/json"),
            Err(why) => failed(request, 500, why),
        };
    }
    if let Some(rel) = path_only.strip_prefix("/api/") {
        let m = method_str(&method);
        return match match_api_route(&root, &m, rel) {
            Err(why) => failed(request, 500, why),
            Ok(Some((file, params, recorded_path, flow, declared))) => {
                // Finding A (volet-2, +A'/A''): a read-method route that writes the
                // bus — via emit OR a service invoke — is a mutation; gate it. A
                // pure read-only flow (no emit, no invoke) stays open, as does a
                // writing read once authorized.
                let emitting_read =
                    is_read_method(&method) && flow.prog.as_ref().is_ok_and(|prog| prog.writes_bus());
                let caller = match who.as_ref().map(|who| api_door(who, Some(&declared), !is_read_method(&method) || emitting_read)) {
                    None => None,
                    Some(ApiDoor::Open(caller)) => Some(caller),
                    Some(ApiDoor::Unknown) => return api_unauthorized(request, refused),
                    Some(ApiDoor::NotYours) => {
                        let why = json!({"error": "this route is not one of this client's", "route": declared});
                        return respond(request, 403, why.to_string(), "application/json");
                    }
                };
                if !public::on() && (!is_read_method(&method) || emitting_read) {
                    if let Some(why) = pages::strange_api_page(&request) {
                        return respond(request, 403, why, "text/plain");
                    }
                }
                if let Some(tok) = &wtoken {
                    if who.is_none()
                        && emitting_read
                        && !bearer_authorized(&request, tok)
                    {
                        return respond(
                            request,
                            401,
                            "unauthorized: this endpoint writes to the bus; send VEJAS_TOKEN as a bearer token in the Authorization header".into(),
                            "text/plain",
                        );
                    }
                }
                let params: serde_json::Map<String, Value> =
                    params.into_iter().map(|(k, v)| (k, Value::String(v))).collect();
                let mut given = json!({
                    "method": m,
                    "path": format!("/{rel}"),
                    "params": params.clone(),
                    "query": parse_query(&url),
                });
                // who called: a client's name, or null for another credential
                if let Some(caller) = caller {
                    given["caller"] = json!(caller);
                }
                let headers = request
                    .headers()
                    .iter()
                    .map(|h| (h.field.as_str().as_str().to_string(), h.value.as_str().to_string()))
                    .collect();
                let body = match read_raw_body(&mut request) {
                    Ok(body) => body,
                    Err((code, e)) => return respond(request, code, e, "application/json"),
                };
                let call = ApiCall { body, params, headers, request: given, recorded_path, received: came };
                let incoming = request_trace(&request);
                let (code, out, reply) = run_api_flow(&root, &file, &flow, call, &m, incoming);
                if code == 503 && budget::crowded() {
                    return again(request, out);
                }
                match reply {
                    Some(reply) => {
                        let bytes = reply.bytes.unwrap_or_else(|| out.into_bytes());
                        answer_as(request, code, bytes, &reply.content_type)
                    }
                    None => answer(request, code, out.into_bytes(), "application/json"),
                }
            }
            Ok(None) if who.as_ref().is_some_and(|who| api_door(who, None, !is_read_method(&method)) == ApiDoor::Unknown) => {
                api_unauthorized(request, refused)
            }
            Ok(None) => respond(
                request,
                404,
                json!({"error": "no API route", "method": m, "path": format!("/{rel}")}).to_string(),
                "application/json",
            ),
        };
    }

    // A parameter that cannot be read is refused, not looked up as it came.
    if query(&url).any(|(_, v)| metrics::percent_decoded(v).is_none()) {
        let why = "the query holds a % that begins no escape, or text that is not UTF-8";
        return respond(request, 400, why.into(), "text/plain");
    }

    // until every secret had an answer, a message could show one as it is
    if shows_messages(method == tiny_http::Method::Get, &path_only) {
        if let Some(why) = secrets::withheld(public::on()) {
            return unavailable(request, why);
        }
    }

    // The trace record (ADR-0034, lot B): one trace by its id, or the traces a
    // search finds. Reads, open like /events and /dlq.
    if method == tiny_http::Method::Get {
        let found = if path_only == "/traces" {
            // a `+` sent as such is a space, as a form writes it
            Some(match qparam(&url.replace('+', " "), "search") {
                Some(text) if public::on() && text.chars().count() > public::SEARCH_MAX_CHARS => {
                    Err((400, format!("a search is {} characters at most here", public::SEARCH_MAX_CHARS)))
                }
                Some(text) => trace_search(
                    &text,
                    qparam(&url, "limit")
                        .and_then(|l| l.parse().ok())
                        .unwrap_or(20)
                        .min(if public::on() { public::SEARCH_LIMIT_MAX } else { usize::MAX }),
                ),
                None => Err((400, "GET /traces/{trace id}, or GET /traces?search=<text>".into())),
            })
        } else {
            path_only.strip_prefix("/traces/").map(|id| {
                if public::on() && id.chars().count() > public::TRACE_ID_MAX_CHARS {
                    Err((400, "not a trace id".into()))
                } else {
                    trace_view(&root, id, traces::PAGE)
                }
            })
        };
        if let Some(found) = found {
            return match found {
                Ok(v) => respond(request, 200, v.to_string(), "application/json"),
                Err((code, e)) => respond(request, code, e, "text/plain"),
            };
        }
    }

    // A person's proposal, from the panel: what `vejas_propose` takes, into the
    // same queue (ADR-0024). The write gate above holds it, and no
    // `approval_gate`: governed mode is what it is for.
    if method == tiny_http::Method::Post && path_only == "/proposals" {
        let body = body_of!(request);
        fields_of!(request, body, &["kind", "payload", "evidence"]);
        let Some(kind) = body["kind"].as_str() else {
            return respond(request, 422, "kind required".into(), "text/plain");
        };
        let payload = &body["payload"];
        let text_of = |key: &str| payload[key].as_str().unwrap_or_default();
        return match submit_proposal(&root, kind, payload.clone(), &actor, body["evidence"].clone()) {
            Ok(made) => {
                let made = warned(made, &root, text_of("file"), text_of("candidate"));
                respond(request, 200, proposal_shown(made, &record::shown()).to_string(), "application/json")
            }
            Err(e) => failed(request, 422, e),
        };
    }

    // Proposal approve/reject (ADR-0024): dynamic /proposals/{id}/{approve|reject},
    // gated by the DISTINCT approval credential the agent does not hold.
    if method == tiny_http::Method::Post {
        if let Some(rest) = path_only.strip_prefix("/proposals/") {
            let Some((id, action)) = rest.rsplit_once('/') else {
                return respond(request, 400, "use /proposals/{id}/approve|reject".into(), "text/plain");
            };
            let approve = match action {
                "approve" => true,
                "reject" => false,
                _ => return respond(request, 400, "action must be approve or reject".into(), "text/plain"),
            };
            match approval_token() {
                None => {
                    return respond(request, 403,
                        "approval requires VEJAS_APPROVAL_TOKEN (a credential distinct from VEJAS_TOKEN and from the agent's)".into(),
                        "text/plain");
                }
                Some(_) if !approval_authorized(&request) => {
                    return respond(request, 401, "unauthorized: X-Approval-Token required".into(), "text/plain");
                }
                Some(_) => {}
            }
            // what the person read: the SHA-256 of the change shown (ADR-0024)
            let shown = if approve { body_of!(request)["diff_sha256"].as_str().map(str::to_string) } else { None };
            return match decide_proposal(&registry, &root, id, approve, &actor, shown.as_deref()) {
                Ok(v) => respond(request, 200, proposal_shown(v, &record::shown()).to_string(), "application/json"),
                Err(Refused(code, e)) => respond(request, code, e, "text/plain"),
            };
        }
    }

    // A public page reads code, and only code: a `.vjs` of a flow, a service
    // or a connector. Samples, manifests in JSON and packages stay out.
    if public::on() {
        let named = match path_only.as_str() {
            "/file" => Some(qparam(&url, "path")),
            "/shape" | "/rules" => Some(qparam(&url, "file")),
            _ => None,
        };
        if let Some(named) = named {
            if !named.is_some_and(|f| public::file_allowed(&root, &f) && !holds_a_credential(&root, &f)) {
                return respond(request, 404, "not found".into(), "text/plain");
            }
        }
    }

    match (method, path_only.as_str()) {
        // in governed mode the queue is read with a credential, an operator's
        // or a person's (ADR-0045 point 8)
        (tiny_http::Method::Get, path)
            if (path == "/proposals" || path.starts_with("/proposals/")) && require_approval() && !queue_reader(&request) =>
        {
            respond(request, 401, QUEUE_CLOSED.into(), "text/plain")
        }
        (tiny_http::Method::Get, "/proposals") => match reconcile_and_list(&root) {
            Ok(list) => respond(request, 200, json!({"proposals": proposals_shown(list)}).to_string(), "application/json"),
            Err(e) => respond(request, 500, e, "text/plain"),
        },
        (tiny_http::Method::Get, path) if path.starts_with("/proposals/") => {
            match proposal_whole(&root, path.strip_prefix("/proposals/").unwrap_or_default()) {
                Ok(Some(entry)) => respond(request, 200, entry.to_string(), "application/json"),
                Ok(None) => respond(request, 404, "the queue holds no proposal of this id".into(), "text/plain"),
                Err(e) => respond(request, 500, e, "text/plain"),
            }
        }
        (tiny_http::Method::Get, "/") | (tiny_http::Method::Get, "/panel") => respond(
            request,
            200,
            panel_html(),
            "text/html; charset=utf-8",
        ),
        (tiny_http::Method::Get, "/healthz") => respond(request, 200, "ok".into(), "text/plain"),
        (tiny_http::Method::Get | tiny_http::Method::Head, "/readyz") => answer_ready(request),
        (tiny_http::Method::Get, "/evictions") => respond(
            request,
            200,
            json!({ "evictions": versions::recent_evictions() }).to_string(),
            "application/json",
        ),
        (tiny_http::Method::Get, "/metrics") => {
            // Prometheus exposition. Gauges (unit/kind/restarts) come live from
            // the supervision registry; counters & histograms from the metrics
            // module accumulated on the flow hot path.
            let gauges: Vec<metrics::Gauge> = {
                forget_removed(&registry);
                let reg = registry.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
                reg.values()
                    .map(|h| {
                        let kind = match h.spec.kind {
                            Kind::Connector => "connector",
                            Kind::Flow => "flow",
                            Kind::Detect => "detect",
                        };
                        let st = h.state.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
                        let health = health::view(&h.spec.name, &st.status, &st.last_error).health;
                        metrics::Gauge { unit: h.spec.name.clone(), kind, restarts: st.restarts, health }
                    })
                    .collect()
            };
            respond(
                request,
                200,
                metrics::render(&gauges),
                "text/plain; version=0.0.4",
            )
        }
        (tiny_http::Method::Get, "/topology") => respond(
            request,
            200,
            shown_paths(&root, as_shown(topology_json(&registry, &root))).to_string(),
            "application/json",
        ),
        (tiny_http::Method::Get, "/graph") => match graph_json(&root) {
            Ok(graph) => respond(request, 200, shown_paths(&root, graph).to_string(), "application/json"),
            Err(why) => failed(request, 500, why),
        },
        (tiny_http::Method::Get, "/surface") => {
            let surface = match surface_json(&root) {
                Ok(surface) => surface,
                Err(why) => return failed(request, 500, why),
            };
            // A public page is shown the literals masked here, by the record's
            // masks (ADR-0017), never by the browser alone (ADR-0041).
            let surface = if public::on() { shown_paths(&root, record::shown().json(&surface)) } else { surface };
            respond(request, 200, surface.to_string(), "application/json")
        }
        (tiny_http::Method::Get, "/events") => {
            // `flow%3Aorder_sync`, as a browser encodes it, is `flow:order_sync`
            let flow = qparam(&url, "flow");
            let body = match flow.as_deref() {
                Some(unit) if qparam(&url, "paths").as_deref() == Some("1") => events_with_paths_json(unit),
                unit => events_json(unit),
            };
            respond(request, 200, body, "application/json")
        }
        (tiny_http::Method::Post, "/events/golden") => {
            // Curate a golden test from a real event (candidate 4.4). Writes a
            // repo file, so cluster mode refuses it (golden tests go via git).
            if let Err(e) = approval_gate() {
                return respond(request, 409, e, "text/plain");
            }
            if let Err(e) = cluster_write_guard() {
                return respond(request, 409, e, "text/plain");
            }
            let body = body_of!(request);
            let (Some(flow), Some(seq)) = (body["flow"].as_str(), body["seq"].as_u64()) else {
                return respond(request, 400, "need flow+seq".into(), "text/plain");
            };
            match golden_from_event(&root, flow, seq, body["ts"].as_u64()) {
                Ok(out) => respond(request, 200, out.to_string(), "application/json"),
                Err(Refused(code, why)) => respond(request, code, why, "text/plain"),
            }
        }
        // a public runtime makes no stream to answer a read: none yet is none
        (tiny_http::Method::Get, "/dlq") if public::on() && !dlq_exists() => {
            respond(request, 200, json!({"dead_letters": [], "letters": 0}).to_string(), "application/json")
        }
        (tiny_http::Method::Get, "/dlq") => match dlq_list(if public::on() { public::DEAD_LETTERS_SHOWN } else { 200 }) {
            Ok((l, letters)) => respond(request, 200, json!({"dead_letters": l, "letters": letters}).to_string(), "application/json"),
            Err(e) => respond(request, 500, e, "text/plain"),
        },
        (tiny_http::Method::Post, "/dlq/replay") => {
            if let Err((code, e)) = dlq_http_gate(&request) {
                return respond(request, code, e, "text/plain");
            }
            let asked = match Asked::read(&body_of!(request)) {
                Ok(asked) => asked,
                Err(why) => return respond(request, 400, why, "text/plain"),
            };
            match dlq_replay(&root, &registry, &asked, &actor) {
                Ok(v) => respond(request, 200, v.to_string(), "application/json"),
                Err(e) => respond(request, 422, e, "text/plain"),
            }
        }
        (tiny_http::Method::Post, "/units/start") => {
            if let Err((code, e)) = dlq_http_gate(&request) {
                return respond(request, code, e, "text/plain");
            }
            let body = body_of!(request);
            fields_of!(request, body, &["unit", "from"]);
            match start_unit(&body, &actor) {
                Ok(v) => respond(request, 200, v.to_string(), "application/json"),
                Err((code, e)) => respond(request, code, e, "text/plain"),
            }
        }
        (tiny_http::Method::Post, "/hold/release") | (tiny_http::Method::Post, "/hold/probe") => {
            if let Err((code, e)) = hold_http_gate(&request) {
                return respond(request, code, e, "text/plain");
            }
            let body = body_of!(request);
            let release = path_only == "/hold/release";
            // `flow` says the same, from when only flows held
            let unit = body.get("unit").or_else(|| body.get("flow")).and_then(|v| v.as_str());
            match hold_act(&registry, unit, release, &actor) {
                Ok(v) => respond(request, 200, v.to_string(), "application/json"),
                Err((code, e)) => respond(request, code, e, "text/plain"),
            }
        }
        (tiny_http::Method::Post, "/dlq/purge") => {
            if let Err((code, e)) = dlq_http_gate(&request) {
                return respond(request, code, e, "text/plain");
            }
            let asked = match Asked::read(&body_of!(request)) {
                Ok(asked) => asked,
                Err(why) => return respond(request, 400, why, "text/plain"),
            };
            match dlq_purge(&root, &asked, &actor) {
                Ok(v) => respond(request, 200, v.to_string(), "application/json"),
                Err(e) => respond(request, 422, e, "text/plain"),
            }
        }
        (tiny_http::Method::Get, "/drivers") => {
            let list: Vec<Value> = connectors::catalog()
                .into_iter()
                .map(|(n, k, a)| json!({"driver": n, "kind": k, "about": a}))
                .collect();
            respond(request, 200, Value::Array(list).to_string(), "application/json")
        }
        (tiny_http::Method::Get, "/secrets") => {
            respond(request, 200, secrets_json(&root), "application/json")
        }
        (tiny_http::Method::Post, "/secrets/set") => {
            if let Err(e) = approval_gate() {
                return respond(request, 409, e, "text/plain");
            }
            // Vault (shared) is cluster-safe; a local FileStore is not.
            if cluster::clustered() && secrets::default_store().kind() != "vault" {
                return respond(
                    request,
                    409,
                    "clustered: a local-file secret store would be written on one \
                     instance only — use a shared Vault backend, see ADR-0020"
                        .into(),
                    "text/plain",
                );
            }
            let body = body_of!(request);
            fields_of!(request, body, &["ref", "value"]);
            let (Some(r), Some(v)) = (body["ref"].as_str(), body["value"].as_str()) else {
                return respond(request, 400, "need ref+value".into(), "text/plain");
            };
            if v.is_empty() {
                return respond(request, 400, "empty value".into(), "text/plain");
            }
            match set_secret(&registry, &root, r, v, &actor) {
                Ok(answer) => respond(request, 200, answer.to_string(), "application/json"),
                Err(e) => respond(request, 422, e, "text/plain"),
            }
        }
        (tiny_http::Method::Post, "/connectors/test") => {
            if let Err((code, e)) = probe_http_gate(&request) {
                return respond(request, code, e, "text/plain");
            }
            let body = body_of!(request);
            let Some(file) = body["file"].as_str() else {
                return respond(request, 400, "need file".into(), "text/plain");
            };
            respond(request, 200, as_shown(probe_connector(&root, file)).to_string(), "application/json")
        }
        (tiny_http::Method::Post, "/provision") => {
            if let Err(e) = approval_gate() {
                return respond(request, 409, e, "text/plain");
            }
            if let Err(e) = cluster_write_guard() {
                return respond(request, 409, e, "text/plain");
            }
            let body = body_of!(request);
            fields_of!(request, body, &["template", "tenant_slug", "params", "force"]);
            let (Some(template), Some(slug)) =
                (body["template"].as_str(), body["tenant_slug"].as_str())
            else {
                return respond(request, 400, "need template+tenant_slug".into(), "text/plain");
            };
            let params = body["params"].as_object().cloned().unwrap_or_default();
            let force = body["force"].as_bool().unwrap_or(false);
            match provision(&registry, &root, template, slug, &params, force, &actor) {
                Ok(out) => respond(request, 200, out.to_string(), "application/json"),
                Err(Refused(code, e)) => respond(request, code, e, "text/plain"),
            }
        }
        (tiny_http::Method::Get, "/preview") => {
            let Some(file) = qparam(&url, "file") else {
                return respond(request, 400, "missing file".into(), "text/plain");
            };
            match preview_json(&root, &file) {
                Ok(json) => respond(request, 200, json, "application/json"),
                Err(err) => not_shown(request, 500, err),
            }
        }
        (tiny_http::Method::Get, "/rules") => {
            let Some(file) = qparam(&url, "file") else {
                return respond(request, 400, "missing file".into(), "text/plain");
            };
            let Some(path) = guard_path(&root, &file) else {
                return respond(request, 400, "path not allowed".into(), "text/plain");
            };
            if let Err(e) = there(&root, &path) {
                return respond(request, 404, e, "text/plain");
            }
            match rules_json(&root, &file) {
                Ok(json) => respond(request, 200, of_the_code(&root, json), "application/json"),
                Err(err) => failed(request, 500, err),
            }
        }
        (tiny_http::Method::Get, "/shape") => {
            let Some(file) = qparam(&url, "file") else {
                return respond(request, 400, "missing file".into(), "text/plain");
            };
            match shape_json(&root, &file) {
                Ok(json) => respond(request, 200, of_the_code(&root, json), "application/json"),
                Err(err) => failed(request, 500, err),
            }
        }
        (tiny_http::Method::Get, "/file") => {
            let Some(p) = qparam(&url, "path").and_then(|p| guard_path(&root, &p)) else {
                return respond(request, 400, "path not allowed".into(), "text/plain");
            };
            if let Err(e) = there(&root, &p) {
                return respond(request, 404, e, "text/plain");
            }
            match shown_source(&root, &p) {
                Ok(content) => respond(
                    request,
                    200,
                    shown_paths(&root, json!({"path": p.display().to_string(), "hash": file_hash(&content), "content": content})).to_string(),
                    "application/json",
                ),
                Err(e) => failed(request, 404, e),
            }
        }
        (tiny_http::Method::Post, "/file/set") => {
            if let Err(e) = approval_gate() {
                // no proposal takes an environment's file: say who does
                let body = read_body(&mut request).unwrap_or_default();
                let file = body["path"].as_str().unwrap_or_default();
                let environment = crate::files::environment_of(std::path::Path::new(file)).is_some();
                let e = if environment { crate::access::ENVIRONMENT_CHANGES.into() } else { e };
                return respond(request, 409, e, "text/plain");
            }
            if let Err(e) = cluster_write_guard() {
                return respond(request, 409, e, "text/plain");
            }
            let body = body_of!(request);
            fields_of!(request, body, &["path", "content", "baseline"]);
            let (Some(pstr), Some(content)) =
                (body["path"].as_str(), body["content"].as_str())
            else {
                return respond(request, 400, "need path+content".into(), "text/plain");
            };
            let Some(p) = guard_path(&root, pstr) else {
                return respond(request, 400, "path not allowed".into(), "text/plain");
            };
            match write_file(&registry, &root, &p, content, body.get("baseline"), &actor) {
                Ok(answer) => respond(request, 200, answer.to_string(), "application/json"),
                // the file that changed since it was read, with its hash
                Err(Refused(409, why)) if why.starts_with('{') => respond(request, 409, why, "application/json"),
                Err(Refused(code, e)) => respond(request, code, e, "text/plain"),
            }
        }
        (tiny_http::Method::Get, "/fixture") => {
            let Some(file) = qparam(&url, "file") else {
                return respond(request, 400, "missing file".into(), "text/plain");
            };
            let Some(p) = guard_path(&root, &file) else {
                return respond(request, 400, "path not allowed".into(), "text/plain");
            };
            let fx = fixture_path_for(&p);
            let content = fs::read_to_string(&fx).unwrap_or_else(|_| "{}".into());
            respond(
                request,
                200,
                json!({"path": fx.display().to_string(), "content": content}).to_string(),
                "application/json",
            )
        }
        (tiny_http::Method::Post, "/fixture/set") => {
            if let Err(e) = approval_gate() {
                return respond(request, 409, e, "text/plain");
            }
            if let Err(e) = cluster_write_guard() {
                return respond(request, 409, e, "text/plain");
            }
            let body = body_of!(request);
            fields_of!(request, body, &["file", "content"]);
            let (Some(file), Some(content)) = (body["file"].as_str(), body["content"].as_str())
            else {
                return respond(request, 400, "need file+content".into(), "text/plain");
            };
            // a fixture goes beside a file: no folder of the file's is made
            let Some(p) = guard_path(&root, file).filter(|p| p.parent().is_some_and(Path::is_dir)) else {
                return respond(request, 400, "path not allowed".into(), "text/plain");
            };
            if serde_json::from_str::<Value>(content).is_err() {
                return respond(request, 422, "fixture must be valid JSON".into(), "text/plain");
            }
            let fx = fixture_path_for(&p);
            if let Some(dir) = fx.parent() {
                let _ = fs::create_dir_all(dir);
            }
            let lock = decision_lock(&root, &relative_to(&root, &fx));
            let written = {
                let _held = lock.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
                write_recorded(&root, &fx, content, "fixture-written", &actor)
            };
            match written {
                Ok(()) => respond(request, 200, json!({"ok": true}).to_string(), "application/json"),
                Err(Refused(code, e)) => respond(request, code, e, "text/plain"),
            }
        }
        (tiny_http::Method::Post, "/surface/replay") => {
            let body = body_of!(request);
            let edit = match edit_of(&body, REPLAY_FIELDS) {
                Ok(edit) => edit,
                Err(e) => return respond(request, 422, e, "text/plain"),
            };
            let n = match replay_count(&body) {
                Ok(n) => n,
                Err(e) => return respond(request, 422, e, "text/plain"),
            };
            match replay_literal(&root, edit.file, edit.name, edit.key, edit.value, n) {
                Ok(diff) => respond(request, 200, diff, "application/json"),
                Err(e) => not_shown(request, 422, e),
            }
        }
        (tiny_http::Method::Post, "/surface/timetravel") => {
            // ADR-0021: replay a window of real traffic through a whole candidate
            // version and diff it against the current effective version.
            let body = body_of!(request);
            fields_of!(request, body, &["file", "candidate", "n"]);
            let file = body["file"].as_str().unwrap_or("").to_string();
            let Some(candidate) = body["candidate"].as_str().map(str::to_string) else {
                return respond(request, 400, "candidate: the source to try".into(), "text/plain");
            };
            let n = match replay_count(&body) {
                Ok(n) => n,
                Err(e) => return respond(request, 422, e, "text/plain"),
            };
            match time_travel(&root, &file, &candidate, n) {
                Ok(diff) => respond(request, 200, diff, "application/json"),
                Err(e) => not_shown(request, 422, e),
            }
        }
        (tiny_http::Method::Post, "/surface/canary/start") => {
            let body = body_of!(request);
            fields_of!(request, body, &["file", "candidate"]);
            let file = body["file"].as_str().unwrap_or("").to_string();
            let Some(candidate) = body["candidate"].as_str().map(str::to_string) else {
                return respond(request, 400, "candidate: the source to try".into(), "text/plain");
            };
            match canary_start(&root, &file, &candidate) {
                Ok(out) => respond(request, 200, as_shown(out).to_string(), "application/json"),
                // a double-start is refused, not silently replaced
                Err(e) if e.contains("already running") => respond(request, 409, e, "text/plain"),
                // every place is taken, and nothing waits
                Err(e) if e.contains("(VEJAS_CANARIES)") => respond(request, 429, e, "text/plain"),
                Err(e) => respond(request, 422, e, "text/plain"),
            }
        }
        (tiny_http::Method::Get, "/surface/canary") => {
            let Some(file) = qparam(&url, "file") else {
                return respond(request, 400, "missing file".into(), "text/plain");
            };
            match canary_read(&root, &file) {
                Ok(out) => respond(request, 200, out, "application/json"),
                Err(e) => respond(request, 422, e, "text/plain"),
            }
        }
        (tiny_http::Method::Post, "/surface/canary/stop") => {
            let body = body_of!(request);
            fields_of!(request, body, &["file"]);
            let file = body["file"].as_str().unwrap_or("").to_string();
            match canary_stop(&root, &file) {
                Ok(out) => respond(request, 200, as_shown(out).to_string(), "application/json"),
                Err(e) => respond(request, 422, e, "text/plain"),
            }
        }
        (tiny_http::Method::Post, "/surface/set") => {
            if let Err(e) = approval_gate() {
                return respond(request, 409, e, "text/plain");
            }
            let body = body_of!(request);
            let edit = match edit_of(&body, LIVE_FIELDS) {
                Ok(edit) => edit,
                Err(e) => return respond(request, 422, e, "text/plain"),
            };
            match set_literal_now(&registry, &root, edit.file, edit.name, edit.key, edit.value, edit.baseline, &actor) {
                Ok(out) => respond(request, 200, out.to_string(), "application/json"),
                // the file that changed since it was read, with its hash
                Err(Refused(409, why)) if why.starts_with('{') => respond(request, 409, why, "application/json"),
                Err(Refused(code, e)) => respond(request, code, e, "text/plain"),
            }
        }
        (tiny_http::Method::Post, "/surface/rollback") => {
            if let Err(e) = approval_gate() {
                return respond(request, 409, e, "text/plain");
            }
            let body = body_of!(request);
            let edit = match edit_of(&body, ROLLBACK_FIELDS) {
                Ok(edit) => edit,
                Err(e) => return respond(request, 422, e, "text/plain"),
            };
            match rollback_literal(&registry, &root, edit.file, edit.name, edit.key, &format!("rollback:{actor}")) {
                Ok(out) => respond(request, 200, out.to_string(), "application/json"),
                Err(Refused(code, e)) => respond(request, code, e, "text/plain"),
            }
        }
        (tiny_http::Method::Post, "/flows/new") => {
            if let Err(e) = approval_gate() {
                return respond(request, 409, e, "text/plain");
            }
            if let Err(e) = cluster_write_guard() {
                return respond(request, 409, e, "text/plain");
            }
            let body = body_of!(request);
            fields_of!(request, body, &["prompt"]);
            let prompt = body["prompt"].as_str().unwrap_or("").to_string();
            if prompt.trim().is_empty() {
                return respond(request, 400, "missing prompt".into(), "text/plain");
            }
            if let Err(Refused(code, e)) = refuse_unreloaded(&registry, &root, Vec::new(), |_| true) {
                return respond(request, code, e, "text/plain");
            }
            eprintln!("[vejas] asking the agent for a new flow…");
            match generate_flow(&root, &prompt, &actor) {
                Ok(written) => respond(request, 200, run_generated(&registry, &root, written).to_string(), "application/json"),
                Err(err) => respond(request, 422, err, "text/plain"),
            }
        }
        (tiny_http::Method::Post, "/connectors/new") => {
            // Governed mode + cluster guard, exactly like /flows/new: a connector
            // is generated and HOT-STARTED (and can be an exec driver — arbitrary
            // CMD), so a direct create must be refused and routed to a proposal.
            // (Finding B: this path was missing both guards while its twin had them,
            // giving an agent a governance bypass and an RCE with no human approval.)
            if let Err(e) = approval_gate() {
                return respond(request, 409, e, "text/plain");
            }
            if let Err(e) = cluster_write_guard() {
                return respond(request, 409, e, "text/plain");
            }
            let body = body_of!(request);
            fields_of!(request, body, &["prompt"]);
            let prompt = body["prompt"].as_str().unwrap_or("").to_string();
            if prompt.trim().is_empty() {
                return respond(request, 400, "missing prompt".into(), "text/plain");
            }
            if let Err(Refused(code, e)) = refuse_unreloaded(&registry, &root, Vec::new(), |_| true) {
                return respond(request, code, e, "text/plain");
            }
            eprintln!("[vejas] asking the agent for a new connector…");
            match generate_connector(&root, &prompt, &actor) {
                Ok(written) => respond(request, 200, run_generated(&registry, &root, written).to_string(), "application/json"),
                Err(err) => respond(request, 422, err, "text/plain"),
            }
        }
        (tiny_http::Method::Post, "/reload") => {
            respond(request, 200, reload_answer(&registry, &root).to_string(), "application/json")
        }
        _ => respond(request, 404, "not found".into(), "text/plain"),
    }
}

/// Bring the runtime's stream to the limits that `VEJAS_STREAM_MAX_AGE_SECS`
/// and `VEJAS_STREAM_MAX_BYTES` set, once NATS answers. Only those change on
/// a stream that exists: its other limits stay as they were set.
pub(crate) fn stream_retention() {
    let url = vejas_connector::bus_url!();
    let here = names::here();
    let (name, config) = (&here.stream, bus::StreamConfig::bus(&here.stream, &here.root));
    let (age, bytes) = (bus::bus_max_age().is_some(), bus::bus_max_bytes().is_some());
    let mut refused = String::new();
    while RUNNING.load(Ordering::SeqCst) {
        match bus::connect(&url).map(|nc| nc.jetstream().put_stream_limits(&config, age, bytes)) {
            Ok(Ok(())) => {
                if age {
                    eprintln!(
                        "[vejas] stream {name} keeps messages {}",
                        match config.max_age.as_secs() {
                            0 => "with no age limit".to_string(),
                            s => format!("{s} s at most"),
                        }
                    );
                }
                if bytes {
                    eprintln!(
                        "[vejas] stream {name} holds {}",
                        match config.max_bytes {
                            0 => "with no limit in bytes".to_string(),
                            n => format!("{n} bytes at most, and then refuses what comes"),
                        }
                    );
                }
                break;
            }
            // what the server refuses is said once, and asked again
            Ok(Err(why)) => {
                if refused != why {
                    eprintln!("[vejas] stream {name} is not brought to its limits yet: {why}");
                    refused = why;
                }
                thread::sleep(Duration::from_secs(1));
            }
            Err(_) => thread::sleep(Duration::from_secs(1)),
        }
    }
    // which streams this deployment's letters and audit are in, asked once the
    // bus answers; the record's writer asks for its own
    if let Ok(nc) = bus::connect(&url) {
        for record in [Record::Letters, Record::Audit] {
            let _ = names::stream_of(&nc.jetstream(), record);
        }
    }
}

/// A request the dispatch loop handed to a thread: if the thread never runs,
/// it is closed unanswered when this drops, rather than answered 500 by the
/// thread that drops it.
pub(crate) struct Unanswered(Option<tiny_http::Request>);

impl Drop for Unanswered {
    fn drop(&mut self) {
        if let Some(request) = self.0.take() {
            request.close_without_response();
        }
    }
}

/// Answer `request` `status` and `why`, on a thread of its own, and close
/// its connection rather than read what is left of a body. A request of the
/// agent's leaves its trace there, `agent` naming it.
pub(crate) fn refuse_request(request: Unanswered, status: u16, why: String, agent: Option<(PathBuf, String, String)>) {
    let spawned = thread::Builder::new().name("http-busy".into()).spawn(move || {
        // the routes are read here, not by the thread that dispatches
        if let Some((root, method, path)) = agent {
            agent_trace(&agent_request(&root, &method, &path), AgentOutcome::Slots);
        }
        let mut request = request;
        let Some(request) = request.0.take() else { return };
        let header = tiny_http::Header::from_bytes(&b"Content-Type"[..], &b"text/plain"[..]).unwrap();
        let busy = tiny_http::Response::from_string(why).with_status_code(status).with_header(header);
        let _ = request.respond_and_close(busy);
    });
    if let Err(e) = spawned {
        eprintln!("[vejas] no thread to refuse a request: {e}");
    }
}

/// The requests the panel/MCP port handles at once
/// (`VEJAS_HTTP_MAX_INFLIGHT`), one thread each. Lower on a public runtime,
/// whatever is asked: strangers share it.
pub(crate) fn http_max_inflight() -> usize {
    usize::try_from(environment::number("VEJAS_HTTP_MAX_INFLIGHT"))
        .unwrap_or(usize::MAX)
        .min(if public::on() { public::REQUESTS_IN_FLIGHT_MAX } else { usize::MAX })
}

/// The requests the agent's credential may hold in flight, of `slots`: at
/// most `set` (`VEJAS_AGENT_INFLIGHT`), and never the last slot, which stays
/// for a request that is not the agent's: the panel's, a person's approval or
/// the business API (ADR-0045 point 7).
pub(crate) fn agent_share(slots: usize, set: usize) -> usize {
    set.min(slots.saturating_sub(1))
}

/// What a request on the agent's credential is answered when the agent
/// holds its share of the `slots` already, `agent_max` requests, with the
/// bound that holds.
pub(crate) fn agent_inflight_refusal(agent_max: usize, slots: usize) -> String {
    let requests = if agent_max == 1 { "request" } else { "requests" };
    if agent_max < slots.saturating_sub(1) {
        format!(
            "refused: the agent's credential holds at most {agent_max} {requests} in flight \
             (VEJAS_AGENT_INFLIGHT), so that its calls at once stay within the runtime's memory; \
             nothing waits (ADR-0045)"
        )
    } else {
        format!(
            "refused: the agent's credential holds at most {agent_max} {requests} in flight, so \
             that one of the {slots} request slots (VEJAS_HTTP_MAX_INFLIGHT) stays for a request \
             that is not the agent's; nothing waits (ADR-0045)"
        )
    }
}

/// A request made with the agent's credential, as its line of the log names
/// it: under `/api/` the path as the record holds it, else the path through the
/// masks.
fn agent_request(root: &Path, method: &str, path: &str) -> String {
    let matched = path.strip_prefix("/api/").and_then(|rel| match_api_route(root, method, rel).ok().flatten());
    match matched {
        Some((_, _, recorded, _, _)) => format!("{method} /api{recorded}"),
        None => format!("{method} {}", record::shown().text(path, false)),
    }
}

/// What a page derives from a file's code, as a public one sees it.
fn of_the_code(root: &Path, json: String) -> String {
    if !public::on() {
        return json;
    }
    serde_json::from_str(&json).map(|v| shown_paths(root, v).to_string()).unwrap_or_default()
}

/// An address that a later try may give: another process still holds it, or
/// its network is not up yet.
fn comes_later(e: &std::io::Error) -> bool {
    matches!(e.kind(), std::io::ErrorKind::AddrInUse | std::io::ErrorKind::AddrNotAvailable)
}

/// Why `addr` is none to serve on, now or later: asked as the runtime starts.
pub(crate) fn wrong_address(addr: &str) -> Option<String> {
    let e = std::net::TcpListener::bind(addr).err().filter(|e| !comes_later(e))?;
    Some(format!("cannot listen on {addr}: {e}"))
}

pub(crate) fn serve_http(registry: Registry, root: PathBuf, addr: String) {
    let open_files = open_files_limit();
    let limits = http_limits(|k| env::var(k).ok(), open_files);
    let asked = http_limits(|k| env::var(k).ok(), None).max_connections;
    if let Some(files) = open_files.filter(|_| limits.max_connections < asked) {
        eprintln!(
            "[vejas] http server: {} connections at most, of the {asked} asked: the limit on open files is {files}, \
             two descriptors a connection, {} kept for the rest of the runtime",
            limits.max_connections,
            descriptor_reserve(files)
        );
    }
    let per_address = limits.max_connections_per_address;
    let mut said = false;
    let server = loop {
        let made = tiny_http::ConfigListenAddr::from_socket_addrs(addr.as_str()).map_err(Into::into).and_then(|listen| {
            tiny_http::Server::new(tiny_http::ServerConfig { addr: listen, ssl: tls::listener(), limits: limits.clone() })
        });
        match made {
            Ok(server) => break server,
            Err(err) if err.downcast_ref::<std::io::Error>().is_some_and(comes_later) => {
                if !std::mem::replace(&mut said, true) {
                    eprintln!("[vejas] cannot listen on {addr}: {err}; tried again every second");
                }
                thread::sleep(Duration::from_secs(1));
                if !RUNNING.load(std::sync::atomic::Ordering::SeqCst) {
                    return;
                }
            }
            Err(err) => {
                eprintln!("[vejas] cannot listen on {addr}: {err}");
                return;
            }
        }
    };
    if write_token().is_none() && beyond_loopback(&addr) && !public::on() {
        eprintln!(
            "[vejas] WARNING: {addr} with no VEJAS_TOKEN, so whatever reaches this port can \
             write flows and run commands (exec connectors). Set VEJAS_TOKEN, or publish \
             the port on localhost only."
        );
    } else if read_token().is_none() && beyond_loopback(&addr) && !public::on() {
        eprintln!(
            "[vejas] {addr}: the reads (messages, dead letters, code) are open to whatever reaches \
             this port. Set VEJAS_READ_TOKEN to close them."
        );
    }
    eprintln!("[vejas] panel + monitoring on {}://{addr}", tls::scheme());
    // One thread per request, so a slow /flows/new never blocks monitoring, and a
    // bound on them, so a burst costs a 503 instead of this loop.
    let max_inflight = http_max_inflight();
    let inflight = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    // The agent's requests in flight are its share: VEJAS_AGENT_INFLIGHT, and
    // never the last slot (ADR-0045 point 7). The start refused any other value.
    let agent_max = agent_share(max_inflight, agent_inflight_set(max_inflight).unwrap_or(AGENT_INFLIGHT_DEFAULT));
    let agent_inflight = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    // One client address holds its share of the requests in flight, as it
    // holds its share of the connections: a request that waits on its body
    // holds its slot meanwhile. A request on a credential of the runtime is
    // not counted: the operator's and the person's are theirs to spend, and
    // the agent's have a share of their own, which leaves a slot to the
    // others (ADR-0045 point 7) whatever address they come from.
    let by_address = tiny_http::ByAddress::new(request_share(max_inflight, per_address));
    for request in server.incoming_requests() {
        // This thread dispatches: it never writes to a client, which a client
        // that does not read could make it wait on. Each request, a 503
        // included, is answered on a thread of its own; one that gets no
        // thread is closed unanswered (`Unanswered`), not answered 500 here.
        // A connection has at most one request in flight (the server reads no
        // head before the last response is written), so the 503 threads are
        // at most VEJAS_HTTP_MAX_CONNECTIONS, each held at most the timeout.
        let agent = agent_token().is_some_and(|token| bearer_authorized(&request, &token));
        let named = agent.then(|| {
            let path = request.url().split('?').next().unwrap_or("");
            (root.clone(), request.method().as_str().to_ascii_uppercase(), path.to_string())
        });
        let from = request.remote_addr().copied();
        let credentialed = agent
            || approval_authorized(&request)
            || write_token().is_some_and(|token| bearer_authorized(&request, &token));
        let request = Unanswered(Some(request));
        let agent_slot = if agent {
            let Some(slot) = connectors::Slot::try_take(&agent_inflight, agent_max) else {
                refuse_request(request, 429, agent_inflight_refusal(agent_max, max_inflight), named);
                continue;
            };
            Some(slot)
        } else {
            None
        };
        let Some(address_slot) = (if credentialed { Some(None) } else { by_address.take(from).map(Some) }) else {
            metrics::inc_rejected("panel");
            let why = format!(
                "this client's address has {} requests in flight, as many as one address may",
                by_address.max()
            );
            refuse_request(request, 429, why, named);
            continue;
        };
        let Some(slot) = connectors::Slot::try_take(&inflight, max_inflight) else {
            metrics::inc_rejected("panel");
            refuse_request(request, 503, "too many requests in flight".into(), named);
            continue;
        };
        let registry = registry.clone();
        let root = root.clone();
        let spawned = thread::Builder::new().name("http-request".into()).spawn(move || {
            let _slots = (slot, agent_slot, address_slot);
            let mut request = request;
            if let Some(request) = request.0.take() {
                handle_contained(request, registry, root)
            }
        });
        if let Err(e) = spawned {
            metrics::inc_rejected("panel");
            eprintln!("[vejas] no thread for a request: {e}");
        }
        if !RUNNING.load(Ordering::SeqCst) {
            break;
        }
    }
}

/// One request, handled so that whatever stops its handling ends that request
/// alone, the MCP calls, the `api` flows and the shown runs (time travel,
/// replay, preview) included: it is answered 500 when it was not answered yet
/// (a request dropped unanswered answers so), counted in
/// `vejas_http_requests_failed_total`, and the log has one line for it, with
/// where its handling stopped (`one_line_per_request`). What it held is given
/// back as it unwinds: its slots, the marks of its run (`HeldMarks`), and the
/// locks it held, which every reader takes as they are.
pub(crate) fn handle_contained(request: tiny_http::Request, registry: Registry, root: PathBuf) {
    let named = request_named(request.method().as_str(), request.url());
    IN_REQUEST.with(|r| *r.borrow_mut() = Some(InRequest::default()));
    let handled = caught(|| {
        handle_request(request, registry, root);
        Ok(())
    });
    let stopped = IN_REQUEST.with(|r| r.borrow_mut().take()).and_then(|r| r.stopped);
    match (handled, stopped) {
        (Err(why), at) => {
            metrics::inc_http_failed();
            match at {
                Some(at) => eprintln!("[vejas] {named}: the request failed at {at}"),
                None => eprintln!("[vejas] {named}: the request failed: {}", one_line(&why)),
            }
        }
        // an error its handling caught itself, and answered
        (Ok(_), Some(at)) => eprintln!("[vejas] {named}: its handling caught an error at {at}"),
        (Ok(_), None) => {}
    }
}

/// A request being handled, on its thread (`handle_contained`): where its
/// handling last stopped on an error, and why.
#[derive(Default)]
pub(crate) struct InRequest {
    stopped: Option<String>,
}

thread_local! {
    pub(crate) static IN_REQUEST: std::cell::RefCell<Option<InRequest>> = const { std::cell::RefCell::new(None) };
}

/// What stops the handling of a request is said once, on the line
/// `handle_contained` writes for that request; on the runtime's other threads,
/// as `said::report_panics` has it.
pub(crate) fn one_line_per_request() {
    let report = std::panic::take_hook();
    std::panic::set_hook(Box::new(move |info| {
        let kept = IN_REQUEST
            .try_with(|r| match r.try_borrow_mut() {
                Ok(mut r) => match r.as_mut() {
                    Some(r) => {
                        let at = info.location().map_or_else(|| "an unknown place".to_string(), ToString::to_string);
                        r.stopped = Some(format!("{at}: {}", one_line(info.payload_as_str().unwrap_or("an error"))));
                        true
                    }
                    None => false,
                },
                Err(_) => false,
            })
            .unwrap_or(false);
        if !kept {
            report(info);
        }
    }));
}

/// A text for one line of the log: control characters escaped, 500
/// characters at most.
pub(crate) fn one_line(text: &str) -> String {
    let mut line: String = text.chars().flat_map(char::escape_debug).take(501).collect();
    if line.chars().count() > 500 {
        line = line.chars().take(500).collect();
        line.push('…');
    }
    line
}

/// A request as the log names it: its method and its path, without the query,
/// which may carry a credential, control characters escaped, 200 characters
/// at most.
pub(crate) fn request_named(method: &str, url: &str) -> String {
    let path = url.split('?').next().unwrap_or("");
    let mut named: String = format!("{method} {path}").chars().flat_map(char::escape_debug).take(201).collect();
    if named.chars().count() > 200 {
        named = named.chars().take(200).collect();
        named.push('…');
    }
    named
}

/// What the HTTP server (the vendored tiny_http) reports as a warning or an
/// error goes to the runtime's log: a failure of its accept loop, a
/// connection it closes at a bound, a connection the system gives no thread.
/// The accept loop logs each kind a line at most every 10 s, with how many
/// were not logged since. What other crates log through `log` stays out.
pub(crate) struct HttpServerLog;

impl log::Log for HttpServerLog {
    fn enabled(&self, metadata: &log::Metadata<'_>) -> bool {
        metadata.level() <= log::Level::Warn && metadata.target().starts_with("tiny_http")
    }

    fn log(&self, record: &log::Record<'_>) {
        if self.enabled(record.metadata()) {
            eprintln!("[vejas] http server: {}", record.args());
        }
    }

    fn flush(&self) {}
}

pub(crate) static HTTP_SERVER_LOG: HttpServerLog = HttpServerLog;

pub(crate) fn http_server_log() {
    if log::set_logger(&HTTP_SERVER_LOG).is_ok() {
        log::set_max_level(log::LevelFilter::Warn);
    }
}
