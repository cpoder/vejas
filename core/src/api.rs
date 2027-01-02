//! Flows served over HTTP.

use super::*;
use crate::vjs::shape;

/// What a shown run says of a flow.
#[derive(Debug)]
pub(crate) struct Shown {
    /// Subject, payload, and the options of those that set some (ADR-0042,
    /// point 5).
    pub(crate) emits: Vec<Value>,
    /// What it answers, as `Ctx::shown_answer` says it.
    pub(crate) respond: Option<Value>,
    /// When its input arrived, when the flow read it.
    pub(crate) received: Option<i64>,
}

/// A flow run on an input, as a shown run. A flow that reads `envelope` is
/// given `envelope` (`{key, headers, time, id, subject}`), else an empty one,
/// never the input's field of that name. `received` is when the input arrived.
pub(crate) fn run_flow_on_input(
    root: &Path,
    file: &str,
    input: &Value,
    envelope: Option<&Value>,
    received: i64,
) -> Result<Shown, String> {
    let path = guard_path(root, file).ok_or("path not allowed")?;
    let flow = versions::running(root, &path)?;
    shown_emits(root, &path, &flow, input, envelope, received)
}

/// `at` in milliseconds since 1970.
pub(crate) fn millis_of(at: std::time::SystemTime) -> i64 {
    let since = at.duration_since(std::time::UNIX_EPOCH).unwrap_or_default();
    i64::try_from(since.as_millis()).unwrap_or(i64::MAX)
}

/// The moment, in milliseconds since 1970: what a request or a call that
/// comes now is given as when it arrived (ADR-0053). Taken once, by who takes
/// it in.
pub(crate) fn now_millis() -> i64 {
    i64::try_from(metrics::now_nanos() / 1_000_000).unwrap_or(i64::MAX)
}

/// A shown run of the source `flow` of the file at `path`: what it would emit
/// and answer.
pub(crate) fn shown_emits(
    root: &Path,
    path: &Path,
    flow: &versions::Running,
    input: &Value,
    envelope: Option<&Value>,
    received: i64,
) -> Result<Shown, String> {
    let prog = flow.prog.clone()?;
    let mut engine = vjs::Engine::shadow(root.to_path_buf(), pkg_of_path(root, path));
    engine.arrived(Some(received));
    let ctx = vjs::run_with(&prog, input, envelope_given(&prog, envelope, true), &mut engine)?;
    Ok(Shown { emits: ctx.shown_emits(), respond: ctx.shown_answer(), received: engine.received_read() })
}

// ───────────────────────── HTTP API (flow-as-endpoint) ─────────────────────────
// A flow declares `api "VERB /path"`; the runtime routes (method, path) to it,
// runs it on the body as sent, its {path params} variables (ADR-0039), and
// returns its `respond`. Several flows (one per verb) compose a REST resource. GET /api/openapi.json describes
// the whole surface. All served under /api/…

pub(crate) enum Seg {
    Lit(String),
    Param(String),
}

impl Seg {
    /// A literal before a parameter, whatever the parameter's name.
    fn shape(&self) -> (bool, &str) {
        match self {
            Seg::Lit(l) => (false, l),
            Seg::Param(_) => (true, ""),
        }
    }
}

pub(crate) struct ApiRoute {
    method: String,
    segs: Vec<Seg>,
    file: String,
    pkg: String,
    summary: String,
    op_id: String,
    /// The schemas of its body and of its answer: from `EVENT` (ADR-0061) or
    /// `API_REQUEST`, and from `API_RESPONSE`.
    req_schema: Option<Value>,
    resp_schema: Option<Value>,
    /// The flow refuses a body that has not the shape it takes.
    checks_body: bool,
    /// The flow takes a body that is not JSON (it reads `unreadable`).
    takes_unreadable: bool,
    /// The headers it names in `API_HEADERS`, as written.
    headers: Vec<String>,
    /// The source that runs, which declared the route and runs its requests.
    flow: Arc<versions::Running>,
}

impl ApiRoute {
    /// By verb, length and shape: of two routes that match a path, the one
    /// with a literal where the other has a parameter comes first, from the
    /// left. Equal routes are one route.
    fn order(&self, other: &ApiRoute) -> std::cmp::Ordering {
        (&self.method, self.segs.len())
            .cmp(&(&other.method, other.segs.len()))
            .then_with(|| self.segs.iter().map(Seg::shape).cmp(other.segs.iter().map(Seg::shape)))
    }

    fn path(&self) -> String {
        path_of(&self.segs)
    }

    /// `VERB /path`, as the flow declares it.
    pub(crate) fn declared(&self) -> String {
        format!("{} {}", self.method, self.path())
    }

    /// The flow or service of the route, named as a unit is.
    fn unit(&self) -> String {
        let path = Path::new(&self.file);
        let in_services = path.parent().and_then(Path::file_name).is_some_and(|dir| dir == "services");
        let kind = if in_services { "service" } else { "flow" };
        match self.pkg.as_str() {
            "default" => format!("{kind}:{}", self.op_id),
            pkg => format!("{kind}:{pkg}:{}", self.op_id),
        }
    }
}

/// A route's path, its parameters between braces.
pub(crate) fn path_of(segs: &[Seg]) -> String {
    let segs = segs.iter().map(|s| match s {
        Seg::Lit(l) => l.clone(),
        Seg::Param(p) => format!("{{{p}}}"),
    });
    format!("/{}", segs.collect::<Vec<_>>().join("/"))
}

/// Parse an `api` spec ("POST /orders", "GET /orders/{id}") into (method, segs).
pub(crate) fn parse_api_spec(spec: &str) -> Option<(String, Vec<Seg>)> {
    let mut it = spec.split_whitespace();
    let method = it.next()?.to_ascii_uppercase();
    let path = it.next()?;
    let segs = path
        .trim_matches('/')
        .split('/')
        .filter(|s| !s.is_empty())
        .map(|s| {
            if s.starts_with('{') && s.ends_with('}') {
                Seg::Param(s[1..s.len() - 1].to_string())
            } else {
                Seg::Lit(s.to_string())
            }
        })
        .collect();
    Some((method, segs))
}

/// Every flow that declares `api "..."`, as routes, read from the source
/// that runs, of the files that serve (`serving_files`). An error in a
/// cluster whose versions are not read yet.
pub(crate) fn api_routes(root: &Path) -> Result<Vec<ApiRoute>, String> {
    versions::answers()?;
    Ok(routes_of(&serving_files(root), |path| versions::running(root, path)).0)
}

/// The files whose route another file keeps, each with why.
pub(crate) fn route_refusals(root: &Path) -> Result<BTreeMap<PathBuf, String>, String> {
    versions::answers()?;
    Ok(routes_of(&serving_files(root), |path| versions::running(root, path)).1)
}

/// The routes of `files`, sources as `read` gives them, in the order a request
/// is matched against them (`ApiRoute::order`). Of two files with one route,
/// the first in the order of the files keeps it: the other is refused.
pub(crate) fn routes_of(
    files: &[(PathBuf, String)],
    read: impl Fn(&Path) -> Result<Arc<versions::Running>, String>,
) -> (Vec<ApiRoute>, BTreeMap<PathBuf, String>) {
    let mut out: Vec<ApiRoute> = Vec::new();
    for (path, pkg) in files {
        let Ok(flow) = read(path) else { continue };
        let Ok(prog) = &flow.prog else { continue };
        let Some(spec) = prog.api.clone() else { continue };
        let Some((method, segs)) = parse_api_spec(&spec) else { continue };
        let stem = path.file_stem().map(|s| s.to_string_lossy().to_string()).unwrap_or_default();
        let literal = |name: &str| prog.surface.iter().find(|e| e.name == name).map(|e| e.value.clone());
        out.push(ApiRoute {
            method,
            segs,
            file: path.display().to_string(),
            pkg: pkg.clone(),
            summary: prog.tool.clone().unwrap_or_else(|| stem.clone()),
            op_id: stem,
            req_schema: match &prog.event {
                Some(model) => Some(shape::schema(model, shape::Dialect::OpenApi)),
                None => literal("API_REQUEST").as_ref().map(json_schema_from_literal),
            },
            resp_schema: match &prog.response {
                Some(model) => Some(shape::schema(model, shape::Dialect::OpenApi)),
                None => literal("API_RESPONSE").as_ref().map(json_schema_from_literal),
            },
            checks_body: prog.event.is_some(),
            takes_unreadable: prog.reads_var("unreadable"),
            headers: api_headers_wanted(prog),
            flow: flow.clone(),
        });
    }
    // stable: equal routes stay in the order of their files
    out.sort_by(ApiRoute::order);
    let mut refused = BTreeMap::new();
    out.dedup_by(|next, kept| {
        let same = next.order(kept).is_eq();
        if same {
            let why = format!("its route, {} {}, is that of {}", next.method, next.path(), kept.unit());
            refused.insert(PathBuf::from(&next.file), why);
        }
        same
    });
    (out, refused)
}

/// Turn a `{field: "type"}` literal into a JSON-Schema object. Unknown types → string.
pub(crate) fn json_schema_from_literal(v: &Value) -> Value {
    let map_type = |t: &str| match t.to_ascii_lowercase().as_str() {
        "number" | "float" | "double" | "decimal" => "number",
        "int" | "integer" => "integer",
        "bool" | "boolean" => "boolean",
        "array" | "list" => "array",
        "object" | "map" => "object",
        _ => "string",
    };
    match v {
        Value::Object(o) => {
            let mut props = serde_json::Map::new();
            for (k, val) in o {
                let t = match val {
                    Value::String(s) => map_type(s),
                    Value::Object(_) => "object",
                    Value::Array(_) => "array",
                    _ => "string",
                };
                props.insert(k.clone(), json!({"type": t}));
            }
            json!({"type": "object", "properties": Value::Object(props)})
        }
        // a list of such items: `[{sku: "string"}]`
        Value::Array(items) => json!({"type": "array", "items": items.first().map(json_schema_from_literal).unwrap_or_else(|| json!({}))}),
        Value::String(t) => json!({"type": map_type(t)}),
        _ => json!({"type": "object"}),
    }
}

/// A request's route: its flow's file, its path parameters, its path as the
/// record keeps it, the source that runs it, and its `VERB /path` as declared.
pub(crate) type ApiMatch = (String, Vec<(String, String)>, String, Arc<versions::Running>, String);

/// Match a request (method, path under /api/) to a route; capture path params.
/// A segment is percent-decoded once the path is split, so an encoded `/`
/// stays inside its parameter: `/orders/a%20b%2Fc` gives `id` = `a b/c`.
/// With them comes the path as the record keeps it (`recorded_path`).
pub(crate) fn match_api_route(root: &Path, method: &str, rel: &str) -> Result<Option<ApiMatch>, String> {
    let parts: Vec<String> = rel
        .trim_matches('/')
        .split('/')
        .filter(|s| !s.is_empty())
        .map(metrics::percent_decode)
        .collect();
    for r in api_routes(root)? {
        if r.method != method || r.segs.len() != parts.len() {
            continue;
        }
        let mut params = Vec::new();
        let mut ok = true;
        for (seg, part) in r.segs.iter().zip(parts.iter()) {
            match seg {
                Seg::Lit(l) => {
                    if l != part {
                        ok = false;
                        break;
                    }
                }
                Seg::Param(name) => params.push((name.clone(), part.clone())),
            }
        }
        if ok {
            let recorded = recorded_path(&r.segs, rel, &params);
            let declared = r.declared();
            return Ok(Some((r.file, params, recorded, r.flow, declared)));
        }
    }
    Ok(None)
}

/// `rel`, which matched `segs`, as it came, but for each parameter whose name
/// reads as a credential's, or that the masks take out of `params`: it is
/// masked here as it is there.
fn recorded_path(segs: &[Seg], rel: &str, params: &[(String, String)]) -> String {
    // two parameters may be a name and its value, which the masks read together
    let shown = (params.len() > 1).then(|| {
        let params: serde_json::Map<_, _> = params.iter().map(|(name, value)| (name.clone(), json!(value))).collect();
        record::shown().json(&Value::Object(params))
    });
    let hidden = |name: &str| record::key_hides(name) || shown.as_ref().is_some_and(|shown| shown[name] == record::MASKED);
    let mut segs = segs.iter();
    let kept: Vec<&str> = rel
        .split('/')
        .map(|sent| match (!sent.is_empty()).then(|| segs.next()).flatten() {
            Some(Seg::Param(name)) if hidden(name) => record::MASKED,
            _ => sent,
        })
        .collect();
    format!("/{}", kept.join("/"))
}

pub(crate) fn method_str(m: &tiny_http::Method) -> String {
    m.as_str().to_ascii_uppercase()
}

/// The query string as `request.query`, decoded as clients encode it: `+` is
/// a space and `%XX` a byte, in names and values alike. Everything after the
/// first `?` is the query, so a value may hold a `?`. A name given twice keeps
/// its last value.
pub(crate) fn parse_query(url: &str) -> Value {
    let decoded = |s: &str| metrics::percent_decode(&s.replace('+', " "));
    let mut q = serde_json::Map::new();
    if let Some((_, qs)) = url.split_once('?') {
        for pair in qs.split('&').filter(|p| !p.is_empty()) {
            let (k, v) = pair.split_once('=').unwrap_or((pair, ""));
            let k = decoded(k);
            if !k.is_empty() {
                q.insert(k, Value::String(decoded(v)));
            }
        }
    }
    Value::Object(q)
}

/// Publish an API flow's emits to the bus, carrying the request's trace. An
/// error means the bus did not confirm them all, so the caller must not take
/// the request as done: it is answered 503 and sends it again (ADR-0002).
pub(crate) fn publish_emits(ctx: &vjs::Ctx, carried: &trace::Context) -> Result<(), Unsent> {
    let emits = &ctx.emits;
    let all: Vec<usize> = (0..emits.len()).collect();
    let refused = publish_each(ctx, carried, None, &all)?;
    let Some(first) = refused.first() else {
        return Ok(());
    };
    let said = format!("publish {}: {}", first.subject, first.error);
    // One the stream refused for now may be stored later: the request is sent
    // again. One no later try could store is the request's own error.
    match refused.iter().find(|r| r.lasting) {
        None => Err(Unsent::Unconfirmed(said)),
        Some(r) => Err(Unsent::Refused(format!(
            "publish {}: {}, which no later try changes: {} of this request's {} events went out",
            r.subject,
            r.error,
            emits.len() - refused.len(),
            emits.len()
        ))),
    }
}

/// Publish the emits of `ctx` at `places`, and say which of them were refused,
/// each with its place as `index`. With an `id`, the emit at `n` carries
/// `<id>:<n>`, so that what is published twice the stream keeps once, and one
/// that can never leave is refused by itself. Without, it stops them all.
pub(crate) fn publish_each(
    ctx: &vjs::Ctx,
    carried: &trace::Context,
    id: Option<&str>,
    places: &[usize],
) -> Result<Vec<bus::Refused>, Unsent> {
    if places.is_empty() {
        return Ok(Vec::new());
    }
    let url = vejas_connector::bus_url!();
    let nc = bus::connect(&url).map_err(|e| Unsent::Unconfirmed(format!("NATS unreachable: {e}")))?;
    nc.read_streams();
    let root = vejas_connector::names::here().root.clone();
    crate::connectors::ensure_stream(&nc, &root);
    let mut batch = nc.batch_stored(&root);
    // a request is let in as a source's message is; an action was approved
    if id.is_none() {
        batch = batch.as_a_source();
    }
    // An api flow's emits have no message, so no id (ADR-0043): their
    // options alone, when they set some. An approved action's have the id
    // of the action.
    let (mut held, mut never) = (Vec::new(), Vec::new());
    for &n in places {
        let (subj, payload) = &ctx.emits[n];
        let bytes = serde_json::to_vec(payload).unwrap_or_default();
        let own = ctx.options.binary_search_by_key(&n, |(i, _)| *i).ok().map(|at| &ctx.options[at].1);
        let taken = match (own, id) {
            (None, None) => batch.publish_traced(subj, bytes, carried),
            (Some(own), None) => batch.publish_with(subj, bytes, carried, own),
            (own, Some(id)) => {
                let mut envelope = own.cloned().unwrap_or_default();
                envelope.id = Some(format!("{id}:{n}"));
                batch.publish_with(subj, bytes, carried, &envelope)
            }
        };
        match taken {
            Ok(_) => held.push(n),
            Err(e) if id.is_some() => never.push(bus::Refused {
                index: n,
                subject: subj.clone(),
                error: e.to_string(),
                lasting: true,
                of_the_bus: false,
                payload: Default::default(),
            }),
            Err(e) => return Err(Unsent::Refused(format!("publish {subj}: {e}, so none of this request's events left"))),
        }
    }
    let mut refused = batch.confirm_each().map_err(Unsent::Unconfirmed)?;
    refused.iter_mut().for_each(|r| r.index = held[r.index]);
    refused.extend(never);
    Ok(refused)
}

/// Why an api flow's emits did not all leave.
pub(crate) enum Unsent {
    /// The batch refused one, a payload over the server's limit, or the stream
    /// refused one in a way no later try changes: sending the request again
    /// changes nothing.
    Refused(String),
    /// The bus did not confirm them: some may be missing, and the request can
    /// be sent again.
    Unconfirmed(String),
}

impl Unsent {
    pub(crate) fn error(&self) -> &str {
        match self {
            Unsent::Refused(e) | Unsent::Unconfirmed(e) => e,
        }
    }
}

/// The trace context an HTTP request carries, if any (ADR-0034).
pub(crate) fn request_trace(request: &tiny_http::Request) -> Option<trace::Context> {
    let header = |name: &'static str| {
        request
            .headers()
            .iter()
            .find(|h| h.field.equiv(name))
            .map(|h| h.value.as_str())
    };
    trace::Context::parse(header(trace::TRACEPARENT)?, header(trace::TRACESTATE))
}

/// What an `api` flow is given (ADR-0039): the body as it came, the path's
/// parameters, and `request`, the request they came in, whose `headers` are
/// read from the request's once the flow says which it wants
/// (`request_headers`).
pub(crate) struct ApiCall {
    pub(crate) body: Vec<u8>,
    pub(crate) params: serde_json::Map<String, Value>,
    pub(crate) headers: Vec<(String, String)>,
    pub(crate) request: Value,
    /// `request.path` as the record keeps it (`match_api_route`).
    pub(crate) recorded_path: String,
    /// When the request came, in milliseconds since 1970: taken before its
    /// body was read.
    pub(crate) received: i64,
}

/// An `api` flow's event: the body as sent, or null when there is none. A
/// body that is not JSON is refused, unless the flow reads `unreadable`.
pub(crate) fn api_event(body: &[u8], takes_unreadable: bool) -> Result<Value, String> {
    if body.iter().all(u8::is_ascii_whitespace) {
        return Ok(Value::Null);
    }
    match serde_json::from_slice(body) {
        Ok(event) => Ok(event),
        Err(e) if takes_unreadable => Ok(unreadable_event(body, &e)),
        Err(e) => Err(format!("the request's body is not JSON: {e}")),
    }
}

/// What a caller is told of a body that has not the shape the flow takes:
/// each reason with its place, and no value.
pub(crate) fn not_taken(unfit: Option<&shape::Unfit>) -> String {
    let mut out = json!({"error": "the body is not what this flow takes"});
    if let Some(unfit) = unfit {
        let problems = unfit.problems.iter().map(|p| json!({"at": p.at, "why": p.why}));
        out["problems"] = Value::Array(problems.collect());
        if unfit.more > 0 {
            out["more"] = unfit.more.into();
        }
    }
    out.to_string()
}

/// Where the marks of a run are written: its flow's memory.
pub(crate) trait Marks {
    fn hold(&self, marks: &[(String, Duration)]);
    fn write(&self, marks: &[(String, Duration)]) -> Result<(), String>;
    fn release(&self, marks: &[(String, Duration)]);
}

impl Marks for memory::Bucket {
    fn hold(&self, marks: &[(String, Duration)]) {
        memory::Bucket::hold(self, marks)
    }
    fn write(&self, marks: &[(String, Duration)]) -> Result<(), String> {
        memory::Bucket::write(self, marks)
    }
    fn release(&self, marks: &[(String, Duration)]) {
        memory::Bucket::release(self, marks)
    }
}

/// The marks of an `api` flow's run, held while its emits wait for the
/// stream's answer (ADR-0039, point 4), and released when this drops. Once
/// the emits are stored (`emitted`), the marks are the run's to keep: a run
/// that stops before it wrote them, whatever stops it, has them written as
/// this drops, or held for their window when they cannot be, so that the
/// request sent again reads as seen and emits nothing twice.
pub(crate) struct HeldMarks<'a, M: Marks = memory::Bucket> {
    memory: &'a M,
    marks: &'a [(String, Duration)],
    emitted: bool,
}

impl<'a, M: Marks> HeldMarks<'a, M> {
    fn hold(memory: &'a M, marks: &'a [(String, Duration)]) -> Self {
        memory.hold(marks);
        HeldMarks { memory, marks, emitted: false }
    }

    /// The run's emits are stored.
    fn emitted(&mut self) {
        self.emitted = true;
    }

    /// The run wrote its marks, or could not and answers so: they are held
    /// no longer.
    fn release(mut self) {
        self.emitted = false;
    }
}

impl<M: Marks> Drop for HeldMarks<'_, M> {
    fn drop(&mut self) {
        if self.emitted {
            let (memory, marks) = (self.memory, self.marks);
            let written = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| memory.write(marks)));
            if !matches!(written, Ok(Ok(()))) {
                return;
            }
        }
        self.memory.release(self.marks);
    }
}

/// Send what a run holds with `publish`, then remember its `marks`
/// (ADR-0039, point 4): what did not leave, and why a mark was not written.
/// A run that failed holds nothing: it has no marks, and `publish` sends
/// nothing. `body` is what the test faults are asked about.
pub(crate) fn send_then_remember<M, P>(
    marks: &[(String, Duration)],
    open: impl FnOnce() -> Result<P, String>,
    body: &[u8],
    publish: impl FnOnce() -> Option<Unsent>,
) -> (Option<Unsent>, Option<String>)
where
    M: Marks,
    P: std::ops::Deref<Target = M>,
{
    #[cfg(not(feature = "test-faults"))]
    let _ = body;
    // What the run remembers is held while its emits leave, then marked once
    // they are stored. A run that remembers nothing opens no memory.
    let memory = (!marks.is_empty()).then(open);
    // held until the guard drops, at the end of this function or as whatever
    // stops this run unwinds it: a mark held for good would read as seen by
    // every run after it, for its whole window
    let mut held = match &memory {
        Some(Ok(memory)) => Some(HeldMarks::hold(&**memory, marks)),
        _ => None,
    };
    #[cfg(feature = "test-faults")]
    faults::api_flow(body);
    let unsent = publish();
    if unsent.is_none() {
        if let Some(held) = held.as_mut() {
            held.emitted();
        }
    }
    #[cfg(feature = "test-faults")]
    faults::api_flow_emitted(body);
    // A mark that is not written leaves the run answered as it says: its
    // emits are stored, and a request sent again would emit twice.
    let remembered = match (&memory, held) {
        (Some(Ok(memory)), Some(held)) => {
            let written = if unsent.is_none() { memory.write(marks).err() } else { None };
            held.release();
            written
        }
        (Some(Err(e)), _) if unsent.is_none() => Some(e.clone()),
        _ => None,
    };
    (unsent, remembered)
}

/// The longest a request's run has, whatever `VEJAS_RUN_SECS` gives a flow: a
/// caller waits for it, and it holds a request slot.
pub(crate) const API_RUN_TIME: Duration = Duration::from_secs(60);

/// Run an API flow on the request event; map its `respond` to (status, body).
/// `flow` is the source its route was read from (`match_api_route`).
pub(crate) fn run_api_flow(
    root: &Path,
    file: &str,
    flow: &versions::Running,
    call: ApiCall,
    method: &str,
    incoming: Option<trace::Context>,
) -> (u16, String, Option<vjs::Reply>) {
    // Instrument the synchronous /api path like the bus hot path (ADR-0016
    // follow-up): a run-time error is `ok:false`; a `respond 4xx/5xx` is a valid
    // business outcome, so the flow still counts as processed.
    // resolved once: each resolution canonicalizes twice
    let path = guard_path(root, file);
    let unit = path.as_deref().map(|path| flow_proc_name(root, path)).unwrap_or_else(|| file.to_string());
    // The request's trace, honoured when it carries one (ADR-0034): the flow's
    // span hangs under the caller's, and its emits carry the trace on.
    let hop = trace::Hop::begin(incoming);
    let traced = metrics::tracing() && hop.sampled;
    let t0 = Instant::now();
    let start_nanos = metrics::now_nanos();
    let mut version = String::new();
    let mut route = String::new();
    let mut invoked = Vec::new();
    let mut steps = None;
    let mut failure = None;
    let mut received = None;
    // what the flow was given, for the record
    let mut input = json!({"request": call.request.clone()});
    let caller = call.request.get("caller").and_then(Value::as_str).map(str::to_string);
    input["request"]["path"] = Value::String(call.recorded_path.clone());
    let mut not_json = false;
    let mut refused = false;
    // why the body has not the shape that the flow takes: the caller's error
    let mut unfit = None;
    let result = (|| -> Result<vjs::Ctx, String> {
        let path = path.as_deref().ok_or("path not allowed")?;
        version = versions::hash_content(&flow.src);
        let prog = flow.prog.clone()?;
        // A flow refused at load does not run (ADR-0043, point 3): its
        // supervisor says so in the topology, and its route answers 503
        // with the reason, as the bus flow takes no message.
        if let Err(e) = api_flow_refused(&prog, root, path, &version) {
            refused = true;
            return Err(format!("this flow does not start: {e}"));
        }
        route = prog
            .api
            .as_deref()
            .and_then(|spec| spec.split_whitespace().nth(1))
            .unwrap_or_default()
            .to_string();
        let mut request = call.request;
        let (headers, withheld) = request_headers(&call.headers, &api_headers_wanted(&prog));
        request["headers"] = headers;
        input["request"] = request_recorded(&request, &withheld);
        input["request"]["path"] = Value::String(call.recorded_path);
        let event = api_event(&call.body, prog.reads_var("unreadable")).inspect_err(|_| not_json = true)?;
        // path parameters are variables, over the body's fields of the same name
        let mut given = call.params;
        given.insert("request".into(), request);
        let mut engine = vjs::Engine::live(root.to_path_buf(), pkg_of_path(root, path));
        engine.allow(budget::run_time().min(API_RUN_TIME));
        engine.arrived(Some(call.received));
        // a body in JSON is checked, whatever its form
        if prog.event.is_some() && prog.reads_var("unreadable") {
            engine.not_json(serde_json::from_slice::<serde::de::IgnoredAny>(&call.body).is_err());
        }
        engine.trace_under(traced.then_some(&hop));
        engine.carry(Some(hop.context()));
        engine.record_steps(record::on());
        engine.remember_in(Some(Arc::new(memory::OfApi(unit.clone()))));
        let run = vjs::run_with(&prog, &event, given, &mut engine);
        invoked = engine.take_spans();
        steps = engine.take_steps();
        failure = engine.take_failure();
        unfit = engine.take_unfit();
        received = engine.received_read();
        // the body goes to the record once the run is done with it, not copied
        input["event"] = event;
        run
    })();
    // The emits leave before the answer: a caller told 2xx can count on them.
    let marks: &[(String, Duration)] = result.as_ref().map(|ctx| ctx.marks.as_slice()).unwrap_or_default();
    let (unsent, remembered) = send_then_remember(marks, || memory::of_api(&unit), &call.body, || {
        result.as_ref().ok().and_then(|ctx| publish_emits(ctx, &hop.context()).err())
    });
    if let Some(e) = &remembered {
        eprintln!("[vejas] {unit}: remember: {e}");
    }
    // a body that is not JSON is the caller's error: a 400, as a flow's
    // `respond 400` is, and no failure of the flow
    let failed = (result.is_err() && !not_json && unfit.is_none()) || unsent.is_some();
    // A failed request counts no emit, as a failed run of the flow loop.
    let emits = match &result {
        Ok(ctx) if !failed => ctx.emits.len() as u64,
        _ => 0,
    };
    metrics::observe(&unit, !failed, emits, t0.elapsed().as_secs_f64());
    // what failed is said to who runs the flow: on the log, and on the run's
    // hop, in the ring and in the unit's health
    let error = match (&result, &unsent) {
        (Err(e), _) if !not_json => Some(e.as_str()),
        (_, Some(u)) => Some(u.error()),
        _ => None,
    };
    // a flow refused at load is said by its supervision
    if let Some(e) = error.filter(|_| !refused) {
        eprintln!("[vejas] {unit}: {e}");
    }
    // a body that is not JSON ran nothing
    if !not_json {
        let subjects = match &result {
            Ok(ctx) => ctx.emits.iter().map(|(subject, _)| subject.clone()).collect(),
            Err(_) => Vec::new(),
        };
        let subject = format!("{method} {route}");
        record_trace(&unit, &subject, !failed && unfit.is_none(), error.map(str::to_string), subjects, String::new(), None, Some(&hop), None);
    }
    let told = |e: &str| json!({"error": record::shown().error(e)}).to_string();
    // the type and the bytes of the flow's own answer, when it gave a type
    let reply = match (&result, &unsent) {
        (Ok(ctx), None) => ctx.reply.clone(),
        _ => None,
    };
    let (code, body) = match (&result, &unsent) {
        (Ok(_), Some(Unsent::Refused(e))) => (500, told(e)),
        (Ok(_), Some(Unsent::Unconfirmed(e))) => (
            503,
            told(&format!("the bus did not confirm this request's events ({e}), so some may be missing: send the request again")),
        ),
        (Ok(ctx), None) => match &ctx.response {
            Some((status, body, _)) => (*status, body.to_string()),
            None => (202, json!({"ok": true}).to_string()),
        },
        (Err(e), _) if not_json => (400, told(e)),
        (Err(_), _) if unfit.is_some() => (400, not_taken(unfit.as_deref())),
        (Err(e), _) if refused => (503, told(e)),
        // no room for it among the runs: the server says when to ask again
        (Err(e), _) if budget::crowded() => (503, told(e)),
        // A service that answered nothing (ADR-0032): the caller may try again.
        (Err(e), _) => match &failure {
            Some(f) if f.timed_out => (504, told(e)),
            // the flow's memory, which is the runtime's: the bus did not answer
            Some(f) if f.service.is_empty() => (503, told(e)),
            Some(_) => (502, told(e)),
            // the run's own error may quote what its caller is not to read
            None => (500, json!({"error": "the flow failed", "trace_id": format!("{:032x}", hop.context().trace_id)}).to_string()),
        },
    };
    if traced || (metrics::tracing() && failed) {
        for span in invoked {
            metrics::span(invoke_span(&unit, span));
        }
    }
    // a mark that was not written is in the record, sampled or not
    if metrics::wants(hop.sampled, failed || remembered.is_some()) {
        let subjects: Vec<String> = match &result {
            Ok(ctx) => ctx.emits.iter().map(|(s, _)| s.clone()).collect(),
            Err(_) => Vec::new(),
        };
        // what its emits carried: options, no id, since a request is no
        // message of the stream (ADR-0043)
        let options = match &result {
            Ok(ctx) if !ctx.options.is_empty() => {
                Some(record::EmitOptions {
                    unit: None,
                    ids: None,
                    numbers: Vec::new(),
                    hashes: Vec::new(),
                    duplicates: Vec::new(),
                    count: ctx.emits.len(),
                    options: ctx.options.clone(),
                })
            }
            _ => None,
        };
        let mut span = metrics::Span::hop(&hop, metrics::Kind::Server, &unit, start_nanos)
            .attr("http.request.method", method)
            .attr("http.response.status_code", code as i64)
            .attr("vejas.emits", emits);
        span = received_attr(span, received);
        if !route.is_empty() {
            span = span.attr("http.route", route);
        }
        if let Some(caller) = caller {
            span = span.attr("vejas.caller", caller);
        }
        if !version.is_empty() {
            span = span.attr("vejas.flow.version", metrics::Attr::Computed(version.into()));
        }
        if let Some(path) = &path {
            span = span.attr("code.file.path", metrics::Attr::Computed(relative_to(root, path).into()));
        }
        match &remembered {
            Some(e) => span = span.attr("vejas.remember.error", e.clone()),
            None if !failed && !marks.is_empty() => span = span.attr("vejas.remembered", marks.len() as i64),
            None => {}
        }
        if let Some(e) = result.err().filter(|_| !not_json).or(unsent.map(|u| u.error().to_string())) {
            span = span.failed(e);
        }
        record::end(
            span,
            record::Extras::new().emits(subjects).input_value(&input).answer(Some(&body)).steps(steps).options(options),
        );
    }
    (code, body, reply)
}

/// The routes of the API's clients that no flow declares, on the log: flows
/// come and go, so they are never refused.
pub(crate) fn say_undeclared(root: &Path) {
    let Some(clients) = api_clients() else { return };
    let Ok(routes) = api_routes(root) else { return };
    let declared: Vec<String> = routes.iter().map(ApiRoute::declared).collect();
    clients.undeclared(&declared).iter().for_each(|line| eprintln!("{line}"));
}

/// What a route answers: the statuses its flow writes, `default` for one it
/// computes, 202 for a flow with no `respond`, and what the runtime answers
/// itself. `API_RESPONSE` types the lowest of the 2xx, else what is computed.
fn responses(route: &ApiRoute) -> Value {
    let (written, computed) = route.flow.prog.as_ref().map(|prog| prog.statuses()).unwrap_or_default();
    let replies = route.flow.prog.as_ref().map(|prog| prog.replies()).unwrap_or_default();
    let schema = || route.resp_schema.clone().unwrap_or_else(|| json!({"type": "object"}));
    // the types that the responds of `status` write, beside the JSON of
    // `API_RESPONSE` where one of them sends its value as JSON, or none is
    let content = |status: Option<u16>, typed: bool| {
        let mut content = json!({});
        let of: Vec<_> = replies.iter().filter(|(at, _)| *at == status).map(|(_, sent)| sent).collect();
        if typed && (of.is_empty() || of.iter().any(|sent| sent.is_none())) {
            content["application/json"] = json!({"schema": schema()});
        }
        for (kind, base64) in of.into_iter().flatten() {
            let Some(kind) = kind else { continue };
            let schema = match (base64, crate::connectors::answer::is_json(kind)) {
                (true, _) => json!({"type": "string", "format": "binary"}),
                (false, false) => json!({"type": "string"}),
                (false, true) if typed => schema(),
                (false, true) => json!({"type": "object"}),
            };
            content[*kind] = json!({"schema": schema});
        }
        content
    };
    let put = |response: &mut Value, content: Value| {
        if content.as_object().is_some_and(|types| !types.is_empty()) {
            response["content"] = content;
        }
    };
    let mut all = json!({});
    for &status in &written {
        all[status.to_string()] = json!({"description": tiny_http::StatusCode(status).default_reason_phrase()});
    }
    let success = written.iter().find(|status| (200..300).contains(*status));
    for &status in &written {
        put(&mut all[status.to_string()], content(Some(status), Some(&status) == success));
    }
    if computed {
        all["default"] = json!({"description": "The status that the flow computes"});
        put(&mut all["default"], content(None, success.is_none()));
    } else if written.is_empty() {
        all["202"] = json!({"description": "Accepted"});
        put(&mut all["202"], content(None, true));
    }
    // a body that is not JSON, whatever the method, unless the flow reads
    // `unreadable`
    let not_json = (!route.takes_unreadable).then_some(("400", "The body is not JSON", "the body is not JSON"));
    let unfit = route.checks_body.then_some(("400", "The body is not what this flow takes", "the body is not what this flow takes"));
    for (status, alone, beside) in not_json.into_iter().chain(unfit).chain([("500", "Flow error", "flow error")]) {
        let description = &mut all[status]["description"];
        *description = match description.as_str() {
            Some(reason) => format!("{reason}, or {beside}").into(),
            None => alone.into(),
        };
    }
    all
}

/// The OpenAPI 3.0 document for every `api` flow, or for the routes of the
/// client `only` (ADR-0049). Info configurable via env.
pub(crate) fn openapi_json(root: &Path, only: Option<&Client>) -> Result<Value, String> {
    let mut paths = serde_json::Map::new();
    for r in api_routes(root)?.into_iter().filter(|r| only.is_none_or(|c| c.allows(&r.declared()))) {
        let path_str = r.path();
        let mut params: Vec<Value> = r
            .segs
            .iter()
            .filter_map(|s| match s {
                Seg::Param(p) => Some(json!({
                    "name": p, "in": "path", "required": true, "schema": {"type": "string"}
                })),
                _ => None,
            })
            .collect();
        // the headers the flow names, the ones it is given: once each, and
        // none any spelling of which reads as a credential
        let mut given: Vec<String> = Vec::new();
        for name in &r.headers {
            let lower = name.to_ascii_lowercase();
            if !given.contains(&lower) && !r.headers.iter().any(|w| w.eq_ignore_ascii_case(name) && header_carries_credential(w)) {
                given.push(lower);
            }
        }
        params.extend(given.into_iter().map(|name| {
            json!({"name": name, "in": "header", "required": false, "schema": {"type": "string"}})
        }));
        // Tag operations by their resource (the first literal path segment).
        let tag = r
            .segs
            .iter()
            .find_map(|s| match s {
                Seg::Lit(l) => Some(l.clone()),
                _ => None,
            })
            .unwrap_or_else(|| "default".into());
        let mut op = json!({
            "summary": r.summary,
            "operationId": r.op_id,
            "tags": [tag],
            "responses": responses(&r),
        });
        if !params.is_empty() {
            op["parameters"] = Value::Array(params);
        }
        if matches!(r.method.as_str(), "POST" | "PUT" | "PATCH") {
            // the body as sent (ADR-0039): any JSON, none at all, and any
            // bytes for a flow that reads `unreadable`
            let req_schema = r.req_schema.clone().unwrap_or_else(|| json!({}));
            let mut content = json!({"application/json": {"schema": req_schema}});
            if r.takes_unreadable {
                content["*/*"] = json!({"schema": {"type": "string", "format": "binary"}});
            }
            op["requestBody"] = json!({"required": r.checks_body, "content": content});
        }
        let entry = paths.entry(path_str).or_insert_with(|| json!({}));
        entry[r.method.to_ascii_lowercase()] = op;
    }
    Ok(json!({
        "openapi": "3.0.3",
        "info": {
            "title": env::var("VEJAS_API_TITLE").unwrap_or_else(|_| "Vejas API".into()),
            "version": env::var("VEJAS_API_VERSION").unwrap_or_else(|_| "1.0.0".into()),
            "description": env::var("VEJAS_API_DESCRIPTION").unwrap_or_default(),
        },
        "servers": [{"url": "/api"}],
        "paths": paths,
    }))
}

#[cfg(test)]
mod reply_tests;
