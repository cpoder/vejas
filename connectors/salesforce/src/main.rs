//! Vejas Salesforce connector: OAuth2 and Bulk API 2.0. It exports a query as
//! JSON lines on stdout, or writes the rows of one message (`ingest`).
//!
//! An isolated exec process (ADR-0011), run by exec-stream-source or exec-source
//! (export) and by exec-sink (ingest). HTTP goes through `curl`, whose settings,
//! token included, are in a 0600 file with no name (ADR-0008).
//!
//! stdout is data; stderr is what happens, and its last line says why the run
//! failed. The settings and the statuses are in the book's page "Salesforce".

use serde_json::{json, Map, Value};
use std::collections::{BTreeMap, HashMap, VecDeque};
use std::io::Write;
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

/// The message is refused: it goes to the dead letters at once.
const REFUSED: i32 = 65;
/// The org was not reached and nothing was sent.
const NOT_REACHED: i32 = 75;
/// The login is refused.
const NO_LOGIN: i32 = 77;

/// Why a run ends without having done its work.
#[derive(Debug)]
struct Fail {
    code: i32,
    why: String,
    /// The answer did not come: the request may have been done or not.
    lost: bool,
}

fn fail(code: i32, why: impl Into<String>) -> Fail {
    Fail { code, why: why.into(), lost: false }
}

fn status(v: &Value) {
    said(&v.to_string());
}
fn said(line: &str) {
    let _ = writeln!(std::io::stderr().lock(), "{line}");
}
/// A line of data. One that cannot be written ends the program.
fn emit(v: &Value) {
    let mut o = std::io::stdout().lock();
    if let Err(e) = writeln!(o, "{v}").and_then(|_| o.flush()) {
        said(&format!("the standard output cannot be written: {e}"));
        std::process::exit(1);
    }
}

/// At most `n` characters of `text`, on one line.
fn short(text: &str, n: usize) -> String {
    let line = text.split_whitespace().collect::<Vec<_>>().join(" ");
    match line.char_indices().nth(n) {
        Some((at, _)) => format!("{}…", &line[..at]),
        None => line,
    }
}

// ─────────────────────────── Settings ───────────────────────────
struct Settings {
    login_url: String,
    grant: String,
    client_id: String,
    client_secret: String,
    username: String,
    password: String,
    /// `SF_ACCESS_TOKEN` and `SF_INSTANCE_URL`: there is no login to make.
    fixed: Option<(String, String)>,
    version: String,
    job_time: Duration,
}

/// The value of a setting; an empty one is as none.
type Get<'a> = &'a dyn Fn(&str) -> Option<String>;

fn text(get: Get, name: &str, default: &str) -> String {
    get(name).filter(|v| !v.is_empty()).unwrap_or_else(|| default.to_string())
}

fn number(get: Get, name: &str, default: u64, at_least: u64) -> Result<u64, Fail> {
    let value = text(get, name, &default.to_string());
    match value.parse::<u64>() {
        Ok(n) if n >= at_least && n <= u64::from(u32::MAX) => Ok(n),
        _ => Err(fail(1, format!("{name} is a whole number, {at_least} or more, not \"{value}\""))),
    }
}

fn one_of(get: Get, name: &str, default: &str, known: &[&str]) -> Result<String, Fail> {
    let value = text(get, name, default);
    if known.contains(&value.as_str()) {
        return Ok(value);
    }
    let said = if value.is_empty() { "is required: one of".to_string() } else { format!("\"{value}\" is not one of") };
    Err(fail(1, format!("{name} {said} {}", known.join(", "))))
}

impl Settings {
    fn read(get: Get) -> Result<Settings, Fail> {
        let version = text(get, "SF_API_VERSION", "v60.0");
        let digits = |s: &str| !s.is_empty() && s.bytes().all(|b| b.is_ascii_digit());
        if !version.strip_prefix('v').and_then(|v| v.split_once('.')).is_some_and(|(a, b)| digits(a) && digits(b)) {
            return Err(fail(1, format!("SF_API_VERSION is like v60.0, not \"{version}\"")));
        }
        let token = text(get, "SF_ACCESS_TOKEN", "");
        let instance = text(get, "SF_INSTANCE_URL", "");
        Ok(Settings {
            login_url: text(get, "SF_LOGIN_URL", "https://login.salesforce.com"),
            grant: text(get, "SF_GRANT_TYPE", "password"),
            client_id: text(get, "SF_CLIENT_ID", ""),
            client_secret: text(get, "SF_CLIENT_SECRET", ""),
            username: text(get, "SF_USERNAME", ""),
            password: text(get, "SF_PASSWORD", ""),
            fixed: (!token.is_empty() && !instance.is_empty()).then_some((token, instance)),
            version,
            job_time: Duration::from_secs(number(get, "SF_JOB_TIMEOUT_SECS", 3600, 1)?),
        })
    }
}

struct Export {
    query: String,
    operation: String,
    page: u64,
    interval: u64,
}

impl Export {
    fn read(get: Get) -> Result<Export, Fail> {
        let query = text(get, "SF_QUERY", "");
        if query.is_empty() {
            return Err(fail(1, "SF_QUERY is required"));
        }
        Ok(Export {
            query,
            operation: one_of(get, "SF_QUERY_OPERATION", "query", &["query", "queryAll"])?,
            page: number(get, "SF_MAX_RECORDS", 10000, 1)?,
            interval: number(get, "SF_INTERVAL_SECS", 0, 0)?,
        })
    }
}

struct Ingest {
    object: String,
    operation: String,
    external_id: String,
}

impl Ingest {
    fn read(get: Get) -> Result<Ingest, Fail> {
        let operation = one_of(get, "SF_OPERATION", "", &["insert", "update", "upsert", "delete"])?;
        let external_id = text(get, "SF_EXTERNAL_ID", "");
        if operation == "upsert" && external_id.is_empty() {
            return Err(fail(1, "SF_EXTERNAL_ID is required with SF_OPERATION upsert"));
        }
        Ok(Ingest { object: text(get, "SF_OBJECT", "Account"), operation, external_id })
    }
}

// ─────────────────────────── HTTP via curl ───────────────────────────
fn q(v: &str) -> String {
    let v = v.replace('\\', "\\\\").replace('"', "\\\"").replace('\n', "\\n").replace('\r', "\\r");
    format!("\"{v}\"")
}
/// Percent-encode a form value (application/x-www-form-urlencoded).
fn enc(s: &str) -> String {
    let mut out = String::new();
    for b in s.bytes() {
        match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => out.push(b as char),
            _ => out.push_str(&format!("%{b:02X}")),
        }
    }
    out
}

struct Request<'a> {
    method: &'a str,
    url: String,
    headers: Vec<(&'a str, String)>,
    body: Option<&'a str>,
    /// A page of results or the upload of a batch: no limit on the whole of it,
    /// only on the time with nothing moving.
    large: bool,
}

struct Response {
    code: u16,
    headers: Vec<(String, String)>,
    body: String,
}

impl Response {
    fn header(&self, name: &str) -> Option<&str> {
        self.headers.iter().find(|(k, _)| k.eq_ignore_ascii_case(name)).map(|(_, v)| v.as_str())
    }
}

/// curl's settings, in a file that only this user reads. Where `/proc` is, the
/// file has no name left when curl starts, so nothing stays however the program
/// ends; elsewhere it is removed when this is dropped.
struct ConfigFile {
    file: std::fs::File,
    path: std::path::PathBuf,
    named: bool,
}

impl ConfigFile {
    fn write(text: &str) -> std::io::Result<ConfigFile> {
        use std::os::unix::fs::OpenOptionsExt;
        let now = std::time::UNIX_EPOCH.elapsed().map(|d| d.as_nanos()).unwrap_or(0);
        let path = std::env::temp_dir().join(format!("vsf-{}-{now:x}.cfg", std::process::id()));
        let file = std::fs::OpenOptions::new().write(true).create_new(true).mode(0o600).open(&path)?;
        let mut made = ConfigFile { file, path, named: true };
        made.file.write_all(text.as_bytes())?;
        if std::path::Path::new("/proc/self/fd").exists() {
            std::fs::remove_file(&made.path)?;
            made.named = false;
        }
        Ok(made)
    }

    /// What curl is given to read it.
    fn name(&self) -> std::path::PathBuf {
        use std::os::fd::AsRawFd;
        if self.named {
            return self.path.clone();
        }
        format!("/proc/{}/fd/{}", std::process::id(), self.file.as_raw_fd()).into()
    }
}

impl Drop for ConfigFile {
    fn drop(&mut self) {
        if self.named {
            let _ = std::fs::remove_file(&self.path);
        }
    }
}

/// One request through curl. The URL and the headers are in the settings file;
/// the body goes over stdin.
fn http(r: &Request) -> Result<Response, Fail> {
    let mut cfg = String::from(
        "silent\nshow-error\ninclude\nsuppress-connect-headers\ngloboff\nconnect-timeout = 10\nspeed-limit = 1\nspeed-time = 60\n",
    );
    if !r.large {
        cfg.push_str("max-time = 120\n");
    }
    cfg.push_str(&format!("request = {}\nurl = {}\n", q(r.method), q(&r.url)));
    for (k, v) in &r.headers {
        cfg.push_str(&format!("header = {}\n", q(&format!("{k}: {v}"))));
    }
    if r.body.is_some() {
        cfg.push_str("data-binary = @-\n");
    }
    let cannot = |e: std::io::Error| fail(1, format!("curl cannot be run: {e}"));
    let file = ConfigFile::write(&cfg).map_err(cannot)?;
    let mut child = Command::new("curl")
        .arg("-K")
        .arg(file.name())
        .stdin(if r.body.is_some() { Stdio::piped() } else { Stdio::null() })
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .map_err(cannot)?;
    if let (Some(body), Some(mut stdin)) = (r.body, child.stdin.take()) {
        // A curl that stops before it has read its body says why itself.
        let _ = stdin.write_all(body.as_bytes());
    }
    let out = child.wait_with_output().map_err(cannot)?;
    if !out.status.success() {
        // The network's errors of curl: resolve, connect, HTTP/2, a transfer
        // cut short, a time limit, TLS connect, nothing answered, send, receive.
        let network = matches!(out.status.code(), Some(5 | 6 | 7 | 16 | 18 | 28 | 35 | 52 | 55 | 56 | 92));
        let why = format!("curl: {}", short(&String::from_utf8_lossy(&out.stderr), 300));
        return Err(Fail { code: 1, why, lost: network });
    }
    parse_response(&String::from_utf8_lossy(&out.stdout)).map_err(|why| Fail { code: 1, why, lost: true })
}

/// Splits what curl writes with `include` into status, headers and body, passing
/// over every 1xx block.
fn parse_response(raw: &str) -> Result<Response, String> {
    let mut rest = raw;
    loop {
        let (head, after) = rest.split_once("\r\n\r\n").ok_or("no header/body separator")?;
        let status_line = head.lines().next().unwrap_or("");
        let code = status_line
            .split_whitespace()
            .nth(1)
            .and_then(|s| s.parse::<u16>().ok())
            .ok_or_else(|| format!("bad status line: {status_line}"))?;
        if code < 200 {
            rest = after;
            continue;
        }
        let headers = head
            .lines()
            .skip(1)
            .filter_map(|l| l.split_once(':').map(|(k, v)| (k.trim().to_string(), v.trim().to_string())))
            .collect();
        return Ok(Response { code, headers, body: after.to_string() });
    }
}

// ─────────────────────────── What is asked again ───────────────────────────
/// How long a request is asked again: `tries` times at least, and until `until`.
#[derive(Clone, Copy)]
struct Patience {
    tries: u32,
    until: Instant,
}

/// A login, the creation of a job.
fn four_tries() -> Patience {
    Patience { tries: 4, until: Instant::now() }
}
fn once() -> Patience {
    Patience { tries: 1, until: Instant::now() }
}
/// A poll, a page, the rows refused: for as long as the job's time lasts.
fn while_the_job_lasts(until: Instant) -> Patience {
    Patience { tries: 4, until }
}

/// The wait before try number `tried + 1`: 1 s, 2, 4, up to 30.
fn pause(tried: u32) -> Duration {
    Duration::from_secs((1u64 << tried.saturating_sub(1).min(5)).min(30))
}

/// An answer that says to ask again later.
fn busy(r: &Response) -> bool {
    matches!(r.code, 408 | 429 | 500..=599) || (r.code == 403 && r.body.contains("REQUEST_LIMIT_EXCEEDED"))
}

/// Asks until an answer that is not "later" comes, or patience ends.
fn ask(what: &str, request: &Request, patience: Patience) -> Result<Response, Fail> {
    let mut tried = 0;
    loop {
        tried += 1;
        let (why, after) = match http(request) {
            Ok(r) if !busy(&r) => return Ok(r),
            Ok(r) => {
                let after = r.header("Retry-After").and_then(|v| v.parse::<u64>().ok());
                (format!("{what} answered {}: {}", r.code, short(&r.body, 300)), after)
            }
            Err(e) if e.lost => (format!("{what}: {}", e.why), None),
            Err(e) => return Err(fail(e.code, format!("{what}: {}", e.why))),
        };
        let now = Instant::now();
        if tried >= patience.tries && now >= patience.until {
            return Err(Fail { code: 1, why, lost: true });
        }
        let mut wait = after.map_or_else(|| pause(tried), Duration::from_secs);
        // A long Retry-After does not outlast the job's time.
        wait = wait.min(patience.until.saturating_duration_since(now).max(Duration::from_secs(30)));
        status(&json!({"stage": "retry", "why": why, "in_secs": wait.as_secs()}));
        std::thread::sleep(wait);
    }
}

// ─────────────────────────── Salesforce ───────────────────────────
struct Org<'a> {
    set: &'a Settings,
    /// Token and instance URL, once logged in.
    session: Option<(String, String)>,
}

impl<'a> Org<'a> {
    fn new(set: &'a Settings) -> Org<'a> {
        Org { set, session: set.fixed.clone() }
    }

    fn login(&self) -> Result<(String, String), Fail> {
        let s = self.set;
        let mut form = format!(
            "grant_type={}&client_id={}&client_secret={}",
            enc(&s.grant),
            enc(&s.client_id),
            enc(&s.client_secret)
        );
        if s.grant == "password" {
            form += &format!("&username={}&password={}", enc(&s.username), enc(&s.password));
        }
        let request = Request {
            method: "POST",
            url: format!("{}/services/oauth2/token", s.login_url),
            headers: vec![("Content-Type", "application/x-www-form-urlencoded".into())],
            body: Some(&form),
            large: false,
        };
        let r = ask("the login", &request, four_tries()).map_err(|e| fail(NOT_REACHED, e.why))?;
        if r.code != 200 {
            let refused = r.code == 401 || r.body.contains("invalid_grant") || r.body.contains("invalid_client");
            let code = if refused { NO_LOGIN } else { 1 };
            return Err(fail(code, format!("the login is refused ({}): {}", r.code, short(&r.body, 300))));
        }
        let v = object("the login", &r.body)?;
        let part = |key: &str| {
            v[key].as_str().map(str::to_string).ok_or_else(|| fail(1, format!("no {key} in the login's answer")))
        };
        let session = (part("access_token")?, part("instance_url")?);
        status(&json!({"stage": "auth", "instance": session.1}));
        Ok(session)
    }

    /// One request of the REST API: `path` follows `/services/data/{version}/`.
    /// A 401 is answered by one new login.
    fn call(
        &mut self,
        what: &str,
        method: &str,
        path: &str,
        body: Option<(&str, &str)>,
        large: bool,
        patience: Patience,
    ) -> Result<Response, Fail> {
        let mut again = false;
        loop {
            let (token, instance) = match &self.session {
                Some(s) => s.clone(),
                None => {
                    let s = self.login()?;
                    self.session = Some(s.clone());
                    s
                }
            };
            let mut headers = vec![("Authorization", format!("Bearer {token}"))];
            if let Some((kind, _)) = body {
                headers.push(("Content-Type", kind.to_string()));
            }
            let request = Request {
                method,
                url: format!("{instance}/services/data/{}/{path}", self.set.version),
                headers,
                body: body.map(|(_, b)| b),
                large,
            };
            let r = ask(what, &request, patience)?;
            match r.code {
                200..=299 => return Ok(r),
                401 if !again && self.set.fixed.is_none() => {
                    again = true;
                    self.session = None;
                }
                code => {
                    let why = format!("{what} answered {code}: {}", short(&r.body, 300));
                    return Err(fail(if code == 401 { NO_LOGIN } else { 1 }, why));
                }
            }
        }
    }

    /// The creation of a job: nothing is sent yet, so an org that is not reached
    /// is one to come back to.
    fn create(&mut self, kind: &str, job: &Value) -> Result<String, Fail> {
        let body = job.to_string();
        let r = self
            .call("the creation of the job", "POST", &format!("jobs/{kind}"), Some(("application/json", &body)), false, four_tries())
            .map_err(|e| if e.lost { fail(NOT_REACHED, e.why) } else { e })?;
        let v = object("the creation of the job", &r.body)?;
        v["id"].as_str().map(str::to_string).ok_or_else(|| fail(1, "no job id in the answer"))
    }

    fn job(&mut self, kind: &str, id: &str, patience: Patience) -> Result<Value, Fail> {
        let what = format!("the state of job {id}");
        let r = self.call(&what, "GET", &format!("jobs/{kind}/{id}"), None, false, patience)?;
        object(&what, &r.body)
    }

    fn set_state(&mut self, kind: &str, id: &str, state: &str, patience: Patience) -> Result<(), Fail> {
        let what = format!("job {id} set to {state}");
        let body = json!({"state": state}).to_string();
        self.call(&what, "PATCH", &format!("jobs/{kind}/{id}"), Some(("application/json", &body)), false, patience)
            .map(|_| ())
    }

    /// Waits for the job to end. A job that has not ended by `until` is aborted:
    /// the answer then is the job as it is after that, with `timed_out`.
    fn wait(&mut self, kind: &str, id: &str, until: Instant) -> Result<Value, Fail> {
        let began = Instant::now();
        let mut apart = Duration::from_secs(1);
        let mut shown = (String::new(), began);
        let state = loop {
            let job = match self.job(kind, id, while_the_job_lasts(until)) {
                Ok(job) => job,
                Err(e) if e.lost => break format!("not read ({})", e.why),
                Err(e) => return Err(e),
            };
            let state = job["state"].as_str().unwrap_or("").to_string();
            if matches!(state.as_str(), "JobComplete" | "Failed" | "Aborted") {
                return Ok(job);
            }
            if state != shown.0 || shown.1.elapsed() >= Duration::from_secs(60) {
                status(&json!({"stage": "poll", "job": id, "state": state}));
                shown = (state.clone(), Instant::now());
            }
            let left = until.saturating_duration_since(Instant::now());
            if left.is_zero() {
                break state;
            }
            if began.elapsed() >= Duration::from_secs(10) {
                apart = (apart * 2).min(Duration::from_secs(10));
            }
            std::thread::sleep(apart.min(left));
        };
        let late = format!(
            "job {id} had not ended after {} s: it was {state}",
            self.set.job_time.as_secs()
        );
        let aborted = self.set_state(kind, id, "Aborted", four_tries());
        // The job may have ended by itself meanwhile: what it says counts.
        let mut job = self.job(kind, id, four_tries()).map_err(|e| fail(1, format!("{late}; {}", e.why)))?;
        match job["state"].as_str().unwrap_or("") {
            "JobComplete" => Ok(job),
            "Failed" | "Aborted" => {
                job["timed_out"] = Value::String(format!("{late}; it is aborted"));
                Ok(job)
            }
            _ => {
                let why = aborted.err().map_or_else(|| "it is still not ended".to_string(), |e| e.why);
                Err(fail(1, format!("{late}; it could not be aborted: {why}")))
            }
        }
    }
}

fn object(what: &str, body: &str) -> Result<Value, Fail> {
    serde_json::from_str::<Value>(body.trim())
        .ok()
        .filter(Value::is_object)
        .ok_or_else(|| fail(1, format!("{what} is no JSON object: {}", short(body, 200))))
}

// ─────────────────────────── CSV ───────────────────────────
/// Parse a full CSV document into records, honoring quoted fields (with ""
/// escapes) that may contain commas and newlines.
fn parse_csv(data: &str) -> Vec<Vec<String>> {
    let mut records = Vec::new();
    let mut record = Vec::new();
    let mut field = String::new();
    let mut in_quotes = false;
    let mut chars = data.chars().peekable();
    while let Some(c) = chars.next() {
        if in_quotes {
            if c == '"' {
                if chars.peek() == Some(&'"') {
                    field.push('"');
                    chars.next();
                } else {
                    in_quotes = false;
                }
            } else {
                field.push(c);
            }
        } else {
            match c {
                '"' => in_quotes = true,
                ',' => record.push(std::mem::take(&mut field)),
                '\n' => {
                    record.push(std::mem::take(&mut field));
                    records.push(std::mem::take(&mut record));
                }
                '\r' => {}
                _ => field.push(c),
            }
        }
    }
    if !field.is_empty() || !record.is_empty() {
        record.push(field);
        records.push(record);
    }
    records
}

fn csv_line<'a>(cells: impl Iterator<Item = &'a str>) -> String {
    cells
        .map(|s| {
            if s.contains([',', '"', '\n', '\r']) {
                format!("\"{}\"", s.replace('"', "\"\""))
            } else {
                s.to_string()
            }
        })
        .collect::<Vec<_>>()
        .join(",")
}

/// A value in an upload. `clears` (update, upsert): a null sets the field to
/// null, which the Bulk API writes `#N/A`; an empty cell leaves it as it is.
fn cell(value: Option<&Value>, clears: bool) -> String {
    match value {
        None => String::new(),
        Some(Value::Null) if clears => "#N/A".to_string(),
        Some(Value::Null) => String::new(),
        Some(Value::String(s)) => s.clone(),
        Some(other) => other.to_string(),
    }
}

// ─────────────────────────── The rows of a message ───────────────────────────
/// A row as the message had it, and its fields (out of a `row` or `fields`
/// wrapper).
struct Row {
    given: Value,
    fields: Map<String, Value>,
}

fn kind_of(v: &Value) -> &'static str {
    match v {
        Value::Null => "a null",
        Value::Bool(_) => "a boolean",
        Value::Number(_) => "a number",
        Value::String(_) => "a text",
        Value::Array(_) => "a list",
        Value::Object(_) => "an object",
    }
}

fn row(at: usize, given: Value) -> Result<Row, Fail> {
    let n = at + 1;
    let Value::Object(outer) = &given else {
        return Err(fail(REFUSED, format!("row {n}: {} where an object is wanted", kind_of(&given))));
    };
    let inner = ["row", "fields"].iter().find_map(|k| outer.get(*k)?.as_object()).filter(|_| outer.len() == 1);
    let fields = inner.unwrap_or(outer).clone();
    if fields.is_empty() {
        return Err(fail(REFUSED, format!("row {n}: an object with no field")));
    }
    if let Some((name, _)) = fields.iter().find(|(_, v)| v.as_str() == Some("#N/A")) {
        return Err(fail(REFUSED, format!("row {n}: {name} is the text #N/A, which Salesforce reads as null")));
    }
    Ok(Row { given, fields })
}

/// The rows of a body: a list, an object with a `rows` or `accounts` list, one
/// object, or JSON lines.
fn rows_of(body: &str) -> Result<Vec<Row>, Fail> {
    let given: Vec<Value> = match serde_json::from_str::<Value>(body.trim()) {
        Ok(Value::Array(rows)) => rows,
        Ok(Value::Object(mut doc)) => match doc.remove("rows").map(|v| ("rows", v)).or_else(|| doc.remove("accounts").map(|v| ("accounts", v))) {
            Some((_, Value::Array(rows))) => rows,
            Some((key, other)) => {
                return Err(fail(REFUSED, format!("{key} is {} where a list is wanted", kind_of(&other))));
            }
            None => vec![Value::Object(doc)],
        },
        Ok(other) => return Err(fail(REFUSED, format!("the body is {} where rows are wanted", kind_of(&other)))),
        Err(whole) => {
            let mut rows = Vec::new();
            for line in body.lines().filter(|l| !l.trim().is_empty()) {
                match serde_json::from_str::<Value>(line.trim()) {
                    Ok(Value::Array(list)) => rows.extend(list),
                    Ok(one) => rows.push(one),
                    Err(_) => return Err(fail(REFUSED, format!("the body is not JSON: {whole}"))),
                }
            }
            if rows.is_empty() {
                return Err(fail(REFUSED, "the body is empty"));
            }
            rows
        }
    };
    given.into_iter().enumerate().map(|(at, v)| row(at, v)).collect()
}

/// What is uploaded: the columns are every field of the rows, and each row's
/// line is kept to find the row again.
fn upload_of(rows: &[Row], operation: &str) -> (Vec<String>, Vec<String>) {
    let mut cols: Vec<String> = Vec::new();
    for r in rows {
        for k in r.fields.keys() {
            if !cols.iter().any(|c| c == k) {
                cols.push(k.clone());
            }
        }
    }
    let clears = matches!(operation, "update" | "upsert");
    let lines = rows
        .iter()
        .map(|r| {
            let cells: Vec<String> = cols.iter().map(|c| cell(r.fields.get(c), clears)).collect();
            csv_line(cells.iter().map(String::as_str))
        })
        .collect();
    (cols, lines)
}

/// The rows that the lists of a job name, found by the text of their line, each
/// used once: (row, reason), in the message's order. A list is its CSV and the
/// reason of a row that it gives none for. `None` when a listed row is none of
/// those sent.
fn found_again(cols: &[String], lines: &[String], lists: &[(String, String)]) -> Option<Vec<(usize, String)>> {
    let mut at: HashMap<&str, VecDeque<usize>> = HashMap::new();
    for (i, line) in lines.iter().enumerate() {
        at.entry(line).or_default().push_back(i);
    }
    let mut found = Vec::new();
    for (csv, reason) in lists {
        let records = parse_csv(csv);
        let Some((head, data)) = records.split_first().filter(|(_, data)| !data.is_empty()) else {
            continue;
        };
        let place = |name: &str| head.iter().position(|h| h == name);
        let columns: Vec<usize> = cols.iter().map(|c| place(c)).collect::<Option<_>>()?;
        let error = place("sf__Error");
        for r in data {
            let line = csv_line(columns.iter().map(|&i| r.get(i).map_or("", String::as_str)));
            let i = at.get_mut(line.as_str())?.pop_front()?;
            let why = error.and_then(|e| r.get(e)).unwrap_or(reason);
            found.push((i, short(why, 200)));
        }
    }
    found.sort_by_key(|f| f.0);
    Some(found)
}

// ─────────────────────────── Ingest ───────────────────────────
/// Creates a job and uploads the batch. When the answer to the upload is lost,
/// the job is aborted, nothing of it being processed, and another is made.
fn uploaded(org: &mut Org, set: &Ingest, csv: &str) -> Result<String, Fail> {
    let mut job = json!({"object": set.object, "operation": set.operation, "contentType": "CSV", "lineEnding": "LF"});
    if set.operation == "upsert" {
        job["externalIdFieldName"] = json!(set.external_id);
    }
    let mut tried = 0;
    loop {
        tried += 1;
        let id = org.create("ingest", &job)?;
        status(&json!({"stage": "ingest_job", "id": id, "object": set.object, "operation": set.operation}));
        let path = format!("jobs/ingest/{id}/batches");
        match org.call("the upload", "PUT", &path, Some(("text/csv", csv)), true, once()) {
            Ok(_) => return Ok(id),
            Err(e) => {
                let _ = org.set_state("ingest", &id, "Aborted", once());
                if !e.lost || tried >= 4 {
                    return Err(e);
                }
                std::thread::sleep(pause(tried));
            }
        }
    }
}

/// Closes the job, so that it is processed. When the answer is lost, the job's
/// state is read first: it is closed again only if it is still open.
fn close(org: &mut Org, id: &str, until: Instant) -> Result<(), Fail> {
    let mut tried = 0;
    loop {
        tried += 1;
        let Err(e) = org.set_state("ingest", id, "UploadComplete", once()) else {
            return Ok(());
        };
        if !e.lost {
            // A closing that was not answered may have been taken since.
            if tried > 1 && org.job("ingest", id, four_tries())?["state"] != "Open" {
                return Ok(());
            }
            let _ = org.set_state("ingest", id, "Aborted", once());
            return Err(e);
        }
        std::thread::sleep(pause(tried));
        let job = org.job("ingest", id, while_the_job_lasts(until))?;
        if job["state"] != "Open" {
            return Ok(());
        }
        if tried >= 4 && Instant::now() >= until {
            return Err(fail(1, format!("job {id} could not be closed: {}", e.why)));
        }
    }
}

/// How the rows of a job ended.
enum Outcome {
    All(Value),
    /// The org refused these (row, reason), and took the others.
    Part(Vec<(usize, String)>),
}

fn outcome(org: &mut Org, set: &Ingest, id: &str, job: &Value, cols: &[String], lines: &[String], until: Instant) -> Result<Outcome, Fail> {
    let total = lines.len() as u64;
    let state = job["state"].as_str().unwrap_or("");
    let processed = job["numberRecordsProcessed"].as_u64().unwrap_or(0);
    let failed = job["numberRecordsFailed"].as_u64().unwrap_or(0);
    let done = state == "JobComplete";
    let all = || {
        Outcome::All(json!({"ok": true, "job": id, "object": set.object, "operation": set.operation,
            "records": total, "processed": processed, "failed": 0, "succeeded": processed}))
    };
    if done && failed == 0 {
        return Ok(all());
    }
    let ended = job["timed_out"].as_str().map(str::to_string).unwrap_or_else(|| {
        let message = job["errorMessage"].as_str().unwrap_or("");
        if done {
            format!("job {id}")
        } else {
            format!("job {id} is {state}: {}", short(message, 300))
        }
    });
    let taken = processed.saturating_sub(failed);
    let unread = |why: &str| fail(REFUSED, format!("{ended}; rows are refused and their list did not come ({why}): see job {id}"));
    let mut lists = Vec::new();
    for (list, reason) in [("failedResults", "refused"), ("unprocessedrecords", "not processed")] {
        let what = format!("the {list} of job {id}");
        let path = format!("jobs/ingest/{id}/{list}/");
        match org.call(&what, "GET", &path, None, true, while_the_job_lasts(until)) {
            Ok(r) => lists.push((r.body, format!("{reason}: {ended}"))),
            // Nothing was taken: the message can be given whole again.
            Err(e) if taken == 0 && !done => return Err(fail(1, format!("{ended}; {}", e.why))),
            Err(e) => return Err(unread(&e.why)),
        }
    }
    let refused = found_again(cols, lines, &lists).ok_or_else(|| unread("they name a row that was not sent"))?;
    if !done && taken == 0 {
        let why = refused.first().map_or("", |r| r.1.as_str());
        return Err(fail(1, format!("{ended}; no row was taken: {why}")));
    }
    let expected = if done { failed } else { total.saturating_sub(taken) };
    if (refused.len() as u64) < expected {
        return Err(unread(&format!("{} rows listed of {expected}", refused.len())));
    }
    if refused.len() as u64 == total {
        return Err(fail(1, format!("every row is refused: {}", reasons(&refused))));
    }
    // A job that was aborted once all its rows were taken.
    if refused.is_empty() {
        return Ok(all());
    }
    Ok(Outcome::Part(refused))
}

/// The first reasons, each with how many rows have it.
fn reasons(refused: &[(usize, String)]) -> String {
    let mut counted: BTreeMap<&str, (usize, usize)> = BTreeMap::new();
    for (n, (_, why)) in refused.iter().enumerate() {
        counted.entry(why).or_insert((n, 0)).1 += 1;
    }
    let mut first: Vec<_> = counted.into_iter().collect();
    first.sort_by_key(|(_, (at, _))| *at);
    let said: Vec<String> = first.iter().take(3).map(|(why, (_, n))| format!("{why} ({n})")).collect();
    said.join("; ")
}

fn ingest(set: &Settings, to: &Ingest, rows: Vec<Row>) -> Result<i32, Fail> {
    if rows.is_empty() {
        status(&json!({"ok": true, "note": "no rows to ingest"}));
        emit(&json!({"ok": true, "processed": 0, "created": 0}));
        return Ok(0);
    }
    let (cols, lines) = upload_of(&rows, &to.operation);
    let mut csv = csv_line(cols.iter().map(String::as_str));
    for line in &lines {
        csv.push('\n');
        csv.push_str(line);
    }
    csv.push('\n');
    let mut org = Org::new(set);
    let id = uploaded(&mut org, to, &csv)?;
    let until = Instant::now() + set.job_time;
    // Once a job may be processed, "not reached, nothing sent" is not the end.
    let sent = |e: Fail| if e.code == NOT_REACHED { fail(1, e.why) } else { e };
    close(&mut org, &id, until).map_err(sent)?;
    let job = org.wait("ingest", &id, until).map_err(sent)?;
    match outcome(&mut org, to, &id, &job, &cols, &lines, until)? {
        Outcome::All(summary) => {
            status(&summary);
            emit(&summary);
            Ok(0)
        }
        Outcome::Part(refused) => {
            let given: Vec<&Value> = refused.iter().map(|(i, _)| &rows[*i].given).collect();
            let errors: Vec<&str> = refused.iter().map(|(_, why)| why.as_str()).collect();
            emit(&json!({"rest": {"rows": given, "errors": errors}}));
            let why = format!("{} of {} rows refused: {}", refused.len(), rows.len(), reasons(&refused));
            Err(fail(REFUSED, why))
        }
    }
}

fn run_ingest(set: &Settings, get: Get) -> Result<i32, Fail> {
    let to = Ingest::read(get)?;
    let body = std::io::read_to_string(std::io::stdin()).map_err(|e| {
        let code = if e.kind() == std::io::ErrorKind::InvalidData { REFUSED } else { 1 };
        fail(code, format!("the body cannot be read: {e}"))
    })?;
    ingest(set, &to, rows_of(&body)?)
}

// ─────────────────────────── Export ───────────────────────────
/// What the text of a cell is, by the type of its field.
#[derive(Clone, Copy, PartialEq, Debug)]
enum Type {
    Bool,
    Number,
    Text,
}

impl Type {
    fn of(salesforce: &str) -> Type {
        match salesforce {
            "boolean" => Type::Bool,
            "int" | "double" | "currency" | "percent" => Type::Number,
            _ => Type::Text,
        }
    }

    /// An empty cell is null; a text that is not of the type stays text.
    fn value(self, cell: &str) -> Value {
        match (self, cell) {
            (_, "") => Value::Null,
            (Type::Bool, "true") => Value::Bool(true),
            (Type::Bool, "false") => Value::Bool(false),
            // A number keeps the digits given.
            (Type::Number, _) => serde_json::from_str::<serde_json::Number>(cell)
                .map_or_else(|_| Value::String(cell.to_string()), Value::Number),
            _ => Value::String(cell.to_string()),
        }
    }
}

/// The type of the field that `column` names on `object`. A path follows each
/// relationship that leads to one object. `None`: there is no such field.
fn type_of(column: &str, object: &str, describe: &mut dyn FnMut(&str) -> Result<Value, Fail>) -> Result<Option<Type>, Fail> {
    let mut object = object.to_string();
    let mut path = column.split('.').peekable();
    while let Some(part) = path.next() {
        let doc = describe(&object)?;
        let is = |field: &Value, key: &str| field[key].as_str().is_some_and(|n| n.eq_ignore_ascii_case(part));
        let fields = doc["fields"].as_array().map(Vec::as_slice).unwrap_or_default();
        if path.peek().is_none() {
            let field = fields.iter().find(|f| is(f, "name"));
            return Ok(field.map(|f| Type::of(f["type"].as_str().unwrap_or(""))));
        }
        let to = fields.iter().find(|f| is(f, "relationshipName")).and_then(|f| f["referenceTo"].as_array());
        match to.map(Vec::as_slice) {
            Some([one]) if one.is_string() => object = one.as_str().unwrap_or("").to_string(),
            _ => return Ok(None),
        }
    }
    Ok(None)
}

/// The types of the columns, from the object's describe. A describe that the org
/// refuses leaves every column text.
fn types(org: &mut Org, object_name: &str, columns: &[String], until: Instant) -> Result<Vec<Type>, Fail> {
    let mut read: HashMap<String, Value> = HashMap::new();
    let mut describe = |name: &str| -> Result<Value, Fail> {
        if let Some(doc) = read.get(name) {
            return Ok(doc.clone());
        }
        let what = format!("the describe of {name}");
        let r = org.call(&what, "GET", &format!("sobjects/{}/describe", enc(name)), None, false, while_the_job_lasts(until))?;
        let doc = object(&what, &r.body)?;
        read.insert(name.to_string(), doc.clone());
        Ok(doc)
    };
    let mut of = Vec::new();
    let mut unknown = Vec::new();
    for column in columns {
        match type_of(column, object_name, &mut describe) {
            Ok(Some(t)) => of.push(t),
            Ok(None) => {
                unknown.push(column.as_str());
                of.push(Type::Text);
            }
            Err(e) if e.lost || e.code != 1 => return Err(e),
            Err(e) => {
                said(&format!("every column is left as text: {}", e.why));
                return Ok(vec![Type::Text; columns.len()]);
            }
        }
    }
    if !unknown.is_empty() {
        said(&format!("left as text, being no field of {object_name}: {}", unknown.join(", ")));
    }
    Ok(of)
}

fn export_once(org: &mut Org, set: &Export) -> Result<(), Fail> {
    let id = org.create("query", &json!({"operation": set.operation, "query": set.query}))?;
    status(&json!({"stage": "job", "id": id}));
    let until = Instant::now() + org.set.job_time;
    let job = org.wait("query", &id, until)?;
    if let Some(late) = job["timed_out"].as_str() {
        return Err(fail(1, late));
    }
    if job["state"] != "JobComplete" {
        let message = job["errorMessage"].as_str().unwrap_or("");
        return Err(fail(1, format!("job {id} is {}: {}", job["state"].as_str().unwrap_or(""), short(message, 300))));
    }
    let mut of: Option<Vec<Type>> = None;
    let mut locator = String::new();
    let mut total = 0u64;
    loop {
        let mut path = format!("jobs/query/{id}/results?maxRecords={}", set.page);
        if !locator.is_empty() {
            path += &format!("&locator={}", enc(&locator));
        }
        let what = format!("a page of job {id}");
        let page = org.call(&what, "GET", &path, None, true, while_the_job_lasts(until))?;
        let records = parse_csv(&page.body);
        if let Some((head, data)) = records.split_first() {
            if of.is_none() && !data.is_empty() {
                let name = job["object"].as_str().unwrap_or("");
                of = Some(types(org, name, head, until)?);
            }
            for r in data {
                let obj: Map<String, Value> = head
                    .iter()
                    .enumerate()
                    .map(|(i, column)| {
                        let t = of.as_ref().and_then(|of| of.get(i)).copied().unwrap_or(Type::Text);
                        (column.clone(), t.value(r.get(i).map_or("", String::as_str)))
                    })
                    .collect();
                emit(&json!({"stream": true, "source": "salesforce", "row": obj}));
                total += 1;
            }
        }
        // Sforce-Locator names the next page; "null" or nothing ends.
        match page.header("Sforce-Locator") {
            Some(l) if !l.is_empty() && l != "null" => locator = l.to_string(),
            _ => break,
        }
    }
    status(&json!({"stage": "done", "rows": total, "job": id}));
    Ok(())
}

/// The wait after the `failed`th export in a row that failed: one minute,
/// doubling up to the interval.
fn after_failure(failed: u32, interval: u64) -> u64 {
    60u64.saturating_mul(1 << failed.saturating_sub(1).min(20)).min(interval)
}

fn run_export(set: &Settings, get: Get) -> Result<i32, Fail> {
    let export = Export::read(get)?;
    let mut failed = 0;
    loop {
        let wait = match export_once(&mut Org::new(set), &export) {
            Ok(()) => {
                failed = 0;
                export.interval
            }
            // A refused login is not tried again here: the runtime starts the
            // program again later, or when a secret changes.
            Err(e) if export.interval == 0 || e.code == NO_LOGIN => return Err(e),
            Err(e) => {
                failed += 1;
                let wait = after_failure(failed, export.interval);
                status(&json!({"ok": false, "error": e.why, "again_in_secs": wait}));
                wait
            }
        };
        if export.interval == 0 {
            return Ok(0);
        }
        std::thread::sleep(Duration::from_secs(wait));
    }
}

fn main() {
    let get = |name: &str| std::env::var(name).ok();
    let mode = std::env::args().nth(1).or_else(|| get("SF_MODE")).unwrap_or_default();
    let ended = Settings::read(&get).and_then(|set| {
        if mode == "ingest" {
            run_ingest(&set, &get)
        } else {
            run_export(&set, &get)
        }
    });
    let code = ended.unwrap_or_else(|e| {
        said(&e.why);
        e.code
    });
    std::process::exit(code);
}

#[cfg(test)]
mod tests {
    use super::*;

    fn texts(cells: &[&str]) -> Vec<String> {
        cells.iter().map(|c| c.to_string()).collect()
    }

    #[test]
    fn csv_is_written_and_read_back() {
        let cells = ["plain", "with, comma", "with \"quotes\"", "two\nlines", "cr\r\nlf", ""];
        let records = parse_csv(&format!("{}\n", csv_line(cells.into_iter())));
        assert_eq!(records, vec![texts(&cells)]);
    }

    #[test]
    fn a_null_clears_in_an_update_and_an_upsert_only() {
        let rows = rows_of(r#"[{"Id":"1","Phone":null},{"Id":"2"}]"#).unwrap();
        for (operation, first) in [("update", "1,#N/A"), ("upsert", "1,#N/A"), ("insert", "1,"), ("delete", "1,")] {
            let (cols, lines) = upload_of(&rows, operation);
            assert_eq!(cols, texts(&["Id", "Phone"]));
            assert_eq!(lines, texts(&[first, "2,"]), "{operation}");
        }
    }

    #[test]
    fn the_shapes_of_a_body() {
        for body in [
            r#"[{"Name":"a"},{"row":{"Name":"b"}}]"#,
            r#"{"rows":[{"Name":"a"},{"fields":{"Name":"b"}}],"other":1}"#,
            r#"{"accounts":[{"Name":"a"},{"Name":"b"}]}"#,
            "{\"Name\":\"a\"}\n\n[{\"Name\":\"b\"}]\n",
        ] {
            let rows = rows_of(body).unwrap();
            let names: Vec<&Value> = rows.iter().map(|r| &r.fields["Name"]).collect();
            assert_eq!(names, ["a", "b"], "{body}");
        }
        assert_eq!(rows_of(r#"{"Name":"a"}"#).unwrap().len(), 1);
        assert!(rows_of("[]").unwrap().is_empty());
        assert!(rows_of(r#"{"rows":[]}"#).unwrap().is_empty());
    }

    #[test]
    fn a_body_that_is_not_rows_is_refused_with_the_place() {
        for (body, said) in [
            ("", "the body is empty"),
            (r#"{"rows":[{"Name":"a"}"#, "the body is not JSON"),
            (r#"{"rows":["a"]}"#, "row 1: a text where an object is wanted"),
            (r#"[{"a":1},{"a":1},3]"#, "row 3: a number where an object is wanted"),
            (r#"{"rows":{"a":1}}"#, "rows is an object where a list is wanted"),
            (r#""a""#, "the body is a text where rows are wanted"),
            (r##"[{"Phone":"#N/A"}]"##, "row 1: Phone is the text #N/A"),
            ("[{}]", "row 1: an object with no field"),
        ] {
            let e = rows_of(body).err().expect(body);
            assert_eq!(e.code, REFUSED);
            assert!(e.why.starts_with(said), "{body}: {}", e.why);
        }
    }

    #[test]
    fn refused_rows_are_found_again_each_once() {
        let rows = rows_of(r#"[{"Name":"a, b","N":1.50},{"Name":"c","N":null},{"Name":"c","N":null}]"#).unwrap();
        let (cols, lines) = upload_of(&rows, "insert");
        // The list has its own order of columns and quotes what it likes.
        let list = "\"sf__Id\",\"sf__Error\",\"Name\",\"N\"\n\"\",\"BAD:x\",\"c\",\"\"\n\"\",\"BAD:y\",\"a, b\",\"1.50\"\n\"\",\"BAD:x\",\"c\",\"\"\n";
        let listed = |csv: &str| found_again(&cols, &lines, &[(csv.to_string(), "why".to_string())]);
        let found = listed(list).unwrap();
        let places: Vec<usize> = found.iter().map(|f| f.0).collect();
        assert_eq!(places, [0, 1, 2]);
        assert_eq!(reasons(&found), "BAD:y (1); BAD:x (2)");
        // Without sf__Error, as unprocessedrecords: the reason given.
        assert_eq!(listed("N,Name\n,c\n"), Some(vec![(1, "why".to_string())]));
        assert_eq!(listed("N,Name\n"), Some(vec![]));
        assert_eq!(listed("N,Name\n2,z\n"), None);
        // One row in each of the two lists, the two rows alike.
        let both = ["N,Name\n,c\n", "N,Name\n,c\n"].map(|csv| (csv.to_string(), "why".to_string()));
        let places: Vec<usize> = found_again(&cols, &lines, &both).unwrap().iter().map(|f| f.0).collect();
        assert_eq!(places, [1, 2]);
        assert_eq!(rows[0].given.to_string(), r#"{"N":1.50,"Name":"a, b"}"#);
    }

    #[test]
    fn cells_take_the_type_of_their_field() {
        let typed = |t: &str, cell: &str| Type::of(t).value(cell).to_string();
        assert_eq!(typed("boolean", "false"), "false");
        assert_eq!(typed("double", "90.50"), "90.50");
        assert_eq!(typed("int", "12345678901234567890"), "12345678901234567890");
        assert_eq!(typed("percent", "1.0E7"), "1.0e+7");
        assert_eq!(typed("currency", ""), "null");
        assert_eq!(typed("string", ""), "null");
        assert_eq!(typed("string", "007"), "\"007\"");
        assert_eq!(typed("date", "2026-01-31"), "\"2026-01-31\"");
    }

    #[test]
    fn a_path_follows_the_relationship() {
        let mut describe = |name: &str| -> Result<Value, Fail> {
            Ok(match name {
                "Contact" => json!({"fields": [{"name": "AccountId", "type": "reference", "relationshipName": "Account", "referenceTo": ["Account"]},
                    {"name": "OwnerId", "type": "reference", "relationshipName": "Owner", "referenceTo": ["User", "Group"]}]}),
                _ => json!({"fields": [{"name": "Employees", "type": "int"}]}),
            })
        };
        let mut of = |column: &str| type_of(column, "Contact", &mut describe).unwrap();
        assert_eq!(of("account.employees"), Some(Type::Number));
        assert_eq!(of("AccountId"), Some(Type::Text));
        assert_eq!(of("Owner.Name"), None);
        assert_eq!(of("expr0"), None);
    }

    #[test]
    fn every_1xx_is_passed_over() {
        let r = parse_response("HTTP/1.1 100 Continue\r\n\r\nHTTP/1.1 103 Early Hints\r\nLink: x\r\n\r\nHTTP/2 201 \r\nSforce-Locator: abc\r\n\r\nbody").unwrap();
        assert_eq!((r.code, r.header("sforce-locator"), r.body.as_str()), (201, Some("abc"), "body"));
    }

    #[test]
    fn the_waits() {
        let secs: Vec<u64> = (1..=7).map(|n| pause(n).as_secs()).collect();
        assert_eq!(secs, [1, 2, 4, 8, 16, 30, 30]);
        let after: Vec<u64> = [1, 2, 3, 9].iter().map(|&n| after_failure(n, 3600)).collect();
        assert_eq!(after, [60, 120, 240, 3600]);
        assert_eq!(after_failure(1, 15), 15);
    }

    #[test]
    fn settings_are_read_strictly() {
        let set = |pairs: &'static [(&str, &str)]| move |name: &str| pairs.iter().find(|p| p.0 == name).map(|p| p.1.to_string());
        let why = |e: Option<Fail>| e.expect("refused").why;
        assert!(Settings::read(&set(&[])).is_ok());
        assert!(why(Settings::read(&set(&[("SF_API_VERSION", "60")])).err()).starts_with("SF_API_VERSION"));
        assert!(why(Settings::read(&set(&[("SF_JOB_TIMEOUT_SECS", "1h")])).err()).starts_with("SF_JOB_TIMEOUT_SECS"));
        assert!(why(Ingest::read(&set(&[])).err()).starts_with("SF_OPERATION is required"));
        assert!(why(Ingest::read(&set(&[("SF_OPERATION", "merge")])).err()).starts_with("SF_OPERATION \"merge\""));
        assert!(why(Ingest::read(&set(&[("SF_OPERATION", "upsert")])).err()).starts_with("SF_EXTERNAL_ID"));
        for name in ["SF_MAX_RECORDS", "SF_INTERVAL_SECS"] {
            let get = move |n: &str| (n == "SF_QUERY" || n == name).then(|| "-1".to_string());
            assert!(why(Export::read(&get).err()).starts_with(name));
        }
    }
}
