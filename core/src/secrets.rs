// Secret resolution (ADR-0008).
//
// Secrets are referenced, never inlined. `secret("path/key")` in VejasScript
// resolves at run time through a `SecretStore`; the value is used by the flow
// or connector but never written to a literal, the file, or the panel — which
// keeps "the whole script is editable and versionable" true without leaking
// credentials into git.
//
// Backends (chosen by env at startup):
//   - VaultStore  — HashiCorp Vault KV v2, when VAULT_ADDR is set.
//   - EnvStore    — dev default: secret("a/b") -> env VEJAS_SECRET_A_B.
//
// A reference is `path/key`: the last segment is the key. For Vault KV v2 the
// value is read from `{mount}/data/{path}` and the `{key}` field. For env it is
// the whole reference uppercased with separators turned into underscores.

use std::collections::{HashMap, VecDeque};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock, PoisonError, RwLock};

use serde_json::Value;

use crate::connectors::RUNTIME_CREDENTIALS;

mod table;

/// The single definition of "credential-shaped key name" (case-insensitive
/// regex source). It has two enforcement points that MUST agree: the panel masks
/// any input whose key matches (so a secret is never shown in the clear), and the
/// connector admission lint (ADR-0017) fails a recipe that puts a matching key's
/// value in a literal instead of a `secret()`. To keep them one definition, the
/// panel HTML receives this pattern by serve-time substitution rather than
/// hard-coding its own copy, and `vejas-runtime secret-pattern` prints it for the
/// lint to read — no second source to drift.
///
/// This is profile **P4-dash**, chosen by Cyril on a labelled bench of 55 real
/// keys (repo + agent-generated + the Reglyze deployment + env conventions),
/// documented in ADR-0017. Measured subtleties, not guesses: `token` matches as a
/// SUFFIX only — real tokens end in it (GITHUB_TOKEN, ACCESS_TOKEN), configs
/// prefix (TOKEN_URL) or pluralise (MAX_TOKENS) it — and `_key$` is deliberately
/// absent (it would mask JIRA_PROJECT_KEY, FRAMEWORK_KEY). The `[_-]` classes let
/// it border on hyphens too, so HTTP header names match (X-Auth-Token, X-Api-Key,
/// X-Token) while Content-Type / Accept / X-Request-Id pass. It matches KEY names,
/// not values; the irreducible floor (PASSPHRASE, CREDENTIALS, BEARER,
/// DATABASE_URL, SERVICE_ACCOUNT_JSON) is covered by the generation contract, not
/// this regex. Keep it free of `"`/`\` so it injects verbatim into a JS
/// double-quoted string.
///
/// A key is matched as [`key_as_read`] reads it, camelCase as snake_case, so
/// that `accessToken` is masked as `ACCESS_TOKEN` is (decided on 2026-11-26 on
/// 43 labelled camelCase names: 18 credentials missed before, 3 after, against 9
/// false masks, the pagination tokens that `page_token` already gave; ADR-0017).
pub const SECRET_KEY_PATTERN: &str =
    "pass(wd|word)|secret|(^|[_-])token$|api[_-]?key|^auth$|[_-]auth$|^auth[_-]|authorization|webhook_url";

/// Names, any case and read as [`key_as_read`] does, that end as a
/// credential's do. A file that a door writes holds no text under one
/// (ADR-0017): `AUTH_TYPE`, `PASSWORD_FIELD` and `SECRET_PATH` are none, though
/// the masks, which have [`SECRET_KEY_PATTERN`], take them.
const CREDENTIAL_NAME_PATTERN: &str =
    "(pass(wd|word)|secret|api[_-]?key|authorization|webhook_url)$|(^|[_-])(token|auth)$";

/// Whether `name` ends as a credential's does ([`CREDENTIAL_NAME_PATTERN`]).
pub fn names_a_credential(name: &str) -> bool {
    static NAME: OnceLock<regex::Regex> = OnceLock::new();
    NAME.get_or_init(|| {
        regex::RegexBuilder::new(CREDENTIAL_NAME_PATTERN)
            .case_insensitive(true)
            .build()
            .expect("CREDENTIAL_NAME_PATTERN is a valid pattern")
    })
    .is_match(&key_as_read(name))
}

/// A key as [`SECRET_KEY_PATTERN`] reads it: an underscore where a lowercase
/// letter or a digit meets an uppercase one, so camelCase reads as snake_case
/// (`accessToken` as `access_Token`, `apiKey` as `api_Key`) and a name means the
/// same in either convention. Upper-case, snake_case and kebab-case names read
/// as they are. Every reader of the pattern applies this first, with the same
/// rule: the record here, the panel (`isSecretKey`), the admission lint and its
/// bench (`e2e/admission/`), each pinned by its own test.
pub fn key_as_read(key: &str) -> std::borrow::Cow<'_, str> {
    let bytes = key.as_bytes();
    let boundary = |i: usize| {
        i > 0
            && bytes[i].is_ascii_uppercase()
            && (bytes[i - 1].is_ascii_lowercase() || bytes[i - 1].is_ascii_digit())
    };
    if !(1..bytes.len()).any(boundary) {
        return std::borrow::Cow::Borrowed(key);
    }
    let mut read = String::with_capacity(key.len() + 4);
    for (i, c) in key.char_indices() {
        if boundary(i) {
            read.push('_');
        }
        read.push(c);
    }
    std::borrow::Cow::Owned(read)
}

/// Whether a header's name reads as one that carries a credential, as written
/// or with camelCase read as the record's mask reads it (`X-AuthToken`): a
/// name the mask takes for one (ADR-0017), one with a word headers name a
/// credential by (`x-csrftoken`, `cf-access-jwt-assertion`, `x-amzn-oidc-data`,
/// `x-session-id`, `x-hub-signature-256`, `x-shopify-hmac-sha256`), one of
/// whose parts is a credential's (`x-pin`, `x-mfa-code`, `x-functions-key`,
/// `ocp-apim-subscription-key`), or one with a part that starts with `auth`
/// (`x-auth-code`, `x-authcode`). The name of a key is none (`x-key-id`), nor
/// a key that names an event or a route (`x-event-key`, `x-routing-key`), nor
/// a dedupe key (`I-Twilio-Idempotency-Token`), though the rest of its name
/// is read (`x-idempotency-secret`), nor who a proxy says the caller is
/// (`x-authenticated-user-email`, `x-auth-request-user`). A name can be
/// missed: the record masks the value of every header a flow names.
///
/// A flow's emits name the same headers again and again, and the record
/// reads each one's name: each thread keeps what it read of a name, for up
/// to 1 024 names at once.
pub fn header_carries_credential(name: &str) -> bool {
    thread_local! {
        static READ: std::cell::RefCell<std::collections::HashMap<String, bool>> = Default::default();
    }
    if let Some(carries) = READ.with(|read| read.borrow().get(name).copied()) {
        return carries;
    }
    let carries = reads_as_credential(name);
    READ.with(|read| {
        let mut read = read.borrow_mut();
        if read.len() >= 1024 {
            read.clear();
        }
        read.insert(name.to_string(), carries);
    });
    carries
}

fn reads_as_credential(name: &str) -> bool {
    static CREDENTIAL: OnceLock<regex::Regex> = OnceLock::new();
    let credential = CREDENTIAL.get_or_init(|| {
        regex::RegexBuilder::new(SECRET_KEY_PATTERN)
            .case_insensitive(true)
            .build()
            .expect("SECRET_KEY_PATTERN is a valid pattern")
    });
    const WORDS: [&str; 14] =
        ["token", "secret", "passw", "pwd", "cookie", "session", "csrf", "xsrf", "jwt", "assertion", "signature", "hmac", "credential", "oidc"];
    const PARTS: [&str; 13] =
        ["authentication", "sig", "otp", "pass", "passcode", "passphrase", "pin", "pw", "totp", "mfa", "bearer", "cred", "dpop"];
    // as written and with camelCase read as snake_case: `X-PassWord` reads as
    // `x-pass_word`, which no word of the pattern is
    [name.to_ascii_lowercase(), key_as_read(name).to_ascii_lowercase()].iter().any(|read| {
        let mut parts: Vec<&str> = read.split(['-', '_']).collect();
        // a dedupe key is none, whatever it is called: the rest of the name is read
        if let Some(at) = parts.iter().position(|part| part.starts_with("idempotency")) {
            let alone = parts[at] == "idempotency" && matches!(parts.get(at + 1), Some(&("key" | "token")));
            parts.drain(at..at + 1 + usize::from(alone));
        }
        let read = parts.join("-");
        // who a proxy says the caller is
        let caller = matches!(parts.last(), Some(&("user" | "email" | "groups" | "username" | "userid")));
        credential.is_match(&read)
            || WORDS.iter().any(|word| read.contains(word))
            || parts.iter().enumerate().any(|(i, part)| {
                PARTS.contains(part)
                    || part.starts_with("auth") && !matches!(*part, "author" | "authenticated") && !caller
                    || part.ends_with("key")
                        && !matches!(parts.get(i + 1), Some(&("id" | "name")))
                        && !(*part == "key" && matches!(i.checked_sub(1).and_then(|at| parts.get(at)), Some(&("event" | "routing" | "partition" | "cache" | "sort" | "dedup" | "dedupe"))))
            })
    })
}

/// A secret a store did not give: why, and whether a later read may give it.
/// A store that did not answer may; one that answered that there is none
/// will not, until someone sets it.
pub struct Missing {
    pub error: String,
    pub later: bool,
    /// The store answered that the token may not read this path (Vault's 403).
    pub refused: bool,
}

/// What a store says of a set it made: nothing, or what it could not do once
/// the value was in place, the set standing all the same.
pub type SetNote = Option<String>;

/// The secrets file as the kernel gives it: when it moves, it is read at once.
pub type Stamp = (i64, i64, u64, u64);

pub trait SecretStore: Send + Sync {
    fn kind(&self) -> &'static str;
    fn get(&self, reference: &str) -> Result<String, String>;
    /// The same, saying whether a later read may give it (ADR-0039): a store
    /// that can tell a read that failed from an answer says so.
    fn read(&self, reference: &str) -> Result<String, Missing> {
        self.get(reference).map_err(|error| Missing { error, later: false, refused: false })
    }
    /// Write a secret (rotation included). Write-only: a value that enters
    /// here is never rendered back by any surface. Backends that cannot
    /// write stay read-only and say so. A set that stands, but that the
    /// store could not make sure of (a file whose directory could not be
    /// synced), comes with a note that says so.
    fn set(&self, _reference: &str, _value: &str) -> Result<SetNote, String> {
        Err(format!("the {} secret backend is read-only", self.kind()))
    }
    /// The secrets file as it stands, for the store that is one.
    fn stamp(&self) -> Option<Stamp> {
        None
    }
    /// The environment variable a reference is read from, for the store that
    /// reads them.
    fn variable(&self, _reference: &str) -> Option<String> {
        None
    }
    /// What one read of the store answers for this reference and its
    /// neighbours: the reference itself, or the path for Vault.
    fn shared<'a>(&self, reference: &'a str) -> &'a str {
        reference
    }
    fn read_many(&self, references: &[&str]) -> Vec<Result<String, Missing>> {
        references.iter().map(|reference| self.read(reference)).collect()
    }
    /// Why the last value of a reference stands: its store gives no answer.
    fn standing(&self, _reference: &str) -> Option<String> {
        None
    }
}

/// `ok`, `missing` or `unreadable`, and why for the last two: what `/secrets`
/// says of a reference. Never the value.
pub fn status(store: &dyn SecretStore, reference: &str) -> (&'static str, Option<String>) {
    // a store known not to answer is not asked again by a look at the list
    if let Some(why) = store.standing(reference) {
        return ("unreadable", Some(why));
    }
    let read = store.read(reference);
    match (store.standing(reference), read) {
        (Some(why), _) => ("unreadable", Some(why)),
        (None, Ok(_)) => ("ok", None),
        (None, Err(missing)) if missing.later => ("unreadable", Some(missing.error)),
        (None, Err(missing)) => ("missing", Some(missing.error)),
    }
}

/// What every path that SHOWS a run instead of performing it resolves through:
/// preview, run on a fixture, flow-as-tool, shadow-replay, time-travel, canary,
/// golden capture. `secret("a/b")` stays fail-closed (a missing secret aborts as
/// in a real run) and evaluates to the placeholder `<secret:a/b>`, never to the
/// value. Those results go to an agent, into a model's context, or to an open
/// GET, and a time-travel candidate is arbitrary code that could emit the value
/// or transform it, so masking the output afterwards cannot work: the value must
/// never enter the run. The price is that a branch comparing with a secret takes
/// the not-equal path in shadow.
pub struct RedactedStore(Arc<dyn SecretStore>);

impl RedactedStore {
    pub fn new(inner: Arc<dyn SecretStore>) -> Self {
        RedactedStore(inner)
    }
}

impl SecretStore for RedactedStore {
    fn kind(&self) -> &'static str {
        "redacted"
    }
    fn get(&self, reference: &str) -> Result<String, String> {
        self.0.get(reference)?;
        Ok(format!("<secret:{reference}>"))
    }
}

/// The store the runtime uses, selected at startup: Vault if configured, else
/// the writable file backend if configured, else the dev env backend. There is
/// one for the process, behind the table of its values (`table`), and one
/// thread that reads them again. Every value the table takes is remembered, so
/// the trace record can take it back out of what it writes (ADR-0034).
pub fn default_store() -> Arc<dyn SecretStore> {
    table().clone()
}

static TABLE: OnceLock<Arc<table::Table>> = OnceLock::new();

/// A system refused a credential (401, 403, 407): the store is read again now
/// rather than at its time, at most once every few seconds. It rings and
/// returns; with no secret in use there is nothing to read.
pub(crate) fn soon() {
    if let Some(table) = TABLE.get() {
        table.soon(std::time::Instant::now());
    }
}

fn table() -> &'static Arc<table::Table> {
    TABLE.get_or_init(|| {
        let store: Arc<dyn SecretStore> =
            if std::env::var("VAULT_ADDR").map(|v| !v.is_empty()).unwrap_or(false) {
                Arc::new(VaultStore::from_env())
            } else if let Ok(path) = std::env::var("VEJAS_SECRETS_FILE") {
                if !path.is_empty() {
                    Arc::new(FileStore::new(path.into()))
                } else {
                    Arc::new(EnvStore)
                }
            } else {
                Arc::new(EnvStore)
            };
        let table = Arc::new(table::Table::new(store));
        let read_again = table.clone();
        // one thread for the process, so that no run waits for a refresh
        std::thread::Builder::new()
            .name("secrets".into())
            .spawn(move || loop {
                read_again.nap(std::time::Duration::from_secs(1));
                let turn = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    let on_change = ON_CHANGE.get();
                    let changed = read_again.turn(std::time::Instant::now(), on_change.is_some());
                    if let Some(on_change) = on_change.filter(|_| !changed.is_empty()) {
                        on_change(&changed);
                    }
                }));
                if turn.is_err() {
                    eprintln!("[vejas] a read of the secret store failed; the next turn tries again");
                }
            })
            .expect("the secrets thread starts");
        table
    })
}

type OnChange = Box<dyn Fn(&[String]) + Send + Sync>;
static ON_CHANGE: OnceLock<OnChange> = OnceLock::new();

/// What to do when values changed in the store: the runtime restarts the units
/// that read them at their start.
pub fn on_change(act: impl Fn(&[String]) + Send + Sync + 'static) {
    let _ = ON_CHANGE.set(Box::new(act));
}

/// The references the workspace's files name, at load and at each reload.
pub fn declare(references: impl Iterator<Item = String>) {
    table().declare(references.collect());
}

/// Read each declared reference the store was not asked for yet, and wait
/// `wait` at most: the masks know what they hold before anything is shown.
pub(crate) fn read_declared(wait: std::time::Duration) {
    table().first_round(wait)
}

/// The text a surface answers in place of messages while a reference of the
/// workspace has had no answer from the store: a value it holds would be shown
/// as it is. `public` leaves the store's words, which name its paths, to the log.
pub(crate) fn withheld(public: bool) -> Option<String> {
    let why = TABLE.get()?.unanswered()?;
    let why = match why.as_str() {
        "" => "its first read is not over",
        _ if public => "the log says why",
        why => why,
    };
    Some(format!("the secret store has not answered yet ({why}): messages are shown once it has"))
}

/// Hand the masks the credentials the runtime itself was started with: what
/// each of [`RUNTIME_CREDENTIALS`] holds.
pub(crate) fn hold_runtime_credentials() {
    hold_credentials(|name| std::env::var(name).unwrap_or_default());
}

fn hold_credentials(env: impl Fn(&str) -> String) {
    for name in RUNTIME_CREDENTIALS {
        let value = env(name);
        match name {
            "NATS_URL" => {
                for (at, server) in value.split(',').enumerate() {
                    let server = server.trim();
                    // a server of NATS may be written without its scheme
                    let server = if server.contains("://") { server.to_string() } else { format!("nats://{server}") };
                    let Ok(url) = url::Url::parse(&server) else { continue };
                    // `user:password@`, or `token@`
                    let secret = url.password().unwrap_or(url.username());
                    hold(&format!("{name} {at}"), &crate::metrics::percent_decode(secret));
                }
            }
            // one address, where a user name alone is no credential
            "VEJAS_AMQP_URL" => {
                if let Some(password) = url::Url::parse(&value).ok().as_ref().and_then(url::Url::password) {
                    hold(name, &crate::metrics::percent_decode(password));
                }
            }
            // the webhook's key is what follows its host; a short path, a
            // relay's `/slack`, is a word that any line may hold
            "SLACK_WEBHOOK_URL" => {
                if let Ok(url) = url::Url::parse(&value) {
                    let path = url[url::Position::BeforePath..].trim_start_matches('/');
                    if path.len() >= 12 {
                        hold(name, path);
                    }
                }
            }
            "OTEL_EXPORTER_OTLP_HEADERS" | "OTEL_EXPORTER_OTLP_TRACES_HEADERS" => {
                for (header, value) in crate::metrics::header_pairs(&value).flatten() {
                    hold_exporter_key(&header, &value);
                }
            }
            // a path, which a refusal of the start names
            "VEJAS_TLS_KEY_FILE" => {}
            _ => hold(name, &value),
        }
    }
}

/// Hand the masks the key the exporter sends in a header. A header that names
/// none, a dataset or a tenant, is left as it is.
pub(crate) fn hold_exporter_key(name: &str, value: &str) {
    if header_carries_credential(name) || name.eq_ignore_ascii_case("x-honeycomb-team") {
        hold(&format!("exporter {name}"), value);
        // `Bearer abc`: the key by itself too
        if let Some((_, key)) = value.rsplit_once(' ') {
            hold(&format!("exporter {name} key"), key);
        }
    }
}

/// The values the stores of this process have handed out, each with the last
/// time it was, on a counter. A rotation adds the new value and keeps the old
/// one. Past the cap, the value handed out least recently goes first, so a
/// credential that is read on every use stays however many others come and go.
static HANDED_OUT: OnceLock<Mutex<Handed>> = OnceLock::new();
/// Bumped each time a value joins: a reader learns of a change without a lock.
static HANDED_OUT_GENERATION: AtomicU64 = AtomicU64::new(0);
const HANDED_OUT_MAX: usize = 4096;
/// Shorter than this is no credential, and taking it out of every string a
/// record holds would leave nothing to read.
const HANDED_OUT_MIN: usize = 4;

#[derive(Default)]
struct Handed {
    last_use: HashMap<String, u64>,
    clock: u64,
    /// Those that are URLs, each as the `url` crate writes it: a URL built on
    /// one (`{BASE_URL}/items`) is a stored URL too.
    urls: Vec<(String, String)>,
}

/// A URL as the `url` crate writes it: its host in lower case, no default
/// port, a path that is empty written `/`, as it encodes it.
fn written(url: &str) -> Option<String> {
    url::Url::parse(url).ok().filter(|parsed| parsed.has_host()).map(String::from)
}

impl Handed {
    /// Note a value handed out; true when it is new.
    fn note(&mut self, value: &str, cap: usize) -> bool {
        self.clock += 1;
        let now = self.clock;
        if let Some(last) = self.last_use.get_mut(value) {
            *last = now;
            return false;
        }
        if self.last_use.len() >= cap {
            let oldest = self
                .last_use
                .iter()
                .min_by_key(|(_, last)| **last)
                .map(|(v, _)| v.clone());
            if let Some(oldest) = oldest {
                self.last_use.remove(&oldest);
                self.urls.retain(|(url, _)| *url != oldest);
            }
        }
        if let Some(written) = written(value).filter(|_| value.contains("://")) {
            self.urls.push((value.to_string(), written));
        }
        self.last_use.insert(value.to_string(), now);
        true
    }

    /// Whether `url` is a value handed out, or starts with a URL handed out,
    /// both as the `url` crate writes them. Read only when a URL was.
    fn holds_url(&self, url: &str) -> bool {
        self.last_use.contains_key(url)
            || !self.urls.is_empty() && written(url).is_some_and(|url| self.urls.iter().any(|(_, base)| url.starts_with(base.as_str())))
    }
}

fn remember(value: &str) {
    if value.len() < HANDED_OUT_MIN {
        return;
    }
    let new = HANDED_OUT
        .get_or_init(Default::default)
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .note(value, HANDED_OUT_MAX);
    if new {
        HANDED_OUT_GENERATION.fetch_add(1, Ordering::Relaxed);
        // a URL's user and password travel in another form
        if let Some(sent) = crate::connectors::url_authorization(value) {
            note_derived(&sent);
        }
    }
}

/// The values made from one handed out or held, as `base64()` makes one,
/// the last ones only: apart from the values handed out, so that however
/// many come, none pushes a store's value out of the masks.
static DERIVED: OnceLock<Mutex<VecDeque<String>>> = OnceLock::new();
const DERIVED_MAX: usize = 64;
/// Longer than this, a text is a message, not a credential pair: the masks
/// read its base64 under a key that says it is base64.
const DERIVED_FROM_MAX: usize = 256;

/// A value made from `from`, as `base64()` makes one: when `from` is short
/// and holds a value handed out or held, as it is or without the white space
/// at its ends, `value` is masked as that value is, since no mask reads through the encoding (ADR-0039). It gives back
/// what it walked, as a run's budget counts it: the place of each value it
/// looked at, and each search for one in `from`.
pub(crate) fn derived(from: &str, value: &str) -> usize {
    if from.len() > DERIVED_FROM_MAX {
        return 0;
    }
    let mut read = 0usize;
    let mut holds = |held: &String| {
        read = read.saturating_add(std::mem::size_of::<serde_json::Value>());
        // what `trim()` leaves of a value is in the text whenever the value is
        let bare = held.trim();
        let held = if bare.len() >= crate::record::PREFIX_MIN { bare } else { held.as_str() };
        if held.is_empty() || held.len() > from.len() {
            return false;
        }
        read = read.saturating_add(crate::vjs::search_walk(from, held));
        from.contains(held)
    };
    let handed = HANDED_OUT.get().is_some_and(|handed| {
        handed.lock().unwrap_or_else(|poisoned| poisoned.into_inner()).last_use.keys().any(&mut holds)
    });
    let held = handed
        || HELD.get().is_some_and(|held| held.lock().unwrap_or_else(|poisoned| poisoned.into_inner()).values().any(&mut holds));
    if held {
        note_derived(value);
    }
    read
}

/// `value` is masked from now on, as one made from a secret is.
fn note_derived(value: &str) {
    let mut derived = DERIVED.get_or_init(Default::default).lock().unwrap_or_else(|poisoned| poisoned.into_inner());
    if let Some(at) = derived.iter().position(|known| known == value) {
        // masked already: the last one made again
        if let Some(known) = derived.remove(at) {
            derived.push_back(known);
        }
        return;
    }
    if derived.len() >= DERIVED_MAX {
        derived.pop_front();
    }
    derived.push_back(value.to_string());
    drop(derived);
    HANDED_OUT_GENERATION.fetch_add(1, Ordering::Relaxed);
}

/// Every value handed out and still remembered, and every value held
/// (`hold`), longest first.
pub fn handed_out() -> Vec<String> {
    let mut values: Vec<String> = HANDED_OUT
        .get()
        .map(|handed| handed.lock().unwrap_or_else(|poisoned| poisoned.into_inner()).last_use.keys().cloned().collect())
        .unwrap_or_default();
    if let Some(held) = HELD.get() {
        values.extend(held.lock().unwrap_or_else(|poisoned| poisoned.into_inner()).values().cloned());
    }
    if let Some(derived) = DERIVED.get() {
        values.extend(derived.lock().unwrap_or_else(|poisoned| poisoned.into_inner()).iter().cloned());
    }
    values.sort_by(|a, b| b.len().cmp(&a.len()).then_with(|| a.cmp(b)));
    values.dedup();
    values
}

/// Whether a store handed this URL out, or one it starts with (a `BASE_URL`):
/// such a URL is a credential whole, and nothing of it is named.
pub(crate) fn is_stored_url(url: &str) -> bool {
    HANDED_OUT.get().is_some_and(|handed| handed.lock().unwrap_or_else(|poisoned| poisoned.into_inner()).holds_url(url))
}

/// A value as if a store had handed it out, for the tests of what reads them.
#[cfg(test)]
pub(crate) fn hand_out(value: &str) {
    remember(value);
}

/// The credentials the runtime holds that no store handed out, a token a
/// connector fetched, by their holder: its last two, the one in use and the
/// one before, which a request under way may still carry. Apart from the
/// values handed out, so that however many tokens come, none pushes a
/// store's value out of the masks: there are as many holders as connectors.
static HELD: OnceLock<Mutex<Held>> = OnceLock::new();

#[derive(Default)]
struct Held(HashMap<String, [Option<String>; 2]>);

impl Held {
    /// A holder's new value, its last but one let go; true when it is new.
    /// The one before, given again, is the one in use again.
    fn note(&mut self, holder: &str, value: &str) -> bool {
        let slot = self.0.entry(holder.to_string()).or_default();
        match slot.iter().position(|held| held.as_deref() == Some(value)) {
            Some(0) => false,
            Some(_) => {
                slot.swap(0, 1);
                false
            }
            None => {
                slot[1] = slot[0].replace(value.to_string());
                true
            }
        }
    }

    fn values(&self) -> impl Iterator<Item = &String> {
        self.0.values().flat_map(|slot| slot.iter().flatten())
    }
}

/// A credential the runtime holds that no store handed out, a token a
/// connector fetched: masked wherever the values handed out are, as long as
/// it is its holder's last or last but one.
pub(crate) fn hold(holder: &str, value: &str) {
    if value.len() < HANDED_OUT_MIN {
        return;
    }
    let new = HELD
        .get_or_init(Default::default)
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .note(holder, value);
    if new {
        HANDED_OUT_GENERATION.fetch_add(1, Ordering::Relaxed);
    }
}

/// Changes when a value joins `handed_out()`: the trace record rebuilds its
/// index of them only then.
pub fn handed_out_generation() -> u64 {
    HANDED_OUT_GENERATION.load(Ordering::Relaxed)
}

/// What a store that keeps JSON holds at a key: a text as it is, a number or
/// a boolean as its text. Empty is missing (`absent`); an object, a list or
/// null is an error that names what holds it.
fn held_text(held: Option<&Value>, at: impl Fn() -> String, absent: impl Fn() -> String) -> Result<String, Missing> {
    let not_a_text = |what: &str| Err(Missing { error: format!("{} is {what}, not a text", at()), later: false, refused: false });
    match held {
        Some(Value::String(text)) if !text.is_empty() => Ok(text.clone()),
        Some(Value::Number(number)) => Ok(number.to_string()),
        Some(Value::Bool(boolean)) => Ok(boolean.to_string()),
        Some(Value::Object(_)) => not_a_text("an object"),
        Some(Value::Array(_)) => not_a_text("a list"),
        Some(Value::Null) => not_a_text("null"),
        Some(Value::String(_)) | None => Err(Missing { error: absent(), later: false, refused: false }),
    }
}

/// Writable secrets file (0600, JSON object {"path/key": "value"}), read on
/// every get so a rotation needs no restart of the runtime itself. The
/// on-prem collector's backend: the admin pastes values in the panel, they
/// land here, they never leave the machine.
///
/// A set holds the lock beside the file, `<file>.lock`, exclusive (flock(2)),
/// from its read of the file to its write: sets that reach the file through
/// its directory take turns, in one process or in several, and each keeps
/// what the others set. It writes the new text to a file of its own beside
/// the file, syncs it, renames it over the file and syncs the directory, so a
/// get reads the file whole, as it was before the set or as it is after it.
/// Where the file cannot be renamed over (a single-file bind mount), the set
/// takes the file itself exclusive, reads it again and writes it in place:
/// containers that each mount the file, each with a lock of its own beside
/// it, take turns on the file itself. A get holds the file shared while it
/// reads it, so there it waits for the write and its sync, and the set waits
/// for the gets under way. In one process, the gets that come after the set
/// wait behind it, on the file's turn. A file that does not parse is never
/// written over.
pub struct FileStore {
    path: std::path::PathBuf,
    turn: Arc<RwLock<()>>,
}

/// The turn of a secrets file in this process, one for each path a store is
/// given, whichever store reads or writes through it. A get holds it shared
/// around its lock on the file and its read; a set in place holds it
/// exclusive around its lock on the file, its read and its write. A set then
/// waits only for the gets under way, as std's RwLock lets no new reader in
/// while a writer waits (its futex lock, on Linux): the gets that come after
/// the set wait behind it, and a stream of gets holds no set back.
/// `sets_in_place_go_through_gets_in_a_loop` holds the lock to that.
fn turn_of(path: &std::path::Path) -> Arc<RwLock<()>> {
    static TURNS: OnceLock<Mutex<HashMap<std::path::PathBuf, Arc<RwLock<()>>>>> = OnceLock::new();
    let mut turns = TURNS.get_or_init(Default::default).lock().unwrap_or_else(PoisonError::into_inner);
    turns.entry(path.to_path_buf()).or_default().clone()
}

/// The names a set tries for its file of its own before it gives up: a name
/// is taken when an earlier process with the same number left a file under
/// it (a container's first process, stopped during a set and started again).
const OWN_FILE_TRIES: u32 = 32;

/// How a set's whole text went to the file.
enum Replaced {
    /// Renamed over the file: the set stands, with a note when the
    /// directory could not be synced after it.
    Renamed(SetNote),
    /// The file cannot be renamed over (a single-file bind mount): nothing
    /// has changed.
    Busy,
}

impl FileStore {
    pub fn new(path: std::path::PathBuf) -> Self {
        let turn = turn_of(&path);
        FileStore { path, turn }
    }

    /// The file a set writes: what the path points to when it is a link, so
    /// that the link stays and its file holds the new value.
    fn target(&self) -> std::path::PathBuf {
        let mut path = self.path.clone();
        // as many links as the kernel follows
        for _ in 0..40 {
            let Ok(to) = std::fs::read_link(&path) else { break };
            path = path.parent().map_or_else(|| to.clone(), |dir| dir.join(&to));
        }
        path
    }

    /// `<file>.lock`, never the file itself: a set puts a new file in its
    /// place, and a lock on the one it replaced would hold nothing.
    fn lock_path(&self) -> std::path::PathBuf {
        let mut name = self.path.clone().into_os_string();
        name.push(".lock");
        name.into()
    }

    /// The directory the file is in.
    fn directory(&self) -> &std::path::Path {
        match self.path.parent() {
            Some(dir) if !dir.as_os_str().is_empty() => dir,
            _ => std::path::Path::new("."),
        }
    }

    /// The lock beside the file, exclusive, made if it is not there yet
    /// (0600). A set that cannot make it or take it writes nothing. It is let
    /// go when the file returned is dropped.
    fn lock(&self) -> Result<std::fs::File, String> {
        use std::os::unix::fs::OpenOptionsExt as _;
        let lock = self.lock_path();
        let refused = |doing: &str, e: std::io::Error| {
            format!(
                "secrets file {}: its lock {} could not be {doing} ({e}), so nothing was written",
                self.path.display(),
                lock.display()
            )
        };
        let file = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .mode(0o600)
            .open(&lock)
            .map_err(|e| refused("made", e))?;
        unbroken(|| file.lock()).map_err(|e| refused("taken", e))?;
        Ok(file)
    }

    /// What the file holds: nothing when it is not there or is empty. It is
    /// read under a shared lock on the file itself, which a set that writes
    /// the file in place holds exclusive until it is whole again, and on the
    /// file's turn in this process, shared. A file that does not parse as an
    /// object is an error that says which file and why.
    fn load(&self) -> Result<serde_json::Map<String, Value>, String> {
        use std::io::Read as _;
        let mut text = String::new();
        {
            // let go once the file is read, before it is parsed
            let _turn = self.turn.read().unwrap_or_else(PoisonError::into_inner);
            match std::fs::File::open(&self.path) {
                Ok(opened) => {
                    // where the lock cannot be taken, a set cannot write in
                    // place either
                    let _ = unbroken(|| opened.lock_shared());
                    // read into room the size of the file, through `take`: a
                    // File's own read_to_string asks where the file stands
                    // first, one call more on a path that runs on every get
                    let _ = text.try_reserve_exact(opened.metadata().map_or(0, |meta| meta.len() as usize));
                    (&opened)
                        .take(u64::MAX)
                        .read_to_string(&mut text)
                        .map_err(|e| format!("secrets file {} could not be read ({e})", self.path.display()))?;
                }
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(Default::default()),
                Err(e) => return Err(format!("secrets file {} could not be read ({e})", self.path.display())),
            }
        }
        self.parse(&text)
    }

    /// What a text of the file holds: nothing when it is empty. A text that
    /// does not parse as an object is an error that says which file and why.
    fn parse(&self, text: &str) -> Result<serde_json::Map<String, Value>, String> {
        let file = self.path.display();
        if text.trim().is_empty() {
            return Ok(Default::default());
        }
        match serde_json::from_str::<Value>(text) {
            Ok(Value::Object(map)) => Ok(map),
            Ok(_) => Err(format!("secrets file {file} holds JSON that is not an object")),
            Err(e) => Err(format!("secrets file {file} is not JSON ({e})")),
        }
    }

    /// `<file>.<process>.<count>.tmp`: the name of a set's file of its own
    /// beside the file.
    fn own_file_name(&self, process: u32, count: u64) -> std::path::PathBuf {
        let mut name = self.path.clone().into_os_string();
        name.push(format!(".{process}.{count}.tmp"));
        name.into()
    }

    /// A file of the set's own beside the file, made new (0600), named after
    /// this process and the next count `next` gives. A name taken already, by
    /// a file that an earlier process with the same number left, is passed
    /// over for the next one, [`OWN_FILE_TRIES`] names at most.
    fn own_file(&self, next: &AtomicU64) -> Result<(std::path::PathBuf, std::fs::File), String> {
        use std::os::unix::fs::OpenOptionsExt as _;
        let mut tried = 1;
        loop {
            let own = self.own_file_name(std::process::id(), next.fetch_add(1, Ordering::Relaxed));
            match std::fs::OpenOptions::new().write(true).create_new(true).mode(0o600).open(&own) {
                Ok(file) => return Ok((own, file)),
                Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists && tried < OWN_FILE_TRIES => tried += 1,
                Err(e) => {
                    return Err(format!(
                        "secrets file {}: {} could not be made ({e}), so nothing was written",
                        self.path.display(),
                        own.display()
                    ))
                }
            }
        }
    }

    /// The files of a set's own that an earlier process with this one's
    /// number left beside the file, removed at this process's first set on
    /// the file. It runs under the lock beside the file, which every set
    /// through this directory holds as long as its file of its own is there:
    /// a file under such a name is left over.
    fn remove_left_over(&self) {
        static DONE: OnceLock<Mutex<std::collections::HashSet<std::path::PathBuf>>> = OnceLock::new();
        if !DONE.get_or_init(Default::default).lock().unwrap().insert(self.path.clone()) {
            return;
        }
        let Some(name) = self.path.file_name().and_then(|name| name.to_str()) else {
            return;
        };
        let Ok(entries) = std::fs::read_dir(self.directory()) else {
            return;
        };
        let own = format!("{name}.{}.", std::process::id());
        for entry in entries.flatten() {
            let entry_name = entry.file_name();
            let count = entry_name.to_str().and_then(|n| n.strip_prefix(&own)).and_then(|rest| rest.strip_suffix(".tmp"));
            if count.is_some_and(|count| !count.is_empty() && count.bytes().all(|b| b.is_ascii_digit())) {
                let _ = std::fs::remove_file(entry.path());
            }
        }
    }

    /// Under the lock: the text to a file of the set's own beside the file,
    /// synced, then renamed over the file. Once the rename is done the set
    /// stands, and the directory is synced so that it stands after a power
    /// loss.
    fn replace(&self, text: &str) -> Result<Replaced, String> {
        use std::io::Write as _;
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let (own, mut out) = self.own_file(&NEXT)?;
        let failed = |doing: &str, e: std::io::Error| {
            format!(
                "secrets file {}: {} could not be {doing} ({e}), so nothing was written",
                self.path.display(),
                own.display()
            )
        };
        if let Err(e) = out.write_all(text.as_bytes()).and_then(|()| out.sync_all()) {
            drop(out);
            let _ = std::fs::remove_file(&own);
            return Err(failed("written", e));
        }
        drop(out);
        match std::fs::rename(&own, &self.path) {
            Ok(()) => Ok(Replaced::Renamed(self.sync_directory())),
            // a single-file bind mount cannot be renamed over (EBUSY): the
            // file is written in place. Mount a directory to keep the rename
            // (the collector bundle does).
            Err(e) if e.raw_os_error() == Some(libc::EBUSY) => {
                let _ = std::fs::remove_file(&own);
                Ok(Replaced::Busy)
            }
            Err(e) => {
                let _ = std::fs::remove_file(&own);
                Err(failed("renamed over it", e))
            }
        }
    }

    /// The directory of the file synced, once the new file is renamed in,
    /// and a note when it could not be: the set stands all the same. A file
    /// system that cannot sync a directory says EINVAL, and there is nothing
    /// more to do there.
    fn sync_directory(&self) -> SetNote {
        let dir = self.directory();
        match std::fs::File::open(dir).and_then(|opened| opened.sync_all()) {
            Err(e) if e.raw_os_error() != Some(libc::EINVAL) => Some(format!(
                "secrets file {} is written, but its directory {} could not be synced ({e}): the set may not stand after a power loss",
                self.path.display(),
                dir.display()
            )),
            _ => None,
        }
    }

    /// The reference written into the file in place, where the file cannot be
    /// renamed over (a single-file bind mount). The set takes the file itself
    /// exclusive, reads it again and writes the reference into what it holds
    /// then: containers that each mount the file, each with a lock of its own
    /// beside it, take turns on the file and keep each other's sets. A get
    /// waits for the write and its sync, then reads the file whole. The set
    /// holds the file's turn in this process exclusive throughout: it waits
    /// for the gets under way, and the gets that come after it wait behind
    /// it.
    fn write_in_place(&self, reference: &str, value: &str) -> Result<SetNote, String> {
        use std::io::{Read as _, Seek as _, Write as _};
        // let go after the file, which is dropped first
        let _turn = self.turn.write().unwrap_or_else(PoisonError::into_inner);
        let file = self.path.display();
        let untouched = |doing: &str, e: std::io::Error| {
            format!("secrets file {file} could not be {doing} ({e}), so nothing was written")
        };
        let mut opened = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .open(&self.path)
            .map_err(|e| untouched("opened", e))?;
        unbroken(|| opened.lock()).map_err(|e| untouched("locked", e))?;
        let mut text = String::new();
        opened.read_to_string(&mut text).map_err(|e| untouched("read", e))?;
        let held = text.len() as u64;
        let mut map = self.parse(&text).map_err(|e| format!("{e}, so nothing was written"))?;
        map.insert(reference.to_string(), Value::String(value.to_string()));
        let text = serde_json::to_string_pretty(&Value::Object(map)).map_err(|e| e.to_string())?;
        // room for the new text first, so that a full file system refuses the
        // set before a byte of the file changes
        if let Err(e) = reserve(&opened, text.len() as u64) {
            let _ = opened.set_len(held);
            return Err(untouched("given room for the new text", e));
        }
        opened
            .rewind()
            .and_then(|()| opened.write_all(text.as_bytes()))
            .and_then(|()| opened.set_len(text.len() as u64))
            .map_err(|e| format!("secrets file {file} could not be written in place ({e})"))?;
        // the set stands from here on
        Ok(opened.sync_all().err().map(|e| {
            format!("secrets file {file} is written in place, but it could not be synced ({e}): the set may not stand after a power loss")
        }))
    }
}

/// Blocks for the first `length` bytes of a file, past its end too. A file
/// system that cannot reserve any is written as it is.
fn reserve(file: &std::fs::File, length: u64) -> std::io::Result<()> {
    use nix::errno::Errno;
    loop {
        match nix::fcntl::posix_fallocate(file, 0, length as libc::off_t) {
            // EINVAL too, which is what a file system without the call gives
            // for a length that is not 0
            Ok(()) | Err(Errno::EOPNOTSUPP | Errno::EINVAL) => return Ok(()),
            Err(Errno::EINTR) => continue,
            Err(error) => return Err(error.into()),
        }
    }
}

/// A lock taken again while a signal breaks the wait off (EINTR).
fn unbroken(lock: impl Fn() -> std::io::Result<()>) -> std::io::Result<()> {
    loop {
        match lock() {
            Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
            done => return done,
        }
    }
}

impl SecretStore for FileStore {
    fn kind(&self) -> &'static str {
        "file"
    }
    fn get(&self, reference: &str) -> Result<String, String> {
        self.read(reference).map_err(|missing| missing.error)
    }
    fn read(&self, reference: &str) -> Result<String, Missing> {
        self.read_many(&[reference]).remove(0)
    }
    /// One read of the file for all of them.
    fn read_many(&self, references: &[&str]) -> Vec<Result<String, Missing>> {
        // a file that could not be read may be read later; one without the
        // secret will not give it until someone sets it
        let file = self.load();
        references
            .iter()
            .map(|reference| {
                let map = file.as_ref().map_err(|error| Missing { error: error.clone(), later: true, refused: false })?;
                held_text(
                    map.get(*reference),
                    || format!("secret {reference:?} in {}", self.path.display()),
                    || format!("secret {reference:?} not set (panel Secrets card, or {})", self.path.display()),
                )
            })
            .collect()
    }
    fn stamp(&self) -> Option<Stamp> {
        use std::os::unix::fs::MetadataExt as _;
        // a file that is not there stands at nothing
        Some(std::fs::metadata(&self.path).map_or((0, 0, 0, 0), |m| (m.mtime(), m.mtime_nsec(), m.size(), m.ino())))
    }
    fn set(&self, reference: &str, value: &str) -> Result<SetNote, String> {
        let target = self.target();
        if target != self.path {
            // by the rename beside the file, under the lock beside it
            return FileStore { path: target, turn: self.turn.clone() }.set(reference, value);
        }
        // held until the file is whole and synced
        let _lock = self.lock()?;
        self.remove_left_over();
        let mut map = self.load().map_err(|e| format!("{e}, so nothing was written"))?;
        map.insert(reference.to_string(), Value::String(value.to_string()));
        let text = serde_json::to_string_pretty(&Value::Object(map)).map_err(|e| e.to_string())?;
        match self.replace(&text)? {
            Replaced::Renamed(note) => Ok(note),
            Replaced::Busy => self.write_in_place(reference, value),
        }
    }
}

fn env_key(reference: &str) -> String {
    let norm: String = reference
        .chars()
        .map(|c| if c.is_ascii_alphanumeric() { c.to_ascii_uppercase() } else { '_' })
        .collect();
    format!("VEJAS_SECRET_{norm}")
}

pub struct EnvStore;
impl SecretStore for EnvStore {
    fn kind(&self) -> &'static str {
        "env"
    }
    fn get(&self, reference: &str) -> Result<String, String> {
        let key = env_key(reference);
        std::env::var(&key)
            .ok()
            .filter(|value| !value.is_empty())
            .ok_or_else(|| format!("secret {reference:?} not found (set env {key})"))
    }
    fn variable(&self, reference: &str) -> Option<String> {
        Some(env_key(reference))
    }
}

pub struct VaultStore {
    addr: String,
    token: String,
    mount: String,
}

impl VaultStore {
    pub fn from_env() -> Self {
        VaultStore {
            addr: std::env::var("VAULT_ADDR")
                .unwrap_or_default()
                .trim_end_matches('/')
                .to_string(),
            token: std::env::var("VAULT_TOKEN").unwrap_or_default(),
            mount: std::env::var("VEJAS_VAULT_MOUNT").unwrap_or_else(|_| "secret".into()),
        }
    }
}

impl VaultStore {
    /// What Vault holds at a path, null when it says it has none. An error is
    /// no answer (a sealed or busy Vault, a refused token, a body that is not
    /// Vault's), with how it failed.
    fn path(&self, path: &str) -> Result<Value, (String, NoAnswer)> {
        let url = format!("{}/v1/{}/data/{}", self.addr, self.mount, path);
        // argv-safe: the token rides in an in-memory ureq header, never on argv
        let headers = [("X-Vault-Token".to_string(), self.token.clone())];
        let (code, body) = crate::connectors::http_request("GET", &url, &headers, None)
            .map_err(|e| (format!("vault: {e}"), NoAnswer::Unreached))?;
        match code {
            200..=299 => {
                let mut read: Value = serde_json::from_slice(&body).map_err(|e| (format!("vault: bad response: {e}"), NoAnswer::Other))?;
                match read["data"]["data"].take() {
                    data @ Value::Object(_) => Ok(data),
                    _ => Err((format!("vault: bad response reading {path:?}"), NoAnswer::Other)),
                }
            }
            404 if vaults_own_404(&body).is_some() => Ok(Value::Null),
            403 => Err((vault_refused(code, "reading", path), NoAnswer::Refused)),
            _ => Err((vault_refused(code, "reading", path), NoAnswer::Other)),
        }
    }
}

/// How a read of a path had no answer.
#[derive(Clone, Copy, PartialEq)]
enum NoAnswer {
    /// Vault was not reached.
    Unreached,
    /// It says the token may not read the path.
    Refused,
    Other,
}

/// A 404 as Vault says it: nothing at the path, or its last version deleted.
/// Another server's 404, a proxy's, says nothing of the path.
fn vaults_own_404(body: &[u8]) -> Option<Value> {
    serde_json::from_slice::<Value>(body)
        .ok()
        .filter(|v| v.get("errors").is_some_and(Value::is_array) || v["data"]["metadata"].is_object())
}

/// A reference as the path and the key it names in Vault. What would read as
/// another path of Vault's, a query or a header is refused.
fn vault_ref(reference: &str) -> Result<(&str, &str), String> {
    let held = ["..", "#", "?", "%"].iter().any(|part| reference.contains(part));
    if held || reference.chars().any(char::is_control) {
        return Err(format!("secret ref {reference:?} may hold no \"..\", \"#\", \"?\", \"%\" nor control character"));
    }
    reference.rsplit_once('/').ok_or_else(|| format!("secret ref {reference:?} must be path/key"))
}

impl SecretStore for VaultStore {
    fn kind(&self) -> &'static str {
        "vault"
    }
    fn get(&self, reference: &str) -> Result<String, String> {
        self.read(reference).map_err(|missing| missing.error)
    }
    fn read(&self, reference: &str) -> Result<String, Missing> {
        self.read_many(&[reference]).remove(0)
    }
    fn shared<'a>(&self, reference: &'a str) -> &'a str {
        reference.rsplit_once('/').map_or(reference, |(path, _)| path)
    }
    /// One request for each path, whatever the keys read at it.
    fn read_many(&self, references: &[&str]) -> Vec<Result<String, Missing>> {
        let mut paths: HashMap<&str, Result<Value, (String, bool)>> = HashMap::new();
        // why Vault was not reached: its other paths are not asked for
        let mut unreached: Option<String> = None;
        references
            .iter()
            .map(|reference| {
                let (path, key) =
                    vault_ref(reference).map_err(|error| Missing { error, later: false, refused: false })?;
                let held = paths.entry(path).or_insert_with(|| match &unreached {
                    Some(why) => Err((why.clone(), false)),
                    None => self.path(path).map_err(|(why, how)| {
                        if how == NoAnswer::Unreached {
                            unreached = Some(why.clone());
                        }
                        (why, how == NoAnswer::Refused)
                    }),
                });
                let data = held.as_ref().map_err(|(why, refused)| {
                    Missing { error: why.clone(), later: true, refused: *refused }
                })?;
                held_text(
                    data.get(key),
                    || format!("secret key {key:?} at {path:?}"),
                    || format!("secret key {key:?} not found at {path:?}"),
                )
            })
            .collect()
    }
    fn set(&self, reference: &str, value: &str) -> Result<SetNote, String> {
        let (path, key) = vault_ref(reference)?;
        let url = format!("{}/v1/{}/data/{}", self.addr, self.mount, path);
        let headers = [("X-Vault-Token".to_string(), self.token.clone())];
        // KV v2 writes replace the whole path: merge with the existing keys,
        // and write over the version read only (check-and-set), so that a
        // write in between is not dropped. A read that fails stops the write,
        // which would drop them.
        let (mut data, version) = match crate::connectors::http_request("GET", &url, &headers, None) {
            Ok((code, body)) if (200..300).contains(&code) => {
                let read = serde_json::from_slice::<Value>(&body).ok();
                let data = read.as_ref().and_then(|v| v["data"]["data"].as_object().cloned());
                match (data, read.as_ref().and_then(|v| v["data"]["metadata"]["version"].as_u64())) {
                    (Some(data), Some(version)) => (data, version),
                    _ => return Err(format!("vault: bad response reading {path:?}, so nothing was written")),
                }
            }
            // nothing at the path yet, or its last version deleted
            Ok((404, body)) => match vaults_own_404(&body) {
                Some(v) => (Default::default(), v["data"]["metadata"]["version"].as_u64().unwrap_or(0)),
                None => {
                    return Err(format!(
                        "vault: HTTP 404 reading {path:?} that is no answer of Vault's, so nothing was written"
                    ))
                }
            },
            Ok((code, _)) => return Err(format!("{}, so nothing was written", vault_refused(code, "reading", path))),
            Err(e) => return Err(format!("vault: {e}, so nothing was written")),
        };
        data.insert(key.to_string(), Value::String(value.to_string()));
        let body = serde_json::json!({ "data": data, "options": { "cas": version } }).to_string();
        let mut headers = headers.to_vec();
        headers.push(("Content-Type".to_string(), "application/json".to_string()));
        match crate::connectors::http_request("POST", &url, &headers, Some(body.as_bytes())) {
            Ok((code, _)) if (200..300).contains(&code) => Ok(None),
            Ok((400, answer)) if String::from_utf8_lossy(&answer).contains("check-and-set") => Err(format!(
                "vault: {path:?} changed between its read and the write, so nothing was written: write it again"
            )),
            Ok((code, _)) => Err(vault_refused(code, "writing", path)),
            Err(e) => Err(format!("vault: {e}")),
        }
    }
}

/// What a Vault answer outside 2xx says. A standby node answers with a
/// redirect to the active one, which is not followed: the token would go along.
fn vault_refused(code: u16, doing: &str, path: &str) -> String {
    match code {
        301 | 302 | 303 | 307 | 308 => format!(
            "vault: HTTP {code} {doing} {path:?}: a redirect, not followed, since the token would go along: set VAULT_ADDR to the active node"
        ),
        _ => format!("vault: HTTP {code} {doing} {path:?}"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A Vault that answers each request in turn with the next of `answers`,
    /// and hands back the requests it got, each whole.
    fn fake_vault(answers: Vec<String>) -> (VaultStore, std::thread::JoinHandle<Vec<String>>) {
        use std::io::{Read as _, Write as _};
        let server = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let port = server.local_addr().unwrap().port();
        let serving = std::thread::spawn(move || {
            let mut got = Vec::new();
            for answer in answers {
                let (mut conn, _) = server.accept().unwrap();
                let mut request = Vec::new();
                let mut chunk = [0u8; 4096];
                // the head, then as much body as it announces
                loop {
                    let n = conn.read(&mut chunk).unwrap_or(0);
                    request.extend_from_slice(&chunk[..n]);
                    let text = String::from_utf8_lossy(&request);
                    let Some((head, body)) = text.split_once("\r\n\r\n") else {
                        if n == 0 { break } else { continue }
                    };
                    let length = head
                        .lines()
                        .find_map(|l| l.to_ascii_lowercase().strip_prefix("content-length:").map(|v| v.trim().parse().unwrap_or(0)))
                        .unwrap_or(0);
                    if body.len() >= length || n == 0 {
                        break;
                    }
                }
                got.push(String::from_utf8_lossy(&request).into_owned());
                conn.write_all(answer.as_bytes()).unwrap();
            }
            got
        });
        let store = VaultStore { addr: format!("http://127.0.0.1:{port}"), token: "t0k3n-vault".into(), mount: "secret".into() };
        (store, serving)
    }

    fn answer(status: &str, body: &str) -> String {
        format!("HTTP/1.1 {status}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len())
    }

    #[test]
    fn a_standby_vault_is_named_and_not_followed() {
        let standby = "HTTP/1.1 307 Temporary Redirect\r\nLocation: http://127.0.0.1:1/v1/secret/data/app\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";
        let (store, serving) = fake_vault(vec![standby.to_string()]);
        let e = store.get("app/key").unwrap_err();
        assert!(e.starts_with("vault: HTTP 307 reading \"app\": a redirect, not followed") && e.contains("VAULT_ADDR"), "{e}");
        assert_eq!(serving.join().unwrap().len(), 1);
    }

    #[test]
    fn a_vault_write_never_drops_the_keys_it_could_not_read() {
        // the read fails: nothing is written
        let (store, serving) = fake_vault(vec![answer("500 Internal Server Error", r#"{"errors":["local node not active"]}"#)]);
        let e = store.set("app/new", "v").unwrap_err();
        assert_eq!(e, "vault: HTTP 500 reading \"app\", so nothing was written");
        assert_eq!(serving.join().unwrap().len(), 1, "a write followed the failed read");
        // nothing at the path yet: the write goes on, for a path still empty
        let (store, serving) = fake_vault(vec![answer("404 Not Found", r#"{"errors":[]}"#), answer("200 OK", "{}")]);
        store.set("app/new", "v").unwrap();
        let got = serving.join().unwrap();
        let lines: Vec<&str> = got.iter().map(|r| r.lines().next().unwrap_or_default()).collect();
        assert_eq!(lines, ["GET /v1/secret/data/app HTTP/1.1", "POST /v1/secret/data/app HTTP/1.1"]);
        assert!(got[1].ends_with(r#"{"data":{"new":"v"},"options":{"cas":0}}"#), "{}", got[1]);
        // its last version deleted: written over that version
        let deleted = r#"{"data":{"data":null,"metadata":{"deletion_time":"2026-11-27T00:00:00Z","version":4}}}"#;
        let (store, serving) = fake_vault(vec![answer("404 Not Found", deleted), answer("200 OK", "{}")]);
        store.set("app/new", "v").unwrap();
        assert!(serving.join().unwrap()[1].ends_with(r#""options":{"cas":4}}"#));
        // a 404 that is not Vault's, a proxy with no server behind it: nothing is written
        let (store, serving) = fake_vault(vec![answer("404 Not Found", "404 page not found")]);
        let e = store.set("app/new", "v").unwrap_err();
        assert!(e.contains("no answer of Vault's, so nothing was written"), "{e}");
        assert_eq!(serving.join().unwrap().len(), 1, "a write followed a proxy's 404");
        // the keys read are written back with the new one, over the version read
        let read = answer("200 OK", r#"{"data":{"data":{"old":"kept"},"metadata":{"version":7}}}"#);
        let (store, serving) = fake_vault(vec![read, answer("200 OK", "{}")]);
        store.set("app/new", "v").unwrap();
        let got = serving.join().unwrap();
        assert!(got[1].ends_with(r#"{"data":{"new":"v","old":"kept"},"options":{"cas":7}}"#), "{}", got[1]);
        // a write in between: Vault refuses ours, which says so
        let read = answer("200 OK", r#"{"data":{"data":{"old":"kept"},"metadata":{"version":7}}}"#);
        let refused = answer("400 Bad Request", r#"{"errors":["check-and-set parameter did not match the current version"]}"#);
        let (store, serving) = fake_vault(vec![read, refused]);
        let e = store.set("app/new", "v").unwrap_err();
        assert!(e.contains("changed between its read and the write"), "{e}");
        serving.join().unwrap();
    }

    #[test]
    fn camel_case_reads_as_snake_case() {
        for (key, read) in [
            ("accessToken", "access_Token"),
            ("XAuthToken", "XAuth_Token"),
            ("aB1C", "a_B1_C"),
            ("oauth2Token", "oauth2_Token"),
            ("ACCESS_TOKEN", "ACCESS_TOKEN"),
            ("x-api-key", "x-api-key"),
            ("ID", "ID"),
            ("", ""),
            ("éToken", "éToken"),
        ] {
            assert_eq!(key_as_read(key), read, "{key}");
        }
        let pattern = regex::RegexBuilder::new(SECRET_KEY_PATTERN).case_insensitive(true).build().unwrap();
        let masked = |key: &str| pattern.is_match(&key_as_read(key));
        for key in ["accessToken", "refreshToken", "idToken", "apiKey", "clientSecret", "xAuthToken"] {
            assert!(masked(key), "{key}");
        }
        for key in ["maxTokens", "tokenUrl", "author", "oauthScope", "keyboardLayout", "publicKey"] {
            assert!(!masked(key), "{key}");
        }
    }

    struct Fixed(&'static str);
    impl SecretStore for Fixed {
        fn kind(&self) -> &'static str {
            "fixed"
        }
        fn get(&self, _reference: &str) -> Result<String, String> {
            Ok(self.0.to_string())
        }
        fn set(&self, _reference: &str, _value: &str) -> Result<SetNote, String> {
            Ok(None)
        }
    }

    #[test]
    fn a_value_made_from_one_handed_out_is_masked_as_it_is() {
        let store = table::Table::new(Arc::new(Fixed("derived-secret-value-1")));
        store.get("crm/pw").unwrap();
        derived("user:derived-secret-value-1", "dXNlcjpkZXJpdmVkLXNlY3JldC12YWx1ZS0x");
        derived("nothing handed out in it", "bm90aGluZyBoYW5kZWQgb3V0IGluIGl0");
        let values = handed_out();
        assert!(values.iter().any(|v| v == "dXNlcjpkZXJpdmVkLXNlY3JldC12YWx1ZS0x"));
        assert!(!values.iter().any(|v| v == "bm90aGluZyBoYW5kZWQgb3V0IGluIGl0"));
        // a message that holds it is no credential pair: its base64 is not kept
        let message = format!("{}derived-secret-value-1", "x".repeat(DERIVED_FROM_MAX));
        derived(&message, "a-long-message-in-base64");
        assert!(!handed_out().iter().any(|v| v == "a-long-message-in-base64"));
        // however many are made, the store's value stays among the masks
        for n in 0..DERIVED_MAX * 2 {
            derived(&format!("{n}:derived-secret-value-1"), &format!("derived-in-base64-{n}"));
        }
        let values = handed_out();
        assert!(values.iter().any(|v| v == "derived-secret-value-1"));
        assert!(values.iter().any(|v| *v == format!("derived-in-base64-{}", DERIVED_MAX * 2 - 1)));
        assert!(!values.iter().any(|v| v == "derived-in-base64-0"));
    }

    #[test]
    fn a_value_made_from_one_without_its_white_space_is_masked_too() {
        let store = table::Table::new(Arc::new(Fixed("trimmed-secret-value-2\n")));
        store.get("crm/token").unwrap();
        derived("app:trimmed-secret-value-2", "YXBwOnRyaW1tZWQtc2VjcmV0LXZhbHVlLTI=");
        assert!(handed_out().iter().any(|v| v == "YXBwOnRyaW1tZWQtc2VjcmV0LXZhbHVlLTI="));
    }

    #[test]
    fn a_vault_that_does_not_answer_may_later_and_one_that_refuses_will_not() {
        for (status, body, later) in [
            ("503 Service Unavailable", "{}", true),
            ("429 Too Many Requests", "{}", true),
            ("403 Forbidden", r#"{"errors":["permission denied"]}"#, true),
            ("401 Unauthorized", "{}", true),
            ("200 OK", "<html></html>", true),
            ("200 OK", "{}", true),
            ("404 Not Found", "404 page not found", true),
            ("404 Not Found", r#"{"errors":[]}"#, false),
        ] {
            let (vault, served) = fake_vault(vec![answer(status, body)]);
            let missing = vault.read("kv/app/token").err().expect("no secret");
            assert_eq!(missing.later, later, "{status}: {}", missing.error);
            assert_eq!(missing.refused, status.starts_with("403"), "{status}");
            served.join().unwrap();
        }
        let vault = VaultStore { addr: "http://127.0.0.1:9".into(), token: "t".into(), mount: "secret".into() };
        assert!(vault.read("kv/app/token").err().is_some_and(|missing| missing.later));
        assert!(vault.read("no-slash").err().is_some_and(|missing| !missing.later));
    }

    #[test]
    fn each_credential_of_the_runtime_is_masked_in_a_line() {
        let of = |name: &str| -> (String, Vec<String>) {
            let one = |held: &str| vec![held.to_string()];
            match name {
                "NATS_URL" => (
                    "app:held-nats-password@one:4222, nats://held-nats-token@two:4222".into(),
                    vec!["held-nats-password".into(), "held-nats-token".into()],
                ),
                "VEJAS_AMQP_URL" => ("amqp://app:held-amqp-password@broker/%2f".into(), one("held-amqp-password")),
                "SLACK_WEBHOOK_URL" => ("https://hooks.example/services/T0/B0/heldHookKey".into(), one("services/T0/B0/heldHookKey")),
                "OTEL_EXPORTER_OTLP_HEADERS" => ("x-scope=ops,authorization=Bearer%20held-otlp-key".into(), one("held-otlp-key")),
                "OTEL_EXPORTER_OTLP_TRACES_HEADERS" => ("x-api-key=held-traces-key".into(), one("held-traces-key")),
                "VEJAS_TLS_KEY_FILE" => ("/etc/vejas/key.pem".into(), vec![]),
                _ => (format!("held-{name}-value"), vec![format!("held-{name}-value")]),
            }
        };
        hold_credentials(|name| of(name).0);
        for name in RUNTIME_CREDENTIALS {
            for secret in of(name).1 {
                let line = crate::record::shown().error(&format!("the answer was {secret}, twice"));
                assert!(!line.contains(&secret), "{name}: {line}");
            }
        }
    }

    #[test]
    fn a_password_of_an_address_is_masked_raw_and_encoded() {
        hold_credentials(|name| match name {
            "NATS_URL" => "nats://app:held=nats^password@one:4222".into(),
            "VEJAS_AMQP_URL" => "amqp://app:held%3Damqp%5Epassword@broker".into(),
            _ => String::new(),
        });
        for secret in ["held=nats^password", "held%3Dnats%5Epassword", "held=amqp^password", "held%3Damqp%5Epassword"] {
            let line = crate::record::shown().error(&format!("the answer was {secret}, twice"));
            assert!(!line.contains(secret), "{line}");
        }
    }

    #[test]
    fn the_short_path_of_a_relay_stays_in_a_line() {
        hold_credentials(|name| match name {
            "SLACK_WEBHOOK_URL" => "https://relay.example/slack".into(),
            _ => String::new(),
        });
        let line = "the message went to slack";
        assert_eq!(crate::record::shown().error(line), line);
    }

    #[test]
    fn what_a_store_hands_out_or_takes_in_is_remembered_longest_first() {
        let store = table::Table::new(Arc::new(Fixed("remembered-value-one")));
        assert_eq!(store.get("a/b").unwrap(), "remembered-value-one");
        store.set("a/b", "remembered-rotation-two-longer").unwrap();
        // too short to be a credential: not taken out of anything
        table::Table::new(Arc::new(Fixed("abc"))).get("c/d").unwrap();
        let values = handed_out();
        let one = values.iter().position(|v| v == "remembered-value-one").unwrap();
        let two = values.iter().position(|v| v == "remembered-rotation-two-longer").unwrap();
        assert!(two < one, "longest first: {values:?}");
        assert!(!values.iter().any(|v| v == "abc"));
        assert_eq!(store.kind(), "fixed");
    }

    #[test]
    fn past_the_cap_the_value_handed_out_least_recently_goes() {
        let mut handed = Handed::default();
        assert!(handed.note("read-at-start", 3));
        assert!(handed.note("token-1", 3));
        assert!(handed.note("token-2", 3));
        // the credential read again is fresh; the first token is now the oldest
        assert!(!handed.note("read-at-start", 3));
        assert!(handed.note("token-3", 3));
        let mut kept: Vec<&str> = handed.last_use.keys().map(String::as_str).collect();
        kept.sort();
        assert_eq!(kept, ["read-at-start", "token-2", "token-3"]);
    }

    #[test]
    fn a_holder_keeps_its_last_two_values_and_pushes_no_store_value_out() {
        let mut held = Held::default();
        assert!(held.note("connector:a", "tok-a-1"));
        assert!(held.note("connector:a", "tok-a-2"));
        assert!(held.note("connector:b", "tok-b-1"));
        assert!(!held.note("connector:a", "tok-a-2"));
        assert!(held.note("connector:a", "tok-a-3"));
        let mut kept: Vec<&str> = held.values().map(String::as_str).collect();
        kept.sort();
        assert_eq!(kept, ["tok-a-2", "tok-a-3", "tok-b-1"]);
        // a token server that gives the one before again: it is the one in use
        assert!(!held.note("connector:a", "tok-a-2"));
        assert!(held.note("connector:a", "tok-a-4"));
        let mut kept: Vec<&str> = held.values().map(String::as_str).collect();
        kept.sort();
        assert_eq!(kept, ["tok-a-2", "tok-a-4", "tok-b-1"]);
        // however many tokens a connector fetches, a store's value stays
        hand_out("Hv7-stored-once-0001");
        for i in 0..HANDED_OUT_MAX + 10 {
            hold("connector:many", &format!("Tk9-many-{i:05}"));
        }
        let all = handed_out();
        assert!(all.iter().any(|v| v == "Hv7-stored-once-0001"));
        assert_eq!(all.iter().filter(|v| v.starts_with("Tk9-many-")).count(), 2);
        assert!(is_stored_url("Hv7-stored-once-0001") && !is_stored_url("Tk9-many-00000"));
    }

    #[test]
    fn a_url_built_on_one_handed_out_is_stored_too() {
        let mut handed = Handed::default();
        handed.note("https://hooks.example/v1/acct-7f3k9", 2);
        handed.note("a-plain-value", 2);
        assert!(handed.holds_url("https://hooks.example/v1/acct-7f3k9"));
        assert!(handed.holds_url("https://hooks.example/v1/acct-7f3k9/items?page=2"));
        // its host in capitals, its default port spelled out
        assert!(handed.holds_url("https://HOOKS.example:443/v1/acct-7f3k9/items"));
        assert!(handed.holds_url("a-plain-value") && !handed.holds_url("a-plain-value-and-more"));
        // another host, scheme or port; a link that leaves the stored path is
        // not taken for stored either, since a host many connectors share
        // would hide all of theirs
        assert!(!handed.holds_url("https://hooks.example.org/v1/acct-7f3k9") && !handed.holds_url("http://hooks.example/v1/acct-7f3k9"));
        assert!(!handed.holds_url("https://hooks.example:8443/v1/acct-7f3k9"));
        assert!(!handed.holds_url("https://hooks.example/v1/items?cursor=c2"));
        // a host alone ends where the host does
        handed.note("https://bare.example", 3);
        assert!(handed.holds_url("https://bare.example/x") && !handed.holds_url("https://bare.example.org/x"));
        // a URL let go past the cap is no longer one
        for value in ["third", "fourth", "fifth"] {
            handed.note(value, 3);
        }
        assert!(!handed.holds_url("https://hooks.example/v1/acct-7f3k9/items") && handed.urls.is_empty());
    }

    #[test]
    fn file_store_set_get_rotate_merge_and_mode() {
        let dir = scratch("modes");
        let path = dir.join("secrets.json");
        let s = FileStore::new(path.clone());
        assert!(s.get("a/b").is_err(), "missing secret fails closed");
        assert_eq!(s.set("a/b", "v1"), Ok(None));
        assert_eq!(s.get("a/b").unwrap(), "v1");
        s.set("a/b", "v2").unwrap(); // rotation
        assert_eq!(s.get("a/b").unwrap(), "v2");
        s.set("c/d", "x").unwrap(); // merge keeps other keys
        assert_eq!(s.get("a/b").unwrap(), "v2");
        assert_eq!(s.get("c/d").unwrap(), "x");
        use std::os::unix::fs::PermissionsExt as _;
        let mode = std::fs::metadata(&path).unwrap().permissions().mode();
        assert_eq!(mode & 0o777, 0o600, "secrets file must be private");
        let mode = std::fs::metadata(dir.join("secrets.json.lock")).unwrap().permissions().mode();
        assert_eq!(mode & 0o777, 0o600, "its lock too");
        // env backend refuses writes
        assert!(EnvStore.set("a/b", "x").is_err());
    }

    /// A directory of its own under the system's temporary one, empty, and
    /// removed with what it holds when the test lets it go, a test that
    /// fails included, whatever mode the test left it in.
    struct Scratch(std::path::PathBuf);

    impl std::ops::Deref for Scratch {
        type Target = std::path::Path;
        fn deref(&self) -> &std::path::Path {
            &self.0
        }
    }

    impl Drop for Scratch {
        fn drop(&mut self) {
            use std::os::unix::fs::PermissionsExt as _;
            let _ = std::fs::set_permissions(&self.0, std::fs::Permissions::from_mode(0o700));
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    fn scratch(name: &str) -> Scratch {
        let dir = std::env::temp_dir().join(format!("vejas-secrets-{}-{name}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        Scratch(dir)
    }

    #[test]
    fn a_scratch_directory_goes_when_its_test_fails() {
        use std::os::unix::fs::PermissionsExt as _;
        let (given, taken) = std::sync::mpsc::channel();
        let test = std::thread::spawn(move || {
            let dir = scratch("failed");
            std::fs::write(dir.join("held"), "x").unwrap();
            given.send(dir.to_path_buf()).unwrap();
            std::fs::set_permissions(&*dir, std::fs::Permissions::from_mode(0o300)).unwrap();
            assert!(dir.join("absent").exists(), "a test that fails");
        });
        assert!(test.join().is_err(), "the test failed");
        let dir = taken.recv().unwrap();
        assert!(!dir.exists(), "{} is left", dir.display());
    }

    #[test]
    fn secrets_set_at_once_are_all_kept_and_the_file_stays_whole() {
        const N: usize = 32;
        let dir = scratch("at-once");
        let path = dir.join("secrets.json");
        let gate = Arc::new(std::sync::Barrier::new(N));
        // a store of its own on each thread, as each request of the runtime
        // takes one
        let sets: Vec<_> = (0..N)
            .map(|i| {
                let (path, gate) = (path.clone(), gate.clone());
                std::thread::spawn(move || {
                    gate.wait();
                    FileStore::new(path).set(&format!("app/k{i}"), &format!("v{i}"))
                })
            })
            .collect();
        let failed: Vec<String> = sets
            .into_iter()
            .enumerate()
            .filter_map(|(i, set)| set.join().unwrap().err().map(|e| format!("app/k{i}: {e}")))
            .collect();
        let text = std::fs::read_to_string(&path).unwrap_or_default();
        let parsed = serde_json::from_str::<serde_json::Map<String, Value>>(&text);
        assert!(
            parsed.is_ok(),
            "the file does not parse as an object ({parsed:?}), and {} of {N} sets failed: {failed:?}",
            failed.len()
        );
        let held = parsed.unwrap();
        let missing: Vec<String> = (0..N)
            .map(|i| (format!("app/k{i}"), format!("v{i}")))
            .filter(|(reference, value)| held.get(reference).and_then(Value::as_str) != Some(value))
            .map(|(reference, _)| reference)
            .collect();
        assert!(
            failed.is_empty() && missing.is_empty(),
            "{} of {N} sets failed: {failed:?}; {} of {N} references are not in the file with their value: {missing:?}",
            failed.len(),
            missing.len()
        );
        assert_eq!(beside(&dir), ["secrets.json", "secrets.json.lock"], "the file and its lock, and nothing else");
    }

    /// The names of the files in `dir`, in order.
    fn beside(dir: &std::path::Path) -> Vec<String> {
        let mut names: Vec<String> = std::fs::read_dir(dir)
            .unwrap()
            .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
            .collect();
        names.sort();
        names
    }

    #[test]
    fn a_file_that_does_not_parse_is_left_as_it_is_and_named() {
        let dir = scratch("unparsed");
        let path = dir.join("secrets.json");
        let store = FileStore::new(path.clone());
        let file = path.display().to_string();
        let cut = "{\n  \"app/a\": \"v1\",\n  \"app/b\": \"v";
        std::fs::write(&path, cut).unwrap();
        let error = store.set("app/c", "v3").unwrap_err();
        assert!(
            error.starts_with(&format!("secrets file {file} is not JSON (EOF while parsing"))
                && error.ends_with("), so nothing was written"),
            "{error}"
        );
        assert_eq!(std::fs::read_to_string(&path).unwrap(), cut, "the file is left as it is");
        let error = store.get("app/a").unwrap_err();
        assert!(error.starts_with(&format!("secrets file {file} is not JSON (")), "{error}");
        std::fs::write(&path, "[1, 2]").unwrap();
        let error = store.set("app/c", "v3").unwrap_err();
        assert_eq!(error, format!("secrets file {file} holds JSON that is not an object, so nothing was written"));
        assert_eq!(std::fs::read_to_string(&path).unwrap(), "[1, 2]");
        // where the set writes in place, the file it reads again there
        std::fs::write(&path, cut).unwrap();
        let error = store.write_in_place("app/c", "v3").unwrap_err();
        assert!(error.starts_with(&format!("secrets file {file} is not JSON (")) && error.ends_with("), so nothing was written"), "{error}");
        assert_eq!(std::fs::read_to_string(&path).unwrap(), cut, "the file is left as it is");
    }

    #[test]
    fn a_set_that_cannot_make_its_lock_writes_nothing() {
        use std::os::unix::fs::PermissionsExt as _;
        let dir = scratch("read-only");
        let path = dir.join("secrets.json");
        std::fs::write(&path, "{\"app/a\": \"v1\"}").unwrap();
        std::fs::set_permissions(&*dir, std::fs::Permissions::from_mode(0o500)).unwrap();
        // a user the permissions do not bind (root) makes files there anyway
        if std::fs::File::create(dir.join("probe")).is_ok() {
            return;
        }
        let error = FileStore::new(path.clone()).set("app/b", "v2").unwrap_err();
        let lock = format!("{}.lock", path.display());
        assert!(
            error.contains(&format!("its lock {lock} could not be made (")) && error.ends_with("so nothing was written"),
            "{error}"
        );
        assert_eq!(std::fs::read_to_string(&path).unwrap(), "{\"app/a\": \"v1\"}", "the file is left as it is");
    }

    #[test]
    fn a_set_whose_directory_cannot_be_synced_stands_and_says_so() {
        use std::os::unix::fs::PermissionsExt as _;
        let dir = scratch("unsynced");
        let path = dir.join("secrets.json");
        let store = FileStore::new(path.clone());
        store.set("app/a", "v1").unwrap();
        // its owner makes files there and renames them, and cannot open it
        // to sync it
        std::fs::set_permissions(&*dir, std::fs::Permissions::from_mode(0o300)).unwrap();
        // a user the permissions do not bind (root) opens it anyway
        if std::fs::File::open(&*dir).is_ok() {
            return;
        }
        let note = store.set("app/a", "v2").unwrap();
        assert_eq!(
            note,
            Some(format!(
                "secrets file {} is written, but its directory {} could not be synced (Permission denied (os error 13)): the set may not stand after a power loss",
                path.display(),
                dir.display()
            ))
        );
        assert_eq!(store.get("app/a").unwrap(), "v2", "the set stands");
    }

    #[test]
    fn sets_in_place_from_two_directories_of_one_file_are_all_kept() {
        // one file in two directories (two links), as containers that each
        // mount the file alone: each directory has its lock beside the file,
        // and the sets written in place take turns on the file itself
        const N: usize = 32;
        let dir = scratch("two-directories");
        let paths = [dir.join("c1"), dir.join("c2")].map(|holder| {
            std::fs::create_dir(&holder).unwrap();
            holder.join("secrets.json")
        });
        std::fs::write(&paths[0], "{}").unwrap();
        std::fs::hard_link(&paths[0], &paths[1]).unwrap();
        let gate = Arc::new(std::sync::Barrier::new(N));
        let sets: Vec<_> = (0..N)
            .map(|i| {
                let (path, gate) = (paths[i % 2].clone(), gate.clone());
                std::thread::spawn(move || {
                    let store = FileStore::new(path);
                    gate.wait();
                    // as a set does once the rename says the file cannot be
                    // renamed over
                    let _lock = store.lock()?;
                    store.write_in_place(&format!("app/k{i}"), &format!("v{i}"))
                })
            })
            .collect();
        let failed: Vec<String> = sets
            .into_iter()
            .enumerate()
            .filter_map(|(i, set)| set.join().unwrap().err().map(|e| format!("app/k{i}: {e}")))
            .collect();
        let held: serde_json::Map<String, Value> = serde_json::from_str(&std::fs::read_to_string(&paths[1]).unwrap()).unwrap();
        let missing: Vec<String> = (0..N)
            .map(|i| (format!("app/k{i}"), format!("v{i}")))
            .filter(|(reference, value)| held.get(reference).and_then(Value::as_str) != Some(value))
            .map(|(reference, _)| reference)
            .collect();
        assert!(
            failed.is_empty() && missing.is_empty(),
            "{} of {N} sets failed: {failed:?}; {} of {N} references are not in the file with their value: {missing:?}",
            failed.len(),
            missing.len()
        );
    }

    #[test]
    fn a_set_through_a_link_writes_the_file_it_points_to() {
        let dir = scratch("link");
        std::fs::create_dir(dir.join("held")).unwrap();
        let (file, between, link) = (dir.join("held/secrets.json"), dir.join("held/between"), dir.join("secrets.json"));
        std::fs::write(&file, r#"{"app/a":"v1"}"#).unwrap();
        std::os::unix::fs::symlink("secrets.json", &between).unwrap();
        std::os::unix::fs::symlink("held/between", &link).unwrap();
        let store = FileStore::new(link.clone());
        store.set("app/b", "v2").unwrap();
        assert_eq!(std::fs::read_link(&link).unwrap().to_str(), Some("held/between"), "the link stays");
        let held = std::fs::read_to_string(&file).unwrap();
        assert!(held.contains("v1") && held.contains("v2"), "{held}");
        assert_eq!((store.get("app/a").unwrap(), store.get("app/b").unwrap()), ("v1".into(), "v2".into()));
        // a link to a file that is not there yet
        std::fs::remove_file(&file).unwrap();
        store.set("app/c", "v3").unwrap();
        assert_eq!(std::fs::read_link(&link).unwrap().to_str(), Some("held/between"));
        assert_eq!(store.get("app/c").unwrap(), "v3");
    }

    #[test]
    fn a_set_in_place_leaves_no_byte_of_a_longer_text() {
        let dir = scratch("shorter");
        let path = dir.join("secrets.json");
        std::fs::write(&path, format!(r#"{{"app/a":"{}"}}"#, "x".repeat(9000))).unwrap();
        let store = FileStore::new(path.clone());
        for value in ["short", &"y".repeat(20_000), "short"] {
            let _lock = store.lock().unwrap();
            store.write_in_place("app/a", value).unwrap();
            assert_eq!(store.get("app/a").unwrap(), value);
            assert_eq!(std::fs::metadata(&path).unwrap().len(), value.len() as u64 + 17);
        }
    }

    #[test]
    fn a_name_an_earlier_process_left_a_file_under_is_passed_over() {
        let dir = scratch("names");
        let store = FileStore::new(dir.join("secrets.json"));
        let process = std::process::id();
        for count in 0..2 {
            std::fs::write(store.own_file_name(process, count), "left").unwrap();
        }
        let next = AtomicU64::new(0);
        let (own, _) = store.own_file(&next).unwrap();
        assert_eq!(own, store.own_file_name(process, 2));
        // past the names a set tries, it gives up, and says why
        for count in 3..3 + u64::from(OWN_FILE_TRIES) {
            std::fs::write(store.own_file_name(process, count), "left").unwrap();
        }
        let error = store.own_file(&next).unwrap_err();
        assert!(error.contains("could not be made (File exists") && error.ends_with(", so nothing was written"), "{error}");
    }

    #[test]
    fn the_files_an_earlier_process_with_this_number_left_go_at_its_first_set() {
        let dir = scratch("left-over");
        let store = FileStore::new(dir.join("secrets.json"));
        let process = std::process::id();
        let other = process.wrapping_add(1);
        for name in [
            format!("secrets.json.{process}.0.tmp"),
            format!("secrets.json.{process}.12345.tmp"),
            format!("secrets.json.{other}.0.tmp"),
            format!("secrets.json.{process}.x.tmp"),
            format!("other.json.{process}.0.tmp"),
        ] {
            std::fs::write(dir.join(name), "left").unwrap();
        }
        store.set("app/a", "v").unwrap();
        let mut kept = vec![
            format!("other.json.{process}.0.tmp"),
            "secrets.json".to_string(),
            format!("secrets.json.{other}.0.tmp"),
            format!("secrets.json.{process}.x.tmp"),
            "secrets.json.lock".to_string(),
        ];
        kept.sort();
        assert_eq!(beside(&dir), kept, "this process's files of its own go, and nothing else");
    }

    #[test]
    fn a_get_never_reads_the_file_while_a_set_writes_it_in_place() {
        let dir = scratch("in-place");
        let path = dir.join("secrets.json");
        // a text of many pages: a get that reads it half written misses
        // app/key or its value
        let mut map = serde_json::Map::new();
        map.insert("app/key".into(), Value::String("a".into()));
        for i in 0..16 {
            map.insert(format!("app/pad{i:02}"), Value::String("x".repeat(8192)));
        }
        std::fs::write(&path, serde_json::to_string_pretty(&Value::Object(map)).unwrap()).unwrap();
        let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let gets: Vec<_> = (0..4)
            .map(|_| {
                let (path, stop) = (path.clone(), stop.clone());
                std::thread::spawn(move || {
                    let store = FileStore::new(path);
                    let (mut reads, mut wrong) = (0, Vec::new());
                    while !stop.load(Ordering::Relaxed) {
                        match store.get("app/key") {
                            Ok(value) if value == "a" || value == "b" => {}
                            other => wrong.push(format!("{other:?}")),
                        }
                        reads += 1;
                    }
                    (reads, wrong)
                })
            })
            .collect();
        // as a set does where the file cannot be renamed over
        let store = FileStore::new(path.clone());
        for i in 0..100 {
            let _lock = store.lock().unwrap();
            store.write_in_place("app/key", if i % 2 == 0 { "b" } else { "a" }).unwrap();
        }
        stop.store(true, Ordering::Relaxed);
        for get in gets {
            let (reads, wrong) = get.join().unwrap();
            assert!(wrong.is_empty(), "{} of {reads} gets read the file half written: {:?}", wrong.len(), &wrong[..wrong.len().min(2)]);
        }
    }

    /// In one process, a set in place waits for the gets under way, and the
    /// gets that come after it wait behind it: 50 sets written in place
    /// while 64 threads get in a loop each take less than 2 s. It needs a
    /// release build, where the gets come close enough on each other's heels
    /// to keep the file shared from one to the next. CI runs it so:
    /// `cargo test --release sets_in_place_go_through_gets_in_a_loop -- --ignored`.
    #[test]
    #[ignore = "meaningful in a release build, where CI runs it"]
    fn sets_in_place_go_through_gets_in_a_loop() {
        let dir = scratch("turn");
        let path = dir.join("secrets.json");
        let mut map = serde_json::Map::new();
        map.insert("app/key".into(), Value::String("v".into()));
        for i in 0..16 {
            map.insert(format!("app/pad{i:02}"), Value::String("x".repeat(8192)));
        }
        std::fs::write(&path, serde_json::to_string_pretty(&Value::Object(map)).unwrap()).unwrap();
        let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
        // the gets stop then at the latest, so that a set they hold back
        // ends, late, and the test with it
        let until = std::time::Instant::now() + std::time::Duration::from_secs(20);
        let gets: Vec<_> = (0..64)
            .map(|_| {
                let (path, stop) = (path.clone(), stop.clone());
                std::thread::spawn(move || {
                    let store = FileStore::new(path);
                    let mut reads = 0u64;
                    while !stop.load(Ordering::Relaxed) && std::time::Instant::now() < until {
                        let value = store.get("app/key");
                        assert!(value.as_ref().is_ok_and(|value| value.starts_with('v')), "a get gave {value:?}");
                        reads += 1;
                    }
                    reads
                })
            })
            .collect();
        std::thread::sleep(std::time::Duration::from_millis(100));
        // as a set does where the file cannot be renamed over
        let store = FileStore::new(path.clone());
        let mut late = Vec::new();
        for i in 0..50 {
            let began = std::time::Instant::now();
            let _lock = store.lock().unwrap();
            store.write_in_place("app/key", &format!("v{i}")).unwrap();
            let took = began.elapsed();
            if took > std::time::Duration::from_secs(2) {
                late.push(format!("set {i} in {took:?}"));
            }
        }
        stop.store(true, Ordering::Relaxed);
        let reads: u64 = gets.into_iter().map(|get| get.join().unwrap()).sum();
        assert!(late.is_empty(), "{} of 50 sets in place took more than 2 s, beside {reads} gets: {late:?}", late.len());
        assert_eq!(store.get("app/key").unwrap(), "v49");
    }
}

#[cfg(test)]
mod vault_refs {
    #[test]
    fn a_reference_is_a_path_and_a_key_and_no_more() {
        assert_eq!(super::vault_ref("crm/eu/token"), Ok(("crm/eu", "token")));
        for held in ["../sys/x", "crm/../other/token", "a#b/token", "a?version=1/token", "..%2fsys/x", "a\r\nX: y/token"] {
            let why = super::vault_ref(held).unwrap_err();
            assert!(why.contains(&format!("{held:?} may hold no")), "{why}");
        }
    }
}
