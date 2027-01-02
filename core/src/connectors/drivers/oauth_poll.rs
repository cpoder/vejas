//! oauth-poll: the OAuth2 client-credentials REST poller.

use crate::connectors::manifest::Rule;
use std::collections::hash_map::DefaultHasher;
use std::collections::HashMap;
use std::hash::Hasher as _;
use std::time::{Duration, Instant};

use serde_json::Value;
use vejas_connector::settings::{needed, setting, text, whole, Kind, Setting};

use crate::bus;
use crate::connectors::trust;
use crate::connectors::http_client::{
    answered_json, host_of, http_request_within, poll_agent, poll_starts, probe_agent, join_url, link_url, next_url, path_segment, path_shown, over, enveloped,
    refused, ANSWER_MAX,
};
use crate::connectors::schedule::{self, publish_page, First, Missed, Schedule, Through};
use crate::connectors::{Config, Ctx, Driver, humanize};

use super::client_credentials;

//
// The generic OAuth2 client-credentials REST poller — the driver that stands
// in for the overwhelming majority of "400 connectors": one token endpoint,
// a Bearer, N REST endpoints, cursor pagination. Publishes one message per
// page, enveloped as {endpoint, fetched_at, body}: `endpoint` is the logical
// route for the mapping flow, `fetched_at` (ISO 8601 UTC, stamped here — the
// language has no clock) is what the flow copies into collected_at, so a
// JetStream redelivery reproduces byte-identical facts and idempotency keys.

pub(super) struct OAuthPoll;

/// How long a route that refused a token fetched for it is not given another.
const REFUSED_FOR: Duration = Duration::from_secs(600);

/// Client-credentials token cache: refreshed before it runs out, and on a 401
/// of a route that has not refused a token fetched for it (`authed_get`).
struct TokenCache {
    /// Its manifest's `CA`, `CLIENT_CERT` and `CLIENT_KEY`.
    config: Config,
    /// The connector: its tokens are masked as its own (`secrets::hold`).
    holder: String,
    token_url: String,
    client_id: String,
    client_secret: String,
    scope: String,
    /// The most bytes an answer of the API takes.
    bound: u64,
    /// The token in use, and when it is fetched again, before the token
    /// endpoint said it runs out.
    cached: Option<(String, Instant)>,
    /// The routes, an endpoint or an EXPAND's list, that answered 401 to a
    /// token fetched for their 401, and until when they are given no other:
    /// the client may not read them (a scope, a consent), which another token
    /// does not change, or the system refused every token for a while.
    refused: HashMap<String, Instant>,
    /// The same for an EXPAND's details, by their template: they answer by
    /// item, so an item read says nothing of the next one. A token that has
    /// run out ends these notes.
    items_refused: HashMap<String, Instant>,
}

impl TokenCache {
    fn bearer(&mut self) -> Result<String, String> {
        if let Some((token, _)) = self.cached.as_ref().filter(|(_, deadline)| Instant::now() < *deadline) {
            return Ok(token.clone());
        }
        // not for a token drawn for a 401: two templates would draw in turn
        if self.cached.is_some() {
            self.items_refused.clear();
        }
        let agent = poll_agent(&self.config)?;
        let (token, life) = client_credentials::token(&agent, &self.holder, &self.token_url, &self.client_id, &self.client_secret, &self.scope)?;
        self.cached = Some((token.clone(), Instant::now() + life));
        Ok(token)
    }

    fn refusals(&mut self, item: bool) -> &mut HashMap<String, Instant> {
        if item { &mut self.items_refused } else { &mut self.refused }
    }
}

/// GET with the cached bearer. On a 401, one retry with another token, as a
/// revoked one must be replaced, unless `route` refused one fetched for it
/// less than [`REFUSED_FOR`] ago: one token per route and per turn would
/// hammer the token endpoint, each one more value for the masks. A route that
/// answers otherwise is taken for refused no more. An `item`'s detail answers
/// for its item alone: an item read does not end the note of its route, and a
/// token revoked meanwhile is replaced at the next list.
fn authed_get(tc: &mut TokenCache, url: &str, route: &str, item: bool) -> Result<(u16, Vec<u8>), String> {
    let bound = tc.bound;
    let agent = poll_agent(&tc.config)?;
    let get = |tok: &str| http_request_within(&agent, "GET", url, &[("Authorization".to_string(), format!("Bearer {tok}"))], None, bound);
    let answer = get(&tc.bearer()?)?;
    if answer.0 != 401 {
        if !item {
            tc.refused.remove(route);
        }
        return Ok(answer);
    }
    if tc.refusals(item).get(route).is_some_and(|until| Instant::now() < *until) {
        return Ok(answer);
    }
    tc.cached = None;
    let answer = get(&tc.bearer()?)?;
    if answer.0 == 401 {
        tc.refusals(item).insert(route.to_string(), Instant::now() + REFUSED_FOR);
    }
    Ok(answer)
}

/// `{key}` placeholder substitution for EXPAND detail templates.
fn fill_template(template: &str, key: &str, value: &str) -> String {
    template.replace(&format!("{{{key}}}"), value)
}

/// An EXPAND item's id as its detail's path takes it: a text, or a number.
fn id_text(id: Option<&Value>) -> Option<String> {
    match id? {
        Value::String(text) => Some(text.clone()),
        Value::Number(number) => Some(number.to_string()),
        _ => None,
    }
}

/// The detail of one item of a list, or why it has none.
/// How many details in a row may get no answer before their page is given up:
/// each one takes its time limit, and the turn waits.
const SILENT_DETAILS: u32 = 3;

/// Why an item has no detail.
enum NoDetail {
    /// The request got no answer: a time limit, a connection that fails.
    Silent(String),
    Other(String),
}

/// The detail of one item of a list page.
fn detail_of(tc: &mut TokenCache, spec: &Expand, base: &str, page: &str, item: &Value) -> Result<Value, NoDetail> {
    use NoDetail::{Other, Silent};
    let id = id_text(item.get(&spec.key)).ok_or_else(|| Other(format!("an item with no id under \"{}\"", spec.key)))?;
    // a detail that is the item's field alone is its link, followed on the
    // list page's origin only; an id in a path is one segment of it
    let url = if spec.detail == format!("{{{}}}", spec.key) {
        link_url(base, page, &id, "its detail").map_err(Other)?
    } else {
        let segment = path_segment(&id).ok_or_else(|| Other("an id that names no segment of a path".to_string()))?;
        join_url(base, &fill_template(&spec.detail, &spec.key, &segment))
    };
    let bound = tc.bound;
    // an answer past the bound is an answer
    let silent = |why: String| if why == over(bound) { Other(why) } else { Silent(why) };
    match authed_get(tc, &url, &spec.detail, true).map_err(silent)? {
        (code, body) if (200..300).contains(&code) => answered_json(&url, &body).map(|(_, detail)| detail).map_err(Other),
        (code, body) => Err(Other(refused(code, &url, &body, 200, &[]))),
    }
}

/// Give each item of `items` its detail, `null` where there is none. What is
/// missing is said once for the page; None when nothing is. No other detail is
/// asked for once the page, `size` bytes before them, is over `most`: the bus
/// refuses it. Err when [`SILENT_DETAILS`] in a row got no answer: the page is
/// not published.
fn expand(
    ctx: &Ctx,
    tc: &mut TokenCache,
    spec: &Expand,
    base: &str,
    page: &str,
    items: &mut [Value],
    mut size: usize,
    most: usize,
) -> Result<Option<String>, String> {
    let (mut missing, mut had, mut silent, mut last) = (0, 0, 0, String::new());
    let of = items.len();
    for item in items {
        if !ctx.alive() || size > most {
            break;
        }
        // a bare id (CrowdStrike queries → [ids]) becomes {key: id}, so that
        // detail + as land on it
        if item.is_string() || item.is_number() {
            let mut o = serde_json::Map::new();
            o.insert(spec.key.clone(), item.take());
            *item = Value::Object(o);
        }
        let detail = match detail_of(tc, spec, base, page, item) {
            Ok(detail) => {
                had += 1;
                silent = 0;
                detail
            }
            Err(why) => {
                missing += 1;
                (silent, last) = match why {
                    NoDetail::Silent(why) => (silent + 1, why),
                    NoDetail::Other(why) => (0, why),
                };
                if silent == SILENT_DETAILS {
                    return Err(format!(
                        "{}: {SILENT_DETAILS} details in a row got no answer, {} of {of} details are missing, the last one: {last}",
                        spec.name,
                        of - had
                    ));
                }
                Value::Null
            }
        };
        size += serde_json::to_vec(&detail).map_or(0, |bytes| bytes.len());
        if let Some(o) = item.as_object_mut() {
            o.insert(spec.as_field.clone(), detail);
        }
    }
    Ok((missing > 0).then(|| format!("{}: {missing} of {of} details are missing, the last one: {last}", spec.name)))
}

/// What one turn asks: an endpoint, or the list of an EXPAND.
struct Route<'a> {
    /// The path asked for, under BASE_URL.
    path: &'a str,
    /// How a page and its failures name it: without its query, where a
    /// credential may ride (an Azure Functions `code`).
    name: String,
    expand: Option<&'a Expand>,
}

/// Everything a route's pages are read and published with.
struct Walk<'a> {
    ctx: &'a Ctx,
    js: &'a bus::JetStream,
    subject: String,
    base: String,
    next_field: String,
    max_pages: u64,
}

/// The turn in hand. It is kept in memory: after a restart the turn begins
/// with all the routes.
#[derive(Default)]
struct InHand {
    due: u64,
    stands: Vec<Stand>,
}

/// The pages of a route that a turn has read.
#[derive(Clone, Default)]
struct Read {
    pages: u64,
    /// The digest of the last answer of each address.
    last: HashMap<String, u64>,
}

fn digest(answer: &[u8]) -> u64 {
    let mut hasher = DefaultHasher::new();
    hasher.write(answer);
    hasher.finish()
}

/// Where a route stands in the turn in hand.
#[derive(Clone)]
enum Stand {
    Unbegun,
    /// The page at `url` could not be read; `read` are those before it, and
    /// `left` is why something of them was left out.
    Unread { url: String, read: Read, left: Option<String> },
    /// No try of this turn reads it again.
    Through,
}

impl Walk<'_> {
    /// Take the turn of `due`, or take it again: a route that is through is
    /// not asked again, and one with a page that could not be read goes on
    /// there. None: the unit is to stop. True: each route is through.
    fn turn(&self, tc: &mut TokenCache, routes: &[Route], hand: &mut InHand, due: u64) -> Option<bool> {
        if hand.due != due || hand.stands.len() != routes.len() {
            *hand = InHand { due, stands: vec![Stand::Unbegun; routes.len()] };
        }
        for (route, stand) in routes.iter().zip(&mut hand.stands) {
            if !matches!(stand, Stand::Through) {
                *stand = self.route(tc, route, stand)?;
            }
        }
        Some(hand.stands.iter().all(|stand| matches!(stand, Stand::Through)))
    }

    /// A try of the turn of `due`: a token first, then its routes. A broken
    /// token configuration never comes back on its own, so a token that does
    /// not come ends the run, which is supervised. A turn that is in hand is
    /// not ended so: another run would publish its pages again.
    fn attempt(&self, tc: &mut TokenCache, routes: &[Route], hand: &mut InHand, due: u64) -> Result<Option<bool>, String> {
        if let Err(e) = tc.bearer() {
            self.ctx.failed(&self.subject, e.clone());
            if hand.due != due {
                return Err(e);
            }
            eprintln!("[{}] {e}", self.ctx.name);
            return Ok(Some(false));
        }
        Ok(self.turn(tc, routes, hand, due))
    }

    /// Say a failure of the unit: `left` keeps it as what the turn leaves out.
    fn leave(&self, left: &mut Option<String>, why: String) {
        eprintln!("[{}] {why}", self.ctx.name);
        self.ctx.failed(&self.subject, why.clone());
        *left = Some(why);
    }

    /// Read a route's pages from where it stands and publish each. What a turn
    /// of it leaves out is a trouble of the unit until a turn of it leaves
    /// nothing out. None when the unit is to stop before the route is done.
    fn route(&self, tc: &mut TokenCache, route: &Route, from: &Stand) -> Option<Stand> {
        let (url, read, mut left) = match from {
            Stand::Unread { url, read, left } => (url.clone(), read.clone(), left.clone()),
            _ => (join_url(&self.base, route.path), Read::default(), None),
        };
        let stand = self.pages(tc, route, url, read, &mut left)?;
        // two routes may have one name: paths that differ in their query
        let key = format!("route {} {}", route.name, route.path);
        self.ctx.host.trouble(&self.ctx.name, &key, left.as_deref());
        Some(stand)
    }

    /// [`Walk::route`], `left` being given why something was left out.
    fn pages(
        &self,
        tc: &mut TokenCache,
        route: &Route,
        mut url: String,
        mut read: Read,
        left: &mut Option<String>,
    ) -> Option<Stand> {
        let skipped = if route.expand.is_some() { "expand skipped this tick" } else { "endpoint skipped this tick" };
        loop {
            if !self.ctx.alive() {
                return None;
            }
            let answer = match authed_get(tc, &url, route.path, false) {
                Ok((code, body)) if (200..300).contains(&code) => {
                    answered_json(&url, &body).map(|(text, page)| (text.to_vec(), page))
                }
                Ok((code, body)) => Err(refused(code, &url, &body, 200, &[])),
                Err(e) => Err(e),
            };
            let (text, mut page) = match answer {
                Ok(answer) => answer,
                Err(e) => {
                    let before = left.clone();
                    self.leave(left, format!("{}: {e} — {skipped}", route.name));
                    return Some(Stand::Unread { url, read, left: before });
                }
            };
            // a link that leads back would be followed to MAX_PAGES; an API may
            // give each of its pages under one address too, and they differ
            let digest = digest(&text);
            if read.last.get(&url) == Some(&digest) {
                let pages = read.pages;
                let why = format!("the next page named by page {pages} is one that this turn has read, and is not published again");
                self.leave(left, format!("{}: {why}", route.name));
                return Some(Stand::Through);
            }
            if let Some(spec) = route.expand {
                let size = serde_json::to_vec(&page).map_or(0, |bytes| bytes.len());
                if let Some(items) = page.get_mut(&spec.list_field).and_then(|v| v.as_array_mut()) {
                    let expanded = expand(self.ctx, tc, spec, &self.base, &url, items, size, self.js.max_payload());
                    // a page cut short by a stop is not published
                    if !self.ctx.alive() {
                        return None;
                    }
                    match expanded {
                        Ok(Some(missing)) => self.leave(left, missing),
                        Ok(None) => {}
                        Err(why) => {
                            let before = left.clone();
                            self.leave(left, format!("{why} — {skipped}"));
                            return Some(Stand::Unread { url, read, left: before });
                        }
                    }
                } else {
                    let (list, field) = (path_shown(route.path), &spec.list_field);
                    let why = format!("the answer of {list} has no list in \"{field}\": no detail was asked for");
                    self.leave(left, format!("{}: {why}", route.name));
                }
            }
            let next = next_url(&self.base, &url, &page, &self.next_field);
            // a page that was given its details is written anew, any other one
            // goes as the API wrote it
            let made = route.expand.map(|_| serde_json::to_vec(&page).unwrap_or_default());
            let bytes = enveloped(&route.name, made.as_deref().unwrap_or(&text));
            match publish_page(self.ctx, self.js, &self.subject, &route.name, &bytes) {
                Through::Stored(_) => {}
                Through::Refused(why) => *left = Some(why),
                Through::Stopped(_) => return None,
            }
            read.pages += 1;
            read.last.insert(url.clone(), digest);
            match next {
                Ok(Some(_)) if read.pages >= self.max_pages => {
                    self.leave(left, format!("{}: MAX_PAGES ({}) reached, a next page is not read", route.name, self.max_pages));
                    return Some(Stand::Through);
                }
                Ok(Some(next)) => url = next,
                Ok(None) => return Some(Stand::Through),
                Err(e) => {
                    self.leave(left, format!("{}: {e} — {skipped}", route.name));
                    return Some(Stand::Through);
                }
            }
        }
    }
}

/// A client-side $expand: list endpoint + per-item detail endpoint, joined by
/// the driver into ONE envelope per page — so flows stay stateless (no
/// cross-message correlation) exactly as with a server-side $expand.
struct Expand {
    name: String,
    list: String,
    detail: String,
    key: String,
    as_field: String,
    /// The array field in the list response (default "value" à la Graph;
    /// "resources" for CrowdStrike, "data" for many others).
    list_field: String,
}

/// `ENDPOINTS` and `EXPAND`, of which one is needed.
fn asked(config: &Config) -> Result<(Vec<String>, Vec<Expand>), String> {
    let endpoints = config.texts("ENDPOINTS").unwrap_or_default();
    let expands = parse_expands(config)?;
    if endpoints.is_empty() && expands.is_empty() {
        return Err("ENDPOINTS or EXPAND required".into());
    }
    Ok((endpoints, expands))
}

pub(super) const RULES: &[Rule] = &[
    Rule { reads: &["ENDPOINTS", "EXPAND"], of: |config| asked(config).map(drop) },
    Rule {
        reads: &["TOKEN_URL", "BASE_URL", "CA", "CLIENT_CERT", "CLIENT_KEY"],
        of: |config| trust::refused_of(config, &[&config.need("TOKEN_URL")?, &config.need("BASE_URL")?]),
    },
];

fn parse_expands(cfg: &Config) -> Result<Vec<Expand>, String> {
    let Some(raw) = cfg.value("EXPAND") else { return Ok(Vec::new()) };
    let entries = raw
        .as_array()
        .cloned()
        .ok_or("EXPAND must be a list of {name, list, detail, key, as} docs")?;
    let mut out = Vec::new();
    for e in &entries {
        let field = |k: &str| e.get(k).and_then(|v| v.as_str()).map(|s| s.to_string());
        match (field("name"), field("list"), field("detail"), field("key"), field("as")) {
            (Some(name), Some(list), Some(detail), Some(key), Some(as_field)) => out.push(Expand {
                name,
                list,
                detail,
                key,
                as_field,
                list_field: field("list_field").unwrap_or_else(|| "value".into()),
            }),
            _ => return Err("every EXPAND entry needs name, list, detail, key and as".into()),
        }
    }
    Ok(out)
}

static OAUTH_POLL: &[Setting] = &[
    trust::CA,
    trust::CLIENT_CERT,
    trust::CLIENT_KEY,
    needed("TOKEN_URL", "where the token is asked"),
    needed("CLIENT_ID", "who asks for it"),
    needed("CLIENT_SECRET", "its secret, given with secret()"),
    text("SCOPE", "the scope asked for; left out of the request when unset"),
    needed("BASE_URL", "what the endpoints are under"),
    setting("ENDPOINTS", Kind::Texts, "the paths it GETs; ENDPOINTS, EXPAND or both"),
    setting(
        "EXPAND",
        Kind::Any,
        "[{name, list, detail, key, as, list_field?}]: each item of the list answer's array (list_field, \
         \"value\" when unset) is given the answer of its detail call, {key} filled in the detail path",
    ),
    setting(
        "NEXT_LINK_FIELD",
        Kind::Text { default: Some("@odata.nextLink") },
        "the field that links to the next page, or the way to it through the answer, as in paging.next",
    ),
    whole("MAX_PAGES", 1, 1_000_000, 10, "the most pages of one endpoint in a turn"),
    needed("SUBJECT", "where it publishes each page"),
    schedule::interval("the seconds between two turns (300 when unset); not with CRON"),
    schedule::CRON,
    schedule::TIMEZONE,
];

impl Driver for OAuthPoll {
    fn kind(&self) -> &'static str {
        "source:poll"
    }
    fn about(&self) -> &'static str {
        "OAuth2 client-credentials REST poller: takes a token, GETs each of ENDPOINTS with it, follows the next pages of the same scheme, host and port, and publishes one {endpoint, fetched_at, body} message a page. The schedule is kept on the bus; what a turn leaves out is a failure that is shown."
    }
    fn settings(&self) -> &'static [Setting] {
        OAUTH_POLL
    }
    fn probe(&self, ctx: &Ctx) -> Result<String, String> {
        let token_url = ctx.config.need("TOKEN_URL")?;
        let client_id = ctx.config.need("CLIENT_ID")?;
        let client_secret = ctx.config.need("CLIENT_SECRET")?;
        let scope = ctx.config.str("SCOPE").unwrap_or_default(); // optional (CrowdStrike: none)
        let base = ctx.config.need("BASE_URL")?;
        let ep = ctx
            .config
            .texts("ENDPOINTS")
            .and_then(|a| a.into_iter().next())
            .or_else(|| {
                parse_expands(&ctx.config).ok().and_then(|ex| ex.first().map(|s| s.list.clone()))
            })
            .ok_or("ENDPOINTS or EXPAND required")?;
        // a holder of its own, so that a test never lets go of the token the
        // running connector still sends
        trust::refused_of(&ctx.config, &[&token_url, &base])?;
        let agent = probe_agent(&ctx.config)?;
        let (tok, _) = client_credentials::token(&agent, &format!("{}:test", ctx.name), &token_url, &client_id, &client_secret, &scope)
            .map_err(|e| humanize(&e))?;
        let url = join_url(&base, &ep);
        let headers = [("Authorization".to_string(), format!("Bearer {tok}"))];
        match http_request_within(&agent, "GET", &url, &headers, None, ANSWER_MAX) {
            Ok((code, body)) if (200..300).contains(&code) => {
                let page = serde_json::from_slice::<Value>(&body).ok();
                // the next page is looked for as a turn looks for it: a wrong
                // name is seen before the first one
                let next = match &page {
                    Some(page) => {
                        let field = ctx.config.need("NEXT_LINK_FIELD")?;
                        match next_url(&base, &url, page, &field) {
                            Ok(Some(_)) => format!(", its next page is named in \"{field}\""),
                            Ok(None) => format!(", no next page in \"{field}\""),
                            Err(e) => return Err(format!("token OK, but GET {}: {e}", path_shown(&ep))),
                        }
                    }
                    None => String::new(),
                };
                Ok(match page.as_ref().and_then(|v| v["value"].as_array()) {
                    Some(items) => format!("token OK · GET {} OK ({} items){next}", path_shown(&ep), items.len()),
                    None => format!("token OK · GET {} OK ({} bytes){next}", path_shown(&ep), body.len()),
                })
            }
            Ok((code, _)) => Err(humanize(&format!(
                "token OK, but GET {} answered HTTP {code} (missing permission / admin consent?)",
                path_shown(&ep)
            ))),
            Err(e) => Err(humanize(&format!("GET {}: {e}", path_shown(&ep)))),
        }
    }
    fn run(&self, ctx: &Ctx) -> Result<(), String> {
        let token_url = ctx.config.need("TOKEN_URL")?;
        let client_id = ctx.config.need("CLIENT_ID")?;
        let client_secret = ctx.config.need("CLIENT_SECRET")?;
        let scope = ctx.config.str("SCOPE").unwrap_or_default(); // optional: omitted from the token form when empty
        let base = ctx.config.need("BASE_URL")?;
        let (endpoints, expands) = asked(&ctx.config)?;
        trust::refused_of(&ctx.config, &[&token_url, &base])?;
        poll_starts(&ctx.config)?;
        let subject = ctx.subject(&ctx.config.need("SUBJECT")?)?;
        let beat = schedule::beat(ctx, 300, Missed::Once)?;
        let max_pages = ctx.config.whole("MAX_PAGES")?;
        let next_field = ctx.config.need("NEXT_LINK_FIELD")?;
        let js = ctx.jetstream()?;
        let mut tc = TokenCache {
            config: ctx.config.clone(),
            holder: ctx.name.clone(),
            token_url,
            client_id,
            client_secret,
            scope,
            bound: ANSWER_MAX.max(js.max_payload() as u64),
            cached: None,
            refused: HashMap::new(),
            items_refused: HashMap::new(),
        };
        let mut routes: Vec<Route> =
            endpoints.iter().map(|ep| Route { path: ep, name: path_shown(ep).into_owned(), expand: None }).collect();
        // client-side $expand: list page fetched, every item enriched with its
        // detail call, ONE envelope per page — flows stay stateless
        routes.extend(expands.iter().map(|spec| Route { path: &spec.list, name: spec.name.clone(), expand: Some(spec) }));
        let words = beat.words();
        let mut schedule = Schedule::open(ctx, &js, beat, First::AtOnce);
        eprintln!(
            "[{}] oauth-poll {} endpoint(s) + {} expand(s) on {} {words} -> {subject}{}",
            ctx.name,
            endpoints.len(),
            expands.len(),
            host_of(&base),
            schedule.ahead()
        );
        let walk = Walk { ctx, js: &js, subject, base, next_field, max_pages };
        let mut hand = InHand::default();
        while let Some(due) = schedule.wait() {
            let Some(through) = walk.attempt(&mut tc, &routes, &mut hand, due)? else { break };
            if through {
                schedule.done(due);
            } else {
                schedule.polled(due, None);
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::connectors::drivers::file_poll::tests::{ctx, Hops, Server};
    use serde_json::json;
    use serde_json::Map;
    use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
    use std::sync::{Arc, Mutex};
    use std::thread;

    /// A token endpoint that numbers its tokens, `prefix` first, and an API
    /// that answers what `api` says to each path and token: the base URL, and
    /// how many tokens were fetched.
    fn token_server(prefix: &'static str, api: fn(&str, &str) -> u16) -> (String, Arc<AtomicU32>) {
        use std::io::{BufRead as _, BufReader, Read as _, Write as _};
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let fetched = Arc::new(AtomicU32::new(0));
        let count = Arc::clone(&fetched);
        thread::spawn(move || {
            for stream in listener.incoming() {
                let Ok(mut stream) = stream else { return };
                let Ok(read) = stream.try_clone() else { return };
                let mut reader = BufReader::new(read);
                let (mut first, mut length, mut bearer) = (String::new(), 0, String::new());
                let _ = reader.read_line(&mut first);
                loop {
                    let mut line = String::new();
                    if reader.read_line(&mut line).unwrap_or(0) == 0 || line == "\r\n" {
                        break;
                    }
                    let lower = line.to_ascii_lowercase();
                    if let Some(n) = lower.strip_prefix("content-length:") {
                        length = n.trim().parse().unwrap_or(0);
                    }
                    if lower.starts_with("authorization:") {
                        bearer = line.trim_end().rsplit(' ').next().unwrap_or_default().to_string();
                    }
                }
                let _ = reader.read_exact(&mut vec![0; length]);
                let (code, answer) = if first.starts_with("POST") {
                    let n = count.fetch_add(1, Ordering::SeqCst) + 1;
                    (200, format!(r#"{{"access_token":"{prefix}{n:04}","expires_in":3600}}"#))
                } else {
                    (api(first.split(' ').nth(1).unwrap_or_default(), &bearer), "{}".to_string())
                };
                let head = format!("HTTP/1.1 {code} X\r\nContent-Length: {}\r\nConnection: close\r\n\r\n", answer.len());
                let _ = stream.write_all(format!("{head}{answer}").as_bytes());
            }
        });
        (base, fetched)
    }

    /// An API that answers what `api` says to each path, and gives a token to
    /// who asks for one unless `api` says otherwise: the base URL, and the
    /// paths that were asked with a GET.
    fn served(api: impl Fn(&str, &str) -> Option<(u16, String)> + Send + 'static) -> (String, Arc<Mutex<Vec<String>>>) {
        use std::io::{BufRead as _, BufReader, Read as _, Write as _};
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let asked = Arc::new(Mutex::new(Vec::new()));
        let (seen, here) = (Arc::clone(&asked), base.clone());
        thread::spawn(move || {
            for stream in listener.incoming() {
                let Ok(mut stream) = stream else { return };
                let Ok(read) = stream.try_clone() else { return };
                let mut reader = BufReader::new(read);
                let (mut first, mut length) = (String::new(), 0);
                let _ = reader.read_line(&mut first);
                loop {
                    let mut line = String::new();
                    if reader.read_line(&mut line).unwrap_or(0) == 0 || line == "\r\n" {
                        break;
                    }
                    if let Some(n) = line.to_ascii_lowercase().strip_prefix("content-length:") {
                        length = n.trim().parse().unwrap_or(0);
                    }
                }
                let _ = reader.read_exact(&mut vec![0; length]);
                let path = first.split(' ').nth(1).unwrap_or_default().to_string();
                let post = first.starts_with("POST");
                if !post {
                    seen.lock().unwrap().push(path.clone());
                }
                let token = || (200, r#"{"access_token":"Rt7-oauth-served","expires_in":3600}"#.to_string());
                let (code, answer) = api(&path, &here).unwrap_or_else(|| if post { token() } else { (404, "{}".to_string()) });
                // 0: the connection is closed with no answer
                if code == 0 {
                    continue;
                }
                let head = format!("HTTP/1.1 {code} X\r\nContent-Length: {}\r\nConnection: close\r\n\r\n", answer.len());
                let _ = stream.write_all(format!("{head}{answer}").as_bytes());
            }
        });
        (base, asked)
    }

    /// The manifest of a unit that polls `base`, with `more` settings.
    fn manifest(base: &str, more: Value) -> Config {
        let mut given = json!({"TOKEN_URL": format!("{base}/token"), "CLIENT_ID": "c", "CLIENT_SECRET": "s", "BASE_URL": base, "SUBJECT": "in"});
        given.as_object_mut().unwrap().extend(more.as_object().unwrap().clone());
        let table = crate::connectors::driver_for("oauth-poll").unwrap().settings();
        vejas_connector::settings::read("oauth-poll", table, given.as_object().unwrap().clone(), &Default::default()).unwrap()
    }

    fn cache(holder: &str, base: &str) -> TokenCache {
        TokenCache {
            config: Default::default(),
            holder: holder.into(),
            token_url: format!("{base}/token"),
            client_id: "c".into(),
            client_secret: "s".into(),
            scope: String::new(),
            bound: ANSWER_MAX,
            cached: None,
            refused: HashMap::new(),
            items_refused: HashMap::new(),
        }
    }

    /// A unit on `server` that reads `routes` of `base` in one turn: how many
    /// messages it published, and what it told its host.
    fn one_turn(server: &Server, base: &str, next_field: &str, routes: &[Route]) -> (u64, Vec<String>) {
        let hops = Arc::new(Hops::default());
        let ctx = ctx(&server.url, manifest(base, json!({})), Arc::clone(&hops));
        let js = ctx.jetstream().unwrap();
        let walk = Walk { ctx: &ctx, js: &js, subject: "vx.in".into(), base: base.into(), next_field: next_field.into(), max_pages: 10 };
        let before = server.js.stream_state("VEJAS").unwrap().messages;
        let (mut tc, mut hand) = (cache("test:oauth-one-turn", base), InHand::default());
        // the turn, and again for what a first try could not read
        if !walk.turn(&mut tc, routes, &mut hand, 100).unwrap() {
            walk.turn(&mut tc, routes, &mut hand, 100).unwrap();
        }
        (server.js.stream_state("VEJAS").unwrap().messages - before, hops.errors())
    }

    fn route(path: &str) -> Route<'_> {
        Route { path, name: path.to_string(), expand: None }
    }

    #[test]
    fn the_test_of_the_connector_says_where_the_next_page_is_named() {
        let (base, _) = served(|path, _| match path {
            "/orders" => Some((200, r#"{"value":[1],"paging":{"next":"/p2"}}"#.to_string())),
            "/wrong" => Some((200, r#"{"next":{"href":"/p2"}}"#.to_string())),
            _ => None,
        });
        let probe = |path: &str, field: &str| {
            let config = manifest(&base, json!({"ENDPOINTS": [path], "NEXT_LINK_FIELD": field}));
            OAuthPoll.probe(&ctx("nats://127.0.0.1:1", config, Arc::new(Hops::default())))
        };
        assert_eq!(probe("/orders", "paging.next").unwrap(), "token OK · GET /orders OK (1 items), its next page is named in \"paging.next\"");
        assert_eq!(probe("/orders", "@odata.nextLink").unwrap(), "token OK · GET /orders OK (1 items), no next page in \"@odata.nextLink\"");
        let refused = probe("/wrong", "next").unwrap_err();
        assert!(refused.contains("and a link is a text: name the field inside it, as in next.href"), "{refused}");
    }

    #[test]
    #[ignore = "starts a nats-server"]
    fn a_next_page_is_found_inside_the_answer() {
        let server = Server::start();
        let (base, asked) = served(|path, _| match path {
            "/orders" => Some((200, r#"{"paging":{"next":"/p2"}}"#.to_string())),
            "/p2" => Some((200, r#"{"paging":{"next":{"href":"/p3"}}}"#.to_string())),
            _ => None,
        });
        let (published, errors) = one_turn(&server, &base, "paging.next", &[route("/orders")]);
        assert_eq!(std::mem::take(&mut *asked.lock().unwrap()), ["/orders", "/p2"]);
        assert_eq!(published, 2, "the pages before it are published");
        assert_eq!(
            errors,
            ["/orders: the next page is {\"href\":\"/p3\"} in \"paging.next\", and a link is a text: name the field inside it, as in paging.next.href — endpoint skipped this tick"]
        );
    }

    #[test]
    #[ignore = "starts a nats-server"]
    fn a_route_ends_at_a_page_that_the_turn_has_read() {
        let server = Server::start();
        let (tries, told) = (AtomicU32::new(0), AtomicU32::new(0));
        let (base, asked) = served(move |path, here| {
            let next = |page: &str| Some((200, format!(r#"{{"next":"{here}{page}"}}"#)));
            match path {
                // each answer of this address is the next page, the third the last
                "/cursor" => match told.fetch_add(1, Ordering::SeqCst) {
                    2 => Some((200, r#"{"n":2}"#.to_string())),
                    n => Some((200, format!(r#"{{"n":{n},"next":"{here}/cursor"}}"#))),
                },
                // the page before the one that a second try reads is kept too
                "/x" => next("/y"),
                "/y" if tries.fetch_add(1, Ordering::SeqCst) == 0 => Some((500, "{}".to_string())),
                "/y" => next("/x"),
                "/self" => next("/self"),
                "/a" => next("/b"),
                "/b" => next("/a"),
                _ => None,
            }
        });
        let said = |path: &str, page: u32| {
            format!("{path}: the next page named by page {page} is one that this turn has read, and is not published again")
        };
        let (published, errors) = one_turn(&server, &base, "next", &[route("/self"), route("/a")]);
        assert_eq!(std::mem::take(&mut *asked.lock().unwrap()), ["/self", "/self", "/a", "/b", "/a"]);
        assert_eq!(published, 3);
        assert_eq!(errors, [said("/self", 1), said("/a", 2)]);
        let (published, errors) = one_turn(&server, &base, "next", &[route("/x")]);
        assert_eq!(std::mem::take(&mut *asked.lock().unwrap()), ["/x", "/y", "/y", "/x"]);
        assert_eq!((published, errors.last()), (2, Some(&said("/x", 2))));
        // pages under one address are read, each once
        let (published, errors) = one_turn(&server, &base, "next", &[route("/cursor")]);
        assert_eq!(std::mem::take(&mut *asked.lock().unwrap()), ["/cursor"; 3]);
        assert_eq!((published, errors), (3, Vec::new()));
    }

    #[test]
    #[ignore = "starts a nats-server"]
    fn a_turn_in_hand_outlives_a_token_that_does_not_come() {
        let server = Server::start();
        let (down, tries) = (Arc::new(AtomicBool::new(false)), AtomicU32::new(0));
        let off = Arc::clone(&down);
        let (base, asked) = served(move |path, _| match path {
            "/token" => off.load(Ordering::SeqCst).then(|| (503, "{}".to_string())),
            "/b" if tries.fetch_add(1, Ordering::SeqCst) == 0 => Some((500, "{}".to_string())),
            _ => Some((200, "{}".to_string())),
        });
        let hops = Arc::new(Hops::default());
        let ctx = ctx(&server.url, manifest(&base, json!({})), Arc::clone(&hops));
        let js = ctx.jetstream().unwrap();
        let walk = Walk { ctx: &ctx, js: &js, subject: "vx.in".into(), base: base.clone(), next_field: "next".into(), max_pages: 10 };
        let routes = [route("/a"), route("/b")];
        let published = || server.js.stream_state("VEJAS").unwrap().messages;
        let (mut tc, mut hand) = (cache("test:oauth-no-token", &base), InHand::default());
        // nothing in hand: the run ends, to be supervised
        down.store(true, Ordering::SeqCst);
        assert!(walk.attempt(&mut tc, &routes, &mut hand, 100).is_err());
        down.store(false, Ordering::SeqCst);
        assert_eq!(walk.attempt(&mut tc, &routes, &mut hand, 100), Ok(Some(false)));
        assert_eq!(published(), 1);
        // the token runs out between two tries, and no other comes
        down.store(true, Ordering::SeqCst);
        tc.cached = None;
        assert_eq!(walk.attempt(&mut tc, &routes, &mut hand, 100), Ok(Some(false)));
        assert!(hops.errors().last().unwrap().contains("503"), "{:?}", hops.errors());
        down.store(false, Ordering::SeqCst);
        asked.lock().unwrap().clear();
        assert_eq!(walk.attempt(&mut tc, &routes, &mut hand, 100), Ok(Some(true)));
        assert_eq!(std::mem::take(&mut *asked.lock().unwrap()), ["/b"]);
        assert_eq!(published(), 2);
        // a turn that has published nothing yet holds nothing
        down.store(true, Ordering::SeqCst);
        tc.cached = None;
        assert!(walk.attempt(&mut tc, &routes, &mut hand, 200).is_err());
    }

    fn expands(name: &str) -> Expand {
        Expand {
            name: name.into(),
            list: format!("/{name}"),
            detail: format!("/{name}/{{id}}"),
            key: "id".into(),
            as_field: "detail".into(),
            list_field: "value".into(),
        }
    }

    fn expanded(spec: &Expand) -> Route<'_> {
        Route { path: &spec.list, name: spec.name.clone(), expand: Some(spec) }
    }

    #[test]
    #[ignore = "starts a nats-server"]
    fn details_that_get_no_answer_end_the_page() {
        let server = Server::start();
        let (base, asked) = served(|path, _| match path {
            "/token" => None,
            "/some" | "/none" | "/failing" => Some((200, r#"{"value":[1,2,3,4,5,6]}"#.to_string())),
            "/some/3" | "/some/6" => Some((200, "{}".to_string())),
            p if p.starts_with("/failing/") => Some((500, "{}".to_string())),
            _ => Some((0, String::new())),
        });
        let taken = || std::mem::take(&mut *asked.lock().unwrap()).len();
        // one that answers, or a status, ends the row
        let (some, failing, none) = (expands("some"), expands("failing"), expands("none"));
        let (published, errors) = one_turn(&server, &base, "next", &[expanded(&some), expanded(&failing)]);
        assert_eq!((published, taken()), (2, 14));
        assert!(errors[0].starts_with("some: 4 of 6 details are missing, the last one: http: "), "{errors:?}");
        // three in a row: the page is not published, and is asked again
        let (published, errors) = one_turn(&server, &base, "next", &[expanded(&none)]);
        assert_eq!((published, taken()), (0, 8));
        let said = "none: 3 details in a row got no answer, 6 of 6 details are missing, the last one: http: ";
        assert!(errors.len() == 2 && errors[1].starts_with(said) && errors[1].ends_with(" — expand skipped this tick"), "{errors:?}");
    }

    #[test]
    #[ignore = "starts a nats-server"]
    fn details_are_asked_while_their_page_fits_the_bus() {
        let server = Server::start();
        let (base, asked) = served(|path, _| match path {
            "/token" => None,
            "/big" => Some((200, r#"{"value":[1,2,3,4,5,6,7,8]}"#.to_string())),
            _ => Some((200, format!(r#""{}""#, "x".repeat(20_000)))),
        });
        let big = expands("big");
        let (published, errors) = one_turn(&server, &base, "next", &[expanded(&big)]);
        // the server of the test takes 64 KiB: the fourth detail is too much
        assert_eq!((published, asked.lock().unwrap().len()), (0, 5), "{errors:?}");
        assert!(errors.len() == 1 && errors[0].contains("more than the bus takes"), "{errors:?}");
    }

    #[test]
    #[ignore = "starts a nats-server"]
    fn an_expand_whose_list_is_not_there_is_said() {
        let server = Server::start();
        let (base, asked) = served(|path, _| match path {
            "/orders" => Some((200, r#"{"data":[1,2]}"#.to_string())),
            "/other" => Some((200, r#"{"value":"busy"}"#.to_string())),
            _ => None,
        });
        let (orders, other) = (expands("orders"), expands("other"));
        let (published, errors) = one_turn(&server, &base, "next", &[expanded(&orders), expanded(&other)]);
        assert_eq!((published, asked.lock().unwrap().len()), (2, 2));
        let said = |name: &str| format!("{name}: the answer of /{name} has no list in \"value\": no detail was asked for");
        assert_eq!(errors, [said("orders"), said("other")]);
    }

    #[test]
    #[ignore = "starts a nats-server"]
    fn a_page_goes_out_as_the_api_wrote_it() {
        let server = Server::start();
        let body = r#"{"id": 12345678901234567890123, "total": 12345678901234567.89}"#;
        let (base, _) = served(move |path, _| (path == "/orders").then(|| (200, format!("\u{feff}{body}\n"))));
        let (published, errors) = one_turn(&server, &base, "next", &[route("/orders")]);
        assert_eq!((published, errors), (1, vec![]));
        let message = String::from_utf8(server.js.get_message("VEJAS", 1).unwrap().data.to_vec()).unwrap();
        let opening = format!(r#"{{"body":{body},"endpoint":"/orders","fetched_at":""#);
        assert!(message.starts_with(&opening), "{message}");
    }

    #[test]
    fn a_401_draws_another_token_once_a_token() {
        // a route the client may not read: one more token, not one a call
        let (base, fetched) = token_server("Rt7-oauth-loop-", |_, _| 401);
        let mut tc = cache("test:oauth-401-loop", &base);
        for _ in 0..5 {
            assert_eq!(authed_get(&mut tc, &format!("{base}/api"), "/api", false).unwrap().0, 401);
        }
        assert_eq!(fetched.load(Ordering::SeqCst), 2);
        // a token revoked, or past its life: replaced at once
        let (base, fetched) = token_server("Rt7-oauth-revoked-", |_, token| if token.ends_with("-0001") { 401 } else { 200 });
        let mut tc = cache("test:oauth-401-revoked", &base);
        for _ in 0..3 {
            assert_eq!(authed_get(&mut tc, &format!("{base}/api"), "/api", false).unwrap().0, 200);
        }
        assert_eq!(fetched.load(Ordering::SeqCst), 2);
        // a route refused does not keep another from drawing a new token
        let (base, fetched) = token_server("Rt7-oauth-mixed-", |_, token| if token.ends_with("-0002") { 401 } else { 200 });
        let mut tc = cache("test:oauth-401-mixed", &base);
        let refused = |tc: &mut TokenCache| authed_get(tc, &format!("{base}/api"), "/never", false).map(|answer| answer.0);
        tc.refused.insert("/never".into(), Instant::now() + REFUSED_FOR);
        assert_eq!(refused(&mut tc).unwrap(), 200, "token 1 is good");
        assert_eq!(fetched.load(Ordering::SeqCst), 1);
        assert!(tc.refused.is_empty(), "a route that answers otherwise is refused no more");
        tc.cached = None;
        tc.refused.insert("/never".into(), Instant::now() + REFUSED_FOR);
        // token 2 is revoked: /never keeps it, /other replaces it
        assert_eq!(refused(&mut tc).unwrap(), 401);
        assert_eq!(authed_get(&mut tc, &format!("{base}/api"), "/other", false).unwrap().0, 200);
        assert_eq!(fetched.load(Ordering::SeqCst), 3);
        // details answer by item: an item read clears no refusal, and while
        // the token lives no 401 of theirs draws another
        let (base, fetched) = token_server("Rt7-oauth-items-", |path, _| if path.ends_with("/2") || path.ends_with("/4") { 401 } else { 200 });
        let mut tc = cache("test:oauth-401-items", &base);
        for _ in 0..3 {
            for n in 1..=4 {
                let want = if n % 2 == 0 { 401 } else { 200 };
                assert_eq!(authed_get(&mut tc, &format!("{base}/det/{n}"), "/det/{id}", true).unwrap().0, want);
            }
        }
        assert_eq!(fetched.load(Ordering::SeqCst), 2, "the token, and one more for the first 401");
        // another token, as one runs out: their 401 draws one more
        tc.cached.as_mut().unwrap().1 = Instant::now();
        assert_eq!(authed_get(&mut tc, &format!("{base}/det/2"), "/det/{id}", true).unwrap().0, 401);
        assert_eq!(authed_get(&mut tc, &format!("{base}/det/4"), "/det/{id}", true).unwrap().0, 401);
        assert_eq!(fetched.load(Ordering::SeqCst), 4);
    }

    #[test]
    fn a_route_that_refused_a_token_is_given_another_ten_minutes_later() {
        let (base, fetched) = token_server("Rt7-oauth-lapse-", |_, token| if token.ends_with("-0003") { 200 } else { 401 });
        let mut tc = cache("test:oauth-401-lapse", &base);
        let get = |tc: &mut TokenCache| authed_get(tc, &format!("{base}/api"), "/api", false).unwrap().0;
        let before = Instant::now();
        assert_eq!([get(&mut tc), get(&mut tc), get(&mut tc)], [401; 3]);
        assert_eq!(fetched.load(Ordering::SeqCst), 2);
        let until = tc.refused["/api"];
        assert!(until >= before + Duration::from_secs(600) && until <= Instant::now() + Duration::from_secs(600));
        // the ten minutes are over
        tc.refused.insert("/api".into(), Instant::now());
        assert_eq!([get(&mut tc), get(&mut tc)], [200; 2]);
        assert_eq!(fetched.load(Ordering::SeqCst), 3);
    }

    #[test]
    fn two_expands_that_refuse_details_draw_a_token_each() {
        let (base, fetched) = token_server("Rt7-oauth-two-expands-", |_, _| 401);
        let mut tc = cache("test:oauth-401-two-expands", &base);
        for n in 0..4 {
            for route in ["/a/{id}", "/b/{id}"] {
                assert_eq!(authed_get(&mut tc, &format!("{base}/det/{n}"), route, true).unwrap().0, 401);
            }
        }
        assert_eq!(fetched.load(Ordering::SeqCst), 3, "the token, and one more for each");
    }

    /// An API that counts what it is asked: `/retired` is not there, `/p3`,
    /// the third page of `/pages`, fails the first time.
    fn counted() -> (String, Arc<Mutex<Vec<String>>>) {
        use std::io::{BufRead as _, BufReader, Read as _, Write as _};
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let asked = Arc::new(Mutex::new(Vec::new()));
        let (seen, here) = (Arc::clone(&asked), base.clone());
        thread::spawn(move || {
            // how often the third page was asked: the test empties `asked`
            let mut third = 0;
            for stream in listener.incoming() {
                let Ok(mut stream) = stream else { return };
                let Ok(read) = stream.try_clone() else { return };
                let mut reader = BufReader::new(read);
                let (mut first, mut length) = (String::new(), 0);
                let _ = reader.read_line(&mut first);
                loop {
                    let mut line = String::new();
                    if reader.read_line(&mut line).unwrap_or(0) == 0 || line == "\r\n" {
                        break;
                    }
                    if let Some(n) = line.to_ascii_lowercase().strip_prefix("content-length:") {
                        length = n.trim().parse().unwrap_or(0);
                    }
                }
                let _ = reader.read_exact(&mut vec![0; length]);
                let path = first.split(' ').nth(1).unwrap_or_default().to_string();
                let (code, answer) = if first.starts_with("POST") {
                    (200, r#"{"access_token":"Rt7-oauth-counted","expires_in":3600}"#.to_string())
                } else {
                    seen.lock().unwrap().push(path.clone());
                    third += u32::from(path == "/p3");
                    let next = |page: &str| format!(r#"{{"value":[],"@odata.nextLink":"{here}{page}"}}"#);
                    match path.as_str() {
                        "/retired" => (404, "{}".to_string()),
                        "/pages" => (200, next("/p2")),
                        "/p2" => (200, next("/p3")),
                        "/p3" if third == 1 => (500, "{}".to_string()),
                        _ => (200, r#"{"value":[]}"#.to_string()),
                    }
                };
                let head = format!("HTTP/1.1 {code} X\r\nContent-Length: {}\r\nConnection: close\r\n\r\n", answer.len());
                let _ = stream.write_all(format!("{head}{answer}").as_bytes());
            }
        });
        (base, asked)
    }

    #[test]
    #[ignore = "starts a nats-server"]
    fn a_turn_taken_again_reads_only_what_no_try_could_read() {
        let server = Server::start();
        let (base, asked) = counted();
        let given = json!({"TOKEN_URL": format!("{base}/token"), "CLIENT_ID": "c", "CLIENT_SECRET": "s", "BASE_URL": base, "SUBJECT": "in"});
        let table = crate::connectors::driver_for("oauth-poll").unwrap().settings();
        let config = vejas_connector::settings::read("oauth-poll", table, given.as_object().unwrap().clone(), &Default::default()).unwrap();
        let ctx = ctx(&server.url, config.clone(), Arc::new(Hops::default()));
        let js = ctx.jetstream().unwrap();
        let mut tc = TokenCache {
            config,
            holder: "test:oauth-in-hand".into(),
            token_url: format!("{base}/token"),
            client_id: "c".into(),
            client_secret: "s".into(),
            scope: String::new(),
            bound: ANSWER_MAX,
            cached: None,
            refused: HashMap::new(),
            items_refused: HashMap::new(),
        };
        let walk = Walk { ctx: &ctx, js: &js, subject: "vx.in".into(), base: base.clone(), next_field: "@odata.nextLink".into(), max_pages: 10 };
        let routes: Vec<Route> =
            ["/orders", "/retired", "/pages"].iter().map(|path| Route { path, name: path.to_string(), expand: None }).collect();
        let taken = || {
            let all = std::mem::take(&mut *asked.lock().unwrap());
            all.join(" ")
        };
        let mut hand = InHand::default();
        assert_eq!(walk.turn(&mut tc, &routes, &mut hand, 100), Some(false));
        assert_eq!(taken(), "/orders /retired /pages /p2 /p3");
        assert_eq!(server.js.stream_state("VEJAS").unwrap().messages, 3);
        // the same turn: the page that could not be read, and those after it
        assert_eq!(walk.turn(&mut tc, &routes, &mut hand, 100), Some(false));
        assert_eq!(taken(), "/retired /p3");
        assert_eq!(server.js.stream_state("VEJAS").unwrap().messages, 4);
        assert_eq!(walk.turn(&mut tc, &routes, &mut hand, 100), Some(false));
        assert_eq!(taken(), "/retired");
        // another turn begins with all the routes
        assert_eq!(walk.turn(&mut tc, &routes, &mut hand, 200), Some(false));
        assert_eq!(taken(), "/orders /retired /pages /p2 /p3");
        // a turn with nothing unread is through, however many pages were left
        let walk = Walk { max_pages: 1, ..walk };
        let routes = [Route { path: "/pages", name: "/pages".into(), expand: None }];
        assert_eq!(walk.turn(&mut tc, &routes, &mut hand, 300), Some(true));
        assert_eq!(taken(), "/pages");
    }

    #[test]
    fn expand_template_and_config() {
        assert_eq!(
            fill_template("/users/{id}/authentication/methods", "id", "u-42"),
            "/users/u-42/authentication/methods"
        );
        let mut m = Map::new();
        m.insert(
            "EXPAND".into(),
            json!([{"name": "ua", "list": "/users", "detail": "/users/{id}/x", "key": "id", "as": "x"}]),
        );
        let ex = parse_expands(&Config(m)).unwrap();
        assert_eq!(ex.len(), 1);
        assert_eq!(ex[0].name, "ua");
        assert_eq!(ex[0].as_field, "x");
        assert_eq!(ex[0].list_field, "value"); // default à la Graph
        // list_field is configurable (CrowdStrike: "resources")
        let mut cs = Map::new();
        cs.insert("EXPAND".into(), json!([{"name":"d","list":"/q","detail":"/e?ids={id}","key":"id","as":"device","list_field":"resources"}]));
        let cex = parse_expands(&Config(cs)).unwrap();
        assert_eq!(cex[0].list_field, "resources");
        // malformed entries are an error, not a silent drop
        let mut bad = Map::new();
        bad.insert("EXPAND".into(), json!([{"name": "ua", "list": "/users"}]));
        assert!(parse_expands(&Config(bad)).is_err());
        assert!(parse_expands(&Config::default()).unwrap().is_empty());
    }
}
