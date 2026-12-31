//! The public mode (ADR-0041): a runtime that faces the public, `VEJAS_PUBLIC=1`.
//!
//! It serves the reads the console needs and answers 404 to everything else,
//! whatever the credential: every write, `/mcp`, the `api` flows, the secrets,
//! the previews and shown runs, the samples, the proposals and the metrics.
//! The list is here and nowhere else, so that a route added to the runtime is
//! refused in this mode until it is listed. A proxy in front repeats it: the
//! mode is the barrier that does not depend on the proxy's configuration.

use std::borrow::Cow;
use std::path::{Component, Path};
use std::sync::OnceLock;

/// The reads the console makes, each for one part of it. GET only: the
/// runtime answers no HEAD, so the gate does not pass one either.
pub const READS: &[&str] = &[
    // the panel itself, and the probe a proxy or an orchestrator polls
    "/",
    "/panel",
    "/healthz",
    "/readyz",
    // the map: units, their state, and how they connect
    "/topology",
    "/graph",
    // the business literals each flow carries, shown, never changed
    "/surface",
    // what went through the bus, as the panel shows it (masked, ADR-0017)
    "/events",
    // the dead letters, without replay or purge
    "/dlq",
    // the trace record: a search, and one trace by its id (below)
    "/traces",
    // a flow's, service's or connector's code and what the page derives from it
    "/file",
    "/shape",
    "/rules",
    // the names of the drivers and the versions a promote evicted
    "/drivers",
    "/evictions",
];

/// The reads served under a prefix: one trace by its id.
pub const READ_PREFIXES: &[&str] = &["/traces/"];

/// The folders whose code a public page may read, and the files there.
const CODE_DIRS: &[&str] = &["flows", "services", "connectors"];

/// What a read may ask for at most.
pub const SEARCH_MAX_CHARS: usize = 200;
pub const SEARCH_LIMIT_MAX: usize = 20;
pub const TRACE_ID_MAX_CHARS: usize = 64;
pub const DEAD_LETTERS_SHOWN: usize = 50;
pub const REQUESTS_IN_FLIGHT_MAX: usize = 32;
/// The newest hops a trace search reads, where a private runtime reads 50 000.
pub const SEARCH_WINDOW: u64 = 2_000;

/// Is the public mode on? Read once: a mode that changed while the runtime
/// serves would be no barrier.
pub fn on() -> bool {
    static ON: OnceLock<bool> = OnceLock::new();
    if let Some(on) = ON.get() {
        return *on;
    }
    let value = std::env::var("VEJAS_PUBLIC").ok().map(|v| v.trim().to_ascii_lowercase());
    let read = switched_on(value.as_deref());
    // A value that is neither: the safe reading for a runtime someone meant
    // to put in front of the public.
    let on = read.unwrap_or(true);
    // the cell is filled before the line is written: the masks a line goes
    // through ask for the mode
    if ON.set(on).is_ok() && read.is_none() {
        eprintln!("[vejas] VEJAS_PUBLIC={:?} is neither on nor off; on", value.unwrap_or_default());
    }
    on
}

/// What `VEJAS_PUBLIC` says, trimmed and in lower case; `None` when it is
/// neither on nor off.
fn switched_on(value: Option<&str>) -> Option<bool> {
    match value {
        None | Some("" | "0" | "off" | "false" | "no") => Some(false),
        Some("1" | "on" | "true" | "yes") => Some(true),
        Some(_) => None,
    }
}

/// Does the public mode serve this request? `get` says it is a GET.
pub fn allows(get: bool, path: &str) -> bool {
    get && (READS.contains(&path) || READ_PREFIXES.iter().any(|p| path.len() > p.len() && path.starts_with(p)))
}

/// A file a public page may read: a `.vjs` in the folders of flows, services
/// and connectors, as the panel names it (relative, or absolute under the
/// root). The runtime's own guard (`guard_path`) runs as well.
pub fn file_allowed(root: &Path, rel: &str) -> bool {
    let rel = rel.trim_start_matches("./");
    let rel = Path::new(rel).strip_prefix(root).unwrap_or(Path::new(rel));
    let mut parts = rel.components();
    let in_dir = matches!(parts.next(), Some(Component::Normal(d)) if CODE_DIRS.iter().any(|ok| d == *ok));
    in_dir
        && parts.next().is_some()
        && rel.components().all(|c| matches!(c, Component::Normal(_)))
        && rel.extension().is_some_and(|e| e == "vjs")
}

/// A path as a public page is shown it: relative to the root, so that the
/// host's layout stays the host's.
pub fn relative(root: &Path, path: &str) -> String {
    let p = Path::new(path);
    if let Ok(rel) = p.strip_prefix(root) {
        return rel.display().to_string();
    }
    if let Some(rel) = root.canonicalize().ok().and_then(|c| p.strip_prefix(c).ok().map(|r| r.display().to_string())) {
        return rel;
    }
    path.trim_start_matches("./").to_string()
}

/// Code, or what a page derives from it, without the names of the secrets it
/// reads: `secret("partner/key")` is written `secret("…")`.
pub fn unnamed(code: &str) -> Cow<'_, str> {
    static SECRET: OnceLock<regex::Regex> = OnceLock::new();
    let secret = SECRET.get_or_init(|| {
        regex::Regex::new(r#"\b(secret\s*\(\s*f?)"(?:[^"\\\n]|\\.)*""#).expect("a valid pattern")
    });
    secret.replace_all(code, "${1}\"…\"")
}

/// An answer with every path under the root written relative to it, and no
/// name of a secret.
pub fn relative_paths(root: &Path, mut v: serde_json::Value) -> serde_json::Value {
    let mut prefixes = vec![format!("{}/", root.display())];
    if let Ok(c) = root.canonicalize() {
        prefixes.push(format!("{}/", c.display()));
    }
    prefixes.retain(|p| p.len() > 2);
    fn walk(v: &mut serde_json::Value, prefixes: &[String]) {
        match v {
            serde_json::Value::String(s) => {
                if let Some(rest) = prefixes.iter().find_map(|p| s.strip_prefix(p.as_str())) {
                    *s = rest.to_string();
                }
                if let Cow::Owned(named) = unnamed(s) {
                    *s = named;
                }
            }
            serde_json::Value::Array(a) => a.iter_mut().for_each(|x| walk(x, prefixes)),
            serde_json::Value::Object(o) => o.values_mut().for_each(|x| walk(x, prefixes)),
            _ => {}
        }
    }
    walk(&mut v, &prefixes);
    v
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_page_reads_no_name_of_a_secret() {
        for (code, shown) in [
            (r#"k = secret("partner/key")"#, r#"k = secret("…")"#),
            (r#"h = f"Bearer {secret( "a/\"b" )}" + secret(f"x/{y}")"#, r#"h = f"Bearer {secret( "…" )}" + secret(f"…")"#),
            ("my_secret(\"a\") secret(name)", "my_secret(\"a\") secret(name)"),
        ] {
            assert_eq!(unnamed(code), shown);
        }
    }

    #[test]
    fn only_the_listed_reads_are_served() {
        for path in READS {
            assert!(allows(true, path), "{path}");
            assert!(!allows(false, path), "a write to {path} is refused");
        }
        assert!(allows(true, "/traces/4bf92f3577b34da6a3ce929d0e0e4736"));
        assert!(!allows(true, "/traces/"));
        for path in ["/mcp", "/metrics", "/secrets", "/preview", "/fixture", "/proposals", "/api/x", "/api/openapi.json", "/surface/canary", "/panel/", "/x"] {
            assert!(!allows(true, path), "{path}");
        }
        for path in ["/mcp", "/reload", "/dlq/replay", "/units/start", "/file/set", "/hold/release", "/proposals"] {
            assert!(!allows(false, path), "{path}");
        }
    }

    /// The sources a route could be written in: every file of `src/` but this
    /// one, whose list is what is tested, and the connectors, which listen on
    /// ports of their own.
    fn sources(dir: &Path) -> String {
        let mut src = String::new();
        for entry in std::fs::read_dir(dir).expect("the sources") {
            let path = entry.expect("an entry").path();
            let name = path.file_name().and_then(|n| n.to_str()).unwrap_or_default();
            if path.is_dir() && !["connectors", "tests"].contains(&name) {
                src += &sources(&path);
            } else if name.ends_with(".rs") && name != "public.rs" {
                src += &std::fs::read_to_string(&path).expect("a source");
            }
        }
        src
    }

    /// Every path the runtime routes on, read from its sources: the match arms
    /// `(tiny_http::Method::X, "/path")`, the comparisons `== "/path"` and the
    /// prefixes `strip_prefix("/p/")` and `starts_with("/p/")`. A route added
    /// later, in any of these forms, in any file, is in this table without
    /// anyone listing it.
    fn paths_of_the_runtime() -> Vec<String> {
        let src = sources(&Path::new(env!("CARGO_MANIFEST_DIR")).join("src"));
        let mut paths = Vec::new();
        for opener in ["tiny_http::Method::Get, \"", "tiny_http::Method::Post, \"", "== \"", "strip_prefix(\"", "starts_with(\""] {
            for (at, _) in src.match_indices(opener) {
                let after = &src[at + opener.len()..];
                let Some(end) = after.find('"') else { continue };
                let path = &after[..end];
                if path.starts_with('/') {
                    paths.push(path.to_string());
                    // a prefix routes what comes after it
                    if path.ends_with('/') {
                        paths.push(format!("{path}x"));
                        paths.push(format!("{path}p1/approve"));
                    }
                }
            }
        }
        paths.sort();
        paths.dedup();
        paths
    }

    /// The reads a public runtime serves, written a second time: widening
    /// `READS` is a change made twice, on purpose.
    const SERVED: &[&str] = &[
        "/", "/panel", "/healthz", "/readyz", "/topology", "/graph", "/surface", "/events", "/dlq", "/traces", "/file", "/shape", "/rules",
        "/drivers", "/evictions",
    ];

    #[test]
    fn every_route_of_the_runtime_outside_the_list_is_refused() {
        let paths = paths_of_the_runtime();
        // the reading found the runtime's routes, in each form
        for must in ["/mcp", "/reload", "/dlq/replay", "/units/start", "/secrets/set", "/secrets", "/api/x", "/api/openapi.json", "/proposals/x", "/traces/x", "/hold/release"] {
            assert!(paths.iter().any(|p| p == must), "{must} not found in the sources");
        }
        assert!(paths.len() >= 35, "{} paths only", paths.len());
        let mut also = vec!["/x".to_string(), "/panel/".into(), "/MCP".into(), "//mcp".into(), "/mcp/".into(), "/traces/".into()];
        also.extend(SERVED.iter().map(|p| format!("{p}/x")));
        for path in paths.iter().chain(&also) {
            let served = SERVED.contains(&path.as_str()) || (path.starts_with("/traces/") && path.len() > "/traces/".len());
            assert_eq!(allows(true, path), served, "GET {path}");
            // any other method, HEAD among them, is refused, listed or not
            assert!(!allows(false, path), "a non-GET to {path}");
        }
        assert_eq!(READS, SERVED, "READS and SERVED differ: a change made twice on purpose");
        // a listed read the runtime no longer serves is a stale entry
        for read in READS {
            assert!(paths.iter().any(|p| p == read), "{read} is listed and nothing routes it");
        }
    }

    #[test]
    fn a_public_page_reads_code_and_nothing_else() {
        let root = Path::new("/app");
        for ok in ["flows/a.vjs", "./services/s.vjs", "connectors/c.vjs", "/app/flows/a.vjs", "flows/pkg/a.vjs"] {
            assert!(file_allowed(root, ok), "{ok}");
        }
        for no in ["flows/a.json", "flows/a.fixture.json", "packages/p/flows/a.vjs", "detects/d.vpl", "secrets.json", "flows", "flows/../secrets.vjs", "/etc/x.vjs", "/app/../etc/x.vjs", "services.json"] {
            assert!(!file_allowed(root, no), "{no}");
        }
    }

    #[test]
    fn a_public_page_sees_paths_from_the_root() {
        let root = Path::new("/app");
        assert_eq!(relative(root, "/app/flows/a.vjs"), "flows/a.vjs");
        assert_eq!(relative(root, "./flows/a.vjs"), "flows/a.vjs");
        let v = relative_paths(root, serde_json::json!({"file": "/app/flows/a.vjs", "l": ["/app/x/y", "/apple"], "n": 1}));
        assert_eq!(v, serde_json::json!({"file": "flows/a.vjs", "l": ["x/y", "/apple"], "n": 1}));
    }

    #[test]
    fn the_mode_is_read_as_on_off_or_neither() {
        assert_eq!(switched_on(None), Some(false));
        assert_eq!(switched_on(Some("0")), Some(false));
        assert_eq!(switched_on(Some("off")), Some(false));
        assert_eq!(switched_on(Some("1")), Some(true));
        assert_eq!(switched_on(Some("true")), Some(true));
        assert_eq!(switched_on(Some("maybe")), None);
    }
}
