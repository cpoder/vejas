//! By which name the panel, the API and `/mcp` are asked, and which pages
//! write there: what the MCP specification asks of a server that listens on a
//! machine (`Origin`), and what a dev server does with `Host`.

use std::net::{Ipv4Addr, Ipv6Addr};
use std::sync::OnceLock;

/// What the two rules know of this runtime.
#[derive(Default)]
struct Names {
    /// It listens on more than the loopback.
    beyond: bool,
    /// `VEJAS_HOSTS`, in lower case.
    hosts: Vec<String>,
}

static NAMES: OnceLock<Names> = OnceLock::new();

/// Set once, at the start: whether the address is beyond the loopback is
/// asked of the resolver then, not at each request.
pub(crate) fn listens(addr: &str, hosts: Vec<String>) {
    let _ = NAMES.set(Names { beyond: super::beyond_loopback(addr), hosts });
}

fn names() -> &'static Names {
    NAMES.get_or_init(Names::default)
}

fn header<'a>(request: &'a tiny_http::Request, name: &'static str) -> Option<&'a str> {
    request.headers().iter().find(|h| h.field.equiv(name)).map(|h| h.value.as_str().trim())
}

/// Why the request is refused by the name it asks for, None when it is taken.
pub(crate) fn strange_name(request: &tiny_http::Request) -> Option<String> {
    names().answers(header(request, "host")).err()
}

/// Why a write on a built-in route or on `/mcp` is refused by the page it
/// comes from.
pub(crate) fn strange_page(request: &tiny_http::Request) -> Option<String> {
    let [host, origin, site] = ["host", "origin", "sec-fetch-site"].map(|name| header(request, name));
    names().writes_from(host, origin, site).err()
}

/// The same for a write through an `api` flow.
pub(crate) fn strange_api_page(request: &tiny_http::Request) -> Option<String> {
    let [host, origin, site] = ["host", "origin", "sec-fetch-site"].map(|name| header(request, name));
    names().api_writes_from(host, origin, site).err()
}

/// The names `VEJAS_HOSTS` holds; empty is unset.
pub(crate) fn hosts_of(value: &str) -> Result<Vec<String>, String> {
    let entries = value.split(',').map(str::trim).filter(|e| !e.is_empty());
    entries
        .map(|entry| {
            let plain = |c: char| !c.is_whitespace() && !"/:[]".contains(c);
            let bracketed = entry.strip_prefix('[').and_then(|e| e.strip_suffix(']'));
            let is_a_name = match bracketed {
                Some(address) => address.parse::<Ipv6Addr>().is_ok(),
                None => entry.chars().all(plain),
            };
            if is_a_name {
                Ok(entry.to_ascii_lowercase())
            } else {
                Err(format!("VEJAS_HOSTS takes names alone, vejas.example,other.example: \"{entry}\" is none"))
            }
        })
        .collect()
}

/// `host[:port]` without its port.
fn name_of(authority: &str) -> &str {
    match authority.rsplit_once(':') {
        Some((name, port)) if !port.contains(']') => name,
        _ => authority,
    }
}

/// `localhost`, a name under it, or a loopback address.
fn is_loopback_name(name: &str) -> bool {
    let name = name.to_ascii_lowercase();
    let v6 = name.strip_prefix('[').and_then(|n| n.strip_suffix(']'));
    name == "localhost"
        || name.ends_with(".localhost")
        || name.parse::<Ipv4Addr>().is_ok_and(|a| a.is_loopback())
        || v6.and_then(|n| n.parse::<Ipv6Addr>().ok()).is_some_and(|a| a.is_loopback())
}

/// The `host[:port]` of an `Origin`; `null` has none.
fn authority_of(origin: &str) -> Option<&str> {
    origin.split_once("://").map(|(_, authority)| authority)
}

/// An authority as it is compared: lower case, the default ports left out.
fn compared(authority: &str) -> String {
    let lower = authority.to_ascii_lowercase();
    let short = lower.strip_suffix(":80").or_else(|| lower.strip_suffix(":443"));
    short.unwrap_or(&lower).to_string()
}

impl Names {
    fn listed(&self, name: &str) -> bool {
        self.hosts.iter().any(|h| h.eq_ignore_ascii_case(name))
    }

    /// Every request, reads too: is `Host` one of the names this is asked by?
    fn answers(&self, host: Option<&str>) -> Result<(), String> {
        let Some(name) = host.map(name_of) else { return Ok(()) };
        let open = self.beyond && self.hosts.is_empty();
        if open || is_loopback_name(name) || self.listed(name) {
            return Ok(());
        }
        Err(format!(
            "this runtime is asked for as {name}, which is none of its names: set \
             VEJAS_HOSTS={name} when a proxy serves it under that name"
        ))
    }

    /// A request that writes: did one of the runtime's own pages send it, or
    /// no page at all?
    fn writes_from(&self, host: Option<&str>, origin: Option<&str>, site: Option<&str>) -> Result<(), String> {
        let own = match (site, origin) {
            (Some(site), _) => matches!(site, "same-origin" | "none"),
            (None, None) => true,
            (None, Some(origin)) => authority_of(origin).is_some_and(|from| {
                host.is_some_and(|host| compared(from) == compared(host)) || self.listed(name_of(from))
            }),
        };
        if own {
            return Ok(());
        }
        Err(format!(
            "a page of {} sent this, and only the runtime's own pages write here; behind a proxy \
             that changes the Host header, set VEJAS_HOSTS to the name it serves",
            origin.unwrap_or("another site")
        ))
    }

    /// The same for an `api` flow, which is also called by whom its owner lets
    /// under a public name: looked at only when asked by a loopback name.
    fn api_writes_from(&self, host: Option<&str>, origin: Option<&str>, site: Option<&str>) -> Result<(), String> {
        let asked_here = host.is_some_and(|host| is_loopback_name(name_of(host)));
        let page_here = origin.and_then(authority_of).is_some_and(|from| is_loopback_name(name_of(from)));
        if !asked_here || page_here {
            return Ok(());
        }
        self.writes_from(host, origin, site)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const Y: bool = true;
    const N: bool = false;

    /// Loopback or beyond, `VEJAS_HOSTS` set or not, `Host`, `Origin`,
    /// `Sec-Fetch-Site`; then: is the name taken, a write on a built-in route,
    /// a write on an `api` route.
    type Row = (bool, bool, Option<&'static str>, Option<&'static str>, Option<&'static str>, bool, bool, bool);

    #[test]
    fn the_table_of_names_and_pages() {
        const LOOP: bool = false;
        const BEYOND: bool = true;
        const UNSET: bool = false;
        const SET: bool = true;
        let own = Some("127.0.0.1:8686");
        let public = Some("vejas.example");
        let rows: &[Row] = &[
            // the name
            (LOOP, UNSET, None, None, None, Y, Y, Y),
            (LOOP, UNSET, own, None, None, Y, Y, Y),
            (LOOP, UNSET, Some("LOCALHOST:8686"), None, None, Y, Y, Y),
            (LOOP, UNSET, Some("panel.localhost:8686"), None, None, Y, Y, Y),
            (LOOP, UNSET, Some("127.9.0.1"), None, None, Y, Y, Y),
            (LOOP, UNSET, Some("[::1]:8686"), None, None, Y, Y, Y),
            (LOOP, UNSET, Some("[::1]"), None, None, Y, Y, Y),
            (LOOP, UNSET, public, None, None, N, Y, Y),
            (LOOP, UNSET, Some("localhost.other.example"), None, None, N, Y, Y),
            (LOOP, UNSET, Some("127.0.0.1.other.example:8686"), None, None, N, Y, Y),
            (LOOP, SET, public, None, None, Y, Y, Y),
            (LOOP, SET, Some("VEJAS.example:8686"), None, None, Y, Y, Y),
            (LOOP, SET, Some("[fd00::1]:8686"), None, None, Y, Y, Y),
            (LOOP, SET, own, None, None, Y, Y, Y),
            (LOOP, SET, Some("other.example"), None, None, N, Y, Y),
            (BEYOND, UNSET, public, None, None, Y, Y, Y),
            (BEYOND, UNSET, Some("192.168.1.10:8686"), None, None, Y, Y, Y),
            (BEYOND, SET, public, None, None, Y, Y, Y),
            (BEYOND, SET, Some("other.example"), None, None, N, Y, Y),
            (BEYOND, SET, own, None, None, Y, Y, Y),
            // the page, by its Origin
            (LOOP, UNSET, own, Some("http://127.0.0.1:8686"), None, Y, Y, Y),
            (LOOP, UNSET, Some("localhost:8686"), Some("http://LocalHost:8686"), None, Y, Y, Y),
            (LOOP, UNSET, Some("localhost"), Some("http://localhost:80"), None, Y, Y, Y),
            (LOOP, UNSET, Some("localhost:443"), Some("https://localhost"), None, Y, Y, Y),
            (LOOP, UNSET, own, Some("null"), None, Y, N, N),
            (LOOP, UNSET, own, Some("http://127.0.0.1:3000"), None, Y, N, Y),
            (LOOP, UNSET, own, Some("http://localhost:8686"), None, Y, N, Y),
            (LOOP, UNSET, own, Some("https://other.example"), None, Y, N, N),
            (LOOP, UNSET, own, Some("http://127.0.0.1.other.example:8686"), None, Y, N, N),
            (LOOP, SET, own, Some("https://vejas.example"), None, Y, Y, Y),
            (BEYOND, UNSET, public, Some("https://vejas.example"), None, Y, Y, Y),
            (BEYOND, UNSET, public, Some("https://other.example"), None, Y, N, Y),
            (BEYOND, SET, public, Some("https://other.example"), None, Y, N, Y),
            (BEYOND, UNSET, own, Some("https://other.example"), None, Y, N, N),
            (LOOP, UNSET, None, Some("https://other.example"), None, Y, N, Y),
            // the page, as the browser says it
            (LOOP, UNSET, own, Some("http://127.0.0.1:8686"), Some("same-origin"), Y, Y, Y),
            (LOOP, UNSET, own, None, Some("none"), Y, Y, Y),
            (LOOP, UNSET, own, None, Some("same-site"), Y, N, N),
            (LOOP, UNSET, own, None, Some("cross-site"), Y, N, N),
            (LOOP, UNSET, own, Some("http://localhost:3000"), Some("same-site"), Y, N, Y),
            (LOOP, UNSET, own, Some("http://127.0.0.1:8686"), Some("cross-site"), Y, N, Y),
            (LOOP, SET, own, Some("https://vejas.example"), Some("cross-site"), Y, N, N),
            (BEYOND, UNSET, public, Some("https://other.example"), Some("cross-site"), Y, N, Y),
        ];
        for &(beyond, set, host, origin, site, name, write, api) in rows {
            let hosts = if set { hosts_of("vejas.example, [FD00::1]").unwrap() } else { Vec::new() };
            let names = Names { beyond, hosts };
            let row = (beyond, set, host, origin, site);
            assert_eq!(names.answers(host).is_ok(), name, "the name: {row:?}");
            assert_eq!(names.writes_from(host, origin, site).is_ok(), write, "a write: {row:?}");
            assert_eq!(names.api_writes_from(host, origin, site).is_ok(), api, "an api write: {row:?}");
        }
    }

    #[test]
    fn a_refusal_says_what_to_set() {
        let names = Names::default();
        assert_eq!(
            names.answers(Some("vejas.example:8686")).unwrap_err(),
            "this runtime is asked for as vejas.example, which is none of its names: set \
             VEJAS_HOSTS=vejas.example when a proxy serves it under that name"
        );
        assert_eq!(
            names.writes_from(Some("127.0.0.1:8686"), Some("https://other.example"), None).unwrap_err(),
            "a page of https://other.example sent this, and only the runtime's own pages write here; \
             behind a proxy that changes the Host header, set VEJAS_HOSTS to the name it serves"
        );
    }

    #[test]
    fn vejas_hosts_takes_names_alone() {
        assert_eq!(hosts_of("").unwrap(), Vec::<String>::new());
        assert_eq!(hosts_of("  ").unwrap(), Vec::<String>::new());
        assert_eq!(
            hosts_of(" Vejas.Example ,vejas.internal,192.168.1.10, [fd00::1],").unwrap(),
            ["vejas.example", "vejas.internal", "192.168.1.10", "[fd00::1]"]
        );
        for wrong in ["https://vejas.example", "vejas.example:8686", "vejas.example/", "a b", "fd00::1", "[fd00::1]:80", "[vejas]"] {
            assert_eq!(
                hosts_of(&format!("ok.example,{wrong}")).unwrap_err(),
                format!("VEJAS_HOSTS takes names alone, vejas.example,other.example: \"{wrong}\" is none"),
            );
        }
    }
}
