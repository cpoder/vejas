//! By which name the panel, the API and `/mcp` are asked, and which pages
//! write there: what the MCP specification asks of a server that listens on a
//! machine (`Origin`), and what a dev server does with `Host`.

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

/// The names `VEJAS_HOSTS` holds; empty is unset.
pub(crate) fn hosts_of(value: &str) -> Result<Vec<String>, String> {
    Ok(Vec::new())
}

impl Names {
    /// Every request, reads too: is `Host` one of the names this is asked by?
    fn answers(&self, host: Option<&str>) -> Result<(), String> {
        Ok(())
    }

    /// A request that writes: did one of the runtime's own pages send it, or
    /// no page at all?
    fn writes_from(&self, host: Option<&str>, origin: Option<&str>, site: Option<&str>) -> Result<(), String> {
        Ok(())
    }

    /// The same for an `api` flow, which is also called by whom its owner lets
    /// under a public name: looked at only when asked by a loopback name.
    fn api_writes_from(&self, host: Option<&str>, origin: Option<&str>, site: Option<&str>) -> Result<(), String> {
        Ok(())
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
