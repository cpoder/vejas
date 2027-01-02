//! http-out: POSTs each message of a subject to a URL.

use crate::connectors::manifest::Rule;
use vejas_connector::{answer_text, summarize, Carries, Failed};

use std::sync::LazyLock;
use vejas_connector::hold::HOLD;
use vejas_connector::settings::{joined, needed, setting, text, Kind, Setting};
use crate::connectors::http_client::OUTLET;
use crate::connectors::http_client::{host_of, http_request_within, probe_agent, refused, Echoes, Outlet, ANSWER_MAX};
use crate::connectors::{body, trust};
use crate::connectors::{Ctx, Driver, humanize};

pub(super) struct HttpOut;
static HTTP_OUT: LazyLock<Vec<Setting>> = LazyLock::new(|| {
    let own = [
        needed("SUBJECT", "what it consumes"),
        needed("URL", "where it POSTs each message"),
        setting("HEADERS", Kind::Fields, "the headers of each request: credentials go here, with secret()"),
        text("FORWARD_HEADERS", "the credential headers a message may set, comma-separated (\"Authorization\"); none when unset"),
        text("OPTIONS", "\"body\" sends the body alone, without the headers a flow set"),
        setting("TEST_BODY", Kind::Any, "a harmless payload, which makes the test probe possible"),
        body::BODY,
    ];
    joined(&[&own, trust::SETTINGS, OUTLET, HOLD])
});

pub(super) const RULES: &[Rule] = &[Rule {
    reads: &["URL", "CA", "CLIENT_CERT", "CLIENT_KEY"],
    of: |config| trust::refused_of(config, &[&config.need("URL")?]),
}];

impl Driver for HttpOut {
    fn kind(&self) -> &'static str {
        "sink"
    }
    fn about(&self) -> &'static str {
        "Consumes a subject and POSTs each message body to a URL, with the headers a flow set on its emit. A redirect is not followed. While the system is down the sink holds."
    }
    fn settings(&self) -> &'static [Setting] {
        &HTTP_OUT
    }
    fn probe(&self, ctx: &Ctx) -> Result<String, String> {
        let url = ctx.config.need("URL")?;
        let body = ctx.config.value("TEST_BODY").ok_or(
            "no TEST_BODY in the manifest: add a harmless payload the target accepts (e.g. an empty batch) to enable this probe",
        )?;
        let mut headers = ctx.config.fields("HEADERS");
        if !headers.iter().any(|(k, _)| k.eq_ignore_ascii_case("content-type")) {
            headers.push(("Content-Type".into(), "application/json".into()));
        }
        // through BODY as a message goes
        let bytes = match ctx.config.str("BODY") {
            Some(way) => body::bytes(&way, "TEST_BODY", &body)?,
            None => serde_json::to_vec(&body).map_err(|e| e.to_string())?,
        };
        trust::refused_of(&ctx.config, &[&url])?;
        let agent = probe_agent(&ctx.config)?;
        match http_request_within(&agent, "POST", &url, &headers, Some(&bytes), ANSWER_MAX) {
            // the URL's values masked in the whole answer, then its start: one
            // that the summary's cut would split is found all the same
            Ok((code, resp)) if (200..300).contains(&code) => Ok(crate::record::shown().error(&format!(
                "POST OK · answered: {}",
                answer_text(resp)
                    .and_then(|answer| summarize(Echoes::of(&url).masked(answer).as_bytes()))
                    .unwrap_or_else(|| "(empty)".into())
            ))),
            Ok((401 | 403, _)) => Err(humanize(&format!("HTTP 401: authentication rejected by {}", host_of(&url)))),
            Ok((code, resp)) if (300..400).contains(&code) => Err(refused(code, &url, &resp, 300, &[])),
            // any other answer past auth still proves network + credentials;
            // only the probe payload was refused
            Ok((code, resp)) => Ok(format!(
                "reachable and authenticated · but TEST_BODY was refused ({})",
                refused(code, &url, &resp, 300, &[])
            )),
            Err(e) => Err(humanize(&e)),
        }
    }
    fn run(&self, ctx: &Ctx) -> Result<(), String> {
        let subject = ctx.filter(&ctx.config.need("SUBJECT")?)?;
        let url = ctx.config.need("URL")?;
        let mut headers = ctx.config.fields("HEADERS");
        if !headers.iter().any(|(k, _)| k.eq_ignore_ascii_case("content-type")) {
            headers.push(("Content-Type".into(), "application/json".into()));
        }
        // what it sends beside the body: the headers a flow set, unless its
        // manifest says OPTIONS = "body" (ADR-0043, point 3)
        let sends = ctx.sends(self.carries(), self.carries())?;
        let outlet = Outlet::of(&url, &headers, &ctx.config)?;
        let taken = Taken::of(&url, &headers, ctx.config.str("FORWARD_HEADERS").as_deref());
        // an answer may echo the URL, a 2xx as well as an error, and the
        // record and the events keep it
        let echoes = Echoes::of(&url);
        // a header a flow set that the sink does not send is named on the hop
        // and once on the log (ADR-0043, point 3)
        let leaves = taken.clone();
        let way = ctx.config.str("BODY");
        ctx.consume_carrying_but(&subject, sends, move |name| leaves.leaves_out(name), move |data, envelope, trace| {
            // with BODY, what leaves is what the message's text says; one that
            // says no bytes is sent by no later delivery either
            let said = way.as_deref().map(|way| body::of_message(way, data)).transpose().map_err(Failed::Lasting)?;
            let data = said.as_deref().unwrap_or(data);
            let sent = if envelope.headers.is_empty() {
                outlet.post(&headers, data, trace)
            } else {
                outlet.post(&taken.with_message_headers(&headers, &envelope.headers)?, data, trace)
            };
            sent.map(|body| answer_text(body).map(|text| echoes.masked(text)))
        })
    }
    /// A message's headers go as request headers (ADR-0042, point 4); it has
    /// no place for a key or a time.
    fn carries(&self) -> Carries {
        Carries { headers: true, ..Carries::NOTHING }
    }
}

/// The headers that frame a request, or that hold for one hop of it (RFC 9110,
/// 7.6.1): never taken from a message.
const FRAMING: [&str; 10] = [
    "host",
    "content-length",
    "transfer-encoding",
    "connection",
    "upgrade",
    "expect",
    "te",
    "trailer",
    "keep-alive",
    "proxy-connection",
];

/// Which of a message's headers an http-out sink sends (ADR-0042, point 4).
/// The load check reads its manifest the same way (ADR-0043, point 3).
#[derive(Clone)]
pub(crate) struct Taken {
    /// Headers the manifest sets, lowercased: a message's never replaces one.
    /// A URL with a user and a password sets `Authorization`.
    set: Vec<String>,
    /// Credential headers the manifest lets a message set (`FORWARD_HEADERS`),
    /// lowercased.
    forwards: Vec<String>,
}

impl Taken {
    fn of(url: &str, manifest: &[(String, String)], forwards: Option<&str>) -> Taken {
        let names: Vec<String> = manifest.iter().map(|(name, _)| name.clone()).collect();
        Taken::of_names(url, &names, forwards)
    }

    /// From the names of the headers its manifest sets, its URL and its
    /// `FORWARD_HEADERS`. The sink sets `Content-Type` when its manifest
    /// does not.
    pub(crate) fn of_names(url: &str, manifest: &[String], forwards: Option<&str>) -> Taken {
        let mut set: Vec<String> = manifest.iter().map(|name| name.to_ascii_lowercase()).collect();
        if !set.iter().any(|name| name == "content-type") {
            set.push("content-type".into());
        }
        // the client sends a URL's user and password as Basic credentials,
        // unless a header replaces them: none of a message's may
        if url::Url::parse(url).is_ok_and(|u| !u.username().is_empty() || u.password().is_some()) {
            set.push("authorization".into());
        }
        let forwards = forwards
            .unwrap_or_default()
            .split(',')
            .map(|name| name.trim().to_ascii_lowercase())
            .filter(|name| !name.is_empty())
            .collect();
        Taken { set, forwards }
    }

    /// The manifest's headers, then a message's own. A header the manifest
    /// sets wins, so that a message cannot replace a credential; one that
    /// reads as a credential (`Authorization`, `Cookie`, …) is a message's
    /// only when the manifest names it in `FORWARD_HEADERS`; those that frame
    /// the request are never a message's. A value HTTP cannot carry is a
    /// lasting failure: no later delivery sends it.
    fn with_message_headers(&self, manifest: &[(String, String)], message: &[(String, String)]) -> Result<Vec<(String, String)>, Failed> {
        let mut out = manifest.to_vec();
        for (name, value) in message {
            if self.leaves_out(name).is_some() {
                continue;
            }
            if !value.is_ascii() {
                return Err(Failed::Lasting(format!(
                    "the value of header {name:?} is not ASCII text, which an HTTP header cannot carry"
                )));
            }
            out.push((name.clone(), value.clone()));
        }
        Ok(out)
    }

    /// Why the sink does not send a header a flow set, or None when it does.
    /// The sink names it on the hop and once on the log; the load check
    /// refuses a flow that sets it by name (ADR-0043, point 3).
    pub(crate) fn leaves_out(&self, name: &str) -> Option<&'static str> {
        let lower = name.to_ascii_lowercase();
        if FRAMING.contains(&lower.as_str()) {
            Some("it frames the request, which the sink does itself")
        } else if self.set.contains(&lower) {
            Some("the sink sets it from its manifest (HEADERS, the URL's user, Content-Type), and its own wins")
        } else if crate::secrets::header_carries_credential(name) && !self.forwards.contains(&lower) {
            Some("its name reads as a credential's, which the sink sends only when its manifest names it in FORWARD_HEADERS")
        } else {
            None
        }
    }
}

#[cfg(test)]
mod tests {
    use super::Taken;
    use vejas_connector::Failed;

    fn pairs(list: &[(&str, &str)]) -> Vec<(String, String)> {
        list.iter().map(|(n, v)| (n.to_string(), v.to_string())).collect()
    }

    #[test]
    fn the_manifest_wins_and_no_message_frames_the_request() {
        let manifest = pairs(&[("Authorization", "Bearer real"), ("Content-Type", "application/json")]);
        let message = pairs(&[
            ("authorization", "Bearer forged"),
            ("Content-Length", "0"),
            ("Host", "evil"),
            ("Expect", "100-continue"),
            ("X-Correlation-Id", "c-1"),
        ]);
        let taken = Taken::of("https://api.example/in", &manifest, None);
        let sent = taken.with_message_headers(&manifest, &message).unwrap();
        assert_eq!(sent, pairs(&[("Authorization", "Bearer real"), ("Content-Type", "application/json"), ("X-Correlation-Id", "c-1")]));
    }

    #[test]
    fn a_message_sets_no_credential_the_manifest_did_not_let_it() {
        let manifest = pairs(&[("Content-Type", "application/json")]);
        let message = pairs(&[
            ("Authorization", "Bearer forged"),
            ("Proxy-Authorization", "Basic Zm9yZ2Vk"),
            ("Cookie", "session=forged"),
            ("X-Api-Key", "forged"),
            ("X-Correlation-Id", "c-1"),
        ]);
        // a URL's user and password are an Authorization the manifest set
        let with_user = Taken::of("https://user:pass@api.example/in", &manifest, Some("Authorization"));
        let sent = with_user.with_message_headers(&manifest, &message).unwrap();
        assert_eq!(sent, pairs(&[("Content-Type", "application/json"), ("X-Correlation-Id", "c-1")]), "{sent:?}");
        // none forwarded unless named; named, it goes
        let plain = Taken::of("https://api.example/in", &manifest, None);
        assert_eq!(plain.with_message_headers(&manifest, &message).unwrap().len(), 2);
        let named = Taken::of("https://api.example/in", &manifest, Some(" authorization , Cookie"));
        let sent = named.with_message_headers(&manifest, &message).unwrap();
        assert_eq!(
            sent,
            pairs(&[("Content-Type", "application/json"), ("Authorization", "Bearer forged"), ("Cookie", "session=forged"), ("X-Correlation-Id", "c-1")])
        );
    }

    #[test]
    fn what_it_leaves_out_it_says_why() {
        let taken = Taken::of_names("https://user:pass@api.example/in", &["X-Tenant".to_string()], Some("Cookie"));
        for name in ["Host", "content-length", "Authorization", "x-tenant", "Content-Type", "X-Api-Key"] {
            assert!(taken.leaves_out(name).is_some(), "{name}");
        }
        for name in ["Cookie", "eventType", "X-Correlation-Id"] {
            assert_eq!(taken.leaves_out(name), None, "{name}");
        }
        assert!(taken.leaves_out("X-Api-Key").unwrap().contains("FORWARD_HEADERS"));
    }

    #[test]
    fn a_value_http_cannot_carry_is_a_lasting_failure() {
        let taken = Taken::of("https://api.example/in", &[], None);
        let e = taken.with_message_headers(&[], &pairs(&[("X-Note", "caf\u{e9}")])).unwrap_err();
        assert!(matches!(&e, Failed::Lasting(reason) if reason.contains("not ASCII")), "{e:?}");
    }
}
