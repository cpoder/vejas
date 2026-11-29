//! http-out: POSTs each message of a subject to a URL.

use vejas_connector::{answer_text, summarize, Carries};

use crate::connectors::http_client::{host_of, http_post, http_request, refused, Echoes};
use crate::connectors::{Ctx, Driver, humanize};

pub(super) struct HttpOut;
impl Driver for HttpOut {
    fn kind(&self) -> &'static str {
        "sink"
    }
    fn about(&self) -> &'static str {
        "Consumes a subject and POSTs each message body to a URL. Config: SUBJECT, URL, HEADERS (optional doc — put credentials there via secret(), e.g. {\"Authorization\": …}), TEST_BODY (optional harmless payload enabling the test probe). A redirect is not followed."
    }
    fn probe(&self, ctx: &Ctx) -> Result<String, String> {
        let url = ctx.config.str("URL").ok_or("URL required")?;
        let body = ctx.config.value("TEST_BODY").ok_or(
            "no TEST_BODY in the manifest: add a harmless payload the target accepts (e.g. an empty batch) to enable this probe",
        )?;
        let mut headers = ctx.config.headers();
        if !headers.iter().any(|(k, _)| k.eq_ignore_ascii_case("content-type")) {
            headers.push(("Content-Type".into(), "application/json".into()));
        }
        let bytes = serde_json::to_vec(&body).map_err(|e| e.to_string())?;
        match http_request("POST", &url, &headers, Some(&bytes)) {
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
        let subject = ctx.subject(&ctx.config.str("SUBJECT").ok_or("SUBJECT required")?);
        let url = ctx.config.str("URL").ok_or("URL required")?;
        let mut headers = ctx.config.headers();
        if !headers.iter().any(|(k, _)| k.eq_ignore_ascii_case("content-type")) {
            headers.push(("Content-Type".into(), "application/json".into()));
        }
        // an answer may echo the URL, a 2xx as well as an error, and the
        // record and the events keep it
        let echoes = Echoes::of(&url);
        ctx.consume_carrying(&subject, self.carries(), move |data, envelope, trace| {
            let sent = if envelope.headers.is_empty() {
                http_post(&url, &headers, data, Some(trace))
            } else {
                http_post(&url, &with_message_headers(&headers, &envelope.headers), data, Some(trace))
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

/// The manifest's headers, then a message's own (ADR-0042, point 4). A header
/// the manifest sets wins, so that a message cannot replace a credential, and
/// those that frame the request are never a message's.
fn with_message_headers(manifest: &[(String, String)], message: &[(String, String)]) -> Vec<(String, String)> {
    let mut out = manifest.to_vec();
    for (name, value) in message {
        let set = |n: &str| n.eq_ignore_ascii_case(name);
        if FRAMING.iter().any(|f| set(f)) || manifest.iter().any(|(n, _)| set(n)) {
            continue;
        }
        out.push((name.clone(), value.clone()));
    }
    out
}

#[cfg(test)]
mod tests {
    use super::with_message_headers;

    #[test]
    fn the_manifest_wins_and_no_message_frames_the_request() {
        let manifest = vec![("Authorization".to_string(), "Bearer real".to_string()), ("Content-Type".into(), "application/json".into())];
        let message = vec![
            ("authorization".to_string(), "Bearer forged".to_string()),
            ("Content-Length".into(), "0".into()),
            ("Host".into(), "evil".into()),
            ("Expect".into(), "100-continue".into()),
            ("X-Correlation-Id".into(), "c-1".into()),
        ];
        let sent = with_message_headers(&manifest, &message);
        assert_eq!(
            sent,
            vec![
                ("Authorization".to_string(), "Bearer real".to_string()),
                ("Content-Type".into(), "application/json".into()),
                ("X-Correlation-Id".into(), "c-1".into()),
            ]
        );
    }
}
