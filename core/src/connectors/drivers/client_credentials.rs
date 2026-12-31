//! The OAuth2 client-credentials grant (RFC 6749, section 4.4): a token from a
//! token endpoint, for oauth-poll's REST calls and kafka-in's OAUTHBEARER.

use std::time::Duration;

use serde_json::Value;

use crate::connectors::http_client::{http_request_within, refused, urlencode};

/// The most a token endpoint answers: a token is a few kilobytes.
const TOKEN_ANSWER_MAX: u64 = 64 << 10;

/// A token from `token_url`, and how long to use it. `holder` is the
/// connector: the token is masked as its own (`secrets::hold`).
pub(super) fn token(
    agent: &ureq::Agent,
    holder: &str,
    token_url: &str,
    client_id: &str,
    client_secret: &str,
    scope: &str,
) -> Result<(String, Duration), String> {
    // scope is optional: CrowdStrike (and other client-credentials APIs)
    // reject a scope param they don't define — omit it entirely when empty
    let mut form = format!(
        "grant_type=client_credentials&client_id={}&client_secret={}",
        urlencode(client_id),
        urlencode(client_secret)
    );
    if !scope.is_empty() {
        form.push_str(&format!("&scope={}", urlencode(scope)));
    }
    let headers = [(
        "Content-Type".to_string(),
        "application/x-www-form-urlencoded".to_string(),
    )];
    let (code, body) = http_request_within(agent, "POST", token_url, &headers, Some(form.as_bytes()), TOKEN_ANSWER_MAX)?;
    if !(200..300).contains(&code) {
        // an endpoint may echo the form, the client secret in it
        return Err(format!("token endpoint {}", refused(code, token_url, &body, 300, &[client_secret])));
    }
    let v: Value =
        serde_json::from_slice(&body).map_err(|e| format!("token endpoint: bad JSON: {e}"))?;
    let tok = v["access_token"]
        .as_str()
        .ok_or("token endpoint: no access_token in response")?
        .to_string();
    // a credential no store handed out: masked wherever theirs are, in an
    // answer that quotes it as in the record (ADR-0017)
    crate::secrets::hold(holder, &tok);
    Ok((tok, token_life(v["expires_in"].as_u64())))
}

/// How long a token is used: its lifetime less a tenth of it, a minute at
/// most, so that it is fetched again before it runs out; 5 minutes when the
/// token endpoint does not say. 5 s at least, so that a lifetime of 0 does
/// not fetch a token a request, a 401 past it drawing another; a day at most.
fn token_life(expires_in: Option<u64>) -> Duration {
    const LEAST: u64 = 5;
    const MOST: u64 = 86_400;
    let life = expires_in.unwrap_or(300).min(MOST);
    Duration::from_secs((life - (life / 10).min(60)).max(LEAST))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_token_is_used_no_longer_than_it_lives() {
        assert_eq!(token_life(Some(3600)), Duration::from_secs(3540));
        assert_eq!(token_life(Some(20)), Duration::from_secs(18));
        assert_eq!(token_life(Some(5)), Duration::from_secs(5));
        // a lifetime of 0, or past a day
        assert_eq!(token_life(Some(0)), Duration::from_secs(5));
        assert_eq!(token_life(Some(u64::MAX)), Duration::from_secs(86_340));
        assert_eq!(token_life(None), Duration::from_secs(270));
    }
}
