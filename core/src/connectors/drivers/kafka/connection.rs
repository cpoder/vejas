//! How kafka-in reaches its cluster (ADR-0044, point 6): the brokers, TLS
//! with a private CA or the public roots, a client certificate for mutual
//! TLS, and SASL: PLAIN, SCRAM or OAUTHBEARER with a client-credentials
//! token. Every setting is checked when the manifest loads, and a missing or
//! wrong one refuses the unit with the reason. kafka-out reads the same.
//!
//! Secrets are resolved when the manifest is evaluated and held here; none
//! reaches argv, the environment or a log line, and the OAUTHBEARER token is
//! masked in the trace record as the stores' values are.

use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use rskafka::client::{
    Client, ClientBuilder, Credentials, OauthBearerCredentials, OauthCallback, SaslConfig,
};
use rskafka::BackoffConfig;
use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, PrivateKeyDer};

use vejas_connector::settings::{needed, setting, text, Kind, Setting};
use crate::connectors::Config;

use super::super::client_credentials;

/// How the client talks to the brokers.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Security {
    Plaintext,
    Ssl,
    SaslPlaintext,
    SaslSsl,
}

impl Security {
    fn tls(self) -> bool {
        matches!(self, Security::Ssl | Security::SaslSsl)
    }
    fn sasl(self) -> bool {
        matches!(self, Security::SaslPlaintext | Security::SaslSsl)
    }
}

/// The SASL login.
enum Sasl {
    Password { mechanism: &'static str, username: String, password: String },
    OAuth { token_url: String, client_id: String, client_secret: String, scope: String },
}

/// A unit's connection settings, checked.
pub(crate) struct Connection {
    pub brokers: Vec<String>,
    security: Security,
    sasl: Option<Sasl>,
    tls: Option<Arc<rustls::ClientConfig>>,
}

/// Settings a manifest may give that only some securities read: given with
/// another, they would be left unread in silence.
const TLS_ONLY: [&str; 3] = ["CA", "CLIENT_CERT", "CLIENT_KEY"];
/// What kafka-in and kafka-out read of their cluster.
pub(super) const CONNECTION: &[Setting] = &[
    needed("BROKERS", "host:port of one broker or more, comma-separated"),
    setting(
        "SECURITY",
        Kind::OneOf { among: &["PLAINTEXT", "SSL", "SASL_PLAINTEXT", "SASL_SSL"], default: Some("PLAINTEXT") },
        "how the brokers are spoken to",
    ),
    text("SASL_MECHANISM", "PLAIN, SCRAM-SHA-256, SCRAM-SHA-512 or OAUTHBEARER, with a SASL_… SECURITY"),
    text("USERNAME", "the user, with PLAIN or SCRAM"),
    text("PASSWORD", "its password, given with secret()"),
    text("TOKEN_URL", "where OAUTHBEARER asks its token"),
    text("CLIENT_ID", "who asks for it"),
    text("CLIENT_SECRET", "its secret, given with secret()"),
    text("SCOPE", "the scope asked for"),
    text("CA", "a PEM file of the authority that signed the brokers'; the public roots when unset"),
    text("CLIENT_CERT", "the client certificate of mutual TLS, a PEM file or its text"),
    text("CLIENT_KEY", "its key, the PEM text given with secret()"),
];

const SASL_ONLY: [&str; 7] = ["SASL_MECHANISM", "USERNAME", "PASSWORD", "TOKEN_URL", "CLIENT_ID", "CLIENT_SECRET", "SCOPE"];

impl Connection {
    pub fn read(config: &Config) -> Result<Connection, String> {
        let brokers = config.need("BROKERS")?;
        let brokers: Vec<String> = brokers.split(',').map(|b| b.trim().to_string()).filter(|b| !b.is_empty()).collect();
        if brokers.is_empty() {
            return Err("BROKERS names no broker".into());
        }
        for broker in &brokers {
            let port = broker.rsplit_once(':').map(|(_, port)| port.parse::<u16>());
            if !matches!(port, Some(Ok(port)) if port > 0) {
                return Err(format!("BROKERS: {broker:?} is no host:port"));
            }
        }
        let security = match config.need("SECURITY")?.as_str() {
            "PLAINTEXT" => Security::Plaintext,
            "SSL" => Security::Ssl,
            "SASL_PLAINTEXT" => Security::SaslPlaintext,
            _ => Security::SaslSsl,
        };
        let given = |names: &[&'static str]| names.iter().copied().filter(|n| config.value(n).is_some()).collect::<Vec<_>>();
        if !security.tls() {
            if let Some(name) = given(&TLS_ONLY).first() {
                return Err(format!("{name} goes with SECURITY = SSL or SASL_SSL: over {security:?} nothing would read it"));
            }
        }
        if !security.sasl() {
            if let Some(name) = given(&SASL_ONLY).first() {
                return Err(format!("{name} goes with SECURITY = SASL_PLAINTEXT or SASL_SSL: over {security:?} nothing would send it"));
            }
        }
        let sasl = if security.sasl() { Some(sasl(config)?) } else { None };
        let tls = if security.tls() { Some(tls(config)?) } else { None };
        Ok(Connection { brokers, security, sasl, tls })
    }

    /// A client of the cluster, logged in. `holder` is the unit, whose
    /// OAUTHBEARER tokens are masked as its own. A request is tried again
    /// for 10 s at most, and a login the broker refused is not tried again
    /// (ADR-0044, patch 7): the unit stops with the broker's reason, and its
    /// supervisor starts it again after 1 s, then 2, up to 30. A broker that
    /// does not finish its connection, handshake and login within
    /// `CONNECT_BOUND` is passed over, by its address.
    pub async fn client(&self, holder: &str, frame_bytes: usize, decode_bytes: usize) -> Result<Client, rskafka::client::error::Error> {
        let mut builder = ClientBuilder::new(self.brokers.clone())
            .client_id(format!("vejas-{}", holder.replace([':', ' '], "-")))
            .max_message_size(frame_bytes)
            .max_decoded_bytes(decode_bytes)
            .connect_timeout(super::CONNECT_BOUND)
            .backoff_config(BackoffConfig {
                init_backoff: Duration::from_millis(100),
                max_backoff: Duration::from_secs(2),
                base: 3.,
                deadline: Some(Duration::from_secs(10)),
            });
        if let Some(tls) = &self.tls {
            builder = builder.tls_config(tls.clone());
        }
        match &self.sasl {
            None => {}
            Some(Sasl::Password { mechanism, username, password }) => {
                let credentials = Credentials::new(username.clone(), password.clone());
                builder = builder.sasl_config(match *mechanism {
                    "PLAIN" => SaslConfig::Plain(credentials),
                    "SCRAM-SHA-256" => SaslConfig::ScramSha256(credentials),
                    _ => SaslConfig::ScramSha512(credentials),
                });
            }
            Some(Sasl::OAuth { token_url, client_id, client_secret, scope }) => {
                builder = builder.sasl_config(SaslConfig::Oauthbearer(OauthBearerCredentials {
                    callback: oauth(holder, token_url, client_id, client_secret, scope),
                    authz_id: None,
                    bearer_kvs: vec![],
                }));
            }
        }
        builder.build().await
    }

    /// What a log line may say of it: the brokers and the security, no more.
    pub fn shown(&self) -> String {
        let mechanism = match &self.sasl {
            Some(Sasl::Password { mechanism, .. }) => format!(" {mechanism}"),
            Some(Sasl::OAuth { .. }) => " OAUTHBEARER".into(),
            None => String::new(),
        };
        format!("{} ({:?}{mechanism})", self.brokers.join(","), self.security)
    }
}

fn sasl(config: &Config) -> Result<Sasl, String> {
    let mechanism = config
        .str("SASL_MECHANISM")
        .ok_or("SASL_MECHANISM required with SASL: PLAIN, SCRAM-SHA-256, SCRAM-SHA-512 or OAUTHBEARER")?
        .to_ascii_uppercase();
    let required = |name: &str| config.str(name).filter(|v| !v.is_empty()).ok_or(format!("{name} required with SASL_MECHANISM = {mechanism}"));
    let mechanism: &'static str = match mechanism.as_str() {
        "PLAIN" => "PLAIN",
        "SCRAM-SHA-256" => "SCRAM-SHA-256",
        "SCRAM-SHA-512" => "SCRAM-SHA-512",
        "OAUTHBEARER" => {
            for name in ["USERNAME", "PASSWORD"] {
                if config.value(name).is_some() {
                    return Err(format!("{name} is not read with OAUTHBEARER, which logs in with TOKEN_URL, CLIENT_ID and CLIENT_SECRET"));
                }
            }
            return Ok(Sasl::OAuth {
                token_url: required("TOKEN_URL")?,
                client_id: required("CLIENT_ID")?,
                client_secret: required("CLIENT_SECRET")?,
                scope: config.str("SCOPE").unwrap_or_default(),
            });
        }
        "GSSAPI" => {
            return Err("SASL_MECHANISM = GSSAPI (Kerberos) needs a C library the runtime does not carry. A cluster that requires Kerberos is read and written through kcat and the exec drivers, as docs/examples/kafka-kerberos shows (ADR-0044, point 8)".into());
        }
        other => return Err(format!("SASL_MECHANISM is PLAIN, SCRAM-SHA-256, SCRAM-SHA-512 or OAUTHBEARER, not {other:?}")),
    };
    for name in ["TOKEN_URL", "CLIENT_ID", "CLIENT_SECRET", "SCOPE"] {
        if config.value(name).is_some() {
            return Err(format!("{name} goes with SASL_MECHANISM = OAUTHBEARER, not {mechanism}"));
        }
    }
    Ok(Sasl::Password { mechanism, username: required("USERNAME")?, password: required("PASSWORD")? })
}

/// The TLS config: a private CA (`CA`, a PEM file) or the public roots, and
/// for mutual TLS a client certificate (`CLIENT_CERT`, a PEM file or its
/// text) with its key (`CLIENT_KEY`, its PEM text, given with `secret()`).
fn tls(config: &Config) -> Result<Arc<rustls::ClientConfig>, String> {
    let mut roots = rustls::RootCertStore::empty();
    match config.str("CA") {
        Some(path) => {
            let mut n = 0;
            for cert in CertificateDer::pem_file_iter(&path).map_err(|e| format!("CA {path:?} cannot be read: {e}"))? {
                let cert = cert.map_err(|e| format!("CA {path:?} holds no PEM certificate: {e}"))?;
                roots.add(cert).map_err(|e| format!("CA {path:?}: {e}"))?;
                n += 1;
            }
            if n == 0 {
                return Err(format!("CA {path:?} holds no certificate"));
            }
        }
        None => roots = Arc::unwrap_or_clone(crate::connectors::trust::authorities()),
    }
    let builder = rustls::ClientConfig::builder_with_provider(Arc::new(rustls::crypto::ring::default_provider()))
        .with_safe_default_protocol_versions()
        .map_err(|e| e.to_string())?
        .with_root_certificates(roots);
    let config = match (config.str("CLIENT_CERT"), config.str("CLIENT_KEY")) {
        (None, None) => builder.with_no_client_auth(),
        (Some(cert), Some(key)) => {
            let certs: Vec<CertificateDer<'static>> = if cert.contains("-----BEGIN") {
                CertificateDer::pem_slice_iter(cert.as_bytes()).collect::<Result<_, _>>()
            } else {
                CertificateDer::pem_file_iter(&cert)
                    .map_err(|e| format!("CLIENT_CERT {cert:?} cannot be read: {e}"))?
                    .collect::<Result<_, _>>()
            }
            .map_err(|e| format!("CLIENT_CERT holds no PEM certificate: {e}"))?;
            if certs.is_empty() {
                return Err("CLIENT_CERT holds no certificate".into());
            }
            // nothing of the key's text goes into a message
            if !key.contains("-----BEGIN") {
                return Err("CLIENT_KEY is the key's PEM text, given with secret(): it is no path, and never written in a manifest".into());
            }
            let key = PrivateKeyDer::from_pem_slice(key.as_bytes())
                .map_err(|_| "CLIENT_KEY holds no private key in PEM (PKCS#8, PKCS#1 or SEC1)".to_string())?;
            builder
                .with_client_auth_cert(certs, key)
                .map_err(|e| format!("CLIENT_CERT and CLIENT_KEY do not make a client identity: {e}"))?
        }
        (Some(_), None) => return Err("CLIENT_CERT needs CLIENT_KEY, its key, given with secret()".into()),
        (None, Some(_)) => return Err("CLIENT_KEY needs CLIENT_CERT, its certificate".into()),
    };
    Ok(Arc::new(config))
}

/// The OAUTHBEARER token: a client-credentials token, kept for its lifetime
/// less a tenth, a minute at most, as oauth-poll keeps its own, and fetched
/// off the unit's runtime (the HTTP client blocks). It is masked in the
/// trace record as the unit's own. A broker that ends a session when its
/// token expires closes the connection, and the next one logs in with a new
/// token.
fn oauth(holder: &str, token_url: &str, client_id: &str, client_secret: &str, scope: &str) -> OauthCallback {
    let kept: Arc<Mutex<Option<(String, Instant)>>> = Arc::default();
    let (holder, token_url, client_id, client_secret, scope) =
        (holder.to_string(), token_url.to_string(), client_id.to_string(), client_secret.to_string(), scope.to_string());
    Arc::new(move || {
        let kept = kept.clone();
        let (holder, token_url, client_id, client_secret, scope) =
            (holder.clone(), token_url.clone(), client_id.clone(), client_secret.clone(), scope.clone());
        Box::pin(async move {
            if let Some((token, _)) = kept.lock().unwrap().as_ref().filter(|(_, until)| Instant::now() < *until) {
                return Ok(token.clone());
            }
            let (token, life) = tokio::task::spawn_blocking(move || {
                client_credentials::token(&holder, &token_url, &client_id, &client_secret, &scope)
            })
            .await
            .map_err(|e| e.to_string())??;
            *kept.lock().unwrap() = Some((token.clone(), Instant::now() + life));
            Ok(token)
        })
    })
}

#[cfg(test)]
mod tests {
    use serde_json::{json, Map, Value};

    use super::*;

    fn config(pairs: &[(&str, Value)]) -> Config {
        read(given(pairs)).unwrap()
    }

    fn given(pairs: &[(&str, Value)]) -> Map<String, Value> {
        let mut m = Map::new();
        m.insert("BROKERS".into(), json!("b1:9092, b2:9093"));
        for (k, v) in pairs {
            m.insert(k.to_string(), v.clone());
        }
        m
    }

    /// The settings of a connection, as its driver's table reads them.
    fn read(given: Map<String, Value>) -> Result<Config, String> {
        vejas_connector::settings::read("kafka-in", CONNECTION, given, &Default::default())
    }

    fn refused(pairs: &[(&str, Value)]) -> String {
        match read(given(pairs)).and_then(|config| Connection::read(&config)) {
            Ok(_) => panic!("{pairs:?} was taken"),
            Err(e) => e,
        }
    }

    #[test]
    fn a_plaintext_connection_names_its_brokers() {
        let c = Connection::read(&config(&[])).unwrap();
        assert_eq!(c.brokers, vec!["b1:9092", "b2:9093"]);
        assert!(c.tls.is_none() && c.sasl.is_none());
        assert_eq!(c.shown(), "b1:9092,b2:9093 (Plaintext)");
    }

    #[test]
    fn the_manifest_is_refused_with_its_reason() {
        let mut m = Map::new();
        m.insert("SECURITY".into(), json!("SSL"));
        // no Debug on a connection, which holds its secrets: `.err()`
        assert!(read(m).err().unwrap().starts_with("BROKERS is needed"));
        let mut m = Map::new();
        m.insert("BROKERS".into(), json!("b1"));
        assert_eq!(Connection::read(&read(m).unwrap()).err().unwrap(), "BROKERS: \"b1\" is no host:port");
        assert!(refused(&[("SECURITY", json!("TLS"))]).starts_with("SECURITY is PLAINTEXT"));
        assert!(refused(&[("CA", json!("/x.pem"))]).starts_with("CA goes with SECURITY = SSL"));
        assert!(refused(&[("PASSWORD", json!("p"))]).starts_with("PASSWORD goes with SECURITY = SASL"));
        assert!(refused(&[("SECURITY", json!("SASL_PLAINTEXT"))]).starts_with("SASL_MECHANISM required"));
        let gssapi = refused(&[("SECURITY", json!("SASL_PLAINTEXT")), ("SASL_MECHANISM", json!("GSSAPI"))]);
        assert!(gssapi.contains("kcat"), "{gssapi}");
        assert!(refused(&[("SECURITY", json!("SASL_PLAINTEXT")), ("SASL_MECHANISM", json!("SCRAM-SHA-1"))]).contains("not \"SCRAM-SHA-1\""));
        assert_eq!(
            refused(&[("SECURITY", json!("SASL_PLAINTEXT")), ("SASL_MECHANISM", json!("SCRAM-SHA-512")), ("USERNAME", json!("u"))]),
            "PASSWORD required with SASL_MECHANISM = SCRAM-SHA-512"
        );
        assert!(refused(&[
            ("SECURITY", json!("SASL_PLAINTEXT")),
            ("SASL_MECHANISM", json!("OAUTHBEARER")),
            ("TOKEN_URL", json!("http://x/token")),
            ("CLIENT_ID", json!("c")),
        ])
        .starts_with("CLIENT_SECRET required"));
        assert!(refused(&[("SECURITY", json!("SSL")), ("CA", json!("/nowhere/ca.pem"))]).starts_with("CA \"/nowhere/ca.pem\" cannot be read"));
        assert!(refused(&[("SECURITY", json!("SSL")), ("CLIENT_CERT", json!("/x.pem"))]).starts_with("CLIENT_CERT needs CLIENT_KEY"));
    }

    #[test]
    fn a_client_key_is_never_quoted() {
        let key = "MIIEvQIBADANBgkqhkiG9w0BAQEFAASC-not-a-key";
        let e = refused(&[("SECURITY", json!("SSL")), ("CLIENT_CERT", json!("/x.pem")), ("CLIENT_KEY", json!(key))]);
        assert!(!e.contains(key), "{e}");
        let pem = format!("-----BEGIN PRIVATE KEY-----\n{key}\n-----END PRIVATE KEY-----\n");
        let cert = "-----BEGIN CERTIFICATE-----\nMIIB\n-----END CERTIFICATE-----\n";
        let e = refused(&[("SECURITY", json!("SSL")), ("CLIENT_CERT", json!(cert)), ("CLIENT_KEY", json!(pem))]);
        assert!(!e.contains("MIIEvQ"), "{e}");
    }

    #[test]
    fn sasl_with_a_password_or_a_token() {
        let c = Connection::read(&config(&[
            ("SECURITY", json!("sasl_ssl")),
            ("SASL_MECHANISM", json!("scram-sha-256")),
            ("USERNAME", json!("alice")),
            ("PASSWORD", json!("alice-secret")),
        ]))
        .unwrap();
        assert!(c.tls.is_some());
        assert_eq!(c.shown(), "b1:9092,b2:9093 (SaslSsl SCRAM-SHA-256)");
        assert!(!c.shown().contains("alice"));
        let c = Connection::read(&config(&[
            ("SECURITY", json!("SASL_PLAINTEXT")),
            ("SASL_MECHANISM", json!("OAUTHBEARER")),
            ("TOKEN_URL", json!("http://127.0.0.1:1/token")),
            ("CLIENT_ID", json!("c")),
            ("CLIENT_SECRET", json!("s")),
        ]))
        .unwrap();
        assert_eq!(c.shown(), "b1:9092,b2:9093 (SaslPlaintext OAUTHBEARER)");
    }
}
