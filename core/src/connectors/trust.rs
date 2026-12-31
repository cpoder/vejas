//! Whom the runtime trusts when it calls over TLS, how a connector says who
//! it is, and what an error of a certificate says to do.

use std::error::Error;
use std::path::Path;
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};

use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, PrivateKeyDer};
use rustls::{CertificateError, ClientConfig, RootCertStore};
use vejas_connector::settings::{text, Setting};

use super::Config;

/// The settings by which a connector has an authority and a certificate of
/// its own.
pub(crate) const CA: Setting = text(
    "CA",
    "a PEM file of the authority that signed the system's certificate; the public ones and the machine's when unset",
);
pub(crate) const CLIENT_CERT: Setting = text("CLIENT_CERT", "the client certificate of mutual TLS, a PEM file or its text");
pub(crate) const CLIENT_KEY: Setting = text("CLIENT_KEY", "its key, the PEM text given with secret()");
pub(crate) const SETTINGS: &[Setting] = &[CA, CLIENT_CERT, CLIENT_KEY];
/// Their names: what only a connection over TLS reads.
pub(crate) const TLS_ONLY: [&str; 3] = [CA.name, CLIENT_CERT.name, CLIENT_KEY.name];

/// The first of them that a manifest gives.
fn given(config: &Config) -> Option<&'static str> {
    TLS_ONLY.into_iter().find(|name| config.value(name).is_some())
}

/// What is wrong with them that no file read later changes. `tls`: the
/// connector calls over TLS; else `over` says what would read them.
pub(crate) fn refused(config: &Config, tls: bool, over: &str) -> Result<(), String> {
    let Some(name) = given(config) else { return Ok(()) };
    if !tls {
        return Err(format!("{name} goes with {over} nothing would read it"));
    }
    match (config.str(CLIENT_CERT.name), config.str(CLIENT_KEY.name)) {
        (Some(_), None) => Err("CLIENT_CERT needs CLIENT_KEY, its key, given with secret()".into()),
        (None, Some(_)) => Err("CLIENT_KEY needs CLIENT_CERT, its certificate".into()),
        // nothing of the key's text goes into a message
        (Some(_), Some(key)) if !key.contains("-----BEGIN") => {
            Err("CLIENT_KEY is the key's PEM text, given with secret(): it is no path, and never written in a manifest".into())
        }
        _ => Ok(()),
    }
}

/// [`refused`] of the settings of a connector that calls `urls`: they are
/// refused when none of them would read them.
pub(crate) fn refused_of(config: &Config, urls: &[&str]) -> Result<(), String> {
    let plain = |url: &&str| url::Url::parse(url).is_ok_and(|url| url.scheme() == "http");
    refused(config, !urls.iter().all(plain), "https://: over http://")
}

/// The client config of a connector: of its `CA` or else the authorities of
/// [`authorities`], and with its client certificate (`CLIENT_CERT`, a PEM
/// file or its text) and key (`CLIENT_KEY`, the PEM text). The files are read
/// at each call.
pub(crate) fn tls(config: &Config) -> Result<Arc<ClientConfig>, String> {
    if given(config).is_none() {
        return Ok(default_tls());
    }
    refused(config, true, "")?;
    let builder = builder()?.with_root_certificates(roots(config)?);
    let (Some(cert), Some(key)) = (config.str(CLIENT_CERT.name), config.str(CLIENT_KEY.name)) else {
        return Ok(Arc::new(builder.with_no_client_auth()));
    };
    let inline = cert.contains("-----BEGIN");
    let certs: Vec<CertificateDer<'static>> = if inline {
        CertificateDer::pem_slice_iter(cert.as_bytes()).collect::<Result<_, _>>()
    } else {
        CertificateDer::pem_file_iter(&cert)
            .map_err(|e| format!("CLIENT_CERT {cert:?} cannot be read: {e}"))?
            .collect::<Result<_, _>>()
    }
    // the error of a PEM reader may quote a line of what it read
    .map_err(|_| "CLIENT_CERT holds no PEM certificate".to_string())?;
    if certs.is_empty() {
        return Err("CLIENT_CERT holds no certificate".into());
    }
    let key = PrivateKeyDer::from_pem_slice(key.as_bytes())
        .map_err(|_| "CLIENT_KEY holds no private key in PEM (PKCS#8, PKCS#1 or SEC1)".to_string())?;
    builder
        .with_client_auth_cert(certs, key)
        .map(Arc::new)
        .map_err(|e| {
            let file = if inline { String::new() } else { format!(" {cert:?}") };
            format!("CLIENT_CERT{file} and CLIENT_KEY do not make a client identity: {e}")
        })
}

/// Who signs the certificate of a connector's system: its `CA` alone, or
/// else [`authorities`].
fn roots(config: &Config) -> Result<RootCertStore, String> {
    let Some(path) = config.str(CA.name) else { return Ok(Arc::unwrap_or_clone(authorities())) };
    let mut roots = RootCertStore::empty();
    for cert in CertificateDer::pem_file_iter(&path).map_err(|e| format!("CA {path:?} cannot be read: {e}"))? {
        let cert = cert.map_err(|e| format!("CA {path:?} holds no PEM certificate: {e}"))?;
        roots.add(cert).map_err(|e| format!("CA {path:?}: {e}"))?;
    }
    if roots.is_empty() {
        return Err(format!("CA {path:?} holds no certificate"));
    }
    Ok(roots)
}

fn builder() -> Result<rustls::ConfigBuilder<ClientConfig, rustls::WantsVerifier>, String> {
    ClientConfig::builder_with_provider(Arc::new(rustls::crypto::ring::default_provider()))
        .with_safe_default_protocol_versions()
        .map_err(|e| e.to_string())
}

/// What the HTTP requests of a connector are for, and how their agent is set.
#[derive(Clone, Copy, Debug, PartialEq)]
pub(crate) enum Calls {
    /// http-poll, oauth-poll and the probes.
    Poll,
    /// The calls a flow makes (ADR-0032).
    Call,
    /// The call of an approved action, sent once (ADR-0045). A request without
    /// a body that a kept connection took and then ended would be sent again on
    /// a new one: this agent keeps none.
    Act,
    /// A sink's, which waits this long for a connection.
    Sink(Duration),
}

impl Calls {
    /// An agent of this use, over `tls`. None follows a redirect: ureq would
    /// take every header but `Authorization` to wherever the answer points.
    pub(crate) fn agent(self, tls: Arc<ClientConfig>) -> ureq::Agent {
        let agent = ureq::AgentBuilder::new().tls_config(tls).redirects(0).user_agent("vejas");
        match self {
            Calls::Poll => agent.timeout(Duration::from_secs(30)),
            Calls::Call => agent,
            Calls::Act => agent.max_idle_connections(0),
            Calls::Sink(connect) => agent.timeout_connect(connect),
        }
        .build()
    }
}

/// How long an agent made from a connector's files serves.
const SERVES: Duration = Duration::from_secs(3600);
/// The most agents kept; past it, the oldest leaves.
const MOST_KEPT: usize = 32;

/// What an agent is made from: its use and the texts of the three settings.
/// Two connectors share one only when they are the same in all of these.
type Made = (Calls, [Option<String>; 3]);

struct Kept {
    of: Made,
    agent: ureq::Agent,
    /// When its files were read last.
    read: Instant,
    /// They are read again a minute after that, not an hour: they made none,
    /// or a certificate has been refused since.
    soon: bool,
    /// When the log last said that they could not serve.
    said: Option<Instant>,
}

static KEPT: Mutex<Vec<Kept>> = Mutex::new(Vec::new());

fn kept() -> std::sync::MutexGuard<'static, Vec<Kept>> {
    KEPT.lock().unwrap_or_else(std::sync::PoisonError::into_inner)
}

/// The agent of a connector's requests: `plain`, when it gives none of the
/// three; else one made from them, which serves an hour and is then made
/// again from the files as they are. Files that make none then (a certificate
/// renewed before its key is in the secret store) leave the one that is there:
/// it serves on, and they are read again a minute later. So they are once a
/// certificate was refused ([`refused_one`]).
pub(crate) fn agent(config: &Config, calls: Calls, plain: &ureq::Agent) -> Result<ureq::Agent, String> {
    agent_for(SERVES, false, config, calls, plain)
}

/// [`agent`] for a connector that starts: its files are read, whatever was
/// made from them before.
pub(crate) fn agent_at_start(config: &Config, calls: Calls, plain: &ureq::Agent) -> Result<ureq::Agent, String> {
    agent_for(SERVES, true, config, calls, plain)
}

fn agent_for(serves: Duration, anew: bool, config: &Config, calls: Calls, plain: &ureq::Agent) -> Result<ureq::Agent, String> {
    if given(config).is_none() {
        return Ok(plain.clone());
    }
    let made = (calls, TLS_ONLY.map(|name| config.str(name)));
    let serves_yet = |it: &Kept| it.read.elapsed() < if it.soon { serves / 60 } else { serves };
    if let Some(it) = kept().iter().find(|it| it.of == made && !anew && serves_yet(it)) {
        return Ok(it.agent.clone());
    }
    // the files are read with nothing held
    let read = tls(config);
    let now = Instant::now();
    let mut kept = kept();
    let there = kept.iter().position(|it| it.of == made);
    let agent = match (read, there) {
        (Ok(tls), _) => calls.agent(tls),
        (Err(why), None) => return Err(why),
        (Err(why), Some(at)) => {
            let it = &mut kept[at];
            (it.read, it.soon) = (now, true);
            if it.said.is_none_or(|said| now - said >= serves) {
                it.said = Some(now);
                eprintln!("[vejas] {why}. The files read before serve on");
            }
            return Ok(it.agent.clone());
        }
    };
    if let Some(at) = there {
        kept.remove(at);
    } else if kept.len() >= MOST_KEPT {
        kept.remove(0);
    }
    kept.push(Kept { of: made, agent: agent.clone(), read: now, soon: false, said: None });
    Ok(agent)
}

/// The public authorities that the binary carries, and beside them those of
/// the machine's store, or of the file or folders that `SSL_CERT_FILE` and
/// `SSL_CERT_DIR` name. Read once, at the first use.
pub(crate) fn authorities() -> Arc<RootCertStore> {
    static READ: OnceLock<Arc<RootCertStore>> = OnceLock::new();
    READ.get_or_init(|| {
        let file = std::env::var_os("SSL_CERT_FILE").and_then(|file| unusable(Path::new(&file)));
        let folders = std::env::var_os("SSL_CERT_DIR").unwrap_or_default();
        for why in file.into_iter().chain(std::env::split_paths(&folders).filter_map(|folder| barren(&folder))) {
            eprintln!("[vejas] {why}. Without it, the public authorities serve");
        }
        Arc::new(beside_public(rustls_native_certs::load_native_certs().certs))
    })
    .clone()
}

fn beside_public(found: Vec<CertificateDer<'static>>) -> RootCertStore {
    let mut roots = RootCertStore::empty();
    roots.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
    roots.add_parsable_certificates(found);
    roots
}

/// What the log says of an `SSL_CERT_FILE` that gives no authority.
fn unusable(file: &Path) -> Option<String> {
    let why = match CertificateDer::pem_file_iter(file) {
        Err(e) => format!("cannot be read: {e}"),
        Ok(mut certificates) => match certificates.next() {
            Some(Ok(_)) => return None,
            Some(Err(e)) => format!("holds no PEM certificate: {e}"),
            None => "holds no certificate".into(),
        },
    };
    Some(format!("SSL_CERT_FILE {file:?} {why}"))
}

/// What the log says of a folder of `SSL_CERT_DIR` that gives none.
fn barren(folder: &Path) -> Option<String> {
    let found = rustls_native_certs::load_certs_from_paths(None, Some(folder));
    if folder.as_os_str().is_empty() || !found.certs.is_empty() {
        return None;
    }
    let why = found.errors.first().map_or_else(|| "it holds no certificate".to_string(), ToString::to_string);
    Some(format!("SSL_CERT_DIR {folder:?} gives no authority: {why}"))
}

/// The client config of a connection that has no `CA` of its own.
pub(crate) fn default_tls() -> Arc<ClientConfig> {
    static MADE: OnceLock<Arc<ClientConfig>> = OnceLock::new();
    MADE.get_or_init(|| {
        let builder = builder().expect("ring has the default protocol versions");
        Arc::new(builder.with_root_certificates(authorities()).with_no_client_auth())
    })
    .clone()
}

/// The TLS error that `error` is, or that one of its causes is.
fn of_tls<'a>(mut error: &'a (dyn Error + 'static)) -> Option<&'a rustls::Error> {
    loop {
        if let Some(tls) = error.downcast_ref::<rustls::Error>() {
            return Some(tls);
        }
        // an io::Error gives its inner error's cause, not the inner error
        error = match error.downcast_ref::<std::io::Error>().and_then(|io| io.get_ref()) {
            Some(inner) => inner,
            None => error.source()?,
        };
    }
}

/// A call ended with `error`. When it is one side's certificate that the other
/// refused, the files may have been renewed since they were read: each kept
/// agent reads its own again at its next call, once a minute at most.
pub(crate) fn refused_one(error: &(dyn Error + 'static)) {
    if is_a_refusal(error) {
        kept().iter_mut().for_each(|it| it.soon = true);
    }
}

/// The alert of the other side may be about another thing than a certificate:
/// a reading for nothing costs little.
fn is_a_refusal(error: &(dyn Error + 'static)) -> bool {
    matches!(of_tls(error), Some(rustls::Error::AlertReceived(_) | rustls::Error::InvalidCertificate(_)))
}

/// What `error`, or one of its causes, says to do when it is about the
/// certificate of the system called. Nothing of the certificate is quoted.
pub(crate) fn said(error: &(dyn Error + 'static)) -> Option<&'static str> {
    let rustls::Error::InvalidCertificate(why) = of_tls(error)? else { return None };
    use CertificateError as C;
    Some(match why {
        C::UnknownIssuer => "its certificate is signed by no authority this runtime knows: name it with CA in the connector, or for every connection with SSL_CERT_FILE; if that is done, the system does not send its intermediate certificate",
        // webpki's word for a server's certificate that says `CA:TRUE`
        C::Other(other) if format!("{other:?}").contains("CaUsedAsEndEntity") => {
            "its certificate is an authority's own (CA:TRUE), which is refused as a server's: give the system one with CA:FALSE"
        }
        C::NotValidForName | C::NotValidForNameContext { .. } => "its certificate is for another name than the one called",
        C::Expired | C::ExpiredContext { .. } => "its certificate has ended",
        C::NotValidYet | C::NotValidYetContext { .. } => "its certificate is not valid yet",
        _ => return None,
    })
}

/// A TLS listener of the tests, with the pairs of `tests/tls`.
#[cfg(test)]
pub(crate) mod testing {
    use std::io::{Read as _, Write as _};
    use std::sync::Arc;

    use rustls::pki_types::pem::PemObject;
    use rustls::pki_types::{CertificateDer, PrivateKeyDer};
    use rustls::server::WebPkiClientVerifier;
    use rustls::{RootCertStore, ServerConfig, ServerConnection, StreamOwned};

    pub(crate) const ROOT: &str = include_str!("../tests/tls/ca.pem");
    pub(crate) const SERVER: (&str, &str) = (include_str!("../tests/tls/server.pem"), include_str!("../tests/tls/server-key.pem"));
    pub(crate) const CLIENT_CA: &str = include_str!("../tests/tls/client-ca.pem");

    pub(crate) const CLIENT: (&str, &str) = (include_str!("../tests/tls/client.pem"), include_str!("../tests/tls/client-key.pem"));
    pub(crate) const STRANGER: (&str, &str) = (include_str!("../tests/tls/stranger.pem"), include_str!("../tests/tls/stranger-key.pem"));

    /// The path of a file of `tests/tls`.
    pub(crate) fn file(name: &str) -> String {
        format!("{}/src/tests/tls/{name}", env!("CARGO_MANIFEST_DIR"))
    }

    /// Signed by themselves: `CA:TRUE`, as `openssl req -x509` makes one, and
    /// `CA:FALSE`.
    pub(crate) const SELF_CA: (&str, &str) = (include_str!("../tests/tls/self-ca.pem"), include_str!("../tests/tls/self-ca-key.pem"));
    pub(crate) const SELF: (&str, &str) = (include_str!("../tests/tls/self.pem"), include_str!("../tests/tls/self-key.pem"));

    pub(crate) const HTTP_OK: &[u8] = b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok";
    /// An MQTT broker's CONNACK: taken, no session.
    pub(crate) const CONNACK: &[u8] = &[0x20, 0x02, 0x00, 0x00];

    pub(crate) fn certificates(pem: &str) -> Vec<CertificateDer<'static>> {
        CertificateDer::pem_slice_iter(pem.as_bytes()).collect::<Result<_, _>>().unwrap()
    }

    /// The port of a listener on `address` that answers `answer` to what each
    /// connection sends first. `clients`: the authority of the certificate it
    /// asks a client for.
    pub(crate) fn serve(address: &str, pair: (&str, &str), clients: Option<&str>, answer: &'static [u8]) -> u16 {
        serve_each(address, pair, clients, move |stream| {
            let mut first = [0u8; 4096];
            // a connection serves as many requests as it is sent
            while stream.read(&mut first).is_ok_and(|n| n > 0) && stream.write_all(answer).is_ok() {
                let _ = stream.flush();
            }
        })
    }

    /// The port of a listener on `address` that gives each of its connections
    /// to `each`, then closes it as TLS does.
    pub(crate) fn serve_each(
        address: &str,
        pair: (&str, &str),
        clients: Option<&str>,
        each: impl Fn(&mut StreamOwned<ServerConnection, std::net::TcpStream>) + Send + Sync + 'static,
    ) -> u16 {
        let provider = Arc::new(rustls::crypto::ring::default_provider());
        let builder = ServerConfig::builder_with_provider(provider.clone()).with_safe_default_protocol_versions().unwrap();
        let builder = match clients {
            None => builder.with_no_client_auth(),
            Some(authority) => {
                let mut roots = RootCertStore::empty();
                roots.add_parsable_certificates(certificates(authority));
                let verifier = WebPkiClientVerifier::builder_with_provider(Arc::new(roots), provider).build().unwrap();
                builder.with_client_cert_verifier(verifier)
            }
        };
        let key = PrivateKeyDer::from_pem_slice(pair.1.as_bytes()).unwrap();
        let config = Arc::new(builder.with_single_cert(certificates(pair.0), key).unwrap());
        let listener = std::net::TcpListener::bind((address, 0)).unwrap();
        let port = listener.local_addr().unwrap().port();
        let each = Arc::new(each);
        std::thread::spawn(move || {
            for socket in listener.incoming().flatten() {
                let (config, each) = (config.clone(), each.clone());
                std::thread::spawn(move || {
                    socket.set_read_timeout(Some(std::time::Duration::from_secs(5))).unwrap();
                    let mut stream = StreamOwned::new(ServerConnection::new(config).unwrap(), socket);
                    each(&mut stream);
                    stream.conn.send_close_notify();
                    let _ = stream.flush();
                });
            }
        });
        port
    }
}

#[cfg(test)]
mod tests {
    use super::testing::*;
    use super::*;

    #[test]
    fn what_is_found_is_trusted_beside_the_public_authorities() {
        let public = beside_public(Vec::new()).len();
        assert!(public > 50);
        assert_eq!(beside_public(certificates(ROOT)).len(), public + 1);
        // one that does not parse is passed over
        assert_eq!(beside_public(vec![CertificateDer::from(vec![1, 2, 3])]).len(), public);
    }

    #[test]
    fn an_ssl_cert_file_that_gives_nothing_is_said_with_its_path() {
        let dir = std::env::temp_dir().join(format!("vejas-trust-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let file = |name: &str, text: &str| {
            std::fs::write(dir.join(name), text).unwrap();
            dir.join(name)
        };
        assert_eq!(unusable(&file("ca.pem", ROOT)), None);
        let empty = unusable(&file("empty.pem", "nothing")).unwrap();
        assert!(empty.contains("empty.pem") && empty.contains("holds no certificate"), "{empty}");
        let cut = unusable(&file("cut.pem", "-----BEGIN CERTIFICATE-----\nMIIB\n")).unwrap();
        assert!(cut.contains("cut.pem") && cut.contains("holds no PEM certificate"), "{cut}");
        let gone = unusable(&dir.join("gone.pem")).unwrap();
        assert!(gone.contains("gone.pem") && gone.contains("cannot be read"), "{gone}");
        // a folder of SSL_CERT_DIR: one file with a certificate is enough
        assert_eq!(barren(&dir), None);
        std::fs::remove_file(dir.join("ca.pem")).unwrap();
        let cut = barren(&dir).unwrap();
        assert!(cut.starts_with(&format!("SSL_CERT_DIR {dir:?} gives no authority: ")), "{cut}");
        std::fs::remove_file(dir.join("cut.pem")).unwrap();
        assert!(barren(&dir).unwrap().ends_with("it holds no certificate"));
        let gone = barren(&dir.join("gone")).unwrap();
        assert!(gone.contains("No such file"), "{gone}");
        // what an unset variable gives
        assert_eq!(barren(Path::new("")), None);
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn a_system_of_an_unknown_authority_is_named_with_what_to_do() {
        let port = serve("127.0.0.1", SERVER, None, HTTP_OK);
        let url = format!("https://localhost:{port}/orders?token=sealed");
        let why = crate::connectors::http_request("GET", &url, &[], None).unwrap_err();
        assert!(why.contains(&format!("localhost:{port}: its certificate is signed by no authority")), "{why}");
        assert!(!why.contains("sealed") && !why.contains("BEGIN"), "{why}");
    }

    fn config(settings: serde_json::Value) -> Config {
        vejas_connector::Config(settings.as_object().cloned().unwrap())
    }

    /// One at a time for the tests that count on what [`KEPT`] holds.
    fn alone() -> std::sync::MutexGuard<'static, ()> {
        static ALONE: Mutex<()> = Mutex::new(());
        ALONE.lock().unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// GET `url` as http-poll does with `settings`, the agent kept `serves`.
    fn get_within(serves: Duration, settings: &Config, url: &str) -> Result<u16, String> {
        let agent = agent_for(serves, false, settings, Calls::Poll, &Calls::Poll.agent(default_tls()))?;
        match agent.get(url).call() {
            Ok(response) => Ok(response.status()),
            Err(ureq::Error::Status(code, _)) => Ok(code),
            Err(ureq::Error::Transport(t)) => Err(said(&t).map_or_else(|| t.to_string(), str::to_string)),
        }
    }

    fn get(settings: serde_json::Value, url: &str) -> Result<u16, String> {
        get_within(SERVES, &config(settings), url)
    }

    #[test]
    fn a_connector_s_ca_alone_says_who_signs_and_serves_no_other() {
        let port = serve("127.0.0.1", SERVER, None, HTTP_OK);
        let url = format!("https://localhost:{port}/");
        assert_eq!(get(serde_json::json!({"CA": file("ca.pem")}), &url), Ok(200));
        // the same host and port, the one CA's connection still open
        for settings in [serde_json::json!({}), serde_json::json!({"CA": file("client-ca.pem")})] {
            let why = get(settings, &url).unwrap_err();
            assert!(why.contains("no authority"), "{why}");
        }
        // neither the public authorities nor the machine's
        assert_eq!(roots(&config(serde_json::json!({"CA": file("ca.pem")}))).unwrap().len(), 1);
    }

    #[test]
    fn a_self_signed_certificate_is_taken_unless_it_is_an_authority_s_own() {
        let url = |pair| format!("https://localhost:{}/", serve("127.0.0.1", pair, None, HTTP_OK));
        assert_eq!(get(serde_json::json!({"CA": file("self.pem")}), &url(SELF)), Ok(200));
        let own = url(SELF_CA);
        for settings in [serde_json::json!({"CA": file("self-ca.pem")}), serde_json::json!({})] {
            let why = get(settings, &own).unwrap_err();
            assert!(why.contains("authority's own (CA:TRUE)") && why.contains("CA:FALSE"), "{why}");
        }
    }

    #[test]
    fn a_sink_of_another_protocol_asks_its_health_without_its_broker_s_ca() {
        let port = serve("127.0.0.1", SERVER, None, HTTP_OK);
        let url = format!("https://localhost:{port}/");
        let settings = config(serde_json::json!({"HEALTH_URL": url, "CA": file("ca.pem")}));
        let asked = |driver| crate::connectors::answer::sink_health(driver, &settings).unwrap().unwrap()();
        assert_eq!(asked("http-out"), Ok(()));
        for driver in ["mqtt-out", "kafka-out"] {
            let why = asked(driver).unwrap_err();
            assert!(why.contains("no authority"), "{driver}: {why}");
        }
    }

    #[test]
    fn a_name_the_certificate_has_not_says_so() {
        let port = serve("127.0.0.2", SERVER, None, HTTP_OK);
        let why = get(serde_json::json!({"CA": file("ca.pem")}), &format!("https://127.0.0.2:{port}/")).unwrap_err();
        assert!(why.contains("another name"), "{why}");
    }

    #[test]
    fn a_client_pair_is_presented_and_only_its_own_is_taken() {
        let port = serve("127.0.0.1", SERVER, Some(CLIENT_CA), HTTP_OK);
        let url = format!("https://localhost:{port}/");
        let pair = |cert: &str, key: &str| serde_json::json!({"CA": file("ca.pem"), "CLIENT_CERT": cert, "CLIENT_KEY": key});
        assert_eq!(get(pair(&file("client.pem"), CLIENT.1), &url), Ok(200));
        assert_eq!(get(pair(CLIENT.0, CLIENT.1), &url), Ok(200));
        assert!(get(serde_json::json!({"CA": file("ca.pem")}), &url).is_err());
        assert!(get(pair(STRANGER.0, STRANGER.1), &url).is_err());
    }

    #[test]
    fn files_renewed_are_read_again_when_the_agent_has_served() {
        let _alone = alone();
        let dir = std::env::temp_dir().join(format!("vejas-renewal-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let ca = dir.join("ca.pem");
        let write = |name: &str| std::fs::copy(file(name), &ca).unwrap();
        let port = serve("127.0.0.1", SERVER, None, HTTP_OK);
        let url = format!("https://localhost:{port}/");
        let settings = config(serde_json::json!({"CA": ca.to_str().unwrap()}));
        let serves = Duration::from_millis(300);
        write("client-ca.pem");
        assert!(get_within(serves, &settings, &url).is_err());
        write("ca.pem");
        // the agent that serves is not made again yet
        assert!(get_within(Duration::from_secs(3600), &settings, &url).is_err());
        std::thread::sleep(serves);
        assert_eq!(get_within(serves, &settings, &url), Ok(200));
        // a file that is gone, or half written, leaves the agent that serves
        std::fs::remove_file(&ca).unwrap();
        std::thread::sleep(serves);
        assert_eq!(get_within(serves, &settings, &url), Ok(200));
        // and is read again soon after: this one signs no longer
        write("client-ca.pem");
        std::thread::sleep(serves / 60);
        assert!(get_within(serves, &settings, &url).is_err());
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn a_refused_certificate_has_the_files_read_again_at_the_next_call() {
        let _alone = alone();
        let dir = std::env::temp_dir().join(format!("vejas-refused-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let ca = dir.join("ca.pem");
        let write = |name: &str| std::fs::copy(file(name), &ca).unwrap();
        let port = serve("127.0.0.1", SERVER, None, HTTP_OK);
        let url = format!("https://localhost:{port}/");
        let settings = config(serde_json::json!({"CA": ca.to_str().unwrap()}));
        // the minute is half a second here
        let serves = Duration::from_secs(30);
        let ask = || {
            let agent = agent_for(serves, false, &settings, Calls::Poll, &Calls::Poll.agent(default_tls())).unwrap();
            crate::connectors::http_client::http_request_within(&agent, "GET", &url, &[], None, 64).map(|(code, _)| code)
        };
        write("client-ca.pem");
        assert!(ask().unwrap_err().contains("signed by no authority"));
        write("ca.pem");
        assert!(ask().is_err(), "once a minute at most");
        std::thread::sleep(serves / 60);
        assert_eq!(ask(), Ok(200));
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn a_connector_that_starts_and_a_test_of_it_read_the_files() {
        let _alone = alone();
        let dir = std::env::temp_dir().join(format!("vejas-starts-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let ca = dir.join("ca.pem");
        let write = |name: &str| std::fs::copy(file(name), &ca).unwrap();
        let port = serve("127.0.0.1", SERVER, None, HTTP_OK);
        let url = format!("https://localhost:{port}/");
        let settings = config(serde_json::json!({"CA": ca.to_str().unwrap()}));
        write("ca.pem");
        assert_eq!(get_within(SERVES, &settings, &url), Ok(200));
        write("client-ca.pem");
        assert_eq!(get_within(SERVES, &settings, &url), Ok(200));
        let tested = || crate::connectors::http_client::probe_agent(&settings).map(|agent| agent.get(&url).call().is_ok());
        assert_eq!(tested(), Ok(false));
        let starts = || agent_at_start(&settings, Calls::Poll, &Calls::Poll.agent(default_tls()));
        assert!(starts().unwrap().get(&url).call().is_err());
        assert!(get_within(SERVES, &settings, &url).is_err());
        // files that make none: a start goes on with what is there, a test says so
        write("ca.pem");
        starts().unwrap();
        std::fs::write(&ca, "").unwrap();
        assert!(starts().unwrap().get(&url).call().is_ok());
        assert!(tested().unwrap_err().contains("holds no certificate"));
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn a_certificate_renewed_with_another_key_leaves_the_pair_that_serves() {
        let _alone = alone();
        let dir = std::env::temp_dir().join(format!("vejas-pair-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let cert = dir.join("client.pem");
        std::fs::write(&cert, CLIENT.0).unwrap();
        let port = serve("127.0.0.1", SERVER, Some(CLIENT_CA), HTTP_OK);
        let url = format!("https://localhost:{port}/");
        let of = |key: &str| config(serde_json::json!({"CA": file("ca.pem"), "CLIENT_CERT": cert.to_str().unwrap(), "CLIENT_KEY": key}));
        let serves = Duration::from_millis(300);
        assert_eq!(get_within(serves, &of(CLIENT.1), &url), Ok(200));
        std::fs::write(&cert, STRANGER.0).unwrap();
        std::thread::sleep(serves);
        assert_eq!(get_within(serves, &of(CLIENT.1), &url), Ok(200));
        // a connector that starts then has no pair to go on with
        let why = get_within(serves, &of(&format!("{}\n", CLIENT.1)), &url).unwrap_err();
        assert!(why.contains("client.pem\" and CLIENT_KEY do not make a client identity"), "{why}");
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn past_32_the_oldest_agent_leaves() {
        let _alone = alone();
        let text = std::fs::read_to_string(file("ca.pem")).unwrap();
        let dir = std::env::temp_dir().join(format!("vejas-kept-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let plain = Calls::Sink(Duration::from_secs(9)).agent(default_tls());
        let paths: Vec<String> = (0..=MOST_KEPT)
            .map(|n| {
                let path = dir.join(format!("ca-{n}.pem"));
                std::fs::write(&path, &text).unwrap();
                path.to_str().unwrap().to_string()
            })
            .collect();
        for path in &paths {
            agent(&config(serde_json::json!({"CA": path})), Calls::Sink(Duration::from_secs(9)), &plain).unwrap();
        }
        let kept = kept();
        let holds = |path: &String| kept.iter().any(|it| it.of.1[0].as_ref() == Some(path));
        assert!(kept.len() <= MOST_KEPT);
        assert!(!holds(&paths[0]) && holds(&paths[MOST_KEPT]));
        drop(kept);
        std::fs::remove_dir_all(&dir).unwrap();
    }

    /// What `driver` says as it starts with `settings` beside its own.
    fn started(driver: &str, settings: serde_json::Value) -> String {
        let (mut given, over) = match driver {
            "mqtt-in" | "mqtt-out" => (serde_json::json!({"BROKER": "localhost:1", "TOPIC": "t", "SUBJECT": "s", "TLS": true}), ""),
            "http-poll" => (serde_json::json!({"URL": "https://localhost:1/", "SUBJECT": "s"}), "URL"),
            "http-out" => (serde_json::json!({"URL": "https://localhost:1/", "SUBJECT": "s"}), "URL"),
            _ => (
                serde_json::json!({"TOKEN_URL": "https://localhost:1/t", "BASE_URL": "https://localhost:1", "CLIENT_ID": "c",
                    "CLIENT_SECRET": "s", "SUBJECT": "s", "ENDPOINTS": ["/a"]}),
                "BASE_URL",
            ),
        };
        let given = given.as_object_mut().unwrap();
        // "beside http://": every address it calls
        if settings.get("plain").is_some() {
            match over {
                "" => drop(given.insert("TLS".into(), false.into())),
                _ => given.values_mut().for_each(|v| {
                    if let Some(rest) = v.as_str().and_then(|v| v.strip_prefix("https://")) {
                        *v = format!("http://{rest}").into();
                    }
                }),
            }
        }
        given.extend(settings.as_object().unwrap().clone().into_iter().filter(|(name, _)| name != "plain"));
        let connector = crate::connectors::driver_for(driver).unwrap();
        let config = vejas_connector::settings::read(driver, connector.settings(), given.clone(), &Default::default()).unwrap();
        let ctx = crate::connectors::Ctx {
            name: "u".into(),
            place: "u".into(),
            nats_url: "nats://127.0.0.1:1".into(),
            stream: "VEJAS".into(),
            subj_root: "vx".into(),
            config,
            running: Default::default(),
            host: crate::connectors::host(),
            acts: Default::default(),
            health: None,
            durable_as: None,
            load: vejas_connector::durable::Load::now(),
        };
        connector.run(&ctx).unwrap_err()
    }

    /// The refusals of rules 2 and 3, each asked of every driver.
    fn cases() -> Vec<(serde_json::Value, &'static str)> {
        vec![
            (serde_json::json!({"plain": true, "CA": "/x.pem"}), "CA goes with "),
            (serde_json::json!({"plain": true, "CLIENT_KEY": "k"}), "CLIENT_KEY goes with "),
            (serde_json::json!({"CLIENT_CERT": "/x.pem"}), "CLIENT_CERT needs CLIENT_KEY"),
            (serde_json::json!({"CLIENT_KEY": "k"}), "CLIENT_KEY needs CLIENT_CERT"),
            (serde_json::json!({"CLIENT_CERT": "/x.pem", "CLIENT_KEY": "/secret/key.pem"}), "CLIENT_KEY is the key's PEM text"),
            (serde_json::json!({"CA": "/nowhere/ca.pem"}), "CA \"/nowhere/ca.pem\" cannot be read"),
        ]
    }

    #[test]
    fn every_driver_refuses_what_it_cannot_use_as_it_starts() {
        for driver in ["http-poll", "oauth-poll", "http-out", "mqtt-in", "mqtt-out"] {
            for (settings, starts) in cases() {
                let why = started(driver, settings.clone());
                assert!(why.starts_with(starts), "{driver} {settings}: {why}");
                assert!(!why.contains("/secret/key.pem"), "{why}");
            }
        }
    }

    #[test]
    fn a_service_refuses_what_it_cannot_use_at_its_call() {
        for (mut settings, starts) in cases() {
            let plain = settings.as_object_mut().unwrap().remove("plain").is_some();
            settings["URL"] = if plain { "http://localhost:1/".into() } else { "https://localhost:1/".into() };
            let failure = crate::connectors::answer::call("get", "http-rpc", &config(settings), &Default::default(), None).unwrap_err();
            assert!(failure.error.starts_with(&format!("get: {starts}")), "{}", failure.error);
            // files may be written by a later delivery, the rest may not
            assert_eq!(failure.retry, starts.starts_with("CA \""), "{}", failure.error);
        }
    }

    #[test]
    fn a_service_calls_and_asks_its_health_with_its_own_ca() {
        let port = serve("127.0.0.1", SERVER, None, HTTP_OK);
        let url = format!("https://localhost:{port}/");
        let settings = config(serde_json::json!({"URL": url, "HEALTH_URL": url, "CA": file("ca.pem")}));
        let answer = crate::connectors::answer::call("get", "http-rpc", &settings, &Default::default(), None).unwrap();
        assert_eq!(answer["status"], 200);
        let health = crate::connectors::answer::health(&settings, 5000, true).unwrap().unwrap();
        assert_eq!(health(), Ok(()));
    }

    #[test]
    fn no_error_of_a_client_pair_tells_its_key() {
        let of = |cert: &str, key: &str| tls(&config(serde_json::json!({"CLIENT_CERT": cert, "CLIENT_KEY": key}))).unwrap_err();
        let cut = "-----BEGIN PRIVATE KEY-----\nMIGHAgEAMBMG-not-a-key\n-----END PRIVATE KEY-----\n";
        for why in [
            of(CLIENT.0, cut),
            // another certificate's key
            of(CLIENT.0, STRANGER.1),
            // the two swapped
            of(CLIENT.1, CLIENT.0),
            of("/nowhere/cert.pem", CLIENT.1),
        ] {
            for line in [cut, CLIENT.1, STRANGER.1].iter().flat_map(|k| k.lines()).filter(|l| !l.starts_with("---")) {
                assert!(!why.contains(line), "{why}");
            }
        }
    }

    #[test]
    fn a_certificate_s_error_says_what_to_do_and_no_other_does() {
        let of = |e: rustls::Error| {
            let io = std::io::Error::new(std::io::ErrorKind::InvalidData, e);
            said(&io)
        };
        let unknown = of(rustls::Error::InvalidCertificate(CertificateError::UnknownIssuer)).unwrap();
        assert!(unknown.contains("CA in the connector") && unknown.contains("SSL_CERT_FILE"), "{unknown}");
        assert!(of(rustls::Error::InvalidCertificate(CertificateError::NotValidForName)).unwrap().contains("another name"));
        assert!(of(rustls::Error::InvalidCertificate(CertificateError::Expired)).unwrap().contains("has ended"));
        assert_eq!(of(rustls::Error::HandshakeNotComplete), None);
        assert_eq!(said(&std::io::Error::other("reset")), None);

        let refused = |e: rustls::Error| is_a_refusal(&std::io::Error::other(e));
        assert!(refused(rustls::Error::InvalidCertificate(CertificateError::Expired)));
        // the system's word on the client's certificate
        assert!(refused(rustls::Error::AlertReceived(rustls::AlertDescription::CertificateExpired)));
        assert!(!refused(rustls::Error::HandshakeNotComplete) && !is_a_refusal(&std::io::Error::other("reset")));
    }
}
