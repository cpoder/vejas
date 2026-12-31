//! The listener's own TLS (ADR-0050): with `VEJAS_TLS_CERT_FILE` and
//! `VEJAS_TLS_KEY_FILE`, the port of the panel, the API and `/mcp` speaks TLS
//! 1.2 and 1.3 and nothing else. A certificate that is renewed is taken with no
//! restart: the files are looked at once a minute and at each reload. With
//! `VEJAS_TLS_CLIENT_CA_FILE` every client presents a certificate of one of its
//! authorities. The log and `/metrics` say when the certificate served ends.

use std::ffi::OsString;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock, PoisonError, RwLock};
use std::time::{Duration, Instant};

use rustls::crypto::ring;
use rustls::server::WebPkiClientVerifier;
use rustls::sign::{CertifiedKey, SingleCertAndKey};
use rustls::{RootCertStore, ServerConfig};
use rustls_pki_types::pem::PemObject;
use rustls_pki_types::{CertificateDer, PrivateKeyDer};
use varpulis_engine::{DateTime, Utc};

const CERT: &str = "VEJAS_TLS_CERT_FILE";
const KEY: &str = "VEJAS_TLS_KEY_FILE";
const CLIENT_CA: &str = "VEJAS_TLS_CLIENT_CA_FILE";

const LOOK_EVERY: Duration = Duration::from_secs(60);
const SAY_END_EVERY: Duration = Duration::from_secs(24 * 60 * 60);
/// Near its end: this many seconds left or less, and a fifth of its life or
/// less, so that a short-lived one is not said from its first hour.
const NEAR_END: i64 = 14 * 24 * 60 * 60;

/// From when and until when a certificate holds.
type Validity = (DateTime<Utc>, DateTime<Utc>);

/// The files the settings name.
struct Files {
    cert: PathBuf,
    key: PathBuf,
    client_ca: Option<PathBuf>,
}

/// What the files held when they were read.
#[derive(Clone, PartialEq)]
struct Contents {
    cert: Vec<u8>,
    key: Vec<u8>,
    client_ca: Option<Vec<u8>>,
}

/// The configuration new connections take.
type Current = Arc<RwLock<Arc<ServerConfig>>>;

struct Listener {
    files: Files,
    current: Current,
    /// Raised when the clients' authorities are others (`SslConfig::epoch`).
    epoch: Arc<AtomicU64>,
    /// Held for a whole look, so that what an older read gave never replaces
    /// what a newer one did.
    look: Mutex<Look>,
}

/// What the last looks at the files found.
struct Look {
    /// What the configuration in use was made from.
    held: Contents,
    at: Instant,
    /// Why what the files hold now is not served, and whether it was said.
    kept: Option<(String, bool)>,
    /// The dates of the certificate served, when they could be read.
    validity: Option<Validity>,
    /// The line on its end that was said last, and when.
    end_said: Option<(Instant, String)>,
}

impl Look {
    fn new(held: Contents) -> Look {
        let validity = validity_of(&held.cert);
        Look { held, at: Instant::now(), kept: None, validity, end_said: None }
    }

    /// The line on the end of the certificate served, when one is due: once a
    /// day, and at once when it says something else.
    fn end_due(&mut self, now: DateTime<Utc>, at: Instant) -> Option<String> {
        let line = end_line(self.validity?, now)?;
        let said = self.end_said.as_ref();
        if said.is_some_and(|(when, was)| *was == line && at.duration_since(*when) < SAY_END_EVERY) {
            return None;
        }
        self.end_said = Some((at, line.clone()));
        Some(line)
    }
}

fn end_line((begins, ends): Validity, now: DateTime<Utc>) -> Option<String> {
    let date = |at: DateTime<Utc>| at.format("%Y-%m-%d %H:%M UTC");
    let left = ends.timestamp() - now.timestamp();
    let life = ends.timestamp() - begins.timestamp();
    if now < begins {
        Some(format!("TLS: the certificate served begins on {}: clients refuse it until then", date(begins)))
    } else if left < 0 {
        Some(format!("TLS: the certificate served ended on {}: clients refuse it", date(ends)))
    } else if left <= NEAR_END && left.saturating_mul(5) <= life {
        Some(format!(
            "TLS: the certificate served ends on {}: write the next one over {CERT} and {KEY}",
            date(ends)
        ))
    } else {
        None
    }
}

/// The DER element at the head of `der`: its tag, what it holds and what
/// follows it.
fn element(der: &[u8]) -> Option<(u8, &[u8], &[u8])> {
    let (&tag, rest) = der.split_first()?;
    let (&first, mut rest) = rest.split_first()?;
    let mut length = usize::from(first);
    if first >= 0x80 {
        let bytes = usize::from(first & 0x7f);
        if !(1..=4).contains(&bytes) {
            return None;
        }
        length = rest.get(..bytes)?.iter().fold(0, |length, &b| length << 8 | usize::from(b));
        rest = &rest[bytes..];
    }
    Some((tag, rest.get(..length)?, &rest[length..]))
}

/// A UTCTime or a GeneralizedTime, as certificates write them.
fn time(tag: u8, held: &[u8]) -> Option<DateTime<Utc>> {
    let digits = std::str::from_utf8(held.strip_suffix(b"Z")?).ok()?;
    if !digits.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let century = match (tag, digits.len()) {
        (0x17, 12) if digits < "50" => "20",
        (0x17, 12) => "19",
        (0x18, 14) => "",
        _ => return None,
    };
    let at = DateTime::parse_from_str(&format!("{century}{digits}+0000"), "%Y%m%d%H%M%S%z").ok()?;
    Some(at.into())
}

/// The validity of a certificate: a walk of its DER as far as that, `None` on
/// anything unexpected.
fn validity(der: &[u8]) -> Option<Validity> {
    let sequence = |der| element(der).filter(|(tag, ..)| *tag == 0x30);
    let (_, certificate, _) = sequence(der)?;
    let (_, mut rest, _) = sequence(certificate)?;
    // the version, when there is one
    if rest.first() == Some(&0xa0) {
        rest = element(rest)?.2;
    }
    // the serial number, the signature's algorithm and the issuer
    for _ in 0..3 {
        rest = element(rest)?.2;
    }
    let (_, dates, _) = sequence(rest)?;
    let (tag, from, rest) = element(dates)?;
    let begins = time(tag, from)?;
    let (tag, until, _) = element(rest)?;
    Some((begins, time(tag, until)?))
}

/// The validity of the first certificate of a PEM file.
fn validity_of(pem: &[u8]) -> Option<Validity> {
    validity(&CertificateDer::pem_slice_iter(pem).next()?.ok()?)
}

impl Listener {
    fn ssl(&self) -> tiny_http::SslConfig {
        tiny_http::SslConfig { config: self.current.clone(), epoch: self.epoch.clone(), refused }
    }

    /// Read the files again. Connections accepted from now on take what they
    /// hold when it is a pair; an open one keeps its own, and serves no more
    /// requests when the clients' authorities are others. A renewal writes one
    /// file after the other, so a pair that does not match is said only when
    /// the next look finds the same. The answer is the line to say, if any.
    fn look(&self, look: &mut Look) -> Option<String> {
        look.at = Instant::now();
        let changed = read(&self.files).and_then(|held| match held == look.held {
            true => Ok(None),
            false => config(&self.files, &held).map(|config| Some((held, config))),
        });
        match changed {
            Ok(None) => look.kept = None,
            Ok(Some((held, config))) => {
                *self.current.write().unwrap_or_else(PoisonError::into_inner) = Arc::new(config);
                let pair = (held.cert != look.held.cert || held.key != look.held.key)
                    .then_some("TLS: a new certificate is served");
                if pair.is_some() {
                    (look.validity, look.end_said) = (validity_of(&held.cert), None);
                }
                // The configuration FIRST (above), then the epoch: an accept
                // reads them the other way round, so no connection made under
                // the former authorities ever counts as a new one.
                let authorities = (held.client_ca != look.held.client_ca).then(|| {
                    self.epoch.fetch_add(1, Ordering::SeqCst);
                    "TLS: clients are now held to the new authorities of VEJAS_TLS_CLIENT_CA_FILE, \
                     those of open connections too"
                });
                (look.held, look.kept) = (held, None);
                return Some(pair.into_iter().chain(authorities).collect::<Vec<_>>().join(". "));
            }
            Err(why) => match &mut look.kept {
                Some((was, said)) if *was == why => {
                    let first = !std::mem::replace(said, true);
                    return first.then(|| format!("{why}. What was read before stays in use"));
                }
                _ => look.kept = Some((why, false)),
            },
        }
        None
    }

    /// A look, once `every` has passed since the last one.
    fn look_after(&self, every: Duration) {
        let mut look = self.look.lock().unwrap_or_else(PoisonError::into_inner);
        if look.at.elapsed() >= every {
            if let Some(line) = self.look(&mut look) {
                eprintln!("[vejas] {line}");
            }
            say_end(&mut look);
        }
    }
}

static LISTENER: OnceLock<Listener> = OnceLock::new();

fn say_end(look: &mut Look) {
    if let Some(line) = look.end_due(Utc::now(), Instant::now()) {
        eprintln!("[vejas] {line}");
    }
}

/// The clients refused for their certificate that no line has said yet.
struct Refusals {
    said: Option<Instant>,
    count: u64,
    /// The address and the reason of the last one.
    last: (Option<SocketAddr>, String),
}

static REFUSALS: Mutex<Refusals> = Mutex::new(Refusals { said: None, count: 0, last: (None, String::new()) });

impl Refusals {
    /// The line that is due: one a minute at most.
    fn line(&mut self, now: Instant) -> Option<String> {
        if self.count == 0 || self.said.is_some_and(|at| now.duration_since(at) < Duration::from_secs(60)) {
            return None;
        }
        let from = self.last.0.map_or("an address no longer known".into(), |a| a.to_string());
        let line = format!(
            "TLS: clients refused for their certificate since the last such line: {}, the last from {from}: {}",
            self.count, self.last.1
        );
        (self.said, self.count) = (Some(now), 0);
        Some(line)
    }
}

fn say_refusals(refusals: &mut Refusals) {
    if let Some(line) = refusals.line(Instant::now()) {
        eprintln!("[vejas] {line}");
    }
}

/// What the HTTP server tells of a connection that TLS ended. Only a refused
/// certificate is said: not a client that closes, is silent or refuses ours.
fn refused(from: Option<SocketAddr>, why: &rustls::Error) {
    if matches!(why, rustls::Error::NoCertificatesPresented | rustls::Error::InvalidCertificate(_)) {
        let mut refusals = REFUSALS.lock().unwrap_or_else(PoisonError::into_inner);
        refusals.count += 1;
        refusals.last = (from, why.to_string());
        say_refusals(&mut refusals);
    }
}

/// The files of the settings, or none when the listener is to speak in clear.
fn settings(env: impl Fn(&str) -> Option<OsString>) -> Result<Option<Files>, String> {
    let file = |name: &str| match env(name) {
        None => Ok(None),
        Some(v) if v.to_str().is_some_and(|v| v.trim().is_empty()) => {
            Err(format!("{name} is set and holds nothing: give it a file, or leave it out"))
        }
        Some(v) => Ok(Some(PathBuf::from(v))),
    };
    match (file(CERT)?, file(KEY)?) {
        (Some(cert), Some(key)) => Ok(Some(Files { cert, key, client_ca: file(CLIENT_CA)? })),
        (None, None) => match env(CLIENT_CA) {
            None => Ok(None),
            Some(_) => Err(format!("{CLIENT_CA} is set and {CERT} and {KEY} are not: it goes with the two")),
        },
        (Some(_), None) => Err(format!("{CERT} is set and {KEY} is not: the two go together")),
        (None, Some(_)) => Err(format!("{KEY} is set and {CERT} is not: the two go together")),
    }
}

fn read(files: &Files) -> Result<Contents, String> {
    let read = |name: &str, path: &Path| {
        std::fs::read(path).map_err(|e| format!("{name}: {} cannot be read: {e}", path.display()))
    };
    Ok(Contents {
        cert: read(CERT, &files.cert)?,
        key: read(KEY, &files.key)?,
        client_ca: files.client_ca.as_ref().map(|path| read(CLIENT_CA, path)).transpose()?,
    })
}

/// The certificates of a PEM file, one at least. No sentence holds what a file
/// holds.
fn certificates(name: &str, path: &Path, pem: &[u8]) -> Result<Vec<CertificateDer<'static>>, String> {
    let certificates = CertificateDer::pem_slice_iter(pem)
        .collect::<Result<Vec<_>, _>>()
        .map_err(|_| format!("{name}: {} cannot be read as PEM", path.display()))?;
    match certificates.is_empty() {
        true => Err(format!("{name}: {} holds no certificate", path.display())),
        false => Ok(certificates),
    }
}

/// The chain and its key, when they are a pair.
fn certified(files: &Files, held: &Contents) -> Result<CertifiedKey, String> {
    let chain = certificates(CERT, &files.cert, &held.cert)?;
    let key = files.key.display();
    let mut keys = PrivateKeyDer::pem_slice_iter(&held.key)
        .collect::<Result<Vec<_>, _>>()
        .map_err(|_| format!("{KEY}: {key} cannot be read as PEM"))?;
    let one = match (keys.pop(), keys.is_empty()) {
        (Some(one), true) => one,
        (None, _) => return Err(format!("{KEY}: {key} holds no private key (an encrypted one is not read)")),
        (Some(_), false) => return Err(format!("{KEY}: {key} holds several private keys")),
    };
    CertifiedKey::from_der(chain, one, &ring::default_provider()).map_err(|e| match e {
        rustls::Error::InconsistentKeys(_) => format!(
            "{KEY}: {key} is not the key of the first certificate of {CERT}: {}",
            files.cert.display()
        ),
        rustls::Error::InvalidCertificate(_) => {
            format!("{CERT}: {} holds a certificate that cannot be read", files.cert.display())
        }
        _ => format!("{KEY}: {key} holds a key that cannot be used"),
    })
}

/// What asks a client for a certificate that one of these authorities signed.
fn verifier(path: &Path, pem: &[u8]) -> Result<Arc<dyn rustls::server::danger::ClientCertVerifier>, String> {
    let unreadable = || format!("{CLIENT_CA}: {} holds a certificate that cannot be read", path.display());
    let mut authorities = RootCertStore::empty();
    for authority in certificates(CLIENT_CA, path, pem)? {
        authorities.add(authority).map_err(|_| unreadable())?;
    }
    WebPkiClientVerifier::builder_with_provider(Arc::new(authorities), Arc::new(ring::default_provider()))
        .build()
        .map_err(|_| unreadable())
}

fn config(files: &Files, held: &Contents) -> Result<ServerConfig, String> {
    let certified = certified(files, held)?;
    let builder = ServerConfig::builder_with_provider(Arc::new(ring::default_provider()))
        .with_safe_default_protocol_versions()
        .map_err(|e| format!("TLS: {e}"))?;
    let builder = match (&files.client_ca, &held.client_ca) {
        (Some(path), Some(pem)) => builder.with_client_cert_verifier(verifier(path, pem)?),
        _ => builder.with_no_client_auth(),
    };
    let mut config = builder.with_cert_resolver(Arc::new(SingleCertAndKey::from(certified)));
    // A resumed session is not asked for its certificate again, so one that
    // has ended would still be let in: with client authorities none is kept,
    // and no ticket is sent (there is no ticketer by default).
    if files.client_ca.is_some() {
        config.session_storage = Arc::new(rustls::server::NoServerSessionStorage {});
        config.send_tls13_tickets = 0;
    }
    Ok(config)
}

fn listener_of(env: impl Fn(&str) -> Option<OsString>) -> Result<Option<Listener>, String> {
    let Some(files) = settings(env)? else { return Ok(None) };
    let held = read(&files)?;
    let current = Arc::new(RwLock::new(Arc::new(config(&files, &held)?)));
    let look = Mutex::new(Look::new(held));
    Ok(Some(Listener { files, current, epoch: Arc::default(), look }))
}

/// Every refusal of the start that TLS has: the process ends with its
/// sentence. Without the settings nothing is kept, and the listener speaks in
/// clear.
pub(crate) fn start_or_exit() {
    match listener_of(|name| std::env::var_os(name)) {
        Ok(Some(listener)) => {
            say_end(&mut listener.look.lock().unwrap_or_else(PoisonError::into_inner));
            let _ = LISTENER.set(listener);
        }
        Ok(None) => {}
        Err(why) => {
            eprintln!("[vejas] {why}");
            std::process::exit(1);
        }
    }
}

/// A look at the files now: every reload takes one.
pub(crate) fn look() {
    if let Some(listener) = LISTENER.get() {
        listener.look_after(Duration::ZERO);
    }
}

/// The look of each minute, asked for by a loop that turns more often, and the
/// refused clients that a minute's line still owes.
pub(crate) fn look_if_due() {
    if let Some(listener) = LISTENER.get() {
        listener.look_after(LOOK_EVERY);
        say_refusals(&mut REFUSALS.lock().unwrap_or_else(PoisonError::into_inner));
    }
}

/// What the HTTP server is given.
pub(crate) fn listener() -> Option<tiny_http::SslConfig> {
    LISTENER.get().map(Listener::ssl)
}

/// When the certificate served ends, in seconds since 1970; none in clear.
pub(crate) fn certificate_end() -> Option<i64> {
    let look = LISTENER.get()?.look.lock().unwrap_or_else(PoisonError::into_inner);
    look.validity.map(|(_, ends)| ends.timestamp())
}

pub(crate) fn scheme() -> &'static str {
    match LISTENER.get() {
        Some(_) => "https",
        None => "http",
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::{Read, Write};

    fn test_file(name: &str) -> String {
        format!("{}/src/tests/tls/{name}", env!("CARGO_MANIFEST_DIR"))
    }

    fn started(cert: Option<&str>, key: Option<&str>) -> Result<bool, String> {
        listener_of(|name| match name {
            CERT => cert.map(OsString::from),
            KEY => key.map(OsString::from),
            _ => None,
        })
        .map(|l| l.is_some())
    }

    /// A directory of this test's own, and the way to write a file there.
    fn scratch(name: &str) -> (PathBuf, impl Fn(&str, &str) -> String) {
        let dir = std::env::temp_dir().join(format!("vejas-tls-{name}-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let at = dir.clone();
        (dir, move |name: &str, held: &str| {
            let path = at.join(name);
            std::fs::write(&path, held).unwrap();
            path.to_str().unwrap().to_string()
        })
    }

    fn pem(name: &str) -> String {
        std::fs::read_to_string(test_file(name)).unwrap()
    }

    fn chain(name: &str) -> Vec<CertificateDer<'static>> {
        certificates(CERT, Path::new(name), pem(name).as_bytes()).unwrap()
    }

    fn client() -> rustls::ClientConnection {
        client_of(None)
    }

    /// A client that trusts the test authority and presents the pair of that
    /// name, if one is given.
    fn client_of(pair: Option<&str>) -> rustls::ClientConnection {
        client_with(client_config(pair, rustls::DEFAULT_VERSIONS))
    }

    fn client_with(config: Arc<rustls::ClientConfig>) -> rustls::ClientConnection {
        rustls::ClientConnection::new(config, "localhost".try_into().unwrap()).unwrap()
    }

    fn client_config(
        pair: Option<&str>,
        versions: &[&'static rustls::SupportedProtocolVersion],
    ) -> Arc<rustls::ClientConfig> {
        let mut roots = rustls::RootCertStore::empty();
        roots.add(chain("ca.pem").remove(0)).unwrap();
        let config = rustls::ClientConfig::builder_with_provider(Arc::new(ring::default_provider()))
            .with_protocol_versions(versions)
            .unwrap()
            .with_root_certificates(roots);
        let config = match pair {
            Some(pair) => {
                let key = PrivateKeyDer::from_pem_slice(pem(&format!("{pair}-key.pem")).as_bytes()).unwrap();
                config.with_client_auth_cert(chain(&format!("{pair}.pem")), key).unwrap()
            }
            None => config.with_no_client_auth(),
        };
        Arc::new(config)
    }

    fn accepted(listener: &Listener) -> rustls::ServerConnection {
        rustls::ServerConnection::new(listener.current.read().unwrap().clone()).unwrap()
    }

    /// The handshake of the two, in memory.
    fn shake(client: &mut rustls::ClientConnection, server: &mut rustls::ServerConnection) -> Result<(), rustls::Error> {
        for _ in 0..4 {
            let mut wire = Vec::new();
            while client.wants_write() {
                client.write_tls(&mut wire).unwrap();
            }
            let mut unread = &wire[..];
            while !unread.is_empty() {
                server.read_tls(&mut unread).unwrap();
                server.process_new_packets()?;
            }
            wire.clear();
            while server.wants_write() {
                server.write_tls(&mut wire).unwrap();
            }
            let mut unread = &wire[..];
            while !unread.is_empty() {
                client.read_tls(&mut unread).unwrap();
                client.process_new_packets()?;
            }
        }
        Ok(())
    }

    /// The certificate a connection accepted now is shown.
    fn served(listener: &Listener) -> CertificateDer<'static> {
        let (mut client, mut server) = (client(), accepted(listener));
        shake(&mut client, &mut server).unwrap();
        client.peer_certificates().unwrap()[0].clone().into_owned()
    }

    fn look(listener: &Listener) -> Option<String> {
        listener.look(&mut listener.look.lock().unwrap())
    }

    #[test]
    fn a_renewed_certificate_is_served_once_both_files_hold_it() {
        let (dir, written) = scratch("renewed");
        let cert = written("cert.pem", &pem("server.pem"));
        let key = written("key.pem", &pem("server-key.pem"));
        let listener = listener_of(|name| match name {
            CERT => Some(cert.clone().into()),
            KEY => Some(key.clone().into()),
            _ => None,
        })
        .unwrap()
        .unwrap();
        let renewed = Some("TLS: a new certificate is served".to_string());
        assert_eq!((look(&listener), served(&listener)), (None, chain("server.pem").remove(0)));

        // one file of the two: nothing is said at first, the reason once after
        let mut before = accepted(&listener);
        written("cert.pem", &pem("other.pem"));
        assert_eq!(look(&listener), None);
        assert_eq!(served(&listener), chain("server.pem")[0]);
        assert_eq!(
            look(&listener),
            Some(format!(
                "{KEY}: {key} is not the key of the first certificate of {CERT}: {cert}. \
                 What was read before stays in use"
            ))
        );
        assert_eq!(look(&listener), None);
        written("key.pem", &pem("other-key.pem"));
        assert_eq!(look(&listener), renewed);
        assert_eq!(served(&listener), chain("other.pem")[0]);
        assert_eq!(look(&listener), None);
        // what was accepted before keeps what it was accepted with
        let mut client = client();
        shake(&mut client, &mut before).unwrap();
        assert_eq!(client.peer_certificates().unwrap()[0], chain("server.pem")[0]);

        // a file cut short, then one that is gone: each is said once
        written("cert.pem", &pem("server.pem")[..200]);
        assert_eq!(look(&listener), None);
        assert!(look(&listener).unwrap().starts_with(&format!("{CERT}: {cert} ")));
        std::fs::remove_file(&cert).unwrap();
        assert_eq!(look(&listener), None);
        assert!(look(&listener).unwrap().starts_with(&format!("{CERT}: {cert} cannot be read: ")));
        assert_eq!((look(&listener), served(&listener)), (None, chain("other.pem").remove(0)));

        // and back: the minute's look takes it, not before its minute
        written("cert.pem", &pem("server.pem"));
        written("key.pem", &pem("server-key.pem"));
        listener.look_after(LOOK_EVERY);
        assert_eq!(served(&listener), chain("other.pem")[0]);
        listener.look.lock().unwrap().at = Instant::now().checked_sub(LOOK_EVERY).unwrap();
        listener.look_after(LOOK_EVERY);
        assert_eq!(served(&listener), chain("server.pem")[0]);
        std::fs::remove_dir_all(&dir).unwrap();
    }

    /// Whether a request of that client is answered.
    fn answered(addr: SocketAddr, pair: Option<&str>) -> bool {
        let socket = std::net::TcpStream::connect(addr).unwrap();
        socket.set_read_timeout(Some(Duration::from_secs(10))).unwrap();
        let mut tls = rustls::StreamOwned::new(client_of(pair), socket);
        let mut answer = String::new();
        let sent = tls.write_all(b"GET / HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n");
        sent.and_then(|()| tls.read_to_string(&mut answer)).ok();
        answer.starts_with("HTTP/1.1 200")
    }

    /// The reason of the refusal that no line has said yet, once there are
    /// that many.
    fn unsaid(count: u64) -> (Option<SocketAddr>, String) {
        let by = Instant::now() + Duration::from_secs(10);
        loop {
            let refusals = REFUSALS.lock().unwrap();
            if refusals.count >= count || Instant::now() > by {
                assert_eq!(refusals.count, count);
                return refusals.last.clone();
            }
            drop(refusals);
            std::thread::sleep(Duration::from_millis(10));
        }
    }

    #[test]
    fn a_client_is_asked_for_a_certificate_of_the_authorities_and_a_refused_one_is_counted() {
        let (dir, written) = scratch("clients");
        let authorities = written("authorities.pem", &pem("client-ca.pem"));
        let (cert, key) = (test_file("server.pem"), test_file("server-key.pem"));
        let listener = listener_of(|name| match name {
            CERT => Some(cert.clone().into()),
            KEY => Some(key.clone().into()),
            CLIENT_CA => Some(authorities.clone().into()),
            _ => None,
        })
        .unwrap()
        .unwrap();
        let server = Arc::new(
            tiny_http::Server::new(tiny_http::ServerConfig {
                addr: tiny_http::ConfigListenAddr::from_socket_addrs("127.0.0.1:0").unwrap(),
                ssl: Some(listener.ssl()),
                limits: Default::default(),
            })
            .unwrap(),
        );
        let addr = server.server_addr().to_ip().unwrap();
        let answering = server.clone();
        let thread = std::thread::spawn(move || {
            for request in answering.incoming_requests() {
                request.respond(tiny_http::Response::from_string("ok")).ok();
            }
        });

        assert!(answered(addr, Some("client")));
        // none of a client that says nothing and closes, one that stops in the
        // handshake and one that sends what is no handshake is refused for a
        // certificate
        drop(std::net::TcpStream::connect(addr).unwrap());
        std::net::TcpStream::connect(addr).unwrap().write_all(&[0x16, 3, 1]).unwrap();
        std::net::TcpStream::connect(addr).unwrap().write_all(&[0x16, 3, 1, 0, 4, 9, 9, 9, 9]).unwrap();
        std::thread::sleep(Duration::from_millis(200));
        assert!(REFUSALS.lock().unwrap().said.is_none());

        // the first refusal has its line at once, the next ones wait a minute
        assert!(!answered(addr, None));
        let by = Instant::now() + Duration::from_secs(10);
        while REFUSALS.lock().unwrap().said.is_none() && Instant::now() < by {
            std::thread::sleep(Duration::from_millis(10));
        }
        assert!(REFUSALS.lock().unwrap().said.is_some());
        assert!(!answered(addr, None));
        let (from, why) = unsaid(1);
        assert_eq!((from.map(|a| a.ip()), why.as_str()), (Some(addr.ip()), "peer sent no certificates"));
        assert!(!answered(addr, Some("stranger")));
        assert!(unsaid(2).1.starts_with("invalid peer certificate: "));

        // other authorities are taken like a certificate
        written("authorities.pem", &pem("ca.pem"));
        assert_eq!(
            look(&listener).as_deref(),
            Some(
                "TLS: clients are now held to the new authorities of VEJAS_TLS_CLIENT_CA_FILE, \
                 those of open connections too"
            )
        );
        assert!(!answered(addr, Some("client")));
        unsaid(3);
        written("authorities.pem", "");
        assert_eq!(look(&listener), None);
        assert_eq!(
            look(&listener),
            Some(format!("{CLIENT_CA}: {authorities} holds no certificate. What was read before stays in use"))
        );
        written("authorities.pem", &(pem("client-ca.pem") + &pem("ca.pem")));
        assert!(look(&listener).is_some());
        assert!(answered(addr, Some("client")));
        assert!(!answered(addr, None));
        unsaid(4);

        server.unblock();
        thread.join().unwrap();
        std::fs::remove_dir_all(&dir).unwrap();
    }

    /// A connection of that client, and the status of the answer to one
    /// request on it.
    fn open(addr: SocketAddr, pair: &str) -> rustls::StreamOwned<rustls::ClientConnection, std::net::TcpStream> {
        let socket = std::net::TcpStream::connect(addr).unwrap();
        socket.set_read_timeout(Some(Duration::from_secs(10))).unwrap();
        rustls::StreamOwned::new(client_of(Some(pair)), socket)
    }

    fn status(tls: &mut rustls::StreamOwned<rustls::ClientConnection, std::net::TcpStream>) -> String {
        let mut got = Vec::new();
        tls.write_all(b"GET / HTTP/1.1\r\nHost: localhost\r\n\r\n").ok();
        let mut buf = [0u8; 1024];
        // both answers, the 200 and the 421, end with their body
        while !got.ends_with(b"ok") && !got.ends_with(b"new one") {
            match tls.read(&mut buf) {
                Ok(0) | Err(_) => break,
                Ok(n) => got.extend_from_slice(&buf[..n]),
            }
        }
        String::from_utf8_lossy(&got).chars().skip("HTTP/1.1 ".len()).take(3).collect()
    }

    #[test]
    fn open_connections_are_held_to_new_authorities_and_keep_a_renewed_pair() {
        let (dir, written) = scratch("open");
        let authorities = written("authorities.pem", &(pem("client-ca.pem") + &pem("stranger-ca.pem")));
        let cert = written("cert.pem", &pem("server.pem"));
        let key = written("key.pem", &pem("server-key.pem"));
        let listener = listener_of(|name| match name {
            CERT => Some(cert.clone().into()),
            KEY => Some(key.clone().into()),
            CLIENT_CA => Some(authorities.clone().into()),
            _ => None,
        })
        .unwrap()
        .unwrap();
        // (its refusals are not counted beside those of the test above)
        let ssl = tiny_http::SslConfig { refused: |_, _| (), ..listener.ssl() };
        let server = Arc::new(
            tiny_http::Server::new(tiny_http::ServerConfig {
                addr: tiny_http::ConfigListenAddr::from_socket_addrs("127.0.0.1:0").unwrap(),
                ssl: Some(ssl),
                limits: Default::default(),
            })
            .unwrap(),
        );
        let addr = server.server_addr().to_ip().unwrap();
        let answering = server.clone();
        let thread = std::thread::spawn(move || {
            for request in answering.incoming_requests() {
                request.respond(tiny_http::Response::from_string("ok")).ok();
            }
        });

        let (mut removed, mut kept) = (open(addr, "client"), open(addr, "stranger"));
        assert_eq!((status(&mut removed), status(&mut kept)), ("200".into(), "200".into()));
        // the next request is waited for
        std::thread::sleep(Duration::from_millis(200));
        written("cert.pem", &pem("other.pem"));
        written("key.pem", &pem("other-key.pem"));
        assert_eq!(look(&listener).as_deref(), Some("TLS: a new certificate is served"));
        assert_eq!(status(&mut removed), "200");
        std::thread::sleep(Duration::from_millis(200));

        written("authorities.pem", &pem("stranger-ca.pem"));
        assert!(look(&listener).unwrap().ends_with(", those of open connections too"));
        assert_eq!((status(&mut removed), status(&mut kept)), ("421".into(), "421".into()));
        assert!(!answered(addr, Some("client")));
        assert!(answered(addr, Some("stranger")));

        server.unblock();
        thread.join().unwrap();
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn no_session_is_resumed_with_client_authorities() {
        use rustls::HandshakeKind::{Full, Resumed};
        let (cert, key, ca) = (test_file("server.pem"), test_file("server-key.pem"), test_file("client-ca.pem"));
        for (authorities, second) in [(Some(&ca), Full), (None, Resumed)] {
            let listener = listener_of(|name| match name {
                CERT => Some(cert.clone().into()),
                KEY => Some(key.clone().into()),
                CLIENT_CA => authorities.map(OsString::from),
                _ => None,
            })
            .unwrap()
            .unwrap();
            for version in [&rustls::version::TLS12, &rustls::version::TLS13] {
                // one configuration, which keeps what a handshake gives it
                let config = client_config(authorities.map(|_| "client"), &[version]);
                let kinds: Vec<_> = (0..2)
                    .map(|_| {
                        let (mut client, mut server) = (client_with(config.clone()), accepted(&listener));
                        shake(&mut client, &mut server).unwrap();
                        server.handshake_kind().unwrap()
                    })
                    .collect();
                assert_eq!(kinds, [Full, second], "{version:?}, authorities: {}", authorities.is_some());
            }
        }
    }

    fn at(rfc3339: &str) -> DateTime<Utc> {
        DateTime::parse_from_rfc3339(rfc3339).unwrap().into()
    }

    /// A span of that many seconds, as dates take one.
    fn span(seconds: i64) -> std::time::Duration {
        std::time::Duration::from_secs(seconds as u64)
    }

    #[test]
    fn the_validity_of_a_certificate_is_read_from_its_der() {
        // UTCTime both, then a UTCTime and a GeneralizedTime past 2049
        assert_eq!(
            validity(&chain("ended.pem")[0]),
            Some((at("2020-01-01T00:00:00Z"), at("2020-01-08T00:00:00Z")))
        );
        for pair in ["server.pem", "rsa.pem"] {
            let (begins, ends) = validity(&chain(pair)[0]).unwrap();
            assert!(begins > at("2026-01-01T00:00:00Z") && begins < at("2050-01-01T00:00:00Z"), "{begins}");
            assert_eq!((ends - begins).num_days(), 36500, "{pair}");
        }
        let whole = chain("rsa.pem").remove(0);
        for cut in 0..whole.len() {
            assert_eq!(validity(&whole[..cut]), None, "cut at {cut}");
        }
        assert_eq!(time(0x17, b"500101000000Z"), Some(at("1950-01-01T00:00:00Z")));
        assert_eq!(time(0x17, b"491231235959Z"), Some(at("2049-12-31T23:59:59Z")));
        assert_eq!(time(0x18, b"20500101000000Z"), Some(at("2050-01-01T00:00:00Z")));
        for bad in [&b"200101000000"[..], b"2001010000Z", b"+00101000000Z", b"201301000000Z"] {
            assert_eq!(time(0x17, bad), None, "{bad:?}");
        }
    }

    #[test]
    fn the_end_of_the_certificate_is_said_when_it_is_due() {
        let (day, second) = (span(24 * 60 * 60), span(1));
        let (begins, ends) = (at("2030-01-01T00:00:00Z"), at("2031-01-01T00:00:00Z"));
        let line = |now| end_line((begins, ends), now);
        assert_eq!(
            line(begins - second),
            Some("TLS: the certificate served begins on 2030-01-01 00:00 UTC: clients refuse it until then".into())
        );
        assert_eq!(line(begins), None);
        assert_eq!(line(ends - day * 14 - second), None);
        let near = "TLS: the certificate served ends on 2031-01-01 00:00 UTC: write the next one over \
                    VEJAS_TLS_CERT_FILE and VEJAS_TLS_KEY_FILE";
        assert_eq!(line(ends - day * 14), Some(near.into()));
        assert_eq!(line(ends), Some(near.into()));
        assert_eq!(
            line(ends + second),
            Some("TLS: the certificate served ended on 2031-01-01 00:00 UTC: clients refuse it".into())
        );
        // a life of seven days: its last fifth
        let short = (begins, begins + day * 7);
        let fifth = span(7 * 24 * 60 * 60 / 5);
        assert_eq!(end_line(short, short.1 - fifth - second), None);
        assert!(end_line(short, short.1 - fifth).is_some());

        // once a day, and at once when there is something else to say
        let held = read(&settings(|name| match name {
            CERT => Some(test_file("ended.pem").into()),
            KEY => Some(test_file("ended-key.pem").into()),
            _ => None,
        })
        .unwrap()
        .unwrap())
        .unwrap();
        let mut look = Look::new(held);
        let start = Instant::now();
        let now = at("2020-01-07T00:00:00Z");
        assert!(look.end_due(now, start).unwrap().contains(" ends on "));
        assert_eq!(look.end_due(now, start + SAY_END_EVERY - Duration::from_secs(1)), None);
        assert!(look.end_due(now, start + SAY_END_EVERY).is_some());
        assert!(look.end_due(now + day * 2, start + SAY_END_EVERY).unwrap().contains(" ended on "));
    }

    #[test]
    fn refused_clients_are_said_once_a_minute_with_how_many() {
        let start = Instant::now();
        let after = |secs| start + Duration::from_secs(secs);
        let mut refusals = Refusals { said: None, count: 0, last: (None, String::new()) };
        assert_eq!(refusals.line(start), None);
        (refusals.count, refusals.last) = (1, (Some("192.0.2.7:4000".parse().unwrap()), "why".into()));
        let line = "TLS: clients refused for their certificate since the last such line: ";
        assert_eq!(refusals.line(start), Some(format!("{line}1, the last from 192.0.2.7:4000: why")));
        (refusals.count, refusals.last) = (5, (None, "other".into()));
        assert_eq!(refusals.line(after(59)), None);
        assert_eq!(refusals.line(after(60)), Some(format!("{line}5, the last from an address no longer known: other")));
        assert_eq!(refusals.line(after(600)), None);
    }

    #[test]
    fn a_pair_in_each_form_of_key_is_taken() {
        for pair in ["server", "other", "rsa"] {
            let (cert, key) = (test_file(&format!("{pair}.pem")), test_file(&format!("{pair}-key.pem")));
            assert_eq!(started(Some(&cert), Some(&key)), Ok(true), "{pair}");
        }
        assert_eq!(started(None, None), Ok(false));
    }

    #[test]
    fn each_start_that_is_refused_says_why() {
        let (cert, key) = (test_file("server.pem"), test_file("server-key.pem"));
        let (dir, written) = scratch("refused");
        let two = written("two.pem", &(pem("server-key.pem") + &pem("other-key.pem")));
        let empty = written("empty.pem", "");
        let broken = written("broken.pem", "-----BEGIN PRIVATE KEY-----\nsecret!\n-----END PRIVATE KEY-----\n");
        let none = dir.join("none.pem").to_str().unwrap().to_string();
        let (other_key, client_ca) = (test_file("other-key.pem"), test_file("client-ca.pem"));
        // the authorities of the clients, beside a pair that is good
        let with_ca = |ca: &str, pair: bool| {
            listener_of(|name| match name {
                CERT => pair.then(|| cert.clone().into()),
                KEY => pair.then(|| key.clone().into()),
                CLIENT_CA => Some(ca.into()),
                _ => None,
            })
            .map(|l| l.is_some())
        };
        let garbled = written("garbled.pem", "-----BEGIN CERTIFICATE-----\nc2VjcmV0IQ==\n-----END CERTIFICATE-----\n");
        for (ca, pair, sentence) in [
            (client_ca.as_str(), false, format!("{CLIENT_CA} is set and {CERT} and {KEY} are not: it goes with the two")),
            ("", true, format!("{CLIENT_CA} is set and holds nothing")),
            (&none, true, format!("{CLIENT_CA}: {none} cannot be read: ")),
            (&empty, true, format!("{CLIENT_CA}: {empty} holds no certificate")),
            (&key, true, format!("{CLIENT_CA}: {key} holds no certificate")),
            (&garbled, true, format!("{CLIENT_CA}: {garbled} holds a certificate that cannot be read")),
        ] {
            let why = with_ca(ca, pair).unwrap_err();
            assert!(why.starts_with(&sentence), "{why}\nexpected: {sentence}");
            assert!(!why.contains("secret!") && !why.contains("c2Vj") && !why.contains("MII"), "{why}");
        }
        assert_eq!(with_ca(&client_ca, true), Ok(true));
        let cases: [(Option<&str>, Option<&str>, String); 11] = [
            (Some(&cert), None, format!("{CERT} is set and {KEY} is not: the two go together")),
            (None, Some(&key), format!("{KEY} is set and {CERT} is not: the two go together")),
            (Some(""), Some(&key), format!("{CERT} is set and holds nothing")),
            (Some(&cert), Some(" "), format!("{KEY} is set and holds nothing")),
            (Some(&none), Some(&key), format!("{CERT}: {none} cannot be read: ")),
            (Some(&empty), Some(&key), format!("{CERT}: {empty} holds no certificate")),
            (Some(&cert), Some(&cert), format!("{KEY}: {cert} holds no private key")),
            (Some(&cert), Some(&two), format!("{KEY}: {two} holds several private keys")),
            (Some(&cert), Some(&broken), format!("{KEY}: {broken} cannot be read as PEM")),
            (Some(&cert), Some(&other_key), format!("{KEY}: {other_key} is not the key of the first certificate of {CERT}: {cert}")),
            (Some(&client_ca), Some(&key), format!("{KEY}: {key} is not the key of the first certificate of {CERT}: {client_ca}")),
        ];
        for (cert, key, sentence) in cases {
            let why = started(cert, key).unwrap_err();
            assert!(why.starts_with(&sentence), "{why}\nexpected: {sentence}");
            assert!(!why.contains("secret!") && !why.contains("MII"), "{why}");
        }
        std::fs::remove_dir_all(&dir).unwrap();
    }
}
