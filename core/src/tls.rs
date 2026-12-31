//! The listener's own TLS (ADR-0050): with `VEJAS_TLS_CERT_FILE` and
//! `VEJAS_TLS_KEY_FILE`, the port of the panel, the API and `/mcp` speaks TLS
//! 1.2 and 1.3 and nothing else. A certificate that is renewed is taken with no
//! restart: the files are looked at once a minute and at each reload.

use std::ffi::OsString;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, OnceLock, PoisonError, RwLock};
use std::time::{Duration, Instant};

use rustls::crypto::ring;
use rustls::sign::{CertifiedKey, SingleCertAndKey};
use rustls::ServerConfig;
use rustls_pki_types::pem::PemObject;
use rustls_pki_types::{CertificateDer, PrivateKeyDer};

const CERT: &str = "VEJAS_TLS_CERT_FILE";
const KEY: &str = "VEJAS_TLS_KEY_FILE";

const LOOK_EVERY: Duration = Duration::from_secs(60);

/// The files the settings name.
struct Files {
    cert: PathBuf,
    key: PathBuf,
}

/// What the files held when they were read.
#[derive(Clone, PartialEq)]
struct Contents {
    cert: Vec<u8>,
    key: Vec<u8>,
}

/// The configuration new connections take.
type Current = Arc<RwLock<Arc<ServerConfig>>>;

struct Listener {
    files: Files,
    current: Current,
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
}

impl Listener {
    /// Read the files again. Connections accepted from now on take what they
    /// hold when it is a pair; an open one keeps its own. A renewal writes one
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
                (look.held, look.kept) = (held, None);
                return Some("TLS: a new certificate is served".into());
            }
            Err(why) => match &mut look.kept {
                Some((was, said)) if *was == why => {
                    let first = !std::mem::replace(said, true);
                    return first.then(|| format!("{why}. The former certificate is still served"));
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
        }
    }
}

static LISTENER: OnceLock<Listener> = OnceLock::new();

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
        (Some(cert), Some(key)) => Ok(Some(Files { cert, key })),
        (None, None) => Ok(None),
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

fn config(files: &Files, held: &Contents) -> Result<ServerConfig, String> {
    let certified = certified(files, held)?;
    Ok(ServerConfig::builder_with_provider(Arc::new(ring::default_provider()))
        .with_safe_default_protocol_versions()
        .map_err(|e| format!("TLS: {e}"))?
        .with_no_client_auth()
        .with_cert_resolver(Arc::new(SingleCertAndKey::from(certified))))
}

fn listener_of(env: impl Fn(&str) -> Option<OsString>) -> Result<Option<Listener>, String> {
    let Some(files) = settings(env)? else { return Ok(None) };
    let held = read(&files)?;
    let current = Arc::new(RwLock::new(Arc::new(config(&files, &held)?)));
    let look = Mutex::new(Look { held, at: Instant::now(), kept: None });
    Ok(Some(Listener { files, current, look }))
}

/// Every refusal of the start that TLS has: the process ends with its
/// sentence. Without the settings nothing is kept, and the listener speaks in
/// clear.
pub(crate) fn start_or_exit() {
    match listener_of(|name| std::env::var_os(name)) {
        Ok(Some(listener)) => {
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

/// The look of each minute, asked for by a loop that turns more often.
pub(crate) fn look_if_due() {
    if let Some(listener) = LISTENER.get() {
        listener.look_after(LOOK_EVERY);
    }
}

/// What the HTTP server is given.
pub(crate) fn listener() -> Option<tiny_http::SslConfig> {
    LISTENER.get().map(|l| tiny_http::SslConfig { config: l.current.clone() })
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
        let mut roots = rustls::RootCertStore::empty();
        roots.add(chain("ca.pem").remove(0)).unwrap();
        let config = rustls::ClientConfig::builder_with_provider(Arc::new(ring::default_provider()))
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_root_certificates(roots)
            .with_no_client_auth();
        rustls::ClientConnection::new(Arc::new(config), "localhost".try_into().unwrap()).unwrap()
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
                 The former certificate is still served"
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
