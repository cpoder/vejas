//! Whom the runtime trusts when it calls over TLS, and what an error of a
//! certificate says to do.

use std::error::Error;
use std::path::Path;
use std::sync::{Arc, OnceLock};

use rustls::pki_types::pem::PemObject;
use rustls::pki_types::CertificateDer;
use rustls::{CertificateError, ClientConfig, RootCertStore};

/// The public authorities that the binary carries, and beside them those of
/// the machine's store, or of the file or folders that `SSL_CERT_FILE` and
/// `SSL_CERT_DIR` name. Read once, at the first use.
pub(crate) fn authorities() -> Arc<RootCertStore> {
    static READ: OnceLock<Arc<RootCertStore>> = OnceLock::new();
    READ.get_or_init(|| {
        if let Some(why) = std::env::var_os("SSL_CERT_FILE").and_then(|file| unusable(Path::new(&file))) {
            eprintln!("[vejas] {why}");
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
    Some(format!("SSL_CERT_FILE {file:?} {why}. Without it, the public authorities serve"))
}

/// The client config of a connection that has no `CA` of its own.
pub(crate) fn default_tls() -> Arc<ClientConfig> {
    static MADE: OnceLock<Arc<ClientConfig>> = OnceLock::new();
    MADE.get_or_init(|| {
        let builder = ClientConfig::builder_with_provider(Arc::new(rustls::crypto::ring::default_provider()))
            .with_safe_default_protocol_versions()
            .expect("ring has the default protocol versions");
        Arc::new(builder.with_root_certificates(authorities()).with_no_client_auth())
    })
    .clone()
}

/// What `error`, or one of its causes, says to do when it is about the
/// certificate of the system called. Nothing of the certificate is quoted.
pub(crate) fn said(mut error: &(dyn Error + 'static)) -> Option<&'static str> {
    let tls = loop {
        if let Some(tls) = error.downcast_ref::<rustls::Error>() {
            break tls;
        }
        // an io::Error gives its inner error's cause, not the inner error
        error = match error.downcast_ref::<std::io::Error>().and_then(|io| io.get_ref()) {
            Some(inner) => inner,
            None => error.source()?,
        };
    };
    let rustls::Error::InvalidCertificate(why) = tls else { return None };
    use CertificateError as C;
    Some(match why {
        C::UnknownIssuer => "its certificate is signed by no authority this runtime knows: name it with CA in the connector, or for every connection with SSL_CERT_FILE",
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

    pub(crate) const CA: &str = include_str!("../tests/tls/ca.pem");
    pub(crate) const SERVER: (&str, &str) = (include_str!("../tests/tls/server.pem"), include_str!("../tests/tls/server-key.pem"));
    pub(crate) const CLIENT_CA: &str = include_str!("../tests/tls/client-ca.pem");

    pub(crate) const HTTP_OK: &[u8] = b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nok";
    /// An MQTT broker's CONNACK: taken, no session.
    pub(crate) const CONNACK: &[u8] = &[0x20, 0x02, 0x00, 0x00];

    pub(crate) fn certificates(pem: &str) -> Vec<CertificateDer<'static>> {
        CertificateDer::pem_slice_iter(pem.as_bytes()).collect::<Result<_, _>>().unwrap()
    }

    /// The port of a listener on `address` that answers `answer` to what each
    /// connection sends first. `clients`: the authority of the certificate it
    /// asks a client for.
    pub(crate) fn serve(address: &str, pair: (&str, &str), clients: Option<&str>, answer: &'static [u8]) -> u16 {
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
        std::thread::spawn(move || {
            for socket in listener.incoming().flatten() {
                let config = config.clone();
                std::thread::spawn(move || {
                    socket.set_read_timeout(Some(std::time::Duration::from_secs(5))).unwrap();
                    let mut stream = StreamOwned::new(ServerConnection::new(config).unwrap(), socket);
                    let mut first = [0u8; 4096];
                    if stream.read(&mut first).is_ok_and(|n| n > 0) && stream.write_all(answer).is_ok() {
                        stream.conn.send_close_notify();
                        let _ = stream.flush();
                        let _ = stream.read_to_end(&mut Vec::new());
                    }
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
        assert_eq!(beside_public(certificates(CA)).len(), public + 1);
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
        assert_eq!(unusable(&file("ca.pem", CA)), None);
        let empty = unusable(&file("empty.pem", "nothing")).unwrap();
        assert!(empty.contains("empty.pem") && empty.contains("holds no certificate"), "{empty}");
        let cut = unusable(&file("cut.pem", "-----BEGIN CERTIFICATE-----\nMIIB\n")).unwrap();
        assert!(cut.contains("cut.pem") && cut.contains("holds no PEM certificate"), "{cut}");
        let gone = unusable(&dir.join("gone.pem")).unwrap();
        assert!(gone.contains("gone.pem") && gone.contains("cannot be read"), "{gone}");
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
    }
}
