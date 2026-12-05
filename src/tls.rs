//! TLS termination via rustls.
//!
//! When `--tls-cert` and `--tls-key` are given, the listener serves TLS
//! instead of plaintext — there is no mixed mode on one port, which keeps the
//! story simple: a port is either encrypted or it is not.

use std::io;
use std::path::Path;
use std::sync::Arc;
use tokio_rustls::rustls::pki_types::{CertificateDer, PrivateKeyDer};
use tokio_rustls::rustls::ServerConfig;
use tokio_rustls::TlsAcceptor;

/// Install the process-wide crypto provider (calling it twice is fine).
/// ring is chosen over aws-lc-rs deliberately: it compiles everywhere with
/// no cmake/bindgen toolchain, and a cache protocol does not need
/// post-quantum key exchange — which is all the deprecation is about.
pub fn install_provider() {
    #[allow(deprecated)]
    let _ = tokio_rustls::rustls::crypto::ring::default_provider().install_default();
}

/// Build an acceptor from PEM files (certificate chain + private key).
pub fn acceptor(cert_path: &Path, key_path: &Path) -> io::Result<TlsAcceptor> {
    install_provider();

    let certs: Vec<CertificateDer<'static>> =
        rustls_pemfile::certs(&mut io::BufReader::new(std::fs::File::open(cert_path)?))
            .collect::<Result<_, _>>()?;
    if certs.is_empty() {
        return Err(bad_data(format!(
            "no certificates found in {}",
            cert_path.display()
        )));
    }
    let key: PrivateKeyDer<'static> =
        rustls_pemfile::private_key(&mut io::BufReader::new(std::fs::File::open(key_path)?))?
            .ok_or_else(|| bad_data(format!("no private key found in {}", key_path.display())))?;

    let config = ServerConfig::builder()
        .with_no_client_auth()
        .with_single_cert(certs, key)
        .map_err(|e| bad_data(format!("invalid certificate/key pair: {e}")))?;
    Ok(TlsAcceptor::from(Arc::new(config)))
}

fn bad_data(msg: String) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, msg)
}
