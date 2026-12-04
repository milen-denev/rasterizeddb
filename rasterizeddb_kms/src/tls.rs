//! TLS 1.3 only. The server's certificate is a public CA's (`tls_cert`,
//! `tls_key`, read again every minute so a renewal needs no restart) or one
//! the service's own CA issues itself at start, renewed daily, its key only
//! in memory. Client certificates are checked against the service's own CA:
//! the issuing one, and through a rollover (`admin ca prepare`, `activate`,
//! `retire`) the next and the earlier ones too.
//! With `require_client_cert` (the default) a connection without one is
//! refused in the handshake; otherwise it may still bring a bearer token.

use std::sync::Arc;

use parking_lot::RwLock;
use rustls::ServerConfig;
use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, PrivateKeyDer};
use rustls::server::WebPkiClientVerifier;

use crate::ca::Ca;
use crate::config::Config;

pub struct Tls {
    current: RwLock<Arc<ServerConfig>>,
}

pub fn provider() -> Arc<rustls::crypto::CryptoProvider> {
    // With the key exchange every endpoint uses: hybrid ML-KEM-768 first
    // unless RDB_TLS_KEY_EXCHANGE says otherwise.
    #[cfg(feature = "fips")]
    return Arc::new(rastcp::tls::with_key_exchange(rustls::crypto::default_fips_provider()));
    #[cfg(not(feature = "fips"))]
    Arc::new(rastcp::tls::default_provider())
}

fn build(trusted: &[Vec<u8>], chain: Vec<CertificateDer<'static>>, key: PrivateKeyDer<'static>, require_client_cert: bool) -> Result<ServerConfig, String> {
    let mut roots = rustls::RootCertStore::empty();
    for der in trusted {
        roots.add(CertificateDer::from(der.clone())).map_err(|e| format!("a CA certificate: {e}"))?;
    }
    let builder = WebPkiClientVerifier::builder_with_provider(Arc::new(roots), provider());
    let builder = if require_client_cert { builder } else { builder.allow_unauthenticated() };
    let verifier = builder.build().map_err(|e| format!("the client verifier: {e}"))?;
    let mut config = ServerConfig::builder_with_provider(provider())
        .with_protocol_versions(&[&rustls::version::TLS13])
        .map_err(|e| e.to_string())?
        .with_client_cert_verifier(verifier)
        .with_single_cert(chain, key)
        .map_err(|e| format!("the server certificate: {e}"))?;
    config.alpn_protocols = vec![b"http/1.1".to_vec()];
    // One request per connection: no tickets or resumption to keep.
    config.session_storage = Arc::new(rustls::server::NoServerSessionStorage {});
    config.send_tls13_tickets = 0;
    Ok(config)
}

fn from_files(config: &Config) -> Result<(Vec<CertificateDer<'static>>, PrivateKeyDer<'static>), String> {
    let (cert, key) = (config.tls_cert.as_ref().expect("checked"), config.tls_key.as_ref().expect("checked"));
    let chain = CertificateDer::pem_file_iter(cert)
        .and_then(|it| it.collect::<Result<Vec<_>, _>>())
        .map_err(|e| format!("{}: {e}", cert.display()))?;
    let key = PrivateKeyDer::from_pem_file(key).map_err(|e| format!("{}: {e}", key.display()))?;
    Ok((chain, key))
}

impl Tls {
    /// `ca` issues the server certificate; client certificates may chain to
    /// any of `trusted` (which names `ca` too).
    pub fn new(config: &Config, ca: &Ca, trusted: &[Vec<u8>]) -> Result<Tls, String> {
        let (chain, key) = Self::material(config, ca)?;
        Ok(Tls { current: RwLock::new(Arc::new(build(trusted, chain, key, config.require_client_cert)?)) })
    }

    fn material(config: &Config, ca: &Ca) -> Result<(Vec<CertificateDer<'static>>, PrivateKeyDer<'static>), String> {
        if config.tls_cert.is_some() { from_files(config) } else { ca.issue_server(&config.server_names, config.server_cert_days) }
    }

    pub fn current(&self) -> Arc<ServerConfig> {
        self.current.read().clone()
    }

    /// Takes the files again, or a fresh certificate from the CA.
    pub fn refresh(&self, config: &Config, ca: &Ca, trusted: &[Vec<u8>]) {
        match Self::material(config, ca).and_then(|(c, k)| build(trusted, c, k, config.require_client_cert)) {
            Ok(next) => *self.current.write() = Arc::new(next),
            Err(e) => log::error!("the server certificate could not be renewed: {e} (the old one is kept)"),
        }
    }
}
