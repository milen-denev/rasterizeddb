//! Key-encryption keys: where a customer-controlled database's data key is
//! wrapped and unwrapped. The key-encryption key never enters this process
//! (for the HTTP provider); only the wrapped data key is stored here.
//!
//! Providers, by URI:
//!
//! - `kms+https://host[:port]/path?key=<id>[&token-file=<path>|&token-env=<VAR>]
//!   [&cert=<pem>&cert-key=<pem>][&ca=<pem>][&timeout=<secs>]`: a generic key
//!   service over HTTPS. `POST <path>/wrap` with
//!   `{"key_id","context","plaintext"}` answers `{"ciphertext"}`;
//!   `POST <path>/unwrap` with `{"key_id","context","ciphertext"}` answers
//!   `{"plaintext"}` (both base64). Authenticated by a bearer token (read from
//!   a file or an environment variable, never written in the URI), by a
//!   client certificate (mTLS), or both. 401, 403 and 404 mean the customer
//!   revoked or never granted the key; anything else is the service being
//!   unavailable. Every KMS that has a wrap/unwrap API (OCI Vault's
//!   `encrypt`/`decrypt`, AWS KMS's, Vault Transit) sits behind this with a
//!   thin proxy that holds its credentials on the customer's side.
//! - `okms+https://<region>.okms.ovh.net/api/<okms-id>/v1/servicekey/<key-id>
//!   ?cert=<pem>&cert-key=<pem>[&ca=<pem>][&timeout=<secs>]` (or a bearer
//!   token, as above): an OVHcloud KMS service key (type `oct`, operations
//!   `encrypt`/`decrypt`). `POST …/encrypt` with `{"plaintext","context"}`
//!   answers `{"ciphertext"}` (OVH's own text, stored as it comes);
//!   `POST …/decrypt` with `{"ciphertext","context"}` answers
//!   `{"plaintext"}`. The key never leaves OVH's service.
//! - **Several hosts** (`kms+https://kms-a:8443,kms-b:8443/v1?key=…`): the
//!   same service on more than one node (the active one and its standbys).
//!   They are tried in order; the next one only when this one is
//!   *unavailable* (no connection, a timeout, 429 or 5xx, which is what a
//!   standby answers). A refusal (401, 403, 404) is final: another node of the
//!   same service would refuse the same way. Each host's certificate must
//!   name it.
//! - `kms+http://127.0.0.1:<port>/…`: the same in plain HTTP, to a loopback
//!   address only (a sidecar on the same host; tests).
//! - `file:<path>`: a 32-byte key-encryption key in a local file (raw, or 64
//!   hex digits). For tests and single-host installations: deleting the file
//!   revokes the key.
//!
//! The context (`rasterizeddb:<database>`) is bound into every wrap, so one
//! database's wrapped key does not unwrap as another's.

use std::io::{self, Read, Write};
use std::net::TcpStream;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use zeroize::Zeroizing;

/// A data key: 32 random bytes, wiped when dropped.
pub type DataKey = Zeroizing<[u8; 32]>;

/// Why a key could not be had.
#[derive(Debug, Clone)]
pub enum KekError {
    /// The provider answered, and refused: the customer revoked the key (or
    /// never granted it). A running database closes on this.
    Denied(String),
    /// The provider could not be reached or failed: maybe for a moment. A
    /// running database stays open on this; a closed one stays closed.
    Unavailable(String),
    /// The URI or the stored key is wrong.
    Invalid(String),
}

impl std::fmt::Display for KekError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            KekError::Denied(why) => write!(f, "the key was refused: {why}"),
            KekError::Unavailable(why) => write!(f, "the key service is unavailable: {why}"),
            KekError::Invalid(why) => write!(f, "{why}"),
        }
    }
}

pub trait Kek: Send + Sync {
    /// The provider, for messages: never anything secret.
    fn describe(&self) -> String;
    fn wrap(&self, key: &[u8; 32], context: &str) -> Result<Vec<u8>, KekError>;
    fn unwrap(&self, wrapped: &[u8], context: &str) -> Result<DataKey, KekError>;
}

/// A provider another crate adds (the enterprise build's PKCS#11, TPM):
/// tried for a URI starting with its prefix.
pub type Factory = fn(&str) -> Result<Box<dyn Kek>, String>;

static EXTRA: parking_lot::RwLock<Vec<(&'static str, Factory)>> = parking_lot::RwLock::new(Vec::new());

/// Registers `factory` for URIs that start with `prefix`.
pub fn register(prefix: &'static str, factory: Factory) {
    EXTRA.write().push((prefix, factory));
}

/// The provider `uri` names.
pub fn provider(uri: &str) -> Result<Box<dyn Kek>, String> {
    if let Some(path) = uri.strip_prefix("file:") {
        return Ok(Box::new(FileKek { path: PathBuf::from(path) }));
    }
    if uri.starts_with("kms+https://") || uri.starts_with("kms+http://") || uri.starts_with("okms+https://") {
        return Ok(Box::new(HttpKek::parse(uri)?));
    }
    for (prefix, factory) in EXTRA.read().iter() {
        if uri.starts_with(prefix) {
            return factory(uri);
        }
    }
    Err(format!(
        "unknown key provider '{}': expected kms+https://…, okms+https://…, file:…",
        uri.split(':').next().unwrap_or(uri)
    ))
}

/// Checks `uri` names a provider and carries no secret, before anything is
/// stored under it.
pub fn check_uri(uri: &str) -> Result<(), String> {
    let query = uri.split_once('?').map(|(_, q)| q).unwrap_or("");
    for pair in query.split('&') {
        let name = pair.split('=').next().unwrap_or("");
        if matches!(name, "token" | "password" | "secret") {
            return Err(format!(
                "the key URI carries a secret ('{name}='): name a token-file or token-env instead, \
                 since the URI is stored in the clear"
            ));
        }
    }
    provider(uri).map(|_| ())
}

const KEK_AAD: &[u8] = b"rasterizeddb tde kek v1|";

struct FileKek {
    path: PathBuf,
}

impl FileKek {
    fn kek(&self) -> Result<Zeroizing<[u8; 32]>, KekError> {
        let raw = match std::fs::read(&self.path) {
            Ok(raw) => Zeroizing::new(raw),
            Err(e) if e.kind() == io::ErrorKind::NotFound => {
                return Err(KekError::Denied(format!("{} is gone", self.path.display())));
            }
            Err(e) if e.kind() == io::ErrorKind::PermissionDenied => {
                return Err(KekError::Denied(format!("{} cannot be read", self.path.display())));
            }
            Err(e) => return Err(KekError::Unavailable(format!("{}: {e}", self.path.display()))),
        };
        let mut key = Zeroizing::new([0u8; 32]);
        let text = std::str::from_utf8(&raw).ok().map(str::trim);
        match text {
            Some(hex) if hex.len() == 64 && hex.bytes().all(|b| b.is_ascii_hexdigit()) => {
                for (i, byte) in key.iter_mut().enumerate() {
                    *byte = u8::from_str_radix(&hex[2 * i..2 * i + 2], 16).expect("hex checked");
                }
            }
            _ if raw.len() == 32 => key.copy_from_slice(&raw),
            _ => {
                return Err(KekError::Invalid(format!(
                    "{} holds no key: 32 raw bytes or 64 hex digits",
                    self.path.display()
                )));
            }
        }
        Ok(key)
    }
}

impl Kek for FileKek {
    fn describe(&self) -> String {
        format!("file:{}", self.path.display())
    }

    fn wrap(&self, key: &[u8; 32], context: &str) -> Result<Vec<u8>, KekError> {
        let kek = self.kek()?;
        // A random nonce: a file KEK wraps one data key per database and per
        // rotation, so the 2^32 budget of random 96-bit nonces is never near.
        let mut nonce = [0u8; 12];
        super::fill_random(&mut nonce).map_err(|e| KekError::Unavailable(e.to_string()))?;
        let mut out = vec![1u8];
        out.extend_from_slice(&nonce);
        let sealed = super::aead_seal(&kek, &nonce, &[KEK_AAD, context.as_bytes()].concat(), key)
            .map_err(|e| KekError::Unavailable(e.to_string()))?;
        out.extend_from_slice(&sealed);
        Ok(out)
    }

    fn unwrap(&self, wrapped: &[u8], context: &str) -> Result<DataKey, KekError> {
        let kek = self.kek()?;
        if wrapped.len() != 1 + 12 + 32 + 16 || wrapped[0] != 1 {
            return Err(KekError::Invalid("the wrapped key is not one this provider made".into()));
        }
        let plain = super::aead_open(&kek, &wrapped[1..13], &[KEK_AAD, context.as_bytes()].concat(), &wrapped[13..])
            .map_err(|_| KekError::Denied(format!("{} does not unwrap this key", self.describe())))?;
        let mut key = Zeroizing::new([0u8; 32]);
        key.copy_from_slice(&plain);
        Ok(key)
    }
}

/// The generic key service over HTTP(S).
struct HttpKek {
    /// OVHcloud KMS's `encrypt`/`decrypt` instead of this crate's
    /// `wrap`/`unwrap`.
    okms: bool,
    tls: bool,
    /// Every host, in the order they are tried.
    hosts: Vec<(String, u16)>,
    path: String,
    key_id: String,
    token: Option<TokenSource>,
    client_cert: Option<(PathBuf, PathBuf)>,
    ca: Option<PathBuf>,
    timeout: Duration,
}

enum TokenSource {
    File(PathBuf),
    Env(String),
}

fn query_value(raw: &str) -> String {
    // Percent-decoding of the few characters a path or an id needs.
    let mut out = Vec::with_capacity(raw.len());
    let bytes = raw.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' && i + 2 < bytes.len() {
            if let Ok(b) = u8::from_str_radix(&raw[i + 1..i + 3], 16) {
                out.push(b);
                i += 3;
                continue;
            }
        }
        out.push(bytes[i]);
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

/// The longest bearer token read, in bytes.
const TOKEN_MAX: u64 = 64 * 1024;

/// The bearer token in `raw`: one line. Anything else (a key file, a list of
/// passwords, an endless device named by mistake or on purpose) is not sent
/// to the key service, and a line break would write headers of its own.
fn bearer(raw: Zeroizing<String>) -> Result<Zeroizing<String>, KekError> {
    let token = raw.trim();
    if raw.len() as u64 > TOKEN_MAX || token.is_empty() || token.chars().any(char::is_control) {
        return Err(KekError::Invalid("the key service's token is not one line of text".into()));
    }
    Ok(Zeroizing::new(token.to_string()))
}

impl HttpKek {
    fn parse(uri: &str) -> Result<Self, String> {
        let okms = uri.starts_with("okms+https://");
        let (tls, rest) = if let Some(rest) = uri.strip_prefix("kms+https://").or_else(|| uri.strip_prefix("okms+https://")) {
            (true, rest)
        } else if let Some(rest) = uri.strip_prefix("kms+http://") {
            (false, rest)
        } else {
            return Err("not a kms+http(s) URI".into());
        };
        let (address, query) = rest.split_once('?').unwrap_or((rest, ""));
        let (authority, path) = match address.find('/') {
            Some(i) => (&address[..i], address[i..].trim_end_matches('/').to_string()),
            None => (address, String::new()),
        };
        let default_port = if tls { 443 } else { 80 };
        let bad_port = || "a bad port in the key URI".to_string();
        let one = |authority: &str| -> Result<(String, u16), String> {
            let (host, port) = if let Some(rest) = authority.strip_prefix('[') {
                let (h, after) = rest.split_once(']').ok_or("an unclosed [ in the key URI")?;
                match after.strip_prefix(':') {
                    Some(p) => (h.to_string(), p.parse::<u16>().map_err(|_| bad_port())?),
                    None if after.is_empty() => (h.to_string(), default_port),
                    None => return Err(bad_port()),
                }
            } else {
                match authority.split_once(':') {
                    Some((h, p)) => (h.to_string(), p.parse::<u16>().map_err(|_| bad_port())?),
                    None => (authority.to_string(), default_port),
                }
            };
            if host.is_empty() {
                return Err("the key URI has no host".into());
            }
            if !tls {
                let loopback = host == "localhost"
                    || host.parse::<std::net::IpAddr>().is_ok_and(|ip| ip.is_loopback());
                if !loopback {
                    return Err(
                        "kms+http:// is for a loopback key service only: a token must not cross a network in the clear"
                            .into(),
                    );
                }
            }
            Ok((host, port))
        };
        let hosts = authority.split(',').map(|a| one(a.trim())).collect::<Result<Vec<_>, String>>()?;
        if hosts.len() > 8 {
            return Err("a key URI names at most 8 hosts".into());
        }
        let mut kek = HttpKek {
            okms,
            tls,
            hosts,
            path,
            key_id: String::new(),
            token: None,
            client_cert: None,
            ca: None,
            timeout: Duration::from_secs(10),
        };
        let mut cert = None;
        let mut cert_key = None;
        for pair in query.split('&').filter(|p| !p.is_empty()) {
            let (name, value) = pair.split_once('=').unwrap_or((pair, ""));
            let value = query_value(value);
            match name {
                "key" => kek.key_id = value,
                "token-file" => kek.token = Some(TokenSource::File(PathBuf::from(value))),
                "token-env" => kek.token = Some(TokenSource::Env(value)),
                "cert" => cert = Some(PathBuf::from(value)),
                "cert-key" => cert_key = Some(PathBuf::from(value)),
                "ca" => kek.ca = Some(PathBuf::from(value)),
                "timeout" => {
                    kek.timeout = Duration::from_secs(
                        value.parse::<u64>().map_err(|_| "a bad timeout in the key URI".to_string())?.clamp(1, 120),
                    )
                }
                "token" | "password" | "secret" => {
                    return Err("the key URI must not carry a secret: use token-file= or token-env=".into());
                }
                other => return Err(format!("the key URI has an unknown parameter '{other}'")),
            }
        }
        if kek.okms {
            // The key is the path's last part: …/v1/servicekey/<key-id>.
            match kek.path.rsplit_once("/servicekey/") {
                Some((_, id)) if !id.is_empty() && !id.contains('/') => {
                    if !kek.key_id.is_empty() && kek.key_id != id {
                        return Err("okms+https: key= differs from the service key in the path".into());
                    }
                    kek.key_id = id.to_string();
                }
                _ => return Err("an okms+https URI ends in /api/<okms-id>/v1/servicekey/<key-id>".into()),
            }
        }
        if kek.key_id.is_empty() {
            return Err("the key URI names no key (key=…)".into());
        }
        match (cert, cert_key) {
            (Some(c), Some(k)) => kek.client_cert = Some((c, k)),
            (None, None) => {}
            _ => return Err("a client certificate needs both cert= and cert-key=".into()),
        }
        if kek.token.is_none() && kek.client_cert.is_none() {
            return Err("the key URI has no credential: token-file=, token-env= or cert=/cert-key=".into());
        }
        if kek.client_cert.is_some() && !kek.tls {
            return Err("a client certificate needs kms+https://".into());
        }
        Ok(kek)
    }

    fn token(&self) -> Result<Option<Zeroizing<String>>, KekError> {
        match &self.token {
            None => Ok(None),
            Some(TokenSource::Env(var)) => {
                let raw = std::env::var(var).map_err(|_| KekError::Invalid(format!("the token variable {var} is not set")))?;
                bearer(Zeroizing::new(raw)).map(Some)
            }
            Some(TokenSource::File(path)) => {
                let mut raw = Zeroizing::new(String::new());
                std::fs::File::open(path)
                    .and_then(|f| f.take(TOKEN_MAX + 1).read_to_string(&mut raw))
                    .map_err(|e| KekError::Invalid(format!("the token file {}: {e}", path.display())))?;
                bearer(raw).map(Some)
            }
        }
    }

    fn tls_config(&self) -> Result<Arc<rustls::ClientConfig>, KekError> {
        use rustls::pki_types::pem::PemObject;
        use rustls::pki_types::{CertificateDer, PrivateKeyDer};
        let mut roots = rustls::RootCertStore::empty();
        match &self.ca {
            Some(ca) => {
                for cert in CertificateDer::pem_file_iter(ca)
                    .map_err(|e| KekError::Invalid(format!("the CA file {}: {e}", ca.display())))?
                {
                    let cert = cert.map_err(|e| KekError::Invalid(format!("the CA file {}: {e}", ca.display())))?;
                    roots.add(cert).map_err(|e| KekError::Invalid(format!("the CA file {}: {e}", ca.display())))?;
                }
            }
            None => roots.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned()),
        }
        let builder = rustls::ClientConfig::builder().with_root_certificates(roots);
        let config = match &self.client_cert {
            None => builder.with_no_client_auth(),
            Some((cert, key)) => {
                let chain = CertificateDer::pem_file_iter(cert)
                    .and_then(|it| it.collect::<Result<Vec<_>, _>>())
                    .map_err(|e| KekError::Invalid(format!("the client certificate {}: {e}", cert.display())))?;
                let key = PrivateKeyDer::from_pem_file(key)
                    .map_err(|e| KekError::Invalid(format!("the client key {}: {e}", key.display())))?;
                builder
                    .with_client_auth_cert(chain, key)
                    .map_err(|e| KekError::Invalid(format!("the client certificate: {e}")))?
            }
        };
        Ok(Arc::new(config))
    }

    /// One POST of `payload` (a JSON object, wiped after), answered by the
    /// JSON body it returns (wiped when the caller drops it): to each host in
    /// turn while they are unavailable.
    fn call(&self, op: &str, payload: Zeroizing<Vec<u8>>) -> Result<Zeroizing<Vec<u8>>, KekError> {
        let mut last = None;
        for (host, port) in &self.hosts {
            match self.call_at(host, *port, op, &payload) {
                Err(KekError::Unavailable(why)) => {
                    if self.hosts.len() > 1 {
                        log::warn!("the key service at {host}:{port} is unavailable ({why}); trying the next host");
                    }
                    last = Some(KekError::Unavailable(why));
                }
                other => return other,
            }
        }
        Err(last.unwrap_or_else(|| KekError::Unavailable("no host".into())))
    }

    fn call_at(&self, host: &str, port: u16, op: &str, payload: &[u8]) -> Result<Zeroizing<Vec<u8>>, KekError> {
        crate::core::policy_hooks::tenancy()
            .may_connect(host, port)
            .map_err(KekError::Invalid)?;
        let token = self.token()?;
        let mut request = Zeroizing::new(Vec::with_capacity(512 + payload.len()));
        let authority = if (self.tls && port == 443) || (!self.tls && port == 80) {
            host.to_string()
        } else {
            format!("{}:{}", host, port)
        };
        write!(
            request,
            "POST {}/{op} HTTP/1.1\r\nHost: {authority}\r\nContent-Type: application/json\r\n\
             Content-Length: {}\r\nConnection: close\r\nUser-Agent: rasterizeddb-tde\r\n",
            self.path,
            payload.len()
        )
        .expect("a Vec");
        if let Some(token) = &token {
            request.extend_from_slice(b"Authorization: Bearer ");
            request.extend_from_slice(token.as_bytes());
            request.extend_from_slice(b"\r\n");
        }
        request.extend_from_slice(b"\r\n");
        request.extend_from_slice(payload);

        let unavailable = |e: io::Error| KekError::Unavailable(format!("{}:{}: {e}", host, port));
        let address = std::net::ToSocketAddrs::to_socket_addrs(&(host, port))
            .map_err(unavailable)?
            .next()
            .ok_or_else(|| KekError::Unavailable(format!("{host} does not resolve")))?;
        let tcp = TcpStream::connect_timeout(&address, self.timeout).map_err(unavailable)?;
        // A TLS handshake and one small request: several short writes, each
        // of which Nagle would hold back for the peer's delayed ACK (~40 ms a
        // call).
        let _ = tcp.set_nodelay(true);
        tcp.set_read_timeout(Some(self.timeout)).map_err(unavailable)?;
        tcp.set_write_timeout(Some(self.timeout)).map_err(unavailable)?;
        let mut response = Vec::new();
        if self.tls {
            let name = rustls::pki_types::ServerName::try_from(host.to_string())
                .map_err(|_| KekError::Invalid(format!("'{host}' is not a TLS server name")))?;
            let conn = rustls::ClientConnection::new(self.tls_config()?, name)
                .map_err(|e| KekError::Invalid(format!("TLS: {e}")))?;
            let mut stream = rustls::StreamOwned::new(conn, tcp);
            stream.write_all(&request).map_err(unavailable)?;
            read_capped(&mut stream, &mut response).map_err(unavailable)?;
        } else {
            let mut tcp = tcp;
            tcp.write_all(&request).map_err(unavailable)?;
            read_capped(&mut tcp, &mut response).map_err(unavailable)?;
        }
        let response = Zeroizing::new(response);
        let (status, body, expires_in) = parse_response(&response).map_err(KekError::Unavailable)?;
        if let Some(secs) = expires_in {
            warn_expiry(host, port, secs);
        }
        match status {
            200 => Ok(body),
            401 | 403 | 404 => Err(KekError::Denied(format!("the key service answered {status} to {op}{}", error_text(&body)))),
            _ => Err(KekError::Unavailable(format!("the key service answered {status} to {op}{}", error_text(&body)))),
        }
    }
}

/// Reads to the end of the stream, at most 1 MiB: a key service's answer is
/// a few hundred bytes. A TLS peer that closes without `close_notify` ends
/// the read too: the length check below catches a cut body.
fn read_capped(stream: &mut impl Read, out: &mut Vec<u8>) -> io::Result<()> {
    let mut buf = [0u8; 8192];
    loop {
        match stream.read(&mut buf) {
            Ok(0) => return Ok(()),
            Ok(n) => {
                out.extend_from_slice(&buf[..n]);
                if out.len() > 1 << 20 {
                    return Err(io::Error::other("the key service's answer is over 1 MiB"));
                }
            }
            Err(e) if e.kind() == io::ErrorKind::UnexpectedEof && !out.is_empty() => return Ok(()),
            Err(e) => return Err(e),
        }
    }
}

/// The reason a refusal or a fault carries (`{"error":"…"}`), for the
/// operator: ` (key disabled)`, or nothing. Never a secret: a 200 is not
/// read here, and the text is cut and kept to printable ASCII.
fn error_text(body: &[u8]) -> String {
    let Ok(v) = serde_json::from_slice::<serde_json::Value>(body) else { return String::new() };
    match v.get("error").and_then(|e| e.as_str()) {
        Some(e) if !e.is_empty() => {
            let cut: String = e.chars().filter(|c| c.is_ascii_graphic() || *c == ' ').take(120).collect();
            format!(" ({cut})")
        }
        _ => String::new(),
    }
}

/// `rasterizeddb_kms` says how long the credential a request used still
/// lives (`X-Rdb-Kms-Credential-Expires-In`, seconds). Under 30 days this
/// warns, at most once an hour: an expired certificate or token leaves a
/// running database open but stops the next start.
fn warn_expiry(host: &str, port: u16, secs: u64) {
    use std::sync::atomic::{AtomicU64, Ordering};
    static LAST: AtomicU64 = AtomicU64::new(0);
    if secs >= 30 * 86_400 {
        return;
    }
    let now = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map(|d| d.as_secs()).unwrap_or(0);
    let last = LAST.load(Ordering::Relaxed);
    if now.saturating_sub(last) < 3600 || LAST.compare_exchange(last, now, Ordering::Relaxed, Ordering::Relaxed).is_err() {
        return;
    }
    log::warn!(
        "the credential for the key service at {host}:{port} expires in {} day(s) {} hour(s): have a new certificate or token issued before then",
        secs / 86_400,
        (secs % 86_400) / 3600
    );
}

/// The status, the body, and the credential's remaining life if the service
/// named it.
fn parse_response(raw: &[u8]) -> Result<(u16, Zeroizing<Vec<u8>>, Option<u64>), String> {
    let split = raw
        .windows(4)
        .position(|w| w == b"\r\n\r\n")
        .ok_or("the key service's answer has no end of headers")?;
    let head = std::str::from_utf8(&raw[..split]).map_err(|_| "the key service's headers are not text")?;
    let mut lines = head.split("\r\n");
    let status_line = lines.next().unwrap_or("");
    let status = status_line
        .split_whitespace()
        .nth(1)
        .and_then(|s| s.parse::<u16>().ok())
        .ok_or_else(|| format!("the key service answered '{}'", status_line.chars().take(40).collect::<String>()))?;
    let mut length = None;
    let mut chunked = false;
    let mut expires_in = None;
    for line in lines {
        if let Some((name, value)) = line.split_once(':') {
            let value = value.trim();
            if name.eq_ignore_ascii_case("content-length") {
                length = Some(value.parse::<usize>().map_err(|_| "a bad Content-Length")?);
            } else if name.eq_ignore_ascii_case("transfer-encoding") && value.eq_ignore_ascii_case("chunked") {
                chunked = true;
            } else if name.eq_ignore_ascii_case("x-rdb-kms-credential-expires-in") {
                expires_in = value.parse::<u64>().ok();
            }
        }
    }
    let rest = &raw[split + 4..];
    let body = if chunked {
        let mut body = Vec::new();
        let mut at = 0;
        loop {
            let line_end = rest[at..].windows(2).position(|w| w == b"\r\n").ok_or("a cut chunked body")? + at;
            let size_text = std::str::from_utf8(&rest[at..line_end]).map_err(|_| "a bad chunk size")?;
            let size = usize::from_str_radix(size_text.split(';').next().unwrap_or("").trim(), 16)
                .map_err(|_| "a bad chunk size")?;
            at = line_end + 2;
            if size == 0 {
                break;
            }
            if rest.len() < at + size + 2 {
                return Err("a cut chunked body".into());
            }
            body.extend_from_slice(&rest[at..at + size]);
            at += size + 2;
        }
        body
    } else {
        match length {
            Some(n) if rest.len() >= n => rest[..n].to_vec(),
            Some(_) => return Err("the key service's answer was cut short".into()),
            None => rest.to_vec(),
        }
    };
    Ok((status, Zeroizing::new(body), expires_in))
}

/// `text` as a JSON string literal (an id or a context: nothing secret).
fn json_string(text: &str) -> String {
    serde_json::to_string(text).expect("a string serializes")
}

fn b64() -> base64::engine::GeneralPurpose {
    base64::engine::general_purpose::STANDARD
}

impl Kek for HttpKek {
    fn describe(&self) -> String {
        let hosts = self.hosts.iter().map(|(h, p)| format!("{h}:{p}")).collect::<Vec<_>>().join(",");
        format!(
            "{}kms+{}://{}{} key {}",
            if self.okms { "o" } else { "" },
            if self.tls { "https" } else { "http" },
            hosts,
            self.path,
            self.key_id
        )
    }

    fn wrap(&self, key: &[u8; 32], context: &str) -> Result<Vec<u8>, KekError> {
        use base64::Engine;
        let plaintext = Zeroizing::new(b64().encode(key));
        // Written by hand into a buffer that is wiped: a `serde_json::Value`
        // would keep a copy of the key it never wipes.
        let mut payload = Zeroizing::new(Vec::with_capacity(160));
        if !self.okms {
            payload.extend_from_slice(b"{\"key_id\":");
            payload.extend_from_slice(json_string(&self.key_id).as_bytes());
            payload.extend_from_slice(b",");
        } else {
            payload.extend_from_slice(b"{");
        }
        payload.extend_from_slice(b"\"context\":");
        payload.extend_from_slice(json_string(context).as_bytes());
        payload.extend_from_slice(b",\"plaintext\":\"");
        payload.extend_from_slice(plaintext.as_bytes());
        payload.extend_from_slice(b"\"}");
        let answer = self.call(if self.okms { "encrypt" } else { "wrap" }, payload)?;
        #[derive(serde::Deserialize)]
        struct Wrapped {
            ciphertext: Option<String>,
        }
        let parsed: Wrapped = serde_json::from_slice(&answer)
            .map_err(|e| KekError::Unavailable(format!("the key service answered no JSON: {e}")))?;
        let text = parsed
            .ciphertext
            .ok_or_else(|| KekError::Unavailable("the key service's wrap answer has no ciphertext".into()))?;
        if self.okms {
            // OVH's ciphertext is its own text format: kept as it comes.
            if text.is_empty() || text.len() > 8192 || text.contains(|c: char| c.is_control()) {
                return Err(KekError::Unavailable("the key service's ciphertext has an implausible form".into()));
            }
            return Ok(text.into_bytes());
        }
        let wrapped = b64()
            .decode(text)
            .map_err(|_| KekError::Unavailable("the key service's ciphertext is not base64".into()))?;
        if wrapped.is_empty() || wrapped.len() > 8192 {
            return Err(KekError::Unavailable("the key service's ciphertext has an implausible length".into()));
        }
        Ok(wrapped)
    }

    fn unwrap(&self, wrapped: &[u8], context: &str) -> Result<DataKey, KekError> {
        use base64::Engine;
        let payload = Zeroizing::new(if self.okms {
            let text = std::str::from_utf8(wrapped).map_err(|_| KekError::Invalid("a stored OKMS ciphertext is not text".into()))?;
            format!("{{\"context\":{},\"ciphertext\":{}}}", json_string(context), json_string(text)).into_bytes()
        } else {
            format!(
                "{{\"key_id\":{},\"context\":{},\"ciphertext\":\"{}\"}}",
                json_string(&self.key_id),
                json_string(context),
                b64().encode(wrapped)
            )
            .into_bytes()
        });
        let answer = self.call(if self.okms { "decrypt" } else { "unwrap" }, payload)?;
        // Into a field wiped as soon as it is read: no `Value` keeps a copy.
        #[derive(serde::Deserialize)]
        struct Unwrapped {
            plaintext: Option<String>,
        }
        let parsed: Unwrapped = serde_json::from_slice(&answer)
            .map_err(|e| KekError::Unavailable(format!("the key service answered no JSON: {e}")))?;
        let text = Zeroizing::new(
            parsed
                .plaintext
                .ok_or_else(|| KekError::Unavailable("the key service's unwrap answer has no plaintext".into()))?,
        );
        let plain = Zeroizing::new(
            b64()
                .decode(text.as_bytes())
                .map_err(|_| KekError::Unavailable("the key service's plaintext is not base64".into()))?,
        );
        if plain.len() != 32 {
            return Err(KekError::Invalid("the key service unwrapped a key that is not 32 bytes".into()));
        }
        let mut key = Zeroizing::new([0u8; 32]);
        key.copy_from_slice(&plain);
        Ok(key)
    }
}

#[cfg(test)]
mod token_tests {
    use super::*;

    #[test]
    fn only_one_line_is_a_bearer_token() {
        let token = |s: &str| bearer(Zeroizing::new(s.to_string()));
        assert_eq!(token(" tok-1\r\n").unwrap().as_str(), "tok-1");
        for bad in ["", "root:x:0:0\nbin:x:1:1", "a\r\nX-Admin: 1", "a\0b"] {
            assert!(matches!(token(bad), Err(KekError::Invalid(_))), "{bad:?}");
        }
        assert!(token(&"a".repeat(TOKEN_MAX as usize + 1)).is_err());
    }
}

#[cfg(test)]
pub(crate) mod test_service {
    //! A loopback key service speaking the HTTP provider's protocol, for
    //! tests: it wraps with its own key, and can be told to refuse.

    use super::*;
    use std::sync::atomic::{AtomicBool, Ordering};

    pub struct Service {
        pub port: u16,
        pub revoked: Arc<AtomicBool>,
        pub down: Arc<AtomicBool>,
        pub token: String,
    }

    impl Service {
        pub fn uri(&self, token_env: &str) -> String {
            format!("kms+http://127.0.0.1:{}/v1/keys?key=customer-1&token-env={token_env}", self.port)
        }
    }

    pub fn start() -> Service {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let revoked = Arc::new(AtomicBool::new(false));
        let down = Arc::new(AtomicBool::new(false));
        let token = format!("tok-{port}");
        let mut kek = [0u8; 32];
        super::super::fill_random(&mut kek).unwrap();
        let (r, d, t) = (revoked.clone(), down.clone(), token.clone());
        std::thread::spawn(move || {
            for stream in listener.incoming() {
                let Ok(mut stream) = stream else { continue };
                let mut raw = Vec::new();
                let mut buf = [0u8; 4096];
                // Headers, then Content-Length bytes.
                loop {
                    let n = stream.read(&mut buf).unwrap_or(0);
                    if n == 0 {
                        break;
                    }
                    raw.extend_from_slice(&buf[..n]);
                    if let Some(split) = raw.windows(4).position(|w| w == b"\r\n\r\n") {
                        let head = String::from_utf8_lossy(&raw[..split]).to_string();
                        let len = head
                            .lines()
                            .find_map(|l| l.strip_prefix("Content-Length: "))
                            .and_then(|v| v.trim().parse::<usize>().ok())
                            .unwrap_or(0);
                        if raw.len() >= split + 4 + len {
                            break;
                        }
                    }
                }
                let text = String::from_utf8_lossy(&raw).to_string();
                let split = text.find("\r\n\r\n").unwrap_or(text.len());
                let (head, body) = (&text[..split], text.get(split + 4..).unwrap_or(""));
                let status_body = if d.load(Ordering::SeqCst) {
                    (503, "{}".to_string())
                } else if !head.contains(&format!("Authorization: Bearer {t}")) {
                    (401, "{}".to_string())
                } else if r.load(Ordering::SeqCst) {
                    (403, "{}".to_string())
                } else {
                    let v: serde_json::Value = serde_json::from_str(body).unwrap_or_default();
                    let ctx = v["context"].as_str().unwrap_or("").to_string();
                    use base64::Engine;
                    if head.starts_with("POST /v1/keys/wrap") {
                        let plain = b64().decode(v["plaintext"].as_str().unwrap_or("")).unwrap_or_default();
                        let mut nonce = [0u8; 12];
                        super::super::fill_random(&mut nonce).unwrap();
                        let mut out = nonce.to_vec();
                        out.extend(super::super::aead_seal(&kek, &nonce, ctx.as_bytes(), &plain).unwrap());
                        (200, serde_json::json!({ "ciphertext": b64().encode(out) }).to_string())
                    } else {
                        let c = b64().decode(v["ciphertext"].as_str().unwrap_or("")).unwrap_or_default();
                        match (c.len() > 12).then(|| super::super::aead_open(&kek, &c[..12], ctx.as_bytes(), &c[12..])) {
                            Some(Ok(p)) => (200, serde_json::json!({ "plaintext": b64().encode(&p[..]) }).to_string()),
                            _ => (403, "{}".to_string()),
                        }
                    }
                };
                let _ = write!(
                    stream,
                    "HTTP/1.1 {} X\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                    status_body.0,
                    status_body.1.len(),
                    status_body.1
                );
            }
        });
        Service { port, revoked, down, token }
    }
}
