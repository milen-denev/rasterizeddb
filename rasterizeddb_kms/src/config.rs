//! The service's configuration: one file of `name value` lines, `#` starts a
//! comment, as the enterprise server's own configuration is written.
//!
//! ```text
//! # The key store: an enterprise server on a unix socket (peer login).
//! store            unix:/run/rdb-kms-store/rdb.sock
//! store_role       rdb-kms                 # default: this process's OS user
//! # The root of trust: the store vault's KEY PROVIDER, used when the vault
//! # is first made (later: `admin root rotate`).
//! root_key         pkcs11:module=/usr/lib/x86_64-linux-gnu/libtpm2_pkcs11.so;token=rdb;key=kms-root
//! # The network listener: IPv6 first, IPv4 optional, one line each.
//! listen           [::]:8443
//! listen           0.0.0.0:8443
//! path             /v1                     # POST <path>/wrap, <path>/unwrap
//! # TLS: the service's own CA issues its certificate for these names, unless
//! # tls_cert/tls_key name a certificate (a public CA's).
//! server_name      kms.example.com
//! server_name      2001:db8::5
//! # tls_cert       /etc/rdb-kms/tls/server.pem
//! # tls_key        /etc/rdb-kms/tls/server.key
//! admin_socket     /run/rdb-kms/admin.sock
//! admin_group      rdb-kms-admin
//! state_dir        /var/lib/rdb-kms        # ca.pem is written here
//! max_connections  256
//! max_body         65536
//! header_timeout_ms 5000
//! io_timeout_ms    10000
//! rate_per_sec     100                     # per identity
//! rate_burst       200
//! destroy_min_days 7
//! audit_retention_days 2562                # 7 years of 366 days
//! client_cert_days 365
//! ```

use std::net::SocketAddr;
use std::path::PathBuf;
use std::time::Duration;

#[derive(Debug, Clone)]
pub struct Config {
    pub store: String,
    pub store_role: Option<String>,
    pub root_key: String,
    pub listen: Vec<SocketAddr>,
    pub path: String,
    pub server_names: Vec<String>,
    pub tls_cert: Option<PathBuf>,
    pub tls_key: Option<PathBuf>,
    pub admin_socket: PathBuf,
    pub admin_group: Option<String>,
    pub state_dir: Option<PathBuf>,
    pub max_connections: usize,
    pub max_body: usize,
    pub header_timeout: Duration,
    pub io_timeout: Duration,
    pub rate_per_sec: f64,
    pub rate_burst: f64,
    pub destroy_min_days: u32,
    pub audit_retention_days: u32,
    pub client_cert_days: u32,
    pub server_cert_days: u32,
}

/// The shortest waiting period before a key's material is erased.
pub const DESTROY_FLOOR_DAYS: u32 = 7;

/// The request body limit: 64 KiB at most, whatever the file says.
pub const MAX_BODY: usize = 64 * 1024;

impl Config {
    pub fn parse(text: &str) -> Result<Config, String> {
        let mut c = Config {
            store: String::new(),
            store_role: None,
            root_key: String::new(),
            listen: Vec::new(),
            path: "/v1".to_string(),
            server_names: Vec::new(),
            tls_cert: None,
            tls_key: None,
            admin_socket: PathBuf::from("/run/rdb-kms/admin.sock"),
            admin_group: None,
            state_dir: None,
            max_connections: 256,
            max_body: MAX_BODY,
            header_timeout: Duration::from_secs(5),
            io_timeout: Duration::from_secs(10),
            rate_per_sec: 100.0,
            rate_burst: 200.0,
            destroy_min_days: DESTROY_FLOOR_DAYS,
            audit_retention_days: 2562,
            client_cert_days: 365,
            server_cert_days: 30,
        };
        for (n, raw) in text.lines().enumerate() {
            let line = raw.split_once('#').map_or(raw, |(l, _)| l).trim();
            if line.is_empty() {
                continue;
            }
            let (name, value) = line.split_once(char::is_whitespace).map(|(n, v)| (n, v.trim())).unwrap_or((line, ""));
            let at = |what: &str| format!("line {}: {name}: {what}", n + 1);
            if value.is_empty() {
                return Err(at("needs a value"));
            }
            let number = |v: &str| v.parse::<u64>().map_err(|_| at("expected a number"));
            match name {
                "store" => c.store = value.to_string(),
                "store_role" => c.store_role = Some(value.to_string()),
                "root_key" => c.root_key = value.to_string(),
                "listen" => c.listen.push(value.parse().map_err(|_| at("expected host:port ([::]:8443, 0.0.0.0:8443)"))?),
                "path" => {
                    if !value.starts_with('/') || value.contains(char::is_whitespace) || value.contains('?') {
                        return Err(at("a path starts with / (/v1)"));
                    }
                    c.path = value.trim_end_matches('/').to_string();
                }
                "server_name" => c.server_names.push(value.to_string()),
                "tls_cert" => c.tls_cert = Some(PathBuf::from(value)),
                "tls_key" => c.tls_key = Some(PathBuf::from(value)),
                "admin_socket" => c.admin_socket = PathBuf::from(value),
                "admin_group" => c.admin_group = Some(value.to_string()),
                "state_dir" => c.state_dir = Some(PathBuf::from(value)),
                "max_connections" => c.max_connections = number(value)?.clamp(1, 1 << 20) as usize,
                "max_body" => c.max_body = (number(value)? as usize).clamp(1024, MAX_BODY),
                "header_timeout_ms" => c.header_timeout = Duration::from_millis(number(value)?.clamp(100, 120_000)),
                "io_timeout_ms" => c.io_timeout = Duration::from_millis(number(value)?.clamp(100, 120_000)),
                "rate_per_sec" => c.rate_per_sec = number(value)?.max(1) as f64,
                "rate_burst" => c.rate_burst = number(value)?.max(1) as f64,
                "destroy_min_days" => {
                    let d = number(value)? as u32;
                    if d < DESTROY_FLOOR_DAYS {
                        return Err(at(&format!("at least {DESTROY_FLOOR_DAYS} days")));
                    }
                    c.destroy_min_days = d;
                }
                "audit_retention_days" => c.audit_retention_days = (number(value)? as u32).max(1),
                "client_cert_days" => c.client_cert_days = (number(value)? as u32).clamp(1, 3650),
                "server_cert_days" => c.server_cert_days = (number(value)? as u32).clamp(1, 397),
                other => return Err(format!("line {}: unknown setting '{other}'", n + 1)),
            }
        }
        if c.store.is_empty() {
            return Err("no store (store unix:/run/rdb-kms-store/rdb.sock)".to_string());
        }
        if !c.store.starts_with("unix:") {
            return Err("the store is reached on a unix socket only (store unix:/path)".to_string());
        }
        if c.root_key.is_empty() {
            return Err("no root_key (pkcs11:…, tpm:…, okms+https://… or file:…)".to_string());
        }
        check_root(&c.root_key)?;
        if c.listen.is_empty() {
            return Err("no listen address (listen [::]:8443)".to_string());
        }
        match (&c.tls_cert, &c.tls_key) {
            (Some(_), Some(_)) => {}
            (None, None) if !c.server_names.is_empty() => {}
            (None, None) => return Err("the service's own CA needs at least one server_name for its certificate".to_string()),
            _ => return Err("tls_cert and tls_key go together".to_string()),
        }
        Ok(c)
    }

    pub fn load(path: &std::path::Path) -> Result<Config, String> {
        let text = std::fs::read_to_string(path).map_err(|e| format!("{}: {e}", path.display()))?;
        Config::parse(&text).map_err(|e| format!("{}: {e}", path.display()))
    }
}

/// The root key must be one the vault can hold a key in, and a `file:` one
/// only where `RDB_VAULT_ALLOW_FILE_KEY=1` says this is development.
pub fn check_root(uri: &str) -> Result<(), String> {
    if uri.starts_with("file:") {
        if std::env::var("RDB_VAULT_ALLOW_FILE_KEY").as_deref() != Ok("1") {
            return Err(
                "root_key file:… keeps the root key on this host's disk: development only, and refused unless \
                 RDB_VAULT_ALLOW_FILE_KEY=1"
                    .to_string(),
            );
        }
        return Ok(());
    }
    if uri.starts_with("pkcs11:") || uri.starts_with("tpm:") || uri.starts_with("okms+https://") {
        return Ok(());
    }
    Err(format!(
        "root_key '{}…': expected pkcs11: (an HSM, or a TPM through tpm2-pkcs11), tpm:, okms+https:// or file: (development)",
        uri.chars().take(12).collect::<String>()
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    const BASE: &str = "store unix:/run/s.sock\nroot_key pkcs11:module=/x.so;token=t;key=k\nlisten [::]:8443\nserver_name kms.test\n";

    #[test]
    fn a_minimal_file_parses_with_defaults() {
        let c = Config::parse(BASE).unwrap();
        assert_eq!(c.listen.len(), 1);
        assert!(c.listen[0].is_ipv6());
        assert_eq!(c.path, "/v1");
        assert_eq!(c.max_body, MAX_BODY);
        assert_eq!(c.destroy_min_days, 7);
    }

    #[test]
    fn limits_and_refusals() {
        assert!(Config::parse(&format!("{BASE}destroy_min_days 3\n")).is_err());
        assert_eq!(Config::parse(&format!("{BASE}max_body 999999\n")).unwrap().max_body, MAX_BODY);
        assert!(Config::parse(&BASE.replace("unix:/run/s.sock", "127.0.0.1:5000")).is_err());
        assert!(Config::parse(&BASE.replace("pkcs11:module=/x.so;token=t;key=k", "mlkem:/k")).is_err());
        assert!(Config::parse(&BASE.replace("server_name kms.test\n", "")).is_err());
        assert!(Config::parse(&format!("{BASE}bogus 1\n")).is_err());
        assert!(Config::parse(&format!("{BASE}tls_cert /a.pem\n")).is_err());
        let c = Config::parse(&format!("{BASE}listen 0.0.0.0:8443 # v4 too\npath /keys/\n")).unwrap();
        assert_eq!(c.listen.len(), 2);
        assert_eq!(c.path, "/keys");
    }
}
