//! The service's configuration: one file of `name value` lines, `#` starts a
//! comment, as the enterprise server's own configuration is written.
//!
//! ```text
//! # The key store: an enterprise server on a unix socket (peer login).
//! store            unix:/run/rdb-kms-store/rdb.sock
//! store_role       rdb-kms                 # default: this process's OS user
//! # The root of trust: the store vault's KEY PROVIDER, used when the vault
//! # is first made (later: `admin root rotate`).
//! root_key         pkcs11:module=/usr/lib/x86_64-linux-gnu/pkcs11/libtpm2_pkcs11.so;token=rdb;key=kms-root;mechanism=cbc
//! # The service's own master key: it seals every key version and the CA's
//! # key before they reach the store, and keys the MACs on the metadata, the
//! # audit rows and the lease. Opened by this process, never by the store.
//! master_key       pkcs11:module=/usr/lib/softhsm/libsofthsm2.so;token=kms;key=kms-master
//! # Disaster recovery: the master key and every key version are also
//! # wrapped to this public key (ML-KEM-768 + X25519); its private half is
//! # kept offline (`rasterizeddb_kms escrow-keygen`, `rasterizeddb_kms recover`).
//! escrow_key       /etc/rdb-kms/escrow.pub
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
//! token_days       90                      # a bearer token's life
//! require_client_cert yes                  # a token alone is not enough
//! memory_lock      required                # mlockall, or refuse to start
//! require_secretmem no
//! require_kernel_lockdown no
//! require_confidential_vm no
//! admin_quorum     2                       # approvals for grants, certificates, …
//! pending_hours    24
//! key_durability   backup                  # a snapshot of the store (BACKUP DATABASE) before a new version is used
//! role             active                  # or standby (a replica's node)
//! node_name        kms-a
//! lease_secs       30
//! max_connections_per_ip 32
//! hsm_rotate_days  30
//! expiry_warn_days 30                      # warn this long before a credential expires
//! metrics_listen   127.0.0.1:9464          # GET /metrics (Prometheus), loopback only
//! ```

use std::net::SocketAddr;
use std::path::PathBuf;
use std::time::Duration;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MemoryLock {
    /// `mlockall` or no start.
    Required,
    /// `mlockall` when granted; otherwise only the key pages are locked.
    Preferred,
    /// Tests and development.
    Off,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Durability {
    /// A new key version is used only once a snapshot of the store (`BACKUP DATABASE`) has put it off the host.
    Backup,
    /// On the store's disk only.
    Local,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Role {
    Active,
    Standby,
}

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
    pub master_key: String,
    pub escrow_key: Option<PathBuf>,
    pub allow_unescrowed_machine_key: bool,
    pub memory_lock: MemoryLock,
    pub require_secretmem: bool,
    pub require_kernel_lockdown: bool,
    pub require_confidential_vm: bool,
    pub admin_quorum: usize,
    pub admin_allow_service_user: bool,
    pub pending_hours: u32,
    pub require_client_cert: bool,
    pub token_days: u32,
    pub key_durability: Durability,
    pub role: Role,
    pub node_name: String,
    pub lease_secs: u64,
    pub max_connections_per_ip: usize,
    pub hsm_rotate_days: u32,
    /// Certificates, tokens and CA certificates this close to their end are
    /// reported (`admin status`, `admin expiring`, the log, the metrics).
    pub expiry_warn_days: u32,
    /// A loopback address for `GET /metrics`; none: no metrics listener.
    pub metrics_listen: Option<SocketAddr>,
}

fn yes_no(v: &str) -> Option<bool> {
    match v.to_ascii_lowercase().as_str() {
        "yes" | "on" | "true" | "1" => Some(true),
        "no" | "off" | "false" | "0" => Some(false),
        _ => None,
    }
}

/// This host's name, for the lease.
pub fn hostname() -> String {
    let mut buf = [0u8; 256];
    let r = unsafe { libc::gethostname(buf.as_mut_ptr().cast(), buf.len()) };
    if r != 0 {
        return "kms".to_string();
    }
    let end = buf.iter().position(|b| *b == 0).unwrap_or(buf.len());
    String::from_utf8_lossy(&buf[..end]).into_owned()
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
            master_key: String::new(),
            escrow_key: None,
            allow_unescrowed_machine_key: false,
            memory_lock: MemoryLock::Required,
            require_secretmem: false,
            require_kernel_lockdown: false,
            require_confidential_vm: false,
            admin_quorum: 1,
            admin_allow_service_user: false,
            pending_hours: 24,
            require_client_cert: true,
            token_days: 90,
            key_durability: Durability::Backup,
            role: Role::Active,
            node_name: hostname(),
            lease_secs: 30,
            max_connections_per_ip: 32,
            hsm_rotate_days: 30,
            expiry_warn_days: 30,
            metrics_listen: None,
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
            let flag = |v: &str| yes_no(v).ok_or_else(|| at("expected yes or no"));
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
                "master_key" => c.master_key = value.to_string(),
                "escrow_key" => c.escrow_key = Some(PathBuf::from(value)),
                "allow_unescrowed_machine_key" => c.allow_unescrowed_machine_key = flag(value)?,
                "memory_lock" => {
                    c.memory_lock = match value {
                        "required" => MemoryLock::Required,
                        "preferred" => MemoryLock::Preferred,
                        "off" => MemoryLock::Off,
                        _ => return Err(at("required, preferred or off")),
                    }
                }
                "require_secretmem" => c.require_secretmem = flag(value)?,
                "require_kernel_lockdown" => c.require_kernel_lockdown = flag(value)?,
                "require_confidential_vm" => c.require_confidential_vm = flag(value)?,
                "admin_quorum" => c.admin_quorum = number(value)?.clamp(1, 16) as usize,
                "admin_allow_service_user" => c.admin_allow_service_user = flag(value)?,
                "pending_hours" => c.pending_hours = (number(value)? as u32).clamp(1, 24 * 14),
                "require_client_cert" => c.require_client_cert = flag(value)?,
                "token_days" => c.token_days = (number(value)? as u32).clamp(1, 3650),
                "key_durability" => {
                    c.key_durability = match value {
                        "backup" => Durability::Backup,
                        "local" => Durability::Local,
                        _ => return Err(at("backup or local")),
                    }
                }
                "role" => {
                    c.role = match value {
                        "active" => Role::Active,
                        "standby" => Role::Standby,
                        _ => return Err(at("active or standby")),
                    }
                }
                "node_name" => {
                    if !crate::state::valid_name(value) {
                        return Err(at("a node name is 1 to 128 of A-Z a-z 0-9 . _ -"));
                    }
                    c.node_name = value.to_string()
                }
                "lease_secs" => c.lease_secs = number(value)?.clamp(5, 600),
                "max_connections_per_ip" => c.max_connections_per_ip = number(value)?.clamp(1, 1 << 20) as usize,
                "hsm_rotate_days" => c.hsm_rotate_days = (number(value)? as u32).clamp(1, 3650),
                "expiry_warn_days" => c.expiry_warn_days = (number(value)? as u32).clamp(1, 365),
                "metrics_listen" => {
                    let addr: SocketAddr = value.parse().map_err(|_| at("expected host:port (127.0.0.1:9464)"))?;
                    if !addr.ip().is_loopback() {
                        return Err(at("a loopback address only (127.0.0.1:9464, [::1]:9464): the metrics are not authenticated"));
                    }
                    c.metrics_listen = Some(addr);
                }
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
        if c.master_key.is_empty() {
            return Err("no master_key (pkcs11:…, tpm:…, okms+https://… or file:…): the service's own key, opened by it".to_string());
        }
        check_root(&c.master_key).map_err(|e| e.replace("root_key", "master_key"))?;
        let machine_bound = |u: &str| u.starts_with("tpm:") || (u.starts_with("pkcs11:") && u.contains("tpm2"));
        if (machine_bound(&c.root_key) || machine_bound(&c.master_key)) && c.escrow_key.is_none() && !c.allow_unescrowed_machine_key {
            return Err("a TPM-bound root_key or master_key dies with this machine, and with it every key: set escrow_key \
                        (rasterizeddb_kms escrow-keygen), or allow_unescrowed_machine_key yes to accept that"
                .to_string());
        }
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
pub(crate) mod tests {
    use super::*;

    pub(crate) const BASE: &str = "store unix:/run/s.sock\nroot_key pkcs11:module=/x.so;token=t;key=k\nmaster_key pkcs11:module=/x.so;token=t;key=m\nlisten [::]:8443\nserver_name kms.test\n";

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

    #[test]
    fn hardening_settings() {
        let c = Config::parse(BASE).unwrap();
        assert_eq!(c.memory_lock, MemoryLock::Required);
        assert!(c.require_client_cert);
        assert_eq!(c.key_durability, Durability::Backup);
        assert_eq!(c.admin_quorum, 1);
        assert!(Config::parse(&BASE.replace("master_key pkcs11:module=/x.so;token=t;key=m\n", "")).is_err());
        // A TPM-bound key needs an escrow, or an explicit acceptance.
        let tpm = BASE.replace("key=m", "key=m").replace("master_key pkcs11:module=/x.so", "master_key pkcs11:module=/usr/lib/libtpm2_pkcs11.so");
        assert!(Config::parse(&tpm).unwrap_err().contains("escrow"));
        assert!(Config::parse(&format!("{tpm}escrow_key /e.pub\n")).is_ok());
        assert!(Config::parse(&format!("{tpm}allow_unescrowed_machine_key yes\n")).is_ok());
        let c = Config::parse(&format!("{BASE}memory_lock off\nadmin_quorum 2\nrole standby\nkey_durability local\nrequire_client_cert no\n")).unwrap();
        assert_eq!((c.memory_lock, c.admin_quorum, c.role, c.key_durability, c.require_client_cert), (MemoryLock::Off, 2, Role::Standby, Durability::Local, false));
        assert!(Config::parse(&format!("{BASE}memory_lock maybe\n")).is_err());
        assert!(Config::parse(&format!("{BASE}require_client_cert perhaps\n")).is_err());
        // The metrics are not authenticated: a loopback address or nothing.
        assert!(Config::parse(&format!("{BASE}metrics_listen 0.0.0.0:9464\n")).unwrap_err().contains("loopback"));
        let c = Config::parse(&format!("{BASE}metrics_listen [::1]:9464\nexpiry_warn_days 14\n")).unwrap();
        assert_eq!((c.metrics_listen.unwrap().port(), c.expiry_warn_days), (9464, 14));
    }
}
