//! `rasterizeddb_kms`: RasterizedDB's own key service.
//!
//! It holds key-encryption keys and wraps and unwraps data keys with them
//! over `kms+https://` (the protocol `rasterizeddb_core::core::tde::kek`
//! speaks): the vaults' KEKs (`VAULT v ROTATE KEY TO 'kms+https://…'`) and
//! customer databases' (`ENCRYPTION KEY 'kms+https://…'`). The keys are kept
//! in a RasterizedDB vault on a local enterprise server (see `store`), under
//! a root key in an HSM, a TPM, OVHcloud KMS, or (development) a file.
//!
//! ```text
//! rasterizeddb_kms serve --config /etc/rdb-kms/kms.conf
//! rasterizeddb_kms admin key create customer-1
//! rasterizeddb_kms admin identity create vault-cp
//! rasterizeddb_kms admin cert issue vault-cp --csr vault-cp.csr --out vault-cp.pem
//! rasterizeddb_kms admin grant customer-1 vault-cp
//! rasterizeddb_kms csr --name vault-cp --key-out vault-cp.key --csr-out vault-cp.csr   # on the client's host
//! ```

// The service is Unix-only: its admin socket is a Unix socket owned by its
// service user, and it reloads and stops on Unix signals. Elsewhere the
// binary only says so.
#[cfg(not(unix))]
fn main() {
    eprintln!("rasterizeddb_kms runs on Linux and other Unix systems only");
    std::process::exit(2);
}

#[cfg(unix)]
mod admin;
#[cfg(unix)]
mod ca;
#[cfg(unix)]
mod config;
#[cfg(unix)]
mod crypto;
#[cfg(unix)]
mod http;
#[cfg(unix)]
mod service;
#[cfg(unix)]
mod state;
#[cfg(unix)]
mod store;
#[cfg(unix)]
mod tls;

#[cfg(unix)]
use std::path::PathBuf;
#[cfg(unix)]
use std::sync::Arc;
#[cfg(unix)]
use std::time::Duration;

#[cfg(unix)]
use clap::{Parser, Subcommand};

#[cfg(unix)]
#[derive(Parser)]
#[command(name = "rasterizeddb_kms", version, about = "RasterizedDB's key service (kms+https://)")]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[cfg(unix)]
#[derive(Subcommand)]
enum Command {
    /// Runs the service.
    Serve {
        #[arg(long, default_value = "/etc/rdb-kms/kms.conf")]
        config: PathBuf,
    },
    /// Administers a running service over its admin socket (on its host).
    Admin {
        #[arg(long, default_value = "/run/rdb-kms/admin.sock")]
        socket: PathBuf,
        #[command(subcommand)]
        op: AdminOp,
    },
    /// Makes a key pair and a certificate signing request, on the client's
    /// host: the key stays there, the CSR goes to the service's admin.
    Csr {
        #[arg(long)]
        name: String,
        #[arg(long)]
        key_out: PathBuf,
        #[arg(long)]
        csr_out: PathBuf,
    },
}

#[cfg(unix)]
#[derive(Subcommand)]
enum AdminOp {
    /// Keys: create, list, rotate, disable, enable, schedule-destroy, cancel-destroy.
    Key {
        #[command(subcommand)]
        op: KeyOp,
    },
    /// Lets an identity wrap, unwrap, or both, with a key.
    Grant {
        key: String,
        identity: String,
        #[arg(long, default_value = "both")]
        ops: String,
    },
    /// Takes a grant back.
    Revoke {
        key: String,
        identity: String,
        #[arg(long, default_value = "both")]
        ops: String,
    },
    /// The grants, of one key or all.
    Grants {
        #[arg(long)]
        key: Option<String>,
    },
    /// Identities: create, list.
    Identity {
        #[command(subcommand)]
        op: IdentityOp,
    },
    /// Client certificates: issue from a CSR, revoke.
    Cert {
        #[command(subcommand)]
        op: CertOp,
    },
    /// Bearer tokens: issue (shown once), revoke.
    Token {
        #[command(subcommand)]
        op: TokenOp,
    },
    /// Reads the audit log.
    Audit {
        #[arg(long)]
        key: Option<String>,
        #[arg(long, default_value_t = 0)]
        after_seq: i64,
        #[arg(long, default_value_t = 1000)]
        limit: i64,
    },
    /// Verifies the audit chain from its first row, and the ledger's own.
    AuditVerify,
    /// Rewraps the store vault's keys under a new root key.
    RootRotate { uri: String },
    /// Prints the service CA's certificate (PEM).
    Ca,
}

#[cfg(unix)]
#[derive(Subcommand)]
enum KeyOp {
    Create {
        key: String,
        #[arg(long)]
        description: Option<String>,
    },
    List,
    Rotate { key: String },
    Disable { key: String },
    Enable { key: String },
    ScheduleDestroy {
        key: String,
        #[arg(long)]
        days: Option<u64>,
    },
    CancelDestroy { key: String },
}

#[cfg(unix)]
#[derive(Subcommand)]
enum IdentityOp {
    Create {
        identity: String,
        #[arg(long)]
        note: Option<String>,
    },
    List,
}

#[cfg(unix)]
#[derive(Subcommand)]
enum CertOp {
    Issue {
        identity: String,
        #[arg(long)]
        csr: PathBuf,
        /// Where to write the certificate (PEM); printed otherwise.
        #[arg(long)]
        out: Option<PathBuf>,
        #[arg(long)]
        days: Option<u64>,
    },
    Revoke { fingerprint: String },
}

#[cfg(unix)]
#[derive(Subcommand)]
enum TokenOp {
    Issue {
        identity: String,
        /// Where to write the token (mode 0600); printed otherwise.
        #[arg(long)]
        out: Option<PathBuf>,
    },
    Revoke { token_id: String },
}

#[cfg(unix)]
fn main() {
    let cli = Cli::parse();
    let code = match cli.command {
        Command::Serve { config } => serve(config),
        Command::Admin { socket, op } => run_admin(socket, op),
        Command::Csr { name, key_out, csr_out } => csr(&name, &key_out, &csr_out),
    };
    std::process::exit(code);
}

#[cfg(unix)]
fn runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_multi_thread().enable_all().build().expect("a runtime")
}

#[cfg(unix)]
fn write_private(path: &std::path::Path, bytes: &[u8]) -> std::io::Result<()> {
    use std::io::Write;
    use std::os::unix::fs::OpenOptionsExt;
    let mut f = std::fs::OpenOptions::new().write(true).create_new(true).mode(0o600).open(path)?;
    f.write_all(bytes)?;
    f.sync_all()
}

#[cfg(unix)]
fn csr(name: &str, key_out: &std::path::Path, csr_out: &std::path::Path) -> i32 {
    match ca::make_csr(name) {
        Ok((key, csr)) => {
            if let Err(e) = write_private(key_out, key.as_bytes()) {
                eprintln!("{}: {e}", key_out.display());
                return 1;
            }
            if let Err(e) = std::fs::write(csr_out, csr) {
                eprintln!("{}: {e}", csr_out.display());
                return 1;
            }
            println!("key in {} (keep it here), CSR in {}", key_out.display(), csr_out.display());
            0
        }
        Err(e) => {
            eprintln!("{e}");
            1
        }
    }
}

#[cfg(unix)]
fn run_admin(socket: PathBuf, op: AdminOp) -> i32 {
    use serde_json::json;
    let mut out_file: Option<(PathBuf, &'static str)> = None;
    let (name, args) = match op {
        AdminOp::Key { op } => match op {
            KeyOp::Create { key, description } => ("key.create", json!({ "key": key, "description": description })),
            KeyOp::List => ("key.list", json!({})),
            KeyOp::Rotate { key } => ("key.rotate", json!({ "key": key })),
            KeyOp::Disable { key } => ("key.disable", json!({ "key": key })),
            KeyOp::Enable { key } => ("key.enable", json!({ "key": key })),
            KeyOp::ScheduleDestroy { key, days } => ("key.schedule-destroy", json!({ "key": key, "days": days })),
            KeyOp::CancelDestroy { key } => ("key.cancel-destroy", json!({ "key": key })),
        },
        AdminOp::Grant { key, identity, ops } => ("grant", json!({ "key": key, "identity": identity, "ops": ops })),
        AdminOp::Revoke { key, identity, ops } => ("revoke", json!({ "key": key, "identity": identity, "ops": ops })),
        AdminOp::Grants { key } => ("grant.list", json!({ "key": key })),
        AdminOp::Identity { op } => match op {
            IdentityOp::Create { identity, note } => ("identity.create", json!({ "identity": identity, "note": note })),
            IdentityOp::List => ("identity.list", json!({})),
        },
        AdminOp::Cert { op } => match op {
            CertOp::Issue { identity, csr, out, days } => {
                let pem = match std::fs::read_to_string(&csr) {
                    Ok(p) => p,
                    Err(e) => {
                        eprintln!("{}: {e}", csr.display());
                        return 1;
                    }
                };
                out_file = out.map(|p| (p, "certificate"));
                ("cert.issue", json!({ "identity": identity, "csr": pem, "days": days }))
            }
            CertOp::Revoke { fingerprint } => ("cert.revoke", json!({ "fingerprint": fingerprint })),
        },
        AdminOp::Token { op } => match op {
            TokenOp::Issue { identity, out } => {
                out_file = out.map(|p| (p, "token"));
                ("token.issue", json!({ "identity": identity }))
            }
            TokenOp::Revoke { token_id } => ("token.revoke", json!({ "token_id": token_id })),
        },
        AdminOp::Audit { key, after_seq, limit } => ("audit.read", json!({ "key": key, "after_seq": after_seq, "limit": limit })),
        AdminOp::AuditVerify => ("audit.verify", json!({})),
        AdminOp::RootRotate { uri } => ("root.rotate", json!({ "uri": uri })),
        AdminOp::Ca => ("ca.show", json!({})),
    };
    let request = admin::Request { op: name.to_string(), args };
    match runtime().block_on(admin::call(&socket, &request)) {
        // The CA certificate as PEM, for a file the callers' `ca=` names.
        Ok(result) if name == "ca.show" => {
            print!("{}", result["certificate"].as_str().unwrap_or_default());
            0
        }
        Ok(mut result) => {
            if let Some((path, field)) = out_file {
                let Some(text) = result.get(field).and_then(|v| v.as_str()).map(str::to_string) else {
                    eprintln!("the answer has no {field}");
                    return 1;
                };
                let written = if field == "token" { write_private(&path, text.as_bytes()) } else { std::fs::write(&path, &text) };
                if let Err(e) = written {
                    eprintln!("{}: {e}", path.display());
                    return 1;
                }
                if let Some(o) = result.as_object_mut() {
                    o.insert(field.to_string(), json!(format!("written to {}", path.display())));
                }
            }
            println!("{}", serde_json::to_string_pretty(&result).expect("JSON"));
            0
        }
        Err(e) => {
            eprintln!("{name}: {e}");
            1
        }
    }
}

#[cfg(unix)]
fn serve(path: PathBuf) -> i32 {
    env_logger::Builder::from_env(env_logger::Env::default().default_filter_or("warn,rasterizeddb_kms=info")).format_timestamp_millis().init();
    // No core dumps, no ptrace by other users: key material lives here.
    rasterizeddb_enterprise::crypto::secure::harden_process();
    let config = match config::Config::load(&path) {
        Ok(c) => c,
        Err(e) => {
            eprintln!("{e}");
            return 2;
        }
    };
    let admin_gid = match config.admin_group.as_deref().map(admin::group_id).transpose() {
        Ok(g) => g,
        Err(e) => {
            eprintln!("admin_group: {e}");
            return 2;
        }
    };
    let _ = Arc::unwrap_or_clone(tls::provider()).install_default();
    runtime().block_on(async move {
        let store = match store::Store::connect(&config.store, config.store_role.as_deref(), Duration::from_secs(60)).await {
            Ok(s) => s,
            Err(e) => {
                log::error!("{e}");
                return 1;
            }
        };
        let service = match service::Service::start(config, store).await {
            Ok(s) => s,
            Err(e) => {
                log::error!("start: {e}");
                return 1;
            }
        };
        let tls = match tls::Tls::new(&service.config, &service.ca) {
            Ok(t) => Arc::new(t),
            Err(e) => {
                log::error!("TLS: {e}");
                return 1;
            }
        };
        let admin_listener = match admin::bind(&service.config.admin_socket, admin_gid) {
            Ok(l) => l,
            Err(e) => {
                log::error!("admin socket: {e}");
                return 1;
            }
        };
        let mut listeners = Vec::new();
        for addr in &service.config.listen {
            match http::bind(*addr) {
                Ok(l) => listeners.push(l),
                Err(e) => {
                    log::error!("listen {addr}: {e}");
                    return 1;
                }
            }
        }
        let rid = crypto::random_hex(16);
        if let Err(e) = service
            .audit(service::Event { request_id: &rid, identity: "service", credential: "start", peer: "local", operation: "start", outcome: "ok", ..Default::default() })
            .await
        {
            log::error!("the audit cannot be written ({e}): not starting");
            return 1;
        }
        let slots = Arc::new(tokio::sync::Semaphore::new(service.config.max_connections));
        for l in listeners {
            log::info!("listening on {}", l.local_addr().map(|a| a.to_string()).unwrap_or_default());
            tokio::spawn(http::serve(service.clone(), l, tls.clone(), slots.clone()));
        }
        tokio::spawn(admin::serve(service.clone(), admin_listener, admin_gid));
        // The sweep (destruction once due) and the certificate's renewal.
        {
            let (service, tls) = (service.clone(), tls.clone());
            tokio::spawn(async move {
                let mut tick = tokio::time::interval(Duration::from_secs(60));
                let mut minutes = 0u64;
                loop {
                    tick.tick().await;
                    if minutes % 60 == 0 {
                        service.sweep().await;
                    }
                    if service.config.tls_cert.is_some() || (minutes > 0 && minutes % (24 * 60) == 0) {
                        tls.refresh(&service.config, &service.ca);
                    }
                    minutes += 1;
                }
            });
        }
        let mut term = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()).expect("SIGTERM");
        tokio::select! {
            _ = term.recv() => {}
            _ = tokio::signal::ctrl_c() => {}
        }
        log::info!("stopping");
        let _ = std::fs::remove_file(&service.config.admin_socket);
        0
    })
}
