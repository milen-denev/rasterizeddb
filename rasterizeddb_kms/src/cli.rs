//! The command line: `serve`, `admin …`, `csr`, `escrow-keygen`, `recover`.

use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use clap::{Parser, Subcommand};
use serde_json::json;

use crate::config::Role;
use crate::{admin, ca, config, crypto, harden, http, recover, service, store, tls};

#[derive(Parser)]
#[command(name = "rasterizeddb_kms", version, about = "RasterizedDB's key service (kms+https://)")]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Runs the service.
    Serve {
        #[arg(long, default_value = "/etc/rdb-kms/kms.conf")]
        config: PathBuf,
        /// Starts on a store that is behind this host's high-water mark or the
        /// audit's newest metadata epoch (a restore to an earlier point), and
        /// records that it did. Only after finding out why.
        #[arg(long)]
        accept_store_rollback: bool,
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
    /// Makes the escrow key pair (ML-KEM-768 + X25519), on an offline
    /// machine: the public half goes to `escrow_key`, the private half to a
    /// safe (split it, print it, never put it on the service's host).
    EscrowKeygen {
        #[arg(long)]
        private_out: PathBuf,
        #[arg(long)]
        public_out: PathBuf,
    },
    /// Disaster recovery: the master key from the escrow, every key version
    /// from its recovery copy, into a new vault under this configuration's
    /// root key, and the master key rewrapped under its master_key. The
    /// service must not be running.
    Recover {
        #[arg(long, default_value = "/etc/rdb-kms/kms.conf")]
        config: PathBuf,
        /// The escrow's private key file (from escrow-keygen).
        #[arg(long)]
        escrow_private: PathBuf,
    },
}

#[derive(Subcommand)]
enum AdminOp {
    /// Keys: create, list, rotate, set-rotation, disable, enable, schedule-destroy, cancel-destroy.
    Key {
        #[command(subcommand)]
        op: KeyOp,
    },
    /// Lets an identity wrap, unwrap, or both, with a key, for some contexts.
    Grant {
        key: String,
        identity: String,
        #[arg(long, default_value = "both")]
        ops: String,
        /// `*` (any), `prefix*`, or one exact context.
        #[arg(long, default_value = "*")]
        context: String,
    },
    /// Takes a grant back (every context, unless --context).
    Revoke {
        key: String,
        identity: String,
        #[arg(long, default_value = "both")]
        ops: String,
        #[arg(long)]
        context: Option<String>,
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
    /// Verifies the audit chain and its signatures from the first row, and
    /// the ledger's own chain.
    AuditVerify,
    /// Rewraps the store vault's keys under a new root key.
    RootRotate { uri: String },
    /// Rewraps the service's master key under another provider.
    MasterRotate { uri: String },
    /// Prints the service CA's certificate (PEM).
    Ca,
    /// This node: role, lease, epoch, escrow, the host's posture.
    Status,
    /// Requests waiting for approval (with admin_quorum above 1).
    Pending,
    /// Approves a pending request; the last approval runs it.
    Approve { id: String },
    /// Rejects a pending request.
    Reject { id: String },
    /// Makes this node the serving one (a standby, after the active node is
    /// down; --force takes a lease that has not lapsed, only once that node is
    /// fenced).
    Promote {
        #[arg(long)]
        force: bool,
    },
}

#[derive(Subcommand)]
enum KeyOp {
    Create {
        key: String,
        #[arg(long)]
        description: Option<String>,
        /// software (default) or hsm (made and used inside the master key's
        /// PKCS#11 token).
        #[arg(long)]
        backend: Option<String>,
        /// A new version every N days (0: never).
        #[arg(long)]
        rotate_days: Option<u64>,
    },
    List,
    Rotate {
        key: String,
    },
    SetRotation {
        key: String,
        days: u64,
    },
    Disable {
        key: String,
    },
    Enable {
        key: String,
    },
    ScheduleDestroy {
        key: String,
        #[arg(long)]
        days: Option<u64>,
    },
    CancelDestroy {
        key: String,
    },
}

#[derive(Subcommand)]
enum IdentityOp {
    Create {
        identity: String,
        #[arg(long)]
        note: Option<String>,
    },
    List,
}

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
    Revoke {
        fingerprint: String,
    },
}

#[derive(Subcommand)]
enum TokenOp {
    Issue {
        identity: String,
        /// Where to write the token (mode 0600); printed otherwise.
        #[arg(long)]
        out: Option<PathBuf>,
        /// Its life (token_days by default).
        #[arg(long)]
        days: Option<u64>,
    },
    Revoke {
        token_id: String,
    },
}

pub fn main() -> i32 {
    let cli = Cli::parse();
    match cli.command {
        Command::Serve { config, accept_store_rollback } => serve(config, accept_store_rollback),
        Command::Admin { socket, op } => run_admin(socket, op),
        Command::Csr { name, key_out, csr_out } => csr(&name, &key_out, &csr_out),
        Command::EscrowKeygen { private_out, public_out } => escrow_keygen(&private_out, &public_out),
        Command::Recover { config, escrow_private } => {
            env_logger::Builder::from_env(env_logger::Env::default().default_filter_or("warn,rasterizeddb_kms=info")).init();
            rasterizeddb_enterprise::crypto::secure::harden_process();
            match runtime().block_on(recover::run(&config, &escrow_private)) {
                Ok(summary) => {
                    println!("{}", serde_json::to_string_pretty(&summary).expect("JSON"));
                    0
                }
                Err(e) => {
                    eprintln!("recover: {e}");
                    1
                }
            }
        }
    }
}

fn runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_multi_thread().enable_all().build().expect("a runtime")
}

fn write_private(path: &std::path::Path, bytes: &[u8]) -> std::io::Result<()> {
    use std::io::Write;
    use std::os::unix::fs::OpenOptionsExt;
    let mut f = std::fs::OpenOptions::new().write(true).create_new(true).mode(0o600).open(path)?;
    f.write_all(bytes)?;
    f.sync_all()
}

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

fn escrow_keygen(private_out: &std::path::Path, public_out: &std::path::Path) -> i32 {
    if private_out.exists() {
        eprintln!("{} exists: not overwriting a key", private_out.display());
        return 1;
    }
    let key = match rasterizeddb_enterprise::crypto::pqc::MlKemKey::open(&format!("{};create", private_out.display())) {
        Ok(k) => k,
        Err(e) => {
            eprintln!("{e}");
            return 1;
        }
    };
    let public = key.public_hex();
    if let Err(e) = std::fs::write(public_out, format!("{public}\n")) {
        eprintln!("{}: {e}", public_out.display());
        return 1;
    }
    let fp = rasterizeddb_enterprise::crypto::pqc::MlKemPublic::from_hex(&public, "new").map(|p| p.fingerprint()).unwrap_or_default();
    println!(
        "escrow key {fp}: private half in {} (move it OFF this machine, to a safe), public half in {} (escrow_key on the service's host)",
        private_out.display(),
        public_out.display()
    );
    0
}

fn run_admin(socket: PathBuf, op: AdminOp) -> i32 {
    let mut out_file: Option<(PathBuf, &'static str)> = None;
    let (name, args) = match op {
        AdminOp::Key { op } => match op {
            KeyOp::Create { key, description, backend, rotate_days } => {
                ("key.create", json!({ "key": key, "description": description, "backend": backend, "rotate_days": rotate_days }))
            }
            KeyOp::List => ("key.list", json!({})),
            KeyOp::Rotate { key } => ("key.rotate", json!({ "key": key })),
            KeyOp::SetRotation { key, days } => ("key.set-rotation", json!({ "key": key, "days": days })),
            KeyOp::Disable { key } => ("key.disable", json!({ "key": key })),
            KeyOp::Enable { key } => ("key.enable", json!({ "key": key })),
            KeyOp::ScheduleDestroy { key, days } => ("key.schedule-destroy", json!({ "key": key, "days": days })),
            KeyOp::CancelDestroy { key } => ("key.cancel-destroy", json!({ "key": key })),
        },
        AdminOp::Grant { key, identity, ops, context } => ("grant", json!({ "key": key, "identity": identity, "ops": ops, "context": context })),
        AdminOp::Revoke { key, identity, ops, context } => ("revoke", json!({ "key": key, "identity": identity, "ops": ops, "context": context })),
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
            TokenOp::Issue { identity, out, days } => {
                out_file = out.map(|p| (p, "token"));
                ("token.issue", json!({ "identity": identity, "days": days }))
            }
            TokenOp::Revoke { token_id } => ("token.revoke", json!({ "token_id": token_id })),
        },
        AdminOp::Audit { key, after_seq, limit } => ("audit.read", json!({ "key": key, "after_seq": after_seq, "limit": limit })),
        AdminOp::AuditVerify => ("audit.verify", json!({})),
        AdminOp::RootRotate { uri } => ("root.rotate", json!({ "uri": uri })),
        AdminOp::MasterRotate { uri } => ("master.rotate", json!({ "uri": uri })),
        AdminOp::Ca => ("ca.show", json!({})),
        AdminOp::Status => ("status", json!({})),
        AdminOp::Pending => ("pending.list", json!({})),
        AdminOp::Approve { id } => ("approve", json!({ "id": id })),
        AdminOp::Reject { id } => ("reject", json!({ "id": id })),
        AdminOp::Promote { force } => ("promote", json!({ "force": force })),
    };
    let request = admin::Request { op: name.to_string(), args };
    match runtime().block_on(admin::call(&socket, &request)) {
        // The CA certificate as PEM, for a file the callers' `ca=` names.
        Ok(result) if name == "ca.show" => {
            print!("{}", result["certificate"].as_str().unwrap_or_default());
            0
        }
        Ok(mut result) => {
            // A sensitive operation held for approval has nothing to write yet;
            // its result goes to the administrator whose approval runs it.
            if let Some((path, field)) = out_file.filter(|_| result.get("pending").is_none()) {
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

/// One service per state directory: a second start on the same host fails
/// here rather than racing the first for the lease.
fn lock_state_dir(dir: &std::path::Path) -> Result<std::fs::File, String> {
    use std::os::unix::io::AsRawFd;
    let path = dir.join("kms.lock");
    let f = std::fs::OpenOptions::new().create(true).truncate(false).write(true).open(&path).map_err(|e| format!("{}: {e}", path.display()))?;
    if unsafe { libc::flock(f.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) } != 0 {
        return Err(format!("{}: another key service runs from this state directory", path.display()));
    }
    Ok(f)
}

fn serve(path: PathBuf, accept_store_rollback: bool) -> i32 {
    env_logger::Builder::from_env(env_logger::Env::default().default_filter_or("warn,rasterizeddb_kms=info")).format_timestamp_millis().init();
    let config = match config::Config::load(&path) {
        Ok(c) => c,
        Err(e) => {
            eprintln!("{e}");
            return 2;
        }
    };
    // No core dumps, no ptrace, all memory locked, and the host checked:
    // before anything secret is in this process.
    let posture = match harden::harden(&config) {
        Ok(p) => p,
        Err(e) => {
            eprintln!("refusing to start: {e}");
            return 2;
        }
    };
    log::info!("host posture: {}", posture.summary());
    let _lock = match config.state_dir.as_deref().map(lock_state_dir).transpose() {
        Ok(l) => l,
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
        let summary = posture.summary();
        let service = match service::Service::start(config, store, posture, accept_store_rollback).await {
            Ok(s) => s,
            Err(e) => {
                log::error!("start: {e}");
                return 1;
            }
        };
        let tls = match tls::Tls::new(&service.config, &service.ca()) {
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
        if service.config.role == Role::Active {
            let rid = crypto::random_hex(16);
            let detail = if accept_store_rollback { format!("{summary}; a store rollback was ACCEPTED") } else { summary };
            if let Err(e) = service
                .audit(service::Event {
                    request_id: &rid,
                    identity: "service",
                    credential: "start",
                    peer: "local",
                    operation: "start",
                    outcome: "ok",
                    detail: &detail,
                    ..Default::default()
                })
                .await
            {
                log::error!("the audit cannot be written ({e}): not starting");
                service.release_lease().await;
                return 1;
            }
            service.write_mark();
        } else {
            log::info!("standby: answering nothing until `admin promote`");
        }
        let slots = Arc::new(tokio::sync::Semaphore::new(service.config.max_connections));
        let per_ip = Arc::new(http::PerIp::default());
        for l in listeners {
            log::info!("listening on {}", l.local_addr().map(|a| a.to_string()).unwrap_or_default());
            tokio::spawn(http::serve(service.clone(), l, tls.clone(), slots.clone(), per_ip.clone()));
        }
        tokio::spawn(admin::serve(service.clone(), admin_listener, admin_gid));
        // The lease, renewed every third of its life.
        {
            let service = service.clone();
            tokio::spawn(async move {
                let mut tick = tokio::time::interval(Duration::from_secs((service.config.lease_secs / 3).max(1)));
                loop {
                    tick.tick().await;
                    service.renew_lease().await;
                }
            });
        }
        // The sweep (destruction, rotation, expired requests), the mark, and
        // the certificate's renewal.
        {
            let (service, tls) = (service.clone(), tls.clone());
            tokio::spawn(async move {
                let mut tick = tokio::time::interval(Duration::from_secs(60));
                let mut minutes = 0u64;
                loop {
                    tick.tick().await;
                    if minutes % 60 == 0 {
                        service.sweep().await;
                    } else if service.is_active() {
                        service.write_mark();
                    }
                    if service.config.tls_cert.is_some() || (minutes > 0 && minutes % (24 * 60) == 0) {
                        tls.refresh(&service.config, &service.ca());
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
        if service.is_active() {
            service.write_mark();
        }
        service.release_lease().await;
        let _ = std::fs::remove_file(&service.config.admin_socket);
        0
    })
}
