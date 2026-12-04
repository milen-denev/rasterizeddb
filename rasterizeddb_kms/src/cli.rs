//! The command line: `serve`, `admin …`, `csr`, `escrow-keygen`,
//! `escrow-split`, `escrow-check`, `recover`.

use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use clap::{Parser, Subcommand};
use serde_json::json;

use crate::config::Role;
use crate::{admin, ca, config, crypto, harden, http, metrics, recover, service, shares, store, tls};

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
        /// records that it did. Only after finding out why. Under systemd,
        /// root creates the file `accept-store-rollback` in the state
        /// directory instead: the next start takes it as this flag, once,
        /// and removes it.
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
    /// Splits the escrow's private key into share files: any `threshold` of
    /// them put it back together, fewer say nothing about it. Give each to
    /// another holder, then destroy the unsplit file.
    EscrowSplit {
        /// The escrow's private key file (from escrow-keygen).
        #[arg(long)]
        private: Option<PathBuf>,
        /// Or shares of an earlier split (as many as its threshold): the
        /// key is put together in memory and split anew, for other holders
        /// or another threshold. The earlier shares still open it: collect
        /// and destroy them.
        #[arg(long = "escrow-share")]
        escrow_shares: Vec<PathBuf>,
        #[arg(long)]
        shares: u8,
        #[arg(long)]
        threshold: u8,
        /// A directory for share-1 … share-N (each 0600; none may exist).
        #[arg(long)]
        out_dir: PathBuf,
    },
    /// Checks that these share files (or this private key file) are the
    /// escrow key with this fingerprint, without writing or recovering
    /// anything: a drill for the holders.
    EscrowCheck {
        #[arg(long)]
        escrow_private: Option<PathBuf>,
        #[arg(long = "escrow-share")]
        escrow_shares: Vec<PathBuf>,
        /// The public half (escrow_key in kms.conf): the key must match it.
        #[arg(long)]
        public: Option<PathBuf>,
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
        escrow_private: Option<PathBuf>,
        /// A share of the escrow's private key (from escrow-split), given as
        /// many times as the split's threshold.
        #[arg(long = "escrow-share")]
        escrow_shares: Vec<PathBuf>,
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
    /// Reads the audit log: at most 2000 rows a call, oldest first; for
    /// more, call again with --after-seq <the last row's seq>.
    Audit {
        #[arg(long)]
        key: Option<String>,
        #[arg(long, default_value_t = 0)]
        after_seq: i64,
        #[arg(long, default_value_t = 1000)]
        limit: i64,
        /// The newest N rows (oldest of them first), in place of
        /// --after-seq and --limit.
        #[arg(long, default_value_t = 0)]
        last: i64,
    },
    /// Verifies the audit chain and its signatures from the first row, and
    /// the ledger's own chain.
    AuditVerify,
    /// Rewraps the store vault's keys under a new root key.
    RootRotate { uri: String },
    /// Rewraps the service's master key under another provider.
    MasterRotate { uri: String },
    /// Makes a new master key and seals every key version, the CA's key and
    /// the recovery copies again under it. The audit's earlier rows still
    /// verify. Clients notice nothing.
    MasterRekey,
    /// The service's CA: its certificate(s) as PEM (no subcommand), or a
    /// rollover to a new CA: prepare, activate, retire.
    Ca {
        #[command(subcommand)]
        op: Option<CaOp>,
    },
    /// Certificates, tokens and CA certificates about to expire (within
    /// expiry_warn_days), or just expired.
    Expiring,
    /// This node: role, lease, epoch, escrow, the host's posture.
    Status,
    /// Takes a snapshot of the store into its S3 backup now (the service
    /// does it by itself after every new key and version).
    Backup,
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
enum CaOp {
    /// Makes the next CA. It issues nothing yet, but `admin ca` now prints
    /// both: every caller's `ca=` file must hold both before `activate`.
    Prepare,
    /// The next CA issues from now on (the server's certificate at once);
    /// the earlier CA's client certificates are still accepted.
    Activate,
    /// Stops trusting an earlier CA (all of them, or one by fingerprint).
    /// Refused while it has valid client certificates, unless --force, which
    /// revokes them.
    Retire {
        #[arg(long)]
        fingerprint: Option<String>,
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
        Command::EscrowSplit { private, escrow_shares, shares, threshold, out_dir } => {
            escrow_split(private.as_deref(), &escrow_shares, shares, threshold, &out_dir)
        }
        Command::EscrowCheck { escrow_private, escrow_shares, public } => {
            rasterizeddb_enterprise::crypto::secure::harden_process();
            match escrow_check(escrow_private.as_deref(), &escrow_shares, public.as_deref()) {
                Ok(fp) => {
                    println!("the escrow key opens: fingerprint {fp}");
                    0
                }
                Err(e) => {
                    eprintln!("escrow-check: {e}");
                    1
                }
            }
        }
        Command::Recover { config, escrow_private, escrow_shares } => {
            env_logger::Builder::from_env(env_logger::Env::default().default_filter_or("warn,rasterizeddb_kms=info")).init();
            rasterizeddb_enterprise::crypto::secure::harden_process();
            let escrow = match escrow_key(escrow_private.as_deref(), &escrow_shares) {
                Ok(k) => k,
                Err(e) => {
                    eprintln!("recover: {e}");
                    return 1;
                }
            };
            match runtime().block_on(recover::run(&config, &escrow)) {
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

/// The escrow's private key: from its file, or put together from shares.
fn escrow_key(private: Option<&std::path::Path>, share_files: &[PathBuf]) -> Result<rasterizeddb_enterprise::crypto::pqc::MlKemKey, String> {
    match (private, share_files.is_empty()) {
        (Some(_), false) => Err("--escrow-private or --escrow-share, not both".to_string()),
        (Some(path), true) => rasterizeddb_enterprise::crypto::pqc::MlKemKey::open(&path.display().to_string()),
        (None, false) => shares::key_from_shares(share_files),
        (None, true) => Err("the escrow's private key: --escrow-private <file>, or --escrow-share <file> for each share".to_string()),
    }
}

fn escrow_check(private: Option<&std::path::Path>, share_files: &[PathBuf], public: Option<&std::path::Path>) -> Result<String, String> {
    use rasterizeddb_enterprise::crypto::KeyProvider;
    use rasterizeddb_enterprise::crypto::pqc::MlKemPublic;
    let key = escrow_key(private, share_files)?;
    let own = MlKemPublic::from_hex(&key.public_hex(), "the escrow key")?;
    if let Some(path) = public {
        let wanted = MlKemPublic::open(&path.display().to_string())?;
        if wanted.fingerprint() != own.fingerprint() {
            return Err(format!("this is escrow key {}, and {} is {}", own.fingerprint(), path.display(), wanted.fingerprint()));
        }
    }
    // The whole way: something wrapped to the public half opens.
    let mut probe = zeroize::Zeroizing::new([0u8; 32]);
    rasterizeddb_enterprise::crypto::fill_random(&mut probe[..])?;
    let back = key.unwrap(&own.wrap(&probe)?)?;
    if *back != *probe {
        return Err("the key does not open what its public half wraps".to_string());
    }
    Ok(own.fingerprint())
}

fn escrow_split(private: Option<&std::path::Path>, from_shares: &[PathBuf], count: u8, threshold: u8, out_dir: &std::path::Path) -> i32 {
    rasterizeddb_enterprise::crypto::secure::harden_process();
    let run = || -> Result<String, String> {
        use rasterizeddb_enterprise::crypto::pqc::MlKemPublic;
        let key = escrow_key(private, from_shares)?;
        let fp = MlKemPublic::from_hex(&key.public_hex(), "the escrow key")?.fingerprint();
        // Always the current form: a key made before AWS-LC is split anew
        // as its expanded key (the same key, so the escrow's fingerprint and
        // every wrap still hold).
        let secret = key.content()?;
        let made = shares::split(&secret, &fp, count, threshold)?;
        std::fs::create_dir_all(out_dir).map_err(|e| format!("{}: {e}", out_dir.display()))?;
        let paths: Vec<PathBuf> = made.iter().map(|s| out_dir.join(format!("share-{}", s.index))).collect();
        if let Some(p) = paths.iter().find(|p| p.exists()) {
            return Err(format!("{} exists: not overwriting a share", p.display()));
        }
        for (share, path) in made.iter().zip(&paths) {
            write_private(path, share.to_text().as_bytes()).map_err(|e| format!("{}: {e}", path.display()))?;
        }
        // Proven before anyone relies on them: the first and the last
        // `threshold` shares each give the key back.
        let t = threshold as usize;
        shares::key_from_shares(&paths[..t])?;
        shares::key_from_shares(&paths[paths.len() - t..])?;
        Ok(fp)
    };
    match run() {
        Ok(fp) => {
            println!(
                "escrow key {fp}: {count} share(s) in {}, any {threshold} of them recover it (recover --escrow-share …). Give each to another holder, \
                 check them (escrow-check), then destroy {} and every copy of it.",
                out_dir.display(),
                match private {
                    Some(p) => p.display().to_string(),
                    None => "the earlier shares".to_string(),
                }
            );
            0
        }
        Err(e) => {
            eprintln!("escrow-split: {e}");
            1
        }
    }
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
        AdminOp::Audit { key, after_seq, limit, last } => ("audit.read", json!({ "key": key, "after_seq": after_seq, "limit": limit, "last": last })),
        AdminOp::AuditVerify => ("audit.verify", json!({})),
        AdminOp::RootRotate { uri } => ("root.rotate", json!({ "uri": uri })),
        AdminOp::MasterRotate { uri } => ("master.rotate", json!({ "uri": uri })),
        AdminOp::MasterRekey => ("master.rekey", json!({})),
        AdminOp::Ca { op: None } => ("ca.show", json!({})),
        AdminOp::Ca { op: Some(CaOp::Prepare) } => ("ca.prepare", json!({})),
        AdminOp::Ca { op: Some(CaOp::Activate) } => ("ca.activate", json!({})),
        AdminOp::Ca { op: Some(CaOp::Retire { fingerprint, force }) } => ("ca.retire", json!({ "fingerprint": fingerprint, "force": force })),
        AdminOp::Expiring => ("expiring", json!({})),
        AdminOp::Status => ("status", json!({})),
        AdminOp::Backup => ("backup", json!({})),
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

/// In the state directory: this start accepts a store that went back.
const ROLLBACK_MARKER: &str = "accept-store-rollback";

fn serve(path: PathBuf, accept_store_rollback: bool) -> i32 {
    env_logger::Builder::from_env(env_logger::Env::default().default_filter_or("warn,rasterizeddb_kms=info")).format_timestamp_millis().init();
    let config = match config::Config::load(&path) {
        Ok(c) => c,
        Err(e) => {
            eprintln!("{e}");
            return 2;
        }
    };
    // The flag, left as a file for a start under systemd.
    let rollback_marker = config.state_dir.as_ref().map(|d| d.join(ROLLBACK_MARKER)).filter(|m| m.exists());
    let accept_store_rollback = accept_store_rollback || rollback_marker.is_some();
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
        let tls = match tls::Tls::new(&service.config, &service.ca(), &service.trusted_cas()) {
            Ok(t) => Arc::new(t),
            Err(e) => {
                log::error!("TLS: {e}");
                return 1;
            }
        };
        service.set_tls(tls.clone());
        let metrics_listener = match service.config.metrics_listen.map(http::bind).transpose() {
            Ok(l) => l,
            Err(e) => {
                log::error!("metrics_listen: {e}");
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
            // Used once: the next start checks again.
            if let Some(marker) = &rollback_marker {
                match std::fs::remove_file(marker) {
                    Ok(()) => log::warn!("{}: a store rollback was accepted (it is in the audit); the file is removed", marker.display()),
                    Err(e) => log::error!("{}: {e}: remove it, or every start accepts a rollback", marker.display()),
                }
            }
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
        if let Some(l) = metrics_listener {
            log::info!("metrics on http://{}/metrics", l.local_addr().map(|a| a.to_string()).unwrap_or_default());
            tokio::spawn(metrics::serve(service.clone(), l));
        }
        // systemd: ready once every listener is open, and alive for as long
        // as the runtime turns (WatchdogSec in the unit).
        metrics::sd_notify("READY=1");
        {
            // Off the start's path: a bucket that does not answer must not
            // keep the service from serving.
            let service = service.clone();
            tokio::spawn(async move { service.backup_fresh().await });
        }
        if let Some(every) = metrics::watchdog_interval() {
            tokio::spawn(async move {
                let mut tick = tokio::time::interval(every);
                loop {
                    tick.tick().await;
                    metrics::sd_notify("WATCHDOG=1");
                }
            });
        }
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
                        tls.refresh(&service.config, &service.ca(), &service.trusted_cas());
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
        metrics::sd_notify("STOPPING=1");
        if service.is_active() {
            service.write_mark();
        }
        service.release_lease().await;
        let _ = std::fs::remove_file(&service.config.admin_socket);
        0
    })
}
