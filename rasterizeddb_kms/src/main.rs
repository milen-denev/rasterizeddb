//! `rasterizeddb_kms`: RasterizedDB's own key service.
//!
//! It holds key-encryption keys and wraps and unwraps data keys with them
//! over `kms+https://` (the protocol `rasterizeddb_core::core::tde::kek`
//! speaks): the vaults' KEKs (`VAULT v ROTATE KEY TO 'kms+https://…'`) and
//! customer databases' (`ENCRYPTION KEY 'kms+https://…'`). The keys are kept
//! in a RasterizedDB vault on a local enterprise server (see `store`),
//! sealed under the service's own master key (see `master`), under a root
//! key in an HSM, a TPM, OVHcloud KMS, or (development) a file.
//!
//! ```text
//! rasterizeddb_kms serve --config /etc/rdb-kms/kms.conf
//! rasterizeddb_kms admin key create customer-1
//! rasterizeddb_kms admin identity create vault-cp
//! rasterizeddb_kms admin cert issue vault-cp --csr vault-cp.csr --out vault-cp.pem
//! rasterizeddb_kms admin grant customer-1 vault-cp
//! rasterizeddb_kms csr --name vault-cp --key-out vault-cp.key --csr-out vault-cp.csr   # on the client's host
//! rasterizeddb_kms escrow-keygen --private-out escrow.key --public-out escrow.pub     # offline
//! rasterizeddb_kms escrow-split --private escrow.key --shares 5 --threshold 3 --out-dir shares/
//! rasterizeddb_kms recover --config kms.conf --escrow-private escrow.key              # disaster recovery
//! rasterizeddb_kms recover --config kms.conf --escrow-share a --escrow-share b --escrow-share c
//! ```
//!
//! See docs/kms-hardening.md for the security model.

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
mod alloc;
#[cfg(unix)]
mod ca;
#[cfg(unix)]
mod cli;
#[cfg(unix)]
mod config;
#[cfg(unix)]
mod crypto;
#[cfg(unix)]
mod harden;
#[cfg(unix)]
mod http;
#[cfg(unix)]
mod master;
#[cfg(unix)]
mod metrics;
#[cfg(unix)]
mod recover;
#[cfg(unix)]
mod service;
#[cfg(unix)]
mod shares;
#[cfg(unix)]
mod state;
#[cfg(unix)]
mod store;
#[cfg(unix)]
mod tls;

/// Every freed heap block is wiped (see `alloc`).
#[cfg(unix)]
#[global_allocator]
static ALLOC: alloc::Zeroing = alloc::Zeroing;

#[cfg(unix)]
fn main() {
    std::process::exit(cli::main());
}
