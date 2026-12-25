//! One `fdatasync` for an autocommit `UPDATE` or `DELETE`, where there were
//! two.
//!
//! Such a statement stamps the old version's pointer in place. The log holds
//! that write back until its record is durable (`Wal::log_in_place`), so the
//! table's commit synced the log once to apply it, under the row's lock; the
//! statement then committed in memory, logged its outcome and synced again.
//!
//! Here the outcome record goes into the log *ahead* of the commit in
//! memory, between the storage transaction's commit marker and the sync
//! ([`crate::core::mvcc::status::StatusLog::log_commit_ahead`]). The order is
//! then: rows and marker, outcome, one sync, the held stamp applied, the
//! row's lock released, the commit in memory. A crash before the sync keeps
//! nothing; after it, everything; a tail torn between the marker and the
//! outcome reads as an aborted transaction whose stamp and new version are
//! invisible, which is what a crash between the two syncs read as.
//!
//! Once the outcome is in the log the transaction must commit, so this is
//! used only where nothing after the table's last commit can fail the
//! statement. Three parties agree on that, each for what it knows:
//!
//! - the autocommit loop opens a [`scope`] for a top-level `UPDATE`/`DELETE`
//!   that waits for its sync, with the closure that checks the database
//!   (`Database::may_commit_ahead`) and writes the record.
//!   Not for one that writes through statements of its own, which says so by
//!   `TransactionManager::forbid_in_place`;
//! - the statement [`arm`]s it for the one table call it makes, when it has
//!   no work after that call (no `RETURNING`, no foreign-key work);
//! - the table marks its last storage commit ([`at_last_commit`]), when the
//!   caller left it nothing to fail on either.
//!
//! The file provider asks [`log_before_sync`] inside that commit. Anything
//! less than all three and the statement runs as it always did.

use std::sync::atomic::{AtomicU8, Ordering};
use std::sync::Arc;

use crate::core::mvcc::TxId;
use crate::core::wal::Wal;

const IDLE: u8 = 0;
const ARMED: u8 = 1;
const LAST_COMMIT: u8 = 2;
const LOGGED: u8 = 3;

type Log = Box<dyn Fn(&Wal) -> std::io::Result<Option<u64>> + Send + Sync>;

/// Whether the one-sync commit is used at all: on, unless the environment
/// sets `RDB_COMMIT_AHEAD` to `0`, `false` or `off`, which restores the
/// two-sync commit for a comparison or a diagnosis.
pub fn enabled() -> bool {
    static ON: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *ON.get_or_init(|| !matches!(std::env::var("RDB_COMMIT_AHEAD").as_deref(), Ok("0" | "false" | "off")))
}

/// One statement's permission to log its outcome ahead.
pub struct Ahead {
    tx: TxId,
    state: AtomicU8,
    log: Log,
}

impl Ahead {
    /// For `tx`; `log` writes its committed record into the log it is handed
    /// and returns the record's sequence, or `None` when it may not.
    pub fn new(tx: TxId, log: Log) -> Arc<Ahead> {
        Arc::new(Ahead { tx, state: AtomicU8::new(IDLE), log })
    }

    /// Whether the outcome record was written: the transaction must commit.
    pub fn logged(&self) -> bool {
        self.state.load(Ordering::Acquire) == LOGGED
    }
}

tokio::task_local! {
    static AHEAD: Arc<Ahead>;
}

/// Runs `fut`, one attempt of a statement, with `ahead` available to it.
pub async fn scope<F: std::future::Future>(ahead: Arc<Ahead>, fut: F) -> F::Output {
    AHEAD.scope(ahead, fut).await
}

fn current(tx: TxId) -> Option<Arc<Ahead>> {
    AHEAD.try_with(|a| (a.tx == tx).then(|| a.clone())).ok().flatten()
}

/// Steps a state back when dropped, unless the record was written.
pub struct Step {
    ahead: Arc<Ahead>,
    from: u8,
    back_to: u8,
}

impl Drop for Step {
    fn drop(&mut self) {
        let _ = self
            .ahead
            .state
            .compare_exchange(self.from, self.back_to, Ordering::AcqRel, Ordering::Acquire);
    }
}

/// The statement running as `tx` has nothing left that can fail after the
/// table call made while the returned guard lives.
pub fn arm(tx: TxId) -> Option<Step> {
    if !enabled() {
        return None;
    }
    let ahead = current(tx)?;
    ahead
        .state
        .compare_exchange(IDLE, ARMED, Ordering::AcqRel, Ordering::Acquire)
        .ok()?;
    Some(Step { ahead, from: ARMED, back_to: IDLE })
}

/// The storage commit made while the returned guard lives is the last thing
/// `tx`'s statement does that can fail.
pub fn at_last_commit(tx: TxId) -> Option<Step> {
    let ahead = current(tx)?;
    ahead
        .state
        .compare_exchange(ARMED, LAST_COMMIT, Ordering::AcqRel, Ordering::Acquire)
        .ok()?;
    Some(Step { ahead, from: LAST_COMMIT, back_to: ARMED })
}

/// Called by the file provider between a storage transaction's commit marker
/// and its sync: writes the statement's outcome record into `wal`, when this
/// is its last commit, and returns the sequence the sync must reach.
pub fn log_before_sync(wal: &Wal) -> std::io::Result<Option<u64>> {
    let Ok(ahead) = AHEAD.try_with(|a| a.clone()) else {
        return Ok(None);
    };
    if ahead.state.load(Ordering::Acquire) != LAST_COMMIT {
        return Ok(None);
    }
    let seq = (ahead.log)(wal)?;
    if seq.is_some() {
        ahead.state.store(LOGGED, Ordering::Release);
    }
    Ok(seq)
}
