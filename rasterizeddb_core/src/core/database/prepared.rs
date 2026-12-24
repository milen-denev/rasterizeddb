//! Prepared transactions (sharding-plan.md B5): PostgreSQL's
//! `PREPARE TRANSACTION 'gid'`, `COMMIT PREPARED 'gid'` and
//! `ROLLBACK PREPARED 'gid'`, the shard's half of a two-phase commit.
//!
//! Preparing makes the block's rows durable, records its outcome `0b11`
//! (prepared, durable; `TransactionManager::prepare`) and its global id in
//! `<data>/rdb_prepared`, replaced atomically. The transaction stays
//! running and invisible, across restarts too, until a `COMMIT PREPARED` or
//! `ROLLBACK PREPARED` names it, from this session or any other. Its locks
//! stay as long, and with its savepoints they are in `<data>/rdb_prepared_held`,
//! from which an open takes both again. A block
//! that changed the schema is not prepared: its DDL copies and deferred
//! drops are a commit-time step this does not carry.
//!
//! In a Raft group a transaction is prepared on the leader alone: another
//! member learns of it when its commit is proposed. So the changes to be
//! proposed are kept with it over a restart, only a leader that has applied
//! all before it commits one, and a leader that lost its place and meets an
//! entry of the group which the prepared transaction is in the way of rolls
//! it back ([`Database::overtake_prepared`]): what a quorum committed cannot
//! wait for a decision that may never come here, and the prepared changes
//! were made to rows, or to a table, that are no longer as they were. Its
//! global id stays until `ROLLBACK PREPARED`, and `COMMIT PREPARED` says
//! what became of it.

use std::collections::BTreeMap;
use std::path::PathBuf;

use crate::core::mvcc::owner::LockOwner;
use crate::core::mvcc::row_locks::{HeldLocks, RowLocks};
use crate::core::mvcc::{TransactionManager, TxId, TxOutcome};

use super::Database;

const FILE: &str = "rdb_prepared";

/// What else is known of them, a line of JSON each ([`Kept`]). A file of its
/// own: a server before 1.2.10 reads the other one, and does not know this.
const HELD_FILE: &str = "rdb_prepared_held";

/// What a prepared transaction keeps to its outcome, by its id.
#[derive(serde::Serialize, serde::Deserialize)]
struct Kept {
    tx: TxId,
    /// Its savepoints that stand or fall with it.
    #[serde(default)]
    savepoints: Vec<TxId>,
    #[serde(default)]
    locks: HeldLocks,
    /// What it is to propose to its Raft group (`shard::capture::encode`, in
    /// base64). Without it, prepared again after a restart, it committed on
    /// this member alone.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    changes: Option<String>,
    /// How the group's log ended it: committed or rolled back. Its outcome
    /// by its id is forgotten in time, and this is not.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    ended: Option<bool>,
}

/// The lines of [`HELD_FILE`] in `dir`, by transaction. One may be of a
/// transaction that has ended.
pub(crate) fn held_in(dir: &std::path::Path) -> Result<BTreeMap<TxId, String>, String> {
    let path = dir.join(HELD_FILE);
    let text = match std::fs::read_to_string(&path) {
        Ok(t) => t,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(BTreeMap::new()),
        Err(e) => return Err(format!("{}: {e}", path.display())),
    };
    let mut out = BTreeMap::new();
    for line in text.lines().filter(|l| !l.trim().is_empty()) {
        let kept: Kept = serde_json::from_str(line).map_err(|e| format!("{}: a malformed line: {e}", path.display()))?;
        out.insert(kept.tx, line.to_string());
    }
    Ok(out)
}

/// The transactions prepared in `dir`, with what each keeps.
fn kept_in(dir: &std::path::Path) -> Result<Vec<Kept>, String> {
    let mut held = held_in(dir)?;
    prepared_in(dir)?
        .into_values()
        .map(|tx| match held.remove(&tx) {
            Some(line) => serde_json::from_str(&line).map_err(|e| e.to_string()),
            // (Prepared by a server before 1.2.10.)
            None => Ok(Kept { tx, savepoints: Vec::new(), locks: HeldLocks::default(), changes: None, ended: None }),
        })
        .collect()
}

/// At open, before a table is: the prepared transactions of the database in
/// `dir` have their savepoints again, and what was being prepared is rolled
/// back.
pub(super) fn restore(dir: &str, transactions: &TransactionManager) {
    match kept_in(std::path::Path::new(dir)) {
        Ok(all) => {
            let all: Vec<(TxId, Vec<TxId>)> = all.into_iter().map(|k| (k.tx, k.savepoints)).collect();
            transactions.adopt_prepared(&all);
        }
        Err(e) => log::error!("the prepared transactions could not be read, and stay as they are: {e}"),
    }
}

/// At open, before a statement runs: they have their locks again. (Not one
/// that ended just before the server stopped, whose line is still there:
/// nothing would release them.)
pub(super) fn take_locks(dir: &str, transactions: &TransactionManager, row_locks: &RowLocks) {
    // (An error was told by [`restore`].)
    for kept in kept_in(std::path::Path::new(dir)).unwrap_or_default() {
        if transactions.outcome(kept.tx) != TxOutcome::InProgress {
            continue;
        }
        if let Some(owner) = LockOwner::block(kept.tx) {
            row_locks.take_again(owner, &kept.locks);
        }
    }
}

/// Held over each read-and-replace of a prepared-transactions file. Two
/// sessions preparing (or finishing) at once would otherwise each write the
/// file without the other's line, and a transaction whose line is lost is
/// prepared for good: no `COMMIT PREPARED` finds it. One lock for every
/// database: it is held for a small file's write, never for the rows' sync.
static FILE_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

/// Held (shared) by each prepare and finish from the outcome it records to
/// the file's line, and taken whole by a backup mark, which reads both at
/// one instant (`backup::marks`).
static GATE: parking_lot::RwLock<()> = parking_lot::RwLock::new(());

pub(crate) fn prepared_gate() -> &'static parking_lot::RwLock<()> {
    &GATE
}

/// The prepared transactions being finished, as `file path` + NUL + `gid`:
/// a second `COMMIT PREPARED` (or `ROLLBACK PREPARED`) of one, sent while
/// the first is still at work, is refused, not run beside it.
static FINISHING: std::sync::Mutex<Vec<String>> = std::sync::Mutex::new(Vec::new());

/// A claim in [`FINISHING`], given up when dropped.
struct Finishing(String);

impl Finishing {
    fn claim(key: String) -> Option<Finishing> {
        let mut all = FINISHING.lock().unwrap_or_else(|e| e.into_inner());
        if all.contains(&key) {
            return None;
        }
        all.push(key.clone());
        Some(Finishing(key))
    }
}

impl Drop for Finishing {
    fn drop(&mut self) {
        FINISHING.lock().unwrap_or_else(|e| e.into_inner()).retain(|k| *k != self.0);
    }
}

/// The prepared transactions the database in `dir` recorded, by global id.
pub(crate) fn prepared_in(dir: &std::path::Path) -> Result<BTreeMap<String, TxId>, String> {
    let path = dir.join(FILE);
    let text = match std::fs::read_to_string(&path) {
        Ok(t) => t,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(BTreeMap::new()),
        Err(e) => return Err(format!("{}: {e}", path.display())),
    };
    let mut out = BTreeMap::new();
    for line in text.lines().filter(|l| !l.trim().is_empty()) {
        let (gid, tx) = line.rsplit_once(' ').ok_or_else(|| format!("{}: a malformed line", path.display()))?;
        let tx: TxId = tx.parse().map_err(|_| format!("{}: a malformed id", path.display()))?;
        out.insert(gid.to_string(), tx);
    }
    Ok(out)
}

impl Database {
    fn prepared_path(&self) -> Result<PathBuf, String> {
        let dir = self.location.as_deref().ok_or("a database in memory cannot prepare transactions")?;
        Ok(std::path::Path::new(dir).join(FILE))
    }

    /// The prepared transactions by global id.
    pub fn prepared(&self) -> Result<BTreeMap<String, TxId>, String> {
        let path = self.prepared_path()?;
        prepared_in(path.parent().unwrap_or(std::path::Path::new(".")))
    }

    fn save_prepared(&self, all: &BTreeMap<String, TxId>) -> Result<(), String> {
        use std::io::Write;
        let path = self.prepared_path()?;
        let tmp = path.with_extension("tmp");
        let mut text = String::new();
        for (gid, tx) in all {
            text.push_str(&format!("{gid} {tx}\n"));
        }
        let io = |e: std::io::Error| format!("{}: {e}", path.display());
        let mut f = std::fs::File::create(&tmp).map_err(io)?;
        f.write_all(text.as_bytes()).map_err(io)?;
        f.sync_all().map_err(io)?;
        drop(f);
        std::fs::rename(&tmp, &path).map_err(io)?;
        if let Some(dir) = path.parent() {
            crate::core::sync_path::sync_dir(dir).map_err(io)?;
        }
        Ok(())
    }

    /// Adds `line` ([`Kept`]) to the file of what the prepared transactions
    /// `all` keep, and leaves out those of others. The directory is synced by
    /// [`Self::save_prepared`], which is to follow and names it.
    fn save_held(&self, all: &BTreeMap<String, TxId>, line: &str) -> Result<(), String> {
        use std::io::Write;
        let path = self.prepared_path()?.with_file_name(HELD_FILE);
        let held = held_in(path.parent().unwrap_or(std::path::Path::new(".")))?;
        let io = |e: std::io::Error| format!("{}: {e}", path.display());
        let tmp = path.with_extension("tmp");
        let mut f = std::fs::File::create(&tmp).map_err(io)?;
        let mut text = String::new();
        for tx in all.values() {
            if let Some(line) = held.get(tx) {
                text.push_str(line);
                text.push('\n');
            }
        }
        text.push_str(line);
        text.push('\n');
        f.write_all(text.as_bytes()).map_err(io)?;
        f.sync_all().map_err(io)?;
        drop(f);
        std::fs::rename(&tmp, &path).map_err(io)
    }

    /// Prepares block transaction `tx` under global id `gid` (module docs).
    /// Answers the shard's clock (`shard::clock`), 0 where commits are not
    /// stamped.
    ///
    /// `keep` writes down what else waits for the outcome under `gid` (the
    /// block's notifications). It runs once `gid` is known to be this
    /// transaction's and before its line is written, under the file's lock:
    /// never over what a transaction already prepared under `gid` keeps.
    pub fn prepare_transaction(
        &self,
        tx: TxId,
        gid: &str,
        keep: impl FnOnce() -> Result<(), String>,
    ) -> Result<u64, String> {
        if gid.is_empty() || gid.len() > 200 || gid.chars().any(|c| c.is_control() || c == '\n') {
            return Err("42601: a transaction identifier is 1 to 200 printable characters".to_string());
        }
        let in_use = || format!("42710: transaction identifier \"{gid}\" is already in use");
        {
            let _file = FILE_LOCK.lock().unwrap_or_else(|e| e.into_inner());
            if self.prepared()?.contains_key(gid) {
                return Err(in_use());
            }
        }
        // What a commit would refuse to propose is refused now: a prepared
        // transaction must be able to commit.
        #[cfg(feature = "sharding_raft")]
        if crate::core::shard::capture::active() {
            crate::core::shard::capture::fits(self.id, &self.family_and_outcome(tx))?;
        }
        // The rows first, on every location, then the outcome.
        self.transactions.check_ids_reserved(tx).map_err(|e| e.to_string())?;
        self.sync_other_locations().map_err(|e| e.to_string())?;
        self.sync_own_location().map_err(|e| e.to_string())?;
        let _gate = GATE.read();
        let savepoints =
            self.transactions.prepare(tx).map_err(|e| format!("could not record the transaction prepared: {e}"))?;
        let locks = LockOwner::block(tx).map(|owner| self.row_locks.held_by(owner)).unwrap_or_default();
        let changes = self.changes_to_propose(tx);
        let line = serde_json::to_string(&Kept { tx, savepoints, locks, changes, ended: None }).map_err(|e| e.to_string())?;
        // Read again under the lock: another session may have prepared, or
        // finished, since the check above. On an error here the caller
        // aborts the transaction, as it does when the file cannot be written.
        let _file = FILE_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let mut all = self.prepared()?;
        if all.contains_key(gid) {
            return Err(in_use());
        }
        keep()?;
        self.save_held(&all, &line)?;
        all.insert(gid.to_string(), tx);
        self.save_prepared(&all)?;
        Ok(crate::core::shard::clock::note_prepared(self.id, tx))
    }

    /// `COMMIT PREPARED 'gid' [AT '<timestamp>']` (`commit`, with the
    /// transaction's commit timestamp, `shard::clock`) or `ROLLBACK PREPARED
    /// 'gid'`: the transaction it ended. `ended` takes what was kept under
    /// `gid`, before another transaction can be prepared under it.
    pub fn finish_prepared(
        &self,
        gid: &str,
        commit: bool,
        at: Option<u64>,
        ended: impl FnOnce(),
    ) -> Result<TxId, String> {
        let missing = || format!("42704: prepared transaction with identifier \"{gid}\" does not exist");
        let _claim = Finishing::claim(format!("{}\0{gid}", self.prepared_path()?.display()))
            .ok_or_else(|| format!("55000: prepared transaction \"{gid}\" is being finished by another session"))?;
        let tx = {
            let _file = FILE_LOCK.lock().unwrap_or_else(|e| e.into_inner());
            *self.prepared()?.get(gid).ok_or_else(missing)?
        };
        let _gate = GATE.read();
        let kept = self.kept(tx)?;
        let by_the_group = kept.as_ref().and_then(|k| k.ended);
        if by_the_group.is_some_and(|committed| committed != commit) {
            return Err(if commit {
                format!(
                    "40001: prepared transaction \"{gid}\" was rolled back: the Raft group had committed a change it was in \
                     the way of; ROLLBACK PREPARED removes its identifier"
                )
            } else {
                format!("55000: prepared transaction \"{gid}\" was committed already")
            });
        }
        if by_the_group.is_some() && self.transactions.outcome(tx) != TxOutcome::InProgress {
            // Nothing is left of it but its line.
        } else if commit {
            #[cfg(feature = "sharding_raft")]
            let changes = self.changes_kept(gid, tx, kept)?;
            crate::core::shard::clock::note_decided(self.id, tx, at);
            match self.commit_written_transaction(tx) {
                Ok(family) => drop(family),
                Err(e) => {
                    // Still prepared, and to be committed another time.
                    #[cfg(feature = "sharding_raft")]
                    if self.transactions.outcome(tx) == TxOutcome::InProgress {
                        crate::core::shard::capture::put_back(self.id, tx, changes);
                    }
                    return Err(e.to_string());
                }
            }
        } else {
            self.abort_transaction(tx);
            crate::core::shard::clock::note_undone(self.id, tx);
        }
        self.transactions.flush_deferred().map_err(|e| e.to_string())?;
        self.sync_own_location().map_err(|e| e.to_string())?;
        if let Some(owner) = LockOwner::block(tx) {
            self.row_locks.release_owner(owner);
        }
        // The line is taken out of the file as it is now, not as it was
        // before the syncs above: other sessions wrote it meanwhile.
        let _file = FILE_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let mut all = self.prepared()?;
        all.remove(gid);
        self.save_prepared(&all)?;
        ended();
        Ok(tx)
    }

    /// What `tx`, being prepared, will propose to its Raft group; `None`
    /// where there is no group.
    #[cfg(feature = "sharding_raft")]
    fn changes_to_propose(&self, tx: TxId) -> Option<String> {
        use base64::Engine as _;
        use crate::core::shard::capture;
        if !capture::active() {
            return None;
        }
        let ops = capture::ops_of(self.id, &self.family_and_outcome(tx));
        let command = capture::Command { origin_node: 0, origin_tx: tx, database: self.name.clone(), ops, cert: None, clock: 0 };
        Some(base64::engine::general_purpose::STANDARD.encode(capture::encode(&command)))
    }

    /// `tx` and its savepoints, each with whether its writes stand.
    #[cfg(feature = "sharding_raft")]
    fn family_and_outcome(&self, tx: TxId) -> Vec<(TxId, bool)> {
        self.transactions
            .family_of(tx)
            .into_iter()
            .map(|id| (id, self.transactions.outcome(id) != TxOutcome::Aborted))
            .collect()
    }

    #[cfg(not(feature = "sharding_raft"))]
    fn changes_to_propose(&self, _tx: TxId) -> Option<String> {
        None
    }

    /// What the prepared transaction `tx` keeps, if it is written down.
    fn kept(&self, tx: TxId) -> Result<Option<Kept>, String> {
        let _file = FILE_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let path = self.prepared_path()?;
        let mut held = held_in(path.parent().unwrap_or(std::path::Path::new(".")))?;
        held.remove(&tx).map(|line| serde_json::from_str(&line).map_err(|e| e.to_string())).transpose()
    }

    /// The changes `tx` proposes when it commits, which `kept` has over a
    /// restart, made ready for it. Empty without a Raft group.
    #[cfg(feature = "sharding_raft")]
    fn changes_kept(&self, gid: &str, tx: TxId, kept: Option<Kept>) -> Result<Vec<crate::core::shard::capture::Op>, String> {
        use base64::Engine as _;
        use crate::core::shard::capture;
        if !capture::active() {
            return Ok(Vec::new());
        }
        let Some(changes) = kept.and_then(|k| k.changes) else {
            // Committed here, it would be on no other member.
            return Err(format!(
                "55000: prepared transaction \"{gid}\" was prepared by a server that did not keep what it changed for its \
                 Raft group; roll it back and run it again"
            ));
        };
        let bytes = base64::engine::general_purpose::STANDARD.decode(changes).map_err(|e| format!("{HELD_FILE}: {e}"))?;
        let ops = capture::decode(&bytes)?.ops;
        // One buffer in the place of its savepoints' own.
        for id in self.transactions.family_of(tx) {
            capture::drop_ops(self.id, id);
        }
        capture::put_back(self.id, tx, ops.clone());
        Ok(ops)
    }

    /// Rolls back the prepared transactions `in_the_way` says, for an entry
    /// of the Raft group that waits for them (module docs), and answers
    /// whether there was one. One a session is finishing is left to it.
    #[cfg(feature = "sharding_raft")]
    pub(crate) fn overtake_prepared(&self, in_the_way: impl Fn(TxId) -> bool) -> bool {
        let mut ended = false;
        for (gid, tx) in self.prepared().unwrap_or_default() {
            if self.transactions.outcome(tx) == TxOutcome::InProgress && in_the_way(tx) {
                ended |= self.end_by_the_group(&gid, tx, false);
            }
        }
        ended
    }

    /// Commits `tx` where it is prepared here: its own commit came back in
    /// the group's log, proposed by a session that did not see it applied.
    /// Its rows are here already.
    #[cfg(feature = "sharding_raft")]
    pub(crate) fn commit_prepared_by_the_group(&self, tx: TxId) -> bool {
        if self.transactions.outcome(tx) != TxOutcome::InProgress {
            return false;
        }
        let Some((gid, _)) = self.prepared().unwrap_or_default().into_iter().find(|(_, id)| *id == tx) else { return false };
        self.end_by_the_group(&gid, tx, true)
    }

    /// Whether `tx` is prepared here and not ended.
    #[cfg(feature = "sharding_raft")]
    pub(crate) fn is_prepared(&self, tx: TxId) -> bool {
        self.transactions.outcome(tx) == TxOutcome::InProgress && self.prepared().unwrap_or_default().values().any(|id| *id == tx)
    }

    #[cfg(feature = "sharding_raft")]
    fn end_by_the_group(&self, gid: &str, tx: TxId, commit: bool) -> bool {
        let Ok(path) = self.prepared_path() else { return false };
        let Some(_claim) = Finishing::claim(format!("{}\0{gid}", path.display())) else { return false };
        if self.transactions.outcome(tx) != TxOutcome::InProgress {
            return false;
        }
        let _gate = GATE.read();
        // Written down first: after a crash in between, it is prepared still
        // and the entry, met again, ends it again.
        let noted = self.kept(tx).and_then(|kept| {
            let mut kept = kept.unwrap_or(Kept { tx, savepoints: Vec::new(), locks: HeldLocks::default(), changes: None, ended: None });
            kept.ended = Some(commit);
            kept.changes = None;
            let line = serde_json::to_string(&kept).map_err(|e| e.to_string())?;
            let _file = FILE_LOCK.lock().unwrap_or_else(|e| e.into_inner());
            let mut others = self.prepared()?;
            others.remove(gid);
            self.save_held(&others, &line)?;
            let dir = path.parent().unwrap_or(std::path::Path::new("."));
            crate::core::sync_path::sync_dir(dir).map_err(|e| e.to_string())
        });
        if let Err(e) = noted {
            log::error!("prepared transaction \"{gid}\" of {} could not be ended for its Raft group: {e}", self.name);
            return false;
        }
        if commit {
            for id in self.transactions.family_of(tx) {
                crate::core::shard::capture::drop_ops(self.id, id);
            }
            let family = self.family_of(tx);
            drop(self.commit_family(tx, family));
        } else {
            log::warn!(
                "prepared transaction \"{gid}\" of {} is rolled back: the Raft group committed a change that it is in the way of",
                self.name
            );
            self.abort_transaction(tx);
            crate::core::shard::clock::note_undone(self.id, tx);
        }
        if let Err(e) = self.transactions.flush_deferred().and_then(|()| self.sync_own_location()) {
            log::error!("the end of prepared transaction \"{gid}\" of {} is not on disk yet: {e}", self.name);
        }
        if let Some(owner) = LockOwner::block(tx) {
            self.row_locks.release_owner(owner);
        }
        crate::pgwire::prepared_advisory_ended(self, tx);
        true
    }
}
