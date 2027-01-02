//! Prepared transactions (sharding-plan.md B5): PostgreSQL's
//! `PREPARE TRANSACTION 'gid'`, `COMMIT PREPARED 'gid'` and
//! `ROLLBACK PREPARED 'gid'`, the shard's half of a two-phase commit.
//!
//! Preparing makes the block's rows durable, records its outcome `0b11`
//! (prepared, durable; `TransactionManager::prepare`) and its global id in
//! `<data>/rdb_prepared`, replaced atomically. The transaction stays
//! running and invisible, across restarts too, until a `COMMIT PREPARED` or
//! `ROLLBACK PREPARED` names it, from this session or any other. A block
//! whose schema changes would have to be undone is not prepared
//! (`Database::block_ddl_unprepared`): their undo ends with the session's
//! block, and a crash undoes them for every transaction that did not commit.
//!
//! **One transaction, several ids.** A savepoint's rows carry an id of its
//! own, and an `UPDATE` or `DELETE` of several rows is one savepoint more.
//! All of them are recorded prepared in one write of the status log, and a
//! line names them, `<gid> <id>` and, for a transaction that has any,
//! `<TAB><savepoint>,<savepoint>…`. A server older than 1.3.0 refuses a file
//! with such a line ("a malformed id") in each PREPARE, COMMIT PREPARED and
//! ROLLBACK PREPARED: it would commit the first id's rows alone.
//!
//! **Whose it is.** The role that prepared it ends it, or a superuser, as in
//! PostgreSQL ([`Database::end_prepared_as`]). The name is kept with its
//! locks. One that an older server prepared has none, and is a superuser's.
//! A role renamed or dropped on this server is there too
//! ([`Database::prepared_role_changed`]).
//!
//! **What it adds to the ledger chain** is kept with its locks too, and chained
//! by its `COMMIT PREPARED` ([`Database::ledger_ready`]).
//!
//! What 1.2.10 kept in files of its own is brought over as the database
//! opens (`prepared_older`).
//!
//! **Locks** (`prepared_held`). Its table, row and referenced-key locks stay
//! its own to the outcome, and are written down for the next run, which takes
//! them again before its database serves anyone.
//!
//! **What a crash leaves**, by the step it came after:
//!
//! | step | the next open finds | and |
//! |---|---|---|
//! | locks written | a file without a line | removes it |
//! | outcomes `0b11` | prepared ids no line names | records them aborted: `PREPARE` was not answered |
//! | line written | the transaction prepared | waits for its outcome |
//! | outcome recorded | a line whose transaction has ended | gives its savepoints the same outcome, removes the line |
//!
//! The two in the middle rows are told apart by the file, so nothing is
//! ended when it could not be read ([`settle_at_open`]).
//!
//! **In a Raft group** a transaction is prepared on the leader alone: another
//! member learns of it when its commit is proposed. So the changes to be
//! proposed are kept with it over a restart, and only a leader that has
//! applied all before it commits one. A member that lost its place meets the
//! group's entries, and the group has decided: one that waits for a row or a
//! table of a prepared transaction rolls that one back
//! ([`Database::prepared_gives_way`]), whose changes were made to rows, or to
//! a table, that are no longer as they were; and the entry of its own commit
//! takes its place ([`Database::prepared_went_through`]). Its global id stays
//! until its outcome is asked for here, and with it how the group ended it
//! (`prepared_held::note_ended`): `COMMIT PREPARED` answers by that, after a
//! restart too.
//!
//! **Under statement replication** the peers get it at its `COMMIT PREPARED`,
//! as they get any transaction at its commit, and that waits for them where a
//! `COMMIT` would. What stands in the way of its commit there is asked at
//! `PREPARE`: whether this node may take writes (`Replication::admit_write`),
//! and whether its statements are all there and fit one record. The peers run
//! them after everything committed since, whose rows an `UPDATE` over many
//! rows did not see here ([`Database::written_since`] tells of it).

use std::collections::{BTreeMap, HashSet};
use std::path::{Path, PathBuf};

use crate::core::mvcc::owner::LockOwner;
use crate::core::mvcc::transaction::TransactionManager;
use crate::core::mvcc::{TxId, TxOutcome};

use super::{Database, TransactionFamily};
use super::prepared_held::{self as held, Kept};
use super::prepared_older as older;
pub(crate) use super::prepared_held::for_a_mark as prepared_held_for_a_mark;

const FILE: &str = "rdb_prepared";

/// Held over each read-and-replace of a prepared-transactions file. Two
/// sessions preparing (or finishing) at once would otherwise each write the
/// file without the other's line, and a transaction whose line is lost is
/// prepared for good: no `COMMIT PREPARED` finds it. One lock for every
/// database: it is held for a small file's write, never for the rows' sync.
static FILE_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

/// Held (shared) by a prepare from the outcomes it records to the file's
/// line, and by a finish while it takes the line out, after its outcome; and
/// taken whole by a backup mark, which reads the log's sequence and the file
/// at one instant (`backup::marks`). So a mark that has no line for a
/// transaction has its outcome. One whose line is still there may have its
/// outcome too, as after a crash between the two, and the next open takes the
/// line out ([`settle_at_open`]).
///
/// Never held over a wait for anything but this disk. Whoever finds a mark
/// waiting parks its thread, a worker of the runtime: a COMMIT PREPARED that
/// kept the gate while it waited for its Raft group kept the mark waiting,
/// the mark every other session's, and with all workers parked the group had
/// none left to answer with.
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

fn finishing_key(file: &Path, gid: &str) -> String {
    format!("{}\0{gid}", file.display())
}

impl Drop for Finishing {
    fn drop(&mut self) {
        FINISHING.lock().unwrap_or_else(|e| e.into_inner()).retain(|k| *k != self.0);
    }
}

type Ids = std::sync::Mutex<Option<HashSet<(u64, TxId)>>>;

/// Prepared transactions, by database and id, that are committed for sure
/// while their line is still there: a COMMIT PREPARED that failed after its
/// commit (it could not sync, or not rewrite the file), or one whose Raft
/// entry was applied after its answer was lost. Asked rather than the status
/// log, which answers "committed" for a rolled-back id too, once every table
/// has been swept of it.
static COMMITTED: Ids = std::sync::Mutex::new(None);

/// Those proposed to the Raft group with no answer that says whether it has
/// them. Until that is known ([`raft_settled`]) such a one is neither
/// proposed again, which could make its changes twice, nor rolled back,
/// which the group could still contradict. (Certified replication finds out
/// with an entry of its own, [`Wait::Entry`].)
#[cfg(feature = "sharding_raft")]
static UNKNOWN: Ids = std::sync::Mutex::new(None);

fn in_set<R>(set: &Ids, f: impl FnOnce(&mut HashSet<(u64, TxId)>) -> R) -> R {
    f(set.lock().unwrap_or_else(|e| e.into_inner()).get_or_insert_with(HashSet::new))
}

/// Whether every entry an earlier leader of this node's Raft group proposed,
/// this node included, has been applied here or never will be: this node
/// leads, and has applied what was committed before it did.
#[cfg(feature = "sharding_raft")]
fn raft_settled() -> bool {
    crate::core::shard::raft_apply::group().is_none_or(|(g, _)| g.reads().serves() && g.reads().caught_up())
}

/// What stands in the way of an outcome in a Raft group
/// ([`Database::proposal_settled`]).
#[cfg(feature = "sharding_raft")]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Wait {
    Nothing,
    /// An attempt before this one was proposed, and its answer was lost.
    Lost,
    /// The log of the group is not applied here yet.
    Log,
    /// An entry of it, proposed by an attempt before this one or before the
    /// restart, may be on its way: one proposed now comes after it
    /// (`raft_apply::log_settled`).
    Entry,
}

/// `commit`: the outcome asked for; `lost`: the transaction is in
/// [`UNKNOWN`]; `earlier_run`: it was prepared before this start.
#[cfg(feature = "sharding_raft")]
fn what_to_wait_for(certified: bool, settled: bool, commit: bool, lost: bool, earlier_run: bool) -> Wait {
    match (certified, settled) {
        // Prepared in this run and never proposed: no entry of it can be.
        (true, _) if !lost && !earlier_run => Wait::Nothing,
        // Answered at once, a ROLLBACK PREPARED said that it was undone, and
        // the group then committed it.
        (true, _) => Wait::Entry,
        (false, true) => Wait::Nothing,
        (false, false) if lost => Wait::Lost,
        // A commit waits for the log in any case: an entry still to be
        // applied may write the same rows, and the transaction then gives
        // way to it ([`Database::prepared_gives_way`]).
        (false, false) if commit || earlier_run => Wait::Log,
        (false, false) => Wait::Nothing,
    }
}

/// A prepared transaction that [`Database::end_prepared`] ended.
#[must_use = "its peers are waited for by Database::publish_ended"]
#[derive(Debug)]
pub struct Ended {
    pub tx: TxId,
    /// Of one it committed. Dropped, its record goes to the peers, and
    /// nobody waits for them.
    family: Option<TransactionFamily>,
    /// An earlier call committed it and failed after that.
    earlier: bool,
}

/// A prepared transaction, as its line has it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Prepared {
    pub tx: TxId,
    /// The savepoints that were in it.
    pub savepoints: Vec<TxId>,
}

/// A row of `pg_prepared_xacts`; what is not known of it is `None`.
#[derive(Debug, Clone)]
pub(crate) struct PreparedListed {
    pub gid: String,
    pub tx: TxId,
    pub at: Option<std::time::SystemTime>,
    /// The role that prepared it.
    pub by: Option<String>,
}

/// The line of `gid`'s transaction, its newline included.
pub(crate) fn prepared_line(gid: &str, tx: TxId, savepoints: &[TxId]) -> String {
    let mut line = format!("{gid} {tx}");
    for (i, id) in savepoints.iter().enumerate() {
        line.push(if i == 0 { '\t' } else { ',' });
        line.push_str(&id.to_string());
    }
    line.push('\n');
    line
}

/// The prepared transactions the database in `dir` recorded, by global id.
pub(crate) fn prepared_in(dir: &Path) -> Result<BTreeMap<String, Prepared>, String> {
    let path = dir.join(FILE);
    let text = match std::fs::read_to_string(&path) {
        Ok(t) => t,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(BTreeMap::new()),
        Err(e) => return Err(format!("{}: {e}", path.display())),
    };
    let mut out = BTreeMap::new();
    for line in text.lines().filter(|l| !l.trim().is_empty()) {
        // No global id has a tab: control characters are refused in one.
        let (head, savepoints) = line.split_once('\t').map_or((line, None), |(head, rest)| (head, Some(rest)));
        let (gid, tx) = head.rsplit_once(' ').ok_or_else(|| format!("{}: a malformed line", path.display()))?;
        let id = |t: &str| t.parse::<TxId>().map_err(|_| format!("{}: a malformed id", path.display()));
        let savepoints = match savepoints {
            Some(list) => list.split(',').map(&id).collect::<Result<Vec<TxId>, String>>()?,
            None => Vec::new(),
        };
        out.insert(gid.to_string(), Prepared { tx: id(tx)?, savepoints });
    }
    Ok(out)
}

/// Replaces `dir`'s file by one of `all`, durable when it returns.
pub(super) fn save_in(dir: &Path, all: &BTreeMap<String, Prepared>) -> Result<(), String> {
    use std::io::Write;
    let path = dir.join(FILE);
    let tmp = path.with_extension("tmp");
    let text: String = all.iter().map(|(gid, t)| prepared_line(gid, t.tx, &t.savepoints)).collect();
    let io = |e: std::io::Error| format!("{}: {e}", path.display());
    let mut f = std::fs::File::create(&tmp).map_err(io)?;
    f.write_all(text.as_bytes()).map_err(io)?;
    f.sync_all().map_err(io)?;
    drop(f);
    std::fs::rename(&tmp, &path).map_err(io)?;
    crate::core::sync_path::sync_dir(dir).map_err(io)?;
    Ok(())
}

/// Puts the transactions prepared before this start together again, and ends
/// what a crash left with nobody to end it (module docs;
/// `TransactionManager::adopt_prepared`). Before anything reads a row.
///
/// When the file cannot be read, or the status log is not the one on disk,
/// nothing is ended: a prepared id then stays running, and its rows
/// undecided, until a start that can tell.
pub(super) fn settle_at_open(location: &str, transactions: &TransactionManager) {
    let dir = Path::new(location);
    if transactions.status().path().is_none() {
        return;
    }
    let mut all = match prepared_in(dir) {
        Ok(all) => all,
        Err(e) => {
            log::error!("the prepared transactions could not be read ({e}); every one stays undecided until a start that reads them");
            return;
        }
    };
    let families: Vec<(TxId, Vec<TxId>)> = all.values().map(|t| (t.tx, t.savepoints.clone())).collect();
    let stands = match transactions.adopt_prepared(&families) {
        Ok(stands) => stands,
        Err(e) => {
            log::error!("the outcomes of prepared transactions could not be written ({e}); the next start tries again");
            return;
        }
    };
    // One its Raft group ended keeps its line: whoever asks for its outcome
    // is told of it.
    let mut by_the_group = false;
    for (t, outcome) in all.values().zip(&stands) {
        if *outcome == TxOutcome::InProgress && held::ended(dir, t.tx).is_some() {
            // The server stopped before it was rolled back here.
            transactions.abort(t.tx);
            by_the_group = true;
        }
    }
    if by_the_group && let Err(e) = transactions.flush_all() {
        log::warn!("the end of prepared transactions could not be written ({e}); the next start tries again");
    }
    let ended: Vec<String> = all
        .iter()
        .zip(stands)
        .filter(|((_, t), outcome)| *outcome != TxOutcome::InProgress && held::ended(dir, t.tx).is_none())
        .map(|((gid, _), outcome)| {
            log::info!("prepared transaction \"{gid}\" had ended when the server stopped: {outcome:?}");
            gid.clone()
        })
        .collect();
    if ended.is_empty() {
        return;
    }
    all.retain(|gid, _| !ended.contains(gid));
    if let Err(e) = save_in(dir, &all) {
        log::warn!("the ended ones stay listed among the prepared transactions: {e}");
    }
}

impl Database {
    fn prepared_path(&self) -> Result<PathBuf, String> {
        let dir = self.location.as_deref().ok_or("a database in memory cannot prepare transactions")?;
        Ok(std::path::Path::new(dir).join(FILE))
    }

    fn prepared_dir(&self) -> Result<PathBuf, String> {
        Ok(self.prepared_path()?.parent().unwrap_or(Path::new(".")).to_path_buf())
    }

    /// The prepared transactions by global id, each as its first id.
    pub fn prepared(&self) -> Result<BTreeMap<String, TxId>, String> {
        Ok(self.prepared_whole()?.into_iter().map(|(gid, t)| (gid, t.tx)).collect())
    }

    /// The prepared transactions that wait for their end, as
    /// `pg_prepared_xacts` lists them.
    pub(crate) fn prepared_listed(&self) -> Result<Vec<PreparedListed>, String> {
        if self.location.is_none() {
            return Ok(Vec::new());
        }
        let dir = self.prepared_dir()?;
        let waiting = self.prepared_whole()?.into_iter().filter(|(_, t)| held::ended(&dir, t.tx).is_none());
        Ok(waiting
            .map(|(gid, t)| PreparedListed {
                gid,
                tx: t.tx,
                at: std::fs::metadata(held::path(&dir, t.tx)).and_then(|m| m.modified()).ok(),
                by: held::prepared_by(&dir, t.tx).ok().flatten(),
            })
            .collect())
    }

    fn prepared_whole(&self) -> Result<BTreeMap<String, Prepared>, String> {
        prepared_in(&self.prepared_dir()?)
    }

    fn save_prepared(&self, all: &BTreeMap<String, Prepared>) -> Result<(), String> {
        save_in(&self.prepared_dir()?, all)
    }

    /// Role `from` is called `to` now, or is gone (`None`): the transactions
    /// it prepared are the renamed role's, or a superuser's alone. A role
    /// made later under the name did not prepare them.
    pub(crate) fn prepared_role_changed(&self, from: &str, to: Option<&str>) -> Result<(), String> {
        if self.location.is_none() {
            return Ok(());
        }
        let _file = FILE_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let dir = self.prepared_dir()?;
        for t in self.prepared_whole()?.into_values() {
            held::role_changed(&dir, t.tx, from, to).map_err(|e| e.to_string())?;
        }
        Ok(())
    }

    /// Before block `tx` is prepared: its statements for the peers end with
    /// what its PREPARE does to the session's temporary tables, those
    /// (`emptied`) whose rows go with the transaction. Done here at once, that
    /// is kept with them for the outcome, as the drops it holds are.
    pub(crate) fn note_temporaries(&self, tx: TxId, emptied: &[String]) {
        use crate::core::rql::views::quote_ident;
        if !self.replication.is_active() {
            return;
        }
        if !emptied.is_empty()
            && let Some((_, written)) = self.replication.copy_capture(&self.members_of(tx))
        {
            for table in emptied.iter().filter(|t| written.contains(t)) {
                self.replication.note_statement(tx, &format!("DELETE FROM {}", quote_ident(table)), Some(table));
            }
        }
    }

    /// The sessions' temporary tables that the statements kept for the peers
    /// of prepared `tx` name.
    fn temporaries_sent(&self, tx: TxId) -> Vec<String> {
        let mut named = Vec::new();
        let gathered = self.replication.copy_capture(&self.members_of(tx)).filter(|(statements, _)| !statements.is_empty());
        let kept = || held::read(&self.prepared_dir().ok()?, tx).ok()??.statements;
        if self.replication.is_active()
            && let Some((statements, _)) = gathered.or_else(kept)
        {
            for sql in &statements {
                crate::core::rql::temp_views::real_names(sql, &mut named);
            }
        }
        named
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
        self.prepare_transaction_as(tx, gid, None, keep)
    }

    /// [`Self::prepare_transaction`] by the role `by`, which may end it.
    pub fn prepare_transaction_as(
        &self,
        tx: TxId,
        gid: &str,
        by: Option<&str>,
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
        // A transaction that could not be committed is not prepared.
        self.replicated_writes_taken(tx)?;
        if self.replication.is_active() && self.transactions.wrote_family(tx) && !self.replication.gathered_whole(tx) {
            return Err("55000: the transaction began before replication was turned on, and the peers would not get all of it; \
                        run it again"
                .to_string());
        }
        // The clock first: what is stamped after it was committed by others.
        let at = self.replication.clock().read();
        let statements = self.replication.copy_capture(&self.members_of(tx));
        if let Some((statements, _)) = &statements {
            crate::replication::Replication::fits(statements).map_err(|e| format!("54000: {e}"))?;
        }
        // As its COMMIT would be: the COMMIT PREPARED is not to fail for the
        // ids it took. (Those another leader gives while it is prepared are
        // not held against it.)
        #[cfg(feature = "sharding_raft")]
        if crate::core::rql::sequence_catalog::drew_before_others(self.id, tx) {
            return Err(crate::core::rql::sequence_catalog::IDS_REPEAT.to_string());
        }
        // What a commit would refuse to propose is refused now.
        #[cfg(feature = "sharding_raft")]
        if crate::core::shard::capture::active() {
            crate::core::shard::capture::fits(self.id, &self.members_of(tx))?;
        }
        // What it adds to the ledger chain is in memory alone. Chained now, the
        // entry stayed for good, that of a transaction rolled back too.
        let ledger = crate::core::ledger_hooks::copy_pending(&self.ledger_store(), &self.members_of(tx))?;
        // The rows first, on every location, then the outcome.
        self.transactions.check_ids_reserved(tx).map_err(|e| e.to_string())?;
        self.sync_other_locations().map_err(|e| e.to_string())?;
        self.sync_own_location().map_err(|e| e.to_string())?;
        // What only memory holds of it, before the line that will say it is
        // there. All its statements have ended: it takes no more locks.
        let dir = self.prepared_dir()?;
        #[cfg(feature = "logical_replication")]
        crate::core::cdc::keep_prepared(self.id, tx, &self.members_of(tx))
            .map_err(|e| format!("58030: the transaction's changes could not be kept for the replication slots: {e}"))?;
        let kept = Kept {
            locks: self.row_locks.held_by_block(tx),
            changes: self.changes_of(tx),
            statements,
            at,
            wrote: self.transactions.wrote_family(tx),
            touched: self.transactions.ssi.touched(tx),
            by: by.map(str::to_string),
            ledger,
        };
        let named = held::write(&dir, tx, &kept)
            .map_err(|e| format!("58030: the transaction's locks could not be kept for its outcome: {e}"))
            .and_then(|()| self.name_prepared(tx, gid, in_use, keep));
        if named.is_err() {
            held::remove(&dir, tx);
            #[cfg(feature = "logical_replication")]
            crate::core::cdc::forget_prepared(self.id, tx);
        }
        named
    }

    /// The two durable steps of a PREPARE: the outcomes, then the line.
    fn name_prepared(
        &self,
        tx: TxId,
        gid: &str,
        in_use: impl Fn() -> String,
        keep: impl FnOnce() -> Result<(), String>,
    ) -> Result<u64, String> {
        let _gate = GATE.read();
        let savepoints =
            self.transactions.prepare(tx).map_err(|e| format!("could not record the transaction prepared: {e}"))?;
        // Read again under the lock: another session may have prepared, or
        // finished, since the check above. On an error here the caller
        // aborts the transaction, as it does when the file cannot be written.
        let _file = FILE_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let mut all = self.prepared_whole()?;
        if all.contains_key(gid) {
            return Err(in_use());
        }
        keep()?;
        all.insert(gid.to_string(), Prepared { tx, savepoints });
        if let Err(e) = self.save_prepared(&all) {
            // The new file may be in place all the same (its directory did
            // not sync), with a line for a transaction that is now aborted.
            all.remove(gid);
            let _ = self.save_prepared(&all);
            return Err(e);
        }
        Ok(crate::core::shard::clock::note_prepared(self.id, tx))
    }

    /// Takes the locks of the transactions still prepared from before this
    /// start, before the database serves anyone.
    pub(super) fn retake_prepared_locks(&self) {
        let Ok(dir) = self.prepared_dir() else { return };
        let all = match prepared_in(&dir) {
            Ok(all) => all,
            // Said by `settle_at_open`.
            Err(_) => return,
        };
        held::remove_others(&dir, &all.values().map(|t| t.tx).collect::<Vec<_>>());
        for (gid, t) in &all {
            if self.transactions.outcome(t.tx) != TxOutcome::InProgress {
                // The entry of its commit was applied in its place.
                if held::ended(&dir, t.tx) == Some(true) {
                    in_set(&COMMITTED, |c| c.insert((self.id, t.tx)));
                }
                continue;
            }
            match held::read(&dir, t.tx) {
                Ok(Some(kept)) => {
                    if let Err(refused) = self.row_locks.retake(t.tx, &kept.locks) {
                        log::error!("prepared transaction \"{gid}\": these of its locks could not be taken again: {refused}");
                    }
                    if !kept.wrote {
                        self.transactions.adopted_wrote_nothing(t.tx);
                    }
                    if let Some(touched) = kept.touched {
                        self.transactions.ssi.restore_prepared(t.tx, touched);
                    }
                    #[cfg(feature = "sharding_raft")]
                    if let Some(changes) = &kept.changes
                        && let Err(e) = self.put_changes_back(t.tx, changes)
                    {
                        log::error!("prepared transaction \"{gid}\": its changes for the Raft group could not be read: {e}");
                    }
                }
                Ok(None) => log::warn!(
                    "prepared transaction \"{gid}\" has no record of its locks (it was prepared by a server older than 1.3.0, \
                     or restored at a backup mark): until it ends, rows it only locked and the tables it wrote are not protected, \
                     and a serializable transaction is not checked against it"
                ),
                Err(e) => log::error!("prepared transaction \"{gid}\": its locks could not be read, so it holds none: {e}"),
            }
        }
    }

    /// Without Raft, no other node waits for a transaction's changes.
    #[cfg(not(feature = "sharding_raft"))]
    fn changes_of(&self, _tx: TxId) -> Option<(u64, Vec<u8>)> {
        None
    }

    /// `tx`'s captured changes, for a Raft group: they are proposed at the
    /// commit, which may come after a restart.
    #[cfg(feature = "sharding_raft")]
    fn changes_of(&self, tx: TxId) -> Option<(u64, Vec<u8>)> {
        use crate::core::shard::{capture, certified};
        if !capture::active() {
            return None;
        }
        let members = self.members_of(tx);
        let command = capture::Command {
            origin_node: 0,
            origin_tx: tx,
            database: self.name.clone(),
            ops: capture::ops_of(self.id, &members),
            cert: None,
            clock: 0,
        };
        Some((certified::noted(self, &members).unwrap_or(u64::MAX), capture::encode(&command)))
    }

    fn members_of(&self, tx: TxId) -> Vec<(TxId, bool)> {
        let family = self.transactions.family_of(tx).into_iter();
        family.map(|id| (id, self.transactions.outcome(id) != TxOutcome::Aborted)).collect()
    }

    /// Puts a prepared transaction's kept changes back where its commit
    /// takes them from, all under its first id.
    #[cfg(feature = "sharding_raft")]
    fn put_changes_back(&self, tx: TxId, (snapshot, changes): &(u64, Vec<u8>)) -> Result<(), String> {
        use crate::core::shard::{capture, certified};
        let command = capture::decode(changes)?;
        capture::put_back(self.id, tx, command.ops);
        if *snapshot != u64::MAX {
            certified::note_again(self.id, tx, *snapshot);
        }
        Ok(())
    }

    /// Before an outcome of the running `tx` in a Raft group: `Err` while an
    /// entry of it, proposed by an attempt before this one or before a
    /// restart, may still be applied. The caller asks [`COMMITTED`] again
    /// after an `Ok`: that entry may just have been.
    #[cfg(feature = "sharding_raft")]
    fn proposal_settled(&self, gid: &str, tx: TxId, commit: bool) -> Result<(), String> {
        use crate::core::shard::{capture, certified};
        if !capture::active() {
            return Ok(());
        }
        let lost = in_set(&UNKNOWN, |u| u.contains(&(self.id, tx)));
        // One that may be committed with no entry ([`Self::changes_ready`])
        // waits for the log, whose certification cannot refuse it.
        let certified = certified::enabled() && !(commit && !crate::core::shard::raft_apply::others_hold_data());
        match what_to_wait_for(certified, raft_settled(), commit, lost, tx < self.transactions.opened_at()) {
            Wait::Nothing => Ok(()),
            Wait::Lost => Err(unknown(gid, "it was proposed before")),
            Wait::Log => {
                Err("57P03: this shard replica does not lead its Raft group, or still applies its log; retry".to_string())
            }
            Wait::Entry => {
                crate::core::shard::raft_apply::log_settled().map_err(|e| if lost { unknown(gid, &e) } else { e })
            }
        }
    }

    /// Before a COMMIT PREPARED in a Raft group: `t`'s changes where the
    /// commit takes them from (an attempt before this one took them), or why
    /// there are none. Committed without them, its rows would be on this
    /// member alone.
    #[cfg(feature = "sharding_raft")]
    fn changes_ready(&self, gid: &str, t: &Prepared) -> Result<(), String> {
        use crate::core::shard::capture;
        if !capture::active() {
            return Ok(());
        }
        if capture::holds_any(self.id, &self.members_of(t.tx)) {
            return Ok(());
        }
        match held::read(&self.prepared_dir()?, t.tx).map_err(|e| e.to_string())?.and_then(|kept| kept.changes) {
            Some(changes) => self.put_changes_back(t.tx, &changes),
            // Nobody lacks them: as the server that prepared it commits it.
            None if !crate::core::shard::raft_apply::others_hold_data() => {
                log::warn!(
                    "prepared transaction \"{gid}\" was prepared by a server older than 1.2.10, or before this one was in a group: \
                     it is committed without an entry in the group's log"
                );
                Ok(())
            }
            None => Err(format!(
                "55000: prepared transaction \"{gid}\" cannot be committed in this Raft group: its changes for the other \
                 members were not kept (it was prepared by a server older than 1.2.10, or before this one was in a group); \
                 ROLLBACK PREPARED ends it"
            )),
        }
    }

    /// The Raft group applies the entry of `tx`, this node's, whose commit
    /// waits for it no longer: the server restarted, or the answer was lost.
    /// If `tx` is still prepared here it gives way to the entry, which has
    /// all its changes, and its COMMIT PREPARED finds it committed.
    #[cfg(feature = "sharding_raft")]
    pub(crate) fn prepared_went_through(&self, tx: TxId) {
        if !self.prepared().is_ok_and(|all| all.values().any(|t| *t == tx)) {
            return;
        }
        // Rolled back here before its entry came (it gave way to another, or
        // a start found that it had not kept all its rows, or it was doomed as
        // its COMMIT PREPARED waited): the group has it all the same.
        let outcome = self.transactions.outcome(tx);
        let given_up = || {
            self.prepared_dir().is_ok_and(|dir| match held::ended(&dir, tx) {
                Some(committed) => !committed,
                None => outcome == TxOutcome::Aborted,
            })
        };
        if outcome != TxOutcome::InProgress && !given_up() {
            return;
        }
        in_set(&COMMITTED, |c| c.insert((self.id, tx)));
        self.ended_by_the_group(tx, true);
    }

    /// Rolls prepared transaction `tx` back for an entry of the Raft group,
    /// with all it holds. `committed`: the entry is its own commit, whose
    /// changes are written from there.
    #[cfg(feature = "sharding_raft")]
    fn ended_by_the_group(&self, tx: TxId, committed: bool) {
        // Before its file says how it ended instead.
        let for_peers = committed.then(|| self.statements_kept(tx));
        // First: after a crash in between, the next start rolls it back.
        let noted = self.prepared_dir().and_then(|dir| held::note_ended(&dir, tx, committed).map_err(|e| e.to_string()));
        if let Err(e) = noted {
            log::error!("prepared transaction {tx} of {}: how its Raft group ended it could not be kept over a restart: {e}", self.name);
        }
        if let Some(statements) = for_peers {
            self.send_for_entry(tx, statements);
        }
        if self.transactions.outcome(tx) == TxOutcome::InProgress {
            self.abort_transaction(tx);
        }
        crate::core::shard::clock::note_undone(self.id, tx);
        self.release_prepared(tx);
        crate::pgwire::prepared_advisory_ended(self, tx);
        // Its entry brings the slots what it changed.
        #[cfg(feature = "logical_replication")]
        crate::core::cdc::forget_prepared(self.id, tx);
    }

    /// The statements of the prepared `tx` for the replication peers, where
    /// they were gathered, or from what is kept over a restart.
    #[cfg(feature = "sharding_raft")]
    fn statements_kept(&self, tx: TxId) -> Option<(Vec<String>, Vec<String>)> {
        let some = |kept: &(Vec<String>, Vec<String>)| !kept.0.is_empty();
        let kept = || held::read(&self.prepared_dir().ok()?, tx).ok()??.statements;
        self.replication.copy_capture(&self.members_of(tx)).filter(some).or_else(kept).filter(some)
    }

    /// Sends the replication peers `statements`, those of the prepared `tx`,
    /// which the group's entry of it commits here: the entry's own transaction
    /// has none for them. In a record of its own, that nobody waits for. Where
    /// that cannot be, it is said that the peers will not receive it.
    #[cfg(feature = "sharding_raft")]
    fn send_for_entry(&self, tx: TxId, statements: Option<(Vec<String>, Vec<String>)>) {
        let active = self.replication.is_active();
        let why = match statements {
            Some(statements) if active => {
                let carrier = self.transactions.begin();
                self.replication.put_capture_back(carrier, &[(carrier, true)], statements);
                drop(self.commit_transaction(carrier));
                return;
            }
            // An entry may come before this start has replication running.
            Some(_) => "replication was not running then",
            // (Rolled back before, nothing says what it wrote.)
            None if active && (self.transactions.wrote_family(tx) || self.transactions.outcome(tx) != TxOutcome::InProgress) => {
                "its statements are not kept (it was rolled back here before, or was prepared by a server older than 1.2.10 or \
                 while replication was off)"
            }
            None => return,
        };
        self.replication.note_capture_failure(format!(
            "Prepared transaction {tx} was committed as the group's log has it, and {why}; the peers will not receive it"
        ));
    }

    /// An entry the Raft group has committed met `blocker`, a transaction of
    /// this node's, or waits for a lock of it. If that is one prepared here, it is rolled back and its
    /// locks go: it was prepared while this node led, the entry is of a
    /// leader since, and the row it wrote or locked has been written
    /// elsewhere. Kept, it would halt this member, which no session could
    /// repair. Its COMMIT PREPARED answers 40001. One that is being ended
    /// this moment is left to that: its own entry may have been committed.
    ///
    /// Answers whether it is prepared here, or may be: the file cannot be
    /// read. If not, a session's open block has it
    /// (`raft_apply::block_gives_way`).
    #[cfg(feature = "sharding_raft")]
    pub(crate) fn prepared_gives_way(&self, blocker: TxId) -> bool {
        let tx = self.transactions.top_level(blocker);
        let Ok(all) = self.prepared() else { return self.location.is_some() };
        let Some(gid) = all.into_iter().find(|(_, t)| *t == tx).map(|(gid, _)| gid) else {
            return false;
        };
        let Some(_claim) = self.prepared_path().ok().and_then(|path| Finishing::claim(finishing_key(&path, &gid))) else {
            return true;
        };
        if self.transactions.outcome(tx) != TxOutcome::InProgress {
            return true;
        }
        log::warn!(
            "prepared transaction \"{gid}\" is rolled back: the Raft group committed a change to a row or a table it wrote or \
             locked, under another leader; ROLLBACK PREPARED ends it"
        );
        self.ended_by_the_group(tx, false);
        true
    }

    /// A certified entry dooms `root` (`shard::certified`). If that is
    /// prepared here, it is rolled back as in [`Self::prepared_gives_way`],
    /// also while a session ends it, and its table locks go at once: no
    /// session is at work in it that would let them go, and one that asks how
    /// it ends may wait for the very entry that needs them.
    #[cfg(feature = "sharding_raft")]
    pub(crate) fn prepared_is_doomed(&self, root: TxId) -> bool {
        if !self.prepared().is_ok_and(|all| all.values().any(|t| *t == root)) {
            return false;
        }
        self.prepared_gives_way(root);
        if self.transactions.outcome(root) == TxOutcome::InProgress {
            self.abort_transaction(root);
        }
        self.release_prepared(root);
        true
    }

    fn release_prepared(&self, tx: TxId) {
        if let Some(owner) = LockOwner::block(tx) {
            self.release_owner(owner);
        }
    }

    /// [`Self::end_prepared`] for a caller that does not wait for the
    /// replication peers: they get it all the same.
    pub fn finish_prepared(
        &self,
        gid: &str,
        commit: bool,
        at: Option<u64>,
        ended: impl FnOnce(),
    ) -> Result<TxId, String> {
        self.end_prepared(gid, commit, at, ended).map(|ended| ended.tx)
    }

    /// Hands a prepared transaction that was committed to the peers, and
    /// waits for them as a `COMMIT` does (`Database::publish_transaction`).
    /// An error (08007) says that it is committed here, and that the peers
    /// did not acknowledge it in time.
    pub async fn publish_ended(&self, ended: Ended) -> Result<(), String> {
        match ended.family {
            Some(family) => self.publish_transaction(family).await,
            None if ended.earlier => self.replication.wait_for_earlier().await,
            None => Ok(()),
        }
    }

    /// Whether strict replication lets this node commit what `tx` wrote. The
    /// error leads with 25006.
    fn replicated_writes_taken(&self, tx: TxId) -> Result<(), String> {
        if self.replication.is_active() && self.transactions.wrote_family(tx) {
            self.replication.admit_write()?;
        }
        Ok(())
    }

    /// `COMMIT PREPARED 'gid' [AT '<timestamp>']` (`commit`, with the
    /// transaction's commit timestamp, `shard::clock`) or `ROLLBACK PREPARED
    /// 'gid'`: the transaction it ended, for [`Self::publish_ended`]. `ended`
    /// takes what was kept under `gid`, before another transaction can be
    /// prepared under it. After an error it is still prepared, or a second
    /// call finishes what this one committed.
    pub fn end_prepared(
        &self,
        gid: &str,
        commit: bool,
        at: Option<u64>,
        ended: impl FnOnce(),
    ) -> Result<Ended, String> {
        self.end_prepared_as(gid, None, commit, at, ended)
    }

    /// [`Self::end_prepared`] for the role `by`, no superuser: refused
    /// (42501) unless it prepared the transaction. `None` ends any.
    pub fn end_prepared_as(
        &self,
        gid: &str,
        by: Option<&str>,
        commit: bool,
        at: Option<u64>,
        ended: impl FnOnce(),
    ) -> Result<Ended, String> {
        let missing = || format!("42704: prepared transaction with identifier \"{gid}\" does not exist");
        let _claim = Finishing::claim(finishing_key(&self.prepared_path()?, gid))
            .ok_or_else(|| format!("55000: prepared transaction \"{gid}\" is being finished by another session"))?;
        let t = {
            let _file = FILE_LOCK.lock().unwrap_or_else(|e| e.into_inner());
            self.prepared_whole()?.remove(gid).ok_or_else(missing)?
        };
        let tx = t.tx;
        // (Under the claim: no other transaction takes the identifier.)
        if let Some(by) = by {
            let owner = held::prepared_by(&self.prepared_dir()?, tx)
                .map_err(|e| format!("58030: who prepared transaction \"{gid}\" could not be read: {e}"))?;
            if owner.as_deref() != Some(by) {
                return Err("42501: permission denied to finish prepared transaction (HINT: Must be superuser or the user that \
                            prepared the transaction.)"
                    .to_string());
            }
        }
        if older::is_left(&self.prepared_dir()?, tx) {
            return Err(format!(
                "55000: prepared transaction \"{gid}\" cannot be ended: what an earlier release kept of it could not be brought \
                 over when the server started; restart it"
            ));
        }
        // Whether its outcome is in the log already.
        let mut logged = false;
        // Its record for the peers, let go once the commit is durable.
        let mut family = None;
        // The temporary tables its peers have, or have now.
        let mut named = self.temporaries_sent(tx);
        let running = || self.transactions.outcome(tx) == TxOutcome::InProgress;
        let committed = || in_set(&COMMITTED, |c| c.contains(&(self.id, tx)));
        if running() {
            // The start could not read the file (`settle_at_open`).
            let family = self.transactions.family_of(tx);
            if !t.savepoints.iter().all(|id| family.contains(id)) {
                return Err(format!(
                    "55000: prepared transaction \"{gid}\" cannot be ended: the prepared transactions could not be read when \
                     the server started; restart it"
                ));
            }
        }
        #[cfg(feature = "sharding_raft")]
        if running() && !committed() {
            self.proposal_settled(gid, tx, commit)?;
            if commit && !committed() {
                self.changes_ready(gid, &t)?;
            }
        }
        if commit && !committed() {
            let gone = || {
                format!(
                    "40001: prepared transaction \"{gid}\" was rolled back, by a conflict with a transaction committed on another \
                     node or a failure to prepare it, and cannot be committed; ROLLBACK PREPARED ends it"
                )
            };
            if !running() {
                return Err(gone());
            }
            // Before anything is told of the commit, the Raft group first of
            // all: refused here, it stays prepared.
            self.replicated_writes_taken(tx)?;
            let met = self.statements_ready(gid, tx)?;
            self.ledger_ready(gid, tx)?;
            crate::core::shard::clock::note_decided(self.id, tx, at);
            match self.commit_written_transaction(tx) {
                Ok(mut own) => {
                    if self.transactions.outcome(tx) == TxOutcome::Committed {
                        in_set(&COMMITTED, |c| c.insert((self.id, tx)));
                        logged = own.logged;
                        #[cfg(feature = "logical_replication")]
                        self.tell_slots(&mut own, logged);
                        family = Some(own);
                    } else if !committed() {
                        // One aborted since the check above stays aborted,
                        // unless its entry was written in its place
                        // (`certified::Passed::Written`).
                        return Err(gone());
                    }
                }
                Err(e) => {
                    let said = self.not_committed(gid, tx, e);
                    // Unless the entry of an attempt before this one was
                    // applied meanwhile ([`Self::prepared_went_through`]).
                    if !committed() {
                        return Err(said);
                    }
                }
            }
            self.note_unstreamed(gid, tx);
            if family.is_some() && !met.is_empty() {
                tell_of_drift(gid, &met);
            }
        } else if !commit {
            if committed() {
                return Err(format!("55000: prepared transaction \"{gid}\" has been committed; COMMIT PREPARED ends it"));
            }
            if running() {
                self.abort_transaction(tx);
            }
        }
        crate::core::shard::clock::note_undone(self.id, tx);
        // Which rights it changed is known in memory alone, and it may be of
        // an earlier run.
        crate::core::rql::privileges::note_catalogue_write(self.id, tx);
        #[cfg(feature = "sharding_raft")]
        for id in std::iter::once(&tx).chain(&t.savepoints) {
            crate::core::shard::capture::discard(self.id, *id);
        }
        self.log_ended(logged).map_err(|e| e.to_string())?;
        self.sync_own_location().map_err(|e| e.to_string())?;
        // Its locks, whichever session or run took them: they are held by
        // the transaction's id. After the outcome is durable, as a block's.
        self.release_prepared(tx);
        // Those whose session dropped them, or ended, before the outcome: the
        // peers were told then, and had them made since, or they were told
        // with the statements of a transaction that is rolled back.
        named.retain(|table: &String| !self.has_table(table));
        let gone = |t: &String| format!("DROP TABLE IF EXISTS {} CASCADE", crate::core::rql::views::quote_ident(t));
        self.tell_peers(&named.iter().map(gone).collect::<Vec<_>>());
        // The outcome is in the log: from here on a mark has it, or the line.
        let _gate = GATE.read();
        // The line is taken out of the file as it is now, not as it was
        // before the syncs above: other sessions wrote it meanwhile.
        let _file = FILE_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let mut all = self.prepared_whole()?;
        all.remove(gid);
        self.save_prepared(&all)?;
        held::remove(&self.prepared_dir()?, tx);
        #[cfg(feature = "logical_replication")]
        crate::core::cdc::forget_prepared(self.id, tx);
        in_set(&COMMITTED, |c| c.remove(&(self.id, tx)));
        #[cfg(feature = "sharding_raft")]
        in_set(&UNKNOWN, |u| u.remove(&(self.id, tx)));
        ended();
        let earlier = commit && family.is_none();
        Ok(Ended { tx, family, earlier })
    }

    /// The outcome of a transaction that was prepared, into the log without a
    /// sync. `logged`: a Raft group has it as an entry, and its commit put it
    /// there ([`Database::log_committed`]); what this call could fail on is
    /// another transaction's.
    pub(crate) fn log_ended(&self, logged: bool) -> std::io::Result<()> {
        if logged { Ok(()) } else { self.transactions.flush_deferred() }
    }

    /// The answer for a COMMIT PREPARED whose commit failed: the transaction
    /// is still prepared.
    fn not_committed(&self, gid: &str, tx: TxId, e: std::io::Error) -> String {
        let said = e.to_string();
        #[cfg(feature = "sharding_raft")]
        {
            use crate::core::shard::{certified, raft_apply};
            if said.contains(raft_apply::OUTCOME_UNKNOWN) || (certified::enabled() && said.starts_with("08007")) {
                in_set(&UNKNOWN, |u| u.insert((self.id, tx)));
                return unknown(gid, &said);
            }
            if certified::is_refusal(&said) {
                in_set(&UNKNOWN, |u| u.remove(&(self.id, tx)));
                return format!(
                    "40001: prepared transaction \"{gid}\" cannot be committed: a transaction committed on another node wrote \
                     the same rows; ROLLBACK PREPARED ends it"
                );
            }
        }
        let _ = (gid, tx);
        said
    }

    /// Before a COMMIT PREPARED on a node that replicates: `tx`'s statements
    /// where the commit takes them from for the peers (a restart emptied
    /// that, or an attempt before this one took them), or why it cannot be
    /// committed: without them no peer would ever get it. Answers
    /// [`Self::written_since`].
    fn statements_ready(&self, gid: &str, tx: TxId) -> Result<Vec<String>, String> {
        if !self.replication.is_active() {
            return Ok(Vec::new());
        }
        let kept = self.prepared_dir().and_then(|dir| held::read(&dir, tx).map_err(|e| e.to_string()));
        let why = match kept {
            Ok(Some(Kept { statements: Some(statements), at, .. })) => {
                let met = self.written_since(&statements, at);
                self.replication.put_capture_back(tx, &self.members_of(tx), statements);
                return Ok(met);
            }
            // It only locked rows: the peers miss nothing.
            Ok(_) if !self.transactions.wrote_family(tx) => return Ok(Vec::new()),
            Ok(_) => "were not kept (it was prepared while replication was off or by a server older than 1.2.10, or restored at \
                      a backup mark)"
                .to_string(),
            Err(e) => format!("could not be read ({e})"),
        };
        Err(format!(
            "55000: prepared transaction \"{gid}\" cannot be committed while this server replicates: its statements for the \
             peers {why}. After REPLICATION DISABLE it can be, on this server alone; ROLLBACK PREPARED undoes it"
        ))
    }

    /// Before a COMMIT PREPARED: what `tx` adds to the ledger chain where the
    /// commit takes it from, which a restart emptied. Committed without it,
    /// VERIFY LEDGER would call its rows written past the guard.
    fn ledger_ready(&self, gid: &str, tx: TxId) -> Result<(), String> {
        if !crate::core::ledger_hooks::installed() {
            return Ok(());
        }
        let kept = held::read(&self.prepared_dir()?, tx).map_err(|e| {
            format!("58030: prepared transaction \"{gid}\" cannot be committed: what was kept for its commit could not be read: {e}")
        })?;
        match kept.and_then(|kept| kept.ledger) {
            Some(rows) => crate::core::ledger_hooks::put_pending_back(&self.ledger_store(), &self.members_of(tx), &rows),
            None => Ok(()),
        }
    }

    /// The tables a prepared transaction wrote that others have written since
    /// its PREPARE (`at`), when it has a statement whose rows the peers look
    /// for again: they run it after those writes, and it may take rows that
    /// it did not meet here. By what this node knows: another node's write
    /// that was committed there before `at` and arrived after it is not told
    /// from an earlier one.
    fn written_since(&self, (statements, tables): &(Vec<String>, Vec<String>), at: u64) -> Vec<String> {
        // Not known when it was prepared.
        if at == 0 {
            return Vec::new();
        }
        let since = |table: &&String| self.replication.table_stamp(table.as_str()).is_some_and(|stamp| stamp.hlc > at);
        let met: Vec<String> = tables.iter().filter(since).cloned().collect();
        if met.is_empty() || statements.iter().all(|sql| self.names_its_rows(sql)) {
            return Vec::new();
        }
        met
    }

    /// Whether `sql`, a statement of a transaction's record, writes the same
    /// rows whatever else its table holds.
    fn names_its_rows(&self, sql: &str) -> bool {
        if crate::core::sql_scan::starts_with_keyword(sql.trim_start(), "INSERT") {
            let mut words = sql.split(|c: char| !c.is_ascii_alphanumeric() && c != '_');
            return !words.any(|word| word.eq_ignore_ascii_case("SELECT"));
        }
        crate::core::rql::executor::writes_at_most_one_row(self, sql)
    }

    /// `tx`, prepared, has committed: says so if the change streams do not
    /// carry it. Of one prepared before this start they have only what was
    /// kept for them (`cdc::keep_prepared`).
    fn note_unstreamed(&self, gid: &str, tx: TxId) {
        #[cfg(not(feature = "logical_replication"))]
        let _ = (gid, tx);
        #[cfg(feature = "logical_replication")]
        if tx < self.transactions.opened_at() && crate::core::cdc::active() && !crate::core::cdc::was_kept(self.id, tx) {
            log::error!("prepared transaction \"{gid}\" was committed after a restart: the change streams do not carry it");
        }
    }
}

/// Tells the client and the log that the peers may end with other rows
/// ([`Database::written_since`]). Not refused: whoever sends a `COMMIT
/// PREPARED` has decided, and may have committed the other parts.
fn tell_of_drift(gid: &str, tables: &[String]) {
    let message = format!(
        "prepared transaction \"{gid}\" was committed, and others had written to {} since it was prepared: the replication peers \
         run its statements after those writes, and may change rows there that it did not change here; compare the nodes with \
         REPLICATION CHECK",
        tables.join(", ")
    );
    log::warn!("{message}");
    crate::core::notice::push("WARNING", "01000", message);
}

#[cfg(feature = "sharding_raft")]
fn unknown(gid: &str, why: &str) -> String {
    let then = if crate::core::shard::certified::enabled() {
        "run COMMIT PREPARED again: the group does not take the same writes twice"
    } else {
        "COMMIT PREPARED and ROLLBACK PREPARED answer once this server leads the group again and has applied its log"
    };
    format!("08007: whether the Raft group has committed prepared transaction \"{gid}\" is not known ({why}); {then}")
}

#[cfg(test)]
#[path = "prepared_tests.rs"]
mod tests;
