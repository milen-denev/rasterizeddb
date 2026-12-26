//! Prepared transactions (sharding-plan.md B5): PostgreSQL's
//! `PREPARE TRANSACTION 'gid'`, `COMMIT PREPARED 'gid'` and
//! `ROLLBACK PREPARED 'gid'`, the shard's half of a two-phase commit.
//!
//! Preparing makes the block's rows durable, records its outcome `0b11`
//! (prepared, durable; `TransactionManager::prepare`) and its global id in
//! `<data>/rdb_prepared`, replaced atomically. The transaction stays
//! running and invisible, across restarts too, until a `COMMIT PREPARED` or
//! `ROLLBACK PREPARED` names it, from this session or any other. A block
//! that dropped a table, dropped a column or changed one to a type that does
//! not keep its values is not prepared (0A000): its DDL copies and deferred
//! drops are a commit-time step this does not carry. Its other DDL stands
//! from the PREPARE on, and a `ROLLBACK PREPARED` does not undo it.
//!
//! The role that prepared it ends it, or a superuser, as in PostgreSQL. The
//! role is kept beside, in `<data>/rdb_prepared_by`, which 1.2.9 neither
//! writes nor reads: a transaction it prepared is a superuser's to end, and
//! it ends one of this release for any role. A role renamed or dropped on
//! this server is there too ([`Database::prepared_role_changed`]).
//!
//! **What only memory holds of it** goes into a file of its own beside that
//! one, `rdb_prepared_kept.<id>` ([`Kept`]), synced before the line that
//! names the transaction and removed after it: the savepoints whose rows are
//! part of it (an `UPDATE` or `DELETE` of several rows is one), its changes
//! for a Raft group, its statements for the replication peers, and what its
//! commit adds to the ledger chain. A server older than 1.2.10 does not look
//! at that file: after a restart it commits the rows written outside
//! savepoints alone, and ledger rows with no chain entry.
//!
//! **An entry the group has** of one whose COMMIT PREPARED had no answer ends it
//! as the group applies it (`Database::prepared_went_through`): committed,
//! where it still has all its rows here. Where it may not (no such file, or
//! savepoints a start took for a crash's), it is rolled back and the entry is
//! written like another member's. The file then says so
//! ([`Kept::replaced_by_entry`]), and its COMMIT PREPARED succeeds.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use crate::core::mvcc::{TxId, TxOutcome};

use super::{Database, TransactionFamily};

const FILE: &str = "rdb_prepared";
const KEPT: &str = "rdb_prepared_kept.";
const KEPT_MAGIC: &[u8; 8] = b"RDBPKEP1";

/// A line per prepared transaction: its id, and the name of the role that
/// prepared it in hexadecimal.
const BY_FILE: &str = "rdb_prepared_by";

/// Held over each read-and-replace of a prepared-transactions file. Two
/// sessions preparing (or finishing) at once would otherwise each write the
/// file without the other's line, and a transaction whose line is lost is
/// prepared for good: no `COMMIT PREPARED` finds it. One lock for every
/// database: it is held for a small file's write, never for the rows' sync.
static FILE_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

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

/// A role's name as [`BY_FILE`] keeps it: on one line, whatever it holds.
fn role_text(name: &str) -> String {
    name.bytes().map(|b| format!("{b:02x}")).collect()
}

/// What a prepared transaction needs for its commit and only memory held
/// (module docs).
#[derive(Debug, Default, Clone, PartialEq, Eq)]
struct Kept {
    /// Its savepoints that were not rolled back.
    savepoints: Vec<TxId>,
    /// The certified snapshot (`u64::MAX`: none) and the changes, as
    /// `shard::capture::encode` writes them; `None` when no Raft group ran.
    changes: Option<(u64, Vec<u8>)>,
    /// Its statements and their tables, for the replication peers; `None`
    /// when replication was off.
    statements: Option<(Vec<String>, Vec<String>)>,
    /// What its commit adds to the ledger chain, as the ledger hooks write
    /// it (`LedgerHooks::copy_pending`); `None` when it wrote no such table,
    /// and the file then ends before it. Not chained at the PREPARE: an entry
    /// stays for good, also that of a transaction that is rolled back.
    ledger: Option<Vec<u8>>,
}

impl Kept {
    fn path(dir: &Path, tx: TxId) -> PathBuf {
        dir.join(format!("{KEPT}{tx}"))
    }

    fn is_empty(&self) -> bool {
        self.savepoints.is_empty() && self.changes.is_none() && self.statements.is_none() && self.ledger.is_none()
    }

    /// For `tx`, whose rows an entry of the group's writes in its stead: its
    /// own id among its savepoints, which nothing else puts there. (An older
    /// reader of the file finds a transaction that is not whole.)
    #[cfg(feature = "sharding_raft")]
    fn replaced_by_entry(tx: TxId) -> Kept {
        Kept { savepoints: vec![tx], ..Default::default() }
    }

    fn is_replaced(&self, tx: TxId) -> bool {
        self.savepoints.contains(&tx)
    }

    /// Written and synced. The directory is synced with the line's file.
    fn write(&self, dir: &Path, tx: TxId) -> std::io::Result<()> {
        use std::io::Write;
        let mut file = std::fs::File::create(Self::path(dir, tx))?;
        file.write_all(&self.encode())?;
        file.sync_all()
    }

    /// `None` when there is no file; an error for one that does not read whole.
    fn read(dir: &Path, tx: TxId) -> Result<Option<Kept>, String> {
        let path = Self::path(dir, tx);
        match std::fs::read(&path) {
            Ok(bytes) => Self::decode(&bytes).map(Some).ok_or_else(|| format!("{}: damaged", path.display())),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(e) => Err(format!("{}: {e}", path.display())),
        }
    }

    fn remove(dir: &Path, tx: TxId) {
        let path = Self::path(dir, tx);
        if let Err(e) = std::fs::remove_file(&path)
            && e.kind() != std::io::ErrorKind::NotFound
        {
            log::warn!("{}: could not be removed: {e}", path.display());
        }
    }

    fn encode(&self) -> Vec<u8> {
        fn put(out: &mut Vec<u8>, bytes: &[u8]) {
            out.extend_from_slice(&(bytes.len() as u64).to_le_bytes());
            out.extend_from_slice(bytes);
        }
        let count = |out: &mut Vec<u8>, n: usize| out.extend_from_slice(&(n as u64).to_le_bytes());
        let mut out = KEPT_MAGIC.to_vec();
        count(&mut out, self.savepoints.len());
        for id in &self.savepoints {
            out.extend_from_slice(&id.to_le_bytes());
        }
        out.push(u8::from(self.changes.is_some()));
        if let Some((snapshot, changes)) = &self.changes {
            out.extend_from_slice(&snapshot.to_le_bytes());
            put(&mut out, changes);
        }
        out.push(u8::from(self.statements.is_some()));
        if let Some((statements, tables)) = &self.statements {
            for list in [statements, tables] {
                count(&mut out, list.len());
                for text in list {
                    put(&mut out, text.as_bytes());
                }
            }
        }
        if let Some(ledger) = &self.ledger {
            put(&mut out, ledger);
        }
        let sum = crc32fast::hash(&out);
        out.extend_from_slice(&sum.to_le_bytes());
        out
    }

    fn decode(bytes: &[u8]) -> Option<Kept> {
        fn take<'a>(rest: &mut &'a [u8], n: usize) -> Option<&'a [u8]> {
            let (head, tail) = rest.split_at_checked(n)?;
            *rest = tail;
            Some(head)
        }
        fn number(rest: &mut &[u8]) -> Option<u64> {
            Some(u64::from_le_bytes(take(rest, 8)?.try_into().ok()?))
        }
        fn bytes_of<'a>(rest: &mut &'a [u8]) -> Option<&'a [u8]> {
            let n = usize::try_from(number(rest)?).ok()?;
            take(rest, n)
        }
        fn texts(rest: &mut &[u8]) -> Option<Vec<String>> {
            let n = number(rest)?;
            (0..n).map(|_| String::from_utf8(bytes_of(rest)?.to_vec()).ok()).collect()
        }
        let (body, sum) = bytes.split_at_checked(bytes.len().checked_sub(4)?)?;
        if crc32fast::hash(body).to_le_bytes() != *sum {
            return None;
        }
        let mut rest = body.strip_prefix(KEPT_MAGIC.as_slice())?;
        let n = number(&mut rest)?;
        let savepoints = (0..n).map(|_| number(&mut rest)).collect::<Option<Vec<TxId>>>()?;
        let changes = match take(&mut rest, 1)?[0] {
            0 => None,
            _ => Some((number(&mut rest)?, bytes_of(&mut rest)?.to_vec())),
        };
        let statements = match take(&mut rest, 1)?[0] {
            0 => None,
            _ => Some((texts(&mut rest)?, texts(&mut rest)?)),
        };
        let ledger = if rest.is_empty() { None } else { Some(bytes_of(&mut rest)?.to_vec()) };
        rest.is_empty().then_some(Kept { savepoints, changes, statements, ledger })
    }
}

/// The transactions the database in `dir` may have prepared before this
/// start, each with its savepoints (`TransactionManager::with_prepared`).
/// Files a crash left of transactions no line names are removed.
pub(super) fn families_at_open(dir: &Path) -> Vec<(TxId, Vec<TxId>)> {
    let Ok(entries) = std::fs::read_dir(dir) else { return Vec::new() };
    let kept: Vec<TxId> =
        entries.flatten().filter_map(|e| e.file_name().to_str()?.strip_prefix(KEPT)?.parse().ok()).collect();
    if kept.is_empty() {
        return Vec::new();
    }
    let named = prepared_in(&dir.join(FILE));
    if let Err(e) = &named {
        log::error!("the prepared transactions could not be read: {e}");
    }
    let mut families = Vec::new();
    for tx in kept {
        if named.as_ref().is_ok_and(|all| !all.values().any(|t| *t == tx)) {
            Kept::remove(dir, tx);
            continue;
        }
        match Kept::read(dir, tx) {
            Ok(Some(kept)) => families.push((tx, kept.savepoints)),
            Ok(None) => {}
            Err(e) => log::error!("prepared transaction {tx}: what was kept for its commit could not be read: {e}"),
        }
    }
    families
}

/// The prepared transactions `path` lists, by global id.
fn prepared_in(path: &Path) -> Result<BTreeMap<String, TxId>, String> {
    let text = match std::fs::read_to_string(path) {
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

/// Those proposed to the Raft group with no answer that says whether it has
/// them, by database and id. Until that is known such a one is neither
/// proposed again, which could make its changes twice, nor rolled back,
/// which the group could still contradict
/// ([`Database::proposal_settled`]).
#[cfg(feature = "sharding_raft")]
static UNKNOWN: std::sync::Mutex<std::collections::BTreeSet<(u64, TxId)>> = std::sync::Mutex::new(std::collections::BTreeSet::new());

#[cfg(feature = "sharding_raft")]
fn unknown(gid: &str, why: &str) -> String {
    format!(
        "08007: whether the Raft group has committed prepared transaction \"{gid}\" is not known ({why}); run COMMIT PREPARED \
         again, on this server once it leads its group"
    )
}

/// A transaction that was prepared, ended.
pub struct Ended {
    pub tx: TxId,
    /// Of one this call committed: for the replication peers
    /// (`Database::publish_transaction`).
    pub family: Option<TransactionFamily>,
}

impl Database {
    fn prepared_path(&self) -> Result<PathBuf, String> {
        let dir = self.location.as_deref().ok_or("a database in memory cannot prepare transactions")?;
        Ok(std::path::Path::new(dir).join(FILE))
    }

    /// The prepared transactions by global id.
    pub fn prepared(&self) -> Result<BTreeMap<String, TxId>, String> {
        prepared_in(&self.prepared_path()?)
    }

    fn prepared_dir(&self) -> Result<PathBuf, String> {
        Ok(self.prepared_path()?.parent().unwrap_or(Path::new(".")).to_path_buf())
    }

    /// The roles of the prepared transactions, each name in hexadecimal; one
    /// without is not known.
    fn prepared_by(&self) -> Result<BTreeMap<TxId, String>, String> {
        let path = self.prepared_path()?.with_file_name(BY_FILE);
        let text = match std::fs::read_to_string(&path) {
            Ok(t) => t,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(BTreeMap::new()),
            Err(e) => return Err(format!("{}: {e}", path.display())),
        };
        let line = |l: &str| l.split_once(' ').and_then(|(tx, by)| Some((tx.parse::<TxId>().ok()?, by.to_string())));
        Ok(text.lines().filter_map(line).collect())
    }

    fn save_prepared_by(&self, roles: &BTreeMap<TxId, String>) -> Result<(), String> {
        let text: String = roles.iter().map(|(tx, by)| format!("{tx} {by}\n")).collect();
        self.replace_file(BY_FILE, &text)
    }

    /// Role `from` is called `to` now, or is gone (`None`): the transactions
    /// it prepared are the renamed role's, or a superuser's alone. A role
    /// made later under the name did not prepare them.
    pub(crate) fn prepared_role_changed(&self, from: &str, to: Option<&str>) -> Result<(), String> {
        if self.location.is_none() {
            return Ok(());
        }
        let _file = FILE_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let mut roles = self.prepared_by()?;
        let from = role_text(from);
        if !roles.values().any(|by| *by == from) {
            return Ok(());
        }
        match to.map(role_text) {
            Some(to) => roles.values_mut().filter(|by| **by == from).for_each(|by| by.clone_from(&to)),
            None => roles.retain(|_, by| *by != from),
        }
        self.save_prepared_by(&roles)
    }

    fn save_prepared(&self, all: &BTreeMap<String, TxId>) -> Result<(), String> {
        let mut text = String::new();
        for (gid, tx) in all {
            text.push_str(&format!("{gid} {tx}\n"));
        }
        self.replace_file(FILE, &text)
    }

    fn replace_file(&self, name: &str, text: &str) -> Result<(), String> {
        use std::io::Write;
        let path = self.prepared_path()?.with_file_name(name);
        let tmp = path.with_extension("tmp");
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

    /// Prepares block transaction `tx` under global id `gid` (module docs).
    ///
    /// `keep` writes down what else waits for the outcome under `gid` (the
    /// block's notifications). It runs once `gid` is known to be this
    /// transaction's and before its line is written, under the file's lock:
    /// never over what a transaction already prepared under `gid` keeps.
    ///
    /// `by` is the role that prepares it, which may end it.
    pub fn prepare_transaction(
        &self,
        tx: TxId,
        gid: &str,
        by: &str,
        keep: impl FnOnce() -> Result<(), String>,
    ) -> Result<(), String> {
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
        // The rows first, on every location, then the outcome.
        self.transactions.check_ids_reserved(tx).map_err(|e| e.to_string())?;
        self.sync_other_locations().map_err(|e| e.to_string())?;
        self.sync_own_location().map_err(|e| e.to_string())?;
        // What only memory holds of it, before the line that will say it is
        // there. All its statements have ended.
        let dir = self.prepared_dir()?;
        let kept = self.kept_of(tx)?;
        let written = if kept.is_empty() { Ok(()) } else { kept.write(&dir, tx) };
        let named = written
            .map_err(|e| format!("58030: the transaction could not be kept for its outcome: {e}"))
            .and_then(|()| self.name_prepared(tx, gid, by, in_use, keep));
        if named.is_err() {
            Kept::remove(&dir, tx);
        }
        named
    }

    /// The two durable steps of a PREPARE: the outcome, then the line.
    fn name_prepared(
        &self,
        tx: TxId,
        gid: &str,
        by: &str,
        in_use: impl Fn() -> String,
        keep: impl FnOnce() -> Result<(), String>,
    ) -> Result<(), String> {
        self.transactions.prepare(tx).map_err(|e| format!("could not record the transaction prepared: {e}"))?;
        // Read again under the lock: another session may have prepared, or
        // finished, since the check above. On an error here the caller
        // aborts the transaction, as it does when the file cannot be written.
        let _file = FILE_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let mut all = self.prepared()?;
        if all.contains_key(gid) {
            return Err(in_use());
        }
        keep()?;
        // Its role before its line; those of transactions that are ended go.
        let mut roles = self.prepared_by()?;
        roles.retain(|tx, _| all.values().any(|t| t == tx));
        roles.insert(tx, role_text(by));
        self.save_prepared_by(&roles)?;
        all.insert(gid.to_string(), tx);
        self.save_prepared(&all)
    }

    /// `tx` and its savepoints, each with whether its rows survive.
    fn members_of(&self, tx: TxId) -> Vec<(TxId, bool)> {
        let family = self.transactions.family_of(tx).into_iter();
        family.map(|id| (id, self.transactions.outcome(id) != TxOutcome::Aborted)).collect()
    }

    /// Whether every savepoint `kept` names is still there with its rows.
    fn has_savepoints(&self, tx: TxId, kept: &Kept) -> bool {
        let members = self.members_of(tx);
        !kept.is_replaced(tx) && kept.savepoints.iter().all(|id| members.contains(&(*id, true)))
    }

    /// Whether the running prepared `tx` is known to have all its rows. After a
    /// restart only what was kept can tell: a server older than 1.2.10 kept
    /// nothing, and the start took its savepoints for a crash's. (In a group
    /// this version always keeps something.)
    #[cfg(feature = "sharding_raft")]
    pub(super) fn prepared_is_whole(&self, tx: TxId) -> Result<bool, String> {
        if tx >= self.transactions.opened_at() {
            return Ok(true);
        }
        Ok(match Kept::read(&self.prepared_dir()?, tx) {
            Ok(Some(kept)) => self.has_savepoints(tx, &kept),
            Ok(None) => false,
            Err(e) => {
                log::error!("prepared transaction {tx}: what was kept for its commit could not be read: {e}");
                false
            }
        })
    }

    /// Rolls the prepared `tx` back, durably, for the group's entry of it to be
    /// written instead. That is on disk first: found rolled back without it,
    /// its COMMIT PREPARED would answer that nothing was committed.
    #[cfg(feature = "sharding_raft")]
    pub(super) fn give_way_to_entry(&self, tx: TxId) -> Result<(), String> {
        let dir = self.prepared_dir()?;
        let io = |e: std::io::Error| format!("prepared transaction {tx} could not give way to its entry: {e}");
        Kept::replaced_by_entry(tx).write(&dir, tx).map_err(io)?;
        crate::core::sync_path::sync_dir(&dir).map_err(io)?;
        self.abort_transaction(tx);
        self.transactions.flush_deferred().map_err(io)?;
        self.sync_own_location().map_err(|e| e.to_string())?;
        if self.replication.is_active() {
            self.replication.note_capture_failure(format!(
                "Prepared transaction {tx} may lack rows here, and the group's entry of it was written instead; the peers will not \
                 receive it"
            ));
        }
        log::warn!("prepared transaction {tx} of {} may lack rows here; the group's entry of it is written instead", self.name);
        Ok(())
    }

    /// What is kept of `tx`, or why it could not be committed now.
    fn kept_of(&self, tx: TxId) -> Result<Kept, String> {
        let members = self.members_of(tx);
        #[cfg(feature = "sharding_raft")]
        let changes = {
            use crate::core::shard::{capture, certified};
            capture::active().then(|| {
                let command = capture::Command {
                    origin_node: 0,
                    origin_tx: tx,
                    database: self.name.clone(),
                    ops: capture::copy_family(self.id, &members),
                    cert: None,
                };
                (certified::noted(self, &members).unwrap_or(u64::MAX), capture::encode(&command))
            })
        };
        #[cfg(not(feature = "sharding_raft"))]
        let changes = None;
        Ok(Kept {
            savepoints: members.iter().filter(|(id, survived)| *survived && *id != tx).map(|(id, _)| *id).collect(),
            changes,
            statements: self.replication.copy_capture(&members),
            ledger: crate::core::ledger_hooks::copy_pending(&self.ledger_store(), &members)?,
        })
    }

    /// Before a commit of the prepared `tx`, whose family is `members`, on a
    /// node that replicates: its statements where the commit takes them from
    /// for the peers, which a restart emptied. `false` when they were not
    /// kept, and no peer will get them.
    fn statements_back(&self, tx: TxId, members: &[(TxId, bool)], kept: Option<Kept>) -> bool {
        match kept.and_then(|kept| kept.statements) {
            Some(statements) => {
                self.replication.put_capture_back(tx, members, statements);
                true
            }
            // Of this run, they are still where they were gathered.
            None => tx >= self.transactions.opened_at(),
        }
    }

    /// [`Self::statements_back`] of the running prepared `tx`, which the
    /// group's entry of it is about to commit. `Some` says that the peers will
    /// not receive it, and why, for when it has committed.
    #[cfg(feature = "sharding_raft")]
    pub(super) fn statements_for_entry(&self, tx: TxId) -> Option<String> {
        // What does not read was found so before (`Database::prepared_is_whole`).
        let kept = self.prepared_dir().ok().and_then(|dir| Kept::read(&dir, tx).ok().flatten());
        let why = if self.replication.is_active() {
            if self.statements_back(tx, &self.members_of(tx), kept) {
                return None;
            }
            "its statements had not been kept (it was prepared by a server older than 1.2.10, or while replication was off)"
        } else {
            // Gathered for them before a restart. An entry may come before
            // this start has replication running.
            let gathered = kept.and_then(|kept| kept.statements).is_some_and(|(statements, _)| !statements.is_empty());
            if !gathered || tx >= self.transactions.opened_at() {
                return None;
            }
            "replication was not running then"
        };
        Some(format!(
            "Prepared transaction {tx} was committed after a restart as the group's log has it, and {why}; the peers will not \
             receive it"
        ))
    }

    /// Before an outcome of the running `tx` in a Raft group: `Err` while an
    /// entry of it, proposed by an attempt before this one or before a
    /// restart, may still be applied. After an `Ok` that entry has been
    /// (`Database::prepared_went_through`), or never will be.
    #[cfg(feature = "sharding_raft")]
    fn proposal_settled(&self, gid: &str, tx: TxId, commit: bool) -> Result<(), String> {
        use crate::core::shard::{capture, certified, raft_apply};
        if !capture::active() || self.transactions.outcome(tx) != TxOutcome::InProgress {
            return Ok(());
        }
        let lost = UNKNOWN.lock().unwrap_or_else(|e| e.into_inner()).contains(&(self.id, tx));
        // One that may be committed with no entry (`commit_prepared`) waits
        // to lead, in either mode.
        let certified = certified::enabled() && !(commit && !raft_apply::others_hold_data());
        // Prepared in this run and never proposed: no entry of it can be.
        if (certified || !commit) && !lost && tx >= self.transactions.opened_at() {
            return Ok(());
        }
        let settled = if certified { raft_apply::log_settled() } else { raft_apply::leads_caught_up() };
        settled.map_err(|e| if lost { unknown(gid, &e) } else { e })
    }

    /// Commits the prepared `tx`, giving the commit what it takes from
    /// memory where a restart, or an attempt before this one, emptied that.
    fn commit_prepared(&self, gid: &str, tx: TxId) -> Result<TransactionFamily, String> {
        let kept = Kept::read(&self.prepared_dir()?, tx)
            .map_err(|e| format!("58030: prepared transaction \"{gid}\" cannot be committed: what was kept for its commit could not be read: {e}"))?;
        let members = self.members_of(tx);
        if let Some(kept) = &kept
            && !self.has_savepoints(tx, kept)
        {
            return Err(format!(
                "55000: prepared transaction \"{gid}\" cannot be committed whole: a server older than 1.2.10, or one that could \
                 not read what was kept of it, was started since, and took the rows of its savepoints for those of a crash; \
                 ROLLBACK PREPARED ends it"
            ));
        }
        if let Some(rows) = kept.as_ref().and_then(|kept| kept.ledger.as_deref()) {
            crate::core::ledger_hooks::put_pending_back(&self.ledger_store(), &members, rows)?;
        }
        #[cfg(feature = "sharding_raft")]
        {
            use crate::core::shard::{capture, certified, raft_apply};
            if capture::active() && !capture::holds_any(self.id, &members) {
                match kept.as_ref().and_then(|kept| kept.changes.as_ref()) {
                    Some((snapshot, changes)) => {
                        capture::put_back(self.id, tx, capture::decode(changes)?.ops);
                        if *snapshot != u64::MAX {
                            certified::note_again(self.id, tx, *snapshot);
                        }
                    }
                    // Committed without them, its rows would be on this member
                    // alone.
                    None if raft_apply::others_hold_data() => {
                        return Err(format!(
                            "55000: prepared transaction \"{gid}\" cannot be committed in this Raft group: its changes for the \
                             other members were not kept (it was prepared by a server older than 1.2.10, or before this one was \
                             in a group); ROLLBACK PREPARED ends it, and where other parts of it have committed, this part has to \
                             be written again"
                        ));
                    }
                    // Nobody lacks them: as 1.2.9 commits it.
                    None => log::warn!(
                        "prepared transaction \"{gid}\" was prepared by a server older than 1.2.10, or before this one was in a \
                         group: it is committed without an entry in the group's log"
                    ),
                }
            }
        }
        let unsent = self.replication.is_active() && !self.statements_back(tx, &members, kept);
        let family = self.commit_written_transaction(tx).map_err(|e| {
            let said = e.to_string();
            #[cfg(feature = "sharding_raft")]
            if said.contains("replication outcome is unknown") || said.contains("transaction resolution unknown") {
                UNKNOWN.lock().unwrap_or_else(|e| e.into_inner()).insert((self.id, tx));
                return unknown(gid, &said);
            }
            // Refused by the group, which had decided any entry before it.
            #[cfg(feature = "sharding_raft")]
            if said.contains("(replication entry") {
                UNKNOWN.lock().unwrap_or_else(|e| e.into_inner()).remove(&(self.id, tx));
            }
            said
        })?;
        if unsent {
            self.replication.note_capture_failure(format!(
                "Prepared transaction \"{gid}\" was committed after a restart, and its statements had not been kept (it was \
                 prepared by a server older than 1.2.10, or while replication was off); the peers will not receive them"
            ));
        }
        #[cfg(feature = "logical_replication")]
        if tx < self.transactions.opened_at() && crate::core::cdc::active() {
            log::error!("prepared transaction \"{gid}\" was committed after a restart: the change streams do not carry it");
        }
        Ok(family)
    }

    /// `COMMIT PREPARED 'gid'` (`commit`) or `ROLLBACK PREPARED 'gid'`: the
    /// transaction it ended. `ended` takes what was kept under `gid`, before
    /// another transaction can be prepared under it. The role `by`, no
    /// superuser, ends its own alone (42501); `None` ends any.
    pub fn finish_prepared(&self, gid: &str, by: Option<&str>, commit: bool, ended: impl FnOnce()) -> Result<Ended, String> {
        let missing = || format!("42704: prepared transaction with identifier \"{gid}\" does not exist");
        let _claim = Finishing::claim(format!("{}\0{gid}", self.prepared_path()?.display()))
            .ok_or_else(|| format!("55000: prepared transaction \"{gid}\" is being finished by another session"))?;
        let tx = {
            let _file = FILE_LOCK.lock().unwrap_or_else(|e| e.into_inner());
            let tx = *self.prepared()?.get(gid).ok_or_else(missing)?;
            if let Some(by) = by
                && self.prepared_by()?.get(&tx) != Some(&role_text(by))
            {
                return Err("42501: permission denied to finish prepared transaction (HINT: Must be superuser or the user \
                            that prepared the transaction.)"
                    .to_string());
            }
            tx
        };
        #[cfg(feature = "sharding_raft")]
        self.proposal_settled(gid, tx, commit)?;
        // Ended already where a step after the outcome failed, or the Raft
        // group decided it. As recorded: its line may be asked for long after.
        let stands = self
            .transactions
            .recorded_outcome(tx)
            .map_err(|e| format!("58030: how prepared transaction \"{gid}\" stands could not be read: {e}"))?;
        let replaced = matches!(Kept::read(&self.prepared_dir()?, tx), Ok(Some(kept)) if kept.is_replaced(tx));
        let stands = match stands {
            // The group's entry wrote its rows, or is about to.
            TxOutcome::Aborted if replaced => TxOutcome::Committed,
            TxOutcome::InProgress if replaced => {
                return Err(format!("57P03: prepared transaction \"{gid}\" is being applied from the group's log; retry"));
            }
            stands => stands,
        };
        // (The grants it wrote are not known to be another's after a restart: the
        // cached ones are read again from here on.)
        crate::core::rql::privileges::note_catalogue_write(self.id, tx);
        let family = match (stands, commit) {
            (TxOutcome::InProgress, true) => Some(self.commit_prepared(gid, tx)?),
            (TxOutcome::InProgress, false) => {
                self.abort_transaction(tx);
                None
            }
            (TxOutcome::Committed, false) => {
                return Err(format!("55000: prepared transaction \"{gid}\" has been committed; COMMIT PREPARED ends it"));
            }
            (TxOutcome::Aborted, true) => {
                return Err(format!(
                    "40001: prepared transaction \"{gid}\" has been rolled back: a transaction committed on another node wrote the \
                     same rows, or its PREPARE failed; ROLLBACK PREPARED ends it"
                ));
            }
            (TxOutcome::Committed, true) | (TxOutcome::Aborted, false) => None,
        };
        let logged = match &family {
            Some(family) => self.log_committed(tx, family),
            None => self.transactions.flush_deferred(),
        };
        logged.map_err(|e| e.to_string())?;
        self.sync_own_location().map_err(|e| e.to_string())?;
        self.row_locks.release_rows(tx);
        // The line is taken out of the file as it is now, not as it was
        // before the syncs above: other sessions wrote it meanwhile.
        let _file = FILE_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let mut all = self.prepared()?;
        all.remove(gid);
        self.save_prepared(&all)?;
        ended();
        Kept::remove(&self.prepared_dir()?, tx);
        #[cfg(feature = "sharding_raft")]
        UNKNOWN.lock().unwrap_or_else(|e| e.into_inner()).remove(&(self.id, tx));
        Ok(Ended { tx, family })
    }
}

#[cfg(all(test, not(feature = "enable_long_row")))]
#[path = "prepared_tests.rs"]
mod tests;
