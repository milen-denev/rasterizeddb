//! Applying committed Raft entries to a shard's tables (sharding-plan.md
//! B3): the group's [`StateMachine`].
//!
//! - **The leader's own entry** (its origin transaction is still waiting in
//!   `commit_written_transaction`, [`register_origin`]): nothing to write;
//!   the transaction already holds the rows and commits once this returns.
//! - **Anyone else's, or the leader's after a restart** (its origin
//!   transaction died with the process): the images are written under a
//!   fresh transaction at the storage layer, by primary key, with capture
//!   off for it, and no defaults, foreign-key actions, triggers or sequences
//!   (the leader's statement already ran them, and their effects are in the
//!   entry).
//! - **Exactly once, across restarts**: each database keeps the highest
//!   index applied to it in the engine-owned `__rdb_shard_applied`, written
//!   in the entry's own transaction. An entry at or below it is skipped.
//!
//! A failure halts the replica (the group stops serving): applying less, or
//! something else, than a quorum committed is divergence.

use std::collections::HashMap;

use dashmap::DashSet;
use rasterizeddb_raft::{Index, SnapshotMeta};
use rclite::Arc;

use super::capture::{self, Command, Image, Op};
use super::raft_group::StateMachine;
use crate::core::database::Database;
use crate::core::database::catalog::DatabaseCatalog;
use crate::core::database::relation::Relation;
use crate::core::mvcc::TxId;
use crate::core::rql::applied_names;

const APPLIED_TABLE: &str = "__rdb_shard_applied";

/// `(origin node, database, origin transaction)` of the leader's commits
/// waiting for their entry.
/// `Some(index)` once the apply let the entry through: from then on the
/// entry is committed and the transaction must commit, whatever its
/// proposal reports.
static ORIGINS: std::sync::LazyLock<dashmap::DashMap<(u64, String, u64), Option<Index>>> =
    std::sync::LazyLock::new(dashmap::DashMap::new);
/// Apply transactions, whose writes capture must not record.
static APPLYING: std::sync::LazyLock<DashSet<(u64, TxId)>> = std::sync::LazyLock::new(DashSet::new);

/// The running group, this replica's id, and the catalogue (for the
/// commit path, which holds a `&Database`).
static RAFT: std::sync::OnceLock<(super::raft_group::Group, u64, Arc<DatabaseCatalog>)> = std::sync::OnceLock::new();

/// Installs the running group; once, at start.
pub fn install(group: super::raft_group::Group, node: u64, catalog: Arc<DatabaseCatalog>) {
    for db in catalog.all() {
        if db.location.as_deref().is_some_and(|dir| std::path::Path::new(dir).join(MEMBER_ONLY_FILE).exists()) {
            MEMBER_ONLY.insert(db.id);
        }
    }
    let _ = RAFT.set((group, node, catalog));
    capture::activate();
}

/// The running group and this replica's id, when there is one.
pub fn group() -> Option<(&'static super::raft_group::Group, u64)> {
    RAFT.get().map(|(g, n, _)| (g, *n))
}

/// `Err` when this replica must not serve sessions: it runs a Raft group
/// and is not its leader, so what it holds may lag what a quorum committed.
/// Sessions go to the leader, whose reads see every committed write (and
/// whose check-quorum steps it down when it loses the majority).
pub fn serving() -> Result<(), String> {
    let Some((group, _, _)) = RAFT.get() else {
        return Ok(());
    };
    // Certified multi-primary: every member serves (its own halt aside).
    if super::certified::enabled() {
        let s = group.status();
        if s.witness {
            return Err(witness_refusal(s.leader));
        }
        return not_halted(group);
    }
    let s = group.status();
    not_halted(group)?;
    if s.witness {
        return Err(witness_refusal(s.leader));
    }
    match s.role {
        Some(rasterizeddb_raft::Role::Leader) if s.serves => Ok(()),
        _ => Err(format!(
            "57P03: this shard replica is a follower of its Raft group (leader: {}); connect to the leader",
            s.leader.map_or("unknown".to_string(), |l| l.to_string())
        )),
    }
}

fn not_halted(group: &super::raft_group::Group) -> Result<(), String> {
    group.halted().map_or(Ok(()), |why| Err(format!("57P03: this shard replica halted: {why}")))
}

fn witness_refusal(leader: Option<u64>) -> String {
    format!(
        "57P03: this node is a witness of its Raft group: it votes and keeps the log but holds no data \
         (leader: {}); connect to a data node",
        leader.map_or("unknown".to_string(), |l| l.to_string())
    )
}

/// A witness's state machine: nothing to apply, nothing to snapshot. The
/// leader sends a witness that fell behind its position only.
#[derive(Default)]
pub struct WitnessMachine {
    last_index: Index,
}

impl StateMachine for WitnessMachine {
    fn apply(&mut self, index: Index, _command: &[u8]) -> Result<(), String> {
        self.last_index = index;
        Ok(())
    }

    fn point(&mut self) -> (Index, Vec<u8>) {
        (self.last_index, Vec::new())
    }

    fn checkpoint(&mut self, at_most: Index) -> Option<(Index, Vec<u8>)> {
        let at = self.last_index.min(at_most);
        (at > 0).then(|| (at, Vec::new()))
    }

    fn restore(&mut self, meta: &SnapshotMeta, _data: &[u8]) -> Result<(), String> {
        self.last_index = meta.index;
        Ok(())
    }

    fn resume(&mut self, meta: &SnapshotMeta, _data: &[u8]) -> Result<(), String> {
        self.last_index = meta.index;
        Ok(())
    }
}

/// Whether a client session may open here (B4.1): on the leader, and on a
/// follower that knows its leader, for reads made linearizable statement by
/// statement ([`statement_barrier`]). A halted replica, or one with no
/// leader known, refuses.
pub fn admits_session() -> Result<(), String> {
    let Some((group, _, _)) = RAFT.get() else {
        return Ok(());
    };
    if super::certified::enabled() {
        return serving();
    }
    let s = group.status();
    not_halted(group)?;
    if s.witness {
        return Err(witness_refusal(s.leader));
    }
    match (s.role, s.leader) {
        (Some(rasterizeddb_raft::Role::Leader), _) => Ok(()),
        (Some(rasterizeddb_raft::Role::Follower | rasterizeddb_raft::Role::Learner), Some(_)) => Ok(()),
        _ => Err("57P03: this shard replica has no leader to follow yet; retry".to_string()),
    }
}

/// How long a follower's read waits for its leader's read point.
const READ_BARRIER: std::time::Duration = std::time::Duration::from_secs(2);

/// Before a statement on a session of this replica (B4.1). On the leader:
/// nothing. On a follower: a write is refused (25006, with the leader to
/// go to), and a read first waits for a read point from the leader
/// (forwarded ReadIndex) and for this replica to apply through it, so it
/// sees every write committed before it began. Statements that read no
/// table (SET, SHOW, BEGIN, …) pass as they are.
pub async fn statement_barrier(stmt: &str) -> Result<(), String> {
    let Some((group, _, _)) = RAFT.get() else {
        return Ok(());
    };
    // Certified multi-primary: every member takes reads and writes.
    if super::certified::enabled() {
        return Ok(());
    }
    // A halted replica's data may lack what the group has accepted: a session
    // opened before that gets nothing of it, either.
    if let Err(why) = not_halted(group) {
        return if harmless(stmt) { Ok(()) } else { Err(why) };
    }
    let s = group.status();
    if s.serves {
        return Ok(());
    }
    let head = stmt.trim_start().split(|c: char| c.is_whitespace() || c == '(').next().unwrap_or("").to_ascii_uppercase();
    const WRITES: &[&str] = &[
        "INSERT", "UPDATE", "DELETE", "MERGE", "COPY", "CREATE", "ALTER", "DROP", "TRUNCATE", "GRANT", "REVOKE",
        "VACUUM", "REINDEX", "CLUSTER", "REFRESH", "IMPORT", "CALL", "DO", "COMMENT", "LOCK", "NOTIFY", "PREPARE",
    ];
    if WRITES.contains(&head.as_str()) || crate::core::sql_scan::contains_ignore_ascii_case(stmt, b" FOR UPDATE") {
        return Err(format!(
            "25006: cannot run {head} on a follower of this shard's Raft group (leader: {}); connect to the leader",
            s.leader.map_or("unknown".to_string(), |l| l.to_string())
        ));
    }
    if !matches!(head.as_str(), "SELECT" | "WITH" | "TABLE" | "VALUES" | "EXECUTE" | "EXPLAIN" | "FETCH") {
        return Ok(());
    }
    match tokio::time::timeout(READ_BARRIER, group.read_index()).await {
        Ok(Ok(_)) => Ok(()),
        Ok(Err(e)) => Err(format!("57P03: a follower read could not get a read point from the leader: {e:?}")),
        Err(_) => Err("57P03: a follower read waited too long for the leader's read point; retry".to_string()),
    }
}

/// The term this node leads in and has applied everything earlier leaders
/// committed ([`just_elected`]).
static CAUGHT_UP: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// How long [`just_elected`] and `log_settled` wait for an apply that does
/// not move. What it is at may wait for a lock of the very transaction that
/// waits here.
#[cfg(not(test))]
const APPLY_STALL: std::time::Duration = std::time::Duration::from_secs(60);
#[cfg(test)]
const APPLY_STALL: std::time::Duration = std::time::Duration::from_secs(3);

/// Waits while this node leads and still applies what earlier leaders
/// committed: once for each term it leads in, and for as long as that takes. A
/// member that restarts with a long log leads, and takes sessions, well
/// before it is through.
async fn just_elected(group: &super::raft_group::Group) -> Result<(), String> {
    use std::sync::atomic::Ordering;
    const TURN: std::time::Duration = std::time::Duration::from_millis(200);
    let mut applied = group.status().applied;
    let mut moved = tokio::time::Instant::now();
    loop {
        let s = group.status();
        // Not the leader: the proposal says so.
        if !s.serves || CAUGHT_UP.load(Ordering::Acquire) == s.term {
            return Ok(());
        }
        // A read point is behind everything committed before this term. One,
        // for as long as the term lasts: each asks the other members.
        let mut read = std::pin::pin!(group.read_index());
        loop {
            let refused = match tokio::time::timeout(TURN, read.as_mut()).await {
                Ok(Ok(_)) => {
                    if group.status().term == s.term {
                        CAUGHT_UP.store(s.term, Ordering::Release);
                    }
                    break;
                }
                Ok(Err(_)) => {
                    tokio::time::sleep(std::time::Duration::from_millis(1)).await;
                    true
                }
                Err(_) => false,
            };
            let now = group.status();
            if now.applied != applied {
                applied = now.applied;
                moved = tokio::time::Instant::now();
            } else if moved.elapsed() >= APPLY_STALL {
                return Err(format!(
                    "57P03: this shard replica was just elected and still applies its log, which has stood at entry {applied} for \
                     {} s; nothing was committed; retry",
                    APPLY_STALL.as_secs()
                ));
            }
            if refused || now.term != s.term || !now.serves {
                break;
            }
        }
    }
}

/// Before anything of the commit of `tx`: the wait of [`propose_commit`],
/// which may be long, while the commit holds nothing yet.
pub fn before_commit(database: &Database, tx: TxId) -> std::io::Result<()> {
    let Some((group, _, _)) = RAFT.get() else { return Ok(()) };
    if super::certified::enabled() {
        return Ok(());
    }
    let members: Vec<(TxId, bool)> = database.transactions.family_of(tx).into_iter().map(|id| (id, true)).collect();
    // (An apply's transaction has nothing captured, and must not wait.)
    if !capture::holds_any(database.id, &members) {
        return Ok(());
    }
    run_block(just_elected(group)).map_err(std::io::Error::other)
}

/// Whether another member of the group holds data: a voter that is no witness,
/// or a learner. As of the last turn of the group's loop.
pub fn others_hold_data() -> bool {
    RAFT.get().is_some_and(|(group, _, _)| group.status().others_hold_data)
}

/// Before `what` gives this member a database the others have not, or puts
/// another one in the place of one they have. The log carries the changes of
/// databases, not which there are: the first entry of one it has not halts a
/// member, and again after each restart.
pub fn admits_database_change(what: &str) -> Result<(), String> {
    if !others_hold_data() {
        return Ok(());
    }
    Err(format!(
        "{what} is not supported in a Raft group with other data members: the group does not replicate which databases there are, \
         and a member halts at a change of one it has not"
    ))
}

/// The newest entry of each database this member has met since it started:
/// the log it has is read again at a start.
static NEWEST: std::sync::LazyLock<dashmap::DashMap<String, Index>> = std::sync::LazyLock::new(dashmap::DashMap::new);

fn note_entry(database: &str, index: Index) {
    if let Some(mut newest) = NEWEST.get_mut(database) {
        *newest = index;
        return;
    }
    NEWEST.insert(database.to_string(), index);
}

/// Which entries of the log are of databases that this member dropped, or made
/// again since: beside the log, a line each, `<earlier> <dropped> <name>`
/// ([`Earlier`]).
const EARLIER_FILE: &str = "earlier_databases";

/// What this member knows of the databases of one name that it had before.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
struct Earlier {
    /// Entries through this one are of a database before the one made last.
    earlier: Index,
    /// The last entry when that one was dropped, 0 while it was not.
    dropped: Index,
}

/// Held over a change of [`EARLIER_FILE`], and how many changes there were: a
/// machine reads it again after one.
static EARLIER_CHANGES: std::sync::Mutex<u64> = std::sync::Mutex::new(0);

fn load_earlier(root: &std::path::Path) -> Result<HashMap<String, Earlier>, String> {
    let path = super::raft_snapshot::raft_dir(root).join(EARLIER_FILE);
    let text = match std::fs::read_to_string(&path) {
        Ok(text) => text,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(HashMap::new()),
        Err(e) => return Err(format!("{}: {e}", path.display())),
    };
    let mut known = HashMap::new();
    for line in text.lines() {
        let mut parts = line.splitn(3, ' ');
        let mut number = || parts.next().and_then(|p| p.parse::<Index>().ok());
        let (Some(earlier), Some(dropped)) = (number(), number()) else {
            return Err(format!("{}: \"{line}\" is no line of it", path.display()));
        };
        let Some(name) = parts.next() else {
            return Err(format!("{}: \"{line}\" names no database", path.display()));
        };
        known.insert(name.to_string(), Earlier { earlier, dropped });
    }
    Ok(known)
}

/// Before the only member with data drops its database `name`, whose files go
/// next: the log keeps the entries of it, and each restart reads them again.
/// (One of several is refused such a drop, [`admits_drop`].)
pub(crate) fn note_dropped(root: &std::path::Path, name: &str) -> Result<(), String> {
    note_earlier(root, name, |known, last| known.dropped = known.dropped.max(last))
}

/// Before the only member with data makes a database `name`: the entries so far
/// are not of it, but of one of the name before it.
pub(crate) fn note_made(root: &std::path::Path, name: &str) -> Result<(), String> {
    note_earlier(root, name, |known, last| *known = Earlier { earlier: known.earlier.max(last), dropped: 0 })
}

fn note_earlier(root: &std::path::Path, name: &str, change: impl FnOnce(&mut Earlier, Index)) -> Result<(), String> {
    let Some((group, _, _)) = RAFT.get() else { return Ok(()) };
    let s = group.status();
    if s.others_hold_data {
        return Ok(());
    }
    let last = s.last_index.max(NEWEST.get(name).map_or(0, |newest| *newest));
    let mut changes = EARLIER_CHANGES.lock().unwrap();
    let mut known = load_earlier(root)?;
    change(known.entry(name.to_string()).or_default(), last);
    // The log has none of the entries before its beginning.
    known.retain(|of, k| of == name || k.earlier.max(k.dropped) > s.snapshot_index);
    let mut lines: Vec<String> = known.iter().map(|(of, k)| format!("{} {} {of}\n", k.earlier, k.dropped)).collect();
    lines.sort();
    super::raft_snapshot::write_durably(&super::raft_snapshot::raft_dir(root), EARLIER_FILE, lines.concat().as_bytes())?;
    *changes += 1;
    Ok(())
}

/// Before `database` is dropped here. While the log has entries of it, this
/// member would halt at them when it starts again.
pub fn admits_drop(database: &str) -> Result<(), String> {
    let Some((group, _, _)) = RAFT.get() else { return Ok(()) };
    let s = group.status();
    if !s.others_hold_data || NEWEST.get(database).is_none_or(|newest| *newest <= s.snapshot_index) {
        return Ok(());
    }
    Err(format!(
        "database \"{database}\" cannot be dropped in a Raft group with other data members while the group's log has changes of it: \
         this member would halt at them when it is started again"
    ))
}

/// Beside a database made in a certified group as this member's alone, a
/// branch: it is read here, and not written.
const MEMBER_ONLY_FILE: &str = "rdb_member_only";
static MEMBER_ONLY: std::sync::LazyLock<DashSet<u64>> = std::sync::LazyLock::new(DashSet::new);

/// `db`, just made here, is of this member alone while others hold data.
pub fn keep_to_member(db: &Database) {
    MEMBER_ONLY.insert(db.id);
    if let Some(location) = db.location.as_deref()
        && let Err(e) = std::fs::File::create(std::path::Path::new(location).join(MEMBER_ONLY_FILE)).and_then(|file| file.sync_all())
    {
        log::warn!("\"{}\" is this member's alone, which could not be written beside it: after a restart it takes writes ({e})", db.name);
    }
}

/// Whether [`keep_to_member`] was called for database `db`.
pub fn is_member_only(db: u64) -> bool {
    !MEMBER_ONLY.is_empty() && MEMBER_ONLY.contains(&db)
}

/// `Ok` once this node leads its group and has applied everything earlier
/// leaders proposed, itself included: what was proposed before is applied
/// here, or never will be.
#[cfg(feature = "sharding_2pc")]
pub fn leads_caught_up() -> Result<(), String> {
    let Some((group, _, _)) = RAFT.get() else { return Ok(()) };
    not_halted(group)?;
    run_block(just_elected(group))?;
    let s = group.status();
    if s.serves && CAUGHT_UP.load(std::sync::atomic::Ordering::Acquire) == s.term {
        return Ok(());
    }
    Err(format!("57P03: this shard replica is not its group's leader (leader: {:?}); retry on the leader", s.leader))
}

/// `Ok` once an entry proposed now is applied here (certified mode, from any
/// member): what this node proposed before, with no answer or before a
/// restart, is applied by then, or never will be. A read point does not say
/// that: the leader may have an entry it has not committed yet.
///
/// The entry is one no member does anything for, those of releases before
/// 1.2.10 included: no index reaches its snapshot, so its certification fails
/// everywhere.
#[cfg(feature = "sharding_2pc")]
pub fn log_settled() -> Result<(), String> {
    let Some((group, _, _)) = RAFT.get() else { return Ok(()) };
    not_halted(group)?;
    let nothing = Command {
        origin_node: 0,
        origin_tx: 0,
        database: String::new(),
        ops: Vec::new(),
        cert: Some(super::certify::Cert { snapshot: u64::MAX, keys: Vec::new() }),
    };
    run_block(applied_here(group, capture::encode(&nothing)))
}

/// Proposes `command` and waits until it is applied here, for as long as the
/// apply moves.
#[cfg(feature = "sharding_2pc")]
async fn applied_here(group: &super::raft_group::Group, command: Vec<u8>) -> Result<(), String> {
    const TURN: std::time::Duration = std::time::Duration::from_millis(200);
    let mut answer = std::pin::pin!(group.propose_any(command));
    let mut applied = group.status().applied;
    let mut moved = tokio::time::Instant::now();
    loop {
        match tokio::time::timeout(TURN, answer.as_mut()).await {
            Ok(Ok(_)) => return Ok(()),
            Ok(Err(e)) => return Err(format!("57P03: the replication group did not order an entry of this node ({e:?}); retry")),
            Err(_) => {}
        }
        let now = group.status().applied;
        if now != applied {
            applied = now;
            moved = tokio::time::Instant::now();
        } else if moved.elapsed() >= APPLY_STALL {
            return Err(format!(
                "57P03: this replica still applies its log, which has stood at entry {applied} for {} s; retry",
                APPLY_STALL.as_secs()
            ));
        }
    }
}

/// An entry the group has committed met `blocker`, a transaction of a
/// session's: a block left open since this node led. It is rolled back, and
/// its COMMIT answers 40001: kept, it would halt this replica over a row that
/// has been written elsewhere. Not one that has proposed its own entry: that
/// waits for its place in the log.
fn block_gives_way(db: &Database, node: u64, blocker: TxId) {
    let root = db.transactions.top_level(blocker);
    if db.transactions.outcome(root) != crate::core::mvcc::TxOutcome::InProgress || is_applying(db.id, root) {
        return;
    }
    if super::certified::doom_block(db, root, || ORIGINS.contains_key(&(node, db.name.clone(), root))) {
        log::warn!(
            "transaction {root} of {} is rolled back: the Raft group committed a write to a row it wrote or locked, under another \
             leader",
            db.name
        );
    }
}

/// Whether a halted replica still runs `stmt`: what ends a block or touches
/// no table. The COMMIT of one that wrote fails by itself. `COMMIT PREPARED`
/// and `ROLLBACK PREPARED` are not among them: how such a transaction ends
/// may be decided by the log.
fn harmless(stmt: &str) -> bool {
    let mut words = stmt.split(|c: char| c.is_whitespace() || c == ';').filter(|w| !w.is_empty());
    let head = words.next().unwrap_or("").to_ascii_uppercase();
    matches!(
        head.as_str(),
        "" | "BEGIN" | "START" | "COMMIT" | "END" | "ROLLBACK" | "ABORT" | "SAVEPOINT" | "RELEASE" | "SET" | "RESET" | "SHOW" | "DISCARD"
            | "DEALLOCATE" | "CLOSE" | "UNLISTEN"
    ) && !words.next().is_some_and(|w| w.eq_ignore_ascii_case("PREPARED"))
}

/// Proposes `database`'s committing transaction `tx` (sharding-plan.md B3,
/// "propose instead of commit"): its family's captured ops as one entry,
/// waited for until it is applied here; then the applied index is written
/// into `tx` itself, so the commit that follows carries it. `Ok(())` with
/// nothing done when the family captured nothing (a read, temp tables, an
/// apply). An `Err` means the caller aborts: the write is not visible
/// anywhere unless a later leader commits the entry, in which case every
/// replica writes its images then.
pub fn propose_commit(database: &Database, members: &[(TxId, bool)], tx: TxId) -> std::io::Result<Option<Index>> {
    let Some((group, node, catalog)) = RAFT.get() else {
        return Ok(None);
    };
    // Its rows met an entry of another leader's ([`block_gives_way`]).
    let root = database.transactions.top_level(tx);
    let doomed = || super::certified::take_doom(database.id, root);
    if doomed() {
        return Err(super::certified::doom_error());
    }
    // A block may have written while this node led before: what was committed
    // since then is applied first, and ends the block where it meets it.
    // Proposed ahead of that, its entry comes after those in the log, and its
    // rows here were made without them.
    if capture::holds_any(database.id, members) {
        run_block(just_elected(group)).map_err(std::io::Error::other)?;
        if doomed() {
            return Err(super::certified::doom_error());
        }
    }
    let ops = capture::take_family(database.id, members);
    if ops.is_empty() {
        return Ok(None);
    }
    let ops = capture::without_dropped_rows(ops);
    let command = Command { origin_node: *node, origin_tx: tx, database: database.name.clone(), ops, cert: None };
    register_origin(*node, &database.name, tx);
    if doomed() || database.transactions.outcome(root) == crate::core::mvcc::TxOutcome::Aborted {
        unregister_origin(*node, &database.name, tx);
        return Err(super::certified::doom_error());
    }
    let proposed = run_block(group.propose(capture::encode(&command)));
    // Applied here means committed by a quorum: the apply claimed the
    // origin, and this commit goes ahead even if the answer that came back
    // is a step-down's `Lost` (it raced the apply). Rolled back, the rows
    // would be on every follower and missing here.
    let claimed = ORIGINS.remove(&(*node, database.name.clone(), tx)).and_then(|(_, at)| at);
    let index = match (proposed, claimed) {
        (Ok(i), _) => i,
        (Err(_), Some(i)) => i,
        (Err(e), None) => {
            return Err(std::io::Error::other(match e {
                super::raft_group::GroupError::NotLeader { leader } => {
                    format!("57P03: this shard replica is not its group's leader (leader: {leader:?}); retry on the leader")
                }
                super::raft_group::GroupError::Refused(why) => {
                    format!("57P03: this shard replica halted: {why}; nothing was committed")
                }
                other => format!("40001: the write's replication outcome is unknown ({other:?}); it was rolled back here"),
            }));
        }
    };
    // Nothing more is written into `tx`: a statement run inside a commit in
    // progress (its own CREATE TABLE holding the schema lock, among others)
    // waited for that commit for ever. A restart tells this replica's own
    // entries apart by their transaction's outcome (`apply_command`).
    let _ = catalog;
    Ok(Some(index))
}

/// This node's own entries the apply let through (their transaction holds
/// the rows) whose local commit has not finished yet. A snapshot or a log
/// compaction through such an index would claim rows the data does not
/// hold yet ([`settled_through`]).
static UNSETTLED: std::sync::LazyLock<std::sync::Mutex<std::collections::BTreeSet<Index>>> =
    std::sync::LazyLock::new(|| std::sync::Mutex::new(std::collections::BTreeSet::new()));

/// The commit of this node's own entry `index` finished.
pub fn own_settled(index: Index) {
    UNSETTLED.lock().unwrap().remove(&index);
}

/// Of the entries in [`UNSETTLED`] and `certified::PENDING`, those whose local
/// commit failed. They stay in there: this node's data does not have them, and
/// only a restart writes them, from the log.
static FAILED: std::sync::Mutex<std::collections::BTreeSet<Index>> = std::sync::Mutex::new(std::collections::BTreeSet::new());

/// How long a commit the group has accepted waits for this node's log to take
/// it, on a full disk above all, before this replica halts.
#[cfg(not(test))]
const LOG_WAIT: std::time::Duration = std::time::Duration::from_secs(30);
#[cfg(test)]
const LOG_WAIT: std::time::Duration = std::time::Duration::from_millis(300);

/// `write`, tried again for [`LOG_WAIT`] while it fails and leaves the log
/// whole, since the disk may get room; `lost` says that the log takes nothing
/// more, `first` hears of the first failure.
fn until_logged(
    write: impl Fn() -> std::io::Result<()>,
    lost: impl Fn() -> bool,
    first: impl Fn(&std::io::Error),
) -> std::io::Result<()> {
    const PAUSE: std::time::Duration = std::time::Duration::from_millis(100);
    let mut waited = std::time::Duration::ZERO;
    loop {
        let Err(e) = write() else { return Ok(()) };
        if lost() || waited >= LOG_WAIT {
            return Err(e);
        }
        if waited.is_zero() {
            first(&e);
        }
        run_block(tokio::time::sleep(PAUSE));
        waited += PAUSE;
    }
}

/// This node's own entry between the group's acceptance and its commit in this
/// node's log. Every other member applies it, so the commit must follow; where
/// it cannot, this replica halts ([`halt`]). Led on, it served and committed
/// on data without the entry, and a restart then wrote the entry over its own
/// later commits. Once committed in memory it stays so ([`stays_committed`]):
/// its row locks are gone, and a later commit may stand on its rows.
pub struct OwnCommit(Index);

impl OwnCommit {
    pub fn of(index: Index) -> Self {
        OwnCommit(index)
    }

    /// Its transaction committed here in memory: `write` puts that into the
    /// log ([`until_logged`]).
    pub fn log(self, write: impl Fn() -> std::io::Result<()>, lost: impl Fn() -> bool) -> std::io::Result<()> {
        let logged = until_logged(write, lost, |e| {
            log::error!(
                "raft: the group has accepted entry {}, a write of this node, and the log here does not take it: {e}. Make room \
                 on the disk; in {} s this replica halts",
                self.0,
                LOG_WAIT.as_secs()
            );
        });
        match logged {
            Ok(()) => {
                self.landed();
                Ok(())
            }
            Err(e) => Err(self.failed(e)),
        }
    }

    /// Its transaction committed here.
    pub fn landed(self) {
        own_settled(self.0);
        super::certified::own_settled(self.0);
        FAILED.lock().unwrap_or_else(|e| e.into_inner()).remove(&self.0);
        std::mem::forget(self);
    }

    /// Its transaction cannot commit here, for `why`: halts this replica, and
    /// answers what its client is told.
    pub fn failed(self, why: std::io::Error) -> std::io::Error {
        let index = self.0;
        self.give_up(&why.to_string());
        std::mem::forget(self);
        std::io::Error::new(
            why.kind(),
            format!(
                "08007: transaction resolution unknown: the Raft group has accepted this write (entry {index}), and this node could \
                 not commit it: {why}. Every member applies it, this one when it is restarted: do not run it again"
            ),
        )
    }

    fn give_up(&self, why: &str) {
        FAILED.lock().unwrap_or_else(|e| e.into_inner()).insert(self.0);
        halt(format!(
            "the group has accepted entry {}, a write of this node, and its commit here failed ({why}); see that the disk works and \
             has room, then restart this node, which applies the entry",
            self.0
        ));
    }
}

impl Drop for OwnCommit {
    fn drop(&mut self) {
        self.give_up("it was left half way");
    }
}

/// Halts this replica until a restart ([`super::raft_group::Group::halt`]):
/// its data may lack what the group has accepted. Another member leads then;
/// a shard of one member serves nothing until it is restarted.
pub fn halt(why: String) {
    log::error!("raft: this replica halts: {why}");
    if let Some((group, _, _)) = RAFT.get() {
        group.halt(why);
    }
}

/// The latest blocks with DDL steps whose commit came through
/// (`Database::commit_written_transaction`): undone after it, their tables go
/// back first (`Database::block_ddl_abort`).
static DDL_BLOCKS: std::sync::Mutex<std::collections::VecDeque<(u64, TxId)>> =
    std::sync::Mutex::new(std::collections::VecDeque::new());

/// Block `tx` of database `db`, which has DDL steps, committed.
pub fn note_ddl_block(db: u64, tx: TxId) {
    let mut blocks = DDL_BLOCKS.lock().unwrap_or_else(|e| e.into_inner());
    // Asked about by the commit that noted it, a moment later.
    if blocks.len() >= 1024 {
        blocks.pop_front();
    }
    blocks.push_back((db, tx));
}

/// Transactions committed here that are no entry of the group's, whose outcome
/// this node's log did not take: their callers undo them next.
static OWN_ALONE: std::sync::Mutex<std::collections::BTreeSet<(u64, TxId)>> = std::sync::Mutex::new(std::collections::BTreeSet::new());

/// `tx` of database `db` is one of those: its caller, who tells the client that
/// it was rolled back, undoes it as on a server of its own.
pub fn note_own_alone(db: u64, tx: TxId) {
    if RAFT.get().is_some() {
        OWN_ALONE.lock().unwrap_or_else(|e| e.into_inner()).insert((db, tx));
    }
}

/// Whether `tx` of `db`, which its caller is about to undo, stays committed:
/// it has committed here in memory, so the group has it and a step after that
/// failed. Its rows could be read and written over since. Undone, and that
/// recorded, a restart wrote its entry over a later commit that had reached
/// the log. Left, the next outcome logged takes it along, and a restart finds
/// both or applies both.
///
/// The outcome is tried again as [`OwnCommit::log`] does it: what the caller
/// failed on may have been another transaction's. This replica halts if the
/// log does not take it.
pub fn stays_committed(db: &Database, tx: TxId) -> bool {
    let Some((group, _, _)) = RAFT.get() else { return false };
    if OWN_ALONE.lock().unwrap_or_else(|e| e.into_inner()).remove(&(db.id, tx)) {
        return false;
    }
    if !matches!(db.transactions.recorded_outcome(tx), Ok(crate::core::mvcc::TxOutcome::Committed)) {
        return false;
    }
    let why = |e: &str| {
        format!(
            "transaction {tx} of {} was committed by the group and could not be made durable here ({e}); see that the disk works and \
             has room, then restart this node, which applies it from the group's log",
            db.name
        )
    };
    // The tables of such a block are as before it already: it is undone whole.
    if DDL_BLOCKS.lock().unwrap_or_else(|e| e.into_inner()).contains(&(db.id, tx)) {
        halt(why("its schema changes are undone"));
        return false;
    }
    // One this replica halted for, or another leader's entry, whose apply
    // answers with the error that halts it.
    if not_halted(group).is_err() || is_applying(db.id, tx) {
        return true;
    }
    let logged = until_logged(
        || db.transactions.flush_deferred().and_then(|()| db.sync_own_location()),
        || db.transactions.status_wal().is_some_and(|wal| wal.is_poisoned()),
        |e| log::error!("raft: the log here does not take how transaction {tx} of {} ended: {e}. Make room on the disk", db.name),
    );
    match logged {
        Ok(()) => log::warn!("raft: transaction {tx} of {} is committed and durable, though its client was told of an error", db.name),
        Err(e) => halt(why(&e.to_string())),
    }
    true
}

/// `e`, a failed sync of a database's log, as a client of a Raft group is told
/// of it.
pub fn sync_failed(e: std::io::Error) -> std::io::Error {
    if RAFT.get().is_none() {
        return e;
    }
    std::io::Error::new(
        e.kind(),
        format!(
            "{e}. This node is in a Raft group: a write the group has accepted is applied on every member, here after a restart, so \
             look for it before you run it again"
        ),
    )
}

/// The first own entry at or below `index` whose commit failed here.
fn own_failed(index: Index) -> Option<Index> {
    FAILED.lock().unwrap_or_else(|e| e.into_inner()).range(..=index).next().copied()
}

/// Whether every own entry at or below `index` has committed here (leader
/// mode and certified mode both).
pub fn settled_through(index: Index) -> bool {
    UNSETTLED.lock().unwrap().range(..=index).next().is_none() && !super::certified::pending_own(index + 1)
}

/// The catalogue the group was installed with.
pub fn catalog() -> Option<&'static Arc<DatabaseCatalog>> {
    RAFT.get().map(|(_, _, c)| c)
}

/// The leader registers its committing transaction before proposing.
pub fn register_origin(node: u64, database: &str, tx: u64) {
    ORIGINS.insert((node, database.to_string(), tx), None);
}

pub fn unregister_origin(node: u64, database: &str, tx: u64) {
    ORIGINS.remove(&(node, database.to_string(), tx));
}

/// Whether `tx` of database `db` is an apply's (capture skips it).
pub fn is_applying(db: u64, tx: TxId) -> bool {
    APPLYING.contains(&(db, tx))
}

/// `savepoint`, opened inside `block`, is the apply's when `block` is.
pub fn inherit_apply(db: u64, block: TxId, savepoint: TxId) {
    if is_applying(db, block) {
        APPLYING.insert((db, savepoint));
    }
}

/// The statement [`inherit_apply`] marked `savepoint` for is over.
pub fn leave_apply(db: u64, savepoint: TxId) {
    if !APPLYING.is_empty() {
        APPLYING.remove(&(db, savepoint));
    }
}

pub struct ShardMachine {
    catalog: Arc<DatabaseCatalog>,
    node: u64,
    /// Highest index applied, per database, loaded on first use.
    applied: HashMap<String, u64>,
    /// Certified replication's window (docs/certified-replication.md §4),
    /// fed every certified entry in log order, replayed ones included.
    certifier: super::certify::Certifier,
    /// The data directory's root (snapshots are installed under it).
    root: std::path::PathBuf,
    /// The last command index applied.
    last_index: Index,
    /// Certified replication: the window as of recent indexes, for a log
    /// compaction to stand on (every `checkpoint_every` entries).
    checkpoints: std::collections::VecDeque<(Index, Vec<u8>)>,
    checkpoint_every: u64,
    /// The last snapshot installed here, if any: whose copy the data is,
    /// and below which transaction ids its outcomes are that copy's.
    installed: Option<super::raft_snapshot::Installed>,
    /// What [`EARLIER_FILE`] has, as of so many changes of it.
    earlier: Option<(u64, HashMap<String, Earlier>)>,
}

impl ShardMachine {
    /// `log_keep`: the group's `--raft-log-keep` (checkpoints are taken a
    /// quarter of it apart).
    pub fn new(catalog: Arc<DatabaseCatalog>, node: u64, log_keep: u64) -> Result<ShardMachine, String> {
        let root = catalog
            .root_path()
            .ok_or("a raft group needs a catalogue on disk")?;
        let installed = super::raft_snapshot::Installed::load(&root)?;
        Ok(ShardMachine {
            catalog,
            node,
            applied: HashMap::new(),
            certifier: super::certify::Certifier::new(),
            root,
            last_index: 0,
            checkpoints: std::collections::VecDeque::new(),
            checkpoint_every: (log_keep / 4).max(1),
            installed,
            earlier: None,
        })
    }

    /// The machine's point: empty outside certified replication, else the
    /// window.
    fn point_bytes(&self) -> Vec<u8> {
        if super::certified::enabled() { self.certifier.encode() } else { Vec::new() }
    }
}

/// The transaction a write conflict names ("… (transaction 89 got there
/// first)").
fn blocking_transaction(message: &str) -> Option<TxId> {
    let at = message.find("(transaction ")? + "(transaction ".len();
    let digits: String = message[at..].chars().take_while(|c| c.is_ascii_digit()).collect();
    digits.parse().ok()
}

fn run_block<F: std::future::Future>(f: F) -> F::Output {
    tokio::task::block_in_place(|| tokio::runtime::Handle::current().block_on(f))
}

async fn exec(db: &Arc<Database>, sql: &str, tx: Option<TxId>) -> Result<Vec<u8>, String> {
    use crate::core::rql::{executor, lexer_s1::recognize_query_purpose};
    let purpose = recognize_query_purpose(sql).ok_or_else(|| format!("could not parse: {sql}"))?;
    let out = match tx {
        Some(tx) => executor::execute_in_txn(purpose, db.clone(), tx).await,
        None => executor::execute(purpose, db.clone()).await,
    };
    if out.first() == Some(&3) {
        return Err(String::from_utf8_lossy(&out[1..]).to_string());
    }
    Ok(out)
}

/// The highest index applied to `db` (0 for none); makes the table.
async fn applied_of(db: &Arc<Database>) -> Result<u64, String> {
    // IF NOT EXISTS, and read back either way: at a restart the table can be
    // there before `has_table` says so, and a plain CREATE halted the
    // replica on "Table already exists" (`leader-failover`), while taking
    // "made it" for "nothing applied" would apply every entry again.
    // This replica's own, so not sent to its replication peers: under strict
    // replication the statement waited for one, and failed with no answer.
    if !db.has_table(APPLIED_TABLE) {
        let made = format!("CREATE TABLE IF NOT EXISTS {APPLIED_TABLE} (idx BIGINT NOT NULL)");
        crate::replication::Replication::local_only(exec(db, &made, None)).await?;
    }
    let out = exec(db, &format!("SELECT MAX(idx) FROM {APPLIED_TABLE}"), None).await?;
    let rows = crate::core::row::row::vec_into_rows(&out[1..]).map_err(|e| e.to_string())?;
    Ok(rows
        .first()
        .and_then(|r| r.columns.first())
        .and_then(|c| <[u8; 8]>::try_from(c.data.into_slice()).ok())
        .map_or(0, |b| i64::from_le_bytes(b).max(0) as u64))
}

fn column(wo: u32, ty: u8, bytes: &[u8]) -> crate::core::row::row::Column {
    crate::core::row::row::Column {
        schema_id: wo,
        data: crate::memory_pool::MemoryBlock::from_vec(bytes.to_vec()),
        column_type: crate::core::db_type::DbType::from_byte(ty),
    }
}

/// The image as a write, sized by the schema's fields.
fn write_of(schema: &crate::core::row::schema::TableSchema, img: &Image) -> Result<crate::core::row::row::RowWrite, String> {
    let mut cols: smallvec::SmallVec<[crate::core::row::row::ColumnWritePayload; 32]> = smallvec::SmallVec::new();
    for (wo, ty, bytes) in img {
        let field = schema
            .fields
            .iter()
            .find(|f| f.write_order == *wo as u64)
            .ok_or_else(|| format!("{}: no column of write order {wo} (schemas diverged)", schema.name))?;
        cols.push(crate::core::row::row::ColumnWritePayload {
            data: crate::memory_pool::MemoryBlock::from_vec(bytes.clone()),
            write_order: *wo,
            column_type: crate::core::db_type::DbType::from_byte(*ty),
            size: field.size,
        });
    }
    cols.sort_by_key(|c| c.write_order);
    Ok(crate::core::row::row::RowWrite { columns_writing_data: cols })
}

/// The predicate naming the row `img` is, by the table's identifying key.
fn key_predicate(schema: &crate::core::row::schema::TableSchema, img: &Image) -> Result<String, String> {
    // A table with no key: the row by every column, as the leader admitted
    // it (`capture::addressable`). Halting on it, as this did, stopped the
    // whole group at the first UPDATE or DELETE of such a table.
    let key = crate::core::row::identifying_key::identifying_key(schema)
        .or_else(|| crate::core::row::identifying_key::whole_row_key(schema))
        .ok_or_else(|| format!("{} has no key a replica can address its rows by", schema.name))?;
    let cells: Vec<crate::core::row::row::Column> = key
        .fields
        .iter()
        .map(|f| {
            img.iter()
                .find(|(wo, _, _)| *wo as u64 == f.write_order)
                .map(|(wo, ty, b)| column(*wo, *ty, b))
                .ok_or_else(|| format!("{}: the image has no key column {}", schema.name, f.name))
        })
        .collect::<Result<_, _>>()?;
    let refs: Vec<&crate::core::row::row::Column> = cells.iter().collect();
    key.predicate(&refs)
}

/// The privilege `img`, a row of `privileges::ACL_TABLE`, is.
pub(super) fn acl_row(db: &Database, img: &Image) -> Option<crate::core::rql::privileges::AclRow> {
    let relation = db.relation(crate::core::rql::privileges::ACL_TABLE)?;
    let fields = &relation.schema().fields;
    let text = |name: &str| {
        let order = fields.iter().find(|f| !f.is_deleted && f.name == name)?.write_order;
        let (_, _, bytes) = img.iter().find(|(wo, _, _)| *wo as u64 == order)?;
        String::from_utf8(bytes.clone()).ok()
    };
    Some(crate::core::rql::privileges::AclRow {
        relation: text("relation")?,
        grantee: text("grantee")?,
        privilege: text("privilege")?,
        grantor: text("grantor")?,
        grantable: false,
    })
}

/// Before the privilege `img` is written: this member may hold it already,
/// derived when it started, or another owner of the same relation.
async fn make_way(db: &Arc<Database>, img: &Image, tx: TxId) -> Result<(), String> {
    use crate::core::rql::privileges::ACL_TABLE;
    let owned = acl_row(db, img).filter(|row| row.privilege == "OWNER").map(|row| row.relation);
    match owned {
        Some(relation) => {
            let quoted = crate::auth::quote(&relation);
            exec(db, &format!("DELETE FROM {ACL_TABLE} WHERE relation = {quoted} AND privilege = 'OWNER'"), Some(tx)).await?;
            Ok(())
        }
        None => delete(db, ACL_TABLE, img, tx).await,
    }
}

async fn insert(db: &Arc<Database>, table: &str, img: &Image, tx: TxId) -> Result<(), String> {
    if table == crate::core::rql::privileges::ACL_TABLE {
        make_way(db, img, tx).await?;
    }
    match db.relation(table) {
        Some(Relation::Plain(t)) => {
            let w = write_of(&t.schema, img)?;
            t.insert_row_in_txn(w, tx).await.map_err(|e| format!("{table}: {e}"))
        }
        Some(Relation::Partitioned(pt)) => {
            let w = write_of(Relation::Partitioned(pt.clone()).schema(), img)?;
            pt.insert_row_in_txn(w, tx).await.map_err(|e| format!("{table}: {e}"))
        }
        None => Err(format!("{table} does not exist here (schemas diverged)")),
    }
}

async fn delete(db: &Arc<Database>, table: &str, img: &Image, tx: TxId) -> Result<(), String> {
    let relation = db.relation(table).ok_or_else(|| format!("{table} does not exist here (schemas diverged)"))?;
    let schema = relation.schema().clone();
    let filter = key_predicate(&schema, img)?;
    let fetch = crate::core::row::table::Table::<crate::core::storage_providers::backend::DbStorageProvider>::build_full_row_fetch(&schema.fields);
    let n = match relation {
        Relation::Plain(t) => t.delete_rows_in_txn(&filter, fetch, Some(1), tx).await.map_err(|e| format!("{table}: {e}"))?,
        Relation::Partitioned(pt) => crate::core::rql::row_source::write_partitions_as_of(&pt, &filter, tx, None, None, false, |part, vis, _| {
            let (fetch, filter) = (fetch.clone(), filter.clone());
            async move {
                let n = part.delete_rows_as_of(&filter, fetch, Some(1), tx, vis, None).await?;
                Ok((n, Vec::new()))
            }
        })
        .await
        .map_err(|e| format!("{table}: {e}"))?,
    };
    // (A privilege may be one the leader derived for itself: gone is what is
    // wanted.)
    if n != 1 && !(n == 0 && table == crate::core::rql::privileges::ACL_TABLE) {
        return Err(format!("{table}: the row {filter} the leader changed is not here ({n} found): the replica diverged"));
    }
    Ok(())
}

impl ShardMachine {
    /// Whether entry `index` is of a database that this member itself dropped:
    /// a restart meets it again. One that is not here for another reason has
    /// lost rows.
    fn is_of_a_dropped_database(&mut self, index: Index, c: &Command) -> Result<bool, String> {
        let changes = *EARLIER_CHANGES.lock().unwrap();
        if self.earlier.as_ref().is_none_or(|(as_of, _)| *as_of != changes) {
            self.earlier = Some((changes, load_earlier(&self.root)?));
        }
        let known = self.earlier.as_ref().and_then(|(_, known)| known.get(&c.database)).copied();
        // (Here with its drop noted: a crash came between the two.)
        if self.catalog.get(&c.database).is_some() {
            return Ok(known.is_some_and(|k| index <= k.earlier));
        }
        // So it may be with one that is not open, whose files are here: it was
        // not dropped.
        if known.is_none_or(|k| index > k.earlier) && crate::core::database::catalog::has_files(&self.root, &c.database) {
            return Ok(false);
        }
        Ok(match known {
            Some(k) if index <= k.earlier.max(k.dropped) => true,
            // Made since, and not dropped again.
            Some(k) if k.dropped == 0 => false,
            // Dropped by a release before 1.2.10, which noted nothing here, or
            // this entry came while it was dropped.
            _ => c.origin_node == self.node && crate::core::database::catalog::was_dropped(&self.root, &c.database),
        })
    }

    async fn apply_command(&mut self, index: Index, c: Command) -> Result<(), String> {
        note_entry(&c.database, index);
        // Certified: the verdict first, on every node, for every entry
        // (replayed ones too, so the window is the one every node holds).
        let mut foreign_keys: Option<Vec<super::certify::Key>> = None;
        if let Some(cert) = &c.cert {
            let verdict = self.certifier.certify(index, cert);
            log::debug!(
                "certified: entry {index} from {}/{} of {}: {verdict:?} ({} op(s)), snapshot {}, applied here {}, visible {}{}",
                c.origin_node,
                c.origin_tx,
                c.database,
                c.ops.len(),
                cert.snapshot,
                super::certified::applied(),
                super::certified::visible_through(),
                match c.ops.first() {
                    Some(Op::Update { new, .. }) => format!(", new image {:?}", new.iter().map(|(_, _, b)| b.clone()).collect::<Vec<_>>()),
                    _ => String::new(),
                }
            );
            // Ours, and its commit path still waiting: it takes the verdict
            // (and on a pass commits the rows it holds).
            if c.origin_node == self.node && super::certified::claim(&c.database, c.origin_tx, index, &verdict) {
                return Ok(());
            }
            if verdict != super::certify::Verdict::Pass {
                return Ok(());
            }
            foreign_keys = Some(cert.keys.clone());
        }
        // The leader's own, still waiting: its transaction commits the rows.
        if c.cert.is_none()
            && c.origin_node == self.node
            && let Some(mut slot) = ORIGINS.get_mut(&(c.origin_node, c.database.clone(), c.origin_tx))
            && slot.is_none()
        {
            *slot = Some(index);
            UNSETTLED.lock().unwrap().insert(index);
            return Ok(());
        }
        if self.is_of_a_dropped_database(index, &c)? {
            log::debug!("raft apply: entry {index} is of a database {} dropped here", c.database);
            return Ok(());
        }
        let guard = self.catalog.connect(&c.database).ok_or_else(|| format!("database {} does not exist here", c.database))?;
        let db = guard.database().clone();
        let done = match self.applied.get(&c.database) {
            Some(n) => *n,
            None => applied_of(&db).await?,
        };
        log::debug!(
            "raft apply: entry {index} of {} from {}/{} ({} op(s){}), applied through {done}",
            c.database,
            c.origin_node,
            c.origin_tx,
            c.ops.len(),
            if c.ops.iter().any(|op| matches!(op, Op::Ddl { .. })) { ", schema" } else { "" }
        );
        if index <= done {
            self.applied.insert(c.database.clone(), done);
            return Ok(());
        }
        // This node's own entry, met again after a restart (or after its
        // commit path gave up): its rows are here if its transaction
        // committed, and are written now if it did not.
        // After a snapshot's install, transaction ids below the database's
        // horizon are the snapshot source's, and their outcomes are the
        // copy's: one of the source's own entries is in the copy exactly
        // when its transaction committed there; this node's own from before
        // the install are not decided by those outcomes at all.
        let horizon = self.installed.as_ref().and_then(|i| i.horizons.get(&c.database).copied());
        // As recorded on disk: the entry may come long after vacuum let the
        // outcome be forgotten (no quorum, a long backlog, the source still at
        // ids below the horizon), and a forgotten one reads as committed. The
        // entry was then skipped, and its rows were missing here for good. An
        // outcome that cannot be read halts the replica: either guess diverges.
        let committed = || match db.transactions.recorded_outcome(c.origin_tx) {
            Ok(outcome) => Ok(outcome == crate::core::mvcc::TxOutcome::Committed),
            Err(e) => Err(format!("entry {index} of {}: how transaction {} ended could not be read: {e}", c.database, c.origin_tx)),
        };
        if c.origin_node == self.node && horizon.is_none_or(|h| c.origin_tx >= h) && committed()? {
            log::debug!("raft apply: entry {index} is this node's own transaction {}, committed here already", c.origin_tx);
            return Ok(());
        }
        // One prepared in two phases here, whose COMMIT PREPARED proposed it
        // and is not waiting any more, has the entry's rows, or gives way.
        #[cfg(feature = "sharding_2pc")]
        if c.origin_node == self.node && horizon.is_none_or(|h| c.origin_tx >= h) && db.prepared_went_through(c.origin_tx)? {
            log::debug!("raft apply: entry {index} is the prepared transaction {}, committed here", c.origin_tx);
            return Ok(());
        }
        if let Some(i) = &self.installed
            && i.source == c.origin_node
            && i.source != self.node
            && horizon.is_some_and(|h| c.origin_tx < h)
            && committed()?
        {
            log::debug!("raft apply: entry {index} is node {}'s transaction {}, in the snapshot installed here", i.source, c.origin_tx);
            return Ok(());
        }
        // This node's own entries before this one commit first: this entry may
        // build on their rows. And it writes its index into the applied table:
        // that durable and an own commit before it not, a restart would take
        // the own entry for applied. In leader mode only one that lost the
        // lead inside a commit has any.
        let mut waited = 0u32;
        while !settled_through(index.saturating_sub(1)) {
            // One that failed never settles. Waited for, the apply kept the
            // machine locked for good, and a snapshot sent to this member
            // blocked its group on that. Halted, it says so.
            if let Some(own) = own_failed(index.saturating_sub(1)) {
                return Err(format!(
                    "entry {index} of {}: this node's own entry {own} before it was accepted by the group and its commit \
                     failed here; restart this node, which then applies both",
                    c.database
                ));
            }
            tokio::time::sleep(std::time::Duration::from_millis(1)).await;
            waited += 1;
            if waited % 5000 == 0 {
                log::warn!("raft apply: entry {index} still waits for this node's earlier commits");
            }
        }
        if let Some(keys) = &foreign_keys {
            // Local transactions it overlaps can never commit; their rows
            // would block it.
            let tables: Vec<&str> = c
                .ops
                .iter()
                .filter_map(|op| match op {
                    Op::Insert { table, .. } | Op::Delete { table, .. } | Op::Update { table, .. } => Some(table.as_str()),
                    Op::Ddl { .. } => None,
                })
                .collect();
            log::debug!("certified: entry {index} applies here after {waited} ms of waiting for own commits");
            let schema_change = c.ops.iter().any(|op| matches!(op, Op::Ddl { .. }));
            super::certified::doom_conflicting(&db, index, keys, if schema_change { None } else { Some(&tables) });
        }
        // A certified entry passed on every node, so it must apply: a write
        // conflict with a local transaction (one dooming did not find, or
        // one that wrote since) dooms again and retries, rather than halting
        // the replica.
        // Leader mode: the local writers an entry can meet are this node's
        // own transaction whose proposal came back unknown, being rolled
        // back as the entry applies: worth waiting out, briefly; and a
        // session's open block from when this node led, which gives way when
        // it has not ended by itself in a moment ([`block_gives_way`]).
        const ENDS_BY_ITSELF: u32 = 50;
        // The tables the entry drops, and where: a drop is not undone when the
        // rest of the entry fails.
        let dropped: Vec<(usize, String)> = c
            .ops
            .iter()
            .enumerate()
            .filter_map(|(at, op)| match op {
                Op::Ddl { sql } => crate::core::rql::lexer_alter::parse_drop_table(sql).ok().map(|(table, _)| (at, table)),
                _ => None,
            })
            .collect();
        let attempts = if foreign_keys.is_some() { 2000 } else { 500 };
        let mut attempt = 0;
        let (tx, owner) = loop {
            attempt += 1;
            let tx = db.transactions.begin();
            // The apply's lock owner, released when it is done, committed or
            // not: a schema change takes its table's ACCESS EXCLUSIVE lock
            // under it, and without this every read of that table waited for
            // ever.
            let owner = crate::core::mvcc::owner::OwnerRelease::for_root(&db.row_locks, tx);
            APPLYING.insert((db.id, tx));
            // With whom its writes conflicted: not every message names it (a
            // key being written, a row locked only).
            let mut writes = std::pin::pin!(crate::core::rql::conflict_wait::capture(async {
                for (at, op) in c.ops.iter().enumerate() {
                    match op {
                        // Tried again after its drop, or handed out again
                        // after a crash there: the table is gone already.
                        Op::Insert { table, .. } | Op::Delete { table, .. } | Op::Update { table, .. }
                            if dropped.iter().any(|(drop, name)| at < *drop && name == table) && db.relation(table).is_none() => {}
                        Op::Insert { table, row } => insert(&db, table, row, tx).await?,
                        Op::Delete { table, old } => delete(&db, table, old, tx).await?,
                        Op::Update { table, old, new } => {
                            delete(&db, table, old, tx).await?;
                            insert(&db, table, new, tx).await?;
                        }
                        Op::Ddl { sql } => {
                            exec(&db, sql, Some(tx)).await?;
                        }
                    }
                }
                let noted = format!("INSERT INTO {APPLIED_TABLE} (idx) VALUES ({index})");
                crate::replication::Replication::local_only(exec(&db, &noted, Some(tx))).await?;
                // The rows go past the executor, which notes a write of the
                // grants for a statement: they are read again after this one.
                let tables = c.ops.iter().filter_map(|op| match op {
                    Op::Insert { table, .. } | Op::Delete { table, .. } | Op::Update { table, .. } => Some(table.as_str()),
                    Op::Ddl { .. } => None,
                });
                crate::core::rql::privileges::note_applied(&db, tables, tx);
                // The names it wrote to the catalogues, before its commit
                // shows them to this member's statements.
                let mut written: Vec<&'static str> = Vec::new();
                for op in &c.ops {
                    let table = match op {
                        Op::Insert { table, .. } | Op::Update { table, .. } => applied_names::catalogue(table),
                        Op::Ddl { sql } => applied_names::written_by(sql),
                        Op::Delete { .. } => None,
                    };
                    if let Some(table) = table.filter(|t| !written.contains(t)) {
                        written.push(table);
                    }
                }
                if let Err(e) = applied_names::add(&db, &written, tx).await {
                    // (They are read again within two seconds.)
                    log::warn!("The names entry {index} made in \"{}\" could not be read: {e}", db.name);
                }
                // Rows only: no sync of its own. The entry is durable in the
                // Raft log already and the applied index commits with the
                // rows, so a crash before the next sync loses both, and the
                // entry replays. A sync per entry capped the serial apply, and
                // with it every commit, at a few dozen a second.
                //
                // A schema change is different: it makes itself durable as it
                // runs, so its applied index must be too. Unsynced, a crash
                // kept the table and lost the index, the replay ran the
                // CREATE again and the replica halted on "already exists"
                // (`leader-failover`, tools/certified/cluster_test.py).
                db.commit_written_transaction(tx).map_err(|e| e.to_string())?;
                // The outcome record into the log, as the autocommit path
                // writes it (`flush_deferred`): without it the commit lived
                // only in memory, a SIGKILL took it, and every row and applied
                // index of the entry read as aborted at the restart, while a
                // schema change it made had reached the disk on its own.
                db.transactions.flush_deferred().map_err(|e| e.to_string())?;
                if c.ops.iter().any(|op| matches!(op, Op::Ddl { .. })) {
                    db.sync_own_location().map_err(|e| e.to_string())?;
                }
                Ok::<(), String>(())
            }));
            // A schema change waits for its table's lock. A transaction that
            // took it since the look above, and is proposed, waits for this
            // entry in turn: looked for again.
            const LOOK_AGAIN: std::time::Duration = std::time::Duration::from_millis(100);
            let waits_for = foreign_keys.as_ref().filter(|_| c.ops.iter().any(|op| matches!(op, Op::Ddl { .. })));
            let (result, met) = loop {
                tokio::select! {
                    biased;
                    done = writes.as_mut() => break done,
                    _ = tokio::time::sleep(LOOK_AGAIN), if waits_for.is_some() => {
                        if let Some(keys) = waits_for {
                            super::certified::doom_conflicting(&db, index, keys, None);
                        }
                    }
                }
            };
            let Err(e) = result else {
                APPLYING.remove(&(db.id, tx));
                break (tx, owner);
            };
            db.abort_transaction(tx);
            APPLYING.remove(&(db.id, tx));
            owner.release();
            capture::discard(db.id, tx);
            // A passed entry meets only local transactions that cannot commit
            // (their snapshot is older): whichever of them holds a row it
            // writes, as an uncommitted version or a unique value, is the
            // obstacle, and loses.
            let retryable = e.contains("[retryable]")
                || e.contains("could not serialize")
                || e.contains("40001")
                || e.contains("40P01")
                || e.contains("duplicate key")
                || e.contains("being written by another transaction");
            if !retryable || attempt >= attempts {
                return Err(format!("entry {index} of {}: {e}", c.database));
            }
            if attempt % 100 == 1 {
                log::debug!("certified: entry {index} met a local writer ({e}); dooming it and retrying (attempt {attempt})");
            }
            if let Some(blocker) = blocking_transaction(&e).or(met)
                && db.transactions.top_level(blocker) != tx
            {
                if foreign_keys.is_some() {
                    super::certified::doom_transaction(&db, blocker);
                } else if attempt >= ENDS_BY_ITSELF {
                    block_gives_way(&db, self.node, blocker);
                }
            }
            if let Some(keys) = &foreign_keys {
                let tables: Vec<&str> = c
                    .ops
                    .iter()
                    .filter_map(|op| match op {
                        Op::Insert { table, .. } | Op::Delete { table, .. } | Op::Update { table, .. } => Some(table.as_str()),
                        Op::Ddl { .. } => None,
                    })
                    .collect();
                let schema_change = c.ops.iter().any(|op| matches!(op, Op::Ddl { .. }));
                super::certified::doom_conflicting(&db, index, keys, if schema_change { None } else { Some(&tables) });
            }
            tokio::time::sleep(std::time::Duration::from_millis(1)).await;
        };
        let _ = tx;
        owner.release();
        self.applied.insert(c.database.clone(), index);
        log::debug!("certified: entry {index} of {} written", c.database);
        Ok(())
    }
}

impl StateMachine for ShardMachine {
    fn apply(&mut self, index: Index, command: &[u8]) -> Result<(), String> {
        let c = capture::decode(command)?;
        let certified = c.cert.is_some();
        run_block(self.apply_command(index, c))?;
        // Only now, with the entry's rows committed here (or, for this
        // node's own, held back by `visible_through` until its commit): a
        // snapshot noted from here on has seen it.
        if certified {
            super::certified::set_applied(index);
        }
        self.last_index = index;
        if certified && self.checkpoints.back().is_none_or(|(at, _)| index >= at + self.checkpoint_every) {
            self.checkpoints.push_back((index, self.certifier.encode()));
            while self.checkpoints.len() > 8 {
                self.checkpoints.pop_front();
            }
        }
        Ok(())
    }

    fn point(&mut self) -> (Index, Vec<u8>) {
        (self.last_index, self.point_bytes())
    }

    fn checkpoint(&mut self, at_most: Index) -> Option<(Index, Vec<u8>)> {
        if !super::certified::enabled() {
            // No point to keep: any applied index will do.
            let at = self.last_index.min(at_most);
            return (at > 0).then(|| (at, Vec::new()));
        }
        self.checkpoints.iter().rev().find(|(at, _)| *at <= at_most).cloned()
    }

    fn restore(&mut self, meta: &SnapshotMeta, data: &[u8]) -> Result<(), String> {
        // Fetched whole already: recorded for the start that follows,
        // where it replaces the data (`raft_snapshot::finish_install`).
        super::raft_snapshot::record_install(&self.root, meta.index, data)
    }

    fn resume(&mut self, meta: &SnapshotMeta, data: &[u8]) -> Result<(), String> {
        self.last_index = meta.index;
        let point = super::raft_snapshot::SnapData::decode(data)?.map(|d| d.point().to_vec()).unwrap_or_default();
        if super::certified::enabled() {
            if point.is_empty() {
                return Err(format!(
                    "the log begins after index {}, and no certification window was kept there",
                    meta.index
                ));
            }
            self.certifier = super::certify::Certifier::decode(&point)?;
            super::certified::set_applied(meta.index);
            self.checkpoints.push_back((meta.index, point));
        }
        Ok(())
    }
}

#[cfg(test)]
#[path = "raft_apply_tests.rs"]
mod tests;
