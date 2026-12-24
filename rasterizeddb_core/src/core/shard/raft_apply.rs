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
    group.reads().halted().map_or(Ok(()), |why| Err(format!("57P03: this shard replica halted: {why}")))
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

/// Whether this node may take a snapshot at a timestamp (`shard::clock`):
/// it knows which transactions are prepared, which in a Raft group is the
/// leader alone, and in a certified group nobody.
pub fn takes_clock_snapshots() -> bool {
    RAFT.get().is_none_or(|(group, _, _)| !super::certified::enabled() && group.reads().serves())
}

/// Whether this node answers for its shard's writes: alone, a group's
/// leader, or any member of a certified group.
pub fn answers_for_shard() -> bool {
    RAFT.get().is_none_or(|(group, _, _)| super::certified::enabled() || group.reads().serves())
}

/// The applied index in this database counts a log that is gone: read once
/// and removed, and the index begins again at 0. Left by a restore at a
/// backup mark (`backup::marks`) and by a clone split.
pub const RESET_APPLIED_FILE: &str = "rdb_raft_reset_applied";

/// The shard this node becomes, while it is a learner of the shard it
/// copies (`--raft-join` with `--raft-clone`).
static CLONE: std::sync::OnceLock<u32> = std::sync::OnceLock::new();

/// Starts this node as a clone that becomes `shard`; before [`install`].
pub fn set_clone(shard: u32) {
    let _ = CLONE.set(shard);
}

/// The shard this node is to become, if it is a clone not split off yet.
pub fn clone_of_another() -> Option<u32> {
    CLONE.get().copied()
}

/// Has every member of this node's Raft group run `sql`, a `SHARD`
/// statement just run here, at one place in the log. Without it a follower
/// that takes over would not know of a fence, a span or a map, and would
/// take writes to rows that are moving. Nothing without a group, or in a
/// certified one, whose members each answer for themselves.
pub fn replicate_statement(db: &Arc<Database>, sql: &str) -> Result<(), String> {
    if RAFT.get().is_none() || super::certified::enabled() || !answers_for_shard() {
        return Ok(());
    }
    let tx = db.transactions.begin();
    capture::record(db.id, tx, Op::Ddl { sql: sql.to_string() });
    db.transactions.mark_wrote(tx);
    if let Err(e) = db.commit_written_transaction(tx) {
        db.abort_transaction(tx);
        capture::discard(db.id, tx);
        return Err(format!("this ran here, and the other members of the Raft group were not told: {e}; run it again"));
    }
    // Its outcome is in the log (`Database::commit_durable`).
    Ok(())
}

/// `SHARD MEMBER …`: the group's configuration, changed by its leader.
pub async fn change_members(change: impl FnOnce(&mut rasterizeddb_raft::Config, u64) -> Result<bool, String>) -> Result<(), String> {
    let Some((group, node, _)) = RAFT.get() else {
        return Err("55000: this node runs no Raft group (--raft-id)".to_string());
    };
    if super::certified::enabled() {
        return Err("0A000: a certified group's members are those it was started with".to_string());
    }
    let s = group.status();
    if !s.serves {
        return Err(format!(
            "25006: a Raft group's members are changed on its leader ({})",
            s.leader.map_or("unknown".to_string(), |l| l.to_string())
        ));
    }
    let mut next = rasterizeddb_raft::Config { voters: s.voters.into_iter().collect(), learners: s.learners.into_iter().collect() };
    if !change(&mut next, *node)? {
        return Ok(());
    }
    group.change_config(next).await.map(drop).map_err(|e| format!("55000: the Raft group's members were not changed: {e:?}; try again"))
}

/// `SHARD MEMBER PROMOTE`: a learner votes only once it holds the log, or
/// the group could be left with a quorum that does not.
pub async fn promote(id: u64) -> Result<(), String> {
    let behind = group().map(|(g, _)| g.status()).and_then(|s| {
        let matched = s.matched.get(&id).copied()?;
        (s.learners.contains(&id) && (matched == 0 || matched + 1_000 < s.last_index)).then(|| (matched, s.last_index))
    });
    if let Some((matched, last)) = behind {
        return Err(format!("55000: member {id} has {matched} of the log's {last} entries; promote it once it has caught up"));
    }
    change_members(|c, _| {
        if c.voters.contains(&id) {
            return Ok(false);
        }
        if !c.learners.remove(&id) {
            return Err(format!("42704: the group has no member {id}; add it first (SHARD MEMBER ADD)"));
        }
        c.voters.insert(id);
        Ok(true)
    })
    .await
}

/// How long a read waits for its group's read point.
const READ_BARRIER: std::time::Duration = std::time::Duration::from_secs(2);

/// How this replica confirms that it leads before it serves a read
/// (`--raft-reads`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ReadMode {
    /// Not at all: a leader cut off from its group may serve reads that
    /// miss newer commits until check-quorum steps it down.
    Leader = 0,
    /// By its lease, no message sent; without one, as `Quorum`.
    Lease = 1,
    /// By a round to a quorum for every read (ReadIndex).
    Quorum = 2,
}

static READ_MODE: std::sync::atomic::AtomicU8 = std::sync::atomic::AtomicU8::new(ReadMode::Leader as u8);

/// Sets [`ReadMode`]; at start, before [`install`].
pub fn set_read_mode(mode: ReadMode) {
    READ_MODE.store(mode as u8, std::sync::atomic::Ordering::Relaxed);
}

pub fn read_mode() -> ReadMode {
    match READ_MODE.load(std::sync::atomic::Ordering::Relaxed) {
        1 => ReadMode::Lease,
        2 => ReadMode::Quorum,
        _ => ReadMode::Leader,
    }
}

/// Reads served under the lease, and reads that asked a quorum.
pub static LEASE_READS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
pub static QUORUM_READS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// Whether a read may be served here at once, asking nobody: no Raft
/// group, or its leader under a lease (or `--raft-reads leader`). Cheap: a
/// read path that cannot wait asks this, and leaves the statement to one
/// that goes through [`statement_barrier`] when it is `false`.
pub fn read_confirmed() -> bool {
    let Some((group, _, _)) = RAFT.get() else {
        return true;
    };
    let view = group.reads();
    if super::certified::enabled() {
        return view.halted().is_none();
    }
    match read_mode() {
        ReadMode::Leader => view.serves(),
        ReadMode::Lease if view.leased() && view.settled() => {
            LEASE_READS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            true
        }
        _ => false,
    }
}

/// Waits until this replica may serve a linearizable read: under its lease,
/// or with a read point a quorum confirmed (a follower's comes from its
/// leader), applied here.
async fn confirm_read(group: &super::raft_group::Group) -> Result<(), String> {
    use super::raft_group::GroupError;
    let deadline = tokio::time::Instant::now() + READ_BARRIER;
    let late = || "57P03: a read waited too long for its Raft group's read point; retry".to_string();
    let view = group.reads();
    loop {
        if read_mode() == ReadMode::Lease && view.leased() {
            LEASE_READS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            break;
        }
        QUORUM_READS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        match tokio::time::timeout_at(deadline, group.read_index()).await {
            Ok(Ok(_)) => break,
            // A leader just elected serves once its term's first entry has
            // committed, a moment later; one deposed meanwhile asks the
            // next leader.
            Ok(Err(GroupError::NotLeader { .. })) if tokio::time::Instant::now() < deadline => {
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
            Ok(Err(e)) => return Err(format!("57P03: a read could not get a read point from its Raft group: {e:?}")),
            Err(_) => return Err(late()),
        }
    }
    // What a follower may have shown already is shown here too.
    while view.serves() && !view.settled() {
        if tokio::time::Instant::now() >= deadline {
            return Err(late());
        }
        tokio::time::sleep(std::time::Duration::from_micros(200)).await;
    }
    Ok(())
}

/// Before a statement on a session of this replica (B4.1). On the leader:
/// a read waits until this node is known to lead still ([`ReadMode`]). On a
/// follower: a write is refused (25006, with the leader to go to), and a
/// read first waits for a read point from the leader (forwarded ReadIndex)
/// and for this replica to apply through it, so it sees every write
/// committed before it began. Statements that read no table (SET, SHOW,
/// BEGIN, …) pass as they are.
pub async fn statement_barrier(stmt: &str) -> Result<(), String> {
    let Some((group, _, _)) = RAFT.get() else {
        return Ok(());
    };
    // A halted replica's data may lack what the group has accepted: a session
    // opened before that gets nothing of it, either.
    if let Err(why) = not_halted(group) {
        return if harmless(stmt) { Ok(()) } else { Err(why) };
    }
    // Certified multi-primary: every member takes reads and writes.
    if super::certified::enabled() {
        return Ok(());
    }
    if read_confirmed() {
        return Ok(());
    }
    let s = group.status();
    let head = stmt.trim_start().split(|c: char| c.is_whitespace() || c == '(').next().unwrap_or("").to_ascii_uppercase();
    const WRITES: &[&str] = &[
        "INSERT", "UPDATE", "DELETE", "MERGE", "COPY", "CREATE", "ALTER", "DROP", "TRUNCATE", "GRANT", "REVOKE",
        "VACUUM", "REINDEX", "CLUSTER", "REFRESH", "IMPORT", "CALL", "DO", "COMMENT", "LOCK", "NOTIFY", "PREPARE",
    ];
    let writes = WRITES.contains(&head.as_str()) || crate::core::sql_scan::contains_ignore_ascii_case(stmt, b" FOR UPDATE");
    if s.serves && writes {
        // Its commit asks the quorum. A leader just elected may still be
        // applying what the last one committed, though, rows and fences
        // alike: a write reads them first.
        return just_elected(group).await;
    }
    if writes {
        return Err(format!(
            "25006: cannot run {head} on a follower of this shard's Raft group (leader: {}); connect to the leader",
            s.leader.map_or("unknown".to_string(), |l| l.to_string())
        ));
    }
    if !matches!(head.as_str(), "SELECT" | "WITH" | "TABLE" | "VALUES" | "EXECUTE" | "EXPLAIN" | "FETCH") {
        return Ok(());
    }
    confirm_read(group).await
}

/// Waits while this node leads and still applies what earlier leaders
/// committed.
async fn just_elected(group: &super::raft_group::Group) -> Result<(), String> {
    let deadline = tokio::time::Instant::now() + READ_BARRIER;
    while group.reads().serves() && !group.reads().caught_up() {
        if tokio::time::Instant::now() >= deadline {
            return Err("57P03: this shard replica was just elected and still applies its log; retry".to_string());
        }
        tokio::time::sleep(std::time::Duration::from_millis(1)).await;
    }
    Ok(())
}

/// Why a statement of block `tx` does not run, if an entry of another
/// leader's has ended the block ([`block_gives_way`]): the rows it wrote are
/// gone, and it would read without them.
pub fn block_ended(db: &Database, tx: TxId) -> Option<String> {
    super::certified::is_doomed(db.id, db.transactions.top_level(tx)).then(|| super::certified::doom_error().to_string())
}

/// An entry the group has committed met `blocker`, a transaction of a
/// session's: a block left open since this node led. It is rolled back, and
/// its next statement or its COMMIT answers 40001: kept, it would halt this
/// replica over a row that has been written elsewhere. Not one that has
/// proposed its own entry: that waits for its place in the log.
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
/// replica writes its images then, and the client is told `08007`: run
/// again, the write could be there twice.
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
    if capture::holds_any(database.id, members) && !group.reads().caught_up() {
        run_block(just_elected(group)).map_err(std::io::Error::other)?;
        if doomed() {
            return Err(super::certified::doom_error());
        }
    }
    let ops = capture::take_family(database.id, members);
    if ops.is_empty() {
        return Ok(None);
    }
    let clock = if super::clock::active() { super::clock::now() } else { 0 };
    let command = Command { origin_node: *node, origin_tx: tx, database: database.name.clone(), ops, cert: None, clock };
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
                other => format!(
                    "08007: transaction resolution unknown: {OUTCOME_UNKNOWN} ({other:?}); it was rolled back here, and may still \
                     be applied on every member: look for it before you run it again"
                ),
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
/// (`Database::commit_durable`): undone after it, their tables go back first
/// (`Database::block_ddl_abort`).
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

/// In the error of [`propose_commit`] when the entry may still commit.
pub const OUTCOME_UNKNOWN: &str = "the write's replication outcome is unknown";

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

/// After an entry of `ops` is committed here: the leader that made it handed
/// out the ids in it, so this member's counters read their tables again
/// before their next use. One that led before, or had only read a sequence,
/// went on from its own count when it took over.
fn counters_changed(db: &Database, ops: &[Op]) {
    use crate::core::rql::{sequence, sequence_catalog};
    let mut seen: Vec<&str> = Vec::new();
    for op in ops {
        let table = match op {
            Op::Insert { table, .. } | Op::Update { table, .. } | Op::Delete { table, .. } => table.as_str(),
            // A TRUNCATE restarts them.
            Op::Ddl { .. } => sequence_catalog::SEQUENCE_TABLE,
        };
        if seen.contains(&table) {
            continue;
        }
        seen.push(table);
        if table == sequence_catalog::SEQUENCE_TABLE {
            sequence_catalog::changed_elsewhere(db.id);
        } else if let Some(view) = db.schema_view(table) {
            for name in sequence::named_by(&view.schema().defaults) {
                sequence::forget_floor(db.id, &name, table);
                if let Some(crate::core::database::Relation::Partitioned(pt)) = db.relation(table) {
                    pt.serial_written_elsewhere(&name);
                }
            }
        }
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

/// [`exec`] of a schema change as its session's node captured it: a client's
/// own text, read and run in that session's zone and as its front end's
/// (`session_zone::marked`), as a replicated statement is.
async fn exec_marked(db: &Arc<Database>, marked: &str, tx: TxId) -> Result<Vec<u8>, String> {
    let (sql, clock) = crate::core::session_zone::to_run_again(marked);
    let run = exec(db, sql, Some(tx));
    match clock {
        None => run.await,
        Some(clock) => crate::core::statement_clock::scope(clock, run).await,
    }
}

/// The highest index applied to `db` (0 for none); makes the table.
async fn applied_of(db: &Arc<Database>) -> Result<u64, String> {
    // IF NOT EXISTS, and read back either way: at a restart the table can be
    // there before `has_table` says so, and a plain CREATE halted the
    // replica on "Table already exists" (`leader-failover`), while taking
    // "made it" for "nothing applied" would apply every entry again.
    if !db.has_table(APPLIED_TABLE) {
        exec(db, &format!("CREATE TABLE IF NOT EXISTS {APPLIED_TABLE} (idx BIGINT NOT NULL)"), None).await?;
    }
    // Counted here, the indexes of a log that is gone would pass over the
    // new group's first entries.
    if let Some(note) = db.location.as_deref().map(|d| std::path::Path::new(d).join(RESET_APPLIED_FILE))
        && note.exists()
    {
        exec(db, &format!("DELETE FROM {APPLIED_TABLE}"), None).await?;
        std::fs::remove_file(&note).map_err(|e| format!("{}: {e}", note.display()))?;
        return Ok(0);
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

/// Raises this member's counters of the serial columns of `table` to the ids
/// in `img`, which the leader took. The rows are then written as one's own
/// are, and what the table records of its counters covers them: a member that
/// took over after they were deleted gave the same ids out again.
fn count_ids(db: &Database, table: &str, img: &Image) {
    use crate::core::rql::{column_default, sequence};
    let Some(view) = db.schema_view(table) else { return };
    let schema = view.schema();
    for default in schema.defaults.iter().filter(|d| !d.is_deleted) {
        let Some(name) = column_default::expression_for(&default.column, &schema.defaults).and_then(sequence::parse_nextval) else {
            continue;
        };
        // (One with a row of its own says there how far it got.)
        if sequence::explicit(db.id, &name).is_some() {
            continue;
        }
        let id = schema
            .fields
            .iter()
            .find(|f| !f.is_deleted && f.name.eq_ignore_ascii_case(&default.column))
            .and_then(|f| img.iter().find(|(order, _, _)| u64::from(*order) == f.write_order).map(|(_, _, cell)| (cell, f)))
            .and_then(|(cell, f)| sequence::value_in(cell, &f.db_type))
            .and_then(sequence::count_of);
        if let Some(id) = id {
            sequence::seed(db.id, &name, id);
        }
    }
}

async fn insert(db: &Arc<Database>, table: &str, img: &Image, tx: TxId) -> Result<(), String> {
    match db.relation(table) {
        Some(Relation::Plain(t)) => {
            let w = write_of(&t.schema, img)?;
            // A vault takes rows from its own statements only. This one was:
            // it ran on the leader.
            crate::core::ledger_hooks::as_vault_write(t.insert_row_in_txn(w, tx)).await.map_err(|e| format!("{table}: {e}"))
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
    if n != 1 {
        return Err(format!("{table}: the row {filter} the leader changed is not here ({n} found): the replica diverged"));
    }
    Ok(())
}

impl ShardMachine {
    /// Leaves the source's group at its Split entry `index`: the data made
    /// durable, the split recorded, and the process started again as the
    /// first member of a group of its own (`raft_snapshot::finish_detach`).
    /// Met again after a crash before the record, the entry does the same.
    fn detach(&self, index: Index, split: super::ownership::Split) -> ! {
        let members = RAFT.get().map(|(g, node, _)| {
            let s = g.status();
            s.voters.into_iter().chain(s.learners).filter(|id| id != node).collect::<Vec<_>>()
        });
        let done = super::raft_snapshot::make_durable(&self.catalog)
            .and_then(|()| super::raft_snapshot::record_detach(&self.root, &self.catalog, index, &split, &members.unwrap_or_default()));
        match done {
            Ok(()) => log::warn!("split off at entry {index} as shard {}: restarting as a group of its own", split.to),
            // Nothing recorded: the start that follows takes the entry again.
            Err(e) => {
                log::error!("the split at entry {index} could not be recorded: {e}; restarting to try again");
                std::thread::sleep(std::time::Duration::from_secs(5));
            }
        }
        super::raft_snapshot::restart()
    }

    async fn apply_command(&mut self, index: Index, c: Command) -> Result<(), String> {
        if c.clock != 0 {
            super::clock::observe(c.clock);
        }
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
        // The Split entry of the shard this node becomes: it has applied all
        // the source had, and leaves the group here.
        if let (Some(me), [Op::Ddl { sql }]) = (clone_of_another(), c.ops.as_slice())
            && let Some(split) = crate::core::introspect::split_statement(sql)
            && split.to == me
        {
            self.detach(index, split);
        }
        // This node's own entry, met again after a restart (or after its
        // commit path gave up): its rows are here if its transaction
        // committed, and are written now if it did not.
        // After a snapshot's install, transaction ids below the database's
        // horizon are the snapshot source's, and their outcomes are the
        // copy's: one of the source's own entries is in the copy exactly
        // when its transaction committed there; this node's own from before
        // the install, whose ids are all below the horizon, are not decided by
        // those outcomes at all.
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
        if let Some(i) = &self.installed
            && i.source != self.node
            && i.copy_decides(c.origin_node, &c.database, c.origin_tx)
            && committed()?
        {
            log::debug!("raft apply: entry {index} is node {}'s transaction {}, in the snapshot installed here", i.source, c.origin_tx);
            return Ok(());
        }
        // The entry of a transaction prepared here, whose COMMIT PREPARED
        // proposed it and is not waiting any more: its rows are written from
        // the entry, and it holds them.
        #[cfg(feature = "sharding_2pc")]
        if c.origin_node == self.node && horizon.is_none_or(|h| c.origin_tx >= h) {
            db.prepared_went_through(c.origin_tx);
        }
        // A schema change the group has made takes its tables from any
        // transaction prepared here.
        #[cfg(feature = "sharding_2pc")]
        if c.ops.iter().any(|op| matches!(op, Op::Ddl { sql } if !crate::core::introspect::is_shard_statement(sql))) {
            db.prepared_yield_tables();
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
            super::certified::doom_conflicting(&db, keys, if schema_change { None } else { Some(&tables) });
        }
        // A certified entry passed on every node, so it must apply: a write
        // conflict with a local transaction (one dooming did not find, or
        // one that wrote since) dooms again and retries, rather than halting
        // the replica.
        // Leader mode: the local writers an entry can meet are this node's
        // own transaction whose proposal came back unknown, being rolled
        // back as the entry applies: worth waiting out, briefly; and one
        // prepared here before another node led, which nothing may ever
        // end: it gives way (`Database::prepared_gives_way`), as does a
        // session's open block that has not ended by itself in a moment
        // ([`block_gives_way`]).
        const ENDS_BY_ITSELF: u32 = 50;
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
            let (result, met) = crate::core::rql::conflict_wait::capture(super::ownership::as_replica(async {
                for op in &c.ops {
                    match op {
                        Op::Insert { table, row } => {
                            if c.cert.is_none() {
                                count_ids(&db, table, row);
                            }
                            insert(&db, table, row, tx).await?
                        }
                        Op::Delete { table, old } => delete(&db, table, old, tx).await?,
                        Op::Update { table, old, new } => {
                            delete(&db, table, old, tx).await?;
                            insert(&db, table, new, tx).await?;
                        }
                        Op::Ddl { sql } if crate::core::introspect::is_shard_statement(sql) => {
                            crate::core::introspect::replay_shard_statement(&db, sql).await?;
                        }
                        Op::Ddl { sql } => {
                            exec_marked(&db, sql, tx).await?;
                        }
                    }
                }
                exec(&db, &format!("INSERT INTO {APPLIED_TABLE} (idx) VALUES ({index})"), Some(tx)).await?;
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
                applied_names::add(&db, &written, tx).await?;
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
            }))
            .await;
            let Err(e) = result else {
                APPLYING.remove(&(db.id, tx));
                if c.cert.is_none() {
                    counters_changed(&db, &c.ops);
                }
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
            if let Some(blocker) = blocking_transaction(&e).or(met.blocker)
                && db.transactions.top_level(blocker) != tx
            {
                if foreign_keys.is_some() {
                    super::certified::doom_transaction(&db, blocker);
                } else {
                    #[cfg(feature = "sharding_2pc")]
                    let prepared = db.prepared_gives_way(blocker);
                    #[cfg(not(feature = "sharding_2pc"))]
                    let prepared = false;
                    if !prepared && attempt >= ENDS_BY_ITSELF {
                        block_gives_way(&db, self.node, blocker);
                    }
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
                super::certified::doom_conflicting(&db, keys, if schema_change { None } else { Some(&tables) });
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
        super::raft_snapshot::record_install(&self.root, meta.index, data, &super::raft_snapshot::issued(&self.catalog))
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
mod marked_tests {
    use super::*;
    use crate::core::session_zone::{self, SessionZone};

    /// A client's own text is read here as in the session that ran it: a
    /// front end's, in its zone, or neither.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_captured_statement_is_read_as_where_it_ran() {
        let db = crate::replication::test_support::in_memory_database().await;
        exec(&db, "CREATE TABLE t (id INTEGER, note VARCHAR, d DATE)", None).await.unwrap();
        exec(&db, "INSERT INTO t (id, note, d) VALUES (1, 'x', '2024-01-02')", None).await.unwrap();
        let sql = "UPDATE t SET note = coalesce(d, '') WHERE id = 1";
        let sofia = session_zone::parse("Europe/Sofia").unwrap().0;
        for (front_end, zone) in [(true, SessionZone::Utc), (true, sofia), (false, SessionZone::Utc), (false, sofia)] {
            let sent = crate::core::statement_clock::session(
                front_end,
                session_zone::connection(async {
                    session_zone::set_session(zone);
                    session_zone::marked(sql).into_owned()
                }),
            )
            .await;
            let tx = db.transactions.begin();
            let ran = exec_marked(&db, &sent, tx).await;
            assert_eq!(ran.is_ok(), front_end, "{sent}: {ran:?}");
            db.abort_transaction(tx);
        }
    }
}

#[cfg(all(test, feature = "sharding_2pc"))]
#[path = "raft_apply_tests.rs"]
mod tests;
