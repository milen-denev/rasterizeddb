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

use super::alike::Alike;
use super::capture::{self, Command, Image, Op};
use super::raft_group::StateMachine;
use crate::core::database::Database;
use crate::core::database::catalog::DatabaseCatalog;
use crate::core::database::relation::Relation;
use crate::core::mvcc::TxId;
use crate::core::row::identifying_key::{RowAsWritten, identifying_key};
use crate::core::row::schema::SchemaField;
use crate::core::rql::{applied_names, nullable};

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
    crate::core::rql::sequence::others_count();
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
        // One just elected may still be applying what earlier leaders
        // committed: rows, and how far they counted.
        ReadMode::Leader => view.serves() && view.caught_up(),
        ReadMode::Lease if view.leased() && view.settled() => {
            LEASE_READS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            true
        }
        _ => false,
    }
}

/// Whether `nextval` and `setval` run here: not on a follower, nor on a
/// leader that has yet to apply how far the last one counted.
pub fn hands_out_values() -> Result<(), String> {
    let Some((group, _, _)) = RAFT.get() else {
        return Ok(());
    };
    let view = group.reads();
    if super::certified::enabled() || (view.serves() && view.caught_up()) {
        return Ok(());
    }
    if view.serves() {
        return Err("57P03: this shard replica was just elected and still applies its log; retry".to_string());
    }
    Err("25006: cannot advance a sequence on a follower of this shard's Raft group; connect to the leader".to_string())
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

/// Whether this node is a replica of a Raft group, whose statements go
/// through [`statement_barrier`].
pub fn replicated() -> bool {
    RAFT.get().is_some()
}

/// What a statement asks of a replica.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Asks {
    /// To write. Only a leader does.
    Write,
    /// The rows as they are, locked: a leader's too, which must lead still.
    Lock,
    /// The rows as they are.
    Read,
    /// Nothing of the tables (SET, SHOW, BEGIN, …).
    Nothing,
}

/// What `stmt` asks for, by its first word: past the comments and the
/// parentheses it opens with, which hid a `/* note */ SELECT` and a
/// `(SELECT …) UNION …` from the check. The word is given too.
fn asks(stmt: &str) -> (String, Asks) {
    use crate::core::sql_scan::{after_leading_comments, contains_ignore_ascii_case};
    const WRITES: &[&str] = &[
        "INSERT", "UPDATE", "DELETE", "MERGE", "CREATE", "ALTER", "DROP", "TRUNCATE", "GRANT", "REVOKE", "VACUUM",
        "REINDEX", "CLUSTER", "REFRESH", "IMPORT", "CALL", "DO", "COMMENT", "LOCK", "NOTIFY", "PREPARE",
    ];
    const READS: &[&str] = &["SELECT", "WITH", "TABLE", "VALUES", "EXECUTE", "EXPLAIN", "FETCH", "DECLARE"];
    let mut text = after_leading_comments(stmt);
    while let Some(inside) = text.strip_prefix('(') {
        text = after_leading_comments(inside);
    }
    let end = text.bytes().position(|b| !b.is_ascii_alphabetic()).unwrap_or(text.len());
    let head = text[..end].to_ascii_uppercase();
    let asked = if head == "COPY" {
        // `COPY (query) TO` and `COPY t TO` read; `COPY t FROM` writes.
        let rest = after_leading_comments(&text[end..]);
        let way = rest.split_whitespace().find(|w| w.eq_ignore_ascii_case("TO") || w.eq_ignore_ascii_case("FROM"));
        if rest.starts_with('(') || way.is_some_and(|w| w.eq_ignore_ascii_case("TO")) { Asks::Read } else { Asks::Write }
    } else if WRITES.contains(&head.as_str()) {
        Asks::Write
    } else if !READS.contains(&head.as_str()) {
        Asks::Nothing
    } else if let Some(verb) = write_within(text, &head) {
        return (verb.to_string(), Asks::Write);
    } else if [" FOR UPDATE", " FOR NO KEY UPDATE", " FOR SHARE", " FOR KEY SHARE"]
        .iter()
        .any(|lock| contains_ignore_ascii_case(stmt, lock.as_bytes()))
    {
        Asks::Lock
    } else {
        Asks::Read
    };
    (head, asked)
}

/// The write that `text`, whose first word `head` is a read's, runs all the
/// same: one of a `WITH`, or after it, and one that `EXPLAIN ANALYZE` runs.
/// Told apart here, a follower refuses it by its name; taken for a read, it
/// waited for the leader's read point, ran, and failed at its commit.
fn write_within(text: &str, head: &str) -> Option<&'static str> {
    use crate::core::sql_scan::{after_leading_comments, contains_ignore_ascii_case, starts_with_keyword};
    const VERBS: [&str; 4] = ["INSERT", "UPDATE", "DELETE", "MERGE"];
    if !matches!(head, "WITH" | "EXPLAIN") || !VERBS.iter().any(|v| contains_ignore_ascii_case(text, v.as_bytes())) {
        return None;
    }
    let verb = |text: &str| {
        let text = after_leading_comments(text.trim_start_matches(|c: char| c == '(' || c.is_whitespace()));
        VERBS.into_iter().find(|v| starts_with_keyword(text, v))
    };
    let explained;
    let mut text = text;
    if head == "EXPLAIN" {
        // (Without ANALYZE nothing is run.)
        explained = crate::pgwire::explain::parse_explain(text)?.ok().filter(|e| e.analyze)?.statement;
        text = after_leading_comments(&explained);
        if let Some(verb) = verb(text) {
            return Some(verb);
        }
    }
    let (defs, rest) = crate::core::rql::cte::split_with(text).ok()??;
    // A part may be a write after a `WITH` of its own, whose parts only read.
    let part = |body: &str| {
        let body = after_leading_comments(body);
        verb(body).or_else(|| verb(&crate::core::rql::cte::split_with(body).ok()??.1))
    };
    defs.iter().find_map(|d| part(&d.body)).or_else(|| verb(&rest))
}

/// Whether `COMMIT PREPARED` may run here: on the leader, once it has
/// applied what earlier leaders committed. Before that an entry may still
/// come that the prepared transaction is in the way of
/// ([`past_prepared`]), and the two would wait for each other.
pub async fn may_commit_prepared() -> Result<(), String> {
    let Some((group, _, _)) = RAFT.get() else {
        return Ok(());
    };
    if super::certified::enabled() {
        return Ok(());
    }
    just_elected(group).await?;
    if group.reads().caught_up() {
        return Ok(());
    }
    Err(format!(
        "25006: cannot run COMMIT PREPARED on a follower of this shard's Raft group (leader: {}); it stays prepared here",
        group.status().leader.map_or("unknown".to_string(), |l| l.to_string())
    ))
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
    let (head, asked) = asks(stmt);
    if s.serves && asked == Asks::Write {
        // Its commit asks the quorum. A leader just elected may still be
        // applying what the last one committed, though, rows and fences
        // alike: a write reads them first.
        return just_elected(group).await;
    }
    if asked == Asks::Write || (asked == Asks::Lock && !s.serves) {
        return Err(format!(
            "25006: cannot run {head} on a follower of this shard's Raft group (leader: {}); connect to the leader",
            s.leader.map_or("unknown".to_string(), |l| l.to_string())
        ));
    }
    if asked == Asks::Nothing {
        return Ok(());
    }
    confirm_read(group).await
}

/// How long [`just_elected`] and `log_settled` wait for an apply that does
/// not move. What it is at may wait for a lock of the very transaction that
/// waits here.
#[cfg(not(test))]
const APPLY_STALL: std::time::Duration = std::time::Duration::from_secs(60);
#[cfg(test)]
const APPLY_STALL: std::time::Duration = std::time::Duration::from_secs(3);

/// Waits while this node leads and still applies what earlier leaders
/// committed, for as long as that takes. A member that restarts with a long
/// log leads, and takes sessions, well before it is through.
async fn just_elected(group: &super::raft_group::Group) -> Result<(), String> {
    let view = group.reads();
    while_applying(|| group.status().applied, || !view.serves() || view.caught_up()).await
}

/// Waits until `through` says so, for as long as `applied` moves.
async fn while_applying(applied: impl Fn() -> Index, through: impl Fn() -> bool) -> Result<(), String> {
    if through() {
        return Ok(());
    }
    let mut at = applied();
    let mut moved = tokio::time::Instant::now();
    while !through() {
        let now = applied();
        if now != at {
            at = now;
            moved = tokio::time::Instant::now();
        } else if moved.elapsed() >= APPLY_STALL {
            return Err(format!(
                "57P03: this shard replica was just elected and still applies its log, which has stood at entry {at} for {} s; \
                 nothing was committed; retry",
                APPLY_STALL.as_secs()
            ));
        }
        tokio::time::sleep(std::time::Duration::from_millis(1)).await;
    }
    Ok(())
}

/// Before anything of the commit of `tx`: the wait of [`propose_commit`],
/// which may be long, while the commit holds nothing yet.
pub fn before_commit(database: &Database, tx: TxId) -> std::io::Result<()> {
    let Some((group, _, _)) = RAFT.get() else { return Ok(()) };
    if super::certified::enabled() || group.reads().caught_up() {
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

/// Why a statement of block `tx` does not run, if an entry of another
/// leader's has ended the block ([`block_gives_way`]): the rows it wrote are
/// gone, and it would read without them.
pub fn block_ended(db: &Database, tx: TxId) -> Option<String> {
    super::certified::is_doomed(db.id, db.transactions.top_level(tx)).then(|| super::certified::doom_error().to_string())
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
        clock: 0,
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
    let repeats = crate::core::rql::sequence_catalog::drew_before_others(database.id, root);
    let ops = capture::take_family(database.id, members);
    if ops.is_empty() {
        return Ok(None);
    }
    if repeats {
        return Err(std::io::Error::other(crate::core::rql::sequence_catalog::IDS_REPEAT));
    }
    let ops = capture::without_dropped_rows(ops);
    let clock = if super::clock::active() { super::clock::now() } else { 0 };
    let command = Command { origin_node: *node, origin_tx: tx, database: database.name.clone(), ops, cert: None, clock };
    register_origin(*node, &database.name, tx);
    // (As recorded: aborted during the wait above, it may be forgotten by now.)
    let aborted = || matches!(database.transactions.recorded_outcome(root), Ok(crate::core::mvcc::TxOutcome::Aborted) | Err(_));
    if doomed() || aborted() {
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
    crate::core::rql::serial_records::proposed(index);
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

pub struct ShardMachine {
    catalog: Arc<DatabaseCatalog>,
    node: u64,
    /// Highest index applied, per database, loaded on first use.
    applied: HashMap<String, u64>,
    /// The databases an entry was applied to since the server started.
    past_first: std::collections::HashSet<String>,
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
            past_first: Default::default(),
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

/// How long an entry waits for a lock before it asks who holds it, and then
/// again.
#[cfg(feature = "sharding_2pc")]
const ASK_WHO: std::time::Duration = std::time::Duration::from_millis(100);

/// Runs `work`, an entry's writes under `tx`. Where it waits for a prepared
/// transaction of this member, prepared while it led, that one is rolled
/// back (`Database::prepared_gives_way`): its decision goes to the leader of
/// now, which does not know it, so an `ALTER TABLE` waited here for ever,
/// and every entry behind it.
#[cfg(feature = "sharding_2pc")]
pub(crate) async fn past_prepared<F: std::future::Future>(db: &Arc<Database>, tx: TxId, work: F) -> F::Output {
    let mut work = std::pin::pin!(work);
    let mut ask = tokio::time::interval_at(tokio::time::Instant::now() + ASK_WHO, ASK_WHO);
    ask.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        tokio::select! {
            biased;
            done = &mut work => return done,
            _ = ask.tick() => {
                let ahead = waited_for(db, tx);
                if !ahead.is_empty() {
                    overtake(db, |prepared| ahead.contains(&prepared));
                }
            }
        }
    }
}

#[cfg(not(feature = "sharding_2pc"))]
pub(crate) async fn past_prepared<F: std::future::Future>(_db: &Arc<Database>, _tx: TxId, work: F) -> F::Output {
    work.await
}

/// Every transaction `tx` waits for, through others too.
#[cfg(feature = "sharding_2pc")]
fn waited_for(db: &Database, tx: TxId) -> std::collections::HashSet<TxId> {
    let mut found = std::collections::HashSet::new();
    let mut next = vec![db.row_locks.owner_of(tx)];
    while let Some(waiter) = next.pop() {
        let mut ahead: Vec<TxId> = db.row_locks.waiting_on(waiter).to_vec();
        if let Some(owner) = crate::core::mvcc::owner::LockOwner::block(waiter) {
            ahead.extend(db.row_locks.table_locks().blockers(owner).iter().map(|o| o.id()));
        }
        next.extend(ahead.into_iter().filter(|t| *t != tx && found.insert(*t)));
    }
    found
}

/// Whether a session of this node waits for its entry `index`, which it then
/// commits itself. A certified entry's waits elsewhere (`certified::claim`).
fn claimed_by_its_session(index: Index, c: &Command) -> bool {
    if c.cert.is_none()
        && let Some(mut slot) = ORIGINS.get_mut(&(c.origin_node, c.database.clone(), c.origin_tx))
        && slot.is_none()
    {
        *slot = Some(index);
        UNSETTLED.lock().unwrap().insert(index);
        return true;
    }
    false
}

/// Rolls back the prepared transactions that `in_the_way` says, and answers
/// whether one was. One a session is ending just now is left to it.
#[cfg(feature = "sharding_2pc")]
fn overtake(db: &Database, in_the_way: impl Fn(TxId) -> bool) -> bool {
    let running = |tx: TxId| db.transactions.outcome(tx) == crate::core::mvcc::TxOutcome::InProgress;
    let mut ended = false;
    for tx in db.prepared().unwrap_or_default().into_values().filter(|tx| running(*tx) && in_the_way(*tx)) {
        db.prepared_gives_way(tx);
        ended |= !running(tx);
    }
    ended
}

/// Rolls back the prepared transactions that hold what an entry could not
/// write: `blocker`, whom it met, or else those with a lock on a table of
/// `ops`. Whether there was one.
#[cfg(feature = "sharding_2pc")]
fn overtake_for(db: &Database, ops: &[Op], blocker: Option<TxId>) -> bool {
    if let Some(blocker) = blocker {
        let root = db.transactions.top_level(blocker);
        if overtake(db, |tx| tx == root) {
            return true;
        }
    }
    let tables: Vec<String> = ops
        .iter()
        .filter_map(|op| match op {
            Op::Insert { table, .. } | Op::Delete { table, .. } | Op::Update { table, .. } | Op::DeleteRows { table, .. } => {
                Some(crate::core::mvcc::fold_lock_name(table).to_string())
            }
            Op::Ddl { .. } => None,
        })
        .collect();
    let holds = |tx: TxId| {
        crate::core::mvcc::owner::LockOwner::block(tx)
            .is_some_and(|owner| db.row_locks.table_locks().tables_of(owner).iter().any(|(name, _)| tables.contains(name)))
    };
    !tables.is_empty() && overtake(db, holds)
}

pub(crate) async fn exec(db: &Arc<Database>, sql: &str, tx: Option<TxId>) -> Result<Vec<u8>, String> {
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

/// Runs a schema change of the log by the clock and in the zone of the
/// session that made it (`entry_text`).
///
/// What the change replaces is kept aside, as a leader's block keeps it, so
/// that an entry that fails further on, or is cut short by a crash, is applied
/// again to the tables it found. `alone`: the entry does no more than this.
///
/// A change that nothing keeps aside (a `DROP`) is made at once. `again`: the
/// server has applied no entry since it started, and so may have stopped
/// between such a change and the entry's end; the change is there then.
/// `ours`: this node was the leader, which made it before it was an entry.
async fn as_it_was_given(db: &Arc<Database>, sql: &str, tx: TxId, alone: bool, again: bool, ours: bool) -> Result<Vec<u8>, String> {
    use crate::core::mvcc::owner;
    super::entry_text::as_marked(sql, |sql| async move {
        let aside = async {
            match alone {
                true => Box::pin(db.block_ddl_prepare_alone(tx, sql)).await,
                false => Box::pin(db.block_ddl_prepare(tx, sql)).await,
            }
        };
        let kept = owner::under(&db.transactions, tx, owner::OwnerKind::Block, aside).await?;
        match exec(db, sql, Some(tx)).await {
            Err(e)
                if again
                    && (ours || !kept)
                    && (was_made(sql, &e) || crate::core::database::block_ddl::stands_converted(db, sql).is_some()) =>
            {
                log::info!("raft apply: made before the server stopped: {sql} ({e})");
                Ok(vec![0])
            }
            done => done,
        }
    })
    .await
}

/// Whether `error` says of `sql`, a schema change, that it is made already.
fn was_made(sql: &str, error: &str) -> bool {
    use crate::core::sql_scan::{after_leading_comments, starts_with_keyword};
    let sql = after_leading_comments(sql).trim_start();
    let says = |words: &str| error.to_ascii_lowercase().contains(words);
    let alters = starts_with_keyword(sql, "ALTER");
    let has = |word: &str| crate::core::rql::join::find_keyword(sql, word, 0).is_some();
    if starts_with_keyword(sql, "DROP") || alters && has("RENAME") {
        return says("does not exist");
    }
    // (Not of the table itself, which a change of it that was made leaves.)
    if alters && has("DROP") && (says("column ") || says("constraint ")) && says("does not exist") {
        return true;
    }
    (starts_with_keyword(sql, "CREATE") || alters) && (says("already exists") || says("multiple primary keys"))
}

/// Makes the names `ops` wrote to the catalogues known here, as `tx`, which
/// applies them, sees them; and that they say who may do what: the rows go
/// past the executor, which notes it for a statement.
async fn know_names(db: &Arc<Database>, ops: &[Op], tx: TxId) -> Result<(), String> {
    let mut written: Vec<&'static str> = Vec::new();
    for op in ops {
        let table = match op {
            Op::Insert { table, .. } | Op::Update { table, .. } => applied_names::catalogue(table),
            Op::Ddl { sql } => applied_names::written_by(sql),
            Op::Delete { .. } | Op::DeleteRows { .. } => None,
        };
        if let Some(table) = table.filter(|t| !written.contains(t)) {
            written.push(table);
        }
    }
    applied_names::add(db, &written, tx).await?;
    let tables = ops.iter().filter_map(|op| match op {
        Op::Insert { table, .. } | Op::Update { table, .. } | Op::Delete { table, .. } | Op::DeleteRows { table, .. } => {
            Some(table.as_str())
        }
        Op::Ddl { .. } => None,
    });
    applied_names::note_rights(db, tables, tx);
    Ok(())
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

/// Writes that `tx` applies the entry `index`. As a row, like the entry's
/// own: a statement reads the catalogues it may need, and waited for ever for
/// the lock of the entry that had just made one (`CREATE TABLE
/// __rdb_functions`).
async fn note_applied(db: &Arc<Database>, index: Index, tx: TxId) -> Result<(), String> {
    let view = db.schema_view(APPLIED_TABLE).ok_or_else(|| format!("{APPLIED_TABLE} does not exist here"))?;
    let of = view.schema().fields.iter().find(|f| !f.is_deleted && f.name == "idx").map(|f| f.write_order);
    drop(view);
    let of = of.ok_or_else(|| format!("{APPLIED_TABLE} has no column idx"))?;
    let value = (index as i64).to_le_bytes().to_vec();
    insert(db, APPLIED_TABLE, &vec![(of as u32, crate::core::db_type::DbType::I64.to_byte(), value)], tx).await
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

/// What finds the row `img` is: a predicate, and where that may find others
/// too, the row itself, to tell it from them.
fn row_named(schema: &crate::core::row::schema::TableSchema, img: &Image) -> Result<(String, Option<RowAsWritten>), String> {
    let cell = |wo: u64| img.iter().find(|(o, _, _)| u64::from(*o) == wo).map(|(_, _, bytes)| bytes.as_slice());
    // A NULL in a key names no row, and the condition is asked of the stored
    // values, where a NULL is an empty one.
    let null = |f: &SchemaField| nullable::flag_field(&f.name, &schema.fields).and_then(|flag| cell(flag.write_order)).is_some_and(nullable::flag_is_set);
    if let Some(key) = identifying_key(schema)
        && !key.fields.iter().any(null)
    {
        let mut filter = key_predicate(schema, &key, img)?;
        // (`id = 0` finds a row whose `id` is NULL too; a statement's
        // condition has this from `predicate_rewrite`.)
        for flag in key.fields.iter().filter_map(|f| nullable::flag_field(&f.name, &schema.fields)) {
            filter = format!("{} = 0 AND {filter}", flag.name);
        }
        return Ok((filter, None));
    }
    let whole = RowAsWritten::of(schema, cell)?;
    let narrowed = whole.narrowed_by(schema).map(|key| key_predicate(schema, &key, img)).transpose()?;
    Ok((narrowed.unwrap_or_default(), Some(whole)))
}

/// The predicate of `key` with the values `img` has.
fn key_predicate(
    schema: &crate::core::row::schema::TableSchema,
    key: &crate::core::row::identifying_key::IdentifyingKey,
    img: &Image,
) -> Result<String, String> {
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

pub(super) async fn insert(db: &Arc<Database>, table: &str, img: &Image, tx: TxId) -> Result<(), String> {
    if table == crate::core::rql::privileges::ACL_TABLE {
        make_way(db, img, tx).await?;
    }
    match db.relation(table) {
        Some(Relation::Plain(t)) => {
            let w = write_of(&t.schema, img)?;
            crate::core::rql::sequence_catalog::row_arrived(db.id, &t.schema, &w);
            // A vault takes rows from its own statements only. This one was:
            // it ran on the leader.
            crate::core::ledger_hooks::as_vault_write(t.insert_row_in_txn(w, tx)).await.map_err(|e| format!("{table}: {e}"))
        }
        Some(Relation::Partitioned(pt)) => {
            let w = write_of(Relation::Partitioned(pt.clone()).schema(), img)?;
            crate::core::rql::sequence_catalog::row_arrived(db.id, &pt.shell().schema, &w);
            pt.see_serials().map_err(|e| format!("{table}: {e}"))?;
            pt.insert_row_in_txn(w, tx).await.map_err(|e| format!("{table}: {e}"))
        }
        None => Err(format!("{table} does not exist here (schemas diverged)")),
    }
}

async fn delete(db: &Arc<Database>, table: &str, img: &Image, tx: TxId) -> Result<(), String> {
    let relation = db.relation(table).ok_or_else(|| format!("{table} does not exist here (schemas diverged)"))?;
    let schema = relation.schema().clone();
    let (filter, like) = row_named(&schema, img)?;
    let like = like.map(std::sync::Arc::new);
    let fetch = crate::core::row::table::Table::<crate::core::storage_providers::backend::DbStorageProvider>::build_full_row_fetch(&schema.fields);
    let n = match relation {
        Relation::Plain(t) => match &like {
            Some(like) => t.delete_row_like(&filter, like, tx, None).await,
            None => t.delete_rows_in_txn(&filter, fetch, Some(1), tx).await,
        }
        .map_err(|e| format!("{table}: {e}"))?,
        // (A row is in the partition of its key, and so are its equals.)
        Relation::Partitioned(pt) => crate::core::rql::row_source::write_partitions_as_of(&pt, &filter, tx, None, None, false, |part, vis, _| {
            let (fetch, filter, like) = (fetch.clone(), filter.clone(), like.clone());
            async move {
                let n = match &like {
                    Some(like) => part.delete_row_like(&filter, like, tx, vis).await?,
                    None => part.delete_rows_as_of(&filter, fetch, Some(1), tx, vis, None).await?,
                };
                Ok((n, Default::default()))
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

/// The rows an entry deletes that nothing names but all their values, kept
/// until its other writes are in and then found together ([`Alike`]). Their
/// places in the entry's order do not matter: whichever of the rows alike goes
/// first, as many are left; and none of them holds a value of a unique key, so
/// no row the entry writes meanwhile meets one.
#[derive(Default)]
struct Nameless<'a> {
    of: Vec<(&'a str, Vec<&'a Image>)>,
}

impl<'a> Nameless<'a> {
    /// Whether the row `old` of `table` is one of those. It is kept then.
    fn keep(&mut self, db: &Database, table: &'a str, old: &'a Image) -> bool {
        // (What is wrong with a table that is not here is `delete`'s to say.)
        if !db.relation(table).is_some_and(|relation| nameless(relation.schema(), old)) {
            return false;
        }
        match self.of.iter_mut().find(|(t, _)| *t == table) {
            Some((_, rows)) => rows.push(old),
            None => self.of.push((table, vec![old])),
        }
        true
    }

    /// Deletes them. Before a schema change of the entry's, and at its end.
    async fn flush(&mut self, db: &Arc<Database>, tx: TxId) -> Result<(), String> {
        for (table, rows) in std::mem::take(&mut self.of) {
            match rows.as_slice() {
                [one] => delete(db, table, one, tx).await?,
                rows => Box::pin(delete_nameless(db, table, rows, tx)).await?,
            }
        }
        Ok(())
    }
}

/// Whether `img`, a row of a table of `schema`, holds a NULL in every key the
/// table has, if it has one.
fn nameless(schema: &crate::core::row::schema::TableSchema, img: &Image) -> bool {
    let cell = |wo: u64| img.iter().find(|(o, _, _)| u64::from(*o) == wo).map(|(_, _, bytes)| bytes.as_slice());
    let null = |f: &SchemaField| nullable::flag_field(&f.name, &schema.fields).and_then(|flag| cell(flag.write_order)).is_some_and(nullable::flag_is_set);
    let live = |name: &str| schema.fields.iter().find(|f| !f.is_deleted && f.name.eq_ignore_ascii_case(name));
    !schema.special.is_column_only()
        && schema.primary_key.as_deref().and_then(live).is_none_or(null)
        && schema.fields.iter().filter(|f| f.is_unique && !f.is_deleted).all(null)
        && schema.unique_keys.iter().filter(|k| !k.is_deleted && k.exclusion.is_none()).all(|k| !k.nulls_equal && k.columns.iter().any(|c| live(c).is_some_and(null)))
}

/// Deletes the rows `rows` of `table`, which are [`nameless`], in one look
/// through it, or through each partition that holds some of them.
async fn delete_nameless(db: &Arc<Database>, table: &str, rows: &[&Image], tx: TxId) -> Result<(), String> {
    let relation = db.relation(table).ok_or_else(|| format!("{table} does not exist here (schemas diverged)"))?;
    let schema = relation.schema().clone();
    let told = |e: std::io::Error| format!("{table}: {e}");
    match relation {
        Relation::Plain(t) => delete_nameless_of(db, table, &t, &schema, rows, tx).await,
        Relation::Partitioned(pt) => {
            // (Held to the end, as a statement holds it: what a reshape
            // retires stays till then.)
            let epoch = pt.epoch().map_err(told)?;
            let mut by_part: std::collections::BTreeMap<u32, Vec<&Image>> = std::collections::BTreeMap::new();
            for img in rows {
                let point = pt.point_of_write(&write_of(&schema, img)?).map_err(told)?;
                by_part.entry(epoch.map.pid_of(point)).or_default().push(*img);
            }
            for (pid, rows) in by_part {
                let part = pt.open_part(pid).await.map_err(told)?;
                delete_nameless_of(db, table, &part, &schema, &rows, tx).await?;
            }
            Ok(())
        }
    }
}

/// [`delete_nameless`] of the rows that lie in `part`.
async fn delete_nameless_of(
    db: &Arc<Database>,
    table: &str,
    part: &crate::core::row::table::Table<crate::core::storage_providers::backend::DbStorageProvider>,
    schema: &crate::core::row::schema::TableSchema,
    rows: &[&Image],
    tx: TxId,
) -> Result<(), String> {
    let told = |e: std::io::Error| format!("{table}: {e}");
    let Some(first) = rows.first() else { return Ok(()) };
    let (clause, _) = row_named(schema, first)?;
    if rows.len() == 1 || part.sooner_one_by_one(rows.len(), &clause).await.map_err(told)? {
        for img in rows {
            delete(db, table, img, tx).await?;
        }
        return Ok(());
    }
    let mut alike = Alike::of(schema, rows)?;
    let gone = part.delete_rows_alike(&mut alike, tx).await.map_err(told)?;
    if gone != rows.len() as u64 {
        return Err(format!("{table}: of {} rows the leader changed, {gone} are here: the replica diverged", rows.len()));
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
        if c.clock != 0 {
            super::clock::observe(c.clock);
        }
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
        if c.origin_node == self.node && claimed_by_its_session(index, &c) {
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
        // the entry, and it holds them. Its session, if it is at it still,
        // finds it committed.
        #[cfg(feature = "sharding_2pc")]
        if c.origin_node == self.node && horizon.is_none_or(|h| c.origin_tx >= h) {
            db.prepared_went_through(c.origin_tx);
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
                    Op::Insert { table, .. }
                    | Op::Delete { table, .. }
                    | Op::Update { table, .. }
                    | Op::DeleteRows { table, .. } => Some(table.as_str()),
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
        // back as the entry applies: worth waiting out, briefly; and one
        // prepared here before another node led, which nothing may ever
        // end: it gives way (`Database::prepared_gives_way`), as does a
        // session's open block that has not ended by itself in a moment
        // ([`block_gives_way`]).
        const ENDS_BY_ITSELF: u32 = 50;
        crate::core::rql::serial_records::applying(db.id, index);
        // Whose partitions the tables are that rows come of below, which is
        // asked of memory: before the entry, which may hold that catalogue.
        // Unread, the first value taken here reads the rows for it.
        if !self.past_first.contains(&c.database)
            && let Err(e) = crate::core::rql::declared_partitions::know_partitions(&db).await
        {
            log::warn!("the partitions of {} could not be read: {e}", c.database);
        }
        // The tables the entry drops, and where: a drop is not undone when the
        // rest of the entry fails.
        let dropped: Vec<(usize, String)> = c
            .ops
            .iter()
            .enumerate()
            .filter_map(|(at, op)| match op {
                Op::Ddl { sql } => super::entry_text::dropped_table(sql).map(|table| (at, table)),
                _ => None,
            })
            .collect();
        let attempts = if foreign_keys.is_some() { 2000 } else { 500 };
        let again = !self.past_first.contains(&c.database);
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
            let mut writes = std::pin::pin!(crate::core::rql::conflict_wait::capture(super::ownership::as_replica(past_prepared(&db, tx, async {
                let mut by_value = super::column_rows::Rows::new(&db, tx);
                let mut nameless = Nameless::default();
                super::column_rows::past_layouts(&db, &c.ops, tx).await;
                for (at, op) in c.ops.iter().enumerate() {
                    match op {
                        // Tried again after its drop, or handed out again
                        // after a crash there: the table is gone already.
                        Op::Insert { table, .. } | Op::Delete { table, .. } | Op::Update { table, .. } | Op::DeleteRows { table, .. }
                            if dropped.iter().any(|(drop, name)| at < *drop && name == table) && db.relation(table).is_none() => {}
                        Op::Insert { table, row } => {
                            by_value.hold(table).await?;
                            if !by_value.keep(table, row) {
                                insert(&db, table, row, tx).await?;
                            }
                        }
                        Op::DeleteRows { table, rows, bounds } => by_value.delete(table, rows, bounds),
                        Op::Delete { table, old } => {
                            by_value.hold(table).await?;
                            if !nameless.keep(&db, table, old) {
                                delete(&db, table, old, tx).await?;
                            }
                        }
                        Op::Update { table, old, new } => {
                            by_value.hold(table).await?;
                            if !nameless.keep(&db, table, old) {
                                delete(&db, table, old, tx).await?;
                            }
                            insert(&db, table, new, tx).await?;
                        }
                        Op::Ddl { sql } if crate::core::introspect::is_shard_statement(sql) => {
                            nameless.flush(&db, tx).await?;
                            crate::core::introspect::replay_shard_statement(&db, sql).await?;
                        }
                        Op::Ddl { sql } => {
                            by_value.flush().await?;
                            nameless.flush(&db, tx).await?;
                            // (It may call a function made before it.)
                            know_names(&db, &c.ops[..at], tx).await?;
                            let ours = c.origin_node == self.node;
                            as_it_was_given(&db, sql, tx, c.ops.len() == 1, again, ours).await?;
                        }
                    }
                }
                by_value.flush().await?;
                nameless.flush(&db, tx).await?;
                note_applied(&db, index, tx).await?;
                // Before its commit shows them to this member's statements.
                know_names(&db, &c.ops, tx).await?;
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
                #[cfg_attr(not(feature = "logical_replication"), allow(unused_mut, unused_variables))]
                let mut family = db.commit_written_transaction(tx).map_err(|e| e.to_string())?;
                // The outcome record into the log, as the autocommit path
                // writes it (`flush_deferred`): without it the commit lived
                // only in memory, a SIGKILL took it, and every row and applied
                // index of the entry read as aborted at the restart, while a
                // schema change it made had reached the disk on its own.
                let ddl = c.ops.iter().any(|op| matches!(op, Op::Ddl { .. }));
                let logged = db.transactions.flush_deferred().and_then(|()| if ddl { db.sync_own_location() } else { Ok(()) });
                #[cfg(feature = "logical_replication")]
                match &logged {
                    Ok(()) => db.tell_slots(&mut family, true),
                    // The next start applies the entry again, and tells them.
                    Err(_) => family.hold_streamed(),
                }
                // (Its tables stay with it: the next start finds how it ended.)
                if logged.is_err() && stays_committed(&db, tx) {
                    db.block_ddl_left(tx);
                }
                logged.map_err(|e| e.to_string())?;
                if ddl {
                    // (What a schema change kept aside to be undone.)
                    db.block_ddl_commit(tx).await;
                }
                by_value.committed().await;
                Ok::<(), String>(())
            }))));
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
            // Its schema change first, under the locks it still holds.
            db.block_ddl_abort(tx).await;
            db.abort_transaction(tx);
            APPLYING.remove(&(db.id, tx));
            owner.release();
            capture::discard(db.id, tx);
            // It stays committed though the log did not take it: tried again,
            // its rows would be here twice.
            if db.transactions.outcome(tx) == crate::core::mvcc::TxOutcome::Committed {
                return Err(format!("entry {index} of {}: {e}", c.database));
            }
            // A passed entry meets only local transactions that cannot commit
            // (their snapshot is older): whichever of them holds a row it
            // writes, as an uncommitted version or a unique value, is the
            // obstacle, and loses.
            let retryable = e.contains("[retryable]")
                || e.contains("could not serialize")
                || e.contains("40001")
                || e.contains("40P01")
                || e.contains("deadlock detected while waiting for")
                || e.contains("duplicate key")
                || e.contains("being written by another transaction");
            let blocker = blocking_transaction(&e).or(met.blocker);
            // A prepared transaction of this member may hold it, and be
            // waited for in vain. (One being rolled back is gone in a moment.)
            #[cfg(feature = "sharding_2pc")]
            if (!retryable || attempt % 50 == 20) && attempt < attempts && overtake_for(&db, &c.ops, blocker) {
                continue;
            }
            if !retryable || attempt >= attempts {
                return Err(format!("entry {index} of {}: {e}", c.database));
            }
            if attempt % 100 == 1 {
                log::debug!("certified: entry {index} met a local writer ({e}); dooming it and retrying (attempt {attempt})");
            }
            if let Some(blocker) = blocker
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
                        Op::Insert { table, .. }
                        | Op::Delete { table, .. }
                        | Op::Update { table, .. }
                        | Op::DeleteRows { table, .. } => Some(table.as_str()),
                        Op::Ddl { .. } => None,
                    })
                    .collect();
                let schema_change = c.ops.iter().any(|op| matches!(op, Op::Ddl { .. }));
                super::certified::doom_conflicting(&db, index, keys, if schema_change { None } else { Some(&tables) });
            }
            tokio::time::sleep(std::time::Duration::from_millis(1)).await;
        };
        let _ = tx;
        // After the commit, and once: the rows a statement reads for it are
        // the entry's, not those before it, and one that was tried again or
        // failed has said nothing.
        crate::core::rql::sequence_catalog::entry_applied(&db, &c.ops);
        crate::core::rql::sequence_catalog::parents_ids_applied(&db, &c.ops);
        crate::core::rql::serial_records::entry_applied(&db, &c.ops);
        owner.release();
        self.applied.insert(c.database.clone(), index);
        if again {
            self.past_first.insert(c.database.clone());
        }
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
mod asks_tests {
    use super::{Asks, asks};

    /// Breaks when a change cut short by a crash halts the member that meets
    /// it again, or when another failure is taken for one.
    #[test]
    fn a_change_that_is_made_says_so() {
        for (sql, error, made) in [
            ("DROP TABLE t", "relation 't' does not exist", true),
            ("/* n */ drop index i", "index \"i\" does not exist", true),
            ("ALTER TABLE t RENAME TO u", "relation \"t\" does not exist", true),
            ("CREATE TABLE t (a INT)", "relation \"t\" already exists", true),
            ("ALTER TABLE t ADD COLUMN a INT", "42701: column \"a\" of relation \"t\" already exists", true),
            ("ALTER TABLE t ADD COLUMN a INT", "relation 't' does not exist", false),
            ("ALTER TABLE t DROP COLUMN a", "column 'a' does not exist", true),
            ("ALTER TABLE t DROP CONSTRAINT c", "constraint \"c\" of relation \"t\" does not exist", true),
            ("ALTER TABLE t DROP COLUMN a", "relation 't' does not exist", false),
            ("ALTER TABLE t ADD PRIMARY KEY (a)", "multiple primary keys for table \"t\" are not allowed", true),
            ("DROP TABLE t", "cannot drop table t because other objects depend on it", false),
            ("CREATE TABLE t (a nosuch)", "type \"nosuch\" does not exist", false),
        ] {
            assert_eq!(super::was_made(sql, error), made, "{sql}: {error}");
        }
    }

    /// Breaks when a read with a comment or a parenthesis ahead of it is
    /// served without asking whether this replica may.
    #[test]
    fn what_a_statement_asks_of_a_replica() {
        for (stmt, asked) in [
            ("SELECT 1", Asks::Read),
            ("  -- a note\n /* and more */ select * from t", Asks::Read),
            ("(SELECT 1) UNION (SELECT 2)", Asks::Read),
            ("( /* x */ ((VALUES(1))))", Asks::Read),
            ("SELECT*FROM t", Asks::Read),
            ("WITH a AS (SELECT 1) TABLE a", Asks::Read),
            ("DECLARE c CURSOR FOR SELECT * FROM t", Asks::Read),
            ("WITH a AS (SELECT 'DELETE FROM t' AS x) SELECT * FROM a", Asks::Read),
            ("WITH a AS (DELETE FROM t RETURNING *) SELECT * FROM a", Asks::Write),
            ("WITH a AS (SELECT 1 AS x), b AS ( /* n */ insert into t values (1)) SELECT * FROM a", Asks::Write),
            ("WITH a AS (WITH b AS (SELECT 1 AS x) INSERT INTO t SELECT x FROM b RETURNING x) TABLE a", Asks::Write),
            ("/* n */ WITH a AS (SELECT 1 AS x) UPDATE t SET v = x FROM a", Asks::Write),
            ("WITH a AS (SELECT 1 AS id) MERGE INTO t USING a ON t.id = a.id WHEN MATCHED THEN DELETE", Asks::Write),
            ("EXPLAIN DELETE FROM t", Asks::Read),
            ("EXPLAIN ANALYZE DELETE FROM t", Asks::Write),
            ("EXPLAIN (ANALYZE, FORMAT JSON) WITH a AS (SELECT 1) DELETE FROM t", Asks::Write),
            ("COPY t TO STDOUT", Asks::Read),
            ("COPY (SELECT * FROM t) TO STDOUT", Asks::Read),
            ("COPY t (a, b) FROM STDIN", Asks::Write),
            ("SELECT * FROM t FOR UPDATE", Asks::Lock),
            ("SELECT * FROM t for no key update", Asks::Lock),
            ("/* x */ INSERT INTO t VALUES (1)", Asks::Write),
            ("CREATE TABLE t (a INT)", Asks::Write),
            ("SET x = 1", Asks::Nothing),
            ("BEGIN", Asks::Nothing),
            ("", Asks::Nothing),
            ("/* only a note", Asks::Nothing),
        ] {
            assert_eq!(asks(stmt).1, asked, "{stmt}");
        }
        assert_eq!(asks("/* x */ insert into t values (1)").0, "INSERT");
        assert_eq!(asks("WITH a AS (SELECT 1) DELETE FROM t").0, "DELETE");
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
            let ran = super::super::entry_text::as_marked(&sent, |sql| exec(&db, sql, Some(tx))).await;
            assert_eq!(ran.is_ok(), front_end, "{sent}: {ran:?}");
            db.abort_transaction(tx);
        }
    }
}

#[cfg(all(test, feature = "sharding_2pc"))]
#[path = "raft_apply_tests.rs"]
mod tests;
