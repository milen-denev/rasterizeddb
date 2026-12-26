//! Certified multi-primary replication at run time
//! (docs/certified-replication.md): the commit path on the node a
//! transaction ran on, and what the apply needs to know about this node's
//! transactions.
//!
//! - **Snapshot points.** When a transaction captures its first op, the
//!   index this node has made visible is noted ([`note_first`]); that is the
//!   snapshot its entry carries.
//! - **The origin's commit** ([`propose_commit`]): the family's ops, its
//!   write set and snapshot, proposed from this node (forwarded to the
//!   leader when this node does not lead), and waited for until the entry
//!   is certified and applied here. The verdict decides: pass, the commit
//!   goes on; fail, `40001` and the caller aborts.
//! - **Own passed entries waiting to commit** ([`pending_own`]): the apply
//!   holds back the next foreign entry until they are visible here.
//! - **Doomed transactions** ([`doom_conflicting`]): a local transaction that
//!   holds keys a certified foreign entry wrote can never commit; the apply
//!   aborts it to free its rows, and its commit fails with `40001`.
//!
//! What a foreign entry F may do to a local transaction L, one entry after
//! the other as the apply takes them:
//!
//! 1. F is applied before L is proposed, and their keys conflict, in either
//!    direction: L is doomed, and its COMMIT proposes nothing.
//! 2. L is proposed and F is before it in the log, their keys conflict: L's
//!    entry will fail on every member. L is doomed, so that F can be written.
//! 3. As 2, and their keys do not conflict: L's entry will pass on every
//!    member, so L is left alone. This is a schema change after a row write,
//!    too: doomed for that, its entry passed on every other member, and this
//!    one had aborted it.
//! 4. As 3, and F needs a row L locked and did not write (`FOR UPDATE`, a
//!    parent's key), which no key says. F is first in the log, so L is aborted
//!    all the same ([`doom_transaction`]), and L's entry passes: the apply
//!    writes it here as any member's ([`claim`]), and the COMMIT waits for
//!    that ([`Passed::Written`]). A block's schema change it cannot write
//!    beside the block that still has it: this member halts, and applies the
//!    entry when it is started again.
//! 5. L's entry is before F in the log: F waits for L's commit
//!    ([`pending_own`]).

use std::collections::BTreeSet;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

use dashmap::{DashMap, DashSet};

use super::certify::{self, Cert, Key, TableKeys, Verdict};
use crate::core::database::Database;
use crate::core::mvcc::TxId;

static ON: AtomicBool = AtomicBool::new(false);
/// The highest index applied here (every entry at or below it certified, and
/// its effects visible unless it is this node's own and still committing:
/// [`visible_through`]).
static APPLIED: AtomicU64 = AtomicU64::new(0);
/// `(database id, transaction)` → the snapshot noted at its first op.
static FIRST: std::sync::LazyLock<DashMap<(u64, TxId), u64>> = std::sync::LazyLock::new(DashMap::new);
/// This node's own transactions being committed, by `(database, origin
/// tx)`: registered before proposing, decided in place by the apply
/// ([`claim`]), removed by the commit path. One map, one key: the commit
/// path either finds the decision or, by removing the entry first, leaves
/// the apply to treat the entry as foreign and write its images.
static ORIGINS: std::sync::LazyLock<DashMap<(String, u64), Origin>> = std::sync::LazyLock::new(DashMap::new);

/// One of this node's transactions between its proposal and its verdict.
struct Origin {
    /// Its database's id and its write set: a foreign entry applied while it
    /// waits, and overlapping it, dooms it (it is later in the log, so it
    /// fails; and its rows would block the apply).
    db: u64,
    keys: Vec<Key>,
    decided: Option<(u64, Verdict)>,
    /// It passed though a foreign write had ended the transaction: the apply
    /// writes its images here.
    written: bool,
    /// Tells the commit path of the decision: it may be waiting for the
    /// answer to a later proposal of the same transaction.
    told: Option<tokio::sync::oneshot::Sender<u64>>,
}
/// Indexes of this node's passed entries whose transactions have not
/// committed yet.
static PENDING: std::sync::LazyLock<parking_lot::Mutex<BTreeSet<u64>>> = std::sync::LazyLock::new(Default::default);
static DOOMED: std::sync::LazyLock<DashSet<(u64, TxId)>> = std::sync::LazyLock::new(DashSet::new);

/// Counters for `SHOW REPLICATION` and `/metrics`.
pub static PASSED: AtomicU64 = AtomicU64::new(0);
pub static FAILED: AtomicU64 = AtomicU64::new(0);
pub static DOOMS: AtomicU64 = AtomicU64::new(0);

/// Sequences' interleaving: how many classes, and this node's.
static STRIDE: AtomicU64 = AtomicU64::new(1);
static SLOT: AtomicU64 = AtomicU64::new(0);

/// Turns certified mode on (once, at start, before sessions). `slot` is this
/// node's position among the voters, `stride` how many classes sequences
/// are cut into (docs/certified-replication.md §7).
pub fn activate(stride: u64, slot: u64) {
    let stride = stride.max(1);
    STRIDE.store(stride, Ordering::Release);
    SLOT.store(slot % stride, Ordering::Release);
    ON.store(true, Ordering::Release);
}

/// `(stride, slot)` when sequences interleave across nodes.
pub fn interleave() -> Option<(i64, i64)> {
    if !enabled() {
        return None;
    }
    let stride = STRIDE.load(Ordering::Acquire) as i64;
    (stride > 1).then(|| (stride, SLOT.load(Ordering::Acquire) as i64))
}

/// Whether value number `step` of a sequence (0 for its first) is this
/// node's to hand out.
pub fn owns_step(step: i64) -> bool {
    match interleave() {
        Some((stride, slot)) => step.rem_euclid(stride) == slot,
        None => true,
    }
}

tokio::task_local! {
    /// Set over work whose writes are this node's alone (a sequence's
    /// reservation): capture does not record them.
    static UNCAPTURED: ();
}

/// Runs `work` with capture off for its writes.
pub async fn uncaptured<F: std::future::Future>(work: F) -> F::Output {
    UNCAPTURED.scope((), work).await
}

/// Whether the current task's writes are uncaptured.
pub fn is_uncaptured() -> bool {
    UNCAPTURED.try_with(|_| ()).is_ok()
}

#[inline]
pub fn enabled() -> bool {
    ON.load(Ordering::Relaxed)
}

pub fn set_applied(index: u64) {
    APPLIED.fetch_max(index, Ordering::AcqRel);
}

pub fn applied() -> u64 {
    APPLIED.load(Ordering::Acquire)
}

/// The highest index whose effects are all visible here: the applied index,
/// short of this node's own entries still committing.
pub fn visible_through() -> u64 {
    let applied = applied();
    match PENDING.lock().iter().next() {
        Some(&first) => applied.min(first.saturating_sub(1)),
        None => applied,
    }
}

/// Called as `tx` of database `db` captures an op: the first one notes its
/// snapshot.
pub fn note_first(db: u64, tx: TxId) {
    if !enabled() {
        return;
    }
    FIRST.entry((db, tx)).or_insert_with(visible_through);
}

/// The earliest point any member of the family noted: its begin
/// (`TransactionManager::cert_point`), or its first capture.
fn snapshot_of(database: &Database, members: &[(TxId, bool)]) -> Option<u64> {
    members
        .iter()
        .flat_map(|(tx, _)| {
            [FIRST.remove(&(database.id, *tx)).map(|(_, s)| s), database.transactions.cert_point(*tx)]
        })
        .flatten()
        .min()
}

/// [`snapshot_of`] without forgetting it: what a prepared transaction keeps
/// for a commit after a restart.
#[cfg(feature = "sharding_2pc")]
pub fn noted(database: &Database, members: &[(TxId, bool)]) -> Option<u64> {
    members
        .iter()
        .flat_map(|(tx, _)| [FIRST.get(&(database.id, *tx)).map(|s| *s), database.transactions.cert_point(*tx)])
        .flatten()
        .min()
}

/// Notes `snapshot`, which an earlier run or attempt read ([`noted`]), as
/// `tx`'s.
#[cfg(feature = "sharding_2pc")]
pub fn note_again(db: u64, tx: TxId, snapshot: u64) {
    FIRST.insert((db, tx), snapshot);
}

/// Forgets what was noted for an aborted transaction. Not its doom: that
/// is consumed by the commit check that refuses it ([`take_doom`]); cleared
/// by the doom's own abort, it left a window in which the session's COMMIT
/// saw no doom and reported success for writes the abort had discarded.
pub fn forget(db: u64, tx: TxId) {
    FIRST.remove(&(db, tx));
}

/// Whether `tx` was doomed, forgetting it: what a commit that refuses it
/// calls.
pub fn take_doom(db: u64, tx: TxId) -> bool {
    !DOOMED.is_empty() && DOOMED.remove(&(db, tx)).is_some()
}

/// Whether `tx` was doomed by a foreign entry.
pub fn is_doomed(db: u64, tx: TxId) -> bool {
    !DOOMED.is_empty() && DOOMED.contains(&(db, tx))
}

/// Dooms block `root` of `db`, unless `proposed` says that it has an entry on
/// its way: whether it was. The mark first, as the commit looks for it once
/// its entry is registered (`raft_apply::propose_commit`, [`propose_commit`]):
/// one of the two sees the other.
pub fn doom_block(db: &Database, root: TxId, proposed: impl FnOnce() -> bool) -> bool {
    if !DOOMED.insert((db.id, root)) {
        return false;
    }
    if proposed() {
        DOOMED.remove(&(db.id, root));
        return false;
    }
    db.abort_transaction(root);
    // As in [`doom_conflicting`]: its COMMIT reaches the doom check.
    db.transactions.mark_wrote(root);
    true
}

pub fn doom_error() -> std::io::Error {
    std::io::Error::other(
        "40001: could not serialize access: a transaction committed on another node wrote the same rows; retry",
    )
}

/// The apply's claim on entry `index`, from this node: `true` when its
/// transaction is still registered here (its commit path is waiting), and
/// the verdict is left for it; `false` when nobody waits (a restart, or the
/// commit path gave up), and the apply treats it as foreign. So it does with
/// one that passed and whose transaction it had to abort before: its commit
/// path is not told, and waits until the entry is applied. (Aborted by this
/// very task, an entry or more ago.)
pub fn claim(database: &str, origin_tx: u64, index: u64, verdict: &Verdict) -> bool {
    match ORIGINS.get_mut(&(database.to_string(), origin_tx)) {
        Some(mut slot) if slot.decided.is_none() => {
            let schema_change = slot.keys.iter().any(|k| k.kind == certify::Kind::Ddl);
            if *verdict == Verdict::Pass && !schema_change && is_doomed(slot.db, origin_tx) {
                slot.decided = Some((index, verdict.clone()));
                slot.written = true;
                return false;
            }
            if *verdict == Verdict::Pass {
                PENDING.lock().insert(index);
            }
            slot.decided = Some((index, verdict.clone()));
            if let Some(told) = slot.told.take() {
                let _ = told.send(index);
            }
            true
        }
        _ => false,
    }
}

/// This node's own entry `index` committed (or was given up): later
/// foreign entries may apply.
pub fn own_settled(index: u64) {
    PENDING.lock().remove(&index);
}

/// Whether an own entry below `index` is still committing.
pub fn pending_own(index: u64) -> bool {
    PENDING.lock().iter().next().is_some_and(|&first| first < index)
}

/// The write set's table keys, from the database's schemas.
pub fn table_keys(db: &Database, table: &str) -> Result<TableKeys, String> {
    let relation = db.relation(table).ok_or_else(|| format!("42P01: relation \"{table}\" does not exist"))?;
    TableKeys::of(relation.schema())
}

/// Aborts every open local transaction of `db` whose captured writes
/// conflict with the certified foreign entry's `keys`: it can never commit
/// (its snapshot precedes the entry), and its rows would block the apply.
/// Of those on their way to a verdict only what certification will fail: what
/// passes there is written by every other member. An open one with a schema
/// change ends for any row of its tables all the same, and proposes nothing.
///
/// `tables`: the tables the entry, `index`, writes; `None` for a schema change,
/// which dooms every open writer of the database (each would fail certification
/// against it, and its table locks would hold the change up). One that waits for
/// its verdict is told that one now: it comes after `index`, and keeps the
/// table locks the change needs until it knows.
pub fn doom_conflicting(db: &Database, index: u64, keys: &[Key], tables: Option<&[&str]>) {
    let clashes = |theirs: &[Key]| {
        theirs.iter().any(|k| keys.iter().any(|f| f.hash == k.hash && certify::conflicts_with(k.kind).contains(&f.kind)))
    };
    // A schema change after a row write, which certification lets pass.
    let outrun = |theirs: &[Key]| {
        theirs.iter().any(|k| keys.iter().any(|f| f.hash == k.hash && certify::conflicts_with(f.kind).contains(&k.kind)))
    };
    let mut open_outrun: Vec<TxId> = Vec::new();
    // Proposed and waiting for a verdict: later in the log than the entry
    // being applied, so an overlap means it fails.
    let waiting: Vec<TxId> = ORIGINS
        .iter()
        .filter(|o| o.db == db.id && o.decided.is_none() && (tables.is_none() || clashes(&o.keys)))
        .map(|o| o.key().1)
        .collect();
    let mut victims: Vec<TxId> = super::capture::open_transactions(db.id)
        .into_iter()
        .filter(|(_, ops_tables, _)| tables.is_none_or(|tables| ops_tables.iter().any(|t| tables.contains(&t.as_str()))))
        .filter_map(|(tx, _, ops)| {
            if tables.is_none() {
                return Some(tx);
            }
            let theirs = certify::write_set(&db.name, &ops, |t| table_keys(db, t)).ok()?;
            if clashes(&theirs) {
                return Some(tx);
            }
            if outrun(&theirs) {
                open_outrun.push(tx);
            }
            None
        })
        .collect();
    victims.extend(waiting);
    for tx in victims {
        // Its family's root: what the session will try to commit.
        let root = db.transactions.top_level(tx);
        if DOOMED.contains(&(db.id, root)) {
            continue;
        }
        DOOMS.fetch_add(1, Ordering::Relaxed);
        log::info!("certified replication: transaction {root} of {} conflicts with a committed foreign write; aborted", db.name);
        // The mark first, then the abort: a COMMIT arriving in between finds
        // the mark (it used to find neither, after the abort had cleared the
        // transaction's "wrote" mark, and reported success).
        DOOMED.insert((db.id, root));
        db.abort_transaction(root);
        // The abort cleared its "wrote" mark, and a COMMIT of a transaction
        // that wrote nothing takes the read-only path, which certifies
        // nothing: the client was told its discarded writes committed.
        // Marked again, its COMMIT reaches the doom check and fails.
        db.transactions.mark_wrote(root);
    }
    // Not one that has been proposed since it was looked at.
    for tx in open_outrun {
        let root = db.transactions.top_level(tx);
        if doom_block(db, root, || ORIGINS.contains_key(&(db.name.clone(), root))) {
            DOOMS.fetch_add(1, Ordering::Relaxed);
            log::info!("certified replication: transaction {root} of {} changes the schema under a committed foreign write; aborted", db.name);
        }
    }
    if tables.is_none() {
        for mut origin in ORIGINS.iter_mut().filter(|o| o.db == db.id && o.decided.is_none()) {
            origin.decided = Some((index, Verdict::Fail { with: index }));
            if let Some(told) = origin.told.take() {
                let _ = told.send(index);
            }
        }
    }
}

/// Dooms local transaction `tx` (any member of its family) of `db`: the one
/// a certified foreign entry's write met. It is never this node's own entry
/// that passed (those committed before the apply went on).
pub fn doom_transaction(db: &Database, tx: TxId) {
    let root = db.transactions.top_level(tx);
    if DOOMED.contains(&(db.id, root)) || db.transactions.outcome(root) == crate::core::mvcc::TxOutcome::Committed {
        return;
    }
    DOOMS.fetch_add(1, Ordering::Relaxed);
    log::info!("certified replication: transaction {root} of {} holds a row a committed foreign write needs; aborted", db.name);
    DOOMED.insert((db.id, root));
    db.abort_transaction(root);
    db.transactions.mark_wrote(root);
}

fn run_block<F: std::future::Future>(f: F) -> F::Output {
    tokio::task::block_in_place(|| tokio::runtime::Handle::current().block_on(f))
}

/// `ops` as they are sent, and whether one of them is a statement now.
///
/// Each member derives some rows of the privileges for itself when it starts
/// (`auth::prepare_owners`: owners, and what PUBLIC keeps), so a row deleted
/// here may not be there, and one inserted here may be. Members of releases
/// before 1.2.10 halt on the image of either. Such a row's deletion travels
/// as the statement it is, which every release runs, whatever it finds, and
/// its insertion after that same statement.
pub(super) fn as_every_member_applies(database: &Database, ops: Vec<super::capture::Op>) -> (Vec<super::capture::Op>, bool) {
    use super::capture::Op;
    use crate::core::rql::privileges::{ACL_TABLE, AclRow, EXCHANGE_PRIVILEGES, TABLE_PRIVILEGES};
    if !ops.iter().any(
        |op| matches!(op, Op::Insert { table, .. } | Op::Delete { table, .. } | Op::Update { table, .. } if table == ACL_TABLE),
    ) {
        return (ops, false);
    }
    let derived = |row: &AclRow| {
        let of_a_statement = ["@function:", "@procedure:", "@function/", "@procedure/", "@routine:", "@type:", "@domain:"]
            .iter()
            .any(|kind| row.relation.starts_with(kind));
        !of_a_statement && (matches!(row.privilege.as_str(), "OWNER" | "UPGRADED") || row.grantee == "public")
    };
    // (PUBLIC's marks are no member's own to derive.)
    let may_be_there = |row: &AclRow| {
        let privilege = row.privilege.as_str();
        derived(row) && (privilege == "OWNER" || TABLE_PRIVILEGES.contains(&privilege) || EXCHANGE_PRIVILEGES.contains(&privilege))
    };
    // Whoever a member has as the owner, but for one this entry gave it.
    let deletion = |row: &AclRow, owned: &[String]| {
        let mut sql = format!(
            "DELETE FROM {ACL_TABLE} WHERE relation = {} AND privilege = {}",
            crate::auth::quote(&row.relation),
            crate::auth::quote(&row.privilege)
        );
        if row.privilege != "OWNER" || owned.contains(&row.relation) {
            sql.push_str(&format!(" AND grantee = {}", crate::auth::quote(&row.grantee)));
        }
        sql
    };
    let mut sent: Vec<Op> = Vec::with_capacity(ops.len());
    // The relations given an owner by this entry already.
    let mut owned: Vec<String> = Vec::new();
    // The statements among `sent`.
    let mut stated: Vec<String> = Vec::new();
    for op in ops {
        let (old, new) = match &op {
            Op::Insert { table, row } if table == ACL_TABLE => (None, super::raft_apply::acl_row(database, row)),
            Op::Delete { table, old } if table == ACL_TABLE => (super::raft_apply::acl_row(database, old), None),
            Op::Update { table, old, new } if table == ACL_TABLE => {
                (super::raft_apply::acl_row(database, old), super::raft_apply::acl_row(database, new))
            }
            _ => (None, None),
        };
        match old.filter(derived) {
            Some(old) => {
                let sql = deletion(&old, &owned);
                stated.push(sql.clone());
                sent.push(Op::Ddl { sql });
                if let Op::Update { table, new, .. } = op {
                    sent.push(Op::Insert { table, row: new });
                }
            }
            None => {
                if matches!(op, Op::Insert { .. })
                    && let Some(new) = new.as_ref().filter(|new| may_be_there(new))
                {
                    let sql = deletion(new, &owned);
                    // (Not again after the row's own deletion.)
                    if !stated.contains(&sql) {
                        stated.push(sql.clone());
                        sent.push(Op::Ddl { sql });
                    }
                }
                sent.push(op);
            }
        }
        if let Some(new) = new.filter(|new| new.privilege == "OWNER") {
            owned.push(new.relation);
        }
    }
    (sent, !stated.is_empty())
}

/// How long a decided commit still waits for the answer to its proposal,
/// which follows the decision at once when both are of one entry.
const ANSWER: std::time::Duration = std::time::Duration::from_millis(200);

/// Proposes `command` and waits for the answer, or until entry `told` has
/// decided the transaction. That one may be of an attempt before this one
/// (a repeated COMMIT PREPARED), and this one's come after another member's
/// entry, which is not applied here before the transaction has committed:
/// waited for, the two waited for each other.
async fn proposed(
    group: &super::raft_group::Group,
    command: Vec<u8>,
    told: tokio::sync::oneshot::Receiver<u64>,
) -> Result<u64, super::raft_group::GroupError> {
    let mut answer = std::pin::pin!(group.propose_any(command));
    let decided = async {
        match told.await {
            Ok(index) => index,
            // (Not dropped while the commit path waits.)
            Err(_) => std::future::pending().await,
        }
    };
    tokio::select! {
        biased;
        answer = answer.as_mut() => answer,
        index = decided => tokio::time::timeout(ANSWER, answer).await.unwrap_or(Ok(index)),
    }
}

/// What became of a commit that was not refused.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Passed {
    /// It wrote nothing to replicate: the caller commits.
    Nothing,
    /// Its entry passed: the caller commits, through `raft_apply::OwnCommit`.
    Here(u64),
    /// Its entry passed and the apply has written it here, under a
    /// transaction of its own: the caller's is aborted, and has nothing left
    /// to commit.
    Written(u64),
}

/// The origin's commit (module docs).
pub fn propose_commit(
    database: &Database,
    group: &super::raft_group::Group,
    node: u64,
    members: &[(TxId, bool)],
    tx: TxId,
) -> std::io::Result<Passed> {
    if take_doom(database.id, database.transactions.top_level(tx)) {
        return Err(doom_error());
    }
    let ops = super::capture::take_family(database.id, members);
    let snapshot = snapshot_of(database, members);
    if ops.is_empty() {
        // Its abort since the check above may have taken them. (The mark
        // comes before the abort.)
        if take_doom(database.id, database.transactions.top_level(tx)) {
            return Err(doom_error());
        }
        return Ok(Passed::Nothing);
    }
    if super::raft_apply::is_member_only(database.id) {
        return Err(std::io::Error::other(format!(
            "0A000: \"{}\" is this member's alone, and a write to it cannot be in the Raft group's log",
            database.name
        )));
    }
    let mut keys = certify::write_set(&database.name, &ops, |t| table_keys(database, t)).map_err(std::io::Error::other)?;
    let ops = super::capture::without_dropped_rows(ops);
    let (ops, stated) = as_every_member_applies(database, ops);
    if stated {
        // Every member takes an entry with a statement for a schema change,
        // and ends its open writers for it.
        keys.push(certify::database_key(certify::Kind::Ddl, &database.name));
        keys.sort();
        keys.dedup();
    }
    // No point noted at all (none is expected): 0, which fails any overlap
    // safely, never "now", which passed a write against entries its reads
    // had not seen.
    let cert = Cert { snapshot: snapshot.unwrap_or(0), keys };
    let command = super::capture::Command { origin_node: node, origin_tx: tx, database: database.name.clone(), ops, cert: Some(cert) };
    let key = (database.name.clone(), tx);
    let (tell, told) = tokio::sync::oneshot::channel();
    ORIGINS.insert(
        key.clone(),
        Origin {
            db: database.id,
            keys: command.cert.as_ref().map(|c| c.keys.clone()).unwrap_or_default(),
            decided: None,
            written: false,
            told: Some(tell),
        },
    );
    // Doomed since the check above, some of its ops may be gone. Nothing of it
    // has been proposed ([`doom_block`]).
    if take_doom(database.id, database.transactions.top_level(tx)) {
        ORIGINS.remove(&key);
        return Err(doom_error());
    }
    log::debug!(
        "certified: tx {tx} of {} proposes {:?}, {} key(s), snapshot {}",
        database.name,
        command
            .ops
            .iter()
            .map(|op| match op {
                super::capture::Op::Insert { table, .. } => format!("insert {table}"),
                super::capture::Op::Delete { table, .. } => format!("delete {table}"),
                super::capture::Op::Update { table, .. } => format!("update {table}"),
                super::capture::Op::Ddl { sql } => format!("ddl {}", sql.chars().take(40).collect::<String>()),
            })
            .collect::<Vec<_>>(),
        command.cert.as_ref().map_or(0, |c| c.keys.len()),
        command.cert.as_ref().map_or(0, |c| c.snapshot)
    );
    let proposed = run_block(proposed(group, super::capture::encode(&command), told));
    // Removed whatever happened: decided, the decision is ours to honour;
    // undecided, the apply will find nobody and write the images itself.
    let (verdict, written) = ORIGINS.remove(&key).map_or((None, false), |(_, o)| (o.decided, o.written));
    let doomed = take_doom(database.id, database.transactions.top_level(tx));
    log::debug!("certified: tx {tx} of {}: proposal {proposed:?}, verdict {verdict:?}", database.name);
    match (proposed, verdict) {
        // Answered once the entry is applied: its images are here.
        (Ok(_), Some((index, Verdict::Pass))) if written => {
            PASSED.fetch_add(1, Ordering::Relaxed);
            Ok(Passed::Written(index))
        }
        (Err(e), Some((index, Verdict::Pass))) if written => Err(std::io::Error::other(format!(
            "08007: transaction resolution unknown: the replication group has accepted this write (entry {index}), and this node may \
             not have applied it yet ({e:?}); do not run it again"
        ))),
        // Aborted here, and the entry's schema changes are the block's yet.
        (_, Some((index, Verdict::Pass))) if doomed => Err(super::raft_apply::OwnCommit::of(index)
            .failed(std::io::Error::other("an earlier write of another node needed a row it had locked"))),
        // Passed: whatever the group said, every node applies it, so this
        // one commits it too.
        (_, Some((index, Verdict::Pass))) => {
            PASSED.fetch_add(1, Ordering::Relaxed);
            Ok(Passed::Here(index))
        }
        (_, Some((_, Verdict::Fail { with }))) => {
            FAILED.fetch_add(1, Ordering::Relaxed);
            Err(std::io::Error::other(format!(
                "40001: could not serialize access: a concurrent transaction committed on another node \
                 (replication entry {with}) wrote the same rows; retry"
            )))
        }
        (Ok(index), None) => {
            // Applied here without a verdict for us: the apply took it for a
            // foreign entry (it cannot have, while registered). Not
            // committed here; its images were written if it passed.
            Err(std::io::Error::other(format!(
                "08007: transaction resolution unknown: replication entry {index} applied without a verdict for this session"
            )))
        }
        (Err(super::raft_group::GroupError::NotLeader { leader }), None) => {
            Err(std::io::Error::other(format!(
                "40001: the replication group has no leader to order this commit (last known: {leader:?}); \
                 nothing was committed; retry"
            )))
        }
        (Err(super::raft_group::GroupError::Refused(why)), None) => {
            Err(std::io::Error::other(format!("57P03: this replica halted: {why}; nothing was committed")))
        }
        (Err(e), None) => {
            // The entry may still commit under a new leader. Unregistered,
            // so if it does, the apply writes its images here as on any node.
            Err(std::io::Error::other(format!(
                "08007: transaction resolution unknown: the replication group lost this commit's entry ({e:?}); \
                 it was rolled back here and may still apply on every node"
            )))
        }
    }
}
