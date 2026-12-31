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
//!   goes on; fail, `40001` and the caller aborts. With no leader to send it
//!   to (one stopped, the next is not elected yet) it waits for one, up to
//!   [`leader_wait`]; one that was sent is never sent again.
//! - **Own passed entries waiting to commit** ([`pending_own`]): the apply
//!   holds back the next foreign entry until they are visible here.
//! - **Doomed transactions** ([`doom`]): a local transaction that holds keys
//!   a certified foreign entry wrote can never commit; the apply aborts it to
//!   free its rows, and its commit fails with `40001`.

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
    /// It was doomed as it waited: whether its entry is certain to fail.
    doomed: Option<bool>,
    /// Wakes its session then: what the session holds is let go of now, not
    /// when its entry comes round, which may be behind the one that waits
    /// for it.
    wake: std::sync::Arc<tokio::sync::Notify>,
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

/// `--raft-leader-wait-ms`.
static LEADER_WAIT_MS: AtomicU64 = AtomicU64::new(5_000);

/// How long a commit waits for a leader when the group has none; 0: it fails
/// with `40001` at once.
pub fn leader_wait() -> std::time::Duration {
    std::time::Duration::from_millis(LEADER_WAIT_MS.load(Ordering::Relaxed))
}

pub fn set_leader_wait(ms: u64) {
    LEADER_WAIT_MS.store(ms, Ordering::Relaxed);
}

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
    /// Set over work whose writes are this node's alone (the owners it gives
    /// its relations at a start): capture does not record them.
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
pub fn noted(database: &Database, members: &[(TxId, bool)]) -> Option<u64> {
    members
        .iter()
        .flat_map(|(tx, _)| [FIRST.get(&(database.id, *tx)).map(|s| *s), database.transactions.cert_point(*tx)])
        .flatten()
        .min()
}

/// Notes `snapshot`, which an earlier run or attempt read ([`noted`]), as
/// `tx`'s.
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

/// Dooms block `root` of `db` in a group with one leader, which `proposed`
/// says has no entry on its way: whether it was. The mark first, as the
/// commit looks for it once its entry is registered
/// (`raft_apply::propose_commit`): one of the two sees the other.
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

/// In the error of [`propose_commit`] when the group refused the entry: the
/// transaction can never commit, nor can an earlier entry of the same writes.
const REFUSED_BY: &str = "(replication entry";

/// Whether `error` is a commit's refusal by the group.
pub fn is_refusal(error: &str) -> bool {
    error.contains(REFUSED_BY)
}

/// Whether `error` says that a transaction gave way to one of another node:
/// done again, it reads what that one wrote. Not that the group has no
/// leader, which was waited for already.
pub fn gave_way(error: &str) -> bool {
    error.contains("40001") && error.contains("committed on another node")
}

/// `write`, a statement of the server's own that no client can be asked to
/// do again, done again when it [`gave_way`].
pub async fn until_it_holds<T, F>(mut write: impl FnMut() -> F) -> Result<T, String>
where
    F: std::future::Future<Output = Result<T, String>>,
{
    let mut tries = 0;
    loop {
        match write().await {
            Err(e) if tries < 10 && gave_way(&e) => tries += 1,
            done => return done,
        }
        tokio::time::sleep(std::time::Duration::from_millis(2 * tries)).await;
    }
}

pub fn doom_error() -> std::io::Error {
    std::io::Error::other(
        "40001: could not serialize access: a transaction committed on another node wrote the same rows; retry",
    )
}

/// The apply's claim on entry `index`, from this node: `true` when its
/// transaction is still registered here (its commit path is waiting), and
/// the verdict is left for it; `false` when nobody waits (a restart, or the
/// commit path gave up), or when it was doomed and passes all the same: what
/// it wrote here is gone, and every other node has it. The apply then treats
/// the entry as foreign.
pub fn claim(database: &str, origin_tx: u64, index: u64, verdict: &Verdict) -> bool {
    match ORIGINS.get_mut(&(database.to_string(), origin_tx)) {
        Some(slot) if slot.doomed.is_some() && *verdict == Verdict::Pass => false,
        Some(mut slot) if slot.decided.is_none() => {
            if *verdict == Verdict::Pass {
                PENDING.lock().insert(index);
            }
            slot.decided = Some((index, verdict.clone()));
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
///
/// `tables`: the tables the entry writes; `None` for a schema change, which
/// dooms every open writer of the database (each would fail certification
/// against it, and its table locks would hold the change up).
pub fn doom_conflicting(db: &Database, keys: &[Key], tables: Option<&[&str]>) {
    // One way only: a schema change that waits does not fail for rows of
    // other tables written before it. Given up for them, it was missing here
    // alone.
    let clashes = |theirs: &[Key]| certify::fails_after(theirs, keys);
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
            let theirs = keys_of(db, tx, &ops).ok()?;
            clashes(&theirs).then_some(tx)
        })
        .collect();
    victims.extend(waiting);
    victims.sort_unstable();
    victims.dedup();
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
        wake(db, root, true);
        db.abort_transaction(root);
        // The abort cleared its "wrote" mark, and a COMMIT of a transaction
        // that wrote nothing takes the read-only path, which certifies
        // nothing: the client was told its discarded writes committed.
        // Marked again, its COMMIT reaches the doom check and fails.
        db.transactions.mark_wrote(root);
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
    wake(db, root, false);
    db.abort_transaction(root);
    db.transactions.mark_wrote(root);
}

/// Has the session of `root`, if it waits for its verdict, stop waiting.
/// `certain`: its entry will fail.
fn wake(db: &Database, root: TxId, certain: bool) {
    if let Some(mut slot) = ORIGINS.get_mut(&(db.name.clone(), root)) {
        slot.doomed = Some(certain || slot.doomed == Some(true));
        slot.wake.notify_one();
    }
}

/// Whether local transaction `root` of `db` is proposed and waits for its
/// verdict.
pub fn is_waiting(db: &Database, root: TxId) -> bool {
    ORIGINS.get(&(db.name.clone(), root)).is_some_and(|o| o.decided.is_none())
}

/// Whether the open transaction `root` of `db` has changed the schema.
pub fn changes_schema(db: &Database, root: TxId) -> bool {
    if ORIGINS.get(&(db.name.clone(), root)).is_some_and(|o| o.keys.iter().any(|k| k.kind == certify::Kind::Ddl)) {
        return true;
    }
    super::capture::schema_changers(db.id).into_iter().any(|tx| db.transactions.top_level(tx) == root)
}

/// The write set of `ops`, which local transaction `tx` of `db` has written:
/// with a schema change among them, also the layout of every table it holds
/// alone ([`certify::layout_key`]).
fn keys_of(db: &Database, tx: TxId, ops: &[super::capture::Op]) -> Result<Vec<Key>, String> {
    use crate::core::mvcc::owner::{self, LockOwner};
    let mut keys = certify::write_set(&db.name, ops, |t| table_keys(db, t))?;
    if ops.iter().any(|op| matches!(op, super::capture::Op::Ddl { .. })) {
        let locks = db.row_locks.table_locks();
        let holders = [LockOwner::block(db.transactions.top_level(tx)), owner::current().map(|o| o.owner)];
        for holder in holders.into_iter().flatten() {
            keys.extend(locks.exclusive_tables(holder).iter().map(|t| certify::layout_key(certify::Kind::Guard, &db.name, t)));
        }
        keys.sort_unstable();
        keys.dedup();
    }
    Ok(keys)
}

fn run_block<F: std::future::Future>(f: F) -> F::Output {
    tokio::task::block_in_place(|| tokio::runtime::Handle::current().block_on(f))
}

/// Proposes `command`, waiting for a leader while the group has none
/// ([`leader_wait`]). Made again only after `NotLeader`, which says that
/// nobody appended it; whatever else comes back (`Lost` above all: it may
/// still commit) is the answer. A foreign entry that dooms the transaction
/// meanwhile ends the wait. `sent` says whether the group may have it.
async fn propose_when_led(
    group: &super::raft_group::Group,
    command: &super::capture::Command,
    db: u64,
    root: TxId,
    sent: &std::cell::Cell<bool>,
) -> Result<u64, super::raft_group::GroupError> {
    let deadline = tokio::time::Instant::now() + leader_wait();
    let mut pause = std::time::Duration::from_millis(10);
    loop {
        sent.set(true);
        match group.propose_any(super::capture::encode(command)).await {
            Err(super::raft_group::GroupError::NotLeader { .. })
                if tokio::time::Instant::now() < deadline && !is_doomed(db, root) =>
            {
                sent.set(false);
                tokio::time::sleep(pause).await;
                pause = (pause * 2).min(std::time::Duration::from_millis(100));
            }
            answer => return answer,
        }
    }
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
        let of_a_statement = ["@function:", "@procedure:", "@type:", "@domain:"].iter().any(|kind| row.relation.starts_with(kind));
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

/// The origin's commit (module docs). `Ok(Some(index))` when an entry passed
/// (the caller commits, through `raft_apply::OwnCommit`); `Ok(None)` when the
/// family wrote nothing to replicate.
pub fn propose_commit(
    database: &Database,
    group: &super::raft_group::Group,
    node: u64,
    members: &[(TxId, bool)],
    tx: TxId,
) -> std::io::Result<Option<u64>> {
    let root = database.transactions.top_level(tx);
    if take_doom(database.id, root) {
        return Err(doom_error());
    }
    let ops = super::capture::take_family(database.id, members);
    let snapshot = snapshot_of(database, members);
    if ops.is_empty() {
        return Ok(None);
    }
    let mut keys = keys_of(database, tx, &ops).map_err(std::io::Error::other)?;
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
    let command = super::capture::Command { origin_node: node, origin_tx: tx, database: database.name.clone(), ops, cert: Some(cert), clock: 0 };
    let key = (database.name.clone(), tx);
    let wake = std::sync::Arc::new(tokio::sync::Notify::new());
    ORIGINS.insert(
        key.clone(),
        Origin {
            db: database.id,
            keys: command.cert.as_ref().map(|c| c.keys.clone()).unwrap_or_default(),
            decided: None,
            doomed: None,
            wake: wake.clone(),
        },
    );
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
                super::capture::Op::DeleteRows { table, rows, .. } => format!("delete {} of {table}", rows.len()),
                super::capture::Op::Ddl { sql } => format!("ddl {}", sql.chars().take(40).collect::<String>()),
            })
            .collect::<Vec<_>>(),
        command.cert.as_ref().map_or(0, |c| c.keys.len()),
        command.cert.as_ref().map_or(0, |c| c.snapshot)
    );
    // Whether the group may have the entry: not while there is no leader to
    // give it to.
    let sent = std::cell::Cell::new(false);
    let proposal = propose_when_led(group, &command, database.id, root, &sent);
    let proposed = run_block(async {
        tokio::select! {
            biased;
            done = proposal => done,
            _ = wake.notified() => Err(match sent.get() {
                true => super::raft_group::GroupError::Other("given up here".to_string()),
                false => super::raft_group::GroupError::NotLeader { leader: None },
            }),
        }
    });
    // Removed whatever happened: decided, the decision is ours to honour;
    // undecided, the apply will find nobody and write the images itself.
    let (verdict, doomed) = ORIGINS.remove(&key).map_or((None, None), |(_, o)| (o.decided, o.doomed));
    log::debug!("certified: tx {tx} of {}: proposal {proposed:?}, verdict {verdict:?}", database.name);
    match (proposed, verdict) {
        // Passed: whatever the group said, every node applies it, so this
        // one commits it too.
        (_, Some((index, Verdict::Pass))) => {
            PASSED.fetch_add(1, Ordering::Relaxed);
            Ok(Some(index))
        }
        (_, Some((_, Verdict::Fail { with }))) => {
            FAILED.fetch_add(1, Ordering::Relaxed);
            // (It may have been doomed too.)
            take_doom(database.id, database.transactions.top_level(tx));
            Err(std::io::Error::other(format!(
                "40001: could not serialize access: a concurrent transaction committed on another node \
                 {REFUSED_BY} {with}) wrote the same rows; retry"
            )))
        }
        // Doomed with no leader to propose it to: it is nowhere.
        (Err(super::raft_group::GroupError::NotLeader { .. }), None) if doomed.is_some() => {
            FAILED.fetch_add(1, Ordering::Relaxed);
            take_doom(database.id, database.transactions.top_level(tx));
            Err(doom_error())
        }
        // Doomed as it waited: its writes here are gone already.
        (_, None) if doomed == Some(true) => {
            FAILED.fetch_add(1, Ordering::Relaxed);
            take_doom(database.id, database.transactions.top_level(tx));
            Err(doom_error())
        }
        (_, None) if doomed == Some(false) => {
            take_doom(database.id, database.transactions.top_level(tx));
            Err(std::io::Error::other(
                "08007: transaction resolution unknown: this transaction held what a write committed on another node needed; \
                 it was rolled back here and may still apply on every node",
            ))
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
            if take_doom(database.id, root) {
                return Err(doom_error());
            }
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

#[cfg(test)]
mod tests {
    use super::*;

    /// Mutation: the errors returned at once fails it.
    #[tokio::test]
    async fn a_write_that_gave_way_to_another_node_is_done_again() {
        let refused = format!("could not commit (40001: a concurrent transaction committed on another node {REFUSED_BY} 7) wrote the same rows)");
        let mut answers = vec![Ok(3), Err(refused.clone()), Err(doom_error().to_string())];
        assert_eq!(until_it_holds(|| std::future::ready(answers.pop().unwrap())).await, Ok(3));

        for (error, times) in [
            (refused.as_str(), 11),
            // Each has waited for a leader already.
            ("40001: the replication group has no leader to order this commit (last known: None)", 1),
            ("08007: transaction resolution unknown", 1),
        ] {
            let mut n = 0;
            let done: Result<(), String> = until_it_holds(|| {
                n += 1;
                std::future::ready(Err(error.to_string()))
            })
            .await;
            assert_eq!((done, n), (Err(error.to_string()), times));
        }
    }
}
