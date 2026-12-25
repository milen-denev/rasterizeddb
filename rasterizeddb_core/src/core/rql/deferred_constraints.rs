//! Foreign keys checked at COMMIT: `DEFERRABLE INITIALLY DEFERRED`, and a
//! `DEFERRABLE` key a transaction moved with `SET CONSTRAINTS … DEFERRED`.
//!
//! PostgreSQL lets such a transaction write a child before its parent, or
//! delete a parent and put it back, as long as every reference holds when it
//! commits. The clause used to be accepted and ignored: the key was checked
//! at once, so an ORM inserting a cycle of rows, or a bulk loader writing
//! children first, failed here and worked on PostgreSQL.
//!
//! # How
//!
//! Only inside a transaction block (`BEGIN … COMMIT`, or the implicit block of
//! one batch), which the front end opens with [`begin_block`] and closes with
//! [`end_block`]. There, a check of a deferred key that would refuse a write
//! is skipped instead ([`defer`]), and the key is noted. At COMMIT, and at
//! `SET CONSTRAINTS … IMMEDIATE`, each noted key is validated against what
//! the transaction sees then ([`validate`]): one query over the child table
//! for references with no parent. That checks the final state, so a row the
//! transaction removed again, or a savepoint it rolled back, cannot fail it,
//! and a parent deleted under `NO ACTION` and inserted again passes, as in
//! PostgreSQL. `RESTRICT` is never deferred (PostgreSQL's rule).
//!
//! The cost is one scan of the child table per noted key at COMMIT, paid
//! only by a transaction that wrote under a deferred key. The
//! `foreign_keys.deferral` switch ([`set_enabled`]) turns it off: every key
//! is then checked at once, as before.
//!
//! A peer's transaction that is applied ([`begin_applied`]) waits so under
//! every deferrable key.
//!
//! # `DEFERRABLE` keys: UNIQUE, PRIMARY KEY and EXCLUDE
//!
//! One is checked as the statement ends, or at COMMIT where it is deferred.
//! A write that meets its value in another row notes the value ([`put_off`])
//! and goes on; when it is due, the value is looked up as an insert looks it
//! up, and two rows with it refuse the statement or the COMMIT
//! ([`check_keys`]). Only values that met another are looked up.

use std::cell::RefCell;
use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, Ordering};
use rclite::Arc;
use std::sync::LazyLock;

use crate::core::database::Database;
use crate::core::mvcc::transaction::TxId;
use crate::core::rql::foreign_key::{Deferral, ForeignKey};

static ENABLED: AtomicBool = AtomicBool::new(true);

/// Whether deferred keys wait for COMMIT (default on).
pub fn enabled() -> bool {
    ENABLED.load(Ordering::Relaxed)
}

pub fn set_enabled(on: bool) {
    ENABLED.store(on, Ordering::Relaxed);
}

/// A key noted for COMMIT: the child table it is declared on, its name, and
/// whether a child-side write noted it (else only a parent's delete or
/// update did), which decides how a violation is worded.
#[derive(Clone, Debug)]
pub struct Pending {
    pub table: String,
    pub name: String,
    pub child_side: bool,
}

/// A value of a DEFERRABLE key that a write found in another row.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub(crate) struct KeyValue {
    pub table: String,
    /// The key's name.
    pub name: String,
    /// Its columns, each with the value as the check compares it.
    pub values: Vec<(String, Vec<u8>)>,
    /// What is said when two rows have it.
    pub message: String,
}

/// What a block put off.
#[derive(Default)]
pub struct PutOff {
    references: Vec<Pending>,
    keys: HashSet<KeyValue>,
}

impl PutOff {
    pub fn is_empty(&self) -> bool {
        self.references.is_empty() && self.keys.is_empty()
    }
}

/// Whether a DEFERRABLE key was ever seen here: no statement asks for more
/// before.
static ANY_KEY: AtomicBool = AtomicBool::new(false);

pub(crate) fn note_deferrable_key() {
    ANY_KEY.store(true, Ordering::Relaxed);
}

/// Whether a write may have to be run in [`until_its_end`].
pub(crate) fn any_key() -> bool {
    ANY_KEY.load(Ordering::Relaxed)
}

tokio::task_local! {
    /// The values the statement that is run is to look up as it ends.
    static AT_END: RefCell<HashSet<KeyValue>>;
    /// Those of a statement that is run as several writes (a `MERGE`, one
    /// with row triggers), looked up after the last; `None` in a function's
    /// body.
    static TOGETHER: Option<RefCell<HashSet<KeyValue>>>;
}

/// Runs `writes`, which are one statement of a client's, and gives their
/// answer with the values the statement is to be asked of now.
pub(crate) async fn written_together<F: std::future::Future>(writes: F) -> (F::Output, Vec<KeyValue>) {
    TOGETHER
        .scope(Some(RefCell::default()), async {
            let answer = writes.await;
            let keys = TOGETHER.with(|noted| noted.as_ref().map(|noted| noted.take()).unwrap_or_default());
            (answer, keys.into_iter().collect())
        })
        .await
}

/// Runs `body`, a function's: its statements are statements of their own.
pub(crate) fn apart<F: std::future::Future>(body: F) -> impl std::future::Future<Output = F::Output> {
    TOGETHER.scope(None, body)
}

/// Leaves `keys` to the statement the write that met them is a part of;
/// `false` where it is no part of one.
pub(crate) fn left_to_the_whole(keys: &mut Vec<KeyValue>) -> bool {
    TOGETHER
        .try_with(|noted| noted.as_ref().map(|noted| noted.borrow_mut().extend(keys.drain(..))).is_some())
        .unwrap_or(false)
}

/// Whether the statement that is run may yet be refused as it ends.
pub(crate) fn unsettled() -> bool {
    AT_END.try_with(|noted| !noted.borrow().is_empty()).unwrap_or(false)
}

/// Runs `statement`, one attempt of `tx`, and gives its answer with the
/// values it is to be asked of now.
pub(crate) async fn until_its_end<F: std::future::Future>(statement: F) -> (F::Output, Vec<KeyValue>) {
    AT_END
        .scope(RefCell::default(), async {
            let answer = statement.await;
            (answer, AT_END.with(|noted| noted.take().into_iter().collect()))
        })
        .await
}

/// A write of `tx`, a transaction whose top is `top`, meets `value` in
/// another row. `true` when that is looked up later: at COMMIT where the key
/// is deferred, else as the statement ends where it `changes` rows, which
/// may give the value up before then. `in_flight`: the other row is of a
/// transaction that has not ended, which the statement waits for as ever.
pub(crate) fn put_off(
    database: u64,
    top: TxId,
    deferral: Deferral,
    changes: bool,
    in_flight: bool,
    value: impl FnOnce() -> KeyValue,
    name: &str,
) -> bool {
    if !deferral.deferrable() {
        return false;
    }
    if let Some(block) = BLOCKS.lock().get_mut(&(database, top))
        && (block.applied || enabled() && deferred_in(block, name, deferral))
    {
        block.pending.keys.insert(value());
        return true;
    }
    changes && !in_flight && AT_END.try_with(|noted| noted.borrow_mut().insert(value())).is_ok()
}

#[derive(Default)]
struct Block {
    /// `SET CONSTRAINTS ALL …`: deferred or immediate, for every deferrable key.
    all: Option<bool>,
    /// `SET CONSTRAINTS name, … …`, by lower-cased name.
    named: HashMap<String, bool>,
    /// Keys noted for COMMIT, each once.
    pending: PutOff,
    /// It is a transaction of another node that is applied: what it wrote
    /// under a DEFERRABLE key, or a foreign key that is one, is looked at as
    /// it ends, whenever that was there.
    applied: bool,
}

/// Open blocks, by (database, top-level transaction).
static BLOCKS: LazyLock<parking_lot::Mutex<HashMap<(u64, TxId), Block>>> = LazyLock::new(Default::default);

fn key(database: &Database, tx: TxId) -> (u64, TxId) {
    (database.id, database.transactions.top_level(tx))
}

/// A transaction block started: deferred keys may wait for its COMMIT.
pub fn begin_block(database: &Database, tx: TxId) {
    BLOCKS.lock().entry(key(database, tx)).or_default();
}

/// `tx` applies a transaction of another node.
pub(crate) fn begin_applied(database: &Database, tx: TxId) {
    BLOCKS.lock().insert(key(database, tx), Block { applied: true, ..Default::default() });
}

/// Every statement of the transaction `tx` applies was run.
pub(crate) async fn applied(database: &Arc<Database>, tx: TxId) -> Result<(), String> {
    let put_off = take_pending(database, tx);
    end_block(database, tx);
    if put_off.is_empty() {
        return Ok(());
    }
    // (By its owner, as its statements were: a parent is locked for it.)
    crate::core::mvcc::owner::under(
        &database.transactions,
        tx,
        crate::core::mvcc::owner::OwnerKind::Replication,
        validate_all(database, tx, &put_off),
    )
    .await
}

/// The block ended, committed or not: what it noted is forgotten.
pub fn end_block(database: &Database, tx: TxId) {
    BLOCKS.lock().remove(&key(database, tx));
}

/// `tx` ended (`Database::abort_transaction`): its block, when `tx` is the
/// block's own transaction, is forgotten. A savepoint's id names no block,
/// so rolling back to one keeps what its block noted; validating the final
/// rows at COMMIT makes a key noted inside it harmless.
pub fn forget(database_id: u64, tx: TxId) {
    let mut blocks = BLOCKS.lock();
    if !blocks.is_empty() {
        blocks.remove(&(database_id, tx));
    }
}

/// Whether `fk` waits for COMMIT in `tx` now.
fn is_deferred(block: &Block, fk: &ForeignKey) -> bool {
    // (Whether that transaction moved the key is not told: a child written
    // before its parent stopped the stream.)
    block.applied && fk.deferral.deferrable() || deferred_in(block, &fk.name, fk.deferral)
}

fn deferred_in(block: &Block, name: &str, deferral: Deferral) -> bool {
    if !deferral.deferrable() {
        return false;
    }
    if let Some(mode) = block.named.get(&name.to_ascii_lowercase()) {
        return *mode;
    }
    block.all.unwrap_or(deferral.initially_deferred())
}

/// Whether a check of `fk` made now in `tx` would wait for COMMIT.
pub fn waits(database: &Database, tx: TxId, fk: &ForeignKey) -> bool {
    enabled()
        && fk.deferral.deferrable()
        && BLOCKS.lock().get(&key(database, tx)).is_some_and(|block| is_deferred(block, fk))
}

/// A check of `fk` (declared on `table`, the child) would refuse a write of
/// `tx`. `true` when the key is deferred in an open block: the check is
/// skipped, and the key is validated at COMMIT. `false` otherwise: the caller
/// refuses the write, as it always did.
pub fn defer(database: &Database, tx: TxId, table: &str, fk: &ForeignKey) -> bool {
    note(database, tx, table, fk, true)
}

/// [`defer`] for a parent's `NO ACTION` delete or update: a violation it
/// leaves is worded as PostgreSQL words a parent's ("update or delete on
/// table … is still referenced").
pub fn defer_parent(database: &Database, tx: TxId, child_table: &str, fk: &ForeignKey) -> bool {
    note(database, tx, child_table, fk, false)
}

fn note(database: &Database, tx: TxId, table: &str, fk: &ForeignKey, child_side: bool) -> bool {
    if !enabled() || !fk.deferral.deferrable() {
        return false;
    }
    let mut blocks = BLOCKS.lock();
    let Some(block) = blocks.get_mut(&key(database, tx)) else {
        return false;
    };
    if !is_deferred(block, fk) {
        return false;
    }
    match block
        .pending
        .references
        .iter_mut()
        .find(|p| p.table.eq_ignore_ascii_case(table) && p.name.eq_ignore_ascii_case(&fk.name))
    {
        Some(p) => p.child_side |= child_side,
        None => block.pending.references.push(Pending { table: table.to_string(), name: fk.name.clone(), child_side }),
    }
    true
}

/// `SET CONSTRAINTS {ALL | names} {DEFERRED | IMMEDIATE}`. `None` when `tx`
/// is in no block (PostgreSQL warns and does nothing). Otherwise the noted
/// keys that became immediate, which the caller validates now
/// ([`validate_all`]): PostgreSQL checks them as the statement runs.
pub fn set_constraints(database: &Database, tx: TxId, names: Option<&[String]>, deferred: bool) -> Option<PutOff> {
    let mut blocks = BLOCKS.lock();
    let block = blocks.get_mut(&key(database, tx))?;
    match names {
        None => {
            block.all = Some(deferred);
            block.named.clear();
        }
        Some(names) => {
            for name in names {
                block.named.insert(name.to_ascii_lowercase(), deferred);
            }
        }
    }
    if deferred {
        return Some(PutOff::default());
    }
    let named = |name: &str| names.is_none_or(|names| names.iter().any(|n| n.eq_ignore_ascii_case(name)));
    let pending = std::mem::take(&mut block.pending);
    let (references, later) = pending.references.into_iter().partition(|p| named(&p.name));
    let (keys, later_keys) = pending.keys.into_iter().partition(|k| named(&k.name));
    block.pending = PutOff { references: later, keys: later_keys };
    Some(PutOff { references, keys })
}

/// The keys noted for COMMIT, taken.
pub fn take_pending(database: &Database, tx: TxId) -> PutOff {
    BLOCKS.lock().get_mut(&key(database, tx)).map(|b| std::mem::take(&mut b.pending)).unwrap_or_default()
}

/// Validates each noted key; the first violation, worded as PostgreSQL words
/// a deferred one, is the error.
pub async fn validate_all(database: &Arc<Database>, tx: TxId, put_off: &PutOff) -> Result<(), String> {
    check_keys(database, tx, put_off.keys.iter()).await?;
    for p in &put_off.references {
        validate(database, tx, &p.table, &p.name, p.child_side).await?;
    }
    Ok(())
}

/// Whether `table` has a value that a block of `tx` looks up at its COMMIT:
/// what it is asked of may not be changed meanwhile (PostgreSQL's "pending
/// trigger events").
pub(crate) fn has_pending_key(database: &Database, tx: TxId, table: &str) -> bool {
    any_key()
        && BLOCKS.lock().get(&key(database, tx)).is_some_and(|b| b.pending.keys.iter().any(|k| k.table.eq_ignore_ascii_case(table)))
}

/// The values of `table` that `tx`, which applies a transaction of another
/// node, was to look up as it ends, looked up now: that node had none left as
/// it came to change the table, or it would have refused to.
pub(crate) async fn settle_applied(database: &Arc<Database>, tx: TxId, table: &str) -> Result<(), String> {
    let now: HashSet<KeyValue> = match BLOCKS.lock().get_mut(&key(database, tx)) {
        Some(block) if block.applied => {
            let all = std::mem::take(&mut block.pending.keys);
            let (now, later): (HashSet<_>, HashSet<_>) = all.into_iter().partition(|k| k.table.eq_ignore_ascii_case(table));
            block.pending.keys = later;
            now
        }
        _ => return Ok(()),
    };
    check_keys(database, tx, now.iter()).await
}

/// Refuses each of `keys` that two rows have, as `tx` sees them. A row of a
/// transaction that has not ended is waited for, as an insert waits for it.
pub(crate) async fn check_keys<'a>(database: &Arc<Database>, tx: TxId, keys: impl Iterator<Item = &'a KeyValue>) -> Result<(), String> {
    use crate::core::rql::conflict_wait::{Pacing, Pause, Site, capture};
    for key in keys {
        let mut pacing = Pacing::new(Site::Block);
        loop {
            crate::core::cancel::go_on()?;
            // (One that was dropped since has nothing left to hold.)
            let Some(crate::core::database::Relation::Plain(table)) = database.relation(&key.table) else { break };
            let (held, met) = capture(table.key_held_twice(&key.name, &key.values, tx)).await;
            let refused = match held {
                Ok(None) => break,
                Ok(Some(said)) => {
                    let message = if said.is_empty() { key.message.clone() } else { said };
                    crate::core::rql::failing_row::note_table(&message, &key.table);
                    return Err(message);
                }
                Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => e.to_string(),
                Err(e) => return Err(e.to_string()),
            };
            match pacing.pause(database, database.row_locks.owner_of(tx), met.blocker, 12).await {
                Pause::Retry => {}
                Pause::GiveUp => return Err(refused.trim_end_matches(TABLE_RETRYABLE).to_string()),
                Pause::Fail(message) => return Err(message),
            }
        }
    }
    Ok(())
}

/// What ends the message of a conflict that is to be tried again.
const TABLE_RETRYABLE: &str =
    crate::core::row::table::Table::<crate::core::storage_providers::backend::DbStorageProvider>::CONFLICT_RETRYABLE;

fn ident(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

/// Whether every row of `table` that references through key `name` finds its
/// parent, as `tx` sees them. A key or table dropped since it was noted has
/// nothing left to hold.
pub async fn validate(database: &Arc<Database>, tx: TxId, table: &str, name: &str, child_side: bool) -> Result<(), String> {
    let Some(view) = database.schema_view(table) else {
        return Ok(());
    };
    let Some(fk) = view
        .schema()
        .foreign_keys
        .iter()
        .find(|f| !f.is_deleted && f.name.eq_ignore_ascii_case(name))
        .cloned()
    else {
        return Ok(());
    };
    drop(view);
    let fk = crate::core::rql::declared_partitions::onto_the_parent(database, table, &fk, tx).await?.unwrap_or(fk);
    // The tables that hold the parent's rows: a declared parent's partitions.
    let holders: Vec<String> = match crate::core::rql::declared_partitions::partitions_now(database, &fk.parent_table, tx).await? {
        Some(partitions) => partitions,
        None => vec![fk.parent_table.clone()],
    };
    // Worded as PostgreSQL words the check that fails at COMMIT, the key's
    // values (`shown`, text) in the detail part pgwire sends as DETAIL.
    let violation = |shown: Option<String>| {
        // The key by the columns of the table the message is about.
        let columns = if child_side { fk.column_list() } else { fk.parent_column_list() };
        let key = shown.map(|v| format!("({columns})=({v})"));
        if child_side {
            match key {
                Some(k) => format!(
                    "insert or update on table \"{}\" violates foreign key constraint \"{}\": key {} is not present in table \"{}\"",
                    table, fk.name, k, fk.parent_table
                ),
                None => format!(
                    "insert or update on table \"{}\" violates foreign key constraint \"{}\": a key in ({}) is not present in table \"{}\"",
                    table, fk.name, fk.column_list(), fk.parent_table
                ),
            }
        } else {
            match key {
                Some(k) => format!(
                    "update or delete on table \"{}\" violates foreign key constraint \"{}\" on table \"{}\": key {} is still referenced from table \"{}\"",
                    fk.parent_table, fk.name, table, k, table
                ),
                None => format!(
                    "update or delete on table \"{}\" violates foreign key constraint \"{}\" on table \"{}\"",
                    fk.parent_table, fk.name, table
                ),
            }
        }
    };
    let count = |sql: String| async move {
        crate::core::rql::executor::run_statement_affected(&sql, database, tx).await
    };
    let child = ident(table);
    let parent = match holders.as_slice() {
        [one] => ident(one),
        [] => ident(&fk.parent_table),
        several => {
            let columns = fk.parent_columns.iter().map(|c| ident(c)).collect::<Vec<_>>().join(", ");
            let each: Vec<String> = several.iter().map(|h| format!("SELECT {columns} FROM {}", ident(h))).collect();
            format!("({})", each.join(" UNION ALL "))
        }
    };
    let all_set = fk.columns.iter().map(|c| format!("c.{} IS NOT NULL", ident(c))).collect::<Vec<_>>().join(" AND ");

    // The parents found, key-share locked to COMMIT as an immediate check
    // locks them, against the distinct keys the children hold.
    let listed = |columns: &[String]| columns.iter().map(|c| ident(c)).collect::<Vec<_>>().join(", ");
    let (c, p) = (listed(&fk.columns), listed(&fk.parent_columns));
    let set = fk.columns.iter().map(|c| format!("{} IS NOT NULL", ident(c))).collect::<Vec<_>>().join(" AND ");
    let of = if fk.is_composite() { format!("({p})") } else { p.clone() };
    let mut locked = Ok(0);
    for holder in &holders {
        let held = ident(holder);
        let found = count(format!("SELECT {p} FROM {held} WHERE {of} IN (SELECT {c} FROM {child} WHERE {set}) FOR KEY SHARE")).await;
        locked = locked.and_then(|before| found.map(|found| before + found));
    }
    let wanted = count(format!("SELECT DISTINCT {c} FROM {child} WHERE {set}")).await;
    match (locked, wanted) {
        // (What MATCH FULL asks of a key partly NULL is asked below.)
        (Ok(locked), Ok(wanted)) if locked >= wanted && !(fk.match_full && fk.is_composite()) => return Ok(()),
        // Short: the query below names the key.
        (Ok(_), Ok(_)) => {}
        (Err(e), _) | (_, Err(e)) => {
            log::warn!("deferred foreign key \"{}\" checked without locking its parents: {}", fk.name, e);
        }
    }

    // Children whose whole key is set and finds no parent.
    let on = fk
        .columns
        .iter()
        .zip(&fk.parent_columns)
        .map(|(c, p)| format!("p.{} = c.{}", ident(p), ident(c)))
        .collect::<Vec<_>>()
        .join(" AND ");
    let first_parent = ident(fk.parent_columns.first().map(String::as_str).unwrap_or(""));
    // The first such key, as text (`a, b` for a composite one), for the
    // message's detail.
    let shown = fk
        .columns
        .iter()
        .map(|c| format!("(c.{})::text", ident(c)))
        .collect::<Vec<_>>()
        .join(" || ', ' || ");
    let orphan = crate::core::rql::executor::first_text(
        &format!("SELECT {shown} FROM {child} c LEFT JOIN {parent} p ON {on} WHERE {all_set} AND p.{first_parent} IS NULL LIMIT 1"),
        database,
        tx,
    )
    .await
    .map_err(|e| format!("foreign key \"{}\" could not be checked: {}", fk.name, e))?;
    if orphan.is_some() {
        return Err(violation(orphan));
    }
    // MATCH FULL: a key partly NULL holds nowhere.
    if fk.match_full && fk.is_composite() {
        let some_null = fk.columns.iter().map(|c| format!("c.{} IS NULL", ident(c))).collect::<Vec<_>>().join(" OR ");
        let some_set = fk.columns.iter().map(|c| format!("c.{} IS NOT NULL", ident(c))).collect::<Vec<_>>().join(" OR ");
        let mixed = count(format!("SELECT 1 FROM {child} c WHERE ({some_null}) AND ({some_set}) LIMIT 1"))
            .await
            .map_err(|e| format!("foreign key \"{}\" could not be checked: {}", fk.name, e))?;
        if mixed > 0 {
            return Err(format!(
                "insert or update on table \"{}\" violates foreign key constraint \"{}\": MATCH FULL does not allow \
                 mixing of null and nonnull key values",
                table, fk.name
            ));
        }
    }
    Ok(())
}

/// `names`, and what the partitions of a partitioned table call its keys of
/// those names: each partition's is a key of its own here.
pub async fn with_partitions(database: &Arc<Database>, names: &[String]) -> Result<Vec<String>, String> {
    use crate::core::rql::declared_partitions as dp;
    let mut out = names.to_vec();
    if !database.has_table(dp::PART_TABLE) {
        return Ok(out);
    }
    dp::know_partitions(database).await?;
    let mut keys: Vec<(String, ForeignKey)> = Vec::new();
    database.each_schema(|table, schema| {
        keys.extend(schema.foreign_keys.iter().filter(|f| !f.is_deleted && f.deferral.deferrable()).map(|f| (table.to_string(), f.clone())));
    });
    // Those of the names, whose tables' partitions are looked for; a
    // partition may have partitions.
    let named = |f: &ForeignKey| names.iter().any(|n| n.eq_ignore_ascii_case(&f.name));
    let mut found: Vec<usize> = (0..keys.len()).filter(|i| named(&keys[*i].1)).collect();
    let mut at = 0;
    while at < found.len() {
        let (parent, key) = &keys[found[at]];
        at += 1;
        if !database.declared_partitions.contains(parent) {
            continue;
        }
        for (i, (table, fk)) in keys.iter().enumerate() {
            let same = dp::same_columns(fk, key)
                && (fk.parent_table.eq_ignore_ascii_case(&key.parent_table) || fk.parent_table.eq_ignore_ascii_case(table));
            if same && !found.contains(&i) && dp::noted_parent(database, table).is_some_and(|of| of.eq_ignore_ascii_case(parent)) {
                out.push(fk.name.clone());
                found.push(i);
            }
        }
    }
    let mut unique: Vec<(String, String, Vec<String>)> = Vec::new();
    database.each_schema(|table, schema| {
        let deferrable = schema.unique_keys.iter().filter(|k| !k.is_deleted && k.deferral.deferrable());
        unique.extend(deferrable.map(|k| (table.to_string(), k.name.clone(), k.columns.clone())));
    });
    let mut found: Vec<usize> = (0..unique.len()).filter(|i| names.iter().any(|n| n.eq_ignore_ascii_case(&unique[*i].1))).collect();
    let mut at = 0;
    while at < found.len() {
        let (parent, _, columns) = &unique[found[at]];
        at += 1;
        for (i, (table, name, own)) in unique.iter().enumerate() {
            let same = own.len() == columns.len() && own.iter().zip(columns).all(|(a, b)| a.eq_ignore_ascii_case(b));
            if same && !found.contains(&i) && dp::noted_parent(database, table).is_some_and(|of| of.eq_ignore_ascii_case(parent)) {
                out.push(name.clone());
                found.push(i);
            }
        }
    }
    Ok(out)
}

/// The names a `SET CONSTRAINTS name, …` lists, checked as PostgreSQL checks
/// them before acting: a foreign key that is not `DEFERRABLE`, or another
/// constraint (a key or index of the name) that is not, is
/// 42809 "constraint … is not deferrable"; a name nothing holds is 42704.
pub fn check_named(database: &Database, names: &[String]) -> Result<(), (&'static str, String)> {
    for name in names {
        let mut deferrable = false;
        let mut other = false;
        database.each_schema(|table, schema| {
            if table.starts_with(crate::core::database::block_ddl::ASIDE_PREFIX) {
                return;
            }
            for fk in schema.foreign_keys.iter().filter(|f| !f.is_deleted && f.name.eq_ignore_ascii_case(name)) {
                if fk.deferral.deferrable() {
                    deferrable = true;
                } else {
                    other = true;
                }
            }
            if crate::core::rql::unique_key::deferral_of(schema, name).deferrable() {
                deferrable = true;
                return;
            }
            let pkey = format!("{}_pkey", schema.name);
            if pkey.eq_ignore_ascii_case(name)
                || schema.secondary_indexes.iter().any(|i| !i.is_deleted && i.name.eq_ignore_ascii_case(name))
            {
                other = true;
            }
        });
        if deferrable {
            continue;
        }
        if other {
            return Err(("42809", format!("constraint \"{name}\" is not deferrable")));
        }
        return Err(("42704", format!("constraint \"{name}\" does not exist")));
    }
    Ok(())
}
