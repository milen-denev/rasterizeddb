//! An entry's writes to a column-only table, and the locks under which an
//! entry meets this member's own work.
//!
//! **Its rows.** The table has no key, so the rows an entry deletes are named
//! by what they held ([`Op::DeleteRows`](super::capture::Op)). They are kept
//! until the entry ends or changes the schema and then found in one look at
//! the table: which of two equal rows goes, or whether a row the same entry
//! wrote is taken for the one it deleted, is all the same.
//!
//! **Under a key** the row that goes has to be gone before the one that
//! takes its key comes, and one entry may delete a key and write it again
//! more than once. So the rows it writes into a table with a key are kept
//! until then too: what it both wrote and deleted is left out
//! (`named::apart`), the rest goes, and then comes.
//!
//! **What moves its rows here.** A member keeps its rows where it likes: its
//! own movers put them into row groups, on a follower as on the leader. An
//! entry holds the table in ROW EXCLUSIVE to its commit, as a statement does,
//! which the movers' SHARE excludes. The one mover that works beside writers
//! may hold a row the entry deletes: it is waited for, and the entry begins
//! again.
//!
//! **A layout that is not decided.** Under certified replication a session
//! here may have changed a table's schema in a transaction that is not
//! through. Rows written into that layout would be lost with it, or lie in it
//! wrongly: the entry waits until the transaction is undone. It never
//! commits: its write set clashes with every row written to the table
//! (`certify::layout_key`).

use std::collections::HashMap;
use std::time::Duration;

use rclite::Arc;

use super::capture::{Image, Op, RowBound, RowDigest};
use super::certified;
use crate::core::database::Database;
use crate::core::mvcc::owner::{self, LockOwner, OwnerKind};
use crate::core::mvcc::table_locks::TableMode;
use crate::core::mvcc::TxId;

/// How often a wait is looked at again, and how often it is told of.
const LOOK: Duration = Duration::from_millis(2);
const ASK: Duration = Duration::from_millis(100);
const TELL: Duration = Duration::from_secs(10);

/// What one try of an entry does to column-only tables.
pub(super) struct Rows<'a> {
    db: &'a Arc<Database>,
    tx: TxId,
    /// Whether a table it writes is column-only (and held), by name.
    held: HashMap<String, bool>,
    /// The rows to delete, not looked for yet.
    #[allow(clippy::type_complexity)]
    gone: Vec<(&'a str, &'a [RowDigest], &'a [RowBound])>,
    /// The rows to write into column-only tables with a key, and by name
    /// whether a table is one, as the schema is now.
    come: Vec<(&'a str, Vec<&'a Image>)>,
    keyed: HashMap<&'a str, bool>,
}

impl<'a> Rows<'a> {
    pub(super) fn new(db: &'a Arc<Database>, tx: TxId) -> Rows<'a> {
        Rows { db, tx, held: HashMap::new(), gone: Vec::new(), come: Vec::new(), keyed: HashMap::new() }
    }

    /// Before a row is written to `table`: a column-only one is held from
    /// here to the transaction's end, and under certified replication any. A
    /// schema change of this member otherwise began between the look at who
    /// holds it ([`past_layouts`]) and the write, and when it gave way its
    /// undo put back the table without the entry's row.
    pub(super) async fn hold(&mut self, table: &str) -> Result<(), String> {
        if self.held.contains_key(table) {
            return Ok(());
        }
        let only = self.db.schema_view(table).is_some_and(|v| v.schema().special.is_column_only());
        if only || (certified::enabled() && !table.starts_with("__rdb_")) {
            let (db, tx) = (self.db, self.tx);
            let asked = owner::under(&db.transactions, tx, OwnerKind::Block, async {
                Box::pin(db.table_for(table, owner::current(), TableMode::RowExclusive)).await.map(drop)
            });
            let mut asked = std::pin::pin!(asked);
            let begun = tokio::time::Instant::now();
            let mut told = begun;
            loop {
                tokio::select! {
                    biased;
                    done = &mut asked => break done?,
                    _ = tokio::time::sleep(ASK) => {
                        if certified::enabled() {
                            give_way(db, tx, table);
                        }
                        if told.elapsed() >= TELL {
                            told = tokio::time::Instant::now();
                            log::warn!(
                                "raft apply: \"{table}\" is held by another transaction of this member; the entry has waited {} s for it",
                                begun.elapsed().as_secs()
                            );
                        }
                    }
                }
            }
        }
        self.held.insert(table.to_string(), only);
        Ok(())
    }

    /// The rows `rows` of `table` are to go: when the entry's writes are in.
    pub(super) fn delete(&mut self, table: &'a str, rows: &'a [RowDigest], bounds: &'a [RowBound]) {
        self.gone.push((table, rows, bounds));
    }

    /// Whether `row`, to be written to `table`, is kept until the entry's
    /// deletions are done: the table is column-only and has a key.
    pub(super) fn keep(&mut self, table: &'a str, row: &'a Image) -> bool {
        let db = self.db;
        let keyed = *self.keyed.entry(table).or_insert_with(|| {
            db.schema_view(table).is_some_and(|v| v.schema().special.is_column_only() && super::capture::has_key(v.schema()))
        });
        if keyed {
            match self.come.iter_mut().find(|(t, _)| *t == table) {
                Some((_, rows)) => rows.push(row),
                None => self.come.push((table, vec![row])),
            }
        }
        keyed
    }

    /// Deletes what is to go and writes what was kept. Before a schema
    /// change of the entry's, and at its end.
    pub(super) async fn flush(&mut self) -> Result<(), String> {
        let mut come = std::mem::take(&mut self.come);
        for (table, rows, bounds) in std::mem::take(&mut self.gone) {
            self.hold(table).await?;
            match come.iter_mut().find(|(t, _)| *t == table) {
                Some((_, kept)) => {
                    let (rows, left) = self.apart(table, rows, std::mem::take(kept))?;
                    *kept = left;
                    self.delete_now(table, &rows, bounds).await?;
                }
                None => self.delete_now(table, rows, bounds).await?,
            }
        }
        for (table, rows) in come {
            self.write_now(table, &rows).await?;
        }
        // (A schema change may add a key, or take the last.)
        self.keyed.clear();
        Ok(())
    }

    #[cfg(feature = "columnar")]
    fn apart(&self, table: &str, rows: &[RowDigest], come: Vec<&'a Image>) -> Result<(Vec<RowDigest>, Vec<&'a Image>), String> {
        let target = self.db.relation(table);
        let Some(crate::core::database::relation::Relation::Plain(target)) = target else {
            return Err(format!("{table} is no column-only table here (schemas diverged)"));
        };
        Ok(crate::core::columnar::store::named::apart(&*target, rows, come))
    }

    #[cfg(not(feature = "columnar"))]
    fn apart(&self, table: &str, _rows: &[RowDigest], _come: Vec<&'a Image>) -> Result<(Vec<RowDigest>, Vec<&'a Image>), String> {
        Err(format!("{table} is a column-only table, which this build does not have"))
    }

    /// Writes the rows that were kept for `table`.
    async fn write_now(&self, table: &str, rows: &[&Image]) -> Result<(), String> {
        let work = async {
            for row in rows {
                super::raft_apply::insert(self.db, table, row, self.tx).await?;
            }
            Ok::<(), String>(())
        };
        let (done, met) = crate::core::rql::conflict_wait::capture(Box::pin(work)).await;
        match done {
            Ok(()) => Ok(()),
            Err(e) => Err(self.past_mover(e, met.blocker).await),
        }
    }

    /// `message`, of a write that met transaction `by` of this member. A
    /// mover ends by itself and is waited for: the entry begins again and
    /// finds its rows where they are then.
    async fn past_mover(&self, mut message: String, by: Option<TxId>) -> String {
        let Some(by) = by else { return message };
        #[cfg(feature = "columnar")]
        while crate::core::columnar::store::carried::is_mover(self.db.id, by) && self.db.transactions.unfinished(by) {
            tokio::time::sleep(LOOK).await;
        }
        // (Named, a certified entry has it give way.)
        if !message.contains("(transaction ") {
            message.push_str(&format!(" (transaction {by} got there first)"));
        }
        message
    }

    #[cfg(feature = "columnar")]
    async fn delete_now(&self, table: &str, rows: &[RowDigest], bounds: &[RowBound]) -> Result<(), String> {
        use crate::core::columnar::store::named;
        use crate::core::database::relation::Relation;
        use crate::core::rql::conflict_wait;
        let target = match self.db.relation(table) {
            Some(Relation::Plain(t)) if t.schema.special.is_column_only() => t,
            Some(_) => return Err(format!("{table} is no column-only table here (schemas diverged)")),
            None => return Err(format!("{table} does not exist here (schemas diverged)")),
        };
        let (done, met) = conflict_wait::capture(Box::pin(named::delete_named(&target, rows, bounds, self.tx))).await;
        let Err(e) = done else { return Ok(()) };
        let mut message = format!("{table}: {e}");
        // A member that led before this entry may still be committing one of
        // its own, whose rows are seen only then. Nothing is missing until
        // that is through.
        if e.to_string().ends_with(named::DIVERGED) && settling().await {
            message.push_str(" (could not serialize access: this member was still committing an entry of its own)");
        }
        Err(self.past_mover(message, met.blocker).await)
    }

    #[cfg(not(feature = "columnar"))]
    async fn delete_now(&self, table: &str, _rows: &[RowDigest], _bounds: &[RowBound]) -> Result<(), String> {
        Err(format!("{table} is a column-only table, which this build does not have"))
    }

    /// The entry is committed: rows that came to wait in a table's row files
    /// go into its row groups when there are enough of them.
    pub(super) async fn committed(&self) {
        #[cfg(feature = "columnar")]
        for (table, _) in self.held.iter().filter(|(_, only)| **only) {
            if let Some(crate::core::database::relation::Relation::Plain(t)) = self.db.relation(table)
                && crate::core::columnar::store::waiting(&*t).await.is_some()
            {
                crate::pgwire::declared_partition_statements::analytics::move_waiting_soon(self.db.clone(), table.clone());
            }
        }
    }
}

/// Leader mode: whether an own entry was still being committed here; it is
/// waited for, though not for ever. (Under certified replication an entry
/// begins after them.)
#[cfg(feature = "columnar")]
async fn settling() -> bool {
    const MOST: Duration = Duration::from_secs(10);
    let settled = || super::raft_apply::settled_through(u64::MAX - 1);
    if certified::enabled() || settled() {
        return false;
    }
    let begun = tokio::time::Instant::now();
    while !settled() && begun.elapsed() < MOST {
        tokio::time::sleep(LOOK).await;
    }
    true
}

/// Certified replication: waits until no other transaction of this member
/// holds a table `ops` writes rows to in ACCESS EXCLUSIVE. One that changed
/// the schema there cannot commit any more and is given up; its session
/// undoes the change and lets go of the table.
pub(super) async fn past_layouts(db: &Database, ops: &[Op], tx: TxId) {
    if !certified::enabled() {
        return;
    }
    let mut tables: Vec<&str> = ops
        .iter()
        .filter_map(|op| match op {
            Op::Insert { table, .. } | Op::Delete { table, .. } | Op::Update { table, .. } | Op::DeleteRows { table, .. } => {
                Some(table.as_str())
            }
            Op::Ddl { .. } => None,
        })
        .collect();
    tables.sort_unstable();
    tables.dedup();
    for table in tables {
        let begun = tokio::time::Instant::now();
        let mut told = begun;
        while let Some(by) = undecided_layout(db, tx, table) {
            if told.elapsed() >= TELL {
                told = tokio::time::Instant::now();
                log::warn!(
                    "certified replication: \"{table}\" is held by transaction {by} of this member, whose schema change is not undone \
                     yet; the entry has waited {} s for it",
                    begun.elapsed().as_secs()
                );
            }
            tokio::time::sleep(LOOK).await;
        }
    }
}

/// Has who keeps the entry's `tx` from `table` let go of it, if it is a
/// transaction whose own entry comes later in the log: it waits for its
/// verdict, and that would wait for this one.
fn give_way(db: &Database, tx: TxId, table: &str) {
    let Some(me) = LockOwner::block(db.transactions.top_level(tx)) else { return };
    if let Some(by) = db.row_locks.table_locks().conflicting_holder(me, table, TableMode::RowExclusive)
        && (certified::is_waiting(db, by.id()) || certified::changes_schema(db, by.id()))
    {
        certified::doom_transaction(db, by.id());
    }
}

/// Who has changed the layout of `table`, holding it in ACCESS EXCLUSIVE,
/// beside the entry's `tx`: given up.
fn undecided_layout(db: &Database, tx: TxId, table: &str) -> Option<TxId> {
    let me = LockOwner::block(db.transactions.top_level(tx))?;
    let locks = db.row_locks.table_locks();
    let by = locks.conflicting_holder(me, table, TableMode::RowExclusive)?;
    if !locks.holds(by, table).contains(TableMode::AccessExclusive) {
        return None;
    }
    // Aborted, it still holds the table until the change is undone: long
    // enough, perhaps, for its outcome to be forgotten. Not known, it is
    // waited for: nobody holds the table for ever.
    use crate::core::mvcc::TxOutcome;
    let root = by.id();
    let aborted = !matches!(db.transactions.recorded_outcome(root), Ok(TxOutcome::InProgress | TxOutcome::Committed));
    if !aborted && db.block_ddl_len(root) == 0 && !certified::changes_schema(db, root) {
        return None;
    }
    certified::doom_transaction(db, root);
    Some(root)
}
