//! Logical change stream (docs/logical-replication.md).
//!
//! Every row a writing transaction stamps is recorded at the storage layer
//! (insert: the new image; delete: the old one; update: both), beside the
//! Raft capture and independent of it, with the layout its table had then
//! ([`Layout`]). At commit the family's ops are decoded by those layouts
//! into text tuples and handed, in commit order, to every replication slot
//! of the database; a slot's consumer (the `pgoutput` walsender, or
//! `pg_logical_slot_get_changes`) reads them from there.
//!
//! Dormant without a slot: one relaxed load per stamped row and per commit,
//! and nothing else. With a slot, in-place writes are off for its database
//! (as under Raft), so every update passes the capture site.
//!
//! Two kinds of slot:
//!
//! - **durable** (the default, as in PostgreSQL): kept in the database's
//!   directory with its confirmed position, and its database's committed
//!   transactions spooled to disk before their commits are visible
//!   (`cdc_spool`). It survives a restart and a crash, at its confirmed
//!   position; a consumer that falls further behind than the memory budget
//!   ([`set_slot_budget`]) reads from the spool rather than losing the
//!   slot. Its cost: a write and a (shared) fsync per streamed commit.
//! - **temporary** (`CREATE_REPLICATION_SLOT … TEMPORARY`, or the third
//!   argument of `pg_create_logical_replication_slot`, and every slot of a
//!   database in memory): memory only, as in version 1. It is gone at a
//!   restart, and invalidated ("lost") when its consumer falls further
//!   behind than the budget, as PostgreSQL does with
//!   `max_slot_wal_keep_size`. No spool, no fsync.
//!
//! `TRUNCATE` and schema changes are not streamed; a table's `Relation`
//! message is sent again when its columns or its name change, also within
//! one transaction.

use std::collections::{BTreeMap, VecDeque};
use std::io;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, LazyLock, Mutex};

use crate::core::cdc_large::{self, Changes, Merged, Stored, StoredReader, Whole};
use crate::core::cdc_spool::{self, Cursor, Spool, StoredSlot};

use dashmap::DashMap;

use crate::core::db_type::DbType;
use crate::core::mvcc::TxId;
use crate::core::row::schema::TableSchema;

/// A row as stored: `(write_order, type byte, bytes)` per column.
pub type Image = Vec<(u32, u8, Vec<u8>)>;

/// A stamped row, as captured.
#[derive(Clone)]
pub enum Raw {
    Insert { new: Image },
    Delete { old: Image },
    Update { old: Image, new: Image },
}

/// A table as it was when a row of it was written: what the row's image is
/// decoded by at the commit, whatever the transaction does to the table
/// before that. An open table has one and never another, since a schema
/// change opens it anew.
#[derive(Debug)]
pub struct Layout {
    rel: Arc<RelationDesc>,
    /// The relation's columns, as they are stored.
    cells: Vec<Cell>,
    /// Its rows are told to no slot.
    internal: bool,
}

#[derive(Debug)]
struct Cell {
    write_order: u64,
    /// The column that says whether this one is `NULL`.
    null: Option<u64>,
    kind: DbType,
    scale: Option<u32>,
}

impl Layout {
    pub fn of(schema: &TableSchema) -> Layout {
        use crate::core::rql::nullable::{flag_field, visible_fields};
        use crate::core::rql::type_modifier::TextTypmod;
        let cells = visible_fields(&schema.fields)
            .iter()
            .map(|f| Cell {
                write_order: f.write_order,
                null: flag_field(&f.name, &schema.fields).map(|flag| flag.write_order),
                // (Kept without its blanks, which a `SELECT` gives back.)
                kind: match f.text_typmod() {
                    Some(TextTypmod::Bpchar(n)) if f.db_type == DbType::STRING => DbType::bpchar(n),
                    _ => f.literal_type(),
                },
                scale: f.scale,
            })
            .collect();
        Layout { rel: Arc::new(describe(schema)), cells, internal: internal(&schema.name) }
    }

    /// An image's visible columns as text, in the order [`describe`] lists
    /// them.
    fn decode(&self, image: &Image) -> Tuple {
        let stored = |write_order: u64| image.iter().find(|(wo, _, _)| u64::from(*wo) == write_order).map(|(_, _, b)| b.as_slice());
        self.cells
            .iter()
            .map(|cell| {
                if cell.null.and_then(stored).is_some_and(crate::core::rql::nullable::flag_is_set) {
                    return None;
                }
                crate::pgwire::format_column_text_scaled(cell.kind.clone(), stored(cell.write_order)?, cell.scale)
            })
            .collect()
    }

    /// `raw`, a change of this table told as one of `rel`, as text: a
    /// `timestamptz` in UTC, not in the zone of the session that commits.
    fn change(&self, rel: Arc<RelationDesc>, raw: &Raw) -> Change {
        crate::core::session_zone::in_utc(|| match raw {
            Raw::Insert { new } => Change::Insert { rel, new: self.decode(new) },
            Raw::Delete { old } => Change::Delete { rel, old: self.decode(old) },
            Raw::Update { old, new } => Change::Update { rel, old: self.decode(old), new: self.decode(new) },
        })
    }

    /// A table of text columns stored in their order.
    #[cfg(test)]
    fn of_text(rel: RelationDesc) -> Arc<Layout> {
        let cell = |i: usize| Cell { write_order: i as u64, null: None, kind: DbType::STRING, scale: None };
        Arc::new(Layout { cells: (0..rel.columns.len()).map(cell).collect(), rel: Arc::new(rel), internal: false })
    }
}

/// The slots alive in this process, over every database.
static SLOT_COUNT: AtomicUsize = AtomicUsize::new(0);
static SEQ: AtomicU64 = AtomicU64::new(0);
/// `(database id, writing transaction)` → its ops with their order.
static BUFFER: LazyLock<DashMap<(u64, TxId), Changes>> = LazyLock::new(DashMap::new);
/// Slots by database and name. Names are unique in the process, as in a
/// PostgreSQL cluster ([`name_taken`]), except where the databases are
/// different customers': there each has names of its own.
static SLOTS: LazyLock<DashMap<(u64, String), Arc<Slot>>> = LazyLock::new(DashMap::new);
/// What a slot may hold before it is invalidated, in bytes.
static SLOT_BUDGET: AtomicUsize = AtomicUsize::new(256 << 20);
/// The spool of each database with a durable slot.
static SPOOLS: LazyLock<DashMap<u64, Arc<Spool>>> = LazyLock::new(DashMap::new);
/// What each transaction prepared for a second phase waits with, by database
/// and first id: its changes in a file ([`keep_prepared`]), `Err` where a
/// start could not read that, and `None` where they are in [`BUFFER`] still.
static KEPT: LazyLock<DashMap<(u64, TxId), KeptChanges>> = LazyLock::new(DashMap::new);
type KeptChanges = Option<Result<Stored, String>>;
/// Per database, the highest position handed to its slots: every position
/// at or below it is decided (handed over, or given up).
static RELEASED: LazyLock<DashMap<u64, u64>> = LazyLock::new(DashMap::new);

fn released(database: u64) -> u64 {
    RELEASED.get(&database).map_or(0, |r| *r)
}

/// Whether any slot exists: what the capture sites ask first.
#[inline]
pub fn active() -> bool {
    SLOT_COUNT.load(Ordering::Relaxed) != 0
}

/// Sets what one slot may hold in memory before it is invalidated.
pub fn set_slot_budget(bytes: usize) {
    SLOT_BUDGET.store(bytes.max(1 << 20), Ordering::Relaxed);
}

/// Slots per database: what a stamped row asks, one lookup.
static PER_DATABASE: LazyLock<DashMap<u64, usize>> = LazyLock::new(DashMap::new);

fn has_slot(database: u64) -> bool {
    PER_DATABASE.contains_key(&database)
}

/// Whether `database` has a durable slot.
pub fn is_spooled(database: u64) -> bool {
    SPOOLS.contains_key(&database)
}

fn count_slot(database: u64, added: bool) {
    if added {
        *PER_DATABASE.entry(database).or_insert(0) += 1;
        SLOT_COUNT.fetch_add(1, Ordering::Release);
    } else {
        PER_DATABASE.remove_if_mut(&database, |_, n| {
            *n = n.saturating_sub(1);
            *n == 0
        });
        SLOT_COUNT.fetch_sub(1, Ordering::Release);
    }
}

fn internal(table: &str) -> bool {
    table.starts_with("__") || is_stage(table)
}

/// The table an `EXPORT CRDB` or `IMPORT CRDB` makes for itself and drops
/// before it ends. A server without such statements has none.
fn is_stage(table: &str) -> bool {
    crate::core::rql::cte::is_file_stage(table)
}

tokio::task_local! {
    /// Set over work that moves rows inside this node's storage and changes
    /// no row a reader sees (a column-only table's waiting rows going into
    /// its row groups): no slot is told.
    static UNSTREAMED: ();
}

/// Runs `work` with none of its writes recorded for a slot.
pub async fn unstreamed<F: std::future::Future>(work: F) -> F::Output {
    UNSTREAMED.scope((), work).await
}

/// Records `raw`, stamped by transaction `tx` of database `database`, of the
/// table that is `layout` now. The caller asked [`active`].
pub fn record(database: u64, tx: TxId, layout: &Arc<Layout>, raw: Raw) {
    if layout.internal || !has_slot(database) || UNSTREAMED.try_with(|_| ()).is_ok() {
        return;
    }
    let seq = SEQ.fetch_add(1, Ordering::Relaxed);
    let waiting = BUFFER.entry((database, tx)).or_default().push(seq, layout, raw);
    // Past what a transaction may hold in memory it waits on disk, where
    // the database has a spool to lie beside.
    if waiting >= SPILL_LEAST
        && let Some(spool) = SPOOLS.get(&database).map(|s| s.value().clone())
        && waiting >= spool.spill_at()
    {
        cdc_large::spill(&spool.dir, tx, |with| {
            if let Some(mut changes) = BUFFER.get_mut(&(database, tx)) {
                with(&mut changes);
            }
        });
    }
}

/// Below this a transaction's changes stay in memory whatever the spool
/// says: the question itself is not asked for a short one.
const SPILL_LEAST: usize = 64 << 10;

/// The database id a table's cache scope names (`"<db_id>\0…"`).
pub fn database_of_scope(scope: &str) -> Option<u64> {
    scope.split('\0').next()?.parse().ok()
}

/// Whether a change of `table`'s rows in `database` reaches a slot: asked
/// before rows are read only to be recorded.
pub fn streams(database: u64, table: &str) -> bool {
    active() && !internal(table) && has_slot(database) && UNSTREAMED.try_with(|_| ()).is_err()
}

/// A stored row as an image.
pub fn image_of_row(row: &crate::core::row::row::Row) -> Image {
    row.columns
        .iter()
        .map(|c| (c.schema_id as u32, c.column_type.to_byte(), c.data.into_slice().to_vec()))
        .collect()
}

/// A write as an image.
pub fn image_of_write(w: &crate::core::row::row::RowWrite) -> Image {
    w.columns_writing_data
        .iter()
        .map(|c| (c.write_order, c.column_type.to_byte(), c.data.into_slice().to_vec()))
        .collect()
}

/// Drops an aborted transaction's ops.
pub fn discard(database: u64, tx: TxId) {
    if !BUFFER.is_empty() {
        BUFFER.remove(&(database, tx));
    }
    // One that failed after its record was written.
    if let Some(spool) = SPOOLS.get(&database).map(|s| s.value().clone()) {
        spool.drop_large(|root| root == tx);
    }
}

// ---------------------------------------------------------------- decoded

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Column {
    pub name: String,
    pub type_oid: u32,
    pub typmod: i32,
    /// Part of the key that names a row: the primary key, or the table's
    /// replica identity (`rql::replica_identity`).
    pub key: bool,
}

/// A table as a consumer is told of it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RelationDesc {
    pub id: u32,
    pub name: String,
    pub columns: Vec<Column>,
    /// Whether any column is a key: without one the whole old row
    /// identifies it (`REPLICA IDENTITY FULL`).
    pub keyed: bool,
}

/// A row's visible columns as text, `None` for `NULL`. A `regclass` or one of
/// its kin is its number here, and in the spool: [`Names`] has the name.
pub type Tuple = Vec<Option<String>>;

#[derive(Clone, Debug)]
pub enum Change {
    Insert { rel: Arc<RelationDesc>, new: Tuple },
    Update { rel: Arc<RelationDesc>, old: Tuple, new: Tuple },
    Delete { rel: Arc<RelationDesc>, old: Tuple },
}

impl Change {
    pub fn rel(&self) -> &Arc<RelationDesc> {
        match self {
            Change::Insert { rel, .. } | Change::Update { rel, .. } | Change::Delete { rel, .. } => rel,
        }
    }
}

/// One committed transaction.
#[derive(Debug)]
pub struct Transaction {
    /// Its position: transactions are numbered in commit order, and the
    /// position after it is `lsn + 1`.
    pub lsn: u64,
    pub xid: u32,
    /// Microseconds since the Unix epoch.
    pub commit_micros: i64,
    /// Empty where they are `stored`: [`Self::read`] gives either.
    pub(crate) changes: Vec<Change>,
    /// Those of a transaction too large to hold.
    stored: Option<Stored>,
    bytes: usize,
}

/// A transaction's changes, some at a time.
pub enum ChangeReader<'a> {
    Held(Option<&'a [Change]>),
    Stored(StoredReader),
}

impl<'a> ChangeReader<'a> {
    /// The next of them, `None` after the last. An error ends them before
    /// the last: the transaction was not read whole, and is not to be
    /// reported as if it were.
    pub fn next_block(&mut self) -> io::Result<Option<std::borrow::Cow<'a, [Change]>>> {
        match self {
            ChangeReader::Held(changes) => Ok(changes.take().map(std::borrow::Cow::Borrowed)),
            ChangeReader::Stored(reader) => Ok(reader.next_block()?.map(std::borrow::Cow::Owned)),
        }
    }
}

impl Transaction {
    /// A transaction read back from the spool.
    pub(crate) fn rebuilt(lsn: u64, xid: u32, commit_micros: i64, changes: Vec<Change>) -> Transaction {
        let bytes = 64 + changes.iter().map(change_bytes).sum::<usize>();
        Transaction { lsn, xid, commit_micros, changes, stored: None, bytes }
    }

    /// One whose changes stay on disk.
    pub(crate) fn stored(lsn: u64, xid: u32, commit_micros: i64, stored: Stored) -> Transaction {
        Transaction { lsn, xid, commit_micros, changes: Vec::new(), stored: Some(stored), bytes: 1024 }
    }

    /// What it takes in memory, about.
    pub(crate) fn bytes(&self) -> usize {
        self.bytes
    }

    pub fn read(&self) -> ChangeReader<'_> {
        match &self.stored {
            Some(stored) => ChangeReader::Stored(stored.read()),
            None => ChangeReader::Held(Some(&self.changes)),
        }
    }
}

pub(crate) fn change_bytes(change: &Change) -> usize {
    match change {
        Change::Insert { new, .. } => tuple_bytes(new),
        Change::Delete { old, .. } => tuple_bytes(old),
        Change::Update { old, new, .. } => tuple_bytes(old) + tuple_bytes(new),
    }
}

fn tuple_bytes(t: &Tuple) -> usize {
    t.iter().map(|c| 8 + c.as_ref().map_or(0, |s| s.len())).sum::<usize>() + 24
}

/// What a consumer is told of `schema`.
pub fn describe(schema: &TableSchema) -> RelationDesc {
    let key = crate::core::rql::replica_identity::stream_key(schema);
    let columns: Vec<Column> = crate::core::rql::nullable::visible_fields(&schema.fields)
        .iter()
        .map(|f| {
            // As the catalogue describes the column, so a consumer that
            // reads `pg_attribute` during its snapshot and the relation
            // message while streaming sees one type: a `numeric(10,2)`
            // keeps its scale, a `varchar(20)` its length.
            let (oid, modifier) = crate::core::rql::catalog_model::column_type_and_modifier(f, schema);
            let ty = f.literal_type();
            Column {
                name: f.name.clone(),
                type_oid: u32::try_from(oid).unwrap_or_else(|_| ty.pg_oid()),
                typmod: if modifier >= 0 { modifier as i32 } else { ty.pg_typmod() },
                key: key.iter().any(|k| k.eq_ignore_ascii_case(&f.name)),
            }
        })
        .collect();
    let keyed = columns.iter().any(|c| c.key);
    RelationDesc {
        id: crate::core::rql::catalog_model::oid_of(&schema.name) as u32,
        name: schema.name.clone(),
        columns,
        keyed,
    }
}

// ------------------------------------------------------------------ slots

pub struct Slot {
    pub name: String,
    pub database: u64,
    pub database_name: String,
    pub plugin: String,
    /// The position the slot was created at.
    pub created_at: u64,
    queue: Mutex<SlotQueue>,
    /// A consumer is streaming from it.
    pub streaming: AtomicBool,
    /// Wakes the consumer when a transaction arrives.
    pub wake: tokio::sync::Notify,
    /// The database's transaction manager, whose in-place gate the slot
    /// holds shut while it lives, and whose log says which spooled
    /// transactions committed. `None` in a unit test.
    transactions: Option<Arc<crate::core::mvcc::TransactionManager>>,
    /// A durable slot's spool directory; `None`: temporary.
    pub durable: Option<PathBuf>,
    /// This slot's memory budget in bytes; 0: the server's.
    budget: AtomicUsize,
}

impl Slot {
    /// Counts the slot in or out, everywhere it is counted.
    fn count(&self, added: bool) {
        count_slot(self.database, added);
        if let Some(t) = &self.transactions {
            if added {
                t.change_stream_slots.fetch_add(1, Ordering::Release);
            } else {
                t.change_stream_slots.fetch_sub(1, Ordering::Release);
            }
        }
    }
}

#[derive(Default)]
struct SlotQueue {
    transactions: VecDeque<Arc<Transaction>>,
    bytes: usize,
    /// Everything before this position is confirmed by the consumer.
    confirmed: u64,
    lost: bool,
    /// A durable slot reading from the spool: nothing is kept in memory
    /// until a read reaches the stream's head.
    spilled: bool,
    /// What memory holds starts here: earlier positions are read from the
    /// spool.
    memory_from: u64,
    cursor: Option<Cursor>,
}

/// A slot as `pg_replication_slots` shows it.
pub struct SlotInfo {
    pub name: String,
    pub plugin: String,
    pub database: String,
    pub active: bool,
    pub confirmed: u64,
    pub backlog_bytes: usize,
    pub lost: bool,
    pub temporary: bool,
    /// Reading from the spool rather than from memory.
    pub spilled: bool,
}

impl Slot {
    /// The transactions at or after `from` (and after what is confirmed),
    /// oldest first, at most `limit`. `Err` when the slot was invalidated,
    /// or its spool could not be read.
    pub fn pending(&self, from: u64, limit: usize) -> Result<Vec<Arc<Transaction>>, String> {
        let mut q = self.queue.lock().unwrap_or_else(|e| e.into_inner());
        if q.lost {
            return Err(lost_message(&self.name));
        }
        let from = from.max(q.confirmed).max(self.created_at);
        if self.durable.is_none() {
            return Ok(q.transactions.iter().filter(|t| t.lsn >= from).take(limit).cloned().collect());
        }
        if q.spilled {
            // The horizon is read under the queue's lock: a transaction
            // past it is pushed after this read lets go, and one at or
            // below it that is pushed later is in the spool already.
            let horizon = released(self.database);
            let q = &mut *q;
            let (got, end) = self.read_spool(from, horizon, limit, &mut q.cursor)?;
            if end {
                q.spilled = false;
                q.memory_from = horizon + 1;
                q.transactions.clear();
                q.bytes = 0;
            }
            return Ok(got);
        }
        let mut out = Vec::new();
        if from < q.memory_from {
            // Read from the spool before memory took over (a peek, or a
            // consumer starting again from what it confirmed).
            let upto = q.memory_from - 1;
            let q = &mut *q;
            let (got, end) = self.read_spool(from, upto, limit, &mut q.cursor)?;
            if !end {
                return Ok(got);
            }
            out = got;
        }
        let rest = limit.saturating_sub(out.len());
        out.extend(q.transactions.iter().filter(|t| t.lsn >= from).take(rest).cloned());
        Ok(out)
    }

    /// The last position the slot can be read to now.
    pub fn horizon(&self) -> u64 {
        released(self.database)
    }

    fn read_spool(&self, from: u64, upto: u64, limit: usize, cursor: &mut Option<Cursor>) -> Result<(Vec<Arc<Transaction>>, bool), String> {
        let Some(spool) = SPOOLS.get(&self.database).map(|s| s.value().clone()) else {
            return Err(format!("replication slot \"{}\": its change stream spool is not open", self.name));
        };
        let transactions = self.transactions.clone();
        // A record is durable before its commit, and may be read long after a
        // crash between the two: as recorded, since a forgotten outcome reads
        // as committed, and the slot sent what never happened.
        let keep = move |root: u64| match &transactions {
            Some(t) => t.recorded_outcome(root).map(|o| o == crate::core::mvcc::TxOutcome::Committed),
            None => Ok(true),
        };
        spool
            .read(from, upto, limit, cursor, keep)
            .map(|(got, end)| (got.into_iter().map(Arc::new).collect(), end))
            .map_err(|e| format!("replication slot \"{}\": its change stream spool could not be read: {e}", self.name))
    }

    /// The consumer has everything before `position`.
    pub fn confirm(&self, position: u64) {
        {
            let mut q = self.queue.lock().unwrap_or_else(|e| e.into_inner());
            if position <= q.confirmed {
                return;
            }
            q.confirmed = position;
            while q.transactions.front().is_some_and(|t| t.lsn < position) {
                let t = q.transactions.pop_front().expect("a front was seen");
                q.bytes = q.bytes.saturating_sub(t.bytes);
            }
        }
        if self.durable.is_some() {
            // Kept, and the spool trimmed to what every durable slot of the
            // database still needs. A position lost to a crash before this
            // only sends its transactions again.
            if let Err(e) = persist_slots(self.database, false) {
                log::warn!("replication slot \"{}\": its confirmed position could not be kept: {e}", self.name);
            }
            prune(self.database);
        }
    }

    pub fn confirmed(&self) -> u64 {
        self.queue.lock().unwrap_or_else(|e| e.into_inner()).confirmed
    }

    fn push(&self, t: &Arc<Transaction>) {
        let mut q = self.queue.lock().unwrap_or_else(|e| e.into_inner());
        if q.lost || q.spilled || t.lsn < q.memory_from {
            drop(q);
            self.wake.notify_waiters();
            self.wake.notify_one();
            return;
        }
        q.bytes += t.bytes;
        q.transactions.push_back(t.clone());
        if q.bytes > self.memory_budget() {
            q.transactions = VecDeque::new();
            q.bytes = 0;
            if self.durable.is_some() {
                // Read from the spool until the consumer catches up.
                q.spilled = true;
                q.cursor = None;
                log::info!(
                    "replication slot \"{}\" fell further behind than the slot memory budget: it reads from the spool until its consumer catches up",
                    self.name
                );
            } else {
                q.lost = true;
                log::warn!(
                    "replication slot \"{}\" fell further behind than the slot memory budget and was invalidated",
                    self.name
                );
            }
        }
        drop(q);
        self.wake.notify_waiters();
        self.wake.notify_one();
    }

    fn info(&self) -> SlotInfo {
        let q = self.queue.lock().unwrap_or_else(|e| e.into_inner());
        SlotInfo {
            name: self.name.clone(),
            plugin: self.plugin.clone(),
            database: self.database_name.clone(),
            active: self.streaming.load(Ordering::Relaxed),
            confirmed: q.confirmed,
            backlog_bytes: q.bytes,
            lost: q.lost,
            temporary: self.durable.is_none(),
            spilled: q.spilled,
        }
    }

    fn memory_budget(&self) -> usize {
        match self.budget.load(Ordering::Relaxed) {
            0 => SLOT_BUDGET.load(Ordering::Relaxed),
            own => own,
        }
    }

    /// Sets this slot's own memory budget (tests: a spill without a
    /// quarter-gigabyte backlog).
    pub fn set_memory_budget(&self, bytes: usize) {
        self.budget.store(bytes, Ordering::Relaxed);
    }

    fn stored(&self) -> StoredSlot {
        StoredSlot { name: self.name.clone(), plugin: self.plugin.clone(), created_at: self.created_at, confirmed: self.confirmed() }
    }
}

/// Rewrites database `database`'s `slots` file from its durable slots.
fn persist_slots(database: u64, durable_name: bool) -> io::Result<()> {
    let Some(spool) = SPOOLS.get(&database).map(|s| s.value().clone()) else { return Ok(()) };
    let mut stored: Vec<StoredSlot> = SLOTS
        .iter()
        .filter(|s| s.database == database && s.durable.as_deref() == Some(spool.dir.as_path()))
        .map(|s| s.stored())
        .collect();
    stored.sort_by(|a, b| a.name.cmp(&b.name));
    // One writer at a time: two confirms racing must not leave the older
    // file in place.
    static WRITING: Mutex<()> = Mutex::new(());
    let _one = WRITING.lock().unwrap_or_else(|e| e.into_inner());
    let owner = spool.dir.parent().unwrap_or(&spool.dir);
    cdc_spool::write_slots(&spool.dir, owner, &stored, durable_name)
}

/// Deletes the spool segments every durable slot of `database` confirmed.
fn prune(database: u64) {
    let Some(spool) = SPOOLS.get(&database).map(|s| s.value().clone()) else { return };
    let least = SLOTS.iter().filter(|s| s.database == database && s.durable.is_some()).map(|s| s.confirmed()).min();
    if let Some(least) = least {
        spool.prune_below(least);
    }
}

fn lost_message(name: &str) -> String {
    format!(
        "replication slot \"{name}\" was invalidated: its consumer fell further behind than the slot memory budget; drop it, create it again and copy the tables afresh"
    )
}

/// Where the stream stands: the position the next commit will take.
pub fn position() -> u64 {
    let o = ORDER.lock().unwrap_or_else(|e| e.into_inner());
    o.base + o.next
}

/// Where the stream of `database` (its name) stands: past the last commit
/// handed to its slots; 1 where it has none. What a customer is told in
/// place of [`position`], which moves with the commits of every database
/// that has a slot.
pub fn position_in(database: &str) -> u64 {
    let slots = SLOTS.iter().filter(|s| s.database_name == database);
    slots.map(|s| s.created_at.max(released(s.database).saturating_add(1))).max().unwrap_or(1)
}

/// Whether a slot of `database` cannot be called `name`. With `customers`
/// (a tenancy policy is installed) only the database's own slots are asked.
fn name_taken(database: u64, name: &str, customers: bool) -> bool {
    if customers {
        SLOTS.contains_key(&(database, name.to_string()))
    } else {
        SLOTS.iter().any(|s| s.name == name)
    }
}

/// Creates a slot at the current position.
///
/// `durable`: the database's spool directory (`<database>/rdb_cdc`), for a
/// slot that survives a restart; `None` for a temporary one.
pub fn create_slot(
    name: &str,
    plugin: &str,
    database: u64,
    database_name: &str,
    transactions: Option<Arc<crate::core::mvcc::TransactionManager>>,
    durable: Option<PathBuf>,
) -> Result<Arc<Slot>, String> {
    create_slot_among(crate::core::policy_hooks::installed(), name, plugin, database, database_name, transactions, durable)
}

fn create_slot_among(
    customers: bool,
    name: &str,
    plugin: &str,
    database: u64,
    database_name: &str,
    transactions: Option<Arc<crate::core::mvcc::TransactionManager>>,
    durable: Option<PathBuf>,
) -> Result<Arc<Slot>, String> {
    let valid = !name.is_empty() && name.len() <= 63 && name.bytes().all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_');
    if !valid {
        return Err(format!(
            "replication slot name \"{name}\" contains invalid character (lower-case letters, digits and the underscore are allowed)"
        ));
    }
    if !plugin.eq_ignore_ascii_case("pgoutput") && !plugin.eq_ignore_ascii_case("test_decoding") {
        return Err(format!("could not access output plugin \"{plugin}\": pgoutput and test_decoding are the ones built in"));
    }
    if name_taken(database, name, customers) {
        return Err(format!("replication slot \"{name}\" already exists"));
    }
    // A durable slot's spool is open before its position is read: a commit
    // that takes a place after that position finds the spool (`prepare`
    // looks for it under the order's lock).
    if let Some(dir) = &durable {
        spool_for(database, dir).map_err(|e| format!("replication slot \"{name}\" could not be made durable in {}: {e}", dir.display()))?;
    }
    // Under the order's lock: no commit is handed out between reading the
    // position and the slot being there to take it. And no other slot is
    // created meanwhile, so the name is asked again here.
    let o = ORDER.lock().unwrap_or_else(|e| e.into_inner());
    let at = o.base + o.next;
    let slot = Arc::new(Slot {
        name: name.to_string(),
        database,
        database_name: database_name.to_string(),
        plugin: plugin.to_ascii_lowercase(),
        created_at: at,
        queue: Mutex::new(SlotQueue { confirmed: at, memory_from: at, ..SlotQueue::default() }),
        streaming: AtomicBool::new(false),
        wake: tokio::sync::Notify::new(),
        transactions,
        durable: durable.clone(),
        budget: AtomicUsize::new(0),
    });
    if name_taken(database, name, customers) {
        drop(o);
        if durable.is_some() {
            retire_spool_if_unused(database);
        }
        return Err(format!("replication slot \"{name}\" already exists"));
    }
    SLOTS.insert((database, name.to_string()), slot.clone());
    slot.count(true);
    drop(o);
    if durable.is_some()
        && let Err(e) = persist_slots(database, true)
    {
        if let Some((_, removed)) = SLOTS.remove(&(database, name.to_string())) {
            removed.count(false);
        }
        retire_spool_if_unused(database);
        return Err(format!("replication slot \"{name}\" could not be kept: {e}"));
    }
    Ok(slot)
}

/// Waits until every commit that took its place before `slot` was created is
/// decided: the slot is not given those, so whoever copies the tables once it
/// has the slot must find them there. In a Raft group a place is held until
/// the group has answered.
pub async fn earlier_decided(slot: &Slot) {
    loop {
        {
            let o = ORDER.lock().unwrap_or_else(|e| e.into_inner());
            if !o.pending.iter().any(|(seq, database)| *database == slot.database && o.base + *seq < slot.created_at) {
                return;
            }
        }
        tokio::time::sleep(std::time::Duration::from_millis(1)).await;
    }
}

/// The spool of `database` in `dir`, opened if it is not.
fn spool_for(database: u64, dir: &Path) -> io::Result<Arc<Spool>> {
    if let Some(s) = SPOOLS.get(&database) {
        return Ok(s.value().clone());
    }
    let opened = Arc::new(Spool::open(dir)?);
    Ok(SPOOLS.entry(database).or_insert(opened).value().clone())
}

/// After the last durable slot of `database` went: its spool is closed
/// and its directory deleted.
fn retire_spool_if_unused(database: u64) {
    if SLOTS.iter().any(|s| s.database == database && s.durable.is_some()) {
        return;
    }
    if let Some((_, spool)) = SPOOLS.remove(&database) {
        spool.retire();
        if let Err(e) = std::fs::remove_dir_all(&spool.dir)
            && e.kind() != io::ErrorKind::NotFound
        {
            log::warn!("change stream: could not delete {}: {e}", spool.dir.display());
        }
    }
}

/// The slot of `database` called `name`.
pub fn slot(database: u64, name: &str) -> Option<Arc<Slot>> {
    SLOTS.get(&(database, name.to_string())).map(|s| s.value().clone())
}

/// Drops the slot called `name`, asked for in `database`. A slot of another
/// database can be dropped too, its name being the only one, but not where
/// that database may be another customer's: there it does not exist.
pub fn drop_slot(database: u64, name: &str) -> Result<(), String> {
    drop_slot_among(crate::core::policy_hooks::installed(), database, name)
}

fn drop_slot_among(customers: bool, database: u64, name: &str) -> Result<(), String> {
    let found = slot(database, name).or_else(|| {
        if customers {
            return None;
        }
        SLOTS.iter().find(|s| s.name == name).map(|s| s.value().clone())
    });
    let Some(found) = found else {
        return Err(format!("replication slot \"{name}\" does not exist"));
    };
    let key = (found.database, name.to_string());
    if found.streaming.load(Ordering::Acquire) {
        return Err(format!("replication slot \"{name}\" is active"));
    }
    if let Some((_, removed)) = SLOTS.remove(&key) {
        removed.count(false);
        if removed.durable.is_some() {
            if let Err(e) = persist_slots(removed.database, true) {
                // Back, so that what is on disk and what is live agree.
                if SLOTS.insert(key, removed.clone()).is_none() {
                    removed.count(true);
                }
                return Err(format!("replication slot \"{name}\" could not be dropped: {e}"));
            }
            retire_spool_if_unused(removed.database);
            prune(removed.database);
        }
    }
    if !active() {
        BUFFER.clear();
    }
    if !has_slot(found.database) {
        KEPT.retain(|(database, _), _| *database != found.database);
    }
    Ok(())
}

/// Drops every slot of a database that is going away.
pub fn drop_database(database: u64) {
    let names: Vec<String> = SLOTS.iter().filter(|s| s.database == database).map(|s| s.name.clone()).collect();
    for name in names {
        if let Some((_, removed)) = SLOTS.remove(&(database, name)) {
            removed.count(false);
        }
    }
    // The directory goes with the database.
    if let Some((_, spool)) = SPOOLS.remove(&database) {
        spool.retire();
    }
    KEPT.retain(|(of, _), _| *of != database);
    RELEASED.remove(&database);
}

/// The durable slots kept in a database's directory, live again: at the
/// end of its opening, before any statement. Each starts reading from the
/// spool at its confirmed position, past which the commit order resumes.
pub fn recover(database: &crate::core::database::Database) {
    let Some(location) = database.location.as_deref() else { return };
    let dir = Path::new(location).join("rdb_cdc");
    let stored = match cdc_spool::read_slots(&dir) {
        // Written for another directory that is still there: a branch or a
        // copy of a database whose consumers' places stayed with it. (One
        // that is gone was moved here: its slots move with it.)
        Ok(Some(kept))
            if kept
                .owner
                .as_deref()
                .is_some_and(|o| o.exists() && !crate::core::partition::files::same_on_disk(o, Path::new(location))) =>
        {
            log::info!(
                "change stream: {} is a copy of {}: its replication slots stay with the original and are removed here",
                database.name,
                kept.owner.as_deref().map(|o| o.display().to_string()).unwrap_or_default()
            );
            if let Err(e) = std::fs::remove_dir_all(&dir) {
                log::warn!("change stream: could not delete {}: {e}", dir.display());
            }
            return;
        }
        Ok(Some(kept)) => kept.slots,
        Ok(None) => {
            // A spool without slots: a drop cut short. Nothing reads it.
            if dir.exists()
                && let Err(e) = std::fs::remove_dir_all(&dir)
            {
                log::warn!("change stream: could not delete {}: {e}", dir.display());
            }
            return;
        }
        Err(e) => {
            log::error!("change stream: the replication slots of {} could not be read, and are not open: {e}", database.name);
            return;
        }
    };
    // This directory's earlier opening in this process (a reopened
    // database) gives way.
    let stale: Vec<u64> = SPOOLS.iter().filter(|s| s.dir == dir && *s.key() != database.id).map(|s| *s.key()).collect();
    for old in stale {
        SPOOLS.remove(&old);
        KEPT.retain(|(of, _), _| *of != old);
    }
    let spool = match cdc_large::clear(&dir).and_then(|()| Spool::open(&dir)) {
        Ok(s) => Arc::new(s),
        Err(e) => {
            log::error!("change stream: the spool of {} could not be opened, and its replication slots are not: {e}", database.name);
            return;
        }
    };
    let top = spool.max_lsn().unwrap_or(0).max(stored.iter().map(|s| s.confirmed.max(s.created_at)).max().unwrap_or(0));
    // Written and never committed. One whose end cannot be read stays: it is
    // asked again when a slot comes to it.
    spool.drop_large(|root| matches!(database.transactions.recorded_outcome(root), Ok(crate::core::mvcc::TxOutcome::Aborted)));
    take_up_prepared(database.id, &database.transactions, &spool);
    SPOOLS.insert(database.id, spool);
    RELEASED.entry(database.id).and_modify(|r| *r = (*r).max(top)).or_insert(top);
    {
        let mut o = ORDER.lock().unwrap_or_else(|e| e.into_inner());
        if o.base + o.next <= top {
            o.base = top + 1 - o.next + 1;
        }
    }
    for kept in stored {
        // This directory's own slot, left by its earlier opening (under that
        // opening's id), gives way.
        let earlier: Vec<u64> = SLOTS
            .iter()
            .filter(|s| s.name == kept.name && s.durable.as_deref() == Some(dir.as_path()))
            .map(|s| s.database)
            .collect();
        for id in earlier {
            if let Some((_, removed)) = SLOTS.remove(&(id, kept.name.clone())) {
                removed.count(false);
            }
        }
        if name_taken(database.id, &kept.name, crate::core::policy_hooks::installed()) {
            log::error!(
                "change stream: replication slot \"{}\" of {} is not open: another database of this server has a slot of that name",
                kept.name,
                database.name
            );
            continue;
        }
        let slot = Arc::new(Slot {
            name: kept.name.clone(),
            database: database.id,
            database_name: database.name.clone(),
            plugin: kept.plugin.clone(),
            created_at: kept.created_at,
            queue: Mutex::new(SlotQueue { confirmed: kept.confirmed, spilled: true, ..SlotQueue::default() }),
            streaming: AtomicBool::new(false),
            wake: tokio::sync::Notify::new(),
            transactions: Some(database.transactions.clone()),
            durable: Some(dir.clone()),
            budget: AtomicUsize::new(0),
        });
        SLOTS.insert((database.id, kept.name.clone()), slot.clone());
        slot.count(true);
        log::info!("change stream: replication slot \"{}\" of {} is open again at {}", kept.name, database.name, lsn_text(kept.confirmed));
    }
}

/// The changes kept for transactions that are still prepared, for their
/// second phase; those of one that has ended go. The segment of a commit
/// that a crash cut off goes too: the next try makes another.
fn take_up_prepared(database: u64, transactions: &crate::core::mvcc::TransactionManager, spool: &Spool) {
    use crate::core::mvcc::TxOutcome;
    let kept = match cdc_large::kept_in(&spool.dir) {
        Ok(kept) => kept,
        Err(e) => {
            log::error!("change stream: the changes of prepared transactions in {} could not be listed: {e}", spool.dir.display());
            return;
        }
    };
    for (root, path) in kept {
        match transactions.recorded_outcome(root) {
            Ok(TxOutcome::InProgress) => {
                let stored = Stored::kept(&path, root).map_err(|e| {
                    log::error!("change stream: {} could not be read, and its transaction cannot be committed while there is a replication slot: {e}", path.display());
                    format!("{}: {e}", path.display())
                });
                KEPT.insert((database, root), Some(stored));
                spool.drop_large(|of| of == root);
            }
            Ok(_) => cdc_spool::delete(vec![path]),
            Err(e) => log::warn!("change stream: {} stays: how its transaction ended could not be read: {e}", path.display()),
        }
    }
}

pub fn slots() -> Vec<SlotInfo> {
    let mut all: Vec<SlotInfo> = SLOTS.iter().map(|s| s.info()).collect();
    all.sort_by(|a, b| a.name.cmp(&b.name));
    all
}

// ------------------------------------------------------------ commit order

struct Order {
    /// Positions start past any an earlier run of this process handed out:
    /// the microseconds of the clock at the first use.
    base: u64,
    next: u64,
    /// Prepared, not yet committed: place → database.
    pending: BTreeMap<u64, u64>,
    /// Committed, held back by an earlier one still pending.
    ready: BTreeMap<u64, (u64, Arc<Transaction>)>,
}

static ORDER: LazyLock<Mutex<Order>> = LazyLock::new(|| {
    let base = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_micros() as u64)
        .unwrap_or(1 << 40);
    Mutex::new(Order { base, next: 1, pending: BTreeMap::new(), ready: BTreeMap::new() })
});

impl Order {
    /// Hands every committed transaction no pending one of its own
    /// database precedes to that database's slots. Order matters within a
    /// database only: a slow commit (a durable slot's spool fsync) in one
    /// does not hold back another's stream.
    fn flush(&mut self) {
        if self.ready.is_empty() {
            return;
        }
        let mut first_pending: std::collections::HashMap<u64, u64> = std::collections::HashMap::new();
        for (&seq, &database) in &self.pending {
            first_pending.entry(database).or_insert(seq);
        }
        let go: Vec<u64> = self
            .ready
            .iter()
            .filter(|(seq, (database, _))| first_pending.get(database).is_none_or(|p| p > *seq))
            .map(|(seq, _)| *seq)
            .collect();
        for seq in go {
            let (database, t) = self.ready.remove(&seq).expect("listed above");
            RELEASED.entry(database).and_modify(|r| *r = (*r).max(t.lsn)).or_insert(t.lsn);
            for slot in SLOTS.iter().filter(|s| s.database == database && s.created_at <= t.lsn) {
                slot.push(&t);
            }
        }
    }
}

/// A transaction about to commit, holding its place in the order. Released
/// once the commit is visible; dropped unreleased, it gives the place up.
#[derive(Debug)]
pub struct Prepared {
    seq: u64,
    database: u64,
    transaction: Option<Transaction>,
}

/// A place in the commit order of a commit that may not be streamed, held
/// until it is dropped ([`hold_place`]).
pub struct Held {
    seq: u64,
    database: u64,
}

/// Takes one for a commit of `database` that is about to wait for others: the
/// slots made meanwhile ([`earlier_decided`]) wait until it is visible.
pub fn hold_place(database: u64) -> Held {
    let mut o = ORDER.lock().unwrap_or_else(|e| e.into_inner());
    let seq = o.next;
    o.next += 1;
    o.pending.insert(seq, database);
    Held { seq, database }
}

impl Drop for Held {
    fn drop(&mut self) {
        let mut o = ORDER.lock().unwrap_or_else(|e| e.into_inner());
        o.pending.remove(&self.seq);
        o.flush();
    }
}

/// Takes a committing family's ops, in stamp order, and a place in the
/// commit order for them. `members` pairs each id with whether its writes
/// survive. `None` when there is nothing to stream.
///
/// The ops are taken with the answer. On an error they are still there, their
/// files too: a prepared transaction's commit is given again and tells all
/// of them, and the abort of any other frees them ([`discard`]).
///
/// Where the database has a durable slot the transaction is spooled and
/// made durable here, before its commit is visible; `Err`: it could not
/// be, and the commit must not happen.
///
/// `may_stop`: the statement's timeout or cancellation ends it, which it may
/// only while nobody has been told of the commit yet.
pub fn prepare(database: u64, root: TxId, members: &[(TxId, bool)], may_stop: bool) -> io::Result<Option<Prepared>> {
    let kept = KEPT.get(&(database, root)).map(|k| k.value().clone());
    match &kept {
        Some(Some(stored)) if has_slot(database) => {
            let stored = stored.as_ref().map_err(|e| {
                io::Error::other(format!("58030: the prepared transaction's changes for the replication slots could not be read: {e}"))
            })?;
            return crate::core::wal::blocking_io(|| prepare_kept(database, root, stored, may_stop));
        }
        None if BUFFER.is_empty() => return Ok(None),
        _ => {}
    }
    let mut taken = Taken::of(database, members);
    let prepared =
        if has_slot(database) { prepare_taken(database, root, &mut taken.changes, kept.is_some(), may_stop)? } else { None };
    taken.done = true;
    Ok(prepared)
}

/// Keeps what transaction `root` changed for its second phase, which may
/// come after a restart: durable on return where the database has a durable
/// slot, whose restart it is. `members` as for [`prepare`]. For PREPARE
/// TRANSACTION, once the transaction writes nothing more and before the
/// record that says it is prepared.
///
/// [`prepare`] then takes the changes from there, each time its commit is
/// tried. [`forget_prepared`] frees them, once the outcome is durable or
/// where the PREPARE failed: a crash in between finds a transaction that is
/// still prepared, and its changes with it. On an error they are where they
/// were, for the abort to free.
pub fn keep_prepared(database: u64, root: TxId, members: &[(TxId, bool)]) -> io::Result<()> {
    if !has_slot(database) {
        return Ok(());
    }
    let mut taken = Taken::of(database, members);
    all_there(&taken.changes)?;
    let Some(spool) = spool_of(database) else {
        // Its slots end with this run, as the memory the changes are in.
        KEPT.insert((database, root), None);
        return Ok(());
    };
    let path = spool.dir.join(cdc_large::kept_name(root));
    // One that changed nothing has a file too: a start then knows that.
    let stored = crate::core::wal::blocking_io(|| written(root, &spool, &mut taken.changes, now_micros(), true)?.keep(&path))?;
    KEPT.insert((database, root), Some(Ok(stored)));
    taken.done = true;
    Ok(())
}

/// Whether the changes of prepared transaction `root` are here for its
/// commit: without them, one prepared before a restart is told to no slot.
pub fn was_kept(database: u64, root: TxId) -> bool {
    KEPT.contains_key(&(database, root))
}

/// Frees what [`keep_prepared`] kept.
pub fn forget_prepared(database: u64, root: TxId) {
    KEPT.remove(&(database, root));
    if let Some(spool) = SPOOLS.get(&database).map(|s| s.value().clone()) {
        cdc_spool::delete(vec![spool.dir.join(cdc_large::kept_name(root))]);
    }
}

/// [`prepare`] of a transaction whose changes were kept, which stay for the
/// next try. It has a segment of its own, never a place among other records:
/// that goes with a commit that fails ([`discard`]), or at the start after a
/// crash, so none of its changes is told twice.
fn prepare_kept(database: u64, root: TxId, stored: &Stored, may_stop: bool) -> io::Result<Option<Prepared>> {
    if stored.count() == 0 {
        return Ok(None);
    }
    let (xid, commit_micros) = (root as u32, now_micros());
    let Some(spool) = spool_of(database) else {
        // The durable slots are gone, and their files. The others read the
        // one that is open.
        let (seq, lsn) = place(database);
        let transaction = Some(Transaction::stored(lsn, xid, commit_micros, stored.clone()));
        return Ok(Some(Prepared { seq, database, transaction }));
    };
    // That of a try before this one, whose commit failed.
    spool.drop_large(|of| of == root);
    let rels = stored.rels();
    let place_of: std::collections::HashMap<*const RelationDesc, u16> =
        rels.iter().enumerate().map(|(i, r)| (Arc::as_ptr(r), i as u16)).collect();
    let mut whole = Whole::new(&spool.dir, spool.record_limit(), root, xid, commit_micros, rels.to_vec())?;
    let mut read = stored.read();
    while let Some(block) = read.next_block()? {
        if may_stop {
            crate::core::cancel::go_on().map_err(io::Error::other)?;
        }
        for change in &block {
            whole.put(place_of[&Arc::as_ptr(change.rel())], change)?;
        }
    }
    adopted(database, &spool, whole, xid, commit_micros).map(Some)
}

/// The spool of `database`, looked for under the order's lock (see
/// `create_slot`).
fn spool_of(database: u64) -> Option<Arc<Spool>> {
    let _o = ORDER.lock().unwrap_or_else(|e| e.into_inner());
    SPOOLS.get(&database).map(|s| s.value().clone())
}

/// The changes of a transaction's ids, taken from [`BUFFER`] and put back
/// unless `done`.
struct Taken {
    database: u64,
    ids: Vec<TxId>,
    changes: Vec<Changes>,
    done: bool,
}

impl Taken {
    /// Those of `members` that survive. The others' go.
    fn of(database: u64, members: &[(TxId, bool)]) -> Taken {
        let mut taken = Taken { database, ids: Vec::new(), changes: Vec::new(), done: false };
        for &(tx, survived) in members {
            if let Some((_, changes)) = BUFFER.remove(&(database, tx))
                && survived
            {
                taken.ids.push(tx);
                taken.changes.push(changes);
            }
        }
        taken
    }
}

impl Drop for Taken {
    fn drop(&mut self) {
        if !self.done {
            for (tx, changes) in self.ids.drain(..).zip(self.changes.drain(..)) {
                BUFFER.insert((self.database, tx), changes);
            }
        }
    }
}

/// `Err` where some of `kept` could not be written while it was open.
fn all_there(kept: &[Changes]) -> io::Result<()> {
    match kept.iter().find_map(|c| c.failed()) {
        Some(e) => Err(io::Error::other(format!("53100: the transaction's changes could not be kept for the replication slots: {e}"))),
        None => Ok(()),
    }
}

/// [`prepare`] of the changes `kept`, which are left as they are. `apart`:
/// in a segment of its own, as in [`prepare_kept`].
fn prepare_taken(database: u64, root: TxId, kept: &mut [Changes], apart: bool, may_stop: bool) -> io::Result<Option<Prepared>> {
    all_there(kept)?;
    if kept.iter().all(Changes::is_empty) {
        return Ok(None);
    }
    let spool = spool_of(database);
    let spilled = kept.iter().any(Changes::spilled);
    if let Some(spool) = &spool
        && (apart || spilled || kept.iter().map(Changes::bytes).sum::<usize>() > spool.spill_at())
    {
        return crate::core::wal::blocking_io(|| prepare_large(database, root, spool, kept, may_stop));
    }
    let told = Told::of(kept);
    // From a file too where its spool has gone with the last durable slot.
    let mut merged = Merged::of(kept)?;
    let mut changes = Vec::new();
    let mut bytes = 64usize;
    while let Some(next) = merged.next()? {
        let (_, change) = told.change(&next)?;
        bytes += change_bytes(&change);
        changes.push(change);
    }
    let commit_micros = now_micros();
    let xid = root as u32;
    let Some(spool) = spool else {
        let (seq, lsn) = place(database);
        let transaction = Some(Transaction { lsn, xid, commit_micros, changes, stored: None, bytes });
        return Ok(Some(Prepared { seq, database, transaction }));
    };
    // The place is taken under the spool's append lock: records are in
    // position order in their files. A failed append drops what `place`
    // made, which gives the place up.
    let encoded = cdc_spool::encode_changes(xid, commit_micros, &changes);
    if !spool.fits(encoded.len()) {
        // Few stored bytes can be much text (`1e100000`).
        drop(encoded);
        let mut whole = Whole::new(&spool.dir, spool.record_limit(), root, xid, commit_micros, told.rels.clone())?;
        for change in &changes {
            let at = told.rels.iter().position(|r| Arc::ptr_eq(r, change.rel())).expect("one of those told");
            whole.put(at as u16, change)?;
        }
        return adopted(database, &spool, whole, xid, commit_micros).map(Some);
    }
    let (prepared, mark) = spool.append(|| {
        let (seq, lsn) = place(database);
        let prepared = Prepared { seq, database, transaction: Some(Transaction { lsn, xid, commit_micros, changes, stored: None, bytes }) };
        (prepared, lsn, root, encoded)
    })?;
    // Dropped on failure, as above.
    spool.sync(mark)?;
    Ok(Some(prepared))
}

/// Takes the next place in the commit order: its number and its position.
fn place(database: u64) -> (u64, u64) {
    let mut o = ORDER.lock().unwrap_or_else(|e| e.into_inner());
    let seq = o.next;
    o.next += 1;
    o.pending.insert(seq, database);
    (seq, o.base + seq)
}

fn now_micros() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_micros() as i64)
        .unwrap_or(0)
}

/// The relations a transaction's record names, and the layouts of its ids,
/// each with the relation it is told as.
struct Told {
    rels: Vec<Arc<RelationDesc>>,
    layouts: Vec<Vec<(Arc<Layout>, usize)>>,
}

impl Told {
    fn of(all: &[Changes]) -> Told {
        let mut rels: Vec<Arc<RelationDesc>> = Vec::new();
        let mut of_one = |layout: &Arc<Layout>| {
            // The partitions of a table, and one opened again unchanged, are
            // the same relation.
            let at = rels.iter().position(|r| Arc::ptr_eq(r, &layout.rel) || *r == layout.rel).unwrap_or_else(|| {
                rels.push(layout.rel.clone());
                rels.len() - 1
            });
            (layout.clone(), at)
        };
        let layouts = all.iter().map(|c| c.layouts().iter().map(&mut of_one).collect()).collect();
        Told { rels, layouts }
    }

    /// A change as text, and which of the relations it is one of.
    fn change(&self, next: &cdc_large::Next<'_>) -> io::Result<(usize, Change)> {
        let Some((layout, rel)) = self.layouts[next.of].get(next.layout as usize) else {
            return Err(cdc_large::damaged("a change of no table"));
        };
        Ok((*rel, layout.change(self.rels[*rel].clone(), &next.raw)))
    }
}

/// [`prepare`] of a transaction too large to hold: read, decoded and written
/// a change at a time, and given its place once that is on disk. No lock is
/// held meanwhile, so other commits go on.
fn prepare_large(
    database: u64,
    root: TxId,
    spool: &Spool,
    kept: &mut [Changes],
    may_stop: bool,
) -> io::Result<Option<Prepared>> {
    let xid = root as u32;
    let commit_micros = now_micros();
    let whole = written(root, spool, kept, commit_micros, may_stop)?;
    adopted(database, spool, whole, xid, commit_micros).map(Some)
}

/// The changes of `kept` as text, in a file of their own.
fn written(root: TxId, spool: &Spool, kept: &mut [Changes], commit_micros: i64, may_stop: bool) -> io::Result<Whole> {
    let told = Told::of(kept);
    let mut merged = Merged::of(kept)?;
    let mut whole = Whole::new(&spool.dir, spool.record_limit(), root, root as u32, commit_micros, told.rels.clone())?;
    let mut read = 0u64;
    while let Some(next) = merged.next()? {
        read += 1;
        if may_stop && read % 1024 == 0 {
            crate::core::cancel::go_on().map_err(io::Error::other)?;
        }
        let (at, change) = told.change(&next)?;
        whole.put(at as u16, &change)?;
    }
    Ok(whole)
}

/// Makes `whole`, with all of its changes in it, durable and gives it its
/// place.
fn adopted(database: u64, spool: &Spool, mut whole: Whole, xid: u32, commit_micros: i64) -> io::Result<Prepared> {
    whole.finish()?;
    // A failure drops what `place` made, which gives the place up.
    let (mut prepared, stored) = spool.adopt(whole, || {
        let (seq, lsn) = place(database);
        let transaction = Some(Transaction { lsn, xid, commit_micros, changes: Vec::new(), stored: None, bytes: 0 });
        (Prepared { seq, database, transaction }, lsn)
    })?;
    if let Some(t) = prepared.transaction.take() {
        prepared.transaction = Some(Transaction::stored(t.lsn, xid, commit_micros, stored));
    }
    Ok(prepared)
}

impl Prepared {
    /// The commit is visible: the transaction goes to the slots, after
    /// every one prepared before it.
    pub fn release(mut self) {
        let t = self.transaction.take().expect("released once");
        let mut o = ORDER.lock().unwrap_or_else(|e| e.into_inner());
        o.pending.remove(&self.seq);
        o.ready.insert(self.seq, (self.database, Arc::new(t)));
        o.flush();
    }

    /// Committed, and nobody can say whether it is on disk: its place is kept
    /// until the server ends, so that no slot is given what comes after it
    /// and confirms past it. The next start knows how it ended.
    pub fn hold(mut self) {
        self.transaction = None;
    }
}

impl Drop for Prepared {
    fn drop(&mut self) {
        if self.transaction.is_some() {
            let mut o = ORDER.lock().unwrap_or_else(|e| e.into_inner());
            o.pending.remove(&self.seq);
            o.flush();
        }
    }
}

// ------------------------------------------------------------------ names

/// What the oids in the columns of `regclass` and its kin are called, for who
/// sends changes. Read from the slot's database when a change is sent, not
/// when it was made: reading it takes statements, which a commit cannot run.
///
/// An oid is made of its object's name, so one found keeps its name, and the
/// catalogue is read again only for an oid it did not have.
#[derive(Default)]
pub struct Names {
    /// Each name found, by the type and the oid.
    found: std::collections::HashMap<(&'static str, i64), String>,
    /// The catalogue, and the position up to which every transaction had
    /// committed when it was read.
    read: Option<(u64, Arc<crate::core::rql::catalog_model::Model>)>,
    /// The roles, likewise: read without the rest, as the first superuser has
    /// one oid under every name.
    roles: Option<(u64, Vec<(i64, String)>)>,
    /// Which of the two [`Names::lacks`] found wanting.
    want_model: bool,
    want_roles: bool,
}

/// The objects of a database have oids from here; what is below is
/// PostgreSQL's own, the same in each. (But for the first superuser.)
const FIRST_OWN_OID: i64 = 16_384;

/// How many names are held before they are looked up anew.
const MOST_NAMES: usize = 65_536;

impl Names {
    /// Whether the catalogue is to be read (again) for `changes`, of the
    /// transaction at `lsn`: they have an oid whose name is not known, and
    /// what it names may be newer than the last reading.
    pub fn lacks(&mut self, lsn: u64, changes: &[Change]) -> bool {
        use crate::core::rql::type_modifier::reg_name;
        if self.found.len() > MOST_NAMES {
            self.found.clear();
        }
        (self.want_model, self.want_roles) = (false, false);
        for change in changes {
            let rel = change.rel();
            for (i, column) in rel.columns.iter().enumerate() {
                let Some(ty) = reg_name(column.type_oid) else { continue };
                // (Of an old row under a key, the key alone is sent.)
                let (new, old) = match change {
                    Change::Insert { new, .. } => (Some(new), None),
                    Change::Update { old, new, .. } => (Some(new), Some(old)),
                    Change::Delete { old, .. } => (None, Some(old)),
                };
                let old = old.filter(|_| column.key || !rel.keyed);
                for text in [new, old].into_iter().flatten().filter_map(|t| t.get(i)?.as_deref()) {
                    let Ok(oid) = text.parse::<i64>() else { continue };
                    if self.knows(ty, oid, lsn) {
                        continue;
                    }
                    match ty {
                        "regrole" => self.want_roles = true,
                        _ => self.want_model = true,
                    }
                }
            }
        }
        self.want_model || self.want_roles
    }

    /// Whether the name of `oid`, or that it has none, is known for the
    /// transaction at `lsn`.
    fn knows(&mut self, ty: &'static str, oid: i64, lsn: u64) -> bool {
        if self.found.contains_key(&(ty, oid)) {
            return true;
        }
        let of_a_role = ty == "regrole";
        if !of_a_role || oid == 0 || oid >= FIRST_OWN_OID {
            if let Some(name) = self.look_up(ty, oid) {
                self.found.insert((ty, oid), name);
                return true;
            }
            // Nothing of the database's could have it.
            if !of_a_role && (oid < FIRST_OWN_OID || ty == "regnamespace") {
                return true;
            }
        }
        let upto = if of_a_role { self.roles.as_ref().map(|r| r.0) } else { self.read.as_ref().map(|r| r.0) };
        upto.is_some_and(|upto| upto >= lsn)
    }

    /// The name of `oid` by what was read last; `None` where it has none.
    fn look_up(&self, ty: &'static str, oid: i64) -> Option<String> {
        use crate::core::rql::{catalog_model, own_temporaries};
        if ty == "regrole" {
            let name = self.roles.as_ref().and_then(|(_, roles)| roles.iter().find(|r| r.0 == oid)).map(|r| r.1.clone());
            return (oid == 0 || name.is_some()).then(|| catalog_model::role_text(oid, name));
        }
        let shown = if oid < FIRST_OWN_OID || ty == "regnamespace" {
            catalog_model::reg_shown(ty, oid)
        } else {
            let (_, model) = self.read.as_ref()?;
            own_temporaries::reading_now(model.clone(), || catalog_model::reg_shown(ty, oid))
        };
        // (A name of digits alone is shown in quotes.)
        shown.ok().filter(|name| *name != oid.to_string())
    }

    /// Reads what [`Names::lacks`] found wanting from `database`, for the
    /// transactions up to the one at `lsn`, which has committed, at least. The
    /// type is hidden: the catalogue is read by statements, and one of them may
    /// read a slot.
    #[allow(clippy::type_complexity)]
    pub fn read<'a>(
        &'a mut self,
        database: &'a rclite::Arc<crate::core::database::Database>,
        lsn: u64,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<(), String>> + Send + 'a>> {
        use crate::core::mvcc::transaction::FROZEN_TX;
        use crate::core::rql::{catalog_model, catalog_views, statement_snapshot};
        Box::pin(async move {
            let upto = released(database.id).max(lsn);
            if self.want_roles {
                self.roles = Some((upto, statement_snapshot::apart(catalog_model::role_oids(database)).await));
            }
            if self.want_model {
                // A block's RENAME is seen before it commits, and it may roll
                // back: until it ends the table has its old name too. One
                // undone while the catalogue was read is found by the tables
                // there are after it.
                let mut renamed = database.renames_in_blocks();
                let model = statement_snapshot::apart(catalog_views::model_for(database, FROZEN_TX)).await?;
                renamed.extend(database.renames_in_blocks());
                for (from, to) in &renamed {
                    self.found.extend(model.names_before(from, to));
                }
                self.found.extend(model.names_since(&database.relation_names()));
                self.read = Some((upto, Arc::new(model)));
            }
            Ok(())
        })
    }

    /// A value of a column of the type `type_oid` as a `SELECT` shows it, once
    /// [`Names::lacks`] was asked for its change.
    fn shown<'t>(&self, type_oid: u32, text: &'t str) -> std::borrow::Cow<'t, str> {
        let Some(ty) = crate::core::rql::type_modifier::reg_name(type_oid) else { return text.into() };
        let Ok(oid) = text.parse::<i64>() else { return text.into() };
        match self.found.get(&(ty, oid)) {
            Some(name) => name.clone().into(),
            None => self.look_up(ty, oid).map_or_else(|| text.into(), Into::into),
        }
    }
}

// --------------------------------------------------------------- pgoutput

/// Microseconds between the Unix epoch and PostgreSQL's (2000-01-01).
const PG_EPOCH_MICROS: i64 = 946_684_800_000_000;

fn put_str(b: &mut Vec<u8>, s: &str) {
    b.extend_from_slice(s.as_bytes());
    b.push(0);
}

fn put_tuple(b: &mut Vec<u8>, rel: &RelationDesc, t: &Tuple, only_keys: bool, names: &Names) {
    b.extend_from_slice(&(t.len() as i16).to_be_bytes());
    for (i, cell) in t.iter().enumerate() {
        let column = rel.columns.get(i);
        let shown = !only_keys || column.is_some_and(|c| c.key);
        match cell {
            Some(text) if shown => {
                let text = names.shown(column.map_or(0, |c| c.type_oid), text);
                b.push(b't');
                b.extend_from_slice(&(text.len() as i32).to_be_bytes());
                b.extend_from_slice(text.as_bytes());
            }
            _ => b.push(b'n'),
        }
    }
}

pub fn pgoutput_begin(t: &Transaction) -> Vec<u8> {
    let mut b = vec![b'B'];
    b.extend_from_slice(&t.lsn.to_be_bytes());
    b.extend_from_slice(&(t.commit_micros - PG_EPOCH_MICROS).to_be_bytes());
    b.extend_from_slice(&t.xid.to_be_bytes());
    b
}

pub fn pgoutput_commit(t: &Transaction) -> Vec<u8> {
    let mut b = vec![b'C', 0];
    b.extend_from_slice(&t.lsn.to_be_bytes());
    b.extend_from_slice(&(t.lsn + 1).to_be_bytes());
    b.extend_from_slice(&(t.commit_micros - PG_EPOCH_MICROS).to_be_bytes());
    b
}

pub fn pgoutput_relation(rel: &RelationDesc) -> Vec<u8> {
    let mut b = vec![b'R'];
    b.extend_from_slice(&rel.id.to_be_bytes());
    put_str(&mut b, "public");
    put_str(&mut b, &crate::core::sql_scan::shown_spaces(&rel.name));
    b.push(if rel.keyed { b'd' } else { b'f' });
    b.extend_from_slice(&(rel.columns.len() as i16).to_be_bytes());
    for c in &rel.columns {
        // (A whole row names itself by every column.)
        b.push(u8::from(c.key || !rel.keyed));
        put_str(&mut b, &crate::core::sql_scan::shown_spaces(&c.name));
        b.extend_from_slice(&c.type_oid.to_be_bytes());
        b.extend_from_slice(&c.typmod.to_be_bytes());
    }
    b
}

fn key_changed(rel: &RelationDesc, old: &Tuple, new: &Tuple) -> bool {
    rel.columns.iter().enumerate().any(|(i, c)| c.key && old.get(i) != new.get(i))
}

pub fn pgoutput_change(change: &Change, names: &Names) -> Vec<u8> {
    let rel = change.rel();
    let mut b = Vec::new();
    match change {
        Change::Insert { new, .. } => {
            b.push(b'I');
            b.extend_from_slice(&rel.id.to_be_bytes());
            b.push(b'N');
            put_tuple(&mut b, rel, new, false, names);
        }
        Change::Update { old, new, .. } => {
            b.push(b'U');
            b.extend_from_slice(&rel.id.to_be_bytes());
            if !rel.keyed {
                b.push(b'O');
                put_tuple(&mut b, rel, old, false, names);
            } else if key_changed(rel, old, new) {
                b.push(b'K');
                put_tuple(&mut b, rel, old, true, names);
            }
            b.push(b'N');
            put_tuple(&mut b, rel, new, false, names);
        }
        Change::Delete { old, .. } => {
            b.push(b'D');
            b.extend_from_slice(&rel.id.to_be_bytes());
            if rel.keyed {
                b.push(b'K');
                put_tuple(&mut b, rel, old, true, names);
            } else {
                b.push(b'O');
                put_tuple(&mut b, rel, old, false, names);
            }
        }
    }
    b
}

// ---------------------------------------------------------- test_decoding

fn type_name(oid: u32) -> &'static str {
    match oid {
        16 => "boolean",
        17 => "bytea",
        20 => "bigint",
        21 => "smallint",
        23 => "integer",
        25 => "text",
        114 => "json",
        700 => "real",
        701 => "double precision",
        1042 => "character",
        1043 => "character varying",
        1082 => "date",
        1083 => "time without time zone",
        1114 => "timestamp without time zone",
        1184 => "timestamp with time zone",
        1700 => "numeric",
        2950 => "uuid",
        3802 => "jsonb",
        _ => "unknown",
    }
}

fn quoted(oid: u32) -> bool {
    !matches!(oid, 16 | 20 | 21 | 23 | 26 | 700 | 701 | 1700)
}

fn text_tuple(out: &mut String, rel: &RelationDesc, t: &Tuple, only_keys: bool, names: &Names) {
    for (i, c) in rel.columns.iter().enumerate() {
        if only_keys && !c.key {
            continue;
        }
        out.push(' ');
        out.push_str(&crate::core::rql::reg_casts::regclass_text(&c.name));
        out.push('[');
        match crate::core::rql::catalog_model::format_type(i64::from(c.type_oid), Some(i64::from(c.typmod))) {
            Some(name) => out.push_str(&name),
            None => out.push_str(type_name(c.type_oid)),
        }
        out.push_str("]:");
        match t.get(i).and_then(|v| v.as_ref()) {
            None => out.push_str("null"),
            Some(v) if quoted(c.type_oid) => {
                out.push('\'');
                out.push_str(&names.shown(c.type_oid, v).replace('\'', "''"));
                out.push('\'');
            }
            Some(v) => out.push_str(v),
        }
    }
}

/// A change as the `test_decoding` plugin prints it.
pub fn text_change(change: &Change, names: &Names) -> String {
    let rel = change.rel();
    let mut out = format!("table public.{}: ", crate::core::rql::reg_casts::regclass_text(&rel.name));
    match change {
        Change::Insert { new, .. } => {
            out.push_str("INSERT:");
            text_tuple(&mut out, rel, new, false, names);
        }
        Change::Update { old, new, .. } => {
            out.push_str("UPDATE:");
            if !rel.keyed || key_changed(rel, old, new) {
                out.push_str(" old-key:");
                text_tuple(&mut out, rel, old, rel.keyed, names);
                out.push_str(" new-tuple:");
            }
            text_tuple(&mut out, rel, new, false, names);
        }
        Change::Delete { old, .. } => {
            out.push_str("DELETE:");
            text_tuple(&mut out, rel, old, rel.keyed, names);
        }
    }
    out
}

/// A position as PostgreSQL writes one: `X/Y`, the high and low halves in
/// hexadecimal.
pub fn lsn_text(lsn: u64) -> String {
    format!("{:X}/{:X}", lsn >> 32, lsn & 0xFFFF_FFFF)
}

pub fn parse_lsn(text: &str) -> Option<u64> {
    let (hi, lo) = text.trim().split_once('/')?;
    Some((u64::from_str_radix(hi, 16).ok()? << 32) | u64::from_str_radix(lo, 16).ok()?)
}

/// Lower limits for `database`'s spool, for a test without gigabytes.
#[cfg(test)]
pub(crate) fn set_spool_limits(database: u64, spill_at: usize, record: u64) {
    SPOOLS.get(&database).expect("the database has a durable slot").set_limits(spill_at, record);
}

#[cfg(test)]
#[path = "cdc_large_tests.rs"]
mod large_tests;

#[cfg(test)]
mod tests {
    use super::*;

    /// A record is on disk before its commit. If a crash came between the two,
    /// the slot never sends it, also once vacuum has let the outcome be
    /// forgotten, which then reads as committed.
    #[test]
    fn a_spooled_transaction_that_did_not_commit_is_not_sent_once_forgotten() {
        use crate::core::mvcc::status::StatusLog;
        use crate::core::mvcc::{TransactionManager, TxOutcome};
        const DATABASE: u64 = u64::MAX - 1210;
        let dir = tempfile::tempdir().unwrap();
        let transactions = Arc::new(TransactionManager::new(StatusLog::open_with(dir.path().join("status"), true).unwrap()));
        let (lost, sent) = (transactions.begin(), transactions.begin());
        transactions.abort(lost);
        transactions.commit(sent);
        let spool = Spool::open(&dir.path().join("rdb_cdc")).unwrap();
        for (lsn, root) in [(10, lost), (11, sent)] {
            let body = crate::core::cdc_spool::encode_changes(root as u32, 0, &[]);
            spool.append(|| ((), lsn, root, body)).unwrap();
        }
        SPOOLS.insert(DATABASE, Arc::new(spool));
        let slot = Slot {
            name: "s".into(),
            database: DATABASE,
            database_name: "d".into(),
            plugin: "test_decoding".into(),
            created_at: 0,
            queue: Mutex::new(SlotQueue::default()),
            streaming: AtomicBool::new(false),
            wake: tokio::sync::Notify::new(),
            transactions: Some(transactions.clone()),
            durable: Some(dir.path().join("rdb_cdc")),
            budget: AtomicUsize::new(0),
        };
        let positions = || slot.read_spool(0, 100, 10, &mut None).unwrap().0.iter().map(|t| t.lsn).collect::<Vec<_>>();
        let before = positions();
        transactions.forget_all_so_far();
        let after = positions();
        SPOOLS.remove(&DATABASE);
        assert_eq!(transactions.outcome(lost), TxOutcome::Committed, "not forgotten, so nothing is shown");
        assert_eq!((before, after), (vec![11], vec![11]));
    }

    fn rel(keyed: bool) -> Arc<RelationDesc> {
        Arc::new(RelationDesc {
            id: 7,
            name: "t".into(),
            columns: vec![
                Column { name: "id".into(), type_oid: 23, typmod: -1, key: keyed },
                Column { name: "name".into(), type_oid: 25, typmod: -1, key: false },
            ],
            keyed,
        })
    }

    #[test]
    fn lsn_round_trips() {
        for v in [0u64, 1, 0x1_0000_0000, 0x0006_1234_ABCD_EF01] {
            assert_eq!(parse_lsn(&lsn_text(v)), Some(v));
        }
        assert_eq!(lsn_text(0x1_0000_002A), "1/2A");
        assert_eq!(parse_lsn("nonsense"), None);
    }

    #[test]
    fn a_customers_position_is_its_own_databases() {
        assert_eq!(position_in("cdc_position_none"), 1);
        let id = u64::MAX - 20;
        let slot = create_slot("cdc_position", "pgoutput", id, "cdc_position_shop", None, None).unwrap();
        assert_eq!(position_in("cdc_position_shop"), slot.created_at);
        RELEASED.insert(id, slot.created_at + 5);
        assert_eq!(position_in("cdc_position_shop"), slot.created_at + 6, "past the last one it was told of");
        assert_eq!(position_in("cdc_position_none"), 1, "another's commits do not show");
        drop_slot(id, "cdc_position").unwrap();
        RELEASED.remove(&id);
    }

    #[test]
    fn text_decoding_shapes() {
        let r = rel(true);
        let ins = Change::Insert { rel: r.clone(), new: vec![Some("1".into()), Some("o'k".into())] };
        assert_eq!(text_change(&ins, &Names::default()), "table public.t: INSERT: id[integer]:1 name[text]:'o''k'");
        let upd = Change::Update {
            rel: r.clone(),
            old: vec![Some("1".into()), Some("a".into())],
            new: vec![Some("1".into()), None],
        };
        assert_eq!(text_change(&upd, &Names::default()), "table public.t: UPDATE: id[integer]:1 name[text]:null");
        let moved = Change::Update {
            rel: r.clone(),
            old: vec![Some("1".into()), Some("a".into())],
            new: vec![Some("2".into()), Some("a".into())],
        };
        assert_eq!(
            text_change(&moved, &Names::default()),
            "table public.t: UPDATE: old-key: id[integer]:1 new-tuple: id[integer]:2 name[text]:'a'"
        );
        let del = Change::Delete { rel: r, old: vec![Some("1".into()), Some("a".into())] };
        assert_eq!(text_change(&del, &Names::default()), "table public.t: DELETE: id[integer]:1");
    }

    #[test]
    fn pgoutput_frames() {
        let r = rel(true);
        let relation = pgoutput_relation(&r);
        assert_eq!(relation[0], b'R');
        assert_eq!(&relation[1..5], &7u32.to_be_bytes());
        assert!(relation.windows(7).any(|w| w == b"public\0"));
        let ins = pgoutput_change(&Change::Insert { rel: r.clone(), new: vec![Some("1".into()), None] }, &Names::default());
        assert_eq!(ins, [&b"I"[..], &7u32.to_be_bytes(), b"N", &2i16.to_be_bytes(), b"t", &1i32.to_be_bytes(), b"1", b"n"].concat());
        let del = pgoutput_change(&Change::Delete { rel: r, old: vec![Some("1".into()), Some("a".into())] }, &Names::default());
        assert_eq!(del, [&b"D"[..], &7u32.to_be_bytes(), b"K", &2i16.to_be_bytes(), b"t", &1i32.to_be_bytes(), b"1", b"n"].concat());
        // Without a key the whole old row identifies it.
        let full = pgoutput_change(&Change::Delete { rel: rel(false), old: vec![Some("1".into()), Some("a".into())] }, &Names::default());
        assert_eq!(full[5], b'O');
    }

    #[test]
    fn commit_order_holds_back_later_commits() {
        // Two transactions of a database with a slot; the second prepared
        // commits first and must not overtake the first.
        let db = 0xC0DE_0001u64;
        let slot = create_slot("order_test_slot", "test_decoding", db, "d", None, None).unwrap();
        let t = Layout::of_text((*rel(true)).clone());
        record(db, 11, &t, Raw::Insert { new: vec![(0, 0, b"1".to_vec())] });
        record(db, 12, &t, Raw::Insert { new: vec![(0, 0, b"2".to_vec())] });
        let first = prepare(db, 11, &[(11, true)], false).unwrap().unwrap();
        let second = prepare(db, 12, &[(12, true)], false).unwrap().unwrap();
        second.release();
        assert!(slot.pending(0, 10).unwrap().is_empty());
        first.release();
        let got = slot.pending(0, 10).unwrap();
        assert_eq!(got.len(), 2);
        assert!(got[0].lsn < got[1].lsn);
        assert_eq!(got[0].xid, 11);
        slot.confirm(got[0].lsn + 1);
        assert_eq!(slot.pending(0, 10).unwrap().len(), 1);
        // A rolled-back member's rows are dropped, and an abandoned place
        // does not hold the stream.
        record(db, 13, &t, Raw::Insert { new: vec![(0, 0, b"3".to_vec())] });
        assert!(prepare(db, 13, &[(13, false)], false).unwrap().is_none());
        record(db, 14, &t, Raw::Insert { new: vec![(0, 0, b"4".to_vec())] });
        drop(prepare(db, 14, &[(14, true)], false));
        record(db, 15, &t, Raw::Insert { new: vec![(0, 0, b"5".to_vec())] });
        prepare(db, 15, &[(15, true)], false).unwrap().unwrap().release();
        assert_eq!(slot.pending(0, 10).unwrap().len(), 2);
        drop_slot(db, "order_test_slot").unwrap();
    }

    /// A slot made while a commit waits (for its Raft group, or its file) is
    /// not given it, and is not handed out before it is visible either.
    #[tokio::test]
    async fn a_new_slot_waits_for_the_commits_before_it() {
        let (db, other) = (0xC0DE_0006u64, 0xC0DE_0007u64);
        create_slot("waits_first", "test_decoding", db, "d", None, None).unwrap();
        create_slot("waits_other", "test_decoding", other, "o", None, None).unwrap();
        let table = Layout::of_text((*rel(true)).clone());
        let take = |database, tx| {
            record(database, tx, &table, Raw::Insert { new: vec![(0, 0, b"1".to_vec())] });
            prepare(database, tx, &[(tx, true)], false).unwrap().unwrap()
        };
        let (_elsewhere, before) = (take(other, 31), take(db, 32));
        let slot = create_slot("waits_second", "test_decoding", db, "d", None, None).unwrap();
        // One after it is the slot's own, and not waited for.
        let _after = take(db, 33);
        let short = std::time::Duration::from_millis(50);
        assert!(tokio::time::timeout(short, earlier_decided(&slot)).await.is_err(), "it did not wait");
        before.release();
        tokio::time::timeout(std::time::Duration::from_secs(10), earlier_decided(&slot)).await.expect("it still waits");
        assert!(slot.pending(0, 10).unwrap().is_empty());
        // The first slot of a database: the commit before it found none.
        let first = 0xC0DE_0008u64;
        let unseen = hold_place(first);
        assert!(prepare(first, 34, &[(34, true)], false).unwrap().is_none());
        let slot = create_slot("waits_unseen", "test_decoding", first, "f", None, None).unwrap();
        assert!(tokio::time::timeout(short, earlier_decided(&slot)).await.is_err(), "it did not wait");
        drop(unseen);
        tokio::time::timeout(std::time::Duration::from_secs(10), earlier_decided(&slot)).await.expect("it still waits");
        drop_slot(first, "waits_unseen").unwrap();
        for (database, name) in [(db, "waits_first"), (db, "waits_second"), (other, "waits_other")] {
            drop_slot(database, name).unwrap();
        }
    }

    #[test]
    fn another_databases_pending_commit_does_not_hold_the_stream() {
        let (a, b) = (0xC0DE_0002u64, 0xC0DE_0003u64);
        let slot = create_slot("order_test_other_db", "test_decoding", a, "a", None, None).unwrap();
        let _b_slot = create_slot("order_test_other_db_b", "test_decoding", b, "b", None, None).unwrap();
        let t = Layout::of_text((*rel(true)).clone());
        record(b, 21, &t, Raw::Insert { new: vec![(0, 0, b"b".to_vec())] });
        record(a, 22, &t, Raw::Insert { new: vec![(0, 0, b"a".to_vec())] });
        // Database b's commit takes its place first and is slow.
        let slow = prepare(b, 21, &[(21, true)], false).unwrap().unwrap();
        prepare(a, 22, &[(22, true)], false).unwrap().unwrap().release();
        assert_eq!(slot.pending(0, 10).unwrap().len(), 1, "a's commit is streamed without waiting for b's");
        slow.release();
        drop_slot(a, "order_test_other_db").unwrap();
        drop_slot(b, "order_test_other_db_b").unwrap();
    }

    /// Between customers a slot's name is its database's: neither creating nor
    /// dropping one says that, or changes what, another database has.
    #[test]
    fn a_slot_name_is_its_databases_among_customers() {
        let (a, b) = (0xC0DE_0004u64, 0xC0DE_0005u64);
        let name = "among_customers_slot";
        create_slot_among(true, name, "test_decoding", a, "a", None, None).unwrap();
        assert!(slot(b, name).is_none());
        let refused = drop_slot_among(true, b, name).unwrap_err();
        assert_eq!(refused, format!("replication slot \"{name}\" does not exist"));
        assert!(slot(a, name).is_some(), "dropped from another database");
        create_slot_among(true, name, "test_decoding", b, "b", None, None).unwrap();
        assert!(create_slot_among(true, name, "test_decoding", b, "b", None, None).err().unwrap().contains("already exists"));
        drop_slot_among(true, b, name).unwrap();
        assert!(slot(a, name).is_some());
        // One owner's server keeps one name for all, as a PostgreSQL cluster.
        assert!(create_slot(name, "test_decoding", b, "b", None, None).err().unwrap().contains("already exists"));
        drop_slot(b, name).unwrap();
        assert!(slot(a, name).is_none());
    }
}
