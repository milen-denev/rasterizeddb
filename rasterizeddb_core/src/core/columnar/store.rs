//! A columnar table's row groups on disk, and the freeze that makes them
//! (`.claude/plans/columnar.md`, A1).
//!
//! A columnar table is an ordinary table slot whose header records kind
//! `'C'`. Its own pointer and row files keep every row, so every existing
//! read, write-ahead log, MVCC, replication and dump path works on it
//! unchanged (the plan's "fallback", always correct). Rows that every
//! snapshot sees are also **frozen**: copied, column by column, into
//! immutable compressed row groups the vectorised engine reads (A3).
//!
//! Two schema sidecars beside the table's schema file, so a rename, a drop,
//! a copy and a backup carry them as they carry every `_schema_<TAG>.db`:
//!
//! - `<t>_schema_COLSEG.db`: row groups, back to back.
//! - `<t>_schema_COLMAN.db`: the manifest ([`super::group`]), one record per
//!   group with the pointer-file slots it was frozen from.
//!
//! A group and its manifest record are written as one logged transaction
//! ([`crate::core::torn_tail::SidecarWrites`]): after a crash both are there
//! or neither is.
//!
//! Freezing walks the pointer file from the first slot no group covers and
//! stops at the first row some snapshot does not see yet (one in flight, or
//! committed after the oldest running transaction began): a group always
//! covers one contiguous run of slots, a row for each, and the rows past the
//! last group are the unfrozen tail the engine reads from the row file.
//!
//! A columnar table's row group is never rewritten. An UPDATE or DELETE stamps the row's
//! pointer as in any table, and notes the row as changed ([`Changes`]): a
//! scan leaves it out of its group, and the query reads it, if its snapshot
//! sees it, where its pointer says ([`view`]). A change costs that note, and
//! the groups stay.

use std::collections::HashMap;
use std::io;
use std::sync::LazyLock;

use rclite::Arc;

use super::chunk::{Column, ColumnBuilder, Data};
use super::group::{self, GroupMeta, Manifest, GROUP_BYTES};
use super::marks::{self, Marks, Rows};
use super::types::{self, Class};
use crate::core::db_type::DbType;
use crate::core::mvcc::transaction::{FROZEN_TX, NO_TX};
use crate::core::mvcc::Visibility;
use crate::core::row::row_pointer::{RowPointer, RowPointerIterator, ROW_POINTER_RECORD_LEN};
use crate::core::row::schema::SchemaField;
use crate::core::row::table::{Table, Within};
use crate::core::storage_providers::traits::StorageIO;
use crate::core::torn_tail::{sidecar_name, SidecarWrites};

pub(crate) mod anew;
pub(crate) mod apart;
pub(crate) mod fills;
pub(crate) mod keys;
pub(crate) mod leave;
pub(crate) mod regroup;
pub(crate) mod carried;
#[cfg(feature = "sharding_raft")]
pub mod named;
pub mod rewrite;
pub(crate) mod scan;
pub mod stored;

pub use rewrite::reclaim_soon;

/// A row group and the rows of it (a bit each) that are gone for whoever
/// asked: `None` when none is.
pub type Gone = Option<std::sync::Arc<Vec<u64>>>;
pub type SeenGroup = (std::sync::Arc<GroupMeta>, Gone);

/// The rows of group `g` that `gone` leaves.
pub fn rows_left(g: &GroupMeta, gone: &Gone) -> u64 {
    (g.rows as u64).saturating_sub(gone.as_ref().map_or(0, |bits| marks::count(bits) as u64))
}

/// Suffix of the segment sidecar after the schema file's stem.
pub const SEG_SUFFIX: &str = "COLSEG.db";
/// Suffix of the manifest sidecar after the schema file's stem.
pub const MAN_SUFFIX: &str = "COLMAN.db";

/// One freeze at a time per table: the manifest's length and the segment's
/// end are read, then written at, under it.
static FREEZING: LazyLock<parking_lot::Mutex<HashMap<String, std::sync::Arc<tokio::sync::Mutex<()>>>>> =
    LazyLock::new(Default::default);

fn freeze_lock(key: &str) -> std::sync::Arc<tokio::sync::Mutex<()>> {
    FREEZING.lock().entry(key.to_string()).or_default().clone()
}

/// The columns a row group holds: every live schema field, in write order,
/// with the class each is stored as. Not the engine's own companions
/// ([`engine_made`]): a NULL flag is its column's validity in a group
/// ([`Cells`]), and nothing asks a group for the others.
pub fn group_fields(fields: &[SchemaField]) -> Vec<(SchemaField, Class)> {
    let mut live: Vec<SchemaField> = fields.iter().filter(|f| !f.is_deleted && !engine_made(f, fields)).cloned().collect();
    live.sort_by_key(|f| f.write_order);
    live.into_iter()
        .map(|f| {
            let class = class_for(&f);
            (f, class)
        })
        .collect()
}

/// Whether the engine made `field` for itself, beside a column of `fields`
/// or in every row. A name like one of its own is not enough: `__x` is a
/// column a user may declare, and so is `__null_x` where there is no `x`.
fn engine_made(field: &SchemaField, fields: &[SchemaField]) -> bool {
    use crate::core::rql::{collation, expression_key, nullable, row_version};
    let name = field.name.as_str();
    if !name.starts_with("__") {
        return false;
    }
    // (Of a dropped column too: its companion is no column of the user's.)
    let beside = |base: &str| fields.iter().any(|f| f.name.eq_ignore_ascii_case(base));
    if nullable::is_flag(name) {
        return beside(&name[nullable::NULL_FLAG_PREFIX.len()..]);
    }
    if nullable::is_tick_digit(name) {
        return beside(&name[nullable::TICK_DIGIT_PREFIX.len()..]);
    }
    if let Some((base, _)) = collation::companion_of(name) {
        return beside(base);
    }
    if let Some((base, _)) = crate::core::search::companion_of(name) {
        return beside(base);
    }
    if expression_key::is_column(name) {
        // The hash of the expression, as `expression_key` names it.
        let hash = &name[expression_key::PREFIX.len()..];
        return hash.len() == 16 && hash.bytes().all(|b| b.is_ascii_hexdigit());
    }
    name == row_version::COLUMN || (name == crate::core::ledger_hooks::LEDGER_TS && field.db_type == DbType::I64)
}

/// The first of `fields` whose values are not in one of `groups`, though
/// rows were written with them: before 1.2.10 a row group left out every
/// column whose name begins with `__`, a user's too. A column added after
/// the group was written is not in it either, and reads NULL there; the two
/// cannot be told apart, so a column with such a name is never read as NULL.
fn left_out<'a, 'g>(
    fields: impl IntoIterator<Item = &'a SchemaField>,
    groups: impl IntoIterator<Item = &'g std::sync::Arc<GroupMeta>>,
) -> Option<&'a SchemaField> {
    let named: Vec<&SchemaField> = fields.into_iter().filter(|f| f.name.starts_with("__")).collect();
    if named.is_empty() {
        return None;
    }
    let mut groups = groups.into_iter();
    groups.find_map(|g| named.iter().copied().find(|f| !g.fields.contains(&f.write_order)))
}

/// What a statement is told that needs `field`, which [`left_out`] found.
fn refuse_left_out(table: &str, field: &SchemaField) -> io::Error {
    io::Error::new(
        io::ErrorKind::Unsupported,
        format!(
            "column \"{0}\" cannot be read: row groups of \"{table}\" were written without it (before 1.2.10 columns whose names begin with \
             \"__\" were left out), and reading it as NULL is not supported; the other columns can be read, and DROP COLUMN \"{0}\" keeps them",
            field.name
        ),
    )
}

/// The class a field is stored as. A number whose slot is not the type's
/// usual width (an unconstrained NUMERIC keeps a 17-byte own-scale slot) is
/// kept as fixed bytes, as the row holds it.
pub fn class_for(field: &SchemaField) -> Class {
    let physical = field.db_type.physical();
    match types::class_of(&physical) {
        Class::Int { width, .. } if field.size != 0 && field.size != width as u32 => Class::Fixed(field.size as u16),
        Class::Fixed(_) if field.size != 0 => Class::Fixed(field.size as u16),
        class => class,
    }
}

/// Reads a table's manifest. A torn tail (a crash mid-append, never
/// committed) is ignored; the next freeze writes past the valid records.
pub async fn manifest<S: StorageIO>(io_schema: &Arc<S>) -> io::Result<Manifest> {
    let io = io_schema.try_create_new(sidecar_name(&**io_schema, MAN_SUFFIX)).await?;
    let len = io.get_len().await as usize;
    if len == 0 {
        return Ok(Manifest::default());
    }
    let mut bytes = vec![0u8; len];
    io.read_data_into_buffer(&mut 0, &mut bytes).await?;
    Manifest::replay(&bytes).map_err(|e| io::Error::new(io::ErrorKind::InvalidData, format!("{}: {e}", io.get_name())))
}

/// Reads one group's segment bytes, with what columns added since have in it
/// behind them ([`GroupMeta::tail`]).
pub async fn read_group<S: StorageIO>(io_schema: &Arc<S>, g: &GroupMeta) -> io::Result<Vec<u8>> {
    let mut bytes = stored_group(io_schema, g).await?;
    if let Some(tail) = &g.tail {
        bytes.extend_from_slice(tail);
    }
    Ok(bytes)
}

/// The bytes group `g` has in the segment file.
async fn stored_group<S: StorageIO>(io_schema: &Arc<S>, g: &GroupMeta) -> io::Result<Vec<u8>> {
    let io = io_schema.try_create_new(sidecar_name(&**io_schema, SEG_SUFFIX)).await?;
    let mut bytes = vec![0u8; g.seg_len as usize];
    let mut at = g.seg_offset;
    io.read_data_into_buffer(&mut at, &mut bytes).await?;
    Ok(bytes)
}

/// What one freeze did.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Frozen {
    pub groups: usize,
    pub rows: u64,
    /// The slot the unfrozen tail starts at now.
    pub frozen_slots: u64,
}

// ------------------------------------------------------------- changes

/// The rows of one group that are no longer the group's to give.
#[derive(Clone, Debug, Default)]
struct Changed {
    /// A bit for each: left out of every scan of the group.
    gone: std::sync::Arc<Vec<u64>>,
    /// Those of them (by row) some snapshot may still see, as their
    /// pointers say: read from the row file by every query. A query that
    /// finds one dead for every snapshot strikes it off.
    ask: std::sync::Arc<Vec<u32>>,
}

impl Changed {
    /// Notes row `row` of a group of `rows`; false when it was noted before.
    fn note(&mut self, row: u32, rows: u32, ask: bool) -> bool {
        let gone = std::sync::Arc::make_mut(&mut self.gone);
        gone.resize((rows as usize).div_ceil(64), 0);
        let (word, bit) = (row as usize / 64, 1u64 << (row % 64));
        if gone[word] & bit != 0 {
            return false;
        }
        gone[word] |= bit;
        if ask {
            std::sync::Arc::make_mut(&mut self.ask).push(row);
        }
        true
    }
}

/// What this process knows of a table's live row groups and of the rows
/// changed in them, kept on the table ([`Table::columnar_changes`]).
///
/// A change is noted after the row's pointer is stamped and before the
/// transaction that stamped it can commit ([`note_changes`]). A query takes
/// its snapshot first and reads this after: a change it does not find here
/// is one its snapshot does not see either. The group's `CHANGED` record is
/// on disk before the note: when the table is opened again, the pointers of
/// a changed group are read to find the rows.
#[derive(Default)]
pub struct Changes {
    state: tokio::sync::Mutex<State>,
    /// Held shared by every query for as long as it may read the segment
    /// file, and exclusively while groups are moved in it.
    segment: std::sync::Arc<tokio::sync::RwLock<()>>,
    /// The rows a new row group of this table ends at, when the table says
    /// (an analytics table's `row_group_size`); 0 for the engine's.
    rows_most: std::sync::atomic::AtomicU32,
    /// What is known of the keys its row groups hold; empty without a key.
    keys: keys::Cache,
    /// How this table's rows are named to a Raft group ([`named`]).
    #[cfg(feature = "sharding_raft")]
    digester: std::sync::OnceLock<super::digest::Digester>,
}

/// The row group size each table was given, by the name of its schema file:
/// a table made again (a rewrite, a change of access method) is another
/// `Table`, and keeps the size.
static GROUP_SIZES: std::sync::LazyLock<std::sync::Mutex<std::collections::HashMap<String, u32>>> = std::sync::LazyLock::new(Default::default);

/// Sets the rows a new row group of `table` ends at; `None` for the
/// engine's ([`group::rows_most`]).
pub fn set_rows_most<S: StorageIO>(table: &Table<S>, rows: Option<u32>) {
    let rows = rows.unwrap_or(0);
    if table.columnar_changes.rows_most.swap(rows, std::sync::atomic::Ordering::Relaxed) == rows {
        return;
    }
    let mut known = GROUP_SIZES.lock().unwrap_or_else(|e| e.into_inner());
    if rows == 0 {
        known.remove(&table.io_schema.get_name());
    } else {
        known.insert(table.io_schema.get_name(), rows);
    }
    drop(known);
}

fn rows_most_of<S: StorageIO>(table: &Table<S>) -> usize {
    let mut n = table.columnar_changes.rows_most.load(std::sync::atomic::Ordering::Relaxed);
    if n == 0 {
        let known = GROUP_SIZES.lock().unwrap_or_else(|e| e.into_inner());
        if !known.is_empty() {
            n = known.get(&table.io_schema.get_name()).copied().unwrap_or(0);
        }
    }
    match n {
        0 => group::rows_most(),
        n => (n as usize).clamp(group::GROUP_ROWS_LEAST, group::GROUP_ROWS),
    }
}

/// The transactions that changed how a table's row files are laid out, or
/// moved the rows that waited there out of the way first, oldest first, by
/// [`relaid_key`]. A snapshot that does not see the last of them would read
/// the rows of before by the layout of after.
static RELAID: LazyLock<parking_lot::Mutex<HashMap<String, Vec<u64>>>> = LazyLock::new(Default::default);

/// What [`note_relaid`] and its like know `table` by: its database and its
/// schema file. A file's name alone is not enough, two databases may have a
/// table of the same name, and their transactions are counted apart.
pub fn relaid_key<S: StorageIO>(table: &Table<S>) -> String {
    format!("{}\0{}", crate::core::row::table::database_of(table), table.io_schema.get_name())
}

fn check_relaid_key(key: &str) {
    if !key.contains('\0') {
        debug_assert!(false, "{key:?} is not a relaid_key");
        log::error!("columnar: {key:?} names no database, so no reader finds that its table was changed");
    }
}

/// Notes that `tx` lays the row files of a column-only table out anew: a
/// snapshot that does not see `tx` is refused from now on ([`view`],
/// [`seen`]), until every snapshot does. Called under the table's exclusive
/// lock. The mark before, for [`restore_relaid`] when the change is undone:
/// `tx` itself when it had changed the table already.
pub fn note_relaid(key: &str, tx: u64) -> Option<u64> {
    check_relaid_key(key);
    let mut all = RELAID.lock();
    let marks = all.entry(key.to_string()).or_default();
    if marks.last() == Some(&tx) {
        // Noted already, by an earlier ALTER of the same transaction. That
        // one may stand while this one is undone, to a savepoint between
        // them: the mark stays then, and goes with the first.
        return Some(tx);
    }
    let previous = marks.last().copied();
    marks.push(tx);
    previous
}

/// Puts back the mark [`note_relaid`] gave: `None` when there was none, or
/// when the table is dropped.
pub fn restore_relaid(key: &str, previous: Option<u64>) {
    check_relaid_key(key);
    let mut all = RELAID.lock();
    let Some(previous) = previous else {
        all.remove(key);
        return;
    };
    let marks = all.entry(key.to_string()).or_default();
    match marks.iter().position(|tx| *tx == previous) {
        Some(at) => marks.truncate(at + 1),
        None => *marks = vec![previous],
    }
}

/// The table known by `from` is known by `to` now: it was renamed.
pub fn move_relaid(from: &str, to: &str) {
    check_relaid_key(from);
    check_relaid_key(to);
    if from == to {
        return;
    }
    {
        let mut all = CARRIED.lock();
        match all.remove(from) {
            Some(groups) => _ = all.insert(to.to_string(), groups),
            None => _ = all.remove(to),
        }
    }
    apart::renamed(from, to);
    let mut all = RELAID.lock();
    // (What `to` has is of a table that was called so before.)
    match all.remove(from) {
        Some(marks) => _ = all.insert(to.to_string(), marks),
        None => _ = all.remove(to),
    }
}

/// The transaction that laid `table`'s row files out anew and that
/// `visibility` does not see, if there is one.
fn relaid_unseen<S: StorageIO>(table: &Table<S>, visibility: &Visibility) -> Option<u64> {
    let key = {
        let all = RELAID.lock();
        if all.is_empty() {
            return None;
        }
        drop(all);
        relaid_key(table)
    };
    let marks = RELAID.lock().get(&key).cloned()?;
    let horizon = table.version_horizon();
    let unseen = marks.iter().rev().copied().find(|tx| !horizon.aborted(*tx) && !visibility.visible(false, *tx, NO_TX));
    if unseen.is_none() && marks.iter().all(|tx| horizon.aborted(*tx) || (horizon.committed(*tx) && *tx < horizon.oldest_active())) {
        // Every snapshot there is sees them, and every one to come.
        let mut all = RELAID.lock();
        if all.get(&key) == Some(&marks) {
            all.remove(&key);
        }
    }
    unseen
}

/// What a snapshot older than a change of the table's layout is told.
fn relaid_message(table: &str) -> String {
    format!("could not serialize access: \"{table}\" was changed by ALTER TABLE after this transaction's snapshot; run it again")
}

/// Fails for a snapshot older than a change of `table`'s layout.
fn refuse_relaid<S: StorageIO>(table: &Table<S>, visibility: &Visibility) -> io::Result<()> {
    match relaid_unseen(table, visibility) {
        Some(_) => Err(io::Error::other(relaid_message(&table.schema.name))),
        None => Ok(()),
    }
}

/// [`refuse_relaid`] for a `DELETE`, which is run again under a new snapshot
/// where that can help.
fn refuse_relaid_delete<S: StorageIO>(table: &Table<S>, visibility: &Visibility) -> io::Result<()> {
    match relaid_unseen(table, visibility) {
        Some(by) => Err(conflict::<S>(format!("40001: {}", relaid_message(&table.schema.name)), by)),
        None => Ok(()),
    }
}

#[derive(Default)]
struct State {
    /// The live groups in slot order, once read.
    groups: Option<Vec<std::sync::Arc<GroupMeta>>>,
    changed: HashMap<u64, Changed>,
    /// The manifest's intact bytes, and the next group's id and place.
    valid_len: usize,
    next_id: u64,
    segment_end: u64,
    /// Slots before this one that no group covers hold no row for anyone:
    /// the tail starts here where that is past the last group.
    dead_to: u64,
    /// A column-only table's: `groups` are those not dropped for good, in
    /// the order they were added, each stamped with the transaction that
    /// added it and the one that dropped it; none covers a slot.
    only: bool,
    /// The groups of them (by address) made of rows moved out of the row
    /// files ([`move_waiting`]) since the table was opened.
    moved: std::collections::HashSet<u64>,
    /// The groups (by address) a transaction that keeps its snapshot does not
    /// see, though it made or replaced them itself ([`apart`]). Empty but for
    /// its time.
    apart: HashMap<u64, apart::Apart>,
    /// The rows deleted from groups that keep their bytes, by the group's
    /// address.
    marks: HashMap<u64, Marks>,
    /// The addresses of small groups that go with no other
    /// ([`rewrite`]): not looked at for that again.
    alone: std::collections::HashSet<u64>,
    /// The addresses of the groups whose records were written again under
    /// another id, by that id. Kept when the groups are read again.
    addrs: HashMap<u64, u64>,
    /// What the groups written without a column have in it ([`fills`]), and
    /// the transactions of those counted in `groups` that may still come to
    /// nothing.
    fills: Vec<group::Fill>,
    undecided: Vec<u64>,
    /// Held by the task that writes the manifest until its commit has ended,
    /// also when the statement that asked for it is gone.
    writing: std::sync::Arc<tokio::sync::Mutex<()>>,
}

impl State {
    /// The live groups, read from the manifest the first time, with the
    /// changed rows of those that have some.
    async fn load<S: StorageIO>(&mut self, table: &Table<S>) -> io::Result<()> {
        if self.groups.is_some() && self.undecided.is_empty() {
            apart::take(table, self);
            return Ok(());
        }
        if table.schema.special.is_column_only() {
            self.load_only(&table.io_schema, &table.version_horizon()).await?;
            apart::take(table, self);
            return Ok(());
        }
        drop(self.writing.clone().lock_owned().await);
        let manifest = manifest(&table.io_schema).await?;
        self.changed.clear();
        self.dead_to = 0;
        for g in manifest.live().filter(|g| g.changed) {
            self.changed.insert(g.id, changed_rows(table, g).await?);
        }
        self.valid_len = manifest.valid_len;
        self.next_id = self.next_id.max(manifest.next_id());
        // (Queries of this process may still read groups dropped behind it.)
        self.segment_end = self.segment_end.max(manifest.segment_end());
        self.groups = Some(manifest.live().cloned().map(std::sync::Arc::new).collect());
        Ok(())
    }

    /// [`Self::load`] for a column-only table.
    async fn load_only<S: StorageIO>(&mut self, io_schema: &Arc<S>, horizon: &crate::core::vacuum::VersionHorizon) -> io::Result<()> {
        self.settle_fills(horizon);
        if self.groups.is_some() {
            return Ok(());
        }
        // A write whose statement is gone may still be on its way.
        drop(self.writing.clone().lock_owned().await);
        let manifest = manifest(io_schema).await?;
        self.only = true;
        self.changed.clear();
        self.dead_to = 0;
        self.valid_len = manifest.valid_len;
        // (Never lower than it was: an id given to a write that failed, or
        // one whose record was cut away, is not given again.)
        self.next_id = self.next_id.max(manifest.next_id());
        let mut held: Vec<GroupMeta> = manifest.groups.into_iter().filter(|g| g.dropped_tx != Some(NO_TX)).collect();
        for g in &mut held {
            g.addr = self.addrs.get(&g.id).copied().unwrap_or(g.id);
        }
        if !self.addrs.is_empty() {
            let there: std::collections::HashSet<u64> = held.iter().map(|g| g.id).collect();
            self.addrs.retain(|id, _| there.contains(id));
        }
        held.sort_by_key(|g| g.addr);
        self.marks = manifest.marks.into_iter().map(|(id, m)| (self.addrs.get(&id).copied().unwrap_or(id), m)).collect();
        self.segment_end = self.segment_end.max(held.iter().map(|g| g.seg_offset + g.seg_len).max().unwrap_or(0));
        self.fills = manifest.fills;
        self.fill_in(&mut held, horizon)?;
        self.groups = Some(held.into_iter().map(std::sync::Arc::new).collect());
        Ok(())
    }

    fn live(&self) -> &[std::sync::Arc<GroupMeta>] {
        self.groups.as_deref().unwrap_or_default()
    }

    /// Whether `visibility` sees group `g`, dropped by `dropped`.
    fn sees(&self, g: &GroupMeta, visibility: &Visibility, dropped: Option<u64>) -> bool {
        visibility.visible(false, g.created_tx, dropped.unwrap_or(NO_TX))
            && (self.apart.is_empty() || self.apart.get(&g.addr).is_none_or(|apart| apart.seen(visibility)))
    }

    /// The rows of `g` that are gone for `visibility`, which sees the group.
    /// (A table none of whose rows were deleted so is asked nothing more.)
    fn gone(&self, g: &GroupMeta, visibility: &Visibility) -> Gone {
        if self.marks.is_empty() {
            return None;
        }
        self.marks.get(&g.addr)?.gone(g.created_tx, g.rows, visibility)
    }

    /// Adds to `records` what says that group `g` is another's name now: the
    /// one it has is dropped for good, and it is added under a new one with
    /// its bytes at `seg_offset`, dropped by `dropped` and with the rows
    /// `marks` has gone from it. Its address stays. What it is from then on.
    fn again(
        &mut self,
        g: &GroupMeta,
        seg_offset: u64,
        dropped: Option<u64>,
        marks: Option<&Marks>,
        records: &mut Vec<u8>,
    ) -> io::Result<GroupMeta> {
        // (Raised before the write: an id that may be on disk is not used
        // twice, whatever becomes of it.)
        let id = self.next_id;
        self.next_id += 1;
        let now = GroupMeta { id, seg_offset, dropped_tx: dropped, first_slot: id, ..g.clone() };
        records.extend(group::drop_record(g.id, NO_TX));
        records.extend(group::whole_records(&now, marks).map_err(io::Error::other)?);
        self.addrs.insert(id, now.addr);
        Ok(now)
    }

    /// The rows gone from the group of address `addr` are those of `marks`.
    fn unmark(&mut self, addr: u64, marks: Option<Marks>) {
        match marks {
            Some(marks) => _ = self.marks.insert(addr, marks),
            None => _ = self.marks.remove(&addr),
        }
    }

    /// Forgets the groups of these addresses, dropped for good.
    fn forget(&mut self, gone: &std::collections::HashSet<u64>) {
        if gone.is_empty() {
            return;
        }
        for g in self.live().iter().filter(|g| gone.contains(&g.addr)).map(|g| g.id).collect::<Vec<_>>() {
            self.addrs.remove(&g);
        }
        self.groups.get_or_insert_default().retain(|g| !gone.contains(&g.addr));
        self.moved.retain(|addr| !gone.contains(addr));
        self.apart.retain(|addr, _| !gone.contains(addr));
        self.alone.retain(|addr| !gone.contains(addr));
        self.marks.retain(|addr, _| !gone.contains(addr));
    }

    /// Puts `now` where the group of its address is, once the records of
    /// [`Self::again`] are written.
    fn replace(&mut self, now: GroupMeta) {
        if let Some(g) = self.groups.get_or_insert_default().iter_mut().find(|g| g.addr == now.addr) {
            self.addrs.remove(&g.id);
            *g = std::sync::Arc::new(now);
        }
    }

    fn frozen_slots(&self) -> u64 {
        self.live().last().map_or(0, |g| g.end_slot()).max(self.dead_to)
    }

    /// The group that covers `slot`.
    fn covering(&self, slot: u64) -> Option<&std::sync::Arc<GroupMeta>> {
        let live = self.live();
        let at = live.partition_point(|g| g.end_slot() <= slot);
        live.get(at).filter(|g| g.first_slot <= slot)
    }

    /// Appends `records` to the manifest, and `segment` (at `segment_end`)
    /// to the segment file, as one transaction.
    async fn write<S: StorageIO>(&mut self, io_schema: &Arc<S>, records: &[u8], segment: &[u8]) -> io::Result<()> {
        let place = self.segment_end;
        self.write_at(io_schema, records, place, segment).await?;
        self.segment_end = place + segment.len() as u64;
        Ok(())
    }

    /// [`Self::write`], with `segment` at `place` of the segment file.
    ///
    /// The groups in memory are taken out until it has ended well: when it
    /// fails, or the statement is dropped while it waits, whoever comes next
    /// reads what is on disk. And it ends in a task of its own: a statement
    /// dropped between the commit and what follows it would leave a manifest
    /// longer than this process takes it to be, and the next write would cut
    /// a committed record off.
    async fn write_at<S: StorageIO>(&mut self, io_schema: &Arc<S>, records: &[u8], place: u64, segment: &[u8]) -> io::Result<()> {
        let man_name = sidecar_name(&**io_schema, MAN_SUFFIX);
        let mut writes = SidecarWrites::default();
        if !segment.is_empty() {
            writes.write_at(sidecar_name(&**io_schema, SEG_SUFFIX), place, segment);
        }
        writes.add(man_name.clone(), records);
        let turn = self.writing.clone().lock_owned().await;
        let groups = self.groups.take();
        let (files, len) = (io_schema.clone(), self.valid_len);
        let work = async move {
            let _turn = turn;
            let man = files.try_create_new(man_name).await?;
            if man.get_len().await as usize != len {
                // A torn record no commit finished: cut before anything is
                // appended after it, or the replay would refuse the intact
                // record behind it.
                man.truncate(len as u64).await?;
            }
            writes.commit(&*files).await
        };
        if io_schema.kv_state_now().is_some() {
            // (A key/value store keeps a statement's commits together: only
            // in the statement's own task.)
            work.await?;
        } else {
            tokio::spawn(work).await.unwrap_or_else(|e| Err(io::Error::other(e)))?;
        }
        self.groups = groups;
        self.valid_len += records.len();
        Ok(())
    }
}

/// The pointer records of `n` slots from `first`.
async fn pointers<S: StorageIO>(table: &Table<S>, first: u64, n: usize) -> io::Result<Vec<RowPointer>> {
    let io = table.io_pointers()?;
    let mut bytes = vec![0u8; n * ROW_POINTER_RECORD_LEN];
    io.read_data_into_buffer(&mut (first * ROW_POINTER_RECORD_LEN as u64), &mut bytes).await?;
    Ok(bytes.chunks_exact(ROW_POINTER_RECORD_LEN).map(|b| RowPointer::from_slice(b.try_into().expect("one record"))).collect())
}

/// The rows of `g` whose pointers were stamped, or never held a row.
async fn changed_rows<S: StorageIO>(table: &Table<S>, g: &GroupMeta) -> io::Result<Changed> {
    // No outcome is forgotten between the read of a stamp and the question.
    let _reading = table.reading()?;
    let horizon = table.version_horizon();
    let mut out = Changed::default();
    for (i, p) in pointers(table, g.first_slot, g.slots as usize).await?.iter().enumerate() {
        let dead = horizon.is_reclaimable(p.deleted, p.xmin, p.xmax) || p.deleted;
        if dead || p.xmax != NO_TX {
            out.note(i as u32, g.rows, !dead);
        }
    }
    Ok(out)
}

/// Notes that the versions in `slots` were stamped by a transaction still
/// running: whatever row groups hold them leave them to their pointers from
/// now on. Called with the stamps in the pointer file and before the
/// statement's commit.
pub async fn note_changes<S: StorageIO>(table: &Table<S>, slots: &[u64]) -> io::Result<()> {
    // (A column-only table's groups hold no slot's row.)
    if !table.schema.special.is_columnar() || table.schema.special.is_column_only() || slots.is_empty() {
        return Ok(());
    }
    let mut state = table.columnar_changes.state.lock().await;
    state.load(table).await?;
    let mut rows: Vec<(u64, u32, u32)> = Vec::with_capacity(slots.len());
    for slot in slots {
        if let Some(g) = state.covering(*slot) {
            rows.push((g.id, (slot - g.first_slot) as u32, g.rows));
        }
    }
    let mut first: Vec<u64> = rows.iter().map(|(id, ..)| *id).filter(|id| !state.changed.contains_key(id)).collect();
    first.sort_unstable();
    first.dedup();
    if !first.is_empty() {
        let records: Vec<u8> = first.iter().flat_map(|id| group::changed_record(*id)).collect();
        state.write(&table.io_schema, &records, &[]).await?;
    }
    for (id, row, of) in rows {
        state.changed.entry(id).or_default().note(row, of, true);
    }
    Ok(())
}

// --------------------------------------------------------------- views

/// A table as one query reads it.
pub struct View {
    /// The live groups, each with the rows (a bit each) to leave out.
    pub groups: Vec<(std::sync::Arc<GroupMeta>, Option<std::sync::Arc<Vec<u64>>>)>,
    /// The rows no group gives: those changed since it was frozen and those
    /// never frozen, as the query's snapshot sees them: their columns by
    /// field, at most a group's rows at a time, and how many rows.
    pub loose: Vec<(Vec<Column>, usize)>,
    /// Whether a freeze would take enough of them to be worth it.
    pub freeze: bool,
    /// Keeps the groups' bytes where they are.
    pub segment: tokio::sync::OwnedRwLockReadGuard<()>,
}

/// More rows than this outside the row groups are not read for a query: it
/// is left to the row executor.
pub const LOOSE_MOST: u64 = 4 << 20;

/// Slots in a column-only table's row files from which a query has them
/// moved into row groups ([`move_tail`]).
const MOVE_AT: u64 = 4096;

/// The same of a table that is not columnar, read beside one that is: all of
/// its rows, every time.
const ROWS_MOST: u64 = 1 << 20;

/// Holds the table's column file as it is, for a reader that asks for none
/// of its rows.
pub async fn held<S: StorageIO>(table: &Table<S>) -> tokio::sync::OwnedRwLockReadGuard<()> {
    table.columnar_changes.segment.clone().read_owned().await
}

/// The table under `visibility`, the snapshot taken before this is called;
/// `fields` are those whose loose values are wanted. `None` when too many
/// rows lie outside the groups. Without `waiting`, the rows outside a
/// column-only table's groups are not read: a write that asks which rows of
/// the groups it is to take finds the others by itself, however many wait.
pub async fn view<S: StorageIO>(
    table: &Table<S>,
    visibility: &Visibility,
    fields: &[SchemaField],
    waiting: bool,
) -> io::Result<Option<View>> {
    // No compaction moves a row while its slot is in hand, and no sweep
    // gives away the bytes of one.
    let _gate = table.compaction_gate.read().await;
    let _reading = table.reading()?;
    let segment = table.columnar_changes.segment.clone().read_owned().await;
    let slots = if waiting || !table.schema.special.is_column_only() {
        table.io_pointers()?.get_len().await / ROW_POINTER_RECORD_LEN as u64
    } else {
        0
    };
    let columnar = table.schema.special.is_columnar();
    let (groups, ask, frozen, freeze) = if !columnar {
        (Vec::new(), Vec::new(), 0, false)
    } else if table.schema.special.is_column_only() {
        refuse_relaid(table, visibility)?;
        // The groups this snapshot sees added and not dropped; every row of
        // the row files is outside them.
        let mut state = table.columnar_changes.state.lock().await;
        state.load(table).await?;
        let seen = |g: &&std::sync::Arc<GroupMeta>| state.sees(g, visibility, g.dropped_tx);
        if let Some(field) = left_out(fields, state.live().iter().filter(seen)) {
            return Err(refuse_left_out(&table.schema.name, field));
        }
        let groups: Vec<_> = state.live().iter().filter(seen).map(|g| (g.clone(), state.gone(g, visibility))).collect();
        (groups, Vec::new(), 0, slots >= MOVE_AT)
    } else {
        let mut state = table.columnar_changes.state.lock().await;
        state.load(table).await?;
        if state.live().iter().any(|g| g.rows as u64 != g.slots) {
            // Written before a group had a row for every slot.
            return Ok(None);
        }
        if left_out(fields, state.live()).is_some() {
            // The row files have its values: the row executor's, until the
            // table is frozen again ([`freeze`]).
            return Ok(None);
        }
        let groups: Vec<_> = state.live().iter().map(|g| (g.clone(), state.changed.get(&g.id).map(|c| c.gone.clone()))).collect();
        let ask: Vec<_> = state
            .live()
            .iter()
            .filter_map(|g| Some((g.id, g.first_slot, state.changed.get(&g.id)?.ask.clone())))
            .filter(|(.., ask)| !ask.is_empty())
            .collect();
        let frozen = state.frozen_slots();
        let freeze = slots.saturating_sub(frozen) >= worth(state.live().last().map(|g| &**g), rows_most_of(table));
        (groups, ask, frozen, freeze)
    };
    let tail = slots.saturating_sub(frozen);
    let most = if columnar { LOOSE_MOST } else { ROWS_MOST };
    #[cfg(test)]
    let most = scan::for_tests::loose_most(&table.schema.name).unwrap_or(most);
    // (A column-only table's slots are mostly those of rows moved out of
    // them: the rows this snapshot sees are counted below.)
    let only = table.schema.special.is_column_only();
    if !only && tail + ask.iter().map(|a| a.2.len() as u64).sum::<u64>() > most {
        return Ok(None);
    }
    let horizon = table.version_horizon();
    let mut seen: Vec<RowPointer> = Vec::new();
    for (id, first, rows) in ask {
        let mut rows = rows.to_vec();
        rows.sort_unstable();
        let mut dead: Vec<u32> = Vec::new();
        // Rows that lie close together by one read.
        let mut i = 0;
        while i < rows.len() {
            let from = rows[i];
            let n = rows[i..].iter().take_while(|r| **r - from < 4096).count();
            let records = pointers(table, first + from as u64, (rows[i + n - 1] - from) as usize + 1).await?;
            for r in &rows[i..i + n] {
                let p = &records[(r - from) as usize];
                if visibility.visible(p.deleted, p.xmin, p.xmax) {
                    seen.push(p.clone());
                } else if horizon.is_reclaimable(p.deleted, p.xmin, p.xmax) {
                    dead.push(*r);
                }
            }
            i += n;
        }
        if !dead.is_empty() {
            let mut state = table.columnar_changes.state.lock().await;
            if let Some(c) = state.changed.get_mut(&id) {
                std::sync::Arc::make_mut(&mut c.ask).retain(|r| dead.binary_search(r).is_err());
            }
        }
    }
    let mut at = frozen;
    while at < slots {
        let n = (slots - at).min(16 << 10);
        seen.extend(pointers(table, at, n as usize).await?.into_iter().filter(|p| visibility.visible(p.deleted, p.xmin, p.xmax)));
        at += n;
        // The row executor's, which scans them where they are ([`scan`]).
        if only && seen.len() as u64 > most {
            return Ok(None);
        }
    }
    let mut loose = Vec::new();
    let io_rows = table.io_rows()?.clone();
    for some in seen.chunks(group::rows_most()) {
        let mut rows = Cells::new(table, fields);
        if !fields.is_empty() {
            for p in some {
                let row = p.fetch_row(io_rows.clone(), &rows.fetch).await.map_err(io::Error::from)?;
                rows.push(&row)?;
            }
        }
        loose.push((rows.finish().1, some.len()));
    }
    Ok(Some(View { groups, loose, freeze, segment }))
}

/// Rows read from the row file, column by column.
struct Cells {
    table: String,
    fields: Vec<SchemaField>,
    classes: Vec<Class>,
    fetch: crate::core::row::row::RowFetch,
    /// A cell's column, and whether it is that column's NULL flag.
    by_id: HashMap<u32, (usize, bool)>,
    builders: Vec<ColumnBuilder>,
    /// Where the row in hand has each column, and which it says are NULL.
    at: Vec<Option<usize>>,
    null: Vec<bool>,
    rows: usize,
    bytes: usize,
}

impl Cells {
    fn new<S: StorageIO>(table: &Table<S>, fields: &[SchemaField]) -> Cells {
        let classes: Vec<Class> = fields.iter().map(class_for).collect();
        let id = |f: &SchemaField| crate::core::row::row::schema_id_of(f.write_order);
        let mut read = fields.to_vec();
        let mut by_id: HashMap<u32, (usize, bool)> = fields.iter().enumerate().map(|(i, f)| (id(f), (i, false))).collect();
        for (i, f) in fields.iter().enumerate() {
            if let Some(flag) = crate::core::rql::nullable::flag_field(&f.name, &table.schema.fields) {
                by_id.insert(id(flag), (i, true));
                read.push(flag.clone());
            }
        }
        Cells {
            table: table.schema.name.clone(),
            fetch: crate::core::rql::join::fetch_for(&read, &table.schema.fields),
            by_id,
            builders: classes.iter().map(|c| ColumnBuilder::new(*c, 0)).collect(),
            at: vec![None; fields.len()],
            null: vec![false; fields.len()],
            fields: fields.to_vec(),
            classes,
            rows: 0,
            bytes: 0,
        }
    }

    fn push(&mut self, row: &crate::core::row::row::Row) -> io::Result<()> {
        self.push_with(row.columns.len(), |k| {
            let c = &row.columns[k];
            (c.schema_id, c.data.into_slice(), c.column_type == DbType::NULL)
        })
    }

    /// A row of `n` cells: `cell` gives each one's schema id, its bytes and
    /// whether it is a NULL by its type.
    fn push_with<'a>(&mut self, n: usize, cell: impl Fn(usize) -> (u32, &'a [u8], bool)) -> io::Result<()> {
        self.at.fill(None);
        self.null.fill(false);
        for k in 0..n {
            let (id, data, _) = cell(k);
            match self.by_id.get(&id) {
                Some((i, false)) => _ = self.at[*i].get_or_insert(k),
                Some((i, true)) => self.null[*i] |= crate::core::rql::nullable::flag_is_set(data),
                None => {}
            }
        }
        for (i, b) in self.builders.iter_mut().enumerate() {
            // (None: a column added after the row was written.)
            let cell = self.at[i].filter(|_| !self.null[i]).map(&cell).filter(|c| !c.2).map(|c| c.1);
            self.bytes += cell.map_or(0, |c| c.len());
            b.push(cell).map_err(|e| {
                io::Error::new(io::ErrorKind::InvalidData, format!("{}.{}: {e}", self.table, self.fields[i].name))
            })?;
        }
        self.rows += 1;
        Ok(())
    }

    /// A row that is none: the one before it again, which costs the least
    /// to store.
    fn push_filler(&mut self) {
        self.builders.iter_mut().for_each(ColumnBuilder::repeat);
        self.rows += 1;
    }

    fn finish(self) -> (Vec<Class>, Vec<Column>) {
        (self.classes, self.builders.into_iter().map(ColumnBuilder::finish).collect())
    }
}

// --------------------------------------------------------------- freeze

/// A last group of fewer rows is made again with those that came behind it,
/// so that a table filled a few rows at a time does not end up in as many
/// groups.
fn small(most: usize) -> u32 {
    most as u32 / 2
}

/// The rows behind the last row group that make a freeze worth it: an eighth
/// of that group where it is made again, so that all the times it is cost a
/// few times its rows and no more. Fewer are read from the row file by each
/// query.
fn worth(last: Option<&GroupMeta>, most: usize) -> u64 {
    (last.filter(|g| g.rows < small(most)).map_or(0, |g| g.rows as u64) / 8).max(64)
}

/// Freezes `table`'s settled rows into row groups, the last ones too when
/// there are enough of them ([`worth`]) or `all` are to go; the rest stays
/// in the tail for the next freeze. Returns what it wrote.
pub async fn freeze<S: StorageIO>(table: &Table<S>, all: bool) -> io::Result<Frozen> {
    if !table.schema.special.is_columnar() {
        return Ok(Frozen::default());
    }
    if table.schema.special.is_column_only() {
        let _ = all;
        return move_tail(table).await;
    }
    let lock = freeze_lock(&table.io_schema.get_name());
    let _held = lock.lock().await;
    let mut out = Frozen::default();
    let without = {
        let live = group_fields(&table.schema.fields);
        let mut state = table.columnar_changes.state.lock().await;
        state.load(table).await?;
        left_out(live.iter().map(|(f, _)| f), state.live()).is_some()
    };
    if without {
        // The groups are copies: made again from the row files, with it.
        unfreeze(table).await?;
    }
    drop_dead(table).await?;
    loop {
        let (rows, more) = freeze_one(table, all).await?;
        out.groups += (rows > 0) as usize;
        out.rows += rows as u64;
        if !more {
            break;
        }
    }
    tidy(table).await?;
    {
        let permit = cut_permit();
        rewrite::shorten(table, permit.is_some(), false).await?;
    }
    out.frozen_slots = table.columnar_changes.state.lock().await.frozen_slots();
    if out.groups > 0 {
        log::info!(
            "columnar: froze {} rows of {} into {} row group(s); tail starts at slot {}",
            out.rows,
            table.schema.name,
            out.groups,
            out.frozen_slots
        );
    }
    Ok(out)
}

/// What a table's row groups are, for the catalogue views.
#[derive(Debug, Clone, Default)]
pub struct Figures {
    pub groups: u64,
    /// The rows the groups give: those changed since are not among them.
    pub rows: u64,
    /// The slot the unfrozen tail starts at: 0 for a column-only table,
    /// whose groups cover no slots.
    pub frozen_slots: u64,
    /// The rows no group gives. For a column-only table those the snapshot
    /// sees, by [`figures_seen`]; the slots past the groups otherwise, with
    /// dead rows among them.
    pub outside: u64,
    pub bytes: u64,
    /// By the schema field's write order.
    pub columns: std::collections::BTreeMap<u64, ColumnFigures>,
}

#[derive(Debug, Clone, Default)]
pub struct ColumnFigures {
    pub bytes: u64,
    /// As the row groups were written: NULLs in rows deleted since are
    /// counted too.
    pub nulls: u64,
    /// How many chunks each encoding has.
    pub encodings: std::collections::BTreeMap<&'static str, u64>,
}

/// [`Figures`] of what is committed now. The rows outside are not counted
/// one by one ([`Figures::outside`]).
pub async fn figures<S: StorageIO>(table: &Table<S>) -> io::Result<Figures> {
    let now = table.visibility_for(FROZEN_TX);
    let slots = table.io_pointers()?.get_len().await / ROW_POINTER_RECORD_LEN as u64;
    figures_of(table, &now, slots).await
}

/// [`Figures`] as `visibility` sees them, a statement's snapshot: a column-only
/// table's groups are those a query under it reads, and the rows that wait
/// outside them are counted, unless there are more slots than a query reads
/// ([`LOOSE_MOST`]): then the slots are.
pub async fn figures_seen<S: StorageIO>(table: &Table<S>, visibility: &Visibility) -> io::Result<Figures> {
    // As [`view`]: no row moves to another slot while they are counted.
    let _gate = table.compaction_gate.read().await;
    let _reading = table.reading()?;
    let slots = table.io_pointers()?.get_len().await / ROW_POINTER_RECORD_LEN as u64;
    let mut out = figures_of(table, visibility, slots).await?;
    if table.schema.special.is_column_only() && slots <= LOOSE_MOST {
        out.outside = 0;
        let mut at = 0;
        while at < slots {
            let n = (slots - at).min(16 << 10);
            let some = pointers(table, at, n as usize).await?;
            out.outside += some.iter().filter(|p| visibility.visible(p.deleted, p.xmin, p.xmax)).count() as u64;
            at += n;
        }
    }
    Ok(out)
}

/// The committed rows of a column-only table's groups: an estimate for the
/// catalogue, which reads no pointer and no column's figures.
pub async fn grouped_rows<S: StorageIO>(table: &Table<S>) -> io::Result<u64> {
    // (As no transaction: nothing in `apart` is kept from it.)
    let now = table.visibility_for(FROZEN_TX);
    let mut state = table.columnar_changes.state.lock().await;
    state.load(table).await?;
    let mut rows = 0;
    for g in state.live().iter().filter(|g| now.visible(false, g.created_tx, g.dropped_tx.unwrap_or(NO_TX))) {
        rows += rows_left(g, &state.gone(g, &now)).saturating_sub(state.changed.get(&g.id).map_or(0, |c| marks::count(&c.gone) as u64));
    }
    Ok(rows)
}

/// The figures of the groups `visibility` sees, of a table of `slots` slots.
async fn figures_of<S: StorageIO>(table: &Table<S>, visibility: &Visibility, slots: u64) -> io::Result<Figures> {
    let mut state = table.columnar_changes.state.lock().await;
    state.load(table).await?;
    // A column-only table's groups are there and gone as their transactions
    // came out: one of a load still running, or rolled back, is not counted,
    // and one whose drop was rolled back is.
    let only = state.only;
    let frozen_slots = if only { 0 } else { state.frozen_slots() };
    let mut out = Figures { frozen_slots, outside: slots.saturating_sub(frozen_slots), ..Figures::default() };
    let counted = |g: &&std::sync::Arc<GroupMeta>| {
        if only { state.sees(g, visibility, g.dropped_tx) } else { g.dropped_tx.is_none() }
    };
    for g in state.live().iter().filter(counted) {
        let gone = if only {
            state.gone(g, visibility).map_or(0, |bits| marks::count(&bits) as u64)
        } else {
            state.changed.get(&g.id).map_or(0, |c| marks::count(&c.gone) as u64)
        };
        out.groups += 1;
        out.rows += (g.rows as u64).saturating_sub(gone);
        out.bytes += g.seg_len;
        for (field, chunk) in g.fields.iter().zip(&g.columns) {
            let c = out.columns.entry(*field).or_default();
            c.bytes += chunk.len as u64;
            c.nulls += chunk.stats.nulls as u64;
            *c.encodings.entry(chunk.encoding.name()).or_default() += 1;
        }
    }
    Ok(out)
}

/// Drops the row groups none of whose rows any snapshot sees.
async fn drop_dead<S: StorageIO>(table: &Table<S>) -> io::Result<()> {
    let _gate = table.compaction_gate.read().await;
    if table.is_retired() {
        return Ok(());
    }
    let mut state = table.columnar_changes.state.lock().await;
    state.load(table).await?;
    let dead: Vec<u64> = state
        .changed
        .iter()
        .filter(|(_, c)| c.ask.is_empty())
        .filter(|(id, c)| {
            let rows = state.live().iter().find(|g| g.id == **id).map_or(u64::MAX, |g| g.rows as u64);
            c.gone.iter().map(|w| w.count_ones() as u64).sum::<u64>() == rows
        })
        .map(|(id, _)| *id)
        .collect();
    if dead.is_empty() {
        return Ok(());
    }
    // That the rows are gone is on disk before their group is.
    crate::core::vacuum::outcome_barrier(&**table.io_pointers()?, &table.version_horizon())?;
    let tail = state.frozen_slots();
    let records: Vec<u8> = dead.iter().flat_map(|id| group::drop_record(*id, 0)).collect();
    state.write(&table.io_schema, &records, &[]).await?;
    state.groups.get_or_insert_default().retain(|g| !dead.contains(&g.id));
    state.changed.retain(|id, _| !dead.contains(id));
    state.dead_to = tail;
    Ok(())
}

/// One row group of the tail's settled rows: how many, and whether there may
/// be more behind them. Compaction waits for one group at most.
async fn freeze_one<S: StorageIO>(table: &Table<S>, all: bool) -> io::Result<(usize, bool)> {
    let _gate = table.compaction_gate.read().await;
    if table.is_retired() {
        return Ok((0, false));
    }
    let _reading = table.reading()?;
    let slots = table.io_pointers()?.get_len().await / ROW_POINTER_RECORD_LEN as u64;
    // Where the group starts, and the small one before it that it replaces.
    let (start_slot, frozen, again, least) = {
        let mut state = table.columnar_changes.state.lock().await;
        state.load(table).await?;
        let last = state.live().last();
        let least = if all { 1 } else { worth(last.map(|g| &**g), rows_most_of(table)) };
        let frozen = state.frozen_slots();
        match last.filter(|g| g.rows < small(rows_most_of(table))) {
            Some(g) => (g.first_slot, frozen, Some(g.id), least),
            None => (frozen, frozen, None, least),
        }
    };
    if slots.saturating_sub(frozen) < least {
        return Ok((0, false));
    }
    let field_list: Vec<SchemaField> = group_fields(&table.schema.fields).into_iter().map(|(f, _)| f).collect();
    if field_list.is_empty() {
        return Ok((0, false));
    }
    let horizon = table.version_horizon();
    let settled = |xmin: u64| xmin == FROZEN_TX || xmin == NO_TX || (horizon.committed(xmin) && xmin < horizon.oldest_active());
    let created_tx = horizon.oldest_active();

    let io_rows = table.io_rows()?.clone();
    let mut records = RowPointerIterator::new(table.io_pointers()?.clone()).await.map_err(io::Error::from)?;
    records.seek_to_byte_position(start_slot * ROW_POINTER_RECORD_LEN as u64).await.map_err(io::Error::from)?;
    let mut first_slot = start_slot;
    let mut cells = Cells::new(table, &field_list);
    // Rows that hold something, and those of them no group had.
    let (mut live, mut new) = (0usize, 0u64);
    let mut ended = false;
    while cells.rows < rows_most_of(table) && cells.bytes < GROUP_BYTES {
        let Some((at, pointer)) = records.next_row_pointer_with_offset().await.map_err(io::Error::from)? else {
            ended = true;
            break;
        };
        let slot = at / ROW_POINTER_RECORD_LEN as u64;
        if slot != first_slot + cells.rows as u64 {
            return Err(io::Error::other(format!(
                "{}: freeze expected slot {}, the pointer file gave {slot}",
                table.schema.name,
                first_slot + cells.rows as u64
            )));
        }
        if horizon.is_reclaimable(pointer.deleted, pointer.xmin, pointer.xmax) || pointer.deleted || horizon.aborted(pointer.xmin) {
            // Dead for every snapshot. Before the group's first row, the
            // group starts after it; behind it, it has a row nobody reads.
            if live == 0 {
                first_slot = slot + 1;
            } else {
                cells.push_filler();
            }
            continue;
        }
        if !settled(pointer.xmin) {
            ended = true;
            break;
        }
        // (A version already deleted, for some snapshots or all but the
        // oldest: in the group, and noted as changed below.)
        let row = pointer.fetch_row(io_rows.clone(), &cells.fetch).await.map_err(io::Error::from)?;
        cells.push(&row)?;
        live += 1;
        new += (slot >= frozen) as u64;
    }
    let rows = cells.rows;
    if new == 0 || (ended && new < least) {
        if live == 0 && first_slot > frozen {
            let mut state = table.columnar_changes.state.lock().await;
            if state.groups.is_some() && state.frozen_slots() == frozen {
                state.dead_to = first_slot;
            }
        }
        return Ok((0, false));
    }
    // A group says its rows are there with no outcome to ask for: those of
    // the transactions that wrote them are on disk first.
    crate::core::vacuum::outcome_barrier(&**table.io_pointers()?, &horizon)?;
    let (classes, cols) = cells.finish();
    let (bytes, columns) = group::encode_group(&classes, &cols).map_err(io::Error::other)?;

    let mut state = table.columnar_changes.state.lock().await;
    state.load(table).await?;
    if state.frozen_slots() != frozen {
        // The groups were dropped meanwhile: begin again.
        return Ok((0, true));
    }
    let meta = GroupMeta {
        id: state.next_id,
        addr: state.next_id,
        seg_offset: state.segment_end,
        seg_len: bytes.len() as u64,
        rows: rows as u32,
        created_tx,
        dropped_tx: None,
        first_slot,
        slots: rows as u64,
        changed: false,
        fields: field_list.iter().map(|f| f.write_order).collect(),
        columns,
        tail: None,
    };
    // A version stamped since it was read above: its writer noted nothing,
    // for no group had it. One stamped from now on is noted by its writer,
    // who waits for this lock.
    let changed = changed_rows(table, &meta).await?;
    let mut records = again.map_or(Vec::new(), |id| group::drop_record(id, created_tx));
    records.extend(group::add_record(&meta).map_err(io::Error::other)?);
    let mut meta = meta;
    if !changed.gone.is_empty() {
        records.extend(group::changed_record(meta.id));
        meta.changed = true;
    }
    state.write(&table.io_schema, &records, &bytes).await?;
    state.next_id += 1;
    if let Some(id) = again {
        state.changed.remove(&id);
        state.groups.get_or_insert_default().retain(|g| g.id != id);
    }
    if meta.changed {
        state.changed.insert(meta.id, changed);
    }
    state.groups.get_or_insert_default().push(std::sync::Arc::new(meta));
    Ok((new as usize, !ended))
}

/// Bytes of dropped groups a segment file may hold before the live ones are
/// moved together: a quarter of what those have, and these at least.
const WASTE: u64 = 4 << 20;

/// Whether the segment file holds enough room of groups no longer kept for
/// [`tidy`] to move the others together.
fn wasted(state: &State) -> bool {
    // With no group left, all of it.
    let live: u64 = state.live().iter().map(|g| g.seg_len).sum();
    let waste = state.segment_end.saturating_sub(live);
    waste > (live / 4).max(WASTE) || (state.live().is_empty() && waste > 0)
}

/// What a cut of a table's files asks for first, without waiting: `None`
/// while a snapshot backup copies files, each to the length it had when it
/// was listed.
#[cfg(feature = "s3_backup")]
fn cut_permit() -> Option<crate::core::backup::SharedGate> {
    crate::core::backup::try_compaction_permit()
}

#[cfg(not(feature = "s3_backup"))]
fn cut_permit() -> Option<()> {
    Some(())
}

/// Moves the last groups of the segment file into the room dropped ones left
/// before them, and cuts the file behind what is then the last. Only while
/// no query reads the file: one that does keeps the room for another time.
async fn tidy<S: StorageIO>(table: &Table<S>) -> io::Result<()> {
    let permit = cut_permit();
    tidy_with(table, permit.is_some()).await
}

/// [`tidy`]; `can_cut`: the caller has what [`cut_permit`] gives.
async fn tidy_with<S: StorageIO>(table: &Table<S>, can_cut: bool) -> io::Result<()> {
    let _gate = table.compaction_gate.read().await;
    if table.is_retired() {
        return Ok(());
    }
    let io_schema = &table.io_schema;
    {
        let mut state = table.columnar_changes.state.lock().await;
        state.load(table).await?;
        if !wasted(&state) {
            return Ok(());
        }
    }
    let Ok(_alone) = table.columnar_changes.segment.clone().try_write_owned() else { return Ok(()) };
    let mut state = table.columnar_changes.state.lock().await;
    state.load(table).await?;
    let seg_name = sidecar_name(&**io_schema, SEG_SUFFIX);
    let before = state.segment_end;
    loop {
        // The group furthest back, and the first room before it that it fits.
        let mut by_place: Vec<_> = state.live().to_vec();
        by_place.sort_by_key(|g| g.seg_offset);
        let Some(last) = by_place.last().cloned() else { break };
        let mut end = 0;
        let mut room = None;
        for g in &by_place {
            if g.seg_offset - end >= last.seg_len {
                room = Some(end);
                break;
            }
            end = g.seg_offset + g.seg_len;
        }
        let Some(at) = room else { break };
        let bytes = stored_group(io_schema, &last).await?;
        if state.only {
            // (It keeps its address, and with it the rows deleted from it.)
            let marks = state.marks.get(&last.addr).cloned();
            let mut records = Vec::new();
            let moved = state.again(&last, at, last.dropped_tx, marks.as_ref(), &mut records)?;
            state.write_at(io_schema, &records, at, &bytes).await?;
            state.replace(moved);
            continue;
        }
        let id = state.next_id;
        state.next_id += 1;
        let moved = GroupMeta { id, addr: id, seg_offset: at, ..(*last).clone() };
        let mut records = group::drop_record(last.id, NO_TX);
        records.extend(group::whole_records(&moved, None).map_err(io::Error::other)?);
        state.write_at(io_schema, &records, at, &bytes).await?;
        if let Some(c) = state.changed.remove(&last.id) {
            state.changed.insert(moved.id, c);
        }
        let groups = state.groups.get_or_insert_default();
        groups.retain(|g| g.id != last.id);
        let place = groups.partition_point(|g| g.first_slot < moved.first_slot);
        groups.insert(place, std::sync::Arc::new(moved));
    }
    let end = state.live().iter().map(|g| g.seg_offset + g.seg_len).max().unwrap_or(0);
    // (While a snapshot backup may be copying the file it keeps its length:
    // the copy reads as much as the file had when it was listed.)
    if end < before && can_cut {
        // The moves are on disk: their records no longer name what is cut.
        // (The kept reader goes first: it maps the file.)
        *table.columnar_seg.lock() = None;
        state.segment_end = end;
        io_schema.try_create_new(seg_name).await?.truncate(end).await?;
        log::info!("columnar: {}'s row groups moved together, {} MB given back", table.schema.name, (before - end) >> 20);
    }
    Ok(())
}

/// Drops every live row group of `table`: before its rows move to other
/// slots (compaction, which holds its gate), and around a change made
/// outside any transaction, which leaves no stamp. The rows are the tail's
/// then, until [`freeze`] runs again.
pub async fn unfreeze<S: StorageIO>(table: &Table<S>) -> io::Result<()> {
    // (A column-only table's groups are no copies of rows that move.)
    if !table.schema.special.is_columnar() || table.schema.special.is_column_only() {
        return Ok(());
    }
    let mut state = table.columnar_changes.state.lock().await;
    state.load(table).await?;
    let live: Vec<u64> = state.live().iter().map(|g| g.id).collect();
    if live.is_empty() {
        state.dead_to = 0;
        return Ok(());
    }
    let records: Vec<u8> = live.iter().flat_map(|id| group::drop_record(*id, 0)).collect();
    state.write(&table.io_schema, &records, &[]).await?;
    state.groups = Some(Vec::new());
    state.changed.clear();
    state.dead_to = 0;
    log::info!("columnar: {} changed; its {} row group(s) dropped until it is frozen again", table.schema.name, live.len());
    Ok(())
}

/// Drops every row group a table's files still name, for a table whose kind
/// changes: the caller has retired its instance, and none is open.
pub async fn forget<S: StorageIO>(io_schema: &Arc<S>) -> io::Result<()> {
    let manifest = manifest(io_schema).await?;
    if manifest.marked {
        return leave::start_anew(io_schema, &manifest).await;
    }
    let records: Vec<u8> = manifest.live().flat_map(|g| group::drop_record(g.id, 0)).collect();
    if records.is_empty() {
        return Ok(());
    }
    let mut state = State { valid_len: manifest.valid_len, ..State::default() };
    state.write(io_schema, &records, &[]).await
}

/// Empties the segment file of a table that is no longer columnar, once
/// [`forget`]'s records are on disk.
pub async fn give_back<S: StorageIO>(io_schema: &Arc<S>) -> io::Result<()> {
    io_schema.try_create_new(sidecar_name(&**io_schema, SEG_SUFFIX)).await?.truncate(0).await
}

// ---------------------------------------------------------- column-only

/// One row group ready to be added to a column-only table.
pub struct Encoded {
    bytes: Vec<u8>,
    columns: Vec<group::ChunkMeta>,
    rows: u32,
    fields: Vec<u64>,
    /// Those of its rows that were deleted before it was made.
    marks: Option<Marks>,
    /// A transaction whose rows it is of, when its maker's snapshot does not
    /// see that one ([`apart`]); [`NO_TX`] for none.
    after: u64,
}

impl Encoded {
    pub fn rows(&self) -> u32 {
        self.rows
    }

    /// Its bytes, where each column's chunk is in them, and the write order of
    /// the field each is.
    pub fn parts(&self) -> (&[u8], &[group::ChunkMeta], &[u64]) {
        (&self.bytes, &self.columns, &self.fields)
    }

    /// A group made elsewhere (a `.crdb` file's): its bytes, where each
    /// column's chunk is in them, and the write order of the field each is.
    pub fn from_parts(bytes: Vec<u8>, columns: Vec<group::ChunkMeta>, rows: u32, fields: Vec<u64>) -> Encoded {
        Encoded { bytes, columns, rows, fields, marks: None, after: NO_TX }
    }
}

/// The row groups of column-only `table` that `visibility` sees, to be read
/// one by one ([`read_group`]) while [`held`] is held: refused when one of
/// them lacks the values of a column, which would be read as NULL.
pub async fn seen<S: StorageIO>(table: &Table<S>, visibility: &Visibility) -> io::Result<Vec<SeenGroup>> {
    refuse_relaid(table, visibility)?;
    let groups = groups_seen(table, visibility).await?;
    let live = group_fields(&table.schema.fields);
    match left_out(live.iter().map(|(f, _)| f), groups.iter().map(|(g, _)| g)) {
        Some(field) => Err(refuse_left_out(&table.schema.name, field)),
        None => Ok(groups),
    }
}

/// [`seen`], whatever columns they have and whatever became of the table: for
/// who asks which groups there are, and not for their values.
pub(crate) async fn groups_seen<S: StorageIO>(table: &Table<S>, visibility: &Visibility) -> io::Result<Vec<SeenGroup>> {
    if !table.schema.special.is_column_only() {
        return Err(io::Error::other(format!("{} is not a column-only table", table.schema.name)));
    }
    let mut state = table.columnar_changes.state.lock().await;
    state.load(table).await?;
    let seen = state.live().iter().filter(|g| state.sees(g, visibility, g.dropped_tx));
    Ok(seen.map(|g| (g.clone(), state.gone(g, visibility))).collect())
}

/// The largest count column-only `table` holds in the whole-number column
/// `field` ([`count_of`]), in its row groups (by their statistics) and in the
/// rows that wait outside them: what a `SERIAL` counter is seeded from.
/// `None` for no such value.
///
/// Counted are the rows a new snapshot sees, those `tx` has deleted among
/// them (it may yet roll back), and those `tx` itself has written: as of now,
/// for its own snapshot may not see what it has moved.
///
/// [`count_of`]: crate::core::rql::sequence::count_of
pub async fn largest<S: StorageIO>(table: &Table<S>, field: &SchemaField, tx: u64) -> io::Result<Option<i64>> {
    use crate::core::rql::sequence;
    if !matches!(field.db_type, DbType::I16 | DbType::I32 | DbType::I64) {
        return Ok(None);
    }
    // As [`view`]: nothing moves or gives away a row while it is looked at.
    let _gate = table.compaction_gate.read().await;
    let _reading = table.reading()?;
    let _segment = held(table).await;
    let mut most: Option<i64> = None;
    let snapshots = [table.visibility_for(FROZEN_TX), table.visibility_now_for(tx)];
    for visibility in &snapshots {
        // (Of rows deleted from a group that keeps its bytes too: a counter
        // that starts too high is right as well.)
        for (g, _) in groups_seen(table, visibility).await? {
            // (A column the group was written without reads NULL.)
            let Some(chunk) = g.fields.iter().position(|f| *f == field.write_order).and_then(|at| g.columns.get(at)) else {
                continue;
            };
            let Some((_, high)) = chunk.stats.int_range else { continue };
            let count = |v: i128| i64::try_from(v).ok().and_then(sequence::count_of);
            if let Some(n) = count(high) {
                most = most.max(Some(n));
                continue;
            }
            // The highest is another shard's: this one's are below it.
            let column = group::decode_column(&read_group(&table.io_schema, &g).await?, chunk).map_err(io::Error::other)?;
            if let Data::Int(values) = &column.data {
                most = most.max(values.iter().enumerate().filter(|(i, _)| column.is_valid(*i)).filter_map(|(_, v)| count(*v)).max());
            }
        }
    }
    // The rows that waited before the layout changed cannot be read by it.
    // They were moved into the groups looked at above.
    let readable: Vec<&Visibility> = snapshots.iter().filter(|v| relaid_unseen(table, v).is_none()).collect();
    let fetch = crate::core::rql::join::fetch_for(std::slice::from_ref(field), &table.schema.fields);
    let io_rows = table.io_rows()?.clone();
    let slots = table.io_pointers()?.get_len().await / ROW_POINTER_RECORD_LEN as u64;
    let mut at = 0;
    while at < slots {
        let n = (slots - at).min(16 << 10);
        for p in pointers(table, at, n as usize).await? {
            if readable.iter().any(|v| v.visible(p.deleted, p.xmin, p.xmax)) {
                let row = p.fetch_row(io_rows.clone(), &fetch).await.map_err(io::Error::from)?;
                most = most.max(sequence::max_of_column(std::slice::from_ref(&row), field.write_order, &field.db_type));
            }
        }
        at += n;
    }
    Ok(most)
}

/// Where each field of a row of the row files comes from in a row group.
enum FromGroup {
    /// The group's column of that place among the live ones.
    Column(usize),
    /// Whether that column's value is NULL.
    IsNull(usize),
    /// The key a column with a collation of its own is compared by, made
    /// from that column's value: a group does not hold it.
    Key(usize, crate::core::rql::collation::Strength),
    /// Nothing: a dropped column, one the engine keeps for itself.
    Nothing,
}

/// How a row of a row group is written as one of the row files.
struct RowShape {
    live: Vec<(SchemaField, Class)>,
    /// Every field a row is stored with, in the order written.
    all: Vec<(SchemaField, FromGroup)>,
}

impl RowShape {
    fn of(fields: &[SchemaField]) -> RowShape {
        use crate::core::rql::{collation, nullable};
        let live = group_fields(fields);
        // The live column a name is of, itself or as its collation key.
        let of = |name: &str| {
            let name = collation::companion_of(name).map_or(name, |(base, _)| base);
            live.iter().position(|(l, _)| l.name.eq_ignore_ascii_case(name))
        };
        let mut all: Vec<SchemaField> = fields.to_vec();
        all.sort_by_key(|f| f.write_order);
        let all = all
            .into_iter()
            .map(|f| {
                let from = if f.is_deleted {
                    FromGroup::Nothing
                } else if let Some(at) = live.iter().position(|(l, _)| l.write_order == f.write_order) {
                    // (First: a user's column may be named like a flag.)
                    FromGroup::Column(at)
                } else if nullable::is_flag(&f.name) {
                    of(&f.name[nullable::NULL_FLAG_PREFIX.len()..]).map_or(FromGroup::Nothing, FromGroup::IsNull)
                } else if let Some((base, strength)) = collation::companion_of(&f.name) {
                    of(base).map_or(FromGroup::Nothing, |at| FromGroup::Key(at, strength))
                } else {
                    FromGroup::Nothing
                };
                (f, from)
            })
            .collect();
        RowShape { live, all }
    }

    /// The live columns of the group in `bytes` that a row is made of. One
    /// the group was written without is `None`: it reads NULL.
    fn columns(&self, bytes: &[u8], g: &GroupMeta) -> io::Result<Vec<Option<Column>>> {
        let mut read = vec![false; self.live.len()];
        for (_, from) in &self.all {
            if let FromGroup::Column(at) | FromGroup::IsNull(at) | FromGroup::Key(at, _) = from {
                read[*at] = true;
            }
        }
        self.live
            .iter()
            .zip(read)
            .map(|((f, _), read)| match g.fields.iter().position(|o| *o == f.write_order) {
                Some(k) if read => group::decode_column(bytes, &g.columns[k]).map(Some).map_err(io::Error::other),
                _ => Ok(None),
            })
            .collect()
    }

    /// Row `i` of the group `columns` are of.
    fn row(&self, columns: &[Option<Column>], i: usize, cell: &mut Vec<u8>) -> crate::core::row::row::RowWrite {
        use crate::core::row::row::{ColumnWritePayload, RowWrite};
        use crate::core::rql::nullable;
        use crate::memory_pool::MEMORY_POOL;
        let block = |bytes: &[u8]| {
            let mut b = MEMORY_POOL.acquire(bytes.len());
            b.into_slice_mut().copy_from_slice(bytes);
            b
        };
        let mut row = RowWrite { columns_writing_data: smallvec::SmallVec::with_capacity(self.all.len()) };
        for (field, from) in &self.all {
            let zero = || {
                if field.db_type.is_variable_width() {
                    return crate::memory_pool::MemoryBlock::default();
                }
                let mut zero = MEMORY_POOL.acquire(field.size as usize);
                zero.into_slice_mut().fill(0);
                zero
            };
            let data = match from {
                FromGroup::Column(at) => {
                    cell.clear();
                    match &columns[*at] {
                        Some(column) if chunk_cell(self.live[*at].1, column, i, cell) => block(cell.as_slice()),
                        _ => zero(),
                    }
                }
                FromGroup::Key(at, strength) => {
                    cell.clear();
                    match &columns[*at] {
                        Some(column) if chunk_cell(self.live[*at].1, column, i, cell) => {
                            block(&crate::core::rql::collation::key_bytes(cell, *strength))
                        }
                        _ => zero(),
                    }
                }
                FromGroup::IsNull(at) => block(&nullable::flag_bytes(columns[*at].as_ref().is_none_or(|c| !c.is_valid(i)))),
                FromGroup::Nothing => zero(),
            };
            row.columns_writing_data.push(ColumnWritePayload {
                data,
                write_order: field.write_order as u32,
                column_type: field.db_type.physical(),
                size: field.size,
            });
        }
        row
    }

    /// Notes in `hit` for which rows of the group `columns` are of, from row
    /// `first` on, the condition `plan` was made of is true. One that is gone
    /// is not asked: the condition may fail on it.
    fn ask(
        &self,
        plan: &crate::core::processor::transformer::TransformerPlan,
        fields: &[SchemaField],
        columns: &[Option<Column>],
        gone: &Gone,
        first: usize,
        hit: &mut [bool],
    ) -> Result<(), &'static str> {
        use crate::core::processor::concurrent_processor::{build_write_order_map, RowView};
        use crate::core::processor::transformer::TransformerProcessor;
        let mut transformers = smallvec::SmallVec::new();
        let mut between = smallvec::SmallVec::new();
        let mut processor = TransformerProcessor::new(&mut transformers, &mut between);
        processor.load_plan(plan);
        let mut answers = smallvec::SmallVec::new();
        let mut places: smallvec::SmallVec<[u8; 32]> = smallvec::SmallVec::new();
        let mut cell = Vec::new();
        let mut row = crate::core::row::row::Row::default();
        for (i, hit) in (first..).zip(hit.iter_mut()) {
            if gone.as_ref().is_some_and(|bits| marks::bit(bits, i)) {
                continue;
            }
            row.columns.clear();
            row.columns.extend(self.row(columns, i, &mut cell).columns_writing_data.into_iter().map(|c| {
                crate::core::row::row::Column { schema_id: c.write_order, data: c.data, column_type: c.column_type }
            }));
            if places.is_empty() {
                build_write_order_map(&mut places, &row, fields);
            }
            *hit = processor.execute_row(&RowView::new(&row, &places), &mut answers).map_err(|e| e.as_str())?;
        }
        Ok(())
    }

    /// Writes the rows of `g` that `wanted` says yes to into `table`'s row
    /// files, as `tx`: how many. The caller keeps the group's bytes where
    /// they are.
    async fn write_rows<S: StorageIO>(
        &self,
        table: &Table<S>,
        g: &GroupMeta,
        wanted: impl Fn(usize) -> bool,
        tx: u64,
    ) -> io::Result<u64> {
        let bytes = read_group(&table.io_schema, g).await?;
        let columns = self.columns(&bytes, g)?;
        drop(bytes);
        let mut cell = Vec::new();
        let mut written = 0u64;
        for i in (0..g.rows as usize).filter(|i| wanted(*i)) {
            // One statement may bring millions: it ends when it is told to.
            if written % 1024 == 0 {
                crate::core::cancel::step().await.map_err(|e| io::Error::other(e.as_str().to_string()))?;
            }
            let row = self.row(&columns, i, &mut cell);
            table.insert_row_in_txn(row, tx).await.map_err(|e| io::Error::other(e.to_string()))?;
            written += 1;
        }
        Ok(written)
    }
}

/// Rows that are deleted from the row groups they are in ([`mark_out`]) and
/// are still to be written as rows of the row files, by the same transaction.
pub struct Taken {
    /// Whether a condition that may answer anew each time it is asked
    /// ([`answers_anew`]) has chosen these rows. The caller asks such a one of
    /// the rows of the row files before any of these is written there, and
    /// takes each of these as it is.
    pub chosen: bool,
    /// Whether these are the rows the condition holds for, and not all there
    /// are, still to be asked it.
    exact: bool,
    /// The rows of each group: a bit for each, not the byte a condition gives
    /// it, for they are held while millions of rows are written.
    hits: std::vec::IntoIter<(std::sync::Arc<GroupMeta>, Rows)>,
    shape: RowShape,
    /// Keeps the groups' bytes where they are.
    _segment: tokio::sync::OwnedRwLockReadGuard<()>,
}

impl Taken {
    /// Whether any are left.
    pub fn more(&self) -> bool {
        !self.hits.as_slice().is_empty()
    }

    /// Writes those of the next groups, of so many that they are `most` rows
    /// or more, as `tx`: how many.
    pub async fn write<S: StorageIO>(&mut self, table: &Table<S>, tx: u64, most: u64) -> io::Result<u64> {
        let work = async {
            let mut brought = 0u64;
            while brought < most
                && let Some((g, hit)) = self.hits.next()
            {
                brought += self.shape.write_rows(table, &g, |i| hit.contains(i as u32), tx).await?;
            }
            Ok::<u64, io::Error>(brought)
        };
        carried::carried(work).await
    }
}

/// Brings rows of column-only `table`'s row groups into its row files, as
/// `tx`: those `written` (the condition of an `UPDATE` or a `DELETE`, and the
/// alias the table goes by in it) is true for, of the groups `visibility`
/// (the statement's snapshot) sees; every row for `None`.
///
/// They are deleted from the groups and written as rows by one transaction,
/// so a snapshot sees each row once, whoever looks. What the statement does
/// to them after that, it does as to rows of a row table: they are the
/// transaction's own by then. Another transaction that wants one of them
/// waits for this one to end.
///
/// A condition the columnar engine does not compute is asked of each row the
/// way the row executor asks it ([`rows_matching`], by `by_row`). One that
/// cannot be asked so brings every row, for a table of up to
/// [`BROUGHT_MOST`], and is refused for a larger one.
///
/// With `named` they are the rows those keys name instead, of those `written`
/// holds for if it is given, and none when a key has no row here nor in the
/// row files ([`waiting_named`], asked before).
///
/// Here the rows are found and deleted from their groups, and what is still
/// to be written is given back ([`Taken::write`]). Every conflict with
/// another transaction over a row of a group is met here. A change stream is
/// not told: no row has changed yet.
pub async fn mark_out(
    table: &Arc<Table<crate::core::storage_providers::backend::DbStorageProvider>>,
    written: Option<(&str, Option<&str>)>,
    by_row: Option<ByRow<'_>>,
    visibility: &Visibility,
    tx: u64,
    named: Option<&mut Named>,
) -> io::Result<Taken> {
    if !table.schema.special.is_column_only() {
        return Err(io::Error::other(format!("{} is not a column-only table", table.schema.name)));
    }
    if tx == NO_TX || tx == FROZEN_TX {
        return Err(io::Error::other("rows of a row group are changed by a transaction only"));
    }
    let marked = marks::enabled();
    // A `SKIP LOCKED` finds its rows without those another transaction
    // holds. They are in the groups all the same: a group none of whose
    // other rows is left is not to be dropped with them.
    let whole = visibility.skipping(false);
    // As in [`delete_where`].
    let _held = if marked { None } else { Some(freeze_lock(&table.io_schema.get_name()).lock_owned().await) };
    let segment = held(&**table).await;
    refuse_relaid_delete(&**table, visibility)?;
    {
        let mut state = table.columnar_changes.state.lock().await;
        state.load(&**table).await?;
        refuse_moved(&**table, &mut state, visibility)?;
    }
    let mut chosen = written.is_some_and(|(condition, _)| answers_anew(condition));
    let mut exact = true;
    let mut named = named;
    let hits = match (written, named.as_deref_mut()) {
        (None, Some(named)) => rows_named(&**table, named, visibility).await?,
        (None, None) => every_row(seen(&**table, visibility).await?),
        (Some((condition, alias)), _) => match super::exec::matching_rows(table.clone(), condition, alias, visibility).await {
            Ok(hits) => hits,
            Err(e) if e.starts_with("0A000") => {
                let asked = match by_row {
                    Some(by_row) => rows_matching(&**table, by_row, visibility).await?,
                    None => None,
                };
                match asked {
                    Some(hits) => hits,
                    None => {
                        let all = every_row(seen(&**table, visibility).await?);
                        let rows: u64 = all.iter().map(|(_, hit, _)| hit.iter().filter(|h| **h).count() as u64).sum();
                        if rows > BROUGHT_MOST || super::exec::fallback::most_rows() == 0 {
                            return Err(io::Error::new(io::ErrorKind::Unsupported, e));
                        }
                        chosen = false;
                        exact = false;
                        all
                    }
                }
            }
            Err(e) => return Err(io::Error::other(e)),
        },
    };
    let hits = match named {
        Some(named) if written.is_some() => only_named(&**table, hits, named).await?,
        // (Rows that are yet to be asked are all brought.)
        None if written.is_some() && exact => no_more_than_may(hits),
        _ => hits,
    };
    // Every column of a row is written again: one that a group of before 1.2.10
    // was written without would be NULL from now on.
    let live = group_fields(&table.schema.fields);
    if let Some(field) = left_out(live.iter().map(|(f, _)| f), hits.iter().map(|(g, _, _)| g)) {
        return Err(refuse_left_out(&table.schema.name, field));
    }
    if !hits.is_empty() {
        // Out of the groups first: a row another transaction is taking is
        // this statement's conflict, before a row is written.
        let work = async {
            if marked {
                mark_rows(&**table, &hits, &whole, tx).await
            } else {
                leave_out(&**table, &hits, &whole, tx).await
            }
        };
        carried::carried(work).await?;
    }
    let hits: Vec<_> = hits
        .into_iter()
        .map(|(g, hit, _)| {
            let rows = hit.iter().zip(0u32..).filter(|(hit, _)| **hit).map(|(_, i)| i).collect();
            let rows = Rows::new(rows, g.rows);
            (g, rows)
        })
        .collect();
    Ok(Taken { chosen, exact, hits: hits.into_iter(), shape: RowShape::of(&table.schema.fields), _segment: segment })
}

/// Rows to find by the values they hold in some columns, each of which
/// compares as it is stored (`identifying_key::compares_as_stored`): one look
/// at every row finds them all, however many they are.
pub(crate) struct Named {
    fields: Vec<SchemaField>,
    scales: Vec<u32>,
    /// Of each key, how many of its rows are wanted and how many were found.
    keys: HashMap<Vec<u8>, (u64, u64)>,
    /// Whether no more rows of a key are taken than it was named times: of
    /// rows that are equal in every column, any are as good as others. Else
    /// every one is, however often it was named.
    counted: bool,
    /// The keys all wanted rows of were found.
    found: usize,
}

impl Named {
    /// By the columns `fields`, whose NUMERIC cells in the table have the
    /// places `scales`.
    pub(crate) fn by(fields: Vec<SchemaField>, scales: Vec<u32>) -> Named {
        Named { fields, scales, keys: HashMap::new(), counted: false, found: 0 }
    }

    /// [`Named::by`] of as many rows of each key as it is named times.
    pub(crate) fn counted(fields: Vec<SchemaField>, scales: Vec<u32>) -> Named {
        Named { counted: true, ..Named::by(fields, scales) }
    }

    /// Names the rows with the values `cells`, whose NUMERIC cells have the
    /// places `scales`; how many bytes that takes, 0 for a key it has.
    pub(crate) fn add(&mut self, cells: &[&crate::core::row::row::Column], scales: &[u32]) -> u64 {
        let mut key = Vec::new();
        for ((field, scale), cell) in self.fields.iter().zip(scales).zip(cells) {
            let null = cell.column_type == DbType::NULL;
            Self::put(&mut key, field, *scale, (!null).then(|| cell.data.into_slice()));
        }
        let bytes = key.len() as u64 + 64;
        match self.keys.entry(key) {
            std::collections::hash_map::Entry::Occupied(mut key) => {
                key.get_mut().0 += u64::from(self.counted);
                0
            }
            std::collections::hash_map::Entry::Vacant(key) => {
                key.insert((1, 0));
                bytes
            }
        }
    }

    /// Whether some keys have no row yet, or fewer than are wanted.
    pub(crate) fn missing(&self) -> bool {
        self.found < self.keys.len()
    }

    /// One value of a key, framed: a NULL is none of any type, a NUMERIC is
    /// the same however many places it is written with, and a `character(n)`
    /// has no blanks behind it.
    fn put(out: &mut Vec<u8>, field: &SchemaField, scale: u32, cell: Option<&[u8]>) {
        use crate::core::rql::type_modifier::TextTypmod;
        let Some(mut bytes) = cell else { return out.extend_from_slice(&u32::MAX.to_le_bytes()) };
        let written;
        if field.db_type == DbType::DECIMAL {
            written = match crate::core::value_codec::split_decimal_cell(bytes) {
                Some((mut v, own)) => {
                    let mut scale = own.unwrap_or(scale);
                    while scale > 0 && v % 10 == 0 {
                        (v, scale) = (v / 10, scale - 1);
                    }
                    let mut value = v.to_le_bytes().to_vec();
                    value.push(scale as u8);
                    value
                }
                None => crate::core::rql::wide_numeric::canonical_wide_cell(bytes).unwrap_or_else(|| bytes.to_vec()),
            };
            bytes = &written;
        } else if matches!(field.text_typmod(), Some(TextTypmod::Bpchar(_))) {
            bytes = bytes.trim_ascii_end();
        }
        out.extend_from_slice(&(bytes.len() as u32).to_le_bytes());
        out.extend_from_slice(bytes);
    }

    /// Whether the row whose key is in `key` is one of them. Asked once of
    /// each row, for it is counted.
    fn holds(&mut self, key: &[u8]) -> bool {
        let Some((wanted, have)) = self.keys.get_mut(key) else { return false };
        if have == wanted {
            return !self.counted;
        }
        *have += 1;
        self.found += usize::from(have == wanted);
        true
    }
}

/// The rows of column-only `table`'s row groups, as `visibility` sees them,
/// that `named` names.
async fn rows_named<S: StorageIO>(table: &Table<S>, named: &mut Named, visibility: &Visibility) -> io::Result<Vec<super::exec::Hits>> {
    let every = seen(table, visibility).await?.into_iter().map(|(g, gone)| {
        let left: Vec<bool> = (0..g.rows as usize).map(|i| !gone.as_ref().is_some_and(|bits| marks::bit(bits, i))).collect();
        (g, left, gone)
    });
    only_named(table, every, named).await
}

/// Those of the rows `hits` that `named` names.
async fn only_named<S: StorageIO>(
    table: &Table<S>,
    hits: impl IntoIterator<Item = super::exec::Hits>,
    named: &mut Named,
) -> io::Result<Vec<super::exec::Hits>> {
    let mut shape = RowShape::of(&table.schema.fields);
    shape.all.retain(|(f, _)| named.fields.iter().any(|k| k.write_order == f.write_order));
    // Where each of its columns is among a group's.
    let mut places = Vec::with_capacity(named.fields.len());
    for f in &named.fields {
        let at = shape.live.iter().position(|(l, _)| l.write_order == f.write_order);
        places.push(at.ok_or_else(|| io::Error::other(format!("{}: no row group has column {}", table.schema.name, f.name)))?);
    }
    let mut found = Vec::new();
    let (mut key, mut cell) = (Vec::new(), Vec::new());
    for (g, mut hit, gone) in hits {
        let bytes = read_group(&table.io_schema, &g).await?;
        let columns = shape.columns(&bytes, &g)?;
        drop(bytes);
        for (i, hit) in hit.iter_mut().enumerate() {
            if i % ASKED_AT_ONCE == 0 {
                crate::core::cancel::step().await.map_err(|e| io::Error::other(e.as_str()))?;
            }
            if !*hit {
                continue;
            }
            key.clear();
            for ((f, scale), at) in named.fields.iter().zip(&named.scales).zip(&places) {
                cell.clear();
                let held = columns[*at].as_ref().is_some_and(|c| chunk_cell(shape.live[*at].1, c, i, &mut cell));
                Named::put(&mut key, f, *scale, held.then_some(cell.as_slice()));
            }
            *hit = named.holds(&key);
        }
        if hit.contains(&true) {
            found.push((g, hit, gone));
        }
    }
    // One is in the way of all: the rows are read again before any is taken.
    if named.missing() {
        found.clear();
    }
    Ok(found)
}

/// The rows of column-only `table`'s row files, as `visibility` sees them,
/// that `named` names: each version's row id and the transaction that wrote
/// it, which stay its own wherever a compaction puts it.
pub(crate) async fn waiting_named<S: StorageIO>(
    table: &Table<S>,
    named: &mut Named,
    visibility: &Visibility,
) -> io::Result<std::collections::HashSet<(u64, u64)>> {
    let _gate = table.compaction_gate.read().await;
    let _reading = table.reading()?;
    let id = |f: &SchemaField| crate::core::row::row::schema_id_of(f.write_order);
    let fields = &table.schema.fields;
    let flags: Vec<Option<SchemaField>> =
        named.fields.iter().map(|f| crate::core::rql::nullable::flag_field(&f.name, fields).cloned()).collect();
    let read: Vec<SchemaField> = named.fields.iter().cloned().chain(flags.iter().flatten().cloned()).collect();
    let fetch = crate::core::rql::join::fetch_for(&read, fields);
    let io_rows = table.io_rows()?.clone();
    let slots = table.io_pointers()?.get_len().await / ROW_POINTER_RECORD_LEN as u64;
    let mut found = std::collections::HashSet::new();
    let mut others: Vec<(Vec<u8>, (u64, u64))> = Vec::new();
    let mut key = Vec::new();
    let mut at = 0;
    while at < slots {
        crate::core::cancel::step().await.map_err(|e| io::Error::other(e.as_str()))?;
        let n = (slots - at).min(ASKED_AT_ONCE as u64);
        for p in pointers(table, at, n as usize).await? {
            if !visibility.visible(p.deleted, p.xmin, p.xmax) {
                continue;
            }
            let row = p.fetch_row(io_rows.clone(), &fetch).await.map_err(io::Error::from)?;
            let cell = |f: &SchemaField| row.columns.iter().find(|c| c.schema_id == id(f));
            key.clear();
            for ((f, scale), flag) in named.fields.iter().zip(&named.scales).zip(&flags) {
                let null = flag.as_ref().and_then(&cell).is_some_and(|c| crate::core::rql::nullable::flag_is_set(c.data.into_slice()));
                let held = cell(f).filter(|c| !null && c.column_type != DbType::NULL);
                Named::put(&mut key, f, *scale, held.map(|c| c.data.into_slice()));
            }
            // Of equal rows, one the transaction holds already comes first:
            // it would wait for another that somebody else holds.
            if named.counted && !visibility.wrote(p.xmin) {
                if named.keys.contains_key(&key) {
                    others.push((key.clone(), (p.row_id(), p.xmin)));
                }
            } else if named.holds(&key) {
                found.insert((p.row_id(), p.xmin));
            }
        }
        at += n;
    }
    found.extend(others.into_iter().filter(|(key, _)| named.holds(key)).map(|(_, row)| row));
    Ok(found)
}

/// The most rows that are all brought out for a condition nobody can ask of
/// a row group.
const BROUGHT_MOST: u64 = 5_000_000;

/// The rows an `UPDATE` brings out of the row groups and changes at a time:
/// what it writes lies in the row files until [`gather`] has put it into
/// groups again, and is looked through by every read of them.
const TAKEN_AT_ONCE: u64 = 1 << 20;

/// [`TAKEN_AT_ONCE`] of a table a test gives another.
#[cfg(test)]
pub fn taken_at_once_for_tests() -> &'static std::sync::Mutex<HashMap<String, u64>> {
    static T: LazyLock<std::sync::Mutex<HashMap<String, u64>>> = LazyLock::new(Default::default);
    &T
}

/// How many rows an `UPDATE` of `table` where `condition` changes at a time.
/// All for a condition that may answer otherwise the next time and has not
/// chosen its rows ([`Taken::chosen`]): a waiting row is asked it each time.
pub fn taken_at_once<S: StorageIO>(table: &Table<S>, condition: Option<&str>) -> u64 {
    if condition.is_some_and(answers_anew) {
        return u64::MAX;
    }
    #[cfg(test)]
    if let Some(n) = taken_at_once_for_tests().lock().unwrap().get(&table.schema.name) {
        return *n;
    }
    let _ = table;
    TAKEN_AT_ONCE
}

/// Whether the `n` rows an `UPDATE` has changed are to be put into row groups
/// by itself: they and those of the transaction's earlier statements may be
/// more than a query reads outside the groups ([`LOOSE_MOST`]), and nobody
/// else moves them before it commits.
pub async fn worth_gathering<S: StorageIO>(table: &Table<S>, n: u64, condition: Option<&str>) -> io::Result<bool> {
    let slots = table.io_pointers()?.get_len().await / ROW_POINTER_RECORD_LEN as u64;
    Ok(n >= taken_at_once(table, condition).min(MOVE_AT) && slots >= taken_at_once(table, condition).min(LOOSE_MOST / 4))
}

/// Puts the rows of column-only `table`'s row files that `tx` itself has
/// written, in this statement or an earlier one, into row groups, as `tx`. How
/// many. No other transaction has seen them where they were.
///
/// `within`: the slots all of them are in, if that is known.
pub(crate) async fn gather<S: StorageIO>(table: &Table<S>, tx: u64, within: Option<&Within>) -> io::Result<u64> {
    let mut all = 0;
    loop {
        let (n, more) = move_rows(table, tx, Moving::Own, within).await?;
        all += n;
        if !more {
            return Ok(all);
        }
    }
}

/// A condition as the row executor reads it, and the columns it fetches for
/// it.
pub type ByRow<'a> = (&'a str, &'a crate::core::row::row::RowFetch);

/// Whether `condition` may answer otherwise when it is asked of a row again,
/// or do something a second time. Told by the words in it, a name that only
/// holds one too: such a condition costs more, and is answered alike. (The
/// bodies of the functions it calls stand in it by now.)
fn answers_anew(condition: &str) -> bool {
    const WORDS: [&[u8]; 10] = [
        b"random",
        b"clock_timestamp",
        b"timeofday",
        b"nextval",
        b"setval",
        b"uuid_generate",
        b"uuidv4",
        b"uuidv7",
        b"advisory",
        b"set_config",
    ];
    condition.contains('(')
        && (condition.contains(crate::core::js::CALL_FUNCTION)
            || WORDS.iter().any(|w| crate::core::sql_scan::contains_ignore_ascii_case(condition, w)))
}

/// How many rows a condition is asked of between two looks at whether the
/// statement is to end.
const ASKED_AT_ONCE: usize = 4096;

/// The rows of column-only `table`'s row groups, as `visibility` sees them,
/// that a condition is true for, each asked it as the row executor asks a row
/// of the row files: what the columnar engine does not compute. `None` when
/// that cannot read the condition either.
///
/// Slower than the engine, which reads a column at once, but no row is
/// written for a condition that does not hold for it.
async fn rows_matching<S: StorageIO>(
    table: &Table<S>,
    (clause, fetch): ByRow<'_>,
    visibility: &Visibility,
) -> io::Result<Option<Vec<super::exec::Hits>>> {
    use crate::core::processor::concurrent_processor::ConcurrentProcessor;
    let schema = Arc::new(table.schema.fields.clone());
    let plan = match ConcurrentProcessor::prepare_query(clause, &schema) {
        Ok((false, tokens)) => ConcurrentProcessor::compile_query_plan(&schema, &tokens).ok(),
        _ => None,
    };
    let Some(plan) = plan else { return Ok(None) };
    let read = &fetch.columns_fetching_data;
    // (More columns than a row's places are counted for.)
    if read.len() >= u8::MAX as usize {
        return Ok(None);
    }
    let mut shape = RowShape::of(&table.schema.fields);
    shape.all.retain(|(f, _)| read.iter().any(|c| c.schema_id == f.write_order));
    let mut found = Vec::new();
    for (g, gone) in seen(table, visibility).await? {
        let bytes = read_group(&table.io_schema, &g).await?;
        let columns = shape.columns(&bytes, &g)?;
        drop(bytes);
        let mut hit = vec![false; g.rows as usize];
        for (n, some) in hit.chunks_mut(ASKED_AT_ONCE).enumerate() {
            crate::core::cancel::step().await.map_err(|e| io::Error::other(e.as_str()))?;
            shape.ask(&plan, &schema, &columns, &gone, n * ASKED_AT_ONCE, some).map_err(io::Error::other)?;
        }
        if hit.contains(&true) {
            found.push((g, hit, gone));
        }
    }
    Ok(Some(found))
}

/// Each row of `groups` that is not gone, as [`super::exec::matching_rows`]
/// gives the rows a condition holds for.
fn every_row(groups: Vec<SeenGroup>) -> Vec<super::exec::Hits> {
    groups
        .into_iter()
        .map(|(g, gone)| {
            let left: Vec<bool> = (0..g.rows as usize).map(|i| !gone.as_ref().is_some_and(|bits| marks::bit(bits, i))).collect();
            (g, left, gone)
        })
        .filter(|(_, left, _)| left.contains(&true))
        .collect()
}

/// `hits` without those past the most the statement may write
/// ([`crate::core::row::table::at_most`]).
fn no_more_than_may(mut hits: Vec<super::exec::Hits>) -> Vec<super::exec::Hits> {
    let Some(mut left) = crate::core::row::table::most_written() else { return hits };
    for (_, hit, gone) in &mut hits {
        for (i, hit) in hit.iter_mut().enumerate().filter(|(_, hit)| **hit) {
            // (One that is gone is none it writes.)
            if left == 0 || gone.as_ref().is_some_and(|bits| marks::bit(bits, i)) {
                *hit = false;
            } else {
                left -= 1;
            }
        }
    }
    hits.retain(|(_, hit, _)| hit.contains(&true));
    hits
}

/// `DELETE … WHERE` of column-only `table`'s row groups, as `tx`: the rows
/// `where_sql` is true for, of the groups `visibility` (the statement's
/// snapshot) sees, are noted as deleted by `tx` ([`mark_rows`]). The rows of
/// the row files are not looked at (the caller deletes there). How many rows
/// went.
///
/// With `analytics.delete_marks` off, each group that holds such a row is
/// dropped, and its other rows are written as new groups, both as `tx`: a
/// snapshot that sees `tx` committed reads the new groups, any other the old.
///
/// `by_row`: how to ask a condition the columnar engine does not compute
/// ([`rows_matching`]). Each row is asked once, here or in the row files.
pub async fn delete_where(
    table: &Arc<Table<crate::core::storage_providers::backend::DbStorageProvider>>,
    where_sql: &str,
    alias: Option<&str>,
    by_row: Option<ByRow<'_>>,
    visibility: &Visibility,
    tx: u64,
) -> io::Result<u64> {
    if !table.schema.special.is_column_only() {
        return Ok(0);
    }
    let marked = marks::enabled() && tx != NO_TX && tx != FROZEN_TX;
    // No other statement writes groups again between the reading and the
    // writing. (Two that only note rows may run side by side.)
    let _held = if marked { None } else { Some(freeze_lock(&table.io_schema.get_name()).lock_owned().await) };
    // The bytes stay where they are while they are looked at.
    let _segment = held(&**table).await;
    refuse_relaid_delete(&**table, visibility)?;
    {
        // Before anything is answered, with no row found too: the rows may
        // be in a group this snapshot does not see.
        let mut state = table.columnar_changes.state.lock().await;
        state.load(&**table).await?;
        refuse_moved(&**table, &mut state, visibility)?;
    }
    let hits = match super::exec::matching_rows(table.clone(), where_sql, alias, visibility).await {
        Ok(hits) => hits,
        Err(e) if e.starts_with("0A000") => {
            let asked = match by_row {
                Some(by_row) => rows_matching(&**table, by_row, visibility).await?,
                None => None,
            };
            asked.ok_or_else(|| io::Error::new(io::ErrorKind::Unsupported, e))?
        }
        Err(e) => return Err(io::Error::other(e)),
    };
    let hits = no_more_than_may(hits);
    if marked {
        return mark_rows(&**table, &hits, visibility, tx).await;
    }
    leave_out(&**table, &hits, visibility, tx).await
}

/// Drops, as `tx`, each group that holds a row `hits` names, and writes its
/// other rows as new groups: what [`mark_rows`] does without a note in the
/// manifest. The caller holds the table's freeze lock. How many rows went.
async fn leave_out<S: StorageIO>(
    table: &Table<S>,
    hits: &[super::exec::Hits],
    visibility: &Visibility,
    tx: u64,
) -> io::Result<u64> {
    use crate::core::row::row::{ColumnWritePayload, RowWrite};
    use crate::memory_pool::MEMORY_POOL;
    if hits.is_empty() {
        return Ok(0);
    }
    let live = group_fields(&table.schema.fields);
    // (As in `append`: a writer before a slot is asked for.)
    table.note_columnar_write(tx);
    #[cfg(feature = "logical_replication")]
    let stream = table.stream_database().filter(|db| crate::core::cdc::streams(*db, &table.schema.name));
    let block = |bytes: &[u8]| {
        let mut b = MEMORY_POOL.acquire(bytes.len());
        b.into_slice_mut().copy_from_slice(bytes);
        b
    };
    let mut made: Vec<Encoded> = Vec::new();
    let mut addrs = Vec::with_capacity(hits.len());
    let mut gone = 0u64;
    let mut cell = Vec::new();
    for (g, hit, before) in hits {
        let bytes = read_group(&table.io_schema, g).await?;
        // A column the group was written without reads NULL.
        let mut columns: Vec<Option<Column>> = Vec::with_capacity(live.len());
        for (f, _) in &live {
            columns.push(match g.fields.iter().position(|o| *o == f.write_order) {
                Some(k) => Some(group::decode_column(&bytes, &g.columns[k]).map_err(io::Error::other)?),
                None => None,
            });
        }
        // A column [`left_out`] of the group is left out of the new one: its
        // values are not known, and NULLs would say they were.
        let kept: Vec<SchemaField> =
            live.iter().map(|(f, _)| f).filter(|f| !f.name.starts_with("__") || g.fields.contains(&f.write_order)).cloned().collect();
        let fresh = || Loading { cells: Cells::new(table, &kept), most: rows_most_of(table) };
        let mut loading = fresh();
        for (i, hit) in hit.iter().enumerate().take(g.rows as usize) {
            // (Deleted before: no part of the new groups, nor of the count.)
            if before.as_ref().is_some_and(|bits| marks::bit(bits, i)) {
                continue;
            }
            if *hit {
                gone += 1;
                // A change stream is told of each row that goes, as by a
                // DELETE of the row files; of none that stays.
                #[cfg(feature = "logical_replication")]
                if let Some(db) = stream {
                    let mut old = Vec::with_capacity(live.len());
                    for ((f, class), column) in live.iter().zip(&columns) {
                        let mut c = Vec::new();
                        if column.as_ref().is_some_and(|column| chunk_cell(*class, column, i, &mut c)) {
                            old.push((f.write_order as u32, f.db_type.to_byte(), c));
                        }
                    }
                    crate::core::cdc::record(db, tx, table.stream_layout(), crate::core::cdc::Raw::Delete { old });
                }
                continue;
            }
            let mut row = RowWrite { columns_writing_data: smallvec::SmallVec::with_capacity(live.len()) };
            for ((f, class), column) in live.iter().zip(&columns) {
                cell.clear();
                let present = column.as_ref().is_some_and(|column| chunk_cell(*class, column, i, &mut cell));
                row.columns_writing_data.push(ColumnWritePayload {
                    data: if present { block(&cell) } else { crate::memory_pool::MemoryBlock::default() },
                    write_order: f.write_order as u32,
                    column_type: if present { f.db_type.physical() } else { DbType::NULL },
                    size: f.size,
                });
            }
            loading.push(&row)?;
            if loading.full() {
                made.extend(std::mem::replace(&mut loading, fresh()).encode()?);
            }
        }
        made.extend(loading.encode()?);
        addrs.push(g.addr);
    }
    // The old groups first: one another transaction is dropping is this
    // statement's serialization failure, before anything is written. Their
    // rows reach a change stream above, those that went.
    carried::carried(drop_these(table, visibility, tx, &addrs)).await?;
    add(table, made, tx, false).await?;
    #[cfg(feature = "sharding_raft")]
    named::tell_gone(table, tx, &hits.iter().map(|(g, _, _)| g).collect::<Vec<_>>(), |at, i| {
        hits[at].1[i] && !hits[at].2.as_ref().is_some_and(|bits| marks::bit(bits, i))
    })
    .await?;
    Ok(gone)
}

fn chunk_cell(class: Class, column: &Column, i: usize, out: &mut Vec<u8>) -> bool {
    super::chunk::cell_bytes(class, column, i, out)
}

/// Rows on their way into a column-only table's row groups, column by
/// column: as many as a group holds at most, then [`Loading::encode`].
pub struct Loading {
    cells: Cells,
    /// The rows a group of the table ends at.
    most: usize,
}

impl Loading {
    pub fn new<S: StorageIO>(table: &Table<S>) -> Loading {
        let fields: Vec<SchemaField> = group_fields(&table.schema.fields).into_iter().map(|(f, _)| f).collect();
        Loading { cells: Cells::new(table, &fields), most: rows_most_of(table) }
    }

    /// A row as an INSERT would store it.
    pub fn push(&mut self, row: &crate::core::row::row::RowWrite) -> io::Result<()> {
        let cells = &row.columns_writing_data;
        self.cells.push_with(cells.len(), |k| {
            let c = &cells[k];
            (crate::core::row::row::schema_id_of(c.write_order as u64), c.data.into_slice(), c.column_type == DbType::NULL)
        })
    }

    pub fn rows(&self) -> usize {
        self.cells.rows
    }

    /// Whether a group of them is to be cut here.
    pub fn full(&self) -> bool {
        self.cells.rows >= self.most || self.cells.bytes >= GROUP_BYTES
    }

    /// The rows as one group; `None` of none.
    pub fn encode(self) -> io::Result<Option<Encoded>> {
        let rows = self.cells.rows;
        if rows == 0 {
            return Ok(None);
        }
        let fields: Vec<u64> = self.cells.fields.iter().map(|f| f.write_order).collect();
        let (classes, cols) = self.cells.finish();
        let (bytes, columns) = group::encode_group(&classes, &cols).map_err(io::Error::other)?;
        Ok(Some(Encoded::from_parts(bytes, columns, rows as u32, fields)))
    }
}

/// Adds `groups` to column-only `table` as written by `tx`: one write, there
/// whole or not at all, and seen by the snapshots that see `tx` committed.
pub async fn append<S: StorageIO>(table: &Table<S>, groups: Vec<Encoded>, tx: u64) -> io::Result<u64> {
    // These rows pass no write path of the row files, where a `SERIAL` value
    // is covered on disk before the row that took it.
    table.cover_serials().await?;
    // A writer before a slot is asked for: one that is made now waits for
    // `tx`, or is seen here.
    table.note_columnar_write(tx);
    // A change stream is told of each row: the groups are in no log a slot
    // reads. Here and not in `add`, whose other callers write rows again that
    // only changed their place.
    #[cfg(feature = "logical_replication")]
    if let Some(db) = table.stream_database()
        && crate::core::cdc::streams(db, &table.schema.name)
    {
        let fields = group_fields(&table.schema.fields);
        for g in &groups {
            images(&g.bytes, &g.fields, &g.columns, g.rows, &fields, |_| true, |new| {
                crate::core::cdc::record(db, tx, table.stream_layout(), crate::core::cdc::Raw::Insert { new });
            })?;
        }
    }
    if table.has_keys() {
        return Box::pin(keys::append(table, groups, tx)).await;
    }
    add(table, groups, tx, false).await
}

/// [`append`]; `moved`: the rows were in the table's row files, which `tx`
/// deletes them from.
async fn add<S: StorageIO>(table: &Table<S>, groups: Vec<Encoded>, tx: u64, moved: bool) -> io::Result<u64> {
    if groups.is_empty() {
        return Ok(0);
    }
    if !table.schema.special.is_column_only() {
        return Err(io::Error::other(format!("{} is not a column-only table", table.schema.name)));
    }
    // Not into the files of a table that is being dropped or made again.
    let _gate = table.compaction_gate.read().await;
    add_held(table, groups, tx, moved).await
}

/// [`add`] for a caller that holds the table's compaction gate.
async fn add_held<S: StorageIO>(table: &Table<S>, groups: Vec<Encoded>, tx: u64, moved: bool) -> io::Result<u64> {
    if table.is_retired() {
        return Err(io::Error::other(format!("table \"{}\" changed while rows were loaded into it", table.schema.name)));
    }
    table.note_columnar_write(tx);
    let mut state = table.columnar_changes.state.lock().await;
    state.load(table).await?;
    // A column a group is written without is NULL in it, whatever the groups
    // of before have there.
    let mut groups = groups;
    groups.iter_mut().try_for_each(|g| state.say_null(g, &table.schema.fields)).map_err(io::Error::other)?;
    // Written a batch at a time: one write is one log record, which has a
    // most it can carry. Every batch is `tx`'s, so the groups are seen
    // together, when `tx` commits, or never.
    let mut rows = 0u64;
    let mut groups = groups.into_iter().peekable();
    while groups.peek().is_some() {
        let mut records = Vec::new();
        let mut segment = Vec::new();
        let mut metas = Vec::new();
        let mut told = Vec::new();
        while let Some(g) = groups.next_if(|g| segment.is_empty() || segment.len() + g.bytes.len() <= WRITE_MOST) {
            let id = state.next_id + metas.len() as u64;
            let meta = GroupMeta {
                id,
                addr: id,
                seg_offset: state.segment_end + segment.len() as u64,
                seg_len: g.bytes.len() as u64,
                rows: g.rows,
                created_tx: tx,
                dropped_tx: None,
                first_slot: id,
                slots: g.rows as u64,
                changed: false,
                fields: g.fields,
                columns: g.columns,
                tail: None,
            };
            records.extend(group::whole_records(&meta, g.marks.as_ref()).map_err(io::Error::other)?);
            if g.marks.is_some() || g.after != NO_TX {
                told.push((meta.addr, g.marks, g.after));
            }
            segment.extend_from_slice(&g.bytes);
            rows += meta.rows as u64;
            metas.push(std::sync::Arc::new(meta));
        }
        state.write(&table.io_schema, &records, &segment).await?;
        state.next_id += metas.len() as u64;
        if moved {
            state.moved.extend(metas.iter().map(|g| g.addr));
        }
        for (addr, marks, after) in told {
            state.unmark(addr, marks);
            if after != NO_TX {
                state.apart.insert(addr, apart::Apart { by: tx, after, created: tx });
            }
        }
        state.groups.get_or_insert_default().extend(metas);
    }
    Ok(rows)
}

/// The most bytes of row groups one write carries.
const WRITE_MOST: usize = 96 << 20;

/// Drops, as `tx`, every row group of column-only `table` that `visibility`
/// (its snapshot) sees: `DELETE` of all rows, and `TRUNCATE`. The rows they
/// held, or a [`conflict`] when another transaction is deleting some.
pub async fn drop_all<S: StorageIO>(table: &Table<S>, visibility: &Visibility, tx: u64) -> io::Result<u64> {
    drop_groups(table, visibility, tx, None, true).await
}

/// [`drop_all`] of the groups with the addresses `only` and no other: every
/// one of them, or the reason.
async fn drop_these<S: StorageIO>(table: &Table<S>, visibility: &Visibility, tx: u64, only: &[u64]) -> io::Result<u64> {
    drop_groups(table, visibility, tx, Some(only), true).await
}

/// [`drop_these`] for an export that has written them to its file: what stands
/// in the way is told at once, for the file may be with its reader already,
/// and the statement cannot be run again.
pub async fn drop_exported<S: StorageIO>(table: &Table<S>, visibility: &Visibility, tx: u64, only: &[u64]) -> io::Result<u64> {
    drop_groups(table, visibility, tx, Some(only), false).await
}

/// The groups made of rows that had waited, of tables whose instance is
/// retired, by [`relaid_key`]: each group's id and who added it. The instance
/// that follows takes them over at its first `DELETE`: without them an older
/// snapshot's would find the rows in neither place and answer `DELETE 0`.
static CARRIED: LazyLock<parking_lot::Mutex<HashMap<String, Vec<(u64, u64)>>>> = LazyLock::new(Default::default);

/// Leaves what `table` knows of such groups to the instance that follows it.
/// Called when it is retired.
pub(crate) async fn carry_moved<S: StorageIO>(table: &Table<S>) {
    let horizon = table.version_horizon();
    let mut state = table.columnar_changes.state.lock().await;
    apart::carry(table, &state, &horizon);
    // (Never read here: the table's files may be about to go. What was left
    // for an instance that read none waits for the next.)
    if state.groups.is_none() || (state.moved.is_empty() && CARRIED.lock().is_empty()) {
        return;
    }
    take_carried(table, &mut state);
    // (Those every snapshot sees are any group's like.)
    let of: Vec<(u64, u64)> = state
        .live()
        .iter()
        .filter(|g| state.moved.contains(&g.addr) && !(horizon.committed(g.created_tx) && g.created_tx < horizon.oldest_active()))
        .map(|g| (g.id, g.created_tx))
        .collect();
    if !of.is_empty() {
        CARRIED.lock().insert(relaid_key(table), of);
    }
}

/// Takes over what [`carry_moved`] left for `table`. Its groups are loaded.
fn take_carried<S: StorageIO>(table: &Table<S>, state: &mut State) {
    if CARRIED.lock().is_empty() {
        return;
    }
    let Some(carried) = CARRIED.lock().remove(&relaid_key(table)) else { return };
    // (A group's address is the id it had when this instance opened.)
    let these: Vec<u64> =
        state.live().iter().filter(|g| carried.contains(&(g.addr, g.created_tx))).map(|g| g.addr).collect();
    state.moved.extend(these);
}

/// A conflict a `DELETE` met before it wrote anything: `message`, marked so
/// that the statement is run again once transaction `by` has ended, under a
/// snapshot that sees it. What cannot be run again (a `REPEATABLE READ`
/// block keeps its snapshot) is told the message without the mark.
fn conflict<S: StorageIO>(message: String, by: u64) -> io::Error {
    crate::core::rql::conflict_wait::note_blocker(by);
    io::Error::new(io::ErrorKind::WouldBlock, format!("{message}{}", Table::<S>::CONFLICT_RETRYABLE))
}

/// Fails when rows were moved into a group of column-only `table` that
/// `visibility` does not see: it sees them in the row files, where they are
/// deleted already, so a `DELETE` under it would take them from neither.
fn refuse_moved<S: StorageIO>(table: &Table<S>, state: &mut State, visibility: &Visibility) -> io::Result<()> {
    take_carried(table, state);
    if state.moved.is_empty() {
        return Ok(());
    }
    let horizon = table.version_horizon();
    let unseen = state
        .live()
        .iter()
        .find(|g| state.moved.contains(&g.addr) && !visibility.visible(false, g.created_tx, NO_TX) && !horizon.aborted(g.created_tx));
    match unseen {
        Some(g) => Err(conflict::<S>(
            format!(
                "40001: could not serialize access: rows of \"{}\" were moved into its row groups while this statement ran; retry",
                table.schema.name
            ),
            g.created_tx,
        )),
        None => Ok(()),
    }
}

/// What a transaction other than the reader's did to group `g` that the
/// reader does not see and that still counts: it runs, or committed after the
/// reader's snapshot. Of the rows `hits` names, or of any: the transaction.
fn deleted_unseen(
    marks: &Marks,
    g: &GroupMeta,
    visibility: &Visibility,
    horizon: &crate::core::vacuum::VersionHorizon,
    hits: Option<&[bool]>,
) -> Option<u64> {
    marks
        .sets()
        .iter()
        .find(|(by, rows)| {
            !marks::deleted_for(g.created_tx, *by, visibility)
                && !horizon.aborted(*by)
                && hits.is_none_or(|hits| rows.iter().any(|r| hits.get(r as usize) == Some(&true)))
        })
        .map(|(by, _)| *by)
}

/// Told when the rows a `DELETE` is to take are another transaction's to take.
const DELETED_BY_ANOTHER: &str = "40001: could not serialize access due to concurrent delete";

/// Notes, as `tx`, that the rows `hits` names are deleted: a flag a row, by
/// group, as `visibility` saw them, with the rows that were gone already. The
/// groups keep their bytes. A group none of whose rows is left is dropped.
/// How many rows went.
///
/// Every conflict is found before a byte is written here, under the lock that
/// every other writer of the groups takes.
async fn mark_rows<S: StorageIO>(
    table: &Table<S>,
    hits: &[(std::sync::Arc<GroupMeta>, Vec<bool>, Gone)],
    visibility: &Visibility,
    tx: u64,
) -> io::Result<u64> {
    if tx == NO_TX || tx == FROZEN_TX {
        return Err(io::Error::other("rows of a row group are deleted by a transaction only"));
    }
    let gate = table.compaction_gate.read().await;
    if table.is_retired() {
        return Err(io::Error::other(format!("table \"{}\" changed while rows were deleted from it", table.schema.name)));
    }
    let horizon = table.version_horizon();
    let mut state = table.columnar_changes.state.lock().await;
    state.load(table).await?;
    // (With no hit too: the rows may be in a group this snapshot does not see.)
    refuse_relaid_delete(table, visibility)?;
    refuse_moved(table, &mut state, visibility)?;
    if hits.is_empty() {
        return Ok(0);
    }
    let there: HashMap<u64, std::sync::Arc<GroupMeta>> = state.live().iter().map(|g| (g.addr, g.clone())).collect();
    let mut plan: Vec<(std::sync::Arc<GroupMeta>, Option<Rows>)> = Vec::with_capacity(hits.len());
    let mut deleted = 0u64;
    for (g, hit, _) in hits {
        let Some(now) = there.get(&g.addr) else {
            // (Nothing takes a group away that this snapshot sees.)
            return Err(io::Error::other(format!("40001: could not serialize access: a row group of \"{}\" is gone", table.schema.name)));
        };
        if let Some(by) = now.dropped_tx.filter(|by| !horizon.aborted(*by)) {
            return Err(conflict::<S>(DELETED_BY_ANOTHER.to_string(), by));
        }
        if let Some(by) = state.marks.get(&g.addr).and_then(|m| deleted_unseen(m, now, visibility, &horizon, Some(hit))) {
            return Err(conflict::<S>(DELETED_BY_ANOTHER.to_string(), by));
        }
        let rows: Vec<u32> = hit.iter().zip(0u32..).filter(|(hit, _)| **hit).map(|(_, i)| i).collect();
        let before = state.gone(now, visibility);
        if let Some(bits) = &before
            && rows.iter().any(|r| marks::bit(bits, *r as usize))
        {
            return Err(io::Error::other(format!("{}: a deleted row was found again", table.schema.name)));
        }
        deleted += rows.len() as u64;
        // What is gone for this snapshot is so by this transaction, whose
        // end undoes the drop too, or by one that has committed.
        let whole = rows_left(now, &before) == rows.len() as u64;
        plan.push((now.clone(), (!whole).then(|| Rows::new(rows, now.rows))));
    }
    table.note_columnar_write(tx);
    let mut plan = plan.into_iter().peekable();
    while plan.peek().is_some() {
        // One write is one log record, which has a most it can carry.
        let mut records = Vec::new();
        let mut done = Vec::new();
        while records.len() < WRITE_MOST
            && let Some((g, rows)) = plan.next()
        {
            records.extend(match &rows {
                Some(rows) => group::marks_record(g.id, tx, rows, g.rows),
                None => group::drop_record(g.id, tx),
            });
            done.push((g, rows));
        }
        state.write(&table.io_schema, &records, &[]).await?;
        // Of each write at once: what is on disk and not known here is not
        // taken away when the transaction comes to nothing.
        let mut dropped = std::collections::HashSet::new();
        for (g, rows) in done {
            match rows {
                Some(rows) => state.marks.entry(g.addr).or_default().add(tx, rows, g.rows),
                None => _ = dropped.insert(g.addr),
            }
        }
        if !dropped.is_empty() {
            for g in state.groups.get_or_insert_default().iter_mut().filter(|g| dropped.contains(&g.addr)) {
                *g = std::sync::Arc::new(GroupMeta { dropped_tx: Some(tx), ..(**g).clone() });
            }
        }
    }
    drop(state);
    drop(gate);
    // A change stream is told of each row that went, once they have. (The
    // caller keeps the bytes where they are.)
    #[cfg(feature = "logical_replication")]
    if let Some(db) = table.stream_database()
        && crate::core::cdc::streams(db, &table.schema.name)
    {
        let fields = group_fields(&table.schema.fields);
        for (g, hit, _) in hits {
            let bytes = read_group(&table.io_schema, g).await?;
            images(&bytes, &g.fields, &g.columns, g.rows, &fields, |i| hit[i], |old| {
                crate::core::cdc::record(db, tx, table.stream_layout(), crate::core::cdc::Raw::Delete { old });
            })?;
        }
    }
    #[cfg(feature = "sharding_raft")]
    named::tell_gone(table, tx, &hits.iter().map(|(g, _, _)| g).collect::<Vec<_>>(), |at, i| hits[at].1[i]).await?;
    Ok(deleted)
}

/// Refuses while a transaction whose end is not known has loaded into, or
/// deleted from, column-only `table`: a prepared one, whose table lock may be
/// gone. What is about to be done takes the groups away for good, and could
/// not be undone, or done, with it. (`visibility`'s own does not count.)
pub(crate) async fn refuse_undecided<S: StorageIO>(table: &Table<S>, visibility: &Visibility) -> io::Result<()> {
    let horizon = table.version_horizon();
    let mut state = table.columnar_changes.state.lock().await;
    state.load(table).await?;
    // (A transaction still running whose rows are seen is the reader's own.)
    let other = |tx: u64| horizon.in_progress(tx) && !visibility.visible(false, tx, NO_TX);
    let found = state.live().iter().any(|g| {
        other(g.created_tx)
            || g.dropped_tx.is_some_and(other)
            || state.marks.get(&g.addr).is_some_and(|m| m.sets().iter().any(|(tx, _)| other(*tx)))
    });
    if !found {
        return Ok(());
    }
    Err(io::Error::other(format!(
        "55006: cannot change \"{}\" now: a transaction that is not finished, a prepared one for instance, has written to it",
        table.schema.name
    )))
}

/// Gives `each` every row of the group in `bytes` that `wanted` says yes to,
/// as a change stream is told of a row: `orders` and `metas` are the group's columns, `fields` those the
/// table has now.
#[cfg(feature = "logical_replication")]
fn images(
    bytes: &[u8],
    orders: &[u64],
    metas: &[group::ChunkMeta],
    rows: u32,
    fields: &[(SchemaField, Class)],
    wanted: impl Fn(usize) -> bool,
    mut each: impl FnMut(crate::core::cdc::Image),
) -> io::Result<()> {
    let mut columns = Vec::with_capacity(metas.len());
    for (order, meta) in orders.iter().zip(metas) {
        // A column dropped since the group was written is no part of the row
        // any more.
        let Some((field, class)) = fields.iter().find(|(f, _)| f.write_order == *order) else { continue };
        let column = group::decode_column(bytes, meta).map_err(io::Error::other)?;
        columns.push((field.write_order as u32, field.db_type.to_byte(), *class, column));
    }
    for i in (0..rows as usize).filter(|i| wanted(*i)) {
        let mut image = Vec::with_capacity(columns.len());
        for (order, ty, class, column) in &columns {
            let mut cell = Vec::new();
            // A NULL is a column the image does not have.
            if chunk_cell(*class, column, i, &mut cell) {
                image.push((*order, *ty, cell));
            }
        }
        each(image);
    }
    Ok(())
}

/// The body of [`drop_all`] and its like. `again`: a conflict is one the
/// statement waits for and is run again after ([`conflict`]).
async fn drop_groups<S: StorageIO>(
    table: &Table<S>,
    visibility: &Visibility,
    tx: u64,
    only: Option<&[u64]>,
    again: bool,
) -> io::Result<u64> {
    if !table.schema.special.is_column_only() {
        return Ok(0);
    }
    let _gate = table.compaction_gate.read().await;
    let horizon = table.version_horizon();
    let mut state = table.columnar_changes.state.lock().await;
    state.load(table).await?;
    if only.is_none() {
        refuse_relaid_delete(table, visibility)?;
        refuse_moved(table, &mut state, visibility)?;
    }
    let only: Option<std::collections::HashSet<u64>> = only.map(|only| only.iter().copied().collect());
    let refused = |by: u64| {
        if again {
            conflict::<S>(DELETED_BY_ANOTHER.to_string(), by)
        } else {
            io::Error::other(format!(
                "40001: could not serialize access: another transaction is deleting the rows of \"{}\"",
                table.schema.name
            ))
        }
    };
    let mut groups: Vec<SeenGroup> = Vec::new();
    let mut rows = 0u64;
    for g in state.live() {
        if only.as_ref().is_some_and(|only| !only.contains(&g.addr)) {
            continue;
        }
        if !state.sees(g, visibility, None) {
            continue;
        }
        if let Some(by) = g.dropped_tx {
            // Dropped already as far as this snapshot sees, by itself too.
            if !visibility.visible(false, g.created_tx, by) {
                continue;
            }
            // By a transaction that came to nothing: as if never. By one
            // still running, or one this snapshot does not see: not twice.
            if !horizon.aborted(by) {
                return Err(refused(by));
            }
        }
        // The same of any row of it.
        if let Some(by) = state.marks.get(&g.addr).and_then(|m| deleted_unseen(m, g, visibility, &horizon, None)) {
            return Err(refused(by));
        }
        let gone = state.gone(g, visibility);
        rows += rows_left(g, &gone);
        groups.push((g.clone(), gone));
    }
    if only.as_ref().is_some_and(|only| only.len() != groups.len()) {
        return Err(io::Error::other(format!(
            "40001: could not serialize access: row groups of \"{}\" were dropped while they were exported",
            table.schema.name
        )));
    }
    if groups.is_empty() {
        return Ok(0);
    }
    table.note_columnar_write(tx);
    let records: Vec<u8> = groups.iter().flat_map(|(g, _)| group::drop_record(g.id, tx)).collect();
    state.write(&table.io_schema, &records, &[]).await?;
    let dropped: std::collections::HashSet<u64> = groups.iter().map(|(g, _)| g.addr).collect();
    for g in state.groups.get_or_insert_default().iter_mut().filter(|g| dropped.contains(&g.addr)) {
        *g = std::sync::Arc::new(GroupMeta { dropped_tx: Some(tx), ..(**g).clone() });
    }
    // A change stream is told of each row the groups held, as it is of a
    // row deleted from the row files: read here, the groups being in no
    // log a slot reads.
    #[cfg(feature = "logical_replication")]
    if let Some(db) = table.stream_database()
        && crate::core::cdc::streams(db, &table.schema.name)
    {
        let fields = group_fields(&table.schema.fields);
        for (g, gone) in &groups {
            let bytes = read_group(&table.io_schema, g).await?;
            let there = |i: usize| !gone.as_ref().is_some_and(|bits| marks::bit(bits, i));
            images(&bytes, &g.fields, &g.columns, g.rows, &fields, there, |old| {
                crate::core::cdc::record(db, tx, table.stream_layout(), crate::core::cdc::Raw::Delete { old });
            })?;
        }
    }
    #[cfg(feature = "sharding_raft")]
    named::tell_gone(table, tx, &groups.iter().map(|(g, _)| g).collect::<Vec<_>>(), |at, i| {
        !groups[at].1.as_ref().is_some_and(|bits| marks::bit(bits, i))
    })
    .await?;
    Ok(rows)
}

/// Makes a column-only table's row groups free of every transaction id
/// below `bound` that did not commit, before the status log forgets which
/// those were ([`crate::core::vacuum::neutralize_aborted`]): a group added by
/// one is dropped for good, and one dropped by one is added again under a new
/// id, at the address it had. Groups whose drop committed below `bound` are dropped for good too.
///
/// Rows noted as deleted by one are there again, for the notes are left out.
///
/// `false` for a table that is no longer this instance's: the status log must
/// not forget on its word.
///
/// So an id of a group, a drop, a mark or a fill in [`State`] is of a
/// transaction that committed when it is below the forgotten horizon, for as
/// long as the state's lock is held. Who takes groups out from under it and
/// asks later may find the outcome forgotten meanwhile.
async fn sweep_only<S: StorageIO>(
    changes: &Changes,
    io_schema: &Arc<S>,
    held: &OnlyTable,
    bound: u64,
    manager: &std::sync::Arc<crate::core::mvcc::TransactionManager>,
) -> io::Result<bool> {
    use crate::core::mvcc::TxOutcome;
    let permit = cut_permit();
    // Not into files that are another instance's by now.
    let _gate = held.gate.read().await;
    if !(held.alive)() {
        return Ok(false);
    }
    // (Taken before the outcomes below are looked at and put on disk.)
    let horizon = crate::core::vacuum::VersionHorizon::sample(manager);
    let alone = changes.segment.clone().try_write_owned().ok();
    let mut state = changes.state.lock().await;
    state.load_only(io_schema, &horizon).await?;
    let below = |tx: u64| tx != NO_TX && tx != FROZEN_TX && tx < bound;
    let committed = |tx: u64| manager.outcome(tx) == TxOutcome::Committed;
    let nothing = |tx: u64| below(tx) && !committed(tx);
    let mut records = Vec::new();
    let mut gone = std::collections::HashSet::new();
    let mut again: Vec<(GroupMeta, Option<Marks>)> = Vec::new();
    let mut barrier = false;
    for g in state.live().to_vec() {
        let dropped = g.dropped_tx.is_some_and(|by| below(by) && committed(by));
        if dropped || nothing(g.created_tx) {
            barrier |= dropped;
            records.extend(group::drop_record(g.id, NO_TX));
            gone.insert(g.addr);
            continue;
        }
        let undone = g.dropped_tx.is_some_and(nothing);
        let marks = state.marks.get(&g.addr);
        let unmarked = marks.is_some_and(|m| m.sets().iter().any(|(tx, _)| nothing(*tx)));
        if undone || unmarked {
            let marks = marks.map(|m| m.without(nothing)).filter(|m| !m.is_empty());
            let dropped = g.dropped_tx.filter(|_| !undone);
            again.push((state.again(&g, g.seg_offset, dropped, marks.as_ref(), &mut records)?, marks));
        }
    }
    // What a column that came to nothing was to have.
    let withdrawn: Vec<(u64, u64)> = state.fills.iter().filter(|f| nothing(f.tx)).map(|f| (f.field, f.tx)).collect();
    records.extend(withdrawn.iter().flat_map(|(field, tx)| group::withdrawn_record(*field, *tx)));
    if records.is_empty() {
        return Ok(true);
    }
    if barrier {
        // That a drop committed is on disk before its group is forgotten.
        crate::core::vacuum::outcome_barrier(&**io_schema, &horizon)?;
    }
    state.write(io_schema, &records, &[]).await?;
    for (now, marks) in again {
        state.unmark(now.addr, marks);
        state.replace(now);
    }
    state.forget(&gone);
    state.fills.retain(|f| !withdrawn.contains(&(f.field, f.tx)));
    if state.live().is_empty() && alone.is_some() && permit.is_some() {
        // Nothing is left to read: the file's room goes back.
        state.segment_end = 0;
        io_schema.try_create_new(sidecar_name(&**io_schema, SEG_SUFFIX)).await?.truncate(0).await?;
    }
    Ok(true)
}

/// What a sweep asks of the table whose row groups it looks at, without the
/// table: one that is dropped is not kept by it.
struct OnlyTable {
    /// [`Table`]'s compaction gate.
    gate: std::sync::Arc<tokio::sync::RwLock<()>>,
    /// Whether the table's instance is the one its files belong to still.
    alive: Box<dyn Fn() -> bool + Send + Sync>,
}

type Sweep = std::sync::Arc<
    dyn Fn(u64, std::sync::Arc<crate::core::mvcc::TransactionManager>) -> std::pin::Pin<Box<dyn Future<Output = io::Result<bool>> + Send>>
        + Send
        + Sync,
>;

/// The column-only tables open in this process, by the handle of their
/// pointer file ([`handle_of`]): two databases have files of the same name,
/// and a table made again is open beside the one it follows for a while.
static SWEEPS: LazyLock<parking_lot::Mutex<HashMap<usize, Sweep>>> = LazyLock::new(Default::default);

/// What tells one open pointer file from every other: where its provider
/// is, which its table and the tasks beside it share, for as long as the
/// table is there ([`unregister_only`]).
fn handle_of<S>(pointers: &S) -> usize {
    std::ptr::from_ref(pointers) as usize
}

/// Makes column-only `table` known to the forget sweep of its row files:
/// called when it is opened, before any sweep of it can run.
///
/// `gate` is the table's compaction gate, and `alive` whether its instance is
/// not retired.
pub fn register_only<S: StorageIO + 'static>(
    pointers: &S,
    changes: std::sync::Arc<Changes>,
    io_schema: Arc<S>,
    gate: std::sync::Arc<tokio::sync::RwLock<()>>,
    alive: impl Fn() -> bool + Send + Sync + 'static,
) {
    let held = std::sync::Arc::new(OnlyTable { gate, alive: Box::new(alive) });
    let sweep: Sweep = std::sync::Arc::new(move |bound, manager| {
        let (changes, io_schema, held) = (changes.clone(), io_schema.clone(), held.clone());
        Box::pin(async move { sweep_only(&changes, &io_schema, &held, bound, &manager).await })
    });
    SWEEPS.lock().insert(handle_of(pointers), sweep);
}

/// Forgets what [`register_only`] made known, when the table's instance is
/// retired or dropped: before another's pointer file can be where its was.
pub fn unregister_only<S: StorageIO>(pointers: &S) {
    SWEEPS.lock().remove(&handle_of(pointers));
}

/// [`sweep_only`] for the table whose pointer file is `pointers`, when it is
/// a column-only one: before the forget horizon of those files moves to
/// `bound`. `false`: it must stay where it is, for now.
pub async fn sweep_before_forget<S: StorageIO>(
    pointers: &S,
    bound: u64,
    manager: &std::sync::Arc<crate::core::mvcc::TransactionManager>,
) -> io::Result<bool> {
    let sweep = SWEEPS.lock().get(&handle_of(pointers)).cloned();
    match sweep {
        Some(sweep) => sweep(bound, manager.clone()).await,
        None => Ok(true),
    }
}

/// A column-only table's rows are moved by a transaction of the server's
/// own ([`move_waiting`]), not by a freeze.
async fn move_tail<S: StorageIO>(table: &Table<S>) -> io::Result<Frozen> {
    forget_gone(table).await?;
    tidy(table).await?;
    Ok(Frozen::default())
}

/// The slots of column-only `table`'s row files, when there are enough of
/// them for their rows to be moved into row groups.
pub async fn waiting<S: StorageIO>(table: &Table<S>) -> Option<u64> {
    if !table.schema.special.is_column_only() {
        return None;
    }
    let slots = table.io_pointers().ok()?.get_len().await / ROW_POINTER_RECORD_LEN as u64;
    (slots >= MOVE_AT).then_some(slots)
}

/// What the name of a table an `EXPORT CRDB` or `IMPORT CRDB` makes for
/// itself starts with.
pub const STAGE_PREFIX: &str = "crdb_stage_";

/// Whether `name` is the name of such a table: the prefix, `p_` for one of a
/// `COPY`, and sixteen lower-case hexadecimal digits. The prefix alone is
/// not enough: a user's `crdb_stage_orders` was in no change stream and in
/// no log of a Raft group.
pub fn is_stage(name: &str) -> bool {
    crate::core::rql::cte::is_file_stage(name)
}

/// Moves the rows that wait in column-only `table`'s row files into row
/// groups, as transaction `tx`: the rows `tx` sees are written as groups
/// `tx` adds, and deleted from the row files by `tx`. A snapshot that sees
/// `tx` committed reads them in the groups, any other where they were: each
/// row once. How many were moved; nothing is written for none.
pub async fn move_waiting<S: StorageIO>(table: &Table<S>, tx: u64) -> io::Result<u64> {
    if !table.schema.special.is_column_only() {
        return Ok(0);
    }
    let _held = freeze_lock(&table.io_schema.get_name()).lock_owned().await;
    Ok(move_rows(table, tx, Moving::All, None).await?.0)
}

/// [`move_waiting`] of the rows of one row group at most, the first by their
/// ids: how the rows are moved while the table is held in SHARE, which every
/// writer waits for to the move's commit. The caller is the table's one mover
/// ([`rewrite::try_mover`]). With it, whether `tx` sees more rows that wait.
pub async fn move_group<S: StorageIO>(table: &Table<S>, tx: u64, _mover: &tokio::sync::OwnedMutexGuard<()>) -> io::Result<(u64, bool)> {
    if !table.schema.special.is_column_only() {
        return Ok((0, false));
    }
    move_rows(table, tx, Moving::OneGroup, None).await
}

/// Which rows [`move_rows`] moves.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Moving {
    All,
    /// Of one row group at most.
    OneGroup,
    /// Those the transaction itself has written, of as many groups as one
    /// write carries.
    Own,
}

/// The rows of column-only `table`'s row files that `visibility` sees, by id,
/// each with the slot it is in: those the reader itself has written when
/// `own`, and those of `within` when that is given. The caller keeps them
/// there.
async fn waiting_order<S: StorageIO>(
    table: &Table<S>,
    visibility: &Visibility,
    own: bool,
    within: Option<&Within>,
) -> io::Result<Vec<(u64, u64)>> {
    let slots = table.io_pointers()?.get_len().await / ROW_POINTER_RECORD_LEN as u64;
    // The rows in the order they were inserted (a row's id grows with
    // it): slots are reused, so their order is not that one, and groups
    // made in slot order overlap in every column that grows with time,
    // an event's id or its timestamp, and none of them can be skipped.
    let mut order: Vec<(u64, u64)> = Vec::new();
    let mut sorted = true;
    let mut at = table.first_slot_within(within);
    while at < slots {
        let n = (slots - at).min(16 << 10);
        for (i, p) in pointers(table, at, n as usize).await?.iter().enumerate() {
            if !visibility.visible(p.deleted, p.xmin, p.xmax) || own && !visibility.wrote(p.xmin) {
                continue;
            }
            let id = p.id as u64;
            sorted &= order.last().is_none_or(|(last, _)| *last <= id);
            order.push((id, at + i as u64));
        }
        at += n;
    }
    if !sorted {
        order.sort_unstable();
    }
    Ok(order)
}

/// The body of [`move_waiting`], [`move_group`] and [`gather`]: how many rows
/// were moved, and whether others are left.
async fn move_rows<S: StorageIO>(table: &Table<S>, tx: u64, which: Moving, within: Option<&Within>) -> io::Result<(u64, bool)> {
    let own = which == Moving::Own;
    let visibility = table.visibility_for(tx);
    refuse_relaid(table, &visibility)?;
    let fields: Vec<SchemaField> = group_fields(&table.schema.fields).into_iter().map(|(f, _)| f).collect();
    if fields.is_empty() {
        return Ok((0, false));
    }
    let mut groups: Vec<Encoded> = Vec::new();
    let mut moved = 0u64;
    // The ids of the rows moved, when others are left.
    let mut among: Option<std::collections::HashSet<u64>> = None;
    let lie;
    {
        let _gate = table.compaction_gate.read().await;
        let _reading = table.reading()?;
        let io_rows = table.io_rows()?.clone();
        let mut loading = Loading { cells: Cells::new(table, &fields), most: rows_most_of(table) };
        let order = waiting_order(table, &visibility, own, within).await?;
        // (Only there are they looked for again, to be deleted.)
        lie = table.slots_from(order.iter().map(|(_, slot)| *slot).min().unwrap_or_default());
        let mut next = 0;
        let mut bytes = 0usize;
        'rows: while next < order.len() {
            // A run of slots side by side is read at once.
            let first = order[next].1;
            let mut run = 1;
            while next + run < order.len() && run < (16 << 10) && order[next + run].1 == first + run as u64 {
                run += 1;
            }
            for p in pointers(table, first, run).await? {
                // (Seen above, by this snapshot: it still is.)
                let row = p.fetch_row(io_rows.clone(), &loading.cells.fetch).await.map_err(io::Error::from)?;
                loading.cells.push(&row)?;
                moved += 1;
                if loading.full() {
                    let full = std::mem::replace(&mut loading, Loading { cells: Cells::new(table, &fields), most: rows_most_of(table) });
                    let full = full.encode()?;
                    bytes += full.as_ref().map_or(0, |g| g.bytes.len());
                    groups.extend(full);
                    if which == Moving::OneGroup || own && bytes >= WRITE_MOST {
                        break 'rows;
                    }
                }
            }
            next += run;
        }
        groups.extend(loading.encode()?);
        if (moved as usize) < order.len() {
            among = Some(order[..moved as usize].iter().map(|(id, _)| *id).collect());
        }
    }
    if moved == 0 {
        return Ok((0, false));
    }
    // (Of rows the transaction itself wrote, no other snapshot has seen where
    // they were: they are not noted as moved, for others to beware of.)
    add(table, groups, tx, !own).await?;
    let seen = visibility.clone();
    let among_them = |p: &RowPointer| match &among {
        Some(ids) => ids.contains(&(p.id as u64)),
        None => !own || seen.wrote(p.xmin),
    };
    let which: Option<&(dyn Fn(&RowPointer) -> bool + Send + Sync)> =
        if own || among.is_some() { Some(&among_them) } else { None };
    // No row a reader sees comes or goes: a change stream is told nothing.
    let deleted = carried::carried(table.delete_waiting_rows(tx, visibility, which, Some(&lie))).await;
    let deleted = deleted.map_err(|e| io::Error::other(e.to_string()))?;
    if deleted != moved {
        // (The transaction is rolled back by the caller: nothing is moved.)
        return Err(io::Error::other(format!(
            "{}: {moved} rows were read to be moved into row groups and {deleted} could be taken from the row files",
            table.schema.name
        )));
    }
    Ok((moved, among.is_some()))
}

/// Waits for a write of `table`'s manifest that is still under way. It is a
/// task of its own and outlives a statement that was dropped, which then no
/// longer holds the table's gate. For [`Table::retire`]: the instance that
/// follows must not write the same file beside it.
pub(crate) async fn writes_ended<S: StorageIO>(table: &Table<S>) {
    // (The state is let go of first: the write may be waited for there too.)
    let writing = table.columnar_changes.state.lock().await.writing.clone();
    drop(writing.lock_owned().await);
}

/// Whether a query that finds unfrozen rows starts a background freeze
/// (`RDB_COLUMNAR_REFREEZE=0` turns it off; a load still freezes).
pub fn refreeze_enabled() -> bool {
    static ON: LazyLock<bool> = LazyLock::new(|| std::env::var("RDB_COLUMNAR_REFREEZE").map_or(true, |v| v != "0"));
    *ON
}

/// Tables a background freeze is running or queued for.
static REFREEZING: LazyLock<parking_lot::Mutex<std::collections::HashSet<String>>> = LazyLock::new(Default::default);

/// Freezes `table` in the background, once at a time per table, after a
/// short pause (a burst of writes settles first). Called when a query found
/// rows past the last row group.
pub fn refreeze_soon(table: Arc<Table<crate::core::storage_providers::backend::DbStorageProvider>>) {
    if !table.schema.special.is_columnar() {
        return;
    }
    let key = table.io_schema.get_name();
    if !REFREEZING.lock().insert(key.clone()) {
        return;
    }
    tokio::spawn(async move {
        tokio::time::sleep(std::time::Duration::from_millis(500)).await;
        if let Err(e) = freeze(&table, false).await {
            log::error!("columnar: background freeze of {} failed: {e}", table.schema.name);
        }
        REFREEZING.lock().remove(&key);
    });
}

/// Transactions whose deleted rows of one group are kept apart, at most, once
/// they are gone for everyone.
const SETS_MOST: usize = 16;

/// Forgets the row groups of column-only `table` that no snapshot reads any
/// more: those whose drop committed before every transaction still running
/// began, and those a transaction that came to nothing added. What they took
/// of the segment file is then [`tidy`]'s to give back, not only when the
/// sweep before the status log forgets runs ([`sweep_only`]). How many
/// dropped groups are left to forget later.
///
/// Notes of deleted rows whose transaction came to nothing go too, and those
/// of a group with many are made one, of rows gone for everyone.
async fn forget_gone<S: StorageIO>(table: &Table<S>) -> io::Result<usize> {
    if !table.schema.special.is_column_only() {
        return Ok(0);
    }
    let _gate = table.compaction_gate.read().await;
    if table.is_retired() {
        return Ok(0);
    }
    let horizon = table.version_horizon();
    let mut state = table.columnar_changes.state.lock().await;
    state.load(table).await?;
    // (Whoever sees what an ended transaction has done sees all of it.)
    state.apart.retain(|_, apart| horizon.in_progress(apart.by));
    let usable = |tx: u64| tx != NO_TX && tx != FROZEN_TX;
    let mut records = Vec::new();
    let mut gone = std::collections::HashSet::new();
    let mut again: Vec<(GroupMeta, Option<Marks>)> = Vec::new();
    let mut left = 0;
    for g in state.live().to_vec() {
        let dead = (usable(g.created_tx) && horizon.aborted(g.created_tx))
            || g.dropped_tx.is_some_and(|by| usable(by) && horizon.is_reclaimable(false, g.created_tx, by));
        if dead {
            records.extend(group::drop_record(g.id, NO_TX));
            gone.insert(g.addr);
            continue;
        }
        if g.dropped_tx.is_some_and(|by| !horizon.aborted(by)) {
            left += 1;
        }
        let Some(marks) = state.marks.get(&g.addr) else { continue };
        let settled = |tx: u64| tx == FROZEN_TX || horizon.is_reclaimable(false, g.created_tx, tx);
        let many = marks.sets().len() > SETS_MOST && marks.sets().iter().filter(|(tx, _)| settled(*tx)).count() > 1;
        if many || marks.sets().iter().any(|(tx, _)| horizon.aborted(*tx)) {
            if records.len() > WRITE_MOST / 2 {
                // (One write is one log record: the rest the next time.)
                left += 1;
                continue;
            }
            let marks = Some(marks.folded(g.rows, |tx| horizon.aborted(tx), settled)).filter(|m| !m.is_empty());
            again.push((state.again(&g, g.seg_offset, g.dropped_tx, marks.as_ref(), &mut records)?, marks));
        }
    }
    if records.is_empty() {
        return Ok(left);
    }
    // That the drops and the deletes committed is on disk before what names
    // their transactions is given up.
    crate::core::vacuum::outcome_barrier(&**table.io_pointers()?, &horizon)?;
    state.write(&table.io_schema, &records, &[]).await?;
    for (now, marks) in again {
        state.unmark(now.addr, marks);
        state.replace(now);
    }
    state.forget(&gone);
    Ok(left)
}

/// How long `table`'s segment file is, as its groups are kept: for tests.
#[cfg(test)]
pub async fn segment_end<S: StorageIO>(table: &Table<S>) -> u64 {
    let mut state = table.columnar_changes.state.lock().await;
    state.load(table).await.expect("the groups load");
    state.segment_end
}

/// A table's segment file, open, kept between queries.
pub struct KeptSegment<S> {
    pub io: S,
    /// The file's length and modification time when it was opened.
    pub stamp: Option<(u64, std::time::SystemTime)>,
    /// The chunks (by where they start) whose checksums were right. A chunk
    /// is checked the first time this process reads it, not at every query;
    /// a file changed since it was opened is opened, and checked, anew.
    /// `RDB_COLUMNAR_CRC=always` checks every read.
    pub sound: parking_lot::RwLock<std::collections::HashSet<u64>>,
}

impl<S> KeptSegment<S> {
    /// Whether the chunk at `at` is still to be checked.
    pub fn unchecked(&self, at: u64) -> bool {
        static ALWAYS: std::sync::LazyLock<bool> =
            std::sync::LazyLock::new(|| std::env::var("RDB_COLUMNAR_CRC").is_ok_and(|v| v == "always"));
        *ALWAYS || !self.sound.read().contains(&at)
    }

    pub fn checked(&self, at: u64) {
        self.sound.write().insert(at);
    }
}
