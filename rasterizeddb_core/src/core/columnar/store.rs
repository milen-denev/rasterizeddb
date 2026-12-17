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
//! stops at the first row some snapshot could still disagree about (one in
//! flight, or committed after the oldest running transaction began): a
//! group always covers one contiguous run of slots, and the rows past the
//! last group are the unfrozen tail the engine reads from the row file.

use std::collections::HashMap;
use std::io;
use std::sync::LazyLock;

use rclite::Arc;

use super::chunk::ColumnBuilder;
use super::group::{self, GroupMeta, Manifest, GROUP_BYTES, GROUP_ROWS};
use super::types::{self, Class};
use crate::core::db_type::DbType;
use crate::core::mvcc::transaction::{FROZEN_TX, NO_TX};
use crate::core::row::row_pointer::{RowPointerIterator, ROW_POINTER_RECORD_LEN};
use crate::core::row::schema::SchemaField;
use crate::core::row::table::Table;
use crate::core::storage_providers::traits::StorageIO;
use crate::core::torn_tail::{sidecar_name, SidecarWrites};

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
/// with the class each is stored as.
pub fn group_fields(fields: &[SchemaField]) -> Vec<(SchemaField, Class)> {
    let mut live: Vec<SchemaField> = fields.iter().filter(|f| !f.is_deleted).cloned().collect();
    live.sort_by_key(|f| f.write_order);
    live.into_iter()
        .map(|f| {
            let class = class_for(&f);
            (f, class)
        })
        .collect()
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
    let io = io_schema.create_new(sidecar_name(&**io_schema, MAN_SUFFIX)).await;
    let len = io.get_len().await as usize;
    if len == 0 {
        return Ok(Manifest::default());
    }
    let mut bytes = vec![0u8; len];
    io.read_data_into_buffer(&mut 0, &mut bytes).await?;
    Manifest::replay(&bytes).map_err(|e| io::Error::new(io::ErrorKind::InvalidData, format!("{}: {e}", io.get_name())))
}

/// Reads one group's segment bytes.
pub async fn read_group<S: StorageIO>(io_schema: &Arc<S>, g: &GroupMeta) -> io::Result<Vec<u8>> {
    let io = io_schema.create_new(sidecar_name(&**io_schema, SEG_SUFFIX)).await;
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

/// Freezes `table`'s settled rows into row groups. A partial group at the
/// end is written only when it holds at least `min_tail` rows; the rest
/// stays in the tail for the next freeze. Returns what it wrote.
pub async fn freeze<S: StorageIO>(table: &Table<S>, min_tail: usize) -> io::Result<Frozen> {
    if !table.schema.special.is_columnar() {
        return Ok(Frozen::default());
    }
    let io_schema = table.io_schema.clone();
    let lock = freeze_lock(&io_schema.get_name());
    let _held = lock.lock().await;

    let manifest = manifest(&io_schema).await?;
    let seg_name = sidecar_name(&*io_schema, SEG_SUFFIX);
    let man_name = sidecar_name(&*io_schema, MAN_SUFFIX);
    let seg = io_schema.create_new(seg_name.clone()).await;
    let mut seg_end = seg.get_len().await.max(manifest.segment_end());
    let man_len = io_schema.create_new(man_name.clone()).await.get_len().await as usize;
    if man_len != manifest.valid_len {
        // A torn record no commit finished: cut before anything is appended
        // after it, or the replay would refuse the intact record behind it.
        io_schema.create_new(man_name.clone()).await.truncate(manifest.valid_len as u64).await?;
    }

    let fields = group_fields(&table.schema.fields);
    if fields.is_empty() {
        return Ok(Frozen { frozen_slots: manifest.frozen_slots(), ..Default::default() });
    }
    let field_list: Vec<SchemaField> = fields.iter().map(|(f, _)| f.clone()).collect();
    let fetch = crate::core::rql::join::fetch_for(&field_list, &table.schema.fields);
    let by_id: HashMap<u32, usize> = field_list
        .iter()
        .enumerate()
        .map(|(i, f)| (crate::core::row::row::schema_id_of(f.write_order), i))
        .collect();
    let classes: Vec<Class> = fields.iter().map(|(_, c)| *c).collect();

    let horizon = table.version_horizon();
    let settled = |xmin: u64| xmin == FROZEN_TX || xmin == NO_TX || (horizon.committed(xmin) && xmin < horizon.oldest_active());
    let created_tx = horizon.oldest_active();

    let io_pointers = table.io_pointers()?.clone();
    let io_rows = table.io_rows()?.clone();
    let mut pointers = RowPointerIterator::new(io_pointers).await.map_err(io::Error::from)?;
    let start_slot = manifest.frozen_slots();
    pointers.seek_to_byte_position(start_slot * ROW_POINTER_RECORD_LEN as u64).await.map_err(io::Error::from)?;

    let mut next_id = manifest.next_id();
    let mut out = Frozen::default();
    let mut group_first = start_slot;
    let mut next_slot = start_slot;
    let mut builders: Vec<ColumnBuilder> = classes.iter().map(|c| ColumnBuilder::new(*c, GROUP_ROWS)).collect();
    let mut rows_in = 0usize;
    let mut bytes_in = 0usize;

    loop {
        let item = pointers.next_row_pointer_with_offset().await.map_err(io::Error::from)?;
        let mut stop = false;
        if let Some((record_pos, pointer)) = &item {
            let slot = record_pos / ROW_POINTER_RECORD_LEN as u64;
            if slot != next_slot {
                return Err(io::Error::other(format!(
                    "{}: freeze expected slot {next_slot}, the pointer file gave {slot}",
                    table.schema.name
                )));
            }
            if horizon.aborted(pointer.xmin) || horizon.is_reclaimable(pointer.deleted, pointer.xmin, pointer.xmax) {
                // Dead for every snapshot: covered, holds nothing.
                next_slot += 1;
            } else if pointer.xmax != NO_TX && !horizon.aborted(pointer.xmax) {
                // A delete some snapshot may not see yet: not settled.
                stop = true;
            } else if !settled(pointer.xmin) {
                stop = true;
            } else {
                let row = pointer.fetch_row(io_rows.clone(), &fetch).await.map_err(io::Error::from)?;
                let mut seen = vec![false; builders.len()];
                for c in row.columns.iter() {
                    let Some(&i) = by_id.get(&c.schema_id) else { continue };
                    if seen[i] {
                        continue;
                    }
                    seen[i] = true;
                    let bytes = c.data.into_slice();
                    let cell = if c.column_type == DbType::NULL { None } else { Some(bytes) };
                    bytes_in += bytes.len();
                    builders[i].push(cell).map_err(|e| {
                        io::Error::new(io::ErrorKind::InvalidData, format!("{}.{}: {e}", table.schema.name, field_list[i].name))
                    })?;
                }
                for (i, was) in seen.iter().enumerate() {
                    if !was {
                        // A column added after the row was written: NULL.
                        builders[i].push(None).map_err(io::Error::other)?;
                    }
                }
                rows_in += 1;
                next_slot += 1;
            }
        }
        let full = rows_in >= GROUP_ROWS || bytes_in >= GROUP_BYTES;
        let ending = item.is_none() || stop;
        if full || (ending && rows_in > 0 && rows_in >= min_tail.max(1)) {
            let cols: Vec<_> = std::mem::replace(
                &mut builders,
                classes.iter().map(|c| ColumnBuilder::new(*c, GROUP_ROWS)).collect(),
            )
            .into_iter()
            .map(ColumnBuilder::finish)
            .collect();
            let (bytes, metas) = group::encode_group(&classes, &cols).map_err(io::Error::other)?;
            let meta = GroupMeta {
                id: next_id,
                seg_offset: seg_end,
                seg_len: bytes.len() as u64,
                rows: rows_in as u32,
                created_tx,
                dropped_tx: None,
                first_slot: group_first,
                slots: next_slot - group_first,
                fields: field_list.iter().map(|f| f.write_order).collect(),
                columns: metas,
            };
            let record = group::add_record(&meta).map_err(io::Error::other)?;
            let mut writes = SidecarWrites::default();
            writes.write_at(seg_name.clone(), seg_end, &bytes);
            writes.add(man_name.clone(), &record);
            writes.commit(&*io_schema).await?;
            seg_end += bytes.len() as u64;
            next_id += 1;
            out.groups += 1;
            out.rows += rows_in as u64;
            group_first = next_slot;
            rows_in = 0;
            bytes_in = 0;
        }
        if ending {
            break;
        }
    }
    out.frozen_slots = group_first;
    if out.groups > 0 || manifest.live().next().is_some() {
        set_live(&io_schema.get_name(), true);
    }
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

/// Per table (by schema file): whether it has live row groups as far as this
/// process knows. 0 unknown, 1 some, 2 none. Read before every change so a
/// row-at-a-time UPDATE does not read the manifest per row.
static LIVE: LazyLock<parking_lot::Mutex<HashMap<String, u8>>> = LazyLock::new(Default::default);

fn set_live(key: &str, some: bool) {
    LIVE.lock().insert(key.to_string(), if some { 1 } else { 2 });
}

/// Drops every live row group of `table`, before a change to rows a group
/// holds (UPDATE, DELETE, TRUNCATE, ON CONFLICT, compaction): the engine
/// then declines the table and the row executor answers it, from the row
/// files the change is made in, until [`freeze`] runs again. Conservative:
/// a change that rolls back costs a re-freeze, never a wrong answer.
pub async fn unfreeze<S: StorageIO>(table: &Table<S>) -> io::Result<()> {
    if !table.schema.special.is_columnar() {
        return Ok(());
    }
    let io_schema = table.io_schema.clone();
    let key = io_schema.get_name();
    if LIVE.lock().get(&key) == Some(&2) {
        return Ok(());
    }
    let lock = freeze_lock(&key);
    let _held = lock.lock().await;
    let manifest = manifest(&io_schema).await?;
    let live: Vec<u64> = manifest.live().map(|g| g.id).collect();
    if !live.is_empty() {
        let man_name = sidecar_name(&*io_schema, MAN_SUFFIX);
        let man = io_schema.create_new(man_name.clone()).await;
        if man.get_len().await as usize != manifest.valid_len {
            man.truncate(manifest.valid_len as u64).await?;
        }
        let mut records = Vec::new();
        for id in &live {
            records.extend(group::drop_record(*id, 0));
        }
        let mut writes = SidecarWrites::default();
        writes.add(man_name, &records);
        writes.commit(&*io_schema).await?;
        log::info!("columnar: {} changed; its {} row group(s) dropped until it is frozen again", table.schema.name, live.len());
    }
    set_live(&key, false);
    Ok(())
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
        if let Err(e) = freeze(&table, 1).await {
            log::error!("columnar: background freeze of {} failed: {e}", table.schema.name);
        }
        REFREEZING.lock().remove(&key);
    });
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
