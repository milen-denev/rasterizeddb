//! The unique keys of a column-only table, looked up in its row groups.
//!
//! A row group has no order and no index, so a key is looked for by what is
//! known of the group: the range of its numbers first, then a filter of the
//! keys it holds (two bytes a row), and only then the group's own key
//! columns, read and kept sorted for as long as there is room. The filters
//! and the sorted keys are made when a write first asks for them, and are
//! kept in memory alone: a group never changes, so they never have to.
//!
//! Whether a row found holds its key is judged by what became of the
//! transactions that added it and deleted it, never by a snapshot: a row that
//! is gone for good is no obstacle, and one whose fate is open is waited for.
//! Rows a mover takes from the row files to a group are looked for in the row
//! files first and in the groups after: a mover adds the group before it
//! stamps the rows, so they are met in one of the two at least.
//!
//! Whoever asks holds the key's stripe of the table's key locks, as every
//! write that could add the key does. A mover takes none: the keys are the
//! same before and after it.

use std::collections::{HashMap, VecDeque};
use std::io;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, LazyLock};

use super::{add_held, class_for, group, held, left_out, pointers, refuse_left_out, Encoded, SEG_SUFFIX};
use crate::core::columnar::chunk::{self, cell_bytes, Column, Data};
use crate::core::columnar::group::GroupMeta;
use crate::core::columnar::marks::Marks;
use crate::core::columnar::types::{self, Class};
use crate::core::db_type::DbType;
use crate::core::mvcc::transaction::{TxId, TxOutcome, FROZEN_TX, NO_TX};
use crate::core::mvcc::{TransactionManager, Visibility};
use crate::core::row::key_locks::KeyLocks;
use crate::core::row::row::schema_id_of;
use crate::core::row::row_pointer::ROW_POINTER_RECORD_LEN;
use crate::core::row::schema::SchemaField;
use crate::core::row::table::{OwnKeys, Table};
use crate::core::rql::collation::{self, Strength};
use crate::core::rql::nullable;
use crate::core::storage_providers::traits::StorageIO;
use crate::core::torn_tail::sidecar_name;

// ------------------------------------------------------------- the memory

/// The bytes the filters and the sorted keys of every table take.
static HELD: AtomicUsize = AtomicUsize::new(0);

/// How many bytes they may take (`RDB_COLUMNAR_KEY_MEMORY_MB` at start, 256).
/// Past it a group's key columns are read again each time they are asked
/// for: slower, and as right. 0 keeps nothing.
fn most_held() -> usize {
    static MOST: LazyLock<usize> = LazyLock::new(|| {
        let mb = std::env::var("RDB_COLUMNAR_KEY_MEMORY_MB").ok().and_then(|v| v.trim().parse::<usize>().ok());
        mb.unwrap_or(256).saturating_mul(1 << 20)
    });
    *MOST
}

/// A group (its address) and a key (the write order of each column).
type Of = (u64, Vec<u64>);

/// What is kept of one table's groups, on the table.
#[derive(Default)]
pub(super) struct Cache(parking_lot::Mutex<Kept>);

#[derive(Default)]
struct Kept {
    filters: HashMap<Of, Arc<Filter>>,
    /// The oldest first.
    keys: VecDeque<(Of, Arc<Keys>)>,
    bytes: usize,
}

impl Kept {
    /// Makes room for `size` more below `most`, giving up this table's sorted
    /// keys for it. False when there is none.
    fn room(&mut self, size: usize, most: usize) -> bool {
        while HELD.load(Ordering::Relaxed).saturating_add(size) > most {
            let Some((_, oldest)) = self.keys.pop_front() else { return false };
            self.less(oldest.size());
        }
        self.bytes += size;
        HELD.fetch_add(size, Ordering::Relaxed);
        true
    }

    fn less(&mut self, size: usize) {
        self.bytes -= size;
        HELD.fetch_sub(size, Ordering::Relaxed);
    }
}

impl Drop for Kept {
    fn drop(&mut self) {
        HELD.fetch_sub(self.bytes, Ordering::Relaxed);
    }
}

impl Cache {
    fn filter(&self, of: &Of) -> Option<Arc<Filter>> {
        self.0.lock().filters.get(of).cloned()
    }

    fn keys(&self, of: &Of) -> Option<Arc<Keys>> {
        self.0.lock().keys.iter().find(|(o, _)| o == of).map(|(_, k)| k.clone())
    }

    /// Keeps them, as far as there is room: a filter before sorted keys, but
    /// for a quarter of the room, which is never the filters'.
    fn keep(&self, of: &Of, filter: Option<&Arc<Filter>>, keys: &Arc<Keys>) {
        let mut kept = self.0.lock();
        if let Some(filter) = filter
            && !kept.filters.contains_key(of)
            && kept.room(filter.size(), most_held() / 4 * 3)
        {
            kept.filters.insert(of.clone(), filter.clone());
        }
        // (A quarter of the room at most for the keys of one group.)
        let size = keys.size();
        if size <= most_held() / 4 && !kept.keys.iter().any(|(o, _)| o == of) && kept.room(size, most_held()) {
            kept.keys.push_back((of.clone(), keys.clone()));
        }
    }

    /// Forgets the groups that are not among the `there` live ones, once
    /// there are many of them.
    fn forget(&self, there: usize, live: impl FnOnce() -> std::collections::HashSet<u64>) {
        let mut kept = self.0.lock();
        // (A table may have several keys, each with a filter a group.)
        if kept.filters.len() + kept.keys.len() <= 64 + 16 * there {
            return;
        }
        let live = live();
        let mut freed = 0;
        kept.filters.retain(|(addr, _), f| live.contains(addr) || { freed += f.size(); false });
        kept.keys.retain(|((addr, _), k)| live.contains(addr) || { freed += k.size(); false });
        kept.less(freed);
    }
}

/// Which keys a group may hold: sixteen bits a key, eight of them asked, so
/// one key in some two thousand is looked for in vain.
struct Filter(Vec<u64>);

impl Filter {
    fn of(hashes: &[u64]) -> Filter {
        let mut bits = vec![0u64; (hashes.len() / 4).max(1)];
        for h in hashes {
            for at in Filter::places(*h, bits.len()) {
                bits[at / 64] |= 1 << (at % 64);
            }
        }
        Filter(bits)
    }

    fn places(hash: u64, words: usize) -> impl Iterator<Item = usize> {
        let (first, step) = (hash as u32, (hash >> 32) as u32 | 1);
        (0..8u32).map(move |i| ((first.wrapping_add(step.wrapping_mul(i)) as u64 * (words as u64 * 64)) >> 32) as usize)
    }

    fn may_hold(&self, hash: u64) -> bool {
        Filter::places(hash, self.0.len()).all(|at| self.0[at / 64] >> (at % 64) & 1 == 1)
    }

    fn size(&self) -> usize {
        self.0.len() * 8 + 64
    }
}

// --------------------------------------------------------------- the keys

/// A key's columns, and where the value of each lies in a group.
///
/// The key of a `NULLS NOT DISTINCT` constraint has its columns' NULL flags
/// after them: a NULL is then nothing for a value and a flag that is set, and
/// equals another. Without them a key that holds a NULL is none.
pub(crate) struct Shape {
    parts: Vec<Part>,
    /// The flags, each with the place of its column among the parts.
    flags: Vec<(usize, SchemaField)>,
    orders: Vec<u64>,
}

struct Part {
    field: SchemaField,
    /// The column a group holds: the field's own, or the one the field is
    /// the collation key of, which a group does not hold.
    of: SchemaField,
    class: Class,
    key: Option<Strength>,
}

impl Shape {
    pub(crate) fn new(key: &[&SchemaField], fields: &[SchemaField]) -> Shape {
        let live = |name: &str| fields.iter().find(|f| !f.is_deleted && f.name.eq_ignore_ascii_case(name));
        let (flags, columns): (Vec<&SchemaField>, Vec<&SchemaField>) = key.iter().copied().partition(|f| nullable::is_flag(&f.name));
        let flags: Vec<(usize, SchemaField)> = flags
            .into_iter()
            .filter_map(|f| Some((columns.iter().position(|c| nullable::is_flag_name_of(&f.name, &c.name))?, f.clone())))
            .collect();
        let parts: Vec<Part> = columns
            .iter()
            .map(|f| {
                let (of, key) = match collation::companion_of(&f.name).and_then(|(base, by)| live(base).map(|b| (b, by))) {
                    Some((base, by)) => (base, Some(by)),
                    None => (*f, None),
                };
                Part { field: (*f).clone(), of: of.clone(), class: class_for(of), key }
            })
            .collect();
        let orders = parts.iter().map(|p| &p.field).chain(flags.iter().map(|(_, f)| f)).map(|f| f.write_order).collect();
        Shape { orders, parts, flags }
    }

    /// The key's columns, and the flags after them.
    pub(crate) fn fields(&self) -> impl Iterator<Item = &SchemaField> {
        self.parts.iter().map(|p| &p.field).chain(self.flags.iter().map(|(_, f)| f))
    }

    /// The key of these values, a NULL `None`; `None` when it is none.
    fn whole(&self, values: impl Iterator<Item = Option<Vec<u8>>>) -> Option<Vec<Vec<u8>>> {
        if self.flags.is_empty() {
            return values.collect();
        }
        let values: Vec<Option<Vec<u8>>> = values.collect();
        let mut cells = Vec::with_capacity(values.len() + self.flags.len());
        for (at, value) in values.iter().enumerate() {
            // (One without a flag is never NULL.)
            if value.is_none() && !self.flags.iter().any(|(of, _)| *of == at) {
                return None;
            }
            cells.push(value.clone().unwrap_or_default());
        }
        cells.extend(self.flags.iter().map(|(of, _)| nullable::flag_bytes(values[*of].is_none()).to_vec()));
        Some(cells)
    }

    /// The values of the key in `row`, of a row file or [`super::stored`]'s;
    /// `flags`: the NULL flag of each of the key's columns.
    fn cells_of(&self, row: &crate::core::row::row::Row, flags: &[Option<SchemaField>]) -> Option<Vec<Vec<u8>>> {
        let cell = |f: &SchemaField| row.columns.iter().find(|c| c.schema_id == schema_id_of(f.write_order));
        self.whole(self.parts.iter().zip(flags).map(|(p, flag)| {
            let null = flag.as_ref().and_then(cell).is_some_and(|c| nullable::flag_is_set(c.data.into_slice()));
            let c = cell(&p.field).filter(|c| !null && c.column_type != DbType::NULL)?;
            Some(c.data.into_slice().to_vec())
        }))
    }

    /// The key as two of them are compared.
    pub(crate) fn key(&self, cells: &[Vec<u8>]) -> Vec<u8> {
        OwnKeys::key(self.fields().zip(cells.iter().map(Vec::as_slice)))
    }

    /// The values of row `i`; `None` when one is NULL: such a key repeats
    /// none.
    fn cells(&self, columns: &[Option<Column>], i: usize) -> Option<Vec<Vec<u8>>> {
        self.whole(self.parts.iter().zip(columns).map(|(p, column)| {
            let mut cell = Vec::new();
            if !cell_bytes(p.class, column.as_ref()?, i, &mut cell) {
                return None;
            }
            Some(match p.key {
                Some(strength) => collation::key_bytes(&cell, strength),
                None => cell,
            })
        }))
    }

    /// The columns of a group the key is made of; `None` for one the group
    /// was written without, which reads NULL.
    fn columns(&self, bytes: &[u8], fields: &[u64], chunks: &[group::ChunkMeta]) -> io::Result<Vec<Option<Column>>> {
        self.parts
            .iter()
            .map(|p| match fields.iter().position(|o| *o == p.of.write_order) {
                Some(k) => group::decode_column(bytes, &chunks[k]).map(Some).map_err(io::Error::other),
                None => Ok(None),
            })
            .collect()
    }

    /// Whether `part`'s values are equal exactly when the numbers a group
    /// keeps the range of are.
    fn ranged(part: &Part) -> bool {
        part.key.is_none()
            && matches!(part.class, Class::Int { .. })
            && matches!(
                part.field.db_type,
                DbType::I8 | DbType::I16 | DbType::I32 | DbType::I64 | DbType::I128 | DbType::U8 | DbType::U16 | DbType::U32
                    | DbType::U64 | DbType::DATE | DbType::DATETIME | DbType::TIMESTAMP
            )
    }

    /// The number each value of one key is, where a group keeps its range.
    fn ranges_of(&self, cells: &[Vec<u8>]) -> Vec<Option<(i128, i128)>> {
        self.parts
            .iter()
            .zip(cells)
            .map(|(p, cell)| match p.class {
                Class::Int { width, signed, big_endian } if Shape::ranged(p) && cell.len() == width as usize => {
                    let n = types::to_int(cell, width, signed, big_endian);
                    Some((n, n))
                }
                _ => None,
            })
            .collect()
    }

    /// Whether `g` may hold a key of these ranges.
    fn may_hold(&self, g: &GroupMeta, ranges: &[Option<(i128, i128)>]) -> bool {
        self.parts.iter().zip(ranges).all(|(p, wanted)| {
            let Some(k) = g.fields.iter().position(|o| *o == p.of.write_order) else {
                // (Reads NULL in every row; one it was left out of is refused
                // where the group is read.)
                return p.of.name.starts_with("__") || !self.flags.is_empty();
            };
            match (wanted, g.columns[k].stats.int_range) {
                (Some((lo, hi)), Some((low, high))) => low <= *hi && *lo <= high,
                _ => true,
            }
        })
    }
}

fn hash_of(key: &[u8]) -> u64 {
    KeyLocks::hash_of(0, Some(key))
}

/// The keys of some rows held together: a group's, or those of a load.
pub(crate) struct Keys {
    shape: Arc<Shape>,
    columns: Vec<Option<Column>>,
    /// The hash of each key, ascending, and the row it is of.
    hashes: Vec<u64>,
    rows: Vec<u32>,
}

impl Keys {
    fn of(shape: Arc<Shape>, columns: Vec<Option<Column>>, rows: u32) -> Keys {
        let mut found: Vec<(u64, u32)> = if shape.flags.is_empty() && columns.iter().any(Option::is_none) {
            Vec::new()
        } else {
            (0..rows).filter_map(|i| shape.cells(&columns, i as usize).map(|cells| (hash_of(&shape.key(&cells)), i))).collect()
        };
        found.sort_unstable();
        let (hashes, rows) = found.into_iter().unzip();
        Keys { shape, columns, hashes, rows }
    }

    fn key(&self, at: usize) -> Vec<u8> {
        self.cells(at).map(|cells| self.shape.key(&cells)).unwrap_or_default()
    }

    /// The values of the key at place `at`.
    pub(crate) fn cells(&self, at: usize) -> Option<Vec<Vec<u8>>> {
        self.shape.cells(&self.columns, self.rows[at] as usize)
    }

    /// The places of the keys equal to `key`.
    fn places(&self, hash: u64, key: &[u8]) -> Vec<usize> {
        let from = self.hashes.partition_point(|h| *h < hash);
        (from..self.hashes.len()).take_while(|at| self.hashes[*at] == hash).filter(|at| self.key(*at) == key).collect()
    }

    /// The place of a key that an earlier row has too.
    fn repeated(&self) -> Option<usize> {
        let mut from = 0;
        while from < self.hashes.len() {
            let run = self.hashes[from..].iter().take_while(|h| **h == self.hashes[from]).count();
            if run > 1 {
                let mut seen = std::collections::HashSet::new();
                if let Some(at) = (from..from + run).find(|at| !seen.insert(self.key(*at))) {
                    return Some(at);
                }
            }
            from += run;
        }
        None
    }

    /// The smallest and largest number of each column that has one. None of a
    /// column with a NULL that is looked for: no group's range tells of it.
    fn ranges(&self) -> Vec<Option<(i128, i128)>> {
        let range = |(part, column): (&Part, &Option<Column>)| {
            let column = column.as_ref().filter(|_| Shape::ranged(part))?;
            let Data::Int(numbers) = &column.data else { return None };
            if !self.shape.flags.is_empty() && !(0..column.rows).all(|i| column.is_valid(i)) {
                return None;
            }
            let there = || (0..column.rows).filter(|i| column.is_valid(*i)).map(|i| numbers[i]);
            Some((there().min()?, there().max()?))
        };
        self.shape.parts.iter().zip(&self.columns).map(range).collect()
    }

    fn size(&self) -> usize {
        let of = |c: &Column| match &c.data {
            Data::Int(numbers) => numbers.len() * 16,
            Data::Fixed { bytes, .. } => bytes.len(),
            Data::Var { offsets, bytes } => offsets.len() * 4 + bytes.len(),
        };
        self.hashes.len() * 12 + self.columns.iter().flatten().map(|c| of(c) + c.rows / 8).sum::<usize>() + 256
    }
}

// ------------------------------------------------------------- the verdict

/// What became of a transaction.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Fate {
    Committed,
    Aborted,
    /// It runs, or has committed and a new snapshot does not see it yet.
    Open,
    /// It ended, and how was forgotten since the look began.
    Forgotten,
}

/// Whether a row holds its key against a writer.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Stand {
    Free,
    Held,
    /// When this transaction has ended.
    Open(TxId),
    /// It was deleted since the look began, and what replaced it may have been
    /// missed; or what it was then cannot be told any more.
    Again,
}

struct Judge<'a> {
    manager: &'a TransactionManager,
    /// What had committed when the look began.
    now: Visibility,
    writer: TxId,
    /// The forgotten horizon before the look began. Whoever a row or a group
    /// met since names below it did commit ([`super::sweep_only`]).
    floor: TxId,
}

impl<'a> Judge<'a> {
    /// Made before anything is looked at.
    fn new(manager: &'a TransactionManager, now: Visibility, writer: TxId) -> Judge<'a> {
        Judge { manager, now, writer, floor: manager.status().forgotten_below() }
    }

    /// Asked when the state's lock is let go of: a sweep may have taken an
    /// aborted transaction's group away since and let the outcome be
    /// forgotten, so it is the recorded one that counts.
    fn fate(&self, tx: TxId) -> Fate {
        if tx == NO_TX {
            return Fate::Aborted;
        }
        if tx == FROZEN_TX || tx < self.floor {
            return Fate::Committed;
        }
        match self.manager.recorded_outcome(tx) {
            Ok(TxOutcome::Aborted) => return Fate::Aborted,
            Ok(_) => {}
            Err(_) => return Fate::Forgotten,
        }
        if self.manager.is_running(tx) || self.manager.is_running(self.manager.top_level(tx)) {
            return Fate::Open;
        }
        // Read after it was found not to run: a commit is recorded before its
        // transaction stops running, so what is still unfinished here was cut
        // off with an earlier process.
        match self.manager.recorded_outcome(tx) {
            Ok(TxOutcome::Committed) => Fate::Committed,
            Ok(_) => Fate::Aborted,
            Err(_) => Fate::Forgotten,
        }
    }

    /// The writer's own, in any of its savepoints.
    fn mine(&self, tx: TxId) -> bool {
        tx == self.writer || self.manager.top_level(tx) == self.manager.top_level(self.writer)
    }

    /// A row `created` added and each of `deleted` deleted.
    fn stand(&self, created: TxId, deleted: impl IntoIterator<Item = TxId>) -> Stand {
        let creator = self.fate(created);
        match creator {
            Fate::Aborted => return Stand::Free,
            Fate::Forgotten => return Stand::Again,
            Fate::Committed | Fate::Open => {}
        }
        let mut open = None;
        for tx in deleted.into_iter().filter(|tx| *tx != NO_TX) {
            if tx == FROZEN_TX {
                return Stand::Free;
            }
            match self.fate(tx) {
                Fate::Aborted => {}
                Fate::Forgotten => return Stand::Again,
                _ if self.mine(tx) => return Stand::Free,
                Fate::Committed if self.now.sees_delete(tx) => return Stand::Free,
                Fate::Committed => return Stand::Again,
                Fate::Open => open = Some(tx),
            }
        }
        match open {
            Some(tx) => Stand::Open(tx),
            None if creator == Fate::Open && !self.mine(created) => Stand::Open(created),
            None => Stand::Held,
        }
    }
}

/// What a look found of the keys wanted.
#[derive(Default)]
struct Seen {
    /// The place of one that is held, and who wrote its row.
    held: Option<(usize, TxId)>,
    open: Option<TxId>,
    again: bool,
}

impl Seen {
    fn note(&mut self, wanted: usize, created: TxId, stand: Stand) {
        match stand {
            Stand::Free => {}
            Stand::Held => _ = self.held.get_or_insert((wanted, created)),
            Stand::Open(tx) => self.open = Some(tx),
            Stand::Again => self.again = true,
        }
    }
}

/// The keys looked for.
struct Wanted<'a> {
    /// Ascending.
    hashes: &'a [u64],
    /// The key at each place.
    key: &'a (dyn Fn(usize) -> Vec<u8> + Send + Sync),
    ranges: Vec<Option<(i128, i128)>>,
}

impl Wanted<'_> {
    fn places(&self, hash: u64, key: &[u8]) -> Option<usize> {
        let from = self.hashes.partition_point(|h| *h < hash);
        (from..self.hashes.len()).take_while(|at| self.hashes[*at] == hash).find(|at| (self.key)(*at) == key)
    }
}

/// Which slots of the row files may hold the keys.
pub(crate) enum Slots {
    All,
    /// These, and every one from the second on.
    Listed(Vec<u64>, u64),
}

/// Looks for the keys among the rows in the row files, but for those `passed`
/// says yes to (by row id).
async fn in_row_files<S: StorageIO>(
    table: &Table<S>,
    shape: &Shape,
    wanted: &Wanted<'_>,
    judge: &Judge<'_>,
    slots: Slots,
    passed: &(dyn Fn(u64) -> bool + Send + Sync),
    seen: &mut Seen,
) -> io::Result<()> {
    const AT_ONCE: u64 = 4096;
    let _reading = table.reading()?;
    let len = table.io_pointers()?.get_len().await / ROW_POINTER_RECORD_LEN as u64;
    if len == 0 {
        return Ok(());
    }
    let (listed, mut from) = match slots {
        Slots::All => (Vec::new(), 0),
        Slots::Listed(listed, from) => (listed, from),
    };
    let own: Vec<SchemaField> = shape.parts.iter().map(|p| p.field.clone()).collect();
    let flags: Vec<Option<SchemaField>> = own.iter().map(|f| nullable::flag_field(&f.name, &table.schema.fields).cloned()).collect();
    let mut read = own.clone();
    read.extend(flags.iter().flatten().cloned());
    let fetch = crate::core::rql::join::fetch_for(&read, &table.schema.fields);
    let io_rows = table.io_rows()?.clone();
    let mut listed = listed.into_iter().filter(|s| *s < from.min(len)).collect::<Vec<_>>().into_iter();
    loop {
        let some = match listed.next() {
            Some(slot) => pointers(table, slot, 1).await?,
            None if from < len => {
                let n = (len - from).min(AT_ONCE);
                let some = pointers(table, from, n as usize).await?;
                from += n;
                some
            }
            None => return Ok(()),
        };
        for p in some {
            if p.deleted || passed(p.row_id()) {
                continue;
            }
            let stand = judge.stand(p.xmin, [p.xmax]);
            if stand == Stand::Free {
                continue;
            }
            let row = p.fetch_row(io_rows.clone(), &fetch).await.map_err(io::Error::from)?;
            let Some(cells) = shape.cells_of(&row, &flags) else { continue };
            let key = shape.key(&cells);
            if let Some(at) = wanted.places(hash_of(&key), &key) {
                seen.note(at, p.xmin, stand);
            }
        }
        if let Some(reason) = crate::core::cancel::tripped() {
            return Err(io::Error::other(reason.eval_error().as_str()));
        }
    }
}

/// The keys of group `g`, read from it: its key columns and no other.
async fn read_keys<S: StorageIO>(table: &Table<S>, shape: &Arc<Shape>, g: &Arc<GroupMeta>) -> io::Result<Arc<Keys>> {
    if let Some(field) = left_out(shape.parts.iter().map(|p| &p.of), [g]) {
        return Err(refuse_left_out(&table.schema.name, field));
    }
    let io = table.io_schema.try_create_new(sidecar_name(&*table.io_schema, SEG_SUFFIX)).await?;
    // `None` for a column the group was written without, which reads NULL.
    let mut stored: Vec<Option<Vec<u8>>> = Vec::with_capacity(shape.parts.len());
    for p in &shape.parts {
        stored.push(match g.fields.iter().position(|o| *o == p.of.write_order) {
            // What it has since the column was added is in memory (`fills`).
            Some(k) if g.tail_chunk(&g.columns[k]).is_some() => g.tail_chunk(&g.columns[k]).map(<[u8]>::to_vec),
            Some(k) => {
                let meta = &g.columns[k];
                let mut bytes = vec![0u8; meta.len as usize];
                io.read_data_into_buffer(&mut (g.seg_offset + u64::from(meta.offset)), &mut bytes).await?;
                Some(bytes)
            }
            None => None,
        });
    }
    let (shape, rows) = (shape.clone(), g.rows);
    let made = tokio::task::spawn_blocking(move || {
        let columns = stored
            .iter()
            .map(|bytes| bytes.as_ref().map(|b| chunk::decode(b).map_err(io::Error::other)).transpose())
            .collect::<io::Result<Vec<_>>>()?;
        Ok::<_, io::Error>(Arc::new(Keys::of(shape, columns, rows)))
    });
    made.await.map_err(io::Error::other)?
}

/// Looks for the keys in the row groups.
async fn in_groups<S: StorageIO>(
    table: &Table<S>,
    shape: &Arc<Shape>,
    wanted: &Wanted<'_>,
    judge: &Judge<'_>,
    seen: &mut Seen,
) -> io::Result<()> {
    let changes = &table.columnar_changes;
    // The groups' bytes stay where they are while this is held.
    let _segment = held(table).await;
    let groups: Vec<(Arc<GroupMeta>, Option<Marks>)> = {
        let mut state = changes.state.lock().await;
        state.load(table).await?;
        changes.keys.forget(state.live().len(), || state.live().iter().map(|g| g.addr).collect());
        state
            .live()
            .iter()
            .filter(|g| g.rows > 0 && shape.may_hold(g, &wanted.ranges))
            .map(|g| (g.clone(), state.marks.get(&g.addr).cloned()))
            .collect()
    };
    for (g, marks) in groups {
        // Nothing of the group stands in the way of anyone.
        if judge.stand(g.created_tx, g.dropped_tx) == Stand::Free {
            continue;
        }
        let of: Of = (g.addr, shape.orders.clone());
        let mut keys = None;
        let filter = match changes.keys.filter(&of) {
            Some(filter) => filter,
            None => {
                let read = read_keys(table, shape, &g).await?;
                let filter = Arc::new(Filter::of(&read.hashes));
                changes.keys.keep(&of, Some(&filter), &read);
                keys = Some(read);
                filter
            }
        };
        let hits: Vec<usize> = (0..wanted.hashes.len()).filter(|at| filter.may_hold(wanted.hashes[*at])).collect();
        if hits.is_empty() {
            continue;
        }
        let keys = match keys.or_else(|| changes.keys.keys(&of)) {
            Some(keys) => keys,
            None => {
                let read = read_keys(table, shape, &g).await?;
                changes.keys.keep(&of, None, &read);
                read
            }
        };
        for at in hits {
            for place in keys.places(wanted.hashes[at], &(wanted.key)(at)) {
                let row = keys.rows[place];
                let marked = marks.iter().flat_map(|m| m.sets()).filter(|(_, rows)| rows.contains(row)).map(|(tx, _)| *tx);
                seen.note(at, g.created_tx, judge.stand(g.created_tx, marked.chain(g.dropped_tx)));
            }
        }
        if seen.held.is_some() {
            return Ok(());
        }
        if let Some(reason) = crate::core::cancel::tripped() {
            return Err(io::Error::other(reason.eval_error().as_str()));
        }
    }
    Ok(())
}

/// How one key, or the keys of a load, stand.
pub(crate) enum Found {
    Free,
    /// The one at this place is held, by a row of this transaction.
    Held(usize, TxId),
    /// Not known before this transaction ends.
    Open(TxId),
}

/// More looks than this are not made: each needs another commit that
/// replaced a row of these very keys since the one before.
const MOST_LOOKS: usize = 1000;

fn unversioned(table: &str) -> io::Error {
    io::Error::other(format!("the keys of \"{table}\" cannot be checked: the table is under no transaction manager"))
}

/// Whether `cells`, a key of `shape` without a NULL (but of one whose NULLs
/// are equal), is held in `table` against `writer`. The caller holds the key's stripe and the table's
/// compaction gate.
pub(crate) async fn find<S: StorageIO>(
    table: &Table<S>,
    shape: &Arc<Shape>,
    cells: &[Vec<u8>],
    writer: TxId,
    passed: &(dyn Fn(u64) -> bool + Send + Sync),
) -> io::Result<Found> {
    let manager = table.transactions().ok_or_else(|| unversioned(&table.schema.name))?;
    let key = shape.key(cells);
    let hashes = [hash_of(&key)];
    let same = |_: usize| key.clone();
    let wanted = Wanted { hashes: &hashes, key: &same, ranges: shape.ranges_of(cells) };
    for _ in 0..MOST_LOOKS {
        // (Before anything is looked at.)
        let judge = Judge::new(&manager, table.visibility_now_for(writer), writer);
        let mut seen = Seen::default();
        in_row_files(table, shape, &wanted, &judge, table.slots_of_key(shape, cells).await, passed, &mut seen).await?;
        if seen.held.is_none() {
            in_groups(table, shape, &wanted, &judge, &mut seen).await?;
        }
        if let Some(found) = verdict(&seen) {
            return Ok(found);
        }
    }
    Err(replaced_for_ever::<S>())
}

fn verdict(seen: &Seen) -> Option<Found> {
    match seen {
        Seen { held: Some((at, by)), .. } => Some(Found::Held(*at, *by)),
        Seen { open: Some(tx), .. } => Some(Found::Open(*tx)),
        Seen { again: true, .. } => None,
        _ => Some(Found::Free),
    }
}

fn replaced_for_ever<S: StorageIO>() -> io::Error {
    io::Error::new(
        io::ErrorKind::WouldBlock,
        format!("a uniqueness check met keys replaced {MOST_LOOKS} times while it ran{}", Table::<S>::CONFLICT_RETRYABLE),
    )
}

/// Which of `groups` may hold the key `cells` of the columns `key`, for a
/// read of the row it names. The caller keeps the groups' bytes where they
/// are. Where there is no room to keep what was read of a group, it is not
/// asked: the query reads the group itself.
pub(crate) async fn may_hold<S: StorageIO>(
    table: &Table<S>,
    key: &[&SchemaField],
    cells: &[Vec<u8>],
    groups: &[Arc<GroupMeta>],
) -> io::Result<Vec<bool>> {
    let shape = Arc::new(Shape::new(key, &table.schema.fields));
    let hash = hash_of(&shape.key(cells));
    let ranges = shape.ranges_of(cells);
    let cache = &table.columnar_changes.keys;
    let mut may = Vec::with_capacity(groups.len());
    for g in groups {
        // (Rows gathered for the query are no group of the table's.)
        if g.addr == u64::MAX || !shape.may_hold(g, &ranges) {
            may.push(g.addr == u64::MAX);
            continue;
        }
        let of: Of = (g.addr, shape.orders.clone());
        let filter = match cache.filter(&of) {
            Some(filter) => filter,
            None if HELD.load(Ordering::Relaxed).saturating_add(g.rows as usize * 2) > most_held() / 4 * 3 => {
                may.push(true);
                continue;
            }
            None => {
                let read = read_keys(table, &shape, g).await?;
                let filter = Arc::new(Filter::of(&read.hashes));
                cache.keep(&of, Some(&filter), &read);
                filter
            }
        };
        may.push(filter.may_hold(hash));
    }
    Ok(may)
}

// ---------------------------------------------------------------- a load

/// [`super::append`] of a table with keys: each group's keys are looked for
/// before it is added, all of them at once, while no other write of the table
/// can add a key. A key another transaction has not settled is waited for
/// with nothing held.
///
/// A load of new keys above every one there (a sequence, a date) reads no
/// group at all. Keys in no order are asked of each group's filter: so many
/// new rows, so many groups whose range they fall in, and a group's keys are
/// read once.
pub(super) async fn append<S: StorageIO>(table: &Table<S>, groups: Vec<Encoded>, tx: TxId) -> io::Result<u64> {
    let shapes = table.key_shapes()?;
    let manager = table.transactions().ok_or_else(|| unversioned(&table.schema.name))?;
    let mut rows = 0;
    for g in groups {
        let mut all: Vec<Arc<Keys>> = Vec::with_capacity(shapes.len());
        for (at, shape) in shapes.iter().enumerate() {
            let columns = shape.columns(&g.bytes, &g.fields, &g.columns)?;
            let (shape, n) = (shape.clone(), g.rows);
            let keys = tokio::task::spawn_blocking(move || Keys::of(shape, columns, n)).await.map_err(io::Error::other)?;
            if let Some(cells) = keys.repeated().and_then(|place| keys.cells(place)) {
                return Err(table.loaded_twice(at, &cells));
            }
            all.push(Arc::new(keys));
        }
        let mut g = Some(g);
        while g.is_some() {
            let open = {
                // In the order every insert takes the two.
                let _gate = table.compaction_gate.read().await;
                let _keys = table.lock_every_key().await;
                match stand_of(table, &manager, &all, tx).await? {
                    (_, Found::Free) => {
                        rows += add_held(table, g.take().into_iter().collect(), tx, false).await?;
                        None
                    }
                    (at, Found::Held(place, _)) => {
                        let cells = all[at].cells(place).unwrap_or_default();
                        return Err(table.loaded_twice(at, &cells));
                    }
                    (_, Found::Open(by)) => Some(by),
                }
            };
            if let Some(by) = open {
                crate::core::rql::conflict_wait::wait_out(&manager, tx, by).await.map_err(io::Error::other)?;
            }
        }
    }
    Ok(rows)
}

/// How the keys of a load stand: which constraint says so.
async fn stand_of<S: StorageIO>(table: &Table<S>, manager: &TransactionManager, all: &[Arc<Keys>], tx: TxId) -> io::Result<(usize, Found)> {
    for (at, keys) in all.iter().enumerate().filter(|(_, keys)| !keys.hashes.is_empty()) {
        let key = |place: usize| keys.key(place);
        let mut found = None;
        for _ in 0..MOST_LOOKS {
            let judge = Judge::new(manager, table.visibility_now_for(tx), tx);
            let wanted = Wanted { hashes: &keys.hashes, key: &key, ranges: keys.ranges() };
            let mut seen = Seen::default();
            in_row_files(table, &keys.shape, &wanted, &judge, Slots::All, &|_| false, &mut seen).await?;
            if seen.held.is_none() {
                in_groups(table, &keys.shape, &wanted, &judge, &mut seen).await?;
            }
            found = verdict(&seen);
            if found.is_some() {
                break;
            }
        }
        match found {
            Some(Found::Free) => {}
            Some(found) => return Ok((at, found)),
            None => return Err(replaced_for_ever::<S>()),
        }
    }
    Ok((0, Found::Free))
}

// ------------------------------------------------- the rows there already

/// How many hashes a look at every row keeps at once: 256 MB. Of a table with
/// more rows it is made several times, each for a part of the keys.
const HASHES_AT_ONCE: usize = 32 << 20;

/// [`HASHES_AT_ONCE`], or what a test asked for of `table`.
fn hashes_at_once(_table: &str) -> usize {
    #[cfg(test)]
    if let Some((_, few, _)) = FEW_AT_ONCE.lock().unwrap().iter().find(|(name, ..)| name == _table) {
        return *few;
    }
    HASHES_AT_ONCE
}

/// Tables of which fewer hashes are kept at once, how many, and in how many
/// parts the last look at every row was made.
#[cfg(test)]
pub(crate) static FEW_AT_ONCE: std::sync::Mutex<Vec<(String, usize, u64)>> = std::sync::Mutex::new(Vec::new());

/// A key of the columns `key` that two rows `visibility` sees have, for a
/// constraint about to be added: its values. A NULL repeats nothing, unless
/// the columns' NULL flags are in `key` too ([`Shape`]).
pub(crate) async fn repeated_there<S: StorageIO>(
    table: &Table<S>,
    key: &[SchemaField],
    visibility: &Visibility,
) -> io::Result<Option<Vec<Vec<u8>>>> {
    let shape = Shape::new(&key.iter().collect::<Vec<_>>(), &table.schema.fields);
    // (The rows come with their flags.)
    let read: Vec<SchemaField> = shape.parts.iter().map(|p| p.field.clone()).collect();
    let flags: Vec<Option<SchemaField>> = read.iter().map(|f| nullable::flag_field(&f.name, &table.schema.fields).cloned()).collect();
    let at_once = hashes_at_once(&table.schema.name);
    let (mut parts, mut part) = (1u64, 0u64);
    while part < parts {
        let mut hashes: Vec<u64> = Vec::new();
        let mut cut = false;
        let mut rows = super::stored::AllRows::new(table, visibility, &read, None).await?;
        while let Some(some) = rows.next().await? {
            for cells in some.iter().filter_map(|row| shape.cells_of(row, &flags)) {
                let hash = hash_of(&shape.key(&cells));
                if hash % parts == part {
                    hashes.push(hash);
                }
            }
            if hashes.len() >= at_once && part == 0 {
                if !twice(&mut hashes).is_empty() {
                    cut = true;
                    break;
                }
                parts *= 2;
                hashes.retain(|h| *h % parts == 0);
            }
        }
        drop(rows);
        let twice: std::collections::HashSet<u64> = twice(&mut hashes).into_iter().collect();
        if !twice.is_empty() {
            // Two keys of one hash, or one key twice.
            let mut met = std::collections::HashSet::new();
            let mut rows = super::stored::AllRows::new(table, visibility, &read, None).await?;
            while let Some(some) = rows.next().await? {
                for cells in some.iter().filter_map(|row| shape.cells_of(row, &flags)) {
                    let one = shape.key(&cells);
                    if twice.contains(&hash_of(&one)) && !met.insert(one) {
                        return Ok(Some(cells));
                    }
                }
            }
        }
        // Two keys of one hash ended the look before its last row: again, with
        // half as many hashes.
        if cut {
            parts *= 2;
            continue;
        }
        part += 1;
    }
    #[cfg(test)]
    if let Some(asked) = FEW_AT_ONCE.lock().unwrap().iter_mut().find(|(name, ..)| *name == table.schema.name) {
        asked.2 = parts;
    }
    Ok(None)
}

/// The hashes that are there twice, a thousand at most: `hashes` sorted.
fn twice(hashes: &mut [u64]) -> Vec<u64> {
    hashes.sort_unstable();
    let mut twice: Vec<u64> = hashes.windows(2).filter(|w| w[0] == w[1]).map(|w| w[0]).take(1000).collect();
    twice.dedup();
    twice
}

#[cfg(test)]
mod tests {
    use super::*;

    fn field(name: &str, db_type: DbType, order: u64) -> SchemaField {
        let mut f = SchemaField::new(name.to_string(), db_type, 0, 0, order, false);
        f.write_order = order;
        f
    }

    #[test]
    fn a_filter_holds_every_key_it_was_made_of() {
        for n in [0u64, 1, 5, 1000, 122_880] {
            let hashes: Vec<u64> = (0..n).map(|i| hash_of(&i.to_le_bytes())).collect();
            let filter = Filter::of(&hashes);
            assert!(hashes.iter().all(|h| filter.may_hold(*h)), "{n}");
            if n >= 1000 {
                let wrong = (n..n + 100_000).filter(|i| filter.may_hold(hash_of(&i.to_le_bytes()))).count();
                assert!(wrong < 500, "{n}: {wrong} of 100000 looked for in vain");
            }
        }
    }

    fn keys(numbers: &[Option<i128>]) -> Keys {
        let f = field("a", DbType::I64, 1);
        let shape = Arc::new(Shape::new(&[&f], std::slice::from_ref(&f)));
        let mut b = crate::core::columnar::chunk::ColumnBuilder::new(class_for(&f), numbers.len());
        for n in numbers {
            b.push(n.map(|n| (n as i64).to_le_bytes()).as_ref().map(|b| b.as_slice())).unwrap();
        }
        Keys::of(shape, vec![Some(b.finish())], numbers.len() as u32)
    }

    #[test]
    fn a_null_repeats_nothing_and_a_number_does() {
        assert_eq!(keys(&[None, Some(1), None, Some(2)]).repeated(), None);
        let twice = keys(&[Some(3), None, Some(1), Some(3)]);
        let cells = twice.repeated().and_then(|at| twice.cells(at)).unwrap();
        assert_eq!(cells, vec![3i64.to_le_bytes().to_vec()]);
        assert_eq!(twice.ranges(), vec![Some((1, 3))]);
        assert_eq!(keys(&[None, None]).ranges(), vec![None]);
    }

    /// With the flag of its column in the key a NULL is a value beside every
    /// other: it repeats a NULL, not the 0 a NULL's cell may hold.
    #[test]
    fn a_null_repeats_a_null_where_nulls_are_equal() {
        let (a, flag) = (field("a", DbType::I64, 1), field("__null_a", DbType::BOOL, 2));
        let shape = Arc::new(Shape::new(&[&a, &flag], &[a.clone(), flag.clone()]));
        let keys = |numbers: &[Option<i64>]| {
            let mut b = crate::core::columnar::chunk::ColumnBuilder::new(class_for(&a), numbers.len());
            for n in numbers {
                b.push(n.map(|n| n.to_le_bytes()).as_ref().map(|b| b.as_slice())).unwrap();
            }
            Keys::of(shape.clone(), vec![Some(b.finish())], numbers.len() as u32)
        };
        assert_eq!(keys(&[None, Some(0), Some(1)]).repeated(), None);
        let twice = keys(&[None, Some(0), None]);
        let null = vec![Vec::new(), vec![1]];
        assert_eq!(twice.repeated().and_then(|at| twice.cells(at)), Some(null.clone()));
        // No range leaves out a group for a NULL.
        assert_eq!(twice.ranges(), vec![None]);
        assert_eq!(shape.ranges_of(&null), vec![None]);
        assert_eq!(keys(&[Some(3), Some(1)]).ranges(), vec![Some((1, 3))]);
        // A group written before the column was added holds NULL in every row.
        let before = Keys::of(shape.clone(), vec![None], 1);
        assert_eq!(before.places(hash_of(&shape.key(&null)), &shape.key(&null)), vec![0]);
    }

    #[test]
    fn what_became_of_the_writers_decides() {
        let manager = Arc::new(TransactionManager::in_memory());
        let settled = |commit: bool| {
            let tx = manager.begin();
            if commit { manager.commit(tx) } else { manager.abort(tx) }
            tx
        };
        let (done, undone) = (settled(true), settled(false));
        let (other, me) = (manager.begin(), manager.begin());
        let judge = Judge::new(&manager, Visibility::for_snapshot(manager.snapshot_now(me), manager.clone()), me);
        let savepoint = manager.begin_savepoint(me);
        for (created, deleted, stand) in [
            (done, vec![], Stand::Held),
            (undone, vec![], Stand::Free),
            (other, vec![], Stand::Open(other)),
            (me, vec![], Stand::Held),
            (savepoint, vec![], Stand::Held),
            (done, vec![done], Stand::Free),
            (done, vec![undone], Stand::Held),
            (done, vec![undone, other], Stand::Open(other)),
            (done, vec![me], Stand::Free),
            (done, vec![savepoint], Stand::Free),
            (done, vec![FROZEN_TX], Stand::Free),
        ] {
            assert_eq!(judge.stand(created, deleted.clone()), stand, "{created} {deleted:?}");
        }
        // Rolled back, a savepoint's delete never was.
        manager.rollback_savepoint(savepoint);
        assert_eq!(judge.stand(done, [savepoint]), Stand::Held);
        // Deleted since the look began: what replaced it may have been missed.
        manager.commit(other);
        assert_eq!(judge.stand(done, [other]), Stand::Again);
    }

    /// A sweep lets an outcome be forgotten while a look is under way: what
    /// was undone does not count as done, by the file, and where there is
    /// none the look is made again.
    #[test]
    fn an_outcome_forgotten_during_a_look_is_not_taken_for_a_commit() {
        use crate::core::mvcc::status::StatusLog;
        let dir = tempfile::tempdir().unwrap();
        let on_file = StatusLog::open_with(dir.path().join("status"), true).unwrap();
        for (log, group, row) in
            [(on_file, Stand::Free, Stand::Held), (StatusLog::in_memory_with(true), Stand::Again, Stand::Again)]
        {
            let manager = Arc::new(TransactionManager::new(log));
            let (done, undone) = (manager.begin(), manager.begin());
            manager.commit(done);
            manager.abort(undone);
            // (The log settles by thousands, below who runs.)
            for _ in 0..9_000 {
                manager.commit(manager.begin());
            }
            let me = manager.begin();
            let look = || Judge::new(&manager, Visibility::for_snapshot(manager.snapshot_now(me), manager.clone()), me);
            let judge = look();
            manager.settle_now();
            manager.status().forget_below(TxId::MAX);
            assert_eq!(manager.outcome(undone), TxOutcome::Committed, "not forgotten, so nothing is shown");
            assert_eq!(judge.stand(undone, []), group, "a group it added");
            assert_eq!(judge.stand(FROZEN_TX, [undone]), row, "a row it deleted");
            // A look begun since meets only ids that a sweep has left.
            assert_eq!(look().stand(done, []), Stand::Held);
        }
    }
}
