//! A column-only table as the row executor reads it: for a statement the
//! columnar engine does not run.
//!
//! The row executor reads rows by their pointers. Here some rows of a row
//! group at a time are laid out in memory as the row files would hold them,
//! with only the columns the scan asked for, and the scan runs over those as
//! it does over a file ([`ConcurrentProcessor`]): the same `WHERE`, the same
//! errors, the same cells. What the scans of all those handfuls find is put
//! together as a partitioned table's is (`rql::row_source`). The rows still in
//! the table's row files are scanned last, where they are.
//!
//! Held at a time: the named columns of one row group, decoded, and
//! [`SLICE_BYTES`] of rows made of them; and what the scan found, as for any
//! table. A group whose numbers all lie outside what the `WHERE` allows is not
//! read ([`may_hold`]).
//!
//! Every function here is called with the table's compaction gate and read
//! ticket held, as its row file's scans are.

use std::collections::HashMap;
use std::io;

use rclite::Arc;

use super::{FromGroup, RowShape, SEG_SUFFIX, SeenGroup, groups_seen, held, left_out, marks, refuse_left_out, refuse_relaid, rows_left};
use crate::core::cancel::{self, StatementCancel};
use crate::core::columnar::chunk::{self, Column, Data};
use crate::core::columnar::group::GroupMeta;
use crate::core::columnar::types::{Class, to_int};
use crate::core::db_type::DbType;
use crate::core::filter::sarg::{self, MaskExpr, SargPredicate};
use crate::core::filter::zonemap::SargOp;
use crate::core::mvcc::Visibility;
use crate::core::mvcc::transaction::{FROZEN_TX, NO_TX};
use crate::core::processor::column_scan::{CellLayout, ColumnChunk};
use crate::core::processor::concurrent_processor::ConcurrentProcessor;
use crate::core::row::row::{self, Row, RowFetch};
use crate::core::row::row_pointer::{ROW_POINTER_RECORD_LEN, RowPointer, RowPointerIterator, WIDE_NUMERIC_ESCAPE};
use crate::core::row::schema::SchemaField;
use crate::core::row::table::Table;
use crate::core::rql::{collation, nullable, wide_numeric};
use crate::core::storage_providers::backend::DbStorageProvider;
use crate::core::storage_providers::memory::MemoryStorageProvider;
use crate::core::storage_providers::traits::StorageIO;
use crate::core::torn_tail::sidecar_name;

/// Rows are made of a group until they take this many bytes; one row larger
/// than that is made alone.
const SLICE_BYTES: usize = 16 << 20;

fn stopped(e: crate::core::row::error::EvalError) -> io::Error {
    io::Error::other(e.as_str())
}

/// What a scan holds now, on its statement's account.
struct Account {
    signal: Option<std::sync::Arc<StatementCancel>>,
    bytes: u64,
}

impl Account {
    fn new() -> Account {
        Account { signal: cancel::current(), bytes: 0 }
    }

    /// `bytes` are held from now on, in place of what was before.
    fn now(&mut self, bytes: u64) -> io::Result<()> {
        if let Some(signal) = &self.signal {
            match bytes.checked_sub(self.bytes) {
                Some(more) => signal.charge(more),
                None => signal.give_back(self.bytes - bytes),
            }
            self.bytes = bytes;
            if let Some(why) = signal.tripped() {
                return Err(stopped(why.eval_error()));
            }
        }
        Ok(())
    }

    fn charged(&self) -> u64 {
        self.signal.as_ref().map_or(0, |s| s.charged())
    }

    /// The scan of one handful of rows has ended, begun with `before`
    /// charged: its workers let go of what they held. `kept` is what the
    /// handfuls found so far.
    fn after(&mut self, before: u64, kept: u64) -> io::Result<()> {
        if let Some(signal) = &self.signal {
            signal.give_back(signal.charged().saturating_sub(before));
        }
        self.now(kept)
    }
}

/// An [`Account`] of what goes when it is dropped.
struct Passing(Account);

impl Drop for Passing {
    fn drop(&mut self) {
        let _ = self.0.now(0);
    }
}

/// Some rows of a row group, as a table's row and pointer files.
struct Slice {
    rows: Arc<DbStorageProvider>,
    pointers: Arc<DbStorageProvider>,
}

impl Slice {
    async fn iterator(&self) -> io::Result<RowPointerIterator<DbStorageProvider>> {
        RowPointerIterator::new_deferred(self.pointers.clone()).await.map_err(io::Error::from)
    }
}

/// The group whose rows are given now.
struct Open {
    columns: Vec<Option<Column>>,
    gone: super::Gone,
    rows: usize,
    at: usize,
}

/// The rows of the row groups a snapshot sees, some at a time.
struct Slices<S: StorageIO> {
    table: String,
    layout: Layout,
    groups: std::vec::IntoIter<SeenGroup>,
    file: S,
    open: Option<Open>,
    /// The open group's columns, and the rows given last.
    columns: Passing,
    given: Passing,
    /// Keeps the groups' bytes where they are.
    _segment: tokio::sync::OwnedRwLockReadGuard<()>,
}

/// Where the columns a scan reads lie in a row.
struct Layout {
    /// Of `all` only the fields that are read.
    shape: RowShape,
    /// Where each of those starts in a row and what it is stored as, and how
    /// long a row is before its strings.
    places: Vec<(usize, DbType)>,
    width: usize,
    /// The live columns those are made of.
    read: Vec<bool>,
    /// The scan reads cells as they lie, a NUMERIC past 38 digits not among
    /// them (`CellLayout::of`).
    cells: bool,
}

impl Layout {
    /// Of the columns `wanted`, each a schema id and its place in a row.
    fn new(table: &str, fields: &[SchemaField], wanted: &HashMap<u64, u32>, cells: bool) -> io::Result<Layout> {
        let mut shape = RowShape::of(fields);
        shape.all.retain(|(f, _)| wanted.contains_key(&f.write_order));
        let mut read = vec![false; shape.live.len()];
        let mut places = Vec::with_capacity(shape.all.len());
        let mut width = 1;
        for (f, from) in &shape.all {
            match from {
                FromGroup::Column(at) | FromGroup::IsNull(at) | FromGroup::Key(at, _) => read[*at] = true,
                FromGroup::Nothing if f.is_deleted => {}
                // (One the engine keeps beside a column: no group has it.)
                FromGroup::Nothing => {
                    return Err(io::Error::new(
                        io::ErrorKind::Unsupported,
                        format!("0A000: reading \"{}\" is not supported on column-only table \"{table}\"", f.name),
                    ));
                }
            }
            let offset = wanted[&f.write_order] as usize;
            width = width.max(offset + f.size as usize);
            places.push((offset, f.db_type.physical()));
        }
        Ok(Layout { shape, places, width, read, cells })
    }

    /// Appends row `i` of the group `columns` are of to `out`, as
    /// `RowPointer::encode_row` lays a row out: every fixed value at its
    /// place, a string's place and length there and its bytes behind.
    fn write(&self, columns: &[Option<Column>], i: usize, out: &mut Vec<u8>) -> io::Result<()> {
        let start = out.len();
        out.resize(start + self.width, 0);
        for ((field, from), (offset, physical)) in self.shape.all.iter().zip(&self.places) {
            let slot = start + offset;
            let (at, strength) = match from {
                FromGroup::Column(at) => (*at, None),
                FromGroup::Key(at, strength) => (*at, Some(*strength)),
                FromGroup::IsNull(at) => {
                    let flag = nullable::flag_bytes(columns[*at].as_ref().is_none_or(|c| !c.is_valid(i)));
                    out[slot..slot + flag.len()].copy_from_slice(&flag);
                    continue;
                }
                FromGroup::Nothing => continue,
            };
            // A NULL is all zeros, and an empty string.
            let Some(column) = columns[at].as_ref().filter(|c| c.is_valid(i)) else { continue };
            if let (Data::Int(v), Class::Int { width, big_endian, .. }, None) = (&column.data, self.shape.live[at].1, strength) {
                let cell = &mut out[slot..slot + width as usize];
                cell.copy_from_slice(&v[i].to_le_bytes()[..width as usize]);
                if big_endian {
                    cell.reverse();
                }
                continue;
            }
            let key;
            let bytes = match strength {
                None => column.bytes(i),
                Some(strength) => {
                    key = collation::key_bytes(column.bytes(i), strength);
                    key.as_slice()
                }
            };
            let wide = *physical == DbType::DECIMAL && wide_numeric::is_wide_cell(bytes);
            if *physical != DbType::STRING && !wide {
                if bytes.len() != field.size as usize {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        format!("{}: {} bytes in a row group for a {}-byte column", field.name, bytes.len(), field.size),
                    ));
                }
                out[slot..slot + bytes.len()].copy_from_slice(bytes);
                continue;
            }
            if wide {
                // From now on a scan looks for it behind the row.
                wide_numeric::STORED.store(true, std::sync::atomic::Ordering::Relaxed);
                if self.cells {
                    return Err(io::Error::other(format!(
                        "40001: a NUMERIC of more than 38 digits was met in column \"{}\"; run the statement again",
                        field.name
                    )));
                }
                out[slot + field.size as usize - 1] = WIDE_NUMERIC_ESCAPE;
            }
            let behind = (out.len() - start) as u64;
            out[slot..slot + 8].copy_from_slice(&behind.to_le_bytes());
            out[slot + 8..slot + 12].copy_from_slice(&(bytes.len() as u32).to_le_bytes());
            out.extend_from_slice(bytes);
        }
        Ok(())
    }

    /// The next rows of `open`; `None` when all that were left are gone.
    fn slice(&self, table: &str, open: &mut Open) -> io::Result<Option<Slice>> {
        let mut rows: Vec<u8> = Vec::new();
        let mut pointers: Vec<u8> = Vec::new();
        let mut pointer = RowPointer::from_slice(&[0; ROW_POINTER_RECORD_LEN]);
        pointer.xmin = FROZEN_TX;
        pointer.xmax = NO_TX;
        while open.at < open.rows && rows.len() < SLICE_BYTES {
            let i = open.at;
            open.at += 1;
            if open.gone.as_ref().is_some_and(|bits| marks::bit(bits, i)) {
                continue;
            }
            let start = rows.len();
            self.write(&open.columns, i, &mut rows)?;
            pointer.id = i as _;
            pointer.position = start as u64;
            pointer.length = (rows.len() - start) as _;
            pointers.extend_from_slice(pointer.into_memory_block().into_slice());
        }
        if pointers.is_empty() {
            return Ok(None);
        }
        let file = |bytes| Arc::new(DbStorageProvider::Memory(MemoryStorageProvider::holding(table, bytes)));
        Ok(Some(Slice { rows: file(rows), pointers: file(pointers) }))
    }
}

/// The columns a scan reads: those `fetches` and `layout` name, and the ones
/// it sorts by, with their NULL flags.
fn wanted(fields: &smallvec::SmallVec<[SchemaField; 20]>, fetches: &[&RowFetch], layout: Option<&CellLayout>, order_by: Option<&str>) -> HashMap<u64, u32> {
    let mut wanted: HashMap<u64, u32> = HashMap::new();
    for c in fetches.iter().flat_map(|f| &f.columns_fetching_data) {
        wanted.insert(c.schema_id, c.column_offset);
    }
    for c in layout.iter().flat_map(|l| &l.columns) {
        wanted.insert(c.schema_id, c.offset);
    }
    let mut keys: Vec<SchemaField> = Vec::new();
    for (name, _) in order_by.map(crate::core::rql::order_by::parse_spec).unwrap_or_default() {
        keys.extend(fields.iter().find(|f| !f.is_deleted && f.name.eq_ignore_ascii_case(&name)).cloned());
        keys.extend(nullable::flag_field(&name, fields).cloned());
    }
    for c in &crate::core::rql::join::fetch_for(&keys, fields).columns_fetching_data {
        wanted.insert(c.schema_id, c.column_offset);
    }
    wanted
}

/// What a condition may name of a group: a whole number's column, or whether
/// a column is NULL.
#[derive(Clone, Copy)]
enum Range {
    Of { column: u64, class: Class },
    Null { column: u64 },
}

/// Whether a row of `g` can be one `expr` is true for, by what the group
/// tells of its columns. Only ever `true` too often.
fn may_hold(expr: &MaskExpr, g: &GroupMeta, ranges: &HashMap<u32, Range>) -> bool {
    match expr {
        MaskExpr::All => true,
        MaskExpr::And(all) => all.iter().all(|e| may_hold(e, g, ranges)),
        MaskExpr::Or(any) => any.iter().any(|e| may_hold(e, g, ranges)),
        MaskExpr::Pred(p) => may_match(p, g, ranges),
    }
}

fn may_match(p: &SargPredicate, g: &GroupMeta, ranges: &HashMap<u32, Range>) -> bool {
    let Some(range) = ranges.get(&p.write_order) else { return true };
    let stats = |column: u64| g.fields.iter().position(|o| *o == column).map(|k| &g.columns[k].stats);
    // (A NULL's cell is zeros, and its flag says so: a condition may ask the
    // cell alone.)
    let (class, low, high) = match *range {
        Range::Of { column, class } => match stats(column) {
            // The group was written before the column was added.
            None => (class, 0, 0),
            Some(s) => match s.int_range {
                Some((low, high)) if s.nulls == 0 => (class, low, high),
                Some((low, high)) => (class, low.min(0), high.max(0)),
                None if s.nulls == g.rows => (class, 0, 0),
                None => return true,
            },
        },
        Range::Null { column } => {
            let nulls = stats(column).map_or(g.rows, |s| s.nulls);
            let class = Class::Int { width: 1, signed: false, big_endian: false };
            (class, i128::from(nulls == g.rows), i128::from(nulls > 0))
        }
    };
    let Class::Int { width, signed, big_endian } = class else { return true };
    if p.value.len() != width as usize {
        return true;
    }
    let v = to_int(&p.value, width, signed, big_endian);
    match p.op {
        SargOp::Eq => low <= v && v <= high,
        SargOp::Gt => high > v,
        SargOp::Ge => high >= v,
        SargOp::Lt => low < v,
        SargOp::Le => low <= v,
    }
}

/// Leaves of `groups` those that may hold a row `clause` is true for.
fn prune(clause: &str, fields: &smallvec::SmallVec<[SchemaField; 20]>, groups: &mut Vec<SeenGroup>) {
    groups.retain(|(g, gone)| rows_left(g, gone) > 0);
    if groups.is_empty() || clause.trim().is_empty() {
        return;
    }
    // (One that cannot be read: the scan says so.)
    let Ok((false, tokens)) = ConcurrentProcessor::prepare_query(clause, &Arc::new(fields.clone())) else { return };
    if sarg::clause_tokens_are_constant_false(clause, &tokens) {
        groups.clear();
        return;
    }
    let shape = RowShape::of(fields);
    let mut ranges: HashMap<u32, Range> = HashMap::new();
    for (f, from) in &shape.all {
        let range = match from {
            FromGroup::Column(at) if matches!(shape.live[*at].1, Class::Int { .. }) => {
                Range::Of { column: f.write_order, class: shape.live[*at].1 }
            }
            FromGroup::IsNull(at) => Range::Null { column: shape.live[*at].0.write_order },
            _ => continue,
        };
        ranges.insert(f.write_order as u32, range);
    }
    let scales = crate::core::value_codec::decimal_scales(fields);
    if let Some(program) = sarg::extract_gated(&tokens, &|column| ranges.contains_key(&column), &scales) {
        groups.retain(|(g, _)| may_hold(&program.root, g, &ranges));
    }
}

impl<S: StorageIO> Slices<S> {
    async fn new(
        table: &Table<S>,
        visibility: &Visibility,
        clause: &str,
        fetches: &[&RowFetch],
        cells: Option<&CellLayout>,
        order_by: Option<&str>,
    ) -> io::Result<Slices<S>> {
        let segment = held(table).await;
        refuse_relaid(table, visibility)?;
        let mut groups = groups_seen(table, visibility).await?;
        let fields = &table.schema.fields;
        let layout = Layout::new(&table.schema.name, fields, &wanted(fields, fetches, cells, order_by), cells.is_some())?;
        let read = layout.shape.live.iter().zip(&layout.read).filter(|(_, read)| **read).map(|((f, _), _)| f);
        if let Some(field) = left_out(read, groups.iter().map(|(g, _)| g)) {
            return Err(refuse_left_out(&table.schema.name, field));
        }
        prune(clause, fields, &mut groups);
        #[cfg(test)]
        for_tests::note(&table.schema.name, groups.len());
        Ok(Slices {
            table: table.schema.name.clone(),
            layout,
            groups: groups.into_iter(),
            file: table.io_schema.try_create_new(sidecar_name(&*table.io_schema, SEG_SUFFIX)).await?,
            open: None,
            columns: Passing(Account::new()),
            given: Passing(Account::new()),
            _segment: segment,
        })
    }

    /// The next rows; `None` when all were given.
    async fn next(&mut self) -> io::Result<Option<Slice>> {
        self.given.0.now(0)?;
        loop {
            cancel::step().await.map_err(stopped)?;
            if let Some(open) = &mut self.open {
                let slice = self.layout.slice(&self.table, open)?;
                if open.at >= open.rows {
                    self.open = None;
                    self.columns.0.now(0)?;
                }
                if let Some(slice) = slice {
                    self.given.0.now(slice.rows.get_len().await + slice.pointers.get_len().await)?;
                    return Ok(Some(slice));
                }
                continue;
            }
            let Some((g, gone)) = self.groups.next() else { return Ok(None) };
            let mut columns = Vec::with_capacity(self.layout.read.len());
            let mut bytes = 0;
            for ((f, _), read) in self.layout.shape.live.iter().zip(&self.layout.read) {
                // A column the group was written without reads NULL, or what
                // the group's `tail` has for it.
                let Some(k) = g.fields.iter().position(|o| *o == f.write_order).filter(|_| *read) else {
                    columns.push(None);
                    continue;
                };
                let meta = &g.columns[k];
                let added = g.tail_chunk(meta);
                if added.is_none() && u64::from(meta.offset) + u64::from(meta.len) > g.seg_len {
                    return Err(io::Error::new(io::ErrorKind::InvalidData, format!("{}: a chunk lies outside its row group", self.table)));
                }
                let column = match added {
                    Some(chunk) => chunk::decode(chunk),
                    None => {
                        let mut stored = vec![0u8; meta.len as usize];
                        self.file.read_data_into_buffer(&mut (g.seg_offset + u64::from(meta.offset)), &mut stored).await?;
                        chunk::decode(&stored)
                    }
                };
                let column = column.map_err(io::Error::other)?;
                bytes += match &column.data {
                    Data::Int(v) => std::mem::size_of_val(v.as_slice()),
                    Data::Fixed { bytes, .. } => bytes.len(),
                    Data::Var { offsets, bytes } => bytes.len() + std::mem::size_of_val(offsets.as_slice()),
                } as u64;
                columns.push(Some(column));
                self.columns.0.now(bytes)?;
            }
            self.open = Some(Open { columns, gone, rows: g.rows as usize, at: 0 });
        }
    }
}

/// The rows still in the row files, for a scan of them.
async fn waiting<S: StorageIO>(table: &Table<S>) -> io::Result<RowPointerIterator<S>> {
    RowPointerIterator::new_deferred(table.io_pointers()?.clone()).await.map_err(io::Error::from)
}

/// [`Table::count_rows_with_visibility`] of a column-only table.
pub(crate) async fn count<S: StorageIO>(
    table: &Table<S>,
    clause: &str,
    fields: &Vec<SchemaField>,
    query: &RowFetch,
    visibility: &Visibility,
) -> io::Result<u64> {
    let name = &table.schema.name;
    let mut found = 0;
    let mut slices = Slices::new(table, visibility, clause, &[query], None, None).await?;
    if clause.trim().is_empty() {
        found = slices.groups.as_slice().iter().map(|(g, gone)| rows_left(g, gone)).sum();
    } else {
        while let Some(slice) = slices.next().await? {
            let mut iterator = slice.iterator().await?;
            found += ConcurrentProcessor
                .process_count(name, clause, query.clone(), fields, slice.rows.clone(), &mut iterator, None, Visibility::All)
                .await?;
        }
    }
    let mut iterator = waiting(table).await?;
    let rows = table.io_rows()?.clone();
    Ok(found
        + ConcurrentProcessor
            .process_count(name, clause, query.clone(), fields, rows, &mut iterator, None, visibility.clone())
            .await?)
}

/// [`Table::query_row_with_visibility`] of a column-only table.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn rows<S: StorageIO>(
    table: &Table<S>,
    clause: &str,
    fields: &[SchemaField],
    query: RowFetch,
    requested: RowFetch,
    limit: Option<u64>,
    order_by: Option<String>,
    visibility: &Visibility,
) -> io::Result<Vec<Row>> {
    let name = &table.schema.name;
    let mut slices = Slices::new(table, visibility, clause, &[&query, &requested], None, order_by.as_deref()).await?;
    let mut out: Vec<Row> = Vec::new();
    let mut account = Account::new();
    let enough = |out: &Vec<Row>| order_by.is_none() && limit.is_some_and(|k| out.len() as u64 >= k);
    while !enough(&out)
        && let Some(slice) = slices.next().await?
    {
        let before = account.charged();
        let mut iterator = slice.iterator().await?;
        let mut some = ConcurrentProcessor
            .process(
                name,
                clause,
                query.clone(),
                requested.clone(),
                fields,
                slice.rows.clone(),
                &mut iterator,
                limit,
                order_by.clone(),
                None,
                Visibility::All,
            )
            .await?;
        // Where a row lay in memory is no place to find it by.
        some.iter_mut().for_each(|r| r.position = u64::MAX);
        out.append(&mut some);
        if limit.is_some_and(|k| out.len() as u64 > k.saturating_mul(2)) {
            ConcurrentProcessor::sort_rows_for_merge(&mut out, fields, &order_by, limit);
        }
        account.after(before, out.last().map_or(0, |r| r.approx_bytes() * out.len()) as u64)?;
    }
    if out.is_empty() || !enough(&out) {
        let mut iterator = waiting(table).await?;
        let rows = table.io_rows()?.clone();
        let mut some = ConcurrentProcessor
            .process(name, clause, query, requested, fields, rows, &mut iterator, limit, order_by.clone(), None, visibility.clone())
            .await?;
        if out.is_empty() {
            return Ok(some);
        }
        out.append(&mut some);
    }
    ConcurrentProcessor::sort_rows_for_merge(&mut out, fields, &order_by, limit);
    Ok(out)
}

/// `Table::query_row_bytes_unshaped` of a column-only table: the rows
/// serialized, and whether they may hold more than the requested columns.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn bytes<S: StorageIO>(
    table: &Table<S>,
    clause: &str,
    fields: &[SchemaField],
    query: RowFetch,
    requested: RowFetch,
    limit: Option<u64>,
    order_by: Option<String>,
    visibility: &Visibility,
) -> io::Result<(Vec<u8>, bool)> {
    if order_by.is_some() {
        let rows = rows(table, clause, fields, query, requested, limit, order_by, visibility).await?;
        return Ok((row::rows_into_vec(rows), true));
    }
    let name = &table.schema.name;
    let mut slices = Slices::new(table, visibility, clause, &[&query, &requested], None, None).await?;
    let mut out: Vec<u8> = Vec::new();
    let mut found = 0u64;
    let mut more = false;
    let mut account = Account::new();
    while limit.is_none_or(|k| found < k)
        && let Some(slice) = slices.next().await?
    {
        let before = account.charged();
        let mut iterator = slice.iterator().await?;
        let (some, over) = ConcurrentProcessor
            .process_into_bytes(
                name,
                clause,
                query.clone(),
                requested.clone(),
                fields,
                slice.rows.clone(),
                &mut iterator,
                limit,
                None,
                None,
                Visibility::All,
            )
            .await?;
        more |= over;
        if limit.is_some() {
            found += row::count_serialized_rows(&some);
        }
        if out.is_empty() {
            out = some;
        } else {
            out.extend_from_slice(&some);
        }
        account.after(before, out.capacity() as u64)?;
        // A row failed: no row after it is wanted.
        if crate::core::row::late_error::scans() && crate::core::row::late_error::met() {
            // Nor the error, where the limit is reached before that row.
            if let Some(k) = limit.filter(|k| found >= *k) {
                let rest = row::skip_serialized_rows(&out, k)?.len();
                out.truncate(out.len() - rest);
                crate::core::row::late_error::forget();
            }
            return Ok((out, more));
        }
    }
    if out.is_empty() || limit.is_none_or(|k| found < k) {
        let mut iterator = waiting(table).await?;
        let rows = table.io_rows()?.clone();
        let (some, over) = ConcurrentProcessor
            .process_into_bytes(name, clause, query, requested, fields, rows, &mut iterator, limit, None, None, visibility.clone())
            .await?;
        more |= over;
        if out.is_empty() {
            return Ok((some, more));
        }
        out.extend_from_slice(&some);
    }
    if let Some(k) = limit {
        let rest = row::skip_serialized_rows(&out, k)?.len();
        out.truncate(out.len() - rest);
    }
    Ok((out, more))
}

/// `Table::query_columns` of a column-only table.
pub(crate) async fn cells<S: StorageIO>(
    table: &Table<S>,
    clause: &str,
    fields: &[SchemaField],
    query: RowFetch,
    layout: std::sync::Arc<CellLayout>,
    visibility: &Visibility,
) -> io::Result<Vec<ColumnChunk>> {
    let name = &table.schema.name;
    let mut slices = Slices::new(table, visibility, clause, &[&query], Some(&layout), None).await?;
    let mut out: Vec<ColumnChunk> = Vec::new();
    let mut held = 0;
    let mut account = Account::new();
    while let Some(slice) = slices.next().await? {
        let before = account.charged();
        let mut iterator = slice.iterator().await?;
        let some = ConcurrentProcessor
            .process_columns(name, clause, query.clone(), layout.clone(), fields, slice.rows.clone(), &mut iterator, None, Visibility::All)
            .await?;
        for c in &some {
            held += c.cols.iter().map(|v| v.capacity()).sum::<usize>() as u64;
            held += c.ends.iter().map(|v| v.capacity() * std::mem::size_of::<usize>()).sum::<usize>() as u64;
        }
        out.extend(some);
        account.after(before, held)?;
    }
    let mut iterator = waiting(table).await?;
    let rows = table.io_rows()?.clone();
    out.extend(
        ConcurrentProcessor
            .process_columns(name, clause, query, layout, fields, rows, &mut iterator, None, visibility.clone())
            .await?,
    );
    Ok(out)
}

/// What tests ask of the scans of a table, and set for it.
#[cfg(test)]
pub(crate) mod for_tests {
    use std::collections::HashMap;
    use std::sync::{LazyLock, Mutex};

    static READ: LazyLock<Mutex<HashMap<String, Vec<usize>>>> = LazyLock::new(Default::default);
    static LOOSE: LazyLock<Mutex<HashMap<String, u64>>> = LazyLock::new(Default::default);

    /// A scan of `table` is to read `groups` row groups.
    pub(crate) fn note(table: &str, groups: usize) {
        READ.lock().unwrap().entry(table.to_string()).or_default().push(groups);
    }

    /// How many groups each scan of `table` had to read since this was asked.
    pub(crate) fn scans_of(table: &str) -> Vec<usize> {
        READ.lock().unwrap().remove(table).unwrap_or_default()
    }

    /// The columnar engine is to read `most` waiting rows of `table` at most.
    pub(crate) fn set_loose_most(table: &str, most: u64) {
        LOOSE.lock().unwrap().insert(table.to_string(), most);
    }

    pub(crate) fn loose_most(table: &str) -> Option<u64> {
        LOOSE.lock().unwrap().get(table).copied()
    }
}
