//! The rows a column-only table holds, looked at one by one, in its row
//! groups and in its row files, for an `ALTER TABLE` that promises something
//! of all of them (`SET NOT NULL`, `ADD CHECK`), and for a foreign key, which
//! asks whether any of them holds a value.
//!
//! Not a query: the engine declines some conditions, the copy the row
//! executor would then read has a limit, and what a write is judged by is
//! neither. A promise is made over the rows as the next write will be judged,
//! or not at all.

use std::io;

use super::{class_for, group, groups_seen, held, left_out, marks, pointers, read_group, refuse_left_out, refuse_relaid};
use crate::core::columnar::chunk::{Column, cell_bytes};
use crate::core::columnar::types::Class;
use crate::core::db_type::DbType;
use crate::core::mvcc::Visibility;
use crate::core::row::row::{self, Row};
use crate::core::row::row_pointer::{ROW_POINTER_RECORD_LEN, RowPointer};
use crate::core::row::schema::SchemaField;
use crate::core::row::table::Table;
use crate::core::rql::collation::{self, Strength};
use crate::core::rql::nullable;
use crate::core::storage_providers::traits::StorageIO;
use crate::memory_pool::{MEMORY_POOL, MemoryBlock};

/// How many rows are handed over at once, and pointers read at once.
const ROWS_AT_ONCE: usize = 1024;
const SLOTS_AT_ONCE: u64 = 16 << 10;

/// Whether a row that `visibility` sees is still in `table`'s row files.
pub async fn any_waiting<S: StorageIO>(table: &Table<S>, visibility: &Visibility) -> io::Result<bool> {
    // As `store::view`: nothing moves a row while it is looked at.
    let _gate = table.compaction_gate.read().await;
    let _reading = table.reading()?;
    let slots = table.io_pointers()?.get_len().await / ROW_POINTER_RECORD_LEN as u64;
    let mut at = 0;
    while at < slots {
        let n = (slots - at).min(SLOTS_AT_ONCE);
        if pointers(table, at, n as usize).await?.iter().any(|p| visibility.visible(p.deleted, p.xmin, p.xmax)) {
            return Ok(true);
        }
        at += n;
    }
    Ok(false)
}

/// Whether a row of `table` that `visibility` sees is NULL in `field`. A
/// group tells it by its count of NULLs, and one written before the column
/// was added has nothing else in it.
pub async fn holds_null<S: StorageIO>(table: &Table<S>, visibility: &Visibility, field: &SchemaField) -> io::Result<bool> {
    let Some(flag) = nullable::flag_field(&field.name, &table.schema.fields).cloned() else {
        return Ok(false);
    };
    let _gate = table.compaction_gate.read().await;
    let _reading = table.reading()?;
    let _segment = held(table).await;
    refuse_relaid(table, visibility)?;
    let groups = groups_seen(table, visibility).await?;
    if let Some(field) = left_out([field], groups.iter().map(|(g, _)| g)) {
        return Err(refuse_left_out(&table.schema.name, field));
    }
    for (g, gone) in groups.iter().filter(|(g, gone)| super::rows_left(g, gone) > 0) {
        match g.fields.iter().position(|o| *o == field.write_order).and_then(|k| g.columns.get(k)) {
            Some(chunk) if chunk.stats.nulls == 0 => {}
            // The count is of rows deleted since too: those left are looked
            // at one by one.
            Some(chunk) if gone.is_some() => {
                let gone = gone.as_deref().expect("looked at above");
                let column = group::decode_column(&read_group(&table.io_schema, g).await?, chunk).map_err(io::Error::other)?;
                if (0..column.rows).any(|i| !marks::bit(gone, i) && !column.is_valid(i)) {
                    return Ok(true);
                }
            }
            _ => return Ok(true),
        }
    }
    /// Whether one of these rows, of the flag alone, has it set.
    fn flagged(rows: &[Row]) -> Result<bool, String> {
        Ok(rows.iter().any(|r| r.columns.first().is_some_and(|c| nullable::flag_is_set(c.data.into_slice()))))
    }
    let mut look = flagged;
    waiting_rows(table, visibility, &[flag], &mut look).await
}

/// Hands `look` every row of `table` that `visibility` sees, some at a time,
/// with the values of `fields` and their NULL flags, laid out as a write's
/// row is for its checks. Until it answers `true`: whether it did.
pub async fn each_row<S: StorageIO, F>(table: &Table<S>, visibility: &Visibility, fields: &[SchemaField], mut look: F) -> io::Result<bool>
where
    F: FnMut(&[Row]) -> Result<bool, String> + Send,
{
    let mut rows = AllRows::new(table, visibility, fields, None).await?;
    while let Some(some) = rows.next().await? {
        if look(&some).map_err(io::Error::other)? {
            return Ok(true);
        }
    }
    Ok(false)
}

/// The rows [`each_row`] hands over, for one who waits for something else
/// between two handfuls of them. Nothing moves a row while this is held.
pub struct AllRows<'t, S: StorageIO> {
    table: &'t Table<S>,
    visibility: &'t Visibility,
    fields: Vec<SchemaField>,
    flags: Vec<Option<SchemaField>>,
    lies: Vec<Lies>,
    groups: std::vec::IntoIter<super::SeenGroup>,
    open: Option<Opened>,
    waiting: Waits,
    _gate: tokio::sync::RwLockReadGuard<'t, ()>,
    _reading: crate::core::vacuum::ReadTicket,
    _segment: tokio::sync::OwnedRwLockReadGuard<()>,
}

/// Where a field's value lies in a group.
struct Lies {
    /// The write order of the column it is of, and what that is stored as.
    of: u64,
    class: Class,
    /// The collation the field is that column's key by, if it is one: made
    /// from the column, since a group does not hold it.
    key: Option<Strength>,
}

/// The group whose rows are handed over now.
struct Opened {
    columns: Vec<Option<Column>>,
    gone: super::Gone,
    rows: usize,
    at: usize,
}

impl<'t, S: StorageIO> AllRows<'t, S> {
    /// `within` leaves out the groups whose numbers in the first field all
    /// lie outside it, by their statistics.
    pub async fn new(
        table: &'t Table<S>,
        visibility: &'t Visibility,
        fields: &[SchemaField],
        within: Option<(i128, i128)>,
    ) -> io::Result<AllRows<'t, S>> {
        let gate = table.compaction_gate.read().await;
        let reading = table.reading()?;
        let segment = held(table).await;
        refuse_relaid(table, visibility)?;
        let mut groups = groups_seen(table, visibility).await?;
        // A key of a collation is made from its column, which a group has.
        let live = |name: &str| table.schema.fields.iter().find(|f| !f.is_deleted && f.name.eq_ignore_ascii_case(name));
        let of: Vec<(&SchemaField, Option<Strength>)> = fields
            .iter()
            .map(|f| match collation::companion_of(&f.name).and_then(|(base, by)| live(base).map(|b| (b, by))) {
                Some((base, by)) => (base, Some(by)),
                None => (f, None),
            })
            .collect();
        if let Some(field) = left_out(of.iter().map(|(f, _)| *f), groups.iter().map(|(g, _)| g)) {
            return Err(refuse_left_out(&table.schema.name, field));
        }
        let lies: Vec<Lies> = of.iter().map(|(f, by)| Lies { of: f.write_order, class: class_for(f), key: *by }).collect();
        if let (Some((lo, hi)), Some(Lies { of: first, key: None, .. })) = (within, lies.first()) {
            groups.retain(|(g, _)| match g.fields.iter().position(|o| o == first).and_then(|k| g.columns[k].stats.int_range) {
                Some((low, high)) => low <= hi && lo <= high,
                None => true,
            });
        }
        let flags: Vec<Option<SchemaField>> =
            fields.iter().map(|f| nullable::flag_field(&f.name, &table.schema.fields).cloned()).collect();
        let mut wanted: Vec<SchemaField> = fields.to_vec();
        wanted.extend(flags.iter().flatten().cloned());
        let waiting = Waits::new(table, &wanted).await?;
        Ok(AllRows {
            table,
            visibility,
            fields: fields.to_vec(),
            flags,
            lies,
            groups: groups.into_iter(),
            open: None,
            waiting,
            _gate: gate,
            _reading: reading,
            _segment: segment,
        })
    }

    /// Leaves out the groups that hold none of `keys`, each a value for each
    /// of the fields, by the filters a uniqueness check makes of them
    /// ([`super::keys::may_hold`]).
    pub(crate) async fn only_with(&mut self, keys: &[Vec<Vec<u8>>]) -> io::Result<()> {
        let groups: Vec<super::SeenGroup> = std::mem::take(&mut self.groups).collect();
        let of: Vec<std::sync::Arc<group::GroupMeta>> = groups.iter().map(|(g, _)| g.clone()).collect();
        let fields: Vec<&SchemaField> = self.fields.iter().collect();
        let mut may = vec![false; of.len()];
        for key in keys {
            for (may, holds) in may.iter_mut().zip(super::keys::may_hold(self.table, &fields, key, &of).await?) {
                *may |= holds;
            }
        }
        self.groups = groups.into_iter().zip(may).filter(|(_, may)| *may).map(|(g, _)| g).collect::<Vec<_>>().into_iter();
        Ok(())
    }

    /// Some more rows, one at least; `None` when all were given.
    pub async fn next(&mut self) -> io::Result<Option<Vec<Row>>> {
        pause().await?;
        loop {
            if let Some(group) = &mut self.open {
                let end = (group.at + ROWS_AT_ONCE).min(group.rows);
                let rows: Vec<Row> = (group.at..end)
                    .filter(|i| !group.gone.as_ref().is_some_and(|bits| marks::bit(bits, *i)))
                    .map(|i| grouped_row(&self.fields, &self.flags, &self.lies, &group.columns, i))
                    .collect();
                group.at = end;
                if end == group.rows {
                    self.open = None;
                }
                if !rows.is_empty() {
                    return Ok(Some(rows));
                }
                pause().await?;
                continue;
            }
            let Some((g, gone)) = self.groups.next() else {
                return self.waiting.next(self.table, self.visibility).await;
            };
            let bytes = read_group(&self.table.io_schema, &g).await?;
            // A column the group was written without reads NULL.
            let mut columns: Vec<Option<Column>> = Vec::with_capacity(self.lies.len());
            for Lies { of, .. } in &self.lies {
                columns.push(match g.fields.iter().position(|o| o == of) {
                    Some(k) => Some(group::decode_column(&bytes, &g.columns[k]).map_err(io::Error::other)?),
                    None => None,
                });
            }
            self.open = Some(Opened { columns, gone, rows: g.rows as usize, at: 0 });
        }
    }
}

/// Row `i` of a group's `columns`, as the row files would hold it.
fn grouped_row(
    fields: &[SchemaField],
    flags: &[Option<SchemaField>],
    lies: &[Lies],
    columns: &[Option<Column>],
    i: usize,
) -> Row {
    let mut row = Row::default();
    let mut cell = Vec::new();
    for (((field, flag), from), column) in fields.iter().zip(flags).zip(lies).zip(columns) {
        cell.clear();
        let present = column.as_ref().is_some_and(|c| cell_bytes(from.class, c, i, &mut cell));
        if let Some(strength) = from.key
            && present
        {
            cell = collation::key_bytes(&cell, strength);
        }
        if !present && !field.db_type.is_variable_width() {
            cell.resize(field.size as usize, 0);
        }
        // (A NULL with no flag to say so is said by the cell's type.)
        let null_by_type = !present && flag.is_none();
        row.columns.push(row::Column {
            schema_id: row::schema_id_of(field.write_order),
            data: block(&cell),
            column_type: if null_by_type { DbType::NULL } else { field.db_type.physical() },
        });
        if let Some(flag) = flag {
            row.columns.push(row::Column {
                schema_id: row::schema_id_of(flag.write_order),
                data: block(&nullable::flag_bytes(!present)),
                column_type: flag.db_type.physical(),
            });
        }
    }
    row
}

fn block(bytes: &[u8]) -> MemoryBlock {
    if bytes.is_empty() {
        return MemoryBlock::default();
    }
    let mut b = MEMORY_POOL.acquire(bytes.len());
    b.into_slice_mut().copy_from_slice(bytes);
    b
}

/// [`each_row`] for the rows still in the row files. The caller holds them
/// where they are.
async fn waiting_rows<S: StorageIO, F>(table: &Table<S>, visibility: &Visibility, fields: &[SchemaField], look: &mut F) -> io::Result<bool>
where
    F: FnMut(&[Row]) -> Result<bool, String> + Send,
{
    let mut waits = Waits::new(table, fields).await?;
    while let Some(rows) = waits.next(table, visibility).await? {
        if look(&rows).map_err(io::Error::other)? {
            return Ok(true);
        }
        pause().await?;
    }
    Ok(false)
}

/// Where a walk over the rows of the row files is.
struct Waits {
    fetch: row::RowFetch,
    slots: u64,
    /// The slot after those whose pointers are in `page`.
    at: u64,
    page: std::vec::IntoIter<RowPointer>,
}

impl Waits {
    async fn new<S: StorageIO>(table: &Table<S>, fields: &[SchemaField]) -> io::Result<Waits> {
        Ok(Waits {
            fetch: crate::core::rql::join::fetch_for(fields, &table.schema.fields),
            slots: table.io_pointers()?.get_len().await / ROW_POINTER_RECORD_LEN as u64,
            at: 0,
            page: Vec::new().into_iter(),
        })
    }

    async fn next<S: StorageIO>(&mut self, table: &Table<S>, visibility: &Visibility) -> io::Result<Option<Vec<Row>>> {
        let io_rows = table.io_rows()?.clone();
        let mut rows: Vec<Row> = Vec::new();
        loop {
            for p in self.page.by_ref() {
                if !visibility.visible(p.deleted, p.xmin, p.xmax) {
                    continue;
                }
                rows.push(p.fetch_row(io_rows.clone(), &self.fetch).await.map_err(io::Error::from)?);
                if rows.len() == ROWS_AT_ONCE {
                    return Ok(Some(rows));
                }
            }
            if self.at >= self.slots {
                return Ok(if rows.is_empty() { None } else { Some(rows) });
            }
            let n = (self.slots - self.at).min(SLOTS_AT_ONCE);
            self.page = pointers(table, self.at, n as usize).await?.into_iter();
            self.at += n;
        }
    }
}

/// Lets others run, and ends a statement that was cancelled or is past its
/// time.
async fn pause() -> io::Result<()> {
    tokio::task::yield_now().await;
    match crate::core::cancel::tripped() {
        Some(reason) => Err(io::Error::other(reason.eval_error().as_str())),
        None => Ok(()),
    }
}

/// The rows of a column-only table that wait in its row files, as one
/// snapshot sees them, handed over a row group's worth at a time in the order
/// they were inserted: for an export, which moves none of them.
///
/// Only the ids and places of the rows are held between two groups, not the
/// files as they are: a compaction meanwhile puts rows elsewhere, which is
/// found out by their ids.
pub struct Waiting {
    /// Each row's id and the slot it was in when this was made out.
    order: Vec<(u64, u64)>,
    next: usize,
}

impl Waiting {
    pub async fn new<S: StorageIO>(table: &Table<S>, visibility: &Visibility) -> io::Result<Waiting> {
        let _gate = table.compaction_gate.read().await;
        let _reading = table.reading()?;
        Ok(Waiting { order: super::waiting_order(table, visibility, false, None).await?, next: 0 })
    }

    /// To the first row again.
    pub fn rewind(&mut self) {
        self.next = 0;
    }

    /// The next row group's rows, not encoded yet; `None` when all were given.
    /// The same rows make the same groups each time.
    pub async fn next_group<S: StorageIO>(&mut self, table: &Table<S>, visibility: &Visibility) -> io::Result<Option<super::Loading>> {
        if self.next >= self.order.len() {
            return Ok(None);
        }
        let _gate = table.compaction_gate.read().await;
        let _reading = table.reading()?;
        refuse_relaid(table, visibility)?;
        let io_rows = table.io_rows()?.clone();
        let slots = table.io_pointers()?.get_len().await / ROW_POINTER_RECORD_LEN as u64;
        let mut loading = super::Loading::new(table);
        let mut found_again = false;
        while self.next < self.order.len() && !loading.full() {
            let first = self.order[self.next].1;
            let left = &self.order[self.next..];
            let run = left.iter().take(ROWS_AT_ONCE).zip(first..).take_while(|((_, slot), at)| slot == at).count();
            let some = if first + run as u64 <= slots { pointers(table, first, run).await? } else { Vec::new() };
            let there = some.len() == run
                && some.iter().zip(left).all(|(p, (id, _))| p.id as u64 == *id && visibility.visible(p.deleted, p.xmin, p.xmax));
            if !there {
                if found_again {
                    return Err(io::Error::other(format!("{}: a row is not where it was found", table.schema.name)));
                }
                // Moved since: the rows after the last one given.
                found_again = true;
                let given = self.next.checked_sub(1).map(|last| self.order[last].0);
                self.order = super::waiting_order(table, visibility, false, None).await?;
                self.next = given.map_or(0, |given| self.order.partition_point(|(id, _)| *id <= given));
                continue;
            }
            for p in &some {
                let row = p.fetch_row(io_rows.clone(), &loading.cells.fetch).await.map_err(io::Error::from)?;
                loading.cells.push(&row)?;
                self.next += 1;
                if loading.full() {
                    break;
                }
            }
            pause().await?;
        }
        Ok((loading.rows() > 0).then_some(loading))
    }
}
