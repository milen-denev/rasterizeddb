//! Rows of a column-only table named by what they hold ([`digest`]): told to
//! a Raft group by the member that deleted them, and found by the others.
//!
//! A member finds the rows an entry names wherever it keeps them, in its row
//! files or in a row group, and deletes them there as any statement does:
//! stamped, or marked, by the entry's own transaction, which writes the
//! applied index too. A crash leaves all of it or nothing.

use std::collections::{HashMap, HashSet};
use std::io;

use rclite::Arc;

use super::{
    freeze_lock, group_fields, held, leave_out, mark_rows, pointers, read_group, refuse_moved, refuse_relaid_delete, seen, Gone,
    ASKED_AT_ONCE,
};
use crate::core::columnar::chunk::{Column, Data};
use crate::core::columnar::digest::{is_null, Bound, Bounds, Digest, Digester};
use crate::core::columnar::exec::Hits;
use crate::core::columnar::group::{self, GroupMeta};
use crate::core::columnar::marks;
use crate::core::columnar::types::Class;
use crate::core::mvcc::Visibility;
use crate::core::row::row::Row;
use crate::core::row::row_pointer::{RowPointer, ROW_POINTER_RECORD_LEN};
use crate::core::row::schema::SchemaField;
use crate::core::row::table::Table;
use crate::core::shard::capture::{self, Op};
use crate::core::storage_providers::backend::DbStorageProvider;
use crate::core::storage_providers::traits::StorageIO;

/// `table`'s digester. Its schema is one instance's, and so is this.
fn digester<S: StorageIO>(table: &Table<S>) -> &Digester {
    table.columnar_changes.digester.get_or_init(|| Digester::of(&table.schema.fields))
}

fn digest_of(digester: &Digester, row: &Row, bounds: Option<&mut Bounds>) -> Digest {
    let cell = |k: usize| {
        let c = &row.columns[k];
        (c.schema_id, c.data.into_slice(), is_null(&c.column_type))
    };
    digester.row(row.columns.len(), cell, bounds)
}

/// What an entry comes to on a table with keys: of the rows `gone` names and
/// the rows `come` it writes, those that are not both. One transaction may
/// write a row and delete it, and write another under its key, and an entry
/// does not say in which order. What is left of `gone` was there before the
/// entry, and what is left of `come` is there after it, so the first can go
/// before the second comes and no two rows meet under one key. (Rows with
/// one digest are equal: which of them stays is all the same.)
pub(crate) fn apart<'a, S: StorageIO>(table: &Table<S>, gone: &[Digest], come: Vec<&'a capture::Image>) -> (Vec<Digest>, Vec<&'a capture::Image>) {
    let mut left = Wanted::of(gone);
    let digester = digester(table);
    let cells = |row: &'a capture::Image, k: usize| {
        let (id, ty, data) = &row[k];
        (*id, data.as_slice(), is_null(&crate::core::db_type::DbType::from_byte(*ty)))
    };
    let come = come.into_iter().filter(|row| !left.take(&digester.row(row.len(), |k| cells(*row, k), None))).collect();
    (left.of.into_iter().flat_map(|(digest, n)| std::iter::repeat_n(digest, n as usize)).collect(), come)
}

/// What a Raft group is told of `row`, a row of column-only `table`'s row
/// files that goes.
pub(crate) fn gone_row<S: StorageIO>(table: &Table<S>, row: &Row) -> Op {
    let mut bounds = Bounds::default();
    let digest = digest_of(digester(table), row, Some(&mut bounds));
    Op::DeleteRows { table: table.schema.name.clone(), rows: vec![digest], bounds: bounds.finish() }
}

/// The columns of the group in `bytes`, as [`group_fields`] orders them;
/// `None` for one it was written without.
fn columns_of(live: &[(SchemaField, Class)], bytes: &[u8], g: &GroupMeta) -> io::Result<Vec<Option<Column>>> {
    live.iter()
        .map(|(f, _)| match g.fields.iter().position(|o| *o == f.write_order) {
            Some(k) => group::decode_column(bytes, &g.columns[k]).map(Some).map_err(io::Error::other),
            None => Ok(None),
        })
        .collect()
}

/// Tells the Raft group, if there is one and `tx`'s writes are its affair,
/// that `tx` has deleted the rows of `groups` that `wanted` says yes to (by
/// the group's place there and the row). The caller keeps the groups' bytes
/// where they are.
pub(super) async fn tell_gone<S: StorageIO>(
    table: &Table<S>,
    tx: u64,
    groups: &[&std::sync::Arc<GroupMeta>],
    wanted: impl Fn(usize, usize) -> bool,
) -> io::Result<()> {
    let Some(db) = table.shard_database().filter(|db| capture::records_rows(*db, tx, &table.schema.name)) else { return Ok(()) };
    let digester = digester(table);
    let live = group_fields(&table.schema.fields);
    let mut rows: Vec<Digest> = Vec::new();
    let mut bounds = Bounds::default();
    for (at, g) in groups.iter().enumerate() {
        let bytes = read_group(&table.io_schema, g).await?;
        let columns = columns_of(&live, &bytes, g)?;
        drop(bytes);
        for i in 0..g.rows as usize {
            if i % ASKED_AT_ONCE == 0 {
                crate::core::cancel::step().await.map_err(|e| io::Error::other(e.as_str()))?;
            }
            if wanted(at, i) {
                rows.push(digester.grouped(&columns, i, Some(&mut bounds)));
            }
        }
    }
    if !rows.is_empty() {
        capture::record(db, tx, Op::DeleteRows { table: table.schema.name.clone(), rows, bounds: bounds.finish() });
    }
    Ok(())
}

/// The rows still to be found, by their digests: how many of each.
struct Wanted {
    of: HashMap<Digest, u32>,
    left: usize,
}

impl Wanted {
    fn of(rows: &[Digest]) -> Wanted {
        let mut wanted = Wanted { of: HashMap::with_capacity(rows.len()), left: rows.len() };
        for digest in rows {
            *wanted.of.entry(*digest).or_default() += 1;
        }
        wanted
    }

    fn take(&mut self, digest: &Digest) -> bool {
        match self.of.get_mut(digest) {
            Some(n) if *n > 0 => {
                *n -= 1;
                self.left -= 1;
                true
            }
            _ => false,
        }
    }
}

/// What the error of a row that is not here ends with.
pub(crate) const DIVERGED: &str = "the replica diverged";

/// Deletes from column-only `table`, as `tx`, the rows `rows` names, one for
/// each time a digest is there: an entry of the Raft group, applied here.
/// `bounds` holds what all of them lie within. All of them, or an error: a
/// row that is not here was on the member that sent it, and the two have
/// come apart.
///
/// The caller holds the table in ROW EXCLUSIVE.
pub(crate) async fn delete_named(
    table: &Arc<Table<DbStorageProvider>>,
    rows: &[Digest],
    bounds: &[Bound],
    tx: u64,
) -> io::Result<()> {
    if rows.is_empty() {
        return Ok(());
    }
    // (Not to be sent on, nor asked whether it can be; a change stream of
    // this member's is told, as of any row an entry deletes.)
    crate::core::shard::certified::uncaptured(delete_them(table, rows, bounds, tx)).await
}

async fn delete_them(table: &Arc<Table<DbStorageProvider>>, rows: &[Digest], bounds: &[Bound], tx: u64) -> io::Result<()> {
    let marked = marks::enabled();
    // As in `store::delete_where`.
    let _held = if marked { None } else { Some(freeze_lock(&table.io_schema.get_name()).lock_owned().await) };
    let _segment = held(&**table).await;
    let visibility = table.visibility_now_for(tx);
    refuse_relaid_delete(&**table, &visibility)?;
    {
        let mut state = table.columnar_changes.state.lock().await;
        state.load(&**table).await?;
        refuse_moved(&**table, &mut state, &visibility)?;
    }
    let mut wanted = Wanted::of(rows);
    let digester = digester(&**table);
    let waiting = waiting_wanted(&**table, digester, &mut wanted, &visibility).await?;
    let hits = grouped_wanted(&**table, digester, &mut wanted, bounds, &visibility).await?;
    if wanted.left > 0 {
        return Err(io::Error::other(format!(
            "{}: {} of the {} rows the entry deletes are not here: {DIVERGED}",
            table.schema.name,
            wanted.left,
            rows.len()
        )));
    }
    let grouped = (rows.len() - waiting.len()) as u64;
    let mut gone = 0;
    if !hits.is_empty() {
        gone = if marked {
            mark_rows(&**table, &hits, &visibility, tx).await?
        } else {
            leave_out(&**table, &hits, &visibility, tx).await?
        };
    }
    if gone != grouped {
        return Err(io::Error::other(format!("{}: {grouped} rows of its row groups were to go and {gone} went", table.schema.name)));
    }
    if !waiting.is_empty() {
        let these = |p: &RowPointer| waiting.contains(&(p.row_id(), p.xmin));
        let gone = table.delete_waiting_rows(tx, visibility, Some(&these), None).await?;
        if gone != waiting.len() as u64 {
            return Err(io::Error::other(format!("{}: {} waiting rows were to go and {gone} went", table.schema.name, waiting.len())));
        }
    }
    if grouped > 0 {
        super::reclaim_soon(table.clone());
    }
    Ok(())
}

/// The rows of `table`'s row files that `wanted` still wants: each version's
/// row id and the transaction that wrote it.
async fn waiting_wanted<S: StorageIO>(
    table: &Table<S>,
    digester: &Digester,
    wanted: &mut Wanted,
    visibility: &Visibility,
) -> io::Result<HashSet<(u64, u64)>> {
    let _gate = table.compaction_gate.read().await;
    let _reading = table.reading()?;
    let fields = &table.schema.fields;
    let live = group_fields(fields);
    let mut read: Vec<SchemaField> = live.iter().map(|(f, _)| f.clone()).collect();
    read.extend(live.iter().filter_map(|(f, _)| crate::core::rql::nullable::flag_field(&f.name, fields).cloned()));
    let fetch = crate::core::rql::join::fetch_for(&read, fields);
    let io_rows = table.io_rows()?.clone();
    let slots = table.io_pointers()?.get_len().await / ROW_POINTER_RECORD_LEN as u64;
    let mut found = HashSet::new();
    let mut at = 0;
    while at < slots && wanted.left > 0 {
        let n = (slots - at).min(ASKED_AT_ONCE as u64);
        for p in pointers(table, at, n as usize).await? {
            if wanted.left == 0 {
                break;
            }
            if !visibility.visible(p.deleted, p.xmin, p.xmax) {
                continue;
            }
            let row = p.fetch_row(io_rows.clone(), &fetch).await.map_err(io::Error::from)?;
            if wanted.take(&digest_of(digester, &row, None)) {
                found.insert((p.row_id(), p.xmin));
            }
        }
        at += n;
    }
    Ok(found)
}

/// The rows of `table`'s row groups that `wanted` still wants. A group whose
/// values lie outside `bounds` is not read, and of the others only the rows
/// within them are digested.
async fn grouped_wanted<S: StorageIO>(
    table: &Table<S>,
    digester: &Digester,
    wanted: &mut Wanted,
    bounds: &[Bound],
    visibility: &Visibility,
) -> io::Result<Vec<Hits>> {
    let mut found: Vec<Hits> = Vec::new();
    if wanted.left == 0 {
        return Ok(found);
    }
    let live = group_fields(&table.schema.fields);
    let bounds: Vec<(usize, i128, i128)> = digester.placed(bounds).into_iter().map(|(place, (_, least, most))| (place, *least, *most)).collect();
    for (g, gone) in seen(table, visibility).await? {
        if wanted.left == 0 {
            break;
        }
        // Where the group has each bounded column. One it was written without
        // is NULL in all of its rows, and none of the named is NULL there.
        let mut within: Vec<(usize, i128, i128)> = Vec::with_capacity(bounds.len());
        let apart = bounds.iter().any(|(place, least, most)| {
            let Some(k) = g.fields.iter().position(|o| *o == live[*place].0.write_order) else { return true };
            within.push((k, *least, *most));
            g.columns[k].stats.int_range.is_some_and(|(lo, hi)| hi < *least || lo > *most)
        });
        if apart {
            continue;
        }
        let bytes = read_group(&table.io_schema, &g).await?;
        let mut asked = left_of(&g, &gone);
        for (k, least, most) in within {
            let column = group::decode_column(&bytes, &g.columns[k]).map_err(io::Error::other)?;
            let Data::Int(values) = &column.data else { continue };
            for (i, asked) in asked.iter_mut().enumerate() {
                *asked = *asked && column.is_valid(i) && (least..=most).contains(&values[i]);
            }
        }
        if !asked.contains(&true) {
            continue;
        }
        let columns = columns_of(&live, &bytes, &g)?;
        drop(bytes);
        let mut hit = vec![false; g.rows as usize];
        for i in 0..hit.len() {
            if asked[i] && wanted.left > 0 {
                hit[i] = wanted.take(&digester.grouped(&columns, i, None));
            }
        }
        if hit.contains(&true) {
            found.push((g, hit, gone));
        }
    }
    Ok(found)
}

/// The rows of `g` that are not gone.
fn left_of(g: &GroupMeta, gone: &Gone) -> Vec<bool> {
    (0..g.rows as usize).map(|i| !gone.as_ref().is_some_and(|bits| marks::bit(bits, i))).collect()
}

/// Every row of column-only `table` that `tx` sees, by its digest, sorted:
/// what two members are compared by.
pub async fn digests(table: &Arc<Table<DbStorageProvider>>, tx: u64) -> io::Result<Vec<Digest>> {
    let _segment = held(&**table).await;
    let visibility = table.visibility_now_for(tx);
    let digester = digester(&**table);
    let fields = &table.schema.fields;
    let live = group_fields(fields);
    let mut all = Vec::new();
    // (A row table has no groups.)
    let groups = match table.schema.special.is_column_only() {
        true => seen(&**table, &visibility).await?,
        false => Vec::new(),
    };
    for (g, gone) in groups {
        let bytes = read_group(&table.io_schema, &g).await?;
        let columns = columns_of(&live, &bytes, &g)?;
        for (i, left) in left_of(&g, &gone).into_iter().enumerate() {
            if left {
                all.push(digester.grouped(&columns, i, None));
            }
        }
    }
    let _gate = table.compaction_gate.read().await;
    let _reading = table.reading()?;
    let mut read: Vec<SchemaField> = live.iter().map(|(f, _)| f.clone()).collect();
    read.extend(live.iter().filter_map(|(f, _)| crate::core::rql::nullable::flag_field(&f.name, fields).cloned()));
    let fetch = crate::core::rql::join::fetch_for(&read, fields);
    let slots = table.io_pointers()?.get_len().await / ROW_POINTER_RECORD_LEN as u64;
    let mut at = 0;
    while at < slots {
        let n = (slots - at).min(ASKED_AT_ONCE as u64);
        for p in pointers(&**table, at, n as usize).await? {
            if visibility.visible(p.deleted, p.xmin, p.xmax) {
                let row = p.fetch_row(table.io_rows()?.clone(), &fetch).await.map_err(io::Error::from)?;
                all.push(digest_of(digester, &row, None));
            }
        }
        at += n;
    }
    all.sort_unstable();
    Ok(all)
}

/// Moves the rows of `database`'s column-only `table` that wait in its row
/// files into row groups, as this member does by itself. For tests, which
/// have each member do it at another time.
#[doc(hidden)]
pub async fn move_now(database: &Arc<crate::core::database::Database>, table: &str) -> Result<u64, String> {
    crate::pgwire::declared_partition_statements::analytics::move_waiting_here(database, table).await.map_err(|(_, e)| e)
}

/// Merges the row groups of `table` that are small or have rows gone. For
/// tests.
#[doc(hidden)]
pub async fn merge_now(table: &Arc<Table<DbStorageProvider>>) -> io::Result<bool> {
    super::rewrite::pass(&**table, false).await
}
