//! The rows of a column-only table written again under another layout, a row
//! group at a time: what an `ALTER TABLE` that computes a value for every
//! row needs. The groups of before are dropped, and the new ones added, by
//! the statement's transaction: a `ROLLBACK` or a crash leaves the old ones,
//! and the sweep takes away whichever are nobody's.

use super::*;
use crate::core::row::row::RowWrite;

/// The row groups that are there, to be read by the fields they were written
/// under.
pub(crate) struct Before {
    shape: RowShape,
    groups: std::vec::IntoIter<SeenGroup>,
    addrs: Vec<u64>,
    /// Keeps the groups' bytes where they are.
    _segment: tokio::sync::OwnedRwLockReadGuard<()>,
}

/// The rows of one group.
pub(crate) struct GroupRows {
    columns: Vec<Option<Column>>,
    gone: Gone,
    rows: usize,
}

impl Before {
    /// Those of column-only `table` that `visibility` sees; `fields` are the
    /// ones it had when they were written.
    pub(crate) async fn of<S: StorageIO>(table: &Table<S>, fields: &[SchemaField], visibility: &Visibility) -> io::Result<Before> {
        let segment = held(table).await;
        let groups = groups_seen(table, visibility).await?;
        let shape = RowShape::of(fields);
        if let Some(field) = left_out(shape.live.iter().map(|(f, _)| f), groups.iter().map(|(g, _)| g)) {
            return Err(refuse_left_out(&table.schema.name, field));
        }
        let addrs = groups.iter().map(|(g, _)| g.addr).collect();
        Ok(Before { shape, groups: groups.into_iter(), addrs, _segment: segment })
    }

    /// The next group's rows.
    pub(crate) async fn next<S: StorageIO>(&mut self, table: &Table<S>) -> io::Result<Option<GroupRows>> {
        let Some((g, gone)) = self.groups.next() else { return Ok(None) };
        let bytes = read_group(&table.io_schema, &g).await?;
        let columns = self.shape.columns(&bytes, &g)?;
        Ok(Some(GroupRows { columns, gone, rows: g.rows as usize }))
    }

    /// Row `i` of `of` as the row files would hold it, by the fields of
    /// before; `None` when it was deleted.
    pub(crate) fn row(&self, of: &GroupRows, i: usize, cell: &mut Vec<u8>) -> Option<RowWrite> {
        if of.gone.as_ref().is_some_and(|bits| marks::bit(bits, i)) {
            return None;
        }
        Some(self.shape.row(&of.columns, i, cell))
    }

    /// Every row was written again: drops the groups they were in, as `tx`.
    pub(crate) async fn drop_as<S: StorageIO>(self, table: &Table<S>, visibility: &Visibility, tx: u64) -> io::Result<()> {
        if !self.addrs.is_empty() {
            drop_these(table, visibility, tx, &self.addrs).await?;
        }
        Ok(())
    }
}

impl GroupRows {
    pub(crate) fn len(&self) -> usize {
        self.rows
    }
}

/// Adds `group`, rows written again, as `tx`: no change stream is told of
/// them.
pub(crate) async fn add_again<S: StorageIO>(table: &Table<S>, group: Encoded, tx: u64) -> io::Result<()> {
    add(table, vec![group], tx, false).await.map(|_| ())
}

/// How many rows `visibility` sees in the row groups of `table`.
pub(crate) async fn rows_seen<S: StorageIO>(table: &Table<S>, visibility: &Visibility) -> io::Result<u64> {
    Ok(groups_seen(table, visibility).await?.iter().map(|(g, gone)| rows_left(g, gone)).sum())
}
