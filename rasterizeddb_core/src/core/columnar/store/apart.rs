//! A schema change of a column-only table in a block that keeps its snapshot
//! (`REPEATABLE READ`, `SERIALIZABLE`).
//!
//! The change is made to every row there is, those committed since the
//! snapshot too: whoever comes after the block is to find them. The block
//! itself goes on reading by its snapshot, as in PostgreSQL, and what a group
//! says of its rows is one transaction for all of them, the block's own.
//! So the rows the snapshot does not see go into groups of their own, and the
//! block remembers that it does not see those ([`Apart`]); and a row deleted
//! since goes in marked as deleted by who did it, for the block to find.
//!
//! What is remembered is of use to the block alone and only while it runs: to
//! any other snapshot either all it did is there or nothing. So it is kept in
//! memory, and a restart, which ends the block, has nothing to find.
//!
//! A change that writes every row again leaves the block no older version, in
//! PostgreSQL as here: the block sees all rows there are from then on.

use std::sync::atomic::{AtomicBool, Ordering};

use super::*;
use crate::core::vacuum::VersionHorizon;

/// Of a group: transaction `by`, which runs, does not see it unless it sees
/// `after`.
#[derive(Clone, Copy, Debug)]
pub(super) struct Apart {
    pub(super) by: u64,
    pub(super) after: u64,
    /// Who added the group: with its id, what tells it from another.
    pub(super) created: u64,
}

impl Apart {
    pub(super) fn seen(&self, visibility: &Visibility) -> bool {
        !visibility.visible(false, self.by, NO_TX) || visibility.visible(false, self.after, NO_TX)
    }
}

/// What the instances of tables that were retired knew, by [`relaid_key`]:
/// each group's id. Each `ALTER` opens its table anew, and the block may go on.
static LEFT: LazyLock<parking_lot::Mutex<HashMap<String, Vec<(u64, Apart)>>>> = LazyLock::new(Default::default);
/// Whether `LEFT` may hold anything: asked at every look at a table's groups.
static ANY_LEFT: AtomicBool = AtomicBool::new(false);

/// Leaves what `table` knows to the instance that follows it.
pub(super) fn carry<S: StorageIO>(table: &Table<S>, state: &State, horizon: &VersionHorizon) {
    if state.apart.is_empty() {
        return;
    }
    // (By its id: the next instance takes that for its address. The groups
    // may not be in memory, after a write that failed.)
    let id_of = |addr: u64| {
        let again = || state.addrs.iter().find(|(_, a)| **a == addr).map(|(id, _)| *id);
        state.live().iter().find(|g| g.addr == addr).map(|g| g.id).or_else(again).unwrap_or(addr)
    };
    let left: Vec<(u64, Apart)> =
        state.apart.iter().filter(|(_, apart)| horizon.in_progress(apart.by)).map(|(addr, apart)| (id_of(*addr), *apart)).collect();
    if !left.is_empty() {
        let mut all = LEFT.lock();
        all.insert(relaid_key(table), left);
        ANY_LEFT.store(true, Ordering::SeqCst);
    }
}

/// Takes over what [`carry`] left for `table`, whose groups are loaded.
pub(super) fn take<S: StorageIO>(table: &Table<S>, state: &mut State) {
    if !ANY_LEFT.load(Ordering::SeqCst) || !table.schema.special.is_column_only() || table.is_retired() {
        return;
    }
    let left = {
        let mut all = LEFT.lock();
        let left = all.remove(&relaid_key(table));
        ANY_LEFT.store(!all.is_empty(), Ordering::SeqCst);
        left
    };
    for (id, apart) in left.unwrap_or_default() {
        let there = state.live().iter().find(|g| g.id == id && g.created_tx == apart.created).map(|g| g.addr);
        if let Some(addr) = there {
            state.apart.insert(addr, apart);
        }
    }
}

/// The table known by `from` is known by `to` now ([`move_relaid`]).
pub(super) fn renamed(from: &str, to: &str) {
    let mut all = LEFT.lock();
    match all.remove(from) {
        Some(left) => _ = all.insert(to.to_string(), left),
        None => _ = all.remove(to),
    }
}

/// A row that waits: its id, its slot, and who deleted it since the
/// snapshot, [`NO_TX`] for none.
type Waits = (u64, u64, u64);

/// [`move_waiting`] for a transaction that keeps the snapshot `before`: moved
/// are the rows there are `now`, and those that only `before` sees still.
///
/// The caller holds the table in ACCESS EXCLUSIVE, and its row files are kept
/// aside: the stamps written over those of others come off with a rollback.
pub(crate) async fn move_apart<S: StorageIO>(table: &Table<S>, tx: u64, before: &Visibility, now: &Visibility) -> io::Result<()> {
    let _held = freeze_lock(&table.io_schema.get_name()).lock_owned().await;
    // A snapshot older than another's change of the layout reads the table no
    // more, and nothing is kept for it.
    let reads_on = relaid_unseen(table, before).is_none();
    let fields: Vec<SchemaField> = group_fields(&table.schema.fields).into_iter().map(|(f, _)| f).collect();
    if fields.is_empty() {
        return Ok(());
    }
    let (mut common, mut later): (Vec<Waits>, Vec<Waits>) = (Vec::new(), Vec::new());
    // One of those whose rows `before` does not see: it sees none of them.
    let mut after = NO_TX;
    let (mut moved, mut replaced) = (0u64, 0u64);
    let mut groups: Vec<Encoded> = Vec::new();
    let lie;
    {
        let _gate = table.compaction_gate.read().await;
        let _reading = table.reading()?;
        let slots = table.io_pointers()?.get_len().await / ROW_POINTER_RECORD_LEN as u64;
        let mut first = None;
        let mut at = 0;
        while at < slots {
            crate::core::cancel::step().await.map_err(|e| io::Error::other(e.as_str()))?;
            let n = (slots - at).min(16 << 10);
            for (p, slot) in pointers(table, at, n as usize).await?.iter().zip(at..) {
                let there = now.visible(p.deleted, p.xmin, p.xmax);
                let seen = reads_on && before.visible(p.deleted, p.xmin, p.xmax);
                if there {
                    first = first.or(Some(slot));
                    moved += 1;
                }
                match (there, seen) {
                    (true, false) if reads_on => {
                        after = after.max(p.xmin);
                        later.push((p.row_id(), slot, NO_TX));
                    }
                    (true, _) => common.push((p.row_id(), slot, NO_TX)),
                    (false, true) => {
                        replaced += 1;
                        common.push((p.row_id(), slot, p.xmax));
                    }
                    (false, false) => {}
                }
            }
            at += n;
        }
        lie = table.slots_from(first.unwrap_or_default());
        common.sort_unstable();
        later.sort_unstable();
        load(table, &fields, &common, NO_TX, &mut groups).await?;
        load(table, &fields, &later, after, &mut groups).await?;
    }
    if groups.is_empty() {
        return Ok(());
    }
    add(table, groups, tx, true).await?;
    // No row anyone sees comes or goes, as in `move_rows`.
    let told = |e: io::Error| io::Error::other(e.to_string());
    if moved > 0 {
        let deleted = carried::carried(table.delete_waiting_rows(tx, now.clone(), None, Some(&lie))).await.map_err(told)?;
        if deleted != moved {
            return Err(io::Error::other(format!(
                "{}: {moved} rows were read to be moved into row groups and {deleted} could be taken from the row files",
                table.schema.name
            )));
        }
    }
    if replaced > 0 {
        let stamped = table.stamp_replaced(tx, before, now).await.map_err(told)?;
        if stamped != replaced {
            return Err(io::Error::other(format!(
                "{}: {replaced} rows deleted since the snapshot were moved into row groups and {stamped} taken from the row files",
                table.schema.name
            )));
        }
    }
    Ok(())
}

/// Makes row groups of the rows `these`, which wait. The caller keeps them
/// where they are.
async fn load<S: StorageIO>(table: &Table<S>, fields: &[SchemaField], these: &[Waits], after: u64, groups: &mut Vec<Encoded>) -> io::Result<()> {
    let io_rows = table.io_rows()?.clone();
    let fresh = || Loading { cells: Cells::new(table, fields), most: rows_most_of(table) };
    let mut loading = fresh();
    let mut deleted: Vec<(u32, u64)> = Vec::new();
    let mut next = 0;
    while next < these.len() {
        crate::core::cancel::step().await.map_err(|e| io::Error::other(e.as_str()))?;
        // A run of slots side by side is read at once.
        let first = these[next].1;
        let run = these[next..].iter().zip(first..).take(16 << 10).take_while(|(row, slot)| row.1 == *slot).count();
        for (p, (_, _, by)) in pointers(table, first, run).await?.iter().zip(&these[next..]) {
            if *by != NO_TX {
                deleted.push((loading.rows() as u32, *by));
            }
            let row = p.fetch_row(io_rows.clone(), &loading.cells.fetch).await.map_err(io::Error::from)?;
            loading.cells.push(&row)?;
            if loading.full() {
                groups.extend(made(std::mem::replace(&mut loading, fresh()), std::mem::take(&mut deleted), after)?);
            }
        }
        next += run;
    }
    groups.extend(made(loading, deleted, after)?);
    Ok(())
}

/// The rows of `loading` as a group, those of `deleted` marked in it.
fn made(loading: Loading, deleted: Vec<(u32, u64)>, after: u64) -> io::Result<Option<Encoded>> {
    let Some(mut group) = loading.encode()? else { return Ok(None) };
    group.marks = marks_of(&deleted, group.rows);
    group.after = after;
    Ok(Some(group))
}

/// Rows and who deleted each, by row, as the marks of a group of `of` rows.
fn marks_of(deleted: &[(u32, u64)], of: u32) -> Option<Marks> {
    let mut by: std::collections::BTreeMap<u64, Vec<u32>> = std::collections::BTreeMap::new();
    for (row, tx) in deleted {
        by.entry(*tx).or_default().push(*row);
    }
    let mut marks = Marks::default();
    for (tx, rows) in by {
        marks.add(tx, Rows::new(rows, of), of);
    }
    (!marks.is_empty()).then_some(marks)
}

/// Has the rows that only the snapshot `before` of `tx` still sees not be
/// there for it any more: those of the row files, and the groups dropped
/// since. For a change that writes every row again, or that finds no row to
/// write: what lies there is of the layout before.
///
/// The caller as [`move_apart`]'s.
pub(crate) async fn leave_behind<S: StorageIO>(table: &Table<S>, tx: u64, before: &Visibility, now: &Visibility) -> io::Result<()> {
    table.stamp_replaced(tx, before, now).await.map_err(|e| io::Error::other(e.to_string()))?;
    hide_gone(table, tx, now).await
}

/// [`leave_behind`] of the groups alone. (A group whose rows are marked one
/// by one is there `now` too, with none left: the change drops it, or
/// [`emptied`] tells of it.)
///
/// What hides a group from the block already stays: this may be undone to a
/// savepoint, and that is not.
pub(crate) async fn hide_gone<S: StorageIO>(table: &Table<S>, tx: u64, now: &Visibility) -> io::Result<()> {
    let horizon = table.version_horizon();
    let mut state = table.columnar_changes.state.lock().await;
    state.load(table).await?;
    let hidden: Vec<(u64, Apart)> = state
        .live()
        .iter()
        .filter(|g| state.apart.get(&g.addr).is_none_or(|a| !horizon.in_progress(a.by) || !now.visible(false, a.by, NO_TX)))
        .filter_map(|g| {
            let after = emptied(now, g, state.marks.get(&g.addr))?;
            Some((g.addr, Apart { by: tx, after, created: g.created_tx }))
        })
        .collect();
    state.apart.extend(hidden);
    Ok(())
}

/// Who took the last rows of `g` away as far as `now` sees; `None` when some
/// are left, or when it does not see the group.
fn emptied(now: &Visibility, g: &GroupMeta, marks: Option<&Marks>) -> Option<u64> {
    if !now.visible(false, g.created_tx, NO_TX) {
        return None;
    }
    if let Some(by) = g.dropped_tx.filter(|by| !now.visible(false, g.created_tx, *by)) {
        return Some(by);
    }
    let marks = marks?;
    let gone = marks.gone(g.created_tx, g.rows, now)?;
    if marks::count(&gone) < g.rows as usize {
        return None;
    }
    // (The last to delete some: a snapshot that sees it not sees a row.)
    marks.sets().iter().map(|(by, _)| *by).filter(|by| marks::deleted_for(g.created_tx, *by, now)).max()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::core::mvcc::TransactionManager;

    /// Breaks when a block sees the group it was not to see, or anyone else
    /// misses it.
    #[test]
    fn a_group_is_hidden_from_its_maker_alone() {
        let m = std::sync::Arc::new(TransactionManager::in_memory());
        let block = m.begin();
        m.pin_snapshot(block);
        let after = m.begin();
        m.commit(after);
        let sees = |id: u64| Visibility::for_snapshot(m.snapshot(id), m.clone());
        let apart = Apart { by: block, after, created: block };
        assert!(!apart.seen(&sees(block)));
        let savepoint = m.begin_savepoint(block);
        assert!(!apart.seen(&sees(savepoint)));
        assert!(apart.seen(&Visibility::for_snapshot(m.snapshot_now(block), m.clone())));
        assert!(apart.seen(&sees(m.begin())));
        // Of a savepoint that is undone nothing is left.
        let undone = Apart { by: savepoint, ..apart };
        assert!(!undone.seen(&sees(block)));
        m.rollback_savepoint(savepoint);
        assert!(undone.seen(&sees(block)));
        m.commit(block);
        assert!(apart.seen(&sees(m.begin())));
    }

    #[test]
    fn rows_are_marked_by_who_deleted_them() {
        assert!(marks_of(&[], 9).is_none());
        let marks = marks_of(&[(0, 7), (2, 5), (3, 7)], 9).unwrap();
        let sets: Vec<(u64, Vec<u32>)> = marks.sets().iter().map(|(tx, rows)| (*tx, rows.iter().collect())).collect();
        assert_eq!(sets, [(5, vec![2]), (7, vec![0, 3])]);
    }
}
