//! A column-only table made one that keeps its rows in its row files, by an
//! `ALTER TABLE … SET ACCESS METHOD`.
//!
//! Each row goes back with the transactions that wrote and deleted it, so
//! every snapshot finds in the row files what it found in the groups, one
//! older than the statement as well. Nothing in the groups says so: the
//! statement runs in a block that holds a copy of them
//! (`database::rewrite::FileSet::All`), and a `ROLLBACK` or a crash puts
//! them back over whatever was done to the table since.

use super::*;

/// Keeps out whoever moves `table`'s groups or writes its manifest without a
/// lock on the table, while its files are copied.
pub(crate) async fn still<S: StorageIO>(
    table: &Table<S>,
) -> (tokio::sync::OwnedMutexGuard<()>, tokio::sync::OwnedRwLockWriteGuard<()>) {
    let mover = freeze_lock(&table.io_schema.get_name()).lock_owned().await;
    (mover, table.compaction_gate.clone().write_owned().await)
}

/// Whether `table` has a row group that is not dropped for good.
pub(crate) async fn any_group<S: StorageIO>(table: &Table<S>) -> io::Result<bool> {
    let mut state = table.columnar_changes.state.lock().await;
    state.load(table).await?;
    Ok(!state.live().is_empty())
}

/// Refuses while a transaction that runs does not see the last change of
/// `table`'s layout: rows it sees lie in the row files under the one before,
/// and nobody would tell it so once the table is a row table.
async fn refuse_older_layout<S: StorageIO>(table: &Table<S>) -> io::Result<()> {
    let Some(marks) = RELAID.lock().get(&relaid_key(table)).cloned() else { return Ok(()) };
    if table.io_pointers()?.get_len().await == 0 {
        return Ok(());
    }
    let horizon = table.version_horizon();
    let unseen = |tx: &&u64| !horizon.aborted(**tx) && !horizon.is_reclaimable(false, FROZEN_TX, **tx);
    let name = &table.schema.name;
    match marks.iter().find(unseen) {
        None => Ok(()),
        Some(tx) if horizon.in_progress(*tx) => Err(io::Error::other(format!(
            "0A000: SET ACCESS METHOD of column-only table \"{name}\" is not supported after another ALTER TABLE of it in the same \
             transaction block: write it before that one"
        ))),
        Some(_) => Err(io::Error::other(format!(
            "55006: cannot change the access method of \"{name}\" now: a transaction that began before an earlier ALTER TABLE of it is \
             still running"
        ))),
    }
}

/// Writes every row of column-only `table`'s row groups that some snapshot
/// sees, or may come to see, into its row files, for the statement of `tx`:
/// how many. The groups stay as they are.
pub(crate) async fn write_back<S: StorageIO>(table: &Table<S>, tx: u64) -> io::Result<u64> {
    if !table.schema.special.is_column_only() {
        return Ok(0);
    }
    let _mover = freeze_lock(&table.io_schema.get_name()).lock_owned().await;
    let _segment = held(table).await;
    refuse_older_layout(table).await?;
    refuse_undecided(table, &table.visibility_now_for(tx)).await?;
    let horizon = table.version_horizon();
    // What every snapshot there is, or will be, sees done.
    let settled = |by: u64| by == FROZEN_TX || horizon.is_reclaimable(false, FROZEN_TX, by);
    // Each group some snapshot sees, the stamps its rows are given, and who
    // deleted some of them. Decided under the state's lock: the rows take
    // long to write, and a sweep may let the outcomes be forgotten meanwhile.
    let groups: Vec<_> = {
        let mut state = table.columnar_changes.state.lock().await;
        state.load(table).await?;
        let kept = state.live().iter().filter_map(|g| {
            let dropped = g.dropped_tx.filter(|by| !horizon.aborted(*by));
            if horizon.aborted(g.created_tx) || dropped.is_some_and(settled) {
                return None;
            }
            let made = if settled(g.created_tx) { FROZEN_TX } else { g.created_tx };
            let marks = state.marks.get(&g.addr).map(|m| m.without(|by| horizon.aborted(by)));
            let marks: Vec<_> = marks.iter().flat_map(|m| m.sets()).map(|(by, rows)| (*by, rows.clone(), settled(*by))).collect();
            Some((g.clone(), made, dropped.unwrap_or(NO_TX), marks))
        });
        kept.collect()
    };
    let shape = RowShape::of(&table.schema.fields);
    if let Some(field) = left_out(shape.live.iter().map(|(f, _)| f), groups.iter().map(|(g, ..)| g)) {
        return Err(refuse_left_out(&table.schema.name, field));
    }
    let mut cell = Vec::new();
    let mut written = 0u64;
    for (g, made, dropped, marks) in &groups {
        // Who deleted each row: a row noted by itself was gone before the
        // group was dropped.
        let mut deleted = vec![*dropped; g.rows as usize];
        let mut gone = vec![false; g.rows as usize];
        for (by, rows, settled) in marks {
            for row in rows.iter() {
                deleted[row as usize] = *by;
                gone[row as usize] |= *settled;
            }
        }
        let bytes = read_group(&table.io_schema, g).await?;
        let columns = shape.columns(&bytes, g)?;
        drop(bytes);
        for i in (0..g.rows as usize).filter(|i| !gone[*i]) {
            // One statement may bring millions: it ends when it is told to.
            if written % 1024 == 0 {
                crate::core::cancel::step().await.map_err(|e| io::Error::other(e.as_str().to_string()))?;
            }
            let row = shape.row(&columns, i, &mut cell);
            table.insert_version_of_group(row, *made, deleted[i]).await.map_err(|e| io::Error::other(e.to_string()))?;
            written += 1;
        }
    }
    Ok(written)
}

/// Writes the manifest of a table that has no row group any more anew, when
/// it has records a server before 1.2.10 does not read: that one opens the
/// table, whatever kind it is by then.
pub(super) async fn start_anew<S: StorageIO>(io_schema: &Arc<S>, manifest: &Manifest) -> io::Result<()> {
    let man = io_schema.try_create_new(sidecar_name(&**io_schema, MAN_SUFFIX)).await?;
    match man.truncate_logged(0).await {
        Err(e) if e.kind() == io::ErrorKind::Unsupported => man.truncate(0).await?,
        cut => cut?,
    }
    drop(man);
    // No id is given twice: the last one stays on record.
    let mut last = manifest.next_id() - 1;
    if last == 0 {
        return Ok(());
    }
    let records = rewrite::filler(rewrite::LEAST_FILLER, &mut last).map_err(io::Error::other)?;
    State::default().write(io_schema, &records, &[]).await
}
