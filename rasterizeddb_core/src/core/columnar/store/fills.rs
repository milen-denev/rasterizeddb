//! What the rows a column-only table has are given for a column added with a
//! `DEFAULT`: the value is noted once in the manifest ([`group::Fill`]) and
//! no row group is written again, as PostgreSQL notes it in its catalogue.
//!
//! A group read into memory gets the column as if it had been written with
//! it: a chunk that says the one value, behind its own bytes
//! ([`GroupMeta::tail`]). Whoever reads a group reads it like the others,
//! statistics too, and a group written again has it as a column of its own.
//!
//! A note carries the transaction that added the column. A `ROLLBACK`, to a
//! savepoint as well, leaves the note without meaning ([`State::settle_fills`]),
//! and the sweep takes it back before the status log forgets that transaction.

use super::*;

impl State {
    /// Reads the groups anew when a transaction whose note is counted in them
    /// has come to nothing.
    pub(super) fn settle_fills(&mut self, horizon: &crate::core::vacuum::VersionHorizon) {
        if self.undecided.is_empty() {
            return;
        }
        if self.undecided.iter().any(|tx| horizon.aborted(*tx)) {
            self.groups = None;
            self.undecided.clear();
        } else {
            self.undecided.retain(|tx| !horizon.committed(*tx));
        }
    }

    /// Gives each of `groups` the columns it was written without and the
    /// notes have a value for.
    pub(super) fn fill_in(&mut self, groups: &mut [GroupMeta], horizon: &crate::core::vacuum::VersionHorizon) -> io::Result<()> {
        self.undecided.clear();
        if self.fills.is_empty() {
            return Ok(());
        }
        // The last word on each field.
        let mut last: Vec<&group::Fill> = Vec::new();
        for fill in self.fills.iter().filter(|f| !horizon.aborted(f.tx)) {
            last.retain(|f| f.field != fill.field);
            last.push(fill);
            if fill.tx != FROZEN_TX && !horizon.committed(fill.tx) && !self.undecided.contains(&fill.tx) {
                self.undecided.push(fill.tx);
            }
        }
        last.retain(|f| f.chunk.is_some());
        last.sort_by_key(|f| f.field);
        if last.is_empty() {
            return Ok(());
        }
        // Groups of as many rows that lack the same columns share the bytes.
        type Tail = (std::sync::Arc<Vec<u8>>, Vec<group::ChunkMeta>);
        let mut made: HashMap<(Vec<u64>, u32), Tail> = HashMap::new();
        for g in groups {
            let lacks: Vec<&&group::Fill> = last.iter().filter(|f| !g.fields.contains(&f.field)).collect();
            if lacks.is_empty() {
                continue;
            }
            let key = (lacks.iter().map(|f| f.field).collect::<Vec<u64>>(), g.rows);
            if !made.contains_key(&key) {
                let mut bytes = Vec::new();
                let mut columns = Vec::with_capacity(lacks.len());
                for fill in &lacks {
                    let one = fill.chunk.as_deref().unwrap_or_default();
                    let chunk = super::super::chunk::spread(one, g.rows).map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
                    columns.push(group::ChunkMeta {
                        offset: bytes.len() as u32,
                        len: chunk.bytes.len() as u32,
                        encoding: chunk.encoding,
                        stats: chunk.stats,
                    });
                    bytes.extend_from_slice(&chunk.bytes);
                }
                made.insert(key.clone(), (std::sync::Arc::new(bytes), columns));
            }
            let (bytes, columns) = &made[&key];
            let from = u32::try_from(g.seg_len).ok().filter(|n| n.checked_add(bytes.len() as u32).is_some());
            let from = from.ok_or_else(|| io::Error::other("a row group too large for an added column"))?;
            g.fields.extend(key.0);
            g.columns.extend(columns.iter().map(|c| group::ChunkMeta { offset: from + c.offset, ..c.clone() }));
            g.tail = Some(bytes.clone());
        }
        Ok(())
    }

    /// The notes a group on disk still needs.
    pub(super) fn fills_needed(&self) -> Vec<group::Fill> {
        let lacks = |field: u64| self.live().iter().any(|g| !g.fields[..g.stored()].contains(&field));
        self.fills.iter().filter(|f| lacks(f.field)).cloned().collect()
    }

    /// Whether the groups without field `field` have a value in it.
    fn has_value(&self, field: u64) -> bool {
        self.live().iter().any(|g| g.fields[g.stored()..].contains(&field))
    }

    /// Writes into `g`, a group about to be added, the NULLs of each column
    /// of `fields` it was made without and the notes have a value for. (Not
    /// of a field the table does not have: the number may be another
    /// column's later.)
    pub(super) fn say_null(&self, g: &mut Encoded, fields: &[SchemaField]) -> Result<(), String> {
        for fill in &self.fills {
            let Some(one) = fill.chunk.as_deref() else { continue };
            if g.fields.contains(&fill.field) || !fields.iter().any(|f| !f.is_deleted && f.write_order == fill.field) {
                continue;
            }
            let class = super::super::chunk::header(one)?.class;
            let mut column = ColumnBuilder::new(class, g.rows as usize);
            for _ in 0..g.rows {
                column.push(None)?;
            }
            let made = super::super::chunk::encode(class, &column.finish())?;
            let offset = u32::try_from(g.bytes.len()).map_err(|_| "row group over 4 GiB")?;
            g.columns.push(group::ChunkMeta { offset, len: made.bytes.len() as u32, encoding: made.encoding, stats: made.stats });
            g.fields.push(fill.field);
            g.bytes.extend_from_slice(&made.bytes);
        }
        Ok(())
    }
}

/// Whether a value of `len` bytes may be noted: as a column of the largest
/// group it is no more than a group holds.
pub fn may_note(len: usize) -> bool {
    len.saturating_mul(group::GROUP_ROWS) <= GROUP_BYTES
}

/// Notes, as `tx`, that the rows of `table`'s groups written without its
/// column `field` have the value of `row` in it, the one row encoded in
/// `row` (NULL when it has that); the caller holds the table in ACCESS
/// EXCLUSIVE. Nothing is written where nothing would read it.
pub async fn note<S: StorageIO>(table: &Table<S>, field: &SchemaField, row: Option<&Encoded>, tx: u64) -> io::Result<()> {
    let one = match row {
        None => None,
        Some(row) => {
            let at = row.fields.iter().position(|f| *f == field.write_order);
            let meta = at.map(|k| &row.columns[k]).filter(|_| row.rows == 1);
            let meta = meta.ok_or_else(|| io::Error::other(format!("no value for added column \"{}\"", field.name)))?;
            let from = meta.offset as usize;
            let chunk = row.bytes.get(from..from + meta.len as usize).ok_or_else(|| io::Error::other("a chunk lies outside its row group"))?;
            Some(chunk.to_vec()).filter(|_| meta.stats.nulls == 0)
        }
    };
    let _gate = table.compaction_gate.read().await;
    if table.is_retired() || !table.schema.special.is_column_only() {
        return Err(io::Error::other(format!("table \"{}\" changed while a column was added to it", table.schema.name)));
    }
    let mut state = table.columnar_changes.state.lock().await;
    state.load(table).await?;
    let lacks = state.live().iter().any(|g| !g.fields[..g.stored()].contains(&field.write_order));
    if !lacks || (one.is_none() && !state.has_value(field.write_order)) {
        return Ok(());
    }
    table.note_columnar_write(tx);
    let record = group::fill_record(&group::Fill { field: field.write_order, tx, chunk: one }).map_err(io::Error::other)?;
    state.write(&table.io_schema, &record, &[]).await?;
    // Read again with it.
    state.groups = None;
    Ok(())
}
