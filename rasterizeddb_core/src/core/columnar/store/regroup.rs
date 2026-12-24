//! An `UPDATE` of many rows of a column-only table, from row group to row
//! group: the rows are read out of the groups they are in, changed, and
//! written as new groups, without a stay in the row files. Brought out there,
//! changed, encoded and deleted again, a million rows took three times the
//! work of the same `UPDATE` of a row table.
//!
//! Which rows, and whether another transaction is in the way, was settled by
//! [`mark_out`] before: they are noted as deleted from their groups by the
//! statement's transaction, and the groups made here are added by the same
//! one. So a snapshot sees each row once, whatever becomes of the statement,
//! and a crash leaves what a `DELETE` and an `INSERT` of one transaction
//! leave.
//!
//! What is done row by row is not done here, and a statement that asks for it
//! goes through the row files (`Table::changes_groups`). Memory: one group's
//! columns, one group in the making, and [`ADDED_AT`] of encoded ones.

use super::*;

use crate::core::columnar::chunk;
use crate::core::row::row::{schema_id_of, Column as Cell, ColumnWritePayload, Row, RowWrite};
use crate::core::rql::expr::{columns_of, Expr};
use crate::core::rql::nullable;

/// 0: not asked yet; 1: on; 2: off.
static ON: std::sync::atomic::AtomicU8 = std::sync::atomic::AtomicU8::new(0);

/// Whether an `UPDATE` of many rows of a column-only table changes them from
/// row group to row group, or through the row files, as before 1.2.10
/// (`analytics.update_groups`, `RDB_COLUMN_ONLY_UPDATE_GROUPS=0` at start).
/// What is stored is the same either way.
pub fn enabled() -> bool {
    match ON.load(std::sync::atomic::Ordering::Relaxed) {
        1 => true,
        2 => false,
        _ => {
            let on = !std::env::var("RDB_COLUMN_ONLY_UPDATE_GROUPS").is_ok_and(|v| matches!(v.trim(), "0" | "off" | "false"));
            set_enabled(on);
            on
        }
    }
}

pub fn set_enabled(on: bool) {
    ON.store(if on { 1 } else { 2 }, std::sync::atomic::Ordering::Relaxed);
}

/// How many statements went this way, by table: for tests, which cannot tell
/// it from the answer.
#[cfg(test)]
pub static TAKEN: LazyLock<std::sync::Mutex<HashMap<String, u64>>> = LazyLock::new(Default::default);

/// The bytes of new groups that wait to be added at once.
const ADDED_AT: usize = 32 << 20;

/// Whether `taken` is of enough rows to be groups of their own, and only of
/// rows the statement changes. Fewer wait in the row files, or each small
/// `UPDATE` left a small group behind it.
pub(crate) fn worth<S: StorageIO>(table: &Table<S>, taken: &Taken) -> bool {
    let rows: u64 = taken.hits.as_slice().iter().map(|(_, hit)| hit.len() as u64).sum();
    taken.exact && rows > 0 && rows >= taken_at_once(table, None).min(MOVE_AT)
}

/// Where the assigned columns are in the row an `UPDATE` makes.
struct Assigned {
    /// The assigned columns and their NULL flags, no others.
    row: RowWrite,
    /// Of each live column: its place in `row` and its flag's; `None` for one
    /// that keeps its value.
    places: Vec<Option<(usize, Option<usize>)>>,
}

impl Assigned {
    fn of(fields: &[SchemaField], live: &[(SchemaField, Class)], updates: &[ColumnWritePayload], expressions: &[(u32, Expr)]) -> Assigned {
        let targets: std::collections::HashSet<u64> =
            updates.iter().map(|u| u64::from(u.write_order)).chain(expressions.iter().map(|(wo, _)| u64::from(*wo))).collect();
        let is_target = |f: &SchemaField| targets.contains(&f.write_order);
        let mut row = RowWrite { columns_writing_data: smallvec::SmallVec::new() };
        for f in fields.iter().filter(|f| !f.is_deleted) {
            let flag_of_one =
                || fields.iter().any(|b| is_target(b) && nullable::flag_field(&b.name, fields).is_some_and(|flag| flag.write_order == f.write_order));
            if is_target(f) || flag_of_one() {
                row.columns_writing_data.push(ColumnWritePayload {
                    data: Default::default(),
                    write_order: schema_id_of(f.write_order),
                    column_type: f.db_type.physical(),
                    size: f.size,
                });
            }
        }
        let place = |f: &SchemaField| row.columns_writing_data.iter().position(|c| u64::from(c.write_order) == f.write_order);
        let places = live
            .iter()
            .map(|(f, _)| {
                let at = place(f).filter(|_| is_target(f))?;
                Some((at, nullable::flag_field(&f.name, fields).and_then(place)))
            })
            .collect();
        Assigned { row, places }
    }

    /// The new value of the live column whose places are `at`; `None` for
    /// NULL.
    fn cell(&self, (at, flag): (usize, Option<usize>)) -> Option<&[u8]> {
        let cells = &self.row.columns_writing_data;
        let null = cells[at].column_type == DbType::NULL || flag.is_some_and(|f| nullable::flag_is_set(cells[f].data.into_slice()));
        (!null).then(|| cells[at].data.into_slice())
    }
}

/// A group in the making.
struct Piece {
    /// Of each live column; `None` for one whose chunk is taken as it is.
    builders: Vec<Option<ColumnBuilder>>,
    rows: usize,
    bytes: usize,
}

impl Piece {
    fn new(live: &[(SchemaField, Class)], made: impl Fn(usize) -> bool) -> Piece {
        let builders = live.iter().enumerate().map(|(k, (_, class))| made(k).then(|| ColumnBuilder::new(*class, 0))).collect();
        Piece { builders, rows: 0, bytes: 0 }
    }

    /// The piece as a group. The columns without a builder are those of `g`,
    /// whose bytes `from` has, and whose rows are all in the piece.
    fn encode(self, live: &[(SchemaField, Class)], from: Option<(&GroupMeta, &[u8])>) -> Result<Encoded, String> {
        let mut bytes: Vec<u8> = Vec::new();
        let mut columns = Vec::with_capacity(live.len());
        let mut fields = Vec::with_capacity(live.len());
        for ((f, class), builder) in live.iter().zip(self.builders) {
            let offset = u32::try_from(bytes.len()).map_err(|_| "row group over 4 GiB")?;
            if let Some(builder) = builder {
                let made = chunk::encode(*class, &builder.finish())?;
                columns.push(group::ChunkMeta { offset, len: made.bytes.len() as u32, encoding: made.encoding, stats: made.stats });
                bytes.extend_from_slice(&made.bytes);
            } else {
                let (g, all) = from.ok_or("a column has no values")?;
                // (A column the group was written without reads NULL, in the
                // new one too.)
                let Some(k) = g.fields.iter().position(|o| *o == f.write_order) else { continue };
                let meta = &g.columns[k];
                let at = meta.offset as usize;
                let kept = all.get(at..at + meta.len as usize).ok_or("a chunk lies outside its row group")?;
                chunk::verify(kept)?;
                let header = chunk::header(kept)?;
                if header.rows != self.rows || !chunk::class_holds(*class, header.class) {
                    return Err(format!("the chunk of column {} is not of its row group", f.name));
                }
                columns.push(group::ChunkMeta { offset, len: meta.len, encoding: meta.encoding, stats: meta.stats.clone() });
                bytes.extend_from_slice(kept);
            }
            fields.push(f.write_order);
        }
        Ok(Encoded::from_parts(bytes, columns, self.rows as u32, fields))
    }
}

/// Whether the cells of `class` are all of a few bytes, so that a group's
/// rows given new ones are no more than a group holds.
fn is_short(class: Class) -> bool {
    match class {
        Class::Int { .. } => true,
        // (A NUMERIC of no declared precision may have any number of digits.)
        Class::Fixed(width) => width as usize <= 16,
        Class::Var => false,
    }
}

/// New groups on their way into the table.
struct Ready {
    groups: Vec<Encoded>,
    bytes: usize,
    held: crate::core::cancel::Holds,
}

impl Ready {
    async fn put<S: StorageIO>(&mut self, table: &Table<S>, g: Encoded, tx: u64) -> io::Result<()> {
        self.bytes += g.bytes.len();
        self.held.more(g.bytes.len() as u64).map_err(|e| io::Error::other(e.as_str()))?;
        self.groups.push(g);
        if self.bytes >= ADDED_AT { self.add(table, tx).await } else { Ok(()) }
    }

    async fn add<S: StorageIO>(&mut self, table: &Table<S>, tx: u64) -> io::Result<()> {
        // (As in `append`: a value of a `SERIAL` counter, before its row.)
        table.cover_serials().await?;
        add(table, std::mem::take(&mut self.groups), tx, false).await?;
        self.held.less(std::mem::take(&mut self.bytes) as u64);
        Ok(())
    }
}

/// Writes the rows of `taken`, which `tx` has deleted from their groups, as
/// new groups of column-only `table`, with what `updates` and `expressions`
/// assign them (`Table::assign_to`): how many.
pub(crate) async fn change<S: StorageIO>(
    table: &Table<S>,
    taken: &mut Taken,
    updates: &[ColumnWritePayload],
    expressions: &[(u32, Expr)],
    tx: u64,
) -> io::Result<u64> {
    #[cfg(test)]
    TAKEN.lock().unwrap().entry(table.schema.name.clone()).and_modify(|n| *n += 1).or_insert(1);
    let live = taken.shape.live.clone();
    let most = rows_most_of(table);
    let mut new = Assigned::of(&table.schema.fields, &live, updates, expressions);
    // What the expressions read of a row, with the flags and keys beside it.
    let mut read = vec![false; live.len()];
    let mut asked = RowShape::of(&table.schema.fields);
    for f in expressions.iter().flat_map(|(_, e)| columns_of(e)) {
        // (By the shape: a comparison may read the key beside a column.)
        let from = asked.all.iter().find(|(a, _)| a.write_order == f.write_order).map(|(_, from)| from);
        if let Some(FromGroup::Column(k) | FromGroup::IsNull(k) | FromGroup::Key(k, _)) = from {
            read[*k] = true;
        }
    }
    asked.all.retain(|(f, from)| match from {
        FromGroup::Column(k) | FromGroup::IsNull(k) | FromGroup::Key(k, _) => read[*k],
        FromGroup::Nothing => !f.is_deleted,
    });
    let all_short = live.iter().zip(&new.places).all(|((_, class), place)| place.is_none() || is_short(*class));
    let broken = |e: String| io::Error::new(io::ErrorKind::InvalidData, format!("{}: {e}", table.schema.name));

    let mut ready = Ready { groups: Vec::new(), bytes: 0, held: crate::core::cancel::Holds::new() };
    let fresh = || Piece::new(&live, |_| true);
    let mut piece = fresh();
    let (mut n, mut computed) = (0u64, false);
    let mut cell = Vec::new();
    let mut row = Row::default();
    while let Some((g, hit)) = taken.hits.next() {
        let bytes = read_group(&table.io_schema, &g).await?;
        // A group all of whose rows are changed is made again beside its
        // other columns, which stay as they are encoded.
        let large = |rows: usize| rows * 2 >= most;
        let beside = all_short
            && hit.len() == g.rows as usize
            && g.rows as usize <= most
            && large(g.rows as usize)
            && (piece.rows == 0 || large(piece.rows));
        if beside {
            if piece.rows > 0 {
                let full = std::mem::replace(&mut piece, fresh()).encode(&live, None).map_err(broken)?;
                ready.put(table, full, tx).await?;
            }
            piece = Piece::new(&live, |k| new.places[k].is_some());
        }
        let mut columns: Vec<Option<Column>> = Vec::with_capacity(live.len());
        for (k, (f, _)) in live.iter().enumerate() {
            let wanted = read[k] || !beside && new.places[k].is_none();
            columns.push(match g.fields.iter().position(|o| *o == f.write_order) {
                Some(at) if wanted => Some(group::decode_column(&bytes, &g.columns[at]).map_err(broken)?),
                _ => None,
            });
        }
        for i in (0..g.rows as usize).filter(|i| hit.contains(*i as u32)) {
            if n % 1024 == 0 {
                crate::core::cancel::step().await.map_err(|e| io::Error::other(e.as_str()))?;
            }
            // (Constants alone are the same for every row.)
            if !expressions.is_empty() || !computed {
                row.columns.clear();
                row.columns.extend(asked.row(&columns, i, &mut cell).columns_writing_data.into_iter().map(|c| Cell {
                    schema_id: c.write_order,
                    data: c.data,
                    column_type: c.column_type,
                }));
                let whole = |new: &RowWrite| whole_row(&taken.shape, &bytes, &g, i, new);
                table.assign_to(&row, &mut new.row, updates, expressions, Some(&whole))?;
                computed = true;
            }
            for (k, ((f, class), builder)) in live.iter().zip(&mut piece.builders).enumerate() {
                let Some(builder) = builder else { continue };
                let value = match new.places[k] {
                    Some(places) => new.cell(places),
                    None => {
                        cell.clear();
                        let present = columns[k].as_ref().is_some_and(|c| chunk_cell(*class, c, i, &mut cell));
                        present.then_some(cell.as_slice())
                    }
                };
                piece.bytes += value.map_or(0, |v| v.len());
                builder.push(value).map_err(|e| broken(format!("{}: {e}", f.name)))?;
            }
            piece.rows += 1;
            n += 1;
            if !beside && (piece.rows >= most || piece.bytes >= GROUP_BYTES) {
                let full = std::mem::replace(&mut piece, fresh()).encode(&live, None).map_err(broken)?;
                ready.put(table, full, tx).await?;
            }
        }
        if beside {
            let whole = std::mem::replace(&mut piece, fresh()).encode(&live, Some((&*g, bytes.as_slice()))).map_err(broken)?;
            ready.put(table, whole, tx).await?;
        }
    }
    if piece.rows > 0 {
        ready.put(table, piece.encode(&live, None).map_err(broken)?, tx).await?;
    }
    ready.add(table, tx).await?;
    Ok(n)
}

/// Row `i` of the group `g` in `bytes`, every column of it, with the cells
/// `new` has instead of its own: for a refusal that shows the row. One of no
/// columns when the group cannot be read.
fn whole_row(shape: &RowShape, bytes: &[u8], g: &GroupMeta, i: usize, new: &RowWrite) -> RowWrite {
    let Ok(columns) = shape.columns(bytes, g) else {
        return RowWrite { columns_writing_data: smallvec::SmallVec::new() };
    };
    let mut row = shape.row(&columns, i, &mut Vec::new());
    for c in row.columns_writing_data.iter_mut() {
        if let Some(n) = new.columns_writing_data.iter().find(|n| n.write_order == c.write_order) {
            c.data = n.data.clone();
            c.column_type = n.column_type.clone();
            c.size = n.size;
        }
    }
    row
}

#[cfg(test)]
mod tests {
    use super::*;

    fn field(name: &str, db_type: DbType, size: u32, write_order: u64) -> SchemaField {
        SchemaField::new(name.to_string(), db_type, size, 0, write_order, false)
    }

    fn payload(write_order: u32, bytes: &[u8]) -> ColumnWritePayload {
        let mut data = crate::memory_pool::MEMORY_POOL.acquire(bytes.len());
        data.into_slice_mut().copy_from_slice(bytes);
        ColumnWritePayload { data, write_order, column_type: DbType::I64, size: bytes.len() as u32 }
    }

    #[test]
    fn an_assigned_column_is_found_with_its_flag() {
        let fields = vec![
            field("a", DbType::I64, 8, 0),
            field("b", DbType::I64, 8, 1),
            field("__null_b", DbType::BOOL, 1, 2),
            field("c", DbType::STRING, 0, 3),
        ];
        let live = group_fields(&fields);
        assert_eq!(live.len(), 3, "the flag is no column of a group");
        let mut new = Assigned::of(&fields, &live, &[payload(1, &[0; 8])], &[(1, Expr::Null)]);
        assert_eq!(new.places, [None, Some((0, Some(1))), None]);
        assert_eq!(new.row.columns_writing_data.len(), 2);
        let mut set = |at: usize, bytes: &[u8]| {
            let mut data = crate::memory_pool::MEMORY_POOL.acquire(bytes.len());
            data.into_slice_mut().copy_from_slice(bytes);
            new.row.columns_writing_data[at].data = data;
        };
        set(0, &7i64.to_le_bytes());
        set(1, &nullable::flag_bytes(false));
        assert_eq!(new.cell((0, Some(1))), Some(&7i64.to_le_bytes()[..]));
        new.row.columns_writing_data[1].data = payload(2, &nullable::flag_bytes(true)).data;
        assert_eq!(new.cell((0, Some(1))), None);
    }

    #[test]
    fn a_column_that_keeps_its_values_keeps_its_chunk() {
        let live = group_fields(&[field("a", DbType::I64, 8, 0), field("b", DbType::I64, 8, 1), field("late", DbType::I64, 8, 2)]);
        let old = &live[..2];
        let mut first = Piece::new(old, |_| true);
        for i in 0..300i64 {
            for b in first.builders.iter_mut().flatten() {
                b.push(Some(&(i * 3).to_le_bytes())).unwrap();
            }
            first.rows += 1;
        }
        let first = first.encode(old, None).unwrap();
        let g = GroupMeta {
            id: 0,
            addr: 0,
            seg_offset: 0,
            seg_len: first.bytes.len() as u64,
            rows: first.rows,
            created_tx: 2,
            dropped_tx: None,
            first_slot: 0,
            slots: 300,
            changed: false,
            fields: first.fields.clone(),
            columns: first.columns.clone(),
            tail: None,
        };
        let mut again = Piece::new(&live, |k| k == 0);
        for _ in 0..300 {
            again.builders[0].as_mut().unwrap().push(Some(&5i64.to_le_bytes())).unwrap();
            again.rows += 1;
        }
        let made = again.encode(&live, Some((&g, first.bytes.as_slice()))).unwrap();
        // The column added since is in neither.
        assert_eq!((made.rows, made.fields.clone()), (300, vec![0, 1]));
        assert_eq!(group::decode_column(&made.bytes, &made.columns[1]), group::decode_column(&first.bytes, &first.columns[1]));
        assert_eq!(group::decode_column(&made.bytes, &made.columns[0]).unwrap().data, Data::Int(vec![5; 300]));
        // Of another number of rows, its chunk is not taken.
        let mut short = Piece::new(&live, |k| k == 0);
        short.builders[0].as_mut().unwrap().push(Some(&5i64.to_le_bytes())).unwrap();
        short.rows = 1;
        assert!(short.encode(&live, Some((&g, first.bytes.as_slice()))).is_err());
    }

    #[test]
    fn only_short_cells_are_changed_beside_the_others() {
        assert!(is_short(Class::Int { width: 8, signed: true, big_endian: false }));
        assert!(is_short(Class::Fixed(8)) && is_short(Class::Fixed(16)));
        assert!(!is_short(Class::Var));
        assert!(!is_short(Class::Fixed(crate::core::value_codec::NUMERIC_OWN_SCALE_SIZE as u16)));
    }
}
