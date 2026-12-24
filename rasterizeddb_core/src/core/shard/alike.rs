//! Rows of a table without a key, each as the member that deleted it had it,
//! found in one look through the table.
//!
//! An entry of the Raft group names such a row by all it holds
//! ([`RowAsWritten`]). Looked for one by one, each costs a look through the
//! whole table, and an UPDATE of all its rows the square of them.
//!
//! [`RowAsWritten`]: crate::core::row::identifying_key::RowAsWritten

use std::collections::HashMap;
use std::hash::{BuildHasher, RandomState};

use smallvec::SmallVec;

use super::capture::Image;
use crate::core::row::identifying_key::cells_as_written;
use crate::core::row::row::Row;
use crate::core::row::schema::TableSchema;
use crate::core::rql::nullable;

/// What a row holds in each column, `None` for a NULL: rows are alike when
/// these are, so a NULL is not the empty value it is kept as, and 1.0 is not
/// 1.00.
type Held<'a> = SmallVec<[Option<&'a [u8]>; 32]>;

const NONE: u32 = u32::MAX;

/// The rows still to be found. Of rows that are alike, one is as good as
/// another.
pub(crate) struct Alike<'a> {
    /// Of each column its write order, and its NULL flag's.
    cells: Vec<(u64, Option<u64>)>,
    rows: &'a [&'a Image],
    /// By digest the last of `rows` that has it, and by row the one before
    /// it: a list each would take more memory than the rows' digests.
    last: HashMap<u64, u32>,
    before: Vec<u32>,
    hasher: RandomState,
    /// Where the columns lay in the image and the row looked at before.
    in_image: Vec<[usize; 2]>,
    in_row: Vec<[usize; 2]>,
    left: usize,
}

impl<'a> Alike<'a> {
    pub(crate) fn of(schema: &TableSchema, rows: &'a [&'a Image]) -> Result<Alike<'a>, String> {
        let cells = cells_as_written(schema);
        let many = u32::try_from(rows.len()).ok().filter(|n| *n < NONE);
        let many = many.ok_or_else(|| format!("{}: an entry deletes {} rows, which is too many", schema.name, rows.len()))?;
        let mut alike = Alike {
            in_image: vec![[0; 2]; cells.len()],
            in_row: vec![[0; 2]; cells.len()],
            cells,
            rows,
            last: HashMap::with_capacity(rows.len()),
            before: vec![NONE; rows.len()],
            hasher: RandomState::new(),
            left: rows.len(),
        };
        for at in 0..many {
            let held = held_by_image(&alike.cells, &mut alike.in_image, rows[at as usize]).ok_or_else(|| {
                format!("{}: the image of a deleted row lacks a column (schemas diverged)", schema.name)
            })?;
            let digest = alike.hasher.hash_one(&held);
            if let Some(before) = alike.last.insert(digest, at) {
                alike.before[at as usize] = before;
            }
        }
        Ok(alike)
    }

    /// How many are not found yet.
    pub(crate) fn left(&self) -> usize {
        self.left
    }

    /// Whether `row`, read whole, is one of them. It is taken off then.
    pub(crate) fn take(&mut self, row: &Row) -> bool {
        let of = |k: usize| u64::from(row.columns[k].schema_id);
        let bytes = |k: usize| row.columns[k].data.into_slice();
        let Some(held) = held(&self.cells, &mut self.in_row, row.columns.len(), of, bytes) else { return false };
        let digest = self.hasher.hash_one(&held);
        let (mut after, mut at) = (NONE, self.last.get(&digest).copied().unwrap_or(NONE));
        while at != NONE {
            let before = self.before[at as usize];
            if held_by_image(&self.cells, &mut self.in_image, self.rows[at as usize]).as_ref() == Some(&held) {
                match (after, before) {
                    (NONE, NONE) => drop(self.last.remove(&digest)),
                    (NONE, _) => drop(self.last.insert(digest, before)),
                    _ => self.before[after as usize] = before,
                }
                self.left -= 1;
                return true;
            }
            (after, at) = (at, before);
        }
        false
    }
}

fn held_by_image<'r>(cells: &[(u64, Option<u64>)], lay: &mut [[usize; 2]], image: &'r Image) -> Option<Held<'r>> {
    held(cells, lay, image.len(), |k| u64::from(image[k].0), |k| image[k].2.as_slice())
}

/// What a row of `n` columns holds, `of` and `bytes` telling a column's write
/// order and value. `None` when it lacks one of `cells`. `lay`: where each was
/// in the row before this one, and most likely is in this.
fn held<'r>(
    cells: &[(u64, Option<u64>)],
    lay: &mut [[usize; 2]],
    n: usize,
    of: impl Fn(usize) -> u64,
    bytes: impl Fn(usize) -> &'r [u8],
) -> Option<Held<'r>> {
    let find = |wanted: u64, lay: &mut usize| -> Option<&'r [u8]> {
        if *lay >= n || of(*lay) != wanted {
            *lay = (0..n).find(|k| of(*k) == wanted)?;
        }
        Some(bytes(*lay))
    };
    let mut held = Held::with_capacity(cells.len());
    for ((column, flag), [value_at, flag_at]) in cells.iter().zip(lay) {
        let null = flag.and_then(|flag| find(flag, flag_at)).is_some_and(nullable::flag_is_set);
        held.push(if null { None } else { Some(find(*column, value_at)?) });
    }
    Some(held)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::core::db_type::DbType;
    use crate::core::row::row::Column;
    use crate::core::row::schema::SchemaField;

    /// Breaks when a row is found twice for one it is named by, a NULL is
    /// taken for the 0 it is kept as, or one of several alike is lost.
    #[test]
    fn each_named_row_is_found_once() {
        let mut schema = TableSchema::new("t".to_string(), false);
        schema.fields.push(SchemaField::new("a".into(), DbType::I32, 4, 0, 0, false));
        schema.fields.push(SchemaField::new("__null_a".into(), DbType::BOOL, 1, 0, 1, false));
        schema.fields.push(SchemaField::new("s".into(), DbType::STRING, 0, 0, 2, false));
        let image = |a: i32, null: u8, s: &str| -> Image {
            vec![(0, DbType::I32.to_byte(), a.to_le_bytes().to_vec()), (1, DbType::BOOL.to_byte(), vec![null]), (2, DbType::STRING.to_byte(), s.into())]
        };
        // The columns of a row need not stand as those of an image do.
        let row = |a: i32, null: u8, s: &str| {
            let mut row = Row::default();
            for (wo, ty, bytes) in image(a, null, s).into_iter().rev() {
                row.columns.push(Column {
                    schema_id: wo,
                    data: crate::memory_pool::MemoryBlock::from_vec(bytes),
                    column_type: DbType::from_byte(ty),
                });
            }
            row
        };
        let images = [image(0, 0, "x"), image(0, 1, "x"), image(7, 0, ""), image(0, 0, "x"), image(0, 0, "x")];
        let named: Vec<&Image> = images.iter().collect();
        let mut alike = Alike::of(&schema, &named).unwrap();
        assert!(!alike.take(&row(1, 0, "x")) && !alike.take(&row(0, 0, "X")));
        assert!(alike.take(&row(0, 1, "x")) && !alike.take(&row(0, 1, "x")));
        // (Whatever a NULL is kept as.)
        assert!(!alike.take(&row(9, 1, "x")));
        for left in (1..4).rev() {
            assert!(alike.take(&row(0, 0, "x")));
            assert_eq!(alike.left(), left);
        }
        assert!(!alike.take(&row(0, 0, "x")));
        assert!(alike.take(&row(7, 0, "")));
        assert_eq!(alike.left(), 0);
        let short: Image = images[0][..1].to_vec();
        assert!(Alike::of(&schema, &[&short]).is_err());
    }
}
