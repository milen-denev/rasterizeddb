//! What a row of a column-only table holds, in sixteen bytes: how a member
//! of a Raft group names a row to the others.
//!
//! A table without a key has nothing else to name a row by, and where a
//! member keeps it says nothing to another, which moves and merges for
//! itself. So the digest is of names and values alone: of each column that
//! holds one, in the order of their names, the name and the cell's bytes. A
//! NULL adds nothing, whether a flag says it, the cell's type, or a row
//! group written before there was the column. Two rows with one digest are
//! equal, and which of them goes is all the same.
//!
//! The bytes are those a row file keeps and a row group gives back
//! (`chunk::cell_bytes`), so both give one answer. `1.5` and `1.50` are two
//! values here, `0.0` and `-0.0` as well: they print apart. The blanks
//! behind a `character(n)` are none of its value.

use std::collections::HashMap;

use super::chunk::Column;
use super::types::{self, Class};
use crate::core::db_type::DbType;
use crate::core::fips::Sha256;
use crate::core::row::schema::SchemaField;
use crate::core::rql::type_modifier::TextTypmod;

/// A row, by its values.
pub type Digest = [u8; 16];

/// The smallest and the largest value named rows have in a whole-number
/// column that is NULL in none of them: what tells most row groups, and most
/// rows of the others, that none of them is there.
///
/// The column's name, the least and the most.
pub type Bound = (String, i128, i128);

/// Columns bounds are kept of.
const BOUNDS_MOST: usize = 8;

struct Part {
    name: String,
    class: Class,
    /// Blanks behind its text are not of its value.
    blank: bool,
    /// Where it is in `store::group_fields`.
    place: usize,
}

/// How the rows of one table, as its schema is now, are digested.
pub struct Digester {
    /// By name.
    parts: Vec<Part>,
    /// A cell's column (by its place in `parts`), and whether it is that
    /// column's NULL flag.
    by_id: HashMap<u32, (usize, bool)>,
}

impl Digester {
    pub fn of(fields: &[SchemaField]) -> Digester {
        let live = super::store::group_fields(fields);
        let id = |f: &SchemaField| crate::core::row::row::schema_id_of(f.write_order);
        let mut order: Vec<usize> = (0..live.len()).collect();
        order.sort_by(|a, b| live[*a].0.name.cmp(&live[*b].0.name));
        let mut by_id = HashMap::with_capacity(live.len() * 2);
        let mut parts = Vec::with_capacity(live.len());
        for (at, place) in order.into_iter().enumerate() {
            let (field, class) = &live[place];
            by_id.insert(id(field), (at, false));
            if let Some(flag) = crate::core::rql::nullable::flag_field(&field.name, fields) {
                by_id.insert(id(flag), (at, true));
            }
            parts.push(Part {
                name: field.name.clone(),
                class: *class,
                blank: matches!(field.text_typmod(), Some(TextTypmod::Bpchar(_))),
                place,
            });
        }
        Digester { parts, by_id }
    }

    /// The digest of a row of `n` stored cells: `cell` gives each one's
    /// column id, its bytes and whether it is a NULL by its type.
    pub fn row<'a>(&self, n: usize, cell: impl Fn(usize) -> (u32, &'a [u8], bool), bounds: Option<&mut Bounds>) -> Digest {
        // (As `store::Cells` reads a row on its way into a group.)
        let mut at: Vec<Option<usize>> = vec![None; self.parts.len()];
        let mut null = vec![false; self.parts.len()];
        for k in 0..n {
            let (id, data, _) = cell(k);
            match self.by_id.get(&id) {
                Some((i, false)) => _ = at[*i].get_or_insert(k),
                Some((i, true)) => null[*i] |= crate::core::rql::nullable::flag_is_set(data),
                None => {}
            }
        }
        self.digest(bounds, |i, out| {
            let Some((_, data, false)) = at[i].filter(|_| !null[i]).map(&cell) else { return false };
            out.extend_from_slice(data);
            true
        })
    }

    /// The digest of row `row` of a row group: `columns` are the group's, as
    /// `store::group_fields` orders them, `None` for one it was written
    /// without.
    pub fn grouped(&self, columns: &[Option<Column>], row: usize, bounds: Option<&mut Bounds>) -> Digest {
        self.digest(bounds, |i, out| {
            let part = &self.parts[i];
            columns[part.place].as_ref().is_some_and(|c| super::chunk::cell_bytes(part.class, c, row, out))
        })
    }

    /// `value` adds the bytes of column `i` to what it is given, or says
    /// that it is NULL.
    fn digest(&self, mut bounds: Option<&mut Bounds>, value: impl Fn(usize, &mut Vec<u8>) -> bool) -> Digest {
        let mut hash = Sha256::new();
        let mut cell = Vec::new();
        for (i, part) in self.parts.iter().enumerate() {
            cell.clear();
            let there = value(i, &mut cell);
            if let Some(bounds) = bounds.as_deref_mut() {
                bounds.note(i, part, there.then_some(cell.as_slice()));
            }
            if !there {
                continue;
            }
            // (Blanks alone: a tab or a line's end there is of its value.)
            let blanks = if part.blank { cell.iter().rev().take_while(|b| **b == b' ').count() } else { 0 };
            let bytes = &cell[..cell.len() - blanks];
            hash.update(&(part.name.len() as u32).to_le_bytes());
            hash.update(part.name.as_bytes());
            hash.update(&(bytes.len() as u64).to_le_bytes());
            hash.update(bytes);
        }
        if let Some(bounds) = bounds {
            bounds.rows += 1;
        }
        let mut digest = [0; 16];
        digest.copy_from_slice(&hash.finalize()[..16]);
        digest
    }

    /// `bounds`, each with the place its column has in a row group. One
    /// whose column is no whole number here bounds nothing.
    pub(crate) fn placed<'b>(&self, bounds: &'b [Bound]) -> Vec<(usize, &'b Bound)> {
        bounds
            .iter()
            .filter_map(|b| {
                let part = self.parts.iter().find(|p| p.name == b.0)?;
                matches!(part.class, Class::Int { .. }).then_some((part.place, b))
            })
            .collect()
    }
}

/// [`Bound`]s in the making.
#[derive(Default)]
pub struct Bounds {
    rows: u64,
    /// By the column's place among the digester's; `None` once a row had no
    /// value there.
    of: Vec<(usize, String, Option<(i128, i128)>)>,
}

impl Bounds {
    fn note(&mut self, i: usize, part: &Part, cell: Option<&[u8]>) {
        let Class::Int { width, signed, big_endian } = part.class else { return };
        let at = match self.of.iter().position(|(at, _, _)| *at == i) {
            Some(at) => at,
            None if self.rows == 0 && self.of.len() < BOUNDS_MOST => {
                self.of.push((i, part.name.clone(), None));
                self.of.len() - 1
            }
            None => return,
        };
        let first = self.rows == 0;
        let range = &mut self.of[at].2;
        let value = cell.filter(|c| c.len() == width as usize).map(|c| types::to_int(c, width, signed, big_endian));
        *range = match (value, *range) {
            (Some(v), None) if first => Some((v, v)),
            (Some(v), Some((least, most))) => Some((least.min(v), most.max(v))),
            _ => None,
        };
    }

    pub fn finish(self) -> Vec<Bound> {
        self.of
            .into_iter()
            .filter_map(|(_, column, range)| range.map(|(least, most)| (column, least, most)))
            .collect()
    }
}

/// Whether a stored cell's type says that it is a NULL.
pub fn is_null(column_type: &DbType) -> bool {
    *column_type == DbType::NULL
}

#[cfg(test)]
mod tests {
    use super::super::chunk::ColumnBuilder;
    use super::*;

    fn fields() -> Vec<SchemaField> {
        let field = |name: &str, ty: DbType, size: u32, at: u64| SchemaField::new(name.to_string(), ty, size, 0, at, false);
        let mut blank = field("c", DbType::STRING, 0, 2);
        blank.set_text_typmod(Some(TextTypmod::Bpchar(5)));
        vec![field("n", DbType::I32, 4, 0), field("b", DbType::STRING, 0, 1), blank]
    }

    fn int(v: i128) -> Vec<u8> {
        let Class::Int { width, big_endian, .. } = types::class_of(&DbType::I32) else { panic!("INT is no whole number") };
        let mut out = Vec::new();
        types::from_int(v, width, big_endian, &mut out);
        out
    }

    /// A row's digest from cells `(write order, bytes)`, in the order given.
    fn of(fields: &[SchemaField], cells: &[(u32, Vec<u8>)], bounds: Option<&mut Bounds>) -> Digest {
        Digester::of(fields).row(cells.len(), |k| (cells[k].0, cells[k].1.as_slice(), false), bounds)
    }

    /// Breaks when a digest depends on where the cells are, or when two rows
    /// that differ have one.
    #[test]
    fn a_row_is_its_names_and_values() {
        let f = fields();
        let row = |n, b: &str, c: &str| vec![(0, int(n)), (1, b.as_bytes().to_vec()), (2, c.as_bytes().to_vec())];
        let first = of(&f, &row(1, "a", "x"), None);
        let mut turned = row(1, "a", "x");
        turned.reverse();
        assert_eq!(first, of(&f, &turned, None));
        let mut moved = f.clone();
        moved.reverse();
        assert_eq!(first, of(&moved, &row(1, "a", "x"), None));
        for other in [row(2, "a", "x"), row(1, "b", "x"), row(1, "ax", ""), row(1, "", "ax"), row(1, "a ", "x"), row(1, "a", "x\n")] {
            assert_ne!(first, of(&f, &other, None), "{other:?}");
        }
        // The blanks of a character(n) are none of its value.
        assert_eq!(first, of(&f, &row(1, "a", "x   "), None));
        // A value that is not there is NULL, and no empty text.
        let null = of(&f, &[(0, int(1)), (2, b"x".to_vec())], None);
        assert_ne!(null, of(&f, &row(1, "", "x"), None));
        // A column added since, which the row has no value in.
        let mut more = f.clone();
        more.push(SchemaField::new("a".to_string(), DbType::I32, 4, 0, 3, false));
        assert_eq!(first, of(&more, &row(1, "a", "x"), None));
    }

    /// Breaks when a row group gives a row another digest than the row files.
    #[test]
    fn a_row_group_and_the_row_files_agree() {
        let f = fields();
        let live = super::super::store::group_fields(&f);
        let rows: Vec<[Option<Vec<u8>>; 3]> = vec![
            [Some(int(-5)), Some(b"a".to_vec()), Some(b"x  ".to_vec())],
            [Some(int(i32::MAX as i128)), None, Some(Vec::new())],
            [Some(int(0)), Some(Vec::new()), None],
        ];
        let columns: Vec<Option<Column>> = live
            .iter()
            .map(|(field, class)| {
                let mut b = ColumnBuilder::new(*class, rows.len());
                for row in &rows {
                    b.push(row[field.write_order as usize].as_deref()).unwrap();
                }
                Some(b.finish())
            })
            .collect();
        let digester = Digester::of(&f);
        let (mut one, mut other) = (Bounds::default(), Bounds::default());
        for (i, row) in rows.iter().enumerate() {
            let cells: Vec<(u32, Vec<u8>)> = (0..3).filter_map(|k| Some((k as u32, row[k].clone()?))).collect();
            assert_eq!(digester.grouped(&columns, i, Some(&mut one)), of(&f, &cells, Some(&mut other)), "row {i}");
        }
        let bounds = one.finish();
        assert_eq!(bounds, [("n".to_string(), -5, i32::MAX as i128)]);
        assert_eq!(bounds, other.finish());
    }

    /// Breaks when a column that is NULL in one of the rows bounds the others:
    /// that row would not be found.
    #[test]
    fn a_column_with_a_null_bounds_nothing() {
        let f = fields();
        let mut bounds = Bounds::default();
        of(&f, &[(0, int(3))], Some(&mut bounds));
        of(&f, &[(1, b"a".to_vec())], Some(&mut bounds));
        of(&f, &[(0, int(4))], Some(&mut bounds));
        assert!(bounds.finish().is_empty());
    }
}
