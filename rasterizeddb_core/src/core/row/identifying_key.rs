//! The columns that identify one row (sharding-plan.md B0.3).
//!
//! Moved out of the executor so storage-level paths (a shard's apply loop, a
//! tenant move) can address rows by primary key with the same bytes the
//! executor locks and deduplicates by. The SQL side (the write-back
//! predicate and its literals) stays in `rql::executor`.

/// The columns that identify one row, for the statements that need to name
/// rows they have already chosen (`docs/partitioning.md` §1b).
///
/// `FOR UPDATE` locks a row by them, a writer checks the same lock, and
/// `UPDATE … FROM` and `DELETE … USING` write each joined row back by them.
/// Only an inline `UNIQUE` used to count, so a table whose key is written
/// `PRIMARY KEY` or as a table-level `UNIQUE (id)` — the ordinary way an ORM
/// emits one — was refused as having no unique column at all, though it
/// plainly had one. And only one column counted, so a composite key, which is
/// the only kind a partitioned table has (every unique key holds every
/// partition-key column), refused all four statements.
pub(crate) struct IdentifyingKey {
    /// In the key's declared order, which is the order the framed tuple and
    /// the write-back predicate use.
    pub(crate) fields: Vec<crate::core::row::schema::SchemaField>,
    /// Each field's declared `NUMERIC` scale (`type_modifier::scale_of`),
    /// the scale every key cell this is given is at.
    pub(crate) scales: Vec<u32>,
    /// The whole row standing in for a key ([`whole_row_key`]): a NULL cell
    /// is a value it names (`IS NULL`), and every row equal in every column
    /// is named at once.
    pub(crate) whole_row: bool,
    /// Of each field, whether equal values of it may be written otherwise
    /// (`1.0` and `1.00`, `x` and `X` of a case-insensitive column), and the
    /// row is to be named by how its own is written. Empty when none is.
    pub(crate) spelled: Vec<bool>,
}

/// What [`IdentifyingKey::row_key`] says of a row whose key holds a NULL,
/// before the column's name and after it.
const NULL_KEY: (&str, &str) = ("a row whose key column '", "' is NULL cannot be identified by its key");

/// Whether `error` is that a row's key holds a NULL.
pub(crate) fn is_null_key(error: &str) -> bool {
    error.starts_with(NULL_KEY.0) && error.ends_with(NULL_KEY.1)
}

impl IdentifyingKey {
    /// Whether every row of `schema` has a key: not where a `UNIQUE` column
    /// that may be NULL is all there is ([`declared_key`]).
    pub(crate) fn names_every_row(&self, schema: &crate::core::row::schema::TableSchema) -> bool {
        self.fields.iter().all(|f| !crate::core::rql::nullable::is_nullable(&f.name, &schema.fields))
            || crate::core::rql::unique_key::primary_key_of(schema)
                .is_some_and(|pk| self.fields.iter().all(|f| pk.columns.iter().any(|c| c.eq_ignore_ascii_case(&f.name))))
    }

    pub(crate) fn names(&self) -> impl Iterator<Item = &str> {
        self.fields.iter().map(|f| f.name.as_str())
    }

    /// The bytes one row is locked and deduplicated by, from its key cells in
    /// [`Self::fields`] order: one column's stored bytes, exactly what a
    /// one-column key always used, or the framed tuple of several (each
    /// component `encode_canonical`, which is length-prefixed, so `(1, 23)`
    /// and `(12, 3)` cannot meet). The same function on every side — the
    /// locker, the writer that checks, the deadlock detector's blockers — so
    /// they name one row one way.
    ///
    /// `Err` for a row whose key holds a NULL: it names no row (a unique key
    /// admits any number of NULLs), and the bytes a NULL travels as would
    /// name every NULL row at once.
    ///
    /// **Every cell must be at its column's declared scale**, never rescaled:
    /// the select pipeline's, and `run_subquery_scaled` with `normalize`
    /// false. A sixteen-byte decimal does not say its scale, and the paths
    /// differ: `NUMERIC(10,2)`'s 1.50 is 150 in the pipeline and was
    /// 1500000000 through a normalising subquery, so a lock keyed by one and
    /// checked by the other never met; normalising also rounds past nine
    /// places, so two `NUMERIC(20,12)` keys became one. A decimal is keyed by
    /// its value: the unscaled integer with trailing zeros stripped, and the
    /// scale left (a seventeen-byte cell's own scale where it carries one).
    pub(crate) fn row_key(&self, cells: &[&crate::core::row::row::Column]) -> Result<Vec<u8>, String> {
        if self.whole_row {
            // Each cell framed, a NULL as its own mark (no length can be
            // u32::MAX), so a NULL and an empty string differ.
            let mut out = Vec::new();
            for cell in cells {
                if cell.column_type == crate::core::db_type::DbType::NULL {
                    out.extend_from_slice(&u32::MAX.to_le_bytes());
                } else {
                    let bytes = cell.data.into_slice();
                    out.extend_from_slice(&(bytes.len() as u32).to_le_bytes());
                    out.extend_from_slice(bytes);
                }
            }
            return Ok(out);
        }
        if let Some((field, _)) =
            self.fields.iter().zip(cells).find(|(_, c)| c.column_type == crate::core::db_type::DbType::NULL)
        {
            return Err(format!("{}{}{}", NULL_KEY.0, field.name, NULL_KEY.1));
        }
        let value = |i: usize, cell: &crate::core::row::row::Column| -> Vec<u8> {
            keyed_bytes(&self.fields[i], self.scales[i], cell.data.into_slice())
        };
        if let [only] = cells {
            return Ok(value(0, only));
        }
        let mut out = Vec::new();
        for (i, (field, cell)) in self.fields.iter().zip(cells).enumerate() {
            let bytes = value(i, cell);
            let canonical = field.db_type != crate::core::db_type::DbType::DECIMAL
                && crate::core::index::key::encode_canonical(&field.db_type, &bytes, &mut out).is_some();
            if !canonical {
                out.extend_from_slice(&(bytes.len() as u32).to_le_bytes());
                out.extend_from_slice(&bytes);
            }
        }
        Ok(out)
    }
}

/// The bytes one key cell goes by: as stored, and a decimal by its value.
fn keyed_bytes(field: &crate::core::row::schema::SchemaField, scale: u32, bytes: &[u8]) -> Vec<u8> {
    if field.db_type != crate::core::db_type::DbType::DECIMAL {
        return bytes.to_vec();
    }
    let Some((mut v, own)) = crate::core::value_codec::split_decimal_cell(bytes) else {
        // Past 38 digits: one form for one value here too.
        return crate::core::rql::wide_numeric::canonical_wide_cell(bytes).unwrap_or_else(|| bytes.to_vec());
    };
    let mut scale = own.unwrap_or(scale);
    while scale > 0 && v % 10 == 0 {
        v /= 10;
        scale -= 1;
    }
    if v == 0 {
        scale = 0;
    }
    let mut out = v.to_le_bytes().to_vec();
    out.push(scale as u8);
    out
}

/// What the rows of a table are locked by: the key, and for a row whose key
/// holds a NULL, which names no row, what else it holds.
///
/// Those are the values of one version of the row, and that is enough. Whoever
/// changes the row marks the version it replaces, which is the one everybody
/// else sees until it commits, and after that a locking read reads again. Rows
/// that are equal in all of [`Self::others`] share a lock: they wait for each
/// other without need, and no conflict is missed.
pub(crate) struct RowLockKey {
    pub(crate) key: IdentifyingKey,
    /// The columns a row is told by where its key is NULL, by name: a
    /// partition may have them in another order than its parent. None in a
    /// table whose key is never NULL.
    pub(crate) others: Vec<crate::core::row::schema::SchemaField>,
    scales: Vec<u32>,
}

impl RowLockKey {
    /// What a locking read holds, shared, beside the locks of its rows once
    /// rows whose key is NULL kept changing under it: no such row of the table
    /// is written by another then. Its lock names the values it read, so a
    /// writer that never paused was ahead of it each time. Such a writer marks
    /// it with the row, and one that had before the reader came goes on.
    pub(crate) const ANY_NULL: &'static [u8] = b"\0any\0null\0";

    /// `None` for a table without a key: its rows are not locked one by one.
    pub(crate) fn of(schema: &crate::core::row::schema::TableSchema) -> Option<RowLockKey> {
        let key = identifying_key(schema)?;
        let mut others = Vec::new();
        if !key.names_every_row(schema) {
            others = own_fields(schema);
            others.retain(|f| compares_as_stored(f) && !key.names().any(|k| k.eq_ignore_ascii_case(&f.name)));
            others.sort_by_cached_key(|f| f.name.to_ascii_lowercase());
        }
        let scales = others
            .iter()
            .map(|f| u32::from(crate::core::rql::type_modifier::scale_of(&f.name, &schema.type_modifiers)))
            .collect();
        Some(RowLockKey { key, others, scales })
    }

    /// The lock key of the row with these cells: those of the key, then those
    /// of [`Self::others`] as they are stored.
    pub(crate) fn of_row(&self, cells: &[&crate::core::row::row::Column]) -> Vec<u8> {
        let (key, others) = cells.split_at(cells.len().min(self.key.fields.len()));
        self.key.row_key(key).unwrap_or_else(|_| self.of_null(others))
    }

    /// Whether the row with these cells ([`Self::of_row`]) has a NULL in its
    /// key.
    pub(crate) fn is_of_null(&self, cells: &[&crate::core::row::row::Column]) -> bool {
        cells.iter().take(self.key.fields.len()).any(|c| c.column_type == crate::core::db_type::DbType::NULL)
    }

    /// [`Self::of_row`] of a row whose key holds a NULL. Of one length however
    /// long its texts are. (Should a key have these bytes, it is locked with
    /// the row.)
    pub(crate) fn of_null(&self, others: &[&crate::core::row::row::Column]) -> Vec<u8> {
        let mut values = Vec::new();
        for ((field, scale), cell) in self.others.iter().zip(&self.scales).zip(others) {
            let bytes = keyed_bytes(field, *scale, cell.data.into_slice());
            values.extend_from_slice(&(bytes.len() as u64).to_le_bytes());
            values.extend_from_slice(&bytes);
        }
        let mut out = b"\0null\0".to_vec();
        for seed in [0, 1] {
            out.extend_from_slice(&crate::core::hash::xxh64(&values, seed).to_le_bytes());
        }
        out
    }
}

/// The key that identifies `schema`'s rows, chosen as PostgreSQL names a row
/// by its key, or `None` when the table has none to name a row by.
///
/// 1. The primary key: one column (`schema.primary_key`), or a composite one,
///    which is the table-level key named `<table>_pkey` (`lexer_ct` records
///    only a one-column primary key as such).
/// 2. Else a `UNIQUE` key, inline or table-level, whose every column is
///    `NOT NULL`: the fewest columns, then the first declared.
/// 3. Else, as before composite keys counted, a one-column `UNIQUE` that may
///    hold NULL. Its NULL rows cannot be named, and [`IdentifyingKey::row_key`]
///    refuses them one by one rather than naming every NULL row at once.
///
/// A primary key's rows hold no NULL in PostgreSQL. Here a column of a
/// table-level `PRIMARY KEY (a, b)` written without `NOT NULL` is nullable,
/// so the same refusal covers such a row. A partial key is never chosen:
/// rows outside its predicate share its values, and writing back by it would
/// reach every one of them.
///
/// A column-only table's rows are named by all their values, with a key as
/// without one ([`whole_row_key`], [`lock_key`]): what locks, writes back and
/// replicates its rows goes by those.
pub(crate) fn identifying_key(schema: &crate::core::row::schema::TableSchema) -> Option<IdentifyingKey> {
    if schema.special.is_column_only() {
        return None;
    }
    declared_key(schema)
}

/// [`identifying_key`] by what is declared, whatever the table's kind: for
/// what only reads by it.
pub(crate) fn declared_key(schema: &crate::core::row::schema::TableSchema) -> Option<IdentifyingKey> {
    let live = |name: &str| {
        schema
            .fields
            .iter()
            .find(|f| !f.is_deleted && f.name.eq_ignore_ascii_case(name))
            .cloned()
    };
    let resolve = |columns: &[String]| columns.iter().map(|c| live(c)).collect::<Option<Vec<_>>>();
    // A deferrable key names no row, as it is no replica identity in
    // PostgreSQL: until it is checked, two rows may have it.
    let whole = || schema.unique_keys.iter().filter(|k| !k.is_deleted && k.is_whole() && !k.deferral.deferrable());

    let key = |fields: Vec<crate::core::row::schema::SchemaField>| {
        let scales = fields
            .iter()
            .map(|f| u32::from(crate::core::rql::type_modifier::scale_of(&f.name, &schema.type_modifiers)))
            .collect();
        IdentifyingKey { fields, scales, whole_row: false, spelled: Vec::new() }
    };
    let primary = crate::core::rql::unique_key::primary_key_of(schema)
        .filter(|pk| !crate::core::rql::unique_key::deferral_of(schema, &pk.name).deferrable());
    if let Some(field) = schema.primary_key.as_deref().filter(|_| primary.is_some()).and_then(live) {
        return Some(key(vec![field]));
    }
    // A composite primary key, by its mark or its name
    // (`unique_key::primary_key_of`).
    if let Some(fields) = primary.and_then(|pk| resolve(&pk.columns)) {
        return Some(key(fields));
    }

    let candidates = || {
        schema
            .fields
            .iter()
            .filter(|f| f.is_unique && !f.is_deleted)
            .map(|f| vec![f.clone()])
            .chain(whole().filter_map(|k| resolve(&k.columns)))
    };
    let not_null = |fields: &Vec<crate::core::row::schema::SchemaField>| {
        fields.iter().all(|f| !crate::core::rql::nullable::is_nullable(&f.name, &schema.fields))
    };
    let mut best: Option<Vec<crate::core::row::schema::SchemaField>> = None;
    for fields in candidates().filter(not_null) {
        if best.as_ref().is_none_or(|b| fields.len() < b.len()) {
            best = Some(fields);
        }
    }
    best.or_else(|| candidates().find(|fields| fields.len() == 1)).map(key)
}

/// For `UPDATE … FROM` and `DELETE … USING` on a table with no key: every
/// column, so a joined row is written back by all its values (`IS NULL` for
/// a NULL), and rows equal in every column, which the join matches alike,
/// are written together, as PostgreSQL writes each of them. `None` when a
/// column's values do not compare exactly as stored (a float, JSON, an
/// array): a predicate over them could miss the row, silently.
pub(crate) fn whole_row_key(schema: &crate::core::row::schema::TableSchema) -> Option<IdentifyingKey> {
    let fields = own_fields(schema);
    fields.iter().all(compares_as_stored).then_some(())?;
    by_values(schema, fields)
}

/// The columns of `schema` whose values compare exactly as stored, as a key:
/// it names a row and every row equal to it in those. For a lock, which may
/// take more rows than it was asked for and never fewer. `None` when there
/// is no such column.
#[cfg(feature = "columnar")]
pub(crate) fn exact_columns_key(schema: &crate::core::row::schema::TableSchema) -> Option<IdentifyingKey> {
    let mut fields = own_fields(schema);
    fields.retain(compares_as_stored);
    by_values(schema, fields)
}

/// Whether rows that are equal in the columns of [`exact_columns_key`] are
/// equal in all there is to see of them, so that one is as good as another:
/// a float is no such column, nor a NUMERIC of no declared precision, whose
/// 1.0 is not 1.00.
#[cfg(feature = "columnar")]
pub(crate) fn tells_all(schema: &crate::core::row::schema::TableSchema) -> bool {
    use crate::core::rql::{nullable, type_modifier};
    let fields = own_fields(schema);
    let whole = |f: &crate::core::row::schema::SchemaField| {
        compares_as_stored(f)
            && (f.db_type != crate::core::db_type::DbType::DECIMAL
                || type_modifier::precision_of(&f.name, &schema.type_modifiers).is_some())
    };
    // (Beside a column of time SQL Server's client reads a digit of its own.)
    fields.iter().all(whole)
        && !schema.fields.iter().any(|f| !f.is_deleted && nullable::is_tick_digit(&f.name))
        && crate::core::columnar::store::group_fields(&schema.fields).len() == fields.len()
}

/// The columns a user of the table sees.
fn own_fields(schema: &crate::core::row::schema::TableSchema) -> Vec<crate::core::row::schema::SchemaField> {
    schema.fields.iter().filter(|f| !f.is_deleted && !crate::core::rql::nullable::is_hidden(&f.name)).cloned().collect()
}

/// [`whole_row_key`] of any columns. A row's cell of one that does not
/// compare as stored ([`compares_as_stored`]) is to be its text, `CAST(c AS
/// text)`, by which [`IdentifyingKey::predicate`] then names it. Rows whose
/// values are equal and written otherwise are told apart: given each other's,
/// `SET b = length(n::text)` over 1.0 and 1.00 wrote 3 to both.
pub(crate) fn whole_row_key_by_text(schema: &crate::core::row::schema::TableSchema) -> Option<IdentifyingKey> {
    use crate::core::db_type::DbType;
    let mut key = by_values(schema, own_fields(schema))?;
    let spelled = |f: &crate::core::row::schema::SchemaField| match f.db_type {
        // (A declared scale writes every number alike.)
        DbType::DECIMAL => crate::core::rql::type_modifier::precision_of(&f.name, &schema.type_modifiers).is_none(),
        DbType::STRING => !crate::core::rql::collation::of(&f.name, &schema.fields).is_binary(),
        _ => false,
    };
    key.spelled = key.fields.iter().map(spelled).collect();
    Some(key)
}

/// Whether `f`'s values compare exactly as stored: a float, a document, an
/// array or an address does not.
pub(crate) fn compares_as_stored(f: &crate::core::row::schema::SchemaField) -> bool {
    use crate::core::db_type::DbType;
    !f.json_text
        && matches!(
            f.db_type,
            DbType::I8 | DbType::I16 | DbType::I32 | DbType::I64 | DbType::I128 | DbType::U8 | DbType::U16 | DbType::U32
                | DbType::U64 | DbType::U128 | DbType::DECIMAL | DbType::STRING | DbType::BOOL | DbType::DATE
                | DbType::TIMESTAMP | DbType::DATETIME | DbType::UUID
        )
}

/// The columns by which one row as written is told from another: the write
/// order of each, and of its NULL flag.
#[cfg_attr(not(feature = "sharding_raft"), allow(dead_code))]
pub(crate) fn cells_as_written(schema: &crate::core::row::schema::TableSchema) -> Vec<(u64, Option<u64>)> {
    use crate::core::rql::nullable;
    let told = |f: &&crate::core::row::schema::SchemaField| !f.is_deleted && (!nullable::is_hidden(&f.name) || nullable::is_tick_digit(&f.name));
    let flag = |name: &str| nullable::flag_field(name, &schema.fields).map(|flag| flag.write_order);
    schema.fields.iter().filter(told).map(|f| (f.write_order, flag(&f.name))).collect()
}

/// One row as another node wrote it, cell by cell: what finds it here among
/// rows a predicate cannot tell from it. A NULL is kept as an empty value
/// beside its flag, so `a = 0` finds it too; 1.0 equals 1.00.
#[cfg_attr(not(feature = "sharding_raft"), allow(dead_code))]
pub(crate) struct RowAsWritten {
    /// Of each column: its write order, its NULL flag's, and the bytes the
    /// row has, `None` for a NULL.
    cells: Vec<(u64, Option<u64>, Option<Vec<u8>>)>,
}

#[cfg_attr(not(feature = "sharding_raft"), allow(dead_code))]
impl RowAsWritten {
    /// From `cell`, which gives the row's bytes of a write order.
    pub(crate) fn of<'a>(
        schema: &crate::core::row::schema::TableSchema,
        cell: impl Fn(u64) -> Option<&'a [u8]>,
    ) -> Result<RowAsWritten, String> {
        let mut cells = Vec::with_capacity(schema.fields.len());
        for (column, flag) in cells_as_written(schema) {
            let null = flag.and_then(&cell).is_some_and(crate::core::rql::nullable::flag_is_set);
            let held = match null {
                true => None,
                false => {
                    let bytes = cell(column).ok_or_else(|| {
                        let name = schema.fields.iter().find(|f| f.write_order == column).map_or("?", |f| f.name.as_str());
                        format!("{}: the image has no column {name}", schema.name)
                    })?;
                    Some(bytes.to_vec())
                }
            };
            cells.push((column, flag, held));
        }
        Ok(RowAsWritten { cells })
    }

    /// Whether the row holds a NULL in the column of `write_order`.
    pub(crate) fn is_null(&self, write_order: u64) -> bool {
        self.cells.iter().any(|(wo, _, held)| *wo == write_order && held.is_none())
    }

    /// Whether `row`, read whole, is written as this one is.
    pub(crate) fn is(&self, row: &crate::core::row::row::Row) -> bool {
        let of = |wo: u64| row.columns.iter().find(|c| u64::from(c.schema_id) == wo).map(|c| c.data.into_slice());
        self.cells.iter().all(|(wo, flag, held)| {
            let null = flag.and_then(of).is_some_and(crate::core::rql::nullable::flag_is_set);
            match held {
                None => null,
                Some(bytes) => !null && of(*wo) == Some(bytes.as_slice()),
            }
        })
    }

    /// The columns whose values a predicate can name the row by, as a key:
    /// it finds the row, and maybe others. `None` when there is none.
    pub(crate) fn narrowed_by(&self, schema: &crate::core::row::schema::TableSchema) -> Option<IdentifyingKey> {
        let mut fields = own_fields(schema);
        fields.retain(|f| compares_as_stored(f) && !self.is_null(f.write_order));
        by_values(schema, fields)
    }
}

fn by_values(
    schema: &crate::core::row::schema::TableSchema,
    fields: Vec<crate::core::row::schema::SchemaField>,
) -> Option<IdentifyingKey> {
    if fields.is_empty() {
        return None;
    }
    let scales = fields
        .iter()
        .map(|f| u32::from(crate::core::rql::type_modifier::scale_of(&f.name, &schema.type_modifiers)))
        .collect();
    Some(IdentifyingKey { fields, scales, whole_row: true, spelled: Vec::new() })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::core::db_type::DbType;
    use crate::core::row::row::{Column, Row};
    use crate::core::row::schema::{SchemaField, TableSchema};

    /// Breaks when a NULL is taken for the empty value it is kept as, or 1.0
    /// for 1.00.
    #[test]
    fn a_row_is_known_by_how_it_is_written() {
        let mut schema = TableSchema::new("t".to_string(), false);
        schema.fields.push(SchemaField::new("a".into(), DbType::I32, 4, 0, 0, false));
        schema.fields.push(SchemaField::new("__null_a".into(), DbType::BOOL, 1, 0, 1, false));
        schema.fields.push(SchemaField::new("s".into(), DbType::STRING, 0, 0, 2, false));
        let cells = |a: i32, null: u8, s: &[u8]| [a.to_le_bytes().to_vec(), vec![null], s.to_vec()];
        let row = |cells: &[Vec<u8>; 3]| {
            let mut row = Row::default();
            for (at, bytes) in cells.iter().enumerate() {
                row.columns.push(Column {
                    schema_id: at as u32,
                    data: crate::memory_pool::MemoryBlock::from_vec(bytes.clone()),
                    column_type: schema.fields[at].db_type.clone(),
                });
            }
            row
        };
        let (zero, null, other) = (cells(0, 0, b"x"), cells(0, 1, b"x"), cells(0, 0, b"X"));
        let all = [&zero, &null, &other];
        for (at, of) in all.iter().enumerate() {
            let named = RowAsWritten::of(&schema, |wo| of.get(wo as usize).map(Vec::as_slice)).unwrap();
            for (i, one) in all.iter().enumerate() {
                assert_eq!(named.is(&row(one)), i == at, "{at} and {i}");
            }
            assert_eq!(named.is_null(0), at == 1);
            // (What is NULL is no value to look for.)
            let by: Vec<String> = named.narrowed_by(&schema).unwrap().names().map(str::to_string).collect();
            assert_eq!(by, if at == 1 { vec!["s"] } else { vec!["a", "s"] });
        }
        assert!(RowAsWritten::of(&schema, |_| None).is_err());
    }
}
