//! Nullable columns.
//!
//! # Why a companion column rather than an inline flag byte
//!
//! A `NULL` has to be distinguishable from every value the column could hold,
//! so it needs a bit of storage somewhere. The obvious place is a flag byte
//! immediately before the value — but that changes the row's physical layout,
//! which means the three places that compute row widths, the fetch loop, and
//! the in-place-update path all have to agree about it.
//!
//! Instead, each nullable column `x` gets a companion `BOOL` column named
//! `__null_x`, holding 1 when `x` is `NULL`. It costs the same one byte per
//! nullable column, and it costs the storage engine nothing at all: a companion
//! is an ordinary fixed-width column, so writing, fetching and updating it use
//! the paths that already exist.
//!
//! A column is nullable exactly when its companion is present, so nullability
//! needs no new schema field and the on-disk schema format is unchanged.
//!
//! # Three-valued logic without a three-valued evaluator
//!
//! SQL says any comparison against `NULL` is *unknown*, and a row is returned
//! only when the `WHERE` clause is *true*. The evaluator here is two-valued, so
//! rather than teaching it a third state, the rewrite in
//! [`predicate_rewrite`](crate::core::tokenizer::predicate_rewrite) guards each
//! comparison against a nullable column:
//!
//! ```text
//! country = 'BG'        =>  (__null_country = 0 AND country = 'BG')
//! country IS NULL       =>  __null_country = 1
//! country IS NOT NULL   =>  __null_country = 0
//! ```
//!
//! That reproduces SQL's answers under `AND`, `OR` and negation alike, because
//! "unknown" and "false" differ only under a negation the guard has already
//! applied. It also keeps `WHERE country = ''` from matching a `NULL` row —
//! the collision that makes encoding `NULL` as an empty value wrong.

use smallvec::SmallVec;

use crate::core::db_type::DbType;
use crate::core::row::schema::SchemaField;

/// Prefix marking a column as engine-owned rather than user-declared.
pub const NULL_FLAG_PREFIX: &str = "__null_";

/// Name of the companion column tracking whether `column` is `NULL`.
pub fn flag_column_name(column: &str) -> String {
    format!("{}{}", NULL_FLAG_PREFIX, column)
}

/// True for a companion column, which must stay out of `SELECT *` and out of
/// anything else the client can see: a NULL flag ([`is_flag`]) or a
/// collation key (`collation::is_companion`).
pub fn is_hidden(name: &str) -> bool {
    is_flag(name)
        || crate::core::rql::collation::is_companion(name)
        || crate::core::search::is_companion(name)
        || is_tick_digit(name)
        || name == crate::core::rql::row_version::COLUMN
        || crate::core::rql::expression_key::is_column(name)
        || name.starts_with(crate::core::rql::catalog_model::OID_BESIDE)
}

/// The prefix of a time column's 100 ns digit (`__t7_<column>`): the
/// seventh fractional digit SQL Server's `datetime2(7)` keeps, which the
/// engine's microseconds do not. The SQL Server front end writes and reads
/// it beside the column (`mssql::translate`).
pub const TICK_DIGIT_PREFIX: &str = "__t7_";

/// True for a time column's 100 ns digit companion.
pub fn is_tick_digit(name: &str) -> bool {
    name.len() >= TICK_DIGIT_PREFIX.len() && name.as_bytes()[..TICK_DIGIT_PREFIX.len()].eq_ignore_ascii_case(TICK_DIGIT_PREFIX.as_bytes())
}

/// True for a NULL flag, `__null_<column>`, the companion whose name ends
/// in the column it tracks. A caller reading the column out of the name asks
/// this, not [`is_hidden`].
pub fn is_flag(name: &str) -> bool {
    name.starts_with(NULL_FLAG_PREFIX)
}

/// The companion column for `column`, if that column is nullable.
///
/// Matches `__null_<column>` without building that name: the expression
/// evaluator asks this once per column reference per row, and the `format!`
/// it used to do was an allocation each time. The comparison is the same
/// ASCII-case-insensitive one, on the prefix and the rest separately.
pub fn flag_field<'a>(column: &str, schema: &'a [SchemaField]) -> Option<&'a SchemaField> {
    schema
        .iter()
        .find(|f| !f.is_deleted && is_flag_name_of(&f.name, column))
}

/// Whether `name` is `__null_<column>`, ignoring ASCII case.
#[inline]
pub fn is_flag_name_of(name: &str, column: &str) -> bool {
    let (n, p, c) = (name.as_bytes(), NULL_FLAG_PREFIX.as_bytes(), column.as_bytes());
    n.len() == p.len() + c.len()
        && n[..p.len()].eq_ignore_ascii_case(p)
        && n[p.len()..].eq_ignore_ascii_case(c)
}

/// Whether `column` may hold `NULL`.
pub fn is_nullable(column: &str, schema: &[SchemaField]) -> bool {
    flag_field(column, schema).is_some()
}

/// The user-visible columns of a schema, in write order.
pub fn visible_fields(schema: &SmallVec<[SchemaField; 20]>) -> Vec<SchemaField> {
    let mut out: Vec<SchemaField> = schema
        .iter()
        .filter(|f| !is_hidden(&f.name) && !f.is_deleted)
        .cloned()
        .collect();
    out.sort_by_key(|f| f.write_order);
    out
}

/// The stored form of a flag: one byte, 1 for `NULL`.
pub fn flag_bytes(is_null: bool) -> [u8; 1] {
    [u8::from(is_null)]
}

/// Reads a flag column's stored byte.
pub fn flag_is_set(bytes: &[u8]) -> bool {
    bytes.first().copied().unwrap_or(0) != 0
}

/// The type a companion column is stored as.
pub const FLAG_TYPE: DbType = DbType::BOOL;

#[cfg(test)]
mod tests {
    use super::*;

    fn schema_with(names: &[(&str, DbType)]) -> SmallVec<[SchemaField; 20]> {
        let mut s: SmallVec<[SchemaField; 20]> = SmallVec::new();
        for (i, (name, ty)) in names.iter().enumerate() {
            s.push(SchemaField::new(
                name.to_string(),
                ty.clone(),
                ty.get_size(),
                0,
                i as u64,
                false,
            ));
        }
        s
    }

    #[test]
    fn a_column_is_nullable_exactly_when_its_companion_exists() {
        let s = schema_with(&[
            ("id", DbType::I32),
            ("country", DbType::STRING),
            ("__null_country", DbType::BOOL),
        ]);
        assert!(is_nullable("country", &s));
        assert!(!is_nullable("id", &s));
        // Resolution follows the same case-insensitive rule as column lookup.
        assert!(is_nullable("COUNTRY", &s));
    }

    /// The allocation-free match against the definition it replaced: build
    /// `__null_<column>` and compare with `eq_ignore_ascii_case`.
    #[test]
    fn flag_name_match_agrees_with_building_the_name() {
        let names = [
            "__null_country", "__NULL_Country", "__null_", "__null_countr", "__null_countryx",
            "_null_country", "country", "__null_é", "__null_É", "__null___null_x", "__null_x",
            "", "__nul", "__null_日本",
        ];
        let columns = ["country", "COUNTRY", "", "é", "x", "__null_x", "日本", "countr"];
        for name in names {
            for column in columns {
                let built = flag_column_name(column);
                assert_eq!(
                    is_flag_name_of(name, column),
                    name.eq_ignore_ascii_case(&built),
                    "{:?} vs {:?}",
                    name,
                    column
                );
            }
        }
        // A deleted companion is not one.
        let mut s = schema_with(&[("a", DbType::I32), ("__null_a", DbType::BOOL)]);
        assert!(flag_field("A", &s).is_some());
        s[1].is_deleted = true;
        assert!(flag_field("a", &s).is_none());
    }

    #[test]
    fn companion_columns_are_hidden_from_the_client() {
        assert!(is_hidden("__null_country"));
        assert!(!is_hidden("country"));
        assert!(
            !is_hidden("null_country"),
            "only the reserved prefix counts"
        );

        let s = schema_with(&[
            ("id", DbType::I32),
            ("country", DbType::STRING),
            ("__null_country", DbType::BOOL),
        ]);
        let visible: Vec<String> = visible_fields(&s).into_iter().map(|f| f.name).collect();
        assert_eq!(visible, vec!["id", "country"]);
    }

    #[test]
    fn visible_fields_come_back_in_write_order() {
        let mut s = schema_with(&[("b", DbType::I32), ("a", DbType::I32)]);
        s[0].write_order = 5;
        s[1].write_order = 1;
        let visible: Vec<String> = visible_fields(&s).into_iter().map(|f| f.name).collect();
        assert_eq!(visible, vec!["a", "b"]);
    }

    #[test]
    fn flag_round_trips() {
        assert!(flag_is_set(&flag_bytes(true)));
        assert!(!flag_is_set(&flag_bytes(false)));
        // A missing or short value reads as "not null", which is the safe
        // default for a row written before the column existed.
        assert!(!flag_is_set(&[]));
    }
}
