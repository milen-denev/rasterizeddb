//! The API cursors ODBC, OLE DB and JDBC open by `sp_cursoropen` and read by
//! `sp_cursorfetch`, and what `sp_describe_first_result_set` answers. A
//! cursor's rows are read when it opens: it is static and read-only, and the
//! open answers so whatever was asked.

use std::ops::Range;

use crate::pgwire::proxied::PgField;

use super::catalog;

/// `@ccopt`: read-only.
pub(crate) const READ_ONLY: i64 = 1;
/// `@fetchtype`: the next rows, and the cursor's place and size instead of
/// rows.
pub(crate) const NEXT: i64 = 2;
pub(crate) const INFO: i64 = 0x100;

/// `@scrollopt` as opened: forward-only and fast-forward ones stay, any
/// other is static.
pub(crate) fn scroll_answered(asked: Option<i64>) -> i64 {
    match asked.unwrap_or(0) & 0x1f {
        4 => 4,
        16 => 16,
        _ => 8,
    }
}

pub(crate) struct ServerCursor {
    pub(crate) fields: Vec<PgField>,
    pub(crate) rows: Vec<Vec<Option<String>>>,
    /// The first row of the last fetch (-1: before the first row) and how
    /// many it had.
    at: i64,
    count: i64,
}

impl ServerCursor {
    pub(crate) fn new(fields: Vec<PgField>, rows: Vec<Vec<Option<String>>>) -> Self {
        ServerCursor { fields, rows, at: -1, count: 0 }
    }

    /// The current row's number, from 1; 0 before the first, -1 past the
    /// last.
    pub(crate) fn position(&self) -> i64 {
        if self.at >= self.rows.len() as i64 { -1 } else { self.at + 1 }
    }

    /// The rows a fetch of `count` answers, and the cursor's new place;
    /// `None` for a fetch type there is none of.
    pub(crate) fn fetch(&mut self, kind: i64, row: i64, count: i64) -> Option<Range<usize>> {
        let total = self.rows.len() as i64;
        let count = count.max(0);
        let mut wanted = count;
        let start = match kind & !0x2000 {
            0x1 => 0,
            NEXT if self.at < 0 => 0,
            NEXT => self.at + self.count,
            // Fewer rows than asked before the first: those there are.
            0x4 => {
                let start = self.at - count;
                if start < 0 && self.at > 0 {
                    wanted = self.at;
                    0
                } else {
                    start
                }
            }
            0x8 => (total - count).max(0),
            0x10 if row >= 0 => row - 1,
            0x10 => (total + row).max(-1),
            0x20 => self.at + row,
            0x80 => {
                wanted = self.count;
                self.at
            }
            _ => return None,
        };
        if start < 0 || start >= total {
            self.at = if start < 0 { -1 } else { total };
            self.count = 0;
            return Some(0..0);
        }
        let end = (start + wanted).min(total);
        self.at = start;
        self.count = end - start;
        Some(start as usize..end as usize)
    }
}

pub(crate) fn field(name: &str, oid: u32, modifier: i32) -> PgField {
    PgField { name: name.to_string(), table_oid: 0, column: 0, type_oid: oid, type_size: -1, type_modifier: modifier }
}

/// `sp_describe_first_result_set`'s columns, and a row for each of `fields`.
pub(crate) fn described(fields: &[PgField]) -> (Vec<PgField>, Vec<Vec<Option<String>>>) {
    const TINY: i32 = crate::core::db_type::U8_TYPMOD;
    let columns = [
        ("is_hidden", 16), ("column_ordinal", 23), ("name", 25), ("is_nullable", 16), ("system_type_id", 23), ("system_type_name", 25),
        ("max_length", 21), ("precision", 20), ("scale", 20), ("collation_name", 25), ("user_type_id", 23), ("user_type_database", 25),
        ("user_type_schema", 25), ("user_type_name", 25), ("assembly_qualified_type_name", 25), ("xml_collection_id", 23),
        ("xml_collection_database", 25), ("xml_collection_schema", 25), ("xml_collection_name", 25), ("is_xml_document", 16),
        ("is_case_sensitive", 16), ("is_fixed_length_clr_type", 16), ("source_server", 25), ("source_database", 25), ("source_schema", 25),
        ("source_table", 25), ("source_column", 25), ("is_identity_column", 16), ("is_part_of_unique_key", 16), ("is_updateable", 16),
        ("is_computed_column", 16), ("is_sparse_column_set", 16), ("ordinal_in_order_by_list", 21), ("order_by_list_length", 21),
        ("order_by_is_descending", 21), ("tds_type_id", 23), ("tds_length", 23), ("tds_collation_id", 23), ("tds_collation_sort_id", 20),
    ];
    let head = columns
        .iter()
        .map(|(n, oid)| field(n, *oid, if *oid == 20 { TINY } else { -1 }))
        .collect();
    let rows = fields
        .iter()
        .enumerate()
        .map(|(k, f)| {
            let ty = catalog::type_of_oid(f.type_oid, f.type_modifier);
            let base = ty.split('(').next().unwrap_or(&ty);
            let (id, fixed) = super::translate::type_ids(&ty);
            let (precision, scale) = catalog::precision_and_scale(&ty, 7);
            let characters = matches!(base, "nvarchar" | "nchar");
            let declared = ty.split_once('(').and_then(|(_, r)| r.trim_end_matches(')').parse::<i64>().ok());
            let length = match (base, declared) {
                ("nvarchar" | "nchar", Some(n)) => n * 2,
                ("nvarchar" | "varbinary", None) => -1,
                ("decimal", _) => catalog::decimal_bytes(precision),
                _ => i64::from(fixed),
            };
            // The token a nullable column of the type is sent with.
            let (tds, tds_length) = match base {
                "tinyint" | "smallint" | "int" | "bigint" => (38, length),
                "real" | "float" => (109, length),
                "decimal" => (106, 17),
                _ if length < 0 => (id, 65535),
                _ => (id, length),
            };
            // Seven digits of a second, as they are sent.
            let shown = match base {
                "time" | "datetime2" | "datetimeoffset" => format!("{base}(7)"),
                _ => ty.clone(),
            };
            let text = |v: &str| Some(v.to_string());
            let no = || text("f");
            let mut row: Vec<Option<String>> = vec![
                no(),
                Some((k + 1).to_string()),
                (!f.name.is_empty()).then(|| super::lex::decode_dots(&f.name).into_owned()),
                text("t"),
                Some(id.to_string()),
                Some(shown),
                Some(length.to_string()),
                Some(precision.to_string()),
                Some(scale.to_string()),
                characters.then(|| "SQL_Latin1_General_CP1_CI_AS".to_string()),
            ];
            row.resize(19, None);
            row.extend([no(), no(), no()]);
            row.resize(27, None);
            row.extend([no(), None, text(if f.table_oid != 0 { "t" } else { "f" }), no(), no(), None, None, None]);
            row.push(Some(tds.to_string()));
            row.push(Some(tds_length.to_string()));
            row.extend([None, None]);
            row
        })
        .collect();
    (head, rows)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn cursor(n: usize) -> ServerCursor {
        ServerCursor::new(vec![field("a", 23, -1)], (0..n).map(|k| vec![Some(k.to_string())]).collect())
    }

    /// The windows SQL Server's block cursor moves through. Mutation: NEXT
    /// starting one row on, not a window on, repeats rows to the client.
    #[test]
    fn a_fetch_moves_by_its_window() {
        let mut c = cursor(5);
        assert_eq!(c.position(), 0);
        assert_eq!(c.fetch(NEXT, 0, 2), Some(0..2));
        assert_eq!(c.fetch(NEXT, 0, 2), Some(2..4));
        assert_eq!(c.position(), 3);
        assert_eq!(c.fetch(NEXT, 0, 2), Some(4..5));
        assert_eq!(c.fetch(NEXT, 0, 2), Some(0..0));
        assert_eq!(c.position(), -1);
        assert_eq!(c.fetch(0x4, 0, 2), Some(3..5));
        assert_eq!(c.fetch(0x4, 0, 2), Some(1..3));
        assert_eq!(c.fetch(0x4, 0, 2), Some(0..1));
        assert_eq!(c.fetch(0x4, 0, 2), Some(0..0));
        assert_eq!(c.fetch(NEXT, 0, 1), Some(0..1));
        assert_eq!(c.fetch(0x8, 0, 2), Some(3..5));
        assert_eq!(c.fetch(0x10, 2, 1), Some(1..2));
        assert_eq!(c.fetch(0x10, -1, 1), Some(4..5));
        assert_eq!(c.fetch(0x20, -2, 1), Some(2..3));
        assert_eq!(c.fetch(0x80, 0, 0), Some(2..3));
        assert_eq!(c.fetch(0x40, 0, 1), None);
        assert_eq!(cursor(0).fetch(0x1, 0, 1), Some(0..0));
    }

    /// Mutation: a row shorter than the columns shifts every value a driver
    /// reads after it.
    #[test]
    fn a_described_row_has_every_column() {
        let (columns, rows) = described(&[field("Id", 23, -1), field("", 1043, 44), field("p", 1700, (10 << 16) + 2 + 4)]);
        assert_eq!(columns.len(), 39);
        assert!(rows.iter().all(|r| r.len() == 39));
        let at = |name: &str| columns.iter().position(|c| c.name == name).unwrap();
        assert_eq!(rows[0][at("system_type_name")].as_deref(), Some("int"));
        assert_eq!(rows[0][at("tds_type_id")].as_deref(), Some("38"));
        assert_eq!(rows[1][at("name")], None);
        assert_eq!(rows[1][at("max_length")].as_deref(), Some("80"));
        assert_eq!(rows[2][at("system_type_name")].as_deref(), Some("decimal(10,2)"));
        assert_eq!(rows[2][at("max_length")].as_deref(), Some("9"));
        assert_eq!(rows[2][at("is_updateable")].as_deref(), Some("f"));
    }
}
