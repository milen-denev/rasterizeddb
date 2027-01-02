//! The functions whose call is replaced by its answer before a statement
//! runs (`pg_get_viewdef`, `pg_get_serial_sequence`) or read from the
//! catalogue model built for it (`pg_relation_size` and its family), as a
//! `Describe` reads them: a constant of the type each answers with.
//!
//! Described as written they were no function the engine knows, the answer
//! was `NoData`, and the row that followed broke the client.

use crate::core::sql_scan::{contains_ignore_ascii_case, is_identifier_byte, matching_close, skip_comment, skip_quoted};

const TEXT: &str = "''::text";
const BIGINT: &str = "0::bigint";

const FUNCTIONS: &[(&str, &str)] = &[
    ("pg_get_viewdef", TEXT),
    ("pg_get_serial_sequence", TEXT),
    ("pg_relation_size", BIGINT),
    ("pg_total_relation_size", BIGINT),
    ("pg_table_size", BIGINT),
    ("pg_indexes_size", BIGINT),
    ("pg_database_size", BIGINT),
];

/// Whether the text from `start` to `end` is a select item without a name of
/// its own, which then has its function's.
pub(super) fn unnamed_item(sql: &str, start: usize, end: usize) -> bool {
    let before = sql[..start].trim_end();
    let after = sql[end..].trim_start();
    crate::core::sql_scan::whole_select_item(sql, start, end)
        // Without a FROM, what follows the list (`SELECT f() WHERE …`).
        || (before.eq_ignore_ascii_case("SELECT")
            && ["WHERE", "ORDER", "LIMIT", "OFFSET"].iter().any(|w| crate::core::sql_scan::starts_with_keyword(after, w)))
}

/// `sql` with each call of [`FUNCTIONS`] as a constant of its type; `None`
/// when it makes none.
pub(super) fn described(sql: &str) -> Option<String> {
    if !(contains_ignore_ascii_case(sql, b"pg_get_viewdef")
        || contains_ignore_ascii_case(sql, b"pg_get_serial_sequence")
        || contains_ignore_ascii_case(sql, b"_size"))
    {
        return None;
    }
    // Over `pg_class` a size is a column of the relation built for the
    // statement, which describes itself (`catalog_views::materialize`).
    let sized_rows = contains_ignore_ascii_case(sql, b"pg_class");
    let bytes = sql.as_bytes();
    let mut out = String::new();
    let (mut copied, mut i) = (0, 0);
    while i < bytes.len() {
        if let Some(end) = skip_quoted(bytes, i).or_else(|| skip_comment(bytes, i)) {
            i = end.max(i + 1);
            continue;
        }
        if !is_identifier_byte(bytes[i]) {
            i += 1;
            continue;
        }
        let start = i;
        while i < bytes.len() && is_identifier_byte(bytes[i]) {
            i += 1;
        }
        let Some((name, value)) = FUNCTIONS.iter().find(|(name, _)| sql[start..i].eq_ignore_ascii_case(name)) else {
            continue;
        };
        if sized_rows && *value == BIGINT {
            continue;
        }
        let open = i + (sql[i..].len() - sql[i..].trim_start().len());
        if bytes.get(open) != Some(&b'(') {
            continue;
        }
        let Some(close) = matching_close(sql, open) else {
            break;
        };
        const SCHEMA: &str = "pg_catalog.";
        let whole = match start.checked_sub(SCHEMA.len()) {
            Some(at) if at >= copied && bytes[at..start].eq_ignore_ascii_case(SCHEMA.as_bytes()) => at,
            _ => start,
        };
        out.push_str(&sql[copied..whole]);
        out.push_str(value);
        if unnamed_item(sql, whole, close + 1) {
            out.push_str(" AS ");
            out.push_str(name);
        }
        copied = close + 1;
        i = copied;
    }
    if copied == 0 {
        return None;
    }
    out.push_str(&sql[copied..]);
    Some(out)
}

#[cfg(test)]
mod tests {
    use super::described;

    /// Catches a call left as written, which describes as nothing, and one
    /// without its function's name.
    #[test]
    fn calls_are_constants_of_their_types() {
        for (sql, want) in [
            ("SELECT pg_get_viewdef('totals')", "SELECT ''::text AS pg_get_viewdef"),
            ("SELECT pg_catalog.pg_get_viewdef('v'::regclass, true) AS d", "SELECT ''::text AS d"),
            ("select pg_get_serial_sequence('orders','id')", "select ''::text AS pg_get_serial_sequence"),
            ("SELECT pg_relation_size('orders'::regclass)", "SELECT 0::bigint AS pg_relation_size"),
            ("SELECT pg_total_relation_size('orders'::regclass) > 0", "SELECT 0::bigint > 0"),
            ("SELECT 1, pg_table_size ('o') WHERE true", "SELECT 1, 0::bigint WHERE true"),
            ("SELECT pg_indexes_size('o') WHERE true", "SELECT 0::bigint AS pg_indexes_size WHERE true"),
        ] {
            assert_eq!(described(sql).as_deref(), Some(want), "{sql}");
        }
        for sql in [
            "SELECT 'pg_get_viewdef(1)'",
            "SELECT my_size(1)",
            "SELECT pg_relation_size(c.oid) FROM pg_class c",
            "SELECT pg_relation_size FROM t",
        ] {
            assert_eq!(described(sql), None, "{sql}");
        }
    }
}
