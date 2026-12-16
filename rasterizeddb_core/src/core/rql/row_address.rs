//! `ctid` where a statement picks the rows of one table by it: `DELETE FROM t
//! WHERE ctid IN (SELECT ctid FROM t WHERE … LIMIT 1000)`, the usual way to
//! delete in batches (Stalwart's search index falls back to it when one large
//! delete runs out of time). Rows have no address a client could read here,
//! and this use does not need one: anything that names each row once does, and
//! the primary key does. `ctid` anywhere else stays an unknown column.

use crate::core::database::Database;
use crate::core::rql::row_version::{relations_named, word_spans};

/// `sql` with each `ctid IN (SELECT ctid FROM …` over one table read by the
/// table's primary key; `None` when `sql` has no `ctid`, uses one in another
/// way, names more than one table, or the table has no primary key or a
/// column of its own called `ctid`.
pub fn rewrite(database: &Database, sql: &str) -> Option<String> {
    let spans = word_spans(sql, "ctid");
    if spans.is_empty() || spans.len() % 2 != 0 {
        return None;
    }
    let tables = relations_named(sql);
    let [table] = tables.as_slice() else { return None };
    let view = database.schema_view(table)?;
    let schema = view.schema();
    if schema.fields.iter().any(|f| !f.is_deleted && f.name.eq_ignore_ascii_case("ctid")) {
        return None;
    }
    let key = crate::core::rql::unique_key::primary_key_of(schema)?.columns;
    by_key(sql, &spans, &key)
}

/// [`rewrite`] once the key is known.
fn by_key(sql: &str, spans: &[(usize, usize)], key: &[String]) -> Option<String> {
    if key.is_empty() {
        return None;
    }
    let mut out = String::with_capacity(sql.len() + 64);
    let mut copied = 0;
    for pair in spans.chunks(2) {
        let [outer, inner] = pair else { return None };
        let between: String =
            sql[outer.1..inner.0].split_whitespace().collect::<Vec<_>>().join(" ").replace("( ", "(").to_ascii_uppercase();
        let between = between.strip_prefix("= ANY").or_else(|| between.strip_prefix("IN"))?.trim_start();
        // The subselect's `ctid` may be qualified: `SELECT x.ctid FROM t x`.
        let (inner_from, inner_qualifier) = qualifier(sql, inner.0);
        let selected = between.strip_prefix("(SELECT")?.trim();
        if selected != inner_qualifier.to_ascii_uppercase()
            || !crate::core::sql_scan::starts_with_keyword(sql[inner.1..].trim_start(), "FROM")
        {
            return None;
        }
        let (outer_from, outer_qualifier) = qualifier(sql, outer.0);
        let columns = |qualifier: &str| {
            key.iter()
                .map(|c| format!("{qualifier}{}", crate::core::rql::ctas::quote_ident(c)))
                .collect::<Vec<_>>()
                .join(", ")
        };
        out.push_str(&sql[copied..outer_from]);
        match key.len() {
            1 => out.push_str(&columns(outer_qualifier)),
            _ => out.push_str(&format!("({})", columns(outer_qualifier))),
        }
        out.push_str(&sql[outer.1..inner_from]);
        out.push_str(&columns(inner_qualifier));
        copied = inner.1;
    }
    out.push_str(&sql[copied..]);
    Some(out)
}

/// Where the qualifier of the name at `at` starts, and the qualifier with its
/// dot: empty when it has none.
fn qualifier(sql: &str, at: usize) -> (usize, &str) {
    let head = &sql[..at];
    let Some(name) = head.strip_suffix('.') else { return (at, "") };
    let start = match name.strip_suffix('"') {
        Some(open) => open.rfind('"').unwrap_or(0),
        None => name.rfind(|c: char| !(c.is_alphanumeric() || c == '_' || c == '$')).map_or(0, |i| {
            i + name[i..].chars().next().map_or(1, char::len_utf8)
        }),
    };
    (start, &head[start..])
}

#[cfg(test)]
mod tests {
    use super::*;

    fn read(sql: &str, key: &[&str]) -> Option<String> {
        by_key(sql, &word_spans(sql, "ctid"), &key.iter().map(|k| k.to_string()).collect::<Vec<_>>())
    }

    #[test]
    fn rows_picked_by_address_are_picked_by_key() {
        assert_eq!(
            read("DELETE FROM t WHERE ctid IN (SELECT ctid FROM t WHERE a = $1 LIMIT 10)", &["id"]).as_deref(),
            Some("DELETE FROM t WHERE id IN (SELECT id FROM t WHERE a = $1 LIMIT 10)")
        );
        assert_eq!(
            read("DELETE FROM t WHERE t.ctid = ANY ( SELECT x.ctid FROM t x LIMIT 10)", &["a", "b c"]).as_deref(),
            Some("DELETE FROM t WHERE (t.a, t.\"b c\") = ANY ( SELECT x.a, x.\"b c\" FROM t x LIMIT 10)")
        );
        // Any other use is no row picked by the statement itself.
        for kept in [
            "SELECT ctid, ctid FROM t",
            "DELETE FROM t WHERE ctid IN (SELECT min(ctid) FROM t GROUP BY a)",
            "DELETE FROM t WHERE ctid NOT IN (SELECT ctid FROM t)",
            "SELECT 1 FROM t WHERE ctid = '(0,1)' AND ctid = '(0,2)'",
        ] {
            assert_eq!(read(kept, &["id"]), None, "{kept}");
        }
    }
}
