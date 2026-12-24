//! The types of the catalogues in a query's select list, where only the
//! statement's text says them: a `name`, an `oid`, a `"char"` and a
//! `varchar` are kept as text or numbers, and a `regclass` or a `regtype` as
//! the oid.
//!
//! - `pg_typeof(n)` of a column a derived table or a `WITH` makes of such a
//!   value is told its type, as `output_types` tells it an enum's.
//! - A `regclass` or `regtype` that is worked out (a derived table's column,
//!   a `CASE`, a literal's under `DISTINCT` or in a `UNION`) is put out as
//!   the name PostgreSQL shows; it was the number. A plain cast is
//!   `reg_casts`'s.
//!
//! Before `reg_casts`, which writes the casts that say the types.

use super::enum_order::{self, Columns, PutOut};
use super::views::quote_ident;
use super::{output_types, wire_types};
use crate::core::database::Database;
use crate::core::sql_scan::contains_ignore_ascii_case;

/// `sql` with those written into it; `None` where it has none.
pub(crate) fn rewrite(database: &Database, sql: &str) -> Option<String> {
    let typeof_call = contains_ignore_ascii_case(sql, b"pg_typeof");
    let casts = contains_ignore_ascii_case(sql, b"regclass") || contains_ignore_ascii_case(sql, b"regtype");
    if !typeof_call && !casts {
        return None;
    }
    written(sql, &|name| wire_types::table(database, name), !crate::pgwire::runs_for_another())
}

/// `sql` with the types told to `pg_typeof` alone: before
/// `sql_scan::catalog_syntax`, which leaves a cast to `name`, `oid` or
/// `"char"` as one to the type it is kept as.
pub(crate) fn told(database: &Database, sql: &str) -> Option<String> {
    contains_ignore_ascii_case(sql, b"pg_typeof").then(|| written(sql, &|name| wire_types::table(database, name), false)).flatten()
}

/// [`rewrite`] over the relations `table` knows; `names`: what is put out is
/// shown to a client, not read by what runs the statement.
fn written(sql: &str, table: &dyn Fn(&str) -> Option<Columns>, names: bool) -> Option<String> {
    let found = enum_order::put_out(sql, table)?;
    let mut edits: Vec<(usize, usize, String)> = Vec::new();
    for (at, ty) in found.calls {
        if let Some(name) = wire_types::own_name(ty)
            && !edits.iter().any(|(start, _, _)| *start == at)
        {
            edits.push((at, at, format!(", {}", crate::auth::quote(&format!("{}{name}", output_types::NAMED)))));
        }
    }
    if names {
        edits.extend(shown(sql, &found.branches, found.several));
    }
    (!edits.is_empty()).then(|| super::whole_rows::with_edits(sql, edits))
}

/// The items of the query's branches that are to be shown as names. A column
/// of several branches is one type in all of them, or left.
fn shown(sql: &str, branches: &[enum_order::Branch], several: bool) -> Vec<(usize, usize, String)> {
    let kind = |k: usize| {
        let mut kinds = branches.iter().map(|b| b.items.get(k).and_then(|item| wire_types::shown_by(item.ty?)));
        let first = kinds.next()??;
        kinds.all(|other| other == Some(first)).then_some(first)
    };
    let mut edits = Vec::new();
    for branch in branches {
        let call = |k: usize, item: &PutOut| {
            let function = kind(k).filter(|_| !item.sorted_by && !of_a_group(&item.name))?;
            let text = item.text.trim();
            let lower = text.to_ascii_lowercase();
            let cast = lower.rsplit_once("::").is_some_and(|(_, ty)| ty.trim_start().starts_with("reg") && !ty.contains([')', ' ']));
            // (Those `reg_casts` shows itself, a literal's where it stands
            // alone in the list.)
            let literal = text.starts_with('\'') || lower.starts_with("cast('");
            let alone = !(literal && (several || branch.distinct));
            // (`pg_typeof` answers a name here.)
            let named = ["to_reg", "__reg", "pg_typeof"].iter().any(|call| lower.starts_with(call));
            if ((cast || lower.starts_with("cast")) && alone) || named {
                return None;
            }
            Some(format!("{function}({text})"))
        };
        if let Some(list) = &branch.star {
            let calls: Vec<Option<String>> = branch.items.iter().enumerate().map(|(k, item)| call(k, item)).collect();
            if calls.iter().any(Option::is_some) {
                let items = branch.items.iter().zip(calls).map(|(item, call)| match call {
                    Some(call) => format!("{call} AS {}", quote_ident(&item.name)),
                    None => item.text.clone(),
                });
                edits.push((list.start, list.end, items.collect::<Vec<_>>().join(", ")));
            }
            continue;
        }
        for (k, item) in branch.items.iter().enumerate() {
            let (Some(call), Some(span)) = (call(k, item), &item.span) else { continue };
            let name = if item.aliased { String::new() } else { format!(" AS {}", quote_ident(&item.name)) };
            edits.push((span.start, span.end, format!("{call}{name}")));
        }
    }
    edits
}

/// Whether `name` is one `grouped_select` gives a key it reads from the
/// groups: the query around it shows it. Shown here too, the key would be an
/// expression over itself, and be read from groups of its own without end.
fn of_a_group(name: &str) -> bool {
    name.strip_prefix("__w").is_some_and(|n| !n.is_empty() && n.bytes().all(|b| b.is_ascii_digit()))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn rewritten(sql: &str) -> Option<String> {
        let table = |name: &str| {
            let of = |ty: &str| wire_types::named(ty, false, false, "");
            (name == "t").then(|| vec![("id".to_string(), of("integer")), ("n".to_string(), of("name")), ("o".to_string(), of("oid"))])
        };
        written(sql, &table, true)
    }

    #[test]
    fn pg_typeof_is_told_a_type_of_the_catalogues() {
        for (sql, wanted) in [
            ("SELECT pg_typeof(n), pg_typeof(id) FROM t", Some("SELECT pg_typeof(n, '__rdb:name'), pg_typeof(id) FROM t")),
            ("WITH x AS (SELECT n FROM t) SELECT pg_typeof(n) FROM x", Some("WITH x AS (SELECT n FROM t) SELECT pg_typeof(n, '__rdb:name') FROM x")),
            ("SELECT pg_typeof(c) FROM (SELECT 't'::regclass AS c) q", Some("SELECT pg_typeof(c, '__rdb:regclass') FROM (SELECT 't'::regclass AS c) q")),
            ("SELECT pg_typeof(n, '__rdb:name') FROM t", None),
            ("SELECT pg_typeof(id + 1), pg_typeof('a') FROM t", None),
            ("SELECT pg_typeof(id) FROM t GROUP BY pg_typeof(id)", None),
            // As `grouped_select` writes a key.
            ("SELECT __w0 AS \"a\" FROM (SELECT CASE WHEN true THEN pg_typeof(id) END AS __w0 FROM t) __g",
             Some("SELECT __regtype_name(__w0) AS \"a\" FROM (SELECT CASE WHEN true THEN pg_typeof(id) END AS __w0 FROM t) __g")),
            ("SELECT CASE WHEN true THEN pg_typeof(id) END AS __w0 FROM t", None),
        ] {
            assert_eq!(rewritten(sql).as_deref(), wanted, "{sql}");
        }
    }

    /// Read before the casts are written as those to the types here.
    #[test]
    fn pg_typeof_is_told_the_type_of_a_cast() {
        let told = |sql: &str| written(sql, &|_| None, false);
        for (value, ty) in [
            ("'a'::name", "name"),
            ("5::oid", "oid"),
            ("'a'::\"char\"", "\"char\""),
            ("'a'::varchar", "character varying"),
            ("'t'::regclass", "regclass"),
        ] {
            let wanted = |inner: &str, rest: &str| Some(format!("SELECT pg_typeof({inner}, '__rdb:{ty}'){rest}"));
            assert_eq!(told(&format!("SELECT pg_typeof({value})")), wanted(value, ""));
            let from = format!(" FROM (SELECT {value} AS n) q");
            assert_eq!(told(&format!("SELECT pg_typeof(n){from}")), wanted("n", &from));
        }
        assert_eq!(told("SELECT DISTINCT 't'::regclass"), None);
    }

    #[test]
    fn a_regclass_that_is_worked_out_is_shown_as_a_name() {
        for (sql, wanted) in [
            ("SELECT 't'::regclass", None),
            ("SELECT o::regclass FROM t", None),
            ("SELECT DISTINCT o::regclass FROM t", None),
            ("SELECT DISTINCT 't'::regclass", Some("SELECT DISTINCT __regclass_name('t'::regclass) AS \"regclass\"")),
            ("SELECT c, c AS d FROM (SELECT 't'::regclass AS c) q", Some("SELECT __regclass_name(c) AS \"c\", __regclass_name(c) AS d FROM (SELECT 't'::regclass AS c) q")),
            ("SELECT * FROM (SELECT 't'::regclass AS c, 1 AS d) q", Some("SELECT __regclass_name(\"q\".\"c\") AS \"c\", \"q\".\"d\" FROM (SELECT 't'::regclass AS c, 1 AS d) q")),
            // The order of a regtype is its oid's.
            ("SELECT c FROM (SELECT 'int4'::regtype AS c) q ORDER BY c", None),
            ("SELECT o FROM (SELECT 't'::regclass::oid AS o) q", None),
            (
                "SELECT 't'::regclass UNION SELECT 'u'::regclass",
                Some("SELECT __regclass_name('t'::regclass) AS \"regclass\" UNION SELECT __regclass_name('u'::regclass) AS \"regclass\""),
            ),
            ("SELECT 't'::regclass UNION SELECT o FROM t", None),
            ("SELECT id FROM t WHERE o = 't'::regclass", None),
        ] {
            assert_eq!(rewritten(sql).as_deref(), wanted, "{sql}");
        }
    }
}
