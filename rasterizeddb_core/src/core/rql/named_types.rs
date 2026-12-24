//! The types of the catalogues in a query's select list, where only the
//! statement's text says them: a `name`, an `oid`, a `"char"` and a
//! `varchar` are kept as text or numbers, and a `regclass` or a `regtype` as
//! the oid.
//!
//! - `pg_typeof(n)` of a column a derived table or a `WITH` makes of such a
//!   value is told its type, as `output_types` tells it an enum's.
//! - A `regclass`, a `regtype` or one of their kin that is worked out (a derived table's column,
//!   a `CASE`, a literal's under `DISTINCT` or in a `UNION`) is put out as
//!   the name PostgreSQL shows; it was the number. A plain cast is
//!   `reg_casts`'s.
//! - One written into a text column (`INSERT … VALUES ('t'::regclass)`, `SET
//!   c = 't'::regclass`) is the name, as PostgreSQL's assignment makes it.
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
    const SHOWN: [&[u8]; 7] = [b"regclass", b"regtype", b"regrole", b"regnamespace", b"regoper", b"regcollation", b"regdictionary"];
    let casts = contains_ignore_ascii_case(sql, b"reg") && SHOWN.iter().any(|ty| contains_ignore_ascii_case(sql, ty));
    if !typeof_call && !casts {
        return None;
    }
    let table = |name: &str| wire_types::table(database, name);
    let names = !crate::pgwire::keeps_oids();
    if casts
        && ["INSERT", "UPDATE"].iter().any(|w| crate::core::sql_scan::starts_with_keyword(sql.trim_start(), w))
        && let Some(put) = into_texts(sql, &|table| text_columns(database, table))
    {
        // Its `RETURNING` may have one to tell too.
        return written(&put, &table, names).or(Some(put));
    }
    written(sql, &table, names)
}

/// The columns of the table `name`, in order, each with whether it is a text.
fn text_columns(database: &Database, name: &str) -> Option<Vec<(String, bool)>> {
    use crate::core::db_type::DbType;
    let real = super::own_temporaries::real_name(name);
    let view = database.schema_view(real.as_deref().unwrap_or(name))?;
    let mut fields: Vec<_> =
        view.schema().fields.iter().filter(|f| !f.is_deleted && !super::nullable::is_hidden(&f.name)).collect();
    fields.sort_by_key(|f| f.write_order);
    Some(fields.into_iter().map(|f| (f.name.clone(), f.db_type == DbType::STRING)).collect())
}

/// `sql`, an `INSERT` or an `UPDATE`, with each `x::regclass` and
/// `x::regtype` it puts into a text column cast to `text`.
fn into_texts(sql: &str, columns: &dyn Fn(&str) -> Option<Vec<(String, bool)>>) -> Option<String> {
    let t = &super::whole_rows::Text::new(sql)?;
    let end = t.t.len();
    // A lone operand under the cast, and nothing around it.
    let is_name = |l: usize, h: usize| {
        let reg = |i: usize| t.is_any(i, &["regclass", "regtype"]);
        if t.is(l, "CAST") {
            return t.paren(l + 1) && t.t[l + 1].mate + 1 == h && reg(h - 2);
        }
        if h < l + 4 || !reg(h - 1) || t.text(h - 2) != ":" || t.text(h - 3) != ":" {
            return false;
        }
        let (mut i, operand) = (l, h - 3);
        while i < operand {
            let dotted = i == l || t.text(i - 1) == "." || t.text(i) == "." || t.paren(i);
            if !dotted {
                return false;
            }
            i = t.next(i);
        }
        true
    };
    let insert = t.is(0, "INSERT") && t.is(1, "INTO");
    let mut at = if insert { 2 } else { 1 };
    if t.is(at, "ONLY") {
        at += 1;
    }
    while t.text(at + 1) == "." {
        at += 2;
    }
    let columns = columns(&t.name(at)?)?;
    let is_text = |name: &str| columns.iter().any(|(c, text)| *text && c.eq_ignore_ascii_case(name));
    let mut edits: Vec<(usize, usize, String)> = Vec::new();
    let mut cast = |h: usize| {
        let past = t.t[h - 1].end;
        edits.push((past, past, "::text".to_string()));
    };
    if insert && let Some(values) = t.find(at + 1, end, &["VALUES"]) {
        let open = if t.is(at + 1, "AS") { at + 3 } else { at + 1 };
        let texts: Vec<bool> = match t.paren(open) {
            true => t.split(open + 1, t.t[open].mate).into_iter().map(|(l, _)| t.name(l).is_some_and(|n| is_text(&n))).collect(),
            false => columns.iter().map(|(_, text)| *text).collect(),
        };
        let mut row = values + 1;
        while t.paren(row) {
            for ((l, h), text) in t.split(row + 1, t.t[row].mate).into_iter().zip(&texts) {
                if *text && is_name(l, h) {
                    cast(h);
                }
            }
            row = t.t[row].mate + 1;
            if t.text(row) != "," {
                break;
            }
            row += 1;
        }
        at = row;
    }
    // An `UPDATE`'s list, or that of an `ON CONFLICT`.
    if let Some(set) = t.find(at + 1, end, &["SET"]) {
        let past = t.find(set + 1, end, &["FROM", "WHERE", "RETURNING"]).unwrap_or(end);
        for (l, h) in t.split(set + 1, past) {
            let value = l + 2;
            if value < h && t.text(l + 1) == "=" && t.name(l).is_some_and(|n| is_text(&n)) && is_name(value, h) {
                cast(h);
            }
        }
    }
    (!edits.is_empty()).then(|| super::whole_rows::with_edits(sql, edits))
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
            let function = kind(k).filter(|_| !of_a_group(&item.name))?;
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
            // One the query is sorted by is cast to its own type: `reg_casts`
            // shows that and sorts by the oid.
            // (A statement on the catalogue has a column's cast read alone.)
            let plain = text.bytes().all(|b| crate::core::sql_scan::is_identifier_byte(b) || matches!(b, b'.' | b'"'));
            if item.sorted_by && (plain || !super::catalog_views::may_name_a_view(sql)) {
                let ty = function.trim_start_matches("__").trim_end_matches("_name");
                return Some(if plain { format!("{text}::{ty}") } else { format!("({text})::{ty}") });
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
    fn a_regclass_put_into_a_text_is_the_name() {
        let table = |name: &str| {
            (name == "x").then(|| vec![("a".to_string(), true), ("o".to_string(), false), ("b".to_string(), true)])
        };
        for (sql, wanted) in [
            ("INSERT INTO x VALUES ('t'::regclass, 't'::regclass)", Some("INSERT INTO x VALUES ('t'::regclass::text, 't'::regclass)")),
            (
                "INSERT INTO public.x (o, b) VALUES ('t'::regclass, CAST('t' AS regclass)), (1, 'u') RETURNING b",
                Some("INSERT INTO public.x (o, b) VALUES ('t'::regclass, CAST('t' AS regclass)::text), (1, 'u') RETURNING b"),
            ),
            ("UPDATE x SET o = 't'::regclass, b = 'int4'::regtype WHERE a = 't'", Some("UPDATE x SET o = 't'::regclass, b = 'int4'::regtype::text WHERE a = 't'")),
            ("INSERT INTO x VALUES ('u' || 't'::regclass)", None),
            ("INSERT INTO x VALUES ('t'::regclass::text)", None),
            ("INSERT INTO y VALUES ('t'::regclass)", None),
        ] {
            assert_eq!(into_texts(sql, &table).as_deref(), wanted, "{sql}");
        }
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
            // The order of a regtype is its oid's, which its cast is sorted by.
            (
                "SELECT c FROM (SELECT 'int4'::regtype AS c) q ORDER BY c",
                Some("SELECT c::regtype AS \"c\" FROM (SELECT 'int4'::regtype AS c) q ORDER BY c"),
            ),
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
