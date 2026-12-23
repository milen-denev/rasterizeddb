//! The blanks of a `character(n)` value in a column that has no length of its
//! own: `coalesce(c, 'zz')`, `CASE … THEN c ELSE d END`, `SELECT c … UNION
//! SELECT d …` with `d` of another length.
//!
//! Such a value is held without its blanks, and the length its column is
//! described with fills it when it is sent. These columns are `bpchar` with
//! no length, as in PostgreSQL, so nothing filled them. The statement a
//! client is sent the rows of has each such item written in
//! `__rdb_shown(…)`, whose value has the blanks in it (`expr::with_blanks`);
//! every query inside it, and every write, reads the value as it is held.

use super::whole_rows::{Kind, Text, after_quantifier, with_edits};
use crate::core::database::Database;
use crate::core::rql::type_modifier::{TextTypmod, parse_text_typmod};
use crate::core::sql_scan::{contains_ignore_ascii_case, starts_with_keyword};

/// What an item gives the column it is in.
#[derive(Clone, Copy, PartialEq)]
enum Gives {
    /// A `character(n)` value of this length.
    Char(u32),
    /// A `CASE`, `COALESCE`, `GREATEST` or `LEAST` that reads one, or a cast
    /// to `bpchar`.
    Mixed,
    /// `NULL`.
    Null,
    /// A string constant, which takes the column's type.
    Constant,
    Other,
}

/// [`rewrite`] over the tables of `database`.
pub(crate) fn rewrite_in(database: &Database, sql: &str) -> Option<String> {
    if !may_hold_one(sql) || crate::core::statement_clock::front_end() {
        return None;
    }
    rewrite(sql, &|name| {
        let view = database.schema_view(name)?;
        let of = |f: &crate::core::row::schema::SchemaField| match f.text_typmod() {
            Some(TextTypmod::Bpchar(n)) if n > 0 && !f.is_deleted => Some((f.name.to_ascii_lowercase(), n)),
            _ => None,
        };
        Some(view.schema().fields.iter().filter_map(of).collect())
    })
}

fn may_hold_one(sql: &str) -> bool {
    let head = sql.trim_start();
    (starts_with_keyword(head, "SELECT") || starts_with_keyword(head, "WITH"))
        && [&b"union"[..], b"intersect", b"except", b"coalesce", b"case", b"greatest", b"least", b"bpchar"]
            .iter()
            .any(|w| contains_ignore_ascii_case(sql, w))
}

const SET_OPERATORS: &[&str] = &["UNION", "INTERSECT", "EXCEPT"];

/// `sql` with those items written so; `None` when it has none. `chars` gives
/// a table's `character(n)` columns.
fn rewrite(sql: &str, chars: &dyn Fn(&str) -> Option<Vec<(String, u32)>>) -> Option<String> {
    let text = Text::new(sql)?;
    let t = &text;
    let mut columns: Vec<(String, u32)> = Vec::new();
    for i in 1..t.t.len() {
        let before = t.kind(i - 1);
        let relation = t.is_any(i - 1, &["FROM", "JOIN", "ONLY"]) || matches!(before, Some(Kind::Comma | Kind::Dot));
        if relation
            && let Some(name) = t.name(i)
            && let Some(found) = chars(&name)
        {
            columns.extend(found);
        }
    }
    if columns.is_empty() && !contains_ignore_ascii_case(sql, b"char") {
        return None;
    }
    // The statement's own query, a branch of a set operation after another.
    let top = |i: &usize| t.t[*i].up == usize::MAX;
    let writes = |i: usize| {
        t.is_any(i, &["INSERT", "UPDATE", "DELETE", "MERGE", "INTO", "VALUES"])
            // `FOR UPDATE`, `FOR NO KEY UPDATE`.
            && !(i > 0 && t.is_any(i - 1, &["FOR", "KEY"]))
    };
    if (0..t.t.len()).filter(top).any(writes) {
        return None;
    }
    let selects: Vec<usize> = (0..t.t.len()).filter(top).filter(|&i| t.is(i, "SELECT")).collect();
    let operators = (0..t.t.len()).filter(top).filter(|&i| t.is_any(i, SET_OPERATORS)).count();
    if selects.is_empty() || operators + 1 != selects.len() {
        return None;
    }
    let mut branches = Vec::with_capacity(selects.len());
    for &at in &selects {
        let hi = t.find(at, t.t.len(), SET_OPERATORS).unwrap_or(t.t.len());
        // A group is found by the item as it is written, and `DISTINCT` by
        // the value.
        if t.is(at + 1, "DISTINCT") || t.find(at, hi, &["GROUP"]).is_some() {
            return None;
        }
        let from = after_quantifier(t, at + 1);
        let ends = ["FROM", "WHERE", "HAVING", "WINDOW", "ORDER", "LIMIT", "OFFSET", "FETCH", "FOR"];
        let mut to = t.find(from, hi, &ends).unwrap_or(hi);
        while to > from && t.text(to - 1) == ";" {
            to -= 1;
        }
        // Each item, without its alias, and where the item ends.
        let items: Vec<(usize, usize, usize)> =
            t.split(from, to).into_iter().map(|(l, h)| (l, t.find(l, h, &["AS"]).unwrap_or(h), h)).collect();
        branches.push(items);
    }
    let mut edits = Vec::new();
    let mut write = |(l, h, end): (usize, usize, usize), cast: bool| {
        let item = t.span(l, h);
        let mut out = if cast { format!("__rdb_shown(({item})::bpchar)") } else { format!("__rdb_shown({item})") };
        if h == end {
            let name = crate::core::rql::join::pg_column_name(item);
            out.push_str(&format!(" AS {}", crate::core::rql::views::quote_ident(&name)));
        }
        edits.push((t.t[l].start, t.t[h - 1].end, out));
    };
    if let [items] = &branches[..] {
        for &(l, h, end) in items {
            if gives(t, l, h, &columns) == Gives::Mixed {
                write((l, h, end), false);
            }
        }
    } else {
        let width = branches[0].len();
        let star = |&(l, h, _): &(usize, usize, usize)| h <= l || t.kind(h - 1) == Some(Kind::Star);
        if branches.iter().any(|b| b.len() != width) || branches.iter().flatten().any(star) {
            return None;
        }
        for at in 0..width {
            let given: Vec<Gives> = branches.iter().map(|b| gives(t, b[at].0, b[at].1, &columns)).collect();
            // The first that has a type says whether the column is `bpchar`.
            let first = given.iter().find(|g| !matches!(g, Gives::Null | Gives::Constant)).copied();
            let char_first = match first {
                // Of one length, which the column then has.
                Some(own @ Gives::Char(_)) if given.iter().all(|g| *g == own || *g == Gives::Null) && given[0] == own => continue,
                Some(Gives::Char(_)) => true,
                Some(Gives::Mixed) => false,
                _ => continue,
            };
            for (branch, g) in branches.iter().zip(&given) {
                match g {
                    Gives::Char(_) | Gives::Mixed => write(branch[at], false),
                    _ if char_first => write(branch[at], true),
                    _ => {}
                }
            }
        }
    }
    if edits.is_empty() { None } else { Some(with_edits(sql, edits)) }
}

fn gives(t: &Text<'_>, l: usize, h: usize, columns: &[(String, u32)]) -> Gives {
    if h <= l {
        return Gives::Other;
    }
    if h == l + 1 && t.is(l, "NULL") {
        return Gives::Null;
    }
    if h == l + 1 && t.text(l).starts_with('\'') {
        return Gives::Constant;
    }
    let named = |i: usize| t.name(i).and_then(|name| columns.iter().find(|(c, _)| c.eq_ignore_ascii_case(&name))).map(|(_, n)| *n);
    let column = match h - l {
        1 => Some(l),
        3 if t.kind(l + 1) == Some(Kind::Dot) => Some(l + 2),
        _ => None,
    };
    if let Some(i) = column {
        // Two tables' columns of the name may differ in length: which one
        // this is does not tell, so it is none here.
        return match (t.name(i), named(i)) {
            (Some(name), Some(n)) if columns.iter().all(|(c, m)| !c.eq_ignore_ascii_case(&name) || *m == n) => Gives::Char(n),
            (_, Some(_)) => Gives::Mixed,
            _ => Gives::Other,
        };
    }
    let whole = (t.is(l, "CASE") && t.is(h - 1, "END"))
        || (t.is_any(l, &["COALESCE", "GREATEST", "LEAST"]) && t.paren(l + 1) && t.t[l + 1].mate == h - 1);
    if whole {
        let reads = (l..h).any(|i| named(i).is_some() || t.is_any(i, &["CHAR", "CHARACTER", "BPCHAR"]));
        return if reads { Gives::Mixed } else { Gives::Other };
    }
    let item = t.span(l, h);
    let cast = item.rfind("::").and_then(|at| parse_text_typmod(item[at + 2..].trim()));
    match cast {
        Some(Ok(TextTypmod::Bpchar(0))) => Gives::Mixed,
        Some(Ok(TextTypmod::Bpchar(n))) => Gives::Char(n),
        _ => Gives::Other,
    }
}

#[cfg(test)]
mod tests {
    use super::rewrite;

    fn chars(name: &str) -> Option<Vec<(String, u32)>> {
        (name == "t").then(|| vec![("c".to_string(), 4), ("d".to_string(), 6)])
    }

    #[test]
    fn an_item_with_no_length_of_its_own_is_shown_with_its_blanks() {
        for (sql, expected) in [
            ("SELECT coalesce(c, 'zz') FROM t", "SELECT __rdb_shown(coalesce(c, 'zz')) AS \"coalesce\" FROM t"),
            ("SELECT id, case when id = 1 then c else d end AS x FROM t", "SELECT id, __rdb_shown(case when id = 1 then c else d end) AS x FROM t"),
            (
                "SELECT c FROM t UNION SELECT d FROM t ORDER BY c",
                "SELECT __rdb_shown(c) AS c FROM t UNION SELECT __rdb_shown(d) AS d FROM t ORDER BY c",
            ),
            (
                "SELECT 1, c FROM t UNION ALL SELECT 2, 'q'",
                "SELECT 1, __rdb_shown(c) AS c FROM t UNION ALL SELECT 2, __rdb_shown(('q')::bpchar) AS \"?column?\"",
            ),
        ] {
            assert_eq!(rewrite(sql, &chars).map(|s| s.replace(" AS coalesce", " AS \"coalesce\"")).as_deref(), Some(expected), "{sql}");
        }
    }

    #[test]
    fn any_other_statement_is_left() {
        for sql in [
            "SELECT c FROM t",
            "SELECT c FROM t UNION SELECT c FROM t",
            "SELECT c FROM t UNION ALL SELECT NULL",
            "SELECT v FROM t UNION SELECT c FROM t",
            "SELECT coalesce(v, 'zz') FROM t",
            "SELECT DISTINCT coalesce(c, 'zz') FROM t",
            "SELECT coalesce(c, 'zz') FROM t GROUP BY 1",
            "SELECT x FROM (SELECT coalesce(c, 'zz') x FROM t) s",
            "SELECT coalesce(c, 'zz') INTO v FROM t",
        ] {
            assert_eq!(rewrite(sql, &chars), None, "{sql}");
        }
    }
}
