//! A table's alias with a column list, `FROM t AS x(a, b)`, as the derived
//! table it means: `FROM (SELECT id AS a, name AS b, v FROM t) AS x`.
//!
//! PostgreSQL renames the table's first columns, in their order, and keeps
//! the rest. The engine read the list as a call and refused the statement
//! ("syntax error at or near "x(a)"", "missing FROM-clause entry for table
//! "x""). The columns come from the schema, or from the query of a `WITH`
//! item, so only what is known is rewritten. A function in `FROM` is left
//! alone, and so is a list longer than the table, which fails as before. A
//! view expanded by then has become a derived table;
//! `sql_scan::derived_column_lists` renames its list here, as it does for one
//! written by hand.

use crate::core::sql_scan::{ARRAY_ALIAS, ARRAY_OF_ALL, is_identifier_byte, matching_close, quoted_end, split_top_level};

/// `sql` with each table alias column list written out, `None` when it has
/// none. `columns_of` gives a table's columns in order, `None` for no table.
pub(crate) fn rewrite(sql: &str, columns_of: &dyn Fn(&str) -> Option<Vec<String>>) -> Option<String> {
    // Cheap tests first: this runs on every statement.
    if !sql.contains('(')
        || !(crate::core::sql_scan::contains_ignore_ascii_case(sql, b"from")
            || crate::core::sql_scan::contains_ignore_ascii_case(sql, b"join"))
    {
        return None;
    }
    let ctes = crate::core::rql::views::cte_names(sql);
    let with = WithItems::of(sql, &ctes, columns_of);
    let mut edits: Vec<(usize, usize, String)> = Vec::new();
    for r in crate::core::rql::lock_set::relation_references(sql) {
        if r.mode != crate::core::mvcc::table_locks::TableMode::AccessShare {
            continue;
        }
        let item = ctes.contains(&r.name.to_ascii_lowercase());
        let Some((alias, list_open, list_close)) = alias_with_list(sql, r.span.end) else { continue };
        let names: Vec<&str> = split_top_level(&sql[list_open + 1..list_close], b',').into_iter().map(str::trim).collect();
        if names.is_empty() || !names.iter().all(|n| plain_name(n)) {
            continue;
        }
        let columns = if item { with.columns(&r.name, r.span.start) } else { columns_of(&r.name) };
        let Some(columns) = columns else { continue };
        if names.len() > columns.len() {
            continue;
        }
        let items: Vec<String> = columns
            .iter()
            .enumerate()
            .map(|(i, column)| {
                let column = crate::core::rql::views::quote_ident(column);
                match names.get(i) {
                    Some(name) => format!("{column} AS {name}"),
                    None => column,
                }
            })
            .collect();
        let relation = &sql[r.span.clone()];
        edits.push((r.span.start, list_close + 1, format!("(SELECT {} FROM {relation}) AS {alias}", items.join(", "))));
    }
    let rewritten = if edits.is_empty() {
        None
    } else {
        edits.sort_by_key(|e| e.0);
        let mut out = String::with_capacity(sql.len() + 64);
        let mut copied = 0;
        for (start, end, text) in edits {
            if start < copied {
                return None;
            }
            out.push_str(&sql[copied..start]);
            out.push_str(&text);
            copied = end;
        }
        out.push_str(&sql[copied..]);
        Some(out)
    };
    // A view's list, now on the derived table it expanded to.
    let rewritten = match crate::core::sql_scan::derived_column_lists(rewritten.as_deref().unwrap_or(sql)) {
        Some(text) => Some(text),
        None => rewritten,
    };
    // One over a `*`: a function's query put in its place is often that.
    let of_tables = |name: &str| match ctes.contains(&name.to_ascii_lowercase()) {
        // (Not one that is called as a table is, which its own query may read.)
        true if columns_of(name).is_none() => with.only(name),
        true => None,
        false => columns_of(name),
    };
    let mut rewritten = rewritten;
    for _ in 0..16 {
        match star_list(rewritten.as_deref().unwrap_or(sql), &of_tables) {
            Some(text) => rewritten = Some(text),
            None => break,
        }
    }
    rewritten
}

/// The `WITH` items a statement begins with, and where each is in scope.
struct WithItems<'a> {
    sql: &'a str,
    columns: Vec<(String, Option<Vec<String>>)>,
}

impl<'a> WithItems<'a> {
    fn of(sql: &'a str, names: &[String], columns_of: &dyn Fn(&str) -> Option<Vec<String>>) -> Self {
        let columns = if names.is_empty() { Vec::new() } else { super::outer_columns::with_columns(sql, columns_of) };
        WithItems { sql, columns }
    }

    /// The columns of the one item called `name`.
    fn only(&self, name: &str) -> Option<Vec<String>> {
        let mut named = self.columns.iter().filter(|(item, _)| item.eq_ignore_ascii_case(name));
        let (_, columns) = named.next()?;
        // (An expression without a name is no column to be read by one.)
        let columns = columns.clone().filter(|columns| !columns.iter().any(|c| c == "?column?"));
        columns.filter(|_| named.next().is_none())
    }

    /// The columns of the item that `name`, written at byte `at`, reads.
    fn columns(&self, name: &str, at: usize) -> Option<Vec<String>> {
        use crate::core::rql::lock_set::{cte_at, cte_items, tokens_spanned};
        let columns = self.only(name)?;
        let (toks, spans) = tokens_spanned(self.sql);
        let items = cte_items(&toks);
        // An item of another clause may have the name too.
        if items.iter().filter(|item| item.name.eq_ignore_ascii_case(name)).count() != 1 {
            return None;
        }
        cte_at(&items, name, spans.partition_point(|span| span.start < at))?;
        Some(columns)
    }
}

/// Why the array of a query of `*` ([`crate::core::sql_scan::array_subqueries`])
/// could not be read: it has more columns than one, or they are not known.
pub(crate) fn unread_array(database: &crate::core::database::Database, sql: &str) -> Option<(&'static str, String)> {
    let at = sql.find(ARRAY_OF_ALL)?;
    let close = sql[..at].trim_end().len().checked_sub(1)?;
    let open = (0..close).rev().find(|open| sql.as_bytes()[*open] == b'(' && matching_close(sql, *open) == Some(close))?;
    let body_at = open + 1 + (sql[open + 1..].len() - sql[open + 1..].trim_start().len());
    let known = super::outer_columns::output_columns(sql, body_at, close, &|name: &str| columns_in(database, name));
    if known.as_ref().is_some_and(|columns| columns.len() > 1) {
        return Some(("42601", "subquery must return only one column".to_string()));
    }
    // A relation that is not there is told of where it is read.
    let ctes = crate::core::rql::views::cte_names(sql);
    let missing = crate::core::rql::lock_set::relation_references(&sql[body_at..close]).iter().any(|r| {
        let name = r.name.to_ascii_lowercase();
        !name.starts_with("pg_") && !name.contains('.') && !ctes.contains(&name) && database.schema_view(&r.name).is_none()
    });
    (!missing).then(|| {
        ("0A000", "ARRAY(SELECT * …) over this FROM list is not supported; name the column in place of *".to_string())
    })
}

/// The first derived table with a column list and a `*` in its select list,
/// as one over it that names each column: `(SELECT * FROM t) AS x(a)` is
/// `(SELECT "id" AS a, "v" FROM (SELECT * FROM t) AS __listed) AS x`. One that
/// reads the items before it is a `LATERAL` item, whose list `rql::lateral`
/// reads.
fn star_list(sql: &str, columns_of: &dyn Fn(&str) -> Option<Vec<String>>) -> Option<String> {
    let bytes = sql.as_bytes();
    if memchr::memchr(b'*', bytes).is_none() {
        return None;
    }
    let mut i = 0;
    while i < bytes.len() {
        if let Some(end) = crate::core::sql_scan::skip_quoted(bytes, i).or_else(|| crate::core::sql_scan::skip_comment(bytes, i)) {
            i = end.max(i + 1);
            continue;
        }
        let open = i;
        i += 1;
        if bytes[open] != b'(' {
            continue;
        }
        let body_at = open + 1 + (sql[open + 1..].len() - sql[open + 1..].trim_start().len());
        let before = sql[..open].trim_end();
        let word = &before[before.bytes().rposition(|b| !is_identifier_byte(b)).map_or(0, |p| p + 1)..];
        if !crate::core::sql_scan::starts_with_keyword(&sql[body_at..], "SELECT")
            || !(before.ends_with(',') || ["FROM", "JOIN"].iter().any(|k| word.eq_ignore_ascii_case(k)))
        {
            continue;
        }
        let close = matching_close(sql, open)?;
        let Some((alias, list_open, list_close)) = alias_with_list(sql, close + 1) else { continue };
        let names: Vec<&str> = split_top_level(&sql[list_open + 1..list_close], b',').into_iter().map(str::trim).collect();
        let body = &sql[body_at..close];
        if names.is_empty()
            || !names.iter().all(|n| plain_name(n))
            || alias != ARRAY_ALIAS
                && super::lateral::qualified_references(body).iter().any(|(q, _)| !super::lateral::binds_name(body, q))
        {
            continue;
        }
        let Some(columns) = super::outer_columns::output_columns(sql, body_at, close, columns_of) else { continue };
        let twice = columns.iter().enumerate().any(|(n, c)| columns[..n].contains(c));
        if names.len() > columns.len() || twice || alias == ARRAY_ALIAS && columns.len() != 1 {
            continue;
        }
        let items: Vec<String> = columns
            .iter()
            .enumerate()
            .map(|(n, column)| {
                let column = crate::core::rql::views::quote_ident(column);
                names.get(n).map_or_else(|| column.clone(), |name| format!("{column} AS {name}"))
            })
            .collect();
        return Some(format!(
            "{}(SELECT {} FROM {} AS __listed) AS {alias}{}",
            &sql[..open],
            items.join(", "),
            &sql[open..=close],
            &sql[list_close + 1..]
        ));
    }
    None
}

/// [`rewrite`] over `database`'s tables, their visible columns.
pub(crate) fn rewrite_in(database: &crate::core::database::Database, sql: &str) -> Option<String> {
    rewrite(sql, &|name: &str| columns_in(database, name))
}

fn columns_in(database: &crate::core::database::Database, name: &str) -> Option<Vec<String>> {
    database.schema_view(name).map(|view| {
        view.schema()
            .fields
            .iter()
            .filter(|f| !f.is_deleted && !crate::core::rql::nullable::is_hidden(&f.name))
            .map(|f| f.name.clone())
            .collect()
    })
}

/// A plain or quoted name, nothing else.
fn plain_name(n: &str) -> bool {
    (n.len() >= 2 && n.starts_with('"') && n.ends_with('"'))
        || (!n.is_empty() && n.bytes().all(is_identifier_byte) && !n.as_bytes()[0].is_ascii_digit())
}

/// After a relation ending at `at`: `[AS] alias (`…`)`, as the alias and
/// where its list opens and closes.
fn alias_with_list(sql: &str, at: usize) -> Option<(&str, usize, usize)> {
    const NOT_ALIASES: &[&str] = &[
        "AND", "OR", "NOT", "IN", "IS", "AS", "ON", "USING", "JOIN", "LEFT", "RIGHT", "FULL", "INNER", "CROSS",
        "NATURAL", "WHERE", "GROUP", "HAVING", "ORDER", "LIMIT", "OFFSET", "UNION", "INTERSECT", "EXCEPT", "WINDOW",
        "FETCH", "FOR", "LATERAL", "SELECT", "VALUES", "RETURNING", "SET", "TABLESAMPLE", "WITH",
    ];
    let bytes = sql.as_bytes();
    let skip_ws = |mut i: usize| {
        while i < bytes.len() && bytes[i].is_ascii_whitespace() {
            i += 1;
        }
        i
    };
    let mut i = skip_ws(at);
    if i == at {
        // `t(…)` is a call, `t AS` and `t x` need the space.
        return None;
    }
    if bytes.len() > i + 2 && bytes[i..i + 2].eq_ignore_ascii_case(b"AS") && !is_identifier_byte(bytes[i + 2]) {
        i = skip_ws(i + 2);
    }
    let alias_start = i;
    let alias_end = if bytes.get(i) == Some(&b'"') {
        quoted_end(bytes, i, b'"')
    } else {
        let mut j = i;
        while j < bytes.len() && is_identifier_byte(bytes[j]) {
            j += 1;
        }
        j
    };
    if alias_end == alias_start || bytes[alias_start].is_ascii_digit() {
        return None;
    }
    let alias = &sql[alias_start..alias_end];
    if NOT_ALIASES.iter().any(|k| alias.eq_ignore_ascii_case(k)) {
        return None;
    }
    let open = skip_ws(alias_end);
    if bytes.get(open) != Some(&b'(') {
        return None;
    }
    let close = matching_close(sql, open)?;
    Some((alias, open, close))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn columns(name: &str) -> Option<Vec<String>> {
        match name {
            "ga" => Some(vec!["id".into(), "name".into(), "v".into()]),
            _ => None,
        }
    }

    #[test]
    fn a_table_alias_list_renames_the_first_columns() {
        assert_eq!(
            rewrite("SELECT x.a, x.b FROM ga AS x(a, b) ORDER BY 1", &columns).as_deref(),
            Some(r#"SELECT x.a, x.b FROM (SELECT "id" AS a, "name" AS b, "v" FROM ga) AS x ORDER BY 1"#)
        );
        assert_eq!(
            rewrite("SELECT * FROM ga x (p) JOIN ga y(q, r, s) ON x.p = y.q", &columns).as_deref(),
            Some(
                r#"SELECT * FROM (SELECT "id" AS p, "name", "v" FROM ga) AS x JOIN (SELECT "id" AS q, "name" AS r, "v" AS s FROM ga) AS y ON x.p = y.q"#
            )
        );
    }

    #[test]
    fn a_list_over_a_star_names_its_columns() {
        for (sql, there) in [
            (
                "SELECT x.a FROM (SELECT * FROM ga ORDER BY id) AS x(a)",
                r#"SELECT x.a FROM (SELECT "id" AS a, "name", "v" FROM (SELECT * FROM ga ORDER BY id) AS __listed) AS x"#,
            ),
            (
                "SELECT x.a FROM ga JOIN (SELECT g.*, 1 AS o FROM ga g) x(a, b, c, d) ON true",
                r#"SELECT x.a FROM ga JOIN (SELECT "id" AS a, "name" AS b, "v" AS c, "o" AS d FROM (SELECT g.*, 1 AS o FROM ga g) AS __listed) AS x ON true"#,
            ),
            (
                "SELECT x.a FROM (SELECT * FROM (VALUES (1, 2), (3, 4)) v) AS x(a)",
                r#"SELECT x.a FROM (SELECT "column1" AS a, "column2" FROM (SELECT * FROM (VALUES (1, 2), (3, 4)) v) AS __listed) AS x"#,
            ),
        ] {
            assert_eq!(rewrite(sql, &columns).as_deref(), Some(there), "{sql}");
        }
        for kept in [
            "SELECT x.a FROM (SELECT * FROM nosuch) AS x(a)",
            "WITH ga AS (SELECT 1) SELECT x.a FROM (SELECT * FROM ga) AS x(a)",
            "SELECT x.a FROM (SELECT * FROM ga) AS x(a, b, c, d)",
            // `LATERAL`, without the word.
            "SELECT x.a FROM t, (SELECT * FROM ga WHERE ga.id = t.id) AS x(a)",
            "SELECT x.a FROM (SELECT *, 1 AS id FROM ga) AS x(a)",
        ] {
            assert_eq!(rewrite(kept, &columns), None, "{kept}");
        }
    }

    #[test]
    fn a_list_over_a_with_item_or_a_function_names_its_columns() {
        for (sql, there) in [
            (
                "WITH g AS (SELECT id, v FROM ga) SELECT x.a FROM g AS x(a)",
                r#"WITH g AS (SELECT id, v FROM ga) SELECT x.a FROM (SELECT "id" AS a, "v" FROM g) AS x"#,
            ),
            (
                "WITH g(p, q) AS (SELECT * FROM ga) SELECT * FROM g x(a)",
                r#"WITH g(p, q) AS (SELECT * FROM ga) SELECT * FROM (SELECT "p" AS a, "q", "v" FROM g) AS x"#,
            ),
            (
                "WITH g AS (VALUES (1, 2)) SELECT * FROM g AS x(a, b)",
                r#"WITH g AS (VALUES (1, 2)) SELECT * FROM (SELECT "column1" AS a, "column2" AS b FROM g) AS x"#,
            ),
            (
                "WITH g AS (SELECT * FROM generate_series(1, 2)) SELECT z.q FROM g AS z(q)",
                r#"WITH g AS (SELECT * FROM generate_series(1, 2)) SELECT z.q FROM (SELECT "generate_series" AS q FROM g) AS z"#,
            ),
            (
                "SELECT q FROM (SELECT * FROM generate_series(1, 2) s) AS z(q)",
                r#"SELECT q FROM (SELECT "s" AS q FROM (SELECT * FROM generate_series(1, 2) s) AS __listed) AS z"#,
            ),
        ] {
            assert_eq!(rewrite(sql, &columns).as_deref(), Some(there), "{sql}");
        }
        for kept in [
            // The table, not the item its query is of; an item out of scope.
            "WITH g AS (SELECT 1) SELECT * FROM g AS x(a)",
            "SELECT * FROM (WITH g AS (SELECT id FROM ga) SELECT 1) y, g AS x(a)",
            "SELECT q FROM (SELECT * FROM unnest(a, b)) AS z(q)",
        ] {
            assert_eq!(rewrite(kept, &columns), None, "{kept}");
        }
        let all = crate::core::sql_scan::array_subqueries("SELECT ARRAY(SELECT * FROM (SELECT id FROM ga) g)").into_owned();
        assert_eq!(
            rewrite(&all, &columns).as_deref(),
            Some(r#"SELECT COALESCE((SELECT array_agg(__arr_v) FROM (SELECT "id" AS __arr_v FROM (SELECT * FROM (SELECT id FROM ga) g) AS __listed) AS __arr), '{}'::text[])"#)
        );
        let two = crate::core::sql_scan::array_subqueries("SELECT ARRAY(SELECT * FROM ga)").into_owned();
        assert_eq!(rewrite(&two, &columns), None);
    }

    #[test]
    fn what_is_no_table_alias_list_is_left() {
        // An alias without a list, a function, a CTE, an unknown table, a
        // list longer than the table.
        assert_eq!(rewrite("SELECT * FROM ga x WHERE x.id IN (1, 2)", &columns), None);
        assert_eq!(rewrite("SELECT * FROM generate_series(1, 3) AS g(n)", &columns), None);
        assert_eq!(rewrite("WITH ga AS (SELECT 1) SELECT * FROM ga AS x(a)", &columns), None);
        assert_eq!(rewrite("SELECT * FROM nosuch AS x(a)", &columns), None);
        assert_eq!(rewrite("SELECT * FROM ga AS x(a, b, c, d)", &columns), None);
        assert_eq!(rewrite("SELECT * FROM ga WHERE id IN (1)", &columns), None);
    }
}
