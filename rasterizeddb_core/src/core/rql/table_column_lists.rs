//! A table's alias with a column list, `FROM t AS x(a, b)`, as the derived
//! table it means: `FROM (SELECT id AS a, name AS b, v FROM t) AS x`.
//!
//! PostgreSQL renames the table's first columns, in their order, and keeps
//! the rest. The engine read the list as a call and refused the statement
//! ("syntax error at or near "x(a)"", "missing FROM-clause entry for table
//! "x""). The columns come from the schema, or from the query of a `WITH`
//! item, so only what is known is rewritten. A function in `FROM` is left
//! alone, and so is a list longer than the table, which [`too_many_names`]
//! refuses. A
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
        // `ONLY t` goes with its table: before a derived table it is no SQL.
        let before = sql[..r.span.start].trim_end();
        let word = before.bytes().rposition(|b| !is_identifier_byte(b)).map_or(0, |p| p + 1);
        let start = if before[word..].eq_ignore_ascii_case("ONLY") { word } else { r.span.start };
        let relation = &sql[start..r.span.end];
        edits.push((start, list_close + 1, format!("(SELECT {} FROM {relation}) AS {alias}", items.join(", "))));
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

/// Whether an alias may be followed by a list in `sql`: `x (`, `AS x(`,
/// `) x(`, `"X" (`. Looked at for every statement: no more than the words
/// before each parenthesis.
fn may_list_names(sql: &str) -> bool {
    let bytes = sql.as_bytes();
    memchr::memchr_iter(b'(', bytes).any(|open| {
        let before = bytes[..open].trim_ascii_end();
        if before.last() == Some(&b'"') {
            return true;
        }
        let word_at = before.iter().rposition(|b| !is_identifier_byte(*b)).map_or(0, |p| p + 1);
        let lead = before[..word_at].trim_ascii_end();
        if word_at == before.len() || lead.len() == word_at {
            return false;
        }
        match lead.last() {
            Some(b')' | b'"') => true,
            Some(b) if is_identifier_byte(*b) => {
                let from = lead.iter().rposition(|b| !is_identifier_byte(*b)).map_or(0, |p| p + 1);
                let is = |word: &[u8], among: &[&str]| among.iter().any(|k| word.eq_ignore_ascii_case(k.as_bytes()));
                !is(&lead[from..], &["SELECT", "WHERE", "AND", "OR", "BY", "ON", "NOT", "FROM", "JOIN", "INTO", "TABLE", "SET", "THEN", "ELSE", "WHEN"])
                    && !is(&before[word_at..], &["IN", "ANY", "ALL", "AND", "OR", "VALUES", "OVER", "FILTER", "USING", "ON", "FROM", "WHERE"])
            }
            _ => false,
        }
    })
}

/// Why a column list of `sql` has more names than what it names has columns,
/// PostgreSQL's 42P10. The list was dropped, and the columns came under names
/// of their own.
pub(crate) fn too_many_names(sql: &str, columns_of: &dyn Fn(&str) -> Option<Vec<String>>) -> Option<String> {
    let with_list = crate::core::rql::cte::has_with_clause(sql) && sql.contains('(');
    if !with_list && !may_list_names(sql) {
        return None;
    }
    let told = |what: &str, name: &str, has: usize, given: usize| {
        let name = match name.strip_prefix('"').and_then(|n| n.strip_suffix('"')) {
            Some(quoted) => quoted.replace("\"\"", "\""),
            None => name.to_ascii_lowercase(),
        };
        (given > has).then(|| format!("{what} \"{name}\" has {has} columns available but {given} columns specified"))
    };
    let given = |open: usize, close: usize| {
        let names: Vec<&str> = split_top_level(&sql[open + 1..close], b',').into_iter().map(str::trim).collect();
        names.iter().all(|n| plain_name(n)).then_some(names.len())
    };
    let ctes = crate::core::rql::views::cte_names(sql);
    let of_tables = |name: &str| if ctes.contains(&name.to_ascii_lowercase()) { None } else { columns_of(name) };
    if with_list {
        for (name, listed, body) in listed_with_items(sql) {
            if let Some(has) = super::outer_columns::output_width(sql, body.start, body.end, &of_tables)
                && let Some(message) = told("WITH query", name, has, listed)
            {
                return Some(message);
            }
        }
    }
    let with = WithItems::of(sql, &ctes, columns_of);
    for r in crate::core::rql::lock_set::relation_references(sql) {
        if r.mode != crate::core::mvcc::table_locks::TableMode::AccessShare {
            continue;
        }
        let Some((alias, open, close)) = alias_with_list(sql, r.span.end) else { continue };
        let Some(given) = given(open, close) else { continue };
        let item = ctes.contains(&r.name.to_ascii_lowercase());
        let columns = if item { with.columns(&r.name, r.span.start) } else { columns_of(&r.name) };
        if let Some(message) = columns.and_then(|columns| told("table", alias, columns.len(), given)) {
            return Some(message);
        }
    }
    // Derived tables.
    let bytes = sql.as_bytes();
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
            || !(before.ends_with(',') || ["FROM", "JOIN", "LATERAL"].iter().any(|k| word.eq_ignore_ascii_case(k)))
        {
            continue;
        }
        let close = matching_close(sql, open)?;
        let Some((alias, list_open, list_close)) = alias_with_list(sql, close + 1) else { continue };
        let Some(given) = given(list_open, list_close) else { continue };
        if let Some(has) = super::outer_columns::output_width(sql, body_at, close, &of_tables)
            && let Some(message) = told("table", alias, has, given)
        {
            return Some(message);
        }
    }
    None
}

/// [`too_many_names`] over `database`'s tables and views. (Not one that a
/// temporary table of the session stands before, whose columns are others.)
pub(crate) fn too_many_names_in(database: &crate::core::database::Database, sql: &str) -> Option<String> {
    too_many_names(sql, &|name: &str| (!super::own_temporaries::holds(name)).then(|| columns_in(database, name)).flatten())
}

/// The items of the `WITH` clause `sql` begins with that have a column list:
/// the name, how many names the list has, and where the query is.
fn listed_with_items(sql: &str) -> Vec<(&str, usize, std::ops::Range<usize>)> {
    let bytes = sql.as_bytes();
    let past = |mut at: usize| {
        while at < bytes.len() && bytes[at].is_ascii_whitespace() {
            at += 1;
        }
        at
    };
    let word = |at: usize| at + bytes[at..].iter().take_while(|b| is_identifier_byte(**b)).count();
    let mut found = Vec::new();
    let mut at = past(0);
    if !crate::core::sql_scan::starts_with_keyword(&sql[at..], "WITH") {
        return found;
    }
    at = past(at + "WITH".len());
    if crate::core::sql_scan::starts_with_keyword(&sql[at..], "RECURSIVE") {
        at = past(at + "RECURSIVE".len());
    }
    loop {
        let name_at = at;
        let end = if bytes.get(at) == Some(&b'"') { quoted_end(bytes, at, b'"') } else { word(at) };
        if end == name_at {
            return found;
        }
        at = past(end);
        let mut listed = 0;
        if bytes.get(at) == Some(&b'(') {
            let Some(close) = matching_close(sql, at) else { return found };
            listed = split_top_level(&sql[at + 1..close], b',').len();
            at = past(close + 1);
        }
        for keyword in ["AS", "NOT", "MATERIALIZED"] {
            if crate::core::sql_scan::starts_with_keyword(&sql[at..], keyword) {
                at = past(at + keyword.len());
            }
        }
        if bytes.get(at) != Some(&b'(') {
            return found;
        }
        let Some(close) = matching_close(sql, at) else { return found };
        if listed > 0 {
            found.push((&sql[name_at..end], listed, past(at + 1)..close));
        }
        at = past(close + 1);
        if bytes.get(at) != Some(&b',') {
            return found;
        }
        at = past(at + 1);
    }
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
        // `(SELECT * FROM t, u) x(a, b, c, d)`, whose columns have one name
        // twice: named where the `*` stands, by their relations.
        if twice
            && alias != ARRAY_ALIAS
            && names.len() <= columns.len()
            && let Some(named) = star_named(body, &names, columns.len(), columns_of)
        {
            return Some(format!("{}({named}) AS {alias}{}", &sql[..open], &sql[list_close + 1..]));
        }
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

/// `body`, a `SELECT` of `width` columns, with each `*` of its list as the
/// columns it stands for, `t."id"`, the first of them all named by `names`.
/// `None` where one's are not known here, a `USING` or `NATURAL` merges some,
/// or one name would still stand for two. A name given here is not one its
/// `ORDER BY` or `DISTINCT ON` may read: under one, they are given outside it.
fn star_named(body: &str, names: &[&str], width: usize, columns_of: &dyn Fn(&str) -> Option<Vec<String>>) -> Option<String> {
    use crate::core::rql::join::find_keyword;
    let from = find_keyword(body, "FROM", 0)?;
    // Looked for after the FROM: `0 AS offset` may stand before it.
    let source_at = from + "FROM".len();
    let ends = super::outer_columns::AFTER_FROM.iter().filter_map(|w| find_keyword(body, w, source_at));
    let source = &body[source_at..ends.min().unwrap_or(body.len())];
    if ["USING", "NATURAL"].iter().any(|w| find_keyword(source, w, 0).is_some())
        || ["UNION", "INTERSECT", "EXCEPT"].iter().any(|w| find_keyword(body, w, 0).is_some())
    {
        return None;
    }
    let relations = super::join_write::source_relations(source);
    let list = super::cte::without_set_quantifier(&body["SELECT".len()..from]);
    let head = body[..from - list.len()].trim_end();
    let sorted = head.ends_with(')') || find_keyword(body, "ORDER", from).is_some();
    let mut items: Vec<(String, Option<String>)> = Vec::with_capacity(width);
    for item in split_top_level(list, b',') {
        let Some(qualifier) = item.strip_suffix('*').map(str::trim_end).filter(|q| q.is_empty() || q.ends_with('.')) else {
            if sorted {
                return None;
            }
            let (expr, alias) = super::lexer_query::split_alias(item);
            items.push((expr.trim().to_string(), alias.or_else(|| Some(super::join::pg_column_name(expr)))));
            continue;
        };
        let of = qualifier.trim_end_matches('.').trim().trim_matches('"');
        let read: Vec<_> = relations.iter().filter(|r| of.is_empty() || r.label.eq_ignore_ascii_case(of)).collect();
        if read.is_empty() || !of.is_empty() && read.len() > 1 {
            return None;
        }
        for r in read {
            if r.written.is_empty() || !r.columns.is_empty() {
                return None;
            }
            for column in columns_of(r.table.as_deref()?)? {
                items.push((format!("{}.{}", r.written, crate::core::rql::views::quote_ident(&column)), Some(column)));
            }
        }
    }
    if items.len() != width {
        return None;
    }
    let mut shown: Vec<String> = Vec::with_capacity(width);
    let mut outside: Vec<String> = Vec::new();
    let mut given: Vec<String> = Vec::with_capacity(width);
    for (n, (expr, own)) in items.into_iter().enumerate() {
        let name = names.get(n).map(|name| name.to_string()).or_else(|| own.map(|own| crate::core::rql::views::quote_ident(&own)))?;
        let plain = match name.strip_prefix('"').and_then(|n| n.strip_suffix('"')) {
            Some(quoted) => quoted.to_string(),
            None => name.to_ascii_lowercase(),
        };
        if given.contains(&plain) {
            return None;
        }
        given.push(plain);
        if sorted {
            shown.push(format!("{expr} AS __c{n}"));
            outside.push(format!("__c{n} AS {name}"));
        } else {
            shown.push(format!("{expr} AS {name}"));
        }
    }
    let named = format!("{head} {} {}", shown.join(", "), &body[from..]);
    Some(if sorted { format!("SELECT {} FROM ({named}) AS __listed", outside.join(", ")) } else { named })
}

/// [`rewrite`] over `database`'s tables, their visible columns.
pub(crate) fn rewrite_in(database: &crate::core::database::Database, sql: &str) -> Option<String> {
    rewrite(sql, &|name: &str| columns_in(database, name))
}

pub(super) fn columns_in(database: &crate::core::database::Database, name: &str) -> Option<Vec<String>> {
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
pub(super) fn plain_name(n: &str) -> bool {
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
    fn only_stays_with_its_table() {
        assert_eq!(
            rewrite("SELECT x.a FROM ONLY ga AS x(a) WHERE x.a = 1", &columns).as_deref(),
            Some(r#"SELECT x.a FROM (SELECT "id" AS a, "name", "v" FROM ONLY ga) AS x WHERE x.a = 1"#)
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
            // One name for two columns, which nothing tells apart.
            "SELECT x.a FROM (SELECT * FROM ga g, ga h) AS x(a)",
            "SELECT x.a FROM (SELECT *, 1 AS id FROM ga ORDER BY id) AS x(a)",
        ] {
            assert_eq!(rewrite(kept, &columns), None, "{kept}");
        }
    }

    /// Breaks when a `*` that gives one name twice keeps its list, or a name
    /// of the list is what the `ORDER BY` inside reads.
    #[test]
    fn a_list_over_a_star_of_several_tables_names_each_column() {
        for (sql, there) in [
            (
                "SELECT x.a FROM (SELECT * FROM ga g, ga JOIN ga h ON true WHERE g.v = 1) AS x(a, b, c, d, e, f, i, j, k)",
                r#"SELECT x.a FROM (SELECT g."id" AS a, g."name" AS b, g."v" AS c, ga."id" AS d, ga."name" AS e, ga."v" AS f, h."id" AS i, h."name" AS j, h."v" AS k FROM ga g, ga JOIN ga h ON true WHERE g.v = 1) AS x"#,
            ),
            (
                "SELECT x.a FROM (SELECT *, 1 AS id FROM ga) AS x(a)",
                r#"SELECT x.a FROM (SELECT ga."id" AS a, ga."name" AS "name", ga."v" AS "v", 1 AS "id" FROM ga) AS x"#,
            ),
            // A clause's word as a name, before the FROM.
            (
                "SELECT x.i FROM (SELECT *, 0 AS offset FROM ga g, ga h) x(a, b, c, d, e, f, i)",
                r#"SELECT x.i FROM (SELECT g."id" AS a, g."name" AS b, g."v" AS c, h."id" AS d, h."name" AS e, h."v" AS f, 0 AS i FROM ga g, ga h) AS x"#,
            ),
            (
                "SELECT x.v FROM (SELECT g.*, h.id, h.name FROM ga g, ga h) x(v, b, c, d, e)",
                r#"SELECT x.v FROM (SELECT g."id" AS v, g."name" AS b, g."v" AS c, h.id AS d, h.name AS e FROM ga g, ga h) AS x"#,
            ),
            (
                "SELECT x.v FROM (SELECT g.*, h.* FROM ga g, ga h ORDER BY g.v LIMIT 1) x(v, b, c, d, e, f)",
                r#"SELECT x.v FROM (SELECT __c0 AS v, __c1 AS b, __c2 AS c, __c3 AS d, __c4 AS e, __c5 AS f FROM (SELECT g."id" AS __c0, g."name" AS __c1, g."v" AS __c2, h."id" AS __c3, h."name" AS __c4, h."v" AS __c5 FROM ga g, ga h ORDER BY g.v LIMIT 1) AS __listed) AS x"#,
            ),
        ] {
            assert_eq!(rewrite(sql, &columns).as_deref(), Some(there), "{sql}");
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
            (
                "SELECT q FROM (SELECT * FROM unnest(a, b)) AS z(q)",
                r#"SELECT q FROM (SELECT "unnest" AS q, "unnest_1" FROM (SELECT * FROM unnest(a, b)) AS __listed) AS z"#,
            ),
            (
                "SELECT q FROM (SELECT * FROM unnest(a, b) WITH ORDINALITY AS u(k)) AS z(q, r, o)",
                r#"SELECT q FROM (SELECT "k" AS q, "unnest" AS r, "ordinality" AS o FROM (SELECT * FROM unnest(a, b) WITH ORDINALITY AS u(k)) AS __listed) AS z"#,
            ),
        ] {
            assert_eq!(rewrite(sql, &columns).as_deref(), Some(there), "{sql}");
        }
        for kept in [
            // The table, not the item its query is of; an item out of scope.
            "WITH g AS (SELECT 1) SELECT * FROM g AS x(a)",
            "SELECT * FROM (WITH g AS (SELECT id FROM ga) SELECT 1) y, g AS x(a)",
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
    fn a_list_longer_than_its_relation_is_told_of() {
        for (sql, message) in [
            ("SELECT * FROM ga AS x(a, b, c, d)", "table \"x\" has 3 columns available but 4 columns specified"),
            ("SELECT * FROM (SELECT * FROM ga) AS X(a, b, c, d)", "table \"x\" has 3 columns available but 4 columns specified"),
            ("SELECT 1 FROM ga JOIN (SELECT id::text FROM ga) \"X y\" (a, b) ON true", "table \"X y\" has 1 columns available but 2 columns specified"),
            ("SELECT * FROM (SELECT 1 UNION SELECT 2) x(a, b)", "table \"x\" has 1 columns available but 2 columns specified"),
            ("WITH w AS (SELECT id, v FROM ga) SELECT * FROM w x(a, b, c)", "table \"x\" has 2 columns available but 3 columns specified"),
            ("WITH w(a, b, c) AS (SELECT id::int, v FROM ga) SELECT 1", "WITH query \"w\" has 2 columns available but 3 columns specified"),
            ("WITH q AS (SELECT 1), w(a, b, c) AS (VALUES (1, 2)) SELECT 1", "WITH query \"w\" has 2 columns available but 3 columns specified"),
        ] {
            assert_eq!(too_many_names(sql, &columns).as_deref(), Some(message), "{sql}");
        }
        for fits in [
            "SELECT * FROM ga AS x(a, b, c)",
            "SELECT * FROM nosuch AS x(a, b, c, d)",
            "SELECT * FROM ga WHERE id IN (1, 2, 3, 4) AND v IN (SELECT 1)",
            "INSERT INTO ga (id, name, v, w) SELECT 1, 2, 3, 4",
            "WITH ga AS (SELECT 1, 2, 3, 4) SELECT * FROM ga AS x(a, b, c, d)",
            "WITH w(a, b) AS (SELECT * FROM nosuch) SELECT * FROM w x(a, b, c)",
            "SELECT count(*) FROM ga x GROUP BY lower(name), upper(name)",
            "SELECT '(SELECT 1) x(a, b)' FROM ga",
        ] {
            assert_eq!(too_many_names(fits, &columns), None, "{fits}");
        }
        assert!(!may_list_names("SELECT lower(a), max(b) FROM t WHERE id IN (1) AND abs(c) = 2 ORDER BY upper(a)"));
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
