//! `JOIN … USING (cols)` and `NATURAL JOIN`, as the `ON` joins they mean.
//!
//! `a JOIN b USING (id)` joins on `a.id = b.id` and merges the two `id`s into
//! one output column: `id` named bare is that column (the left side's for an
//! inner or LEFT join, the right side's for a RIGHT join, the first non-NULL
//! of the two for a FULL join), and `*` lists it once, first, followed by
//! the rest of the left side's columns and then the right side's. `NATURAL`
//! is `USING` over every column name the two sides share. Both were "JOIN of
//! 'b' is missing its ON condition".
//!
//! The rewrite keeps the statement a join this engine reads: the `ON`
//! equalities, `*` expanded into the merged list (each column under its own
//! name), and every bare reference to a merged column replaced by what it
//! is. A derived table's columns are the names of its select list. An item of
//! the `FROM` list that has no join of its own may have columns nothing here
//! knows (a function's, a CTE's): `*` lists it as `item.*`. Left alone: a
//! statement other than a SELECT, and a join of a relation whose columns are
//! not known here.

use crate::core::rql::join::find_keyword;

const CLAUSE_ENDS: &[&str] = &[
    "WHERE",
    "GROUP",
    "HAVING",
    "ORDER",
    "LIMIT",
    "OFFSET",
    "FETCH",
    "FOR",
    "WINDOW",
    "UNION",
    "INTERSECT",
    "EXCEPT",
];

/// A refusal PostgreSQL makes too: `(sqlstate, message)`.
pub(crate) type Refusal = (&'static str, String);

/// A name bare where it reads back as itself (lower case, a letter or `_`
/// first), quoted otherwise: a quoted qualifier (`"t".id`) is not always
/// matched to its alias here, so the bare form is the safer one.
fn quote(name: &str) -> String {
    let plain = name
        .bytes()
        .next()
        .is_some_and(|b| b.is_ascii_lowercase() || b == b'_')
        && name
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_')
        && !matches!(
            name,
            "user"
                | "order"
                | "group"
                | "select"
                | "from"
                | "where"
                | "table"
                | "end"
                | "all"
                | "and"
                | "or"
                | "not"
                | "as"
                | "on"
                | "in"
                | "is"
                | "null"
                | "true"
                | "false"
                | "case"
                | "when"
                | "then"
                | "else"
                | "limit"
                | "offset"
                | "union"
                | "join"
                | "left"
                | "right"
                | "full"
                | "inner"
                | "outer"
                | "using"
                | "natural"
                | "cross"
                | "having"
                | "distinct"
                | "default"
                | "check"
                | "column"
                | "primary"
                | "references"
                | "unique"
                | "constraint"
                | "desc"
                | "asc"
        );
    if plain {
        name.to_string()
    } else {
        crate::core::rql::views::quote_ident(name)
    }
}

fn unquote(name: &str) -> String {
    let t = name.trim();
    if t.len() >= 2 && t.starts_with('"') && t.ends_with('"') {
        t[1..t.len() - 1].replace("\"\"", "\"")
    } else {
        t.to_ascii_lowercase()
    }
}

/// One relation of the `FROM` list and how it joins.
struct Joined {
    table: String,
    label: String,
    /// The join words before `JOIN` (`LEFT`, `FULL OUTER`, …), upper case.
    kind: String,
    natural: bool,
    using: Option<Vec<String>>,
    /// Everything after the relation and its alias: `ON …`, or empty.
    rest: String,
}

/// The `FROM` list split into its relations, or `None` for one this does
/// not read (parentheses other than a USING list).
fn split_from(from: &str) -> Option<Vec<Joined>> {
    let mut out: Vec<Joined> = Vec::new();
    let upper = from.to_ascii_uppercase();
    let bytes = from.as_bytes();
    // Every top-level `JOIN`, with the join words in front of it.
    let mut joins: Vec<usize> = Vec::new();
    let mut at = 0;
    while let Some(j) = find_keyword(from, "JOIN", at) {
        joins.push(j);
        at = j + 4;
    }
    let word_before = |end: usize| -> Option<(usize, String)> {
        let head = from[..end].trim_end();
        let start = head.char_indices().rev().find(|&(_, c)| c.is_whitespace()).map_or(0, |(p, c)| p + c.len_utf8());
        Some((start, head[start..].to_ascii_uppercase()))
    };
    // Where each join's words begin.
    let mut starts: Vec<(usize, String, bool)> = Vec::new();
    for &j in &joins {
        let mut begin = j;
        let mut words: Vec<String> = Vec::new();
        let mut natural = false;
        while let Some((s, w)) = word_before(begin) {
            match w.as_str() {
                "LEFT" | "RIGHT" | "FULL" | "INNER" | "OUTER" | "CROSS" => {
                    words.insert(0, w);
                    begin = s;
                }
                "NATURAL" => {
                    natural = true;
                    begin = s;
                }
                _ => break,
            }
        }
        starts.push((begin, words.join(" "), natural));
    }
    let first_end = starts.first().map_or(from.len(), |(b, _, _)| *b);
    let first = from[..first_end].trim();
    if first.contains(',') || first.contains('(') {
        return None;
    }
    let relation = |text: &str| -> Option<(String, String)> {
        let mut parts = text.split_whitespace();
        let table = parts.next()?.to_string();
        let alias = match parts.next() {
            Some(w) if w.eq_ignore_ascii_case("AS") => parts.next().map(str::to_string),
            other => other.map(str::to_string),
        };
        if parts.next().is_some() {
            return None;
        }
        let table_name = unquote(table.rsplit('.').next().unwrap_or(&table));
        Some((
            table_name.clone(),
            alias.map(|a| unquote(&a)).unwrap_or(table_name),
        ))
    };
    let (table, label) = relation(first)?;
    out.push(Joined {
        table,
        label,
        kind: String::new(),
        natural: false,
        using: None,
        rest: String::new(),
    });
    for (i, &j) in joins.iter().enumerate() {
        let end = starts.get(i + 1).map_or(from.len(), |(b, _, _)| *b);
        let body = from[j + 4..end].trim();
        let (relation_text, rest) =
            match find_keyword(body, "USING", 0).or_else(|| find_keyword(body, "ON", 0)) {
                Some(k) => (&body[..k], body[k..].trim()),
                None => (body, ""),
            };
        if relation_text.contains('(') || relation_text.contains(',') {
            return None;
        }
        let (table, label) = relation(relation_text.trim())?;
        let mut using = None;
        let mut rest_text = rest.to_string();
        if rest.len() >= 5 && rest[..5].eq_ignore_ascii_case("USING") {
            let list = rest[5..].trim();
            let close = list.find(')')?;
            if !list.starts_with('(') || !list[close + 1..].trim().is_empty() {
                return None;
            }
            using = Some(list[1..close].split(',').map(unquote).collect());
            rest_text = String::new();
        } else if rest.contains('(') && !rest.to_ascii_uppercase().starts_with("ON") {
            return None;
        }
        let _ = (&upper, bytes);
        out.push(Joined {
            table,
            label,
            kind: starts[i].1.clone(),
            natural: starts[i].2,
            using,
            rest: rest_text,
        });
    }
    Some(out)
}

/// `sql` with each bare word in `merged` replaced by its expression, outside
/// quotes, never a qualified name's part, a call's name or an alias after AS.
/// In a subquery a name is its own relations' column where they have one.
/// `None` where that is not known.
fn replace_bare(sql: &str, merged: &[(String, String)], columns_of: &dyn Fn(&str) -> Option<Vec<String>>) -> Option<String> {
    use super::whole_rows::{Kind, Text};
    let bytes = sql.as_bytes();
    let mut i = 0usize;
    let mut last = 0usize;
    let mut out = String::with_capacity(sql.len() + 16);
    while i < bytes.len() {
        if let Some(end) = crate::core::sql_scan::skip_quoted(bytes, i) {
            i = end.max(i + 1);
            continue;
        }
        let head = if bytes[i] == b'(' { sql[i + 1..].trim_start() } else { "" };
        if !["SELECT", "WITH"].iter().any(|w| crate::core::sql_scan::starts_with_keyword(head, w)) {
            i += 1;
            continue;
        }
        let Some(close) = crate::core::sql_scan::matching_close(sql, i) else { break };
        let inner = &sql[i + 1..close];
        out.push_str(&replace_level(&sql[last..i + 1], merged));
        if replace_level(inner, merged) == inner {
            out.push_str(inner);
        } else {
            if crate::core::sql_scan::starts_with_keyword(head, "WITH") {
                return None;
            }
            // Each branch of a set operation has relations of its own.
            let t = Text::new(inner)?;
            let mut edits: Vec<(usize, usize, String)> = Vec::new();
            let mut lo = 0usize;
            while lo < t.t.len() {
                let hi = t.find(lo, t.t.len(), &["UNION", "INTERSECT", "EXCEPT"]).unwrap_or(t.t.len());
                let own = match t.find(lo, hi, &["FROM"]) {
                    Some(from) => {
                        let end = t.find(from, hi, CLAUSE_ENDS).unwrap_or(hi);
                        own_columns(&t, from + 1, end, columns_of)?
                    }
                    None => Vec::new(),
                };
                let left: Vec<(String, String)> = merged.iter().filter(|(name, _)| !own.contains(name)).cloned().collect();
                let text = t.span(lo, hi);
                if hi > lo && t.kind(lo) != Some(Kind::Close) {
                    let start = t.t[lo].start;
                    edits.push((start, start + text.len(), replace_bare(text, &left, columns_of)?));
                }
                lo = hi + 1;
            }
            out.push_str(&super::whole_rows::with_edits(inner, edits));
        }
        last = close;
        i = close + 1;
    }
    out.push_str(&replace_level(&sql[last..], merged));
    Some(out)
}

/// The names of the columns the relations of the `FROM` list `lo..hi` have;
/// `None` where one's are not known.
fn own_columns(
    t: &super::whole_rows::Text<'_>,
    lo: usize,
    hi: usize,
    columns_of: &dyn Fn(&str) -> Option<Vec<String>>,
) -> Option<Vec<String>> {
    let mut out = Vec::new();
    let mut opens = true;
    let mut i = lo;
    while i < hi {
        if t.kind(i) == Some(super::whole_rows::Kind::Comma) || t.is(i, "JOIN") {
            opens = true;
            i += 1;
            continue;
        }
        if !opens || t.is_any(i, &["LATERAL", "ONLY"]) {
            i = t.next(i);
            continue;
        }
        opens = false;
        // The relation, what it is called and the columns it is given.
        let (columns, mut past, call) = if t.paren(i) {
            let inner = t.span(i + 1, t.t[i].mate);
            if !crate::core::sql_scan::starts_with_keyword(inner, "SELECT") {
                return None;
            }
            (Some(known_derived_columns(inner, columns_of)?), t.next(i), false)
        } else {
            let mut last = i;
            while t.text(last + 1) == "." && last + 2 < hi {
                last += 2;
            }
            match t.paren(last + 1) {
                // A function's column goes by its name.
                true => (t.name(last).map(|n| vec![n]), t.next(last + 1), true),
                false => (columns_of(&t.name(last)?), last + 1, false),
            }
        };
        out.extend(columns?);
        if t.is(past, "AS") {
            past += 1;
        }
        if past < hi && !t.is_any(past, super::lateral::NOT_ALIASES) && let Some(alias) = t.name(past) {
            if call {
                out.push(alias);
            }
            past += 1;
            if past < hi && t.paren(past) {
                out.extend((past + 1..t.t[past].mate).filter_map(|k| t.name(k)));
                past = t.next(past);
            }
        }
        i = past.max(i + 1);
    }
    Some(out)
}

/// [`replace_bare`] in every part of `sql` alike.
fn replace_level(sql: &str, merged: &[(String, String)]) -> String {
    let bytes = sql.as_bytes();
    let ident = |b: u8| b.is_ascii_alphanumeric() || b == b'_';
    let mut out = String::with_capacity(sql.len() + 16);
    let mut i = 0usize;
    while i < bytes.len() {
        let b = bytes[i];
        if b == b'\'' {
            let end = crate::core::sql_scan::skip_quoted(bytes, i).unwrap_or(bytes.len());
            out.push_str(&sql[i..end]);
            i = end.max(i + 1);
            continue;
        }
        let quoted = b == b'"';
        if quoted
            || (ident(b)
                && !b.is_ascii_digit()
                && (i == 0 || !(ident(bytes[i - 1]) || bytes[i - 1] == b'.')))
        {
            let start = i;
            let end = if quoted {
                crate::core::sql_scan::quoted_end(bytes, i, b'"')
            } else {
                let mut e = i;
                while e < bytes.len() && ident(bytes[e]) {
                    e += 1;
                }
                e
            };
            let word = &sql[start..end];
            let name = unquote(word);
            let qualified = start > 0 && bytes[start - 1] == b'.';
            let qualifier = bytes.get(end) == Some(&b'.');
            let call = sql[end..].trim_start().starts_with('(');
            let after_as = {
                let before = sql[..start].trim_end();
                before.len() >= 2
                    && before.as_bytes()[before.len() - 2..].eq_ignore_ascii_case(b"AS")
                    && !before[..before.len() - 2]
                        .ends_with(|c: char| c.is_ascii_alphanumeric() || c == '_')
            };
            match merged.iter().find(|(n, _)| *n == name) {
                Some((_, expr)) if !qualified && !qualifier && !call && !after_as => {
                    out.push_str(expr)
                }
                _ => out.push_str(word),
            }
            i = end.max(i + 1);
            continue;
        }
        let ch = sql[i..].chars().next().expect("in bounds");
        out.push(ch);
        i += ch.len_utf8();
    }
    out
}

/// The statement with its `USING` and `NATURAL` joins as `ON` joins, `None`
/// when it has none or cannot be read here, `Some(Err)` for what PostgreSQL
/// refuses too.
pub(crate) fn rewrite_statement(
    sql: &str,
    columns_of: &dyn Fn(&str) -> Option<Vec<String>>,
) -> Option<Result<String, Refusal>> {
    crate::core::stack_limit::must();
    let has = |w: &[u8]| crate::core::sql_scan::contains_ignore_ascii_case(sql, w);
    if !(has(b"using") || has(b"natural")) {
        return None;
    }
    // The query a WITH introduces, as one without it. The names it defines
    // hide the relations of the same name; their own columns are known once
    // they are built (`cte::materialize`, which asks again).
    if crate::core::rql::cte::has_with_clause(sql) {
        let (defs, rest) = crate::core::rql::cte::split_with(sql).ok()??;
        let seen = |name: &str| {
            if defs.iter().any(|d| d.name.eq_ignore_ascii_case(name)) { None } else { columns_of(name) }
        };
        let rest = rest.trim();
        let prefix = sql.trim_end().strip_suffix(rest)?;
        let definitions = match rewrite_subqueries(prefix, &seen) {
            Ok(definitions) => definitions,
            Err(refusal) => return Some(Err(refusal)),
        };
        return match rewrite_statement(rest, &seen) {
            Some(Ok(main)) => Some(Ok(format!("{}{main}", definitions.as_deref().unwrap_or(prefix)))),
            Some(Err(refusal)) => Some(Err(refusal)),
            None => definitions.map(|definitions| Ok(format!("{definitions}{rest}"))),
        };
    }
    // A subquery's own USING first, innermost out: a derived table's
    // `(SELECT … JOIN t USING (c)) AS x` (WooCommerce's product counts) is
    // run on its own, past this rewrite, and was "JOIN of 't' is missing
    // its ON condition".
    let nested = match rewrite_subqueries(sql, columns_of) {
        Ok(nested) => nested,
        Err(refusal) => return Some(Err(refusal)),
    };
    match (nested, rewrite_top(sql, columns_of)) {
        (None, top) => top,
        (Some(text), _) => Some(Ok(match rewrite_top(&text, columns_of) {
            Some(Ok(top)) => top,
            Some(Err(refusal)) => return Some(Err(refusal)),
            None => text,
        })),
    }
}

/// Each parenthesised `SELECT` in `sql` with its USING rewritten
/// ([`rewrite_statement`]); `None` when none changed.
fn rewrite_subqueries(sql: &str, columns_of: &dyn Fn(&str) -> Option<Vec<String>>) -> Result<Option<String>, Refusal> {
    let bytes = sql.as_bytes();
    let mut out = String::with_capacity(sql.len());
    let mut copied = 0usize;
    let mut changed = false;
    let mut i = 0usize;
    while i < bytes.len() {
        if let Some(end) = crate::core::sql_scan::skip_quoted(bytes, i).or_else(|| crate::core::sql_scan::skip_comment(bytes, i)) {
            i = end.max(i + 1);
            continue;
        }
        if bytes[i] == b'(' {
            let inner_start = i + 1;
            let rest = sql[inner_start..].trim_start();
            if rest.get(..6).is_some_and(|w| w.eq_ignore_ascii_case("SELECT")) {
                if let Some(close) = crate::core::sql_scan::matching_close(sql, i) {
                    let inner = &sql[inner_start..close];
                    if let Some(rewritten) = rewrite_statement(inner, columns_of) {
                        let rewritten = rewritten?;
                        out.push_str(&sql[copied..inner_start]);
                        out.push_str(&rewritten);
                        copied = close;
                        changed = true;
                    }
                    i = close + 1;
                    continue;
                }
            }
        }
        i += 1;
    }
    if !changed {
        return Ok(None);
    }
    out.push_str(&sql[copied..]);
    Ok(Some(out))
}

/// `a JOIN b USING (c, …)` as `a JOIN b ON a.c = b.c AND …` where the
/// columns of a side are not known here (a derived table, a CTE) but are not
/// needed: one inner join, no bare `*`, and no merged column read without
/// its qualifier anywhere in the statement, so which side a bare `c` would
/// mean never arises. pgjdbc's type cache joins its schema search path so
/// (`join (select s.r, … as nspname from generate_series(…) as s(r)) as r
/// using (nspname)`), and it was "JOIN of '__cte_r_…' is missing its ON
/// condition". `None` for anything else.
fn qualified_using(sql: &str, from_start: usize, from_end: usize) -> Option<String> {
    let from_text = &sql[from_start..from_end];
    let join = find_keyword(from_text, "JOIN", 0)?;
    if find_keyword(from_text, "JOIN", join + 4).is_some() {
        return None;
    }
    let before = from_text[..join].trim_end();
    // Only an inner join: a merged column's side matters for the others.
    let last_word = before.rsplit(|c: char| c.is_whitespace() || c == ')').next().unwrap_or("").to_ascii_uppercase();
    if matches!(last_word.as_str(), "LEFT" | "RIGHT" | "FULL" | "OUTER" | "CROSS" | "NATURAL") {
        return None;
    }
    let before = before.strip_suffix("INNER").or_else(|| before.strip_suffix("inner")).unwrap_or(before).trim_end();
    let using_at = find_keyword(from_text, "USING", join)?;
    let list = from_text[using_at + 5..].trim_start();
    if !list.starts_with('(') {
        return None;
    }
    let close = crate::core::sql_scan::matching_close(list, 0)?;
    if !list[close + 1..].trim().is_empty() {
        return None;
    }
    let columns: Vec<String> = list[1..close].split(',').map(unquote).collect();
    if columns.iter().any(|c| c.is_empty()) {
        return None;
    }
    // Each side's label: the alias after a derived table, or the table's.
    let label = |side: &str| -> Option<String> {
        let side = side.trim();
        // `(SELECT …)` without an alias, or a column list after one: the last
        // word is not the label.
        if side.ends_with(')') {
            return None;
        }
        let words: Vec<&str> = side.rsplit(|c: char| c.is_whitespace() || c == ')').filter(|w| !w.is_empty()).collect();
        let last = *words.first()?;
        if !last.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'"' || b == b'.') {
            return None;
        }
        Some(unquote(last.rsplit('.').next().unwrap_or(last)))
    };
    let left = label(before)?;
    let right = label(&from_text[join + 4..using_at])?;
    // Nothing reads a merged column bare, and no bare `*` would list both.
    let outside = format!("{} {}", &sql[..from_start], &sql[from_end..]);
    let sentinel: Vec<(String, String)> = columns.iter().map(|c| (c.clone(), "\u{1}".to_string())).collect();
    if replace_level(&outside, &sentinel).contains('\u{1}') {
        return None;
    }
    // (Up to the word `FROM`: with it, no `*` was the last of its item, and
    // `SELECT *` listed the merged column twice.)
    let select_list = &sql[..from_start - "FROM".len()];
    if select_list.split(',').any(|item| item.trim().strip_suffix('*').is_some_and(|before| !before.trim_end().ends_with('.'))) {
        return None;
    }
    let on: Vec<String> = columns.iter().map(|c| format!("{}.{} = {}.{}", quote(&left), quote(c), quote(&right), quote(c))).collect();
    let new_from = format!("{} ON {}", from_text[..using_at].trim_end(), on.join(" AND "));
    Some(format!("{} {} {}", &sql[..from_start], new_from, &sql[from_end..]))
}

/// A derived table that [`hide_derived`] put a name in place of.
struct Hidden {
    name: String,
    /// `quote(label)`, as the rewritten FROM writes it.
    label: String,
    /// `(SELECT …) AS label`, with its column list if it had one.
    text: String,
    columns: Option<Vec<String>>,
}

/// What a derived table's select list, or the first branch of its set
/// operation, names its columns.
pub(crate) fn derived_columns(inner: &str) -> Option<Vec<String>> {
    let inner = inner.trim();
    let list = inner.get(6..).filter(|_| crate::core::sql_scan::starts_with_keyword(inner, "SELECT"))?;
    let end = std::iter::once("FROM")
        .chain(CLAUSE_ENDS.iter().copied())
        .filter_map(|k| find_keyword(list, k, 0))
        .min()
        .unwrap_or(list.len());
    crate::core::sql_scan::split_top_level(crate::core::rql::cte::without_set_quantifier(&list[..end]), b',')
        .into_iter()
        .map(|item| {
            let item = item.trim();
            if item == "*" || item.ends_with(".*") {
                return None;
            }
            Some(crate::core::rql::cte::stored_label(item).unwrap_or_else(|| "?column?".to_string()))
        })
        .collect()
}

/// [`derived_columns`], and those a `*` or `t.*` in the list stands for where
/// the derived table reads plain relations, or a `VALUES`' `column1`, ….
fn known_derived_columns(inner: &str, columns_of: &dyn Fn(&str) -> Option<Vec<String>>) -> Option<Vec<String>> {
    if let Some(columns) = derived_columns(inner) {
        return Some(columns);
    }
    let inner = inner.trim();
    if crate::core::sql_scan::starts_with_keyword(inner, "VALUES") {
        let row = inner["VALUES".len()..].trim_start();
        if !row.starts_with('(') {
            return None;
        }
        let close = crate::core::sql_scan::matching_close(row, 0)?;
        let width = crate::core::sql_scan::split_top_level(&row[1..close], b',').len();
        return Some((1..=width).map(|n| format!("column{n}")).collect());
    }
    if !crate::core::sql_scan::starts_with_keyword(inner, "SELECT") {
        return None;
    }
    let from = find_keyword(inner, "FROM", 0)?;
    let source = &inner[from + 4..];
    let end = CLAUSE_ENDS.iter().filter_map(|k| find_keyword(source, k, 0)).min().unwrap_or(source.len());
    let source = &source[..end];
    // Not over a merged column, nor names an alias gives (`t (a, b)`).
    if source.contains('(') || find_keyword(source, "USING", 0).is_some() || find_keyword(source, "NATURAL", 0).is_some() {
        return None;
    }
    let relations = crate::core::rql::join_write::source_relations(source);
    let columns_in = |label: Option<&str>| -> Option<Vec<String>> {
        let mut out = Vec::new();
        for r in relations.iter().filter(|r| label.is_none_or(|l| r.label == l)) {
            out.extend(columns_of(r.table.as_deref()?)?);
        }
        (!out.is_empty()).then_some(out)
    };
    let mut out = Vec::new();
    for item in crate::core::sql_scan::split_top_level(crate::core::rql::cte::without_set_quantifier(&inner[6..from]), b',') {
        // (`SELECT *, *, *, …` over a wide table.)
        if out.len() > super::whole_rows::MOST_COLUMNS {
            return None;
        }
        match item.strip_suffix('*').map(str::trim_end) {
            Some("") => out.extend(columns_in(None)?),
            Some(qualifier) if qualifier.ends_with('.') => {
                out.extend(columns_in(Some(&unquote(qualifier.trim_end_matches('.'))))?);
            }
            _ => out.extend(derived_columns(&format!("SELECT {item}"))?),
        }
    }
    Some(out)
}

/// `from` with each derived table (`(SELECT …) [AS] d [(a, b)]`, first or
/// after a comma or a JOIN) as a plain name, which [`split_from`] reads, and
/// what each name stands for. `None` when it has none.
fn hide_derived(from: &str, columns_of: &dyn Fn(&str) -> Option<Vec<String>>) -> Option<(String, Vec<Hidden>)> {
    let mut starts: Vec<usize> = crate::core::sql_scan::split_top_level(from, b',')
        .iter()
        .map(|item| item.as_ptr() as usize - from.as_ptr() as usize)
        .collect();
    let mut at = 0;
    while let Some(j) = find_keyword(from, "JOIN", at) {
        at = j + 4;
        starts.push(at);
    }
    starts.sort_unstable();
    let mut out = String::with_capacity(from.len());
    let mut copied = 0usize;
    let mut hidden: Vec<Hidden> = Vec::new();
    for start in starts {
        let open = start + from[start..].len() - from[start..].trim_start().len();
        if from.as_bytes().get(open) != Some(&b'(') {
            continue;
        }
        let close = crate::core::sql_scan::matching_close(from, open)?;
        let inner = from[open + 1..close].trim_start();
        if !["SELECT", "WITH", "VALUES"].iter().any(|w| crate::core::sql_scan::starts_with_keyword(inner, w)) {
            return None;
        }
        // Its alias, and the names it gives the columns.
        let mut rest = from[close + 1..].trim_start();
        if crate::core::sql_scan::starts_with_keyword(rest, "AS") {
            rest = rest[2..].trim_start();
        }
        let alias_at = from.len() - rest.len();
        let length = if rest.starts_with('"') {
            crate::core::sql_scan::quoted_end(rest.as_bytes(), 0, b'"')
        } else {
            rest.find(|c: char| !(c.is_alphanumeric() || c == '_' || c == '$')).unwrap_or(rest.len())
        };
        // No alias: the word is the next join's or the condition's.
        const NO_ALIAS: &[&str] =
            &["JOIN", "LEFT", "RIGHT", "FULL", "INNER", "OUTER", "CROSS", "NATURAL", "USING", "ON"];
        if length == 0 || NO_ALIAS.iter().any(|w| rest[..length].eq_ignore_ascii_case(w)) {
            return None;
        }
        let label = unquote(&rest[..length]);
        let mut end = alias_at + length;
        let mut columns = known_derived_columns(inner, columns_of);
        let listed = from[end..].trim_start();
        if listed.starts_with('(') {
            let list_at = from.len() - listed.len();
            let list_end = crate::core::sql_scan::matching_close(from, list_at)?;
            let named: Vec<String> = from[list_at + 1..list_end].split(',').map(unquote).collect();
            // A list may name the first columns only.
            columns = columns.map(|own| named.iter().cloned().chain(own.into_iter().skip(named.len())).collect());
            end = list_end + 1;
        }
        let name = format!("__using_derived_{}", hidden.len());
        out.push_str(&from[copied..open]);
        out.push_str(&name);
        out.push(' ');
        out.push_str(&quote(&label));
        copied = end;
        hidden.push(Hidden { name, label: quote(&label), text: from[open..end].to_string(), columns });
    }
    if hidden.is_empty() {
        return None;
    }
    out.push_str(&from[copied..]);
    Some((out, hidden))
}

/// One comma-separated item of a FROM: its text with each USING an ON, its
/// output columns (each name and what it reads), and those USING merged. An
/// item of unknown columns ([`unjoined_item`]) has one without a name, its
/// `item.*`.
struct Item {
    text: String,
    columns: Vec<(String, String)>,
    merged: Vec<(String, String)>,
}

/// An item that joins nothing and whose columns are not known: a function's,
/// a CTE's name. It stands as written, and `*` lists it as `item.*`.
fn unjoined_item(item: &str) -> Option<Item> {
    if find_keyword(item, "JOIN", 0).is_some() {
        return None;
    }
    match crate::core::rql::join_write::source_relations(item).as_slice() {
        [one] if !one.written.is_empty() => Some(Item {
            text: item.trim().to_string(),
            columns: vec![(String::new(), format!("{}.*", one.written))],
            merged: Vec::new(),
        }),
        _ => None,
    }
}

/// `None` for an item this does not read, or of unknown columns.
fn join_item(item: &str, columns_of: &dyn Fn(&str) -> Option<Vec<String>>) -> Option<Result<Item, Refusal>> {
    let relations = split_from(item)?;
    // The output columns so far: each name and what it reads.
    let first = &relations[0];
    let first_columns = columns_of(&first.table)?;
    let mut columns: Vec<(String, String)> = first_columns
        .into_iter()
        .map(|c| (c.clone(), format!("{}.{}", quote(&first.label), quote(&c))))
        .collect();
    let mut merged: Vec<(String, String)> = Vec::new();
    let mut from_out = format!("{} {}", quote(&first.table), quote(&first.label));
    for r in relations.iter().skip(1) {
        let right: Vec<String> = columns_of(&r.table)?;
        let right_ref = |c: &str| format!("{}.{}", quote(&r.label), quote(c));
        let using: Option<Vec<String>> = if r.natural {
            Some(
                columns
                    .iter()
                    .map(|(n, _)| n.clone())
                    .filter(|n| right.contains(n))
                    .collect(),
            )
        } else {
            r.using.clone()
        };
        let join_words = if r.kind.is_empty() {
            "JOIN".to_string()
        } else {
            format!("{} JOIN", r.kind)
        };
        match using {
            None => {
                from_out.push_str(&format!(
                    " {} {} {} {}",
                    join_words,
                    quote(&r.table),
                    quote(&r.label),
                    r.rest
                ));
                columns.extend(right.iter().map(|c| (c.clone(), right_ref(c))));
            }
            Some(using) => {
                let mut conditions = Vec::new();
                let mut front = Vec::new();
                for u in &using {
                    let left: Vec<&(String, String)> =
                        columns.iter().filter(|(n, _)| n == u).collect();
                    match left.len() {
                        0 => {
                            return Some(Err((
                                "42703",
                                format!(
                                    "column \"{u}\" specified in USING clause does not exist in left table"
                                ),
                            )));
                        }
                        1 => {}
                        _ => {
                            return Some(Err((
                                "42702",
                                format!(
                                    "common column name \"{u}\" appears more than once in left table"
                                ),
                            )));
                        }
                    }
                    if !right.contains(u) {
                        return Some(Err((
                            "42703",
                            format!(
                                "column \"{u}\" specified in USING clause does not exist in right table"
                            ),
                        )));
                    }
                    let left_expr = left[0].1.clone();
                    conditions.push(format!("{left_expr} = {}", right_ref(u)));
                    let kind = r.kind.to_ascii_uppercase();
                    let expr = if kind.starts_with("FULL") {
                        format!("COALESCE({left_expr}, {})", right_ref(u))
                    } else if kind.starts_with("RIGHT") {
                        right_ref(u)
                    } else {
                        left_expr
                    };
                    front.push((u.clone(), expr));
                }
                let on = if conditions.is_empty() {
                    "ON TRUE".to_string()
                } else {
                    format!("ON {}", conditions.join(" AND "))
                };
                let join_words = if conditions.is_empty() && r.kind.is_empty() {
                    "CROSS JOIN".to_string()
                } else {
                    join_words
                };
                if join_words == "CROSS JOIN" {
                    from_out.push_str(&format!(
                        " CROSS JOIN {} {}",
                        quote(&r.table),
                        quote(&r.label)
                    ));
                } else {
                    from_out.push_str(&format!(
                        " {} {} {} {}",
                        join_words,
                        quote(&r.table),
                        quote(&r.label),
                        on
                    ));
                }
                let rest: Vec<(String, String)> = columns
                    .iter()
                    .filter(|(n, _)| !using.contains(n))
                    .cloned()
                    .collect();
                let right_rest = right
                    .iter()
                    .filter(|c| !using.contains(c))
                    .map(|c| (c.clone(), right_ref(c)));
                merged.retain(|(n, _)| !using.contains(n));
                merged.extend(front.iter().cloned());
                columns = front.into_iter().chain(rest).chain(right_rest).collect();
            }
        }
    }
    Some(Ok(Item { text: from_out, columns, merged }))
}

/// [`rewrite_statement`] for the statement's own FROM.
fn rewrite_top(
    sql: &str,
    columns_of: &dyn Fn(&str) -> Option<Vec<String>>,
) -> Option<Result<String, Refusal>> {
    let trimmed = sql.trim().trim_end_matches(';').trim_end();
    if !trimmed
        .get(..6)
        .is_some_and(|w| w.eq_ignore_ascii_case("SELECT"))
    {
        return None;
    }
    let from = find_keyword(trimmed, "FROM", 0)?;
    let after = &trimmed[from + 4..];
    let end = CLAUSE_ENDS
        .iter()
        .filter_map(|k| find_keyword(after, k, 0))
        .min()
        .unwrap_or(after.len());
    let from_text = &after[..end];
    if find_keyword(from_text, "USING", 0).is_none()
        && find_keyword(from_text, "NATURAL", 0).is_none()
    {
        return None;
    }
    if let Some((plain, hidden)) = hide_derived(from_text, columns_of) {
        let text = format!("{}{}{}", &trimmed[..from + 4], plain, &after[end..]);
        let named = |name: &str| match hidden.iter().find(|h| h.name == name) {
            Some(h) => h.columns.clone(),
            None => columns_of(name),
        };
        // Names read off a text can miss what the relation has (a front end's
        // spelling of a column). A refusal over them is not PostgreSQL's: the
        // join is left for the pass that sees the built relation, which
        // refuses it if the column is really missing.
        let mut done = rewrite_top(&text, &named)?.ok()?;
        for h in &hidden {
            crate::core::cancel::text_read(done.len());
            done = done.replacen(&format!("{} {}", h.name, h.label), &h.text, 1);
        }
        return Some(Ok(done));
    }
    // Each comma-separated item is joined on its own, its merged columns
    // its own: `a, c RIGHT JOIN b USING (id)` was "JOIN of 'b' is missing its
    // ON condition".
    let mut read = Vec::new();
    let mut unknown = false;
    for item in crate::core::sql_scan::split_top_level(from_text, b',') {
        match join_item(item, columns_of) {
            Some(Ok(item)) => read.push(item),
            Some(Err(refusal)) => return Some(Err(refusal)),
            None => match unjoined_item(item) {
                Some(item) => {
                    unknown = true;
                    read.push(item);
                }
                None => return qualified_using(trimmed, from + 4, from + 4 + end).map(Ok),
            },
        }
    }
    // A merged name read bare may be the unknown item's as well, which is
    // ambiguous: left for the pass that knows its columns.
    if unknown {
        let sentinel: Vec<(String, String)> =
            read.iter().flat_map(|r| &r.merged).map(|(name, _)| (name.clone(), "\u{1}".to_string())).collect();
        let outside = format!("{} {}", &trimmed[..from], &after[end..]);
        if replace_level(&outside, &sentinel).contains('\u{1}') {
            return qualified_using(trimmed, from + 4, from + 4 + end).map(Ok);
        }
    }
    let from_out = read.iter().map(|r| r.text.as_str()).collect::<Vec<_>>().join(", ");
    // A name merged in one item that another item has too is ambiguous read
    // bare: left as written, it is refused so.
    let merged: Vec<(String, String)> = read
        .iter()
        .enumerate()
        .flat_map(|(k, r)| r.merged.iter().map(move |m| (k, m)))
        .filter(|(k, (name, _))| !read.iter().enumerate().any(|(o, r)| o != *k && r.columns.iter().any(|(n, _)| n == name)))
        .map(|(_, m)| m.clone())
        .collect();
    let columns: Vec<(String, String)> = read.into_iter().flat_map(|r| r.columns).collect();
    // The select list: `*` as the merged list; a bare merged column under its
    // own name.
    let list_start = {
        let l = &trimmed[6..from];
        let skipped = l.len() - l.trim_start().len();
        6 + skipped
            + if l
                .trim_start()
                .get(..8)
                .is_some_and(|w| w.eq_ignore_ascii_case("DISTINCT"))
            {
                8
            } else {
                0
            }
    };
    let list = &trimmed[list_start..from];
    let mut untold = false;
    let items: Vec<String> = crate::core::sql_scan::split_top_level(list, b',')
        .into_iter()
        .map(|item| {
            let item = item.trim();
            if item == "*" {
                return columns
                    .iter()
                    .map(|(n, e)| if n.is_empty() { e.clone() } else { format!("{e} AS {}", quote(n)) })
                    .collect::<Vec<_>>()
                    .join(", ");
            }
            let (expr, alias) = crate::core::rql::lexer_query::split_alias(item);
            let name = unquote(expr);
            if alias.is_none()
                && merged.iter().any(|(n, _)| *n == name)
                && expr
                    .trim()
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'"')
            {
                let (_, e) = merged.iter().find(|(n, _)| *n == name).expect("found");
                return format!("{e} AS {}", quote(&name));
            }
            replace_bare(item, &merged, columns_of).unwrap_or_else(|| {
                untold = true;
                String::new()
            })
        })
        .collect();
    let tail = replace_bare(&after[end..], &merged, columns_of);
    // A subquery over relations that are not known yet: left for the pass
    // that knows them.
    if untold {
        return None;
    }
    let tail = tail?;
    Some(Ok(format!(
        "{} {} FROM {} {}",
        trimmed[..list_start].trim_end(),
        items.join(", "),
        from_out,
        tail
    )
    .trim_end()
    .to_string()))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn cols(name: &str) -> Option<Vec<String>> {
        Some(
            match name {
                "sa" => vec!["id", "k", "v"],
                "sb" => vec!["id", "k", "w"],
                "sc" => vec!["k", "z"],
                _ => return None,
            }
            .into_iter()
            .map(String::from)
            .collect(),
        )
    }

    fn rw(sql: &str) -> String {
        rewrite_statement(sql, &cols).unwrap().unwrap()
    }

    #[test]
    fn using_becomes_on_and_merges_its_columns() {
        assert_eq!(
            rw("SELECT id, v, w FROM sa JOIN sb USING (id) ORDER BY id"),
            "SELECT sa.id AS id, v, w FROM sa sa JOIN sb sb ON sa.id = sb.id ORDER BY sa.id"
        );
        let star = rw("SELECT * FROM sa JOIN sb USING (id, k)");
        assert!(
            star.starts_with("SELECT sa.id AS id, sa.k AS k, sa.v AS v, sb.w AS w FROM"),
            "{star}"
        );
        let full = rw("SELECT id FROM sa FULL JOIN sb USING (id)");
        assert!(full.contains("COALESCE(sa.id, sb.id) AS id"), "{full}");
        assert!(full.contains("FULL JOIN sb sb ON sa.id = sb.id"), "{full}");
        let right = rw("SELECT id FROM sa RIGHT JOIN sb USING (id)");
        assert!(right.starts_with("SELECT sb.id AS id"), "{right}");
    }

    /// Breaks when a subquery's own `id` is read as the merged one.
    #[test]
    fn a_subquery_reads_its_own_column_of_a_merged_name() {
        assert_eq!(
            rw("SELECT v FROM sa JOIN sb USING (id) WHERE EXISTS (SELECT 1 FROM sc WHERE sc.z = id) AND k IN (SELECT id FROM sa a UNION SELECT id FROM sc)"),
            "SELECT v FROM sa sa JOIN sb sb ON sa.id = sb.id \
             WHERE EXISTS (SELECT 1 FROM sc WHERE sc.z = sa.id) AND k IN (SELECT id FROM sa a UNION SELECT sa.id FROM sc)"
        );
        // Of a relation nobody knows: left for a later pass.
        assert!(rewrite_statement("SELECT v FROM sa JOIN sb USING (id) WHERE EXISTS (SELECT 1 FROM w WHERE w.z = id)", &cols).is_none());
        assert!(rewrite_statement("SELECT v FROM sa JOIN sb USING (id) WHERE EXISTS (SELECT 1 FROM w WHERE w.z = 1)", &cols).is_some());
    }

    #[test]
    fn each_comma_separated_item_is_joined_on_its_own() {
        let c = rw("SELECT v, z FROM sc, sa RIGHT JOIN sb USING (id)");
        assert_eq!(c, "SELECT v, z FROM sc sc, sa sa RIGHT JOIN sb sb ON sa.id = sb.id");
        let star = rw("SELECT * FROM sc, sa JOIN sb USING (id, k)");
        assert!(star.starts_with("SELECT sc.k AS k, sc.z AS z, sa.id AS id, sa.k AS k, sa.v AS v, sb.w AS w FROM"), "{star}");
        // `k` is `sc`'s too: ambiguous, so not read as the merged one.
        let bare = rw("SELECT k FROM sc, sa JOIN sb USING (id, k)");
        assert!(bare.starts_with("SELECT k FROM"), "{bare}");
    }

    /// `SELECT *` lists a merged column once whatever else the FROM list has.
    /// Breaks when an item of unknown columns sends the statement to the form
    /// that merges nothing: `id` came twice.
    #[test]
    fn a_star_beside_an_unjoined_item_lists_a_merged_column_once() {
        let merged = "sa.id AS id, sa.k AS k, sa.v AS v, sb.w AS w";
        let derived = rw("SELECT * FROM (SELECT * FROM sc) c, sa JOIN sb USING (id, k)");
        assert_eq!(
            derived,
            format!("SELECT c.k AS k, c.z AS z, {merged} FROM (SELECT * FROM sc) c, sa sa JOIN sb sb ON sa.id = sb.id AND sa.k = sb.k")
        );
        let values = rw("SELECT * FROM (VALUES (1, 2)) x (p, q), sa JOIN sb USING (id, k)");
        assert!(values.starts_with(&format!("SELECT x.p AS p, x.q AS q, {merged} FROM (VALUES (1, 2)) x (p, q),")), "{values}");
        for item in ["generate_series(1, 2) g", "w AS g"] {
            let text = rw(&format!("SELECT * FROM {item}, sa JOIN sb USING (id, k)"));
            assert!(text.starts_with(&format!("SELECT g.*, {merged} FROM {item}, sa sa JOIN")), "{text}");
        }
        // Not known to be the merged one alone, so not read as it.
        let bare = rewrite_statement("SELECT id FROM w, sa LEFT JOIN sb USING (id, k)", &cols);
        assert!(bare.is_none(), "{bare:?}");
        // One join, and a side of unknown columns: `*` waits for them.
        assert!(rewrite_statement("SELECT * FROM sa JOIN w USING (id)", &cols).is_none());
    }

    /// Breaks when a definition's name is read as the table of that name, or
    /// the query after a WITH is not read at all.
    #[test]
    fn the_query_after_a_with_is_rewritten() {
        assert_eq!(
            rw("WITH w AS (SELECT 1 AS n) SELECT * FROM sa JOIN sb USING (id, k)"),
            "WITH w AS (SELECT 1 AS n) SELECT sa.id AS id, sa.k AS k, sa.v AS v, sb.w AS w \
             FROM sa sa JOIN sb sb ON sa.id = sb.id AND sa.k = sb.k"
        );
        assert!(rewrite_statement("WITH sa AS (SELECT 1 AS id) SELECT * FROM sa JOIN sb USING (id)", &cols).is_none());
    }

    #[test]
    fn natural_joins_the_shared_names() {
        let n = rw("SELECT * FROM sa NATURAL JOIN sb");
        assert!(n.contains("ON sa.id = sb.id AND sa.k = sb.k"), "{n}");
        // Chained: the merged `k` meets the third table's.
        let c = rw("SELECT k, z FROM sa JOIN sb USING (id, k) JOIN sc USING (k)");
        assert!(c.contains("JOIN sc sc ON sa.k = sc.k"), "{c}");
        // With `sa.k` and `sb.k` both still there, `USING (k)` is ambiguous,
        // as PostgreSQL says.
        assert_eq!(
            rewrite_statement(
                "SELECT k FROM sa JOIN sb USING (id) JOIN sc USING (k)",
                &cols
            )
            .unwrap()
            .unwrap_err()
            .0,
            "42702"
        );
    }

    /// A driver's catalogue query joins derived tables, three of them, by
    /// USING and ON. Breaks when a derived table's columns are not known: the
    /// join stayed a USING, "JOIN of … is missing its ON condition".
    #[test]
    fn derived_tables_join_using() {
        assert_eq!(
            rw("SELECT a.i FROM (SELECT 1 i) a JOIN (SELECT 1 i) b USING (i) JOIN (SELECT 1 i) d ON d.i=b.i"),
            "SELECT a.i FROM (SELECT 1 i) a JOIN (SELECT 1 i) b ON a.i = b.i JOIN (SELECT 1 i) d ON d.i=b.i"
        );
        let star = rw("SELECT * FROM sa LEFT JOIN (SELECT id, 2 AS n FROM sb) AS \"D\" USING (id)");
        assert_eq!(
            star,
            "SELECT sa.id AS id, sa.k AS k, sa.v AS v, \"D\".n AS n FROM sa sa LEFT JOIN \
             (SELECT id, 2 AS n FROM sb) AS \"D\" ON sa.id = \"D\".id"
        );
        let listed = rw("SELECT id FROM (SELECT 1, 2) AS d(id, m) JOIN sa USING (id)");
        assert!(listed.contains("FROM (SELECT 1, 2) AS d(id, m) JOIN sa sa ON d.id = sa.id"), "{listed}");
        // Its columns not known: the form that needs none.
        let unknown = rw("SELECT sa.v FROM sa JOIN (SELECT * FROM nope) d USING (id)");
        assert!(unknown.contains("(SELECT * FROM nope) d ON sa.id = d.id"), "{unknown}");
        // A column the text does not show is asked of the built relation, and
        // a derived table without an alias has no label to join by.
        for left in [
            "SELECT sa.v FROM sa JOIN (SELECT 1 AS other) d USING (id)",
            "SELECT sa.v FROM (SELECT 1 AS id) JOIN sa USING (id)",
        ] {
            assert!(rewrite_statement(left, &cols).is_none(), "{left}");
        }
    }

    #[test]
    fn what_postgresql_refuses_is_refused() {
        assert_eq!(
            rewrite_statement("SELECT * FROM sa JOIN sb USING (nope)", &cols)
                .unwrap()
                .unwrap_err()
                .0,
            "42703"
        );
        assert!(rewrite_statement("SELECT 1 FROM sa", &cols).is_none());
        assert!(rewrite_statement("DELETE FROM sa USING sb WHERE sa.id = sb.id", &cols).is_none());
    }
}
