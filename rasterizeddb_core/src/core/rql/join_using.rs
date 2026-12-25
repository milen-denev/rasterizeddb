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
//! is. `USING (id) AS u` names the merged columns beside that: `u.id`. A
//! derived table's columns are the names of its select list. An item of
//! the `FROM` list that has no join of its own, and a function joined without
//! `USING`, may have columns nothing here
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
    /// The schema written before the name, its dot included. Kept: `public.t` is
    /// not the temporary `t`.
    schema: String,
    table: String,
    label: String,
    /// The join words before `JOIN` (`LEFT`, `FULL OUTER`, …), upper case.
    kind: String,
    natural: bool,
    using: Option<Vec<String>>,
    /// `USING (…) AS u`: the name of the merged columns.
    merged_as: Option<String>,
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
    let relation = |text: &str| -> Option<(String, String, String)> {
        let mut parts = text.split_whitespace();
        let table = parts.next()?.to_string();
        let alias = match parts.next() {
            Some(w) if w.eq_ignore_ascii_case("AS") => parts.next().map(str::to_string),
            other => other.map(str::to_string),
        };
        if parts.next().is_some() {
            return None;
        }
        let (schema, name) = table.split_at(table.rfind('.').map_or(0, |dot| dot + 1));
        let table_name = unquote(name);
        Some((
            schema.to_string(),
            table_name.clone(),
            alias.map(|a| unquote(&a)).unwrap_or(table_name),
        ))
    };
    let (schema, table, label) = relation(first)?;
    out.push(Joined {
        schema,
        table,
        label,
        kind: String::new(),
        natural: false,
        using: None,
        merged_as: None,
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
        let (schema, table, label) = relation(relation_text.trim())?;
        let mut using = None;
        let mut merged_as = None;
        let mut rest_text = rest.to_string();
        if rest.len() >= 5 && rest[..5].eq_ignore_ascii_case("USING") {
            let list = rest[5..].trim();
            let close = list.find(')')?;
            if !list.starts_with('(') {
                return None;
            }
            match list[close + 1..].split_whitespace().collect::<Vec<_>>().as_slice() {
                [] => {}
                [word, name] if word.eq_ignore_ascii_case("AS") && !name.contains(['(', '.']) => merged_as = Some(unquote(name)),
                _ => return None,
            }
            using = Some(list[1..close].split(',').map(unquote).collect());
            rest_text = String::new();
        } else if rest.contains('(') && !rest.to_ascii_uppercase().starts_with("ON") {
            return None;
        }
        let _ = (&upper, bytes);
        out.push(Joined {
            schema,
            table,
            label,
            kind: starts[i].1.clone(),
            natural: starts[i].2,
            using,
            merged_as,
            rest: rest_text,
        });
    }
    Some(out)
}

/// `sql` with each bare word in `merged` replaced by its expression, outside
/// quotes, never a qualified name's part, a call's name or an alias after AS.
/// In a subquery only where its own relations have no column of the name.
fn replace_bare(sql: &str, merged: &[(String, String)], columns_of: &dyn Fn(&str) -> Option<Vec<String>>) -> String {
    crate::core::stack_limit::must();
    if merged.is_empty() {
        return sql.to_string();
    }
    let bytes = sql.as_bytes();
    // (Every byte of a letter outside ASCII: `idé` is not `id`.)
    let ident = |b: u8| b.is_ascii_alphanumeric() || b == b'_' || !b.is_ascii();
    let mut out = String::with_capacity(sql.len() + 16);
    let mut i = 0usize;
    while i < bytes.len() {
        let b = bytes[i];
        if b != b'"'
            && let Some(end) = crate::core::sql_scan::skip_quoted(bytes, i)
        {
            out.push_str(&sql[i..end]);
            i = end.max(i + 1);
            continue;
        }
        if let Some(end) = crate::core::sql_scan::skip_comment(bytes, i) {
            out.push_str(&sql[i..end]);
            i = end.max(i + 1);
            continue;
        }
        if b == b'('
            && ["SELECT", "WITH"].iter().any(|w| crate::core::sql_scan::starts_with_keyword(sql[i + 1..].trim_start(), w))
            && let Some(close) = crate::core::sql_scan::matching_close(sql, i)
        {
            out.push('(');
            out.push_str(&replace_in_query(&sql[i + 1..close], merged, columns_of));
            out.push(')');
            i = close + 1;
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
            // The type of a cast, and the field `extract(year FROM d)` names.
            let before = sql[..start].trim_end();
            let no_column = before.ends_with("::")
                || before.strip_suffix('(').is_some_and(|call| {
                    let call = call.trim_end().as_bytes();
                    call.len() >= 7
                        && call[call.len() - 7..].eq_ignore_ascii_case(b"extract")
                        && !call.get(call.len().wrapping_sub(8)).is_some_and(|b| ident(*b))
                });
            match merged.iter().find(|(n, _)| *n == name) {
                Some((_, expr)) if !qualified && !qualifier && !call && !after_as && !no_column => {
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

/// A `USING` list's own name, and what each of its columns reads.
type MergedAs = (String, Vec<(String, String)>);

/// `sql` with each `u.id` of a `USING (id) AS u` as what it reads, in a
/// subquery too unless that has a `u` of its own. Refused, as PostgreSQL
/// does, for a column `u` has not.
fn replace_merged_as<'a>(sql: &'a str, names: &[MergedAs]) -> Result<std::borrow::Cow<'a, str>, Refusal> {
    crate::core::stack_limit::must();
    if names.is_empty() {
        return Ok(std::borrow::Cow::Borrowed(sql));
    }
    let bytes = sql.as_bytes();
    let ident = |b: u8| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'$') || !b.is_ascii();
    // The name at `at`, and where it ends.
    let name_at = |at: usize| -> Option<(String, usize)> {
        let end = match bytes.get(at)? {
            b'"' => crate::core::sql_scan::quoted_end(bytes, at, b'"'),
            b if ident(*b) && !b.is_ascii_digit() => at + bytes[at..].iter().take_while(|b| ident(**b)).count(),
            _ => return None,
        };
        Some((unquote(&sql[at..end]), end))
    };
    let mut out = String::with_capacity(sql.len() + 16);
    let mut copied = 0usize;
    let mut i = 0usize;
    while i < bytes.len() {
        if bytes[i] != b'"'
            && let Some(end) = crate::core::sql_scan::skip_quoted(bytes, i).or_else(|| crate::core::sql_scan::skip_comment(bytes, i))
        {
            i = end.max(i + 1);
            continue;
        }
        if bytes[i] == b'('
            && ["SELECT", "WITH"].iter().any(|w| crate::core::sql_scan::starts_with_keyword(sql[i + 1..].trim_start(), w))
            && let Some(close) = crate::core::sql_scan::matching_close(sql, i)
        {
            let inner = &sql[i + 1..close];
            let seen: Vec<MergedAs> = names.iter().filter(|(name, _)| !super::lateral::binds_name(inner, name)).cloned().collect();
            if let std::borrow::Cow::Owned(inner) = replace_merged_as(inner, &seen)? {
                out.push_str(&sql[copied..=i]);
                out.push_str(&inner);
                copied = close;
            }
            i = close + 1;
            continue;
        }
        let Some((name, end)) = name_at(i) else {
            i += 1;
            continue;
        };
        let qualifies = bytes.get(end) == Some(&b'.') && (i == 0 || bytes[i - 1] != b'.');
        if qualifies
            && let Some((_, columns)) = names.iter().find(|(n, _)| *n == name)
            && let Some((column, past)) = name_at(end + 1)
        {
            let Some((_, reads)) = columns.iter().find(|(n, _)| *n == column) else {
                return Err(("42703", format!("column {name}.{column} does not exist")));
            };
            out.push_str(&sql[copied..i]);
            out.push_str(reads);
            copied = past;
            i = past;
            continue;
        }
        i = end.max(i + 1);
    }
    if copied == 0 {
        return Ok(std::borrow::Cow::Borrowed(sql));
    }
    out.push_str(&sql[copied..]);
    Ok(std::borrow::Cow::Owned(out))
}

/// The items of a select list with a `USING` list's own name read as what it
/// stands for ([`replace_merged_as`]), each still under its column's name.
fn list_merged_as<'a>(list: &'a str, names: &[MergedAs]) -> Result<std::borrow::Cow<'a, str>, Refusal> {
    if names.is_empty() {
        return Ok(std::borrow::Cow::Borrowed(list));
    }
    let mut items: Vec<String> = Vec::new();
    for item in crate::core::sql_scan::split_top_level(list, b',') {
        let (expr, alias) = crate::core::rql::lexer_query::split_alias(item);
        let whole = expr.trim().split_once('.').map(|(name, column)| (unquote(name), column.trim()));
        let named = whole.as_ref().and_then(|(name, column)| Some((names.iter().find(|(n, _)| n == name)?, *column)));
        items.push(match named {
            Some(((_, columns), "*")) => {
                columns.iter().map(|(name, reads)| format!("{reads} AS {}", quote(name))).collect::<Vec<_>>().join(", ")
            }
            Some(((_, columns), column)) if columns.iter().any(|(name, _)| *name == unquote(column)) => {
                format!("{} AS {}", replace_merged_as(expr.trim(), names)?, quote(&alias.unwrap_or_else(|| unquote(column))))
            }
            _ => replace_merged_as(item, names)?.into_owned(),
        });
    }
    Ok(std::borrow::Cow::Owned(items.join(", ")))
}

/// Where each set operator of `query` starts, and where the branch after it
/// does: past `UNION`, `INTERSECT` or `EXCEPT` and its `ALL` or `DISTINCT`.
fn set_operators(query: &str) -> Vec<(usize, usize)> {
    let mut out = Vec::new();
    for word in ["UNION", "INTERSECT", "EXCEPT"] {
        let mut at = 0;
        while let Some(start) = find_keyword(query, word, at) {
            at = start + word.len();
            let rest = query[at..].trim_start();
            let quantifier = ["ALL", "DISTINCT"].iter().find(|q| crate::core::sql_scan::starts_with_keyword(rest, q));
            let next = query.len() - rest.len() + quantifier.map_or(0, |q| q.len());
            out.push((start, if quantifier.is_some() { next } else { at }));
        }
    }
    out.sort_unstable();
    out
}

/// Before the name of a `WITH` definition, asks [`names_read`]'s `columns_of`
/// for the columns its text shows. Asked for by its own name it has none until
/// it is built: a join over it waits for that ([`rewrite_statement`]).
const DEFINED: &str = "with:";

/// Stands in a rewritten subquery that reads a merged name over a `WITH`
/// definition whose text does not show its columns: the statement waits
/// until that is built, too.
const WAITS: char = '\u{2}';

/// Every name a query's `FROM` list, `source`, has: its relations' columns,
/// and the relations themselves. `None` when one's columns are not known.
fn names_read(source: &str, columns_of: &dyn Fn(&str) -> Option<Vec<String>>) -> Option<Vec<String>> {
    let (plain, hidden) = hide_derived(source, false, columns_of).unwrap_or_else(|| (source.to_string(), Vec::new()));
    let relations = crate::core::rql::join_write::source_relations(&plain);
    // `generate_series(1, 3) g` and `unnest(…) g` have the one column `g`.
    let lowered = plain.to_ascii_lowercase();
    let series: usize = ["generate_series", "unnest"].iter().map(|f| lowered.matches(f).count()).sum();
    // (A query left in the text is no such function, whatever it calls.)
    let one_column = series == relations.iter().filter(|r| r.table.is_none()).count() && !lowered.contains("select");
    let mut out = Vec::new();
    for r in relations {
        let mut columns = match r.table.as_deref() {
            Some(table) => match hidden.iter().find(|h| h.name == table) {
                Some(h) => h.columns.clone()?,
                None => columns_of(table).or_else(|| columns_of(&format!("{DEFINED}{table}")))?,
            },
            None if one_column || !r.columns.is_empty() => Vec::new(),
            None => return None,
        };
        // `t (a, b)` names the first columns.
        for (at, name) in r.columns.iter().enumerate() {
            match columns.get_mut(at) {
                Some(column) => *column = name.clone(),
                None => columns.push(name.clone()),
            }
        }
        out.append(&mut columns);
        out.push(r.label);
        out.extend(r.table);
    }
    Some(out)
}

/// `query`, a subquery, with the names of `merged` it reads of the statement
/// around it replaced. A name its own relations have is its own: `id IN
/// (SELECT id FROM c)` over `a JOIN b USING (id)` was read as `IN (SELECT a.id
/// FROM c)`, true of every row, and `(SELECT max(id) FROM c)` was the outer
/// row's `id`. With a relation whose columns are not known here every name
/// stays as written: one that is the outer query's is refused where it is
/// resolved, not mistaken.
fn replace_in_query(
    query: &str,
    merged: &[(String, String)],
    columns_of: &dyn Fn(&str) -> Option<Vec<String>>,
) -> String {
    crate::core::stack_limit::must();
    if crate::core::sql_scan::starts_with_keyword(query.trim_start(), "WITH") {
        return query.to_string();
    }
    let operators = set_operators(query);
    let in_set = !operators.is_empty();
    let mut out = String::with_capacity(query.len() + 16);
    let mut start = 0usize;
    for (end, next) in operators.into_iter().chain([(query.len(), query.len())]) {
        let branch = &query[start..end];
        match find_keyword(branch, "FROM", 0) {
            None => {
                let (list, tail) = branch.split_at(find_keyword(branch, "ORDER", 0).unwrap_or(branch.len()));
                out.push_str(&replace_bare(list, merged, columns_of));
                out.push_str(&replace_tail(tail, merged, &outputs_of(list, "", merged, columns_of), in_set, columns_of));
            }
            Some(from) => {
                let (list, after) = (&branch[..from], &branch[from + "FROM".len()..]);
                let ends = CLAUSE_ENDS.iter().filter_map(|k| find_keyword(after, k, 0)).min().unwrap_or(after.len());
                let (source, tail) = after.split_at(ends);
                match names_read(source, columns_of) {
                    None => {
                        let waits = columns_of(DEFINED).is_some() && replace_bare(branch, merged, columns_of) != branch;
                        out.push_str(branch);
                        out.extend(waits.then_some(WAITS));
                    }
                    Some(own) => {
                        let seen: Vec<(String, String)> =
                            merged.iter().filter(|(name, _)| !own.contains(name)).cloned().collect();
                        out.push_str(&replace_bare(list, &seen, columns_of));
                        out.push_str(&branch[from..from + "FROM".len()]);
                        out.push_str(&replace_bare(source, &seen, columns_of));
                        out.push_str(&replace_tail(tail, &seen, &outputs_of(list, source, &seen, columns_of), in_set, columns_of));
                    }
                }
            }
        }
        out.push_str(&query[end..next]);
        start = next;
    }
    out
}

/// The outputs of a select list that have a name of `merged`, and what each
/// is; `None` for an alias, which its name says best. `SELECT b.id … ORDER BY id` sorts by `b.id`, not by the merged
/// `id`. (`SELECT` may stand before the first; `source` is the `FROM` list.)
fn outputs_of(
    list: &str,
    source: &str,
    merged: &[(String, String)],
    columns_of: &dyn Fn(&str) -> Option<Vec<String>>,
) -> Vec<(String, Option<String>)> {
    if merged.is_empty() {
        return Vec::new();
    }
    let list = list.trim();
    let list = if crate::core::sql_scan::starts_with_keyword(list, "SELECT") { &list["SELECT".len()..] } else { list };
    let mut out: Vec<(String, Option<String>)> = Vec::new();
    for item in crate::core::sql_scan::split_top_level(crate::core::rql::cte::without_set_quantifier(list), b',') {
        if item == "*" {
            out.extend(merged.iter().map(|(name, e)| (name.clone(), Some(e.clone()))));
            continue;
        }
        if let Some(label) = item.strip_suffix(".*") {
            let label = unquote(label);
            let columns = crate::core::rql::join_write::source_relations(source)
                .into_iter()
                .find(|r| r.label == label)
                .and_then(|r| columns_of(r.table.as_deref()?))
                .unwrap_or_default();
            let named = merged.iter().filter(|(name, _)| columns.contains(name));
            out.extend(named.map(|(name, _)| (name.clone(), Some(format!("{}.{}", quote(&label), quote(name))))));
            continue;
        }
        let (expr, alias) = crate::core::rql::lexer_query::split_alias(item);
        if let Some(alias) = alias {
            out.push((alias, None));
            continue;
        }
        let name = crate::core::rql::distinct_on::figure_name(expr);
        let Some((_, e)) = merged.iter().find(|(n, _)| *n == name) else { continue };
        let is = if unquote(expr) == name { Some(e.clone()) } else { Some(replace_bare(expr.trim(), merged, columns_of)) };
        out.push((name, is));
    }
    out
}

/// The terms of an `ORDER BY` or a `DISTINCT ON`, a name alone read as the one
/// of `outputs` it names before it is one of `merged`. Two different outputs
/// of the name are ambiguous: it is left bare, and refused so.
fn replace_terms(
    terms: &str,
    merged: &[(String, String)],
    outputs: &[(String, Option<String>)],
    columns_of: &dyn Fn(&str) -> Option<Vec<String>>,
) -> String {
    let terms: Vec<String> = crate::core::sql_scan::split_top_level(terms, b',')
        .into_iter()
        .map(|term| {
            let name_end = if term.starts_with('"') {
                crate::core::sql_scan::quoted_end(term.as_bytes(), 0, b'"')
            } else {
                term.find(|c: char| !(c.is_alphanumeric() || c == '_' || c == '$')).unwrap_or(term.len())
            };
            let after = term[name_end..].trim_start();
            let alone = after.is_empty()
                || ["ASC", "DESC", "NULLS", "USING"].iter().any(|k| crate::core::sql_scan::starts_with_keyword(after, k));
            let name = unquote(&term[..name_end]);
            let mut named = outputs.iter().filter(|(n, _)| alone && *n == name).map(|(_, e)| e);
            match named.next() {
                None => replace_bare(term, merged, columns_of),
                Some(Some(e)) if named.all(|other| other.as_ref() == Some(e)) => format!("{e}{}", &term[name_end..]),
                Some(_) => term.to_string(),
            }
        })
        .collect();
    terms.join(", ")
}

/// `tail`, what follows a query's `FROM` list, with the bare names of
/// `merged` replaced, but not an `ORDER BY` term that is one of `outputs`:
/// alone there, a name is the output column's before it is a table's. (`SELECT
/// -v AS id … ORDER BY id` was sorted by the tables' `id`.) The `ORDER BY`
/// after a set operation (`in_set`) names nothing but outputs.
fn replace_tail(
    tail: &str,
    merged: &[(String, String)],
    outputs: &[(String, Option<String>)],
    in_set: bool,
    columns_of: &dyn Fn(&str) -> Option<Vec<String>>,
) -> String {
    let by = find_keyword(tail, "ORDER", 0).and_then(|at| Some((at, find_keyword(tail, "BY", at)? + "BY".len())));
    let Some((order, terms_at)) = by else { return replace_bare(tail, merged, columns_of) };
    let end = ["LIMIT", "OFFSET", "FETCH", "FOR"]
        .iter()
        .filter_map(|k| find_keyword(tail, k, terms_at))
        .min()
        .unwrap_or(tail.len());
    let mut out = replace_bare(&tail[..order], merged, columns_of);
    if in_set {
        out.push_str(&tail[order..end]);
    } else {
        out.push_str(&tail[order..terms_at]);
        out.push(' ');
        out.push_str(&replace_terms(&tail[terms_at..end], merged, outputs, columns_of));
        if end < tail.len() {
            out.push(' ');
        }
    }
    out.push_str(&replace_bare(&tail[end..], merged, columns_of));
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
        let relation = |name: &str| {
            if defs.iter().any(|d| d.name.eq_ignore_ascii_case(name)) { None } else { columns_of(name) }
        };
        let seen = |name: &str| {
            // Asked with no name: whether one's columns are not known yet.
            if name == DEFINED {
                return defs.iter().any(|d| d.columns.is_none() && known_derived_columns(&d.body, &relation).is_none()).then(Vec::new);
            }
            let Some(def) = name.strip_prefix(DEFINED).and_then(|n| defs.iter().find(|d| d.name.eq_ignore_ascii_case(n))) else {
                return relation(name);
            };
            let own = known_derived_columns(&def.body, &relation)?;
            Some(match &def.columns {
                Some(named) => named.iter().cloned().chain(own.into_iter().skip(named.len())).collect(),
                None => own,
            })
        };
        let rest = rest.trim();
        let prefix = sql.trim_end().strip_suffix(rest)?;
        let definitions = match rewrite_subqueries(prefix, &seen) {
            Ok(definitions) => definitions,
            Err(refusal) => return Some(Err(refusal)),
        };
        return match rewrite_statement(rest, &seen).filter(|main| !main.as_ref().is_ok_and(|main| main.contains(WAITS))) {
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

/// Each parenthesised query or write in `sql` with its USING rewritten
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
            // (`WITH d AS (DELETE … USING a JOIN b USING (id) …)` too.)
            if ["SELECT", "UPDATE", "DELETE"].iter().any(|w| crate::core::sql_scan::starts_with_keyword(rest, w)) {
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
fn qualified_using(
    sql: &str,
    from_start: usize,
    from_end: usize,
    columns_of: &dyn Fn(&str) -> Option<Vec<String>>,
) -> Option<String> {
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
    if replace_bare(&outside, &sentinel, columns_of).contains('\u{1}') {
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

/// A derived table or a function's call that [`hide_derived`] put a name in
/// place of.
struct Hidden {
    name: String,
    /// `quote(label)`, as the rewritten FROM writes it.
    label: String,
    /// `(SELECT …) AS label`, with its column list if it had one.
    text: String,
    /// A derived table's are not known where one cannot be told; a function's
    /// have one without a name there ([`Item`]).
    columns: Option<Vec<String>>,
    /// Whether it is a function's call.
    call: bool,
    /// The part of `text` that may read the items before it: a call's
    /// arguments, a `LATERAL` query in its parentheses.
    reads: Option<(usize, usize)>,
}

/// The start of the name [`hide_derived`] gives what it hides.
const HIDDEN: &str = "__using_derived_";

/// The columns of the call `name(…)` that `label`, its own name without an
/// alias, stands for: one without a name ([`Item`]) where nothing here knows
/// them. `listed` is what stands in the brackets after the alias.
fn called_columns(name: &str, numbered: bool, label: &str, listed: Option<&str>) -> Vec<String> {
    let listed: Vec<&str> = listed.map(|l| crate::core::sql_scan::split_top_level(l, b',')).unwrap_or_default();
    if listed.iter().any(|column| column.contains('"')) {
        return vec![String::new()];
    }
    // `x (a int, b text)`: all it has.
    if listed.iter().any(|column| column.split_whitespace().count() > 1) {
        return listed.iter().map(|column| unquote(column.split_whitespace().next().unwrap_or(column))).collect();
    }
    if !name.eq_ignore_ascii_case("generate_series") {
        return vec![String::new()];
    }
    let own = std::iter::once(label.to_string()).chain(numbered.then(|| "ordinality".to_string()));
    own.enumerate().map(|(at, column)| listed.get(at).map_or(column, |given| unquote(given))).collect()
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
/// what each name stands for; with `calls`, each `f(…) [AS] x` too. `None`
/// when it has none.
fn hide_derived(from: &str, calls: bool, columns_of: &dyn Fn(&str) -> Option<Vec<String>>) -> Option<(String, Vec<Hidden>)> {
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
        let item = start + from[start..].len() - from[start..].trim_start().len();
        // `LATERAL (SELECT …) l` stands as written, its columns known.
        let mut open = item;
        let lateral = crate::core::sql_scan::starts_with_keyword(&from[open..], "LATERAL");
        if lateral {
            let rest = &from[open + "LATERAL".len()..];
            open = from.len() - rest.trim_start().len();
        }
        // `f(…)`, its name and its parenthesis.
        let mut call: Option<&str> = None;
        if calls && from.as_bytes().get(open).is_some_and(|b| b.is_ascii_alphabetic() || *b == b'_') {
            let length = from[open..].find(|c: char| !(c.is_alphanumeric() || matches!(c, '_' | '$' | '.'))).unwrap_or(from.len() - open);
            if from.as_bytes().get(open + length) == Some(&b'(') {
                call = Some(&from[open..open + length]);
                open += length;
            }
        }
        if from.as_bytes().get(open) != Some(&b'(') {
            continue;
        }
        let close = crate::core::sql_scan::matching_close(from, open)?;
        let inner = from[open + 1..close].trim_start();
        if call.is_none() && !["SELECT", "WITH", "VALUES"].iter().any(|w| crate::core::sql_scan::starts_with_keyword(inner, w)) {
            return None;
        }
        // Its alias, and the names it gives the columns.
        let mut rest = from[close + 1..].trim_start();
        let mut call_end = close + 1;
        let mut numbered = false;
        if call.is_some() && crate::core::sql_scan::starts_with_keyword(rest, "WITH") {
            let word = rest["WITH".len()..].trim_start();
            if !crate::core::sql_scan::starts_with_keyword(word, "ORDINALITY") {
                return None;
            }
            numbered = true;
            rest = &word["ORDINALITY".len()..];
            call_end = from.len() - rest.len();
            rest = rest.trim_start();
        }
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
        let unnamed = length == 0 || NO_ALIAS.iter().any(|w| rest[..length].eq_ignore_ascii_case(w));
        let (label, mut end) = match call {
            // A call without one is named by its function.
            Some(call) if unnamed => (unquote(call.rsplit('.').next().unwrap_or(call)), call_end),
            _ if unnamed => return None,
            _ => (unquote(&rest[..length]), alias_at + length),
        };
        let mut columns = match call {
            Some(_) => None,
            None => known_derived_columns(inner, columns_of),
        };
        let listed = from[end..].trim_start();
        if let Some(call) = call {
            let mut list = None;
            if !unnamed && listed.starts_with('(') {
                let list_at = from.len() - listed.len();
                let list_end = crate::core::sql_scan::matching_close(from, list_at)?;
                list = Some(&from[list_at + 1..list_end]);
                end = list_end + 1;
            }
            columns = Some(called_columns(call, numbered, &label, list));
        } else if listed.starts_with('(') {
            let list_at = from.len() - listed.len();
            let list_end = crate::core::sql_scan::matching_close(from, list_at)?;
            let named: Vec<String> = from[list_at + 1..list_end].split(',').map(unquote).collect();
            // A list may name the first columns only.
            columns = columns.map(|own| named.iter().cloned().chain(own.into_iter().skip(named.len())).collect());
            end = list_end + 1;
        }
        let name = format!("{HIDDEN}{}", hidden.len());
        out.push_str(&from[copied..item]);
        out.push_str(&name);
        out.push(' ');
        out.push_str(&quote(&label));
        copied = end;
        let reads = (call.is_some() || lateral).then_some((open - item, close + 1 - item));
        hidden.push(Hidden { name, label: quote(&label), text: from[item..end].to_string(), columns, call: call.is_some(), reads });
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
#[derive(Default)]
struct Item {
    text: String,
    columns: Vec<(String, String)>,
    merged: Vec<(String, String)>,
    /// The `USING` lists with a name of their own.
    merged_as: Vec<MergedAs>,
    /// The names its relations have.
    labels: Vec<String>,
    /// What each hidden relation ([`Hidden`], `text` its name) stands after:
    /// the item as it is there.
    before: Vec<Item>,
}

impl Item {
    /// Whether it has columns nothing here knows.
    fn has_unknown(&self) -> bool {
        self.columns.iter().any(|(name, _)| name.is_empty())
    }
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
            ..Item::default()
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
    // (One of no name is every column of its relation.)
    let read_as = |label: &str, c: &str| if c.is_empty() { format!("{}.*", quote(label)) } else { format!("{}.{}", quote(label), quote(c)) };
    let mut columns: Vec<(String, String)> = first_columns
        .into_iter()
        .map(|c| (c.clone(), read_as(&first.label, &c)))
        .collect();
    let mut merged: Vec<(String, String)> = Vec::new();
    let mut merged_as: Vec<MergedAs> = Vec::new();
    let mut before: Vec<Item> = Vec::new();
    if first.table.starts_with(HIDDEN) {
        before.push(Item { text: first.table.clone(), ..Item::default() });
    }
    let mut from_out = format!("{}{} {}", first.schema, quote(&first.table), quote(&first.label));
    for r in relations.iter().skip(1) {
        let right: Vec<String> = columns_of(&r.table)?;
        let right_ref = |c: &str| read_as(&r.label, c);
        if r.table.starts_with(HIDDEN) {
            before.push(Item {
                text: r.table.clone(),
                columns: columns.clone(),
                merged: merged.clone(),
                merged_as: merged_as.clone(),
                ..Item::default()
            });
        }
        // What a side has decides what is merged.
        if (r.natural || r.using.is_some()) && (right.iter().any(String::is_empty) || columns.iter().any(|(n, _)| n.is_empty())) {
            return None;
        }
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
                // `… USING (id) JOIN c ON c.x = id`. With an `id` of its own
                // in `c` the name is ambiguous, there and from there on.
                merged.retain(|(n, _)| !right.contains(n));
                let on = match replace_merged_as(&r.rest, &merged_as) {
                    Ok(on) => on,
                    Err(refusal) => return Some(Err(refusal)),
                };
                // Beside columns not known here a bare name may be one of them.
                let unknown = right.iter().any(String::is_empty) || columns.iter().any(|(n, _)| n.is_empty());
                from_out.push_str(&format!(
                    " {} {}{} {} {}",
                    join_words,
                    r.schema,
                    quote(&r.table),
                    quote(&r.label),
                    replace_bare(&on, if unknown { &[] } else { &merged }, columns_of)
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
                        " CROSS JOIN {}{} {}",
                        r.schema,
                        quote(&r.table),
                        quote(&r.label)
                    ));
                } else {
                    from_out.push_str(&format!(
                        " {} {}{} {} {}",
                        join_words,
                        r.schema,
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
                merged.retain(|(n, _)| !right.contains(n));
                merged.extend(front.iter().cloned());
                if let Some(name) = &r.merged_as {
                    merged_as.push((name.clone(), front.clone()));
                }
                columns = front.into_iter().chain(rest).chain(right_rest).collect();
            }
        }
    }
    let labels = relations.into_iter().map(|r| r.label).collect();
    Some(Ok(Item { text: from_out, columns, merged, merged_as, labels, before }))
}

/// Each comma-separated item of a `FROM` list, joined on its own, its merged
/// columns its own: `a, c RIGHT JOIN b USING (id)` was "JOIN of 'b' is missing
/// its ON condition". `true` beside them when the columns of one are not
/// known. `None` when one cannot be read here.
fn read_items(from_text: &str, columns_of: &dyn Fn(&str) -> Option<Vec<String>>) -> Option<Result<(Vec<Item>, bool), Refusal>> {
    let mut read = Vec::new();
    let mut unknown = false;
    for item in crate::core::sql_scan::split_top_level(from_text, b',') {
        match join_item(item, columns_of) {
            Some(Ok(item)) => {
                unknown |= item.has_unknown();
                read.push(item);
            }
            Some(Err(refusal)) => return Some(Err(refusal)),
            None => {
                read.push(unjoined_item(item)?);
                unknown = true;
            }
        }
    }
    let names: Vec<&String> = read.iter().flat_map(|r| r.merged_as.iter().map(|(name, _)| name)).collect();
    let taken = |at: usize| names[..at].contains(&names[at]) || read.iter().any(|r| r.labels.contains(names[at]));
    if let Some(at) = (0..names.len()).find(|&at| taken(at)) {
        return Some(Err(("42712", format!("table name \"{}\" specified more than once", names[at]))));
    }
    Some(Ok((read, unknown)))
}

/// The merged names a statement over `items` may read bare. A name merged in
/// one item that another item has too is ambiguous read bare: left as
/// written, it is refused so.
fn merged_names(items: &[&Item]) -> Vec<(String, String)> {
    items
        .iter()
        .enumerate()
        .flat_map(|(k, r)| r.merged.iter().map(move |m| (k, m)))
        .filter(|(k, (name, _))| !items.iter().enumerate().any(|(o, r)| o != *k && r.columns.iter().any(|(n, _)| n == name)))
        .map(|(_, m)| m.clone())
        .collect()
}

/// `text`, a statement over `items`, with each of `hidden` as it was written,
/// what it reads of the items before it as they are there. One after an item
/// of unknown columns stays as written: a name it reads may be that one's.
fn shown_again(
    mut text: String,
    hidden: &[Hidden],
    items: &[Item],
    columns_of: &dyn Fn(&str) -> Option<Vec<String>>,
) -> Result<String, Refusal> {
    for h in hidden {
        crate::core::cancel::text_read(text.len());
        let mut own = std::borrow::Cow::Borrowed(h.text.as_str());
        let at = items.iter().enumerate().find_map(|(k, item)| Some((k, item.before.iter().find(|b| b.text == h.name)?)));
        if let (Some((start, end)), Some((k, there))) = (h.reads, at) {
            let before: Vec<&Item> = items[..k].iter().chain([there]).collect();
            let names: Vec<MergedAs> = before.iter().flat_map(|item| item.merged_as.iter().cloned()).collect();
            let merged = if before.iter().any(|item| item.has_unknown()) { Vec::new() } else { merged_names(&before) };
            let reads = replace_merged_as(&h.text[start..end], &names)?;
            let reads = replace_bare(&reads, &merged, columns_of);
            own = format!("{}{reads}{}", &h.text[..start], &h.text[end..]).into();
        }
        text = text.replacen(&format!("{} {}", h.name, h.label), &own, 1);
    }
    Ok(text)
}

/// An item of a select or `RETURNING` list: `*` as `star`, a merged column
/// under its own name, and what an expression reads of one replaced.
fn listed_item(
    item: &str,
    star: &str,
    merged: &[(String, String)],
    columns_of: &dyn Fn(&str) -> Option<Vec<String>>,
) -> String {
    let item = item.trim();
    if item == "*" {
        return star.to_string();
    }
    let (expr, alias) = crate::core::rql::lexer_query::split_alias(item);
    if alias.is_none() && expr.trim().bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'"') {
        let name = unquote(expr);
        if let Some((_, e)) = merged.iter().find(|(n, _)| *n == name) {
            return format!("{e} AS {}", quote(&name));
        }
    }
    // `v id`: the last word is the alias, not the merged column.
    if let [column, name] = item.split_whitespace().collect::<Vec<_>>().as_slice()
        && !["NOT", "ALL", "DISTINCT"].iter().any(|k| column.eq_ignore_ascii_case(k))
        && merged.iter().any(|(n, _)| *n == unquote(name))
        && column.bytes().all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'"' | b'.') || !b.is_ascii())
    {
        return format!("{} AS {name}", replace_bare(column, merged, columns_of));
    }
    replace_bare(item, merged, columns_of)
}

/// Every column of `items` as a select list, each under its own name.
fn star_of(items: &[Item]) -> String {
    items
        .iter()
        .flat_map(|item| &item.columns)
        .map(|(n, e)| if n.is_empty() { e.clone() } else { format!("{e} AS {}", quote(n)) })
        .collect::<Vec<_>>()
        .join(", ")
}

/// [`rewrite_statement`] for the statement's own FROM, that of each branch
/// when it is a set operation: a `USING` in the second one was "missing its ON
/// condition".
fn rewrite_top(
    sql: &str,
    columns_of: &dyn Fn(&str) -> Option<Vec<String>>,
) -> Option<Result<String, Refusal>> {
    let trimmed = sql.trim().trim_end_matches(';').trim_end();
    let query = trimmed.starts_with('(') || crate::core::sql_scan::starts_with_keyword(trimmed, "SELECT");
    if !query {
        return rewrite_insert(trimmed, columns_of).or_else(|| rewrite_write(trimmed, columns_of));
    }
    let operators = set_operators(trimmed);
    if operators.is_empty() {
        return rewrite_select(trimmed, false, columns_of);
    }
    let mut out = String::with_capacity(trimmed.len() + 32);
    let mut changed = false;
    let mut start = 0usize;
    for (end, next) in operators.into_iter().chain([(trimmed.len(), trimmed.len())]) {
        match rewrite_select(&trimmed[start..end], true, columns_of) {
            Some(Ok(branch)) => {
                changed = true;
                out.push(' ');
                out.push_str(&branch);
                out.push(' ');
            }
            Some(Err(refusal)) => return Some(Err(refusal)),
            None => out.push_str(&trimmed[start..end]),
        }
        out.push_str(&trimmed[end..next]);
        start = next;
    }
    changed.then(|| Ok(out.trim().to_string()))
}

/// `INSERT INTO t SELECT … FROM a JOIN b USING (id) …`: the query it reads,
/// as one alone. It was "JOIN of 'b' is missing its ON condition".
fn rewrite_insert(text: &str, columns_of: &dyn Fn(&str) -> Option<Vec<String>>) -> Option<Result<String, Refusal>> {
    let body = crate::core::rql::lexer_ir::returning_split(text).map_or(text, |(body, _)| body);
    let (_, query) = crate::core::rql::lexer_ir::insert_select_source(body)?;
    let at = query.as_ptr() as usize - text.as_ptr() as usize;
    let end = crate::core::rql::join::find_phrase(query, &["ON", "CONFLICT"], 0).unwrap_or(query.len());
    Some(rewrite_statement(&query[..end], columns_of)?.map(|query| format!("{}{query} {}", &text[..at], text[at + end..].trim_start()).trim_end().to_string()))
}

/// An `UPDATE … FROM` or a `DELETE … USING` whose list joins by `USING` or
/// `NATURAL`: the list as `ON` joins, and the merged columns by what they are
/// in the values, the condition and `RETURNING`. A bare merged column in the
/// condition was read as the target's when a row was rechecked, and refused.
/// `None` for any other statement, and for a list not known here.
fn rewrite_write(text: &str, columns_of: &dyn Fn(&str) -> Option<Vec<String>>) -> Option<Result<String, Refusal>> {
    let (body, returning) = match crate::core::rql::lexer_ir::returning_split(text) {
        Some((body, list)) => (body, Some(list)),
        None => (text, None),
    };
    let write = crate::core::rql::policies::write_target(body)?;
    let sources = write.joined?;
    if find_keyword(sources, "USING", 0).is_none() && find_keyword(sources, "NATURAL", 0).is_none() {
        return None;
    }
    let (plain, hidden) = hide_derived(sources, false, columns_of).unwrap_or_else(|| (sources.to_string(), Vec::new()));
    let named = |name: &str| match hidden.iter().find(|h| h.name == name) {
        Some(h) => h.columns.clone(),
        None => columns_of(name),
    };
    let items = match read_items(&plain, &named)? {
        // (`USING (…) AS u` is read in a query alone.)
        Ok((items, false)) if items.iter().all(|item| item.merged_as.is_empty()) => items,
        Ok((_, false)) => return None,
        // One of unknown columns may have the merged name as well.
        Ok((_, true)) => return None,
        // (Names read off a text, as in `rewrite_select`.)
        Err(_) if !hidden.is_empty() => return None,
        Err(refusal) => return Some(Err(refusal)),
    };
    // A name the target has too is ambiguous bare, and refused so where the
    // write's names are read (`join_write::Names`).
    let target = columns_of(&unquote(crate::core::sql_scan::last_name_segment(write.text.split_whitespace().next()?)))?;
    let merged: Vec<(String, String)> = merged_names(&items.iter().collect::<Vec<_>>()).into_iter().filter(|(name, _)| !target.contains(name)).collect();
    let mut source = items.iter().map(|r| r.text.as_str()).collect::<Vec<_>>().join(", ");
    for h in &hidden {
        crate::core::cancel::text_read(source.len());
        source = source.replacen(&format!("{} {}", h.name, h.label), &h.text, 1);
    }
    let sources_at = sources.as_ptr() as usize - body.as_ptr() as usize;
    let mut out = String::with_capacity(text.len() + 64);
    if write.set.is_empty() {
        out.push_str(&body[..sources_at]);
    } else {
        // The assigned column is the target's, whatever its name.
        let set_at = write.set.as_ptr() as usize - body.as_ptr() as usize;
        let values: Vec<String> = crate::core::sql_scan::split_top_level(write.set, b',')
            .into_iter()
            .map(|assignment| match crate::core::sql_scan::split_top_level(assignment, b'=').first() {
                Some(column) if column.len() < assignment.len() => {
                    format!("{column}{}", replace_bare(&assignment[column.len()..], &merged, columns_of))
                }
                _ => assignment.to_string(),
            })
            .collect();
        out.push_str(&body[..set_at]);
        out.push(' ');
        out.push_str(&values.join(", "));
        out.push(' ');
        out.push_str(&body[set_at + write.set.len()..sources_at]);
    }
    if !out.ends_with(char::is_whitespace) {
        out.push(' ');
    }
    out.push_str(&source);
    out.push(' ');
    out.push_str(replace_bare(&body[sources_at + sources.len()..], &merged, columns_of).trim());
    if let Some(list) = returning {
        // PostgreSQL lists the target's columns first.
        let star = format!("{}.*, {}", write.qualifier, star_of(&items));
        let list: Vec<String> = crate::core::sql_scan::split_top_level(list, b',')
            .into_iter()
            .map(|item| listed_item(item, &star, &merged, columns_of))
            .collect();
        out.truncate(out.trim_end().len());
        out.push_str(" RETURNING ");
        out.push_str(&list.join(", "));
    }
    Some(Ok(out.trim_end().to_string()))
}

/// [`rewrite_top`] for one `SELECT`; `in_set` for a set operation's branch.
fn rewrite_select(
    sql: &str,
    in_set: bool,
    columns_of: &dyn Fn(&str) -> Option<Vec<String>>,
) -> Option<Result<String, Refusal>> {
    let trimmed = sql.trim();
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
    let (plain, hidden) = hide_derived(from_text, true, columns_of).unwrap_or_else(|| (from_text.to_string(), Vec::new()));
    let named = |name: &str| match hidden.iter().find(|h| h.name == name) {
        Some(h) => h.columns.clone(),
        None => columns_of(name),
    };
    let text = format!("{}{}{}", &trimmed[..from + 4], plain, &after[end..]);
    let done = rewrite_plain(&text, from, from + 4 + plain.len(), in_set, &named)?;
    let shown = done.and_then(|(done, items)| shown_again(done, &hidden, &items, columns_of));
    // Names read off a text can miss what the relation has (a front end's
    // spelling of a column). A refusal over them is not PostgreSQL's: the
    // join is left for the pass that sees the built relation, which
    // refuses it if the column is really missing.
    if shown.is_err() && hidden.iter().any(|h| !h.call) {
        return None;
    }
    Some(shown)
}

/// [`rewrite_select`] of a statement whose `FROM` list, from the word at
/// `from` to `end`, has plain names alone, and that list's items; none where
/// the merged columns were not needed ([`qualified_using`]).
fn rewrite_plain(
    trimmed: &str,
    from: usize,
    end: usize,
    in_set: bool,
    columns_of: &dyn Fn(&str) -> Option<Vec<String>>,
) -> Option<Result<(String, Vec<Item>), Refusal>> {
    let from_text = &trimmed[from + 4..end];
    let qualified = || qualified_using(trimmed, from + 4, end, columns_of).map(|text| Ok((text, Vec::new())));
    let (read, unknown) = match read_items(from_text, columns_of) {
        Some(Ok(read)) => read,
        Some(Err(refusal)) => return Some(Err(refusal)),
        None => return qualified(),
    };
    // `USING (id) AS u`: what each `u.id` reads, first.
    let names: Vec<MergedAs> = read.iter().flat_map(|item| item.merged_as.iter().cloned()).collect();
    let list = crate::core::rql::cte::without_set_quantifier(&trimmed[6..from]);
    let head = trimmed[..from - list.len()].trim_end();
    let (head, list, after) = match (replace_merged_as(head, &names), list_merged_as(list, &names), replace_merged_as(&trimmed[end..], &names)) {
        (Ok(head), Ok(list), Ok(after)) => (head, list, after),
        (Err(refusal), ..) | (_, Err(refusal), _) | (.., Err(refusal)) => return Some(Err(refusal)),
    };
    let (head, list, after): (&str, &str, &str) = (&head, &list, &after);
    // A merged name read bare may be the unknown item's as well, which is
    // ambiguous: left for the pass that knows its columns.
    if unknown {
        let sentinel: Vec<(String, String)> =
            read.iter().flat_map(|r| &r.merged).map(|(name, _)| (name.clone(), "\u{1}".to_string())).collect();
        let outside = format!("{head} {list} {after}");
        if replace_bare(&outside, &sentinel, columns_of).contains('\u{1}') {
            return qualified();
        }
    }
    let from_out = read.iter().map(|r| r.text.as_str()).collect::<Vec<_>>().join(", ");
    let merged = merged_names(&read.iter().collect::<Vec<_>>());
    // The select list: `*` as the merged list; a bare merged column under its
    // own name.
    let mut outputs = outputs_of(list, from_text, &merged, columns_of);
    // A computed one is written `COALESCE(…) AS id` below: sorted by as `id`.
    for (name, is) in &mut outputs {
        if is.as_ref().is_some_and(|e| e.starts_with("COALESCE(") && merged.iter().any(|(n, m)| n == name && m == e)) {
            *is = None;
        }
    }
    // `DISTINCT ON (id)` names an output first, as ORDER BY does.
    let head = match head.find('(').filter(|_| head.ends_with(')')) {
        Some(open) => format!("{}({})", &head[..open], replace_terms(&head[open + 1..head.len() - 1], &merged, &outputs, columns_of)),
        None => head.to_string(),
    };
    let star = star_of(&read);
    let items: Vec<String> = crate::core::sql_scan::split_top_level(list, b',')
        .into_iter()
        .map(|item| listed_item(item, &star, &merged, columns_of))
        .collect();
    let tail = replace_tail(after, &merged, &outputs, in_set, columns_of);
    let text = format!("{} {} FROM {} {}", head, items.join(", "), from_out, tail).trim_end().to_string();
    Some(Ok((text, read)))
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

    /// Breaks when `public.sa` is written as `sa`, which a temporary table may be.
    #[test]
    fn a_schema_written_is_kept() {
        assert_eq!(
            rw("SELECT id, v FROM sb JOIN public.sa a USING (id)"),
            "SELECT sb.id AS id, v FROM sb sb JOIN public.sa a ON sb.id = a.id"
        );
        assert_eq!(rw("SELECT w FROM \"public\".sa LEFT JOIN sb USING (id)"), "SELECT w FROM \"public\".sa sa LEFT JOIN sb sb ON sa.id = sb.id");
    }

    /// Breaks when a subquery's own `id` is read as the merged one.
    #[test]
    fn a_subquery_reads_its_own_column_of_a_merged_name() {
        assert_eq!(
            rw("SELECT v FROM sa JOIN sb USING (id) WHERE EXISTS (SELECT 1 FROM sc WHERE sc.z = id) AND k IN (SELECT id FROM sa a UNION SELECT id FROM sc)"),
            "SELECT v FROM sa sa JOIN sb sb ON sa.id = sb.id \
             WHERE EXISTS (SELECT 1 FROM sc WHERE sc.z = sa.id) AND k IN (SELECT id FROM sa a UNION SELECT sa.id FROM sc)"
        );
        // Of a definition whose columns are known once it is built: waits.
        let over = |body: &str| format!("WITH w AS ({body}) SELECT v FROM sa JOIN sb USING (id) WHERE EXISTS (SELECT 1 FROM w WHERE w.z = id)");
        assert!(rewrite_statement(&over("SELECT * FROM nope"), &cols).is_none());
        assert!(rw(&over("SELECT 1 AS z")).ends_with("WHERE EXISTS (SELECT 1 FROM w WHERE w.z = sa.id)"));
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
        for (item, star) in [("generate_series(1, 2) g", "g.g AS g"), ("unnest(ARRAY[1]) AS g", "g.*"), ("w AS g", "g.*")] {
            let text = rw(&format!("SELECT * FROM {item}, sa JOIN sb USING (id, k)"));
            assert!(text.starts_with(&format!("SELECT {star}, {merged} FROM {item}, sa sa JOIN")), "{text}");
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

    /// `ub.id`-style names of an inner query are its own. Breaks when every
    /// bare `id` is replaced: `IN (SELECT sa.id FROM se)` holds of every row.
    #[test]
    fn a_subquerys_own_column_is_not_the_merged_one() {
        let from = "FROM sa sa JOIN sb sb ON sa.id = sb.id";
        for (written, expected) in [
            ("id IN (SELECT k FROM sc WHERE z > id)", "sa.id IN (SELECT k FROM sc WHERE z > sa.id)"),
            ("id IN (SELECT id FROM sb WHERE w = 1)", "sa.id IN (SELECT id FROM sb WHERE w = 1)"),
            ("v = (SELECT max(id) FROM sb)", "v = (SELECT max(id) FROM sb)"),
            ("EXISTS (SELECT 1 FROM sc AS q (id) WHERE id = 1)", "EXISTS (SELECT 1 FROM sc AS q (id) WHERE id = 1)"),
            ("EXISTS (SELECT 1 FROM generate_series(1, id) g WHERE g = id)", "EXISTS (SELECT 1 FROM generate_series(1, sa.id) g WHERE g = sa.id)"),
            ("EXISTS (SELECT 1 FROM (SELECT k AS id FROM sc) d WHERE id = 1)", "EXISTS (SELECT 1 FROM (SELECT k AS id FROM sc) d WHERE id = 1)"),
            ("EXISTS (SELECT 1 FROM (SELECT z FROM sc) d WHERE z = id)", "EXISTS (SELECT 1 FROM (SELECT z FROM sc) d WHERE z = sa.id)"),
            // Each branch reads its own relations.
            ("id IN (SELECT id FROM sb UNION SELECT z + id FROM sc)", "sa.id IN (SELECT id FROM sb UNION SELECT z + sa.id FROM sc)"),
            // Not known here whose it is: as written.
            ("id IN (SELECT id FROM w)", "sa.id IN (SELECT id FROM w)"),
            // The ORDER BY of a set operation names its outputs.
            ("id IN (SELECT 1 AS id UNION SELECT 2 ORDER BY id LIMIT 1)", "sa.id IN (SELECT 1 AS id UNION SELECT 2 ORDER BY id LIMIT 1)"),
            ("'id (SELECT id' = id", "'id (SELECT id' = sa.id"),
            ("v = 'ä' AND id = 1", "v = 'ä' AND sa.id = 1"),
        ] {
            assert_eq!(rw(&format!("SELECT v FROM sa JOIN sb USING (id) WHERE {written}")), format!("SELECT v {from} WHERE {expected}"));
        }
        assert_eq!(
            rw("SELECT id, (SELECT max(id) FROM sb) AS m FROM sa JOIN sb USING (id)"),
            format!("SELECT sa.id AS id, (SELECT max(id) FROM sb) AS m {from}")
        );
    }

    /// Breaks when a name alone in ORDER BY is a column of the tables before
    /// it is an output: `SELECT -v AS id … ORDER BY id` was sorted by `sa.id`.
    #[test]
    fn order_by_names_an_output_first() {
        let from = "FROM sa sa JOIN sb sb ON sa.id = sb.id";
        assert_eq!(rw("SELECT -v AS id FROM sa JOIN sb USING (id) ORDER BY id DESC LIMIT 2"), format!("SELECT -v AS id {from} ORDER BY id DESC LIMIT 2"));
        assert_eq!(rw("SELECT -v AS id FROM sa JOIN sb USING (id) ORDER BY id + 1, w"), format!("SELECT -v AS id {from} ORDER BY sa.id + 1, w"));
        assert_eq!(
            rw("SELECT id, count(*) FROM sa FULL JOIN sb USING (id) GROUP BY id ORDER BY id"),
            "SELECT COALESCE(sa.id, sb.id) AS id, count(*) FROM sa sa FULL JOIN sb sb ON sa.id = sb.id \
             GROUP BY COALESCE(sa.id, sb.id) ORDER BY id"
        );
        assert!(rw("SELECT v FROM sa FULL JOIN sb USING (id) ORDER BY id").ends_with("ORDER BY COALESCE(sa.id, sb.id)"));
    }

    /// `SELECT b.id … ORDER BY id` sorts by `b.id`, whose NULLs the merged
    /// column does not have. Breaks when only aliases count as outputs.
    #[test]
    fn order_by_names_a_qualified_output() {
        let from = "FROM sa sa LEFT JOIN sb sb ON sa.id = sb.id";
        for (list, expected) in [("sb.id", "sb.id DESC"), ("sb.*", "sb.id DESC"), ("id, sa.id", "sa.id DESC"), ("id, sb.id", "id DESC"), ("sb.w", "sa.id DESC")] {
            let text = rw(&format!("SELECT {list} FROM sa LEFT JOIN sb USING (id) ORDER BY id DESC"));
            assert!(text.ends_with(&format!("{from} ORDER BY {expected}")), "{text}");
        }
        assert!(rw("SELECT id::text FROM sa LEFT JOIN sb USING (id) ORDER BY id").ends_with("ORDER BY sa.id::text"));
        assert_eq!(
            rw("SELECT DISTINCT ON (id) * FROM sa LEFT JOIN sb USING (id, k) ORDER BY id"),
            "SELECT DISTINCT ON (sa.id) sa.id AS id, sa.k AS k, sa.v AS v, sb.w AS w \
             FROM sa sa LEFT JOIN sb sb ON sa.id = sb.id AND sa.k = sb.k ORDER BY sa.id"
        );
    }

    /// A type, a field, an alias and part of a longer word are no column.
    #[test]
    fn only_a_column_is_replaced() {
        let columns = |name: &str| match name {
            "da" | "db" => Some(["date", "year", "id"].map(String::from).to_vec()),
            _ => None,
        };
        for (item, expected) in [
            ("now()::date", "now()::date"),
            ("extract(year FROM date)", "extract(year FROM da.date)"),
            ("da.x date", "da.x AS date"),
            ("idé", "idé"),
            ("$$id$$", "$$id$$"),
        ] {
            let text = rewrite_statement(&format!("SELECT {item} FROM da JOIN db USING (date, year, id)"), &columns).unwrap().unwrap();
            assert!(text.starts_with(&format!("SELECT {expected} FROM da da")), "{text}");
        }
    }

    /// A later table with the name makes it ambiguous; one without it may
    /// read it in its ON.
    #[test]
    fn a_later_join_reads_or_hides_a_merged_column() {
        let on = rw("SELECT v FROM sa JOIN sb USING (id) JOIN sc ON z = id");
        assert!(on.ends_with("JOIN sc sc ON z = sa.id"), "{on}");
        let hidden = rw("SELECT k FROM sa JOIN sb USING (id, k) JOIN sc ON z = v");
        assert!(hidden.starts_with("SELECT k FROM"), "{hidden}");
    }

    /// The columns a WITH definition shows decide whose a name is.
    #[test]
    fn a_subquery_over_a_with_definition() {
        for (columns, name) in [("SELECT 1 AS n", "sa.id"), ("SELECT 1 AS id", "id"), ("SELECT * FROM sc", "sa.id")] {
            let text = rw(&format!("WITH w AS ({columns}) SELECT v FROM sa JOIN sb USING (id) WHERE EXISTS (SELECT 1 FROM w WHERE 1 = id)"));
            assert!(text.ends_with(&format!("(SELECT 1 FROM w WHERE 1 = {name})")), "{text}");
        }
    }

    #[test]
    fn an_inserts_query_is_joined_by_using() {
        assert_eq!(
            rw("INSERT INTO sc (k) SELECT id FROM sa JOIN sb USING (id) ON CONFLICT DO NOTHING RETURNING k"),
            "INSERT INTO sc (k) SELECT sa.id AS id FROM sa sa JOIN sb sb ON sa.id = sb.id ON CONFLICT DO NOTHING RETURNING k"
        );
        assert!(rewrite_statement("INSERT INTO sc VALUES ('using')", &cols).is_none());
    }

    #[test]
    fn a_star_beside_a_lateral_item_lists_a_merged_column_once() {
        let merged = "sa.id AS id, sa.k AS k, sa.v AS v, sb.w AS w";
        for (join, on) in [(",", ""), (" CROSS JOIN", ""), (" LEFT JOIN", " ON true")] {
            assert_eq!(
                rw(&format!("SELECT * FROM sa JOIN sb USING (id, k){join} LATERAL (SELECT sa.v + 1 AS n) l{on}")),
                format!("SELECT {merged}, l.n AS n FROM sa sa JOIN sb sb ON sa.id = sb.id AND sa.k = sb.k{join} LATERAL (SELECT sa.v + 1 AS n) l{on}")
            );
        }
    }

    /// Breaks when a call in the list keeps the statement from being read, or
    /// a bare name it reads is not the merged column.
    #[test]
    fn a_function_joined_beside_a_merged_column() {
        let from = "FROM sa sa JOIN sb sb ON sa.id = sb.id AND sa.k = sb.k";
        let merged = "sa.id AS id, sa.k AS k, sa.v AS v, sb.w AS w";
        for (join, shown, star) in [
            (" CROSS JOIN LATERAL generate_series(1, id) g", " CROSS JOIN LATERAL generate_series(1, sa.id) g", "g.g AS g"),
            (", generate_series(1, sa.id) AS g(n)", ", generate_series(1, sa.id) AS g(n)", "g.n AS n"),
            (" CROSS JOIN generate_series(1, 2)", " CROSS JOIN generate_series(1, 2)", "generate_series.generate_series AS generate_series"),
            (" LEFT JOIN LATERAL f(k) WITH ORDINALITY x ON true", " LEFT JOIN LATERAL f(sa.k) WITH ORDINALITY x ON true", "x.*"),
            (" CROSS JOIN r(1) AS x(a int, b text)", " CROSS JOIN r(1) AS x(a int, b text)", "x.a AS a, x.b AS b"),
            (", LATERAL (SELECT id + 1 AS n) l", ", LATERAL (SELECT sa.id + 1 AS n) l", "l.n AS n"),
        ] {
            assert_eq!(rw(&format!("SELECT * FROM sa JOIN sb USING (id, k){join}")), format!("SELECT {merged}, {star} {from}{shown}"));
        }
        // What a later join merges is not there yet.
        assert_eq!(
            rw("SELECT id FROM sa CROSS JOIN LATERAL generate_series(1, id) g JOIN sb USING (id)"),
            "SELECT sa.id AS id FROM sa sa CROSS JOIN LATERAL generate_series(1, id) g  JOIN sb sb ON sa.id = sb.id"
        );
        // A name the call may have too is not read as the merged one.
        assert!(rewrite_statement("SELECT id FROM sa JOIN sb USING (id) CROSS JOIN f(1) x", &cols).is_none());
        // Its columns not known, nothing is merged with them.
        assert!(rewrite_statement("SELECT * FROM sa JOIN f(1) x USING (id)", &cols).is_none());
    }

    /// `USING (…) AS u`. Breaks when `u.id` is left for a relation `u`, or is
    /// read as one side's where the join pads it.
    #[test]
    fn a_using_list_may_have_a_name() {
        let full = "FROM sa sa FULL JOIN sb sb ON sa.id = sb.id";
        let both = "COALESCE(sa.id, sb.id)";
        for (list, tail, expected) in [
            ("u.id, sa.id", "", format!("{both} AS id, sa.id {full}")),
            ("u.*", "", format!("{both} AS id {full}")),
            ("\"u\".id AS x, u.id y, u.id + 1", " WHERE u.id = 2", format!("{both} AS x, {both} AS y, {both} + 1 {full} WHERE {both} = 2")),
            ("u.id, count(*)", " GROUP BY u.id ORDER BY u.id", format!("{both} AS id, count(*) {full} GROUP BY {both} ORDER BY {both}")),
            ("'u.id'", " WHERE EXISTS (SELECT 1 FROM sc WHERE z = u.id)", format!("'u.id' {full} WHERE EXISTS (SELECT 1 FROM sc WHERE z = {both})")),
            ("v", " WHERE EXISTS (SELECT 1 FROM sc u WHERE u.z = 1)", format!("v {full} WHERE EXISTS (SELECT 1 FROM sc u WHERE u.z = 1)")),
        ] {
            assert_eq!(rw(&format!("SELECT {list} FROM sa FULL JOIN sb USING (id) AS u{tail}")), format!("SELECT {expected}"));
        }
        assert_eq!(
            rw("SELECT u.id, z FROM sa JOIN sb USING (id) AS u JOIN sc ON z = u.id CROSS JOIN LATERAL generate_series(1, u.id) g"),
            "SELECT sa.id AS id, z FROM sa sa JOIN sb sb ON sa.id = sb.id JOIN sc sc ON z = sa.id \
             CROSS JOIN LATERAL generate_series(1, sa.id) g"
        );
        for (sql, code, message) in [
            ("SELECT u.v FROM sa JOIN sb USING (id) AS u", "42703", "column u.v does not exist"),
            ("SELECT 1 FROM sa JOIN sb USING (id) AS sa", "42712", "table name \"sa\" specified more than once"),
        ] {
            assert_eq!(rewrite_statement(sql, &cols).unwrap().unwrap_err(), (code, message.to_string()));
        }
    }

    /// Each branch of a set operation is joined, and the ORDER BY after the
    /// last names the result's columns.
    #[test]
    fn a_set_operations_branches_are_joined() {
        assert_eq!(
            rw("SELECT id FROM sc UNION ALL SELECT id FROM sa JOIN sb USING (id) ORDER BY id"),
            "SELECT id FROM sc UNION ALL SELECT sa.id AS id FROM sa sa JOIN sb sb ON sa.id = sb.id ORDER BY id"
        );
        assert_eq!(
            rw("SELECT id FROM sa JOIN sb USING (id) EXCEPT SELECT id FROM sb WHERE id = 1"),
            "SELECT sa.id AS id FROM sa sa JOIN sb sb ON sa.id = sb.id EXCEPT SELECT id FROM sb WHERE id = 1"
        );
    }

    #[test]
    fn a_joined_writes_sources_are_joined_by_using() {
        let columns = |name: &str| match name {
            "t" => Some(["tid", "v", "n"].map(String::from).to_vec()),
            other => cols(other),
        };
        let write = |sql: &str| rewrite_statement(sql, &columns).unwrap().unwrap();
        let from = "sa sa JOIN sb sb ON sa.id = sb.id AND sa.k = sb.k";
        assert_eq!(
            write("UPDATE t SET n = id + 1, v = 'id' FROM sa JOIN sb USING (id, k) WHERE tid = id AND k > 1"),
            format!("UPDATE t SET n = sa.id + 1, v = 'id' FROM {from} WHERE tid = sa.id AND sa.k > 1")
        );
        assert_eq!(
            write("UPDATE t AS x SET n = 1 FROM sa NATURAL JOIN sb WHERE x.tid = id RETURNING *"),
            format!("UPDATE t AS x SET n = 1 FROM {from} WHERE x.tid = sa.id RETURNING x.*, sa.id AS id, sa.k AS k, sa.v AS v, sb.w AS w")
        );
        assert_eq!(
            write("DELETE FROM t USING sa RIGHT JOIN sb USING (id) WHERE tid = id RETURNING id, w"),
            "DELETE FROM t USING sa sa RIGHT JOIN sb sb ON sa.id = sb.id WHERE tid = sb.id RETURNING sb.id AS id, w"
        );
        assert_eq!(
            write("WITH d AS (DELETE FROM t USING sa JOIN sb USING (id) WHERE tid = id RETURNING tid) SELECT * FROM d"),
            "WITH d AS (DELETE FROM t USING sa sa JOIN sb sb ON sa.id = sb.id WHERE tid = sa.id RETURNING tid) SELECT * FROM d"
        );
        // The target's column of the name: left to be refused as ambiguous.
        let both = write("UPDATE sc SET z = 1 FROM sa JOIN sb USING (id, k) WHERE k = 1");
        assert!(both.ends_with("WHERE k = 1"), "{both}");
        // An assigned column is the target's.
        assert!(write("UPDATE sc SET k = k FROM sa JOIN sb USING (id) WHERE sc.z = id").contains("SET k = k FROM"));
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
