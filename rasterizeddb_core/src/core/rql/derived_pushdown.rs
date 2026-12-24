//! A derived table built only for the rows its statement can use.
//!
//! `FROM (SELECT … FROM big) x` is materialised whole before the statement
//! reads it (`cte::materialize_derived`). Two things a statement says about
//! `x` often decide all but a few of its rows, and both are pushed into its
//! body here, before it is built:
//!
//! - a join to a relation this statement has already materialised, on an
//!   equality: `small s JOIN (SELECT … FROM big) x ON s.id = x.k` builds `x`
//!   for `k IN (the ids of s)`. EF Core's `Take(10)` over a filtered set
//!   joined to a derived table of every variant, or of every image numbered
//!   by `ROW_NUMBER()`, built the whole table (154 ms and 2.3 s on the
//!   pilot's ERP copy) where the ten products' rows took 30 ms;
//! - the statement's own `WHERE x.k IN (…)` / `x.k = …` over literals, which
//!   is also what the first leaves on a derived table nested inside `x`;
//! - any other condition of the statement over columns of `x` and literals
//!   alone (`x.d >= '2026-01-01'`, `x.a = 1 OR x.b = 2`, [`condition`]);
//! - a condition every alternative of which gives a column of `x` a value of
//!   a relation built already (`x.k = w.a OR x.k = ANY (w.list)`,
//!   [`keys_of_term`]), as a recursion's own step joins to its last rows.
//!
//! The predicate is added to the body's `WHERE`, on the expression its
//! output column is, and only where that cannot change which of the body's
//! rows the statement keeps:
//!
//! - the output column must be a plain column of the body's `FROM`;
//! - no `LIMIT`/`OFFSET`/`FETCH`, `DISTINCT ON` or `WINDOW` clause; in a set
//!   operation each branch is asked by itself, and one that cannot take the
//!   condition is built as before; aggregates only under a `GROUP BY` that groups by the column;
//!   every window `PARTITION BY` it (a filter on a partition's key removes
//!   whole partitions, and numbers the rest as before);
//! - the column must be one whose `IN` inside the body compares as the
//!   statement compares it outside: a `uuid`, an integer, a date or text of a real
//!   relation, never `character(n)` (its padded comparison is not text's);
//!   for a join's keys, both sides of one kind, and text only under one
//!   collation on both (a case-insensitive key against a binary column
//!   would be matched by the join and not by the list, or the reverse);
//! - few keys.
//!
//! A ranking the statement reads only the start of (`row_number() OVER (…)
//! AS rn` under `WHERE rn <= 3`, or `AND x.rn = 1` in the join's `ON`) is cut
//! there as well: each partition's first rows are found without sorting it,
//! and only they are built ([`first_rows_only`]).
//!
//! A row the predicate removes could not have joined (or passed the
//! `WHERE`), so the statement's own join and `WHERE`, which still run,
//! decide the same rows. Anything this cannot read is left as written.

use rclite::Arc;

use crate::core::database::Database;
use crate::core::db_type::DbType;
use crate::core::mvcc::transaction::TxId;
use crate::core::rql::join::find_keyword;

/// More join keys than this are not pushed: the list would cost more to
/// read than the rows it saves.
const MAX_KEYS: usize = 256;

fn normal(name: &str) -> String {
    name.chars().filter(|c| !c.is_whitespace() && *c != '"').collect::<String>().to_lowercase()
}

/// Whether `text` is one column reference: `c`, `q.c`, quoted or not.
fn is_column(text: &str) -> bool {
    let t = text.trim();
    !t.is_empty()
        && t.split('.').count() <= 2
        && t.split('.').all(|part| {
            let p = part.trim();
            if p.len() >= 2 && p.starts_with('"') && p.ends_with('"') {
                !p[1..p.len() - 1].contains('"')
            } else {
                !p.is_empty()
                    && p.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_' || b >= 0x80)
                    && !p.as_bytes()[0].is_ascii_digit()
            }
        })
}

/// The top-level clause of `sql` after `keyword` (found at or after
/// `from`), up to the first of `ends` or the end.
fn clause<'a>(sql: &'a str, keyword: &str, from: usize, ends: &[&str]) -> Option<(usize, usize, &'a str)> {
    let at = find_keyword(sql, keyword, from)?;
    let body = at + keyword.len();
    let mut end = sql.trim_end().trim_end_matches(';').len();
    for word in ends {
        if let Some(found) = find_keyword(sql, word, body) {
            end = end.min(found);
        }
    }
    (body <= end).then(|| (body, end, &sql[body..end]))
}

const AFTER_WHERE: &[&str] =
    &["GROUP", "HAVING", "WINDOW", "ORDER", "LIMIT", "OFFSET", "FETCH", "UNION", "INTERSECT", "EXCEPT", "FOR"];

/// The expression the body's output column `column` is, when it is a plain
/// column reference (`c`, `q.c`) and the only output of that name.
fn output_expression(body: &str, column: &str) -> Option<String> {
    if !body.trim_start().get(..6).is_some_and(|h| h.eq_ignore_ascii_case("SELECT")) {
        return None;
    }
    let list = crate::core::rql::cte::select_list_of(body)?;
    let list_body = list_without_distinct(list)?;
    // `SELECT *` or `SELECT t.*`, and nothing else: the column itself, which
    // `body_column_kind` finds in the one relation it can be of, or refuses.
    let whole = list_body.trim();
    if whole == "*" {
        return Some(crate::core::rql::collation::ident(column));
    }
    if let Some(qualifier) = whole.strip_suffix(".*").filter(|q| is_column(q) && !q.contains('.')) {
        return Some(format!("{qualifier}.{}", crate::core::rql::collation::ident(column)));
    }
    let want = normal(column);
    let mut expression: Option<String> = None;
    for item in crate::core::sql_scan::split_top_level(list_body, b',') {
        let (expr, alias) = crate::core::rql::join::split_expr_alias(item.trim());
        let expr = expr.trim();
        let name = match &alias {
            Some(a) => normal(a),
            None if is_column(expr) => normal(expr.rsplit('.').next().unwrap_or(expr)),
            None => continue,
        };
        if name == want {
            // Two outputs of one name: not decided here.
            if expression.is_some() {
                return None;
            }
            expression = Some(expr.to_string());
        }
    }
    expression.filter(|e| is_column(e))
}

/// A select list past its `DISTINCT`; `None` for `DISTINCT ON (…)`.
fn list_without_distinct(list: &str) -> Option<&str> {
    let trimmed = list.trim_start();
    match trimmed.get(..9) {
        Some(h) if h.eq_ignore_ascii_case("DISTINCT ") => {
            let rest = trimmed[9..].trim_start();
            if rest.get(..2).is_some_and(|o| o.eq_ignore_ascii_case("ON")) && rest[2..].trim_start().starts_with('(') {
                return None;
            }
            Some(rest)
        }
        _ => Some(trimmed),
    }
}

/// The expression the body's output column `column` is, when it is a plain
/// column of the body's FROM and a predicate on it may go in the body's
/// WHERE (module docs). `None` otherwise.
pub(crate) fn pushable_expression(body: &str, column: &str) -> Option<String> {
    let expression = output_expression(body, column)?;
    takes_a_condition_on(body, &expression).then_some(expression)
}

/// Whether a predicate on the plain column `expression` of the body's FROM
/// may go in the body's WHERE.
fn takes_a_condition_on(body: &str, expression: &str) -> bool {
    takes_one(body, expression).is_some()
}

fn takes_one(body: &str, expression: &str) -> Option<()> {
    for word in ["LIMIT", "OFFSET", "FETCH", "UNION", "INTERSECT", "EXCEPT", "WINDOW"] {
        if find_keyword(body, word, 0).is_some() {
            return None;
        }
    }
    let list_body = list_without_distinct(crate::core::rql::cte::select_list_of(body)?)?;
    let key = normal(expression);
    // Grouped: only by the column itself.
    let grouped = clause(body, "GROUP", 0, &["HAVING", "WINDOW", "ORDER"]).map(|(_, _, text)| text.to_string());
    match &grouped {
        Some(text) => {
            let by = text.trim_start();
            let by = by.get(..2).filter(|b| b.eq_ignore_ascii_case("BY")).map(|_| &by[2..])?;
            if !crate::core::sql_scan::split_top_level(by, b',').iter().any(|g| normal(g) == key) {
                return None;
            }
        }
        None => {
            // An aggregate with no GROUP BY folds every row: unless each
            // is a window's (checked below).
            // (One of a subquery folds that one's rows.)
            let own = crate::core::rql::correlated::without_subqueries(list_body);
            let aggregates = crate::core::rql::lexer_query::find_aggregate_calls(&own).len();
            if aggregates > 0 && find_word(list_body, "OVER").is_empty() {
                return None;
            }
        }
    }
    // Every window partitions by the column.
    for at in find_word(body, "OVER") {
        let rest = body[at + 4..].trim_start();
        if !rest.starts_with('(') {
            return None;
        }
        let open = body.len() - rest.len();
        let close = crate::core::rql::expr::matching_paren(body, open)?;
        let inside = &body[open + 1..close];
        let (_, _, partition) = clause(inside, "PARTITION", 0, &["ORDER", "ROWS", "RANGE", "GROUPS"])?;
        let by = partition.trim_start();
        let by = by.get(..2).filter(|b| b.eq_ignore_ascii_case("BY")).map(|_| &by[2..])?;
        if !crate::core::sql_scan::split_top_level(by, b',').iter().any(|p| normal(p) == key) {
            return None;
        }
    }
    Some(())
}

/// The byte offsets of the word `word` in `text`, outside quotes, at any
/// depth of its own expressions, and not inside a subquery (`(SELECT …)`,
/// `(WITH …)`), whose words are its own.
fn find_word(text: &str, word: &str) -> Vec<usize> {
    let bytes = text.as_bytes();
    let w = word.as_bytes();
    let mut out = Vec::new();
    let mut i = 0;
    while i < bytes.len() {
        if let Some(end) = crate::core::sql_scan::skip_quoted(bytes, i) {
            i = end.max(i + 1);
            continue;
        }
        if bytes[i] == b'(' {
            let inside = text[i + 1..].trim_start();
            let subquery = ["SELECT", "WITH"].iter().any(|k| {
                inside.get(..k.len()).is_some_and(|h| h.eq_ignore_ascii_case(k))
                    && inside.as_bytes().get(k.len()).is_none_or(|b| !crate::core::sql_scan::is_identifier_byte(*b))
            });
            if subquery {
                match crate::core::rql::expr::matching_paren(text, i) {
                    Some(close) => {
                        i = close + 1;
                        continue;
                    }
                    None => return out,
                }
            }
        }
        let boundary = |k: usize| bytes.get(k).is_none_or(|b| !crate::core::sql_scan::is_identifier_byte(*b));
        if bytes.len() - i >= w.len()
            && bytes[i..i + w.len()].eq_ignore_ascii_case(w)
            && (i == 0 || boundary(i - 1))
            && boundary(i + w.len())
        {
            out.push(i);
            i += w.len();
            continue;
        }
        i += 1;
    }
    out
}

/// `body` with `predicate` ANDed into its top-level WHERE.
pub(crate) fn with_predicate(body: &str, predicate: &str) -> String {
    let trimmed = body.trim_end().trim_end_matches(';');
    match clause(trimmed, "WHERE", 0, AFTER_WHERE) {
        Some((start, end, text)) => {
            format!("{} ({}) AND {} {}", &trimmed[..start], text.trim(), predicate, &trimmed[end..])
        }
        None => {
            let mut at = trimmed.len();
            for word in AFTER_WHERE {
                if let Some(found) = find_keyword(trimmed, word, 0) {
                    at = at.min(found);
                }
            }
            format!("{} WHERE {} {}", trimmed[..at].trim_end(), predicate, &trimmed[at..])
        }
    }
}

/// Whether `list` (an IN list's inside, or one value) holds literals only:
/// quoted strings, numbers, and `CAST('…' AS type)` / `'…'::type` of them.
fn literals_only(list: &str) -> bool {
    let bytes = list.as_bytes();
    let mut i = 0;
    let mut any = false;
    while i < bytes.len() {
        match bytes[i] {
            b'\'' => {
                i = crate::core::sql_scan::quoted_end(bytes, i, b'\'');
                any = true;
            }
            b'0'..=b'9' => {
                any = true;
                i += 1;
            }
            b' ' | b'\t' | b'\n' | b'\r' | b',' | b'.' | b'-' | b'(' | b')' | b':' => i += 1,
            b if b.is_ascii_alphabetic() || b == b'_' => {
                let start = i;
                while i < bytes.len() && (bytes[i].is_ascii_alphanumeric() || bytes[i] == b'_') {
                    i += 1;
                }
                let word = list[start..i].to_ascii_uppercase();
                const TYPES: &[&str] =
                    &["CAST", "AS", "UUID", "TEXT", "INTEGER", "INT", "BIGINT", "SMALLINT", "VARCHAR", "INT4", "INT8", "INT2"];
                if !TYPES.contains(&word.as_str()) {
                    return false;
                }
            }
            _ => return false,
        }
    }
    any
}

/// The WHERE of the SELECT whose FROM holds `after`: not one past a set
/// operator, which is another branch's.
fn own_where(statement: &str, after: usize) -> Option<&str> {
    let (start, _, text) = clause(statement, "WHERE", after, AFTER_WHERE)?;
    let other_branch = ["UNION", "INTERSECT", "EXCEPT"]
        .iter()
        .any(|word| find_keyword(statement, word, after).is_some_and(|at| at < start));
    (!other_branch).then_some(text)
}

/// The statement's own top-level WHERE conjuncts `alias.column IN (literals)`
/// and `alias.column = literal`: (column, the list's SQL).
///
/// `alone`: `alias` is the statement's one FROM item, and a bare column is
/// its.
pub(crate) fn literal_predicates(statement: &str, after: usize, alias: &str, alone: bool) -> Vec<(String, String)> {
    let Some(text) = own_where(statement, after) else { return Vec::new() };
    crate::core::rql::join::split_conjuncts(text).iter().filter_map(|term| literal_term(term, alias, alone)).collect()
}

/// `term` as [`literal_predicates`] gives it, if it is one.
fn literal_term(term: &str, alias: &str, alone: bool) -> Option<(String, String)> {
    let term = term.trim();
    let upper = term.to_ascii_uppercase();
    let (left, list) = if let Some(at) = find_keyword(term, "IN", 0).filter(|_| !upper.contains(" NOT IN")) {
        let rest = term[at + 2..].trim();
        if !(rest.starts_with('(') && rest.ends_with(')')) {
            return None;
        }
        (term[..at].trim(), rest[1..rest.len() - 1].to_string())
    } else {
        let (l, r) = term.split_once('=')?;
        if l.ends_with(['<', '>', '!']) || r.starts_with('=') {
            return None;
        }
        let r = r.trim();
        (l.trim(), quantified(r).map_or_else(|| Some(r.to_string()), literals_of_an_array)?)
    };
    let mine = normal(left).starts_with(&format!("{}.", normal(alias))) || (alone && !left.contains('.') && !is_value_word(left));
    if !is_column(left) || !mine || !literals_only(&list) {
        return None;
    }
    Some((own_name(left), list))
}

/// A column reference's own name, without its qualifier and quotes.
fn own_name(column: &str) -> String {
    column.rsplit('.').next().unwrap_or(column).trim().trim_matches('"').to_string()
}

/// What `ANY (…)` or `SOME (…)`, all of `text`, holds.
fn quantified(text: &str) -> Option<&str> {
    let word = ["ANY", "SOME"].into_iter().find(|w| crate::core::sql_scan::starts_with_keyword(text, w))?;
    let rest = text[word.len()..].trim_start();
    if !rest.starts_with('(') || crate::core::rql::expr::matching_paren(rest, 0) != Some(rest.len() - 1) {
        return None;
    }
    Some(crate::core::sql_scan::without_outer_parentheses(rest[1..rest.len() - 1].trim()))
}

/// The elements of a constant array, `'{1,2}'::int[]` or `ARRAY['a', 'b']`,
/// as the inside of an `IN` list. A NULL among them equals nothing and is left
/// out. `None` for elements that are not plainly numbers, uuids or words, and
/// for those the array's cast makes others of (`ARRAY[1.6]::int[]` holds 2).
fn literals_of_an_array(text: &str) -> Option<String> {
    let (value, cast) = match text.rsplit_once("::") {
        Some((value, cast)) if !cast.contains(['\'', '"']) => (value.trim(), Some(cast.trim().strip_suffix("[]")?.trim().to_ascii_lowercase())),
        _ => (text.trim(), None),
    };
    let whole = match cast.as_deref() {
        None => false,
        Some("smallint" | "integer" | "int" | "bigint" | "int2" | "int4" | "int8" | "oid") => true,
        Some("uuid" | "text" | "varchar" | "character varying") => false,
        Some(_) => return None,
    };
    let is_whole = |e: &str| {
        let digits = e.strip_prefix('-').unwrap_or(e);
        !digits.is_empty() && digits.bytes().all(|b| b.is_ascii_digit())
    };
    if value.len() > 6 && value.as_bytes()[..5].eq_ignore_ascii_case(b"ARRAY") {
        let inside = value[5..].trim_start().strip_prefix('[')?.strip_suffix(']')?;
        let as_cast = |e: &str| {
            let quoted = e.len() > 1 && e.starts_with('\'') && crate::core::sql_scan::quoted_end(e.as_bytes(), 0, b'\'') == e.len();
            if whole { is_whole(e) || (quoted && is_whole(&e[1..e.len() - 1])) } else { quoted }
        };
        let kept = cast.is_none() || crate::core::sql_scan::split_top_level(inside, b',').into_iter().all(|e| as_cast(e.trim()));
        return (kept && !inside.contains(['[', ']'])).then(|| inside.trim().to_string());
    }
    let inside = value.strip_prefix("'{")?.strip_suffix("}'")?;
    let mut out = Vec::new();
    for element in inside.split(',') {
        let element = element.trim();
        if element.eq_ignore_ascii_case("NULL") {
            continue;
        }
        if element.is_empty() || !element.bytes().all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-')) || (whole && !is_whole(element)) {
            return None;
        }
        out.push(if whole { element.to_string() } else { format!("'{element}'") });
    }
    (!out.is_empty()).then(|| out.join(", "))
}

/// Whether `word` is a value written as a bare word, and no column.
fn is_value_word(word: &str) -> bool {
    crate::core::sql_scan::RESERVED_WORDS.iter().any(|w| w.eq_ignore_ascii_case(word))
}

/// Whether the FROM item at `start..end` of `statement` is the only one.
fn stands_alone(statement: &str, start: usize, end: usize) -> bool {
    let before = statement[..start].trim_end();
    let rest = statement[end..].trim_start().trim_end_matches(';').trim_end();
    before.len() >= 4
        && before.as_bytes()[before.len() - 4..].eq_ignore_ascii_case(b"FROM")
        && (rest.is_empty()
            || std::iter::once(&"WHERE").chain(AFTER_WHERE).any(|w| crate::core::sql_scan::starts_with_keyword(rest, w)))
}

/// The literals the FROM item at `start..end` can only be joined on: its
/// column equals another item's (`ON w.id = b.id`, or in the `WHERE`), whose
/// own value the `WHERE` gives (`b.id = 7`). Both columns must compare
/// alike. (its column, the list's SQL, the other column's kind.)
fn literals_through_a_join(statement: &str, start: usize, end: usize, alias: &str, database: &Arc<Database>) -> Vec<(String, String, Kind)> {
    // Its WHERE has a literal for one at all.
    let Some(condition) = own_where(statement, end) else { return Vec::new() };
    if !condition.contains(['=', '(']) {
        return Vec::new();
    }
    let mut out = Vec::new();
    for (label, other, own) in every_equality(statement, start, end, alias) {
        for (column, list) in literal_predicates(statement, end, &label, false) {
            if !column.eq_ignore_ascii_case(&other) {
                continue;
            }
            if let Some(kind) = body_column_kind(statement, &format!("{label}.{other}"), database) {
                out.push((own.clone(), list, kind));
            }
        }
    }
    out
}

/// The `ON` of the join whose right side is at `start..end` of `statement`.
/// `None` when it is not joined so, or the join is one that may keep its
/// unmatched rows (RIGHT, FULL).
fn own_on(statement: &str, start: usize, end: usize) -> Option<&str> {
    let before = statement[..start].trim_end();
    let upper = before.to_ascii_uppercase();
    if !upper.ends_with("JOIN") {
        return None;
    }
    let head = upper[..upper.len() - 4].trim_end();
    let head = head.strip_suffix("OUTER").map(str::trim_end).unwrap_or(head);
    if head.ends_with("RIGHT") || head.ends_with("FULL") || head.ends_with("CROSS") || head.ends_with("NATURAL") {
        return None;
    }
    let rest = &statement[end..];
    let trimmed = rest.trim_start();
    if !trimmed.get(..2).is_some_and(|o| o.eq_ignore_ascii_case("ON"))
        || trimmed.as_bytes().get(2).is_some_and(|b| crate::core::sql_scan::is_identifier_byte(*b))
    {
        return None;
    }
    let on_at = end + (rest.len() - trimmed.len()) + 2;
    let mut stop = statement.trim_end().trim_end_matches(';').len();
    for word in
        ["JOIN", "INNER", "LEFT", "RIGHT", "FULL", "CROSS", "WHERE", "GROUP", "HAVING", "WINDOW", "ORDER", "LIMIT", "OFFSET", "FETCH", "UNION", "INTERSECT", "EXCEPT", "FOR"]
    {
        if let Some(found) = join_word(statement, word, on_at) {
            stop = stop.min(found);
        }
    }
    let condition = statement[on_at..stop].trim();
    // `a RIGHT JOIN b JOIN x ON … ON …`: the second is another join's.
    if find_keyword(condition, "ON", 0).is_some() {
        return None;
    }
    Some(match condition.strip_prefix('(') {
        Some(inner) if crate::core::rql::expr::matching_paren(condition, 0) == Some(condition.len() - 1) => {
            &inner[..inner.len() - 1]
        }
        _ => condition,
    })
}

/// [`find_keyword`], but for the functions `LEFT(…)` and `RIGHT(…)`: a
/// condition cut there would lose what follows it, an `OR` too.
fn join_word(text: &str, word: &str, from: usize) -> Option<usize> {
    let mut at = find_keyword(text, word, from)?;
    while matches!(word, "LEFT" | "RIGHT") && text[at + word.len()..].trim_start().starts_with('(') {
        at = find_keyword(text, word, at + word.len())?;
    }
    Some(at)
}

/// The conditions of the inner joins after `end`, each of which a row of the
/// item before it has to pass.
fn later_inner_ons(statement: &str, end: usize) -> Vec<&str> {
    let stop = AFTER_WHERE
        .iter()
        .chain(std::iter::once(&"WHERE"))
        .filter_map(|word| find_keyword(statement, word, end))
        .min()
        .unwrap_or(statement.trim_end().trim_end_matches(';').len());
    let list = &statement[..stop.max(end)];
    let mut out = Vec::new();
    let mut from = end;
    while let Some(at) = find_keyword(list, "JOIN", from) {
        from = at + 4;
        let kind = list[..at].trim_end();
        let outer = ["LEFT", "RIGHT", "FULL", "OUTER", "CROSS", "NATURAL"]
            .iter()
            .any(|w| kind.len() >= w.len() && kind.as_bytes()[kind.len() - w.len()..].eq_ignore_ascii_case(w.as_bytes()));
        let next = find_keyword(list, "JOIN", from).unwrap_or(list.len());
        if outer {
            continue;
        }
        let Some(on) = find_keyword(list, "ON", from).filter(|on| *on < next) else { continue };
        let end = ["INNER", "LEFT", "RIGHT", "FULL", "CROSS", "NATURAL", "JOIN"]
            .iter()
            .filter_map(|word| join_word(list, word, on + 2))
            .min()
            .unwrap_or(list.len());
        // (`ON a.x = b.x, c`: the list goes on.)
        let condition = crate::core::sql_scan::split_top_level(&list[on + 2..end], b',').into_iter().next().unwrap_or("");
        if find_keyword(condition, "ON", 0).is_none() {
            out.push(crate::core::sql_scan::without_outer_parentheses(condition.trim()));
        }
    }
    out
}

/// The equalities between the item and another one that a row of it has to
/// pass, wherever they are written: [`join_equalities`], the inner joins after
/// it and the `WHERE`.
fn every_equality(statement: &str, start: usize, end: usize, alias: &str) -> Vec<(String, String, String)> {
    let mut out = join_equalities(statement, start, end, alias);
    for condition in later_inner_ons(statement, end) {
        out.extend(equalities_of(condition, alias));
    }
    if let Some(condition) = own_where(statement, end) {
        out.extend(equalities_of(condition, alias));
    }
    out
}

/// The equalities of the derived table's own `ON` ([`own_on`]): (other
/// item's label, its column, the derived table's column).
pub(crate) fn join_equalities(statement: &str, start: usize, end: usize, alias: &str) -> Vec<(String, String, String)> {
    let Some(condition) = own_on(statement, start, end) else { return Vec::new() };
    equalities_of(condition, alias)
}

/// The conjuncts of `condition` that say a column of `alias` equals another
/// item's: (the other's label, its column, `alias`'s column).
fn equalities_of(condition: &str, alias: &str) -> Vec<(String, String, String)> {
    let mine = format!("{}.", normal(alias));
    let mut out = Vec::new();
    for term in crate::core::rql::join::split_conjuncts(condition) {
        let Some((l, r)) = term.split_once('=') else { continue };
        if l.ends_with(['<', '>', '!']) || r.starts_with('=') {
            continue;
        }
        let (l, r) = (l.trim(), r.trim());
        if !is_column(l) || !is_column(r) || !l.contains('.') || !r.contains('.') {
            continue;
        }
        let (other, own) = if normal(r).starts_with(&mine) && !normal(l).starts_with(&mine) {
            (l, r)
        } else if normal(l).starts_with(&mine) && !normal(r).starts_with(&mine) {
            (r, l)
        } else {
            continue;
        };
        let part = |t: &str, k: usize| t.split('.').nth(k).unwrap_or("").trim().trim_matches('"').to_string();
        out.push((part(other, 0), part(other, 1), part(own, 1)));
    }
    out
}

/// 0 until the environment is read, then 1 for on and 2 for off.
static FIRST_ROWS: std::sync::atomic::AtomicU8 = std::sync::atomic::AtomicU8::new(0);

/// On unless the server was started with `RDB_WINDOW_FIRST=0`.
fn first_rows_enabled() -> bool {
    use std::sync::atomic::Ordering;
    match FIRST_ROWS.load(Ordering::Relaxed) {
        1 => true,
        2 => false,
        _ => {
            let on = std::env::var_os("RDB_WINDOW_FIRST").is_none_or(|v| v != "0");
            FIRST_ROWS.store(if on { 1 } else { 2 }, Ordering::Relaxed);
            on
        }
    }
}

/// For a test that runs one statement both ways.
#[doc(hidden)]
pub fn set_first_rows(on: bool) {
    FIRST_ROWS.store(if on { 1 } else { 2 }, std::sync::atomic::Ordering::Relaxed);
}

/// `column <= n`, `column < n`, `column = n` or the same turned around, over
/// a whole number: the column as written, and the largest value it can have.
fn upper_bound(term: &str) -> Option<(String, i64)> {
    let term = term.trim();
    let term = match term.strip_prefix('(') {
        Some(inner) if crate::core::rql::expr::matching_paren(term, 0) == Some(term.len() - 1) => inner[..inner.len() - 1].trim(),
        _ => term,
    };
    let at = term.find(['<', '>', '='])?;
    let width = if term[at + 1..].starts_with(['=', '>']) { 2 } else { 1 };
    let (left, op, right) = (term[..at].trim(), &term[at..at + width], term[at + width..].trim());
    if left.ends_with('!') {
        return None;
    }
    let number = |text: &str| -> Option<i64> {
        let digits = match text.split_once("::") {
            Some((digits, ty)) => {
                let ty = ty.trim().to_ascii_lowercase();
                ["bigint", "integer", "int", "int8", "int4"].contains(&ty.as_str()).then(|| digits.trim())?
            }
            None => text,
        };
        digits.bytes().all(|b| b.is_ascii_digit()).then(|| digits.parse().ok())?
    };
    let (column, op, n) = match (number(left), number(right)) {
        (None, Some(n)) => (left, op, n),
        (Some(n), None) => (right, match op { ">=" => "<=", ">" => "<", "=" => "=", _ => return None }, n),
        _ => return None,
    };
    let most = match op {
        "<=" | "=" => n,
        "<" => n - 1,
        _ => return None,
    };
    is_column(column).then(|| (column.to_string(), most))
}

/// The largest values the statement reads of the columns of the item at
/// `start..end`, from its own WHERE and the item's `ON`.
fn upper_bounds(statement: &str, start: usize, end: usize, alias: &str) -> Vec<(String, i64)> {
    let mine = format!("{}.", normal(alias));
    let mut out = Vec::new();
    let mut read = |text: &str, unqualified: bool| {
        for term in crate::core::rql::join::split_conjuncts(text) {
            let Some((column, most)) = upper_bound(&term) else { continue };
            if normal(&column).starts_with(&mine) || (unqualified && !column.contains('.')) {
                out.push((column.rsplit('.').next().unwrap_or(&column).trim().trim_matches('"').to_string(), most));
            }
        }
    };
    if let Some(text) = own_where(statement, end) {
        // A name with no qualifier is this item's when there is no other.
        let before = statement[..start].trim_end();
        let alone = before.len() >= 4
            && before.as_bytes()[before.len() - 4..].eq_ignore_ascii_case(b"FROM")
            && find_keyword(statement, "WHERE", end).is_some_and(|at| statement[end..at].trim().is_empty());
        read(text, alone);
    }
    if let Some(text) = own_on(statement, start, end) {
        read(text, false);
    }
    out
}

/// `body` with the ranking its output column `column` is cut to its first
/// `most` (`window::first_rows`). `None` when the column is not a ranking by
/// itself, or the body reads its rows in some way that would miss the others
/// (a limit, a set operation, a grouping).
fn with_first_rows(body: &str, column: &str, most: i64) -> Option<String> {
    for word in ["LIMIT", "OFFSET", "FETCH", "FOR", "UNION", "INTERSECT", "EXCEPT", "WINDOW", "GROUP", "HAVING"] {
        if find_keyword(body, word, 0).is_some() {
            return None;
        }
    }
    if !body.trim_start().get(..6).is_some_and(|h| h.eq_ignore_ascii_case("SELECT")) {
        return None;
    }
    let list = list_without_distinct(crate::core::rql::cte::select_list_of(body)?)?;
    let want = normal(column);
    let mut found: Option<String> = None;
    for item in crate::core::sql_scan::split_top_level(list, b',') {
        let (expr, alias) = crate::core::rql::join::split_expr_alias(item.trim());
        let expr = expr.trim();
        let name = match &alias {
            Some(a) => normal(a),
            None => normal(expr.split('(').next().unwrap_or(expr)),
        };
        if name == want {
            if found.is_some() {
                return None;
            }
            found = Some(expr.to_string());
        }
    }
    let expr = found?;
    let open = expr.find('(')?;
    let name = expr[..open].trim();
    if !["row_number", "rank", "dense_rank"].iter().any(|f| name.eq_ignore_ascii_case(f)) {
        return None;
    }
    let rest = expr[open + 1..].trim_start().strip_prefix(')')?.trim_start();
    if !rest.get(..4).is_some_and(|w| w.eq_ignore_ascii_case("OVER")) {
        return None;
    }
    let window = rest[4..].trim_start();
    if !window.starts_with('(') || crate::core::rql::expr::matching_paren(window, 0) != Some(window.len() - 1) {
        return None;
    }
    let inside = window[1..window.len() - 1].trim();
    // `OVER (w …)` builds on a named window; a frame is there already.
    let starts = |word: &str| inside.get(..word.len()).is_some_and(|w| w.eq_ignore_ascii_case(word));
    if !(inside.is_empty() || starts("PARTITION") || starts("ORDER"))
        || ["ROWS", "RANGE", "GROUPS"].iter().any(|w| find_keyword(inside, w, 0).is_some())
        || body.matches(expr.as_str()).count() != 1
    {
        return None;
    }
    let cut = format!("{name}() OVER ({inside} ROWS FIRST {})", most.max(0));
    Some(body.replacen(expr.as_str(), &cut, 1))
}

/// `body`, the item at `start..end` of `statement`, with its rankings cut to
/// the rows the statement reads; `None` when it reads them all.
pub(crate) fn first_rows_only(statement: &str, start: usize, end: usize, body: &str, alias: &str) -> Option<String> {
    if !first_rows_enabled() || find_word(body, "OVER").is_empty() {
        return None;
    }
    upper_bounds(statement, start, end, alias)
        .into_iter()
        .find_map(|(column, most)| with_first_rows(body, &column, most))
}

/// [`first_rows_only`] for a `WITH` body: `statement` is the query after the
/// `WITH`, the body's name in it replaced by `marker`, which nothing else
/// in it spells. Only when that query reads it once, in its own FROM.
pub(crate) fn first_rows_of_with(statement: &str, marker: &str, body: &str) -> Option<String> {
    let (start, end, alias) = with_item(statement, marker)?;
    first_rows_only(statement, start, end, body, &alias)
}

/// The `WITH` body `body` with its first outputs named as the item's column
/// list `names` says (`WITH w (a, b) AS (SELECT x, y …)`), and where its
/// select list ends in it: what follows is the body's own text. `None` where
/// an output is not one item (`*`), or its name is read in the body.
pub(crate) fn with_names(body: &str, names: &[String]) -> Option<(String, usize)> {
    let list = crate::core::rql::cte::select_list_of(body)?;
    let items = crate::core::sql_scan::split_top_level(list_without_distinct(list)?, b',');
    // An `ORDER BY` reads an output's name first.
    if names.len() > items.len()
        || items.iter().any(|item| item.ends_with('*'))
        || ["ORDER", "GROUP"].iter().any(|word| find_keyword(body, word, 0).is_some())
    {
        return None;
    }
    let start = items.first()?.as_ptr() as usize - body.as_ptr() as usize;
    let last = items.last()?;
    let end = last.as_ptr() as usize - body.as_ptr() as usize + last.len();
    let mut out = body[..start].to_string();
    for (n, item) in items.iter().enumerate() {
        if n > 0 {
            out.push_str(", ");
        }
        match names.get(n) {
            Some(name) => {
                let (expression, _) = crate::core::rql::join::split_expr_alias(item);
                out.push_str(&format!("{} AS {}", expression.trim(), crate::core::rql::collation::ident(name)));
            }
            None => out.push_str(item),
        }
    }
    let listed = out.len();
    out.push_str(&body[end..]);
    Some((out, listed))
}

/// The body of a `WITH` item read by its key (`WITH w AS (SELECT * FROM big)
/// SELECT … FROM w WHERE id = 7`) for the rows of that key: the item was
/// copied whole for one of them. `statement` and `marker` as
/// [`first_rows_of_with`] takes them; a use inside a subquery counts too,
/// where its key is the outer row's and the outer `WHERE` gives that.
///
/// Not a body that may answer otherwise for fewer rows (a volatile
/// function's calls are counted), or that locks what it reads: PostgreSQL
/// runs those whole.
pub(crate) fn keyed_with(statement: &str, marker: &str, body: &str, database: &Arc<Database>) -> Option<String> {
    let says = [&b" in"[..], b" between ", b" like ", b" ilike "];
    if !statement.contains(['=', '<', '>']) && !says.iter().any(|w| crate::core::sql_scan::contains_ignore_ascii_case(statement, w)) {
        return None;
    }
    // (A quoted name that is called is not told from a column's there.)
    let quoted_call = memchr::memchr_iter(b'"', body.as_bytes()).any(|at| body[at + 1..].trim_start().starts_with('('));
    if quoted_call || find_keyword(body, "FOR", 0).is_some() || !crate::core::rql::correlated::same_answer(body) {
        return None;
    }
    let (sub, outer) = match with_item(statement, marker) {
        Some(_) => (statement, None),
        // `(SELECT w.v FROM w WHERE w.id = b.id)` in a query over `b`.
        None => {
            if statement.matches(marker).count() > 64 {
                return None;
            }
            let at = statement.find(marker)?;
            let open = opens_around(statement, at)?;
            let close = crate::core::rql::expr::matching_paren(statement, open)?;
            // Its every use is in there.
            if statement[close..].contains(marker) {
                return None;
            }
            (&statement[open + 1..close], Some(close))
        }
    };
    let (start, end, alias) = with_item(sub, marker)?;
    let mut wanted: Vec<(String, String, Option<Kind>)> = literal_predicates(sub, end, &alias, stands_alone(sub, start, end))
        .into_iter()
        .map(|(column, list)| (column, list, None))
        .collect();
    wanted.extend(literals_through_a_join(sub, start, end, &alias, database).into_iter().map(|(c, l, k)| (c, l, Some(k))));
    if let Some(close) = outer {
        wanted.extend(literals_of_the_outer_row(statement, close, sub, end, &alias, database).into_iter().map(|(c, l, k)| (c, l, Some(k))));
    }
    let mut out: Option<String> = None;
    for (column, list, kind) in wanted {
        let current = out.as_deref().unwrap_or(body);
        if let Some(next) = with_literals(current, &column, &list, kind, database) {
            #[cfg(test)]
            test_hooks::record(&format!("{alias}:with"), 1);
            out = Some(next);
        }
    }
    if let Some(next) = with_conditions(sub, start, end, &alias, out.as_deref().unwrap_or(body), database) {
        #[cfg(test)]
        test_hooks::record(&format!("{alias}:with"), 1);
        out = Some(next);
    }
    out
}

/// The literals a subquery's FROM item `alias` can only be read by, where
/// the subquery (`sub`, closed at `close` of `statement`) compares its column
/// with one of the outer row, whose value the outer `WHERE` gives.
fn literals_of_the_outer_row(
    statement: &str,
    close: usize,
    sub: &str,
    end: usize,
    alias: &str,
    database: &Arc<Database>,
) -> Vec<(String, String, Kind)> {
    // Which branch's row it would be is not told here.
    let branches = |text: &str| ["UNION", "INTERSECT", "EXCEPT"].iter().any(|word| find_keyword(text, word, 0).is_some());
    let mut out = Vec::new();
    let Some(condition) = own_where(sub, end) else { return out };
    let (Some(from), Some((own_from_end, _))) =
        (find_keyword(statement, "FROM", 0), clause(sub, "FROM", 0, &["WHERE"]).map(|(_, at, text)| (at, text)))
    else {
        return out;
    };
    let Some(where_at) = find_keyword(statement, "WHERE", from) else { return out };
    // One in the FROM list reads no row of it.
    if (from < close && close < where_at) || branches(statement) || branches(sub) {
        return out;
    }
    let own = crate::core::rql::lateral::items_before(sub, own_from_end);
    for (label, other, column) in equalities_of(condition, alias) {
        if own.iter().any(|(name, _)| normal(name) == normal(&label)) {
            continue;
        }
        for (named, list) in literal_predicates(statement, from, &label, false) {
            if named.eq_ignore_ascii_case(&other)
                && let Some(kind) = body_column_kind(statement, &format!("{label}.{other}"), database)
            {
                out.push((column.clone(), list, kind));
            }
        }
    }
    out
}

/// `body` with `column IN (list)` on its output `column` in its WHERE
/// (module docs). `wanted`: the kind the list's values compare as outside (a
/// join's key column); `None` for the statement's own literals, which
/// compare with the column as they did.
fn with_literals(body: &str, column: &str, list: &str, wanted: Option<Kind>, database: &Arc<Database>) -> Option<String> {
    if wanted.is_some_and(|w| column_kind(body, column, database) != Some(w)) {
        return None;
    }
    // A quoted value has the type of what it is compared with, which over a
    // set operation is the branches' together and not the one's it goes into.
    let exact = wanted.is_some() || !list.contains('\'');
    with_condition(body, &[column.to_string()], exact, &kind_of, database, &|column| format!("{} IN ({list})", column[0]))
}

/// The kind of the body's output `column`, where a predicate on it may go in
/// the body.
fn column_kind(body: &str, column: &str, database: &Arc<Database>) -> Option<Kind> {
    if !is_a_set_operation(body) {
        return body_column_kind(body, &pushable_expression(body, column)?, database);
    }
    places_of(body, &[column.to_string()], true, &kind_of, database).map(|(_, kinds)| kinds[0])
}

fn is_a_set_operation(body: &str) -> bool {
    ["UNION", "INTERSECT", "EXCEPT"].iter().any(|word| find_keyword(body, word, 0).is_some())
}

/// What tells how a column compares; `None` for one no predicate is moved
/// onto.
type Compares<'a, T> = &'a dyn Fn(&crate::core::row::schema::SchemaField, &[crate::core::row::schema::SchemaField]) -> Option<T>;

/// `body` with the predicate `make` writes over its output `columns` in its
/// WHERE: in each branch's of a set operation that can take it. A row of a
/// branch that cannot is removed by the statement's own condition, as before.
fn with_condition<T: PartialEq + Clone>(
    body: &str,
    columns: &[String],
    exact: bool,
    compares: Compares<'_, T>,
    database: &Arc<Database>,
    make: &dyn Fn(&[String]) -> String,
) -> Option<String> {
    if !is_a_set_operation(body) {
        let mut expressions = Vec::with_capacity(columns.len());
        for column in columns {
            let expression = pushable_expression(body, column)?;
            of_body_column(body, &expression, database, compares)?;
            expressions.push(expression);
        }
        return Some(with_predicate(body, &make(&expressions)));
    }
    let (places, _) = places_of(body, columns, exact, compares, database)?;
    let mut out = body.to_string();
    // From the last one, so that the places of those before it stay.
    for ((start, end), expressions) in places.into_iter().rev() {
        let branch = with_predicate(&body[start..end], &make(&expressions));
        out.replace_range(start..end, &branch);
    }
    Some(out)
}

/// A branch of a set operation, and what it calls the columns asked for.
type Place = ((usize, usize), Vec<String>);

/// The branches of the set operation `body` that take a predicate on its
/// output `columns`, and how each column compares: alike in every branch that
/// has a column there, or `None`. `exact`: the predicate asks for values of
/// the column's own type.
fn places_of<T: PartialEq + Clone>(
    body: &str,
    columns: &[String],
    exact: bool,
    compares: Compares<'_, T>,
    database: &Arc<Database>,
) -> Option<(Vec<Place>, Vec<T>)> {
    let mut leaves = Vec::new();
    branches_of(body, 0, true, &mut leaves);
    let (first, last, _) = *leaves.first()?;
    // Named by the first branch, and the others' by their places.
    let names = outputs(&body[first..last], database)?;
    let mut at = Vec::with_capacity(columns.len());
    for column in columns {
        let want = normal(column);
        let mut found = (0..names.len()).filter(|n| names[*n].0 == want);
        at.push(found.next()?);
        if found.next().is_some() {
            return None;
        }
    }
    let mut kinds: Vec<Option<T>> = vec![None; columns.len()];
    let mut places = Vec::new();
    for (start, end, open) in leaves {
        let branch = &body[start..end];
        // One whose columns are not known may have any type there.
        let own = outputs(branch, database)?;
        let mut expressions = Vec::with_capacity(columns.len());
        for (kind, n) in kinds.iter_mut().zip(&at) {
            // A constant or an expression: that branch is not narrowed, and
            // the others only by exact values, which compare the same as the
            // type the branches have together.
            let Some(expression) = &own.get(*n)?.1 else {
                if exact {
                    continue;
                }
                return None;
            };
            let here = of_body_column(branch, expression, database, compares)?;
            if kind.as_ref().is_some_and(|k| *k != here) {
                return None;
            }
            *kind = Some(here);
            expressions.push(expression.clone());
        }
        if open && expressions.len() == columns.len() && expressions.iter().all(|e| takes_a_condition_on(branch, e)) {
            places.push(((start, end), expressions));
        }
    }
    let kinds = kinds.into_iter().collect::<Option<Vec<T>>>()?;
    (!places.is_empty()).then_some((places, kinds))
}

/// The queries `text` puts together, each one's place in the whole (`text`
/// starts at `base` of it), and whether no `LIMIT` over several of them stands
/// between it and the whole.
fn branches_of(text: &str, base: usize, open: bool, out: &mut Vec<(usize, usize, bool)>) {
    crate::core::stack_limit::must();
    let inner = crate::core::sql_scan::without_outer_parentheses(text);
    let base = base + (inner.as_ptr() as usize - text.as_ptr() as usize);
    if !is_a_set_operation(inner) {
        out.push((base, base + inner.len(), open));
        return;
    }
    let open = open && ["LIMIT", "OFFSET", "FETCH"].iter().all(|word| find_keyword(inner, word, 0).is_none());
    for (start, end) in crate::core::rql::executor::set_op_branch_spans(inner) {
        branches_of(&inner[start..end], base + start, open, out);
    }
}

/// The columns a `SELECT` answers: each one's name, and what it is where that
/// is a plain column of its FROM. `None` where they cannot be told.
fn outputs(select: &str, database: &Arc<Database>) -> Option<Vec<(String, Option<String>)>> {
    if !crate::core::sql_scan::starts_with_keyword(select.trim_start(), "SELECT") {
        return None;
    }
    let list = list_without_distinct(crate::core::rql::cte::select_list_of(select)?)?.trim();
    if list == "*" || list.ends_with(".*") {
        let qualifier = list.strip_suffix(".*");
        let items = crate::core::rql::lateral::items_before(select, crate::core::rql::lateral::clause_end_of_from(select));
        let relation = match (qualifier, items.as_slice()) {
            (None, [(_, only)]) => only,
            (Some(q), _) if is_column(q) => &items.iter().find(|(alias, _)| normal(alias) == normal(q))?.1,
            _ => return None,
        };
        let view = database.schema_view(relation.trim().trim_matches('"'))?;
        let own = |name: &str| match qualifier {
            Some(q) => format!("{q}.{}", crate::core::rql::collation::ident(name)),
            None => crate::core::rql::collation::ident(name),
        };
        return Some(
            view.schema()
                .fields
                .iter()
                .filter(|f| !f.is_deleted && !crate::core::rql::nullable::is_hidden(&f.name))
                .map(|f| (normal(&f.name), Some(own(&f.name))))
                .collect(),
        );
    }
    let mut out = Vec::new();
    for item in crate::core::sql_scan::split_top_level(list, b',') {
        if item.trim_end().ends_with('*') {
            return None;
        }
        let (expression, alias) = crate::core::rql::join::split_expr_alias(item.trim());
        let expression = expression.trim();
        let plain = is_column(expression) && !is_value_word(expression);
        let name = match &alias {
            Some(alias) => normal(alias),
            None if plain => normal(expression.rsplit('.').next().unwrap_or(expression)),
            None => String::new(),
        };
        out.push((name, plain.then(|| expression.to_string())));
    }
    Some(out)
}

/// A term of the statement's condition over columns of one FROM item and
/// literals alone: the columns, and where each stands in the text.
struct Condition {
    text: String,
    columns: Vec<String>,
    places: Vec<(usize, usize, usize)>,
}

impl Condition {
    /// The term with `expressions` for its columns.
    fn over(&self, expressions: &[String]) -> String {
        let mut out = String::with_capacity(self.text.len() + 16);
        out.push('(');
        let mut copied = 0;
        for &(start, end, column) in &self.places {
            out.push_str(&self.text[copied..start]);
            out.push_str(&expressions[column]);
            copied = end;
        }
        out.push_str(&self.text[copied..]);
        out.push(')');
        out
    }
}

/// `term` read as a [`Condition`] over `alias` (`alone`: as
/// [`literal_predicates`] takes it).
///
/// Comparisons, `IN`, `BETWEEN` and `LIKE` of columns with literals, under
/// `AND`, `OR` and `NOT`, and nothing else. None of it can fail for one row
/// and not another, and a row of NULLs passes only what every row passes, so
/// an outer join that has no row of the item in place of one removed gives the
/// statement no new row. (`IS NULL` is not among them for that.)
fn condition(term: &str, alias: &str, alone: bool) -> Option<Condition> {
    use crate::core::rql::whole_rows::{Kind as Token, Text};
    const WORDS: &[&str] = &["AND", "OR", "NOT", "IN", "BETWEEN", "LIKE", "ILIKE", "TRUE", "FALSE"];
    const TYPES: &[&str] = &[
        "uuid", "text", "varchar", "smallint", "integer", "int", "bigint", "int2", "int4", "int8", "numeric", "real", "float4",
        "float8", "boolean", "bool", "date", "timestamp", "timestamptz",
    ];
    let term = term.trim();
    let t = Text::new(term)?;
    let literal = |i: usize| t.kind(i) == Some(Token::Other) && t.text(i).starts_with(|c: char| c == '\'' || c.is_ascii_digit());
    let mut columns: Vec<String> = Vec::new();
    let mut places = Vec::new();
    let mut i = 0;
    while i < t.t.len() {
        match t.kind(i)? {
            Token::Comma | Token::Close => {}
            Token::Open if t.text(i) == "(" => {}
            // `1.5`
            Token::Dot if i > 0 && literal(i - 1) && literal(i + 1) => {}
            Token::Other if literal(i) => {}
            Token::Other if matches!(t.text(i), "=" | "<" | ">" | "!") => {}
            // A sign, not an operator between two values.
            Token::Other
                if t.text(i) == "-" && literal(i + 1) && !t.text(i + 1).starts_with('\'') && i > 0 && {
                    matches!(t.text(i - 1), "=" | "<" | ">" | "(" | ",") || t.is_any(i - 1, WORDS)
                } => {}
            // `'2026-01-01'::date`
            Token::Other if t.text(i) == ":" && t.text(i + 1) == ":" => {
                if i == 0 || !literal(i - 1) || !t.is_any(i + 2, TYPES) || t.paren(i + 3) || t.text(i + 3) == "[" {
                    return None;
                }
                i += 2;
            }
            // `CAST('2026-01-01' AS date)`
            Token::Word if t.is(i, "CAST") && t.paren(i + 1) => {
                if !(literal(i + 2) && t.is(i + 3, "AS") && t.is_any(i + 4, TYPES) && t.t[i + 1].mate == i + 5) {
                    return None;
                }
                i += 5;
            }
            Token::Word if t.is_any(i, WORDS) => {}
            Token::Word | Token::Quoted => {
                let first = i;
                if t.kind(i + 1) == Some(Token::Dot) {
                    if normal(t.text(i)) != normal(alias) {
                        return None;
                    }
                    i += 2;
                } else if !alone || (t.kind(i) == Some(Token::Word) && is_value_word(t.text(i))) {
                    return None;
                }
                // A call, a typed literal, a longer name.
                if !matches!(t.kind(i), Some(Token::Word | Token::Quoted)) || t.paren(i + 1) || t.kind(i + 1) == Some(Token::Dot) || literal(i + 1) {
                    return None;
                }
                let name = t.text(i).trim_matches('"').to_string();
                let column = columns.iter().position(|c| *c == name).unwrap_or_else(|| {
                    columns.push(name);
                    columns.len() - 1
                });
                places.push((t.t[first].start, t.t[i].end, column));
            }
            _ => return None,
        }
        i += 1;
    }
    // One cut short is no condition.
    let last = t.t.len().checked_sub(1)?;
    let ends = literal(last)
        || matches!(t.kind(last), Some(Token::Close | Token::Quoted))
        || (t.kind(last) == Some(Token::Word) && !(t.is_any(last, WORDS) && !t.is_any(last, &["TRUE", "FALSE"])));
    (ends && !columns.is_empty()).then(|| Condition { text: term.to_string(), columns, places })
}

/// How a column compares with literals, for [`condition`]: its type.
/// `None` for a type whose values its comparison does not tell.
fn compares_with_literals(
    field: &crate::core::row::schema::SchemaField,
    fields: &[crate::core::row::schema::SchemaField],
) -> Option<DbType> {
    let settled = kind_of(field, fields).is_some()
        || matches!(field.db_type, DbType::BOOL | DbType::F32 | DbType::F64 | DbType::DECIMAL | DbType::DATE | DbType::DATETIME);
    // (Under a collation that takes `a` and `A` for one, a group keeps one of
    // them, and `LIKE` may tell them apart.)
    let strength = crate::core::rql::collation::of(&field.name, fields);
    (settled && strength == crate::core::rql::collation::Strength::Binary).then(|| field.db_type.clone())
}

/// `body` with the terms of the statement's condition over it alone
/// ([`condition`]) in its WHERE, but those `IN` lists of literals already are.
fn with_conditions(statement: &str, start: usize, end: usize, alias: &str, body: &str, database: &Arc<Database>) -> Option<String> {
    let mut out: Option<String> = None;
    let mut take = |text: &str, alone: bool, in_where: bool| {
        for term in crate::core::rql::join::split_conjuncts(text) {
            let current = out.as_deref().unwrap_or(body);
            if in_where && literal_term(&term, alias, alone).is_some_and(|(column, _)| column_kind(current, &column, database).is_some()) {
                continue;
            }
            let Some(read) = condition(&term, alias, alone) else { continue };
            if let Some(next) =
                with_condition(current, &read.columns, false, &compares_with_literals, database, &|expressions| read.over(expressions))
            {
                out = Some(next);
            }
        }
    };
    if let Some(text) = own_where(statement, end) {
        take(text, stands_alone(statement, start, end), true);
    }
    if let Some(text) = own_on(statement, start, end) {
        take(text, false, false);
    }
    out
}

/// What gives a column of the derived table its value.
#[derive(Debug, Clone, PartialEq)]
enum Source {
    /// Literals, as an `IN` list holds them.
    Literals(String),
    /// A column of another item: its label and name.
    Column(String, String),
    /// An element of an array column of another item.
    Elements(String, String),
}

/// `x.k = w.a`, or alternatives each of which says such a thing of the same
/// column of `alias` (`(w.a IS NOT NULL AND x.k = w.a) OR x.k = ANY (w.list)`):
/// the column, and what gives it its value.
fn keys_of_term(term: &str, alias: &str) -> Option<(String, Vec<Source>)> {
    crate::core::stack_limit::must();
    let term = crate::core::sql_scan::without_outer_parentheses(term.trim());
    // An `OR` inside a CASE is that one's.
    if !find_word(term, "CASE").is_empty() {
        return None;
    }
    let mut parts = Vec::new();
    let mut from = 0;
    while let Some(at) = find_keyword(term, "OR", from) {
        parts.push(&term[from..at]);
        from = at + 2;
    }
    if parts.is_empty() {
        return source_of(term, alias, None).map(|(column, source)| (column, vec![source]));
    }
    parts.push(&term[from..]);
    let mut own: Option<String> = None;
    let mut out = Vec::new();
    for part in parts {
        let part = crate::core::sql_scan::without_outer_parentheses(part.trim());
        let (column, sources) = if find_keyword(part, "OR", 0).is_some() {
            keys_of_term(part, alias)?
        } else {
            let terms = crate::core::rql::join::split_conjuncts(part);
            let (column, source) = terms.iter().find_map(|t| source_of(t, alias, own.as_deref()))?;
            (column, vec![source])
        };
        if own.get_or_insert_with(|| column.clone()).as_str() != column {
            return None;
        }
        out.extend(sources);
    }
    Some((own?, out))
}

/// What `term` says a column of `alias` equals (`wanted`: that column).
fn source_of(term: &str, alias: &str, wanted: Option<&str>) -> Option<(String, Source)> {
    let term = crate::core::sql_scan::without_outer_parentheses(term.trim());
    let (column, source) = if let Some((column, list)) = literal_term(term, alias, false) {
        (column, Source::Literals(list))
    } else if let Some((label, other, own)) = equalities_of(term, alias).into_iter().next() {
        (own, Source::Column(label, other))
    } else {
        let (left, right) = term.split_once('=')?;
        let (left, array) = (left.trim(), quantified(right.trim())?);
        if !is_column(left) || !normal(left).starts_with(&format!("{}.", normal(alias))) || !is_column(array) {
            return None;
        }
        let (label, other) = array.split_once('.')?;
        (own_name(left), Source::Elements(label.trim().trim_matches('"').to_string(), own_name(other)))
    };
    wanted.is_none_or(|w| w == column).then_some((column, source))
}

/// The values of `source` as literals of `kind`, or `None` where they are too
/// many, not to be read cheaply, or compare otherwise. `items`: the relations
/// of the statement's FROM by their labels.
async fn values_of(
    source: &Source,
    kind: Kind,
    statement: &str,
    items: &[(String, String)],
    database: &Arc<Database>,
    tx: TxId,
) -> Option<Vec<String>> {
    let (label, column, elements) = match source {
        Source::Literals(list) => return Some(crate::core::sql_scan::split_top_level(list, b',').into_iter().map(str::to_string).collect()),
        Source::Column(label, column) => (label, column, false),
        Source::Elements(label, column) => (label, column, true),
    };
    let mut named = items.iter().filter(|(alias, _)| normal(alias) == normal(label));
    let relation = named.next()?.1.trim();
    if named.next().is_some() {
        return None;
    }
    let field = {
        let view = database.schema_view(relation.trim_matches('"'))?;
        let fields = &view.schema().fields;
        let field = fields.iter().find(|f| !f.is_deleted && f.name.eq_ignore_ascii_case(column))?;
        if !elements && kind_of(field, fields) != Some(kind) {
            return None;
        }
        field.clone()
    };
    let name = crate::core::rql::collation::ident(&field.name);
    if relation.contains('.') {
        return None;
    }
    let relation = crate::core::rql::collation::ident(relation.trim_matches('"'));
    let query = if relation.trim_matches('"').starts_with(crate::core::rql::cte::TEMP_TABLE_PREFIX) {
        // A relation built for this statement.
        format!("SELECT DISTINCT {name}::text FROM {relation} LIMIT {}", MAX_KEYS + 1)
    } else {
        // A table, where the statement gives an indexed column of it a value:
        // its few rows of that value, read once more. (Rows that are locked are
        // read again when they are, and may have another value then.)
        if !crate::core::sql_scan::starts_with_keyword(statement.trim_start(), "SELECT") || find_keyword(statement, "FOR", 0).is_some() {
            return None;
        }
        let from = find_keyword(statement, "FROM", 0)?;
        let predicates = literal_predicates(statement, from, label, false);
        {
            let view = database.schema_view(relation.trim_matches('"'))?;
            if !predicates.iter().any(|(column, _)| leads_an_index(view.schema(), column)) {
                return None;
            }
        }
        let given: Vec<String> = predicates
            .into_iter()
            .map(|(column, list)| format!("{} IN ({list})", crate::core::rql::collation::ident(&column)))
            .collect();
        if elements || given.is_empty() {
            return None;
        }
        format!("SELECT DISTINCT {name}::text FROM {relation} WHERE {} LIMIT {}", given.join(" AND "), MAX_KEYS + 1)
    };
    let rows = crate::core::rql::lateral::text_rows(&query, 1, database, tx).await.ok()?;
    if rows.len() > MAX_KEYS {
        return None;
    }
    let mut out = Vec::new();
    // A NULL equals nothing.
    for text in rows.iter().filter_map(|row| row.first().cloned().flatten()) {
        if !elements {
            out.push(key_literal(&field.db_type, &text)?);
            continue;
        }
        let ty = match kind {
            Kind::Integer => DbType::I64,
            Kind::Uuid => DbType::UUID,
            Kind::Text(_) | Kind::Date => return None,
        };
        for element in text.strip_prefix('{')?.strip_suffix('}')?.split(',').filter(|e| !e.is_empty() && *e != "NULL") {
            if !element.bytes().all(|b| b.is_ascii_hexdigit() || b == b'-') {
                return None;
            }
            out.push(key_literal(&ty, element)?);
        }
    }
    Some(out)
}

/// Whether rows are found by a value of `column` without reading them all.
fn leads_an_index(schema: &crate::core::row::schema::TableSchema, column: &str) -> bool {
    let Some(field) = schema.fields.iter().find(|f| !f.is_deleted && f.name.eq_ignore_ascii_case(column)) else { return false };
    let leads = |columns: &[String]| columns.first().is_some_and(|c| c.eq_ignore_ascii_case(&field.name));
    field.is_unique
        || crate::core::rql::unique_key::primary_key_of(schema).is_some_and(|k| leads(&k.columns))
        || schema.unique_keys.iter().any(|k| !k.is_deleted && k.predicate.is_none() && leads(&k.columns))
        || schema.secondary_indexes.iter().any(|i| !i.is_deleted && i.columns.first().is_some_and(|c| u64::from(*c) == field.write_order))
}

/// The parenthesis around `at` that is open at `text`'s own level, where no
/// other one is open inside it.
fn opens_around(text: &str, at: usize) -> Option<usize> {
    let bytes = text.as_bytes();
    let mut open: Vec<usize> = Vec::new();
    let mut i = 0;
    while i < at {
        if let Some(end) = crate::core::sql_scan::skip_quoted(bytes, i) {
            i = end.max(i + 1);
            continue;
        }
        match bytes[i] {
            b'(' => open.push(i),
            b')' => {
                open.pop();
            }
            _ => {}
        }
        i += 1;
    }
    match open.as_slice() {
        [only] => Some(*only),
        _ => None,
    }
}

/// Where `statement`, a SELECT, reads the relation `marker`, if it reads it
/// once and in its own FROM: its place with its alias, and the name its
/// columns are qualified by.
fn with_item(statement: &str, marker: &str) -> Option<(usize, usize, String)> {
    if !statement.trim_start().get(..6).is_some_and(|h| h.eq_ignore_ascii_case("SELECT")) {
        return None;
    }
    let mut uses = statement.match_indices(marker).map(|(at, _)| at).filter(|at| !statement[at + marker.len()..].starts_with('.'));
    let start = uses.next()?;
    if uses.next().is_some() {
        return None;
    }
    let own = ["FROM", "JOIN"].iter().any(|word| {
        let mut from = 0;
        while let Some(at) = find_keyword(statement, word, from) {
            from = at + word.len();
            if statement[from..].len() - statement[from..].trim_start().len() + from == start {
                return true;
            }
        }
        false
    });
    if !own {
        return None;
    }
    // `r`, `r x`, `r AS x`.
    let mut end = start + marker.len();
    let mut alias = marker.to_string();
    let tail = &statement[end..];
    let words: Vec<&str> = tail.split_whitespace().take(2).collect();
    let named = match words.as_slice() {
        [first, second, ..] if first.eq_ignore_ascii_case("AS") => Some(*second),
        [first, ..] if !AFTER_ITEM.iter().any(|w| first.eq_ignore_ascii_case(w)) => Some(*first),
        _ => None,
    };
    if let Some(name) = named {
        if !is_column(name) || name.contains('.') {
            return None;
        }
        end += tail.find(name)? + name.len();
        alias = name.trim_matches('"').to_string();
    }
    Some((start, end, alias))
}

/// The words that can follow a FROM item with no alias.
const AFTER_ITEM: &[&str] = &[
    "WHERE", "GROUP", "HAVING", "WINDOW", "ORDER", "LIMIT", "OFFSET", "FETCH", "UNION", "INTERSECT", "EXCEPT", "FOR", "ON",
    "USING", "JOIN", "INNER", "LEFT", "RIGHT", "FULL", "CROSS", "NATURAL", "TABLESAMPLE",
];

/// How a column compares, for deciding whether a predicate moved onto it
/// compares as it did where it was written.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Kind {
    Uuid,
    Integer,
    Date,
    /// Text that is not `character(n)`, under its collation's strength.
    Text(crate::core::rql::collation::Strength),
}

/// The kind of `field` among its relation's `fields`; `None` for a type a
/// predicate is not moved onto.
fn kind_of(field: &crate::core::row::schema::SchemaField, fields: &[crate::core::row::schema::SchemaField]) -> Option<Kind> {
    use crate::core::rql::type_modifier::TextTypmod;
    match field.db_type {
        DbType::UUID => Some(Kind::Uuid),
        DbType::DATE => Some(Kind::Date),
        DbType::I8 | DbType::I16 | DbType::I32 | DbType::I64 | DbType::U8 | DbType::U16 | DbType::U32 => Some(Kind::Integer),
        DbType::STRING if !field.json_text && !matches!(field.text_typmod(), Some(TextTypmod::Bpchar(_))) => {
            Some(Kind::Text(crate::core::rql::collation::of(&field.name, fields)))
        }
        _ => None,
    }
}

/// The kind of the body's column `expression` (`c`, `q.c`), read from the
/// relation of the body's FROM it belongs to; `None` when that is not a
/// relation with a schema (a derived table, a function), or the name is
/// one two items could have.
pub(crate) fn body_column_kind(body: &str, expression: &str, database: &Arc<Database>) -> Option<Kind> {
    of_body_column(body, expression, database, &kind_of)
}

/// What `read` says of the field the body's column `expression` is
/// ([`body_column_kind`]).
fn of_body_column<T>(body: &str, expression: &str, database: &Arc<Database>, read: Compares<'_, T>) -> Option<T> {
    let (_, from_end, _) = clause(body, "FROM", 0, &["WHERE", "GROUP", "HAVING", "WINDOW", "ORDER"])?;
    let items = crate::core::rql::lateral::items_before(body, from_end);
    let (qualifier, column) = match expression.rsplit_once('.') {
        Some((q, c)) => (Some(normal(q)), c.trim().trim_matches('"').to_string()),
        None => (None, expression.trim().trim_matches('"').to_string()),
    };
    let relation = match &qualifier {
        Some(q) => items.iter().find(|(alias, _)| normal(alias) == *q).map(|(_, r)| r.clone())?,
        None => match items.as_slice() {
            [(_, only)] => only.clone(),
            _ => return None,
        },
    };
    // A derived table of the body's own: the kind of the column its output
    // is, inside it (its copy keeps a plain column's type and collation).
    let trimmed = relation.trim();
    if trimmed.starts_with('(') && trimmed.ends_with(')') {
        let inner = &trimmed[1..trimmed.len() - 1];
        let expression = output_expression(inner, &column)?;
        return of_body_column(inner, &expression, database, read);
    }
    let view = database.schema_view(trimmed.trim_matches('"'))?;
    let fields = &view.schema().fields;
    let field = fields.iter().find(|f| !f.is_deleted && f.name.eq_ignore_ascii_case(&column))?;
    read(field, fields)
}

/// A join key's text as the literal it is compared as, for the exact
/// types whose text reads back as the same value: a quoted `uuid` or text,
/// an integer's digits, a date. `None` for any other type, or a text that is not
/// one of its values.
fn key_literal(ty: &DbType, text: &str) -> Option<String> {
    match ty {
        DbType::UUID | DbType::STRING => Some(crate::core::value_codec::quote_sql(text)),
        // (As every `DateStyle` reads it: `2026-01-31`.)
        DbType::DATE => {
            let b = text.as_bytes();
            let iso = b.len() == 10 && b.iter().enumerate().all(|(i, c)| if i == 4 || i == 7 { *c == b'-' } else { c.is_ascii_digit() });
            iso.then(|| crate::core::value_codec::quote_sql(text))
        }
        DbType::I8 | DbType::I16 | DbType::I32 | DbType::I64 | DbType::U8 | DbType::U16 | DbType::U32 => {
            let digits = text.strip_prefix('-').unwrap_or(text);
            (!digits.is_empty() && digits.bytes().all(|b| b.is_ascii_digit())).then(|| text.to_string())
        }
        _ => None,
    }
}

/// The derived table `body` (aliased `alias`, at `start..end` of
/// `statement`) with what the statement says about it pushed into its
/// WHERE (module docs); `None` when nothing is.
///
/// `built` names the relations this statement has materialised so far: a
/// join key is read only from one of those.
pub(crate) async fn narrowed(
    statement: &str,
    start: usize,
    end: usize,
    body: &str,
    alias: &str,
    built: &[String],
    database: &Arc<Database>,
    tx: TxId,
) -> Option<String> {
    let mut out: Option<String> = None;
    let push = |current: &str, column: &str, list: &str, wanted: Option<Kind>| with_literals(current, column, list, wanted, database);
    for (column, list) in literal_predicates(statement, end, alias, stands_alone(statement, start, end)) {
        let current = out.as_deref().unwrap_or(body).to_string();
        if let Some(next) = push(&current, &column, &list, None) {
            #[cfg(test)]
            test_hooks::record(&format!("{alias}:where"), 1);
            out = Some(next);
        }
    }
    for (column, list, kind) in literals_through_a_join(statement, start, end, alias, database) {
        let current = out.as_deref().unwrap_or(body).to_string();
        if let Some(next) = push(&current, &column, &list, Some(kind)) {
            out = Some(next);
        }
    }
    let equalities = join_equalities(statement, start, end, alias);
    if !equalities.is_empty() {
        let items = crate::core::rql::lateral::items_before(statement, start);
        for (label, other_column, own_column) in equalities {
            let Some((_, relation)) = items.iter().find(|(a, _)| normal(a) == normal(&label)) else { continue };
            let relation = relation.trim_matches('"');
            if !built.iter().any(|b| b == relation) {
                continue;
            }
            let current = out.as_deref().unwrap_or(body).to_string();
            let Some(view) = database.schema_view(relation) else { continue };
            let key_fields = &view.schema().fields;
            let Some(field) = key_fields.iter().find(|f| !f.is_deleted && f.name.eq_ignore_ascii_case(&other_column)).cloned()
            else {
                continue;
            };
            // Decided before the keys are read: nothing is, for a body
            // that cannot take them, or whose column compares otherwise
            // than the key does.
            let Some(key_kind) = kind_of(&field, key_fields) else { continue };
            if column_kind(&current, &own_column, database) != Some(key_kind) {
                continue;
            }
            let quoted = crate::core::rql::collation::ident(&field.name);
            let keys = crate::core::rql::lateral::text_rows(
                &format!("SELECT DISTINCT {quoted}::text FROM {relation}"),
                1,
                database,
                tx,
            )
            .await
            .ok()?;
            if keys.len() > MAX_KEYS {
                continue;
            }
            // A NULL key joins nothing.
            let texts: Vec<String> = keys.iter().filter_map(|row| row.first().cloned().flatten()).collect();
            let values: Vec<String> = texts.iter().filter_map(|v| key_literal(&field.db_type, v)).collect();
            if values.len() != texts.len() {
                continue;
            }
            // No key at all: no row of the body can join.
            let next = if values.is_empty() {
                with_condition(&current, std::slice::from_ref(&own_column), true, &kind_of, database, &|_| "1 = 0".to_string())
            } else {
                push(&current, &own_column, &values.join(", "), Some(key_kind))
            };
            if let Some(next) = next {
                #[cfg(test)]
                test_hooks::record(alias, values.len());
                out = Some(next);
            }
        }
    }
    if let Some(next) = with_keys(statement, start, end, alias, out.as_deref().unwrap_or(body), built, database, tx).await {
        #[cfg(test)]
        test_hooks::record(&format!("{alias}:keys"), 1);
        out = Some(next);
    }
    if let Some(next) = with_conditions(statement, start, end, alias, out.as_deref().unwrap_or(body), database) {
        #[cfg(test)]
        test_hooks::record(&format!("{alias}:conditions"), 1);
        out = Some(next);
    }
    let cut = first_rows_only(statement, start, end, out.as_deref().unwrap_or(body), alias);
    cut.or(out)
}

/// `body` for the values the other items of the statement give its columns
/// ([`keys_of_term`]), by the `WHERE` and the inner joins after it. (Its own
/// `ON` is read by [`narrowed`], but for a table's rows of a given value.)
async fn with_keys(
    statement: &str,
    start: usize,
    end: usize,
    alias: &str,
    body: &str,
    built: &[String],
    database: &Arc<Database>,
    tx: TxId,
) -> Option<String> {
    let mut terms: Vec<(String, bool)> = Vec::new();
    let own = own_on(statement, start, end).into_iter().map(|c| (c, true));
    let others = own_where(statement, end).into_iter().chain(later_inner_ons(statement, end)).map(|c| (c, false));
    for (condition, own) in own.chain(others).filter(|(c, _)| c.contains('=')) {
        terms.extend(crate::core::rql::join::split_conjuncts(condition).into_iter().map(|term| (term, own)));
    }
    let mut out: Option<String> = None;
    let mut items: Option<Vec<(String, String)>> = None;
    for (term, own) in terms {
        let Some((column, sources)) = keys_of_term(&term, alias) else { continue };
        // Literals alone are `literal_predicates`'s, or `with_conditions`'s.
        if sources.iter().all(|s| matches!(s, Source::Literals(_))) {
            continue;
        }
        let current = out.as_deref().unwrap_or(body);
        let Some(kind) = column_kind(current, &column, database) else { continue };
        // (As in `with_literals`.)
        if is_a_set_operation(current) && sources.iter().any(|s| matches!(s, Source::Literals(l) if l.contains('\''))) {
            continue;
        }
        let items = items.get_or_insert_with(|| {
            let from_end = find_keyword(statement, "WHERE", end)
                .into_iter()
                .chain(AFTER_WHERE.iter().filter_map(|word| find_keyword(statement, word, end)))
                .min()
                .unwrap_or(statement.len());
            crate::core::rql::lateral::items_before(statement, from_end)
        });
        if own
            && let [Source::Column(label, _)] = sources.as_slice()
            && items.iter().any(|(a, r)| normal(a) == normal(label) && built.iter().any(|b| b == r.trim_matches('"')))
        {
            continue;
        }
        let mut keys: Vec<String> = Vec::new();
        let mut known = true;
        for source in &sources {
            match values_of(source, kind, statement, items, database, tx).await {
                Some(values) => keys.extend(values),
                None => {
                    known = false;
                    break;
                }
            }
        }
        keys.sort();
        keys.dedup();
        if !known || keys.len() > MAX_KEYS {
            continue;
        }
        let next = if keys.is_empty() {
            with_condition(current, std::slice::from_ref(&column), true, &kind_of, database, &|_| "1 = 0".to_string())
        } else {
            with_literals(current, &column, &keys.join(", "), Some(kind), database)
        };
        if next.is_some() {
            out = next;
        }
    }
    out
}

#[cfg(test)]
pub(crate) mod test_hooks {
    use std::collections::HashMap;
    use std::sync::Mutex;

    /// Each derived table's pushed join keys, by alias.
    static PUSHED: Mutex<Option<HashMap<String, usize>>> = Mutex::new(None);

    pub(crate) fn record(alias: &str, keys: usize) {
        PUSHED.lock().unwrap().get_or_insert_with(HashMap::new).insert(alias.to_string(), keys);
    }

    /// The join keys pushed into the derived table `alias`, forgotten.
    pub(crate) fn take(alias: &str) -> Option<usize> {
        PUSHED.lock().unwrap().as_mut().and_then(|m| m.remove(alias))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_plain_output_column_takes_the_predicate() {
        let body = "SELECT d10.csscolor, d10.id, d10.productid FROM variants AS d10 WHERE d10.hidden = false AND d10.iscolor = true";
        assert_eq!(pushable_expression(body, "productid").as_deref(), Some("d10.productid"));
        assert_eq!(pushable_expression(body, "ProductId").as_deref(), Some("d10.productid"));
        assert_eq!(
            with_predicate(body, "d10.productid IN ('a')"),
            "SELECT d10.csscolor, d10.id, d10.productid FROM variants AS d10 WHERE (d10.hidden = false AND d10.iscolor = true) AND d10.productid IN ('a') "
        );
        // Renamed, and with no WHERE of its own, before its ORDER BY.
        let renamed = "SELECT v.pid AS k, v.n FROM v ORDER BY v.n";
        assert_eq!(pushable_expression(renamed, "k").as_deref(), Some("v.pid"));
        assert_eq!(with_predicate(renamed, "v.pid IN (1)"), "SELECT v.pid AS k, v.n FROM v WHERE v.pid IN (1) ORDER BY v.n");
    }

    #[test]
    fn what_could_change_the_rows_is_left() {
        // An expression, a limit, a set operation, DISTINCT ON, an
        // aggregate over everything, a group or a window by another key.
        for body in [
            "SELECT upper(v.k) AS k FROM v",
            "SELECT v.k FROM v LIMIT 5",
            "SELECT v.k FROM v ORDER BY v.n OFFSET 2",
            "SELECT v.k FROM v UNION SELECT w.k FROM w",
            "SELECT DISTINCT ON (v.n) v.k FROM v",
            "SELECT max(v.k) AS k FROM v",
            "SELECT v.k, count(*) FROM v GROUP BY v.n, v.other",
            "SELECT v.k, ROW_NUMBER() OVER (PARTITION BY v.n ORDER BY v.x) AS rn FROM v",
            "SELECT v.k, ROW_NUMBER() OVER (ORDER BY v.x) AS rn FROM v",
            "SELECT v.k, v.j AS k FROM v",
        ] {
            assert_eq!(pushable_expression(body, "k"), None, "{body}");
        }
        // Grouped or partitioned by the column itself: whole groups go.
        assert_eq!(pushable_expression("SELECT v.k, count(*) AS n FROM v GROUP BY v.k", "k").as_deref(), Some("v.k"));
        assert_eq!(
            pushable_expression(
                "SELECT d2.alt, d2.productid, ROW_NUMBER() OVER(PARTITION BY d2.productid ORDER BY d2.listingorder) AS rn FROM images AS d2",
                "productid"
            )
            .as_deref(),
            Some("d2.productid")
        );
        assert_eq!(pushable_expression("SELECT DISTINCT v.k FROM v", "k").as_deref(), Some("v.k"));
    }

    #[test]
    fn the_statement_s_join_and_where_are_read() {
        let sql = "SELECT d11.id FROM __cte_d11_0_ab d11 INNER JOIN (SELECT v.k FROM v) AS d14 ON d11.id = d14.k ORDER BY d11.id";
        let start = sql.find("(SELECT").unwrap();
        let end = sql.find(" ON ").unwrap();
        assert_eq!(join_equalities(sql, start, end, "d14"), vec![("d11".to_string(), "id".to_string(), "k".to_string())]);
        let left = sql.replace("INNER JOIN", "LEFT JOIN");
        assert_eq!(join_equalities(&left, start - 1, end - 1, "d14").len(), 1);
        // The side that keeps its unmatched rows is not narrowed.
        let right = sql.replace("INNER JOIN", "RIGHT JOIN");
        assert!(join_equalities(&right, start, end, "d14").is_empty());
        let full = sql.replace("INNER JOIN", "FULL OUTER JOIN");
        assert!(join_equalities(&full, start + 5, end + 5, "d14").is_empty());
        // Under an OR nothing is an equality of the join.
        let or = "SELECT 1 FROM t a JOIN (SELECT v.k FROM v) AS x ON a.id = x.k OR a.n = 1";
        assert!(join_equalities(or, or.find("(SELECT").unwrap(), or.find(" ON ").unwrap(), "x").is_empty());

        let w = "SELECT x.a FROM (SELECT v.a, v.k FROM v) AS x WHERE x.rn <= 1 AND x.k IN (CAST('a' AS UUID), CAST('b' AS UUID)) AND x.a = 'q' AND x.k <> 'z' AND x.j IN (SELECT 1)";
        let after = w.find(" AS x").unwrap();
        assert_eq!(
            literal_predicates(w, after, "x", false),
            vec![("k".to_string(), "CAST('a' AS UUID), CAST('b' AS UUID)".to_string()), ("a".to_string(), "'q'".to_string())]
        );
        // A bare column is the item's where it is the only one.
        let bare = "SELECT a FROM (SELECT * FROM v) x WHERE k = 7 AND a > 2";
        let after = bare.find(" WHERE").unwrap();
        assert!(stands_alone(bare, bare.find("(SELECT").unwrap(), after));
        assert_eq!(literal_predicates(bare, after, "x", true), vec![("k".to_string(), "7".to_string())]);
        assert!(literal_predicates(bare, after, "x", false).is_empty());
        let two = "SELECT a FROM (SELECT * FROM v) x, u WHERE k = 7";
        assert!(!stands_alone(two, two.find("(SELECT").unwrap(), two.find(", u").unwrap()));
        assert_eq!(pushable_expression("SELECT * FROM v", "k").as_deref(), Some("k"));
        assert_eq!(pushable_expression("SELECT v.* FROM v JOIN u ON u.id = v.id", "k").as_deref(), Some("v.k"));
        assert_eq!(pushable_expression("SELECT * FROM v LIMIT 3", "k"), None);
    }

    /// The body of `sql`'s derived table as it is cut, if it is.
    fn cut(sql: &str) -> Option<String> {
        let (start, end, body, alias) = crate::core::rql::cte::next_derived_table(sql).expect("a derived table");
        first_rows_only(sql, start, end, &body, &alias)
    }

    const RANKED: &str = "SELECT v.k, row_number() OVER (PARTITION BY v.k ORDER BY v.n DESC) AS rn FROM v";

    #[test]
    fn a_ranking_is_cut_to_the_rows_read() {
        let cut_at = |n: i64| {
            Some(format!("SELECT v.k, row_number() OVER (PARTITION BY v.k ORDER BY v.n DESC ROWS FIRST {n}) AS rn FROM v"))
        };
        for (rest, n) in [
            ("x WHERE rn <= 3", 3),
            ("x WHERE x.rn < 3 AND x.k > 5", 2),
            ("AS x WHERE (x.rn = 1)", 1),
            ("x WHERE 4 >= x.rn ORDER BY x.k LIMIT 2", 4),
            ("x WHERE x.rn <= 2::bigint", 2),
            ("x JOIN a ON a.id = x.k WHERE x.rn = 1", 1),
            ("x WHERE x.rn < 1", 0),
        ] {
            assert_eq!(cut(&format!("SELECT * FROM ({RANKED}) {rest}")), cut_at(n), "{rest}");
        }
        for join in ["JOIN", "LEFT JOIN", "LEFT OUTER JOIN"] {
            let sql = format!("SELECT * FROM a {join} ({RANKED}) x ON x.k = a.id AND x.rn = 1");
            assert_eq!(cut(&sql), cut_at(1), "{join}");
        }
    }

    #[test]
    fn a_ranking_read_past_its_start_is_left() {
        for rest in [
            "x",
            "x WHERE x.rn > 3",
            "x WHERE x.rn <> 3",
            "x WHERE x.rn != 3",
            "x WHERE x.rn <= 3 OR x.k = 1",
            "x WHERE NOT x.rn <= 3",
            "x WHERE x.rn <= x.k",
            "x WHERE x.rn <= 2.5",
            "x WHERE x.rn + 1 <= 3",
            "x WHERE x.k <= 3",
            // Unqualified, with another item it may belong to.
            "x JOIN a ON a.id = x.k WHERE rn = 1",
            // Another branch's WHERE.
            "x UNION ALL SELECT * FROM w x WHERE x.rn = 1",
            "x UNION ALL SELECT * FROM w x WHERE rn = 1",
        ] {
            assert_eq!(cut(&format!("SELECT * FROM ({RANKED}) {rest}")), None, "{rest}");
        }
        for join in ["RIGHT JOIN", "FULL JOIN"] {
            assert_eq!(cut(&format!("SELECT * FROM a {join} ({RANKED}) x ON x.k = a.id AND x.rn = 1")), None, "{join}");
        }
        for body in [
            "SELECT v.k, row_number() OVER (ORDER BY v.n) AS rn FROM v LIMIT 5",
            "SELECT v.k, row_number() OVER (ORDER BY v.n) AS rn FROM v UNION ALL SELECT w.k, w.n FROM w",
            "SELECT v.k, row_number() OVER (ORDER BY v.n) + 1 AS rn FROM v",
            "SELECT v.k, row_number() OVER w AS rn FROM v WINDOW w AS (ORDER BY v.n)",
            "SELECT v.k, ntile(4) OVER (ORDER BY v.n) AS rn FROM v",
            "SELECT v.k, count(*) OVER (ORDER BY v.n) AS rn FROM v",
            "SELECT DISTINCT ON (v.k) v.k, row_number() OVER (ORDER BY v.n) AS rn FROM v",
        ] {
            assert_eq!(cut(&format!("SELECT * FROM ({body}) x WHERE x.rn <= 3")), None, "{body}");
        }
    }

    #[test]
    fn a_with_body_read_once_is_cut() {
        let m = "__m";
        for sql in [
            "SELECT * FROM __m WHERE rn = 1",
            "SELECT __m.k FROM __m WHERE __m.rn = 1",
            "SELECT r.k FROM __m r WHERE r.rn = 1",
            "SELECT r.k FROM a JOIN __m AS r ON r.k = a.id AND r.rn = 1",
        ] {
            assert!(first_rows_of_with(sql, m, RANKED).is_some_and(|b| b.contains("ROWS FIRST 1")), "{sql}");
        }
        for sql in [
            "SELECT * FROM __m",
            "SELECT * FROM __m a JOIN __m b ON a.k = b.k WHERE a.rn = 1",
            "SELECT (SELECT max(rn) FROM __m WHERE rn = 1) FROM a",
            "INSERT INTO w SELECT * FROM __m WHERE rn = 1",
        ] {
            assert_eq!(first_rows_of_with(sql, m, RANKED), None, "{sql}");
        }
    }

    #[test]
    fn a_column_list_names_the_outputs() {
        let named = |body: &str, names: &[&str]| {
            let names: Vec<String> = names.iter().map(|n| n.to_string()).collect();
            with_names(body, &names).map(|(text, listed)| (text[..listed].to_string(), text[listed..].to_string()))
        };
        let parts = |a: &str, b: &str| Some((a.to_string(), b.to_string()));
        assert_eq!(named("SELECT b, a AS x, c FROM t WHERE a > 1", &["a", "b"]), parts("SELECT b AS a, a AS b, c", " FROM t WHERE a > 1"));
        for body in ["SELECT * FROM t", "SELECT a, b FROM t ORDER BY a", "SELECT a FROM t"] {
            assert_eq!(named(body, &["a", "b"]), None, "{body}");
        }
    }

    #[test]
    fn a_condition_over_literals_is_told_from_others() {
        let over = |term: &str, alone: bool| condition(term, "x", alone).map(|c| {
            let columns: Vec<String> = c.columns.iter().map(|n| format!("t.{n}")).collect();
            c.over(&columns)
        });
        for (term, moved) in [
            ("x.d >= '2026-01-01'", "(t.d >= '2026-01-01')"),
            ("x.a = 1 OR x.b < -2.5", "(t.a = 1 OR t.b < -2.5)"),
            ("NOT (x.a BETWEEN 1 AND 2) OR x.a NOT IN (4, 5)", "(NOT (t.a BETWEEN 1 AND 2) OR t.a NOT IN (4, 5))"),
            ("x.d < '2026-01-01'::date", "(t.d < '2026-01-01'::date)"),
            ("x.d < CAST('2026-01-01' AS date)", "(t.d < CAST('2026-01-01' AS date))"),
            ("x.f", "(t.f)"),
        ] {
            assert_eq!(over(term, false).as_deref(), Some(moved), "{term}");
        }
        assert_eq!(over("a <> 1", true).as_deref(), Some("(t.a <> 1)"));
        for term in [
            "x.a IS NULL", "x.a + 1 = 2", "abs(x.a) = 1", "x.a = y.b", "a = 1", "x.a = 1 OR", "x.a = 1 OR x.b =", "x.a = (SELECT 1)",
            "x.a -> 'k' = '1'", "x.a = ANY ('{1}')", "1 = 1", "x.a::text = '1'", "x.a = - 'b'", "x.a - 1 = 2",
        ] {
            assert_eq!(over(term, false), None, "{term}");
        }
    }

    #[test]
    fn an_array_of_literals_is_a_list() {
        for (text, list) in [
            ("'{1,2}'::int[]", Some("1, 2")),
            ("'{1,NULL,-2}'::oid[]", Some("1, -2")),
            ("'{a,b_c}'", Some("'a', 'b_c'")),
            ("ARRAY['a', 'b']::text[]", Some("'a', 'b'")),
            ("ARRAY['1', -2]::int[]", Some("'1', -2")),
            ("ARRAY[1.5, 2]", Some("1.5, 2")),
            ("ARRAY[1.6, 9]::int[]", None),
            ("ARRAY[1, 9]::text[]", None),
            ("'{}'::int[]", None),
            ("'{\"a b\"}'", None),
            ("'{{1},{2}}'::int[]", None),
            ("'{1.5}'::numeric[]", None),
            ("'{1.5}'::int[]", None),
            ("x.list", None),
        ] {
            assert_eq!(literals_of_an_array(text).as_deref(), list, "{text}");
        }
        assert_eq!(literal_term("x.k = ANY ('{7,8}'::bigint[])", "x", false), Some(("k".to_string(), "7, 8".to_string())));
        assert_eq!(literal_term("x.k = ALL ('{7,8}'::bigint[])", "x", false), None);
    }

    #[test]
    fn alternatives_that_each_give_a_value_are_its_keys() {
        let column = |l: &str, c: &str| Source::Column(l.to_string(), c.to_string());
        assert_eq!(
            keys_of_term("(w.a IS NOT NULL AND x.k = w.a) OR (w.l IS NOT NULL AND x.k = ANY (w.l)) OR x.k = 3", "x"),
            Some(("k".to_string(), vec![column("w", "a"), Source::Elements("w".to_string(), "l".to_string()), Source::Literals("3".to_string())]))
        );
        assert_eq!(keys_of_term("x.k = w.a", "x"), Some(("k".to_string(), vec![column("w", "a")])));
        // One alternative that says nothing of it, or of another column.
        assert_eq!(keys_of_term("x.k = w.a OR w.b = 1", "x"), None);
        assert_eq!(keys_of_term("x.k = w.a OR x.j = w.b", "x"), None);
        assert_eq!(keys_of_term("NOT (x.k = w.a)", "x"), None);
    }

    #[test]
    fn an_on_is_read_whole_or_not_at_all() {
        let place = |sql: &str| (sql.find("(SELECT").unwrap(), sql.find(" x").unwrap() + 2);
        let function = "SELECT 1 FROM a JOIN (SELECT v.k FROM v) x ON x.k = 1 AND LEFT(a.n, 1) = 'q' OR a.id = 3";
        let (start, end) = place(function);
        assert_eq!(own_on(function, start, end), Some("x.k = 1 AND LEFT(a.n, 1) = 'q' OR a.id = 3"));
        let nested = "SELECT 1 FROM a RIGHT JOIN b JOIN (SELECT v.k FROM v) x ON b.i = a.i ON x.k = 1";
        let (start, end) = place(nested);
        assert_eq!(own_on(nested, start, end), None);
        let later = "SELECT 1 FROM (SELECT v.k FROM v) x LEFT JOIN b ON b.k = x.k JOIN c ON c.k = x.k WHERE c.i = 1";
        assert_eq!(later_inner_ons(later, place(later).1), vec!["c.k = x.k"]);
        let nested = "SELECT 1 FROM (SELECT v.k FROM v) x LEFT JOIN b JOIN c ON b.i = c.i ON x.k = c.k";
        assert!(later_inner_ons(nested, place(nested).1).is_empty());
    }

    #[test]
    fn the_branches_of_a_set_operation_are_found() {
        let of = |body: &str| {
            let mut out = Vec::new();
            branches_of(body, 0, true, &mut out);
            out.into_iter().map(|(a, b, open)| (body[a..b].to_string(), open)).collect::<Vec<_>>()
        };
        let leaf = |t: &str, open: bool| (t.to_string(), open);
        assert_eq!(
            of("SELECT a FROM t UNION ALL (SELECT b FROM u EXCEPT SELECT c FROM v LIMIT 3) ORDER BY 1"),
            vec![leaf("SELECT a FROM t", true), leaf("SELECT b FROM u", false), leaf("SELECT c FROM v", false)]
        );
        assert!(of("SELECT a FROM t UNION SELECT b FROM u LIMIT 1").iter().all(|(_, open)| !open));
    }
}
