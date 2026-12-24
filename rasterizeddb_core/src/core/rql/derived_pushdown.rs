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
//!   is also what the first leaves on a derived table nested inside `x`.
//!
//! The predicate is added to the body's `WHERE`, on the expression its
//! output column is, and only where that cannot change which of the body's
//! rows the statement keeps:
//!
//! - the output column must be a plain column of the body's `FROM`;
//! - no `LIMIT`/`OFFSET`/`FETCH`, set operation, `DISTINCT ON` or `WINDOW`
//!   clause; aggregates only under a `GROUP BY` that groups by the column;
//!   every window `PARTITION BY` it (a filter on a partition's key removes
//!   whole partitions, and numbers the rest as before);
//! - the column must be one whose `IN` inside the body compares as the
//!   statement compares it outside: a `uuid`, an integer or text of a real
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
    for word in ["LIMIT", "OFFSET", "FETCH", "UNION", "INTERSECT", "EXCEPT", "WINDOW"] {
        if find_keyword(body, word, 0).is_some() {
            return None;
        }
    }
    let expression = output_expression(body, column)?;
    let list_body = list_without_distinct(crate::core::rql::cte::select_list_of(body)?)?;
    let key = normal(&expression);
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
            let aggregates = crate::core::rql::lexer_query::find_aggregate_calls(list_body).len();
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
    Some(expression)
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
    let prefix = format!("{}.", normal(alias));
    let mut out = Vec::new();
    for term in crate::core::rql::join::split_conjuncts(text) {
        let term = term.trim();
        let upper = term.to_ascii_uppercase();
        let (left, list) = if let Some(at) = find_keyword(term, "IN", 0).filter(|_| !upper.contains(" NOT IN")) {
            let rest = term[at + 2..].trim();
            if !(rest.starts_with('(') && rest.ends_with(')')) {
                continue;
            }
            (term[..at].trim(), rest[1..rest.len() - 1].to_string())
        } else if let Some((l, r)) = term.split_once('=') {
            if l.ends_with(['<', '>', '!']) || r.starts_with('=') {
                continue;
            }
            (l.trim(), r.trim().to_string())
        } else {
            continue;
        };
        let mine = normal(left).starts_with(&prefix) || (alone && !left.contains('.') && !is_value_word(left));
        if !is_column(left) || !mine || !literals_only(&list) {
            continue;
        }
        out.push((left.rsplit('.').next().unwrap_or(left).trim().trim_matches('"').to_string(), list));
    }
    out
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
    let mut equalities = join_equalities(statement, start, end, alias);
    equalities.extend(equalities_of(condition, alias));
    let mut out = Vec::new();
    for (label, other, own) in equalities {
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
        if let Some(found) = find_keyword(statement, word, on_at) {
            stop = stop.min(found);
        }
    }
    let condition = statement[on_at..stop].trim();
    Some(match condition.strip_prefix('(') {
        Some(inner) if crate::core::rql::expr::matching_paren(condition, 0) == Some(condition.len() - 1) => {
            &inner[..inner.len() - 1]
        }
        _ => condition,
    })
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
    if !statement.contains('=') && !crate::core::sql_scan::contains_ignore_ascii_case(statement, b" in") {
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
    let expression = pushable_expression(body, column)?;
    let kind = body_column_kind(body, &expression, database)?;
    if wanted.is_some_and(|w| w != kind) {
        return None;
    }
    Some(with_predicate(body, &format!("{expression} IN ({list})")))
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
    /// Text that is not `character(n)`, under its collation's strength.
    Text(crate::core::rql::collation::Strength),
}

/// The kind of `field` among its relation's `fields`; `None` for a type a
/// predicate is not moved onto.
fn kind_of(field: &crate::core::row::schema::SchemaField, fields: &[crate::core::row::schema::SchemaField]) -> Option<Kind> {
    use crate::core::rql::type_modifier::TextTypmod;
    match field.db_type {
        DbType::UUID => Some(Kind::Uuid),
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
        return body_column_kind(inner, &expression, database);
    }
    let view = database.schema_view(trimmed.trim_matches('"'))?;
    let fields = &view.schema().fields;
    let field = fields.iter().find(|f| !f.is_deleted && f.name.eq_ignore_ascii_case(&column))?;
    kind_of(field, fields)
}

/// A join key's text as the literal it is compared as, for the exact
/// types whose text reads back as the same value: a quoted `uuid` or text,
/// an integer's digits. `None` for any other type, or a text that is not
/// one of its values.
fn key_literal(ty: &DbType, text: &str) -> Option<String> {
    match ty {
        DbType::UUID | DbType::STRING => Some(crate::core::value_codec::quote_sql(text)),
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
            let takes = pushable_expression(&current, &own_column)
                .and_then(|e| body_column_kind(&current, &e, database))
                .is_some_and(|k| k == key_kind);
            if !takes {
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
                Some(with_predicate(&current, "1 = 0"))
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
    let cut = first_rows_only(statement, start, end, out.as_deref().unwrap_or(body), alias);
    cut.or(out)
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
}
