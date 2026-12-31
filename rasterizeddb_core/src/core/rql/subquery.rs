//! Uncorrelated `IN (SELECT …)` subqueries.
//!
//! The inner query is run first and its results are substituted back into the
//! outer statement as a literal list, which then follows the ordinary
//! `IN`-desugaring path in [`predicate_rewrite`]. That reuses the whole
//! existing pipeline — including filter pruning on the resulting equalities —
//! instead of introducing a second execution model.
//!
//! Only **uncorrelated** subqueries work this way: the inner query must not
//! reference the outer one, because it is executed exactly once with no outer
//! row in scope. A correlated subquery is refused rather than run per row.
//!
//! [`predicate_rewrite`]: crate::core::tokenizer::predicate_rewrite

use crate::core::db_type::DbType;
use crate::core::row::row::Row;
use crate::core::value_codec;

/// The span of one `IN (SELECT …)` and the inner statement it holds.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InSubquery {
    /// Byte range of the parenthesised list, inclusive of both parentheses.
    pub start: usize,
    pub end: usize,
    pub inner_sql: String,
    /// For `NOT IN (SELECT …)`, where the `NOT` begins; `None` for a plain
    /// `IN` (and for a scalar subquery).
    pub negated_start: Option<usize>,
}

/// Whether `sql` has a `(` and holds `word` (uppercase) anywhere, ignoring
/// ASCII case: what each finder below needs before it can find anything, so
/// a `false` is exactly their `None`. Literals are not skipped, so a word in
/// one only costs the full scan it always had. Every statement passes all
/// three, and most hold neither.
fn may_hold(sql: &str, word: &[u8]) -> bool {
    let b = sql.as_bytes();
    memchr::memchr(b'(', b).is_some()
        && memchr::memchr2_iter(word[0], word[0].to_ascii_lowercase(), b)
            .any(|i| b.len() - i >= word.len() && b[i..i + word.len()].eq_ignore_ascii_case(word))
}

/// Whether `sql` holds a parenthesis and the word `SELECT` at least twice:
/// the cheapest test that a `SELECT` statement may hold a subquery, asked
/// before scanning it for one.
pub fn may_nest_select(sql: &str) -> bool {
    let b = sql.as_bytes();
    memchr::memchr(b'(', b).is_some()
        && memchr::memchr2_iter(b'S', b's', b)
            .filter(|&i| b.len() - i >= 6 && b[i..i + 6].eq_ignore_ascii_case(b"SELECT"))
            .nth(1)
            .is_some()
}

/// Finds the first `IN (SELECT …)` in a statement, ignoring string literals.
pub fn find_in_subquery(sql: &str) -> Option<InSubquery> {
    if !may_hold(sql, b"SELECT") {
        return None;
    }
    let bytes = sql.as_bytes();
    let upper = sql.to_ascii_uppercase();
    let mut i = 0usize;

    while i < bytes.len() {
        // Skip over string literals so an `IN (SELECT` inside one is not
        // mistaken for syntax.
        if bytes[i] == b'\'' {
            i += 1;
            while i < bytes.len() {
                if bytes[i] == b'\'' {
                    if i + 1 < bytes.len() && bytes[i + 1] == b'\'' {
                        i += 2;
                        continue;
                    }
                    i += 1;
                    break;
                }
                i += 1;
            }
            continue;
        }

        // ` IN ` as a whole word.
        if upper.as_bytes()[i..].starts_with(b"IN")
            && (i == 0 || !bytes[i - 1].is_ascii_alphanumeric() && bytes[i - 1] != b'_')
            && i + 2 < bytes.len()
            && !bytes[i + 2].is_ascii_alphanumeric()
            && bytes[i + 2] != b'_'
        {
            // Find the opening parenthesis that follows.
            let mut j = i + 2;
            while j < bytes.len() && bytes[j].is_ascii_whitespace() {
                j += 1;
            }
            if j < bytes.len() && bytes[j] == b'(' {
                let mut k = j + 1;
                while k < bytes.len() && bytes[k].is_ascii_whitespace() {
                    k += 1;
                }
                // `IN ((SELECT …))` is PostgreSQL's `IN (SELECT …)`: a
                // parenthesised query, as long as each group is all the one
                // around it holds. (`IN ((SELECT …), 3)` is a list of values.)
                // Unread, the text reached a value parser that answered true.
                let mut query_open = j;
                while bytes.get(k) == Some(&b'(')
                    && group_close(bytes, query_open)
                        .zip(group_close(bytes, k))
                        .is_some_and(|(outer, inner)| sql[inner + 1..outer].trim().is_empty())
                {
                    query_open = k;
                    k += 1;
                    while k < bytes.len() && bytes[k].is_ascii_whitespace() {
                        k += 1;
                    }
                }
                if crate::core::sql_scan::starts_with_keyword(&sql[k..], "SELECT") {
                    // Match the closing parenthesis.
                    let mut depth = 1usize;
                    let mut m = j + 1;
                    while m < bytes.len() && depth > 0 {
                        match bytes[m] {
                            b'\'' => {
                                m += 1;
                                while m < bytes.len() && bytes[m] != b'\'' {
                                    m += 1;
                                }
                            }
                            b'(' => depth += 1,
                            b')' => depth -= 1,
                            _ => {}
                        }
                        m += 1;
                    }
                    if depth != 0 {
                        return None;
                    }
                    let head = sql[..i].trim_end();
                    let negated_start = (head.len() >= 3
                        && head.as_bytes()[head.len() - 3..].eq_ignore_ascii_case(b"NOT")
                        && (head.len() == 3 || {
                            let b = head.as_bytes()[head.len() - 4];
                            !b.is_ascii_alphanumeric() && b != b'_' && b != b'"'
                        }))
                    .then(|| head.len() - 3);
                    let query_close = group_close(bytes, query_open).unwrap_or(m - 1);
                    return Some(InSubquery {
                        start: j,
                        end: m,
                        inner_sql: sql[query_open + 1..query_close].trim().to_string(),
                        negated_start,
                    });
                }
            }
        }

        i += 1;
    }

    None
}

/// The `)` closing the group opened at `open`, past quoted text.
fn group_close(bytes: &[u8], open: usize) -> Option<usize> {
    let mut depth = 0usize;
    let mut m = open;
    while m < bytes.len() {
        match bytes[m] {
            b'\'' => {
                m = crate::core::sql_scan::quoted_end(bytes, m, b'\'');
                continue;
            }
            b'(' => depth += 1,
            b')' => {
                depth -= 1;
                if depth == 0 {
                    return Some(m);
                }
            }
            _ => {}
        }
        m += 1;
    }
    None
}

/// A scalar subquery that gave a second row, in PostgreSQL's words (21000).
pub const MORE_THAN_ONE_ROW: &str = "more than one row returned by a subquery used as an expression";

/// A parenthesised `SELECT` standing where a value is expected, in the select
/// list.
///
/// It must return exactly one row of one column, which then behaves as a
/// constant — the same shape a literal select item takes.
pub fn find_scalar_subquery(sql: &str) -> Option<InSubquery> {
    scalar_subquery(sql, false)
}

/// The first scalar subquery that reads the outer row, which
/// [`find_scalar_subquery`] leaves in place: a statement with no per-row
/// evaluator for it must refuse it, or its text reaches a value parser.
pub fn find_correlated_scalar_subquery(sql: &str) -> Option<InSubquery> {
    scalar_subquery(sql, true)
}

/// Whether the parenthesis at `open` follows a comma of a FROM list (`FROM
/// t, (SELECT …) AS x`): a derived table joined by the comma, not a value.
/// Taken for a value, Grafana's dashboard-version cleanup failed ("a
/// subquery used as a value returned 2 rows").
pub(crate) fn after_comma_in_from_list(sql: &str, open: usize) -> bool {
    let before = sql[..open].trim_end();
    if !before.ends_with(',') {
        return false;
    }
    // Back to the clause the comma is in, at its own depth.
    let bytes = before.as_bytes();
    let walked = |to: usize| crate::core::cancel::text_read(bytes.len() - to);
    let mut depth = 0i32;
    let mut i = bytes.len();
    while i > 0 {
        i -= 1;
        match bytes[i] {
            b')' => depth += 1,
            b'(' => {
                if depth == 0 {
                    walked(i);
                    return false;
                }
                depth -= 1;
            }
            b'\'' => {
                // Over a quoted literal.
                while i > 0 {
                    i -= 1;
                    if bytes[i] == b'\'' {
                        break;
                    }
                }
            }
            c if depth == 0 && c.is_ascii_alphabetic() && (i == 0 || !(bytes[i - 1].is_ascii_alphanumeric() || bytes[i - 1] == b'_')) => {
                let end = bytes[i..].iter().position(|b| !(b.is_ascii_alphanumeric() || *b == b'_')).map_or(bytes.len(), |e| i + e);
                let word = before[i..end].to_ascii_uppercase();
                match word.as_str() {
                    "FROM" | "JOIN" => {
                        walked(i);
                        return true;
                    }
                    // `ON`, `AND` and `OR` are read past: no comma of a
                    // condition is at its own depth, so one after `JOIN c ON
                    // …` is the list's. In a WHERE or a select list the word
                    // that opens it comes next.
                    "SELECT" | "WHERE" | "SET" | "GROUP" | "ORDER" | "HAVING" | "VALUES" | "BY" | "WHEN" | "THEN"
                    | "ELSE" | "RETURNING" | "WINDOW" | "LIMIT" => {
                        walked(i);
                        return false;
                    }
                    _ => {}
                }
            }
            _ => {}
        }
    }
    walked(0);
    false
}

/// Whether the `FROM` item that `text` begins with, up to its comma or the
/// clause's end, holds a `RIGHT` or `FULL` join. Its comma is not a `CROSS
/// JOIN` then, which would take what is before it into that join
/// (`join::planning_order`).
fn begins_outer_joined_item(text: &str) -> bool {
    use crate::core::rql::join::find_keyword;
    let bytes = text.as_bytes();
    let (mut depth, mut i) = (0usize, 0usize);
    while i < bytes.len() {
        if let Some(end) = crate::core::sql_scan::skip_quoted(bytes, i) {
            i = end.max(i + 1);
            continue;
        }
        match bytes[i] {
            b'(' | b'[' => depth += 1,
            b')' | b']' if depth == 0 => break,
            b')' | b']' => depth -= 1,
            b',' | b';' if depth == 0 => break,
            _ => {}
        }
        i += 1;
    }
    let item = &text[..i];
    let end = ["WHERE", "GROUP", "HAVING", "WINDOW", "ORDER", "LIMIT", "OFFSET", "FETCH", "UNION", "INTERSECT", "EXCEPT"]
        .iter()
        .filter_map(|w| find_keyword(item, w, 0))
        .min()
        .unwrap_or(item.len());
    let item = &item[..end];
    ["RIGHT", "FULL"].iter().any(|kind| {
        let mut from = 0;
        while let Some(at) = find_keyword(item, kind, from) {
            from = at + kind.len();
            let next = item[from..].trim_start();
            // `RIGHT(name, 2)` is a call.
            if ["JOIN", "OUTER"].iter().any(|w| crate::core::sql_scan::starts_with_keyword(next, w)) {
                return true;
            }
        }
        false
    })
}

/// `FROM t, (SELECT …) AS x` as `FROM t CROSS JOIN (SELECT …) AS x`: the
/// join planner reads a derived table after JOIN, and a comma is a cross
/// join. `None` when there is none.
pub(crate) fn comma_derived_tables(sql: &str) -> Option<String> {
    if !sql.contains(',') || !may_hold(sql, b"SELECT") {
        return None;
    }
    let bytes = sql.as_bytes();
    let mut commas: Vec<usize> = Vec::new();
    let mut i = 0;
    while i < bytes.len() {
        match bytes[i] {
            b'\'' => {
                i += 1;
                while i < bytes.len() && bytes[i] != b'\'' {
                    i += 1;
                }
            }
            b'(' => {
                let mut k = i + 1;
                while k < bytes.len() && bytes[k].is_ascii_whitespace() {
                    k += 1;
                }
                if crate::core::sql_scan::starts_with_keyword(&sql[k..], "SELECT") && after_comma_in_from_list(sql, i) && !begins_outer_joined_item(&sql[i..]) {
                    commas.push(sql[..i].trim_end().len() - 1);
                }
            }
            _ => {}
        }
        i += 1;
    }
    if commas.is_empty() {
        return None;
    }
    let mut out = String::with_capacity(sql.len() + commas.len() * 12);
    let mut copied = 0;
    for c in commas {
        out.push_str(&sql[copied..c]);
        // A space each side: `t,(SELECT …) d` has none after the comma, and
        // `CROSS JOIN(SELECT …) d` became `CROSS JOIN__cte_d_…` once the
        // derived table was replaced by its name (go-tpc TPC-C check 3.3.2.4).
        out.push_str(" CROSS JOIN ");
        copied = c + 1;
    }
    out.push_str(&sql[copied..]);
    Some(out)
}

/// Whether `at` is directly inside the parentheses of a call whose syntax
/// says `FROM`: `extract(year FROM …)`, `substring(s FROM …)`.
fn in_a_from_call(sql: &str, at: usize) -> bool {
    let bytes = sql.as_bytes();
    let mut depth = 0usize;
    let mut quoted = false;
    for i in (0..at).rev() {
        match bytes[i] {
            // A doubled quote ends and opens again, from either side.
            b'\'' => quoted = !quoted,
            _ if quoted => {}
            b')' => depth += 1,
            b'(' if depth > 0 => depth -= 1,
            b'(' => {
                let head = sql[..i].trim_end();
                let start = bytes[..head.len()].iter().rposition(|b| !(b.is_ascii_alphanumeric() || *b == b'_')).map_or(0, |p| p + 1);
                return ["extract", "substring", "trim", "overlay"].iter().any(|f| bytes[start..head.len()].eq_ignore_ascii_case(f.as_bytes()));
            }
            _ => {}
        }
    }
    false
}

fn scalar_subquery(sql: &str, correlated: bool) -> Option<InSubquery> {
    if !may_hold(sql, b"SELECT") {
        return None;
    }
    crate::core::cancel::text_read(sql.len());
    let bytes = sql.as_bytes();
    let upper = sql.to_ascii_uppercase();

    // Any statement may contain one: `UPDATE t SET c = (SELECT …)` and
    // `DELETE … WHERE c = (SELECT …)` as much as a SELECT. Restricting this to
    // statements *beginning* with SELECT meant an UPDATE reached its parser
    // with the word SELECT inside an assignment, and was reported as
    // "Cannot parse UPDATE query" — naming neither the clause nor the reason.

    // The whole statement is scanned, not just the select list. A parenthesised
    // SELECT in a `WHERE` — `WHERE user_id = (SELECT id FROM t)` — is a scalar
    // subquery too, and stopping at the top-level `FROM` meant those reached the
    // predicate parser as the literal word `SELECT`.
    //
    // The constructs with their own handlers are skipped by looking at the word
    // in front of the parenthesis: `IN (…)` and `EXISTS (…)` are rewritten
    // elsewhere, and `FROM (…)`/`JOIN (…)` are derived tables, not values.
    let mut i = 0usize;
    let mut depth = 0usize;
    let mut previous_word = String::new();
    let mut word_before_previous = String::new();

    while i < bytes.len() {
        match bytes[i] {
            b'\'' => {
                i += 1;
                while i < bytes.len() && bytes[i] != b'\'' {
                    i += 1;
                }
                // Step *past* the closing quote. Without this the closing quote
                // was read as an opening one and everything up to the next
                // quote was swallowed — so once an earlier subquery had been
                // substituted with a quoted literal, the rest of the statement
                // was never scanned and its subqueries survived.
                i += 1;
            }
            b'(' => {
                let open = i;
                let mut k = i + 1;
                while k < bytes.len() && bytes[k].is_ascii_whitespace() {
                    k += 1;
                }
                // `FROM (` is a derived table — except in `IS DISTINCT FROM
                // (SELECT …)`, where FROM ends the operator and the parenthesis
                // is a value. Without that distinction the second subquery of
                // `… SET c = (SELECT …) WHERE x IS DISTINCT FROM (SELECT …)`
                // was skipped and reached the parser as the word SELECT.
                // `DELETE … USING (SELECT …) s` names a derived source the
                // same way; read as a value, a source of two rows was refused
                // as "returned 2 rows".
                // Nor is the `FROM` of a call one: `extract(year FROM (SELECT …))`.
                // Nor is what follows `LATERAL`, a derived table that reads
                // the items before it: taken for a value of the row a DELETE
                // writes, the one in `id IN (SELECT … JOIN LATERAL (SELECT
                // …) x …)` was moved out of its query.
                // Asked for a SELECT alone: a tuple of a long VALUES list is
                // none, and the look back is as long as the list.
                let derived_table = || (matches!(previous_word.as_str(), "FROM" | "JOIN" | "USING" | "LATERAL")
                    && word_before_previous != "DISTINCT"
                    && !(previous_word == "FROM" && in_a_from_call(sql, open)))
                    || after_comma_in_from_list(sql, open);
                // A parenthesised branch of a `UNION` is a query of its own,
                // not a value: `(SELECT … LIMIT 2) UNION (SELECT …)`. Taken for
                // one, a branch of two rows was refused as "returned 2 rows".
                // A branch opens the statement or follows `UNION [ALL]`.
                // `INTERSECT` and `EXCEPT` likewise, and `DISTINCT` as `ALL`.
                let set_word = |w: &str| matches!(w, "UNION" | "INTERSECT" | "EXCEPT");
                let union_branch = (previous_word.is_empty() && sql[..open].trim().is_empty())
                    || set_word(&previous_word)
                    || (matches!(previous_word.as_str(), "ALL" | "DISTINCT") && set_word(&word_before_previous));
                let is_select = crate::core::sql_scan::starts_with_keyword(&sql[k..], "SELECT")
                    && !matches!(previous_word.as_str(), "IN" | "EXISTS")
                    && !union_branch
                    && !derived_table();

                let mut d = 1usize;
                let mut m = i + 1;
                while m < bytes.len() && d > 0 {
                    match bytes[m] {
                        b'\'' => {
                            m += 1;
                            while m < bytes.len() && bytes[m] != b'\'' {
                                m += 1;
                            }
                        }
                        b'(' => d += 1,
                        b')' => d -= 1,
                        _ => {}
                    }
                    m += 1;
                }
                if d != 0 {
                    return None;
                }

                if is_select {
                    let inner_sql = sql[open + 1..m - 1].trim().to_string();
                    // A correlated subquery is not a constant: its value
                    // depends on the outer row, so it must be evaluated per
                    // row and is left in place for the caller that can do
                    // that.
                    //
                    // Substituting one here does not fail loudly, which is why
                    // this check exists. The inner parser strips qualifiers, so
                    // `WHERE b.x = a.y` became `WHERE x = y` — a comparison
                    // between two of the *inner* table's own columns. That
                    // returns a plausible number for the wrong question, and
                    // the statement then reports success.
                    if is_correlated(&inner_sql) == correlated {
                        return Some(InSubquery {
                            start: open,
                            end: m,
                            inner_sql,
                            negated_start: None,
                        });
                    }
                    i = open + 1;
                    continue;
                }
                // An `IN` list's items are values: `x IN ((SELECT …), 3)`
                // holds a scalar subquery, though the word in front of it is
                // still `IN`. (A lone `IN ((SELECT …))` is IN's own query.)
                // Skipped as IN's, a correlated one was left in place and the
                // item answered true for every row.
                if previous_word == "IN" {
                    let lone = bytes.get(k) == Some(&b'(')
                        && group_close(bytes, k).is_some_and(|inner| sql[inner + 1..m - 1].trim().is_empty());
                    if !lone {
                        word_before_previous = std::mem::take(&mut previous_word);
                        previous_word = ",".to_string();
                    }
                }
                // Descend into the group rather than stepping over it: a
                // subquery can sit inside ordinary parentheses, as in
                // `AND (x IS DISTINCT FROM (SELECT …))`. Skipping to `m` jumped
                // the whole group and left the inner SELECT unresolved.
                i = open + 1;
                continue;
            }
            c if c.is_ascii_alphanumeric() || c == b'_' => {
                let start = i;
                while i < bytes.len() && (bytes[i].is_ascii_alphanumeric() || bytes[i] == b'_') {
                    i += 1;
                }
                word_before_previous = std::mem::take(&mut previous_word);
                previous_word = upper[start..i].to_string();
            }
            c if c.is_ascii_whitespace() => {
                i += 1;
            }
            // A comma ends what the word before it opened: `… AS "exists",
            // (SELECT …)` is a value.
            b',' => {
                previous_word.clear();
                i += 1;
            }
            _ => {
                // Punctuation such as `=` separates without naming anything, so
                // the word in front of the parenthesis stays what it was.
                i += 1;
            }
        }
        let _ = &mut depth;
    }

    None
}

/// True when `inner_sql` reads a column belonging to some relation it does not
/// itself name — that is, a column of the outer query's row.
///
/// Deliberately conservative: an unqualified column is not evidence either way,
/// so only a qualifier that matches none of the subquery's own relations counts.
pub fn is_correlated(inner_sql: &str) -> bool {
    !outer_refs(inner_sql).is_empty()
}

/// The outer row's columns `inner_sql` reads, as `(qualifier, column)` in
/// the order they appear, by [`is_correlated`]'s rule: a qualified name
/// whose qualifier is none of the subquery's own relations. Unquoted names
/// are folded to lowercase.
pub fn outer_refs(inner_sql: &str) -> Vec<(String, String)> {
    let mut found: Vec<(String, String)> = Vec::new();
    let from_at = match crate::core::rql::join::find_keyword(inner_sql, "FROM", 0) {
        Some(at) => at,
        // No FROM means no relations of its own, so nothing to correlate with.
        None => return found,
    };
    let after_from = &inner_sql[from_at + "FROM".len()..];
    let end = ["WHERE", "GROUP", "ORDER", "LIMIT", "HAVING"]
        .iter()
        .filter_map(|k| crate::core::rql::join::find_keyword(after_from, k, 0))
        .min()
        .unwrap_or(after_from.len());
    let mut own = inner_names(after_from[..end].trim());
    // The relations its nested queries name are its own too: `(SELECT
    // COUNT(1) FROM (SELECT o.id FROM orders o JOIN posts p ON …) x)` reads
    // `o.id` and `p.ID` inside the derived table, and with only `x` counted
    // the subquery was taken for a correlated one and refused (WooCommerce's
    // HPOS sync count, in a SELECT with no FROM).
    own.extend(nested_from_names(inner_sql, from_at));

    let bytes = inner_sql.as_bytes();
    let mut i = 0usize;
    let mut quote: Option<u8> = None;
    while i < bytes.len() {
        let b = bytes[i];
        if let Some(q) = quote {
            if b == q {
                quote = None;
            }
            i += 1;
            continue;
        }
        if b == b'\'' {
            quote = Some(b);
            i += 1;
            continue;
        }
        if b.is_ascii_alphabetic() || b == b'_' || b == b'"' {
            let start = i;
            while i < bytes.len()
                && (bytes[i].is_ascii_alphanumeric()
                    || bytes[i] == b'_'
                    || bytes[i] == b'"'
                    || bytes[i] == b'.')
            {
                i += 1;
            }
            let word = &inner_sql[start..i];
            // A schema name in front (`public.b.w`, `pg_catalog.count(*)`)
            // is not a relation: the relation is the part after it, and a
            // schema-qualified function has none.
            let mut parts: Vec<&str> = word.split('.').map(|p| p.trim_matches('"')).collect();
            if parts.len() > 1
                && ["public", "pg_catalog", "information_schema"].iter().any(|s| parts[0].eq_ignore_ascii_case(s))
            {
                parts.remove(0);
            }
            if parts.len() > 1 {
                let qualifier = parts[0];
                // An own relation named with its schema (`FROM public.b`)
                // is `b` too.
                let named = |n: &String| {
                    n.eq_ignore_ascii_case(qualifier)
                        || n.rsplit('.').next().is_some_and(|last| last.trim_matches('"').eq_ignore_ascii_case(qualifier))
                };
                if !qualifier.is_empty() && !own.iter().any(named) {
                    let raw: Vec<&str> = word.split('.').collect();
                    let fold = |p: &str| {
                        if p.starts_with('"') { p.trim_matches('"').to_string() } else { p.to_ascii_lowercase() }
                    };
                    let column = raw.last().map(|c| fold(c)).unwrap_or_default();
                    let reference = (fold(raw[raw.len() - parts.len()]), column);
                    if !found.contains(&reference) {
                        found.push(reference);
                    }
                }
            }
            continue;
        }
        i += 1;
    }
    found
}

/// Where a scalar subquery stands, which says whether its value may be
/// written as a bare literal ([`value_place`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ValuePlace {
    /// In the select list of the SELECT around it, whatever statement that is
    /// in (`CREATE TABLE … AS SELECT (…) AS x`).
    Item,
    /// Read by a function or an operator, or one of a CASE's values.
    Inside,
    /// An element of `ARRAY[…]`, or `quote_literal`'s argument.
    Element,
    /// Under a cast of its own, `(SELECT …)::text`.
    Cast,
    /// Compared with a constant, which gives a bare literal no type.
    BesideConstant,
    /// The whole compared, assigned or listed value: the other side, or the
    /// column, types it.
    Whole,
}

/// The [`ValuePlace`] of the subquery at `start..end` of `sql`, its
/// parentheses included.
pub(crate) fn value_place(sql: &str, start: usize, end: usize) -> ValuePlace {
    use crate::core::sql_scan::{is_identifier_byte, skip_quoted};
    #[derive(Clone, Copy, PartialEq)]
    enum Open {
        Group,
        Call,
        Literal,
        Keyword,
        Bracket,
    }
    // The words a parenthesis after which is not a call's.
    const NOT_CALLS: &[&str] = &[
        "IN", "ANY", "ALL", "SOME", "EXISTS", "VALUES", "AND", "OR", "NOT", "WHERE", "ON", "HAVING", "SELECT", "DISTINCT",
        "SET", "THEN", "ELSE", "WHEN", "CASE", "BETWEEN", "LIKE", "ILIKE", "TO", "IS", "FROM", "JOIN", "BY", "LIMIT",
        "OFFSET", "FETCH", "AS", "OVER", "FILTER", "ROW", "USING", "RETURNING", "UNION", "EXCEPT", "INTERSECT", "ESCAPE",
        "DEFAULT", "LATERAL", "INTO", "END", "SYMMETRIC",
    ];
    // Of those, the ones whose parenthesis only groups what is in it.
    const GROUPS: &[&str] = &[
        "AND", "OR", "NOT", "WHERE", "ON", "HAVING", "SELECT", "DISTINCT", "THEN", "ELSE", "WHEN", "CASE", "BETWEEN", "LIKE",
        "ILIKE", "BY", "LIMIT", "OFFSET", "RETURNING", "SYMMETRIC",
    ];
    let bytes = sql.as_bytes();
    // Each parenthesis open at `start`: how it opened, and whether the last
    // clause word in it is SELECT (`None`: there is none).
    let mut opened: Vec<(Open, Option<bool>)> = Vec::new();
    let mut top: Option<bool> = None;
    // The word the text before `i` ends in, if it does.
    let mut last: Option<&str> = None;
    let mut i = 0usize;
    while i < start {
        if let Some(past) = skip_quoted(bytes, i) {
            // A quoted name may be a function's.
            last = (bytes[i] == b'"').then_some("\"");
            i = past.max(i + 1);
            continue;
        }
        let b = bytes[i];
        if is_identifier_byte(b) {
            let from = i;
            while i < start && is_identifier_byte(bytes[i]) {
                i += 1;
            }
            let word = &sql[from..i];
            let is = |w: &str| word.eq_ignore_ascii_case(w);
            let clause = if is("SELECT") {
                Some(true)
            } else if is("FROM") && last.is_some_and(|w| w.eq_ignore_ascii_case("DISTINCT")) {
                // `x IS DISTINCT FROM y`.
                None
            } else if ["FROM", "WHERE", "GROUP", "HAVING", "ORDER", "SET", "VALUES", "LIMIT", "OFFSET", "RETURNING", "WINDOW"].iter().any(|w| is(w)) {
                Some(false)
            } else {
                None
            };
            if clause.is_some() {
                match opened.last_mut() {
                    // `extract(hour FROM x)`: a call's word opens no clause.
                    Some((Open::Call | Open::Literal | Open::Bracket, None)) if clause == Some(false) => {}
                    Some((_, within)) => *within = clause,
                    None => top = clause,
                }
            }
            last = Some(word);
            continue;
        }
        match b {
            b'(' => {
                let how = match last {
                    None => Open::Group,
                    Some(w) if GROUPS.iter().any(|k| w.eq_ignore_ascii_case(k)) => Open::Group,
                    Some(w) if NOT_CALLS.iter().any(|k| w.eq_ignore_ascii_case(k)) => Open::Keyword,
                    Some(w) if w.eq_ignore_ascii_case("quote_literal") || w.eq_ignore_ascii_case("quote_nullable") => Open::Literal,
                    Some(_) => Open::Call,
                };
                opened.push((how, None));
            }
            b'[' => opened.push((Open::Bracket, None)),
            b')' | b']' => {
                opened.pop();
            }
            _ => {}
        }
        if !b.is_ascii_whitespace() {
            last = None;
        }
        i += 1;
    }
    // `((SELECT …))` stands where its outer parentheses do.
    let (mut start, mut end) = (start, end);
    while opened.last() == Some(&(Open::Group, None)) {
        let before = sql[..start].trim_end();
        let after = sql[end..].trim_start();
        if !before.ends_with('(') || !after.starts_with(')') {
            break;
        }
        start = before.len() - 1;
        end = sql.len() - after.len() + 1;
        opened.pop();
    }
    let before = sql[..start].trim_end();
    let after = sql[end..].trim_start();
    let operator = |b: &u8| b"+-*/%^|&#~@?!<>=".contains(b);
    let compares = |op: &str| matches!(op, "=" | "<>" | "!=" | "<" | ">" | "<=" | ">=");
    let next = &after[..after.bytes().take_while(|b| operator(b)).count()];
    let held = &before[before.len() - before.bytes().rev().take_while(|b| operator(b)).count()..];
    let word_after = |w: &str| crate::core::sql_scan::starts_with_keyword(after, w);
    if after.starts_with("::") {
        return ValuePlace::Cast;
    }
    if after.starts_with('[')
        || (!next.is_empty() && !compares(next))
        || (!held.is_empty() && !compares(held) && held != "=>" && !before.ends_with(":="))
        || (word_after("AT") && crate::core::sql_scan::starts_with_keyword(after[2..].trim_start(), "TIME"))
    {
        return ValuePlace::Inside;
    }
    if !next.is_empty() || compares(held) {
        let constant = if next.is_empty() {
            let operand = before[..before.len() - held.len()].trim_end();
            // `'…'`, or `'…'::type`, as the first of two subqueries is by now.
            // (A boolean one is `true::boolean`.)
            ends_in_whole_literal(operand)
                || operand.rsplit_once("::").is_some_and(|(value, ty)| {
                    (ends_in_whole_literal(value)
                        || ty.eq_ignore_ascii_case("boolean") && (value.ends_with("true") || value.ends_with("false")))
                        && !ty.is_empty()
                        && ty.bytes().all(|b| is_identifier_byte(b) || matches!(b, b'(' | b')' | b'[' | b']'))
                        // `coalesce(b, 'true'::boolean)` is no constant.
                        && ty.matches('(').count() == ty.matches(')').count()
                })
        } else {
            let operand = after[next.len()..].trim_start();
            operand.starts_with('\'')
                || operand.strip_prefix('(').is_some_and(|o| crate::core::sql_scan::starts_with_keyword(o.trim_start(), "SELECT"))
        };
        return if constant { ValuePlace::BesideConstant } else { ValuePlace::Whole };
    }
    let word_before = |w: &str| {
        let head = before.as_bytes();
        head.len() > w.len()
            && head[head.len() - w.len()..].eq_ignore_ascii_case(w.as_bytes())
            && !is_identifier_byte(head[head.len() - w.len() - 1])
    };
    if ["THEN", "ELSE", "WHEN", "CASE"].iter().any(|w| word_before(w)) {
        return ValuePlace::Inside;
    }
    match opened.last() {
        Some((_, Some(select))) => if *select { ValuePlace::Item } else { ValuePlace::Whole },
        Some((Open::Bracket, None)) => ValuePlace::Element,
        Some((Open::Literal, None)) => ValuePlace::Element,
        Some((Open::Call, None)) => ValuePlace::Inside,
        Some(_) => ValuePlace::Whole,
        None => if top == Some(true) { ValuePlace::Item } else { ValuePlace::Whole },
    }
}

/// Whether `text` ends in a quoted constant that is an operand of its own:
/// `a = 'x'`, `date 'x'`, and not the end of `f | B'0001'`.
fn ends_in_whole_literal(text: &str) -> bool {
    let bytes = text.as_bytes();
    if bytes.len() < 2 || !text.ends_with('\'') {
        return false;
    }
    let mut open = bytes.len() - 1;
    loop {
        let Some(quote) = text[..open].rfind('\'') else { return false };
        // `''` inside the constant is a quote of its text.
        if quote > 0 && bytes[quote - 1] == b'\'' {
            open = quote - 1;
            continue;
        }
        open = quote;
        break;
    }
    let head = text[..open].trim_end();
    let before = head.trim_end_matches(|c: char| c.is_alphanumeric() || c == '_');
    let word = &head[before.len()..];
    !["LIKE", "ILIKE", "TO", "ESCAPE"].iter().any(|w| word.eq_ignore_ascii_case(w))
        && !before.trim_end().ends_with(['+', '-', '*', '/', '%', '^', '|', '&', '#', '~', '@', '?', '!', '<', '>', '='])
}

/// Renders the single value a scalar subquery returned.
///
/// A subquery in value position must yield at most one row of one column;
/// Postgres raises an error otherwise rather than picking one arbitrarily.
///
/// `document` says the column is a stored document, as for
/// [`rows_to_value_list`]: a scan reports one as text, and rendered as text
/// its encoded bytes were refused as a constant, or compared against `doc` as
/// a literal no document parses from.
/// `zoned`: the value, when it is a timestamp, is a `timestamptz`
/// (`cte::zoned_timestamp_items`), whose literal carries its `+00`, so a text
/// column it is assigned to or compared with sees PostgreSQL's text; one said
/// to be a `timestamp` is its wall clock, bare. `None`: not known.
pub fn rows_to_scalar(rows: &[Row], document: bool, exact_text: bool, zoned: Option<bool>) -> Result<String, String> {
    match rows.len() {
        // No rows makes the expression NULL, and NULL is what it becomes.
        // It used to be an empty string, which is a *value*: `WHERE id = ''`
        // against a UUID column is a type error, so a claim query whose
        // subquery simply found nothing failed with "literal cannot be
        // compared against a UUID column" instead of matching no rows.
        0 => Ok("NULL".to_string()),
        1 => {
            let row = &rows[0];
            if row.columns.len() != 1 {
                return Err("a subquery used as a value must select exactly one column".to_string());
            }
            let column = &row.columns[0];
            // It goes on as text of the statement, which is copied and read
            // again on the way to its value. Measured beside the rows it was
            // made of: 9 times a text's or an array's size.
            let size = column.data.into_slice().len() as u64;
            let _room = crate::core::large_memory::room_for_value(size, 7 * size)?;
            let db_type = if document && column.column_type == DbType::STRING {
                DbType::JSONB
            } else {
                column.column_type.clone()
            };
            let literal = if let (Some(zoned), DbType::DATETIME) = (zoned, &db_type) {
                if zoned { zoned_timestamp_literal(column.data.into_slice()) } else { bare_timestamp_literal(column.data.into_slice()) }
            } else if matches!(db_type, DbType::F64 | DbType::F32) {
                // A float stays a float: written back bare, `0.1` is a
                // `numeric` constant, so `(SELECT max(f) …)` over a float8
                // column was described and sent as numeric (1700), binary
                // payload and all, where PostgreSQL sends float8 (701).
                let bytes = column.data.into_slice();
                if db_type == DbType::F64 {
                    <[u8; 8]>::try_from(bytes)
                        .ok()
                        .map(|b| format!("{}::float8", value_codec::quote_sql(&value_codec::pg_float8_text(f64::from_le_bytes(b)))))
                } else {
                    <[u8; 4]>::try_from(bytes)
                        .ok()
                        .map(|b| format!("{}::real", value_codec::quote_sql(&value_codec::pg_float4_text(f32::from_le_bytes(b)))))
                }
            } else {
                subquery_literal(&db_type, column.data.into_slice(), exact_text)
            };
            literal.ok_or_else(|| {
                format!(
                    "subquery returned a {} value that cannot be used as a constant",
                    db_type
                )
            })
        }
        _ => Err(MORE_THAN_ONE_ROW.to_string()),
    }
}

/// An `EXISTS` clause found in a statement.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExistsClause {
    /// Byte range covering `[NOT] EXISTS (…)`.
    pub start: usize,
    pub end: usize,
    pub inner_sql: String,
    pub negated: bool,
}

/// Finds the first `[NOT] EXISTS (SELECT …)`, ignoring string literals.
pub fn find_exists(sql: &str) -> Option<ExistsClause> {
    if !may_hold(sql, b"EXISTS") {
        return None;
    }
    let bytes = sql.as_bytes();
    let upper = sql.to_ascii_uppercase();
    let mut i = 0usize;

    while i < bytes.len() {
        if bytes[i] == b'\'' {
            i += 1;
            while i < bytes.len() {
                if bytes[i] == b'\'' {
                    if i + 1 < bytes.len() && bytes[i + 1] == b'\'' {
                        i += 2;
                        continue;
                    }
                    i += 1;
                    break;
                }
                i += 1;
            }
            continue;
        }

        const KW: usize = "EXISTS".len();
        let is_word_start =
            i == 0 || (!bytes[i - 1].is_ascii_alphanumeric() && bytes[i - 1] != b'_');
        if is_word_start
            && i + KW <= bytes.len()
            && upper.as_bytes()[i..].starts_with(b"EXISTS")
            && (i + KW == bytes.len() || !bytes[i + KW].is_ascii_alphanumeric())
        {
            // A preceding NOT belongs to the clause.
            let head = upper[..i].trim_end();
            let negated = head.ends_with("NOT")
                && (head.len() == 3 || !head.as_bytes()[head.len() - 4].is_ascii_alphanumeric());
            let start = if negated { head.len() - 3 } else { i };

            let mut j = i + KW;
            while j < bytes.len() && bytes[j].is_ascii_whitespace() {
                j += 1;
            }
            if j >= bytes.len() || bytes[j] != b'(' {
                i += 1;
                continue;
            }

            let mut depth = 1usize;
            let mut m = j + 1;
            while m < bytes.len() && depth > 0 {
                match bytes[m] {
                    b'\'' => {
                        m += 1;
                        while m < bytes.len() && bytes[m] != b'\'' {
                            m += 1;
                        }
                    }
                    b'(' => depth += 1,
                    b')' => depth -= 1,
                    _ => {}
                }
                m += 1;
            }
            if depth != 0 {
                return None;
            }

            return Some(ExistsClause {
                start,
                end: m,
                // (`EXISTS ((SELECT …))`: brackets in brackets group nothing.)
                inner_sql: hoist_outer_on_terms(crate::core::sql_scan::without_outer_parentheses(&sql[j + 1..m - 1])),
                negated,
            });
        }

        i += 1;
    }

    None
}

/// What the trailing `LIMIT` / `OFFSET` of an `EXISTS` body changes about its
/// answer. `ORDER BY` changes nothing and is not recorded.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct ExistsBounds {
    /// `LIMIT n` as written; `None` for no limit or `LIMIT ALL`.
    pub limit: Option<u64>,
    /// `OFFSET k`; 0 when absent.
    pub offset: u64,
}

/// Splits a top-level `ORDER BY`, `LIMIT`, `OFFSET` (and their SQL:2008
/// spellings) off the body of an `EXISTS`.
///
/// They have to go before the correlated rewrite looks at the `WHERE` clause.
/// Left in place, `EXISTS (SELECT 1 FROM t WHERE t.a = o.b AND t.on LIMIT 1)` —
/// the shape Django's `Exists()` emits — became `o.b IN (SELECT a FROM t WHERE
/// t.on LIMIT 1)`, an `IN` list of ONE value, and every outer row matching any
/// other value was silently dropped. With the `LIMIT` straight after the
/// correlation the outer reference itself became `o.b LIMIT 1`.
///
/// What they mean for existence:
/// * `ORDER BY` never changes whether a row exists;
/// * `LIMIT n` with `n >= 1` never does either, and `LIMIT 0` makes it false;
/// * `OFFSET k` asks for at least `k + 1` rows, which the caller must honour.
///
/// The search is quote- and parenthesis-aware, so a `LIMIT` inside a nested
/// subquery or a string literal is left alone.
pub fn strip_exists_tail(clause: &ExistsClause) -> Result<(ExistsClause, ExistsBounds), String> {
    let normalized =
        crate::core::tokenizer::pagination::normalize_pagination(clause.inner_sql.trim())?;
    let mut body: &str = normalized.as_str();
    let mut bounds = ExistsBounds::default();

    // `normalize_pagination` leaves at most a canonical ` LIMIT n OFFSET m`
    // tail, in that order, so it is peeled from the end.
    if let Some((head, n)) = take_count_suffix(body, "OFFSET") {
        bounds.offset = n;
        body = head;
    }
    if let Some((head, n)) = take_count_suffix(body, "LIMIT") {
        bounds.limit = Some(n);
        body = head;
    }

    // `ORDER BY` is the last clause left once the pagination is gone.
    if let Some(at) = crate::core::rql::join::find_phrase(body, &["ORDER", "BY"], 0) {
        body = body[..at].trim_end();
    }

    Ok((
        ExistsClause {
            start: clause.start,
            end: clause.end,
            inner_sql: body.trim().to_string(),
            negated: clause.negated,
        },
        bounds,
    ))
}

/// `"… <KEYWORD> <digits>"` -> `("…", digits)`, matching the keyword as a
/// whole, case-insensitive word.
fn take_count_suffix<'a>(text: &'a str, keyword: &str) -> Option<(&'a str, u64)> {
    let digits_at = text.trim_end_matches(|c: char| c.is_ascii_digit()).len();
    if digits_at == text.len() {
        return None;
    }
    let count: u64 = text[digits_at..].parse().ok()?;
    let head = text[..digits_at].trim_end();
    if head.len() == text[..digits_at].len() || head.len() < keyword.len() {
        // No whitespace between the keyword and the count.
        return None;
    }
    let kw_at = head.len() - keyword.len();
    if !head.is_char_boundary(kw_at) || !head[kw_at..].eq_ignore_ascii_case(keyword) {
        return None;
    }
    let before = &head[..kw_at];
    if !before.ends_with(|c: char| c.is_ascii_whitespace()) {
        return None;
    }
    Some((before.trim_end(), count))
}

/// Rewrites a correlated `EXISTS` into the equivalent `IN` over the inner
/// relation's join column.
///
/// `EXISTS (SELECT 1 FROM t WHERE t.x = o.y AND <rest>)` asks whether any row
/// of `t` satisfying `<rest>` has `t.x` equal to this row's `o.y` — which is
/// exactly `o.y IN (SELECT t.x FROM t WHERE <rest>)`. Expressing it that way
/// means the existing uncorrelated-`IN` path runs it once rather than once per
/// outer row, and the filter index sees the resulting equalities.
///
/// Returns the replacement text, or an error naming what could not be handled.
/// `text` without the parentheses that wrap all of it: `((a = b))` is
/// `a = b`, `(a) = (b)` is left as it is.
fn unwrap_parens(text: &str) -> &str {
    let mut t = text.trim();
    while t.starts_with('(') && crate::core::sql_scan::matching_close(t, 0) == Some(t.len() - 1) {
        t = t[1..t.len() - 1].trim();
    }
    t
}

pub fn exists_to_in(clause: &ExistsClause, outer_relations: &[String]) -> Result<String, String> {
    exists_to_in_pinned(clause, outer_relations, &|_, _, _| None, false)
}

/// The literal a statement pins `outer_ref` to beside the `EXISTS` at
/// `clause`: `WHERE b.id = 7 AND EXISTS (… o.bench_id = b.id)` pins `b.id`
/// to `7`. `None` unless the `EXISTS` (or `NOT EXISTS`) is itself a conjunct
/// of the statement's top-level `WHERE` and another conjunct of that same
/// `WHERE` is `outer_ref = literal`, the literal an unsigned whole number or
/// a plain quoted string.
///
/// Every row the statement can return then holds that value in the column,
/// so the only inner rows that can answer the `EXISTS` for it are those that
/// equal the literal ([`exists_to_in_pinned`]).
pub fn pinned_outer_literal(sql: &str, clause: &ExistsClause, outer_ref: &str) -> Option<String> {
    use crate::core::rql::join::find_keyword;
    if ["UNION", "INTERSECT", "EXCEPT"].iter().any(|k| find_keyword(sql, k, 0).is_some()) {
        return None;
    }
    let where_at = find_keyword(sql, "WHERE", 0)?;
    let body_start = where_at + "WHERE".len();
    let end = ["GROUP BY", "HAVING", "WINDOW", "ORDER BY", "LIMIT", "OFFSET", "FETCH", "FOR", "RETURNING"]
        .iter()
        .filter_map(|k| find_keyword(sql, k, body_start))
        .min()
        .unwrap_or(sql.len());
    if clause.start < body_start || clause.end > end {
        return None;
    }
    let normal = |name: &str| name.chars().filter(|c| !c.is_whitespace() && *c != '"').collect::<String>().to_ascii_lowercase();
    let wanted = normal(outer_ref);
    let exists_text = sql.get(clause.start..clause.end)?.trim();
    let conjuncts = crate::core::rql::join::split_conjuncts(&sql[body_start..end]);
    if !conjuncts.iter().any(|c| c.trim() == exists_text) {
        return None;
    }
    let literal = |text: &str| -> bool {
        let b = text.as_bytes();
        if b.len() >= 2 && b[0] == b'\'' && b[b.len() - 1] == b'\'' {
            return !b[1..b.len() - 1].iter().any(|c| *c == b'\'' || *c == b'\\');
        }
        !b.is_empty() && b.len() <= 18 && b.iter().all(u8::is_ascii_digit)
    };
    for conjunct in &conjuncts {
        let term = unwrap_parens(conjunct.trim());
        let Some(eq) = find_bare_equals(term) else { continue };
        let lhs = unwrap_parens(term[..eq].trim());
        let rhs = unwrap_parens(term[eq + 1..].trim());
        if normal(lhs) == wanted && literal(rhs) {
            return Some(rhs.to_string());
        }
        if normal(rhs) == wanted && literal(lhs) {
            return Some(lhs.to_string());
        }
    }
    None
}

/// [`exists_to_in`], with the outer column's pin put into the subquery.
///
/// `pin(outer column, inner relation, inner column)` answers the literal the
/// statement pins the outer column to, when it does and the inner column
/// compares with that literal as it compares with the column
/// ([`pinned_outer_literal`]; the caller knows the types). The subquery then
/// asks only for inner rows equal to it, and for one of them: `b.id IN
/// (SELECT bench_id FROM orders WHERE bench_id IS NOT NULL AND bench_id = 7
/// LIMIT 1)`. Unpinned, it listed every value of the inner column, the whole
/// table's, to test one row against.
///
/// `value_read`: more than the truth of the `EXISTS` is read (it stands
/// under a `NOT`, in a select list, before `IS UNKNOWN`). The `IN` is then
/// written with the test for a NULL outer column beside it: `EXISTS` is
/// false there, where the `IN` alone is NULL.
pub fn exists_to_in_pinned(
    clause: &ExistsClause,
    outer_relations: &[String],
    pin: &dyn Fn(&str, &str, &str) -> Option<String>,
    value_read: bool,
) -> Result<String, String> {
    const SELECT_LEN: usize = "SELECT".len();
    let inner = clause.inner_sql.trim();
    let inner_text = inner;

    if !inner
        .get(..SELECT_LEN + 1)
        .is_some_and(|h| {
            h.as_bytes()[..SELECT_LEN].eq_ignore_ascii_case(b"SELECT")
                && h.as_bytes()[SELECT_LEN].is_ascii_whitespace()
        })
    {
        return Err("EXISTS must contain a SELECT".to_string());
    }
    let from_at = crate::core::rql::join::find_keyword(inner, "FROM", 0)
        .ok_or_else(|| "the SELECT inside EXISTS has no FROM clause".to_string())?;

    let after_from = &inner[from_at + "FROM".len()..];
    let where_at = crate::core::rql::join::find_keyword(after_from, "WHERE", 0);

    let relation_text = match where_at {
        Some(w) => after_from[..w].trim(),
        None => after_from.trim(),
    };
    // A join inside EXISTS is carried through rather than refused: the whole
    // `FROM` becomes the rewritten subquery's `FROM`, and the join path runs it
    // like any other. Only the *set of inner names* had to grow — the rewrite
    // itself never depended on there being exactly one relation.
    // (`FROM a, b` joins too.)
    let joined = crate::core::rql::join::find_keyword(relation_text, "JOIN", 0).is_some()
        || crate::core::sql_scan::split_top_level(relation_text, b',').len() > 1;
    let inner = inner_names(relation_text);
    if inner.is_empty() {
        return Err("EXISTS names no relation".to_string());
    }

    let where_clause = match where_at {
        None => return Err(UNCORRELATED.to_string()),
        Some(w) => after_from[w + "WHERE".len()..].trim(),
    };
    // `GROUP BY` / `HAVING` are not predicates: handed to `split_conjuncts`
    // they were glued onto the last conjunct, where `o.b GROUP BY a` read as an
    // outer reference. Split off here, and refused below once the subquery is
    // known to correlate — the `IN` rewrite has nowhere to put them.
    let (where_clause, grouping) = split_grouping(where_clause);
    // Django parenthesises the whole predicate and each outer reference:
    // `WHERE (U0."tid" = ("t"."id") AND U0."w" < 150)`.
    let where_clause = unwrap_parens(where_clause);

    // Split the inner predicate into the one term that correlates with the
    // outer query and everything else, which stays inside the subquery.
    let mut correlations: Vec<(String, String)> = Vec::new();
    let mut rest: Vec<String> = Vec::new();

    for conjunct in crate::core::rql::join::split_conjuncts(where_clause) {
        let term = unwrap_parens(conjunct.trim());
        // An `OR` is no equality, whatever its first branch is.
        let equals = if crate::core::rql::join::is_disjunction(term) { None } else { find_bare_equals(term) };
        let Some(eq) = equals else {
            rest.push(term.to_string());
            continue;
        };
        let lhs = unwrap_parens(term[..eq].trim());
        let rhs = unwrap_parens(term[eq + 1..].trim());

        let lhs_side = qualifier_of(lhs, &inner, outer_relations);
        let rhs_side = qualifier_of(rhs, &inner, outer_relations);

        let found = match (lhs_side, rhs_side) {
            (Side::Inner, Side::Outer) => Some((rhs.to_string(), lhs.to_string())),
            (Side::Outer, Side::Inner) => Some((lhs.to_string(), rhs.to_string())),
            _ => {
                rest.push(term.to_string());
                None
            }
        };

        if let Some(pair) = found {
            correlations.push(pair);
        }
    }

    if correlations.is_empty() {
        // An outer column the rewrite cannot place is no proof of an
        // uncorrelated EXISTS: run once with no outer row, it was refused as
        // 42P01 ("missing FROM-clause entry"), naming a fault the statement
        // does not have.
        if let Some(term) = rest.iter().find(|t| names_outer_column(t, &inner, outer_relations)) {
            return Err(format!(
                "a correlated EXISTS can compare an outer column only with `=`; '{}' is not supported",
                term
            ));
        }
        return Err(UNCORRELATED.to_string());
    }

    if !grouping.is_empty() {
        return Err(
            "a correlated EXISTS with GROUP BY or HAVING is not supported".to_string(),
        );
    }

    // `EXISTS (SELECT COUNT(*) FROM t WHERE t.a = o.b)` — an aggregate with no
    // GROUP BY yields exactly one row whatever matched, so the EXISTS holds for
    // every outer row. The `IN` rewrite would instead ask whether a matching
    // row exists: a plausible, wrong answer.
    let select_list = &inner_text[SELECT_LEN..from_at];
    if !crate::core::rql::lexer_query::find_aggregate_calls(select_list).is_empty()
        && crate::core::rql::join::find_keyword(select_list, "OVER", 0).is_none()
    {
        let holds = uncorrelated_exists_predicate(clause.negated, true);
        return Ok(if value_read { format!("({holds})") } else { holds.to_string() });
    }

    // An outer column anywhere but an equality — `e2.v > ev.v` — would be
    // left inside the subquery the rewrite runs once, where it names no row
    // of its own: the EXISTS matched nothing and reported success. Refused
    // until it can be answered.
    if let Some(term) = rest.iter().find(|t| names_outer_column(t, &inner, outer_relations)) {
        return Err(format!(
            "a correlated EXISTS can compare an outer column only with `=` so far; '{}' is not supported yet",
            term
        ));
    }

    // More than one correlation cannot be expressed as `outer IN (SELECT inner)`,
    // which carries exactly one column — and `x IN (SELECT a) AND y IN (SELECT b)`
    // is a different, weaker question, since different inner rows may satisfy
    // each side. Those are handled by `multi_correlated_exists`, which
    // materialises the inner rows and expands them into a predicate instead.
    if correlations.len() > 1 {
        return Err(MULTI_CORRELATION.to_string());
    }
    let (outer_ref, inner_ref) = correlations.into_iter().next().expect("checked non-empty");

    // With a join the qualifier has to stay: `domain_id` alone would be
    // ambiguous across the joined relations. Without one it is stripped, which
    // is what the single-relation path has always emitted.
    let inner_column = if joined {
        // As written: `"d0"."tagsid"` (EF Core, SeaORM) is valid as it is.
        // Its quotes trimmed from the whole term it was `d0"."tagsid`, which
        // the join plan read as a column `d0` that does not exist.
        inner_ref.trim().to_string()
    } else {
        crate::core::rql::lexer_query::column_name(&inner_ref).to_string()
    };

    // `EXISTS` is two-valued and `IN` is not, and the difference is NULL. A
    // NULL join value matches nothing, so it is kept out of the list: in it, a
    // `NOT IN` can never hold, and `NOT EXISTS` would have lost every row. The
    // rest of the predicate is parenthesised so the extra term cannot bind to
    // one arm of an `OR`.
    // Only over one inner relation: its column is then named bare, and one
    // row of it answers.
    let pinned = if joined { None } else { pin(&outer_ref, relation_text, &inner_column) };
    let (pin_term, one_row) = match &pinned {
        Some(literal) => (format!(" AND {} = {}", inner_column, literal), " LIMIT 1"),
        None => (String::new(), ""),
    };
    let subquery = if rest.is_empty() {
        format!(
            "SELECT {} FROM {} WHERE {} IS NOT NULL{}{}",
            inner_column, relation_text, inner_column, pin_term, one_row
        )
    } else {
        format!(
            "SELECT {} FROM {} WHERE {} IS NOT NULL{} AND ({}){}",
            inner_column,
            relation_text,
            inner_column,
            pin_term,
            crate::core::rql::join::all_of(&rest),
            one_row
        )
    };

    if clause.negated {
        // An outer NULL matches no inner row, so `NOT EXISTS` holds for it —
        // while `NULL NOT IN (…)` is unknown and drops the row.
        Ok(format!(
            "({} IS NULL OR {} NOT IN ({}))",
            outer_ref, outer_ref, subquery
        ))
    } else if value_read {
        Ok(format!(
            "({} IS NOT NULL AND {} IN ({}))",
            outer_ref, outer_ref, subquery
        ))
    } else {
        Ok(format!("{} IN ({})", outer_ref, subquery))
    }
}

/// Whether the condition at `start..end` of `sql` only decides which rows are
/// kept: a term of a `WHERE`, `ON` or `HAVING`, under nothing but
/// `AND`, `OR` and parentheses, where UNKNOWN is as good as false. Under
/// `NOT`, compared, or as a value (a select item) it is not.
pub(crate) fn unknown_is_false(sql: &str, start: usize, end: usize) -> bool {
    use crate::core::sql_scan::{is_identifier_byte, matching_close, skip_quoted, starts_with_keyword};
    let bytes = sql.as_bytes();
    // Each parenthesis open at `start`: where, whether it only groups a
    // condition, and whether the last clause word in it opens a condition.
    let mut opened: Vec<(usize, bool, Option<bool>)> = vec![(0, false, None)];
    // Whether the text so far ends where a condition's term begins.
    let mut term = false;
    let mut i = 0usize;
    while i < start {
        if let Some(past) = skip_quoted(bytes, i) {
            i = past.max(i + 1);
            term = false;
            continue;
        }
        let b = bytes[i];
        if is_identifier_byte(b) {
            let from = i;
            while i < start && is_identifier_byte(bytes[i]) {
                i += 1;
            }
            let word = &sql[from..i];
            let among = |words: &[&str]| words.iter().any(|w| word.eq_ignore_ascii_case(w));
            let opens = among(&["WHERE", "ON", "HAVING"]);
            if (opens || among(&["SELECT", "FROM", "SET", "GROUP", "ORDER", "VALUES", "RETURNING", "CASE", "WHEN", "THEN", "ELSE", "END"]))
                && let Some(frame) = opened.last_mut()
            {
                frame.2 = Some(opens);
            }
            term = opens || among(&["AND", "OR"]);
            continue;
        }
        match b {
            b'(' => {
                opened.push((i, term, None));
                term = true;
            }
            b')' => {
                if opened.len() > 1 {
                    opened.pop();
                }
                term = false;
            }
            _ if b.is_ascii_whitespace() => {}
            _ => term = false,
        }
        i += 1;
    }
    // What may follow a term: nothing, the end of its group, or a word that
    // does not read it as a value (`IS` and `IN` do, and an operator).
    let ends = |at: usize| {
        let after = sql[at..].trim_start();
        after.is_empty()
            || after.starts_with([')', ';'])
            || after.starts_with(|c: char| c.is_ascii_alphabetic())
                && !["IS", "IN", "NOT", "BETWEEN"].iter().any(|w| starts_with_keyword(after, w))
    };
    if !term || !ends(end) {
        return false;
    }
    for (open, groups, clause) in opened.iter().rev() {
        if let Some(condition) = clause {
            return *condition;
        }
        if !groups || !matching_close(sql, *open).is_some_and(|close| ends(close + 1)) {
            return false;
        }
    }
    false
}

/// Splits `<predicate> GROUP BY … HAVING …` at its first top-level `GROUP BY`
/// or `HAVING`, returning `(predicate, grouping)`; `grouping` is empty when
/// there is neither.
fn split_grouping(where_clause: &str) -> (&str, &str) {
    let at = [
        crate::core::rql::join::find_phrase(where_clause, &["GROUP", "BY"], 0),
        crate::core::rql::join::find_keyword(where_clause, "HAVING", 0),
    ]
    .into_iter()
    .flatten()
    .min();
    match at {
        Some(at) => (where_clause[..at].trim_end(), where_clause[at..].trim()),
        None => (where_clause, ""),
    }
}

enum Side {
    Inner,
    Outer,
    Unknown,
}

/// Marker for an `EXISTS` that references no outer column, so the caller can run
/// it once and substitute a constant instead of reporting a dead end.
pub(crate) const UNCORRELATED: &str = "EXISTS references no outer column";

/// The query to run for an `EXISTS` that correlates nothing, or `None` when it
/// does correlate.
///
/// An uncorrelated `EXISTS` asks one question about the database, not one per
/// outer row: "did this return anything". PostgreSQL treats it exactly so, and
/// `WHERE NOT EXISTS (SELECT 1 FROM t)` — insert only if nothing matched — is a
/// common seeding idiom.
pub fn uncorrelated_exists(clause: &ExistsClause, outer_relations: &[String]) -> Option<String> {
    // A set operation (`SELECT 1 EXCEPT SELECT 1`) or a select with no FROM
    // that names no outer relation asks one question of the database: run as
    // written, once. Read by `exists_to_in`, it was refused ("the SELECT
    // inside EXISTS has no FROM clause").
    let inner = clause.inner_sql.trim();
    let set_operation = ["UNION", "INTERSECT", "EXCEPT"]
        .iter()
        .any(|k| crate::core::rql::join::find_keyword(inner, k, 0).is_some());
    if set_operation || crate::core::rql::join::find_keyword(inner, "FROM", 0).is_none() {
        let reads_outer = qualified_names(inner)
            .iter()
            .any(|q| outer_relations.iter().any(|o| o.eq_ignore_ascii_case(q)));
        return (!reads_outer).then(|| inner.to_string());
    }
    match exists_to_in(clause, outer_relations) {
        Err(e) if e == UNCORRELATED => Some(clause.inner_sql.trim().to_string()),
        _ => None,
    }
}

/// Whether the `FROM` list of `inner` (a SELECT) calls a function over a
/// column of an outer relation: `FROM jsonb_array_elements(t.doc) e`,
/// `FROM generate_series(1, t.n) g`, `FROM unnest(ARRAY[t.a, t.b]) u`.
///
/// Such a subquery reads the outer row whatever its `WHERE` says, which the
/// tests that look for a correlation in the `WHERE` do not see: it was run
/// once, on its own, where the outer relation is unbound ("missing
/// FROM-clause entry for table t").
pub(crate) fn from_list_reads_outer(inner: &str, outer_relations: &[String]) -> bool {
    use crate::core::rql::join::find_keyword;
    let Some(from) = find_keyword(inner, "FROM", 0) else { return false };
    let start = from + "FROM".len();
    let end = ["WHERE", "GROUP", "HAVING", "WINDOW", "ORDER", "LIMIT", "OFFSET", "FETCH", "UNION", "INTERSECT", "EXCEPT"]
        .iter()
        .filter_map(|kw| find_keyword(inner, kw, start))
        .min()
        .unwrap_or(inner.len());
    let list = &inner[start..end];
    // A call opening an item only: the word after FROM, a comma, JOIN or
    // LATERAL, with its parenthesis. `ON (u.k = t.k)` and an alias's column
    // list `e(value)` are parentheses too, and name nothing a function reads.
    // A query opening an item reads the outer row at any depth: it was taken
    // for one that reads nothing around it and run on its own ("missing
    // FROM-clause entry for table t").
    let bytes = list.as_bytes();
    let (mut depth, mut i, mut item_start) = (0usize, 0usize, true);
    while i < bytes.len() {
        match bytes[i] {
            b'\'' => {
                i = crate::core::sql_scan::quoted_end(bytes, i, b'\'');
                item_start = false;
                continue;
            }
            b'(' => {
                if item_start
                    && depth == 0
                    && ["SELECT", "WITH", "VALUES"].iter().any(|w| crate::core::sql_scan::starts_with_keyword(list[i + 1..].trim_start(), w))
                    && let Some(close) = crate::core::rql::expr::matching_paren(list, i)
                {
                    let query = &list[i + 1..close];
                    let named = names_given_in(query);
                    let reads = qualified_names(query).iter().any(|q| {
                        outer_relations.iter().any(|o| o.eq_ignore_ascii_case(q)) && !named.iter().any(|n| n.eq_ignore_ascii_case(q))
                    });
                    if reads {
                        return true;
                    }
                }
                depth += 1;
                item_start = false;
            }
            b')' => depth = depth.saturating_sub(1),
            b',' if depth == 0 => item_start = true,
            c if depth == 0 && (c.is_ascii_alphabetic() || c == b'_') => {
                let word_at = i;
                while i < bytes.len() && (bytes[i].is_ascii_alphanumeric() || matches!(bytes[i], b'_' | b'.')) {
                    i += 1;
                }
                let word = &list[word_at..i];
                if word.eq_ignore_ascii_case("JOIN") || word.eq_ignore_ascii_case("LATERAL") {
                    item_start = true;
                    continue;
                }
                let open = i + list[i..].len() - list[i..].trim_start().len();
                if item_start && bytes.get(open) == Some(&b'(') {
                    if let Some(close) = crate::core::rql::expr::matching_paren(list, open) {
                        let args = &list[open + 1..close];
                        let qualified = qualified_names(args).iter().any(|q| outer_relations.iter().any(|o| o.eq_ignore_ascii_case(q)));
                        // A bare name can only be a column, and a function
                        // opening a FROM list has nothing before it to be a
                        // column of: the outer row's, as PostgreSQL reads it.
                        let bare = list[..word_at].trim().is_empty() && !crate::core::rql::lateral::bare_names(args).is_empty();
                        if qualified || bare {
                            return true;
                        }
                        i = close + 1;
                    }
                }
                item_start = false;
                continue;
            }
            c if !c.is_ascii_whitespace() => item_start = false,
            _ => {}
        }
        i += 1;
    }
    false
}

/// Every name `query` gives a relation it reads, at any depth: a table's own
/// and each alias. A qualifier among them is not a name around it.
fn names_given_in(query: &str) -> Vec<String> {
    use crate::core::rql::lock_set::{is_kw, relation_references, skip_alias, tokens_spanned, Tok};
    let mut out: Vec<String> =
        relation_references(query).into_iter().filter(|r| !r.aliased).map(|r| r.name).collect();
    // A word an alias can be: after a relation's name or a parenthesis.
    let toks = tokens_spanned(query).0;
    // (`WHERE t.id` has a word before it too, and a dot behind.)
    for i in 1..toks.len() {
        // (`FROM t x` leaves `t` to the query around it.)
        let begins = ["FROM", "JOIN", "ONLY", "LATERAL"].iter().any(|w| is_kw(&toks[i - 1], w));
        let follows = !begins && matches!(&toks[i - 1], Tok::Word { .. } | Tok::Punct(')'));
        let qualifies = toks.get(i + 1) == Some(&Tok::Punct('.'));
        if follows && !qualifies && !is_kw(&toks[i], "AS") && skip_alias(&toks, i) > i {
            if let Tok::Word { text, .. } = &toks[i] {
                out.push(text.to_string());
            }
        }
    }
    out
}

/// Every qualifier `q` written as `q.column` in `text`, outside quotes.
fn qualified_names(text: &str) -> Vec<String> {
    let bytes = text.as_bytes();
    let mut out = Vec::new();
    let mut i = 0;
    while i < bytes.len() {
        match bytes[i] {
            b'\'' => {
                i = crate::core::sql_scan::quoted_end(bytes, i, b'\'');
                continue;
            }
            c if c.is_ascii_alphabetic() || c == b'_' || c == b'"' => {
                let start = i;
                if c == b'"' {
                    i = crate::core::sql_scan::quoted_end(bytes, i, b'"');
                } else {
                    while i < bytes.len() && (bytes[i].is_ascii_alphanumeric() || bytes[i] == b'_') {
                        i += 1;
                    }
                }
                if bytes.get(i) == Some(&b'.') && (start == 0 || bytes[start - 1] != b'.') {
                    out.push(text[start..i].trim_matches('"').to_string());
                }
                continue;
            }
            _ => {}
        }
        i += 1;
    }
    out
}

/// The predicate an uncorrelated `EXISTS` becomes once its query has run.
pub fn uncorrelated_exists_predicate(negated: bool, any_rows: bool) -> &'static str {
    // `EXISTS` holds when the query returned something; `NOT EXISTS` when it did
    // not. Either way the answer is the same for every outer row.
    let holds = if negated { !any_rows } else { any_rows };
    if holds { "1 = 1" } else { "1 = 0" }
}

/// Marker for the one case `exists_to_in` cannot express, so the caller can tell
/// it apart from a genuine refusal and take the materialising path instead.
pub(crate) const MULTI_CORRELATION: &str = "EXISTS correlates on more than one column";

/// An `EXISTS` correlating on several columns.
///
/// `outer_refs[i]` pairs with column `i` of `inner_sql`'s result.
#[derive(Debug)]
pub struct MultiCorrelatedExists {
    pub inner_sql: String,
    pub outer_refs: Vec<String>,
    pub negated: bool,
}

/// Describes an `EXISTS` that correlates on more than one column, or `None` when
/// it correlates on one (which `exists_to_in` handles as an `IN`).
pub fn multi_correlated_exists(
    clause: &ExistsClause,
    outer_relations: &[String],
) -> Option<Result<MultiCorrelatedExists, String>> {
    match exists_to_in(clause, outer_relations) {
        Ok(_) => None,
        Err(e) if e == MULTI_CORRELATION => Some(exists_parts(clause, outer_relations)),
        // Any other refusal stays a refusal; the caller reports it.
        Err(_) => None,
    }
}

/// Re-parses an `EXISTS` to project every correlated inner column.
fn exists_parts(
    clause: &ExistsClause,
    outer_relations: &[String],
) -> Result<MultiCorrelatedExists, String> {
    let inner = clause.inner_sql.trim();
    let from_at = crate::core::rql::join::find_keyword(inner, "FROM", 0)
        .ok_or_else(|| "the SELECT inside EXISTS has no FROM clause".to_string())?;
    let after_from = &inner[from_at + "FROM".len()..];
    let where_at = crate::core::rql::join::find_keyword(after_from, "WHERE", 0);
    let relation_text = match where_at {
        Some(w) => after_from[..w].trim(),
        None => after_from.trim(),
    };
    let names = inner_names(relation_text);
    let where_clause = match where_at {
        None => return Err("an EXISTS with no WHERE clause correlates nothing".to_string()),
        Some(w) => unwrap_parens(after_from[w + "WHERE".len()..].trim()),
    };

    let mut outer_refs: Vec<String> = Vec::new();
    let mut inner_refs: Vec<String> = Vec::new();
    let mut rest: Vec<String> = Vec::new();

    for conjunct in crate::core::rql::join::split_conjuncts(where_clause) {
        let term = unwrap_parens(conjunct.trim());
        // An `OR` is no equality, whatever its first branch is.
        let equals = if crate::core::rql::join::is_disjunction(term) { None } else { find_bare_equals(term) };
        let Some(eq) = equals else {
            rest.push(term.to_string());
            continue;
        };
        let lhs = unwrap_parens(term[..eq].trim());
        let rhs = unwrap_parens(term[eq + 1..].trim());
        match (
            qualifier_of(lhs, &names, outer_relations),
            qualifier_of(rhs, &names, outer_relations),
        ) {
            (Side::Inner, Side::Outer) => {
                outer_refs.push(rhs.to_string());
                inner_refs.push(lhs.to_string());
            }
            (Side::Outer, Side::Inner) => {
                outer_refs.push(lhs.to_string());
                inner_refs.push(rhs.to_string());
            }
            _ => rest.push(term.to_string()),
        }
    }

    if outer_refs.len() < 2 {
        return Err("EXISTS does not correlate on more than one column".to_string());
    }

    let projection = inner_refs.join(", ");
    let inner_sql = if rest.is_empty() {
        format!("SELECT {} FROM {}", projection, relation_text)
    } else {
        format!(
            "SELECT {} FROM {} WHERE {}",
            projection,
            relation_text,
            crate::core::rql::join::all_of(&rest)
        )
    };

    Ok(MultiCorrelatedExists {
        inner_sql,
        outer_refs,
        negated: clause.negated,
    })
}

/// Expands a multi-column `EXISTS` into a predicate over the rows its subquery
/// produced.
///
/// `EXISTS` becomes a disjunction of full tuple matches, `NOT EXISTS` its De
/// Morgan dual — a conjunction of "differs in at least one column". Both are
/// exact: the tuples are compared as tuples, so no pair is matched that does not
/// exist, which is precisely what a per-column `IN` gets wrong.
///
/// The inner query runs **once**, like the `IN` path, rather than once per outer
/// row.
///
/// `value_read` as for [`exists_to_in_pinned`]: a tuple match over a NULL
/// outer column is NULL, and the `EXISTS` is false.
pub fn multi_exists_predicate(
    spec: &MultiCorrelatedExists,
    rows: &[Row],
    exact_text: &[bool],
    value_read: bool,
) -> Result<String, String> {
    let mut groups: Vec<String> = Vec::with_capacity(rows.len());
    for row in rows {
        if row.columns.len() != spec.outer_refs.len() {
            return Err(format!(
                "the EXISTS subquery returned {} columns but correlates on {}",
                row.columns.len(),
                spec.outer_refs.len()
            ));
        }
        // An inner row with a NULL in a correlated column equals no outer row,
        // so it can neither satisfy `EXISTS` nor defeat `NOT EXISTS`. Rendered,
        // it became `a.x = NULL`, which the predicate parser refused.
        if row
            .columns
            .iter()
            .any(|c| c.column_type == DbType::NULL)
        {
            continue;
        }
        let mut terms: Vec<String> = Vec::with_capacity(row.columns.len());
        for (at, (outer, column)) in spec.outer_refs.iter().zip(row.columns.iter()).enumerate() {
            let exact = exact_text.get(at).copied().unwrap_or(true);
            let literal = compared_subquery_literal(&column.column_type, column.data.into_slice(), exact)
                .ok_or_else(|| {
                    format!(
                        "the EXISTS subquery returned a {} value that cannot be compared",
                        column.column_type
                    )
                })?;
            terms.push(format!(
                "{} {} {}",
                outer,
                if spec.negated { "!=" } else { "=" },
                literal
            ));
        }
        let joiner = if spec.negated { " OR " } else { " AND " };
        groups.push(format!("({})", terms.join(joiner)));
    }

    if groups.is_empty() {
        // Nothing to match: `EXISTS` is false for every row, `NOT EXISTS` true.
        let holds = if spec.negated { "1 = 1" } else { "1 = 0" };
        return Ok(if value_read { format!("({holds})") } else { holds.to_string() });
    }

    let joiner = if spec.negated { " AND " } else { " OR " };
    if spec.negated {
        // An outer row with a NULL in any correlated column matches no inner
        // row, so `NOT EXISTS` holds for it; `a.x != 1` alone would be unknown
        // for it and drop it.
        let nulls: Vec<String> = spec
            .outer_refs
            .iter()
            .map(|outer| format!("{} IS NULL", outer))
            .collect();
        return Ok(format!(
            "({} OR ({}))",
            nulls.join(" OR "),
            groups.join(joiner)
        ));
    }
    if value_read {
        let known: Vec<String> = spec
            .outer_refs
            .iter()
            .map(|outer| format!("{} IS NOT NULL", outer))
            .collect();
        return Ok(format!("({} AND ({}))", known.join(" AND "), groups.join(joiner)));
    }
    Ok(format!("({})", groups.join(joiner)))
}

/// Every table name and alias the `FROM` clause inside an `EXISTS` introduces.
///
/// A joined `EXISTS` has several. Without the full set, a term qualified by the
/// second relation reads as `Unknown` rather than `Inner`, and the correlation
/// is never found.
/// The relations named by every FROM list of `sql` other than the one at
/// `top` (its own): those of its derived tables and nested subqueries, each
/// list read up to its clause's end within its parentheses.
fn nested_from_names(sql: &str, top: usize) -> Vec<String> {
    let bytes = sql.as_bytes();
    let mut names = Vec::new();
    let mut i = 0usize;
    while i < bytes.len() {
        match bytes[i] {
            b'\'' => {
                i += 1;
                while i < bytes.len() && bytes[i] != b'\'' {
                    i += 1;
                }
                i += 1;
                continue;
            }
            b'"' => {
                i += 1;
                while i < bytes.len() && bytes[i] != b'"' {
                    i += 1;
                }
                i += 1;
                continue;
            }
            _ => {}
        }
        let word_start = i == 0 || !(bytes[i - 1].is_ascii_alphanumeric() || bytes[i - 1] == b'_');
        let is_from = word_start
            && i != top
            && bytes.len() >= i + 4
            && bytes[i..i + 4].eq_ignore_ascii_case(b"FROM")
            && bytes.get(i + 4).is_none_or(|b| !(b.is_ascii_alphanumeric() || *b == b'_'));
        if is_from {
            // The end of the group the list is in.
            let mut depth = 0i32;
            let mut close = bytes.len();
            let mut k = i + 4;
            while k < bytes.len() {
                match bytes[k] {
                    b'\'' => {
                        k += 1;
                        while k < bytes.len() && bytes[k] != b'\'' {
                            k += 1;
                        }
                    }
                    b'(' => depth += 1,
                    b')' => {
                        if depth == 0 {
                            close = k;
                            break;
                        }
                        depth -= 1;
                    }
                    _ => {}
                }
                k += 1;
            }
            let list = &sql[i + 4..close];
            let end = ["WHERE", "GROUP", "ORDER", "LIMIT", "HAVING", "UNION", "INTERSECT", "EXCEPT", "WINDOW"]
                .iter()
                .filter_map(|kw| crate::core::rql::join::find_keyword(list, kw, 0))
                .min()
                .unwrap_or(list.len());
            names.extend(inner_names(list[..end].trim()));
            i += 4;
            continue;
        }
        i += 1;
    }
    names
}

fn inner_names(relation_text: &str) -> Vec<String> {
    use crate::core::rql::join::find_keyword;
    // Split at `JOIN` and cut each piece at its `ON`, both only outside
    // parentheses: a derived table's own body has keywords of its own.
    let mut pieces: Vec<&str> = Vec::new();
    let mut rest = relation_text;
    loop {
        match find_keyword(rest, "JOIN", 0) {
            Some(at) => {
                pieces.push(&rest[..at]);
                rest = &rest[at + "JOIN".len()..];
            }
            None => {
                pieces.push(rest);
                break;
            }
        }
    }

    // `FROM a x, unnest(x.v) k(e)`: each comma-separated item names a
    // relation of its own.
    let pieces: Vec<&str> = pieces
        .into_iter()
        .flat_map(|piece| {
            let body = match find_keyword(piece, "ON", 0) {
                Some(at) => &piece[..at],
                None => piece,
            };
            crate::core::sql_scan::split_top_level(body, b',')
        })
        .collect();
    let mut names: Vec<String> = Vec::new();
    for piece in pieces {
        let mut body = piece.trim();
        if body.len() > 7 && body.as_bytes()[..7].eq_ignore_ascii_case(b"LATERAL") && !body.as_bytes()[7].is_ascii_alphanumeric() {
            body = body[7..].trim_start();
        }
        // A derived table or `(VALUES …)` is named by the alias after its
        // closing parenthesis, and only by that: read as words, `(SELECT id
        // FROM mt) AS t` named `id`, so `t.id` counted as an outer column and
        // `t.id = s.id` was refused as a comparison that is not `=`.
        if body.starts_with('(') {
            if let Some(close) = crate::core::sql_scan::matching_close(body, 0) {
                let mut after = body[close + 1..].trim_start();
                if after.len() > 2 && after.as_bytes()[..2].eq_ignore_ascii_case(b"AS") && after.as_bytes()[2].is_ascii_whitespace() {
                    after = after[2..].trim_start();
                }
                let alias: &str = after.split(|c: char| c.is_whitespace() || c == '(').next().unwrap_or("");
                if !alias.is_empty() {
                    names.push(alias.trim_matches('"').to_string());
                }
            }
            continue;
        }
        // A table function (`unnest(x.v) WITH ORDINALITY AS k(e, n)`) is
        // named by its alias, or without one by the function's name: read
        // as words, its name was `WITH`, and `k.e` counted as an outer
        // column, so the subquery holding it was refused as correlated.
        let ident_end = body.find(|c: char| !(c.is_ascii_alphanumeric() || c == '_' || c == '.')).unwrap_or(body.len());
        if ident_end > 0
            && body[ident_end..].trim_start().starts_with('(')
            && let Some(close) = {
                let open = body.len() - body[ident_end..].trim_start().len();
                crate::core::sql_scan::matching_close(body, open)
            }
        {
            let mut after = body[close + 1..].trim_start();
            for word in ["WITH", "ORDINALITY", "AS"] {
                if after.get(..word.len()).is_some_and(|h| h.eq_ignore_ascii_case(word))
                    && after.as_bytes().get(word.len()).is_none_or(|b| b.is_ascii_whitespace() || *b == b'(')
                {
                    after = after[word.len()..].trim_start();
                }
            }
            let alias: &str = after.split(|c: char| c.is_whitespace() || c == '(').next().unwrap_or("");
            let function = body[..ident_end].rsplit('.').next().unwrap_or("");
            names.push(if alias.is_empty() { function } else { alias }.trim_matches('"').to_string());
            continue;
        }
        let mut tokens = body.split_whitespace().filter(|t| {
            !matches!(
                t.to_ascii_uppercase().as_str(),
                "LEFT" | "RIGHT" | "INNER" | "OUTER" | "CROSS" | "FULL" | "AS" | "NATURAL"
            )
        });
        // An aliased relation is named by its alias alone, as SQL scopes it:
        // in `FROM sv s2 WHERE s2.id = sv.id` the `sv` is the outer query's.
        // Counted as the subquery's own, that correlation read as `s2.id =
        // s2.id`, the EXISTS as uncorrelated, and it held for every row.
        if let Some(table) = tokens.next() {
            let name = tokens.next().unwrap_or(table);
            names.push(name.trim_matches('"').to_string());
        }
    }
    names
}

/// An `EXISTS` body whose inner joins compare with an outer column in their
/// `ON`, with those terms moved to its `WHERE`: `FROM s JOIN t prior ON
/// prior.sid = s.id AND prior.ix < task.ix WHERE s.id = task.sid` is `FROM s
/// JOIN t prior ON prior.sid = s.id WHERE prior.ix < task.ix AND (s.id =
/// task.sid)`. For an inner join the two are the same filter. Every pass that
/// runs a correlated subquery reads its correlation from the `WHERE` only, so
/// one left in an `ON` was run without the outer row ("missing FROM-clause
/// entry for table \"task\"").
///
/// A term is outer when it names a qualifier none of the body's own relations
/// has. An outer join's `ON` is left alone: moved, it would drop the rows the
/// join keeps. Anything this cannot read is returned as written.
pub(crate) fn hoist_outer_on_terms(inner: &str) -> String {
    use crate::core::rql::join::find_keyword;
    let Some(from_at) = find_keyword(inner, "FROM", 0) else {
        return inner.to_string();
    };
    let rel_start = from_at + "FROM".len();
    let after_from = &inner[rel_start..];
    if find_keyword(after_from, "JOIN", 0).is_none() {
        return inner.to_string();
    }
    let clause_end = |text: &str| -> usize {
        ["WHERE", "GROUP", "HAVING", "WINDOW", "ORDER", "LIMIT", "OFFSET", "FETCH", "FOR"]
            .iter()
            .filter_map(|k| find_keyword(text, k, 0))
            .min()
            .unwrap_or(text.len())
    };
    let rel_len = clause_end(after_from);
    let relation_text = &after_from[..rel_len];
    let names: Vec<String> = inner_names(relation_text).iter().map(|n| n.to_ascii_lowercase()).collect();
    if names.is_empty() {
        return inner.to_string();
    }
    let names_outer = |term: &str| -> bool {
        let bytes = term.as_bytes();
        let mut i = 0usize;
        while i < bytes.len() {
            match bytes[i] {
                b'\'' => i = crate::core::sql_scan::quoted_end(bytes, i, b'\''),
                b'"' | b'_' | b'a'..=b'z' | b'A'..=b'Z' => {
                    let start = i;
                    if bytes[i] == b'"' {
                        i = crate::core::sql_scan::quoted_end(bytes, i, b'"');
                    } else {
                        while i < bytes.len() && (bytes[i].is_ascii_alphanumeric() || bytes[i] == b'_') {
                            i += 1;
                        }
                    }
                    if bytes.get(i) == Some(&b'.') {
                        let qualifier = term[start..i].trim_matches('"').to_ascii_lowercase();
                        if !names.contains(&qualifier) {
                            return true;
                        }
                    }
                    // Skip the rest of a dotted name.
                    while i < bytes.len() && (bytes[i] == b'.' || bytes[i].is_ascii_alphanumeric() || bytes[i] == b'_') {
                        i += 1;
                    }
                }
                _ => i += 1,
            }
        }
        false
    };
    const JOIN_WORDS: &[&str] = &["LEFT", "RIGHT", "FULL", "OUTER", "INNER", "CROSS", "NATURAL"];
    let mut joins: Vec<usize> = Vec::new();
    let mut at = 0;
    while let Some(found) = find_keyword(&relation_text[at..], "JOIN", 0) {
        joins.push(at + found);
        at += found + "JOIN".len();
    }
    // (start, end, replacement) in relation_text, and the terms moved out.
    let mut edits: Vec<(usize, usize, String)> = Vec::new();
    let mut hoisted: Vec<String> = Vec::new();
    for (k, &join_at) in joins.iter().enumerate() {
        let kind = relation_text[..join_at].split_whitespace().next_back().unwrap_or("").to_ascii_uppercase();
        if matches!(kind.as_str(), "LEFT" | "RIGHT" | "FULL" | "OUTER" | "CROSS" | "NATURAL") {
            continue;
        }
        let seg_start = join_at + "JOIN".len();
        let seg_end = joins.get(k + 1).copied().unwrap_or(relation_text.len());
        let segment = &relation_text[seg_start..seg_end];
        let Some(on_at) = find_keyword(segment, "ON", 0) else {
            continue;
        };
        let cond_start = seg_start + on_at + "ON".len();
        // The words that open the next join belong to it, not to this `ON`.
        let mut cond_end = seg_end;
        loop {
            let head = relation_text[cond_start..cond_end].trim_end();
            let Some(last) = head.split_whitespace().next_back() else { break };
            if JOIN_WORDS.iter().any(|w| last.eq_ignore_ascii_case(w)) {
                cond_end = cond_start + head.len() - last.len();
            } else {
                cond_end = cond_start + head.len();
                break;
            }
        }
        let cond = &relation_text[cond_start..cond_end];
        let mut kept: Vec<String> = Vec::new();
        let mut moved: Vec<String> = Vec::new();
        for term in crate::core::rql::join::split_conjuncts(unwrap_parens(cond)) {
            let term = term.trim();
            if names_outer(term) { moved.push(term.to_string()) } else { kept.push(term.to_string()) }
        }
        if moved.is_empty() {
            continue;
        }
        let new_cond = if kept.is_empty() { "TRUE".to_string() } else { crate::core::rql::join::all_of(&kept) };
        edits.push((cond_start, cond_end, format!(" {} ", new_cond)));
        hoisted.extend(moved);
    }
    if hoisted.is_empty() {
        return inner.to_string();
    }
    let mut relation = relation_text.to_string();
    for (start, end, replacement) in edits.into_iter().rev() {
        relation.replace_range(start..end, &replacement);
    }
    let rest = &after_from[rel_len..];
    let moved = hoisted.iter().map(|t| crate::core::rql::join::bracketed(t)).collect::<Vec<_>>().join(" AND ");
    let tail = match find_keyword(rest, "WHERE", 0) {
        Some(0) => {
            let body = &rest["WHERE".len()..];
            let body_end = clause_end(body).min(body.len());
            // `clause_end` counts WHERE too; the body holds none at top level.
            format!("WHERE {} AND ({}) {}", moved, body[..body_end].trim(), &body[body_end..])
        }
        _ => format!("WHERE {} {}", moved, rest),
    };
    format!("{}{} {}", &inner[..rel_start], relation.trim_end(), tail).trim().to_string()
}

/// Whether `term` reads a column qualified by one of the outer relations, a
/// name the subquery does not give its own relations. Quoted text is skipped.
fn names_outer_column(term: &str, inner: &[String], outer_relations: &[String]) -> bool {
    let bytes = term.as_bytes();
    let is_name = |b: u8| b.is_ascii_alphanumeric() || b == b'_' || b == b'"' || !b.is_ascii();
    let mut i = 0usize;
    while i < bytes.len() {
        if bytes[i] == b'\'' {
            i += 1;
            while i < bytes.len() && bytes[i] != b'\'' {
                i += 1;
            }
            i += 1;
            continue;
        }
        if is_name(bytes[i]) {
            let start = i;
            while i < bytes.len() && (is_name(bytes[i]) || bytes[i] == b'.') {
                i += 1;
            }
            if matches!(qualifier_of(&term[start..i], inner, outer_relations), Side::Outer)
                && term[start..i].contains('.')
            {
                return true;
            }
            continue;
        }
        i += 1;
    }
    false
}

/// Whether a cast to `target` (one `::type`) is one the evaluator applies
/// exactly as PostgreSQL does: a type with no modifier, NUMERIC / DECIMAL
/// with `(p, s)` (rounded, 22003 past the precision), or a text or time type
/// with the modifier `expr::CastTypmod` applies.
fn placeable_cast(target: &str) -> bool {
    let t = target.trim().to_ascii_lowercase();
    if t.is_empty()
        || !t.bytes().all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b' ' | b'(' | b')' | b',' | b'[' | b']' | b'"'))
    {
        return false;
    }
    // No type's name has these: `int or x is null` is a condition.
    if t.split(|c: char| !c.is_ascii_alphanumeric() && c != '_').any(|w| matches!(w, "and" | "or" | "is" | "not" | "in" | "like" | "between")) {
        return false;
    }
    let base = t.split('(').next().unwrap_or("").trim().trim_matches('"');
    // Every modifier the evaluator applies exactly (`expr::CastTypmod`):
    // `varchar(n)` and `character(n)` cut (and `character(n)` compares
    // without trailing spaces, as its literals are read), and `timestamp(p)`,
    // `time(p)`, `timetz(p)` and `interval(p)` round half away from zero.
    !t.contains('(')
        || matches!(
            base,
            "numeric"
                | "decimal"
                | "varchar"
                | "character varying"
                | "char varying"
                | "char"
                | "character"
                | "bpchar"
                | "nchar"
                | "timestamp"
                | "timestamptz"
                | "time"
                | "timetz"
                | "interval"
        )
}

fn qualifier_of(reference: &str, inner: &[String], outer_relations: &[String]) -> Side {
    // A cast of the reference (`t.id::bigint`, `u.y::text`, `x::numeric(10,
    // 2)`) keeps its side: ORMs write them, and the `IN` rewrite carries the
    // cast with the column. Only a type may follow `::`.
    //
    // Not a cast whose value this engine does not compute as PostgreSQL does
    // (`placeable_cast`): those keep no side, and the EXISTS is refused
    // (0A000) rather than answered wrong. The modifiers of `varchar(n)`,
    // `character(n)`, `timestamp(p)`, `time(p)`, `timetz(p)` and
    // `interval(p)` are applied (`expr::CastTypmod`), so they place.
    let cleaned = match reference.trim().split_once("::") {
        Some((column, cast)) if cast.split("::").all(placeable_cast) => column.trim(),
        _ => reference.trim(),
    };
    // Only a column reference has a side: `t.x + 1` is an expression over
    // one, which the `IN` rewrite cannot place (it came out as `t.x + 1 IN
    // (…)`, a syntax error), so it is no correlation.
    let mut segments: Vec<&str> = Vec::new();
    let bytes = cleaned.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        let start = i;
        if bytes[i] == b'"' {
            i = crate::core::sql_scan::quoted_end(bytes, i, b'"');
            segments.push(cleaned[start..i].trim_matches('"'));
        } else {
            while i < bytes.len() && (bytes[i].is_ascii_alphanumeric() || matches!(bytes[i], b'_' | b'$') || bytes[i] >= 0x80) {
                i += 1;
            }
            if i == start {
                return Side::Unknown;
            }
            segments.push(&cleaned[start..i]);
        }
        match bytes.get(i) {
            None => break,
            Some(b'.') => i += 1,
            Some(_) => return Side::Unknown,
        }
    }
    let qualifier = match segments.len() {
        // An unqualified name inside the subquery belongs to the subquery's
        // own relation, which is how SQL resolves it.
        0 | 1 => return Side::Inner,
        // `q.col`, or `schema.q.col` (Prisma's `"public"."t"."id"`): the
        // relation is the segment before the column.
        n => segments[n - 2],
    };

    if inner.iter().any(|n| n.eq_ignore_ascii_case(qualifier)) {
        Side::Inner
    } else if outer_relations
        .iter()
        .any(|r| r.eq_ignore_ascii_case(qualifier))
    {
        Side::Outer
    } else {
        Side::Unknown
    }
}

/// Position of a top-level `=` that is not part of `<=`, `>=` or `!=`.
fn find_bare_equals(term: &str) -> Option<usize> {
    let bytes = term.as_bytes();
    let mut depth = 0usize;
    for (i, b) in bytes.iter().enumerate() {
        match b {
            b'(' => depth += 1,
            b')' => depth = depth.saturating_sub(1),
            b'=' if depth == 0 => {
                let prev = if i == 0 { b' ' } else { bytes[i - 1] };
                if matches!(prev, b'<' | b'>' | b'!' | b'=') {
                    return None;
                }
                return Some(i);
            }
            _ => {}
        }
    }
    None
}

/// A value as stored in the column `field`, as the SQL literal for its type:
/// a `NUMERIC(p, s)` at its declared scale, at which its bytes are held.
/// [`value_to_literal`] reads a sixteen-byte `NUMERIC` at the engine's nine
/// places, so a duplicate key's message showed a NUMERIC(8,3) 1.500 as
/// 0.0000015.
pub fn stored_value_literal(field: &crate::core::row::schema::SchemaField, bytes: &[u8]) -> Option<String> {
    if field.db_type == DbType::DECIMAL {
        if let (Some(scale), Ok(raw)) = (field.scale, <[u8; 16]>::try_from(bytes)) {
            return Some(value_codec::format_decimal_scaled(i128::from_le_bytes(raw), scale));
        }
    }
    value_to_literal(&field.db_type, bytes)
}

/// Renders one column value as the SQL literal for its type.
pub fn value_to_literal(db_type: &DbType, bytes: &[u8]) -> Option<String> {
    fn le<const N: usize>(b: &[u8]) -> Option<[u8; N]> {
        if b.len() != N {
            return None;
        }
        let mut a = [0u8; N];
        a.copy_from_slice(b);
        Some(a)
    }

    Some(match db_type {
        DbType::STRING | DbType::BPCHAR(_) => value_codec::quote_sql(std::str::from_utf8(bytes).ok()?),
        // A `json` value is its text as written; quoted, it is read back as
        // that text again (into a `json` column, checked to be one document).
        DbType::JSONTEXT => value_codec::quote_sql(std::str::from_utf8(bytes).ok()?),
        // Its canonical text, which reads back as the same vector.
        DbType::TSVECTOR => value_codec::quote_sql(std::str::from_utf8(bytes).ok()?),
        // As `records::read_held` reads it back, fields and types.
        DbType::RECORD => value_codec::quote_sql(&crate::core::rql::records::held(bytes)),
        DbType::UUID => value_codec::quote_sql(&value_codec::format_uuid(bytes)),
        DbType::INET => value_codec::quote_sql(&value_codec::format_inet(bytes)?),
        DbType::CIDR => format!("{}::cidr", value_codec::quote_sql(&value_codec::format_cidr(bytes)?)),
        // A `timestamp` (without time zone) has the same eight bytes and
        // text; it had no arm, and `(SELECT now()::timestamp)` was refused.
        DbType::DATETIME | DbType::TIMESTAMP => {
            // Its stored microseconds, which either type reads back as they
            // are: with UTC's offset once a bare text would be read in the
            // session's zone. One said to be a `TIMESTAMP` is a wall clock,
            // and bare: a `timestamptz` that reads it takes the instant it
            // names here, as PostgreSQL's cast does. (`DATETIME` alone does
            // not say which of the two it is; a caller that knows it is an
            // instant writes [`zoned_timestamp_literal`].)
            let us = i64::from_le_bytes(le::<8>(bytes)?);
            value_codec::quote_sql(&if *db_type == DbType::TIMESTAMP || crate::core::session_zone::current().is_utc() {
                value_codec::format_timestamp_us(us)
            } else {
                value_codec::format_timestamptz_us(us)
            })
        }
        // A result value may carry its own display scale (an `AVG`); see
        // `value_codec::decimal_cell_with_scale`.
        DbType::DECIMAL if crate::core::rql::wide_numeric::is_wide_cell(bytes) => crate::core::rql::wide_numeric::WideNum::from_wide_cell(bytes)?.to_text(),
        DbType::DECIMAL => match value_codec::split_decimal_cell(bytes)? {
            (v, Some(own)) => value_codec::format_decimal_scaled(v, own),
            (v, None) => value_codec::format_decimal(v),
        },
        DbType::BOOL => if bytes.first().copied().unwrap_or(0) != 0 {
            "1"
        } else {
            "0"
        }
        .to_string(),
        DbType::I8 => i8::from_le_bytes(le::<1>(bytes)?).to_string(),
        DbType::I16 => i16::from_le_bytes(le::<2>(bytes)?).to_string(),
        DbType::I32 => i32::from_le_bytes(le::<4>(bytes)?).to_string(),
        DbType::I64 => i64::from_le_bytes(le::<8>(bytes)?).to_string(),
        DbType::I128 => i128::from_le_bytes(le::<16>(bytes)?).to_string(),
        DbType::U8 => u8::from_le_bytes(le::<1>(bytes)?).to_string(),
        DbType::U16 => u16::from_le_bytes(le::<2>(bytes)?).to_string(),
        DbType::U32 => u32::from_le_bytes(le::<4>(bytes)?).to_string(),
        DbType::U64 => u64::from_le_bytes(le::<8>(bytes)?).to_string(),
        DbType::U128 => u128::from_le_bytes(le::<16>(bytes)?).to_string(),
        // PostgreSQL's text for the float (`1e+20`, `1e-07`), which reads
        // back as the same float; a value with no digits (`NaN`,
        // `Infinity`) is a quoted literal, which a float column reads as one
        // and a bare word is not.
        DbType::F32 => {
            let v = f32::from_le_bytes(le::<4>(bytes)?);
            let text = value_codec::pg_float4_text(v);
            if v.is_finite() { text } else { value_codec::quote_sql(&text) }
        }
        DbType::F64 => {
            let v = f64::from_le_bytes(le::<8>(bytes)?);
            let text = value_codec::pg_float8_text(v);
            if v.is_finite() { text } else { value_codec::quote_sql(&text) }
        }
        DbType::CHAR => value_codec::quote_sql(value_codec::legacy_char_text(bytes)),
        // A document that has already been rebuilt — the bytes ARE the JSON
        // text, so it needs quoting and nothing else. Without this arm a
        // shredded JSON column had no literal form and materialising any
        // derived table that selected one failed the whole statement.
        DbType::JSON => value_codec::quote_sql(std::str::from_utf8(bytes).ok()?),
        // A stored document, written back as the JSON text a `JSONB` column
        // takes. Materialising a subquery carries every column of its select
        // list through a real table — a paginated count is written that way —
        // so a document with no literal form failed the whole statement rather
        // than just its own column.
        DbType::JSONB => {
            if bytes.is_empty() {
                "NULL".to_string()
            } else {
                // Rendered, not decoded: a decoded `Value` holds a fraction
                // as a `f64`, so `1.000000000000000000001` came back as `1.0`,
                // and a number past the `f64` range had no literal at all.
                let mut text = Vec::with_capacity(bytes.len());
                crate::core::jsonb::render_text_into(bytes, &mut text).ok()?;
                value_codec::quote_sql(std::str::from_utf8(&text).ok()?)
            }
        }
        // The types stored in PostgreSQL's own wire layout. Their literal form
        // is their text form quoted — which is exactly what a client would have
        // written to put the value there, so the round trip is closed.
        //
        // Reaching here matters for more than subqueries: `value_to_literal` is
        // also what renders a `::text` cast, and without these arms
        // `hardware_status::text` failed with "BIT cannot be rendered as text"
        // rather than yielding the bits.
        DbType::INTERVAL => value_codec::quote_sql(&crate::core::pg_types::format_interval(bytes)?),
        DbType::MACADDR | DbType::MACADDR8 => {
            value_codec::quote_sql(&crate::core::pg_types::format_macaddr(bytes))
        }
        DbType::BIT | DbType::VARBIT => {
            value_codec::quote_sql(&crate::core::pg_types::format_bit_string(bytes)?)
        }
        DbType::DATE => value_codec::quote_sql(&crate::core::pg_types::format_date(bytes)?),
        DbType::TIME => value_codec::quote_sql(&crate::core::pg_types::format_time(bytes)?),
        DbType::TIMETZ => value_codec::quote_sql(&crate::core::pg_types::format_timetz(bytes)?),
        DbType::POINT => value_codec::quote_sql(&crate::core::pg_types::format_point(bytes)?),
        DbType::LINE => value_codec::quote_sql(&crate::core::pg_types::format_line(bytes)?),
        DbType::LSEG => value_codec::quote_sql(&crate::core::pg_types::format_lseg(bytes)?),
        DbType::BOX => value_codec::quote_sql(&crate::core::pg_types::format_box(bytes)?),
        DbType::PATH => value_codec::quote_sql(&crate::core::pg_types::format_path(bytes)?),
        DbType::VECTOR | DbType::HALFVEC | DbType::SPARSEVEC => value_codec::quote_sql(&crate::core::vector::format_stored(bytes)?),
        DbType::POLYGON => value_codec::quote_sql(&crate::core::pg_types::format_polygon(bytes)?),
        DbType::CIRCLE => value_codec::quote_sql(&crate::core::pg_types::format_circle(bytes)?),
        DbType::INT4RANGE
        | DbType::INT8RANGE
        | DbType::NUMRANGE
        | DbType::TSRANGE
        | DbType::TSTZRANGE
        | DbType::DATERANGE => {
            value_codec::quote_sql(&crate::core::pg_types::format_range(db_type, bytes)?)
        }
        // Variable-width types whose literal is their own text syntax.
        DbType::BYTEA => value_codec::quote_sql(&value_codec::format_bytea(bytes)),
        DbType::ARRAY => value_codec::quote_sql(&value_codec::format_array_as(bytes, false)?),
        // An empty value is how a NULL arrives for a variable-width column.
        // Anything else of an unknown type has no faithful literal, and
        // inventing one would store a value nobody wrote.
        DbType::NULL => "NULL".to_string(),
        _ => return None,
    })
}

/// Turns the rows a subquery returned into the parenthesised list that replaces
/// it.
///
/// An empty result yields `()`. The `IN` desugaring reads that as a predicate
/// that cannot hold, which is what `x IN (empty set)` means — rather than a
/// syntax error, which is what an empty list would be if a user had written it.
///
/// Duplicates are rendered once: membership does not depend on multiplicity,
/// and every value in the list becomes one comparison per scanned outer row.
///
/// A NULL is left out of the list and reported as the second element instead.
/// It equals nothing, so for `IN` dropping it is exact in a filter; for
/// `NOT IN` it makes the predicate never true, which the caller expresses —
/// rendered as a literal it reached the predicate parser as an unknown
/// identifier.
///
/// `document` says the column is a stored document. A scan reports one as
/// text, and rendered as text its encoded bytes made a literal no document
/// parses from, so `doc IN (SELECT doc FROM t)` was refused outright. It is
/// rendered as the document it is, and duplicates are found by value.
/// A subquery's value as the literal it is substituted as. A text value
/// with trailing spaces from a text column (`exact_text`) is written as the
/// text expression `('…' || '')`: compared with a `character(n)` column
/// PostgreSQL compares a subquery's text value as text, exactly — in `IN
/// (SELECT …)` and `= (SELECT …)` alike — where an untyped `'ab  '` is
/// `'ab'`. An expression keeps that through the rewrite, which reads an `IN`
/// list's typed literals as the column's type, as a written list is. One
/// from a `character(n)` or `character varying` column compares
/// blank-padded and is written untyped. Without trailing spaces the two
/// readings agree. The exact `('…' || '')` shape is what the rewrite knows
/// a substituted value by, and keeps exact inside an `IN` list over
/// `character(n)` (`predicate_rewrite::spell_out_list_or_range`), where a
/// computed item written in the statement is read blank-padded.
/// A `timestamptz` value's literal, with its offset in the session's zone.
/// Read back into a `timestamp` column the zone is discarded and the value is
/// its wall clock here, as PostgreSQL casts it; into a `timestamptz` one it is
/// the same instant.
pub fn zoned_timestamp_literal(bytes: &[u8]) -> Option<String> {
    let us = i64::from_le_bytes(bytes.try_into().ok()?);
    Some(value_codec::quote_sql(&value_codec::show_timestamptz_us(us)))
}

/// A `timestamp` value's literal: its wall clock, bare. A `timestamptz` column
/// reads it in the session's zone, as PostgreSQL's assignment cast does.
pub fn bare_timestamp_literal(bytes: &[u8]) -> Option<String> {
    let us = i64::from_le_bytes(bytes.try_into().ok()?);
    Some(value_codec::quote_sql(&value_codec::format_timestamp_us(us)))
}

pub fn subquery_literal(db_type: &DbType, bytes: &[u8], exact_text: bool) -> Option<String> {
    // A finite float as a typed `float8` constant, `'0.1'::float8`, a `real`
    // widened to the double it is (`value_codec::widened_real_text`). The
    // comparison it lands in is PostgreSQL's float one: a float column reads
    // the number, and an integer or NUMERIC column is compared through its
    // nearest double (`predicate_rewrite::exact_against_float`). Written as
    // bare digits it was a NUMERIC constant: `n IN (SELECT f8 …)` compared a
    // NUMERIC(30,9) 1234567890.123456789 exactly with 1234567890.1234567 and
    // missed it, and `f8 IN (SELECT f4 …)` missed every widened value.
    let float = match *db_type {
        DbType::F32 => <[u8; 4]>::try_from(bytes)
            .ok()
            .map(f32::from_le_bytes)
            .filter(|v| v.is_finite())
            .map(value_codec::widened_real_text),
        DbType::F64 => <[u8; 8]>::try_from(bytes)
            .ok()
            .map(f64::from_le_bytes)
            .filter(|v| v.is_finite())
            .map(value_codec::pg_float8_text),
        _ => None,
    };
    if let Some(text) = float {
        return Some(format!("{}::float8", value_codec::quote_sql(&text)));
    }
    let literal = value_to_literal(db_type, bytes)?;
    Some(if exact_text && *db_type == DbType::STRING && bytes.last() == Some(&b' ') {
        format!("({literal} || '')")
    } else {
        literal
    })
}

/// [`subquery_literal`] for a value a column is compared with (`IN`, a
/// quantified comparison, `EXISTS`): a timestamp off midnight keeps its type,
/// as a folded constant does (`executor::fold_constants_in_predicate`), so a
/// `date` column is compared with it as a timestamp. Bare, `d IN (SELECT ts
/// …)` read it as a date and matched the whole day. A scalar subquery's value
/// is not written so: it also stands in select lists, typed by other means.
pub fn compared_subquery_literal(db_type: &DbType, bytes: &[u8], exact_text: bool) -> Option<String> {
    // In a zone other than UTC the type is always said for an instant: its
    // text, read by a `timestamp` or a `date`, would be another value. (The
    // rows come from `executor::run_subquery_for`, which tells the two apart.)
    if *db_type == DbType::DATETIME && !crate::core::session_zone::current().is_utc() {
        return zoned_timestamp_literal(bytes).map(|literal| format!("{literal}::timestamptz"));
    }
    let literal = subquery_literal(db_type, bytes, exact_text)?;
    Some(
        if matches!(db_type, DbType::TIMESTAMP | DbType::DATETIME)
            && <[u8; 8]>::try_from(bytes).is_ok_and(|b| !crate::core::date_input::begins_a_day(i64::from_le_bytes(b)))
        {
            format!("{literal}::{}", if *db_type == DbType::TIMESTAMP { "timestamp" } else { "timestamptz" })
        } else {
            literal
        },
    )
}

/// A value list from [`rows_to_value_list`] with the NULL it left out put
/// back: `()` is `(NULL)`, `(1, 2)` is `(1, 2, NULL)`.
pub fn list_with_null(list: &str) -> String {
    let list = list.trim();
    let inner = list.strip_prefix('(').and_then(|l| l.strip_suffix(')')).unwrap_or(list).trim();
    if inner.is_empty() {
        "(NULL)".to_string()
    } else {
        format!("({inner}, NULL)")
    }
}

/// The predicate `x op ANY|ALL (subquery)` is, given the subquery's rows,
/// with SQL's three values: a NULL among them makes a comparison that no
/// value decides UNKNOWN, written `x IN (NULL)` (UNKNOWN for every `x`,
/// which the scan and the evaluator both read three-valued, `NOT` included).
///
/// - `ANY`: true when some value passes, so `x > ANY` is `x > min`, `x < ANY`
///   is `x < max`, `x <> ANY` holds for any `x` once two values differ; no
///   rows is false. With a NULL: `(… OR x IN (NULL))`.
/// - `ALL`: false when some value fails, so `x > ALL` is `x > max`, `x = ALL`
///   is false once two values differ; no rows is true. With a NULL: `(… AND
///   x IN (NULL))`.
///
/// It was refused: `min`/`max` alone hold in a filter but not under `NOT`
/// when the subquery yields a NULL.
pub fn quantified_predicate(
    q: &crate::core::sql_scan::QuantifiedSubquery,
    rows: &[Row],
    document: bool,
    exact_text: bool,
) -> Result<String, String> {
    use crate::core::rql::expr::Value;
    let quantifier = if q.all { "ALL" } else { "ANY" };
    if rows.is_empty() {
        return Ok(if q.all { "(1 = 1)" } else { "(1 = 0)" }.to_string());
    }
    let mut values: Vec<(Value, String)> = Vec::new();
    let mut seen: std::collections::HashSet<(u8, Vec<u8>)> = std::collections::HashSet::new();
    let mut has_null = false;
    for row in rows {
        if row.columns.len() != 1 {
            return Err("subquery has too many columns".to_string());
        }
        let column = &row.columns[0];
        if column.column_type == DbType::NULL {
            has_null = true;
            continue;
        }
        let bytes = column.data.into_slice();
        let db_type = if document && column.column_type == DbType::STRING {
            DbType::JSONB
        } else {
            column.column_type.clone()
        };
        // By value: `x = ALL` and `x <> ANY` ask whether two values differ.
        let key = value_codec::equality_key(&db_type, bytes).into_owned();
        if !seen.insert((db_type.to_byte(), key)) {
            continue;
        }
        let literal = compared_subquery_literal(&db_type, bytes, exact_text)
            .ok_or_else(|| format!("subquery returned a {} value that cannot be compared", db_type))?;
        values.push((Value::Data { bytes: bytes.to_vec(), db_type }, literal));
    }
    if document && !matches!(q.op, "=" | "<>") {
        return Err(format!("{} {quantifier} (subquery) over a json value is not supported", q.op));
    }
    let x = q.operand.as_str();
    // (A `character varying` beside a `character(n)` is read through `rtrim`,
    // NULL where the column is.)
    let column = x.strip_prefix("rtrim(").and_then(|c| c.strip_suffix(')')).unwrap_or(x);
    let bare = crate::core::rql::window_join::is_bare_reference(column);
    let unknown = || -> Result<String, String> {
        if bare {
            Ok(format!("{column} IN (NULL)"))
        } else {
            Err(format!(
                "{} {quantifier} (subquery) over an expression, when the subquery yields a NULL, is not \
                 supported yet; compare a column, or filter the NULLs out of the subquery",
                q.op
            ))
        }
    };
    let list = |values: &[(Value, String)]| -> String {
        let mut items: Vec<&str> = values.iter().map(|(_, l)| l.as_str()).collect();
        if has_null {
            items.push("NULL");
        }
        format!("({})", items.join(", "))
    };
    // The value an ordering comparison has to beat: the least for `> ANY`
    // and `< ALL`, the greatest for `< ANY` and `> ALL`.
    let extreme = |least: bool| -> Option<&String> {
        let mut best: Option<&(Value, String)> = None;
        for v in &values {
            best = match best {
                None => Some(v),
                Some(b) => {
                    let ord = crate::core::rql::expr::compare_total(&v.0, &b.0)?;
                    if (least && ord.is_lt()) || (!least && ord.is_gt()) { Some(v) } else { Some(b) }
                }
            };
        }
        best.map(|(_, l)| l)
    };
    let base: Option<String> = match (q.op, q.all) {
        ("=", false) => return Ok(format!("({x} IN {})", list(&values))),
        ("<>", true) => return Ok(format!("({x} NOT IN {})", list(&values))),
        ("<>", false) => match values.len() {
            0 => None,
            1 => Some(format!("{x} <> {}", values[0].1)),
            // Any `x` differs from one of two values; a NULL `x` is UNKNOWN.
            _ => return Ok(format!("({x} IS NOT NULL OR {})", unknown()?)),
        },
        ("=", true) => match values.len() {
            0 => None,
            1 => Some(format!("{x} = {}", values[0].1)),
            // No `x` equals two values; a NULL `x` is UNKNOWN.
            _ => return Ok(format!("({} AND {x} IS NULL)", unknown()?)),
        },
        (op, all) => {
            let least = matches!(op, ">" | ">=") != all;
            match values.is_empty() {
                true => None,
                false => Some(format!(
                    "{x} {op} {}",
                    extreme(least).ok_or_else(|| "the subquery's values cannot be ordered".to_string())?
                )),
            }
        }
    };
    Ok(match (base, has_null) {
        (None, _) => format!("({})", unknown()?),
        (Some(base), false) => format!("({base})"),
        (Some(base), true) if q.all => format!("({base} AND {})", unknown()?),
        (Some(base), true) => format!("({base} OR {})", unknown()?),
    })
}

/// When `found`'s `IN` reads a row, `(e1, e2, …) [NOT] IN (SELECT …)`: where
/// that row's `(` opens and how many values it holds. `None` for a single
/// operand, a parenthesised one (`(a) IN`) and a call (`lower(a, b) IN`).
pub fn row_in_operand(sql: &str, found: &InSubquery) -> Option<(usize, usize)> {
    let head = match found.negated_start {
        Some(not) => sql[..not].trim_end(),
        None => {
            let head = sql[..found.start].trim_end();
            let cut = head.len().checked_sub(2)?;
            if !head.get(cut..)?.eq_ignore_ascii_case("IN") {
                return None;
            }
            head[..cut].trim_end()
        }
    };
    if !head.ends_with(')') {
        return None;
    }
    let close = head.len() - 1;
    let bytes = sql.as_bytes();
    let mut depth = 0usize;
    let mut open = None;
    for i in (0..=close).rev() {
        match bytes[i] {
            b')' => depth += 1,
            b'(' => {
                depth -= 1;
                if depth == 0 {
                    open = Some(i);
                    break;
                }
            }
            _ => {}
        }
    }
    let open = open?;
    // A quote holding a parenthesis misleads the count above: the pair has
    // to be one by the quote-aware matcher too.
    if crate::core::sql_scan::matching_close(sql, open) != Some(close) {
        return None;
    }
    let before = sql[..open].trim_end();
    if before.bytes().last().is_some_and(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'"') {
        let word_start = before.bytes().rposition(|b| !(b.is_ascii_alphanumeric() || b == b'_')).map_or(0, |p| p + 1);
        let word = &before[word_start..];
        // `WHERE (a, b) IN`, `AND (a, b) IN`: a keyword, not a function's name.
        if !["WHERE", "AND", "OR", "NOT", "ON", "HAVING", "SELECT", "WHEN", "THEN", "ELSE", "IS"]
            .iter()
            .any(|k| word.eq_ignore_ascii_case(k))
        {
            return None;
        }
    }
    let arity = crate::core::sql_scan::split_top_level(&sql[open + 1..close], b',').len();
    (arity >= 2).then_some((open, arity))
}

/// The rows of a subquery as a row list for `(e1, e2, …) IN (…)`, each row
/// typed as [`rows_to_value_list`] types one value and a NULL written as
/// `NULL`, which the row comparison reads three-valued as PostgreSQL does.
/// `None` when there are no rows: `IN ()` is no SQL, and the caller writes
/// the predicate's constant instead.
pub fn rows_to_row_list(rows: &[Row], arity: usize, document: &[bool], exact_text: &[bool]) -> Result<Option<String>, String> {
    if rows.is_empty() {
        return Ok(None);
    }
    let mut out = String::with_capacity(2 + rows.len() * 8 * arity);
    out.push('(');
    let mut seen: ahash::HashSet<Vec<u8>> = ahash::HashSet::with_capacity_and_hasher(rows.len(), Default::default());
    let mut first = true;
    for row in rows {
        match row.columns.len().cmp(&arity) {
            std::cmp::Ordering::Greater => return Err("subquery has too many columns".to_string()),
            std::cmp::Ordering::Less => return Err("subquery has too few columns".to_string()),
            std::cmp::Ordering::Equal => {}
        }
        let mut key = Vec::new();
        let mut literals: Vec<String> = Vec::with_capacity(arity);
        for (at, column) in row.columns.iter().enumerate() {
            if column.column_type == DbType::NULL {
                key.push(0);
                literals.push("NULL".to_string());
                continue;
            }
            let bytes = column.data.into_slice();
            let db_type = if document.get(at).copied().unwrap_or(false) && column.column_type == DbType::STRING {
                DbType::JSONB
            } else {
                column.column_type.clone()
            };
            let literal = compared_subquery_literal(&db_type, bytes, exact_text.get(at).copied().unwrap_or(true))
                .ok_or_else(|| format!("subquery returned a {db_type} value that cannot be compared"))?;
            key.push(1);
            key.extend_from_slice(&(literal.len() as u32).to_le_bytes());
            key.extend_from_slice(literal.as_bytes());
            literals.push(literal);
        }
        if !seen.insert(key) {
            continue;
        }
        if !first {
            out.push_str(", ");
        }
        first = false;
        out.push('(');
        out.push_str(&literals.join(", "));
        out.push(')');
    }
    out.push(')');
    Ok(Some(out))
}

pub fn rows_to_value_list(rows: &[Row], document: bool, exact_text: bool) -> Result<(String, bool), String> {
    rows_to_value_list_as(rows, document, exact_text, false)
}

/// [`rows_to_value_list`]; with `as_double`, an exact number (NUMERIC, an
/// integer) is written typed float8, for a REAL operand, which PostgreSQL's
/// `= ANY` compares with it in double precision.
pub fn rows_to_value_list_as(
    rows: &[Row],
    document: bool,
    exact_text: bool,
    as_double: bool,
) -> Result<(String, bool), String> {
    let mut out = String::with_capacity(2 + rows.len() * 8);
    out.push('(');
    let mut had_null = false;
    let mut first = true;
    // Keyed by type tag and value, so equal values of different types (a
    // UNION can mix them) are never merged.
    let mut seen: ahash::HashSet<(u8, std::borrow::Cow<[u8]>)> =
        ahash::HashSet::with_capacity_and_hasher(rows.len(), Default::default());

    for row in rows {
        let column = row
            .columns
            .first()
            .ok_or_else(|| "subquery returned a row with no columns".to_string())?;
        if row.columns.len() > 1 {
            return Err("a subquery used with IN must select exactly one column".to_string());
        }
        if column.column_type == DbType::NULL {
            had_null = true;
            continue;
        }
        let bytes = column.data.into_slice();
        let db_type = if document && column.column_type == DbType::STRING {
            DbType::JSONB
        } else {
            column.column_type.clone()
        };
        let key = value_codec::equality_key(&db_type, bytes);
        if !seen.insert((db_type.to_byte(), key)) {
            continue;
        }
        let literal = compared_subquery_literal(&db_type, bytes, exact_text).ok_or_else(|| {
            format!(
                "subquery returned a {} value that cannot be compared",
                db_type
            )
        })?;
        let exact_number = matches!(
            db_type,
            DbType::DECIMAL
                | DbType::I8
                | DbType::I16
                | DbType::I32
                | DbType::I64
                | DbType::U8
                | DbType::U16
                | DbType::U32
                | DbType::U64
        );
        let literal = if as_double && exact_number {
            format!("{}::float8", value_codec::quote_sql(literal.trim_matches('\'')))
        } else {
            literal
        };
        if !first {
            out.push_str(", ");
        }
        first = false;
        out.push_str(&literal);
    }

    out.push(')');
    Ok((out, had_null))
}

#[cfg(test)]
mod correlation_tests {
    use super::*;

    /// Two values `=` calls equal are one value to a quantifier and to a
    /// list, whichever bytes hold them.
    #[test]
    fn equal_values_are_one_whatever_their_bytes() {
        let row = |ty: DbType, bytes: &[u8]| {
            let mut data = crate::memory_pool::MEMORY_POOL.acquire(bytes.len());
            data.into_slice_mut().copy_from_slice(bytes);
            let mut columns = crate::core::row::row::RowColumns::new();
            columns.push(crate::core::row::row::Column { schema_id: 0, data, column_type: ty });
            Row { position: 0, columns, length: 0 }
        };
        let interval = |t: &str| {
            row(DbType::INTERVAL, &crate::core::pg_types::encode_interval(crate::core::pg_types::parse_interval(t).unwrap()))
        };
        let float = |f: f64| row(DbType::F64, &f.to_le_bytes());
        for (equal, other) in [
            ([interval("1 mon"), interval("30 days")], interval("1 day")),
            ([float(0.0), float(-0.0)], float(1.0)),
        ] {
            let sql = |quantifier: &str| format!("SELECT 1 FROM t WHERE v {quantifier} (SELECT v FROM u)");
            let predicate = |quantifier: &str, rows: &[Row]| {
                let sql = sql(quantifier);
                let found = crate::core::sql_scan::find_quantified_subquery(&sql).unwrap().unwrap();
                quantified_predicate(&found, rows, false, true).unwrap()
            };
            assert!(predicate("= ALL", &equal).starts_with("(v = "), "{}", predicate("= ALL", &equal));
            assert!(predicate("<> ANY", &equal).starts_with("(v <> "), "{}", predicate("<> ANY", &equal));
            assert_eq!(rows_to_value_list(&equal, false, true).unwrap().0.matches(',').count(), 0);
            let [first, _] = equal;
            let two = [first, other];
            assert!(predicate("<> ANY", &two).starts_with("(v IS NOT NULL"), "{}", predicate("<> ANY", &two));
            assert_eq!(rows_to_value_list(&two, false, true).unwrap().0.matches(',').count(), 1);
        }
    }

    #[test]
    fn a_row_operand_is_told_from_a_single_one() {
        let row = |sql: &str| row_in_operand(sql, &find_in_subquery(sql).unwrap()).map(|(open, n)| (sql[open..open + 1].to_string(), open, n));
        assert_eq!(row("SELECT 1 FROM t WHERE (a, b) IN (SELECT x, y FROM u)"), Some(("(".to_string(), 22, 2)));
        assert_eq!(row("SELECT 1 FROM t WHERE (a, (b), c) NOT IN (SELECT x, y, z FROM u)"), Some(("(".to_string(), 22, 3)));
        assert_eq!(row("SELECT 1 FROM t WHERE NOT (a,b) IN (SELECT x, y FROM u)"), Some(("(".to_string(), 26, 2)));
        assert_eq!(row("SELECT (a, b) IN (SELECT x, y FROM u) FROM t"), Some(("(".to_string(), 7, 2)));
        assert_eq!(row("SELECT 1 FROM t WHERE a IN (SELECT x FROM u)"), None);
        assert_eq!(row("SELECT 1 FROM t WHERE (a) IN (SELECT x FROM u)"), None);
        assert_eq!(row("SELECT 1 FROM t WHERE coalesce(a, b) IN (SELECT x FROM u)"), None);
        assert_eq!(row("SELECT 1 FROM t WHERE a NOT IN (SELECT x FROM u)"), None);
        assert_eq!(row("SELECT 1 FROM t WHERE f(')') = 1 AND g(a, b) IN (SELECT x FROM u)"), None);
    }

    #[test]
    fn a_null_goes_back_into_the_list() {
        assert_eq!(list_with_null("()"), "(NULL)");
        assert_eq!(list_with_null("(1, 2)"), "(1, 2, NULL)");
        assert_eq!(list_with_null("(('ab ' || ''), 'c')"), "(('ab ' || ''), 'c', NULL)");
    }

    #[test]
    fn a_subquery_reading_an_outer_column_is_correlated() {
        assert!(is_correlated(
            "SELECT COUNT(*) FROM user_table_column bl2 \
             WHERE bl2.related_table_id = fwd.user_table_id"
        ));
    }

    #[test]
    fn a_self_contained_subquery_is_not_correlated() {
        assert!(!is_correlated("SELECT COUNT(*) FROM t"));
        assert!(!is_correlated("SELECT COUNT(*) FROM t WHERE t.x = 1"));
        assert!(!is_correlated(
            "SELECT COUNT(*) FROM t bl2 WHERE bl2.x = bl2.y"
        ));
        // Unqualified columns say nothing either way, so they are not evidence.
        assert!(!is_correlated("SELECT COUNT(*) FROM t WHERE x = 1"));
    }

    #[test]
    fn a_join_inside_the_subquery_names_both_of_its_own_relations() {
        assert!(!is_correlated(
            "SELECT COUNT(*) FROM a JOIN b ON a.id = b.aid WHERE b.x = 1"
        ));
    }

    #[test]
    fn a_correlated_scalar_subquery_is_not_offered_for_substitution() {
        // This is the bug the check exists for. The inner parser strips
        // qualifiers, so substituting `bl2.rel = fwd.ut` evaluated
        // `rel = ut` against the inner table — two of its own columns — and
        // returned a count for a question nobody asked, reporting success.
        let sql = "UPDATE c fwd SET p = bl.id FROM c bl WHERE bl.x = fwd.y \
                   AND (SELECT COUNT(*) FROM c bl2 WHERE bl2.r = fwd.u) = 1";
        assert!(
            find_scalar_subquery(sql).is_none(),
            "a correlated subquery must be left in place for per-row evaluation"
        );
    }

    /// `DELETE … USING (SELECT …) s` names a derived source, as `FROM (…)`
    /// does: read as a value, a source of two rows failed the statement
    /// with "returned 2 rows". A scalar subquery in its condition is still
    /// one.
    ///
    /// Mutation: `"USING"` dropped from the derived-table words.
    #[test]
    fn a_using_source_is_not_a_scalar_subquery() {
        assert!(find_scalar_subquery("DELETE FROM t USING (SELECT other FROM u) p WHERE p.other = t.id").is_none());
        let found = find_scalar_subquery(
            "DELETE FROM t USING (SELECT other FROM u) p WHERE p.other = t.id AND t.v = (SELECT max(w) FROM u)",
        )
        .expect("the value subquery is still found");
        assert!(found.inner_sql.contains("max(w)"), "{}", found.inner_sql);
    }

    #[test]
    fn an_uncorrelated_scalar_subquery_is_still_found() {
        // The guard must not be so broad that it stops the ordinary case.
        let sql = "UPDATE c SET p = 1 WHERE c.x = (SELECT MAX(id) FROM other)";
        let found = find_scalar_subquery(sql).expect("still substitutable");
        assert!(found.inner_sql.contains("MAX(id)"));
    }
}

#[cfg(test)]
mod tests {

    #[test]
    fn names_of_nested_queries_are_the_subquerys_own() {
        // WooCommerce's HPOS sync count: the qualifiers name the derived
        // table's relations, not the outer row.
        assert!(!is_correlated(
            "SELECT COUNT(1) FROM (SELECT orders.id FROM wp_wc_orders orders JOIN wp_posts posts ON posts.ID = orders.id \
             WHERE orders.date_updated_gmt < posts.post_modified_gmt) x"
        ));
        assert!(!is_correlated("SELECT 1 FROM a WHERE a.k IN (SELECT b.k FROM b WHERE b.v > 0)"));
        // An outer row read inside the derived table is still one.
        assert!(is_correlated("SELECT COUNT(*) FROM (SELECT * FROM t2 WHERE t2.a = o.a) x"));
        assert!(is_correlated("SELECT b.v FROM b WHERE b.k = o.k"));
    }
    use super::*;

    /// A correlation in an inner join's `ON` moves to the `WHERE`, where the
    /// passes that run a correlated EXISTS read it; an outer join's stays.
    #[test]
    fn an_outer_reference_in_an_inner_join_on_moves_to_where() {
        let norm = |s: String| s.split_whitespace().collect::<Vec<_>>().join(" ");
        let hoisted = norm(hoist_outer_on_terms(
            "SELECT 1 FROM s JOIN t prior ON prior.sid = s.id AND prior.ix < task.ix WHERE s.id = task.sid AND s.seq",
        ));
        assert_eq!(
            hoisted,
            "SELECT 1 FROM s JOIN t prior ON prior.sid = s.id WHERE prior.ix < task.ix AND (s.id = task.sid AND s.seq)"
        );
        let only = norm(hoist_outer_on_terms("SELECT 1 FROM s INNER JOIN t ON t.ix < o.ix"));
        assert_eq!(only, "SELECT 1 FROM s INNER JOIN t ON TRUE WHERE t.ix < o.ix");
        let outer = "SELECT 1 FROM s LEFT JOIN t ON t.ix < o.ix WHERE s.id = o.sid";
        assert_eq!(hoist_outer_on_terms(outer), outer);
        let local = "SELECT 1 FROM s JOIN t ON t.sid = s.id WHERE s.id = o.sid";
        assert_eq!(hoist_outer_on_terms(local), local);
    }

    #[test]
    fn a_join_inside_exists_is_carried_through() {
        let clause = find_exists(
            "SELECT d.id FROM domain d WHERE NOT EXISTS (SELECT 1 FROM user_roles ur \
             JOIN role_ids r ON ur.role_id = r.id WHERE r.domain_id = d.id)",
        )
        .expect("should find the EXISTS");
        let rewritten = exists_to_in(&clause, &["domain".to_string(), "d".to_string()])
            .expect("should rewrite");
        // The whole FROM survives, and the projected column keeps its qualifier
        // — `domain_id` alone would be ambiguous across the joined relations.
        assert!(rewritten.contains("JOIN role_ids r"), "{}", rewritten);
        assert!(rewritten.contains("r.domain_id"), "{}", rewritten);
        assert!(rewritten.contains("NOT IN"), "{}", rewritten);
    }

    #[test]
    fn correlating_on_two_columns_is_routed_to_the_materialising_path() {
        // `EXISTS (… WHERE b.x = a.x AND b.y = a.y)` cannot become a
        // single-column IN. Every correlation but the last used to be dropped
        // silently, so this answered a narrower question and returned too few
        // rows with no error.
        let clause = find_exists(
            "SELECT a.x FROM ti_a a WHERE NOT EXISTS (SELECT 1 FROM ti_b b \
             WHERE b.x = a.x AND b.y = a.y)",
        )
        .expect("should find the EXISTS");
        // `exists_to_in` still declines it — but with the marker that routes it
        // to `multi_correlated_exists` rather than reporting a dead end.
        let err = exists_to_in(&clause, &["ti_a".to_string(), "a".to_string()])
            .expect_err("the IN rewrite cannot express two correlations");
        assert_eq!(err, MULTI_CORRELATION);

        let spec = multi_correlated_exists(&clause, &["ti_a".to_string(), "a".to_string()])
            .expect("should route to the materialising path")
            .expect("should parse");
        assert!(spec.negated);
        assert_eq!(spec.outer_refs, vec!["a.x".to_string(), "a.y".to_string()]);
        // Both correlated columns are projected, in the order of the outer refs.
        assert!(spec.inner_sql.contains("b.x, b.y"), "{}", spec.inner_sql);
    }

    #[test]
    fn multi_exists_expands_tuple_wise_not_column_wise() {
        use crate::core::db_type::DbType;
        use crate::core::row::row::Column;
        use crate::memory_pool::MEMORY_POOL;

        fn i32_column(schema_id: u64, v: i32) -> Column {
            let bytes = v.to_le_bytes();
            let mut mb = MEMORY_POOL.acquire(bytes.len());
            mb.into_slice_mut().copy_from_slice(&bytes);
            Column {
                schema_id: crate::core::row::row::schema_id_of(schema_id),
                data: mb,
                column_type: DbType::I32,
            }
        }
        fn row(x: i32, y: i32) -> Row {
            Row {
                position: 0,
                length: 0,
                columns: smallvec::smallvec![i32_column(0, x), i32_column(1, y)],
            }
        }

        let spec = MultiCorrelatedExists {
            inner_sql: "SELECT b.x, b.y FROM ti_b b".to_string(),
            outer_refs: vec!["a.x".to_string(), "a.y".to_string()],
            negated: true,
        };
        let predicate = multi_exists_predicate(&spec, &[row(1, 1)], &[], false).unwrap();
        // De Morgan: "differs in at least one column", per inner row.
        assert_eq!(
            predicate,
            "(a.x IS NULL OR a.y IS NULL OR ((a.x != 1 OR a.y != 1)))"
        );

        // The pair (1,1) must be excluded as a *pair*. A per-column rewrite
        // would also exclude (1,2) and (2,1), which is the bug this replaces.
        let two = multi_exists_predicate(&spec, &[row(1, 1), row(2, 2)], &[], false).unwrap();
        assert_eq!(
            two,
            "(a.x IS NULL OR a.y IS NULL OR ((a.x != 1 OR a.y != 1) AND (a.x != 2 OR a.y != 2)))"
        );

        let positive = MultiCorrelatedExists {
            negated: false,
            ..spec
        };
        assert_eq!(
            multi_exists_predicate(&positive, &[row(1, 1)], &[], false).unwrap(),
            "((a.x = 1 AND a.y = 1))"
        );
        // As a value, an outer NULL is false and not unknown.
        assert_eq!(
            multi_exists_predicate(&positive, &[row(1, 1)], &[], true).unwrap(),
            "(a.x IS NOT NULL AND a.y IS NOT NULL AND ((a.x = 1 AND a.y = 1)))"
        );

        // No inner rows: NOT EXISTS holds for everything, EXISTS for nothing.
        assert_eq!(multi_exists_predicate(&positive, &[], &[], false).unwrap(), "1 = 0");
        // Its value read, it is false for a NULL outer column, not NULL.
        let read = multi_exists_predicate(&positive, &[row(1, 1)], &[], true).unwrap();
        let known: Vec<String> = positive.outer_refs.iter().map(|o| format!("{o} IS NOT NULL")).collect();
        assert!(read.starts_with(&format!("({} AND (", known.join(" AND "))), "{read}");
        assert_eq!(multi_exists_predicate(&positive, &[], &[], true).unwrap(), "(1 = 0)");
    }

    #[test]
    fn finds_a_subquery_and_its_span() {
        let sql = "SELECT name FROM users WHERE domain_id IN (SELECT id FROM domain) ORDER BY name";
        let found = find_in_subquery(sql).expect("should find the subquery");
        assert_eq!(found.inner_sql, "SELECT id FROM domain");
        assert_eq!(&sql[found.start..found.end], "(SELECT id FROM domain)");
    }

    #[test]
    fn matches_the_right_closing_parenthesis_when_nested() {
        let sql = "SELECT a FROM t WHERE x IN (SELECT y FROM u WHERE (z = 1 OR z = 2)) AND w = 3";
        let found = find_in_subquery(sql).expect("should find the subquery");
        assert_eq!(found.inner_sql, "SELECT y FROM u WHERE (z = 1 OR z = 2)");
        assert!(sql[found.end..].starts_with(" AND w = 3"));
    }

    #[test]
    fn a_subquery_after_a_comma_is_a_value_but_in_a_from_list() {
        for (sql, value) in [
            ("INSERT INTO t VALUES (1), (2), ((SELECT 1))", true),
            ("SELECT (1), (SELECT 1)", true),
            ("SELECT a FROM t, (SELECT 1) AS x", false),
            ("SELECT a FROM t, u WHERE a IN (1, (SELECT 1))", true),
            ("SELECT a FROM t CROSS JOIN LATERAL (SELECT 1) AS x", false),
        ] {
            assert_eq!(find_scalar_subquery(sql).is_some(), value, "{sql}");
        }
        let joined = "DELETE FROM t WHERE a IN (SELECT u.a FROM u CROSS JOIN LATERAL (SELECT v.b FROM v WHERE v.b = u.a) x)";
        assert!(find_correlated_scalar_subquery(joined).is_none());
    }

    #[test]
    fn a_plain_value_list_is_not_a_subquery() {
        assert!(find_in_subquery("SELECT a FROM t WHERE x IN (1, 2, 3)").is_none());
        assert!(find_in_subquery("SELECT a FROM t WHERE x = 1").is_none());
    }

    /// `IN (SELECT` inside a string literal is data, not syntax.
    #[test]
    fn ignores_matches_inside_string_literals() {
        let sql = "SELECT a FROM t WHERE note = 'x IN (SELECT y FROM u)'";
        assert!(find_in_subquery(sql).is_none());
    }

    #[test]
    fn does_not_match_in_as_part_of_a_longer_word() {
        assert!(find_in_subquery("SELECT a FROM t WHERE domain (SELECT 1)").is_none());
        assert!(find_in_subquery("SELECT a FROM t WHERE min (SELECT 1)").is_none());
    }

    #[test]
    fn unbalanced_parentheses_are_declined() {
        assert!(find_in_subquery("SELECT a FROM t WHERE x IN (SELECT y FROM u").is_none());
    }

    fn tail(sql: &str) -> (String, ExistsBounds) {
        let clause = find_exists(sql).expect("an EXISTS");
        let (stripped, bounds) = strip_exists_tail(&clause).expect("strips");
        (stripped.inner_sql, bounds)
    }

    #[test]
    fn the_tail_of_an_exists_body_is_lifted_off() {
        let (body, b) = tail("SELECT 1 FROM o WHERE EXISTS (SELECT 1 FROM t WHERE t.a = o.b AND t.on LIMIT 1)");
        assert_eq!(body, "SELECT 1 FROM t WHERE t.a = o.b AND t.on");
        assert_eq!(b, ExistsBounds { limit: Some(1), offset: 0 });

        let (body, b) = tail("SELECT 1 FROM o WHERE EXISTS (SELECT 1 FROM t WHERE t.a = o.b\n ORDER  BY t.id DESC\nlimit 5 offset 2)");
        assert_eq!(body, "SELECT 1 FROM t WHERE t.a = o.b");
        assert_eq!(b, ExistsBounds { limit: Some(5), offset: 2 });

        let (_, b) = tail("SELECT 1 FROM o WHERE EXISTS (SELECT 1 FROM t FETCH FIRST ROW ONLY)");
        assert_eq!(b, ExistsBounds { limit: Some(1), offset: 0 });
        let (_, b) = tail("SELECT 1 FROM o WHERE EXISTS (SELECT 1 FROM t LIMIT ALL)");
        assert_eq!(b, ExistsBounds { limit: None, offset: 0 });
        let (_, b) = tail("SELECT 1 FROM o WHERE NOT EXISTS (SELECT 1 FROM t LIMIT 0)");
        assert_eq!(b.limit, Some(0));

        // Nested and quoted keywords are not the body's own.
        let (body, b) = tail(
            "SELECT 1 FROM o WHERE EXISTS (SELECT 1 FROM t WHERE t.a = o.b AND t.c IN (SELECT c FROM u ORDER BY c LIMIT 3) AND t.n = 'LIMIT 9')",
        );
        assert!(body.ends_with("AND t.n = 'LIMIT 9'"), "{body}");
        assert_eq!(b, ExistsBounds::default());
    }

    /// A joined inner relation keeps its key qualified as written: EF Core and
    /// SeaORM quote every alias (`"d0"."tagsid"`), and trimming the quotes off
    /// the whole term made `d0"."tagsid`, read as a column `d0`.
    #[test]
    fn a_quoted_qualified_inner_key_is_kept_whole() {
        let sql = r#"SELECT "d"."content" FROM tags AS "d" WHERE EXISTS (SELECT 1 FROM pt AS "d0" INNER JOIN products AS "d1" ON "d0"."productsid" = "d1"."id" WHERE "d"."id" = "d0"."tagsid" AND "d1"."id" = 10)"#;
        let (clause, _) = strip_exists_tail(&find_exists(sql).unwrap()).unwrap();
        let rewritten = exists_to_in(&clause, &["d".to_string()]).unwrap();
        assert!(rewritten.contains(r#"SELECT "d0"."tagsid" FROM"#), "{rewritten}");
        assert!(rewritten.contains(r#"WHERE "d0"."tagsid" IS NOT NULL"#), "{rewritten}");
        assert!(!rewritten.contains(r#"d0"."tagsid IS"#), "{rewritten}");
    }

    /// So does one of a list, `FROM a, b`, or of a join over several lines.
    #[test]
    fn an_inner_key_of_several_relations_is_kept_whole() {
        for from in ["a, b", "a JOIN b ON true", "a\nJOIN\nb ON true"] {
            let sql = format!("SELECT id FROM o WHERE EXISTS (SELECT 1 FROM {from} WHERE b.id = o.id)");
            let (clause, _) = strip_exists_tail(&find_exists(&sql).unwrap()).unwrap();
            let rewritten = exists_to_in(&clause, &["o".to_string()]).unwrap();
            assert_eq!(rewritten, format!("o.id IN (SELECT b.id FROM {from} WHERE b.id IS NOT NULL)"));
        }
    }

    #[test]
    fn a_correlated_exists_with_a_limit_rewrites_to_a_full_in() {
        let sql = "SELECT id FROM o WHERE EXISTS (SELECT 1 FROM t WHERE t.a = o.b AND t.on = 1 LIMIT 1)";
        let (clause, _) = strip_exists_tail(&find_exists(sql).unwrap()).unwrap();
        let rewritten = exists_to_in(&clause, &["o".to_string()]).unwrap();
        assert_eq!(rewritten, "o.b IN (SELECT a FROM t WHERE a IS NOT NULL AND (t.on = 1))");
        assert!(!rewritten.contains("LIMIT"));
    }

    #[test]
    fn a_correlated_exists_over_an_ungrouped_aggregate_always_holds() {
        let clause = find_exists("SELECT id FROM o WHERE EXISTS (SELECT COUNT(*) FROM t WHERE t.a = o.b)").unwrap();
        assert_eq!(exists_to_in(&clause, &["o".to_string()]).unwrap(), "1 = 1");
        let clause = find_exists("SELECT id FROM o WHERE NOT EXISTS (SELECT max(t.x) FROM t WHERE t.a = o.b)").unwrap();
        assert_eq!(exists_to_in(&clause, &["o".to_string()]).unwrap(), "1 = 0");
        // A window function is not an aggregate: one row per match.
        let clause = find_exists("SELECT id FROM o WHERE EXISTS (SELECT count(*) OVER () FROM t WHERE t.a = o.b)").unwrap();
        assert!(exists_to_in(&clause, &["o".to_string()]).unwrap().contains(" IN ("));
        // GROUP BY in a correlated body is refused rather than mangled.
        let clause = find_exists("SELECT id FROM o WHERE EXISTS (SELECT 1 FROM t WHERE t.a = o.b GROUP BY a)").unwrap();
        assert!(exists_to_in(&clause, &["o".to_string()]).is_err());
    }

    #[test]
    fn not_in_records_where_its_not_begins() {
        let sql = "SELECT a FROM t WHERE x NOT  IN (SELECT y FROM u)";
        let found = find_in_subquery(sql).unwrap();
        assert_eq!(&sql[found.negated_start.unwrap()..found.start], "NOT  IN ");
        assert!(find_in_subquery("SELECT a FROM t WHERE x IN (SELECT y FROM u)").unwrap().negated_start.is_none());
        assert!(find_in_subquery("SELECT a FROM t WHERE knot IN (SELECT y FROM u)").unwrap().negated_start.is_none());
    }

    #[test]
    fn empty_results_render_as_an_empty_list() {
        assert_eq!(rows_to_value_list(&[], false, true).unwrap(), ("()".to_string(), false));
    }

    /// The cheap guard must never turn a finding into `None`: lower case,
    /// mixed case and a keyword only after the parenthesis all still match.
    #[test]
    fn the_guard_keeps_every_subquery_the_scan_finds() {
        assert!(find_in_subquery("select a from t where b in (select c from u)").is_some());
        assert!(find_in_subquery("SELECT a FROM t WHERE b IN (SeLeCt c FROM u)").is_some());
        assert!(find_scalar_subquery("update t set a = (select max(b) from u)").is_some());
        assert!(find_exists("select 1 from t where exists (select 1 from u)").is_some());
        assert!(find_exists("SELECT 1 FROM t WHERE NOT EXISTS (SELECT 1 FROM u)").is_some());
        // And it says no exactly where the scan could not say yes.
        for sql in ["UPDATE acc SET balance = 70 WHERE id = 10", "SELECT selection FROM t", "INSERT INTO t VALUES (1)"] {
            assert!(find_in_subquery(sql).is_none() && find_scalar_subquery(sql).is_none() && find_exists(sql).is_none());
        }
    }
}

#[cfg(test)]
mod pinned_exists_tests {
    use super::*;

    fn pin_of(sql: &str, outer_ref: &str) -> Option<String> {
        let clause = find_exists(sql).expect("an EXISTS");
        pinned_outer_literal(sql, &clause, outer_ref)
    }

    #[test]
    fn a_top_level_equality_beside_the_exists_pins_the_column() {
        let exists = "EXISTS (SELECT 1 FROM orders o WHERE o.bench_id = b.id)";
        assert_eq!(pin_of(&format!("SELECT b.id FROM bench b WHERE b.id = 7 AND {exists}"), "b.id").as_deref(), Some("7"));
        assert_eq!(pin_of(&format!("SELECT b.id FROM bench b WHERE {exists} AND (7 = B.ID) ORDER BY b.id"), "b.id").as_deref(), Some("7"));
        assert_eq!(pin_of(&format!("SELECT b.id FROM bench b WHERE b.name = 'x' AND NOT {exists} AND b.id = 12 LIMIT 3"), "b.id").as_deref(), Some("12"));
        assert_eq!(pin_of(&format!("SELECT b.id FROM bench b WHERE \"b\".\"id\" = 'k-1' AND {exists}"), "b.id").as_deref(), Some("'k-1'"));
    }

    #[test]
    fn anything_weaker_pins_nothing() {
        let exists = "EXISTS (SELECT 1 FROM orders o WHERE o.bench_id = b.id)";
        for sql in [
            format!("SELECT b.id FROM bench b WHERE b.id = 7 OR {exists}"),
            format!("SELECT b.id FROM bench b WHERE (b.id = 7 OR b.qty = 1) AND {exists}"),
            format!("SELECT b.id FROM bench b WHERE b.id = 7 AND (b.qty = 1 OR {exists})"),
            format!("SELECT b.id FROM bench b WHERE b.id > 7 AND {exists}"),
            format!("SELECT b.id FROM bench b WHERE b.id = b.qty AND {exists}"),
            format!("SELECT b.id FROM bench b WHERE b.id = -7 AND {exists}"),
            format!("SELECT b.id FROM bench b WHERE b.id = 7 + 1 AND {exists}"),
            format!("SELECT b.id FROM bench b WHERE b.id = 'it''s' AND {exists}"),
            format!("SELECT b.id FROM bench b WHERE b.qty = 7 AND {exists}"),
            format!("SELECT b.id FROM bench b WHERE id = 7 AND {exists}"),
            format!("SELECT b.id FROM bench b WHERE NOT (b.id = 7) AND {exists}"),
            format!("SELECT b.id FROM bench b WHERE b.id = 7 AND {exists} UNION SELECT 1"),
            format!("SELECT b.id, {exists} FROM bench b WHERE b.id = 7"),
        ] {
            assert_eq!(pin_of(&sql, "b.id"), None, "{sql}");
        }
    }

    #[test]
    fn the_pin_goes_into_the_subquery() {
        let sql = "SELECT b.id FROM bench b WHERE b.id = 7 AND EXISTS (SELECT 1 FROM orders o WHERE o.bench_id = b.id AND o.amount > 3)";
        let clause = find_exists(sql).unwrap();
        let outer = vec!["bench".to_string(), "b".to_string()];
        let pinned = exists_to_in_pinned(&clause, &outer, &|outer_ref, relation, column| {
            assert_eq!((outer_ref, relation, column), ("b.id", "orders o", "bench_id"));
            Some("7".to_string())
        }, false)
        .unwrap();
        assert_eq!(pinned, "b.id IN (SELECT bench_id FROM orders o WHERE bench_id IS NOT NULL AND bench_id = 7 AND (o.amount > 3) LIMIT 1)");
        // Unpinned, as it was.
        assert_eq!(
            exists_to_in(&clause, &outer).unwrap(),
            "b.id IN (SELECT bench_id FROM orders o WHERE bench_id IS NOT NULL AND (o.amount > 3))"
        );
        // Its value read, two-valued.
        assert_eq!(
            exists_to_in_pinned(&clause, &outer, &|_, _, _| None, true).unwrap(),
            "(b.id IS NOT NULL AND b.id IN (SELECT bench_id FROM orders o WHERE bench_id IS NOT NULL AND (o.amount > 3)))"
        );
    }

    #[test]
    fn a_scalar_subquerys_place_is_read() {
        use ValuePlace::*;
        for (sql, want) in [
            ("SELECT @", Item),
            ("CREATE TABLE c AS SELECT @ AS x", Item),
            ("INSERT INTO t (a) SELECT (@)", Item),
            ("SELECT length(@)", Inside),
            ("SELECT extract(hour FROM @)", Inside),
            ("SELECT \"my f\"(1, @)", Inside),
            ("SELECT 'a' || @", Inside),
            ("SELECT @ + 1", Inside),
            ("SELECT CASE WHEN a THEN @ END", Inside),
            ("SELECT @ AT TIME ZONE 'UTC'", Inside),
            ("INSERT INTO t VALUES (1, length(@))", Inside),
            ("UPDATE t SET a = substr(@, 1, 2)", Inside),
            ("SELECT ARRAY[1, @]", Element),
            ("SELECT quote_literal(@)", Element),
            ("SELECT * FROM t WHERE a = @::text", Cast),
            ("SELECT * FROM t WHERE @ = '1'", BesideConstant),
            ("SELECT * FROM t WHERE '1'::date = @", BesideConstant),
            ("SELECT * FROM t WHERE true::boolean = @", BesideConstant),
            ("SELECT * FROM t WHERE a = 1 AND date '1''2' = @", BesideConstant),
            ("SELECT * FROM t WHERE coalesce(b, 'true'::boolean) = @", Whole),
            ("SELECT * FROM t WHERE f | B'0001' = @", Whole),
            ("SELECT * FROM t WHERE f | '0001'::bit(4) = @", Whole),
            ("SELECT * FROM t WHERE a = @", Whole),
            ("SELECT * FROM t WHERE a = (@)", Whole),
            ("SELECT * FROM t WHERE 'ü' <> b AND a IN (@)", Whole),
            ("SELECT * FROM t WHERE a IS DISTINCT FROM @", Whole),
            ("INSERT INTO t VALUES (1, @)", Whole),
            ("UPDATE t SET a = @", Whole),
            ("SELECT * FROM t LIMIT @", Whole),
        ] {
            let at = sql.find('@').unwrap();
            let sql = sql.replace('@', "(SELECT 1)");
            assert_eq!(value_place(&sql, at, at + "(SELECT 1)".len()), want, "{sql}");
        }
    }

    #[test]
    fn a_conditions_unknown_is_false_only_where_it_filters() {
        for (sql, want) in [
            ("SELECT * FROM t WHERE @", true),
            ("SELECT * FROM t WHERE a = 1 AND (b OR @) ORDER BY a", true),
            ("SELECT * FROM t JOIN u ON @ WHERE a", true),
            ("SELECT * FROM t WHERE a IN (SELECT 1 FROM u WHERE @)", true),
            ("SELECT * FROM t WHERE NOT @", false),
            ("SELECT * FROM t WHERE NOT (a AND @)", false),
            ("SELECT * FROM t WHERE (@) IS FALSE", false),
            ("SELECT * FROM t WHERE @ = a", false),
            ("SELECT * FROM t WHERE @ IN (false)", false),
            ("SELECT * FROM t WHERE coalesce(@, a)", false),
            ("SELECT * FROM t WHERE CASE WHEN @ THEN a END", false),
            ("SELECT @ FROM t", false),
            ("SELECT a AND @ FROM t", false),
            ("SELECT * FROM t WHERE a ORDER BY @", false),
        ] {
            let at = sql.find('@').unwrap();
            let sql = sql.replace('@', "EXISTS (SELECT 1)");
            assert_eq!(unknown_is_false(&sql, at, at + "EXISTS (SELECT 1)".len()), want, "{sql}");
        }
    }
}
