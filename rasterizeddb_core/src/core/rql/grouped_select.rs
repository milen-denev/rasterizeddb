//! Window functions over groups, and what a query with grouping sets does
//! with its rows once they are grouped, over a derived table of the groups.
//!
//! PostgreSQL evaluates `GROUP BY` and `HAVING` first, then the windows over
//! the groups, then `DISTINCT` and `ORDER BY`. The scan's windows read
//! columns only, and a grouping set's query sees its own groups and no
//! other's, so
//!
//! ```sql
//! SELECT g, sum(v), rank() OVER (PARTITION BY length(g) ORDER BY sum(v)) FROM t GROUP BY g ORDER BY 1
//! ```
//!
//! is answered as
//!
//! ```sql
//! SELECT __w0 AS "g", __w1 AS "sum", rank() OVER (PARTITION BY __w2 ORDER BY __w1) AS "rank"
//!   FROM (SELECT g AS __w0, sum(v) AS __w1, length(g) AS __w2 FROM t GROUP BY g) __g ORDER BY 1
//! ```
//!
//! The inner query computes everything that is computed over a group, and
//! refuses what may not be (a column that is neither grouped nor in an
//! aggregate: 42803). It was "Column 'length(g)' not found in schema",
//! `sum(v)` in a window the same, and a window over a column that is not
//! grouped was answered, with NULLs.
//!
//! Left alone: a `*`, a set operation, a row lock, `DISTINCT ON`, a subquery
//! beside a window, and a sort the outer query could not make.

use super::distinct_on::{as_identifier, depth_at, figure_name, has_word, norm, phrase_end, sort_term, strip_word, AGGREGATES};
use super::window_join::{slot, window_terms};
use crate::core::database::Database;
use crate::core::row::schema::SchemaField;
use crate::core::rql::expr::matching_paren;
use crate::core::rql::join::{find_keyword, find_phrase};
use crate::core::rql::lexer_ct::split_definitions;

/// Words of an expression that are no column.
const WORDS: &[&str] = &[
    "ALL", "AND", "ANY", "ARRAY", "AS", "ASC", "AT", "BETWEEN", "BY", "CASE", "CAST", "COLLATE", "CURRENT", "DESC", "DISTINCT",
    "ELSE", "END", "ESCAPE", "EXCLUDE", "FALSE", "FILTER", "FIRST", "FOLLOWING", "FROM", "GROUPS", "ILIKE", "IN", "INTERVAL",
    "IS", "ISNULL", "LAST", "LIKE", "NOT", "NOTNULL", "NULL", "NULLS", "OR", "ORDER", "OTHERS", "OVER", "PARTITION",
    "PRECEDING", "RANGE", "ROW", "ROWS", "SIMILAR", "SOME", "SYMMETRIC", "THEN", "TIES", "TIME", "TO", "TRUE", "UNBOUNDED",
    "UNKNOWN", "WHEN", "WHERE", "ZONE",
];

/// The rewritten statement, or `None` when `sql` is not a grouped query that
/// needs it or cannot be rewritten faithfully.
pub(crate) fn rewrite(sql: &str) -> Option<String> {
    over_derived(sql, false)
}

/// `SELECT (k + 1) * 2, count(*) FROM t GROUP BY k + 1`: an expression over a
/// key that is one itself, computed from the groups' derived table. The fold
/// reads the key where it stands alone only, and refused the rest for its
/// column (42803). `None` for any other query.
pub(crate) fn over_keys(sql: &str) -> Option<String> {
    over_derived(sql, true)
}

/// [`rewrite`], or with `keys_only` [`over_keys`].
fn over_derived(sql: &str, keys_only: bool) -> Option<String> {
    let after_select = strip_word(sql, "SELECT")?;
    let (distinct, list_text) = match strip_word(after_select, "DISTINCT") {
        Some(rest) if strip_word(rest, "ON").is_some() => return None,
        Some(rest) => (true, rest),
        None => (false, strip_word(after_select, "ALL").unwrap_or(after_select)),
    };
    let list_at = sql.len() - list_text.len();
    let from_at = find_keyword(sql, "FROM", list_at)?;
    if ["UNION", "INTERSECT", "EXCEPT", "FOR", "WINDOW", "INTO"].iter().any(|w| find_keyword(sql, w, list_at).is_some()) {
        return None;
    }
    let list = sql[list_at..from_at].trim();
    let group_at = find_phrase(sql, &["GROUP", "BY"], from_at);
    let order_at = find_phrase(sql, &["ORDER", "BY"], from_at);
    let after_order = order_at.map_or(from_at, |at| phrase_end(sql, at, &["ORDER", "BY"]));
    let tail_at =
        ["LIMIT", "OFFSET", "FETCH"].iter().filter_map(|w| find_keyword(sql, w, after_order)).min().unwrap_or(sql.len());
    let body = sql[from_at..order_at.unwrap_or(tail_at).min(tail_at)].trim();
    let order_text = order_at.map(|_| &sql[after_order..tail_at]).unwrap_or("");
    let tail = sql[tail_at..].trim();

    let windows = over_at_top(list) || over_at_top(order_text);
    let sets = group_at.is_some_and(|at| names_grouping_sets(&sql[at..]));
    let grouped = group_at.is_some()
        || find_keyword(body, "HAVING", 0).is_some()
        || folds(list)
        || folds(order_text);
    if !grouped && !keys_only && over_at_top(order_text) {
        return sorted_by_windows(list, body, order_text, tail, distinct);
    }
    if !grouped || !(windows || sets || keys_only) || keys_only && (windows || sets || group_at.is_none()) {
        return None;
    }

    let items = read_items(list)?;
    let body = match group_at {
        Some(_) => with_resolved_keys(body, &items)?,
        None => body.to_string(),
    };
    let keys = grouping_keys(&body);
    let keyed = {
        // An expression over a key the fold reads is one it computes too.
        let computed: Vec<String> = keys.iter().filter(|key| sets || !made_of_keys(key, &body)).cloned().collect();
        let read = |text: &str| reads_a_key(text, &computed);
        !computed.is_empty()
            && (items.iter().any(|i| read(&i.expr)) || split_definitions(order_text).iter().any(|term| sort_term(term).is_some_and(|(expr, _)| read(expr))))
    };
    if keys_only && !keyed {
        return None;
    }
    // Each sort term as what the outer query sorts by: an item's position,
    // or an expression computed below.
    let mut order: Vec<(Sort, String)> = Vec::new();
    for raw in split_definitions(order_text) {
        if raw.trim().is_empty() {
            continue;
        }
        let (expr, modifiers) = sort_term(&raw)?;
        order.push((resolve_sort(expr, &items)?, modifiers));
    }
    let computed = order.iter().any(|(s, _)| matches!(s, Sort::Expr(_)));
    // An item repeated (`GROUPING(g)` selected and sorted by) is one the
    // `UNION ALL` does not find by its text.
    let repeated = order.iter().any(|(s, _)| matches!(s, Sort::Repeated(_)));
    // Grouping sets alone: their `UNION ALL` sorts by an output column, and
    // nothing else of it needs the rows of every set together.
    if !windows && !distinct && !computed && !repeated && !keyed {
        return None;
    }
    // PostgreSQL's rule: what a DISTINCT is sorted by is in its select list.
    if distinct && computed {
        return None;
    }

    let mut refs: Vec<String> = Vec::new();
    let mut outer: Vec<String> = Vec::with_capacity(items.len());
    for item in &items {
        let text = over_groups(&item.expr, &keys, &mut refs)?;
        outer.push(format!("{text} AS {}", super::views::quote_ident(&item.name)));
    }
    let mut sorted_by_window = Vec::new();
    let mut terms = Vec::with_capacity(order.len());
    for (sort, modifiers) in &order {
        terms.push(match sort {
            Sort::Item(at) | Sort::Repeated(at) => format!("{}{modifiers}", at + 1),
            Sort::Expr(expr) => {
                let text = over_groups(expr, &keys, &mut refs)?;
                if has_word(&text, "OVER") {
                    // The scan sorts by a column: the window is made one,
                    // a level further in.
                    sorted_by_window.push(text);
                    format!("__s{}{modifiers}", sorted_by_window.len() - 1)
                } else {
                    format!("{text}{modifiers}")
                }
            }
        });
    }
    if refs.is_empty() {
        // Nothing is read of a group (`count(*) OVER ()` alone): the inner
        // query still says how many there are.
        refs.push("count(*)".to_string());
    }
    let inner: Vec<String> = refs.iter().enumerate().map(|(i, r)| format!("{r} AS __w{i}")).collect();
    let groups = format!("(SELECT {} {body}) __g", inner.join(", "));
    let head = if distinct { "SELECT DISTINCT" } else { "SELECT" };
    let mut out = if sorted_by_window.is_empty() {
        format!("{head} {} FROM {groups}", outer.join(", "))
    } else {
        // Items under names of their own (two may share an output name),
        // and every group column an ordinary sort term may read.
        let mut columns: Vec<String> = Vec::new();
        let mut shown: Vec<String> = Vec::new();
        for (i, item) in items.iter().enumerate() {
            let text = over_groups(&item.expr, &keys, &mut refs)?;
            columns.push(format!("{text} AS __c{i}"));
            shown.push(format!("__c{i} AS {}", super::views::quote_ident(&item.name)));
        }
        columns.extend(sorted_by_window.iter().enumerate().map(|(i, w)| format!("{w} AS __s{i}")));
        columns.extend((0..refs.len()).map(|i| format!("__w{i}")));
        format!("{head} {} FROM (SELECT {} FROM {groups}) __h", shown.join(", "), columns.join(", "))
    };
    if !terms.is_empty() {
        out.push_str(" ORDER BY ");
        out.push_str(&terms.join(", "));
    }
    if !tail.is_empty() {
        out.push(' ');
        out.push_str(tail);
    }
    Some(out)
}

/// Every `SELECT` in `sql` whose `HAVING` the fold does not read, as a filter
/// over the derived table of its groups: one with a `CASE`, and one with no
/// `GROUP BY` beside a list that has no aggregate; and one over the `min` of a
/// text with a nondeterministic collation, which the fold compares by its bytes.
///
/// ```sql
/// SELECT g FROM t GROUP BY g HAVING CASE WHEN g > 0 AND g < 9 THEN sum(v) END > 5
/// SELECT __w0 AS "g" FROM (SELECT g AS __w0, sum(v) AS __w1 FROM t GROUP BY g) __g
///  WHERE CASE WHEN __w0 > 0 AND __w0 < 9 THEN __w1 END > 5
/// ```
pub(crate) fn having_as_filter(sql: &str, database: &Database) -> Option<String> {
    use super::whole_rows::Text;
    if !crate::core::sql_scan::contains_ignore_ascii_case(sql, b"having") {
        return None;
    }
    // `mode() WITHIN GROUP (ORDER BY x)` as the one call it is: an aggregate is
    // taken up to its closing parenthesis, and lost what it is ordered by.
    let ordered = crate::core::sql_scan::within_group(sql);
    let sql = ordered.as_ref();
    const SETS: &[&str] = &["UNION", "INTERSECT", "EXCEPT"];
    let mut text: Option<String> = None;
    // Innermost first; each rewritten leaves one `HAVING` less.
    for _ in 0..32 {
        let current = text.as_deref().unwrap_or(sql);
        let t = Text::new(current)?;
        let next = (0..t.t.len()).rev().filter(|&i| t.is(i, "HAVING")).find_map(|having| {
            let beside = |i: &usize| t.t[*i].up == t.t[having].up;
            let start = (0..having).rev().filter(beside).find(|&i| t.is(i, "SELECT"))?;
            let after = |words: &[&str]| (having..t.t.len()).filter(beside).find(|&i| t.is_any(i, words)).map(|i| t.t[i].start);
            // Past a set operator, the sort and the limit are the whole's.
            let a_branch = (0..start).rev().filter(beside).any(|i| t.is_any(i, SETS));
            let last = if a_branch { after(&["ORDER", "LIMIT", "OFFSET", "FETCH"]) } else { None };
            let closed = (having..t.t.len()).find(|&i| t.kind(i) == Some(super::whole_rows::Kind::Close) && t.t[i].mate < start);
            let end = [after(SETS), last, after(&["RETURNING", "ON"]), closed.map(|i| t.t[i].start)].into_iter().flatten().min();
            let end = end.unwrap_or_else(|| current.trim_end().trim_end_matches(';').len());
            let start = t.t[start].start;
            let query = having_over_groups(current.get(start..end)?.trim_end(), database)?;
            Some(format!("{}{query} {}", &current[..start], &current[end..]))
        });
        match next {
            Some(next) => text = Some(next),
            None => break,
        }
    }
    text
}

/// Every `SELECT DISTINCT` in `sql` over groups that its list does not tell
/// apart, over the derived table of its groups, and one sorted by an
/// expression of its list, sorted by that item's position.
///
/// ```sql
/// SELECT DISTINCT count(*) FROM t GROUP BY g ORDER BY count(*)
/// SELECT DISTINCT __d0 AS "count" FROM (SELECT count(*) AS __d0 FROM t GROUP BY g) __distinct ORDER BY 1
/// SELECT DISTINCT a + 1 AS v FROM t ORDER BY a + 1
/// SELECT DISTINCT a + 1 AS v FROM t ORDER BY 1
/// ```
///
/// The fold answered a row for each group, equal ones too, and the scan sorts
/// by a column. The text of PostgreSQL's 42P10 where the groups are sorted by
/// what is not in the list.
pub(crate) fn distinct_queries(sql: &str) -> Result<Option<String>, String> {
    use super::whole_rows::{Kind, Text};
    let has = |word: &[u8]| crate::core::sql_scan::contains_ignore_ascii_case(sql, word);
    if !has(b"distinct") || !(has(b"group") || has(b"order")) {
        return Ok(None);
    }
    const SETS: &[&str] = &["UNION", "INTERSECT", "EXCEPT"];
    let mut text: Option<String> = None;
    // Innermost first; each is left as it is once it is rewritten.
    for _ in 0..32 {
        let current = text.as_deref().unwrap_or(sql);
        let Some(t) = Text::new(current) else { break };
        // (A view keeps its query as it was written, and has it read here
        // when it is.)
        if t.is(0, "CREATE") && (1..6).any(|i| t.is(i, "VIEW")) {
            return Ok(None);
        }
        let mut next = None;
        for at in (0..t.t.len()).rev().filter(|&i| t.is(i, "SELECT") && t.is(i + 1, "DISTINCT") && !t.is(i + 2, "ON")) {
            let beside = |i: &usize| t.t[*i].up == t.t[at].up;
            let after = |words: &[&str]| (at + 1..t.t.len()).filter(beside).find(|&i| t.is_any(i, words));
            let a_branch = (0..at).rev().filter(beside).any(|i| t.is_any(i, SETS));
            let last = if a_branch { after(&["ORDER", "LIMIT", "OFFSET", "FETCH"]) } else { None };
            let closed = (at..t.t.len()).find(|&i| t.kind(i) == Some(Kind::Close) && t.t[i].mate < at);
            let conflict = after(&["CONFLICT"]).filter(|&i| t.is(i - 1, "ON")).map(|i| i - 1);
            // `CREATE TABLE … AS … WITH [NO] DATA`.
            let data = after(&["WITH"]).filter(|&i| t.is_any(i + 1, &["NO", "DATA"]));
            let end = [after(SETS), last, after(&["RETURNING"]), conflict, data, closed].into_iter().flatten().map(|i| t.t[i].start).min();
            let end = end.unwrap_or_else(|| current.trim_end().trim_end_matches(';').len());
            let start = t.t[at].start;
            // Asked only whether a row is there, or a value among them.
            let tested = at.checked_sub(2).is_some_and(|i| t.paren(i + 1) && t.is_any(i, &["EXISTS", "IN", "ANY", "ALL", "SOME"]))
                && after(&["LIMIT", "OFFSET", "FETCH"]).is_none();
            let Some(query) = current.get(start..end) else { continue };
            if let Some(query) = distinct_query(query.trim_end(), tested)? {
                next = Some(format!("{}{query} {}", &current[..start], &current[end..]).trim_end().to_string());
                break;
            }
        }
        match next {
            Some(next) => text = Some(next),
            None => break,
        }
    }
    Ok(text)
}

/// [`distinct_queries`] of the one query `sql`. `tested`: equal rows of it
/// make no difference.
fn distinct_query(sql: &str, tested: bool) -> Result<Option<String>, String> {
    let Some(list_text) = strip_word(sql, "SELECT").and_then(|rest| strip_word(rest, "DISTINCT")) else { return Ok(None) };
    let list_at = sql.len() - list_text.len();
    let Some(from_at) = find_keyword(sql, "FROM", list_at) else { return Ok(None) };
    if ["FOR", "WINDOW", "INTO"].iter().any(|w| find_keyword(sql, w, list_at).is_some()) {
        return Ok(None);
    }
    let list = sql[list_at..from_at].trim();
    let group_at = find_phrase(sql, &["GROUP", "BY"], from_at);
    let order_at = find_phrase(sql, &["ORDER", "BY"], from_at);
    if group_at.is_none() && order_at.is_none() {
        return Ok(None);
    }
    let after_order = order_at.map_or(from_at, |at| phrase_end(sql, at, &["ORDER", "BY"]));
    let tail_at =
        ["LIMIT", "OFFSET", "FETCH"].iter().filter_map(|w| find_keyword(sql, w, after_order)).min().unwrap_or(sql.len());
    let body = sql[from_at..order_at.unwrap_or(tail_at).min(tail_at)].trim();
    let order_text = order_at.map(|_| &sql[after_order..tail_at]).unwrap_or("");
    let tail = sql[tail_at..].trim();
    let Some(items) = read_items(list) else { return Ok(None) };
    // Windows and grouping sets have their own form (`rewrite`).
    if over_at_top(list) || over_at_top(order_text) || group_at.is_some_and(|at| names_grouping_sets(&sql[at..])) {
        return Ok(None);
    }
    let groups = match group_at {
        Some(_) if !tested => match with_resolved_keys(body, &items) {
            Some(body) if !lists_the_keys(&body, &items) => Some(body),
            _ => None,
        },
        _ => None,
    };
    let mut repeats = false;
    let mut terms = Vec::new();
    for raw in split_definitions(order_text).iter().filter(|raw| !raw.trim().is_empty()) {
        let Some((expr, modifiers)) = sort_term(raw) else { return Ok(None) };
        let column = super::window_join::is_bare_reference(expr);
        // (`t.g` where the list says `g`.)
        let last = |text: &str| norm(text.rsplit('.').next().unwrap_or(text));
        let named = || items.iter().position(|i| column && super::window_join::is_bare_reference(&i.expr) && last(&i.expr) == last(expr));
        terms.push(match resolve_sort(expr, &items) {
            Some(Sort::Repeated(at)) => {
                repeats |= !column;
                if column && groups.is_none() { raw.trim().to_string() } else { format!("{}{modifiers}", at + 1) }
            }
            Some(Sort::Item(at)) if groups.is_some() => format!("{}{modifiers}", at + 1),
            Some(Sort::Expr(_)) if groups.is_some() => match named() {
                Some(at) => format!("{}{modifiers}", at + 1),
                None => return Err("for SELECT DISTINCT, ORDER BY expressions must appear in select list".to_string()),
            },
            None if groups.is_some() => return Ok(None),
            _ => raw.trim().to_string(),
        });
    }
    let mut out = match groups {
        Some(body) => {
            let inner: Vec<String> = items.iter().enumerate().map(|(i, item)| format!("{} AS __d{i}", item.expr)).collect();
            let shown: Vec<String> =
                items.iter().enumerate().map(|(i, item)| format!("__d{i} AS {}", super::views::quote_ident(&item.name))).collect();
            format!("SELECT DISTINCT {} FROM (SELECT {} {body}) __distinct", shown.join(", "), inner.join(", "))
        }
        None if repeats => format!("SELECT DISTINCT {list} {body}"),
        None => return Ok(None),
    };
    if !terms.is_empty() {
        out.push_str(" ORDER BY ");
        out.push_str(&terms.join(", "));
    }
    if !tail.is_empty() {
        out.push(' ');
        out.push_str(tail);
    }
    Ok(Some(out))
}

/// Whether each key of `body`'s `GROUP BY` is one of `items`: no two groups
/// are one row then.
fn lists_the_keys(body: &str, items: &[Item]) -> bool {
    let Some((start, end)) = group_list(body) else { return false };
    let listed: Vec<String> = items.iter().map(|i| norm(&i.expr)).collect();
    split_definitions(&body[start..end]).iter().all(|key| listed.contains(&norm(key)))
}

/// Whether the `HAVING` `condition` of `query` has an aggregate whose result
/// has a nondeterministic collation, or, over a join, names a column that has
/// one. As a column of the groups' table it is compared under it.
fn aggregates_a_collated_text(query: &str, condition: &str, database: &Database) -> bool {
    let texts: Vec<&str> = super::lexer_query::find_aggregate_calls(condition)
        .into_iter()
        .filter_map(|(start, end)| super::cte::aggregated_text(&condition[start..end]))
        .collect();
    // (The words of a `FROM` list with one item.)
    let from = find_keyword(query, "FROM", 0).map_or("", |at| &query[at..]);
    let joins = from.contains(',') || find_keyword(from, "JOIN", 0).is_some();
    if texts.is_empty() && !joins {
        return false;
    }
    let read = super::collation_given::fields_read(query, database);
    let relations: Vec<(&str, &[SchemaField])> = read.iter().map(|(alias, fields)| (alias.as_str(), fields.as_slice())).collect();
    let collated = |text: &str| super::join::strength_over(text, &relations).is_some();
    texts.iter().any(|text| collated(text)) || read.len() > 1 && super::join::column_references(condition).iter().any(|name| collated(name))
}

/// [`having_as_filter`] of the one query `sql`.
fn having_over_groups(sql: &str, database: &Database) -> Option<String> {
    let after_select = strip_word(sql, "SELECT")?;
    let (distinct, list_text) = match strip_word(after_select, "DISTINCT") {
        Some(rest) if strip_word(rest, "ON").is_some() => return None,
        Some(rest) => (true, rest),
        None => (false, strip_word(after_select, "ALL").unwrap_or(after_select)),
    };
    let list_at = sql.len() - list_text.len();
    let having_at = find_keyword(sql, "HAVING", list_at)?;
    if ["FOR", "WINDOW", "INTO"].iter().any(|w| find_keyword(sql, w, list_at).is_some()) {
        return None;
    }
    let from_at = find_keyword(&sql[..having_at], "FROM", list_at);
    let list = sql[list_at..from_at.unwrap_or(having_at)].trim();
    let order_at = find_phrase(sql, &["ORDER", "BY"], having_at);
    let after_order = order_at.map_or(having_at, |at| phrase_end(sql, at, &["ORDER", "BY"]));
    let tail_at =
        ["LIMIT", "OFFSET", "FETCH"].iter().filter_map(|w| find_keyword(sql, w, after_order)).min().unwrap_or(sql.len());
    let condition = sql[having_at + "HAVING".len()..order_at.unwrap_or(tail_at)].trim();
    let order_text = order_at.map(|_| &sql[after_order..tail_at]).unwrap_or("");
    // With no `FROM` there is one row, and so one group.
    let body = match from_at {
        Some(from) => sql[from..having_at].trim(),
        None => "FROM (SELECT 1 AS __rdb_none) AS __rdb_rows",
    };
    let grouped = find_phrase(body, &["GROUP", "BY"], 0);
    if !(has_word(condition, "CASE")
        || grouped.is_none() && (from_at.is_none() || !folds(list))
        || aggregates_a_collated_text(sql, condition, database))
        || grouped.is_some_and(|at| names_grouping_sets(&body[at..]))
        || [list, order_text, condition].iter().any(|text| over_at_top(text))
    {
        return None;
    }
    let items = read_items(list)?;
    let body = match grouped {
        Some(_) => with_resolved_keys(body, &items)?,
        None => body.to_string(),
    };
    let keys = grouping_keys(&body);
    let mut refs: Vec<String> = Vec::new();
    let mut outer = Vec::with_capacity(items.len());
    for item in &items {
        outer.push(format!("{} AS {}", parts_over_groups(&item.expr, &keys, &mut refs)?, super::views::quote_ident(&item.name)));
    }
    let condition = parts_over_groups(condition, &keys, &mut refs)?;
    let mut terms = Vec::new();
    for raw in split_definitions(order_text).iter().filter(|raw| !raw.trim().is_empty()) {
        let (expr, modifiers) = sort_term(raw)?;
        terms.push(match resolve_sort(expr, &items)? {
            Sort::Item(at) | Sort::Repeated(at) => format!("{}{modifiers}", at + 1),
            Sort::Expr(_) if distinct => return None,
            Sort::Expr(expr) => format!("{}{modifiers}", parts_over_groups(&expr, &keys, &mut refs)?),
        });
    }
    // One group, whatever is read of it: an aggregate makes it so.
    if refs.is_empty() || grouped.is_none() && !refs.iter().any(|r| folds(r)) {
        refs.push("count(*)".to_string());
    }
    let inner: Vec<String> = refs.iter().enumerate().map(|(i, r)| format!("{r} AS __w{i}")).collect();
    let head = if distinct { "SELECT DISTINCT" } else { "SELECT" };
    let mut out = format!("{head} {} FROM (SELECT {} {body}) __g WHERE {condition}", outer.join(", "), inner.join(", "));
    if !terms.is_empty() {
        out.push_str(&format!(" ORDER BY {}", terms.join(", ")));
    }
    let tail = sql[tail_at..].trim();
    if !tail.is_empty() {
        out.push(' ');
        out.push_str(tail);
    }
    Some(out)
}

struct Item {
    expr: String,
    alias: Option<String>,
    name: String,
}

/// The select list; `None` for a `*`, whose columns are not known here.
fn read_items(list: &str) -> Option<Vec<Item>> {
    let mut items = Vec::new();
    for raw in split_definitions(list) {
        let raw = raw.trim();
        if raw.is_empty() || raw == "*" || raw.ends_with(".*") {
            return None;
        }
        let (expr, alias) = super::lexer_query::split_alias(raw);
        let name = alias.clone().unwrap_or_else(|| figure_name(expr));
        items.push(Item { expr: expr.trim().to_string(), alias, name });
    }
    Some(items)
}

/// `SELECT … FROM … ORDER BY rank() OVER (…)` with nothing grouped: the scan
/// sorts by a column, so each such term is the item it repeats, or a column
/// of a derived table.
fn sorted_by_windows(list: &str, body: &str, order_text: &str, tail: &str, distinct: bool) -> Option<String> {
    let items = read_items(list)?;
    let mut extra: Vec<String> = Vec::new();
    let mut terms: Vec<String> = Vec::new();
    for raw in split_definitions(order_text) {
        let (expr, modifiers) = sort_term(&raw)?;
        terms.push(match resolve_sort(expr, &items)? {
            Sort::Item(at) | Sort::Repeated(at) => format!("{}{modifiers}", at + 1),
            Sort::Expr(expr) => {
                extra.push(expr);
                format!("__s{}{modifiers}", extra.len() - 1)
            }
        });
    }
    let terms = terms.join(", ");
    let head = if distinct { "SELECT DISTINCT" } else { "SELECT" };
    let mut out = if extra.is_empty() {
        format!("{head} {list} {body} ORDER BY {terms}")
    } else if distinct {
        return None;
    } else {
        let shown: Vec<String> =
            items.iter().enumerate().map(|(i, item)| format!("__c{i} AS {}", super::views::quote_ident(&item.name))).collect();
        let mut columns: Vec<String> = items.iter().enumerate().map(|(i, item)| format!("{} AS __c{i}", item.expr)).collect();
        columns.extend(extra.iter().enumerate().map(|(i, e)| format!("{e} AS __s{i}")));
        format!("SELECT {} FROM (SELECT {} {body}) __h ORDER BY {terms}", shown.join(", "), columns.join(", "))
    };
    if !tail.is_empty() {
        out.push(' ');
        out.push_str(tail);
    }
    Some(out)
}

enum Sort {
    /// An output column, by its position or its name.
    Item(usize),
    /// The item whose expression the term repeats.
    Repeated(usize),
    Expr(String),
}

/// What an `ORDER BY` term sorts by: an output name or position, the item it
/// repeats, or an expression. `None` for a position or a name this cannot
/// read as one item, left to the refusal it has.
fn resolve_sort(term: &str, items: &[Item]) -> Option<Sort> {
    let t = term.trim();
    if !t.is_empty() && t.bytes().all(|b| b.is_ascii_digit()) {
        let n: usize = t.parse().ok()?;
        return (1..=items.len()).contains(&n).then(|| Sort::Item(n - 1));
    }
    crate::core::cancel::text_read(items.len() * 16);
    if let Some((name, quoted)) = as_identifier(t) {
        let mut hits = (0..items.len())
            .filter(|&i| if quoted { items[i].name == name } else { items[i].name.eq_ignore_ascii_case(name) });
        if let Some(first) = hits.next() {
            return match hits.any(|i| norm(&items[i].expr) != norm(&items[first].expr)) {
                true => None,
                false => Some(Sort::Item(first)),
            };
        }
    }
    let key = norm(t);
    Some(match items.iter().position(|i| norm(&i.expr) == key) {
        Some(at) => Sort::Repeated(at),
        None => Sort::Expr(t.to_string()),
    })
}

/// Whether `text` has a window call outside every subquery. `over` has to be
/// followed by its parenthesis; a column may be called that.
fn over_at_top(text: &str) -> bool {
    !calls(text, &|_| true, true).is_empty()
}

/// Whether `text` calls an aggregate over the group, not over a window.
fn folds(text: &str) -> bool {
    !calls(text, &|name| AGGREGATES.iter().any(|a| name.eq_ignore_ascii_case(a)), false).is_empty()
}

/// PostgreSQL's refusal of an aggregate that reads a window, `sum(lag(v) OVER
/// ())`. ([`rewrite`] wrote it into the groups' derived table as it stands,
/// and so again into that one's, without an end.)
pub(super) fn aggregate_of_a_window(sql: &str) -> Option<(&'static str, String)> {
    let aggregate = |name: &str| AGGREGATES.iter().any(|a| name.eq_ignore_ascii_case(a));
    calls(sql, &aggregate, false).into_iter().find_map(|at| {
        let call = Call::at(sql, at, name_end(sql.as_bytes(), at))?;
        let arguments = matching_paren(sql, call.open)? + 1;
        if over_at_top(&sql[call.open..arguments]) {
            return Some(("42803", "aggregate function calls cannot contain window function calls".to_string()));
        }
        over_at_top(&sql[arguments..call.end]).then(|| ("42P20", "window functions are not allowed in FILTER".to_string()))
    })
}

/// The function calls in `text`, outside quotes and subqueries, whose name
/// `wanted` takes and which are (`over`) or are not followed by `OVER (…)`.
fn calls(text: &str, wanted: &dyn Fn(&str) -> bool, over: bool) -> Vec<usize> {
    let bytes = text.as_bytes();
    let mut found = Vec::new();
    let mut i = 0usize;
    while i < bytes.len() {
        if let Some(end) = crate::core::sql_scan::skip_quoted(bytes, i) {
            i = end.max(i + 1);
            continue;
        }
        if bytes[i] == b'(' && opens_subquery(text, i) {
            i = matching_paren(text, i).map_or(bytes.len(), |c| c + 1);
            continue;
        }
        if !starts_name(bytes, i) {
            i += 1;
            continue;
        }
        let end = name_end(bytes, i);
        if let Some(call) = Call::at(text, i, end) {
            if call.over == over && wanted(&text[i..end]) {
                found.push(i);
            }
        }
        i = end;
    }
    found
}

/// A function call: where its arguments close, where its `FILTER (…)`
/// closes when it has one, and whether `OVER (` follows.
struct Call {
    open: usize,
    end: usize,
    over: bool,
}

impl Call {
    fn at(text: &str, start: usize, name_end: usize) -> Option<Call> {
        let skip = |at: usize| at + (text[at..].len() - text[at..].trim_start().len());
        let open = skip(name_end);
        let word = &text[start..name_end];
        if text.as_bytes().get(open) != Some(&b'(') || WORDS.iter().any(|w| word.eq_ignore_ascii_case(w) && !word.eq_ignore_ascii_case("CAST")) {
            return None;
        }
        let mut end = matching_paren(text, open)? + 1;
        let next = skip(end);
        if crate::core::sql_scan::starts_with_keyword(&text[next..], "FILTER") {
            let filter = skip(next + "FILTER".len());
            if text.as_bytes().get(filter) == Some(&b'(') {
                end = matching_paren(text, filter)? + 1;
            }
        }
        let next = skip(end);
        let over = crate::core::sql_scan::starts_with_keyword(&text[next..], "OVER")
            && text[next + "OVER".len()..].trim_start().starts_with('(');
        Some(Call { open, end, over })
    }
}

fn opens_subquery(text: &str, open: usize) -> bool {
    let inside = text[open + 1..].trim_start();
    ["SELECT", "WITH", "VALUES"].iter().any(|k| crate::core::sql_scan::starts_with_keyword(inside, k))
}

/// Whether a bare name starts at `i`, not inside another word, a number or
/// after a `.`.
fn starts_name(bytes: &[u8], i: usize) -> bool {
    (bytes[i].is_ascii_alphabetic() || bytes[i] == b'_' || bytes[i] >= 0x80)
        && (i == 0 || !(bytes[i - 1].is_ascii_alphanumeric() || matches!(bytes[i - 1], b'_' | b'$' | b'.') || bytes[i - 1] >= 0x80))
}

fn name_end(bytes: &[u8], mut i: usize) -> usize {
    while i < bytes.len() && (bytes[i].is_ascii_alphanumeric() || matches!(bytes[i], b'_' | b'$') || bytes[i] >= 0x80) {
        i += 1;
    }
    i
}

/// `expr` over the derived table of the groups: everything computed for a
/// group as one of its columns (added to `refs`), the windows left to run
/// over them. `None` when a part of it cannot be told apart.
fn over_groups(expr: &str, keys: &[String], refs: &mut Vec<String>) -> Option<String> {
    crate::core::stack_limit::must();
    crate::core::cancel::text_read(refs.len() * 16);
    if !over_at_top(expr) && !reads_a_key(expr, keys) {
        return Some(format!("__w{}", slot(refs, expr.trim().to_string())));
    }
    over_parts(expr, keys, refs, false)
}

/// [`over_groups`], with nothing but the aggregates, the keys and the columns
/// computed below: what a `CASE` tests first is not computed ahead of it.
fn parts_over_groups(expr: &str, keys: &[String], refs: &mut Vec<String>) -> Option<String> {
    over_parts(expr, keys, refs, true)
}

fn over_parts(expr: &str, keys: &[String], refs: &mut Vec<String>, apart: bool) -> Option<String> {
    let text = window_terms(expr, refs)?;
    let bytes = text.as_bytes();
    let mut out = String::with_capacity(text.len());
    let mut copied = 0usize;
    let mut i = 0usize;
    while i < bytes.len() {
        if bytes[i] == b'\'' {
            i = crate::core::sql_scan::skip_quoted(bytes, i)?.max(i + 1);
            continue;
        }
        if bytes[i] == b'(' {
            if opens_subquery(&text, i) {
                return None;
            }
            // A window inside parentheses (`(rank() OVER (…))::text`, a
            // function's argument): that text by itself, since its
            // arguments and its specification are read a level at a time.
            let close = matching_paren(&text, i)?;
            if over_at_top(&text[i + 1..close]) {
                out.push_str(&text[copied..i + 1]);
                out.push_str(&over_groups(&text[i + 1..close], keys, refs)?);
                copied = close;
                i = close + 1;
                continue;
            }
        }
        // A grouping key that is an expression, before its columns are read:
        // `k + 1` grouped does not make `k` so.
        let boundary = i == 0 || !(bytes[i - 1].is_ascii_alphanumeric() || matches!(bytes[i - 1], b'_' | b'$' | b'.' | b'"'));
        if boundary {
            let key = keys.iter().find_map(|key| Some((key, key_at(&text, i, key)?)));
            if let Some((key, end)) = key {
                out.push_str(&text[copied..i]);
                out.push_str(&format!("__w{}", slot(refs, key.clone())));
                i = end;
                copied = i;
                continue;
            }
        }
        // A cast's type, of one word or more (`double precision`,
        // `timestamp with time zone`).
        if bytes[i] == b':' && bytes.get(i + 1) == Some(&b':') {
            i += 2;
            while i < bytes.len() && bytes[i].is_ascii_whitespace() {
                i += 1;
            }
            i = name_end(bytes, i);
            loop {
                let gap = text[i..].len() - text[i..].trim_start().len();
                let end = name_end(bytes, i + gap);
                let more = ["PRECISION", "VARYING", "WITH", "WITHOUT", "TIME", "ZONE"];
                if gap == 0 || !more.iter().any(|w| text[i + gap..end].eq_ignore_ascii_case(w)) {
                    break;
                }
                i = end;
            }
            continue;
        }
        let quoted = bytes[i] == b'"' && boundary;
        if !quoted && !starts_name(bytes, i) {
            i += 1;
            continue;
        }
        let first_end = if quoted { crate::core::sql_scan::skip_quoted(bytes, i)? } else { name_end(bytes, i) };
        let word = &text[i..first_end];
        if !quoted {
            if let Some(call) = Call::at(&text, i, first_end) {
                let whole = &text[i..call.end];
                if call.over || over_at_top(whole) || (!of_the_group(word) && (apart || reads_a_key(whole, keys))) {
                    // The window itself, or a function of one or of a key:
                    // its parts. (`extract(year FROM …)`: a field first.)
                    i = call.open;
                    if word.eq_ignore_ascii_case("extract") {
                        i += 1;
                        i += text[i..].len() - text[i..].trim_start().len();
                        i = name_end(bytes, i).max(call.open + 1);
                    }
                    continue;
                }
                out.push_str(&text[copied..i]);
                out.push_str(&format!("__w{}", slot(refs, whole.to_string())));
                i = call.end;
                copied = i;
                continue;
            }
            let computed = word.strip_prefix("__w").is_some_and(|n| !n.is_empty() && n.bytes().all(|b| b.is_ascii_digit()));
            if computed || WORDS.iter().any(|w| word.eq_ignore_ascii_case(w)) {
                let names_next = ["AS", "COLLATE"].iter().any(|w| word.eq_ignore_ascii_case(w));
                i = first_end;
                if names_next {
                    // A type (`CAST(x AS t)`) or a collation.
                    while i < bytes.len() && bytes[i].is_ascii_whitespace() {
                        i += 1;
                    }
                    i = crate::core::sql_scan::skip_quoted(bytes, i).unwrap_or_else(|| name_end(bytes, i)).max(i);
                    if word.eq_ignore_ascii_case("AS") {
                        // The rest of the type, up to the `)` of the `CAST`.
                        let mut depth = 0i32;
                        while i < bytes.len() && (depth > 0 || bytes[i] != b')') {
                            depth += i32::from(bytes[i] == b'(') - i32::from(bytes[i] == b')');
                            i += 1;
                        }
                    }
                }
                continue;
            }
            // `date '2024-01-01'`: a constant's type.
            if text[first_end..].trim_start().starts_with('\'') {
                i = first_end;
                continue;
            }
        }
        // A column, qualified or not.
        let mut end = first_end;
        if bytes.get(end) == Some(&b'.') && end + 1 < bytes.len() {
            end = match crate::core::sql_scan::skip_quoted(bytes, end + 1) {
                Some(e) => e,
                None => name_end(bytes, end + 1),
            };
        }
        // A function by its schema's name.
        if apart && text[end..].trim_start().starts_with('(') {
            return None;
        }
        out.push_str(&text[copied..i]);
        out.push_str(&format!("__w{}", slot(refs, text[i..end].to_string())));
        i = end;
        copied = end;
    }
    out.push_str(&text[copied..]);
    Some(out)
}

/// Whether `name` is a function of the group's rows, or of its keys as they
/// are written (`GROUPING`), whose arguments stay with it.
fn of_the_group(name: &str) -> bool {
    let starts = |with: &str| name.get(..with.len()).is_some_and(|n| n.eq_ignore_ascii_case(with));
    name.eq_ignore_ascii_case("grouping")
        || AGGREGATES.iter().any(|a| name.eq_ignore_ascii_case(a))
        || name.eq_ignore_ascii_case("corr")
        || ["covar_", "regr_", "json_arrayagg", "json_objectagg"].iter().any(|w| starts(w))
}

/// Whether `expr` has one of `keys` in it as an operand, outside aggregates
/// and subqueries, and is not that key itself.
fn reads_a_key(expr: &str, keys: &[String]) -> bool {
    let whole = expr.trim();
    if keys.is_empty() || keys.iter().any(|key| key_at(whole, 0, key) == Some(whole.len()) || norm(key) == norm(whole)) {
        return false;
    }
    let bytes = whole.as_bytes();
    let mut i = 0usize;
    while i < bytes.len() {
        let boundary = i == 0 || !(bytes[i - 1].is_ascii_alphanumeric() || matches!(bytes[i - 1], b'_' | b'$' | b'.' | b'"') || bytes[i - 1] >= 0x80);
        if boundary && whole.is_char_boundary(i) && keys.iter().any(|key| key_at(whole, i, key).is_some()) {
            // `… WITHIN GROUP (…)` is not read here.
            return !has_word(whole, "WITHIN");
        }
        if let Some(end) = crate::core::sql_scan::skip_quoted(bytes, i) {
            i = end.max(i + 1);
            continue;
        }
        if bytes[i] == b'(' && opens_subquery(whole, i) {
            i = matching_paren(whole, i).map_or(bytes.len(), |c| c + 1);
            continue;
        }
        if !starts_name(bytes, i) {
            i += 1;
            continue;
        }
        let end = name_end(bytes, i);
        i = match Call::at(whole, i, end) {
            Some(call) if of_the_group(&whole[i..end]) => call.end,
            _ => end,
        };
    }
    false
}

/// Whether each column of the key `key` is one of the keys of `body`: an
/// expression over the key is one over them then, which the fold reads.
fn made_of_keys(key: &str, body: &str) -> bool {
    let Some((start, end)) = group_list(body) else { return false };
    let plain: Vec<String> = split_definitions(&body[start..end]);
    let mut keys = Vec::new();
    let mut i = 0usize;
    let bytes = key.as_bytes();
    while i < bytes.len() {
        if bytes[i] == b'\'' {
            i = crate::core::sql_scan::skip_quoted(bytes, i).unwrap_or(bytes.len()).max(i + 1);
            continue;
        }
        if !starts_name(bytes, i) && bytes[i] != b'"' {
            i += 1;
            continue;
        }
        let mut end = i;
        while end < bytes.len() {
            end = match crate::core::sql_scan::skip_quoted(bytes, end) {
                Some(e) => e.max(end + 1),
                None => name_end(bytes, end),
            };
            if bytes.get(end) != Some(&b'.') {
                break;
            }
            end += 1;
        }
        let end = end.max(i + 1);
        if Call::at(key, i, end).is_none() {
            keys.push(&key[i..end]);
        }
        i = end;
    }
    keys.iter().all(|name| plain.iter().any(|p| p.trim().eq_ignore_ascii_case(name)))
}

/// Where `key` ends in `text`, when it stands at `at` as an operand of its
/// own: the same text but for its spaces and the case of its words, with no
/// operator beside it that binds a part of it closer (`k + 1` is no operand
/// of `k + 1 * 2`).
pub(super) fn key_at(text: &str, at: usize, key: &str) -> Option<usize> {
    let (t, k) = (text.as_bytes(), key.trim().as_bytes());
    let part = |b: u8| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'$') || b >= 0x80;
    let (mut i, mut j) = (at, 0usize);
    let mut quote: Option<u8> = None;
    if !t.get(at)?.eq_ignore_ascii_case(k.first()?) {
        return None;
    }
    while j < k.len() {
        let (from_i, from_j) = (i, j);
        if quote.is_none() {
            while k[j].is_ascii_whitespace() {
                j += 1;
            }
            while t.get(i)?.is_ascii_whitespace() {
                i += 1;
            }
        }
        let (a, b) = (*t.get(i)?, k[j]);
        let apart = (i > from_i) != (j > from_j);
        if apart && j > 0 && part(b) && part(k[from_j - 1]) {
            return None;
        }
        let quoted = quote.is_some() || matches!(b, b'\'' | b'"');
        if a != b && (quoted || !a.eq_ignore_ascii_case(&b)) {
            return None;
        }
        match quote {
            Some(q) if q == b => quote = None,
            None if quoted => quote = Some(b),
            _ => {}
        }
        i += 1;
        j += 1;
    }
    if part(k[k.len() - 1]) && t.get(i).is_some_and(|b| part(*b)) || matches!(t.get(i), Some(b'(' | b'.')) {
        return None;
    }
    let own = binding(key.trim());
    (own > neighbour(&text[..at], false) && own >= neighbour(&text[i..], true)).then_some(i)
}

/// How close an operator binds, by its place in PostgreSQL's table; a word
/// that is no operator of an expression binds nothing (0).
fn operator_binding(text: &str) -> u8 {
    let word = |words: &[&str]| words.iter().any(|w| text.eq_ignore_ascii_case(w));
    match text.as_bytes().first() {
        None | Some(b'(' | b')' | b',' | b'[' | b']') => 0,
        Some(c) if c.is_ascii_alphabetic() => {
            if word(&["OR", "CASE", "WHEN", "THEN", "ELSE", "END", "AS", "FROM", "FOR", "ASC", "DESC", "NULLS"]) {
                0
            } else if word(&["AND"]) {
                1
            } else if word(&["NOT"]) {
                2
            } else if word(&["IS", "ISNULL", "NOTNULL"]) {
                3
            } else if word(&["LIKE", "ILIKE", "IN", "BETWEEN", "SIMILAR"]) {
                5
            } else if word(&["AT"]) {
                10
            } else {
                // `COLLATE`, a type before its constant, anything else.
                99
            }
        }
        _ => match text {
            "<" | ">" | "=" | "<=" | ">=" | "<>" | "!=" => 4,
            "+" | "-" => 7,
            "*" | "/" | "%" => 8,
            "^" => 9,
            "::" => 13,
            _ if text.bytes().all(|b| OPERATOR.contains(&b)) => 6,
            _ => 99,
        },
    }
}

/// The bytes an operator is written with.
const OPERATOR: &[u8] = b"+-*/<>=~!@#%^&|`?:";

/// How close the operator beside a key binds: the first of `text` when it is
/// `after` the key, else the last.
fn neighbour(text: &str, after: bool) -> u8 {
    let text = text.trim();
    let bytes = text.as_bytes();
    let edge = |i: usize| if after { bytes[i] } else { bytes[bytes.len() - 1 - i] };
    if bytes.is_empty() {
        return 0;
    }
    let same: fn(u8) -> bool = match edge(0) {
        c if OPERATOR.contains(&c) => |c: u8| OPERATOR.contains(&c),
        c if c.is_ascii_alphabetic() => |c: u8| c.is_ascii_alphanumeric() || c == b'_',
        c if matches!(c, b'(' | b')' | b',' | b'[' | b']') => return if c == b'[' && after { 99 } else { 0 },
        _ => return 99,
    };
    let len = (0..bytes.len()).take_while(|&i| same(edge(i))).count();
    if !OPERATOR.contains(&edge(0)) {
        return operator_binding(if after { &text[..len] } else { &text[text.len() - len..] });
    }
    // A sign is an operator of its own: `* -2`, `*-2`, `(-k`.
    let signed = |run: &str| run.len() > 1 && run.ends_with(['-', '+']) && run.bytes().all(|b| b"+-*/<>=".contains(&b));
    if after {
        let mut run = &text[..len];
        while signed(run) {
            run = &run[..run.len() - 1];
        }
        return operator_binding(run);
    }
    let (before, run) = text.split_at(text.len() - len);
    let before = before.trim_end();
    let word = before.rsplit(|c: char| !(c.is_ascii_alphanumeric() || c == '_')).next().unwrap_or("");
    let opens = before.is_empty() || before.ends_with(['(', ',', '[']) || WORDS.iter().any(|w| word.eq_ignore_ascii_case(w));
    match signed(run) || opens {
        true => 12,
        false => operator_binding(run),
    }
}

/// How close the loosest operator of `key` outside its brackets binds.
fn binding(key: &str) -> u8 {
    let bytes = key.as_bytes();
    let mut loosest = 100u8;
    let mut i = 0usize;
    // `CASE … END` is an operand whole.
    if crate::core::sql_scan::starts_with_keyword(key, "CASE") && key.len() > 3 && key.get(key.len() - 3..).is_some_and(|w| w.eq_ignore_ascii_case("END")) {
        return loosest;
    }
    while i < bytes.len() {
        if let Some(end) = crate::core::sql_scan::skip_quoted(bytes, i) {
            i = end.max(i + 1);
            continue;
        }
        if bytes[i] == b'(' {
            i = matching_paren(key, i).map_or(bytes.len(), |c| c + 1);
            continue;
        }
        if OPERATOR.contains(&bytes[i]) {
            let len = bytes[i..].iter().take_while(|b| OPERATOR.contains(b)).count();
            loosest = loosest.min(operator_binding(&key[i..i + len]));
            i += len;
            continue;
        }
        if starts_name(bytes, i) {
            let end = name_end(bytes, i);
            let word = &key[i..end];
            if ["OR", "AND", "NOT", "IS", "ISNULL", "NOTNULL", "LIKE", "ILIKE", "IN", "BETWEEN", "SIMILAR", "AT"].iter().any(|w| word.eq_ignore_ascii_case(w)) {
                loosest = loosest.min(operator_binding(word));
            } else if word.eq_ignore_ascii_case("COLLATE") {
                loosest = loosest.min(11);
            }
            i = end.max(i + 1);
            continue;
        }
        i += 1;
    }
    loosest
}

/// Whether the text after `GROUP BY` has `ROLLUP (`, `CUBE (` or `GROUPING
/// SETS` in it.
fn names_grouping_sets(text: &str) -> bool {
    let followed = |word: &str, next: &str| {
        find_keyword(text, word, 0)
            .is_some_and(|at| text[at + word.len()..].trim_start().get(..next.len()).is_some_and(|w| w.eq_ignore_ascii_case(next)))
    };
    followed("ROLLUP", "(") || followed("CUBE", "(") || followed("GROUPING", "SETS")
}

/// Where the text of a body's `GROUP BY` list starts and ends.
fn group_list(body: &str) -> Option<(usize, usize)> {
    let at = find_phrase(body, &["GROUP", "BY"], 0)?;
    let start = phrase_end(body, at, &["GROUP", "BY"]);
    Some((start, find_keyword(body, "HAVING", start).unwrap_or(body.len())))
}

/// `body` (from its `FROM` on) with each grouping key that is an output
/// position or an output name written as the item it means: the derived
/// table's list is another one.
fn with_resolved_keys(body: &str, items: &[Item]) -> Option<String> {
    let (start, end) = group_list(body)?;
    let named: Vec<(Option<&str>, &str)> = items.iter().map(|i| (i.alias.as_deref(), i.expr.as_str())).collect();
    Some(format!("{}{}{}", &body[..start], resolve_keys(&body[start..end], &named), &body[end..]))
}

/// A `GROUP BY` list with its positions and output names as the expressions
/// `items` (alias, expression) have for them. A name is the output column's
/// only where the item is not itself a column or a computation over a column
/// of that name: there, as in PostgreSQL, the input column is meant.
pub(super) fn resolve_keys(list: &str, items: &[(Option<&str>, &str)]) -> String {
    let bytes = list.as_bytes();
    let mut out = String::with_capacity(list.len());
    let mut copied = 0usize;
    // An item's expression is written once for each key that names it.
    let most = crate::core::stack_limit::most_text(list.len() + items.iter().map(|(_, e)| e.len()).sum::<usize>());
    // For each open parenthesis, whether it lists keys (`ROLLUP (`, `(a, b)`)
    // rather than arguments.
    let mut lists = vec![true];
    let mut i = 0usize;
    let mut element = true;
    while i < bytes.len() {
        let c = bytes[i];
        if c.is_ascii_whitespace() {
            i += 1;
            continue;
        }
        if element && *lists.last().unwrap_or(&true) {
            let end = crate::core::sql_scan::skip_quoted(bytes, i).unwrap_or_else(|| name_end(bytes, i));
            let alone = end > i && matches!(list[end..].trim_start().bytes().next(), None | Some(b',' | b')'));
            if alone {
                let word = &list[i..end];
                crate::core::cancel::text_read(items.len() * 16);
                let meant = if word.bytes().all(|b| b.is_ascii_digit()) {
                    word.parse::<usize>().ok().and_then(|n| items.get(n.wrapping_sub(1))).map(|(_, e)| *e)
                } else {
                    let name = word.trim_matches('"');
                    items
                        .iter()
                        .find(|(alias, _)| alias.is_some_and(|a| a.eq_ignore_ascii_case(name)))
                        .map(|(_, e)| *e)
                        .filter(|e| as_identifier(e).is_none() && !folds(e) && !over_at_top(e) && !has_word(e, name))
                };
                if let Some(expr) = meant {
                    crate::core::cancel::text_read(expr.len());
                    crate::core::stack_limit::must_fit_text(most, out.len() + (i - copied) + expr.len());
                    out.push_str(&list[copied..i]);
                    out.push_str(expr);
                    copied = end;
                }
                i = end;
                element = false;
                continue;
            }
        }
        match c {
            b'(' => {
                let before = list[..i].trim_end();
                let word = before.rsplit(|ch: char| !(ch.is_ascii_alphanumeric() || ch == '_')).next().unwrap_or("");
                let keys = word.is_empty() || ["ROLLUP", "CUBE", "SETS"].iter().any(|w| word.eq_ignore_ascii_case(w));
                lists.push(keys && *lists.last().unwrap_or(&true));
                element = true;
                i += 1;
            }
            b')' => {
                lists.pop();
                element = false;
                i += 1;
            }
            b',' => {
                element = true;
                i += 1;
            }
            _ => {
                element = false;
                i = crate::core::sql_scan::skip_quoted(bytes, i).unwrap_or(i + 1).max(i + 1);
                while i < bytes.len() && !list.is_char_boundary(i) {
                    i += 1;
                }
            }
        }
    }
    out.push_str(&list[copied..]);
    out
}

/// The grouping keys of `body` that are expressions, as written.
fn grouping_keys(body: &str) -> Vec<String> {
    let Some((start, end)) = group_list(body) else { return Vec::new() };
    let mut keys: Vec<String> = Vec::new();
    let mut pending: Vec<String> = split_definitions(&body[start..end]);
    while let Some(element) = pending.pop() {
        let e = element.trim();
        let open = match e.find('(') {
            Some(open) if matching_paren(e, open) == Some(e.len() - 1) => {
                let word = e[..open].trim();
                let sets = word.is_empty()
                    || ["ROLLUP", "CUBE"].iter().any(|w| word.eq_ignore_ascii_case(w))
                    || word.split_whitespace().map(str::to_ascii_uppercase).eq(["GROUPING", "SETS"]);
                sets.then_some(open)
            }
            _ => None,
        };
        match open {
            Some(open) => pending.extend(split_definitions(&e[open + 1..e.len() - 1])),
            None if !e.is_empty() && !super::window_join::is_bare_reference(e) && depth_at(e, e.len()) == 0 => keys.push(e.to_string()),
            None => {}
        }
    }
    // The longest first: `a + b` before `a`'s own key expression.
    keys.sort_by_key(|k| std::cmp::Reverse(k.len()));
    keys
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn distinct_over_groups_reads_them_from_a_derived_table() {
        for (sql, there) in [
            (
                "SELECT DISTINCT count(*) FROM t GROUP BY g",
                r#"SELECT DISTINCT __d0 AS "count" FROM (SELECT count(*) AS __d0 FROM t GROUP BY g) __distinct"#,
            ),
            (
                "SELECT DISTINCT g % 2 AS v, count(*) FROM t GROUP BY g HAVING count(*) > 1 ORDER BY count(*) DESC, v LIMIT 2",
                r#"SELECT DISTINCT __d0 AS "v", __d1 AS "count" FROM (SELECT g % 2 AS __d0, count(*) AS __d1 FROM t GROUP BY g HAVING count(*) > 1) __distinct ORDER BY 2 DESC, 1 LIMIT 2"#,
            ),
            (
                "SELECT x.v FROM (SELECT DISTINCT max(a) AS v FROM t GROUP BY g) x JOIN u ON u.id = x.v",
                r#"SELECT x.v FROM (SELECT DISTINCT __d0 AS "v" FROM (SELECT max(a) AS __d0 FROM t GROUP BY g) __distinct ) x JOIN u ON u.id = x.v"#,
            ),
            (
                "CREATE TABLE c AS SELECT DISTINCT count(*) AS n FROM t GROUP BY g WITH NO DATA",
                r#"CREATE TABLE c AS SELECT DISTINCT __d0 AS "n" FROM (SELECT count(*) AS __d0 FROM t GROUP BY g) __distinct WITH NO DATA"#,
            ),
            // Sorted by an item's expression.
            ("SELECT DISTINCT a+1 AS v FROM t WHERE a > 1 ORDER BY a + 1 DESC LIMIT 3", "SELECT DISTINCT a+1 AS v FROM t WHERE a > 1 ORDER BY 1 DESC LIMIT 3"),
            ("SELECT DISTINCT g, count(*) FROM t GROUP BY g ORDER BY count(*)", "SELECT DISTINCT g, count(*) FROM t GROUP BY g ORDER BY 2"),
            ("SELECT DISTINCT b, lower(s) FROM t ORDER BY lower(s), b", "SELECT DISTINCT b, lower(s) FROM t ORDER BY 2, b"),
            (
                "SELECT id FROM t WHERE a IN (SELECT DISTINCT b+2 FROM u ORDER BY b+2 LIMIT 5) ORDER BY a+1",
                "SELECT id FROM t WHERE a IN (SELECT DISTINCT b+2 FROM u ORDER BY 1 LIMIT 5 ) ORDER BY a+1",
            ),
        ] {
            assert_eq!(distinct_queries(sql).unwrap().as_deref(), Some(there), "{sql}");
        }
        for kept in [
            "SELECT DISTINCT a FROM t ORDER BY a",
            "CREATE TABLE c AS SELECT DISTINCT g FROM t GROUP BY g WITH NO DATA",
            "SELECT DISTINCT t.a AS v FROM t ORDER BY a",
            "SELECT DISTINCT a+1 AS v FROM t ORDER BY v",
            "SELECT DISTINCT * FROM t ORDER BY a+1",
            "SELECT DISTINCT ON (a) a, b FROM t ORDER BY a, b+1",
            "SELECT id FROM t WHERE EXISTS (SELECT DISTINCT count(*) FROM u GROUP BY k)",
            "SELECT DISTINCT count(*) FROM t",
            "CREATE VIEW v AS SELECT DISTINCT count(*) FROM t GROUP BY g",
        ] {
            assert_eq!(distinct_queries(kept).unwrap(), None, "{kept}");
        }
        assert!(distinct_queries("SELECT DISTINCT count(*) FROM t GROUP BY g ORDER BY g").is_err());
        assert!(distinct_queries("SELECT DISTINCT t.g AS x FROM t GROUP BY g, h ORDER BY t.g").is_ok());
    }

    #[test]
    fn a_window_over_groups_reads_a_derived_table() {
        assert_eq!(
            rewrite("SELECT g, sum(v), rank() OVER (PARTITION BY length(g) ORDER BY sum(v)) FROM t GROUP BY g ORDER BY 1").unwrap(),
            "SELECT __w0 AS \"g\", __w1 AS \"sum\", rank() OVER (PARTITION BY __w2 ORDER BY __w1) AS \"rank\" \
             FROM (SELECT g AS __w0, sum(v) AS __w1, length(g) AS __w2 FROM t GROUP BY g) __g ORDER BY 1"
        );
        // An aggregate with no GROUP BY is a group too; a plain window is not.
        assert!(rewrite("SELECT max(v), rank() OVER (ORDER BY max(v)) FROM t").is_some());
        assert!(rewrite("SELECT max(v) OVER (ORDER BY k) FROM t").is_none());
        assert!(rewrite("SELECT g, sum(v) FROM t GROUP BY g").is_none());
        // Inside a larger expression: the aggregate, a key that is an
        // expression, a filter.
        let x = rewrite("SELECT 100.0 * sum(v) / sum(sum(v)) OVER () AS \"p\", coalesce(lag(sum(v), 1) OVER (ORDER BY k + 1), 0) + (k + 1) FROM t GROUP BY k + 1").unwrap();
        assert!(x.starts_with("SELECT 100.0 * __w0 / sum(__w0) OVER () AS \"p\", coalesce(lag(__w0, 1) OVER (ORDER BY __w1), 0) + (__w1) AS "), "{x}");
        assert!(x.contains("(SELECT sum(v) AS __w0, k + 1 AS __w1 FROM t GROUP BY k + 1) __g"), "{x}");
        let f = rewrite("SELECT g, rank() OVER (ORDER BY count(*) FILTER (WHERE v > 5)) FROM t GROUP BY g").unwrap();
        assert!(f.contains("count(*) FILTER (WHERE v > 5) AS __w1"), "{f}");
    }

    #[test]
    fn an_aggregate_of_a_window_is_refused() {
        for (sql, code) in [
            ("SELECT sum(v - lag(v) OVER (ORDER BY id)) FROM t", Some("42803")),
            ("SELECT g, max(CASE WHEN v > 0 THEN rank() OVER () END) FROM t GROUP BY g", Some("42803")),
            ("SELECT sum(v) FILTER (WHERE row_number() OVER () > 1) FROM t", Some("42P20")),
            ("SELECT sum(sum(v)) OVER (ORDER BY max(g)), sum(v) FROM t GROUP BY g", None),
            ("SELECT max((SELECT lag(v) OVER () FROM u LIMIT 1)), count(*) OVER () FROM t", None),
            ("SELECT sum(over), 'sum(lag(v) OVER ())' FROM t", None),
        ] {
            assert_eq!(aggregate_of_a_window(sql).map(|e| e.0), code, "{sql}");
        }
    }

    #[test]
    fn keys_named_by_position_or_output_name_are_written_out() {
        let items: Vec<(Option<&str>, &str)> = vec![(Some("u"), "upper(g)"), (None, "k"), (Some("g"), "coalesce(g, 'x')")];
        assert_eq!(resolve_keys(" 1, k", &items), " upper(g), k");
        assert_eq!(resolve_keys("ROLLUP (u, 2), length(u)", &items), "ROLLUP (upper(g), k), length(u)");
        assert_eq!(resolve_keys("GROUPING SETS ((u), (g), ())", &items), "GROUPING SETS ((upper(g)), (g), ())");
        assert_eq!(resolve_keys("'é', ключ", &items), "'é', ключ");
        // A long item named by many keys.
        let long = "x".repeat(100_000);
        let keys = vec!["1"; 1000].join(",");
        let ended = std::panic::catch_unwind(|| resolve_keys(&keys, &[(None, long.as_str())])).unwrap_err();
        assert!(crate::core::stack_limit::said(&*ended).is_some_and(|m| m.starts_with("54000")));
    }

    #[test]
    fn grouping_sets_are_sorted_over_all_of_them() {
        assert_eq!(
            rewrite("SELECT g, sum(v) FROM t GROUP BY ROLLUP (g) ORDER BY GROUPING(g), g").unwrap(),
            "SELECT __w0 AS \"g\", __w1 AS \"sum\" FROM (SELECT g AS __w0, sum(v) AS __w1, GROUPING(g) AS __w2 \
             FROM t GROUP BY ROLLUP (g)) __g ORDER BY __w2, 1"
        );
        // Sorted by its output alone, and nothing to make distinct: the
        // UNION ALL answers it.
        assert!(rewrite("SELECT g, sum(v) FROM t GROUP BY ROLLUP (g) ORDER BY g, 2").is_none());
        assert!(rewrite("SELECT DISTINCT g FROM t GROUP BY ROLLUP (g) ORDER BY 1").is_some());
    }

    #[test]
    fn an_expression_over_a_computed_key_reads_the_groups() {
        assert_eq!(
            over_keys("SELECT (k+1)*2, count(*) FROM a GROUP BY k + 1 ORDER BY 1").unwrap(),
            "SELECT (__w0)*2 AS \"?column?\", __w1 AS \"count\" FROM (SELECT k + 1 AS __w0, count(*) AS __w1 FROM a GROUP BY k + 1) __g ORDER BY 1"
        );
        for (item, read) in [
            ("coalesce(upper(t), 'all')", "coalesce(__w0, 'all')"),
            ("CASE WHEN upper(t) = 'X' THEN sum(k) ELSE 0 END", "CASE WHEN __w0 = 'X' THEN __w1 ELSE 0 END"),
            ("CAST(upper(t) AS double precision) + 1", "CAST(__w0 AS double precision) + 1"),
            ("upper(t)::character varying(20) || 'é'", "__w0::character varying(20) || 'é'"),
        ] {
            let x = over_keys(&format!("SELECT {item} AS c FROM a GROUP BY upper(t)")).unwrap();
            assert!(x.starts_with(&format!("SELECT {read} AS \"c\" FROM (SELECT upper(t) AS __w0")), "{x}");
        }
        let x = over_keys("SELECT extract(year FROM date_trunc('month', d)) y FROM a GROUP BY date_trunc('month', d)").unwrap();
        assert!(x.starts_with("SELECT extract(year FROM __w0) AS \"y\""), "{x}");
        assert!(rewrite("SELECT coalesce(upper(t), 'all'), count(*) FROM a GROUP BY ROLLUP (upper(t)) ORDER BY 1").is_some());
        for same in [
            "SELECT k + 1, count(*) FROM a GROUP BY k + 1",
            "SELECT (k + 1), sum(k + 1) FROM a GROUP BY 1",
            "SELECT k * 2 FROM a GROUP BY k",
            // Its column is a key too.
            "SELECT (k + 1) * 2 FROM a GROUP BY k, k + 1",
            // The computed key stands alone, the other is a column.
            "SELECT upper(t), k * 2 FROM a GROUP BY upper(t), k",
            // Not the key: `k` and `1 * 2`, `2 * k` and `1`.
            "SELECT k + 1 * 2 FROM a GROUP BY k + 1",
            "SELECT 2 * k + 1 FROM a GROUP BY k + 1",
            "SELECT k + 1 *-2 FROM a GROUP BY k + 1",
            "SELECT 5 - k ^ 2 FROM a GROUP BY 5 - k",
            "SELECT upper(t || 'A') || 'x' FROM a GROUP BY upper(t || 'a')",
        ] {
            assert_eq!(over_keys(same), None, "{same}");
        }
        // Read from the left, it is.
        assert!(over_keys("SELECT k + 1 + 5 FROM a GROUP BY k + 1").is_some());
        assert!(over_keys("SELECT 5 + k + 1 FROM a GROUP BY k + 1").is_none());
    }

    #[test]
    fn a_sort_by_a_window_is_made_a_column() {
        let x = rewrite("SELECT g FROM t GROUP BY g ORDER BY rank() OVER (ORDER BY sum(v)) DESC LIMIT 2").unwrap();
        assert!(x.ends_with("__h ORDER BY __s0 DESC LIMIT 2"), "{x}");
        assert!(x.contains("rank() OVER (ORDER BY __w1) AS __s0"), "{x}");
        assert_eq!(
            rewrite("SELECT id, rank() OVER (ORDER BY v) FROM t ORDER BY rank() OVER (ORDER BY v) DESC").unwrap(),
            "SELECT id, rank() OVER (ORDER BY v) FROM t ORDER BY 2 DESC"
        );
        assert!(rewrite("SELECT id FROM t ORDER BY rank() OVER (ORDER BY v)").unwrap().ends_with("AS __s0 FROM t) __h ORDER BY __s0"));
    }

    #[test]
    fn every_cut_is_at_a_character() {
        for piece in ["é", "'é'", "\"é\"", "(", ")", "OVER (", "::", "ключ", ",", " "] {
            for other in ["sum(v) OVER (ORDER BY é)", "count(*)", "rank() OVER (", "é + 1", "GROUP BY é", "1"] {
                let _ = rewrite(&format!("SELECT {piece}{other}, rank() OVER (ORDER BY sum(v)) FROM t GROUP BY {other}{piece} ORDER BY {piece}"));
            }
        }
    }
}
