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
    if !grouped && over_at_top(order_text) {
        return sorted_by_windows(list, body, order_text, tail, distinct);
    }
    if !grouped || !(windows || sets) {
        return None;
    }

    let items = read_items(list)?;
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
    if !windows && !distinct && !computed && !repeated {
        return None;
    }
    // PostgreSQL's rule: what a DISTINCT is sorted by is in its select list.
    if distinct && computed {
        return None;
    }

    let body = match group_at {
        Some(_) => with_resolved_keys(body, &items)?,
        None => body.to_string(),
    };
    let keys = grouping_keys(&body);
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
    if !over_at_top(expr) {
        return Some(format!("__w{}", slot(refs, expr.trim().to_string())));
    }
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
            let key = keys.iter().find(|k| {
                text.get(i..i + k.len()).is_some_and(|t| t.eq_ignore_ascii_case(k))
                    && !bytes.get(i + k.len()).is_some_and(|c| c.is_ascii_alphanumeric() || *c == b'_')
            });
            if let Some(key) = key {
                out.push_str(&text[copied..i]);
                out.push_str(&format!("__w{}", slot(refs, key.clone())));
                i += key.len();
                copied = i;
                continue;
            }
        }
        // A cast's type.
        if bytes[i] == b':' && bytes.get(i + 1) == Some(&b':') {
            i += 2;
            while i < bytes.len() && bytes[i].is_ascii_whitespace() {
                i += 1;
            }
            i = name_end(bytes, i);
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
                if call.over || over_at_top(whole) {
                    // The window itself, or a function of one: its parts.
                    i = call.open;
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
                }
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
        out.push_str(&text[copied..i]);
        out.push_str(&format!("__w{}", slot(refs, text[i..end].to_string())));
        i = end;
        copied = end;
    }
    out.push_str(&text[copied..]);
    Some(out)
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
