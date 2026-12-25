//! A subquery that combines, groups, orders or limits, read as a table of
//! its rows.
//!
//! `x IN (SELECT …)` and `x op ANY (SELECT …)` over the outer row ask about
//! each of the subquery's rows, and are written as an `EXISTS` with one more
//! condition (`executor::correlated_in_as_exists`,
//! `executor::correlated_quantified`). The condition can stand in the
//! subquery's own `WHERE` only when nothing happens to the rows after it:
//! not over a `UNION`, a `GROUP BY` or a `LIMIT`. Those were left as they
//! were written and run on their own ("missing FROM-clause entry for table
//! t"). As
//!
//! ```sql
//! SELECT __in."x" FROM (SELECT s.v * 10 AS "x" FROM s WHERE s.id = t.id UNION SELECT 10) __in
//! ```
//!
//! the condition stands over the rows as they come out.

use crate::core::rql::join::find_keyword;
use crate::core::rql::lexer_query::{find_aggregate_calls, leading_word, split_alias};
use crate::core::sql_scan::{matching_close, split_top_level, starts_with_keyword};

/// The name the rows are read by.
const ROWS: &str = "__in";

/// What ends the first branch of a set operation.
const SET_OPERATORS: [&str; 3] = ["UNION", "INTERSECT", "EXCEPT"];

/// `inner` as a plain read of its rows when a condition cannot stand in its
/// own `WHERE`; `None` when it can, or when its columns cannot be named.
pub(crate) fn as_a_table(inner: &str) -> Option<String> {
    let inner = inner.trim();
    if !starts_with_keyword(inner, "SELECT") {
        return None;
    }
    let first_end = SET_OPERATORS.iter().filter_map(|k| find_keyword(inner, k, 0)).min().unwrap_or(inner.len());
    let first = &inner[..first_end];
    let (list_at, list_end) = select_list(first)?;
    let list = &first[list_at..list_end];
    let from = find_keyword(first, "FROM", 0);
    let changed_after = first_end < inner.len()
        || from.is_none()
        || ["GROUP", "HAVING", "ORDER", "LIMIT", "OFFSET", "FETCH", "WINDOW"].iter().any(|k| find_keyword(first, k, 0).is_some())
        || list.contains('*') && split_top_level(list, b',').iter().any(|i| is_star(i))
        || !find_aggregate_calls(list).is_empty();
    if !changed_after {
        return None;
    }
    let mut items: Vec<String> = Vec::new();
    let mut names: Vec<String> = Vec::new();
    for item in split_top_level(list, b',') {
        let item = item.trim();
        if item.is_empty() {
            return None;
        }
        if is_star(item) {
            for (relation, name) in star_columns(first, item)? {
                items.push(format!("{relation}.{0} AS {0}", quoted(&name)));
                names.push(name);
            }
            continue;
        }
        let (expression, name) = named(item);
        let name = match name {
            Some(name) if !names.contains(&name) => name,
            _ => format!("__c{}", names.len() + 1),
        };
        items.push(format!("{expression} AS {}", quoted(&name)));
        names.push(name);
    }
    let read: Vec<String> = names.iter().map(|n| format!("{ROWS}.{}", quoted(n))).collect();
    Some(format!(
        "SELECT {} FROM ({}{}{}) {ROWS}",
        read.join(", "),
        &first[..list_at],
        items.join(", "),
        // The space before what follows the list.
        format!(" {}", inner[list_end..].trim_start()).trim_end()
    ))
}

fn quoted(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

fn is_star(item: &str) -> bool {
    let item = item.trim();
    item == "*" || item.ends_with(".*")
}

/// Where the select list of `first`, one SELECT, begins and ends: after its
/// `DISTINCT [ON (…)]` or `ALL`, up to the clause that follows.
fn select_list(first: &str) -> Option<(usize, usize)> {
    let mut at = "SELECT".len();
    let rest = first[at..].trim_start();
    let past = match (leading_word(rest, "DISTINCT"), leading_word(rest, "ALL")) {
        (Some(after), _) if starts_with_keyword(after, "ON") => {
            let open = after.find('(')?;
            after[matching_close(after, open)? + 1..].trim_start()
        }
        (Some(after), _) | (None, Some(after)) => after,
        (None, None) => rest,
    };
    // `leading_word` trims the end too.
    at = first.trim_end().len() - past.trim_end().len();
    let end = ["FROM", "WHERE", "GROUP", "HAVING", "WINDOW", "ORDER", "LIMIT", "OFFSET", "FETCH"]
        .iter()
        .filter_map(|k| find_keyword(first, k, at))
        .min()
        .unwrap_or(first.len());
    (end > at).then_some((at, end))
}

/// A select item without its alias, and the name PostgreSQL gives its
/// column, `None` for `?column?` and for a name a cast decides.
pub(crate) fn named(item: &str) -> (&str, Option<String>) {
    let (expression, alias) = split_alias(item);
    if let Some(alias) = alias {
        // An alias comes without its quotes, which said to keep its case.
        let name = if item.trim_end().ends_with('"') { alias } else { alias.to_lowercase() };
        return (expression, Some(name));
    }
    let word = |b: u8| b.is_ascii_alphanumeric() || b == b'_' || b >= 0x80;
    let last = item.rsplit('.').next().unwrap_or(item);
    let column = item.split('.').all(|part| {
        part.len() > 2 && part.starts_with('"') && part.ends_with('"') && !part[1..part.len() - 1].contains('"')
            || !part.is_empty() && part.bytes().all(word) && !part.as_bytes()[0].is_ascii_digit()
    });
    if column {
        let name = match last.strip_prefix('"') {
            Some(name) => name.trim_end_matches('"').to_string(),
            None => last.to_lowercase(),
        };
        let constant = !item.contains('.') && ["null", "true", "false"].contains(&name.as_str());
        return (item, (!constant).then_some(name));
    }
    // A call and nothing after it is named by the function.
    let called = item.bytes().take_while(|b| word(*b)).count();
    let whole_call = called > 0
        && item.as_bytes().get(called) == Some(&b'(')
        && matching_close(item, called) == Some(item.len() - 1);
    (item, whole_call.then(|| item[..called].to_lowercase()))
}

/// The columns `*` or `a.*` stands for, each with its relation, when every
/// relation it reads is a query with columns that have names.
fn star_columns(first: &str, item: &str) -> Option<Vec<(String, String)>> {
    let wanted = item.trim().strip_suffix(".*").map(|q| q.trim().trim_matches('"').to_string());
    let from_end = crate::core::rql::lateral::clause_end_of_from(first);
    let mut out: Vec<(String, String)> = Vec::new();
    for (alias, relation) in crate::core::rql::lateral::items_before(first, from_end) {
        if wanted.as_ref().is_some_and(|w| !w.eq_ignore_ascii_case(alias.trim_matches('"'))) {
            continue;
        }
        let body = relation.strip_prefix('(')?.strip_suffix(')')?.trim();
        if !starts_with_keyword(body, "SELECT") {
            return None;
        }
        let branch_end = SET_OPERATORS.iter().filter_map(|k| find_keyword(body, k, 0)).min().unwrap_or(body.len());
        let (at, end) = select_list(&body[..branch_end])?;
        for column in split_top_level(&body[at..end], b',') {
            let column = column.trim();
            if is_star(column) {
                return None;
            }
            let name = named(column).1?;
            // One name twice is ambiguous.
            if out.iter().any(|(a, n)| *a == alias && *n == name) {
                return None;
            }
            out.push((alias.clone(), name));
        }
    }
    (!out.is_empty()).then_some(out)
}

#[cfg(test)]
mod tests {
    use super::as_a_table;

    #[test]
    fn rows_that_change_after_the_where_are_read_as_a_table() {
        let r = |s: &str| as_a_table(s);
        assert_eq!(
            r("SELECT s.v*10 FROM s WHERE s.id = t.id UNION SELECT 10").as_deref(),
            Some("SELECT __in.\"__c1\" FROM (SELECT s.v*10 AS \"__c1\" FROM s WHERE s.id = t.id UNION SELECT 10) __in")
        );
        assert_eq!(
            r("SELECT DISTINCT s.v, max(x) FROM s GROUP BY s.v ORDER BY v LIMIT 1").as_deref(),
            Some("SELECT __in.\"v\", __in.\"max\" FROM (SELECT DISTINCT s.v AS \"v\", max(x) AS \"max\" FROM s GROUP BY s.v ORDER BY v LIMIT 1) __in")
        );
        assert_eq!(
            r("SELECT * FROM (SELECT s.v*10 AS x FROM s WHERE s.id = t.id) a").as_deref(),
            Some("SELECT __in.\"x\" FROM (SELECT a.\"x\" AS \"x\" FROM (SELECT s.v*10 AS x FROM s WHERE s.id = t.id) a) __in")
        );
        assert_eq!(r("SELECT t.id * 10").as_deref(), Some("SELECT __in.\"__c1\" FROM (SELECT t.id * 10 AS \"__c1\") __in"));
        // A condition can stand in its own WHERE, or its columns are not known.
        assert_eq!(r("SELECT s.v FROM s WHERE s.id = t.id"), None);
        assert_eq!(r("SELECT * FROM s WHERE s.id = t.id"), None);
        assert_eq!(r("SELECT f(s.v * 2) FROM s"), None);
    }
}
