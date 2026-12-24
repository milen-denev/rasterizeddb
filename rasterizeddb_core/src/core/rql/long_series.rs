//! A `generate_series` of many rows whose statement needs them one after
//! another. A computed `FROM` item is made whole in a table of the statement's
//! own (`cte::materialize_derived`), in memory. With a `LIMIT` alone it is made
//! as far as that reads ([`most_rows`]), and under aggregates that can be put
//! together from the parts' own ([`parts`]) a part at a time.

use rclite::Arc;

use crate::core::database::Database;
use crate::core::db_type::DbType;
use crate::core::rql::join::find_keyword;
use crate::core::rql::table_functions::Item;

/// The rows of a series in memory at once, where it is read in parts. One of
/// no more rows is made whole.
const PART_ROWS: u64 = 500_000;

/// How many [`SmallParts`] there are.
#[cfg(test)]
static SMALL: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);

/// While one lives, a part is of a few rows, so that a test needs few rows to
/// have several. (Of every statement in the process: what it answers is the
/// same.)
#[cfg(test)]
pub(crate) struct SmallParts;

#[cfg(test)]
impl SmallParts {
    pub(crate) fn new() -> Self {
        SMALL.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        SmallParts
    }
}

#[cfg(test)]
impl Drop for SmallParts {
    fn drop(&mut self) {
        SMALL.fetch_sub(1, std::sync::atomic::Ordering::SeqCst);
    }
}

pub(super) fn part_rows() -> u64 {
    #[cfg(test)]
    if SMALL.load(std::sync::atomic::Ordering::SeqCst) > 0 {
        return 7;
    }
    PART_ROWS
}

/// `sql`'s select list and what follows `item`, when the statement is a
/// `SELECT` over that item alone.
fn alone<'a>(sql: &'a str, item: &Item) -> Option<(&'a str, &'a str)> {
    let sql = sql.trim_end().trim_end_matches(';').trim_end();
    let from = find_keyword(sql, "FROM", 0)?;
    let lead = sql.len() - sql.trim_start().len();
    if !crate::core::sql_scan::starts_with_keyword(&sql[lead..], "SELECT") || !sql.get(from + 4..item.start)?.trim().is_empty() {
        return None;
    }
    Some((sql[lead + 6..from].trim(), sql.get(item.end..)?.trim()))
}

/// Whether `word` stands anywhere in `text`, within brackets too.
fn has_word(text: &str, word: &str) -> bool {
    crate::core::rql::whole_rows::Text::new(text).is_none_or(|t| (0..t.t.len()).any(|i| t.is(i, word)))
}

/// The most rows of `item` that `sql` reads: its `LIMIT` and `OFFSET`, where
/// nothing between the item and them drops, adds, sorts or folds a row.
pub(super) fn most_rows(sql: &str, item: &Item) -> Option<u64> {
    let (list, tail) = alone(sql, item)?;
    let words: Vec<&str> = tail.split_ascii_whitespace().collect();
    let number = |text: &str| text.bytes().all(|b| b.is_ascii_digit()).then(|| text.parse::<u64>().ok()).flatten();
    let is = |a: &str, b: &str| a.eq_ignore_ascii_case(b);
    let most = match words[..] {
        [limit, n] if is(limit, "LIMIT") => number(n)?,
        [limit, n, offset, m] if is(limit, "LIMIT") && is(offset, "OFFSET") => number(n)?.checked_add(number(m)?)?,
        [offset, m, limit, n] if is(limit, "LIMIT") && is(offset, "OFFSET") => number(n)?.checked_add(number(m)?)?,
        _ => return None,
    };
    let list = crate::core::rql::whole_rows::Text::new(list)?;
    for i in 0..list.t.len() {
        if ["SELECT", "DISTINCT", "OVER"].iter().any(|word| list.is(i, word)) {
            return None;
        }
        // An aggregate, or a function that gives more rows or none.
        let called = list.name(i).is_some() && list.paren(i + 1);
        if called && !crate::core::rql::lateral::is_immutable_function(list.text(i)) {
            return None;
        }
    }
    Some(most)
}

/// How aggregates over a series are asked of its parts and put together.
pub(super) struct Parts {
    /// The columns of the relation the parts' own aggregates are kept in.
    pub(super) definitions: String,
    /// The query of one part, and where the item stands in it.
    pub(super) query: String,
    pub(super) item: std::ops::Range<usize>,
    /// The select list over that relation.
    pub(super) whole: String,
}

/// `SELECT count(*), sum(g) … FROM generate_series(…) g [WHERE …]`: `None`
/// for a statement with anything more, or an aggregate whose parts do not
/// give the very answer (a float's sum depends on the order).
pub(super) async fn parts(sql: &str, item: &Item, database: &Arc<Database>) -> Option<Parts> {
    let (list, tail) = alone(sql, item)?;
    if !tail.is_empty() && !crate::core::sql_scan::starts_with_keyword(tail, "WHERE") {
        return None;
    }
    const MORE: [&str; 13] =
        ["SELECT", "DISTINCT", "OVER", "FILTER", "WITHIN", "ORDER", "GROUP", "HAVING", "WINDOW", "LIMIT", "OFFSET", "FETCH", "FOR"];
    const SETS: [&str; 3] = ["UNION", "INTERSECT", "EXCEPT"];
    if MORE.iter().chain(&SETS).any(|word| has_word(list, word) || has_word(tail, word)) {
        return None;
    }
    let mut calls = Vec::new();
    for entry in crate::core::sql_scan::split_top_level(list, b',') {
        let (expr, alias) = crate::core::rql::lexer_query::split_alias(entry.trim());
        let expr = expr.trim();
        if crate::core::rql::lexer_query::find_aggregate_calls(expr)[..] != [(0, expr.len())] {
            return None;
        }
        let open = expr.find('(')?;
        let name = expr[..open].trim().to_ascii_lowercase();
        let argument = expr[open + 1..].strip_suffix(')')?.trim().to_string();
        let label = alias.unwrap_or_else(|| crate::core::rql::distinct_on::figure_name(expr));
        calls.push((name, argument, crate::core::rql::ctas::quote_ident(&label)));
    }
    // What each argument is, as the statement's own description has it.
    let typed: Vec<&str> = calls.iter().map(|(_, a, _)| if a == "*" { "1" } else { a.as_str() }).collect();
    let typed = format!("SELECT {} FROM {}", typed.join(", "), sql.get(item.start..item.end)?);
    let types = match crate::pgwire::describe_query(database, &typed).await {
        Ok(Some((columns, _))) if columns.len() == calls.len() => columns,
        _ => return None,
    };
    let (mut definitions, mut asked, mut whole) = (Vec::new(), Vec::new(), Vec::new());
    for ((name, argument, label), (_, ty)) in calls.iter().zip(&types) {
        let mut keep = |ask: String, sql_type: &str| {
            let column = format!("p{}", definitions.len() + 1);
            definitions.push(format!("{column} {sql_type}"));
            asked.push(ask);
            column
        };
        let integer = matches!(ty, DbType::I16 | DbType::I32 | DbType::I64);
        // A `numeric` is added up exactly, in any order, with its own scale.
        let numeric = *ty == DbType::DECIMAL;
        // PostgreSQL sums `bigint` as a `numeric`, and the others as `bigint`.
        let sum = match ty {
            DbType::DECIMAL => "NUMERIC",
            DbType::I64 => "NUMERIC(38,0)",
            _ => "BIGINT",
        };
        let expr = match name.as_str() {
            "count" => format!("sum({})::bigint", keep(format!("count({argument})"), "BIGINT")),
            "sum" if integer || numeric => {
                let column = keep(format!("sum({argument})"), sum);
                if numeric || *ty == DbType::I64 { format!("sum({column})") } else { format!("sum({column})::bigint") }
            }
            "avg" if integer || numeric => {
                let column = keep(format!("sum({argument})"), sum);
                let count = keep(format!("count({argument})"), "BIGINT");
                format!("sum({column})::numeric / nullif(sum({count}), 0)")
            }
            "min" | "max" if integer || numeric || matches!(ty, DbType::DATE | DbType::TIMESTAMP | DbType::DATETIME) => {
                let column = keep(format!("{name}({argument})"), &crate::core::rql::table_functions::sql_type(ty, None, false));
                format!("{name}({column})")
            }
            _ => return None,
        };
        whole.push(format!("{expr} AS {label}"));
    }
    let head = format!("SELECT {} FROM ", asked.join(", "));
    let start = head.len();
    let query = format!("{head}{} {tail}", &sql[item.start..item.end]);
    let end = start + (item.end - item.start);
    Some(Parts { definitions: definitions.join(", "), query, item: start..end, whole: format!("SELECT {}", whole.join(", ")) })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::core::rql::table_functions::next_item;

    /// Breaks when a `numeric` or `timestamp` series is made whole under
    /// aggregates its parts can answer, or a float's sum is put together.
    #[tokio::test]
    async fn aggregates_that_do_not_depend_on_the_order_are_asked_of_parts() {
        let db = crate::replication::test_support::in_memory_database().await;
        let numeric = "generate_series(1.10, 30.7, 0.5) g";
        let times = "generate_series(timestamp '2026-01-01', timestamp '2026-03-01', interval '1 hour') g";
        for (list, series, in_parts) in [
            ("count(*), sum(g), avg(g), min(g), max(g)", numeric, true),
            ("sum(g * 2) AS s, avg(g / 3) AS a", numeric, true),
            ("count(*), min(g), max(g)", times, true),
            ("sum(g::float8)", numeric, false),
            ("avg(g::float8)", numeric, false),
        ] {
            let sql = format!("SELECT {list} FROM {series}");
            assert_eq!(parts(&sql, &next_item(&sql).unwrap(), &db).await.is_some(), in_parts, "{sql}");
        }
    }

    /// Breaks when a statement that needs a row past its `LIMIT` is given
    /// fewer.
    #[test]
    fn a_limit_says_how_many_rows_are_read() {
        let most = |sql: &str| most_rows(sql, &next_item(sql).unwrap());
        assert_eq!(most("SELECT g FROM generate_series(1, 100) g LIMIT 3"), Some(3));
        assert_eq!(most("SELECT abs(g) + 1 FROM generate_series(1, 100) g LIMIT 3 OFFSET 4;"), Some(7));
        assert_eq!(most("SELECT * FROM generate_series(1, 100) g OFFSET 4 LIMIT 3"), Some(7));
        for sql in [
            "SELECT g FROM generate_series(1, 100) g",
            "SELECT g FROM generate_series(1, 100) g LIMIT ALL",
            "SELECT g FROM generate_series(1, 100) g WHERE g > 50 LIMIT 3",
            "SELECT g FROM generate_series(1, 100) g ORDER BY g DESC LIMIT 3",
            "SELECT DISTINCT g / 9 FROM generate_series(1, 100) g LIMIT 3",
            "SELECT count(*) FROM generate_series(1, 100) g LIMIT 3",
            "SELECT sum(g) OVER () FROM generate_series(1, 100) g LIMIT 3",
            "SELECT unnest(ARRAY[]::int[]) FROM generate_series(1, 100) g LIMIT 3",
            "SELECT g FROM generate_series(1, 100) g, t LIMIT 3",
            "SELECT g FROM t, generate_series(1, 100) g LIMIT 3",
            "INSERT INTO t SELECT g FROM generate_series(1, 100) g LIMIT 3",
        ] {
            assert_eq!(most(sql), None, "{sql}");
        }
    }
}
