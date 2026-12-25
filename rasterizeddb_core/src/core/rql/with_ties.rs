//! `FETCH FIRST n ROWS WITH TIES` where the query is no plain list of columns
//! (`more_syntax::with_ties` reads those in one pass): `SELECT *`, `SELECT
//! a + 1`, `GROUP BY`, `DISTINCT`, a set operation. The rows it takes are
//! counted by their rank, and are its `LIMIT`:
//!
//! ```sql
//! SELECT * FROM t ORDER BY a FETCH FIRST 3 ROWS WITH TIES
//! -- is run as
//! SELECT * FROM t ORDER BY a LIMIT (SELECT count(*) FROM
//!     (SELECT rank() OVER (ORDER BY a) AS reach FROM t) AS __ties WHERE __ties.reach <= (3))
//! ```

use super::distinct_on::{has_word, norm};
use super::lexer_query::split_alias;
use super::whole_rows::{Kind, NONE, Text, after_quantifier, with_edits};

const SETS: &[&str] = &["UNION", "INTERSECT", "EXCEPT"];

/// Statements within statements, and a bound on the text they make.
const ROUNDS: usize = 8;

/// `sql` with each such clause as its `LIMIT`; `None` where it has none, or
/// none this reads. The refusal (42601) for one with no `ORDER BY`.
pub(crate) fn rewrite(sql: &str) -> Result<Option<String>, String> {
    if !has_word(sql, "TIES") {
        return Ok(None);
    }
    let mut text: Option<String> = None;
    for _ in 0..ROUNDS {
        let current = text.as_deref().unwrap_or(sql);
        let Some(t) = Text::new(current) else { break };
        let mut edit = None;
        for with in 1..t.t.len() {
            if t.is(with, "WITH") && t.is(with + 1, "TIES") && t.is_any(with - 1, &["ROW", "ROWS"]) {
                edit = as_limit(&t, with)?;
                if edit.is_some() {
                    break;
                }
            }
        }
        let Some(edit) = edit else { break };
        let next = with_edits(current, vec![edit]);
        text = Some(next);
    }
    Ok(text)
}

/// The edit for the clause whose `WITH` is at `with`.
fn as_limit(t: &Text<'_>, with: usize) -> Result<Option<(usize, usize, String)>, String> {
    let up = t.t[with].up;
    let (lo, hi) = if up == NONE { (0, t.t.len()) } else { (up + 1, t.t[up].mate) };
    // (`CREATE TABLE … AS SELECT`: after an `AS` it is a name to `find`.)
    let made = || t.is(lo, "CREATE").then(|| (lo + 1..with).find(|&i| t.t[i].up == up && t.is(i, "SELECT"))).flatten();
    let Some(select) = t.find(lo, with, &["SELECT"]).or_else(made) else { return Ok(None) };
    // (`(SELECT …) UNION SELECT …`: the first is in parentheses.)
    if select > lo && (t.is_any(select - 1, SETS) || t.is_any(select - 1, &["ALL", "DISTINCT"])) {
        return Ok(None);
    }
    let Some(fetch) = t.find(select, with, &["FETCH"]).filter(|&at| t.is_any(at + 1, &["FIRST", "NEXT"])) else { return Ok(None) };
    let most = if fetch + 2 == with - 1 { "1" } else { t.span(fetch + 2, with - 1) };
    let Some(order) = t.find(select, fetch, &["ORDER"]) else {
        return Err("WITH TIES cannot be specified without ORDER BY clause".to_string());
    };
    // Its locks are taken with it (`pgwire::view_locks`).
    if t.find(with + 2, hi, &["FOR"]).is_some() {
        return Ok(None);
    }
    let offset = t.find(order, fetch, &["OFFSET"]);
    let skipped = offset.or_else(|| t.find(with + 2, hi, &["OFFSET"])).map(|at| {
        let mut end = at + 1;
        while end < hi && end != fetch && !t.is_any(end, &["ROW", "ROWS"]) && t.text(end) != ";" {
            end = t.next(end);
        }
        t.span(at + 1, end)
    });
    let Some(ranks) = ranks(t, select, order, offset.unwrap_or(fetch)) else { return Ok(None) };
    let limit = match skipped {
        Some(o) => format!(
            "LIMIT (SELECT CASE WHEN ({most}) > 0 THEN greatest(count(*) - ({o}), 0) ELSE 0 END FROM ({ranks}) AS __ties WHERE __ties.reach <= ({most}) + ({o}))"
        ),
        None => format!("LIMIT (SELECT count(*) FROM ({ranks}) AS __ties WHERE __ties.reach <= ({most}))"),
    };
    Ok(Some((t.t[fetch].start, t.t[with + 1].end, limit)))
}

/// The query of each row's rank, as `reach`, by the keys in `order..end` of
/// the query at `select`. `None` for a query that is not read, or that
/// `more_syntax` reads.
fn ranks(t: &Text<'_>, select: usize, order: usize, end: usize) -> Option<String> {
    let set = t.find(select, order, SETS).is_some();
    let distinct = t.is(select + 1, "DISTINCT");
    if distinct && t.is(select + 2, "ON") {
        return None;
    }
    let from = after_quantifier(t, select + 1);
    let to = t.find(from, order, super::whole_rows::CLAUSES).unwrap_or(order);
    let group = t.find(to, order, &["GROUP"]);
    let items = t.split(from, to);
    let named = |&(l, h): &(usize, usize)| {
        h > l
            && matches!(t.kind(h - 1), Some(Kind::Word | Kind::Quoted))
            && (h == l + 1 || t.is(h - 2, "AS") || t.kind(h - 2) == Some(Kind::Dot))
    };
    if !set && !distinct && group.is_none() && t.is(to, "FROM") && items.iter().all(named) {
        return None;
    }
    let star = items.iter().any(|&(_, h)| h > from && t.kind(h - 1) == Some(Kind::Star));
    // Each item's expression and its name.
    let items: Vec<(&str, Option<String>)> = items
        .iter()
        .map(|&(l, h)| {
            let item = t.span(l, h);
            (split_alias(item).0, super::cte::item_label(item))
        })
        .collect();
    // A key's item, where it names one: by its place, or by its name.
    let keys: Vec<(&str, &str, Option<usize>)> = t
        .split(order + 2, end)
        .into_iter()
        .map(|(l, h)| {
            let mut stop = l;
            while stop < h && !t.is_any(stop, &["ASC", "DESC", "NULLS", "USING"]) {
                stop = t.next(stop);
            }
            let key = t.span(l, stop);
            let item = match key.parse::<usize>() {
                Ok(place) => Some(place.wrapping_sub(1)),
                Err(_) if stop == l + 1 => {
                    let name = t.name(l)?;
                    let of = |label: &str| {
                        label.strip_prefix('"').and_then(|l| l.strip_suffix('"')).map_or_else(|| label.to_ascii_lowercase(), |l| l.replace("\"\"", "\""))
                    };
                    items.iter().position(|(_, label)| label.as_deref().is_some_and(|l| of(l) == name || l == name))
                }
                Err(_) => None,
            };
            Some((key, t.span(stop, h), item.or_else(|| items.iter().position(|(item, _)| norm(item) == norm(key)))))
        })
        .collect::<Option<Vec<_>>>()?;
    let by_place = |key: &str| key.bytes().all(|b| b.is_ascii_digit());
    let tail = |rest: &str| if rest.is_empty() { String::new() } else { format!(" {rest}") };
    let windows = (from..to).any(|i| t.is(i, "OVER"));
    let numbered_groups = group.is_some_and(|at| t.split(at + 2, order).iter().any(|&(l, h)| h == l + 1 && by_place(t.text(l))));
    if set || distinct || windows || group.is_some() && !star && keys.iter().all(|(.., item)| item.is_some()) {
        // Over the rows it answers, which a key names by an item.
        let query = t.span(select, order);
        let place = |item: Option<usize>| item.filter(|&at| at < items.len()).map(|at| format!("__c{at}"));
        let mut by = Vec::new();
        for (key, rest, item) in &keys {
            let of = if !star {
                place(*item)?
            } else if by_place(key) || !key.bytes().all(crate::core::sql_scan::is_identifier_byte) {
                return None;
            } else {
                key.to_string()
            };
            by.push(format!("{of}{}", tail(rest)));
        }
        let columns: Vec<String> = (0..items.len()).map(|at| format!("__c{at}")).collect();
        let columns = if star { String::new() } else { format!("({})", columns.join(", ")) };
        return Some(format!("SELECT rank() OVER (ORDER BY {}) AS reach FROM ({query}) AS __query{columns}", by.join(", ")));
    }
    if numbered_groups {
        return None;
    }
    // Over the rows it reads. An item's place is not told behind a `*`.
    let mut by = Vec::new();
    for (key, rest, item) in &keys {
        let of = match item {
            Some(_) if by_place(key) && star => return None,
            Some(at) => format!("({})", items.get(*at)?.0),
            None => key.to_string(),
        };
        by.push(format!("{of}{}", tail(rest)));
    }
    Some(format!("SELECT rank() OVER (ORDER BY {}) AS reach {}", by.join(", "), t.span(to, order)))
}

#[cfg(test)]
mod tests {
    use super::rewrite;

    #[test]
    fn the_rows_taken_are_counted_by_rank() {
        let limit = |sql: &str| {
            let text = rewrite(sql).unwrap()?;
            Some(text[text.find("LIMIT").unwrap()..].split_whitespace().collect::<Vec<_>>().join(" "))
        };
        for (sql, expected) in [
            (
                "SELECT * FROM t WHERE b > 1 ORDER BY a DESC FETCH FIRST 3 ROWS WITH TIES",
                "LIMIT (SELECT count(*) FROM (SELECT rank() OVER (ORDER BY a DESC) AS reach FROM t WHERE b > 1) AS __ties WHERE __ties.reach <= (3))",
            ),
            (
                "CREATE TABLE u AS SELECT * FROM t ORDER BY a FETCH FIRST 3 ROWS WITH TIES",
                "LIMIT (SELECT count(*) FROM (SELECT rank() OVER (ORDER BY a) AS reach FROM t) AS __ties WHERE __ties.reach <= (3))",
            ),
            (
                "SELECT a + 1 AS n, b + 1 FROM t ORDER BY n FETCH FIRST ROW WITH TIES",
                "LIMIT (SELECT count(*) FROM (SELECT rank() OVER (ORDER BY (a + 1)) AS reach FROM t) AS __ties WHERE __ties.reach <= (1))",
            ),
            (
                "SELECT a + 1 FROM t ORDER BY 1 FETCH FIRST ROW WITH TIES",
                "LIMIT (SELECT count(*) FROM (SELECT rank() OVER (ORDER BY (a + 1)) AS reach FROM t) AS __ties WHERE __ties.reach <= (1))",
            ),
            (
                "SELECT DISTINCT a FROM t ORDER BY 1 FETCH NEXT 2 ROWS WITH TIES",
                "LIMIT (SELECT count(*) FROM (SELECT rank() OVER (ORDER BY __c0) AS reach FROM (SELECT DISTINCT a FROM t) AS __query(__c0)) AS __ties WHERE __ties.reach <= (2))",
            ),
            (
                "SELECT a, count(*) FROM t GROUP BY a ORDER BY max(b) OFFSET 1 ROWS FETCH NEXT 2 ROWS WITH TIES",
                "LIMIT (SELECT CASE WHEN (2) > 0 THEN greatest(count(*) - (1), 0) ELSE 0 END FROM (SELECT rank() OVER (ORDER BY max(b)) AS reach FROM t GROUP BY a) AS __ties WHERE __ties.reach <= (2) + (1))",
            ),
        ] {
            assert_eq!(limit(sql).as_deref(), Some(expected), "{sql}");
        }
        for sql in [
            // `more_syntax` reads the first two, whose items all have a name.
            "SELECT a, t.b FROM t ORDER BY a FETCH FIRST 3 ROWS WITH TIES",
            "SELECT a + 1 AS n FROM t ORDER BY n FETCH FIRST ROW WITH TIES",
            "SELECT * FROM t ORDER BY 1 FETCH FIRST 3 ROWS WITH TIES",
            "SELECT * FROM t ORDER BY a FETCH FIRST 3 ROWS WITH TIES FOR UPDATE",
            "SELECT * FROM t ORDER BY a FETCH FIRST 3 ROWS ONLY",
        ] {
            assert_eq!(rewrite(sql).unwrap(), None, "{sql}");
        }
        assert!(rewrite("SELECT * FROM t FETCH FIRST 3 ROWS WITH TIES").is_err());
    }
}
