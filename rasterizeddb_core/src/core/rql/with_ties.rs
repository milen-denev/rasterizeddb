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
//!
//! With `DISTINCT ON` the rows ranked are the distinct keys. Where the sort
//! reads them all no two rows tie, and the clause is `ONLY`.

use super::distinct_on::{has_word, norm};
use super::lexer_query::split_alias;
use super::whole_rows::{Kind, NONE, Text, after_quantifier, with_edits};

const SETS: &[&str] = &["UNION", "INTERSECT", "EXCEPT"];

/// A table has no more columns.
const MOST_PLACES: usize = 1600;

/// Statements within statements, and a bound on the text they make.
const ROUNDS: usize = 8;

/// Whether `sql` may have such a clause.
pub(crate) fn asked(sql: &str) -> bool {
    crate::core::sql_scan::contains_ignore_ascii_case(sql, b"ties") && has_word(sql, "TIES")
}

/// `sql` with each such clause as its `LIMIT`; `None` where it has none, or
/// none this reads. The refusal (42601) for one with no `ORDER BY`.
pub(crate) fn rewrite(sql: &str) -> Result<Option<String>, String> {
    if !asked(sql) {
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
    let mut ranked = None;
    if t.is(select + 1, "DISTINCT") && t.is(select + 2, "ON") && t.paren(select + 3) {
        match over_distinct_on(t, select, order, offset.unwrap_or(fetch)) {
            None => return Ok(None),
            Some(None) => return Ok(Some((t.t[with].start, t.t[with + 1].end, "ONLY".to_string()))),
            Some(text) => ranked = text,
        }
    }
    let skipped = offset.or_else(|| t.find(with + 2, hi, &["OFFSET"])).map(|at| {
        let mut end = at + 1;
        while end < hi && end != fetch && !t.is_any(end, &["ROW", "ROWS"]) && t.text(end) != ";" {
            end = t.next(end);
        }
        t.span(at + 1, end)
    });
    let Some(ranks) = ranked.or_else(|| ranks(t, select, order, offset.unwrap_or(fetch))) else { return Ok(None) };
    let limit = match skipped {
        Some(o) => format!(
            "LIMIT (SELECT CASE WHEN ({most}) > 0 THEN greatest(count(*) - ({o}), 0) ELSE 0 END FROM ({ranks}) AS __ties WHERE __ties.reach <= ({most}) + ({o}))"
        ),
        None => format!("LIMIT (SELECT count(*) FROM ({ranks}) AS __ties WHERE __ties.reach <= ({most}))"),
    };
    Ok(Some((t.t[fetch].start, t.t[with + 1].end, limit)))
}

/// A select item without the name it is given, `AS` or not.
fn expression(item: &str) -> &str {
    let written = split_alias(item).0.trim();
    match super::cte::implicit_alias(written) {
        Some(alias) if split_alias(item).1.is_none() => written.strip_suffix(alias).unwrap_or(written).trim_end(),
        _ => written,
    }
}

/// Where the sort key at `l..h` ends and its `DESC`, `NULLS LAST` begins.
fn key_end(t: &Text<'_>, l: usize, h: usize) -> usize {
    let mut stop = l;
    while stop < h && !t.is_any(stop, &["ASC", "DESC", "NULLS", "USING"]) {
        stop = t.next(stop);
    }
    stop
}

/// The ranks of the rows of a `SELECT DISTINCT ON (…)`: of its distinct keys,
/// by the sort. `Some(None)` where the sort reads every key, so that no two
/// rows are equal in it.
fn over_distinct_on(t: &Text<'_>, select: usize, order: usize, end: usize) -> Option<Option<String>> {
    let close = t.t[select + 3].mate;
    let to = t.find(close + 1, order, super::whole_rows::CLAUSES).unwrap_or(order);
    let by_place = |key: &str| key.bytes().all(|b| b.is_ascii_digit());
    let numbered = t.find(to, order, &["GROUP"]).is_some_and(|at| t.split(at + 2, order).iter().any(|&(l, _)| by_place(t.text(l))));
    if numbered || t.find(select, order, SETS).is_some() {
        return None;
    }
    let items: Vec<(&str, Option<String>, bool)> = t
        .split(close + 1, to)
        .into_iter()
        .map(|(l, h)| {
            let item = t.span(l, h);
            (expression(item), super::cte::item_label(item), h > l && t.kind(h - 1) == Some(Kind::Star))
        })
        .collect();
    let of = |label: &str| {
        label.strip_prefix('"').and_then(|l| l.strip_suffix('"')).map_or_else(|| label.to_ascii_lowercase(), |l| l.replace("\"\"", "\""))
    };
    // The expression a key is: the item it names by place or by name.
    let read = |l: usize, h: usize| -> Option<String> {
        let key = t.span(l, h);
        if by_place(key) {
            let place = key.parse::<usize>().ok()?.checked_sub(1)?;
            let before = items.get(..=place)?;
            return (!before.iter().any(|(.., star)| *star)).then(|| before[place].0.to_string());
        }
        let named = (h == l + 1).then(|| t.name(l)).flatten().and_then(|name| items.iter().find(|(_, label, star)| !star && label.as_deref().is_some_and(|l| of(l) == name)));
        Some(named.map_or(key, |(item, ..)| *item).to_string())
    };
    let on: Vec<String> = t.split(select + 4, close).into_iter().map(|(l, h)| read(l, h)).collect::<Option<_>>()?;
    let sorted: Vec<(String, &str)> = t
        .split(order + 2, end)
        .into_iter()
        .map(|(l, h)| {
            let stop = key_end(t, l, h);
            Some((read(l, stop)?, t.span(stop, h)))
        })
        .collect::<Option<_>>()?;
    let same = |a: &str, b: &str| super::grouping_sets::same_key(a, b);
    if on.iter().all(|key| sorted.iter().any(|(by, _)| same(key, by))) {
        return Some(None);
    }
    let by: Vec<String> = sorted
        .iter()
        .map(|(key, rest)| Some(format!("__k{} {rest}", on.iter().position(|k| same(k, key))?).trim_end().to_string()))
        .collect::<Option<_>>()?;
    let keys: Vec<String> = on.iter().enumerate().map(|(n, key)| format!("({key}) AS __k{n}")).collect();
    let (by, keys) = (by.join(", "), keys.join(", "));
    Some(Some(format!("SELECT rank() OVER (ORDER BY {by}) AS reach FROM (SELECT DISTINCT {keys} {}) AS __query", t.span(to, order))))
}

/// The query of each row's rank, as `reach`, by the keys in `order..end` of
/// the query at `select`. `None` for a query that is not read, or that
/// `more_syntax` reads.
fn ranks(t: &Text<'_>, select: usize, order: usize, end: usize) -> Option<String> {
    let set = t.find(select, order, SETS).is_some();
    let distinct = t.is(select + 1, "DISTINCT");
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
            (expression(item), super::cte::item_label(item))
        })
        .collect();
    // A key's item, where it names one: by its place, or by its name.
    let keys: Vec<(&str, &str, Option<usize>)> = t
        .split(order + 2, end)
        .into_iter()
        .map(|(l, h)| {
            let stop = key_end(t, l, h);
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
    // (A `*` over a join may give two columns of one name.)
    let one_relation = t.is(to, "FROM") && t.find(to, order, &["JOIN"]).is_none() && {
        let end = t.find(to + 1, order, super::whole_rows::CLAUSES).unwrap_or(order);
        t.split(to + 1, end).len() == 1
    };
    let last_place = keys.iter().filter(|(key, ..)| by_place(key)).filter_map(|(key, ..)| key.parse::<usize>().ok()).max();
    let numbered_groups = group.is_some_and(|at| t.split(at + 2, order).iter().any(|&(l, h)| h == l + 1 && by_place(t.text(l))));
    if set || distinct || windows || group.is_some() && !star && keys.iter().all(|(.., item)| item.is_some()) {
        // Over the rows it answers, which a key names by an item.
        let query = t.span(select, order);
        if let Some(most) = last_place.filter(|&most| star && one_relation && !set && (1..=MOST_PLACES).contains(&most)) {
            if !keys.iter().all(|(key, ..)| by_place(key) && *key != "0") {
                return None;
            }
            let by: Vec<String> = keys.iter().map(|(key, rest, _)| format!("__p{key}{}", tail(rest))).collect();
            let names: Vec<String> = (1..=most).map(|n| format!("__p{n}")).collect();
            return Some(format!(
                "SELECT rank() OVER (ORDER BY {}) AS reach FROM ({query}) AS __query({})",
                by.join(", "),
                names.join(", ")
            ));
        }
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
    // A place behind a `*` is a column of the rows it answers, told by a name
    // given to it there; the other keys are read beside them.
    if let Some(most) = last_place.filter(|_| star) {
        if !one_relation || group.is_some() || !(1..=MOST_PLACES).contains(&most) || keys.iter().any(|(key, ..)| *key == "0") {
            return None;
        }
        let (mut by, mut own) = (Vec::new(), Vec::new());
        for (key, rest, item) in &keys {
            if by_place(key) {
                by.push(format!("__p{}{}", key.parse::<usize>().ok()?, tail(rest)));
            } else {
                by.push(format!("__o{}{}", own.len(), tail(rest)));
                own.push(format!("({})", item.map_or(Some(*key), |at| items.get(at).map(|(item, _)| *item))?));
            }
        }
        let names: Vec<String> = (0..own.len()).map(|n| format!("__o{n}")).chain((1..=most).map(|n| format!("__p{n}"))).collect();
        own.push(t.span(from, to).to_string());
        return Some(format!(
            "SELECT rank() OVER (ORDER BY {}) AS reach FROM (SELECT {} {}) AS __query({})",
            by.join(", "),
            own.join(", "),
            t.span(to, order),
            names.join(", ")
        ));
    }
    // Over the rows it reads.
    let mut by = Vec::new();
    for (key, rest, item) in &keys {
        let of = match item {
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
                "SELECT * FROM t ORDER BY 2 DESC, a % 3 FETCH FIRST 3 ROWS WITH TIES",
                "LIMIT (SELECT count(*) FROM (SELECT rank() OVER (ORDER BY __p2 DESC, __o0) AS reach FROM (SELECT (a % 3), * FROM t) AS __query(__o0, __p1, __p2)) AS __ties WHERE __ties.reach <= (3))",
            ),
            (
                "SELECT DISTINCT * FROM t ORDER BY 1 FETCH FIRST 3 ROWS WITH TIES",
                "LIMIT (SELECT count(*) FROM (SELECT rank() OVER (ORDER BY __p1) AS reach FROM (SELECT DISTINCT * FROM t) AS __query(__p1)) AS __ties WHERE __ties.reach <= (3))",
            ),
            (
                "SELECT DISTINCT ON (a, b) a, c FROM t ORDER BY 1 DESC FETCH FIRST 3 ROWS WITH TIES",
                "LIMIT (SELECT count(*) FROM (SELECT rank() OVER (ORDER BY __k0 DESC) AS reach FROM (SELECT DISTINCT (a) AS __k0, (b) AS __k1 FROM t) AS __query) AS __ties WHERE __ties.reach <= (3))",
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
            "SELECT * FROM t, u ORDER BY 1 FETCH FIRST 3 ROWS WITH TIES",
            "SELECT * FROM t ORDER BY a FETCH FIRST 3 ROWS WITH TIES FOR UPDATE",
            "SELECT * FROM t ORDER BY a FETCH FIRST 3 ROWS ONLY",
        ] {
            assert_eq!(rewrite(sql).unwrap(), None, "{sql}");
        }
        assert_eq!(
            rewrite("SELECT DISTINCT ON (a) t.a, b FROM t ORDER BY 1, b FETCH FIRST 3 ROWS WITH TIES").unwrap().as_deref(),
            Some("SELECT DISTINCT ON (a) t.a, b FROM t ORDER BY 1, b FETCH FIRST 3 ROWS ONLY")
        );
        assert!(rewrite("SELECT * FROM t FETCH FIRST 3 ROWS WITH TIES").is_err());
    }
}
