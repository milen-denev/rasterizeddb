//! Correlated scalar subqueries — `(SELECT max(v) FROM u WHERE u.k = t.k)`
//! in a select list, a `WHERE`, or an `UPDATE`'s `SET` — rewritten into the
//! `LATERAL` join they are equivalent to.
//!
//! Both were refused (0A000, "write it as a join"): a value per outer row,
//! which nothing evaluated. `LATERAL` (`rql::lateral`) evaluates a subquery
//! once per distinct outer value and joins its rows back, so
//!
//! ```sql
//! SELECT id, (SELECT max(v) FROM u WHERE u.k = t.k) FROM t
//! -- is run as
//! SELECT id, __cs0.__v AS max FROM t LEFT JOIN LATERAL (SELECT max(v) AS __v FROM u WHERE u.k = t.k) __cs0 ON true
//! ```
//!
//! `LEFT … ON true` keeps an outer row whose subquery has no rows, with NULL,
//! as a scalar subquery gives; an item named with [`ALIAS_PREFIX`] is checked
//! to give at most one row per outer value (`lateral::materialize`), the
//! "more than one row returned by a subquery used as an expression" (21000)
//! PostgreSQL raises.
//!
//! An `UPDATE` reads its new values out of such a SELECT, keyed by the
//! target's identifying key, and writes them back through `UPDATE … FROM`.
//!
//! In a grouped SELECT the join runs before the grouping. A subquery in the
//! `WHERE`, an aggregate's argument or a `FILTER` is a value per row, as
//! there. Anywhere else a group evaluates it once: it may read only the outer
//! columns the query is grouped by (42803 otherwise, as PostgreSQL), so its
//! value is added to the `GROUP BY` without changing any group, and a
//! `HAVING` term testing it alone moves into the `WHERE` (`group_by_values`).
//!
//! In a set operation each branch is rewritten on its own and read as a
//! derived table (`set_operation`); the whole's `ORDER BY` and `LIMIT` stay
//! outside the last branch.
//!
//! Refused rather than guessed (0A000): in a grouped SELECT,
//! a `GROUP BY` over expressions, the value inside a larger select-list
//! expression, in the `ORDER BY`, or compared with an aggregate in one
//! `HAVING` term (what a grouped join cannot take); a subquery returning
//! more than one column (42601, as PostgreSQL); and whatever `LATERAL`
//! refuses (references to two outer items, an outer alias named bare).

use crate::core::rql::join::find_keyword;

/// The alias prefix of the `LATERAL` items this writes, which
/// `lateral::materialize` checks to yield at most one row per outer value.
pub(crate) const ALIAS_PREFIX: &str = "__cs";

/// The column every rewritten subquery's one value is named.
const VALUE: &str = "__v";

/// `name` as an identifier: bare when it is one already, quoted otherwise.
fn ident(name: &str) -> String {
    let bare = name.chars().next().is_some_and(|c| c.is_ascii_lowercase() || c == '_')
        && name.chars().all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_');
    if bare { name.to_string() } else { format!("\"{}\"", name.replace('"', "\"\"")) }
}

/// The clauses that end a `FROM` list.
// A set operator ends a branch's FROM list too: without it the first
// branch's list ran to the next clause keyword, and a correlated subquery in
// a later branch's select list was masked as part of it, left in place and
// refused ("a correlated scalar subquery … is not supported", protocheck
// crazy: `SELECT … FROM t x INTERSECT SELECT y.id, (SELECT count(*) … y.id)
// FROM t y`).
const AFTER_FROM: &[&str] =
    &["WHERE", "GROUP", "HAVING", "WINDOW", "ORDER", "LIMIT", "OFFSET", "FETCH", "FOR", "UNION", "INTERSECT", "EXCEPT"];

pub(super) fn starts_with_word(text: &str, word: &str) -> bool {
    let t = text.trim_start();
    t.len() >= word.len()
        && t.as_bytes()[..word.len()].eq_ignore_ascii_case(word.as_bytes())
        && t.as_bytes().get(word.len()).is_none_or(|b| !(b.is_ascii_alphanumeric() || *b == b'_'))
}

/// Where the top-level `FROM` list of `sql` (a SELECT) ends.
fn from_list_end(sql: &str, from: usize) -> usize {
    AFTER_FROM
        .iter()
        .filter_map(|kw| find_keyword(sql, kw, from + 4))
        .min()
        .unwrap_or(sql.trim_end().len())
}

/// `sql`, a SELECT holding correlated scalar subqueries, as the `LATERAL`
/// joins they mean; `None` when it holds none (or is not a SELECT).
pub(crate) fn rewrite_select(sql: &str) -> Option<Result<String, String>> {
    // A set operation may open with a parenthesised branch.
    let set_operation =
        || sql.trim_start().starts_with('(') && ["UNION", "INTERSECT", "EXCEPT"].iter().any(|kw| find_keyword(sql, kw, 0).is_some());
    if !starts_with_word(sql, "SELECT") && !set_operation() {
        return None;
    }
    // What a correlated subquery is compared with, as a column of the FROM
    // list (`subquery_operands`).
    let operands = crate::core::rql::subquery_operands::rewrite(sql);
    let sql = operands.as_deref().unwrap_or(sql);
    // A function opening a subquery's FROM over a bare outer column, the
    // column qualified (`executor::qualify_outer_function_args`).
    let in_from = crate::core::rql::executor::subquery_select_list_functions(sql);
    let sql = in_from.as_deref().unwrap_or(sql);
    let qualified = crate::core::rql::executor::qualify_outer_function_args(sql).or(in_from.clone());
    let sql = qualified.as_deref().unwrap_or(sql);
    // A correlated `IN` subquery, as the `EXISTS` it means
    // (`executor::correlated_in_as_exists`): first, so its `NOT IN` form is
    // counted below like any other.
    // An EXISTS over a UNION, as its branches' EXISTS
    // (`executor::exists_over_set_operation`).
    let split = crate::core::rql::executor::exists_over_set_operation(sql);
    let sql = split.as_deref().unwrap_or(sql);
    let as_exists = crate::core::rql::executor::correlated_in_as_exists(sql).or_else(|| split.clone());
    let sql = as_exists.as_deref().unwrap_or(sql);
    let quantified = crate::core::rql::executor::correlated_quantified(sql);
    let sql = quantified.as_deref().unwrap_or(sql);
    // A subquery compared with one, joined as its value: then the two again.
    let joined = crate::core::rql::subquery_operands::joined_values(sql).map(|text| {
        let text = crate::core::rql::executor::correlated_in_as_exists(&text).unwrap_or(text);
        crate::core::rql::executor::correlated_quantified(&text).unwrap_or(text)
    });
    let sql = joined.as_deref().unwrap_or(sql);
    // An EXISTS the `IN` form cannot say, as the count it asks about: a
    // correlated scalar subquery, placed with the rest below.
    let counted = crate::core::rql::executor::exists_as_counts(sql);
    let changed = counted.is_some() || as_exists.is_some() || quantified.is_some() || qualified.is_some() || operands.is_some() || joined.is_some();
    let sql = counted.as_deref().unwrap_or(sql);
    if outside_from(sql).is_none() {
        return changed.then(|| Ok(sql.to_string()));
    }
    Some(rewrite_select_inner(sql))
}

/// The first correlated scalar subquery of `sql` outside its top-level
/// `FROM` list: one in the list is a derived table or a `LATERAL` item,
/// which have passes of their own. Found in a copy with the list blanked, so
/// its offsets are `sql`'s.
fn outside_from(sql: &str) -> Option<crate::core::rql::subquery::InSubquery> {
    let masked = match find_keyword(sql, "FROM", 0) {
        Some(from) => {
            let end = from_list_end(sql, from);
            let mut bytes = sql.as_bytes().to_vec();
            for b in &mut bytes[from + 4..end] {
                *b = b' ';
            }
            String::from_utf8(bytes).ok()?
        }
        None => sql.to_string(),
    };
    first_unbound(masked)
}

/// The first correlated scalar subquery of `sql` that reads `sql`'s own row:
/// one bound inside a query nested in it is that query's, rewritten when it
/// runs ([`bound_inside`]).
pub(crate) fn first_unbound_correlated(sql: &str) -> Option<crate::core::rql::subquery::InSubquery> {
    first_unbound(sql.to_string())
}

fn first_unbound(masked: String) -> Option<crate::core::rql::subquery::InSubquery> {
    let mut masked = masked;
    // A subquery correlated with a query nested inside this one is that
    // query's to rewrite, when it runs: `WHERE EXISTS (SELECT 1 FROM (SELECT
    // x.id, (SELECT min(v) FROM u WHERE u.k = x.id) FROM t1 x) e …)` reads
    // `x`, which only the EXISTS's derived table names. Joined to this
    // query instead it failed with "missing FROM-clause entry for table x"
    // (protocheck's nested query generator). Skipped by blanking its
    // `SELECT`, so the search goes on past it with offsets kept.
    for _ in 0..64 {
        let found = crate::core::rql::subquery::find_correlated_scalar_subquery(&masked)?;
        if !bound_inside(&masked, &found) {
            return Some(found);
        }
        let open = found.start;
        let after = &masked[open + 1..];
        let select_at = open + 1 + (after.len() - after.trim_start().len());
        let mut bytes = masked.into_bytes();
        for b in &mut bytes[select_at..select_at + "SELECT".len()] {
            *b = b' ';
        }
        masked = String::from_utf8(bytes).ok()?;
    }
    None
}

/// Whether a relation `sub` reads from outside itself is named by a query
/// enclosing it inside `sql` (a parenthesised `SELECT` around it) rather
/// than by `sql`'s own `FROM`: that query resolves the name, so the
/// reference is not to `sql`'s row.
fn bound_inside(sql: &str, sub: &crate::core::rql::subquery::InSubquery) -> bool {
    let wanted = crate::core::rql::subquery::outer_refs(&sub.inner_sql);
    if wanted.is_empty() {
        return false;
    }
    let bytes = sql.as_bytes();
    // The `(` of every group open at `sub.start`.
    let mut open: Vec<usize> = Vec::new();
    let mut i = 0;
    while i < sub.start {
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
    for at in open {
        let body = sql[at + 1..].trim_start();
        if !starts_with_word(body, "SELECT") {
            continue;
        }
        let body_at = sql.len() - body.len();
        let Some(close) = crate::core::sql_scan::matching_paren_at(bytes, at) else {
            continue;
        };
        if close <= body_at {
            continue;
        }
        let enclosing = crate::core::rql::subquery::outer_refs(&sql[body_at..close]);
        // A qualifier the candidate reads from outside that the enclosing
        // query does not: the enclosing query names it.
        if wanted.iter().any(|(q, _)| !enclosing.iter().any(|(e, _)| e.eq_ignore_ascii_case(q))) {
            return true;
        }
    }
    false
}

fn rewrite_select_inner(sql: &str) -> Result<String, String> {
    let refuse = |what: &str| {
        Err(format!(
            "a correlated scalar subquery in a SELECT with {what} is not supported yet; write it as a join"
        ))
    };
    if ["UNION", "INTERSECT", "EXCEPT"].iter().any(|kw| find_keyword(sql, kw, 0).is_some()) {
        return set_operation(sql);
    }
    if let Some(wrapped) = window_over_filtered(sql) {
        return Ok(wrapped);
    }
    let mut current = sql.trim().trim_end_matches(';').trim_end().to_string();
    // Every subquery replaced first, its join kept to append after: an
    // appended join's body is itself a correlated subquery the finder would
    // return next.
    let mut joins: Vec<String> = Vec::new();
    // Each subquery that a grouped query evaluates once per group, with the
    // outer columns it reads (see `group_by_values`).
    let mut per_group: Vec<(String, Vec<(String, String)>)> = Vec::new();
    // Whether one of them is part of a larger select-list expression.
    let mut in_select_expression = false;
    // Each subquery joined so far, by its text, where a second one with the
    // same text reads the same join (`same_answer`).
    let mut joined: Vec<(String, String)> = Vec::new();
    // Per-row aggregates over one `FROM … WHERE` (`merge_key`), each one
    // value of a single join: (key, alias, its index in `joins`, the
    // aggregates so far).
    let mut merged: Vec<(String, String, usize, Vec<String>)> = Vec::new();
    // The value column each subquery text was given.
    let mut values: Vec<(String, String)> = Vec::new();
    for n in 0..=32usize {
        let Some(sub) = outside_from(&current) else {
            break;
        };
        if n == 32 {
            return refuse("more than 32 correlated subqueries");
        }
        let Some(from) = find_keyword(&current, "FROM", 0) else {
            return refuse("no FROM");
        };
        // The columns a row query sets read one join, whatever it calls
        // (`sql_scan::row_assignments`).
        let row_value = crate::core::sql_scan::row_value_at(&sub.inner_sql);
        let text = row_value.as_ref().map_or_else(|| sub.inner_sql.trim().to_string(), |(_, row)| row.clone());
        let reused = (row_value.is_some() || same_answer(&text))
            .then(|| joined.iter().find(|(t, _)| *t == text).map(|(_, a)| a.clone()))
            .flatten();
        let reused_value = reused.as_ref().and_then(|_| values.iter().find(|(t, _)| *t == text).map(|(_, v)| v.clone()));
        let row_wise = per_row(&current, sub.start);
        let key = if reused.is_none() && row_wise { merge_key(&text) } else { None };
        // Another aggregate of a join already made: a value of that join,
        // or one over the same relation with more conditions, read through a
        // `CASE` (`narrower`).
        let mut narrowed: Option<String> = None;
        let into = key.as_ref().and_then(|(k, aggregate)| {
            merged.iter().position(|(m, ..)| m == k).or_else(|| {
                merged.iter().position(|(m, ..)| {
                    narrowed = narrower(m, k, aggregate);
                    narrowed.is_some()
                })
            })
        });
        let alias = match into {
            Some(at) => merged[at].1.clone(),
            None => reused.clone().unwrap_or_else(|| format!("{ALIAS_PREFIX}{n}")),
        };
        let value = match (into, &reused_value) {
            (Some(at), _) => format!("{VALUE}{}", merged[at].3.len() + 1),
            _ if row_value.is_some() => format!("__row_value{}", row_value.as_ref().map_or(1, |(column, _)| *column)),
            (None, Some(v)) => v.clone(),
            (None, None) => VALUE.to_string(),
        };
        values.push((text.clone(), value.clone()));
        let (body, label) = match &row_value {
            Some((_, row)) => (row_body(row).unwrap_or(row).to_string(), "?column?".to_string()),
            None => value_body(&sub.inner_sql)?,
        };
        // A whole select item with no alias of its own keeps the subquery's
        // name for its column, as PostgreSQL names it (`max`).
        let before = current[..sub.start].trim_end();
        // `end` is past the closing parenthesis.
        let after = current[sub.end..].trim_start();
        let whole_item = sub.start < from
            && (before.ends_with(',') || starts_with_word_end(before, "SELECT") || starts_with_word_end(before, "DISTINCT"))
            && (after.starts_with(',') || starts_with_word(after, "FROM"));
        let replacement = if whole_item {
            format!("{alias}.{value} AS \"{}\"", label.replace('"', "\"\""))
        } else {
            format!("{alias}.{value}")
        };
        if !row_wise {
            if !per_group.iter().any(|(a, _)| *a == alias) {
                per_group.push((alias.clone(), crate::core::rql::subquery::outer_refs(&sub.inner_sql)));
            }
            in_select_expression |= sub.start < from && !alone_in_item(before, after);
        }
        current = format!("{}{}{}", &current[..sub.start], replacement, &current[sub.end..]);
        match (into, key) {
            (Some(at), Some((_, aggregate))) => {
                let (rest, _, join, aggregates) = &mut merged[at];
                aggregates.push(format!("{} AS {value}", narrowed.take().unwrap_or(aggregate)));
                joins[*join] = format!("LEFT JOIN LATERAL (SELECT {} {rest}) {alias} ON true", aggregates.join(", "));
                joined.push((text, alias));
            }
            (None, key) if reused.is_none() => {
                if let Some((key, aggregate)) = key {
                    merged.push((key, alias.clone(), joins.len(), vec![format!("{aggregate} AS {VALUE}")]));
                }
                joins.push(format!("LEFT JOIN LATERAL ({body}) {alias} ON true"));
                joined.push((text, alias));
            }
            _ => {}
        }
    }
    if joins.is_empty() {
        return Ok(current);
    }
    let from = find_keyword(&current, "FROM", 0).ok_or_else(|| "no FROM".to_string())?;
    let end = from_list_end(&current, from);
    // A bare `*` is the columns of the list as it was written: over the join
    // it showed the subquery's value as one more column.
    let (current, end) = if crate::core::rql::lateral::has_bare_star(&current, from) {
        let Some((named, _)) = crate::core::rql::lateral::named_stars(&current, from, end) else {
            return refuse("SELECT * over this FROM list");
        };
        let end = end + named.len() - current.len();
        (named, end)
    } else {
        (current, end)
    };
    let (head, tail) = current.split_at(end);
    let joined = format!("{} {} {}", head.trim_end(), joins.join(" "), tail.trim_start()).trim_end().to_string();
    group_by_values(joined, &per_group, in_select_expression)
}

/// The query inside the whole of a row's query (`sql_scan::row_assignments`),
/// `SELECT … FROM (query) AS __row_values`, where it stands for that one: a
/// join with it is read twice as fast as with a query around it. `None` for
/// one whose reading a derived table changes or may change: an aggregate, a
/// set operation, a `DISTINCT`, a call that answers anew.
fn row_body(row: &str) -> Option<&str> {
    let from = find_keyword(row, "FROM", 0)? + "FROM".len();
    let open = from + row[from..].find('(')?;
    let close = closing_paren(row, open)?;
    let query = row[open + 1..close].trim();
    let plain = row[close + 1..].trim_start().starts_with("AS __row_values")
        && starts_with_word(query, "SELECT")
        && !starts_with_word(query["SELECT".len()..].trim_start(), "DISTINCT")
        && find_keyword(query, "FROM", 0).is_some()
        && !["GROUP", "HAVING", "WINDOW", "UNION", "INTERSECT", "EXCEPT"].iter().any(|w| find_keyword(query, w, 0).is_some())
        && !crate::core::sql_scan::contains_aggregate_call(query)
        && same_answer(query);
    plain.then_some(query)
}

/// A per-row subquery that several may share one join with: `SELECT agg(…)
/// FROM … WHERE …`, one aggregate and nothing that makes it more or fewer
/// than one row (no `GROUP BY`, `HAVING`, `ORDER BY`, `LIMIT`, set
/// operation, `DISTINCT`), and nothing that may answer otherwise twice
/// (`same_answer`). Its `FROM` onward, by which the subqueries sharing it are
/// told, and its aggregate. TPC-H Q21's least and greatest per key are one
/// grouped read of lineitem this way, not two.
fn merge_key(text: &str) -> Option<(String, String)> {
    let text = text.trim();
    if !starts_with_word(text, "SELECT") || !same_answer(text) {
        return None;
    }
    let from = find_keyword(text, "FROM", 0)?;
    let list = text["SELECT".len()..from].trim();
    let rest = text[from..].trim();
    if starts_with_word(list, "DISTINCT")
        || starts_with_word(list, "ALL")
        || crate::core::sql_scan::split_top_level(list, b',').len() != 1
        || crate::core::rql::lexer_query::split_alias(list).1.is_some()
        || !crate::core::rql::distinct_on::calls_an_aggregate(list)
        || find_keyword(list, "OVER", 0).is_some()
        || find_keyword(list, "FILTER", 0).is_some()
    {
        return None;
    }
    if ["GROUP", "HAVING", "ORDER", "LIMIT", "OFFSET", "FETCH", "UNION", "INTERSECT", "EXCEPT", "WINDOW", "FOR"]
        .iter()
        .any(|w| find_keyword(rest, w, 0).is_some())
    {
        return None;
    }
    Some((rest.to_string(), list.to_string()))
}

/// `aggregate`, of a per-row subquery whose `FROM … WHERE` (`rest`) reads
/// the one relation another's (`joined`) reads and keeps every condition of
/// it and more, as an aggregate over `joined`'s rows: its argument under a
/// `CASE` of the further conditions, its alias renamed to `joined`'s. Only
/// for an aggregate that leaves NULLs out, so a row the `CASE` turns away
/// counts for nothing, as the `WHERE` turned it away; a condition that is
/// NULL turns it away in both. TPC-H Q21's two `EXISTS` over lineitem, the
/// second only for late lines, are one grouped read this way.
fn narrower(joined: &str, rest: &str, aggregate: &str) -> Option<String> {
    const LEAVE_OUT_NULLS: &[&str] = &["min", "max", "count", "sum", "avg", "bool_and", "bool_or", "every"];
    let (table, alias, had) = single_relation(joined)?;
    let (new_table, new_alias, _) = single_relation(rest)?;
    // The other's alias named here is an outer row's, which renaming would
    // turn into the relation's own.
    if !table.eq_ignore_ascii_case(&new_table) || (!alias.eq_ignore_ascii_case(&new_alias) && (names_qualifier(rest, &alias)? || names_qualifier(aggregate, &alias)?)) {
        return None;
    }
    let (_, _, conditions) = single_relation(&rename_qualifier(rest, &new_alias, &alias)?)?;
    // A string keeps its spaces: these are the conditions that are run.
    let words = crate::core::rql::join::squashed;
    let had: Vec<String> = had.iter().map(|c| words(c)).collect();
    let conditions: Vec<String> = conditions.iter().map(|c| words(c)).collect();
    if !had.iter().all(|h| conditions.contains(h)) {
        return None;
    }
    let further: Vec<String> = conditions.into_iter().filter(|c| !had.contains(c)).map(|c| format!("({c})")).collect();
    let aggregate = rename_qualifier(aggregate.trim(), &new_alias, &alias)?;
    let open = aggregate.find('(')?;
    let name = aggregate[..open].trim();
    if !LEAVE_OUT_NULLS.iter().any(|n| n.eq_ignore_ascii_case(name)) || closing_paren(&aggregate, open)? + 1 != aggregate.len() {
        return None;
    }
    let argument = aggregate[open + 1..aggregate.len() - 1].trim();
    if argument.is_empty() || starts_with_word(argument, "DISTINCT") || starts_with_word(argument, "ALL") {
        return None;
    }
    if further.is_empty() {
        return Some(aggregate);
    }
    let argument = if argument == "*" { "1" } else { argument };
    Some(format!("{name}(CASE WHEN {} THEN {argument} END)", further.join(" AND ")))
}

/// `FROM table [AS] alias WHERE …`, nothing else and no subquery: the table,
/// the name its columns are qualified by, and the `WHERE`'s conjuncts.
fn single_relation(rest: &str) -> Option<(String, String, Vec<String>)> {
    let rest = rest.trim();
    if !starts_with_word(rest, "FROM") || crate::core::sql_scan::contains_ignore_ascii_case(rest, b"select") {
        return None;
    }
    let at = find_keyword(rest, "WHERE", 0)?;
    let names: Vec<&str> = rest["FROM".len()..at].split_whitespace().collect();
    let plain = |t: &str| !t.is_empty() && t.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'.') && !t.as_bytes()[0].is_ascii_digit();
    let (table, alias) = match names.as_slice() {
        [t] => (*t, *t),
        [t, a] => (*t, *a),
        [t, k, a] if k.eq_ignore_ascii_case("AS") => (*t, *a),
        _ => return None,
    };
    if !plain(table) || !plain(alias) || alias.contains('.') {
        return None;
    }
    Some((table.to_string(), alias.to_string(), crate::core::rql::lateral::conjuncts(&rest[at + "WHERE".len()..])))
}

/// Where in `text` the parenthesis opened at `open` closes, outside quotes.
fn closing_paren(text: &str, open: usize) -> Option<usize> {
    let bytes = text.as_bytes();
    let (mut depth, mut i, mut quoted) = (0usize, open, false);
    while i < bytes.len() {
        match bytes[i] {
            b'\'' => quoted = !quoted,
            b'(' if !quoted => depth += 1,
            b')' if !quoted => {
                depth -= 1;
                if depth == 0 {
                    return Some(i);
                }
            }
            _ => {}
        }
        i += 1;
    }
    None
}

/// Each place `text` qualifies a column by `name` (`name.column`), outside
/// string literals, with what `each` makes of it; `None` for text this
/// cannot read safely (a quoted identifier or a dollar-quoted string).
fn qualifiers(text: &str, name: &str, mut each: impl FnMut(&mut String)) -> Option<String> {
    if text.contains('"') || text.contains('$') {
        return None;
    }
    let bytes = text.as_bytes();
    let word = |b: u8| b.is_ascii_alphanumeric() || b == b'_';
    let mut out = String::with_capacity(text.len());
    let (mut i, mut quoted) = (0usize, false);
    while i < bytes.len() {
        let b = bytes[i];
        if b == b'\'' {
            quoted = !quoted;
        }
        if !quoted && word(b) && (i == 0 || (!word(bytes[i - 1]) && bytes[i - 1] != b'.')) {
            let end = (i..bytes.len()).find(|&j| !word(bytes[j])).unwrap_or(bytes.len());
            let mut piece = text[i..end].to_string();
            if bytes.get(end) == Some(&b'.') && piece.eq_ignore_ascii_case(name) {
                each(&mut piece);
            }
            out.push_str(&piece);
            i = end;
            continue;
        }
        // Whole characters: a byte at a time would split a multibyte one.
        let ch = text[i..].chars().next()?;
        out.push(ch);
        i += ch.len_utf8();
    }
    Some(out)
}

/// `text` with every column qualified by `from` qualified by `to`.
fn rename_qualifier(text: &str, from: &str, to: &str) -> Option<String> {
    qualifiers(text, from, |piece| *piece = to.to_string())
}

/// Whether `text` qualifies a column by `name`.
fn names_qualifier(text: &str, name: &str) -> Option<bool> {
    let mut found = false;
    qualifiers(text, name, |_| found = true)?;
    Some(found)
}

/// Whether two correlated subqueries with this text answer the same for a
/// row, so one join may stand for both: every call in it an aggregate or a
/// function that answers the same for the same arguments
/// (`lateral::is_immutable_function`). TPC-H Q21's `EXISTS (… <> …)` is
/// written as the least and greatest per key (`executor::exists_other_than`),
/// each named twice: four grouped reads of lineitem, two with this.
pub(crate) fn same_answer(text: &str) -> bool {
    const AGGREGATES: &[&str] = &["min", "max", "count", "sum", "avg", "bool_and", "bool_or", "every"];
    const KEYWORDS: &[&str] = &["select", "in", "exists", "and", "or", "not", "any", "all", "as", "cast", "values", "from", "where", "on", "is"];
    crate::core::rql::generated::words_of(text).iter().filter(|(_, called)| *called).all(|(w, _)| {
        AGGREGATES.iter().chain(KEYWORDS).any(|k| k.eq_ignore_ascii_case(w))
            || crate::core::rql::lateral::is_immutable_function(w)
    })
}

/// A query whose select list has a window function and whose `WHERE` holds a
/// correlated subquery, over one relation, as the window over the filtered
/// rows: `SELECT id, row_number() OVER (…) FROM t task WHERE NOT EXISTS
/// (… < task.ix …)` is `SELECT id, row_number() OVER (…) FROM (SELECT * FROM
/// t task WHERE …) task` (`task.*`: a bare `*` over the
/// join the subquery becomes is refused). A window is computed after the `WHERE`, so the two
/// are the same query; the derived table answers the subquery on the path
/// that runs it, where the join it became here could not read a window
/// function ("could not be read as an expression over this join").
///
/// `None` unless the select list holds `OVER`, the `FROM` is one relation and
/// the subquery is in the `WHERE`.
fn window_over_filtered(sql: &str) -> Option<String> {
    let sql = sql.trim().trim_end_matches(';').trim_end();
    if !starts_with_word(sql, "SELECT") {
        return None;
    }
    let from = find_keyword(sql, "FROM", 0)?;
    find_keyword(&sql[..from], "OVER", 0)?;
    let end = from_list_end(sql, from);
    let relation = sql[from + "FROM".len()..end].trim();
    if relation.is_empty()
        || relation.starts_with('(')
        || relation.contains(',')
        || find_keyword(relation, "JOIN", 0).is_some()
        || find_keyword(relation, "LATERAL", 0).is_some()
    {
        return None;
    }
    let words: Vec<&str> = relation.split_whitespace().filter(|w| !w.eq_ignore_ascii_case("AS")).collect();
    let alias = match words.as_slice() {
        [table] => table.rsplit('.').next()?.to_string(),
        [_, alias] => alias.to_string(),
        _ => return None,
    };
    let rest = sql[end..].trim_start();
    if !starts_with_word(rest, "WHERE") {
        return None;
    }
    let body = &rest["WHERE".len()..];
    let body_end = ["GROUP", "HAVING", "WINDOW", "ORDER", "LIMIT", "OFFSET", "FETCH", "FOR"]
        .iter()
        .filter_map(|k| find_keyword(body, k, 0))
        .min()
        .unwrap_or(body.len());
    let where_body = body[..body_end].trim();
    // Only when the correlated subquery is the WHERE's: one in the select
    // list or ORDER BY is the caller's.
    let sub = outside_from(sql)?;
    let where_at = sql.len() - rest.len();
    if sub.start < where_at || sub.start > where_at + "WHERE".len() + body_end {
        return None;
    }
    Some(format!(
        "{} FROM (SELECT {}.* FROM {} WHERE {}) {} {}",
        sql[..from].trim_end(),
        alias,
        relation,
        where_body,
        alias,
        body[body_end..].trim_start()
    )
    .trim_end()
    .to_string())
}

/// Whether the subquery at `at` is evaluated once per row of the outer
/// query even when that query groups: in its `WHERE`, or inside an
/// aggregate's argument or `FILTER`. Anywhere else (the select list,
/// `HAVING`, `ORDER BY`) a grouped query evaluates it once per group.
fn per_row(sql: &str, at: usize) -> bool {
    if let Some(wh) = find_keyword(sql, "WHERE", 0) {
        let end = ["GROUP", "HAVING", "WINDOW", "ORDER", "LIMIT", "OFFSET", "FETCH", "FOR"]
            .iter()
            .filter_map(|kw| find_keyword(sql, kw, wh + 5))
            .min()
            .unwrap_or(sql.len());
        if wh < at && at < end {
            return true;
        }
    }
    // The parentheses open around `at`, each judged by the word before it.
    let bytes = sql.as_bytes();
    let mut open: Vec<usize> = Vec::new();
    let mut i = 0;
    while i < at {
        match bytes[i] {
            q @ (b'\'' | b'"') => {
                i += 1;
                while i < at && bytes[i] != q {
                    i += 1;
                }
            }
            b'(' => open.push(i),
            b')' => {
                open.pop();
            }
            _ => {}
        }
        i += 1;
    }
    open.iter().any(|&paren| {
        let before = sql[..paren].trim_end();
        // Past the whole character: `+ 1` cut a multibyte one.
        let word_start = before
            .char_indices()
            .rev()
            .find(|&(_, c)| !(c.is_ascii_alphanumeric() || c == '_'))
            .map_or(0, |(p, c)| p + c.len_utf8());
        let word = before[word_start..].to_ascii_lowercase();
        word == "filter" || crate::core::rql::distinct_on::AGGREGATES.contains(&word.as_str())
    })
}

/// `sql` with the value of each subquery in `per_group` added to its `GROUP
/// BY`, when the query groups: as PostgreSQL requires, a subquery a group
/// evaluates once reads only the outer columns the group is keyed by, so its
/// value is one per group and keying by it as well changes no group. One
/// reading another outer column is 42803, as there; a `GROUP BY` over
/// anything but plain columns is refused, not guessed.
fn group_by_values(
    sql: String,
    per_group: &[(String, Vec<(String, String)>)],
    in_select_expression: bool,
) -> Result<String, String> {
    let group = find_keyword(&sql, "GROUP", 0);
    let grouped = group.is_some() || find_keyword(&sql, "HAVING", 0).is_some() || aggregates_in_select_list(&sql)?;
    if !grouped || per_group.is_empty() {
        return Ok(sql);
    }
    let Some(group) = group else {
        // Grouped by an aggregate or HAVING alone: no column is a key.
        return Err(match per_group.iter().find_map(|(_, refs)| refs.first()) {
            Some((q, c)) => format!("subquery uses ungrouped column \"{q}.{c}\" from outer query"),
            None => "a correlated scalar subquery in a grouped SELECT is not supported yet; write it as a join".into(),
        });
    };
    let by = sql[group + 5..].trim_start();
    if !starts_with_word(by, "BY") {
        return Err("a correlated scalar subquery in a SELECT with GROUP BY is not supported here yet; write it as a join".into());
    }
    let list_start = sql.len() - by.len() + 2;
    let list_end = ["HAVING", "WINDOW", "ORDER", "LIMIT", "OFFSET", "FETCH", "FOR"]
        .iter()
        .filter_map(|kw| find_keyword(&sql, kw, list_start))
        .min()
        .unwrap_or(sql.len());
    let mut keys: Vec<(Option<String>, String)> = Vec::new();
    for key in crate::core::sql_scan::split_top_level(&sql[list_start..list_end], b',') {
        match plain_column(key.trim()) {
            Some(k) => keys.push(k),
            None => {
                return Err(format!(
                    "a correlated scalar subquery in a SELECT grouped by {} is not supported yet; write it as a join",
                    key.trim()
                ));
            }
        }
    }
    // A grouped join selects a joined column only on its own.
    if in_select_expression {
        return Err("a correlated scalar subquery inside an expression in a grouped SELECT is not supported yet; \
                    select it on its own"
            .into());
    }
    // A grouped join orders only by what it selects.
    if let Some(order) = find_keyword(&sql, "ORDER", 0)
        && per_group.iter().any(|(alias, _)| sql[order..].contains(&format!("{alias}.{VALUE}")))
    {
        return Err("a correlated scalar subquery in the ORDER BY of a grouped SELECT is not supported yet; \
                    select it and order by its name"
            .into());
    }
    let mut added = String::new();
    for (alias, refs) in per_group {
        for (q, c) in refs {
            let keyed = keys.iter().any(|(kq, kc)| kc == c && kq.as_ref().is_none_or(|kq| kq == q));
            if !keyed {
                return Err(format!("subquery uses ungrouped column \"{q}.{c}\" from outer query"));
            }
        }
        added.push_str(&format!(", {alias}.{VALUE}"));
    }
    let head = sql[..list_end].trim_end();
    let tail = &sql[list_end..];
    let grouped_sql = format!("{head}{added} {}", tail.trim_start()).trim_end().to_string();
    having_to_where(grouped_sql, per_group)
}

/// `sql` (grouped, with a `GROUP BY`) with each `HAVING` conjunct that reads
/// a per-group subquery's value and calls no aggregate moved into `WHERE`.
/// It reads group keys only, so it keeps or drops a group's rows together,
/// and filtering them before grouping leaves the same groups. A `HAVING`
/// over a join takes only aggregate tests, which is why it moves.
fn having_to_where(sql: String, per_group: &[(String, Vec<(String, String)>)]) -> Result<String, String> {
    let Some(having) = find_keyword(&sql, "HAVING", 0) else {
        return Ok(sql);
    };
    let start = having + "HAVING".len();
    let end = ["WINDOW", "ORDER", "LIMIT", "OFFSET", "FETCH", "FOR"]
        .iter()
        .filter_map(|kw| find_keyword(&sql, kw, start))
        .min()
        .unwrap_or(sql.len());
    let reads_value = |term: &str| per_group.iter().any(|(alias, _)| term.contains(&format!("{alias}.{VALUE}")));
    let (moved, kept): (Vec<_>, Vec<_>) = crate::core::rql::having::conjuncts(&sql[start..end])?
        .into_iter()
        .partition(|(term, aggregate)| !aggregate && reads_value(term));
    if kept.iter().any(|(term, aggregate)| *aggregate && reads_value(term)) {
        return Err("a correlated scalar subquery compared with an aggregate in HAVING is not supported yet; \
                    write it as a join"
            .into());
    }
    if moved.is_empty() {
        return Ok(sql);
    }
    let group = find_keyword(&sql, "GROUP", 0).ok_or_else(|| "no GROUP BY".to_string())?;
    let moved: Vec<String> = moved.into_iter().map(|(t, _)| format!("({t})")).collect();
    let filter = moved.join(" AND ");
    let before_group = match find_keyword(&sql[..group], "WHERE", 0) {
        Some(wh) => format!(
            "{} WHERE ({}) AND {filter}",
            sql[..wh].trim_end(),
            sql[wh + "WHERE".len()..group].trim()
        ),
        None => format!("{} WHERE {filter}", sql[..group].trim_end()),
    };
    let grouping = sql[group..having].trim_end();
    let having = if kept.is_empty() {
        String::new()
    } else {
        format!(" HAVING {}", kept.into_iter().map(|(t, _)| t).collect::<Vec<_>>().join(" AND "))
    };
    Ok(format!("{before_group} {grouping}{having} {}", sql[end..].trim_start()).trim_end().to_string())
}

/// Whether the top-level select list of `sql` calls an aggregate (which
/// makes the query grouped with no `GROUP BY`). A window function there is
/// refused: telling `sum(x) OVER ()` from `sum(x)` is not done here.
fn aggregates_in_select_list(sql: &str) -> Result<bool, String> {
    let Some(from) = find_keyword(sql, "FROM", 0) else {
        return Ok(false);
    };
    // A subquery's aggregates fold its own rows: `(SELECT count(*) FROM c)`
    // beside a correlated subquery made the outer query look grouped (42803
    // "ungrouped column" for a query with no aggregate of its own).
    let list = without_subqueries(&sql[..from]);
    let list = list.as_str();
    let calls = crate::core::rql::distinct_on::calls_an_aggregate(list);
    if calls && find_keyword(list, "OVER", 0).is_some() {
        return Err("a correlated scalar subquery beside a window function is not supported yet; write it as a join".into());
    }
    Ok(calls)
}

/// `text` with each parenthesised subquery (`(SELECT …)`, `(WITH …)`,
/// `(VALUES …)`) replaced by `(NULL)`, quoted text kept as it is.
pub(super) fn without_subqueries(text: &str) -> String {
    let bytes = text.as_bytes();
    let mut out = String::with_capacity(text.len());
    let (mut copied, mut i) = (0usize, 0usize);
    while i < bytes.len() {
        if let Some(end) = crate::core::sql_scan::skip_quoted(bytes, i) {
            i = end.max(i + 1);
            continue;
        }
        if bytes[i] == b'(' {
            let head = text[i + 1..].trim_start();
            let opens_query = ["SELECT", "WITH", "VALUES"].iter().any(|w| starts_with_word(head, w));
            if opens_query && let Some(close) = crate::core::rql::expr::matching_paren(text, i) {
                out.push_str(&text[copied..i]);
                out.push_str("(NULL)");
                copied = close + 1;
                i = close + 1;
                continue;
            }
        }
        i += 1;
    }
    out.push_str(&text[copied..]);
    out
}

/// `name` or `qualifier.name`, folded as [`subquery::outer_refs`] folds
/// them; `None` for anything else (an expression, an ordinal).
pub(super) fn plain_column(text: &str) -> Option<(Option<String>, String)> {
    let fold = |p: &str| -> Option<String> {
        if p.len() >= 2 && p.starts_with('"') && p.ends_with('"') {
            return Some(p[1..p.len() - 1].to_string());
        }
        let ok = p.chars().next().is_some_and(|c| c.is_ascii_alphabetic() || c == '_')
            && p.chars().all(|c| c.is_ascii_alphanumeric() || c == '_');
        ok.then(|| p.to_ascii_lowercase())
    };
    let parts: Vec<&str> = text.split('.').collect();
    match parts.as_slice() {
        [c] => Some((None, fold(c)?)),
        [q, c] => Some((Some(fold(q)?), fold(c)?)),
        _ => None,
    }
}

/// Whether the subquery between `before` and `after` is a whole select
/// item, `AS name` (or a bare name) after it allowed.
fn alone_in_item(before: &str, after: &str) -> bool {
    let starts_item = before.ends_with(',') || starts_with_word_end(before, "SELECT") || starts_with_word_end(before, "DISTINCT");
    let mut rest = after.trim_start();
    if starts_with_word(rest, "AS") {
        rest = rest[2..].trim_start();
    }
    if !(rest.starts_with(',') || starts_with_word(rest, "FROM")) {
        // A name: quoted, or a word that is not FROM.
        let name_len = if rest.starts_with('"') {
            rest[1..].find('"').map_or(0, |q| q + 2)
        } else {
            rest.find(|c: char| !(c.is_ascii_alphanumeric() || c == '_')).unwrap_or(rest.len())
        };
        rest = rest[name_len..].trim_start();
    }
    starts_item && (rest.starts_with(',') || starts_with_word(rest, "FROM"))
}

/// A set operation whose branches hold correlated scalar subqueries: each
/// branch rewritten on its own, the operators and a trailing `ORDER BY` or
/// `LIMIT` (which belong to the whole) left where they were. A branch's
/// subquery reads only that branch's relations, so its lateral join is that
/// branch's. It was refused ("… in a SELECT with UNION is not supported").
fn set_operation(sql: &str) -> Result<String, String> {
    let text = sql.trim().trim_end_matches(';').trim_end();
    // Every top-level operator, with an `ALL` or `DISTINCT` after it.
    let mut cuts: Vec<(usize, usize)> = Vec::new();
    let mut at = 0;
    loop {
        let next = ["UNION", "INTERSECT", "EXCEPT"]
            .iter()
            .filter_map(|kw| find_keyword(text, kw, at).map(|p| (p, kw.len())))
            .min_by_key(|(p, _)| *p);
        let Some((p, len)) = next else { break };
        let mut end = p + len;
        let rest = &text[end..];
        for word in ["ALL", "DISTINCT"] {
            if starts_with_word(rest, word) {
                end += (rest.len() - rest.trim_start().len()) + word.len();
                break;
            }
        }
        cuts.push((p, end));
        at = end;
    }
    let mut out = String::with_capacity(text.len() + 64);
    let mut start = 0usize;
    let last = cuts.len();
    for (i, piece_end) in cuts.iter().map(|(p, _)| *p).chain(std::iter::once(text.len())).enumerate() {
        let mut piece = text[start..piece_end].trim();
        // The last branch carries the whole's `ORDER BY` and `LIMIT`, which
        // stay outside it.
        let mut tail = "";
        if i == last && !piece.starts_with('(') {
            if let Some(at) = ["ORDER", "LIMIT", "OFFSET", "FETCH"].iter().filter_map(|k| find_keyword(piece, k, 0)).min() {
                tail = &piece[at..];
                piece = piece[..at].trim_end();
            }
        }
        let (open, inner, close) = if piece.starts_with('(') && piece.ends_with(')') {
            ("(", &piece[1..piece.len() - 1], ")")
        } else {
            ("", piece, "")
        };
        // A branch with a correlated subquery as a derived table of its own:
        // its lateral join then reads that branch's relations alone. Joined
        // in place, a second branch's read the first's FROM ("missing
        // FROM-clause entry for table \"sb\"").
        let rewritten = if outside_from(inner).is_some() {
            // As written: the derived table's own pass rewrites it there.
            format!("SELECT * FROM ({inner}) {ALIAS_PREFIX}u{i}")
        } else {
            inner.to_string()
        };
        out.push_str(&format!(" {open}{rewritten}{close} {tail}"));
        if let Some((p, end)) = cuts.get(i) {
            out.push_str(&text[*p..*end]);
            start = *end;
        }
    }
    Ok(out.trim().to_string())
}

/// Whether `text` ends with the word `word`.
fn starts_with_word_end(text: &str, word: &str) -> bool {
    let t = text.trim_end();
    t.len() >= word.len()
        && t.as_bytes()[t.len() - word.len()..].eq_ignore_ascii_case(word.as_bytes())
        && (t.len() == word.len() || {
            let b = t.as_bytes()[t.len() - word.len() - 1];
            !(b.is_ascii_alphanumeric() || b == b'_')
        })
}

/// The subquery `inner` (`SELECT expr [AS a] FROM …`) with its one value
/// named [`VALUE`], and the name PostgreSQL gives its column.
pub(super) fn value_body(inner: &str) -> Result<(String, String), String> {
    // A set operation whose first branch has no FROM: what is read below is
    // another branch's.
    let of_rows = {
        let set = ["UNION", "INTERSECT", "EXCEPT"].iter().filter_map(|w| find_keyword(inner, w, 0)).min();
        set.filter(|&set| find_keyword(inner, "FROM", 0).is_none_or(|from| set < from))
            .and_then(|_| super::from_less_values::rows_of_branches(inner))
    };
    let inner = of_rows.as_deref().unwrap_or(inner).trim();
    let Some(from) = find_keyword(inner, "FROM", 0) else {
        return Err("a correlated scalar subquery without FROM is not supported yet".to_string());
    };
    let select_end = 6;
    let mut list_start = select_end;
    if starts_with_word(&inner[select_end..], "DISTINCT") {
        let skipped = inner[select_end..].len() - inner[select_end..].trim_start().len();
        list_start = select_end + skipped + "DISTINCT".len();
    }
    let list = inner[list_start..from].trim();
    if crate::core::sql_scan::split_top_level(list, b',').len() != 1 {
        return Err("subquery must return only one column".to_string());
    }
    let (expr, alias) = crate::core::rql::lexer_query::split_alias(list);
    let label = alias.clone().map(|a| a.trim_matches('"').to_string()).unwrap_or_else(|| crate::core::rql::join::pg_column_name(expr));
    // Its ORDER BY may name the item by its alias (n8n's pruning: `SELECT
    // "execution"."id" AS "execution_id" … ORDER BY "execution_id" DESC`):
    // the alias is [`VALUE`] now.
    let mut rest = inner[from..].to_string();
    if let Some(alias) = alias.map(|a| a.trim().to_string())
        && let Some(order) = find_keyword(&rest, "ORDER", 0)
    {
        let bare = alias.trim_matches('"').to_string();
        let tail = &rest[order..];
        let mut replaced = String::with_capacity(tail.len());
        let bytes = tail.as_bytes();
        let mut i = 0;
        while i < tail.len() {
            if bytes[i] == b'\'' {
                let end = crate::core::sql_scan::quoted_end(bytes, i, b'\'');
                replaced.push_str(&tail[i..end]);
                i = end;
                continue;
            }
            let quoted = format!("\"{bare}\"");
            let word_start = i == 0 || !(bytes[i - 1].is_ascii_alphanumeric() || bytes[i - 1] == b'_' || bytes[i - 1] == b'.');
            if tail[i..].starts_with(&quoted) && word_start {
                replaced.push_str(VALUE);
                i += quoted.len();
                continue;
            }
            if word_start
                && tail[i..].len() >= bare.len()
                && tail[i..i + bare.len()].eq_ignore_ascii_case(&bare)
                && !alias.starts_with('"')
                && !tail.as_bytes().get(i + bare.len()).is_some_and(|b| b.is_ascii_alphanumeric() || *b == b'_' || *b == b'.')
            {
                replaced.push_str(VALUE);
                i += bare.len();
                continue;
            }
            let ch = tail[i..].chars().next().expect("in bounds");
            replaced.push(ch);
            i += ch.len_utf8();
        }
        rest = format!("{}{}", &rest[..order], replaced);
    }
    let body = format!("{} {} AS {VALUE} {}", &inner[..list_start], expr.trim(), rest);
    Ok((body, label))
}

/// What tells the rows of a written table apart.
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum RowKey {
    /// The columns of its identifying key.
    Columns(Vec<String>),
    /// All its columns, of a table without one, compared as the text of the
    /// whole row: rows alike in every column read the same in a subquery.
    Whole(Vec<String>),
    /// The same of a table that has no two rows alike.
    Apart(Vec<String>),
}

impl RowKey {
    /// That of a table with these fields and this key.
    pub(crate) fn of(fields: &[crate::core::row::schema::SchemaField], key: Option<Vec<String>>) -> RowKey {
        match key {
            Some(key) if !key.is_empty() => RowKey::Columns(key),
            _ => RowKey::Whole(
                fields
                    .iter()
                    .filter(|f| !f.is_deleted && !crate::core::rql::nullable::is_hidden(&f.name))
                    .map(|f| f.name.clone())
                    .collect(),
            ),
        }
    }

    /// Its parts for the row `alias`.
    fn parts(&self, alias: &str) -> Vec<String> {
        let named = |columns: &[String]| columns.iter().map(|c| format!("{alias}.{}", ident(c))).collect::<Vec<_>>();
        match self {
            RowKey::Columns(columns) => named(columns),
            // (In the form the evaluator reads: a `ROW(…)` is the client's,
            // written otherwise before a statement comes here.)
            RowKey::Whole(columns) | RowKey::Apart(columns) => {
                let fields: Vec<String> = named(columns).into_iter().enumerate().map(|(n, c)| format!("'f{}', {c}", n + 1)).collect();
                vec![format!("CAST(__rdb_record({}) AS text)", fields.join(", "))]
            }
        }
    }

    /// `SELECT` for the relation of the rows' values: equal rows are one.
    fn select(&self) -> &'static str {
        match self {
            RowKey::Columns(_) | RowKey::Apart(_) => "SELECT",
            RowKey::Whole(_) => "SELECT DISTINCT",
        }
    }

    /// The query that has a row where two of `table` are alike, for one whose
    /// values in the `UPDATE` `sql` may differ between such rows; `None` where
    /// they do not.
    pub(crate) fn alike(&self, table: &str, sql: &str) -> Option<String> {
        if !matches!(self, RowKey::Whole(_)) || !crate::core::sql_scan::may_answer_anew(sql) {
            return None;
        }
        let row = self.parts("__r").pop()?;
        Some(format!("SELECT __a.k FROM (SELECT {row} AS k FROM {} __r) __a GROUP BY __a.k HAVING count(*) > 1", ident(table)))
    }

    /// That of a table [`RowKey::alike`] found no such rows in.
    pub(crate) fn told_apart(self) -> RowKey {
        match self {
            RowKey::Whole(columns) => RowKey::Apart(columns),
            key => key,
        }
    }

    /// Refuses `subquery` where equal rows would have to share the answer of
    /// one that gives each row its own.
    fn allows(&self, subquery: &str) -> Result<(), String> {
        match self {
            RowKey::Whole(_) if crate::core::sql_scan::may_answer_anew(subquery) => Err(
                "a correlated subquery that calls a volatile function is not supported in a write to a table without a primary key \
                 or a unique column to name each row by, where two of its rows are alike"
                    .to_string(),
            ),
            _ => Ok(()),
        }
    }
}

/// `UPDATE t [alias] SET … WHERE …` whose SET reads correlated scalar
/// subqueries, as `UPDATE … FROM` over a SELECT computing each new value per
/// row, keyed by `key` (the target's identifying key's columns). `None` when
/// it reads none.
pub(crate) fn rewrite_update(sql: &str, key: &RowKey) -> Option<Result<String, String>> {
    crate::core::rql::subquery::find_correlated_scalar_subquery(sql)?;
    Some(rewrite_update_inner(sql, key))
}

/// An `UPDATE` or `DELETE` whose `WHERE` holds a correlated scalar subquery
/// — what `executor::exists_as_counts` makes of an `EXISTS` comparing the
/// outer row by anything but `=`, `(SELECT count(*) FROM ev e2 WHERE e2.v >
/// ev.v) > 0` — as the `UPDATE … FROM` or `DELETE … USING` over a SELECT
/// computing each row's subquery values, keyed by the target's identifying
/// key:
///
/// ```sql
/// UPDATE ev SET v = 0 FROM (SELECT ev.id AS __k0, (SELECT count(*) …) AS __w0
///   FROM ev) __cw WHERE ev.id = __cw.__k0 AND ((__cw.__w0) > 0) RETURNING id
/// ```
///
/// The values are read before any row is written, under the statement's
/// snapshot, so a subquery over the table being written sees it as it was,
/// as PostgreSQL's does. `None` when the `WHERE` holds no correlated
/// subquery, or the statement already names a second relation. One in the
/// `SET` too is run for the rows the `WHERE` lets through alone.
pub(crate) fn rewrite_write_where(sql: &str, key: &RowKey, delete: bool) -> Option<Result<String, String>> {
    let sql = sql.trim().trim_end_matches(';').trim_end();
    let where_at = find_keyword(sql, "WHERE", 0)?;
    let (body_end, returning) = match find_keyword(sql, "RETURNING", where_at) {
        Some(at) => (at, Some(sql[at..].trim())),
        None => (sql.len(), None),
    };
    let condition = sql[where_at + "WHERE".len()..body_end].trim();
    // The target and its alias: `UPDATE t [AS] a SET`, `DELETE FROM t [AS] a WHERE`.
    let (head_end, target_text) = if delete {
        let from = find_keyword(sql, "FROM", 0)?;
        (where_at, sql[from + 4..where_at].trim())
    } else {
        let set_at = find_keyword(sql, "SET", 0)?;
        (set_at, sql[6..set_at].trim())
    };
    let mut words = target_text.split_whitespace();
    let table = words.next()?.to_string();
    let alias = match (words.next(), words.next()) {
        (Some(w), Some(a)) if w.eq_ignore_ascii_case("AS") => a.to_string(),
        (Some(a), None) => a.to_string(),
        (None, _) => table.clone(),
        _ => return None,
    };
    // A write that already names a second relation (`UPDATE … FROM`,
    // `DELETE … USING`) evaluates its correlated terms per joined row
    // itself (`executor::split_correlated_terms`): left to it.
    let second = if delete { find_keyword(sql, "USING", 0) } else { find_keyword(sql, "FROM", head_end) };
    if second.is_some_and(|at| at < where_at) {
        return None;
    }
    let probe = format!("SELECT 1 FROM {table} {alias} WHERE {condition}");
    crate::core::rql::subquery::find_correlated_scalar_subquery(&probe)?;
    Some(rewrite_write_where_inner(sql, key, delete, head_end, where_at, condition, returning, &table, &alias))
}

#[allow(clippy::too_many_arguments)]
fn rewrite_write_where_inner(
    sql: &str,
    key: &RowKey,
    delete: bool,
    head_end: usize,
    where_at: usize,
    condition: &str,
    returning: Option<&str>,
    table: &str,
    alias: &str,
) -> Result<String, String> {
    let written = condition;
    // Each correlated subquery of the condition, out to the derived table,
    // and its place taken by the column holding its value.
    let prefix = format!("SELECT 1 FROM {table} {alias} WHERE ");
    let mut probe = format!("{prefix}{condition}");
    let mut values: Vec<String> = Vec::new();
    for n in 0..=32usize {
        let Some(sub) = crate::core::rql::subquery::find_correlated_scalar_subquery(&probe) else { break };
        if n == 32 {
            return Err("more than 32 correlated subqueries in one WHERE".to_string());
        }
        key.allows(&probe[sub.start..sub.end])?;
        values.push(format!("{} AS __w{n}", &probe[sub.start..sub.end]));
        probe = format!("{}(__cw.__w{n}){}", &probe[..sub.start], &probe[sub.end..]);
    }
    let condition = &probe[prefix.len()..];
    let keys = key.parts(alias).iter().enumerate().map(|(n, k)| format!("{k} AS __k{n}")).collect::<Vec<_>>().join(", ");
    // The terms of the condition that read the row alone narrow the rows
    // the subqueries are evaluated for: a row they refuse is not written,
    // so its subquery's value is never read. Evaluated for every row, a
    // subquery that fails on some row the statement does not touch
    // (`jsonb_each` of a document that is no object) failed the write, where
    // PostgreSQL filters first. Only terms with no subquery's value and no
    // call but of a function that answers the same every time
    // (`lateral::is_immutable_function`); a term left out only keeps more
    // rows.
    let own_terms: Vec<String> = crate::core::rql::lateral::conjuncts(condition)
        .into_iter()
        .filter(|term| {
            let bytes = term.as_bytes();
            let calls = (0..bytes.len()).any(|i| {
                bytes[i] == b'(' && {
                    let before = term[..i].trim_end();
                    let word_at = before.char_indices().rev().find(|&(_, c)| !(c.is_ascii_alphanumeric() || c == '_')).map_or(0, |(p, c)| p + c.len_utf8());
                    let word = &before[word_at..];
                    !word.is_empty()
                        && !["IN", "AND", "OR", "NOT", "CAST"].iter().any(|k| word.eq_ignore_ascii_case(k))
                        && !crate::core::rql::lateral::is_immutable_function(word)
                }
            });
            !term.trim().is_empty() && !term.contains("__cw.") && !calls
        })
        .collect();
    let returning = returning.map(|r| format!(" {r}")).unwrap_or_default();
    if !delete && correlated_value(&sql[head_end + 3..where_at], table, alias) {
        // Its subqueries read the rows the WHERE has let through, out of a
        // relation of them.
        let through = format!("SELECT {alias}.* FROM {table} {alias} WHERE {written}");
        let through = match rewrite_select(&through) {
            Some(rewritten) => rewritten?,
            None => through,
        };
        let rows = format!("({through}) {alias}");
        let again = (!own_terms.is_empty()).then(|| own_terms.join(" AND "));
        let rewritten = rewrite_update_over(sql, head_end, where_at, table, alias, &rows, "", again.as_deref(), key)?;
        return Ok(format!("{rewritten}{returning}"));
    }
    let narrowed = if own_terms.is_empty() { String::new() } else { format!(" WHERE {}", own_terms.join(" AND ")) };
    let select = format!("{} {keys}, {} FROM {table} {alias}{narrowed}", key.select(), values.join(", "));
    let select = match rewrite_select(&select) {
        Some(Ok(s)) => s,
        Some(Err(e)) => return Err(e),
        None => select,
    };
    let join = key.parts(alias).iter().enumerate().map(|(n, k)| format!("{k} = __cw.__k{n}")).collect::<Vec<_>>().join(" AND ");
    let alias_clause = if alias == table { String::new() } else { format!(" {alias}") };
    Ok(if delete {
        format!("DELETE FROM {table}{alias_clause} USING ({select}) __cw WHERE {join} AND ({condition}){returning}")
    } else {
        let assignments = sql[head_end + 3..where_at].trim();
        format!("UPDATE {table}{alias_clause} SET {assignments} FROM ({select}) __cw WHERE {join} AND ({condition}){returning}")
    })
}

/// `value`, a column of a correlated `SET (a, b) = (SELECT …)`, where its query
/// may answer otherwise each time: run for every row, not for the values it
/// reads of them alone, which two rows may share. With `key`, a column of the
/// row's key, it reads what no other row has. `None` for any other value.
pub(crate) fn own_to_each_row(value: &str, key: &str) -> Option<String> {
    let (_, row) = crate::core::sql_scan::row_value_at(value.strip_prefix('(').and_then(|v| v.strip_suffix(')'))?)?;
    crate::core::sql_scan::may_answer_anew(&row).then(|| format!("{} WHERE {key} IS NOT NULL)", &value[..value.len() - 1]))
}

/// `value`, one query, as the only column of a row's query, for
/// [`own_to_each_row`]; `None` for one that answers the same every time. `nth`
/// tells it from another that reads alike, which is run by itself.
fn as_a_row(value: &str, nth: usize) -> Option<String> {
    let made = crate::core::sql_scan::row_assignments(&format!("UPDATE t SET (c) = {value}")).ok()??;
    let query = made.trim_end().strip_prefix("UPDATE t SET c = ")?.strip_suffix(" AS __row_values)")?;
    Some(format!("{query} AS __row_values_c{nth})"))
}

/// Whether a value of the assignments holds a subquery that reads the row
/// `alias` of `table`.
fn correlated_value(assignments: &str, table: &str, alias: &str) -> bool {
    use crate::core::rql::subquery::find_correlated_scalar_subquery;
    crate::core::sql_scan::split_top_level(assignments, b',').into_iter().any(|assignment| {
        let value = assignment.split_once('=').map_or("", |(_, value)| value.trim());
        find_correlated_scalar_subquery(value).is_some()
            || find_correlated_scalar_subquery(&format!("SELECT {value} FROM {table} {alias}")).is_some()
    })
}

fn rewrite_update_inner(sql: &str, key: &RowKey) -> Result<String, String> {
    let sql = sql.trim().trim_end_matches(';').trim_end();
    let set_at = find_keyword(sql, "SET", 0).ok_or_else(|| "UPDATE without SET".to_string())?;
    if find_keyword(sql, "FROM", set_at).is_some() {
        return Err(
            "a correlated subquery in an UPDATE with FROM is not supported yet; compute it in the FROM list".to_string(),
        );
    }
    // `RETURNING` stays the statement's: carried onto the `UPDATE … FROM`
    // this becomes, which returns each written row. It was refused.
    let (sql, returning) = match find_keyword(sql, "RETURNING", set_at) {
        Some(at) => (sql[..at].trim_end(), Some(sql[at..].trim())),
        None => (sql, None),
    };
    let rewritten = rewrite_update_body(sql, set_at, key)?;
    Ok(match returning {
        Some(returning) => format!("{rewritten} {returning}"),
        None => rewritten,
    })
}

fn rewrite_update_body(sql: &str, set_at: usize, key: &RowKey) -> Result<String, String> {
    // `UPDATE t [AS] a`: the name the subqueries qualify the row with.
    let target = sql[6..set_at].trim();
    let mut words = target.split_whitespace();
    let table = words.next().unwrap_or("").to_string();
    let alias = match (words.next(), words.next()) {
        (Some(w), Some(a)) if w.eq_ignore_ascii_case("AS") => a.to_string(),
        (Some(a), None) => a.to_string(),
        _ => table.clone(),
    };
    let where_at = find_keyword(sql, "WHERE", set_at);
    let condition = where_at.map(|w| sql[w + 5..].trim());
    // The values for the rows the UPDATE writes: filtered as it is, so a
    // subquery runs only for the outer values those rows hold.
    let filter = condition.map(|c| format!(" WHERE {c}")).unwrap_or_default();
    let rows = format!("{table} {alias}");
    rewrite_update_over(sql, set_at, where_at.unwrap_or(sql.len()), &table, &alias, &rows, &filter, condition, key)
}

/// The `UPDATE … FROM` of [`rewrite_update`]: its values are computed over
/// `rows`, which go by `alias`, narrowed by `filter`; `condition` is asked of
/// the row written again.
#[allow(clippy::too_many_arguments)]
fn rewrite_update_over(
    sql: &str,
    set_at: usize,
    set_end: usize,
    table: &str,
    alias: &str,
    rows: &str,
    filter: &str,
    condition: Option<&str>,
    key: &RowKey,
) -> Result<String, String> {
    let assignments_text = &sql[set_at + 3..set_end];
    let mut values: Vec<String> = Vec::new();
    let mut sets: Vec<String> = Vec::new();
    for (i, assignment) in crate::core::sql_scan::split_top_level(assignments_text, b',').into_iter().enumerate() {
        let Some(eq) = assignment.find('=') else {
            return Err(format!("syntax error in assignment '{assignment}'"));
        };
        let column = assignment[..eq].trim();
        let value = assignment[eq + 1..].trim();
        if crate::core::rql::subquery::find_correlated_scalar_subquery(value).is_some()
            || crate::core::rql::subquery::find_correlated_scalar_subquery(&format!("SELECT {value} FROM {table} {alias}"))
                .is_some()
        {
            key.allows(value)?;
            let row = key.parts(alias).swap_remove(0);
            let own = own_to_each_row(value, &row).or_else(|| match key {
                // (The rows of a table with a key are told apart by that.)
                RowKey::Apart(_) => own_to_each_row(&as_a_row(value, i)?, &row),
                _ => None,
            });
            let value = own.as_deref().unwrap_or(value);
            values.push(format!("{value} AS __c{i}"));
            sets.push(format!("{column} = __cu.__c{i}"));
        } else {
            sets.push(format!("{column} = {value}"));
        }
    }
    let keys = key.parts(alias).iter().enumerate().map(|(n, k)| format!("{k} AS __k{n}")).collect::<Vec<_>>().join(", ");
    let select = format!("{} {keys}, {} FROM {rows}{filter}", key.select(), values.join(", "));
    let select = match rewrite_select(&select) {
        Some(Ok(s)) => s,
        Some(Err(e)) => return Err(e),
        None => select,
    };
    let join = key.parts(alias).iter().enumerate().map(|(n, k)| format!("{k} = __cu.__k{n}")).collect::<Vec<_>>().join(" AND ");
    let alias_clause = if alias == table { String::new() } else { format!(" {alias}") };
    Ok(format!(
        "UPDATE {table}{alias_clause} SET {} FROM ({select}) __cu WHERE {join}{}",
        sets.join(", "),
        condition.map(|c| format!(" AND ({c})")).unwrap_or_default()
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_rows_query_is_joined_as_it_is() {
        let whole = |query: &str| format!("SELECT __row_value1, __row_value2 FROM ({query}) AS __row_values");
        let plain = "SELECT p AS __row_value1, q AS __row_value2 FROM e WHERE e.k = d.k AND e.s <> ')' ORDER BY e.p DESC LIMIT 1";
        assert_eq!(super::row_body(&whole(plain)), Some(plain));
        for query in [
            "SELECT max(p) AS __row_value1, 'z' AS __row_value2 FROM e WHERE e.k = d.k",
            "SELECT DISTINCT p AS __row_value1, q AS __row_value2 FROM e WHERE e.k = d.k",
            "SELECT p AS __row_value1, random() AS __row_value2 FROM e WHERE e.k = d.k LIMIT 1",
            "SELECT p AS __row_value1, q AS __row_value2 FROM e UNION SELECT 1, 2",
        ] {
            assert_eq!(super::row_body(&whole(query)), None, "{query}");
        }
    }

    #[test]
    fn a_query_that_answers_anew_reads_the_whole_of_a_row_without_a_key() {
        let sql = "UPDATE t SET v = (SELECT nextval('s') FROM u WHERE u.k = t.g), w = (SELECT nextval('s') FROM u WHERE u.k = t.g)";
        let made = |key: RowKey| rewrite_update(sql, &key).unwrap();
        let columns = vec!["g".to_string(), "v".to_string()];
        let apart = made(RowKey::Apart(columns.clone())).unwrap();
        for n in 0..2 {
            let own = format!("AS __row_values_c{n} WHERE CAST(__rdb_record('f1', t.g, 'f2', t.v) AS text) IS NOT NULL");
            assert!(apart.contains(&own), "{apart}");
        }
        assert!(!made(RowKey::Columns(vec!["g".to_string()])).unwrap().contains("__row_values"));
        assert!(made(RowKey::Whole(columns)).is_err());
    }

    #[test]
    fn a_later_branch_without_a_where_before_it_is_rewritten() {
        let out = rewrite_select(
            "SELECT x.id AS k, (-7) AS v FROM t1 AS x INTERSECT SELECT y.id AS k, (SELECT count(z.v) FROM t2 AS z WHERE z.t1id = y.id) AS v FROM t1 AS y",
        )
        .unwrap()
        .unwrap();
        assert!(out.starts_with("SELECT x.id AS k, (-7) AS v FROM t1 AS x INTERSECT SELECT * FROM (SELECT y.id"), "{out}");
    }

    #[test]
    fn a_select_item_becomes_a_left_lateral_join() {
        let out = rewrite_select("SELECT id, (SELECT max(v) FROM cu WHERE cu.k = ct.k) FROM ct WHERE id > 1 ORDER BY id")
            .unwrap()
            .unwrap();
        assert_eq!(
            out,
            "SELECT id, __cs0.__v AS \"max\" FROM ct LEFT JOIN LATERAL (SELECT max(v) AS __v FROM cu WHERE cu.k = ct.k) __cs0 ON true WHERE id > 1 ORDER BY id"
        );
        assert!(rewrite_select("SELECT id FROM ct").is_none());
        assert_eq!(
            rewrite_select("SELECT k, (SELECT max(v) FROM cu WHERE cu.k = ct.k) FROM ct GROUP BY k").unwrap().unwrap(),
            "SELECT k, __cs0.__v AS \"max\" FROM ct LEFT JOIN LATERAL (SELECT max(v) AS __v FROM cu WHERE cu.k = ct.k) __cs0 ON true GROUP BY k, __cs0.__v"
        );
        // A grouped query evaluates it once per group: the outer columns it
        // reads must be keys (42803 otherwise, as PostgreSQL), and per row
        // in an aggregate's argument, which adds no key.
        assert!(rewrite_select("SELECT d, (SELECT max(v) FROM cu WHERE cu.k = ct.k) FROM ct GROUP BY d").unwrap().is_err());
        assert!(rewrite_select("SELECT count(*), (SELECT max(v) FROM cu WHERE cu.k = ct.k) FROM ct").unwrap().is_err());
        assert_eq!(
            rewrite_select("SELECT d, sum((SELECT max(v) FROM cu WHERE cu.k = ct.k)) FROM ct GROUP BY d").unwrap().unwrap(),
            "SELECT d, sum(__cs0.__v) FROM ct LEFT JOIN LATERAL (SELECT max(v) AS __v FROM cu WHERE cu.k = ct.k) __cs0 ON true GROUP BY d"
        );
        assert!(rewrite_select("SELECT k, (SELECT max(v) FROM cu WHERE cu.k = ct.k) FROM ct GROUP BY k + 1").unwrap().is_err());
        assert!(rewrite_select("SELECT (SELECT v, k FROM cu WHERE cu.k = ct.k) FROM ct").unwrap().is_err());
    }

    #[test]
    fn the_same_subquery_twice_is_one_join() {
        let out = rewrite_select(
            "SELECT id FROM ct WHERE (SELECT min(v) FROM cu WHERE cu.k = ct.k) <> ct.s OR (SELECT min(v) FROM cu WHERE cu.k = ct.k) IS NULL",
        )
        .unwrap()
        .unwrap();
        assert_eq!(
            out,
            "SELECT id FROM ct LEFT JOIN LATERAL (SELECT min(v) AS __v FROM cu WHERE cu.k = ct.k) __cs0 ON true WHERE __cs0.__v <> ct.s OR __cs0.__v IS NULL"
        );
        // Grouped by it once.
        assert_eq!(
            rewrite_select("SELECT k, (SELECT max(v) FROM cu WHERE cu.k = ct.k) a, (SELECT max(v) FROM cu WHERE cu.k = ct.k) b FROM ct GROUP BY k")
                .unwrap()
                .unwrap(),
            "SELECT k, __cs0.__v a, __cs0.__v b FROM ct LEFT JOIN LATERAL (SELECT max(v) AS __v FROM cu WHERE cu.k = ct.k) __cs0 ON true GROUP BY k, __cs0.__v"
        );
        // A call that may answer otherwise each time keeps one join each.
        let out = rewrite_select(
            "SELECT id FROM ct WHERE (SELECT max(v * random()) FROM cu WHERE cu.k = ct.k) > (SELECT max(v * random()) FROM cu WHERE cu.k = ct.k)",
        )
        .unwrap()
        .unwrap();
        assert_eq!(out.matches("LATERAL").count(), 2, "{out}");
    }

    #[test]
    fn aggregates_over_one_from_and_where_share_a_join() {
        let min = "(SELECT min(l2.s) FROM l l2 WHERE l2.k = l1.k)";
        let max = "(SELECT max(l2.s) FROM l l2 WHERE l2.k = l1.k)";
        let sql = format!("SELECT l1.k FROM l l1 WHERE ({min} <> l1.s OR {max} <> l1.s) AND {min} IS NOT NULL");
        let out = rewrite_select(&sql).unwrap().unwrap();
        assert_eq!(
            out,
            "SELECT l1.k FROM l l1 LEFT JOIN LATERAL (SELECT min(l2.s) AS __v, max(l2.s) AS __v2 FROM l l2 WHERE l2.k = l1.k) __cs0 ON true \
             WHERE (__cs0.__v <> l1.s OR __cs0.__v2 <> l1.s) AND __cs0.__v IS NOT NULL"
        );
        // The same relation under the same conditions and more: one read,
        // the further condition a CASE, under the first alias.
        let late = "(SELECT max(l3.s) FROM l l3 WHERE l3.k = l1.k AND l3.r > l3.c)";
        let out = rewrite_select(&format!("SELECT l1.k FROM l l1 WHERE {max} <> l1.s AND {late} <> l1.s")).unwrap().unwrap();
        assert_eq!(
            out,
            "SELECT l1.k FROM l l1 LEFT JOIN LATERAL (SELECT max(l2.s) AS __v, max(CASE WHEN (l2.r > l2.c) THEN l2.s END) AS __v2 \
             FROM l l2 WHERE l2.k = l1.k) __cs0 ON true WHERE __cs0.__v <> l1.s AND __cs0.__v2 <> l1.s"
        );
        let counted = "(SELECT count(*) FROM l AS l3 WHERE l3.k = l1.k AND l3.r > 'a.l3.(')";
        let out = rewrite_select(&format!("SELECT l1.k FROM l l1 WHERE {max} <> l1.s AND {counted} > 0")).unwrap().unwrap();
        assert!(out.contains("count(CASE WHEN (l2.r > 'a.l3.(') THEN 1 END) AS __v2"), "{out}");
        // Fewer conditions than the join made, another relation, one that
        // reads an outer row by the join's alias, or an aggregate that keeps
        // NULLs: another join.
        let out = rewrite_select(&format!("SELECT l1.k FROM l l1 WHERE {late} <> l1.s AND {max} <> l1.s")).unwrap().unwrap();
        assert_eq!(out.matches("LATERAL").count(), 2, "{out}");
        for other in [
            "(SELECT max(l3.s) FROM m l3 WHERE l3.k = l1.k AND l3.r > l3.c)",
            "(SELECT max(l3.s) FROM l l3 WHERE l3.k = l1.k AND l3.r > l2.c)",
            "(SELECT array_agg(l3.s) FROM l l3 WHERE l3.k = l1.k AND l3.r > l3.c)",
            "(SELECT max(l3.s) + 1 FROM l l3 WHERE l3.k = l1.k AND l3.r > l3.c)",
            "(SELECT count(DISTINCT l3.s) FROM l l3 WHERE l3.k = l1.k AND l3.r > l3.c)",
        ] {
            let out = rewrite_select(&format!("SELECT l1.k FROM l l1 WHERE {max} <> l1.s AND {other} IS NOT NULL")).unwrap().unwrap();
            assert_eq!(out.matches("LATERAL").count(), 2, "{other}\n -> {out}");
        }
        // A LIMIT may make it no row: not shared.
        let limited = "(SELECT max(l2.s) FROM l l2 WHERE l2.k = l1.k LIMIT 0)";
        let out = rewrite_select(&format!("SELECT l1.k FROM l l1 WHERE {min} <> l1.s AND {limited} <> l1.s")).unwrap().unwrap();
        assert_eq!(out.matches("LATERAL").count(), 2, "{out}");
    }
}

#[cfg(test)]
mod nested_scope {
    /// A scalar subquery reading a relation that only a query nested in
    /// this one names is that query's: lifted to this one as a LATERAL
    /// join, it failed with "missing FROM-clause entry for table x5"
    /// (protocheck's nested generator, 17 queries over all four protocols).
    #[test]
    fn a_subquery_correlated_with_a_nested_query_stays_there() {
        for sql in [
            "SELECT r2.k FROM (SELECT t1id AS k FROM t2) AS r2 WHERE EXISTS (SELECT 1 FROM (SELECT x5.id AS k, (SELECT MIN(y6.v) FROM t2 AS y6 WHERE y6.t1id = x5.id) AS v FROM t1 AS x5) AS e3 WHERE e3.k = r2.k)",
            "SELECT w.t1id FROM t2 AS w WHERE w.t1id IN (SELECT e3.k FROM (SELECT x5.id AS k, (SELECT MIN(y6.v) FROM t2 AS y6 WHERE y6.t1id = x5.id) AS v FROM t1 AS x5) AS e3)",
            "SELECT w.id FROM t2 AS w WHERE w.v > (SELECT COUNT(*) FROM t1 AS x WHERE x.a = (SELECT MAX(y.v) FROM t2 AS y WHERE y.t1id = x.id))",
        ] {
            let out = super::rewrite_select(sql);
            assert!(
                out.as_ref().is_none_or(|r| r.as_ref().is_ok_and(|t| !t.contains("x5.id) __cs") && !t.contains("= x.id) __cs"))),
                "{sql}\n -> {out:?}"
            );
        }
        // One reading this query's own row from inside a nested query is
        // still this query's.
        let out = super::rewrite_select(
            "SELECT ct.id FROM ct WHERE ct.v > (SELECT COUNT(*) FROM cu WHERE cu.v = (SELECT MAX(cw.v) FROM cw WHERE cw.k = ct.k))",
        );
        assert!(out.as_ref().is_some_and(|r| r.as_ref().is_ok_and(|t| t.contains("LATERAL"))), "{out:?}");
    }
}
