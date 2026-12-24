//! What a correlated subquery is compared with, brought into the one form
//! the passes that run it read (`executor::correlated_in_as_exists`,
//! `executor::correlated_quantified`): a column of a relation of the
//! statement's `FROM`.
//!
//! - an aggregate, `max(b.k) IN (SELECT a.k FROM a WHERE a.id = b.g)` in a
//!   grouped query: the groups are a derived table, and the test is over its
//!   rows ([`over_groups`]);
//! - a subquery, `(SELECT max(…) …) IN (SELECT …)`: joined as the value it is
//!   ([`joined_values`]);
//! - `position(x IN (SELECT …))`, whose `IN` compares nothing: the plain call
//!   ([`plain_position`]);
//! - a subquery with a relation of its own under the outer relation's name
//!   (`FROM t WHERE k IN (SELECT x.k FROM (SELECT * FROM t) x WHERE x.id =
//!   t.id)`): its own takes another name ([`own_names`]).
//!
//! What none of them can say for certain is left as it is written, and
//! refused where it was.

use super::correlated::{plain_column, starts_with_word, value_body, without_subqueries, ALIAS_PREFIX};
use super::distinct_on::{calls_an_aggregate, figure_name, has_word, phrase_end, sort_term, strip_word, AGGREGATES};
use super::executor::{inside_a_subquery, outer_relation_names, outer_relation_names_at, subquery_reads_outer};
use super::lateral;
use super::subquery;
use crate::core::rql::expr::matching_paren;
use crate::core::rql::join::{find_keyword, find_phrase};
use crate::core::sql_scan::{is_identifier_byte, operand_start, quoted_end, split_top_level};

/// More tests of one statement than this are not looked at.
const MAX_TESTS: usize = 64;

/// The derived table of a statement's groups.
const GROUPS: &str = "__gs";

/// The clauses that end a `FROM` list.
const AFTER_FROM: &[&str] =
    &["WHERE", "GROUP", "HAVING", "WINDOW", "ORDER", "LIMIT", "OFFSET", "FETCH", "FOR", "UNION", "INTERSECT", "EXCEPT"];

/// A correlated `x [NOT] IN (SELECT …)` or `x op ANY|ALL (SELECT …)` of the
/// statement's own level: where its operand is.
struct Test {
    start: usize,
    end: usize,
}

/// `sql` in the forms of the module's comment, but for the values that are
/// joined; `None` when it has none.
pub(crate) fn rewrite(sql: &str) -> Option<String> {
    if !subquery::may_nest_select(sql) || !starts_with_word(sql, "SELECT") {
        return None;
    }
    let mut out: Option<String> = None;
    for pass in [own_names as fn(&str) -> Option<String>, plain_position, over_groups] {
        if let Some(text) = pass(out.as_deref().unwrap_or(sql)) {
            out = Some(text);
        }
    }
    out
}

/// The correlated tests of `sql`, in order.
fn correlated_tests(sql: &str) -> Vec<Test> {
    let mut out = Vec::new();
    let reads = |inner: &str, at: usize| subquery_reads_outer(inner, &outer_relation_names_at(sql, at));
    let mut from = 0usize;
    for _ in 0..MAX_TESTS {
        let Some(sub) = sql.get(from..).and_then(subquery::find_in_subquery) else { break };
        let (open, close) = (sub.start + from, sub.end + from);
        from = close.max(from + 1);
        if inside_a_subquery(sql, open) || !reads(sub.inner_sql.trim(), open) {
            continue;
        }
        let Some(before) = without_word(&sql[..open], "IN") else { continue };
        let before = without_word(before, "NOT").unwrap_or(before);
        if let Some(start) = operand_start(sql, before.len()) {
            out.push(Test { start, end: before.len() });
        }
    }
    let mut from = 0usize;
    for _ in 0..MAX_TESTS {
        let Some(Ok(found)) = sql.get(from..).and_then(crate::core::sql_scan::find_quantified_subquery) else { break };
        let start = found.start + from;
        from += found.end;
        if !inside_a_subquery(sql, start) && reads(&found.inner_sql, start) {
            out.push(Test { start, end: start + found.operand.len() });
        }
    }
    out
}

/// `text` without the word `word` it ends with.
fn without_word<'a>(text: &'a str, word: &str) -> Option<&'a str> {
    let t = text.trim_end();
    let cut = t.len().checked_sub(word.len())?;
    let last = t.get(cut..)?;
    let whole = cut == 0 || !is_identifier_byte(t.as_bytes()[cut - 1]);
    (whole && last.eq_ignore_ascii_case(word)).then(|| t[..cut].trim_end())
}

/// Whether the parenthesis at `open` of `text` opens a query.
fn opens_a_query(text: &str, open: usize) -> bool {
    let head = text[open + 1..].trim_start();
    ["SELECT", "WITH", "VALUES"].iter().any(|w| starts_with_word(head, w))
}

/// The top-level `FROM` list of `sql`: from its `FROM` to its end.
fn from_list(sql: &str) -> Option<(usize, usize)> {
    let from = find_keyword(sql, "FROM", 0)?;
    let end = AFTER_FROM.iter().filter_map(|w| find_keyword(sql, w, from + 4)).min().unwrap_or(sql.trim_end().trim_end_matches(';').len());
    Some((from, end))
}

/// Each subquery of the statement that reads an outer relation, where a
/// query further in has a relation of its own that goes by that one's name,
/// with its own under another name. The passes below tell an outer row's
/// column by its relation's name, and took the subquery for one that reads
/// nothing around it.
fn own_names(sql: &str) -> Option<String> {
    let (from, from_end) = from_list(sql)?;
    let mut names: Vec<String> = outer_relation_names(sql);
    names.retain(|n| {
        n.bytes().next().is_some_and(|b| b.is_ascii_lowercase() || b == b'_')
            && n.bytes().all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_')
            && !crate::core::sql_scan::RESERVED_WORDS.iter().any(|w| w.eq_ignore_ascii_case(n))
    });
    names.sort();
    names.dedup();
    let bytes = sql.as_bytes();
    let mut out = String::new();
    let (mut copied, mut i) = (0usize, 0usize);
    while i < bytes.len() {
        if let Some(end) = crate::core::sql_scan::skip_quoted(bytes, i) {
            i = end.max(i + 1);
            continue;
        }
        if i == from {
            i = from_end.max(i + 1);
            continue;
        }
        if bytes[i] == b'(' && opens_a_query(sql, i) {
            let close = matching_paren(sql, i)?;
            let mut body: Option<String> = None;
            for name in &names {
                if let Some(text) = own_name(body.as_deref().unwrap_or(&sql[i + 1..close]), name) {
                    body = Some(text);
                }
            }
            if let Some(body) = body {
                out.push_str(&sql[copied..i + 1]);
                out.push_str(&body);
                copied = close;
            }
            i = close + 1;
            continue;
        }
        i += 1;
    }
    if copied == 0 {
        return None;
    }
    out.push_str(&sql[copied..]);
    Some(out)
}

/// `body` with its own relations that go by `name` under another name, when
/// it reads the outer one of that name too.
fn own_name(body: &str, name: &str) -> Option<String> {
    let named = |text: &str| {
        lateral::qualified_references(text).iter().any(|(q, _)| q.eq_ignore_ascii_case(name))
    };
    if !crate::core::sql_scan::contains_ignore_ascii_case(body, name.as_bytes()) || !named(body) {
        return None;
    }
    let own = format!("__own_{name}");
    // Under a row that has the name already, only what a query further in
    // gives it to is replaced.
    let around = format!("SELECT 1 FROM __none AS {name} WHERE (");
    let replaced = super::cte::replace_relation_references(&format!("{around}{body})"), name, &own);
    let replaced = replaced.strip_prefix(&around)?.strip_suffix(')')?;
    if !replaced.contains(&own) || !named(replaced) {
        return None;
    }
    // A relation is `t AS __own_t` where it goes by its name, and `t x` where
    // it has another.
    let mut out = String::with_capacity(replaced.len() + 16);
    let mut copied = 0usize;
    let mut relation_end: Option<usize> = None;
    for (at, _) in replaced.match_indices(&own) {
        let end = at + own.len();
        let after = &replaced[end..];
        if after.starts_with('.') {
            continue;
        }
        // The alias this gave it before: a statement comes here again once a
        // part of it is written otherwise.
        if relation_end.is_some_and(|last| replaced[last..at].trim().eq_ignore_ascii_case("AS")) {
            continue;
        }
        relation_end = Some(end);
        out.push_str(&replaced[copied..at]);
        out.push_str(name);
        let next = after.trim_start();
        let word = &next[..next.bytes().take_while(|b| is_identifier_byte(*b)).count()];
        let aliased = next.starts_with('"')
            || !word.is_empty() && !lateral::NOT_ALIASES.iter().any(|w| *w != "AS" && w.eq_ignore_ascii_case(word))
                && !word.eq_ignore_ascii_case("TABLESAMPLE");
        if !aliased {
            out.push_str(" AS ");
            out.push_str(&own);
        }
        copied = end;
    }
    out.push_str(&replaced[copied..]);
    (out != body).then_some(out)
}

/// `position(x IN (SELECT …))` as `strpos((SELECT …), x)`: its `IN` was read
/// as a test of a list.
fn plain_position(sql: &str) -> Option<String> {
    if !crate::core::sql_scan::contains_ignore_ascii_case(sql, b"position") {
        return None;
    }
    let mut current = sql.to_string();
    let mut changed = false;
    let mut from = 0usize;
    for _ in 0..MAX_TESTS {
        let Some(sub) = current.get(from..).and_then(subquery::find_in_subquery) else { break };
        let (open, close) = (sub.start + from, sub.end + from);
        from = close.max(from + 1);
        if inside_a_subquery(&current, open) || !subquery_reads_outer(sub.inner_sql.trim(), &outer_relation_names_at(&current, open)) {
            continue;
        }
        // The call whose arguments end with the subquery.
        let Some(sought) = without_word(&current[..open], "IN").map(str::len) else { continue };
        let Some(args_at) = enclosing_paren(&current, sought) else { continue };
        let Some(call) = without_word(&current[..args_at], "position").map(|_| current[..args_at].trim_end().len() - "position".len()) else {
            continue;
        };
        if matching_paren(&current, args_at) != Some(close + current[close..].len() - current[close..].trim_start().len()) {
            continue;
        }
        let Some(end) = matching_paren(&current, args_at).map(|p| p + 1) else { continue };
        let plain = format!("strpos({}, {})", &current[open..close], current[args_at + 1..sought].trim());
        // A whole select item keeps its name.
        let (before, after) = (current[..call].trim_end(), current[end..].trim_start());
        let whole = find_keyword(&current, "FROM", 0).is_some_and(|at| at >= end)
            && (before.ends_with(',') || without_word(before, "SELECT").is_some() || without_word(before, "DISTINCT").is_some())
            && (after.starts_with(',') || starts_with_word(after, "FROM"))
            && crate::core::rql::expr::Nesting::of(&current).top_level(call);
        let plain = if whole { format!("{plain} AS \"position\"") } else { plain };
        current = format!("{}{plain}{}", &current[..call], &current[end..]);
        from = call + plain.len();
        changed = true;
    }
    changed.then_some(current)
}

/// The innermost parenthesis open at `at` of `text`.
fn enclosing_paren(text: &str, at: usize) -> Option<usize> {
    let bytes = text.as_bytes();
    let mut open: Vec<usize> = Vec::new();
    let mut i = 0usize;
    while i < at.min(bytes.len()) {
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
    open.pop()
}

/// The keys and aggregates of a grouped query, as its derived table gives
/// them.
struct Groups<'a> {
    /// Each key's qualifier, if it is written with one, and its column.
    keys: Vec<(Option<String>, String)>,
    aggregates: Vec<String>,
    /// The names of the query's own relations.
    outer: &'a [String],
}

/// A grouped query with an aggregate for the operand of a correlated test,
/// as a query of its groups:
///
/// ```sql
/// SELECT g, max(k) IN (SELECT a.k FROM a WHERE a.id = b.g) FROM b GROUP BY g
/// -- is run as
/// SELECT __gs.__k1 AS "g", __gs.__a1 IN (SELECT a.k FROM a WHERE a.id = __gs.__k1) AS "?column?"
///   FROM (SELECT g AS __k1, max(k) AS __a1 FROM b GROUP BY g) __gs
/// ```
///
/// Its `HAVING` is that query's `WHERE`. Only keys that are columns, and no
/// window: anything read of the groups but their keys and aggregates leaves
/// the statement as it is.
fn over_groups(sql: &str) -> Option<String> {
    let sql = sql.trim().trim_end_matches(';').trim_end();
    let from_at = find_keyword(sql, "FROM", 0)?;
    let group_at = find_phrase(sql, &["GROUP", "BY"], from_at)?;
    if ["UNION", "INTERSECT", "EXCEPT", "WINDOW", "FOR", "INTO"].iter().any(|w| find_keyword(sql, w, 0).is_some()) {
        return None;
    }
    if !correlated_tests(sql).iter().any(|t| calls_an_aggregate(&without_subqueries(&sql[t.start..t.end]))) {
        return None;
    }
    let after_select = strip_word(sql, "SELECT")?;
    let (distinct, list_text) = match strip_word(after_select, "DISTINCT") {
        Some(rest) if strip_word(rest, "ON").is_some() => return None,
        Some(rest) => ("DISTINCT ", rest),
        None => ("", strip_word(after_select, "ALL").unwrap_or(after_select)),
    };
    let list = &sql[sql.len() - list_text.len()..from_at];
    let keys_at = phrase_end(sql, group_at, &["GROUP", "BY"]);
    let clause_end = |from: usize, words: &[&str]| words.iter().filter_map(|w| find_keyword(sql, w, from)).min().unwrap_or(sql.len());
    const TAIL: [&str; 3] = ["LIMIT", "OFFSET", "FETCH"];
    let keys_end = clause_end(keys_at, &["HAVING", "ORDER", TAIL[0], TAIL[1], TAIL[2]]);
    let keys_text = sql[keys_at..keys_end].trim();
    let keys: Option<Vec<(Option<String>, String)>> = split_top_level(keys_text, b',').into_iter().map(|k| plain_column(k.trim())).collect();
    let outer = outer_relation_names(sql);
    let mut groups = Groups { keys: keys?, aggregates: Vec::new(), outer: &outer };
    if groups.keys.is_empty() {
        return None;
    }
    let mut items: Vec<String> = Vec::new();
    let mut labels: Vec<String> = Vec::new();
    for item in split_top_level(list, b',') {
        let (expr, alias) = crate::core::rql::lexer_query::split_alias(item.trim());
        let expr = expr.trim();
        let label = match alias {
            Some(alias) => match alias.trim().strip_prefix('"').and_then(|a| a.strip_suffix('"')) {
                Some(quoted) => quoted.replace("\"\"", "\""),
                None => alias.trim().to_ascii_lowercase(),
            },
            None if !starts_with_word(expr, "CASE") && ["IN", "ANY", "SOME", "ALL"].iter().any(|w| find_keyword(expr, w, 0).is_some()) => {
                "?column?".to_string()
            }
            None => figure_name(expr),
        };
        items.push(format!("{} AS \"{}\"", groups.read(expr)?, label.replace('"', "\"\"")));
        labels.push(label);
    }
    let mut out = String::new();
    if let Some(having) = find_keyword(sql, "HAVING", keys_at) {
        let from = having + "HAVING".len();
        let to = clause_end(from, &["ORDER", TAIL[0], TAIL[1], TAIL[2]]);
        out.push_str(&format!(" WHERE ({})", groups.read(sql[from..to].trim())?));
    }
    let tail_at = clause_end(keys_at, &TAIL);
    if let Some(order) = find_phrase(sql, &["ORDER", "BY"], keys_at) {
        let mut terms: Vec<String> = Vec::new();
        for raw in split_top_level(&sql[phrase_end(sql, order, &["ORDER", "BY"])..tail_at], b',') {
            let (term, modifiers) = sort_term(raw)?;
            let term = term.trim();
            // A position, or an item by its name.
            let named = term.bytes().all(|b| b.is_ascii_digit())
                || matches!(plain_column(term), Some((None, name)) if labels.contains(&name));
            let term = if named { term.to_string() } else { groups.read(term)? };
            terms.push(format!("{term}{modifiers}"));
        }
        out.push_str(&format!(" ORDER BY {}", terms.join(", ")));
    }
    if tail_at < sql.len() {
        out.push(' ');
        out.push_str(&sql[tail_at..]);
    }
    let computed: Vec<String> = split_top_level(keys_text, b',')
        .iter()
        .enumerate()
        .map(|(n, key)| format!("{} AS __k{}", key.trim(), n + 1))
        .chain(groups.aggregates.iter().enumerate().map(|(n, call)| format!("{call} AS __a{}", n + 1)))
        .collect();
    let body = sql[from_at..keys_end].trim();
    Some(format!("SELECT {distinct}{} FROM (SELECT {} {body}) {GROUPS}{out}", items.join(", "), computed.join(", ")))
}

impl Groups<'_> {
    /// The key `qualifier.column` is, as the derived table's column.
    fn key(&self, qualifier: Option<&str>, column: &str) -> Option<String> {
        let mut found = self.keys.iter().enumerate().filter(|(_, (q, c))| {
            c == column && (q.is_none() || qualifier.is_none() || q.as_deref() == qualifier)
        });
        let (n, _) = found.next()?;
        // One of two keys of that name is not told here.
        found.next().is_none().then(|| format!("{GROUPS}.__k{}", n + 1))
    }

    /// `text`, an expression over the groups, over their derived table;
    /// `None` when it reads anything but a key or an aggregate.
    fn read(&mut self, text: &str) -> Option<String> {
        if text == "*" || text.ends_with(".*") || has_word(text, "OVER") || has_word(text, "WITHIN") {
            return None;
        }
        let bytes = text.as_bytes();
        let mut out = String::with_capacity(text.len() + 32);
        let mut i = 0usize;
        while i < bytes.len() {
            let b = bytes[i];
            if b == b'\'' {
                let end = quoted_end(bytes, i, b'\'').max(i + 1);
                out.push_str(&text[i..end]);
                i = end;
                continue;
            }
            if b == b'(' && opens_a_query(text, i) {
                let close = matching_paren(text, i)?;
                out.push('(');
                out.push_str(&self.read_query(&text[i + 1..close])?);
                out.push(')');
                i = close + 1;
                continue;
            }
            if b.is_ascii_digit() {
                let end = i + bytes[i..].iter().take_while(|b| b.is_ascii_alphanumeric() || **b == b'.').count();
                out.push_str(&text[i..end]);
                i = end;
                continue;
            }
            if !(b == b'"' || is_identifier_byte(b)) {
                let ch = text[i..].chars().next()?;
                out.push(ch);
                i += ch.len_utf8();
                continue;
            }
            // `name`, `t.name`, quoted or not.
            let start = i;
            loop {
                if bytes.get(i) == Some(&b'"') {
                    i = quoted_end(bytes, i, b'"').max(i + 1);
                } else {
                    i += bytes[i..].iter().take_while(|b| is_identifier_byte(**b)).count();
                }
                if bytes.get(i) != Some(&b'.') {
                    break;
                }
                i += 1;
            }
            let word = &text[start..i];
            let open = i + text[i..].len() - text[i..].trim_start().len();
            let called = bytes.get(open) == Some(&b'(');
            if called && AGGREGATES.iter().any(|a| a.eq_ignore_ascii_case(word)) {
                let mut end = matching_paren(text, open)? + 1;
                let filter = text[end..].trim_start();
                if starts_with_word(filter, "FILTER") {
                    let at = end + text[end..].find('(')?;
                    end = matching_paren(text, at)? + 1;
                }
                let call = &text[start..end];
                // One over a subquery is folded where the rows are.
                if crate::core::sql_scan::contains_ignore_ascii_case(call, b"select") {
                    return None;
                }
                let n = match self.aggregates.iter().position(|a| a == call) {
                    Some(n) => n,
                    None => {
                        self.aggregates.push(call.to_string());
                        self.aggregates.len() - 1
                    }
                };
                out.push_str(&format!("{GROUPS}.__a{}", n + 1));
                i = end;
                continue;
            }
            let a_type = text[..start].trim_end().ends_with("::");
            let keyword = !word.contains(['.', '"']) && super::outer_columns::KEYWORDS.iter().any(|k| k.eq_ignore_ascii_case(word));
            if called || a_type || keyword {
                out.push_str(word);
                continue;
            }
            let (qualifier, column) = plain_column(word)?;
            out.push_str(&self.key(qualifier.as_deref(), &column)?);
        }
        Some(out)
    }

    /// `inner`, a subquery beside the groups, reading their keys of the
    /// derived table.
    fn read_query(&self, inner: &str) -> Option<String> {
        let mut text = lateral::unquote_plain_qualified(inner);
        let of_the_query = |text: &str| -> Vec<(String, String)> {
            subquery::outer_refs(text).into_iter().filter(|(q, _)| self.outer.iter().any(|o| o.eq_ignore_ascii_case(q))).collect()
        };
        for (qualifier, column) in of_the_query(&text) {
            if lateral::binds_name(&text, &qualifier) {
                return None;
            }
            let key = self.key(Some(&qualifier.to_ascii_lowercase()), &column.to_ascii_lowercase())?;
            text = lateral::substitute(&text, &qualifier, &[column], &[key]);
        }
        of_the_query(&text).is_empty().then_some(text)
    }
}

/// Each correlated test whose operand is a subquery with that subquery
/// joined, and its value for the operand:
///
/// ```sql
/// SELECT id FROM a WHERE (SELECT max(b.k) FROM b WHERE b.g = a.g) IN (SELECT c.k FROM c WHERE c.id = a.id)
/// -- is run as
/// SELECT id FROM a LEFT JOIN LATERAL (SELECT max(b.k) AS __v FROM b WHERE b.g = a.g) __cso0 ON true
///  WHERE __cso0.__v IN (SELECT c.k FROM c WHERE c.id = a.id)
/// ```
///
/// After the tests over columns are read, which tell a bare one by the
/// statement's one relation. Not in a grouped query, whose operand is a
/// value of the group.
pub(crate) fn joined_values(sql: &str) -> Option<String> {
    if !subquery::may_nest_select(sql) || !starts_with_word(sql, "SELECT") {
        return None;
    }
    if ["UNION", "INTERSECT", "EXCEPT", "GROUP", "HAVING"].iter().any(|w| find_keyword(sql, w, 0).is_some())
        || calls_an_aggregate(&without_subqueries(&sql[..find_keyword(sql, "FROM", 0)?]))
    {
        return None;
    }
    let mut current = sql.trim().trim_end_matches(';').trim_end().to_string();
    let mut changed = false;
    for n in 0..8usize {
        let is_a_query = |t: &Test| {
            let operand = &current[t.start..t.end];
            operand.starts_with('(') && starts_with_word(&operand[1..], "SELECT") && matching_paren(operand, 0) == Some(operand.len() - 1)
        };
        let Some(test) = correlated_tests(&current).into_iter().find(is_a_query) else { break };
        let (from, end) = from_list(&current)?;
        if (from..end).contains(&test.start) {
            return None;
        }
        let (body, _) = value_body(&current[test.start + 1..test.end - 1]).ok()?;
        // The subquery's value is no column of a `*`.
        let (named, moved) = match lateral::has_bare_star(&current, from) {
            true => {
                let (named, _) = lateral::named_stars(&current, from, end)?;
                let moved = named.len() - current.len();
                (named, moved)
            }
            false => (current.clone(), 0),
        };
        let list_end = end + moved;
        if moved > 0 && test.start < from {
            return None;
        }
        let shift = moved;
        let (start, stop) = (test.start + shift, test.end + shift);
        let alias = format!("{ALIAS_PREFIX}o{n}");
        let join = format!(" LEFT JOIN LATERAL ({body}) {alias} ON true ");
        let value = format!("{alias}.__v");
        current = if start < list_end {
            format!("{}{value}{}{join}{}", &named[..start], named[stop..list_end].trim_end(), &named[list_end..])
        } else {
            format!("{}{join}{}{value}{}", named[..list_end].trim_end(), &named[list_end..start], &named[stop..])
        };
        changed = true;
    }
    changed.then(|| current.trim_end().to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_aggregate_is_tested_over_the_groups() {
        assert_eq!(
            rewrite("SELECT g, max(k) IN (SELECT a.k FROM a WHERE a.id = b.g) FROM b GROUP BY g ORDER BY g").as_deref(),
            Some(
                "SELECT __gs.__k1 AS \"g\", __gs.__a1 IN (SELECT a.k FROM a WHERE a.id = __gs.__k1) AS \"?column?\" \
                 FROM (SELECT g AS __k1, max(k) AS __a1 FROM b GROUP BY g) __gs ORDER BY g"
            )
        );
        assert_eq!(
            rewrite("SELECT g FROM b GROUP BY g HAVING count(*) > ALL (SELECT a.k FROM a WHERE a.id = b.g) LIMIT 3").as_deref(),
            Some(
                "SELECT __gs.__k1 AS \"g\" FROM (SELECT g AS __k1, count(*) AS __a1 FROM b GROUP BY g) __gs \
                 WHERE (__gs.__a1 > ALL (SELECT a.k FROM a WHERE a.id = __gs.__k1)) LIMIT 3"
            )
        );
        for left in [
            // A column that is no key, a key that is no column, a window.
            "SELECT v, max(k) IN (SELECT a.k FROM a WHERE a.id = b.g) FROM b GROUP BY g",
            "SELECT max(k) IN (SELECT a.k FROM a WHERE a.id = b.v) FROM b GROUP BY g",
            "SELECT max(k) IN (SELECT a.k FROM a WHERE a.id = b.g) FROM b GROUP BY g + 1",
            "SELECT max(k) IN (SELECT a.k FROM a WHERE a.id = b.g), sum(max(k)) OVER () FROM b GROUP BY g",
            // Nothing read around it.
            "SELECT g, max(k) IN (SELECT a.k FROM a) FROM b GROUP BY g",
        ] {
            assert_eq!(rewrite(left), None, "{left}");
        }
    }

    #[test]
    fn a_relation_of_the_outer_ones_name_takes_another() {
        assert_eq!(
            rewrite("SELECT t.id FROM t WHERE t.k IN (SELECT x.k FROM (SELECT * FROM t) x WHERE x.id = t.id)").as_deref(),
            Some("SELECT t.id FROM t WHERE t.k IN (SELECT x.k FROM (SELECT * FROM t AS __own_t) x WHERE x.id = t.id)")
        );
        assert_eq!(
            rewrite("SELECT 1 FROM t WHERE EXISTS (SELECT 1 FROM b WHERE b.i = t.id AND b.k IN (SELECT t.k FROM t WHERE t.id > 1))").as_deref(),
            Some(
                "SELECT 1 FROM t WHERE EXISTS (SELECT 1 FROM b WHERE b.i = t.id AND b.k IN \
                 (SELECT __own_t.k FROM t AS __own_t WHERE __own_t.id > 1))"
            )
        );
        // Once: the rest of a statement may be rewritten after it.
        assert_eq!(rewrite("SELECT t.id FROM t WHERE EXISTS (SELECT 1 FROM t AS __own_t WHERE __own_t.id = t.id)"), None);
        // Its own all through, or the outer one's.
        assert_eq!(rewrite("SELECT t.id FROM t WHERE t.k IN (SELECT t.k FROM t WHERE t.id = 2)"), None);
        assert_eq!(rewrite("SELECT t.id FROM t WHERE t.k IN (SELECT b.k FROM b WHERE b.id = t.id)"), None);
    }

    #[test]
    fn a_position_in_a_subquery_is_a_plain_call() {
        assert_eq!(
            rewrite("SELECT position('a' IN (SELECT max(b.t) FROM b WHERE b.i = a.id)) FROM a").as_deref(),
            Some("SELECT strpos((SELECT max(b.t) FROM b WHERE b.i = a.id), 'a') AS \"position\" FROM a")
        );
        assert_eq!(rewrite("SELECT position('a' IN (SELECT max(b.t) FROM b)) FROM a"), None);
    }

    #[test]
    fn a_subquery_that_is_tested_is_joined() {
        assert_eq!(
            joined_values("SELECT id FROM a WHERE (SELECT max(b.k) FROM b) NOT IN (SELECT c.k FROM c WHERE c.i = a.id)").as_deref(),
            Some(
                "SELECT id FROM a LEFT JOIN LATERAL (SELECT max(b.k) AS __v FROM b) __cso0 ON true \
                 WHERE __cso0.__v NOT IN (SELECT c.k FROM c WHERE c.i = a.id)"
            )
        );
        assert_eq!(joined_values("SELECT id FROM a WHERE a.k IN (SELECT c.k FROM c WHERE c.i = a.id)"), None);
    }
}
