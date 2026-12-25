//! What a correlated subquery is compared with, brought into the one form
//! the passes that run it read (`executor::correlated_in_as_exists`,
//! `executor::correlated_quantified`): a column of a relation of the
//! statement's `FROM`.
//!
//! - an aggregate, `max(b.k) IN (SELECT a.k FROM a WHERE a.id = b.g)` in a
//!   grouped query: the groups are a derived table, and the test is over its
//!   rows ([`over_groups`]);
//! - a window, `rank() OVER (…) IN (SELECT …)`: the same, over the rows with
//!   the window's value ([`over_windows`]);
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
    for pass in [own_names as fn(&str) -> Option<String>, plain_position, over_groups, over_windows] {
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

/// The subqueries of the statement's own level that read an outer relation,
/// with their parentheses; those of the `FROM` list left out.
fn correlated_queries(sql: &str, from_list: (usize, usize)) -> Vec<(usize, usize)> {
    let bytes = sql.as_bytes();
    let mut out = Vec::new();
    let mut i = 0usize;
    while i < bytes.len() && out.len() < MAX_TESTS {
        if let Some(end) = crate::core::sql_scan::skip_quoted(bytes, i) {
            i = end.max(i + 1);
        } else if i == from_list.0 {
            i = from_list.1.max(i + 1);
        } else if bytes[i] == b'(' && opens_a_query(sql, i) {
            let Some(close) = matching_paren(sql, i) else { break };
            if subquery_reads_outer(sql[i + 1..close].trim(), &outer_relation_names_at(sql, i)) {
                out.push((i, close + 1));
            }
            i = close + 1;
        } else {
            i += 1;
        }
    }
    out
}

/// Whether the subquery at `open` is read as a value, and not tested by an
/// `IN`, an `EXISTS` or a quantifier.
fn is_a_value(sql: &str, open: usize) -> bool {
    !["IN", "EXISTS", "ANY", "SOME", "ALL", "ARRAY"].iter().any(|w| without_word(&sql[..open], w).is_some())
}

/// The name a select item has, and the item without its alias.
fn item_label(item: &str) -> (&str, String) {
    let item = item.trim();
    let (expr, alias) = crate::core::rql::lexer_query::split_alias(item);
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
    (expr, label)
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
    named_in_queries(sql, &names, Some((from, from_end)))
}

/// [`own_names`] of an `UPDATE` or a `DELETE`, whose outer relation is the one
/// it writes: `UPDATE t … WHERE (SELECT t.id = r.m FROM (SELECT max(id) m FROM
/// t) r)` was "missing FROM-clause entry for table t".
pub(super) fn own_names_in_write(sql: &str, delete: bool) -> Option<String> {
    use super::whole_rows::{Kind, Text};
    if !crate::core::sql_scan::contains_ignore_ascii_case(sql, b"select") {
        return None;
    }
    let t = Text::new(sql)?;
    let mut at = if delete { 2 } else { 1 };
    at += usize::from(t.is(at, "ONLY"));
    let mut past = at + 1;
    while t.kind(past) == Some(Kind::Dot) {
        (at, past) = (past + 1, past + 2);
    }
    past += usize::from(t.is(past, "AS"));
    let aliased = matches!(t.kind(past), Some(Kind::Word | Kind::Quoted)) && !t.is_any(past, &["SET", "WHERE", "USING", "RETURNING"]);
    let name = t.name(if aliased { past } else { at })?;
    let plain = name.bytes().next().is_some_and(|b| b.is_ascii_lowercase() || b == b'_')
        && name.bytes().all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_')
        && !crate::core::sql_scan::RESERVED_WORDS.iter().any(|w| w.eq_ignore_ascii_case(&name));
    if !plain { None } else { named_in_queries(sql, &[name], None) }
}

/// The queries in parentheses in `sql`, those of its `FROM` list aside, each
/// with its own relations called by one of `names` under another ([`own_name`]).
fn named_in_queries(sql: &str, names: &[String], from_list: Option<(usize, usize)>) -> Option<String> {
    let bytes = sql.as_bytes();
    let mut out = String::new();
    let (mut copied, mut i) = (0usize, 0usize);
    while i < bytes.len() {
        if let Some(end) = crate::core::sql_scan::skip_quoted(bytes, i) {
            i = end.max(i + 1);
            continue;
        }
        if let Some((_, end)) = from_list.filter(|(from, _)| i == *from) {
            i = end.max(i + 1);
            continue;
        }
        if bytes[i] == b'(' && opens_a_query(sql, i) {
            let close = matching_paren(sql, i)?;
            let mut body: Option<String> = None;
            for name in names {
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
    let aliased = own_alias(body, name);
    own_relation(aliased.as_deref().unwrap_or(body), name).or(aliased)
}

/// [`own_name`] for a relation that `name` is the alias of (`FROM b t`).
fn own_alias(body: &str, name: &str) -> Option<String> {
    use super::whole_rows::{Kind, Text, with_edits};
    if !crate::core::sql_scan::contains_ignore_ascii_case(body, name.as_bytes()) {
        return None;
    }
    let t = Text::new(body)?;
    let named = |i: usize| t.name(i).is_some_and(|n| n == *name);
    // The aliases called so of the FROM list of the query `lo..hi`, and
    // whether a table of it is.
    let aliases = |lo: usize, hi: usize| -> (Vec<usize>, bool) {
        let mut found = (Vec::new(), false);
        let Some(from) = t.find(lo, hi, &["FROM"]) else { return found };
        let end = t.find(from, hi, AFTER_FROM).unwrap_or(hi);
        let mut opens = true;
        let mut i = from + 1;
        while i < end {
            if t.kind(i) == Some(Kind::Comma) || t.is(i, "JOIN") {
                opens = true;
            } else if opens && !t.is_any(i, &["LATERAL", "ONLY"]) {
                opens = false;
                let mut past = t.next(i);
                while t.text(past) == "." && past + 1 < end {
                    past += 2;
                }
                // (A function's arguments.)
                if past > i && !t.paren(i) && t.paren(past) {
                    past = t.next(past);
                }
                let last = past - 1;
                if t.is(past, "AS") {
                    past += 1;
                }
                if past < end && named(past) {
                    found.0.push(past);
                } else if named(last) && (past >= end || t.is_any(past, lateral::NOT_ALIASES) || t.kind(past) == Some(Kind::Comma)) {
                    found.1 = true;
                }
                i = past;
                if past < end && t.kind(past) != Some(Kind::Comma) && !t.is(past, "JOIN") {
                    i = t.next(past);
                }
                continue;
            }
            i = t.next(i);
        }
        found
    };
    const SETS: &[&str] = &["UNION", "INTERSECT", "EXCEPT"];
    // The branches of the query `lo..hi`.
    let branches = |lo: usize, hi: usize| {
        let mut out = Vec::new();
        let mut lo = lo;
        while lo < hi {
            let end = t.find(lo, hi, SETS).unwrap_or(hi);
            out.push((lo, end));
            lo = end + 1;
        }
        out
    };
    // Its own all through: there is no outer one to be told from.
    if branches(0, t.t.len()).into_iter().any(|(lo, hi)| !aliases(lo, hi).0.is_empty()) {
        return None;
    }
    let mut edits: Vec<(usize, usize, String)> = Vec::new();
    // The queries with a relation of that name, and whether by an alias.
    let mut scopes: Vec<(usize, usize, bool)> = Vec::new();
    for open in (0..t.t.len()).filter(|&i| t.paren(i) && t.is(i + 1, "SELECT")) {
        for (lo, hi) in branches(open + 1, t.t[open].mate) {
            let (own, of_a_table) = aliases(lo, hi);
            if of_a_table || !own.is_empty() {
                scopes.push((lo, hi, !of_a_table));
            }
            edits.extend(own.into_iter().map(|i| (t.t[i].start, t.t[i].end, format!("__own_{name}"))));
        }
    }
    if edits.is_empty() {
        return None;
    }
    let mut outer = false;
    for i in (0..t.t.len()).filter(|&i| named(i) && !(i > 0 && t.text(i - 1) == ".")) {
        if edits.iter().any(|e| e.0 == t.t[i].start) {
            continue;
        }
        // The innermost of them is the one that is read.
        let own = scopes.iter().filter(|(lo, hi, _)| (*lo..*hi).contains(&i)).max_by_key(|s| s.0).map(|s| s.2);
        match own {
            Some(true) if t.text(i + 1) == "." => edits.push((t.t[i].start, t.t[i].end, format!("__own_{name}"))),
            // A row as a value, or a column called so.
            Some(true) => return None,
            Some(false) => {}
            None => outer |= t.text(i + 1) == ".",
        }
    }
    outer.then(|| with_edits(body, edits))
}

fn own_relation(body: &str, name: &str) -> Option<String> {
    let named = |text: &str| {
        lateral::qualified_references(text).iter().any(|(q, _)| q.eq_ignore_ascii_case(name))
    };
    if !crate::core::sql_scan::contains_ignore_ascii_case(body, name.as_bytes()) || !named(body) {
        return None;
    }
    let own = format!("__own_{name}");
    // What is replaced here, told from an alias `own` that is there already:
    // `own_alias` gave it, or an earlier turn of this.
    let mark = format!("__was_{name}");
    // Under a row that has the name already, only what a query further in
    // gives it to is replaced.
    let around = format!("SELECT 1 FROM __none AS {name} WHERE (");
    let replaced = super::cte::replace_relation_references(&format!("{around}{body})"), name, &mark);
    let replaced = replaced.strip_prefix(&around)?.strip_suffix(')')?;
    if !replaced.contains(&mark) || !named(replaced) {
        return None;
    }
    // A relation is `t AS __own_t` where it goes by its name, and `t x` where
    // it has another.
    let mut out = String::with_capacity(replaced.len() + 16);
    let mut copied = 0usize;
    for (at, _) in replaced.match_indices(&mark) {
        let end = at + mark.len();
        let after = &replaced[end..];
        out.push_str(&replaced[copied..at]);
        copied = end;
        if after.starts_with('.') {
            out.push_str(&own);
            continue;
        }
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

/// A grouping key: the qualifier, if it is written with one, and the column
/// it is, or `None` for an expression; and its text.
type Key<'a> = (Option<(Option<String>, String)>, &'a str);

/// The keys and aggregates of a grouped query, as its derived table gives
/// them.
struct Groups<'a> {
    keys: Vec<Key<'a>>,
    aggregates: Vec<String>,
    /// The names of the query's own relations.
    outer: &'a [String],
}

/// A grouped query with a correlated subquery beside its groups, compared
/// with an aggregate or in its `HAVING`, as a query of its groups:
///
/// ```sql
/// SELECT g, max(k) IN (SELECT a.k FROM a WHERE a.id = b.g) FROM b GROUP BY g
/// -- is run as
/// SELECT __gs.__k1 AS "g", __gs.__a1 IN (SELECT a.k FROM a WHERE a.id = __gs.__k1) AS "?column?"
///   FROM (SELECT g AS __k1, max(k) AS __a1 FROM b GROUP BY g) __gs
/// ```
///
/// Its `HAVING` is that query's `WHERE`, and its windows are over the groups.
/// Anything read of the groups but their keys and aggregates leaves the
/// statement as it is.
fn over_groups(sql: &str) -> Option<String> {
    let sql = sql.trim().trim_end_matches(';').trim_end();
    let from_at = find_keyword(sql, "FROM", 0)?;
    let group_at = find_phrase(sql, &["GROUP", "BY"], from_at)?;
    if ["UNION", "INTERSECT", "EXCEPT", "WINDOW", "FOR", "INTO"].iter().any(|w| find_keyword(sql, w, 0).is_some()) {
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
    let keys: Vec<Key<'_>> = split_top_level(keys_text, b',').into_iter().map(|k| (plain_column(k.trim()), k.trim())).collect();
    // A position, a set of keys and a key over a subquery are not read here.
    if keys.is_empty()
        || keys.iter().any(|(column, text)| {
            column.is_none()
                && (text.starts_with('(')
                    || text.bytes().all(|b| b.is_ascii_digit())
                    || ["ROLLUP", "CUBE", "SETS", "DISTINCT", "ALL"].iter().any(|w| has_word(text, w))
                    || crate::core::sql_scan::contains_ignore_ascii_case(text, b"select"))
        })
        || !reads_groups(sql, (from_at, group_at), keys.iter().any(|k| k.0.is_none()))
    {
        return None;
    }
    let outer = outer_relation_names(sql);
    let mut groups = Groups { keys, aggregates: Vec::new(), outer: &outer };
    let mut items: Vec<String> = Vec::new();
    let mut labels: Vec<String> = Vec::new();
    for item in split_top_level(list, b',') {
        let (expr, label) = item_label(item);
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

/// Whether the grouped query `sql` reads a correlated subquery beside its
/// groups in a way the passes over plain relations do not take. `rows` is
/// what is read before there are groups: the `FROM` list and the `WHERE`.
fn reads_groups(sql: &str, rows: (usize, usize), computed_keys: bool) -> bool {
    let beside: Vec<(usize, usize)> = correlated_queries(sql, rows);
    if beside.is_empty() {
        return false;
    }
    if correlated_tests(sql).iter().any(|t| !(rows.0..rows.1).contains(&t.start)) {
        return true;
    }
    if let Some(having) = find_keyword(sql, "HAVING", rows.1) {
        let end = AFTER_FROM[3..].iter().filter_map(|w| find_keyword(sql, w, having)).min().unwrap_or(sql.len());
        if beside.iter().any(|q| (having..end).contains(&q.0)) && calls_an_aggregate(&without_subqueries(&sql[having..end])) {
            return true;
        }
    }
    if find_phrase(sql, &["ORDER", "BY"], rows.1).is_some_and(|order| beside.iter().any(|q| q.0 > order)) {
        return true;
    }
    let mut listed = beside.iter().filter(|q| q.0 < rows.0).peekable();
    if listed.peek().is_none() || computed_keys || find_keyword(&sql[..rows.0], "OVER", 0).is_some() {
        return listed.peek().is_some();
    }
    // A whole item is joined to the groups by its key.
    let list = strip_word(sql, "SELECT").unwrap_or(sql);
    let list = ["DISTINCT", "ALL"].iter().find_map(|w| strip_word(list, w)).unwrap_or(list);
    let list_at = sql.len() - list.len();
    let whole = |expr: &str| expr.starts_with('(') && matching_paren(expr, 0) == Some(expr.len() - 1);
    let whole: Vec<(usize, usize)> = split_top_level(&sql[list_at.min(rows.0)..rows.0], b',')
        .into_iter()
        .map(|item| item_label(item).0)
        .filter(|expr| whole(expr))
        .map(|expr| offset_in(sql, expr))
        .collect();
    listed.any(|q| is_a_value(sql, q.0) && !whole.contains(q))
}

/// Where `part`, a slice of `text`, stands in it.
fn offset_in(text: &str, part: &str) -> (usize, usize) {
    let start = part.as_ptr() as usize - text.as_ptr() as usize;
    (start, start + part.len())
}

/// A query with a window beside a correlated subquery it is compared with,
/// or one that calls an aggregate over a window, as a query of the rows with
/// the windows' values:
///
/// ```sql
/// SELECT id, rank() OVER (ORDER BY v) IN (SELECT a.k FROM a WHERE a.id = b.id) FROM b WHERE v > 1
/// -- is run as
/// SELECT id, b.__w1 IN (SELECT a.k FROM a WHERE a.id = b.id) AS "?column?"
///   FROM (SELECT b.*, rank() OVER (ORDER BY v) AS __w1 FROM b WHERE v > 1) b
/// ```
///
/// Of one relation, and with no `*`, which would show the values.
fn over_windows(sql: &str) -> Option<String> {
    let sql = sql.trim().trim_end_matches(';').trim_end();
    let (from, end) = from_list(sql)?;
    find_keyword(sql, "OVER", 0)?;
    const OTHERS: &[&str] = &["UNION", "INTERSECT", "EXCEPT", "GROUP", "HAVING", "WINDOW", "FOR", "INTO"];
    if OTHERS.iter().any(|w| find_keyword(sql, w, 0).is_some()) || lateral::has_bare_star(sql, from) {
        return None;
    }
    let order = find_phrase(sql, &["ORDER", "BY"], end);
    let tail_at = AFTER_FROM[4..].iter().filter_map(|w| find_keyword(sql, w, end)).min().unwrap_or(sql.len());
    let calls: Vec<(usize, usize)> = super::window::window_calls(sql)
        .into_iter()
        .filter(|c| (c.0 < from || order.is_some_and(|o| c.0 > o)) && !inside_a_subquery(sql, c.0))
        .collect();
    // One over a subquery is computed where the rows are.
    if calls.is_empty() || calls.iter().any(|c| crate::core::sql_scan::contains_ignore_ascii_case(&sql[c.0..c.1], b"select")) {
        return None;
    }
    let in_a_window = |t: &Test| calls.iter().any(|c| t.start <= c.0 && c.1 <= t.end);
    let beside = || {
        calls.iter().any(|c| calls_an_aggregate(&sql[c.0..c.1]))
            && !correlated_queries(sql, (from, order.unwrap_or(tail_at))).is_empty()
    };
    if !correlated_tests(sql).iter().any(in_a_window) && !beside() {
        return None;
    }
    // `t`, `t a`, `t AS a` or `(SELECT …) a`.
    let relation = sql[from + "FROM".len()..end].trim();
    let (table, named) = match relation.starts_with('(') {
        true => relation.split_at(matching_paren(relation, 0)? + 1),
        false => relation.split_at(relation.find(|c: char| c.is_ascii_whitespace()).unwrap_or(relation.len())),
    };
    let named = named.trim();
    let named = strip_word(named, "AS").unwrap_or(named).trim();
    let alias = match named {
        "" => table.rsplit('.').next()?,
        _ => named,
    };
    if !matches!(plain_column(alias), Some((None, _))) || has_word(table, "ONLY") {
        return None;
    }
    let valued = |lo: usize, hi: usize| -> String {
        let edits = calls.iter().enumerate().filter(|(_, c)| lo <= c.0 && c.1 <= hi);
        let edits = edits.map(|(n, c)| (c.0 - lo, c.1 - lo, format!("{alias}.__w{}", n + 1))).collect();
        super::whole_rows::with_edits(&sql[lo..hi], edits)
    };
    let list_at = sql.len() - strip_word(sql, "SELECT")?.len();
    let list_at = match strip_word(&sql[list_at..], "DISTINCT") {
        Some(rest) if strip_word(rest, "ON").is_some() => return None,
        None if strip_word(&sql[list_at..], "ALL").is_some() => return None,
        Some(rest) => sql.len() - rest.len(),
        None => list_at,
    };
    let mut items: Vec<String> = Vec::new();
    for item in split_top_level(&sql[list_at..from], b',') {
        let (start, stop) = offset_in(sql, item);
        if item.ends_with(".*") {
            return None;
        }
        let text = valued(start, stop);
        items.push(match text == item {
            true => text,
            false => {
                let label = item_label(item).1;
                let (expr, _) = item_label(&text);
                format!("{expr} AS \"{}\"", label.replace('"', "\"\""))
            }
        });
    }
    let list = items.join(", ");
    // An aggregate that is no window folds the rows.
    if calls_an_aggregate(&without_subqueries(&list)) {
        return None;
    }
    let windows: Vec<String> =
        calls.iter().enumerate().map(|(n, c)| format!("{} AS __w{}", &sql[c.0..c.1], n + 1)).collect();
    let rows_end = order.unwrap_or(tail_at);
    Some(
        format!(
            "{}{list} FROM (SELECT {alias}.*, {} FROM {relation} {}) {alias} {}",
            &sql[..list_at],
            windows.join(", "),
            sql[end..rows_end].trim(),
            valued(rows_end, sql.len())
        )
        .trim_end()
        .to_string(),
    )
}

impl Groups<'_> {
    /// The key `qualifier.column` is, as the derived table's column.
    fn key(&self, qualifier: Option<&str>, column: &str) -> Option<String> {
        let mut found = self.keys.iter().enumerate().filter(|(_, (key, _))| {
            key.as_ref().is_some_and(|(q, c)| c == column && (q.is_none() || qualifier.is_none() || q.as_deref() == qualifier))
        });
        let (n, _) = found.next()?;
        // One of two keys of that name is not told here.
        found.next().is_none().then(|| format!("{GROUPS}.__k{}", n + 1))
    }

    /// `text`, an expression over the groups, over their derived table;
    /// `None` when it reads anything but a key or an aggregate.
    fn read(&mut self, text: &str) -> Option<String> {
        if text == "*" || text.ends_with(".*") || has_word(text, "WITHIN") {
            return None;
        }
        let bytes = text.as_bytes();
        let mut out = String::with_capacity(text.len() + 32);
        let mut i = 0usize;
        while i < bytes.len() {
            let b = bytes[i];
            let computed = self.keys.iter().enumerate().filter(|(_, (column, _))| column.is_none());
            let starts = i == 0 || !is_identifier_byte(bytes[i - 1]) && !matches!(bytes[i - 1], b'.' | b'"');
            if let Some((n, end)) = computed.filter(|_| starts).find_map(|(n, (_, key))| Some((n, super::grouped_select::key_at(text, i, key)?))) {
                out.push_str(&format!("{GROUPS}.__k{}", n + 1));
                i = end;
                continue;
            }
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
                // An aggregate over a window folds the groups' rows.
                if starts_with_word(&text[end..], "OVER") {
                    out.push_str(word);
                    continue;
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

/// Where a subquery read as a value stands in `operand`: all of it, or a
/// part of its arithmetic. None of a `CASE` or a call, which may not read it.
fn value_in(operand: &str) -> Option<(usize, usize)> {
    let bytes = operand.as_bytes();
    let mut i = 0usize;
    while i < bytes.len() {
        if let Some(end) = crate::core::sql_scan::skip_quoted(bytes, i) {
            i = end.max(i + 1);
            continue;
        }
        if bytes[i] == b'(' {
            let before = operand[..i].trim_end();
            let word = before.len() - before.bytes().rev().take_while(|b| is_identifier_byte(*b)).count();
            // A call, `EXISTS (…)`, `ARRAY (…)`.
            if word < before.len() || before.ends_with('"') {
                return None;
            }
            if starts_with_word(operand[i + 1..].trim_start(), "SELECT") {
                return Some((i, matching_paren(operand, i)? + 1));
            }
        }
        if bytes[i].eq_ignore_ascii_case(&b'c') && starts_with_word(&operand[i..], "CASE") && (i == 0 || !is_identifier_byte(bytes[i - 1])) {
            return None;
        }
        i += 1;
    }
    None
}

/// Each correlated test whose operand is a subquery, or holds one in its
/// arithmetic, with that subquery joined, and its value for the operand:
///
/// ```sql
/// SELECT id FROM a WHERE (SELECT max(b.k) FROM b WHERE b.g = a.g) IN (SELECT c.k FROM c WHERE c.id = a.id)
/// -- is run as
/// SELECT id FROM a LEFT JOIN LATERAL (SELECT max(b.k) AS __v FROM b WHERE b.g = a.g) __cso0 ON true
///  WHERE __cso0.__v IN (SELECT c.k FROM c WHERE c.id = a.id)
/// ```
///
/// After the tests over columns are read, which tell a bare one by the
/// statement's one relation. In a grouped query only in its `WHERE`: any
/// other operand is a value of the group.
pub(crate) fn joined_values(sql: &str) -> Option<String> {
    if !subquery::may_nest_select(sql) || !starts_with_word(sql, "SELECT") {
        return None;
    }
    if ["UNION", "INTERSECT", "EXCEPT"].iter().any(|w| find_keyword(sql, w, 0).is_some()) {
        return None;
    }
    // Of a grouped query only the tests of its rows.
    let grouped = ["GROUP", "HAVING"].iter().any(|w| find_keyword(sql, w, 0).is_some())
        || calls_an_aggregate(&without_subqueries(&sql[..find_keyword(sql, "FROM", 0)?]));
    let mut current = sql.trim().trim_end_matches(';').trim_end().to_string();
    let mut changed = false;
    for n in 0..8usize {
        let found = |text: &str| {
            let rows = match grouped {
                true => find_keyword(text, "WHERE", 0).map(|at| {
                    let end = AFTER_FROM[1..].iter().filter_map(|w| find_keyword(text, w, at)).min();
                    at..end.unwrap_or(text.len())
                }),
                false => Some(0..text.len()),
            }?;
            correlated_tests(text)
                .into_iter()
                .filter(|t| rows.contains(&t.start))
                .find_map(|t| value_in(&text[t.start..t.end]).map(|(lo, hi)| Test { start: t.start + lo, end: t.start + hi }))
        };
        let Some(mut test) = found(&current) else { break };
        let (mut from, mut end) = from_list(&current)?;
        if (from..end).contains(&test.start) {
            return None;
        }
        // The subquery's value is no column of a `*`.
        if lateral::has_bare_star(&current, from) {
            current = lateral::named_stars(&current, from, end)?.0;
            test = found(&current)?;
            (from, end) = from_list(&current)?;
            if lateral::has_bare_star(&current, from) {
                return None;
            }
        }
        let (body, _) = value_body(&current[test.start + 1..test.end - 1]).ok()?;
        let alias = format!("{ALIAS_PREFIX}o{n}");
        let join = format!(" LEFT JOIN LATERAL ({body}) {alias} ON true ");
        let value = format!("{alias}.__v");
        current = if test.start < end {
            format!(
                "{}{value}{}{join}{}",
                &current[..test.start],
                current[test.end..end].trim_end(),
                &current[end..]
            )
        } else {
            format!(
                "{}{join}{}{value}{}",
                current[..end].trim_end(),
                &current[end..test.start],
                &current[test.end..]
            )
        };
        changed = true;
    }
    changed.then(|| current.trim_end().to_string())
}

/// A `FROM` list without the values [`joined_values`] put at its end.
pub(super) fn without_joined_values(list: &str) -> &str {
    let Some(at) = find_phrase(list, &["LEFT", "JOIN", "LATERAL"], 0) else { return list };
    let mut rest = list[at..].trim();
    while !rest.is_empty() {
        let next = rest.strip_prefix("LEFT JOIN LATERAL ").and_then(|join| {
            let close = matching_paren(join, 0)?;
            let alias = join[close + 1..].trim_start().strip_prefix(ALIAS_PREFIX)?.strip_prefix('o')?;
            alias.trim_start_matches(|c: char| c.is_ascii_digit()).strip_prefix(" ON true")
        });
        let Some(next) = next else { return list };
        rest = next.trim_start();
    }
    &list[..at]
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Breaks when a test beside a window or in a `HAVING` stays as written.
    #[test]
    fn a_writes_own_relation_is_told_from_one_a_subquery_reads() {
        let write = |sql: &str, delete: bool| super::own_names_in_write(sql, delete);
        assert_eq!(
            write("UPDATE t SET a = 1 WHERE (SELECT t.id = r.m FROM (SELECT max(id) m FROM t) r)", false).as_deref(),
            Some("UPDATE t SET a = 1 WHERE (SELECT t.id = r.m FROM (SELECT max(id) m FROM t AS __own_t) r)")
        );
        assert_eq!(
            write("DELETE FROM t WHERE (SELECT t.id = r.m FROM (SELECT max(id) m FROM t) r)", true).as_deref(),
            Some("DELETE FROM t WHERE (SELECT t.id = r.m FROM (SELECT max(id) m FROM t AS __own_t) r)")
        );
        for (sql, delete) in [
            ("UPDATE t q SET a = 1 WHERE (SELECT q.id = r.m FROM (SELECT max(id) m FROM t) r)", false),
            ("UPDATE t SET a = 1 WHERE id = (SELECT max(id) FROM t)", false),
            ("DELETE FROM t WHERE id IN (SELECT t.id FROM t)", true),
        ] {
            assert_eq!(write(sql, delete), None, "{sql}");
        }
    }

    #[test]
    fn a_window_or_a_having_is_read_of_a_derived_table() {
        assert_eq!(
            rewrite("SELECT id, rank() OVER (ORDER BY v) IN (SELECT a.k FROM a WHERE a.id = b.id) FROM b WHERE v > 1 ORDER BY id").as_deref(),
            Some(
                "SELECT id, b.__w1 IN (SELECT a.k FROM a WHERE a.id = b.id) AS \"?column?\" FROM \
                 (SELECT b.*, rank() OVER (ORDER BY v) AS __w1 FROM b WHERE v > 1) b ORDER BY id"
            )
        );
        assert_eq!(
            rewrite("SELECT g, count(*) FROM b GROUP BY g HAVING sum(v) > (SELECT sum(a.k) FROM a WHERE a.id = b.g) OR g = 2").as_deref(),
            Some(
                "SELECT __gs.__k1 AS \"g\", __gs.__a1 AS \"count\" FROM (SELECT g AS __k1, count(*) AS __a1, sum(v) AS __a2 \
                 FROM b GROUP BY g) __gs WHERE (__gs.__a2 > (SELECT sum(a.k) FROM a WHERE a.id = __gs.__k1) OR __gs.__k1 = 2)"
            )
        );
        assert_eq!(
            rewrite("SELECT g % 2 AS k, max(id) IN (SELECT a.k FROM a WHERE a.id = b.h) AS x FROM b GROUP BY h, g % 2").as_deref(),
            Some(
                "SELECT __gs.__k2 AS \"k\", __gs.__a1 IN (SELECT a.k FROM a WHERE a.id = __gs.__k1) AS \"x\" \
                 FROM (SELECT h AS __k1, g % 2 AS __k2, max(id) AS __a1 FROM b GROUP BY h, g % 2) __gs"
            )
        );
        // The value of a `*` would be shown; a column that is no key is not read.
        assert_eq!(rewrite("SELECT *, rank() OVER (ORDER BY v) IN (SELECT a.k FROM a WHERE a.id = b.id) FROM b"), None);
        assert_eq!(rewrite("SELECT g % 2, max(id) IN (SELECT a.k FROM a WHERE a.id = b.g) FROM b GROUP BY g % 2"), None);
        // A window or a value that nothing correlated is beside.
        assert_eq!(rewrite("SELECT g, sum(v) OVER (ORDER BY id) FROM b WHERE v IN (SELECT a.k FROM a)"), None);
        assert_eq!(rewrite("SELECT g, (SELECT max(a.k) FROM a WHERE a.id = b.g) FROM b GROUP BY g"), None);
    }

    /// Breaks when a value in an operand's arithmetic is left there.
    #[test]
    fn a_value_in_arithmetic_is_joined() {
        assert_eq!(
            joined_values("SELECT id FROM a WHERE v - (SELECT max(b.k) FROM b WHERE b.g = a.g) IN (SELECT c.k FROM c WHERE c.id = a.id)").as_deref(),
            Some(
                "SELECT id FROM a LEFT JOIN LATERAL (SELECT max(b.k) AS __v FROM b WHERE b.g = a.g) __cso0 ON true \
                 WHERE v - __cso0.__v IN (SELECT c.k FROM c WHERE c.id = a.id)"
            )
        );
        // The statement's one relation is still its one, whose the bare `v` is.
        let joined = joined_values("SELECT id FROM a WHERE v - (SELECT max(b.k) FROM b WHERE b.g = a.g) IN (SELECT c.k FROM c WHERE c.id = a.id)").unwrap();
        assert_eq!(
            crate::core::rql::executor::correlated_in_as_exists(&joined).as_deref(),
            Some(
                "SELECT id FROM a LEFT JOIN LATERAL (SELECT max(b.k) AS __v FROM b WHERE b.g = a.g) __cso0 ON true \
                 WHERE EXISTS (SELECT 1 FROM c WHERE (c.id = a.id) AND ((c.k) = (a.v - __cso0.__v)))"
            )
        );
        assert_eq!(without_joined_values(" a LEFT JOIN LATERAL (SELECT 1) b ON true "), " a LEFT JOIN LATERAL (SELECT 1) b ON true ");
        // A CASE and a call may not read it.
        assert_eq!(value_in("CASE WHEN a THEN (SELECT 1) END"), None);
        assert_eq!(value_in("coalesce(a, (SELECT 1))"), None);
        assert_eq!(value_in("é + (SELECT 1)"), Some((5, 15)));
    }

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
            // A column that is no key, a key that is no column.
            "SELECT v, max(k) IN (SELECT a.k FROM a WHERE a.id = b.g) FROM b GROUP BY g",
            "SELECT max(k) IN (SELECT a.k FROM a WHERE a.id = b.v) FROM b GROUP BY g",
            "SELECT max(k) IN (SELECT a.k FROM a WHERE a.id = b.g) FROM b GROUP BY g + 1",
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
        assert_eq!(
            rewrite("SELECT t.id FROM t WHERE EXISTS (SELECT 1 FROM b WHERE b.i = t.id AND EXISTS (SELECT 1 FROM b AS t WHERE t.i = b.i AND t.k > 8))").as_deref(),
            Some(
                "SELECT t.id FROM t WHERE EXISTS (SELECT 1 FROM b WHERE b.i = t.id AND EXISTS \
                 (SELECT 1 FROM b AS __own_t WHERE __own_t.i = b.i AND __own_t.k > 8))"
            )
        );
        assert_eq!(
            rewrite("SELECT t.id FROM t WHERE EXISTS (SELECT 1 FROM b WHERE b.i = t.id AND EXISTS (SELECT 1 FROM b t WHERE t.i = b.i AND t.k > 8))").as_deref(),
            Some(
                "SELECT t.id FROM t WHERE EXISTS (SELECT 1 FROM b WHERE b.i = t.id AND EXISTS \
                 (SELECT 1 FROM b __own_t WHERE __own_t.i = b.i AND __own_t.k > 8))"
            )
        );
        assert_eq!(rewrite("SELECT t.id FROM t WHERE t.k IN (SELECT t.k FROM b t WHERE t.id = 2)"), None);
        assert_eq!(rewrite("SELECT t.id FROM t WHERE t.k IN (SELECT b.k FROM b WHERE b.i = t.id AND b.j IN (SELECT t FROM b t))"), None);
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
