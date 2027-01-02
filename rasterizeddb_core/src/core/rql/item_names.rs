//! The names PostgreSQL gives unnamed select items that later passes write
//! another way: `EXISTS (…)`, `x AT TIME ZONE z`, `ARRAY(SELECT …)`, `a[1]`,
//! `trim(x)` and a cast of a subquery. Each is written with the name as its
//! alias before they do. So are a derived table's calls with `OVER`,
//! `FILTER` or `WITHIN GROUP`, and its constants, which have no name; every
//! other item is named where it is read (`join::pg_column_name`).

use super::whole_rows::{Kind, Text, after_quantifier, with_edits};
use crate::core::sql_scan::{contains_ignore_ascii_case, starts_with_keyword};

/// Whether an item may need its name written.
fn may_have_one(sql: &str) -> bool {
    let start = sql.trim_start();
    if !["SELECT", "WITH", "CREATE"].iter().any(|w| starts_with_keyword(start, w)) {
        // A write names only what its derived tables hold.
        let writes = ["INSERT", "UPDATE", "DELETE", "MERGE", "EXPLAIN"].iter().any(|w| starts_with_keyword(start, w));
        if !writes || !contains_ignore_ascii_case(sql, b"select") {
            return false;
        }
    }
    memchr::memchr(b']', sql.as_bytes()).is_some()
        || [&b"exists"[..], &b" zone "[..], &b"trim"[..], &b"array"[..]].iter().any(|w| contains_ignore_ascii_case(sql, w))
        || (sql.contains(")::") && contains_ignore_ascii_case(sql, b"(select"))
        || holds_two_subqueries(sql.as_bytes())
        || starts_with_keyword(start, "CREATE")
        || (!crate::core::statement_clock::front_end() && holds_named_query(sql.as_bytes()))
}

/// Whether the statement has a derived table or a `WITH` query: a `(SELECT`
/// after `FROM`, `JOIN`, `LATERAL`, `USING`, `AS`, `MATERIALIZED` or a comma.
pub(super) fn holds_named_query(b: &[u8]) -> bool {
    memchr::memchr_iter(b'(', b)
        .filter(|&p| b[p + 1..].trim_ascii_start().get(..6).is_some_and(|w| w.eq_ignore_ascii_case(b"select")))
        .any(|p| {
            let head = b[..p].trim_ascii_end();
            let word = &head[head.iter().rposition(|c| !c.is_ascii_alphabetic()).map_or(0, |at| at + 1)..];
            head.ends_with(b",")
                || [&b"from"[..], b"join", b"lateral", b"using", b"as", b"materialized"].iter().any(|w| word.eq_ignore_ascii_case(w))
        })
}

/// A derived table with a scalar subquery in its list has two `(SELECT`.
fn holds_two_subqueries(b: &[u8]) -> bool {
    memchr::memchr_iter(b'(', b)
        .filter(|&p| b[p + 1..].trim_ascii_start().get(..6).is_some_and(|w| w.eq_ignore_ascii_case(b"select")))
        .nth(1)
        .is_some()
}

/// The statement with those names written; `None` when it has none. Another
/// front end names its columns by its own rules: there only the names a
/// relation would hold twice are kept apart.
pub(crate) fn rewrite(sql: &str) -> Option<String> {
    if !may_have_one(sql) {
        return None;
    }
    let front_end = crate::core::statement_clock::front_end();
    let text = Text::new(sql)?;
    if text.is(0, "CREATE") && !(1..5).any(|i| text.is(i, "TABLE") || text.is(i, "VIEW")) {
        return None;
    }
    let mut edits = Vec::new();
    // `CREATE TABLE … AS`: a name its list gives twice is refused.
    let table = !front_end && text.is(0, "CREATE") && (1..5).find(|&i| text.is(i, "TABLE") || text.is(i, "VIEW")).is_some_and(|i| text.is(i, "TABLE"));
    // Whether the statement's own list is still to come.
    let mut first = !front_end && ["SELECT", "WITH", "CREATE"].iter().any(|w| text.is(0, w));
    for i in 0..text.t.len() {
        if !text.is(i, "SELECT") {
            continue;
        }
        let up = text.t[i].up;
        let nested = up != usize::MAX;
        if nested {
            // A derived table's or a `WITH` query's own list.
            if !lists_a_relation(&text, i) {
                continue;
            }
        } else if !std::mem::take(&mut first) {
            // The first branch names a set operation's columns.
            continue;
        }
        let hi = if nested { text.t[up].mate } else { text.t.len() };
        let from = after_quantifier(&text, i + 1);
        let mut to = text.find(from, hi, LIST_ENDS).unwrap_or(hi);
        while to > from && text.text(to - 1) == ";" {
            to -= 1;
        }
        let items = text.split(from, to);
        // A view and a table made from a query hold its columns by name too.
        let held = nested || (text.is(0, "CREATE") && !front_end);
        let apart = if held { names_apart(&text, &items, (i, hi), !front_end) } else { Vec::new() };
        let mut given: Vec<String> = Vec::new();
        for (n, &(l, h)) in items.iter().enumerate() {
            let own = table && !nested;
            let name = match apart.get(n) {
                // (It is named where it is run, `executor::scalar_subquery_label`.)
                Some(Some(_)) if own && is_subquery(&text, l, h) => continue,
                Some(Some(name)) => name.clone(),
                _ if front_end => continue,
                _ => {
                    // Beside a cast subquery of a table's own list only the
                    // clauses after the list could read its name.
                    let query = if nested {
                        (up + 1, hi)
                    } else if own && text.paren(l) && (text.is(l + 1, "SELECT") || in_brackets(&text, l, h)) {
                        (to, hi)
                    } else {
                        (0, hi)
                    };
                    let subquery = (nested && is_subquery(&text, l, h)) || (own && in_brackets(&text, l, h));
                    let Some(name) = name_to_write(&text, l, h, query, subquery) else { continue };
                    // A relation has a name once.
                    if nested && given.contains(&name) {
                        continue;
                    }
                    name
                }
            };
            let at = text.t[h - 1].end;
            edits.push((at, at, format!(" AS {}", crate::core::rql::views::quote_ident(&name))));
            given.push(name);
        }
    }
    if edits.is_empty() { None } else { Some(with_edits(sql, edits)) }
}

/// A query that reads a derived table's unnamed column, `s."?column?"`, with
/// that column named as the engine stores such a name
/// (`sql_scan::stored_identifier`), and read by it: a condition cuts a name at
/// its `?`. It is shown as it was written. `None` for any other statement.
pub(crate) fn read_as_stored(sql: &str) -> Option<String> {
    if !sql.contains(UNNAMED) || crate::core::statement_clock::front_end() || starts_with_keyword(sql.trim_start(), "CREATE") {
        return None;
    }
    let text = Text::new(sql)?;
    if !reads_unnamed(&text) {
        return None;
    }
    const STORED: &str = "\"_0x3f_column_0x3f_\"";
    let mut edits = Vec::new();
    for i in 1..text.t.len() {
        let up = text.t[i].up;
        if !text.is(i, "SELECT") || up == usize::MAX || !lists_a_relation(&text, i) {
            continue;
        }
        let from = after_quantifier(&text, i + 1);
        let to = text.find(from, text.t[up].mate, LIST_ENDS).unwrap_or(text.t[up].mate);
        for (l, h) in text.split(from, to) {
            let star = h > l && text.t[h - 1].kind == Kind::Star;
            if h > l && !star && has_no_name(&text, l, h) {
                let at = text.t[h - 1].end;
                edits.push((at, at, format!(" AS {STORED}")));
            }
        }
    }
    // (Else it is a stored view's column, which has the name itself. The columns
    // of a `VALUES` have others, which the read is told of.)
    if edits.is_empty() && !(1..text.t.len()).any(|i| text.is(i, "VALUES") && lists_a_relation(&text, i)) {
        return None;
    }
    for i in (0..text.t.len()).filter(|&i| text.text(i) == UNNAMED) {
        edits.push((text.t[i].start, text.t[i].end, STORED.to_string()));
    }
    Some(with_edits(sql, edits))
}

/// Whether the item in `l..h` has no name. A constant's text is what the
/// engine calls it (`1`, `null`), and no name to PostgreSQL.
fn has_no_name(text: &Text<'_>, l: usize, h: usize) -> bool {
    let Some(label) = crate::core::rql::cte::item_label(text.span(l, h)) else { return true };
    let given = text.kind(h - 1) == Some(Kind::Quoted) || h > l + 1 && text.is(h - 2, "AS");
    let constant = label.starts_with(|c: char| c.is_ascii_digit()) || ["null", "true", "false"].iter().any(|w| label.eq_ignore_ascii_case(w));
    !given && constant
}

/// The name of a column that has none.
const UNNAMED: &str = "\"?column?\"";

const LIST_ENDS: &[&str] = &[
    "FROM", "WHERE", "GROUP", "HAVING", "WINDOW", "ORDER", "LIMIT", "OFFSET", "FETCH", "FOR", "UNION", "INTERSECT", "EXCEPT", "INTO",
];

/// Whether the `SELECT` at `i` is that of a derived table or a `WITH` query.
fn lists_a_relation(text: &Text<'_>, i: usize) -> bool {
    let up = text.t[i].up;
    up != usize::MAX
        && up + 1 == i
        && up > 0
        && (text.t[up - 1].kind == Kind::Comma
            || ["FROM", "JOIN", "LATERAL", "USING", "AS", "MATERIALIZED"].iter().any(|w| text.is(up - 1, w)))
}

/// Whether the item in `l..h` is a subquery and nothing more.
fn is_subquery(text: &Text<'_>, l: usize, h: usize) -> bool {
    text.paren(l) && text.is(l + 1, "SELECT") && text.t[l].mate == h - 1
}

/// Whether it is one in brackets of its own, `((SELECT …))`.
fn in_brackets(text: &Text<'_>, mut l: usize, mut h: usize) -> bool {
    let given = l;
    while h > l && text.paren(l) && text.paren(l + 1) && text.t[l].mate == h - 1 {
        l += 1;
        h -= 1;
    }
    l > given && is_subquery(text, l, h)
}

/// What of the query whose `SELECT` is at `at` is read by the names it gives.
#[derive(Clone, Copy, PartialEq)]
enum Held {
    /// A value, not a relation.
    Nothing,
    /// A relation nothing reads whole, or whose columns a list names.
    Calls,
    All,
}

fn held(text: &Text<'_>, at: usize) -> Held {
    let up = text.t[at].up;
    if up == usize::MAX {
        // `CREATE VIEW v (a, b) AS SELECT …`.
        return if (0..at).any(|i| text.kind(i) == Some(Kind::Close)) { Held::Calls } else { Held::All };
    }
    // `c (n) AS (SELECT …)`.
    let mut before = up;
    while before > 0 && text.is_any(before - 1, &["AS", "MATERIALIZED", "NOT"]) {
        before -= 1;
    }
    if before < up {
        return if before > 0 && text.kind(before - 1) == Some(Kind::Close) { Held::Calls } else { Held::All };
    }
    // `(SELECT …) x (n)`.
    let after = text.t[up].mate + 1;
    let alias = if text.is(after, "AS") { after + 1 } else { after };
    let named = matches!(text.kind(alias), Some(Kind::Word | Kind::Quoted)) && text.paren(alias + 1);
    // Back to the list of the query it stands in: what that reads whole.
    let (mut i, mut from, mut whole) = (up, false, false);
    while i > 0 {
        i -= 1;
        if text.kind(i) == Some(Kind::Open) {
            break;
        }
        if from {
            whole |= text.kind(i) == Some(Kind::Star) || contains_ignore_ascii_case(text.text(i), b"json");
        }
        if text.is_any(i, &["FROM", "USING"]) {
            from = true;
        } else if text.is_any(i, &["SELECT", "WHERE", "VALUES", "SET", "GROUP", "HAVING", "ORDER", "WITH", "UPDATE", "DELETE", "MERGE"]) {
            break;
        } else if text.kind(i) == Some(Kind::Close) {
            let open = text.t[i].mate;
            // `count(*)` reads no column; `json_agg(x)` was met by its name.
            whole |= from && (open..i).any(|k| contains_ignore_ascii_case(text.text(k), b"json"));
            i = open;
        }
    }
    match (from, whole && !named) {
        (false, _) => Held::Nothing,
        (true, false) if named || !reads_unnamed(text) => Held::Calls,
        (true, _) => Held::All,
    }
}

/// Whether the statement reads a column by the name of one that has none.
fn reads_unnamed(text: &Text<'_>) -> bool {
    text.sql.contains("\"?column?")
        && (0..text.t.len()).any(|i| text.kind(i) == Some(Kind::Quoted) && text.text(i).starts_with("\"?column?") && !(i > 0 && text.is(i - 1, "AS")))
}

/// `sql` with a name for each column it reads by the name of one that has
/// none.
pub(crate) fn with_unnamed(sql: String) -> String {
    if sql.contains("\"?column?") { rewrite(&sql).unwrap_or(sql) } else { sql }
}

/// Whether the item in `l..h` is a number, `NULL`, `TRUE` or `FALSE`.
fn is_constant(text: &Text<'_>, l: usize, h: usize) -> bool {
    let item = text.span(l, h);
    (h == l + 1 && text.is_any(l, &["NULL", "TRUE", "FALSE"]))
        || (item.starts_with(|c: char| c.is_ascii_digit() || c == '.') && item.parse::<f64>().is_ok())
}

/// The name of the item in `l..h` when it is a call with `OVER`, `FILTER` or
/// `WITHIN GROUP`, or a cast of one, and has no alias: the call's.
fn clause_name(text: &Text<'_>, l: usize, h: usize) -> Option<String> {
    let mut call = String::new();
    let (mut from, mut i, mut found) = (l, l, false);
    while i < h {
        let within = text.is(i, "WITHIN") && text.is(i + 1, "GROUP");
        let clause = i > l
            && i + 1 < h
            && text.kind(i - 1) == Some(Kind::Close)
            && (within || (text.is(i, "FILTER") && text.paren(i + 1)) || text.is(i, "OVER"));
        if !clause {
            i = text.next(i);
            continue;
        }
        call.push_str(text.span(from, i));
        call.push(' ');
        found = true;
        i = text.next(if within { i + 2 } else { i + 1 });
        from = i;
    }
    if !found || text.find(l, h, &["AS"]).is_some() {
        return None;
    }
    // Only a cast follows the last clause: anything else is an alias, or
    // makes it no call.
    if from < h && (text.text(from) != ":" || crate::core::rql::cte::item_label(text.span(l, h)).is_some()) {
        return None;
    }
    call.push_str(text.span(from, h));
    Some(crate::core::rql::join::pg_column_name(&call)).filter(|name| name != "?column?")
}

/// The names a list has to be written with for a relation to hold its
/// columns, one place for each item; empty where there are none.
///
/// PostgreSQL lets a derived table hold `ia[1]` beside `ia`, or `(SELECT
/// max(a) …)` beside `(SELECT max(b) …)`, both of one name, and a relation
/// here holds a name once. Such an item is `?column?`, numbered with the
/// list's unnamed ones as `cte::select_labels` numbers them. With `own`, a
/// call with a clause has its name ([`clause_name`]) and a constant none.
/// `query` is the list's, from its `SELECT`.
fn names_apart(text: &Text<'_>, items: &[(usize, usize)], query: (usize, usize), own: bool) -> Vec<Option<String>> {
    let is_star = |l: usize, h: usize| {
        h > l && text.t[h - 1].kind == Kind::Star && (h - l == 1 || text.t[h - 2].kind == Kind::Dot)
    };
    let zoned = |l: usize, h: usize| (l..h).any(|i| text.is(i, "AT") && text.is(i + 1, "TIME") && text.is(i + 2, "ZONE"));
    let may_yield = |l: usize, h: usize| h > l && (text.text(h - 1) == "]" || is_subquery(text, l, h) || zoned(l, h));
    let mut called: Vec<Option<String>> =
        items.iter().map(|&(l, h)| if own && h > l { clause_name(text, l, h) } else { None }).collect();
    // Of a statement that reads `"?column?"`, whatever else has no name too.
    let unnamed = |l: usize, h: usize| !is_star(l, h) && crate::core::rql::cte::item_label(text.span(l, h)).is_none();
    let read = own && reads_unnamed(text);
    let mut constant: Vec<bool> =
        items.iter().map(|&(l, h)| own && h > l && (is_constant(text, l, h) || read && unnamed(l, h))).collect();
    if constant.contains(&true) || called.iter().any(Option::is_some) {
        let held = held(text, query.0);
        if held != Held::All {
            constant.fill(false);
        }
        if held == Held::Nothing {
            called.fill(None);
        }
    }
    let written = constant.contains(&true) || called.iter().any(Option::is_some);
    if !written && !items.iter().any(|&(l, h)| may_yield(l, h)) {
        return Vec::new();
    }
    let starred = items.iter().any(|&(l, h)| is_star(l, h));
    let labels: Vec<Option<String>> = items
        .iter()
        .enumerate()
        .map(|(n, &(l, h))| match &called[n] {
            Some(name) => Some(name.clone()),
            None if constant[n] => None,
            None => crate::core::rql::cte::item_label(text.span(l, h)),
        })
        .collect();
    // Without an alias, and not a column.
    let yields: Vec<bool> = items
        .iter()
        .zip(&labels)
        .enumerate()
        .map(|(n, (&(l, h), label))| {
            called[n].is_some()
                || (may_yield(l, h) && label.as_deref().is_some_and(|name| name == crate::core::rql::join::pg_column_name(text.span(l, h))))
        })
        .collect();
    let twice: Vec<bool> = (0..items.len())
        .map(|n| {
            let Some(name) = labels[n].as_deref().filter(|_| yields[n]) else { return false };
            let (l, h) = items[n];
            // Beside a `*` a column's name may be one of its columns.
            const COLUMNS_TOO: &[&str] = &["count", "sum", "avg", "min", "max", "rank", "mode"];
            let columns_own = starred
                && if called[n].is_some() {
                    COLUMNS_TOO.contains(&name)
                } else {
                    !zoned(l, h) && !(is_subquery(text, l, h) && text.paren(l + 3))
                };
            columns_own
                || (called[n].is_some() && is_taken(text, name, (l, h), query))
                || labels.iter().enumerate().any(|(m, other)| {
                    m != n && (m < n || !yields[m]) && other.as_deref().is_some_and(|o| o.eq_ignore_ascii_case(name))
                })
        })
        .collect();
    if !written && !twice.contains(&true) {
        return Vec::new();
    }
    let mut unnamed = 0;
    (0..items.len())
        .map(|n| {
            let (l, h) = items[n];
            if l >= h || is_star(l, h) {
                return None;
            }
            if !(twice[n] || labels[n].is_none()) {
                return called[n].clone();
            }
            unnamed += 1;
            Some(if unnamed == 1 { "?column?".to_string() } else { format!("?column?{unnamed}") })
        })
        .collect()
}

/// The name of the item in `l..h` of the query in `query`, when it is one of
/// those and has none. `subquery`: it is one whose name has to be written.
fn name_to_write(text: &Text<'_>, l: usize, h: usize, query: (usize, usize), subquery: bool) -> Option<String> {
    if l >= h {
        return None;
    }
    let own = |i: usize| ["EXISTS", "TRIM", "ARRAY"].iter().any(|w| text.is(i, w)) && text.paren(i + 1);
    // Any other call that is the whole item is named after its function.
    if text.t[l].kind == Kind::Word && text.paren(l + 1) && text.t[l + 1].mate == h - 1 && !own(l) {
        return None;
    }
    let rewritten = subquery
        || (l..h).any(|i| {
            own(i)
                || (text.is(i, "AT") && text.is(i + 1, "TIME") && text.is(i + 2, "ZONE"))
                || text.text(i) == "]"
                || (text.paren(i) && text.is(i + 1, "SELECT") && text.text(text.t[i].mate + 1) == ":")
        });
    if !rewritten || text.find(l, h, &["AS"]).is_some() {
        return None;
    }
    let item = text.span(l, h);
    let name = crate::core::rql::join::pg_column_name(item);
    if name == "?column?" || crate::core::rql::cte::item_label(item).as_deref() != Some(name.as_str()) {
        return None;
    }
    // Asked for each item, over the whole query.
    crate::core::cancel::text_read(query.1.saturating_sub(query.0));
    // Not where something else of the query has the name: a clause would
    // then read the item for the column.
    (!is_taken(text, &name, (l, h), query)).then_some(name)
}

/// Whether something of the query in `query` but the item `item` is called
/// `name`.
fn is_taken(text: &Text<'_>, name: &str, item: (usize, usize), query: (usize, usize)) -> bool {
    (query.0..query.1).any(|i| {
        !(item.0..item.1).contains(&i)
            && match text.t[i].kind {
                Kind::Word => text.text(i).eq_ignore_ascii_case(name) && !text.is(i, "EXISTS") && !text.paren(i + 1) && text.text(i + 1) != "[",
                Kind::Quoted => text.text(i).trim_matches('"') == name && text.text(i + 1) != "[",
                _ => false,
            }
    })
}

#[cfg(test)]
mod tests {
    #[track_caller]
    fn check(sql: &str, expected: &str) {
        assert_eq!(super::rewrite(sql).as_deref().unwrap_or("(as written)"), expected, "{sql}");
    }

    #[test]
    fn items_later_passes_rewrite_keep_their_names() {
        check("SELECT EXISTS (SELECT 1 FROM b)", "SELECT EXISTS (SELECT 1 FROM b) AS \"exists\"");
        check("SELECT ts AT TIME ZONE 'UTC', id FROM a", "SELECT ts AT TIME ZONE 'UTC' AS \"timezone\", id FROM a");
        check("SELECT (ts AT TIME ZONE 'UTC')::date FROM a", "SELECT (ts AT TIME ZONE 'UTC')::date AS \"timezone\" FROM a");
        check("SELECT ARRAY(SELECT id FROM b)", "SELECT ARRAY(SELECT id FROM b) AS \"array\"");
        check("SELECT ia[1] FROM o", "SELECT ia[1] AS \"ia\" FROM o");
        check("SELECT trim(t), trim(leading 'x' from t) FROM o", "SELECT trim(t) AS \"btrim\", trim(leading 'x' from t) AS \"ltrim\" FROM o");
        check("SELECT (SELECT count(*) FROM b)::int", "SELECT (SELECT count(*) FROM b)::int AS \"count\"");
        check(
            "SELECT x.timezone FROM (SELECT ts AT TIME ZONE 'UTC' FROM a) x",
            "SELECT x.timezone FROM (SELECT ts AT TIME ZONE 'UTC' AS \"timezone\" FROM a) x",
        );
        check(
            "SELECT x.max FROM (SELECT id, (SELECT max(id) FROM b) FROM a) x",
            "SELECT x.max FROM (SELECT id, (SELECT max(id) FROM b) AS \"max\" FROM a) x",
        );
        // The subquery reads `k` itself.
        check(
            "CREATE TABLE t AS SELECT (SELECT max(d) FROM b), (SELECT k FROM b)::int8 FROM a",
            "CREATE TABLE t AS SELECT (SELECT max(d) FROM b), (SELECT k FROM b)::int8 AS \"k\" FROM a",
        );
        check("CREATE TABLE t AS SELECT k, ((SELECT d FROM b)) FROM a", "CREATE TABLE t AS SELECT k, ((SELECT d FROM b)) AS \"d\" FROM a");
        check("CREATE TABLE t AS SELECT (SELECT k FROM b), (SELECT k FROM b)", "(as written)");
    }

    #[test]
    fn a_derived_table_holds_a_name_once() {
        check(
            "SELECT * FROM (SELECT ia[1], ia FROM o) x",
            "SELECT * FROM (SELECT ia[1] AS \"?column?\", ia FROM o) x",
        );
        check(
            "INSERT INTO t SELECT * FROM (SELECT ia[1], k + 1, ia[2] FROM o) x",
            "INSERT INTO t SELECT * FROM (SELECT ia[1] AS \"ia\", k + 1 AS \"?column?\", ia[2] AS \"?column?2\" FROM o) x",
        );
        check(
            "WITH c AS (SELECT (SELECT max(id) FROM b), (SELECT max(k) FROM b)) SELECT * FROM c",
            "WITH c AS (SELECT (SELECT max(id) FROM b) AS \"max\", (SELECT max(k) FROM b) AS \"?column?\") SELECT * FROM c",
        );
        check(
            "SELECT * FROM (SELECT o.*, ia[1] FROM o) x",
            "SELECT * FROM (SELECT o.*, ia[1] AS \"?column?\" FROM o) x",
        );
        check(
            "SELECT * FROM (SELECT o.*, (SELECT count(*) FROM b) FROM o) x",
            "SELECT * FROM (SELECT o.*, (SELECT count(*) FROM b) AS \"count\" FROM o) x",
        );
    }

    #[test]
    fn calls_with_clauses_are_named_and_constants_are_not() {
        check(
            "SELECT * FROM (SELECT id, count(*) OVER (), sum(id) FILTER (WHERE id > 1)::int FROM a) x",
            "SELECT * FROM (SELECT id, count(*) OVER () AS \"count\", sum(id) FILTER (WHERE id > 1)::int AS \"sum\" FROM a) x",
        );
        check(
            "SELECT * FROM (SELECT percentile_cont(0.5) WITHIN GROUP (ORDER BY id), rank() OVER w FROM a WINDOW w AS (ORDER BY id)) x",
            "SELECT * FROM (SELECT percentile_cont(0.5) WITHIN GROUP (ORDER BY id) AS \"percentile_cont\", rank() OVER w AS \"rank\" \
             FROM a WINDOW w AS (ORDER BY id)) x",
        );
        check("CREATE VIEW v AS SELECT count(*) OVER () FROM a", "CREATE VIEW v AS SELECT count(*) OVER () AS \"count\" FROM a");
        // A name is held once.
        check(
            "SELECT * FROM (SELECT count(*) OVER (), count(*) FILTER (WHERE id > 1) FROM a) x",
            "SELECT * FROM (SELECT count(*) OVER () AS \"count\", count(*) FILTER (WHERE id > 1) AS \"?column?\" FROM a) x",
        );
        check(
            "SELECT * FROM (SELECT 1, id + 1, NULL, 2.5 AS k FROM a) x",
            "SELECT * FROM (SELECT 1 AS \"?column?\", id + 1 AS \"?column?2\", NULL AS \"?column?3\", 2.5 AS k FROM a) x",
        );
        for sql in [
            "SELECT count(*) FROM (SELECT 1 FROM a) x",
            "SELECT id, (SELECT 1) FROM a",
            "SELECT id, (SELECT count(*) FILTER (WHERE id > 1) FROM b) FROM a",
            "SELECT * FROM (SELECT 1) x (k)",
            "WITH RECURSIVE c (n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM c WHERE n < 3) SELECT * FROM c",
            "SELECT * FROM (SELECT count(*) OVER () n FROM a) x",
            "SELECT * FROM (SELECT count(*) OVER () + 1 FROM a) x",
        ] {
            check(sql, "(as written)");
        }
    }

    #[test]
    fn a_column_with_no_name_is_read_by_the_one_it_shows() {
        check("SELECT \"?column?\" FROM (SELECT 1) s", "SELECT \"?column?\" FROM (SELECT 1 AS \"?column?\") s");
        check(
            "SELECT s.\"?column?\" + 1 FROM (SELECT id + 1, 2 AS b FROM a UNION SELECT 1, 2) s",
            "SELECT s.\"?column?\" + 1 FROM (SELECT id + 1 AS \"?column?\", 2 AS b FROM a UNION SELECT 1, 2) s",
        );
        check("SELECT s.x AS \"?column?\" FROM (SELECT id + 1, 2 AS x FROM a) s", "(as written)");
    }

    #[test]
    fn a_constant_is_read_in_a_condition_by_the_name_it_shows() {
        const STORED: &str = "\"_0x3f_column_0x3f_\"";
        for (item, rest) in [("1", ""), ("null", ""), ("1", " UNION SELECT 2"), ("id + 1", " FROM a")] {
            assert_eq!(
                super::read_as_stored(&format!("SELECT 1 FROM (SELECT {item}{rest}) s WHERE s.\"?column?\" = 1")),
                Some(format!("SELECT 1 FROM (SELECT {item} AS {STORED}{rest}) s WHERE s.{STORED} = 1")),
                "{item}"
            );
        }
        assert_eq!(super::read_as_stored("SELECT 1 FROM (SELECT 1 AS \"null\", id, 2 x FROM a) s WHERE s.\"?column?\" = 1"), None);
    }

    #[test]
    fn others_are_left() {
        for sql in [
            "SELECT NOT EXISTS (SELECT 1 FROM b)",
            "SELECT EXISTS (SELECT 1 FROM b) AS found",
            "SELECT EXISTS (SELECT 1 FROM b) found",
            "SELECT ia[1] x FROM o",
            "SELECT ia[1] + 1 FROM o",
            "SELECT coalesce(ia[1], 0) FROM o",
            "SELECT ia[1] FROM o ORDER BY ia",
            "SELECT id FROM a WHERE EXISTS (SELECT 1 FROM b)",
            "INSERT INTO t SELECT ia[1] FROM o",
        ] {
            check(sql, "(as written)");
        }
    }
}
