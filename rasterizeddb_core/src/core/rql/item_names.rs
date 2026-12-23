//! The names PostgreSQL gives unnamed select items that later passes write
//! another way: `EXISTS (…)`, `x AT TIME ZONE z`, `ARRAY(SELECT …)`, `a[1]`,
//! `trim(x)` and a cast of a subquery. Each is written with the name as its
//! alias before they do; every other item is named where it is read
//! (`join::pg_column_name`).

use super::whole_rows::{Kind, Text, after_quantifier, with_edits};
use crate::core::sql_scan::{contains_ignore_ascii_case, starts_with_keyword};

/// Whether an item may need its name written.
fn may_have_one(sql: &str) -> bool {
    let start = sql.trim_start();
    if !["SELECT", "WITH", "CREATE"].iter().any(|w| starts_with_keyword(start, w)) {
        return false;
    }
    memchr::memchr(b']', sql.as_bytes()).is_some()
        || [&b"exists"[..], &b" zone "[..], &b"trim"[..], &b"array"[..]].iter().any(|w| contains_ignore_ascii_case(sql, w))
        || (sql.contains(")::") && contains_ignore_ascii_case(sql, b"(select"))
}

/// The statement with those names written; `None` when it has none, or is
/// another front end's, which names its columns by its own rules.
pub(crate) fn rewrite(sql: &str) -> Option<String> {
    if !may_have_one(sql) || crate::core::statement_clock::front_end() {
        return None;
    }
    let text = Text::new(sql)?;
    if text.is(0, "CREATE") && !(1..5).any(|i| text.is(i, "TABLE") || text.is(i, "VIEW")) {
        return None;
    }
    let mut edits = Vec::new();
    let mut first = true;
    for i in 0..text.t.len() {
        if !text.is(i, "SELECT") {
            continue;
        }
        let up = text.t[i].up;
        let nested = up != usize::MAX;
        if nested {
            // A derived table's or a `WITH` query's own list.
            let named = up + 1 == i
                && up > 0
                && (text.t[up - 1].kind == Kind::Comma
                    || ["FROM", "JOIN", "LATERAL", "AS", "MATERIALIZED"].iter().any(|w| text.is(up - 1, w)));
            if !named {
                continue;
            }
        } else if !std::mem::take(&mut first) {
            // The first branch names a set operation's columns.
            continue;
        }
        let hi = if nested { text.t[up].mate } else { text.t.len() };
        let from = after_quantifier(&text, i + 1);
        let ends = ["FROM", "WHERE", "GROUP", "HAVING", "WINDOW", "ORDER", "LIMIT", "OFFSET", "FETCH", "FOR", "UNION", "INTERSECT", "EXCEPT", "INTO"];
        let mut to = text.find(from, hi, &ends).unwrap_or(hi);
        while to > from && text.text(to - 1) == ";" {
            to -= 1;
        }
        let mut given: Vec<String> = Vec::new();
        for (l, h) in text.split(from, to) {
            let query = if nested { (up + 1, hi) } else { (0, hi) };
            let Some(name) = name_to_write(&text, l, h, query) else { continue };
            // A relation has a name once.
            if nested && given.contains(&name) {
                continue;
            }
            let at = text.t[h - 1].end;
            edits.push((at, at, format!(" AS {}", crate::core::rql::views::quote_ident(&name))));
            given.push(name);
        }
    }
    if edits.is_empty() { None } else { Some(with_edits(sql, edits)) }
}

/// The name of the item in `l..h` of the query in `query`, when it is one of
/// those and has none.
fn name_to_write(text: &Text<'_>, l: usize, h: usize, query: (usize, usize)) -> Option<String> {
    if l >= h {
        return None;
    }
    let own = |i: usize| ["EXISTS", "TRIM", "ARRAY"].iter().any(|w| text.is(i, w)) && text.paren(i + 1);
    // Any other call that is the whole item is named after its function.
    if text.t[l].kind == Kind::Word && text.paren(l + 1) && text.t[l + 1].mate == h - 1 && !own(l) {
        return None;
    }
    let rewritten = (l..h).any(|i| {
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
    // Not where something else of the query has the name: a clause would
    // then read the item for the column.
    let taken = (query.0..query.1).any(|i| {
        !(l..h).contains(&i)
            && match text.t[i].kind {
                Kind::Word => text.text(i).eq_ignore_ascii_case(&name) && !text.is(i, "EXISTS") && !text.paren(i + 1) && text.text(i + 1) != "[",
                Kind::Quoted => text.text(i).trim_matches('"') == name && text.text(i + 1) != "[",
                _ => false,
            }
    });
    (!taken).then_some(name)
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
