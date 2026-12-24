//! `SELECT (SELECT max(t.id) FROM u) FROM t`: an aggregate in a subquery whose
//! argument reads the outer query's columns alone. In SQL it is the outer
//! query's own, computed over its rows; here it was computed over the
//! subquery's, for each outer row, and gave another answer. Refused, with
//! what to write in its place.
//!
//! Asked of the statement as the client wrote it: a function's body put in
//! place of its call may hold one (`max($1)`, with `t.id` for its argument),
//! which is the body's own.

use super::distinct_on::AGGREGATES;
use super::lateral::binds_name;
use super::lock_set::{Tok, find_at_depth, is_kw, past_parens, query_around, tokens_spanned};
use super::outer_columns::KEYWORDS;
use crate::core::sql_scan::contains_ignore_ascii_case;

/// Why `sql` is refused, `None` when it holds no such aggregate.
pub(crate) fn refused(sql: &str, columns_of: &dyn Fn(&str) -> Option<Vec<String>>) -> Option<String> {
    // Asked for every statement: a parenthesis that opens a query, first.
    let nests = memchr::memchr_iter(b'(', sql.as_bytes()).any(|open| {
        let inner = sql.as_bytes()[open + 1..].trim_ascii_start();
        inner.len() > 6 && inner[..6].eq_ignore_ascii_case(b"SELECT")
    });
    const PARTS: &[&str] = &["max", "min", "sum", "avg", "count", "_agg", "bool_", "bit_", "every", "stddev", "var", "any_value"];
    if !nests || !PARTS.iter().any(|name| contains_ignore_ascii_case(sql, name.as_bytes())) {
        return None;
    }
    // A bare name is qualified where it is an outer column's.
    let qualified = super::outer_columns::qualify(sql, columns_of);
    let sql = qualified.as_deref().unwrap_or(sql);
    let (toks, spans) = tokens_spanned(sql);
    let text = |range: &std::ops::Range<usize>| match (spans.get(range.start), range.end.checked_sub(1).and_then(|last| spans.get(last))) {
        (Some(first), Some(last)) if first.start < last.end => &sql[first.start..last.end],
        _ => "",
    };
    for i in 1..toks.len() {
        let Tok::Word { text: name, quoted: false } = &toks[i] else { continue };
        if toks.get(i + 1) != Some(&Tok::Punct('('))
            || toks[i - 1] == Tok::Punct('.')
            || !AGGREGATES.iter().any(|a| name.eq_ignore_ascii_case(a))
        {
            continue;
        }
        let past = past_parens(&toks, i + 1);
        // A `FILTER` is read with the argument. A window function is the
        // query's it stands in.
        let filter = toks.get(past).is_some_and(|t| is_kw(t, "FILTER")) && toks.get(past + 1) == Some(&Tok::Punct('('));
        let end = if filter { past_parens(&toks, past + 1) } else { past };
        if toks.get(end).is_some_and(|t| is_kw(t, "OVER") || is_kw(t, "WITHIN")) {
            continue;
        }
        let query = query_around(&toks, i);
        // (One without a `FROM` is read as the outer query's already.)
        if query.start == 0 || !is_kw(&toks[query.start], "SELECT") || find_at_depth(&toks, query.clone(), |t| is_kw(&toks[t], "FROM")).is_none() {
            continue;
        }
        let Some(mut of) = qualifiers(&toks, i + 2..past.saturating_sub(1)) else { continue };
        if filter {
            let Some(more) = qualifiers(&toks, past + 2..end.saturating_sub(1)) else { continue };
            of.extend(more);
        }
        let own = text(&query);
        if of.is_empty() || of.iter().any(|q| binds(own, q)) {
            continue;
        }
        // The nearest query around it that has them all.
        let mut around = query.clone();
        let mut outer = false;
        while around.start > 0 && !outer {
            around = query_around(&toks, around.start - 1);
            outer = of.iter().all(|q| binds(text(&around), q));
        }
        if outer {
            return Some(format!(
                "{} in a subquery is an aggregate of the outer query, whose columns alone it reads, which is not supported here; \
                 compute it in the outer query",
                text(&(i..end))
            ));
        }
    }
    None
}

/// [`binds_name`], and of a name in quotes (`FROM "t"`), which that passes
/// over.
fn binds(body: &str, name: &str) -> bool {
    let quoted = format!("\"{name}\"");
    let bytes = body.as_bytes();
    binds_name(body, name)
        || memchr::memmem::find_iter(bytes, quoted.as_bytes())
            .any(|at| bytes.get(at + quoted.len()) != Some(&b'.') && (at == 0 || bytes[at - 1] != b'.'))
}

/// The qualifiers of the columns `toks[range]` names; `None` where a name
/// stands without one, or a query of its own.
fn qualifiers<'a>(toks: &[Tok<'a>], range: std::ops::Range<usize>) -> Option<Vec<&'a str>> {
    let mut found = Vec::new();
    let mut i = range.start;
    while i < range.end {
        let Tok::Word { text, quoted } = &toks[i] else {
            i += 1;
            continue;
        };
        if is_kw(&toks[i], "SELECT") {
            return None;
        }
        let next = toks.get(i + 1).filter(|_| i + 1 < range.end);
        if next == Some(&Tok::Punct('.')) {
            // `a.b`; of `s.a.b` the table is not told here.
            if toks.get(i + 3) == Some(&Tok::Punct('.')) || !matches!(toks.get(i + 2), Some(Tok::Word { .. })) {
                return None;
            }
            found.push(*text);
            i += 3;
            continue;
        }
        let of_a_type = i > 0 && toks[i - 1] == Tok::Punct(':');
        let called = next == Some(&Tok::Punct('('));
        if *quoted || !(of_a_type || called || KEYWORDS.iter().any(|k| text.eq_ignore_ascii_case(k))) {
            return None;
        }
        i += 1;
    }
    Some(found)
}

/// [`refused`] over `database`'s tables.
pub(crate) fn refused_in(database: &crate::core::database::Database, sql: &str) -> Option<String> {
    refused(sql, &|name: &str| super::table_column_lists::columns_in(database, name))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn run(sql: &str) -> bool {
        let columns = |name: &str| match name {
            "t" => Some(vec!["id".to_string(), "n".to_string()]),
            "u" => Some(vec!["k".to_string(), "total".to_string()]),
            _ => None,
        };
        refused(sql, &columns).is_some()
    }

    #[test]
    fn an_aggregate_of_the_outer_query_is_told() {
        for sql in [
            "SELECT (SELECT max(t.id) FROM u) FROM t",
            "SELECT (SELECT max(n) FROM u) FROM t",
            "SELECT (SELECT sum(x.n * 2 + 1) FROM u WHERE u.k = x.id) FROM t x",
            "SELECT id FROM t WHERE id = (SELECT max(t.id::bigint) FROM u)",
            "SELECT id FROM t WHERE EXISTS (SELECT 1 FROM u HAVING max(t.id) > 3)",
            "SELECT (SELECT (SELECT max(t.id) FROM u) FROM u z) FROM t",
            "SELECT (SELECT max(t.id) FILTER (WHERE t.n > 1) FROM u) FROM t",
            "SELECT (SELECT bool_and(t.id > 0) FROM u) FROM t",
            "SELECT (SELECT max(\"T\".id) FROM u) FROM \"T\"",
        ] {
            assert!(run(sql), "{sql}");
        }
    }

    #[test]
    fn an_aggregate_of_the_subquery_is_left() {
        for sql in [
            "SELECT (SELECT max(k) FROM u) FROM t",
            "SELECT (SELECT max(u.k + t.id) FROM u) FROM t",
            "SELECT (SELECT count(*) FROM u WHERE u.k = t.id) FROM t",
            "SELECT (SELECT max(1) FROM u) FROM t",
            "SELECT (SELECT count(t.n)) FROM t",
            "SELECT (SELECT max(t.id) OVER () FROM u LIMIT 1) FROM t",
            "SELECT (SELECT max(t.id) FROM t) FROM t",
            "SELECT (SELECT max(\"t\".id) FROM \"t\") FROM t",
            "SELECT (SELECT max(t.id) FILTER (WHERE u.k > 1) FROM u) FROM t",
            "SELECT (SELECT max(t.id) FILTER (WHERE t.n > 1) OVER () FROM u LIMIT 1) FROM t",
            "SELECT (SELECT max(v.x) FROM (SELECT t.id AS x) v) FROM t",
            "SELECT max(t.id) FROM t WHERE id IN (SELECT k FROM u)",
            "SELECT id, ARRAY(SELECT t.id FROM u) FROM t",
        ] {
            assert!(!run(sql), "{sql}");
        }
    }
}
