//! `DELETE FROM t USING u` without a `WHERE`: every row of `t` goes when `u`
//! has a row, and none when it has none. The reader of joined deletes wants
//! a condition, so one that says the same is written.

use super::lock_set::{Tok, is_kw, label_of, past_parens, relation_span_at, skip_alias, tokens_spanned};
use crate::core::sql_scan::contains_ignore_ascii_case;

/// `sql` with a condition in every such `DELETE`; `None` when it has none.
pub(crate) fn with_condition(sql: &str) -> Option<String> {
    if !contains_ignore_ascii_case(sql, b"using") || !contains_ignore_ascii_case(sql, b"delete") {
        return None;
    }
    let (toks, spans) = tokens_spanned(sql);
    // What to write, and over which bytes.
    let mut edits: Vec<(std::ops::Range<usize>, String)> = Vec::new();
    for at in 0..toks.len().saturating_sub(1) {
        if !(is_kw(&toks[at], "DELETE") && is_kw(&toks[at + 1], "FROM")) {
            continue;
        }
        let Some((target, _, next)) = relation_span_at(&toks, at + 2) else { continue };
        let using = skip_alias(&toks, next);
        if !toks.get(using).is_some_and(|t| is_kw(t, "USING")) {
            continue;
        }
        let Some(list) = list_of(&toks, using + 1) else { continue };
        let returning = toks.get(list.end).is_some_and(|t| is_kw(t, "RETURNING"));
        let (first, last) = (spans[list.start].start, spans[list.end - 1].end);
        // Alone in the statement, over tables only and with nothing to return
        // of them: the rows need not be paired to know that there is one.
        if at == 0 && !returning && only_tables(&toks[list.clone()], &label_of(&toks, next, &target)) {
            edits.push((spans[using].start..last, format!("WHERE EXISTS (SELECT 1 FROM {})", &sql[first..last])));
        } else {
            edits.push((last..last, " WHERE true".to_string()));
        }
    }
    if edits.is_empty() {
        return None;
    }
    let mut out = String::with_capacity(sql.len() + edits.len() * 32);
    let mut from = 0;
    for (over, text) in edits {
        out.push_str(&sql[from..over.start]);
        out.push_str(&text);
        from = over.end;
    }
    out.push_str(&sql[from..]);
    Some(out)
}

/// The tokens of the `USING` list that starts at `start`, when no `WHERE`
/// follows it.
fn list_of(toks: &[Tok<'_>], start: usize) -> Option<std::ops::Range<usize>> {
    let mut i = start;
    while let Some(t) = toks.get(i) {
        match t {
            Tok::Punct('(') => {
                i = past_parens(toks, i);
                continue;
            }
            Tok::Punct(')' | ';') => break,
            t if is_kw(t, "RETURNING") => break,
            t if is_kw(t, "WHERE") => return None,
            _ => {}
        }
        i += 1;
    }
    (i > start).then_some(start..i)
}

/// Whether the list `toks` is tables separated by commas, none of which goes
/// by the target's name. A join's condition and a subquery see the target
/// inside `EXISTS`, and do not in a `USING` list.
fn only_tables(toks: &[Tok<'_>], target: &str) -> bool {
    let mut i = 0;
    loop {
        let Some((name, _, next)) = relation_span_at(toks, i) else { return false };
        if label_of(toks, next, &name) == target {
            return false;
        }
        match toks.get(skip_alias(toks, next)) {
            None => return true,
            Some(Tok::Punct(',')) => i = skip_alias(toks, next) + 1,
            Some(_) => return false,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::with_condition;

    #[test]
    fn a_delete_without_a_where_is_given_one() {
        for (sql, expected) in [
            ("DELETE FROM a USING b", "DELETE FROM a WHERE EXISTS (SELECT 1 FROM b)"),
            ("DELETE FROM a x USING b, c AS y", "DELETE FROM a x WHERE EXISTS (SELECT 1 FROM b, c AS y)"),
            ("DELETE FROM a USING a b", "DELETE FROM a WHERE EXISTS (SELECT 1 FROM a b)"),
            ("DELETE FROM a USING b a", "DELETE FROM a USING b a WHERE true"),
            ("DELETE FROM a USING b RETURNING a.id", "DELETE FROM a USING b WHERE true RETURNING a.id"),
            ("DELETE FROM a USING b JOIN c ON b.i = c.i", "DELETE FROM a USING b JOIN c ON b.i = c.i WHERE true"),
            ("DELETE FROM a USING (SELECT 1 WHERE false) q", "DELETE FROM a USING (SELECT 1 WHERE false) q WHERE true"),
            (
                "WITH d AS (DELETE FROM a USING b RETURNING a.id) SELECT * FROM d WHERE id = 1",
                "WITH d AS (DELETE FROM a USING b WHERE true RETURNING a.id) SELECT * FROM d WHERE id = 1",
            ),
        ] {
            assert_eq!(with_condition(sql).as_deref(), Some(expected), "{sql}");
            assert_eq!(with_condition(expected), None, "{expected}");
        }
        for same in ["DELETE FROM a", "DELETE FROM a USING b WHERE a.i = b.i", "SELECT 'DELETE FROM a USING b'"] {
            assert_eq!(with_condition(same), None, "{same}");
        }
    }
}
