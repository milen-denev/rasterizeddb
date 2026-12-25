//! A constant that is no regular expression, in a condition: PostgreSQL's
//! planner reads it, and fails the statement also where no row is read. The
//! engine reads a pattern with its first row, so the text is asked before
//! ([`matches_of_a_where`], as the row executor asks it).

use crate::core::rql::check::{lower_similar_to, matches_of_a_where};
use crate::core::sql_scan::{contains_ignore_ascii_case, is_identifier_byte, matching_close, skip_comment, skip_quoted, starts_with_keyword};

/// What a condition ends at, outside parentheses.
const ENDS: [&str; 19] = [
    "GROUP", "HAVING", "ORDER", "LIMIT", "OFFSET", "UNION", "INTERSECT", "EXCEPT", "WINDOW", "QUALIFY", "FETCH", "FOR", "WHERE", "JOIN", "INNER",
    "FULL", "CROSS", "NATURAL", "ON",
];

/// PostgreSQL's words for the first pattern of a `WHERE`, `ON` or `HAVING` of
/// `sql`, at any depth, that is none.
pub(super) fn refused(sql: &str) -> Option<String> {
    let may = |text: &str| text.contains('~') || contains_ignore_ascii_case(text, b"similar");
    if !may(sql) {
        return None;
    }
    let bytes = sql.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        let Some(end) = word_end(bytes, &mut i) else { continue };
        let word = &sql[i..end];
        let before = sql[..i].trim_end();
        let begins = if word.eq_ignore_ascii_case("WHERE") {
            // (Not `FILTER (WHERE …)`: it leaves out no row of the plan's.)
            !before.ends_with('(')
        } else if word.eq_ignore_ascii_case("ON") {
            !before.get(before.len().saturating_sub(8)..).is_some_and(|w| w.eq_ignore_ascii_case("DISTINCT"))
        } else {
            word.eq_ignore_ascii_case("HAVING")
        };
        i = end;
        if begins {
            let condition = condition(sql, end);
            if may(&condition)
                && let Err(e) = matches_of_a_where(&lower_similar_to(&condition))
            {
                return Some(e);
            }
        }
    }
    None
}

/// Where the word at `*i` ends; else `None`, with `*i` past what stands there.
fn word_end(bytes: &[u8], i: &mut usize) -> Option<usize> {
    if let Some(end) = skip_quoted(bytes, *i).or_else(|| skip_comment(bytes, *i)) {
        *i = end.max(*i + 1);
        return None;
    }
    if !is_identifier_byte(bytes[*i]) {
        *i += 1;
        return None;
    }
    Some(bytes[*i..].iter().position(|b| !is_identifier_byte(*b)).map_or(bytes.len(), |n| *i + n))
}

/// The condition of `sql` that starts at `from`, with a name for each query
/// in it: those have conditions of their own.
fn condition(sql: &str, from: usize) -> String {
    let bytes = sql.as_bytes();
    let mut out = String::new();
    let (mut kept, mut i, mut depth) = (from, from, 0usize);
    while i < bytes.len() {
        match bytes[i] {
            b'(' => {
                let inner = sql[i + 1..].trim_start();
                if ["SELECT", "WITH", "VALUES"].iter().any(|w| starts_with_keyword(inner, w))
                    && let Some(close) = matching_close(sql, i)
                {
                    out.push_str(&sql[kept..i]);
                    out.push_str("(rdb_query)");
                    (kept, i) = (close + 1, close + 1);
                    continue;
                }
                depth += 1;
            }
            b'[' => depth += 1,
            b')' | b']' | b',' | b';' if depth == 0 => break,
            b')' | b']' => depth -= 1,
            _ => {}
        }
        let Some(end) = word_end(bytes, &mut i) else { continue };
        let word = &sql[i..end];
        // (`left(s, 1)` is a call.)
        let side = ["LEFT", "RIGHT"].iter().any(|w| word.eq_ignore_ascii_case(w)) && !sql[end..].trim_start().starts_with('(');
        if depth == 0 && (side || ENDS.iter().any(|w| word.eq_ignore_ascii_case(w))) {
            break;
        }
        i = end;
    }
    out.push_str(&sql[kept..i]);
    out
}

#[cfg(test)]
mod tests {
    use super::refused;

    #[test]
    fn a_wrong_pattern_of_any_condition_is_told() {
        for sql in [
            "select id from t where s ~ '('",
            "select id from t where not (null and s ~ '(') order by id",
            "select id from t where s similar to '(' limit 1",
            "select count(*) from t having max(s) ~ '('",
            "select a.id from t a left join t b on a.id = b.id and lower(b.s) ~ '(' where a.id = 1",
            "with q as (select * from t where s ~ '(') select * from q",
            "select id from t where id in (select id from t where s ~ '(') or id = 1",
            "select id from t where left(s, 2) ~ '(' union select 1",
        ] {
            assert_eq!(refused(sql).as_deref(), Some("invalid regular expression: parentheses () not balanced"), "{sql}");
        }
        for sql in [
            "select s ~ '(' from t",
            "select count(*) filter (where s ~ '(') from t",
            "select id from t where (s ~ '(') is null",
            "select id from t where s = ' ~ ''(''' or s ~ 'a'",
            "select distinct on (s ~ '(') id from t",
            "select id from t where id = (select 1) group by id",
        ] {
            assert_eq!(refused(sql), None, "{sql}");
        }
    }
}
