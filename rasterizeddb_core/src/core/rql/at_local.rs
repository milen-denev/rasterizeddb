//! `x AT LOCAL`: `x AT TIME ZONE` the session's zone, which is asked for when
//! the statement runs.

use crate::core::sql_scan::{contains_ignore_ascii_case, is_identifier_byte, skip_comment, skip_quoted};

const ZONE: &str = "TIME ZONE current_setting('TimeZone')";

/// `sql` with each `AT LOCAL` written out, `None` when it has none.
pub(crate) fn rewrite(sql: &str) -> Option<String> {
    if !contains_ignore_ascii_case(sql, b"local") {
        return None;
    }
    let bytes = sql.as_bytes();
    let mut edits: Vec<(std::ops::Range<usize>, String)> = Vec::new();
    let mut after_at = false;
    // Where the last thing that is no blank and no comment ended.
    let mut read = 0;
    let mut i = 0;
    while i < bytes.len() {
        if let Some(end) = skip_comment(bytes, i) {
            i = end.max(i + 1);
            continue;
        }
        if let Some(end) = skip_quoted(bytes, i) {
            i = end.max(i + 1);
            after_at = false;
            read = i;
            continue;
        }
        if !is_identifier_byte(bytes[i]) {
            let blank = bytes[i].is_ascii_whitespace();
            after_at &= blank;
            i += 1;
            if !blank {
                read = i;
            }
            continue;
        }
        let end = i + bytes[i..].iter().take_while(|b| is_identifier_byte(**b)).count();
        let word = &sql[i..end];
        let part = i > 0 && bytes[i - 1] == b'.';
        if after_at && word.eq_ignore_ascii_case("LOCAL") {
            edits.push((i..end, ZONE.to_string()));
        }
        // (Not a name's part, nor a name where a value begins: `SELECT at local`.)
        after_at = word.eq_ignore_ascii_case("AT") && !part && ends_a_value(&sql[..read]);
        i = end;
        read = i;
    }
    (!edits.is_empty()).then(|| crate::core::sql_scan::put_in(sql, edits))
}

/// Whether what is read so far ends in a value, for an operator to follow.
fn ends_a_value(before: &str) -> bool {
    let Some(last) = before.bytes().last() else { return false };
    if !is_identifier_byte(last) {
        return !b",(=<>+-*/%|&!~^#@[;:".contains(&last);
    }
    let start = before.bytes().rposition(|b| !is_identifier_byte(b)).map_or(0, |at| at + 1);
    // (`t.from` is a column.)
    if start > 0 && before.as_bytes()[start - 1] == b'.' {
        return true;
    }
    const OPEN: [&str; 37] = [
        "ALL", "AND", "ANY", "AS", "ASYMMETRIC", "BETWEEN", "BY", "CASE", "DEFAULT", "DISTINCT", "ELSE", "EXCEPT", "FROM", "HAVING",
        "ILIKE", "IN", "INTERSECT", "INTO", "IS", "JOIN", "LATERAL", "LIKE", "LIMIT", "NOT", "OFFSET", "ON", "ONLY", "OR", "RETURNING",
        "SELECT", "SET", "SYMMETRIC", "THEN", "TO", "UNION", "WHEN", "WHERE",
    ];
    !OPEN.iter().any(|word| before[start..].eq_ignore_ascii_case(word))
}

#[cfg(test)]
mod tests {
    use super::rewrite;

    #[test]
    fn at_local_is_the_zone_of_the_session() {
        assert_eq!(rewrite("SELECT ts at  local FROM t").unwrap(), "SELECT ts at  TIME ZONE current_setting('TimeZone') FROM t");
        for sql in ["SELECT CASE WHEN true THEN ts AT LOCAL END", "SELECT f(x) AT LOCAL", "SELECT t.from AT LOCAL", "SELECT '10:00'::timetz at local", "SELECT ts /* from */ AT LOCAL", "SELECT ts -- from\n AT /* c */ LOCAL"] {
            assert!(rewrite(sql).is_some(), "{sql}");
        }
        for sql in ["SELECT at local FROM t", "SELECT 1, at local FROM t", "SELECT 1 FROM at local", "SELECT (at) local", "SELECT 1 + at local FROM t", "SELECT /* c */ at local FROM t"] {
            assert_eq!(rewrite(sql), None, "{sql}");
        }
        for sql in ["SET LOCAL a = 1", "SELECT 'at local'", "SELECT at, local FROM t", "SELECT t.at local FROM t", "SELECT \"at\" local"] {
            assert_eq!(rewrite(sql), None, "{sql}");
        }
    }
}
