//! `x AT LOCAL`: `x AT TIME ZONE` the session's zone, which is asked for when
//! the statement runs.

use crate::core::sql_scan::{contains_ignore_ascii_case, is_identifier_byte, skip_quoted};

const ZONE: &str = "TIME ZONE current_setting('TimeZone')";

/// `sql` with each `AT LOCAL` written out, `None` when it has none.
pub(crate) fn rewrite(sql: &str) -> Option<String> {
    if !contains_ignore_ascii_case(sql, b"local") {
        return None;
    }
    let bytes = sql.as_bytes();
    let mut edits: Vec<(std::ops::Range<usize>, String)> = Vec::new();
    let mut after_at = false;
    let mut i = 0;
    while i < bytes.len() {
        if let Some(end) = skip_quoted(bytes, i) {
            i = end.max(i + 1);
            after_at = false;
            continue;
        }
        if !is_identifier_byte(bytes[i]) {
            after_at &= bytes[i].is_ascii_whitespace();
            i += 1;
            continue;
        }
        let end = i + bytes[i..].iter().take_while(|b| is_identifier_byte(**b)).count();
        let word = &sql[i..end];
        let part = i > 0 && bytes[i - 1] == b'.';
        if after_at && word.eq_ignore_ascii_case("LOCAL") {
            edits.push((i..end, ZONE.to_string()));
        }
        // (Not the first word of a statement, nor a name's part.)
        after_at = word.eq_ignore_ascii_case("AT") && !part && !sql[..i].trim_end().is_empty();
        i = end;
    }
    (!edits.is_empty()).then(|| crate::core::sql_scan::put_in(sql, edits))
}

#[cfg(test)]
mod tests {
    use super::rewrite;

    #[test]
    fn at_local_is_the_zone_of_the_session() {
        assert_eq!(rewrite("SELECT ts at  local FROM t").unwrap(), "SELECT ts at  TIME ZONE current_setting('TimeZone') FROM t");
        for sql in ["SET LOCAL a = 1", "SELECT 'at local'", "SELECT at, local FROM t", "SELECT t.at local FROM t", "SELECT \"at\" local"] {
            assert_eq!(rewrite(sql), None, "{sql}");
        }
    }
}
