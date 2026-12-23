//! `SELECT v + 1 n` as `SELECT v + 1 AS n`, in every query of a statement:
//! a derived table, a `WITH`, the query of an `INSERT` or a `CREATE TABLE
//! AS`, a branch of a set operation. The reader of a select list takes the
//! last word for a part of the expression ("Column 'v + 1 n' not found").

use crate::core::sql_scan::{bare_select_aliases, contains_ignore_ascii_case, is_identifier_byte, skip_quoted, starts_with_keyword};

/// `sql` with each such alias written with its `AS`; `None` when nothing
/// changes.
pub(crate) fn written(sql: &str) -> Option<String> {
    let lead = sql.len() - sql.trim_start().len();
    let opens = starts_with_keyword(&sql[lead..], "SELECT");
    let after = if opens { lead + "SELECT".len() } else { lead };
    if !contains_ignore_ascii_case(&sql[after..], b"select") {
        return if opens { bare_select_aliases(sql) } else { None };
    }
    let mut text = sql.to_string();
    // Where each one written began, and by how much it grew or shrank.
    let mut grown: Vec<(usize, isize)> = Vec::new();
    // From the last one, so the places of those before it stay.
    for (start, was_end) in selects(sql).into_iter().rev() {
        // Those inside it are done: it ends that much later.
        let by: isize = grown.iter().filter(|(at, _)| *at < was_end).map(|(_, by)| *by).sum();
        let end = was_end.saturating_add_signed(by);
        let Some(written) = bare_select_aliases(&text[start..end]) else { continue };
        let blanks = text[start..end].len() - text[start..end].trim_end().len();
        let blank = if blanks > 0 { " " } else { "" };
        let next = format!("{}{written}{blank}{}", &text[..start], &text[end..]);
        grown.push((start, next.len() as isize - text.len() as isize));
        text = next;
    }
    (!grown.is_empty()).then_some(text)
}

/// Each `SELECT` of `sql` with where its query, or its branch of a set
/// operation, ends.
fn selects(sql: &str) -> Vec<(usize, usize)> {
    let bytes = sql.as_bytes();
    let mut found: Vec<(usize, usize)> = Vec::new();
    // For each open bracket, the place in `found` of the query being read.
    let mut open: Vec<Option<usize>> = vec![None];
    let mut i = 0usize;
    while i < bytes.len() {
        if let Some(end) = skip_quoted(bytes, i) {
            i = end.max(i + 1);
            continue;
        }
        match bytes[i] {
            b'(' => open.push(None),
            b')' => {
                if let Some(Some(at)) = open.pop() {
                    found[at].1 = i;
                }
                if open.is_empty() {
                    return Vec::new();
                }
            }
            b if b.is_ascii_alphabetic() && (i == 0 || !(is_identifier_byte(bytes[i - 1]) || bytes[i - 1] == b'.')) => {
                let end = i + bytes[i..].iter().take_while(|b| is_identifier_byte(**b)).count();
                let word = &sql[i..end];
                let ends = ["UNION", "INTERSECT", "EXCEPT"].iter().any(|w| word.eq_ignore_ascii_case(w));
                if ends && let Some(at) = open.last_mut().and_then(Option::take) {
                    found[at].1 = i;
                }
                if word.eq_ignore_ascii_case("SELECT") {
                    found.push((i, bytes.len()));
                    if let Some(last) = open.last_mut() {
                        *last = Some(found.len() - 1);
                    }
                }
                i = end;
                continue;
            }
            _ => {}
        }
        i += 1;
    }
    found
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_alias_is_written_in_every_query() {
        for (sql, expected) in [
            ("SELECT v + 1 n FROM t", "SELECT v + 1 AS n FROM t"),
            ("SELECT * FROM (SELECT v + 1 n, 'é' || w x FROM t) s", "SELECT * FROM (SELECT v + 1 AS n, 'é' || w x FROM t) s"),
            ("SELECT count(*) c FROM (SELECT v + 1 n FROM t ) s", "SELECT count(*) AS c FROM (SELECT v + 1 AS n FROM t ) s"),
            ("INSERT INTO u SELECT v + 1 n FROM t", "INSERT INTO u SELECT v + 1 AS n FROM t"),
            ("WITH a AS (SELECT 1 x) SELECT v + 1 n FROM t", "WITH a AS (SELECT 1 AS x) SELECT v + 1 AS n FROM t"),
            ("SELECT (SELECT 1 x) y, (SELECT 2 z) FROM t", "SELECT (SELECT 1 AS x) AS y, (SELECT 2 AS z) FROM t"),
            ("SELECT 1 x UNION ALL SELECT v + 1 n FROM t ORDER BY 1", "SELECT 1 AS x UNION ALL SELECT v + 1 AS n FROM t ORDER BY 1"),
        ] {
            assert_eq!(written(sql).as_deref(), Some(expected), "{sql}");
        }
        for same in [
            "SELECT v FROM t",
            "INSERT INTO t VALUES (1)",
            "SELECT * FROM (SELECT v n FROM t) s",
            "SELECT 'SELECT v + 1 n FROM t' FROM t",
            "SELECT * FROM (SELECT v AS n FROM t WHERE w = 1) s",
        ] {
            assert_eq!(written(same), None, "{same}");
        }
    }
}
