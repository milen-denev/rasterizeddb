//! An explicit `COLLATE "C"` over a case-insensitive column.
//!
//! The engine compares by the bytes, so `COLLATE "C"` says nothing new and
//! goes (`sql_scan::catalog_syntax`). In a statement that reads a table with
//! a case-insensitive column it does say something: `name = 'bob' COLLATE
//! "C"` is a comparison by the bytes. There what it stands on is written as
//! `(CASE WHEN TRUE THEN x END)`, the same value in the form that compares
//! by its bytes (`tokenizer::collate_rewrite`, `rql::collated`).

use crate::core::database::Database;
use crate::core::rql::collation;
use crate::core::sql_scan::{contains_ignore_ascii_case, is_identifier_byte, skip_quoted};

/// Words that end what a `COLLATE` can stand on: what follows one starts
/// anew.
const WORDS: &[&str] = &[
    "SELECT", "DISTINCT", "ALL", "FROM", "WHERE", "GROUP", "ORDER", "BY", "HAVING", "ON", "SET", "RETURNING", "USING", "VALUES",
    "LIMIT", "OFFSET", "AND", "OR", "NOT", "IN", "LIKE", "ILIKE", "BETWEEN", "IS", "WHEN", "THEN", "ELSE", "CASE", "AS", "WITH",
    "JOIN", "UNION", "INTERSECT", "EXCEPT", "ANY", "SOME", "EXISTS", "OVER", "FILTER", "PARTITION",
];

/// Clauses, by the word that starts each.
const CLAUSES: &[&str] = &["SELECT", "FROM", "WHERE", "GROUP", "ORDER", "HAVING", "ON", "SET", "RETURNING", "VALUES"];

/// One level of parentheses: where what precedes it starts, the clause at
/// this level, and whether its `SELECT` says `DISTINCT`.
struct Level {
    outer_operand: usize,
    clause: &'static str,
    distinct: bool,
}

/// `sql` with each `COLLATE "C"` (`"POSIX"`, `ucs_basic`) that decides a
/// comparison or an order written out, when it reads a table with a
/// case-insensitive column; `None` when there is nothing to change.
pub(super) fn written_out(database: &Database, sql: &str) -> Option<String> {
    if !contains_ignore_ascii_case(sql, b"collate") {
        return None;
    }
    let head = sql.trim_start();
    let starts = |word: &str| crate::core::sql_scan::starts_with_keyword(head, word);
    if starts("ALTER") || starts("CREATE") && !defines_by_a_query(head) {
        return None;
    }
    let reads_one = crate::core::rql::row_version::relations_named(sql)
        .iter()
        .any(|name| database.schema_view(name).is_some_and(|v| collation::any(&v.schema().fields)));
    if !reads_one {
        return None;
    }
    rewritten(sql)
}

/// `CREATE … VIEW` or `CREATE TABLE … AS`, which hold a query of their own.
fn defines_by_a_query(head: &str) -> bool {
    let mut words = head.split_whitespace().skip(1).take(4).map(|w| w.to_ascii_uppercase());
    words.any(|w| w == "VIEW" || w == "TABLE")
}

fn rewritten(sql: &str) -> Option<String> {
    let bytes = sql.as_bytes();
    let mut edits: Vec<(std::ops::Range<usize>, String)> = Vec::new();
    let mut levels = vec![Level { outer_operand: 0, clause: "", distinct: false }];
    let mut cases: Vec<usize> = Vec::new();
    // Where the operand that ends here started; whether a cast's type name
    // comes next, which belongs to it.
    let mut operand: Option<usize> = None;
    let mut type_next = false;
    let mut i = 0usize;
    while i < bytes.len() {
        let b = bytes[i];
        if b.is_ascii_whitespace() {
            i += 1;
            continue;
        }
        if let Some(end) = skip_quoted(bytes, i) {
            // A quoted name after a dot goes on; `E'…'` starts at its letter.
            let goes_on = i > 0 && (bytes[i - 1] == b'.' || is_identifier_byte(bytes[i - 1]));
            if !goes_on && !type_next {
                operand = Some(i);
            }
            type_next = false;
            i = end.max(i + 1);
            continue;
        }
        if is_identifier_byte(b) || b == b'$' || b >= 0x80 {
            let start = i;
            while i < bytes.len() && (is_identifier_byte(bytes[i]) || matches!(bytes[i], b'.' | b'$') || bytes[i] >= 0x80) {
                i += 1;
            }
            let word = &sql[start..i];
            if word.eq_ignore_ascii_case("COLLATE") {
                let Some((end, by_bytes)) = collation_name(sql, i) else { return None };
                if by_bytes && let Some(from) = operand {
                    let level = levels.last().expect("the statement's own");
                    match written_as(sql, from, end, level, levels.len() == 1) {
                        Some(tail) => {
                            edits.push((from..from, "(CASE WHEN TRUE THEN ".to_string()));
                            edits.push((start..end, tail));
                        }
                        // The value alone: any collation shows it alike.
                        None => {}
                    }
                }
                i = end;
                continue;
            }
            if word.eq_ignore_ascii_case("END") && let Some(from) = cases.pop() {
                operand = Some(from);
                continue;
            }
            if type_next {
                type_next = false;
                continue;
            }
            let Some(known) = WORDS.iter().find(|w| w.eq_ignore_ascii_case(word)) else {
                if start == 0 || bytes[start - 1] != b'"' {
                    operand = Some(start);
                }
                continue;
            };
            operand = None;
            if *known == "CASE" {
                cases.push(start);
            }
            let level = levels.last_mut().expect("the statement's own");
            if let Some(clause) = CLAUSES.iter().find(|c| *c == known) {
                level.clause = clause;
                level.distinct = false;
            }
            level.distinct |= *known == "DISTINCT" && level.clause == "SELECT";
            continue;
        }
        match b {
            b'(' | b'[' => {
                levels.push(Level { outer_operand: operand.unwrap_or(i), clause: "", distinct: false });
                operand = None;
            }
            b')' | b']' => {
                if levels.len() == 1 {
                    return None;
                }
                operand = levels.pop().map(|l| l.outer_operand);
            }
            b':' if bytes.get(i + 1) == Some(&b':') => {
                type_next = true;
                i += 2;
                continue;
            }
            _ => operand = None,
        }
        type_next = false;
        i += 1;
    }
    (!edits.is_empty()).then(|| crate::core::sql_scan::put_in(sql, edits))
}

/// The collation named after a `COLLATE` that ends at `at`: where the name
/// ends, and whether it is one of the bytes'.
fn collation_name(sql: &str, at: usize) -> Option<(usize, bool)> {
    let bytes = sql.as_bytes();
    let start = at + (sql[at..].len() - sql[at..].trim_start().len());
    let mut end = start;
    while end < bytes.len() {
        if bytes[end] == b'"' {
            end = crate::core::sql_scan::quoted_end(bytes, end, b'"');
        } else if is_identifier_byte(bytes[end]) || bytes[end] == b'.' {
            end += 1;
        } else {
            break;
        }
    }
    if end == start {
        return None;
    }
    let name = sql[start..end].replace('"', "").to_ascii_lowercase();
    let name = name.strip_prefix("pg_catalog.").unwrap_or(&name);
    Some((end, matches!(name, "c" | "posix" | "ucs_basic")))
}

/// What the `COLLATE` over the operand from `from`, which ends at `end`, is
/// written as after `(CASE WHEN TRUE THEN x`; `None` where it stands on a
/// whole select item that is only shown.
fn written_as(sql: &str, from: usize, end: usize, level: &Level, outermost: bool) -> Option<String> {
    let last_word = |text: &str| -> String {
        let text = text.trim_end();
        let start = text.bytes().rposition(|b| !is_identifier_byte(b)).map_or(0, |p| p + 1);
        text[start..].to_ascii_uppercase()
    };
    let before = sql[..from].trim_end();
    let begins = before.ends_with(',') || matches!(last_word(before).as_str(), "SELECT" | "DISTINCT" | "RETURNING");
    let after = sql[end..].trim_start();
    let next = after.split(|c: char| !(c.is_ascii_alphanumeric() || c == '_')).next().unwrap_or("").to_ascii_uppercase();
    let ends = after.is_empty() || after.starts_with([',', ')', ';']) || next == "AS" || next == "FROM";
    let whole_item = begins && ends && matches!(level.clause, "SELECT" | "RETURNING");
    if !whole_item {
        return Some(" END)".to_string());
    }
    // A derived table's column is compared by what reads it.
    if !level.distinct && outermost {
        return None;
    }
    // Named as the column it stands on.
    let named = if next == "AS" { String::new() } else { crate::core::rql::join::pg_column_name(operand_text(sql, from, end)) };
    Some(match named.as_str() {
        "" | "?column?" => " END)".to_string(),
        name => format!(" END) AS {}", collation::ident(name)),
    })
}

/// The operand from `from`, without the `COLLATE` that ends at `end`.
fn operand_text(sql: &str, from: usize, end: usize) -> &str {
    let text = &sql[from..end];
    let at = text.to_ascii_uppercase().rfind("COLLATE").unwrap_or(text.len());
    text[..at].trim()
}

#[cfg(test)]
mod tests {
    use super::rewritten;

    #[test]
    fn what_it_stands_on_compares_by_its_bytes() {
        for (sql, expected) in [
            (
                r#"SELECT id, a = 'q' COLLATE "C" FROM ci"#,
                Some("SELECT id, a = (CASE WHEN TRUE THEN 'q'  END) FROM ci"),
            ),
            (
                r#"SELECT id FROM ci WHERE t.a COLLATE "C" = 'q' OR id = 3"#,
                Some("SELECT id FROM ci WHERE (CASE WHEN TRUE THEN t.a  END) = 'q' OR id = 3"),
            ),
            (
                r#"SELECT id FROM ci ORDER BY lower(a) COLLATE "POSIX", id"#,
                Some("SELECT id FROM ci ORDER BY (CASE WHEN TRUE THEN lower(a)  END), id"),
            ),
            (
                r#"SELECT DISTINCT a COLLATE "C" FROM ci"#,
                Some("SELECT DISTINCT (CASE WHEN TRUE THEN a  END) AS a FROM ci"),
            ),
            (
                r#"SELECT (a || 'x')::text COLLATE "C" = 'qx' FROM ci"#,
                Some("SELECT (CASE WHEN TRUE THEN (a || 'x')::text  END) = 'qx' FROM ci"),
            ),
            (r#"SELECT a COLLATE "C" AS x, b FROM ci"#, None),
            (r#"SELECT a COLLATE "default" = 'q' FROM ci"#, None),
            (r#"SELECT 'COLLATE "C"' = a FROM ci"#, None),
        ] {
            assert_eq!(rewritten(sql).as_deref(), expected, "{sql}");
        }
    }
}
