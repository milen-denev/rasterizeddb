//! `WHERE 'yes' = true`, `'no' IS NOT TRUE`, `NOT 'off'`: a string constant
//! where a boolean stands, as the `TRUE` or `FALSE` it spells. The readers of
//! a condition took it for text, so `'maybe' = true` was false and `'yes' IS
//! TRUE` a syntax error where PostgreSQL reads the constant at the type
//! beside it, and refuses one that is no boolean.

use crate::core::sql_scan::{contains_ignore_ascii_case, is_identifier_byte, put_in, skip_quoted};
use crate::core::value_codec::parse_bool;

type Refusal = (&'static str, String);

/// `sql` with each such constant as the keyword it spells; `None` when there
/// is none.
///
/// Only the words beside a quoted string are read, so a statement of many
/// values costs one search for its quotes.
pub(crate) fn rewrite(sql: &str) -> Result<Option<String>, Refusal> {
    let bytes = sql.as_bytes();
    let Some(first) = memchr::memchr(b'\'', bytes) else { return Ok(None) };
    // A type's `DEFAULT` or a stored text is no condition.
    if starts_with(sql, "CREATE") || starts_with(sql, "ALTER") || starts_with(sql, "COMMENT") {
        return Ok(None);
    }
    let mut edits = Vec::new();
    // Asked once, and only by an `AND` before a constant.
    let mut between: Option<bool> = None;
    let mut i = memchr::memchr3(b'\'', b'"', b'$', bytes).unwrap_or(first);
    while i < bytes.len() {
        let Some(end) = skip_quoted(bytes, i) else {
            i = next_quote(bytes, i + 1);
            continue;
        };
        // `E'…'`, `B'…'` and `U&'…'` are read by their prefix.
        let prefixed = bytes[..i].last().is_some_and(|b| is_identifier_byte(*b) || *b == b'&');
        if bytes[i] == b'\'' && end > i + 1 && bytes[end - 1] == b'\'' && !prefixed {
            match stands_for(sql, i, end, &mut between) {
                Stands::Boolean => {
                    let value = sql[i + 1..end - 1].replace("''", "'");
                    match parse_bool(&value) {
                        Some(b) => edits.push((i..end, if b { "TRUE" } else { "FALSE" }.to_string())),
                        None => return Err(("22P02", format!("invalid input syntax for type boolean: \"{value}\""))),
                    }
                }
                Stands::Text => return Err(("42883", "operator does not exist: text = boolean".to_string())),
                Stands::Other => {}
            }
        }
        i = next_quote(bytes, end.max(i + 1));
    }
    Ok((!edits.is_empty()).then(|| put_in(sql, edits)))
}

enum Stands {
    Boolean,
    /// Cast to text, beside `=` and a boolean: an operator there is not.
    Text,
    Other,
}

fn next_quote(bytes: &[u8], from: usize) -> usize {
    if from >= bytes.len() {
        return bytes.len();
    }
    memchr::memchr3(b'\'', b'"', b'$', &bytes[from..]).map_or(bytes.len(), |p| from + p)
}

fn starts_with(sql: &str, word: &str) -> bool {
    crate::core::sql_scan::starts_with_keyword(sql.trim_start(), word)
}

/// What the constant at `start..end` is by the words beside it.
fn stands_for(sql: &str, start: usize, end: usize, between: &mut Option<bool>) -> Stands {
    let after = sql[end..].trim_start();
    let before = sql[..start].trim_end();
    // One of a list's values, as most constants of an INSERT are.
    if before.ends_with(['(', ',']) && after.starts_with([',', ')']) {
        return Stands::Other;
    }
    // `'yes' = true`, `'yes' IS DISTINCT FROM false`, `'yes' IS TRUE`.
    if opens_operand(before) {
        if let Some(rest) = after_comparison(after) {
            return if is_boolean_operand(rest) { Stands::Boolean } else { Stands::Other };
        }
        if let Some(rest) = after_word(after, "IS") {
            let rest = after_word(rest, "NOT").unwrap_or(rest);
            let tested = ["TRUE", "FALSE", "UNKNOWN"].iter().any(|w| after_word(rest, w).is_some());
            return if tested { Stands::Boolean } else { Stands::Other };
        }
        if let Some(cast) = after.strip_prefix("::") {
            let cast = cast.trim_start();
            let text = ["TEXT", "VARCHAR"].iter().find_map(|w| after_word(cast, w));
            return match text.and_then(|t| t.strip_prefix('=')) {
                Some(rest) if is_boolean_operand(rest.trim_start()) => Stands::Text,
                _ => Stands::Other,
            };
        }
    }
    if !closes_operand(after) {
        return Stands::Other;
    }
    // `true = 'yes'`.
    if let Some(left) = before_comparison(before) {
        let left = left.trim_end();
        let word = ["TRUE", "FALSE"].iter().find_map(|w| before_word(left, w));
        return if word.is_some_and(opens_operand) { Stands::Boolean } else { Stands::Other };
    }
    // `NOT 'no'`, `a OR 'yes'`, `CASE WHEN 'on' THEN`: the constant is the
    // whole of a condition.
    if before_word(before, "NOT").is_some() || before_word(before, "OR").is_some() {
        return Stands::Boolean;
    }
    if ["WHERE", "HAVING"].iter().any(|w| before_word(before, w).is_some()) {
        return Stands::Boolean;
    }
    if before_word(before, "WHEN").is_some_and(|b| before_word(b.trim_end(), "CASE").is_some()) {
        return Stands::Boolean;
    }
    let connected = after_word(after, "AND").is_some() || after_word(after, "OR").is_some();
    if connected && (before.ends_with(['(', ',']) || before_word(before, "SELECT").is_some()) {
        return Stands::Boolean;
    }
    if before_word(before, "AND").is_some() {
        // `x BETWEEN 'a' AND 'b'` is a bound.
        let bounds = *between.get_or_insert_with(|| contains_ignore_ascii_case(sql, b"between"));
        return if bounds { Stands::Other } else { Stands::Boolean };
    }
    Stands::Other
}

/// Whether an operand may begin after `before`: what follows is not the rest
/// of a longer expression, nor the text of a typed constant (`date '…'`).
fn opens_operand(before: &str) -> bool {
    let before = before.trim_end();
    before.is_empty()
        || before.ends_with(['(', ','])
        || ["WHERE", "AND", "OR", "NOT", "ON", "HAVING", "WHEN", "THEN", "ELSE", "SELECT"]
            .iter()
            .any(|w| before_word(before, w).is_some())
}

/// Whether nothing of `after` belongs to the operand before it.
fn closes_operand(after: &str) -> bool {
    match after.bytes().next() {
        None | Some(b')' | b',' | b';') => true,
        Some(b) if b.is_ascii_alphabetic() => [
            "AND", "OR", "THEN", "ELSE", "END", "GROUP", "ORDER", "LIMIT", "OFFSET", "FETCH", "FOR", "HAVING", "UNION",
            "INTERSECT", "EXCEPT", "RETURNING", "WINDOW", "WHERE", "AS", "FROM", "JOIN", "LEFT", "RIGHT", "FULL", "INNER",
            "CROSS",
        ]
        .iter()
        .any(|w| after_word(after, w).is_some()),
        _ => false,
    }
}

fn is_boolean_operand(text: &str) -> bool {
    ["TRUE", "FALSE"].iter().find_map(|w| after_word(text, w)).is_some_and(closes_operand)
}

/// What follows the comparison `text` begins with.
fn after_comparison(text: &str) -> Option<&str> {
    if let Some(rest) = after_word(text, "IS") {
        let rest = after_word(rest, "NOT").unwrap_or(rest);
        return after_word(after_word(rest, "DISTINCT")?, "FROM");
    }
    let rest = ["<>", "!=", "<=", ">=", "=", "<", ">"].iter().find_map(|op| text.strip_prefix(*op))?;
    Some(rest.trim_start())
}

/// What stands before the comparison `text` ends with.
fn before_comparison(text: &str) -> Option<&str> {
    if let Some(rest) = before_word(text, "FROM") {
        let rest = before_word(rest.trim_end(), "DISTINCT")?.trim_end();
        let rest = before_word(rest, "NOT").unwrap_or(rest).trim_end();
        return before_word(rest, "IS");
    }
    ["<>", "!=", "<=", ">=", "=", "<", ">"].iter().find_map(|op| text.strip_suffix(*op))
}

fn after_word<'a>(text: &'a str, word: &str) -> Option<&'a str> {
    crate::core::sql_scan::starts_with_keyword(text, word).then(|| text[word.len()..].trim_start())
}

fn before_word<'a>(text: &'a str, word: &str) -> Option<&'a str> {
    let bytes = text.as_bytes();
    let at = bytes.len().checked_sub(word.len())?;
    let whole = bytes[at..].eq_ignore_ascii_case(word.as_bytes())
        && !bytes[..at].last().is_some_and(|b| is_identifier_byte(*b) || matches!(b, b'.' | b'$'));
    whole.then(|| &text[..at])
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_constant_beside_a_boolean_is_one() {
        for (sql, expected) in [
            ("SELECT 1 WHERE 'yes' = true", "SELECT 1 WHERE TRUE = true"),
            ("SELECT 1 WHERE true<>'of'", "SELECT 1 WHERE true<>FALSE"),
            ("SELECT 'n' IS NOT TRUE", "SELECT FALSE IS NOT TRUE"),
            ("SELECT 1 WHERE a AND NOT 'no'", "SELECT 1 WHERE a AND NOT FALSE"),
            ("SELECT 1 WHERE true IS NOT DISTINCT FROM 'on'", "SELECT 1 WHERE true IS NOT DISTINCT FROM TRUE"),
            ("SELECT 1 WHERE (' T ' OR a = 'x')", "SELECT 1 WHERE (TRUE OR a = 'x')"),
            ("SELECT CASE WHEN 'on' THEN 'on' END", "SELECT CASE WHEN TRUE THEN 'on' END"),
        ] {
            assert_eq!(rewrite(sql).unwrap().as_deref(), Some(expected), "{sql}");
        }
    }

    #[test]
    fn any_other_constant_is_left() {
        for sql in [
            "SELECT 'yes', 'no' FROM t WHERE a = 'yes'",
            "SELECT 1 WHERE date '2024-01-01' = true",
            "SELECT 1 WHERE a BETWEEN 'a' AND 'z'",
            "SELECT 1 WHERE a || 'yes' = true",
            "SELECT 1 WHERE NOT 'a' LIKE 'b'",
            "SELECT CASE v WHEN 'yes' THEN 1 WHEN 'no' THEN 2 END",
            "SELECT 1 WHERE E'yes' = true",
            "SELECT $$ 'yes' = true $$",
            "SELECT \"'yes' = true\" FROM t",
            "SELECT 1 WHERE 'yes'::text <> a",
            "INSERT INTO t VALUES ('yes', 'no')",
        ] {
            assert_eq!(rewrite(sql).unwrap(), None, "{sql}");
        }
    }

    #[test]
    fn what_is_no_boolean_is_refused() {
        for (sql, code) in [
            ("SELECT 1 WHERE 'maybe' = true", "22P02"),
            ("SELECT 1 WHERE '' IS TRUE", "22P02"),
            ("SELECT 1 WHERE 'o'", "22P02"),
            ("SELECT 1 WHERE 'yes'::text = true", "42883"),
        ] {
            assert_eq!(rewrite(sql).unwrap_err().0, code, "{sql}");
        }
    }
}
