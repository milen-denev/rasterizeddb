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

/// What the readers of a condition say of a number that stands as one, each in
/// its own words.
const OF_A_NUMBER: &[&str] = &[
    "Unexpected end of token stream",
    "expected comparison operator, got",
    "is not a comparison",
    "NOT over '",
    "tests no aggregate, and the query has no GROUP BY",
    "uses CASE WHEN, which is not supported",
    "function 'not' is not supported",
    "unknown column or unsupported keyword 'values'",
    "' not found in schema",
    "\" does not exist",
];

/// PostgreSQL's message (42804) for `sql`, which failed with `message`, where
/// a number stands in it as a condition: `WHERE 3`, `a AND (0)`, `NOT (SELECT
/// 1)`. Asked of a statement that failed alone: no reader takes a number for
/// a truth value.
pub(crate) fn number_as_condition(sql: &str, message: &str) -> Option<String> {
    if !OF_A_NUMBER.iter().any(|m| message.contains(m)) || starts_with(sql, "CREATE") || starts_with(sql, "ALTER") {
        return None;
    }
    let bytes = sql.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        if let Some(end) = skip_quoted(bytes, i) {
            i = end.max(i + 1);
            continue;
        }
        if !bytes[i].is_ascii_digit() {
            // (The digits of a name are its own.)
            let name = if is_identifier_byte(bytes[i]) { bytes[i..].iter().take_while(|b| is_identifier_byte(**b)).count() } else { 1 };
            i += name.max(1);
            continue;
        }
        let end = i + bytes[i..].iter().take_while(|b| b.is_ascii_digit() || **b == b'.').count();
        if let Some(clause) = condition_around(sql, i, end) {
            let digits = &sql[i..end];
            let said = match digits.parse::<i64>() {
                Ok(n) if n <= i64::from(i32::MAX) => "integer",
                Ok(_) => "bigint",
                Err(_) => "numeric",
            };
            return Some(format!("argument of {clause} must be type boolean, not type {said}"));
        }
        i = end;
    }
    None
}

/// The clause that has the number at `start..end` for a condition, as
/// PostgreSQL names it; `None` where it is part of something else.
fn condition_around(sql: &str, start: usize, end: usize) -> Option<&'static str> {
    let (mut before, mut after) = (sql[..start].trim_end(), sql[end..].trim_start());
    if let Some(unsigned) = before.strip_suffix(['-', '+']) {
        before = unsigned.trim_end();
    }
    // Out of the parentheses around it, and of a query of it alone.
    while let (Some(outer), Some(rest)) = (before.strip_suffix('('), after.strip_prefix(')')) {
        (before, after) = (outer.trim_end(), rest.trim_start());
    }
    for word in ["SELECT", "VALUES"] {
        if let Some(outer) = before_word(before, word).and_then(|b| b.trim_end().strip_suffix('('))
            && let Some(rest) = after.strip_prefix(')')
        {
            (before, after) = (outer.trim_end(), rest.trim_start());
            while let (Some(outer), Some(rest)) = (before.strip_suffix('('), after.strip_prefix(')')) {
                (before, after) = (outer.trim_end(), rest.trim_start());
            }
        }
    }
    let is_before = |word: &str| before_word(before, word).is_some();
    if is_before("NOT") {
        return closes_operand(after).then_some("NOT");
    }
    let opens = before.ends_with(['(', ',']) || ["WHERE", "HAVING", "ON", "AND", "OR", "SELECT"].iter().any(|w| is_before(w)) || opens_a_case(before);
    if !opens || !closes_operand(after) {
        return None;
    }
    let connected = |word: &str| is_before(word) || after_word(after, word).is_some();
    if connected("AND") && !is_bound(before, after) {
        return Some("AND");
    }
    if connected("OR") {
        return Some("OR");
    }
    if let Some(outer) = before_word(before, "WHERE") {
        let filter = outer.trim_end().strip_suffix('(').is_some_and(|b| before_word(b.trim_end(), "FILTER").is_some());
        return Some(if filter { "FILTER" } else { "WHERE" });
    }
    if is_before("HAVING") {
        return Some("HAVING");
    }
    // (Of a `DISTINCT ON`, an index or a trigger there are parentheses or a
    // name behind it.)
    if is_before("ON") {
        return Some("JOIN/ON");
    }
    opens_a_case(before).then_some("CASE/WHEN")
}

/// Whether the `AND` beside a number is that of a `BETWEEN`: one stands
/// before it with no `AND` of its own yet.
fn is_bound(before: &str, after: &str) -> bool {
    let words = |text: &str| -> Vec<String> {
        text.split(|c: char| !is_word(c)).filter(|w| !w.is_empty()).map(str::to_ascii_uppercase).collect()
    };
    let words = words(before);
    let Some(between) = words.iter().rposition(|w| w == "BETWEEN") else { return false };
    let ands = words[between..].iter().filter(|w| *w == "AND").count();
    // `x BETWEEN 1 AND 3`: the 1 has it after it, the 3 before.
    ands == 0 && after_word(after, "AND").is_some() || ands == 1 && before_word(before, "AND").is_some()
}

/// Whether a condition of a `CASE` that has no value of its own is what
/// follows `before`.
fn opens_a_case(before: &str) -> bool {
    let Some(head) = before_word(before, "WHEN") else { return false };
    // The `CASE` it is of: one that no `END` has closed since.
    let mut closed = 0usize;
    let mut rest = head;
    loop {
        rest = rest.trim_end_matches(|c: char| !is_word(c));
        let word = &rest[rest.trim_end_matches(is_word).len()..];
        if word.eq_ignore_ascii_case("END") {
            closed += 1;
        } else if word.eq_ignore_ascii_case("CASE") {
            if closed == 0 {
                let own = head[rest.len()..].trim_start();
                return own.is_empty() || after_word(own, "WHEN").is_some();
            }
            closed -= 1;
        } else if word.is_empty() {
            return false;
        }
        rest = &rest[..rest.len() - word.len()];
    }
}

fn is_word(c: char) -> bool {
    c.is_ascii_alphanumeric() || c == '_'
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_number_that_stands_as_a_condition_is_told() {
        let said = |sql: &str| number_as_condition(sql, "Unexpected end of token stream");
        for (sql, clause, ty) in [
            ("SELECT id FROM t WHERE 3", "WHERE", "integer"),
            ("SELECT id FROM t WHERE ((3))", "WHERE", "integer"),
            ("SELECT id FROM t WHERE (VALUES (3)) ORDER BY 1", "WHERE", "integer"),
            ("SELECT id FROM t WHERE (SELECT 3)", "WHERE", "integer"),
            ("SELECT id FROM t WHERE 1.5", "WHERE", "numeric"),
            ("SELECT id FROM t WHERE -3000000000", "WHERE", "bigint"),
            ("SELECT id FROM t WHERE v BETWEEN 1 AND 2 AND (3)", "AND", "integer"),
            ("SELECT id FROM t WHERE v = 10 OR 0", "OR", "integer"),
            ("SELECT id FROM t WHERE 1 AND v = 10", "AND", "integer"),
            ("SELECT id FROM t WHERE a = 'WHERE 3' AND NOT (0)", "NOT", "integer"),
            ("SELECT count(*) FROM t2 HAVING 3", "HAVING", "integer"),
            ("SELECT count(*) FILTER (WHERE 1) FROM t", "FILTER", "integer"),
            ("SELECT 1 FROM t JOIN u ON 1", "JOIN/ON", "integer"),
            ("SELECT CASE WHEN b THEN CASE v WHEN 7 THEN 1 END WHEN 1 THEN 2 END", "CASE/WHEN", "integer"),
        ] {
            assert_eq!(said(sql), Some(format!("argument of {clause} must be type boolean, not type {ty}")), "{sql}");
        }
        for sql in [
            "SELECT id FROM t WHERE v = 3 AND w = 4",
            "SELECT id FROM t WHERE v BETWEEN 1 AND 3",
            "SELECT id FROM t3 WHERE v IN (3, 4) LIMIT 1",
            "SELECT CASE v WHEN 1 THEN 2 ELSE 3 END, 5 FROM t",
            "SELECT 3 + 4 WHERE v > (SELECT 3)",
            "SELECT 1, f(2), (3) FROM t",
        ] {
            assert_eq!(said(sql), None, "{sql}");
        }
        assert_eq!(number_as_condition("SELECT 1 WHERE 3", "division by zero"), None);
    }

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
