//! `x::double precision` as `x::float8`, and the other type names of several
//! words, in a query or a write. A cast after `::` has no parentheses to end
//! it, so each reader had to know where such a name stops: one took `total`
//! in `x::timestamp(0) with time zone total` for a part of the type, another
//! took `precision` for an alias.
//!
//! What is stored as it was written (a view's query, a default, a check) is
//! left alone; a view's is read here when the view is.

use super::lock_set::{Tok, find_at_depth, is_kw, tokens_spanned};
use crate::core::sql_scan::{contains_ignore_ascii_case, is_identifier_byte, skip_quoted, starts_with_keyword};

/// `sql` with each such cast in one word; `None` when it has none.
pub(crate) fn one_word(sql: &str) -> Option<String> {
    if !sql.contains("::") {
        return None;
    }
    const SECOND: [&[u8]; 5] = [b"precision", b"varying", b"national", b"time zone", b"interval"];
    if !SECOND.iter().any(|w| contains_ignore_ascii_case(sql, w)) || !runs(sql) {
        return None;
    }
    let bytes = sql.as_bytes();
    let mut out = String::new();
    let mut copied = 0;
    // The string read last, for `'3'::interval hour`.
    let mut literal: Option<(usize, usize)> = None;
    let mut i = 0;
    while i < bytes.len() {
        if let Some(end) = skip_quoted(bytes, i) {
            let end = end.max(i + 1);
            literal = (bytes[i] == b'\'').then_some((i, end));
            i = end;
            continue;
        }
        if bytes[i] == b':' && bytes.get(i + 1) == Some(&b':') {
            let at = i + 2 + blanks(&sql[i + 2..]);
            if let Some((name, len)) = in_one_word(&sql[at..]) {
                out.push_str(&sql[copied..at]);
                out.push_str(&name);
                copied = at + len;
                i = copied;
                continue;
            }
            // `'3'::interval hour` is three hours: a number alone is of the
            // last field named.
            if let Some((start, end)) = literal
                && sql[end..i].trim().is_empty()
                && start >= copied
                && let Some((first, last)) = interval_fields(&sql[at..])
                && let Some(value) = with_field(&sql[start + 1..end - 1], first, last)
            {
                out.push_str(&sql[copied..start]);
                out.push_str(&format!("'{value}'"));
                copied = end;
            }
            i = at;
            continue;
        }
        i += 1;
    }
    if copied == 0 {
        return None;
    }
    out.push_str(&sql[copied..]);
    Some(out)
}

/// Whether `sql` is run and not kept: a query, a write, `CREATE TABLE … AS`.
fn runs(sql: &str) -> bool {
    let text = sql.trim_start().trim_start_matches('(').trim_start();
    if ["SELECT", "WITH", "INSERT", "UPDATE", "DELETE", "MERGE", "VALUES", "EXPLAIN", "DECLARE", "COPY", "PREPARE", "EXECUTE"]
        .iter()
        .any(|w| starts_with_keyword(text, w))
    {
        return true;
    }
    if !starts_with_keyword(text, "CREATE") {
        return false;
    }
    let (toks, _) = tokens_spanned(text);
    let table = |t: &Tok<'_>| is_kw(t, "TABLE");
    toks.iter().skip(1).take(4).any(table) && find_at_depth(&toks, 1..toks.len(), |i| is_kw(&toks[i], "AS")).is_some()
}

fn blanks(text: &str) -> usize {
    text.len() - text.trim_start().len()
}

/// The words `text` starts with when they are `words`: past them.
fn past_words(text: &str, words: &[&str]) -> Option<usize> {
    let mut at = 0;
    for word in words {
        at += blanks(&text[at..]);
        if !starts_with_keyword(&text[at..], word) {
            return None;
        }
        at += word.len();
    }
    Some(at)
}

/// The type name `text` starts with, when it is one of several words: in one
/// word with its `(n)`, and how much of `text` it is.
fn in_one_word(text: &str) -> Option<(String, usize)> {
    // `(n)` after `at`, with the end of it.
    let modifier = |at: usize| -> (String, usize) {
        let open = at + blanks(&text[at..]);
        let digits = text[open..].strip_prefix('(').and_then(|rest| rest.split_once(')')).map(|(n, _)| n);
        match digits {
            Some(n) if !n.trim().is_empty() && n.trim().bytes().all(|b| b.is_ascii_digit()) => {
                (format!("({})", n.trim()), open + n.len() + 2)
            }
            _ => (String::new(), at),
        }
    };
    if let Some(past) = past_words(text, &["DOUBLE", "PRECISION"]) {
        return Some(("float8".to_string(), past));
    }
    if let Some(past) = past_words(text, &["BIT", "VARYING"]) {
        let (n, end) = modifier(past);
        return Some((format!("varbit{n}"), end));
    }
    let national = past_words(text, &["NATIONAL"]);
    let from = national.unwrap_or(0);
    let characters = ["CHARACTER", "CHAR", "NCHAR"].iter().find_map(|w| past_words(&text[from..], &[*w]));
    if let Some(past) = characters.map(|past| from + past) {
        if let Some(more) = past_words(&text[past..], &["VARYING"]) {
            let (n, end) = modifier(past + more);
            return Some((format!("varchar{n}"), end));
        }
        if national.is_some() {
            let (n, end) = modifier(past);
            return Some((format!("char{n}"), end));
        }
        return None;
    }
    for (word, zoned) in [("TIMESTAMP", "timestamptz"), ("TIME", "timetz")] {
        let Some(past) = past_words(text, &[word]) else { continue };
        let (n, end) = modifier(past);
        if let Some(more) = past_words(&text[end..], &["WITH", "TIME", "ZONE"]) {
            return Some((format!("{zoned}{n}"), end + more));
        }
        if let Some(more) = past_words(&text[end..], &["WITHOUT", "TIME", "ZONE"]) {
            return Some((format!("{}{n}", word.to_ascii_lowercase()), end + more));
        }
    }
    None
}

/// The first and last field of the `interval hour`, `interval day to second`
/// that `text` starts with.
fn interval_fields(text: &str) -> Option<(&'static str, &'static str)> {
    const FIELDS: [&str; 6] = ["YEAR", "MONTH", "DAY", "HOUR", "MINUTE", "SECOND"];
    let at = past_words(text, &["INTERVAL"])?;
    let field = |from: usize| FIELDS.iter().find_map(|f| past_words(&text[from..], &[*f]).map(|past| (*f, from + past)));
    let (first, past) = field(at)?;
    let last = past_words(&text[past..], &["TO"]).and_then(|more| field(past + more)).map_or(first, |(last, _)| last);
    Some((first, last))
}

/// `value` with `last` as its unit, when it is a number alone; `3:04` of
/// minutes to seconds with its hours.
fn with_field(value: &str, first: &str, last: &str) -> Option<String> {
    let number = value.trim();
    if first == "MINUTE"
        && last == "SECOND"
        && let Some((minutes, seconds)) = number.split_once(':')
        && [minutes, seconds].iter().all(|n| !n.is_empty() && n.bytes().all(|b| b.is_ascii_digit() || b == b'.'))
    {
        return Some(format!("0:{number}"));
    }
    let digits = number.strip_prefix(['-', '+']).unwrap_or(number);
    let plain = digits.bytes().any(|b| b.is_ascii_digit())
        && digits.bytes().all(|b| b.is_ascii_digit() || b == b'.')
        && digits.bytes().filter(|b| *b == b'.').count() <= 1;
    plain.then(|| format!("{number} {}", last.to_ascii_lowercase()))
}

/// Whether `text` ends in a cast to a type of one word, `x::float8`: a word
/// after it is an alias.
pub(crate) fn ends_in_a_cast(text: &str) -> bool {
    let bytes = text.as_bytes();
    let start = bytes.iter().rposition(|b| !(is_identifier_byte(*b) || *b == b'.')).map_or(0, |at| at + 1);
    start < bytes.len() && text[..start].trim_end().ends_with("::")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_type_of_several_words_is_written_in_one() {
        for (sql, expected) in [
            ("SELECT w::double precision d", "SELECT w::float8 d"),
            ("SELECT w::Double  Precision[] FROM t", "SELECT w::float8[] FROM t"),
            ("SELECT t::timestamp (3) with time zone, 1", "SELECT t::timestamptz(3), 1"),
            ("SELECT t::timestamp without time zone at time zone 'utc'", "SELECT t::timestamp at time zone 'utc'"),
            ("SELECT t::time with time zone z, t::time(0) without time zone", "SELECT t::timetz z, t::time(0)"),
            ("SELECT s::character varying(3) v, s::char varying", "SELECT s::varchar(3) v, s::varchar"),
            ("SELECT s::national character varying(2), s::national char(2)", "SELECT s::varchar(2), s::char(2)"),
            ("SELECT b::bit varying (5)", "SELECT b::varbit(5)"),
            ("SELECT '3'::interval hour, '-1.5'::interval day to minute", "SELECT '3 hour'::interval hour, '-1.5 minute'::interval day to minute"),
            ("SELECT '3:04'::interval minute to second", "SELECT '0:3:04'::interval minute to second"),
            ("CREATE TABLE a AS SELECT 1::double precision", "CREATE TABLE a AS SELECT 1::float8"),
        ] {
            assert_eq!(one_word(sql).as_deref(), Some(expected), "{sql}");
            assert_eq!(one_word(expected), None, "{expected}");
        }
        for same in [
            "SELECT 'x::double precision'",
            "SELECT CAST(w AS double precision)",
            "SELECT t::time zone FROM t",
            "SELECT '1 day'::interval day to second, '3'::interval",
            "SELECT s::character(3), s::text varying_name",
            "CREATE VIEW v AS SELECT w::double precision FROM t",
            "CREATE TABLE t (w float8 DEFAULT 1::double precision)",
        ] {
            assert_eq!(one_word(same), None, "{same}");
        }
        assert!(ends_in_a_cast("a + w::float8") && ends_in_a_cast("w:: public.mood"));
        assert!(!ends_in_a_cast("w::text LIKE") && !ends_in_a_cast("w::numeric(3)") && !ends_in_a_cast("w::"));
    }
}
