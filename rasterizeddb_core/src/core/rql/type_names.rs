//! `x::double precision` as `x::float8`, and the other type names of several
//! words, in a query or a write. A cast after `::` has no parentheses to end
//! it, so each reader had to know where such a name stops: one took `total`
//! in `x::timestamp(0) with time zone total` for a part of the type, another
//! took `precision` for an alias.
//!
//! What is stored as it was written (a view's query, a default, a check) is
//! left alone; a view's is read here when the view is.

use super::lock_set::{Tok, find_at_depth, is_kw, tokens_spanned};
use crate::core::db_type::DbType;
use crate::core::pg_types;
use crate::core::sql_scan::{contains_ignore_ascii_case, is_identifier_byte, skip_quoted, starts_with_keyword};

/// `sql` with each such cast in one word; `None` when it has none.
pub(crate) fn one_word(sql: &str) -> Option<String> {
    if !sql.contains("::") {
        return None;
    }
    const SECOND: [&[u8]; 5] = [b"precision", b"varying", b"national", b"time zone", b"interval"];
    let quoted = sql.contains("::\"") || sql.contains(":: \"");
    if !quoted && !SECOND.iter().any(|w| contains_ignore_ascii_case(sql, w)) || !runs(sql) {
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
            if let Some((name, len)) = in_quotes(&sql[at..]).or_else(|| in_one_word(&sql[at..])) {
                out.push_str(&sql[copied..at]);
                out.push_str(&name);
                copied = at + len;
                i = copied;
                continue;
            }
            // `'3'::interval hour` is three hours, `'1 2'::interval day to
            // hour` a day and two: the last field named is that of a number
            // without a unit.
            if let Some((start, end)) = literal
                && sql[end..i].trim().is_empty()
                && start >= copied
                && end >= start + 2
                && let Some(fields) = past_words(&sql[at..], &["INTERVAL"]).map(|past| at + past + blanks(&sql[at + past..]))
                && let Some((_, last, past)) = interval_fields(&sql[fields..])
                && let Some(value) = with_field(&sql[start + 1..end - 1], last, &sql[fields..fields + past])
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

/// `"varchar"`, as Prisma and others write a type: its name without the
/// quotes, and how far it goes. Not `"char"`, which is another type than
/// `char`, nor the words that only SQL's grammar has (`"integer"`).
fn in_quotes(text: &str) -> Option<(String, usize)> {
    const NAMES: [&str; 24] = [
        "int2", "int4", "int8", "float4", "float8", "numeric", "text", "varchar", "bpchar", "bool", "date", "time", "timetz",
        "timestamp", "timestamptz", "interval", "uuid", "json", "jsonb", "bytea", "oid", "name", "regclass", "inet",
    ];
    let name = text.strip_prefix('"')?.split_once('"')?.0;
    NAMES.contains(&name).then(|| (name.to_string(), name.len() + 2))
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

/// The first and last field of the `hour`, `day to second` that `text` starts
/// with, and how much of it they are.
fn interval_fields(text: &str) -> Option<(&'static str, &'static str, usize)> {
    const FIELDS: [&str; 6] = ["YEAR", "MONTH", "DAY", "HOUR", "MINUTE", "SECOND"];
    let field = |from: usize| FIELDS.iter().find_map(|f| past_words(&text[from..], &[*f]).map(|past| (*f, from + past)));
    let (first, past) = field(0)?;
    Some(match past_words(&text[past..], &["TO"]).and_then(|more| field(past + more)) {
        Some((last, end)) => (first, last, end),
        None => (first, first, past),
    })
}

/// The modifier of `interval <fields>`, as `type_modifier` numbers it.
fn interval_modifier(fields: &str) -> Option<u32> {
    match super::type_modifier::parse_time_precision(&format!("interval {fields}"))? {
        Ok(super::type_modifier::TextTypmod::Precision(p)) => Some(p),
        _ => None,
    }
}

/// `INTERVAL '1 2' DAY TO HOUR`: the interval `value` is, with the units it
/// is short of and cut to the fields `words` starts with, and how much of
/// `words` those are. `None` when it is none.
pub(crate) fn interval_of_fields(value: &str, words: &str) -> Option<(String, usize)> {
    let (_, last, mut end) = interval_fields(words)?;
    if last == "SECOND" {
        let open = end + blanks(&words[end..]);
        if let Some((digits, _)) = words[open..].strip_prefix('(').and_then(|rest| rest.split_once(')'))
            && !digits.trim().is_empty()
            && digits.trim().bytes().all(|b| b.is_ascii_digit())
        {
            end = open + digits.len() + 2;
        }
    }
    let modifier = interval_modifier(&words[..end])?;
    let read = pg_types::parse_interval_in(value, modifier >> super::type_modifier::INTERVAL_FIELDS_SHIFT).ok()?;
    let cut = super::type_modifier::round_time_bytes(&DbType::INTERVAL, &pg_types::encode_interval(read), modifier)?;
    Some((pg_types::format_interval(&cut)?, end))
}

/// `value` as `interval <fields>` reads it, with the units it is short of:
/// `last` for a number alone. `None` when it says them all.
fn with_field(value: &str, last: &str, fields: &str) -> Option<String> {
    let number = value.trim();
    let digits = number.strip_prefix(['-', '+']).unwrap_or(number);
    let plain = digits.bytes().any(|b| b.is_ascii_digit())
        && digits.bytes().all(|b| b.is_ascii_digit() || b == b'.')
        && digits.bytes().filter(|b| *b == b'.').count() <= 1;
    if plain {
        return Some(format!("{number} {}", last.to_ascii_lowercase()));
    }
    let range = interval_modifier(fields)? >> super::type_modifier::INTERVAL_FIELDS_SHIFT;
    let read = pg_types::parse_interval_in(number, range).ok()?;
    if pg_types::parse_interval(number) == Some(read) {
        return None;
    }
    pg_types::format_interval(&pg_types::encode_interval(read))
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
            ("SELECT '3:04'::interval minute to second", "SELECT '00:03:04'::interval minute to second"),
            ("SELECT '1 2'::interval day to hour", "SELECT '1 day 02:00:00'::interval day to hour"),
            ("CREATE TABLE a AS SELECT 1::double precision", "CREATE TABLE a AS SELECT 1::float8"),
            ("SELECT \"r\"::\"varchar\" AS \"int4\", $1:: \"int4\"", "SELECT \"r\"::varchar AS \"int4\", $1:: int4"),
        ] {
            assert_eq!(one_word(sql).as_deref(), Some(expected), "{sql}");
            assert_eq!(one_word(expected), None, "{expected}");
        }
        for same in [
            "SELECT 'x::double precision'",
            "SELECT r::\"char\", r::\"mood\", r::\"integer\"",
            "SELECT CAST(w AS double precision)",
            "SELECT t::time zone FROM t",
            "SELECT '1 day'::interval day to second, '3'::interval",
            "SELECT '1-2'::interval year to month, '1 2:03'::interval day to minute, 'x y'::interval day to hour",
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
