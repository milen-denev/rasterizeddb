//! Constants PostgreSQL's lexer takes in more than one spelling, written in
//! the one the readers here know: `0x1F`, `0o17`, `0b101` and `1_000` as
//! decimal numbers, `U&'\0041'` as `'A'`, and a string or a closing
//! parenthesis directly before a word (`string_agg(b, ','ORDER BY id)`,
//! `id = (SELECT 1)ORDER BY id`) with a space between the two.

use crate::core::sql_scan::{is_identifier_byte, quoted_end, skip_comment, skip_quoted};
use crate::core::value_codec::quote_sql;

/// Whether `sql` may hold one of them outside its strings.
fn may_have_one(sql: &str) -> bool {
    let b = sql.as_bytes();
    let at = |i: usize| b.get(i).copied().unwrap_or(b' ');
    memchr::memchr_iter(b')', b).any(|i| starts_word(at(i + 1)))
        || strings_glued(b)
        || memchr::memchr_iter(b'&', b).any(|i| matches!(at(i + 1), b'"' | b'\'') && i > 0 && matches!(b[i - 1], b'u' | b'U'))
        || memchr::memchr_iter(b'_', b).any(|i| at(i + 1).is_ascii_digit() && i > 0 && b[i - 1].is_ascii_digit())
        || memchr::memchr_iter(b'0', b)
            .any(|i| matches!(at(i + 1), b'x' | b'X' | b'o' | b'O' | b'b' | b'B') && (i == 0 || !is_identifier_byte(b[i - 1])))
}

fn starts_word(b: u8) -> bool {
    b.is_ascii_alphabetic() || b == b'_'
}

/// Whether a string may have a word directly after it. Where a string may
/// end later than its next quote (a backslash, a dollar quote), so it is said.
fn strings_glued(b: &[u8]) -> bool {
    let Some(mut i) = memchr::memchr(b'\'', b) else { return false };
    if memchr::memchr(b'\\', b).is_some() || memchr::memmem::find(b, b"$$").is_some() {
        return true;
    }
    loop {
        let end = quoted_end(b, i, b'\'');
        if b.get(end).is_some_and(u8::is_ascii_alphabetic) {
            return true;
        }
        match b.get(end..).and_then(|rest| memchr::memchr(b'\'', rest)) {
            Some(next) => i = end + next,
            None => return false,
        }
    }
}

/// The statement with each of them in its plain spelling; `None` when it has
/// none. An error for a `U&` string PostgreSQL does not read.
pub fn rewrite(sql: &str) -> Result<Option<String>, String> {
    if !may_have_one(sql) {
        return Ok(None);
    }
    let b = sql.as_bytes();
    let mut out: Option<String> = None;
    let (mut copied, mut i) = (0usize, 0usize);
    let mut put = |from: usize, to: usize, with: &str| {
        let o = out.get_or_insert_with(|| String::with_capacity(sql.len() + 8));
        o.push_str(&sql[copied..from]);
        o.push_str(with);
        copied = to;
    };
    while i < b.len() {
        if let Some(end) = skip_comment(b, i) {
            i = end.max(i + 1);
            continue;
        }
        if let Some(end) = skip_quoted(b, i) {
            let end = end.max(i + 1);
            if b[i] == b'\'' && end - i > 1 && b[end - 1] == b'\'' && b.get(end).is_some_and(u8::is_ascii_alphabetic) {
                put(end, end, " ");
            }
            i = end;
            continue;
        }
        if !is_identifier_byte(b[i]) {
            i += 1;
            if b[i - 1] == b')' && b.get(i).is_some_and(|&next| starts_word(next)) {
                put(i, i, " ");
            }
            continue;
        }
        // One word, or a number with its point and exponent's sign.
        let start = i;
        while i < b.len() && is_identifier_byte(b[i]) {
            i += 1;
        }
        let word = &sql[start..i];
        if word.eq_ignore_ascii_case("U") && b.get(i) == Some(&b'&') && matches!(b.get(i + 1), Some(b'\'' | b'"')) {
            let (end, text) = unicode_string(sql, i + 1)?;
            put(start, end, &text);
            i = end;
            continue;
        }
        if b[start].is_ascii_digit()
            && (start == 0 || b[start - 1] != b'$')
            && let Some(number) = plain_number(word)
        {
            put(start, i, &number);
        }
    }
    let Some(mut o) = out else { return Ok(None) };
    o.push_str(&sql[copied..]);
    Ok(Some(o))
}

/// `word` as a decimal number, when it is a number in another spelling.
fn plain_number(word: &str) -> Option<String> {
    let radix = match word.get(..2)?.as_bytes() {
        [b'0', b'x' | b'X'] => 16,
        [b'0', b'o' | b'O'] => 8,
        [b'0', b'b' | b'B'] => 2,
        _ => 10,
    };
    let digits = if radix == 10 { word } else { &word[2..] };
    // An underscore stands between two digits, or directly after `0x`.
    if digits.ends_with('_') || digits.contains("__") {
        return None;
    }
    let bare = digits.replace('_', "");
    if radix == 10 {
        // `1_000`, and `1_0e1_0`, whose sign would part it into two words.
        let read = bare.bytes().all(|c| c.is_ascii_digit() || matches!(c, b'e' | b'E'));
        return (digits.contains('_') && read && !digits.contains("_e") && !digits.contains("_E")).then_some(bare);
    }
    u128::from_str_radix(&bare, radix).ok().map(|n| n.to_string())
}

/// The `U&` string or name whose quote opens at `at`: the byte past it, with
/// its `UESCAPE` clause, and what it means as a plain one.
fn unicode_string(sql: &str, at: usize) -> Result<(usize, String), String> {
    let b = sql.as_bytes();
    let quote = b[at];
    let end = quoted_end(b, at, quote);
    if end < at + 2 || b[end - 1] != quote {
        return Err(format!("unterminated quoted {}", if quote == b'"' { "identifier" } else { "string" }));
    }
    let doubled = if quote == b'"' { "\"\"" } else { "''" };
    let single = if quote == b'"' { "\"" } else { "'" };
    let body = sql[at + 1..end - 1].replace(doubled, single);
    let mut past = end;
    let mut escape = '\\';
    let rest = sql[end..].trim_start();
    if rest.get(..7).is_some_and(|w| w.eq_ignore_ascii_case("UESCAPE")) {
        let given = rest[7..].trim_start();
        let mut chars = given.chars();
        let (open, character, close) = (chars.next(), chars.next(), chars.next());
        let Some(character) = character.filter(|c| {
            open == Some('\'') && close == Some('\'') && !c.is_ascii_hexdigit() && !c.is_whitespace() && !matches!(c, '+' | '\'' | '"')
        }) else {
            return Err("invalid Unicode escape character".to_string());
        };
        escape = character;
        past = sql.len() - given.len() + 2 + character.len_utf8();
    }
    const BAD: &str = "invalid Unicode escape";
    let mut out = String::with_capacity(body.len());
    let mut rest = body.as_str();
    // The first half of a surrogate pair, waiting for its second.
    let mut high: Option<u32> = None;
    while let Some(c) = rest.chars().next() {
        rest = &rest[c.len_utf8()..];
        if c != escape || rest.starts_with(escape) {
            if c == escape {
                rest = &rest[c.len_utf8()..];
            }
            if high.is_some() {
                return Err("invalid Unicode surrogate pair".to_string());
            }
            out.push(c);
            continue;
        }
        let (skip, len) = if rest.starts_with('+') { (1, 6) } else { (0, 4) };
        let digits = rest.get(skip..skip + len).filter(|d| d.bytes().all(|x| x.is_ascii_hexdigit())).ok_or(BAD)?;
        rest = &rest[skip + len..];
        let code = u32::from_str_radix(digits, 16).map_err(|_| BAD)?;
        let code = match (high.take(), code) {
            (None, 0xD800..=0xDBFF) => {
                high = Some(code);
                continue;
            }
            (Some(first), 0xDC00..=0xDFFF) => 0x10000 + ((first - 0xD800) << 10) + (code - 0xDC00),
            (Some(_), _) | (None, 0xDC00..=0xDFFF) => return Err("invalid Unicode surrogate pair".to_string()),
            (None, _) => code,
        };
        out.push(char::from_u32(code).filter(|c| *c != '\0').ok_or("invalid Unicode escape value")?);
    }
    if high.is_some() {
        return Err("invalid Unicode surrogate pair".to_string());
    }
    let text = if quote == b'"' { format!("\"{}\"", out.replace('"', "\"\"")) } else { quote_sql(&out) };
    Ok((past, text))
}

#[cfg(test)]
mod tests {
    use super::rewrite;

    #[test]
    fn other_spellings_of_a_constant_are_written_plainly() {
        for (sql, want) in [
            ("SELECT (1)as a, count(*)FROM t WHERE ')x' = (SELECT 1)order by 1", "SELECT (1) as a, count(*) FROM t WHERE ')x' = (SELECT 1) order by 1"),
            ("SELECT 0x1F, 0b101, 0o17, 1_000, 0X_ff", "SELECT 31, 5, 15, 1000, 255"),
            ("SELECT 1_0.2_5, 1_0e2", "SELECT 10.25, 10e2"),
            ("SELECT U&'\\0041b', U&'!0041' UESCAPE '!' x", "SELECT 'Ab', 'A' x"),
            ("SELECT U&'\\+01F600\\D83D\\DE00\\\\'", "SELECT '\u{1F600}\u{1F600}\\'"),
            ("SELECT u&\"\\0061\" FROM t", "SELECT \"a\" FROM t"),
            ("SELECT string_agg(b,','ORDER BY id)", "SELECT string_agg(b,',' ORDER BY id)"),
            ("SELECT 'a'FROM t WHERE b = 'it''s'AND c", "SELECT 'a' FROM t WHERE b = 'it''s' AND c"),
        ] {
            assert_eq!(rewrite(sql).unwrap().as_deref(), Some(want), "{sql}");
        }
        for sql in [
            "SELECT t_1_2, a1_0, '0x1F 1_000', \"0x1F\" FROM t_2024_01",
            "SELECT 'a', E'it\\'s', x FROM t WHERE b='c' AND d IN ('e','f')",
            "SELECT $1, $$1_000 0x1F$$, 1_, 1__0, 0xZZ",
        ] {
            assert_eq!(rewrite(sql).unwrap(), None, "{sql}");
        }
        for sql in ["SELECT U&'\\00'", "SELECT U&'\\D83D'", "SELECT U&'a' UESCAPE '+'", "SELECT U&'\\0000'"] {
            assert!(rewrite(sql).is_err(), "{sql}");
        }
    }
}
