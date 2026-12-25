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

/// `sql` with each condition that tests a constant for NULL (`(1) IS NOT
/// NULL`, `now() IS NULL`) as what it is, `5. IN (…)` as `5 IN (…)` and
/// `1::int IN (…)` as `(1::int) IN (…)`: a `WHERE` reads none with its column
/// missing. `None` where there is none.
pub(crate) fn constant_tests(sql: &str) -> Option<String> {
    use super::distinct_on::word_positions;
    use super::whole_rows::{Kind, NONE, Text, with_edits};
    let before = |at: usize| sql[..at].trim_end().bytes().last().unwrap_or(b' ');
    let tests = || word_positions(sql, "IS").any(|at| matches!(before(at), b')' | b'\'' | b'.' | b'0'..=b'9'));
    let casts = sql.contains("::");
    let lists = || ["IN", "NOT"].iter().any(|word| word_positions(sql, word).any(|at| before(at) == b'.' || casts && before(at).is_ascii_alphanumeric()));
    if !tests() && !lists() {
        return None;
    }
    let t = Text::new(sql)?;
    let number = |i: usize| t.kind(i) == Some(Kind::Other) && t.text(i).starts_with(|c: char| c.is_ascii_digit());
    let dot = |i: usize| t.kind(i) == Some(Kind::Dot);
    // Where the constant ends in front of the token `end` begins.
    let constant = |mut end: usize| -> Option<usize> {
        let mut start = end.checked_sub(1)?;
        // Its parentheses, from the outermost.
        let outermost = start;
        while t.text(end - 1) == ")" {
            end -= 1;
        }
        if end <= outermost {
            start = t.t[outermost].mate;
            // The one call that is none's value and never NULL.
            if end == outermost && start + 1 == end && t.is_any(start.checked_sub(1)?, &["NOW"]) {
                return Some(start - 1);
            }
            let depth = outermost + 1 - end;
            if !(0..depth).all(|n| t.paren(start + n) && t.t[start + n].mate == outermost - n) {
                return None;
            }
            // (No call, and no list.)
            if start > 0 && matches!(t.kind(start - 1), Some(Kind::Word | Kind::Quoted)) && !t.is_any(start - 1, BEFORE) {
                return None;
            }
            let within = start + depth;
            let mut lo = within;
            while matches!(t.text(lo), "+" | "-") {
                lo += 1;
            }
            let whole = match end.checked_sub(lo)? {
                1 => number(lo) || t.text(lo).starts_with('\''),
                2 => number(lo) && dot(lo + 1) || dot(lo) && number(lo + 1),
                3 => number(lo) && dot(lo + 1) && number(lo + 2),
                _ => false,
            };
            return whole.then_some(start);
        }
        if t.text(start).starts_with('\'') {
            return Some(start);
        }
        if dot(start) {
            start = start.checked_sub(1)?;
        } else if start > 0 && dot(start - 1) {
            start -= if start > 1 && number(start - 2) { 2 } else { 1 };
        }
        if !(number(start) || dot(start) && number(start + 1)) {
            return None;
        }
        while start > 0 && matches!(t.text(start - 1), "+" | "-") {
            start -= 1;
        }
        Some(start)
    };
    const BEFORE: &[&str] = &["WHERE", "AND", "OR", "NOT", "ON", "HAVING", "WHEN"];
    let mut edits = Vec::new();
    for i in 1..t.t.len() {
        // (Its fraction is no other's name: `5.` has a digit before it.)
        if dot(i) && number(i - 1) && (t.is(i + 1, "IN") || t.is(i + 1, "NOT") && t.is(i + 2, "IN")) {
            edits.push((t.t[i].start, t.t[i].end, " ".to_string()));
            continue;
        }
        // A constant's cast, `value : : type`.
        let tests_a_list = t.is(i, "IN") && !t.is(i - 1, "NOT") || t.is(i, "NOT") && t.is(i + 1, "IN");
        if tests_a_list && i >= 5 && t.kind(i - 1) == Some(Kind::Word) && t.text(i - 2) == ":" && t.text(i - 3) == ":" {
            let value = i - 4;
            if (number(value) || t.text(value).starts_with('\'')) && (t.is_any(value - 1, BEFORE) || t.paren(value - 1)) {
                edits.push((t.t[value].start, t.t[value].start, "(".to_string()));
                edits.push((t.t[i - 1].end, t.t[i - 1].end, ")".to_string()));
            }
            continue;
        }
        let not = usize::from(t.is(i + 1, "NOT"));
        if !t.is(i, "IS") || !t.is(i + 1 + not, "NULL") {
            continue;
        }
        let Some(start) = constant(i) else { continue };
        let Some(before) = start.checked_sub(1) else { continue };
        if !(t.is_any(before, BEFORE) || t.paren(before)) {
            continue;
        }
        // `a BETWEEN 1 AND 2 IS NULL` tests the whole of it.
        let mut k = before;
        let mut between = false;
        while t.is(before, "AND") && k > 0 && !between {
            k -= 1;
            if t.kind(k) == Some(Kind::Close) {
                k = t.t[k].mate;
            } else if t.kind(k) == Some(Kind::Open) || t.is_any(k, BEFORE) {
                break;
            }
            between = t.is(k, "BETWEEN");
        }
        if between || t.t[i].up != NONE && t.t[start].up != t.t[i].up {
            continue;
        }
        let value = if not == 1 { "TRUE" } else { "FALSE" };
        edits.push((t.t[start].start, t.t[i + 1 + not].end, format!(" {value} ")));
    }
    (!edits.is_empty()).then(|| with_edits(sql, edits))
}

/// `sql` with each cast PostgreSQL has as a function, `int4(x)`, as the cast
/// it is, `(x)::int4`. One that is an item of its own has the function's name,
/// where a cast has its column's. `None` where there is none.
pub(crate) fn cast_calls(sql: &str) -> Option<String> {
    use super::distinct_on::word_positions;
    use super::whole_rows::{Kind, NONE, Text, with_edits};
    const CASTS: &[&str] = &["int2", "int4", "int8", "float4", "float8", "text"];
    // Words a value follows, and clauses whose commas part no values.
    const BEFORE: &[&str] = &[
        "SELECT", "DISTINCT", "ALL", "WHERE", "AND", "OR", "NOT", "ON", "WHEN", "THEN", "ELSE", "BY", "HAVING", "BETWEEN", "LIKE",
        "ILIKE", "RETURNING",
    ];
    const NO_VALUES: &[&str] = &["FROM", "ON", "USING", "WITH", "INTO", "TABLE"];
    const CLAUSES: &[&str] = &[
        "SELECT", "WHERE", "GROUP", "HAVING", "ORDER", "SET", "VALUES", "RETURNING", "LIMIT", "WINDOW", "FROM", "ON", "USING", "WITH",
        "INTO", "TABLE",
    ];
    if !CASTS.iter().any(|name| word_positions(sql, name).any(|at| sql[at + name.len()..].trim_start().starts_with('('))) {
        return None;
    }
    let t = Text::new(sql)?;
    // (An index's expression that is no call needs parentheses of its own.)
    if t.is(0, "CREATE") && (t.is_any(1, &["INDEX"]) || t.is(2, "INDEX")) {
        return None;
    }
    // The clause a comma before `i` parts something of.
    let clause = |i: usize| {
        let mut clause = None;
        let mut k = if t.t[i].up == NONE { 0 } else { t.t[i].up + 1 };
        while k < i {
            if t.is_any(k, CLAUSES) {
                clause = Some(k);
            }
            k = t.next(k);
        }
        clause
    };
    // Whether an item of a select list begins at `i`.
    let item = |i: usize| match t.kind(i - 1) {
        Some(Kind::Comma) => clause(i).is_some_and(|k| t.is_any(k, &["SELECT", "RETURNING"])),
        _ => {
            t.is_any(i - 1, &["SELECT", "RETURNING"])
                || i > 1 && t.is_any(i - 1, &["DISTINCT", "ALL"]) && t.is(i - 2, "SELECT")
        }
    };
    let mut edits = Vec::new();
    for i in 1..t.t.len() {
        if !t.is_any(i, CASTS) || !t.paren(i + 1) {
            continue;
        }
        let close = t.t[i + 1].mate;
        let one = close > i + 2 && t.split(i + 2, close).len() == 1 && t.kind(i + 2) != Some(Kind::Star);
        let stands = match t.kind(i - 1) {
            Some(Kind::Word) => t.is_any(i - 1, BEFORE),
            Some(Kind::Open) => true,
            Some(Kind::Comma) => !clause(i).is_some_and(|k| t.is_any(k, NO_VALUES)),
            Some(Kind::Star) => true,
            Some(Kind::Other) => matches!(t.text(i - 1), "=" | "<" | ">" | "+" | "-" | "/" | "%" | "|"),
            _ => false,
        };
        if one && stands {
            edits.push((t.t[i].start, t.t[i].end, String::new()));
            let name = t.text(i).to_ascii_lowercase();
            let ends = match t.kind(close + 1) {
                None | Some(Kind::Comma | Kind::Close) => true,
                Some(Kind::Word) => t.is_any(close + 1, super::whole_rows::CLAUSES),
                _ => t.text(close + 1) == ";",
            };
            let label = if ends && item(i) { format!(" AS {name}") } else { String::new() };
            edits.push((t.t[close].end, t.t[close].end, format!("::{name}{label}")));
        }
    }
    (!edits.is_empty()).then(|| with_edits(sql, edits))
}

#[cfg(test)]
mod tests {
    #[test]
    fn a_cast_written_as_a_call_is_one() {
        for (sql, want) in [
            ("SELECT int4(3.7), a + float8(text(a)) FROM t", Some("SELECT (3.7)::int4 AS int4, a + ((a)::text)::float8 FROM t")),
            ("SELECT a, TEXT(a), int4(b) x, int8(a) + 1 FROM t ORDER BY a, int4(b)", Some("SELECT a, (a)::text AS text, (b)::int4 x, (a)::int8 + 1 FROM t ORDER BY a, (b)::int4")),
            ("SELECT id FROM t WHERE id IN (int4(a), int4(b))", Some("SELECT id FROM t WHERE id IN ((a)::int4, (b)::int4)")),
            ("SELECT id FROM t WHERE INT4(a) = 1", Some("SELECT id FROM t WHERE (a)::int4 = 1")),
            ("INSERT INTO text (a) VALUES (1)", None),
            ("CREATE TABLE t (text text, b int4)", None),
            ("WITH a AS (SELECT 1), text(n) AS (SELECT 2) SELECT * FROM a, text(1)", None),
            ("SELECT 'int4(1)', text(a, b)", None),
        ] {
            assert_eq!(super::cast_calls(sql).as_deref(), want, "{sql}");
        }
    }

    #[test]
    fn a_constant_tested_for_null_is_what_it_is() {
        let read = |sql: &str| super::constant_tests(sql).map(|text| text.split_whitespace().collect::<Vec<_>>().join(" "));
        for (sql, want) in [
            ("SELECT id FROM t WHERE (1) IS NOT NULL ORDER BY 1", "SELECT id FROM t WHERE TRUE ORDER BY 1"),
            ("SELECT id FROM t WHERE 1::int IN (id, 2) AND 'a'::text NOT IN (b)", "SELECT id FROM t WHERE (1::int) IN (id, 2) AND ('a'::text) NOT IN (b)"),
            ("SELECT id FROM t WHERE a = 1 AND NOT ((-1.5)) IS NULL", "SELECT id FROM t WHERE a = 1 AND NOT FALSE"),
            ("SELECT id FROM t WHERE 5. IS NULL OR ('a') IS NULL OR -1 IS NULL OR .5 IS NULL", "SELECT id FROM t WHERE FALSE OR FALSE OR FALSE OR FALSE"),
            ("DELETE FROM t WHERE (now() IS NOT NULL)", "DELETE FROM t WHERE ( TRUE )"),
            ("SELECT id FROM t WHERE 5. NOT IN (id, 2) AND 5. in (1)", "SELECT id FROM t WHERE 5 NOT IN (id, 2) AND 5 in (1)"),
        ] {
            assert_eq!(read(sql).as_deref(), Some(want), "{sql}");
        }
        for sql in [
            "SELECT id FROM t WHERE a BETWEEN 1 AND 2 IS NULL",
            "SELECT id FROM t WHERE (a) IS NULL AND f(1) IS NULL AND a + 1 IS NULL AND (1, 2) IS NULL",
            "SELECT id FROM t WHERE a = 1 IS NULL AND (NULL) IS NULL AND (a + 1) IS NULL",
            "SELECT 1. IS NULL, t.id IS NULL FROM t",
        ] {
            assert_eq!(read(sql), None, "{sql}");
        }
    }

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
