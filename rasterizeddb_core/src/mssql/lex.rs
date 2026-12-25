//! T-SQL's lexical grammar.
//!
//! `[name]` and `"name"` quote identifiers (QUOTED_IDENTIFIER is on, as every
//! modern client sets it); strings are `'…'` with `''` and no backslash
//! escapes, `N'…'` alike; `--` comments need no space after them, and block
//! comments nest; `@name` is a local variable or parameter, `@@name` a
//! system function; `#t` and `##t` are temporary tables.

pub(crate) use crate::sqlcompat::{LexError, Tok, Token, matching_paren, split_commas};

/// What a dot inside a quoted name (`[DenevCloud.ERP.Colors]`) is stored as:
/// U+2024 ONE DOT LEADER, which reads as a dot. The engine reads a dot in a
/// relation's name as a qualifier in places, so the name keeps none; names
/// are shown with their dots again (`decode_dots`).
pub(crate) const NAME_DOT: char = '\u{2024}';

pub(crate) fn encode_dots(name: String) -> String {
    if name.contains('.') { name.replace('.', "\u{2024}") } else { name }
}

/// A stored name as SQL Server shows it.
pub(crate) fn decode_dots(name: &str) -> std::borrow::Cow<'_, str> {
    if name.contains(NAME_DOT) {
        std::borrow::Cow::Owned(name.replace(NAME_DOT, "."))
    } else {
        std::borrow::Cow::Borrowed(name)
    }
}

/// The last part of a name written as text (`N'[dbo].[DenevCloud.ERP.Colors]'`,
/// `'dbo.t'`), as a quoted name in a statement would be stored.
pub(crate) fn last_name_part(text: &str) -> String {
    let parts = name_parts(text);
    parts.last().cloned().unwrap_or_default()
}

/// A multi-part name written as text, split at the dots outside brackets
/// and double quotes; each part unquoted, its own dots encoded.
pub(crate) fn name_parts(text: &str) -> Vec<String> {
    let b = text.trim().as_bytes();
    let mut parts = Vec::new();
    let mut cur = String::new();
    let mut i = 0;
    let text = text.trim();
    while i < b.len() {
        match b[i] {
            b'[' | b'"' => {
                let close = if b[i] == b'[' { b']' } else { b'"' };
                match quoted(b, i, b[i], close) {
                    Ok((v, e)) => {
                        cur.push_str(&encode_dots(v));
                        i = e;
                    }
                    Err(_) => {
                        cur.push_str(&text[i..]);
                        break;
                    }
                }
            }
            b'.' => {
                parts.push(std::mem::take(&mut cur));
                i += 1;
            }
            _ => {
                let start = i;
                while i < b.len() && !matches!(b[i], b'.' | b'[' | b'"') {
                    i += 1;
                }
                cur.push_str(text[start..i].trim());
            }
        }
    }
    parts.push(cur);
    parts
}

fn is_word_byte(b: u8) -> bool {
    b.is_ascii_alphanumeric() || b == b'_' || b == b'$' || b == b'@' || b == b'#' || b >= 0x80
}

/// The words a statement of a batch begins with, which needs no semicolon
/// before it (`SELECT` and `SET` begin a term in every dialect).
const STATEMENTS: &[&str] = &[
    "EXEC", "EXECUTE", "DECLARE", "PRINT", "IF", "WHILE", "BEGIN", "INSERT", "UPDATE", "DELETE", "MERGE", "RETURN",
    "RAISERROR", "THROW", "CREATE", "ALTER", "DROP", "TRUNCATE", "COMMIT", "ROLLBACK", "SAVE", "FETCH", "OPEN", "CLOSE",
    "DEALLOCATE", "WAITFOR", "GOTO", "USE",
];

/// `stack_limit::refuse_nesting` for a batch.
pub(crate) fn refuse_nesting(sql: &str) -> Option<(&'static str, String)> {
    crate::core::stack_limit::refuse_nesting_by(sql.as_bytes(), STATEMENTS, skip)
}

/// Where the line that `i` is in ends: a carriage return alone ends one too
/// (T-SQL's reference on `--` comments).
fn line_end(sql: &[u8], i: usize) -> usize {
    sql[i..].iter().position(|b| matches!(b, b'\n' | b'\r')).map_or(sql.len(), |p| i + p)
}

/// The end of the comment, string or quoted name (`[it's]` too) that opens
/// at `i`, as [`lex`] reads them, or of the variable or temporary table
/// (`@id`, `##t`) that does; `None` when none does. One that is not closed
/// ends with the text.
pub(crate) fn skip(sql: &[u8], i: usize) -> Option<usize> {
    let close = match sql[i] {
        b'[' => b']',
        quote @ (b'\'' | b'"') => quote,
        b'@' | b'#' => return Some(i + sql[i..].iter().take_while(|b| is_word_byte(**b)).count()),
        b'-' if sql.get(i + 1) == Some(&b'-') => return Some(line_end(sql, i)),
        _ => return crate::core::sql_scan::skip_comment(sql, i),
    };
    let mut j = i + 1;
    while j < sql.len() {
        if sql[j] != close {
            j += 1;
        } else if sql.get(j + 1) == Some(&close) {
            j += 2;
        } else {
            return Some(j + 1);
        }
    }
    Some(sql.len())
}

pub(crate) fn lex(sql: &str) -> Result<Vec<Token>, LexError> {
    let b = sql.as_bytes();
    let n = b.len();
    let mut out = Vec::new();
    let mut i = 0usize;
    let mut space = false;
    let mut params = 0usize;
    while i < n {
        let c = b[i];
        if c.is_ascii_whitespace() {
            space = true;
            i += 1;
            continue;
        }
        if c == b'-' && i + 1 < n && b[i + 1] == b'-' {
            i = line_end(b, i);
            space = true;
            continue;
        }
        if c == b'/' && i + 1 < n && b[i + 1] == b'*' {
            let mut depth = 0usize;
            loop {
                if i + 1 >= n {
                    return Err(LexError("unterminated comment".into()));
                }
                if b[i] == b'/' && b[i + 1] == b'*' {
                    depth += 1;
                    i += 2;
                } else if b[i] == b'*' && b[i + 1] == b'/' {
                    depth -= 1;
                    i += 2;
                    if depth == 0 {
                        break;
                    }
                } else {
                    i += 1;
                }
            }
            space = true;
            continue;
        }
        let start = i;
        let mut national = false;
        let tok = match c {
            b'\'' => {
                let (v, e) = quoted(b, i, b'\'', b'\'')?;
                i = e;
                Tok::Str(v.into_bytes())
            }
            b'N' | b'n' if i + 1 < n && b[i + 1] == b'\'' => {
                let (v, e) = quoted(b, i + 1, b'\'', b'\'')?;
                i = e;
                national = true;
                Tok::Str(v.into_bytes())
            }
            b'[' => {
                let (v, e) = quoted(b, i, b'[', b']')?;
                i = e;
                Tok::Quoted(encode_dots(v))
            }
            b'"' => {
                let (v, e) = quoted(b, i, b'"', b'"')?;
                i = e;
                Tok::Quoted(encode_dots(v))
            }
            b'0' if i + 1 < n && (b[i + 1] == b'x' || b[i + 1] == b'X') => {
                i += 2;
                let s = i;
                while i < n && b[i].is_ascii_hexdigit() {
                    i += 1;
                }
                let digits = &b[s..i];
                let mut padded = Vec::new();
                if digits.len() % 2 == 1 {
                    padded.push(b'0');
                }
                padded.extend_from_slice(digits);
                let bytes = padded
                    .chunks(2)
                    .map(|p| {
                        u8::from_str_radix(std::str::from_utf8(p).unwrap_or("00"), 16).unwrap_or(0)
                    })
                    .collect();
                Tok::Hex(bytes)
            }
            b'?' => {
                i += 1;
                params += 1;
                Tok::Param(params - 1)
            }
            c if c.is_ascii_digit() || (c == b'.' && i + 1 < n && b[i + 1].is_ascii_digit()) => {
                let s = i;
                while i < n && b[i].is_ascii_digit() {
                    i += 1;
                }
                if i < n && b[i] == b'.' {
                    i += 1;
                    while i < n && b[i].is_ascii_digit() {
                        i += 1;
                    }
                }
                let mut float = false;
                if i < n && (b[i] == b'e' || b[i] == b'E') {
                    let mut j = i + 1;
                    if j < n && (b[j] == b'+' || b[j] == b'-') {
                        j += 1;
                    }
                    if j < n && b[j].is_ascii_digit() {
                        i = j;
                        float = true;
                        while i < n && b[i].is_ascii_digit() {
                            i += 1;
                        }
                    }
                }
                // `1e30` is a float in T-SQL (SQL_VARIANT_PROPERTY BaseType
                // float, `1e0 / 3` float division); PostgreSQL reads it as
                // numeric, so it is cast.
                if float {
                    Tok::Num(format!("CAST({} AS double precision)", &sql[s..i]))
                } else {
                    Tok::Num(sql[s..i].to_string())
                }
            }
            c if is_word_byte(c) => {
                let s = i;
                while i < n && is_word_byte(b[i]) {
                    i += 1;
                }
                let word = &sql[s..i];
                if let Some(name) = word.strip_prefix("@@") {
                    Tok::SysVar(name.to_ascii_lowercase())
                } else if let Some(name) = word.strip_prefix('@') {
                    Tok::UserVar(name.to_ascii_lowercase())
                } else if word.starts_with('#') {
                    Tok::Quoted(word.to_string())
                } else {
                    Tok::Word(word.to_string())
                }
            }
            _ => {
                const OPS: [&str; 22] = [
                    "<>", "!=", "<=", ">=", "!<", "!>", "+=", "-=", "*=", "/=", "%=", "&=", "|=",
                    "^=", "::", "(", ")", ",", ";", ".", "=", "<",
                ];
                let op = OPS
                    .iter()
                    .find(|op| sql[i..].starts_with(*op))
                    .copied()
                    .unwrap_or_else(|| match c {
                        b'>' => ">",
                        b'+' => "+",
                        b'-' => "-",
                        b'*' => "*",
                        b'/' => "/",
                        b'%' => "%",
                        b'&' => "&",
                        b'|' => "|",
                        b'^' => "^",
                        b'~' => "~",
                        b'!' => "!",
                        b':' => ":",
                        b'{' => "{",
                        b'}' => "}",
                        _ => "\u{FFFD}",
                    });
                // The bytes the operator took from the text: one for a byte
                // no operator starts with. Its stand-in `\u{FFFD}` is three
                // bytes long, and advancing by those landed inside the next
                // character when one followed (`?ሀ` panicked the lexer:
                // protocheck's wire fuzzer).
                i += if op == "\u{FFFD}" { 1 } else { op.len() };
                Tok::Op(op.to_string())
            }
        };
        out.push(Token {
            tok,
            space,
            span: (start, i),
            national,
        });
        space = false;
    }
    Ok(signed_numbers(out))
}

/// A quoted run starting at the opening `open`; `close` doubled escapes it.
fn quoted(b: &[u8], start: usize, open: u8, close: u8) -> Result<(String, usize), LexError> {
    let _ = open;
    let mut value = Vec::new();
    let mut i = start + 1;
    loop {
        if i >= b.len() {
            return Err(LexError(if close == b'\'' {
                "Unclosed quotation mark after the character string".into()
            } else {
                "unterminated quoted identifier".into()
            }));
        }
        if b[i] == close {
            if i + 1 < b.len() && b[i + 1] == close {
                value.push(close);
                i += 2;
                continue;
            }
            i += 1;
            break;
        }
        value.push(b[i]);
        i += 1;
    }
    Ok((String::from_utf8_lossy(&value).into_owned(), i))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn toks(sql: &str) -> Vec<Tok> {
        lex(sql).unwrap().into_iter().map(|t| t.tok).collect()
    }

    #[test]
    fn a_name_in_brackets_hides_its_quote() {
        for whole in ["[it's]", "[a]]b]", "'it''s'", "\"a\"\"b\"", "-- it's", "/* /* ' */ */", "[open"] {
            assert_eq!(skip(whole.as_bytes(), 0), Some(whole.len()), "{whole}");
        }
        assert_eq!(skip(b"a[1]", 0), None);
        assert_eq!(skip(b"- 1", 0), None);
        assert_eq!(skip(b"-- it's\r1", 0), Some(7));
        let rows = ", (1, '2026-12-23 10:11:12')".repeat(2000);
        let text = format!("INSERT INTO [it's] VALUES (0, ''){rows}");
        assert!(refuse_nesting(&text).is_none());
    }

    /// Statements that no semicolon parts are not one expression.
    #[test]
    fn a_long_batch_is_not_nested() {
        assert_eq!(skip(b"@@rowcount = 1", 0), Some(10));
        assert_eq!(skip(b"##t", 0), Some(3));
        for line in ["EXEC dbo.Touch @id = 5\n", "EXECUTE Touch 5 + 1\n", "DECLARE @a INT = -1\n", "IF @a = 1 PRINT 'x' + 'y'\n"] {
            assert!(refuse_nesting(&line.repeat(10_000)).is_none(), "{line}");
        }
        assert!(refuse_nesting(&format!("PRINT 1{}", " + @a".repeat(10_000))).is_some());
    }

    /// A byte no token starts with, then a multibyte character: the lexer
    /// stepped three bytes over the one and sliced inside the other
    /// (protocheck's wire fuzzer).
    #[test]
    fn an_unknown_byte_before_a_multibyte_character_is_one_byte() {
        for text in ["?ሀ", "SELECT ?ሀ", "`日本`", "SELECT 1 ? ? é", "\\ሀ\\", "?😀?"] {
            for end in (0..=text.len()).filter(|e| text.is_char_boundary(*e)) {
                let _ = lex(&text[..end]);
            }
        }
        let t = toks("? ሀ");
        assert_eq!(t.last(), Some(&Tok::Word("ሀ".to_string())));
    }

    #[test]
    fn a_comment_ends_with_its_line_and_has_to_be_closed() {
        let one_two = vec![Tok::Num("1".into()), Tok::Num("2".into())];
        for text in ["1 -- 3\r2", "1 -- 3\r\n2", "1 -- 3\n2 -- 3", "1 /* 3 /* -- */ 3 */ 2"] {
            assert_eq!(toks(text), one_two, "{text:?}");
        }
        for text in ["1 /* 2", "1 /* 2 /* 3 */", "/*", "1 /* 2 *"] {
            assert!(lex(text).is_err(), "{text:?}");
        }
    }

    #[test]
    fn tsql_tokens() {
        assert_eq!(toks("[my]]col]"), vec![Tok::Quoted("my]col".into())]);
        assert_eq!(toks("N'it''s'"), vec![Tok::Str(b"it's".to_vec())]);
        assert_eq!(toks(r"'a\n'"), vec![Tok::Str(br"a\n".to_vec())]);
        assert_eq!(
            toks("@p1 @@IDENTITY #tmp"),
            vec![
                Tok::UserVar("p1".into()),
                Tok::SysVar("identity".into()),
                Tok::Quoted("#tmp".into())
            ]
        );
        assert_eq!(toks("/* a /* b */ c */ 1--x"), vec![Tok::Num("1".into())]);
        assert_eq!(toks("1e30"), vec![Tok::Num("CAST(1e30 AS double precision)".into())]);
        assert_eq!(toks("1.5"), vec![Tok::Num("1.5".into())]);
        assert_eq!(toks("0x0aFF"), vec![Tok::Hex(vec![0x0a, 0xff])]);
    }
}


/// A sign written right before a number where a value begins (`VALUES
/// (-3)`, `= -1.5`, `(, -2`): one number. Left as a sign and a number it
/// was sent as `- 3`, which an INSERT's value list refused ("invalid input
/// syntax for type integer").
fn signed_numbers(tokens: Vec<Token>) -> Vec<Token> {
    let mut out: Vec<Token> = Vec::with_capacity(tokens.len());
    let mut it = tokens.into_iter().peekable();
    while let Some(t) = it.next() {
        let sign = t.is_op("-") || t.is_op("+");
        let starts_value = out.last().is_none_or(|p: &Token| match &p.tok {
            Tok::Op(o) => o != ")",
            Tok::Word(w) => matches!(
                w.to_ascii_uppercase().as_str(),
                "SELECT" | "VALUES" | "WHERE" | "AND" | "OR" | "NOT" | "THEN" | "ELSE" | "WHEN" | "RETURN" | "SET" | "IN" | "BETWEEN" | "LIKE" | "IS" | "TOP" | "BY" | "ON" | "CASE"
            ),
            _ => false,
        });
        if sign && starts_value {
            if let Some(Tok::Num(n)) = it.peek().map(|n| &n.tok) {
                if !n.starts_with(['-', '+']) {
                    let n = n.clone();
                    let next = it.next().unwrap();
                    let mut merged = next;
                    merged.tok = Tok::Num(if t.is_op("-") { format!("-{n}") } else { n });
                    merged.space = t.space;
                    out.push(merged);
                    continue;
                }
            }
        }
        out.push(t);
    }
    out
}
