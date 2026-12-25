//! `json`: a document kept as the text it was written as (`DbType::JSONTEXT`).
//!
//! PostgreSQL's `json` stores its input verbatim — whitespace, key order and
//! duplicate keys included — and its operators read the text each time:
//! `->` hands back the member's own text, `{"a": [1,  2]}` -> 'a' is `[1,  2]`
//! with its two spaces, and of duplicate keys the last is the one found. This
//! module is that reading: a scanner over the text that finds a member's span
//! without building the document, so what `->` returns is a slice of what was
//! stored.
//!
//! The text is one document already (`value_codec::check_json_text` refused
//! anything else on the way in), so the scanner trusts its shape and reports
//! a malformed span as an error rather than guessing.

use crate::core::jsonb::Step;

/// A byte span of the stored text.
pub type Span = std::ops::Range<usize>;

fn malformed(at: usize) -> String {
    format!("invalid input syntax for type json: malformed document at byte {at}")
}

/// The head of every refusal of a text that is no document.
pub(crate) const REFUSED: &str = "invalid input syntax for type json";

/// The refusal of `text`, with what PostgreSQL tells as its DETAIL and its
/// CONTEXT; `reason`, the reader's own words, where [`fault`] finds none.
pub fn refusal(text: &str, reason: &str) -> String {
    match fault(text) {
        Some((detail, context)) => format!("{REFUSED} (DETAIL: {detail}) (CONTEXT: {context})"),
        None => format!("{REFUSED}: {reason}"),
    }
}

/// A token as PostgreSQL's `jsonapi.c` cuts them; a literal or a number is a
/// `Scalar`.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Token {
    Punct(u8),
    Str,
    Scalar,
    End,
}

struct Lexer<'a> {
    text: &'a str,
    /// The token last read.
    span: Span,
    token: Token,
    line: usize,
    line_start: usize,
}

impl Lexer<'_> {
    /// Reads the next token; the DETAIL where there is none.
    fn next(&mut self) -> Result<(), String> {
        let b = self.text.as_bytes();
        let in_a_word = |c: u8| c.is_ascii_alphanumeric() || c == b'_' || c >= 0x80;
        let mut i = self.span.end;
        while i < b.len() && matches!(b[i], b' ' | b'\t' | b'\n' | b'\r') {
            i += 1;
            if b[i - 1] == b'\n' {
                self.line += 1;
                self.line_start = i;
            }
        }
        let start = i;
        let Some(&first) = b.get(i) else {
            (self.span, self.token) = (i..i, Token::End);
            return Ok(());
        };
        match first {
            b'{' | b'}' | b'[' | b']' | b',' | b':' => {
                (self.span, self.token) = (i..i + 1, Token::Punct(first));
                return Ok(());
            }
            b'"' => {
                self.span = start..self.string(start)?;
                self.token = Token::Str;
                return Ok(());
            }
            _ => {}
        }
        let mut good = true;
        if first == b'-' || first.is_ascii_digit() {
            let digits = |mut i: usize| {
                while b.get(i).is_some_and(u8::is_ascii_digit) {
                    i += 1;
                }
                i
            };
            i += usize::from(first == b'-');
            let whole = i;
            i = if b.get(i) == Some(&b'0') { i + 1 } else { digits(i) };
            good = i > whole;
            if good && b.get(i) == Some(&b'.') {
                let from = i + 1;
                i = digits(from);
                good = i > from;
            }
            if good && matches!(b.get(i), Some(b'e' | b'E')) {
                i += 1 + usize::from(matches!(b.get(i + 1), Some(b'+' | b'-')));
                let from = i;
                i = digits(from);
                good = i > from;
            }
        }
        let read = i;
        while i < b.len() && in_a_word(b[i]) {
            i += 1;
        }
        good &= match first == b'-' || first.is_ascii_digit() {
            true => i == read,
            false => matches!(&b[start..i], b"true" | b"false" | b"null"),
        };
        // (A character of its own is a token of one.)
        self.span = start..i.max(start + 1);
        if !good {
            return Err(format!("Token \"{}\" is invalid.", &self.text[self.span.clone()]));
        }
        self.token = Token::Scalar;
        Ok(())
    }

    /// Where the string from `start` ends.
    fn string(&mut self, start: usize) -> Result<usize, String> {
        let b = self.text.as_bytes();
        let past = |at: usize| at + self.text[at..].chars().next().map_or(0, char::len_utf8);
        let mut i = start + 1;
        loop {
            let unfinished = || (start..b.len(), format!("Token \"{}\" is invalid.", &self.text[start..]));
            let (span, detail) = match b.get(i) {
                None => unfinished(),
                Some(b'"') => return Ok(i + 1),
                Some(c) if *c < 0x20 => (start..i, format!("Character with value 0x{c:02x} must be escaped.")),
                Some(b'\\') => match b.get(i + 1) {
                    None => unfinished(),
                    Some(b'"' | b'\\' | b'/' | b'b' | b'f' | b'n' | b'r' | b't') => {
                        i += 2;
                        continue;
                    }
                    Some(b'u') => match (i + 2..i + 6).find(|at| !b.get(*at).is_some_and(u8::is_ascii_hexdigit)) {
                        None => {
                            i += 6;
                            continue;
                        }
                        Some(at) if at >= b.len() => unfinished(),
                        Some(at) => (start..past(at), "\"\\u\" must be followed by four hexadecimal digits.".to_string()),
                    },
                    Some(_) => {
                        let end = past(i + 1);
                        (start..end, format!("Escape sequence \"{}\" is invalid.", &self.text[i..end]))
                    }
                },
                Some(_) => {
                    i += 1;
                    continue;
                }
            };
            self.span = span;
            return Err(detail);
        }
    }

    /// `Expected …, but found "x".`
    fn unexpected(&self, expected: &str) -> String {
        match self.token {
            Token::End => "The input string ended unexpectedly.".to_string(),
            _ => format!("Expected {expected}, but found \"{}\".", &self.text[self.span.clone()]),
        }
    }

    /// The line the reading stopped in: the end of it that was read.
    fn context(&self) -> String {
        let b = self.text.as_bytes();
        let end = self.span.end;
        let mut from = self.line_start.min(end);
        while end - from >= 50 {
            from += self.text[from..].chars().next().map_or(1, char::len_utf8);
        }
        if from - self.line_start.min(from) <= 3 {
            from = self.line_start.min(from);
        }
        let before = if from > self.line_start { "..." } else { "" };
        let goes_on = self.token != Token::End && b.get(end).is_some_and(|c| !matches!(c, b'\n' | b'\r'));
        format!("JSON data, line {}: {before}{}{}", self.line, &self.text[from..end], if goes_on { "..." } else { "" })
    }

    /// Reads one document to the end of the text.
    fn document(&mut self) -> Result<(), String> {
        const OPEN_OBJECT: Token = Token::Punct(b'{');
        const OPEN_ARRAY: Token = Token::Punct(b'[');
        // The bracket that ends each object and array around the token.
        let mut open: Vec<u8> = Vec::new();
        self.next()?;
        loop {
            // A value.
            match self.token {
                OPEN_OBJECT => {
                    self.next()?;
                    if self.token != Token::Punct(b'}') {
                        if self.token != Token::Str {
                            return Err(self.unexpected("string or \"}\""));
                        }
                        open.push(b'}');
                        self.label()?;
                        continue;
                    }
                }
                OPEN_ARRAY => {
                    self.next()?;
                    if self.token != Token::Punct(b']') {
                        open.push(b']');
                        continue;
                    }
                }
                Token::Str | Token::Scalar => {}
                _ => return Err(self.unexpected("JSON value")),
            }
            self.next()?;
            // What follows it.
            loop {
                let Some(&close) = open.last() else {
                    return match self.token {
                        Token::End => Ok(()),
                        _ => Err(self.unexpected("end of input")),
                    };
                };
                if self.token == Token::Punct(close) {
                    open.pop();
                    self.next()?;
                    continue;
                }
                if self.token != Token::Punct(b',') {
                    return Err(self.unexpected(if close == b'}' { "\",\" or \"}\"" } else { "\",\" or \"]\"" }));
                }
                self.next()?;
                if close == b'}' {
                    if self.token != Token::Str {
                        return Err(self.unexpected("string"));
                    }
                    self.label()?;
                }
                break;
            }
        }
    }

    /// Past a member's name and its colon.
    fn label(&mut self) -> Result<(), String> {
        self.next()?;
        if self.token != Token::Punct(b':') {
            return Err(self.unexpected("\":\""));
        }
        self.next()
    }
}

/// Why `text` is no document, as PostgreSQL tells it: the DETAIL and the
/// CONTEXT. `None` for one that is, and for a fault it does not look for (a
/// lone surrogate, a number too large).
pub fn fault(text: &str) -> Option<(String, String)> {
    let mut lexer = Lexer { text, span: 0..0, token: Token::Scalar, line: 1, line_start: 0 };
    let detail = lexer.document().err()?;
    Some((detail, lexer.context()))
}

#[cfg(test)]
mod fault_tests {
    use super::fault;

    /// Breaks when the words differ from PostgreSQL 18's.
    #[test]
    fn a_text_that_is_no_document_says_why() {
        for (text, detail, context) in [
            (r#"{"a":1,}"#, r#"Expected string, but found "}"."#, r#"1: {"a":1,}"#),
            ("{a:1}", r#"Token "a" is invalid."#, "1: {a..."),
            ("", "The input string ended unexpectedly.", "1: "),
            ("[1,2", "The input string ended unexpectedly.", "1: [1,2"),
            ("tru", r#"Token "tru" is invalid."#, "1: tru"),
            (r#"{"a" 1}"#, r#"Expected ":", but found "1"."#, r#"1: {"a" 1..."#),
            ("1 2", r#"Expected end of input, but found "2"."#, "1: 1 2"),
            (r#""abc"#, r#"Token ""abc" is invalid."#, r#"1: "abc"#),
            (r#""\x""#, r#"Escape sequence "\x" is invalid."#, r#"1: "\x..."#),
            ("01", r#"Token "01" is invalid."#, "1: 01"),
            ("[1 2]", r#"Expected "," or "]", but found "2"."#, "1: [1 2..."),
            ("{\"a\":1,\n\"b\":tru}", r#"Token "tru" is invalid."#, r#"2: "b":tru..."#),
        ] {
            assert_eq!(fault(text), Some((detail.to_string(), format!("JSON data, line {context}"))), "{text}");
        }
        for text in ["1", " [1, {\"a\": [] , \"b\":{}}, -1.5e+3 ] ", r#""\u00e9\n""#, "null"] {
            assert_eq!(fault(text), None, "{text}");
        }
    }
}

fn skip_ws(b: &[u8], mut i: usize) -> usize {
    while i < b.len() && matches!(b[i], b' ' | b'\t' | b'\n' | b'\r') {
        i += 1;
    }
    i
}

/// The end of the string whose opening quote is at `i`.
fn string_end(b: &[u8], mut i: usize) -> Result<usize, String> {
    let start = i;
    i += 1;
    while i < b.len() {
        match b[i] {
            b'\\' => i += 2,
            b'"' => return Ok(i + 1),
            _ => i += 1,
        }
    }
    Err(malformed(start))
}

/// The end of the value starting at `i` (whitespace already skipped).
fn value_end(b: &[u8], i: usize) -> Result<usize, String> {
    match b.get(i) {
        Some(b'"') => string_end(b, i),
        Some(b'{') | Some(b'[') => {
            let mut depth = 0usize;
            let mut j = i;
            while j < b.len() {
                match b[j] {
                    b'"' => {
                        j = string_end(b, j)?;
                        continue;
                    }
                    b'{' | b'[' => depth += 1,
                    b'}' | b']' => {
                        depth -= 1;
                        if depth == 0 {
                            return Ok(j + 1);
                        }
                    }
                    _ => {}
                }
                j += 1;
            }
            Err(malformed(i))
        }
        Some(_) => {
            let mut j = i;
            while j < b.len() && !matches!(b[j], b',' | b'}' | b']' | b' ' | b'\t' | b'\n' | b'\r') {
                j += 1;
            }
            if j == i { Err(malformed(i)) } else { Ok(j) }
        }
        None => Err(malformed(i)),
    }
}

/// The span of the whole document, without its surrounding whitespace.
fn document(text: &str) -> Result<Span, String> {
    let b = text.as_bytes();
    let start = skip_ws(b, 0);
    let end = value_end(b, start)?;
    Ok(start..end)
}

/// The unescaped text of the string spanning `span` (quotes included).
fn unescape(text: &str, span: Span) -> Result<String, String> {
    serde_json::from_str::<String>(&text[span.clone()]).map_err(|_| malformed(span.start))
}

/// Of object `span`, the value of the last member keyed `key`.
fn member(text: &str, span: Span, key: &str) -> Result<Option<Span>, String> {
    let b = text.as_bytes();
    let mut i = skip_ws(b, span.start + 1);
    let mut found = None;
    if b.get(i) == Some(&b'}') {
        return Ok(None);
    }
    loop {
        if b.get(i) != Some(&b'"') {
            return Err(malformed(i));
        }
        let key_end = string_end(b, i)?;
        let name = unescape(text, i..key_end)?;
        i = skip_ws(b, key_end);
        if b.get(i) != Some(&b':') {
            return Err(malformed(i));
        }
        i = skip_ws(b, i + 1);
        let end = value_end(b, i)?;
        if name == key {
            found = Some(i..end);
        }
        i = skip_ws(b, end);
        match b.get(i) {
            Some(b',') => i = skip_ws(b, i + 1),
            Some(b'}') => return Ok(found),
            _ => return Err(malformed(i)),
        }
    }
}

/// Of array `span`, its elements' spans.
fn elements(text: &str, span: Span) -> Result<Vec<Span>, String> {
    let b = text.as_bytes();
    let mut i = skip_ws(b, span.start + 1);
    let mut out = Vec::new();
    if b.get(i) == Some(&b']') {
        return Ok(out);
    }
    loop {
        let end = value_end(b, i)?;
        out.push(i..end);
        i = skip_ws(b, end);
        match b.get(i) {
            Some(b',') => i = skip_ws(b, i + 1),
            Some(b']') => return Ok(out),
            _ => return Err(malformed(i)),
        }
    }
}

fn element(text: &str, span: Span, index: i64) -> Result<Option<Span>, String> {
    let all = elements(text, span)?;
    let at = if index < 0 { all.len() as i64 + index } else { index };
    Ok(usize::try_from(at).ok().and_then(|at| all.get(at).cloned()))
}

/// The span `steps` reach in the stored `text`, `None` when one is missing
/// (or meets a container of the other kind), as `->` and `#>` answer.
pub fn get_path(text: &str, steps: &[Step]) -> Result<Option<Span>, String> {
    let mut at = document(text)?;
    for step in steps {
        let kind = text.as_bytes()[at.start];
        let next = match (step, kind) {
            (Step::Key(k), b'{') => member(text, at, k)?,
            (Step::Index(n), b'[') => element(text, at, *n)?,
            (Step::Either(k), b'{') => member(text, at, k)?,
            (Step::Either(k), b'[') => match k.parse::<i64>() {
                Ok(n) => element(text, at, n)?,
                Err(_) => None,
            },
            _ => None,
        };
        let Some(next) = next else { return Ok(None) };
        at = next;
    }
    Ok(Some(at))
}

/// The document's elements, when it is an array; `Err` naming what it is
/// (`"an object"`, `"a scalar"`) otherwise. For `json_array_elements`.
pub fn array_elements(text: &str) -> Result<Result<Vec<Span>, &'static str>, String> {
    let span = document(text)?;
    Ok(match text.as_bytes()[span.start] {
        b'[' => Ok(elements(text, span)?),
        b'{' => Err("an object"),
        _ => Err("a scalar"),
    })
}

/// The document's members in the order written, every one of them (a key
/// written twice is two), when it is an object; `Err` naming what it is
/// (`"an array"`, `"a scalar"`) otherwise. For `json_each` and
/// `json_object_keys`.
pub fn object_members(text: &str) -> Result<Result<Vec<(String, Span)>, &'static str>, String> {
    let span = document(text)?;
    let b = text.as_bytes();
    match b[span.start] {
        b'{' => {}
        b'[' => return Ok(Err("an array")),
        _ => return Ok(Err("a scalar")),
    }
    let mut out = Vec::new();
    let mut i = skip_ws(b, span.start + 1);
    if b.get(i) == Some(&b'}') {
        return Ok(Ok(out));
    }
    loop {
        if b.get(i) != Some(&b'"') {
            return Err(malformed(i));
        }
        let key_end = string_end(b, i)?;
        let name = unescape(text, i..key_end)?;
        i = skip_ws(b, key_end);
        if b.get(i) != Some(&b':') {
            return Err(malformed(i));
        }
        i = skip_ws(b, i + 1);
        let end = value_end(b, i)?;
        out.push((name, i..end));
        i = skip_ws(b, end);
        match b.get(i) {
            Some(b',') => i = skip_ws(b, i + 1),
            Some(b'}') => return Ok(Ok(out)),
            _ => return Err(malformed(i)),
        }
    }
}

/// What `->>` / `#>>` gives for the value at `span`: a string unescaped, a
/// JSON `null` as SQL NULL, anything else its text as stored.
pub fn as_text(text: &str, span: Span) -> Result<Option<String>, String> {
    let raw = &text[span.clone()];
    match text.as_bytes()[span.start] {
        b'"' => unescape(text, span).map(Some),
        _ if raw == "null" => Ok(None),
        _ => Ok(Some(raw.to_string())),
    }
}

/// `json_typeof`: what the document's outermost value is.
pub fn type_of(text: &str) -> Result<&'static str, String> {
    let span = document(text)?;
    let raw = &text[span.clone()];
    Ok(match text.as_bytes()[span.start] {
        b'{' => "object",
        b'[' => "array",
        b'"' => "string",
        b't' | b'f' => "boolean",
        b'n' if raw == "null" => "null",
        _ => "number",
    })
}

/// `json_array_length`: the outermost array's element count.
pub fn array_length(text: &str) -> Result<i32, String> {
    let span = document(text)?;
    if text.as_bytes()[span.start] != b'[' {
        return Err(if text.as_bytes()[span.start] == b'{' {
            "cannot get array length of a non-array".to_string()
        } else {
            "cannot get array length of a scalar".to_string()
        });
    }
    Ok(elements(text, span)?.len() as i32)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn path(text: &str, steps: &[Step]) -> Option<String> {
        get_path(text, steps).unwrap().map(|s| text[s].to_string())
    }

    /// Every answer here is PostgreSQL 17's.
    #[test]
    fn members_are_their_own_text_and_the_last_duplicate_wins() {
        let doc = r#" {"b": 1,  "a": [1,  2], "b": 3} "#;
        assert_eq!(path(doc, &[Step::Key("a".into())]).as_deref(), Some("[1,  2]"));
        assert_eq!(path(doc, &[Step::Key("b".into())]).as_deref(), Some("3"));
        assert_eq!(path(doc, &[Step::Key("z".into())]), None);
        assert_eq!(path(doc, &[Step::Key("a".into()), Step::Index(-1)]).as_deref(), Some("2"));
        assert_eq!(path(doc, &[Step::Index(0)]), None);
        let doc = r#"[1, {"z" : true}]"#;
        assert_eq!(path(doc, &[Step::Index(1)]).as_deref(), Some(r#"{"z" : true}"#));
        assert_eq!(path(doc, &[Step::Either("1".into()), Step::Key("z".into())]).as_deref(), Some("true"));
        assert_eq!(path(doc, &[Step::Index(5)]), None);
    }

    #[test]
    fn text_reads_strings_unescaped_and_null_as_null() {
        let doc = r#"{"a":"é", "n": null, "x": [1,  2]}"#;
        let at = |k: &str| get_path(doc, &[Step::Key(k.into())]).unwrap().unwrap();
        assert_eq!(as_text(doc, at("a")).unwrap().as_deref(), Some("é"));
        assert_eq!(as_text(doc, at("n")).unwrap(), None);
        assert_eq!(as_text(doc, at("x")).unwrap().as_deref(), Some("[1,  2]"));
        assert_eq!(type_of("  [1]").unwrap(), "array");
        assert_eq!(type_of("1e2").unwrap(), "number");
        assert_eq!(array_length("[1,2, 3]").unwrap(), 3);
        assert!(array_length("{}").is_err());
    }
}
