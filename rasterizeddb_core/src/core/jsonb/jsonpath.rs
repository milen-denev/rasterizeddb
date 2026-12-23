//! SQL/JSON path expressions: `jsonb_path_query(doc, '$.a[*] ? (@ > 1)')`,
//! `doc @? path`, `doc @@ path` and the `JSON_VALUE` family, as PostgreSQL
//! reads them.
//!
//! A path is parsed once per text ([`cached`]) and walked over the encoded
//! document: a member is a subslice, so nothing is decoded to reach it and a
//! number keeps the digits it was stored with. Every item is an encoded
//! value, what a path computes included.
//!
//! `lax`, the default, opens an array where a member, a filter or a method
//! meets one, wraps a value where a subscript does, and reads past what is
//! not there; `strict` fails on each. An error inside a filter makes its
//! condition unknown, as there. `datetime()` and its kin, which give values
//! no document holds, are refused.

use std::borrow::Cow;
use std::cmp::Ordering;
use std::sync::Arc;

use super::*;
use crate::core::rql::pg_numeric::{self, PgNum};

type Item<'a> = Cow<'a, [u8]>;

#[derive(Debug, Clone, PartialEq)]
enum Op {
    Add,
    Sub,
    Mul,
    Div,
    Mod,
}

#[derive(Debug, Clone, Copy, PartialEq)]
enum Test {
    Eq,
    Ne,
    Lt,
    Le,
    Gt,
    Ge,
}

#[derive(Debug, Clone, Copy, PartialEq)]
enum Method {
    Type,
    Size,
    Double,
    Ceiling,
    Floor,
    Abs,
    KeyValue,
    BigInt,
    Integer,
    Number,
    Boolean,
    Str,
}

#[derive(Debug, Clone)]
enum Expr {
    Root,
    Current,
    Last,
    Var(String),
    /// A constant, encoded.
    Value(Vec<u8>),
    Steps(Box<Expr>, Vec<PathStep>),
    Arith(Box<Expr>, Op, Box<Expr>),
    Sign(bool, Box<Expr>),
    /// A condition where a value stands: `$.a > 1` is a path too.
    Cond(Box<Cond>),
}

#[derive(Debug, Clone)]
enum PathStep {
    Member(String),
    AnyMember,
    /// `.**{from to to}`.
    Descend(u32, u32),
    AnyElement,
    Elements(Vec<(Expr, Option<Expr>)>),
    Filter(Cond),
    Method(Method),
}

#[derive(Debug, Clone)]
enum Cond {
    And(Box<Cond>, Box<Cond>),
    Or(Box<Cond>, Box<Cond>),
    Not(Box<Cond>),
    Test(Expr, Test, Expr),
    Like(Expr, String, String),
    StartsWith(Expr, Expr),
    Exists(Expr),
    IsUnknown(Box<Cond>),
}

/// A parsed path.
#[derive(Debug)]
pub struct JsonPath {
    strict: bool,
    expr: Expr,
}

// ---------------------------------------------------------------------------
// reading
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, PartialEq)]
enum Token {
    Word(String),
    Text(String),
    Number(String),
    Var(String),
    Punct(&'static str),
}

const PUNCT: &[&str] = &[
    "**", "&&", "||", "==", "!=", "<>", "<=", ">=", "$", "@", ".", "*", "[", "]", "(", ")", "{", "}", "?", "!", ",", "<", ">", "=",
    "+", "-", "/", "%", ":",
];

fn syntax(path: &str, what: &str) -> String {
    if path.trim().is_empty() {
        return format!("invalid input syntax for type jsonpath: \"{path}\"");
    }
    format!("syntax error{what} of jsonpath input")
}

fn lex(path: &str) -> Result<Vec<Token>, String> {
    let b = path.as_bytes();
    let mut out = Vec::new();
    let mut i = 0;
    let word_byte = |c: u8| c.is_ascii_alphanumeric() || c == b'_' || c >= 0x80;
    while i < b.len() {
        let c = b[i];
        if c.is_ascii_whitespace() {
            i += 1;
        } else if b[i..].starts_with(b"/*") {
            i = path[i..].find("*/").map(|at| i + at + 2).ok_or_else(|| "unexpected end of comment of jsonpath input".to_string())?;
        } else if c == b'"' {
            let (text, end) = quoted(path, i)?;
            out.push(Token::Text(text));
            i = end;
        } else if c == b'$' && b.get(i + 1) == Some(&b'"') {
            let (name, end) = quoted(path, i + 1)?;
            out.push(Token::Var(name));
            i = end;
        } else if c == b'$' && b.get(i + 1).is_some_and(|c| word_byte(*c)) {
            let end = (i + 1..b.len()).find(|j| !word_byte(b[*j])).unwrap_or(b.len());
            out.push(Token::Var(path[i + 1..end].to_string()));
            i = end;
        } else if c.is_ascii_digit() || (c == b'.' && b.get(i + 1).is_some_and(u8::is_ascii_digit)) {
            let mut j = i;
            while j < b.len() && (b[j].is_ascii_digit() || b[j] == b'_') {
                j += 1;
            }
            if b.get(j) == Some(&b'.') && b.get(j + 1).is_none_or(|c| *c != b'*' && !c.is_ascii_alphabetic()) {
                j += 1;
                while j < b.len() && (b[j].is_ascii_digit() || b[j] == b'_') {
                    j += 1;
                }
            }
            if matches!(b.get(j), Some(b'e' | b'E')) {
                let digits = j + 1 + usize::from(matches!(b.get(j + 1), Some(b'+' | b'-')));
                if b.get(digits).is_some_and(u8::is_ascii_digit) {
                    j = digits;
                    while j < b.len() && b[j].is_ascii_digit() {
                        j += 1;
                    }
                }
            }
            if b.get(j).is_some_and(|c| word_byte(*c)) {
                return Err(format!("trailing junk after numeric literal at or near \"{}\" of jsonpath input", &path[i..=j]));
            }
            out.push(Token::Number(path[i..j].replace('_', "")));
            i = j;
        } else if word_byte(c) {
            let end = (i..b.len()).find(|j| !word_byte(b[*j])).unwrap_or(b.len());
            out.push(Token::Word(path[i..end].to_string()));
            i = end;
        } else if let Some(p) = PUNCT.iter().find(|p| b[i..].starts_with(p.as_bytes())) {
            out.push(Token::Punct(p));
            i += p.len();
        } else {
            return Err(syntax(path, &format!(" at or near \"{}\"", path[i..].chars().next().unwrap_or(' '))));
        }
    }
    Ok(out)
}

/// The string starting at the quote at `at`, and where it ends. Its escapes
/// are JSON's, `\v`, `\xHH`, `\u{…}`, and a backslash before any other
/// character that character.
fn quoted(path: &str, at: usize) -> Result<(String, usize), String> {
    let mut out = String::new();
    let mut chars = path[at + 1..].char_indices();
    let hex = |text: &str| u32::from_str_radix(text, 16).map_err(|_| "invalid Unicode escape sequence".to_string());
    while let Some((i, c)) = chars.next() {
        match c {
            '"' => return Ok((out, at + 1 + i + 1)),
            '\\' => match chars.next() {
                Some((_, 'n')) => out.push('\n'),
                Some((_, 't')) => out.push('\t'),
                Some((_, 'r')) => out.push('\r'),
                Some((_, 'b')) => out.push('\u{8}'),
                Some((_, 'f')) => out.push('\u{c}'),
                Some((_, 'v')) => out.push('\u{b}'),
                Some((j, kind @ ('x' | 'u'))) => {
                    let rest = &path[at + 1 + j + 1..];
                    let take = |from: usize, n: usize| -> Result<u32, String> {
                        hex(rest.get(from..from + n).ok_or("invalid Unicode escape sequence")?)
                    };
                    let (mut code, mut used) = if kind == 'x' {
                        (take(0, 2)?, 2)
                    } else if rest.starts_with('{') {
                        let end = rest.find('}').ok_or("invalid Unicode escape sequence")?;
                        (hex(&rest[1..end])?, end + 1)
                    } else {
                        (take(0, 4)?, 4)
                    };
                    if (0xD800..0xDC00).contains(&code) && rest[used..].starts_with("\\u") {
                        let low = take(used + 2, 4)?;
                        code = 0x10000 + ((code - 0xD800) << 10) + low.wrapping_sub(0xDC00);
                        used += 6;
                    }
                    out.push(char::from_u32(code).ok_or("unsupported Unicode escape sequence")?);
                    for _ in 0..rest[..used].chars().count() {
                        chars.next();
                    }
                }
                Some((_, other)) => out.push(other),
                None => break,
            },
            other => out.push(other),
        }
    }
    Err("unterminated quoted string of jsonpath input".to_string())
}

struct Parser<'p> {
    path: &'p str,
    tokens: Vec<Token>,
    at: usize,
    depth: usize,
}

/// How deep a path's parentheses, filters and signs may nest: the parser and
/// the walk recurse once per level.
const MAX_DEPTH: usize = 128;

impl Parser<'_> {
    fn peek(&self) -> Option<&Token> {
        self.tokens.get(self.at)
    }

    fn is(&self, p: &str) -> bool {
        matches!(self.peek(), Some(Token::Punct(q)) if *q == p)
    }

    fn eat(&mut self, p: &str) -> bool {
        let is = self.is(p);
        self.at += usize::from(is);
        is
    }

    fn word(&mut self, w: &str) -> bool {
        let is = matches!(self.peek(), Some(Token::Word(x)) if x == w);
        self.at += usize::from(is);
        is
    }

    fn fail<T>(&self) -> Result<T, String> {
        Err(match self.peek() {
            // PostgreSQL has read past a bare word before it refuses it.
            None | Some(Token::Word(_)) => syntax(self.path, " at end"),
            Some(t) => {
                let shown = match t {
                    Token::Number(w) => w.clone(),
                    Token::Word(_) => unreachable!("answered above"),
                    Token::Text(w) => format!("\"{w}\""),
                    Token::Var(w) => format!("${w}"),
                    Token::Punct(p) => p.to_string(),
                };
                format!("syntax error at or near \"{shown}\" of jsonpath input")
            }
        })
    }

    fn need(&mut self, p: &str) -> Result<(), String> {
        if self.eat(p) { Ok(()) } else { self.fail() }
    }

    fn nested<T>(&mut self, read: impl FnOnce(&mut Self) -> Result<T, String>) -> Result<T, String> {
        self.depth += 1;
        if self.depth > MAX_DEPTH {
            return Err("54001: a jsonpath nests too deeply".to_string());
        }
        let out = read(self);
        self.depth -= 1;
        out
    }

    /// A condition or a value, whichever is there: both start alike, so the
    /// value reading is tried where no condition can be read.
    fn top(&mut self) -> Result<Expr, String> {
        let start = self.at;
        let cond = self.or();
        match cond {
            Ok(c) if self.ends_top() => Ok(Expr::Cond(Box::new(c))),
            cond => {
                let furthest = self.at;
                self.at = start;
                match self.sum() {
                    Ok(e) if self.ends_top() => Ok(e),
                    Ok(_) => match cond {
                        Err(e) if furthest > self.at => Err(e),
                        _ => self.fail(),
                    },
                    Err(e) => Err(e),
                }
            }
        }
    }

    fn ends_top(&self) -> bool {
        self.peek().is_none()
    }

    fn or(&mut self) -> Result<Cond, String> {
        crate::core::stack_limit::check()?;
        let mut left = self.and()?;
        while self.eat("||") {
            left = Cond::Or(Box::new(left), Box::new(self.and()?));
        }
        Ok(left)
    }

    fn and(&mut self) -> Result<Cond, String> {
        let mut left = self.test()?;
        while self.eat("&&") {
            left = Cond::And(Box::new(left), Box::new(self.test()?));
        }
        Ok(left)
    }

    fn test(&mut self) -> Result<Cond, String> {
        crate::core::stack_limit::spare(self.at)?;
        if self.eat("!") {
            return self.nested(|p| {
                if p.word("exists") {
                    return Ok(Cond::Not(Box::new(p.exists()?)));
                }
                p.need("(")?;
                let inner = p.or()?;
                p.need(")")?;
                Ok(Cond::Not(Box::new(inner)))
            });
        }
        if self.word("exists") {
            return self.exists();
        }
        // `( condition )`, unless the parentheses hold a value.
        if self.is("(") {
            let start = self.at;
            self.at += 1;
            let inner = self.nested(|p| p.or().and_then(|c| p.need(")").map(|()| c)));
            if let Ok(c) = inner {
                if self.word("is") {
                    if !self.word("unknown") {
                        return self.fail();
                    }
                    return Ok(Cond::IsUnknown(Box::new(c)));
                }
                return Ok(c);
            }
            self.depth = self.depth.min(MAX_DEPTH) - usize::from(self.depth > 0);
            self.at = start;
        }
        let left = self.sum()?;
        let test = match self.peek() {
            Some(Token::Punct(p)) => match *p {
                "==" | "=" => Test::Eq,
                "!=" | "<>" => Test::Ne,
                "<" => Test::Lt,
                "<=" => Test::Le,
                ">" => Test::Gt,
                ">=" => Test::Ge,
                _ => return self.fail(),
            },
            Some(Token::Word(w)) if w == "like_regex" => {
                self.at += 1;
                let Some(Token::Text(pattern)) = self.peek().cloned() else { return self.fail() };
                self.at += 1;
                let mut flags = String::new();
                if self.word("flag") {
                    let Some(Token::Text(f)) = self.peek().cloned() else { return self.fail() };
                    self.at += 1;
                    if let Some(bad) = f.chars().find(|c| !"isxmq".contains(*c)) {
                        return Err(format!("invalid input syntax for type jsonpath: unrecognized flag character \"{bad}\" in LIKE_REGEX predicate"));
                    }
                    flags = f;
                }
                return Ok(Cond::Like(left, pattern, flags));
            }
            Some(Token::Word(w)) if w == "starts" => {
                self.at += 1;
                if !self.word("with") {
                    return self.fail();
                }
                let prefix = match self.peek().cloned() {
                    Some(Token::Text(t)) => Expr::Value(string(&t)),
                    Some(Token::Var(v)) => Expr::Var(v),
                    _ => return self.fail(),
                };
                self.at += 1;
                return Ok(Cond::StartsWith(left, prefix));
            }
            _ => return self.fail(),
        };
        self.at += 1;
        Ok(Cond::Test(left, test, self.sum()?))
    }

    fn exists(&mut self) -> Result<Cond, String> {
        self.need("(")?;
        let inner = self.sum()?;
        self.need(")")?;
        Ok(Cond::Exists(inner))
    }

    fn sum(&mut self) -> Result<Expr, String> {
        let mut left = self.product()?;
        loop {
            let op = if self.eat("+") {
                Op::Add
            } else if self.eat("-") {
                Op::Sub
            } else {
                return Ok(left);
            };
            left = Expr::Arith(Box::new(left), op, Box::new(self.product()?));
        }
    }

    fn product(&mut self) -> Result<Expr, String> {
        let mut left = self.signed()?;
        loop {
            let op = if self.eat("*") {
                Op::Mul
            } else if self.eat("/") {
                Op::Div
            } else if self.eat("%") {
                Op::Mod
            } else {
                return Ok(left);
            };
            left = Expr::Arith(Box::new(left), op, Box::new(self.signed()?));
        }
    }

    fn signed(&mut self) -> Result<Expr, String> {
        crate::core::stack_limit::spare(self.at)?;
        if self.eat("-") {
            return self.nested(|p| Ok(Expr::Sign(true, Box::new(p.signed()?))));
        }
        if self.eat("+") {
            return self.nested(|p| Ok(Expr::Sign(false, Box::new(p.signed()?))));
        }
        self.accessors()
    }

    fn accessors(&mut self) -> Result<Expr, String> {
        let Some(token) = self.peek().cloned() else { return self.fail() };
        self.at += 1;
        let head = match token {
            Token::Punct("$") => Expr::Root,
            Token::Punct("@") => Expr::Current,
            Token::Punct("(") => self.nested(|p| {
                // `($.a > 1).type()`: a condition as a value.
                let start = p.at;
                if let Ok(c) = p.or() {
                    if p.eat(")") {
                        return Ok(Expr::Cond(Box::new(c)));
                    }
                }
                p.at = start;
                let inner = p.sum()?;
                p.need(")")?;
                Ok(inner)
            })?,
            Token::Var(v) => Expr::Var(v),
            Token::Text(t) => Expr::Value(string(&t)),
            Token::Number(n) => Expr::Value(super::encode_text(&whole_number(&n))?),
            Token::Word(w) => match w.as_str() {
                "last" => Expr::Last,
                "true" | "false" | "null" => Expr::Value(super::encode_text(&w)?),
                _ => {
                    self.at -= 1;
                    return self.fail();
                }
            },
            _ => {
                self.at -= 1;
                return self.fail();
            }
        };
        let mut steps = Vec::new();
        loop {
            if self.eat(".") {
                steps.push(self.after_dot()?);
            } else if self.eat("[") {
                if self.eat("*") {
                    self.need("]")?;
                    steps.push(PathStep::AnyElement);
                    continue;
                }
                let mut wanted = Vec::new();
                loop {
                    let from = self.sum()?;
                    let to = if self.word("to") { Some(self.sum()?) } else { None };
                    wanted.push((from, to));
                    if !self.eat(",") {
                        break;
                    }
                }
                self.need("]")?;
                steps.push(PathStep::Elements(wanted));
            } else if self.eat("?") {
                self.need("(")?;
                let cond = self.nested(Self::or)?;
                self.need(")")?;
                steps.push(PathStep::Filter(cond));
            } else {
                break;
            }
        }
        Ok(if steps.is_empty() { head } else { Expr::Steps(Box::new(head), steps) })
    }

    fn after_dot(&mut self) -> Result<PathStep, String> {
        let Some(token) = self.peek().cloned() else { return self.fail() };
        self.at += 1;
        Ok(match token {
            Token::Punct("*") => PathStep::AnyMember,
            Token::Punct("**") => {
                if !self.eat("{") {
                    return Ok(PathStep::Descend(0, u32::MAX));
                }
                let level = |p: &mut Self| -> Result<u32, String> {
                    if p.word("last") {
                        return Ok(u32::MAX);
                    }
                    match p.peek().cloned() {
                        Some(Token::Number(n)) => {
                            p.at += 1;
                            n.parse().map_err(|_| syntax(p.path, ""))
                        }
                        _ => p.fail(),
                    }
                };
                let from = level(self)?;
                let to = if self.word("to") { level(self)? } else { from };
                self.need("}")?;
                PathStep::Descend(from, to)
            }
            Token::Text(name) | Token::Var(name) => PathStep::Member(name),
            Token::Word(name) => {
                if !self.is("(") {
                    return Ok(PathStep::Member(name));
                }
                let method = match name.as_str() {
                    "type" => Method::Type,
                    "size" => Method::Size,
                    "double" => Method::Double,
                    "ceiling" => Method::Ceiling,
                    "floor" => Method::Floor,
                    "abs" => Method::Abs,
                    "keyvalue" => Method::KeyValue,
                    "bigint" => Method::BigInt,
                    "integer" => Method::Integer,
                    "number" => Method::Number,
                    "boolean" => Method::Boolean,
                    "string" => Method::Str,
                    "datetime" | "date" | "time" | "time_tz" | "timestamp" | "timestamp_tz" | "decimal" => {
                        return Err(format!("0A000: the jsonpath method .{name}() is not supported yet"));
                    }
                    _ => return self.fail(),
                };
                self.need("(")?;
                self.need(")")?;
                PathStep::Method(method)
            }
            _ => {
                self.at -= 1;
                return self.fail();
            }
        })
    }
}

/// `.5` and `1.`, which a path may write and JSON may not.
fn whole_number(n: &str) -> String {
    let mut n = if n.starts_with('.') { format!("0{n}") } else { n.to_string() };
    if n.ends_with('.') {
        n.pop();
    }
    let n = n.replace(".e", "e").replace(".E", "E");
    let digits = n.trim_start_matches('0');
    if digits.is_empty() || !digits.starts_with(|c: char| c.is_ascii_digit()) { format!("0{digits}") } else { digits.to_string() }
}

fn string(text: &str) -> Vec<u8> {
    let mut out = vec![TAG_STR];
    write_len_prefixed(&mut out, text.as_bytes());
    out
}

fn boolean(b: Option<bool>) -> Vec<u8> {
    vec![match b {
        None => TAG_NULL,
        Some(false) => TAG_FALSE,
        Some(true) => TAG_TRUE,
    }]
}

fn number(n: PgNum) -> Vec<u8> {
    super::encode_text(&n.to_text()).unwrap_or_else(|_| vec![TAG_NULL])
}

fn integer(n: i64) -> Vec<u8> {
    let mut out = vec![TAG_INT];
    out.extend_from_slice(&n.to_le_bytes());
    out
}

pub fn parse(path: &str) -> Result<JsonPath, String> {
    let tokens = lex(path)?;
    if tokens.is_empty() {
        return Err(format!("invalid input syntax for type jsonpath: \"{path}\""));
    }
    let mut p = Parser { path, tokens, at: 0, depth: 0 };
    let strict = p.word("strict");
    if !strict {
        p.word("lax");
    }
    let expr = p.top()?;
    Ok(JsonPath { strict, expr })
}

/// [`parse`], remembering the last path this thread read: a statement's is
/// the same for every row.
pub fn cached(path: &str) -> Result<Arc<JsonPath>, String> {
    thread_local! {
        static LAST: std::cell::RefCell<Option<(String, Arc<JsonPath>)>> = const { std::cell::RefCell::new(None) };
    }
    if let Some(found) = LAST.with(|l| l.borrow().as_ref().filter(|(text, _)| text == path).map(|(_, p)| p.clone())) {
        return Ok(found);
    }
    let parsed = Arc::new(parse(path)?);
    LAST.with(|l| *l.borrow_mut() = Some((path.to_string(), parsed.clone())));
    Ok(parsed)
}

// ---------------------------------------------------------------------------
// walking
// ---------------------------------------------------------------------------

struct Walk<'a> {
    root: &'a [u8],
    vars: Option<&'a [u8]>,
    strict: bool,
}

/// What a subscript's `last` counts from, and `@`.
#[derive(Clone, Copy)]
struct Here<'i> {
    current: &'i [u8],
    last: Option<i64>,
}

impl JsonPath {
    /// Every item the path gives over `doc`; `vars` is an object of the
    /// path's `$name`s.
    pub fn query(&self, doc: &[u8], vars: Option<&[u8]>) -> Result<Vec<Vec<u8>>, String> {
        let walk = Walk { root: doc, vars, strict: self.strict };
        walk.eval(&self.expr, Here { current: doc, last: None }).map(|items| items.into_iter().map(Cow::into_owned).collect())
    }

    /// `jsonb_path_exists`: `None` is `@?`'s NULL for a path that failed.
    pub fn exists(&self, doc: &[u8], vars: Option<&[u8]>, silent: bool) -> Result<Option<bool>, String> {
        match self.query(doc, vars) {
            Ok(items) => Ok(Some(!items.is_empty())),
            Err(_) if silent => Ok(None),
            Err(e) => Err(e),
        }
    }

    /// `jsonb_path_match`: the truth of a path that is a condition.
    pub fn matches(&self, doc: &[u8], vars: Option<&[u8]>, silent: bool) -> Result<Option<bool>, String> {
        let found = match self.query(doc, vars) {
            Ok(items) => items,
            Err(_) if silent => return Ok(None),
            Err(e) => return Err(e),
        };
        match found.as_slice() {
            [one] if one[..] == [TAG_TRUE] => Ok(Some(true)),
            [one] if one[..] == [TAG_FALSE] => Ok(Some(false)),
            [one] if one[..] == [TAG_NULL] => Ok(None),
            _ if silent => Ok(None),
            _ => Err("single boolean result is expected".to_string()),
        }
    }
}

// The walk asks after its statement with an unwind, not an error: a filter
// takes an error for "unknown" and goes on.
use crate::core::cancel::must_turn;

fn elements(doc: &[u8]) -> Result<Vec<&[u8]>, String> {
    let a = Composite::of(doc, ARR_ENTRY).ok_or(UNREADABLE)?;
    must_turn(a.count * 16);
    (0..a.count).map(|i| a.element(doc, i).ok_or(UNREADABLE.to_string())).collect()
}

/// An object's members in the order PostgreSQL keeps them.
fn members(doc: &[u8]) -> Result<Vec<(&[u8], &[u8])>, String> {
    let o = Composite::of(doc, OBJ_ENTRY).ok_or(UNREADABLE)?;
    must_turn(o.count * 32);
    let mut order = key_order(doc, &o);
    order.sort_unstable();
    order.iter().map(|rank| o.entry(doc, position(*rank)).ok_or(UNREADABLE.to_string())).collect()
}

fn is_array(doc: &[u8]) -> bool {
    doc.first() == Some(&TAG_ARR)
}

fn is_number(doc: &[u8]) -> bool {
    matches!(doc.first(), Some(&(TAG_INT | TAG_NUM)))
}

fn number_of(doc: &[u8]) -> Option<PgNum> {
    if !is_number(doc) {
        return None;
    }
    super::as_text(doc).and_then(|t| pg_numeric::parse_text(&t))
}

fn type_name(doc: &[u8]) -> &'static str {
    match doc.first() {
        Some(&TAG_NULL) => "null",
        Some(&(TAG_TRUE | TAG_FALSE)) => "boolean",
        Some(&(TAG_INT | TAG_NUM)) => "number",
        Some(&TAG_STR) => "string",
        Some(&TAG_ARR) => "array",
        _ => "object",
    }
}

/// Moves items that borrow from an owned one along as owned themselves.
fn extend_owned<'a>(out: &mut Vec<Item<'a>>, from: Item<'a>, step: impl for<'x> Fn(&'x [u8]) -> Result<Vec<Item<'x>>, String>) -> Result<(), String> {
    match from {
        Cow::Borrowed(b) => out.extend(step(b)?),
        Cow::Owned(o) => out.extend(step(&o)?.into_iter().map(|i| Cow::Owned(i.into_owned()))),
    }
    Ok(())
}

impl<'a> Walk<'a> {
    fn eval<'i>(&self, expr: &Expr, here: Here<'i>) -> Result<Vec<Item<'i>>, String>
    where
        'a: 'i,
    {
        crate::core::stack_limit::check()?;
        must_turn(64);
        Ok(match expr {
            Expr::Root => vec![Cow::Borrowed(self.root)],
            Expr::Current => vec![Cow::Borrowed(here.current)],
            Expr::Last => vec![Cow::Owned(integer(here.last.ok_or("LAST is allowed only in array subscripts")?))],
            Expr::Var(name) => {
                let found = self.vars.and_then(|v| super::get_key(v, name));
                vec![Cow::Borrowed(found.ok_or_else(|| format!("could not find jsonpath variable \"{name}\""))?)]
            }
            Expr::Value(v) => vec![Cow::Owned(v.clone())],
            Expr::Cond(c) => vec![Cow::Owned(boolean(self.test(c, here)?))],
            Expr::Sign(negative, inner) => {
                let mut out = Vec::new();
                for item in self.opened(inner, here)? {
                    let n = number_of(&item)
                        .ok_or_else(|| format!("operand of unary jsonpath operator {} is not a numeric value", if *negative { "-" } else { "+" }))?;
                    out.push(Cow::Owned(number(if *negative { PgNum::int(0).sub(n).ok_or("numeric field overflow")? } else { n })));
                }
                out
            }
            Expr::Arith(a, op, b) => {
                let (left, right) = (self.opened(a, here)?, self.opened(b, here)?);
                let shown = match op {
                    Op::Add => "+",
                    Op::Sub => "-",
                    Op::Mul => "*",
                    Op::Div => "/",
                    Op::Mod => "%",
                };
                let one = |items: &[Item<'_>], side: &str| match items {
                    [item] => number_of(item),
                    _ => None,
                }
                .ok_or_else(|| format!("{side} operand of jsonpath operator {shown} is not a single numeric value"));
                let (x, y) = (one(&left, "left")?, one(&right, "right")?);
                let answer = match op {
                    Op::Add => x.add(y),
                    Op::Sub => x.sub(y),
                    Op::Mul => x.mul(y),
                    Op::Div => x.div(y)?,
                    Op::Mod => x.rem(y)?,
                };
                vec![Cow::Owned(number(answer.ok_or("numeric field overflow")?))]
            }
            Expr::Steps(head, steps) => {
                let mut items = self.eval(head, here)?;
                for step in steps {
                    let mut next = Vec::new();
                    for item in items {
                        extend_owned(&mut next, item, |doc| self.step(step, doc))?;
                    }
                    items = next;
                }
                items
            }
        })
    }

    /// An operand: its items, an array among them opened in `lax` mode.
    fn opened<'i>(&self, expr: &Expr, here: Here<'i>) -> Result<Vec<Item<'i>>, String>
    where
        'a: 'i,
    {
        let items = self.eval(expr, here)?;
        if self.strict || !items.iter().any(|i| is_array(i)) {
            return Ok(items);
        }
        let mut out = Vec::new();
        for item in items {
            if is_array(&item) {
                extend_owned(&mut out, item, |doc| Ok(elements(doc)?.into_iter().map(Cow::Borrowed).collect()))?;
            } else {
                out.push(item);
            }
        }
        Ok(out)
    }

    fn step<'x>(&self, step: &PathStep, doc: &'x [u8]) -> Result<Vec<Item<'x>>, String> {
        // A member, a filter or a method over an array is one over each of
        // its elements, in `lax` mode.
        let opens = !self.strict
            && is_array(doc)
            && match step {
                PathStep::Member(_) | PathStep::AnyMember | PathStep::Filter(_) => true,
                PathStep::Method(m) => !matches!(m, Method::Type | Method::Size),
                _ => false,
            };
        if opens {
            let mut out = Vec::new();
            for element in elements(doc)? {
                // One level only: an array inside is not opened again.
                if is_array(element) && !matches!(step, PathStep::Filter(_)) {
                    if let PathStep::Method(_) = step {
                        out.extend(self.step_one(step, element)?);
                    }
                    continue;
                }
                out.extend(self.step_one(step, element)?);
            }
            return Ok(out);
        }
        self.step_one(step, doc)
    }

    fn step_one<'x>(&self, step: &PathStep, doc: &'x [u8]) -> Result<Vec<Item<'x>>, String> {
        must_turn(64);
        let is_object = doc.first() == Some(&TAG_OBJ);
        Ok(match step {
            PathStep::Member(name) => {
                if !is_object {
                    if self.strict {
                        return Err("jsonpath member accessor can only be applied to an object".to_string());
                    }
                    return Ok(Vec::new());
                }
                match super::get_key(doc, name) {
                    Some(v) => vec![Cow::Borrowed(v)],
                    None if self.strict => return Err(format!("JSON object does not contain key \"{name}\"")),
                    None => Vec::new(),
                }
            }
            PathStep::AnyMember => {
                if !is_object {
                    if self.strict {
                        return Err("jsonpath wildcard member accessor can only be applied to an object".to_string());
                    }
                    return Ok(Vec::new());
                }
                members(doc)?.into_iter().map(|(_, v)| Cow::Borrowed(v)).collect()
            }
            PathStep::Descend(from, to) => {
                let mut out = Vec::new();
                self.descend(doc, 0, *from, *to, &mut out)?;
                out
            }
            PathStep::AnyElement => {
                if is_array(doc) {
                    elements(doc)?.into_iter().map(Cow::Borrowed).collect()
                } else if self.strict {
                    return Err("jsonpath wildcard array accessor can only be applied to an array".to_string());
                } else {
                    vec![Cow::Borrowed(doc)]
                }
            }
            PathStep::Elements(wanted) => {
                let items = if is_array(doc) {
                    elements(doc)?
                } else if self.strict {
                    return Err("jsonpath array accessor can only be applied to an array".to_string());
                } else {
                    vec![doc]
                };
                let n = items.len() as i64;
                let here = Here { current: doc, last: Some(n - 1) };
                let index = |e: &Expr| -> Result<i64, String> {
                    let found = self.eval(e, here)?;
                    let one = match found.as_slice() {
                        [one] => number_of(one),
                        _ => None,
                    }
                    .and_then(|n| n.trunc_places(0))
                    .ok_or("jsonpath array subscript is not a single numeric value")?;
                    i32::try_from(one.m).map(i64::from).map_err(|_| "jsonpath array subscript is out of integer range".to_string())
                };
                let mut out = Vec::new();
                for (from, to) in wanted {
                    let from = index(from)?;
                    let to = match to {
                        Some(to) => index(to)?,
                        None => from,
                    };
                    if self.strict && (from < 0 || from > to || to >= n) {
                        return Err("jsonpath array subscript is out of bounds".to_string());
                    }
                    out.extend((from.max(0)..=to.min(n - 1)).map(|i| Cow::Borrowed(items[i as usize])));
                }
                out
            }
            PathStep::Filter(cond) => {
                // What fails inside a filter leaves its condition unknown.
                if self.test(cond, Here { current: doc, last: None })? == Some(true) { vec![Cow::Borrowed(doc)] } else { Vec::new() }
            }
            PathStep::Method(m) => self.method(*m, doc)?,
        })
    }

    fn descend<'x>(&self, doc: &'x [u8], level: u32, from: u32, to: u32, out: &mut Vec<Item<'x>>) -> Result<(), String> {
        crate::core::stack_limit::check()?;
        let below: Vec<&[u8]> = match doc.first() {
            Some(&TAG_ARR) => elements(doc)?,
            Some(&TAG_OBJ) => members(doc)?.into_iter().map(|(_, v)| v).collect(),
            _ => Vec::new(),
        };
        // `{last}`: the levels nothing is below.
        let wanted = if from == u32::MAX { below.is_empty() } else { level >= from && level <= to };
        if wanted {
            out.push(Cow::Borrowed(doc));
        }
        if level < to {
            for inner in below {
                self.descend(inner, level + 1, from, to, out)?;
            }
        }
        Ok(())
    }

    fn method<'x>(&self, method: Method, doc: &'x [u8]) -> Result<Vec<Item<'x>>, String> {
        let name = match method {
            Method::Type => "type",
            Method::Size => "size",
            Method::Double => "double",
            Method::Ceiling => "ceiling",
            Method::Floor => "floor",
            Method::Abs => "abs",
            Method::KeyValue => "keyvalue",
            Method::BigInt => "bigint",
            Method::Integer => "integer",
            Method::Number => "number",
            Method::Boolean => "boolean",
            Method::Str => "string",
        };
        let one = |v: Vec<u8>| Ok(vec![Cow::Owned(v)]);
        let read = |kind: &str| -> Result<(PgNum, String), String> {
            let text = match doc.first() {
                Some(&(TAG_INT | TAG_NUM | TAG_STR)) => super::as_text(doc).ok_or(UNREADABLE)?,
                _ => return Err(format!("jsonpath item method .{name}() can only be applied to a string or numeric value")),
            };
            let n = pg_numeric::parse_text(text.trim())
                .ok_or_else(|| format!("argument \"{text}\" of jsonpath item method .{name}() is invalid for type {kind}"))?;
            Ok((n, text))
        };
        match method {
            Method::Type => one(string(type_name(doc))),
            Method::Size => {
                if is_array(doc) {
                    one(integer(elements(doc)?.len() as i64))
                } else if self.strict {
                    Err("jsonpath item method .size() can only be applied to an array".to_string())
                } else {
                    one(integer(1))
                }
            }
            Method::Ceiling | Method::Floor | Method::Abs => {
                let n = number_of(doc).ok_or_else(|| format!("jsonpath item method .{name}() can only be applied to a numeric value"))?;
                let whole = n.trunc_places(0).ok_or("numeric field overflow")?;
                let part = n.cmp_value(whole);
                one(number(match method {
                    Method::Abs => n.abs(),
                    Method::Ceiling if part == Ordering::Greater => whole.add(PgNum::int(1)),
                    Method::Floor if part == Ordering::Less => whole.sub(PgNum::int(1)),
                    _ => Some(whole),
                }
                .ok_or("numeric field overflow")?))
            }
            Method::Double => {
                let (_, text) = read("double precision")?;
                let v: f64 = text.trim().parse().map_err(|_| "invalid double".to_string())?;
                if !v.is_finite() {
                    return Err(format!("argument \"{text}\" of jsonpath item method .double() is invalid for type double precision"));
                }
                one(number(pg_numeric::from_f64(v).ok_or("numeric field overflow")?))
            }
            Method::BigInt | Method::Integer => {
                let kind = if method == Method::BigInt { "bigint" } else { "integer" };
                let (n, text) = read(kind)?;
                let invalid = || format!("argument \"{text}\" of jsonpath item method .{name}() is invalid for type {kind}");
                if doc.first() == Some(&TAG_STR) && text.contains('.') {
                    return Err(invalid());
                }
                let whole = i64::try_from(n.round_to(0).ok_or_else(invalid)?.m).map_err(|_| invalid())?;
                if method == Method::Integer && i32::try_from(whole).is_err() {
                    return Err(invalid());
                }
                one(integer(whole))
            }
            Method::Number => one(number(read("numeric")?.0)),
            Method::Boolean => {
                let text = match doc.first() {
                    Some(&(TAG_TRUE | TAG_FALSE)) => return one(doc.to_vec()),
                    Some(&TAG_STR) => super::as_text(doc).ok_or(UNREADABLE)?,
                    Some(&TAG_INT) => return one(boolean(Some(doc[1..9] != [0; 8]))),
                    Some(&TAG_NUM) => String::new(),
                    _ => return Err("jsonpath item method .boolean() can only be applied to a boolean, string, or numeric value".to_string()),
                };
                let t = text.trim().to_ascii_lowercase();
                let reads = |words: &[&str], least: usize| t.len() >= least && words.iter().any(|w| w.starts_with(&t));
                let v = if reads(&["true", "yes"], 1) || t == "on" || t == "1" {
                    true
                } else if reads(&["false", "no"], 1) || t == "of" || t == "off" || t == "0" {
                    false
                } else {
                    return Err(format!("argument \"{text}\" of jsonpath item method .boolean() is invalid for type boolean"));
                };
                one(boolean(Some(v)))
            }
            Method::Str => match doc.first() {
                Some(&TAG_STR) => one(doc.to_vec()),
                Some(&(TAG_INT | TAG_NUM | TAG_TRUE | TAG_FALSE)) => one(string(&super::as_text(doc).ok_or(UNREADABLE)?)),
                _ => Err("jsonpath item method .string() can only be applied to a boolean, string, numeric, or datetime value".to_string()),
            },
            Method::KeyValue => {
                if doc.first() != Some(&TAG_OBJ) {
                    return Err("jsonpath item method .keyvalue() can only be applied to an object".to_string());
                }
                // The object's place in the document it came from.
                let id = (doc.as_ptr() as usize).wrapping_sub(self.root.as_ptr() as usize);
                let id = integer(if id < self.root.len() { id as i64 } else { 0 });
                Ok(members(doc)?
                    .into_iter()
                    .map(|(k, v)| {
                        let key = string(&String::from_utf8_lossy(k));
                        Cow::Owned(build_object(&[
                            (b"id", Cow::Borrowed(&id[..])),
                            (b"key", Cow::Owned(key)),
                            (b"value", Cow::Borrowed(v)),
                        ]))
                    })
                    .collect())
            }
        }
    }

    fn test(&self, cond: &Cond, here: Here<'_>) -> Result<Option<bool>, String> {
        Ok(match cond {
            Cond::And(a, b) => match self.test(a, here)? {
                Some(false) => Some(false),
                left => match (left, self.test(b, here)?) {
                    (_, Some(false)) => Some(false),
                    (Some(true), Some(true)) => Some(true),
                    _ => None,
                },
            },
            Cond::Or(a, b) => match self.test(a, here)? {
                Some(true) => Some(true),
                left => match (left, self.test(b, here)?) {
                    (_, Some(true)) => Some(true),
                    (Some(false), Some(false)) => Some(false),
                    _ => None,
                },
            },
            Cond::Not(inner) => self.test(inner, here)?.map(|b| !b),
            Cond::IsUnknown(inner) => Some(self.test(inner, here)?.is_none()),
            Cond::Exists(e) => self.eval(e, here).ok().map(|items| !items.is_empty()),
            Cond::Test(a, test, b) => {
                let (Ok(left), Ok(right)) = (self.opened(a, here), self.opened(b, here)) else { return Ok(None) };
                let pairs = left.iter().flat_map(|x| right.iter().map(move |y| (x, y)));
                self.any(pairs.map(|(x, y)| holds(x, *test, y)))
            }
            Cond::StartsWith(e, prefix) => {
                let (Ok(left), Ok(right)) = (self.opened(e, here), self.eval(prefix, here)) else { return Ok(None) };
                let [prefix] = right.as_slice() else { return Ok(None) };
                self.any(left.iter().map(|x| match (x.first(), prefix.first()) {
                    (Some(&TAG_STR), Some(&TAG_STR)) => {
                        Some(read_len_prefixed(x).ok()?.0.starts_with(read_len_prefixed(prefix).ok()?.0))
                    }
                    _ => None,
                }))
            }
            Cond::Like(e, pattern, flags) => {
                let Ok(left) = self.opened(e, here) else { return Ok(None) };
                // XQuery's flags as PostgreSQL's: `q` quotes the pattern,
                // and without `s` a dot does not match a newline.
                let pattern = if flags.contains('q') { format!("***={pattern}") } else { pattern.clone() };
                let mut pg = String::new();
                if flags.contains('i') {
                    pg.push('i');
                }
                pg.push(match (flags.contains('s'), flags.contains('m')) {
                    (true, true) => 'w',
                    (true, false) => 's',
                    (false, true) => 'n',
                    (false, false) => 'p',
                });
                let re = crate::core::rql::pg_regex::compile_cached(&pattern, &pg).map_err(|e| e.message())?;
                let mut answers = Vec::new();
                for x in &left {
                    answers.push(if x.first() == Some(&TAG_STR) {
                        let text = super::as_text(x).ok_or(UNREADABLE)?;
                        Some(re.matches(&text).ok_or("like_regex over non-ASCII text with this pattern is not supported yet")?)
                    } else {
                        None
                    });
                }
                self.any(answers.into_iter())
            }
        })
    }

    /// Whether any pair answers true: in `lax` mode the first true settles
    /// it, in `strict` one that cannot be compared makes it unknown.
    fn any(&self, answers: impl Iterator<Item = Option<bool>>) -> Option<bool> {
        let (mut found, mut unknown) = (false, false);
        for answer in answers {
            match answer {
                Some(true) if !self.strict => return Some(true),
                Some(true) => found = true,
                None if self.strict => return None,
                None => unknown = true,
                Some(false) => {}
            }
        }
        if found {
            Some(true)
        } else if unknown {
            None
        } else {
            Some(false)
        }
    }
}

/// `x test y` over two items; unknown for kinds that have no order.
fn holds(x: &[u8], test: Test, y: &[u8]) -> Option<bool> {
    must_turn(64 + x.len().min(y.len()));
    let (tx, ty) = (*x.first()?, *y.first()?);
    let order = if is_number(x) && is_number(y) {
        compare_numbers(x, y)
    } else if tx == TAG_STR && ty == TAG_STR {
        read_len_prefixed(x).ok()?.0.cmp(read_len_prefixed(y).ok()?.0)
    } else if matches!(tx, TAG_TRUE | TAG_FALSE) && matches!(ty, TAG_TRUE | TAG_FALSE) {
        tx.cmp(&ty)
    } else if tx == TAG_NULL && ty == TAG_NULL {
        Ordering::Equal
    } else if tx == TAG_NULL || ty == TAG_NULL {
        // `null` is comparable with anything, and equal only to itself.
        return Some(test == Test::Ne);
    } else {
        return None;
    };
    Some(match test {
        Test::Eq => order.is_eq(),
        Test::Ne => order.is_ne(),
        Test::Lt => order.is_lt(),
        Test::Le => order.is_le(),
        Test::Gt => order.is_gt(),
        Test::Ge => order.is_ge(),
    })
}

/// `items` as one array.
pub fn array_of(items: &[Vec<u8>]) -> Vec<u8> {
    build_array(&items.iter().map(|i| Cow::Borrowed(&i[..])).collect::<Vec<_>>())
}

/// `doc` without the member `key` (`-` with a text), or without the elements
/// of an array that are that string.
pub fn without_keys(doc: &[u8], keys: &[String]) -> Result<Vec<u8>, String> {
    match doc.first() {
        Some(&TAG_OBJ) => {
            let o = Composite::of(doc, OBJ_ENTRY).ok_or(UNREADABLE)?;
            let mut kept = Vec::with_capacity(o.count);
            for i in 0..o.count {
                let (k, v) = o.entry(doc, i).ok_or(UNREADABLE)?;
                must_turn(16 + keys.len() * 4);
                if !keys.iter().any(|key| key.as_bytes() == k) {
                    kept.push((k, Cow::Borrowed(v)));
                }
            }
            Ok(build_object(&kept))
        }
        Some(&TAG_ARR) => {
            let is_one = |e: &[u8]| {
                must_turn(16 + keys.len() * 4);
                e.first() == Some(&TAG_STR) && read_len_prefixed(e).is_ok_and(|(t, _)| keys.iter().any(|k| k.as_bytes() == t))
            };
            Ok(build_array(&elements(doc)?.into_iter().filter(|e| !is_one(e)).map(Cow::Borrowed).collect::<Vec<_>>()))
        }
        _ => Err("cannot delete from scalar".to_string()),
    }
}

/// `doc` without element `at` (`-` with an integer).
pub fn without_element(doc: &[u8], at: i64) -> Result<Vec<u8>, String> {
    match doc.first() {
        Some(&TAG_ARR) => {
            let items = elements(doc)?;
            let at = if at < 0 { at + items.len() as i64 } else { at };
            Ok(build_array(
                &items.into_iter().enumerate().filter(|(i, _)| *i as i64 != at).map(|(_, e)| Cow::Borrowed(e)).collect::<Vec<_>>(),
            ))
        }
        Some(&TAG_OBJ) => Err("cannot delete from object using integer index".to_string()),
        _ => Err("cannot delete from scalar".to_string()),
    }
}

/// `doc` without what `path` names (`#-`).
pub fn without_path(doc: &[u8], path: &[String]) -> Result<Vec<u8>, String> {
    if !matches!(doc.first(), Some(&(TAG_OBJ | TAG_ARR))) {
        return Err("cannot delete path in scalar".to_string());
    }
    let Some((step, rest)) = path.split_first() else { return Ok(doc.to_vec()) };
    without_at(doc, step, rest, 1)
}

fn without_at(doc: &[u8], step: &str, rest: &[String], depth: usize) -> Result<Vec<u8>, String> {
    let inner = |member: &[u8]| -> Result<Option<Vec<u8>>, String> {
        Ok(match rest.split_first() {
            None => None,
            Some((next, after)) => Some(without_at(member, next, after, depth + 1)?),
        })
    };
    match doc.first() {
        Some(&TAG_OBJ) => {
            let o = Composite::of(doc, OBJ_ENTRY).ok_or(UNREADABLE)?;
            let mut kept = Vec::with_capacity(o.count);
            for i in 0..o.count {
                let (k, v) = o.entry(doc, i).ok_or(UNREADABLE)?;
                if k != step.as_bytes() {
                    kept.push((k, Cow::Borrowed(v)));
                } else if let Some(changed) = inner(v)? {
                    kept.push((k, Cow::Owned(changed)));
                }
            }
            Ok(build_object(&kept))
        }
        Some(&TAG_ARR) => {
            let items = elements(doc)?;
            let at: i64 =
                step.trim().parse().map_err(|_| format!("path element at position {depth} is not an integer: \"{step}\""))?;
            let at = if at < 0 { at + items.len() as i64 } else { at };
            let mut kept = Vec::with_capacity(items.len());
            for (i, e) in items.into_iter().enumerate() {
                if i as i64 != at {
                    kept.push(Cow::Borrowed(e));
                } else if let Some(changed) = inner(e)? {
                    kept.push(Cow::Owned(changed));
                }
            }
            Ok(build_array(&kept))
        }
        _ => Ok(doc.to_vec()),
    }
}

/// Whether `doc` is a scalar (`JSON_VALUE` gives nothing else).
pub fn is_scalar(doc: &[u8]) -> bool {
    !matches!(doc.first(), Some(&(TAG_OBJ | TAG_ARR)))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Answers are PostgreSQL 18.7's, as `jsonb_path_query_array` prints them.
    #[test]
    fn paths_answer_as_postgresqls() {
        let doc = r#"{"a": [1, 2, 3, {"b": "x"}, [4, 5]], "o": {"k": 1.50, "n": null, "long": true}, "s": "abc", "t": "12"}"#;
        let mut wrong = Vec::new();
        for line in CASES.lines().filter(|l| !l.trim().is_empty()) {
            let (path, want) = line.split_once(" => ").expect("a case");
            let got = match parse(path.trim()).and_then(|p| p.query(&crate::core::jsonb::encode_text(doc).expect("doc"), None)) {
                Ok(items) => {
                    let mut out = Vec::new();
                    crate::core::jsonb::render_text_into(&array_of(&items), &mut out).expect("shown");
                    String::from_utf8(out).expect("text")
                }
                Err(e) => format!("ERROR: {e}"),
            };
            // psql prints two spaces after the word.
            let want = want.trim().replace("ERROR:  ", "ERROR: ");
            if got != want {
                wrong.push(format!("{path}\n   {got}\n   {want}"));
            }
        }
        assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    }

    const CASES: &str = include_str!("jsonpath_pg18.txt");
}
