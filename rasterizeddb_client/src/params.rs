//! `$n` placeholders, rendered into literals the server's lexer reads back as
//! exactly the value given, and the one-statement rule every text sent obeys.

use std::fmt;
use std::fmt::Write as _;
use std::marker::PhantomData;

use crate::to_sql::ToSql;
use crate::types::{Date, Interval, Time, Timestamp, Uuid};
use crate::{Error, Result};

/// One value for a `$n` placeholder.
///
/// Borrowed and `Copy`: building one never allocates. [`ToSql`] turns a Rust
/// value into one, and [`params!`](crate::params) does that for a whole list.
#[derive(Clone, Copy)]
#[non_exhaustive]
pub enum Param<'a> {
    /// SQL `NULL`.
    Null,
    /// `true` or `false`.
    Bool(bool),
    /// A `SMALLINT`.
    I16(i16),
    /// An `INTEGER`.
    I32(i32),
    /// A `BIGINT`. Written `5::bigint` in arithmetic, beside a bit operator and
    /// in a select list, where a bare small number is an `integer`:
    /// `$1 * 100000` overflows and `$1 << 40` is 256. Not in a `SUM`, which
    /// over a `bigint` is a `NUMERIC`.
    I64(i64),
    /// Rendered as a single-quoted literal. Must not contain a NUL, which no
    /// text value can hold.
    Text(&'a str),
    /// Rendered as a `'\x…'` hex literal, which the server decodes as
    /// PostgreSQL's `byteain` does.
    Bytes(&'a [u8]),
    /// For a `UBIGINT` column, or a `BIGINT` one when it fits.
    U64(u64),
    /// For a `HUGEINT` column, or a `NUMERIC` one.
    I128(i128),
    /// Written in the shortest form that reads back as the same `f32`, cast
    /// to `real` (`0.1::real`) so it equals a `real` column holding it;
    /// infinities and NaN as `'Infinity'`, `'-Infinity'`, `'NaN'`.
    F32(f32),
    /// As [`Param::F32`], for `f64`.
    F64(f64),
    /// An exact decimal, as text (`-12.50`, `1e-9`, `NaN`). Checked to be a
    /// number before it is written: it is not quoted. A whole one is an
    /// integer as it stands, so [`render`] writes `5::numeric` where no column
    /// says its type (`$1 / 2`, `coalesce($1, 0)`, `SELECT $1`). The places of
    /// `round` and `trunc`, and a number of days beside a date written out
    /// (`'2026-01-01'::date + $1`), stay plain. A `date` column takes no
    /// decimal: `day + $1` needs an integer.
    Numeric(&'a str),
    /// A UUID, as its canonical text.
    Uuid(Uuid),
    /// Written in UTC with an explicit `+00`, so a `timestamptz` column reads
    /// the same instant whatever the server's zone, and a `timestamp` column
    /// the same wall-clock time (PostgreSQL drops the zone there).
    Timestamp(Timestamp),
    /// A calendar date, `'YYYY-MM-DD'`.
    Date(Date),
    /// A time of day, `'HH:MM:SS[.ffffff]'`.
    Time(Time),
    /// An interval, in its three parts.
    Interval(Interval),
    /// A JSON document's text, for a `json` or `jsonb` column.
    Json(&'a str),
    /// An array literal (`'{1,2,NULL}'`) for an array column, or for
    /// `= ANY($1)`: `Param::Array(ArrayRef::new(&[1i64, 2]))`, or any
    /// `Vec<T>` or `&[T]` through [`ToSql`].
    Array(ArrayRef<'a>),
    /// A `vector` (pgvector's type), written `'[1.0,2.5]'::vector`. At least
    /// one element, none of them NaN or infinite, at most
    /// [`Vector::MAX_DIMS`](crate::Vector::MAX_DIMS).
    Vector(&'a [f32]),
}

/// A borrowed slice of [`ToSql`] values, whatever their type, for
/// [`Param::Array`]. `Copy`, `Send` and `Sync`, like the rest of [`Param`].
#[derive(Clone, Copy)]
pub struct ArrayRef<'a> {
    data: *const (),
    len: usize,
    element: unsafe fn(*const (), usize) -> Param<'a>,
    _slice: PhantomData<&'a ()>,
}

// SAFETY: an `ArrayRef` is only made from a `&'a [T]` with `T: ToSql`, and
// `ToSql: Sync`, so the slice is `Send` and `Sync`, and the pointer is only
// ever read through it.
unsafe impl Send for ArrayRef<'_> {}
unsafe impl Sync for ArrayRef<'_> {}

impl<'a> ArrayRef<'a> {
    /// A view of `slice`.
    pub fn new<T: ToSql + 'a>(slice: &'a [T]) -> Self {
        /// # Safety
        /// `data` is the start of a live `[T]` and `i` is within it.
        unsafe fn element<'a, T: ToSql + 'a>(data: *const (), i: usize) -> Param<'a> {
            // SAFETY: as the function's contract says; the reference lives
            // for 'a because the slice it points into does.
            let value: &'a T = unsafe { &*data.cast::<T>().add(i) };
            value.to_param()
        }
        ArrayRef {
            data: slice.as_ptr().cast(),
            len: slice.len(),
            element: element::<T>,
            _slice: PhantomData,
        }
    }

    /// How many elements.
    pub fn len(&self) -> usize {
        self.len
    }

    /// Whether there are none.
    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    /// Element `i`. Panics past the end, as indexing a slice does.
    pub fn get(&self, i: usize) -> Param<'a> {
        assert!(i < self.len, "index {i} past an array of {}", self.len);
        // SAFETY: `data`/`len` came from a `&'a [T]` in `new`, with the
        // matching `element::<T>`; `i` was checked against `len`.
        unsafe { (self.element)(self.data, i) }
    }
}

impl fmt::Debug for Param<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Param::Null => f.write_str("Null"),
            Param::Bool(v) => f.debug_tuple("Bool").field(v).finish(),
            Param::I16(v) => f.debug_tuple("I16").field(v).finish(),
            Param::I32(v) => f.debug_tuple("I32").field(v).finish(),
            Param::I64(v) => f.debug_tuple("I64").field(v).finish(),
            Param::Text(v) => f.debug_tuple("Text").field(v).finish(),
            Param::Bytes(v) => f.debug_tuple("Bytes").field(v).finish(),
            Param::U64(v) => f.debug_tuple("U64").field(v).finish(),
            Param::I128(v) => f.debug_tuple("I128").field(v).finish(),
            Param::F32(v) => f.debug_tuple("F32").field(v).finish(),
            Param::F64(v) => f.debug_tuple("F64").field(v).finish(),
            Param::Numeric(v) => f.debug_tuple("Numeric").field(v).finish(),
            Param::Uuid(v) => f.debug_tuple("Uuid").field(v).finish(),
            Param::Timestamp(v) => f.debug_tuple("Timestamp").field(v).finish(),
            Param::Date(v) => f.debug_tuple("Date").field(v).finish(),
            Param::Time(v) => f.debug_tuple("Time").field(v).finish(),
            Param::Interval(v) => f.debug_tuple("Interval").field(v).finish(),
            Param::Json(v) => f.debug_tuple("Json").field(v).finish(),
            Param::Vector(v) => f.debug_tuple("Vector").field(v).finish(),
            Param::Array(a) => {
                let mut list = f.debug_list();
                for i in 0..a.len() {
                    list.entry(&a.get(i));
                }
                list.finish()
            }
        }
    }
}

/// Values compare as what they render to, so `I32(1) != I64(1)` (different
/// variants) and arrays compare element by element.
impl PartialEq for Param<'_> {
    fn eq(&self, other: &Self) -> bool {
        use Param::*;
        match (self, other) {
            (Null, Null) => true,
            (Bool(a), Bool(b)) => a == b,
            (I16(a), I16(b)) => a == b,
            (I32(a), I32(b)) => a == b,
            (I64(a), I64(b)) => a == b,
            (Text(a), Text(b)) => a == b,
            (Bytes(a), Bytes(b)) => a == b,
            (U64(a), U64(b)) => a == b,
            (I128(a), I128(b)) => a == b,
            (F32(a), F32(b)) => a.to_bits() == b.to_bits(),
            (F64(a), F64(b)) => a.to_bits() == b.to_bits(),
            (Numeric(a), Numeric(b)) => a == b,
            (Uuid(a), Uuid(b)) => a == b,
            (Timestamp(a), Timestamp(b)) => a == b,
            (Date(a), Date(b)) => a == b,
            (Time(a), Time(b)) => a == b,
            (Interval(a), Interval(b)) => a == b,
            (Json(a), Json(b)) => a == b,
            (Array(a), Array(b)) => {
                a.len() == b.len() && (0..a.len()).all(|i| a.get(i) == b.get(i))
            }
            _ => false,
        }
    }
}

impl<'a> From<&'a str> for Param<'a> {
    fn from(s: &'a str) -> Self {
        Param::Text(s)
    }
}

impl<'a> From<&'a [u8]> for Param<'a> {
    fn from(b: &'a [u8]) -> Self {
        Param::Bytes(b)
    }
}

macro_rules! param_from {
    ($($t:ty => $variant:ident),* $(,)?) => {$(
        impl From<$t> for Param<'_> {
            fn from(v: $t) -> Self {
                Param::$variant(v)
            }
        }
    )*};
}
param_from!(
    i64 => I64, i32 => I32, i16 => I16, bool => Bool, u64 => U64, i128 => I128, f32 => F32, f64 => F64,
    Uuid => Uuid, Timestamp => Timestamp, Date => Date, Time => Time, Interval => Interval,
);

impl<'a, T: Into<Param<'a>>> From<Option<T>> for Param<'a> {
    fn from(v: Option<T>) -> Self {
        v.map_or(Param::Null, Into::into)
    }
}

// ------------------------------------------------------------------ literals

/// `s` as a single-quoted string literal: `'` doubled, everything else as it
/// is. A backslash is an ordinary byte in such a literal (only `E'…'` reads
/// escapes), so nothing else needs escaping.
///
/// Refuses a NUL: a text value cannot hold one, and the server would store
/// something other than what was given.
pub fn quote_text(s: &str) -> Result<String> {
    let mut out = String::with_capacity(s.len() + 2);
    push_text(&mut out, s)?;
    Ok(out)
}

/// `bytes` as a `bytea` hex literal, `'\x…'` with lower-case digits.
pub fn quote_bytes(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len() * 2 + 4);
    push_bytes(&mut out, bytes);
    out
}

/// `name` as an identifier: bare when it is a plain lower-case name that is
/// not a keyword (`users`, `created_at`), otherwise double-quoted with `"`
/// doubled (`"Order"`, `"user"`). Refuses an empty name or one holding a NUL.
pub fn quote_ident(name: &str) -> Result<String> {
    let mut out = String::with_capacity(name.len() + 2);
    push_ident(&mut out, name)?;
    Ok(out)
}

/// Appends `name` as an identifier (see [`quote_ident`]).
pub fn push_ident(out: &mut String, name: &str) -> Result<()> {
    if name.is_empty() || name.contains('\0') {
        return Err(Error::Param(format!("{name:?} is not a usable identifier")));
    }
    let plain = name
        .bytes()
        .enumerate()
        .all(|(i, b)| b == b'_' || b.is_ascii_lowercase() || (i > 0 && b.is_ascii_digit()));
    if plain && !is_keyword(name) {
        out.push_str(name);
        return Ok(());
    }
    out.push('"');
    for c in name.chars() {
        if c == '"' {
            out.push('"');
        }
        out.push(c);
    }
    out.push('"');
    Ok(())
}

/// Words that cannot stand bare as a column or table name: PostgreSQL's
/// reserved keywords, plus the few this engine's parsers read as keywords.
fn is_keyword(name: &str) -> bool {
    const KEYWORDS: &[&str] = &[
        "all",
        "analyse",
        "analyze",
        "and",
        "any",
        "array",
        "as",
        "asc",
        "asymmetric",
        "between",
        "both",
        "by",
        "case",
        "cast",
        "check",
        "collate",
        "column",
        "constraint",
        "create",
        "current_date",
        "current_role",
        "current_time",
        "current_timestamp",
        "current_user",
        "default",
        "deferrable",
        "delete",
        "desc",
        "distinct",
        "do",
        "else",
        "end",
        "except",
        "exists",
        "false",
        "fetch",
        "filter",
        "for",
        "foreign",
        "from",
        "grant",
        "group",
        "having",
        "ilike",
        "in",
        "index",
        "initially",
        "inner",
        "insert",
        "intersect",
        "into",
        "is",
        "join",
        "key",
        "lateral",
        "leading",
        "left",
        "like",
        "limit",
        "localtime",
        "localtimestamp",
        "not",
        "null",
        "offset",
        "on",
        "only",
        "or",
        "order",
        "outer",
        "partition",
        "placing",
        "primary",
        "references",
        "returning",
        "right",
        "select",
        "session_user",
        "set",
        "some",
        "symmetric",
        "table",
        "then",
        "to",
        "trailing",
        "true",
        "union",
        "unique",
        "update",
        "user",
        "using",
        "values",
        "variadic",
        "when",
        "where",
        "window",
        "with",
    ];
    KEYWORDS.binary_search(&name).is_ok()
}

pub(crate) fn push_text(out: &mut String, s: &str) -> Result<()> {
    if s.contains('\0') {
        return Err(Error::Param(
            "a text value cannot contain a NUL character".to_string(),
        ));
    }
    out.reserve(s.len() + 2);
    out.push('\'');
    let mut start = 0;
    for (at, _) in s.match_indices('\'') {
        out.push_str(&s[start..=at]);
        out.push('\'');
        start = at + 1;
    }
    out.push_str(&s[start..]);
    out.push('\'');
    Ok(())
}

fn push_hex(out: &mut String, bytes: &[u8]) {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    out.reserve(bytes.len() * 2);
    for b in bytes {
        out.push(HEX[(b >> 4) as usize] as char);
        out.push(HEX[(b & 0x0f) as usize] as char);
    }
}

fn push_bytes(out: &mut String, bytes: &[u8]) {
    out.reserve(bytes.len() * 2 + 4);
    out.push_str("'\\x");
    push_hex(out, bytes);
    out.push('\'');
}

/// A number, parenthesised when negative. Spliced after a `-` (`x-$1`), a bare
/// `-3` would make `x--3`, and `--` starts a comment that swallows the rest of
/// the line, the `WHERE` clause included.
fn push_int(out: &mut String, v: i64) {
    if v < 0 {
        let _ = write!(out, "({v})");
    } else {
        let _ = write!(out, "{v}");
    }
}

/// The shortest text that reads back as the same float (`Debug` is that for
/// Rust's floats: `0.1`, `1e-7`, `100.0`), parenthesised when negative.
/// Infinities and NaN have no numeric literal and go as the strings
/// PostgreSQL's float input reads.
fn push_float(out: &mut String, text: String, negative: bool, finite: bool, nan: bool) {
    if nan {
        out.push_str("'NaN'");
    } else if !finite {
        out.push_str(if negative {
            "'-Infinity'"
        } else {
            "'Infinity'"
        });
    } else if negative {
        let _ = write!(out, "({text})");
    } else {
        out.push_str(&text);
    }
}

fn check_year(year: i64, what: &str) -> Result<()> {
    if (1..=9999).contains(&year) {
        Ok(())
    } else {
        Err(Error::Param(format!(
            "a {what} in year {year} has no literal here: years 1 to 9999 are written"
        )))
    }
}

/// Appends `param`'s literal (see [`render`]).
pub fn push_param(out: &mut String, param: &Param<'_>) -> Result<()> {
    match *param {
        Param::Null => out.push_str("NULL"),
        Param::Bool(true) => out.push_str("true"),
        Param::Bool(false) => out.push_str("false"),
        Param::I16(v) => push_int(out, v.into()),
        Param::I32(v) => push_int(out, v.into()),
        Param::I64(v) => push_int(out, v),
        Param::U64(v) => {
            let _ = write!(out, "{v}");
        }
        Param::I128(v) => {
            if v < 0 {
                let _ = write!(out, "({v})");
            } else {
                let _ = write!(out, "{v}");
            }
        }
        // Typed: a bare `0.1` is a numeric literal, which a `real` column's
        // 0.1f32 (widened, 0.10000000149…) never equals, as in PostgreSQL.
        Param::F32(v) => {
            push_float(
                out,
                format!("{v:?}"),
                v.is_sign_negative(),
                v.is_finite(),
                v.is_nan(),
            );
            out.push_str("::real");
        }
        Param::F64(v) => push_float(
            out,
            format!("{v:?}"),
            v.is_sign_negative(),
            v.is_finite(),
            v.is_nan(),
        ),
        Param::Numeric(n) => {
            if !crate::types::is_decimal(n) {
                return Err(Error::Param(format!("{n:?} is not a number")));
            }
            if n.eq_ignore_ascii_case("nan") {
                out.push_str("'NaN'");
            } else if n.starts_with('-') {
                let _ = write!(out, "({n})");
            } else {
                out.push_str(n.strip_prefix('+').unwrap_or(n));
            }
        }
        Param::Text(s) | Param::Json(s) => push_text(out, s)?,
        Param::Bytes(b) => push_bytes(out, b),
        Param::Uuid(u) => {
            let _ = write!(out, "'{u}'");
        }
        Param::Timestamp(t) => {
            check_year(t.date().ymd().0, "timestamp")?;
            let _ = write!(out, "'{t}+00'");
        }
        Param::Date(d) => {
            check_year(d.ymd().0, "date")?;
            let _ = write!(out, "'{d}'");
        }
        Param::Time(t) => {
            let _ = write!(out, "'{t}'");
        }
        Param::Interval(iv) => {
            let _ = write!(out, "'{iv}'");
        }
        Param::Array(a) => {
            let mut literal = String::with_capacity(2 + a.len() * 4);
            push_array_body(&mut literal, &a)?;
            push_text(out, &literal)?;
        }
        Param::Vector(v) => {
            out.push('\'');
            push_vector_text(out, v)?;
            out.push_str("'::vector");
        }
    }
    Ok(())
}

/// A vector as pgvector's text, `[1.0,2.5]`: each element in the shortest
/// form that reads back as the same `f32`. Refuses what the server would.
pub(crate) fn push_vector_text(out: &mut String, v: &[f32]) -> Result<()> {
    if v.is_empty() {
        return Err(Error::Param("a vector needs at least one element".into()));
    }
    if v.len() > crate::types::Vector::MAX_DIMS {
        return Err(Error::Param(format!(
            "a vector has at most {} elements, not {}",
            crate::types::Vector::MAX_DIMS,
            v.len()
        )));
    }
    out.reserve(v.len() * 8 + 2);
    out.push('[');
    for (i, x) in v.iter().enumerate() {
        if !x.is_finite() {
            return Err(Error::Param(format!(
                "element {i} of a vector is {x}: a vector holds finite numbers only"
            )));
        }
        if i > 0 {
            out.push(',');
        }
        let _ = write!(out, "{x:?}");
    }
    out.push(']');
    Ok(())
}

/// The inside of an array literal, `{e1,e2,…}`: numbers bare, `NULL` for a
/// null, anything else double-quoted with `\` and `"` backslash-escaped, a
/// nested array as its own braces. The caller quotes the whole as text.
pub(crate) fn push_array_body(out: &mut String, array: &ArrayRef<'_>) -> Result<()> {
    out.push('{');
    for i in 0..array.len() {
        if i > 0 {
            out.push(',');
        }
        let element = array.get(i);
        match element {
            Param::Null => out.push_str("NULL"),
            Param::Bool(b) => out.push_str(if b { "t" } else { "f" }),
            Param::I16(v) => {
                let _ = write!(out, "{v}");
            }
            Param::I32(v) => {
                let _ = write!(out, "{v}");
            }
            Param::I64(v) => {
                let _ = write!(out, "{v}");
            }
            Param::U64(v) => {
                let _ = write!(out, "{v}");
            }
            Param::I128(v) => {
                let _ = write!(out, "{v}");
            }
            Param::F32(v) => push_array_float(out, v.into(), format!("{v:?}")),
            Param::F64(v) => push_array_float(out, v, format!("{v:?}")),
            Param::Numeric(n) => {
                if !crate::types::is_decimal(n) {
                    return Err(Error::Param(format!("{n:?} is not a number")));
                }
                out.push_str(n);
            }
            Param::Array(inner) => push_array_body(out, &inner)?,
            other => {
                let mut text = String::new();
                match other {
                    Param::Text(s) | Param::Json(s) => text.push_str(s),
                    Param::Bytes(b) => {
                        text.push_str("\\x");
                        push_hex(&mut text, b);
                    }
                    Param::Uuid(u) => text = u.to_string(),
                    Param::Timestamp(t) => {
                        check_year(t.date().ymd().0, "timestamp")?;
                        text = format!("{t}+00");
                    }
                    Param::Date(d) => {
                        check_year(d.ymd().0, "date")?;
                        text = d.to_string();
                    }
                    Param::Time(t) => text = t.to_string(),
                    Param::Interval(iv) => text = iv.to_string(),
                    Param::Vector(v) => push_vector_text(&mut text, v)?,
                    _ => unreachable!("every other variant is handled above"),
                }
                out.push('"');
                for c in text.chars() {
                    if c == '"' || c == '\\' {
                        out.push('\\');
                    }
                    out.push(c);
                }
                out.push('"');
            }
        }
    }
    out.push('}');
    Ok(())
}

fn push_array_float(out: &mut String, v: f64, text: String) {
    if v.is_nan() {
        out.push_str("NaN");
    } else if v.is_infinite() {
        out.push_str(if v < 0.0 { "-Infinity" } else { "Infinity" });
    } else {
        out.push_str(&text);
    }
}

// ------------------------------------------------------------------ scanning

fn is_ident_byte(b: u8) -> bool {
    b.is_ascii_alphanumeric() || b == b'_' || b == b'$' || b >= 0x80
}

/// What the scanner stops at: a placeholder, or a `;` outside any quote or
/// comment.
enum Event<'s> {
    Placeholder {
        start: usize,
        end: usize,
        digits: &'s str,
    },
    Semicolon(usize),
}

/// Walks `sql` as the server's lexer would split it, skipping strings
/// (`E'…'` with its backslash escapes included), quoted identifiers,
/// dollar-quoted strings and comments.
struct Scanner<'s> {
    sql: &'s str,
    at: usize,
}

impl<'s> Iterator for Scanner<'s> {
    type Item = Event<'s>;

    fn next(&mut self) -> Option<Event<'s>> {
        let bytes = self.sql.as_bytes();
        while self.at < bytes.len() {
            let i = self.at;
            match bytes[i] {
                b'\'' => self.at = skip_quoted(bytes, i, b'\'', escape_string_at(bytes, i)),
                b'"' => self.at = skip_quoted(bytes, i, b'"', false),
                b'-' if bytes.get(i + 1) == Some(&b'-') => self.at = skip_line_comment(bytes, i),
                b'/' if bytes.get(i + 1) == Some(&b'*') => self.at = skip_block_comment(bytes, i),
                b';' => {
                    self.at = i + 1;
                    return Some(Event::Semicolon(i));
                }
                b'$' if i == 0 || !is_ident_byte(bytes[i - 1]) => {
                    let digits = bytes[i + 1..]
                        .iter()
                        .take_while(|b| b.is_ascii_digit())
                        .count();
                    if digits > 0 {
                        self.at = i + 1 + digits;
                        return Some(Event::Placeholder {
                            start: i,
                            end: i + 1 + digits,
                            digits: &self.sql[i + 1..i + 1 + digits],
                        });
                    }
                    self.at = dollar_quote_end(bytes, i).unwrap_or(i + 1);
                }
                _ => self.at = i + 1,
            }
        }
        None
    }
}

fn scan(sql: &str) -> Scanner<'_> {
    Scanner { sql, at: 0 }
}

/// Whether only whitespace, comments and further semicolons follow `from`.
fn only_trivia_after(bytes: &[u8], from: usize) -> bool {
    let mut i = from;
    while i < bytes.len() {
        match bytes[i] {
            b if b.is_ascii_whitespace() || b == b';' => i += 1,
            b'-' if bytes.get(i + 1) == Some(&b'-') => i = skip_line_comment(bytes, i),
            b'/' if bytes.get(i + 1) == Some(&b'*') => i = skip_block_comment(bytes, i),
            _ => return false,
        }
    }
    true
}

fn second_statement(at: usize) -> Error {
    Error::Unsupported(format!(
        "the text holds more than one statement (a second one starts after the ';' at byte \
         {at}). The native protocol runs only the first of an INSERT batch and silently drops \
         the rest, so this client sends one statement at a time; for many rows use one \
         multi-row INSERT"
    ))
}

/// The first word of the statement, as written, past leading whitespace and
/// comments.
fn first_word(sql: &str) -> &str {
    let bytes = sql.as_bytes();
    let mut i = 0;
    loop {
        match bytes.get(i) {
            Some(b) if b.is_ascii_whitespace() || *b == b'(' => i += 1,
            Some(b'-') if bytes.get(i + 1) == Some(&b'-') => i = skip_line_comment(bytes, i),
            Some(b'/') if bytes.get(i + 1) == Some(&b'*') => i = skip_block_comment(bytes, i),
            _ => break,
        }
    }
    // As written; compared without regard to case, and uppercased only for
    // an error's message. Every statement passes through here, and the
    // copy it made each time was most of its cost.
    let rest = &sql[i..];
    let len = rest.bytes().take_while(|b| b.is_ascii_alphabetic()).count();
    &rest[..len]
}

/// Refuses what is not sent as a statement, before it is sent: a second
/// statement (the native protocol runs one per request), and transaction
/// control, which [`Client::begin`](crate::Client::begin) and
/// [`Transaction`](crate::Transaction) send themselves, on a connection of
/// the transaction's own. Sent on a client's shared connections, a `BEGIN`
/// would be refused by the server, and a block opened there would take in
/// other tasks' statements.
pub fn check_statement(sql: &str) -> Result<()> {
    let bytes = sql.as_bytes();
    // A second statement starts after a `;`, so text without one has none
    // to find, and the scan (quotes, comments, dollar tags) is skipped.
    if bytes.contains(&b';') {
        for event in scan(sql) {
            if let Event::Semicolon(at) = event
                && !only_trivia_after(bytes, at + 1)
            {
                return Err(second_statement(at));
            }
        }
    }
    check_not_transaction_control(sql)
}

fn check_not_transaction_control(sql: &str) -> Result<()> {
    let word = first_word(sql);
    if ["BEGIN", "START", "COMMIT", "END", "ROLLBACK", "ABORT", "SAVEPOINT", "RELEASE"]
        .iter()
        .any(|k| word.eq_ignore_ascii_case(k))
    {
        let word = word.to_ascii_uppercase();
        return Err(Error::Unsupported(format!(
            "{word}: transaction control is not sent as a statement. Open a transaction with \
             client.begin() (or client.transaction(|tx| …)), end it with tx.commit() or \
             tx.rollback(), and use tx.savepoint(), tx.rollback_to() and tx.release() for \
             savepoints: a transaction needs a connection of its own, which they manage"
        )));
    }
    Ok(())
}

/// `sql` with every `$n` placeholder replaced by the literal for `params[n-1]`.
///
/// Placeholders are recognised where the server's lexer would see a token:
/// not inside a single-quoted string (`E'…'` with its backslash escapes
/// included), a double-quoted identifier, a dollar-quoted string, or a `--` or
/// `/* */` comment, and not as the tail of an identifier (`a$1`). A
/// placeholder numbered past the end of `params`, or `$0`, is an error; a
/// parameter no placeholder uses is not.
///
/// A second statement after a `;` is an error, as is transaction control
/// (see [`check_statement`]).
///
/// A whole [`Param::Numeric`] and a [`Param::I64`] are cast to their type
/// where nothing else says it (`5::numeric / 2`), and bare beside a column, in
/// an `IN` list and in an `INSERT`'s row.
pub fn render(sql: &str, params: &[Param<'_>]) -> Result<String> {
    render_with(sql, params.len(), |i| params[i])
}

/// [`render`] for values given as [`ToSql`], as [`params!`](crate::params)
/// builds them.
pub fn render_dyn(sql: &str, params: &[&dyn ToSql]) -> Result<String> {
    render_with(sql, params.len(), |i| params[i].to_param())
}

fn render_with<'p>(sql: &str, count: usize, param: impl Fn(usize) -> Param<'p>) -> Result<String> {
    let bytes = sql.as_bytes();
    let mut out = String::with_capacity(sql.len() + count * 8);
    let mut copied = 0usize;
    let mut types = Types::of(sql);
    for event in scan(sql) {
        match event {
            Event::Semicolon(at) => {
                if !only_trivia_after(bytes, at + 1) {
                    return Err(second_statement(at));
                }
            }
            Event::Placeholder { start, end, digits } => {
                if count == 0 {
                    // Still an error: a `$1` with nothing to fill it is a
                    // mistake to report, not a statement to send.
                    return Err(Error::Param(format!(
                        "${digits} has no value: the statement was given no parameters"
                    )));
                }
                let n: usize = digits
                    .parse()
                    .map_err(|_| Error::Param(format!("${digits} is not a usable number")))?;
                if n == 0 || n > count {
                    return Err(Error::Param(format!(
                        "${n} has no value: {count} parameter(s) were given"
                    )));
                }
                out.push_str(&sql[copied..start]);
                let value = param(n - 1);
                push_param(&mut out, &value)?;
                out.push_str(types.cast(&value, start, end));
                copied = end;
            }
        }
    }
    check_not_transaction_control(sql)?;
    out.push_str(&sql[copied..]);
    Ok(out)
}

/// [`render`]'s statement as an EXEC request (`rastcp::exec`): the text as
/// written, each value's literal as [`render`] would write it in, and where
/// each placeholder sits. The cast [`render`] gives a value is written on its
/// placeholder in the text (`$1::numeric / 2`): one parameter may be cast in
/// one place and bare in another, and has one literal. The same scan, the same checks and the same errors
/// as [`render_with`], and a value is written only where a placeholder names
/// it, as there; so the server, splicing the literals into those places, runs
/// byte for byte the text [`render`] makes.
///
/// Literals are by parameter number, `$n`'s at `n - 1`, as a learned
/// statement reads its values (pgwire's Bind order), up to the highest `$n`
/// named. A parameter no placeholder names in between is an empty literal,
/// which no value renders as (an empty string is `''`) and is never written.
///
/// `Ok(None)` when the statement would render past
/// [`rastcp::exec::MAX_RENDERED`], which a server refuses unrendered (it
/// bounds what a small request may make it allocate): such a statement is
/// sent as text, which a server whose message limit allows it still takes.
/// Measured as the server measures it, from the same spans and literals.
pub(crate) fn exec_request_with<'p>(
    sql: &str,
    count: usize,
    param: impl Fn(usize) -> Param<'p>,
) -> Result<Option<Vec<u8>>> {
    let bytes = sql.as_bytes();
    // Per parameter, its literal once a placeholder named it.
    let mut literals: Vec<Option<String>> = Vec::new();
    let mut spans: Vec<rastcp::exec::Span> = Vec::new();
    // The text with its casts, once there is one, and how much of `sql` it holds.
    let mut text = String::new();
    let mut copied = 0usize;
    let mut types = Types::of(sql);
    for event in scan(sql) {
        match event {
            Event::Semicolon(at) => {
                if !only_trivia_after(bytes, at + 1) {
                    return Err(second_statement(at));
                }
            }
            Event::Placeholder { start, end, digits } => {
                if count == 0 {
                    return Err(Error::Param(format!(
                        "${digits} has no value: the statement was given no parameters"
                    )));
                }
                let n: usize = digits
                    .parse()
                    .map_err(|_| Error::Param(format!("${digits} is not a usable number")))?;
                if n == 0 || n > count {
                    return Err(Error::Param(format!(
                        "${n} has no value: {count} parameter(s) were given"
                    )));
                }
                let literal = u16::try_from(n - 1)
                    .map_err(|_| Error::Param("more parameters than a request carries".to_string()))?;
                if literals.len() < n {
                    literals.resize(n, None);
                }
                let value = param(n - 1);
                if literals[n - 1].is_none() {
                    let mut written = String::new();
                    push_param(&mut written, &value)?;
                    literals[n - 1] = Some(written);
                }
                // What the casts before this place add.
                let shift = text.len() - copied;
                let position = |p: usize| {
                    u32::try_from(p).map_err(|_| Error::Param("a statement too long for a request".to_string()))
                };
                spans.push(rastcp::exec::Span { start: position(start + shift)?, end: position(end + shift)?, literal });
                let cast = types.cast(&value, start, end);
                if !cast.is_empty() {
                    text.push_str(&sql[copied..end]);
                    text.push_str(cast);
                    copied = end;
                }
            }
        }
    }
    check_not_transaction_control(sql)?;
    let sql = if copied == 0 {
        sql
    } else {
        text.push_str(&sql[copied..]);
        text.as_str()
    };
    let literals: Vec<&str> = literals.iter().map(|l| l.as_deref().unwrap_or("")).collect();
    let rendered = spans.iter().try_fold(sql.len(), |len, s| {
        len.checked_sub((s.end - s.start) as usize)?.checked_add(literals[s.literal as usize].len())
    });
    if rendered.is_none_or(|len| len > rastcp::exec::MAX_RENDERED) {
        return Ok(None);
    }
    rastcp::exec::encode(sql, &literals, &spans).map(Some).map_err(Error::Param)
}

// ------------------------------------------------- the type a number keeps

/// A column, an `IN` list or an `INSERT`'s row reads the value and says its
/// type: the bare number is what a key lookup, a learned plan and a batch know.
const BARE: u8 = 0;
/// In an `ARRAY[…]` or a `SUM`: a decimal alone keeps its type.
const DECIMAL: u8 = 1;
/// Alone in a condition's or an assignment's call or `CASE`: as [`DECIMAL`],
/// and [`TYPED`] once arithmetic takes the call.
const IN_CALL: u8 = 2;
/// In arithmetic, or in a select list: a `bigint` keeps its type too.
const TYPED: u8 = 3;
/// Beside a bit operator, which takes no decimal: a `bigint` alone does.
const WIDE: u8 = 4;

/// The casts of one statement's values.
struct Types<'s> {
    sql: &'s str,
    /// What each placeholder keeps, read once a value asks.
    places: Option<Vec<(usize, u8)>>,
}

impl<'s> Types<'s> {
    fn of(sql: &'s str) -> Self {
        Types { sql, places: None }
    }

    /// The cast that `param` needs at the placeholder `start..end`, or `""`.
    fn cast(&mut self, param: &Param<'_>, start: usize, end: usize) -> &'static str {
        let (bigint, cast) = match *param {
            Param::Numeric(n)
                if n.eq_ignore_ascii_case("nan")
                    || n.strip_prefix(['+', '-']).unwrap_or(n).bytes().all(|b| b.is_ascii_digit()) =>
            {
                (false, "::numeric")
            }
            Param::I64(_) => (true, "::bigint"),
            Param::U64(v) if i64::try_from(v).is_ok() => (true, "::bigint"),
            Param::I128(v) if i64::try_from(v).is_ok() => (true, "::bigint"),
            Param::F64(v) if !v.is_finite() => (false, "::float8"),
            _ => return "",
        };
        // `WHERE id = $1`, most statements, is told without reading the rest.
        let bytes = self.sql.as_bytes();
        let compared = matches!(bytes[..start].trim_ascii_end().last(), Some(b'=' | b'<' | b'>'));
        if compared && !operator_at(bytes, after_trivia(bytes, end)).1.computes() {
            return "";
        }
        let places = self.places.get_or_insert_with(|| places(self.sql));
        let kept = places.binary_search_by_key(&start, |p| p.0).map_or(BARE, |i| places[i].1);
        let keeps = if bigint { kept >= TYPED } else { kept != BARE && kept != WIDE };
        if keeps { cast } else { "" }
    }
}

/// What the text just read is to what follows it.
#[derive(Clone, Copy, PartialEq)]
enum Before<'s> {
    Start,
    Open,
    Comma,
    /// `SELECT`, `THEN` and the like: a value after it is the whole of an item.
    Lead,
    Arithmetic,
    /// `&`, `|`, `#`, or a `~` before a value.
    Bits,
    /// A comparison, or any other operator.
    Operator,
    /// A `.` or a `::`: the word after it is no keyword.
    Name,
    Word(&'s str),
    Value,
}

/// What an open parenthesis, bracket or `CASE` makes of the values in it.
#[derive(Clone, Copy)]
struct Around {
    /// What a value alone in it keeps.
    alone: u8,
    /// What a value alone in a call or a `CASE` in it keeps.
    in_call: u8,
    /// In a `LIMIT` or an `OFFSET`, which take plain constants.
    count: bool,
    case: bool,
    /// In a `SUM`: over a bigint it is a `numeric`, which a program that reads
    /// the sum of an `integer` column as an `i64` does not expect.
    sum: bool,
    /// In a `ROUND` or a `TRUNC`, whose places are a plain constant.
    rounds: bool,
    /// In a condition, where `<<` is a shift only beside a number.
    condition: bool,
    /// How many placeholders came before it.
    first: usize,
}

/// Where each placeholder of `sql` starts, and what a number keeps of its
/// type there. The server has the rule for the parameters of the other
/// protocols (`pg_params.rs`, `Places`); here only the client knows the types.
/// The .NET and JavaScript clients read it alike (`Places.cs`, `places.ts`).
fn places(sql: &str) -> Vec<(usize, u8)> {
    // A parenthesis after one of these is no call's.
    const NO_CALL: &[&str] = &[
        "IN", "ANY", "SOME", "AS", "OVER", "FILTER", "FROM", "JOIN", "LATERAL", "EXISTS", "USING", "INTO", "BETWEEN",
        "LIKE", "ILIKE", "AND", "OR", "NOT", "IS", "WHERE", "BY", "HAVING", "SET", "ON", "WHEN", "CASE", "LIMIT",
        "OFFSET", "CAST",
    ];
    // These take a plain constant.
    const COUNTS: &[&str] = &["LAG", "LEAD", "NTILE", "NTH_VALUE", "PERCENTILE_CONT", "PERCENTILE_DISC"];
    let one_of = |words: &[&str], word: &str| words.iter().any(|w| w.eq_ignore_ascii_case(word));

    let bytes = sql.as_bytes();
    let outside =
        Around { alone: BARE, in_call: IN_CALL, count: false, case: false, sum: false, rounds: false, condition: false, first: 0 };
    let mut around = vec![outside];
    let mut before = Before::Start;
    // The last word is an operand of arithmetic: `9 * abs($1)`.
    let mut operand = false;
    let mut out: Vec<(usize, u8)> = Vec::new();
    // `coalesce($1, 0) * 9`: what stands alone in the call is in arithmetic.
    let closed = |out: &mut Vec<(usize, u8)>, first: usize, end: usize| {
        if operator_at(bytes, after_trivia(bytes, end)).1.computes() {
            out[first..].iter_mut().filter(|p| p.1 == IN_CALL).for_each(|p| p.1 = TYPED);
        }
    };
    let mut i = 0;
    while i < bytes.len() {
        let top = around[around.len() - 1];
        match bytes[i] {
            b if b.is_ascii_whitespace() => i += 1,
            b'-' if bytes.get(i + 1) == Some(&b'-') => i = skip_line_comment(bytes, i),
            b'/' if bytes.get(i + 1) == Some(&b'*') => i = skip_block_comment(bytes, i),
            b'\'' => {
                i = skip_quoted(bytes, i, b'\'', escape_string_at(bytes, i));
                before = Before::Value;
            }
            b'"' => {
                i = skip_quoted(bytes, i, b'"', false);
                if before != Before::Name {
                    operand = before == Before::Arithmetic;
                }
                before = Before::Word("");
            }
            b'$' if i == 0 || !is_ident_byte(bytes[i - 1]) => {
                let start = i;
                let digits = bytes[i + 1..].iter().take_while(|b| b.is_ascii_digit()).count();
                if digits == 0 {
                    i = dollar_quote_end(bytes, i).unwrap_or(i + 1);
                } else {
                    i += 1 + digits;
                    let next = after_trivia(bytes, i);
                    // `($1) / 2`
                    let mut past = next;
                    while before == Before::Open && bytes.get(past) == Some(&b')') {
                        past = after_trivia(bytes, past + 1);
                    }
                    let (len, after) = operator_at(bytes, past);
                    let shifted = after == Op::Shift
                        && (!top.condition || matches!(bytes.get(after_trivia(bytes, past + len)), Some(b'$' | b'0'..=b'9')));
                    let dated = if before == Before::Arithmetic {
                        after != Op::Arithmetic && follows_a_date(&sql[..start])
                    } else {
                        precedes_a_date(&sql[next..])
                    };
                    let kept = if top.count || dated || bytes[next..].starts_with(b"::") {
                        BARE
                    } else if before == Before::Arithmetic || after == Op::Arithmetic {
                        if added_to_its_column(&sql[..start], &sql[next..]) { BARE } else { TYPED }
                    } else if shifted {
                        WIDE
                    } else if before == Before::Bits || after == Op::Bits {
                        if top.sum { BARE } else { WIDE }
                    } else if matches!(before, Before::Open | Before::Comma | Before::Lead) && !read_by(sql, next) {
                        top.alone
                    } else {
                        BARE
                    };
                    let kept = if top.sum && !shifted && matches!(kept, IN_CALL | TYPED) { DECIMAL } else { kept };
                    out.push((start, kept));
                }
                before = Before::Value;
            }
            open @ (b'(' | b'[') => {
                let (alone, in_call) = match before {
                    Before::Arithmetic => (TYPED, TYPED),
                    Before::Bits => (if top.sum { BARE } else { WIDE }, top.in_call),
                    Before::Operator => (BARE, top.in_call),
                    Before::Word(w) if open == b'[' && w.eq_ignore_ascii_case("ARRAY") => (top.alone.min(DECIMAL), top.in_call),
                    // A subscript.
                    Before::Word(_) | Before::Value if open == b'[' => (BARE, BARE),
                    Before::Word(w) if one_of(COUNTS, w) => (BARE, BARE),
                    Before::Word(w) if one_of(NO_CALL, w) => (BARE, top.in_call),
                    Before::Word(_) if operand => (TYPED, TYPED),
                    Before::Word(_) => (top.in_call, top.in_call),
                    _ => (top.alone, top.in_call),
                };
                let calls = |words: &[&str]| open == b'(' && matches!(before, Before::Word(w) if one_of(words, w));
                around.push(Around {
                    alone,
                    in_call,
                    count: top.count,
                    sum: top.sum || calls(&["SUM"]),
                    rounds: calls(&["ROUND", "TRUNC"]),
                    first: out.len(),
                    ..outside
                });
                before = Before::Open;
                i += 1;
            }
            b')' | b']' => {
                i += 1;
                while around.len() > 1 {
                    let ended = around[around.len() - 1];
                    around.pop();
                    if !ended.case {
                        closed(&mut out, ended.first, i);
                        break;
                    }
                }
                before = Before::Value;
            }
            b',' => {
                let last = around.len() - 1;
                around[last].count |= top.rounds;
                before = Before::Comma;
                i += 1;
            }
            b'.' => {
                before = Before::Name;
                i += 1;
            }
            b':' if bytes.get(i + 1) == Some(&b':') => {
                before = Before::Name;
                i += 2;
            }
            b';' => {
                around = vec![Around { first: out.len(), ..outside }];
                before = Before::Start;
                i += 1;
            }
            b if is_ident_byte(b) => {
                let start = i;
                i += bytes[i..].iter().take_while(|b| is_ident_byte(**b)).count();
                let word = &sql[start..i];
                if before == Before::Name {
                    before = Before::Word("");
                    continue;
                }
                if b.is_ascii_digit() {
                    before = Before::Value;
                    continue;
                }
                // `n AS offset`: a name, but where a query follows.
                if matches!(before, Before::Word(w) if w.eq_ignore_ascii_case("AS")) && !one_of(&["SELECT", "VALUES"], word) {
                    before = Before::Word("");
                    operand = false;
                    continue;
                }
                let came = std::mem::replace(&mut before, Before::Word(word));
                operand = came == Before::Arithmetic;
                let mut upper = [0u8; 9];
                let Some(upper) = upper.get_mut(..word.len()) else { continue };
                upper.copy_from_slice(word.as_bytes());
                upper.make_ascii_uppercase();
                let last = around.len() - 1;
                let clause = |alone, in_call| Around { alone, in_call, case: top.case, first: top.first, ..outside };
                match &*upper {
                    b"CASE" => {
                        let in_call = if came == Before::Arithmetic { TYPED } else { top.in_call };
                        around.push(Around { in_call, count: top.count, case: true, sum: top.sum, first: out.len(), ..outside });
                    }
                    b"END" if top.case => {
                        around.pop();
                        closed(&mut out, top.first, i);
                        before = Before::Value;
                    }
                    b"WHEN" if top.case => around[last].alone = BARE,
                    b"THEN" | b"ELSE" if top.case => {
                        around[last].alone = top.in_call;
                        before = Before::Lead;
                    }
                    b"SELECT" | b"RETURNING" => {
                        around[last] = clause(TYPED, TYPED);
                        before = Before::Lead;
                    }
                    b"DISTINCT" | b"ALL" => before = Before::Lead,
                    // Matched with the select list by their text: a call has one there.
                    b"HAVING" | b"BY" => around[last] = clause(BARE, TYPED),
                    b"WHERE" | b"ON" | b"WHEN" => around[last] = Around { condition: true, ..clause(BARE, IN_CALL) },
                    b"SET" => around[last] = clause(BARE, IN_CALL),
                    // The rows of a query (`FROM (VALUES ($1))`), or an `INSERT`'s.
                    b"VALUES" if bytes.get(after_trivia(bytes, i)) == Some(&b'(') => {
                        let query = matches!(came, Before::Open | Before::Lead)
                            || matches!(came, Before::Word(w) if one_of(&["UNION", "EXCEPT", "INTERSECT"], w));
                        around[last] = if query { clause(TYPED, TYPED) } else { clause(BARE, IN_CALL) };
                        before = Before::Lead;
                    }
                    // `IS DISTINCT FROM`
                    b"FROM" if came == Before::Lead => {}
                    b"FROM" | b"JOIN" | b"INTO" | b"UPDATE" => around[last] = clause(BARE, BARE),
                    b"CALL" | b"EXECUTE" if came == Before::Start => around[last] = clause(BARE, BARE),
                    b"LIMIT" | b"OFFSET" => around[last] = Around { count: true, ..clause(BARE, BARE) },
                    _ => {}
                }
            }
            b => {
                let (len, op) = operator_at(bytes, i);
                // A sign leaves the value where it was: `= -$1`, `(-$1`.
                let prefix = !matches!(before, Before::Word(_) | Before::Value | Before::Name);
                let sign = len == 1 && matches!(b, b'-' | b'+') && prefix;
                if len > 0 && !sign {
                    before = match op {
                        Op::Arithmetic => Before::Arithmetic,
                        Op::Bits => Before::Bits,
                        Op::Not if prefix => Before::Bits,
                        _ => Before::Operator,
                    };
                }
                i += len.max(1);
            }
        }
    }
    out
}

/// Past the whitespace and comments at `at`.
fn after_trivia(bytes: &[u8], mut at: usize) -> usize {
    while at < bytes.len() {
        match bytes[at] {
            b if b.is_ascii_whitespace() => at += 1,
            b'-' if bytes.get(at + 1) == Some(&b'-') => at = skip_line_comment(bytes, at),
            b'/' if bytes.get(at + 1) == Some(&b'*') => at = skip_block_comment(bytes, at),
            _ => break,
        }
    }
    at
}

/// What an operator does with the numbers beside it.
#[derive(Clone, Copy, PartialEq)]
enum Op {
    Arithmetic,
    /// `<<` and `>>`, computed in the width of what is on their left.
    Shift,
    /// `&`, `|` and `#`, in the width of the wider side.
    Bits,
    /// `~`, a bit operator before a value and a match between two.
    Not,
    Other,
}

impl Op {
    /// Whether the type of what stands before it is the result's.
    fn computes(self) -> bool {
        matches!(self, Op::Arithmetic | Op::Shift | Op::Bits)
    }
}

/// The length of the operator at `at`, 0 for none, and what it is. A sign
/// written against it (`*-`, `=-`) is taken with it.
fn operator_at(bytes: &[u8], at: usize) -> (usize, Op) {
    let rest = &bytes[at.min(bytes.len())..];
    let mut len = 0;
    while len < rest.len()
        && b"=<>!~+-*/%^|&#@?".contains(&rest[len])
        && !rest[len..].starts_with(b"--")
        && !rest[len..].starts_with(b"/*")
    {
        len += 1;
    }
    let mut run = &rest[..len];
    while let [head @ .., b'-' | b'+'] = run
        && !head.is_empty()
    {
        run = head;
    }
    let op = match run {
        [b'+' | b'-' | b'*' | b'/' | b'%' | b'^'] => Op::Arithmetic,
        b"<<" | b">>" => Op::Shift,
        [b'&' | b'|'] => Op::Bits,
        // (`#-` is a JSON operator.)
        [b'#'] if len == 1 => Op::Bits,
        [b'~'] => Op::Not,
        _ => Op::Other,
    };
    (len, op)
}

/// Whether what stands at `at` reads the value before it as its own type: a
/// comparison, a subscript, `IS`, `BETWEEN` and the like.
fn read_by(sql: &str, at: usize) -> bool {
    let bytes = sql.as_bytes();
    operator_at(bytes, at).0 > 0
        || bytes.get(at) == Some(&b'[')
        || ["IS", "IN", "BETWEEN", "NOT", "LIKE", "ILIKE", "AND", "OR", "PRECEDING", "FOLLOWING"].into_iter().any(|w| word_at(bytes, at, w))
}

/// Whether the word at `at` is `word`.
fn word_at(bytes: &[u8], at: usize, word: &str) -> bool {
    let end = at + word.len();
    bytes.get(at..end).is_some_and(|b| b.eq_ignore_ascii_case(word.as_bytes())) && bytes.get(end).is_none_or(|b| !is_ident_byte(*b))
}

/// Whether `before` ends in a date or an interval written out and an operator:
/// `'…'::date + `, `interval '1 day' * `. The server computes such a bound
/// once from bare numbers alone, and a date takes no decimal.
fn follows_a_date(before: &str) -> bool {
    let left = before.trim_end_matches(|c: char| c.is_ascii_whitespace() || "+-*/".contains(c));
    let word = |text: &str| text.len() - text.bytes().rev().take_while(|b| is_ident_byte(*b)).count();
    if let Some(quoted) = left.strip_suffix('\'') {
        return quoted.rfind('\'').is_some_and(|open| {
            let typed = quoted[..open].trim_end();
            is_a_time(&typed[word(typed)..]) && !typed[..word(typed)].ends_with(['.', ':'])
        });
    }
    let (rest, name) = left.split_at(word(left));
    is_a_time(name) && rest.trim_end().strip_suffix("::").is_some_and(|value| value.trim_end().ends_with('\''))
}

/// Whether `after` is an operator and a date or an interval written out:
/// ` * interval '1 day'`.
fn precedes_a_date(after: &str) -> bool {
    let Some(right) = after.strip_prefix(['*', '+']) else { return false };
    let right = right.trim_start();
    let word = |text: &str| text.bytes().take_while(|b| is_ident_byte(*b)).count();
    if let Some(quoted) = right.strip_prefix('\'') {
        return quoted
            .find('\'')
            .and_then(|close| quoted[close + 1..].trim_start().strip_prefix("::"))
            .map(str::trim_start)
            .is_some_and(|ty| is_a_time(&ty[..word(ty)]));
    }
    let (name, rest) = right.split_at(word(right));
    is_a_time(name) && rest.trim_start().starts_with('\'')
}

fn is_a_time(name: &str) -> bool {
    ["DATE", "TIME", "TIMESTAMP", "TIMESTAMPTZ", "INTERVAL"].into_iter().any(|t| name.eq_ignore_ascii_case(t))
}

/// Whether the value is all that is added to (or taken from, or multiplies)
/// the column an assignment writes, `SET n = n + $1`: the result is of the
/// column's type whatever the number's, and the write path knows the bare
/// form. Also the `n + $1` of the ORM's `set_raw`, which is rendered alone.
fn added_to_its_column(before: &str, after: &str) -> bool {
    let bytes = after.as_bytes();
    let ends = matches!(bytes.first(), None | Some(b',' | b';')) || ["WHERE", "FROM", "RETURNING"].into_iter().any(|w| word_at(bytes, 0, w));
    let Some(left) = before.trim_end().strip_suffix(['+', '-', '*']).filter(|_| ends) else {
        return false;
    };
    let name = |text: &str| text.len() - text.bytes().rev().take_while(|b| is_ident_byte(*b) || *b == b'"').count();
    let left = left.trim_end();
    let (rest, read) = left.split_at(name(left));
    if read.is_empty() || read.starts_with(|c: char| c.is_ascii_digit()) {
        return false;
    }
    if rest.trim_end().is_empty() {
        return true;
    }
    let Some(rest) = rest.trim_end().strip_suffix('=') else {
        return false;
    };
    let rest = rest.trim_end();
    let (rest, written) = rest.split_at(name(rest));
    let rest = rest.trim_end();
    written.trim_matches('"').eq_ignore_ascii_case(read.trim_matches('"'))
        && (rest.ends_with(',') || rest.len().checked_sub(3).is_some_and(|at| word_at(rest.as_bytes(), at, "SET")))
}

/// Whether the quote at `quote` opens an `E'…'` string, whose backslashes
/// escape the next character: an `e` or `E` right before it that is not
/// itself the end of a longer identifier.
fn escape_string_at(bytes: &[u8], quote: usize) -> bool {
    quote >= 1
        && matches!(bytes[quote - 1], b'e' | b'E')
        && (quote == 1 || !is_ident_byte(bytes[quote - 2]))
}

/// The index just past the closing `delim` of the quoted run starting at
/// `start`. A doubled delimiter is an escaped one. An unterminated run ends at
/// the end of the text: nothing after an unclosed quote is a placeholder.
fn skip_quoted(bytes: &[u8], start: usize, delim: u8, backslash_escapes: bool) -> usize {
    let mut i = start + 1;
    while i < bytes.len() {
        let b = bytes[i];
        if backslash_escapes && b == b'\\' {
            i += 2;
            continue;
        }
        if b == delim {
            if bytes.get(i + 1) == Some(&delim) {
                i += 2;
                continue;
            }
            return i + 1;
        }
        i += 1;
    }
    bytes.len()
}

pub(crate) fn skip_line_comment(bytes: &[u8], start: usize) -> usize {
    match bytes[start..].iter().position(|&b| matches!(b, b'\n' | b'\r')) {
        Some(n) => start + n + 1,
        None => bytes.len(),
    }
}

/// Block comments nest, as PostgreSQL's do.
pub(crate) fn skip_block_comment(bytes: &[u8], start: usize) -> usize {
    let mut depth = 0usize;
    let mut i = start;
    while i + 1 < bytes.len() {
        if bytes[i] == b'/' && bytes[i + 1] == b'*' {
            depth += 1;
            i += 2;
        } else if bytes[i] == b'*' && bytes[i + 1] == b'/' {
            depth -= 1;
            i += 2;
            if depth == 0 {
                return i;
            }
        } else {
            i += 1;
        }
    }
    bytes.len()
}

/// The index past a dollar-quoted string (`$$…$$`, `$tag$…$tag$`) opening at
/// `start`, or `None` if no tag opens there.
fn dollar_quote_end(bytes: &[u8], start: usize) -> Option<usize> {
    let rest = &bytes[start + 1..];
    let tag_len = rest.iter().position(|&b| b == b'$')?;
    let tag = &rest[..tag_len];
    let valid_tag = tag
        .first()
        .is_none_or(|b| b.is_ascii_alphabetic() || *b == b'_' || *b >= 0x80)
        && tag
            .iter()
            .all(|&b| b.is_ascii_alphanumeric() || b == b'_' || b >= 0x80);
    if !valid_tag {
        return None;
    }
    let delimiter = &bytes[start..start + tag_len + 2];
    let body = start + tag_len + 2;
    let close = bytes[body..]
        .windows(delimiter.len())
        .position(|w| w == delimiter);
    Some(match close {
        Some(n) => body + n + delimiter.len(),
        None => bytes.len(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn r(sql: &str, params: &[Param<'_>]) -> String {
        render(sql, params).unwrap()
    }

    #[test]
    fn a_vector_is_a_cast_literal_and_refuses_what_the_server_would() {
        let v = [1.0f32, 2.5, -3.0];
        assert_eq!(r("SELECT $1", &[Param::Vector(&v)]), "SELECT '[1.0,2.5,-3.0]'::vector");
        // The shortest text that reads back as the same f32.
        assert_eq!(r("SELECT $1", &[Param::Vector(&[0.1f32])]), "SELECT '[0.1]'::vector");
        assert!(render("SELECT $1", &[Param::Vector(&[])]).is_err());
        assert!(render("SELECT $1", &[Param::Vector(&[1.0, f32::NAN])]).is_err());
        assert!(render("SELECT $1", &[Param::Vector(&[f32::INFINITY])]).is_err());
        let too_many = vec![0.0f32; crate::Vector::MAX_DIMS + 1];
        assert!(render("SELECT $1", &[Param::Vector(&too_many)]).is_err());
        // Through ToSql, and as an array's element.
        let vector = crate::Vector::from(vec![1.0, 2.0]);
        assert_eq!(render_dyn("SELECT $1", &[&vector]).unwrap(), "SELECT '[1.0,2.0]'::vector");
    }

    #[test]
    fn values_become_literals() {
        assert_eq!(
            r(
                "VALUES ($1, $2, $3, $4, $5, $6, $7)",
                &[
                    Param::Null,
                    Param::Bool(true),
                    Param::I16(5),
                    Param::I32(-6),
                    Param::I64(i64::MIN),
                    Param::Text("it's"),
                    Param::Bytes(&[0x00, 0xff, 0x10]),
                ]
            ),
            "VALUES (NULL, true, 5, (-6), (-9223372036854775808), 'it''s', '\\x00ff10')"
        );
    }

    #[test]
    fn the_new_types_become_literals_the_server_reads() {
        let ts: Timestamp = "2026-11-16 12:34:56.789".parse().unwrap();
        let uuid: Uuid = "a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11".parse().unwrap();
        assert_eq!(
            r(
                "VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)",
                &[
                    Param::U64(u64::MAX),
                    Param::F64(1e-7),
                    Param::F64(-2.5),
                    Param::F32(0.1),
                    Param::F64(f64::NAN),
                    Param::F64(f64::NEG_INFINITY),
                    Param::Numeric("-12.340"),
                    Param::Uuid(uuid),
                    Param::Timestamp(ts),
                    Param::Interval(Interval::new(14, -3, 4_005_000_006)),
                    Param::Json("{\"a\":'x'}"),
                ]
            ),
            "VALUES (18446744073709551615, 1e-7, (-2.5), 0.1::real, 'NaN', '-Infinity', (-12.340), \
             'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11', '2026-11-16 12:34:56.789+00', \
             '14 mons -3 days 4005000006 microseconds', '{\"a\":''x''}')"
        );
        assert_eq!(r("SELECT $1", &[Param::F64(-0.0)]), "SELECT (-0.0)");
        assert_eq!(r("SELECT $1", &[Param::F64(100.0)]), "SELECT 100.0");
        assert!(render("SELECT $1", &[Param::Numeric("1; DROP")]).is_err());
        assert!(render("SELECT $1", &[Param::Numeric("")]).is_err());
        assert_eq!(r("SELECT $1", &[Param::Numeric("+5")]), "SELECT 5::numeric");
        let ancient = Timestamp::from_micros(-70_000_000_000_000_000);
        assert!(render("SELECT $1", &[Param::Timestamp(ancient)]).is_err());
    }

    #[test]
    fn arrays_quote_their_elements() {
        let texts = ["a\\b", "c,d", "{e}", "NULL", "", "q\"z", "it's"];
        assert_eq!(
            r("SELECT $1", &[Param::Array(ArrayRef::new(&texts))]),
            r#"SELECT '{"a\\b","c,d","{e}","NULL","","q\"z","it''s"}'"#
        );
        let ints = vec![Some(1i64), None, Some(-3)];
        assert_eq!(
            r("SELECT $1", &[Param::Array(ArrayRef::new(&ints))]),
            "SELECT '{1,NULL,-3}'"
        );
        let nested = [vec![1i32, 2], vec![3, 4]];
        assert_eq!(
            r("SELECT $1", &[Param::Array(ArrayRef::new(&nested))]),
            "SELECT '{{1,2},{3,4}}'"
        );
        let empty: [i64; 0] = [];
        assert_eq!(
            r("SELECT $1", &[Param::Array(ArrayRef::new(&empty))]),
            "SELECT '{}'"
        );
        let floats = [f64::NAN, 1.5, f64::INFINITY];
        assert_eq!(
            r("SELECT $1", &[Param::Array(ArrayRef::new(&floats))]),
            "SELECT '{NaN,1.5,Infinity}'"
        );
        assert!(render("SELECT $1", &[Param::Array(ArrayRef::new(&["a\0"]))]).is_err());
    }

    #[test]
    fn identifiers_are_bare_only_when_plain() {
        assert_eq!(quote_ident("users").unwrap(), "users");
        assert_eq!(quote_ident("created_at2").unwrap(), "created_at2");
        assert_eq!(quote_ident("user").unwrap(), "\"user\"");
        assert_eq!(quote_ident("Order").unwrap(), "\"Order\"");
        assert_eq!(quote_ident("a\"b").unwrap(), "\"a\"\"b\"");
        assert_eq!(quote_ident("2fa").unwrap(), "\"2fa\"");
        assert!(quote_ident("").is_err());
        let mut sorted = ["user", "order", "select", "all", "with"];
        sorted.sort();
        assert!(sorted.iter().all(|w| is_keyword(w)));
    }

    #[test]
    fn the_keyword_list_is_sorted() {
        // `is_keyword` binary-searches it.
        assert!(is_keyword("all") && is_keyword("with") && is_keyword("user"));
        assert!(!is_keyword("users") && !is_keyword("name"));
    }

    #[test]
    fn a_second_statement_is_refused() {
        for sql in [
            "INSERT INTO t VALUES (1); INSERT INTO t VALUES (2)",
            "SELECT 1;SELECT 2",
            "UPDATE t SET a = 1; -- x\n DELETE FROM t",
        ] {
            assert!(
                matches!(render(sql, &[]), Err(Error::Unsupported(_))),
                "{sql}"
            );
            assert!(
                matches!(check_statement(sql), Err(Error::Unsupported(_))),
                "{sql}"
            );
        }
        for sql in [
            "INSERT INTO t VALUES (1);",
            "INSERT INTO t VALUES (1) ; ; -- done\n /* really */ ",
            "INSERT INTO t VALUES ('a;b')",
            "SELECT \"x;y\" FROM t -- ; DROP TABLE t",
            "SELECT $$;$$, E'\\';' FROM t",
        ] {
            assert!(render(sql, &[]).is_ok(), "{sql}");
            assert!(check_statement(sql).is_ok(), "{sql}");
        }
        // A value holding a `;` is a literal, not a second statement.
        assert_eq!(
            r(
                "INSERT INTO t VALUES ($1)",
                &[Param::Text("1); DROP TABLE t; --")]
            ),
            "INSERT INTO t VALUES ('1); DROP TABLE t; --')"
        );
    }

    #[test]
    fn transaction_control_is_refused() {
        for sql in [
            "BEGIN",
            "  begin;",
            "START TRANSACTION",
            "commit",
            "/* c */ ROLLBACK",
            "SAVEPOINT a",
        ] {
            assert!(
                matches!(check_statement(sql), Err(Error::Unsupported(_))),
                "{sql}"
            );
        }
        for sql in [
            "SELECT begin FROM t",
            "INSERT INTO commits VALUES (1)",
            "VACUUM t",
        ] {
            assert!(check_statement(sql).is_ok(), "{sql}");
        }
    }

    #[test]
    fn a_negative_after_a_minus_is_not_a_comment() {
        let sql = r("SELECT x-$1 FROM t WHERE k = 1", &[Param::I64(-3)]);
        assert_eq!(sql, "SELECT x-(-3)::bigint FROM t WHERE k = 1");
        assert!(!sql.contains("--"));
        let sql = r("SELECT x-$1 FROM t", &[Param::F64(-3.5)]);
        assert!(!sql.contains("--"), "{sql}");
        let sql = r("SELECT x-$1 FROM t", &[Param::Numeric("-3")]);
        assert!(!sql.contains("--"), "{sql}");
    }

    #[test]
    fn backslashes_and_comment_starters_stay_inside_the_literal() {
        assert_eq!(
            r(
                "SELECT $1",
                &[Param::Text("a\\b -- c /* d */ '; DROP TABLE t; --")]
            ),
            "SELECT 'a\\b -- c /* d */ ''; DROP TABLE t; --'"
        );
    }

    #[test]
    fn placeholders_in_strings_identifiers_and_comments_are_left_alone() {
        let sql =
            "SELECT '$1', \"$1\", E'\\'$1', $$ $1 $$, $q$ $1 $q$, -- $1\n /* $1 /* $1 */ $1 */ $1";
        assert_eq!(
            r(sql, &[Param::I64(9)]),
            "SELECT '$1', \"$1\", E'\\'$1', $$ $1 $$, $q$ $1 $q$, -- $1\n /* $1 /* $1 */ $1 */ 9::bigint"
        );
    }

    #[test]
    fn a_doubled_quote_does_not_end_the_string() {
        assert_eq!(
            r("SELECT 'a''$1', $1", &[Param::I64(1)]),
            "SELECT 'a''$1', 1::bigint"
        );
    }

    #[test]
    fn an_identifier_tail_is_not_a_placeholder() {
        assert_eq!(r("SELECT a$1, $1", &[Param::I64(2)]), "SELECT a$1, 2::bigint");
    }

    #[test]
    fn multi_digit_placeholders_are_one_number() {
        let params: Vec<Param<'_>> = (1..=12).map(|n| Param::I64(n * 100)).collect();
        assert_eq!(r("SELECT $1, $12, $10", &params), "SELECT 100::bigint, 1200::bigint, 1000::bigint");
    }

    #[test]
    fn a_missing_value_is_an_error() {
        assert!(render("SELECT $2", &[Param::I64(1)]).is_err());
        assert!(render("SELECT $0", &[Param::I64(1)]).is_err());
        assert!(render("SELECT $1", &[]).is_err());
        assert_eq!(render("SELECT '$1'", &[]).unwrap(), "SELECT '$1'");
    }

    #[test]
    fn a_nul_is_refused() {
        assert!(render("SELECT $1", &[Param::Text("a\0b")]).is_err());
        assert!(quote_text("a\0").is_err());
    }

    #[test]
    fn unicode_passes_through() {
        assert_eq!(r("SELECT $1", &[Param::Text("ж€😀'")]), "SELECT 'ж€😀'''");
        assert_eq!(r("SELECT 'ж', $1", &[Param::I64(1)]), "SELECT 'ж', 1::bigint");
    }

    #[test]
    fn an_unterminated_quote_hides_the_rest() {
        assert_eq!(
            r("SELECT $1, 'oops $1", &[Param::I64(1)]),
            "SELECT 1::bigint, 'oops $1"
        );
    }

    #[test]
    fn dyn_values_render_alike() {
        let name = String::from("o'k");
        let n: Option<i32> = None;
        assert_eq!(
            render_dyn("SELECT $1, $2, $3", &[&name, &n, &7u32]).unwrap(),
            "SELECT 'o''k', NULL, 7::bigint"
        );
    }

    /// `$1 / 2` with `Numeric("5")` was `5 / 2`, the integer 2, and
    /// `$1 * 100000` with an `i64` "integer out of range". A column that reads
    /// the value alone is still sent the bare number.
    #[test]
    fn a_number_keeps_its_type_where_no_column_says_it() {
        // `#` is where a decimal is cast, `@` where a bigint is too.
        for marked in [
            "SELECT $1@ / 2",
            "SELECT 2 * -$1@",
            "SELECT ($1@) / 2, a FROM t",
            "SELECT $1@",
            "SELECT DISTINCT a, $1@ AS c FROM t",
            "SELECT 1 UNION ALL SELECT $1@",
            "SELECT coalesce($1@, 0), to_hex($1@), sum(coalesce(a, $1#)) FROM t",
            "SELECT coalesce($1@, 0) /* c */ * 9 FROM t",
            "SELECT 9 * (abs($1@)), 9 * abs($1@) FROM t",
            "SELECT CASE WHEN a = $1 THEN $1@ ELSE $1@ END, $1@ FROM t",
            "SELECT CASE WHEN a THEN $1@ END / 2 FROM t",
            "SELECT ARRAY[$1#, 2]",
            "SELECT x.p / 2 FROM (VALUES (1, $1@), (2, $1@)) x(id, p)",
            "SELECT a IS DISTINCT FROM $1, $1@ FROM t",
            "SELECT 'it''s (' || a, $1@ -- don't (\n FROM t",
            "SELECT a FROM t WHERE b = $1@ * 100000 AND c = $1",
            "SELECT a FROM t WHERE b = coalesce($1#, 0)",
            "SELECT a FROM t GROUP BY coalesce(a, $1@) HAVING sum(a) / $1@ > $1 AND coalesce(a, $1@) * 2 > 5",
            "SELECT coalesce(a, $1@) * 2, sum(a * $1#) * $1@ FROM t GROUP BY coalesce(a, $1@) ORDER BY coalesce(a, $1@)",
            "SELECT a FROM t WHERE b = coalesce($1#, 0) AND c = coalesce($1@, 0) * 2",
            "SELECT round($1@, 2), round(a, $1), trunc(a / $1@, $1 + 1) * 2 FROM t",
            "SELECT n AS offset, a AS limit, $1@ / 2 FROM t",
            "CREATE TABLE u AS SELECT $1@ AS n",
            "SELECT a FROM t WHERE d < '2026-01-01'::date + $1 AND e > now() - interval '1 day' * $1 AND f < $1 * INTERVAL '1 day'",
            "SELECT date '2026-01-01' + $1@ * 2, 1 / $1@ * interval '1 day', '5'::int * $1@, b.date + $1@ FROM b",
            "UPDATE t SET p = $1@ / 2, q = $1 WHERE id = $1",
            "UPDATE t SET p = q + $1@ WHERE id = $1",
            "UPDATE t SET p = p / $1@ WHERE id = $1",
            "UPDATE t SET p = p + $1@ / 2",
            "INSERT INTO t (a, b) VALUES ($1, $1@ / 2), ($1, coalesce($1#, 0))",
            "INSERT INTO t (a, b) VALUES ($1, $1) RETURNING a + $1@",
            "INSERT INTO t SELECT a, $1@ FROM u",
            // A column or a plain constant.
            "SELECT * FROM t WHERE id = $1 AND $1 < b AND c IN ($1, $1) AND d BETWEEN $1 AND $1",
            "SELECT * FROM t WHERE (a, b) > ($1, $1) AND c = ($1) AND d = ANY ($1) AND e = -$1",
            "SELECT * FROM t ORDER BY a, $1 LIMIT $1 OFFSET ($1 - 1) * $1",
            "SELECT * FROM generate_series(1, $1) g",
            "SELECT lag(a, $1) OVER (ORDER BY b ROWS $1 PRECEDING), j -> $1, r[$1] FROM t",
            "SELECT now() - make_interval(days => $1), $1::int, $1::int / 2",
            "UPDATE t SET a = 1, \"n\" = n + $1 WHERE id = $1",
            "INSERT INTO t VALUES ($1, -$1), ($1, $1) ON CONFLICT (a) DO UPDATE SET n = $1",
            "MERGE INTO t USING u ON t.a = $1 WHEN MATCHED THEN UPDATE SET b = $1 WHEN NOT MATCHED THEN INSERT (a) VALUES ($1)",
            "EXECUTE p($1, 2)",
            "($1, $1)",
            "n + $1",
        ] {
            let sql = marked.replace(['#', '@'], "");
            let text = |decimal: &str, bigint: &str, value: &str| {
                marked.replace("$1", value).replace('#', decimal).replace('@', bigint)
            };
            for (param, want) in [
                (Param::Numeric("5"), text("::numeric", "::numeric", "5")),
                (Param::Numeric("-5"), text("::numeric", "::numeric", "(-5)")),
                (Param::Numeric("NaN"), text("::numeric", "::numeric", "'NaN'")),
                (Param::F64(f64::INFINITY), text("::float8", "::float8", "'Infinity'")),
                (Param::I64(5), text("", "::bigint", "5")),
                (Param::U64(5), text("", "::bigint", "5")),
                // Their digits say what they are.
                (Param::Numeric("5.0"), text("", "", "5.0")),
                (Param::F64(5.0), text("", "", "5.0")),
                (Param::I32(5), text("", "", "5")),
                (Param::Null, text("", "", "NULL")),
            ] {
                assert_eq!(r(&sql, &[param]), want, "{sql} with {param:?}");
                let request = exec_request_with(&sql, 1, |_| param).unwrap().unwrap();
                let exec = rastcp::exec::decode(&request).unwrap().unwrap();
                assert_eq!(exec.render(), want, "{sql} with {param:?}");
                // One literal, bare: the casts are the text's.
                assert_eq!(exec.literals.len(), 1);
                let mut bare = String::new();
                push_param(&mut bare, &param).unwrap();
                assert_eq!(exec.literals[0], bare);
            }
        }
    }

    /// `1 << 40` is 256 in 32 bits. A decimal is no operand of these.
    #[test]
    fn a_bigint_is_64_bits_wide_beside_a_bit_operator() {
        for marked in [
            "SELECT $1@ << 40, ($1@) >> 2, a << $1, sum($1@ << a), sum(a & $1) FROM t",
            "SELECT a & $1@, $1@ | a, a # $1@, ~$1@, a & -$1@, a & ($1@ | 1)",
            "UPDATE t SET mask = $1@ << a WHERE b = $1@ << 4 AND (c & $1@) <> 0 AND d = ~$1@",
            // Beside a column there `<<` is a network's operator to the server.
            "SELECT a FROM t WHERE b = $1 << a AND c = ($1@ << a)",
            "SELECT a FROM t WHERE b && $1 AND c ~ $1 AND d #- $1 AND e || $1 = 'x' AND f #> $1 = g",
        ] {
            let sql = marked.replace('@', "");
            assert_eq!(r(&sql, &[Param::I64(1)]), marked.replace("$1", "1").replace('@', "::bigint"));
            assert_eq!(r(&sql, &[Param::Numeric("1")]), sql.replace("$1", "1"));
        }
    }

    /// An EXEC request is the rendered statement taken apart: spliced back
    /// together by the codec the server uses, it is byte for byte what
    /// `render` writes, and wherever `render` refuses, so does it, with the
    /// same error. Over statements with strings, comments, dollar quotes,
    /// `E''` escapes, repeated and unused placeholders, and every value kind.
    ///
    /// Mutation: write a placeholder's literal from the value after it
    /// (`param(n)`): every statement with values differs.
    #[test]
    fn an_exec_request_renders_as_the_text_render_writes() {
        let values = [
            Param::Null,
            Param::Bool(true),
            Param::I16(-7),
            Param::I32(42),
            Param::I64(i64::MIN),
            Param::Text("it's $1 -- not a comment"),
            Param::Bytes(&[0, 1, 0xff]),
            Param::U64(u64::MAX),
            Param::I128(-170141183460469231731687303715884105728),
            Param::F32(0.1),
            Param::F64(f64::NAN),
            Param::Numeric("-12.50"),
        ];
        let statements = [
            "SELECT * FROM t WHERE a = $1",
            "SELECT $1, $2, $1",
            "SELECT * FROM t WHERE b = $2 AND a = $1",
            "SELECT $3, $1",
            "SELECT '$1', $2 -- $3\n, $1",
            "SELECT $$ $1 $$, $1 /* $2 */",
            "SELECT E'\\'' || $1, \"$1\" FROM t WHERE x = $2",
            "SELECT 1",
            "SELECT $3",
            "UPDATE t SET a = $2 WHERE id = $1;",
            "SELECT $0",
            "SELECT $1; SELECT $2",
            "BEGIN",
            "SELECT $99999999999999999999",
        ];
        let mut compared = 0;
        for sql in statements {
            for take in [0usize, 1, 2, 3] {
                for start in 0..values.len() {
                    let params: Vec<Param<'_>> = (0..take).map(|i| values[(start + i) % values.len()].clone()).collect();
                    let text = render(sql, &params);
                    let request = exec_request_with(sql, params.len(), |i| params[i])
                        .map(|r| r.expect("a short statement is sent as EXEC"));
                    match (text, request) {
                        (Ok(text), Ok(request)) => {
                            let exec = rastcp::exec::decode(&request).expect("an EXEC request").expect("well formed");
                            // The text as given, but for the casts.
                            assert_eq!(exec.sql.replace("::bigint", "").replace("::float8", ""), sql);
                            assert_eq!(exec.render(), text, "{sql} with {params:?}");
                            // `$n`'s literal at `n - 1`; one no placeholder
                            // names, empty.
                            for (i, literal) in exec.literals.iter().enumerate() {
                                let named = exec.spans.iter().any(|s| s.literal as usize == i);
                                let mut want = String::new();
                                if named {
                                    push_param(&mut want, &params[i]).unwrap();
                                }
                                assert_eq!(*literal, want, "{sql} with {params:?}: literal {i}");
                            }
                            compared += 1;
                        }
                        (Err(a), Err(b)) => assert_eq!(format!("{a}"), format!("{b}"), "{sql} with {params:?}"),
                        (a, b) => panic!("{sql} with {params:?}: render {a:?}, exec {:?}", b.map(|_| ())),
                    }
                }
            }
        }
        assert!(compared > 100, "only {compared} compared");
    }

    /// A statement is sent as EXEC exactly while the server would render it:
    /// at the limit the request is made and the server's decoder takes it,
    /// one byte past it the statement goes as text (`None`) instead of being
    /// refused; and one that small values would make large by naming them
    /// over and over goes as text too.
    #[test]
    fn a_statement_too_long_to_render_from_a_request_goes_as_text() {
        let max = rastcp::exec::MAX_RENDERED;
        // `SELECT ` + the quoted literal: 7 + len + 2 bytes rendered.
        let at_limit = "x".repeat(max - 9);
        let request = exec_request_with("SELECT $1", 1, |_| Param::Text(&at_limit))
            .unwrap()
            .expect("at the limit, an EXEC request");
        let exec = rastcp::exec::decode(&request).unwrap().expect("the server takes it");
        assert_eq!(exec.render().len(), max);
        let past = "x".repeat(max - 8);
        assert!(exec_request_with("SELECT $1", 1, |_| Param::Text(&past)).unwrap().is_none());
        let value = "y".repeat(100_000);
        let sql = format!("SELECT {}", vec!["$1"; 100].join(", "));
        assert!(exec_request_with(&sql, 1, |_| Param::Text(&value)).unwrap().is_none());
    }
}
