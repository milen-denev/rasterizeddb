//! The types of a prepared statement's parameters, for `ParameterDescription`.
//!
//! A client that declares no parameter types at Parse — tokio-postgres, and
//! anything else that leaves the OIDs at 0 — learns them from the statement
//! describe, and then encodes each value as the type it was told. Answering
//! with the declared OIDs (none) told such a client the statement took no
//! parameters at all, so it refused to bind any. PostgreSQL infers each
//! unspecified parameter's type from where it stands; this does the same for
//! the contexts that carry nearly every bound value:
//!
//! * a comparison with a column — `col <op> $n`, `$n <op> col`, `col LIKE $n`,
//!   `col IN ($1, $2)`, `col BETWEEN $1 AND $2` — and so `UPDATE … SET col = $n`;
//! * an `INSERT`'s `VALUES` tuples, by position against its column list;
//! * `LIMIT` / `OFFSET`: `int8`;
//! * a cast on the placeholder, `$n::type`: that type;
//! * an argument of a function or procedure of the database's own.
//!
//! A declared OID always wins. Anything else is `text`, which is what
//! PostgreSQL resolves an unknown-typed parameter to.
//!
//! Only types the Bind path can decode in **binary** are ever inferred: a
//! client that is told a type sends that type's binary form, and a type the
//! parameter decoder had no arm for would turn a working text bind into a
//! refused one. Anything outside [`decodable`] is reported as `text`, which
//! the client can always send.

use std::collections::HashMap;

use crate::core::database::Database;
use crate::core::db_type::DbType;
use crate::core::sql_scan;

mod context;
use context::{Context, Place};

const TEXT: i32 = 25;
const INT8: i32 = 20;

/// Types the Bind path decodes in binary (`pg_params::binary_param_literal`)
/// into a literal the column takes.
fn decodable(oid: i32) -> bool {
    matches!(
        oid,
        24 | 2202 | 2205 | 2206 | 4089 | 4096 | 16 | 17 | 19 | 20 | 21 | 23 | 25 | 26 | 28 | 29 | 5069 | 114 | 700 | 701 | 1042 | 1043 | 1114 | 1184 | 1700 | 2950 | 3802
            | 1000 | 1005 | 1007 | 1009 | 1016 | 1021 | 1022 | 1231 | 2951
            // Date and time, and the types stored in PostgreSQL's wire layout.
            | 1082 | 1083 | 1266 | 1186 | 869 | 650 | 829 | 774 | 790 | 1560 | 1562
            | 600 | 601 | 602 | 603 | 604 | 628 | 718
            | 3904 | 3906 | 3908 | 3910 | 3912 | 3926 | 3614
    ) || crate::pg_params::array_element_oid(oid).is_some()
}

/// The array type of an element type.
fn array_of(element: i32) -> Option<i32> {
    Some(match element {
        23 => 1007,
        20 => 1016,
        21 => 1005,
        25 => 1009,
        1043 => 1015,
        1042 => 1014,
        19 => 1003,
        26 => 1028,
        28 => 1011,
        29 => 1012,
        5069 => 271,
        16 => 1000,
        17 => 1001,
        2950 => 2951,
        1700 => 1231,
        701 => 1022,
        700 => 1021,
        869 => 1041,
        650 => 651,
        1184 => 1185,
        1114 => 1115,
        1082 => 1182,
        1083 => 1183,
        1266 => 1270,
        1186 => 1187,
        114 => 199,
        3802 => 3807,
        829 => 1040,
        774 => 775,
        790 => 791,
        1560 => 1561,
        1562 => 1563,
        600 => 1017,
        601 => 1018,
        602 => 1019,
        603 => 1020,
        604 => 1027,
        628 => 629,
        718 => 719,
        3904 => 3905,
        3906 => 3907,
        3908 => 3909,
        3910 => 3911,
        3912 => 3913,
        3926 => 3927,
        _ => return None,
    })
}

/// The type of the array a value of type `element` is compared with, `= ANY
/// ($1)`: `text[]` for a `varchar`, which compares as text.
fn compared_array_of(element: i32) -> Option<i32> {
    array_of(if element == 1043 { TEXT } else { element })
}

#[derive(Debug, Clone, PartialEq)]
enum Tok {
    /// A name, possibly qualified: `(qualifier, name)`, unquoted as written.
    Ident(Option<String>, String),
    Param(usize),
    Op(String),
    Cast,
    Open,
    Close,
    Comma,
    /// `[` and `]`.
    Bracket,
    EndBracket,
    /// A number, by the type PostgreSQL gives it: 23, 20 or 1700.
    Num(i32),
    Other,
    /// A quoted literal, PostgreSQL's `unknown`.
    Str,
}

impl Tok {
    fn keyword(&self, kw: &str) -> bool {
        matches!(self, Tok::Ident(None, n) if n.eq_ignore_ascii_case(kw))
    }
}

fn unquote_ident(raw: &str) -> String {
    match raw.strip_prefix('"').and_then(|r| r.strip_suffix('"')) {
        Some(inner) => inner.replace("\"\"", "\""),
        None => raw.to_string(),
    }
}

fn tokenize(sql: &str) -> Vec<Tok> {
    let bytes = sql.as_bytes();
    let mut out = Vec::new();
    let mut i = 0usize;
    while i < bytes.len() {
        let c = bytes[i];
        if c.is_ascii_whitespace() {
            i += 1;
            continue;
        }
        if let Some(end) = sql_scan::skip_comment(bytes, i) {
            i = end;
            continue;
        }
        if c == b'$' && bytes.get(i + 1).is_some_and(u8::is_ascii_digit) {
            let mut j = i + 1;
            while j < bytes.len() && bytes[j].is_ascii_digit() {
                j += 1;
            }
            out.push(Tok::Param(sql[i + 1..j].parse().unwrap_or(0)));
            i = j;
            continue;
        }
        if c == b'\'' || (c == b'$' && sql_scan::dollar_tag_len(bytes, i).is_some()) {
            let quoted = c == b'\'';
            i = sql_scan::skip_quoted(bytes, i).unwrap_or(bytes.len());
            out.push(if quoted { Tok::Str } else { Tok::Other });
            continue;
        }
        if c == b'"' || c == b'_' || c.is_ascii_alphabetic() || c >= 0x80 {
            // A name, with its qualifier: `a.b`, `"A"."b"`.
            let mut parts: Vec<String> = Vec::new();
            loop {
                let start = i;
                if bytes.get(i) == Some(&b'"') {
                    i = sql_scan::quoted_end(bytes, i, b'"');
                } else {
                    while i < bytes.len() && (sql_scan::is_identifier_byte(bytes[i]) || bytes[i] == b'$') {
                        i += 1;
                    }
                }
                if i == start {
                    break;
                }
                parts.push(unquote_ident(&sql[start..i]));
                if bytes.get(i) == Some(&b'.')
                    && bytes
                        .get(i + 1)
                        .is_some_and(|b| *b == b'"' || *b == b'_' || b.is_ascii_alphabetic() || *b >= 0x80)
                {
                    i += 1;
                    continue;
                }
                break;
            }
            let name = parts.pop().unwrap_or_default();
            out.push(Tok::Ident(parts.pop(), name));
            continue;
        }
        if c.is_ascii_digit() || (c == b'.' && bytes.get(i + 1).is_some_and(u8::is_ascii_digit)) {
            let start = i;
            while i < bytes.len()
                && (bytes[i].is_ascii_alphanumeric()
                    || matches!(bytes[i], b'.' | b'_')
                    || (matches!(bytes[i], b'+' | b'-')
                        && matches!(bytes[i - 1], b'e' | b'E')
                        && bytes.get(i + 1).is_some_and(u8::is_ascii_digit)))
            {
                i += 1;
            }
            let text = &sql[start..i];
            out.push(Tok::Num(match (text.parse::<i32>(), text.parse::<i64>()) {
                (Ok(_), _) => 23,
                (_, Ok(_)) => 20,
                _ => 1700,
            }));
            continue;
        }
        match c {
            b'(' => out.push(Tok::Open),
            b'[' => out.push(Tok::Bracket),
            b']' => out.push(Tok::EndBracket),
            b')' => out.push(Tok::Close),
            b',' => out.push(Tok::Comma),
            b':' if bytes.get(i + 1) == Some(&b':') => {
                out.push(Tok::Cast);
                i += 2;
                continue;
            }
            // `days := $1` is `days => $1`.
            b':' if bytes.get(i + 1) == Some(&b'=') => {
                out.push(Tok::Op("=>".to_string()));
                i += 2;
                continue;
            }
            b'<' | b'>' | b'=' | b'!' | b'~' | b'+' | b'-' | b'*' | b'/' | b'%' | b'|' | b'&' | b'@' | b'#' | b'?' | b'^' => {
                let start = i;
                while i < bytes.len()
                    && matches!(
                        bytes[i],
                        b'<' | b'>' | b'=' | b'!' | b'~' | b'+' | b'-' | b'*' | b'/' | b'%' | b'|' | b'&' | b'@' | b'#' | b'?' | b'^'
                    )
                {
                    i += 1;
                }
                // `a=-$1`: an operator does not end in a sign unless it holds
                // one of `~ ! @ # % ^ & | ?` too.
                while i - start > 1
                    && matches!(bytes[i - 1], b'+' | b'-')
                    && !bytes[start..i].iter().any(|b| matches!(b, b'~' | b'!' | b'@' | b'#' | b'%' | b'^' | b'&' | b'|' | b'?'))
                {
                    i -= 1;
                }
                out.push(Tok::Op(sql[start..i].to_string()));
                continue;
            }
            _ => out.push(Tok::Other),
        }
        i += 1;
    }
    out
}

/// For each parameter `$1 … $count`, whether every place it stands in is
/// the whole of a value: a slot of a list or tuple, one side of a
/// comparison or of a `SET` assignment, or a side of `||` (whose operands
/// PostgreSQL resolves as text). A parameter that is an operand of any other
/// expression there (`$1 + 1`, `-$1`) is not: its type is the expression's
/// to decide, so it is not typed by the column it lands in.
fn whole_value_params(toks: &[Tok], count: usize) -> Vec<bool> {
    let mut whole = vec![true; count];
    let comparison = |t: &Tok| matches!(t, Tok::Op(op) if matches!(op.as_str(), "=" | "<>" | "!=" | "<" | ">" | "<=" | ">=" | "||" | "@>" | "<@"));
    for (i, t) in toks.iter().enumerate() {
        let Tok::Param(n) = t else { continue };
        let before = i.checked_sub(1).and_then(|j| toks.get(j));
        let after = toks.get(i + 1);
        let opens = matches!(before, None | Some(Tok::Open | Tok::Comma | Tok::Ident(..))) || before.is_some_and(comparison);
        let closes = matches!(after, None | Some(Tok::Close | Tok::Comma | Tok::Ident(..) | Tok::Cast)) || after.is_some_and(comparison);
        if !(opens && closes) {
            if let Some(w) = n.checked_sub(1).and_then(|k| whole.get_mut(k)) {
                *w = false;
            }
        }
    }
    whole
}

/// The type Bind gives an untyped parameter whose text looks like a number,
/// for each of `$1 … $count`, and 0 for one left the bare number it looks
/// like (`pg_params::push_text_param_literal`).
///
/// PostgreSQL reads an untyped value as the type of what it stands beside,
/// as it does a quoted literal. A bare number is that for a number's column
/// (and what a key look-up and an arithmetic operand are read from), and for
/// nothing else: `iv = $1` bound to `0` compared an interval with an integer,
/// and `r = $1` a `real` in double precision, where 41.4369 is not equal to
/// itself.
///
/// Only where every place it stands in names the type for certain: beside a
/// lone column or a cast, never beside an expression of one (`d - e = $1` is
/// a number of days, not a date).
pub(super) fn literal_types(database: &Database, sql: &str, count: usize) -> Box<[i32]> {
    let mut placed = infer_where_placed(database, sql, &[]);
    let toks = tokenize(sql);
    let whole = whole_value_params(&toks, count);
    let encl = enclosing(&toks);
    let values_at = toks
        .first()
        .filter(|t| t.keyword("INSERT"))
        .and_then(|_| toks.iter().position(|t| t.keyword("VALUES")));
    let rel = relations(&toks);
    let context = Context { database, toks: &toks, rel: &rel, scratch: &[], declared: &[] };
    let mut certain: Vec<Option<Certain>> = vec![None; count];
    for (i, t) in toks.iter().enumerate() {
        let Tok::Param(n) = t else { continue };
        crate::core::cancel::text_read(toks.len());
        // `$1 IS NULL` takes any type: `r = $1 OR $1 IS NULL`.
        if is_null_test(&toks, i) {
            continue;
        }
        let Some(slot) = n.checked_sub(1).and_then(|k| certain.get_mut(k)) else { continue };
        let here = match cast_call_type(&toks, i) {
            Some(oid) => {
                if let Some(place) = placed.get_mut(*n - 1).filter(|p| p.is_none()) {
                    *place = oid;
                }
                Certain::Cast
            }
            None => match context.literal_beside(i) {
                Some(oid) => {
                    // (A boolean's text is quoted, and so typed text.)
                    if let Some(place) = placed.get_mut(*n - 1).filter(|p| matches!(p, None | Some(16))) {
                        *place = Some(oid);
                    }
                    Certain::Cast
                }
                None => match certain_type(&toks, &encl, values_at, i) {
                    // One of several values of a type, or beside an expression
                    // that says its own: `nullif(d, $1)`, `max(d) = $1`.
                    Certain::No if matches!(context.parameter(i), Some((oid, Place::Value)) if placed.get(*n - 1) == Some(&Some(oid))) => {
                        Certain::Item
                    }
                    certain => certain,
                },
            },
        };
        *slot = Some(slot.map_or(here, |so_far| so_far.min(here)));
    }
    (0..count)
        .map(|k| {
            let whole = whole.get(k).copied().unwrap_or(false);
            let certain = certain[k].unwrap_or(Certain::No);
            match placed.get(k).copied().flatten() {
                // Only where the parameter is the slot's whole value: an
                // operand of an expression there (`$1 + 1`, `-$1`) is the
                // expression's to type, and typed text it made `'007' + 1`
                // refuse where base and PostgreSQL store 8.
                Some(25 | 1042 | 1043 | 19) if whole || certain == Certain::Cast => TEXT,
                // A number, a boolean (`1` is true) and `money`.
                Some(16 | 20 | 21 | 23 | 26 | 701 | 790 | 1700) | None => 0,
                // Written `'…'::real`, which an assignment has no need of.
                Some(700) if whole && certain == Certain::Compared => 700,
                Some(700) => 0,
                Some(oid) if crate::pg_params::array_element_oid(oid).is_some() => 0,
                Some(oid) if certain == Certain::Cast || (whole && certain != Certain::No) => oid,
                Some(_) => 0,
            }
        })
        .collect()
}

/// Whether the parameter at token `i` is only tested for NULL there.
fn is_null_test(toks: &[Tok], i: usize) -> bool {
    let word = |k: usize, w: &str| toks.get(i + k).is_some_and(|t| t.keyword(w));
    word(1, "IS") && (word(2, "NULL") || (word(2, "NOT") && word(3, "NULL")))
}

/// The type `CAST($n AS type)` names for the parameter at token `i`, as
/// `$n::type` does; `Some(None)` for a cast to a type not known here. As a
/// bare number, `CAST($1 AS bit(8))` bound to `101` was the bits of 101, and
/// `CAST($1 AS text)` bound to `007` was `7`.
fn cast_call_type(toks: &[Tok], i: usize) -> Option<Option<i32>> {
    let cast = i >= 2 && toks[i - 1] == Tok::Open && toks[i - 2].keyword("CAST");
    if !(cast && toks.get(i + 1).is_some_and(|t| t.keyword("AS"))) {
        return None;
    }
    Some(type_at(toks, i + 2))
}

/// The OID of the type written at token `at`, all of its name read
/// (`double precision`, `timestamp(3) with time zone`, `int[]`). An array of
/// a type not known here is `text[]`: a client can send that, and it is read
/// as the cast's.
fn type_at(toks: &[Tok], at: usize) -> Option<i32> {
    let Some(Tok::Ident(_, name)) = toks.get(at) else { return None };
    let word = |k: usize, w: &str| toks.get(k).is_some_and(|t| t.keyword(w));
    let mut end = at + 1;
    let mut element = cast_oid(name, false);
    if name.eq_ignore_ascii_case("double") && word(end, "PRECISION") {
        element = Some(701);
        end += 1;
    } else if word(end, "VARYING") {
        element = Some(if name.eq_ignore_ascii_case("bit") { 1562 } else { 1043 });
        end += 1;
    }
    if toks.get(end) == Some(&Tok::Open) {
        end = close_after(toks, end)? + 1;
    }
    if word(end, "WITH") && word(end + 1, "TIME") {
        element = match element {
            Some(1114) => Some(1184),
            Some(1083) => Some(1266),
            other => other,
        };
        end += 3;
    } else if word(end, "WITHOUT") && word(end + 1, "TIME") {
        end += 3;
    }
    if matches!(toks.get(end), Some(Tok::Bracket)) || word(end, "ARRAY") {
        return Some(element.and_then(array_of).unwrap_or(1009));
    }
    element
}

/// How a parameter's place says its type ([`literal_types`]), the least
/// certain first.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Certain {
    No,
    /// A value for a column, an item of an `IN` list, or beside
    /// `coalesce(column, …)`.
    Item,
    /// Compared with a lone column or a cast.
    Compared,
    /// Under a cast of its own.
    Cast,
}

/// What the place of the parameter at token `i` says of its type.
fn certain_type(toks: &[Tok], encl: &[(usize, usize)], values_at: Option<usize>, i: usize) -> Certain {
    if toks.get(i + 1) == Some(&Tok::Cast) {
        return Certain::Cast;
    }
    let (lo, hi) = around(toks, i);
    // The operand ending at `end`.
    let left = |end: usize| match toks.get(end) {
        Some(Tok::Ident(..)) if end == 0 || matches!(toks[end - 1], Tok::Open | Tok::Comma | Tok::Ident(..)) => Certain::Compared,
        _ => match operand_type_before(toks, end) {
            Some(Operand::Type(_)) => Certain::Compared,
            Some(Operand::ColumnAt(_)) => Certain::Item,
            None => Certain::No,
        },
    };
    if let Some(end) = compared_before(toks, lo) {
        let found = left(end);
        // `SET column = $1` assigns.
        return if found == Certain::Compared && is_assigned(toks, encl, lo) { Certain::Item } else { found };
    }
    if let Some(at) = compared_after(toks, hi) {
        let mut end = at + 1;
        if toks.get(end) == Some(&Tok::Cast) {
            end += 2;
        }
        let lone = matches!(toks.get(at), Some(Tok::Ident(..)))
            && !matches!(toks.get(end), Some(Tok::Op(_) | Tok::Cast | Tok::Other | Tok::Bracket | Tok::Open));
        return if lone { Certain::Compared } else { Certain::No };
    }
    if let Some(at) = between_column(toks, i) {
        return left(at);
    }
    if let Some(at) = in_list_column(toks, i) {
        return left(at).min(Certain::Item);
    }
    let in_a_tuple = values_at.is_some_and(|v| v < i)
        && matches!(i.checked_sub(1).and_then(|j| toks.get(j)), Some(Tok::Open | Tok::Comma))
        && matches!(toks.get(i + 1), Some(Tok::Close | Tok::Comma));
    if in_a_tuple { Certain::Item } else { Certain::No }
}

/// Whether the `=` before token `at` assigns to a column: nothing but other
/// assignments between it and a `SET`.
fn is_assigned(toks: &[Tok], encl: &[(usize, usize)], at: usize) -> bool {
    let scope = encl.get(at);
    for j in (0..at).rev().filter(|&j| encl.get(j) == scope) {
        if toks[j].keyword("SET") {
            return true;
        }
        if ["WHERE", "ON", "HAVING", "SELECT", "WHEN", "THEN", "ELSE", "AND", "OR", "NOT", "RETURNING"].iter().any(|w| toks[j].keyword(w)) {
            return false;
        }
    }
    false
}

/// The parentheses a parameter at `i` stands alone in, `(i, i)` for none: it
/// stands where they do, `SET v = ($1)`, `WHERE v = (($1))` (not a call's
/// argument, `f($1)`).
fn around(toks: &[Tok], i: usize) -> (usize, usize) {
    let (mut lo, mut hi) = (i, i);
    while lo > 0
        && toks.get(lo - 1) == Some(&Tok::Open)
        && toks.get(hi + 1) == Some(&Tok::Close)
        && !(lo >= 2 && matches!(toks[lo - 2], Tok::Ident(..)) && !is_comparison(&toks[lo - 2]) && !toks[lo - 2].keyword("FROM"))
    {
        lo -= 1;
        hi += 1;
    }
    (lo, hi)
}

/// Whether `t` is a comparison operator PostgreSQL resolves an unknown
/// literal beside.
fn compares(t: &Tok) -> bool {
    matches!(t, Tok::Op(op) if matches!(op.as_str(), "=" | "<>" | "!=" | "<" | ">" | "<=" | ">="))
}

/// The last token of the operand compared with what starts at `lo`:
/// `x = $1`, `x IS [NOT] DISTINCT FROM $1`.
fn compared_before(toks: &[Tok], lo: usize) -> Option<usize> {
    let before = |k: usize| lo.checked_sub(k).and_then(|j| toks.get(j));
    if before(1).is_some_and(compares) {
        return lo.checked_sub(2);
    }
    distinct_before(toks, lo)
}

/// [`compared_before`] for `x IS [NOT] DISTINCT FROM $1` alone.
fn distinct_before(toks: &[Tok], lo: usize) -> Option<usize> {
    let word = |k: usize, w: &str| lo.checked_sub(k).and_then(|j| toks.get(j)).is_some_and(|t| t.keyword(w));
    if !(word(1, "FROM") && word(2, "DISTINCT")) {
        return None;
    }
    let is = if word(3, "NOT") { 4 } else { 3 };
    if word(is, "IS") { lo.checked_sub(is + 1) } else { None }
}

/// The first token of the operand compared with what ends at `hi`:
/// `$1 = x`, `$1 IS [NOT] DISTINCT FROM x`.
fn compared_after(toks: &[Tok], hi: usize) -> Option<usize> {
    if toks.get(hi + 1).is_some_and(compares) {
        return Some(hi + 2);
    }
    let word = |k: usize, w: &str| toks.get(hi + k).is_some_and(|t| t.keyword(w));
    let distinct = if word(2, "NOT") { 3 } else { 2 };
    (word(1, "IS") && word(distinct, "DISTINCT") && word(distinct + 1, "FROM")).then_some(hi + distinct + 2)
}

/// The token before the `[NOT] BETWEEN` whose bound the parameter at `i` is.
fn between_column(toks: &[Tok], i: usize) -> Option<usize> {
    let word = |k: usize, w: &str| i.checked_sub(k).and_then(|j| toks.get(j)).is_some_and(|t| t.keyword(w));
    let between = if word(1, "BETWEEN") {
        1
    } else if word(1, "AND") && word(3, "BETWEEN") {
        3
    } else {
        return None;
    };
    i.checked_sub(if word(between + 1, "NOT") { between + 2 } else { between + 1 })
}

/// The token before the `[NOT] IN` whose list the parameter at `i` is in.
fn in_list_column(toks: &[Tok], i: usize) -> Option<usize> {
    let mut k = i;
    while k > 0 && matches!(toks[k - 1], Tok::Param(_) | Tok::Comma | Tok::Other | Tok::Num(_) | Tok::Str) {
        k -= 1;
    }
    if !(k >= 2 && toks[k - 1] == Tok::Open && toks[k - 2].keyword("IN")) {
        return None;
    }
    k.checked_sub(if k >= 3 && toks[k - 3].keyword("NOT") { 4 } else { 3 })
}

/// The OID a cast's type name stands for, `None` when it is not one of these.
fn cast_oid(name: &str, array: bool) -> Option<i32> {
    // `$1::oid[]`, which drivers send catalogue lookups with.
    if array && name.eq_ignore_ascii_case("oid") {
        return Some(1028);
    }
    let base = match name.to_ascii_lowercase().as_str() {
        "int" | "int4" | "integer" => 23,
        "int8" | "bigint" => 20,
        "int2" | "smallint" => 21,
        "text" => 25,
        "varchar" => 1043,
        "char" | "character" | "bpchar" => 1042,
        "name" => 19,
        "oid" => 26,
        "xid" => 28,
        "cid" => 29,
        "xid8" => 5069,
        "regclass" => 2205,
        "regtype" => 2206,
        "regproc" => 24,
        "regprocedure" => 2202,
        "regnamespace" => 4089,
        "regrole" => 4096,
        "bool" | "boolean" => 16,
        "uuid" => 2950,
        "numeric" | "decimal" => 1700,
        "float8" => 701,
        "float4" | "real" => 700,
        "timestamptz" => 1184,
        "timestamp" => 1114,
        "json" => 114,
        "jsonb" => 3802,
        "bytea" => 17,
        "date" => 1082,
        "time" => 1083,
        "timetz" => 1266,
        "interval" => 1186,
        "inet" => 869,
        "cidr" => 650,
        "macaddr" => 829,
        "macaddr8" => 774,
        "money" => 790,
        "bit" => 1560,
        "varbit" => 1562,
        "point" => 600,
        "lseg" => 601,
        "path" => 602,
        "box" => 603,
        "polygon" => 604,
        "line" => 628,
        "circle" => 718,
        "int4range" => 3904,
        "int8range" => 3926,
        "numrange" => 3906,
        "tsrange" => 3908,
        "tstzrange" => 3910,
        "daterange" => 3912,
        "tsvector" => 3614,
        _ => return None,
    };
    if !array {
        return Some(base);
    }
    array_of(base)
}

fn is_comparison(t: &Tok) -> bool {
    match t {
        Tok::Op(op) => matches!(
            op.as_str(),
            "=" | "<>" | "!=" | "<" | ">" | "<=" | ">=" | "+" | "-" | "*" | "/" | "%" | "~~" | "!~~"
        ),
        other => other.keyword("LIKE") || other.keyword("ILIKE"),
    }
}

const RESERVED: &[&str] = &[
    "WHERE", "SET", "VALUES", "ON", "JOIN", "INNER", "LEFT", "RIGHT", "FULL", "CROSS", "GROUP",
    "ORDER", "LIMIT", "OFFSET", "RETURNING", "USING", "AS", "SELECT", "FROM", "AND", "OR", "NOT",
    "DEFAULT", "UNION", "HAVING", "FOR", "OUTER", "NATURAL",
];

/// The columns of a relation that exists only for one statement — a CTE, or
/// a derived table under its alias — as `(relation, [(column, oid)])`. They
/// are resolved by the describe path (`pgwire::param_scratch_relations`),
/// which types each body without running it.
pub(super) type Scratch = [(String, Vec<(String, i32)>)];

struct Relation {
    /// The table, CTE or derived table's name (an alias for a derived table).
    name: String,
    /// The parentheses the relation is introduced in, as token indices
    /// `(open, close)`; the whole statement for one at its top level.
    scope: (usize, usize),
}

struct Relations {
    /// Each relation by its name and by its alias.
    by_name: HashMap<String, String>,
    /// The relations, in the order they appear.
    tables: Vec<Relation>,
    /// For each token, the parentheses that enclose it.
    enclosing: Vec<(usize, usize)>,
    /// The columns of each function in a `FROM` ([`function_columns`]), by
    /// the name it goes by there.
    functions: HashMap<String, Vec<(String, i32)>>,
}

/// The columns a set-returning function in a `FROM` gives, as PostgreSQL
/// declares them: `value`, `key` and `value`, or one column named for the
/// function. `None` for one whose columns depend on its arguments
/// (`generate_series`, `unnest`, the record functions).
///
/// `e.value = $1` over `jsonb_array_elements_text(t.doc) AS e(value)` named
/// no table's column, so `$1` had no type and a value that looked like a
/// number was inlined as one: `text = integer` (42883), where PostgreSQL
/// reads the parameter as the text it is compared with.
fn function_columns(name: &str) -> Option<Vec<(String, i32)>> {
    const JSON: i32 = 114;
    const JSONB: i32 = 3802;
    let lower = name.to_ascii_lowercase();
    let col = |n: &str, oid: i32| (n.to_string(), oid);
    Some(match lower.as_str() {
        "jsonb_array_elements_text" | "json_array_elements_text" => vec![col("value", TEXT)],
        "jsonb_array_elements" => vec![col("value", JSONB)],
        "json_array_elements" => vec![col("value", JSON)],
        "jsonb_each_text" | "json_each_text" => vec![col("key", TEXT), col("value", TEXT)],
        "jsonb_each" => vec![col("key", TEXT), col("value", JSONB)],
        "json_each" => vec![col("key", TEXT), col("value", JSON)],
        "jsonb_object_keys" | "json_object_keys" => vec![col(&lower, TEXT)],
        "regexp_split_to_table" | "string_to_table" => vec![col(&lower, TEXT)],
        "regexp_matches" => vec![col(&lower, 1009)],
        "jsonb_path_query" => vec![col(&lower, JSONB)],
        _ => return None,
    })
}

impl Relations {
    /// The relations an unqualified column at token `at` may belong to, the
    /// nearest first: those introduced in the parentheses around it, the
    /// innermost first, and then every other one in the order written.
    ///
    /// In order of appearance alone, a CTE's body came first, so in `WITH c
    /// AS (SELECT count(*) AS id FROM t …) SELECT … FROM c WHERE id = $1` the
    /// parameter was typed by `t.id`, not by the `bigint` it is compared with.
    fn candidates(&self, at: Option<usize>) -> Vec<&str> {
        let Some(scope_of_column) = at.and_then(|k| self.enclosing.get(k)) else {
            return self.tables.iter().map(|r| r.name.as_str()).collect();
        };
        let contains = |r: &Relation| r.scope.0 <= scope_of_column.0 && scope_of_column.1 <= r.scope.1;
        let mut near: Vec<&Relation> = self.tables.iter().filter(|r| contains(r)).collect();
        near.sort_by_key(|r| r.scope.1 - r.scope.0);
        near.iter()
            .map(|r| r.name.as_str())
            .chain(self.tables.iter().filter(|r| !contains(r)).map(|r| r.name.as_str()))
            .collect()
    }
}

/// For each token, the `(open, close)` of the parentheses or square brackets
/// around it, or `(0, len)` at the top level.
fn enclosing(toks: &[Tok]) -> Vec<(usize, usize)> {
    let top = (0usize, toks.len());
    let mut close_of = vec![toks.len(); toks.len()];
    let mut stack: Vec<usize> = Vec::new();
    for (k, t) in toks.iter().enumerate() {
        match t {
            Tok::Open | Tok::Bracket => stack.push(k),
            Tok::Close | Tok::EndBracket => {
                if let Some(open) = stack.pop() {
                    close_of[open] = k;
                }
            }
            _ => {}
        }
    }
    let mut out = Vec::with_capacity(toks.len());
    let mut stack: Vec<usize> = Vec::new();
    for (k, t) in toks.iter().enumerate() {
        if matches!(t, Tok::Close | Tok::EndBracket) {
            stack.pop();
        }
        out.push(stack.last().map_or(top, |&open| (open, close_of[open])));
        if matches!(t, Tok::Open | Tok::Bracket) {
            stack.push(k);
        }
    }
    out
}

fn relations(toks: &[Tok]) -> Relations {
    let enclosing = enclosing(toks);
    let mut rel = Relations {
        by_name: HashMap::new(),
        tables: Vec::new(),
        enclosing,
        functions: HashMap::new(),
    };
    for (i, t) in toks.iter().enumerate() {
        let introduces = ["FROM", "JOIN", "UPDATE", "INTO", "USING"]
            .iter()
            .any(|kw| t.keyword(kw));
        // `FROM t, f(t.doc) AS e`, `, LATERAL f(…)`: a function after a comma.
        let function_after = (*t == Tok::Comma || t.keyword("LATERAL"))
            && matches!(toks.get(i + 1), Some(Tok::Ident(None, f)) if function_columns(f).is_some())
            && toks.get(i + 2) == Some(&Tok::Open);
        if !introduces && !function_after {
            continue;
        }
        let scope = rel.enclosing[i];
        // `FROM (SELECT …) d`: the derived table goes by its alias.
        if toks.get(i + 1) == Some(&Tok::Open) {
            let Some(close) = close_after(toks, i + 1) else { continue };
            let mut k = close + 1;
            if toks.get(k).is_some_and(|t| t.keyword("AS")) {
                k += 1;
            }
            if let Some(Tok::Ident(None, alias)) = toks.get(k) {
                if !RESERVED.iter().any(|r| alias.eq_ignore_ascii_case(r)) {
                    rel.tables.push(Relation { name: alias.clone(), scope });
                    rel.by_name.insert(alias.to_ascii_lowercase(), alias.clone());
                }
            }
            continue;
        }
        let Some(Tok::Ident(_, table)) = toks.get(i + 1) else {
            continue;
        };
        // `FROM f(args) [WITH ORDINALITY] [AS] alias [(columns)]`: a
        // function, by its alias (its own name without one), its columns
        // renamed in order by the list.
        if toks.get(i + 2) == Some(&Tok::Open) {
            if let (Some(mut columns), Some(close)) = (function_columns(table), close_after(toks, i + 2)) {
                let mut k = close + 1;
                if toks.get(k).is_some_and(|t| t.keyword("WITH")) && toks.get(k + 1).is_some_and(|t| t.keyword("ORDINALITY")) {
                    columns.push(("ordinality".to_string(), INT8));
                    k += 2;
                }
                if toks.get(k).is_some_and(|t| t.keyword("AS")) {
                    k += 1;
                }
                let mut name = table.clone();
                if let Some(Tok::Ident(None, alias)) = toks.get(k) {
                    if !RESERVED.iter().any(|r| alias.eq_ignore_ascii_case(r)) {
                        // One unnamed column goes by the alias.
                        if columns.len() == 1 && columns[0].0.eq_ignore_ascii_case(table) {
                            columns[0].0 = alias.clone();
                        }
                        name = alias.clone();
                        if toks.get(k + 1) == Some(&Tok::Open) {
                            if let Some(list_close) = close_after(toks, k + 1) {
                                let renamed = toks[k + 2..list_close].iter().filter_map(|t| match t {
                                    Tok::Ident(None, c) => Some(c.clone()),
                                    _ => None,
                                });
                                for (column, new) in columns.iter_mut().zip(renamed) {
                                    column.0 = new;
                                }
                            }
                        }
                    }
                }
                rel.tables.push(Relation { name: name.clone(), scope });
                rel.by_name.insert(name.to_ascii_lowercase(), name.clone());
                rel.functions.insert(name.to_ascii_lowercase(), columns);
                continue;
            }
        }
        rel.tables.push(Relation { name: table.clone(), scope });
        rel.by_name.insert(table.to_ascii_lowercase(), table.clone());
        let mut k = i + 2;
        if toks.get(k).is_some_and(|t| t.keyword("AS")) {
            k += 1;
        }
        if let Some(Tok::Ident(None, alias)) = toks.get(k) {
            if !RESERVED.iter().any(|r| alias.eq_ignore_ascii_case(r)) {
                rel.by_name.insert(alias.to_ascii_lowercase(), table.clone());
            }
        }
    }
    rel
}

/// The `)` matching the `(` at `open`.
fn close_after(toks: &[Tok], open: usize) -> Option<usize> {
    let mut depth = 0usize;
    for (k, t) in toks.iter().enumerate().skip(open) {
        match t {
            Tok::Open => depth += 1,
            Tok::Close => {
                depth -= 1;
                if depth == 0 {
                    return Some(k);
                }
            }
            _ => {}
        }
    }
    None
}

/// The OID a column is advertised as, if `(qualifier, name)` names one.
/// `at` is the column's token, which decides the nearest relations for an
/// unqualified name. A statement's own relations (`scratch`) shadow tables
/// of the same name, as a CTE does.
fn column_oid(
    database: &Database,
    rel: &Relations,
    scratch: &Scratch,
    qualifier: Option<&str>,
    name: &str,
    at: Option<usize>,
) -> Option<i32> {
    let candidates: Vec<&str> = match qualifier {
        Some(q) => vec![rel.by_name.get(&q.to_ascii_lowercase())?.as_str()],
        None => rel.candidates(at),
    };
    for table in candidates {
        if let Some(columns) = rel.functions.get(&table.to_ascii_lowercase()) {
            match columns.iter().find(|(c, _)| c.eq_ignore_ascii_case(name)) {
                Some((_, oid)) => return Some(*oid),
                None => continue,
            }
        }
        if let Some((_, columns)) = scratch.iter().find(|(n, _)| n.eq_ignore_ascii_case(table)) {
            match columns.iter().find(|(c, _)| c.eq_ignore_ascii_case(name)) {
                Some((_, oid)) => return Some(*oid),
                None => continue,
            }
        }
        let Some(t) = database.schema_view(table) else {
            continue;
        };
        let schema = t.schema();
        if let Some(field) = schema.fields.iter().find(|f| {
            !f.is_deleted
                && !crate::core::rql::nullable::is_hidden(&f.name)
                && f.name.eq_ignore_ascii_case(name)
        }) {
            // An `oid` is a `bigint` here.
            // So is a `regclass`, and a value sent as text is a name.
            if let Some(oid) = crate::core::rql::type_modifier::catalogue_type_of(field).filter(|oid| !matches!(oid, 18 | 19)) {
                return Some(oid as i32);
            }
            let ty: DbType = super::reported_type_of(field, &schema.json_columns);
            return Some(ty.pg_oid() as i32);
        }
    }
    None
}

fn column_at(database: &Database, rel: &Relations, scratch: &Scratch, toks: &[Tok], at: Option<usize>) -> Option<i32> {
    match toks.get(at?)? {
        Tok::Ident(q, name) => column_oid(database, rel, scratch, q.as_deref(), name, at),
        _ => None,
    }
}

/// The type of the element `col[i]`, `col[i][j]` or `col[lo:hi]` whose last
/// bracket is at `end`.
fn element_before(database: &Database, rel: &Relations, scratch: &Scratch, toks: &[Tok], end: usize) -> Option<i32> {
    let mut at = end;
    let mut slice = false;
    while toks.get(at) == Some(&Tok::EndBracket) {
        let mut depth = 0usize;
        loop {
            match toks.get(at)? {
                Tok::EndBracket | Tok::Close => depth += 1,
                Tok::Bracket | Tok::Open => depth -= 1,
                // (A `:`: no other mark is met inside a subscript.)
                Tok::Other if depth == 1 => slice = true,
                _ => {}
            }
            if depth == 0 {
                break;
            }
            at = at.checked_sub(1)?;
        }
        at = at.checked_sub(1)?;
    }
    // Of a larger expression (`1 + a[1] = $1`), not this one's type.
    if at.checked_sub(1).and_then(|k| toks.get(k)).is_some_and(|t| matches!(t, Tok::Op(_) | Tok::Cast)) {
        return None;
    }
    let oid = column_at(database, rel, scratch, toks, Some(at))?;
    match crate::pg_params::array_element_oid(oid) {
        _ if oid == 3802 => Some(oid),
        Some(element) => Some(if slice { oid } else { element }),
        None => None,
    }
}

/// One OID per parameter `$1 … $N`, `N` being the larger of the highest
/// placeholder and the number declared. See the module documentation.
pub(super) fn infer(database: &Database, sql: &str, declared: &[i32], scratch: &Scratch) -> Vec<i32> {
    let mut placed = infer_placed(database, sql, declared, scratch);
    if placed.iter().any(Option::is_none) && crate::core::rql::functions::has_functions(database) {
        routine_arguments(database, sql, &mut placed);
    }
    placed
        .into_iter()
        .map(|o| o.unwrap_or(TEXT))
        .collect()
}

/// The types of the parameters of `placed` not known yet that are arguments of
/// a routine of the database's own. Told `text`, a client that encodes each
/// value as the type it is told (asyncpg) refused a number for an `int`.
fn routine_arguments(database: &Database, sql: &str, placed: &mut [Option<i32>]) {
    let toks = tokenize(sql);
    let encl = enclosing(&toks);
    for (at, t) in toks.iter().enumerate() {
        let Tok::Param(n) = t else { continue };
        let Some(slot) = n.checked_sub(1).and_then(|n| placed.get_mut(n)).filter(|slot| slot.is_none()) else { continue };
        *slot = routine_argument(database, &toks, &encl, at).and_then(|oid| i32::try_from(oid).ok()).filter(|oid| decodable(*oid));
    }
}

/// The type of the parameter at `at` when it is a whole argument of one.
fn routine_argument(database: &Database, toks: &[Tok], encl: &[(usize, usize)], at: usize) -> Option<i64> {
    let (open, close) = *encl.get(at)?;
    if close >= toks.len() || toks.get(open) != Some(&Tok::Open) || !matches!(toks.get(at + 1)?, Tok::Comma | Tok::Close) {
        return None;
    }
    let Tok::Ident(_, name) = toks.get(open.checked_sub(1)?)? else { return None };
    let (label, array) = match toks.get(at.checked_sub(1)?)? {
        Tok::Open | Tok::Comma => (None, false),
        Tok::Op(op) if op == "=>" => match toks.get(at.checked_sub(2)?)? {
            Tok::Ident(None, label) => (Some(label.to_ascii_lowercase()), false),
            _ => return None,
        },
        t if t.keyword("VARIADIC") => (None, true),
        _ => return None,
    };
    crate::core::cancel::text_read(close - open);
    let commas = |to: usize| (open + 1..to).filter(|&j| toks[j] == Tok::Comma && encl.get(j) == Some(&(open, close))).count();
    database.functions.argument_oid(&name.to_ascii_lowercase(), commas(close) + 1, commas(at), label.as_deref(), array)
}

/// [`infer`] without its fallback: `None` for a parameter whose position
/// says nothing (an operand of arithmetic, a function argument), where
/// [`infer`] answers `text`.
pub(super) fn infer_where_placed(database: &Database, sql: &str, declared: &[i32]) -> Vec<Option<i32>> {
    infer_placed(database, sql, declared, &[])
}

fn infer_placed(database: &Database, sql: &str, declared: &[i32], scratch: &Scratch) -> Vec<Option<i32>> {
    let toks = tokenize(sql);
    let highest = toks
        .iter()
        .filter_map(|t| match t {
            Tok::Param(n) => Some(*n),
            _ => None,
        })
        .max()
        .unwrap_or(0);
    let count = highest.max(declared.len());
    let mut oids: Vec<Option<i32>> = (0..count)
        .map(|i| declared.get(i).copied().filter(|o| *o != 0))
        .collect();
    // An `INSERT` within the statement (`WITH x AS (INSERT …)`, `WITH … INSERT
    // …`) by itself first: its rows are read by its own columns.
    for at in (1..toks.len()).filter(|i| toks[*i].keyword("INSERT") && toks.get(i + 1).is_some_and(|t| t.keyword("INTO"))) {
        let mut depth = 0usize;
        let inside = toks[at..].iter().take_while(|t| {
            match t {
                Tok::Open => depth += 1,
                Tok::Close if depth == 0 => return false,
                Tok::Close => depth -= 1,
                _ => {}
            }
            true
        });
        let inside: Vec<Tok> = inside.cloned().collect();
        oids = infer_tokens(database, &inside, declared, scratch, oids);
    }
    infer_tokens(database, &toks, declared, scratch, oids)
}

/// [`infer_placed`] of the statement `toks`, for those of `oids` not known.
fn infer_tokens(database: &Database, toks: &[Tok], declared: &[i32], scratch: &Scratch, mut oids: Vec<Option<i32>>) -> Vec<Option<i32>> {
    if oids.iter().all(Option::is_some) {
        return oids;
    }

    let rel = relations(toks);
    let insert_columns = insert_columns(database, toks);

    let set = |n: usize, oid: Option<i32>, oids: &mut Vec<Option<i32>>| {
        if n == 0 || n > oids.len() || oids[n - 1].is_some() {
            return;
        }
        if let Some(oid) = oid {
            oids[n - 1] = Some(if decodable(oid) { oid } else { TEXT });
        }
    };

    // INSERT … (cols) VALUES (…), (…): by position at the top of each tuple,
    // or alone in parentheses there (`(($1))`).
    if let Some((columns, values_at)) = &insert_columns {
        let mut depth = 0usize;
        let mut position = 0usize;
        // The slot's one parameter, while it holds nothing but it and
        // parentheses; `Err` once it holds anything else.
        let mut alone: Result<Option<usize>, ()> = Ok(None);
        let place = |alone: Result<Option<usize>, ()>, position: usize, oids: &mut Vec<Option<i32>>| {
            if let Ok(Some(n)) = alone {
                let oid = columns.get(position).and_then(|c| written_oid(database, &rel, scratch, c));
                set(n, oid, oids);
            }
        };
        for t in &toks[*values_at..] {
            match t {
                Tok::Open => {
                    depth += 1;
                    if depth == 1 {
                        position = 0;
                        alone = Ok(None);
                    }
                }
                Tok::Close => {
                    if depth == 1 {
                        place(alone, position, &mut oids);
                        alone = Err(());
                    }
                    depth = depth.saturating_sub(1);
                }
                Tok::Comma if depth == 1 => {
                    place(alone, position, &mut oids);
                    alone = Ok(None);
                    position += 1;
                }
                Tok::Param(n) if depth == 1 => {
                    let oid = columns
                        .get(position)
                        .and_then(|c| written_oid(database, &rel, scratch, c));
                    set(*n, oid, &mut oids);
                    alone = Err(());
                }
                Tok::Param(n) if depth > 1 => {
                    alone = match alone {
                        Ok(None) => Ok(Some(*n)),
                        _ => Err(()),
                    };
                }
                t if depth == 0 && (t.keyword("RETURNING") || t.keyword("ON")) => break,
                _ => {
                    if depth >= 1 {
                        alone = Err(());
                    }
                }
            }
        }
    }

    let encl = enclosing(toks);
    let context = Context { database, toks: toks, rel: &rel, scratch, declared };
    for (i, t) in toks.iter().enumerate() {
        let Tok::Param(n) = t else { continue };
        let n = *n;
        // Declared, or known from an earlier place.
        if n == 0 || oids.get(n - 1).is_none_or(Option::is_some) {
            continue;
        }
        let prev = |k: usize| i.checked_sub(k).and_then(|j| toks.get(j));

        // `$n::type` — the cast is what the client asked for.
        if toks.get(i + 1) == Some(&Tok::Cast) {
            if matches!(toks.get(i + 2), Some(Tok::Ident(..))) {
                set(n, type_at(toks, i + 2), &mut oids);
                continue;
            }
        }
        // `CAST($n AS type)`.
        if let Some(Some(oid)) = cast_call_type(toks, i) {
            set(n, Some(oid), &mut oids);
            continue;
        }
        // LIMIT / OFFSET.
        if prev(1).is_some_and(|p| p.keyword("LIMIT") || p.keyword("OFFSET")) {
            set(n, Some(INT8), &mut oids);
            continue;
        }
        // The one argument of the `pg_sleep` family: `pg_sleep($1)` is
        // seconds as `float8`, `pg_sleep_for($1)` an `interval`,
        // `pg_sleep_until($1)` a `timestamptz`, as PostgreSQL declares them.
        if prev(1) == Some(&Tok::Open) && toks.get(i + 1) == Some(&Tok::Close) {
            if let Some(Tok::Ident(None, f)) = prev(2) {
                let oid = match f.to_ascii_lowercase().as_str() {
                    "pg_sleep" => Some(701),
                    "pg_sleep_for" => Some(1186),
                    "pg_sleep_until" => Some(1184),
                    _ => None,
                };
                if oid.is_some() {
                    set(n, oid, &mut oids);
                    continue;
                }
            }
        }
        // A whole argument of `make_interval`: `secs` (named, or the seventh
        // by position) is `float8`, the rest `int4`, as PostgreSQL declares
        // them. n8n's outbox drain binds `make_interval(secs => $1)`; told
        // `text`, a client that types its binds (tokio-postgres, JDBC,
        // Npgsql) refused to send a number.
        if let Some(oid) = make_interval_arg(toks, &encl, i).or_else(|| set_config_arg(toks, &encl, i)) {
            set(n, Some(oid), &mut oids);
            continue;
        }
        // By the type of the expression it stands beside, or of its fellows.
        if let Some((oid, _)) = context.parameter(i) {
            set(n, Some(oid), &mut oids);
            continue;
        }
        // `col <op> ANY($n)` (`ALL`, `SOME`): an array of the column's type,
        // as PostgreSQL resolves it. Told `text`, a client that types its
        // binds (tokio-postgres) refused to send the array.
        if prev(1) == Some(&Tok::Open)
            && toks.get(i + 1) == Some(&Tok::Close)
            && prev(2).is_some_and(|p| p.keyword("ANY") || p.keyword("ALL") || p.keyword("SOME"))
            && prev(3).is_some_and(is_comparison)
        {
            let element = column_at(database, &rel, scratch, toks, i.checked_sub(4));
            let array = element.and_then(compared_array_of);
            if array.is_some() {
                set(n, array, &mut oids);
                continue;
            }
        }
        // A parameter alone in parentheses stands where they do:
        // `SET v = ($1)`, `WHERE v = (($1))` (not a call's argument, `f($1)`).
        let (lo, hi) = around(toks, i);
        let before = |k: usize| lo.checked_sub(k).and_then(|j| toks.get(j));
        // `col <op> $n`, `col NOT LIKE $n`.
        if before(1).is_some_and(is_comparison) {
            let col = if before(2).is_some_and(|p| p.keyword("NOT")) { lo.checked_sub(3) } else { lo.checked_sub(2) };
            if let Some(oid) = column_at(database, &rel, scratch, toks, col) {
                set(n, Some(oid), &mut oids);
                continue;
            }
            // `f(…) <op> $n` with `f` one that returns text (`md5(v) = $1`,
            // `lower(s) LIKE $1`): the parameter is text, as PostgreSQL
            // resolves an unknown beside text. Inlined as the number its
            // text looked like, it met the text as `text = integer` (42883).
            if before(2) == Some(&Tok::Close) && text_call_before(toks, lo - 2) {
                set(n, Some(TEXT), &mut oids);
                continue;
            }
            // `js['k'] = $n`, `a[2] = $n`, assigned or compared.
            if before(2) == Some(&Tok::EndBracket)
                && let Some(oid) = element_before(database, &rel, scratch, toks, lo - 2)
            {
                set(n, Some(oid), &mut oids);
                continue;
            }
            // `x::type <op> $n`, `coalesce(col, …) <op> $n`, `CASE … THEN 'a'
            // … END <op> $n`: the expression's own type, where its tokens
            // say it (`operand_type_before`). `coalesce(s, 'none') = $1` and
            // `(dt::text) = $1` bound to a value that looks like a number
            // were refused as `text = integer`.
            match lo.checked_sub(2).and_then(|end| operand_type_before(toks, end)) {
                Some(Operand::Type(oid)) => {
                    set(n, Some(oid), &mut oids);
                    continue;
                }
                Some(Operand::ColumnAt(at)) => {
                    if let Some(oid) = column_at(database, &rel, scratch, toks, Some(at)) {
                        set(n, Some(oid), &mut oids);
                        continue;
                    }
                }
                None => {}
            }
            // `'x' <op> $n`, `$m <op> $n`: an unknown beside an unknown is
            // text, as PostgreSQL resolves it. Inlined as a number, `'Abc'
            // >= $1` bound to -1 compared 'Abc' with an integer.
            if matches!(before(1), Some(Tok::Op(op)) if matches!(op.as_str(), "=" | "<>" | "!=" | "<" | ">" | "<=" | ">="))
                && matches!(before(2), Some(Tok::Str | Tok::Param(_)))
            {
                set(n, Some(TEXT), &mut oids);
                continue;
            }
        }
        // `x IS [NOT] DISTINCT FROM $n`, as `x = $n`.
        if let Some(end) = distinct_before(toks, lo) {
            let of_operand = || match operand_type_before(toks, end) {
                Some(Operand::Type(oid)) => Some(oid),
                Some(Operand::ColumnAt(at)) => column_at(database, &rel, scratch, toks, Some(at)),
                None => None,
            };
            let text = || {
                (matches!(toks.get(end), Some(Tok::Str | Tok::Param(_)))
                    || (toks.get(end) == Some(&Tok::Close) && text_call_before(toks, end)))
                .then_some(TEXT)
            };
            if let Some(oid) = column_at(database, &rel, scratch, toks, Some(end)).or_else(of_operand).or_else(text) {
                set(n, Some(oid), &mut oids);
                continue;
            }
        }
        // `$n <op> x::type`: the cast's type, not the column's under it.
        if let Some(at) = compared_after(toks, hi)
            && toks.get(at + 1) == Some(&Tok::Cast)
            && let Some(Tok::Ident(None, ty)) = toks.get(at + 2)
            && !matches!(toks.get(at + 3), Some(Tok::Op(_) | Tok::Cast | Tok::Other | Tok::Bracket | Tok::Open))
            && let Some(oid) = cast_oid(ty, false)
        {
            set(n, Some(oid), &mut oids);
            continue;
        }
        // `$n IS [NOT] DISTINCT FROM col`.
        if !toks.get(hi + 1).is_some_and(is_comparison)
            && let Some(at) = compared_after(toks, hi)
            && let Some(oid) = column_at(database, &rel, scratch, toks, Some(at)).or_else(|| {
                let unknown = matches!(toks.get(at), Some(Tok::Str | Tok::Param(_))) && toks.get(at + 1) != Some(&Tok::Cast);
                unknown.then_some(TEXT)
            })
        {
            set(n, Some(oid), &mut oids);
            continue;
        }
        // `$n <op> 'x'`, `$n <op> $m`, as above.
        if matches!(toks.get(hi + 1), Some(Tok::Op(op)) if matches!(op.as_str(), "=" | "<>" | "!=" | "<" | ">" | "<=" | ">="))
            && matches!(toks.get(hi + 2), Some(Tok::Str | Tok::Param(_)))
            && !toks.get(hi + 3).is_some_and(|t| t == &Tok::Cast)
        {
            set(n, Some(TEXT), &mut oids);
            continue;
        }
        // `$n <op> col`.
        if toks.get(hi + 1).is_some_and(is_comparison) {
            if let Some(oid) = column_at(database, &rel, scratch, toks, Some(hi + 2)) {
                set(n, Some(oid), &mut oids);
                continue;
            }
        }
        // `$n [NOT] IN (SELECT col FROM …)`: the subquery's one column.
        let in_at = if toks.get(hi + 1).is_some_and(|t| t.keyword("NOT")) { hi + 2 } else { hi + 1 };
        if toks.get(in_at).is_some_and(|t| t.keyword("IN"))
            && toks.get(in_at + 1) == Some(&Tok::Open)
            && toks.get(in_at + 2).is_some_and(|t| t.keyword("SELECT"))
            && toks.get(in_at + 4).is_some_and(|t| t.keyword("FROM"))
        {
            if let Some(oid) = column_at(database, &rel, scratch, toks, Some(in_at + 3)) {
                set(n, Some(oid), &mut oids);
                continue;
            }
        }
        // `col BETWEEN $1 AND $2`.
        let back = |k: usize| i.checked_sub(k);
        let between_col = if prev(1).is_some_and(|p| p.keyword("BETWEEN")) {
            if prev(2).is_some_and(|p| p.keyword("NOT")) { back(3) } else { back(2) }
        } else if prev(1).is_some_and(|p| p.keyword("AND")) && prev(3).is_some_and(|p| p.keyword("BETWEEN")) {
            if prev(4).is_some_and(|p| p.keyword("NOT")) { back(5) } else { back(4) }
        } else {
            None
        };
        if let Some(oid) = column_at(database, &rel, scratch, toks, between_col) {
            set(n, Some(oid), &mut oids);
            continue;
        }
        // `col [NOT] IN (…, $n, …)`: back over the list to its parenthesis.
        let mut k = i;
        while k > 0 && matches!(toks[k - 1], Tok::Param(_) | Tok::Comma | Tok::Other | Tok::Num(_) | Tok::Str) {
            k -= 1;
        }
        if k >= 2 && toks[k - 1] == Tok::Open && toks[k - 2].keyword("IN") {
            let col = if k >= 4 && toks[k - 3].keyword("NOT") { k - 4 } else { k - 3 };
            if let Some(oid) = column_at(database, &rel, scratch, toks, Some(col)) {
                set(n, Some(oid), &mut oids);
            }
        }
    }

    oids
}

/// The type of the parameter at `at` when it is a whole argument of
/// `make_interval` (`make_interval($1)`, `make_interval(0, 0, $1)`,
/// `make_interval(secs => $1)`): `float8` for `secs`, `int4` otherwise.
fn make_interval_arg(toks: &[Tok], encl: &[(usize, usize)], at: usize) -> Option<i32> {
    let (open, close) = *encl.get(at)?;
    if close >= toks.len() || open == 0 || toks.get(open) != Some(&Tok::Open) {
        return None;
    }
    if !matches!(toks.get(open - 1), Some(Tok::Ident(None, f)) if f.eq_ignore_ascii_case("make_interval")) {
        return None;
    }
    if !matches!(toks.get(at + 1), Some(Tok::Comma) | Some(Tok::Close)) {
        return None;
    }
    match toks.get(at - 1)? {
        Tok::Op(op) if op == "=>" => match toks.get(at.checked_sub(2)?)? {
            Tok::Ident(None, name) => Some(if name.eq_ignore_ascii_case("secs") { 701 } else { 23 }),
            _ => None,
        },
        Tok::Open | Tok::Comma => {
            let position = (open + 1..at)
                .filter(|&j| toks[j] == Tok::Comma && encl.get(j) == Some(&(open, close)))
                .count();
            Some(if position == 6 { 701 } else { 23 })
        }
        _ => None,
    }
}

/// The type of the parameter at `at` when it is a whole argument of
/// `set_config`: `bool` for the third, text for the others.
fn set_config_arg(toks: &[Tok], encl: &[(usize, usize)], at: usize) -> Option<i32> {
    let (open, close) = *encl.get(at)?;
    if close >= toks.len() || open == 0 || toks.get(open) != Some(&Tok::Open) {
        return None;
    }
    let (Tok::Ident(_, name), Tok::Comma | Tok::Close, Tok::Open | Tok::Comma) = (toks.get(open - 1)?, toks.get(at + 1)?, toks.get(at - 1)?) else {
        return None;
    };
    if !name.eq_ignore_ascii_case("set_config") {
        return None;
    }
    let position = (open + 1..at).filter(|&j| toks[j] == Tok::Comma && encl.get(j) == Some(&(open, close))).count();
    Some(if position == 2 { 16 } else { TEXT })
}

/// Whether the `)` at `close` ends a call of a function returning text.
fn text_call_before(toks: &[Tok], close: usize) -> bool {
    let mut depth = 0usize;
    let mut k = close;
    loop {
        match toks.get(k) {
            Some(Tok::Close) => depth += 1,
            Some(Tok::Open) => {
                depth -= 1;
                if depth == 0 {
                    break;
                }
            }
            None => return false,
            _ => {}
        }
        if k == 0 {
            return false;
        }
        k -= 1;
    }
    const TEXT_FUNCTIONS: [&str; 30] = [
        "LOWER", "UPPER", "MD5", "TRIM", "LTRIM", "RTRIM", "BTRIM", "LPAD", "RPAD", "CONCAT", "CONCAT_WS", "SUBSTR",
        "SUBSTRING", "LEFT", "RIGHT", "REPLACE", "REVERSE", "INITCAP", "REPEAT", "SPLIT_PART", "TRANSLATE", "TO_CHAR",
        "FORMAT", "CHR", "TO_HEX", "REGEXP_REPLACE", "QUOTE_LITERAL", "QUOTE_IDENT", "OVERLAY", "STRING_AGG",
    ];
    if k.checked_sub(1).and_then(|j| toks.get(j)).is_some_and(|t| TEXT_FUNCTIONS.iter().any(|f| t.keyword(f))) {
        return true;
    }
    // A parenthesised group rather than a call: `(lower(s)) < $1` is the
    // call inside, and `(s || a) < $1` a concatenation, text either way.
    const CLAUSE_WORDS: [&str; 16] = [
        "WHERE", "AND", "OR", "NOT", "ON", "HAVING", "SELECT", "WHEN", "THEN", "ELSE", "CASE", "SET", "RETURNING",
        "BY", "USING", "DISTINCT",
    ];
    if k.checked_sub(1)
        .and_then(|j| toks.get(j))
        .is_some_and(|t| matches!(t, Tok::Ident(..)) && !CLAUSE_WORDS.iter().any(|w| t.keyword(w)))
    {
        // Another function's call.
        return false;
    }
    let mut depth = 0usize;
    for t in &toks[k + 1..close] {
        match t {
            Tok::Open => depth += 1,
            Tok::Close => depth = depth.saturating_sub(1),
            Tok::Op(op) if depth == 0 && op == "||" => return true,
            _ => {}
        }
    }
    close >= 1
        && toks.get(close - 1) == Some(&Tok::Close)
        && matches!(toks.get(k + 1), Some(Tok::Ident(..)))
        && toks.get(k + 2) == Some(&Tok::Open)
        && open_of(toks, close - 1) == Some(k + 2)
        && text_call_before(toks, close - 1)
}

/// What the tokens of a comparison's left operand say its type is.
#[derive(Debug, PartialEq)]
enum Operand {
    /// The type itself: a cast's, or text.
    Type(i32),
    /// The type of the column named at this token.
    ColumnAt(usize),
}

/// The type of the operand ending at `end`, the token before a comparison
/// operator, when it is one of:
///
/// - a cast, `x::ty` or `(x::ty)`, alone: `ty`;
/// - `COALESCE`, `NULLIF`, `GREATEST` or `LEAST`, parenthesised or not: its
///   first argument's column when that is a lone column, else text when an
///   argument is a lone string literal;
/// - a `CASE … END`, parenthesised or not, with a branch that is a lone
///   string literal: text.
///
/// A cast inside a larger expression (`d - x::date`) says nothing of the
/// whole, so an operator before the cast's operand, or beside it in its
/// parentheses, is `None`.
fn operand_type_before(toks: &[Tok], end: usize) -> Option<Operand> {
    // The operand without the parentheses around it, when they are a group
    // and not a call's.
    let mut end = end;
    let mut floor = 0usize;
    while toks.get(end) == Some(&Tok::Close) {
        let open = open_of(toks, end)?;
        let call = open >= 1 && matches!(&toks[open - 1], Tok::Ident(..)) && !is_clause_word(&toks[open - 1]);
        if call {
            break;
        }
        floor = open + 1;
        end = end.checked_sub(1)?;
    }
    match toks.get(end)? {
        // `… ::ty`
        Tok::Ident(None, ty) if end >= 2 && toks[end - 1] == Tok::Cast => {
            let oid = cast_oid(ty, false)?;
            // The cast's operand: a call or a group, or one token.
            let mut start = end - 2;
            if toks[start] == Tok::Close {
                start = open_of(toks, start)?;
                if start >= 1 && matches!(&toks[start - 1], Tok::Ident(..)) && !is_clause_word(&toks[start - 1]) {
                    start -= 1;
                }
            }
            let alone = start == floor
                || !matches!(toks.get(start - 1), Some(Tok::Op(_) | Tok::Cast | Tok::Other | Tok::Num(_)));
            alone.then_some(Operand::Type(oid))
        }
        // `f(…)`
        Tok::Close => {
            let open = open_of(toks, end)?;
            let name = toks.get(open.checked_sub(1)?)?;
            if !["COALESCE", "NULLIF", "GREATEST", "LEAST"].iter().any(|f| name.keyword(f)) {
                return None;
            }
            let lone = |k: usize| {
                matches!(toks.get(k - 1), Some(Tok::Open) | Some(Tok::Comma))
                    && matches!(toks.get(k + 1), Some(Tok::Close) | Some(Tok::Comma))
            };
            if matches!(toks.get(open + 1), Some(Tok::Ident(..))) && lone(open + 1) && !is_clause_word(&toks[open + 1]) {
                return Some(Operand::ColumnAt(open + 1));
            }
            let mut depth = 0usize;
            for k in open + 1..end {
                match &toks[k] {
                    Tok::Open => depth += 1,
                    Tok::Close => depth = depth.saturating_sub(1),
                    Tok::Str if depth == 0 && lone(k) => return Some(Operand::Type(TEXT)),
                    _ => {}
                }
            }
            None
        }
        // `CASE … END`
        t if t.keyword("END") => {
            let mut depth = 0usize;
            let mut text = false;
            let mut k = end;
            loop {
                let t = &toks[k];
                if t.keyword("END") {
                    depth += 1;
                } else if t.keyword("CASE") {
                    depth -= 1;
                    if depth == 0 {
                        return (k >= floor && text).then_some(Operand::Type(TEXT));
                    }
                } else if depth == 1
                    && (t.keyword("THEN") || t.keyword("ELSE"))
                    && toks.get(k + 1) == Some(&Tok::Str)
                    && toks.get(k + 2).is_some_and(|n| n.keyword("WHEN") || n.keyword("ELSE") || n.keyword("END"))
                {
                    text = true;
                }
                k = k.checked_sub(1)?;
            }
        }
        _ => None,
    }
}

/// Whether `t` is a word a parenthesis follows without being a call's.
fn is_clause_word(t: &Tok) -> bool {
    const CLAUSE_WORDS: [&str; 18] = [
        "WHERE", "AND", "OR", "NOT", "ON", "HAVING", "SELECT", "WHEN", "THEN", "ELSE", "CASE", "SET", "RETURNING",
        "BY", "USING", "DISTINCT", "IN", "ANY",
    ];
    CLAUSE_WORDS.iter().any(|w| t.keyword(w))
}

/// The `(` matching the `)` at `close`.
fn open_of(toks: &[Tok], close: usize) -> Option<usize> {
    let mut depth = 0usize;
    let mut k = close;
    loop {
        match toks.get(k)? {
            Tok::Close => depth += 1,
            Tok::Open => {
                depth -= 1;
                if depth == 0 {
                    return Some(k);
                }
            }
            _ => {}
        }
        k = k.checked_sub(1)?;
    }
}

/// For `INSERT INTO t (a, b) VALUES …`: the column names, and the index of the
/// `VALUES` token.
///
/// `INSERT INTO t VALUES …` names no columns, and its tuple fills the table's
/// writable columns in order, so those are the names. The order and the
/// filter are the ones the executor uses when it supplies the list
/// (`supply_insert_column_list`): left out here, every parameter of such an
/// insert was described as `text`, and a client that encodes by the described
/// type refused to bind an integer to it.
fn insert_columns(database: &Database, toks: &[Tok]) -> Option<(Vec<String>, usize)> {
    if !toks.first()?.keyword("INSERT") {
        return None;
    }
    let values = toks.iter().position(|t| t.keyword("VALUES"))?;
    Some((insert_target_columns(database, toks)?, values))
}

/// Ends the name of a column of which an element is written (`a[1]`), before
/// a `:` where it is a slice (`a[1:2]`).
const OF_ELEMENT: char = '\u{1}';

/// The type of the value an `INSERT` gives `column`, one of
/// [`insert_target_columns`].
fn written_oid(database: &Database, rel: &Relations, scratch: &Scratch, column: &str) -> Option<i32> {
    let Some((name, slice)) = column.split_once(OF_ELEMENT) else {
        return column_oid(database, rel, scratch, None, column, None);
    };
    let oid = column_oid(database, rel, scratch, None, name, None)?;
    if oid == 3802 || !slice.is_empty() { Some(oid) } else { crate::pg_params::array_element_oid(oid) }
}

/// The columns an `INSERT` writes, in the order of its rows: those it lists,
/// or the table's writable ones.
fn insert_target_columns(database: &Database, toks: &[Tok]) -> Option<Vec<String>> {
    let into = toks.iter().position(|t| t.keyword("INTO"))?;
    // `INTO t AS x (a, b)`.
    let list = if toks.get(into + 2).is_some_and(|t| t.keyword("AS")) { into + 4 } else { into + 2 };
    let listed = toks.get(list) == Some(&Tok::Open) && !toks.get(list + 1).is_some_and(|t| t.keyword("SELECT"));
    if !listed {
        let Some(Tok::Ident(_, table)) = toks.get(into + 1) else {
            return None;
        };
        let entry = database.schema_view(table)?;
        let schema = entry.schema();
        let mut fields: Vec<_> = schema
            .fields
            .iter()
            .filter(|f| {
                !f.is_deleted
                    && !crate::core::rql::nullable::is_hidden(&f.name)
                    && crate::core::rql::generated::expression_for(&f.name, &schema.generated).is_none()
            })
            .collect();
        fields.sort_by_key(|f| f.write_order);
        return Some(fields.iter().map(|f| f.name.clone()).collect());
    }
    let mut columns: Vec<String> = Vec::new();
    let mut depth = 0usize;
    for t in &toks[list + 1..] {
        match t {
            Tok::Bracket => {
                if depth == 0
                    && let Some(column) = columns.last_mut()
                    && !column.contains(OF_ELEMENT)
                {
                    column.push(OF_ELEMENT);
                }
                depth += 1;
            }
            Tok::EndBracket => depth = depth.saturating_sub(1),
            // (A `:`, as in `element_before`.)
            Tok::Other if depth == 1 => {
                if let Some(column) = columns.last_mut()
                    && !column.ends_with(':')
                {
                    column.push(':');
                }
            }
            _ if depth > 0 => {}
            Tok::Ident(_, name) => columns.push(name.clone()),
            Tok::Close => break,
            _ => {}
        }
    }
    Some(columns)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_cast_to_an_array_of_oids_names_the_arrays_type() {
        assert_eq!(cast_oid("oid", true), Some(1028));
        assert_eq!(cast_oid("OID", true), Some(1028));
        assert_eq!(cast_oid("int", true), Some(1007));
    }

    #[test]
    fn tokens_see_through_quotes_and_comments() {
        let toks = tokenize(r#"SELECT "a"."B" FROM t WHERE x = $1 -- $9
            AND y = 'it''s $2' AND z::text = $3::int8"#);
        assert!(toks.contains(&Tok::Ident(Some("a".into()), "B".into())));
        let params: Vec<usize> = toks
            .iter()
            .filter_map(|t| match t {
                Tok::Param(n) => Some(*n),
                _ => None,
            })
            .collect();
        assert_eq!(params, vec![1, 3]);
    }

    #[test]
    fn an_unqualified_column_looks_in_its_own_parentheses_first() {
        let sql = "WITH c AS (SELECT count(*) AS id FROM t WHERE id > $1) SELECT id FROM c JOIN (SELECT 1 AS k) d ON true WHERE id = $2";
        let toks = tokenize(sql);
        let rel = relations(&toks);
        let names: Vec<&str> = rel.tables.iter().map(|r| r.name.as_str()).collect();
        assert_eq!(names, ["t", "c", "d"]);
        let params: Vec<usize> = toks
            .iter()
            .enumerate()
            .filter(|(_, t)| matches!(t, Tok::Param(_)))
            .map(|(k, _)| k)
            .collect();
        // `id > $1` inside the body: `t` first. `id = $2` outside: `c` and
        // the derived table first, `t` only as a last resort.
        assert_eq!(rel.candidates(Some(params[0] - 2)), ["t", "c", "d"]);
        assert_eq!(rel.candidates(Some(params[1] - 2)), ["c", "d", "t"]);
        assert_eq!(rel.candidates(None), ["t", "c", "d"]);
    }

    #[test]
    fn an_operand_names_its_type_where_its_tokens_say_it() {
        // The operand before the first comparison with a parameter.
        let typed = |sql: &str| {
            let toks = tokenize(sql);
            let at = toks.iter().position(|t| matches!(t, Tok::Param(_))).unwrap();
            assert!(is_comparison(&toks[at - 1]), "{sql}");
            operand_type_before(&toks, at - 2)
        };
        let text = Some(Operand::Type(TEXT));
        assert_eq!(typed("SELECT id FROM t WHERE dt::text = $1"), text);
        assert_eq!(typed("SELECT id FROM t WHERE (dt::text) = $1"), text);
        assert_eq!(typed("SELECT id FROM t WHERE ((f(a, b)::text)) = $1"), text);
        assert_eq!(typed("SELECT id FROM t WHERE (a + b)::bigint = $1"), Some(Operand::Type(20)));
        assert_eq!(typed("SELECT id FROM t WHERE coalesce(s, v, 'none') = $1"), Some(Operand::ColumnAt(7)));
        assert_eq!(typed("SELECT id FROM t WHERE (coalesce(lower(s), 'none')) = $1"), text);
        assert_eq!(typed("SELECT id FROM t WHERE nullif(trim(s), '') <> $1"), text);
        assert_eq!(
            typed("SELECT id FROM t WHERE (CASE WHEN sm > 0 THEN 'pos' WHEN sm < 0 THEN 'neg' ELSE 'zero' END) >= $1"),
            text
        );
        assert_eq!(typed("SELECT id FROM t WHERE CASE WHEN a THEN CASE WHEN b THEN 1 ELSE 2 END ELSE 'x' END = $1"), text);
        // Nothing said: a cast inside a larger expression, a call's own
        // argument, a function of no known type, branches that are no
        // literal, arguments that are neither a column nor a literal.
        assert_eq!(typed("SELECT id FROM t WHERE d - x::date = $1"), None);
        assert_eq!(typed("SELECT id FROM t WHERE (d - x::date) = $1"), None);
        assert_eq!(typed("SELECT id FROM t WHERE length(x::text) = $1"), None);
        assert_eq!(typed("SELECT id FROM t WHERE x::text || y = $1"), None);
        assert_eq!(typed("SELECT id FROM t WHERE f(s, 'none') = $1"), None);
        assert_eq!(typed("SELECT id FROM t WHERE CASE WHEN a THEN 1 ELSE 2 END = $1"), None);
        assert_eq!(typed("SELECT id FROM t WHERE CASE WHEN a THEN CASE WHEN b THEN 'x' ELSE 'y' END ELSE z END = $1"), None);
        assert_eq!(typed("SELECT id FROM t WHERE coalesce(a + 1, b) = $1"), None);
        assert_eq!(typed("SELECT id FROM t WHERE x::geometry = $1"), None);
    }

    #[test]
    fn casts_name_their_type() {
        assert_eq!(cast_oid("BIGINT", false), Some(20));
        assert_eq!(cast_oid("uuid", true), Some(2951));
        assert_eq!(cast_oid("inet", false), Some(869));
        assert_eq!(cast_oid("regclass", false), Some(2205));
        assert_eq!(cast_oid("geometry", false), None);
    }

    #[test]
    fn a_place_says_how_certain_its_type_is() {
        let at = |sql: &str| {
            let toks = tokenize(sql);
            let encl = enclosing(&toks);
            let values_at =
                toks.first().filter(|t| t.keyword("INSERT")).and_then(|_| toks.iter().position(|t| t.keyword("VALUES")));
            let i = toks.iter().position(|t| matches!(t, Tok::Param(_))).unwrap();
            certain_type(&toks, &encl, values_at, i)
        };
        for sql in [
            "SELECT 1 FROM t WHERE r = $1",
            "SELECT 1 FROM t WHERE t.r = ($1) AND k = 2",
            "SELECT 1 FROM t WHERE $1 <= r",
            "SELECT 1 FROM t WHERE $1 = k::text",
            "SELECT 1 FROM t WHERE x::real = $1",
            "SELECT 1 FROM t WHERE r IS NOT DISTINCT FROM $1",
            "SELECT 1 FROM t WHERE $1 IS DISTINCT FROM r",
            "SELECT 1 FROM t WHERE r NOT BETWEEN 1 AND $1",
            "UPDATE t SET a = 1 WHERE r = $1",
            "UPDATE t SET a = (SELECT 1 FROM u WHERE r = $1)",
        ] {
            assert_eq!(at(sql), Certain::Compared, "{sql}");
        }
        for sql in [
            "UPDATE t SET a = 1, r = $1 WHERE k = 2",
            "INSERT INTO t (a, b) VALUES (1, $1)",
            "INSERT INTO t (a) VALUES (1) ON CONFLICT (a) DO UPDATE SET r = $1",
            "SELECT 1 FROM t WHERE r NOT IN (1, $1)",
            "SELECT 1 FROM t WHERE greatest(r, d) = $1",
        ] {
            assert_eq!(at(sql), Certain::Item, "{sql}");
        }
        for sql in [
            "SELECT 1 FROM t WHERE d - e = $1",
            "SELECT 1 FROM t WHERE $1 = d - e",
            "SELECT 1 FROM t WHERE a[1] = $1",
            "SELECT 1 FROM t WHERE abs($1) = r",
            "SELECT 1 FROM t WHERE r = ANY($1)",
            "SELECT 1 FROM t LIMIT $1",
            "SELECT $1",
        ] {
            assert_eq!(at(sql), Certain::No, "{sql}");
        }
        assert_eq!(at("SELECT $1::interval * 2"), Certain::Cast);
        let cast = |sql: &str| {
            let toks = tokenize(sql);
            let i = toks.iter().position(|t| matches!(t, Tok::Param(_))).unwrap();
            (cast_call_type(&toks, i), is_null_test(&toks, i))
        };
        assert_eq!(cast("SELECT CAST($1 AS bit(8))"), (Some(Some(1560)), false));
        assert_eq!(cast("SELECT CAST($1 AS character varying(3))"), (Some(Some(1043)), false));
        assert_eq!(cast("SELECT CAST($1 AS date[])"), (Some(Some(1182)), false));
        assert_eq!(cast("SELECT CAST($1 AS double precision)"), (Some(Some(701)), false));
        assert_eq!(cast("SELECT f($1)"), (None, false));
        assert_eq!(cast("SELECT 1 WHERE $1 IS NOT NULL"), (None, true));
        assert_eq!(cast("SELECT 1 WHERE $1 IS NOT DISTINCT FROM r"), (None, false));
    }

    #[test]
    fn make_interval_arguments_take_its_declared_types() {
        let typed = |sql: &str| {
            let toks = tokenize(sql);
            let encl = enclosing(&toks);
            (0..toks.len())
                .filter(|&k| matches!(toks[k], Tok::Param(_)))
                .map(|k| make_interval_arg(&toks, &encl, k))
                .collect::<Vec<_>>()
        };
        assert_eq!(typed("SELECT now() - make_interval(secs => $1)"), [Some(701)]);
        assert_eq!(typed("SELECT MAKE_INTERVAL(days => $1, secs => $2)"), [Some(23), Some(701)]);
        assert_eq!(typed("SELECT make_interval($1, 0, 0, 0, 0, 0, $2)"), [Some(23), Some(701)]);
        // Not a whole argument, or not make_interval's: the position decides nothing.
        assert_eq!(typed("SELECT make_interval(secs => $1 * 2), f($2), make_interval(abs($3))"), [None, None, None]);
    }
}
