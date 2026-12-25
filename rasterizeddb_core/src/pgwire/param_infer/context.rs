//! The type of a parameter by what it stands beside, where that is an
//! expression: the other arguments of `coalesce`, the other branches of a
//! `CASE`, the other row of a row comparison, the aggregate it is added to.
//!
//! PostgreSQL gives an untyped parameter the type of its fellows, so the
//! type of an expression is worked out from the statement's tokens here
//! ([`Context::type_of`]), as far as they say it; `None` where they do not.

use super::{
    Relations, Scratch, TEXT, Tok, array_of, column_at, column_oid, compared_after, compared_array_of, compares,
    distinct_before, insert_target_columns, type_at,
};
use crate::core::database::Database;
use std::ops::Range;

const BOOL: i32 = 16;
const INT2: i32 = 21;
const INT4: i32 = 23;
const INT8: i32 = 20;
const FLOAT4: i32 = 700;
const FLOAT8: i32 = 701;
const NUMERIC: i32 = 1700;
const OID: i32 = 26;
const JSON: i32 = 114;
const JSONB: i32 = 3802;
const VARCHAR: i32 = 1043;
const DATE: i32 = 1082;
const TIME: i32 = 1083;
const TIMESTAMP: i32 = 1114;
const TIMESTAMPTZ: i32 = 1184;
const INTERVAL: i32 = 1186;
const TEXT_ARRAY: i32 = 1009;
const BYTEA: i32 = 17;
const BIT: i32 = 1560;
const VARBIT: i32 = 1562;

/// Expressions inside expressions are followed this far.
const DEPTH: usize = 24;
/// Tokens of an argument list that is looked through.
const LIST: usize = 4096;
/// Rows of a `VALUES` list looked at, before and among a parameter's fellows.
const ROWS: usize = 16;

/// How the type found stands to the parameter.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Place {
    /// The parameter is a value of that type: compared, or one of several.
    Value,
    /// It is an operand, and the type is the one the operator takes.
    Operand,
}

pub(super) struct Context<'a> {
    pub database: &'a Database,
    pub toks: &'a [Tok],
    pub rel: &'a Relations,
    pub scratch: &'a Scratch,
    /// The types the client declared, 0 for one it did not.
    pub declared: &'a [i32],
}

/// Words that end an operand: a clause's, and the operators that are words.
fn ends_expression(t: &Tok) -> bool {
    const WORDS: &[&str] = &[
        "WHERE", "SET", "VALUES", "ON", "JOIN", "INNER", "LEFT", "RIGHT", "FULL", "CROSS", "GROUP", "ORDER", "LIMIT",
        "OFFSET", "FETCH", "RETURNING", "USING", "AS", "SELECT", "FROM", "AND", "OR", "NOT", "DEFAULT", "UNION",
        "INTERSECT", "EXCEPT", "HAVING", "WINDOW", "FOR", "NATURAL", "WHEN", "THEN", "ELSE", "BY", "DISTINCT", "IN",
        "BETWEEN", "LIKE", "ILIKE", "SIMILAR", "IS", "ISNULL", "NOTNULL", "ESCAPE", "ASC", "DESC", "NULLS", "CASE",
    ];
    matches!(t, Tok::Ident(None, w) if WORDS.iter().any(|k| w.eq_ignore_ascii_case(k)))
}

/// How tightly an operator binds, as PostgreSQL's grammar has it.
fn power(op: &str) -> u8 {
    match op {
        "=" | "<" | ">" | "<=" | ">=" | "<>" | "!=" => 5,
        "+" | "-" => 8,
        "*" | "/" | "%" => 9,
        "^" => 10,
        _ => 7,
    }
}

/// A number type's place in the order `integer` widens to `double precision`.
fn rank(oid: i32) -> Option<u8> {
    Some(match oid {
        INT2 => 1,
        INT4 => 2,
        INT8 => 3,
        NUMERIC => 4,
        FLOAT4 => 5,
        FLOAT8 => 6,
        _ => return None,
    })
}

fn is_array(oid: i32) -> bool {
    crate::pg_params::array_element_oid(oid).is_some()
}

/// The type several values have in common, those of no known type left out.
fn common(types: impl Iterator<Item = Option<i32>>) -> Option<i32> {
    let mut out: Option<i32> = None;
    for t in types.flatten() {
        out = Some(match out {
            None => t,
            Some(have) => match (rank(have), rank(t)) {
                (Some(a), Some(b)) if b > a => t,
                (Some(_), Some(_)) => have,
                _ => match (have, t) {
                    (DATE, TIMESTAMP | TIMESTAMPTZ) | (TIMESTAMP, TIMESTAMPTZ) | (VARCHAR, TEXT) => t,
                    (INT2 | INT4 | INT8, OID) => t,
                    _ => have,
                },
            },
        });
    }
    out
}

/// The type of a parameter beside `op` whose other operand is a `other`;
/// `right` when the parameter is the right operand.
fn operand_beside(op: &str, other: i32, right: bool) -> Option<(i32, Place)> {
    // `varchar` has no operators of its own.
    let other = if other == VARCHAR { TEXT } else { other };
    // Nor has an `oid` for arithmetic.
    let other = if other == OID && matches!(op, "+" | "-" | "*" | "/" | "%" | "&" | "|" | "#") { INT8 } else { other };
    let number = rank(other).is_some();
    let oid = match op {
        "=" | "<" | ">" | "<=" | ">=" | "<>" | "!=" => return Some((other, Place::Value)),
        "@>" | "<@" | "&&" => return Some((other, Place::Value)),
        "+" => match other {
            TIMESTAMP | TIMESTAMPTZ | TIME | INTERVAL => INTERVAL,
            _ if number => other,
            _ => return None,
        },
        "-" => match other {
            TIMESTAMP | TIMESTAMPTZ | TIME | DATE | INTERVAL => other,
            JSONB if right => TEXT,
            _ if number => other,
            _ => return None,
        },
        "*" | "/" => match other {
            INTERVAL => FLOAT8,
            _ if number => other,
            _ => return None,
        },
        "%" if number => other,
        "^" if number => if other == NUMERIC { NUMERIC } else { FLOAT8 },
        "&" | "|" | "#" if number || matches!(other, BIT | VARBIT) => other,
        "<<" | ">>" if number => INT4,
        "||" => match other {
            JSONB | BYTEA => other,
            BIT | VARBIT => VARBIT,
            t if is_array(t) => t,
            _ => TEXT,
        },
        "->" | "->>" | "?" if right => TEXT,
        "#>" | "#>>" | "?|" | "?&" if right => TEXT_ARRAY,
        "~" | "!~" | "~*" | "!~*" | "~~" | "!~~" | "~~*" | "!~~*" => TEXT,
        _ => return None,
    };
    Some((oid, Place::Operand))
}

/// The type of `left op right`.
fn result_of(op: &str, left: Option<i32>, right: Option<i32>) -> Option<i32> {
    match op {
        "=" | "<" | ">" | "<=" | ">=" | "<>" | "!=" | "@>" | "<@" | "&&" | "?" | "?|" | "?&" | "~" | "!~" | "~*" | "!~*"
        | "~~" | "!~~" | "~~*" | "!~~*" | "@@" => return Some(BOOL),
        "->>" | "#>>" => return Some(TEXT),
        "->" | "#>" => return left.filter(|t| matches!(*t, JSON | JSONB)),
        "&" | "|" | "#" => return left.or(right).filter(|t| matches!(*t, BIT | VARBIT)),
        "||" => {
            return match (left, right) {
                (Some(JSONB), _) | (_, Some(JSONB)) => Some(JSONB),
                (Some(t), _) | (_, Some(t)) if is_array(t) => Some(t),
                (None, None) => None,
                (Some(BYTEA), _) | (_, Some(BYTEA)) => Some(BYTEA),
                (Some(BIT | VARBIT), _) | (_, Some(BIT | VARBIT)) => Some(VARBIT),
                _ => Some(TEXT),
            };
        }
        "+" | "-" | "*" | "/" | "%" => {}
        _ => return None,
    }
    let number = |t: Option<i32>| if t == Some(OID) { Some(INT8) } else { t };
    let (left, right) = (number(left), number(right));
    // An operand of no known type is of the other's.
    let (l, r) = match (left, right) {
        (Some(l), Some(r)) => (l, r),
        (Some(t), None) | (None, Some(t)) if rank(t).is_some() => (t, t),
        _ => return None,
    };
    Some(match (l, op, r) {
        (l, _, r) if rank(l).is_some() && rank(r).is_some() => {
            let widest = common([Some(l), Some(r)].into_iter())?;
            if widest == FLOAT4 && l != r { FLOAT8 } else { widest }
        }
        (DATE, "-", DATE) => INT4,
        (DATE, "+" | "-", INT2 | INT4) | (INT4, "+", DATE) => DATE,
        (DATE, "+" | "-", INTERVAL) | (INTERVAL, "+", DATE) | (DATE, "+", TIME) => TIMESTAMP,
        (TIMESTAMP | TIMESTAMPTZ, "-", TIMESTAMP | TIMESTAMPTZ | DATE) | (DATE, "-", TIMESTAMP | TIMESTAMPTZ) => INTERVAL,
        (TIMESTAMP | TIMESTAMPTZ | TIME, "+" | "-", INTERVAL) => l,
        (INTERVAL, "+", TIMESTAMP | TIMESTAMPTZ | TIME) => r,
        (INTERVAL, "+" | "-", INTERVAL) | (TIME, "-", TIME) => INTERVAL,
        (INTERVAL, "*" | "/", r) if rank(r).is_some() => INTERVAL,
        (l, "*", INTERVAL) if rank(l).is_some() => INTERVAL,
        _ => return None,
    })
}

impl Context<'_> {
    fn word(&self, k: usize, w: &str) -> bool {
        self.toks.get(k).is_some_and(|t| t.keyword(w))
    }

    fn scope(&self, k: usize) -> Option<(usize, usize)> {
        self.rel.enclosing.get(k).copied()
    }

    /// The closing bracket of the one at `open`.
    fn close_of(&self, open: usize) -> Option<usize> {
        let close = match self.toks.get(open + 1)? {
            Tok::Close | Tok::EndBracket => open + 1,
            _ => self.scope(open + 1)?.1,
        };
        (close < self.toks.len()).then_some(close)
    }

    /// The opening bracket of the one that closes at `close`.
    fn open_of(&self, close: usize) -> Option<usize> {
        let inner = close.checked_sub(1)?;
        match self.toks.get(inner)? {
            Tok::Open | Tok::Bracket => Some(inner),
            _ => self.scope(inner).filter(|s| s.1 == close).map(|s| s.0),
        }
    }

    /// The `END` of the `CASE` at `at`.
    fn case_end(&self, at: usize) -> Option<usize> {
        let mut depth = 0usize;
        for k in at..self.toks.len() {
            if self.word(k, "CASE") {
                depth += 1;
            } else if self.word(k, "END") {
                depth -= 1;
                if depth == 0 {
                    return Some(k);
                }
            }
        }
        None
    }

    /// The `CASE` a token before `at` belongs to, `at` its `END` or a word
    /// of it.
    fn case_start(&self, at: usize) -> Option<usize> {
        let scope = self.scope(at)?;
        let mut depth = 0usize;
        for k in (0..at).rev() {
            if self.scope(k) != Some(scope) {
                if matches!(self.toks[k], Tok::Open | Tok::Bracket) && k == scope.0 {
                    return None;
                }
                continue;
            }
            if self.word(k, "END") {
                depth += 1;
            } else if self.word(k, "CASE") {
                if depth == 0 {
                    return Some(k);
                }
                depth -= 1;
            }
        }
        None
    }

    /// The parts of the `CASE` at `at`: its operand, what each `WHEN` is
    /// given, and its results.
    fn case_parts(&self, at: usize) -> Option<(Option<Range<usize>>, Vec<Range<usize>>, Vec<Range<usize>>)> {
        let end = self.case_end(at)?;
        let scope = self.scope(at)?;
        let (mut operand, mut whens, mut results) = (None, Vec::new(), Vec::new());
        let mut part = at;
        let mut k = at + 1;
        while k <= end {
            if self.scope(k) == Some(scope) {
                if self.word(k, "CASE") {
                    k = self.case_end(k)? + 1;
                    continue;
                }
                if ["WHEN", "THEN", "ELSE", "END"].iter().any(|w| self.word(k, w)) {
                    let range = part + 1..k;
                    if !range.is_empty() {
                        if self.word(part, "CASE") {
                            operand = Some(range);
                        } else if self.word(part, "WHEN") {
                            whens.push(range);
                        } else {
                            results.push(range);
                        }
                    }
                    part = k;
                }
            }
            k += 1;
        }
        Some((operand, whens, results))
    }

    /// What stands between the commas of the brackets at `open`.
    fn items(&self, open: usize) -> Option<Vec<Range<usize>>> {
        let close = self.close_of(open)?;
        Some(self.split(open + 1, close))
    }

    fn split(&self, from: usize, to: usize) -> Vec<Range<usize>> {
        let mut out = Vec::new();
        let scope = self.scope(from);
        let mut start = from;
        for k in from..to {
            if self.toks[k] == Tok::Comma && self.scope(k) == scope {
                out.push(start..k);
                start = k + 1;
            }
        }
        if start < to {
            out.push(start..to);
        }
        out
    }

    /// The type of item `position` of the `SELECT` at `at`.
    fn select_item(&self, at: usize, position: usize, depth: usize) -> Option<i32> {
        let scope = self.scope(at)?;
        let mut from = at + 1;
        while self.word(from, "DISTINCT") || self.word(from, "ALL") {
            from += 1;
        }
        let mut to = from;
        while to < self.toks.len() && to < scope.1 {
            if self.scope(to) == Some(scope)
                && ["FROM", "WHERE", "UNION", "INTERSECT", "EXCEPT", "GROUP", "ORDER", "LIMIT", "OFFSET", "FETCH", "HAVING"]
                    .iter()
                    .any(|w| self.word(to, w))
            {
                break;
            }
            to += 1;
        }
        let items = self.split(from, to);
        // A `*` is as many columns as its relations have.
        let star = |r: &Range<usize>| matches!(self.toks.get(r.end - 1), Some(Tok::Op(op)) if op == "*");
        if items.iter().take(position + 1).any(star) {
            return None;
        }
        self.type_of(items.get(position)?.clone(), depth + 1)
    }

    /// Whether token `k` ends an operand, so that an operator after it has
    /// one on its left.
    fn ends_operand(&self, k: usize) -> bool {
        match self.toks.get(k) {
            Some(Tok::Num(_) | Tok::Str | Tok::Param(_) | Tok::Close | Tok::EndBracket) => true,
            Some(t @ Tok::Ident(..)) => !ends_expression(t),
            _ => false,
        }
    }

    /// The operand that ends at `end`, before an operator that binds `p`.
    fn left_operand(&self, end: usize, p: u8) -> Range<usize> {
        let mut start = end + 1;
        let mut k = end;
        loop {
            match &self.toks[k] {
                Tok::Close | Tok::EndBracket => match self.open_of(k) {
                    Some(open) => k = open,
                    None => break,
                },
                Tok::Comma | Tok::Open | Tok::Bracket => break,
                Tok::Op(op) if power(op) < p => break,
                t if t.keyword("END") => match self.case_start(k) {
                    Some(case) => k = case,
                    None => break,
                },
                // `left(…)` and `right(…)` are functions.
                t if ends_expression(t)
                    && !((t.keyword("LEFT") || t.keyword("RIGHT")) && self.toks.get(k + 1) == Some(&Tok::Open)) =>
                {
                    break;
                }
                _ => {}
            }
            start = k;
            match k.checked_sub(1) {
                Some(before) => k = before,
                None => break,
            }
        }
        start..end + 1
    }

    /// The operand that starts at `start`, after an operator that binds `p`.
    fn right_operand(&self, start: usize, p: u8) -> Range<usize> {
        let mut k = start;
        while let Some(t) = self.toks.get(k) {
            match t {
                Tok::Open | Tok::Bracket => match self.close_of(k) {
                    Some(close) => k = close,
                    None => break,
                },
                Tok::Comma | Tok::Close | Tok::EndBracket => break,
                Tok::Op(op) if k > start && self.ends_operand(k - 1) && power(op) <= p => break,
                t if t.keyword("CASE") => match self.case_end(k) {
                    Some(end) => k = end,
                    None => break,
                },
                t if ends_expression(t)
                    && !((t.keyword("LEFT") || t.keyword("RIGHT")) && self.toks.get(k + 1) == Some(&Tok::Open)) =>
                {
                    break;
                }
                _ => {}
            }
            k += 1;
        }
        start..k
    }

    /// `range` without the output name written after an item.
    fn without_name(&self, range: Range<usize>) -> Range<usize> {
        let scope = self.scope(range.start);
        if let Some(at) = range.clone().find(|&k| self.word(k, "AS") && self.scope(k) == scope) {
            return range.start..at;
        }
        let last = range.end - 1;
        if range.len() >= 2
            && matches!(&self.toks[last], t @ Tok::Ident(None, _) if !ends_expression(t))
            && !["END", "PRECISION", "VARYING", "ZONE", "ROWS", "DAY", "HOUR", "MINUTE", "SECOND", "MONTH", "YEAR"]
                .iter()
                .any(|w| self.word(last, w))
            && self.ends_operand(last - 1)
        {
            return range.start..last;
        }
        range
    }

    /// The type of the expression `range` is.
    fn type_of(&self, range: Range<usize>, depth: usize) -> Option<i32> {
        if depth > DEPTH || range.is_empty() || range.end > self.toks.len() {
            return None;
        }
        let toks = self.toks;
        let range = self.without_name(range);
        let (mut a, mut b) = (range.start, range.end);
        while a < b && toks[a] == Tok::Open && self.close_of(a) == Some(b - 1) {
            if self.word(a + 1, "SELECT") {
                return self.select_item(a + 1, 0, depth);
            }
            a += 1;
            b -= 1;
        }
        if a >= b {
            return None;
        }
        if b - a == 1 {
            return match &toks[a] {
                Tok::Param(n) => self.declared.get(n.checked_sub(1)?).copied().filter(|oid| *oid != 0),
                Tok::Num(oid) => Some(*oid),
                t if t.keyword("TRUE") || t.keyword("FALSE") => Some(BOOL),
                t if t.keyword("CURRENT_DATE") => Some(DATE),
                t if t.keyword("CURRENT_TIMESTAMP") => Some(TIMESTAMPTZ),
                t if t.keyword("LOCALTIMESTAMP") => Some(TIMESTAMP),
                Tok::Ident(..) => column_at(self.database, self.rel, self.scratch, toks, Some(a)),
                _ => None,
            };
        }
        // The operator that is applied last, and the last cast.
        let scope = self.scope(a);
        let (mut last, mut cast, mut zone): (Option<(u8, usize)>, Option<usize>, Option<usize>) = (None, None, None);
        let mut k = a;
        while k < b {
            if self.scope(k) != scope {
                k += 1;
                continue;
            }
            match &toks[k] {
                t if t.keyword("CASE") => k = self.case_end(k)?,
                Tok::Op(op) if k > a && self.ends_operand(k - 1) => {
                    if last.is_none_or(|(p, _)| power(op) <= p) {
                        last = Some((power(op), k));
                    }
                }
                Tok::Cast => cast = Some(k),
                t if ["AND", "OR", "NOT", "IS", "IN", "LIKE", "ILIKE", "SIMILAR", "BETWEEN", "ISNULL", "NOTNULL", "OVERLAPS"]
                    .iter()
                    .any(|w| t.keyword(w)) =>
                {
                    return Some(BOOL);
                }
                t if t.keyword("AT") && self.word(k + 1, "TIME") => zone = Some(k),
                t if t.keyword("SELECT") => return None,
                t if t.keyword("COLLATE") => return Some(TEXT),
                _ => {}
            }
            k += 1;
        }
        if let Some((_, at)) = last {
            let Tok::Op(op) = &toks[at] else { return None };
            return result_of(op, self.type_of(a..at, depth + 1), self.type_of(at + 1..b, depth + 1));
        }
        if let Some(at) = zone {
            return match self.type_of(a..at, depth + 1)? {
                TIMESTAMPTZ => Some(TIMESTAMP),
                TIMESTAMP => Some(TIMESTAMPTZ),
                _ => None,
            };
        }
        if let Tok::Op(op) = &toks[a] {
            return if op == "-" || op == "+" { self.type_of(a + 1..b, depth + 1) } else { None };
        }
        if let Some(at) = cast {
            return type_at(toks, at + 1);
        }
        if toks[a].keyword("CASE") {
            let (_, _, results) = self.case_parts(a)?;
            return common(results.into_iter().map(|r| self.type_of(r, depth + 1)));
        }
        let Tok::Ident(_, name) = &toks[a] else { return None };
        match &toks[a + 1] {
            // `interval '1 day'`, `date '2024-01-01'`.
            Tok::Str => type_at(toks, a),
            Tok::Open => self.call(name, a + 1, depth),
            Tok::Bracket if toks[a].keyword("ARRAY") => {
                array_of(common(self.items(a + 1)?.into_iter().map(|r| self.type_of(r, depth + 1)))?)
            }
            Tok::Bracket if self.close_of(a + 1) == Some(b - 1) => {
                let array = column_at(self.database, self.rel, self.scratch, toks, Some(a))?;
                // `a[2:3]` is an array too.
                if toks[a + 2..b - 1].contains(&Tok::Other) { Some(array) } else { crate::pg_params::array_element_oid(array) }
            }
            _ => None,
        }
    }

    /// The type of the call of `name` whose arguments open at `open`.
    fn call(&self, name: &str, open: usize, depth: usize) -> Option<i32> {
        let items = self.items(open)?;
        let argument = |n: usize| -> Option<i32> {
            let mut item = items.get(n)?.clone();
            if self.word(item.start, "DISTINCT") {
                item.start += 1;
            }
            // `array_agg(x ORDER BY y)`.
            let scope = self.scope(item.start);
            if let Some(order) = item.clone().find(|&k| self.word(k, "ORDER") && self.scope(k) == scope) {
                item.end = order;
            }
            self.type_of(item, depth + 1)
        };
        let whole = |t: i32| matches!(t, INT2 | INT4 | INT8);
        Some(match name.to_ascii_lowercase().as_str() {
            "count" | "row_number" | "rank" | "dense_rank" | "nextval" | "currval" | "lastval" => INT8,
            "sum" => match argument(0)? {
                INT2 | INT4 => INT8,
                INT8 => NUMERIC,
                t => t,
            },
            "avg" | "stddev" | "variance" => match argument(0)? {
                FLOAT4 | FLOAT8 => FLOAT8,
                INTERVAL => INTERVAL,
                _ => NUMERIC,
            },
            "min" | "max" | "abs" | "lag" | "lead" | "first_value" | "last_value" | "nth_value" | "any_value" | "nullif" | "mod" => {
                argument(0)?
            }
            "coalesce" | "greatest" | "least" => common((0..items.len()).map(argument))?,
            "any" | "all" | "some" => {
                if self.word(open + 1, "SELECT") {
                    return self.select_item(open + 1, 0, depth);
                }
                crate::pg_params::array_element_oid(argument(0)?)?
            }
            "cast" => {
                let at = (open + 1..self.close_of(open)?).rev().find(|&k| self.word(k, "AS"))?;
                type_at(self.toks, at + 1)?
            }
            "array_agg" => match argument(0)? {
                t if is_array(t) => t,
                t => array_of(t)?,
            },
            "now" | "statement_timestamp" | "transaction_timestamp" | "clock_timestamp" | "to_timestamp" => TIMESTAMPTZ,
            "date_trunc" => match argument(1)? {
                DATE => TIMESTAMPTZ,
                t => t,
            },
            "age" => INTERVAL,
            "to_date" | "make_date" => DATE,
            "date_part" | "random" | "percentile_cont" | "ts_rank" => FLOAT8,
            "extract" | "to_number" => NUMERIC,
            "round" | "ceil" | "ceiling" | "floor" | "trunc" | "sqrt" | "power" | "exp" | "ln" => match argument(0)? {
                NUMERIC => NUMERIC,
                t if whole(t) && items.len() > 1 && !name.eq_ignore_ascii_case("power") => NUMERIC,
                _ => FLOAT8,
            },
            "length" | "char_length" | "character_length" | "octet_length" | "position" | "strpos" | "ascii" | "array_length"
            | "cardinality" | "ntile" => INT4,
            "substr" if argument(0) == Some(BYTEA) => BYTEA,
            // Of a range, its bound.
            "lower" | "upper" => match argument(0) {
                Some(3904) => INT4,
                Some(3926) => INT8,
                Some(3906) => NUMERIC,
                Some(3908) => TIMESTAMP,
                Some(3910) => TIMESTAMPTZ,
                Some(3912) => DATE,
                _ => TEXT,
            },
            "md5" | "trim" | "ltrim" | "rtrim" | "btrim" | "lpad" | "rpad" | "concat" | "concat_ws" | "substr" | "left" | "right"
            | "replace" | "reverse" | "initcap" | "repeat" | "split_part" | "translate" | "to_char" | "format" | "chr" | "to_hex"
            | "regexp_replace" | "quote_literal" | "quote_ident" | "string_agg" | "array_to_string" | "jsonb_typeof"
            | "json_typeof" | "jsonb_extract_path_text" | "json_extract_path_text" => TEXT,
            "gen_random_uuid" | "uuidv7" | "uuid_generate_v4" => 2950,
            "bool_and" | "bool_or" | "every" | "exists" | "starts_with" => BOOL,
            "to_jsonb" | "jsonb_build_object" | "jsonb_build_array" | "jsonb_agg" | "jsonb_object_agg" | "jsonb_set" => JSONB,
            "to_json" | "json_build_object" | "json_build_array" | "json_agg" | "json_object_agg" | "row_to_json" => JSON,
            "string_to_array" => TEXT_ARRAY,
            "array_append" | "array_remove" | "array_cat" | "array_replace" => argument(0)?,
            own => i32::try_from(self.database.functions.result_oid(own, items.len())?).ok()?,
        })
    }

    /// The type of the parameter at token `i` by what it stands beside.
    pub(super) fn parameter(&self, i: usize) -> Option<(i32, Place)> {
        // The MySQL and SQL Server front ends read a value by their own rules.
        if super::super::PROXIED_SESSION.try_with(|_| ()).is_ok() {
            return None;
        }
        if let Some(oid) = self.values_row(i) {
            return Some((oid, Place::Value));
        }
        let toks = self.toks;
        let (mut lo, mut hi) = (i, i);
        while lo > 0 && toks[lo - 1] == Tok::Open && toks.get(hi + 1) == Some(&Tok::Close) && self.groups(lo - 1) {
            lo -= 1;
            hi += 1;
        }
        let value = |oid: Option<i32>| oid.map(|oid| (oid, Place::Value));
        let before = lo.checked_sub(1).map(|k| &toks[k]);
        let after = toks.get(hi + 1);

        let right_side = |op: &str, start: usize| {
            let other = self.type_of(self.right_operand(start, power(op)), 0)?;
            operand_beside(op, other, false)
        };
        if let Some(Tok::Op(op)) = before {
            if op == "=>" {
                return None;
            }
            let end = lo.checked_sub(2).filter(|&k| self.ends_operand(k))?;
            // `a + $1 * b`: the operator that binds it first.
            if let Some(Tok::Op(next)) = after
                && power(next) > power(op)
            {
                return right_side(next, hi + 2);
            }
            // `f(x) = ($1)`; and `(a, b) = …` is a row's, below.
            let other = self.type_of(self.left_operand(end, power(op)), 0)?;
            return operand_beside(op, other, true);
        }
        if let Some(Tok::Op(op)) = after {
            return right_side(op, hi + 2);
        }
        if let Some(end) = distinct_before(toks, lo) {
            return value(self.type_of(self.left_operand(end, 5), 0));
        }
        if let Some(at) = compared_after(toks, hi) {
            return value(self.type_of(self.right_operand(at, 5), 0));
        }
        let negated = |k: usize| if self.word(k, "NOT") { k.checked_sub(1) } else { Some(k) };
        if ["LIKE", "ILIKE"].iter().any(|w| before.is_some_and(|t| t.keyword(w)) || after.is_some_and(|t| t.keyword(w))) {
            return value(Some(TEXT));
        }
        // `x BETWEEN $1 AND $2`, `$1 BETWEEN a AND b`.
        let between = |at: usize| -> Option<i32> {
            let end = negated(at.checked_sub(1)?)?;
            self.type_of(self.left_operand(end, 6), 0)
        };
        if before.is_some_and(|t| t.keyword("BETWEEN")) {
            return value(between(lo - 1));
        }
        if before.is_some_and(|t| t.keyword("AND"))
            && let Some(end) = lo.checked_sub(2)
        {
            let first = self.left_operand(end, 6);
            if let Some(at) = first.start.checked_sub(1).filter(|&k| self.word(k, "BETWEEN")) {
                return value(between(at));
            }
        }
        let after_not = if self.word(hi + 1, "NOT") { hi + 2 } else { hi + 1 };
        if self.word(after_not, "BETWEEN") {
            return value(self.type_of(self.right_operand(after_not + 1, 6), 0));
        }
        // `$1 IN (a, b)`, `$1 IN (SELECT a …)`.
        if self.word(after_not, "IN") && toks.get(after_not + 1) == Some(&Tok::Open) {
            if self.word(after_not + 2, "SELECT") {
                return value(self.select_item(after_not + 2, 0, 0));
            }
            let items = self.items(after_not + 1)?;
            return value(common(items.into_iter().take(ROWS).map(|r| self.type_of(r, 0))));
        }
        // A condition of its own.
        let condition_ends = after.is_none_or(|t| {
            matches!(t, Tok::Close) || ["AND", "OR", "GROUP", "ORDER", "LIMIT", "THEN", "RETURNING"].iter().any(|w| t.keyword(w))
        });
        if condition_ends && ["WHERE", "HAVING", "AND", "OR", "NOT"].iter().any(|w| before.is_some_and(|t| t.keyword(w))) {
            return Some((BOOL, Place::Operand));
        }
        if before.is_some_and(|t| t.keyword("FIRST") || t.keyword("NEXT")) && lo >= 2 && self.word(lo - 2, "FETCH") {
            return Some((INT8, Place::Operand));
        }
        if ["CASE", "WHEN", "THEN", "ELSE"].iter().any(|w| before.is_some_and(|t| t.keyword(w))) {
            return value(self.case_place(lo));
        }
        let first_item = before.is_some_and(|t| t.keyword("SELECT") || t.keyword("DISTINCT") || t.keyword("ALL"));
        if !(first_item || matches!(before, Some(Tok::Open | Tok::Bracket | Tok::Comma))) {
            return None;
        }
        let (open, close) = self.scope(lo)?;
        // Before anything that looks at the list, which may be long.
        if close < toks.len() && open > 0 && self.word(open - 1, "IN") {
            let end = negated(open.checked_sub(2)?)?;
            return value(self.type_of(self.left_operand(end, 6), 0));
        }
        // In a select list: a later branch's or an `INSERT`'s column.
        if let Some((select, position)) = self.select_list_of(lo) {
            return value(self.selected_place(select, position));
        }
        if first_item || !matches!(after, Some(Tok::Close | Tok::EndBracket | Tok::Comma)) || close - open > LIST {
            return None;
        }
        let items = self.items(open)?;
        let position = items.iter().position(|r| r.contains(&lo))?;
        let fellows = || common(items.iter().take(ROWS).enumerate().filter(|(k, _)| *k != position).map(|(_, r)| self.type_of(r.clone(), 0)));
        if toks[open] == Tok::Bracket {
            return if open > 0 && self.word(open - 1, "ARRAY") {
                value(fellows())
            } else {
                // A subscript.
                Some((INT4, Place::Operand))
            };
        }
        let called = match open.checked_sub(1).map(|k| &toks[k]) {
            Some(t) if t.keyword("ROW") => None,
            Some(t @ Tok::Ident(_, name)) if !ends_expression(t) || t.keyword("LEFT") || t.keyword("RIGHT") => Some(name),
            _ => None,
        };
        match called {
            // `x + 1 = ANY($1)`.
            Some(name) if ["ANY", "ALL", "SOME"].iter().any(|w| name.eq_ignore_ascii_case(w)) => {
                let end = open.checked_sub(3).filter(|_| compares(&toks[open - 2]))?;
                value(self.type_of(self.left_operand(end, 5), 0).and_then(compared_array_of))
            }
            Some(name) => self.argument_place(name, position, &items, &fellows),
            None if items.len() > 1 => value(self.row_place(open, position)),
            None => None,
        }
    }

    /// The type an untyped value that looks like a number is read as at the
    /// parameter at token `i`, where it is an item of `ARRAY[…]` or an
    /// operand beside a bit string: `ARRAY[f, $1]` and `f & $1` bound to
    /// `0110` had the number 110 there. A boolean is told as text: quoted, it
    /// is read as one.
    pub(super) fn literal_beside(&self, i: usize) -> Option<i32> {
        let toks = self.toks;
        if toks.get(i + 1) == Some(&Tok::Cast) || super::super::PROXIED_SESSION.try_with(|_| ()).is_ok() {
            return None;
        }
        let found = self.parameter(i);
        if let Some((oid @ (BIT | VARBIT), Place::Operand)) = found {
            return Some(oid);
        }
        let (open, _) = self.scope(i)?;
        let item = self.constructs(open)
            && matches!(toks.get(i.checked_sub(1)?), Some(Tok::Bracket | Tok::Comma))
            && matches!(toks.get(i + 1), Some(Tok::EndBracket | Tok::Comma));
        if !item {
            return None;
        }
        let element = match found {
            Some((oid, Place::Value)) => oid,
            _ => self.untyped_items(open)?,
        };
        Some(if element == BOOL { TEXT } else { element })
    }

    /// Whether the bracket at `open` is that of an `ARRAY[…]`.
    fn constructs(&self, open: usize) -> bool {
        self.toks.get(open) == Some(&Tok::Bracket) && open > 0 && self.word(open - 1, "ARRAY")
    }

    /// The type of the items of the `ARRAY[…]` at `open` when none has one of
    /// its own: text, as PostgreSQL has it, but for an array that is cast, is
    /// an item of another, or is compared with something typed. (PostgreSQL
    /// refuses `id = ANY(ARRAY[$1, $2])` over an integer; here the numbers
    /// stay numbers.) `None` when an item has a type, or may have.
    fn untyped_items(&self, open: usize) -> Option<i32> {
        let toks = self.toks;
        let close = self.close_of(open)?;
        let untyped = |r: &Range<usize>| {
            r.len() == 1 && (matches!(toks[r.start], Tok::Str | Tok::Param(_)) || toks[r.start].keyword("NULL"))
        };
        if close - open > LIST || !self.items(open)?.iter().all(untyped) {
            return None;
        }
        let element = |oid: i32| crate::pg_params::array_element_oid(oid).unwrap_or(oid);
        if toks.get(close + 1) == Some(&Tok::Cast) {
            return type_at(toks, close + 2).map(element);
        }
        let array = open - 1;
        match array.checked_sub(1).map(|k| &toks[k]) {
            Some(Tok::Op(op)) if op != "=>" => {
                let end = array.checked_sub(2).filter(|&k| self.ends_operand(k))?;
                return self.type_of(self.left_operand(end, power(op)), 0).map(element);
            }
            Some(Tok::Open) if array >= 2 && ["ANY", "ALL", "SOME"].iter().any(|w| self.word(array - 2, w)) => {
                let end = array.checked_sub(4).filter(|_| compares(&toks[array - 3]))?;
                return self.type_of(self.left_operand(end, 5), 0);
            }
            Some(Tok::Bracket | Tok::Comma) => {
                let (outer, _) = self.scope(array)?;
                if self.constructs(outer) {
                    let others = self.items(outer)?.into_iter().take(ROWS).filter(|r| !r.contains(&array));
                    return common(others.map(|r| self.type_of(r, 0))).map(element);
                }
            }
            _ => {}
        }
        if let Some(Tok::Op(op)) = toks.get(close + 1) {
            return self.type_of(self.right_operand(close + 2, power(op)), 0).map(element);
        }
        Some(TEXT)
    }

    /// Whether the parentheses at `open` group an expression, and are not a
    /// call's or a list's.
    fn groups(&self, open: usize) -> bool {
        match open.checked_sub(1).map(|k| &self.toks[k]) {
            None | Some(Tok::Op(_) | Tok::Open | Tok::Bracket | Tok::Comma) => true,
            Some(t @ Tok::Ident(..)) => {
                ends_expression(t) && !["IN", "VALUES", "USING", "LEFT", "RIGHT", "AS", "ON"].iter().any(|w| t.keyword(w))
            }
            _ => false,
        }
    }

    /// The type a function takes as argument `position`.
    fn argument_place(
        &self,
        name: &str,
        position: usize,
        items: &[Range<usize>],
        fellows: &dyn Fn() -> Option<i32>,
    ) -> Option<(i32, Place)> {
        let argument = |n: usize| items.get(n).and_then(|r| self.type_of(r.clone(), 0));
        let element = |array: usize| argument(array).and_then(crate::pg_params::array_element_oid);
        let oid = match (name.to_ascii_lowercase().as_str(), position) {
            ("coalesce" | "greatest" | "least" | "nullif", _) => return fellows().map(|oid| (oid, Place::Value)),
            ("lag" | "lead", 1) | ("nth_value", 1) | ("ntile", 0) => INT4,
            ("lag" | "lead", 2) => argument(0)?,
            ("left" | "right" | "repeat" | "round" | "trunc" | "lpad" | "rpad", 1) | ("split_part", 2) | ("chr" | "make_date", _) => INT4,
            ("substr", 1 | 2) => INT4,
            ("substring", 1 | 2) if items.len() == 3 => INT4,
            ("abs" | "round" | "trunc" | "ceil" | "ceiling" | "floor" | "sqrt" | "exp" | "ln" | "to_timestamp", 0) if items.len() == 1 => {
                FLOAT8
            }
            ("power", 0 | 1) => if fellows() == Some(NUMERIC) { NUMERIC } else { FLOAT8 },
            ("mod", 0 | 1) => fellows()?,
            ("generate_series", 0 | 1) => {
                argument(1 - position).filter(|t| rank(*t).is_some() || matches!(*t, TIMESTAMP | TIMESTAMPTZ))?
            }
            ("generate_series", 2) => match argument(0).or_else(|| argument(1))? {
                DATE | TIMESTAMP | TIMESTAMPTZ => INTERVAL,
                t => t,
            },
            ("array_append" | "array_remove" | "array_position" | "array_positions", 1) => element(0)?,
            ("array_prepend", 0) => element(1)?,
            ("pg_logical_slot_get_changes" | "pg_logical_slot_peek_changes", 2) => INT4,
            ("pg_logical_slot_get_changes" | "pg_logical_slot_peek_changes", _) => TEXT,
            _ => return None,
        };
        Some((oid, Place::Operand))
    }

    /// The type of a part of a `CASE` that starts at `lo`: of a result, its
    /// fellows'; of what a `WHEN` is given, the operand's or a condition's.
    fn case_place(&self, lo: usize) -> Option<i32> {
        let word = lo - 1;
        let case = if self.word(word, "CASE") { word } else { self.case_start(word)? };
        let (operand, whens, results) = self.case_parts(case)?;
        let others = |parts: &[Range<usize>]| common(parts.iter().filter(|r| r.start != lo).map(|r| self.type_of(r.clone(), 0)));
        if self.word(word, "THEN") || self.word(word, "ELSE") {
            return others(&results);
        }
        match operand {
            Some(operand) if operand.start != lo => self.type_of(operand, 0).or_else(|| others(&whens)),
            Some(_) => others(&whens),
            None => Some(BOOL),
        }
    }

    /// The type of place `position` of the row at `open`, from the row it is
    /// compared with: `(a, b) = ($1, $2)`, `(a, b) IN (($1, $2), …)`.
    fn row_place(&self, open: usize, position: usize) -> Option<i32> {
        let close = self.close_of(open)?;
        let start = if open > 0 && self.word(open - 1, "ROW") { open - 1 } else { open };
        // The row that ends at `end`.
        let ending = |end: usize| -> Option<i32> {
            let open = Some(end).filter(|&k| self.toks[k] == Tok::Close).and_then(|k| self.open_of(k))?;
            self.type_of(self.items(open)?.get(position)?.clone(), 0)
        };
        // The row, or the query in parentheses, that starts at `at`.
        let starting = |at: usize| -> Option<i32> {
            let at = if self.word(at, "ROW") { at + 1 } else { at };
            if self.toks.get(at) != Some(&Tok::Open) {
                return None;
            }
            if self.word(at + 1, "SELECT") {
                return self.select_item(at + 1, position, 0);
            }
            self.type_of(self.items(at)?.get(position)?.clone(), 0)
        };
        let before_not = |k: usize| if self.word(k, "NOT") { k.checked_sub(1) } else { Some(k) };
        if start >= 2 && compares(&self.toks[start - 1]) {
            return ending(start - 2);
        }
        if self.toks.get(close + 1).is_some_and(compares) {
            return starting(close + 2);
        }
        let after = if self.word(close + 1, "NOT") { close + 2 } else { close + 1 };
        if self.word(after, "IN") && self.toks.get(after + 1) == Some(&Tok::Open) {
            return if self.word(after + 2, "SELECT") { starting(after + 1) } else { starting(after + 2) };
        }
        let (list, _) = self.scope(start)?;
        if self.toks.get(list) == Some(&Tok::Open) && list >= 2 && self.word(list - 1, "IN") {
            return ending(before_not(list - 2)?);
        }
        None
    }

    /// The type of the parameter at `i` as a whole item of a `VALUES` row
    /// that is a relation: the other rows' there. (An `INSERT`'s own rows
    /// take the types of its columns.)
    fn values_row(&self, i: usize) -> Option<i32> {
        let (open, _) = self.scope(i)?;
        if self.toks.get(open) != Some(&Tok::Open)
            || !matches!(self.toks.get(i.checked_sub(1)?), Some(Tok::Open | Tok::Comma))
            || !matches!(self.toks.get(i + 1), Some(Tok::Close | Tok::Comma))
        {
            return None;
        }
        let mut first = open;
        for _ in 0..ROWS {
            if !(first >= 2 && self.toks[first - 1] == Tok::Comma && self.toks[first - 2] == Tok::Close) {
                break;
            }
            first = self.open_of(first - 2)?;
        }
        if first == 0 || !self.word(first - 1, "VALUES") {
            return None;
        }
        let position = self.items(open)?.iter().position(|r| r.contains(&i))?;
        let mut types = Vec::new();
        let mut row = first;
        for _ in 0..ROWS {
            if row != open {
                types.push(self.items(row).and_then(|items| self.type_of(items.get(position)?.clone(), 0)));
            }
            let close = self.close_of(row)?;
            if self.toks.get(close + 1) != Some(&Tok::Comma) || self.toks.get(close + 2) != Some(&Tok::Open) {
                break;
            }
            row = close + 2;
        }
        common(types.into_iter())
    }

    /// The `SELECT` whose list the item starting at `lo` is in, and its place
    /// there.
    fn select_list_of(&self, lo: usize) -> Option<(usize, usize)> {
        let scope = self.scope(lo)?;
        let mut position = 0;
        for k in (0..lo).rev() {
            if self.scope(k) != Some(scope) {
                if k == scope.0 && scope.1 < self.toks.len() {
                    return None;
                }
                continue;
            }
            match &self.toks[k] {
                Tok::Comma => position += 1,
                t if t.keyword("SELECT") => return Some((k, position)),
                t if t.keyword("DISTINCT") || t.keyword("ALL") || t.keyword("AS") || t.keyword("IN") => {}
                t if t.keyword("LEFT") || t.keyword("RIGHT") || t.keyword("CASE") || t.keyword("WHEN") || t.keyword("THEN") || t.keyword("ELSE") => {}
                t if t.keyword("AND") || t.keyword("OR") || t.keyword("NOT") || t.keyword("IS") || t.keyword("BETWEEN") => {}
                t if t.keyword("LIKE") || t.keyword("ILIKE") => {}
                t if ends_expression(t) => return None,
                _ => {}
            }
        }
        None
    }

    /// The type of item `position` of the `SELECT` at `select`: the column an
    /// `INSERT` puts it in, or the same item of the set operation's other
    /// queries.
    fn selected_place(&self, select: usize, position: usize) -> Option<i32> {
        let scope = self.scope(select)?;
        let mut queries = Vec::new();
        for k in 0..self.toks.len() {
            if self.scope(k) == Some(scope) && self.word(k, "SELECT") {
                queries.push(k);
            }
        }
        if queries.len() > 1 {
            return common(queries.into_iter().filter(|&k| k != select).take(ROWS).map(|k| self.select_item(k, position, 0)));
        }
        if scope.1 < self.toks.len() || !self.word(0, "INSERT") {
            return None;
        }
        let columns = insert_target_columns(self.database, self.toks)?;
        column_oid(self.database, self.rel, self.scratch, None, columns.get(position)?, None)
    }
}
