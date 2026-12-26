//! Numbers with a fraction, where the engine and SQL Server part.
//!
//! A decimal or a float parameter or variable that holds a whole value is
//! written with digits alone, and `@d / 2` over 5 was a division of integers:
//! 2. Where a division reads it, it is written `5.0` ([`divided`]).
//!
//! SQL Server cuts a fraction toward zero where a whole number is made of it,
//! and the engine rounds. The value is cut in the text with `trunc`, which
//! every release and PostgreSQL know ([`cut`]), where it is seen that it has a
//! fraction ([`sort_of`]); any other value is left to the engine's cast.

use super::*;

/// A type of numbers, as T-SQL declares it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum NumberType {
    Whole,
    /// Its places, where they are known.
    Decimal(Option<u32>),
    Float,
}

pub(crate) fn number_type(ty: &[Token]) -> Option<NumberType> {
    Some(match ty.first()?.upper()?.as_str() {
        "TINYINT" | "SMALLINT" | "INT" | "INTEGER" | "BIGINT" => NumberType::Whole,
        "DECIMAL" | "NUMERIC" | "DEC" | "MONEY" | "SMALLMONEY" => NumberType::Decimal(declared_decimal(ty).map(|(_, scale)| scale)),
        "FLOAT" | "REAL" => NumberType::Float,
        _ => return None,
    })
}

/// `value` as a variable declared `ty` holds it: a whole number is cut, a
/// decimal rounded to its places. Any other value is held as it is.
pub(crate) fn held(value: Value, ty: Option<NumberType>) -> Value {
    let Value::Num(text) = &value else { return value };
    let text = text.clone();
    let number = || crate::core::rql::wide_numeric::parse_text(&text);
    match ty {
        Some(NumberType::Whole) => number()
            .and_then(|n| n.trunc_places(0).ok())
            .and_then(|n| n.to_text().parse::<i64>().ok())
            .map_or(value, Value::Int),
        Some(NumberType::Decimal(Some(scale))) if text.split_once('.').is_some_and(|(_, places)| places.len() > scale as usize) => {
            number().map(|n| Value::Num(n.round_to(scale).to_text())).unwrap_or(value)
        }
        _ => value,
    }
}

/// Whether a number's text has no digit but a whole number's.
fn whole_text(text: &str) -> bool {
    let digits = text.trim().strip_prefix(['-', '+']).unwrap_or(text.trim());
    !digits.is_empty() && digits.bytes().all(|b| b.is_ascii_digit())
}

/// Whether the parameter or variable `name` holds a whole value of a type
/// with fractions.
pub(super) fn whole_of_a_fractional_type(name: &str, env: &dyn Env) -> bool {
    matches!(env.number(name), Some((NumberType::Decimal(_) | NumberType::Float, Some(text))) if whole_text(&text))
}

fn arithmetic(t: Option<&Token>) -> bool {
    t.is_some_and(|t| ["+", "-", "*", "/", "%"].iter().any(|o| t.is_op(o)))
}

/// Whether the operand at `tokens[at]` stands in an expression that divides:
/// a `/` between the commas and the clauses around it. One compared as it is
/// does not.
pub(super) fn divided(tokens: &[Token], at: usize) -> bool {
    const ENDS: &[&str] = &["WHERE", "BY", "ON", "HAVING", "SELECT", "FROM", "GROUP", "ORDER", "JOIN", "VALUES", "SET", "OFFSET", "FETCH", "TOP"];
    let ends = |t: &Token| ENDS.iter().any(|w| t.is_word(w));
    let compares = |t: &Token| ["=", "<>", "!=", "<", "<=", ">", ">="].iter().any(|o| t.is_op(o));
    let before = at.checked_sub(1).map(|k| &tokens[k]);
    if before.is_some_and(compares) && tokens.get(at + 1).is_none_or(|t| t.is_word("AND") || t.is_word("OR")) {
        return false;
    }
    // A comma inside parentheses this operand is not in separates others.
    let mut depth = 0i32;
    for t in tokens[..at].iter().rev() {
        if t.is_op(")") {
            depth += 1;
        } else if t.is_op("(") {
            depth = (depth - 1).max(0);
        } else if t.is_op("/") {
            return true;
        } else if depth == 0 && (t.is_op(",") || ends(t)) {
            break;
        }
    }
    depth = 0;
    for t in &tokens[at + 1..] {
        if t.is_op("(") {
            depth += 1;
        } else if t.is_op(")") {
            depth = (depth - 1).max(0);
        } else if t.is_op("/") {
            return true;
        } else if depth == 0 && (t.is_op(",") || ends(t)) {
            break;
        }
    }
    false
}

/// Whether a call of `name` takes a number of any type and gives one, so that
/// its argument may be a numeric. Any other function may take a whole number
/// alone (`SUBSTRING`, `DATEADD`, one of the database's own).
pub(super) fn takes_any_number(name: &str) -> bool {
    crate::sqlcompat::is_keyword_before_paren(name)
        || matches!(
            name.to_ascii_uppercase().as_str(),
            "ISNULL" | "COALESCE" | "NULLIF" | "IIF" | "GREATEST" | "LEAST" | "ROUND" | "ABS" | "CEILING" | "FLOOR" | "SIGN" | "SQRT"
                | "SQUARE" | "POWER" | "EXP" | "LOG" | "LOG10" | "SUM" | "AVG" | "MIN" | "MAX" | "COUNT" | "COUNT_BIG" | "CAST"
                | "CONVERT" | "TRY_CAST" | "TRY_CONVERT"
        )
}

/// What a value is, as far as its cut goes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Sort {
    /// NULL, or an operator.
    Null,
    /// A whole number, or no number at all: nothing to cut.
    Whole,
    Fraction,
    /// A fraction beside a parameter or a variable that is NULL: `trunc` may
    /// be given a constant of no type.
    Given,
    Unknown,
}

impl Sort {
    fn with(self, other: Sort) -> Sort {
        use Sort::*;
        match (self, other) {
            (Null, x) | (x, Null) => x,
            (Unknown, _) | (_, Unknown) => Unknown,
            (Given, _) | (_, Given) => Given,
            (Fraction, _) | (_, Fraction) => Fraction,
            (Whole, Whole) => Whole,
        }
    }

    pub(super) fn cuts(self) -> bool {
        matches!(self, Sort::Fraction | Sort::Given)
    }
}

/// `value`, already or still to be rewritten, cut toward zero where `sort`
/// says it has a fraction.
pub(super) fn cut(value: Vec<Token>, sort: Sort) -> Vec<Token> {
    let mut open = Token::op("(");
    open.space = false;
    let (before, after) = match sort {
        Sort::Fraction => ("trunc", ")"),
        // Through its text, which a NULL of no type has too.
        Sort::Given => ("trunc(CAST(CAST", "AS text) AS numeric))"),
        _ => return value,
    };
    let mut out = vec![Token::raw(before), open];
    out.extend(value);
    out.push(if after == ")" { Token::op(")") } else { Token::raw(after) });
    out
}

/// What the value of `tokens` (as written) is, its columns those of
/// [`Cx::columns`].
pub(super) fn sort_of(tokens: &[Token], cx: &Cx) -> Sort {
    if tokens.is_empty() || tokens.len() > 2_000 {
        return Sort::Unknown;
    }
    let divides = !cx.keep_whole && tokens.iter().any(|t| t.is_op("/"));
    value(tokens, divides, cx)
}

fn value(tokens: &[Token], divides: bool, cx: &Cx) -> Sort {
    crate::core::stack_limit::must();
    let mut all = Sort::Null;
    let mut i = 0;
    while i < tokens.len() {
        let (one, next) = match &tokens[i].tok {
            Tok::Num(n) => (if whole_text(n) { Sort::Whole } else { Sort::Fraction }, i + 1),
            Tok::Str(_) | Tok::Hex(_) | Tok::SysVar(_) => (Sort::Whole, i + 1),
            Tok::UserVar(name) => (variable(name, divides, cx.env), i + 1),
            Tok::Param(_) | Tok::Raw(_) => (Sort::Unknown, i + 1),
            Tok::Op(o) if o == "(" => {
                let Some(close) = matching_paren(tokens, i) else { return Sort::Unknown };
                if kw(tokens, i + 1, "SELECT") {
                    return Sort::Unknown;
                }
                (value(&tokens[i + 1..close], divides, cx), close + 1)
            }
            Tok::Op(o) if arithmetic(Some(&tokens[i])) || o == ")" => (Sort::Null, i + 1),
            Tok::Op(_) => return Sort::Unknown,
            Tok::Word(_) | Tok::Quoted(_) => word(tokens, i, divides, cx),
        };
        all = all.with(one);
        i = next;
    }
    all
}

fn variable(name: &str, divides: bool, env: &dyn Env) -> Sort {
    match env.number(name) {
        Some((NumberType::Whole, _)) => Sort::Whole,
        Some((_, None)) => Sort::Given,
        // Written with digits alone but where a division reads it.
        Some((_, Some(text))) if whole_text(&text) && !divides => Sort::Whole,
        Some(_) => Sort::Fraction,
        None => Sort::Whole,
    }
}

/// The operand that starts with the word at `i`, and what follows it.
fn word(tokens: &[Token], i: usize, divides: bool, cx: &Cx) -> (Sort, usize) {
    if tokens[i].is_word("NULL") {
        return (Sort::Null, i + 1);
    }
    if tokens[i].is_word("CASE") {
        return case(tokens, i, divides, cx);
    }
    if tokens.get(i + 1).is_some_and(|p| p.is_op("(")) {
        let Some(close) = matching_paren(tokens, i + 1) else { return (Sort::Unknown, tokens.len()) };
        return (call_of(&tokens[i], &tokens[i + 2..close], divides, cx), close + 1);
    }
    let mut end = i + 1;
    while tokens.get(end).is_some_and(|d| d.is_op(".")) && tokens.get(end + 1).is_some_and(|c| c.ident().is_some()) {
        end += 2;
    }
    (column(&tokens[i..end], cx), end)
}

fn column(name: &[Token], cx: &Cx) -> Sort {
    use crate::core::db_type::DbType as D;
    let (qualifier, name) = match name {
        [c] => (None, c.ident()),
        [q, _, c] => (q.ident().map(str::to_lowercase), c.ident()),
        _ => return Sort::Unknown,
    };
    let Some(name) = name.map(str::to_lowercase) else { return Sort::Unknown };
    let mut found = None;
    if cx.with {
        return Sort::Unknown;
    }
    for (_, table) in cx.columns.iter().filter(|(label, _)| qualifier.as_ref().is_none_or(|q| q == label)) {
        // What a derived table or a function answers is not looked up.
        let Some(view) = table.as_deref().and_then(|t| cx.env.database().schema_view(&name_key(t))) else { return Sort::Unknown };
        if let Some(f) = view.schema().fields.iter().find(|f| !f.is_deleted && f.name == name) {
            found = Some(match &f.db_type {
                D::DECIMAL | D::F32 | D::F64 => Sort::Fraction,
                D::I8 | D::I16 | D::I32 | D::I64 | D::U8 | D::U16 | D::U32 | D::U64 => Sort::Whole,
                _ => Sort::Unknown,
            });
        }
        // A label stands for one relation.
        if qualifier.is_some() {
            break;
        }
    }
    found.unwrap_or(Sort::Unknown)
}

/// A CASE's results; its conditions are none.
fn case(tokens: &[Token], at: usize, divides: bool, cx: &Cx) -> (Sort, usize) {
    let (mut all, mut depth, mut nested) = (Sort::Null, 0i32, 0u32);
    let mut result: Option<usize> = None;
    for k in at + 1..tokens.len() {
        let t = &tokens[k];
        if t.is_op("(") {
            depth += 1;
        } else if t.is_op(")") {
            depth -= 1;
        } else if depth != 0 || tokens[k - 1].is_op(".") {
            continue;
        } else if t.is_word("CASE") {
            nested += 1;
        } else if nested > 0 {
            nested -= u32::from(t.is_word("END"));
        } else if ["WHEN", "THEN", "ELSE", "END"].iter().any(|w| t.is_word(w)) {
            if let Some(from) = result.take() {
                all = all.with(value(&tokens[from..k], divides, cx));
            }
            if t.is_word("END") {
                return (all, k + 1);
            }
            result = (!t.is_word("WHEN")).then_some(k + 1);
        }
    }
    (Sort::Unknown, tokens.len())
}

/// What a call answers. Of a function not named here it is not known, and so
/// of an aggregate of whole numbers but for one column's, which is cast to
/// SQL Server's type.
fn call_of(name: &Token, inner: &[Token], divides: bool, cx: &Cx) -> Sort {
    let args = split_commas(inner);
    let arg = |k: usize| args.get(k).map_or(Sort::Unknown, |a| value(a, divides, cx));
    let all = |from: usize| args.iter().skip(from).fold(Sort::Null, |all, a| all.with(value(a, divides, cx)));
    let fraction_or_unknown = |sort: Sort| if sort.cuts() { sort } else { Sort::Unknown };
    let of_type = |ty: &[Token]| match number_type(ty) {
        Some(NumberType::Whole) => Sort::Whole,
        Some(_) => Sort::Fraction,
        None => Sort::Unknown,
    };
    let aggregate = |f: &str| ["SUM", "AVG", "MIN", "MAX", "COUNT", "COUNT_BIG"].contains(&f);
    if cx.having && name.upper().is_some_and(|f| aggregate(&f)) {
        return Sort::Unknown;
    }
    match name.upper().as_deref() {
        Some("CAST" | "TRY_CAST") => find_top(inner, 0, &["AS"]).map_or(Sort::Unknown, |at| of_type(&inner[at + 1..])),
        Some("CONVERT" | "TRY_CONVERT") => args.first().map_or(Sort::Unknown, |ty| of_type(ty)),
        Some("ISNULL" | "COALESCE" | "GREATEST" | "LEAST") => all(0),
        Some("IIF") => all(1),
        Some("ABS" | "ROUND" | "MIN" | "MAX" | "NULLIF") => arg(0),
        Some("SUM" | "AVG") if integer_column_type(inner, cx).is_some() => Sort::Whole,
        Some("SUM" | "AVG" | "POWER") => fraction_or_unknown(arg(0)),
        Some("COUNT" | "COUNT_BIG" | "LEN" | "DATALENGTH" | "DATEDIFF" | "DATEDIFF_BIG" | "DATEPART" | "YEAR" | "MONTH" | "DAY") => Sort::Whole,
        _ => Sort::Unknown,
    }
}

/// The columns of `table` that hold whole numbers, in lower case.
pub(super) fn whole_columns(env: &dyn Env, table: &str) -> Vec<String> {
    use crate::core::db_type::DbType as D;
    let Some(view) = env.database().schema_view(&name_key(table)) else { return Vec::new() };
    view.schema()
        .fields
        .iter()
        .filter(|f| !f.is_deleted && matches!(f.db_type, D::I8 | D::I16 | D::I32 | D::I64 | D::U8 | D::U16 | D::U32 | D::U64))
        .map(|f| f.name.to_lowercase())
        .collect()
}

/// Which values of an INSERT into `table`, by place, go to a column that holds
/// whole numbers: of the columns it names, else of all but the identity.
pub(super) fn whole_places(env: &dyn Env, table: &str, named: &[String]) -> Vec<bool> {
    let whole = whole_columns(env, table);
    if !named.is_empty() {
        return named.iter().map(|n| whole.iter().any(|c| c.eq_ignore_ascii_case(n.trim_matches('"')))).collect();
    }
    let Some(view) = env.database().schema_view(&name_key(table)) else { return Vec::new() };
    let identity = identity_column(env.database(), table);
    view.schema()
        .fields
        .iter()
        .filter(|f| !f.is_deleted && !crate::core::rql::nullable::is_hidden(&f.name))
        .filter(|f| identity.as_deref() != Some(f.name.as_str()))
        .map(|f| whole.contains(&f.name.to_lowercase()))
        .collect()
}

/// `tokens`, a value a whole number is made of (`whole`) or anything else,
/// rewritten, and what it is: to be [`cut`], or, not known, as it was.
pub(super) fn rewritten(tokens: Vec<Token>, whole: bool, cx: &mut Cx) -> Result<(Vec<Token>, Sort), TsqlError> {
    if !whole {
        return Ok((rewrite_expr(tokens, cx)?, Sort::Whole));
    }
    let sort = sort_of(&tokens, cx);
    let outer = (cx.divides, cx.keep_whole);
    // `trunc` of an integer is a float, which has not all of its digits: each
    // number of a value that is cut is written as a numeric.
    cx.divides = sort.cuts();
    cx.keep_whole |= sort == Sort::Unknown;
    let value = rewrite_expr(tokens, cx);
    (cx.divides, cx.keep_whole) = outer;
    Ok((value?, sort))
}

/// [`rewritten`], and cut.
pub(super) fn stored(tokens: Vec<Token>, whole: bool, cx: &mut Cx) -> Result<Vec<Token>, TsqlError> {
    let (value, sort) = rewritten(tokens, whole, cx)?;
    Ok(cut(value, sort))
}

/// Whether a value among `tokens` may have a fraction.
fn may_have_fractions(tokens: &[Token], env: &dyn Env) -> bool {
    tokens.iter().any(|t| match &t.tok {
        Tok::Num(n) => !whole_text(n),
        Tok::UserVar(name) => matches!(env.number(name), Some((NumberType::Decimal(_) | NumberType::Float, Some(_)))),
        _ => false,
    })
}

/// An INSERT's rows (`(…), (…)`) with each value for a whole-number column
/// (`whole`, by place) cut, and whether one of them is not known, so that
/// they are all left as they were ([`Cx::keep_whole`]).
pub(super) fn stored_rows(rows: Vec<Token>, whole: &[bool], cx: &Cx) -> (Vec<Token>, bool) {
    if !whole.contains(&true) || !may_have_fractions(&rows, cx.env) {
        return (rows, false);
    }
    let mut cuts: Vec<(usize, usize, Sort)> = Vec::new();
    let (mut depth, mut place, mut start) = (0i32, 0usize, 0usize);
    for (k, t) in rows.iter().enumerate() {
        if depth == 1 && (t.is_op(",") || t.is_op(")")) {
            let v = &rows[start..k];
            if whole.get(place) == Some(&true) && may_have_fractions(v, cx.env) {
                let sort = sort_of(v, cx);
                if sort == Sort::Unknown {
                    return (rows, true);
                }
                if sort.cuts() {
                    cuts.push((start, k, sort));
                }
            }
            place += 1;
            start = k + 1;
        }
        if t.is_op("(") {
            depth += 1;
            if depth == 1 {
                (place, start) = (0, k + 1);
            }
        } else if t.is_op(")") {
            depth -= 1;
        }
    }
    let mut out = Vec::with_capacity(rows.len() + cuts.len() * 3);
    let mut from = 0;
    for (start, end, sort) in cuts {
        out.extend(rows[from..start].iter().cloned());
        out.extend(cut(rows[start..end].to_vec(), sort));
        from = end;
    }
    out.extend(rows[from..].iter().cloned());
    (out, false)
}

/// An INSERT's query with each value it gives a whole-number column
/// (`whole`, by place) cut. One whose rows its list alone does not give
/// (DISTINCT, GROUP BY, UNION, `*`) is left as it was, and no number of it is
/// then written as a numeric: `keep_whole` is the answer's second part.
pub(super) fn stored_query(select: Vec<Token>, whole: &[bool], cx: &mut Cx) -> (Vec<Token>, bool) {
    if !whole.contains(&true) || !kw(&select, 0, "SELECT") {
        return (select, whole.contains(&true));
    }
    let list = if kw(&select, 1, "TOP") {
        match select.get(2) {
            Some(open) if open.is_op("(") => matching_paren(&select, 2).map_or(select.len(), |close| close + 1),
            _ => 3,
        }
    } else {
        1
    };
    let end = find_top(&select, 1, &["FROM", "WHERE", "ORDER", "OPTION", "OFFSET"]).unwrap_or(select.len());
    let grouped = ["DISTINCT", "GROUP", "HAVING", "UNION", "EXCEPT", "INTERSECT", "INTO"];
    if list > end || find_top(&select, 1, &grouped).is_some() {
        return (select, true);
    }
    let items = split_commas(&select[list..end]);
    if items.len() != whole.len() || items.iter().any(|i| i.last().is_none_or(|t| t.is_op("*"))) {
        return (select, true);
    }
    let outer = std::mem::replace(&mut cx.columns, from_relations(&select, end));
    let mut out = select[..list].to_vec();
    let mut unknown = false;
    for (k, item) in items.into_iter().enumerate() {
        if k > 0 {
            out.push(Token::op(","));
        }
        let (expr, alias) = split_alias(&item);
        let sort = if whole[k] { sort_of(&expr, cx) } else { Sort::Whole };
        unknown |= sort == Sort::Unknown;
        if !sort.cuts() {
            out.extend(item);
            continue;
        }
        out.extend(cut(expr, sort));
        if let Some(alias) = alias {
            out.push(Token::word("AS"));
            out.push(Token::raw(quote_ident(&alias)));
        }
    }
    cx.columns = outer;
    if unknown {
        return (select, true);
    }
    out.extend(select[end..].iter().cloned());
    (out, false)
}
