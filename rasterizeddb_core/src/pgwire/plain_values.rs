//! The value of a plain expression of a PL/pgSQL body, worked out where it
//! stands: variables, numbers, texts and booleans with the operators between
//! them, `CASE` and the like.
//!
//! Any other expression is a query of its own (`value_of`), which passes
//! everything a client's statement does. A body that is run for each of a
//! hundred thousand rows spent all its time on that way, for `i` and
//! `n > 0`.
//!
//! What is not certain to be the same as the query gives is left to it
//! (`None`): another type, a name that is no variable, a sort of texts, and
//! whatever fails, for the query makes the error.

use super::*;
use crate::core::rql::pg_numeric::PgNum;
use std::cmp::Ordering;

type Vars = [(String, String, Option<String>)];

/// How deep the parts of an expression are in each other at most.
const DEEPEST: u32 = 48;

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Ty {
    Small,
    Int,
    Big,
    Numeric,
    Text,
    Bool,
    /// A quoted constant, or a NULL, with no type of its own.
    Unknown,
}

impl Ty {
    /// The type of the name `name`, one without a length.
    fn named(name: &str) -> Option<Ty> {
        const NAMES: [(&str, Ty); 13] = [
            ("smallint", Ty::Small),
            ("int2", Ty::Small),
            ("integer", Ty::Int),
            ("int", Ty::Int),
            ("int4", Ty::Int),
            ("bigint", Ty::Big),
            ("int8", Ty::Big),
            ("numeric", Ty::Numeric),
            ("decimal", Ty::Numeric),
            ("text", Ty::Text),
            ("varchar", Ty::Text),
            ("boolean", Ty::Bool),
            ("bool", Ty::Bool),
        ];
        let name = name.trim();
        NAMES.iter().find(|(known, _)| known.eq_ignore_ascii_case(name)).map(|(_, ty)| *ty)
    }

    /// The type of a variable declared as `ty`, whose value has the length
    /// already.
    fn of_variable(ty: &str) -> Option<Ty> {
        if ty.is_empty() {
            return Some(Ty::Unknown);
        }
        if let Some(ty) = Ty::named(ty) {
            return Some(ty);
        }
        if ty.ends_with(']') {
            return None;
        }
        match ty.split('(').next().unwrap_or(ty) {
            "varchar" | "character varying" => Some(Ty::Text),
            "numeric" | "decimal" => Some(Ty::Numeric),
            _ => None,
        }
    }

    fn is_whole(self) -> bool {
        matches!(self, Ty::Small | Ty::Int | Ty::Big)
    }

    fn is_number(self) -> bool {
        self.is_whole() || self == Ty::Numeric
    }

    fn is_text(self) -> bool {
        matches!(self, Ty::Text | Ty::Unknown)
    }

    /// Whether a whole number of this type may be `n`.
    fn holds(self, n: i64) -> bool {
        match self {
            Ty::Small => i16::try_from(n).is_ok(),
            Ty::Int => i32::try_from(n).is_ok(),
            _ => true,
        }
    }

    /// As `trigger_records::type_of_oid` names what a query gives.
    fn name(self) -> &'static str {
        match self {
            Ty::Small => "smallint",
            Ty::Int => "integer",
            Ty::Big => "bigint",
            Ty::Numeric => "numeric",
            Ty::Bool => "boolean",
            Ty::Text | Ty::Unknown => "text",
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
enum Val {
    Null,
    Whole(i64),
    Number(PgNum),
    Text(String),
    Truth(bool),
    /// Working it out is an error, where it is worked out at all: not in the
    /// branch of a `CASE` that is not taken.
    Fails,
}

#[derive(Clone, Debug)]
struct Given {
    ty: Ty,
    val: Val,
    /// Of constants alone, which PostgreSQL works out before it runs.
    fixed: bool,
}

impl Given {
    /// `None` for constants that fail: they do wherever they stand.
    fn new(ty: Ty, val: Val, fixed: bool) -> Option<Given> {
        (!fixed || val != Val::Fails).then_some(Given { ty, val, fixed })
    }

    fn whole(ty: Ty, n: Option<i64>, fixed: bool) -> Option<Given> {
        Given::new(ty, n.filter(|n| ty.holds(*n)).map_or(Val::Fails, Val::Whole), fixed)
    }

    fn truth(value: Option<bool>, fixed: bool) -> Option<Given> {
        Given::new(Ty::Bool, value.map_or(Val::Null, Val::Truth), fixed)
    }

    fn number(&self) -> Option<PgNum> {
        match &self.val {
            Val::Whole(n) => Some(PgNum::int(i128::from(*n))),
            Val::Number(n) => Some(*n),
            _ => None,
        }
    }

    /// As a cast to `text` writes it.
    fn text(&self) -> Option<String> {
        match &self.val {
            Val::Whole(n) => Some(n.to_string()),
            Val::Number(n) => Some(n.to_text()),
            Val::Text(text) => Some(text.clone()),
            Val::Truth(is) => Some(if *is { "true" } else { "false" }.to_string()),
            Val::Null | Val::Fails => None,
        }
    }

    /// A condition's value: `Some(None)` for an unknown one, `None` for what
    /// is none.
    fn condition(&self) -> Option<Option<bool>> {
        match self.val {
            Val::Truth(is) => Some(Some(is)),
            Val::Null if matches!(self.ty, Ty::Bool | Ty::Unknown) => Some(None),
            _ => None,
        }
    }
}

/// A plain whole or decimal number, as PostgreSQL writes one.
fn written_number(text: &str) -> Option<PgNum> {
    let digits = text.strip_prefix('-').unwrap_or(text);
    let (whole, places) = digits.split_once('.').unwrap_or((digits, "0"));
    let all = |part: &str| !part.is_empty() && part.bytes().all(|b| b.is_ascii_digit());
    if !all(whole) || !all(places) || digits.len() > 30 {
        return None;
    }
    crate::core::rql::pg_numeric::parse_text(text)
}

/// The value `text` of a type, as it is kept in a variable or written as a
/// quoted constant; `None` where it is written another way.
fn read(ty: Ty, text: &str) -> Option<Val> {
    Some(match ty {
        Ty::Small | Ty::Int | Ty::Big => {
            let digits = text.strip_prefix('-').unwrap_or(text);
            if digits.is_empty() || !digits.bytes().all(|b| b.is_ascii_digit()) {
                return None;
            }
            Val::Whole(text.parse::<i64>().ok().filter(|n| ty.holds(*n))?)
        }
        Ty::Numeric => Val::Number(written_number(text)?),
        Ty::Bool => match text {
            "t" | "true" => Val::Truth(true),
            "f" | "false" => Val::Truth(false),
            _ => return None,
        },
        Ty::Text | Ty::Unknown => Val::Text(text.to_string()),
    })
}

#[derive(Clone, Debug, PartialEq)]
enum Token<'a> {
    Number(&'a str),
    Quoted(String),
    Word(&'a str),
    /// `$1`.
    Place(&'a str),
    Sign(&'static str),
}

/// `text` in its words and signs; `None` where it has others than are read
/// here.
fn tokens(text: &str) -> Option<Vec<Token<'_>>> {
    const SIGNS: [&str; 13] = ["+", "-", "*", "/", "%", "=", "<", ">", "<=", ">=", "<>", "!=", "||"];
    let bytes = text.as_bytes();
    let mut out = Vec::with_capacity(8);
    let mut i = 0;
    while i < bytes.len() {
        let start = i;
        let run = |from: usize, of: &dyn Fn(u8) -> bool| from + bytes[from..].iter().take_while(|b| of(**b)).count();
        let of_word = |b: u8| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'$') || !b.is_ascii();
        match bytes[i] {
            b if b.is_ascii_whitespace() => i += 1,
            b'\'' => {
                i = crate::core::sql_scan::string_literal_end(bytes, i, false);
                let inner = text.get(start + 1..i.checked_sub(1)?).filter(|_| bytes[i - 1] == b'\'')?;
                // (What a backslash is, a setting says.)
                if inner.contains('\\') || inner.matches('\'').count() % 2 != 0 {
                    return None;
                }
                out.push(Token::Quoted(inner.replace("''", "'")));
            }
            b'0'..=b'9' => {
                i = run(i, &|b: u8| b.is_ascii_digit());
                if bytes.get(i) == Some(&b'.') {
                    i = run(i + 1, &|b: u8| b.is_ascii_digit());
                }
                if text[start..i].ends_with('.') || bytes.get(i).is_some_and(|b| of_word(*b) || *b == b'.') {
                    return None;
                }
                out.push(Token::Number(&text[start..i]));
            }
            b'$' => {
                i = run(i + 1, &|b: u8| b.is_ascii_digit());
                if i == start + 1 || bytes.get(i).is_some_and(|b| of_word(*b)) {
                    return None;
                }
                out.push(Token::Place(&text[start..i]));
            }
            b if b.is_ascii_alphabetic() || b == b'_' => {
                i = run(i, &of_word);
                // (`E'…'`, `date '…'`.)
                let word = &text[start..i];
                if !word.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_') || bytes.get(i) == Some(&b'\'') {
                    return None;
                }
                out.push(Token::Word(word));
            }
            b'(' | b')' | b',' | b'.' => {
                i += 1;
                out.push(Token::Sign(match bytes[start] {
                    b'(' => "(",
                    b')' => ")",
                    b',' => ",",
                    _ => ".",
                }));
            }
            b':' if bytes.get(i + 1) == Some(&b':') => {
                i += 2;
                out.push(Token::Sign("::"));
            }
            _ => {
                let of_sign = |b: u8| b"+-*/<>=~!@#%^&|`?".contains(&b);
                i = run(i, &of_sign);
                let mut sign = &text[start..i];
                // (A comment.)
                if sign.is_empty() || sign.contains("--") || sign.contains("/*") {
                    return None;
                }
                // As PostgreSQL ends one: `2*-1` is a `*` and a `-`.
                while sign.len() > 1 && sign.ends_with(['+', '-']) && !sign.contains(['~', '!', '@', '#', '%', '^', '&', '|', '`', '?']) {
                    sign = &sign[..sign.len() - 1];
                }
                i = start + sign.len();
                out.push(Token::Sign(SIGNS.iter().copied().find(|known| *known == sign)?));
            }
        }
    }
    Some(out)
}

struct Reader<'a> {
    database: &'a Database,
    vars: &'a Vars,
    tokens: Vec<Token<'a>>,
    at: usize,
    depth: u32,
}

impl<'a> Reader<'a> {
    fn word_at(&self, at: usize, word: &str) -> bool {
        matches!(self.tokens.get(at), Some(Token::Word(w)) if w.eq_ignore_ascii_case(word))
    }

    fn sign_at(&self, at: usize, sign: &str) -> bool {
        matches!(self.tokens.get(at), Some(Token::Sign(s)) if *s == sign)
    }

    /// Goes past `word` where it is next.
    fn word(&mut self, word: &str) -> bool {
        let is = self.word_at(self.at, word);
        self.at += usize::from(is);
        is
    }

    fn sign(&mut self, sign: &str) -> bool {
        let is = self.sign_at(self.at, sign);
        self.at += usize::from(is);
        is
    }

    /// The one of `signs` that is next, which is gone past.
    fn one_of(&mut self, signs: &[&'static str]) -> Option<&'static str> {
        signs.iter().copied().find(|sign| self.sign(sign))
    }

    fn expression(&mut self) -> Option<Given> {
        self.depth += 1;
        if self.depth > DEEPEST {
            return None;
        }
        let mut left = self.all_of()?;
        while self.word("OR") {
            let right = self.all_of()?;
            left = joined(&left, &right, true)?;
        }
        self.depth -= 1;
        Some(left)
    }

    fn all_of(&mut self) -> Option<Given> {
        let mut left = self.negated()?;
        while self.word("AND") {
            let right = self.negated()?;
            left = joined(&left, &right, false)?;
        }
        Some(left)
    }

    fn negated(&mut self) -> Option<Given> {
        let mut times = 0;
        while self.word("NOT") {
            times += 1;
        }
        let of = self.tested()?;
        if times == 0 {
            return Some(of);
        }
        // (`NOT` of what is no condition is an error, twice too.)
        let not = times % 2 == 1;
        if of.val == Val::Fails {
            return (of.ty == Ty::Bool).then_some(of);
        }
        Given::truth(of.condition()?.map(|is| is != not), of.fixed)
    }

    /// `… IS NULL` and its kin.
    fn tested(&mut self) -> Option<Given> {
        let of = self.compared()?;
        if !self.word("IS") {
            return Some(of);
        }
        let not = self.word("NOT");
        if self.word("DISTINCT") {
            if !self.word("FROM") {
                return None;
            }
            let other = self.compared()?;
            let equal = compare("=", &of, &other)?;
            let fixed = equal.fixed;
            if equal.val == Val::Fails {
                return Some(equal);
            }
            let same = match (&of.val, &other.val) {
                (Val::Null, Val::Null) => true,
                (Val::Null, _) | (_, Val::Null) => false,
                _ => equal.val == Val::Truth(true),
            };
            return Given::truth(Some(same == not), fixed);
        }
        let is = if self.word("NULL") {
            of.val == Val::Null
        } else {
            let wanted = if self.word("TRUE") {
                true
            } else if self.word("FALSE") {
                false
            } else {
                return None;
            };
            if of.val != Val::Fails {
                of.condition()? == Some(wanted)
            } else if of.ty == Ty::Bool {
                false
            } else {
                return None;
            }
        };
        if of.val == Val::Fails {
            return Given::new(Ty::Bool, Val::Fails, of.fixed);
        }
        Given::truth(Some(is != not), of.fixed)
    }

    fn compared(&mut self) -> Option<Given> {
        let left = self.ranged()?;
        match self.one_of(&["=", "<>", "!=", "<=", ">=", "<", ">"]) {
            Some(sign) => compare(sign, &left, &self.ranged()?),
            None => Some(left),
        }
    }

    /// `… BETWEEN a AND b`, `… IN (a, b)`.
    fn ranged(&mut self) -> Option<Given> {
        let of = self.written()?;
        let not = self.word_at(self.at, "NOT") && (self.word_at(self.at + 1, "BETWEEN") || self.word_at(self.at + 1, "IN"));
        self.at += usize::from(not);
        let is = if self.word("BETWEEN") {
            let low = self.written()?;
            if !self.word("AND") {
                return None;
            }
            let high = self.written()?;
            joined(&compare(">=", &of, &low)?, &compare("<=", &of, &high)?, false)?
        } else if self.word("IN") {
            if !self.sign("(") {
                return None;
            }
            let mut found: Option<Given> = None;
            for one in self.list()? {
                let equal = compare("=", &of, &one)?;
                found = Some(match found {
                    Some(before) => joined(&before, &equal, true)?,
                    None => equal,
                });
            }
            found?
        } else {
            return Some(of);
        };
        match is.val {
            Val::Fails => Some(is),
            _ if not => Given::truth(is.condition()?.map(|is| !is), is.fixed),
            _ => Some(is),
        }
    }

    /// Expressions to the parenthesis that closes them.
    fn list(&mut self) -> Option<Vec<Given>> {
        let mut out = vec![self.expression()?];
        while self.sign(",") {
            out.push(self.expression()?);
        }
        self.sign(")").then_some(out)
    }

    /// `a || b`.
    fn written(&mut self) -> Option<Given> {
        let mut left = self.sum()?;
        while self.sign("||") {
            let right = self.sum()?;
            let may = |given: &Given| given.ty.is_text() || given.ty.is_number();
            if !may(&left) || !may(&right) || !(left.ty.is_text() || right.ty.is_text()) {
                return None;
            }
            let fixed = left.fixed && right.fixed;
            let val = match (&left.val, &right.val) {
                (Val::Fails, _) | (_, Val::Fails) => Val::Fails,
                (Val::Null, _) | (_, Val::Null) => Val::Null,
                _ => Val::Text(left.text()? + &right.text()?),
            };
            left = Given::new(Ty::Text, val, fixed)?;
        }
        Some(left)
    }

    fn sum(&mut self) -> Option<Given> {
        let mut left = self.product()?;
        while let Some(sign) = self.one_of(&["+", "-"]) {
            left = computed(sign, &left, &self.product()?)?;
        }
        Some(left)
    }

    fn product(&mut self) -> Option<Given> {
        let mut left = self.signed()?;
        while let Some(sign) = self.one_of(&["*", "/", "%"]) {
            left = computed(sign, &left, &self.signed()?)?;
        }
        Some(left)
    }

    fn signed(&mut self) -> Option<Given> {
        let mut signs = 0;
        let mut minus = false;
        while let Some(sign) = self.one_of(&["+", "-"]) {
            signs += 1;
            minus = minus != (sign == "-");
        }
        let of = self.cast()?;
        if signs == 0 {
            return Some(of);
        }
        if signs > 1 || !of.ty.is_number() {
            return None;
        }
        match &of.val {
            _ if !minus => Some(of),
            Val::Whole(n) => Given::whole(of.ty, n.checked_neg(), of.fixed),
            Val::Number(n) => Given::new(of.ty, Val::Number(PgNum { m: n.m.checked_neg()?, s: n.s }), of.fixed),
            _ => Some(of),
        }
    }

    /// `…::type`.
    fn cast(&mut self) -> Option<Given> {
        let mut of = self.value()?;
        while self.sign("::") {
            of = as_type(of, self.type_name()?)?;
        }
        Some(of)
    }

    fn type_name(&mut self) -> Option<Ty> {
        let Some(Token::Word(name)) = self.tokens.get(self.at) else { return None };
        let ty = Ty::named(name)?;
        self.at += 1;
        // (A length.)
        (!self.sign_at(self.at, "(")).then_some(ty)
    }

    fn value(&mut self) -> Option<Given> {
        let token = self.tokens.get(self.at)?.clone();
        self.at += 1;
        match token {
            Token::Number(text) => {
                let number = written_number(text)?;
                match i64::try_from(number.m).ok().filter(|_| !text.contains('.')) {
                    Some(n) => Given::whole(if Ty::Int.holds(n) { Ty::Int } else { Ty::Big }, Some(n), true),
                    None if text.contains('.') => Given::new(Ty::Numeric, Val::Number(number), true),
                    None => None,
                }
            }
            Token::Quoted(text) => Given::new(Ty::Unknown, Val::Text(text), true),
            Token::Place(name) => self.variable(self.vars.iter().rposition(|(n, _, _)| n == name)?),
            Token::Sign("(") => {
                let of = self.expression()?;
                self.sign(")").then_some(of)
            }
            Token::Sign(_) => None,
            Token::Word(word) => self.of_word(word),
        }
    }

    /// The value of the variable at `at`.
    fn variable(&self, at: usize) -> Option<Given> {
        let (_, ty, value) = &self.vars[at];
        let ty = Ty::of_variable(ty)?;
        let val = match value {
            Some(value) => read(ty, value)?,
            None => Val::Null,
        };
        Given::new(ty, val, false)
    }

    /// Where the innermost variable of the name `word` is, in small letters.
    fn place(&self, word: &str) -> Option<usize> {
        let same = |name: &str| name.len() == word.len() && name.bytes().zip(word.bytes()).all(|(n, w)| n == w.to_ascii_lowercase());
        self.vars.iter().rposition(|(name, _, _)| same(name))
    }

    fn of_word(&mut self, word: &'a str) -> Option<Given> {
        let is = |name: &str| word.eq_ignore_ascii_case(name);
        if is("NULL") {
            return Given::new(Ty::Unknown, Val::Null, true);
        }
        if is("TRUE") || is("FALSE") {
            return Given::truth(Some(is("TRUE")), true);
        }
        if is("CASE") {
            return self.case();
        }
        let at = self.place(word);
        if self.sign("(") {
            // (A variable of the name is written there by a body's query.)
            return if at.is_some() { None } else { self.call(word) };
        }
        // A trigger's own names go before a variable's.
        if word.len() > 3 && word.as_bytes()[..3].eq_ignore_ascii_case(b"tg_") {
            return None;
        }
        let at = at?;
        if self.vars[at].1 != RECORD {
            return if self.sign_at(self.at, ".") { None } else { self.variable(at) };
        }
        if is("NEW") || is("OLD") || !self.sign(".") {
            return None;
        }
        let Some(Token::Word(field)) = self.tokens.get(self.at) else { return None };
        let field = format!("{word}.{field}");
        self.at += 1;
        if self.sign_at(self.at, ".") || self.sign_at(self.at, "(") {
            return None;
        }
        self.variable(self.place(&field)?)
    }

    /// `CASE …` past its first word.
    fn case(&mut self) -> Option<Given> {
        let operand = if self.word_at(self.at, "WHEN") { None } else { Some(self.expression()?) };
        let mut branches: Vec<(Option<Given>, Given)> = Vec::new();
        while self.word("WHEN") {
            let tested = self.expression()?;
            let tested = match &operand {
                Some(operand) => compare("=", operand, &tested)?,
                None => tested,
            };
            if !self.word("THEN") {
                return None;
            }
            branches.push((Some(tested), self.expression()?));
        }
        if branches.is_empty() {
            return None;
        }
        branches.push(match self.word("ELSE") {
            true => (None, self.expression()?),
            false => (None, Given::new(Ty::Unknown, Val::Null, true)?),
        });
        if !self.word("END") {
            return None;
        }
        let ty = common(branches.iter().map(|(_, value)| value))?;
        let fixed = branches.iter().all(|(tested, value)| value.fixed && tested.as_ref().is_none_or(|t| t.fixed));
        // (Every condition is one, also those that are not come to.)
        let mut taken = None;
        for (tested, value) in branches {
            let holds = match &tested {
                None => true,
                Some(tested) if tested.val == Val::Fails => {
                    if tested.ty != Ty::Bool {
                        return None;
                    }
                    if taken.is_none() {
                        return Given::new(ty, Val::Fails, fixed);
                    }
                    false
                }
                Some(tested) => tested.condition()? == Some(true),
            };
            if holds && taken.is_none() {
                taken = Some(value);
            }
        }
        of_common(taken?, ty, fixed)
    }

    /// A call of `name`, past its parenthesis: what is no function to
    /// PostgreSQL, and some few that are.
    fn call(&mut self, name: &str) -> Option<Given> {
        let is = |word: &str| name.eq_ignore_ascii_case(word);
        if is("CAST") {
            let of = self.expression()?;
            if !self.word("AS") {
                return None;
            }
            let ty = self.type_name()?;
            return if self.sign(")") { as_type(of, ty) } else { None };
        }
        const KNOWN: [&str; 9] = ["coalesce", "nullif", "greatest", "least", "length", "upper", "lower", "abs", "mod"];
        let known = KNOWN.iter().copied().find(|known| is(known))?;
        if self.database.functions.may_hold(known) {
            return None;
        }
        let args = self.list()?;
        let fixed = args.iter().all(|arg| arg.fixed);
        match (known, args.as_slice()) {
            ("coalesce", args) => {
                let ty = common(args.iter())?;
                let first = args.iter().find(|arg| arg.val != Val::Null);
                match first {
                    Some(first) => of_common(first.clone(), ty, fixed),
                    None => Given::new(ty, Val::Null, fixed),
                }
            }
            ("nullif", [of, other]) => {
                // (Its type is the one they are compared at.)
                if of.ty.is_whole() && other.ty == Ty::Numeric {
                    return None;
                }
                let equal = compare("=", of, other)?;
                let val = match equal.val {
                    Val::Fails => Val::Fails,
                    Val::Truth(true) => Val::Null,
                    _ => of.val.clone(),
                };
                Given::new(of.ty, val, fixed)
            }
            ("greatest" | "least", args) => {
                let ty = common(args.iter()).filter(|ty| ty.is_whole())?;
                if args.iter().any(|arg| arg.val == Val::Fails) {
                    return Given::new(ty, Val::Fails, fixed);
                }
                let numbers = args.iter().filter_map(|arg| match arg.val {
                    Val::Whole(n) => Some(n),
                    _ => None,
                });
                let found = if known == "least" { numbers.min() } else { numbers.max() };
                Given::new(ty, found.map_or(Val::Null, Val::Whole), fixed)
            }
            ("length", [of]) if of.ty.is_text() => {
                let val = match &of.val {
                    Val::Text(text) => Val::Whole(i64::from(i32::try_from(text.chars().count()).ok()?)),
                    other => other.clone(),
                };
                Given::new(Ty::Int, val, fixed)
            }
            ("upper" | "lower", [of]) if of.ty.is_text() => {
                let val = match &of.val {
                    // (How others are written large, a locale says.)
                    Val::Text(text) if !text.is_ascii() => return None,
                    Val::Text(text) if known == "upper" => Val::Text(text.to_ascii_uppercase()),
                    Val::Text(text) => Val::Text(text.to_ascii_lowercase()),
                    other => other.clone(),
                };
                Given::new(Ty::Text, val, fixed)
            }
            ("abs", [of]) if of.ty.is_number() => match &of.val {
                Val::Whole(n) => Given::whole(of.ty, n.checked_abs(), fixed),
                Val::Number(n) => Given::new(of.ty, Val::Number(n.abs()?), fixed),
                _ => Some(of.clone()),
            },
            ("mod", [of, by]) => computed("%", of, by),
            _ => None,
        }
    }
}

/// `a OR b`, or `a AND b`.
fn joined(left: &Given, right: &Given, or: bool) -> Option<Given> {
    let fixed = left.fixed && right.fixed;
    let truth = |given: &Given| match given.val {
        Val::Fails => (given.ty == Ty::Bool).then_some(Err(())),
        _ => given.condition().map(Ok),
    };
    let (left, right) = (truth(left)?, truth(right)?);
    // (`or`: the value that settles it.)
    match (left, right) {
        (Err(()), _) => Given::new(Ty::Bool, Val::Fails, fixed),
        (Ok(Some(is)), _) if is == or => Given::truth(Some(or), fixed),
        (_, Err(())) => Given::new(Ty::Bool, Val::Fails, fixed),
        (_, Ok(Some(is))) if is == or => Given::truth(Some(or), fixed),
        (Ok(None), _) | (_, Ok(None)) => Given::truth(None, fixed),
        _ => Given::truth(Some(!or), fixed),
    }
}

/// Two numbers, two texts or two booleans compared; the order of texts is a
/// collation's.
fn compare(sign: &str, left: &Given, right: &Given) -> Option<Given> {
    let fixed = left.fixed && right.fixed;
    let bare_null = |given: &Given| given.ty == Ty::Unknown && given.val == Val::Null;
    let equality = matches!(sign, "=" | "<>" | "!=");
    let alike = left.ty.is_number() && right.ty.is_number()
        || equality && (left.ty.is_text() && right.ty.is_text() || left.ty == Ty::Bool && right.ty == Ty::Bool)
        || bare_null(left)
        || bare_null(right);
    if !alike {
        return None;
    }
    let order = match (&left.val, &right.val) {
        (Val::Fails, _) | (_, Val::Fails) => return Given::new(Ty::Bool, Val::Fails, fixed),
        (Val::Null, _) | (_, Val::Null) => return Given::truth(None, fixed),
        (Val::Whole(a), Val::Whole(b)) => a.cmp(b),
        (Val::Text(a), Val::Text(b)) => a.cmp(b),
        (Val::Truth(a), Val::Truth(b)) => a.cmp(b),
        _ => left.number()?.cmp_value(right.number()?),
    };
    let is = match sign {
        "=" => order == Ordering::Equal,
        "<>" | "!=" => order != Ordering::Equal,
        "<" => order == Ordering::Less,
        "<=" => order != Ordering::Greater,
        ">" => order == Ordering::Greater,
        ">=" => order != Ordering::Less,
        _ => return None,
    };
    Given::truth(Some(is), fixed)
}

/// `left sign right` of two numbers.
fn computed(sign: &str, left: &Given, right: &Given) -> Option<Given> {
    if !left.ty.is_number() || !right.ty.is_number() {
        return None;
    }
    let fixed = left.fixed && right.fixed;
    let ty = left.ty.max(right.ty);
    match (&left.val, &right.val) {
        (Val::Fails, _) | (_, Val::Fails) => return Given::new(ty, Val::Fails, fixed),
        (Val::Null, _) | (_, Val::Null) => return Given::new(ty, Val::Null, fixed),
        (Val::Whole(a), Val::Whole(b)) => {
            let value = match sign {
                "+" => a.checked_add(*b),
                "-" => a.checked_sub(*b),
                "*" => a.checked_mul(*b),
                "/" => a.checked_div(*b),
                "%" => a.checked_rem(*b),
                _ => return None,
            };
            return Given::whole(ty, value, fixed);
        }
        _ => {}
    }
    let (a, b) = (left.number()?, right.number()?);
    let value = match sign {
        "+" => a.add(b)?,
        "-" => a.sub(b)?,
        // (One that does not fit is shown with fewer places.)
        "*" => a.mul(b).filter(|v| v.s == a.s + b.s)?,
        "/" | "%" if b.m == 0 => return Given::new(ty, Val::Fails, fixed),
        "/" => a.div(b).ok()??,
        "%" => a.rem(b).ok()??,
        _ => return None,
    };
    Given::new(ty, Val::Number(value), fixed)
}

/// The type the branches of a `CASE` have in common, or the arguments of a
/// `COALESCE`; `None` where a quoted constant would be read as another.
fn common<'g>(values: impl Iterator<Item = &'g Given>) -> Option<Ty> {
    let (mut ty, mut quoted) = (None, false);
    for value in values {
        if value.ty == Ty::Unknown {
            quoted |= value.val != Val::Null;
            continue;
        }
        ty = Some(match ty {
            None => value.ty,
            Some(ty) if ty == value.ty => ty,
            Some(ty) if ty.is_number() && value.ty.is_number() => ty.max(value.ty),
            Some(_) => return None,
        });
    }
    let ty = ty.unwrap_or(Ty::Text);
    (!quoted || ty == Ty::Text).then_some(ty)
}

/// `value` as one of the type [`common`] found.
fn of_common(value: Given, ty: Ty, fixed: bool) -> Option<Given> {
    let val = match value.val {
        Val::Whole(n) if ty == Ty::Numeric => Val::Number(PgNum::int(i128::from(n))),
        val => val,
    };
    Given::new(ty, val, fixed)
}

/// `CAST(of AS ty)`.
fn as_type(of: Given, ty: Ty) -> Option<Given> {
    let fixed = of.fixed;
    // (No boolean from a number, nor a number from a boolean.)
    if !(of.ty == ty || of.ty.is_text() || ty == Ty::Text || of.ty.is_number() && ty.is_number()) {
        return None;
    }
    let val = match (&of.val, ty) {
        (Val::Null | Val::Fails, _) => of.val.clone(),
        (_, Ty::Text) => Val::Text(of.text()?),
        (Val::Text(text), _) => read(ty, text)?,
        (Val::Truth(_), _) => of.val.clone(),
        (_, Ty::Numeric) => Val::Number(of.number()?),
        (Val::Whole(n), _) => return Given::whole(ty, Some(*n), fixed),
        // (A half goes away from zero.)
        (Val::Number(n), _) => return Given::whole(ty, i64::try_from(n.round_to(0)?.m).ok(), fixed),
    };
    Given::new(ty, val, fixed)
}

fn given(database: &Database, text: &str, vars: &Vars) -> Option<Given> {
    let mut reader = Reader { database, vars, tokens: tokens(text)?, at: 0, depth: 0 };
    let given = reader.expression()?;
    (reader.at == reader.tokens.len() && given.val != Val::Fails).then_some(given)
}

/// The value of `text`, an expression that reads `vars`, and its type, as
/// `trigger_records::typed_value` gives them once they are written in.
pub(super) fn value(database: &Database, text: &str, vars: &Vars) -> Option<(Option<String>, &'static str)> {
    let given = given(database, text, vars)?;
    let shown = match &given.val {
        Val::Truth(is) => Some(if *is { "t" } else { "f" }.to_string()),
        _ => given.text(),
    };
    Some((shown, given.ty.name()))
}

/// Whether the condition `text` holds; `None` where that is a query's to say.
pub(super) fn holds(database: &Database, text: &str, vars: &Vars) -> Option<bool> {
    given(database, text, vars)?.condition().map(|is| is == Some(true))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn vars() -> Vec<(String, String, Option<String>)> {
        [
            ("found", "boolean", Some("f")),
            ("i", "integer", Some("7")),
            ("$1", "integer", Some("7")),
            ("s", "text", Some("it's")),
            ("n", "numeric(10,2)", Some("1.50")),
            ("b", "bigint", Some("3000000000")),
            ("z", "int", Some("0")),
            ("e", "integer", None),
            ("ok", "boolean", Some("t")),
            ("f", "double precision", Some("1.5")),
            ("r", "record", None),
            ("r.a", "integer", Some("4")),
            ("i", "int", Some("5")),
        ]
        .iter()
        .map(|(name, ty, value)| (name.to_string(), ty.to_string(), value.map(str::to_string)))
        .collect()
    }

    /// The values and the types of PostgreSQL 18.
    #[tokio::test]
    async fn a_plain_expression_is_worked_out() {
        let database = crate::replication::test_support::in_memory_database().await;
        let vars = vars();
        for (text, wanted, ty) in [
            ("i", Some("5"), "integer"),
            (" I + 1 ", Some("6"), "integer"),
            ("$1 * 2", Some("14"), "integer"),
            ("b + i", Some("3000000005"), "bigint"),
            ("2147483648", Some("2147483648"), "bigint"),
            ("i*-1", Some("-5"), "integer"),
            ("-7 / 2", Some("-3"), "integer"),
            ("-7 % 3", Some("-1"), "integer"),
            ("10 - 4 - 3", Some("3"), "integer"),
            ("2 + 3 * 4", Some("14"), "integer"),
            ("n + 1", Some("2.50"), "numeric"),
            ("n * 2.0", Some("3.000"), "numeric"),
            ("1.0 / 3", Some("0.33333333333333333333"), "numeric"),
            ("i::numeric / 3", Some("1.6666666666666667"), "numeric"),
            ("2.5::int", Some("3"), "integer"),
            ("(-2.5)::int", Some("-3"), "integer"),
            ("s || '-' || i", Some("it's-5"), "text"),
            ("'a' || 1 + 2", Some("a3"), "text"),
            ("s || NULL", None, "text"),
            ("'it''s' = s", Some("t"), "boolean"),
            ("i = 5.0 AND NOT found", Some("t"), "boolean"),
            ("e > 1", None, "boolean"),
            ("e > 1 OR ok", Some("t"), "boolean"),
            ("e IS NULL", Some("t"), "boolean"),
            ("i IS NOT NULL", Some("t"), "boolean"),
            ("e IS DISTINCT FROM i", Some("t"), "boolean"),
            ("e IS NOT DISTINCT FROM NULL", Some("t"), "boolean"),
            ("i BETWEEN 1 AND 5 AND ok", Some("t"), "boolean"),
            ("i NOT IN (1, 2)", Some("t"), "boolean"),
            ("i IN (1, NULL)", None, "boolean"),
            ("z <> 0 AND 10 / z > 1", Some("f"), "boolean"),
            ("CASE WHEN z = 0 THEN -1 ELSE 10 / z END", Some("-1"), "integer"),
            ("CASE i WHEN 5 THEN 'five' WHEN 6 THEN 'six' END", Some("five"), "text"),
            ("CASE WHEN ok THEN 1 ELSE 2.5 END", Some("1"), "numeric"),
            ("coalesce(e, i)", Some("5"), "integer"),
            ("nullif(i, 5)", None, "integer"),
            ("greatest(i, 3, e)", Some("5"), "integer"),
            ("length(s) + r.a", Some("8"), "integer"),
            ("upper(s)", Some("IT'S"), "text"),
            ("abs(z - i)", Some("5"), "integer"),
            ("mod(i, 3)", Some("2"), "integer"),
            ("CAST(('5') AS int)", Some("5"), "integer"),
            ("CAST((NULL) AS bigint)", None, "bigint"),
            ("CAST(('t') AS boolean)", Some("t"), "boolean"),
            ("ok::text", Some("true"), "text"),
            ("NULL", None, "text"),
        ] {
            assert_eq!(value(&database, text, &vars), Some((wanted.map(str::to_string), ty)), "{text}");
        }
        assert_eq!(holds(&database, "i > 4", &vars), Some(true));
        assert_eq!(holds(&database, "e > 4", &vars), Some(false));
    }

    /// Errors, and what may be read another way, are a query's.
    #[tokio::test]
    async fn anything_else_is_left_to_a_query() {
        let database = crate::replication::test_support::in_memory_database().await;
        let vars = vars();
        for text in [
            "", "1 / z", "10 / 0", "ok AND 1 / z > 0", "CASE WHEN ok THEN 1 ELSE 1 / 0 END", "2147483647 + 1", "i +", "i i", "f", "f + 1",
            "s > 'a'", "i = '5'", "s = 5", "i = 5 = ok", "unknown", "now()", "i::float8", "n::numeric(5,1)", "1e3", "E'a'", "'a\\b'",
            "i -- one", "i /* one */", "i ^ 2", "i%-1", "r", "r.b", "found.a", "tg_op", "\"i\"", "i[1]", "a.i", "upper('\u{e9}')",
            "(SELECT 1)", "ok || 'x'", "nullif(i, 2.5)", "NOT i", "CASE WHEN ok THEN 1 ELSE 'x' END", "1.", "$2", "'5'::int4 + ' 5'::int", "i, i",
        ] {
            assert_eq!(value(&database, text, &vars), None, "{text}");
        }
        assert_eq!(holds(&database, "i", &vars), None);
        assert_eq!(value(&database, &format!("{}1{}", "(".repeat(100), ")".repeat(100)), &vars), None);
    }
}
