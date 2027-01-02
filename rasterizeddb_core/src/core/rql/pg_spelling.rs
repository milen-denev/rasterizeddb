//! What a table keeps of an expression (a default, a `CHECK`, an index's
//! predicate), printed as PostgreSQL prints it: `CHECK (a>0 and b in ('x'))`
//! is `CHECK (((a > 0) AND (b = 'x'::text)))` there.
//!
//! PostgreSQL prints the tree it made of the text, each operator in
//! parentheses of its own and each cast it put in; a client that compares a
//! schema with its own reads that text. This reads the common forms, over the
//! types of the table's columns. Anything else (a function of the database's,
//! an operator not known here, a type with rules of its own) is `None`, and
//! the text is shown as it was written.

use crate::core::rql::catalog_model::{Column, Constraint, Index};
use crate::core::rql::catalog_views::pg_ident;

/// The longest text read, and how deep it may nest.
const MOST: usize = 4000;
const MAX_DEPTH: usize = 40;

/// The printed type of the column of a name, with the name as it is printed.
type Columns<'a> = &'a dyn Fn(&str) -> Option<(String, String)>;

/// `text`, the default of a column of the type `ty`.
fn default(text: &str, ty: &str) -> Option<String> {
    let node = read(text, &|_| None)?;
    match &node.kind {
        Kind::Null => None,
        Kind::Unknown(value) => literal(value, ty).map(|node| node.text),
        _ => Some(node.text),
    }
}

/// The printed type of the oid, of those read here.
fn type_of(oid: i64) -> Option<&'static str> {
    Some(match oid {
        16 => BOOLEAN,
        19 => "name",
        20 => "bigint",
        21 => "smallint",
        23 => "integer",
        25 => TEXT,
        114 => "json",
        700 => "real",
        701 => DOUBLE,
        1005 => "smallint[]",
        1007 => "integer[]",
        1009 => "text[]",
        1015 => "character varying[]",
        1016 => "bigint[]",
        1022 => "double precision[]",
        1042 => "bpchar",
        1043 => VARCHAR,
        1082 => "date",
        1083 => TIME,
        1114 => TIMESTAMP,
        1184 => TIMESTAMPTZ,
        1186 => "interval",
        1231 => "numeric[]",
        1700 => NUMERIC,
        2950 => "uuid",
        3802 => "jsonb",
        _ => return None,
    })
}

/// `text`, which is printed already, with the parentheses that it needs and
/// no other: `pg_get_expr(…, true)`.
pub(crate) fn plain(text: &str, columns: &[Column]) -> String {
    match read_over(text, columns, true) {
        Some(node) if !matches!(node.kind, Kind::Unknown(_) | Kind::Null) => node.plain,
        _ => crate::core::rql::column_default::peel_enclosing_parens(text).to_string(),
    }
}

/// `text`, a condition or a value a table of `columns` computes, printed.
fn over(text: &str, columns: &[Column]) -> Option<String> {
    let node = read_over(text, columns, false)?;
    (!matches!(node.kind, Kind::Unknown(_) | Kind::Null)).then_some(node.text)
}

fn read_over(text: &str, columns: &[Column], printed: bool) -> Option<Node> {
    let named = |name: &str| {
        let column = columns.iter().find(|c| c.name == name)?;
        Some((pg_ident(&column.name), type_of(column.type_oid)?.to_string()))
    };
    read_as(text, &named, printed)
}

/// `text`, a check of a domain over the type `base`, printed, and as
/// [`plain`] prints it.
pub(crate) fn domain_check(text: &str, base: i64) -> Option<(String, String)> {
    let value = |name: &str| if name == "value" { Some(("VALUE".to_string(), type_of(base)?.to_string())) } else { None };
    read(text, &value).map(|node| (node.text, node.plain))
}

/// [`default`] of a column of the type `oid`.
pub(crate) fn default_of(text: &str, oid: i64) -> Option<String> {
    default(text, type_of(oid)?)
}

/// Prints what the columns of one table default to, and are computed from.
pub(crate) fn print_defaults(columns: &mut [Column]) {
    let printed: Vec<Option<String>> = columns
        .iter()
        .map(|c| match (c.default.as_deref()?, c.generated.is_empty()) {
            (text, true) => default(text, type_of(c.type_oid)?),
            (text, false) => over(text, columns),
        })
        .collect();
    for (column, printed) in columns.iter_mut().zip(printed) {
        if printed.is_some() {
            column.default = printed;
        }
    }
}

/// Prints the checks of one table and the predicates of its indexes.
pub(crate) fn print_conditions(columns: &[Column], constraints: &mut [Constraint], indexes: &mut [Index]) {
    for constraint in constraints.iter_mut().filter(|c| c.contype == "c") {
        let Some(kept) = constraint.expression.as_ref() else { continue };
        let Some(printed) = over(kept, columns) else { continue };
        if let Some(rest) = constraint.definition.strip_prefix(&format!("CHECK ({kept})")) {
            constraint.definition = format!("CHECK ({printed}){rest}");
            constraint.expression = Some(printed);
        }
    }
    for index in indexes.iter_mut().filter(|i| i.predicate.is_some()) {
        if let Some((definition, predicate)) = index_definition(&index.definition, columns) {
            (index.definition, index.predicate) = (definition, Some(predicate));
        }
    }
}

/// `definition`, a `CREATE INDEX` of a table of `columns`, and its predicate,
/// where it has one that is read.
pub(crate) fn index_definition(definition: &str, columns: &[Column]) -> Option<(String, String)> {
    // (One inside a string leaves a quote that is not closed, and is not read.)
    let (index, predicate) = definition.rsplit_once(" WHERE ")?;
    let printed = over(predicate, columns)?;
    Some((format!("{index} WHERE {printed}"), printed))
}

fn read(text: &str, columns: Columns<'_>) -> Option<Node> {
    read_as(text, columns, false)
}

/// [`read`] of a text that a client wrote, or that is `printed` already.
fn read_as(text: &str, columns: Columns<'_>, printed: bool) -> Option<Node> {
    if text.len() > MOST {
        return None;
    }
    let mut parser = Parser { tokens: tokens(text)?, at: 0, depth: 0, columns, printed };
    let node = parser.or()?;
    // (A `CASE` inside another expression is indented by where it stands.)
    let cases = node.text.matches("\nCASE").count();
    let printable = cases == 0 || cases == 1 && node.text.starts_with("\nCASE");
    (parser.at == parser.tokens.len() && printable).then_some(node)
}

// ---------------------------------------------------------------------------
// The words
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, PartialEq)]
enum Token {
    /// Lowercase, as an unquoted name is.
    Word(String),
    Quoted(String),
    Number(String),
    Text(String),
    /// An operator, a bracket, a comma, `::`.
    Sign(String),
}

fn tokens(text: &str) -> Option<Vec<Token>> {
    let chars: Vec<char> = text.chars().collect();
    let mut out = Vec::new();
    let mut i = 0;
    let quoted = |mut i: usize, quote: char| -> Option<(String, usize)> {
        let mut value = String::new();
        loop {
            let c = *chars.get(i)?;
            i += 1;
            if c != quote {
                value.push(c);
            } else if chars.get(i) == Some(&quote) {
                value.push(quote);
                i += 1;
            } else {
                return Some((value, i));
            }
        }
    };
    while let Some(&c) = chars.get(i) {
        if c.is_whitespace() {
            i += 1;
        } else if c == '\'' {
            let (value, end) = quoted(i + 1, '\'')?;
            out.push(Token::Text(value));
            i = end;
        } else if c == '"' {
            let (value, end) = quoted(i + 1, '"')?;
            out.push(Token::Quoted(value));
            i = end;
        } else if c.is_ascii_digit() || c == '.' && chars.get(i + 1).is_some_and(char::is_ascii_digit) {
            let start = i;
            while chars.get(i).is_some_and(|c| c.is_ascii_digit() || *c == '.') {
                i += 1;
            }
            if matches!(chars.get(i), Some('e' | 'E')) {
                i += if matches!(chars.get(i + 1), Some('+' | '-')) { 2 } else { 1 };
                while chars.get(i).is_some_and(char::is_ascii_digit) {
                    i += 1;
                }
            }
            if chars.get(i).is_some_and(|c| c.is_alphanumeric() || *c == '_') {
                return None;
            }
            out.push(Token::Number(chars[start..i].iter().collect()));
        } else if c.is_alphabetic() || c == '_' {
            let start = i;
            while chars.get(i).is_some_and(|c| c.is_alphanumeric() || matches!(c, '_' | '$')) {
                i += 1;
            }
            // (`E'…'`, `B'…'`.)
            if chars.get(i) == Some(&'\'') && i - start == 1 {
                return None;
            }
            out.push(Token::Word(chars[start..i].iter().collect::<String>().to_ascii_lowercase()));
        } else if matches!(c, '(' | ')' | '[' | ']' | ',') {
            out.push(Token::Sign(c.to_string()));
            i += 1;
        } else if c == ':' && chars.get(i + 1) == Some(&':') {
            out.push(Token::Sign("::".to_string()));
            i += 2;
        } else if "+-*/<>=~!@#%^&|?".contains(c) {
            let start = i;
            while chars.get(i).is_some_and(|c| "+-*/<>=~!@#%^&|?".contains(*c)) {
                i += 1;
            }
            let mut sign: String = chars[start..i].iter().collect();
            if sign.contains("--") || sign.contains("/*") {
                return None;
            }
            // (`a=-1` is two: PostgreSQL's rule.)
            while sign.len() > 1 && sign.ends_with(['+', '-']) && !sign.contains(['~', '!', '@', '#', '%', '^', '&', '|', '?']) {
                sign.pop();
                i -= 1;
            }
            out.push(Token::Sign(sign));
        } else {
            return None;
        }
    }
    Some(out)
}

// ---------------------------------------------------------------------------
// The values
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, PartialEq)]
enum Kind {
    /// A string that has no type yet.
    Unknown(String),
    Null,
    /// A number as written with no sign, and its value.
    Number(String),
    /// What is joined by `AND` (true) or `OR`.
    Joined(bool, Vec<Node>),
    /// `ARRAY[…]` of these: a cast is of each of them.
    Array(Vec<Node>),
    Other,
}

#[derive(Debug, Clone, PartialEq)]
struct Node {
    text: String,
    /// As it is printed for a person to read (`pg_get_expr(…, true)`, which
    /// `\d` of psql asks): with the parentheses that it needs.
    plain: String,
    shape: Shape,
    ty: String,
    kind: Kind,
}

/// What a value is to the parentheses around it: `isSimpleNode` of
/// PostgreSQL's `ruleutils.c`.
#[derive(Debug, Clone, Copy, PartialEq)]
enum Shape {
    /// A column, a constant, a call.
    Simple,
    /// `+` and `-`; `*`, `/` and `%`; the others.
    Sum,
    Product,
    Operator,
    /// `IS NULL` and its like.
    Test,
    Not,
    And,
    Or,
    /// `= ANY (…)`, a cast of an operator.
    Apart,
}

/// What a value stands in, beside another value's [`Shape`].
#[derive(Debug, Clone, Copy, PartialEq)]
enum Within {
    /// An operator of that shape, on its left side (true) or its right.
    Operator(Shape, bool),
    /// `AND`, `OR` or `NOT`.
    Condition(Shape),
    /// A cast, `IS NULL`.
    Other,
}

impl Node {
    fn needs_none(&self, within: Within) -> bool {
        match (self.shape, within) {
            (Shape::Simple, _) => true,
            (Shape::Product, Within::Operator(Shape::Sum, _)) => true,
            (shape @ (Shape::Sum | Shape::Product), Within::Operator(outer, first)) => shape == outer && first,
            (Shape::Sum | Shape::Product | Shape::Operator | Shape::Test, Within::Condition(_)) => true,
            (Shape::Not | Shape::And, Within::Condition(outer)) => matches!(outer, Shape::And | Shape::Or),
            (Shape::Or, Within::Condition(outer)) => outer == Shape::Or,
            _ => false,
        }
    }

    fn plain_in(&self, within: Within) -> String {
        if self.needs_none(within) { self.plain.clone() } else { format!("({})", self.plain) }
    }
}

const UNKNOWN: &str = "unknown";
const BOOLEAN: &str = "boolean";
const TEXT: &str = "text";
const VARCHAR: &str = "character varying";
const NUMERIC: &str = "numeric";
const DOUBLE: &str = "double precision";
const TIMESTAMP: &str = "timestamp without time zone";
const TIMESTAMPTZ: &str = "timestamp with time zone";
const TIME: &str = "time without time zone";

/// A column, a constant.
fn node(text: String, ty: &str) -> Node {
    Node { plain: text.clone(), text, shape: Shape::Simple, ty: ty.to_string(), kind: Kind::Other }
}

/// A string or a `NULL`, which has no type yet.
fn untyped(kind: Kind) -> Node {
    Node { text: String::new(), plain: String::new(), shape: Shape::Simple, ty: UNKNOWN.to_string(), kind }
}

/// A call or the like, whose arguments stand in parentheses of its own.
fn call(before: &str, given: &[Node], after: &str, ty: &str) -> Node {
    let list = |shown: fn(&Node) -> &str| format!("{before}{}{after}", given.iter().map(shown).collect::<Vec<_>>().join(", "));
    Node { text: list(|n| n.text.as_str()), plain: list(|n| n.plain.as_str()), ..node(String::new(), ty) }
}

/// `left op right`.
fn operator(left: &Node, op: &str, right: &Node, ty: &str) -> Node {
    let shape = match op {
        "+" | "-" => Shape::Sum,
        "*" | "/" | "%" => Shape::Product,
        _ => Shape::Operator,
    };
    let (first, second) = (left.plain_in(Within::Operator(shape, true)), right.plain_in(Within::Operator(shape, false)));
    Node { text: format!("({} {op} {})", left.text, right.text), plain: format!("{first} {op} {second}"), shape, ..node(String::new(), ty) }
}

/// `value IS …`.
fn test(value: &Node, what: &str) -> Node {
    let plain = format!("{} {what}", value.plain_in(Within::Other));
    Node { text: format!("({} {what})", value.text), plain, shape: Shape::Test, ..node(String::new(), BOOLEAN) }
}

fn negated(value: &Node) -> Node {
    let plain = format!("NOT {}", value.plain_in(Within::Condition(Shape::Not)));
    Node { text: format!("(NOT {})", value.text), plain, shape: Shape::Not, ..node(String::new(), BOOLEAN) }
}

/// Whether PostgreSQL casts `from` to `to` by a function, which is a call to
/// the parentheses around it; another cast is what its value is.
fn casts_by_call(from: &str, to: &str) -> bool {
    let number = |ty: &str| integer(ty).is_some() || matches!(ty, BOOLEAN | NUMERIC | DOUBLE | "real");
    let time = |ty: &str| is_moment(ty) || matches!(ty, TIME | "interval");
    number(from) && number(to)
        || time(from) && time(to)
        || matches!(from, BOOLEAN | "name" | "bpchar") && matches!(to, TEXT | VARCHAR | "name" | "bpchar")
}

/// `(value)::to`.
fn cast(value: &Node, to: &str) -> Node {
    let simple = value.needs_none(Within::Other) || casts_by_call(&value.ty, to);
    let shape = if simple { Shape::Simple } else { Shape::Apart };
    let plain = format!("{}::{to}", value.plain_in(Within::Other));
    Node { text: format!("({})::{to}", value.text), plain, shape, ..node(String::new(), to) }
}

/// `value op ANY (array)`.
fn quantified(value: &Node, op: &str, array: &Node) -> Node {
    let plain = format!("{} {op} ({})", value.plain_in(Within::Other), array.plain);
    Node { text: format!("({} {op} ({}))", value.text, array.text), plain, shape: Shape::Apart, ..node(String::new(), BOOLEAN) }
}

fn quote(value: &str) -> String {
    format!("'{}'", value.replace('\'', "''"))
}

/// A size among the integers; `None` for another type.
fn integer(ty: &str) -> Option<usize> {
    ["smallint", "integer", "bigint"].iter().position(|t| *t == ty)
}

fn is_moment(ty: &str) -> bool {
    matches!(ty, "date" | TIMESTAMP | TIMESTAMPTZ)
}

/// A number without a sign, as PostgreSQL reads and prints it.
fn number(written: &str) -> Option<Node> {
    let (text, ty) = match written.bytes().all(|b| b.is_ascii_digit()) {
        true if written.parse::<i32>().is_ok() => (written.parse::<i32>().ok()?.to_string(), "integer"),
        true if written.parse::<i64>().is_ok() => (written.parse::<i64>().ok()?.to_string(), "bigint"),
        _ => (plain_decimal(written)?, NUMERIC),
    };
    let shown = if ty == "integer" || text.contains('.') { text.clone() } else { format!("'{text}'::{ty}") };
    Some(Node { kind: Kind::Number(text), ..node(shown, ty) })
}

/// `1e3` as `1000`, `1.5e-3` as `0.0015`.
fn plain_decimal(written: &str) -> Option<String> {
    let lower = written.to_ascii_lowercase();
    let (digits, exponent) = match lower.split_once('e') {
        Some((digits, exponent)) => (digits, exponent.parse::<i32>().ok()?),
        None => (lower.as_str(), 0),
    };
    let (whole, part) = digits.split_once('.').unwrap_or((digits, ""));
    if exponent.abs() > 100 || part.contains('.') || !(whole.bytes().chain(part.bytes())).all(|b| b.is_ascii_digit()) {
        return None;
    }
    let mut all = format!("{whole}{part}");
    let mut scale = part.len() as i32 - exponent;
    while scale < 0 {
        all.push('0');
        scale += 1;
    }
    while (all.len() as i32) <= scale {
        all.insert(0, '0');
    }
    let (whole, part) = all.split_at(all.len() - scale as usize);
    let whole = whole.trim_start_matches('0');
    let whole = if whole.is_empty() { "0" } else { whole };
    Some(if part.is_empty() { whole.to_string() } else { format!("{whole}.{part}") })
}

/// The string `value` as one of `ty`, printed as that type prints it.
fn literal(value: &str, ty: &str) -> Option<Node> {
    let typed = |value: &str| node(format!("{}::{ty}", quote(value)), ty);
    if integer(ty).is_some() {
        let read: i64 = value.trim().parse().ok()?;
        return Some(if ty == "integer" && read >= 0 { node(read.to_string(), ty) } else { typed(&read.to_string()) });
    }
    Some(match ty {
        NUMERIC => {
            let value = value.trim();
            let (sign, digits) = value.strip_prefix('-').map_or(("", value), |digits| ("-", digits));
            if !digits.starts_with(|c: char| c.is_ascii_digit() || c == '.') {
                return None;
            }
            let plain = plain_decimal(digits)?;
            if sign.is_empty() && plain.contains('.') { node(plain, ty) } else { typed(&format!("{sign}{plain}")) }
        }
        DOUBLE | "real" => {
            let digits = value.strip_prefix('-').unwrap_or(value);
            let shortest = plain_decimal(digits).is_some_and(|plain| plain == digits) && !(digits.contains('.') && digits.ends_with('0'));
            if !shortest || digits.len() > 6 {
                return None;
            }
            typed(value)
        }
        BOOLEAN => match value.trim().to_ascii_lowercase().as_str() {
            "t" | "true" | "y" | "yes" | "on" | "1" => node("true".to_string(), ty),
            "f" | "false" | "n" | "no" | "off" | "0" => node("false".to_string(), ty),
            _ => return None,
        },
        TEXT | VARCHAR | "bpchar" | "name" | "json" => typed(value),
        "jsonb" if matches!(value, "{}" | "[]" | "null" | "true" | "false") => typed(value),
        "date" => typed(day(value)?),
        TIMESTAMP => {
            let (date, time) = value.split_once([' ', 'T']).unwrap_or((value, "00:00:00"));
            typed(&format!("{} {}", day(date)?, clock(time)?))
        }
        TIMESTAMPTZ => {
            let (date, time) = value.strip_suffix("+00")?.split_once(' ')?;
            typed(&format!("{} {}+00", day(date)?, clock(time)?))
        }
        TIME => typed(&clock(value)?),
        "interval" => typed(&span(value)?),
        "uuid" => {
            let form = value.len() == 36 && value.bytes().enumerate().all(|(i, b)| if matches!(i, 8 | 13 | 18 | 23) { b == b'-' } else { b.is_ascii_hexdigit() });
            if !form {
                return None;
            }
            typed(&value.to_ascii_lowercase())
        }
        _ if ty.ends_with("[]") && (value == "{}" || value.starts_with('{') && value.bytes().all(|b| b.is_ascii_alphanumeric() || b"{},_".contains(&b))) => {
            typed(value)
        }
        _ => return None,
    })
}

/// `2020-01-02`, as it is written.
fn day(value: &str) -> Option<&str> {
    let b = value.as_bytes();
    let form = b.len() == 10 && b.iter().enumerate().all(|(i, b)| if matches!(i, 4 | 7) { *b == b'-' } else { b.is_ascii_digit() });
    form.then_some(value)
}

/// `03:04`, `03:04:05` or `03:04:05.5` with its seconds.
fn clock(value: &str) -> Option<String> {
    let (whole, part) = value.split_once('.').map_or((value, ""), |(whole, part)| (whole, part));
    let numbers: Vec<&str> = whole.split(':').collect();
    let two = |n: &&str| n.len() == 2 && n.bytes().all(|b| b.is_ascii_digit());
    if !(numbers.len() == 3 || numbers.len() == 2 && part.is_empty()) || !numbers.iter().all(two) || !part.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let part = part.trim_end_matches('0');
    let seconds = numbers.get(2).copied().unwrap_or("00");
    let shown = format!("{}:{}:{seconds}", numbers[0], numbers[1]);
    (part.len() <= 6).then(|| if part.is_empty() { shown } else { format!("{shown}.{part}") })
}

/// An interval of one unit, or one that is a clock's time already.
fn span(value: &str) -> Option<String> {
    let value = value.trim();
    if let Some(clock) = clock(value) {
        return Some(clock);
    }
    let (count, unit) = value.split_once(' ')?;
    let count: u32 = count.parse().ok().filter(|n| *n > 0 && *n < 100_000)?;
    let several = |one: &str, n: u32| if n == 1 { format!("1 {one}") } else { format!("{n} {one}s") };
    let seconds = |n: u32| (n < 360_000).then(|| format!("{:02}:{:02}:{:02}", n / 3600, n / 60 % 60, n % 60));
    match unit.trim().to_ascii_lowercase().trim_end_matches('s') {
        "day" => Some(several("day", count)),
        "week" => Some(several("day", count * 7)),
        "mon" | "month" if count < 12 => Some(several("mon", count)),
        "year" => Some(several("year", count)),
        "hour" => seconds(count.checked_mul(3600)?),
        "min" | "minute" => seconds(count * 60),
        "sec" | "second" => seconds(count),
        _ => None,
    }
}

/// `value` as one of `to`, a cast that PostgreSQL puts in by itself.
fn as_type(value: Node, to: &str) -> Option<Node> {
    if value.ty == to {
        return Some(value);
    }
    match &value.kind {
        Kind::Unknown(text) => return literal(text, to),
        Kind::Null => return Some(node(format!("NULL::{to}"), to)),
        _ => {}
    }
    let goes = match (integer(&value.ty), integer(to)) {
        (Some(from), Some(to)) => from < to,
        (Some(_), None) => matches!(to, NUMERIC | DOUBLE | "real"),
        _ => matches!((value.ty.as_str(), to), (NUMERIC, DOUBLE | "real") | ("real", DOUBLE) | (VARCHAR | "name", TEXT)),
    };
    goes.then(|| cast(&value, to))
}

/// The two sides of an operator that compares, each as it takes them.
fn pair(left: Node, right: Node) -> Option<(Node, Node)> {
    let unknown = |n: &Node| n.ty == UNKNOWN;
    let both = |ty: &str, left: Node, right: Node| Some((as_type(left, ty)?, as_type(right, ty)?));
    match (unknown(&left), unknown(&right)) {
        (true, true) => return both(TEXT, left, right),
        (true, false) | (false, true) => {
            let ty = if unknown(&left) { right.ty.clone() } else { left.ty.clone() };
            return both(if ty == VARCHAR { TEXT } else { ty.as_str() }, left, right);
        }
        (false, false) => {}
    }
    let (a, b) = (left.ty.clone(), right.ty.clone());
    let one = |ty: &str| a == ty || b == ty;
    let number = |ty: &str| integer(ty).is_some() || matches!(ty, NUMERIC | DOUBLE | "real");
    if number(&a) && number(&b) {
        if integer(&a).is_some() && integer(&b).is_some() || a == b || one("real") && one(DOUBLE) {
            return Some((left, right));
        }
        // (`real` has an operator with `double precision`, and stays.)
        if one("real") {
            return match a == "real" {
                true => Some((left, as_type(right, DOUBLE)?)),
                false => Some((as_type(left, DOUBLE)?, right)),
            };
        }
        return both(if one(DOUBLE) { DOUBLE } else { NUMERIC }, left, right);
    }
    let words = |ty: &str| matches!(ty, TEXT | VARCHAR);
    if words(&a) && words(&b) {
        return both(TEXT, left, right);
    }
    (a == b || is_moment(&a) && is_moment(&b)).then_some((left, right))
}

/// The function `name` is here, by the types it takes (`any` for one it takes
/// as it is) and gives; `None` for one not known.
fn function(name: &str) -> Option<(&'static [&'static str], &'static str)> {
    Some(match name {
        "lower" | "upper" | "md5" | "btrim" | "ltrim" | "rtrim" | "reverse" | "initcap" => (&[TEXT], TEXT),
        "length" | "char_length" | "character_length" | "octet_length" | "ascii" => (&[TEXT], "integer"),
        "replace" | "regexp_replace" | "translate" => (&[TEXT, TEXT, TEXT], TEXT),
        "strpos" => (&[TEXT, TEXT], "integer"),
        "starts_with" => (&[TEXT, TEXT], BOOLEAN),
        "left" | "right" | "repeat" => (&[TEXT, "integer"], TEXT),
        "to_char" => (&["any", TEXT], TEXT),
        "date_part" => (&[TEXT, "any"], DOUBLE),
        "cardinality" => (&["any"], "integer"),
        "array_length" => (&["any", "integer"], "integer"),
        "jsonb_typeof" => (&["jsonb"], TEXT),
        "json_typeof" => (&["json"], TEXT),
        "now" | "clock_timestamp" | "statement_timestamp" | "transaction_timestamp" => (&[], TIMESTAMPTZ),
        "random" => (&[], DOUBLE),
        "gen_random_uuid" | "uuidv4" | "uuidv7" => (&[], "uuid"),
        _ => return None,
    })
}

/// Is a function's name a word of the grammar, printed in quotes?
fn is_quoted(name: &str) -> bool {
    matches!(name, "left" | "right")
}

/// The type a name in a cast says, as it is printed.
fn type_named(name: &str) -> Option<&'static str> {
    Some(match name {
        "int" | "int4" | "integer" => "integer",
        "int8" | "bigint" => "bigint",
        "int2" | "smallint" => "smallint",
        "numeric" | "decimal" => NUMERIC,
        "float8" | "float" => DOUBLE,
        "float4" | "real" => "real",
        "text" => TEXT,
        "varchar" => VARCHAR,
        "bpchar" => "bpchar",
        "bool" | "boolean" => BOOLEAN,
        "date" => "date",
        "timestamptz" => TIMESTAMPTZ,
        "timestamp" => TIMESTAMP,
        "time" => TIME,
        "interval" => "interval",
        "uuid" => "uuid",
        "json" => "json",
        "jsonb" => "jsonb",
        _ => return None,
    })
}

// ---------------------------------------------------------------------------
// The grammar
// ---------------------------------------------------------------------------

struct Parser<'a> {
    tokens: Vec<Token>,
    at: usize,
    depth: usize,
    columns: Columns<'a>,
    printed: bool,
}

impl Parser<'_> {
    fn is_word(&self, ahead: usize, word: &str) -> bool {
        matches!(self.tokens.get(self.at + ahead), Some(Token::Word(w)) if w == word)
    }

    fn is_sign(&self, ahead: usize, sign: &str) -> bool {
        matches!(self.tokens.get(self.at + ahead), Some(Token::Sign(s)) if s == sign)
    }

    fn word(&mut self, word: &str) -> bool {
        let is = self.is_word(0, word);
        self.at += usize::from(is);
        is
    }

    fn sign(&mut self, sign: &str) -> bool {
        let is = self.is_sign(0, sign);
        self.at += usize::from(is);
        is
    }

    fn or(&mut self) -> Option<Node> {
        self.depth += 1;
        if self.depth > MAX_DEPTH {
            return None;
        }
        let mut left = self.and()?;
        while self.word("or") {
            let right = self.and()?;
            left = joined(false, left, right)?;
        }
        self.depth -= 1;
        Some(left)
    }

    fn and(&mut self) -> Option<Node> {
        let mut left = self.not()?;
        while self.word("and") {
            let right = self.not()?;
            left = joined(true, left, right)?;
        }
        Some(left)
    }

    fn not(&mut self) -> Option<Node> {
        let mut times = 0usize;
        while self.word("not") {
            times += 1;
        }
        let mut value = self.is()?;
        if times > 0 {
            value = as_type(value, BOOLEAN)?;
        }
        for _ in 0..times {
            value = negated(&value);
        }
        Some(value)
    }

    fn is(&mut self) -> Option<Node> {
        let left = self.comparison()?;
        if !self.word("is") {
            return Some(left);
        }
        let not = self.word("not");
        let no = if not { "NOT " } else { "" };
        if self.word("null") {
            let left = if left.ty == UNKNOWN { as_type(left, TEXT)? } else { left };
            return Some(test(&left, &format!("IS {no}NULL")));
        }
        for word in ["true", "false", "unknown"] {
            if self.word(word) {
                let left = as_type(left, BOOLEAN)?;
                return Some(test(&left, &format!("IS {no}{}", word.to_ascii_uppercase())));
            }
        }
        if self.word("distinct") && self.word("from") {
            let right = self.comparison()?;
            let (left, right) = pair(left, right)?;
            let mut distinct = test(&left, &format!("IS DISTINCT FROM {}", right.text));
            distinct.plain = format!("{} IS DISTINCT FROM {}", left.plain_in(Within::Other), right.plain_in(Within::Other));
            return Some(if not { negated(&distinct) } else { distinct });
        }
        None
    }

    fn comparison(&mut self) -> Option<Node> {
        let left = self.tested()?;
        let Some(op) = ["=", "<>", "!=", "<=", ">=", "<", ">"].into_iter().find(|op| self.is_sign(0, op)) else { return Some(left) };
        self.at += 1;
        let op = if op == "!=" { "<>" } else { op };
        for (word, shown) in [("any", "ANY"), ("some", "ANY"), ("all", "ALL")] {
            if self.is_word(0, word) && self.is_sign(1, "(") {
                self.at += 2;
                let array = self.or()?;
                if !self.sign(")") {
                    return None;
                }
                let of = array.ty.strip_suffix("[]")?;
                let left = match left.ty == of || integer(&left.ty).is_some() && integer(of).is_some() {
                    true if of != VARCHAR => left,
                    _ if of == TEXT => as_type(left, TEXT)?,
                    _ => return None,
                };
                return Some(quantified(&left, &format!("{op} {shown}"), &array));
            }
        }
        let right = self.tested()?;
        let (left, right) = pair(left, right)?;
        // (No operator compares these.)
        if left.ty == "json" {
            return None;
        }
        Some(operator(&left, op, &right, BOOLEAN))
    }

    /// `BETWEEN`, `IN`, `LIKE` and the like after a value.
    fn tested(&mut self) -> Option<Node> {
        let left = self.operators()?;
        let not = self.is_word(0, "not") && ["between", "in", "like", "ilike"].iter().any(|w| self.is_word(1, w));
        self.at += usize::from(not);
        if self.word("between") {
            let low = self.operators()?;
            if !self.word("and") {
                return None;
            }
            let high = self.operators()?;
            let (a, low) = pair(left.clone(), low)?;
            let (b, high) = pair(left, high)?;
            let (from, to) = if not { ("<", ">") } else { (">=", "<=") };
            let both = joined(!not, operator(&a, from, &low, BOOLEAN), operator(&b, to, &high, BOOLEAN))?;
            // (An `AND` after it is not of its list.)
            return Some(Node { kind: Kind::Other, ..both });
        }
        if self.word("in") {
            return self.among(left, not);
        }
        for (word, op) in [("like", "~~"), ("ilike", "~~*")] {
            if self.word(word) {
                let right = self.operators()?;
                let no = if not { "!" } else { "" };
                return Some(operator(&as_type(left, TEXT)?, &format!("{no}{op}"), &as_type(right, TEXT)?, BOOLEAN));
            }
        }
        (!not).then_some(left)
    }

    /// `left IN (…)`: the array PostgreSQL makes of the list.
    fn among(&mut self, left: Node, not: bool) -> Option<Node> {
        if !self.sign("(") {
            return None;
        }
        let list = self.list(")")?;
        if list.is_empty() || left.ty == UNKNOWN {
            return None;
        }
        let op = if not { "<>" } else { "=" };
        if let [one] = list.as_slice() {
            let (left, one) = pair(left, one.clone())?;
            return Some(operator(&left, op, &one, BOOLEAN));
        }
        let constants = list.iter().all(|n| matches!(n.kind, Kind::Unknown(_) | Kind::Number(_)));
        let strings = list.iter().all(|n| matches!(n.kind, Kind::Unknown(_)));
        let whole = list.iter().all(|n| integer(&n.ty).is_some());
        if !constants {
            return None;
        }
        // The type of the array's elements.
        let of = match left.ty.as_str() {
            ty if strings => ty,
            "smallint" if whole => "integer",
            ty @ ("integer" | "bigint") if whole => ty,
            ty @ (NUMERIC | DOUBLE) => ty,
            _ => return None,
        }
        .to_string();
        let list = list.into_iter().map(|n| as_type(n, &of)).collect::<Option<Vec<_>>>()?;
        let array = call("ARRAY[", &list, "]", &format!("{of}[]"));
        let op = if not { "<> ALL" } else { "= ANY" };
        Some(match of == VARCHAR {
            true => quantified(&cast(&left, TEXT), op, &cast(&array, "text[]")),
            false => quantified(&left, op, &array),
        })
    }

    /// The operators between a comparison and `+`.
    fn operators(&mut self) -> Option<Node> {
        let mut left = self.sums()?;
        loop {
            let ops = ["||", "->", "->>", "~", "~*", "!~", "!~*", "~~", "!~~", "~~*", "!~~*"];
            let Some(op) = ops.into_iter().find(|op| self.is_sign(0, op)) else { return Some(left) };
            self.at += 1;
            let right = self.sums()?;
            left = match op {
                "||" => {
                    let words = |n: &Node| matches!(n.ty.as_str(), TEXT | VARCHAR | UNKNOWN) && n.kind != Kind::Null;
                    if !words(&left) || !words(&right) {
                        return None;
                    }
                    operator(&as_type(left, TEXT)?, op, &as_type(right, TEXT)?, TEXT)
                }
                "->" | "->>" => {
                    if !matches!(left.ty.as_str(), "json" | "jsonb") {
                        return None;
                    }
                    let right = if right.ty == "integer" { right } else { as_type(right, TEXT)? };
                    let ty = if op == "->" { left.ty.clone() } else { TEXT.to_string() };
                    operator(&left, op, &right, &ty)
                }
                _ => operator(&as_type(left, TEXT)?, op, &as_type(right, TEXT)?, BOOLEAN),
            };
        }
    }

    fn sums(&mut self) -> Option<Node> {
        let mut left = self.products()?;
        while let Some(op) = ["+", "-"].into_iter().find(|op| self.is_sign(0, op)) {
            self.at += 1;
            let right = self.products()?;
            left = computed(op, left, right)?;
        }
        Some(left)
    }

    fn products(&mut self) -> Option<Node> {
        let mut left = self.in_zone()?;
        while let Some(op) = ["*", "/", "%"].into_iter().find(|op| self.is_sign(0, op)) {
            self.at += 1;
            let right = self.in_zone()?;
            left = computed(op, left, right)?;
        }
        Some(left)
    }

    fn in_zone(&mut self) -> Option<Node> {
        let mut left = self.signed()?;
        while self.is_word(0, "at") && self.is_word(1, "time") && self.is_word(2, "zone") {
            self.at += 3;
            let zone = as_type(self.signed()?, TEXT)?;
            let ty = match left.ty.as_str() {
                TIMESTAMPTZ => TIMESTAMP,
                TIMESTAMP => TIMESTAMPTZ,
                _ => return None,
            };
            let plain = format!("({} AT TIME ZONE {})", left.plain_in(Within::Other), zone.plain_in(Within::Other));
            left = Node { plain, ..node(format!("({} AT TIME ZONE {})", left.text, zone.text), ty) };
        }
        Some(left)
    }

    fn signed(&mut self) -> Option<Node> {
        if self.sign("+") {
            let value = self.cast()?;
            let number = integer(&value.ty).is_some() || matches!(value.ty.as_str(), NUMERIC | DOUBLE | "real");
            let plain = format!("+ {}", value.plain_in(Within::Other));
            return number.then(|| Node { plain, shape: Shape::Operator, ..node(format!("(+ {})", value.text), &value.ty) });
        }
        if !self.sign("-") {
            return self.cast();
        }
        let value = self.cast()?;
        if let Kind::Number(digits) = &value.kind {
            return Some(node(format!("'-{digits}'::{}", value.ty), &value.ty));
        }
        let number = integer(&value.ty).is_some() || matches!(value.ty.as_str(), NUMERIC | DOUBLE | "real" | "interval");
        let plain = format!("- {}", value.plain_in(Within::Other));
        number.then(|| Node { plain, shape: Shape::Operator, ..node(format!("(- {})", value.text), &value.ty) })
    }

    /// A value with its subscript and its casts.
    fn cast(&mut self) -> Option<Node> {
        let mut value = self.primary()?;
        loop {
            if self.sign("[") {
                let index = self.or()?;
                if !self.sign("]") || index.ty != "integer" || value.text.contains(['(', '\'']) {
                    return None;
                }
                let of = value.ty.strip_suffix("[]")?.to_string();
                let plain = format!("{}[{}]", value.plain, index.plain);
                value = Node { plain, ..node(format!("{}[{}]", value.text, index.text), &of) };
            } else if self.sign("::") {
                let ty = self.type_name()?;
                // (The cast of an array a client writes goes to its elements;
                // one that is printed is of the array an `IN` made.)
                value = match self.printed && value.ty != ty && matches!(value.kind, Kind::Array(_)) {
                    true => cast(&value, &ty),
                    false => cast_to(value, &ty)?,
                };
            } else {
                return Some(value);
            }
        }
    }

    fn type_name(&mut self) -> Option<String> {
        let Some(Token::Word(first)) = self.tokens.get(self.at).cloned() else { return None };
        self.at += 1;
        let mut ty = match first.as_str() {
            "double" if self.word("precision") => DOUBLE.to_string(),
            "character" if self.word("varying") => VARCHAR.to_string(),
            _ => type_named(&first)?.to_string(),
        };
        if matches!(ty.as_str(), TIMESTAMP | TIME) {
            for (word, with) in [("without", false), ("with", true)] {
                if self.is_word(0, word) && self.is_word(1, "time") && self.is_word(2, "zone") {
                    self.at += 3;
                    if with && ty == TIME {
                        return None;
                    }
                    ty = if with { TIMESTAMPTZ.to_string() } else { ty };
                    break;
                }
            }
        }
        // (A length or a scale is printed by rules of its own.)
        if self.is_sign(0, "(") {
            return None;
        }
        if self.is_sign(0, "[") && self.is_sign(1, "]") {
            self.at += 2;
            ty.push_str("[]");
        }
        Some(ty)
    }

    /// Values with commas between them, up to `close`.
    fn list(&mut self, close: &str) -> Option<Vec<Node>> {
        let mut out = Vec::new();
        if self.sign(close) {
            return Some(out);
        }
        loop {
            out.push(self.or()?);
            if self.sign(close) {
                return Some(out);
            }
            if !self.sign(",") {
                return None;
            }
        }
    }

    fn primary(&mut self) -> Option<Node> {
        let token = self.tokens.get(self.at)?.clone();
        self.at += 1;
        match token {
            Token::Number(written) => number(&written),
            Token::Text(value) => Some(untyped(Kind::Unknown(value))),
            // (`"left"(b, 1)`, as it is printed.)
            Token::Quoted(name) if self.is_sign(0, "(") => if is_quoted(&name) { self.named(&name) } else { None },
            Token::Quoted(name) => self.column(&name),
            Token::Sign(sign) if sign == "(" => {
                let value = self.or()?;
                self.sign(")").then_some(value)
            }
            Token::Sign(_) => None,
            Token::Word(word) => self.named(&word),
        }
    }

    fn column(&self, name: &str) -> Option<Node> {
        let (name, ty) = (self.columns)(name)?;
        Some(node(name, &ty))
    }

    fn named(&mut self, word: &str) -> Option<Node> {
        let called = self.is_sign(0, "(");
        match word {
            "true" | "false" => return Some(node(word.to_string(), BOOLEAN)),
            "null" => return Some(untyped(Kind::Null)),
            "current_date" => return Some(node("CURRENT_DATE".to_string(), "date")),
            "current_timestamp" if !called => return Some(node("CURRENT_TIMESTAMP".to_string(), TIMESTAMPTZ)),
            "localtimestamp" if !called => return Some(node("LOCALTIMESTAMP".to_string(), TIMESTAMP)),
            "current_user" | "session_user" | "user" => return Some(node(if word == "user" { "USER".to_string() } else { word.to_ascii_uppercase() }, "name")),
            "case" => return self.case(),
            "cast" if called => {
                self.at += 1;
                let value = self.or()?;
                let ty = if self.word("as") { self.type_name()? } else { return None };
                return if self.sign(")") { cast_to(value, &ty) } else { None };
            }
            "array" if self.sign("[") => return self.array(),
            "extract" if called => {
                self.at += 1;
                let Some(Token::Word(field)) = self.tokens.get(self.at).cloned() else { return None };
                self.at += 1;
                let of = if self.word("from") { self.or()? } else { return None };
                let read = is_moment(&of.ty) || matches!(of.ty.as_str(), "interval" | TIME);
                return (self.sign(")") && read).then(|| call(&format!("EXTRACT({field} FROM "), &[of], ")", NUMERIC));
            }
            "trim" if called => {
                self.at += 1;
                if self.word("both") && !self.word("from") {
                    return None;
                }
                let of = as_type(self.or()?, TEXT)?;
                return self.sign(")").then(|| call("TRIM(BOTH FROM ", &[of], ")", TEXT));
            }
            "coalesce" | "greatest" | "least" | "nullif" if called => {
                self.at += 1;
                let list = self.list(")")?;
                return self.of_one_type(word, list);
            }
            _ => {}
        }
        // `date '2020-01-01'`.
        if let (Some(ty), Some(Token::Text(value))) = (type_named(word), self.tokens.get(self.at).cloned()) {
            self.at += 1;
            return literal(&value, ty);
        }
        if !called {
            return self.column(word);
        }
        self.at += 1;
        let given = self.list(")")?;
        if matches!(word, "abs" | "floor" | "ceil" | "ceiling" | "round" | "trunc") && given.len() == 1 && matches!(given[0].ty.as_str(), NUMERIC | DOUBLE) {
            return Some(call(&format!("{word}("), &given, ")", &given[0].ty));
        }
        if word == "date_trunc" && given.len() == 2 && matches!(given[1].ty.as_str(), TIMESTAMP | TIMESTAMPTZ) {
            return Some(call("date_trunc(", &[as_type(given[0].clone(), TEXT)?, given[1].clone()], ")", &given[1].ty));
        }
        let (takes, gives) = function(word)?;
        if takes.len() != given.len() {
            return None;
        }
        let shown = given.into_iter().zip(takes).map(|(value, ty)| match *ty {
            "any" => (value.ty != UNKNOWN).then_some(value),
            ty => as_type(value, ty),
        });
        let name = if is_quoted(word) { format!("\"{word}\"(") } else { format!("{word}(") };
        Some(call(&name, &shown.collect::<Option<Vec<_>>>()?, ")", gives))
    }

    /// `COALESCE` and its like, of values of one type.
    fn of_one_type(&self, word: &str, list: Vec<Node>) -> Option<Node> {
        let ty = common(&list)?;
        // (It compares its values, and `character varying` has no `=` of its own.)
        let ty = if word == "nullif" && ty == VARCHAR { TEXT.to_string() } else { ty };
        let list = list.into_iter().map(|value| as_type(value, &ty)).collect::<Option<Vec<_>>>()?;
        let read = !list.is_empty() && (word != "nullif" || list.len() == 2);
        read.then(|| call(&format!("{}(", word.to_ascii_uppercase()), &list, ")", &ty))
    }

    fn array(&mut self) -> Option<Node> {
        let list = self.list("]")?;
        if list.is_empty() {
            if !self.sign("::") {
                return None;
            }
            let ty = self.type_name()?;
            return ty.ends_with("[]").then(|| node(format!("ARRAY[]::{ty}"), &ty));
        }
        let ty = common(&list)?;
        let kind = Kind::Array(list.clone());
        let list = list.into_iter().map(|value| as_type(value, &ty)).collect::<Option<Vec<_>>>()?;
        Some(Node { kind, ..call("ARRAY[", &list, "]", &format!("{ty}[]")) })
    }

    fn case(&mut self) -> Option<Node> {
        let mut branches = Vec::new();
        while self.word("when") {
            let when = as_type(self.or()?, BOOLEAN)?;
            if !self.word("then") {
                return None;
            }
            branches.push((when, self.or()?));
        }
        let other = if self.word("else") { self.or()? } else { untyped(Kind::Null) };
        if branches.is_empty() || !self.word("end") {
            return None;
        }
        let values: Vec<Node> = branches.iter().map(|(_, value)| value.clone()).chain([other.clone()]).collect();
        let ty = common(&values)?;
        let (mut text, mut plain) = ("\nCASE".to_string(), "\nCASE".to_string());
        for (when, value) in branches {
            let value = as_type(value, &ty)?;
            text.push_str(&format!("\n    WHEN {} THEN {}", when.text, value.text));
            plain.push_str(&format!("\n    WHEN {} THEN {}", when.plain, value.plain));
        }
        let other = as_type(other, &ty)?;
        text.push_str(&format!("\n    ELSE {}\nEND", other.text));
        plain.push_str(&format!("\n    ELSE {}\nEND", other.plain));
        Some(Node { plain, ..node(text, &ty) })
    }
}

/// `left AND right`: one list, however many follow each other.
fn joined(and: bool, left: Node, right: Node) -> Option<Node> {
    let (left, right) = (as_type(left, BOOLEAN)?, as_type(right, BOOLEAN)?);
    let mut parts = match left.kind {
        Kind::Joined(of, parts) if of == and => parts,
        _ => vec![left],
    };
    parts.push(right);
    let (word, shape) = if and { (" AND ", Shape::And) } else { (" OR ", Shape::Or) };
    let text = parts.iter().map(|part| part.text.as_str()).collect::<Vec<_>>().join(word);
    let plain = parts.iter().map(|part| part.plain_in(Within::Condition(shape))).collect::<Vec<_>>().join(word);
    Some(Node { plain, shape, kind: Kind::Joined(and, parts), ..node(format!("({text})"), BOOLEAN) })
}

/// The one type of `values`, where nothing but strings has to be made it.
fn common(values: &[Node]) -> Option<String> {
    let mut told = values.iter().filter(|value| value.ty != UNKNOWN).map(|value| value.ty.as_str());
    let first = told.next().unwrap_or(TEXT);
    told.all(|ty| ty == first).then(|| first.to_string())
}

/// `left op right` of numbers, dates and intervals.
fn computed(op: &str, left: Node, right: Node) -> Option<Node> {
    let shown = |left: Node, right: Node, ty: &str| Some(operator(&left, op, &right, ty));
    let (a, b) = (left.ty.clone(), right.ty.clone());
    match (a.as_str(), op, b.as_str()) {
        (TIMESTAMP | TIMESTAMPTZ, "+", UNKNOWN) => {
            let right = as_type(right, "interval")?;
            return shown(left, right, &a);
        }
        (TIMESTAMP | TIMESTAMPTZ | "interval", "+" | "-", "interval") => return shown(left, right, &a),
        ("date", "+" | "-", "interval") => return shown(left, right, TIMESTAMP),
        ("date", "+" | "-", "integer") => return shown(left, right, "date"),
        ("date", "-", "date") => return shown(left, right, "integer"),
        (TIMESTAMP, "-", TIMESTAMP) | (TIMESTAMPTZ, "-", TIMESTAMPTZ) => return shown(left, right, "interval"),
        _ => {}
    }
    let number = |ty: &str| integer(ty).is_some() || matches!(ty, NUMERIC | DOUBLE | "real");
    if !number(&a) || !number(&b) {
        return None;
    }
    let ty = match (integer(&a), integer(&b)) {
        (Some(x), Some(y)) => if x >= y { a.as_str() } else { b.as_str() },
        _ if a == "real" && b == "real" => "real",
        _ if [&a, &b].iter().any(|ty| matches!(ty.as_str(), DOUBLE | "real")) => DOUBLE,
        _ => NUMERIC,
    }
    .to_string();
    if op == "%" && matches!(ty.as_str(), DOUBLE | "real") {
        return None;
    }
    let (left, right) = pair(left, right)?;
    shown(left, right, &ty)
}

/// `value::ty`, as it is written.
fn cast_to(value: Node, ty: &str) -> Option<Node> {
    if value.ty == ty {
        // (A column may have a length or a scale, which such a cast takes off.)
        let of_a_column = value.text.starts_with(|c: char| c.is_alphabetic() || matches!(c, '_' | '"')) && !value.text.contains('(');
        if of_a_column && matches!(ty, VARCHAR | "bpchar" | NUMERIC) {
            return None;
        }
        // (`-5::int` is the minus of a cast, not the number -5.)
        let kind = if matches!(value.kind, Kind::Number(_)) { Kind::Other } else { value.kind };
        return Some(Node { kind, ..value });
    }
    match &value.kind {
        Kind::Unknown(text) => return literal(text, ty),
        Kind::Null => return Some(node(format!("NULL::{ty}"), ty)),
        Kind::Array(list) => {
            let of = ty.strip_suffix("[]")?;
            let list = list.iter().map(|value| cast_to(value.clone(), of)).collect::<Option<Vec<_>>>()?;
            return Some(call("ARRAY[", &list, "]", ty));
        }
        _ => {}
    }
    Some(cast(&value, ty))
}

#[cfg(test)]
mod tests {
    fn expression(text: &str, columns: super::Columns<'_>) -> Option<(String, String)> {
        super::read(text, columns).map(|node| (node.text, node.plain))
    }

    /// Every answer is PostgreSQL 18's: `pg_get_expr`, and with `true`.
    #[test]
    fn a_condition_is_printed_as_postgresql_prints_it() {
        let columns = |name: &str| {
            let ty = match name {
                "a" => "integer",
                "b" => "text",
                "n" => "numeric",
                "d" => "date",
                "ts" => "timestamp with time zone",
                "x" => "double precision",
                "v" => "character varying",
                "bo" => "boolean",
                "bi" => "bigint",
                "j" => "jsonb",
                "ar" => "integer[]",
                "r" => "real",
                _ => return None,
            };
            Some((name.to_string(), ty.to_string()))
        };
        for (written, shown, plain) in [
            ("a>0", "(a > 0)", "a > 0"),
            ("a>0 and b<>'x'", "((a > 0) AND (b <> 'x'::text))", "a > 0 AND b <> 'x'::text"),
            ("b in ('a','b')", "(b = ANY (ARRAY['a'::text, 'b'::text]))", "b = ANY (ARRAY['a'::text, 'b'::text])"),
            ("a between 1 and 5", "((a >= 1) AND (a <= 5))", "a >= 1 AND a <= 5"),
            ("length(b)>2", "(length(b) > 2)", "length(b) > 2"),
            ("n>=0", "(n >= (0)::numeric)", "n >= 0::numeric"),
            ("v in ('a','b')", "((v)::text = ANY ((ARRAY['a'::character varying, 'b'::character varying])::text[]))", "v::text = ANY (ARRAY['a'::character varying, 'b'::character varying]::text[])"),
            ("v not in ('a','b')", "((v)::text <> ALL ((ARRAY['a'::character varying, 'b'::character varying])::text[]))", "v::text <> ALL (ARRAY['a'::character varying, 'b'::character varying]::text[])"),
            ("v in ('a')", "((v)::text = 'a'::text)", "v::text = 'a'::text"),
            ("d > '2020-01-01'", "(d > '2020-01-01'::date)", "d > '2020-01-01'::date"),
            ("a is not null or b is null", "((a IS NOT NULL) OR (b IS NULL))", "a IS NOT NULL OR b IS NULL"),
            ("not bo", "(NOT bo)", "NOT bo"),
            ("bo", "bo", "bo"),
            ("a in (1,2,3)", "(a = ANY (ARRAY[1, 2, 3]))", "a = ANY (ARRAY[1, 2, 3])"),
            ("bi in (1,2)", "(bi = ANY (ARRAY[(1)::bigint, (2)::bigint]))", "bi = ANY (ARRAY[1::bigint, 2::bigint])"),
            ("n in (1,2.5)", "(n = ANY (ARRAY[(1)::numeric, 2.5]))", "n = ANY (ARRAY[1::numeric, 2.5])"),
            ("x in (1,2)", "(x = ANY (ARRAY[(1)::double precision, (2)::double precision]))", "x = ANY (ARRAY[1::double precision, 2::double precision])"),
            ("b like 'a%'", "(b ~~ 'a%'::text)", "b ~~ 'a%'::text"),
            ("v like 'a%'", "((v)::text ~~ 'a%'::text)", "v::text ~~ 'a%'::text"),
            ("b not ilike 'a%'", "(b !~~* 'a%'::text)", "b !~~* 'a%'::text"),
            ("b ~ '^a'", "(b ~ '^a'::text)", "b ~ '^a'::text"),
            ("n > a", "(n > (a)::numeric)", "n > a::numeric"),
            ("bi>0", "(bi > 0)", "bi > 0"),
            ("bi>a", "(bi > a)", "bi > a"),
            ("x<1.5", "(x < (1.5)::double precision)", "x < 1.5::double precision"),
            ("r<1.5", "(r < (1.5)::double precision)", "r < 1.5::double precision"),
            ("r>0", "(r > (0)::double precision)", "r > 0::double precision"),
            ("r>a", "(r > (a)::double precision)", "r > a::double precision"),
            ("r>x", "(r > x)", "r > x"),
            ("upper(b)='X'", "(upper(b) = 'X'::text)", "upper(b) = 'X'::text"),
            ("a+1<bi*2", "((a + 1) < (bi * 2))", "(a + 1) < (bi * 2)"),
            ("v='x'", "((v)::text = 'x'::text)", "v::text = 'x'::text"),
            ("v=b", "((v)::text = b)", "v::text = b"),
            ("a<>1 or a=2 and b='c'", "((a <> 1) OR ((a = 2) AND (b = 'c'::text)))", "a <> 1 OR a = 2 AND b = 'c'::text"),
            ("(a=1 and a=2) and a=3", "((a = 1) AND (a = 2) AND (a = 3))", "a = 1 AND a = 2 AND a = 3"),
            ("a=1 and (a=2 and a=3)", "((a = 1) AND ((a = 2) AND (a = 3)))", "a = 1 AND a = 2 AND a = 3"),
            ("coalesce(a,0)>0", "(COALESCE(a, 0) > 0)", "COALESCE(a, 0) > 0"),
            ("coalesce(b,'q')<>''", "(COALESCE(b, 'q'::text) <> ''::text)", "COALESCE(b, 'q'::text) <> ''::text"),
            ("nullif(b,'')is not null", "(NULLIF(b, ''::text) IS NOT NULL)", "NULLIF(b, ''::text) IS NOT NULL"),
            ("greatest(a,1)>0", "(GREATEST(a, 1) > 0)", "GREATEST(a, 1) > 0"),
            ("j->>'a' = 'x'", "((j ->> 'a'::text) = 'x'::text)", "(j ->> 'a'::text) = 'x'::text"),
            ("j->'a'->>'b' = 'x'", "(((j -> 'a'::text) ->> 'b'::text) = 'x'::text)", "((j -> 'a'::text) ->> 'b'::text) = 'x'::text"),
            ("j->0 is null", "((j -> 0) IS NULL)", "(j -> 0) IS NULL"),
            ("a=any(array[1,2])", "(a = ANY (ARRAY[1, 2]))", "a = ANY (ARRAY[1, 2])"),
            ("b=any(array['x','y'])", "(b = ANY (ARRAY['x'::text, 'y'::text]))", "b = ANY (ARRAY['x'::text, 'y'::text])"),
            ("b <> all (array['x','y'])", "(b <> ALL (ARRAY['x'::text, 'y'::text]))", "b <> ALL (ARRAY['x'::text, 'y'::text])"),
            ("v = any ((array['a'::character varying,'b'::character varying])::text[])", "((v)::text = ANY (ARRAY[('a'::character varying)::text, ('b'::character varying)::text]))", "v::text = ANY (ARRAY['a'::character varying::text, 'b'::character varying::text])"),
            ("a = any(ar)", "(a = ANY (ar))", "a = ANY (ar)"),
            ("ts > now()", "(ts > now())", "ts > now()"),
            ("ts > now() - interval '1 day'", "(ts > (now() - '1 day'::interval))", "ts > (now() - '1 day'::interval)"),
            ("ts > now() + '2 hours'", "(ts > (now() + '02:00:00'::interval))", "ts > (now() + '02:00:00'::interval)"),
            ("b is distinct from 'x'", "(b IS DISTINCT FROM 'x'::text)", "b IS DISTINCT FROM 'x'::text"),
            ("b is not distinct from 'x'", "(NOT (b IS DISTINCT FROM 'x'::text))", "NOT b IS DISTINCT FROM 'x'::text"),
            ("bo = true", "(bo = true)", "bo = true"),
            ("bo is true", "(bo IS TRUE)", "bo IS TRUE"),
            ("bo is not false", "(bo IS NOT FALSE)", "bo IS NOT FALSE"),
            ("lower(v)=v", "(lower((v)::text) = (v)::text)", "lower(v::text) = v::text"),
            ("length(v)>1", "(length((v)::text) > 1)", "length(v::text) > 1"),
            ("a::text='1'", "((a)::text = '1'::text)", "a::text = '1'::text"),
            ("b::text='1'", "(b = '1'::text)", "b = '1'::text"),
            ("a::bigint > 1", "((a)::bigint > 1)", "a::bigint > 1"),
            ("a::numeric/3 > 1", "(((a)::numeric / (3)::numeric) > (1)::numeric)", "(a::numeric / 3::numeric) > 1::numeric"),
            ("-a<0", "((- a) < 0)", "(- a) < 0"),
            ("a>-10", "(a > '-10'::integer)", "a > '-10'::integer"),
            ("n<-10", "(n < ('-10'::integer)::numeric)", "n < '-10'::integer::numeric"),
            ("n<-1.5", "(n < '-1.5'::numeric)", "n < '-1.5'::numeric"),
            ("a not between 1 and 5", "((a < 1) OR (a > 5))", "a < 1 OR a > 5"),
            ("n between 0 and 1", "((n >= (0)::numeric) AND (n <= (1)::numeric))", "n >= 0::numeric AND n <= 1::numeric"),
            ("case when a>0 then b='x' else true end", "\nCASE\n    WHEN (a > 0) THEN (b = 'x'::text)\n    ELSE true\nEND", "\nCASE\n    WHEN a > 0 THEN b = 'x'::text\n    ELSE true\nEND"),
            ("case when a>0 then b='x' when a<0 then bo end", "\nCASE\n    WHEN (a > 0) THEN (b = 'x'::text)\n    WHEN (a < 0) THEN bo\n    ELSE NULL::boolean\nEND", "\nCASE\n    WHEN a > 0 THEN b = 'x'::text\n    WHEN a < 0 THEN bo\n    ELSE NULL::boolean\nEND"),
            ("n>0 and n<10 and a=1", "((n > (0)::numeric) AND (n < (10)::numeric) AND (a = 1))", "n > 0::numeric AND n < 10::numeric AND a = 1"),
            ("cardinality(ar)>0", "(cardinality(ar) > 0)", "cardinality(ar) > 0"),
            ("ar[1]>0", "(ar[1] > 0)", "ar[1] > 0"),
            ("trim(b)<>''", "(TRIM(BOTH FROM b) <> ''::text)", "TRIM(BOTH FROM b) <> ''::text"),
            ("extract(year from d)>2000", "(EXTRACT(year FROM d) > (2000)::numeric)", "EXTRACT(year FROM d) > 2000::numeric"),
            ("d+1>d", "((d + 1) > d)", "(d + 1) > d"),
            ("d - d > 3", "((d - d) > 3)", "(d - d) > 3"),
            ("a%2=0", "((a % 2) = 0)", "(a % 2) = 0"),
            ("n*a>=1.0", "((n * (a)::numeric) >= 1.0)", "(n * a::numeric) >= 1.0"),
            ("x*a>=1.0", "((x * (a)::double precision) >= (1.0)::double precision)", "(x * a::double precision) >= 1.0::double precision"),
            ("a+a*2-1=0", "(((a + (a * 2)) - 1) = 0)", "(a + a * 2 - 1) = 0"),
            ("a>=0 and (b='x' or b='y')", "((a >= 0) AND ((b = 'x'::text) OR (b = 'y'::text)))", "a >= 0 AND (b = 'x'::text OR b = 'y'::text)"),
            ("not (a>0 and bo)", "(NOT ((a > 0) AND bo))", "NOT (a > 0 AND bo)"),
            ("d >= date '2020-01-01'", "(d >= '2020-01-01'::date)", "d >= '2020-01-01'::date"),
            ("d < current_date", "(d < CURRENT_DATE)", "d < CURRENT_DATE"),
            ("left(b,1)='x'", "(\"left\"(b, 1) = 'x'::text)", "\"left\"(b, 1) = 'x'::text"),
            ("b||'x'='yx'", "((b || 'x'::text) = 'yx'::text)", "(b || 'x'::text) = 'yx'::text"),
            ("v||'x'='yx'", "(((v)::text || 'x'::text) = 'yx'::text)", "(v::text || 'x'::text) = 'yx'::text"),
            ("a = -5::int", "(a = (- 5))", "a = (- 5)"),
            ("a = +5", "(a = (+ 5))", "a = (+ 5)"),
            ("(a > 0)::int = 1", "(((a > 0))::integer = 1)", "(a > 0)::integer = 1"),
            ("ar[a+1] = 1", "(ar[(a + 1)] = 1)", "ar[a + 1] = 1"),
            ("nullif(v, 'x') = 'y'", "(NULLIF((v)::text, 'x'::text) = 'y'::text)", "NULLIF(v::text, 'x'::text) = 'y'::text"),
            ("(a+1)::text = '2'", "(((a + 1))::text = '2'::text)", "((a + 1)::text) = '2'::text"),
            ("abs(n)>1", "(abs(n) > (1)::numeric)", "abs(n) > 1::numeric"),
            ("a>5000000000", "(a > '5000000000'::bigint)", "a > '5000000000'::bigint"),
            ("a>1e3", "((a)::numeric > '1000'::numeric)", "a::numeric > '1000'::numeric"),
            ("starts_with(b,'x')", "starts_with(b, 'x'::text)", "starts_with(b, 'x'::text)"),
            ("date_trunc('day', ts) = ts", "(date_trunc('day'::text, ts) = ts)", "date_trunc('day'::text, ts) = ts"),
            ("ts at time zone 'utc' > '2020-01-01'", "((ts AT TIME ZONE 'utc'::text) > '2020-01-01 00:00:00'::timestamp without time zone)", "(ts AT TIME ZONE 'utc'::text) > '2020-01-01 00:00:00'::timestamp without time zone"),
            ("to_char(ts,'YYYY')='2020'", "(to_char(ts, 'YYYY'::text) = '2020'::text)", "to_char(ts, 'YYYY'::text) = '2020'::text"),
            ("bo and not bo or bo", "((bo AND (NOT bo)) OR bo)", "bo AND NOT bo OR bo"),
            ("not not bo", "(NOT (NOT bo))", "NOT (NOT bo)"),
            ("j is not null", "(j IS NOT NULL)", "j IS NOT NULL"),
            ("jsonb_typeof(j)='object'", "(jsonb_typeof(j) = 'object'::text)", "jsonb_typeof(j) = 'object'::text"),
            ("a::int > 1", "(a > 1)", "a > 1"),
            ("round(n)>1", "(round(n) > (1)::numeric)", "round(n) > 1::numeric"),
            ("(a>0 or b='x') and (a+1)*2 > 5", "(((a > 0) OR (b = 'x'::text)) AND (((a + 1) * 2) > 5))", "(a > 0 OR b = 'x'::text) AND ((a + 1) * 2) > 5"),
            ("a in (1,2) and b in ('x','y')", "((a = ANY (ARRAY[1, 2])) AND (b = ANY (ARRAY['x'::text, 'y'::text])))", "(a = ANY (ARRAY[1, 2])) AND (b = ANY (ARRAY['x'::text, 'y'::text]))"),
            ("a-(1-a)>0", "((a - (1 - a)) > 0)", "(a - (1 - a)) > 0"),
            ("a-1-a>0", "(((a - 1) - a) > 0)", "(a - 1 - a) > 0"),
            ("a*(a+1)>0", "((a * (a + 1)) > 0)", "(a * (a + 1)) > 0"),
            ("-a+1>0", "(((- a) + 1) > 0)", "((- a) + 1) > 0"),
            ("-(a+1)>0", "((- (a + 1)) > 0)", "(- (a + 1)) > 0"),
            ("a between 1 and 5 and bo", "(((a >= 1) AND (a <= 5)) AND bo)", "a >= 1 AND a <= 5 AND bo"),
            ("bo and a between 1 and 5", "(bo AND ((a >= 1) AND (a <= 5)))", "bo AND a >= 1 AND a <= 5"),
            ("(a+1)*2 between 1 and 5", "((((a + 1) * 2) >= 1) AND (((a + 1) * 2) <= 5))", "((a + 1) * 2) >= 1 AND ((a + 1) * 2) <= 5"),
            ("(a+1)::text||'x' <> b", "((((a + 1))::text || 'x'::text) <> b)", "(((a + 1)::text) || 'x'::text) <> b"),
            ("(a+1)is null", "((a + 1) IS NULL)", "(a + 1) IS NULL"),
            ("(a>0) is true", "((a > 0) IS TRUE)", "(a > 0) IS TRUE"),
            ("(a>0)=(n>0)", "((a > 0) = (n > (0)::numeric))", "(a > 0) = (n > 0::numeric)"),
            ("not (a=1 or bo) and not a=2", "((NOT ((a = 1) OR bo)) AND (NOT (a = 2)))", "NOT (a = 1 OR bo) AND NOT a = 2"),
            ("(ts+interval '1 day') at time zone 'utc' > '2020-01-01'", "(((ts + '1 day'::interval) AT TIME ZONE 'utc'::text) > '2020-01-01 00:00:00'::timestamp without time zone)", "((ts + '1 day'::interval) AT TIME ZONE 'utc'::text) > '2020-01-01 00:00:00'::timestamp without time zone"),
            ("coalesce(a+1,a*2)>0", "(COALESCE((a + 1), (a * 2)) > 0)", "COALESCE(a + 1, a * 2) > 0"),
            ("length(b||'x')+1>0", "((length((b || 'x'::text)) + 1) > 0)", "(length(b || 'x'::text) + 1) > 0"),
            ("(a in (1,2)) is not null", "((a = ANY (ARRAY[1, 2])) IS NOT NULL)", "(a = ANY (ARRAY[1, 2])) IS NOT NULL"),
            ("a%2+1=0", "(((a % 2) + 1) = 0)", "(a % 2 + 1) = 0"),
            ("extract(year from ts + interval '1 day')>1", "(EXTRACT(year FROM (ts + '1 day'::interval)) > (1)::numeric)", "EXTRACT(year FROM ts + '1 day'::interval) > 1::numeric"),
        ] {
            let both = Some((shown.to_string(), plain.to_string()));
            assert_eq!(expression(written, &columns), both, "{written}");
            // Printed, it is read again as the same; an array's cast goes to its
            // elements then, a list of `AND` is one with that it stands in, and
            // `(- 5)` is a number, in PostgreSQL too.
            if !["])::text[]", ")) AND bo)", "(- 5)"].iter().any(|part| shown.contains(part)) {
                assert_eq!(expression(shown, &columns), both, "{written}");
            }
            if ![")) AND bo)", "(- 5)"].iter().any(|part| shown.contains(part)) {
                let again = super::read_as(shown, &columns, true).map(|node| node.plain);
                assert_eq!(again.as_deref(), Some(plain), "{shown}");
            }
        }
        for left in ["f(a) > 0", "b ->> 'a' = 'x'", "(a, b) = (1, 'x')", "a = 1 --", "j @> '{}'", "b = E'x'", "(a > 0", "coalesce(a, 1.5) > 0", "c > 1", "length(a) > 1", "v::varchar = b"] {
            assert_eq!(expression(left, &columns), None, "{left}");
        }
    }

    #[test]
    fn a_default_is_printed_as_postgresql_prints_it() {
        for (ty, written, shown) in [
            ("integer", "1+2", "(1 + 2)"),
            ("integer", "-5", "'-5'::integer"),
            ("integer", "+5", "(+ 5)"),
            ("numeric", "1e3", "'1000'::numeric"),
            ("numeric", "20.0", "20.0"),
            ("text", "'x'", "'x'::text"),
            ("character varying", "'ab'", "'ab'::character varying"),
            ("text", "upper('a')", "upper('a'::text)"),
            ("text", "'a'||'b'", "('a'::text || 'b'::text)"),
            ("timestamp without time zone", "'2020-01-02 03:04:05'", "'2020-01-02 03:04:05'::timestamp without time zone"),
            ("timestamp without time zone", "'2020-01-02'", "'2020-01-02 00:00:00'::timestamp without time zone"),
            ("timestamp without time zone", "'2020-01-02 03:04'", "'2020-01-02 03:04:00'::timestamp without time zone"),
            ("timestamp without time zone", "'2020-01-02 03:04:05.50'", "'2020-01-02 03:04:05.5'::timestamp without time zone"),
            ("timestamp without time zone", "now() + interval '1 day'", "(now() + '1 day'::interval)"),
            ("time without time zone", "'10:00'", "'10:00:00'::time without time zone"),
            ("interval", "'90 minutes'", "'01:30:00'::interval"),
            ("interval", "'1 day'", "'1 day'::interval"),
            ("interval", "'3 days'", "'3 days'::interval"),
            ("interval", "'2 weeks'", "'14 days'::interval"),
            ("interval", "'6 months'", "'6 mons'::interval"),
            ("interval", "'1 year'", "'1 year'::interval"),
            ("date", "'2020-01-02'", "'2020-01-02'::date"),
            ("boolean", "(not true)", "(NOT true)"),
            ("boolean", "'yes'", "true"),
            ("boolean", "false", "false"),
            ("integer", "1::int", "1"),
            ("bigint", "5::bigint", "(5)::bigint"),
            ("numeric", "5", "5"),
            ("integer", "2.0", "2.0"),
            ("text", "'a'::varchar", "'a'::character varying"),
            ("bigint", "5000000000", "'5000000000'::bigint"),
            ("bigint", "(2*3)+1", "((2 * 3) + 1)"),
            ("integer[]", "'{1,2}'", "'{1,2}'::integer[]"),
            ("integer[]", "array[1,2]", "ARRAY[1, 2]"),
            ("text[]", "'{}'", "'{}'::text[]"),
            ("text[]", "array[]::text[]", "ARRAY[]::text[]"),
            ("text[]", "array['a','b']", "ARRAY['a'::text, 'b'::text]"),
            ("jsonb", "'{}'", "'{}'::jsonb"),
            ("uuid", "gen_random_uuid()", "gen_random_uuid()"),
            ("double precision", "1.5", "1.5"),
            ("double precision", "1e3", "'1000'::numeric"),
            ("numeric", "1e-3", "0.001"),
            ("numeric", "1.50e1", "15.0"),
            ("numeric", "-1.50", "'-1.50'::numeric"),
            ("integer", "10/3", "(10 / 3)"),
            ("integer", "floor(random()*10)", "floor((random() * (10)::double precision))"),
            ("timestamp without time zone", "(now() at time zone 'utc')", "(now() AT TIME ZONE 'utc'::text)"),
            ("text", "to_char(now(), 'YYYY')", "to_char(now(), 'YYYY'::text)"),
            ("timestamp with time zone", "date_trunc('day', now())", "date_trunc('day'::text, now())"),
            ("timestamp with time zone", "current_timestamp", "CURRENT_TIMESTAMP"),
            ("bigint", "extract(epoch from now())", "EXTRACT(epoch FROM now())"),
            ("text", "coalesce('a','b')", "COALESCE('a'::text, 'b'::text)"),
            ("integer", "case when true then 1 else 2 end", "\nCASE\n    WHEN true THEN 1\n    ELSE 2\nEND"),
            ("integer", "case when true then 1 end", "\nCASE\n    WHEN true THEN 1\n    ELSE NULL::integer\nEND"),
            ("text", "(now())::text", "(now())::text"),
            ("timestamp with time zone", "'2020-01-02 03:04:05+00'", "'2020-01-02 03:04:05+00'::timestamp with time zone"),
            ("bigint", "'7'", "'7'::bigint"),
            ("smallint", "'7'", "'7'::smallint"),
            ("integer", "'-7'", "'-7'::integer"),
            ("integer", "'7'", "7"),
            ("numeric", "'2'", "'2'::numeric"),
            ("numeric", "'1.5'", "1.5"),
            ("text", "md5(random()::text)", "md5((random())::text)"),
            ("timestamp with time zone", "now() + '30 days'", "(now() + '30 days'::interval)"),
            ("boolean", "(1 < 2 and 3 > 2 or false)", "(((1 < 2) AND (3 > 2)) OR false)"),
            ("date", "current_date + 7", "(CURRENT_DATE + 7)"),
            ("text", "current_user", "CURRENT_USER"),
            ("text", "('x')", "'x'::text"),
        ] {
            assert_eq!(super::default(written, ty).as_deref(), Some(shown), "{written}");
            assert_eq!(super::default(shown, ty).as_deref(), Some(shown), "{written}");
        }
        for (ty, left) in [("integer", "f(1)"), ("timestamp with time zone", "'2020-01-02'"), ("text", "null"), ("bytea", "'\\x01'"), ("numeric", "'NaN'")] {
            assert_eq!(super::default(left, ty), None, "{left}");
        }
    }
}
