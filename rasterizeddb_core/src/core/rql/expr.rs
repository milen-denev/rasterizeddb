//! Scalar expressions evaluated once per row.
//!
//! `COALESCE`, `NULLIF`, `LEAST`, `GREATEST`, `MOD`, `CASE WHEN` and `::` casts
//! all depend on the row they are applied to, so they cannot be folded into a
//! single value the way a literal can. This module parses them against a schema
//! and evaluates them against a row.
//!
//! # What is refused
//!
//! An expression this cannot parse is an **error**, never a fallback. The
//! write path previously handed an unrecognised expression to the value codec,
//! which stored the text it was given: `SET t = COALESCE(t, 'z')` wrote the
//! characters `COALESCE(t, 'z')` into the column and reported success. A
//! statement the engine cannot evaluate has to say so.

#[cfg(test)]
use smallvec::SmallVec;

use crate::core::db_type::DbType;
use crate::core::row::row::Row;
use crate::core::row::schema::SchemaField;

/// A value produced by evaluating an expression.
#[derive(Debug, Clone, PartialEq)]
pub enum Value {
    /// SQL NULL — distinct from an empty string, which is a value.
    Null,
    Data {
        bytes: Vec<u8>,
        db_type: DbType,
    },
}

impl Value {
    pub fn is_null(&self) -> bool {
        matches!(self, Value::Null)
    }

    /// The memory it takes, itself included.
    pub(crate) fn held(&self) -> u64 {
        let bytes = match self {
            Value::Data { bytes, .. } => bytes.capacity(),
            Value::Null => 0,
        };
        (std::mem::size_of::<Value>() + bytes) as u64
    }

    /// The type this value carries, or `None` for NULL.
    pub fn db_type(&self) -> Option<&DbType> {
        match self {
            Value::Data { db_type, .. } => Some(db_type),
            Value::Null => None,
        }
    }
}

/// A comparison used by `CASE WHEN`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Cmp {
    Eq,
    Ne,
    Lt,
    Le,
    Gt,
    Ge,
    IsNull,
    IsNotNull,
    /// `IS [NOT] TRUE` / `IS [NOT] FALSE` on a boolean, with SQL's third
    /// value: a NULL is neither true nor false, so `IS NOT TRUE` holds for it.
    /// (`IS [NOT] UNKNOWN` is `IS [NOT] NULL`.)
    IsTrue,
    IsNotTrue,
    IsFalse,
    IsNotFalse,
}

/// A condition: a comparison between two expressions, or a null test on one.
#[derive(Debug, Clone)]
pub struct Condition {
    pub left: Box<Expr>,
    pub cmp: Cmp,
    pub right: Option<Box<Expr>>,
    /// Whether a side reads a NUMERIC with more places than the engine's,
    /// decided on the first row and kept: [`eval_condition_3vl`] asked it of
    /// both sides on every row, a walk of the tree that cost a `CASE` over
    /// 60k rows some 2.6% of its instructions.
    pub wide: WideOnce,
}

/// [`Condition::wide`]: computed once, on first use.
#[derive(Debug, Clone, Default)]
pub struct WideOnce(std::sync::OnceLock<bool>);

/// A boolean condition tree: comparisons joined by `AND`/`OR`, possibly
/// parenthesised. `CASE WHEN` arms are the consumer — a real application
/// writes `WHEN layout_columns IS NULL OR layout_columns <= 0 THEN …` — while
/// a bare comparison stays a [`Condition`], which the aggregate `FILTER` and
/// join paths keep using unchanged.
#[derive(Debug, Clone)]
pub enum Cond {
    Cmp(Condition),
    /// All parts must hold. Binds tighter than `Or`, as SQL's `AND` does.
    And(Vec<Cond>),
    /// Any part suffices.
    Or(Vec<Cond>),
    /// SQL's three-valued NOT: TRUE for FALSE, FALSE for TRUE, UNKNOWN for
    /// UNKNOWN. Evaluated through [`eval_cond_3vl`] even by [`eval_cond`],
    /// so a NULL comparison under it never becomes TRUE.
    Not(Box<Cond>),
}

/// A scalar expression.
#[derive(Debug, Clone)]
pub enum Expr {
    /// A column of the row being evaluated.
    Column(SchemaField),
    /// A condition's truth as a boolean value, the condition evaluated once:
    /// TRUE, FALSE, or NULL for unknown. What `CASE WHEN c THEN true WHEN
    /// NOT (c) THEN false END` means, the form a condition is written as a
    /// value in ([`parse_case`]). Read as that `CASE`, `c` ran twice, and
    /// with a volatile function in it the two could disagree:
    /// `(random() < 0.8)` came out NULL for about one row in six.
    Truth(Box<Cond>),
    /// A written constant.
    Literal {
        bytes: Vec<u8>,
        db_type: DbType,
    },
    Null,
    /// A nullary function — `now()`, `gen_random_uuid()` — evaluated per row.
    Scalar(crate::core::rql::aggregate::ScalarFunc),
    /// First argument that is not NULL.
    Coalesce(Vec<Expr>),
    /// NULL when the two are equal, otherwise the first.
    NullIf(Box<Expr>, Box<Expr>),
    Least(Vec<Expr>),
    Greatest(Vec<Expr>),
    /// Remainder, over integers.
    Mod(Box<Expr>, Box<Expr>),
    Case {
        whens: Vec<(Cond, Expr)>,
        otherwise: Option<Box<Expr>>,
    },
    /// A `CASE` with a branch for each of many keys, all casts to one type,
    /// found by the key the row holds (`rql::joined_values`). Never parsed
    /// from a statement's own text.
    ByKey(std::sync::Arc<crate::core::rql::joined_values::ByKey>),
    /// `expr::type` — a change of type, not of value.
    Cast(Box<Expr>, DbType),
    /// `expr::numeric(p, s)`: the value — a `Cast` to `NUMERIC` — rounded to
    /// `s` places, refused past `p` digits. A `Cast` carries no modifier, so
    /// `(3 * 1.5)::numeric(10,2)` was a plain cast and came back as
    /// 4.500000000 where PostgreSQL gives 4.50.
    NumericCast {
        value: Box<Expr>,
        precision: u32,
        scale: u32,
    },
    /// `expr::varchar(n)`, `::char(n)`, `::timestamp(p)`, `::time(p)`,
    /// `::interval(p)`: the value — a `Cast` to the type — held to the
    /// type's modifier, as PostgreSQL's explicit cast holds it ([`CastTypmod`]).
    /// A `Cast` carries no modifier, and these were plain casts: `'abcd'::
    /// varchar(2)` was `abcd`, so `WHERE s::varchar(2) = 'ab'` matched nothing.
    TypmodCast {
        value: Box<Expr>,
        typmod: CastTypmod,
    },
    /// Binary arithmetic: `a + b`, `a * b`, and so on.
    Arith(Box<Expr>, ArithOp, Box<Expr>),
    /// `a || b` — string concatenation. Not arithmetic: its operands are text
    /// and a NULL operand makes the whole result NULL.
    Concat(Box<Expr>, Box<Expr>),
    /// A function over one or more arguments, evaluated per row.
    Call(TextFunc, Vec<Expr>),
    /// `doc->'a'->>'b'` — a value reached inside a stored document.
    ///
    /// The steps are resolved against the encoded bytes, so only the value
    /// asked for is decoded rather than the whole document.
    JsonPath {
        column: SchemaField,
        steps: Vec<crate::core::jsonb::Step>,
        /// `->>` rather than `->`: the value is wanted as text, so a string
        /// yields its own contents instead of a quoted JSON string.
        as_text: bool,
    },
    /// A path into a document that is not a column: `('{"a":1}'::jsonb)->'a'`,
    /// `s::jsonb->>'k'`, `to_jsonb(x)->0`. `base` is `jsonb`, or `json` when
    /// `yields_json_text` says so (its text read where the path leads). Read
    /// as anything else, the arrow was taken for a cast's type name
    /// ("cast to 'jsonb->'a''") or, parenthesised, dropped: the whole
    /// document came back.
    PathOf {
        base: Box<Expr>,
        steps: Vec<crate::core::jsonb::Step>,
        as_text: bool,
    },
    /// `doc #> ARRAY[k1, k2]` / `#>>` with path elements that are not
    /// constants (columns, parameters already bound, expressions): each
    /// element's text is a `#>` step, an object's key or an array's position
    /// as the container decides (`jsonb::Step::Either`), as in PostgreSQL. A
    /// NULL element makes the result NULL. A path of constants is rewritten
    /// to a literal path before parsing (`sql_scan::json_path_arrays`); this
    /// is the rest, which failed to parse.
    DynamicPath {
        base: Box<Expr>,
        keys: Vec<Expr>,
        as_text: bool,
    },
}

/// The modifier of a cast the evaluator applies ([`Expr::TypmodCast`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CastTypmod {
    /// `character(n)` (padded on output, compared without trailing spaces)
    /// or `character varying(n)`: cut to the length.
    Text(crate::core::rql::type_modifier::TextTypmod),
    /// `timestamp(p)` / `timestamptz(p)`: rounded to `p` fractional digits.
    Timestamp(u32),
    /// `time(p)`.
    Time(u32),
    /// `timetz(p)`.
    TimeTz(u32),
    /// `interval(p)`: its time part rounded to `p` fractional digits.
    Interval(u32),
    /// `bit(n)`, cut or filled with zeros at the right, or `bit varying(n)`,
    /// cut.
    Bits(u32),
    /// `bit(n)` of an integer, which the cast's value still is: its low bits.
    IntegerBits(u32),
    /// A `character` of no length with the blanks of the value it was made of
    /// (`rql::char_blanks`), which the cast's value already has.
    Shown,
}

/// The modifier of the cast `target` names, when it has one this evaluator
/// applies: `varchar(n)`, `char(n)` (and a bare `character`, `char(1)`),
/// `timestamp(p)`, `timestamptz(p)`, `time(p)`, `timetz(p)`, `interval(p)`.
fn cast_typmod(target: &str, db_type: &DbType) -> Result<Option<CastTypmod>, String> {
    if *db_type == DbType::STRING {
        return Ok(match crate::core::rql::type_modifier::parse_text_typmod(target) {
            Some(Ok(t)) => Some(CastTypmod::Text(t)),
            Some(Err(e)) => return Err(e),
            None => None,
        });
    }
    if matches!(db_type, DbType::BIT | DbType::VARBIT) {
        // A bare `bit` is `bit(1)`; quoted, `"bit"` is the type with no
        // length, as the engine writes it where it keeps every bit.
        if *db_type == DbType::BIT && target.trim().eq_ignore_ascii_case("bit") {
            return Ok(Some(CastTypmod::Bits(1)));
        }
        return match crate::core::rql::type_modifier::parse_bit_typmod(target) {
            Some(Ok(crate::core::rql::type_modifier::TextTypmod::Bits(n))) => Ok(Some(CastTypmod::Bits(n))),
            Some(Err(e)) => Err(e),
            _ => Ok(None),
        };
    }
    if !matches!(db_type, DbType::DATETIME | DbType::TIMESTAMP | DbType::TIME | DbType::TIMETZ | DbType::INTERVAL) {
        return Ok(None);
    }
    // `interval hour to minute`, `interval day to second(0)`: the fields
    // with the precision (`type_modifier::parse_time_precision`).
    if *db_type == DbType::INTERVAL {
        if let Some(t) = crate::core::rql::type_modifier::parse_time_precision(target) {
            return match t? {
                crate::core::rql::type_modifier::TextTypmod::Precision(p) => Ok(Some(CastTypmod::Interval(p))),
                _ => Ok(None),
            };
        }
    }
    let text = target.trim();
    let Some(open) = text.find('(') else { return Ok(None) };
    let Some(close) = text[open..].find(')').map(|c| c + open) else { return Ok(None) };
    let digits = text[open + 1..close].trim();
    // The TDS front end's `timestamp(datetime)` / `timestamp(smalldatetime)`
    // (`type_modifier::SQLSERVER_DATETIME`): rounded as SQL Server rounds.
    if matches!(db_type, DbType::DATETIME | DbType::TIMESTAMP)
        && let Some(Ok(crate::core::rql::type_modifier::TextTypmod::Precision(p))) =
            crate::core::rql::type_modifier::parse_time_precision(text)
        && p > crate::core::rql::type_modifier::PRECISION_DIGITS
    {
        return Ok(Some(CastTypmod::Timestamp(p)));
    }
    let precision: i64 = digits
        .parse()
        .map_err(|_| format!("invalid type modifier '{}'", digits))?;
    if precision < 0 {
        return Err(format!("{} precision must not be negative", crate::core::value_codec::pg_input_type_name(db_type)));
    }
    // Past six PostgreSQL warns and keeps six, which changes nothing.
    let precision = precision.min(6) as u32;
    // By the type the value is cast to, whose layout the rounding reads.
    Ok(match db_type {
        DbType::DATETIME | DbType::TIMESTAMP => Some(CastTypmod::Timestamp(precision)),
        DbType::TIME => Some(CastTypmod::Time(precision)),
        DbType::TIMETZ => Some(CastTypmod::TimeTz(precision)),
        DbType::INTERVAL => Some(CastTypmod::Interval(precision)),
        _ => None,
    })
}

/// `value`, the result of a cast, held to the cast's modifier.
fn apply_cast_typmod(value: Value, typmod: CastTypmod) -> Result<Value, String> {
    let Value::Data { bytes, db_type } = value else { return Ok(Value::Null) };
    if let CastTypmod::IntegerBits(n) = typmod {
        let v = as_i64_bytes(&db_type, &bytes).ok_or_else(|| "an integer could not be read".to_string())?;
        return Ok(Value::Data { bytes: crate::core::pg_types::bits_of_integer(v, n), db_type: DbType::BIT });
    }
    let bytes = match typmod {
        CastTypmod::Bits(n) => {
            crate::core::pg_types::resize_bits(&bytes, n, db_type == DbType::BIT).unwrap_or(bytes)
        }
        CastTypmod::IntegerBits(_) | CastTypmod::Shown => bytes,
        CastTypmod::Text(t) => match std::str::from_utf8(&bytes) {
            Ok(text) => t.cast(text).as_bytes().to_vec(),
            Err(_) => bytes,
        },
        // Rounded as an assignment to a column of the precision rounds
        // (`type_modifier::round_time_bytes`), a timestamp on PostgreSQL's
        // epoch: `1999-12-31 23:59:59.5::timestamp(0)` is 23:59:59.
        CastTypmod::Timestamp(p) | CastTypmod::Time(p) | CastTypmod::TimeTz(p) | CastTypmod::Interval(p) => {
            crate::core::rql::type_modifier::round_time_bytes(&db_type, &bytes, p).unwrap_or(bytes)
        }
    };
    Ok(Value::Data { bytes, db_type })
}

/// An integer function argument as a number: an integer of any width, or
/// its text.
fn integer_argument(bytes: &[u8], db_type: &DbType) -> Option<i64> {
    Some(match db_type {
        DbType::I8 => i64::from(*bytes.first()? as i8),
        DbType::I16 => i64::from(i16::from_le_bytes(bytes.try_into().ok()?)),
        DbType::I32 => i64::from(i32::from_le_bytes(bytes.try_into().ok()?)),
        DbType::I64 => i64::from_le_bytes(bytes.try_into().ok()?),
        DbType::STRING => std::str::from_utf8(bytes).ok()?.trim().parse().ok()?,
        _ => return None,
    })
}

/// A `character varying` column compared with a `character(n)` value, read
/// as PostgreSQL resolves `bpchar = varchar`: blank-padded, its trailing
/// spaces not part of it (`rtrim`). A join's condition, evaluated over the
/// joined row, compares two columns this way.
fn blank_pad_varying(expr: &mut Expr) {
    if yields_varchar(expr) {
        let value = std::mem::replace(expr, Expr::Null);
        *expr = Expr::Call(TextFunc::Rtrim, vec![value]);
    }
}

/// Whether `expr` yields a `character varying`: a column declared so, a cast
/// to the type, or a `COALESCE`, `GREATEST`, `LEAST` or `CASE` of one, which
/// is of its first typed branch's type, a `CASE` of its `ELSE`'s before the
/// others'.
pub(crate) fn yields_varchar(expr: &Expr) -> bool {
    use crate::core::rql::type_modifier::TextTypmod;
    crate::core::stack_limit::must();
    let typed = |b: &&Expr| !matches!(b, Expr::Null | Expr::Literal { db_type: DbType::STRING, .. });
    match expr {
        Expr::Column(f) => f.db_type == DbType::STRING && matches!(f.text_typmod(), Some(TextTypmod::Varchar(_))),
        Expr::TypmodCast { typmod: CastTypmod::Text(TextTypmod::Varchar(_)), .. } => true,
        Expr::Coalesce(args) | Expr::Least(args) | Expr::Greatest(args) => args.iter().find(typed).is_some_and(yields_varchar),
        Expr::Case { whens, otherwise } => {
            otherwise.as_deref().into_iter().chain(whens.iter().map(|(_, e)| e)).find(typed).is_some_and(yields_varchar)
        }
        _ => false,
    }
}

/// `NULLIF(value, other)` where one of the two is a `character(n)`: compared
/// as `=` compares them, and giving the value as it is written.
fn null_if_padded(value: Expr, mut other: Expr) -> Expr {
    if yields_bpchar(&value) {
        strip_trailing_spaces(&mut other);
        blank_pad_varying(&mut other);
        return Expr::NullIf(Box::new(value), Box::new(other));
    }
    let mut read = value.clone();
    strip_trailing_spaces(&mut read);
    blank_pad_varying(&mut read);
    let equal = Condition { left: Box::new(read), cmp: Cmp::Eq, right: Some(Box::new(other)), wide: Default::default() };
    Expr::Case { whens: vec![(Cond::Cmp(equal), Expr::Null)], otherwise: Some(Box::new(value)) }
}

/// What each item of `items`, a list beside `left` in an `IN`, is cast to so
/// that it is compared as the one type PostgreSQL gives the list: of a
/// `character varying` and `character(n)` constants that is the first, whose
/// blanks count; of a `character(n)` it is that. Only the items that read no
/// column are of the list, and only of two or more. `None` for an item read
/// as it is.
fn listed_texts(left: &str, items: &[String], schema: &[SchemaField]) -> Vec<Option<&'static str>> {
    let as_written = vec![None; items.len()];
    if items.len() < 2 || !items.iter().any(|i| i.contains("::") || crate::core::sql_scan::contains_ignore_ascii_case(i, b"cast")) {
        return as_written;
    }
    let Ok(left) = parse(left, schema) else { return as_written };
    let (padded, varying) = (yields_bpchar(&left), yields_varchar(&left));
    if !(padded || varying) {
        return as_written;
    }
    let read: Vec<Option<Expr>> =
        items.iter().map(|i| parse(i.trim(), schema).ok().filter(|e| columns_of(e).is_empty())).collect();
    if read.iter().flatten().count() < 2 {
        return as_written;
    }
    read.iter()
        .map(|item| match item {
            Some(e) if varying && yields_bpchar(e) => Some("text"),
            Some(Expr::Literal { .. } | Expr::Null) | None => None,
            Some(e) if padded && static_type(e) == DbType::STRING && !yields_bpchar(e) => Some("bpchar"),
            _ => None,
        })
        .collect()
}

/// The string type the elements of `ARRAY[…]` have in common, that of the
/// first with a type and `text` where none has, when `left` or one of them is
/// a `character(n)`; `None` where it makes no difference to a comparison.
fn elements_text(left: &str, elements: &[String], schema: &[SchemaField]) -> Option<&'static str> {
    let left = parse(left, schema).ok().filter(|e| !matches!(e, Expr::Literal { .. } | Expr::Null))?;
    if static_type(&left) != DbType::STRING {
        return None;
    }
    let read: Vec<Expr> = elements.iter().map(|e| parse(e, schema).ok()).collect::<Option<_>>()?;
    if !yields_bpchar(&left) && !read.iter().any(yields_bpchar) {
        return None;
    }
    let untyped = |e: &&Expr| matches!(e, Expr::Null | Expr::Literal { db_type: DbType::STRING, .. });
    match read.iter().find(|e| !untyped(e)) {
        None => Some("text"),
        Some(e) if static_type(e) != DbType::STRING => None,
        Some(e) if yields_bpchar(e) => Some("bpchar"),
        Some(e) if yields_varchar(e) => Some("varchar"),
        Some(_) => Some("text"),
    }
}

/// A string literal without its trailing spaces: how one compared with a
/// `character(n)` value is read.
fn strip_trailing_spaces(expr: &mut Expr) {
    if let Expr::Literal { bytes, db_type: DbType::STRING } = expr {
        while bytes.last() == Some(&b' ') {
            bytes.pop();
        }
    }
}

/// Whether `expr` yields a `character(n)` value: a column declared so, or a
/// cast to the type. Such a value is held without its trailing spaces
/// (`type_modifier::TextTypmod`), and a string compared with it is read the
/// same way, as PostgreSQL's `bpchar` comparison reads both sides.
pub fn yields_bpchar(expr: &Expr) -> bool {
    crate::core::stack_limit::must();
    use crate::core::rql::type_modifier::TextTypmod;
    match expr {
        // A legacy `CHAR` is `character(1)` too (`value_codec::legacy_char_text`).
        Expr::Column(f) => {
            (matches!(f.text_typmod(), Some(TextTypmod::Bpchar(_))) && f.db_type == DbType::STRING)
                || f.db_type == DbType::CHAR
        }
        Expr::TypmodCast { typmod: CastTypmod::Text(TextTypmod::Bpchar(_)) | CastTypmod::Shown, .. } => true,
        // `CASE`, `COALESCE`, `NULLIF`, `GREATEST`, `LEAST` over
        // `character(n)` values and untyped strings are `bpchar`, as
        // PostgreSQL's common type of them is.
        _ => common_bpchar(expr).is_some(),
    }
}

/// The branches of `expr` when it is a `CASE`, `COALESCE`, `NULLIF`,
/// `GREATEST` or `LEAST` whose common type is `bpchar`: at least one branch
/// yields `character(n)` and every other is one too, an untyped string
/// literal or `NULL`. With them, whether any branch is such a literal.
fn common_bpchar(expr: &Expr) -> Option<(Vec<&Expr>, bool)> {
    let branches: Vec<&Expr> = match expr {
        Expr::Coalesce(args) | Expr::Least(args) | Expr::Greatest(args) => args.iter().collect(),
        Expr::NullIf(a, _) => vec![a.as_ref()],
        // The `ELSE` first, as PostgreSQL resolves the type
        // (`blank_pad_text_branches`).
        Expr::Case { whens, otherwise } => otherwise.as_deref().into_iter().chain(whens.iter().map(|(_, e)| e)).collect(),
        _ => return None,
    };
    let mut any = false;
    let mut literal = false;
    for b in &branches {
        match b {
            Expr::Null => {}
            Expr::Literal { db_type: DbType::STRING, .. } => literal = true,
            other if yields_bpchar(other) => any = true,
            // A text value after a `character(n)` one, coerced to it
            // (`blank_pad_text_branches`).
            Expr::Call(TextFunc::Rtrim, _) if any => {}
            _ => return None,
        }
    }
    any.then_some((branches, literal))
}

/// The branches of a `CASE`, `COALESCE`, `GREATEST` or `LEAST` whose first
/// typed branch yields `character(n)`: PostgreSQL resolves their common type
/// to `bpchar` (the first of two types each casts to implicitly), so a text
/// branch after it is read blank-padded, without its trailing spaces.
/// Wrapped in `rtrim` here, it compares, groups and keys as that type does;
/// the [`common_bpchar`] that follows then reads the whole as `bpchar`.
/// A text branch first makes the common type text, and nothing changes.
fn blank_pad_text_branches<'a>(branches: impl Iterator<Item = &'a mut Expr>) {
    let mut padded: Option<bool> = None;
    for branch in branches {
        match branch {
            Expr::Null | Expr::Literal { db_type: DbType::STRING, .. } => {}
            other => match padded {
                None => padded = Some(yields_bpchar(other)),
                Some(false) => return,
                Some(true) => {
                    if !yields_bpchar(other) && static_type(other) == DbType::STRING {
                        let text = std::mem::replace(other, Expr::Null);
                        *other = Expr::Call(TextFunc::Rtrim, vec![text]);
                    }
                }
            },
        }
    }
}

/// The declared length a select-list item that yields `character(n)` is
/// shown at (`DbType::BPCHAR`), when it has one: a column declared so, or a
/// cast to the type.
pub fn bpchar_width(expr: &Expr) -> Option<u32> {
    crate::core::stack_limit::must();
    use crate::core::rql::type_modifier::TextTypmod;
    match expr {
        Expr::Column(f) if f.db_type == DbType::STRING => match f.text_typmod() {
            Some(TextTypmod::Bpchar(n)) => Some(n),
            _ => None,
        },
        Expr::TypmodCast { typmod: CastTypmod::Text(TextTypmod::Bpchar(n)), .. } => Some(*n),
        Expr::TypmodCast { typmod: CastTypmod::Shown, .. } => Some(0),
        // A common `bpchar` of branches of one length keeps it; with another
        // length or an untyped string among them it has none, as in
        // PostgreSQL, and is shown as stored.
        other => {
            let (branches, literal) = common_bpchar(other)?;
            let mut widths = branches.iter().filter(|b| !matches!(b, Expr::Null | Expr::Literal { .. })).map(|b| bpchar_width(b));
            let first = widths.next().flatten()?;
            Some(if !literal && widths.all(|w| w == Some(first)) { first } else { 0 })
        }
    }
}

/// What `pg_typeof` names the text `expr`: the type of a column or a cast that
/// is declared as another than `text`.
fn declared_text_name(expr: &Expr) -> &'static str {
    use crate::core::rql::type_modifier::TextTypmod;
    if bpchar_width(expr).is_some() {
        return "character";
    }
    let typmod = match expr {
        Expr::Column(f) => f.text_typmod(),
        Expr::TypmodCast { typmod: CastTypmod::Text(typmod), .. } => Some(*typmod),
        _ => None,
    };
    match typmod {
        Some(TextTypmod::Varchar(_)) => "character varying",
        _ => match expr {
            Expr::Column(f) => match crate::core::rql::type_modifier::catalogue_type_of(f) {
                Some(19) => "name",
                Some(18) => "\"char\"",
                _ => "text",
            },
            _ => "text",
        },
    }
}

/// `expr`, which yields `character(n)`, as the value PostgreSQL has: each
/// branch it may come from filled with the blanks of its own length. A value
/// here is held without them, and only a length of the whole fills it.
fn with_blanks(expr: &Expr) -> Expr {
    crate::core::stack_limit::must();
    use crate::core::rql::type_modifier::TextTypmod;
    match (bpchar_width(expr), expr) {
        (Some(n @ 1..), _) => Expr::Call(
            TextFunc::Rpad,
            vec![expr.clone(), Expr::Literal { bytes: (n as i32).to_le_bytes().to_vec(), db_type: DbType::I32 }],
        ),
        (Some(0), Expr::Coalesce(args)) => Expr::Coalesce(args.iter().map(with_blanks).collect()),
        (Some(0), Expr::Least(args)) => Expr::Least(args.iter().map(with_blanks).collect()),
        (Some(0), Expr::Greatest(args)) => Expr::Greatest(args.iter().map(with_blanks).collect()),
        (Some(0), Expr::Case { whens, otherwise }) => Expr::Case {
            whens: whens.iter().map(|(when, then)| (when.clone(), with_blanks(then))).collect(),
            otherwise: otherwise.as_deref().map(|e| Box::new(with_blanks(e))),
        },
        // Compared without them.
        (Some(0), Expr::NullIf(value, _)) => {
            let gone = Cond::Cmp(Condition {
                left: Box::new(expr.clone()),
                cmp: Cmp::IsNull,
                right: None,
                wide: Default::default(),
            });
            Expr::Case { whens: vec![(gone, Expr::Null)], otherwise: Some(Box::new(with_blanks(value))) }
        }
        // `x::bpchar`: `x` as it is, its own blanks kept.
        (Some(0), Expr::TypmodCast { value, typmod: CastTypmod::Text(TextTypmod::Bpchar(_)) }) => match value.as_ref() {
            Expr::Cast(inner, DbType::STRING) if static_type(inner) == DbType::STRING => with_blanks(inner),
            _ => expr.clone(),
        },
        _ => expr.clone(),
    }
}

/// The arguments of `func` that PostgreSQL takes as the type they are, not as
/// text, each `character` with no length of its own [`with_blanks`]: a cast to
/// `bpchar` with none, which a trigger's `NEW.k` and a `MERGE`'s columns are
/// written with, is the text it was given. (One with a length is filled where
/// the function is evaluated.)
fn with_blanks_kept(func: crate::core::rql::pg_functions::PgFunc, args: Vec<Expr>) -> Vec<Expr> {
    use crate::core::rql::pg_functions::PgFunc::*;
    // How many arguments are text before the first of them.
    let text = match func {
        Concat | JsonBuildObject | JsonBuildObjectText | JsonBuildArray | JsonBuildArrayText | ToJson | ToJsonText => 0,
        ConcatWs | Format => 1,
        _ => return args,
    };
    let kept = |(n, arg): (usize, Expr)| if n >= text && bpchar_width(&arg) == Some(0) { with_blanks(&arg) } else { arg };
    args.into_iter().enumerate().map(kept).collect()
}

/// A function taking arguments, as opposed to the nullary [`ScalarFunc`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TextFunc {
    /// Quotes an identifier if it needs quoting, as PostgreSQL does.
    QuoteIdent,
    /// The schema a bare name resolves in. Always `public` here.
    CurrentSchema,
    /// `replace(text, from, to)`.
    Replace,
    /// Length in bytes of a stored value.
    ColumnSize,
    /// Bytes a relation occupies on disk, named by oid or by name.
    RelationSize,
    /// Lower/upper case.
    Lower,
    Upper,
    /// A collation key (`core::rql::collation::key`): `__rdb_ci_key(text)`,
    /// what a case-insensitive column's companion holds and its comparisons
    /// read; `CiAiKey` for case and accents.
    CiKey,
    CiAiKey,
    /// `__rdb_guid_key(uuid)`: a `uuid`'s key in SQL Server's order
    /// (`collation::Strength::GuidOrder`).
    GuidKey,
    /// `date_trunc('minute', ts)` — an instant floored to a unit.
    DateTrunc,
    /// `to_tsvector(config, document)` — a document reduced to its lexemes.
    ToTsVector,
    /// `to_tsquery(config, query)` — a boolean query over lexemes.
    ToTsQuery,
    /// `plainto_tsquery(config, text)` — every word of the text, `AND`ed.
    PlainToTsQuery,
    /// `phraseto_tsquery(config, text)` — every word, each followed by the
    /// next.
    PhraseToTsQuery,
    /// `websearch_to_tsquery(config, text)` — the search-box syntax.
    WebsearchToTsQuery,
    /// `ts_rank(weights, vector, query, normalization)`, its omitted
    /// arguments filled in at parse (`text_search::ts_rank`).
    TsRank,
    /// `@@`, as PostgreSQL's `ts_match_vq(tsvector, tsquery)`,
    /// `ts_match_tq(text, tsquery)` and `ts_match_tt(text, text)`: a vector
    /// and a query are both carried as their text here, so which each side
    /// is comes from the expression that made it (`expr::text_match`).
    TsMatchVq,
    TsMatchTq,
    TsMatchTt,
    /// `array_length(array, dimension)` — how many elements it holds.
    ArrayLength,
    /// `array_ndims(array)` — how many dimensions it has.
    ArrayNdims,
    /// `uuid_extract_timestamp(uuid)` — the instant in a v1 or v7 UUID.
    UuidExtractTimestamp,
    /// `uuid_extract_version(uuid)` — the version nibble of an RFC 9562 UUID.
    UuidExtractVersion,
    /// `length` / `char_length` / `character_length` — characters in a text
    /// value; for `bytea`, bytes (as PostgreSQL's `length(bytea)`).
    Length,
    /// `octet_length` — bytes in the stored value.
    OctetLength,
    /// `abs(x)` — the magnitude, in `x`'s own type.
    Abs,
    /// `__rdb_bucket(value, buckets)`: the bucket of an analytics table's
    /// `partition_by` value (`declared_partitions::bucket_of`); a NULL's is
    /// the first.
    Bucket,
    /// `round(x)` and `round(x, places)`, as PostgreSQL's overloads: a
    /// NUMERIC rounds half away from zero and keeps NUMERIC; an integer or a
    /// float alone becomes `double precision` rounded half to even (`rint`).
    /// `places` is a constant, held as an `I32` literal (or `Expr::Null`).
    Round,
    /// `trunc(x [, places])`: [`TextFunc::Round`] toward zero.
    Trunc,
    /// `__rdb_round_kept(x, places)`: SQL Server's `ROUND`, which rounds the
    /// value and keeps its type: a `decimal(19,6)` stays one (7.99 is
    /// 7.990000, where `round(x, 2)` is a numeric of two places), a float
    /// stays a float (PostgreSQL has no `round(double precision, integer)`)
    /// and an integer an integer (`ROUND(12345, -2)` is 12300). Half away
    /// from zero in each. `mssql::translate` writes it.
    RoundKept,
    /// `__rdb_trunc_kept(x, places)`: [`TextFunc::RoundKept`] toward zero,
    /// SQL Server's `ROUND(x, places, 1)`.
    TruncKept,
    /// `EXTRACT(field FROM x)`: a `numeric`, as PostgreSQL 14 and later
    /// return it, at the field's display scale (six places for `SECOND` and
    /// `EPOCH`, three for `MILLISECONDS`, none otherwise).
    /// The field is a canonical name ([`date_field`]) in an argument literal.
    ExtractField,
    /// `date_part('field', x)`: the same fields as a `double precision`.
    DatePart,
    /// `btrim` / `ltrim` / `rtrim(text [, characters])`: the characters
    /// (a space when none are given) taken off both ends, the start or the end.
    Btrim,
    Ltrim,
    Rtrim,
    /// `rpad` / `lpad(text, length [, fill])`: filled to `length`
    /// characters (a space when no fill is given) on the right or the left,
    /// or cut to it. What a pattern match reads a `character(n)` column as.
    Rpad,
    Lpad,
    /// `jsonb_typeof(doc)`: `object`, `array`, `string`, `number`, `boolean`
    /// or `null`.
    JsonbTypeof,
    /// `regexp_like(text, pattern [, flags])`: whether a POSIX regular
    /// expression matches, the boolean `~` (and, with flag `i`, `~*`) is.
    RegexpLike,
    /// `text LIKE pattern` as a value (`like_condition`): the pattern with
    /// PostgreSQL's default escape, a backslash.
    Like,
    /// `text ILIKE pattern`: [`TextFunc::Like`] with both sides lowered
    /// as the WHERE path's matcher lowers them (Unicode, not only ASCII).
    ILike,
    /// `doc @> doc` as a value (`jsonb_condition`); `<@` swaps the sides.
    JsonbContains,
    /// `doc ? key`: a top-level key, or string element (`jsonb::key_exists`).
    JsonbHasKey,
    /// `regexp_like` inside a CHECK (`__check_regexp_like`): a value the
    /// answer cannot be vouched for is NULL, and marks the evaluation
    /// uncertain ([`take_check_uncertainty`]), so the check is not judged
    /// for that row rather than judged another way.
    CheckRegexpLike,
    /// `__check_regexp_uncertain(s, p[, f])`: whether a CHECK's regular
    /// expression has no answer this engine can vouch for on `s` (a locale
    /// class over non-ASCII text). What ADD CONSTRAINT counts its stored
    /// rows not judged by.
    CheckRegexpUncertain,
    /// `similar_to_escape(pattern [, escape])`: a `SIMILAR TO` pattern as the
    /// anchored regular expression it means, as `pg_dump` writes `SIMILAR
    /// TO` (`x ~ similar_to_escape('a%')`).
    SimilarToEscape,
    /// One of PostgreSQL's everyday functions (`rql::pg_functions`).
    Pg(crate::core::rql::pg_functions::PgFunc),
}

/// A binary arithmetic operator.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ArithOp {
    Add,
    Sub,
    Mul,
    Div,
    Rem,
}

impl ArithOp {
    fn symbol(self) -> char {
        match self {
            ArithOp::Add => '+',
            ArithOp::Sub => '-',
            ArithOp::Mul => '*',
            ArithOp::Div => '/',
            ArithOp::Rem => '%',
        }
    }
}

/// True when `text` is something this module must handle rather than a plain
/// literal — used to decide whether an assignment needs per-row evaluation.
pub fn needs_evaluation(text: &str) -> bool {
    let trimmed = text.trim();
    if trimmed.starts_with('\'') {
        // A quoted literal may contain anything, including `::`.
        return false;
    }
    if trimmed.contains("::") {
        return true;
    }
    // `a[1]`, `a[1] + 1`: a subscript (no unquoted name holds a bracket).
    if trimmed.contains('[') && !trimmed.ends_with("[]") {
        return true;
    }
    // `ARRAY[a, b]`, and any expression over one or subscripting one.
    if trimmed.len() >= 6
        && trimmed.as_bytes().windows(6).enumerate().any(|(i, w)| {
            w[..5].eq_ignore_ascii_case(b"ARRAY")
                && (w[5] == b'[' || w[5].is_ascii_whitespace())
                && (i == 0 || !(trimmed.as_bytes()[i - 1].is_ascii_alphanumeric() || trimmed.as_bytes()[i - 1] == b'_'))
        })
    {
        return true;
    }
    // A wholly parenthesised item is the expression inside it. Without this
    // `SELECT (n - 1) AS less` reached the select list's call branch, which
    // read the leading `(` as a call whose name is the empty string and
    // refused the statement with "function '' is not supported yet" — while
    // the identical `n - 1` unparenthesised worked. A parenthesised `SELECT`
    // is a scalar subquery and belongs to the substitution pass instead.
    if trimmed.starts_with('(') {
        if let Some(close) = matching_paren(trimmed, 0) {
            if close == trimmed.len() - 1 {
                let inner = trimmed[1..close].trim();
                return !crate::core::sql_scan::starts_with_keyword(inner, "SELECT");
            }
        }
    }
    // A path into a document is an expression, not a column name. Asked
    // structurally rather than by looking for `->`, so `#>` and `#>>` are
    // covered too and a column whose *name* contains an arrow is not.
    if crate::core::jsonb::parse_path_expression_any(trimmed).is_some()
        || crate::core::jsonb::parse_qualified_path_expression(trimmed).is_some()
        // `(doc) #> '{a}'`, `(doc -> 'a') #>> '{}'`: a path over a group. It
        // reached the select list's call branch, the leading `(` a call
        // named nothing ("function '' is not supported yet").
        || path_over_expression(trimmed).is_some()
    {
        return true;
    }
    let upper = trimmed.to_ascii_uppercase();
    // Any whitespace after the keyword: `CASE` ending its line was read as a
    // column named `CASE WHEN …`.
    if upper.starts_with("CASE") && upper[4..].starts_with(|c: char| c.is_ascii_whitespace()) {
        return true;
    }
    // `CURRENT_TIMESTAMP` is a value written without a call's parentheses, so
    // the `(` test below never saw it and the term was left for the predicate
    // tokenizer to read as a column name.
    if keyword_constant(trimmed).is_some() {
        return true;
    }
    if mentions_at_time_zone(trimmed) {
        return true;
    }
    match trimmed.find('(') {
        Some(open) => {
            let name = trimmed[..open].trim();
            !name.is_empty() && name.chars().all(|c| c.is_alphanumeric() || c == '_')
        }
        None => false,
    }
}

/// Splits on top-level commas, respecting quotes and nesting.
fn split_args(text: &str) -> Vec<String> {
    crate::core::rql::lexer_ct::split_definitions(text)
        .into_iter()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .collect()
}

/// Index of the quote closing the string literal `text` opens with, reading
/// `''` as an escaped quote inside it, or `None` when it never closes.
pub(crate) fn closing_quote(text: &str) -> Option<usize> {
    let bytes = text.as_bytes();
    let mut i = 1usize;
    while i < bytes.len() {
        if bytes[i] == b'\'' {
            if bytes.get(i + 1) == Some(&b'\'') {
                i += 2;
                continue;
            }
            return Some(i);
        }
        i += 1;
    }
    None
}

/// Index of the parenthesis matching the one at `open`, ignoring quoted text.
pub(crate) fn matching_paren(text: &str, open: usize) -> Option<usize> {
    let bytes = text.as_bytes();
    let mut depth = 0usize;
    let mut quote: Option<u8> = None;
    let mut i = open;
    while i < bytes.len() {
        let c = bytes[i];
        match quote {
            Some(q) => {
                if c == q {
                    quote = None;
                }
            }
            None => match c {
                b'\'' | b'"' => quote = Some(c),
                b'(' => depth += 1,
                b')' => {
                    depth -= 1;
                    if depth == 0 {
                        crate::core::cancel::text_read(i - open);
                        return Some(i);
                    }
                }
                _ => {}
            },
        }
        i += 1;
    }
    crate::core::cancel::text_read(bytes.len().saturating_sub(open));
    None
}

/// The SQL type a `::` cast names, for callers outside this module.
///
/// One definition of what a cast's type name means, so the predicate path and
/// the expression evaluator cannot drift apart on it.
pub fn db_type_of_cast(name: &str) -> Option<DbType> {
    // The predicate tokenizer still reads `::date` and `DATE '…'` as a
    // timestamp at midnight, which is what its comparisons are built on; only
    // the expression evaluator has date arithmetic.
    // Nor does it tell the two timestamp types apart: a literal it reads is
    // already zone-free for `timestamp` (`sql_scan::zone_free_timestamp_literals`).
    match cast_target(name)? {
        DbType::DATE | DbType::TIMESTAMP => Some(DbType::DATETIME),
        other => Some(other),
    }
}

/// The SQL type a `::` cast names.
pub(crate) fn cast_target(name: &str) -> Option<DbType> {
    // `timestamp` (without time zone) and `timestamptz` are one storage type
    // and two types: a value cast to the first is read without a zone and
    // shown without one (`yields_timestamp`).
    if let Some(with_zone) = timestamp_cast_zone(name) {
        return Some(if with_zone { DbType::DATETIME } else { DbType::TIMESTAMP });
    }
    // `interval <fields>`, which `cast_typmod` restricts.
    if let Some(Ok(_)) = crate::core::rql::type_modifier::parse_time_precision(name)
        .filter(|_| name.trim().get(..9).is_some_and(|h| h.eq_ignore_ascii_case("interval ")))
    {
        return Some(DbType::INTERVAL);
    }
    // `float` is double precision; `float(p)` is real for p up to 24 and
    // double above, as PostgreSQL reads them (SQLAlchemy writes CAST(x AS
    // FLOAT); Miniflux's ranking `…::float`). It was "not supported".
    let base = name.trim().split('(').next()?.trim();
    if base.eq_ignore_ascii_case("FLOAT") {
        let precision = name.trim().split_once('(').and_then(|(_, r)| r.trim_end().strip_suffix(')')).and_then(|p| p.trim().parse::<u32>().ok());
        return Some(match precision {
            Some(p) if p <= 24 => DbType::F32,
            _ => DbType::F64,
        });
    }
    Some(
        match name
            .trim()
            .split('(')
            .next()?
            .trim()
            .to_ascii_uppercase()
            .as_str()
        {
            "BIGINT" | "INT8" | "INT64" => DbType::I64,
            "INT" | "INTEGER" | "INT4" => DbType::I32,
            "SMALLINT" | "INT2" => DbType::I16,
            // The engine's own one-byte and unsigned integers, by the names
            // a column is declared with (`lexer_ac`). A column could be made
            // `utinyint` (SQL Server's tinyint) and not compared with
            // `CAST(1 AS utinyint)`, which EF Core writes for every byte
            // constant: "cast to 'utinyint' is not supported yet".
            "TINYINT" | "INT1" => DbType::I8,
            "UTINYINT" | "UINT1" => DbType::U8,
            "USMALLINT" | "UINT16" | "UINT2" => DbType::U16,
            "UINT" | "UINT32" | "UINT4" => DbType::U32,
            "UBIGINT" | "UINT64" | "UINT8" => DbType::U64,
            "TEXT" | "VARCHAR" | "CHARACTER VARYING" => DbType::STRING,
            // The name of an open cursor.
            "REFCURSOR" => DbType::STRING,
            // `character(n)`: text, held to its length by the cast's
            // modifier (`Expr::TypmodCast`).
            "CHAR" | "CHARACTER" | "BPCHAR" | "NCHAR" => DbType::STRING,
            "BOOL" | "BOOLEAN" => DbType::BOOL,
            "UUID" => DbType::UUID,
            // A real date, not a timestamp at midnight: `date + 3` is three
            // days, and a timestamp plus 3 was three microseconds — the
            // engine's interval unit — rendered as `00:00:00.000003+00`.
            "DATE" => DbType::DATE,
            "NUMERIC" | "DECIMAL" => DbType::DECIMAL,
            "FLOAT8" | "DOUBLE PRECISION" => DbType::F64,
            // `real` IS float4 — mapping it to F64 made the described type float8,
            // and a client decoding the column as f32 then refused the row.
            "REAL" | "FLOAT4" => DbType::F32,
            "JSON" => DbType::JSONTEXT,
            "JSONB" => DbType::JSONB,
            "BYTEA" => DbType::BYTEA,
            "INET" => DbType::INET,
            "CIDR" => DbType::CIDR,
            "INTERVAL" => DbType::INTERVAL,
            "MACADDR" => DbType::MACADDR,
            "MACADDR8" => DbType::MACADDR8,
            "BIT" | "\"BIT\"" => DbType::BIT,
            "VARBIT" | "BIT VARYING" => DbType::VARBIT,
            "TIME" | "TIME WITHOUT TIME ZONE" => DbType::TIME,
            "TIMETZ" | "TIME WITH TIME ZONE" => DbType::TIMETZ,
            "POINT" => DbType::POINT,
            "LINE" => DbType::LINE,
            "LSEG" => DbType::LSEG,
            "BOX" => DbType::BOX,
            "PATH" => DbType::PATH,
            "VECTOR" => DbType::VECTOR,
            "HALFVEC" => DbType::HALFVEC,
            "SPARSEVEC" => DbType::SPARSEVEC,
            "TSVECTOR" => DbType::TSVECTOR,
            crate::core::rql::records::TYPE_NAME => DbType::RECORD,
            "POLYGON" => DbType::POLYGON,
            "CIRCLE" => DbType::CIRCLE,
            "INT4RANGE" => DbType::INT4RANGE,
            "INT8RANGE" => DbType::INT8RANGE,
            "NUMRANGE" => DbType::NUMRANGE,
            "TSRANGE" => DbType::TSRANGE,
            "TSTZRANGE" => DbType::TSTZRANGE,
            "DATERANGE" => DbType::DATERANGE,
            _ => return None,
        },
    )
}

/// A cast of `inner` to the type `target` names, keeping a `NUMERIC(p, s)`
/// modifier as a [`Expr::NumericCast`].
/// For a timestamp type name, whether it carries a zone: `timestamptz` and
/// `timestamp with time zone` do, `timestamp` and `timestamp without time
/// zone` do not, with or without a `(p)`. `None` for any other name.
fn timestamp_cast_zone(name: &str) -> Option<bool> {
    let mut words = String::with_capacity(name.len());
    let mut depth = 0usize;
    for c in name.chars() {
        match c {
            '(' => depth += 1,
            ')' => depth = depth.saturating_sub(1),
            _ if depth > 0 => {}
            c => words.push(c.to_ascii_uppercase()),
        }
    }
    match words.split_whitespace().collect::<Vec<_>>().join(" ").as_str() {
        "TIMESTAMPTZ" | "TIMESTAMP WITH TIME ZONE" => Some(true),
        "TIMESTAMP" | "TIMESTAMP WITHOUT TIME ZONE" => Some(false),
        _ => None,
    }
}

/// Why nothing casts to `target`: PostgreSQL's 42704 where there is no such
/// type, else that the cast is not here yet.
fn no_such_cast(target: &str) -> String {
    no_such_type(target).unwrap_or_else(|| format!("cast to '{}' is not supported yet", target.trim()))
}

/// PostgreSQL's 42704 where `target` is no type of PostgreSQL's nor of this
/// engine's: a dropped enum or domain, a misspelling. A client's own types
/// are not looked for.
pub(crate) fn no_such_type(target: &str) -> Option<String> {
    let target = target.trim();
    let name = target.split('(').next().unwrap_or(target).trim_end();
    let bare = match name.split_once('.') {
        Some((schema, bare)) if schema.eq_ignore_ascii_case("public") => bare,
        _ => name,
    };
    let quoted = bare.strip_prefix('"').and_then(|b| b.strip_suffix('"')).filter(|b| !b.is_empty() && !b.contains('"'));
    let folded = quoted.map_or_else(|| bare.to_ascii_lowercase(), str::to_string);
    let one_name = quoted.is_some()
        || bare.bytes().next().is_some_and(|b| !b.is_ascii_digit()) && bare.bytes().all(crate::core::sql_scan::is_identifier_byte);
    // (`regconfig`, `anyelement`, `pg_snapshot`: PostgreSQL's, not in the
    // engine's list.)
    let known = ["any", "pg_", "reg"].iter().any(|head| folded.starts_with(head))
        || matches!(folded.as_str(), "event_trigger" | "internal" | "language_handler" | "txid_snapshot")
        || crate::core::rql::catalog_model::type_oid_by_name(&folded) != 0
        || crate::core::rql::lexer_alter::parse_column_type(&[bare]).is_ok();
    if !one_name || known {
        return None;
    }
    let schema = if bare.len() < name.len() { "public." } else { "" };
    Some(format!("type \"{schema}{folded}\" does not exist"))
}

fn is_text_constant(e: &Expr) -> bool {
    matches!(e, Expr::Literal { db_type: DbType::STRING, .. })
}

/// The constant `e` as an array of elements of the type `of`, text for none;
/// anything else as it is.
pub(super) fn array_constant(e: Expr, of: Option<u8>) -> Result<Expr, String> {
    if !is_text_constant(&e) {
        return Ok(e);
    }
    let tag = Expr::Literal { bytes: of.into_iter().collect(), db_type: DbType::STRING };
    Ok(Expr::Call(TextFunc::Pg(crate::core::rql::pg_functions::PgFunc::ArrayCast), vec![e, tag]))
}

/// `lhs || rhs`. A constant that reads as an array beside one of numbers or
/// dates is an array of those: `a || '{x}'` over an `int[]` is refused.
fn joined(lhs: Expr, rhs: Expr) -> Result<Expr, String> {
    let braced = |e: &Expr| matches!(e, Expr::Literal { bytes, db_type: DbType::STRING } if bytes.trim_ascii_start().starts_with(b"{"));
    let of = match (braced(&lhs), braced(&rhs)) {
        (true, false) if static_type(&rhs) == DbType::ARRAY => typed_array_element(&rhs),
        (false, true) if static_type(&lhs) == DbType::ARRAY => typed_array_element(&lhs),
        _ => None,
    };
    let (lhs, rhs) = if of.is_some() { (array_constant(lhs, of)?, array_constant(rhs, of)?) } else { (lhs, rhs) };
    Ok(Expr::Concat(Box::new(lhs), Box::new(rhs)))
}

fn cast_to(inner: Expr, target: &str) -> Result<Expr, String> {
    // `double` alone names no type in PostgreSQL (`double precision` does).
    if target.trim().eq_ignore_ascii_case("double") {
        return Err("type \"double\" does not exist".to_string());
    }
    // `c::regconfig`: a text-search configuration, which goes by its name
    // here. A literal stays one, for the index whose expression names it.
    if matches!(target.trim().to_ascii_lowercase().as_str(), "regconfig" | "pg_catalog.regconfig") {
        return Ok(match &inner {
            // One that does not exist is refused when it is evaluated, not
            // here: a table's own expressions are read when it is opened.
            Expr::Literal { bytes, db_type: DbType::STRING }
                if crate::core::text_search::Config::named(&String::from_utf8_lossy(bytes)).is_none() =>
            {
                let nothing = Expr::Literal { bytes: Vec::new(), db_type: DbType::STRING };
                Expr::Call(TextFunc::ToTsQuery, vec![inner, nothing])
            }
            Expr::Literal { db_type: DbType::STRING, .. } => inner,
            _ => Expr::Cast(Box::new(inner), DbType::STRING),
        });
    }
    // `'fat & rat'::tsquery`: query syntax with its words as written, no
    // stemming and no stop words: `to_tsquery('simple', …)`, which the
    // matcher and a full-text index read as a query, each word kept as
    // written, its case too, as PostgreSQL's input does.
    if target.trim().eq_ignore_ascii_case("tsquery") {
        return Ok(Expr::Call(
            TextFunc::ToTsQuery,
            vec![Expr::Literal { bytes: crate::core::text_search::TSQUERY_INPUT.as_bytes().to_vec(), db_type: DbType::STRING }, inner],
        ));
    }
    // `x::integer[]`, `CAST(x AS float8[][])`: an array of the element type,
    // each element read as a typed array column holds it.
    if let Some(base) = crate::core::rql::type_modifier::array_base(target.trim()) {
        if base.trim().eq_ignore_ascii_case("double") || cast_target(base).is_none() {
            return Err(format!("type \"{}[]\" does not exist", base.trim().to_ascii_lowercase()));
        }
        // `bit[]` is `bit(1)[]`, as a bare `bit` is `bit(1)`.
        let target = if base.trim().eq_ignore_ascii_case("bit") { "bit(1)[]" } else { target };
        // The tag: the element type's code, then the whole element value
        // when it holds a modifier (`'{1.234}'::numeric(5,2)[]` is {1.23},
        // `'{abcdef}'::varchar(3)[]` is {abc}); empty for text.
        let tag = match crate::core::rql::type_modifier::parse_array_element(target) {
            Some(crate::core::rql::type_modifier::TextTypmod::Element(raw)) => {
                let mut tag = vec![crate::core::rql::type_modifier::element_code(raw)];
                if crate::core::rql::type_modifier::element_modifier(raw).is_some() {
                    tag.extend_from_slice(&raw.to_le_bytes());
                }
                tag
            }
            // A modified type with no array form here (`varchar(n)` past
            // what an element value holds): refused, not cast unheld.
            None if base.contains('(') => {
                return Err(format!("a cast to an array of {} is not supported yet", base.trim().to_ascii_lowercase()))
            }
            _ => Vec::new(),
        };
        return Ok(Expr::Call(
            TextFunc::Pg(crate::core::rql::pg_functions::PgFunc::ArrayCast),
            vec![inner, Expr::Literal { bytes: tag, db_type: DbType::STRING }],
        ));
    }
    // Nothing may follow a type modifier but `[]` or a zone clause. The name
    // is read up to its `(`, so `c::numeric(12,3) > 1` cast to NUMERIC(12,3)
    // and dropped the comparison: the select list sent the number, where it
    // only tries an item as a comparison once it is not an expression.
    if let Some(open) = target.find('(') {
        let close = matching_paren(target, open)
            .ok_or_else(|| no_such_cast(target))?;
        let mut rest = target[close + 1..].trim();
        while let Some(r) = rest.strip_suffix("[]") {
            rest = r.trim_end();
        }
        let words = rest.split_whitespace().map(|w| w.to_ascii_uppercase()).collect::<Vec<_>>().join(" ");
        if !matches!(words.as_str(), "" | "WITH TIME ZONE" | "WITHOUT TIME ZONE") {
            return Err(format!("cast to '{}' is not supported yet", target.trim()));
        }
    }
    let db_type = cast_target(target).ok_or_else(|| no_such_cast(target))?;
    // `5::bit(8)` is 00000101, an integer's low bits; read as the text of a
    // bit string, `1::bit(8)` was `1`. A bare `bit` is one bit here.
    if db_type == DbType::BIT && matches!(static_type(&inner), DbType::I16 | DbType::I32 | DbType::I64) {
        let n = match cast_typmod(target, &db_type)? {
            Some(CastTypmod::Bits(n)) => n,
            _ => 1,
        };
        return Ok(Expr::TypmodCast { value: Box::new(inner), typmod: CastTypmod::IntegerBits(n) });
    }
    let cast = Expr::Cast(Box::new(inner), db_type.clone());
    if let Some(typmod) = cast_typmod(target, &db_type)? {
        return Ok(Expr::TypmodCast { value: Box::new(cast), typmod });
    }
    if db_type == DbType::DECIMAL {
        if let Some(modifier) = crate::core::rql::type_modifier::parse_numeric_cast_modifier(target) {
            let (precision, scale) = modifier?;
            return Ok(Expr::NumericCast {
                value: Box::new(cast),
                precision: u32::from(precision),
                scale: u32::from(scale),
            });
        }
    }
    Ok(cast)
}

/// Whether `text` reads as a value of `target` (`pg_input_is_valid`): the
/// cast a `CAST(text AS target)` makes, made; an unknown type is an error,
/// as PostgreSQL's is.
pub(crate) fn input_is_valid(text: &str, target: &str) -> Result<bool, String> {
    let literal = Expr::Literal { bytes: text.as_bytes().to_vec(), db_type: DbType::STRING };
    let cast = cast_to(literal, target)?;
    Ok(eval(&cast, &Row::default(), &[]).is_ok())
}

/// The microseconds `text` cast to `target` (a timestamp, timestamptz or
/// time) is read as, by the cast a statement makes.
pub(crate) fn cast_text_micros(text: &str, target: &str) -> Option<i64> {
    let literal = Expr::Literal { bytes: text.as_bytes().to_vec(), db_type: DbType::STRING };
    match eval(&cast_to(literal, target).ok()?, &Row::default(), &[]).ok()? {
        Value::Data { bytes, db_type: DbType::TIME } => Some(i64::from_be_bytes(bytes.get(..8)?.try_into().ok()?)),
        Value::Data { bytes, .. } => Some(i64::from_le_bytes(bytes.get(..8)?.try_into().ok()?)),
        Value::Null => None,
    }
}

/// `l op r` as the expression it is, `text` being what was written. `lt` is
/// the type of `l` where the caller knows it, and that of the result after: a
/// chain asks it at every link, and asking the tree goes down all of it.
fn arith_of(l: Expr, lt: &mut Option<DbType>, op: ArithOp, r: Expr, text: &str) -> Result<Expr, String> {
    let (l, r) = (date_operand(l), date_operand(r));
    // Kept for arithmetic and calls alone: what is done to a constant or
    // `CURRENT_DATE` here can change its type.
    let known = lt.take().filter(|_| matches!(l, Expr::Arith(..) | Expr::Call(..)));
    // `doc - 'key'`, `doc - 1`, `doc - '{a,b}'::text[]`.
    if matches!(op, ArithOp::Sub) {
        let document = match &known {
            Some(t) => *t == DbType::JSONB,
            None => static_type(&l) == DbType::JSONB,
        };
        if document {
            let func = crate::core::rql::pg_functions::lookup("JSONB_DELETE", 2).expect("a known function")?;
            *lt = Some(DbType::JSONB);
            return Ok(Expr::Call(TextFunc::Pg(func), vec![l, r]));
        }
    }
    let l = untyped_operand(l, op, &r)?;
    let r = match &known {
        Some(t) if matches!(r, Expr::Literal { db_type: DbType::STRING, .. }) => untyped_as(r, op, &l, t)?,
        _ => untyped_operand(r, op, &l)?,
    };
    if let Some(exact) = exact_literal_arith(&l, op, &r, text) {
        return exact;
    }
    let made = fold_float_literal_into_decimal(Expr::Arith(Box::new(l), op, Box::new(r)));
    if let (Some(t), Expr::Arith(l, _, r)) = (known, &made) {
        *lt = Some(arith_type_of(l, t, op, r, static_type(r)));
    }
    Ok(made)
}

/// The last operators of an expression that are one kind and group left to
/// right: `||`, or `+` and `-`, or `*`, `/` and `%`. [`parse`] splits at the
/// last one and reads what is left of it again, so a chain of them took time
/// by the square of its length; here the text is gone over once, and the
/// tree is the same.
struct Chain {
    /// Each operator's place and its length, in order; `None` is `||`.
    links: Vec<(usize, usize, Option<ArithOp>)>,
}

impl Chain {
    /// Fewer operators than this are split one by one: a short expression,
    /// which nearly every one is, pays for counting them and nothing else.
    const LONG: usize = 16;

    fn of(text: &str) -> Option<Chain> {
        let bytes = text.as_bytes();
        if bytes.len() < 2 * Self::LONG || is_one_literal(text) {
            return None;
        }
        let operator = |b: &&u8| matches!(**b, b'+' | b'-' | b'*' | b'/' | b'%' | b'|');
        if bytes.iter().filter(operator).take(Self::LONG).count() < Self::LONG {
            return None;
        }
        let nesting = Nesting::of(text);
        let path = |i: usize| matches!(bytes[i], b'-' | b'#') && bytes.get(i + 1) == Some(&b'>');
        // Of one precedence with `||`, so that only the `||`s after the last
        // of them are its chain.
        let mut other: Option<usize> = None;
        // A path over an array (`a #> ARRAY[…]`) takes all before it.
        let mut hash_path: Option<usize> = None;
        let mut concats: Vec<usize> = Vec::new();
        let (mut sums, mut products) = (Vec::new(), Vec::new());
        // Whether what stands before a byte, blanks aside, ends an operand.
        let mut operand = false;
        let mut i = 0usize;
        while i < bytes.len() {
            let b = bytes[i];
            let before = operand;
            if !b.is_ascii_whitespace() {
                operand = b.is_ascii_alphanumeric() || matches!(b, b'_' | b')' | b']' | b'"' | b'\'' | b'.');
            }
            if !nesting.top_level(i) {
                i += 1;
                continue;
            }
            match b {
                b'|' if bytes.get(i + 1) == Some(&b'|') => {
                    concats.push(i);
                    i += 2;
                    continue;
                }
                b'-' | b'#' if path(i) => {
                    other = Some(i);
                    if b == b'#' {
                        hash_path = Some(i);
                    }
                }
                b'+' | b'-' if before && !in_exponent(bytes, i) => {
                    sums.push((i, 1, Some(if b == b'+' { ArithOp::Add } else { ArithOp::Sub })));
                }
                b'*' | b'/' | b'%' if before => {
                    let op = match b {
                        b'*' => ArithOp::Mul,
                        b'/' => ArithOp::Div,
                        _ => ArithOp::Rem,
                    };
                    products.push((i, 1, Some(op)));
                }
                _ => {}
            }
            i += 1;
        }
        let looser = [top_level_structural(text), top_level_bitwise(text)].into_iter().flatten().map(|(at, _)| at).max();
        let mut links: Vec<(usize, usize, Option<ArithOp>)> = if concats.is_empty() {
            // A prefix `~` takes the arithmetic after it.
            if looser.is_some() || text.starts_with('~') {
                return None;
            }
            let all = if sums.is_empty() { products } else { sums };
            all.into_iter().filter(|(at, ..)| hash_path.is_none_or(|p| p < *at)).collect()
        } else {
            let after = looser.max(other);
            concats.into_iter().filter(|at| after.is_none_or(|o| o < *at)).map(|at| (at, 2, None)).collect()
        };
        // An operand that is missing is told by the step that finds it so:
        // the chain is what follows it.
        let mut end = text.len();
        let mut missing = 0usize;
        for (k, (at, len, _)) in links.iter().enumerate().rev() {
            if text[at + len..end].trim().is_empty() {
                missing = k + 1;
                break;
            }
            end = *at;
        }
        if missing == 0 && !links.is_empty() && text[..end].trim().is_empty() {
            missing = 1;
        }
        links.drain(..missing);
        (links.len() > 1).then_some(Chain { links })
    }

    fn parse(self, text: &str, schema: &[SchemaField]) -> Result<Expr, String> {
        // Made in a loop, let go of level by level. It is cloned and printed
        // too, by derived code that never asks, in frames of up to 2 KB.
        crate::core::stack_limit::spare(self.links.len().saturating_mul(8))?;
        let mut made = parse(&text[..self.links[0].0], schema)?;
        let mut its_type = Some(static_type(&made));
        for (k, (at, len, op)) in self.links.iter().enumerate() {
            let end = self.links.get(k + 1).map_or(text.len(), |next| next.0);
            let right = parse(&text[at + len..end], schema)?;
            made = match op {
                None => Expr::Concat(Box::new(made), Box::new(right)),
                Some(op) => {
                    let made = arith_of(made, &mut its_type, *op, right, text[..end].trim_end())?;
                    if its_type.is_none() && matches!(made, Expr::Arith(..)) {
                        its_type = Some(static_type(&made));
                    }
                    made
                }
            };
        }
        Ok(made)
    }
}

/// Position of a top-level `::`, if the expression ends in a cast.
fn top_level_cast(text: &str) -> Option<usize> {
    let bytes = text.as_bytes();
    let nesting = Nesting::of(text);
    let mut found = None;
    let mut i = 0usize;
    while i + 1 < bytes.len() {
        if bytes[i] == b':' && bytes[i + 1] == b':' && nesting.top_level(i) {
            found = Some(i);
            i += 1;
        }
        i += 1;
    }
    found
}

/// How deeply each byte of an expression is nested, counting parentheses and
/// `CASE … END` blocks alike, and where its `CASE` keywords are.
///
/// A `CASE` block keeps its arms at parenthesis depth zero, so a scanner that
/// counted only parentheses took an operator inside an arm for one outside the
/// block: `CASE … ELSE 'r' || n END` was split at its `||` into two halves
/// that each failed to parse, and a nested block ended at the first `END`.
/// The `CASE` and `END` words sit at the depth of the block they open and
/// close, so the block as a whole reads as one top-level term.
pub(crate) struct Nesting {
    /// Where each byte stands: [`TOP`], [`NESTED`] or [`QUOTED`] (inside a
    /// quoted literal or identifier). A byte each, since a text may be tens
    /// of megabytes.
    place: Vec<u8>,
    /// Each `CASE`, `WHEN`, `THEN`, `ELSE` and `END` outside quotes, as
    /// `(start, end, depth)`, in order.
    keywords: Vec<(usize, usize, u32)>,
}

const TOP: u8 = 0;
const NESTED: u8 = 1;
const QUOTED: u8 = 2;

impl Nesting {
    pub(crate) fn of(text: &str) -> Nesting {
        // Nothing of one literal is outside its quotes. A value of tens of
        // megabytes is written as one, and the places below are its size again.
        if is_one_literal(text) {
            return Nesting { place: Vec::new(), keywords: Vec::new() };
        }
        crate::core::cancel::text_read(text.len());
        let bytes = text.as_bytes();
        let mut place = vec![QUOTED; bytes.len()];
        let at_level = |level: u32| if level == 0 { TOP } else { NESTED };
        let mut keywords = Vec::new();
        let mut level = 0u32;
        let mut quote: Option<u8> = None;
        let is_word = |b: u8| b.is_ascii_alphanumeric() || b == b'_' || b == b'$' || b == b'.';
        let mut i = 0usize;
        while i < bytes.len() {
            let c = bytes[i];
            if let Some(q) = quote {
                if c == q {
                    quote = None;
                }
                i += 1;
                continue;
            }
            match c {
                b'\'' | b'"' => quote = Some(c),
                // Brackets nest as parentheses do: the `+` of `a[i + 1]` is
                // the subscript's.
                b'(' | b'[' => {
                    place[i] = at_level(level);
                    level += 1;
                }
                b')' | b']' => {
                    level = level.saturating_sub(1);
                    place[i] = at_level(level);
                }
                _ if is_word(c) && (i == 0 || !is_word(bytes[i - 1])) => {
                    let mut end = i;
                    while end < bytes.len() && is_word(bytes[end]) {
                        end += 1;
                    }
                    let word = &text[i..end];
                    let at = if word.eq_ignore_ascii_case("END") && level > 0 {
                        level -= 1;
                        Some(level)
                    } else if word.eq_ignore_ascii_case("CASE") {
                        level += 1;
                        Some(level - 1)
                    } else if ["WHEN", "THEN", "ELSE"].iter().any(|k| word.eq_ignore_ascii_case(k)) {
                        Some(level)
                    } else {
                        None
                    };
                    let word_depth = at.unwrap_or(level);
                    if at.is_some() {
                        keywords.push((i, end, word_depth));
                    }
                    place[i..end].fill(at_level(word_depth));
                    i = end;
                    continue;
                }
                _ => place[i] = at_level(level),
            }
            i += 1;
        }
        Nesting { place, keywords }
    }

    /// Whether the byte at `at` is outside every quote, parenthesis and
    /// `CASE` block.
    pub(crate) fn top_level(&self, at: usize) -> bool {
        self.place.get(at) == Some(&TOP)
    }

    /// Whether the byte at `at` is outside every quote, at any depth.
    fn unquoted(&self, at: usize) -> bool {
        self.place.get(at).is_some_and(|p| *p != QUOTED)
    }
}

/// The offset just past the `END` that closes a `CASE` opening `text`, or
/// `None` when `text` does not begin with one or it never closes.
pub(crate) fn case_block_end(text: &str) -> Option<usize> {
    let nesting = Nesting::of(text);
    let (start, _, depth) = *nesting.keywords.first()?;
    if start != 0 || depth != 0 || !text.as_bytes().get(..4).is_some_and(|w| w.eq_ignore_ascii_case(b"CASE")) {
        return None;
    }
    nesting
        .keywords
        .iter()
        .skip(1)
        .find(|(s, e, d)| *d == 0 && text[*s..*e].eq_ignore_ascii_case("END"))
        .map(|(_, e, _)| *e)
}

/// `text` with each `CASE … END` that is part of a longer condition in
/// parentheses, `(CASE … END) = 0`; `None` when there is none. A reader of a
/// condition looks for its operator by words, and took an `IS`, a `BETWEEN`
/// or a `LIKE` inside the block for the condition's own.
pub(crate) fn case_blocks_in_parentheses(text: &str) -> Option<String> {
    if !crate::core::sql_scan::contains_ignore_ascii_case(text, b"case") {
        return None;
    }
    let nesting = Nesting::of(text);
    let mut out = String::new();
    let mut copied = 0;
    let mut open = None;
    for &(start, end, depth) in &nesting.keywords {
        let word = &text[start..end];
        if depth > 0 || !nesting.top_level(start) {
            continue;
        }
        if word.eq_ignore_ascii_case("CASE") {
            open = Some(start);
        } else if word.eq_ignore_ascii_case("END")
            && let Some(from) = open.take()
            && !(text[..from].trim().is_empty() && text[end..].trim().is_empty())
        {
            out.push_str(&text[copied..from]);
            out.push('(');
            out.push_str(&text[from..end]);
            out.push(')');
            copied = end;
        }
    }
    if copied == 0 {
        return None;
    }
    out.push_str(&text[copied..]);
    Some(out)
}

/// Every function [`parse`] evaluates from arguments: the names its call
/// dispatch matches on. A `WHERE` hands an operand calling one of them to this
/// evaluator (`predicate_rewrite::lift_evaluated_operands`), as it does a
/// `CASE`; the predicate tokenizer has no functions of its own, and refused
/// `COALESCE(s, 'z') = 'z'` as an unknown column. Kept beside the dispatch, and
/// held to it by `every_listed_function_is_evaluated`.
pub const FUNCTIONS: &[&str] = &[
    "COALESCE", "NULLIF", "LEAST", "GREATEST", "QUOTE_IDENT", "LOWER", "UPPER", "LENGTH", "CHAR_LENGTH",
    "CHARACTER_LENGTH", "OCTET_LENGTH", "DATE_TRUNC", "REPLACE", "ARRAY_LENGTH", "ARRAY_NDIMS",
    "UUID_EXTRACT_TIMESTAMP", "UUID_EXTRACT_VERSION", "ABS", "ROUND", "TRUNC", "__RDB_ROUND_KEPT", "__RDB_TRUNC_KEPT", "__RDB_BUCKET", "DATE_PART", "MOD", "BTRIM", "LTRIM", "RTRIM", "RPAD", "LPAD", "JSONB_TYPEOF",
    "REGEXP_LIKE", "__RDB_REGEXP", "SIMILAR_TO_ESCAPE", "__CHECK_REGEXP_LIKE", "__CHECK_REGEXP_UNCERTAIN",
    "TO_TSVECTOR", "TO_TSQUERY", "PLAINTO_TSQUERY", "PHRASETO_TSQUERY", "WEBSEARCH_TO_TSQUERY", "TS_MATCH_VQ",
    "TS_MATCH_TQ", "TS_MATCH_TT", "TS_RANK",
    "JSONB_EXTRACT_PATH", "JSONB_EXTRACT_PATH_TEXT", "JSON_EXTRACT_PATH", "JSON_EXTRACT_PATH_TEXT",
];

/// Whether `name` (any case) is a function this evaluator calls: one of
/// [`FUNCTIONS`] or of `pg_functions::NAMES`.
pub fn is_function(name: &str) -> bool {
    FUNCTIONS.iter().any(|f| f.eq_ignore_ascii_case(name))
        || crate::core::rql::pg_functions::NAMES.iter().any(|f| f.eq_ignore_ascii_case(name))
        || crate::core::rql::pg_functions::more::is_name(name)
}

/// PostgreSQL's refusal of a path operator on a column that holds no
/// document: `text -> unknown` does not exist. Read here, the text's bytes
/// were searched as an encoded document, found nothing, and every row
/// answered NULL, so `WHERE s->>'a' IS NULL` matched rows it should have
/// refused.
///
/// Only the types that certainly hold no document are refused. A column a
/// document is stored in under another physical type (`UUID` for a rebuilt
/// one, `JSON`, a scratch relation's sampled type) is still read.
pub(crate) fn path_operator_refusal(column: &SchemaField, text: &str) -> Option<String> {
    use crate::core::rql::type_modifier::TextTypmod;
    if column.json_text {
        return None;
    }
    let name = match column.db_type {
        DbType::STRING if matches!(column.text_typmod(), Some(TextTypmod::Varchar(_))) => "character varying",
        DbType::STRING | DbType::CHAR => "text",
        DbType::BPCHAR(_) => "character",
        DbType::I16 => "smallint",
        DbType::I32 => "integer",
        DbType::I64 => "bigint",
        DbType::F32 => "real",
        DbType::F64 => "double precision",
        DbType::DECIMAL => "numeric",
        DbType::BOOL => "boolean",
        DbType::DATE => "date",
        DbType::DATETIME => "timestamp with time zone",
        DbType::TIMESTAMP => "timestamp without time zone",
        _ => return None,
    };
    // The first operator, past the column (which a quoted name may spell
    // with any character).
    let after_column = match text.trim_start().strip_prefix('"') {
        Some(quoted) => quoted.find('"').map_or("", |end| &quoted[end + 1..]),
        None => text,
    };
    let at = after_column.find(['-', '#'])?;
    let rest = &after_column[at..];
    let operator = ["#>>", "#>", "->>", "->"].into_iter().find(|op| rest.starts_with(op))?;
    // The right side as PostgreSQL types it: a number is an integer, a
    // quoted constant not yet anything.
    let operand = match rest[operator.len()..].trim_start().bytes().next() {
        Some(b) if b.is_ascii_digit() || b == b'-' => "integer",
        _ => "unknown",
    };
    Some(format!("operator does not exist: {name} {operator} {operand}"))
}

/// `text` as an operand and the path steps after it, when it is a path over
/// something other than a column: the operand a parenthesised group, a cast
/// (`x::jsonb`) or a function call, and everything after it path steps.
/// With the path, its first operator as written, for a refusal to name.
fn path_over_expression(text: &str) -> Option<(&str, (crate::core::jsonb::PathExpr, &'static str))> {
    let bytes = text.as_bytes();
    let (mut depth, mut quote, mut i) = (0usize, None::<u8>, 0usize);
    let at = loop {
        let c = *bytes.get(i)?;
        match quote {
            Some(q) if c == q => quote = None,
            Some(_) => {}
            None => match c {
                b'\'' | b'"' => quote = Some(c),
                b'(' => depth += 1,
                b')' => depth = depth.checked_sub(1)?,
                b'-' | b'#' if depth == 0 && bytes.get(i + 1) == Some(&b'>') => break i,
                _ => {}
            },
        }
        i += 1;
    };
    let base = text[..at].trim_end();
    // `doc['k'] ->> 0`: what is subscripted may be a bare column.
    let subscripted = subscripts_cut(base);
    if base.is_empty() || !(is_path_operand(base) || subscripted.is_some_and(|b| is_lone_column(b) || is_path_operand(b))) {
        return None;
    }
    let operator = ["#>>", "#>", "->>", "->"].into_iter().find(|op| text[at..].starts_with(op))?;
    // The steps read by the one path parser, over a stand-in column.
    let path = crate::core::jsonb::parse_path_expression_any(&format!("x{}", &text[at..]))?;
    Some((base, (path, operator)))
}

/// `text` without the `[…]` groups it ends in; `None` when there is none.
fn subscripts_cut(text: &str) -> Option<&str> {
    let mut rest = text;
    while rest.ends_with(']') {
        let open = (1..rest.len())
            .find(|&i| rest.as_bytes()[i] == b'[' && crate::core::sql_scan::matching_close(rest, i) == Some(rest.len() - 1))?;
        rest = rest[..open].trim_end();
    }
    (rest.len() < text.len()).then_some(rest)
}

/// Whether `text` is a column's name, `doc`, `t.doc`, `"Doc"`.
fn is_lone_column(text: &str) -> bool {
    text.starts_with(|c: char| c.is_alphabetic() || c == '_' || c == '"')
        && text.chars().all(|c| c.is_alphanumeric() || matches!(c, '_' | '.' | '"'))
}

/// Whether `text` is an operand a path may follow without parentheses being
/// needed around it: a parenthesised group, a function call, or either of
/// those, a column or a string constant cast with `::`. A bare column is
/// not one (a column's own path is read before this), and nor is anything
/// with an operator at its top level.
fn is_path_operand(text: &str) -> bool {
    let text = text.trim();
    let atom = |a: &str| {
        let a = a.trim();
        if a.starts_with('(') {
            return matching_paren(a, 0) == Some(a.len() - 1);
        }
        if a.starts_with('\'') {
            return a.len() >= 2 && a.ends_with('\'') && !a[1..a.len() - 1].replace("''", "").contains('\'');
        }
        let name_end = a.find('(').unwrap_or(a.len());
        let name = &a[..name_end];
        let named = !name.is_empty()
            && name.chars().all(|c| c.is_alphanumeric() || c == '_' || c == '.' || c == '"');
        named && (name_end == a.len() || matching_paren(a, name_end) == Some(a.len() - 1))
    };
    match find_top_level_cast(text) {
        Some(at) => {
            let target = &text[at + 2..];
            atom(&text[..at])
                && !target.trim().is_empty()
                && target.chars().all(|c| c.is_alphanumeric() || matches!(c, '_' | ' ' | '(' | ')' | ',' | '[' | ']'))
        }
        // A call or a group, not a bare name or constant.
        None => (text.starts_with('(') || text.contains('(')) && atom(text),
    }
}

/// The byte offset of the first `::` outside quotes and parentheses.
fn find_top_level_cast(text: &str) -> Option<usize> {
    let bytes = text.as_bytes();
    let (mut depth, mut quote) = (0usize, None::<u8>);
    for i in 0..bytes.len() {
        let c = bytes[i];
        match quote {
            Some(q) if c == q => quote = None,
            Some(_) => {}
            None => match c {
                b'\'' | b'"' => quote = Some(c),
                b'(' => depth += 1,
                b')' => depth = depth.saturating_sub(1),
                b':' if depth == 0 && bytes.get(i + 1) == Some(&b':') => return Some(i),
                _ => {}
            },
        }
    }
    None
}

/// PostgreSQL's name for the type of `expr`, as an operator refusal names it.
fn pg_operand_type_name(expr: &Expr) -> String {
    match static_type(expr) {
        _ if yields_json_text(expr) => "json".to_string(),
        DbType::STRING => "text".to_string(),
        DbType::DATETIME if yields_timestamp(expr) => "timestamp without time zone".to_string(),
        other => crate::core::value_codec::pg_input_type_name(&other).to_string(),
    }
}

/// `base[i]` or `base[lo:hi]` when `text` ends in a subscript, parsed;
/// `None` when it does not (`int[]` in a cast is no subscript).
fn parse_subscript(text: &str, schema: &[SchemaField]) -> Result<Option<Expr>, String> {
    use crate::core::rql::pg_functions::PgFunc;
    // Every trailing `[…]` group, right to left: `a[1][2]` is one access with
    // two indexes, as a two-dimensional array is read.
    let mut base_text = text;
    let mut groups: Vec<&str> = Vec::new();
    loop {
        if !base_text.ends_with(']') || array_constructor_body(base_text).is_some() {
            break;
        }
        let bytes = base_text.as_bytes();
        let nesting = Nesting::of(base_text);
        let Some(open) = (1..bytes.len()).find(|&i| {
            bytes[i] == b'['
                && crate::core::sql_scan::matching_close(base_text, i) == Some(base_text.len() - 1)
                && nesting.top_level(i)
        }) else {
            break;
        };
        let inside = base_text[open + 1..base_text.len() - 1].trim();
        let before = base_text[..open].trim_end();
        if inside.is_empty() || before.is_empty() || before.ends_with("::") || (before.contains("::") && !before.ends_with(')') && !before.ends_with(']')) {
            break;
        }
        groups.push(inside);
        base_text = before;
    }
    if groups.is_empty() {
        return Ok(None);
    }
    groups.reverse();
    // `ARRAY[1,2][1]` is a syntax error in PostgreSQL: the constructor is
    // subscripted only in parentheses.
    if array_constructor_body(base_text).is_some() {
        return Err("syntax error at or near \"[\"".to_string());
    }
    let base = parse(base_text, schema)?;
    // `doc['k'][0]`: the document at that path, as `doc #> '{k,0}'`.
    if static_type(&base) == DbType::JSONB && !yields_json_text(&base) {
        let mut keys = Vec::with_capacity(groups.len());
        for g in groups {
            let nesting = Nesting::of(g);
            let gb = g.as_bytes();
            if (0..gb.len()).any(|i| gb[i] == b':' && nesting.top_level(i) && gb.get(i + 1) != Some(&b':') && (i == 0 || gb[i - 1] != b':')) {
                return Err("jsonb subscript does not support slices".to_string());
            }
            keys.push(parse(g, schema)?);
        }
        return Ok(Some(Expr::DynamicPath { base: Box::new(base), keys, as_text: false }));
    }
    // `ARRAYOF(code)`: an array whose element type is known, as a catalogue
    // column (`pg_index.indoption`) or a described derived table's column
    // has it. Refused, `SELECT a.v[1] FROM (SELECT t.k AS v …) a` was
    // described as no columns (pgjdbc's getIndexInfo).
    if !matches!(static_type(&base), DbType::ARRAY | DbType::ARRAYOF(_)) {
        return Err(format!("cannot subscript type {} because it does not support subscripting", pg_operand_type_name(&base)));
    }
    // One `:` at the top (not `::`): a slice.
    let colon_of = |inside: &str| {
        let ib = inside.as_bytes();
        let nesting = Nesting::of(inside);
        (0..ib.len()).find(|&i| {
            ib[i] == b':' && nesting.top_level(i) && ib.get(i + 1) != Some(&b':') && (i == 0 || ib[i - 1] != b':')
        })
    };
    if groups.iter().any(|g| colon_of(g).is_some()) {
        // A NULL bound is a NULL slice; an omitted one is open.
        let open = || Expr::Literal { bytes: crate::core::rql::pg_functions::OPEN_BOUND.to_vec(), db_type: DbType::STRING };
        let bound = |t: &str| -> Result<Expr, String> { if t.trim().is_empty() { Ok(open()) } else { parse(t.trim(), schema) } };
        let mut args = vec![base];
        for inside in groups {
            match colon_of(inside) {
                Some(at) => {
                    args.push(bound(&inside[..at])?);
                    args.push(bound(&inside[at + 1..])?);
                }
                // Beside a slice, `[n]` is `[1:n]`.
                None => {
                    args.push(Expr::Literal { bytes: 1i32.to_le_bytes().to_vec(), db_type: DbType::I32 });
                    args.push(parse(inside, schema)?);
                }
            }
        }
        return Ok(Some(Expr::Call(TextFunc::Pg(PgFunc::ArraySlice), args)));
    }
    let tag = match subscript_element(&base) {
        Some(t) => vec![t.to_byte()],
        None => Vec::new(),
    };
    // An element of a `timestamp[]` is a `timestamp` as any other expression
    // of one is (`yields_timestamp`): `tss[1] + interval '1 day'`.
    let stamp = tag.first() == Some(&DbType::TIMESTAMP.to_byte());
    let mut args = vec![base, Expr::Literal { bytes: tag, db_type: DbType::STRING }];
    for g in groups {
        args.push(parse(g, schema)?);
    }
    let element = Expr::Call(TextFunc::Pg(PgFunc::ArraySubscript), args);
    Ok(Some(if stamp { Expr::Cast(Box::new(element), DbType::TIMESTAMP) } else { element }))
}

/// The type an element of the array `base` evaluates to is read back as:
/// a typed array column's element type, `ARRAY[…]`'s elements' shared
/// one, or that of a call that keeps one; `None` (text) for anything else, whose elements are text.
fn subscript_element(base: &Expr) -> Option<DbType> {
    use crate::core::rql::type_modifier::TextTypmod;
    match base {
        Expr::Column(f) if matches!(f.db_type, DbType::ARRAYOF(_)) => match f.db_type {
            DbType::ARRAYOF(code) => crate::core::value_codec::element_read_type(&DbType::from_byte(code)),
            _ => None,
        },
        Expr::Column(f) => match f.text_typmod() {
            Some(TextTypmod::Element(code)) => crate::core::rql::type_modifier::described_element(code)
                .map(DbType::from_byte)
                .and_then(|t| crate::core::value_codec::element_read_type(&t)),
            _ => None,
        },
        Expr::Call(TextFunc::Pg(crate::core::rql::pg_functions::PgFunc::ArrayCtor), elements) => {
            let int = |t: &DbType| is_integer_type(t);
            let mut types = elements
                .iter()
                .filter(|e| !matches!(e, Expr::Null))
                .map(static_type)
                .map(|t| if int(&t) { DbType::I64 } else { t });
            let first = types.next()?;
            // `ARRAY[p]` of a `timestamp` holds wall clocks in another zone.
            if first == DbType::DATETIME
                && !crate::core::session_zone::current().is_utc()
                && elements.iter().all(|e| matches!(e, Expr::Null) || crate::core::rql::zoned::is_wall(e))
            {
                return Some(DbType::TIMESTAMP);
            }
            if !types.all(|t| t == first) {
                return None;
            }
            // (The widest of the integers.)
            let widest = if first == DbType::I64 { constructed_element(elements.iter()).map(DbType::from_byte) } else { None };
            crate::core::value_codec::element_read_type(&widest.unwrap_or(first))
        }
        // A cast, arrays joined (`a || b`, as the arrays of a table's partitions
        // are), a choice: described by that type, and so read as it.
        _ => typed_array_element(base)
            .map(DbType::from_byte)
            .and_then(|t| crate::core::value_codec::element_read_type(&t)),
    }
}

/// The element type code of an array expression that keeps one: a typed
/// array column, a slice of one (`a[2:3]`), a call or a choice over them.
/// `None` for any other, a `text[]` among them.
pub(crate) fn typed_array_element(expr: &Expr) -> Option<u8> {
    crate::core::stack_limit::must();
    use crate::core::rql::type_modifier::TextTypmod;
    match expr {
        Expr::Column(f) if f.db_type == DbType::ARRAY => match f.text_typmod() {
            Some(TextTypmod::Element(code)) => crate::core::rql::type_modifier::described_element(code),
            _ => None,
        },
        Expr::Column(SchemaField { db_type: DbType::ARRAYOF(code), .. }) => {
            crate::core::rql::type_modifier::described_element(u32::from(*code))
        }
        Expr::Call(TextFunc::Pg(crate::core::rql::pg_functions::PgFunc::ArraySlice), args) => {
            args.first().and_then(typed_array_element)
        }
        Expr::Call(TextFunc::Pg(crate::core::rql::pg_functions::PgFunc::ArrayCast), args) => match args.get(1) {
            Some(Expr::Literal { bytes, .. }) if !bytes.is_empty() => {
                crate::core::rql::type_modifier::described_element(u32::from(bytes[0]))
            }
            _ => None,
        },
        Expr::Call(TextFunc::Pg(func), args) => {
            use crate::core::rql::pg_functions::PgFunc;
            match func {
                PgFunc::ArrayCtor => constructed_element(args.iter()),
                PgFunc::ArrayRemove | PgFunc::ArrayReplace | PgFunc::TrimArray => args.first().and_then(typed_array_element),
                PgFunc::ArrayAppend | PgFunc::ArrayPrepend | PgFunc::ArrayCat => joined_element(args.iter()),
                PgFunc::ArrayFill => constructed_element(args.iter().take(1)),
                func if crate::core::rql::pg_functions::yields_integers(*func) => Some(DbType::I32.to_byte()),
                PgFunc::More(index) if crate::core::rql::pg_functions::more::name(*index) == "__RDB_CI_SPELL_ARRAY" => {
                    args.first().and_then(typed_array_element)
                }
                _ => None,
            }
        }
        Expr::Concat(lhs, rhs) if static_type(expr) == DbType::ARRAY => joined_element([&**lhs, &**rhs].into_iter()),
        Expr::Coalesce(args) | Expr::Least(args) | Expr::Greatest(args) => shared_array_element(args.iter()),
        Expr::NullIf(lhs, _) => typed_array_element(lhs),
        Expr::Case { whens, otherwise } => {
            shared_array_element(whens.iter().map(|(_, e)| e).chain(otherwise.iter().map(|b| b.as_ref())))
        }
        _ => None,
    }
}

/// The element type the arrays of `branches` have in common, a constant or a
/// NULL taking the others' (`coalesce(a, '{}')`). `None` when they differ.
fn shared_array_element<'a>(branches: impl Iterator<Item = &'a Expr>) -> Option<u8> {
    let mut common = None;
    for branch in branches.filter(|b| !matches!(b, Expr::Null | Expr::Literal { .. }) && !is_no_elements(b)) {
        let element = typed_array_element(branch)?;
        if common.is_some_and(|c| c != element) {
            return None;
        }
        common = Some(element);
    }
    common
}

/// The type of an array expression with its elements', when both are certain:
/// a column with no element type recorded holds text, as `ARRAY['a']` and a
/// cast to `text[]` do. `None` for another call's, which may be described as
/// a `text[]` for want of better, and for what is no array.
fn certain_array(expr: &Expr) -> Option<DbType> {
    use crate::core::rql::pg_functions::PgFunc;
    if !matches!(static_type(expr), DbType::ARRAY | DbType::ARRAYOF(_)) || is_no_elements(expr) {
        return None;
    }
    if let Some(code) = typed_array_element(expr) {
        return Some(DbType::ARRAYOF(code));
    }
    let of_text = match expr {
        Expr::Column(_) | Expr::Cast(_, DbType::ARRAY) => true,
        Expr::Call(TextFunc::Pg(PgFunc::ArrayCast), args) => {
            matches!(args.get(1), None | Some(Expr::Literal { .. }))
        }
        Expr::Call(TextFunc::Pg(PgFunc::ArrayCtor), args) => {
            !args.is_empty() && args.iter().all(|a| !matches!(a, Expr::Null) && static_type(a) == DbType::STRING && !yields_json_text(a))
        }
        _ => false,
    };
    of_text.then(|| DbType::ARRAYOF(DbType::STRING.to_byte()))
}

/// Whether `expr` is `'{}'::text[]`, what `ARRAY(SELECT …)` gives for no rows
/// (`sql_scan::array_subqueries`): an array of whatever is beside it.
fn is_no_elements(expr: &Expr) -> bool {
    use crate::core::rql::pg_functions::PgFunc;
    match expr {
        Expr::Call(TextFunc::Pg(PgFunc::ArrayCast), args) => {
            matches!(args.first(), Some(Expr::Literal { bytes, .. }) if &bytes[..] == b"{}") && typed_array_element(expr).is_none()
        }
        _ => false,
    }
}

/// The element type of two arrays, or an array and an element, joined:
/// `a || 5`, `array_append(a, 5)`. A constant's text takes the other's.
fn joined_element<'a>(sides: impl Iterator<Item = &'a Expr>) -> Option<u8> {
    let mut typed = sides.filter(|s| !matches!(s, Expr::Null | Expr::Literal { db_type: DbType::STRING, .. }));
    let (first, second) = (typed.next()?, typed.next());
    let Some(second) = second else { return typed_array_element(first) };
    // Of one type: any an array column has, not only those told below.
    let element = |e: &Expr| match static_type(e) {
        DbType::ARRAY | DbType::ARRAYOF(_) => typed_array_element(e),
        DbType::DATETIME if yields_timestamp(e) => Some(DbType::TIMESTAMP.to_byte()),
        ty => Some(ty.to_byte()),
    };
    match (element(first)?, element(second)?) {
        (a, b) if a == b => Some(a),
        _ => constructed_element([first, second].into_iter()),
    }
}

/// The element type of `ARRAY[args…]`: the type the elements share, the
/// widest of a mix of numbers (a float over any integer or numeric), and an
/// inner array's own. `None` for text, which `text[]` already is, and for a mix
/// this cannot name: described as `text[]`, as every one was.
fn constructed_element<'a>(args: impl Iterator<Item = &'a Expr>) -> Option<u8> {
    let mut common: Option<DbType> = None;
    for arg in args.filter(|a| !matches!(a, Expr::Null)) {
        let ty = match static_type(arg) {
            DbType::ARRAY | DbType::ARRAYOF(_) => DbType::from_byte(typed_array_element(arg)?),
            ty @ (DbType::I16
            | DbType::I32
            | DbType::I64
            | DbType::F32
            | DbType::F64
            | DbType::DECIMAL
            | DbType::BOOL
            | DbType::UUID
            | DbType::JSONB
            | DbType::JSONTEXT
            | DbType::DATE
            | DbType::TIME
            | DbType::TIMETZ
            | DbType::INTERVAL
            | DbType::INET
            | DbType::MACADDR
            | DbType::MACADDR8
            | DbType::RECORD) => ty,
            DbType::DATETIME if yields_timestamp(arg) => DbType::TIMESTAMP,
            _ => return None,
        };
        let rank = |t: &DbType| match t {
            DbType::I16 => 1,
            DbType::I32 => 2,
            DbType::I64 => 3,
            DbType::DECIMAL => 4,
            DbType::F32 => 5,
            DbType::F64 => 6,
            _ => 0,
        };
        common = Some(match common {
            None => ty,
            Some(have) if have == ty => have,
            Some(have) if rank(&have) > 0 && rank(&ty) > 0 => if rank(&have) > rank(&ty) { have } else { ty },
            Some(_) => return None,
        });
    }
    common.map(|t| t.to_byte())
}

/// `ARRAY[args…]`. An untyped constant among typed elements takes their type
/// (`ARRAY[tm, '10:15']` holds 10:15:00), a date beside timestamps is one, and
/// an array of times, addresses, intervals, bit strings, documents or
/// timestamps is held as an array of that type, as a cast to it is.
fn array_constructor(mut args: Vec<Expr>) -> Expr {
    use crate::core::rql::pg_functions::PgFunc;
    let untyped = |e: &Expr| matches!(e, Expr::Literal { db_type: DbType::STRING, .. });
    let plain = |args: Vec<Expr>| Expr::Call(TextFunc::Pg(PgFunc::ArrayCtor), args);
    // A `json` travels as its text: its value does not say what it is.
    let mut typed = args.iter().filter(|a| !matches!(a, Expr::Null)).peekable();
    if typed.peek().is_some() && typed.all(yields_json_text) {
        let tag = Expr::Literal { bytes: vec![DbType::JSONTEXT.to_byte()], db_type: DbType::STRING };
        return Expr::Call(TextFunc::Pg(PgFunc::ArrayCast), vec![plain(args), tag]);
    }
    // `date`, `timestamp`, `timestamptz`: the later takes the earlier in.
    let stamp = |t: &DbType| match t {
        DbType::DATE => 1,
        DbType::TIMESTAMP => 2,
        DbType::DATETIME => 3,
        _ => 0,
    };
    let own_type = |e: &Expr| match static_type(e) {
        _ if matches!(e, Expr::Scalar(crate::core::rql::aggregate::ScalarFunc::CurrentDate)) => DbType::DATE,
        DbType::DATETIME if yields_timestamp(e) => DbType::TIMESTAMP,
        t => t,
    };
    let mut common: Option<DbType> = None;
    let (mut constants, mut mixed) = (false, false);
    for arg in &args {
        if matches!(arg, Expr::Null) {
            continue;
        }
        if untyped(arg) {
            constants = true;
            continue;
        }
        let ty = own_type(arg);
        common = Some(match common {
            None => ty,
            Some(have) if have == ty => have,
            Some(have) if stamp(&have) > 0 && stamp(&ty) > 0 => {
                mixed = true;
                if stamp(&have) > stamp(&ty) { have } else { ty }
            }
            // Numbers of two types, and what this cannot name.
            Some(_) => return plain(args),
        });
    }
    let Some(ty) = common else { return plain(args) };
    let held = match ty {
        DbType::TIME
        | DbType::TIMETZ
        | DbType::INTERVAL
        | DbType::INET
        | DbType::BIT
        | DbType::VARBIT
        | DbType::BYTEA
        | DbType::JSONB
        | DbType::TIMESTAMP
        | DbType::DATETIME => true,
        DbType::I16 | DbType::I32 | DbType::I64 | DbType::F32 | DbType::F64 | DbType::BOOL | DbType::UUID | DbType::DATE => false,
        _ => return plain(args),
    };
    if constants || mixed {
        for arg in args.iter_mut() {
            if untyped(arg) || (mixed && !matches!(arg, Expr::Null) && own_type(arg) != ty) {
                *arg = Expr::Cast(Box::new(std::mem::replace(arg, Expr::Null)), ty.clone());
            }
        }
    }
    if !held {
        return plain(args);
    }
    let tag = Expr::Literal { bytes: vec![ty.to_byte()], db_type: DbType::STRING };
    Expr::Call(TextFunc::Pg(PgFunc::ArrayCast), vec![plain(args), tag])
}

/// The element type an array expression is written with where its value
/// carries none, a NULL or an empty array: [`typed_array_element`]'s, or that
/// of an argument of a `COALESCE` (what an `ARRAY(SELECT …)` is read as).
pub(crate) fn told_array_element(expr: &Expr) -> Option<DbType> {
    match expr {
        Expr::Coalesce(args) => args.iter().find_map(told_array_element),
        other => typed_array_element(other).map(DbType::from_byte),
    }
}

/// What a NULL constant in the place of an expression is described as. A
/// statement that runs marks its cells NULL by the type; one described with
/// its subqueries unread (`rights::left_unread`) sends none, and is told the
/// type the expression has.
pub(crate) fn null_constant_type(expr: &Expr) -> DbType {
    if !crate::core::rights::left_unread() || matches!(expr, Expr::Null) {
        DbType::NULL
    } else if yields_timestamp(expr) {
        DbType::TIMESTAMP
    } else if yields_json_text(expr) {
        DbType::JSONTEXT
    } else if let Some(element) = typed_array_element(expr) {
        DbType::ARRAYOF(element)
    } else {
        static_type(expr)
    }
}

/// The inside of `ARRAY[…]` when `text` is exactly one, else `None`.
pub(crate) fn array_constructor_body(text: &str) -> Option<&str> {
    let t = text.trim();
    // Bytes, not `t[..5]`: a name of multi-byte characters has no character
    // boundary at five (`SELECT "имя" …` panicked here).
    if t.len() < 7 || !t.as_bytes()[..5].eq_ignore_ascii_case(b"ARRAY") {
        return None;
    }
    let open = 5 + (t[5..].len() - t[5..].trim_start().len());
    if t.as_bytes().get(open) != Some(&b'[') {
        return None;
    }
    let close = crate::core::sql_scan::matching_close(t, open)?;
    (close == t.len() - 1).then(|| &t[open + 1..close])
}


/// Whether `text` has a comparison (`=`, `<>`, `!=`, `<`, `>`, `<=`, `>=`)
/// outside parentheses and quotes.
fn top_level_comparison(text: &str) -> bool {
    let bytes = text.as_bytes();
    // A comparison inside a `CASE` block is that block's own: `'A' || CASE
    // WHEN v = 2 THEN … END` is a string, and read as a condition it was
    // refused ("is not a comparison").
    let nesting = text.contains(['=', '<', '>', '!']).then(|| Nesting::of(text));
    let outside_case = |at: usize| nesting.as_ref().is_none_or(|n| n.top_level(at));
    let mut depth = 0usize;
    let mut i = 0;
    while i < bytes.len() {
        match bytes[i] {
            b'\'' | b'"' => {
                i = crate::core::sql_scan::quoted_end(bytes, i, bytes[i]);
                continue;
            }
            b'(' | b'[' => depth += 1,
            b')' | b']' => depth = depth.saturating_sub(1),
            b'=' | b'<' | b'>' if depth == 0 && outside_case(i) => {
                // Not `->`, `->>`, `=>`, `<@`, `@>`, `<<`, `>>`.
                let prev = i.checked_sub(1).map(|p| bytes[p]);
                let next = bytes.get(i + 1).copied();
                let json = matches!((prev, bytes[i]), (Some(b'-'), b'>') | (Some(b'@'), b'>'))
                    || matches!((bytes[i], next), (b'=', Some(b'>')) | (b'<', Some(b'@')) | (b'<', Some(b'<')) | (b'>', Some(b'>')))
                    || matches!((prev, bytes[i]), (Some(b'<'), b'<') | (Some(b'>'), b'>'));
                if !json {
                    return true;
                }
            }
            b'!' if depth == 0 && bytes.get(i + 1) == Some(&b'=') && outside_case(i) => return true,
            _ => {}
        }
        i += 1;
    }
    false
}

/// Parses one expression against `schema`.
/// Whether `text` is a predicate — a value that is true, false or unknown —
/// rather than an expression: it has, outside quotes and parentheses, a
/// comparison operator or one of `LIKE`, `ILIKE`, `SIMILAR`, `BETWEEN`,
/// `IN (`, `IS`, `AND`, `OR`, `NOT`. A `CASE` or a subquery is never one:
/// its own conditions are inside it.
pub(crate) fn is_predicate(text: &str) -> bool {
    let text = text.trim();
    if crate::core::sql_scan::starts_with_keyword(text, "SELECT")
        || crate::core::sql_scan::starts_with_keyword(text, "CASE")
        || crate::core::sql_scan::starts_with_keyword(text, "WITH")
        || crate::core::sql_scan::starts_with_keyword(text, "VALUES")
    {
        return false;
    }
    let bytes = text.as_bytes();
    let operator_byte = |b: u8| matches!(b, b'<' | b'>' | b'=' | b'!' | b'-' | b'@' | b'#' | b'|' | b'&' | b'~' | b'^' | b'*' | b'+' | b'/' | b'%');
    let mut depth = 0usize;
    let mut i = 0;
    while i < bytes.len() {
        let b = bytes[i];
        match b {
            b'\'' | b'"' => {
                i = crate::core::sql_scan::quoted_end(bytes, i, b);
                continue;
            }
            b'(' | b'[' => depth += 1,
            b')' | b']' => depth = depth.saturating_sub(1),
            _ if depth > 0 => {}
            b'=' | b'<' | b'>' | b'!' | b'~' => {
                // One comparison operator, on its own: `=`, `<>`, `!=`, `<`,
                // `>`, `<=`, `>=`, and the regular-expression matches `~`,
                // `~*`, `!~`, `!~*` (what `SIMILAR TO` is lowered to before
                // this reads it) — not `->`, `->>`, `=>`, `<@`, `@>`, `#>`,
                // `<<`, `>>`, `||` or any longer operator.
                let mut end = i;
                while end < bytes.len() && operator_byte(bytes[end]) {
                    end += 1;
                }
                let start_ok = i == 0 || !operator_byte(bytes[i - 1]);
                let op = &text[i..end];
                // After another operator a `~` turns the bits round: `6 & ~4`.
                let prefix = op == "~" && text[..i].trim_end().bytes().next_back().is_some_and(operator_byte);
                if start_ok && !prefix && i > 0 && matches!(op, "=" | "<>" | "!=" | "<" | ">" | "<=" | ">=" | "~" | "~*" | "!~" | "!~*") {
                    return true;
                }
                i = end;
                continue;
            }
            _ if b.is_ascii_alphabetic() && (i == 0 || !(bytes[i - 1].is_ascii_alphanumeric() || bytes[i - 1] == b'_' || bytes[i - 1] == b'.')) => {
                let start = i;
                while i < bytes.len() && (bytes[i].is_ascii_alphanumeric() || bytes[i] == b'_') {
                    i += 1;
                }
                let word = &text[start..i];
                // A `CASE` block's conditions are its own, and its arms sit at
                // depth zero: `(x.id - CASE WHEN x.id < 5 THEN a ELSE g END)`
                // is arithmetic, not a predicate. Read for its `<`, it was
                // rewritten as a boolean CASE around itself and refused
                // ("function '' is not supported yet").
                if word.eq_ignore_ascii_case("CASE")
                    && let Some(end) = case_block_end(&text[start..])
                {
                    i = start + end;
                    continue;
                }
                let rest = text[i..].trim_start();
                // A name followed by `.` is a qualifier. One followed by `(`
                // is no call: these words are reserved, `(a) OR (b)`.
                if !rest.starts_with('.') {
                    if ["LIKE", "ILIKE", "SIMILAR", "BETWEEN", "IS", "AND", "OR", "NOT"].iter().any(|k| word.eq_ignore_ascii_case(k)) {
                        return true;
                    }
                    if word.eq_ignore_ascii_case("IN") && rest.starts_with('(') {
                        return true;
                    }
                }
                continue;
            }
            _ => {}
        }
        i += 1;
    }
    false
}

pub fn parse(text: &str, schema: &[SchemaField]) -> Result<Expr, String> {
    crate::core::stack_limit::check()?;
    let _reading = crate::core::cancel::expression_read(text.len())?;
    crate::core::cancel::part_read(text.len());
    let text = text.trim();
    // Each step over a large text copies it again: one the memory guard
    // ended stops here. What takes this for no expression is stopped before
    // it writes.
    if text.len() >= crate::core::large_memory::LARGE
        && let Some(e) = crate::core::cancel::out_of_memory()
    {
        return Err(e.to_string());
    }
    if text.is_empty() {
        return Err("empty expression".to_string());
    }

    // A wholly parenthesised expression is just the expression: `(a + b)` has
    // to reduce to `a + b` before anything below can recognise it. Only peeled
    // when the opening paren's partner is the very last character, so
    // `(a) + (b)` is left alone.
    if text.starts_with('(') {
        if let Some(close) = matching_paren(text, 0) {
            if close == text.len() - 1 {
                let inner = &text[1..close];
                // A predicate in parentheses is a boolean value:
                // `('abc' LIKE '%b%')::text`, `'x' || (m LIKE '%o%')::text`.
                // Read as an expression it was a column named after itself,
                // or a call named `''`. It is the CASE it means, with
                // SQL's third value kept: TRUE when it holds, FALSE when its
                // NOT holds, and NULL when neither does (`NULL LIKE 'a'`),
                // as PostgreSQL answers.
                if is_predicate(inner) {
                    return parse(&format!("CASE WHEN {inner} THEN TRUE WHEN NOT ({inner}) THEN FALSE END"), schema);
                }
                return parse(inner, schema);
            }
        }
    }

    // `ARRAY[]::integer[]`: an empty array has no type of its own, so it is
    // only one with a cast saying what it is an array of.
    if let Some(rest) = text.strip_prefix("ARRAY[]").or_else(|| text.strip_prefix("array[]"))
        && let Some(target) = rest.trim_start().strip_prefix("::")
        && target.trim_end().ends_with("[]")
        // The type alone: `ARRAY[]::int[] || $1::int[]` ends the same way.
        && target.bytes().all(|b| b.is_ascii_alphanumeric() || !b.is_ascii() || matches!(b, b'_' | b' ' | b'"' | b'.' | b'(' | b',' | b')' | b'[' | b']'))
    {
        return Ok(Expr::Literal {
            bytes: crate::core::value_codec::parse_array_literal("{}").expect("an empty array"),
            db_type: DbType::ARRAY,
        });
    }
    // `ARRAY[e, …]`: the array constructor, when it is the whole expression.
    if let Some(body) = array_constructor_body(text) {
        if body.trim().is_empty() {
            return Err("cannot determine type of empty array".to_string());
        }
        let elements = crate::core::sql_scan::split_top_level(body, b',');
        // `ARRAY[[1,2],[3,4]]`, the bracket form of a nested constructor.
        if elements.iter().any(|e| e.starts_with('[')) {
            return Err("ARRAY[[…]] is not supported yet; write the inner arrays as ARRAY[…]".to_string());
        }
        let args = elements.iter().map(|e| parse(e, schema)).collect::<Result<Vec<_>, _>>()?;
        return Ok(array_constructor(args));
    }

    // Many operators of one kind in a row are split at once: each step below
    // takes off the last one and reads all that is left again.
    if let Some(chain) = Chain::of(text) {
        return chain.parse(text, schema);
    }

    // `&`, `|`, `#`, `<<` and `>>` are PostgreSQL's "other operators", one
    // precedence with `||`, looser than arithmetic and grouped left to
    // right: the rightmost of them all splits first (`1 | 2 || 'x'` is
    // `(1 | 2) || 'x'`, `1 << 2 + 1` is 8). They were not read at all, so
    // `flags & 1` was looked up as a column.
    // The structural operators share that precedence: `@>`, `<@`, `&&`,
    // `?`, `?|`, `?&`, `<<=`, `>>=` (`<<` and `>>` are the shifts' above,
    // containment for two networks). A `WHERE` reads them between a column
    // and a value itself; here they are over what a row computes, which the
    // select list could not read at all.
    if !is_case_block(text)
        && let Some((at, op)) = top_level_structural(text)
        && top_level_bitwise(text).is_none_or(|(b, _)| b < at)
        && top_level_concat(text).is_none_or(|c| c < at)
    {
        let lhs = text[..at].trim();
        let rhs = text[at + op.len()..].trim();
        if rhs.is_empty() {
            return Err(format!("'{op}' has no right operand"));
        }
        let (mut lhs, mut rhs) = (parse(lhs, schema)?, parse(rhs, schema)?);
        if matches!(op, "@>" | "<@" | "&&") {
            crate::core::rql::collated::arrays_on_keys(&mut lhs, &mut rhs, schema)?;
        }
        return Ok(Expr::Call(
            TextFunc::Pg(crate::core::rql::pg_functions::PgFunc::StructOp),
            vec![
                lhs,
                rhs,
                Expr::Literal { bytes: op.as_bytes().to_vec(), db_type: DbType::STRING },
            ],
        ));
    }
    if !is_case_block(text)
        && let Some((at, op)) = top_level_bitwise(text)
        && top_level_concat(text).is_none_or(|c| c < at)
        && top_level_structural(text).is_none_or(|(s, _)| s < at)
    {
        let lhs = text[..at].trim();
        let rhs = text[at + op.len()..].trim();
        if rhs.is_empty() {
            return Err(format!("'{op}' has no right operand"));
        }
        use crate::core::rql::pg_functions::PgFunc;
        if op == "@@" {
            return Ok(text_match(parse(lhs, schema)?, parse(rhs, schema)?));
        }
        let func = match op {
            "&" => PgFunc::BitAnd,
            "|" => PgFunc::BitOr,
            "#" => PgFunc::BitXor,
            "<<" => PgFunc::ShiftLeft,
            _ => PgFunc::ShiftRight,
        };
        let (mut l, mut r) = (parse(lhs, schema)?, parse(rhs, schema)?);
        // An untyped string literal takes the other operand's type, as
        // PostgreSQL resolves `'6' & 3`; a text value does not (`'a' || 1 |
        // 2` has no operator).
        let untyped = |e: &Expr| matches!(e, Expr::Literal { db_type: DbType::STRING, .. });
        let resolve = |literal: &mut Expr, other: &Expr| {
            let target = match static_type(other) {
                t @ (DbType::I16 | DbType::I32 | DbType::I64 | DbType::BIT | DbType::VARBIT) => t,
                // `'[1,2)' << r`, left of a range.
                t if crate::core::rql::pg_functions::is_range(&t) => t,
                // `ip << '10.0.0.0/8'`, contained by a network, and `ip &
                // '255.0.0.0'`.
                DbType::INET | DbType::CIDR => DbType::INET,
                _ => return,
            };
            *literal = Expr::Cast(Box::new(std::mem::replace(literal, Expr::Null)), target);
        };
        if untyped(&l) && !untyped(&r) {
            resolve(&mut l, &r);
        } else if untyped(&r) && !untyped(&l) {
            resolve(&mut r, &l);
        }
        return Ok(Expr::Call(TextFunc::Pg(func), vec![l, r]));
    }

    // `||` and the path operators are one precedence in PostgreSQL, grouped
    // left to right, so the last of them at the top is the root. A path
    // after the last `||` takes everything before it as its base:
    // `'-1' || doc->>'t'` is `('-1' || doc)->>'t'`, and `s || doc->>'t'` is
    // a path over text, refused as PostgreSQL refuses it. With no path after
    // it, the `||` is the root. Read with the path first, both returned the
    // concatenation PostgreSQL never gives.
    if let Some(concat_at) = top_level_concat(text) {
        let nesting = Nesting::of(text);
        let bytes = text.as_bytes();
        let path_at = (concat_at + 2..bytes.len().saturating_sub(1))
            .find(|&i| matches!(bytes[i], b'-' | b'#') && bytes[i + 1] == b'>' && nesting.top_level(i));
        match path_at {
            Some(at) => {
                if let (Some(path), Some(operator)) = (
                    crate::core::jsonb::parse_path_expression_any(&format!("x{}", &text[at..])),
                    ["#>>", "#>", "->>", "->"].into_iter().find(|op| text[at..].starts_with(op)),
                ) {
                    let base = parse(text[..at].trim_end(), schema)?;
                    if !yields_json_text(&base) && static_type(&base) != DbType::JSONB {
                        return Err(format!(
                            "operator does not exist: {} {} unknown",
                            pg_operand_type_name(&base),
                            operator
                        ));
                    }
                    return Ok(Expr::PathOf { base: Box::new(base), steps: path.steps, as_text: path.as_text });
                }
            }
            None => {
                let lhs = text[..concat_at].trim();
                let rhs = text[concat_at + 2..].trim();
                if !lhs.is_empty() && !rhs.is_empty() {
                    return joined(parse(lhs, schema)?, parse(rhs, schema)?);
                }
            }
        }
    }

    // A path into a document binds tighter than any operator below — it is a
    // postfix on a column, not a binary operator over expressions — so it is
    // recognised first. `parse_path_expression` returns `None` for anything
    // that is not one, which is the usual case.
    //
    // A qualified column, `t.doc->>'k'`, is read by its bare name, as a
    // qualified plain column is at the end of this function: the statement
    // has already checked the qualifier names a relation in its FROM, and a
    // join rewrites `a.doc` to its layout's own name before parsing, so two
    // relations' `doc` never meet here under one name. Unread, the whole
    // `t.doc->>'k'` was looked up as a column ("not found in schema"), which
    // failed every ORM query reading a document field.
    let path = crate::core::jsonb::parse_path_expression_any(text)
        .or_else(|| crate::core::jsonb::parse_qualified_path_expression(text).map(|(_, path)| path));
    if let Some(path) = path {
        if let Some(column) = schema
            .iter()
            .find(|f| f.name.eq_ignore_ascii_case(&path.column) && !f.is_deleted)
        {
            if let Some(refused) = path_operator_refusal(column, text) {
                return Err(refused);
            }
            return Ok(Expr::JsonPath {
                column: column.clone(),
                steps: path.steps,
                as_text: path.as_text,
            });
        }
    }

    // A path over a value that is not a column: `(doc)->'a'`,
    // `'{"a":1}'::jsonb->'a'`, `to_jsonb(x)->>0`. `::` binds tighter than
    // `->`, so the cast is the operand rather than the arrow being part of
    // its type name.
    if let Some((lhs, as_text, elements)) = dynamic_path(text) {
        let base = parse(lhs, schema)?;
        if !yields_json_text(&base) && static_type(&base) != DbType::JSONB {
            return Err(format!(
                "operator does not exist: {} {} text[]",
                pg_operand_type_name(&base),
                if as_text { "#>>" } else { "#>" }
            ));
        }
        let keys = crate::core::sql_scan::split_top_level(elements, b',')
            .into_iter()
            .map(|k| parse(k, schema))
            .collect::<Result<Vec<_>, _>>()?;
        return Ok(Expr::DynamicPath { base: Box::new(base), keys, as_text });
    }
    if let Some((base, path)) = path_over_expression(text) {
        let base = parse(base, schema)?;
        let json_text = yields_json_text(&base);
        if !json_text && static_type(&base) != DbType::JSONB {
            let operand = match &base {
                Expr::Literal { db_type: DbType::STRING, .. } => "unknown".to_string(),
                other => pg_operand_type_name(other),
            };
            return Err(format!("operator does not exist: {} {} unknown", operand, path.1));
        }
        return Ok(Expr::PathOf { base: Box::new(base), steps: path.0.steps, as_text: path.0.as_text });
    }

    // `||` binds looser than arithmetic, so `a || b + 1` concatenates `a` with
    // `b + 1` rather than adding 1 to a concatenation.
    if let Some(at) = top_level_concat(text) {
        let lhs = text[..at].trim();
        let rhs = text[at + 2..].trim();
        if !lhs.is_empty() && !rhs.is_empty() {
            return joined(parse(lhs, schema)?, parse(rhs, schema)?);
        }
    }

    // A prefix `~` (bitwise NOT) is an "other operator" too, so it takes the
    // arithmetic after it: `~1 + 1` is `~2`, -3, as PostgreSQL's. Not `~*`
    // or `~~`, which are matches and need a left operand anyway.
    if let Some(rest) = text.strip_prefix('~')
        && !rest.starts_with(['*', '~', '='])
        && !rest.trim().is_empty()
    {
        return Ok(Expr::Call(
            TextFunc::Pg(crate::core::rql::pg_functions::PgFunc::BitNot),
            vec![parse(rest.trim(), schema)?],
        ));
    }

    // Arithmetic binds loosest of all — looser than a cast, so `a::INT + 1`
    // adds to a cast value rather than casting a sum.
    //
    // Two shapes are deliberately not split. A whole-text number is a literal,
    // not a subtraction: `-5` and `1e-5` both contain a `-` that is part of the
    // number. And a `CASE … END` block keeps its arms at paren depth zero, so a
    // `+` inside one looks top-level from out here; splitting there would tear
    // the block in half.
    if !is_number_literal(text) && !is_case_block(text) {
        if let Some((at, op)) = top_level_arith(text) {
            let lhs = text[..at].trim();
            let rhs = text[at + 1..].trim();
            if lhs.is_empty() {
                return Err(format!("'{}' has no left operand", op.symbol()));
            }
            if rhs.is_empty() {
                return Err(format!("'{}' has no right operand", op.symbol()));
            }
            let (l, r) = (parse(lhs, schema)?, parse(rhs, schema)?);
            return arith_of(l, &mut None, op, r, text);
        }

        // `^` binds tighter than `*` and looser than a unary sign, and groups
        // left to right, as PostgreSQL's does: `2 * 3 ^ 2` is 18, `-2 ^ 2` is
        // 4, `2 ^ 3 ^ 2` is 64. It means `power(a, b)`.
        if let Some(at) = top_level_power(text) {
            let lhs = text[..at].trim();
            let rhs = text[at + 1..].trim();
            if rhs.is_empty() {
                return Err("'^' has no right operand".to_string());
            }
            return Ok(Expr::Call(
                TextFunc::Pg(crate::core::rql::pg_functions::PgFunc::Power),
                vec![parse(lhs, schema)?, parse(rhs, schema)?],
            ));
        }

        // `value AT TIME ZONE zone` binds tighter than `^` and arithmetic and
        // looser than a unary sign or a cast, and groups left to right, as
        // PostgreSQL's `AT` does: the last one at the top is the root. It was
        // not read at all, so the value and its zone were looked up as one
        // function name ("function '?' is not supported yet").
        if let Some((at, zone_at)) = top_level_at_time_zone(text) {
            let value_text = text[..at].trim();
            let zone_text = text[zone_at..].trim();
            if value_text.is_empty() || zone_text.is_empty() {
                return Err("AT TIME ZONE needs a value before it and a zone after it".to_string());
            }
            return at_time_zone(parse(value_text, schema)?, parse(zone_text, schema)?);
        }

        // No binary operator is left at the top, so a leading sign is unary:
        // `-n`, `-(a + b)`. It binds looser than a cast, as PostgreSQL's does —
        // `-n::bigint` negates the cast value. `-n` used to reach the column
        // resolver whole and be refused as an unknown column.
        if let Some(rest) = text.strip_prefix('+') {
            return parse(rest, schema);
        }
        // `- -1` is a minus on a negative operand (a bound -1 after a written
        // minus inlines so): only `--`, a comment, is not one.
        if let Some(rest) = text.strip_prefix('-') {
            if !rest.starts_with('-') {
                return negate(parse(rest, schema)?);
            }
        }
    }

    // A trailing cast binds loosest, so it is peeled first — but not one
    // inside a `CASE … END` block, whose arms sit at depth zero: `CASE … ELSE
    // 1::text END` was split at that `::`, and the cast target came out as
    // `text END`. A cast *after* the block leaves text that no longer ends in
    // `END`, so it is still peeled.
    if let Some(at) = top_level_cast(text).filter(|_| !is_case_block(text)) {
        let inner = &text[..at];
        let target = &text[at + 2..];
        return cast_to(parse(inner, schema)?, target);
    }

    let upper = text.to_ascii_uppercase();

    if upper == "NULL" {
        return Ok(Expr::Null);
    }
    if upper == "TRUE" {
        return Ok(Expr::Literal {
            bytes: vec![1u8],
            db_type: DbType::BOOL,
        });
    }
    if upper == "FALSE" {
        return Ok(Expr::Literal {
            bytes: vec![0u8],
            db_type: DbType::BOOL,
        });
    }

    if upper.starts_with("CASE") && (upper.len() == 4 || upper[4..].starts_with(|c: char| c.is_ascii_whitespace())) {
        return parse_case(text, schema);
    }

    // A quoted string, and only when the opening quote's partner is the last
    // byte. Starting and ending with a quote is not enough: `'DE', 'A'` was
    // read as the single string `DE', 'A` (breaking the row value
    // `(country, grade) = ('DE', 'A')`), `'x' = 'y'` as the one literal
    // `x' = 'y`, and `a || 'x' = 'ax'` as `a` concatenated with `x' = 'ax`.
    if text.starts_with('\'') && text.ends_with('\'') && text.len() >= 2 && is_one_literal(text) {
        let value = crate::core::value_codec::unquote_sql(text);
        return Ok(Expr::Literal {
            bytes: value.as_bytes().to_vec(),
            db_type: DbType::STRING,
        });
    }

    // `B'1010'` and `X'1f'`, PostgreSQL's bit-string literals, typed `bit`
    // as there. Without this a `CASE` arm holding one could not be read, and
    // the whole item was refused as an unsupported `CASE`.
    if let Some(rest) = text.strip_prefix(['B', 'b', 'X', 'x']) {
        if rest.len() >= 2 && rest.starts_with('\'') && is_one_literal(rest) {
            let bytes = crate::core::pg_types::parse_bit_string(text, None)
                .ok_or_else(|| format!("{} is not a valid bit string", text))?;
            return Ok(Expr::Literal {
                bytes,
                db_type: DbType::BIT,
            });
        }
    }

    // A number. An integer constant is `int4` when it fits and `int8` when it
    // does not, as PostgreSQL types it. Every one used to be `int8`, and the
    // arithmetic over it then disagreed with the type the result was described
    // as: `n * 3000000000` was announced as `int4`, computed in `int8`, and
    // sent as the low four bytes of the product.
    if let Ok(v) = text.parse::<i64>() {
        return Ok(match i32::try_from(v) {
            Ok(narrow) => Expr::Literal {
                bytes: narrow.to_le_bytes().to_vec(),
                db_type: DbType::I32,
            },
            Err(_) => Expr::Literal {
                bytes: v.to_le_bytes().to_vec(),
                db_type: DbType::I64,
            },
        });
    }
    // A constant with a point or an exponent is `numeric`, not `float8`, so
    // arithmetic on it is exact: `14 * 1.37 + 0.99` is 20.17, where the float
    // it used to be gave 20.169999999999998. Past nine places it is carried
    // with its digits at its own scale (`numeric_constant`); too large for
    // that, it stays a float. Rounding it to nine places lost digits — `1e-10`
    // became 0 in a float column, and `f * 0.0000000001` was 0 — and rounded
    // it a second time when it was then stored at a column's scale, so
    // 20.1649999999 became 20.165 and then 20.17.
    if let Ok(v) = text.parse::<f64>() {
        if text.starts_with(|c: char| c.is_ascii_digit() || matches!(c, '.' | '-' | '+')) {
            if let Some(units) = exact_engine_decimal(text) {
                let literal = Expr::Literal {
                    bytes: units.to_le_bytes().to_vec(),
                    db_type: DbType::DECIMAL,
                };
                return Ok(with_written_scale(literal, text));
            }
            // Not exact at the engine scale: a float or a rounded NUMERIC,
            // whichever keeps the written number (see `numeric_constant`).
            // `123456789012345678901234567890123456.50` was the float
            // 1.2345678901234568e35 and was stored as
            // 123456789012345680000000000000000000.00; it is refused now.
            if text.bytes().any(|b| b.is_ascii_digit()) {
                return match decimal_digits(text) {
                    Some((m, e)) => numeric_constant(m, e, text),
                    // More digits than an i128 holds: PostgreSQL's `numeric`,
                    // every digit, in the wide cell.
                    None if crate::core::rql::wide_numeric::parse_text(text).is_some() => {
                        let w = crate::core::rql::wide_numeric::parse_text(text).expect("just read");
                        Ok(Expr::Literal { bytes: crate::core::rql::wide_numeric::AnyNum::from(w).to_cell(), db_type: DbType::DECIMAL })
                    }
                    None if v.is_finite() && v.abs() < FLOAT_KEEPS_BELOW => Ok(Expr::Literal {
                        bytes: v.to_le_bytes().to_vec(),
                        db_type: DbType::F64,
                    }),
                    None => Err(inexact_literal(text)),
                };
            }
        }
        return Ok(Expr::Literal {
            bytes: v.to_le_bytes().to_vec(),
            db_type: DbType::F64,
        });
    }

    // `INTERVAL '1 day'`, as a real `INTERVAL` value.
    //
    // It used to be a count of microseconds typed `I64`, which read the same
    // for a day or an hour and could not represent a month at all — a month is
    // not a fixed number of microseconds, so `INTERVAL '1 month'` was refused.
    // Keeping the three fields apart is what lets the arithmetic move the
    // calendar; see `pg_types::shift_timestamp`.
    if upper.starts_with("INTERVAL") {
        let rest = text["INTERVAL".len()..].trim();
        if rest.starts_with('\'') && rest.ends_with('\'') && rest.len() >= 2 {
            let body = &rest[1..rest.len() - 1];
            if let Some(span) = crate::core::pg_types::parse_interval(body) {
                return Ok(Expr::Literal {
                    bytes: crate::core::pg_types::encode_interval(span),
                    db_type: DbType::INTERVAL,
                });
            }
            // The older reader, kept as the fallback so a spelling it accepted
            // and the new one does not is still understood rather than newly
            // refused.
            let micros = interval_micros(body)?;
            return Ok(Expr::Literal {
                bytes: crate::core::pg_types::encode_interval(crate::core::pg_types::Interval {
                    months: 0,
                    days: 0,
                    micros,
                }),
                db_type: DbType::INTERVAL,
            });
        }
        return Err(format!(
            "INTERVAL needs a quoted value, as in `INTERVAL '1 day'`; got '{}'",
            text
        ));
    }

    // `a[i]`, `a[lo:hi]`, `(ARRAY[…])[i]`: a subscript binds tightest, so it
    // is read here, once the operators around it have been split off.
    if let Some(expr) = parse_subscript(text, schema)? {
        return Ok(expr);
    }

    // A function call.
    if let Some(open) = text.find('(') {
        let name = text[..open].trim();
        if !name.is_empty() && name.chars().all(|c| c.is_alphanumeric() || c == '_') {
            let close = matching_paren(text, open)
                .ok_or_else(|| format!("unterminated call in '{}'", text))?;
            if close + 1 != text.len() {
                let after = text[close + 1..].trim_start();
                let word = after.split(|c: char| !c.is_alphanumeric() && c != '_').next().unwrap_or_default();
                if word.eq_ignore_ascii_case("OVER") && is_function(name)
                {
                    return Err(format!(
                        "42809: OVER specified, but {} is not a window function nor an aggregate function",
                        name.to_ascii_lowercase()
                    ));
                }
                return Err(format!("trailing text after '{}'", &text[..close + 1]));
            }
            let args_text = &text[open + 1..close];

            // `make_interval` is handled before the arguments are parsed as
            // expressions: its arguments are `name => value` pairs, which are
            // not expressions and would fail there first.
            if name.eq_ignore_ascii_case("make_interval") {
                // PostgreSQL's parameters in order, so a positional argument
                // is the one at its place: `make_interval(1, 2)` is a year
                // and two months. Years and months stay months, weeks and
                // days stay days, as PostgreSQL keeps them: `days => 3` is
                // `3 days`, and was `72:00:00`, which adds differently across
                // a daylight-saving change and prints differently.
                const PARAMETERS: [&str; 7] = ["years", "months", "weeks", "days", "hours", "mins", "secs"];
                let mut iv = crate::core::pg_types::Interval { months: 0, days: 0, micros: 0 };
                let too_large = || "interval out of range".to_string();
                // An argument that is not a constant (`hours => p.escalate_after_hours`)
                // is the amount times one of its unit, summed with the
                // constant part: `make_interval(hours => x)` is
                // `x * INTERVAL '1 hour'`, NULL when x is. Its name was read
                // as a column ("column \"hours\" does not exist").
                let mut computed: Vec<(&'static str, String)> = Vec::new();
                for (position, arg) in split_args(args_text).into_iter().enumerate() {
                    let arg = arg.trim();
                    if arg.is_empty() {
                        continue;
                    }
                    // `days := 3` is the older spelling of `days => 3`.
                    let (unit, amount_text) = match arg.find("=>").or_else(|| arg.find(":=")) {
                        Some(at) => (arg[..at].trim().to_ascii_lowercase(), arg[at + 2..].trim()),
                        None => match PARAMETERS.get(position) {
                            Some(unit) => (unit.to_string(), arg),
                            None => return Err("function make_interval takes at most 7 arguments".to_string()),
                        },
                    };
                    let unit_word = match unit.as_str() {
                        "years" => "year",
                        "months" => "month",
                        "weeks" => "week",
                        "days" => "day",
                        "hours" => "hour",
                        "mins" => "minute",
                        "secs" => "second",
                        other => {
                            return Err(format!(
                                "make_interval has no argument named '{}' (it takes years, months, weeks, days, hours, mins and secs)",
                                other
                            ));
                        }
                    };
                    let quoted = amount_text.len() >= 2 && amount_text.starts_with('\'') && amount_text.ends_with('\'');
                    let numeric = amount_text.trim_matches('\'').parse::<f64>().is_ok();
                    if !numeric && !quoted {
                        computed.push((unit_word, amount_text.to_string()));
                        continue;
                    }
                    // A bound parameter can arrive quoted — PostgreSQL casts
                    // `'120'` to the argument's type, so the quotes are stripped
                    // rather than treated as a different value.
                    let amount_text = amount_text.trim_matches('\'');
                    if unit == "secs" {
                        let secs: f64 = amount_text
                            .parse()
                            .map_err(|_| "make_interval needs a number for 'secs'".to_string())?;
                        let micros = (secs * 1_000_000.0).round();
                        if !micros.is_finite() || micros.abs() > i64::MAX as f64 {
                            return Err(too_large());
                        }
                        iv.micros = iv.micros.checked_add(micros as i64).ok_or_else(too_large)?;
                        continue;
                    }
                    let amount: i64 = amount_text
                        .parse()
                        .map_err(|_| format!("make_interval needs a whole number for '{}'", unit))?;
                    let as_i32 = |n: i64| i32::try_from(n).map_err(|_| too_large());
                    match unit.as_str() {
                        "years" => iv.months = iv.months.checked_add(as_i32(amount.checked_mul(12).ok_or_else(too_large)?)?).ok_or_else(too_large)?,
                        "months" => iv.months = iv.months.checked_add(as_i32(amount)?).ok_or_else(too_large)?,
                        "weeks" => iv.days = iv.days.checked_add(as_i32(amount.checked_mul(7).ok_or_else(too_large)?)?).ok_or_else(too_large)?,
                        "days" => iv.days = iv.days.checked_add(as_i32(amount)?).ok_or_else(too_large)?,
                        "hours" | "mins" => {
                            let per = if unit == "hours" { 3_600_000_000i64 } else { 60_000_000 };
                            iv.micros = iv.micros.checked_add(amount.checked_mul(per).ok_or_else(too_large)?).ok_or_else(too_large)?;
                        }
                        other => {
                            return Err(format!(
                                "make_interval has no argument named '{}' (it takes years, months, weeks, days, hours, mins and secs)",
                                other
                            ));
                        }
                    }
                }
                if !computed.is_empty() {
                    // The constant part as a literal, then each computed
                    // argument as its amount times one of its unit.
                    let mut terms: Vec<String> = Vec::new();
                    if iv.months != 0 || iv.days != 0 || iv.micros != 0 {
                        terms.push(format!(
                            "INTERVAL '{} months {} days {} microseconds'",
                            iv.months, iv.days, iv.micros
                        ));
                    }
                    for (unit_word, amount) in &computed {
                        terms.push(format!("({}) * INTERVAL '1 {}'", amount, unit_word));
                    }
                    let sum = terms.join(" + ");
                    return parse(&sum, schema);
                }
                // An interval, not a bare count of microseconds: a count is an
                // integer, and an integer next to a date is a number of days.
                return Ok(Expr::Literal {
                    bytes: crate::core::pg_types::encode_interval(iv),
                    db_type: DbType::INTERVAL,
                });
            }

            // `CAST(x AS type)` is the standard spelling of `x::type`, and
            // like `EXTRACT` it separates its arguments with a keyword rather
            // than a comma — so it has to be read before the argument splitter,
            // which would hand `x AS type` to `parse` as one expression.
            //
            // Compiled to the same `Expr::Cast` the `::` form produces, so
            // there is one implementation of what a cast does rather than two
            // that could disagree.
            if name.eq_ignore_ascii_case("cast") {
                let inner = args_text.trim();
                let at = crate::core::rql::join::find_keyword(inner, "AS", 0).ok_or_else(|| {
                    format!(
                        "CAST needs a value and a type, as in `CAST(x AS bigint)`; got '{}'",
                        inner
                    )
                })?;
                let value = parse(inner[..at].trim(), schema)?;
                let type_name = inner[at + "AS".len()..].trim();
                return cast_to(value, type_name);
            }

            // `EXTRACT(EPOCH FROM x)` separates its two arguments with `FROM`,
            // not a comma, so it is read before the argument splitter — which
            // would hand the whole of `EPOCH FROM x` to `parse` as one
            // expression and fail on `EPOCH` as an unknown column. That is
            // exactly what it did: "relation does not exist", about a statement
            // naming no relation.
            if name.eq_ignore_ascii_case("extract") {
                let inner = args_text.trim();
                let at =
                    crate::core::rql::join::find_keyword(inner, "FROM", 0).ok_or_else(|| {
                        format!(
                            "EXTRACT needs a field and a value, as in \
                         `EXTRACT(EPOCH FROM ts)`; got '{}'",
                            inner
                        )
                    })?;
                let field = inner[..at].trim().trim_matches('\'').to_ascii_uppercase();
                let source = parse(inner[at + "FROM".len()..].trim(), schema)?;
                // A `numeric`, as PostgreSQL 14 and later return every field,
                // `EPOCH` included (six places); `date_part` is the `double
                // precision` spelling. `EPOCH` answered a double here, which
                // printed 86400 where PostgreSQL prints 86400.000000.
                let canonical = date_field(&field)?;
                date_field_applies(canonical, &dated_type(&source), true)?;
                return Ok(Expr::Call(
                    TextFunc::ExtractField,
                    vec![Expr::Literal { bytes: canonical.as_bytes().to_vec(), db_type: DbType::STRING }, source],
                ));
            }

            // `CURRENT_TIME(2)`, `LOCALTIMESTAMP(0)`: the keyword at that
            // many fractional digits, which is its cast to its own type at
            // that precision. Read as a call, it was "function
            // current_time(integer) does not exist".
            if let Some(own_type) = clock_keyword_type(name)
                && let Ok(precision) = args_text.trim().parse::<u32>()
            {
                return parse(&format!("{}::{}({})", name.trim(), own_type, precision.min(6)), schema);
            }

            // `pg_column_size(t)` names a *relation*, which resolves to no
            // column — the answer is the whole row's width. Parsed specially so
            // the argument's failure to resolve is not the function's failure.
            if name.eq_ignore_ascii_case("pg_column_size")
                && parse(args_text.trim(), schema).is_err()
            {
                return Ok(Expr::Call(TextFunc::ColumnSize, Vec::new()));
            }

            // `SUBSTRING(s FROM 2 FOR 3)`, `POSITION(x IN y)`, `TRIM(LEADING
            // 'x' FROM s)`: the standard spellings, as the calls they mean.
            let standard = crate::core::rql::pg_functions::standard_syntax(&name.to_ascii_uppercase(), args_text);
            let (name, args_text) = match &standard {
                Some((name, args)) => (name.as_str(), args.as_str()),
                None => (name, args_text),
            };
            let args: Vec<Expr> = if args_text.trim().is_empty() {
                Vec::new()
            } else {
                // A condition is the boolean it yields, as a CASE arm's is
                // (`json_build_object('big', n > 300)`, `coalesce(n IN (1,
                // 2), false)`): read so only where it is no expression.
                split_args(args_text)
                    .iter()
                    .map(|a| {
                        parse(a, schema).or_else(|e| if top_level_comparison(a.trim()) || is_predicate(a) { arm_value(a, schema) } else { Err(e) })
                    })
                    .collect::<Result<_, _>>()?
            };

            let upper_name = name.to_ascii_uppercase();
            // `jsonb_extract_path(doc, k1, k2)` / `_text`: `doc #> ARRAY[k1,
            // k2]` / `#>>`, each key a `#>` step.
            if let Some(as_text) = match upper_name.as_str() {
                "JSONB_EXTRACT_PATH" | "JSON_EXTRACT_PATH" => Some(false),
                "JSONB_EXTRACT_PATH_TEXT" | "JSON_EXTRACT_PATH_TEXT" => Some(true),
                _ => None,
            } {
                let mut args = args;
                if args.len() < 2 {
                    return Err(format!("function {}() needs a document and at least one path element", name.to_ascii_lowercase()));
                }
                let mut base = args.remove(0);
                // An untyped literal is a document of the function's type.
                if matches!(base, Expr::Literal { db_type: DbType::STRING, .. }) {
                    let ty = if upper_name.starts_with("JSONB") { DbType::JSONB } else { DbType::JSONTEXT };
                    base = Expr::Cast(Box::new(base), ty);
                }
                if !yields_json_text(&base) && static_type(&base) != DbType::JSONB {
                    return Err(format!(
                        "function {}({}, …) does not exist",
                        name.to_ascii_lowercase(),
                        pg_operand_type_name(&base)
                    ));
                }
                return Ok(Expr::DynamicPath { base: Box::new(base), keys: args, as_text });
            }
            let mut args = args;
            if matches!(
                upper_name.as_str(),
                "COALESCE" | "LEAST" | "GREATEST" | "NULLIF"
            ) {
                infinite_literals(&mut args.iter_mut().collect::<Vec<_>>());
                if upper_name != "NULLIF" {
                    numeric_literals(&mut args.iter_mut().collect::<Vec<_>>());
                }
                unify_literal_types(&mut args);
            }
            return match upper_name.as_str() {
                "__RDB_SHOWN" if args.len() == 1 => {
                    let value = args.remove(0);
                    Ok(match bpchar_width(&value) {
                        Some(_) => Expr::TypmodCast { value: Box::new(with_blanks(&value)), typmod: CastTypmod::Shown },
                        None => value,
                    })
                }
                "COALESCE" => {
                    if args.is_empty() {
                        return Err("COALESCE needs at least one argument".to_string());
                    }
                    check_branch_types("COALESCE", args.iter())?;
                    blank_pad_text_branches(args.iter_mut());
                    Ok(Expr::Coalesce(args))
                }
                "NULLIF" => {
                    if args.len() != 2 {
                        return Err("NULLIF takes exactly two arguments".to_string());
                    }
                    if let [value, Expr::Literal { bytes, db_type: DbType::STRING }]
                    | [Expr::Literal { bytes, db_type: DbType::STRING }, value] = args.as_slice()
                        && certain_type(value)
                        && let Some(refusal) = unreadable_literal(&literal_target(value), bytes)
                    {
                        return Err(refusal);
                    }
                    if let Some(by_key) = crate::core::rql::collated::null_if(&args[0], &args[1], schema)? {
                        return Ok(by_key);
                    }
                    let mut it = args.into_iter();
                    let (value, other) = (it.next().expect("checked"), it.next().expect("checked"));
                    if yields_bpchar(&value) != yields_bpchar(&other) {
                        return Ok(null_if_padded(value, other));
                    }
                    Ok(Expr::NullIf(Box::new(value), Box::new(other)))
                }
                "LEAST" => {
                    if args.is_empty() {
                        return Err("LEAST needs at least one argument".to_string());
                    }
                    check_branch_types("LEAST", args.iter())?;
                    if let Some(by_key) = crate::core::rql::collated::extreme(&args, false, schema)? {
                        return Ok(by_key);
                    }
                    blank_pad_text_branches(args.iter_mut());
                    Ok(Expr::Least(args))
                }
                "GREATEST" => {
                    if args.is_empty() {
                        return Err("GREATEST needs at least one argument".to_string());
                    }
                    check_branch_types("GREATEST", args.iter())?;
                    if let Some(by_key) = crate::core::rql::collated::extreme(&args, true, schema)? {
                        return Ok(by_key);
                    }
                    blank_pad_text_branches(args.iter_mut());
                    Ok(Expr::Greatest(args))
                }
                "QUOTE_IDENT" | "LOWER" | "UPPER" | "__RDB_CI_KEY" | "__RDB_CI_AI_KEY" | "__RDB_GUID_KEY" => {
                    if args.len() != 1 {
                        return Err(format!("{} takes exactly one argument", upper_name));
                    }
                    // A range's bound, not its text lowercased (which was
                    // the binary form's bytes: an empty string).
                    if matches!(upper_name.as_str(), "LOWER" | "UPPER")
                        && crate::core::rql::pg_functions::is_range(&static_type(&args[0]))
                    {
                        use crate::core::rql::pg_functions::PgFunc;
                        let func = if upper_name == "LOWER" { PgFunc::RangeLower } else { PgFunc::RangeUpper };
                        return Ok(Expr::Call(TextFunc::Pg(func), args));
                    }
                    // PostgreSQL has no `lower(integer)`: a value of a type
                    // that does not cast to text implicitly is 42883 there,
                    // where the engine lowercased its text. Only a value whose
                    // type is certain (a literal, a column, a cast).
                    if matches!(upper_name.as_str(), "LOWER" | "UPPER")
                        && matches!(args[0], Expr::Literal { .. } | Expr::Column(_) | Expr::Cast(..) | Expr::NumericCast { .. } | Expr::Scalar(_))
                        && matches!(
                            static_type(&args[0]),
                            DbType::I8
                                | DbType::I16
                                | DbType::I32
                                | DbType::I64
                                | DbType::I128
                                | DbType::U8
                                | DbType::U16
                                | DbType::U32
                                | DbType::U64
                                | DbType::U128
                                | DbType::F32
                                | DbType::F64
                                | DbType::DECIMAL
                                | DbType::BOOL
                                | DbType::DATETIME
                                | DbType::TIMESTAMP
                                | DbType::DATE
                                | DbType::TIME
                                | DbType::TIMETZ
                                | DbType::INTERVAL
                                | DbType::UUID
                        )
                    {
                        return Err(format!("{} is not defined for {}", upper_name.to_lowercase(), static_type(&args[0])));
                    }
                    let func = match upper_name.as_str() {
                        "QUOTE_IDENT" => TextFunc::QuoteIdent,
                        "LOWER" => TextFunc::Lower,
                        "__RDB_CI_KEY" => TextFunc::CiKey,
                        "__RDB_CI_AI_KEY" => TextFunc::CiAiKey,
                        "__RDB_GUID_KEY" => TextFunc::GuidKey,
                        _ => TextFunc::Upper,
                    };
                    Ok(Expr::Call(func, args))
                }
                "LENGTH" | "CHAR_LENGTH" | "CHARACTER_LENGTH" | "OCTET_LENGTH" => {
                    if args.len() != 1 {
                        return Err(format!("{} takes exactly one argument", upper_name.to_lowercase()));
                    }
                    let func = if upper_name == "OCTET_LENGTH" {
                        TextFunc::OctetLength
                    } else {
                        TextFunc::Length
                    };
                    // Of a `character` with no length of its own, the blanks
                    // of the value it is.
                    if func == TextFunc::OctetLength && bpchar_width(&args[0]) == Some(0) {
                        args[0] = with_blanks(&args[0]);
                    }
                    Ok(Expr::Call(func, args))
                }
                "CURRENT_SCHEMA" => {
                    if !args.is_empty() {
                        return Err("current_schema() takes no arguments".to_string());
                    }
                    Ok(Expr::Call(TextFunc::CurrentSchema, Vec::new()))
                }
                "DATE_TRUNC" => {
                    let mut args = args;
                    if let [_, at, _] = args.as_slice() {
                        // On the wall clock of a zone: of an instant, which a
                        // timestamp and a date are cast to.
                        let source = static_type(at);
                        if matches!(source, DbType::TIMETZ | DbType::TIME | DbType::INTERVAL)
                            || (integer_typed(at) && certain_type(at))
                        {
                            return Err(format!(
                                "function date_trunc(unknown, {}, unknown) does not exist",
                                match source {
                                    DbType::TIMETZ => "time with time zone",
                                    ref other => crate::core::value_codec::pg_input_type_name(other),
                                }
                            ));
                        }
                        if source == DbType::DATE || source == DbType::STRING || yields_timestamp(at) {
                            args[1] = cast_to(args[1].clone(), "timestamptz")?;
                        }
                        return match crate::core::rql::pg_functions::lookup("__RDB_DATE_TRUNC_ZONE", 3) {
                            Some(found) => Ok(Expr::Call(TextFunc::Pg(found?), args)),
                            None => Err("date_trunc takes a unit and a timestamp".to_string()),
                        };
                    }
                    if args.len() != 2 {
                        return Err("date_trunc takes a unit and a timestamp".to_string());
                    }
                    let source = static_type(&args[1]);
                    if source == DbType::TIMETZ || (integer_typed(&args[1]) && certain_type(&args[1])) {
                        return Err(no_date_trunc(&source));
                    }
                    Ok(Expr::Call(TextFunc::DateTrunc, args))
                }
                "DATE_PART" => {
                    if args.len() != 2 {
                        return Err("date_part takes a field and a timestamp, date or interval".to_string());
                    }
                    let Expr::Literal { bytes, db_type: DbType::STRING } = &args[0] else {
                        // A field read from the row (`date_part(unit, ts)`):
                        // checked per value when evaluated. The source's type
                        // is checked now, with a field every type has.
                        if !matches!(static_type(&args[0]), DbType::STRING | DbType::CHAR | DbType::BPCHAR(_) | DbType::NULL) {
                            return Err(format!(
                                "function date_part({}, …) does not exist",
                                static_type(&args[0]).to_string().to_lowercase()
                            ));
                        }
                        date_field_applies("EPOCH", &static_type(&args[1]), false)?;
                        return Ok(Expr::Call(TextFunc::DatePart, args));
                    };
                    let canonical = date_field(&String::from_utf8_lossy(bytes).to_ascii_uppercase())?;
                    date_field_applies(canonical, &dated_type(&args[1]), false)?;
                    let mut args = args;
                    args[0] = Expr::Literal { bytes: canonical.as_bytes().to_vec(), db_type: DbType::STRING };
                    Ok(Expr::Call(TextFunc::DatePart, args))
                }
                "REPLACE" => {
                    if args.len() != 3 {
                        return Err("replace takes three arguments".to_string());
                    }
                    let args = crate::core::rql::collated::searched(&upper_name, args, schema)?;
                    Ok(Expr::Call(TextFunc::Replace, args))
                }
                // Full-text search. The configuration argument is required
                // here, where PostgreSQL also offers a one-argument form that
                // reads `default_text_search_config` — a setting this server
                // does not have, so asking for it explicitly is the honest
                // spelling rather than one that silently assumes English.
                // One argument reads `default_text_search_config`, which
                // initdb sets to `english` for English and C locales; that is
                // this server's.
                "TO_TSVECTOR" | "TO_TSQUERY" | "PLAINTO_TSQUERY" | "PHRASETO_TSQUERY" | "WEBSEARCH_TO_TSQUERY" => {
                    let mut args = args;
                    match args.len() {
                        1 => args.insert(0, Expr::Literal { bytes: b"english".to_vec(), db_type: DbType::STRING }),
                        2 => {}
                        n => {
                            return Err(format!(
                                "function {}({}) does not exist",
                                upper_name.to_ascii_lowercase(),
                                vec!["unknown"; n].join(", ")
                            ))
                        }
                    }
                    let func = match upper_name.as_str() {
                        "TO_TSVECTOR" => TextFunc::ToTsVector,
                        "TO_TSQUERY" => TextFunc::ToTsQuery,
                        "PLAINTO_TSQUERY" => TextFunc::PlainToTsQuery,
                        "PHRASETO_TSQUERY" => TextFunc::PhraseToTsQuery,
                        _ => TextFunc::WebsearchToTsQuery,
                    };
                    Ok(Expr::Call(func, args))
                }
                "TS_RANK" => {
                    // `(v, q)`, `(w, v, q)`, `(v, q, n)` or `(w, v, q, n)`;
                    // with three, an array first is the weights.
                    let mut args = args;
                    // An untyped `'{0.1,0.2,0.4,1.0}'` is the `real[]` it
                    // resolves to.
                    let weights_first = args.first().is_some_and(|a| {
                        static_type(a) == DbType::ARRAY
                            || matches!(a, Expr::Literal { bytes, db_type: DbType::STRING } if bytes.first() == Some(&b'{'))
                    });
                    match (args.len(), weights_first) {
                        (2, _) | (3, false) => args.insert(0, Expr::Null),
                        (3, true) | (4, _) => {}
                        (n, _) => return Err(format!("function ts_rank() does not take {n} arguments")),
                    }
                    if args.len() == 3 {
                        args.push(Expr::Literal { bytes: 0i32.to_le_bytes().to_vec(), db_type: DbType::I32 });
                    }
                    // A vector: `to_tsvector(…)`, or a `tsvector` column or cast.
                    if !matches!(args[1], Expr::Call(TextFunc::ToTsVector, _)) && static_type(&args[1]) != DbType::TSVECTOR {
                        return Err("function ts_rank(text, tsquery) does not exist".to_string());
                    }
                    Ok(Expr::Call(TextFunc::TsRank, args))
                }
                "TS_MATCH_VQ" | "TS_MATCH_TQ" | "TS_MATCH_TT" => {
                    if args.len() != 2 {
                        return Err(format!("function {}() takes two arguments", upper_name.to_ascii_lowercase()));
                    }
                    let func = match upper_name.as_str() {
                        "TS_MATCH_VQ" => TextFunc::TsMatchVq,
                        "TS_MATCH_TQ" => TextFunc::TsMatchTq,
                        _ => TextFunc::TsMatchTt,
                    };
                    Ok(Expr::Call(func, args))
                }
                "ARRAY_LENGTH" => {
                    if args.len() != 2 {
                        return Err("array_length takes an array and a dimension".to_string());
                    }
                    Ok(Expr::Call(TextFunc::ArrayLength, args))
                }
                "ARRAY_NDIMS" => {
                    if args.len() != 1 {
                        return Err("array_ndims takes exactly one argument".to_string());
                    }
                    Ok(Expr::Call(TextFunc::ArrayNdims, args))
                }
                "UUID_EXTRACT_TIMESTAMP" | "UUID_EXTRACT_VERSION" => {
                    if args.len() != 1 {
                        return Err(format!("{} takes exactly one argument", upper_name));
                    }
                    let func = if upper_name == "UUID_EXTRACT_TIMESTAMP" {
                        TextFunc::UuidExtractTimestamp
                    } else {
                        TextFunc::UuidExtractVersion
                    };
                    Ok(Expr::Call(func, args))
                }
                "PG_COLUMN_SIZE" => {
                    if args.len() != 1 {
                        return Err("pg_column_size takes exactly one argument".to_string());
                    }
                    Ok(Expr::Call(TextFunc::ColumnSize, args))
                }
                "PG_TOTAL_RELATION_SIZE" | "PG_RELATION_SIZE" => {
                    if args.len() != 1 {
                        return Err(format!("{} takes exactly one argument", upper_name));
                    }
                    Ok(Expr::Call(TextFunc::RelationSize, args))
                }
                "ABS" => {
                    if args.len() != 1 {
                        return Err("abs takes exactly one argument".to_string());
                    }
                    Ok(Expr::Call(TextFunc::Abs, args))
                }
                "__RDB_BUCKET" => {
                    if args.len() != 2 {
                        return Err("__rdb_bucket takes a value and the number of buckets".to_string());
                    }
                    Ok(Expr::Call(TextFunc::Bucket, args))
                }
                "__RDB_ROUND_KEPT" | "__RDB_TRUNC_KEPT" => {
                    let mut args = args;
                    let func = if upper_name == "__RDB_TRUNC_KEPT" { TextFunc::TruncKept } else { TextFunc::RoundKept };
                    if args.len() != 2 {
                        return Err("round takes a number and the places".to_string());
                    }
                    if matches!(&args[0], Expr::Null) {
                        return Ok(Expr::Null);
                    }
                    // An untyped string constant is a numeric one.
                    if matches!(&args[0], Expr::Literal { db_type: DbType::STRING, .. }) {
                        let literal = args.remove(0);
                        args.insert(0, Expr::Cast(Box::new(literal), DbType::DECIMAL));
                    }
                    let ty = static_type(&args[0]);
                    if !(matches!(ty, DbType::DECIMAL | DbType::F32 | DbType::F64) || is_integer_type(&ty)) {
                        return Err(format!("argument data type {} is invalid for argument 1 of round function", ty.to_string().to_lowercase()));
                    }
                    if columns_of(&args[1]).is_empty() {
                        args[1] = match eval(&args[1], &Row::default(), &[])? {
                            Value::Null => Expr::Null,
                            value => {
                                let p = as_i64(&value).ok_or_else(|| "the places of round must be an integer".to_string())?;
                                Expr::Literal { bytes: (p.clamp(-1000, 1000) as i32).to_le_bytes().to_vec(), db_type: DbType::I32 }
                            }
                        };
                    } else if !is_integer_type(&static_type(&args[1])) {
                        return Err("the places of round must be an integer".to_string());
                    }
                    Ok(Expr::Call(func, args))
                }
                "ROUND" | "TRUNC" => {
                    let mut args = args;
                    let fname = upper_name.to_lowercase();
                    let func = if upper_name == "TRUNC" { TextFunc::Trunc } else { TextFunc::Round };
                    if !(1..=2).contains(&args.len()) {
                        return Err(format!("{fname} takes a number and optionally the places"));
                    }
                    // An untyped string constant is a numeric one, as
                    // PostgreSQL resolves `round('1.25', 1)`.
                    // An untyped NULL too, which a value written into a
                    // statement is.
                    if matches!(&args[0], Expr::Literal { db_type: DbType::STRING, .. } | Expr::Null) {
                        let literal = args.remove(0);
                        args.insert(0, Expr::Cast(Box::new(literal), DbType::DECIMAL));
                    }
                    // And its places an integer, `round(n, '1')`.
                    if matches!(args.get(1), Some(Expr::Literal { db_type: DbType::STRING, .. })) {
                        let places = args.remove(1);
                        args.insert(1, Expr::Cast(Box::new(places), DbType::I32));
                    }
                    let ty = static_type(&args[0]);
                    let pg_name = |t: &DbType| match t {
                        DbType::F32 | DbType::F64 => "double precision".to_string(),
                        DbType::DECIMAL => "numeric".to_string(),
                        DbType::STRING => "text".to_string(),
                        DbType::BOOL => "boolean".to_string(),
                        t if is_integer_type(t) => "integer".to_string(),
                        t => t.to_string().to_lowercase(),
                    };
                    let numeric = matches!(ty, DbType::DECIMAL | DbType::F32 | DbType::F64) || is_integer_type(&ty);
                    if !numeric || (args.len() == 2 && matches!(ty, DbType::F32 | DbType::F64)) {
                        let list: Vec<String> = args.iter().map(|a| pg_name(&static_type(a))).collect();
                        return Err(format!("function {fname}({}) does not exist", list.join(", ")));
                    }
                    if args.len() == 2 && !columns_of(&args[1]).is_empty() {
                        // Places read from the row: evaluated per row, each
                        // value at its own scale (`round(v, n)` shows 0.0,
                        // 10.50, 0.000 down a column, as PostgreSQL does).
                        let places_ty = static_type(&args[1]);
                        if !is_integer_type(&places_ty) {
                            return Err(format!("function {fname}(numeric, {}) does not exist", pg_name(&places_ty)));
                        }
                    } else if args.len() == 2 {
                        let places = eval(&args[1], &Row::default(), &[])?;
                        args[1] = match places {
                            Value::Null => Expr::Null,
                            value => {
                                let p = as_i64(&value).ok_or_else(|| {
                                    format!("function {fname}(numeric, {}) does not exist", pg_name(&static_type(&args[1])))
                                })?;
                                // Past either end every answer is the same.
                                Expr::Literal {
                                    bytes: (p.clamp(-1000, 1000) as i32).to_le_bytes().to_vec(),
                                    db_type: DbType::I32,
                                }
                            }
                        };
                    }
                    Ok(Expr::Call(func, args))
                }
                "BTRIM" | "LTRIM" | "RTRIM" => {
                    if !(1..=2).contains(&args.len()) {
                        return Err(format!("{} takes a text and optionally the characters to trim", upper_name.to_lowercase()));
                    }
                    let func = match upper_name.as_str() {
                        "BTRIM" => TextFunc::Btrim,
                        "LTRIM" => TextFunc::Ltrim,
                        _ => TextFunc::Rtrim,
                    };
                    Ok(Expr::Call(func, args))
                }
                "RPAD" | "LPAD" => {
                    if !(2..=3).contains(&args.len()) {
                        return Err(format!("{} takes a text, a length and optionally a fill", upper_name.to_lowercase()));
                    }
                    Ok(Expr::Call(if upper_name == "RPAD" { TextFunc::Rpad } else { TextFunc::Lpad }, args))
                }
                "JSONB_TYPEOF" | "JSON_TYPEOF" => {
                    if args.len() != 1 {
                        return Err(format!("{} takes exactly one argument", upper_name.to_ascii_lowercase()));
                    }
                    Ok(Expr::Call(TextFunc::JsonbTypeof, args))
                }
                "REGEXP_LIKE" | "__RDB_REGEXP" | "__CHECK_REGEXP_LIKE" | "__CHECK_REGEXP_UNCERTAIN" => {
                    if !(2..=3).contains(&args.len()) {
                        return Err("regexp_like takes a text, a pattern and optionally flags".to_string());
                    }
                    let operator = upper_name == "__RDB_REGEXP";
                    let mut args = crate::core::rql::collated::searched(if operator { "REGEXP_LIKE" } else { &upper_name }, args, schema)?;
                    // (`NEW.k ~ 'x'`, in a CHECK too, reads the blanks of its
                    // left side.)
                    let shown = match bpchar_width(&args[0]) {
                        Some(0) if upper_name != "REGEXP_LIKE" => true,
                        width => operator && width.is_some() && !crate::core::statement_clock::front_end(),
                    };
                    if shown {
                        args[0] = with_blanks(&args[0]);
                    }
                    let func = match upper_name.as_str() {
                        "REGEXP_LIKE" | "__RDB_REGEXP" => TextFunc::RegexpLike,
                        "__CHECK_REGEXP_LIKE" => TextFunc::CheckRegexpLike,
                        _ => TextFunc::CheckRegexpUncertain,
                    };
                    Ok(Expr::Call(func, args))
                }
                "SIMILAR_TO_ESCAPE" => {
                    if !(1..=2).contains(&args.len()) {
                        return Err("similar_to_escape takes a pattern and optionally an escape".to_string());
                    }
                    Ok(Expr::Call(TextFunc::SimilarToEscape, args))
                }
                "MOD" => {
                    if args.len() != 2 {
                        return Err("MOD takes exactly two arguments".to_string());
                    }
                    let mut it = args.into_iter();
                    let (a, b) = (it.next().expect("checked"), it.next().expect("checked"));
                    // `mod(k, '2')`: the constant is of the other's type.
                    let a = untyped_operand(a, ArithOp::Rem, &b)?;
                    let b = untyped_operand(b, ArithOp::Rem, &a)?;
                    // Over a NUMERIC or a float it is the `%` operator's
                    // remainder, which carries the scale: the integer node
                    // refused `mod(price, 3)` ("MOD needs integer arguments")
                    // where `price % 3` answered.
                    if integer_typed(&a) && integer_typed(&b) {
                        Ok(Expr::Mod(Box::new(a), Box::new(b)))
                    } else {
                        Ok(Expr::Arith(Box::new(a), ArithOp::Rem, Box::new(b)))
                    }
                }
                // The name of an enum or a domain, which the engine's types
                // do not say (`rql::output_types`).
                "PG_TYPEOF" if matches!(args.as_slice(), [_, Expr::Literal { bytes, .. }] if bytes.starts_with(crate::core::rql::output_types::NAMED.as_bytes())) => {
                    let Some(Expr::Literal { bytes, .. }) = args.last() else { return Err("pg_typeof takes one argument".to_string()) };
                    Ok(Expr::Literal { bytes: bytes[crate::core::rql::output_types::NAMED.len()..].to_vec(), db_type: DbType::STRING })
                }
                // `pg_typeof(x)`: the type `x` is, as PostgreSQL names it.
                "PG_TYPEOF" if args.len() == 1 => {
                    let name = match static_type(&args[0]) {
                        _ if yields_json_text(&args[0]) => "json",
                        DbType::DATETIME if yields_timestamp(&args[0]) => "timestamp without time zone",
                        DbType::DATETIME => "timestamp with time zone",
                        DbType::TIMESTAMP => "timestamp without time zone",
                        // PostgreSQL's full names, as `format_type` gives them.
                        DbType::TIME => "time without time zone",
                        DbType::TIMETZ => "time with time zone",
                        DbType::STRING => declared_text_name(&args[0]),
                        DbType::ARRAY => {
                            let element = match typed_array_element(&args[0]).map(DbType::from_byte) {
                                None => "text",
                                Some(DbType::DATETIME) => "timestamp with time zone",
                                Some(DbType::TIMESTAMP) => "timestamp without time zone",
                                Some(DbType::TIME) => "time without time zone",
                                Some(DbType::TIMETZ) => "time with time zone",
                                Some(DbType::JSONB) => "jsonb",
                                Some(other) => crate::core::value_codec::pg_input_type_name(&other),
                            };
                            return Ok(Expr::Literal { bytes: format!("{element}[]").into_bytes(), db_type: DbType::STRING });
                        }
                        DbType::JSONB => "jsonb",
                        DbType::NULL => "unknown",
                        other => crate::core::value_codec::pg_input_type_name(&other),
                    };
                    Ok(Expr::Literal { bytes: name.as_bytes().to_vec(), db_type: DbType::STRING })
                }
                // `array_cat(a, '{9}')`: the constant is an array of the
                // other's type, and two of them are arrays of text.
                "ARRAY_CAT" if args.len() == 2 && args.iter().any(is_text_constant) => {
                    let mut it = args.into_iter();
                    let (a, b) = (it.next().expect("checked"), it.next().expect("checked"));
                    let of = [&a, &b].into_iter().find_map(typed_array_element);
                    let args = vec![array_constant(a, of)?, array_constant(b, of)?];
                    Ok(Expr::Call(TextFunc::Pg(crate::core::rql::pg_functions::PgFunc::ArrayCat), args))
                }
                "__RDB_MATCHES" if args.len() == 3 => matches_over_array(args, schema),
                _ => {
                    if let Some(found) = crate::core::rql::pg_functions::lookup(&upper_name, args.len()) {
                        let args = crate::core::rql::collated::searched(&upper_name, args, schema)?;
                        let func = found?;
                        return Ok(Expr::Call(TextFunc::Pg(func), with_blanks_kept(func, args)));
                    }
                    if let Some((func, _)) = crate::core::rql::aggregate::ScalarFunc::parse(name) {
                        if !args_text.trim().is_empty() {
                            return Err(format!("{}() takes no arguments", name));
                        }
                        return Ok(Expr::Scalar(func));
                    }
                    Err(format!("function '{}' is not supported yet", name))
                }
            };
        }
    }

    // A column reference, qualified or not.
    let bare = crate::core::rql::lexer_query::column_name(text);
    match schema
        .iter()
        .find(|f| f.name.eq_ignore_ascii_case(bare) && !f.is_deleted)
    {
        Some(field) => Ok(Expr::Column(field.clone())),
        // Reached only once no column answers to the name, so a table that does
        // carry a column called `current_timestamp` still reads its own data.
        None => match keyword_constant(text) {
            Some(expr) => Ok(expr),
            // A predicate as a value, unparenthesised: a CASE arm's
            // `THEN x != ''` (Directus's schema reader over a join). The CASE
            // it means, as for one in parentheses above.
            None if crate::core::search::is_companion(bare.trim_matches('"')) => Err(crate::core::search::UNREADABLE.to_string()),
            None => Err(format!("'{}' is neither a column nor a value", text)),
        },
    }
}

/// Orders two rows by their already-evaluated `ORDER BY` key values.
///
/// `directions` is `(descending, nulls_first)` per key, in significance order.
/// Shared by the single-table expression sort and the join's, so that
/// `ORDER BY <expr>` means one thing: two comparators that disagree about NULL
/// placement produce wrong rows, not slow ones.
///
/// NULL placement defaults to NULLs largest — last ascending, first descending
/// — and an explicit placement sits outside the descending reversal, which is
/// what `NULLS FIRST` on a `DESC` key has to mean.
pub fn compare_key_values(
    a: &[Value],
    b: &[Value],
    directions: &[(bool, Option<bool>)],
) -> std::cmp::Ordering {
    use std::cmp::Ordering;
    // The comparison of the sorts by evaluated keys, which cannot fail.
    crate::core::cancel::must_turn(A_STEP);
    for (i, (descending, nulls_first)) in directions.iter().enumerate() {
        let (Some(av), Some(bv)) = (a.get(i), b.get(i)) else {
            continue;
        };
        let nulls_come_first = nulls_first.unwrap_or(*descending);
        let ord = match (av.is_null(), bv.is_null()) {
            (true, true) => Ordering::Equal,
            (true, false) => {
                if nulls_come_first {
                    Ordering::Less
                } else {
                    Ordering::Greater
                }
            }
            (false, true) => {
                if nulls_come_first {
                    Ordering::Greater
                } else {
                    Ordering::Less
                }
            }
            (false, false) => {
                // Incomparable values keep their existing order rather than
                // panicking the comparator.
                let ord = compare_total(av, bv).unwrap_or(Ordering::Equal);
                if *descending { ord.reverse() } else { ord }
            }
        };
        if ord != Ordering::Equal {
            return ord;
        }
    }
    Ordering::Equal
}

/// The type of a clock keyword that takes a precision in parentheses
/// (`CURRENT_TIME(2)`): the type its bare form already is.
fn clock_keyword_type(name: &str) -> Option<&'static str> {
    match name.trim().to_ascii_uppercase().as_str() {
        "CURRENT_TIMESTAMP" => Some("timestamptz"),
        "LOCALTIMESTAMP" => Some("timestamp"),
        "CURRENT_TIME" => Some("timetz"),
        "LOCALTIME" => Some("time"),
        _ => None,
    }
}

/// The SQL value keywords spelled without parentheses.
///
/// `CURRENT_TIMESTAMP` is a value, not a call, so every path that recognises a
/// function by its `(` misses it: `WHERE next_attempt_at <= CURRENT_TIMESTAMP`
/// reached the predicate tokenizer as the unknown column `CURRENT_TIMESTAMP`
/// while the identical `now()` worked.
///
/// Quoted and qualified names are left alone. PostgreSQL reserves these words,
/// so a column may only be named one of them by quoting it, and `t.x` is always
/// a column of `t` — folding either would replace stored data with the clock.
/// Whether `text` is one of the value keywords written without parentheses
/// (`current_timestamp`, `localtimestamp`, `current_date`, …): a value, never
/// a column, wherever a select list sorts its items into the two.
pub(crate) fn is_value_keyword(text: &str) -> bool {
    keyword_constant(text).is_some()
}

fn keyword_constant(text: &str) -> Option<Expr> {
    let trimmed = text.trim();
    if trimmed.contains('"') || trimmed.contains('.') {
        return None;
    }
    let now = crate::core::rql::aggregate::ScalarFunc::Now;
    match trimmed.to_ascii_uppercase().as_str() {
        // The transaction's start (`crate::core::statement_clock`), as
        // `now()` is.
        "CURRENT_TIMESTAMP" | "TRANSACTION_TIMESTAMP" => Some(Expr::Scalar(now)),
        // The same instant as a `timestamp` (without time zone): shown with
        // no offset (`yields_timestamp`).
        "LOCALTIMESTAMP" => Some(Expr::Cast(Box::new(Expr::Scalar(now)), DbType::TIMESTAMP)),
        // The transaction's date, a `date`: as the bare midnight timestamp it
        // is evaluated as, `SELECT current_date` showed `… 00:00:00+00` and
        // was described as a timestamptz, and `(SELECT current_date) + 1`
        // was refused. (`date_operand` casts it the same way inside
        // arithmetic; this cast is that one, made everywhere.)
        "CURRENT_DATE" => Some(Expr::Cast(
            Box::new(Expr::Scalar(crate::core::rql::aggregate::ScalarFunc::CurrentDate)),
            DbType::DATE,
        )),
        // The transaction's instant's time of day, with its zone (UTC here)
        // and without: `timetz` and `time`, cast from the instant as
        // `localtimestamp` is.
        "CURRENT_TIME" => Some(Expr::Cast(Box::new(Expr::Scalar(now)), DbType::TIMETZ)),
        "LOCALTIME" => Some(Expr::Cast(Box::new(Expr::Scalar(now)), DbType::TIME)),
        _ => None,
    }
}

/// `CASE WHEN <cond> THEN <expr> [WHEN …] [ELSE <expr>] END`
/// A CASE arm's value: a condition there (`n > 1`, `n IN (1, 2)`, `a IS
/// NULL`) is the boolean it yields (Directus's schema reader: `THEN
/// pg_get_serial_sequence(…) != ''`), read as the CASE it means; anything
/// else, an expression.
fn arm_value(text: &str, schema: &[SchemaField]) -> Result<Expr, String> {
    let t = text.trim();
    if (top_level_comparison(t) || is_predicate(t)) && !crate::core::sql_scan::starts_with_keyword(t, "CASE") {
        return parse(&format!("CASE WHEN {t} THEN TRUE WHEN NOT ({t}) THEN FALSE END"), schema);
    }
    parse(text, schema)
}

/// Whether `negated` is `NOT (cond)`, letter for letter.
fn is_negation_of(negated: &str, cond: &str) -> bool {
    negated.len() > 3
        && negated.as_bytes()[..3].eq_ignore_ascii_case(b"NOT")
        && negated[3..].trim_start().strip_prefix('(').and_then(|rest| rest.strip_suffix(')')).is_some_and(|inner| inner.trim() == cond)
}

fn parse_case(text: &str, schema: &[SchemaField]) -> Result<Expr, String> {
    crate::core::stack_limit::check()?;
    let end = case_block_end(text).ok_or_else(|| "CASE has no END".to_string())?;
    if text[end..].trim() != "" {
        return Err("trailing text after END".to_string());
    }
    let end_at = end - "END".len();

    // The block's own keywords are the ones one level in. A nested block's
    // sit deeper, so an inner `END` or `WHEN` no longer ends or splits this
    // one — the first `END` anywhere used to be taken as this block's.
    let keywords: Vec<(usize, usize, &str)> = Nesting::of(text)
        .keywords
        .into_iter()
        .filter(|(s, _, d)| *d == 1 && *s > 0 && *s < end_at)
        .map(|(s, e, _)| (s, e, &text[s..e]))
        .filter(|(_, _, w)| ["WHEN", "THEN", "ELSE"].iter().any(|k| w.eq_ignore_ascii_case(k)))
        .collect();

    // A `CASE <expr> WHEN …` compares against a value; only the searched form
    // is supported, and the difference is worth an explicit error.
    let Some(&(first_when, _, first)) = keywords.first() else {
        return Err("CASE has no WHEN".to_string());
    };
    if !first.eq_ignore_ascii_case("WHEN") {
        return Err("CASE has no WHEN".to_string());
    }
    // The simple form, `CASE x WHEN v THEN …`: each arm is `x = v`, so a
    // NULL `x` takes no arm, as in PostgreSQL. `x` is written once per arm;
    // one that is another value at each call is computed for the first alone
    // (`compared_once`, below).
    let subject = text[4..first_when].trim();
    let subject = (!subject.is_empty()).then_some(subject);

    // `CASE WHEN c THEN TRUE WHEN NOT (c) THEN FALSE END`, which a predicate
    // in parentheses is read as: `c` is read once. Read for each arm, one in
    // another took twice the work at every level.
    if subject.is_none()
        && let [(_, c_at, _), (c_end, t_at, then), (t_end, n_at, when), (n_end, f_at, then_too)] = keywords.as_slice()
        && then.eq_ignore_ascii_case("THEN")
        && when.eq_ignore_ascii_case("WHEN")
        && then_too.eq_ignore_ascii_case("THEN")
        && text[*t_at..*t_end].trim().eq_ignore_ascii_case("TRUE")
        && text[*f_at..end_at].trim().eq_ignore_ascii_case("FALSE")
        && is_negation_of(text[*n_at..*n_end].trim(), text[*c_at..*c_end].trim())
    {
        return Ok(Expr::Truth(Box::new(parse_cond(&text[*c_at..*c_end], schema)?)));
    }

    let mut whens: Vec<(Cond, Expr)> = Vec::new();
    let mut otherwise: Option<Box<Expr>> = None;
    // Where each arm's text ends: at the next keyword, or at the block's END.
    let until = |k: usize| keywords.get(k + 1).map(|(s, _, _)| *s).unwrap_or(end_at);
    let mut k = 0usize;
    while k < keywords.len() {
        let (_, after, word) = keywords[k];
        if word.eq_ignore_ascii_case("ELSE") {
            if k + 1 != keywords.len() {
                return Err("CASE has text after its ELSE that is not part of it".to_string());
            }
            otherwise = Some(Box::new(arm_value(&text[after..end_at], schema)?));
            break;
        }
        if !word.eq_ignore_ascii_case("WHEN") {
            return Err(format!("CASE has a {} where a WHEN belongs", word.to_ascii_uppercase()));
        }
        let Some(&(then_at, then_end, then)) = keywords.get(k + 1) else {
            return Err("CASE WHEN has no THEN".to_string());
        };
        if !then.eq_ignore_ascii_case("THEN") {
            return Err("CASE WHEN has no THEN".to_string());
        }
        let condition = match subject {
            None => parse_cond(&text[after..then_at], schema)?,
            Some(subject) => {
                Cond::Cmp(parse_condition(&format!("({subject}) = ({})", text[after..then_at].trim()), schema)?)
            }
        };
        whens.push((condition, arm_value(&text[then_end..until(k + 1)], schema)?));
        k += 2;
    }
    if let Some(subject) = subject.filter(|s| answers_anew(s)) {
        let comparisons = whens.iter_mut().filter_map(|(c, _)| if let Cond::Cmp(c) = c { Some(c) } else { None }).collect();
        compared_once(text, subject, comparisons, schema);
    }

    infinite_literals(
        &mut whens.iter_mut().map(|(_, e)| e).chain(otherwise.iter_mut().map(|b| b.as_mut())).collect::<Vec<_>>(),
    );
    numeric_literals(
        &mut whens.iter_mut().map(|(_, e)| e).chain(otherwise.iter_mut().map(|b| b.as_mut())).collect::<Vec<_>>(),
    );
    check_branch_types("CASE", otherwise.iter().map(|b| b.as_ref()).chain(whens.iter().map(|(_, e)| e)))?;
    // The `ELSE` first: PostgreSQL resolves a `CASE`'s type with its default
    // result ahead of the `THEN`s, so `CASE … THEN a ELSE t END` is text.
    blank_pad_text_branches(otherwise.iter_mut().map(|b| b.as_mut()).chain(whens.iter_mut().map(|(_, e)| e)));
    // `CASE WHEN c THEN true WHEN NOT (c) THEN false END`: the truth of `c`,
    // evaluated once (see `Expr::Truth`).
    if otherwise.is_none()
        && let [(first, Expr::Literal { bytes: t, db_type: DbType::BOOL }), (Cond::Not(negated), Expr::Literal { bytes: f, db_type: DbType::BOOL })] =
            whens.as_slice()
        && t.as_slice() == [1]
        && f.as_slice() == [0]
        && format!("{first:?}") == format!("{negated:?}")
    {
        let (first, _) = whens.swap_remove(0);
        return Ok(Expr::Truth(Box::new(first)));
    }
    Ok(Expr::Case { whens, otherwise })
}

/// Parses a single comparison — `a = b`, `a < b`, `a IS NULL`.
///
/// Public because a join's `ON` may be a comparison the predicate tokenizer
/// cannot read (`||`, `replace()`, a cast), and the join then evaluates it here
/// instead of refusing the statement.
/// Parses a boolean condition: comparisons joined by `AND`/`OR`, with
/// parentheses for grouping. `OR` binds loosest, so it is split first.
pub fn parse_cond(text: &str, schema: &[SchemaField]) -> Result<Cond, String> {
    crate::core::stack_limit::check()?;
    let _reading = crate::core::cancel::expression_read(text.len())?;
    crate::core::cancel::part_read(text.len());
    let text = text.trim();
    // `s ~ 'x'`, `!~`, `~*`, `!~*`: the `regexp_like` calls they mean, as a
    // WHERE lowers them; the condition grammar reads no `~`.
    let lowered;
    let text = if text.contains('~') {
        lowered = crate::core::rql::check::lower_regex_operators(text, crate::core::rql::check::REGEXP_OPERATOR);
        lowered.as_str()
    } else {
        text
    };
    // A wholly parenthesised group is just the group.
    if text.starts_with('(') {
        if let Some(close) = matching_paren(text, 0) {
            if close == text.len() - 1 {
                return parse_cond(&text[1..close], schema);
            }
        }
    }
    if let Some(bracketed) = case_blocks_in_parentheses(text) {
        return parse_cond(&bracketed, schema);
    }
    if let Some(parts) = split_on_keyword(text, "OR") {
        let mut out = Vec::with_capacity(parts.len());
        for part in parts {
            out.push(parse_cond(&part, schema)?);
        }
        return Ok(Cond::Or(out));
    }
    if let Some(parts) = split_on_keyword(text, "AND") {
        let mut out = Vec::with_capacity(parts.len());
        for part in parts {
            out.push(parse_cond(&part, schema)?);
        }
        return Ok(Cond::And(out));
    }
    // `NOT` is refused rather than folded to two-valued logic: comparisons
    // with NULL evaluate to false here, and negating that false would take a
    // branch PostgreSQL's three-valued NOT would not. An error is honest; a
    // plausible wrong branch is not.
    // `NOT` is SQL's three-valued one (`Cond::Not`): negating a two-valued
    // FALSE would take a branch PostgreSQL's NOT does not.
    if text.len() > 4 && text.as_bytes()[..4].eq_ignore_ascii_case(b"NOT ") {
        return Ok(Cond::Not(Box::new(parse_cond(&text[4..], schema)?)));
    }
    if text.len() > 4 && text.as_bytes()[..3].eq_ignore_ascii_case(b"NOT") && text.as_bytes()[3] == b'(' {
        return Ok(Cond::Not(Box::new(parse_cond(&text[3..], schema)?)));
    }
    if let Some(grouped) = tested_condition(text) {
        return parse_cond(&grouped, schema);
    }
    // A row comparison, `(a, b) < (c, d)`, as the comparisons it means,
    // which the WHERE path already spells out this way.
    if text.contains(',') {
        if let Ok(expanded) = crate::core::tokenizer::predicate_rewrite::expand_row_value_comparisons(text) {
            if expanded.trim() != text {
                return parse_cond(&expanded, schema);
            }
        }
    }
    if let Some(cond) = quantified_condition(text, schema)? {
        return Ok(cond);
    }
    if let Some(cond) = jsonb_condition(text, schema)? {
        return Ok(cond);
    }
    if let Some(cond) = similar_condition(text, schema)? {
        return Ok(cond);
    }
    if let Some(cond) = like_condition(text, schema)? {
        return Ok(cond);
    }
    if let Some(cond) = distinct_condition(text, schema)? {
        return Ok(cond);
    }
    if let Some(cond) = in_or_between(text, schema)? {
        return Ok(cond);
    }
    // What it read `text` as when it is no comparison is not read again: a
    // condition in a condition took twice the work at every level.
    let mut whole = None;
    match read_condition(text, schema, &mut whole) {
        Ok(condition) => Ok(Cond::Cmp(condition)),
        Err(e) => whole.unwrap_or_else(|| parse(text, schema)).ok().and_then(bare_boolean).map(Cond::Cmp).ok_or(e),
    }
}

/// `a LIKE 'x%' IS NULL` as `(a LIKE 'x%') IS NULL`: `LIKE`, `IN` and
/// `BETWEEN` bind tighter than `IS`, whose operand is the whole of them. Read
/// from the left, `b BETWEEN 0 AND 5 IS NULL` had `5 IS NULL` for its upper
/// bound, and answered FALSE for every row. `None` for any other text.
fn tested_condition(text: &str) -> Option<String> {
    use crate::core::rql::join::find_keyword;
    let mut at = None;
    let mut from = 0;
    while let Some(found) = find_keyword(text, "IS", from) {
        at = Some(found);
        from = found + 2;
    }
    let at = at?;
    let words: Vec<String> = text[at + 2..].split_whitespace().map(str::to_ascii_uppercase).collect();
    let truth = match words.as_slice() {
        [truth] => truth,
        [not, truth] if not == "NOT" => truth,
        _ => return None,
    };
    if !matches!(truth.as_str(), "NULL" | "TRUE" | "FALSE" | "UNKNOWN") {
        return None;
    }
    let before = text[..at].trim();
    ["LIKE", "ILIKE", "SIMILAR", "IN", "BETWEEN"]
        .iter()
        .any(|word| find_keyword(before, word, 0).is_some_and(|p| p > 0))
        .then(|| format!("({before}) {}", &text[at..]))
}

/// How many times `keyword` stands at the top level of `text`.
fn count_keyword(text: &str, keyword: &str) -> usize {
    let mut n = 0;
    let mut from = 0;
    while let Some(at) = crate::core::rql::join::find_keyword(text, keyword, from) {
        n += 1;
        from = at + keyword.len();
    }
    n
}

/// `x [NOT] IN (a, b, …)` and `x [NOT] BETWEEN a AND b`, as the comparisons
/// they are: `x = a OR x = b`, `x >= a AND x <= b`, a NOT around either. Under
/// SQL's three values that is PostgreSQL's answer, NULLs included (`2 IN (1,
/// NULL)` and `2 NOT IN (1, NULL)` are both UNKNOWN). Each comparison is read
/// by [`parse_condition`], so it is coerced as `=` coerces. `None` when `text`
/// is neither.
fn in_or_between(text: &str, schema: &[SchemaField]) -> Result<Option<Cond>, String> {
    use crate::core::rql::join::find_keyword;
    let negated_left = |left: &str| -> (String, bool) {
        let left = left.trim_end();
        match left.len().checked_sub(3).and_then(|i| left.get(i..).map(|tail| (i, tail))) {
            Some((i, tail)) if tail.eq_ignore_ascii_case("NOT") && left[..i].ends_with(char::is_whitespace) => {
                (left[..i].trim().to_string(), true)
            }
            _ => (left.trim().to_string(), false),
        }
    };
    let wrap = |cond: Cond, negated: bool| if negated { Cond::Not(Box::new(cond)) } else { cond };
    if let Some(at) = find_keyword(text, "IN", 0) {
        let rest = text[at + 2..].trim();
        if rest.starts_with('(') && matching_paren(rest, 0) == Some(rest.len() - 1) {
            let (left, negated) = negated_left(&text[..at]);
            if left.is_empty() {
                return Ok(None);
            }
            let inside = rest[1..rest.len() - 1].trim();
            if crate::core::sql_scan::starts_with_keyword(inside, "SELECT") {
                return Err(format!("condition '{}' with IN (SELECT …) is not supported here yet", text));
            }
            let items = crate::core::rql::lexer_ct::split_definitions(inside);
            // `IN ()` is what a subquery that found nothing leaves: never
            // true, and `NOT IN ()` always, whatever the operand.
            if items.iter().all(|i| i.trim().is_empty()) {
                let constant = if negated { "1 = 1" } else { "1 = 0" };
                return Ok(Some(Cond::Cmp(parse_condition(constant, schema)?)));
            }
            let left = match literal_in_mixed_numbers(&left, &items, schema) {
                Some(cast) => format!("{left}::{cast}"),
                None => left,
            };
            if answers_anew(&left) || items.iter().any(|item| answers_anew(item)) {
                if let Some(any) = in_computed_once(text, &left, &items, schema)? {
                    return Ok(Some(wrap(any, negated)));
                }
            }
            let mut parts = Vec::with_capacity(items.len());
            let texts = listed_texts(&left, &items, schema);
            for (item, text) in items.iter().zip(texts) {
                let compared = match text {
                    Some(text) => format!("{} = ({})::{text}", left, item.trim()),
                    None => format!("{} = {}", left, item.trim()),
                };
                parts.push(Cond::Cmp(parse_condition(&compared, schema)?));
            }
            let any = if parts.len() == 1 { parts.pop().expect("one") } else { Cond::Or(parts) };
            return Ok(Some(wrap(any, negated)));
        }
    }
    if let Some(at) = find_keyword(text, "BETWEEN", 0) {
        let (left, negated) = negated_left(&text[..at]);
        let rest = text[at + "BETWEEN".len()..].trim();
        if rest.len() > 9 && rest.as_bytes()[..9].eq_ignore_ascii_case(b"SYMMETRIC") {
            return Err(format!("condition '{}' with BETWEEN SYMMETRIC is not supported here yet", text));
        }
        let rest = match rest.get(..10) {
            Some(head) if head.eq_ignore_ascii_case("ASYMMETRIC") => rest[10..].trim(),
            _ => rest,
        };
        let Some(and) = find_keyword(rest, "AND", 0) else {
            return Err(format!("condition '{}' has BETWEEN without AND", text));
        };
        let (low, high) = (rest[..and].trim(), rest[and + 3..].trim());
        if left.is_empty() || low.is_empty() || high.is_empty() {
            return Err(format!("condition '{}' is not a whole BETWEEN", text));
        }
        let both = Cond::And(vec![
            Cond::Cmp(parse_condition(&format!("{} >= {}", left, low), schema)?),
            Cond::Cmp(parse_condition(&format!("{} <= {}", left, high), schema)?),
        ]);
        return Ok(Some(wrap(both, negated)));
    }
    Ok(None)
}

/// The type a quoted literal is read as before `IN` a list of numbers of
/// more than one type: the widest of them, which PostgreSQL gives the whole
/// list. Read as each item's own type, `'1.50' IN (1.5, 2)` was refused for
/// the 2: `invalid input syntax for type integer`. `None` when the list has
/// one type (each comparison then gives it), or anything whose type is not
/// certain.
fn literal_in_mixed_numbers(left: &str, items: &[String], schema: &[SchemaField]) -> Option<&'static str> {
    if items.len() < 2 || !matches!(parse(left, schema), Ok(Expr::Literal { db_type: DbType::STRING, .. })) {
        return None;
    }
    let (mut narrowest, mut widest) = (u8::MAX, 0);
    for item in items {
        let item = parse(item.trim(), schema).ok()?;
        // An untyped item takes the list's type too.
        if matches!(item, Expr::Null | Expr::Literal { db_type: DbType::STRING, .. }) {
            continue;
        }
        let rank = match static_type(&item) {
            _ if !certain_type(&item) => return None,
            DbType::I8 | DbType::I16 | DbType::I32 => 1,
            DbType::I64 => 2,
            DbType::DECIMAL => 3,
            DbType::F32 | DbType::F64 => 4,
            _ => return None,
        };
        (narrowest, widest) = (narrowest.min(rank), widest.max(rank));
    }
    (narrowest < widest).then(|| match widest {
        2 => "bigint",
        3 => "numeric",
        _ => "float8",
    })
}

/// A boolean value standing alone where a condition is expected — `CASE WHEN
/// flag`, `FILTER (WHERE flag)`, `flag AND n > 1` — is its comparison with
/// TRUE, which keeps its NULL (UNKNOWN), as PostgreSQL reads it.
///
/// Here and not in [`parse_condition`]: that one is also asked "is this
/// select item a comparison?" (`join::comparison_value`), and a bare boolean
/// column answering yes there became a computed item, so `SELECT id,
/// is_active` lost the column. Everything that calls `parse_cond` wants a
/// condition, so the reading is safe here.
/// `x op ANY (ARRAY[…])`, `SOME`, `ALL`, also over an array literal
/// `'{…}'`: the comparison with each element, joined by OR for ANY and by AND
/// for ALL, whose three values are exactly the quantifiers' (TRUE if any
/// holds, else UNKNOWN if any is unknown, else FALSE). Over no elements ANY
/// is FALSE and ALL is TRUE, whatever `x` is. A subquery is not this one's
/// (`subquery::quantified_predicate`).
fn quantified_condition(text: &str, schema: &[SchemaField]) -> Result<Option<Cond>, String> {
    use crate::core::rql::join::find_keyword;
    let found = ["ANY", "SOME", "ALL"]
        .into_iter()
        .filter_map(|kw| find_keyword(text, kw, 0).map(|at| (at, kw)))
        .filter(|(at, kw)| text[at + kw.len()..].trim_start().starts_with('('))
        .min_by_key(|(at, _)| *at);
    let Some((at, kw)) = found else {
        return Ok(None);
    };
    let head = text[..at].trim_end();
    let Some(op) = ["<=", ">=", "<>", "!=", "=", "<", ">"].into_iter().find(|op| head.ends_with(op)) else {
        return Ok(None);
    };
    let left = head[..head.len() - op.len()].trim();
    let arg = text[at + kw.len()..].trim();
    let Some(close) = matching_paren(arg, 0) else {
        return Ok(None);
    };
    if left.is_empty() || close != arg.len() - 1 {
        return Ok(None);
    }
    let inner = arg[1..close].trim();
    // What each element is cast to, where the comparison would not read it so.
    let mut element_type: Option<String> = None;
    let elements: Vec<String> = if inner.len() > 5 && inner.as_bytes()[..5].eq_ignore_ascii_case(b"ARRAY") && inner[5..].trim_start().starts_with('[') {
        let list = inner[5..].trim_start();
        if !list.ends_with(']') {
            return Ok(None);
        }
        let body = &list[1..list.len() - 1];
        if body.trim().is_empty() {
            Vec::new()
        } else {
            let elements: Vec<String> = split_top_level_commas(body).into_iter().map(|e| e.trim().to_string()).collect();
            element_type = elements_text(left, &elements, schema).map(str::to_string);
            elements
        }
    } else if inner.starts_with('\'') {
        // Its array cast says what the elements are read as beside the left
        // side already.
        let end = crate::core::sql_scan::quoted_end(inner.as_bytes(), 0, b'\'');
        let cast = inner[end..].trim();
        let literal = if cast.starts_with("::") && cast.ends_with("[]") { &inner[..end] } else { inner };
        // Of a string type: a `character(n)` beside a `character varying` is
        // compared without either's blanks, a `text` with its own.
        let named = cast.strip_prefix("::").and_then(|c| c.strip_suffix("[]")).map(str::trim).unwrap_or("");
        element_type = match crate::core::rql::type_modifier::parse_text_typmod(named) {
            Some(Ok(crate::core::rql::type_modifier::TextTypmod::Bpchar(_))) => Some(named.to_string()),
            _ if named.eq_ignore_ascii_case("text") && parse(left, schema).is_ok_and(|e| yields_bpchar(&e)) => {
                Some("text".to_string())
            }
            _ => None,
        };
        match crate::core::tokenizer::predicate_rewrite::pg_array_elements(literal) {
            Some(elements) => elements,
            None => return Ok(None),
        }
    } else {
        // An array the row computes (`5 = ANY(tags)`): compared element by
        // element as each row is read (`PgFunc::QuantifiedCmp`). Refused as
        // "unsupported keyword 'ANY'" before.
        let mut array = parse(inner, schema)?;
        if static_type(&array) != DbType::ARRAY {
            return Ok(None);
        }
        let mut left = parse(left, schema)?;
        crate::core::rql::collated::on_keys_of_array(&mut left, &mut array, schema)?;
        return Ok(Some(compared_with_array(left, op, array, kw == "ALL")));
    };
    let any = kw != "ALL";
    if elements.is_empty() {
        let truth = Expr::Literal { bytes: vec![1], db_type: DbType::BOOL };
        return Ok(Some(Cond::Cmp(Condition {
            left: Box::new(truth),
            cmp: Cmp::Eq,
            right: Some(Box::new(Expr::Literal { bytes: vec![u8::from(!any)], db_type: DbType::BOOL })),
            wide: Default::default(),
        })));
    }
    let mut parts = Vec::with_capacity(elements.len());
    for element in &elements {
        let compared = match &element_type {
            Some(ty) => format!("({left}) {op} (({element})::{ty})"),
            None => format!("({left}) {op} ({element})"),
        };
        parts.push(Cond::Cmp(parse_condition(&compared, schema)?));
    }
    Ok(Some(if any { Cond::Or(parts) } else { Cond::And(parts) }))
}

/// `left op ANY (array)`, or `ALL`, compared element by element as each row
/// is read, `left` computed once.
fn compared_with_array(left: Expr, op: &str, array: Expr, all: bool) -> Cond {
    let tag = |t: &str| Expr::Literal { bytes: t.as_bytes().to_vec(), db_type: DbType::STRING };
    let call = Expr::Call(
        TextFunc::Pg(crate::core::rql::pg_functions::PgFunc::QuantifiedCmp),
        vec![left, array, tag(op), tag(if all { "ALL" } else { "ANY" })],
    );
    Cond::Cmp(Condition {
        left: Box::new(call),
        cmp: Cmp::Eq,
        right: Some(Box::new(Expr::Literal { bytes: vec![1], db_type: DbType::BOOL })),
        wide: Default::default(),
    })
}

/// Whether `text` calls a function whose every call is another value, or has
/// an effect of its own: `nextval('s')`, `random()`.
pub(crate) fn answers_anew(text: &str) -> bool {
    crate::core::rql::generated::moves_a_sequence(text) || crate::core::rql::replicated_values::calls_volatile(text)
}

/// The comparisons of `subject` that `text`, a simple `CASE` or an `IN`
/// list, is read as, made to compute `subject` for the first of them alone:
/// `CASE nextval('s') WHEN 1 … WHEN 2 …` drew a number per arm, and took the
/// `ELSE` for a value an arm named. They are evaluated in this order, each
/// only after the one before it.
fn compared_once(text: &str, subject: &str, mut comparisons: Vec<&mut Condition>, schema: &[SchemaField]) {
    use crate::core::rql::pg_functions::PgFunc;
    use std::hash::{Hash, Hasher};
    let Ok(read) = parse(subject, schema) else { return };
    // A comparison that changed its left side (a padded text) reads its own.
    let shape = format!("{read:?}");
    if comparisons.len() < 2 || comparisons.iter().any(|c| format!("{:?}", c.left) != shape) {
        return;
    }
    // By the text, so that the same text read twice is the same expression
    // (`Expr::Truth`). No text holds itself, so no nested one shares it.
    let mut hasher = std::collections::hash_map::DefaultHasher::new();
    text.hash(&mut hasher);
    let number = Expr::Literal { bytes: (hasher.finish() as i64).to_le_bytes().to_vec(), db_type: DbType::I64 };
    let ty = if yields_timestamp(&read) { DbType::TIMESTAMP } else { static_type(&read) };
    let again = vec![number.clone(), Expr::Cast(Box::new(Expr::Null), ty)];
    for (i, comparison) in comparisons.iter_mut().enumerate() {
        *comparison.left = if i == 0 {
            Expr::Call(TextFunc::Pg(PgFunc::Kept), vec![number.clone(), read.clone()])
        } else {
            Expr::Call(TextFunc::Pg(PgFunc::KeptAgain), again.clone())
        };
    }
}

/// `x IN (a, b, …)` where `x` or an item is another value at each call:
/// `nextval('s') IN (7, 8)`, `random() IN (0, 1)`. As a comparison per item
/// `x` was computed for each of them, and an item after the first match not
/// at all. As PostgreSQL reads it: the items that name no column are one
/// array, `x = ANY (ARRAY[a, b, …])`, when there are two or more, and every
/// other is a comparison of its own, which computes `x` for itself. `None`
/// when each item is such a comparison.
fn in_computed_once(text: &str, left: &str, items: &[String], schema: &[SchemaField]) -> Result<Option<Cond>, String> {
    let names_column = |item: &String| parse(item, schema).is_ok_and(|e| !columns_of(&e).is_empty());
    let (own, listed): (Vec<String>, Vec<String>) = items.iter().cloned().partition(names_column);
    if listed.len() < 2 {
        return Ok(None);
    }
    let compared = |items: &[String]| -> Result<Vec<Condition>, String> {
        items.iter().map(|item| parse_condition(&format!("{} = {}", left, item.trim()), schema)).collect()
    };
    let mut parts = Vec::with_capacity(own.len() + 1);
    match in_number_array(left, &listed, schema) {
        Some(any) => parts.push(any),
        None => {
            let mut comparisons = compared(&listed)?;
            if answers_anew(left) {
                compared_once(text, left, comparisons.iter_mut().collect(), schema);
            }
            parts.extend(comparisons.into_iter().map(Cond::Cmp));
        }
    }
    parts.extend(compared(&own)?.into_iter().map(Cond::Cmp));
    Ok(Some(if parts.len() == 1 { parts.pop().expect("one") } else { Cond::Or(parts) }))
}

/// `left = ANY (ARRAY[items])` over numbers. `None` for any other list.
fn in_number_array(left: &str, items: &[String], schema: &[SchemaField]) -> Option<Cond> {
    let number = |e: &Expr| {
        matches!(e, Expr::Null)
            || matches!(static_type(e), DbType::I16 | DbType::I32 | DbType::I64 | DbType::DECIMAL | DbType::F32 | DbType::F64)
    };
    let value = parse(left, schema).ok().filter(|e| number(e))?;
    let items_read = items.iter().map(|item| parse(item, schema).ok().filter(|e| number(e))).collect::<Option<Vec<Expr>>>()?;
    // One type for the array, as the list has: the widest of its items'.
    let any = |types: &[DbType]| items_read.iter().any(|e| !matches!(e, Expr::Null) && types.contains(&static_type(e)));
    let cast = if any(&[DbType::F32, DbType::F64]) {
        "::float8"
    } else if any(&[DbType::DECIMAL]) {
        "::numeric"
    } else {
        ""
    };
    let elements: Vec<String> = items.iter().map(|item| format!("({}){cast}", item.trim())).collect();
    let array = parse(&format!("ARRAY[{}]", elements.join(", ")), schema).ok()?;
    Some(compared_with_array(value, "=", array, false))
}

/// `doc @> x`, `x <@ doc` and `doc ? 'k'` as conditions: the evaluator's
/// containment and key test (`jsonb::contains`, `jsonb::key_exists`), which
/// only the WHERE path read before. A literal side is read as a document.
fn jsonb_condition(text: &str, schema: &[SchemaField]) -> Result<Option<Cond>, String> {
    let nesting = Nesting::of(text);
    let bytes = text.as_bytes();
    let found = (0..bytes.len()).find_map(|i| {
        if !nesting.top_level(i) {
            return None;
        }
        match (bytes[i], bytes.get(i + 1)) {
            (b'@', Some(b'>')) => Some((i, 2, false)),
            (b'<', Some(b'@')) => Some((i, 2, true)),
            (b'?', next) if !matches!(next, Some(b'|' | b'&')) => Some((i, 1, false)),
            _ => None,
        }
    });
    let Some((at, len, swapped)) = found else {
        return Ok(None);
    };
    let (left, right) = (text[..at].trim(), text[at + len..].trim());
    if left.is_empty() || right.is_empty() {
        return Ok(None);
    }
    let (left, right) = (parse(left, schema)?, parse(right, schema)?);
    // A range's containment, not a document's: the expression the select
    // list reads (`structural`), as a bare boolean. `NOT (int4range(a, b)
    // @> 3)` was "invalid input syntax for type json".
    if crate::core::rql::pg_functions::is_range(&static_type(&left))
        || crate::core::rql::pg_functions::is_range(&static_type(&right))
    {
        return Ok(None);
    }
    // An array's containment (`ia @> ARRAY[3]`), likewise the select list's
    // expression: read as documents, the elements were no JSON.
    if len == 2 && (static_type(&left) == DbType::ARRAY || static_type(&right) == DbType::ARRAY) {
        return Ok(parse(text, schema).ok().and_then(bare_boolean).map(Cond::Cmp));
    }
    let call = if len == 1 {
        Expr::Call(TextFunc::JsonbHasKey, vec![left, right])
    } else if swapped {
        Expr::Call(TextFunc::JsonbContains, vec![right, left])
    } else {
        Expr::Call(TextFunc::JsonbContains, vec![left, right])
    };
    Ok(Some(Cond::Cmp(Condition {
        left: Box::new(call),
        cmp: Cmp::Eq,
        right: Some(Box::new(Expr::Literal { bytes: vec![1], db_type: DbType::BOOL })),
        wide: Default::default(),
    })))
}

/// Splits on the commas outside quotes, parentheses and brackets.
fn split_top_level_commas(text: &str) -> Vec<&str> {
    let bytes = text.as_bytes();
    let (mut depth, mut quote, mut start) = (0i32, None::<u8>, 0usize);
    let mut out = Vec::new();
    for (i, &c) in bytes.iter().enumerate() {
        match quote {
            Some(q) if c == q => quote = None,
            Some(_) => {}
            None => match c {
                b'\'' | b'"' => quote = Some(c),
                b'(' | b'[' => depth += 1,
                b')' | b']' => depth -= 1,
                b',' if depth == 0 => {
                    out.push(&text[start..i]);
                    start = i + 1;
                }
                _ => {}
            },
        }
    }
    out.push(&text[start..]);
    out
}

/// `x [NOT] SIMILAR TO p [ESCAPE e]` as a condition, as PostgreSQL runs it:
/// `x ~ similar_to_escape(p [, e])`. A WHERE answers it with its own matcher;
/// an aggregate's FILTER, a CASE or a join's condition refused it ("is not a
/// comparison").
fn similar_condition(text: &str, schema: &[SchemaField]) -> Result<Option<Cond>, String> {
    use crate::core::rql::join::find_keyword;
    let Some(at) = find_keyword(text, "SIMILAR", 0) else { return Ok(None) };
    let rest = &text[at + 7..];
    let Some(to) = find_keyword(rest, "TO", 0).filter(|to| rest[..*to].trim().is_empty()) else { return Ok(None) };
    let rest = &rest[to + 2..];
    let mut left = text[..at].trim_end();
    let negated = left.len() > 4
        && left.as_bytes()[left.len() - 3..].eq_ignore_ascii_case(b"NOT")
        && left.as_bytes()[left.len() - 4].is_ascii_whitespace();
    if negated {
        left = left[..left.len() - 3].trim_end();
    }
    let (pattern_text, escape) = match find_keyword(rest, "ESCAPE", 0) {
        Some(e) => (&rest[..e], Some(rest[e + 6..].trim())),
        None => (rest, None),
    };
    if left.is_empty() || pattern_text.trim().is_empty() {
        return Ok(None);
    }
    let mut args = vec![parse(pattern_text, schema)?];
    if let Some(escape) = escape {
        args.push(parse(escape, schema)?);
    }
    let mut left = parse(left, schema)?;
    if crate::core::rql::collated::strength_of(&left, schema).is_some() {
        // A constant pattern is matched as LIKE matches one, both sides on
        // their keys, as in a WHERE; one with an escape in it may mean
        // another thing in lower case.
        if !matches!(&args[0], Expr::Literal { bytes, db_type: DbType::STRING } if !bytes.contains(&b'\\')) {
            return Err("nondeterministic collations are not supported for regular expressions".to_string());
        }
        crate::core::rql::collated::on_keys(&mut left, &mut args[0], schema)?;
    }
    let call = Expr::Call(TextFunc::RegexpLike, vec![left, Expr::Call(TextFunc::SimilarToEscape, args)]);
    let cond = Cond::Cmp(Condition {
        left: Box::new(call),
        cmp: Cmp::Eq,
        right: Some(Box::new(Expr::Literal { bytes: vec![1], db_type: DbType::BOOL })),
        wide: Default::default(),
    });
    Ok(Some(if negated { Cond::Not(Box::new(cond)) } else { cond }))
}

/// `x [NOT] LIKE p [ESCAPE e]` and `x [NOT] ILIKE p …` as a condition,
/// which the WHERE path answers with its own matcher and nothing else read:
/// in a select list, a `CASE WHEN` or a join's condition the whole item was
/// refused as an unknown column. Any other escape than the default backslash
/// is rewritten into it.
fn like_condition(text: &str, schema: &[SchemaField]) -> Result<Option<Cond>, String> {
    use crate::core::rql::join::find_keyword;
    let found = [("LIKE", TextFunc::Like), ("ILIKE", TextFunc::ILike)]
        .into_iter()
        .filter_map(|(kw, func)| find_keyword(text, kw, 0).map(|at| (at, kw.len(), func)))
        .min_by_key(|(at, ..)| *at);
    let Some((at, len, func)) = found else {
        return Ok(None);
    };
    let mut left = text[..at].trim_end();
    let negated = left.len() > 4
        && left.as_bytes()[left.len() - 3..].eq_ignore_ascii_case(b"NOT")
        && left.as_bytes()[left.len() - 4].is_ascii_whitespace();
    if negated {
        left = left[..left.len() - 3].trim_end();
    }
    let rest = &text[at + len..];
    let (pattern_text, escape) = match find_keyword(rest, "ESCAPE", 0) {
        Some(e) => (&rest[..e], Some(rest[e + 6..].trim())),
        None => (rest, None),
    };
    if left.is_empty() || pattern_text.trim().is_empty() {
        return Ok(None);
    }
    let mut pattern = parse(pattern_text, schema)?;
    if let Some(escape) = escape {
        let Expr::Literal { bytes, db_type: DbType::STRING } = &pattern else {
            return Err("LIKE … ESCAPE is supported only over a constant pattern".to_string());
        };
        let Ok(Expr::Literal { bytes: esc, db_type: DbType::STRING }) = parse(escape, schema) else {
            return Err("ESCAPE needs a quoted string".to_string());
        };
        let esc = String::from_utf8_lossy(&esc).into_owned();
        let mut chars = esc.chars();
        let escape = match (chars.next(), chars.next()) {
            (None, _) => None,
            (Some(c), None) => Some(c),
            _ => return Err("invalid escape string".to_string()),
        };
        // Into the backslash form the matcher reads.
        let mut out = String::new();
        let source = String::from_utf8_lossy(bytes).into_owned();
        let mut it = source.chars();
        while let Some(c) = it.next() {
            if Some(c) == escape {
                match it.next() {
                    Some(n) => {
                        out.push('\\');
                        out.push(n);
                    }
                    None => return Err("LIKE pattern must not end with escape character".to_string()),
                }
            } else if c == '\\' {
                out.push_str("\\\\");
            } else {
                out.push(c);
            }
        }
        pattern = Expr::Literal { bytes: out.into_bytes(), db_type: DbType::STRING };
    }
    let left = parse(left, schema)?;
    // `~~` has no integer, numeric or boolean operand in PostgreSQL:
    // `a LIKE 'x%'` over an integer is 42883, not a match on its text.
    if !yields_json_text(&left)
        && !matches!(static_type(&left), DbType::STRING | DbType::CHAR | DbType::BPCHAR(_) | DbType::NULL)
        && !matches!(left, Expr::Null)
    {
        return Err(format!(
            "operator does not exist: {} {} unknown",
            pg_operand_type_name(&left),
            if func == TextFunc::ILike { "~~*" } else { "~~" }
        ));
    }
    // A `character(n)` is matched with its blanks, as a `WHERE` does.
    let mut left = if bpchar_width(&left).is_some() { with_blanks(&left) } else { left };
    crate::core::rql::collated::on_keys(&mut left, &mut pattern, schema)?;
    let call = Expr::Call(func, vec![left, pattern]);
    let cond = Cond::Cmp(Condition {
        left: Box::new(call),
        cmp: Cmp::Eq,
        right: Some(Box::new(Expr::Literal { bytes: vec![1], db_type: DbType::BOOL })),
        wide: Default::default(),
    });
    Ok(Some(if negated { Cond::Not(Box::new(cond)) } else { cond }))
}

/// `__rdb_matches(value, array, operator)`, which `pattern_arrays` writes for
/// `value LIKE ANY (array)` and its kin: the types PostgreSQL has a match for,
/// and the value with the blanks of its `character(n)`.
fn matches_over_array(mut args: Vec<Expr>, schema: &[SchemaField]) -> Result<Expr, String> {
    let tag = match &args[2] {
        Expr::Literal { bytes, db_type: DbType::STRING } => String::from_utf8_lossy(bytes).into_owned(),
        _ => String::new(),
    };
    let sign = match tag.rsplit_once(' ').map_or("", |(sign, _)| sign) {
        "LIKE" => "~~",
        "ILIKE" => "~~*",
        "NOT LIKE" => "!~~",
        "NOT ILIKE" => "!~~*",
        sign => sign,
    };
    if is_text_constant(&args[1]) {
        let array = std::mem::replace(&mut args[1], Expr::Null);
        args[1] = array_constant(array, None)?;
    }
    if !matches!(args[1], Expr::Null) && static_type(&args[1]) != DbType::ARRAY {
        return Err("op ANY/ALL (array) requires array on right side".to_string());
    }
    let text = |e: &Expr| {
        matches!(e, Expr::Null)
            || !yields_json_text(e) && matches!(static_type(e), DbType::STRING | DbType::CHAR | DbType::BPCHAR(_) | DbType::NULL)
    };
    let element = typed_array_element(&args[1])
        .map(DbType::from_byte)
        .filter(|t| !matches!(t, DbType::STRING | DbType::CHAR | DbType::BPCHAR(_)));
    if !text(&args[0]) || element.is_some() {
        let element = element.map_or("text", |t| crate::core::value_codec::pg_input_type_name(&t));
        return Err(format!("operator does not exist: {} {sign} {element}", pg_operand_type_name(&args[0])));
    }
    // As the operators over one pattern: `LIKE` by the collation's keys, the
    // others not at all.
    if sign.ends_with("~~") {
        let (value, array) = args.split_at_mut(1);
        crate::core::rql::collated::on_keys_of_array(&mut value[0], &mut array[0], schema)?;
    } else if crate::core::rql::collated::strength_of(&args[0], schema).is_some() {
        let of = if sign.contains("~~") { "ILIKE" } else { "regular expressions" };
        return Err(format!("nondeterministic collations are not supported for {of}"));
    }
    if bpchar_width(&args[0]).is_some() {
        args[0] = with_blanks(&args[0]);
    }
    let func = crate::core::rql::pg_functions::lookup("__RDB_MATCHES", 3).expect("a known function")?;
    Ok(Expr::Call(TextFunc::Pg(func), args))
}

/// `a IS [NOT] DISTINCT FROM b`: the comparison that treats two NULLs as
/// equal and a NULL as unequal to any value, never UNKNOWN. Built from
/// conditions the evaluator has: one side NULL and the other not, or both
/// values and unequal. Refused as "not supported" before.
fn distinct_condition(text: &str, schema: &[SchemaField]) -> Result<Option<Cond>, String> {
    use crate::core::rql::join::find_keyword;
    let Some(at) = find_keyword(text, "IS", 0) else {
        return Ok(None);
    };
    let mut words = text[at + 2..].trim_start();
    let negated = words.len() > 4 && words.as_bytes()[..4].eq_ignore_ascii_case(b"NOT ");
    if negated {
        words = words[4..].trim_start();
    }
    if !(words.len() > 9 && words.as_bytes()[..8].eq_ignore_ascii_case(b"DISTINCT") && words.as_bytes()[8].is_ascii_whitespace()) {
        return Ok(None);
    }
    let words = words[9..].trim_start();
    if !(words.len() > 5 && words.as_bytes()[..4].eq_ignore_ascii_case(b"FROM") && words.as_bytes()[4].is_ascii_whitespace()) {
        return Ok(None);
    }
    let (left, right) = (text[..at].trim(), words[5..].trim());
    if left.is_empty() || right.is_empty() {
        return Ok(None);
    }
    let null = |side: &str| parse_condition(&format!("({side}) IS NULL"), schema).map(Cond::Cmp);
    let (left_null, right_null) = (null(left)?, null(right)?);
    let unequal = Cond::Cmp(parse_condition(&format!("({left}) <> ({right})"), schema)?);
    // Each side stands here four times. A copy of a side that holds another
    // of these is read again instead: copied, one in another took four times
    // the memory at every level, and nothing counted it
    // (`cancel::expression_read`).
    let nested = [left, right].iter().any(|side| crate::core::sql_scan::contains_ignore_ascii_case(side, b"DISTINCT"));
    let again = |side: &str, read: &Cond| if nested { null(side) } else { Ok(read.clone()) };
    let not = |c: Cond| Cond::Not(Box::new(c));
    let distinct = Cond::Or(vec![
        Cond::And(vec![again(left, &left_null)?, not(again(right, &right_null)?)]),
        Cond::And(vec![not(again(left, &left_null)?), again(right, &right_null)?]),
        Cond::And(vec![not(left_null), not(right_null), unequal]),
    ]);
    Ok(Some(if negated { Cond::Not(Box::new(distinct)) } else { distinct }))
}

fn bare_boolean(expr: Expr) -> Option<Condition> {
    // An untyped NULL is an unknown boolean where a condition stands: `NOT
    // NULL` is NULL, where it was "column \"NOT NULL\" does not exist".
    (static_type(&expr) == DbType::BOOL || matches!(expr, Expr::Null)).then(|| Condition {
        left: Box::new(expr),
        cmp: Cmp::Eq,
        right: Some(Box::new(Expr::Literal { bytes: vec![1], db_type: DbType::BOOL })),
        wide: Default::default(),
    })
}

/// Splits on every top-level occurrence of a keyword, outside quotes and
/// parentheses. `None` when the keyword is absent or a side would be empty.
fn split_on_keyword(text: &str, keyword: &str) -> Option<Vec<String>> {
    use crate::core::rql::join::find_keyword;
    let mut parts: Vec<String> = Vec::new();
    let mut start = 0usize;
    let mut search = 0usize;
    // The AND of a `BETWEEN a AND b` is the BETWEEN's, not a conjunction:
    // split there, `x BETWEEN 1 AND 5` became `x BETWEEN 1` and `5`.
    let mut owed = 0usize;
    while let Some(at) = find_keyword(text, keyword, search) {
        // Nor is one inside a `CASE … END`.
        if crate::core::rql::join::in_a_case(text, at) {
            search = at + keyword.len();
            continue;
        }
        if keyword == "AND" && count_keyword(&text[start..at], "BETWEEN") > owed {
            owed += 1;
            search = at + keyword.len();
            continue;
        }
        owed = 0;
        parts.push(text[start..at].trim().to_string());
        start = at + keyword.len();
        search = start;
    }
    if parts.is_empty() {
        return None;
    }
    parts.push(text[start..].trim().to_string());
    if parts.iter().any(|p| p.is_empty()) {
        return None;
    }
    Some(parts)
}

/// Whether `text` holds an `AND` or `OR` between conditions of its own, not
/// a `BETWEEN`'s.
pub(crate) fn joins_conditions(text: &str) -> bool {
    split_on_keyword(text, "OR").is_some() || split_on_keyword(text, "AND").is_some()
}

/// Evaluates a condition tree against a row.
///
/// Two-valued, like [`eval_condition`]: a comparison with NULL is false, so
/// `AND`/`OR` see plain booleans.
pub fn eval_cond(cond: &Cond, row: &Row, schema: &[SchemaField]) -> Result<bool, String> {
    crate::core::stack_limit::check()?;
    crate::core::cancel::turn(A_STEP)?;
    Ok(match cond {
        Cond::Not(_) => eval_cond_3vl(cond, row, schema)? == Some(true),
        Cond::Cmp(c) => eval_condition(c, row, schema)?,
        Cond::And(parts) => {
            for part in parts {
                if !eval_cond(part, row, schema)? {
                    return Ok(false);
                }
            }
            true
        }
        Cond::Or(parts) => {
            for part in parts {
                if eval_cond(part, row, schema)? {
                    return Ok(true);
                }
            }
            false
        }
    })
}

/// Evaluates a condition tree with SQL's three values: `None` is UNKNOWN.
///
/// A comparison with NULL is UNKNOWN; `AND` is FALSE when a part is FALSE,
/// else UNKNOWN when a part is; `OR` is TRUE when a part is TRUE, else
/// UNKNOWN when a part is. A `CHECK` needs this: it refuses a row only when
/// it is FALSE, so `x > 0` and `x IS NULL OR x > 0` both pass a NULL `x`,
/// where [`eval_cond`]'s two values read the first as FALSE.
pub fn eval_cond_3vl(cond: &Cond, row: &Row, schema: &[SchemaField]) -> Result<Option<bool>, String> {
    crate::core::stack_limit::check()?;
    crate::core::cancel::turn(A_STEP)?;
    Ok(match cond {
        Cond::Not(inner) => eval_cond_3vl(inner, row, schema)?.map(|b| !b),
        Cond::Cmp(c) => eval_condition_3vl(c, row, schema)?,
        Cond::And(parts) => {
            let mut unknown = false;
            for part in parts {
                match eval_cond_3vl(part, row, schema)? {
                    Some(false) => return Ok(Some(false)),
                    None => unknown = true,
                    Some(true) => {}
                }
            }
            if unknown { None } else { Some(true) }
        }
        Cond::Or(parts) => {
            let mut unknown = false;
            for part in parts {
                match eval_cond_3vl(part, row, schema)? {
                    Some(true) => return Ok(Some(true)),
                    None => unknown = true,
                    Some(false) => {}
                }
            }
            if unknown { None } else { Some(false) }
        }
    })
}

pub fn parse_condition(text: &str, schema: &[SchemaField]) -> Result<Condition, String> {
    read_condition(text, schema, &mut None)
}

/// [`parse_condition`]; `whole` is what all of `text` was read as, when it
/// was read as one expression and is no condition by itself.
fn read_condition(text: &str, schema: &[SchemaField], whole: &mut Option<Result<Expr, String>>) -> Result<Condition, String> {
    crate::core::stack_limit::check()?;
    use crate::core::rql::join::find_keyword;

    let text = text.trim();
    if let Some(bracketed) = case_blocks_in_parentheses(text) {
        return parse_condition(&bracketed, schema);
    }
    if let Some(at) = find_keyword(text, "IS", 0) {
        let tail = text[at + 2..].trim().to_ascii_uppercase();
        // `a = 1 AND b IS NULL` is two conditions (`parse_cond`): the test is
        // of `b` alone.
        if joins_conditions(&text[..at]) {
            return Err(format!("condition '{}' is not one comparison", text));
        }
        // The operand may itself be a condition, `(s ~ 'x') IS NOT TRUE`,
        // `(a > 1 OR f) IS FALSE`: its value TRUE, FALSE or NULL.
        let left = Box::new(match parse(&text[..at], schema) {
            Ok(expr) => expr,
            Err(e) => match crate::core::rql::join::comparison_value(&text[..at], schema) {
                Ok(Some(value)) => value,
                _ => return Err(e),
            },
        });
        if tail == "NULL" {
            return Ok(Condition {
                left,
                cmp: Cmp::IsNull,
                right: None,
                wide: Default::default(),
            });
        }
        if tail == "NOT NULL" {
            return Ok(Condition {
                left,
                cmp: Cmp::IsNotNull,
                right: None,
                wide: Default::default(),
            });
        }
        // Whitespace between the words is free, as anywhere else.
        let words: Vec<&str> = tail.split_whitespace().collect();
        let cmp = match words.as_slice() {
            ["TRUE"] => Some(Cmp::IsTrue),
            ["NOT", "TRUE"] => Some(Cmp::IsNotTrue),
            ["FALSE"] => Some(Cmp::IsFalse),
            ["NOT", "FALSE"] => Some(Cmp::IsNotFalse),
            ["UNKNOWN"] => Some(Cmp::IsNull),
            ["NOT", "UNKNOWN"] => Some(Cmp::IsNotNull),
            ["NOT", "NULL"] => Some(Cmp::IsNotNull),
            _ => None,
        };
        if let Some(cmp) = cmp {
            return Ok(Condition {
                left,
                cmp,
                right: None,
                wide: Default::default(),
            });
        }
        return Err(format!("condition '{}' is not supported yet", text));
    }

    // Longest operators first so `<=` is not read as `<`.
    for (token, cmp) in [
        ("<=", Cmp::Le),
        (">=", Cmp::Ge),
        ("<>", Cmp::Ne),
        ("!=", Cmp::Ne),
        ("=", Cmp::Eq),
        ("<", Cmp::Lt),
        (">", Cmp::Gt),
    ] {
        if let Some(at) = find_operator(text, token) {
            let mut left = Box::new(parse(&text[..at], schema)?);
            let mut right = Box::new(parse(&text[at + token.len()..], schema)?);
            text_against_number(&left, token, &right)?;
            untyped_literal_as(&left, &mut right)?;
            untyped_literal_as(&right, &mut left)?;
            // A string compared with a `character(n)` value is read without
            // its trailing spaces, as the value is held (`yields_bpchar`).
            if yields_bpchar(&left) {
                strip_trailing_spaces(&mut right);
                blank_pad_varying(&mut right);
            } else if yields_bpchar(&right) {
                strip_trailing_spaces(&mut left);
                blank_pad_varying(&mut left);
            }
            marked_instant(&mut left);
            marked_instant(&mut right);
            local_timestamp_literal(&left, &mut right);
            local_timestamp_literal(&right, &mut left);
            // Text of a case-insensitive column compares by its key.
            crate::core::rql::collated::on_keys(&mut left, &mut right, schema)?;
            return Ok(Condition {
                left,
                cmp,
                right: Some(right),
                wide: Default::default(),
            });
        }
    }
    // A boolean function call standing alone (`regexp_like(s, 'x')`) is its
    // comparison with TRUE, which keeps its NULL. Only a call: a bare boolean
    // column read as `flag = TRUE` became a computed select item wherever a
    // comparison is taken for a value (`join::comparison_value`), and
    // `SELECT id, is_active FROM t` lost the column from its rows.
    match parse(text, schema) {
        Ok(expr) if matches!(expr, Expr::Call(..)) && static_type(&expr) == DbType::BOOL => {
            return Ok(Condition {
                left: Box::new(expr),
                cmp: Cmp::Eq,
                right: Some(Box::new(Expr::Literal { bytes: vec![1], db_type: DbType::BOOL })),
                wide: Default::default(),
            });
        }
        read => *whole = Some(read),
    }
    Err(format!("condition '{}' is not a comparison", text))
}

/// PostgreSQL's 42883 for a text value compared with a number or a
/// boolean: `text = double precision`, `text = integer`, `text > boolean`
/// have no operator (`t = 5` or `t = '1'::float8` in a select list, a CHECK,
/// a join's condition). A quoted literal is not text here: it is an untyped
/// constant that takes the other side's type, as `f = '1.5'` does. It used
/// to answer false for a float, and for an integer to compare the text.
fn text_against_number(left: &Expr, op: &str, right: &Expr) -> Result<(), String> {
    let text = |e: &Expr| {
        !matches!(e, Expr::Literal { .. } | Expr::Null)
            && matches!(static_type(e), DbType::STRING | DbType::CHAR | DbType::BPCHAR(_))
    };
    let float = |e: &Expr| match static_type(e) {
        DbType::F64 => Some("double precision"),
        DbType::F32 => Some("real"),
        t @ (DbType::I8
        | DbType::I16
        | DbType::I32
        | DbType::I64
        | DbType::I128
        | DbType::U8
        | DbType::U16
        | DbType::U32
        | DbType::U64
        | DbType::U128
        | DbType::DECIMAL
        | DbType::BOOL) => Some(crate::core::value_codec::pg_input_type_name(&t)),
        _ => None,
    };
    if text(left) {
        if let Some(name) = float(right) {
            return Err(format!("operator does not exist: text {op} {name}"));
        }
    }
    if text(right) {
        if let Some(name) = float(left) {
            return Err(format!("operator does not exist: {name} {op} text"));
        }
    }
    Ok(())
}

/// PostgreSQL's words for `date_trunc` of a type it has none for.
fn no_date_trunc(source: &DbType) -> String {
    let name = match source {
        DbType::TIMETZ => "time with time zone",
        other => crate::core::value_codec::pg_input_type_name(other),
    };
    format!("function date_trunc(unknown, {name}) does not exist")
}

/// Whether `message` is a value's input error: a constant that is not a value
/// of the type it is read as (22P02), or one past its range (22003).
pub(crate) fn is_input_error(message: &str) -> bool {
    message == crate::core::stack_limit::MESSAGE
        || message == crate::core::large_memory::NO_ROOM
        || message == crate::core::large_memory::NO_SHARE
        || message == crate::core::large_memory::TOO_LONG
        || message.starts_with("invalid input syntax for type ")
        || (message.starts_with("value \"") && message.contains("\" is out of range for type "))
        || (message.starts_with('"') && message.contains("\" is out of range for type "))
        || message.starts_with("date/time field value out of range")
        || message.starts_with("interval field value out of range")
}

/// Why the quoted literal `bytes` is no value of `target`, a date, a time, a
/// timestamp, an interval, a uuid or a jsonb: `None` when it is one, and for
/// every other type, which this does not judge. Read as its own text beside
/// such a value, `'nope' = d` answered false and `coalesce(d, 'nope')` sent
/// the text's first bytes as a day.
///
/// MySQL and SQL Server read `''` beside a date as a value (`IFNULL(d, '')`,
/// `ISNULL(d, '')`), so their statements are not refused here.
fn unreadable_literal(target: &DbType, bytes: &[u8]) -> Option<String> {
    if crate::core::statement_clock::front_end() {
        return None;
    }
    let text = String::from_utf8_lossy(bytes);
    let readable = match target {
        DbType::JSONB => crate::core::jsonb::encode_text(&text).is_ok(),
        DbType::JSONTEXT => crate::core::value_codec::check_json_text(&text).is_ok(),
        DbType::DATE | DbType::TIME | DbType::TIMETZ | DbType::DATETIME | DbType::TIMESTAMP | DbType::INTERVAL | DbType::UUID => {
            crate::core::value_codec::encode_literal(target, text.trim_matches('\'')).is_some()
        }
        _ => true,
    };
    // Beside a JSON column kept as a reference, whose field says `uuid`, the
    // literal is a document (`json_map::references_seen`).
    if !readable
        && *target == DbType::UUID
        && crate::core::rql::json_map::references_seen()
        && crate::core::jsonb::encode_text(&text).is_ok()
    {
        return None;
    }
    (!readable).then(|| crate::core::value_codec::refusal_message(target, &crate::core::value_codec::quote_sql(&text)))
}

/// `infinity` and `-infinity` among the branches of a `CASE`, `COALESCE`,
/// `NULLIF`, `GREATEST` or `LEAST` over dates or timestamps, as the values
/// they are: as text `coalesce(d, 'infinity')` showed the day its first bytes
/// spell.
fn infinite_literals(branches: &mut [&mut Expr]) {
    let typed = branches.iter().map(|e| static_type(e));
    let Some(target) = typed.filter(|t| matches!(t, DbType::DATE | DbType::DATETIME)).max_by_key(|t| *t == DbType::DATETIME) else {
        return;
    };
    for branch in branches.iter_mut() {
        if let Expr::Literal { bytes, db_type } = &mut **branch
            && *db_type == DbType::STRING
            && let Some(value) = crate::core::date_input::infinite(&target, &String::from_utf8_lossy(bytes))
        {
            *bytes = value;
            *db_type = target.clone();
        }
    }
}

/// The quoted numbers among `branches` that the others make `numeric`, as the
/// numbers they are, with their written places: `coalesce('1.50', 1.5)` is
/// 1.50. Left as text it was converted when the row was read, and shown with
/// the engine's nine places.
fn numeric_literals(branches: &mut [&mut Expr]) {
    let untyped = |e: &Expr| matches!(e, Expr::Null | Expr::Literal { db_type: DbType::STRING, .. });
    let mut decimal = false;
    for branch in branches.iter().filter(|e| !untyped(e)) {
        match static_type(branch) {
            DbType::DECIMAL => decimal = true,
            DbType::I8 | DbType::I16 | DbType::I32 | DbType::I64 | DbType::U8 | DbType::U16 | DbType::U32 | DbType::U64 => {}
            _ => return,
        }
    }
    if !decimal {
        return;
    }
    for branch in branches.iter_mut() {
        let Expr::Literal { bytes, db_type: DbType::STRING } = &**branch else { continue };
        let text = String::from_utf8_lossy(bytes).trim().to_string();
        if is_plain_number(&text)
            && let Ok(number @ (Expr::Literal { .. } | Expr::NumericCast { .. })) = parse(&text, &[])
        {
            **branch = number;
        }
    }
}

/// The type a literal beside `expr` is read as: [`static_type`], with a
/// `timestamp` told from a `timestamptz`.
fn literal_target(expr: &Expr) -> DbType {
    match static_type(expr) {
        DbType::DATETIME if yields_timestamp(expr) => DbType::TIMESTAMP,
        other => other,
    }
}

/// A quoted literal compared with a number or a boolean, read as that type,
/// as PostgreSQL resolves an untyped constant: `'1' = 1` is `1 = 1`, and
/// `'a' = 1` is 22P02 (`invalid input syntax for type integer: "a"`). Left
/// as text it was compared byte for byte against the other side's encoding
/// and answered false, so `'1' = 1`, `'2.5' < 3.0` and `'true' = true` were
/// all false. Only when the other side's type is certain: a column, a cast,
/// a typed constant.
fn untyped_literal_as(other: &Expr, literal: &mut Expr) -> Result<(), String> {
    let Expr::Literal { bytes, db_type: DbType::STRING } = &*literal else { return Ok(()) };
    if matches!(other, Expr::Literal { db_type: DbType::STRING, .. } | Expr::Null) {
        return Ok(());
    }
    if !certain_type(other) {
        return Ok(());
    }
    let target = static_type(other);
    let text = String::from_utf8_lossy(bytes).to_string();
    let refuse = || crate::core::value_codec::refusal_message(&target, &crate::core::value_codec::quote_sql(&text));
    let t = text.trim();
    let converted = match target {
        DbType::I8 | DbType::I16 | DbType::I32 | DbType::I64 | DbType::U8 | DbType::U16 | DbType::U32 | DbType::U64 => {
            let digits = t.strip_prefix(['-', '+']).unwrap_or(t);
            let v: i128 = if !digits.is_empty() && digits.bytes().all(|b| b.is_ascii_digit()) {
                t.parse().map_err(|_| refuse())?
            } else if crate::core::statement_clock::front_end() {
                return Err(refuse());
            } else {
                // `'0x10'`, `'1_000'`, as PostgreSQL's integer input.
                pg_integer_text(t).ok_or_else(refuse)?
            };
            let (lo, hi): (i128, i128) = match target {
                DbType::I8 => (i8::MIN.into(), i8::MAX.into()),
                DbType::I16 => (i16::MIN.into(), i16::MAX.into()),
                DbType::I32 => (i32::MIN.into(), i32::MAX.into()),
                DbType::U8 => (0, u8::MAX.into()),
                DbType::U16 => (0, u16::MAX.into()),
                DbType::U32 => (0, u32::MAX.into()),
                DbType::U64 => (0, u64::MAX.into()),
                _ => (i64::MIN.into(), i64::MAX.into()),
            };
            if v < lo || v > hi {
                return Err(refuse());
            }
            match i64::try_from(v) {
                Ok(v) => Expr::Literal { bytes: v.to_le_bytes().to_vec(), db_type: DbType::I64 },
                Err(_) => Expr::Literal { bytes: (v as u64).to_le_bytes().to_vec(), db_type: DbType::U64 },
            }
        }
        DbType::F32 | DbType::F64 => {
            let v: f64 = match t.to_ascii_lowercase().as_str() {
                "nan" => f64::NAN,
                "infinity" | "+infinity" | "inf" | "+inf" => f64::INFINITY,
                "-infinity" | "-inf" => f64::NEG_INFINITY,
                _ if t.bytes().any(|b| b.is_ascii_digit()) && t.bytes().all(|b| b.is_ascii_digit() || b"+-.eE".contains(&b)) => {
                    t.parse().map_err(|_| refuse())?
                }
                _ => return Err(refuse()),
            };
            if target == DbType::F32 {
                Expr::Literal { bytes: (v as f32).to_le_bytes().to_vec(), db_type: DbType::F32 }
            } else {
                Expr::Literal { bytes: v.to_le_bytes().to_vec(), db_type: DbType::F64 }
            }
        }
        // `'NaN' = 1.5`: `numeric`'s special values, which this engine keeps
        // in no number of its own, compare as a float's do.
        DbType::DECIMAL
            if ["nan", "infinity", "inf"].iter().any(|w| {
                t.eq_ignore_ascii_case(w) || (*w != "nan" && t.strip_prefix(['-', '+']).is_some_and(|r| r.eq_ignore_ascii_case(w)))
            }) =>
        {
            let v = match t.as_bytes()[0] {
                b'n' | b'N' => f64::NAN,
                b'-' => f64::NEG_INFINITY,
                _ => f64::INFINITY,
            };
            Expr::Literal { bytes: v.to_le_bytes().to_vec(), db_type: DbType::F64 }
        }
        DbType::DECIMAL => {
            let body = t.strip_prefix(['-', '+']).unwrap_or(t);
            let mantissa = body.split(['e', 'E']).next().unwrap_or("");
            let exponent = body.split_once(['e', 'E']).map(|(_, e)| e);
            let numeric = mantissa.bytes().any(|b| b.is_ascii_digit())
                && mantissa.bytes().all(|b| b.is_ascii_digit() || b == b'.')
                && mantissa.bytes().filter(|&b| b == b'.').count() <= 1
                && exponent.is_none_or(|e| {
                    let e = e.strip_prefix(['-', '+']).unwrap_or(e);
                    !e.is_empty() && e.bytes().all(|b| b.is_ascii_digit())
                });
            if !numeric {
                return Err(refuse());
            }
            match parse(t, &[])? {
                lit @ Expr::Literal { .. } => lit,
                // `1.50`: the number, and a cast that says only its written
                // places (`with_written_scale`), which a comparison doesn't
                // read. It was refused: `'1.50' = 1.5` was 22003.
                Expr::NumericCast { value, precision: 0, .. } if matches!(*value, Expr::Literal { .. }) => *value,
                _ => return Err(refuse()),
            }
        }
        DbType::BOOL => {
            let value = crate::core::value_codec::parse_bool(t).ok_or_else(refuse)?;
            Expr::Literal { bytes: vec![u8::from(value)], db_type: DbType::BOOL }
        }
        // Read when it is compared; here only refused when it cannot be.
        // An infinity is the end of a date's or a timestamp's range.
        _ => match crate::core::date_input::infinite(&target, t) {
            Some(value) => Expr::Literal { bytes: value, db_type: target.clone() },
            None => {
                return match unreadable_literal(&literal_target(other), bytes) {
                    Some(refusal) => Err(refusal),
                    None => Ok(()),
                };
            }
        },
    };
    *literal = converted;
    Ok(())
}

/// Whether `expr`'s [`static_type`] is the type PostgreSQL gives it, for
/// [`untyped_literal_as`]: a column, a cast, a typed constant, and arithmetic
/// over those when every part is a number. Not a call, and not arithmetic
/// that may be a date or a time (`a + interval '1 hour'` reads as `bigint`
/// there, and its literal is a timestamp): those keep comparing as before.
fn certain_type(expr: &Expr) -> bool {
    crate::core::stack_limit::must();
    let number = |t: DbType| {
        matches!(
            t,
            DbType::I8
                | DbType::I16
                | DbType::I32
                | DbType::I64
                | DbType::U8
                | DbType::U16
                | DbType::U32
                | DbType::U64
                | DbType::F32
                | DbType::F64
                | DbType::DECIMAL
        )
    };
    match expr {
        Expr::Column(_) | Expr::Cast(..) | Expr::TypmodCast { .. } | Expr::NumericCast { .. } => true,
        Expr::Literal { db_type, .. } => *db_type != DbType::STRING,
        Expr::Arith(lhs, _, rhs) => {
            certain_type(lhs) && certain_type(rhs) && number(static_type(lhs)) && number(static_type(rhs))
        }
        _ => false,
    }
}

/// A quoted literal the engine wrote for an instant (`zoned::instant_text`,
/// in a session whose zone is not UTC), as the `timestamptz` it is.
fn marked_instant(literal: &mut Expr) {
    if crate::core::session_zone::current().is_utc() {
        return;
    }
    let Expr::Literal { bytes, db_type: DbType::STRING } = &*literal else { return };
    if crate::core::rql::zoned::is_marked_instant(String::from_utf8_lossy(bytes).trim_matches('\'')) {
        *literal = Expr::Cast(Box::new(std::mem::replace(literal, Expr::Null)), DbType::DATETIME);
    }
}

/// A quoted literal compared with a `timestamp` (without time zone) value,
/// read as that type reads one: its zone discarded. The value is anything
/// [`yields_timestamp`] says is one: a column, `(a)`, `coalesce(a, …)`, `a +
/// interval '1 hour'`, a cast. Left as text the literal was converted to UTC
/// when compared, so `ts = '… 10:00+02'` looked for 08:00 in a column that
/// holds 10:00, and `'… 09:00+05' < a` read 04:00. The tokenizer does the
/// same for the scan's predicates (`query_tokenizer::local_timestamp_literals`).
fn local_timestamp_literal(column: &Expr, literal: &mut Expr) {
    if !yields_timestamp(column) {
        return;
    }
    let Expr::Literal { bytes, db_type } = literal else { return };
    if *db_type != DbType::STRING {
        return;
    }
    let text = String::from_utf8_lossy(bytes).to_string();
    if let Some(us) = crate::core::value_codec::parse_timestamp_local_us(text.trim_matches('\'')) {
        *bytes = us.to_le_bytes().to_vec();
        *db_type = DbType::DATETIME;
    }
}

/// Whether `expr` yields a `timestamp` (without time zone) rather than a
/// `timestamptz`. The two are one storage type (`DATETIME`, microseconds),
/// so the value cannot say; its expression does, as PostgreSQL types it:
///
/// - a column declared `timestamp` (`SchemaField::literal_type`), and a cast
///   to the type, `::timestamp[(p)]` or `LOCALTIMESTAMP`;
/// - a `timestamp` plus or minus an interval, a `date` plus an interval or a
///   time of day, and `date_trunc` of a `timestamp`;
/// - `CASE`, `COALESCE`, `NULLIF`, `GREATEST` and `LEAST` whose timestamp
///   branches all are (a `timestamptz` one makes the common type
///   `timestamptz`, which PostgreSQL prefers in the category).
///
/// It decides how the value is shown as text (bare, or with `+00`) and how a
/// quoted literal compared with it is read (its zone discarded, or applied):
/// the two questions the storage type cannot answer. F1's `yields_bpchar`
/// answers the same kind of question for `character(n)`.
/// The two sides of a `||` as `bytea`, when it is `bytea || bytea`: both
/// `bytea`, or one beside a string literal, which PostgreSQL reads as
/// `bytea` input there (`'x' || '\\x01'::bytea` is `\\x7801`).
fn bytea_operands(lhs: &Expr, a: &Value, rhs: &Expr, b: &Value) -> Option<(Vec<u8>, Vec<u8>)> {
    let side = |e: &Expr, v: &Value, other_is_bytea: bool| -> Option<Vec<u8>> {
        match v {
            Value::Data { bytes, db_type: DbType::BYTEA } => Some(bytes.clone()),
            Value::Data { bytes, db_type: DbType::STRING } if other_is_bytea && matches!(e, Expr::Literal { db_type: DbType::STRING, .. }) => {
                crate::core::value_codec::parse_bytea_literal(std::str::from_utf8(bytes).ok()?)
            }
            _ => None,
        }
    };
    let a_bytea = matches!(a, Value::Data { db_type: DbType::BYTEA, .. });
    let b_bytea = matches!(b, Value::Data { db_type: DbType::BYTEA, .. });
    Some((side(lhs, a, b_bytea)?, side(rhs, b, a_bytea)?))
}

pub fn yields_timestamp(expr: &Expr) -> bool {
    crate::core::stack_limit::must();
    match expr {
        Expr::Column(f) => f.literal_type() == DbType::TIMESTAMP,
        Expr::Cast(_, db_type) => *db_type == DbType::TIMESTAMP,
        Expr::TypmodCast { value, .. } => yields_timestamp(value),
        Expr::Arith(lhs, op, rhs) => {
            let (l, r) = (static_type(lhs), static_type(rhs));
            match (l, r) {
                (DbType::DATETIME, DbType::INTERVAL | DbType::TIME) => yields_timestamp(lhs),
                (DbType::INTERVAL | DbType::TIME, DbType::DATETIME) if matches!(op, ArithOp::Add) => yields_timestamp(rhs),
                // `date + interval`, `date + time`: a `timestamp`.
                (DbType::DATE, DbType::INTERVAL | DbType::TIME) | (DbType::INTERVAL | DbType::TIME, DbType::DATE) => true,
                _ => false,
            }
        }
        Expr::Call(TextFunc::DateTrunc, args) => args.get(1).is_some_and(yields_timestamp),
        Expr::Call(TextFunc::Pg(crate::core::rql::pg_functions::PgFunc::More(index)), args) => {
            use crate::core::rql::pg_functions::more;
            (more::is_of_its_second(*index) && args.get(1).is_some_and(yields_timestamp))
                || (more::is_in_zone(*index) && args.first().is_some_and(yields_timestamp))
        }
        // The kept value itself ([`compared_once`]).
        Expr::Call(
            TextFunc::Pg(crate::core::rql::pg_functions::PgFunc::Kept | crate::core::rql::pg_functions::PgFunc::KeptAgain),
            args,
        ) => args.get(1).is_some_and(yields_timestamp),
        Expr::Call(
            TextFunc::Pg(crate::core::rql::pg_functions::PgFunc::RangeLower | crate::core::rql::pg_functions::PgFunc::RangeUpper),
            args,
        ) => args.first().is_some_and(|range| static_type(range) == DbType::TSRANGE),
        Expr::Call(TextFunc::Pg(func), _) => crate::core::rql::pg_functions::yields_timestamp(*func),
        Expr::Coalesce(args) | Expr::Least(args) | Expr::Greatest(args) => common_timestamp(args.iter()),
        Expr::NullIf(lhs, _) => yields_timestamp(lhs),
        Expr::Case { whens, otherwise } => {
            common_timestamp(whens.iter().map(|(_, e)| e).chain(otherwise.iter().map(|b| b.as_ref())))
        }
        Expr::ByKey(values) => common_timestamp(std::iter::once(values.sample())),
        _ => false,
    }
}

/// Whether the common type of `branches` is `timestamp` (without time zone):
/// at least one branch is a timestamp, and every timestamp branch is one. A
/// literal or a NULL takes the type of the others and does not count.
fn common_timestamp<'a>(branches: impl Iterator<Item = &'a Expr>) -> bool {
    let mut any = false;
    for b in branches {
        match b {
            Expr::Null | Expr::Literal { .. } => {}
            other if static_type(other) == DbType::DATETIME => {
                if !yields_timestamp(other) {
                    return false;
                }
                any = true;
            }
            _ => {}
        }
    }
    any
}

/// A `timestamptz` value as text: its time in the session's zone, with the
/// offset.
fn zoned_timestamp_text(value: Value) -> Value {
    match &value {
        Value::Data { bytes, db_type: DbType::DATETIME } if bytes.len() == 8 => {
            let us = i64::from_le_bytes(bytes.as_slice().try_into().expect("eight bytes"));
            Value::Data { bytes: crate::core::value_codec::show_timestamptz_us(us).into_bytes(), db_type: DbType::STRING }
        }
        _ => value,
    }
}

/// The values a record is made of, each as the type its field is said to have:
/// a value alone does not say which kind of timestamp it is, a `character(n)`
/// value is stored without its blanks, and `1 + 1` is worked out as a `bigint`.
/// A NULL's type goes with its field's name (`records::make`).
fn as_record_fields(args: &[Expr], values: &mut [Value]) {
    let number = |t: &DbType| matches!(t, DbType::I16 | DbType::I32 | DbType::I64 | DbType::F32 | DbType::F64);
    for (args, values) in args.chunks_exact(2).zip(values.chunks_exact_mut(2)) {
        let ([_, arg], [name, value]) = (args, values) else { continue };
        let Value::Data { bytes, db_type } = &mut *value else {
            if let Value::Data { db_type, .. } = name {
                *db_type = if yields_json_text(arg) { DbType::JSONTEXT } else { static_type(arg) };
            }
            continue;
        };
        match db_type {
            DbType::DATETIME if crate::core::rql::zoned::is_wall(arg) => *db_type = DbType::TIMESTAMP,
            DbType::STRING => {
                if let Some(n) = bpchar_width(arg)
                    && !crate::core::statement_clock::front_end()
                    && let Ok(text) = std::str::from_utf8(bytes)
                {
                    let padded = crate::core::rql::type_modifier::pad_to(text, n).into_owned();
                    *bytes = padded.into_bytes();
                    *db_type = DbType::BPCHAR(0);
                }
            }
            held if number(held) && !matches!(arg, Expr::Column(_) | Expr::Literal { .. }) => {
                let said = static_type(arg);
                if said != *held && number(&said) {
                    let taken = std::mem::replace(value, Value::Null);
                    *value = coerce_to(taken, &said);
                }
            }
            _ => {}
        }
    }
}

/// Each `timestamptz` a JSON builder is given, as the JSON it is there: with
/// its offset (`"2026-01-02T03:04:05+00:00"`), which its value alone, stored
/// as a `timestamp`'s is, cannot tell the function to write. Not the keys of
/// `json_build_object`, which are text. And each `character(n)` value with
/// its padding, which it is stored without.
fn instants_as_json(func: crate::core::rql::pg_functions::PgFunc, args: &[Expr], values: &mut [Value]) {
    use crate::core::rql::pg_functions::PgFunc;
    if let PgFunc::More(index) = func
        && let Some(skipped) = crate::core::rql::pg_functions::more::record_value_fields(index)
    {
        if let (Some(args), Some(values)) = (args.get(skipped..), values.get_mut(skipped..)) {
            as_record_fields(args, values);
        }
        return;
    }
    // How many arguments come before the first, and whether they are pairs.
    let (skipped, keyed) = match func {
        PgFunc::JsonBuildObject | PgFunc::JsonBuildObjectText => (0, true),
        PgFunc::JsonBuildArray | PgFunc::JsonBuildArrayText | PgFunc::ToJson | PgFunc::ToJsonText => (0, false),
        PgFunc::More(index) => match crate::core::rql::pg_functions::more::record_fields(index) {
            Some(skipped) => (skipped, true),
            None => return,
        },
        _ => return,
    };
    for (at, (value, arg)) in values.iter_mut().zip(args).skip(skipped).enumerate() {
        if keyed && at % 2 == 0 {
            continue;
        }
        if let Value::Data { bytes, db_type: DbType::STRING } = &mut *value {
            // (MySQL and SQL Server have rules of their own.)
            if let Some(n) = bpchar_width(arg)
                && !crate::core::statement_clock::front_end()
                && let Ok(text) = std::str::from_utf8(bytes)
            {
                let padded = crate::core::rql::type_modifier::pad_to(text, n).into_owned();
                *bytes = padded.into_bytes();
            }
            continue;
        }
        let Value::Data { bytes, db_type: DbType::DATETIME } = &*value else { continue };
        let Ok(us) = <[u8; 8]>::try_from(bytes.as_slice()).map(i64::from_le_bytes) else { continue };
        if crate::core::rql::zoned::is_wall(arg) {
            continue;
        }
        let text = crate::core::rql::aggregate::json_timestamptz(&crate::core::value_codec::show_timestamptz_us(us));
        *value = Value::Data { bytes: format!("\"{text}\"").into_bytes(), db_type: DbType::JSONTEXT };
    }
}

/// A `timestamp` value as text: its wall-clock time, no offset.
fn local_timestamp_text(value: Value) -> Result<Value, String> {
    match value {
        Value::Data { bytes, db_type: DbType::DATETIME } => {
            let us = i64::from_le_bytes(bytes.as_slice().try_into().map_err(|_| "a timestamp could not be read".to_string())?);
            Ok(Value::Data {
                bytes: crate::core::value_codec::format_timestamp_us(us).into_bytes(),
                db_type: DbType::STRING,
            })
        }
        other => cast(other, &DbType::STRING),
    }
}

/// Position of a top-level operator, outside quotes and parentheses.
fn find_operator(text: &str, op: &str) -> Option<usize> {
    // Outside quotes, parentheses and `CASE` blocks (`Nesting`): the `<` of
    // `qty > CASE WHEN id < 3 THEN … END` is the block's, and splitting there
    // read `qty > CASE WHEN id` as an operand.
    let bytes = text.as_bytes();
    let nesting = Nesting::of(text);
    let mut i = 0usize;
    while i + op.len() <= bytes.len() {
        // Compared as bytes: `i` steps through every byte, and slicing the
        // text at one inside a multi-byte character (`naïve`) panicked.
        if nesting.top_level(i) && bytes[i..].starts_with(op.as_bytes()) {
            if op == "=" && i > 0 && matches!(bytes[i - 1], b'<' | b'>' | b'!') {
                i += 1;
                continue;
            }
            // `<` and `>` of a shift (`a << 2 > 3`), and the `>` of a path
            // arrow, are not comparisons.
            let doubled = |c: u8| bytes.get(i + 1) == Some(&c) || (i > 0 && bytes[i - 1] == c);
            if (op == "<" && doubled(b'<')) || (op == ">" && (doubled(b'>') || (i > 0 && matches!(bytes[i - 1], b'-' | b'#')))) {
                i += 1;
                continue;
            }
            return Some(i);
        }
        i += 1;
    }
    None
}

/// Reads a column from a row, honouring its NULL companion.
/// Microseconds in one of `unit`.
///
/// Months and years are refused rather than approximated: their length depends
/// on the date they are added to, so a fixed number of days would be wrong for
/// most of them and wrong silently.
fn unit_micros(unit: &str) -> Result<i64, String> {
    const SECOND: i64 = 1_000_000;
    let normalised = unit.trim().trim_end_matches('s').to_ascii_lowercase();
    Ok(match normalised.as_str() {
        "microsecond" | "usec" | "us" => 1,
        "millisecond" | "msec" | "ms" => 1_000,
        "second" | "sec" => SECOND,
        "minute" | "min" => 60 * SECOND,
        "hour" | "hr" => 3_600 * SECOND,
        "day" => 86_400 * SECOND,
        "week" => 7 * 86_400 * SECOND,
        "month" | "year" => {
            return Err(format!(
                "an interval in {}s is not supported: its length depends on the date it is \
                 added to, and a fixed number of days would be wrong for most of them",
                normalised
            ));
        }
        _ => return Err(format!("unknown interval unit '{}'", unit)),
    })
}

/// Parses the inside of `INTERVAL '…'` into microseconds.
///
/// Accepts the repeated `<amount> <unit>` spelling PostgreSQL uses, so
/// `'1 day 6 hours'` is one value rather than two.
fn interval_micros(text: &str) -> Result<i64, String> {
    let mut total = 0i64;
    let mut tokens = text.split_whitespace().peekable();
    let mut seen = false;
    while let Some(amount) = tokens.next() {
        let amount: i64 = amount
            .trim_matches('\'')
            .parse()
            .map_err(|_| format!("interval '{}' needs a number before its unit", text))?;
        let Some(unit) = tokens.next() else {
            return Err(format!("interval '{}' has a number with no unit", text));
        };
        total = total
            .checked_add(
                unit_micros(unit)?
                    .checked_mul(amount)
                    .ok_or_else(|| "interval is too large".to_string())?,
            )
            .ok_or_else(|| "interval is too large".to_string())?;
        seen = true;
    }
    if !seen {
        return Err(format!("interval '{}' is empty", text));
    }
    Ok(total)
}

/// Every column the expression reads, in first-seen order.
///
/// The scan has to fetch these: `eval` looks a column up by write order in the
/// row it is given, and a column that was never fetched is indistinguishable
/// there from one that is NULL.
/// Splits a trailing `::type` cast off an expression, if it has one.
pub fn trailing_cast(text: &str) -> Option<(&str, &str)> {
    let at = top_level_cast(text)?;
    Some((text[..at].trim_end(), text[at + 2..].trim()))
}

/// The columns a condition reads, including both sides of the comparison.
/// The columns a whole boolean tree reads, with duplicates removed.
pub fn cond_columns(cond: &Cond) -> Vec<SchemaField> {
    let mut out: Vec<SchemaField> = Vec::new();
    fn walk(cond: &Cond, out: &mut Vec<SchemaField>) {
        crate::core::stack_limit::must();
        match cond {
            Cond::Cmp(c) => {
                for field in condition_columns(c) {
                    if !out.iter().any(|f: &SchemaField| f.name == field.name) {
                        out.push(field);
                    }
                }
            }
            Cond::And(parts) | Cond::Or(parts) => {
                for part in parts {
                    walk(part, out);
                }
            }
            Cond::Not(inner) => walk(inner, out),
        }
    }
    walk(cond, &mut out);
    out
}

pub fn condition_columns(condition: &Condition) -> Vec<SchemaField> {
    let mut out = columns_of(&condition.left);
    if let Some(right) = &condition.right {
        for field in columns_of(right) {
            if !out.iter().any(|f| f.name == field.name) {
                out.push(field);
            }
        }
    }
    out
}

/// `__rdb_in_zone(x, 'zone')`, which the engine alone writes: `x`, and the
/// zone it is evaluated in, whatever the session's.
fn in_its_own_zone<'a>(func: &TextFunc, args: &'a [Expr]) -> Option<(&'a Expr, crate::core::session_zone::SessionZone)> {
    let TextFunc::Pg(crate::core::rql::pg_functions::PgFunc::More(index)) = func else { return None };
    if !crate::core::rql::pg_functions::more::is_in_zone(*index) {
        return None;
    }
    let [inner, Expr::Literal { bytes, db_type: DbType::STRING }] = args else { return None };
    let (zone, _) = crate::core::session_zone::parse(std::str::from_utf8(bytes).ok()?).ok()?;
    Some((inner, zone))
}

/// `expr`, evaluated under UTC whatever the session's zone.
pub(crate) fn under_utc(expr: Expr) -> Expr {
    match crate::core::rql::pg_functions::more::find("__RDB_IN_ZONE", 2) {
        Some(Ok(index)) => Expr::Call(
            TextFunc::Pg(crate::core::rql::pg_functions::PgFunc::More(index)),
            vec![expr, Expr::Literal { bytes: b"UTC".to_vec(), db_type: DbType::STRING }],
        ),
        _ => expr,
    }
}

/// `expr`, an `UPDATE`'s, evaluated over the row as the statement leaves it
/// and not as it was.
pub(crate) fn over_new_row(expr: Expr) -> Expr {
    match crate::core::rql::pg_functions::more::find("__RDB_OF_NEW_ROW", 1) {
        Some(Ok(index)) => Expr::Call(TextFunc::Pg(crate::core::rql::pg_functions::PgFunc::More(index)), vec![expr]),
        _ => expr,
    }
}

/// What [`over_new_row`] was given; `None` for any other expression.
pub(crate) fn of_new_row(expr: &Expr) -> Option<&Expr> {
    let Expr::Call(TextFunc::Pg(crate::core::rql::pg_functions::PgFunc::More(index)), args) = expr else { return None };
    if !crate::core::rql::pg_functions::more::is_of_new_row(*index) {
        return None;
    }
    args.first()
}

/// The column and the list of `__rdb_in_keys(column, n)`
/// (`rql::key_set`), while the list is held; `None` for anything else.
pub(crate) fn keys_test(expr: &Expr) -> Option<(&SchemaField, std::sync::Arc<crate::core::rql::key_set::KeySet>)> {
    let Expr::Call(TextFunc::Pg(crate::core::rql::pg_functions::PgFunc::More(index)), args) = expr else { return None };
    if !crate::core::rql::pg_functions::is_keys_test(*index) {
        return None;
    }
    let [Expr::Column(field), id] = args.as_slice() else { return None };
    let Expr::Literal { bytes, db_type } = id else { return None };
    let id = as_i64(&Value::Data { bytes: bytes.clone(), db_type: db_type.clone() })?;
    Some((field, crate::core::rql::key_set::find(id as u64)?))
}

pub fn columns_of(expr: &Expr) -> Vec<SchemaField> {
    fn walk(expr: &Expr, out: &mut Vec<SchemaField>) {
        crate::core::stack_limit::must();
        match expr {
            Expr::Column(field) => {
                if !out.iter().any(|f| f.name == field.name) {
                    out.push(field.clone());
                }
            }
            Expr::Null | Expr::Literal { .. } | Expr::Scalar(_) => {}
            Expr::JsonPath { column, .. } => {
                if !out.iter().any(|f| f.name == column.name) {
                    out.push(column.clone());
                }
            }
            Expr::PathOf { base, .. } => walk(base, out),
            Expr::DynamicPath { base, keys, .. } => {
                walk(base, out);
                for key in keys {
                    walk(key, out);
                }
            }
            Expr::Concat(a, b) => {
                walk(a, out);
                walk(b, out);
            }
            Expr::Call(_, args) => {
                for arg in args {
                    walk(arg, out);
                }
            }
            Expr::Coalesce(args) | Expr::Least(args) | Expr::Greatest(args) => {
                for arg in args {
                    walk(arg, out);
                }
            }
            Expr::NullIf(a, b) | Expr::Mod(a, b) => {
                walk(a, out);
                walk(b, out);
            }
            Expr::Arith(a, _, b) => {
                walk(a, out);
                walk(b, out);
            }
            Expr::Cast(inner, _) => walk(inner, out),
            Expr::NumericCast { value, .. } | Expr::TypmodCast { value, .. } => walk(value, out),
            Expr::Truth(cond) => {
                for field in cond_columns(cond) {
                    if !out.iter().any(|f| f.name == field.name) {
                        out.push(field);
                    }
                }
            }
            Expr::Case { whens, otherwise } => {
                fn walk_cond(cond: &Cond, out: &mut Vec<SchemaField>) {
                    crate::core::stack_limit::must();
                    match cond {
                        Cond::Cmp(c) => {
                            walk(&c.left, out);
                            if let Some(right) = &c.right {
                                walk(right, out);
                            }
                        }
                        Cond::And(parts) | Cond::Or(parts) => {
                            for part in parts {
                                walk_cond(part, out);
                            }
                        }
                        Cond::Not(inner) => walk_cond(inner, out),
                    }
                }
                for (condition, result) in whens {
                    walk_cond(condition, out);
                    walk(result, out);
                }
                if let Some(other) = otherwise {
                    walk(other, out);
                }
            }
            Expr::ByKey(values) => {
                for field in values.reads() {
                    if !out.iter().any(|f| f.name == field.name) {
                        out.push(field.clone());
                    }
                }
            }
        }
    }
    let mut out = Vec::new();
    walk(expr, &mut out);
    out
}

/// The type an expression yields, worked out without evaluating it.
///
/// Needed because a select item's type has to be reported in the row
/// description before any row exists. It follows the same rules `eval` does, so
/// the declared type and the produced bytes agree.
/// Re-types quoted literals to match the other arguments of the same call.
///
/// `COALESCE`, `LEAST`, `GREATEST` and `NULLIF` require their arguments to
/// agree, and each is parsed on its own — so `'2026-08-22 10:00:00'` became a
/// `STRING` while the column beside it was a `DATETIME`. The call then yielded
/// the text bytes, which written into an eight-byte timestamp slot read back as
/// the year 105224, and in a projection came back empty. Reported as success in
/// both cases.
///
/// Only quoted literals move. A column's type is a fact, and a number is
/// already typed.
fn unify_literal_types(args: &mut [Expr]) {
    args.iter_mut().for_each(marked_instant);
    // Beside timestamps a literal is read as their common type is: its zone
    // discarded for a `timestamp` (`coalesce(a, '… 10:00+02')`), applied for
    // a `timestamptz` (`common_timestamp`).
    let timestamps = args.iter().any(|a| !matches!(a, Expr::Null | Expr::Literal { .. }) && static_type(a) == DbType::DATETIME);
    let target = if timestamps {
        Some(if common_timestamp(args.iter()) { DbType::TIMESTAMP } else { DbType::DATETIME })
    } else {
        args.iter().find_map(|a| match a {
            Expr::Column(field) if field.db_type != DbType::STRING => Some(field.literal_type()),
            Expr::Cast(_, db_type) if *db_type != DbType::STRING => Some(db_type.clone()),
            _ => None,
        })
    };
    let Some(target) = target else { return };

    for arg in args.iter_mut() {
        let Expr::Literal { bytes, db_type } = arg else {
            continue;
        };
        if *db_type != DbType::STRING {
            continue;
        }
        let text = String::from_utf8_lossy(bytes).to_string();
        if let Some(encoded) =
            crate::core::value_codec::encode_literal(&target, text.trim_matches('\''))
        {
            *bytes = encoded;
            // A `timestamp` value is stored as the `DATETIME` it is.
            *db_type = if target == DbType::TIMESTAMP { DbType::DATETIME } else { target.clone() };
        }
    }
}

pub fn static_type(expr: &Expr) -> DbType {
    crate::core::stack_limit::must();
    match expr {
        Expr::Truth(_) => DbType::BOOL,
        Expr::Null => DbType::STRING,
        Expr::Literal { db_type, .. } => db_type.clone(),
        Expr::Column(field) if field.cidr => DbType::CIDR,
        Expr::Column(field) => field.db_type.clone(),
        // `->>` is text by definition; `->` stays a document.
        // Of a `json` column, `->` is the member's text too, typed `json`
        // (`yields_json_text`).
        Expr::JsonPath { as_text, column, .. } => {
            if *as_text || column.json_text {
                DbType::STRING
            } else {
                DbType::JSONB
            }
        }
        // As a column's path: `->>` text, `->` the base's own kind, a `json`
        // one travelling as text (`yields_json_text`).
        Expr::PathOf { base, as_text, .. } | Expr::DynamicPath { base, as_text, .. } => {
            if *as_text || yields_json_text(base) {
                DbType::STRING
            } else {
                DbType::JSONB
            }
        }
        Expr::Scalar(func) => match func {
            crate::core::rql::aggregate::ScalarFunc::Now
            | crate::core::rql::aggregate::ScalarFunc::StatementTimestamp
            | crate::core::rql::aggregate::ScalarFunc::ClockTimestamp => DbType::DATETIME,
            crate::core::rql::aggregate::ScalarFunc::CurrentDate => DbType::DATETIME,
            crate::core::rql::aggregate::ScalarFunc::GenRandomUuid => DbType::STRING,
            crate::core::rql::aggregate::ScalarFunc::UuidV7 => DbType::UUID,
            crate::core::rql::aggregate::ScalarFunc::Version => DbType::STRING,
        },
        // A `timestamp` is stored as the `DATETIME` it is; `yields_timestamp`
        // says which of the two it is.
        Expr::Cast(_, DbType::TIMESTAMP) => DbType::DATETIME,
        // A `json` value travels as the text it is (`yields_json_text`).
        Expr::Cast(_, DbType::JSONTEXT) => DbType::STRING,
        Expr::Cast(_, db_type) => db_type.clone(),
        Expr::NumericCast { .. } => DbType::DECIMAL,
        Expr::TypmodCast { typmod: CastTypmod::IntegerBits(_), .. } => DbType::BIT,
        Expr::TypmodCast { value, .. } => static_type(value),
        // Each side typed once: the guards asked up to three times a side,
        // recursively, and a chain of `||` grew as three to its length.
        Expr::Concat(lhs, rhs) => concat_type(lhs, &static_type(lhs), rhs, &static_type(rhs)),
        Expr::Call(TextFunc::ColumnSize | TextFunc::RelationSize, _) => DbType::I64,
        Expr::Call(TextFunc::Btrim | TextFunc::Ltrim | TextFunc::Rtrim, args)
            if args.len() == 2 && static_type(&args[0]) == DbType::BYTEA =>
        {
            DbType::BYTEA
        }
        // An interval is truncated as one, and a time of day as the interval
        // it is cast to.
        Expr::Call(TextFunc::DateTrunc, args)
            if args.get(1).is_some_and(|a| matches!(static_type(a), DbType::INTERVAL | DbType::TIME)) =>
        {
            DbType::INTERVAL
        }
        Expr::Call(TextFunc::DateTrunc, _) => DbType::DATETIME,
        // `double precision`, which is what PostgreSQL's own `EXTRACT` returned
        // before it moved to `numeric`, and what every driver decodes without a
        // decimal type.
        Expr::Call(TextFunc::ExtractField, _) => DbType::DECIMAL,
        Expr::Call(TextFunc::DatePart, _) => DbType::F64,
        Expr::Call(TextFunc::UuidExtractTimestamp, _) => DbType::DATETIME,
        Expr::Call(TextFunc::UuidExtractVersion, _) => DbType::I16,
        // `integer`, as PostgreSQL's length family returns.
        Expr::Call(TextFunc::Length | TextFunc::OctetLength, _) => DbType::I32,
        // `array_length`'s and `array_ndims`'s `integer`: typed as text, an
        // emptiness test (`array_length(a, 1) = 0`, `psql`'s `\l`) was
        // refused as `text = integer`.
        Expr::Call(TextFunc::ArrayLength | TextFunc::ArrayNdims, _) => DbType::I32,
        Expr::Call(TextFunc::TsMatchVq | TextFunc::TsMatchTq | TextFunc::TsMatchTt, _) => DbType::BOOL,
        Expr::Call(TextFunc::TsRank, _) => DbType::F32,
        Expr::Call(TextFunc::ToTsVector, _) => DbType::TSVECTOR,
        // The argument's own type, as PostgreSQL's `abs` family returns.
        Expr::Call(TextFunc::Abs, args) => args.first().map(static_type).unwrap_or(DbType::I32),
        Expr::Call(TextFunc::Bucket, _) => DbType::I64,
        // The argument's own type: what SQL Server's `ROUND` returns.
        Expr::Call(TextFunc::RoundKept | TextFunc::TruncKept, args) => args.first().map(static_type).unwrap_or(DbType::DECIMAL),
        // `round(numeric)` and `round(…, places)` are NUMERIC; `round` of an
        // integer or a float alone is `double precision`.
        Expr::Call(TextFunc::Round | TextFunc::Trunc, args) => {
            if args.len() == 1 && args.first().map(static_type) != Some(DbType::DECIMAL) {
                DbType::F64
            } else {
                DbType::DECIMAL
            }
        }
        Expr::Call(
            TextFunc::RegexpLike
            | TextFunc::CheckRegexpLike
            | TextFunc::CheckRegexpUncertain
            | TextFunc::Like
            | TextFunc::ILike
            | TextFunc::JsonbContains
            | TextFunc::JsonbHasKey,
            _,
        ) => DbType::BOOL,
        Expr::Call(TextFunc::Pg(func), args) => crate::core::rql::pg_functions::result_type(*func, args),
        Expr::Call(_, _) => DbType::STRING,
        // The branches are resolved to one type the way PostgreSQL's
        // `select_common_type` does — see `common_type`.
        Expr::Coalesce(args) | Expr::Least(args) | Expr::Greatest(args) => {
            common_type(args.iter()).0
        }
        // NULLIF's result is its first argument, typed as that argument
        // resolves on its own.
        Expr::NullIf(lhs, _) => common_type(std::iter::once(&**lhs)).0,
        // The wider operand's type, as `%` has (`wider_integer`).
        Expr::Mod(lhs, rhs) => {
            let rank = |e: &Expr| match static_type(e) {
                DbType::I8 | DbType::U8 | DbType::I16 => 1,
                DbType::I32 | DbType::U16 => 2,
                _ => 3,
            };
            match rank(lhs).max(rank(rhs)) {
                1 => DbType::I16,
                2 => DbType::I32,
                _ => DbType::I64,
            }
        }
        Expr::Case { whens, otherwise } => {
            common_type(
                whens
                    .iter()
                    .map(|(_, e)| e)
                    .chain(otherwise.iter().map(|b| b.as_ref())),
            )
            .0
        }
        Expr::ByKey(values) => common_type(std::iter::once(values.sample())).0,
        // Mirrors `arith`: a float on either side makes the result a float,
        // then a NUMERIC on either side a NUMERIC, and everything else is
        // done in i64.
        Expr::Arith(lhs, op, rhs) => {
            // Each operand typed once. The tests of the two ask an operand's
            // type up to fifteen times, and asking recursed: a product nested
            // three deep (TPC-H Q1's `price * (1 - discount) * (1 + tax)`) was
            // typed thousands of times a value, 68% of the query.
            arith_type_of(lhs, static_type(lhs), *op, rhs, static_type(rhs))
        }
    }
}

/// The [`static_type`] of `lhs || rhs`, whose sides are of the types `lt` and
/// `rt`.
fn concat_type(lhs: &Expr, lt: &DbType, rhs: &Expr, rt: &DbType) -> DbType {
    let written = |e: &Expr| matches!(e, Expr::Literal { db_type: DbType::STRING, .. });
    if concat_is_jsonb(lhs, lt, rhs, rt) {
        DbType::JSONB
    } else if *lt == DbType::TSVECTOR && *rt == DbType::TSVECTOR {
        DbType::TSVECTOR
    } else if *lt == DbType::ARRAY || *rt == DbType::ARRAY {
        DbType::ARRAY
    } else if (*lt == DbType::BYTEA || written(lhs))
        && (*rt == DbType::BYTEA || written(rhs))
        && (*lt == DbType::BYTEA || *rt == DbType::BYTEA)
    {
        DbType::BYTEA
    } else {
        DbType::STRING
    }
}

/// The [`static_type`] of `lhs op rhs`, whose sides are of the types `lt` and
/// `rt`.
fn arith_type_of(lhs: &Expr, lt: DbType, op: ArithOp, rhs: &Expr, rt: DbType) -> DbType {
    // `v + NULL`: the constant has no type of its own, PostgreSQL gives it
    // the other operand's. As text it made an `integer` a `bigint`.
    match (lhs, rhs) {
        (Expr::Null, _) if matches!(rt, DbType::I16 | DbType::I32 | DbType::F32) => rt,
        (_, Expr::Null) if matches!(lt, DbType::I16 | DbType::I32 | DbType::F32) => lt,
        _ => arith_type(lt, op, rt),
    }
}

/// [`arith_type_of`] by the types of the sides alone.
fn arith_type(lt: DbType, op: ArithOp, rt: DbType) -> DbType {
    if crate::core::rql::pg_functions::is_range(&lt) {
        return lt;
    }
    let either = |t: DbType| lt == t || rt == t;
    // `vector op vector` is a vector, `halfvec op halfvec` a halfvec
    // (`vector_arith`).
    if either(DbType::VECTOR) {
        return DbType::VECTOR;
    }
    if either(DbType::HALFVEC) {
        return DbType::HALFVEC;
    }
    // An address moved is an address; two are a number apart.
    let address = |t: &DbType| matches!(t, DbType::INET | DbType::CIDR);
    if address(&lt) || address(&rt) {
        return if address(&lt) && address(&rt) { DbType::I64 } else { DbType::INET };
    }
    let timestamp = |t: &DbType| matches!(t, DbType::DATETIME);
    // The same ranks as `wider_integer`, unsigned types one up.
    let rank = |t: &DbType| match t {
        DbType::I8 | DbType::U8 => 1,
        DbType::I16 => 2,
        DbType::I32 | DbType::U16 => 3,
        _ => 4,
    };
    // An integer literal carries PostgreSQL's own type — `int4` when it
    // fits, `int8` when it does not — so the plain ranks give PostgreSQL's
    // answer: `counter - 1` over an `int4` stays `int4`, `smallint * 2` is
    // `int4`, and `n * 3000000000` is `int8`. A literal used to take the
    // other operand's rank whatever its value, which described that last
    // product as `int4`; `eval` computed it in `int8`, and the row went out
    // as its low four bytes.
    let date = |t: &DbType| matches!(t, DbType::DATE);
    if date(&lt) || date(&rt) {
        // Mirrors `date_arith`, and PostgreSQL's operators: a day count moves
        // a date and leaves a date, two dates differ by a day count, and an
        // interval or a time of day makes it a timestamp.
        let other = if date(&lt) { &rt } else { &lt };
        return match other {
            DbType::DATE => DbType::I32,
            DbType::DATETIME if matches!(op, ArithOp::Sub) => DbType::INTERVAL,
            DbType::DATETIME | DbType::INTERVAL => DbType::DATETIME,
            DbType::TIME if matches!(op, ArithOp::Add) || date(&lt) => DbType::DATETIME,
            // `date + timetz`: a `timestamptz` (not a `timestamp`:
            // `yields_timestamp` answers false for it).
            DbType::TIMETZ if matches!(op, ArithOp::Add) => DbType::DATETIME,
            _ => DbType::DATE,
        };
    }
    // A time of day moved by an interval is a time of day; two of them differ
    // by an interval (`time_pl_interval`, `time_mi_time`).
    // A timestamp moved by either stays one.
    let time = |t: &DbType| matches!(t, DbType::TIME);
    if (time(&lt) || time(&rt)) && !timestamp(&lt) && !timestamp(&rt) {
        return if time(&lt) && time(&rt) { DbType::INTERVAL } else { DbType::TIME };
    }
    if timestamp(&lt) && timestamp(&rt) && matches!(op, ArithOp::Sub) {
        // The difference of two instants is a span, not a bigint. It was
        // described as `int8` before the type existed, and a client asking to
        // decode a duration refused the column.
        DbType::INTERVAL
    } else if timestamp(&lt) || timestamp(&rt) {
        DbType::DATETIME
    } else if matches!((&lt, &rt), (DbType::INTERVAL, DbType::INTERVAL)) {
        DbType::INTERVAL
    } else if either(DbType::INTERVAL) && matches!(op, ArithOp::Mul | ArithOp::Div) {
        DbType::INTERVAL
    } else if matches!((&lt, &rt), (DbType::F32, DbType::F32)) {
        // `real op real` is `real`, as PostgreSQL's `float4pl` and its
        // siblings are; a `real` with anything else is double.
        DbType::F32
    } else if matches!(lt, DbType::F32 | DbType::F64) || matches!(rt, DbType::F32 | DbType::F64) {
        DbType::F64
    } else if either(DbType::DECIMAL) {
        DbType::DECIMAL
    } else {
        // Mirrors `wider_integer`: the result keeps the wider operand's type
        // rather than widening everything to `bigint`.
        match rank(&lt).max(rank(&rt)) {
            1 | 2 => DbType::I16,
            3 => DbType::I32,
            _ => DbType::I64,
        }
    }
}

/// The scale PostgreSQL displays a `NUMERIC` expression at, where it does not
/// depend on the values: a constant's own places, a column's declared `s`, 0
/// for an integer, the larger of the two for `+`, `-` and `%`, and their sum
/// for `*`. `20.17` for `14 * 1.37 + 0.99`, and `1.650` for a `NUMERIC(10,2)`
/// times `1.5`.
///
/// `None` where it is not known before the row is: a quotient (PostgreSQL
/// picks its places from the operands' magnitudes), an unconstrained `NUMERIC`
/// column (whose values each carry their own), anything that is not a
/// `NUMERIC`. Those are evaluated, and rendered, at the engine scale.
///
/// A product is computed at the engine scale, so its places stop there. A
/// constant's places are those its value needs, so `1.50` counts as `1.5`.
pub fn display_scale(expr: &Expr) -> Option<u32> {
    crate::core::stack_limit::must();
    use crate::core::value_codec::DECIMAL_SCALE;
    let integer = |t: &DbType| {
        matches!(
            t,
            DbType::I8 | DbType::I16 | DbType::I32 | DbType::I64 | DbType::U8 | DbType::U16 | DbType::U32 | DbType::U64
        )
    };
    match expr {
        Expr::Literal {
            bytes,
            db_type: DbType::DECIMAL,
        } => {
            let mut raw = i128::from_le_bytes(bytes.as_slice().try_into().ok()?);
            let mut scale = DECIMAL_SCALE;
            while scale > 0 && raw % 10 == 0 {
                raw /= 10;
                scale -= 1;
            }
            Some(scale)
        }
        Expr::Literal { db_type, .. } if integer(db_type) => Some(0),
        Expr::Column(field) if field.db_type == DbType::DECIMAL => field.scale,
        Expr::Column(field) if integer(&field.db_type) => Some(0),
        Expr::Arith(lhs, op, rhs) if static_type(expr) == DbType::DECIMAL => {
            let (l, r) = (display_scale(lhs)?, display_scale(rhs)?);
            match op {
                ArithOp::Add | ArithOp::Sub | ArithOp::Rem => Some(l.max(r)),
                ArithOp::Mul => Some((l + r).min(DECIMAL_SCALE)),
                ArithOp::Div => None,
            }
        }
        Expr::Arith(..) if integer(&static_type(expr)) => Some(0),
        Expr::Call(TextFunc::Abs, args) => args.first().and_then(display_scale),
        // A date's epoch has no fraction, and PostgreSQL shows it with none.
        Expr::Call(TextFunc::ExtractField, args) => args.first().and_then(field_literal).map(|field| {
            if field == "EPOCH" && args.get(1).map(static_type) == Some(DbType::DATE) { 0 } else { field_scale(field) }
        }),
        Expr::Call(TextFunc::Round | TextFunc::Trunc, args) if static_type(expr) == DbType::DECIMAL => match args.get(1) {
            None => Some(0),
            Some(places) => round_places(places).map(|p| p.max(0) as u32).filter(|s| *s <= DECIMAL_SCALE),
        },
        // The places the argument is shown at: its type is kept.
        Expr::Call(TextFunc::RoundKept | TextFunc::TruncKept, args) => args.first().and_then(display_scale),
        Expr::NumericCast { scale, .. } => Some(*scale),
        // A cast to plain `numeric` keeps the places of an exact value.
        Expr::Cast(inner, DbType::DECIMAL)
            if matches!(static_type(inner), DbType::DECIMAL) || integer(&static_type(inner)) =>
        {
            display_scale(inner)
        }
        _ => None,
    }
}

/// A `NUMERIC` value, computed at the engine scale, brought to the display
/// scale its expression was given; anything else unchanged. Exact for every
/// scale [`display_scale`] gives, which never exceeds the engine's.
pub fn at_display_scale(value: Value, scale: Option<u32>) -> Result<Value, String> {
    use crate::core::value_codec::DECIMAL_SCALE;
    let Some(scale) = scale.filter(|s| *s != DECIMAL_SCALE) else {
        return Ok(value);
    };
    match value {
        Value::Data {
            bytes,
            db_type: DbType::DECIMAL,
        } if bytes.len() == 16 => {
            let raw = i128::from_le_bytes(bytes.as_slice().try_into().expect("sixteen bytes"));
            let shown = round_decimal(raw, DECIMAL_SCALE, scale)
                .ok_or_else(|| "value overflows numeric format".to_string())?;
            Ok(Value::Data {
                bytes: shown.to_le_bytes().to_vec(),
                db_type: DbType::DECIMAL,
            })
        }
        other => Ok(other),
    }
}

/// `a op b` with a vector on at least one side: pgvector defines `+`, `-`
/// and `*` of two vectors, element by element, and nothing else. An untyped
/// literal (`'[1,2,3]'`) or a `real[]` beside a vector is read as one.
fn vector_arith(a: &Value, op: ArithOp, b: &Value) -> Result<Value, String> {
    use crate::core::vector::Elementwise;
    let vectorish = |v: &Value| matches!(v.db_type(), Some(DbType::VECTOR | DbType::HALFVEC | DbType::STRING | DbType::ARRAY));
    let element = match op {
        ArithOp::Add => Some(Elementwise::Add),
        ArithOp::Sub => Some(Elementwise::Sub),
        ArithOp::Mul => Some(Elementwise::Mul),
        _ => None,
    };
    let (Some(element), true, true) = (element, vectorish(a), vectorish(b)) else {
        let name = |v: &Value| match v.db_type() {
            Some(t) => crate::core::value_codec::pg_input_type_name(t),
            None => "unknown",
        };
        return Err(format!("operator does not exist: {} {} {}", name(a), op.symbol(), name(b)));
    };
    let x = crate::core::rql::pg_functions::vector_of(a)?;
    let y = crate::core::rql::pg_functions::vector_of(b)?;
    let out = crate::core::vector::elementwise(element, &x, &y)?;
    // Two halfvecs (or a halfvec and a literal) make a halfvec.
    let full = matches!(a.db_type(), Some(DbType::VECTOR)) || matches!(b.db_type(), Some(DbType::VECTOR));
    if !full {
        let bytes = crate::core::vector::encode_half(&out)?;
        return Ok(Value::Data { bytes, db_type: DbType::HALFVEC });
    }
    let bytes = crate::core::vector::encode(&out).ok_or("a vector result could not be stored")?;
    Ok(Value::Data { bytes, db_type: DbType::VECTOR })
}

/// Applies a binary arithmetic operator to two non-NULL values.
///
/// Integers stay integers and floats stay floats; a mixed pair is done in
/// floating point, which is the only common type the two have. Anything else —
/// `DECIMAL` above all, whose scaled representation would need its own
/// handling — is refused rather than decoded as though it were an integer,
/// because reading scaled cents as a plain `i64` would return a number that is
/// wrong by a factor of the scale and report success.
pub(crate) fn arith(a: &Value, op: ArithOp, b: &Value) -> Result<Value, String> {
    // `+`, `-`, `*` of two vectors: element by element, as pgvector's
    // `vector_add`, `vector_sub`, `vector_mul`.
    let vector_like = |v: &Value| matches!(v.db_type(), Some(DbType::VECTOR | DbType::HALFVEC | DbType::SPARSEVEC));
    if vector_like(a) || vector_like(b) {
        return vector_arith(a, op, b);
    }
    // `*`, `+`, `-` of two ranges: their intersection, union, difference.
    if let (Value::Data { bytes: x, db_type: t }, Value::Data { bytes: y, db_type: u }) = (a, b)
        && (crate::core::rql::pg_functions::is_range(t) || crate::core::rql::pg_functions::is_range(u))
    {
        let symbol = op.symbol();
        // An untyped literal beside a range is that range type, as
        // PostgreSQL resolves `r * '[5,25)'`.
        let coerce = |bytes: &[u8], range: &DbType| -> Result<Vec<u8>, String> {
            std::str::from_utf8(bytes)
                .ok()
                .and_then(|text| crate::core::pg_types::parse_range(range, text))
                .ok_or_else(|| format!("malformed range literal: \"{}\"", String::from_utf8_lossy(bytes)))
        };
        let is_range = crate::core::rql::pg_functions::is_range;
        let (x, y, t, u): (Vec<u8>, Vec<u8>, &DbType, &DbType) = match (t, u) {
            (DbType::STRING, range) if is_range(range) => (coerce(x, range)?, y.to_vec(), range, u),
            (range, DbType::STRING) if is_range(range) => (x.to_vec(), coerce(y, range)?, t, range),
            _ => (x.to_vec(), y.to_vec(), t, u),
        };
        let (x, y) = (&x, &y);
        if t != u || !matches!(op, ArithOp::Add | ArithOp::Sub | ArithOp::Mul) {
            return Err(format!(
                "operator does not exist: {} {symbol} {}",
                crate::core::value_codec::pg_input_type_name(t),
                crate::core::value_codec::pg_input_type_name(u)
            ));
        }
        let bytes = crate::core::range_ops::set_operation(&symbol.to_string(), t, x, y)?;
        return Ok(Value::Data { bytes, db_type: t.clone() });
    }
    let float_operand = |v: &Value| {
        matches!(
            v,
            Value::Data {
                db_type: DbType::F32 | DbType::F64,
                ..
            }
        )
    };
    let is_timestamp = |v: &Value| {
        matches!(
            v,
            Value::Data {
                db_type: DbType::DATETIME,
                ..
            }
        )
    };
    let is_interval = |v: &Value| {
        matches!(
            v,
            Value::Data {
                db_type: DbType::INTERVAL,
                ..
            }
        )
    };

    if let Some(answer) = infinite_arith(a, op, b) {
        return answer;
    }
    let is_address = |v: &Value| matches!(v.db_type(), Some(DbType::INET | DbType::CIDR));
    if is_address(a) || is_address(b) {
        return address_arith(a, op, b);
    }
    if matches!(a.db_type(), Some(DbType::DATE)) || matches!(b.db_type(), Some(DbType::DATE)) {
        return date_arith(a, op, b);
    }

    // A time of day ± an interval wraps around midnight, an interval's months
    // and days being whole days that leave the clock where it was; two times
    // differ by an interval. As PostgreSQL's `time_pl_interval` and
    // `time_mi_time`; it was "'+' needs numeric operands".
    let time_of = |v: &Value| match v {
        Value::Data { bytes, db_type: DbType::TIME } => bytes.get(..8).and_then(|b| b.try_into().ok()).map(i64::from_be_bytes),
        _ => None,
    };
    // Beside a timestamp a time is the interval PostgreSQL casts it to.
    let as_span = |v: &Value| {
        time_of(v).map(|micros| Value::Data {
            bytes: crate::core::pg_types::encode_interval(crate::core::pg_types::Interval { months: 0, days: 0, micros }),
            db_type: DbType::INTERVAL,
        })
    };
    if is_timestamp(a) && let Some(span) = as_span(b) {
        return arith(a, op, &span);
    }
    if is_timestamp(b) && matches!(op, ArithOp::Add) && let Some(span) = as_span(a) {
        return arith(b, op, &span);
    }
    if time_of(a).is_some() || time_of(b).is_some() {
        const DAY: i64 = 86_400_000_000;
        let span = |v: &Value| match v {
            Value::Data { bytes, db_type: DbType::INTERVAL } => crate::core::pg_types::decode_interval(bytes).map(|i| i.micros),
            other => as_i64(other),
        };
        for v in [a, b] {
            if matches!(v, Value::Data { bytes, db_type: DbType::INTERVAL } if endless_interval(bytes).is_some()) {
                return Err(match op {
                    ArithOp::Sub => "cannot subtract infinite interval from time",
                    _ => "cannot add infinite interval to time",
                }
                .to_string());
            }
        }
        let clock = |micros: i64| Value::Data { bytes: micros.rem_euclid(DAY).to_be_bytes().to_vec(), db_type: DbType::TIME };
        return match (time_of(a), time_of(b), op) {
            (Some(x), Some(y), ArithOp::Sub) => Ok(Value::Data {
                bytes: crate::core::pg_types::encode_interval(crate::core::pg_types::Interval { months: 0, days: 0, micros: x - y }),
                db_type: DbType::INTERVAL,
            }),
            (Some(x), None, ArithOp::Add | ArithOp::Sub) if is_interval(b) => {
                let d = span(b).ok_or("an interval could not be read")?;
                Ok(clock(if matches!(op, ArithOp::Add) { x.wrapping_add(d) } else { x.wrapping_sub(d) }))
            }
            (None, Some(y), ArithOp::Add) if is_interval(a) => Ok(clock(y.wrapping_add(span(a).ok_or("an interval could not be read")?))),
            _ => Err(format!(
                "operator does not exist: {} {} {}",
                if time_of(a).is_some() { "time without time zone" } else { "number" },
                op.symbol(),
                if time_of(b).is_some() { "time without time zone" } else { "number" }
            )),
        };
    }

    // Interval ± interval is an interval, with the three fields kept apart —
    // a month is not thirty days, and collapsing them here would make
    // `INTERVAL '1 month' + INTERVAL '1 day'` print as 31 days.
    if is_interval(a) && is_interval(b) {
        if !matches!(op, ArithOp::Add | ArithOp::Sub) {
            return Err(format!(
                "'{}' is not defined for two intervals",
                op.symbol()
            ));
        }
        let (Value::Data { bytes: x, .. }, Value::Data { bytes: y, .. }) = (a, b) else {
            return Err("an interval has no value".to_string());
        };
        let (Some(x), Some(y)) = (
            crate::core::pg_types::decode_interval(x),
            crate::core::pg_types::decode_interval(y),
        ) else {
            return Err("an interval could not be read".to_string());
        };
        // Checked, as PostgreSQL's `interval_pl`: past a field's range is
        // "interval out of range", never a wrapped value.
        let sum = if matches!(op, ArithOp::Add) { x.plus(y) } else { x.minus(y) }.ok_or("interval out of range")?;
        return Ok(Value::Data {
            bytes: crate::core::pg_types::encode_interval(sum),
            db_type: DbType::INTERVAL,
        });
    }

    // `interval * n`, `n * interval`, `interval / n`: PostgreSQL's
    // `interval_mul` and `interval_div`, a fraction of a month carried into
    // days and of a day into the time (`pg_types::interval_div`).
    if (is_interval(a) || is_interval(b)) && matches!(op, ArithOp::Mul | ArithOp::Div) {
        let (span, number) = if is_interval(a) { (a, b) } else { (b, a) };
        if is_interval(number) || (matches!(op, ArithOp::Div) && !is_interval(a)) {
            return Err(format!("operator does not exist: {} {} {}", if is_interval(a) { "interval" } else { "number" }, op.symbol(), "interval"));
        }
        let Value::Data { bytes, .. } = span else {
            return Ok(Value::Null);
        };
        let iv = crate::core::pg_types::decode_interval(bytes).ok_or("an interval could not be read")?;
        let factor = match number {
            Value::Null => return Ok(Value::Null),
            Value::Data { bytes, db_type: DbType::DECIMAL } => decimal_value_as_pgnum(bytes)?.to_text().parse::<f64>().map_err(|e| e.to_string())?,
            other => as_f64(other).ok_or_else(|| format!("'{}' needs a number beside an interval", op.symbol()))?,
        };
        let scaled = match op {
            ArithOp::Div if factor == 0.0 => return Err("division by zero".to_string()),
            ArithOp::Div => crate::core::pg_types::interval_div(iv, factor),
            _ => crate::core::pg_types::interval_mul(iv, factor),
        }
        .ok_or("interval out of range")?;
        return Ok(Value::Data { bytes: crate::core::pg_types::encode_interval(scaled), db_type: DbType::INTERVAL });
    }

    // A timestamp plus an interval is a timestamp; the difference of two
    // timestamps is an interval. Getting the resulting *type* wrong would hand
    // a DATETIME column a bare integer, or describe a duration as a bigint.
    if is_timestamp(a) || is_timestamp(b) {
        if !matches!(op, ArithOp::Add | ArithOp::Sub) {
            return Err(format!("'{}' is not defined for a timestamp", op.symbol()));
        }
        // `interval + timestamp` is PostgreSQL's too (`interval_pl_timestamp`),
        // the same instant as the other way round; it was refused.
        if matches!(op, ArithOp::Add) && is_interval(a) && is_timestamp(b) {
            return arith(b, op, a);
        }

        // An interval operand may be a real `INTERVAL` value or the plain
        // microsecond count an `INTERVAL '…'` literal parses to. Only the
        // former can carry months and days, which shift the calendar rather
        // than a fixed number of microseconds.
        if is_timestamp(a) && is_interval(b) {
            let (Some(instant), Value::Data { bytes, .. }) = (as_i64(a), b) else {
                return Err("a timestamp can only be offset by an interval".to_string());
            };
            let Some(mut span) = crate::core::pg_types::decode_interval(bytes) else {
                return Err("an interval could not be read".to_string());
            };
            if matches!(op, ArithOp::Sub) {
                span = span.negated().ok_or("interval out of range")?;
            }
            let shifted = crate::core::pg_types::moved_timestamp(instant, span)
                .ok_or_else(|| "timestamp out of range".to_string())?;
            return Ok(Value::Data {
                bytes: shifted.to_le_bytes().to_vec(),
                db_type: DbType::DATETIME,
            });
        }

        // Beside a number there is no such operator: the number was taken
        // for microseconds.
        let number = |v: &Value| match v {
            Value::Data { db_type: t @ (DbType::I8 | DbType::I16 | DbType::I32 | DbType::I64 | DbType::DECIMAL | DbType::F32 | DbType::F64 | DbType::BOOL), .. } => {
                Some(crate::core::value_codec::pg_input_type_name(t))
            }
            _ => None,
        };
        if (number(a).is_some() || number(b).is_some()) && !crate::core::statement_clock::front_end() {
            const OF: &str = "timestamp without time zone";
            return Err(format!("operator does not exist: {} {} {}", number(a).unwrap_or(OF), op.symbol(), number(b).unwrap_or(OF)));
        }
        let (Some(x), Some(y)) = (as_i64(a), as_i64(b)) else {
            return Err("a timestamp can only be offset by an interval".to_string());
        };
        let value = match op {
            ArithOp::Add => x.checked_add(y),
            _ => x.checked_sub(y),
        }
        .ok_or_else(|| "timestamp out of range".to_string())?;

        // Subtracting one timestamp from another leaves an interval, not a
        // point in time — and not a bigint either, which is what it used to
        // report before the type existed.
        if is_timestamp(a) && is_timestamp(b) && matches!(op, ArithOp::Sub) {
            return Ok(Value::Data {
                bytes: crate::core::pg_types::encode_interval(crate::core::pg_types::interval_between(value)),
                db_type: DbType::INTERVAL,
            });
        }
        let value = crate::core::pg_types::timestamp_in_range(value).ok_or("timestamp out of range")?;
        return Ok(Value::Data {
            bytes: value.to_le_bytes().to_vec(),
            db_type: DbType::DATETIME,
        });
    }

    // `NUMERIC` is an integer in scaled units, so it cannot share the plain
    // integer path: adding two of them works, but multiplying leaves the
    // product scaled twice and dividing loses the scale entirely.
    //
    // After the float path, as PostgreSQL resolves `numeric` against a float:
    // the result is `float8`. A written fraction is `numeric` itself now, so
    // `price * 1.5` is two NUMERICs and never reaches the float path, while
    // `price * 1.5::float8` is the float the author asked for.
    if (is_decimal(a) || is_decimal(b)) && !float_operand(a) && !float_operand(b) {
        return decimal_arith(a, op, b);
    }

    // `real op real` in single precision, as PostgreSQL computes it:
    // `0.1::real * 3::real` is 0.3, where widened to double it printed
    // 0.30000000447034836 under the wrong type. A finite pair whose result
    // leaves the type is PostgreSQL's overflow or underflow error.
    if matches!(a.db_type(), Some(DbType::F32)) && matches!(b.db_type(), Some(DbType::F32)) && !matches!(op, ArithOp::Rem) {
        let (Some(x), Some(y)) = (as_f64(a), as_f64(b)) else {
            return Err(format!("'{}' needs numeric operands", op.symbol()));
        };
        let (x, y) = (x as f32, y as f32);
        let value = match op {
            ArithOp::Add => x + y,
            ArithOp::Sub => x - y,
            ArithOp::Mul => x * y,
            _ => {
                if y == 0.0 {
                    return Err("division by zero".to_string());
                }
                x / y
            }
        };
        if value.is_infinite() && x.is_finite() && y.is_finite() {
            return Err("value out of range: overflow".to_string());
        }
        if value == 0.0 && matches!(op, ArithOp::Mul | ArithOp::Div) && x != 0.0 && (op == ArithOp::Div || y != 0.0) {
            return Err("value out of range: underflow".to_string());
        }
        return Ok(Value::Data { bytes: value.to_le_bytes().to_vec(), db_type: DbType::F32 });
    }
    if float_operand(a) || float_operand(b) {
        let (Some(x), Some(y)) = (as_f64(a), as_f64(b)) else {
            return Err(format!("'{}' needs numeric operands", op.symbol()));
        };
        let value = match op {
            ArithOp::Add => x + y,
            ArithOp::Sub => x - y,
            ArithOp::Mul => x * y,
            ArithOp::Div => {
                if y == 0.0 {
                    return Err("division by zero".to_string());
                }
                x / y
            }
            ArithOp::Rem => {
                if y == 0.0 {
                    return Err("division by zero".to_string());
                }
                x % y
            }
        };
        return Ok(Value::Data {
            bytes: value.to_le_bytes().to_vec(),
            db_type: DbType::F64,
        });
    }

    let (Some(x), Some(y)) = (as_i64(a), as_i64(b)) else {
        return Err(format!("'{}' needs numeric operands", op.symbol()));
    };
    // PostgreSQL keeps the wider of the two operand types rather than widening
    // everything to `bigint`. Reporting `int8` for `int4 + int4` is rejected
    // outright by a typed client — the values are right, the declared type is
    // not.
    let db_type = wider_integer(a, b);
    // Overflow is an error, not a wrap: a silently wrapped total is exactly the
    // wrong answer reported as success. It is PostgreSQL's error, naming the
    // result type, so the wire layer reports 22003.
    let out_of_range = || integer_out_of_range(&db_type);
    let value = match op {
        ArithOp::Add => x.checked_add(y),
        ArithOp::Sub => x.checked_sub(y),
        ArithOp::Mul => x.checked_mul(y),
        ArithOp::Div => {
            if y == 0 {
                return Err("division by zero".to_string());
            }
            x.checked_div(y)
        }
        ArithOp::Rem => {
            if y == 0 {
                return Err("division by zero".to_string());
            }
            // `MIN % -1` is 0 in PostgreSQL; only the quotient overflows.
            if y == -1 { Some(0) } else { x.checked_rem(y) }
        }
    }
    .ok_or_else(out_of_range)?;

    let bytes = narrow_integer(value, &db_type).ok_or_else(out_of_range)?;
    Ok(Value::Data { bytes, db_type })
}

/// PostgreSQL's error for an integer result its type cannot hold:
/// `integer out of range`, and likewise for `smallint` and `bigint`.
pub(crate) fn integer_out_of_range(db_type: &DbType) -> String {
    format!(
        "{} out of range",
        match db_type {
            DbType::I8 | DbType::U8 | DbType::I16 | DbType::U16 => "smallint",
            DbType::I32 | DbType::U32 => "integer",
            _ => "bigint",
        }
    )
}

/// `a || b` with an array on either side: `array || array` concatenates,
/// `array || element` appends and `element || array` prepends, as
/// PostgreSQL's `array_cat`, `array_append` and `array_prepend`. Through
/// the text path both arrays' stored bytes came out as an empty string.
/// Not strict: a NULL array (or an untyped NULL) gives the other side, as
/// those functions do, while a NULL element is appended as a NULL element.
/// An untyped string literal beside an array is an array literal, as
/// PostgreSQL resolves it (`ARRAY[1] || '{2,3}'`), and is refused when it
/// is not one.
fn concat_arrays(lhs: (&Expr, Value, bool), rhs: (&Expr, Value, bool)) -> Result<Value, String> {
    let as_array = |(e, v, is_array): (&Expr, Value, bool)| -> Result<Option<Vec<u8>>, String> {
        if is_array || matches!(e, Expr::Null) {
            return Ok(match v {
                Value::Data { bytes, .. } => Some(bytes),
                _ => None,
            });
        }
        if let (Expr::Literal { db_type: DbType::STRING, .. }, Value::Data { bytes, .. }) = (e, &v) {
            let text = String::from_utf8_lossy(bytes);
            return crate::core::value_codec::parse_array_literal(&text)
                .map(Some)
                .ok_or_else(|| format!("malformed array literal: \"{text}\""));
        }
        // (A timestamp's value counts from UTC's epoch.)
        let one = [v];
        let array_of_it = || crate::core::rql::pg_functions::call(crate::core::rql::pg_functions::PgFunc::ArrayCtor, &one);
        let stamp = static_type(e) == DbType::DATETIME;
        match (if stamp { crate::core::session_zone::in_utc(array_of_it) } else { array_of_it() })? {
            // A timestamp as an array of its kind holds it: a `timestamptz`
            // with its offset, a `timestamp` under that type.
            Value::Data { bytes, db_type: DbType::ARRAY } if stamp => {
                let kind = if yields_timestamp(e) { DbType::TIMESTAMP } else { DbType::DATETIME };
                let held = crate::core::session_zone::in_utc(|| crate::core::value_codec::hold_array_elements(&bytes, &kind))?;
                Ok(Some(held.unwrap_or(bytes)))
            }
            Value::Data { bytes, db_type: DbType::ARRAY } => Ok(Some(bytes)),
            _ => Err("could not make an array of the element beside ||".to_string()),
        }
    };
    // Which side is an element: neither the array nor a literal of one.
    let is_element = |(e, _, is_array): &(&Expr, Value, bool)| {
        !*is_array && !matches!(e, Expr::Null | Expr::Literal { db_type: DbType::STRING, .. })
    };
    let (adds_right, adds_left) = (is_element(&rhs), is_element(&lhs));
    let (a, b) = (as_array(lhs)?, as_array(rhs)?);
    if adds_right {
        a.as_deref().map_or(Ok(()), crate::core::value_codec::takes_an_element)?;
    }
    if adds_left {
        b.as_deref().map_or(Ok(()), crate::core::value_codec::takes_an_element)?;
    }
    // An array an element is put before starts where it did.
    let lower = match &b {
        Some(b) if adds_left => crate::core::value_codec::array_lower(b),
        _ => Vec::new(),
    };
    Ok(match (a, b) {
        (None, None) => Value::Null,
        (Some(only), None) | (None, Some(only)) => Value::Data { bytes: only, db_type: DbType::ARRAY },
        (Some(a), Some(b)) => Value::Data {
            bytes: crate::core::value_codec::with_array_lower(crate::core::value_codec::array_cat(&a, &b)?, &lower),
            db_type: DbType::ARRAY,
        },
    })
}

/// Whether `lhs || rhs` is `jsonb`'s concatenation rather than text's: both
/// sides are documents, or one is and the other is a written string — an
/// `unknown` literal, which PostgreSQL resolves to the other side's type.
/// A typed text (a `TEXT` column, `'x'::text`) beside a document is text's
/// `anynonarray || text`, the document rendered as JSON.
///
/// Concatenating as text always put the document's encoded bytes beside the
/// literal: `SET doc = doc || '{"b":1}'` stored a document with text trailing
/// it, which read back as the old document, and `SET doc = '{"a":1}' ||
/// '{"b":1}'` stored text no document reader could open.
///
/// `lt` and `rt` are the [`static_type`]s of the two.
fn concat_is_jsonb(lhs: &Expr, lt: &DbType, rhs: &Expr, rt: &DbType) -> bool {
    let unknown = |e: &Expr| matches!(e, Expr::Null | Expr::Literal { db_type: DbType::STRING, .. });
    let document = |t: &DbType| *t == DbType::JSONB;
    (document(lt) && (document(rt) || unknown(rhs))) || (document(rt) && unknown(lhs))
}

/// An operand of `jsonb ||` as an encoded document: a document as it is, a
/// string literal read as JSON, refused as PostgreSQL's `jsonb` input
/// refuses it.
fn as_jsonb(value: Value) -> Result<Vec<u8>, String> {
    match value {
        Value::Data { bytes, db_type: DbType::JSONB } => Ok(bytes),
        Value::Data { bytes, db_type } => {
            let text = as_text(&Value::Data { bytes, db_type });
            crate::core::jsonb::encode_text(&text)
                .map_err(|_| crate::core::value_codec::refusal_message(&DbType::JSONB, &text))
        }
        Value::Null => Err("a NULL operand reached jsonb concatenation".to_string()),
    }
}

/// The values an integer type holds, `None` for any other type.
fn integer_range(db_type: &DbType) -> Option<std::ops::RangeInclusive<i128>> {
    Some(match db_type {
        DbType::I8 => i8::MIN as i128..=i8::MAX as i128,
        DbType::I16 => i16::MIN as i128..=i16::MAX as i128,
        DbType::I32 => i32::MIN as i128..=i32::MAX as i128,
        DbType::I64 => i64::MIN as i128..=i64::MAX as i128,
        DbType::U8 => 0..=u8::MAX as i128,
        DbType::U16 => 0..=u16::MAX as i128,
        DbType::U32 => 0..=u32::MAX as i128,
        DbType::U64 => 0..=u64::MAX as i128,
        _ => return None,
    })
}

/// A boolean's text as its cast to text gives it.
fn bool_text(bytes: &[u8]) -> &'static str {
    if bytes.first().copied().unwrap_or(0) != 0 { "true" } else { "false" }
}

/// PostgreSQL's integer input (`pg_strtoint`): surrounding whitespace, an
/// optional sign, then decimal digits, or `0x`/`0o`/`0b` and digits of that
/// base, with single underscores between digits. Nothing else: no fraction,
/// no exponent. `None` when the text is not one, or does not fit an `i128`.
pub(crate) fn pg_integer_text(text: &str) -> Option<i128> {
    let t = text.trim_matches(|c: char| c.is_ascii_whitespace());
    let (negative, t) = match t.as_bytes().first() {
        Some(b'-') => (true, &t[1..]),
        Some(b'+') => (false, &t[1..]),
        _ => (false, t),
    };
    let (radix, digits) = match t.get(..2) {
        Some("0x") | Some("0X") => (16, &t[2..]),
        Some("0o") | Some("0O") => (8, &t[2..]),
        Some("0b") | Some("0B") => (2, &t[2..]),
        _ => (10, t),
    };
    if digits.is_empty() || digits.starts_with('_') || digits.ends_with('_') || digits.contains("__") {
        return None;
    }
    let mut value: i128 = 0;
    for c in digits.chars().filter(|&c| c != '_') {
        value = value.checked_mul(radix)?.checked_add(c.to_digit(radix as u32)? as i128)?;
    }
    Some(if negative { -value } else { value })
}

/// `lhs #> ARRAY[…]` / `#>>` at the top level, the array closing the text:
/// the operand, whether text is wanted, and the elements' text.
fn dynamic_path(text: &str) -> Option<(&str, bool, &str)> {
    let nesting = Nesting::of(text);
    let bytes = text.as_bytes();
    let at = (0..bytes.len().saturating_sub(1)).find(|&i| bytes[i] == b'#' && bytes[i + 1] == b'>' && nesting.top_level(i))?;
    let as_text = bytes.get(at + 2) == Some(&b'>');
    let rest = text[at + if as_text { 3 } else { 2 }..].trim_start();
    if rest.len() < 6 || !rest[..5].eq_ignore_ascii_case("ARRAY") {
        return None;
    }
    let after = rest[5..].trim_start();
    if !after.starts_with('[') {
        return None;
    }
    let close = crate::core::sql_scan::matching_close(after, 0)?;
    if !after[close + 1..].trim().is_empty() {
        return None;
    }
    let lhs = text[..at].trim();
    (!lhs.is_empty()).then_some((lhs, as_text, &after[1..close]))
}

pub(crate) fn as_text(value: &Value) -> String {
    match value {
        Value::Null => String::new(),
        Value::Data { bytes, db_type } => match db_type {
            // A `tsvector` is stored as its canonical text.
            DbType::STRING | DbType::TSVECTOR => String::from_utf8_lossy(bytes).to_string(),
            DbType::RECORD => crate::core::rql::records::text(bytes).unwrap_or_default(),
            DbType::CHAR => crate::core::value_codec::legacy_char_text(bytes).to_string(),
            // A document's text is its JSON, not its encoding.
            DbType::JSONB => {
                let mut out = Vec::with_capacity(bytes.len());
                match crate::core::jsonb::render_text_into(bytes, &mut out) {
                    Ok(()) => String::from_utf8_lossy(&out).into_owned(),
                    Err(_) => String::from_utf8_lossy(bytes).to_string(),
                }
            }
            DbType::UUID => crate::core::value_codec::format_uuid(bytes),
            DbType::CIDR => crate::core::value_codec::format_cidr(bytes)
                .unwrap_or_else(|| String::from_utf8_lossy(bytes).to_string()),
            // A number with a fraction has no integer reading, and its raw
            // bytes are not text: `'r' || 1.5` concatenated the float's eight
            // bytes. So with every type kept in a layout of its own:
            // `concat(ip)` was the address's bytes.
            DbType::DECIMAL
            | DbType::F32
            | DbType::F64
            | DbType::DATE
            | DbType::DATETIME
            | DbType::TIMESTAMP
            | DbType::TIME
            | DbType::TIMETZ
            | DbType::INTERVAL
            | DbType::I128
            | DbType::U64
            | DbType::U128
            | DbType::INET
            | DbType::MACADDR
            | DbType::MACADDR8
            | DbType::BIT
            | DbType::VARBIT
            | DbType::POINT
            | DbType::LINE
            | DbType::LSEG
            | DbType::BOX
            | DbType::PATH
            | DbType::POLYGON
            | DbType::CIRCLE
            | DbType::VECTOR
            | DbType::HALFVEC
            | DbType::SPARSEVEC
            | DbType::INT4RANGE
            | DbType::INT8RANGE
            | DbType::NUMRANGE
            | DbType::TSRANGE
            | DbType::TSTZRANGE
            | DbType::DATERANGE
            | DbType::ARRAY => {
                crate::core::rql::subquery::value_to_literal(db_type, bytes)
                    .map(|text| crate::core::value_codec::unquote_sql(&text).to_string())
                    .unwrap_or_else(|| String::from_utf8_lossy(bytes).to_string())
            }
            _ => match as_i64(value) {
                Some(v) => v.to_string(),
                None => String::from_utf8_lossy(bytes).to_string(),
            },
        },
    }
}

/// Applies a function to its evaluated arguments.
/// A function of the row executor's on values alone, for the columnar
/// engine (`columnar::exec::expr`, `Func::Row`).
pub(crate) fn call_on_values(func: TextFunc, args: &[Value]) -> Result<Value, String> {
    call(func, args, &Row::default())
}

pub(crate) fn call(func: TextFunc, args: &[Value], row: &Row) -> Result<Value, String> {
    // A function goes over its arguments at least once, most of them more
    // slowly than a byte a unit.
    let size = |v: &Value| if let Value::Data { bytes, .. } = v { bytes.len() } else { 0 };
    crate::core::cancel::turn(args.iter().map(size).fold(A_STEP * 4, |sum, n| sum.saturating_add(n.saturating_mul(4))))?;
    let answer = answer_call(func, args, row)?;
    crate::core::cancel::turn(size(&answer))?;
    Ok(answer)
}

fn answer_call(func: TextFunc, args: &[Value], row: &Row) -> Result<Value, String> {
    if let TextFunc::Pg(func) = func {
        return crate::core::rql::pg_functions::call(func, args);
    }
    let string = |text: String| Value::Data {
        bytes: text.into_bytes(),
        db_type: DbType::STRING,
    };

    // Strict in PostgreSQL: a NULL argument makes the result NULL. Read through
    // `as_text`, NULL is the empty string, so `lower(NULL)` came back as '', a
    // real value: a generated column stored it, `IS NULL` missed it, and a
    // unique index refused a second NULL as its duplicate.
    if matches!(
        func,
        TextFunc::Lower
            | TextFunc::Upper
            | TextFunc::CiKey
            | TextFunc::CiAiKey
            | TextFunc::GuidKey
            | TextFunc::QuoteIdent
            | TextFunc::ToTsVector
            | TextFunc::ToTsQuery
            | TextFunc::PlainToTsQuery
            | TextFunc::PhraseToTsQuery
            | TextFunc::WebsearchToTsQuery
            | TextFunc::TsMatchVq
            | TextFunc::TsMatchTq
            | TextFunc::TsMatchTt
    ) && args.iter().any(|a| a.is_null())
    {
        return Ok(Value::Null);
    }

    if matches!(
        func,
        TextFunc::Btrim
            | TextFunc::Ltrim
            | TextFunc::Rtrim
            | TextFunc::Rpad
            | TextFunc::Lpad
            | TextFunc::JsonbTypeof
            | TextFunc::RegexpLike
            | TextFunc::CheckRegexpLike
            | TextFunc::SimilarToEscape
            | TextFunc::Like
            | TextFunc::ILike
            | TextFunc::JsonbContains
            | TextFunc::JsonbHasKey
    ) && args.iter().any(|a| a.is_null())
    {
        return Ok(Value::Null);
    }

    Ok(match func {
        TextFunc::JsonbContains => {
            let (outer, inner) = (as_jsonb(args[0].clone())?, as_jsonb(args[1].clone())?);
            let found = crate::core::jsonb::contains(&outer, &inner).ok_or("a stored document could not be read")?;
            Value::Data { bytes: vec![u8::from(found)], db_type: DbType::BOOL }
        }
        TextFunc::JsonbHasKey => {
            let doc = as_jsonb(args[0].clone())?;
            let found = crate::core::jsonb::key_exists(&doc, &as_text(&args[1])).ok_or("a stored document could not be read")?;
            Value::Data { bytes: vec![u8::from(found)], db_type: DbType::BOOL }
        }
        TextFunc::Like | TextFunc::ILike => {
            let (value, pattern) = (as_text(&args[0]), as_text(&args[1]));
            let matched = if func == TextFunc::ILike {
                {
                    use crate::core::rql::pg_functions::pg_lower;
                    crate::core::row::common::like_match(pg_lower(&value).as_bytes(), pg_lower(&pattern).as_bytes(), false)
                }
            } else {
                crate::core::row::common::like_match(value.as_bytes(), pattern.as_bytes(), false)
            };
            Value::Data { bytes: vec![u8::from(matched)], db_type: DbType::BOOL }
        }
        // Answered above, before the strictness checks of this module.
        TextFunc::Pg(func) => return crate::core::rql::pg_functions::call(func, args),
        // NULL arguments: nothing to vouch for (an answer of NULL is exact).
        TextFunc::CheckRegexpUncertain => {
            let flags = args.get(2).map(as_text).unwrap_or_default();
            let uncertain = !args.iter().any(|a| a.is_null())
                && crate::core::rql::pg_regex::compile_cached(&as_text(&args[1]), &flags)
                    .is_ok_and(|re| re.matches(&as_text(&args[0])).is_none());
            Value::Data { bytes: vec![u8::from(uncertain)], db_type: DbType::BOOL }
        }
        TextFunc::RegexpLike | TextFunc::CheckRegexpLike => {
            let flags = args.get(2).map(as_text).unwrap_or_default();
            // A pattern or flags outside the translated subset — here only
            // ones read from the row, as a constant one leaves the check
            // unenforced where it is declared — refuse the row (0A000), and
            // an invalid one is PostgreSQL's 2201B: neither is "not judged",
            // which plain ASCII data reached that way. Only a value whose
            // answer depends on the locale's classes is not judged.
            let re = crate::core::rql::pg_regex::compile_cached(&as_text(&args[1]), &flags).map_err(|e| e.message())?;
            match (re.matches(&as_text(&args[0])), func) {
                (Some(matched), _) => Value::Data { bytes: vec![u8::from(matched)], db_type: DbType::BOOL },
                // Inside a CHECK it is UNKNOWN, which a monotone check
                // still judges (`compile_check`).
                (None, TextFunc::CheckRegexpLike) => {
                    CHECK_UNCERTAIN.with(|u| {
                        u.borrow_mut().get_or_insert_with(|| {
                            "a locale-dependent class or case-insensitivity met a non-ASCII value".to_string()
                        });
                    });
                    Value::Null
                }
                (None, _) => {
                    return Err(crate::core::rql::pg_regex::PgRegexError::Unsupported(
                        "a locale-dependent class or case-insensitivity over a non-ASCII value".to_string(),
                    )
                    .message())
                }
            }
        }
        TextFunc::SimilarToEscape => {
            let escape = match args.get(1) {
                Some(e) => {
                    let e = as_text(e);
                    let mut chars = e.chars();
                    match (chars.next(), chars.next()) {
                        (None, _) => None,
                        (Some(c), None) => Some(c),
                        _ => return Err("invalid escape string (it must be empty or one character)".to_string()),
                    }
                }
                None => Some('\\'),
            };
            string(crate::core::rql::pg_regex::similar_to_escape(&as_text(&args[0]), escape)?)
        }
        TextFunc::Btrim | TextFunc::Ltrim | TextFunc::Rtrim => {
            // Bytes off a `bytea`, which stays one.
            if let (Value::Data { bytes, db_type: DbType::BYTEA }, Some(set)) = (&args[0], args.get(1)) {
                let set = crate::core::rql::pg_functions::bytea_argument(set);
                let from = match func {
                    TextFunc::Rtrim => 0,
                    _ => bytes.iter().position(|b| !set.contains(b)).unwrap_or(bytes.len()),
                };
                let to = match func {
                    TextFunc::Ltrim => bytes.len(),
                    _ => bytes.iter().rposition(|b| !set.contains(b)).map_or(from, |at| at + 1),
                };
                return Ok(Value::Data { bytes: bytes[from..to.max(from)].to_vec(), db_type: DbType::BYTEA });
            }
            let text = as_text(&args[0]);
            let set: Vec<char> = match args.get(1) {
                Some(chars) => as_text(chars).chars().collect(),
                None => vec![' '],
            };
            let trimmed = match func {
                TextFunc::Btrim => text.trim_matches(|c| set.contains(&c)),
                TextFunc::Ltrim => text.trim_start_matches(|c| set.contains(&c)),
                _ => text.trim_end_matches(|c| set.contains(&c)),
            };
            string(trimmed.to_string())
        }
        TextFunc::Rpad | TextFunc::Lpad => {
            let text = as_text(&args[0]);
            let length = match &args[1] {
                Value::Data { bytes, db_type } => integer_argument(bytes, db_type)
                    .ok_or_else(|| format!("{} needs an integer length", if func == TextFunc::Rpad { "rpad" } else { "lpad" }))?,
                Value::Null => return Ok(Value::Null),
            };
            let fill: Vec<char> = match args.get(2) {
                Some(f) => as_text(f).chars().collect(),
                None => vec![' '],
            };
            let length = length.clamp(0, i64::from(crate::core::rql::type_modifier::MAX_TEXT_LENGTH)) as usize;
            // The text made, and the characters both are taken from.
            let filled: usize = fill.iter().map(|c| c.len_utf8()).sum();
            let padded = text.len() + if fill.is_empty() { 0 } else { (length / fill.len() + 1).saturating_mul(filled) };
            let _room = crate::core::large_memory::room_for_value(padded as u64, 4 * (text.len() + fill.len()) as u64)?;
            let chars: Vec<char> = text.chars().collect();
            if chars.len() >= length || fill.is_empty() {
                string(chars.iter().take(length).collect())
            } else {
                let padding: String = fill.iter().cycle().take(length - chars.len()).collect();
                string(if func == TextFunc::Rpad { format!("{text}{padding}") } else { format!("{padding}{text}") })
            }
        }
        TextFunc::JsonbTypeof => {
            let Value::Data { bytes, db_type } = &args[0] else {
                return Ok(Value::Null);
            };
            let document = if *db_type == DbType::JSONB {
                crate::core::jsonb::decode(bytes)?
            } else {
                let text = as_text(&args[0]);
                serde_json::from_str(&text).map_err(|e| crate::core::json_text::refusal(&text, &e.to_string()))?
            };
            string(
                match document {
                    serde_json::Value::Object(_) => "object",
                    serde_json::Value::Array(_) => "array",
                    serde_json::Value::String(_) => "string",
                    serde_json::Value::Number(_) => "number",
                    serde_json::Value::Bool(_) => "boolean",
                    serde_json::Value::Null => "null",
                }
                .to_string(),
            )
        }
        // Always `public`: this engine has one schema, and reporting anything
        // else would make a qualified name the caller then builds unresolvable.
        TextFunc::CurrentSchema => string("public".to_string()),
        TextFunc::QuoteIdent => {
            let raw = as_text(&args[0]);
            // PostgreSQL quotes only what needs it: anything that is not a
            // plain lower-case identifier.
            let plain = !raw.is_empty()
                && raw
                    .chars()
                    .next()
                    .is_some_and(|c| c.is_ascii_lowercase() || c == '_')
                && raw
                    .chars()
                    .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_')
                && !crate::core::rql::catalog_views::is_quoted_word(&raw);
            string(if plain {
                raw
            } else {
                format!("\"{}\"", raw.replace('"', "\"\""))
            })
        }
        TextFunc::Replace => {
            if args.iter().any(|a| a.is_null()) {
                return Ok(Value::Null);
            }
            let (text, from, to) = (as_text(&args[0]), as_text(&args[1]), as_text(&args[2]));
            // Counted only where the answer could be a large one.
            let most = (text.len() + 1).saturating_mul(to.len().max(1));
            let _room = if to.len() > from.len() && most >= crate::core::large_memory::LARGE {
                crate::core::cancel::long_work(text.len())?;
                let whole = text.len() + text.matches(from.as_str()).count().saturating_mul(to.len() - from.len());
                crate::core::large_memory::room_for_value(whole as u64, 0)?
            } else {
                None
            };
            string(text.replace(from.as_str(), &to))
        }
        // A timestamp floored to a unit, which is what a `GROUP BY` over time
        // buckets on. Microseconds since the epoch, so truncation is integer
        // arithmetic — except months and years, whose length varies.
        TextFunc::DateTrunc => {
            let unit = as_text(&args[0]).trim().to_ascii_lowercase();
            let Value::Data { bytes, db_type } = &args[1] else {
                return Ok(Value::Null);
            };
            if matches!(db_type, DbType::INTERVAL | DbType::TIME) {
                return truncate_interval(&unit, db_type, bytes);
            }
            // Text is no time here, nor is a `timetz` whose expression did not
            // say so before.
            if *db_type == DbType::TIMETZ || (*db_type == DbType::STRING && !crate::core::statement_clock::front_end()) {
                return Err(no_date_trunc(db_type));
            }
            // A date is truncated as its midnight, the timestamp PostgreSQL
            // casts it to. Only eight bytes were read, so every date —
            // `x::date`, `CURRENT_DATE - 7` — came back NULL, and a GROUP BY
            // over it put every row in one NULL bucket.
            let us = match db_type {
                DbType::DATE => instant_of(db_type, bytes),
                _ => <[u8; 8]>::try_from(bytes.as_slice()).ok().map(i64::from_le_bytes),
            };
            let Some(us) = us else {
                return Ok(Value::Null);
            };
            // An infinity truncates to itself.
            let truncated = match us {
                i64::MAX | i64::MIN => crate::core::value_codec::truncate_timestamp_us(0, &unit).map(|_| us),
                _ => crate::core::value_codec::truncate_timestamp_us(us, &unit),
            };
            let Some(truncated) = truncated else {
                return Err(format!(
                    "date_trunc does not know the unit '{}'; it takes microseconds, \
                     milliseconds, second, minute, hour, day, week, month, quarter, year, \
                     decade, century or millennium",
                    unit
                ));
            };
            Value::Data {
                bytes: truncated.to_le_bytes().to_vec(),
                db_type: DbType::DATETIME,
            }
        }
        TextFunc::Lower => string(crate::core::rql::pg_functions::pg_lower(&as_text(&args[0]))),
        TextFunc::CiKey => string(crate::core::rql::collation::key(
            &as_text(&args[0]),
            crate::core::rql::collation::Strength::CaseInsensitive,
        )),
        TextFunc::CiAiKey => string(crate::core::rql::collation::key(
            &as_text(&args[0]),
            crate::core::rql::collation::Strength::CaseAccentInsensitive,
        )),
        TextFunc::GuidKey => string(crate::core::rql::collation::key(
            &as_text(&args[0]),
            crate::core::rql::collation::Strength::GuidOrder,
        )),
        TextFunc::Upper => string(crate::core::rql::pg_functions::pg_upper(&as_text(&args[0]))),

        // Full-text search. Both sides carry their canonical text form — see
        // `crate::core::text_search` for why that rather than a packed layout —
        // so a `tsvector` and a `tsquery` are strings here, and `@@` compares
        // them.
        TextFunc::ToTsVector | TextFunc::ToTsQuery | TextFunc::PlainToTsQuery | TextFunc::PhraseToTsQuery | TextFunc::WebsearchToTsQuery
            if !text_search_configuration_exists(&args[0]) =>
        {
            return Err(crate::core::text_search::Config::read(&as_text(&args[0])).expect_err("just looked up"));
        }
        TextFunc::ToTsVector => Value::Data {
            bytes: crate::core::text_search::to_tsvector_asking(&as_text(&args[0]), &as_text(&args[1]))?.into_bytes(),
            db_type: DbType::TSVECTOR,
        },
        TextFunc::ToTsQuery => {
            match crate::core::text_search::to_tsquery(&as_text(&args[0]), &as_text(&args[1])) {
                Ok(query) => string(empty_query_notice(query)),
                // A malformed query is reported rather than silently matching
                // nothing, which is what PostgreSQL does too.
                Err(reason) => return Err(reason),
            }
        }
        TextFunc::PlainToTsQuery => string(empty_query_notice(crate::core::text_search::plainto_tsquery(
            &as_text(&args[0]),
            &as_text(&args[1]),
        ))),
        TextFunc::PhraseToTsQuery => string(empty_query_notice(crate::core::text_search::phraseto_tsquery(
            &as_text(&args[0]),
            &as_text(&args[1]),
        ))),
        TextFunc::WebsearchToTsQuery => string(empty_query_notice(crate::core::text_search::websearch_to_tsquery(
            &as_text(&args[0]),
            &as_text(&args[1]),
        ))),
        TextFunc::TsRank => {
            use crate::core::text_search as ts;
            if args[1].is_null() || args[2].is_null() || args[3].is_null() {
                return Ok(Value::Null);
            }
            let mut weights = ts::DEFAULT_RANK_WEIGHTS;
            if let Value::Data { bytes, db_type } = &args[0] {
                let parsed;
                let bytes = if *db_type == DbType::STRING {
                    parsed = crate::core::value_codec::parse_array_literal(&String::from_utf8_lossy(bytes))
                        .ok_or("array of weight must be one-dimensional")?;
                    &parsed
                } else {
                    bytes
                };
                let Some((_, dims, elements)) = crate::core::value_codec::decode_array_dims(bytes) else {
                    return Err("array of weight must be one-dimensional".to_string());
                };
                if dims.len() != 1 {
                    return Err("array of weight must be one-dimensional".to_string());
                }
                if elements.len() < 4 {
                    return Err("array of weight is too short".to_string());
                }
                for (slot, element) in weights.iter_mut().zip(&elements) {
                    let text = element.ok_or("array of weight must not contain nulls")?;
                    let value: f32 = std::str::from_utf8(text)
                        .ok()
                        .and_then(|t| t.trim().parse().ok())
                        .ok_or("array of weight must hold numbers")?;
                    if value > 1.0 {
                        return Err("weight out of range".to_string());
                    }
                    // A negative weight is the default's, as PostgreSQL reads it.
                    if value >= 0.0 {
                        *slot = value;
                    }
                }
            }
            let method = as_i64(&args[3]).unwrap_or(0) as i32;
            let rank = ts::ts_rank(weights, &as_text(&args[1]), &as_text(&args[2]), method);
            Value::Data { bytes: rank.to_le_bytes().to_vec(), db_type: DbType::F32 }
        }
        TextFunc::TsMatchVq | TextFunc::TsMatchTq | TextFunc::TsMatchTt => {
            use crate::core::text_search as ts;
            let left = as_text(&args[0]);
            let right = as_text(&args[1]);
            // A `tsvector` value (a column of that type, a cast) is already
            // a vector, whatever the operator was read as from its spelling
            // (`check::lower_text_match` reads a column name as text).
            let is_vector = func == TextFunc::TsMatchVq || matches!(&args[0], Value::Data { db_type: DbType::TSVECTOR, .. });
            let vector = if is_vector { left } else { ts::to_tsvector("english", &left) };
            // Text against a vector is PostgreSQL's `text::tsquery`: read
            // as query syntax, its words as written (`v @@ 'paid & invoice'`
            // asks for `invoice`, not the stem `invoic`). Text against text
            // is `plainto_tsquery` of the default configuration.
            let query = if func == TextFunc::TsMatchTt && !is_vector { ts::plainto_tsquery("english", &right) } else { right };
            Value::Data { bytes: vec![u8::from(ts::matches(&vector, &query))], db_type: DbType::BOOL }
        }

        // `array_length(a, 1)` is NULL for an empty array, as in PostgreSQL —
        // not zero, which is the guess that makes an emptiness test read the
        // wrong way round.
        TextFunc::ArrayLength => {
            let Value::Data { bytes, .. } = &args[0] else {
                return Ok(Value::Null);
            };
            let dimension = as_text(&args[1]).trim().parse::<i32>().unwrap_or(1);
            // The dimension's length, NULL past the array's dimensions and
            // for an empty array, as PostgreSQL's.
            let Some((_, dims, _)) = crate::core::value_codec::decode_array_dims(bytes) else {
                return Ok(Value::Null);
            };
            match usize::try_from(dimension).ok().and_then(|d| d.checked_sub(1)).and_then(|d| dims.get(d)) {
                Some(len) => Value::Data { bytes: (*len as i32).to_le_bytes().to_vec(), db_type: DbType::I32 },
                None => return Ok(Value::Null),
            }
        }
        // Always one: the array storage carries a flat element list, so a
        // multi-dimensional array declared `DOUBLE PRECISION[][]` is stored and
        // reported as one-dimensional. Stated here rather than left to be
        // discovered — PostgreSQL would answer 2.
        // NULL for a UUID of another version or variant, as in PostgreSQL. The
        // argument is a `uuid` value, or text that parses as one.
        TextFunc::UuidExtractTimestamp | TextFunc::UuidExtractVersion => {
            let Value::Data { bytes, db_type } = &args[0] else {
                return Ok(Value::Null);
            };
            let uuid: [u8; 16] = match db_type {
                DbType::UUID => match bytes[..].try_into() {
                    Ok(u) => u,
                    Err(_) => return Ok(Value::Null),
                },
                _ => crate::core::value_codec::parse_uuid(&as_text(&args[0]))
                    .ok_or_else(|| {
                        format!(
                            "invalid input syntax for type uuid: {}",
                            crate::core::value_codec::double_quoted(&as_text(&args[0]))
                        )
                    })?,
            };
            if func == TextFunc::UuidExtractVersion {
                match crate::core::rql::aggregate::uuid_extract_version(&uuid) {
                    Some(v) => Value::Data { bytes: v.to_le_bytes().to_vec(), db_type: DbType::I16 },
                    None => Value::Null,
                }
            } else {
                match crate::core::rql::aggregate::uuid_extract_timestamp_us(&uuid) {
                    Some(us) => Value::Data { bytes: us.to_le_bytes().to_vec(), db_type: DbType::DATETIME },
                    None => Value::Null,
                }
            }
        }
        TextFunc::Length | TextFunc::OctetLength => {
            let Value::Data { bytes, db_type } = &args[0] else {
                return Ok(Value::Null);
            };
            let n = match (func, db_type) {
                // Characters, not bytes, for text; bytes for bytea and for
                // octet_length. A text value that is not valid UTF-8 counts
                // its bytes rather than inventing characters.
                (TextFunc::Length, DbType::CHAR) => crate::core::value_codec::legacy_char_text(bytes).chars().count(),
                (TextFunc::Length, DbType::STRING) => match std::str::from_utf8(bytes) {
                    Ok(text) => text.chars().count(),
                    Err(_) => bytes.len(),
                },
                (TextFunc::Length, _) if !matches!(db_type, DbType::BYTEA) => as_text(&args[0]).chars().count(),
                // Without the count of bits stored before them.
                (_, DbType::BIT | DbType::VARBIT) => bytes.len().saturating_sub(4),
                _ => bytes.len(),
            };
            Value::Data {
                bytes: (n as i32).to_le_bytes().to_vec(),
                db_type: DbType::I32,
            }
        }
        TextFunc::Bucket => {
            use crate::core::rql::declared_partitions::{Scalar, bucket_of};
            let buckets = args.get(1).and_then(as_i64).filter(|n| (1..=u32::MAX as i64).contains(n)).ok_or("the number of buckets must be a positive integer")?;
            let key = match &args[0] {
                Value::Null => None,
                Value::Data { db_type: DbType::UUID, .. } => Some(Scalar::Text(as_text(&args[0]).to_ascii_lowercase())),
                value => Some(match as_i64(value) {
                    Some(v) => Scalar::Int(v as i128),
                    None => Scalar::Text(as_text(value)),
                }),
            };
            Value::Data { bytes: (bucket_of(key.as_ref(), buckets as u32) as i64).to_le_bytes().to_vec(), db_type: DbType::I64 }
        }
        // Checked like every other integer result: the magnitude of the
        // smallest value of a type is one past its largest.
        TextFunc::Abs => {
            let value = &args[0];
            let Value::Data { bytes, db_type } = value else {
                return Ok(Value::Null);
            };
            match db_type {
                DbType::DECIMAL if crate::core::value_codec::is_numeric_cell_with_scale(bytes) => Value::Data {
                    bytes: decimal_value_as_any(bytes)?.abs().to_cell(),
                    db_type: DbType::DECIMAL,
                },
                DbType::DECIMAL => {
                    let raw = i128::from_le_bytes(
                        bytes.as_slice().try_into().map_err(|_| "a numeric could not be read".to_string())?,
                    );
                    Value::Data {
                        bytes: raw
                            .checked_abs()
                            .ok_or_else(|| "value overflows numeric format".to_string())?
                            .to_le_bytes()
                            .to_vec(),
                        db_type: DbType::DECIMAL,
                    }
                }
                DbType::F32 => Value::Data {
                    bytes: as_f64(value).map(|f| (f.abs() as f32).to_le_bytes().to_vec()).unwrap_or_default(),
                    db_type: DbType::F32,
                },
                DbType::F64 => Value::Data {
                    bytes: as_f64(value).map(|f| f.abs().to_le_bytes().to_vec()).unwrap_or_default(),
                    db_type: DbType::F64,
                },
                _ => {
                    let n = as_i64(value)
                        .filter(|_| *db_type != DbType::DATETIME)
                        .ok_or_else(|| format!("abs is not defined for {}", db_type))?;
                    let ty = wider_integer(value, value);
                    let magnitude = n.checked_abs().ok_or_else(|| integer_out_of_range(&ty))?;
                    Value::Data {
                        bytes: narrow_integer(magnitude, &ty).ok_or_else(|| integer_out_of_range(&ty))?,
                        db_type: ty,
                    }
                }
            }
        }
        TextFunc::ExtractField | TextFunc::DatePart => {
            if matches!(args[0], Value::Null) {
                return Ok(Value::Null);
            }
            let field = date_field(&as_text(&args[0]).to_ascii_uppercase())?;
            // A field read from the row is checked against the value here,
            // as a constant one is when the call is parsed.
            if let Value::Data { db_type: db_type @ (DbType::DATE | DbType::INTERVAL | DbType::TIME | DbType::TIMETZ), .. } = &args[1] {
                date_field_applies(field, db_type, func == TextFunc::ExtractField)?;
            }
            // A float has the infinities a NUMERIC lacks here.
            if func == TextFunc::DatePart
                && let Some(answer) = endless_field(field, &args[1])
            {
                return Ok(answer.map_or(Value::Null, |v| Value::Data { bytes: v.to_le_bytes().to_vec(), db_type: DbType::F64 }));
            }
            match date_field_value(field, &args[1])? {
                None => Value::Null,
                Some(v) if func == TextFunc::ExtractField => pgnum_as_decimal_value(v),
                Some(v) => Value::Data {
                    bytes: (v.m as f64 / 10f64.powi(v.s as i32)).to_le_bytes().to_vec(),
                    db_type: DbType::F64,
                },
            }
        }
        TextFunc::RoundKept | TextFunc::TruncKept => {
            let toward_zero = func == TextFunc::TruncKept;
            let Value::Data { bytes, db_type } = &args[0] else {
                return Ok(Value::Null);
            };
            let places = match args.get(1) {
                None | Some(Value::Null) => return Ok(Value::Null),
                Some(p) => as_i64(p).ok_or_else(|| "the places must be an integer".to_string())?.clamp(-1000, 1000) as i32,
            };
            match db_type {
                DbType::DECIMAL => {
                    let v = decimal_value_as_pgnum(bytes)?;
                    let r = if toward_zero { v.trunc_places(places) } else { v.round_places(places) }
                        .and_then(|r| r.round_to(v.s))
                        .ok_or_else(|| PAST_38_DIGITS.to_string())?;
                    pgnum_as_decimal_value(r)
                }
                DbType::F32 | DbType::F64 => {
                    let f = as_f64(&args[0]).ok_or_else(|| format!("round is not defined for {}", db_type))?;
                    // Past the digits a float holds there is nothing to round.
                    let unit = 10f64.powi(places.clamp(-400, 400));
                    let scaled = f * unit;
                    let r = if !scaled.is_finite() || unit == 0.0 {
                        if unit == 0.0 { 0.0 } else { f }
                    } else if toward_zero {
                        scaled.trunc() / unit
                    } else {
                        scaled.round() / unit
                    };
                    cast(Value::Data { bytes: r.to_le_bytes().to_vec(), db_type: DbType::F64 }, db_type)?
                }
                t if is_integer_type(t) => {
                    if places >= 0 {
                        return Ok(args[0].clone());
                    }
                    let v = as_i64(&args[0]).map(|v| crate::core::rql::pg_numeric::PgNum::int(v as i128)).ok_or_else(|| format!("round is not defined for {}", db_type))?;
                    let r = if toward_zero { v.trunc_places(places) } else { v.round_places(places) }
                        .and_then(|r| r.units_at(0))
                        .and_then(|units| i64::try_from(units).ok())
                        .ok_or_else(|| "arithmetic overflow error converting expression to data type int".to_string())?;
                    cast(Value::Data { bytes: r.to_le_bytes().to_vec(), db_type: DbType::I64 }, db_type)?
                }
                other => return Err(format!("round is not defined for {}", other)),
            }
        }
        TextFunc::Round | TextFunc::Trunc => {
            let toward_zero = func == TextFunc::Trunc;
            let Value::Data { bytes, db_type } = &args[0] else {
                return Ok(Value::Null);
            };
            let places = match args.get(1) {
                None => None,
                Some(Value::Null) => return Ok(Value::Null),
                Some(p) => Some(as_i64(p).ok_or_else(|| "the places must be an integer".to_string())?.clamp(-1000, 1000) as i32),
            };
            let exact = match db_type {
                DbType::DECIMAL => Some(decimal_value_as_pgnum(bytes)?),
                t if is_integer_type(t) && places.is_some() => as_i64(&args[0]).map(|v| crate::core::rql::pg_numeric::PgNum::int(v as i128)),
                _ => None,
            };
            match exact {
                Some(v) => {
                    let places = places.unwrap_or(0);
                    let r = if toward_zero { v.trunc_places(places) } else { v.round_places(places) }
                        .ok_or_else(|| PAST_38_DIGITS.to_string())?;
                    pgnum_as_decimal_value(r)
                }
                // `rint`: half to even, as PostgreSQL's float `round`; its
                // `trunc` toward zero.
                None => {
                    let f = as_f64(&args[0])
                        .or_else(|| as_i64(&args[0]).map(|v| v as f64))
                        .ok_or_else(|| format!("round is not defined for {}", db_type))?;
                    let f = if toward_zero { f.trunc() } else { f.round_ties_even() };
                    Value::Data { bytes: f.to_le_bytes().to_vec(), db_type: DbType::F64 }
                }
            }
        }
        TextFunc::ArrayNdims => {
            let Value::Data { bytes, .. } = &args[0] else {
                return Ok(Value::Null);
            };
            match crate::core::value_codec::decode_array_dims(bytes) {
                Some((_, dims, _)) if !dims.is_empty() => {
                    Value::Data { bytes: (dims.len() as i32).to_le_bytes().to_vec(), db_type: DbType::I32 }
                }
                _ => return Ok(Value::Null),
            }
        }
        // `pg_column_size(v)` is the stored width of one value. Given a whole
        // row — `pg_column_size(t)`, which is how a size query is written — the
        // argument names a relation rather than a column and resolves to
        // nothing, so the row's own width is the answer.
        // Answered by the executor, which can reach the storage layer; the
        // expression evaluator sees only a row. Reaching here means the call
        // survived into a context that cannot resolve it, and saying so beats
        // returning a plausible number.
        // Over `pg_class` it is the row's `relsize` (`catalog_views`); a
        // relation named otherwise (`pg_total_relation_size('t'::regclass)`)
        // reads the model, as `pg_table_size` does: every file the
        // relation owns, which is the total here.
        TextFunc::RelationSize => {
            let (oid, name) = match args.first() {
                Some(Value::Null) | None => return Ok(Value::Null),
                Some(v @ Value::Data { db_type: DbType::I16 | DbType::I32 | DbType::I64 | DbType::U32 | DbType::U64, .. }) => {
                    (as_text(v).parse::<i64>().ok(), None)
                }
                Some(v) => {
                    let text = as_text(v);
                    match text.trim().parse::<i64>() {
                        Ok(oid) => (Some(oid), None),
                        Err(_) => (None, Some(text.trim().trim_matches('"').to_string())),
                    }
                }
            };
            return Ok(match crate::core::rql::catalog_model::relation_bytes(oid, name.as_deref()) {
                Some(bytes) => Value::Data { bytes: bytes.to_le_bytes().to_vec(), db_type: DbType::I64 },
                None => Value::Null,
            });
        }
        TextFunc::ColumnSize => {
            let size = match args.first() {
                Some(Value::Data { bytes, .. }) if !bytes.is_empty() => bytes.len() as i64,
                _ => row
                    .columns
                    .iter()
                    .map(|c| c.data.into_slice().len() as i64)
                    .sum(),
            };
            Value::Data {
                bytes: size.to_le_bytes().to_vec(),
                db_type: DbType::I64,
            }
        }
    })
}

/// The rightmost top-level bitwise operator (`&`, `|`, `#`, `<<`, `>>`)
/// after something that can end an operand, and which it is. Not the
/// operators they are part of: `&&`, `?&`, `&<`, `&>`, `||`, `?|`, `|>>`,
/// `<<|`, `|/`, `|&>`, `#>`, `#>>`, `#-`, `##`, `<<=`, `>>=`, `->>`, `<->`,
/// `<<->>`.
pub(crate) fn top_level_bitwise(text: &str) -> Option<(usize, &'static str)> {
    if is_one_literal(text) {
        return None;
    }
    let bytes = text.as_bytes();
    let nesting = Nesting::of(text);
    let mut found = None;
    let mut i = 0usize;
    while i < bytes.len() {
        if !nesting.top_level(i) {
            i += 1;
            continue;
        }
        if let Some(op) = bitwise_operator_at(bytes, i) {
            found = Some((i, op));
            i += op.len();
            continue;
        }
        i += 1;
    }
    found
}

/// Whether a `to_tsvector`/`to_tsquery` call's first argument names a text
/// search configuration there is. (`text::tsquery` is a call whose first
/// argument is a mark of its own.)
fn text_search_configuration_exists(name: &Value) -> bool {
    use crate::core::text_search as ts;
    let name = as_text(name);
    name == ts::TSQUERY_INPUT || ts::Config::named(&name).is_some()
}

/// A query its stop words left empty, with PostgreSQL's NOTICE saying so.
fn empty_query_notice(query: String) -> String {
    if query.is_empty() {
        crate::core::notice::push(
            "NOTICE",
            "00000",
            "text-search query contains only stop words or doesn't contain lexemes, ignored",
        );
    }
    query
}

/// Whether an expression is a `tsquery`, which is held as its text: a call
/// that makes one, or two joined with `||`.
pub(crate) fn is_tsquery(e: &Expr) -> bool {
    crate::core::stack_limit::must();
    match e {
        Expr::Call(
            TextFunc::ToTsQuery | TextFunc::PlainToTsQuery | TextFunc::PhraseToTsQuery | TextFunc::WebsearchToTsQuery,
            _,
        ) => true,
        Expr::Concat(a, b) => is_tsquery(a) && is_tsquery(b),
        _ => false,
    }
}

/// `left @@ right` as the `ts_match_*` PostgreSQL resolves it to, from what
/// each side is: a `to_tsvector` call a vector, a `to_tsquery`-family call a
/// query, anything else text (no column here holds a vector). `tsquery @@
/// tsvector` is read the other way round; a vector against text reads the
/// text as a query.
pub(crate) fn text_match(left: Expr, right: Expr) -> Expr {
    let vector = |e: &Expr| matches!(e, Expr::Call(TextFunc::ToTsVector, _)) || static_type(e) == DbType::TSVECTOR;
    let query = is_tsquery;
    let (left, right) = if query(&left) && !query(&right) { (right, left) } else { (left, right) };
    let func = match (vector(&left), query(&right)) {
        (true, _) => TextFunc::TsMatchVq,
        (false, true) => TextFunc::TsMatchTq,
        (false, false) => TextFunc::TsMatchTt,
    };
    Expr::Call(func, vec![left, right])
}

/// The rightmost top-level structural operator (`@>`, `<@`, `&&`, `?`,
/// `?|`, `?&`, `<<=`, `>>=`) after something that can end an operand.
pub(crate) fn top_level_structural(text: &str) -> Option<(usize, &'static str)> {
    if is_one_literal(text) {
        return None;
    }
    let bytes = text.as_bytes();
    let nesting = Nesting::of(text);
    let mut found = None;
    let mut i = 0usize;
    while i < bytes.len() {
        if !nesting.top_level(i) {
            i += 1;
            continue;
        }
        let here = &bytes[i..];
        // `&<`, `&>`, `-|-`: a range's position against another.
        let op: Option<&'static str> = ["<<=", ">>=", "-|-", "@>", "<@", "&&", "&<", "&>", "?|", "?&"]
            .into_iter()
            .find(|s| here.starts_with(s.as_bytes()))
            .or_else(|| (here.first() == Some(&b'?')).then_some("?"));
        // Not `@@`'s second `@`, not a path's `#>`/`->`.
        let op = op.filter(|o| !(*o == "<@" && i > 0 && bytes[i - 1] == b'<'));
        if let Some(op) = op {
            let prev = bytes[..i].iter().rposition(|b| !b.is_ascii_whitespace()).map(|j| bytes[j]);
            if matches!(prev, Some(p) if p.is_ascii_alphanumeric() || matches!(p, b'_' | b')' | b']' | b'"' | b'\'' | b'.')) {
                found = Some((i, op));
            }
            i += op.len();
            continue;
        }
        i += 1;
    }
    found
}

/// The bitwise operator (`&`, `|`, `#`, `<<`, `>>`) starting at `i`, after
/// something that can end an operand; `None` there for any other byte and
/// for the operators these are part of ([`top_level_bitwise`]). Says nothing
/// of quotes or depth.
pub(crate) fn bitwise_operator_at(bytes: &[u8], i: usize) -> Option<&'static str> {
    let at = |i: usize| bytes.get(i).copied();
    let before = |i: usize| i.checked_sub(1).and_then(at);
    let op: &'static str = match bytes[i] {
        b'&' if !matches!(before(i), Some(b'&' | b'?' | b'|')) && !matches!(at(i + 1), Some(b'&' | b'<' | b'>')) => "&",
        b'|' if !matches!(before(i), Some(b'|' | b'?' | b'<')) && !matches!(at(i + 1), Some(b'|' | b'>' | b'/' | b'&')) => "|",
        b'#' if !matches!(before(i), Some(b'#')) && !matches!(at(i + 1), Some(b'>' | b'-' | b'#')) => "#",
        // `@@`, the text match, one precedence with these (not `@@@`).
        b'@' if at(i + 1) == Some(b'@') && before(i) != Some(b'@') && at(i + 2) != Some(b'@') => "@@",
        b'<' if at(i + 1) == Some(b'<')
            && !matches!(before(i), Some(b'<'))
            && !matches!(at(i + 2), Some(b'=' | b'|' | b'<' | b'-')) =>
        {
            "<<"
        }
        b'>' if at(i + 1) == Some(b'>')
            && !matches!(before(i), Some(b'>' | b'-' | b'#' | b'|'))
            && !matches!(at(i + 2), Some(b'=' | b'>')) =>
        {
            ">>"
        }
        _ => return None,
    };
    // The nearest byte before it that is not a space ends an operand.
    let prev = bytes[..i].iter().rposition(|b| !b.is_ascii_whitespace()).map(|j| bytes[j]);
    matches!(prev, Some(p) if p.is_ascii_alphanumeric() || matches!(p, b'_' | b')' | b']' | b'"' | b'\'' | b'.')).then_some(op)
}

/// Offset of a top-level `||`, ignoring quotes, parentheses and the arms of
/// a `CASE` block.
fn top_level_concat(text: &str) -> Option<usize> {
    let bytes = text.as_bytes();
    let nesting = Nesting::of(text);
    let mut found = None;
    let mut i = 0usize;
    while i < bytes.len() {
        if bytes[i] == b'|' && bytes.get(i + 1) == Some(&b'|') && nesting.top_level(i) {
            // The rightmost wins, so `a || b || c` groups left to right.
            found = Some(i);
            i += 2;
            continue;
        }
        i += 1;
    }
    found
}

/// True when the value is a scaled decimal.
fn is_decimal(value: &Value) -> bool {
    matches!(
        value,
        Value::Data {
            db_type: DbType::DECIMAL,
            ..
        }
    )
}

/// Arithmetic over `NUMERIC`, done at the engine scale, `DECIMAL_SCALE`.
///
/// A column declared `NUMERIC(p, s)` stores its integer scaled by its own `s`;
/// [`eval`] lifts every such read to the engine scale first (see
/// [`to_engine_scale`]), so both operands here share one scale. Mixing them
/// was a silent wrong answer: `v + 1` over a `NUMERIC(10,2)` column holding 100
/// returned 10000100.00, the column's 10000 plus a literal lifted to 10^9.
///
/// Addition and subtraction work directly on the scaled integers. Multiplication
/// produces a doubly-scaled product and has to be divided back down; division
/// has to scale the numerator up first, or the fractional part is truncated
/// away — the same rule `AVG` follows over an exact column. Both intermediates
/// can pass `i128` while the answer fits, so they fall back to a 256-bit
/// product instead of reporting an overflow the result does not have.
fn decimal_arith(a: &Value, op: ArithOp, b: &Value) -> Result<Value, String> {
    let factor = 10i128.pow(crate::core::value_codec::DECIMAL_SCALE);

    let scaled = |value: &Value| -> Option<i128> {
        match value {
            Value::Data {
                bytes,
                db_type: DbType::DECIMAL,
            } => Some(i128::from_le_bytes(bytes.as_slice().try_into().ok()?)),
            // A fractional literal arrives as a float — `price * 1.5`. A
            // literal meeting a NUMERIC column was already converted when the
            // expression was parsed (`fold_float_literal_into_decimal`); this
            // is the same conversion for a float that is computed.
            Value::Data {
                db_type: DbType::F32 | DbType::F64,
                ..
            } => float_to_engine_decimal(as_f64(value)?),
            // A whole number written into a decimal expression is exact, so it
            // is lifted into scaled units rather than turned into a float.
            other => as_i64(other).map(|v| v as i128 * factor),
        }
    };

    let (Some(x), Some(y)) = (scaled(a), scaled(b)) else {
        // A constant with more places than these nine (`numeric_constant`),
        // which `scaled` does not read: cut to them here, it would be
        // answered wrong. It is computed exactly where a result is output or
        // stored; anywhere else it is refused. Asked only on this failure,
        // so the common path pays nothing for it.
        let wide = |v: &Value| matches!(v, Value::Data { bytes, db_type: DbType::DECIMAL } if bytes.len() == 17 || crate::core::rql::wide_numeric::is_wide_cell(bytes));
        if wide(a) || wide(b) {
            return own_scale_arith(a, op, b);
        }
        return Err(format!("'{}' needs numeric operands", op.symbol()));
    };

    let value = match op {
        ArithOp::Add => x.checked_add(y),
        ArithOp::Sub => x.checked_sub(y),
        ArithOp::Mul => decimal_mul_engine(x, y),
        ArithOp::Div => {
            if y == 0 {
                return Err("division by zero".to_string());
            }
            decimal_div_engine(x, y)
        }
        ArithOp::Rem => {
            if y == 0 {
                return Err("division by zero".to_string());
            }
            x.checked_rem(y)
        }
    }
    .ok_or_else(|| format!("numeric overflow in '{}'", op.symbol()))?;

    Ok(Value::Data {
        bytes: value.to_le_bytes().to_vec(),
        db_type: DbType::DECIMAL,
    })
}

/// NUMERIC arithmetic with an operand carrying its own scale — a value of a
/// column that keeps each value's (`value_codec::keeps_own_scale`), or a
/// constant with more places than the engine's nine — computed exactly, as
/// PostgreSQL's `numeric` operators compute it (scales by `pg_numeric`'s
/// rules), the result a cell carrying its own scale. A sixteen-byte NUMERIC
/// beside it is at the engine's nine places; an integer is itself; a float is
/// its fifteen-digit text, as `float8_numeric` reads it.
fn own_scale_arith(a: &Value, op: ArithOp, b: &Value) -> Result<Value, String> {
    use crate::core::rql::pg_numeric::{self as pgn, PgNum};
    use crate::core::rql::wide_numeric::AnyNum;
    let read = |v: &Value| -> Option<AnyNum> {
        match v {
            Value::Data { bytes, db_type: DbType::DECIMAL } => crate::core::rql::wide_numeric::read_cell(bytes, None),
            Value::Data { db_type: DbType::F32 | DbType::F64, .. } => pgn::from_f64(as_f64(v)?).map(AnyNum::N),
            other => as_i64(other).map(|n| AnyNum::N(PgNum::int(n as i128))),
        }
    };
    let (Some(x), Some(y)) = (read(a), read(b)) else {
        return Err(format!("'{}' needs numeric operands", op.symbol()));
    };
    let value = match op {
        ArithOp::Add => x.add(&y)?,
        ArithOp::Sub => x.sub(&y)?,
        ArithOp::Mul => x.mul(&y)?,
        ArithOp::Div => x.div(&y)?,
        ArithOp::Rem => x.rem(&y)?,
    };
    Ok(Value::Data { bytes: value.to_cell(), db_type: DbType::DECIMAL })
}

/// Whether a float's shortest digits need no more places than the engine
/// keeps, so taking it into `NUMERIC` loses nothing.
fn float_is_engine_exact(f: f64) -> bool {
    crate::core::value_codec::parse_decimal(&format!("{}", f)).is_some()
}

/// A float taken into `NUMERIC` at the engine scale, at the digits it was
/// written with: the shortest text that round-trips the float is those digits,
/// and parsing it is exact. A float with more places than the engine keeps is
/// rounded. `None` for a non-finite float.
fn float_to_engine_decimal(f: f64) -> Option<i128> {
    if !f.is_finite() {
        return None;
    }
    let factor = 10i128.pow(crate::core::value_codec::DECIMAL_SCALE);
    crate::core::value_codec::parse_decimal(&format!("{}", f)).or_else(|| {
        let lifted = (f * factor as f64).round();
        (lifted.abs() < i128::MAX as f64).then_some(lifted as i128)
    })
}

/// A written constant as a `NUMERIC` at the engine scale, or `None` when that
/// scale cannot hold it exactly: more places than nine, or too large. Zeros
/// at the end of the fraction are not places it needs, so `1.5000000000` is
/// 1.5 and not a float.
fn exact_engine_decimal(text: &str) -> Option<i128> {
    let at = text.find(['e', 'E']).unwrap_or(text.len());
    let (mantissa, exponent) = text.split_at(at);
    let mantissa = if mantissa.contains('.') { mantissa.trim_end_matches('0') } else { mantissa };
    // `parse_decimal_scaled` at the engine scale refuses the places past it
    // rather than dropping them.
    crate::core::value_codec::parse_decimal_scaled(
        &format!("{}{}{}", mantissa, if mantissa.ends_with('.') { "0" } else { "" }, exponent),
        crate::core::value_codec::DECIMAL_SCALE,
    )
}

/// The refusal of a `numeric` constant this engine can only carry as a
/// float, where the float is not that number: SQLSTATE 22003, as for a
/// `NUMERIC` column whose value the engine scale cannot hold.
fn inexact_literal(text: &str) -> String {
    format!("numeric literal {} is out of range for exact arithmetic", text)
}

/// Whether the float `v`, read from the numeric constant `text`, is that
/// number: the shortest text that round-trips the float has the same digits
/// and exponent as `text`. A literal with more significant digits than a
/// float keeps, or past its range, is not.
fn float_holds_literal(text: &str, v: f64) -> bool {
    /// (negative, significant digits, exponent of the first digit), with
    /// zeros trimmed from both ends of the digits; `None` for anything that
    /// is not a plain decimal or exponent number.
    fn digits(text: &str) -> Option<(bool, String, i64)> {
        let (negative, body) = match text.as_bytes().first()? {
            b'-' => (true, &text[1..]),
            b'+' => (false, &text[1..]),
            _ => (false, text),
        };
        let (mantissa, exponent) = match body.find(['e', 'E']) {
            Some(at) => (&body[..at], body[at + 1..].parse::<i64>().ok()?),
            None => (body, 0),
        };
        let (whole, fraction) = mantissa.split_once('.').unwrap_or((mantissa, ""));
        if !whole.bytes().chain(fraction.bytes()).all(|b| b.is_ascii_digit()) {
            return None;
        }
        let all = format!("{whole}{fraction}");
        let leading = all.len() - all.trim_start_matches('0').len();
        let significant = all.trim_matches('0').to_string();
        if significant.is_empty() {
            return Some((false, String::new(), 0));
        }
        Some((negative, significant, exponent + whole.len() as i64 - leading as i64))
    }
    v.is_finite() && digits(text).is_some_and(|written| Some(written) == digits(&format!("{:e}", v)))
}

/// `a op b` over two written numbers, at least one of them a constant the
/// engine carries as a float, computed exactly as PostgreSQL's `numeric`
/// does: `+`, `-` and `*` of decimals are exact. The answer is a `NUMERIC`
/// when the engine scale holds it, a float when the float is exactly it
/// (`0.00000000001 * 2`), and refused otherwise (`1e30 + 1`, which the float
/// answered as 1e30). `None` for anything else, which the evaluator computes.
fn exact_literal_arith(l: &Expr, op: ArithOp, r: &Expr, text: &str) -> Option<Result<Expr, String>> {
    let float = |e: &Expr| matches!(e, Expr::Literal { db_type: DbType::F64, .. }) || is_wide_literal(e);
    if !(float(l) || float(r)) || !matches!(op, ArithOp::Add | ArithOp::Sub | ArithOp::Mul) {
        return None;
    }
    let value = |e: &Expr| match e {
        Expr::Literal { bytes, db_type } => exact_decimal(&Value::Data { bytes: bytes.clone(), db_type: db_type.clone() }),
        _ => None,
    };
    let (a, b) = (value(l)?, value(r)?);
    Some(match exact_decimal_arith(a, op, b) {
        Some((m, e)) => numeric_constant(m, e, text),
        None => Err(inexact_literal(text)),
    })
}

/// Below this a float keeps at least as many digits of a number as nine
/// decimal places do (17 significant digits against 8 + 9), so a constant
/// the engine scale cannot hold exactly is better carried as one.
const FLOAT_KEEPS_BELOW: f64 = 1e8;

/// A written number, `m × 10^e`, as the constant the engine carries: a
/// `NUMERIC` when nine places hold it exactly; else a float when the float
/// is that number, or when the number is small enough that a float keeps
/// more of it than nine places would (PostgreSQL rounds a `numeric` at
/// assignment; this rounds once, here); else a `NUMERIC` rounded to nine
/// places. Refused (22003) only when the engine cannot hold its integer
/// part: `123456789012345678901234567890123456.50` was the float
/// 1.2345678901234568e35, stored as 123456789012345680000000000000000000.
fn numeric_constant(m: i128, e: i32, text: &str) -> Result<Expr, String> {
    let scale = crate::core::value_codec::DECIMAL_SCALE as i32;
    if e >= -scale {
        if let Some(units) = 10i128.checked_pow((e + scale) as u32).and_then(|p| m.checked_mul(p)) {
            return Ok(Expr::Literal { bytes: units.to_le_bytes().to_vec(), db_type: DbType::DECIMAL });
        }
    }
    // More places than the engine keeps: the digits as written, at their own
    // scale, in the cell an `AVG` result is carried in. PostgreSQL types the
    // constant `numeric`; carried as a float it made `c + 43e-17` the float
    // 44812.65 (described float8), and `CASE … ELSE n2 - 1.0000000001 END`
    // stored 67268942325258700 for 67268942325258704.12. Read exactly where a
    // result is output or stored (`eval_output`, `eval_into`) and refused by
    // the engine's nine-place arithmetic (`decimal_arith`), never cut.
    if e < -scale && e >= -(WIDE_LITERAL_PLACES as i32) {
        return Ok(Expr::Literal {
            bytes: crate::core::value_codec::decimal_cell_with_scale(m, e.unsigned_abs()),
            db_type: DbType::DECIMAL,
        });
    }
    // Too large for the engine scale (past about 1.7e29) yet whole digits an
    // i128 holds at its own scale: the same own-scale cell, so `1e30` and
    // `123456789012345678901234567890` are `numeric` as PostgreSQL types
    // them. As a float, `s0 * 1e30` was 7e+30 and `1e30 + 1` lost the 1.
    if e >= -scale {
        let own = if e >= 0 { 10i128.checked_pow(e as u32).and_then(|p| m.checked_mul(p)) } else { Some(m) };
        if let Some(own) = own {
            return Ok(Expr::Literal {
                bytes: crate::core::value_codec::decimal_cell_with_scale(own, (-e).max(0) as u32),
                db_type: DbType::DECIMAL,
            });
        }
    }
    let written = format!("{m}e{e}");
    // Past what an i128 holds at its own scale: PostgreSQL's `numeric`, in
    // the wide cell, as it types the constant (a float lost `1e50 + 1`'s 1).
    if let Some(w) = crate::core::rql::wide_numeric::parse_text(&written) {
        return Ok(Expr::Literal { bytes: w.to_cell(), db_type: DbType::DECIMAL });
    }
    if let Ok(v) = written.parse::<f64>() {
        if v.is_finite() && (float_holds_literal(&written, v) || v.abs() < FLOAT_KEEPS_BELOW) {
            return Ok(Expr::Literal { bytes: v.to_le_bytes().to_vec(), db_type: DbType::F64 });
        }
    }
    match round_to_engine(m, e) {
        Some(units) => Ok(Expr::Literal { bytes: units.to_le_bytes().to_vec(), db_type: DbType::DECIMAL }),
        None => Err(inexact_literal(text)),
    }
}

/// A written `NUMERIC` constant whose places include zeros at the end of its
/// fraction — `2.50`, `2.0`, `100e-2` — as a cast to its own written scale:
/// `numeric_in` gives it that display scale, and the constant's value at
/// the engine scale cannot say it (the bytes of `2.50` and `2.5` are the
/// same). So `2.50 * 2` is `5.00`, as PostgreSQL shows it, not `5.0`.
///
/// The cast's precision is 0, which checks nothing: it says only the scale.
/// A constant whose written places are those its value needs stays the
/// plain literal, whose scale ([`display_scale`], [`pg_numeric`]) is its own.
fn with_written_scale(literal: Expr, text: &str) -> Expr {
    // Only a fraction ending in a zero, or an exponent, can be written with
    // more places than its value needs; every other constant — nearly every
    // one an INSERT carries — is decided on its last byte, unparsed.
    let b = text.as_bytes();
    if !b.iter().any(|c| matches!(c, b'e' | b'E')) && !(b.last() == Some(&b'0') && b.contains(&b'.')) {
        return literal;
    }
    let Some((_, e)) = decimal_digits(text) else { return literal };
    let written = u32::try_from(-(e.min(0) as i64)).unwrap_or(0);
    match display_scale(&literal) {
        Some(own) if written > own && written <= crate::core::rql::pg_numeric::MAX_SCALE => Expr::NumericCast {
            value: Box::new(literal),
            precision: 0,
            scale: written,
        },
        _ => literal,
    }
}

/// The most places a written constant is carried exactly at (an i128 holds
/// 38 digits); one with more is the float or rounded constant it was.
const WIDE_LITERAL_PLACES: u32 = 38;

/// Whether `expr` is a written constant with more places than the engine
/// keeps, carried at its own scale ([`numeric_constant`]).
fn is_wide_literal(expr: &Expr) -> bool {
    matches!(expr, Expr::Literal { bytes, db_type: DbType::DECIMAL } if bytes.len() == 17)
}

/// `m × 10^e` at the engine scale, rounded half away from zero; `None` when
/// its integer part does not fit.
fn round_to_engine(m: i128, e: i32) -> Option<i128> {
    let scale = crate::core::value_codec::DECIMAL_SCALE as i32;
    if e >= -scale {
        return 10i128.checked_pow((e + scale) as u32).and_then(|p| m.checked_mul(p));
    }
    let drop = (-scale - e) as u32;
    let Some(divisor) = 10i128.checked_pow(drop) else {
        // More places to drop than an i128 has digits: it rounds to zero.
        return Some(0);
    };
    let (q, r) = (m / divisor, m % divisor);
    if r.unsigned_abs() >= divisor.unsigned_abs().div_ceil(2) { q.checked_add(m.signum()) } else { Some(q) }
}

/// A written number's digits as `m × 10^e`; `None` for anything that is not
/// a plain decimal or exponent number, or with more digits than an i128.
pub(crate) fn decimal_digits(text: &str) -> Option<(i128, i32)> {
    let (negative, body) = match text.as_bytes().first()? {
        b'-' => (true, &text[1..]),
        b'+' => (false, &text[1..]),
        _ => (false, text),
    };
    let (mantissa, exponent) = match body.find(['e', 'E']) {
        Some(at) => (&body[..at], body[at + 1..].parse::<i32>().ok()?),
        None => (body, 0),
    };
    let (whole, fraction) = mantissa.split_once('.').unwrap_or((mantissa, ""));
    if whole.is_empty() && fraction.is_empty() {
        return None;
    }
    if !whole.bytes().chain(fraction.bytes()).all(|b| b.is_ascii_digit()) {
        return None;
    }
    // Accumulated in place: more digits than an i128 holds overflow to
    // `None`, as parsing the joined digits did, without the copy.
    let mut m: i128 = 0;
    for b in whole.bytes().chain(fraction.bytes()) {
        m = m.checked_mul(10)?.checked_add(i128::from(b - b'0'))?;
    }
    let e = exponent.checked_sub(i32::try_from(fraction.len()).ok()?)?;
    Some((if negative { -m } else { m }, e))
}

/// `m × 10^e`: a number value's exact decimal, for a float through its
/// shortest text. `None` for anything that is not a number.
fn exact_decimal(value: &Value) -> Option<(i128, i32)> {
    let Value::Data { bytes, db_type } = value else {
        return None;
    };
    // Without the zeros a NUMERIC's nine places put on it: 1e29 is 10^38
    // units, which aligning with anything past it would overflow.
    let normal = |(mut m, mut e): (i128, i32)| {
        while m != 0 && m % 10 == 0 {
            m /= 10;
            e += 1;
        }
        Some((m, if m == 0 { 0 } else { e }))
    };
    // A cell carrying its own scale is at that scale, its written places
    // kept: they are the display scale PostgreSQL gives the result.
    if *db_type == DbType::DECIMAL && bytes.len() == 17 {
        let (m, own) = crate::core::value_codec::split_decimal_cell(bytes)?;
        return Some((m, -(own? as i32)));
    }
    normal(match db_type {
        DbType::DECIMAL => Some((
            i128::from_le_bytes(bytes.as_slice().try_into().ok()?),
            -(crate::core::value_codec::DECIMAL_SCALE as i32),
        )),
        DbType::F64 | DbType::F32 => {
            let v = as_f64(value).filter(|v| v.is_finite())?;
            let shown = format!("{:e}", v);
            let (mantissa, exponent) = shown.split_once('e')?;
            let (whole, fraction) = mantissa.split_once('.').unwrap_or((mantissa, ""));
            let m: i128 = format!("{whole}{fraction}").parse().ok()?;
            Some((m, exponent.parse::<i32>().ok()? - fraction.len() as i32))
        }
        _ => as_i64(value).map(|v| (v as i128, 0)),
    }?)
}

/// `a op b` exactly, for `+`, `-` and `*`; `None` past `i128`.
fn exact_decimal_arith((ma, ea): (i128, i32), op: ArithOp, (mb, eb): (i128, i32)) -> Option<(i128, i32)> {
    let pow = |n: i32| 10i128.checked_pow(u32::try_from(n).ok()?);
    let (mut m, mut e) = match op {
        ArithOp::Mul => (ma.checked_mul(mb)?, ea.checked_add(eb)?),
        ArithOp::Add | ArithOp::Sub => {
            let e = ea.min(eb);
            let a = ma.checked_mul(pow(ea - e)?)?;
            let b = mb.checked_mul(pow(eb - e)?)?;
            (if op == ArithOp::Add { a.checked_add(b)? } else { a.checked_sub(b)? }, e)
        }
        ArithOp::Div | ArithOp::Rem => return None,
    };
    while m != 0 && m % 10 == 0 {
        m /= 10;
        e += 1;
    }
    Some((m, e))
}

/// Arithmetic between a written constant the engine carries as a float
/// (`lhs` or `rhs`) and an integer or a `NUMERIC`, which PostgreSQL computes
/// in `numeric`: answered from the exact result, as the float nearest it
/// (the expression is described as one), rather than from the float
/// product. `i * 1e30` was 1e30 times the float, and `i + 1e30` 1e30 for
/// every `i`. Refused (22003) only where the engine could not hold the
/// exact result's integer part and the float is not that number. Against a
/// float, and for `/` and `%`, the float's answer stands.
fn numeric_literal_arith(lhs: &Expr, a: &Value, op: ArithOp, rhs: &Expr, b: &Value, got: Value) -> Result<Value, String> {
    let float_literal = |e: &Expr| matches!(e, Expr::Literal { db_type: DbType::F64, .. });
    let exact_typed = |v: &Value| {
        matches!(
            v.db_type(),
            Some(
                DbType::I8 | DbType::I16 | DbType::I32 | DbType::I64 | DbType::U8 | DbType::U16 | DbType::U32
                    | DbType::U64 | DbType::DECIMAL
            )
        )
    };
    let numeric = (float_literal(lhs) && exact_typed(b)) || (float_literal(rhs) && exact_typed(a));
    if !numeric || matches!(op, ArithOp::Div | ArithOp::Rem) || !matches!(got, Value::Data { db_type: DbType::F64, .. }) {
        return Ok(got);
    }
    let refused = || {
        format!(
            "numeric value of {} {} {} is out of range for exact arithmetic",
            as_text(a),
            op.symbol(),
            as_text(b)
        )
    };
    let Some((m, e)) = exact_decimal(a).zip(exact_decimal(b)).and_then(|(x, y)| exact_decimal_arith(x, op, y)) else {
        // Past an i128: the float product, unless its integer part is past
        // what the engine holds too.
        return match as_f64(&got) {
            Some(f) if f.is_finite() && f.abs() < 1e29 => Ok(got),
            _ => Err(refused()),
        };
    };
    let written = format!("{m}e{e}");
    match written.parse::<f64>() {
        Ok(v) if v.is_finite() && (round_to_engine(m, e).is_some() || float_holds_literal(&written, v)) => {
            Ok(Value::Data { bytes: v.to_le_bytes().to_vec(), db_type: DbType::F64 })
        }
        _ => Err(refused()),
    }
}

/// Whether `expr` evaluates to a `NUMERIC` whenever it is not NULL — so that
/// arithmetic against it is certain to take the decimal path.
///
/// Deliberately narrow: a column or literal of that type, or arithmetic with
/// one such operand (which `arith` sends down the decimal path, or refuses).
/// A `CASE` or `COALESCE` whose static type is NUMERIC may still produce an
/// integer at run time, and a float literal against an integer is float
/// arithmetic — converting it there would change the answer's type.
fn always_decimal(expr: &Expr) -> bool {
    crate::core::stack_limit::must();
    match expr {
        Expr::Column(field) => field.db_type == DbType::DECIMAL,
        Expr::Literal { db_type, .. } => *db_type == DbType::DECIMAL,
        Expr::NumericCast { .. } => true,
        Expr::Arith(a, _, b) => always_decimal(a) || always_decimal(b),
        _ => false,
    }
}

/// `v * 1.5` over a NUMERIC `v`: the float literal is converted to NUMERIC
/// once, here, instead of on every row. `decimal_arith` used to format the
/// float as text and parse it back per row, and the result is the same bytes
/// either way — the conversion is [`float_to_engine_decimal`] in both places.
/// A float column, or a float against an integer, is left alone:
/// `float_col * 1.5` stays float.
fn fold_float_literal_into_decimal(expr: Expr) -> Expr {
    let Expr::Arith(mut lhs, op, mut rhs) = expr else {
        return expr;
    };
    let convert = |side: &mut Box<Expr>, other: &Expr| {
        if let Expr::Literal {
            bytes,
            db_type: db_type @ (DbType::F32 | DbType::F64),
        } = side.as_ref()
        {
            if !always_decimal(other) {
                return;
            }
            let value = Value::Data {
                bytes: bytes.clone(),
                db_type: db_type.clone(),
            };
            // Only a float the engine scale holds. One with more places is
            // left a float: rounded to nine here, `d * 0.00000000011` was 0
            // and `a + 0.000000000001` was `a`. A *written* constant with
            // more places is no float (`numeric_constant` carries its digits);
            // this is a float the statement asked for or computed.
            if let Some(units) = as_f64(&value).filter(|f| float_is_engine_exact(*f)).and_then(float_to_engine_decimal) {
                **side = Expr::Literal {
                    bytes: units.to_le_bytes().to_vec(),
                    db_type: DbType::DECIMAL,
                };
            }
        }
    };
    convert(&mut rhs, &lhs);
    convert(&mut lhs, &rhs);
    Expr::Arith(lhs, op, rhs)
}

/// The product of two values at the engine scale, at the engine scale:
/// truncated toward zero, `None` only when the answer does not fit.
///
/// Shared with the scan's predicate engine (`row::math`), so `WHERE v * 2 = 200`
/// and `SELECT v * 2` cannot disagree about a single digit.
pub(crate) fn decimal_mul_engine(x: i128, y: i128) -> Option<i128> {
    let factor = 10i128.pow(crate::core::value_codec::DECIMAL_SCALE);
    match x.checked_mul(y) {
        Some(product) => Some(product / factor),
        None => mul_div_i128(x, y, factor),
    }
}

/// The quotient of two values at the engine scale, at the engine scale. The
/// caller has refused a zero divisor.
pub(crate) fn decimal_div_engine(x: i128, y: i128) -> Option<i128> {
    let factor = 10i128.pow(crate::core::value_codec::DECIMAL_SCALE);
    match x.checked_mul(factor) {
        Some(lifted) => Some(lifted / y),
        None => mul_div_i128(x, factor, y),
    }
}

/// `a * b / d`, truncated toward zero as `i128` division is, through a 256-bit
/// product. `None` only when the quotient itself does not fit an `i128`.
fn mul_div_i128(a: i128, b: i128, d: i128) -> Option<i128> {
    if d == 0 {
        return None;
    }
    let negative = (a < 0) ^ (b < 0) ^ (d < 0);
    let (hi, lo) = widening_mul_u128(a.unsigned_abs(), b.unsigned_abs());
    let q = div_u256_by_u128(hi, lo, d.unsigned_abs())?;
    if negative {
        // `i128::MIN` has no positive twin, so it is the one extra value the
        // negative side can hold.
        if q == i128::MIN.unsigned_abs() {
            Some(i128::MIN)
        } else {
            i128::try_from(q).ok().map(|v| -v)
        }
    } else {
        i128::try_from(q).ok()
    }
}

/// The full 256-bit product of two `u128`s, as (high, low) halves.
fn widening_mul_u128(a: u128, b: u128) -> (u128, u128) {
    const MASK: u128 = u64::MAX as u128;
    let (a_hi, a_lo) = (a >> 64, a & MASK);
    let (b_hi, b_lo) = (b >> 64, b & MASK);
    let ll = a_lo * b_lo;
    let lh = a_lo * b_hi;
    let hl = a_hi * b_lo;
    let hh = a_hi * b_hi;
    // The middle column: three terms below 2^128 each, summed with carries.
    let mid = (ll >> 64) + (lh & MASK) + (hl & MASK);
    let lo = (ll & MASK) | (mid << 64);
    let hi = hh + (lh >> 64) + (hl >> 64) + (mid >> 64);
    (hi, lo)
}

/// `(hi:lo) / d` for a divisor no wider than 127 bits — every magnitude of an
/// `i128` is — so the running remainder doubled always fits a `u128`. `None`
/// when the quotient needs more than 128 bits.
fn div_u256_by_u128(hi: u128, lo: u128, d: u128) -> Option<u128> {
    debug_assert!(d != 0 && d <= 1u128 << 127);
    if hi == 0 {
        return Some(lo / d);
    }
    // The quotient fits 128 bits exactly when the high half is below `d`.
    if hi >= d {
        return None;
    }
    let mut rem = hi;
    let mut q: u128 = 0;
    for bit in (0..128).rev() {
        rem = (rem << 1) | ((lo >> bit) & 1);
        q <<= 1;
        if rem >= d {
            rem -= d;
            q |= 1;
        }
    }
    Some(q)
}

/// An expression's value, computed to be stored in `target`.
///
/// Expressions compute at the engine's nine places ([`eval`]), which a
/// `NUMERIC(p, s)` column with more places cannot take back without loss:
/// `SET a = a + 0.000000000001` on a NUMERIC(20,12) holding 0.123456789123
/// stored 0.123456789000, its own last digits cut and the literal rounded
/// to 0, and `SET d = d * 0.00000000011` stored 0. So a value bound for a
/// NUMERIC column is first computed exactly ([`exact_numeric`]): `+ - * /`
/// and `COALESCE` over NUMERIC and integer columns and written numbers, at
/// whatever places they need, rounded once to the column's scale (half away
/// from zero, as PostgreSQL's assignment rounds). Anything else, or a value
/// the exact reading cannot settle, takes the engine path as before — which
/// refuses what it cannot carry rather than truncating it
/// ([`to_engine_scale`], [`decimal_arith`]).
/// An aggregate's argument for one row: a NUMERIC one as PostgreSQL computes
/// it (`pg_numeric`), a cell carrying its display scale, so `sum(n * 2)` over
/// a NUMERIC(10,4) shows 24.0000 and `sum(n * 1e30)` keeps its places;
/// anything else as `eval` gives it. At the engine's nine places the first
/// was 24.000000000, and a value past them could not be summed.
pub(crate) fn eval_aggregate_argument(expr: &Expr, row: &Row, schema: &[SchemaField]) -> Result<Value, String> {
    if static_type(expr) == DbType::DECIMAL {
        match pg_numeric(expr, row, schema)? {
            Some(None) => return Ok(Value::Null),
            Some(Some(v)) => return Ok(Value::Data { bytes: v.to_cell(), db_type: DbType::DECIMAL }),
            None => {}
        }
    }
    eval(expr, row, schema)
}

/// A product or a quotient of `NUMERIC`s as the float it is cast to: nearest
/// to what PostgreSQL computes, where the engine's nine places made
/// `(a / 3.0)::float8` 0.333333333. `None` for any other expression.
pub(crate) fn computed_as_float(expr: &Expr, row: &Row, schema: &[SchemaField]) -> Result<Option<Value>, String> {
    if static_type(expr) != DbType::DECIMAL || !numeric_product_or_quotient(expr) {
        return Ok(None);
    }
    Ok(match pg_numeric(expr, row, schema)? {
        Some(None) => Some(Value::Null),
        Some(Some(v)) => {
            let f = v.to_f64();
            f.is_finite().then(|| Value::Data { bytes: f.to_le_bytes().to_vec(), db_type: DbType::F64 })
        }
        None => None,
    })
}

pub(crate) fn eval_into(expr: &Expr, row: &Row, schema: &[SchemaField], target: &SchemaField) -> Result<Value, String> {
    // A `timestamp` (without time zone) value written into a text column: its
    // text with no offset (`from_engine_scale` renders a `timestamptz`'s).
    if matches!(target.db_type, DbType::STRING | DbType::CHAR) && yields_timestamp(expr) {
        return local_timestamp_text(eval(expr, row, schema)?);
    }
    // One kind of timestamp, or a date, into a column of the other: the cast
    // its assignment is, in the session's zone.
    let zone = crate::core::session_zone::current();
    if !zone.is_utc() && matches!(target.db_type, DbType::DATETIME | DbType::DATE | DbType::TIME) {
        let value = eval(expr, row, schema)?;
        let value = crate::core::rql::zoned::before_cast(value, expr, &target.literal_type(), zone)?;
        return from_engine_scale(value, target);
    }
    // A NUMERIC written into a text column is its text at the display scale
    // PostgreSQL gives it: `SET v = nu` over a NUMERIC(10,3) 2.500 stores
    // '2.500' and `SET v = 2.50 * 2` '5.00', where the engine-scale value's
    // own text was '2.5' and '5'.
    if matches!(target.db_type, DbType::STRING | DbType::CHAR) && static_type(expr) == DbType::DECIMAL {
        if let Some(value) = pg_numeric(expr, row, schema)? {
            let value = match value {
                None => Value::Null,
                Some(v) => Value::Data { bytes: v.to_text().into_bytes(), db_type: DbType::STRING },
            };
            return from_engine_scale(value, target);
        }
    }
    // `'{"a":1}' || '{"b":1}'` is text concatenation, which PostgreSQL
    // has no assignment cast from to `jsonb`: 42804, not the 22P02 of
    // reading the joined text as a document. (A document on either side
    // is `jsonb ||`, and a single literal is read as a document.)
    if target.db_type == DbType::JSONB && matches!(expr, Expr::Concat(..)) && static_type(expr) == DbType::STRING {
        return Err(format!("column \"{}\" is of type jsonb but expression is of type text", target.name));
    }
    if matches!(target.db_type, DbType::F64 | DbType::F32)
        && let Some(value) = computed_as_float(expr, row, schema)?
    {
        return from_engine_scale(value, target);
    }
    if target.db_type == DbType::DECIMAL {
        // PostgreSQL's value, as its operators compute it — a quotient rounded
        // at `select_div_scale`'s places first — then rounded to the column's
        // scale, as its assignment cast rounds.
        match pg_numeric(expr, row, schema)? {
            Some(None) => return Ok(Value::Null),
            Some(Some(v)) => return pg_numeric_into_any(v, target),
            None => {}
        }
        let scale = target.scale.unwrap_or(crate::core::value_codec::DECIMAL_SCALE);
        let exact = match exact_numeric(expr, row, schema, scale) {
            // The exact form is past an i128. Through the engine this is cut
            // to nine places, which a column keeping more must not take:
            // `SET a = a / 7` on a NUMERIC(38,20) of 1e13 stored
            // …714285714000000000000.
            Err(e) if e == EXACT_RANGE => {
                if scale > crate::core::value_codec::DECIMAL_SCALE {
                    return Err(format!(
                        "the value for column \"{}\" cannot be computed exactly at {} decimal places: its exact \
                         form has more digits than this engine carries (not supported)",
                        target.name, scale
                    ));
                }
                None
            }
            other => other?,
        };
        if let Some(value) = exact {
            return match value {
                None => Ok(Value::Null),
                // An unconstrained column keeps nine places: a value it cannot
                // hold exactly is refused, never rounded (`pg_numeric_into`).
                // A column that keeps each value's own scale takes the exact
                // value whole, to 38 digits; one carried as a float goes the
                // float's way (`from_engine_scale`, `float8_numeric`).
                Some(exact) if crate::core::value_codec::keeps_own_scale(target) && exact.err == 0.0 => {
                    let v = if exact.e >= 0 {
                        10i128
                            .checked_pow(exact.e as u32)
                            .and_then(|p| exact.m.checked_mul(p))
                            .map(crate::core::rql::pg_numeric::PgNum::int)
                    } else {
                        crate::core::rql::pg_numeric::PgNum::new(exact.m, exact.e.unsigned_abs())
                    };
                    match v {
                        Some(v) => pg_numeric_into(v, target),
                        None => {
                            let w = crate::core::rql::wide_numeric::WideNum {
                                m: num_bigint::BigInt::from(exact.m) * crate::core::rql::wide_numeric::pow10(exact.e.max(0) as u32),
                                s: exact.e.min(0).unsigned_abs(),
                            };
                            pg_numeric_into_any(w.into(), target)
                        }
                    }
                }
                Some(_) if crate::core::value_codec::keeps_own_scale(target) => eval(expr, row, schema)
                    .map_err(|e| column_refusal(e, target))
                    .and_then(|value| from_engine_scale(value, target)),
                Some(exact) if target.scale.is_none() && !exact.exact_at(scale) => {
                    Err(crate::core::value_codec::old_numeric_refusal(
                        &if exact.err == 0.0 { format!("\"{}\"", exact.text()) } else { "of this expression".to_string() },
                        &target.name,
                    ))
                }
                Some(exact) => match exact.settle(scale) {
                    Some(units) => Ok(Value::Data { bytes: units.to_le_bytes().to_vec(), db_type: DbType::DECIMAL }),
                    // Not settled: the engine path's own refusal when it has
                    // one (22003 for `i + 1e30`), and never its answer, which
                    // is the one this could not vouch for.
                    None => match eval(expr, row, schema).and_then(|value| from_engine_scale(value, target)) {
                        Err(e) => Err(e),
                        Ok(_) => Err(inexact_assignment(&target.name, scale)),
                    },
                },
            };
        }
    }
    eval(expr, row, schema)
        .map_err(|e| column_refusal(e, target))
        .and_then(|value| from_engine_scale(value, target))
}

/// An expression's refusal of a number past the nine places the engine
/// carries an evaluated NUMERIC at (`t::numeric` of a 39-place text), bound
/// for an unconstrained NUMERIC column: the column's own refusal
/// (`value_codec::refusal_for_column`), which names its limit, 38 places in
/// the seventeen-byte slot, or nine with the conversion hint in the old one.
/// Any other error is left as it is.
fn column_refusal(e: String, target: &SchemaField) -> String {
    if target.db_type != DbType::DECIMAL || target.scale.is_some() {
        return e;
    }
    let Some(rest) = e.strip_prefix("numeric value \"") else { return e };
    let Some((value, tail)) = rest.split_once('"') else { return e };
    if !tail.contains("decimal places a NUMERIC keeps here") {
        return e;
    }
    crate::core::value_codec::refusal_for_column(target, value)
}

/// A [`pg_numeric`] value stored in the `NUMERIC` column `target`: rounded
/// half away from zero to its declared scale. An unconstrained column keeps
/// the engine's nine places, and PostgreSQL would keep every place of the
/// value; one with digits past nine is refused, as such a written constant
/// is, rather than stored without them (`SET c = 2.0 / 3` stored
/// 0.666666667 for PostgreSQL's 0.66666666666666666667).
/// [`pg_numeric_into`] for a value in either form: one past 38 digits or
/// places is stored only where the column's scale rounds it into them.
pub(crate) fn pg_numeric_into_any(v: crate::core::rql::wide_numeric::AnyNum, target: &SchemaField) -> Result<Value, String> {
    use crate::core::rql::wide_numeric::AnyNum;
    let w = match v {
        AnyNum::N(n) => return pg_numeric_into(n, target),
        AnyNum::W(w) => w,
    };
    if let Some(scale) = target.scale.filter(|_| !crate::core::value_codec::keeps_own_scale(target)) {
        if let AnyNum::N(n) = AnyNum::from(w.round_to(scale)) {
            return pg_numeric_into(n, target);
        }
        return Err("value overflows numeric format".to_string());
    }
    // A column that keeps each value's own scale stores it whole, past 38
    // digits in its row's tail (`row_pointer::WIDE_NUMERIC_ESCAPE`), at a
    // declared scale when it has one.
    if crate::core::value_codec::keeps_own_scale(target) {
        let cell = crate::core::value_codec::hold_declared_numeric(w.to_cell(), target.scale, None)?;
        return Ok(Value::Data { bytes: cell, db_type: DbType::DECIMAL });
    }
    Err(crate::core::value_codec::old_numeric_refusal(&format!("\"{}\"", w.to_text()), &target.name))
}

pub(crate) fn pg_numeric_into(v: crate::core::rql::pg_numeric::PgNum, target: &SchemaField) -> Result<Value, String> {
    use crate::core::value_codec::DECIMAL_SCALE;
    // An unconstrained column that keeps each value's own scale stores it
    // whole, with its display scale, as PostgreSQL does.
    if crate::core::value_codec::keeps_own_scale(target) {
        let cell = crate::core::value_codec::hold_declared_numeric(v.to_cell(), target.scale, None)?;
        return Ok(Value::Data { bytes: cell, db_type: DbType::DECIMAL });
    }
    let overflow = || "value overflows numeric format".to_string();
    let units = match target.scale {
        Some(scale) => v.units_at(scale).ok_or_else(overflow)?,
        None if v.exact_at(DECIMAL_SCALE) => v.units_at(DECIMAL_SCALE).ok_or_else(overflow)?,
        None => {
            return Err(crate::core::value_codec::old_numeric_refusal(&format!("\"{}\"", v.to_text()), &target.name))
        }
    };
    Ok(Value::Data { bytes: units.to_le_bytes().to_vec(), db_type: DbType::DECIMAL })
}

/// A number as `m × 10^e`, with an upper bound on how far it may be from the
/// number the statement wrote: a fraction written with more digits than a
/// float keeps is carried as the float, which is within half an ulp of it.
#[derive(Debug, Clone, Copy)]
struct ExactNumber {
    m: i128,
    e: i32,
    err: f64,
}

impl ExactNumber {
    fn exact(m: i128, e: i32) -> Self {
        ExactNumber { m, e, err: 0.0 }
    }

    /// Whether this is certainly the number it says, with nothing past
    /// `places` places but zeros.
    fn exact_at(self, places: u32) -> bool {
        self.err == 0.0
            && (self.e >= -(places as i32)
                || 10i128.checked_pow((-self.e - places as i32) as u32).is_some_and(|d| self.m % d == 0))
    }

    /// The number's text (for a message).
    fn text(self) -> String {
        if self.e >= 0 {
            format!("{}{}", self.m, "0".repeat(self.e as usize))
        } else {
            crate::core::value_codec::format_decimal_scaled(self.m, self.e.unsigned_abs())
        }
    }

    fn approx(self) -> f64 {
        self.m as f64 * 10f64.powi(self.e)
    }

    /// Both at the smaller exponent; `None` past `i128`.
    fn aligned(a: Self, b: Self) -> Option<(i128, i128, i32)> {
        let e = a.e.min(b.e);
        let lift = |x: Self| x.m.checked_mul(10i128.checked_pow((x.e - e) as u32)?);
        Some((lift(a)?, lift(b)?, e))
    }

    /// `self` at `places` places, rounded half away from zero, when the bound
    /// on its error cannot move it to another value there; `None` otherwise,
    /// or when it does not fit.
    fn settle(self, places: u32) -> Option<i128> {
        // Worked fine enough to see the error bound, and two places past the
        // target, so the bound shows which way the rounding goes.
        let resolve = if self.err > 0.0 { (-self.err.log10()).ceil() as i64 + 2 } else { 0 };
        let finest = (places as i64 + 2).max(-(self.e as i64)).max(resolve).min(76) as u32;
        // Down to the target's own places when nothing finer fits.
        let (work, m) = (places..=finest.max(places + 2)).rev().find_map(|work| {
            let shift = work as i32 + self.e;
            let m = if shift >= 0 {
                self.m.checked_mul(10i128.checked_pow(shift as u32)?)?
            } else {
                // Places past `work` are a fraction of its last unit, which
                // the spread below takes in.
                10i128.checked_pow(shift.unsigned_abs()).map_or(0, |p| self.m / p)
            };
            Some((work, m))
        })?;
        let truncated = work as i32 + self.e < 0;
        let spread = if self.err == 0.0 && !truncated {
            0
        } else {
            let units = (self.err * 10f64.powi(work as i32)).ceil();
            if !units.is_finite() || units >= 1e30 {
                return None;
            }
            units as i128 + 1
        };
        let value = round_decimal(m, work, places)?;
        if spread != 0
            && (round_decimal(m.checked_sub(spread)?, work, places)? != value
                || round_decimal(m.checked_add(spread)?, work, places)? != value)
        {
            return None;
        }
        Some(value)
    }
}

fn inexact_assignment(column: &str, places: u32) -> String {
    format!(
        "the value for column \"{column}\" cannot be rounded to {places} decimal places with certainty: it \
         lies too close to a rounding boundary for the precision this expression is carried at (not supported)"
    )
}

/// An expression's value for output — a select list's item, a sort key —
/// computed exactly when it reads a NUMERIC column with more places than the
/// engine's and is exactly computable: `a + 1`, `-a`, `COALESCE(a, 0)`,
/// `a * 2` over a NUMERIC(20,12). Such a value is a cell carrying its own
/// scale, as an `AVG` result is, which the wire writes at that scale. Through
/// [`eval`] it was refused for the places past nine. Anything else is
/// [`eval`]'s.
pub(crate) fn eval_output(expr: &Expr, row: &Row, schema: &[SchemaField]) -> Result<Value, String> {
    eval_output_planned(expr, output_is_wide(expr), row, schema)
}

/// Whether [`eval_output`] reads `expr` exactly: a NUMERIC expression over a
/// NUMERIC column with more places than the engine's. Decided once per
/// statement by the callers that evaluate an expression per row, and handed
/// to [`eval_output_planned`]: decided per row, the walk cost a select list
/// or a sort key some 2–7% more instructions.
pub(crate) fn output_is_wide(expr: &Expr) -> bool {
    // Any computed NUMERIC is read through [`pg_numeric`], whose display scale
    // is PostgreSQL's; a plain column read is at its own declared scale.
    static_type(expr) == DbType::DECIMAL && (!matches!(expr, Expr::Column(_)) || reads_wide_decimal(expr, &[]))
}

/// [`pg_numeric`]'s refusal of a value it cannot carry exactly: more places
/// than 38 with digits there, or more digits than an i128 holds. PostgreSQL
/// computes it; cut to the engine's nine places it was answered wrong.
pub(crate) const PAST_38_DIGITS: &str = "the value of a NUMERIC expression needs more digits than the 38 this engine carries \
     exactly (not supported)";

/// Whether `expr` is integer-typed, as [`static_type`] would say, in one walk:
/// [`pg_numeric`] asks it of every arithmetic node on every row, and
/// `static_type` re-derives each operand's type several times over.
pub(crate) fn integer_typed(expr: &Expr) -> bool {
    crate::core::stack_limit::must();
    let integer = |t: &DbType| {
        matches!(
            t,
            DbType::I8 | DbType::I16 | DbType::I32 | DbType::I64 | DbType::U8 | DbType::U16 | DbType::U32 | DbType::U64
        )
    };
    match expr {
        Expr::Literal { db_type, .. } => integer(db_type),
        Expr::Column(field) => integer(&field.db_type),
        Expr::Arith(l, _, r) | Expr::Mod(l, r) => integer_typed(l) && integer_typed(r),
        Expr::Cast(_, t) => integer(t),
        Expr::Null | Expr::NumericCast { .. } | Expr::Concat(..) | Expr::JsonPath { .. } | Expr::Scalar(_) => false,
        _ => integer(&static_type(expr)),
    }
}

/// A `NUMERIC` expression's value with the display scale PostgreSQL gives it
/// ([`crate::core::rql::pg_numeric`]): a column's declared scale, a written
/// constant's own places, an integer's none; the larger for `+ - %`, the sum
/// for `*`, `select_div_scale` for `/`; the branch taken for `CASE`,
/// `COALESCE`, `LEAST`/`GREATEST` and `NULLIF`, whose result keeps the
/// chosen value's scale. Every step is exact; a quotient is rounded half away
/// from zero at its scale, as `numeric_div` rounds.
///
/// An unconstrained `NUMERIC` column is stored at the engine's nine places,
/// its own display scale lost, and is read with the places its value needs.
///
/// `Ok(None)` for a part this does not compute (a float, a function it does
/// not know, a value past an `i128`), for the caller's engine path to take;
/// `Ok(Some(None))` for NULL.
pub(crate) fn pg_numeric(
    expr: &Expr,
    row: &Row,
    schema: &[SchemaField],
) -> Result<Option<Option<crate::core::rql::wide_numeric::AnyNum>>, String> {
    crate::core::stack_limit::check()?;
    crate::core::cancel::turn(A_STEP * 4)?;
    use crate::core::rql::pg_numeric::{self as pgn, PgNum};
    use crate::core::rql::wide_numeric::AnyNum;
    let integer = |t: &DbType| {
        matches!(
            t,
            DbType::I8 | DbType::I16 | DbType::I32 | DbType::I64 | DbType::U8 | DbType::U16 | DbType::U32 | DbType::U64
        )
    };
    // A NUMERIC cell: sixteen bytes at `declared` places (the engine's, its
    // value's own, when nothing declared them), seventeen carrying its own,
    // or a wide one.
    let decimal = |bytes: &[u8], declared: Option<u32>| -> Option<AnyNum> {
        crate::core::rql::wide_numeric::read_cell(bytes, declared)
    };
    let whole = |value: Value| -> Option<Option<AnyNum>> {
        match value {
            Value::Null => Some(None),
            value => as_i64(&value).map(|v| Some(AnyNum::N(PgNum::int(v as i128)))),
        }
    };
    Ok(match expr {
        Expr::Null => Some(None),
        Expr::Literal { bytes, db_type: DbType::DECIMAL } => decimal(bytes, None).map(Some),
        Expr::Literal { bytes, db_type } if integer(db_type) => {
            whole(Value::Data { bytes: bytes.clone(), db_type: db_type.clone() })
        }
        Expr::Column(field) => match column_value(field, row, schema) {
            Value::Null => Some(None),
            Value::Data { bytes, db_type: DbType::DECIMAL } => decimal(&bytes, field.scale).map(Some),
            value @ Value::Data { .. } if integer(&field.db_type) => whole(value),
            _ => None,
        },
        Expr::Arith(l, ..) if matches!(**l, Expr::Arith(..)) => pg_numeric_chain(expr, row, schema)?,
        // Integer arithmetic is the engine's own, with PostgreSQL's integer
        // division: `(i / 2) * 1.5` halves `i` as an integer first.
        Expr::Arith(..) | Expr::Mod(..) if integer_typed(expr) => whole(eval(expr, row, schema)?),
        // Anything else over two numbers is NUMERIC; a side that is not one
        // (a float, a date) is `None`, and so is the whole.
        Expr::Arith(l, op, r) => {
            let (Some(a), Some(b)) = (pg_numeric(l, row, schema)?, pg_numeric(r, row, schema)?) else {
                return Ok(None);
            };
            let (Some(a), Some(b)) = (a, b) else { return Ok(Some(None)) };
            // Past what 38 digits hold, wide: the engine's nine places
            // answered `u / 100000000000` over 0.000000001 as 0.000000000.
            Some(Some(match op {
                ArithOp::Add => a.add(&b)?,
                ArithOp::Sub => a.sub(&b)?,
                ArithOp::Mul => a.mul(&b)?,
                ArithOp::Div => a.div(&b)?,
                ArithOp::Rem => a.rem(&b)?,
            }))
        }
        Expr::Mod(l, r) => {
            let (Some(a), Some(b)) = (pg_numeric(l, row, schema)?, pg_numeric(r, row, schema)?) else {
                return Ok(None);
            };
            let (Some(a), Some(b)) = (a, b) else { return Ok(Some(None)) };
            Some(Some(a.rem(&b)?))
        }
        Expr::Cast(inner, DbType::DECIMAL) => match static_type(inner) {
            t if t == DbType::DECIMAL || integer(&t) => pg_numeric(inner, row, schema)?,
            // `float8_numeric` / `float4_numeric`: the float's fifteen (six)
            // digit text, read back.
            DbType::F64 | DbType::F32 => match eval(inner, row, schema)? {
                Value::Null => Some(None),
                Value::Data { bytes, db_type: DbType::F64 } => {
                    <[u8; 8]>::try_from(bytes.as_slice()).ok().and_then(|b| pgn::from_f64(f64::from_le_bytes(b))).map(|v| Some(AnyNum::N(v)))
                }
                Value::Data { bytes, db_type: DbType::F32 } => {
                    <[u8; 4]>::try_from(bytes.as_slice()).ok().and_then(|b| pgn::from_f32(f32::from_le_bytes(b))).map(|v| Some(AnyNum::N(v)))
                }
                _ => None,
            },
            // `'1.50'::numeric` is two places, as `numeric_in` reads it.
            DbType::STRING => match eval(inner, row, schema)? {
                Value::Null => Some(None),
                Value::Data { bytes, db_type: DbType::STRING } => {
                    std::str::from_utf8(&bytes).ok().and_then(crate::core::rql::wide_numeric::parse_text).map(|v| Some(AnyNum::from(v)))
                }
                _ => None,
            },
            _ => None,
        },
        Expr::NumericCast { value, precision, scale } => match pg_numeric(value, row, schema)? {
            None => None,
            Some(None) => Some(None),
            Some(Some(v)) => {
                let rounded = v.round_to(*scale);
                crate::core::rql::wide_numeric::check_precision(&rounded, *precision, *scale)?;
                Some(Some(rounded))
            }
        },
        Expr::Coalesce(args) => {
            for arg in args {
                match pg_numeric(arg, row, schema)? {
                    None => return Ok(None),
                    Some(Some(v)) => return Ok(Some(Some(v))),
                    Some(None) => {}
                }
            }
            Some(None)
        }
        Expr::Case { whens, otherwise } => {
            for (cond, result) in whens {
                if eval_cond_3vl(cond, row, schema)? == Some(true) {
                    return pg_numeric(result, row, schema);
                }
            }
            match otherwise {
                Some(result) => pg_numeric(result, row, schema)?,
                None => Some(None),
            }
        }
        Expr::ByKey(values) => return pg_numeric(values.of(row, schema)?, row, schema),
        // NULLs ignored, NULL only when every one is. Of equal values the
        // first is kept, scale and all.
        Expr::Least(args) | Expr::Greatest(args) => {
            let greatest = matches!(expr, Expr::Greatest(_));
            let mut best: Option<AnyNum> = None;
            for arg in args {
                let Some(value) = pg_numeric(arg, row, schema)? else { return Ok(None) };
                let Some(x) = value else { continue };
                best = Some(match best {
                    None => x,
                    Some(b) => {
                        let order = x.cmp_value(&b);
                        if (greatest && order.is_gt()) || (!greatest && order.is_lt()) { x } else { b }
                    }
                });
            }
            Some(best)
        }
        Expr::NullIf(a, b) => {
            let (Some(x), Some(y)) = (pg_numeric(a, row, schema)?, pg_numeric(b, row, schema)?) else {
                return Ok(None);
            };
            match (x, y) {
                (Some(x), Some(y)) if x.cmp_value(&y).is_eq() => Some(None),
                (x, _) => Some(x),
            }
        }
        Expr::Call(TextFunc::Abs, args) if args.len() == 1 => match pg_numeric(&args[0], row, schema)? {
            Some(Some(v)) => Some(Some(v.abs())),
            other => other,
        },
        Expr::Call(TextFunc::ExtractField, args) if args.len() == 2 => {
            let field = args.first().and_then(field_literal).ok_or("EXTRACT lost its field")?;
            let value = eval(&args[1], row, schema)?;
            let zone = crate::core::session_zone::current();
            Some(if zone.is_utc() { date_field_value(field, &value)? } else { crate::core::rql::zoned::field(field, value, &args[1], zone)? }.map(AnyNum::N))
        }
        // The value rounded, at the places it had.
        Expr::Call(func @ (TextFunc::RoundKept | TextFunc::TruncKept), args) if static_type(expr) == DbType::DECIMAL => {
            let places = match args.get(1) {
                None | Some(Expr::Null) => None,
                Some(places) => match round_places(places) {
                    Some(p) => Some(p),
                    None => as_i64(&eval(places, row, schema)?).map(|p| p.clamp(-1000, 1000) as i32),
                },
            };
            match (pg_numeric(&args[0], row, schema)?, places) {
                (None, _) => None,
                (Some(None), _) | (_, None) => Some(None),
                (Some(Some(v)), Some(p)) => Some(Some(
                    if *func == TextFunc::TruncKept { v.trunc_places(p)? } else { v.round_places(p)? }.round_to(v.scale()),
                )),
            }
        }
        Expr::Call(func @ (TextFunc::Round | TextFunc::Trunc), args) if static_type(expr) == DbType::DECIMAL => {
            let places = match args.get(1) {
                None => Some(0),
                Some(Expr::Null) => None,
                Some(places) => match round_places(places) {
                    Some(p) => Some(p),
                    // Read from the row; past either end every answer is the same.
                    None => as_i64(&eval(places, row, schema)?).map(|p| p.clamp(-1000, 1000) as i32),
                },
            };
            match (pg_numeric(&args[0], row, schema)?, places) {
                (None, _) => None,
                (Some(None), _) | (_, None) => Some(None),
                (Some(Some(v)), Some(p)) => Some(Some(
                    if *func == TextFunc::Trunc { v.trunc_places(p)? } else { v.round_places(p)? },
                )),
            }
        }
        Expr::Call(func, args) if in_its_own_zone(func, args).is_some() => {
            let Some((inner, zone)) = in_its_own_zone(func, args) else { return Ok(None) };
            crate::core::session_zone::in_zone(zone, || pg_numeric(inner, row, schema))?
        }
        // A function that yields NUMERIC (`sqrt`, `ceil`, `exp`, `power`, …)
        // over NUMERIC arguments computed here, exactly and at their display
        // scale. Through the engine `sqrt(1::numeric / 3)` read its argument
        // at nine places and was wrong from the tenth digit on.
        Expr::Call(TextFunc::Pg(func), args) if static_type(expr) == DbType::DECIMAL => {
            let mut values = Vec::with_capacity(args.len());
            for arg in args {
                if static_type(arg) != DbType::DECIMAL {
                    values.push(eval(arg, row, schema)?);
                    continue;
                }
                match pg_numeric(arg, row, schema)? {
                    None => return Ok(None),
                    Some(None) => values.push(Value::Null),
                    Some(Some(v)) => values.push(Value::Data { bytes: v.to_cell(), db_type: DbType::DECIMAL }),
                }
            }
            let zone = crate::core::session_zone::current();
            let zoned = if zone.is_utc() {
                None
            } else {
                crate::core::rql::zoned::call(TextFunc::Pg(*func), args, &values, row, zone)?
            };
            let value = match zoned {
                Some(value) => value,
                None => crate::core::rql::pg_functions::call(*func, &values)?,
            };
            match value {
                Value::Null => Some(None),
                Value::Data { bytes, db_type: DbType::DECIMAL } => decimal(&bytes, None).map(Some),
                _ => None,
            }
        }
        // Any other integer-typed value — a cast to an integer, a call
        // returning one — is that integer exactly, at scale 0. Without this
        // `(x::int)::numeric / 3` fell back to the engine's nine places,
        // where PostgreSQL divides at `select_div_scale`'s sixteen or more.
        other if integer(&static_type(other)) => whole(eval(other, row, schema)?),
        _ => None,
    })
}

/// An argument of a function, a NUMERIC one at the places PostgreSQL shows it
/// with. A computed one is [`pg_numeric`]'s: at the engine's places
/// `to_jsonb('1.50'::numeric)` was 1.5, `concat(1.0 / 3)` had nine digits and
/// `array_position(a, '1.50'::numeric)` found nothing.
#[inline(never)]
fn shown_argument(arg: &Expr, row: &Row, schema: &[SchemaField]) -> Result<Value, String> {
    // (Only what may compute a NUMERIC is asked for its type, on every row.)
    let computed = match arg {
        Expr::Cast(_, t) => *t == DbType::DECIMAL,
        Expr::NumericCast { .. } => true,
        Expr::Arith(..) | Expr::Mod(..) | Expr::Coalesce(_) | Expr::Case { .. } | Expr::Least(_) | Expr::Greatest(_) | Expr::NullIf(..) | Expr::Call(..) => {
            static_type(arg) == DbType::DECIMAL
        }
        // `concat(avg(a))`: the aggregate's own places, which are more than
        // the engine's.
        Expr::Column(f) => {
            f.db_type == DbType::DECIMAL
                && f.scale.is_some_and(|s| s > crate::core::value_codec::DECIMAL_SCALE)
                && f.name.starts_with(crate::core::rql::aggregate::COMPUTED_INPUT_PREFIX)
        }
        _ => false,
    };
    if computed && let Some(value) = pg_numeric(arg, row, schema)? {
        return Ok(value.map_or(Value::Null, |v| Value::Data { bytes: v.to_cell(), db_type: DbType::DECIMAL }));
    }
    let value = eval(arg, row, schema)?;
    Ok(match display_scale(arg) {
        Some(scale) => crate::core::rql::pg_functions::shown_at(value, scale),
        None => value,
    })
}

/// [`pg_numeric`] of arithmetic over arithmetic, `a op b op c …`, from the
/// left. Its beginning is the engine's integer arithmetic for as far as every
/// operand is an integer: found once here, where asking it at each operator
/// took time by the square of the chain's length, for each row.
fn pg_numeric_chain(
    expr: &Expr,
    row: &Row,
    schema: &[SchemaField],
) -> Result<Option<Option<crate::core::rql::wide_numeric::AnyNum>>, String> {
    use crate::core::rql::wide_numeric::AnyNum;
    // Each operator, the last one first: what it makes, itself and its right
    // side.
    let mut links: smallvec::SmallVec<[(&Expr, ArithOp, &Expr); 8]> = smallvec::SmallVec::new();
    let mut first = expr;
    while let Expr::Arith(l, op, r) = first {
        links.push((first, *op, &**r));
        first = l;
    }
    links.reverse();
    let mut whole = 0usize;
    if integer_typed(first) {
        while whole < links.len() && integer_typed(links[whole].2) {
            whole += 1;
        }
    }
    let mut made = match whole {
        0 => pg_numeric(first, row, schema)?,
        n => match eval(links[n - 1].0, row, schema)? {
            Value::Null => Some(None),
            value => as_i64(&value).map(|v| Some(AnyNum::N(crate::core::rql::pg_numeric::PgNum::int(v as i128)))),
        },
    };
    for (_, op, right) in links[whole..].iter() {
        let b = pg_numeric(right, row, schema)?;
        made = match (made, b) {
            (Some(Some(a)), Some(Some(b))) => Some(Some(match op {
                ArithOp::Add => a.add(&b)?,
                ArithOp::Sub => a.sub(&b)?,
                ArithOp::Mul => a.mul(&b)?,
                ArithOp::Div => a.div(&b)?,
                ArithOp::Rem => a.rem(&b)?,
            })),
            (Some(_), Some(_)) => Some(None),
            _ => None,
        };
    }
    Ok(made)
}

/// [`eval_output`] with [`output_is_wide`] already decided.
pub(crate) fn eval_output_planned(expr: &Expr, wide: bool, row: &Row, schema: &[SchemaField]) -> Result<Value, String> {
    if wide {
        // PostgreSQL's value at PostgreSQL's display scale, in a cell that
        // carries it: `1.0 / 3` is twenty places, `0.00001 * 0.00001` ten,
        // `2.50 * 2` two. Through the engine each was cut to nine places.
        match pg_numeric(expr, row, schema)? {
            Some(None) => return Ok(Value::Null),
            Some(Some(v)) => return Ok(Value::Data { bytes: v.to_cell(), db_type: DbType::DECIMAL }),
            None => {}
        }
        if let Some(value) = wide_exact(expr, row, schema)? {
            let Some(x) = value else { return Ok(Value::Null) };
            let (m, scale) = if x.e <= 0 {
                (x.m, x.e.unsigned_abs())
            } else {
                (
                    x.m.checked_mul(10i128.checked_pow(x.e as u32).ok_or("value overflows numeric format")?)
                        .ok_or("value overflows numeric format")?,
                    0,
                )
            };
            if scale <= 38 {
                return Ok(Value::Data {
                    bytes: crate::core::value_codec::decimal_cell_with_scale(m, scale),
                    db_type: DbType::DECIMAL,
                });
            }
        }
    }
    eval(expr, row, schema)
}

thread_local! {
    /// Why the last CHECK evaluation on this thread met a regular expression
    /// it could not answer for PostgreSQL (see `TextFunc::CheckRegexpLike`).
    static CHECK_UNCERTAIN: std::cell::RefCell<Option<String>> = const { std::cell::RefCell::new(None) };
}

/// Takes the reason the CHECK evaluated since the last call could not be
/// vouched for, if it could not.
pub(crate) fn take_check_uncertainty() -> Option<String> {
    CHECK_UNCERTAIN.with(|u| u.borrow_mut().take())
}

/// Whether `expr` holds a `NUMERIC` product, quotient or remainder, whose
/// value the engine's nine places can cut ([`pg_numeric`] computes it
/// exactly). Decided once per condition ([`Condition::wide`]).
pub(super) fn numeric_product_or_quotient(expr: &Expr) -> bool {
    match expr {
        Expr::ByKey(values) => values.product,
        Expr::Arith(a, op, b) => {
            (matches!(op, ArithOp::Mul | ArithOp::Div | ArithOp::Rem) && static_type(expr) == DbType::DECIMAL)
                || numeric_product_or_quotient(a)
                || numeric_product_or_quotient(b)
        }
        Expr::Mod(a, b) | Expr::NullIf(a, b) | Expr::Concat(a, b) => {
            numeric_product_or_quotient(a) || numeric_product_or_quotient(b)
        }
        Expr::Call(_, args) | Expr::Coalesce(args) | Expr::Least(args) | Expr::Greatest(args) => {
            args.iter().any(numeric_product_or_quotient)
        }
        Expr::Cast(inner, _) => numeric_product_or_quotient(inner),
        Expr::NumericCast { value, .. } | Expr::TypmodCast { value, .. } => numeric_product_or_quotient(value),
        Expr::Case { whens, otherwise } => {
            whens.iter().any(|(_, r)| numeric_product_or_quotient(r))
                || otherwise.as_deref().is_some_and(numeric_product_or_quotient)
        }
        // A truth value, as a `CASE`'s results are read above.
        Expr::Truth(_) => false,
        Expr::Column(_)
        | Expr::Literal { .. }
        | Expr::Null
        | Expr::Scalar(_)
        | Expr::JsonPath { .. }
        | Expr::PathOf { .. }
        | Expr::DynamicPath { .. } => false,
    }
}

/// Whether `expr` reads a NUMERIC column with more places than the engine's.
///
/// Asked per row (a comparison, an output item), so it walks the tree and
/// allocates nothing: collecting `columns_of` cloned every field it met,
/// which cost 2–7% of the instructions of `a * 1.1` over 60k rows.
pub(super) fn reads_wide_decimal(expr: &Expr, schema: &[SchemaField]) -> bool {
    let _ = schema;
    fn wide_cond(cond: &Cond) -> bool {
        crate::core::stack_limit::must();
        match cond {
            Cond::Cmp(c) => wide(&c.left) || c.right.as_deref().is_some_and(wide),
            Cond::And(parts) | Cond::Or(parts) => parts.iter().any(wide_cond),
            Cond::Not(inner) => wide_cond(inner),
        }
    }
    fn wide(expr: &Expr) -> bool {
        crate::core::stack_limit::must();
        match expr {
            Expr::Column(f) => {
                f.db_type == DbType::DECIMAL && f.scale.is_some_and(|s| s > crate::core::value_codec::DECIMAL_SCALE)
            }
            Expr::Literal { .. } => is_wide_literal(expr),
            Expr::Null | Expr::Scalar(_) | Expr::JsonPath { .. } | Expr::PathOf { .. } | Expr::DynamicPath { .. } => false,
            Expr::Concat(a, b) | Expr::NullIf(a, b) | Expr::Mod(a, b) | Expr::Arith(a, _, b) => wide(a) || wide(b),
            Expr::Call(_, args) | Expr::Coalesce(args) | Expr::Least(args) | Expr::Greatest(args) => args.iter().any(wide),
            Expr::Cast(inner, _) => wide(inner),
            Expr::NumericCast { value, .. } | Expr::TypmodCast { value, .. } => wide(value),
            Expr::Case { whens, otherwise } => {
                whens.iter().any(|(c, r)| wide_cond(c) || wide(r)) || otherwise.as_deref().is_some_and(wide)
            }
            Expr::Truth(cond) => wide_cond(cond),
            Expr::ByKey(values) => values.wide,
        }
    }
    wide(expr)
}

/// The exact value of `expr` when it reads a NUMERIC column with more places
/// than the engine's and is exactly computable (`Some(None)` for NULL);
/// `None` when either is not so, for the engine path to take.
fn wide_exact(expr: &Expr, row: &Row, schema: &[SchemaField]) -> Result<Option<Option<ExactNumber>>, String> {
    if !reads_wide_decimal(expr, schema) {
        return Ok(None);
    }
    Ok(exact_numeric_or_engine(expr, row, schema, 30)?.filter(|v| v.is_none_or(|x| x.err == 0.0)))
}

/// [`eval_into`]'s exact reading of `expr`: `Ok(None)` when it has a part
/// this does not compute, `Ok(Some(None))` for NULL. `places` is the scale
/// the answer is wanted at, which a division works past.
fn exact_numeric(
    expr: &Expr,
    row: &Row,
    schema: &[SchemaField],
    places: u32,
) -> Result<Option<Option<ExactNumber>>, String> {
    crate::core::stack_limit::check()?;
    crate::core::cancel::turn(A_STEP)?;
    let integer = |t: &DbType| {
        matches!(
            t,
            DbType::I8 | DbType::I16 | DbType::I32 | DbType::I64 | DbType::I128 | DbType::U8 | DbType::U16 | DbType::U32
                | DbType::U64
        )
    };
    Ok(match expr {
        Expr::Null => Some(None),
        Expr::Column(field) if field.db_type == DbType::DECIMAL || integer(&field.db_type) => {
            match column_value(field, row, schema) {
                Value::Null => Some(None),
                Value::Data { bytes, db_type: DbType::DECIMAL } => match <[u8; 16]>::try_from(bytes.as_slice()) {
                    Ok(raw) => Some(Some(ExactNumber::exact(
                        i128::from_le_bytes(raw),
                        -(field.scale.unwrap_or(crate::core::value_codec::DECIMAL_SCALE) as i32),
                    ))),
                    Err(_) => None,
                },
                value => as_i64(&value).map(|v| Some(ExactNumber::exact(v as i128, 0))),
            }
        }
        Expr::Literal { bytes, db_type } if *db_type == DbType::DECIMAL || integer(db_type) => {
            let value = Value::Data { bytes: bytes.clone(), db_type: db_type.clone() };
            exact_decimal(&value).map(|(m, e)| Some(ExactNumber::exact(m, e)))
        }
        // A float literal is the number written when a float holds it, which
        // `numeric_constant` makes certain from 1e8 up; below, it may carry
        // more digits than the float keeps, and is within an ulp of it.
        Expr::Literal { bytes, db_type: DbType::F64 } => {
            let value = Value::Data { bytes: bytes.clone(), db_type: DbType::F64 };
            match (exact_decimal(&value), as_f64(&value)) {
                (Some((m, e)), Some(v)) => Some(Some(ExactNumber {
                    m,
                    e,
                    err: if v.abs() < FLOAT_KEEPS_BELOW { v.abs() * f64::EPSILON } else { 0.0 },
                })),
                _ => None,
            }
        }
        Expr::Coalesce(args) => {
            let mut found = Some(None);
            for arg in args {
                match exact_numeric(arg, row, schema, places)? {
                    None => return Ok(None),
                    Some(Some(v)) => {
                        found = Some(Some(v));
                        break;
                    }
                    Some(None) => {}
                }
            }
            found
        }
        Expr::Cast(inner, DbType::DECIMAL) => exact_numeric(inner, row, schema, places)?,
        // `x::numeric(p, s)`, and a written constant held to its own places
        // (`with_written_scale`): rounded there, when the rounding is certain.
        Expr::NumericCast { value, precision, scale } => match exact_numeric(value, row, schema, places)? {
            Some(Some(x)) => {
                let Some(units) = x.settle(*scale) else { return Ok(None) };
                crate::core::value_codec::check_numeric_precision(units, *precision, *scale)?;
                Some(Some(ExactNumber::exact(units, -(*scale as i32))))
            }
            other => other,
        },
        // The branch taken, exactly: through the engine a branch with more
        // places than nine made the whole CASE a float.
        Expr::Case { whens, otherwise } => {
            for (cond, result) in whens {
                if eval_cond_3vl(cond, row, schema)? == Some(true) {
                    return exact_numeric(result, row, schema, places);
                }
            }
            match otherwise {
                Some(result) => return exact_numeric(result, row, schema, places),
                None => Some(None),
            }
        }
        Expr::ByKey(values) => return exact_numeric(values.of(row, schema)?, row, schema, places),
        // NULLs ignored, NULL only when every one is, as PostgreSQL has it.
        Expr::Least(args) | Expr::Greatest(args) => {
            let greatest = matches!(expr, Expr::Greatest(_));
            let mut best: Option<ExactNumber> = None;
            for arg in args {
                let Some(value) = exact_numeric(arg, row, schema, places)? else { return Ok(None) };
                let Some(x) = value else { continue };
                if x.err != 0.0 {
                    return Ok(None);
                }
                best = Some(match best {
                    None => x,
                    Some(b) => {
                        let Some((p, q, _)) = ExactNumber::aligned(x, b) else { return Ok(None) };
                        if (p > q) == greatest && p != q { x } else { b }
                    }
                });
            }
            Some(best)
        }
        // Integer arithmetic is the engine's own, exact already and with
        // PostgreSQL's integer division and range: `1 / 3` is 0.
        Expr::Arith(..) if integer(&static_type(expr)) => match eval(expr, row, schema)? {
            Value::Null => Some(None),
            value => as_i64(&value).map(|v| Some(ExactNumber::exact(v as i128, 0))),
        },
        Expr::Arith(l, op, r) if !matches!(op, ArithOp::Rem) => {
            let (Some(a), Some(b)) = (exact_numeric(l, row, schema, places)?, exact_numeric(r, row, schema, places)?)
            else {
                return Ok(None);
            };
            let (Some(a), Some(b)) = (a, b) else {
                return Ok(Some(None));
            };
            exact_arith(a, *op, b, places)?.map(Some)
        }
        _ => None,
    })
}

/// `a op b` exactly for `+ - *`, and for `/` to `places + 6` places with
/// the cut in the error bound. `None` past `i128`.
fn exact_arith(a: ExactNumber, op: ArithOp, b: ExactNumber, places: u32) -> Result<Option<ExactNumber>, String> {
    let (fa, fb) = (a.approx().abs(), b.approx().abs());
    let range = || EXACT_RANGE.to_string();
    Ok(match op {
        ArithOp::Add | ArithOp::Sub => {
            let (x, y, e) = ExactNumber::aligned(a, b).ok_or_else(range)?;
            let m = if matches!(op, ArithOp::Add) { x.checked_add(y) } else { x.checked_sub(y) }.ok_or_else(range)?;
            Some(ExactNumber { m, e, err: a.err + b.err })
        }
        ArithOp::Mul => Some(ExactNumber {
            m: a.m.checked_mul(b.m).ok_or_else(range)?,
            e: a.e + b.e,
            err: fa * b.err + fb * a.err + a.err * b.err,
        }),
        ArithOp::Div => {
            if b.m == 0 {
                return Err("division by zero".to_string());
            }
            // q = a / b at 10^-k: a.m · 10^(a.e - b.e + k) / b.m, with k
            // large enough that the numerator is lifted, never cut: six
            // places past the target where an i128 holds that, else as few
            // as one past it (`a / 7` on a NUMERIC(38,20) of 1e13).
            let lowest = (places as i32 + 1).max(b.e - a.e);
            let mut found = None;
            for k in (lowest..=(places as i32 + 6).max(lowest)).rev() {
                let shift = (a.e - b.e + k) as u32;
                if let Some(numerator) = 10i128.checked_pow(shift).and_then(|p| a.m.checked_mul(p)) {
                    found = Some((k, numerator));
                    break;
                }
            }
            let (k, numerator) = found.ok_or_else(range)?;
            let (q, r) = (numerator / b.m, numerator % b.m);
            // What each operand's own error makes of the quotient.
            let carried = if fb > 0.0 { a.err / fb + fa * b.err / (fb * fb) } else { 0.0 };
            if r == 0 {
                // Exact: `19.99 / 2` is 9.995, a tie the rounding settles.
                Some(ExactNumber { m: q, e: -k, err: carried })
            } else {
                // A sticky digit past the cut: the quotient lies strictly
                // between q and the next unit, so a tie at the target is
                // never mistaken for one, and the cut is in the bound.
                let sign = numerator.signum() * b.m.signum();
                let m = q.checked_mul(10).and_then(|m| m.checked_add(5 * sign)).ok_or_else(range)?;
                Some(ExactNumber { m, e: -(k + 1), err: 0.5 * 10f64.powi(-k) + carried })
            }
        }
        ArithOp::Rem => None,
    })
}

/// [`exact_arith`]'s word for a value whose exact form an i128 cannot hold:
/// the engine path may still answer it (at nine places), which is fine for a
/// NUMERIC that keeps no more and a cut for one that keeps more.
const EXACT_RANGE: &str = "\u{1}exact form out of range";

/// [`exact_numeric`], with a value past its range taken as one it does not
/// compute, for the engine path to answer or refuse.
fn exact_numeric_or_engine(
    expr: &Expr,
    row: &Row,
    schema: &[SchemaField],
    places: u32,
) -> Result<Option<Option<ExactNumber>>, String> {
    match exact_numeric(expr, row, schema, places) {
        Err(e) if e == EXACT_RANGE => Ok(None),
        other => other,
    }
}

/// Lifts a `NUMERIC(p, s)` column's stored integer to the engine scale, so
/// arithmetic and comparisons see one scale whatever each column declared.
///
/// A scale above the engine's is truncated to it — expressions compute at the
/// engine scale, and a column that keeps more places only keeps them in
/// storage. An up-scale that overflows is refused rather than wrapped.
pub(crate) fn to_engine_scale(value: Value, field: &SchemaField) -> Result<Value, String> {
    use crate::core::value_codec::DECIMAL_SCALE;
    let Some(scale) = field.scale.filter(|s| *s != DECIMAL_SCALE) else {
        return Ok(value);
    };
    match value {
        Value::Data {
            bytes,
            db_type: DbType::DECIMAL,
        } if bytes.len() == 16 => {
            let raw = i128::from_le_bytes(bytes.as_slice().try_into().unwrap());
            // More places than the engine's nine: the value at the column's
            // own scale, in the cell that says it, which every operator and
            // comparison reads by value. Moved down to nine places it was
            // cut, or refused, and a refusal in a WHERE read as "no match":
            // `a = 0.1234567891` over a NUMERIC(20,10) found nothing.
            if scale > DECIMAL_SCALE && !field.name.starts_with(crate::core::rql::aggregate::COMPUTED_INPUT_PREFIX) {
                return Ok(Value::Data {
                    bytes: crate::core::value_codec::decimal_cell_with_scale(raw, scale),
                    db_type: DbType::DECIMAL,
                });
            }
            // Too many digits to carry nine places: the value at its own
            // scale, as above (`h = 1234…456.50` over a NUMERIC(38,2)).
            let Some(lifted) = rescale_decimal(raw, scale, DECIMAL_SCALE) else {
                return Ok(Value::Data {
                    bytes: crate::core::value_codec::decimal_cell_with_scale(raw, scale),
                    db_type: DbType::DECIMAL,
                });
            };
            // Places past the engine's are cut by the move down. A value
            // that has digits there is refused rather than answered without
            // them: `a + 1` over a NUMERIC(20,12) holding 0.123456789123 gave
            // 1.123456789000. A value stored in the column is computed
            // exactly instead (`eval_into`).
            // A finished aggregate (`AVG(v) + 1`) is not a stored value: it
            // is read at nine places, as it always was.
            if scale > DECIMAL_SCALE
                && !field.name.starts_with(crate::core::rql::aggregate::COMPUTED_INPUT_PREFIX)
                && rescale_decimal(lifted, DECIMAL_SCALE, scale).is_none_or(|back| back != raw)
            {
                return Err(format!(
                    "numeric value of column \"{}\" has more than {} decimal places, which an expression \
                     here cannot carry exactly (not supported)",
                    field.name, DECIMAL_SCALE
                ));
            }
            Ok(Value::Data {
                bytes: lifted.to_le_bytes().to_vec(),
                db_type: DbType::DECIMAL,
            })
        }
        other => Ok(other),
    }
}

/// An expression result about to be stored in `field`, in the column's own
/// type: the inverse of [`to_engine_scale`] for a `NUMERIC(p, s)` column —
/// `UPDATE … SET v = v + 1` — and PostgreSQL's assignment cast for an integer
/// one.
///
/// The write path copies the bytes it is given into the column's slot, so a
/// value wider than the column lost its high bytes: `SET i = i * 1000000000`
/// on an `int4` stored 705032704, and `SET s = s + 1` at 32767 stored -32768,
/// both reported as success. An integer that does not fit is PostgreSQL's
/// `integer out of range`; a fraction assigned to an integer rounds half away
/// from zero, as its `numeric → int` cast does.
pub(crate) fn from_engine_scale(mut value: Value, field: &SchemaField) -> Result<Value, String> {
    use crate::core::value_codec::DECIMAL_SCALE;
    // A NUMERIC past 38 digits: stored whole where the column keeps each
    // value's own scale, rounded where it declares one, and as an integer or
    // a float what PostgreSQL's assignment cast makes of it.
    if let Value::Data { bytes, db_type: DbType::DECIMAL } = &value
        && crate::core::rql::wide_numeric::is_wide_cell(bytes)
    {
        let n = decimal_value_as_any(bytes)?;
        return match field.db_type {
            DbType::DECIMAL => pg_numeric_into_any(n, field),
            DbType::F32 | DbType::F64 => {
                let f = n.to_f64();
                if !f.is_finite() {
                    return Err("value out of range: overflow".to_string());
                }
                Ok(Value::Data { bytes: f.to_le_bytes().to_vec(), db_type: DbType::F64 })
            }
            DbType::I8 | DbType::I16 | DbType::I32 | DbType::I64 | DbType::U8 | DbType::U16 | DbType::U32 | DbType::U64 => {
                match n.round_to(0) {
                    crate::core::rql::wide_numeric::AnyNum::N(w) => {
                        let whole = i64::try_from(w.m).map_err(|_| integer_out_of_range(&field.db_type))?;
                        Ok(Value::Data { bytes: whole.to_le_bytes().to_vec(), db_type: DbType::I64 })
                    }
                    crate::core::rql::wide_numeric::AnyNum::W(_) => Err(integer_out_of_range(&field.db_type)),
                }
            }
            _ => Ok(Value::Data { bytes: n.to_text().into_bytes(), db_type: DbType::STRING }),
        };
    }
    // A NUMERIC carrying its own scale (a constant past nine places, folded
    // or not) bound for another type: PostgreSQL's assignment cast from
    // `numeric`, rounded half away from zero for an integer. Its seventeen
    // bytes read as an engine-scale NUMERIC failed `SET n = 3 + 0.00000000001`
    // with "a numeric could not be read".
    if let Value::Data { bytes, db_type: DbType::DECIMAL } = &value {
        if bytes.len() == 17 && field.db_type != DbType::DECIMAL {
            let (m, own) = crate::core::value_codec::split_decimal_cell(bytes).ok_or("a numeric could not be read")?;
            let own = own.unwrap_or(DECIMAL_SCALE);
            value = match field.db_type {
                DbType::I8 | DbType::I16 | DbType::I32 | DbType::I64 | DbType::U8 | DbType::U16 | DbType::U32
                | DbType::U64 => {
                    let whole = round_decimal(m, own, 0).ok_or_else(|| integer_out_of_range(&field.db_type))?;
                    let whole = i64::try_from(whole).map_err(|_| integer_out_of_range(&field.db_type))?;
                    Value::Data { bytes: whole.to_le_bytes().to_vec(), db_type: DbType::I64 }
                }
                DbType::F32 | DbType::F64 => match as_f64(&value) {
                    Some(f) => Value::Data { bytes: f.to_le_bytes().to_vec(), db_type: DbType::F64 },
                    None => return Err("a numeric could not be read".to_string()),
                },
                _ => value,
            };
        }
    }
    // A NUMERIC carrying its own scale, or a float, bound for a NUMERIC
    // column: rounded to a declared scale; into an unconstrained column,
    // which keeps nine places, stored when exact there and refused (0A000)
    // when a nonzero digit lies past them — the same rule on every path in
    // (`pg_numeric_into`). A float is its fifteen-digit text (six for
    // `real`), as PostgreSQL's float-to-numeric cast reads it; it was rounded
    // to nine places in silence: `SET u = f / 3` stored 0.033333333. Into a
    // NUMERIC(p, s) too: a `real` 2.675 is its six-digit text 2.675, and
    // rounds to 2.68 as PostgreSQL's does; its binary value 2.67499995…
    // rounded to 2.67.
    if field.db_type == DbType::DECIMAL {
        use crate::core::rql::pg_numeric::{self as pgn, PgNum};
        let read = match &value {
            Value::Data { bytes, db_type: DbType::DECIMAL } if bytes.len() == 17 => {
                crate::core::value_codec::split_decimal_cell(bytes).and_then(|(m, own)| PgNum::new(m, own?))
            }
            Value::Data { bytes, db_type: DbType::F64 } => {
                <[u8; 8]>::try_from(bytes.as_slice()).ok().map(f64::from_le_bytes).and_then(pgn::from_f64)
            }
            Value::Data { bytes, db_type: DbType::F32 } => {
                <[u8; 4]>::try_from(bytes.as_slice()).ok().map(f32::from_le_bytes).and_then(pgn::from_f32)
            }
            _ => None,
        };
        if let Some(v) = read {
            return pg_numeric_into(v, field);
        }
        // A float `float8_numeric` cannot read into the 38 places a NUMERIC
        // carries here (`1e-300`, `1e-39`), or one with no numeric value (NaN,
        // an infinity): refused, as `f::numeric` is. It fell through to the
        // nine-place path below and was stored as 0 with no error.
        if let Value::Data { bytes, db_type: DbType::F64 | DbType::F32 } = &value {
            let v = match bytes.len() {
                8 => <[u8; 8]>::try_from(bytes.as_slice()).ok().map(f64::from_le_bytes),
                4 => <[u8; 4]>::try_from(bytes.as_slice()).ok().map(|b| f64::from(f32::from_le_bytes(b))),
                _ => None,
            };
            // A declared scale rounds a float too small for 38 places to zero,
            // as PostgreSQL's assignment does (`1e-200` into a NUMERIC(10,2)
            // is 0.00), and one too large for it overflows the field.
            // A declared `NUMERIC(p, s)` past 38 digits takes a float past
            // them too, by its text (`float8_numeric`), at its scale.
            if let (Some(v), Some(_)) = (v, field.scale)
                && v.is_finite()
                && crate::core::value_codec::keeps_own_scale(field)
                && let Some(w) =
                    crate::core::rql::wide_numeric::parse_text(&crate::core::value_codec::pg_float8_text(v))
            {
                return pg_numeric_into_any(w.into(), field);
            }
            if let (Some(v), Some(_)) = (v, field.scale) {
                if v.is_finite() && v.abs() < 1.0 {
                    return pg_numeric_into(PgNum::int(0), field);
                }
                if v.is_finite() {
                    return Err(format!("numeric field overflow for column \"{}\"", field.name));
                }
            }
            if let Some(v) = v {
                let old_format = !crate::core::value_codec::keeps_own_scale(field);
                return Err(if v.is_finite() && old_format && v.abs() < 1.0 {
                    // A sixteen-byte column keeps nine places: its own refusal,
                    // with the conversion hint.
                    crate::core::value_codec::old_numeric_refusal(
                        &crate::core::value_codec::double_quoted(&crate::core::value_codec::pg_float8_text(v)),
                        &field.name,
                    )
                } else if v.is_finite() && old_format {
                    format!("numeric field overflow for column \"{}\"", field.name)
                } else if v.is_finite() {
                    crate::core::value_codec::own_scale_refusal(
                        &crate::core::value_codec::double_quoted(&crate::core::value_codec::pg_float8_text(v)),
                        &field.name,
                    )
                } else {
                    crate::core::value_codec::numeric_special_refusal(v, field.scale.is_some())
                });
            }
        }
        // Into a column that keeps each value's own scale: an engine-scale
        // NUMERIC at the places its value needs (the zeros past them are the
        // engine's, not the value's), an integer as itself, text as written.
        if crate::core::value_codec::keeps_own_scale(field) {
            let own = match &value {
                Value::Null => return Ok(Value::Null),
                Value::Data { bytes, db_type: DbType::DECIMAL } => <[u8; 16]>::try_from(bytes.as_slice())
                    .ok()
                    .map(|b| PgNum::trimmed(i128::from_le_bytes(b), DECIMAL_SCALE)),
                Value::Data { db_type: DbType::STRING | DbType::CHAR, .. } => {
                    let text = as_text(&value);
                    Some(
                        pgn::parse_text(text.trim())
                            .ok_or_else(|| crate::core::value_codec::refusal_for_column(field, text.trim()))?,
                    )
                }
                other @ Value::Data {
                    db_type:
                        DbType::I8 | DbType::I16 | DbType::I32 | DbType::I64 | DbType::U8 | DbType::U16 | DbType::U32
                        | DbType::U64,
                    ..
                } => as_i64(other).map(|n| PgNum::int(n as i128)),
                _ => None,
            };
            if let Some(v) = own {
                return pg_numeric_into(v, field);
            }
        }
    }
    let number = |v: &Value| {
        matches!(
            v.db_type(),
            Some(
                DbType::I8 | DbType::I16 | DbType::I32 | DbType::I64 | DbType::U8 | DbType::U16 | DbType::U32
                    | DbType::U64 | DbType::F32 | DbType::F64 | DbType::DECIMAL
            )
        )
    };
    // A date, a timestamp and an interval each have their own layout, so one
    // bound for a column of another type is converted, as PostgreSQL's
    // assignment cast does, or refused. Its bytes used to be copied into the
    // slot as they were: `SET ts = '2024-01-01'::date` put a four-byte day
    // count in a timestamp and read back as 1970-01-01 00:17:22, and a
    // timestamp in a date column kept half of itself. A number and a date
    // have no assignment cast either way.
    let temporal = |t: &DbType| matches!(t, DbType::DATE | DbType::DATETIME | DbType::INTERVAL);
    if let Value::Data { db_type: from, .. } = &value {
        if *from != field.db_type && (temporal(from) || temporal(&field.db_type)) {
            let mismatch = || {
                format!(
                    "column \"{}\" is of type {} but expression is of type {}",
                    field.name,
                    crate::core::value_codec::pg_input_type_name(&field.db_type),
                    crate::core::value_codec::pg_input_type_name(from)
                )
            };
            let convertible = (temporal(from) && temporal(&field.db_type))
                || *from == DbType::STRING
                || field.db_type == DbType::STRING;
            if !convertible {
                return Err(mismatch());
            }
            // Text bound for a `timestamp` (without time zone) column is read
            // as that column reads a literal, its zone discarded: `SET a =
            // CASE … THEN '… 10:00+02' END` stored 08:00 where the same
            // literal written directly, and PostgreSQL, store 10:00.
            if *from == DbType::STRING && field.literal_type() == DbType::TIMESTAMP {
                let text = as_text(&value);
                return crate::core::value_codec::encode_literal(&DbType::TIMESTAMP, text.trim())
                    .map(|bytes| Value::Data { bytes, db_type: DbType::DATETIME })
                    .ok_or_else(mismatch);
            }
            // (A date's midnight in a `timestamp` column is that wall clock, not
            // the instant it is in the session's zone.)
            let target = if field.literal_type() == DbType::TIMESTAMP { &DbType::TIMESTAMP } else { &field.db_type };
            return cast(value.clone(), target).map_err(|_| mismatch());
        }
    }
    // A document column takes a document, or text it can read as one; any
    // other value's bytes were copied into the slot as they were, so text
    // bound for a `jsonb` column was stored where no reader could open it.
    // A document bound for a text column is its JSON, PostgreSQL's
    // assignment cast to a string type.
    if field.db_type == DbType::JSONB {
        return match value {
            Value::Null | Value::Data { db_type: DbType::JSONB, .. } => Ok(value),
            Value::Data { db_type: DbType::STRING | DbType::CHAR, .. } => {
                as_jsonb(value).map(|bytes| Value::Data { bytes, db_type: DbType::JSONB })
            }
            Value::Data { db_type: from, .. } => Err(format!(
                "column \"{}\" is of type jsonb but expression is of type {}",
                field.name,
                crate::core::value_codec::pg_input_type_name(&from)
            )),
        };
    }
    if matches!(field.db_type, DbType::STRING | DbType::CHAR)
        && matches!(value, Value::Data { db_type: DbType::JSONB, .. })
    {
        return Ok(Value::Data {
            bytes: as_text(&value).into_bytes(),
            db_type: DbType::STRING,
        });
    }
    // Text bound for a type whose literal is text with a syntax of its own
    // (bytea, an array, an address, a geometric type, a range, …) is read by
    // that type's input, as the same literal written directly is
    // (`lexer_ur::value_to_mb`). Its bytes were copied into the slot:
    // `SET b = CASE WHEN … THEN '\x0909' ELSE b END` stored the six
    // characters, and an array column could not read the text back at all and
    // answered NULL. A value its input refuses is refused, never stored.
    if let Value::Data { db_type: DbType::STRING | DbType::CHAR, .. } = &value {
        let text_input = matches!(field.db_type, DbType::BYTEA | DbType::ARRAY | DbType::INET)
            || crate::core::value_codec::has_text_literal(&field.db_type);
        if text_input {
            let text = as_text(&value);
            let read = if field.db_type == DbType::BYTEA {
                crate::core::value_codec::byteain(&text).ok()
            } else {
                crate::core::value_codec::encode_literal(&field.db_type, &text)
            };
            return match read {
                Some(bytes) => Ok(Value::Data { bytes, db_type: field.db_type.clone() }),
                None => Err(crate::core::value_codec::refusal_message(&field.db_type, &text)),
            };
        }
    }
    // Any other value bound for a text column is its text, PostgreSQL's
    // assignment cast to a string type. Its bytes were copied into the slot:
    // `SET v = n + 1` stored the integer's four bytes, `SET v = (1e1)` a
    // decimal's sixteen, and `SET v = (65)` read back as 'A'.
    if matches!(field.db_type, DbType::STRING | DbType::CHAR) {
        match &value {
            Value::Data { db_type: DbType::STRING | DbType::CHAR, .. } | Value::Null => {}
            Value::Data { db_type: DbType::BOOL, bytes } => {
                let text = if bytes.first().copied().unwrap_or(0) != 0 { "true" } else { "false" };
                return Ok(Value::Data { bytes: text.as_bytes().to_vec(), db_type: DbType::STRING });
            }
            Value::Data { .. } => return cast(value, &DbType::STRING),
        }
    }
    // Text bound for a number, a boolean or a UUID is read as one, or refused
    // as that type's input refuses it. Its bytes were copied into the slot:
    // `SET b = '5' || ''` stored 53, the code of the character `5`, and a
    // NUMERIC(10,2) read the same byte as 0.53.
    if matches!(value, Value::Data { db_type: DbType::STRING, .. })
        && (number(&Value::Data { bytes: Vec::new(), db_type: field.db_type.clone() })
            || matches!(field.db_type, DbType::BOOL | DbType::UUID))
    {
        let text = as_text(&value);
        value = cast(value, &field.db_type).map_err(|e| {
            if e.contains(" cannot be read as ") && field.db_type == DbType::DECIMAL {
                // An unconstrained NUMERIC's own refusal, with its limit.
                crate::core::value_codec::refusal_for_column(field, &text)
            } else if e.contains(" cannot be read as ") {
                crate::core::value_codec::refusal_message(&field.db_type, &text)
            } else {
                e
            }
        })?;
    }
    // A float column takes any number as a float, as the assignment cast does.
    // A written fraction is a NUMERIC now, and its sixteen bytes in an
    // eight-byte slot would be read back as an unrelated float.
    if matches!(field.db_type, DbType::F32 | DbType::F64) {
        return if number(&value) { cast(value, &field.db_type) } else { Ok(value) };
    }
    if field.db_type != DbType::DECIMAL {
        return to_integer_column(value, &field.db_type);
    }
    // An integer or a float bound for a NUMERIC column becomes one at the
    // engine scale first; its own bytes in the sixteen-byte slot were not a
    // number at all.
    let value = match &value {
        Value::Data { db_type, .. } if number(&value) && *db_type != DbType::DECIMAL => {
            // A float meets a declared scale once, from the digits that
            // round-trip it. Rounding it to the engine scale first and then to
            // the column's rounded twice: 20.1649999999 became 20.165, then
            // 20.17, where PostgreSQL stores 20.16.
            if let (DbType::F32 | DbType::F64, Some(scale)) = (db_type, field.scale) {
                let stored = as_f64(&value)
                    .filter(|f| f.is_finite())
                    .and_then(|f| crate::core::value_codec::parse_decimal_rounded(&format!("{}", f), scale))
                    .ok_or_else(|| format!("numeric field overflow for column \"{}\"", field.name))?;
                return Ok(Value::Data {
                    bytes: stored.to_le_bytes().to_vec(),
                    db_type: DbType::DECIMAL,
                });
            }
            let units = match db_type {
                DbType::F32 | DbType::F64 => as_f64(&value).and_then(float_to_engine_decimal),
                _ => as_i64(&value).and_then(|v| (v as i128).checked_mul(10i128.pow(DECIMAL_SCALE))),
            }
            .ok_or_else(|| format!("numeric field overflow for column \"{}\"", field.name))?;
            Value::Data {
                bytes: units.to_le_bytes().to_vec(),
                db_type: DbType::DECIMAL,
            }
        }
        _ => value,
    };
    let Some(scale) = field.scale.filter(|s| *s != DECIMAL_SCALE) else {
        return Ok(value);
    };
    match value {
        Value::Data {
            bytes,
            db_type: DbType::DECIMAL,
        } if bytes.len() == 16 => {
            let raw = i128::from_le_bytes(bytes.as_slice().try_into().unwrap());
            // Rounded half away from zero, as PostgreSQL rounds into a declared
            // scale; truncating stored 20.26 for `SET p = p * 1.005` at 20.17.
            let stored = round_decimal(raw, DECIMAL_SCALE, scale).ok_or_else(|| {
                format!("numeric field overflow for column \"{}\"", field.name)
            })?;
            Ok(Value::Data {
                bytes: stored.to_le_bytes().to_vec(),
                db_type: DbType::DECIMAL,
            })
        }
        other => Ok(other),
    }
}

/// Refuses a value [`from_engine_scale`] brought to a `NUMERIC(p, s)` column
/// that the column's precision cannot hold — `numeric field overflow`. The
/// precision lives in the type-modifier sidecar, not on the field, so the
/// caller passes the table's modifiers.
pub(crate) fn check_declared_precision(
    value: &Value,
    field: &SchemaField,
    modifiers: &[crate::core::rql::type_modifier::TypeModifier],
) -> Result<(), String> {
    let Value::Data {
        bytes,
        db_type: DbType::DECIMAL,
    } = value
    else {
        return Ok(());
    };
    let Some(precision) = crate::core::rql::type_modifier::precision_of(&field.name, modifiers) else {
        return Ok(());
    };
    // A declared `NUMERIC(p, s)` past 38 digits keeps each value at its own
    // scale (`value_codec::hold_declared_numeric` put it at `s`).
    if crate::core::value_codec::keeps_own_scale(field) {
        let Some(scale) = field.scale else { return Ok(()) };
        return match crate::core::rql::wide_numeric::read_cell(bytes, None) {
            Some(v) => crate::core::rql::wide_numeric::check_precision(&v, precision, scale),
            None => Ok(()),
        };
    }
    let Ok(raw) = <[u8; 16]>::try_from(bytes.as_slice()) else {
        return Ok(());
    };
    crate::core::value_codec::check_numeric_precision(
        i128::from_le_bytes(raw),
        precision,
        field.scale.unwrap_or(crate::core::value_codec::DECIMAL_SCALE),
    )
}

/// `value`, assigned to `field`, held to the field's declared text length
/// (`type_modifier::TextTypmod::assign`): a `character(n)` value without its
/// trailing spaces, past the length an error (22001).
pub(crate) fn held_to_text_length(value: Value, field: &SchemaField) -> Result<Value, String> {
    match &value {
        // A legacy `CHAR` column takes the value's text as `character(1)`
        // does (`value_codec::legacy_char_assign`): `SET c = c || 'zz'` is
        // 22001 and `SET c = 5` is `'5'`. The bytes were copied into the
        // cell, cut at four: the first four of a longer text, a number's
        // little-endian bytes.
        Value::Data { bytes, db_type } if field.db_type == DbType::CHAR => {
            let text = match db_type {
                DbType::CHAR => crate::core::value_codec::legacy_char_text(bytes).to_string(),
                DbType::STRING => std::str::from_utf8(bytes)
                    .map_err(|_| "invalid byte sequence for encoding \"UTF8\"".to_string())?
                    .to_string(),
                _ => as_text(&value),
            };
            let held = crate::core::value_codec::legacy_char_assign(&text)?;
            Ok(Value::Data { bytes: held.to_vec(), db_type: DbType::CHAR })
        }
        // A text value to a declared length, a time value to a declared
        // precision (`type_modifier::assign_bytes` checks the column's type).
        // (`bit` and `bit varying` are stored alike, and held alike.)
        Value::Data { bytes, db_type }
            if *db_type == field.db_type
                || *db_type == DbType::STRING
                || (*db_type == DbType::BIT && field.db_type == DbType::VARBIT)
                || (*db_type == DbType::VARBIT && field.db_type == DbType::BIT) =>
        {
            match crate::core::rql::type_modifier::assign_bytes(field, bytes)? {
                Some(held) => Ok(Value::Data { bytes: held, db_type: db_type.clone() }),
                None => Ok(value),
            }
        }
        _ => Ok(value),
    }
}

/// A number assigned to an integer column, at that column's width or refused.
/// Any other target takes the value unchanged.
pub(crate) fn to_integer_column(value: Value, target: &DbType) -> Result<Value, String> {
    if !matches!(
        target,
        DbType::I8 | DbType::I16 | DbType::I32 | DbType::I64 | DbType::U8 | DbType::U16 | DbType::U32 | DbType::U64
    ) {
        return Ok(value);
    }
    let whole: i128 = match &value {
        Value::Null => return Ok(Value::Null),
        Value::Data {
            bytes,
            db_type: DbType::DECIMAL,
        } if crate::core::value_codec::is_numeric_cell_with_scale(bytes) => {
            let n = decimal_value_as_any(bytes)?.round_to(0);
            match n {
                crate::core::rql::wide_numeric::AnyNum::N(n) => n.m,
                crate::core::rql::wide_numeric::AnyNum::W(_) => return Err(integer_out_of_range(target)),
            }
        }
        Value::Data {
            bytes,
            db_type: DbType::DECIMAL,
        } => {
            let raw = i128::from_le_bytes(
                bytes.as_slice().try_into().map_err(|_| "a numeric could not be read".to_string())?,
            );
            round_decimal(raw, crate::core::value_codec::DECIMAL_SCALE, 0)
                .ok_or_else(|| integer_out_of_range(target))?
        }
        Value::Data {
            db_type: DbType::F32 | DbType::F64,
            ..
        } => {
            let f = as_f64(&value).unwrap_or(f64::NAN);
            // Ties to even: PostgreSQL converts a float with `rint`, so
            // `2.5::float8::int` is 2 and `-2.5` is -2. Only `numeric` rounds
            // half away from zero (`2.5::numeric::int` is 3), which is the arm
            // above. This used `f64::round` for both, so every exact .5 from a
            // float landed one away from PostgreSQL's answer, with no error.
            let r = f.round_ties_even();
            if !f.is_finite() || r.abs() >= 1.7e38 {
                return Err(integer_out_of_range(target));
            }
            r as i128
        }
        Value::Data { db_type, .. }
            if matches!(
                db_type,
                DbType::I8 | DbType::I16 | DbType::I32 | DbType::I64 | DbType::U8 | DbType::U16 | DbType::U32 | DbType::U64
            ) =>
        {
            as_i64(&value).ok_or_else(|| integer_out_of_range(target))? as i128
        }
        // Anything else is not a number this conversion knows; it is left as
        // it was, which is what this did for every type before.
        _ => return Ok(value),
    };
    let (min, max): (i128, i128) = match target {
        DbType::I8 => (i8::MIN.into(), i8::MAX.into()),
        DbType::I16 => (i16::MIN.into(), i16::MAX.into()),
        DbType::I32 => (i32::MIN.into(), i32::MAX.into()),
        DbType::U8 => (0, u8::MAX.into()),
        DbType::U16 => (0, u16::MAX.into()),
        DbType::U32 => (0, u32::MAX.into()),
        DbType::U64 => (0, u64::MAX.into()),
        _ => (i64::MIN.into(), i64::MAX.into()),
    };
    if whole < min || whole > max {
        return Err(integer_out_of_range(target));
    }
    let bytes = match target {
        DbType::I8 => (whole as i8).to_le_bytes().to_vec(),
        DbType::I16 => (whole as i16).to_le_bytes().to_vec(),
        DbType::I32 => (whole as i32).to_le_bytes().to_vec(),
        DbType::U8 => (whole as u8).to_le_bytes().to_vec(),
        DbType::U16 => (whole as u16).to_le_bytes().to_vec(),
        DbType::U32 => (whole as u32).to_le_bytes().to_vec(),
        DbType::U64 => (whole as u64).to_le_bytes().to_vec(),
        _ => (whole as i64).to_le_bytes().to_vec(),
    };
    Ok(Value::Data {
        bytes,
        db_type: target.clone(),
    })
}

/// Moves a scaled integer to a smaller scale rounding half away from zero, as
/// PostgreSQL rounds a value into a declared scale; upward it is exact, as in
/// [`rescale_decimal`]. `None` on overflow.
pub(crate) fn round_decimal(raw: i128, from: u32, to: u32) -> Option<i128> {
    if from <= to {
        return rescale_decimal(raw, from, to);
    }
    let divisor = 10i128.checked_pow(from - to)?;
    let quotient = raw / divisor;
    let remainder = raw % divisor;
    // `|remainder| >= divisor / 2`, without doubling a remainder near the top
    // of the range.
    if remainder.unsigned_abs() >= divisor.unsigned_abs() - remainder.unsigned_abs() {
        quotient.checked_add(raw.signum())
    } else {
        Some(quotient)
    }
}

/// Moves a scaled integer from one scale to another: exact upward (or `None`
/// on overflow), truncated toward zero downward, as a declared scale truncates.
pub(crate) fn rescale_decimal(raw: i128, from: u32, to: u32) -> Option<i128> {
    use std::cmp::Ordering;
    match from.cmp(&to) {
        Ordering::Equal => Some(raw),
        Ordering::Less => raw.checked_mul(10i128.checked_pow(to - from)?),
        Ordering::Greater => Some(raw / 10i128.checked_pow(from - to)?),
    }
}

/// Microseconds in a day, the step between two consecutive dates.
const DAY_US: i64 = 86_400_000_000;

/// A date's day count from PostgreSQL's epoch, 2000-01-01.
fn date_days(value: &Value) -> Option<i32> {
    match value {
        Value::Data {
            bytes,
            db_type: DbType::DATE,
        } => Some(i32::from_be_bytes(bytes.as_slice().try_into().ok()?)),
        _ => None,
    }
}

fn date_value(days: i64) -> Result<Value, String> {
    let days = i32::try_from(days).map_err(|_| "date out of range".to_string())?;
    Ok(Value::Data {
        bytes: days.to_be_bytes().to_vec(),
        db_type: DbType::DATE,
    })
}

/// A date or a timestamp as microseconds since the Unix epoch, which is how a
/// timestamp is stored; a date is its midnight.
fn instant_of(db_type: &DbType, bytes: &[u8]) -> Option<i64> {
    // An infinite date is that infinity as a timestamp too.
    if let Some(last) = crate::core::date_input::infinity_of(db_type, bytes) {
        return Some(if last { i64::MAX } else { i64::MIN });
    }
    match db_type {
        DbType::DATE => {
            let days = i32::from_be_bytes(bytes.try_into().ok()?);
            (i64::from(days) + i64::from(crate::core::pg_types::PG_EPOCH_DAYS)).checked_mul(DAY_US)
        }
        DbType::DATETIME => Some(i64::from_le_bytes(bytes.try_into().ok()?)),
        _ => None,
    }
}

/// `CURRENT_DATE` is evaluated as a timestamp at midnight. As an operand of
/// arithmetic it is the date it names, so `CURRENT_DATE + 1` is tomorrow and
/// not one microsecond past midnight.
/// A quoted literal beside a number is that number's type, as PostgreSQL
/// reads an untyped literal: `"lock" - '1'` (Nextcloud binds every amount as
/// a string) was "'-' needs numeric operands", and its file locks were never
/// released. Anything else is left as it is.
fn untyped_operand(expr: Expr, op: ArithOp, other: &Expr) -> Result<Expr, String> {
    let Expr::Literal { db_type: DbType::STRING, .. } = &expr else {
        return Ok(expr);
    };
    if matches!(other, Expr::Literal { db_type: DbType::STRING, .. }) {
        return Ok(expr);
    }
    untyped_as(expr, op, other, &static_type(other))
}

/// [`untyped_operand`] for a quoted literal beside `other`, a value of the
/// type `its_type`.
fn untyped_as(expr: Expr, op: ArithOp, other: &Expr, its_type: &DbType) -> Result<Expr, String> {
    let target = match its_type {
        DbType::I8 | DbType::I16 | DbType::U8 => "smallint",
        DbType::I32 | DbType::U16 => "integer",
        DbType::I64 | DbType::U32 | DbType::U64 => "bigint",
        DbType::F32 | DbType::F64 => "double precision",
        DbType::DECIMAL | DbType::I128 | DbType::U128 => "numeric",
        // By PostgreSQL's operators: an unknown beside a value is first tried
        // as the value's own type (`'2024-01-05' - d`, `ts - '2024-01-01'`,
        // `i + '1 day'`), else as the one type an operator takes there
        // (`ts + '1 day'`, `'2' * i`). `d + '1'` is ambiguous there too.
        DbType::DATE if matches!(op, ArithOp::Sub) => "date",
        DbType::DATETIME | DbType::TIME if matches!(op, ArithOp::Add) => "interval",
        DbType::TIME if matches!(op, ArithOp::Sub) => "time",
        DbType::DATETIME if matches!(op, ArithOp::Sub) => {
            if yields_timestamp(other) {
                "timestamp"
            } else {
                "timestamptz"
            }
        }
        DbType::INTERVAL if matches!(op, ArithOp::Add | ArithOp::Sub) => "interval",
        DbType::INTERVAL if matches!(op, ArithOp::Mul | ArithOp::Div) => "double precision",
        DbType::TIME if matches!(op, ArithOp::Add) => "interval",
        DbType::TIME if matches!(op, ArithOp::Sub) => "time",
        DbType::INET | DbType::CIDR if matches!(op, ArithOp::Add) => "bigint",
        DbType::INET | DbType::CIDR if matches!(op, ArithOp::Sub) => "inet",
        _ => return Ok(expr),
    };
    cast_to(expr, target)
}

/// Arithmetic with an infinite date or timestamp, as PostgreSQL's operators:
/// moved by days or an interval it stays infinite, and its distance to
/// another time is an infinite interval. `None` when neither side is one.
fn infinite_arith(a: &Value, op: ArithOp, b: &Value) -> Option<Result<Value, String>> {
    let time = |v: &Value| matches!(v.db_type(), Some(DbType::DATE | DbType::DATETIME));
    let infinity = |v: &Value| match v {
        Value::Data { bytes, db_type } => crate::core::date_input::infinity_of(db_type, bytes),
        Value::Null => None,
    };
    let (last, value, other) = match (infinity(a), infinity(b)) {
        (None, None) => return None,
        (Some(last), _) => (last, a, b),
        (None, Some(last)) => (last, b, a),
    };
    if other.is_null() {
        return Some(Ok(Value::Null));
    }
    if time(a) && time(b) {
        if !matches!(op, ArithOp::Sub) {
            return None;
        }
        let dates = a.db_type() == Some(&DbType::DATE) && b.db_type() == Some(&DbType::DATE);
        if dates {
            return Some(Err("cannot subtract infinite dates".to_string()));
        }
        let instant = |v: &Value| match v {
            Value::Data { bytes, db_type } => instant_of(db_type, bytes),
            Value::Null => None,
        };
        let (Some(later), Some(earlier)) = (instant(a), instant(b)) else {
            return Some(Err("a timestamp could not be read".to_string()));
        };
        return Some(
            crate::core::pg_types::interval_of_instants(later, earlier)
                .map(|span| Value::Data { bytes: crate::core::pg_types::encode_interval(span), db_type: DbType::INTERVAL })
                .ok_or_else(|| "interval out of range".to_string()),
        );
    }
    let moved = match op {
        ArithOp::Add => true,
        ArithOp::Sub => infinity(a).is_some(),
        _ => false,
    };
    // A date and an interval or a time of day make a timestamp.
    let target = match (value.db_type(), other.db_type()) {
        (Some(DbType::DATE), Some(DbType::INTERVAL | DbType::TIME | DbType::TIMETZ)) => DbType::DATETIME,
        (Some(DbType::DATE), _) if as_i64(other).is_some() => DbType::DATE,
        (Some(DbType::DATETIME), Some(DbType::INTERVAL)) => DbType::DATETIME,
        _ => return None,
    };
    if !moved {
        return None;
    }
    // Moved the other way without end, it is nowhere.
    if let Value::Data { bytes, db_type: DbType::INTERVAL } = other
        && endless_interval(bytes).is_some_and(|longer| (longer == matches!(op, ArithOp::Add)) != last)
    {
        return Some(Err("timestamp out of range".to_string()));
    }
    let bytes = crate::core::date_input::infinite_value(&target, last)?;
    Some(Ok(Value::Data { bytes, db_type: target }))
}

/// `inet + n`, `n + inet`, `inet - n` and `inet - inet`, PostgreSQL's
/// arithmetic of addresses. An address moved is an `inet`, also from a `cidr`.
fn address_arith(a: &Value, op: ArithOp, b: &Value) -> Result<Value, String> {
    let address = |v: &Value| match v {
        Value::Data { bytes, db_type: DbType::INET | DbType::CIDR } => Some(bytes.clone()),
        _ => None,
    };
    let number = |v: &Value| match v.db_type() {
        Some(DbType::I8 | DbType::I16 | DbType::I32 | DbType::I64 | DbType::U8 | DbType::U16 | DbType::U32) => as_i64(v).map(i128::from),
        _ => None,
    };
    let moved = |from: Vec<u8>, by: i128| {
        crate::core::value_codec::inet_moved(&from, by)
            .map(|to| Value::Data { bytes: to.to_vec(), db_type: DbType::INET })
            .ok_or_else(|| "result is out of range".to_string())
    };
    match (address(a), address(b), number(a), number(b), op) {
        (Some(x), Some(y), _, _, ArithOp::Sub) => crate::core::value_codec::inet_distance(&x, &y)
            .map(|n| Value::Data { bytes: n.to_le_bytes().to_vec(), db_type: DbType::I64 }),
        (Some(x), None, _, Some(n), ArithOp::Add) => moved(x, n),
        (Some(x), None, _, Some(n), ArithOp::Sub) => moved(x, -n),
        (None, Some(y), Some(n), _, ArithOp::Add) => moved(y, n),
        _ => {
            let name = |v: &Value| v.db_type().map_or("unknown", crate::core::value_codec::pg_input_type_name);
            Err(format!("operator does not exist: {} {} {}", name(a), op.symbol(), name(b)))
        }
    }
}

fn date_operand(expr: Expr) -> Expr {
    match expr {
        Expr::Scalar(crate::core::rql::aggregate::ScalarFunc::CurrentDate) => {
            Expr::Cast(Box::new(expr), DbType::DATE)
        }
        other => other,
    }
}

/// Arithmetic with a date on either side, by PostgreSQL's operators:
/// `date ± integer` and `integer + date` are a date that many days away,
/// `date - date` is the day count between them (an `integer`), `date ±
/// interval` is a timestamp, and a date against a timestamp is that
/// timestamp's arithmetic with the date's midnight. Anything else is refused.
fn date_arith(a: &Value, op: ArithOp, b: &Value) -> Result<Value, String> {
    let integer = |v: &Value| {
        matches!(
            v.db_type(),
            Some(DbType::I8 | DbType::I16 | DbType::I32 | DbType::I64 | DbType::U8 | DbType::U16 | DbType::U32)
        )
    };
    let refuse = || {
        format!(
            "operator does not exist: {} {} {}",
            a.db_type().map(crate::core::value_codec::pg_input_type_name).unwrap_or("unknown"),
            op.symbol(),
            b.db_type().map(crate::core::value_codec::pg_input_type_name).unwrap_or("unknown")
        )
    };
    let as_timestamp = |v: &Value| -> Value {
        match v {
            Value::Data {
                bytes,
                db_type: DbType::DATE,
            } => match instant_of(&DbType::DATE, bytes) {
                Some(us) => Value::Data {
                    bytes: us.to_le_bytes().to_vec(),
                    db_type: DbType::DATETIME,
                },
                None => v.clone(),
            },
            other => other.clone(),
        }
    };
    match (date_days(a), date_days(b)) {
        (Some(x), Some(y)) if matches!(op, ArithOp::Sub) => {
            let diff = i64::from(x) - i64::from(y);
            Ok(Value::Data {
                bytes: (diff as i32).to_le_bytes().to_vec(),
                db_type: DbType::I32,
            })
        }
        (Some(x), None) if integer(b) && matches!(op, ArithOp::Add | ArithOp::Sub) => {
            let n = as_i64(b).ok_or_else(refuse)?;
            let n = if matches!(op, ArithOp::Sub) { n.checked_neg().ok_or_else(refuse)? } else { n };
            date_value(i64::from(x).checked_add(n).ok_or_else(|| "date out of range".to_string())?)
        }
        (None, Some(y)) if integer(a) && matches!(op, ArithOp::Add) => {
            let n = as_i64(a).ok_or_else(refuse)?;
            date_value(i64::from(y).checked_add(n).ok_or_else(|| "date out of range".to_string())?)
        }
        // A date meeting an interval or a timestamp is its midnight; the
        // timestamp arithmetic below takes it from there.
        (Some(_), None)
            if matches!(
                (b.db_type(), op),
                (Some(DbType::INTERVAL), ArithOp::Add | ArithOp::Sub) | (Some(DbType::DATETIME), ArithOp::Sub)
            ) =>
        {
            arith(&as_timestamp(a), op, b)
        }
        (None, Some(_)) if matches!((a.db_type(), op), (Some(DbType::DATETIME), ArithOp::Sub)) => {
            arith(a, op, &as_timestamp(b))
        }
        // `interval + date`, which the timestamp arithmetic reads date first.
        (None, Some(_)) if matches!((a.db_type(), op), (Some(DbType::INTERVAL), ArithOp::Add)) => {
            arith(&as_timestamp(b), op, a)
        }
        // `date + timetz` and `timetz + date`: that time of day, in its own
        // zone, on that date — an instant, a `timestamptz` (PostgreSQL's
        // `datetimetz_pl`). The zone is stored as seconds west of UTC, so
        // `10:00+02` is 08:00 UTC. It was "operator does not exist: date +
        // time with time zone". PostgreSQL has no `date - timetz`, and
        // neither has this: only `+` comes here.
        (Some(_), None) | (None, Some(_))
            if matches!(op, ArithOp::Add)
                && matches!(if date_days(a).is_some() { b.db_type() } else { a.db_type() }, Some(DbType::TIMETZ)) =>
        {
            let (date, timetz) = if date_days(a).is_some() { (a, b) } else { (b, a) };
            let (of_day, west) = match timetz {
                Value::Data { bytes, .. } => (
                    bytes.get(..8).and_then(|b| b.try_into().ok()).map(i64::from_be_bytes),
                    bytes.get(8..12).and_then(|b| b.try_into().ok()).map(i32::from_be_bytes),
                ),
                Value::Null => (None, None),
            };
            let (of_day, west) = (of_day.ok_or_else(refuse)?, west.ok_or_else(refuse)?);
            match as_timestamp(date) {
                Value::Data { bytes, db_type: DbType::DATETIME } => {
                    let midnight = i64::from_le_bytes(bytes.as_slice().try_into().map_err(|_| refuse())?);
                    let instant = midnight
                        .checked_add(of_day)
                        .and_then(|t| t.checked_add(i64::from(west) * 1_000_000))
                        .ok_or("timestamp out of range")?;
                    Ok(Value::Data { bytes: instant.to_le_bytes().to_vec(), db_type: DbType::DATETIME })
                }
                _ => Err(refuse()),
            }
        }
        // `date + time` and `time + date`: that time of day on that date, a
        // `timestamp` (PostgreSQL's `datetime_pl`). It was "operator does
        // not exist: date + time".
        // `date - time` is the timestamp that much before the date's midnight.
        (Some(_), None) | (None, Some(_))
            if (matches!(op, ArithOp::Add) || (matches!(op, ArithOp::Sub) && date_days(a).is_some()))
                && matches!(if date_days(a).is_some() { b.db_type() } else { a.db_type() }, Some(DbType::TIME)) =>
        {
            let (date, time) = if date_days(a).is_some() { (a, b) } else { (b, a) };
            let of_day = match time {
                Value::Data { bytes, .. } => bytes.get(..8).and_then(|b| b.try_into().ok()).map(i64::from_be_bytes),
                Value::Null => None,
            }
            .ok_or_else(refuse)?;
            match as_timestamp(date) {
                Value::Data { bytes, db_type: DbType::DATETIME } => {
                    let midnight = i64::from_le_bytes(bytes.as_slice().try_into().map_err(|_| refuse())?);
                    let of_day = if matches!(op, ArithOp::Sub) { -of_day } else { of_day };
                    Ok(Value::Data {
                        bytes: midnight.checked_add(of_day).ok_or("timestamp out of range")?.to_le_bytes().to_vec(),
                        db_type: DbType::DATETIME,
                    })
                }
                _ => Err(refuse()),
            }
        }
        _ => Err(refuse()),
    }
}

/// Unary minus, as `0 - x` with the zero typed like `x`, so the result keeps
/// `x`'s type and its overflow check: `-(-2147483648)` is `integer out of
/// range`, as it is in PostgreSQL, rather than a wider integer.
fn negate(inner: Expr) -> Result<Expr, String> {
    if matches!(inner, Expr::Null) {
        return Ok(Expr::Null);
    }
    let zero = match static_type(&inner) {
        DbType::I8 | DbType::U8 | DbType::I16 | DbType::U16 => (0i16.to_le_bytes().to_vec(), DbType::I16),
        DbType::I32 | DbType::U32 => (0i32.to_le_bytes().to_vec(), DbType::I32),
        DbType::I64 | DbType::U64 => (0i64.to_le_bytes().to_vec(), DbType::I64),
        DbType::DECIMAL => (0i128.to_le_bytes().to_vec(), DbType::DECIMAL),
        // A `real` stays one: `-0.1::real` is -0.1, not a double.
        DbType::F32 => (0f32.to_le_bytes().to_vec(), DbType::F32),
        DbType::F64 => (0f64.to_le_bytes().to_vec(), DbType::F64),
        DbType::INTERVAL => (
            crate::core::pg_types::encode_interval(crate::core::pg_types::Interval {
                months: 0,
                days: 0,
                micros: 0,
            }),
            DbType::INTERVAL,
        ),
        other => return Err(format!("operator does not exist: - {}", crate::core::value_codec::pg_input_type_name(&other))),
    };
    Ok(Expr::Arith(
        Box::new(Expr::Literal {
            bytes: zero.0,
            db_type: zero.1,
        }),
        ArithOp::Sub,
        Box::new(inner),
    ))
}

/// The type an integer result takes: the wider of the two operands.
///
/// An unsigned type ranks with the signed type one wider, the narrowest that
/// holds all its values, as `pg_input_type_name` names it: a `UINT` holding
/// 3000000000 plus `1` was computed as `integer` and refused as out of range.
fn wider_integer(a: &Value, b: &Value) -> DbType {
    let rank = |value: &Value| match value {
        Value::Data { db_type, .. } => match db_type {
            DbType::I8 | DbType::U8 => 1,
            DbType::I16 => 2,
            DbType::I32 | DbType::U16 => 3,
            _ => 4,
        },
        Value::Null => 0,
    };
    match rank(a).max(rank(b)) {
        0 | 1 | 2 => DbType::I16,
        3 => DbType::I32,
        _ => DbType::I64,
    }
}

/// Encodes an integer in the width its type declares, or `None` if it does not
/// fit — which PostgreSQL reports as an error rather than wrapping.
fn narrow_integer(value: i64, db_type: &DbType) -> Option<Vec<u8>> {
    Some(match db_type {
        DbType::I16 => i16::try_from(value).ok()?.to_le_bytes().to_vec(),
        DbType::I32 => i32::try_from(value).ok()?.to_le_bytes().to_vec(),
        _ => value.to_le_bytes().to_vec(),
    })
}

pub(crate) fn as_f64(value: &Value) -> Option<f64> {
    let Value::Data { bytes, db_type } = value else {
        return None;
    };
    match db_type {
        DbType::F32 => Some(f32::from_le_bytes(bytes.as_slice().try_into().ok()?) as f64),
        DbType::F64 => Some(f64::from_le_bytes(bytes.as_slice().try_into().ok()?)),
        // Through its text, which `str::parse` reads to the nearest float: a
        // division by the scale would round twice.
        // A cell at its own scale (a wide constant), through `m e-s`.
        DbType::DECIMAL if bytes.len() == 17 => {
            let (m, own) = crate::core::value_codec::split_decimal_cell(bytes)?;
            format!("{m}e-{}", own?).parse().ok()
        }
        DbType::DECIMAL if crate::core::rql::wide_numeric::is_wide_cell(bytes) => Some(crate::core::rql::wide_numeric::WideNum::from_wide_cell(bytes)?.to_f64()),
        DbType::DECIMAL => crate::core::value_codec::format_decimal(i128::from_le_bytes(
            bytes.as_slice().try_into().ok()?,
        ))
        .parse()
        .ok(),
        _ => as_i64(value).map(|v| v as f64),
    }
}

/// True when `text` is one string literal: it opens with a quote, and the
/// quote that closes it, a doubled quote being an escaped one, is the last
/// character. Cheap for a literal of megabytes.
pub(crate) fn is_one_literal(text: &str) -> bool {
    let bytes = text.as_bytes();
    if bytes.first() != Some(&b'\'') {
        return false;
    }
    let mut i = 1usize;
    while let Some(found) = bytes.get(i..).and_then(|rest| memchr::memchr(b'\'', rest)) {
        i += found;
        if bytes.get(i + 1) != Some(&b'\'') {
            return i == bytes.len() - 1;
        }
        i += 2;
    }
    false
}

/// True when the whole text is a single numeric literal, sign and exponent
/// included — so the `-` in `-5` and `1e-5` is never read as subtraction.
/// A written number and nothing else: digits, a point, an exponent and a
/// leading sign — not `inf` or `NaN`, which `f64` would also read.
pub(crate) fn is_plain_number(text: &str) -> bool {
    is_number_literal(text)
        && text.bytes().any(|b| b.is_ascii_digit())
        && text.bytes().all(|b| b.is_ascii_digit() || b".+-eE".contains(&b))
}

fn is_number_literal(text: &str) -> bool {
    text.parse::<i64>().is_ok() || text.parse::<f64>().is_ok()
}

/// True when the text is one whole `CASE … END` block.
///
/// The block's own `END` has to be the last word. Starting with `CASE` and
/// ending with `END` is not enough: `CASE … END + CASE … END` does both.
fn is_case_block(text: &str) -> bool {
    case_block_end(text) == Some(text.len())
}

/// Whether the sign at `at` is an exponent's, as in `1e-10` or `2.5E+3`:
/// directly after an `e` that ends a number. It used to split the literal,
/// so `1e20 * 1e-10` read "'1e' is neither a column nor a value".
fn in_exponent(bytes: &[u8], at: usize) -> bool {
    if at < 2 || !matches!(bytes[at - 1], b'e' | b'E') {
        return false;
    }
    // The run before the `e`: digits with at most one point, starting a word.
    let mut j = at - 1;
    let mut digits = false;
    while j > 0 && (bytes[j - 1].is_ascii_digit() || bytes[j - 1] == b'.') {
        digits |= bytes[j - 1].is_ascii_digit();
        j -= 1;
    }
    digits && (j == 0 || !(bytes[j - 1].is_ascii_alphanumeric() || bytes[j - 1] == b'_'))
}

/// Finds the operator a binary arithmetic expression splits at, if any.
///
/// Scans right to left so the split lands on the *last* operator of a run,
/// which is what makes `a - b - c` group as `(a - b) - c` rather than
/// `a - (b - c)`. `+`/`-` are tried first because they bind loosest; only if
/// there are none does it look for `*`, `/` or `%`.
fn top_level_arith(text: &str) -> Option<(usize, ArithOp)> {
    // Quotes, parentheses and `CASE` arms are all nesting here: a `+` inside
    // `CASE … THEN n + 1 END` is the arm's, not the expression's.
    let nesting = Nesting::of(text);
    for pass in 0..2 {
        let bytes = text.as_bytes();
        // Right-to-left would have to re-derive quote and paren state, so the
        // scan runs forward and keeps the last candidate it saw.
        let mut found: Option<(usize, ArithOp)> = None;
        for (i, ch) in text.char_indices() {
            let top = nesting.top_level(i);
            match ch {
                // `->` and `->>` reach into a document. Their `-` follows a
                // column name, so every test below would take it for a
                // subtraction and split the expression through the middle of
                // the operator.
                '-' if top && bytes.get(i + 1) == Some(&b'>') => continue,
                '+' | '-' | '*' | '/' | '%' if top => {
                    let op = match ch {
                        '+' => ArithOp::Add,
                        '-' => ArithOp::Sub,
                        '*' => ArithOp::Mul,
                        '/' => ArithOp::Div,
                        _ => ArithOp::Rem,
                    };
                    let wanted_additive = matches!(op, ArithOp::Add | ArithOp::Sub);
                    if (pass == 0) != wanted_additive {
                        continue;
                    }
                    // `*` in `COUNT(*)` sits inside parens, so nesting covers it.
                    // A sign is only an operator when something can precede it:
                    // in `1 * -2` the `-` follows an operator and is part of the
                    // literal, not a subtraction.
                    let prev = bytes[..i]
                        .iter()
                        .rposition(|b| !b.is_ascii_whitespace())
                        .map(|j| bytes[j]);
                    let binds = matches!(prev, Some(b)
                        if b.is_ascii_alphanumeric()
                            || b == b'_'
                            || b == b')'
                            || b == b']'
                            || b == b'"'
                            || b == b'\''
                            || b == b'.');
                    if binds && !(wanted_additive && in_exponent(bytes, i)) {
                        found = Some((i, op));
                    }
                }
                _ => {}
            }
        }
        if found.is_some() {
            return found;
        }
    }
    None
}

/// The last top-level `^` (exponentiation) in `text`, which is where a left
/// to right grouping splits: `a ^ b ^ c` is `(a ^ b) ^ c`. Not `^@`
/// (`starts_with`), and only after something that can end an operand.
/// The last top-level `AT TIME ZONE` in `text`: where its `AT` starts and
/// where the zone after `ZONE` begins. Words, outside quotes, parentheses
/// and `CASE` blocks.
fn top_level_at_time_zone(text: &str) -> Option<(usize, usize)> {
    find_at_time_zone(text, false)
}

/// Whether `text` holds `AT TIME ZONE` anywhere outside quotes: a select
/// item or a `WHERE` term the evaluator has to read (`needs_evaluation`,
/// `predicate_rewrite::needs_evaluator`).
pub(crate) fn mentions_at_time_zone(text: &str) -> bool {
    find_at_time_zone(text, true).is_some()
}

fn find_at_time_zone(text: &str, any_depth: bool) -> Option<(usize, usize)> {
    let bytes = text.as_bytes();
    if !text.as_bytes().windows(4).any(|w| w.eq_ignore_ascii_case(b"ZONE")) {
        return None;
    }
    let nesting = Nesting::of(text);
    let word_at = |i: usize, word: &[u8]| -> bool {
        bytes.len() >= i + word.len()
            && bytes[i..i + word.len()].eq_ignore_ascii_case(word)
            && (i == 0 || !(bytes[i - 1].is_ascii_alphanumeric() || bytes[i - 1] == b'_'))
            && bytes.get(i + word.len()).is_none_or(|b| !(b.is_ascii_alphanumeric() || *b == b'_'))
    };
    let skip_space = |mut i: usize| {
        let start = i;
        while i < bytes.len() && bytes[i].is_ascii_whitespace() {
            i += 1;
        }
        (i > start).then_some(i)
    };
    let mut found = None;
    for i in 0..bytes.len() {
        let reachable = if any_depth { nesting.unquoted(i) } else { nesting.top_level(i) };
        if !reachable || !word_at(i, b"AT") {
            continue;
        }
        let Some(t) = skip_space(i + 2).filter(|&t| word_at(t, b"TIME")) else { continue };
        let Some(z) = skip_space(t + 4).filter(|&z| word_at(z, b"ZONE")) else { continue };
        found = Some((i, z + 4));
    }
    found
}

/// `value AT TIME ZONE zone`: [`PgFunc::TimezoneToUtc`] over a `timestamp`,
/// [`PgFunc::TimezoneToLocal`] over a `timestamptz`, a date (cast to
/// `timestamptz`, its midnight in the session's UTC) or a string literal
/// (read as `timestamptz`, as PostgreSQL resolves an unknown one).
///
/// [`PgFunc::TimezoneToUtc`]: crate::core::rql::pg_functions::PgFunc::TimezoneToUtc
/// [`PgFunc::TimezoneToLocal`]: crate::core::rql::pg_functions::PgFunc::TimezoneToLocal
fn at_time_zone(value: Expr, zone: Expr) -> Result<Expr, String> {
    use crate::core::rql::pg_functions::PgFunc;
    let (func, value) = match static_type(&value) {
        DbType::DATETIME if yields_timestamp(&value) => (PgFunc::TimezoneToUtc, value),
        DbType::DATETIME => (PgFunc::TimezoneToLocal, value),
        DbType::DATE => (PgFunc::TimezoneToLocal, cast_to(value, "timestamptz")?),
        DbType::STRING if matches!(value, Expr::Literal { .. }) => (PgFunc::TimezoneToLocal, cast_to(value, "timestamptz")?),
        DbType::NULL => return Ok(Expr::Null),
        // A NULL put in a column's place (a generated column's input) is
        // typed as the text it is written as.
        _ if matches!(value, Expr::Null) => return Ok(Expr::Null),
        other => return Err(format!("AT TIME ZONE needs a timestamp, timestamptz or date, not {other:?}")),
    };
    Ok(Expr::Call(TextFunc::Pg(func), vec![zone, value]))
}

fn top_level_power(text: &str) -> Option<usize> {
    let nesting = Nesting::of(text);
    let bytes = text.as_bytes();
    let mut found = None;
    for (i, &b) in bytes.iter().enumerate() {
        if b != b'^' || !nesting.top_level(i) || bytes.get(i + 1) == Some(&b'@') {
            continue;
        }
        let prev = bytes[..i].iter().rposition(|b| !b.is_ascii_whitespace()).map(|j| bytes[j]);
        if matches!(prev, Some(p) if p.is_ascii_alphanumeric() || matches!(p, b'_' | b')' | b']' | b'"' | b'\'' | b'.')) {
            found = Some(i);
        }
    }
    found
}

/// Whether `expr` is PostgreSQL's `json`, text kept as written: a `json`
/// column, a member of one by `->`/`#>`, or a cast to `json`. Its value
/// travels as the `STRING` it is stored as; this is what says otherwise, for
/// `pg_typeof` and a describe.
pub(crate) fn yields_json_text(expr: &Expr) -> bool {
    crate::core::stack_limit::must();
    match expr {
        Expr::Column(field) => field.json_text,
        Expr::JsonPath { column, as_text, .. } => column.json_text && !as_text,
        Expr::PathOf { base, as_text, .. } | Expr::DynamicPath { base, as_text, .. } => yields_json_text(base) && !as_text,
        Expr::Cast(_, DbType::JSONTEXT) => true,
        Expr::Call(TextFunc::Pg(func), _) => crate::core::rql::pg_functions::yields_json_text(*func),
        // `coalesce(json_agg(x), '[]')`: `json` where a branch is, and the
        // others are too, or an untyped string or NULL.
        Expr::Coalesce(args) => json_text_of_all(args.iter()),
        Expr::Case { whens, otherwise } => json_text_of_all(whens.iter().map(|(_, value)| value).chain(otherwise.as_deref())),
        _ => false,
    }
}

/// Whether `expr` is a `json`, or a row with one among its fields: no two of
/// either are told alike.
pub(crate) fn lacks_equality(expr: &Expr) -> bool {
    crate::core::stack_limit::must();
    if yields_json_text(expr) {
        return true;
    }
    match expr {
        Expr::Call(TextFunc::Pg(crate::core::rql::pg_functions::PgFunc::More(index)), args) => {
            crate::core::rql::pg_functions::more::record_value_fields(*index)
                .is_some_and(|skipped| args.iter().skip(skipped + 1).step_by(2).any(lacks_equality))
        }
        _ => false,
    }
}

/// Whether the common type of `branches` is `json`.
fn json_text_of_all<'a>(branches: impl Iterator<Item = &'a Expr>) -> bool {
    let mut any = false;
    for branch in branches {
        if yields_json_text(branch) {
            any = true;
        } else if !matches!(branch, Expr::Null | Expr::Literal { db_type: DbType::STRING, .. }) {
            return false;
        }
    }
    any
}

pub(super) fn column_value(field: &SchemaField, row: &Row, schema: &[SchemaField]) -> Value {
    // The schema is searched in place. This used to clone it into a SmallVec
    // first — every field and every field's name, once per column reference
    // per row — only to satisfy `flag_field`'s parameter type.
    if let Some(flag) = crate::core::rql::nullable::flag_field(&field.name, schema) {
        let is_null = row
            .columns
            .iter()
            .find(|c| u64::from(c.schema_id) == flag.write_order)
            .map(|c| crate::core::rql::nullable::flag_is_set(c.data.into_slice()))
            .unwrap_or(false);
        if is_null {
            return Value::Null;
        }
    }
    match row
        .columns
        .iter()
        .find(|c| u64::from(c.schema_id) == field.write_order)
    {
        // A cell carrying `NULL` as its type *is* a NULL.
        //
        // The companion lookup above finds one by name, which works while the
        // schema is a table's own, and on a combined join row now that its
        // companion is renamed `__null_s__last_queried_at` with the column's
        // `s__last_queried_at`. It was once `s____null_last_queried_at`, which
        // the lookup could not find, so a NULL reaching a post-join predicate
        // was read as a present value holding its type's zeroes, and
        // `COALESCE(a, b)` returned those zeroes rather than falling through
        // to `b`.
        //
        // The type marker is the other half of the same fact and does not
        // depend on names, so honouring it covers the case the lookup cannot
        // reach. Both stay: the companion is what a scan of a real table
        // carries, and the marker is what a rebuilt row carries.
        Some(column) if column.column_type == DbType::NULL => Value::Null,
        // A shredded JSON column's cell after hydration: the schema still
        // says the `UUID` it is stored as, the cell holds the rebuilt
        // document's text. Read under the schema's type, `doc::text` of
        // `{"a":1}` came back `7b226122-3a31-7d`, a UUID's dashes over the
        // document's hex. Handed on as native JSONB, the document casts,
        // compares and takes `->>` as a stored one does.
        Some(column) if column.column_type == DbType::JSON && field.db_type != DbType::JSON => {
            match std::str::from_utf8(column.data.into_slice())
                .ok()
                .and_then(|text| crate::core::jsonb::encode_text(text).ok())
            {
                Some(bytes) => Value::Data { bytes, db_type: DbType::JSONB },
                None => Value::Data {
                    bytes: column.data.into_slice().to_vec(),
                    db_type: field.db_type.clone(),
                },
            }
        }
        // A legacy `CHAR` cell is text in four bytes
        // (`value_codec::legacy_char_text`), and an expression reads it as the
        // text: `c || '|'` of `'é'` is `'é|'`, not its four bytes.
        Some(column) if field.db_type == DbType::CHAR => Value::Data {
            bytes: crate::core::value_codec::legacy_char_text(column.data.into_slice()).as_bytes().to_vec(),
            db_type: DbType::STRING,
        },
        Some(column) => Value::Data {
            bytes: column.data.into_slice().to_vec(),
            db_type: field.db_type.clone(),
        },
        None => Value::Null,
    }
}

pub(crate) fn is_integer_type(t: &DbType) -> bool {
    matches!(
        t,
        DbType::I8 | DbType::I16 | DbType::I32 | DbType::I64 | DbType::U8 | DbType::U16 | DbType::U32 | DbType::U64
    )
}

/// A date/time field's canonical name, from any spelling PostgreSQL takes
/// for it (upper case): `YEARS`, `MILLISECOND`, … An unknown one is
/// PostgreSQL's 22023.
fn date_field(upper: &str) -> Result<&'static str, String> {
    Ok(match upper.trim() {
        "YEAR" | "YEARS" | "Y" | "YR" | "YRS" => "YEAR",
        "MONTH" | "MONTHS" | "MON" | "MONS" => "MONTH",
        "DAY" | "DAYS" | "D" => "DAY",
        "HOUR" | "HOURS" | "H" | "HR" | "HRS" => "HOUR",
        "MINUTE" | "MINUTES" | "M" | "MIN" | "MINS" => "MINUTE",
        "SECOND" | "SECONDS" | "S" | "SEC" | "SECS" => "SECOND",
        "MILLISECOND" | "MILLISECONDS" | "MS" | "MSEC" | "MSECS" | "MSECOND" | "MSECONDS" => "MILLISECONDS",
        "MICROSECOND" | "MICROSECONDS" | "US" | "USEC" | "USECS" | "USECOND" | "USECONDS" => "MICROSECONDS",
        "DOW" => "DOW",
        "ISODOW" => "ISODOW",
        "DOY" => "DOY",
        "QUARTER" => "QUARTER",
        "WEEK" => "WEEK",
        "ISOYEAR" => "ISOYEAR",
        "DECADE" | "DECADES" => "DECADE",
        "CENTURY" | "CENTURIES" => "CENTURY",
        "MILLENNIUM" | "MILLENNIA" | "MILLENNIUMS" => "MILLENNIUM",
        "EPOCH" => "EPOCH",
        "TIMEZONE" => "TIMEZONE",
        "TIMEZONE_H" | "TIMEZONE_HOUR" => "TIMEZONE_HOUR",
        "TIMEZONE_M" | "TIMEZONE_MINUTE" => "TIMEZONE_MINUTE",
        other => {
            return Err(format!("unit \"{}\" not recognized for type timestamp with time zone", other.to_lowercase()))
        }
    })
}

/// Whether `field` exists for a value of `ty`: an interval has no weekday or
/// week, and `EXTRACT` refuses a time-of-day field of a date (PostgreSQL 14+;
/// `date_part` reads the date as its midnight).
fn date_field_applies(field: &str, ty: &DbType, extract: bool) -> Result<(), String> {
    let time_of_day = matches!(field, "HOUR" | "MINUTE" | "SECOND" | "MILLISECONDS" | "MICROSECONDS");
    match ty {
        DbType::INTERVAL if matches!(field, "DOW" | "ISODOW" | "DOY" | "WEEK" | "ISOYEAR") => {
            Err(format!("unit \"{}\" not supported for type interval", field.to_lowercase()))
        }
        DbType::DATE if extract && time_of_day => {
            Err(format!("unit \"{}\" not supported for type date", field.to_lowercase()))
        }
        DbType::INTERVAL if zone_field(field) => {
            Err(format!("unit \"{}\" not supported for type interval", field.to_lowercase()))
        }
        DbType::DATE if extract && zone_field(field) => {
            Err(format!("unit \"{}\" not supported for type date", field.to_lowercase()))
        }
        DbType::TIMESTAMP | DbType::DATE if zone_field(field) => {
            Err(format!("unit \"{}\" not supported for type timestamp without time zone", field.to_lowercase()))
        }
        DbType::DATE | DbType::DATETIME | DbType::TIMESTAMP | DbType::INTERVAL | DbType::NULL => Ok(()),
        // A time of day has its own fields, and a `timetz` its offset.
        DbType::TIME | DbType::TIMETZ if time_of_day || field == "EPOCH" || (*ty == DbType::TIMETZ && zone_field(field)) => Ok(()),
        DbType::TIME | DbType::TIMETZ => Err(format!(
            "unit \"{}\" not supported for type time {} time zone",
            field.to_lowercase(),
            if *ty == DbType::TIME { "without" } else { "with" }
        )),
        other => Err(format!(
            "function {}({}) does not exist",
            if extract { "extract" } else { "date_part" },
            match other {
                DbType::STRING => "text".to_string(),
                t => t.to_string().to_lowercase(),
            }
        )),
    }
}

/// `date_trunc` of an interval, or of a time of day as the interval it is:
/// every part below `unit` dropped, towards zero. Its bytes were read as a
/// timestamp's: NULL for an interval, a far-off date for a time.
fn truncate_interval(unit: &str, db_type: &DbType, bytes: &[u8]) -> Result<Value, String> {
    use crate::core::pg_types::{Interval, decode_interval, encode_interval};
    let span = match db_type {
        DbType::TIME => bytes.try_into().ok().map(|b| Interval { months: 0, days: 0, micros: i64::from_be_bytes(b) }),
        _ => decode_interval(bytes),
    }
    .ok_or("an interval could not be read")?;
    let field = date_field(&unit.to_ascii_uppercase())
        .map_err(|_| format!("unit \"{unit}\" not recognized for type interval"))?;
    let months = |n: i32| Interval { months: span.months / n * n, days: 0, micros: 0 };
    let micros = |n: i64| Interval { micros: span.micros / n * n, ..span };
    let kept = match field {
        "MILLENNIUM" => months(12_000),
        "CENTURY" => months(1_200),
        "DECADE" => months(120),
        "YEAR" => months(12),
        "QUARTER" => months(3),
        "MONTH" => months(1),
        "DAY" => Interval { micros: 0, ..span },
        "HOUR" => micros(3_600_000_000),
        "MINUTE" => micros(60_000_000),
        "SECOND" => micros(1_000_000),
        "MILLISECONDS" => micros(1_000),
        "MICROSECONDS" => span,
        _ => return Err(format!("unit \"{unit}\" not supported for type interval")),
    };
    let kept = if *db_type == DbType::INTERVAL && span.infinity().is_some() { span } else { kept };
    Ok(Value::Data { bytes: encode_interval(kept), db_type: DbType::INTERVAL })
}

/// Whether `field` is part of an instant's offset from UTC, which only a
/// `timestamptz` has.
fn zone_field(field: &str) -> bool {
    matches!(field, "TIMEZONE" | "TIMEZONE_HOUR" | "TIMEZONE_MINUTE")
}

/// The type whose fields `expr` has: a `timestamp` told from a `timestamptz`,
/// which are one storage type.
fn dated_type(expr: &Expr) -> DbType {
    match static_type(expr) {
        DbType::DATETIME if yields_timestamp(expr) => DbType::TIMESTAMP,
        other => other,
    }
}

/// The canonical field an `ExtractField`/`DatePart` call holds.
fn field_literal(arg: &Expr) -> Option<&'static str> {
    match arg {
        Expr::Literal { bytes, db_type: DbType::STRING } => date_field(&String::from_utf8_lossy(bytes)).ok(),
        _ => None,
    }
}

/// The display scale of `EXTRACT(field …)`'s `numeric`, as PostgreSQL 14+
/// gives it.
fn field_scale(field: &str) -> u32 {
    match field {
        "SECOND" | "EPOCH" => 6,
        "MILLISECONDS" => 3,
        _ => 0,
    }
}

/// Which infinity an interval's bytes are, if one.
fn endless_interval(bytes: &[u8]) -> Option<bool> {
    crate::core::pg_types::decode_interval(bytes)?.infinity()
}

/// `field` of an infinite date, timestamp or interval, as PostgreSQL answers
/// it: an infinity for what grows without end with the value, NULL for what
/// comes round again. `None` for a finite value.
fn endless_field(field: &str, value: &Value) -> Option<Option<f64>> {
    let Value::Data { bytes, db_type } = value else {
        return None;
    };
    let (last, grows) = match db_type {
        DbType::INTERVAL => (
            endless_interval(bytes)?,
            matches!(field, "HOUR" | "DAY" | "YEAR" | "DECADE" | "CENTURY" | "MILLENNIUM" | "EPOCH"),
        ),
        _ => (
            crate::core::date_input::infinity_of(db_type, bytes)?,
            matches!(field, "YEAR" | "ISOYEAR" | "DECADE" | "CENTURY" | "MILLENNIUM" | "EPOCH"),
        ),
    };
    Some(grows.then_some(if last { f64::INFINITY } else { f64::NEG_INFINITY }))
}

/// `field` of a timestamp, date (its midnight) or interval, exactly, at
/// [`field_scale`]'s places; `None` for NULL. Timestamps are read in UTC,
/// this engine's only time zone.
pub(crate) fn date_field_value(field: &str, value: &Value) -> Result<Option<crate::core::rql::pg_numeric::PgNum>, String> {
    use crate::core::rql::pg_numeric::PgNum;
    let Value::Data { bytes, db_type } = value else {
        return Ok(None);
    };
    // Of an infinity PostgreSQL gives `Infinity` for what grows with time; a
    // NUMERIC has no `Infinity` here (`date_part`'s float has).
    match endless_field(field, value) {
        None => {}
        Some(None) => return Ok(None),
        Some(Some(_)) => {
            let of = if *db_type == DbType::INTERVAL { "interval" } else { "date or timestamp" };
            return Err(format!("the {} of an infinite {of} is not supported", field.to_lowercase()));
        }
    }
    let at = |m: i128| PgNum::new(m, field_scale(field)).ok_or_else(|| "a date field could not be read".to_string());
    if *db_type == DbType::INTERVAL {
        let span = crate::core::pg_types::decode_interval(bytes).ok_or("an interval could not be read")?;
        let us = span.micros as i128;
        let minute_us = 60_000_000i128;
        return Ok(Some(match field {
            "YEAR" => PgNum::int(span.months as i128 / 12),
            "MONTH" => PgNum::int(span.months as i128 % 12),
            "DAY" => PgNum::int(span.days as i128),
            "HOUR" => PgNum::int(us / 3_600_000_000),
            "MINUTE" => PgNum::int(us / minute_us % 60),
            "SECOND" | "MILLISECONDS" => at(us % minute_us)?,
            "MICROSECONDS" => PgNum::int(us % minute_us),
            "QUARTER" => PgNum::int((span.months as i128 % 12) / 3 + 1),
            "DECADE" => PgNum::int(span.months as i128 / 120),
            "CENTURY" => PgNum::int(span.months as i128 / 1200),
            "MILLENNIUM" => PgNum::int(span.months as i128 / 12000),
            // A year is 365.25 days (31 557 600 s) and the months left over
            // thirty each, as PostgreSQL's `interval_part` counts them: at
            // twelve thirty-day months, `'2 years 3 mons'` was ten and a half
            // days short.
            "EPOCH" => at(us
                + (span.months / 12) as i128 * 31_557_600_000_000
                + ((span.months % 12) as i128 * 30 + span.days as i128) * 86_400_000_000)?,
            other => return Err(format!("unit \"{}\" not supported for type interval", other.to_lowercase())),
        }));
    }
    if matches!(db_type, DbType::TIME | DbType::TIMETZ) {
        // Microseconds since midnight, big-endian, and for a `timetz` the
        // seconds west of UTC after them.
        let unreadable = || "a time could not be read".to_string();
        let us = bytes.get(..8).and_then(|b| b.try_into().ok()).map(i64::from_be_bytes).ok_or_else(unreadable)? as i128;
        let west = match db_type {
            DbType::TIMETZ => bytes.get(8..12).and_then(|b| b.try_into().ok()).map(i32::from_be_bytes).ok_or_else(unreadable)? as i128,
            _ => 0,
        };
        let minute_us = 60_000_000i128;
        return Ok(Some(match field {
            "HOUR" => PgNum::int(us / 3_600_000_000),
            "MINUTE" => PgNum::int(us / minute_us % 60),
            "SECOND" | "MILLISECONDS" => at(us % minute_us)?,
            "MICROSECONDS" => PgNum::int(us % minute_us),
            "EPOCH" => at(us + west * 1_000_000)?,
            "TIMEZONE" => PgNum::int(-west),
            "TIMEZONE_HOUR" => PgNum::int(-west / 3600),
            "TIMEZONE_MINUTE" => PgNum::int(-west / 60 % 60),
            other => return Err(format!("unit \"{}\" not supported for type time", other.to_lowercase())),
        }));
    }
    let us = match db_type {
        DbType::DATE | DbType::DATETIME => instant_of(db_type, bytes),
        _ if bytes.len() == 8 => Some(i64::from_le_bytes(bytes.as_slice().try_into().expect("eight bytes"))),
        _ => None,
    }
    .ok_or("a timestamp could not be read")?;
    let days = us.div_euclid(DAY_US);
    let tod = us.rem_euclid(DAY_US) as i128;
    let (y, m, d) = crate::core::value_codec::civil_from_days(days);
    let dow = (days + 4).rem_euclid(7) as i128;
    let isodow = if dow == 0 { 7 } else { dow };
    // The ISO week is the one holding this week's Thursday.
    let thursday = days - (isodow as i64 - 1) + 3;
    let (iso_year, _, _) = crate::core::value_codec::civil_from_days(thursday);
    let minute_us = 60_000_000i128;
    let era = |y: i64| if y <= 0 { y as i128 - 1 } else { y as i128 };
    Ok(Some(match field {
        // There is no year 0: the one before 1 AD is 1 BC, -1.
        "YEAR" => PgNum::int(era(y)),
        "MONTH" => PgNum::int(m as i128),
        "DAY" => PgNum::int(d as i128),
        "HOUR" => PgNum::int(tod / 3_600_000_000),
        "MINUTE" => PgNum::int(tod / minute_us % 60),
        "SECOND" | "MILLISECONDS" => at(tod % minute_us)?,
        "MICROSECONDS" => PgNum::int(tod % minute_us),
        "DOW" => PgNum::int(dow),
        "ISODOW" => PgNum::int(isodow),
        "DOY" => PgNum::int((days - crate::core::value_codec::days_from_civil(y, 1, 1) + 1) as i128),
        "QUARTER" => PgNum::int((m as i128 - 1) / 3 + 1),
        "WEEK" => PgNum::int(((thursday - crate::core::value_codec::days_from_civil(iso_year, 1, 1)) / 7 + 1) as i128),
        "ISOYEAR" => PgNum::int(era(iso_year)),
        "DECADE" => PgNum::int((y as i128).div_euclid(10)),
        "CENTURY" if y <= 0 => PgNum::int(-((99 - era(y)) / 100)),
        "CENTURY" => PgNum::int((y as i128 + 99) / 100),
        "MILLENNIUM" if y <= 0 => PgNum::int(-((999 - era(y)) / 1000)),
        "MILLENNIUM" => PgNum::int((y as i128 + 999) / 1000),
        "EPOCH" if *db_type == DbType::DATE => PgNum::int((us / 1_000_000) as i128),
        "EPOCH" => at(us as i128)?,
        // Under UTC; another zone's is `zoned::call`'s.
        "TIMEZONE" | "TIMEZONE_HOUR" | "TIMEZONE_MINUTE" => PgNum::int(0),
        other => return Err(format!("unit \"{}\" not supported", other.to_lowercase())),
    }))
}

/// `round`'s constant places, as its parse left them; `None` for NULL.
fn round_places(places: &Expr) -> Option<i32> {
    match places {
        Expr::Literal { bytes, db_type: DbType::I32 } => Some(i32::from_le_bytes(bytes.as_slice().try_into().ok()?)),
        _ => None,
    }
}

/// The refusal of a numeric of more than 38 digits or places where only the
/// fast form is read yet.
pub(crate) const WIDE_NOT_HERE: &str =
    "a numeric value of more than 38 digits or 38 decimal places is not supported here yet";

/// A NUMERIC cell as an exact value: sixteen bytes at the engine's nine
/// places, or seventeen carrying their own.
pub(crate) fn decimal_value_as_pgnum(bytes: &[u8]) -> Result<crate::core::rql::pg_numeric::PgNum, String> {
    use crate::core::rql::pg_numeric::PgNum;
    if crate::core::rql::wide_numeric::is_wide_cell(bytes) {
        return Err(WIDE_NOT_HERE.to_string());
    }
    let unreadable = || "a numeric could not be read".to_string();
    match crate::core::value_codec::split_decimal_cell(bytes).ok_or_else(unreadable)? {
        (m, Some(own)) => PgNum::new(m, own).ok_or_else(unreadable),
        (m, None) => PgNum::new(m, crate::core::value_codec::DECIMAL_SCALE).ok_or_else(unreadable),
    }
}

/// A NUMERIC cell of any form as an exact value: sixteen bytes at the
/// engine's nine places, seventeen carrying their own, or wide.
pub(crate) fn decimal_value_as_any(bytes: &[u8]) -> Result<crate::core::rql::wide_numeric::AnyNum, String> {
    crate::core::rql::wide_numeric::read_cell(bytes, Some(crate::core::value_codec::DECIMAL_SCALE))
        .ok_or_else(|| "a numeric could not be read".to_string())
}

/// The NUMERIC of a float or a text whose cast was `refused` for the engine's
/// nine places, in a cell carrying its own scale; `None` for what is no
/// number, or has more than 38 digits.
#[cold]
fn own_places(value: &Value, refused: &str) -> Option<Value> {
    if refused.starts_with("invalid input syntax") {
        return None;
    }
    use crate::core::rql::{pg_numeric as pgn, wide_numeric::{self, AnyNum}};
    let Value::Data { bytes, db_type } = value else { return None };
    let number = match db_type {
        DbType::F64 => AnyNum::N(pgn::from_f64(f64::from_le_bytes(bytes.as_slice().try_into().ok()?))?),
        DbType::F32 => AnyNum::N(pgn::from_f32(f32::from_le_bytes(bytes.as_slice().try_into().ok()?))?),
        _ => AnyNum::from(wide_numeric::parse_text(std::str::from_utf8(bytes).ok()?)?),
    };
    matches!(number, AnyNum::N(_)).then(|| Value::Data { bytes: number.to_cell(), db_type: DbType::DECIMAL })
}

/// An exact value as a NUMERIC cell: at the engine's nine places when it is
/// exact there, otherwise in a cell carrying its own scale.
pub(crate) fn pgnum_as_decimal_value(v: crate::core::rql::pg_numeric::PgNum) -> Value {
    use crate::core::value_codec::DECIMAL_SCALE;
    let bytes = match (v.s <= DECIMAL_SCALE).then(|| v.units_at(DECIMAL_SCALE)).flatten() {
        Some(units) => units.to_le_bytes().to_vec(),
        None => v.to_cell(),
    };
    Value::Data { bytes, db_type: DbType::DECIMAL }
}

pub(crate) fn as_i64(value: &Value) -> Option<i64> {
    let Value::Data { bytes, db_type } = value else {
        return None;
    };
    as_i64_bytes(db_type, bytes)
}

/// [`as_i64`] of a value's type and bytes.
#[inline]
pub(crate) fn as_i64_bytes(db_type: &DbType, bytes: &[u8]) -> Option<i64> {
    Some(match db_type {
        DbType::I8 => i8::from_le_bytes(bytes.try_into().ok()?) as i64,
        DbType::I16 => i16::from_le_bytes(bytes.try_into().ok()?) as i64,
        DbType::I32 => i32::from_le_bytes(bytes.try_into().ok()?) as i64,
        DbType::I64 => i64::from_le_bytes(bytes.try_into().ok()?),
        DbType::U8 => u8::from_le_bytes(bytes.try_into().ok()?) as i64,
        DbType::U16 => u16::from_le_bytes(bytes.try_into().ok()?) as i64,
        DbType::U32 => u32::from_le_bytes(bytes.try_into().ok()?) as i64,
        DbType::U64 => u64::from_le_bytes(bytes.try_into().ok()?) as i64,
        // Microseconds since the epoch, which is what makes timestamp and
        // interval arithmetic the same arithmetic.
        DbType::DATETIME => i64::from_le_bytes(bytes.try_into().ok()?),
        _ => return None,
    })
}

/// A number as the double PostgreSQL converts it to when it meets a float:
/// a `real` widened exactly, an integer or a NUMERIC rounded to the nearest
/// double (`numeric_float8` goes through the text, `strtod`).
pub(crate) fn nearest_double(t: &DbType, bytes: &[u8]) -> Option<f64> {
    Some(match t {
        DbType::F64 => f64::from_le_bytes(bytes.try_into().ok()?),
        DbType::F32 => f64::from(f32::from_le_bytes(bytes.try_into().ok()?)),
        DbType::I8 => i8::from_le_bytes(bytes.try_into().ok()?) as f64,
        DbType::I16 => i16::from_le_bytes(bytes.try_into().ok()?) as f64,
        DbType::I32 => i32::from_le_bytes(bytes.try_into().ok()?) as f64,
        DbType::I64 => i64::from_le_bytes(bytes.try_into().ok()?) as f64,
        DbType::I128 => i128::from_le_bytes(bytes.try_into().ok()?) as f64,
        DbType::U8 => u8::from_le_bytes(bytes.try_into().ok()?) as f64,
        DbType::U16 => u16::from_le_bytes(bytes.try_into().ok()?) as f64,
        DbType::U32 => u32::from_le_bytes(bytes.try_into().ok()?) as f64,
        DbType::U64 => u64::from_le_bytes(bytes.try_into().ok()?) as f64,
        DbType::U128 => u128::from_le_bytes(bytes.try_into().ok()?) as f64,
        DbType::DECIMAL if crate::core::rql::wide_numeric::is_wide_cell(bytes) => crate::core::rql::wide_numeric::WideNum::from_wide_cell(bytes)?.to_f64(),
        DbType::DECIMAL => {
            let (m, own) = crate::core::value_codec::split_decimal_cell(bytes)?;
            let scale = own.unwrap_or(crate::core::value_codec::DECIMAL_SCALE);
            crate::core::value_codec::format_decimal_scaled(m, scale).parse::<f64>().ok()?
        }
        _ => return None,
    })
}

/// Orders two values for a SQL operator (`=`, `<`, CASE, NULLIF, GREATEST,
/// LEAST, IN): [`compare_total`], except that a number meeting a float of
/// another type is compared as PostgreSQL resolves it, both sides in double
/// precision (`numeric = float8`, `int8 = float8`, `int4 = real` are all
/// `float8` comparisons). That is the hash join's equality too
/// (`join::KeyNumber::Float`), so a joined pair never projects `n = f8` false.
/// Not transitive alongside exact comparisons (bigint 2^53 equals the double
/// 2^53, which equals bigint 2^53+1), as PostgreSQL's operators are not: a
/// sort orders by [`compare_total`].
pub(crate) fn compare(a: &Value, b: &Value) -> Option<std::cmp::Ordering> {
    if let (Value::Data { bytes: ab, db_type: at }, Value::Data { bytes: bb, db_type: bt }) = (a, b) {
        let float = |t: &DbType| matches!(t, DbType::F32 | DbType::F64);
        if at != bt && (float(at) || float(bt)) && !ab.is_empty() && !bb.is_empty() {
            if let (Some(x), Some(y)) = (nearest_double(at, ab), nearest_double(bt, bb)) {
                return Some(crate::core::processor::concurrent_processor::pg_float_cmp(x, y));
            }
        }
        // A quoted literal takes the other side's type, on whichever side it
        // stands. Only the one on the right did: `'2026-02-01' = d` was
        // false in a select list or a CASE where `d = '2026-02-01'` was
        // true, and so it was between constants (`$1 = CURRENT_DATE`).
        if at != bt {
            let textual =
                |t: &DbType| matches!(t, DbType::STRING | DbType::CHAR | DbType::BPCHAR(_) | DbType::UNKNOWN | DbType::NULL);
            let read_as = |literal: &Value, target: &DbType| match coerce_to(literal.clone(), target) {
                value if value.db_type().is_some_and(|t| *t != DbType::STRING) => Some(value),
                _ => None,
            };
            if *at == DbType::STRING && !textual(bt) {
                if let Some(a) = read_as(a, bt) {
                    return compare_total(&a, b);
                }
            } else if *bt == DbType::STRING && !textual(at) {
                if let Some(b) = read_as(b, at) {
                    return compare_total(a, &b);
                }
            }
        }
    }
    compare_total(a, b)
}

/// Orders two values, for sorting: a total order over every numeric type,
/// mixed widths and floats included, compared at their exact values.
pub(crate) fn compare_total(a: &Value, b: &Value) -> Option<std::cmp::Ordering> {
    let (
        Value::Data {
            bytes: ab,
            db_type: at,
        },
        Value::Data { bytes: bb, .. },
    ) = (a, b)
    else {
        return None;
    };
    // A date against a date or a timestamp, as instants. A date's stored form
    // is PostgreSQL's big-endian day count, which byte order does not sort,
    // and against a timestamp it means midnight.
    if let Value::Data { db_type: bt, .. } = b {
        if *at == DbType::DATE || *bt == DbType::DATE {
            if let (Some(x), Some(y)) = (instant_of(at, ab), instant_of(bt, bb)) {
                return Some(x.cmp(&y));
            }
        }
    }
    // A NUMERIC past 38 digits against any number: exactly, or as a float
    // against a float (PostgreSQL casts the numeric to it).
    crate::core::cancel::worked(ab.len().min(bb.len()));
    if let Value::Data { db_type: bt, .. } = b
        && ((*at == DbType::DECIMAL && crate::core::rql::wide_numeric::is_wide_cell(ab))
            || (*bt == DbType::DECIMAL && crate::core::rql::wide_numeric::is_wide_cell(bb)))
    {
        use crate::core::rql::wide_numeric::{AnyNum, WideNum, read_cell};
        let exact = |t: &DbType, bytes: &[u8]| -> Option<AnyNum> {
            match t {
                DbType::DECIMAL => read_cell(bytes, Some(crate::core::value_codec::DECIMAL_SCALE)),
                _ => match numeric_key(t, bytes)? {
                    NumKey::Exact { neg, mag, scale } => {
                        let m = num_bigint::BigInt::from(mag);
                        Some(WideNum { m: if neg { -m } else { m }, s: scale }.into())
                    }
                    NumKey::Float(_) => None,
                },
            }
        };
        return match (exact(at, ab), exact(bt, bb)) {
            (Some(x), Some(y)) => Some(x.cmp_value(&y)),
            (Some(x), None) => as_f64(b).and_then(|f| x.to_f64().partial_cmp(&f)),
            (None, Some(y)) => as_f64(a).and_then(|f| f.partial_cmp(&y.to_f64())),
            (None, None) => None,
        };
    }
    // Two NUMERICs, one carrying its own scale: compared at their scales.
    if let Value::Data { db_type: DbType::DECIMAL, .. } = b {
        if *at == DbType::DECIMAL && (ab.len() == 17 || bb.len() == 17) {
            if let (Some(x), Some(y)) = (numeric_key(at, ab), numeric_key(&DbType::DECIMAL, bb)) {
                return Some(x.cmp_exact(&y));
            }
        }
    }
    // Two numeric types: widened to a common one rather than reading `b`'s
    // bytes as `a`'s type, which made `compare(a, b)` and `compare(b, a)`
    // disagree for mixed widths (`COALESCE(bigint, int)`, `LEAST`, `CASE`) —
    // an inconsistent comparator, which the standard sort may panic on.
    if let Value::Data { db_type: bt, .. } = b {
        if at != bt {
            if let (Some(x), Some(y)) = (numeric_key(at, ab), numeric_key(bt, bb)) {
                return Some(x.cmp_exact(&y));
            }
        }
    }
    if ab.is_empty() || bb.is_empty() {
        // An empty STRING is a real value — `''` equals `''` and precedes any
        // other text — while empty bytes of a fixed-width type mean "absent",
        // which cannot be ordered. Without this arm `NULLIF(x, '')` never
        // fired: the two empty strings compared as incomparable, so the empty
        // string leaked through to whatever consumed it.
        // So is an empty BYTEA, `'\x'`: incomparable, it made a sort's order
        // no order at all.
        return if matches!(at, DbType::STRING | DbType::BYTEA) {
            Some(ab.as_slice().cmp(bb.as_slice()))
        } else {
            None
        };
    }
    Some(crate::core::processor::concurrent_processor::compare_bytes_as_type(at.clone(), ab, bb))
}

/// A numeric value in a form any two can be compared in exactly: an integer
/// or engine-scale `NUMERIC` as sign, magnitude and decimal scale, or a float.
///
/// PostgreSQL resolves mixed operands to one type first — int2/int4/int8 to
/// int8, an integer against `NUMERIC` to `NUMERIC`, anything against a float to
/// float. Comparing exactly gives those answers wherever the conversion is
/// exact, and stays a total order where it is not (an `int8` above 2^53 against
/// a `float8`, which a lossy cast would call equal to its neighbour and so
/// break transitivity).
#[derive(Debug, Clone, Copy)]
enum NumKey {
    Exact { neg: bool, mag: u128, scale: u32 },
    Float(f64),
}

fn numeric_key(db_type: &DbType, bytes: &[u8]) -> Option<NumKey> {
    fn signed(v: i128, scale: u32) -> NumKey {
        NumKey::Exact { neg: v < 0, mag: v.unsigned_abs(), scale }
    }
    let b = bytes;
    Some(match db_type {
        DbType::I8 => signed(i8::from_le_bytes(b.try_into().ok()?) as i128, 0),
        DbType::I16 => signed(i16::from_le_bytes(b.try_into().ok()?) as i128, 0),
        DbType::I32 => signed(i32::from_le_bytes(b.try_into().ok()?) as i128, 0),
        DbType::I64 => signed(i64::from_le_bytes(b.try_into().ok()?) as i128, 0),
        DbType::I128 => signed(i128::from_le_bytes(b.try_into().ok()?), 0),
        DbType::U8 => signed(u8::from_le_bytes(b.try_into().ok()?) as i128, 0),
        DbType::U16 => signed(u16::from_le_bytes(b.try_into().ok()?) as i128, 0),
        DbType::U32 => signed(u32::from_le_bytes(b.try_into().ok()?) as i128, 0),
        DbType::U64 => signed(u64::from_le_bytes(b.try_into().ok()?) as i128, 0),
        DbType::U128 => NumKey::Exact {
            neg: false,
            mag: u128::from_le_bytes(b.try_into().ok()?),
            scale: 0,
        },
        // A cell carrying its own scale (a NUMERIC with more places than
        // the engine's, `eval_output`) at that scale.
        DbType::DECIMAL => {
            let (v, own) = crate::core::value_codec::split_decimal_cell(b)?;
            signed(v, own.unwrap_or(crate::core::value_codec::DECIMAL_SCALE))
        }
        DbType::F32 => NumKey::Float(f32::from_le_bytes(b.try_into().ok()?) as f64),
        DbType::F64 => NumKey::Float(f64::from_le_bytes(b.try_into().ok()?)),
        _ => return None,
    })
}

impl NumKey {
    fn cmp_exact(&self, other: &NumKey) -> std::cmp::Ordering {
        use std::cmp::Ordering;
        match (*self, *other) {
            (NumKey::Float(x), NumKey::Float(y)) => {
                crate::core::processor::concurrent_processor::pg_float_cmp(x, y)
            }
            (NumKey::Float(x), e @ NumKey::Exact { .. }) => float_vs_exact(x, &e),
            (e @ NumKey::Exact { .. }, NumKey::Float(y)) => float_vs_exact(y, &e).reverse(),
            (
                NumKey::Exact { neg: an, mag: am, scale: asc },
                NumKey::Exact { neg: bn, mag: bm, scale: bsc },
            ) => {
                let (an, bn) = (an && am != 0, bn && bm != 0);
                if an != bn {
                    return if an { Ordering::Less } else { Ordering::Greater };
                }
                // Same sign: compare magnitudes at the larger scale. A
                // magnitude that overflows when rescaled is the larger one.
                let up = |m: u128, by: u32| 10u128.checked_pow(by).and_then(|f| m.checked_mul(f));
                let mags = if asc >= bsc {
                    up(bm, asc - bsc).map(|b| am.cmp(&b)).unwrap_or(Ordering::Less)
                } else {
                    up(am, bsc - asc).map(|a| a.cmp(&bm)).unwrap_or(Ordering::Greater)
                };
                if an { mags.reverse() } else { mags }
            }
        }
    }
}

/// `x` against an exact value, exactly. NaN sorts above everything, as in
/// `pg_float_cmp`; `-0.0` equals zero.
fn float_vs_exact(x: f64, e: &NumKey) -> std::cmp::Ordering {
    use std::cmp::Ordering;
    let NumKey::Exact { neg, mag, scale } = *e else {
        unreachable!("called with an exact value")
    };
    let eneg = neg && mag != 0;
    if x.is_nan() {
        return Ordering::Greater;
    }
    if x.is_infinite() {
        return if x > 0.0 { Ordering::Greater } else { Ordering::Less };
    }
    let xneg = x < 0.0;
    if x == 0.0 || mag == 0 || xneg != eneg {
        // Different signs, or either is zero: the signs alone decide.
        let sx = if x == 0.0 { 0 } else if xneg { -1 } else { 1 };
        let se = if mag == 0 { 0 } else if eneg { -1 } else { 1 };
        return sx.cmp(&se);
    }
    // Same sign, both non-zero: compare |x| = m * 2^exp with mag / 10^scale,
    // i.e. m * 10^scale * 2^exp against mag.
    let bits = x.abs().to_bits();
    let raw_exp = ((bits >> 52) & 0x7ff) as i32;
    let frac = bits & ((1u64 << 52) - 1);
    let (m, exp) = if raw_exp == 0 {
        (frac, -1074)
    } else {
        (frac | (1u64 << 52), raw_exp - 1075)
    };
    let bitlen = |v: u128| 128 - v.leading_zeros() as i32;
    let ord = match 10u128.checked_pow(scale).and_then(|f| (m as u128).checked_mul(f)) {
        None => Ordering::Greater,
        Some(a) => {
            if exp >= 0 {
                // a * 2^exp against mag.
                let lo = bitlen(a) - 1 + exp; // a * 2^exp >= 2^lo
                if lo >= bitlen(mag) {
                    Ordering::Greater
                } else {
                    (a << exp).cmp(&mag)
                }
            } else {
                // a against mag * 2^k.
                let k = -exp;
                let lo = bitlen(mag) - 1 + k; // mag * 2^k >= 2^lo
                if lo >= bitlen(a) {
                    Ordering::Less
                } else {
                    a.cmp(&(mag << k))
                }
            }
        }
    };
    if xneg { ord.reverse() } else { ord }
}

/// The value `steps` lead to in `document`: a stored `jsonb` document's
/// bytes, or a `json` value's text when `json_text`. `->>` (`as_text`) gives
/// text, `->` a document (`json`'s as the member's own text).
fn path_value(document: &[u8], steps: &[crate::core::jsonb::Step], as_text: bool, json_text: bool) -> Result<Value, String> {
    // A `json` value: the text as stored, read where the path leads
    // (`json_text`): `->` is the member's own text, `->>` a string
    // unescaped.
    if json_text {
        let text = String::from_utf8_lossy(document);
        let Some(span) = crate::core::json_text::get_path(&text, steps)? else {
            return Ok(Value::Null);
        };
        let out = if as_text {
            crate::core::json_text::as_text(&text, span)?
        } else {
            Some(text[span].to_string())
        };
        return Ok(match out {
            Some(t) => Value::Data { bytes: t.into_bytes(), db_type: DbType::STRING },
            None => Value::Null,
        });
    }
    // A path that resolves to nothing is NULL, and so is a JSON null read as
    // text — both are PostgreSQL's answers, and neither is an error: asking
    // for a key a document does not have is ordinary.
    let Some(found) = crate::core::jsonb::get_path(document, steps) else {
        return Ok(Value::Null);
    };
    Ok(if as_text {
        match crate::core::jsonb::as_text(found) {
            Some(text) => Value::Data { bytes: text.into_bytes(), db_type: DbType::STRING },
            None => Value::Null,
        }
    } else {
        // `->` yields a document, so the bytes stay encoded and the value can
        // be reached into again or rendered as JSON.
        Value::Data { bytes: found.to_vec(), db_type: DbType::JSONB }
    })
}

/// Evaluates `expr` for one row.
/// A vector distance between a row's vector cell and a written vector (or
/// two of either), computed over the bytes where they are. `None` for any
/// other call, which is evaluated as every call is.
///
/// Evaluated as a call, each row's vector and the statement's were both
/// copied into values first: two allocations and a kilobyte and a half moved
/// per row of an exact nearest-neighbour scan.
fn distance_in_place(func: &TextFunc, args: &[Expr], row: &Row, schema: &[SchemaField]) -> Option<Result<Value, String>> {
    distance_over(func, args, schema, |id| {
        row.columns.iter().find(|c| u64::from(c.schema_id) == id).map(|c| (c.data.into_slice(), &c.column_type))
    })
    .map(distance_value)
}

/// A `search_text` match or score by words, read from the row's cells where
/// they are (`search::eval::over_cells`). `None` for any other call.
fn search_in_place(func: &TextFunc, args: &[Expr], row: &Row, schema: &[SchemaField]) -> Option<Result<Value, String>> {
    search_over(func, args, schema, |id| {
        row.columns.iter().find(|c| u64::from(c.schema_id) == id).map(|c| (c.data.into_slice(), &c.column_type))
    })
}

/// The search call `func(args)` over cells found by column id.
fn search_over<'a>(
    func: &TextFunc,
    args: &[Expr],
    schema: &[SchemaField],
    cell: impl Fn(u64) -> Option<(&'a [u8], &'a DbType)>,
) -> Option<Result<Value, String>> {
    use crate::core::rql::pg_functions::PgFunc;
    let score = match func {
        TextFunc::Pg(PgFunc::SearchMatch) => false,
        TextFunc::Pg(PgFunc::SearchScore) => true,
        _ => return None,
    };
    let [Expr::Literal { bytes: options, db_type: DbType::STRING }, Expr::Literal { bytes: text, db_type: DbType::STRING }, columns @ ..] = args else {
        return None;
    };
    let plain = |c: &Expr| matches!(c, Expr::Column(f) if matches!(f.db_type, DbType::STRING | DbType::BYTEA | DbType::VECTOR));
    if !columns.iter().all(plain) {
        return None;
    }
    crate::core::search::eval::over_cells(score, options, text, columns.len(), &|at| {
        let Expr::Column(field) = &columns[at] else { return None };
        // NULL as `column_value` reads it: by the companion flag, or the cell's own type.
        if let Some(flag) = crate::core::rql::nullable::flag_field(&field.name, schema)
            && cell(flag.write_order).is_some_and(|(bytes, _)| crate::core::rql::nullable::flag_is_set(bytes))
        {
            return None;
        }
        cell(field.write_order).filter(|(_, stored)| **stored != DbType::NULL).map(|(bytes, _)| bytes)
    })
}

/// Whether `expr` is a `search_text` score: with a distance
/// ([`is_column_distance`]), the sort keys a scan can keep the best rows by.
pub(crate) fn is_search_score(expr: &Expr) -> bool {
    matches!(expr, Expr::Call(TextFunc::Pg(crate::core::rql::pg_functions::PgFunc::SearchScore), _))
}

/// A sort key that is a distance or a search score, read from a serialized
/// row that was never decoded. `None` when `expr` is neither, or is one this
/// cannot read in place.
pub(crate) fn key_of_serialized(expr: &Expr, span: &[u8], schema: &[SchemaField]) -> Option<Result<Value, String>> {
    if !is_search_score(expr) {
        return distance_of_serialized(expr, span, schema);
    }
    let Expr::Call(func, args) = expr else { return None };
    let cells: smallvec::SmallVec<[crate::core::row::row::SerializedCell<'_>; 8]> =
        crate::core::row::row::serialized_cells(span).ok()?.collect::<std::io::Result<_>>().ok()?;
    search_over(func, args, schema, |id| cells.iter().find(|c| u64::from(c.schema_id) == id).map(|c| (c.data, &c.column_type)))
}

/// [`key_of_serialized`] as a number that is smaller for a row that sorts
/// earlier (`None` inside for NULL): a distance, or a score's negative.
pub(crate) fn rank_of_serialized_number(expr: &Expr, span: &[u8], schema: &[SchemaField]) -> Option<Result<Option<f64>, String>> {
    if !is_search_score(expr) {
        return distance_of_serialized_number(expr, span, schema);
    }
    Some(key_of_serialized(expr, span, schema)?.map(|value| match value {
        Value::Data { bytes, db_type: DbType::F64 } if bytes.len() == 8 => Some(-f64::from_le_bytes(bytes[..8].try_into().expect("eight"))),
        _ => None,
    }))
}

/// A distance as the value a call answers: a float, or NULL.
fn distance_value(d: Result<Option<f64>, String>) -> Result<Value, String> {
    d.map(|d| match d {
        Some(d) => Value::Data { bytes: d.to_le_bytes().to_vec(), db_type: DbType::F64 },
        None => Value::Null,
    })
}

/// Whether `expr` is a vector distance between a column and a written
/// vector: the one sort key a scan can keep the nearest rows by.
pub(crate) fn is_column_distance(expr: &Expr) -> bool {
    let Expr::Call(TextFunc::Pg(func), args) = expr else { return false };
    crate::core::rql::pg_functions::distance_metric(*func).is_some()
        && matches!(
            args.as_slice(),
            [Expr::Column(f), Expr::Literal { db_type: DbType::STRING | DbType::VECTOR | DbType::HALFVEC | DbType::SPARSEVEC, .. }]
                | [Expr::Literal { db_type: DbType::STRING | DbType::VECTOR | DbType::HALFVEC | DbType::SPARSEVEC, .. }, Expr::Column(f)]
                if matches!(f.db_type, DbType::VECTOR | DbType::HALFVEC | DbType::SPARSEVEC)
        )
}

/// [`distance_in_place`] over a serialized row that was never decoded: a
/// sort key that is a distance is read from the scan's buffer, the row's
/// vector not copied into a row first. `None` when `expr` is not that.
pub(crate) fn distance_of_serialized(expr: &Expr, span: &[u8], schema: &[SchemaField]) -> Option<Result<Value, String>> {
    distance_of_serialized_number(expr, span, schema).map(distance_value)
}

/// [`distance_of_serialized`] as a number (`None` inside for NULL).
pub(crate) fn distance_of_serialized_number(expr: &Expr, span: &[u8], schema: &[SchemaField]) -> Option<Result<Option<f64>, String>> {
    let Expr::Call(func, args) = expr else { return None };
    // Decided before the row is read, so a damaged row is the caller's error.
    let TextFunc::Pg(pg) = func else { return None };
    crate::core::rql::pg_functions::distance_metric(*pg)?;
    let cells: smallvec::SmallVec<[crate::core::row::row::SerializedCell<'_>; 8]> =
        crate::core::row::row::serialized_cells(span).ok()?.collect::<std::io::Result<_>>().ok()?;
    distance_over(func, args, schema, |id| {
        cells.iter().find(|c| u64::from(c.schema_id) == id).map(|c| (c.data, &c.column_type))
    })
}

/// The distance call `func(args)` over cells found by column id.
fn distance_over<'a>(
    func: &TextFunc,
    args: &'a [Expr],
    schema: &[SchemaField],
    cell: impl Fn(u64) -> Option<(&'a [u8], &'a DbType)>,
) -> Option<Result<Option<f64>, String>> {
    let TextFunc::Pg(func) = func else { return None };
    let metric = crate::core::rql::pg_functions::distance_metric(*func)?;
    let [a, b] = args else { return None };
    let mut null = false;
    let mut operand = |e: &'a Expr| -> Option<(&'a [u8], &'a DbType)> {
        match e {
            Expr::Literal { bytes, db_type: db_type @ (DbType::STRING | DbType::VECTOR | DbType::HALFVEC | DbType::SPARSEVEC) } => Some((bytes.as_slice(), db_type)),
            // A `halfvec`'s header says its width: read as a `vector`. A
            // `sparsevec`'s bytes are read as one.
            Expr::Column(field) if matches!(field.db_type, DbType::VECTOR | DbType::HALFVEC | DbType::SPARSEVEC) => {
                let as_type = if field.db_type == DbType::SPARSEVEC { &DbType::SPARSEVEC } else { &DbType::VECTOR };
                if let Some(flag) = crate::core::rql::nullable::flag_field(&field.name, schema) {
                    if cell(flag.write_order).is_some_and(|(bytes, _)| crate::core::rql::nullable::flag_is_set(bytes)) {
                        null = true;
                        return Some((&[], as_type));
                    }
                }
                // A scan types a variable-width cell as text; the column's
                // declared type says what its bytes are.
                let (bytes, stored) = cell(field.write_order)?;
                matches!(stored, DbType::VECTOR | DbType::HALFVEC | DbType::SPARSEVEC | DbType::STRING).then_some((bytes, as_type))
            }
            _ => None,
        }
    };
    let (a, at) = operand(a)?;
    let (b, bt) = operand(b)?;
    if null {
        return Some(Ok(None));
    }
    Some(crate::core::rql::pg_functions::distance_between(metric, (a, at), (b, bt)).map(Some))
}

/// `a || b || c …`, from the left. What each `||` does goes by the types of
/// its two sides, which are carried along: asked of the tree at every one, a
/// long chain took time by the square of its length, for each row.
fn eval_concat(expr: &Expr, row: &Row, schema: &[SchemaField]) -> Result<Value, String> {
    // A NUMERIC operand is its text at its display scale, as `::text`
    // gives it (`pg_numeric`): `'x' || (2.50 * 2)` is 'x5.00', and
    // `'x' || a` over a NUMERIC(10,2) 2.50 'x2.50', where the
    // engine-scale value's own text gave 'x5' and 'x2.5'.
    let operand = |e: &Expr, its_type: &DbType| -> Result<Value, String> {
        if *its_type == DbType::DECIMAL {
            if let Some(v) = pg_numeric(e, row, schema)? {
                return Ok(match v {
                    None => Value::Null,
                    Some(v) => Value::Data { bytes: v.to_text().into_bytes(), db_type: DbType::STRING },
                });
            }
        }
        eval(e, row, schema)
    };
    // The chain's `||`s from the last to the first, and what it begins with.
    let mut links: smallvec::SmallVec<[(&Expr, &Expr); 8]> = smallvec::SmallVec::new();
    let mut first = expr;
    while let Expr::Concat(lhs, rhs) = first {
        links.push((&**lhs, &**rhs));
        first = lhs;
    }
    let mut lt = static_type(first);
    let mut a = operand(first, &lt)?;
    let mut a_query = is_tsquery(first);
    for (k, (lhs, rhs)) in links.into_iter().rev().enumerate() {
        let rt = static_type(rhs);
        let b = operand(rhs, &rt)?;
        let queries = a_query && is_tsquery(rhs);
        a = concat_values((lhs, a, &lt), (rhs, b, &rt), queries, k > 0)?;
        lt = concat_type(lhs, &lt, rhs, &rt);
        a_query = queries;
    }
    Ok(a)
}

/// `lhs || rhs`, each with its value and its [`static_type`]; `queries` says
/// that both are a `tsquery`, and `joined` that `a` was made here, so that a
/// text it is needs no look whether it is one.
fn concat_values(
    (lhs, a, lt): (&Expr, Value, &DbType),
    (rhs, b, rt): (&Expr, Value, &DbType),
    queries: bool,
    joined: bool,
) -> Result<Value, String> {
    // `s := s || s` doubles a value at every turn.
    let bytes_of = |v: &Value| if let Value::Data { bytes, .. } = v { bytes.len() as u64 } else { 0 };
    // A text's left side is added to in place; any other is read again.
    let again = if joined && *lt == DbType::STRING { 0 } else { bytes_of(&a) };
    crate::core::cancel::turn((again + bytes_of(&b)) as usize)?;
    let _room = crate::core::large_memory::room_for_value(bytes_of(&a) + bytes_of(&b), 0)?;
    let array_side = |t: &DbType, v: &Value| *t == DbType::ARRAY || matches!(v, Value::Data { db_type: DbType::ARRAY, .. });
    let (a_array, b_array) = (array_side(lt, &a), array_side(rt, &b));
    // Strict in NULL, as PostgreSQL is: a NULL operand makes the whole
    // expression NULL rather than silently vanishing from the result.
    if a_array || b_array {
        return concat_arrays((lhs, a, a_array), (rhs, b, b_array));
    }
    if a.is_null() || b.is_null() {
        return Ok(Value::Null);
    }
    if *lt == DbType::TSVECTOR && *rt == DbType::TSVECTOR {
        return Ok(Value::Data {
            bytes: crate::core::text_search::concat_tsvectors(&as_text(&a), &as_text(&b))?.into_bytes(),
            db_type: DbType::TSVECTOR,
        });
    }
    if queries {
        return Ok(Value::Data {
            bytes: crate::core::text_search::either_tsquery(&as_text(&a), &as_text(&b))?.into_bytes(),
            db_type: DbType::STRING,
        });
    }
    if concat_is_jsonb(lhs, lt, rhs, rt) {
        return Ok(Value::Data {
            bytes: crate::core::jsonb::concat(&as_jsonb(a)?, &as_jsonb(b)?)?,
            db_type: DbType::JSONB,
        });
    }
    if let Some((x, y)) = bytea_operands(lhs, &a, rhs, &b) {
        // `bytea || bytea` is the bytes of both, a `bytea`. It was
        // their raw bytes as text: the client read control
        // characters (`'\x0102'::bytea || '\x03'::bytea` showed as
        // nothing) where PostgreSQL answers `\x010203`.
        let mut bytes = x;
        bytes.extend_from_slice(&y);
        return Ok(Value::Data { bytes, db_type: DbType::BYTEA });
    }
    // A timestamp's text has the offset its `cast` to text has,
    // except a `timestamp` (without time zone) one's
    // (`yields_timestamp`).
    // A boolean is its cast to text, 'true' or 'false', as
    // PostgreSQL's `anynonarray || text` casts it (`concat()`, by
    // contrast, uses the output function: 't'). Through `as_text`
    // it was the stored byte, so `'x' || f` read back as 'x'.
    let text_of = |e: &Expr, v: &Value| {
        if let Value::Data { bytes, db_type: DbType::BOOL } = v {
            return bool_text(bytes).to_string();
        }
        // A `bytea` beside text is its text, `\x` and hex, as
        // its cast to text is.
        if let Value::Data { bytes, db_type: DbType::BYTEA } = v {
            let mut hex = String::with_capacity(2 + bytes.len() * 2);
            hex.push_str("\\x");
            for b in bytes {
                hex.push_str(&format!("{b:02x}"));
            }
            return hex;
        }
        if let Value::Data { bytes, db_type: DbType::DATETIME } = v
            && let Ok(raw) = <[u8; 8]>::try_from(bytes.as_slice())
        {
            let us = i64::from_le_bytes(raw);
            return if yields_timestamp(e) {
                crate::core::value_codec::format_timestamp_us(us)
            } else {
                crate::core::value_codec::show_timestamptz_us(us)
            };
        }
        let text = as_text(v);
        // An address beside text is its cast to text, which has
        // the netmask of a single host too.
        if matches!(v, Value::Data { db_type: DbType::INET, .. }) && !text.contains('/') {
            return format!("{text}/{}", if text.contains(':') { 128 } else { 32 });
        }
        text
    };
    let right = text_of(rhs, &b);
    // Added to the left side's own memory where it is text: a copy of all so
    // far at every `||` is the square again.
    let mut bytes = match a {
        Value::Data { bytes, db_type: DbType::STRING } if joined || std::str::from_utf8(&bytes).is_ok() => bytes,
        a => text_of(lhs, &a).into_bytes(),
    };
    bytes.extend_from_slice(right.as_bytes());
    Ok(Value::Data { bytes, db_type: DbType::STRING })
}

/// `round` or `trunc` (`expr`, over `args`) of a text read as a NUMERIC, from
/// every place the text has: `trunc('2.9999999999999996'::numeric)` is 2, as
/// in PostgreSQL. Read first at the engine's nine places, the text was refused
/// for those past them. `None` for any other argument, and for an answer that
/// is past 38 digits.
#[inline(never)]
fn rounded_text(expr: &Expr, args: &[Expr], row: &Row, schema: &[SchemaField]) -> Result<Option<Value>, String> {
    use crate::core::rql::wide_numeric::AnyNum;
    let Some(Expr::Cast(text, DbType::DECIMAL)) = args.first() else { return Ok(None) };
    if static_type(text) != DbType::STRING {
        return Ok(None);
    }
    Ok(match pg_numeric(expr, row, schema)? {
        Some(None) => Some(Value::Null),
        Some(Some(AnyNum::N(v))) => Some(pgnum_as_decimal_value(v)),
        Some(Some(AnyNum::W(_))) | None => None,
    })
}

/// What one step of an expression adds to the count of its statement's turns
/// (`cancel::turn`): a row of a scan or a join may have thousands of them.
const A_STEP: usize = 32;

pub fn eval(expr: &Expr, row: &Row, schema: &[SchemaField]) -> Result<Value, String> {
    crate::core::stack_limit::check()?;
    crate::core::cancel::turn(A_STEP)?;
    Ok(match expr {
        Expr::Null => Value::Null,
        Expr::Literal { bytes, db_type } => Value::Data {
            bytes: bytes.clone(),
            db_type: db_type.clone(),
        },
        // A `cidr` column's value is tagged as one (`DbType::CIDR`): stored,
        // it is the bytes an `inet` would be.
        Expr::Column(field) if field.cidr => match column_value(field, row, schema) {
            Value::Data { bytes, db_type: DbType::INET } => Value::Data { bytes, db_type: DbType::CIDR },
            other => other,
        },
        Expr::Column(field) => to_engine_scale(column_value(field, row, schema), field)?,
        Expr::JsonPath {
            column,
            steps,
            as_text,
        } => {
            let document = match column_value(column, row, schema) {
                Value::Data { bytes, .. } => bytes,
                Value::Null => return Ok(Value::Null),
            };
            path_value(&document, steps, *as_text, column.json_text)?
        }
        Expr::DynamicPath { base, keys, as_text: wants_text } => {
            let json_text = yields_json_text(base);
            let document = match eval(base, row, schema)? {
                Value::Null => return Ok(Value::Null),
                Value::Data { bytes, .. } if json_text => bytes,
                value => as_jsonb(value)?,
            };
            let mut steps = Vec::with_capacity(keys.len());
            for key in keys {
                match eval(key, row, schema)? {
                    Value::Null => return Ok(Value::Null),
                    value => steps.push(crate::core::jsonb::Step::Either(as_text(&value))),
                }
            }
            path_value(&document, &steps, *wants_text, json_text)?
        }
        Expr::PathOf { base, steps, as_text } => {
            let json_text = yields_json_text(base);
            let document = match eval(base, row, schema)? {
                Value::Null => return Ok(Value::Null),
                // A `json` value is the text it is.
                Value::Data { bytes, .. } if json_text => bytes,
                // A `jsonb` operand may still arrive as text: a branch of
                // `coalesce(doc, '{"k":1}')` is the literal's. Walked as an
                // encoded document, the text found nothing and read NULL.
                value => as_jsonb(value)?,
            };
            path_value(&document, steps, *as_text, json_text)?
        }
        Expr::Concat(..) => return eval_concat(expr, row, schema),
        Expr::Call(func, args) => {
            if let Some((inner, zone)) = in_its_own_zone(func, args) {
                return crate::core::session_zone::in_zone(zone, || eval(inner, row, schema));
            }
            if let Some(answer) = distance_in_place(func, args, row, schema) {
                return answer;
            }
            if let Some(answer) = search_in_place(func, args, row, schema) {
                return answer;
            }
            if matches!(func, TextFunc::Round | TextFunc::Trunc)
                && let Some(answer) = rounded_text(expr, args, row, schema)?
            {
                return Ok(answer);
            }
            let mut values = Vec::with_capacity(args.len());
            for arg in args {
                values.push(if matches!(func, TextFunc::Pg(_)) { shown_argument(arg, row, schema)? } else { eval(arg, row, schema)? });
            }
            // `octet_length` counts a `character(n)` value's padding, as
            // PostgreSQL's does; every other function reads it as text,
            // without (`length` included).
            if *func == TextFunc::OctetLength {
                if let (Some(n), Some(Value::Data { bytes, .. })) =
                    (args.first().and_then(bpchar_width), values.first_mut())
                {
                    if let Ok(text) = std::str::from_utf8(bytes) {
                        *bytes = crate::core::rql::type_modifier::pad_to(text, n).into_owned().into_bytes();
                    }
                }
            }
            if let TextFunc::Pg(_) = func {
                for (value, arg) in values.iter_mut().zip(args) {
                    // A `json` argument is a document to a JSON builder, not
                    // a string: its text, marked so for this call only (it
                    // travels as text everywhere else, `yields_json_text`).
                    if yields_json_text(arg) {
                        if let Value::Data { db_type, .. } = value {
                            if *db_type == DbType::STRING {
                                *db_type = DbType::JSONTEXT;
                            }
                        }
                    }
                }
            }
            // A timestamp in a text is its own kind's text: `concat(w)` left
            // the `+00` off a `timestamptz`.
            if matches!(
                func,
                TextFunc::Pg(
                    crate::core::rql::pg_functions::PgFunc::Concat
                        | crate::core::rql::pg_functions::PgFunc::ConcatWs
                        | crate::core::rql::pg_functions::PgFunc::Format
                )
            ) {
                for (value, arg) in values.iter_mut().zip(args) {
                    if value.db_type() == Some(&DbType::DATETIME) {
                        let taken = std::mem::replace(value, Value::Null);
                        *value = if yields_timestamp(arg) { local_timestamp_text(taken)? } else { zoned_timestamp_text(taken) };
                    }
                }
            }
            let zone = crate::core::session_zone::current();
            if *func == TextFunc::Pg(crate::core::rql::pg_functions::PgFunc::ToChar)
                && let [value, Value::Data { bytes, .. }] = values.as_mut_slice()
                && matches!(value.db_type(), Some(DbType::DATETIME | DbType::DATE))
                && let Some(template) = crate::core::rql::zoned::zone_patterns(&String::from_utf8_lossy(bytes), value, &args[0], zone)
            {
                *bytes = template.into_bytes();
            }
            if !zone.is_utc()
                && let Some(value) = crate::core::rql::zoned::call(*func, args, &values, row, zone)?
            {
                return Ok(value);
            }
            if let TextFunc::Pg(func) = func {
                instants_as_json(*func, args, &mut values);
            }
            call(*func, &values, row)?
        }
        Expr::Arith(lhs, op, rhs) => {
            let a = eval(lhs, row, schema)?;
            let b = eval(rhs, row, schema)?;
            // Arithmetic is strict in NULL: any NULL operand makes the whole
            // expression NULL, which is what `COALESCE(MAX(x), 0) + 1` relies on
            // to reach the COALESCE rather than adding to a zero that was never
            // there.
            if a.is_null() || b.is_null() {
                Value::Null
            } else {
                let zone = crate::core::session_zone::current();
                if !zone.is_utc()
                    && let Some(value) = crate::core::rql::zoned::arith(&a, lhs, *op, &b, rhs, zone)?
                {
                    return Ok(value);
                }
                let got = arith(&a, *op, &b)?;
                numeric_literal_arith(lhs, &a, *op, rhs, &b, got)?
            }
        }
        Expr::Scalar(func) => {
            let (_, db_type) = crate::core::rql::aggregate::ScalarFunc::parse(match func {
                crate::core::rql::aggregate::ScalarFunc::Now => "now",
                crate::core::rql::aggregate::ScalarFunc::StatementTimestamp => "statement_timestamp",
                crate::core::rql::aggregate::ScalarFunc::ClockTimestamp => "clock_timestamp",
                crate::core::rql::aggregate::ScalarFunc::CurrentDate => "current_date",
                crate::core::rql::aggregate::ScalarFunc::GenRandomUuid => "gen_random_uuid",
                crate::core::rql::aggregate::ScalarFunc::UuidV7 => "uuidv7",
                crate::core::rql::aggregate::ScalarFunc::Version => "version",
            })
            .expect("known function");
            Value::Data {
                bytes: func.evaluate(),
                db_type,
            }
        }
        Expr::Coalesce(args) => {
            for arg in args {
                let value = eval(arg, row, schema)?;
                if !value.is_null() {
                    return to_common_type(expr, in_zone_of(expr, arg, value)?);
                }
            }
            Value::Null
        }
        Expr::NullIf(a, b) => {
            let left = eval(a, row, schema)?;
            let right = eval(b, row, schema)?;
            let zone = crate::core::session_zone::current();
            let equal = if zone.is_utc() || left.is_null() || right.is_null() {
                compare(&left, &right)
            } else {
                let (x, y) = crate::core::rql::zoned::align(left.clone(), a, right, b, zone)?;
                compare(&x, &y)
            };
            if equal == Some(std::cmp::Ordering::Equal) {
                Value::Null
            } else {
                to_common_type(expr, left)?
            }
        }
        Expr::Least(args) | Expr::Greatest(args) => {
            let want_least = matches!(expr, Expr::Least(_));
            let mut best: Option<Value> = None;
            for arg in args {
                let value = eval(arg, row, schema)?;
                // PostgreSQL ignores NULLs in LEAST/GREATEST.
                if value.is_null() {
                    continue;
                }
                let value = in_zone_of(expr, arg, value)?;
                best = Some(match best {
                    None => value,
                    Some(current) => match compare(&value, &current) {
                        Some(std::cmp::Ordering::Less) if want_least => value,
                        Some(std::cmp::Ordering::Greater) if !want_least => value,
                        _ => current,
                    },
                });
            }
            to_common_type(expr, best.unwrap_or(Value::Null))?
        }
        Expr::Mod(a, b) => {
            let left = eval(a, row, schema)?;
            let right = eval(b, row, schema)?;
            if left.is_null() || right.is_null() {
                return Ok(Value::Null);
            }
            if as_i64(&left).is_none() || as_i64(&right).is_none() {
                return Err("MOD needs integer arguments".to_string());
            }
            // `%`'s own: the value has the width `static_type` says. Eight
            // bytes for an `int4` key read as NULL in every group.
            arith(&left, ArithOp::Rem, &right)?
        }
        Expr::Truth(condition) => match eval_cond_3vl(condition, row, schema)? {
            Some(truth) => Value::Data { bytes: vec![u8::from(truth)], db_type: DbType::BOOL },
            None => Value::Null,
        },
        Expr::Case { whens, otherwise } => {
            for (condition, result) in whens {
                if eval_cond(condition, row, schema)? {
                    return to_common_type(expr, in_zone_of(expr, result, eval(result, row, schema)?)?);
                }
            }
            match otherwise {
                Some(e) => return to_common_type(expr, in_zone_of(expr, e, eval(e, row, schema)?)?),
                None => Value::Null,
            }
        }
        Expr::ByKey(values) => {
            let result = values.of(row, schema)?;
            return to_common_type(expr, in_zone_of(expr, result, eval(result, row, schema)?)?);
        }
        // A `timestamp` (without time zone) value cast to text is its
        // wall-clock time with no offset (`yields_timestamp`); a
        // `timestamptz` value's has `+00` (`cast`).
        Expr::Cast(inner, DbType::STRING) if yields_timestamp(inner) => {
            local_timestamp_text(eval(inner, row, schema)?)?
        }
        // A NUMERIC(p, s) column cast to text is rendered from its stored
        // integer at its own scale. Through the engine scale it lost every
        // place past nine (a NUMERIC(20,12) 1.000000000001 printed
        // 1.000000000000) and could not lift a value past ~1.7 × 10^29 at
        // all (a NUMERIC(38,0) failed "out of range for arithmetic").
        Expr::Cast(inner, DbType::STRING)
            if matches!(inner.as_ref(), Expr::Column(f) if f.db_type == DbType::DECIMAL && f.scale.is_some()) =>
        {
            let Expr::Column(field) = inner.as_ref() else { unreachable!("matched above") };
            let scale = field.scale.expect("matched above");
            match column_value(field, row, schema) {
                Value::Data { bytes, db_type: DbType::DECIMAL } if bytes.len() == 16 => Value::Data {
                    bytes: crate::core::value_codec::format_decimal_scaled(
                        i128::from_le_bytes(bytes.as_slice().try_into().expect("sixteen bytes")),
                        scale,
                    )
                    .into_bytes(),
                    db_type: DbType::STRING,
                },
                other => cast(to_engine_scale(other, field)?, &DbType::STRING)?,
            }
        }
        // Over a NUMERIC with more places than the engine's: a float is the
        // nearest to the exact value and text is the exact value (both were
        // refused for the places past nine).
        Expr::Cast(inner, target @ (DbType::F64 | DbType::F32 | DbType::STRING))
            if wide_exact(inner, row, schema)?.is_some() =>
        {
            match wide_exact(inner, row, schema)?.flatten() {
                None => Value::Null,
                Some(x) if *target == DbType::STRING => {
                    let text = if x.e <= 0 {
                        crate::core::value_codec::format_decimal_scaled(x.m, x.e.unsigned_abs())
                    } else {
                        format!("{}{}", x.m, "0".repeat(x.e as usize))
                    };
                    Value::Data { bytes: text.into_bytes(), db_type: DbType::STRING }
                }
                Some(x) => {
                    let f: f64 = format!("{}e{}", x.m, x.e).parse().map_err(|_| "value out of range".to_string())?;
                    if *target == DbType::F32 {
                        Value::Data { bytes: (f as f32).to_le_bytes().to_vec(), db_type: DbType::F32 }
                    } else {
                        Value::Data { bytes: f.to_le_bytes().to_vec(), db_type: DbType::F64 }
                    }
                }
            }
        }
        Expr::Cast(inner, target) => {
            // A NUMERIC's text is at the display scale PostgreSQL gives it:
            // `(1.0 / 3)::text` has twenty places, `(2.50 * 2)::text` is
            // '5.00' (`pg_numeric`). Through the engine both were its
            // nine-place value with the zeros trimmed.
            if *target == DbType::STRING && static_type(inner) == DbType::DECIMAL {
                if let Some(value) = pg_numeric(inner, row, schema)? {
                    return Ok(match value {
                        None => Value::Null,
                        Some(v) => Value::Data { bytes: v.to_text().into_bytes(), db_type: DbType::STRING },
                    });
                }
            }
            if matches!(target, DbType::F64 | DbType::F32)
                && let Some(value) = computed_as_float(inner, row, schema)?
            {
                return cast(value, target);
            }
            let value = eval(inner, row, schema)?;
            let zone = crate::core::session_zone::current();
            let value = if zone.is_utc() { value } else { crate::core::rql::zoned::before_cast(value, inner, target, zone)? };
            // A NUMERIC rendered as text keeps the places PostgreSQL displays
            // it with: a NUMERIC(5,2) 2.50 is '2.50'. The value is at the
            // engine scale here, and the plain rendering trims its zeros, so
            // `discount::text = '2.50'` matched nothing and the select list
            // sent '2.5'.
            match (target, display_scale(inner), &value) {
                (DbType::STRING, Some(scale), Value::Data { bytes, db_type: DbType::DECIMAL })
                    if bytes.len() == 16 =>
                {
                    let raw = i128::from_le_bytes(bytes.as_slice().try_into().expect("sixteen bytes"));
                    let shown = round_decimal(raw, crate::core::value_codec::DECIMAL_SCALE, scale)
                        .ok_or_else(|| "value overflows numeric format".to_string())?;
                    Value::Data {
                        bytes: crate::core::value_codec::format_decimal_scaled(shown, scale).into_bytes(),
                        db_type: DbType::STRING,
                    }
                }
                _ if *target == DbType::DECIMAL && matches!(value.db_type(), Some(DbType::F64 | DbType::F32 | DbType::STRING)) => {
                    cast(value.clone(), target).or_else(|refused| own_places(&value, &refused).ok_or(refused))?
                }
                _ => match cast(value, target)? {
                    // An array's element is tagged `TIMESTAMP`; what is
                    // computed from it reads a `DATETIME`.
                    Value::Data { bytes, db_type: DbType::TIMESTAMP } => Value::Data { bytes, db_type: DbType::DATETIME },
                    value => value,
                },
            }
        }
        Expr::TypmodCast { value, typmod } => apply_cast_typmod(eval(value, row, schema)?, *typmod)?,
        Expr::NumericCast {
            value,
            precision,
            scale,
        } => {
            use crate::core::value_codec::DECIMAL_SCALE;
            // More places than the engine's nine, or more digits than 38: the
            // value as PostgreSQL computes it, at the cast's scale.
            if *scale > DECIMAL_SCALE || *precision > 38 {
                if let Some(v) = pg_numeric(expr, row, schema)? {
                    return Ok(match v {
                        None => Value::Null,
                        Some(v) => Value::Data { bytes: v.to_cell(), db_type: DbType::DECIMAL },
                    });
                }
                if *scale > 38 {
                    return Err("a cast to numeric with more than 38 places of this value is not supported yet".to_string());
                }
            }
            // Over a NUMERIC with more places than the engine's, rounded from
            // the exact value (it was refused for the places past nine).
            if *scale <= DECIMAL_SCALE {
                if let Some(exact) = wide_exact(value, row, schema)? {
                    let Some(exact) = exact else { return Ok(Value::Null) };
                    let rounded = exact
                        .settle(*scale)
                        .ok_or_else(|| "value overflows numeric format".to_string())?;
                    crate::core::value_codec::check_numeric_precision(rounded, *precision, *scale)?;
                    let lifted = rescale_decimal(rounded, *scale, DECIMAL_SCALE)
                        .ok_or_else(|| "value overflows numeric format".to_string())?;
                    return Ok(Value::Data { bytes: lifted.to_le_bytes().to_vec(), db_type: DbType::DECIMAL });
                }
            }
            let Value::Data { bytes, .. } = eval(value, row, schema)? else {
                return Ok(Value::Null);
            };
            // A cell that keeps its own scale (an unconstrained column's
            // seventeen bytes): rounded from its own digits. Read as sixteen
            // bytes it failed `WHERE u::numeric(4,2) = 1.01` with "could not
            // be evaluated".
            if crate::core::rql::wide_numeric::is_wide_cell(&bytes) {
                let rounded = decimal_value_as_any(&bytes)?.round_to(*scale);
                crate::core::rql::wide_numeric::check_precision(&rounded, *precision, *scale)?;
                return match rounded {
                    crate::core::rql::wide_numeric::AnyNum::N(n) if *scale <= DECIMAL_SCALE => {
                        let lifted = rescale_decimal(n.m, *scale, DECIMAL_SCALE)
                            .ok_or_else(|| "value overflows numeric format".to_string())?;
                        Ok(Value::Data { bytes: lifted.to_le_bytes().to_vec(), db_type: DbType::DECIMAL })
                    }
                    other => Ok(Value::Data { bytes: other.to_cell(), db_type: DbType::DECIMAL }),
                };
            }
            if bytes.len() == 17 {
                let (m, own) = crate::core::value_codec::split_decimal_cell(&bytes)
                    .ok_or_else(|| "a numeric could not be read".to_string())?;
                let v = crate::core::rql::pg_numeric::PgNum::new(m, own.unwrap_or(DECIMAL_SCALE))
                    .ok_or_else(|| "a numeric could not be read".to_string())?;
                let rounded = v.round_to(*scale).ok_or_else(|| "value overflows numeric format".to_string())?;
                crate::core::value_codec::check_numeric_precision(rounded.m, *precision, *scale)?;
                if *scale > DECIMAL_SCALE {
                    return Ok(Value::Data { bytes: rounded.to_cell(), db_type: DbType::DECIMAL });
                }
                let lifted = rescale_decimal(rounded.m, *scale, DECIMAL_SCALE)
                    .ok_or_else(|| "value overflows numeric format".to_string())?;
                return Ok(Value::Data { bytes: lifted.to_le_bytes().to_vec(), db_type: DbType::DECIMAL });
            }
            let raw = i128::from_le_bytes(
                bytes.as_slice().try_into().map_err(|_| "a numeric could not be read".to_string())?,
            );
            // Rounded half away from zero and checked at the target scale, as
            // PostgreSQL's cast does, then carried on at the engine scale like
            // every other NUMERIC value an expression produces.
            let rounded = round_decimal(raw, DECIMAL_SCALE, *scale)
                .ok_or_else(|| "value overflows numeric format".to_string())?;
            crate::core::value_codec::check_numeric_precision(rounded, *precision, *scale)?;
            let lifted = rescale_decimal(rounded, *scale, DECIMAL_SCALE)
                .ok_or_else(|| "value overflows numeric format".to_string())?;
            Value::Data {
                bytes: lifted.to_le_bytes().to_vec(),
                db_type: DbType::DECIMAL,
            }
        }
    })
}

/// The type PostgreSQL's `select_common_type` gives the branches of a `CASE`,
/// `COALESCE`, `GREATEST`/`LEAST` (and the argument of `NULLIF`), and whether
/// every branch is a number — the case where values are converted to it.
///
/// * A bare `NULL` takes no part.
/// * An integer literal is `int4` when it fits and `int8` when it does not; a
///   literal with a fraction is `numeric`. (Every integer literal parses as
///   `I64` here, so `CASE … THEN 1` used to come out `int8`, and a client
///   that asked for `i32` refused it.)
/// * A quoted literal is of unknown type and adopts the others'; only when
///   every branch is one is the result `text`.
/// * Numbers widen: `int2 < int4 < int8 < numeric < float4 < float8`.
/// * Any other mix keeps the first typed branch, as this did before —
///   PostgreSQL would refuse it, and refusing is left to a later change rather
///   than introduced silently here.
pub fn common_type<'a>(branches: impl Iterator<Item = &'a Expr>) -> (DbType, bool) {
    fn rank(t: &DbType) -> Option<u8> {
        Some(match t {
            DbType::I8 | DbType::U8 | DbType::I16 => 1,
            DbType::U16 | DbType::I32 => 2,
            DbType::U32 | DbType::I64 => 3,
            DbType::U64 | DbType::I128 | DbType::U128 | DbType::DECIMAL => 4,
            DbType::F32 => 5,
            DbType::F64 => 6,
            _ => return None,
        })
    }
    let mut known: Vec<DbType> = Vec::new();
    for e in branches {
        match e {
            Expr::Null => {}
            Expr::Literal {
                db_type: DbType::STRING,
                ..
            } => {}
            Expr::Literal {
                db_type: DbType::I64,
                bytes,
            } => {
                let v = <[u8; 8]>::try_from(bytes.as_slice())
                    .map(i64::from_le_bytes)
                    .unwrap_or(i64::MAX);
                known.push(if i32::try_from(v).is_ok() {
                    DbType::I32
                } else {
                    DbType::I64
                });
            }
            Expr::Literal {
                db_type: DbType::F64,
                ..
            } => known.push(DbType::DECIMAL),
            other => known.push(static_type(other)),
        }
    }
    let Some(first) = known.first().cloned() else {
        return (DbType::STRING, false);
    };
    if known.iter().all(|t| rank(t).is_some()) {
        let widest = known
            .iter()
            .max_by_key(|t| rank(t).expect("checked"))
            .cloned()
            .expect("non-empty");
        return (widest, true);
    }
    // A `time[]` beside an `interval[]` is one: its times are written alike.
    let intervals = DbType::ARRAYOF(DbType::INTERVAL.to_byte());
    if first == DbType::ARRAYOF(DbType::TIME.to_byte()) && known.contains(&intervals) {
        return (intervals, false);
    }
    // A `json` column is typed as the text it is kept as; beside a call that
    // makes one, both are `json`.
    if first == DbType::STRING && known.contains(&DbType::JSONTEXT) {
        return (DbType::JSONTEXT, false);
    }
    (first, false)
}

/// Refuses branches PostgreSQL's `select_common_type` cannot reconcile —
/// `CASE types integer and text cannot be matched` (SQLSTATE 42804).
///
/// Branches must share a type category: every number is one category (and
/// widens, see [`common_type`]), text is one, and every other type is its own
/// (dates and timestamps share one). An untyped quoted literal and a bare
/// `NULL` take no part — they adopt the other branches' type — so
/// `CASE … THEN 1 ELSE '2' END` stays valid, as does `THEN 'a' ELSE 1::text`.
/// Mixing categories used to resolve to whichever branch came first and send
/// the others' bytes under that type.
pub fn check_branch_types<'a>(
    construct: &str,
    branches: impl Iterator<Item = &'a Expr>,
) -> Result<(), String> {
    fn category(t: &DbType) -> DbType {
        match t {
            DbType::I8
            | DbType::U8
            | DbType::I16
            | DbType::U16
            | DbType::I32
            | DbType::U32
            | DbType::I64
            | DbType::U64
            | DbType::I128
            | DbType::U128
            | DbType::DECIMAL
            | DbType::F32
            | DbType::F64 => DbType::DECIMAL,
            DbType::STRING | DbType::CHAR => DbType::STRING,
            DbType::DATE | DbType::DATETIME => DbType::DATETIME,
            other => other.clone(),
        }
    }
    // The first typed branch: its type, whether it is `json`, and whether it
    // was written as text.
    let mut first: Option<(DbType, bool, bool)> = None;
    // The first array whose elements are certain: its type, and theirs, and
    // the name of one of a `varchar` or a `character`.
    let mut array: Option<(DbType, u8, Option<&'static str>)> = None;
    let own_name = |e: &Expr| match e {
        Expr::Column(f) => crate::core::rql::type_modifier::text_array_name(f.text_typmod()),
        _ => None,
    };
    let is_array = |t: &DbType| matches!(t, DbType::ARRAY | DbType::ARRAYOF(_));
    // The untyped literals, and the type they are read as once it is known.
    let mut literals: Vec<&[u8]> = Vec::new();
    let mut read_as: Option<DbType> = None;
    for e in branches {
        let ty = match e {
            Expr::Null => continue,
            Expr::Literal { bytes, db_type: DbType::STRING } => {
                literals.push(bytes);
                continue;
            }
            other => static_type(other),
        };
        let json = ty == DbType::JSONTEXT || (ty == DbType::STRING && yields_json_text(e));
        if read_as.is_none() && (json || certain_type(e)) {
            read_as = Some(if json { DbType::JSONTEXT } else { literal_target(e) });
        }
        let text = ty == DbType::STRING && matches!(e, Expr::Cast(..) | Expr::TypmodCast { .. }) && !json;
        match &first {
            None => first = Some((ty, json, text)),
            Some((_, true, _)) if json => {}
            // Arrays of two kinds of element (the types of a pair of arrays
            // are told by their elements, below).
            Some((f, ..)) if is_array(f) && is_array(&ty) => {
                if let (Some((one, a, name)), Some(DbType::ARRAYOF(b))) = (&array, certain_array(e)) {
                    use crate::core::rql::set_ops::{element_family, type_display};
                    if let (Some(x), Some(y)) = (element_family(*a), element_family(b))
                        && x != y
                        && !crate::core::rql::set_ops::times_and_intervals(*a, b)
                    {
                        let construct = if construct == "CASE" { "CASE/WHEN" } else { construct };
                        let given = own_name(e).map_or_else(|| type_display(&DbType::ARRAYOF(b)), str::to_string);
                        let wanted = name.map_or_else(|| type_display(one), str::to_string);
                        return Err(format!("{construct} could not convert type {given} to {wanted}"));
                    }
                }
            }
            Some((f, was_json, was_text)) if category(f) == category(&ty) => {
                if (*was_json && text) || (json && *was_text) {
                    let (one, other) = if json { ("text", "json") } else { ("json", "text") };
                    if !crate::core::statement_clock::front_end() {
                        return Err(format!("{construct} types {one} and {other} cannot be matched"));
                    }
                }
            }
            Some((DbType::JSONB, ..)) if json => return Err(format!("{construct} could not convert type json to jsonb")),
            Some((_, true, _)) if ty == DbType::JSONB => return Err(format!("{construct} could not convert type jsonb to json")),
            Some((f, ..)) => {
                use crate::core::rql::set_ops::{no_common_type, type_display, type_family};
                let named = |t: &DbType, array: Option<DbType>, name: Option<&'static str>| match (is_array(t), t) {
                    (true, _) => name.map_or_else(|| type_display(array.as_ref().unwrap_or(t)), str::to_string),
                    (_, DbType::DATE | DbType::TIME | DbType::TIMETZ | DbType::TIMESTAMP | DbType::DATETIME) => type_display(t),
                    _ => crate::core::value_codec::pg_input_type_name(t).to_string(),
                };
                return Err(no_common_type(
                    construct,
                    &named(f, array.as_ref().map(|(t, ..)| t.clone()), array.as_ref().and_then(|a| a.2)),
                    &named(&ty, certain_array(e), own_name(e)),
                    (type_family(f, false), type_family(&ty, false)),
                ));
            }
        }
        if array.is_none()
            && let Some(t) = certain_array(e)
            && let DbType::ARRAYOF(code) = t
        {
            array = Some((t, code, own_name(e)));
        }
    }
    if let Some(target) = read_as {
        if let Some(refusal) = literals.iter().find_map(|bytes| unreadable_literal(&target, bytes)) {
            return Err(refusal);
        }
    }
    Ok(())
}

/// A branch's value converted to the type the whole expression resolved to,
/// so the payload is what the row description announced. Only for an
/// all-number resolution, where the conversion is a widening (or a literal
/// read as a number); a value that cannot be converted fails the statement
/// rather than going out under the wrong type.
/// A branch's value as the common type's: a `timestamp` among `timestamptz`
/// branches is the instant it names in the session's zone.
fn in_zone_of(whole: &Expr, branch: &Expr, value: Value) -> Result<Value, String> {
    let zone = crate::core::session_zone::current();
    if zone.is_utc() { Ok(value) } else { crate::core::rql::zoned::branch(value, branch, whole, zone) }
}

fn to_common_type(expr: &Expr, value: Value) -> Result<Value, String> {
    if value.is_null() {
        return Ok(value);
    }
    let (target, numeric) = match expr {
        Expr::Coalesce(args) | Expr::Least(args) | Expr::Greatest(args) => common_type(args.iter()),
        Expr::NullIf(lhs, _) => common_type(std::iter::once(&**lhs)),
        Expr::Case { whens, otherwise } => common_type(
            whens
                .iter()
                .map(|(_, e)| e)
                .chain(otherwise.iter().map(|b| b.as_ref())),
        ),
        Expr::ByKey(values) => common_type(std::iter::once(values.sample())),
        _ => return Ok(value),
    };
    if target == DbType::JSONTEXT
        && let Value::Data { bytes, db_type: DbType::STRING } = value
    {
        return Ok(Value::Data { bytes, db_type: DbType::JSONTEXT });
    }
    if !numeric || value.db_type() == Some(&target) {
        return Ok(value);
    }
    let from = value.db_type().cloned();
    match cast(value, &target)? {
        converted @ Value::Data { .. } if converted.db_type() == Some(&target) => Ok(converted),
        _ => Err(format!(
            "a {} branch cannot be read as the {} the expression resolves to",
            from.map(|t| t.to_string()).unwrap_or_default(),
            target
        )),
    }
}

/// Evaluates one comparison against a row.
pub fn eval_condition(
    condition: &Condition,
    row: &Row,
    schema: &[SchemaField],
) -> Result<bool, String> {
    crate::core::stack_limit::check()?;
    // A comparison with NULL is unknown, which is not true.
    Ok(eval_condition_3vl(condition, row, schema)? == Some(true))
}

/// [`eval_condition`] with SQL's three values: `None` is UNKNOWN, what a
/// comparison with NULL gives. A null test or a truth test is never UNKNOWN.
pub fn eval_condition_3vl(
    condition: &Condition,
    row: &Row,
    schema: &[SchemaField],
) -> Result<Option<bool>, String> {
    crate::core::stack_limit::check()?;
    // A NUMERIC with more places than the engine's, compared exactly: read
    // through the engine it was refused for the places past nine, so `CASE
    // WHEN a > 1` failed on a NUMERIC(20,12) value with digits there.
    if let (Some(right), true) = (&condition.right, matches!(condition.cmp, Cmp::Eq | Cmp::Ne | Cmp::Lt | Cmp::Le | Cmp::Gt | Cmp::Ge)) {
        if *condition.wide.0.get_or_init(|| {
            reads_wide_decimal(&condition.left, schema)
                || reads_wide_decimal(right, schema)
                || numeric_product_or_quotient(&condition.left)
                || numeric_product_or_quotient(right)
        }) {
            // A wide NUMERIC against a float, as PostgreSQL compares
            // `numeric` with `float8`: the NUMERIC's nearest double, from its
            // exact digits. Read through the engine it was refused for the
            // places past nine (`p < f8` over a NUMERIC(20,18)).
            let float_side = |e: &Expr| matches!(static_type(e), DbType::F64 | DbType::F32);
            if float_side(&condition.left) != float_side(right) {
                let (exact, float, flipped) =
                    if float_side(right) { (&*condition.left, &**right, false) } else { (&**right, &*condition.left, true) };
                if let Some(n) = pg_numeric(exact, row, schema)? {
                    let Some(n) = n else { return Ok(None) };
                    let f = eval(float, row, schema)?;
                    if f.is_null() {
                        return Ok(None);
                    }
                    let Some(f) = as_f64(&f) else {
                        return Err("a float could not be read".to_string());
                    };
                    let d: f64 = n.to_text().parse().map_err(|_| "a numeric could not be read".to_string())?;
                    let ordering = crate::core::processor::concurrent_processor::pg_float_cmp(d, f);
                    let ordering = if flipped { ordering.reverse() } else { ordering };
                    return Ok(Some(match condition.cmp {
                        Cmp::Eq => ordering.is_eq(),
                        Cmp::Ne => !ordering.is_eq(),
                        Cmp::Lt => ordering.is_lt(),
                        Cmp::Le => ordering.is_le(),
                        Cmp::Gt => ordering.is_gt(),
                        _ => ordering.is_ge(),
                    }));
                }
            }
            // PostgreSQL's values, exactly: through the engine a product or
            // quotient was cut to nine places, so `CASE WHEN x * y > 0` was
            // false for 0.00001 * 0.00001.
            if let (Some(a), Some(b)) = (pg_numeric(&condition.left, row, schema)?, pg_numeric(right, row, schema)?) {
                let (Some(a), Some(b)) = (a, b) else { return Ok(None) };
                let ordering = a.cmp_value(&b);
                return Ok(Some(match condition.cmp {
                    Cmp::Eq => ordering.is_eq(),
                    Cmp::Ne => !ordering.is_eq(),
                    Cmp::Lt => ordering.is_lt(),
                    Cmp::Le => ordering.is_le(),
                    Cmp::Gt => ordering.is_gt(),
                    _ => ordering.is_ge(),
                }));
            }
            if let (Some(a), Some(b)) =
                (exact_numeric_or_engine(&condition.left, row, schema, 30)?, exact_numeric_or_engine(right, row, schema, 30)?)
            {
                let (Some(a), Some(b)) = (a, b) else { return Ok(None) };
                if let Some((x, y, e)) = ExactNumber::aligned(a, b) {
                    // A float-carried literal is within its bound of the
                    // number written; the order is certain when the two are
                    // further apart than both bounds.
                    let bound = a.err + b.err;
                    let apart = x.checked_sub(y).map_or(0.0, |d| (d as f64).abs() * 10f64.powi(e));
                    if bound == 0.0 || apart > bound * 1.000001 {
                        let ordering = x.cmp(&y);
                        return Ok(Some(match condition.cmp {
                            Cmp::Eq => ordering.is_eq(),
                            Cmp::Ne => !ordering.is_eq(),
                            Cmp::Lt => ordering.is_lt(),
                            Cmp::Le => ordering.is_le(),
                            Cmp::Gt => ordering.is_gt(),
                            _ => ordering.is_ge(),
                        }));
                    }
                }
            }
        }
    }
    // `IS [NOT] NULL` needs no value: a NUMERIC with places past the
    // engine's, which the evaluator refuses to carry, is a value, not NULL
    // (`p < f8` in a select list is answered as a CASE that asks it first).
    let left = match eval(&condition.left, row, schema) {
        Err(e) if matches!(condition.cmp, Cmp::IsNull | Cmp::IsNotNull) && e.contains("cannot carry exactly") => {
            return Ok(Some(condition.cmp == Cmp::IsNotNull));
        }
        other => other?,
    };
    match condition.cmp {
        Cmp::IsNull => return Ok(Some(left.is_null())),
        Cmp::IsNotNull => return Ok(Some(!left.is_null())),
        Cmp::IsTrue | Cmp::IsNotTrue | Cmp::IsFalse | Cmp::IsNotFalse => {
            // Three-valued: `None` is NULL, neither true nor false.
            let truth = match &left {
                Value::Null => None,
                Value::Data {
                    bytes,
                    db_type: DbType::BOOL,
                } => Some(bytes.first().copied().unwrap_or(0) != 0),
                Value::Data { db_type, .. } => {
                    return Err(format!(
                        "argument of IS TRUE/FALSE must be type boolean, not {}",
                        db_type
                    ));
                }
            };
            return Ok(Some(match condition.cmp {
                Cmp::IsTrue => truth == Some(true),
                Cmp::IsNotTrue => truth != Some(true),
                Cmp::IsFalse => truth == Some(false),
                _ => truth != Some(false),
            }));
        }
        _ => {}
    }
    let right = match &condition.right {
        Some(e) => eval(e, row, schema)?,
        None => return Err("comparison has no right-hand side".to_string()),
    };
    // A comparison with NULL is unknown.
    if left.is_null() || right.is_null() {
        return Ok(None);
    }
    let zone = crate::core::session_zone::current();
    let (left, right) = match &condition.right {
        Some(e) if !zone.is_utc() => crate::core::rql::zoned::align(left, &condition.left, right, e, zone)?,
        _ => (left, right),
    };
    // Read both sides as the same type before ordering them.
    //
    // `compare` reads the right-hand bytes *as the left-hand type*, which is
    // right when both sides are the same type and silently wrong when they are
    // not. A literal written in SQL is text: `COALESCE(a.x, b.y) > '2024-01-15
    // 00:00:00'` puts nineteen ASCII bytes against a timestamp, and reading
    // those as an eight-byte timestamp compares two unrelated numbers. It does
    // not error — it produces an ordering nobody asked for, and in practice
    // every row failed the test. A join whose rows all matched returned the
    // empty set, with nothing anywhere reporting why.
    //
    // Only the text side is converted, and only when the two disagree: the
    // column's type is what the comparison should be carried out in, exactly
    // as a single-table predicate does through the tokenizer. A literal that
    // cannot be read as the column's type is left alone rather than guessed
    // at, which keeps the previous behaviour for anything this cannot vouch
    // for.
    let right = match (&left, &right) {
        (Value::Data { db_type: lt, .. }, Value::Data { db_type: rt, .. })
            if lt != rt && *rt == DbType::STRING =>
        {
            coerce_to(right, lt)
        }
        _ => right,
    };
    let Some(ordering) = compare(&left, &right) else {
        return Ok(Some(false));
    };
    Ok(Some(match condition.cmp {
        Cmp::Eq => ordering.is_eq(),
        Cmp::Ne => !ordering.is_eq(),
        Cmp::Lt => ordering.is_lt(),
        Cmp::Le => ordering.is_le(),
        Cmp::Gt => ordering.is_gt(),
        Cmp::Ge => ordering.is_ge(),
        Cmp::IsNull
        | Cmp::IsNotNull
        | Cmp::IsTrue
        | Cmp::IsNotTrue
        | Cmp::IsFalse
        | Cmp::IsNotFalse => unreachable!("handled above"),
    }))
}

/// Converts a value to another type, or says it cannot.
/// Re-encodes a computed value as the type it is advertised as.
///
/// `eval` does integer arithmetic in `i64` and floating point in `f64`, so a
/// result whose declared type is narrower — `int4` for `counter - 1` on an
/// `int4` column — carries more bytes than the description promises. A client
/// decodes by the description, so the two have to agree: eight bytes under an
/// `int4` OID is not a wrong number, it is an unreadable one. Falls back to the
/// value unchanged when it cannot be re-encoded, which keeps a conversion
/// failure from turning into a lost value.
/// [`coerce_to`], for callers outside this module.
pub fn coerce_to_public(value: Value, target: &DbType) -> Value {
    coerce_to(value, target)
}

pub(crate) fn coerce_to(value: Value, target: &DbType) -> Value {
    if matches!(value, Value::Null) {
        return Value::Null;
    }
    let original = value.clone();
    match cast(value, target) {
        Ok(converted) => converted,
        Err(_) => original,
    }
}

pub fn cast(value: Value, target: &DbType) -> Result<Value, String> {
    let Value::Data { bytes, db_type } = value else {
        return Ok(Value::Null);
    };
    // To `cidr`: an address as its network, the bits right of the netmask
    // cleared (`inet::cidr`); text read as `cidr_in` reads it, refused with
    // such bits set. A `cidr` value is tagged `CIDR` and holds the bytes an
    // `inet` would (`value_codec::cidr_of_inet`).
    if *target == DbType::CIDR && db_type != DbType::CIDR {
        return match db_type {
            DbType::INET => crate::core::value_codec::cidr_of_inet(&bytes)
                .map(|b| Value::Data { bytes: b.to_vec(), db_type: DbType::CIDR })
                .ok_or_else(|| "invalid inet value".to_string()),
            DbType::STRING | DbType::CHAR | DbType::UNKNOWN => {
                let text = String::from_utf8_lossy(&bytes);
                crate::core::value_codec::parse_cidr(&text).map(|b| Value::Data { bytes: b.to_vec(), db_type: DbType::CIDR })
            }
            other => Err(format!(
                "cannot cast type {} to cidr",
                crate::core::value_codec::pg_input_type_name(&other)
            )),
        };
    }
    // From `cidr`: to `inet` the same bytes; to text with its netmask.
    if db_type == DbType::CIDR {
        match target {
            DbType::INET => return Ok(Value::Data { bytes, db_type: DbType::INET }),
            DbType::STRING => {
                let text = crate::core::value_codec::format_cidr(&bytes).ok_or_else(|| "invalid cidr value".to_string())?;
                return Ok(Value::Data { bytes: text.into_bytes(), db_type: DbType::STRING });
            }
            _ => {}
        }
    }
    if db_type == *target {
        return Ok(Value::Data { bytes, db_type });
    }
    // `B'101'::int` is 5, the number its bits are; through its text it was 101.
    if db_type == DbType::BIT && matches!(target, DbType::I32 | DbType::I64) {
        let width = if *target == DbType::I32 { 32 } else { 64 };
        let value = crate::core::pg_types::integer_of_bits(&bytes, width).ok_or_else(|| integer_out_of_range(target))?;
        let bytes = if width == 32 { (value as i32).to_le_bytes().to_vec() } else { value.to_le_bytes().to_vec() };
        return Ok(Value::Data { bytes, db_type: target.clone() });
    }
    // Those two are the only numbers a `bit` is cast to, and a `bit varying`
    // has none: its digits were read as a decimal number.
    if matches!(db_type, DbType::BIT | DbType::VARBIT)
        && matches!(
            target,
            DbType::I16 | DbType::I32 | DbType::I64 | DbType::DECIMAL | DbType::F32 | DbType::F64 | DbType::BOOL
        )
    {
        let name = crate::core::value_codec::pg_input_type_name;
        return Err(format!("cannot cast type {} to {}", name(&db_type), name(target)));
    }
    // An infinite date is an infinite timestamp, and the other way round.
    if matches!(target, DbType::DATE | DbType::DATETIME | DbType::TIMESTAMP)
        && let Some(last) = crate::core::date_input::infinity_of(&db_type, &bytes)
        && let Some(value) = crate::core::date_input::infinite_value(target, last)
    {
        let db_type = if *target == DbType::DATE { DbType::DATE } else { DbType::DATETIME };
        return Ok(Value::Data { bytes: value, db_type });
    }
    // An interval as a time of day: its clock, whole days dropped.
    if *target == DbType::TIME && db_type == DbType::INTERVAL {
        let span = crate::core::pg_types::decode_interval(&bytes).ok_or("an interval could not be read")?;
        if span.infinity().is_some() {
            return Err("cannot convert infinite interval to time".to_string());
        }
        return Ok(Value::Data { bytes: span.micros.rem_euclid(DAY_US).to_be_bytes().to_vec(), db_type: DbType::TIME });
    }
    // Between `vector`, `halfvec` and `real[]`: the numbers, re-stored at
    // the target's width (a value past a half's range is that error).
    let vectors = |t: &DbType| matches!(t, DbType::VECTOR | DbType::HALFVEC | DbType::SPARSEVEC);
    if vectors(target) && (vectors(&db_type) || db_type == DbType::ARRAY) {
        // To `sparsevec` from a sparse value of another width is not a
        // conversion PostgreSQL has either: it goes through the numbers.
        let numbers = crate::core::rql::pg_functions::vector_of(&Value::Data { bytes, db_type })?;
        let bytes = if *target == DbType::SPARSEVEC {
            crate::core::vector::Sparse::from_dense(&numbers)?.encode()
        } else if *target == DbType::HALFVEC {
            crate::core::vector::encode_half(&numbers)?
        } else {
            crate::core::vector::encode(&numbers).ok_or("a vector cannot be empty")?
        };
        return Ok(Value::Data { bytes, db_type: target.clone() });
    }
    // To `tsvector`: text read as `tsvector_in` reads it (a vector made
    // by `to_tsvector` is already its canonical text); from one, its text.
    if *target == DbType::TSVECTOR {
        return match db_type {
            DbType::STRING | DbType::CHAR | DbType::UNKNOWN => {
                let text = String::from_utf8_lossy(&bytes);
                Ok(Value::Data {
                    bytes: crate::core::text_search::canonical_tsvector(&text)?.into_bytes(),
                    db_type: DbType::TSVECTOR,
                })
            }
            other => Err(format!(
                "cannot cast type {} to tsvector",
                crate::core::value_codec::pg_input_type_name(&other)
            )),
        };
    }
    if db_type == DbType::TSVECTOR {
        return match target {
            DbType::STRING => Ok(Value::Data { bytes, db_type: DbType::STRING }),
            other => Err(format!(
                "cannot cast type tsvector to {}",
                crate::core::value_codec::pg_input_type_name(other)
            )),
        };
    }
    // A record: its text, or read back from the text the engine holds one as
    // (`records::held`). Any other type is none of its fields'.
    if *target == DbType::RECORD {
        return match db_type {
            DbType::STRING | DbType::UNKNOWN => crate::core::rql::records::read_held(&String::from_utf8_lossy(&bytes))
                .map(|bytes| Value::Data { bytes, db_type: DbType::RECORD })
                .ok_or_else(|| "input of anonymous composite types is not implemented".to_string()),
            other => Err(format!("cannot cast type {} to record", crate::core::value_codec::pg_input_type_name(&other))),
        };
    }
    if db_type == DbType::RECORD {
        return match target {
            DbType::STRING => Ok(Value::Data { bytes: crate::core::rql::records::text(&bytes)?.into_bytes(), db_type: DbType::STRING }),
            other => Err(format!("cannot cast type record to {}", crate::core::value_codec::pg_input_type_name(other))),
        };
    }
    // To `json`: text checked to be one document and kept as written; a
    // `jsonb` document as its text. A value travels as the `STRING` a `json`
    // column stores (`yields_json_text` says what the expression is).
    if *target == DbType::JSONTEXT {
        return match db_type {
            DbType::STRING | DbType::CHAR | DbType::JSON => {
                let text = String::from_utf8_lossy(&bytes).into_owned();
                crate::core::value_codec::check_json_text(&text)?;
                Ok(Value::Data { bytes: text.into_bytes(), db_type: DbType::STRING })
            }
            DbType::JSONB => Ok(Value::Data {
                bytes: {
                    let mut out = Vec::with_capacity(bytes.len());
                    crate::core::jsonb::render_text_into(&bytes, &mut out)?;
                    out
                },
                db_type: DbType::STRING,
            }),
            other => Err(format!(
                "cannot cast type {} to json",
                crate::core::value_codec::pg_input_type_name(&other)
            )),
        };
    }
    // To a `timestamp` (without time zone): text is read with its zone
    // discarded; any other value is the `timestamptz` cast, the same
    // microseconds (the session is UTC). Either way the value is the
    // `DATETIME` it is stored as; the expression says which type it is
    // (`yields_timestamp`).
    if *target == DbType::TIMESTAMP {
        if matches!(db_type, DbType::STRING | DbType::CHAR) {
            let text = String::from_utf8_lossy(&bytes).to_string();
            return crate::core::value_codec::encode_literal(&DbType::TIMESTAMP, text.trim())
                .map(|bytes| Value::Data { bytes, db_type: DbType::DATETIME })
                .ok_or_else(|| crate::core::value_codec::refusal_message(&DbType::TIMESTAMP, text.trim()));
        }
        // A date's midnight is a wall clock, whatever the session's zone.
        return crate::core::session_zone::in_utc(|| cast(Value::Data { bytes, db_type }, &DbType::DATETIME));
    }

    // Text in, typed out: the literal is re-read as the target type. The
    // numeric and boolean targets are parsed here — `encode_literal` covers
    // only the specialty types (UUID, timestamps, decimals, documents), so
    // `'42'::int` used to be refused as unreadable. Parsing with the target's
    // own width also makes an out-of-range literal an error rather than a
    // silent wrap.
    if db_type == DbType::STRING {
        let text = String::from_utf8_lossy(&bytes).to_string();
        let trimmed = text.trim();
        // Text reaching an integer target is read by PostgreSQL's integer
        // input, which has no fraction: `'1.5'::int` is 22P02, as is
        // `(doc->>'k')::int` over a "1.5". It rounded, so a filter on such a
        // cast silently matched rows PostgreSQL refuses to compare. (A
        // NUMERIC or float source rounds; it does not come through here.)
        fn int_bytes<const N: usize>(
            text: &str,
            min: i128,
            max: i128,
            encode: impl Fn(i128) -> [u8; N],
        ) -> Option<Vec<u8>> {
            let v = pg_integer_text(text)?;
            (min..=max).contains(&v).then(|| encode(v).to_vec())
        }
        let parsed: Option<Vec<u8>> = match target {
            DbType::I8 => int_bytes(trimmed, i8::MIN as i128, i8::MAX as i128, |v| {
                (v as i8).to_le_bytes()
            }),
            DbType::I16 => int_bytes(trimmed, i16::MIN as i128, i16::MAX as i128, |v| {
                (v as i16).to_le_bytes()
            }),
            DbType::I32 => int_bytes(trimmed, i32::MIN as i128, i32::MAX as i128, |v| {
                (v as i32).to_le_bytes()
            }),
            DbType::I64 => int_bytes(trimmed, i64::MIN as i128, i64::MAX as i128, |v| {
                (v as i64).to_le_bytes()
            }),
            DbType::U8 => int_bytes(trimmed, 0, u8::MAX as i128, |v| (v as u8).to_le_bytes()),
            DbType::U16 => int_bytes(trimmed, 0, u16::MAX as i128, |v| (v as u16).to_le_bytes()),
            DbType::U32 => int_bytes(trimmed, 0, u32::MAX as i128, |v| (v as u32).to_le_bytes()),
            DbType::U64 => int_bytes(trimmed, 0, u64::MAX as i128, |v| (v as u64).to_le_bytes()),
            DbType::F32 => crate::core::value_codec::parse_float4(trimmed).map(|v| v.to_le_bytes().to_vec()),
            DbType::F64 => crate::core::value_codec::parse_float8(trimmed).map(|v| v.to_le_bytes().to_vec()),
            DbType::BOOL => crate::core::value_codec::parse_bool(trimmed).map(|b| vec![u8::from(b)]),
            _ => crate::core::value_codec::encode_literal(target, &text),
        };
        return match parsed {
            Some(encoded) => Ok(Value::Data {
                bytes: encoded,
                db_type: target.clone(),
            }),
            // A number a NUMERIC cannot hold (36 integer digits lifted to the
            // engine's nine places) is an overflow, 22003, not an internal
            // error: PostgreSQL's numeric_value_out_of_range.
            None if *target == DbType::DECIMAL && trimmed.parse::<f64>().is_ok_and(f64::is_finite) => {
                Err(crate::core::value_codec::refusal_message(target, trimmed))
            }
            // A number past a float's range: `"1e400" is out of range for
            // type double precision`, 22003. It was infinity.
            None if matches!(target, DbType::F32 | DbType::F64) && trimmed.parse::<f64>().is_ok() => {
                Err(crate::core::value_codec::refusal_message(target, trimmed))
            }
            // In PostgreSQL's words, so the SQLSTATE is the input function's
            // (22P02 for most): "'x' cannot be read as I32" was XX000, and
            // `sum(t::int)` over a 'x' answered XX000 where PostgreSQL
            // answers 22P02.
            None => Err(crate::core::value_codec::refusal_message(target, &text)),
        };
    }

    // Typed in, text out.
    // A boolean's text is 'true' or 'false' (PostgreSQL's `booltext`). It
    // rendered as its SQL literal, '1' or '0', so `f::text = 'true'` matched
    // nothing and every `bool::text` in a select list sent a digit.
    if *target == DbType::STRING && db_type == DbType::BOOL {
        return Ok(Value::Data { bytes: bool_text(&bytes).as_bytes().to_vec(), db_type: DbType::STRING });
    }
    // An address cast to text carries its netmask, a single host's too, though
    // an `inet` prints without it (PostgreSQL's `network_show`).
    if *target == DbType::STRING && db_type == DbType::INET {
        if let Some(text) = crate::core::value_codec::format_cidr(&bytes) {
            return Ok(Value::Data { bytes: text.into_bytes(), db_type: DbType::STRING });
        }
    }
    if *target == DbType::STRING {
        let rendered = crate::core::rql::subquery::value_to_literal(&db_type, &bytes)
            .ok_or_else(|| format!("{:?} cannot be rendered as text", db_type))?;
        let unquoted = crate::core::value_codec::unquote_sql(&rendered).to_string();
        // A `DATETIME` is a `timestamptz`, whose text carries its offset, as
        // PostgreSQL shows it (`… 08:00:00+00`), in the session's zone. A
        // `timestamp` column's value is shown bare by the caller that knows
        // it is one ([`local_timestamp_text`]).
        let unquoted = match <[u8; 8]>::try_from(bytes.as_slice()) {
            Ok(raw) if db_type == DbType::DATETIME => crate::core::value_codec::show_timestamptz_us(i64::from_le_bytes(raw)),
            _ => unquoted,
        };
        return Ok(Value::Data {
            bytes: unquoted.into_bytes(),
            db_type: DbType::STRING,
        });
    }

    // A float to an integer rounds ties to even, as PostgreSQL's `rint`
    // does. It must not reach the text path at the end, which re-reads the
    // rendered value with `numeric`'s half-away-from-zero rounding.
    if matches!(db_type, DbType::F32 | DbType::F64)
        && matches!(
            target,
            DbType::I8 | DbType::I16 | DbType::I32 | DbType::I64 | DbType::U8 | DbType::U16 | DbType::U32 | DbType::U64
        )
    {
        return to_integer_column(Value::Data { bytes, db_type }, target);
    }

    // A `real` to `double precision` is the same number, widened exactly, as
    // PostgreSQL's `float4_float8`: `0.1::real::float8` is
    // 0.10000000149011612. Through its text (below) it became the double
    // nearest 0.1, another number, so a REAL stored into a FLOAT8 column did
    // not equal that REAL compared against it.
    if db_type == DbType::F32 && *target == DbType::F64 {
        if let Ok(b) = <[u8; 4]>::try_from(bytes.as_slice()) {
            return Ok(Value::Data { bytes: f64::from(f32::from_le_bytes(b)).to_le_bytes().to_vec(), db_type: DbType::F64 });
        }
    }

    // Between numeric widths.
    let value = Value::Data {
        bytes,
        db_type: db_type.clone(),
    };
    // An integer to a boolean: zero is false, anything else true, as
    // PostgreSQL casts one (`5::boolean` is true) and as SQL Server makes a
    // bit. Through its text below, only 0 and 1 were values ("invalid input
    // syntax for type boolean: \"5\"").
    if *target == DbType::BOOL
        && matches!(
            db_type,
            DbType::I8 | DbType::I16 | DbType::I32 | DbType::I64 | DbType::U8 | DbType::U16 | DbType::U32 | DbType::U64
        )
    {
        if let Some(n) = as_i64(&value) {
            return Ok(Value::Data { bytes: vec![u8::from(n != 0)], db_type: DbType::BOOL });
        }
    }
    if let Some(n) = as_i64(&value) {
        // A narrowing that does not fit is PostgreSQL's `integer out of range`,
        // never the low bytes: `3000000000::bigint::int` was -1294967296.
        let fits = |ok: bool| -> Result<(), String> {
            if ok { Ok(()) } else { Err(integer_out_of_range(target)) }
        };
        match target {
            DbType::I8 => fits(i8::try_from(n).is_ok())?,
            DbType::I16 => fits(i16::try_from(n).is_ok())?,
            DbType::I32 => fits(i32::try_from(n).is_ok())?,
            DbType::U8 => fits(u8::try_from(n).is_ok())?,
            DbType::U16 => fits(u16::try_from(n).is_ok())?,
            DbType::U32 => fits(u32::try_from(n).is_ok())?,
            DbType::U64 => fits(n >= 0)?,
            _ => {}
        }
        let encoded = match target {
            DbType::I8 => Some((n as i8).to_le_bytes().to_vec()),
            DbType::I16 => Some((n as i16).to_le_bytes().to_vec()),
            DbType::I32 => Some((n as i32).to_le_bytes().to_vec()),
            DbType::I64 => Some(n.to_le_bytes().to_vec()),
            DbType::U8 => Some((n as u8).to_le_bytes().to_vec()),
            DbType::U16 => Some((n as u16).to_le_bytes().to_vec()),
            DbType::U32 => Some((n as u32).to_le_bytes().to_vec()),
            DbType::U64 => Some((n as u64).to_le_bytes().to_vec()),
            DbType::F32 => Some((n as f32).to_le_bytes().to_vec()),
            DbType::F64 => Some((n as f64).to_le_bytes().to_vec()),
            // A target this table does not cover — `NUMERIC` above all — is
            // **not** an error: it falls through to the text rendering below,
            // which reads an integer back as a decimal perfectly well.
            //
            // Returning an error here made `CAST(n AS NUMERIC)` fail, and an
            // aggregate over it then swallowed that failure as a NULL and
            // reported the sum as **0** — a plausible number, on a chart, that
            // nobody would question.
            _ => None,
        };
        if let Some(encoded) = encoded {
            return Ok(Value::Data {
                bytes: encoded,
                db_type: target.clone(),
            });
        }
    }

    // Everything else goes through text: rendered, then re-read as the
    // target. This is what carries `AVG(x)::real` — a DECIMAL or float source
    // reaching a numeric target — without a per-pair conversion table. The
    // STRING source case is handled above, so the recursion terminates.
    if let Value::Data { bytes, .. } = &value {
        if let Some(rendered) = crate::core::rql::subquery::value_to_literal(&db_type, bytes) {
            let unquoted = crate::core::value_codec::unquote_sql(&rendered).to_string();
            // PostgreSQL casts no number to a date. The digits of one are a
            // date only as text: `2024.183` is a day of 2024 there. MySQL and
            // SQL Server do cast one.
            if !crate::core::statement_clock::front_end()
                && (crate::core::value_codec::number_for_a_date(target, &unquoted)
                    || (*target == DbType::DATE
                        && matches!(
                            db_type,
                            DbType::I8 | DbType::I16 | DbType::I32 | DbType::I64 | DbType::U8 | DbType::U16 | DbType::U32 | DbType::U64
                                | DbType::F32 | DbType::F64 | DbType::DECIMAL
                        )))
            {
                let name = crate::core::value_codec::pg_input_type_name;
                return Err(format!("cannot cast type {} to {}", name(&db_type), name(target)));
            }
            // A number into an integer rounds half away from zero, as
            // PostgreSQL's `numeric_int4` does (`2.5::int` is 3, and so is a
            // jsonb `2.5`). Only text is read by the integer input, which has
            // no fraction; a number's own text must not be.
            if let Some(range) = integer_range(target) {
                if let Some(n) = crate::core::rql::pg_numeric::parse_text(unquoted.trim()) {
                    let whole = n.round_to(0).ok_or_else(|| integer_out_of_range(target))?;
                    if !range.contains(&whole.m) {
                        return Err(integer_out_of_range(target));
                    }
                    return cast(Value::Data { bytes: (whole.m as i64).to_le_bytes().to_vec(), db_type: DbType::I64 }, target);
                }
            }
            return cast(
                Value::Data {
                    bytes: unquoted.into_bytes(),
                    db_type: DbType::STRING,
                },
                target,
            );
        }
    }

    Err(format!(
        "cast from {:?} to {:?} is not supported yet",
        db_type, target
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::core::row::row::Column;
    use crate::memory_pool::MEMORY_POOL;

    /// Typing an expression is linear in its size: each operand of `+` or
    /// `||` is typed once. It was asked again in each of the arm's tests, so
    /// the cost grew exponentially with nesting (TPC-H Q1 spent 68% of its
    /// time here at depth three). Forty deep would not finish that way.
    #[test]
    fn typing_a_deep_expression_is_linear() {
        let schema = vec![field("n", DbType::I32, 0), field("s", DbType::STRING, 1)];
        let sum = (0..40).fold("n".to_string(), |acc, i| format!("({acc} * (1 - n) + {i})"));
        let started = std::time::Instant::now();
        assert_eq!(static_type(&parse(&sum, &schema).unwrap()), DbType::I32);
        let text = (0..40).fold("s".to_string(), |acc, _| format!("({acc} || s)"));
        assert_eq!(static_type(&parse(&text, &schema).unwrap()), DbType::STRING);
        assert!(started.elapsed() < std::time::Duration::from_secs(5), "{:?}", started.elapsed());
    }

    /// What `mssql::translate` writes to cut a value of no known type: every
    /// digit of a bigint is kept, and a NULL of no type is taken.
    #[test]
    fn a_number_is_cut_through_its_text() {
        let schema = vec![field("n", DbType::I32, 0)];
        let cut = |value: &str| {
            let text = format!("CAST(trunc(CAST(replace(replace(CAST(({value}) AS text), 'true', '1'), 'false', '0') AS numeric)) AS bigint)");
            as_i64(&eval(&parse(&text, &schema).unwrap(), &Row::default(), &[]).unwrap())
        };
        for (value, want) in [
            ("5::numeric / 2", Some(2)),
            ("(-5)::numeric / 2", Some(-2)),
            ("'7'::float8 / 2", Some(3)),
            ("'2.9999999999999996'::float8", Some(2)),
            ("'7'::float8 / 3", Some(2)),
            ("'-2'::float8 / 3", Some(0)),
            ("'1e15'::float8", Some(1_000_000_000_000_000)),
            ("9007199254740993", Some(9_007_199_254_740_993)),
            ("'7'", Some(7)),
            ("true", Some(1)),
            ("NULL", None),
        ] {
            assert_eq!(cut(value), want, "{value}");
        }
        // Of a type it does not know the translator asks: a text that holds
        // a fraction is refused, not cut.
        let asked = |value: &str| {
            let text = format!(
                "CAST(CASE WHEN pg_typeof({value}) IN ('numeric', 'real', 'double precision', 'boolean') THEN \
                 CAST(trunc(CAST(replace(replace(CAST(({value}) AS text), 'true', '1'), 'false', '0') AS numeric)) AS bigint) \
                 ELSE CAST(CAST(({value}) AS text) AS bigint) END AS bigint)"
            );
            parse(&text, &schema).and_then(|e| eval(&e, &Row::default(), &[])).map(|v| as_i64(&v))
        };
        for (value, want) in [
            ("5::numeric / 2", Some(2)),
            ("'-7'::float8 / 2", Some(-3)),
            ("9007199254740993", Some(9_007_199_254_740_993)),
            ("'7'::text", Some(7)),
            ("true", Some(1)),
            ("NULL", None),
        ] {
            assert_eq!(asked(value), Ok(want), "{value}");
        }
        for value in ["'2.7'::text", "'true'::text"] {
            assert!(asked(value).is_err(), "{value}");
        }
    }

    /// A chain read in one pass is the tree that splitting it operator by
    /// operator makes: written with its grouping in parentheses, it is split
    /// so.
    #[test]
    fn a_long_chain_is_the_tree_it_was() {
        let schema = vec![
            field("n", DbType::I32, 0),
            field("s", DbType::STRING, 1),
            field("d", DbType::DECIMAL, 2),
            field("t", DbType::DATETIME, 3),
            field("doc", DbType::JSONB, 4),
        ];
        let grouped = |first: &str, links: &[String]| {
            links.iter().fold(first.to_string(), |made, link| format!("({made}{link})"))
        };
        let cases: Vec<(&str, Vec<&str>)> = vec![
            ("n", vec![" + 1", "-2", " + n * 3 / 2", " - -4", " + (n - 1)", "+ 1e-3", " - length(s || 'a+b')"]),
            ("n", vec![" * 2", "/3", " % (n + 7)", " * -n", " * 2 ^ 2"]),
            ("d", vec![" + 1.50", " - '2'", " + n", " - CASE WHEN n > 1 THEN n + 1 ELSE 2 - n END"]),
            ("1.5", vec![" + 2.25", " - 1e15", " + 0.000000000001"]),
            ("'3'", vec![" + n", " + '4'"]),
            ("t", vec![" + interval '1 day'", " - interval '2 hours'"]),
            ("doc", vec![" - 'a'", " - 'b+c'"]),
            ("doc->>'k'", vec![" || 'a'", "||n + 1", " || (s || '||')", " || \"s\"", " || n::text"]),
            ("1 & 3", vec![" || 'x'", " || s"]),
            ("'a' || doc->>'k'", vec![" || 'x'", " || s"]),
            ("ARRAY[1]", vec![" || ARRAY[2, 3]", " || 4"]),
            ("CASE WHEN n = 1 THEN 'a' || s ELSE 'b' END", vec![" || CASE WHEN n = 2 THEN 'c' END", " || s"]),
        ];
        for (first, parts) in cases {
            let links: Vec<String> = parts.iter().cycle().take(40).map(|p| p.to_string()).collect();
            let text = format!("{first}{}", links.concat());
            assert!(Chain::of(&text).is_some(), "{text}");
            // The parentheses are no part of what an error quotes, and there
            // is none here.
            let tree = |text: &str| format!("{:?}", parse(text, &schema).unwrap());
            assert_eq!(tree(&text), tree(&grouped(first, &links)), "{text}");
        }
        // Not a chain, or not all of one: read step by step as before.
        let bits = format!("n{}", " & 1".repeat(20));
        assert!(Chain::of(&bits).is_none());
        assert!(parse(&bits, &schema).is_ok());
        assert!(Chain::of(&format!("n{} | 2", " + 1".repeat(20))).is_none());
        assert!(Chain::of(&format!("'{}'", " + 1".repeat(20))).is_none());
        assert!(Chain::of("n + 1 + 2").is_none());
        // Of one with an operand missing, what follows the gap is the chain.
        let rest = |text: &str| Chain::of(text).map_or(0, |c| c.links.len());
        for (wrong, links) in [
            (format!("n{} +", " + 1".repeat(20)), 0),
            (format!("|| s{}", " || s".repeat(20)), 20),
            (format!("s || {}", "|| s ".repeat(20)), 20),
        ] {
            assert_eq!(rest(&wrong), links, "{wrong}");
            assert!(parse(&wrong, &schema).is_err(), "{wrong}");
        }
        // The operators after a path over an array are the chain.
        let after = Chain::of(&format!("n + doc #> ARRAY['a']{}", " + 1".repeat(20))).unwrap();
        assert_eq!(after.links.len(), 20);
    }

    /// Reading and running a chain takes time by its length: these took
    /// minutes when each operator read all before it again.
    #[test]
    fn a_long_chain_is_read_and_run_in_one_pass() {
        let schema = vec![field("n", DbType::I32, 0), field("s", DbType::STRING, 1), field("d", DbType::DECIMAL, 2)];
        let nothing = Row { position: 0, length: 0, columns: Default::default() };
        let done = std::thread::Builder::new().stack_size(256 << 20).spawn(move || {
            let started = std::time::Instant::now();
            const LINKS: usize = 5000;
            for (first, link) in [("n", "+abs(n)"), ("n", "-1"), ("d", "-1"), ("'a'", "||'b'"), ("s", "||upper('b')")] {
                let text = format!("{first}{}", link.repeat(LINKS));
                let read = parse(&text, &schema).unwrap();
                static_type(&read);
                if first == "'a'" {
                    for _ in 0..50 {
                        let Value::Data { bytes, .. } = eval(&read, &nothing, &schema).unwrap() else { panic!("no text") };
                        assert_eq!(bytes.len(), LINKS + 1);
                    }
                }
            }
            started.elapsed()
        });
        let took = done.unwrap().join().unwrap();
        assert!(took < std::time::Duration::from_secs(20), "{took:?}");
    }

    /// Each link of a chain of `||` goes by the types of its own two sides.
    #[test]
    fn a_concatenation_chain_answers_from_the_left() {
        let nothing = Row { position: 0, length: 0, columns: Default::default() };
        let text = |sql: &str| as_text(&eval(&parse(sql, &[]).unwrap(), &nothing, &[]).unwrap());
        assert_eq!(text("'a' || 1 || TRUE || 2.50 || 'b'"), "a1true2.50b");
        assert_eq!(text("'{\"a\":1}'::jsonb || '{\"b\":2}' || '{\"a\":3}'"), text("'{\"a\":3,\"b\":2}'::jsonb"));
        assert!(eval(&parse("'a' || NULL || 'b'", &[]).unwrap(), &nothing, &[]).unwrap().is_null());
        for sql in ["1.50 + 1 - 2 * 3", "7 / 2 + 1.5 - 1", "7 - 1 - 2 + 0.25"] {
            let made = parse(sql, &[]).unwrap();
            let whole = pg_numeric(&made, &nothing, &[]).unwrap().unwrap().unwrap().to_text();
            let want = match sql {
                "1.50 + 1 - 2 * 3" => "-3.50",
                "7 / 2 + 1.5 - 1" => "3.5",
                _ => "4.25",
            };
            assert_eq!(whole, want, "{sql}");
        }
    }

    /// Each name in [`FUNCTIONS`] reaches the call dispatch: a wrong argument
    /// count or type may be refused, but never as a function this does not
    /// know, which is what a `WHERE` lifting it would then report.
    #[test]
    fn every_listed_function_is_evaluated() {
        let schema = vec![field("s", DbType::STRING, 0)];
        for name in FUNCTIONS {
            for args in ["s", "s, s", "s, s, s", "s, 4"] {
                if let Err(e) = parse(&format!("{name}({args})"), &schema) {
                    assert!(!e.contains("is not supported yet"), "{name}({args}): {e}");
                }
            }
        }
    }

    /// A CASE's own conditions do not make arithmetic around it a predicate
    /// (protocheck cache seed 22): `(x.id - CASE WHEN x.id < 5 THEN a ELSE g
    /// END)` was rewritten as a boolean CASE around itself and refused.
    #[test]
    fn arithmetic_around_a_case_is_not_a_predicate() {
        assert!(!is_predicate("x.id - CASE WHEN x.id < 5 THEN a ELSE g END"));
        assert!(!is_predicate("a + CASE WHEN b <> 1 THEN CASE WHEN c = 2 THEN 1 END ELSE 0 END"));
        assert!(is_predicate("a + CASE WHEN b < 1 THEN 1 END > 3"));
        assert!(is_predicate("a < 1 AND CASE WHEN b = 1 THEN true END"));
        let schema = vec![field("a", DbType::I32, 0), field("g", DbType::I32, 1)];
        assert!(parse("(a - CASE WHEN a < 5 THEN a ELSE g END)", &schema).is_ok());
        assert!(parse("(a + CASE WHEN g IS NULL THEN 1 ELSE g END) * 2", &schema).is_ok());
    }

    fn field(name: &str, ty: DbType, write_order: u64) -> SchemaField {
        SchemaField::new(
            name.to_string(),
            ty.clone(),
            ty.get_size(),
            0,
            write_order,
            false,
        )
    }

    fn column(schema_id: u64, ty: DbType, bytes: &[u8]) -> Column {
        let mut mb = MEMORY_POOL.acquire(bytes.len());
        if !bytes.is_empty() {
            mb.into_slice_mut().copy_from_slice(bytes);
        }
        Column {
            schema_id: crate::core::row::row::schema_id_of(schema_id),
            data: mb,
            column_type: ty,
        }
    }

    /// `v` is I32 at write order 0; `__null_v` is its companion at 1.
    fn schema() -> Vec<SchemaField> {
        vec![
            field("v", DbType::I32, 0),
            field("__null_v", DbType::BOOL, 1),
            field("t", DbType::STRING, 2),
        ]
    }

    fn row_with(v: Option<i32>, t: &str) -> Row {
        let mut columns: crate::core::row::row::RowColumns = SmallVec::new();
        match v {
            Some(n) => {
                columns.push(column(0, DbType::I32, &n.to_le_bytes()));
                columns.push(column(1, DbType::BOOL, &[0u8]));
            }
            None => {
                columns.push(column(0, DbType::I32, &0i32.to_le_bytes()));
                columns.push(column(1, DbType::BOOL, &[1u8]));
            }
        }
        columns.push(column(2, DbType::STRING, t.as_bytes()));
        Row {
            position: 0,
            length: 0,
            columns,
        }
    }

    #[test]
    fn coalesce_keeps_a_present_value_and_falls_back_on_null() {
        let s = schema();
        let e = parse("COALESCE(v, 7)", &s).unwrap();
        // Present: the column wins.
        assert_eq!(
            as_i64(&eval(&e, &row_with(Some(3), ""), &s).unwrap()),
            Some(3)
        );
        // NULL: the fallback wins. The companion flag is what distinguishes
        // this from a stored zero, which is why a bare byte check is not enough.
        assert_eq!(as_i64(&eval(&e, &row_with(None, ""), &s).unwrap()), Some(7));
    }

    #[test]
    fn an_unsupported_expression_is_an_error_not_a_value() {
        let s = schema();
        // The bug this module exists to prevent: an unparsed expression must
        // never become data.
        assert!(parse("SOME_FUNC(v)", &s).is_err());
        // `v + 1` used to belong here, then `v ^ 1`. Both are supported now,
        // so the stand-in is an operator that still is not.
        assert!(parse("v ## 1", &s).is_err());
        assert!(parse("v + ", &s).is_err());
    }

    #[test]
    fn a_literal_is_one_only_when_its_quote_closes_at_the_end() {
        let s = schema();
        // Each begins and ends with a quote, and each was one string literal.
        for text in ["'x' = 'y'", "'a''b' = 'a''b'", "t || 'x' = 'xx'", "'x' LIKE 'x%'"] {
            let parsed = parse(text, &s);
            assert!(
                !matches!(&parsed, Ok(Expr::Literal { .. }))
                    && !matches!(&parsed, Ok(Expr::Concat(_, right)) if matches!(**right, Expr::Literal { .. })),
                "{text} parsed as {parsed:?}"
            );
        }
        // A doubled quote inside one literal does not close it.
        match parse("'it''s'", &s) {
            Ok(Expr::Literal { bytes, .. }) => assert_eq!(bytes, b"it's"),
            other => panic!("'it''s' parsed as {other:?}"),
        }
        assert_eq!(closing_quote("'it''s' = 'x'"), Some(6));
        assert_eq!(closing_quote("'open"), None);
    }

    #[test]
    fn a_timestamp_shifted_past_its_range_is_out_of_range() {
        let s = schema();
        let r = row_with(Some(1), "");
        for text in ["now() - make_interval(secs => 1099511627776)", "now() - make_interval(years => 7000)"] {
            let e = eval(&parse(text, &s).unwrap(), &r, &s).err().expect(text);
            assert_eq!(e.to_string(), "timestamp out of range", "{text}");
        }
        // 4713 BC is still in range.
        assert!(eval(&parse("now() - make_interval(years => 6700)", &s).unwrap(), &r, &s).is_ok());
    }

    #[test]
    fn intervals_offset_a_timestamp_and_stay_a_timestamp() {
        let s = schema();
        let r = row_with(Some(1), "");
        let now = eval(&parse("now()", &s).unwrap(), &r, &s).unwrap();
        let later = eval(
            &parse("now() + make_interval(secs => 120)", &s).unwrap(),
            &r,
            &s,
        )
        .unwrap();

        // The result must still be a DATETIME. Handing a timestamp column a
        // bare integer is what produced "Cannot insert row due to schema
        // mismatch" from a statement that looked fine.
        assert!(matches!(
            later,
            Value::Data {
                db_type: DbType::DATETIME,
                ..
            }
        ));
        let (Some(a), Some(b)) = (as_i64(&now), as_i64(&later)) else {
            panic!("both should decode");
        };
        // 120 seconds in microseconds, allowing for the clock moving between
        // the two evaluations.
        let delta = b - a;
        assert!(
            (119_000_000..=121_000_000).contains(&delta),
            "expected ~120s, got {}us",
            delta
        );
    }

    #[test]
    fn interval_literals_parse_in_both_spellings() {
        use crate::core::pg_types::{Interval, decode_interval};
        let s = schema();
        let r = row_with(Some(1), "");

        // An interval keeps its months, days and microseconds apart, so a day
        // is one *day* rather than 86,400,000,000 microseconds — the two behave
        // differently across a daylight-saving boundary.
        let bytes = |text: &str| match eval(&parse(text, &s).unwrap(), &r, &s).unwrap() {
            Value::Data { bytes, db_type } => {
                assert_eq!(db_type, DbType::INTERVAL, "{}", text);
                bytes
            }
            Value::Null => panic!("{} evaluated to NULL", text),
        };
        assert_eq!(
            decode_interval(&bytes("INTERVAL '1 day'")),
            Some(Interval {
                months: 0,
                days: 1,
                micros: 0
            })
        );
        // Several units in one literal add up rather than the last one winning.
        assert_eq!(
            decode_interval(&bytes("INTERVAL '1 day 6 hours'")),
            Some(Interval {
                months: 0,
                days: 1,
                micros: 6 * 3_600_000_000
            })
        );
        // Subtraction moves backwards.
        let before = eval(&parse("now() - INTERVAL '1 day'", &s).unwrap(), &r, &s).unwrap();
        let now = eval(&parse("now()", &s).unwrap(), &r, &s).unwrap();
        assert!(as_i64(&before).unwrap() < as_i64(&now).unwrap());
    }

    #[test]
    fn concatenation_joins_text_and_is_strict_in_null() {
        let s = schema();
        let present = row_with(Some(7), "abc");
        let absent = row_with(None, "abc");

        let e = parse("t || '-x'", &s).unwrap();
        assert_eq!(as_text(&eval(&e, &present, &s).unwrap()), "abc-x");

        // Numbers render as they print, so a key can be built from one.
        let e = parse("'id=' || v", &s).unwrap();
        assert_eq!(as_text(&eval(&e, &present, &s).unwrap()), "id=7");

        // NULL anywhere makes the whole thing NULL rather than disappearing.
        let e = parse("'id=' || v", &s).unwrap();
        assert!(eval(&e, &absent, &s).unwrap().is_null());

        // Left-associative across three operands.
        let e = parse("'a' || 'b' || 'c'", &s).unwrap();
        assert_eq!(as_text(&eval(&e, &present, &s).unwrap()), "abc");
    }

    #[test]
    fn the_catalog_text_functions_behave_as_postgres_does() {
        let s = schema();
        let r = row_with(Some(1), "x");
        let text = |sql: &str| as_text(&eval(&parse(sql, &s).unwrap(), &r, &s).unwrap());

        assert_eq!(text("current_schema()"), "public");
        // Only what needs quoting is quoted.
        assert_eq!(text("quote_ident('users')"), "users");
        assert_eq!(text("quote_ident('User Table')"), "\"User Table\"");
        assert_eq!(text("replace('a-b-c', '-', '')"), "abc");
        assert_eq!(text("lower('ABC')"), "abc");
        assert_eq!(text("upper('abc')"), "ABC");

        // The composed shape the reindex service uses.
        assert_eq!(
            text("quote_ident('public') || '.' || quote_ident('my table')"),
            "public.\"my table\""
        );
    }

    #[test]
    fn the_strict_text_functions_give_null_for_a_null_argument() {
        // PostgreSQL 17 answers NULL for each, where these used to give ''.
        let s = schema();
        let r = row_with(Some(1), "x");
        for sql in [
            "lower(NULL)",
            "upper(NULL)",
            "quote_ident(NULL)",
            "to_tsvector('english', NULL)",
            "to_tsvector(NULL, 'cat')",
            "to_tsquery('english', NULL)",
            "plainto_tsquery('english', NULL)",
        ] {
            let value = eval(&parse(sql, &s).unwrap(), &r, &s).unwrap();
            assert!(value.is_null(), "{} gave {:?}", sql, as_text(&value));
        }
    }

    #[test]
    fn a_quoted_number_is_accepted_where_a_number_is_expected() {
        // A bound parameter can reach the parser quoted, and PostgreSQL casts
        // it. Refusing it made `make_interval(secs => $3)` fail only over the
        // extended protocol, which is the only way an ORM sends it.
        let s = schema();
        let r = row_with(Some(1), "");
        let e = parse("make_interval(secs => '120')", &s).unwrap();
        let Value::Data { bytes, db_type } = eval(&e, &r, &s).unwrap() else {
            panic!("make_interval gave NULL");
        };
        assert_eq!(db_type, DbType::INTERVAL);
        assert_eq!(crate::core::pg_types::decode_interval(&bytes).map(|i| i.micros), Some(120_000_000));
        assert!(parse("INTERVAL '1 day'", &s).is_ok());
    }

    #[test]
    fn months_and_years_are_kept_as_months_rather_than_flattened() {
        use crate::core::pg_types::{Interval, decode_interval};
        let s = schema();
        let r = row_with(Some(1), "");

        // These used to be refused, because a month expressed as a fixed number
        // of days is wrong for most months and wrong without saying so. They
        // are accepted now that the months are carried as months and applied to
        // the calendar — see `pg_types::shift_timestamp`.
        let bytes = |text: &str| match eval(&parse(text, &s).unwrap(), &r, &s).unwrap() {
            Value::Data { bytes, .. } => bytes,
            Value::Null => panic!("{} evaluated to NULL", text),
        };
        assert_eq!(
            decode_interval(&bytes("INTERVAL '1 month'")),
            Some(Interval {
                months: 1,
                days: 0,
                micros: 0
            })
        );
        assert_eq!(
            decode_interval(&bytes("INTERVAL '1 year'")),
            Some(Interval {
                months: 12,
                days: 0,
                micros: 0
            })
        );

        // A unit that means nothing is still refused rather than guessed at.
        assert!(parse("INTERVAL '5 fortnights'", &s).is_err());
    }

    #[test]
    fn arithmetic_evaluates_and_is_strict_in_null() {
        let s = schema();
        let present = row_with(Some(5), "");
        let absent = row_with(None, "");

        assert_eq!(
            as_i64(&eval(&parse("v + 1", &s).unwrap(), &present, &s).unwrap()),
            Some(6)
        );
        assert_eq!(
            as_i64(&eval(&parse("v - 2", &s).unwrap(), &present, &s).unwrap()),
            Some(3)
        );
        assert_eq!(
            as_i64(&eval(&parse("v * 3", &s).unwrap(), &present, &s).unwrap()),
            Some(15)
        );
        assert_eq!(
            as_i64(&eval(&parse("v / 2", &s).unwrap(), &present, &s).unwrap()),
            Some(2)
        );
        assert_eq!(
            as_i64(&eval(&parse("v % 3", &s).unwrap(), &present, &s).unwrap()),
            Some(2)
        );

        // NULL + 1 is NULL, not 1. This is what lets `COALESCE(MAX(x), 0) + 1`
        // reach its fallback instead of adding to a zero that was never there.
        assert!(
            eval(&parse("v + 1", &s).unwrap(), &absent, &s)
                .unwrap()
                .is_null()
        );
    }

    #[test]
    fn an_integer_result_keeps_the_wider_operand_type() {
        // PostgreSQL gives `int4` for `int4 + int4`. Reporting `int8` is
        // rejected outright by a typed client — the value is right and the
        // declared type is not, which is the same class of bug as advertising
        // SMALLINT as int4.
        let s = schema();
        let r = row_with(Some(5), "");
        // `1` is an `int4` constant, as in PostgreSQL, so `v + 1` stays I32;
        // a constant past `int4` is `int8`, and widens the result.
        let v = eval(&parse("v + 1", &s).unwrap(), &r, &s).unwrap();
        assert!(matches!(
            v,
            Value::Data {
                db_type: DbType::I32,
                ..
            }
        ));
        let v = eval(&parse("v + 3000000000", &s).unwrap(), &r, &s).unwrap();
        assert!(matches!(
            v,
            Value::Data {
                db_type: DbType::I64,
                ..
            }
        ));

        // Two I32 operands stay I32.
        let both = Expr::Arith(
            Box::new(Expr::Column(field("v", DbType::I32, 0))),
            ArithOp::Add,
            Box::new(Expr::Column(field("v", DbType::I32, 0))),
        );
        let v = eval(&both, &r, &s).unwrap();
        assert!(matches!(
            v,
            Value::Data {
                db_type: DbType::I32,
                ..
            }
        ));
        assert_eq!(as_i64(&v), Some(10));
        assert_eq!(static_type(&both), DbType::I32);
    }

    #[test]
    fn an_out_of_range_narrow_result_is_an_error_not_a_wrap() {
        let s = schema();
        let r = row_with(Some(i32::MAX), "");
        let both = Expr::Arith(
            Box::new(Expr::Column(field("v", DbType::I32, 0))),
            ArithOp::Add,
            Box::new(Expr::Column(field("v", DbType::I32, 0))),
        );
        assert!(eval(&both, &r, &s).is_err());
    }

    #[test]
    fn numeric_arithmetic_keeps_its_scale() {
        use crate::core::value_codec::DECIMAL_SCALE;
        let factor = 10i128.pow(DECIMAL_SCALE);
        let dec = |units: i128| Expr::Literal {
            bytes: units.to_le_bytes().to_vec(),
            db_type: DbType::DECIMAL,
        };
        let s = schema();
        let r = row_with(Some(1), "");
        let read = |e: &Expr| -> i128 {
            match eval(e, &r, &s).unwrap() {
                Value::Data {
                    bytes,
                    db_type: DbType::DECIMAL,
                } => i128::from_le_bytes(bytes.as_slice().try_into().unwrap()),
                other => panic!("expected a DECIMAL, got {:?}", other),
            }
        };

        // 1.50 + 2.25 = 3.75
        let a = (3 * factor) / 2;
        let b = (9 * factor) / 4;
        assert_eq!(
            read(&Expr::Arith(
                Box::new(dec(a)),
                ArithOp::Add,
                Box::new(dec(b))
            )),
            a + b
        );
        // 1.50 * 2 = 3.00 — the product is scaled twice and has to come back
        // down, or the answer is out by a factor of a billion.
        assert_eq!(
            read(&Expr::Arith(
                Box::new(dec(a)),
                ArithOp::Mul,
                Box::new(dec(2 * factor))
            )),
            3 * factor
        );
        // 3.00 / 2 = 1.50 — the numerator has to be lifted first, or the
        // fractional part is truncated to zero.
        assert_eq!(
            read(&Expr::Arith(
                Box::new(dec(3 * factor)),
                ArithOp::Div,
                Box::new(dec(2 * factor))
            )),
            a
        );
    }

    /// The doubly-scaled product of two NUMERICs passes `i128` long before the
    /// answer does: 1e11 * 1e10 = 1e21 is far inside NUMERIC's range, but its
    /// intermediate is 1e39. That used to report "numeric overflow".
    #[test]
    fn numeric_products_and_quotients_past_the_i128_intermediate() {
        use crate::core::value_codec::DECIMAL_SCALE;
        let factor = 10i128.pow(DECIMAL_SCALE);
        let dec = |v: i128| Value::Data {
            bytes: v.to_le_bytes().to_vec(),
            db_type: DbType::DECIMAL,
        };
        let arith = |a: i128, op, b: i128| decimal_arith(&dec(a), op, &dec(b));
        let read = |v: Value| match v {
            Value::Data { bytes, .. } => i128::from_le_bytes(bytes.as_slice().try_into().unwrap()),
            Value::Null => panic!("null"),
        };

        let e11 = 100_000_000_000i128 * factor;
        let e10 = 10_000_000_000i128 * factor;
        let e21 = 1_000_000_000_000_000_000_000i128 * factor;
        assert_eq!(read(arith(e11, ArithOp::Mul, e10).unwrap()), e21);
        assert_eq!(read(arith(-e11, ArithOp::Mul, e10).unwrap()), -e21);
        assert_eq!(read(arith(e21, ArithOp::Div, e10).unwrap()), e11);
        assert_eq!(read(arith(e21, ArithOp::Div, -e11).unwrap()), -e10);

        // Truncation toward zero, as the i128 fast path truncates: 1.000000001
        // * 1.000000001 = 1.000000002000000001, kept to nine places.
        let x = factor + 1;
        assert_eq!(read(arith(x, ArithOp::Mul, x).unwrap()), factor + 2);
        // The same answer through the wide path, scaled up past i128 squares.
        let big = 10i128.pow(19) * factor + 1;
        assert_eq!(
            mul_div_i128(big, big, factor),
            None,
            "1e38 at scale 9 does not fit, and says so"
        );
        assert_eq!(mul_div_i128(big, factor, factor), Some(big));
        assert_eq!(mul_div_i128(-big, factor, factor), Some(-big));

        // A real overflow is still one.
        let huge = i128::MAX / 2;
        assert!(arith(huge, ArithOp::Mul, huge).is_err());
    }

    #[test]
    fn a_fractional_literal_is_exact_in_numeric_arithmetic() {
        use crate::core::value_codec::DECIMAL_SCALE;
        let factor = 10i128.pow(DECIMAL_SCALE);
        let dec = Value::Data {
            bytes: (100 * factor).to_le_bytes().to_vec(),
            db_type: DbType::DECIMAL,
        };
        let float = |f: f64| Value::Data {
            bytes: f.to_le_bytes().to_vec(),
            db_type: DbType::F64,
        };
        let read = |v: Value| match v {
            Value::Data { bytes, db_type } => {
                assert_eq!(db_type, DbType::DECIMAL);
                i128::from_le_bytes(bytes.as_slice().try_into().unwrap())
            }
            Value::Null => panic!("null"),
        };
        // A written fraction is a NUMERIC constant, so it stays exact: 0.1 is
        // not exact as a float, and is as the digits written.
        let literal = |text: &str| match parse(text, &[]).unwrap() {
            Expr::Literal { bytes, db_type } => Value::Data { bytes, db_type },
            other => panic!("{text} parsed as {other:?}"),
        };
        assert_eq!(read(arith(&dec, ArithOp::Mul, &literal("1.5")).unwrap()), 150 * factor);
        assert_eq!(
            read(arith(&dec, ArithOp::Add, &literal("0.1")).unwrap()),
            100 * factor + factor / 10
        );
        // A float *value* against a NUMERIC is float arithmetic, as PostgreSQL
        // resolves `numeric + float8`.
        assert!(matches!(
            arith(&dec, ArithOp::Add, &float(0.5)).unwrap(),
            Value::Data { db_type: DbType::F64, .. }
        ));
    }

    #[test]
    fn rescale_moves_between_declared_scales() {
        assert_eq!(rescale_decimal(150, 2, 9), Some(1_500_000_000));
        assert_eq!(rescale_decimal(1_500_000_000, 9, 2), Some(150));
        // Down is truncation toward zero, as a declared scale truncates.
        assert_eq!(rescale_decimal(-1_999, 3, 0), Some(-1));
        assert_eq!(rescale_decimal(i128::MAX, 0, 9), None);
    }

    #[test]
    fn arithmetic_precedence_and_grouping() {
        let s = schema();
        let r = row_with(Some(2), "");
        // `*` binds tighter than `+`: 2 + 3*4 = 14, not 20.
        assert_eq!(
            as_i64(&eval(&parse("v + 3 * 4", &s).unwrap(), &r, &s).unwrap()),
            Some(14)
        );
        // Parentheses override it.
        assert_eq!(
            as_i64(&eval(&parse("(v + 3) * 4", &s).unwrap(), &r, &s).unwrap()),
            Some(20)
        );
        // Subtraction is left-associative: (10-3)-2 = 5, not 10-(3-2) = 9.
        assert_eq!(
            as_i64(&eval(&parse("10 - 3 - 2", &s).unwrap(), &r, &s).unwrap()),
            Some(5)
        );
    }

    #[test]
    fn a_negative_literal_is_not_a_subtraction() {
        let s = schema();
        let r = row_with(Some(2), "");
        // The whole text is a number, so it must not be split at the `-`.
        assert_eq!(
            as_i64(&eval(&parse("-5", &s).unwrap(), &r, &s).unwrap()),
            Some(-5)
        );
        // And a sign following an operator belongs to the literal: 2 * -3.
        assert_eq!(
            as_i64(&eval(&parse("v * -3", &s).unwrap(), &r, &s).unwrap()),
            Some(-6)
        );
        // A float in exponent form keeps its `-` too, rather than becoming
        // `1e` minus `5`.
        assert!(parse("1e-5", &s).is_ok());
    }

    #[test]
    fn a_minus_on_a_negative_operand_negates_it() {
        let s = schema();
        let r = row_with(Some(2), "");
        // A bound -1 after a written minus inlines as `- -1`; PostgreSQL
        // answers 1, the parser refused it as a column name.
        for (text, want) in [("- -1", 1), ("- - 1", 1), ("(- -1)", 1), ("- -v", 2), ("1 - - 1", 2)] {
            assert_eq!(as_i64(&eval(&parse(text, &s).unwrap(), &r, &s).unwrap()), Some(want), "{text}");
        }
    }

    #[test]
    fn division_by_zero_and_overflow_are_errors_not_values() {
        let s = schema();
        let r = row_with(Some(0), "");
        assert!(eval(&parse("1 / v", &s).unwrap(), &r, &s).is_err());
        assert!(eval(&parse("1 % v", &s).unwrap(), &r, &s).is_err());
        // A wrapped total is the wrong answer reported as success.
        let big = format!("{} * 2", i64::MAX);
        assert!(eval(&parse(&big, &s).unwrap(), &r, &s).is_err());
    }

    #[test]
    fn arithmetic_does_not_split_inside_a_case_block_or_a_string() {
        let s = schema();
        let r = row_with(Some(1), "");
        // The `+` sits at paren depth zero inside the CASE arms; splitting
        // there would tear the block in half.
        let e = parse("CASE WHEN v = 1 THEN v + 10 ELSE v + 20 END", &s).unwrap();
        assert_eq!(as_i64(&eval(&e, &r, &s).unwrap()), Some(11));
        // A `-` inside a quoted literal is text, not an operator.
        let lit = parse("'a-b'", &s).unwrap();
        assert!(matches!(lit, Expr::Literal { .. }));
    }

    #[test]
    fn nullif_and_least_and_greatest() {
        let s = schema();
        let r = row_with(Some(5), "");
        assert!(
            eval(&parse("NULLIF(v, 5)", &s).unwrap(), &r, &s)
                .unwrap()
                .is_null()
        );
        assert_eq!(
            as_i64(&eval(&parse("NULLIF(v, 9)", &s).unwrap(), &r, &s).unwrap()),
            Some(5)
        );
        assert_eq!(
            as_i64(&eval(&parse("LEAST(v, 2)", &s).unwrap(), &r, &s).unwrap()),
            Some(2)
        );
        assert_eq!(
            as_i64(&eval(&parse("GREATEST(v, 2)", &s).unwrap(), &r, &s).unwrap()),
            Some(5)
        );
        // NULLs are ignored rather than winning, as PostgreSQL does.
        let n = row_with(None, "");
        assert_eq!(
            as_i64(&eval(&parse("LEAST(v, 4)", &s).unwrap(), &n, &s).unwrap()),
            Some(4)
        );
    }

    #[test]
    fn mod_and_nested_calls() {
        let s = schema();
        let r = row_with(Some(7), "");
        assert_eq!(
            as_i64(&eval(&parse("MOD(v, 2)", &s).unwrap(), &r, &s).unwrap()),
            Some(1)
        );
        assert_eq!(
            as_i64(&eval(&parse("LEAST(GREATEST(v, 1), 3)", &s).unwrap(), &r, &s).unwrap()),
            Some(3)
        );
        assert!(eval(&parse("MOD(v, 0)", &s).unwrap(), &r, &s).is_err());
    }

    /// An arm that joins a string to a nested `CASE` is a string: the
    /// nested block's `=` made the arm read as a condition, and the item
    /// was refused.
    #[test]
    fn a_case_arm_holding_a_nested_case_is_a_value() {
        let s = schema();
        let e = parse("CASE WHEN v = 1 THEN 'q' ELSE 'A' || CASE WHEN v = 2 THEN 'x' ELSE 'y' END END", &s).unwrap();
        let text = |v: i32| match eval(&e, &row_with(Some(v), ""), &s).unwrap() {
            Value::Data { bytes, .. } => String::from_utf8(bytes.to_vec()).unwrap(),
            other => panic!("{other:?}"),
        };
        assert_eq!([text(1), text(2), text(3)], ["q", "Ax", "Ay"]);
        // A comparison that is the arm itself still is one.
        assert!(parse("CASE WHEN v = 1 THEN v = 2 ELSE false END", &s).is_ok());
    }

    #[test]
    fn case_when_picks_the_first_true_branch() {
        let s = schema();
        let e = parse("CASE WHEN v = 1 THEN 10 WHEN v = 2 THEN 20 ELSE 30 END", &s).unwrap();
        assert_eq!(
            as_i64(&eval(&e, &row_with(Some(1), ""), &s).unwrap()),
            Some(10)
        );
        assert_eq!(
            as_i64(&eval(&e, &row_with(Some(2), ""), &s).unwrap()),
            Some(20)
        );
        assert_eq!(
            as_i64(&eval(&e, &row_with(Some(9), ""), &s).unwrap()),
            Some(30)
        );
        // No ELSE and nothing matches is NULL, not zero.
        let no_else = parse("CASE WHEN v = 1 THEN 10 END", &s).unwrap();
        assert!(
            eval(&no_else, &row_with(Some(9), ""), &s)
                .unwrap()
                .is_null()
        );
    }

    #[test]
    fn case_when_is_null_reads_the_companion() {
        let s = schema();
        let e = parse("CASE WHEN v IS NULL THEN 1 ELSE 0 END", &s).unwrap();
        assert_eq!(as_i64(&eval(&e, &row_with(None, ""), &s).unwrap()), Some(1));
        assert_eq!(
            as_i64(&eval(&e, &row_with(Some(0), ""), &s).unwrap()),
            Some(0)
        );
    }

    #[test]
    fn casts_convert_rather_than_relabel() {
        let s = schema();
        let r = row_with(Some(300), "");
        // Narrowing writes the narrower width, not the original bytes.
        let e = parse("v::smallint", &s).unwrap();
        let Value::Data { bytes, db_type } = eval(&e, &r, &s).unwrap() else {
            panic!("null")
        };
        assert_eq!(db_type, DbType::I16);
        assert_eq!(bytes.len(), 2);
        assert_eq!(i16::from_le_bytes(bytes[..].try_into().unwrap()), 300);

        for (target, name) in [("nosuchtype", "nosuchtype"), ("NoSuch(3)", "nosuch"), ("\"No Such\"", "No Such"), ("public.nosuch", "public.nosuch")] {
            assert_eq!(parse(&format!("v::{target}"), &s).unwrap_err(), format!("type \"{name}\" does not exist"));
        }
        for there in ["xid", "trigger", "internal"] {
            assert_eq!(parse(&format!("v::{there}"), &s).unwrap_err(), format!("cast to '{there}' is not supported yet"));
        }
    }

    /// A cast keeps its type modifier, as PostgreSQL 17's explicit cast
    /// does: text cut (and `character(n)` held without trailing spaces),
    /// times rounded half away from zero, a timestamp on PostgreSQL's epoch.
    #[test]
    fn a_cast_keeps_its_type_modifier() {
        let value = |text: &str| eval(&parse(text, &[]).unwrap(), &Row::default(), &[]).unwrap();
        let bytes = |text: &str| match value(text) {
            Value::Data { bytes, .. } => bytes,
            Value::Null => panic!("{text}: NULL"),
        };
        assert_eq!(bytes("'abcd'::varchar(2)"), b"ab");
        assert_eq!(bytes("CAST('abcd' AS character varying(3))"), b"abc");
        assert_eq!(bytes("'ab'::varchar(5)"), b"ab");
        assert_eq!(bytes("'abcd'::char(2)"), b"ab");
        assert_eq!(bytes("'ab   '::char(4)"), b"ab");
        assert_eq!(bytes("'abc'::character"), b"a");
        let ts = |t: &str| crate::core::value_codec::parse_timestamp_us(t).unwrap().to_le_bytes().to_vec();
        assert_eq!(bytes("'2024-01-01 10:00:00.6'::timestamp(0)"), ts("2024-01-01 10:00:01"));
        assert_eq!(bytes("'2024-01-01 10:00:00.5'::timestamp(0)"), ts("2024-01-01 10:00:01"));
        assert_eq!(bytes("'2024-01-01 10:00:00.123456'::timestamp(2)"), ts("2024-01-01 10:00:00.12"));
        assert_eq!(bytes("'1999-12-31 23:59:59.5'::timestamp(0)"), ts("1999-12-31 23:59:59"));
        assert_eq!(bytes("'2024-01-01 10:00:00.4'::timestamptz(0)"), ts("2024-01-01 10:00:00"));
        assert_eq!(bytes("'10:00:00.56'::time(1)"), 36_000_600_000i64.to_be_bytes());
        assert_eq!(bytes("'23:59:59.5'::time(0)"), 86_400_000_000i64.to_be_bytes());
        let interval = |t: &str| bytes(t)[..8].to_vec();
        assert_eq!(interval("'1.5 seconds'::interval(0)"), 2_000_000i64.to_be_bytes());
        assert_eq!(interval("'-1.5 seconds'::interval(0)"), (-2_000_000i64).to_be_bytes());
        assert_eq!(interval("'1 day 00:00:00.567'::interval(1)"), 600_000i64.to_be_bytes());
        // Past six digits is six: nothing to round.
        assert_eq!(bytes("'2024-01-01 10:00:00.123456'::timestamp(9)"), ts("2024-01-01 10:00:00.123456"));
        assert!(parse("'x'::char(0)", &[]).is_err());
        assert!(parse("'x'::varchar(-1)", &[]).is_err());
        // A `character(n)` comparison reads the literal without trailing spaces.
        let c = parse_cond("'ab'::char(4) = 'ab  '", &[]).unwrap();
        assert!(eval_cond(&c, &Row::default(), &[]).unwrap());
        let c = parse_cond("'ab'::varchar(4) = 'ab  '", &[]).unwrap();
        assert!(!eval_cond(&c, &Row::default(), &[]).unwrap());
    }

    #[test]
    fn rpad_and_lpad_fill_or_cut() {
        let text = |t: &str| match eval(&parse(t, &[]).unwrap(), &Row::default(), &[]).unwrap() {
            Value::Data { bytes, .. } => String::from_utf8(bytes).unwrap(),
            Value::Null => "NULL".to_string(),
        };
        assert_eq!(text("rpad('ab', 4)"), "ab  ");
        assert_eq!(text("rpad('abcdef', 3)"), "abc");
        assert_eq!(text("lpad('ab', 4)"), "  ab");
        assert_eq!(text("rpad('ab', 5, 'xy')"), "abxyx");
        assert_eq!(text("rpad(NULL, 3)"), "NULL");
    }

    #[test]
    fn case_when_takes_compound_conditions() {
        let s = schema();
        // Verbatim from a production migration: an OR joining a null test and
        // a comparison, with a column reference in the ELSE.
        let e = parse(
            "CASE WHEN v IS NULL OR v <= 0 THEN 3 WHEN v = 2 THEN 3 WHEN v > 3 THEN 3 ELSE v END",
            &s,
        )
        .unwrap();
        assert_eq!(as_i64(&eval(&e, &row_with(None, ""), &s).unwrap()), Some(3));
        assert_eq!(
            as_i64(&eval(&e, &row_with(Some(0), ""), &s).unwrap()),
            Some(3)
        );
        assert_eq!(
            as_i64(&eval(&e, &row_with(Some(2), ""), &s).unwrap()),
            Some(3)
        );
        assert_eq!(
            as_i64(&eval(&e, &row_with(Some(9), ""), &s).unwrap()),
            Some(3)
        );
        assert_eq!(
            as_i64(&eval(&e, &row_with(Some(3), ""), &s).unwrap()),
            Some(3),
            "ELSE echoes the column"
        );
        assert_eq!(
            as_i64(&eval(&e, &row_with(Some(1), ""), &s).unwrap()),
            Some(1),
            "ELSE echoes the column"
        );

        // AND binds tighter than OR: `a OR b AND c` is `a OR (b AND c)`.
        let e = parse(
            "CASE WHEN v = 1 OR v > 3 AND v < 10 THEN 'in' ELSE 'out' END",
            &s,
        )
        .unwrap();
        let text_of = |v: Option<i32>| match eval(&e, &row_with(v, ""), &s).unwrap() {
            Value::Data { bytes, .. } => String::from_utf8(bytes).unwrap(),
            Value::Null => "NULL".to_string(),
        };
        assert_eq!(text_of(Some(1)), "in");
        assert_eq!(text_of(Some(5)), "in");
        assert_eq!(text_of(Some(20)), "out");
        assert_eq!(text_of(Some(2)), "out");

        // Parentheses group.
        let e = parse(
            "CASE WHEN (v = 1 OR v = 2) AND t = 'a' THEN 1 ELSE 0 END",
            &s,
        )
        .unwrap();
        assert_eq!(
            as_i64(&eval(&e, &row_with(Some(2), "a"), &s).unwrap()),
            Some(1)
        );
        assert_eq!(
            as_i64(&eval(&e, &row_with(Some(2), "b"), &s).unwrap()),
            Some(0)
        );

        // A function call inside the condition, verbatim shape from another
        // migration: `MOD(seq - 1, 2) = 0`.
        let e = parse("CASE WHEN MOD(v - 1, 2) = 0 THEN 1 ELSE 4 END", &s).unwrap();
        assert_eq!(
            as_i64(&eval(&e, &row_with(Some(1), ""), &s).unwrap()),
            Some(1)
        );
        assert_eq!(
            as_i64(&eval(&e, &row_with(Some(2), ""), &s).unwrap()),
            Some(4)
        );

        // NULL as a THEN result stays NULL, distinct from any value.
        let e = parse("CASE WHEN v IS NULL THEN NULL ELSE 1 END", &s).unwrap();
        assert!(eval(&e, &row_with(None, ""), &s).unwrap().is_null());
        assert_eq!(
            as_i64(&eval(&e, &row_with(Some(5), ""), &s).unwrap()),
            Some(1)
        );

        // NOT is SQL's three-valued one, never two-valued logic: NOT of a
        // NULL comparison is NULL, which a WHEN does not take.
        let e = parse("CASE WHEN NOT v = 1 THEN 1 ELSE 0 END", &s).unwrap();
        for (v, want) in [(Some(1), 0), (Some(2), 1), (None, 0)] {
            assert_eq!(as_i64(&eval(&e, &row_with(v, ""), &s).unwrap()), Some(want), "{v:?}");
        }
    }

    /// A number is cast to no date, whatever day its digits write.
    #[test]
    fn no_number_is_cast_to_a_date() {
        let cast = |text: &str| parse(text, &[]).and_then(|e| eval(&e, &Row::default(), &[]));
        for sql in ["2024.183::date", "CAST(2024.183 AS date)", "20240701::date", "(2024.183::float8)::date"] {
            assert!(cast(sql).is_err_and(|e| e.contains("cannot cast type ") && e.ends_with(" to date")), "{sql}");
        }
        for sql in ["2024.183::timestamp", "2024.183::timestamptz"] {
            assert!(cast(sql).is_err_and(|e| e.contains("cannot cast type ") && e.contains(" to timestamp")), "{sql}");
        }
        for sql in ["'2024.183'::date", "2024.183::text::date", "'20240701'::date"] {
            assert_eq!(as_text(&cast(sql).unwrap()), "2024-07-01", "{sql}");
        }
    }

    #[test]
    fn casts_read_text_and_reach_floats_through_it() {
        let s = schema();
        let r = row_with(Some(1), "");
        // A quoted literal to a numeric target — `'42'::int`.
        let Value::Data { bytes, db_type } =
            eval(&parse("'42'::int", &s).unwrap(), &r, &s).unwrap()
        else {
            panic!("null")
        };
        assert_eq!(db_type, DbType::I32);
        assert_eq!(i32::from_le_bytes(bytes[..].try_into().unwrap()), 42);
        // Out of range is an error, not a wrap.
        assert!(eval(&parse("'300'::smallint", &s).unwrap(), &r, &s).is_ok());
        assert!(eval(&parse("'70000'::smallint", &s).unwrap(), &r, &s).is_err());
        // `real` is float4, not float8.
        let Value::Data { bytes, db_type } = eval(&parse("v::real", &s).unwrap(), &r, &s).unwrap()
        else {
            panic!("null")
        };
        assert_eq!(db_type, DbType::F32);
        assert_eq!(f32::from_le_bytes(bytes[..].try_into().unwrap()), 1.0);
        // A fractional literal reaches a float target.
        let Value::Data { bytes, db_type } =
            eval(&parse("'2.5'::float8", &s).unwrap(), &r, &s).unwrap()
        else {
            panic!("null")
        };
        assert_eq!(db_type, DbType::F64);
        assert_eq!(f64::from_le_bytes(bytes[..].try_into().unwrap()), 2.5);
        // A float SOURCE reaches another width through the text fallback —
        // the path `AVG(x)::real` takes, since no direct f64→f32 arm exists.
        let Value::Data { bytes, db_type } =
            eval(&parse("('2.5'::float8)::real", &s).unwrap(), &r, &s).unwrap()
        else {
            panic!("null")
        };
        assert_eq!(db_type, DbType::F32);
        assert_eq!(f32::from_le_bytes(bytes[..].try_into().unwrap()), 2.5);
        // Text into an integer is PostgreSQL's integer input: no fraction,
        // no exponent (22P02), whereas a NUMERIC rounds half away from zero.
        // Against PostgreSQL 17: '1092.75'::bigint, '2.5'::int and
        // '1e2'::int are each "invalid input syntax"; ' 7 '::int is 7,
        // '0x1A'::int 26, '1_000'::int 1000, '-0b101'::int -5;
        // '32768'::smallint is out of range; 2.5::int and '2.5'::numeric::int
        // are 3, (-2.5)::int is -3.
        for text in ["'1092.75'::bigint", "'2.5'::int", "'1e2'::int", "'1_'::int", "'_1'::int", "'1__0'::int", "'0x'::int", "''::int", "'32768'::smallint"] {
            assert!(eval(&parse(text, &s).unwrap(), &r, &s).is_err(), "{text} must be refused");
        }
        for (text, want) in [("' 7 '::int", 7i64), ("'0x1A'::int", 26), ("'1_000'::int", 1000), ("'-0b101'::int", -5), ("'+0o17'::int", 15), ("2.5::int", 3), ("(-2.5)::int", -3), ("'2.5'::numeric::int", 3), ("'32767'::smallint", 32767)] {
            let v = eval(&parse(text, &s).unwrap(), &r, &s).unwrap_or_else(|e| panic!("{text}: {e}"));
            assert_eq!(as_i64(&v), Some(want), "{text}");
        }
        // A boolean's text is its cast to text, as PostgreSQL's `booltext`.
        for (text, want) in [("true::text", "true"), ("false::text", "false"), ("'x' || true", "xtrue"), ("false || 'y'", "falsey")] {
            let v = eval(&parse(text, &s).unwrap(), &r, &s).unwrap_or_else(|e| panic!("{text}: {e}"));
            assert_eq!(as_text(&v), want, "{text}");
        }
        // Booleans read the forms PostgreSQL accepts.
        for (text, want) in [("'t'", 1u8), ("'true'", 1), ("'0'", 0), ("'off'", 0)] {
            let Value::Data { bytes, .. } =
                eval(&parse(&format!("{}::bool", text), &s).unwrap(), &r, &s).unwrap()
            else {
                panic!("null")
            };
            assert_eq!(bytes.as_slice(), &[want][..], "{}", text);
        }
        assert!(eval(&parse("'maybe'::bool", &s).unwrap(), &r, &s).is_err());
    }

    /// A float rounds into an integer with `rint`, ties to even; only a
    /// `numeric` (and text, which is read as one) rounds half away. Against
    /// PostgreSQL 17, `select 0.5::float8::int4, 1.5::float8::int4,
    /// 2.5::float8::int4, (-2.5)::float8::int8, 2.5::float4::int2,
    /// 2.5::numeric::int4` is `0|2|2|-2|2|3`. Both ways a float reaches an
    /// integer are covered: a cast, and assignment to an integer column.
    #[test]
    fn a_float_rounds_into_an_integer_ties_to_even() {
        let s = schema();
        let r = row_with(Some(1), "");
        let int_of = |v: Value| -> i64 {
            let Value::Data { bytes, db_type } = v else {
                panic!("null")
            };
            match db_type {
                DbType::I16 => i16::from_le_bytes(bytes[..].try_into().unwrap()) as i64,
                DbType::I32 => i32::from_le_bytes(bytes[..].try_into().unwrap()) as i64,
                DbType::I64 => i64::from_le_bytes(bytes[..].try_into().unwrap()),
                other => panic!("not an integer: {other:?}"),
            }
        };
        for (sql, want) in [
            ("('0.5'::float8)::int", 0),
            ("('1.5'::float8)::int", 2),
            ("('2.5'::float8)::int", 2),
            ("('3.5'::float8)::int", 4),
            ("('-2.5'::float8)::bigint", -2),
            ("('2.5'::real)::smallint", 2),
            ("('2.7'::float8)::int", 3),
            ("('-2.7'::float8)::int", -3),
            // Not a float: a numeric rounds half away. (Quoted, `'2.5'` is
            // text, which the integer input refuses, as PostgreSQL's does.)
            ("2.5::int", 3),
            ("(-2.5)::int", -3),
        ] {
            assert_eq!(int_of(eval(&parse(sql, &s).unwrap(), &r, &s).unwrap()), want, "{sql}");
        }
        assert!(eval(&parse("'2.5'::int", &s).unwrap(), &r, &s).is_err());
        // The range check is on the rounded value: 32766.5 rounds to the even
        // 32766, 32767.5 to 32768, which no smallint holds.
        assert_eq!(int_of(eval(&parse("('32766.5'::float8)::smallint", &s).unwrap(), &r, &s).unwrap()), 32766);
        assert!(eval(&parse("('32767.5'::float8)::smallint", &s).unwrap(), &r, &s).is_err());

        let f64v = |f: f64| Value::Data { bytes: f.to_le_bytes().to_vec(), db_type: DbType::F64 };
        let f32v = |f: f32| Value::Data { bytes: f.to_le_bytes().to_vec(), db_type: DbType::F32 };
        assert_eq!(int_of(to_integer_column(f64v(2.5), &DbType::I32).unwrap()), 2);
        assert_eq!(int_of(to_integer_column(f64v(-0.5), &DbType::I64).unwrap()), 0);
        assert_eq!(int_of(to_integer_column(f32v(-2.5), &DbType::I16).unwrap()), -2);
        assert_eq!(int_of(to_integer_column(f64v(1.5), &DbType::I32).unwrap()), 2);
        let decimal = Value::Data {
            bytes: (25 * 10i128.pow(crate::core::value_codec::DECIMAL_SCALE - 1)).to_le_bytes().to_vec(),
            db_type: DbType::DECIMAL,
        };
        assert_eq!(int_of(to_integer_column(decimal, &DbType::I32).unwrap()), 3, "numeric 2.5");
    }

    #[test]
    fn a_cast_inside_a_case_arm_stays_in_its_arm() {
        let schema = vec![SchemaField::new("id".to_string(), DbType::I32, 4, 0, 0, false)];
        let parsed = parse("CASE WHEN id = 1 THEN 'a' ELSE 1::text END", &schema)
            .unwrap_or_else(|e| panic!("{e}"));
        assert!(matches!(parsed, Expr::Case { .. }), "{parsed:?}");
        assert_eq!(static_type(&parsed), DbType::STRING);
        // A cast after the block still applies to the block.
        let parsed = parse("CASE WHEN id = 1 THEN 1 ELSE 2 END::text", &schema).unwrap();
        assert!(matches!(parsed, Expr::Cast(_, DbType::STRING)), "{parsed:?}");
        // Mixed categories are refused.
        let err = parse("CASE WHEN id = 1 THEN id ELSE 'x'::text END", &schema).unwrap_err();
        assert!(err.ends_with("cannot be matched"), "{err}");
    }

    /// A client writes a decimal with its type: `j - 1::numeric` is `j - 1`,
    /// not `j - '1'`, which removes nothing from an array.
    #[test]
    fn a_whole_decimal_is_an_index_into_a_json_array() {
        let value = |text: &str| format!("{:?}", eval(&parse(text, &[]).unwrap(), &Row::default(), &[]).unwrap());
        assert_eq!(value("'[1,2,3]'::jsonb - 1::numeric"), value("'[1,2,3]'::jsonb - 1"));
        assert_ne!(value("'[1,2,3]'::jsonb - 1::numeric"), value("'[1,2,3]'::jsonb - '1'"));
    }

    #[test]
    fn needs_evaluation_distinguishes_expressions_from_literals() {
        assert!(needs_evaluation("COALESCE(a, 1)"));
        assert!(needs_evaluation("CASE WHEN a = 1 THEN 2 END"));
        assert!(needs_evaluation("x::int"));
        assert!(!needs_evaluation("'plain'"));
        assert!(!needs_evaluation("42"));
        // A literal containing `::` is data, not a cast.
        assert!(!needs_evaluation("'a::b'"));
    }
}

/// A float literal meeting a NUMERIC is converted once, at parse time, and the
/// answer must be the one the per-row conversion gave.
#[cfg(test)]
mod float_literal_fold_tests {
    use super::*;
    use crate::core::row::row::Column;
    use crate::memory_pool::MEMORY_POOL;

    fn field(name: &str, ty: DbType, write_order: u64, scale: Option<u32>) -> SchemaField {
        let mut f = SchemaField::new(name.to_string(), ty.clone(), ty.get_size(), 0, write_order, false);
        f.scale = scale;
        f
    }

    fn schema() -> Vec<SchemaField> {
        vec![
            field("d", DbType::DECIMAL, 0, Some(2)),
            field("f", DbType::F64, 1, None),
            field("i", DbType::I32, 2, None),
            field("e", DbType::DECIMAL, 3, None),
        ]
    }

    fn row(d: i128, f: f64, i: i32, e: i128) -> Row {
        let mut columns: crate::core::row::row::RowColumns = SmallVec::new();
        for (id, ty, bytes) in [
            (0u64, DbType::DECIMAL, d.to_le_bytes().to_vec()),
            (1, DbType::F64, f.to_le_bytes().to_vec()),
            (2, DbType::I32, i.to_le_bytes().to_vec()),
            (3, DbType::DECIMAL, e.to_le_bytes().to_vec()),
        ] {
            let mut mb = MEMORY_POOL.acquire(bytes.len());
            mb.into_slice_mut().copy_from_slice(&bytes);
            columns.push(Column {
                schema_id: crate::core::row::row::schema_id_of(id),
                data: mb,
                column_type: ty,
            });
        }
        Row {
            position: 0,
            length: 0,
            columns,
        }
    }

    /// The expression as `parse` built it before the fold: the same tree,
    /// with every literal as written.
    fn unfolded(text: &str, schema: &[SchemaField]) -> Expr {
        match top_level_arith(text.trim()) {
            Some((at, op)) if !is_number_literal(text.trim()) => Expr::Arith(
                Box::new(unfolded(&text.trim()[..at], schema)),
                op,
                Box::new(unfolded(&text.trim()[at + 1..], schema)),
            ),
            _ => parse(text, schema).unwrap(),
        }
    }

    fn literal_types(e: &Expr, out: &mut Vec<DbType>) {
        match e {
            Expr::Literal { db_type, .. } => out.push(db_type.clone()),
            // A constant written with zeros past its value's places is held to
            // its written scale (`with_written_scale`): still that literal.
            Expr::NumericCast { value, precision: 0, .. } => literal_types(value, out),
            Expr::Arith(a, _, b) => {
                literal_types(a, out);
                literal_types(b, out);
            }
            _ => {}
        }
    }

    /// `text` split at its last operator again and again, as `parse` read a
    /// chain before it read one in one pass.
    fn from_the_right(text: &str, schema: &[SchemaField]) -> Expr {
        let text = text.trim();
        if let Some(at) = top_level_concat(text) {
            return Expr::Concat(
                Box::new(from_the_right(&text[..at], schema)),
                Box::new(from_the_right(&text[at + 2..], schema)),
            );
        }
        match top_level_arith(text) {
            Some((at, op)) if !is_number_literal(text) && !is_case_block(text) => {
                arith_of(from_the_right(&text[..at], schema), &mut None, op, from_the_right(&text[at + 1..], schema), text).unwrap()
            }
            _ => parse(text, schema).unwrap(),
        }
    }

    #[test]
    fn a_chain_is_the_tree_its_last_operator_makes() {
        let s = schema();
        let long_sum = (0..60).map(|i| format!("{i} * i")).collect::<Vec<_>>().join(" - ");
        let long_text = (0..60).map(|i| format!("'é{i}||'")).collect::<Vec<_>>().join(" || ");
        for text in [
            "i - 1 - 2",
            "i - 1 + 2 * 3 - 4 / i",
            "i * 2 / 3 % 4",
            "1.10 + 2.205 - 0.1 + d",
            "d + 1.5 - 1e+2 + 1.0E-3 - i",
            "-i - -1 + -2",
            "i - (1 - 2 - i) - 3",
            "CASE WHEN i > 1 THEN i - 1 - 2 ELSE 0 END - 1 - CASE WHEN i < 2 THEN 1 END",
            "'a' || i || 'b'",
            "'a' || i - 1 - 2 || 'b + c - d' || (1 + 2)",
            "'x' || CASE WHEN i > 1 THEN 'p' || 'q' || 'r' END || 'y'",
            // `DATE '…'` is this before `parse` reads it
            // (`sql_scan::typed_literals_as_casts`).
            "'2024-01-31'::date - 1 - 2",
            long_sum.as_str(),
            long_text.as_str(),
        ] {
            let read = parse(text, &s).unwrap_or_else(|e| panic!("{text}: {e}"));
            assert_eq!(format!("{read:?}"), format!("{:?}", from_the_right(text, &s)), "{text}");
        }
        assert!(parse("i - 1 - ", &s).is_err());
        // An empty array is only the whole of its text.
        assert!(!matches!(parse("ARRAY[]::int[] || '{1}'::int[]", &s), Ok(Expr::Literal { .. })));
        assert!(matches!(parse("ARRAY[]::int[]", &s), Ok(Expr::Literal { .. })));
    }

    #[test]
    fn a_folded_literal_answers_as_the_per_row_conversion_did() {
        let s = schema();
        let literals = [
            "1.5", "0.1", "0.25", "1.0", "0.0025", "123456.789", "1.0000000005", "0.333333333333",
            "0.000000000001", "99999999.99", "100000000000000000000.5", "1000000000000000000000000000000.0",
            "3.14159265358979",
        ];
        let mut rng = fastrand::Rng::with_seed(0xf10a7);
        let mut checked = 0;
        for lit in literals {
            for template in [
                "d * {}", "d + {}", "d - {}", "d / {}", "{} * d", "{} - d", "e * {}", "d * {} + 1",
                "d + e * {}", "f * {}", "i * {}", "f + {}", "{} * f", "d * 2 * {}",
            ] {
                // A literal the engine scale cannot hold exactly is a float
                // now, and a float meets a NUMERIC as float arithmetic row by
                // row; the fold is what keeps it NUMERIC, so there is no
                // per-row conversion left to compare it with.
                if exact_engine_decimal(lit).is_none() && (template.contains('d') || template.contains('e')) {
                    continue;
                }
                let text = template.replace("{}", lit);
                let folded = parse(&text, &s).unwrap();
                let reference = unfolded(&text, &s);
                for _ in 0..40 {
                    let r = row(
                        rng.i128(-10i128.pow(14)..10i128.pow(14)),
                        (rng.f64() - 0.5) * 1e6,
                        rng.i32(-100_000..100_000),
                        rng.i128(-10i128.pow(20)..10i128.pow(20)),
                    );
                    let (a, b) = (eval(&folded, &r, &s), eval(&reference, &r, &s));
                    match (&a, &b) {
                        (Ok(x), Ok(y)) => assert_eq!(x, y, "{text}"),
                        // Both refuse alike — overflow, division by zero.
                        (Err(x), Err(y)) => assert_eq!(x, y, "{text}"),
                        _ => panic!("{text}: folded {a:?}, per row {b:?}"),
                    }
                    checked += 1;
                }
                assert_eq!(static_type(&folded), static_type(&reference), "{text}");
            }
        }
        assert!(checked > 5000);
    }

    #[test]
    fn only_a_literal_meeting_a_numeric_is_converted() {
        let s = schema();
        for (text, want) in [
            ("d * 1.5", vec![DbType::DECIMAL]),
            ("1.5 * d", vec![DbType::DECIMAL]),
            ("d * 2 * 1.5", vec![DbType::I32, DbType::DECIMAL]),
            // A written fraction is `numeric` wherever it stands, as in
            // PostgreSQL; against a float column the arithmetic is still
            // float, below.
            ("f * 1.5", vec![DbType::DECIMAL]),
            ("i * 1.5", vec![DbType::DECIMAL]),
            ("1.5 * 2.5", vec![DbType::DECIMAL, DbType::DECIMAL]),
            // Past the engine scale too, as PostgreSQL types it: carried
            // with its digits at its own scale, not as a float.
            ("f * 1.5000000000", vec![DbType::DECIMAL]),
            ("f * 0.0000000001", vec![DbType::DECIMAL]),
            ("i * (1e-10)", vec![DbType::DECIMAL]),
        ] {
            let mut got = Vec::new();
            literal_types(&parse(text, &s).unwrap(), &mut got);
            // The integer literal's own width is whatever `parse` gives it.
            got.iter_mut().for_each(|t| {
                if !matches!(t, DbType::DECIMAL | DbType::F64 | DbType::F32) {
                    *t = DbType::I32
                }
            });
            assert_eq!(got, want, "{text}");
        }
        // `float_col * 1.5` is still float arithmetic, a long constant too.
        let r = row(100, 2.0, 1, 0);
        assert!(matches!(
            eval(&parse("f * 1.5", &s).unwrap(), &r, &s).unwrap(),
            Value::Data { db_type: DbType::F64, .. }
        ));
        assert_eq!(as_f64(&eval(&parse("f * 0.0000000001", &s).unwrap(), &r, &s).unwrap()), Some(2.0e-10));
        // Against an integer, exact where a result is output, at the
        // constant's places.
        let out = eval_output(&parse("i * (1e-10)", &s).unwrap(), &r, &s).unwrap();
        assert_eq!(
            out,
            Value::Data { bytes: crate::core::value_codec::decimal_cell_with_scale(1, 10), db_type: DbType::DECIMAL }
        );
    }

    /// `cargo test --release -p rasterizeddb_core --lib -- --ignored float_literal_fold_bench --nocapture`
    #[test]
    #[ignore]
    fn float_literal_fold_bench() {
        let s = schema();
        let rows: Vec<Row> = (0..4096i128).map(|k| row(k * 137, 0.0, 0, 0)).collect();
        for text in ["d * 1.5", "d + 0.25", "d * 1.5 + 0.25"] {
            let folded = parse(text, &s).unwrap();
            let reference = unfolded(text, &s);
            for round in 0..4 {
                let t = std::time::Instant::now();
                for r in &rows {
                    std::hint::black_box(eval(&reference, r, &s).unwrap());
                }
                let old = t.elapsed().as_nanos() as f64 / rows.len() as f64;
                let t = std::time::Instant::now();
                for r in &rows {
                    std::hint::black_box(eval(&folded, r, &s).unwrap());
                }
                let new = t.elapsed().as_nanos() as f64 / rows.len() as f64;
                println!("{text:16} round {round}: per-row conversion {old:.0} ns, folded {new:.0} ns ({:.2}x)", old / new);
            }
        }
    }
}

#[cfg(test)]
mod mixed_numeric_compare_tests {
    use super::*;
    use std::cmp::Ordering;

    fn v(db_type: DbType, bytes: Vec<u8>) -> Value {
        Value::Data { bytes, db_type }
    }
    fn i32v(x: i32) -> Value { v(DbType::I32, x.to_le_bytes().to_vec()) }
    fn i64v(x: i64) -> Value { v(DbType::I64, x.to_le_bytes().to_vec()) }
    fn i16v(x: i16) -> Value { v(DbType::I16, x.to_le_bytes().to_vec()) }
    fn u128v(x: u128) -> Value { v(DbType::U128, x.to_le_bytes().to_vec()) }
    fn i128v(x: i128) -> Value { v(DbType::I128, x.to_le_bytes().to_vec()) }
    fn u64v(x: u64) -> Value { v(DbType::U64, x.to_le_bytes().to_vec()) }
    fn f64v(x: f64) -> Value { v(DbType::F64, x.to_le_bytes().to_vec()) }
    fn f32v(x: f32) -> Value { v(DbType::F32, x.to_le_bytes().to_vec()) }
    /// Engine scale: `units` is the value times 10^9.
    fn dec(units: i128) -> Value { v(DbType::DECIMAL, units.to_le_bytes().to_vec()) }
    /// A NUMERIC carrying its own scale.
    fn cell(unscaled: i128, scale: u32) -> Value {
        v(DbType::DECIMAL, crate::core::value_codec::decimal_cell_with_scale(unscaled, scale))
    }

    #[test]
    fn mixed_widths_compare_as_numbers() {
        let cases: Vec<(Value, Value, Ordering)> = vec![
            (i64v(5), i32v(7), Ordering::Less),
            (i32v(7), i64v(5), Ordering::Greater),
            (i64v(-1), i32v(0), Ordering::Less),
            (i16v(-300), i64v(-300), Ordering::Equal),
            (i64v(i64::MAX), i32v(i32::MAX), Ordering::Greater),
            (u64v(u64::MAX), i64v(-1), Ordering::Greater),
            (u128v(u128::MAX), i128v(i128::MAX), Ordering::Greater),
            (i128v(i128::MIN), u128v(0), Ordering::Less),
            (dec(1_500_000_000), i32v(1), Ordering::Greater),
            (dec(1_000_000_000), i64v(1), Ordering::Equal),
            (dec(-1), i32v(0), Ordering::Less),
            (dec(i128::MAX), i128v(i128::MAX), Ordering::Less),
            (i64v((1 << 53) + 1), f64v((1u64 << 53) as f64), Ordering::Greater),
            (i64v(1 << 53), f64v((1u64 << 53) as f64), Ordering::Equal),
            (f64v(f64::NAN), u128v(u128::MAX), Ordering::Greater),
            (f64v(f64::INFINITY), u128v(u128::MAX), Ordering::Greater),
            (f64v(f64::NEG_INFINITY), i128v(i128::MIN), Ordering::Less),
            (f64v(-0.0), i32v(0), Ordering::Equal),
            (f64v(1e300), u128v(u128::MAX), Ordering::Greater),
            (f64v(2.5), dec(2_500_000_000), Ordering::Equal),
            (f64v(5e-324), dec(0), Ordering::Greater),
            (f64v(5e-324), dec(1), Ordering::Less),
            (f64v(-5e-324), i32v(0), Ordering::Less),
            // 0.1f32 is 0.100000001490116…, above the decimal 0.1.
            (f32v(0.1), dec(100_000_000), Ordering::Greater),
            (f32v(0.5), f64v(0.5), Ordering::Equal),
        ];
        for (a, b, want) in cases {
            assert_eq!(compare_total(&a, &b), Some(want), "{:?} vs {:?}", a, b);
            assert_eq!(compare_total(&b, &a), Some(want.reverse()), "{:?} vs {:?}", b, a);
        }
    }

    /// The operator comparator: a number against a float of another type in
    /// double precision, each case PostgreSQL 17's answer (`select
    /// 9007199254740993::int8 = 9007199254740992::float8` is true, `select
    /// 16777217::int4 = 16777216::real` false, …).
    #[test]
    fn a_number_against_a_float_compares_as_postgresql() {
        let cases: Vec<(Value, Value, Ordering)> = vec![
            (f64v(0.1), dec(100_000_000), Ordering::Equal),
            (f64v(-0.1), dec(-100_000_000), Ordering::Equal),
            (f64v(1e-9), dec(1), Ordering::Equal),
            (f64v(0.1), cell(10_000_000_000_000_001, 17), Ordering::Equal),
            (f64v("1234567890.123456789".parse().unwrap()), cell(1_234_567_890_123_456_789, 9), Ordering::Equal),
            (f64v("9007199254740.123456789".parse().unwrap()), cell(9_007_199_254_740_123_456_789, 9), Ordering::Equal),
            (f64v(1e20), cell(99_999_999_999_999_999_999_999_999_999, 9), Ordering::Equal),
            (f64v("1234567890.123456789".parse().unwrap()), cell(1_234_567_890_123_457_789, 9), Ordering::Less),
            (f32v(0.1), cell(10_000_000_149_011_612, 17), Ordering::Equal),
            (f32v(0.1), dec(100_000_000), Ordering::Greater),
            (i64v((1 << 53) + 1), f64v((1u64 << 53) as f64), Ordering::Equal),
            (i32v(16_777_217), f32v(16_777_216.0), Ordering::Greater),
            (i128v(i128::MAX), f64v(i128::MAX as f64), Ordering::Equal),
            (f64v(f64::NAN), dec(i128::MAX), Ordering::Greater),
            (f64v(f64::INFINITY), u128v(u128::MAX), Ordering::Greater),
            (f64v(-0.0), i32v(0), Ordering::Equal),
            (f64v(5e-324), dec(0), Ordering::Greater),
            (f64v(5e-324), dec(1), Ordering::Less),
            (f32v(0.5), f64v(0.5), Ordering::Equal),
        ];
        for (a, b, want) in cases {
            assert_eq!(compare(&a, &b), Some(want), "{:?} vs {:?}", a, b);
            assert_eq!(compare(&b, &a), Some(want.reverse()), "{:?} vs {:?}", b, a);
        }
        // A sort orders by the exact value, not by the operator.
        let up = [(false, None)];
        assert_eq!(
            compare_key_values(&[i64v((1 << 53) + 1)], &[f64v((1u64 << 53) as f64)], &up),
            Ordering::Greater
        );
        // Without a float on either side the operator is the exact order.
        assert_eq!(compare(&i64v((1 << 53) + 1), &dec(9_007_199_254_740_992_000_000_000)), Some(Ordering::Greater));
        assert_eq!(compare(&cell(10_000_000_000_000_001, 17), &dec(100_000_000)), Some(Ordering::Greater));
    }

    /// Antisymmetry over every pair and transitivity over every triple of a
    /// pool mixing every numeric type, at the boundaries where widening or a
    /// float conversion is lossy.
    #[test]
    fn mixed_numeric_compare_is_a_total_order() {
        let mut pool: Vec<Value> = Vec::new();
        let ints: [i64; 12] = [
            0, 1, -1, 7, -7, 127, -128, 1 << 31, (1 << 53) - 1, 1 << 53, (1 << 53) + 1, i64::MAX,
        ];
        for &x in &ints {
            pool.push(i64v(x));
            if let Ok(y) = i32::try_from(x) { pool.push(i32v(y)); }
            if let Ok(y) = i16::try_from(x) { pool.push(i16v(y)); }
            if x >= 0 { pool.push(u64v(x as u64)); pool.push(u128v(x as u128)); }
            pool.push(i128v(x as i128));
            pool.push(f64v(x as f64));
            pool.push(f32v(x as f32));
            if let Some(u) = (x as i128).checked_mul(1_000_000_000) { pool.push(dec(u)); }
            pool.push(dec(x as i128)); // x * 10^-9
        }
        for f in [0.5, -0.5, 0.1, 1e-9, 1.000000001, f64::NAN, f64::INFINITY, f64::NEG_INFINITY, -0.0, 1e30] {
            pool.push(f64v(f));
            pool.push(f32v(f as f32));
        }
        pool.push(u128v(u128::MAX));
        pool.push(i128v(i128::MIN));
        pool.push(dec(i128::MAX));
        pool.push(dec(i128::MIN));
        pool.push(dec(100_000_000));
        pool.push(dec(1_000_000_001));
        pool.push(cell(10_000_000_149_011_612, 17));
        pool.push(cell(10_000_000_000_000_001, 17));
        pool.push(cell(90_071_992_547_409_921, 1));
        pool.push(cell(1, 38));
        // Between the double 2^63's exact value (…808) and its shortest text
        // (…6000): an integer and a NUMERIC that must agree against it.
        pool.push(i128v(9_223_372_036_854_775_900));
        pool.push(cell(9_223_372_036_854_775_900, 0));

        let c = |a: &Value, b: &Value| compare_total(a, b).expect("numbers always compare");
        for a in &pool {
            for b in &pool {
                assert_eq!(c(a, b), c(b, a).reverse(), "antisymmetry {:?} {:?}", a, b);
            }
        }
        for a in &pool {
            for b in &pool {
                let ab = c(a, b);
                for x in &pool {
                    let bx = c(b, x);
                    if ab == bx || bx == Ordering::Equal {
                        assert_eq!(c(a, x), ab, "transitivity {:?} {:?} {:?}", a, b, x);
                    } else if ab == Ordering::Equal {
                        assert_eq!(c(a, x), bx, "transitivity {:?} {:?} {:?}", a, b, x);
                    }
                }
            }
        }
        // And a sort with this comparator is consistent: sorted twice from
        // different starting orders, the keys come out in the same sequence.
        let mut forward = pool.clone();
        let mut backward: Vec<Value> = pool.iter().rev().cloned().collect();
        forward.sort_by(|a, b| c(a, b));
        backward.sort_by(|a, b| c(a, b));
        for (a, b) in forward.iter().zip(&backward) {
            assert_eq!(c(a, b), Ordering::Equal);
        }
    }
}

#[cfg(test)]
mod column_value_bench {
    use super::*;
    use crate::core::row::row::Column;
    use crate::memory_pool::MEMORY_POOL;

    /// `column_value` as it was: the schema cloned into a SmallVec and the
    /// companion's name built with `format!`, once per call.
    fn column_value_reference(field: &SchemaField, row: &Row, schema: &[SchemaField]) -> Value {
        let sv: SmallVec<[SchemaField; 20]> = schema.iter().cloned().collect();
        let name = crate::core::rql::nullable::flag_column_name(&field.name);
        let flag = sv.iter().find(|f| f.name.eq_ignore_ascii_case(&name) && !f.is_deleted);
        if let Some(flag) = flag {
            let is_null = row
                .columns
                .iter()
                .find(|c| u64::from(c.schema_id) == flag.write_order)
                .map(|c| crate::core::rql::nullable::flag_is_set(c.data.into_slice()))
                .unwrap_or(false);
            if is_null {
                return Value::Null;
            }
        }
        match row.columns.iter().find(|c| u64::from(c.schema_id) == field.write_order) {
            Some(column) if column.column_type == DbType::NULL => Value::Null,
            Some(column) => Value::Data {
                bytes: column.data.into_slice().to_vec(),
                db_type: field.db_type.clone(),
            },
            None => Value::Null,
        }
    }

    fn fixture(rows: usize) -> (Vec<SchemaField>, Vec<Row>) {
        let names: Vec<(String, DbType)> = vec![
            ("id".into(), DbType::I64),
            ("customer_name".into(), DbType::STRING),
            ("a".into(), DbType::I64),
            ("__null_a".into(), DbType::BOOL),
            ("b".into(), DbType::I64),
            ("__null_b".into(), DbType::BOOL),
            ("shipping_address".into(), DbType::STRING),
            ("created_at".into(), DbType::DATETIME),
            ("status_description".into(), DbType::STRING),
            ("updated_by_user".into(), DbType::STRING),
        ];
        let schema: Vec<SchemaField> = names
            .iter()
            .enumerate()
            .map(|(i, (n, t))| SchemaField::new(n.clone(), t.clone(), t.get_size(), 0, i as u64, false))
            .collect();
        let col = |id: u64, ty: DbType, bytes: &[u8]| {
            let mut mb = MEMORY_POOL.acquire(bytes.len());
            mb.into_slice_mut().copy_from_slice(bytes);
            Column { schema_id: crate::core::row::row::schema_id_of(id), data: mb, column_type: ty }
        };
        let rows = (0..rows as i64)
            .map(|i| {
                let mut columns: crate::core::row::row::RowColumns = smallvec::SmallVec::new();
                columns.push(col(2, DbType::I64, &(i % 1000).to_le_bytes()));
                columns.push(col(3, DbType::BOOL, &[0]));
                columns.push(col(4, DbType::I64, &(i % 7).to_le_bytes()));
                columns.push(col(5, DbType::BOOL, &[0]));
                Row { position: 0, length: 0, columns }
            })
            .collect();
        (schema, rows)
    }

    /// Expression-heavy projections over 1M rows.
    ///
    /// Kept for the next attempt at cheaper value bytes. Backing
    /// `Value::Data` with `SmallVec<[u8; 16]>` (no allocation for a number, a
    /// UUID or short text) measured no win against the same build with every
    /// value on the heap, interleaved 3x on 2026-10-08: allocation is not where
    /// these per-row costs are, and the inline/heap branch on every access ate
    /// the rest. So `Vec<u8>` stays. `cargo test --release -p rasterizeddb_core --lib --
    /// --ignored expression_projection_bench --nocapture`.
    #[test]
    #[ignore]
    fn expression_projection_bench() {
        use std::hint::black_box;
        let (schema, rows) = fixture(1_000_000);
        let exprs = [
            "a * b + 1",
            "COALESCE(a, 0) * 2 - b",
            "CASE WHEN a > 500 THEN a ELSE b END",
            "GREATEST(a, b, 7) + LEAST(a, b)",
        ];
        for round in 0..5 {
            let mut line = format!("round {round}:");
            for text in exprs {
                let expr = parse(text, &schema).unwrap();
                let t = std::time::Instant::now();
                let mut n = 0usize;
                for row in &rows {
                    if let Value::Data { bytes, .. } = eval(&expr, black_box(row), &schema).unwrap() {
                        n += bytes.len();
                    }
                }
                black_box(n);
                line.push_str(&format!("  [{text}] {:>8.2?}", t.elapsed()));
            }
            println!("{line}");
        }
    }

    /// `SUM(a * b)`'s per-row work over 1M rows, old `column_value` against
    /// new, interleaved. `cargo test --release -p rasterizeddb_core --lib --
    /// --ignored column_value_sum_bench --nocapture`.
    #[test]
    #[ignore]
    fn column_value_sum_bench() {
        use std::hint::black_box;
        let (schema, rows) = fixture(1_000_000);
        let a = schema[2].clone();
        let b = schema[4].clone();
        let expr = parse("a * b", &schema).unwrap();
        let sum = |v: Value| as_i64(&v).unwrap_or(0) as i128;
        for round in 0..5 {
            let t = std::time::Instant::now();
            let mut s_old = 0i128;
            for row in &rows {
                let x = column_value_reference(&a, black_box(row), &schema);
                let y = column_value_reference(&b, row, &schema);
                s_old += sum(arith(&x, ArithOp::Mul, &y).unwrap());
            }
            let old = t.elapsed();
            let t = std::time::Instant::now();
            let mut s_new = 0i128;
            for row in &rows {
                let x = column_value(&a, black_box(row), &schema);
                let y = column_value(&b, row, &schema);
                s_new += sum(arith(&x, ArithOp::Mul, &y).unwrap());
            }
            let new = t.elapsed();
            let t = std::time::Instant::now();
            let mut s_eval = 0i128;
            for row in &rows {
                s_eval += sum(eval(&expr, black_box(row), &schema).unwrap());
            }
            let full = t.elapsed();
            assert_eq!(s_old, s_new);
            assert_eq!(s_old, s_eval);
            println!("round {round}: old {old:>9.2?}  new {new:>9.2?}  eval(a*b) {full:>9.2?}");
        }
    }
}

#[cfg(test)]
mod case_nesting_tests {
    use super::*;

    /// The operators a `CASE` arm holds are the arm's: the block is one term
    /// of what surrounds it, and an inner block's `END` closes only itself.
    #[test]
    fn a_case_block_nests_like_a_parenthesis() {
        let text = "CASE WHEN a > 1 THEN 'r' || b ELSE CASE WHEN c THEN 1 END END";
        assert!(is_case_block(text));
        assert_eq!(top_level_concat(text), None);
        assert!(!is_case_block("CASE WHEN a THEN 1 END + CASE WHEN b THEN 2 END"));
        let sum = "CASE WHEN a THEN 1 END + CASE WHEN b THEN 2 END";
        assert_eq!(top_level_arith(sum).map(|(at, _)| at), Some(sum.find(" + ").unwrap() + 1));
        let concat = "'<' || CASE WHEN a THEN 'x' || 'y' END || '>'";
        assert_eq!(top_level_concat(concat), Some(concat.rfind("||").unwrap()));
        assert_eq!(case_block_end("CASE WHEN a THEN 'end' END x"), Some(26));
        assert_eq!(top_level_structural("d ? 'a'"), Some((2, "?")));
        assert_eq!(top_level_structural("d ?| ARRAY['a']"), Some((2, "?|")));
        assert_eq!(top_level_structural("r @> 3"), Some((2, "@>")));
        assert_eq!(top_level_structural("3 <@ r"), Some((2, "<@")));
        assert_eq!(top_level_structural("a && b"), Some((2, "&&")));
        assert_eq!(top_level_structural("ip <<= n"), Some((3, "<<=")));
        assert_eq!(top_level_structural("(d ? 'a')"), None);
        assert_eq!(top_level_structural("'a ? b'"), None);
        assert_eq!(top_level_structural("a << b"), None);
        assert_eq!(top_level_bitwise("a & 1"), Some((2, "&")));
        assert_eq!(top_level_bitwise("a & b | c"), Some((6, "|")));
        assert_eq!(top_level_bitwise("1 << 2 + 1"), Some((2, "<<")));
        assert_eq!(top_level_bitwise("x >> 1"), Some((2, ">>")));
        for not_bitwise in [
            "a && b", "d ?& k", "d ?| k", "a || b", "d #> '{a}'", "d #>> '{a}'", "d #- '{a}'", "d->>'k'", "a <<= b",
            "a >>= b", "a <<| b", "a |>> b", "|/ 4", "a &< b", "a &> b", "p <-> q", "(a & b)", "'a & b'", "~5",
        ] {
            assert_eq!(top_level_bitwise(not_bitwise), None, "{not_bitwise}");
        }
        assert_eq!(top_level_cast("CASE WHEN a THEN 1::text END"), None);
        assert_eq!(top_level_cast("(CASE WHEN a THEN 1 END)::text"), Some(24));
    }

    /// One literal, not two: `'DE', 'A'` opens and closes with a quote and is
    /// still a list.
    #[test]
    fn only_one_quoted_literal_reads_as_a_string() {
        assert!(is_one_literal("'DE'"));
        assert!(is_one_literal("'it''s'"));
        assert!(is_one_literal("''"));
        assert!(!is_one_literal("'DE', 'A'"));
        assert!(!is_one_literal("'a''") && !is_one_literal("'") && !is_one_literal("a'") && !is_one_literal(""));
        assert!(parse("'DE', 'A'", &[]).is_err());
        assert!(matches!(
            parse("B'1010'", &[]),
            Ok(Expr::Literal { db_type: DbType::BIT, .. })
        ));
    }
}

#[cfg(test)]
mod nested_reading_tests {
    use super::*;
    use crate::core::cancel::{self, STATEMENT_CANCEL, StatementCancel};
    use std::sync::Arc;

    fn nested(core: &str, before: &str, after: &str, levels: usize) -> String {
        format!("{}{core}{}", before.repeat(levels), after.repeat(levels))
    }

    /// `test` on a stack of a worker's size: frames are larger in a build
    /// without optimization.
    fn on_a_stack(test: impl FnOnce() + Send + 'static) {
        std::thread::Builder::new().stack_size(256 << 20).spawn(test).unwrap().join().unwrap();
    }

    /// What `text` is read as by a statement whose time is over, which is
    /// asked only once it has read more than any written statement has; and
    /// the error it keeps.
    fn read_late(text: &str) -> (Result<Expr, String>, Option<&'static str>) {
        let signal = Arc::new(StatementCancel::new(Some(std::time::Instant::now())));
        STATEMENT_CANCEL.sync_scope(signal, || (parse(text, &[]), cancel::out_of_memory()))
    }

    /// A condition in a condition is read once at every level: read twice,
    /// forty levels had no end.
    #[test]
    fn a_nested_condition_is_read_once() {
        on_a_stack(|| {
            for (core, before, after) in [
                ("true", "(", " IS TRUE)"),
                ("true", "(", " = true)"),
                ("true", "(true = ", ")"),
                ("true", "CASE WHEN ", " THEN true ELSE false END"),
                ("true", "(1 BETWEEN 0 AND ", "::int)"),
                ("1", "(", " IS NULL)"),
                ("true", "(", "::text LIKE 't%')"),
            ] {
                let text = nested(core, before, after, 40);
                let (read, ended) = read_late(&text);
                assert!(read.is_ok(), "{before}: {read:?}");
                assert_eq!(ended, None, "{before}");
            }
        });
    }

    /// One written out for each value it is compared with doubles at every
    /// level, and ends with its statement, whatever its readers make of the
    /// error; the next statement on the thread is read.
    #[test]
    fn a_reading_without_an_end_ends_with_its_statement() {
        on_a_stack(|| {
            for (before, after) in [
                ("(", "::int BETWEEN 0 AND 1)"),
                ("(", " IS DISTINCT FROM true)"),
                ("(", " IN (true, false))"),
            ] {
                let (read, ended) = read_late(&nested("true", before, after, 40));
                assert!(read.is_err(), "{after}");
                assert_eq!(ended, Some("canceling statement due to statement timeout"), "{after}");
                assert!(read_late("1 + 1").0.is_ok(), "{after}");
            }
        });
    }

    /// Nobody asks a statement without a time limit to stop: what is read
    /// over and over for its length alone is refused, before it fills the
    /// memory, and a long expression that is read once is not.
    #[test]
    fn a_reading_out_of_proportion_is_refused() {
        on_a_stack(|| {
            let signal = Arc::new(StatementCancel::new(None));
            STATEMENT_CANCEL.sync_scope(signal, || {
                assert!(parse(&vec!["1"; 20_000].join(" + "), &[]).is_ok());
                assert_eq!(cancel::out_of_memory(), None);
                assert!(parse(&nested("true", "(", " IN (true, false))", 40), &[]).is_err());
                let ended = cancel::out_of_memory().expect("not refused");
                assert!(ended.starts_with(crate::core::stack_limit::MESSAGE), "{ended}");
                assert!(parse("1 + 1", &[]).is_err());
            });
            assert!(parse("1 + 1", &[]).is_ok());
        });
    }

    /// A stored expression read for a write is read whole, also by a
    /// statement whose reading has ended; and an ordinary amount of reading
    /// is not counted as memory.
    #[test]
    fn a_step_that_may_not_end_reads_whole() {
        on_a_stack(|| {
            let signal = Arc::new(StatementCancel::new(Some(std::time::Instant::now())));
            STATEMENT_CANCEL.sync_scope(signal.clone(), || {
                for _ in 0..2_000 {
                    assert!(parse("1 + 1", &[]).is_ok());
                }
                assert_eq!(signal.holding(), 0);
                assert!(parse(&nested("true", "(", " IN (true, false))", 40), &[]).is_err());
                assert!(cancel::out_of_memory().is_some());
                {
                    let _whole = cancel::unbroken();
                    assert_eq!(cancel::out_of_memory(), None);
                    assert!(parse("1 + 1", &[]).is_ok());
                }
                assert!(cancel::out_of_memory().is_some());
            });
        });
    }

    /// One side of an IS DISTINCT that holds another is the same condition
    /// read again as copied.
    #[test]
    fn a_nested_is_distinct_keeps_its_answer() {
        let holds = |text: &str| eval_cond(&parse_cond(text, &[]).unwrap(), &Row::default(), &[]).unwrap();
        assert!(holds("(1 IS DISTINCT FROM 2) IS DISTINCT FROM false"));
        assert!(!holds("(1 IS DISTINCT FROM 2) IS DISTINCT FROM true"));
        assert!(holds("NULL IS DISTINCT FROM (1 IS DISTINCT FROM 1)"));
        assert!(holds("(NULL IS DISTINCT FROM 1) IS NOT DISTINCT FROM (1 IS DISTINCT FROM NULL)"));
    }

    /// The boolean a condition in parentheses is keeps its three values, and
    /// what only looks like it is a CASE of its own.
    #[test]
    fn a_condition_as_a_value_keeps_its_three_values() {
        let truth = |text: &str| matches!(parse(text, &[]).unwrap(), Expr::Truth(_));
        assert!(truth("(1 = 2)"));
        assert!(truth("CASE WHEN 1 = 2 THEN TRUE WHEN NOT (1 = 2) THEN FALSE END"));
        assert!(!truth("CASE WHEN 1 = 2 THEN TRUE WHEN NOT (1 = 3) THEN FALSE END"));
        assert!(!truth("CASE WHEN 1 = 2 THEN FALSE WHEN NOT (1 = 2) THEN TRUE END"));
        assert!(!truth("CASE WHEN 1 = 2 THEN TRUE WHEN NOT (1 = 2) THEN FALSE ELSE FALSE END"));
    }
}
