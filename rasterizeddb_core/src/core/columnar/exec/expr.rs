//! Bound expressions and their evaluation over a batch, vector at a time.
//!
//! Binding gives every expression one engine type ([`Ty`]) and resolves
//! untyped string literals against the other side of a comparison (a date
//! column compared with `'1995-01-01'` compares dates). Anything it does not
//! know is an error, and the statement goes to the row executor.

use std::borrow::Cow;

use rasterizeddb_asm::vec64;

use crate::simds::cpu::kernels;

use super::room;
use super::value::*;
use crate::core::session_zone::SessionZone;
use crate::core::columnar::sql::ast::{BinOp, Expr, Ident, Literal, TypeName, UnOp};
use crate::core::columnar::sql::parser::{LABEL_AT, LABEL_OF};
use crate::core::db_type::DbType;

const DAY_US: i64 = 86_400_000_000;
/// Days from 1970-01-01 to 2000-01-01.
const PG_EPOCH_DAYS: i64 = 10_957;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Arith {
    Add,
    Sub,
    Mul,
    Div,
    Mod,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Cmp {
    Eq,
    Ne,
    Lt,
    Le,
    Gt,
    Ge,
}

impl Cmp {
    /// The same comparison as the kernels name it.
    pub fn kernel(self) -> rasterizeddb_asm::select::Cmp {
        use rasterizeddb_asm::select::Cmp as K;
        match self {
            Cmp::Eq => K::Eq,
            Cmp::Ne => K::Ne,
            Cmp::Lt => K::Lt,
            Cmp::Le => K::Le,
            Cmp::Gt => K::Gt,
            Cmp::Ge => K::Ge,
        }
    }

    fn holds(self, o: std::cmp::Ordering) -> bool {
        use std::cmp::Ordering::*;
        match self {
            Cmp::Eq => o == Equal,
            Cmp::Ne => o != Equal,
            Cmp::Lt => o == Less,
            Cmp::Le => o != Greater,
            Cmp::Gt => o == Greater,
            Cmp::Ge => o != Less,
        }
    }

    fn flip(self) -> Cmp {
        match self {
            Cmp::Lt => Cmp::Gt,
            Cmp::Le => Cmp::Ge,
            Cmp::Gt => Cmp::Lt,
            Cmp::Ge => Cmp::Le,
            c => c,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Field {
    Year,
    Month,
    Day,
    Quarter,
    Dow,
    Doy,
    Hour,
    Minute,
    Second,
    Epoch,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Bits {
    And,
    Or,
    Xor,
    Not,
    Left,
    Right,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Func {
    Upper,
    Lower,
    Abs,
    Length,
    Coalesce,
    Round,
    /// `trunc(x, places)`: cut toward zero, no rounding.
    Cut,
    /// `x LIKE pattern`, the pattern each row's own.
    LikeBy,
    /// An operator of the bits of integers, and the bytes of its answer.
    Bit(Bits, u32),
    Trim,
    Ltrim,
    Rtrim,
    Left,
    Right,
    Replace,
    Strpos,
    StartsWith,
    SplitPart,
    Floor,
    Ceil,
    Greatest,
    Least,
    /// `date_trunc` of a timestamp.
    Trunc(Unit),
    /// An instant (`timestamptz`) as the session's wall clock (`timestamp`).
    ToWall(SessionZone),
    /// A wall clock as the instant it names in the session's zone.
    ToInstant(SessionZone),
    /// `date_trunc` of an instant to an hour or less, on the session's wall
    /// clock: the offset stays the instant's own.
    TruncOnWall(i64, SessionZone),
    /// `to_timestamp(seconds)`: the instant so many seconds after 1970.
    ToTimestamp,
    /// inet containment: `a <<= b` (`strict`: `<<`); `reversed`: `>>=`/`>>`.
    InetWithin { strict: bool, reversed: bool },
    /// A function the row executor computes, on each row's values
    /// ([`row_function`]): its answers and errors are that executor's.
    Row(crate::core::rql::expr::TextFunc),
}

/// An instant as the session's wall clock; any other value as it is. Under
/// UTC, where the two are one number, the value itself, so that a session of
/// that zone prunes and folds as it did.
fn to_wall(b: BE) -> BE {
    let zone = crate::core::session_zone::current();
    if zone.is_utc() || b.ty != Ty::Ts || b.db != DbType::DATETIME {
        return b;
    }
    BE { k: K::Func(Func::ToWall(zone), vec![b]), ty: Ty::Ts, db: DbType::TIMESTAMP }.folded()
}

/// A `timestamp` or a date as the instant it names in the session's zone.
pub fn to_instant(b: BE) -> Result<BE, String> {
    let zone = crate::core::session_zone::current();
    if zone.is_utc() || !(b.ty == Ty::Date || b.ty == Ty::Ts && b.db != DbType::DATETIME) {
        return Ok(b);
    }
    let b = cast(b, Ty::Ts)?;
    Ok(BE { k: K::Func(Func::ToInstant(zone), vec![b]), ty: Ty::Ts, db: DbType::DATETIME }.folded())
}

/// Two dated operands in one kind: beside an instant, a `timestamp` or a date
/// is an instant and a text is read as one.
pub fn in_one_zone(l: BE, r: BE) -> Result<(BE, BE), String> {
    if crate::core::session_zone::current().is_utc() {
        return Ok((l, r));
    }
    let instant = |b: &BE| b.ty == Ty::Ts && b.db == DbType::DATETIME;
    let wall = |b: &BE| b.ty == Ty::Ts && b.db != DbType::DATETIME;
    let read = |b: BE, zoned: bool| -> Result<BE, String> {
        let K::Lit(Scalar::Str(text)) = &b.k else { return if zoned { to_instant(b) } else { Ok(b) } };
        let text = std::str::from_utf8(text).map_err(|_| "literal is not UTF-8")?;
        use crate::core::value_codec::{parse_timestamp_local_us, parse_timestamp_us};
        let us = if zoned { parse_timestamp_us(text) } else { parse_timestamp_local_us(text) }.ok_or_else(|| format!("bad timestamp {text:?}"))?;
        Ok(BE { k: K::Lit(Scalar::Int(us)), ty: Ty::Ts, db: if zoned { DbType::DATETIME } else { DbType::TIMESTAMP } })
    };
    Ok(if instant(&l) {
        (l, read(r, true)?)
    } else if instant(&r) {
        (read(l, true)?, r)
    } else if wall(&l) {
        (l, read(r, false)?)
    } else if wall(&r) {
        (read(l, false)?, r)
    } else {
        (l, r)
    })
}

/// The row executor's function `name` of `n` arguments the engine calls
/// ([`Func::Row`]), with the type it answers in: `Ty::F64` takes its
/// numbers as doubles.
fn row_function(name: &str, n: usize) -> Option<(crate::core::rql::expr::TextFunc, Ty)> {
    use crate::core::rql::expr::TextFunc;
    let ty = match name {
        "MD5" | "REVERSE" | "INITCAP" | "REPEAT" | "TRANSLATE" | "REGEXP_REPLACE" | "TO_HEX" | "CHR" | "QUOTE_LITERAL"
        | "CONCAT_WS" | "FORMAT" | "TO_CHAR" | "HOST" | "ABBREV" | "REGEXP_SUBSTR" | "OVERLAY" | "LPAD" | "RPAD"
        | "SIMILAR_TO_ESCAPE" | "ENCODE" | "CONVERT_FROM" | "JSON_BUILD_OBJECT" | "JSON_BUILD_ARRAY" | "__RDB_ROW_KEY"
        | "__RDB_CI_KEY" | "__RDB_CI_AI_KEY" => Ty::Str,
        "SHA224" | "SHA256" | "SHA384" | "SHA512" | "DECODE" | "CONVERT_TO" => Ty::Raw(Raw::Bytea),
        "ASCII" | "REGEXP_COUNT" | "WIDTH_BUCKET" => Ty::Int,
        "POWER" | "POW" | "SQRT" | "CBRT" | "EXP" | "LN" | "SIN" | "COS" | "TAN" | "COT" | "ASIN" | "ACOS" | "ATAN" | "ATAN2"
        | "SINH" | "COSH" | "TANH" | "ASINH" | "ACOSH" | "ATANH" | "DEGREES" | "RADIANS" | "PI" => Ty::F64,
        "LOG" if n == 1 => Ty::F64,
        "REGEXP_LIKE" | "__RDB_REGEXP" => Ty::Bool,
        "MAKE_DATE" => Ty::Date,
        _ => return None,
    };
    let f = match name {
        "REGEXP_LIKE" | "__RDB_REGEXP" if (2..=3).contains(&n) => TextFunc::RegexpLike,
        "LPAD" if (2..=3).contains(&n) => TextFunc::Lpad,
        "RPAD" if (2..=3).contains(&n) => TextFunc::Rpad,
        "SIMILAR_TO_ESCAPE" if (1..=2).contains(&n) => TextFunc::SimilarToEscape,
        "__RDB_CI_KEY" if n == 1 => TextFunc::CiKey,
        "__RDB_CI_AI_KEY" if n == 1 => TextFunc::CiAiKey,
        "REGEXP_LIKE" | "__RDB_REGEXP" | "LPAD" | "RPAD" | "SIMILAR_TO_ESCAPE" | "__RDB_CI_KEY" | "__RDB_CI_AI_KEY" => return None,
        _ => TextFunc::Pg(crate::core::rql::pg_functions::lookup(name, n)?.ok()?),
    };
    Some((f, ty))
}

/// A value of the engine's as the row executor's.
fn row_value(s: &Scalar, ty: Ty, db: &DbType) -> Result<crate::core::rql::expr::Value, String> {
    use crate::core::rql::expr::Value;
    let data = |bytes: Vec<u8>, db_type: DbType| Value::Data { bytes, db_type };
    Ok(match (s, ty) {
        (Scalar::Null, _) => Value::Null,
        (Scalar::Bool(b), _) => data(vec![*b as u8], DbType::BOOL),
        (Scalar::F64(v), _) if *db == DbType::F32 => data((*v as f32).to_le_bytes().to_vec(), DbType::F32),
        (Scalar::F64(v), _) => data(v.to_le_bytes().to_vec(), DbType::F64),
        (Scalar::Str(b), Ty::Raw(_)) => data(b.clone(), db.clone()),
        // A `json` argument is written into a document as it is.
        (Scalar::Str(b), _) => data(b.clone(), if *db == DbType::JSONTEXT { DbType::JSONTEXT } else { DbType::STRING }),
        // (The row format's date is big-endian: `pg_types::format_date`.)
        (Scalar::Int(v), Ty::Date) => data((*v as i32).to_be_bytes().to_vec(), DbType::DATE),
        (Scalar::Int(v), Ty::Iv) => data(crate::core::pg_types::encode_interval(crate::core::pg_types::interval_between(*v)), DbType::INTERVAL),
        (Scalar::Int(v), Ty::Ts) => data(v.to_le_bytes().to_vec(), if *db == DbType::DATETIME { DbType::DATETIME } else { DbType::TIMESTAMP }),
        (Scalar::Int(v), _) => {
            let db = match db {
                DbType::I8 | DbType::I16 | DbType::I32 | DbType::I64 => db.clone(),
                _ => DbType::I64,
            };
            let crate::core::columnar::types::Class::Int { width, big_endian, .. } = crate::core::columnar::types::class_of(&db) else {
                return Err("an integer of this width".into());
            };
            let w = width as usize;
            data(if big_endian { v.to_be_bytes()[8 - w..].to_vec() } else { v.to_le_bytes()[..w].to_vec() }, db)
        }
        (Scalar::Dec(v), _) => data(v.to_le_bytes().to_vec(), DbType::DECIMAL),
        (Scalar::Num(v), _) => data(v.to_cell_array().to_vec(), DbType::DECIMAL),
    })
}

/// The row executor's answer as a value of type `ty`.
fn engine_value(v: crate::core::rql::expr::Value, ty: Ty) -> Result<Scalar, String> {
    use crate::core::rql::expr::Value;
    let Value::Data { bytes, db_type } = v else { return Ok(Scalar::Null) };
    let le = |n: usize| bytes.get(..n).map(|b| { let mut a = [0u8; 8]; a[..n].copy_from_slice(b); a });
    Ok(match (ty, bytes.len()) {
        (Ty::Str | Ty::Raw(Raw::Bytea), _) => Scalar::Str(bytes),
        (Ty::Bool, _) => Scalar::Bool(bytes.first().is_some_and(|b| *b != 0)),
        (Ty::F64, 8) if db_type == DbType::F64 => Scalar::F64(f64::from_le_bytes(le(8).unwrap())),
        // (Big-endian, as [`row_value`] writes one.)
        (Ty::Date, 4) => Scalar::Int(i32::from_be_bytes(le(4).unwrap()[..4].try_into().unwrap()) as i64),
        (Ty::F64, 4) if db_type == DbType::F32 => Scalar::F64(f32::from_le_bytes(le(4).unwrap()[..4].try_into().unwrap()) as f64),
        (Ty::Int, 8) => Scalar::Int(i64::from_le_bytes(le(8).unwrap())),
        (Ty::Int, 4) => Scalar::Int(i32::from_le_bytes(le(4).unwrap()[..4].try_into().unwrap()) as i64),
        (Ty::Int, 2) => Scalar::Int(i16::from_le_bytes(le(2).unwrap()[..2].try_into().unwrap()) as i64),
        _ => return Err(format!("a function answered a {db_type:?} where a {ty:?} was expected")),
    })
}

/// What `date_trunc` cuts to.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Unit {
    /// So many microseconds, from midnight.
    Micros(i64),
    Week,
    /// So many months, from January.
    Months(i64),
    /// So many years.
    Years(i64),
    /// `time_bucket`: so many microseconds, counted from an origin.
    Bin { width: i64, origin: i64 },
    /// So many months, counted from one (months since year 0).
    MonthBin { months: i64, origin: i64 },
}

#[derive(Clone, Debug)]
pub enum K {
    Col(usize),
    Lit(Scalar),
    Arith(Arith, Box<BE>, Box<BE>),
    /// A date or timestamp moved by an interval (signed).
    Shift { e: Box<BE>, months: i64, days: i64, micros: i64 },
    Cmp(Cmp, Box<BE>, Box<BE>),
    /// Two stored cells of the type `db` ([`Ty::only_shown`]), compared as the
    /// row executor compares them: each a column or a constant.
    CellCmp { cmp: Cmp, db: DbType, l: Box<BE>, r: Box<BE> },
    And(Vec<BE>),
    Or(Vec<BE>),
    Not(Box<BE>),
    IsNull(Box<BE>, bool),
    InList(Box<BE>, Vec<Scalar>, bool),
    Like(Box<BE>, Like, bool),
    Case(Vec<(BE, BE)>, Option<Box<BE>>),
    Cast(Box<BE>),
    /// `::numeric(p, s)`: a decimal rounded to `places`, refused past
    /// `digits`.
    Fit { e: Box<BE>, digits: u32, places: u32 },
    Extract(Field, Box<BE>),
    Substr(Box<BE>, Box<BE>, Option<Box<BE>>),
    Neg(Box<BE>),
    Concat(Box<BE>, Box<BE>),
    Func(Func, Vec<BE>),
}

/// A bound expression: what it computes and the type it computes it in.
#[derive(Clone, Debug)]
pub struct BE {
    pub k: K,
    pub ty: Ty,
    pub db: DbType,
}

impl BE {
    pub fn new(k: K, ty: Ty) -> BE {
        BE { k, ty, db: ty.db() }
    }

    pub fn col(i: usize, ty: Ty, db: DbType) -> BE {
        BE { k: K::Col(i), ty, db }
    }

    pub fn lit(s: Scalar, ty: Ty) -> BE {
        BE::new(K::Lit(s), ty)
    }

    /// NULL, of a column's type.
    pub fn null(ty: Ty, db: DbType) -> BE {
        BE { k: K::Lit(Scalar::Null), ty, db }
    }

    pub fn is_const(&self) -> bool {
        matches!(self.k, K::Lit(_))
    }

    /// Every column index the expression reads.
    pub fn columns(&self, out: &mut Vec<usize>) {
        match &self.k {
            K::Col(i) => {
                if !out.contains(i) {
                    out.push(*i)
                }
            }
            K::Lit(_) => {}
            K::Arith(_, a, b) | K::Cmp(_, a, b) | K::CellCmp { l: a, r: b, .. } | K::Concat(a, b) => {
                a.columns(out);
                b.columns(out);
            }
            K::Shift { e, .. } | K::Fit { e, .. } | K::Not(e) | K::IsNull(e, _) | K::InList(e, _, _) | K::Like(e, _, _) | K::Cast(e)
            | K::Extract(_, e) | K::Neg(e) => e.columns(out),
            K::And(v) | K::Or(v) | K::Func(_, v) => v.iter().for_each(|e| e.columns(out)),
            K::Case(w, o) => {
                for (a, b) in w {
                    a.columns(out);
                    b.columns(out);
                }
                if let Some(o) = o {
                    o.columns(out);
                }
            }
            K::Substr(a, b, c) => {
                a.columns(out);
                b.columns(out);
                if let Some(c) = c {
                    c.columns(out);
                }
            }
        }
    }

    /// Whether it does with a value that is [only shown](Ty::only_shown) what
    /// the engine cannot: anything but show it, pick it (a CASE's branch, all
    /// of them of one type), tell whether it is NULL and compare it as a cell.
    pub fn looks_inside(&self) -> bool {
        let held = |e: &BE| e.ty.only_shown() || e.looks_inside();
        match &self.k {
            K::Col(_) => false,
            K::Lit(s) => self.ty.only_shown() && !s.is_null(),
            K::CellCmp { l, r, .. } => [l, r].into_iter().any(|e| !e.is_const() && e.looks_inside()),
            K::IsNull(e, _) => e.looks_inside(),
            K::Case(arms, otherwise) => {
                let of = |v: &BE| v.looks_inside() || v.ty.only_shown() != self.ty.only_shown();
                arms.iter().any(|(c, v)| held(c) || of(v)) || otherwise.as_ref().is_some_and(|o| of(o))
            }
            _ if self.ty.only_shown() => true,
            // (A document's text is worked out from its stored form.)
            K::Cast(e) if self.ty == Ty::Str && is_document(e) => e.looks_inside(),
            K::Arith(_, a, b) | K::Cmp(_, a, b) | K::Concat(a, b) => held(a) || held(b),
            K::Shift { e, .. } | K::Fit { e, .. } | K::Not(e) | K::InList(e, _, _) | K::Like(e, _, _) | K::Cast(e) | K::Extract(_, e)
            | K::Neg(e) => held(e),
            K::And(v) | K::Or(v) | K::Func(_, v) => v.iter().any(held),
            K::Substr(a, b, c) => held(a) || held(b) || c.as_ref().is_some_and(|c| held(c)),
        }
    }

    /// Whether a text it computes may be much longer than those it is of.
    pub fn widens(&self) -> bool {
        if matches!(self.k, K::Concat(..) | K::Func(Func::Replace | Func::Row(_), _)) || matches!(&self.k, K::Cast(e) if is_document(e)) {
            return true;
        }
        let mut found = false;
        if !matches!(self.k, K::Col(_) | K::Lit(_)) {
            self.map(&mut |e| {
                found |= e.widens();
                BE::null(e.ty, e.db.clone())
            });
        }
        found
    }

    /// Whether `f` holds of one directly under it.
    fn under(&self, f: &dyn Fn(&BE) -> bool) -> bool {
        match &self.k {
            K::Col(_) | K::Lit(_) => false,
            K::Arith(_, a, b) | K::Cmp(_, a, b) | K::Concat(a, b) => f(a) || f(b),
            K::CellCmp { l, r, .. } => f(l) || f(r),
            K::Shift { e, .. } | K::Fit { e, .. } | K::Not(e) | K::IsNull(e, _) | K::InList(e, _, _) | K::Like(e, _, _) | K::Cast(e)
            | K::Extract(_, e) | K::Neg(e) => f(e),
            K::And(v) | K::Or(v) | K::Func(_, v) => v.iter().any(|e| f(e)),
            K::Case(w, o) => w.iter().any(|(a, b)| f(a) || f(b)) || o.as_ref().is_some_and(|o| f(o)),
            K::Substr(a, b, c) => f(a) || f(b) || c.as_ref().is_some_and(|c| f(c)),
        }
    }

    /// Whether it, or one it is computed from, is a text made of its
    /// arguments, which may be many times as long.
    pub fn holds_made_text(&self) -> bool {
        let text = matches!(self.ty, Ty::Str | Ty::Raw(_));
        (text && matches!(self.k, K::Func(Func::Row(_) | Func::Replace, _))) || self.under(&|e| e.holds_made_text())
    }

    /// Whether its values are such texts, or texts made of them.
    pub fn makes_text(&self) -> bool {
        matches!(self.ty, Ty::Str | Ty::Raw(_)) && self.holds_made_text()
    }

    /// The expression with every column index mapped through `f`.
    pub fn remap(&self, f: &dyn Fn(usize) -> usize) -> BE {
        match self.k {
            K::Col(i) => BE::col(f(i), self.ty, self.db.clone()),
            _ => self.map(&mut |e| e.remap(f)),
        }
    }

    /// The expression with `f`'s answer in the place of each column.
    pub fn with(&self, f: &dyn Fn(usize) -> BE) -> BE {
        match self.k {
            K::Col(i) => f(i),
            _ => self.map(&mut |e| e.with(f)),
        }
    }

    /// The expression with each one directly under it mapped through `f`.
    pub fn map(&self, f: &mut dyn FnMut(&BE) -> BE) -> BE {
        let mut r = |e: &BE| Box::new(f(e));
        let k = match &self.k {
            K::Col(i) => K::Col(*i),
            K::Lit(s) => K::Lit(s.clone()),
            K::Arith(o, a, b) => K::Arith(*o, r(a), r(b)),
            K::Cmp(o, a, b) => K::Cmp(*o, r(a), r(b)),
            K::CellCmp { cmp, db, l: a, r: b } => K::CellCmp { cmp: *cmp, db: db.clone(), l: r(a), r: r(b) },
            K::Concat(a, b) => K::Concat(r(a), r(b)),
            K::Shift { e, months, days, micros } => K::Shift { e: r(e), months: *months, days: *days, micros: *micros },
            K::Fit { e, digits, places } => K::Fit { e: r(e), digits: *digits, places: *places },
            K::Not(e) => K::Not(r(e)),
            K::IsNull(e, n) => K::IsNull(r(e), *n),
            K::InList(e, l, n) => K::InList(r(e), l.clone(), *n),
            K::Like(e, l, n) => K::Like(r(e), l.clone(), *n),
            K::Cast(e) => K::Cast(r(e)),
            K::Extract(x, e) => K::Extract(*x, r(e)),
            K::Neg(e) => K::Neg(r(e)),
            K::And(v) => K::And(v.iter().map(f).collect()),
            K::Or(v) => K::Or(v.iter().map(f).collect()),
            K::Func(x, v) => K::Func(*x, v.iter().map(f).collect()),
            K::Case(w, o) => {
                let w = w.iter().map(|(a, b)| (f(a), f(b))).collect();
                K::Case(w, o.as_ref().map(|o| Box::new(f(o))))
            }
            K::Substr(a, b, c) => K::Substr(r(a), r(b), c.as_ref().map(|c| r(c))),
        };
        BE { k, ty: self.ty, db: self.db.clone() }
    }
}

// ------------------------------------------------------------- binding

/// What the binder asks of its caller: columns by name, and the expressions
/// the planner answers itself (aggregates, subqueries, grouped keys).
pub trait Env {
    fn column(&mut self, qualifier: Option<&Ident>, name: &Ident) -> Result<BE, String>;
    fn special(&mut self, e: &Expr) -> Result<Option<BE>, String>;
    /// Which string type the column is declared as, where that is known.
    fn text_kind(&mut self, _qualifier: Option<&Ident>, _name: &Ident) -> Option<TextKind> {
        None
    }
}

/// What a string beside a `character(n)` is: it tells how the two are
/// compared. (All three are [`Ty::Str`], stored and shown alike.)
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TextKind {
    /// A literal without a type: it takes the other side's.
    Untyped,
    Text,
    Varchar,
}

/// The string type of `e`, `column` telling a column's; `None` when it is
/// not known.
pub fn text_kind(e: &Expr, column: &mut dyn FnMut(Option<&Ident>, &Ident) -> Option<TextKind>) -> Option<TextKind> {
    match e {
        Expr::Literal(_) => Some(TextKind::Untyped),
        Expr::Column { qualifier, name } => column(qualifier.as_ref(), name),
        Expr::Cast { ty, .. } => match ty.name.as_str() {
            "TEXT" => Some(TextKind::Text),
            "VARCHAR" | "CHARACTER VARYING" => Some(TextKind::Varchar),
            _ => None,
        },
        Expr::Binary { op: BinOp::Concat, .. } | Expr::Substring { .. } => Some(TextKind::Text),
        Expr::Function { name, .. } => matches!(
            name.as_str(),
            "UPPER" | "LOWER" | "TRIM" | "BTRIM" | "LTRIM" | "RTRIM" | "LEFT" | "RIGHT" | "REPLACE" | "SPLIT_PART" | "REVERSE"
                | "INITCAP" | "REPEAT" | "LPAD" | "RPAD" | "TRANSLATE" | "MD5" | "TO_CHAR" | "CONCAT" | "CONCAT_WS" | "FORMAT"
                | "MIN" | "MAX" | "STRING_AGG"
        )
        .then_some(TextKind::Text),
        _ => None,
    }
}

/// Whether values of the type are `character(n)`.
fn blank_padded(db: &DbType) -> bool {
    matches!(db, DbType::BPCHAR(_))
}

/// Whether `b` is a `real`: computed in double, each value one that a real
/// holds.
pub fn is_real(b: &BE) -> bool {
    b.ty == Ty::F64 && b.db == DbType::F32
}

fn trimmed(b: BE) -> BE {
    BE::new(K::Func(Func::Rtrim, vec![b]), Ty::Str).folded()
}

/// A `character(n)` as `text`, without its blanks, and a `json` as the text
/// it is; another string as it is.
pub fn as_text(b: BE) -> BE {
    if blank_padded(&b.db) {
        trimmed(b)
    } else if b.db == DbType::JSONTEXT {
        BE { db: DbType::STRING, ..b }
    } else {
        b
    }
}

/// A `character(n)` with the blanks it is shown with, as the value of a
/// `character` of no length.
fn filled(b: BE) -> BE {
    let DbType::BPCHAR(n @ 1..) = b.db else { return b };
    let width = BE { k: K::Lit(Scalar::Int(i64::from(n))), ty: Ty::Int, db: DbType::I32 };
    BE { k: K::Func(Func::Row(crate::core::rql::expr::TextFunc::Rpad), vec![b, width]), ty: Ty::Str, db: DbType::BPCHAR(0) }.folded()
}

/// Two operands of a comparison, where one is a `character(n)` and the other
/// a string that is not: with a `varchar` neither's trailing blanks count,
/// with a `text` only the `character`'s do not. `other` tells which string
/// type the other is (`true` when it is the right one).
pub fn beside_char(l: BE, r: BE, other: &mut dyn FnMut(bool) -> Option<TextKind>) -> Result<(BE, BE), String> {
    let right = match (blank_padded(&l.db), blank_padded(&r.db)) {
        (true, false) => true,
        (false, true) => false,
        _ => return Ok((l, r)),
    };
    let (own, beside) = if right { (&l, &r) } else { (&r, &l) };
    if beside.ty != Ty::Str || matches!(beside.k, K::Lit(Scalar::Null)) {
        return Ok((l, r));
    }
    Ok(match other(right) {
        Some(TextKind::Untyped) => (l, r),
        Some(TextKind::Varchar) => (trimmed(l), trimmed(r)),
        // (A stored one has no blanks: compared as it is.)
        Some(TextKind::Text) if matches!(own.k, K::Col(_)) && !beside.is_const() => (l, r),
        Some(TextKind::Text) => (as_text(l), as_text(r)),
        None => return Err("a character(n) beside a string that may be text or varchar".into()),
    })
}

/// `l` of `le` and `r` of `re`, to be compared: [`beside_char`].
fn to_compare(l: BE, le: &Expr, r: BE, re: &Expr, env: &mut dyn Env) -> Result<(BE, BE), String> {
    beside_char(l, r, &mut |right| text_kind(if right { re } else { le }, &mut |q, n| env.text_kind(q, n)))
}

/// `b` as a `real`: a constant is read as one, a double is rounded to one.
fn to_real(b: BE) -> Result<BE, String> {
    if is_real(&b) {
        return Ok(b);
    }
    let constant = match &b.k {
        K::Lit(Scalar::Null) => return Ok(BE::null(Ty::F64, DbType::F32)),
        K::Lit(s) if b.ty != Ty::F64 => Some(scalar_text(s, b.ty, b.db.clone())),
        _ => None,
    };
    if let Some(text) = constant {
        let text = text.trim();
        let v: f32 = text.parse().map_err(|_| format!("bad real {text:?}"))?;
        // (Past what a real holds: PostgreSQL's error is the row executor's.)
        let zero = !text.split(['e', 'E']).next().unwrap_or("").contains(|c: char| ('1'..='9').contains(&c));
        if v.is_infinite() && text.contains(|c: char| c.is_ascii_digit()) || v == 0.0 && !zero {
            return Err(format!("{text:?} is out of range for a real"));
        }
        return Ok(BE { k: K::Lit(Scalar::F64(f64::from(v))), ty: Ty::F64, db: DbType::F32 });
    }
    if b.ty != Ty::F64 {
        return Err(format!("{:?} as a real", b.ty));
    }
    Ok(BE { k: K::Cast(Box::new(b)), ty: Ty::F64, db: DbType::F32 }.folded())
}

/// The nearest real, as a double.
fn real_of(v: f64) -> Result<f64, String> {
    let r = v as f32;
    if r.is_infinite() && v.is_finite() {
        return Err("22003: value out of range: overflow".into());
    }
    if r == 0.0 && v != 0.0 {
        return Err("22003: value out of range: underflow".into());
    }
    Ok(f64::from(r))
}

/// The results of a CASE or a COALESCE (with each, whether it is written as
/// a bare literal), of the type `ty` they have in common, and its storage.
fn in_one_type(ty: Ty, items: Vec<(BE, bool)>) -> Result<(Vec<BE>, DbType), String> {
    let null = |b: &BE| matches!(b.k, K::Lit(Scalar::Null));
    // A real beside integers and decimals stays one; beside a double it is
    // a double.
    if ty == Ty::F64
        && items.iter().any(|(b, _)| is_real(b))
        && items.iter().all(|(b, _)| b.ty != Ty::F64 || is_real(b) || null(b))
    {
        let items = items.into_iter().map(|(b, _)| to_real(b)).collect::<Result<_, _>>()?;
        return Ok((items, DbType::F32));
    }
    // A `json` is beside others and untyped strings that are documents. Any
    // other text has no type in common with it, which the row executor says.
    if ty == Ty::Str && items.iter().any(|(b, _)| b.db == DbType::JSONTEXT) {
        let read = |b: &BE| {
            matches!(&b.k, K::Lit(Scalar::Str(t))
                if std::str::from_utf8(t).is_ok_and(|t| crate::core::value_codec::check_json_text(t).is_ok()))
        };
        if !items.iter().all(|(b, bare)| null(b) || b.db == DbType::JSONTEXT || (*bare && read(b))) {
            return Err("a json beside a text".into());
        }
        return Ok((items.into_iter().map(|(b, _)| b).collect(), DbType::JSONTEXT));
    }
    if ty == Ty::Str && items.iter().any(|(b, _)| blank_padded(&b.db)) {
        let first = items.iter().find(|(b, _)| !null(b)).map(|(b, _)| b.db.clone());
        if let Some(db) = first
            && items.iter().all(|(b, _)| null(b) || b.db == db)
        {
            return Ok((items.into_iter().map(|(b, _)| b).collect(), db));
        }
        // Of the first that has a type: each `character(n)` with the blanks
        // of its own length, or without any.
        let typed = items.iter().find(|(b, bare)| !null(b) && !bare);
        let (to, db): (fn(BE) -> BE, DbType) = match typed {
            Some((b, _)) if blank_padded(&b.db) => (filled, DbType::BPCHAR(0)),
            _ => (as_text, DbType::STRING),
        };
        return Ok((items.into_iter().map(|(b, _)| to(b)).collect(), db));
    }
    let db = common_db(ty, items.iter().map(|(b, _)| b));
    // Among instants a `timestamp` is the instant it names.
    let zoned = ty == Ty::Ts && db == DbType::DATETIME;
    let items = items.into_iter().map(|(b, _)| cast(if zoned { to_instant(b)? } else { b }, ty)).collect::<Result<_, String>>()?;
    Ok((items, db))
}

pub fn bind(e: &Expr, env: &mut dyn Env) -> Result<BE, String> {
    crate::core::stack_limit::check()?;
    if let Some(b) = env.special(e)? {
        return Ok(b);
    }
    match e {
        Expr::Column { qualifier, name } => env.column(qualifier.as_ref(), name),
        Expr::Literal(l) => literal(l),
        Expr::Unary { op: UnOp::Not, expr } => {
            let b = condition(bind(expr, env)?)?;
            Ok(BE::new(K::Not(Box::new(b)), Ty::Bool))
        }
        Expr::Unary { op: UnOp::Neg, expr } => {
            let b = bind(expr, env)?;
            if !b.ty.numeric() {
                return Err("negation of a non-number".into());
            }
            let ty = b.ty;
            let db = b.db.clone();
            Ok(BE { k: K::Neg(Box::new(b)), ty, db }.folded())
        }
        Expr::Binary { op: BinOp::And, .. } | Expr::Binary { op: BinOp::Or, .. } => {
            let is_and = matches!(e, Expr::Binary { op: BinOp::And, .. });
            let mut parts = Vec::new();
            flatten(e, if is_and { BinOp::And } else { BinOp::Or }, &mut parts);
            let mut bound = Vec::with_capacity(parts.len());
            for p in parts {
                bound.push(condition(bind(p, env)?)?);
            }
            Ok(BE::new(if is_and { K::And(bound) } else { K::Or(bound) }, Ty::Bool))
        }
        Expr::Binary { op: op @ (BinOp::Add | BinOp::Sub), left, right }
            if matches!(**right, Expr::Literal(Literal::Interval { .. })) =>
        {
            let Expr::Literal(Literal::Interval { months, days, micros }) = **right else { unreachable!() };
            let sign = if *op == BinOp::Add { 1 } else { -1 };
            shift(bind(left, env)?, sign, months, days, micros)
        }
        // `a - b > interval '1 hour'` of two timestamps: `a > b + interval`,
        // the same for a span of fixed length (no months).
        Expr::Binary { op: op @ (BinOp::Eq | BinOp::Ne | BinOp::Lt | BinOp::Le | BinOp::Gt | BinOp::Ge), left, right }
            if matches!((&**left, &**right), (Expr::Binary { op: BinOp::Sub, .. }, Expr::Literal(Literal::Interval { months: 0, .. }))) =>
        {
            let (Expr::Binary { left: a, right: b, .. }, Expr::Literal(Literal::Interval { days, micros, .. })) = (&**left, &**right) else {
                unreachable!()
            };
            let (a, b) = (bind(a, env)?, bind(b, env)?);
            if a.ty != Ty::Ts || b.ty != Ty::Ts {
                return compared_with_interval(*op, binary(BinOp::Sub, a, b)?, 0, *days, *micros);
            }
            binary(*op, a, shift(b, 1, 0, *days, *micros)?)
        }
        // An interval compared with an interval constant.
        Expr::Binary { op: op @ (BinOp::Eq | BinOp::Ne | BinOp::Lt | BinOp::Le | BinOp::Gt | BinOp::Ge), left, right }
            if matches!(**right, Expr::Literal(Literal::Interval { .. })) =>
        {
            let Expr::Literal(Literal::Interval { months, days, micros }) = **right else { unreachable!() };
            compared_with_interval(*op, bind(left, env)?, months, days, micros)
        }
        Expr::Binary { op, left, right } => {
            let l = bind(left, env)?;
            let r = bind(right, env)?;
            let compared = matches!(op, BinOp::Eq | BinOp::Ne | BinOp::Lt | BinOp::Le | BinOp::Gt | BinOp::Ge);
            let (l, r) = if compared { to_compare(l, left, r, right, env)? } else { (l, r) };
            binary(*op, l, r)
        }
        Expr::Between { expr, low, high, negated } => {
            let x = bind(expr, env)?;
            let (lo, hi) = (bind(low, env)?, bind(high, env)?);
            let (a, lo) = to_compare(x.clone(), expr, lo, low, env)?;
            let (b, hi) = to_compare(x, expr, hi, high, env)?;
            let (lo, hi) = (compare(Cmp::Ge, a, lo)?, compare(Cmp::Le, b, hi)?);
            let both = BE::new(K::And(vec![lo, hi]), Ty::Bool);
            Ok(if *negated { BE::new(K::Not(Box::new(both)), Ty::Bool) } else { both })
        }
        Expr::InList { expr, list, negated } => {
            let mut x = bind(expr, env)?;
            let items = list;
            let list = items.iter().map(|item| bind(item, env)).collect::<Result<Vec<_>, _>>()?;
            // An untyped string takes the type of the list's values: `'yes'
            // IN (b, true)` is `'yes' = b OR 'yes' = true`.
            let untyped = |e: &Expr| matches!(e, Expr::Literal(Literal::Str(_)));
            let typed = list.iter().find(|b| b.ty != Ty::Str && !matches!(b.k, K::Lit(Scalar::Null))).cloned();
            if untyped(expr)
                && let Some(typed) = typed
            {
                let mut any = Vec::with_capacity(list.len());
                for (item, b) in items.iter().zip(list) {
                    // (Another string beside them is of that type too.)
                    let own = if untyped(item) { cast(x.clone(), typed.ty)? } else { x.clone() };
                    any.push(compare(Cmp::Eq, own, b)?);
                }
                let any = BE::new(K::Or(any), Ty::Bool);
                return Ok(if *negated { BE::new(K::Not(Box::new(any)), Ty::Bool) } else { any });
            }
            // A date beside timestamps is one at its midnight.
            if x.ty == Ty::Date && list.iter().any(|b| b.ty == Ty::Ts) {
                let mut any = Vec::with_capacity(list.len());
                for b in list {
                    let b = if b.ty == Ty::Str { cast(b, Ty::Ts)? } else { b };
                    any.push(compare(Cmp::Eq, x.clone(), b)?);
                }
                let any = BE::new(K::Or(any), Ty::Bool);
                return Ok(if *negated { BE::new(K::Not(Box::new(any)), Ty::Bool) } else { any });
            }
            // Each value compared as `=` compares the two: also dates and
            // times in a zone other than UTC, where a `timestamp` beside a
            // `timestamptz` is another number (`in_one_zone`).
            if x.ty.only_shown() || matches!(x.ty, Ty::Ts | Ty::Date) && !crate::core::session_zone::current().is_utc() {
                let any = list.into_iter().map(|b| compare(Cmp::Eq, x.clone(), b)).collect::<Result<Vec<_>, _>>()?;
                let any = BE::new(K::Or(any), Ty::Bool);
                return Ok(if *negated { BE::new(K::Not(Box::new(any)), Ty::Bool) } else { any });
            }
            // One item is a plain comparison, in the type `=` compares the
            // two in; several are of the one type they all have in common.
            if let ([item], [b]) = (&items[..], &list[..])
                && (is_real(&x) || blank_padded(&x.db) || blank_padded(&b.db))
            {
                let (l, r) = to_compare(x, expr, b.clone(), item, env)?;
                return compare(if *negated { Cmp::Ne } else { Cmp::Eq }, l, r);
            }
            // Those that are no constants are each compared as `=` compares
            // the two, beside the list of the rest.
            if !list.iter().all(BE::is_const) {
                let mut any = Vec::new();
                let constants: Vec<Expr> = items.iter().zip(&list).filter(|(_, b)| b.is_const()).map(|(i, _)| i.clone()).collect();
                if !constants.is_empty() {
                    any.push(bind(&Expr::InList { expr: expr.clone(), list: constants, negated: false }, env)?);
                }
                for (item, b) in items.iter().zip(list).filter(|(_, b)| !b.is_const()) {
                    let (l, r) = to_compare(x.clone(), expr, b, item, env)?;
                    any.push(compare(Cmp::Eq, l, r)?);
                }
                let any = BE::new(K::Or(any), Ty::Bool);
                return Ok(if *negated { BE::new(K::Not(Box::new(any)), Ty::Bool) } else { any });
            }
            if is_real(&x) && list.iter().all(|b| b.ty != Ty::F64 || is_real(b)) {
                let values = list.into_iter().map(|b| match to_real(b)?.k {
                    K::Lit(s) => Ok(s),
                    _ => Err("IN list of non-constants".to_string()),
                });
                let values = values.collect::<Result<Vec<_>, String>>()?;
                return Ok(BE::new(K::InList(Box::new(x), values, *negated), Ty::Bool));
            }
            // Compared in a type that holds them all: `i IN (0.5)` is not
            // `i IN (1)`.
            for b in &list {
                if b.ty.numeric() && x.ty.numeric() {
                    x = in_common(x, b.ty)?;
                }
            }
            let mut values = Vec::with_capacity(list.len());
            for b in &list {
                let b = if blank_padded(&x.db) { b.clone() } else { as_text(b.clone()) };
                let K::Lit(s) = &b.k else { return Err("IN list of non-constants".into()) };
                values.push(coerce_scalar(s, b.ty, if compared_alike(b.ty, x.ty) { b.ty } else { x.ty })?);
            }
            Ok(BE::new(K::InList(Box::new(x), values, *negated), Ty::Bool))
        }
        Expr::Like { expr, pattern, negated, case_insensitive } => {
            let mut x = bind(expr, env)?;
            // (PostgreSQL's LIKE of a `bytea` is of its bytes, not its text.)
            if x.ty == Ty::Raw(Raw::Bytea) {
                return Err("LIKE of a bytea".into());
            }
            // (Nor has a `jsonb` one: it is refused, not matched as its text.)
            not_opaque(&x, "LIKE")?;
            if x.ty != Ty::Str {
                // As its text, as PostgreSQL's `LIKE` on a value cast to it.
                x = cast(x, Ty::Str).map_err(|_| "LIKE on a value with no text".to_string())?;
            }
            let p = bind(pattern, env)?;
            let K::Lit(Scalar::Str(p)) = &p.k else {
                if p.ty != Ty::Str {
                    return Err("LIKE with a pattern that is no string".into());
                }
                let mut both = vec![filled(x), as_text(p)];
                if *case_insensitive {
                    both = both.into_iter().map(|e| BE::new(K::Func(Func::Lower, vec![e]), Ty::Str)).collect();
                }
                let like = BE::new(K::Func(Func::LikeBy, both), Ty::Bool).folded();
                return Ok(if *negated { BE::new(K::Not(Box::new(like)), Ty::Bool).folded() } else { like });
            };
            if *case_insensitive {
                // ILIKE: both sides lowered.
                let lowered = String::from_utf8_lossy(p).to_lowercase().into_bytes();
                // (A `character(n)` with its blanks, as LIKE matches it.)
                let x = BE::new(K::Func(Func::Lower, vec![filled(x)]), Ty::Str);
                return Ok(BE::new(K::Like(Box::new(x), Like::compile(&lowered), *negated), Ty::Bool));
            }
            Ok(BE::new(K::Like(Box::new(x), Like::compile(p), *negated), Ty::Bool))
        }
        Expr::IsNull { expr, negated } => Ok(BE::new(K::IsNull(Box::new(bind(expr, env)?), *negated), Ty::Bool)),
        Expr::Case { operand, whens, otherwise } => {
            let operand = operand.as_ref().map(|o| bind(o, env).map(|b| (b, &**o))).transpose()?;
            let mut arms = Vec::new();
            for (w, t) in whens {
                let cond = match &operand {
                    Some((o, oe)) => {
                        let v = bind(w, env)?;
                        let (l, r) = to_compare(o.clone(), oe, v, w, env)?;
                        compare(Cmp::Eq, l, r)?
                    }
                    None => bind(w, env)?,
                };
                arms.push((condition(cond)?, bind(t, env)?));
            }
            let last = otherwise.as_ref().map(|o| bind(o, env)).transpose()?;
            let mut ty = None;
            for t in arms.iter().map(|(_, t)| t).chain(last.iter()) {
                if matches!(t.k, K::Lit(Scalar::Null)) {
                    continue;
                }
                ty = Some(match ty {
                    None => t.ty,
                    Some(prev) => unify(prev, t.ty)?,
                });
            }
            let ty = ty.unwrap_or(Ty::Str);
            if ty == Ty::Opaque {
                return Err("a CASE of this type".into());
            }
            // (The ELSE first, as PostgreSQL looks for their type.)
            let bare = |e: &Expr| matches!(e, Expr::Literal(_));
            let has_else = last.is_some();
            let mut results: Vec<(BE, bool)> = last.into_iter().zip(otherwise).map(|(b, e)| (b, bare(e))).collect();
            let mut conds = Vec::with_capacity(arms.len());
            for ((c, t), (_, e)) in arms.into_iter().zip(whens) {
                conds.push(c);
                results.push((t, bare(e)));
            }
            let (results, db) = in_one_type(ty, results)?;
            let mut results = results.into_iter();
            let otherwise = if has_else { results.next().map(Box::new) } else { None };
            let arms = conds.into_iter().zip(results).collect();
            Ok(BE { k: K::Case(arms, otherwise), ty, db })
        }
        Expr::Cast { expr, ty } => {
            // `1e308::float8`: read as the double, which has more room than
            // the engine's numerics.
            if let Expr::Literal(Literal::Number(n)) = &**expr
                && ty.modifiers.is_empty()
                && matches!(ty.name.as_str(), "FLOAT" | "FLOAT8" | "DOUBLE PRECISION")
                && let Ok(v) = n.parse::<f64>()
                && v.is_finite()
                && v != 0.0
            {
                return Ok(BE::lit(Scalar::F64(v), Ty::F64));
            }
            cast_named(bind(expr, env)?, ty).map(|b| b.folded())
        }
        // `EXTRACT(EPOCH FROM a - b)` of two timestamps: the seconds between,
        // as the difference of their epochs (each exact to the microsecond).
        Expr::Extract { field, expr }
            if field == "EPOCH" && matches!(&**expr, Expr::Binary { op: BinOp::Sub, .. }) =>
        {
            let Expr::Binary { left, right, .. } = &**expr else { unreachable!() };
            let (l, r) = (bind(left, env)?, bind(right, env)?);
            let epoch = |x: BE| BE::new(K::Extract(Field::Epoch, Box::new(x)), Ty::Dec(6));
            if l.ty != Ty::Ts || r.ty != Ty::Ts {
                // A date and a timestamp: their interval's seconds.
                let x = binary(BinOp::Sub, l, r)?;
                if x.ty != Ty::Iv {
                    return Err("EXTRACT EPOCH of a difference that is not of timestamps".into());
                }
                return Ok(epoch(BE { ty: Ty::Ts, db: DbType::TIMESTAMP, ..x }));
            }
            let (l, r) = in_one_zone(l, r)?;
            arith(Arith::Sub, epoch(l), epoch(r))
        }
        // Sunday is the seventh there, and 0 for DOW.
        Expr::Extract { field, expr } if field == "ISODOW" => {
            let dow = Expr::Extract { field: "DOW".into(), expr: expr.clone() };
            let int = |v| Expr::Literal(Literal::Int(v));
            let sunday = Expr::Binary { op: BinOp::Eq, left: dow.clone().boxed(), right: int(0).boxed() };
            bind(&Expr::Case { operand: None, whens: vec![(sunday, int(7))], otherwise: Some(dow.boxed()) }, env)
        }
        Expr::Extract { field, expr } => {
            let x = bind(expr, env)?;
            // The seconds an interval spans: its microseconds, as a
            // timestamp's epoch is.
            if x.ty == Ty::Iv && field.as_str() == "EPOCH" {
                let x = BE { ty: Ty::Ts, db: DbType::TIMESTAMP, ..x };
                return Ok(BE::new(K::Extract(Field::Epoch, Box::new(x)), Ty::Dec(6)));
            }
            if !matches!(x.ty, Ty::Date | Ty::Ts) {
                return Err("EXTRACT from a non-date".into());
            }
            let f = match field.as_str() {
                "YEAR" => Field::Year,
                "MONTH" => Field::Month,
                "DAY" => Field::Day,
                "QUARTER" => Field::Quarter,
                "DOW" => Field::Dow,
                "DOY" => Field::Doy,
                "HOUR" => Field::Hour,
                "MINUTE" => Field::Minute,
                "SECOND" => Field::Second,
                "EPOCH" => Field::Epoch,
                f => return Err(format!("EXTRACT {f}")),
            };
            // An instant's fields are its wall clock's; its epoch its own.
            let x = if f == Field::Epoch { x } else { to_wall(x) };
            // PostgreSQL's EXTRACT is numeric.
            let micros = x.ty == Ty::Ts && matches!(f, Field::Second | Field::Epoch);
            Ok(BE::new(K::Extract(f, Box::new(x)), Ty::Dec(if micros { 6 } else { 0 })))
        }
        Expr::Substring { expr, from, len } => {
            let x = bind(expr, env)?;
            if x.ty != Ty::Str {
                return Err("SUBSTRING of a non-string".into());
            }
            let x = as_text(x);
            let from = match from {
                Some(f) => cast(bind(f, env)?, Ty::Int)?,
                None => BE::lit(Scalar::Int(1), Ty::Int),
            };
            let len = len.as_ref().map(|l| bind(l, env).and_then(|b| cast(b, Ty::Int))).transpose()?;
            Ok(BE::new(K::Substr(Box::new(x), Box::new(from), len.map(Box::new)), Ty::Str))
        }
        Expr::Function { name, args, distinct: false, star: false } => {
            if let Some(means) = means(name, args, env)? {
                return bind(&means, env);
            }
            if name == "TIME_BUCKET" {
                return time_bucket(args, env);
            }
            if name == "DATE_BIN" {
                return date_bin(args, env);
            }
            if name == "__AT_UTC" {
                let [x] = &args[..] else { return Err("AT TIME ZONE arguments".into()) };
                let x = bind(x, env)?;
                if x.ty != Ty::Ts {
                    return Err("AT TIME ZONE of this type".into());
                }
                // timestamptz gives timestamp, and timestamp timestamptz.
                let db = if x.db == DbType::DATETIME { DbType::TIMESTAMP } else { DbType::DATETIME };
                return Ok(BE { db, ..x });
            }
            // The statement's clock: one value for every row, as the row
            // executor gives.
            if args.is_empty() {
                use crate::core::statement_clock;
                let us = match name.as_str() {
                    "NOW" | "TRANSACTION_TIMESTAMP" | "CURRENT_TIMESTAMP" => Some(statement_clock::transaction_us()),
                    "STATEMENT_TIMESTAMP" => Some(statement_clock::statement_us()),
                    "LOCALTIMESTAMP" => {
                        let us = crate::core::session_zone::current().to_local(statement_clock::transaction_us());
                        return Ok(BE { k: K::Lit(Scalar::Int(us)), ty: Ty::Ts, db: DbType::TIMESTAMP });
                    }
                    // The day in the session's zone.
                    "CURRENT_DATE" => {
                        let us = crate::core::session_zone::current().to_local(statement_clock::transaction_us());
                        let day = us.div_euclid(DAY_US) - PG_EPOCH_DAYS;
                        return Ok(BE { k: K::Lit(Scalar::Int(day)), ty: Ty::Date, db: DbType::DATE });
                    }
                    _ => None,
                };
                if let Some(us) = us {
                    return Ok(BE { k: K::Lit(Scalar::Int(us)), ty: Ty::Ts, db: DbType::DATETIME });
                }
            }
            let f = match name.as_str() {
                "LTRIM" => Func::Ltrim,
                "RTRIM" => Func::Rtrim,
                "LEFT" => Func::Left,
                "RIGHT" => Func::Right,
                "REPLACE" => Func::Replace,
                "STRPOS" => Func::Strpos,
                "STARTS_WITH" => Func::StartsWith,
                "SPLIT_PART" => Func::SplitPart,
                "FLOOR" => Func::Floor,
                "CEIL" | "CEILING" => Func::Ceil,
                "GREATEST" => Func::Greatest,
                "LEAST" => Func::Least,
                "DATE_TRUNC" => Func::Trunc(Unit::Week),
                "UPPER" => Func::Upper,
                "LOWER" => Func::Lower,
                "ABS" => Func::Abs,
                "LENGTH" | "CHAR_LENGTH" => Func::Length,
                "COALESCE" => Func::Coalesce,
                "ROUND" => Func::Round,
                "TRUNC" => Func::Cut,
                "TRIM" | "BTRIM" => Func::Trim,
                "TO_TIMESTAMP" if args.len() == 1 => Func::ToTimestamp,
                "__BIT_AND" => Func::Bit(Bits::And, 0),
                "__BIT_OR" => Func::Bit(Bits::Or, 0),
                "__BIT_XOR" => Func::Bit(Bits::Xor, 0),
                "__BIT_NOT" => Func::Bit(Bits::Not, 0),
                "__INET_WITHIN_EQ" => Func::InetWithin { strict: false, reversed: false },
                "__INET_WITHIN" => Func::InetWithin { strict: true, reversed: false },
                "__INET_CONTAINS_EQ" => Func::InetWithin { strict: false, reversed: true },
                "__INET_CONTAINS" => Func::InetWithin { strict: true, reversed: true },
                n => {
                    let Some((rf, ty)) = row_function(n, args.len()) else { return Err(format!("function {n}")) };
                    let mut bound = args.iter().map(|a| bind(a, env)).collect::<Result<Vec<_>, String>>()?;
                    bound.iter().try_for_each(|b| not_opaque(b, n))?;
                    if n == "MAKE_DATE" && bound.iter().any(|b| b.ty != Ty::Int && !matches!(b.k, K::Lit(Scalar::Null))) {
                        return Err("MAKE_DATE of a non-integer".into());
                    }
                    if ty == Ty::F64 {
                        // Of doubles: a decimal is PostgreSQL's numeric form,
                        // left to the row executor.
                        if bound.iter().any(|b| !matches!(b.ty, Ty::Int | Ty::F64) && !matches!(b.k, K::Lit(Scalar::Null))) {
                            return Err(format!("{n} of a non-double"));
                        }
                        bound = bound.into_iter().map(|b| cast_to(b, Ty::F64, DbType::F64)).collect::<Result<_, _>>()?;
                    }
                    // These show each argument as it is, a `character(n)`
                    // with its blanks; to the rest it is a text.
                    let shows = matches!(n, "CONCAT_WS" | "FORMAT" | "JSON_BUILD_OBJECT" | "JSON_BUILD_ARRAY");
                    let matched = n == "__RDB_REGEXP";
                    bound = bound.into_iter().enumerate().map(|(i, b)| if shows || matched && i == 0 { filled(b) } else { as_text(b) }).collect();
                    if !shows && n != "TO_CHAR" {
                        let double = |b: BE| if is_real(&b) { cast_to(b, Ty::F64, DbType::F64) } else { Ok(b) };
                        bound = bound.into_iter().map(double).collect::<Result<_, _>>()?;
                    }
                    if n == "TO_CHAR" {
                        // The zone's name and offset are the row executor's.
                        if let Some(BE { k: K::Lit(Scalar::Str(template)), .. }) = bound.get(1) {
                            let upper = template.to_ascii_uppercase();
                            if upper.windows(2).any(|w| w == b"TZ" || w == b"OF") {
                                return Err("TO_CHAR of a time zone".into());
                            }
                        }
                        bound = bound.into_iter().map(to_wall).collect();
                    }
                    // A timestamp in a text is its own kind's text.
                    if matches!(n, "CONCAT_WS" | "FORMAT") {
                        bound = bound.into_iter().map(|b| if b.ty == Ty::Ts { cast(b, Ty::Str) } else { Ok(b) }).collect::<Result<_, _>>()?;
                    }
                    // A document shows a number with the places it has: each
                    // decimal as one that says them.
                    let json = matches!(n, "JSON_BUILD_OBJECT" | "JSON_BUILD_ARRAY");
                    let digits = json || n == "__RDB_ROW_KEY";
                    if digits {
                        bound = bound.into_iter().map(|b| if matches!(b.ty, Ty::Dec(_)) { cast(b, Ty::Num) } else { Ok(b) }).collect::<Result<_, _>>()?;
                    }
                    if bound.iter().any(|b| matches!(b.ty, Ty::Dec(_) | Ty::Num)) && n != "TO_CHAR" && n != "WIDTH_BUCKET" && !digits {
                        return Err(format!("{n} of a decimal"));
                    }
                    let db = match ty {
                        Ty::Int => DbType::I32,
                        // `json`: text described as json, as the row
                        // executor's answer is.
                        Ty::Str if json => DbType::JSONTEXT,
                        _ => ty.db(),
                    };
                    return Ok(BE { k: K::Func(Func::Row(rf), bound), ty, db }.folded());
                }
            };
            let mut bound = args.iter().map(|a| bind(a, env)).collect::<Result<Vec<_>, String>>()?;
            if !matches!(f, Func::Coalesce | Func::Greatest | Func::Least) {
                bound = bound.into_iter().map(as_text).collect();
            }
            let mut db = None;
            let mut f = f;
            // The arguments' types, for the calls that take just those.
            let takes: &[Ty] = match f {
                Func::Ltrim | Func::Rtrim => &[Ty::Str],
                Func::Left | Func::Right => &[Ty::Str, Ty::Int],
                Func::Replace => &[Ty::Str, Ty::Str, Ty::Str],
                Func::Strpos | Func::StartsWith => &[Ty::Str, Ty::Str],
                Func::SplitPart => &[Ty::Str, Ty::Str, Ty::Int],
                _ => &[],
            };
            if !takes.is_empty() && !bound.iter().map(|b| b.ty).eq(takes.iter().copied()) {
                return Err(format!("{f:?} arguments"));
            }
            let ty = match f {
                Func::Upper | Func::Lower | Func::Trim => Ty::Str,
                Func::Ltrim | Func::Rtrim | Func::Left | Func::Right | Func::Replace | Func::SplitPart => Ty::Str,
                Func::StartsWith => Ty::Bool,
                Func::Row(_) => return Err("a row function bound twice".into()),
                Func::ToWall(_) | Func::ToInstant(_) | Func::TruncOnWall(..) => return Err("a zone step bound twice".into()),
                Func::Length | Func::Strpos => Ty::Int,
                Func::Floor | Func::Ceil => match bound.iter().map(|b| b.ty).collect::<Vec<_>>()[..] {
                    [Ty::F64] => Ty::F64,
                    [Ty::Dec(_)] => Ty::Dec(0),
                    // A quotient of decimals (`extract(epoch FROM ts) / 3600.0`).
                    [Ty::Num] => Ty::Num,
                    _ => return Err("FLOOR or CEIL of this type".into()),
                },
                Func::Trunc(_) => {
                    let (K::Lit(Scalar::Str(unit)), [x]) = (bound.first().map(|b| b.k.clone()).ok_or("DATE_TRUNC()")?, &bound[1..]) else {
                        return Err("DATE_TRUNC arguments".into());
                    };
                    if x.ty != Ty::Ts {
                        return Err("DATE_TRUNC of this type".into());
                    }
                    f = Func::Trunc(match &unit.to_ascii_lowercase()[..] {
                        b"microsecond" | b"microseconds" => Unit::Micros(1),
                        b"millisecond" | b"milliseconds" => Unit::Micros(1_000),
                        b"second" | b"seconds" => Unit::Micros(1_000_000),
                        b"minute" | b"minutes" => Unit::Micros(60_000_000),
                        b"hour" | b"hours" => Unit::Micros(3_600_000_000),
                        b"day" | b"days" => Unit::Micros(DAY_US),
                        b"week" | b"weeks" => Unit::Week,
                        b"month" | b"months" => Unit::Months(1),
                        b"quarter" => Unit::Months(3),
                        b"year" | b"years" => Unit::Years(1),
                        _ => return Err("DATE_TRUNC to this unit".into()),
                    });
                    bound.remove(0);
                    // Of a timestamptz it cuts in the session's zone.
                    let zone = crate::core::session_zone::current();
                    if !zone.is_utc() && bound[0].db == DbType::DATETIME {
                        match f {
                            Func::Trunc(Unit::Micros(u)) if u < DAY_US => f = Func::TruncOnWall(u, zone),
                            _ => {
                                let x = to_wall(bound.remove(0));
                                let cut = BE { k: K::Func(f, vec![x]), ty: Ty::Ts, db: DbType::TIMESTAMP };
                                return to_instant(cut.folded());
                            }
                        }
                    }
                    db = Some(bound[0].db.clone());
                    Ty::Ts
                }
                Func::Abs => match bound.first().map(|b| b.ty).ok_or("ABS()")? {
                    ty if ty.numeric() => ty,
                    _ => return Err("ABS of a non-number".into()),
                },
                Func::ToTimestamp => {
                    if !matches!(bound[0].ty, Ty::Int | Ty::Dec(_) | Ty::Num | Ty::F64) {
                        return Err("TO_TIMESTAMP of a non-number".into());
                    }
                    let x = bound.remove(0);
                    bound.push(cast(x, Ty::F64)?);
                    db = Some(DbType::DATETIME);
                    Ty::Ts
                }
                // `<<` and `>>` between integers move bits. (The count is an
                // `integer`: PostgreSQL has no operator with a wider one.)
                Func::InetWithin { strict: true, reversed } if bound.len() == 2 && bound.iter().all(|b| b.ty == Ty::Int) => {
                    if int_width(&bound[1].db) > 4 {
                        return Err("bits moved by a bigint".into());
                    }
                    let width = int_width(&bound[0].db);
                    f = Func::Bit(if reversed { Bits::Right } else { Bits::Left }, width);
                    db = Some(int_db(width));
                    Ty::Int
                }
                Func::Bit(op, _) => {
                    let takes = if op == Bits::Not { 1 } else { 2 };
                    if bound.len() != takes || bound.iter().any(|b| b.ty != Ty::Int) {
                        return Err("bits of a non-integer".into());
                    }
                    let width = bound.iter().map(|b| int_width(&b.db)).max().unwrap_or(8);
                    f = Func::Bit(op, width);
                    db = Some(int_db(width));
                    Ty::Int
                }
                Func::InetWithin { .. } => {
                    if bound.len() != 2 {
                        return Err("inet containment arguments".into());
                    }
                    for b in &mut bound {
                        if b.ty == Ty::Str
                            && let K::Lit(Scalar::Str(text)) = &b.k
                        {
                            let parsed = std::str::from_utf8(text).ok().and_then(crate::core::value_codec::parse_inet);
                            let bytes = parsed.ok_or("22P02: invalid input syntax for type inet")?;
                            *b = BE::lit(Scalar::Str(bytes.to_vec()), Ty::Raw(Raw::Inet));
                        }
                        if !matches!(b.ty, Ty::Raw(Raw::Inet | Raw::Cidr)) {
                            return Err("inet containment of a non-inet".into());
                        }
                    }
                    db = Some(DbType::BOOL);
                    Ty::Bool
                }
                Func::LikeBy => return Err(format!("function {name}")),
                Func::Round | Func::Cut => match bound.first().map(|b| b.ty) {
                    Some(Ty::F64) if bound.len() == 1 => Ty::F64,
                    Some(Ty::Int | Ty::Dec(_) | Ty::Num) => {
                        let places = match bound.get(1).map(|b| &b.k) {
                            None => 0,
                            Some(K::Lit(Scalar::Int(p))) => (*p).clamp(-100, 100),
                            _ => return Err("ROUND or TRUNC arguments".into()),
                        };
                        // To the places asked for, be they more than it has.
                        let ty = if bound[0].ty != Ty::Num && places <= DEC_SCALE as i64 { Ty::Dec(places.max(0) as u8) } else { Ty::Num };
                        let x = bound.remove(0);
                        let x = if ty == Ty::Num { cast(x, Ty::Num)? } else { in_common(x, Ty::Dec(0))? };
                        bound.insert(0, x);
                        ty
                    }
                    _ => return Err("ROUND or TRUNC of a non-number".into()),
                },
                Func::Coalesce | Func::Greatest | Func::Least => {
                    let ordered = |b: &BE| !matches!(b.ty, Ty::Raw(_)) && !matches!(b.db, DbType::JSON | DbType::JSONTEXT);
                    if f != Func::Coalesce && !bound.iter().all(ordered) {
                        return Err("GREATEST or LEAST of these types".into());
                    }
                    bound.iter().try_for_each(|b| not_opaque(b, "COALESCE, GREATEST or LEAST"))?;
                    let mut ty = None;
                    for b in &bound {
                        if !matches!(b.k, K::Lit(Scalar::Null)) {
                            ty = Some(match ty {
                                None => b.ty,
                                Some(p) => unify(p, b.ty)?,
                            });
                        }
                    }
                    let ty = ty.unwrap_or(Ty::Str);
                    let bare = args.iter().map(|a| matches!(a, Expr::Literal(_)));
                    let (values, common) = in_one_type(ty, bound.into_iter().zip(bare).collect())?;
                    bound = values;
                    db = Some(common);
                    ty
                }
            };
            if matches!(f, Func::Upper | Func::Lower | Func::Length | Func::Trim) && (bound.len() != 1 || bound[0].ty != Ty::Str) {
                return Err(format!("{f:?} arguments"));
            }
            if matches!(f, Func::Round | Func::Cut | Func::Abs) && bound.len() > 1 + (f != Func::Abs) as usize {
                return Err(format!("{f:?} arguments"));
            }
            let db = match f {
                Func::Length | Func::Strpos => DbType::I32,
                Func::Abs => bound[0].db.clone(),
                _ => db.unwrap_or(ty.db()),
            };
            Ok(BE { k: K::Func(f, bound), ty, db }.folded())
        }
        Expr::Function { name, .. } => Err(format!("aggregate {name} where none is allowed")),
        Expr::Window { .. } => Err("a window function where none is allowed".into()),
        Expr::InSubquery { .. } | Expr::Exists { .. } | Expr::Subquery(_) => Err("subquery the planner did not take".into()),
    }
}

/// A call that is another expression: what it means.
fn means(name: &str, args: &[Expr], env: &mut dyn Env) -> Result<Option<Expr>, String> {
    Ok(match (name, args) {
        // NULLs read as nothing at all.
        ("DATE_PART", [Expr::Literal(Literal::Str(field)), x]) => {
            let part = Expr::Extract { field: field.trim().to_ascii_uppercase(), expr: x.clone().boxed() };
            Some(Expr::Cast { expr: part.boxed(), ty: TypeName { name: "DOUBLE PRECISION".into(), modifiers: Vec::new() } })
        }
        ("CONCAT", [_, ..]) => {
            let mut all: Option<Expr> = None;
            for a in args {
                let b = bind(a, env)?;
                let text = if b.ty == Ty::Bool {
                    // As a boolean is shown, which is not its text (`true`).
                    let says = |s: &str| Expr::Literal(Literal::Str(s.into()));
                    let not = Expr::Unary { op: UnOp::Not, expr: a.clone().boxed() };
                    Expr::Case { operand: None, whens: vec![(a.clone(), says("t")), (not, says("f"))], otherwise: None }
                } else if b.ty == Ty::Raw(Raw::Inet) {
                    // As it is shown: only its text has a host's netmask.
                    let args = vec![Expr::Literal(Literal::Str(String::new())), a.clone()];
                    Expr::Function { name: "CONCAT_WS".into(), args, distinct: false, star: false }
                } else {
                    Expr::Cast { expr: a.clone().boxed(), ty: TypeName { name: "TEXT".into(), modifiers: Vec::new() } }
                };
                // (Unlike `||`, it shows a `character(n)`'s blanks.)
                let text = match b.db {
                    DbType::BPCHAR(0) => return Err("CONCAT of a character of no length".into()),
                    DbType::BPCHAR(n) => {
                        let args = vec![text, Expr::Literal(Literal::Int(i128::from(n)))];
                        Expr::Function { name: "RPAD".into(), args, distinct: false, star: false }
                    }
                    _ => text,
                };
                let none = Expr::Literal(Literal::Str(String::new()));
                let text = Expr::Function { name: "COALESCE".into(), args: vec![text, none], distinct: false, star: false };
                all = Some(match all {
                    None => text,
                    Some(l) => Expr::Binary { op: BinOp::Concat, left: l.boxed(), right: text.boxed() },
                });
            }
            all
        }
        ("NULLIF", [a, b]) => {
            let same = Expr::Binary { op: BinOp::Eq, left: a.clone().boxed(), right: b.clone().boxed() };
            Some(Expr::Case { operand: None, whens: vec![(same, Expr::Literal(Literal::Null))], otherwise: Some(a.clone().boxed()) })
        }
        (LABEL_AT | LABEL_OF, [x, labels @ ..]) => {
            let place = |i: usize| Expr::Literal(Literal::Int(i as i128 + 1));
            let whens = labels.iter().enumerate().map(|(i, l)| if name == LABEL_AT { (l.clone(), place(i)) } else { (place(i), l.clone()) });
            Some(Expr::Case { operand: Some(x.clone().boxed()), whens: whens.collect(), otherwise: None })
        }
        ("MOD", [a, b]) => Some(Expr::Binary { op: BinOp::Mod, left: a.clone().boxed(), right: b.clone().boxed() }),
        _ => None,
    })
}

fn flatten<'a>(e: &'a Expr, op: BinOp, out: &mut Vec<&'a Expr>) {
    match e {
        Expr::Binary { op: o, left, right } if *o == op => {
            flatten(left, op, out);
            flatten(right, op, out);
        }
        e => out.push(e),
    }
}

/// `b` as a condition, which a boolean is, and a bare NULL.
fn condition(b: BE) -> Result<BE, String> {
    let b = null_as_bool(b);
    if b.ty == Ty::Bool { Ok(b) } else { Err("a condition is not boolean".into()) }
}

/// A bare NULL (a string until something types it) as a boolean one, and a
/// string that spells a boolean (`WHERE 'true'`) as that. MySQL and SQL Server
/// read a number there.
pub fn null_as_bool(b: BE) -> BE {
    match &b.k {
        K::Lit(Scalar::Null) => BE::lit(Scalar::Null, Ty::Bool),
        K::Lit(Scalar::Str(text)) if b.ty == Ty::Str && !crate::core::statement_clock::front_end() => {
            match std::str::from_utf8(text).ok().and_then(crate::core::value_codec::parse_bool) {
                Some(value) => BE::lit(Scalar::Bool(value), Ty::Bool),
                None => b,
            }
        }
        _ => b,
    }
}

pub fn literal(l: &Literal) -> Result<BE, String> {
    Ok(match l {
        Literal::Int(n) => match i64::try_from(*n) {
            // An integer where it fits one, as PostgreSQL reads it.
            Ok(v) => {
                let db = if i32::try_from(v).is_ok() { DbType::I32 } else { DbType::I64 };
                BE { k: K::Lit(Scalar::Int(v)), ty: Ty::Int, db }
            }
            Err(_) => number(PgNum::int(*n)),
        },
        // With the places it is written with: `1.50` has two.
        Literal::Number(s) => match crate::core::rql::pg_numeric::parse_text(s) {
            Some(n) => number(n),
            // Past the digits the engine computes with: only compared with a
            // column read as it is stored.
            None => BE { k: K::Lit(Scalar::Str(cell_of(s, &DbType::DECIMAL)?)), ty: Ty::Raw(Raw::Numeric), db: DbType::DECIMAL },
        },
        Literal::Float(v) => BE::lit(Scalar::F64(*v), Ty::F64),
        // An untyped string: a string until compared with something typed.
        Literal::Str(s) => BE::lit(Scalar::Str(s.as_bytes().to_vec()), Ty::Str),
        Literal::Bool(b) => BE::lit(Scalar::Bool(*b), Ty::Bool),
        Literal::Null => BE::lit(Scalar::Null, Ty::Str),
        Literal::Date(s) => BE::lit(Scalar::Int(parse_date(s)?), Ty::Date),
        Literal::Timestamp(s) => BE::lit(Scalar::Int(parse_ts(s)?), Ty::Ts),
        // Beside a stored interval, or one computed.
        Literal::Interval { months, days, micros } => interval_cell(*months, *days, *micros)?,
    })
}

fn parse_date(s: &str) -> Result<i64, String> {
    crate::core::pg_types::parse_date(s).map(i64::from).ok_or_else(|| format!("bad date {s:?}"))
}

fn parse_ts(s: &str) -> Result<i64, String> {
    crate::core::value_codec::parse_timestamp_local_us(s).ok_or_else(|| format!("bad timestamp {s:?}"))
}

/// A number as a constant: of the engine's decimals where they hold it.
fn number(x: PgNum) -> BE {
    const ROOM: i128 = i128::MAX / DEC_ONE;
    if x.s <= DEC_SCALE
        && let Some(v) = x.m.checked_mul(dec_mul(x.s)).filter(|v| v.abs() <= ROOM)
    {
        return BE::lit(Scalar::Dec(v), Ty::Dec(x.s as u8));
    }
    BE::lit(Scalar::Num(x), Ty::Num)
}

/// The type a constant is given when it is a `text` or a `varchar` and it is
/// not known which ([`text_kind`]).
pub const SOME_STRING: &str = "__SOME_STRING";

/// `b::t`.
fn cast_named(b: BE, t: &TypeName) -> Result<BE, String> {
    // (To no other number: PostgreSQL has no such cast.)
    if b.ty == Ty::Bool && matches!(t.name.as_str(), "INT" | "INTEGER" | "INT4") && t.modifiers.is_empty() {
        let int = |v| BE { k: K::Lit(Scalar::Int(v)), ty: Ty::Int, db: DbType::I32 };
        let not = BE::new(K::Not(Box::new(b.clone())), Ty::Bool);
        return Ok(BE { k: K::Case(vec![(b, int(1)), (not, int(0))], None), ty: Ty::Int, db: DbType::I32 });
    }
    let (ty, db) = match t.name.as_str() {
        "INT" | "INTEGER" | "INT4" => (Ty::Int, DbType::I32),
        "BIGINT" | "INT8" => (Ty::Int, DbType::I64),
        "SMALLINT" | "INT2" => (Ty::Int, DbType::I16),
        "NUMERIC" | "DECIMAL" => {
            let b = match b.ty {
                Ty::Dec(_) | Ty::Num => b,
                Ty::Int => cast(b, Ty::Dec(0))?,
                _ => cast(b, Ty::Num)?,
            };
            let (digits, places) = match t.modifiers[..] {
                [] => return Ok(b),
                [p] => (p, 0),
                [p, s] => (p, s),
                _ => return Err("cast to NUMERIC".into()),
            };
            if !(1..=38).contains(&digits) || !(0..=digits).contains(&places) {
                return Err(format!("cast to NUMERIC({digits}, {places})"));
            }
            let ty = if b.ty != Ty::Num && places <= DEC_SCALE as i64 { Ty::Dec(places as u8) } else { Ty::Num };
            let b = if ty == Ty::Num { cast(b, Ty::Num)? } else { b };
            return Ok(BE::new(K::Fit { e: Box::new(b), digits: digits as u32, places: places as u32 }, ty));
        }
        "FLOAT" | "FLOAT8" | "DOUBLE PRECISION" => (Ty::F64, DbType::F64),
        "REAL" | "FLOAT4" if t.modifiers.is_empty() => return to_real(b),
        // Of a constant only (a subquery's answer, put in its place).
        "BPCHAR" => {
            let K::Lit(Scalar::Str(s)) = &b.k else { return Err("cast to BPCHAR".into()) };
            let n = match t.modifiers[..] {
                [] => 0,
                [n] => u16::try_from(n).map_err(|_| "cast to BPCHAR of this length")?,
                _ => return Err("cast to BPCHAR".into()),
            };
            let s = if n > 0 { trim_pad(s) } else { &s[..] };
            if n > 0 && s.iter().filter(|b| **b & 0xC0 != 0x80).count() > n as usize {
                return Err("cast to BPCHAR of a longer string".into());
            }
            return Ok(BE { k: K::Lit(Scalar::Str(s.to_vec())), ty: Ty::Str, db: DbType::BPCHAR(n) });
        }
        "DATE" => (Ty::Date, DbType::DATE),
        "TIMESTAMP" | "TIMESTAMPTZ" => {
            let zoned = t.name == "TIMESTAMPTZ";
            let db = if zoned { DbType::DATETIME } else { DbType::TIMESTAMP };
            // A text's zone counts for an instant and is dropped for a wall
            // clock; one without a zone is in the session's.
            if let K::Lit(Scalar::Str(s)) = &b.k
                && t.modifiers.is_empty()
            {
                use crate::core::value_codec::{parse_timestamp_local_us, parse_timestamp_us};
                let s = std::str::from_utf8(s).map_err(|_| "literal is not UTF-8")?;
                let us = if zoned { parse_timestamp_us(s) } else { parse_timestamp_local_us(s) }.ok_or_else(|| format!("bad timestamp {s:?}"))?;
                return Ok(BE { k: K::Lit(Scalar::Int(us)), ty: Ty::Ts, db });
            }
            (Ty::Ts, db)
        }
        "TEXT" | "VARCHAR" | "CHARACTER VARYING" | SOME_STRING => (Ty::Str, DbType::STRING),
        "BOOLEAN" | "BOOL" => (Ty::Bool, DbType::BOOL),
        "UUID" => (Ty::Raw(Raw::Uuid), DbType::UUID),
        "INET" => (Ty::Raw(Raw::Inet), DbType::INET),
        "CIDR" => (Ty::Raw(Raw::Cidr), DbType::CIDR),
        "MACADDR" => (Ty::Raw(Raw::Mac), DbType::MACADDR),
        "MACADDR8" => (Ty::Raw(Raw::Mac8), DbType::MACADDR8),
        "BYTEA" => (Ty::Raw(Raw::Bytea), DbType::BYTEA),
        "TIME" => (Ty::Raw(Raw::Time), DbType::TIME),
        // Of a constant, to be compared with a stored one; or of one that is
        // of the type already.
        "JSONB" | "INTERVAL" | "TIMETZ" | "INT4RANGE" | "INT8RANGE" | "NUMRANGE" | "TSRANGE" | "TSTZRANGE" | "DATERANGE"
            if t.modifiers.is_empty() =>
        {
            let db = match t.name.as_str() {
                "JSONB" => DbType::JSONB,
                "INTERVAL" => DbType::INTERVAL,
                "TIMETZ" => DbType::TIMETZ,
                "INT4RANGE" => DbType::INT4RANGE,
                "INT8RANGE" => DbType::INT8RANGE,
                "NUMRANGE" => DbType::NUMRANGE,
                "TSRANGE" => DbType::TSRANGE,
                "TSTZRANGE" => DbType::TSTZRANGE,
                _ => DbType::DATERANGE,
            };
            if matches!(b.k, K::Lit(Scalar::Null)) {
                return Ok(BE::null(Ty::Opaque, db));
            }
            return as_cell(b, &db);
        }
        n => return Err(format!("cast to {n}")),
    };
    if !t.modifiers.is_empty() {
        return Err(format!("cast to {} of a length", t.name));
    }
    let b = match (ty, &db) {
        (Ty::Ts, DbType::DATETIME) => to_instant(b)?,
        (Ty::Date, _) | (Ty::Ts, _) => to_wall(b),
        _ => b,
    };
    cast_to(b, ty, db)
}

/// Whether `b` is a `jsonb` as it is stored, whose text the engine knows. (A
/// constant only when it is NULL: any other is refused where it is bound.)
fn is_document(b: &BE) -> bool {
    b.ty == Ty::Opaque && b.db == DbType::JSONB && !matches!(&b.k, K::Lit(s) if !s.is_null())
}

/// Refuses `what` of a value the engine does not look inside.
fn not_opaque(b: &BE, what: &str) -> Result<(), String> {
    if b.ty == Ty::Opaque { Err(format!("{what} of a {}", b.db)) } else { Ok(()) }
}

/// `b` as `ty`, kept as `db`: integers of another width are checked, a
/// double is rounded to a real, a `character(n)` loses its blanks as text.
pub fn cast_to(b: BE, ty: Ty, db: DbType) -> Result<BE, String> {
    if db == DbType::F32 {
        return to_real(b);
    }
    let b = cast(b, ty)?;
    if b.db == db {
        return Ok(b);
    }
    if ty == Ty::Str {
        return Ok(if blank_padded(&db) { b } else { as_text(b) });
    }
    if !matches!(ty, Ty::Int | Ty::Ts | Ty::F64) {
        return Ok(b);
    }
    Ok(BE { k: K::Cast(Box::new(b)), ty, db })
}

/// Whether values of the two types are kept alike, so that neither is
/// converted to compare them or to add them up.
pub fn alike(a: Ty, b: Ty) -> bool {
    a == b || matches!((a, b), (Ty::Dec(_), Ty::Dec(_)))
}

/// Whether values of the two types are compared as they are kept: a `cidr`
/// is beside an `inet`, as in PostgreSQL. (Not [`alike`] in the rest: each
/// is shown its own way.)
pub fn compared_alike(a: Ty, b: Ty) -> bool {
    alike(a, b) || matches!((a, b), (Ty::Raw(Raw::Inet), Ty::Raw(Raw::Cidr)) | (Ty::Raw(Raw::Cidr), Ty::Raw(Raw::Inet)))
}

/// The type two numbers are compared and computed in.
pub fn common(a: Ty, b: Ty) -> Result<Ty, String> {
    Ok(match (a, b) {
        (a, b) if alike(a, b) => a,
        (Ty::Int, Ty::Dec(_)) | (Ty::Dec(_), Ty::Int) => Ty::Dec(0),
        (Ty::Num, Ty::Int | Ty::Dec(_)) | (Ty::Int | Ty::Dec(_), Ty::Num) => Ty::Num,
        (a, b) => unify(a, b)?,
    })
}

/// The type of a UNION's column over columns of types `a` and `b`.
pub fn union_type(a: &(Ty, DbType), b: &(Ty, DbType)) -> Result<(Ty, DbType), String> {
    // Values the engine does not look inside, of one type: carried as they
    // are (a partitioned table's rows are such a UNION ALL).
    if a.0 == Ty::Opaque && a == b {
        return Ok(a.clone());
    }
    let ty = unify(a.0, b.0)?;
    // (Or a constant, which the row executor tells from a text.)
    if (a.1 == DbType::JSONTEXT) != (b.1 == DbType::JSONTEXT) {
        return Err("a UNION of a json and a text".into());
    }
    Ok(match ty {
        Ty::Int => (ty, int_db(int_width(&a.1).max(int_width(&b.1)))),
        // One of a pair whose values are kept alike and shown apart.
        Ty::Str if a.1 != b.1 && (blank_padded(&a.1) || blank_padded(&b.1)) => {
            return Err(format!("a UNION of {} and {}", a.1, b.1));
        }
        Ty::F64 if a.1 != b.1 => {
            // (A real and a decimal are a real, a real and a double a double.)
            if [a, b].iter().any(|x| x.1 == DbType::F32) && [a, b].iter().any(|x| x.0 != Ty::F64) {
                return Err("a UNION of a real and another number".into());
            }
            (ty, ty.db())
        }
        // An instant beside a time without a zone, or a day, is one: it is
        // shown with its zone, whichever side it is on.
        Ty::Ts if [a, b].iter().any(|x| x.0 == Ty::Ts && x.1 == DbType::DATETIME) => (ty, DbType::DATETIME),
        _ if a.0 == b.0 => a.clone(),
        _ => (ty, ty.db()),
    })
}

/// `x` in the type it has in common with one of `other`.
pub fn in_common(x: BE, other: Ty) -> Result<BE, String> {
    let ty = common(x.ty, other)?;
    if alike(x.ty, ty) { Ok(x) } else { cast(x, ty) }
}

/// The width of an integer type, as PostgreSQL's: 2, 4 or 8 bytes.
fn int_width(db: &DbType) -> u32 {
    match db {
        DbType::I8 | DbType::I16 | DbType::U8 => 2,
        DbType::I32 | DbType::U16 => 4,
        _ => 8,
    }
}

fn int_db(width: u32) -> DbType {
    match width {
        2 => DbType::I16,
        4 => DbType::I32,
        _ => DbType::I64,
    }
}

/// The storage type of a value that is one of `of`, each cast to `ty`: for
/// integers the widest of theirs.
fn common_db<'e>(ty: Ty, of: impl Iterator<Item = &'e BE>) -> DbType {
    if ty == Ty::Ts {
        let zoned = of.map(|e| &e.db).any(|db| *db == DbType::DATETIME);
        return if zoned { DbType::DATETIME } else { ty.db() };
    }
    if ty != Ty::Int {
        return ty.db();
    }
    int_db(of.filter(|e| !matches!(e.k, K::Lit(Scalar::Null))).map(|e| int_width(&e.db)).max().unwrap_or(8))
}

/// Refuses an integer past the width `db` holds.
fn check_width(v: &[i64], nulls: Option<&Vec<bool>>, db: &DbType) -> Result<(), String> {
    let (lo, hi, what) = match db {
        DbType::I16 => (i16::MIN as i64, i16::MAX as i64, "22003: smallint out of range"),
        DbType::I32 => (i32::MIN as i64, i32::MAX as i64, "22003: integer out of range"),
        // (Of 64 bits: past them the computation itself fails.)
        _ => return Ok(()),
    };
    let (a, b) = vec64::min_max(kernels(), v);
    if v.is_empty() || (a >= lo && b <= hi) {
        return Ok(());
    }
    let out = |(i, x): (usize, &i64)| !(lo..=hi).contains(x) && !nulls.is_some_and(|n| n[i]);
    if v.iter().enumerate().any(out) { Err(what.into()) } else { Ok(()) }
}

/// The same value for a reader that takes no notice of its display scale
/// (a comparison, a sum), in the engine's decimals where it can be: `CASE
/// WHEN … THEN price ELSE 0 END` is a `Num` only to be shown.
pub fn plain(e: BE) -> BE {
    fn go(e: &BE) -> Option<BE> {
        let dec = |e: BE| if matches!(e.ty, Ty::Dec(_)) { Some(e) } else { None };
        let most = |es: &[&BE]| {
            es.iter().map(|e| if let Ty::Dec(s) = e.ty { s } else { 0 }).max().unwrap_or(0)
        };
        match &e.k {
            _ if e.ty == Ty::Int => cast(e.clone(), Ty::Dec(0)).ok(),
            _ if matches!(e.ty, Ty::Dec(_)) => Some(e.clone()),
            _ if e.ty != Ty::Num => None,
            K::Lit(Scalar::Null) => Some(BE::lit(Scalar::Null, Ty::Dec(0))),
            K::Lit(Scalar::Num(x)) => dec(number(*x)),
            K::Cast(x) => go(x),
            K::Neg(x) => {
                let x = go(x)?;
                let ty = x.ty;
                Some(BE::new(K::Neg(Box::new(x)), ty))
            }
            K::Arith(op @ (Arith::Add | Arith::Sub | Arith::Mul), a, b) => dec(arith(*op, go(a)?, go(b)?).ok()?),
            K::Case(arms, otherwise) => {
                let arms: Vec<(BE, BE)> = arms.iter().map(|(c, v)| Some((c.clone(), go(v)?))).collect::<Option<_>>()?;
                let otherwise = match otherwise {
                    Some(o) => Some(Box::new(go(o)?)),
                    None => None,
                };
                let s = most(&arms.iter().map(|(_, v)| v).chain(otherwise.as_deref()).collect::<Vec<_>>());
                Some(BE::new(K::Case(arms, otherwise), Ty::Dec(s)))
            }
            K::Func(Func::Coalesce, v) => {
                let v: Vec<BE> = v.iter().map(go).collect::<Option<_>>()?;
                let s = most(&v.iter().collect::<Vec<_>>());
                Some(BE::new(K::Func(Func::Coalesce, v), Ty::Dec(s)))
            }
            _ => None,
        }
    }
    if e.ty != Ty::Num { e } else { go(&e).unwrap_or(e) }
}

fn unify(a: Ty, b: Ty) -> Result<Ty, String> {
    Ok(match (a, b) {
        // (Two of them may still be two types.)
        (Ty::Opaque, _) | (_, Ty::Opaque) => return Err("a value of a type the engine only shows, beside another".into()),
        (a, b) if a == b => a,
        // Each value keeps the places it has.
        (Ty::Int, Ty::Dec(0)) | (Ty::Dec(0), Ty::Int) => Ty::Dec(0),
        (Ty::Int | Ty::Dec(_) | Ty::Num, Ty::Int | Ty::Dec(_) | Ty::Num) => Ty::Num,
        (Ty::F64, x) | (x, Ty::F64) if x.numeric() => Ty::F64,
        (Ty::Date, Ty::Ts) | (Ty::Ts, Ty::Date) => Ty::Ts,
        (a, b) => return Err(format!("no common type for {a:?} and {b:?}")),
    })
}

/// `b` converted to `ty`, folded when constant.
pub fn cast(b: BE, ty: Ty) -> Result<BE, String> {
    if b.ty == ty {
        return Ok(b);
    }
    if ty == Ty::Opaque {
        return Err(format!("cast from {:?} to a type the engine only shows", b.ty));
    }
    if ty == Ty::Str && is_document(&b) {
        return Ok(if b.is_const() { BE::null(Ty::Str, DbType::STRING) } else { BE::new(K::Cast(Box::new(b)), Ty::Str) });
    }
    not_opaque(&b, "a cast")?;
    // (A real's own digits, not those of the double it is computed in.)
    if is_real(&b) && matches!(ty, Ty::Dec(_) | Ty::Num) {
        return Err("a real as a decimal".into());
    }
    if let K::Lit(s) = &b.k {
        if ty == Ty::Str && !s.is_null() {
            return Ok(BE::lit(Scalar::Str(scalar_text(s, b.ty, b.db).into_bytes()), ty));
        }
        return Ok(BE::lit(coerce_scalar(s, b.ty, ty)?, ty));
    }
    let ok = matches!(
        (b.ty, ty),
        (Ty::Int, Ty::Dec(_) | Ty::Num | Ty::F64)
            | (Ty::Dec(_) | Ty::Num, Ty::F64 | Ty::Int | Ty::Num)
            | (Ty::F64, Ty::Int | Ty::Num)
            | (Ty::Date, Ty::Ts)
            | (Ty::Ts, Ty::Date)
            | (Ty::Int | Ty::Dec(_) | Ty::Num | Ty::Raw(_) | Ty::Bool | Ty::F64 | Ty::Ts | Ty::Date | Ty::Iv, Ty::Str)
            | (Ty::Str, Ty::Raw(Raw::Bytea))
            | (Ty::Raw(Raw::Cidr), Ty::Raw(Raw::Inet))
    );
    if !ok {
        return Err(format!("cast from {:?} to {ty:?}", b.ty));
    }
    Ok(BE::new(K::Cast(Box::new(b)), ty))
}

/// A constant of type `from` as type `to`. An untyped string literal is
/// read as `to` (PostgreSQL's unknown-type literal).
pub fn coerce_scalar(s: &Scalar, from: Ty, to: Ty) -> Result<Scalar, String> {
    if from == to || s.is_null() {
        return Ok(s.clone());
    }
    Ok(match (s, to) {
        (Scalar::Str(_), Ty::Raw(Raw::Inet)) if from == Ty::Raw(Raw::Cidr) => s.clone(),
        // (Not trimmed.)
        (Scalar::Str(t), Ty::Raw(Raw::Bytea)) => {
            let t = std::str::from_utf8(t).map_err(|_| "literal is not UTF-8")?;
            Scalar::Str(crate::core::value_codec::byteain(t).map_err(|e| format!("22P02: {e}"))?)
        }
        (Scalar::Str(t), _) => {
            let t = std::str::from_utf8(t).map_err(|_| "literal is not UTF-8")?.trim();
            match to {
                Ty::Date => Scalar::Int(parse_date(t)?),
                // (Of a timestamptz the zone counts, of a timestamp it does
                // not, and which this is compared with is not known here.)
                Ty::Ts if crate::core::value_codec::parse_timestamp_us(t) != Some(parse_ts(t)?) => {
                    return Err("a time zone in a literal".into());
                }
                Ty::Ts => Scalar::Int(parse_ts(t)?),
                // Compared by PostgreSQL's sort key: a month thirty days.
                Ty::Iv => {
                    let (months, days, micros) = crate::core::columnar::sql::parser::interval_text(t)?;
                    let key = (months as i128 * 30 + days as i128) * DAY_US as i128 + micros as i128;
                    Scalar::Int(i64::try_from(key).map_err(|_| "22008: interval out of range".to_string())?)
                }
                Ty::Int => Scalar::Int(t.parse().map_err(|_| format!("bad integer {t:?}"))?),
                Ty::Dec(_) | Ty::Num => {
                    let x = crate::core::rql::pg_numeric::parse_text(t).ok_or("bad numeric")?;
                    match (to, number(x).k) {
                        (Ty::Num, _) => Scalar::Num(x),
                        (_, K::Lit(s @ Scalar::Dec(_))) => s,
                        _ => return Err("a numeric of too many digits".into()),
                    }
                }
                Ty::F64 => Scalar::F64(t.parse().map_err(|_| "bad float")?),
                Ty::Bool => Scalar::Bool(
                    crate::core::value_codec::parse_bool(t)
                        .ok_or_else(|| format!("22P02: invalid input syntax for type boolean: \"{t}\""))?,
                ),
                Ty::Str => s.clone(),
                Ty::Opaque => return Err("a constant of a type the engine only shows".into()),
                Ty::Raw(raw) => Scalar::Str(raw.parse(t).ok_or_else(|| format!("22P02: invalid input syntax for type {}: \"{t}\"", raw.db()))?),
            }
        }
        (Scalar::Int(v), Ty::Dec(_)) => Scalar::Dec(*v as i128 * DEC_ONE),
        (Scalar::Int(v), Ty::Num) => Scalar::Num(PgNum::int(*v as i128)),
        (Scalar::Dec(v), Ty::Num) => Scalar::Num(num_of(*v, places(from))),
        (Scalar::Dec(v), Ty::Dec(_)) => Scalar::Dec(*v),
        (Scalar::Num(v), Ty::F64) => Scalar::F64(num_f64(*v)),
        (Scalar::Num(v), Ty::Int) => Scalar::Int(num_int(*v)?),
        (Scalar::F64(v), Ty::Num) => Scalar::Num(f64_num(*v)?),
        (Scalar::Int(v), Ty::F64) => Scalar::F64(*v as f64),
        (Scalar::Dec(v), Ty::F64) => Scalar::F64(num_f64(num_of(*v, places(from)))),
        (Scalar::Dec(v), Ty::Int) => Scalar::Int(i64::try_from(div_round(*v, DEC_ONE)).map_err(|_| "22003: bigint out of range")?),
        (Scalar::F64(v), Ty::Int) => Scalar::Int(f64_int(*v)?),
        (Scalar::Int(d), Ty::Ts) if from == Ty::Date => Scalar::Int(day_start(*d)),
        (Scalar::Int(t), Ty::Date) if from == Ty::Ts => Scalar::Int(day_on(*t)),
        (s, Ty::Str) => Scalar::Str(scalar_text(s, from, from.db()).into_bytes()),
        _ => return Err(format!("{from:?} constant as {to:?}")),
    })
}

/// The places a decimal type shows.
fn places(ty: Ty) -> u8 {
    if let Ty::Dec(s) = ty { s } else { DEC_SCALE as u8 }
}

fn num_int(v: PgNum) -> Result<i64, String> {
    v.units_at(0).and_then(|m| i64::try_from(m).ok()).ok_or_else(|| "22003: bigint out of range".into())
}

fn f64_num(v: f64) -> Result<PgNum, String> {
    crate::core::rql::pg_numeric::from_f64(v).ok_or_else(|| "22003: value out of range for NUMERIC".into())
}

/// Half to even, as PostgreSQL's cast.
fn f64_int(v: f64) -> Result<i64, String> {
    let v = v.round_ties_even();
    if v >= -(2f64.powi(63)) && v < 2f64.powi(63) { Ok(v as i64) } else { Err("22003: bigint out of range".into()) }
}

/// A date as its text, from the days the engine counts.
pub(super) fn day_text(day: i64) -> String {
    match i32::try_from(day).ok().and_then(|day| crate::core::pg_types::format_date(&day.to_be_bytes())) {
        Some(text) => text,
        None => crate::core::value_codec::format_day(day + PG_EPOCH_DAYS),
    }
}

/// A value's PostgreSQL text (`db` tells a timestamptz, shown with its
/// `+00`, from a timestamp).
fn scalar_text(s: &Scalar, ty: Ty, db: DbType) -> String {
    use crate::core::value_codec as vc;
    match (s, ty) {
        (Scalar::Int(v), Ty::Int) => v.to_string(),
        (Scalar::Int(v), Ty::Iv) => {
            let iv = crate::core::pg_types::interval_between(*v);
            crate::core::pg_types::format_interval(&crate::core::pg_types::encode_interval(iv)).unwrap_or_default()
        }
        (Scalar::Int(v), Ty::Ts) => {
            if db == DbType::DATETIME { vc::show_timestamptz_us(*v) } else { vc::format_timestamp_us(*v) }
        }
        (Scalar::Int(v), Ty::Date) => day_text(*v),
        (Scalar::Dec(v), _) => num_of(*v, places(ty)).to_text(),
        (Scalar::Num(v), _) => v.to_text(),
        (Scalar::F64(v), _) if db == DbType::F32 => vc::pg_float4_text(*v as f32),
        (Scalar::F64(v), _) => vc::pg_float8_text(*v),
        (Scalar::Bool(b), _) => if *b { "true" } else { "false" }.into(),
        (Scalar::Str(b), Ty::Raw(raw)) => match raw {
            Raw::Uuid => crate::core::value_codec::format_uuid(b),
            // A cast to text shows the netmask of a single host too.
            Raw::Inet | Raw::Cidr => crate::core::value_codec::format_cidr(b).unwrap_or_default(),
            Raw::Mac | Raw::Mac8 => crate::core::pg_types::format_macaddr(b),
            Raw::Bytea => crate::core::value_codec::format_bytea(b),
            Raw::Time => crate::core::pg_types::format_time(b).unwrap_or_default(),
            Raw::Numeric => crate::core::rql::wide_numeric::read_cell(b, None).map(|v| v.to_text()).unwrap_or_default(),
        },
        (Scalar::Str(b), Ty::Opaque) if db == DbType::JSONB && crate::core::jsonb::looks_encoded(b) => {
            let mut text = Vec::with_capacity(b.len() + 16);
            match crate::core::jsonb::render_text_into(b, &mut text) {
                Ok(()) => String::from_utf8_lossy(&text).into_owned(),
                Err(_) => String::from_utf8_lossy(b).into_owned(),
            }
        }
        (Scalar::Str(b), _) => String::from_utf8_lossy(b).into_owned(),
        (Scalar::Int(v), _) => v.to_string(),
        (Scalar::Null, _) => String::new(),
    }
}

/// `div_round(a, DEC_ONE)`, by 32-bit long division (each step a 64-bit
/// division by a constant, which compiles to multiplications) instead of a
/// 128-bit division call.
#[inline]
pub fn div_round_dec(a: i128) -> i128 {
    const D: u64 = DEC_ONE as u64;
    let u = a.unsigned_abs();
    let mut rem: u64 = 0;
    let mut q: u128 = 0;
    for shift in [96u32, 64, 32, 0] {
        let cur = (rem << 32) | ((u >> shift) as u64 & 0xffff_ffff);
        q |= ((cur / D) as u128) << shift;
        rem = cur % D;
    }
    if rem * 2 >= D {
        q += 1;
    }
    if a < 0 { -(q as i128) } else { q as i128 }
}

/// The product of two decimals whose places together are the engine's at
/// most, at the engine's scale.
#[inline]
fn mul_dec(x: i128, y: i128) -> Result<i128, String> {
    match x.checked_mul(y) {
        Some(p) => Ok(div_round_dec(p)),
        None => PgNum::trimmed(x, DEC_SCALE)
            .mul(PgNum::trimmed(y, DEC_SCALE))
            .and_then(|p| p.units_at(DEC_SCALE))
            .ok_or_else(|| crate::core::rql::expr::PAST_38_DIGITS.into()),
    }
}

/// `a / b` rounded half away from zero.
pub fn div_round(a: i128, b: i128) -> i128 {
    let q = a / b;
    let r = a % b;
    if r.abs() * 2 >= b.abs() { q + if (a < 0) != (b < 0) { -1 } else { 1 } } else { q }
}

fn binary(op: BinOp, l: BE, r: BE) -> Result<BE, String> {
    let cmp = match op {
        BinOp::Eq => Some(Cmp::Eq),
        BinOp::Ne => Some(Cmp::Ne),
        BinOp::Lt => Some(Cmp::Lt),
        BinOp::Le => Some(Cmp::Le),
        BinOp::Gt => Some(Cmp::Gt),
        BinOp::Ge => Some(Cmp::Ge),
        _ => None,
    };
    if let Some(c) = cmp {
        return compare(c, l, r);
    }
    if op == BinOp::Concat {
        // (`bytea || bytea` is of their bytes, not of their text.)
        if [&l, &r].iter().any(|b| b.ty == Ty::Raw(Raw::Bytea)) {
            return Err("|| of a bytea".into());
        }
        // (`jsonb || jsonb` is a document, not the text of two.)
        not_opaque(&l, "||")?;
        not_opaque(&r, "||")?;
        let l = cast(as_text(l), Ty::Str)?;
        let r = cast(as_text(r), Ty::Str)?;
        return Ok(BE::new(K::Concat(Box::new(l), Box::new(r)), Ty::Str));
    }
    let a = match op {
        BinOp::Add => Arith::Add,
        BinOp::Sub => Arith::Sub,
        BinOp::Mul => Arith::Mul,
        BinOp::Div => Arith::Div,
        BinOp::Mod => Arith::Mod,
        _ => unreachable!(),
    };
    // timestamp - timestamp (a date read as its midnight): an interval.
    if a == Arith::Sub && matches!(l.ty, Ty::Date | Ty::Ts) && matches!(r.ty, Ty::Date | Ty::Ts) && (l.ty == Ty::Ts || r.ty == Ty::Ts) {
        return between(l, r);
    }
    // date - date: the days between, an integer.
    if l.ty == Ty::Date && r.ty == Ty::Date && a == Arith::Sub {
        // (The operands keep their type: one may be a cast to it.)
        return Ok(BE { k: K::Arith(a, Box::new(l), Box::new(r)), ty: Ty::Int, db: DbType::I32 }.folded());
    }
    // date ± integer: a date that many days on.
    if l.ty == Ty::Date && matches!(a, Arith::Add | Arith::Sub) && r.ty == Ty::Int {
        if let K::Lit(Scalar::Int(n)) = r.k {
            let n = if a == Arith::Add { n } else { -n };
            return Ok(BE::new(K::Shift { e: Box::new(l), months: 0, days: n, micros: 0 }, Ty::Date).folded());
        }
    }
    arith(a, l, r)
}

/// `l op r` in the type PostgreSQL's operator gives, places and all: the
/// more of the two for `+`, `-` and `%`, their sum for `*`; a quotient's
/// depend on its value.
pub fn arith(op: Arith, l: BE, r: BE) -> Result<BE, String> {
    // `v + NULL`: NULL, in the type of the other operand.
    let untyped = |b: &BE| b.ty == Ty::Str && matches!(b.k, K::Lit(Scalar::Null));
    let typed = |b: &BE| b.ty == Ty::Int || is_real(b);
    let (left, right) = (untyped(&l) && typed(&r), untyped(&r) && typed(&l));
    if left || right {
        let of = if left { r } else { l };
        return Ok(BE::null(of.ty, of.db));
    }
    // (Of two reals: rounded to a real, and past its range an error.)
    if is_real(&l) && is_real(&r) {
        return Err("arithmetic on two reals".into());
    }
    let (l, r) = coerce_pair(l, r)?;
    if !l.ty.numeric() {
        return Err(format!("arithmetic on {:?}", l.ty));
    }
    let (ty, db) = match (l.ty, r.ty) {
        (Ty::Int, _) => (Ty::Int, int_db(int_width(&l.db).max(int_width(&r.db)))),
        (Ty::Dec(a), Ty::Dec(b)) => {
            let ty = match op {
                Arith::Add | Arith::Sub | Arith::Mod => Ty::Dec(a.max(b)),
                Arith::Mul if (a + b) as u32 <= DEC_SCALE => Ty::Dec(a + b),
                _ => Ty::Num,
            };
            (ty, DbType::DECIMAL)
        }
        (ty, _) => (ty, ty.db()),
    };
    let (l, r) = if ty == Ty::Num { (cast(l, ty)?, cast(r, ty)?) } else { (l, r) };
    Ok(BE { k: K::Arith(op, Box::new(l), Box::new(r)), ty, db }.folded())
}

/// `l - r` of two timestamps (or a date and a timestamp), an interval.
fn between(l: BE, r: BE) -> Result<BE, String> {
    let (l, r) = in_one_zone(l, r)?;
    // Both as timestamps (a cast takes the type it is bound with, so the
    // operands keep theirs): the subtraction is of their microseconds.
    let (l, r) = (cast(l, Ty::Ts)?, cast(r, Ty::Ts)?);
    Ok(BE { k: K::Arith(Arith::Sub, Box::new(l), Box::new(r)), ty: Ty::Iv, db: DbType::INTERVAL }.folded())
}

/// `x <op> INTERVAL …` of an interval `x`: compared by PostgreSQL's sort key
/// (a month thirty days, a day 24 hours), which for `x` is its microseconds.
fn compared_with_interval(op: BinOp, x: BE, months: i64, days: i64, micros: i64) -> Result<BE, String> {
    if x.ty == Ty::Opaque {
        return binary(op, x, interval_cell(months, days, micros)?);
    }
    if x.ty != Ty::Iv {
        return Err(format!("{:?} compared with an interval", x.ty));
    }
    let key = (months as i128 * 30 + days as i128) * DAY_US as i128 + micros as i128;
    let key = i64::try_from(key).map_err(|_| "22008: interval out of range".to_string())?;
    binary(op, x, BE::lit(Scalar::Int(key), Ty::Iv))
}

/// Binds `date ± INTERVAL …`: the interval is not a value there, and never
/// reaches [`literal`].
pub fn shift(e: BE, sign: i64, months: i64, days: i64, micros: i64) -> Result<BE, String> {
    if !matches!(e.ty, Ty::Date | Ty::Ts) {
        return Err("interval arithmetic on a non-date".into());
    }
    // PostgreSQL: date ± interval is a timestamp.
    let e = cast(e, Ty::Ts)?;
    let db = e.db.clone();
    let zone = crate::core::session_zone::current();
    if !zone.is_utc() && db == DbType::DATETIME && (months != 0 || days != 0) {
        // Months and days on the session's calendar, the rest on the instant.
        let k = K::Shift { e: Box::new(to_wall(e)), months: sign * months, days: sign * days, micros: 0 };
        let e = to_instant(BE { k, ty: Ty::Ts, db: DbType::TIMESTAMP }.folded())?;
        let k = K::Shift { e: Box::new(e), months: 0, days: 0, micros: sign * micros };
        return Ok(BE { k, ty: Ty::Ts, db }.folded());
    }
    let k = K::Shift { e: Box::new(e), months: sign * months, days: sign * days, micros: sign * micros };
    Ok(BE { k, ty: Ty::Ts, db }.folded())
}

pub fn coerce_pair(l: BE, r: BE) -> Result<(BE, BE), String> {
    not_opaque(&l, "a comparison")?;
    not_opaque(&r, "a comparison")?;
    if compared_alike(l.ty, r.ty) {
        return Ok((l, r));
    }
    // An untyped string literal takes the other side's type.
    if is_real(&r) && l.ty == Ty::Str && matches!(l.k, K::Lit(_)) {
        return Ok((to_real(l)?, r));
    }
    if is_real(&l) && r.ty == Ty::Str && matches!(r.k, K::Lit(_)) {
        let r = to_real(r)?;
        return Ok((l, r));
    }
    if l.ty == Ty::Str && matches!(l.k, K::Lit(_)) {
        let ty = r.ty;
        return Ok((cast(l, ty)?, r));
    }
    if r.ty == Ty::Str && matches!(r.k, K::Lit(_)) {
        let ty = l.ty;
        return Ok((l, cast(r, ty)?));
    }
    let ty = r.ty;
    let l = in_common(l, ty)?;
    let ty = l.ty;
    Ok((l, in_common(r, ty)?))
}

pub fn compare(c: Cmp, l: BE, r: BE) -> Result<BE, String> {
    // A NULL literal: the comparison is NULL.
    if matches!(l.k, K::Lit(Scalar::Null)) || matches!(r.k, K::Lit(Scalar::Null)) {
        return Ok(BE::lit(Scalar::Null, Ty::Bool));
    }
    if l.ty.only_shown() || r.ty.only_shown() {
        return compare_cells(c, l, r);
    }
    let (l, r) = in_one_zone(l, r)?;
    // A date compared with a timestamp constant: compared as dates, the
    // bound moved to the day that keeps the answer (the column stays a date,
    // so its statistics prune and nothing is converted per row).
    let (c, l, r) = if l.is_const() && !r.is_const() { (c.flip(), r, l) } else { (c, l, r) };
    if l.ty == Ty::Date && r.ty == Ty::Ts {
        if let K::Lit(Scalar::Int(t)) = r.k {
            let day = day_on(t);
            let exact = crate::core::date_input::begins_a_day(t);
            let (c, bound) = match c {
                Cmp::Lt | Cmp::Ge if !exact => (c, day + 1),
                // Never equal, and unknown for a NULL date.
                Cmp::Eq | Cmp::Ne if !exact => {
                    let day = BE::lit(Scalar::Int(day), Ty::Date);
                    let on = |c: Cmp| BE::new(K::Cmp(c, Box::new(l.clone()), Box::new(day.clone())), Ty::Bool);
                    let both = vec![on(Cmp::Eq), on(Cmp::Ne)];
                    return Ok(BE::new(if c == Cmp::Eq { K::And(both) } else { K::Or(both) }, Ty::Bool));
                }
                c => (c, day),
            };
            let r = BE::lit(Scalar::Int(bound), Ty::Date);
            return Ok(BE::new(K::Cmp(c, Box::new(l), Box::new(r)), Ty::Bool));
        }
    }
    let (l, r) = coerce_pair(plain(l), plain(r))?;
    // Constants on the right, so evaluation has one shape to look for.
    let (c, l, r) = if l.is_const() && !r.is_const() { (c.flip(), r, l) } else { (c, l, r) };
    Ok(BE::new(K::Cmp(c, Box::new(l), Box::new(r)), Ty::Bool).folded())
}

/// Whether two cells of the type `db` are compared, for `=` and `<`, as
/// PostgreSQL compares the values (`concurrent_processor::compare_bytes_as_type`).
/// The others have no order there, or no `=` of their own: the shapes, a
/// `tsvector`, the vectors.
fn cells_compare(db: &DbType) -> bool {
    matches!(
        db,
        DbType::DECIMAL
            | DbType::ARRAY
            | DbType::ARRAYOF(_)
            | DbType::JSONB
            | DbType::BIT
            | DbType::VARBIT
            | DbType::INTERVAL
            | DbType::TIMETZ
            | DbType::INT4RANGE
            | DbType::INT8RANGE
            | DbType::NUMRANGE
            | DbType::TSRANGE
            | DbType::TSTZRANGE
            | DbType::DATERANGE
    )
}

/// The cell a column of the type `db` would hold for a constant's `text`.
fn cell_of(text: &str, db: &DbType) -> Result<Vec<u8>, String> {
    use crate::core::value_codec as vc;
    let bad = || {
        let why = vc::refusal_message(db, text);
        match db {
            // (A range whose bounds cross has a code of its own, told by its
            // words.)
            _ if why == crate::core::range_ops::CROSSED_BOUNDS => why,
            _ if why.starts_with("date/time field value") => format!("22008: {why}"),
            DbType::INTERVAL | DbType::TIMETZ => format!("22007: {why}"),
            _ => format!("22P02: {why}"),
        }
    };
    match db {
        DbType::DECIMAL => vc::own_scale_cell_any(text),
        DbType::ARRAYOF(code) => {
            let raw = vc::parse_array_literal(text).ok_or_else(bad)?;
            let held = vc::hold_array_elements(&raw, &DbType::from_byte(*code)).map_err(|e| format!("22P02: {e}"))?;
            Some(held.unwrap_or(raw))
        }
        db => vc::encode_literal(db, text),
    }
    .ok_or_else(bad)
}

/// An `interval` constant as a stored cell.
fn interval_cell(months: i64, days: i64, micros: i64) -> Result<BE, String> {
    let small = |v: i64| i32::try_from(v).map_err(|_| "22008: interval out of range".to_string());
    let iv = crate::core::pg_types::Interval { months: small(months)?, days: small(days)?, micros };
    let cell = crate::core::pg_types::encode_interval(iv);
    Ok(BE { k: K::Lit(Scalar::Str(cell)), ty: Ty::Opaque, db: DbType::INTERVAL })
}

/// `b` as a cell of the type `db`: a column of that type, or a constant.
fn as_cell(b: BE, db: &DbType) -> Result<BE, String> {
    let array = |t: &DbType| matches!(t, DbType::ARRAY | DbType::ARRAYOF(_));
    if b.ty.only_shown() {
        // (`varbit` beside `bit` is compared as one, as in PostgreSQL.)
        let bits = |t: &DbType| matches!(t, DbType::BIT | DbType::VARBIT);
        let same = b.db == *db || array(&b.db) && array(db) || bits(&b.db) && bits(db);
        return if same { Ok(b) } else { Err(format!("a {} compared with a {db}", b.db)) };
    }
    let text = match &b.k {
        K::Lit(Scalar::Str(t)) if b.ty == Ty::Str => std::str::from_utf8(t).map_err(|_| "literal is not UTF-8")?.to_string(),
        K::Lit(s) if *db == DbType::DECIMAL && matches!(b.ty, Ty::Int | Ty::Dec(_) | Ty::Num) => scalar_text(s, b.ty, b.db.clone()),
        // An interval computed of constants.
        K::Lit(Scalar::Int(v)) if *db == DbType::INTERVAL && b.ty == Ty::Iv => return interval_cell(0, 0, *v),
        // Beside a column that was read as numbers: as it is stored, then.
        _ if *db == DbType::DECIMAL && b.ty.numeric() => return Err(crate::core::rql::expr::PAST_38_DIGITS.into()),
        _ => return Err(format!("{:?} compared with a {db}", b.ty)),
    };
    let ty = if *db == DbType::DECIMAL { Ty::Raw(Raw::Numeric) } else { Ty::Opaque };
    Ok(BE { k: K::Lit(Scalar::Str(cell_of(&text, db)?)), ty, db: db.clone() })
}

/// [`compare`] where a side is [only shown](Ty::only_shown).
fn compare_cells(c: Cmp, l: BE, r: BE) -> Result<BE, String> {
    let (c, l, r) = if l.is_const() && !r.is_const() { (c.flip(), r, l) } else { (c, l, r) };
    // An interval that was computed: by the microseconds it counts, which is
    // what an interval is compared by.
    if l.ty == Ty::Iv
        && let K::Lit(Scalar::Str(cell)) = &r.k
        && r.db == DbType::INTERVAL
    {
        let iv = crate::core::pg_types::decode_interval(cell).ok_or("an interval that cannot be read")?;
        // An infinity is past every interval that was computed.
        let key = match iv.infinity() {
            Some(last) => if last { i64::MAX } else { i64::MIN },
            None => i64::try_from(crate::core::pg_types::interval_sort_key(iv)).map_err(|_| "22008: interval out of range")?,
        };
        return Ok(BE::new(K::Cmp(c, Box::new(l), Box::new(BE::lit(Scalar::Int(key), Ty::Iv))), Ty::Bool).folded());
    }
    let db = if l.ty.only_shown() { l.db.clone() } else { r.db.clone() };
    if !cells_compare(&db) {
        return Err(format!("a comparison of a {db}"));
    }
    let (l, r) = (Box::new(as_cell(l, &db)?), Box::new(as_cell(r, &db)?));
    Ok(BE::new(K::CellCmp { cmp: c, db, l, r }, Ty::Bool).folded())
}

impl BE {
    /// Evaluates a constant expression at bind time.
    pub fn folded(self) -> BE {
        let mut cols = Vec::new();
        self.columns(&mut cols);
        if !cols.is_empty() || matches!(self.k, K::Lit(_)) {
            return self;
        }
        let one = Batch::new(Vec::new(), 1);
        match eval(&self, &one) {
            Ok(v) => {
                let s = v.scalar(0);
                if matches!((&s, self.ty), (Scalar::Int(v), Ty::Int) if check_width(&[*v], None, &self.db).is_err()) {
                    return self;
                }
                BE { k: K::Lit(s), ty: self.ty, db: self.db }
            }
            Err(_) => self,
        }
    }
}

// ----------------------------------------------------------------- LIKE

/// A compiled LIKE pattern: literal pieces between `%`, `_` kept inside.
#[derive(Clone, Debug)]
pub struct Like {
    pieces: Vec<Vec<u8>>,
    /// A SIMD finder for each middle piece (`None` for an empty one).
    finders: Vec<Option<memchr::memmem::Finder<'static>>>,
    starts: bool,
    ends: bool,
    underscore: bool,
    raw: Vec<u8>,
}

impl Like {
    pub fn compile(p: &[u8]) -> Like {
        let underscore = p.contains(&b'_') || p.contains(&b'\\');
        let pieces: Vec<Vec<u8>> = p.split(|b| *b == b'%').map(|s| s.to_vec()).collect();
        let finders = pieces
            .iter()
            .map(|x| (!x.is_empty()).then(|| memchr::memmem::Finder::new(x).into_owned()))
            .collect();
        Like { starts: !p.starts_with(b"%"), ends: !p.ends_with(b"%"), pieces, finders, underscore, raw: p.to_vec() }
    }

    /// The pieces of a pattern that asks only for them somewhere, in order
    /// (`%a%b%`).
    fn in_order(&self) -> Option<Vec<&[u8]>> {
        let (first, rest) = self.pieces.split_first()?;
        let (last, middle) = rest.split_last()?;
        if self.underscore || !first.is_empty() || !last.is_empty() {
            return None;
        }
        let parts: Vec<&[u8]> = middle.iter().filter(|p| !p.is_empty()).map(|p| &p[..]).collect();
        (!parts.is_empty()).then_some(parts)
    }

    pub fn matches(&self, s: &[u8]) -> bool {
        if self.underscore {
            return like_general(&self.raw, s);
        }
        let n = self.pieces.len();
        if n == 1 {
            return s == &self.pieces[0][..];
        }
        let first = &self.pieces[0];
        let last = &self.pieces[n - 1];
        if !s.starts_with(first) || !s.ends_with(last) || s.len() < first.len() + last.len() {
            return false;
        }
        let mut rest = &s[first.len()..s.len() - last.len()];
        for f in self.finders[1..n - 1].iter().flatten() {
            match f.find(rest) {
                Some(at) => rest = &rest[at + f.needle().len()..],
                None => return false,
            }
        }
        let _ = (self.starts, self.ends);
        true
    }
}

/// LIKE with `_` (one character) and `\` escapes, by characters.
fn like_general(p: &[u8], s: &[u8]) -> bool {
    let (Ok(p), Ok(s)) = (std::str::from_utf8(p), std::str::from_utf8(s)) else { return false };
    let p: Vec<char> = p.chars().collect();
    let s: Vec<char> = s.chars().collect();
    fn go(p: &[char], s: &[char]) -> bool {
        match p.first() {
            None => s.is_empty(),
            Some('%') => (0..=s.len()).any(|i| go(&p[1..], &s[i..])),
            Some('_') => !s.is_empty() && go(&p[1..], &s[1..]),
            Some('\\') if p.len() > 1 => s.first() == Some(&p[1]) && go(&p[2..], &s[1..]),
            Some(c) => s.first() == Some(c) && go(&p[1..], &s[1..]),
        }
    }
    go(&p, &s)
}

// ------------------------------------------------------------ evaluation

/// An evaluated expression: a column, or one value for every row.
pub enum V {
    Col(Col),
    Const(Scalar, Ty, DbType),
}

impl V {
    pub fn scalar(&self, i: usize) -> Scalar {
        match self {
            V::Col(c) => c.scalar(i),
            V::Const(s, _, _) => s.clone(),
        }
    }

    /// Row `i` of a string: its bytes, or `None` of NULL.
    fn bytes(&self, i: usize) -> Option<&[u8]> {
        match self {
            V::Col(Col { data: Data::Str(v), nulls, .. }) if !nulls.as_ref().is_some_and(|n| n[i]) => Some(v.get(i)),
            V::Const(Scalar::Str(s), ..) => Some(s),
            _ => None,
        }
    }

    /// [`Self::into_col`], with room for a long text repeated in each row.
    pub fn held_col(self, n: usize) -> Result<Col, String> {
        if let V::Const(Scalar::Str(s), ..) = &self
            && s.len().saturating_mul(n) >= crate::core::large_memory::LARGE
        {
            super::room::enough(2 * s.len().saturating_mul(n))?;
        }
        Ok(self.into_col(n))
    }

    pub fn into_col(self, n: usize) -> Col {
        match self {
            V::Col(c) => c,
            V::Const(s, ty, db) => Col::repeat(&s, ty, db, n),
        }
    }
}

thread_local! {
    /// Bytes of text this thread's expressions made since it was last asked
    /// ([`next_part`]).
    static MADE: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    /// An expression is being computed, and was looked over for whether to do
    /// so in parts: what is under it is not looked over again.
    static LOOKED_OVER: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

/// The rows a part begins with whose texts' length is not known yet, and the
/// text a part is to make.
pub const FIRST_PART: usize = 64;
const PART_TEXT: usize = 4 << 20;

/// How many rows to take next, after `rows` of them made the text counted
/// since the last call: fewer when they are wide.
pub fn next_part(rows: usize) -> usize {
    let made = MADE.replace(0);
    let most = rows.saturating_mul(16).max(1);
    if made == 0 { most } else { (PART_TEXT / (made / rows.max(1) + 1)).clamp(1, most) }
}

/// The texts one expression makes for a batch: room is taken for them as
/// they grow, and the statement refused when there is none.
#[derive(Default)]
struct Made {
    bytes: usize,
    looked: usize,
    room: crate::core::large_memory::Growth,
}

impl Made {
    #[inline]
    fn add(&mut self, bytes: usize) -> Result<(), String> {
        self.bytes += bytes;
        if self.bytes - self.looked < 64 << 10 {
            return Ok(());
        }
        self.looked = self.bytes;
        // The text, and its vector's room to grow.
        self.room.reach(2 * self.bytes as u64)
    }
}

impl Drop for Made {
    fn drop(&mut self) {
        MADE.set(MADE.get().saturating_add(self.bytes));
    }
}

/// Sets [`LOOKED_OVER`] while the outermost expression is computed.
struct LookedOver;

impl LookedOver {
    fn begin() -> LookedOver {
        LOOKED_OVER.set(true);
        LookedOver
    }
}

impl Drop for LookedOver {
    fn drop(&mut self) {
        LOOKED_OVER.set(false);
    }
}

/// [`eval`] some rows at a time, for an expression that reads long texts it
/// makes and answers with something shorter: only a part's texts are held.
#[inline(never)]
fn eval_in_parts(e: &BE, b: &Batch) -> Result<V, String> {
    let mut read = Vec::new();
    e.columns(&mut read);
    let e = e.remap(&|c| read.iter().position(|r| *r == c).unwrap_or(0));
    let mut taken = crate::core::large_memory::Growth::default();
    let (mut out, mut held) = (Vec::new(), 0);
    let (mut at, mut rows) = (0, FIRST_PART);
    MADE.set(0);
    while at < b.rows {
        rows = rows.min(b.rows - at);
        let part = Batch::new(read.iter().map(|c| b.cols[*c].slice(at, rows)).collect(), rows);
        let Some(made) = room::narrow(|| eval(&e, &part)?.held_col(rows)) else {
            // (One row alone is never too wide.)
            MADE.set(0);
            rows = (rows / 2).max(1);
            continue;
        };
        let one = Batch::new(vec![made?], rows);
        held += one.bytes();
        // Whoever asked for all of these rows may be told to ask for fewer.
        room::growing(0, b.rows, held)?;
        taken.reach(2 * held as u64)?;
        out.push(one);
        at += rows;
        rows = next_part(rows);
    }
    // What it answered with is what its own reader is to know of.
    MADE.set(held);
    let whole = Batch::concat(out, &[(e.ty, e.db.clone())]);
    whole.cols.into_iter().next().map(V::Col).ok_or_else(|| "an expression without a column".to_string())
}

/// [`eval`] as a column, borrowing the batch's own column for a column
/// reference instead of copying it.
pub fn eval_col<'a>(e: &BE, b: &'a Batch) -> Result<std::borrow::Cow<'a, Col>, String> {
    match &e.k {
        K::Col(i) => Ok(std::borrow::Cow::Borrowed(&b.cols[*i])),
        _ => Ok(std::borrow::Cow::Owned(eval(e, b)?.held_col(b.rows)?)),
    }
}

pub fn eval(e: &BE, b: &Batch) -> Result<V, String> {
    crate::core::stack_limit::check()?;
    let n = b.rows;
    crate::core::cancel::turn(n)?;
    let _looked_over = if n > FIRST_PART && !LOOKED_OVER.get() {
        let looked_over = LookedOver::begin();
        if e.under(&|e| e.holds_made_text()) {
            return eval_in_parts(e, b);
        }
        Some(looked_over)
    } else {
        None
    };
    Ok(match &e.k {
        K::Col(i) => V::Col(b.cols[*i].clone()),
        K::Lit(s) => V::Const(s.clone(), e.ty, e.db.clone()),
        K::Cmp(c, l, r) => V::Col(eval_cmp(*c, l, r, b)?),
        K::CellCmp { cmp, db, l, r } => V::Col(eval_cells(*cmp, db, l, r, b)?),
        K::And(parts) | K::Or(parts) => {
            let and = matches!(e.k, K::And(_));
            // Three-valued: value and null per row.
            let mut val = vec![and; n];
            let mut null = vec![false; n];
            for p in parts {
                let v = match eval_col(p, b) {
                    Ok(v) => v,
                    Err(e) if room::too_wide() => return Err(e),
                    // An error in rows an earlier part has decided is none.
                    Err(_) => {
                        let undecided: Vec<bool> = val.iter().zip(&null).map(|(v, n)| *v == and || *n).collect();
                        Cow::Owned(eval_where(p, b, &undecided)?.into_col(n))
                    }
                };
                let Data::Bool(x) = &v.data else { return Err("non-boolean in AND/OR".into()) };
                for i in 0..n {
                    let pn = v.is_null(i);
                    if and {
                        if !pn && !x[i] {
                            val[i] = false;
                            null[i] = false;
                        } else if pn && val[i] {
                            null[i] = true;
                        }
                    } else if !pn && x[i] {
                        val[i] = true;
                        null[i] = false;
                    } else if pn && !val[i] {
                        null[i] = true;
                    }
                }
            }
            for i in 0..n {
                if null[i] {
                    val[i] = false;
                }
            }
            let any = null.iter().any(|x| *x);
            V::Col(Col { ty: Ty::Bool, db: DbType::BOOL, data: Data::Bool(val), nulls: any.then_some(null) })
        }
        K::Not(x) => {
            let v = eval_col(x, b)?;
            let Data::Bool(d) = &v.data else { return Err("NOT of a non-boolean".into()) };
            V::Col(Col { ty: Ty::Bool, db: DbType::BOOL, data: Data::Bool(d.iter().map(|x| !x).collect()), nulls: v.nulls.clone() })
        }
        K::IsNull(x, neg) => {
            let v = eval(x, b)?;
            match v {
                V::Const(s, _, _) => V::Const(Scalar::Bool(s.is_null() != *neg), Ty::Bool, DbType::BOOL),
                V::Col(c) => {
                    let out: Vec<bool> = (0..n).map(|i| c.is_null(i) != *neg).collect();
                    V::Col(Col { ty: Ty::Bool, db: DbType::BOOL, data: Data::Bool(out), nulls: None })
                }
            }
        }
        K::InList(x, list, neg) => {
            let c = eval_col(x, b)?;
            let pad = padded(&c.db);
            let mut out = vec![false; n];
            let has_null = list.iter().any(Scalar::is_null);
            match &c.data {
                Data::I64(v) => {
                    let set: Vec<i64> = list.iter().filter_map(|s| if let Scalar::Int(x) = s { Some(*x) } else { None }).collect();
                    for i in 0..n {
                        out[i] = set.contains(&v[i]);
                    }
                }
                Data::Str(v) => {
                    let set: Vec<&[u8]> = list.iter().filter_map(|s| if let Scalar::Str(x) = s { Some(&x[..]) } else { None }).collect();
                    out = v.map_bool(|s| set.iter().any(|t| str_eq(s, t, pad)));
                }
                _ => {
                    for i in 0..n {
                        let s = c.scalar(i);
                        out[i] = list.iter().any(|t| match (&s, t) {
                            (Scalar::F64(x), Scalar::F64(y)) => float_order(*x, *y).is_eq(),
                            _ => scalar_cmp(&s, t, pad) == Some(std::cmp::Ordering::Equal),
                        });
                    }
                }
            }
            let mut nulls = c.nulls.clone().unwrap_or_else(|| vec![false; n]);
            for i in 0..n {
                if !out[i] && has_null {
                    nulls[i] = true;
                }
                if *neg {
                    out[i] = !out[i];
                }
            }
            let any = nulls.iter().any(|x| *x);
            V::Col(Col { ty: Ty::Bool, db: DbType::BOOL, data: Data::Bool(out), nulls: any.then_some(nulls) })
        }
        K::Like(x, pat, neg) => {
            let c = eval_col(x, b)?;
            let Data::Str(v) = &c.data else { return Err("LIKE of a non-string".into()) };
            let pad = padded(&c.db);
            // `%a%b%`: looked for in all the strings at once.
            if !pad
                && let Some(parts) = pat.in_order()
                && let Some(cells) = v.cells()
            {
                let mut bits = vec![0u64; n.div_ceil(64)];
                cells.contains_in_order(kernels(), &parts, &mut bits);
                let out = (0..n).map(|i| (bits[i / 64] >> (i % 64) & 1 == 1) != *neg).collect();
                return Ok(V::Col(Col { ty: Ty::Bool, db: DbType::BOOL, data: Data::Bool(out), nulls: c.nulls.clone() }));
            }
            // A `character(n)` is matched as it is shown: padded to `n`.
            let width = match &c.db {
                DbType::BPCHAR(w) => *w as usize,
                _ => 0,
            };
            let out: Vec<bool> = v.map_bool(|s| {
                // (One of no length has the blanks it is shown with.)
                if !pad || c.db == DbType::BPCHAR(0) {
                    return pat.matches(s) != *neg;
                }
                let s = trim_pad(s);
                let chars = s.iter().filter(|b| **b & 0xC0 != 0x80).count();
                if chars >= width {
                    return pat.matches(s) != *neg;
                }
                let mut shown = Vec::with_capacity(s.len() + width - chars);
                shown.extend_from_slice(s);
                shown.resize(s.len() + width - chars, b' ');
                pat.matches(&shown) != *neg
            });
            V::Col(Col { ty: Ty::Bool, db: DbType::BOOL, data: Data::Bool(out), nulls: c.nulls.clone() })
        }
        K::Arith(op, l, r) => {
            let v = eval_arith(*op, l, r, e.ty, b)?;
            match v {
                V::Col(mut c) if e.ty == Ty::Int => {
                    if let Data::I64(x) = &c.data {
                        check_width(x, c.nulls.as_ref(), &e.db)?;
                    }
                    c.db = e.db.clone();
                    V::Col(c)
                }
                V::Const(Scalar::Int(x), Ty::Int, _) => {
                    check_width(&[x], None, &e.db)?;
                    V::Const(Scalar::Int(x), Ty::Int, e.db.clone())
                }
                v => v,
            }
        }
        K::Fit { e: x, digits, places } => {
            let past = || "22003: numeric field overflow".to_string();
            let c = eval(x, b)?.into_col(n).wide().into_owned();
            let data = match c.data {
                Data::I128(mut v) => {
                    let (unit, most) = (dec_mul(*places), 10i128.checked_pow(digits + DEC_SCALE - places));
                    let round = self::places(c.ty) as u32 > *places;
                    for (_, x) in v.iter_mut().enumerate().filter(|(i, _)| !c.nulls.as_ref().is_some_and(|n| n[*i])) {
                        if round {
                            *x = div_round(*x, unit) * unit;
                        }
                        if most.is_some_and(|m| x.abs() >= m) {
                            return Err(past());
                        }
                    }
                    Data::I128(v)
                }
                Data::Num(mut v) => {
                    let most = 10i128.pow(*digits);
                    for (i, x) in v.iter_mut().enumerate() {
                        if c.nulls.as_ref().is_some_and(|n| n[i]) {
                            continue;
                        }
                        *x = x.round_to(*places).filter(|x| x.m.abs() < most).ok_or_else(past)?;
                    }
                    Data::Num(v)
                }
                _ => return Err("a cast to NUMERIC of another type".into()),
            };
            V::Col(Col { ty: e.ty, db: DbType::DECIMAL, data, nulls: c.nulls })
        }
        K::Neg(x) => {
            let c = eval_col(x, b)?.wide().into_owned();
            let data = match c.data {
                Data::I64(v) => {
                    let null = |i: usize| c.nulls.as_ref().is_some_and(|n| n[i]);
                    let out: Vec<i64> = v.iter().map(|x| x.wrapping_neg()).collect();
                    // (The least value alone has no negation.)
                    if v.iter().enumerate().any(|(i, x)| *x == i64::MIN && !null(i)) {
                        return Err(BIGINT.into());
                    }
                    check_width(&out, c.nulls.as_ref(), &e.db)?;
                    Data::I64(out)
                }
                Data::I128(v) => Data::I128(v.into_iter().map(|x| -x).collect()),
                Data::Num(v) => Data::Num(v.into_iter().map(|x| PgNum { m: -x.m, s: x.s }).collect()),
                Data::F64(v) => Data::F64(v.into_iter().map(|x| -x).collect()),
                _ => return Err("negation of a non-number".into()),
            };
            V::Col(Col { ty: c.ty, db: e.db.clone(), data, nulls: c.nulls })
        }
        K::Cast(x) => {
            let v = eval(x, b)?;
            match v {
                V::Const(s, ty, db) => {
                    let s = if e.ty == Ty::Str && !s.is_null() {
                        Scalar::Str(scalar_text(&s, ty, db).into_bytes())
                    } else {
                        coerce_scalar(&s, ty, e.ty)?
                    };
                    if let (Scalar::Int(v), Ty::Int) = (&s, e.ty) {
                        check_width(&[*v], None, &e.db)?;
                    }
                    let s = match s {
                        Scalar::F64(v) if e.db == DbType::F32 => Scalar::F64(real_of(v)?),
                        s => s,
                    };
                    V::Const(s, e.ty, e.db.clone())
                }
                V::Col(mut c) => {
                    // A timestamp's text follows the type it was bound as:
                    // `ts AT TIME ZONE 'UTC'` reads a timestamptz column as a
                    // timestamp, shown with no zone.
                    // And a real's is not a double's.
                    if matches!(x.ty, Ty::Ts | Ty::F64) && c.ty == x.ty {
                        c.db = x.db.clone();
                    }
                    let mut c = cast_col(c, e.ty)?;
                    if let Data::F64(v) = &mut c.data
                        && e.db == DbType::F32
                    {
                        for (i, x) in v.iter_mut().enumerate() {
                            if !c.nulls.as_ref().is_some_and(|n| n[i]) {
                                *x = real_of(*x)?;
                            }
                        }
                    }
                    if let Data::I64(v) = &c.data
                        && e.ty == Ty::Int
                        && int_width(&e.db) < int_width(if x.ty == Ty::Int { &x.db } else { &DbType::I64 })
                    {
                        check_width(v, c.nulls.as_ref(), &e.db)?;
                    }
                    c.db = e.db.clone();
                    V::Col(c)
                }
            }
        }
        K::Shift { e: x, months, days, micros } => {
            let c = eval_col(x, b)?;
            let Data::I64(v) = &c.data else { return Err("shift of a non-date".into()) };
            finite(v, e.ty)?;
            let out: Vec<i64> = v.iter().map(|t| shift_value(*t, e.ty, *months, *days, *micros)).collect();
            V::Col(Col { ty: e.ty, db: e.db.clone(), data: Data::I64(out), nulls: c.nulls.clone() })
        }
        K::Extract(f, x) => {
            let c = eval_col(x, b)?;
            let Data::I64(v) = &c.data else { return Err("EXTRACT of a non-date".into()) };
            finite(v, c.ty)?;
            let is_ts = c.ty == Ty::Ts;
            // Seconds have their fraction: both count microseconds.
            let unit = if e.ty == Ty::Dec(6) { DEC_ONE / 1_000_000 } else { DEC_ONE };
            let out: Vec<i128> = v.iter().map(|t| extract(*f, *t, is_ts) * unit).collect();
            V::Col(Col { ty: e.ty, db: DbType::DECIMAL, data: Data::I128(out), nulls: c.nulls.clone() })
        }
        K::Substr(x, from, len) => {
            let c = eval_col(x, b)?;
            let f = eval(from, b)?;
            let l = len.as_ref().map(|l| eval(l, b)).transpose()?;
            let Data::Str(v) = &c.data else { return Err("SUBSTRING of a non-string".into()) };
            let mut out = StrVec::with_capacity(n);
            let mut nulls = c.nulls.clone().unwrap_or_else(|| vec![false; n]);
            for i in 0..n {
                let (Scalar::Int(start), len) = (f.scalar(i), l.as_ref().map(|l| l.scalar(i))) else {
                    nulls[i] = true;
                    out.push(b"");
                    continue;
                };
                let len = match len {
                    None => None,
                    Some(Scalar::Int(x)) if x < 0 && !nulls[i] => {
                        return Err("22011: negative substring length not allowed".into());
                    }
                    Some(Scalar::Int(x)) => Some(x),
                    Some(_) => {
                        nulls[i] = true;
                        out.push(b"");
                        continue;
                    }
                };
                out.push(substr(v.get(i), start, len).as_bytes());
            }
            let any = nulls.iter().any(|x| *x);
            V::Col(Col { ty: Ty::Str, db: DbType::STRING, data: Data::Str(out), nulls: any.then_some(nulls) })
        }
        K::Concat(l, r) => {
            let (lc, rc) = (eval(l, b)?, eval(r, b)?);
            let mut out = StrVec::with_capacity(n);
            let mut nulls = vec![false; n];
            let mut text = Vec::new();
            let mut made = Made::default();
            for (i, null) in nulls.iter_mut().enumerate() {
                text.clear();
                for side in [&lc, &rc] {
                    match side.bytes(i) {
                        Some(s) => text.extend_from_slice(s),
                        None => *null = true,
                    }
                }
                if text.len() > room::TEXT_MOST {
                    return Err(room::TEXT_TOO_LONG.into());
                }
                room::growing(i, n, out.bytes() + text.len())?;
                made.add(text.len())?;
                out.push(if *null { b"" } else { &text });
            }
            let any = nulls.contains(&true);
            V::Col(Col { ty: Ty::Str, db: DbType::STRING, data: Data::Str(out), nulls: any.then_some(nulls) })
        }
        K::Case(arms, otherwise) => {
            // Rows no arm has taken yet, and each arm's own.
            let mut open = vec![true; n];
            let mut parts: Vec<(Vec<bool>, V)> = Vec::with_capacity(arms.len() + 1);
            for (cond, val) in arms {
                let c = eval_where(cond, b, &open)?;
                let mask: Vec<bool> = match &c {
                    V::Const(s, ..) => {
                        let holds = *s == Scalar::Bool(true);
                        open.iter().map(|o| *o && holds).collect()
                    }
                    V::Col(c) => {
                        let Data::Bool(m) = &c.data else { return Err("CASE condition not boolean".into()) };
                        let mut mask: Vec<bool> = open.iter().zip(m).map(|(o, m)| *o & *m).collect();
                        if let Some(nulls) = &c.nulls {
                            mask.iter_mut().zip(nulls).for_each(|(m, n)| *m &= !*n);
                        }
                        mask
                    }
                };
                open.iter_mut().zip(&mask).for_each(|(o, m)| *o &= !*m);
                let v = eval_where(val, b, &mask)?;
                parts.push((mask, v));
            }
            if let Some(o) = otherwise {
                let v = eval_where(o, b, &open)?;
                parts.push((open, v));
            }
            V::Col(blend(&parts, e.ty, &e.db, n))
        }
        K::Func(Func::Coalesce, args) => {
            let mut open = vec![true; n];
            let mut parts: Vec<(Vec<bool>, V)> = Vec::with_capacity(args.len());
            for a in args {
                let v = eval_where(a, b, &open)?;
                let mask: Vec<bool> = match &v {
                    V::Const(s, ..) => {
                        let held = !s.is_null();
                        open.iter().map(|o| *o && held).collect()
                    }
                    V::Col(c) => match &c.nulls {
                        Some(nulls) => open.iter().zip(nulls).map(|(o, n)| *o & !*n).collect(),
                        None => open.clone(),
                    },
                };
                open.iter_mut().zip(&mask).for_each(|(o, m)| *o &= !*m);
                parts.push((mask, v));
                if !open.contains(&true) {
                    break;
                }
            }
            V::Col(blend(&parts, e.ty, &e.db, n))
        }
        K::Func(f @ (Func::ToWall(_) | Func::ToInstant(_) | Func::TruncOnWall(..)), args) => {
            let c = eval_col(&args[0], b)?.into_owned();
            let Data::I64(v) = &c.data else { return Err("the time zone of a non-timestamp".into()) };
            if matches!(f, Func::TruncOnWall(..)) {
                finite(v, Ty::Ts)?;
            }
            let out: Vec<i64> = match *f {
                Func::ToWall(zone) => v.iter().map(|t| zone.to_local(*t)).collect(),
                Func::ToInstant(zone) => v.iter().map(|t| zone.to_utc(*t)).collect(),
                Func::TruncOnWall(unit, zone) => v
                    .iter()
                    .map(|t| {
                        let east = i64::from(zone.east_at(*t)) * 1_000_000;
                        let wall = t.saturating_add(east);
                        wall - wall.rem_euclid(unit) - east
                    })
                    .collect(),
                _ => unreachable!("matched above"),
            };
            V::Col(Col { ty: Ty::Ts, db: e.db.clone(), data: Data::I64(out), nulls: c.nulls })
        }
        K::Func(Func::Trunc(unit), args) => {
            let c = eval_col(&args[0], b)?.into_owned();
            let Data::I64(v) = &c.data else { return Err("DATE_TRUNC of a non-timestamp".into()) };
            finite(v, Ty::Ts)?;
            let out: Vec<i64> = match unit {
                Unit::Micros(u) => binned(v, *u, 0),
                Unit::Bin { width, origin } => binned(v, *width, *origin),
                _ => v.iter().map(|t| truncate(*t, *unit)).collect(),
            };
            V::Col(Col { data: Data::I64(out), ..c })
        }
        K::Func(f @ (Func::Greatest | Func::Least), args) => {
            // NULLs are passed over.
            let want = if *f == Func::Greatest { std::cmp::Ordering::Greater } else { std::cmp::Ordering::Less };
            let pad = blank_padded(&e.db);
            let vals = args.iter().map(|a| eval(a, b)).collect::<Result<Vec<_>, String>>()?;
            let mut bld = ColBuilder::new(e.ty, e.db.clone(), n);
            for i in 0..n {
                let mut best = Scalar::Null;
                crate::core::cancel::turn(crate::core::cancel::A_ROW * vals.len())?;
                for v in &vals {
                    let s = v.scalar(i);
                    if !s.is_null() && (best.is_null() || scalar_order(&s, &best, pad)? == want) {
                        best = s;
                    }
                }
                bld.push(&best);
            }
            V::Col(bld.finish())
        }
        K::Func(Func::Row(rf), args) => {
            let vals = args.iter().map(|a| eval(a, b)).collect::<Result<Vec<_>, String>>()?;
            let mut bld = ColBuilder::new(e.ty, e.db.clone(), n);
            let mut values = Vec::with_capacity(args.len());
            use crate::core::rql::{expr::TextFunc, pg_functions::PgFunc};
            let turned = matches!(rf, TextFunc::Pg(PgFunc::Degrees | PgFunc::Radians));
            let json = matches!(rf, TextFunc::Pg(PgFunc::JsonBuildObjectText | PgFunc::JsonBuildArrayText));
            let mut made = Made::default();
            for i in 0..n {
                values.clear();
                for (v, a) in vals.iter().zip(args) {
                    // A document's writer knows a timestamp by this type,
                    // with which it shows no zone.
                    let db = match a.ty {
                        Ty::Ts if json => &DbType::DATETIME,
                        // (And a `json` by its own; elsewhere it is text.)
                        _ if !json && a.db == DbType::JSONTEXT => &DbType::STRING,
                        _ => &a.db,
                    };
                    values.push(row_value(&v.scalar(i), a.ty, db)?);
                }
                crate::core::cancel::turn(crate::core::cancel::A_ROW)?;
                let out = crate::core::rql::expr::call_on_values(*rf, &values)
                    .map_err(|e| if e.starts_with("value out of range") { format!("22003: {e}") } else { e })?;
                let out = engine_value(out, e.ty)?;
                if turned && let (Scalar::F64(x), Scalar::F64(v)) = (vals[0].scalar(i), &out) {
                    in_range(*v, x.is_finite(), x != 0.0)?;
                }
                room::growing(i, n, bld.text() + out.bytes())?;
                made.add(out.bytes())?;
                bld.push(&out);
            }
            V::Col(bld.finish())
        }
        K::Func(f, args) => {
            let vals = args.iter().map(|a| eval(a, b)).collect::<Result<Vec<_>, String>>()?;
            let mut bld = ColBuilder::new(e.ty, e.db.clone(), n);
            let mut made = Made::default();
            for i in 0..n {
                let out = func1(*f, &vals, i)?;
                room::growing(i, n, bld.text() + out.bytes())?;
                made.add(out.bytes())?;
                bld.push(&out);
            }
            let c = bld.finish();
            if let (Func::Abs, Data::I64(v)) = (f, &c.data) {
                check_width(v, c.nulls.as_ref(), &e.db)?;
            }
            V::Col(c)
        }
    })
}

/// [`eval`] for the rows of `mask`: the others' values mean nothing, and
/// what cannot be computed of them (a division by zero that the CASE around
/// it keeps away) is no error.
fn eval_where(e: &BE, b: &Batch, mask: &[bool]) -> Result<V, String> {
    match eval(e, b) {
        Err(e) if room::too_wide() => return Err(e),
        Err(_) => {}
        made => return made,
    }
    let rows: Vec<u32> = (0u32..).zip(mask).filter(|(_, m)| **m).map(|(i, _)| i).collect();
    let mut read = Vec::new();
    e.columns(&mut read);
    let some = Batch::new(read.iter().map(|c| b.cols[*c].gather(&rows)).collect(), rows.len());
    let e = e.remap(&|c| read.iter().position(|r| *r == c).unwrap_or(0));
    let v = eval(&e, &some)?.into_col(rows.len());
    let mut at = vec![u32::MAX; b.rows];
    (0u32..).zip(&rows).for_each(|(k, i)| at[*i as usize] = k);
    Ok(V::Col(v.gather_opt(&at)))
}

/// The column that has each part's values in the rows of its mask (no two
/// of which overlap), and NULL in those of none.
fn blend(parts: &[(Vec<bool>, V)], ty: Ty, db: &DbType, n: usize) -> Col {
    /// Where a part's numbers come from.
    enum From<'x, T> {
        Each(&'x [T]),
        Same(T),
    }
    #[inline(always)]
    fn fill<T: Copy>(out: &mut [T], mask: &[bool], from: &From<T>, of: impl Fn(T) -> T) {
        match from {
            From::Each(v) => out.iter_mut().zip(mask).zip(*v).for_each(|((o, m), v)| *o = if *m { of(*v) } else { *o }),
            From::Same(v) => {
                let v = of(*v);
                out.iter_mut().zip(mask).for_each(|(o, m)| *o = if *m { v } else { *o })
            }
        }
    }
    let mut nulls = vec![true; n];
    for (mask, v) in parts {
        match v {
            V::Const(Scalar::Null, ..) => {}
            V::Const(..) | V::Col(Col { nulls: None, .. }) => nulls.iter_mut().zip(mask).for_each(|(o, m)| *o &= !*m),
            V::Col(Col { nulls: Some(z), .. }) => nulls.iter_mut().zip(mask).zip(z).for_each(|((o, m), z)| *o &= !*m | *z),
        }
    }
    let nulls = nulls.contains(&true).then_some(nulls);
    let held = || parts.iter().filter(|(_, v)| !matches!(v, V::Const(Scalar::Null, ..)));
    let col = |data| Col { ty, db: db.clone(), data, nulls: nulls.clone() };
    match ty {
        Ty::Int | Ty::Date | Ty::Ts => {
            let mut out = vec![0i64; n];
            let mut all = true;
            for (mask, v) in held() {
                match v {
                    V::Const(Scalar::Int(k), ..) => fill(&mut out, mask, &From::Same(*k), |x| x),
                    V::Col(Col { data: Data::I64(v), .. }) => fill(&mut out, mask, &From::Each(v), |x| x),
                    _ => all = false,
                }
            }
            if all {
                return col(Data::I64(out));
            }
        }
        Ty::Dec(_) => {
            // In 64 bits at the widest of the parts' places, where all fit.
            let narrow: Option<Vec<(&Vec<bool>, From<i64>, u32)>> = held()
                .map(|(mask, v)| match v {
                    V::Const(Scalar::Dec(k), ..) => {
                        let k = PgNum::trimmed(*k, DEC_SCALE);
                        Some((mask, From::Same(i64::try_from(k.m).ok()?), k.s))
                    }
                    V::Col(Col { data: Data::D64(v, s), .. }) => Some((mask, From::Each(&v[..]), *s)),
                    _ => None,
                })
                .collect();
            if let Some(parts) = narrow {
                let s = parts.iter().map(|p| p.2).max().unwrap_or(0);
                let fits = |from: &From<i64>, m: i64| {
                    let most = match from {
                        From::Each(v) => vec64::max_abs(kernels(), v),
                        From::Same(k) => k.unsigned_abs(),
                    };
                    m == 1 || most <= i64::MAX as u64 / m as u64
                };
                if parts.iter().all(|(_, from, at)| fits(from, 10i64.pow(s - at))) {
                    let mut out = vec![0i64; n];
                    for (mask, from, at) in &parts {
                        let m = 10i64.pow(s - at);
                        fill(&mut out, mask, from, |x| x.wrapping_mul(m));
                    }
                    return col(Data::D64(out, s));
                }
            }
            let mut out = vec![0i128; n];
            let mut all = true;
            for (mask, v) in held() {
                match v {
                    V::Const(Scalar::Dec(k), ..) => fill(&mut out, mask, &From::Same(*k), |x| x),
                    V::Col(c) => match &c.wide().data {
                        Data::I128(v) => fill(&mut out, mask, &From::Each(v), |x| x),
                        _ => all = false,
                    },
                    _ => all = false,
                }
            }
            if all {
                return col(Data::I128(out));
            }
        }
        Ty::F64 => {
            let mut out = vec![0f64; n];
            let mut all = true;
            for (mask, v) in held() {
                match v {
                    V::Const(Scalar::F64(k), ..) => fill(&mut out, mask, &From::Same(*k), |x| x),
                    V::Col(Col { data: Data::F64(v), .. }) => fill(&mut out, mask, &From::Each(v), |x| x),
                    _ => all = false,
                }
            }
            if all {
                return col(Data::F64(out));
            }
        }
        _ => {}
    }
    let mut which = vec![usize::MAX; n];
    for (k, (mask, _)) in parts.iter().enumerate() {
        which.iter_mut().zip(mask).for_each(|(w, m)| *w = if *m { k } else { *w });
    }
    let mut bld = ColBuilder::new(ty, db.clone(), n);
    for (i, w) in which.into_iter().enumerate() {
        match parts.get(w) {
            Some((_, V::Col(c))) => bld.push_from(c, i),
            Some((_, V::Const(s, ..))) => bld.push(s),
            None => bld.push(&Scalar::Null),
        }
    }
    bld.finish()
}

/// An integer past 64 bits.
const BIGINT: &str = "22003: bigint out of range";

/// Two doubles as PostgreSQL orders them: the two zeros are equal, and NaN
/// is equal to itself and greater than any other.
#[inline]
pub(super) fn float_order(x: f64, y: f64) -> std::cmp::Ordering {
    x.partial_cmp(&y).unwrap_or_else(|| x.is_nan().cmp(&y.is_nan()))
}

/// Refuses a double's result `v` past the range: infinite of `finite`
/// operands, or zero where `nonzero` ones do not make a zero.
fn in_range(v: f64, finite: bool, nonzero: bool) -> Result<(), String> {
    if v.is_infinite() && finite {
        return Err("22003: value out of range: overflow".into());
    }
    if v == 0.0 && nonzero {
        return Err("22003: value out of range: underflow".into());
    }
    Ok(())
}

/// Two values of one type, neither NULL.
fn scalar_order(a: &Scalar, b: &Scalar, pad: bool) -> Result<std::cmp::Ordering, String> {
    Ok(match (a, b) {
        (Scalar::Str(a), Scalar::Str(b)) if pad => trim_pad(a).cmp(trim_pad(b)),
        (Scalar::Str(a), Scalar::Str(b)) => a.cmp(b),
        (Scalar::Int(a), Scalar::Int(b)) => a.cmp(b),
        (Scalar::Dec(a), Scalar::Dec(b)) => a.cmp(b),
        (Scalar::Bool(a), Scalar::Bool(b)) => a.cmp(b),
        (Scalar::Num(a), Scalar::Num(b)) => a.cmp_value(*b),
        // NaN is the greatest, as everywhere.
        (Scalar::F64(a), Scalar::F64(b)) => a.partial_cmp(b).unwrap_or_else(|| a.is_nan().cmp(&b.is_nan())),
        _ => return Err("GREATEST or LEAST of these types".into()),
    })
}

/// A timestamp cut to the start of its week, month, quarter or year.
/// Each of `v` brought down to a multiple of `width` from `origin`. Times
/// come in order more often than not: one in the bucket of the one before it
/// takes no division.
fn binned(v: &[i64], width: i64, origin: i64) -> Vec<i64> {
    let (mut from, mut to) = (0, 0);
    let bin = |t: &i64| {
        if *t < from || *t >= to {
            from = *t - t.wrapping_sub(origin).rem_euclid(width);
            to = from.saturating_add(width);
        }
        from
    };
    v.iter().map(bin).collect()
}

/// `time_bucket(width, at [, origin])`, as the row executor has it: from
/// 2000-01-03 (a Monday), months from 2000-01.
fn time_bucket(args: &[Expr], env: &mut dyn Env) -> Result<BE, String> {
    let (width, at, origin) = match args {
        [w, at] => (w, at, None),
        [w, at, o] => (w, at, Some(o)),
        _ => return Err("TIME_BUCKET arguments".into()),
    };
    let (months, days, micros) = match width {
        Expr::Literal(Literal::Interval { months, days, micros }) => (*months, *days, *micros),
        Expr::Literal(Literal::Str(s)) => crate::core::columnar::sql::parser::interval_text(s)?,
        _ => return Err("TIME_BUCKET of a computed width".into()),
    };
    let origin = match origin.map(|o| bind(o, env).and_then(|o| cast(o, Ty::Ts))).transpose()? {
        None => None,
        Some(BE { k: K::Lit(Scalar::Int(o)), .. }) => Some(o),
        Some(_) => return Err("TIME_BUCKET from a computed origin".into()),
    };
    let of_days = days.checked_mul(DAY_US).and_then(|d| d.checked_add(micros)).ok_or("TIME_BUCKET that wide")?;
    let unit = if months > 0 && of_days == 0 {
        use crate::core::value_codec::civil_from_days;
        let (y, m, _) = civil_from_days(origin.unwrap_or(946_684_800_000_000).div_euclid(DAY_US));
        Unit::MonthBin { months, origin: y * 12 + m as i64 - 1 }
    } else if months == 0 && of_days > 0 {
        Unit::Bin { width: of_days, origin: origin.unwrap_or(946_857_600_000_000) }
    } else {
        return Err("TIME_BUCKET of this width".into());
    };
    let x = bind(at, env)?;
    let date = x.ty == Ty::Date;
    if !date && x.ty != Ty::Ts {
        return Err("TIME_BUCKET of this type".into());
    }
    let x = cast(x, Ty::Ts)?;
    let db = x.db.clone();
    let b = BE { k: K::Func(Func::Trunc(unit), vec![x]), ty: Ty::Ts, db };
    if date { cast(b, Ty::Date) } else { Ok(b) }
}

/// `date_bin(stride, at, origin)`: the start of the stride, counted from
/// `origin`, that `at` falls in. A stride of months has no fixed length and
/// is refused, as PostgreSQL refuses it; a date is read as its midnight.
fn date_bin(args: &[Expr], env: &mut dyn Env) -> Result<BE, String> {
    let [width, at, origin] = args else { return Err("DATE_BIN arguments".into()) };
    let (months, days, micros) = match width {
        Expr::Literal(Literal::Interval { months, days, micros }) => (*months, *days, *micros),
        Expr::Literal(Literal::Str(s)) => crate::core::columnar::sql::parser::interval_text(s)?,
        _ => return Err("DATE_BIN of a computed stride".into()),
    };
    let width = days.checked_mul(DAY_US).and_then(|d| d.checked_add(micros)).ok_or("DATE_BIN that wide")?;
    if months != 0 || width <= 0 {
        return Err("DATE_BIN of this stride".into());
    }
    let origin = bind(origin, env)?;
    let x = bind(at, env)?;
    if !matches!(x.ty, Ty::Ts | Ty::Date) {
        return Err("DATE_BIN of this type".into());
    }
    // Both of one kind: a text origin is read as what it is counted beside.
    let (x, origin) = in_one_zone(x, origin)?;
    let origin = match cast(origin, Ty::Ts)? {
        BE { k: K::Lit(Scalar::Int(o)), .. } => o,
        _ => return Err("DATE_BIN from a computed origin".into()),
    };
    let x = cast(x, Ty::Ts)?;
    let db = x.db.clone();
    Ok(BE { k: K::Func(Func::Trunc(Unit::Bin { width, origin }), vec![x]), ty: Ty::Ts, db })
}

/// Why a statement that computes with an infinite date or timestamp is the
/// row executor's: it has PostgreSQL's answers for one, and the arithmetic
/// here would take the end of the range for a time.
pub const INFINITE_TIME: &str = "an infinite date or timestamp";

/// Refuses `v`, of type `ty`, when it holds an infinity.
fn finite(v: &[i64], ty: Ty) -> Result<(), String> {
    let (least, most) = match ty {
        Ty::Date => (i64::from(i32::MIN), i64::from(i32::MAX)),
        Ty::Ts => (i64::MIN, i64::MAX),
        _ => return Ok(()),
    };
    // (Every value looked at, so that the loop is one of vector compares.)
    let found = v.iter().fold(false, |found, t| found | (*t == least) | (*t == most));
    if found { Err(INFINITE_TIME.into()) } else { Ok(()) }
}

/// The midnight that begins a day, both as the engine counts them; an
/// infinity stays one.
fn day_start(day: i64) -> i64 {
    match i32::try_from(day) {
        Ok(day) => crate::core::date_input::day_start_us(day),
        Err(_) => (day + PG_EPOCH_DAYS).saturating_mul(DAY_US),
    }
}

/// The day a timestamp is on; an infinity stays one.
fn day_on(t: i64) -> i64 {
    match t {
        i64::MAX => i64::from(i32::MAX),
        i64::MIN => i64::from(i32::MIN),
        _ => t.div_euclid(DAY_US) - PG_EPOCH_DAYS,
    }
}

fn truncate(t: i64, unit: Unit) -> i64 {
    use crate::core::value_codec::{civil_from_days, days_from_civil};
    let day = t.div_euclid(DAY_US);
    let day = match unit {
        Unit::Micros(u) => return t - t.rem_euclid(u),
        Unit::Bin { width, origin } => return t - t.wrapping_sub(origin).rem_euclid(width),
        Unit::MonthBin { months, origin } => {
            let (y, m, _) = civil_from_days(day);
            let at = y * 12 + m as i64 - 1;
            let at = at - (at - origin).rem_euclid(months);
            days_from_civil(at.div_euclid(12), at.rem_euclid(12) as u32 + 1, 1)
        }
        // Monday: 1970-01-01 was a Thursday.
        Unit::Week => day - (day + 3).rem_euclid(7),
        Unit::Months(k) => {
            let (y, m, _) = civil_from_days(day);
            let m = m as i64 - 1;
            days_from_civil(y, (m - m % k + 1) as _, 1)
        }
        Unit::Years(k) => {
            let (y, ..) = civil_from_days(day);
            days_from_civil(y - y.rem_euclid(k), 1, 1)
        }
    };
    day * DAY_US
}

/// A string function's value at row `i`, its arguments not NULL.
fn text1(f: Func, vals: &[V], i: usize) -> Result<Scalar, String> {
    let text = |k: usize| String::from_utf8_lossy(vals[k].bytes(i).unwrap_or_default());
    let int = |k: usize| match vals[k].scalar(i) {
        Scalar::Int(n) => n,
        _ => 0,
    };
    let s = text(0);
    // Where character `n` starts, counted from the end when negative.
    let at = |n: i64| {
        let chars = s.chars().count() as i64;
        let n = if n < 0 { (chars + n).max(0) } else { n.min(chars) };
        s.char_indices().nth(n as usize).map_or(s.len(), |(b, _)| b)
    };
    Ok(Scalar::Str(match f {
        Func::Ltrim => s.trim_start_matches(' ').as_bytes().to_vec(),
        Func::Rtrim => s.trim_end_matches(' ').as_bytes().to_vec(),
        Func::Left => s[..at(int(1))].as_bytes().to_vec(),
        Func::Right => {
            let n = int(1);
            let chars = s.chars().count() as i64;
            let from = if n < 0 { n.saturating_neg().min(chars) } else { (chars - n).max(0) };
            s[at(from)..].as_bytes().to_vec()
        }
        Func::Replace => {
            let from = text(1);
            if from.is_empty() { s.as_bytes().to_vec() } else { s.replace(&*from, &text(2)).into_bytes() }
        }
        Func::Strpos => return Ok(Scalar::Int(s.find(&*text(1)).map_or(0, |b| s[..b].chars().count() as i64 + 1))),
        Func::StartsWith => return Ok(Scalar::Bool(s.starts_with(&*text(1)))),
        Func::SplitPart => {
            let (by, n) = (text(1), int(2));
            if n == 0 {
                return Err("22023: field position must not be zero".into());
            }
            let parts: Vec<&str> = if by.is_empty() { vec![&s] } else { s.split(&*by).collect() };
            let k = if n > 0 { n - 1 } else { parts.len() as i64 + n };
            usize::try_from(k).ok().and_then(|k| parts.get(k)).copied().unwrap_or("").as_bytes().to_vec()
        }
        _ => return Err(format!("{f:?} of this type")),
    }))
}

fn func1(f: Func, vals: &[V], i: usize) -> Result<Scalar, String> {
    if let Func::Row(rf) = f {
        return Err(format!("{rf:?} without its types"));
    }
    let s = vals[0].scalar(i);
    if let Scalar::Str(b) = &s {
        crate::core::cancel::turn(crate::core::cancel::A_ROW + 4 * b.len())?;
    }
    if vals.iter().any(|v| matches!(v, V::Const(Scalar::Null, ..)) || v.scalar(i).is_null()) {
        return Ok(Scalar::Null);
    }
    Ok(match (f, s) {
        (_, Scalar::Null) => Scalar::Null,
        (Func::Upper, Scalar::Str(b)) => Scalar::Str(String::from_utf8_lossy(&b).to_uppercase().into_bytes()),
        (Func::Lower, Scalar::Str(b)) => Scalar::Str(String::from_utf8_lossy(&b).to_lowercase().into_bytes()),
        (Func::Trim, Scalar::Str(b)) => Scalar::Str(String::from_utf8_lossy(&b).trim_matches(' ').as_bytes().to_vec()),
        (Func::Length, Scalar::Str(b)) => Scalar::Int(String::from_utf8_lossy(&b).chars().count() as i64),
        (Func::Abs, Scalar::Int(x)) => Scalar::Int(x.checked_abs().ok_or(BIGINT)?),
        (Func::Abs, Scalar::Dec(x)) => Scalar::Dec(x.abs()),
        (Func::Abs, Scalar::Num(x)) => Scalar::Num(x.abs().ok_or("22003: value overflows numeric format")?),
        (Func::Abs, Scalar::F64(x)) => Scalar::F64(x.abs()),
        (Func::Floor, Scalar::F64(x)) => Scalar::F64(x.floor()),
        (Func::Ceil, Scalar::F64(x)) => Scalar::F64(x.ceil()),
        (Func::Floor, Scalar::Dec(x)) => Scalar::Dec(x - x.rem_euclid(DEC_ONE)),
        (Func::Floor | Func::Ceil, Scalar::Num(x)) => {
            let overflow = "22003: value overflows numeric format";
            let whole = x.trunc_places(0).ok_or(overflow)?;
            let step = match (f, whole.cmp_value(x)) {
                (Func::Floor, std::cmp::Ordering::Greater) => Some(-1),
                (Func::Ceil, std::cmp::Ordering::Less) => Some(1),
                _ => None,
            };
            Scalar::Num(match step {
                Some(s) => whole.add(PgNum::int(s)).ok_or(overflow)?,
                None => whole,
            })
        }
        (Func::ToTimestamp, Scalar::F64(x)) => {
            let micros = (x * 1_000_000.0).round();
            if !micros.is_finite() || micros.abs() > 9.2e18 {
                return Err("22008: timestamp out of range".into());
            }
            Scalar::Int(micros as i64)
        }
        (Func::InetWithin { strict, reversed }, Scalar::Str(a)) => {
            let Scalar::Str(b) = vals[1].scalar(i) else { return Ok(Scalar::Null) };
            let (inner, outer) = if reversed { (&b[..], &a[..]) } else { (&a[..], &b[..]) };
            Scalar::Bool(inet_within(inner, outer, strict))
        }
        (Func::Ceil, Scalar::Dec(x)) => Scalar::Dec(x + (-x).rem_euclid(DEC_ONE)),
        (Func::LikeBy, Scalar::Str(s)) => {
            let Scalar::Str(p) = vals[1].scalar(i) else { return Ok(Scalar::Null) };
            crate::core::cancel::turn(4 * p.len())?;
            if p.iter().rev().take_while(|b| **b == b'\\').count() % 2 == 1 {
                return Err("LIKE pattern must not end with escape character".into());
            }
            Scalar::Bool(Like::compile(&p).matches(&s))
        }
        (Func::Bit(op, width), Scalar::Int(a)) => {
            let b = match vals.get(1).map(|v| v.scalar(i)) {
                Some(Scalar::Int(b)) => b,
                _ => 0,
            };
            // (Moved out of its width a bit is gone, and the count goes round.)
            Scalar::Int(match (op, width) {
                (Bits::And, _) => a & b,
                (Bits::Or, _) => a | b,
                (Bits::Xor, _) => a ^ b,
                (Bits::Not, _) => !a,
                (Bits::Left, 2) => i64::from((a as i32).wrapping_shl(b as u32) as i16),
                (Bits::Left, 4) => i64::from((a as i32).wrapping_shl(b as u32)),
                (Bits::Left, _) => a.wrapping_shl(b as u32),
                (Bits::Right, 2 | 4) => i64::from((a as i32).wrapping_shr(b as u32)),
                (Bits::Right, _) => a.wrapping_shr(b as u32),
            })
        }
        (Func::Cut, x) => {
            let places = match vals.get(1).map(|v| v.scalar(i)) {
                Some(Scalar::Int(p)) => p,
                _ => 0,
            };
            match x {
                Scalar::F64(v) => Scalar::F64(v.trunc()),
                Scalar::Num(v) => {
                    let places = places.clamp(-100, 100) as i32;
                    Scalar::Num(v.trunc_places(places).ok_or("22003: value overflows numeric format")?)
                }
                Scalar::Dec(v) if places >= DEC_SCALE as i64 => Scalar::Dec(v),
                Scalar::Dec(v) => {
                    let unit = 10i128.pow((DEC_SCALE as i64 - places.max(-20)) as u32);
                    Scalar::Dec(v / unit * unit)
                }
                _ => Scalar::Null,
            }
        }
        (Func::Round, x) => {
            let places = match vals.get(1).map(|v| v.scalar(i)) {
                Some(Scalar::Int(p)) => p,
                _ => 0,
            };
            match x {
                Scalar::F64(v) => Scalar::F64(v.round_ties_even()),
                Scalar::Num(v) => {
                    let places = places.clamp(-100, 100) as i32;
                    Scalar::Num(v.round_places(places).ok_or("22003: value overflows numeric format")?)
                }
                Scalar::Dec(v) => {
                    if places >= DEC_SCALE as i64 {
                        Scalar::Dec(v)
                    } else {
                        let unit = 10i128.pow((DEC_SCALE as i64 - places.max(-20)) as u32);
                        Scalar::Dec(div_round(v, unit) * unit)
                    }
                }
                _ => Scalar::Null,
            }
        }
        (_, Scalar::Str(_)) => text1(f, vals, i)?,
        _ => return Err(format!("{f:?} of this type")),
    })
}

fn substr(s: &[u8], start: i64, len: Option<i64>) -> String {
    let s = String::from_utf8_lossy(s);
    // PostgreSQL: characters from `start` (1-based, may be < 1) for `len`.
    let end = len.map(|l| start.saturating_add(l));
    let from = start.max(1);
    let chars = s.chars().enumerate().filter(|(i, _)| {
        let pos = *i as i64 + 1;
        pos >= from && end.is_none_or(|e| pos < e)
    });
    chars.map(|(_, c)| c).collect()
}

pub fn trim_pad(s: &[u8]) -> &[u8] {
    let mut e = s.len();
    while e > 0 && s[e - 1] == b' ' {
        e -= 1;
    }
    &s[..e]
}

#[inline]
fn str_eq(a: &[u8], b: &[u8], pad: bool) -> bool {
    if pad { trim_pad(a) == trim_pad(b) } else { a == b }
}

/// [`scalar_cmp`] for a choice of one of two values: -0 comes before 0, so
/// that the one taken does not depend on which was met first.
pub(super) fn ends_cmp(a: &Scalar, b: &Scalar, pad: bool) -> Option<std::cmp::Ordering> {
    match (a, b) {
        (Scalar::F64(x), Scalar::F64(y)) if *x == 0.0 && *y == 0.0 => Some(x.total_cmp(y)),
        _ => scalar_cmp(a, b, pad),
    }
}

pub fn scalar_cmp(a: &Scalar, b: &Scalar, pad: bool) -> Option<std::cmp::Ordering> {
    Some(match (a, b) {
        (Scalar::Null, _) | (_, Scalar::Null) => return None,
        (Scalar::Int(x), Scalar::Int(y)) => x.cmp(y),
        (Scalar::Dec(x), Scalar::Dec(y)) => x.cmp(y),
        (Scalar::Num(x), Scalar::Num(y)) => x.cmp_value(*y),
        (Scalar::Int(x), Scalar::Dec(y)) => (*x as i128 * DEC_ONE).cmp(y),
        (Scalar::Dec(x), Scalar::Int(y)) => x.cmp(&(*y as i128 * DEC_ONE)),
        (Scalar::F64(x), Scalar::F64(y)) => float_order(*x, *y),
        (Scalar::Str(x), Scalar::Str(y)) => {
            if pad {
                trim_pad(x).cmp(trim_pad(y))
            } else {
                x.cmp(y)
            }
        }
        (Scalar::Bool(x), Scalar::Bool(y)) => x.cmp(y),
        _ => return None,
    })
}

fn eval_cmp(c: Cmp, l: &BE, r: &BE, b: &Batch) -> Result<Col, String> {
    let n = b.rows;
    let lv = eval(l, b)?;
    let rv = eval(r, b)?;
    // A `character(n)` compares blank-padded with another, and with a
    // constant (which takes its type); beside a text column it is text,
    // its padding gone and the other's spaces counted.
    let pad = match (padded(&l.db), padded(&r.db)) {
        (true, true) => true,
        (true, false) => r.is_const(),
        (false, true) => l.is_const(),
        (false, false) => false,
    };
    let mut out = vec![false; n];
    let mut nulls: Option<Vec<bool>> = None;
    let mark_null = |i: usize, nulls: &mut Option<Vec<bool>>| {
        nulls.get_or_insert_with(|| vec![false; n])[i] = true;
    };
    match (&lv, &rv) {
        (V::Col(a), V::Const(s, _, _)) => {
            if s.is_null() {
                return Ok(Col { ty: Ty::Bool, db: DbType::BOOL, data: Data::Bool(out), nulls: Some(vec![true; n]) });
            }
            match (&a.data, s) {
                (Data::I64(v), Scalar::Int(k)) => {
                    let k = *k;
                    match c {
                        Cmp::Eq => v.iter().zip(out.iter_mut()).for_each(|(x, o)| *o = *x == k),
                        Cmp::Ne => v.iter().zip(out.iter_mut()).for_each(|(x, o)| *o = *x != k),
                        Cmp::Lt => v.iter().zip(out.iter_mut()).for_each(|(x, o)| *o = *x < k),
                        Cmp::Le => v.iter().zip(out.iter_mut()).for_each(|(x, o)| *o = *x <= k),
                        Cmp::Gt => v.iter().zip(out.iter_mut()).for_each(|(x, o)| *o = *x > k),
                        Cmp::Ge => v.iter().zip(out.iter_mut()).for_each(|(x, o)| *o = *x >= k),
                    }
                }
                (Data::I128(v), Scalar::Dec(k)) => {
                    let k = *k;
                    v.iter().zip(out.iter_mut()).for_each(|(x, o)| *o = c.holds(x.cmp(&k)));
                }
                (Data::D64(v, s), Scalar::Dec(k)) => {
                    let (k, m) = (*k, dec_mul(*s));
                    match i64::try_from(k / m) {
                        Ok(q) if k % m == 0 => v.iter().zip(out.iter_mut()).for_each(|(x, o)| *o = c.holds(x.cmp(&q))),
                        _ => v.iter().zip(out.iter_mut()).for_each(|(x, o)| *o = c.holds((*x as i128 * m).cmp(&k))),
                    }
                }
                (Data::Num(v), Scalar::Num(k)) => {
                    v.iter().zip(out.iter_mut()).for_each(|(x, o)| *o = c.holds(x.cmp_value(*k)));
                }
                (Data::F64(v), Scalar::F64(k)) => {
                    v.iter().zip(out.iter_mut()).for_each(|(x, o)| *o = c.holds(float_order(*x, *k)));
                }
                (Data::Str(v), Scalar::Str(k)) => {
                    out = v.map_bool(|s| match c {
                        Cmp::Eq => str_eq(s, k, pad),
                        Cmp::Ne => !str_eq(s, k, pad),
                        _ => c.holds(if pad { trim_pad(s).cmp(trim_pad(k)) } else { s.cmp(&k[..]) }),
                    });
                }
                _ => {
                    for i in 0..n {
                        match scalar_cmp(&a.scalar(i), s, pad) {
                            Some(o) => out[i] = c.holds(o),
                            None => mark_null(i, &mut nulls),
                        }
                    }
                }
            }
            if let Some(an) = &a.nulls {
                let ns = nulls.get_or_insert_with(|| vec![false; n]);
                for i in 0..n {
                    if an[i] {
                        ns[i] = true;
                        out[i] = false;
                    }
                }
            }
        }
        _ => {
            let a = lv.into_col(n);
            let bb = rv.into_col(n);
            let same = matches!((&a.data, &bb.data), (Data::D64(_, x), Data::D64(_, y)) if x == y);
            let (a, bb) = if same { (Cow::Borrowed(&a), Cow::Borrowed(&bb)) } else { (a.wide(), bb.wide()) };
            match (&a.data, &bb.data) {
                (Data::D64(x, _), Data::D64(y, _)) => {
                    for i in 0..n {
                        out[i] = c.holds(x[i].cmp(&y[i]));
                    }
                }
                (Data::I64(x), Data::I64(y)) => {
                    for i in 0..n {
                        out[i] = c.holds(x[i].cmp(&y[i]));
                    }
                }
                (Data::I128(x), Data::I128(y)) => {
                    for i in 0..n {
                        out[i] = c.holds(x[i].cmp(&y[i]));
                    }
                }
                (Data::F64(x), Data::F64(y)) => {
                    for i in 0..n {
                        out[i] = c.holds(float_order(x[i], y[i]));
                    }
                }
                _ => {
                    for i in 0..n {
                        match scalar_cmp(&a.scalar(i), &bb.scalar(i), pad) {
                            Some(o) => out[i] = c.holds(o),
                            None => mark_null(i, &mut nulls),
                        }
                    }
                }
            }
            for i in 0..n {
                if a.is_null(i) || bb.is_null(i) {
                    out[i] = false;
                    nulls.get_or_insert_with(|| vec![false; n])[i] = true;
                }
            }
        }
    }
    Ok(Col { ty: Ty::Bool, db: DbType::BOOL, data: Data::Bool(out), nulls })
}

/// [`K::CellCmp`]: NULL where a side is.
fn eval_cells(c: Cmp, db: &DbType, l: &BE, r: &BE, b: &Batch) -> Result<Col, String> {
    use crate::core::{pg_types, value_codec};
    fn cell<'x>(o: &'x Opnd<'_>, i: usize) -> Option<&'x [u8]> {
        match o {
            Opnd::Col(c) => match &c.data {
                Data::Str(v) if !c.is_null(i) => Some(v.get(i)),
                _ => None,
            },
            Opnd::Const(Scalar::Str(s), ..) => Some(s.as_slice()),
            Opnd::Const(..) => None,
        }
    }
    let n = b.rows;
    let (mut lv, mut rv) = (operand(l, b)?, operand(r, b)?);
    // An array's cells say of which type its elements are: a constant's are
    // read as that, and refused as PostgreSQL refuses them.
    let as_beside = |of: &mut Opnd<'_>, by: &Opnd<'_>| -> Result<(), String> {
        let Opnd::Const(Scalar::Str(raw), ..) = of else { return Ok(()) };
        let elements = (0..n).filter_map(|i| cell(by, i)).find_map(value_codec::array_element_type);
        if let Some(elements) = elements
            && let Some(held) = value_codec::hold_array_elements(raw, &elements).map_err(|e| format!("22P02: {e}"))?
        {
            *raw = held;
        }
        Ok(())
    };
    if matches!(db, DbType::ARRAY | DbType::ARRAYOF(_)) {
        as_beside(&mut rv, &lv)?;
        as_beside(&mut lv, &rv)?;
    }
    let range = pg_types::range_element(db).is_some();
    let mut out = vec![false; n];
    let mut nulls = vec![false; n];
    for i in 0..n {
        let (Some(x), Some(y)) = (cell(&lv, i), cell(&rv, i)) else {
            nulls[i] = true;
            continue;
        };
        crate::core::cancel::turn(crate::core::cancel::A_ROW + x.len() + y.len())?;
        // (A stored range that cannot be read is no value to compare.)
        if range && [x, y].iter().any(|x| pg_types::range_sort_key(db, x).is_none()) {
            return Err(format!("a stored {db} cannot be read"));
        }
        out[i] = c.holds(crate::core::processor::concurrent_processor::compare_bytes_as_type(db.clone(), x, y));
    }
    let any = nulls.contains(&true);
    Ok(Col { ty: Ty::Bool, db: DbType::BOOL, data: Data::Bool(out), nulls: any.then_some(nulls) })
}

/// An operand of [`eval_arith`]: a constant, or a column (the batch's own
/// one borrowed).
enum Opnd<'a> {
    Col(std::borrow::Cow<'a, Col>),
    Const(Scalar, Ty, DbType),
}

fn operand<'a>(e: &BE, b: &'a Batch) -> Result<Opnd<'a>, String> {
    Ok(match &e.k {
        K::Col(i) => Opnd::Col(std::borrow::Cow::Borrowed(&b.cols[*i])),
        _ => match eval(e, b)? {
            V::Col(c) => Opnd::Col(std::borrow::Cow::Owned(c)),
            V::Const(s, t, d) => Opnd::Const(s, t, d),
        },
    })
}

/// `+`, `-` and `*` of decimals held in 64 bits at their own scales, where
/// the exact result is too: aligned by multiplying, never divided. `None`
/// when an operand is wide or the result might not fit, for the `i128` path
/// to compute the same value.
fn narrow_arith(op: Arith, l: &Opnd, r: &Opnd, n: usize) -> Option<Data> {
    enum N<'x> {
        Col(&'x [i64], u32),
        K(i64, u32),
    }
    fn narrow<'x>(o: &'x Opnd) -> Option<N<'x>> {
        match o {
            Opnd::Col(c) => match &c.data {
                Data::D64(v, s) => Some(N::Col(v, *s)),
                _ => None,
            },
            Opnd::Const(Scalar::Dec(k), ..) => {
                let (mut k, mut s) = (*k, DEC_SCALE);
                while s > 0 && k % 10 == 0 {
                    k /= 10;
                    s -= 1;
                }
                Some(N::K(i64::try_from(k).ok()?, s))
            }
            _ => None,
        }
    }
    let (l, r) = (narrow(l)?, narrow(r)?);
    let of = |n: &N| match n {
        N::Col(v, s) => (vec64::max_abs(kernels(), v) as u128, *s),
        N::K(k, s) => (k.unsigned_abs() as u128, *s),
    };
    let ((bx, sx), (by, sy)) = (of(&l), of(&r));
    const MAX: u128 = i64::MAX as u128;
    if op == Arith::Mul {
        let s = sx + sy;
        if s > DEC_SCALE || bx.checked_mul(by)? > MAX {
            return None;
        }
        let mut out = vec![0i64; n];
        match (l, r) {
            (N::Col(x, _), N::Col(y, _)) => vec64::mul(kernels(), x, y, &mut out),
            (N::Col(x, _), N::K(k, _)) | (N::K(k, _), N::Col(x, _)) => vec64::scale_add(kernels(), x, k, 0, &mut out),
            _ => return None,
        }
        return Some(Data::D64(out, s));
    }
    let s = sx.max(sy);
    let (mx, my) = (10i64.pow(s - sx), 10i64.pow(s - sy));
    if bx * mx as u128 + by * my as u128 > MAX {
        return None;
    }
    // `l - r` as `l + r * -1`.
    let my = match op {
        Arith::Add => my,
        Arith::Sub => -my,
        _ => return None,
    };
    let mut out = vec![0i64; n];
    match (l, r) {
        (N::Col(x, _), N::Col(y, _)) => vec64::add_scaled(kernels(), x, mx, y, my, &mut out),
        (N::Col(x, _), N::K(k, _)) => vec64::scale_add(kernels(), x, mx, k * my, &mut out),
        (N::K(k, _), N::Col(y, _)) => vec64::scale_add(kernels(), y, my, k * mx, &mut out),
        _ => return None,
    }
    Some(Data::D64(out, s))
}

fn eval_arith<'a>(op: Arith, l: &BE, r: &BE, ty: Ty, b: &'a Batch) -> Result<V, String> {
    let n = b.rows;
    let lv = operand(l, b)?;
    let rv = operand(r, b)?;
    // One time less another.
    for (side, held) in [(l, &lv), (r, &rv)] {
        if matches!(side.ty, Ty::Date | Ty::Ts) {
            match held {
                Opnd::Const(Scalar::Int(t), ..) => finite(&[*t], side.ty)?,
                Opnd::Col(c) => {
                    if let Data::I64(v) = &c.data {
                        finite(v, side.ty)?;
                    }
                }
                _ => {}
            }
        }
    }
    if let (Opnd::Const(x, _, _), Opnd::Const(y, _, _)) = (&lv, &rv) {
        return Ok(V::Const(arith_scalar(op, x, y, ty)?, ty, ty.db()));
    }
    if matches!(ty, Ty::Dec(_)) && matches!(op, Arith::Add | Arith::Sub | Arith::Mul)
        && let Some(data) = narrow_arith(op, &lv, &rv, n)
    {
        let of = |o: &Opnd| if let Opnd::Col(c) = o { c.nulls.clone() } else { None };
        let nulls = match (of(&lv), of(&rv)) {
            (Some(a), Some(b)) => Some(a.iter().zip(&b).map(|(x, y)| *x || *y).collect()),
            (a, b) => a.or(b),
        };
        return Ok(V::Col(Col { ty, db: ty.db(), data, nulls }));
    }
    let wide = |o: Opnd<'a>| match o {
        Opnd::Col(c) if matches!(c.data, Data::D64(..)) => Opnd::Col(Cow::Owned(c.wide().into_owned())),
        o => o,
    };
    let (lv, rv) = (wide(lv), wide(rv));
    // A DECIMAL column with a constant (`1 - l_discount`, `price * 0.9`):
    // the constant is not made a column.
    if matches!(ty, Ty::Dec(_)) && matches!(op, Arith::Add | Arith::Sub | Arith::Mul) {
        let (col, k, const_left) = match (&lv, &rv) {
            (Opnd::Col(c), Opnd::Const(Scalar::Dec(k), ..)) => (Some(c), *k, false),
            (Opnd::Const(Scalar::Dec(k), ..), Opnd::Col(c)) => (Some(c), *k, true),
            _ => (None, 0, false),
        };
        if let Some(c) = col
            && let Data::I128(x) = &c.data
        {
            let out: Vec<i128> = match (op, const_left) {
                (Arith::Add, _) => x.iter().map(|v| v + k).collect(),
                (Arith::Sub, false) => x.iter().map(|v| v - k).collect(),
                (Arith::Sub, true) => x.iter().map(|v| k - v).collect(),
                _ => {
                    let mut out = Vec::with_capacity(x.len());
                    for v in x {
                        out.push(mul_dec(*v, k)?);
                    }
                    out
                }
            };
            return Ok(V::Col(Col { ty, db: ty.db(), data: Data::I128(out), nulls: c.nulls.clone() }));
        }
    }
    let widen = |o: Opnd<'a>| -> std::borrow::Cow<'a, Col> {
        match o {
            Opnd::Col(c) => c,
            Opnd::Const(s, t, d) => std::borrow::Cow::Owned(Col::repeat(&s, t, d, n)),
        }
    };
    let lc = widen(lv);
    let rc = widen(rv);
    let mut nulls: Option<Vec<bool>> = match (&lc.nulls, &rc.nulls) {
        (None, None) => None,
        (a, b) => Some((0..n).map(|i| a.as_ref().is_some_and(|x| x[i]) || b.as_ref().is_some_and(|x| x[i])).collect()),
    };
    let data = match (&lc.data, &rc.data) {
        (Data::I64(x), Data::I64(y)) => {
            let mut out = vec![0i64; n];
            for i in 0..n {
                let v = match op {
                    Arith::Add => x[i].checked_add(y[i]),
                    Arith::Sub => x[i].checked_sub(y[i]),
                    Arith::Mul => x[i].checked_mul(y[i]),
                    Arith::Div => x[i].checked_div(y[i]),
                    // (By -1 it is 0, also of the least value.)
                    Arith::Mod if y[i] == -1 => Some(0),
                    Arith::Mod => x[i].checked_rem(y[i]),
                };
                out[i] = match v {
                    Some(v) => v,
                    // What a NULL row holds is no value.
                    None if nulls.as_ref().is_some_and(|z| z[i]) => 0,
                    None if y[i] == 0 && matches!(op, Arith::Div | Arith::Mod) => return Err("22012: division by zero".into()),
                    None => return Err(BIGINT.into()),
                };
            }
            Data::I64(out)
        }
        (Data::I128(x), Data::I128(y)) => {
            let mut out = vec![0i128; n];
            for i in 0..n {
                out[i] = match op {
                    Arith::Add => x[i] + y[i],
                    Arith::Sub => x[i] - y[i],
                    Arith::Mul => mul_dec(x[i], y[i])?,
                    Arith::Div => return Err("a quotient at a fixed scale".into()),
                    Arith::Mod => {
                        if y[i] == 0 {
                            if nulls.as_ref().is_some_and(|z| z[i]) {
                                0
                            } else {
                                return Err("22012: division by zero".into());
                            }
                        } else {
                            x[i] % y[i]
                        }
                    }
                };
            }
            Data::I128(out)
        }
        (Data::Num(x), Data::Num(y)) => {
            let mut out = vec![PgNum::int(0); n];
            for i in 0..n {
                if nulls.as_ref().is_some_and(|z| z[i]) {
                    continue;
                }
                let (x, y) = (x[i], y[i]);
                let v = match op {
                    Arith::Add => x.add(y),
                    Arith::Sub => x.sub(y),
                    // Every place kept, as PostgreSQL shows them: a product
                    // whose places 38 digits do not hold is the row
                    // executor's (wide), never one shown with fewer.
                    Arith::Mul => x.m.checked_mul(y.m).and_then(|m| PgNum::new(m, x.s + y.s)),
                    Arith::Div => x.div(y).map_err(|e| format!("22012: {e}"))?,
                    Arith::Mod => x.rem(y).map_err(|e| format!("22012: {e}"))?,
                };
                out[i] = v.ok_or(crate::core::rql::expr::PAST_38_DIGITS)?;
            }
            Data::Num(out)
        }
        (Data::F64(x), Data::F64(y)) => {
            let mut out = vec![0f64; n];
            for i in 0..n {
                out[i] = match op {
                    Arith::Add => x[i] + y[i],
                    Arith::Sub => x[i] - y[i],
                    Arith::Mul => x[i] * y[i],
                    Arith::Div => x[i] / y[i],
                    Arith::Mod => x[i] % y[i],
                };
            }
            // Looked at again only where a value may be past the range.
            let small = matches!(op, Arith::Mul | Arith::Div);
            if out.iter().any(|v| !v.is_finite() || small && *v == 0.0) {
                for i in 0..n {
                    if nulls.as_ref().is_some_and(|z| z[i]) {
                        continue;
                    }
                    let (x, y) = (x[i], y[i]);
                    // (NaN by zero is NaN.)
                    if op == Arith::Div && y == 0.0 && !x.is_nan() {
                        return Err("22012: division by zero".into());
                    }
                    let nonzero = match op {
                        Arith::Mul => x != 0.0 && y != 0.0,
                        Arith::Div => x != 0.0 && y.is_finite(),
                        _ => false,
                    };
                    in_range(out[i], x.is_finite() && y.is_finite(), nonzero)?;
                }
            }
            Data::F64(out)
        }
        _ => return Err("arithmetic on mixed columns".into()),
    };
    if nulls.as_ref().is_some_and(|z| !z.iter().any(|x| *x)) {
        nulls = None;
    }
    Ok(V::Col(Col { ty, db: ty.db(), data, nulls }))
}

pub fn arith_scalar(op: Arith, x: &Scalar, y: &Scalar, ty: Ty) -> Result<Scalar, String> {
    let b = Batch::new(
        vec![Col::repeat(x, ty, ty.db(), 1), Col::repeat(y, ty, ty.db(), 1)],
        1,
    );
    let e = BE::new(K::Arith(op, Box::new(BE::col(0, ty, ty.db())), Box::new(BE::col(1, ty, ty.db()))), ty);
    Ok(eval(&e, &b)?.scalar(0))
}

pub fn cast_col(c: Col, to: Ty) -> Result<Col, String> {
    // Other places, the same values.
    if alike(c.ty, to) {
        return Ok(Col { ty: to, ..c });
    }
    let s = places(c.ty);
    let held = |i: usize| !c.is_null(i);
    let data = match (&c.data, c.ty, to) {
        (Data::I64(v), Ty::Int, Ty::Dec(_)) => Data::D64(v.clone(), 0),
        (Data::I64(v), Ty::Int, Ty::Num) => Data::Num(v.iter().map(|x| PgNum::int(*x as i128)).collect()),
        (Data::D64(v, at), Ty::Dec(_), Ty::Num) if *at == s as u32 => {
            Data::Num(v.iter().map(|x| PgNum { m: *x as i128, s: *at }).collect())
        }
        (Data::D64(v, at), Ty::Dec(_), Ty::F64) => Data::F64(v.iter().map(|x| num_f64(PgNum { m: *x as i128, s: *at })).collect()),
        (Data::D64(..), ..) => return cast_col(c.wide().into_owned(), to),
        (Data::I128(v), Ty::Dec(_), Ty::Num) => Data::Num(v.iter().map(|x| num_of(*x, s)).collect()),
        (Data::Num(v), Ty::Num, Ty::F64) => Data::F64(v.iter().map(|x| num_f64(*x)).collect()),
        (Data::Num(v), Ty::Num, Ty::Int) => {
            Data::I64(v.iter().enumerate().map(|(i, x)| if held(i) { num_int(*x) } else { Ok(0) }).collect::<Result<_, _>>()?)
        }
        (Data::F64(v), Ty::F64, Ty::Num) => {
            let of = |(i, x): (usize, &f64)| if held(i) { f64_num(*x) } else { Ok(PgNum::int(0)) };
            Data::Num(v.iter().enumerate().map(of).collect::<Result<_, _>>()?)
        }
        (Data::I64(v), Ty::Int, Ty::F64) => Data::F64(v.iter().map(|x| *x as f64).collect()),
        (Data::I128(v), Ty::Dec(_), Ty::F64) => Data::F64(v.iter().map(|x| num_f64(num_of(*x, s))).collect()),
        (Data::I128(v), Ty::Dec(_), Ty::Int) => {
            let of = |x: &i128| i64::try_from(div_round_dec(*x)).map_err(|_| "22003: bigint out of range".to_string());
            Data::I64(v.iter().enumerate().map(|(i, x)| if held(i) { of(x) } else { Ok(0) }).collect::<Result<_, _>>()?)
        }
        (Data::F64(v), Ty::F64, Ty::Int) => {
            Data::I64(v.iter().enumerate().map(|(i, x)| if held(i) { f64_int(*x) } else { Ok(0) }).collect::<Result<_, _>>()?)
        }
        (Data::I64(v), Ty::Date, Ty::Ts) => Data::I64(v.iter().map(|d| day_start(*d)).collect()),
        (Data::I64(v), Ty::Ts, Ty::Date) => Data::I64(v.iter().map(|t| day_on(*t)).collect()),
        // The same bytes, shown another way.
        (Data::Str(v), Ty::Raw(Raw::Cidr), Ty::Raw(Raw::Inet)) => Data::Str(v.clone()),
        // PostgreSQL's `byteain`: `\x` and hex pairs, or escapes.
        (Data::Str(v), Ty::Str, Ty::Raw(Raw::Bytea)) => {
            let mut s = StrVec::with_capacity(c.len());
            for i in 0..c.len() {
                if !held(i) {
                    s.push(b"");
                    continue;
                }
                let t = std::str::from_utf8(v.get(i)).map_err(|_| "22021: invalid byte sequence for encoding \"UTF8\"".to_string())?;
                s.push(&crate::core::value_codec::byteain(t).map_err(|e| format!("22P02: {e}"))?);
            }
            Data::Str(s)
        }
        (_, from, Ty::Str) => {
            let mut s = StrVec::with_capacity(c.len());
            for i in 0..c.len() {
                s.push(scalar_text(&c.scalar(i), from, c.db.clone()).as_bytes());
            }
            Data::Str(s)
        }
        (_, from, to) => return Err(format!("cast from {from:?} to {to:?}")),
    };
    Ok(Col { ty: to, db: to.db(), data, nulls: c.nulls.clone() })
}

fn shift_value(t: i64, ty: Ty, months: i64, days: i64, micros: i64) -> i64 {
    let (day, rem) = if ty == Ty::Ts { (t.div_euclid(DAY_US) - PG_EPOCH_DAYS, t.rem_euclid(DAY_US)) } else { (t, 0) };
    let mut d = day;
    if months != 0 {
        let (y, m, dd) = crate::core::value_codec::civil_from_days(d + PG_EPOCH_DAYS);
        let total = y * 12 + (m as i64 - 1) + months;
        let (ny, nm) = (total.div_euclid(12), (total.rem_euclid(12) + 1) as u32);
        let nd = dd.min(crate::core::value_codec::days_in_month(ny, nm));
        d = crate::core::value_codec::days_from_civil(ny, nm, nd) - PG_EPOCH_DAYS;
    }
    d += days;
    if ty == Ty::Ts { (d + PG_EPOCH_DAYS) * DAY_US + rem + micros } else { d }
}

fn extract(f: Field, t: i64, is_ts: bool) -> i128 {
    let (day, rem) = if is_ts { (t.div_euclid(DAY_US) - PG_EPOCH_DAYS, t.rem_euclid(DAY_US)) } else { (t, 0) };
    let (y, m, d) = crate::core::value_codec::civil_from_days(day + PG_EPOCH_DAYS);
    (match f {
        // The year before 1 AD is 1 BC, -1.
        Field::Year if y <= 0 => y - 1,
        Field::Year => y,
        Field::Month => m as i64,
        Field::Day => d as i64,
        Field::Quarter => (m as i64 - 1) / 3 + 1,
        Field::Dow => (day + PG_EPOCH_DAYS + 4).rem_euclid(7),
        Field::Doy => day + PG_EPOCH_DAYS - crate::core::value_codec::days_from_civil(y, 1, 1) + 1,
        Field::Hour => rem / 3_600_000_000,
        Field::Minute => rem / 60_000_000 % 60,
        // Of a timestamp, in microseconds.
        Field::Second => rem % 60_000_000,
        Field::Epoch if is_ts => t,
        Field::Epoch => (day + PG_EPOCH_DAYS) * 86_400,
    }) as i128
}

/// Whether the network or address `inner` is inside `outer`
/// (`value_codec::parse_inet`'s form: family, 16 address bytes, prefix
/// length): of one family, with a prefix at least as long (`strict`:
/// longer), and the same first `outer`-prefix bits.
fn inet_within(inner: &[u8], outer: &[u8], strict: bool) -> bool {
    if inner.len() < 18 || outer.len() < 18 || inner[0] != outer[0] {
        return false;
    }
    let (bits_in, bits_out) = (inner[17] as usize, outer[17] as usize);
    if bits_in < bits_out || strict && bits_in == bits_out {
        return false;
    }
    let (a, b) = (&inner[1..17], &outer[1..17]);
    let whole = bits_out / 8;
    if a[..whole] != b[..whole] {
        return false;
    }
    let rest = bits_out % 8;
    rest == 0 || {
        let mask = 0xFFu8 << (8 - rest);
        a[whole] & mask == b[whole] & mask
    }
}
