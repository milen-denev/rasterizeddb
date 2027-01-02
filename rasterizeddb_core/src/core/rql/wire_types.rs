//! The types PostgreSQL describes a result's columns with, where the engine's
//! own type of a value does not say it.
//!
//! A `varchar(n)` is text here, an `oid` a `bigint`, a `name` and a `"char"`
//! text. A plain column of a table is described by its declaration
//! (`catalog_model::column_origins`). For the rest, a column read through a
//! derived table, a `WITH`, a set operation, a view or a catalogue relation, a
//! cast, a `coalesce`, this reads the statement: [`enum_order`]'s reader finds
//! what each item is computed from, and the rules here are PostgreSQL's for
//! what comes out of it. What is not certain is left as the engine has it.
//!
//! A type is a number the reader carries: PostgreSQL's oid, the modifier over
//! it, and [`ARRAY`] for an array of it.

use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::Ordering;
use std::sync::{Arc as StdArc, LazyLock, Mutex};

use rclite::Arc;

use super::catalog_model::{self, ColumnOrigin};
use super::enum_order::{self, ARRAY, Columns};
use super::views::{self, ViewDef};
use super::{catalog_views, user_types};
use crate::core::database::Database;
use crate::core::db_type::DbType;
use crate::core::mvcc::TxId;
use crate::core::sql_scan::contains_ignore_ascii_case;

mod catalogue;

/// The type of a constant in quotes, a NULL or a parameter: whatever it
/// stands beside, and text where it stands alone.
pub(crate) const UNKNOWN: usize = 1 << (usize::BITS - 2);

/// The type of `true` and `false`.
pub(crate) const TRUTH: usize = BOOL as usize;

const BOOL: i32 = 16;
const JSON: i32 = 114;
const CHAR: i32 = 18;
const NAME: i32 = 19;
const INT8: i32 = 20;
const INT2: i32 = 21;
const INT4: i32 = 23;
const TEXT: i32 = 25;
const OID: i32 = 26;
const XID: i32 = 28;
const CID: i32 = 29;
const XID8: i32 = 5069;
const REGCLASS: i32 = 2205;
const REGTYPE: i32 = 2206;
const REGNAMESPACE: i32 = 4089;
const REGPROC: i32 = 24;
const REGPROCEDURE: i32 = 2202;
const REGOPER: i32 = 2203;
const REGOPERATOR: i32 = 2204;
const REGROLE: i32 = 4096;
const REGCONFIG: i32 = 3734;
const REGDICTIONARY: i32 = 3769;
const REGCOLLATION: i32 = 4191;
pub(crate) const BPCHAR: i32 = 1042;
pub(crate) const VARCHAR: i32 = 1043;
const NUMERIC: i32 = 1700;
const BIT: i32 = 1560;
const VARBIT: i32 = 1562;
const REFCURSOR: i32 = 1790;
pub(crate) const VOID: i32 = 2278;

/// The array types that matter here, each with its element's.
const ARRAYS: &[(i32, i32)] = &[
    (1002, CHAR),
    (1003, NAME),
    (1016, INT8),
    (1005, INT2),
    (1007, INT4),
    (1009, TEXT),
    (1028, OID),
    (1011, XID),
    (1012, CID),
    (271, XID8),
    (2210, REGCLASS),
    (2211, REGTYPE),
    (4090, REGNAMESPACE),
    (1008, REGPROC),
    (2207, REGPROCEDURE),
    (2208, REGOPER),
    (2209, REGOPERATOR),
    (4097, REGROLE),
    (3735, REGCONFIG),
    (3770, REGDICTIONARY),
    (4192, REGCOLLATION),
    (1014, BPCHAR),
    (1015, VARCHAR),
    (1231, NUMERIC),
    (199, JSON),
    (1000, BOOL),
    (1021, 700),
    (1022, 701),
    (1182, 1082),
    (1183, 1083),
    (1115, 1114),
    (1185, 1184),
    (1270, 1266),
    (1187, 1186),
    (2951, 2950),
    (3807, 3802),
    (1001, 17),
    (1041, 869),
    (651, 650),
    (1040, 829),
    (775, 774),
];

/// Whether a value of the type `oid` is an oid that is shown as the name of
/// what has it. The engine has the name.
fn shows_a_name(oid: i32) -> bool {
    matches!(
        oid,
        REGCLASS | REGTYPE | REGNAMESPACE | REGPROC | REGPROCEDURE | REGOPER | REGOPERATOR | REGROLE | REGCONFIG | REGDICTIONARY | REGCOLLATION
    )
}

/// The type of the elements of the array type `array`, where they are such.
fn names_of(array: i32) -> Option<i32> {
    ARRAYS.iter().find(|(of, element)| *of == array && shows_a_name(*element)).map(|(_, element)| *element)
}

// --- a type as a number ---------------------------------------------------

/// The type `oid` with the modifier `typmod`.
fn typed(oid: i32, typmod: i32) -> Option<usize> {
    if let Some((_, element)) = ARRAYS.iter().find(|(array, _)| *array == oid) {
        return Some(typed(*element, typmod)? | ARRAY);
    }
    let modifier = u64::try_from(i64::from(typmod.max(-1)) + 1).ok().filter(|m| *m < 1 << 30)?;
    let oid = u64::try_from(oid).ok().filter(|o| *o < 1 << 30)?;
    usize::try_from(oid | modifier << 32).ok()
}

/// The oid and the modifier of `ty`; `None` for an array with no oid here.
fn parts(ty: usize) -> Option<(i32, i32)> {
    let bits = (ty & !ARRAY) as u64;
    let (oid, typmod) = ((bits & 0xFFFF_FFFF) as i32, (bits >> 32) as i32 - 1);
    match ty & ARRAY {
        0 => Some((oid, typmod)),
        // The array type is made with the row's, next to it.
        _ if is_row(oid) => Some((oid + 1, typmod)),
        _ => ARRAYS.iter().find(|(_, element)| *element == oid).map(|(array, _)| (*array, typmod)),
    }
}

/// Whether `oid` may be the type of a table's row (or an enum's, or a
/// domain's), or of an array of them.
fn is_row(oid: i32) -> bool {
    oid >= user_types::FIRST_OID as i32
}

/// The type of a whole row of the table or view `name`. The engine's own
/// relations have none, and neither has a session's temporary table, which
/// the catalogues do not list by the name it is kept under.
pub(crate) fn of_row(name: &str) -> Option<usize> {
    let none = name.starts_with("__") || name.starts_with("rdb_") || catalog_views::is_catalog_view(name);
    if none { None } else { typed(i32::try_from(user_types::oid_of(name)).ok()?, -1) }
}

/// `ty` without its modifier.
fn bare(ty: usize) -> usize {
    if ty == UNKNOWN { ty } else { ty & ARRAY | (ty as u64 & 0xFFFF_FFFF) as usize }
}

fn oid(ty: usize) -> i32 {
    (ty as u64 & 0xFFFF_FFFF) as i32
}

/// Whether `ty` is the type of a function that gives nothing.
pub(crate) fn is_void(ty: usize) -> bool {
    ty != UNKNOWN && ty & ARRAY == 0 && oid(ty) == VOID
}

/// What `ty` is outside the query that puts it out: text, for a constant that
/// stood beside nothing.
pub(crate) fn settled(ty: usize) -> usize {
    if ty == UNKNOWN { TEXT as usize } else { ty }
}

pub(crate) fn array_of(ty: Option<usize>) -> Option<usize> {
    ty.map(|ty| settled(ty) | ARRAY)
}

/// The elements `unnest` gives of an array.
pub(crate) fn element(ty: Option<usize>) -> Option<usize> {
    ty.filter(|ty| ty & ARRAY != 0).map(|ty| bare(ty & !ARRAY))
}

// --- the columns that hold such an oid -------------------------------------

/// The modifier, of no type, that marks the value of a stored `regclass` or
/// its kin for `reg_columns`: the oid, where a cast's may be the name.
const STORED: i32 = 1;

/// The one of those types that `ty` is, no array.
pub(crate) fn reg_of(ty: usize) -> Option<&'static str> {
    if ty == UNKNOWN || ty & ARRAY != 0 { None } else { super::type_modifier::reg_name(oid(ty) as u32) }
}

pub(crate) fn is_stored(ty: usize) -> bool {
    reg_of(ty).is_some() && parts(ty).is_some_and(|(_, typmod)| typmod == STORED)
}

pub(crate) fn number_of(ty: usize) -> i64 {
    i64::from(oid(ty))
}

/// Whether `ty` is a text, of whatever length.
pub(crate) fn of_text(ty: usize) -> bool {
    ty != UNKNOWN && ty & ARRAY == 0 && matches!(oid(ty), TEXT | VARCHAR | BPCHAR | NAME | CHAR | REFCURSOR)
}

/// Whether `ty` is a number an oid may be cast to.
pub(crate) fn is_number_of_an_oid(ty: usize) -> bool {
    ty != UNKNOWN && ty & ARRAY == 0 && matches!(oid(ty), OID | INT4 | INT8)
}

/// `ty` without its modifier, but for the mark of a stored one.
fn unmodified(ty: usize) -> usize {
    if is_stored(ty) { ty } else { bare(ty) }
}

/// The type of a stored value of the column type `oid`, one of those.
#[cfg(test)]
pub(crate) fn stored_as(oid: i32) -> Option<usize> {
    typed(oid, STORED)
}

/// `ty`, one of those, of a value that is the oid.
pub(crate) fn as_stored(ty: usize) -> Option<usize> {
    typed(oid(ty), STORED)
}

/// The type of what `field` holds, a stored oid marked.
pub(crate) fn stored_of(field: &crate::core::row::schema::SchemaField) -> Option<usize> {
    match super::type_modifier::catalogue_type_of(field) {
        Some(oid) if super::type_modifier::reg_name(oid).is_some() => typed(oid as i32, STORED),
        Some(oid) => typed(oid as i32, -1),
        None => typed(field.db_type.pg_oid() as i32, -1),
    }
}

/// The columns of `name`, as [`table`] has them, those that are stored oids
/// marked. (One of a domain over `regclass` too.)
pub(crate) fn stored(database: &Database, name: &str) -> Option<Columns> {
    let real = super::own_temporaries::real_name(name);
    let name = real.as_deref().unwrap_or(name);
    let mut columns = relation(database, name)?;
    if super::type_modifier::has_reg_columns()
        && let Some(relation) = database.relation(name)
    {
        for field in relation.schema().fields.iter().filter(|f| !f.is_deleted) {
            if super::type_modifier::reg_type_of(field).is_some()
                && let Some((_, ty)) = columns.iter_mut().find(|(column, _)| *column == field.name)
            {
                *ty = stored_of(field);
            }
        }
    }
    Some(columns)
}

// --- PostgreSQL's rules ----------------------------------------------------

/// The one type of values of `types` (`coalesce`, `CASE`, `UNION`, `VALUES`,
/// `ARRAY[…]`), as `select_common_type` has it: the first of them, where the
/// others may stand for it. The modifier stays where all have it.
pub(crate) fn common(types: impl IntoIterator<Item = Option<usize>>) -> Option<usize> {
    let mut types = types.into_iter();
    let first = types.next()??;
    types.try_fold(first, |a, b| beside(a, b?))
}

fn beside(a: usize, b: usize) -> Option<usize> {
    if a == b {
        return Some(a);
    }
    if a == UNKNOWN || b == UNKNOWN {
        return Some(unmodified(if a == UNKNOWN { b } else { a }));
    }
    if bare(a) == bare(b) {
        return Some(if is_stored(b) { b } else { unmodified(a) });
    }
    if a & b & ARRAY != 0 {
        let whole = |ty: usize| matches!(oid(ty & !ARRAY), INT2 | INT4 | INT8 | NUMERIC);
        return if whole(a) && whole(b) { array_of(beside(a & !ARRAY, b & !ARRAY)) } else { None };
    }
    if (a | b) & ARRAY != 0 {
        return None;
    }
    let whole = |ty: i32| [INT2, INT4, INT8, NUMERIC].iter().position(|t| *t == ty);
    match (oid(a), oid(b)) {
        (TEXT | VARCHAR | BPCHAR, TEXT | VARCHAR | BPCHAR) => Some(bare(a)),
        (NAME, TEXT) | (TEXT, NAME) => typed(TEXT, -1),
        (OID, INT2 | INT4 | INT8) | (INT2 | INT4 | INT8, OID) => typed(OID, -1),
        (x, INT2 | INT4 | INT8) if shows_a_name(x) => Some(unmodified(a)),
        (INT2 | INT4 | INT8, y) if shows_a_name(y) => Some(unmodified(b)),
        // (Each becomes the other: the first stays.)
        (x, OID) if shows_a_name(x) => Some(unmodified(a)),
        (OID, y) if shows_a_name(y) => typed(OID, -1),
        (x, y) => match (whole(x)?, whole(y)?) {
            (p, q) if p > q => Some(bare(a)),
            _ => Some(bare(b)),
        },
    }
}

/// The type of a constant as it is written.
pub(crate) fn constant(text: &str) -> Option<usize> {
    let first = text.bytes().next()?;
    if matches!(first, b'\'' | b'$') || text.get(1..2) == Some("'") {
        return Some(UNKNOWN);
    }
    if !first.is_ascii_digit() && first != b'.' {
        return None;
    }
    if !text.bytes().all(|b| b.is_ascii_digit()) {
        return text.parse::<f64>().ok().and_then(|_| typed(NUMERIC, -1));
    }
    let oid = match text.parse::<i64>() {
        Ok(n) if i32::try_from(n).is_ok() => INT4,
        Ok(_) => INT8,
        Err(_) => NUMERIC,
    };
    typed(oid, -1)
}

/// The type of a number behind a sign.
pub(crate) fn signed(ty: Option<usize>) -> Option<usize> {
    ty.filter(|ty| ty & ARRAY == 0 && *ty != UNKNOWN && matches!(oid(*ty), INT2 | INT4 | INT8 | NUMERIC)).map(bare)
}

/// The type of a word that no relation has as its column. `alone`: it is
/// neither quoted nor qualified.
pub(crate) fn of_word(word: &str, alone: bool) -> Option<usize> {
    match word {
        "current_user" | "current_role" | "session_user" | "user" | "current_catalog" | "current_schema" if alone => typed(NAME, -1),
        "tableoid" => typed(OID, -1),
        "xmin" => typed(XID, -1),
        _ => None,
    }
}

/// The name of `ty`, a type of the catalogues, for a column that has only a
/// cast's (an array's is its elements').
pub(crate) fn cast_name(ty: usize) -> Option<&'static str> {
    cast_name_of(oid(ty))
}

/// The same of the type with the oid `id`.
pub(crate) fn cast_name_of(id: i32) -> Option<&'static str> {
    match id {
        OID => Some("oid"),
        XID => Some("xid"),
        CID => Some("cid"),
        XID8 => Some("xid8"),
        NAME => Some("name"),
        CHAR => Some("char"),
        REFCURSOR => Some("refcursor"),
        _ => None,
    }
}

pub(crate) fn is_oid(ty: usize) -> bool {
    ty != UNKNOWN && ty & ARRAY == 0 && oid(ty) == OID
}

/// Whether `ty` is an `oid` or another of the numbers without a sign, or an
/// array of them: a constant cast to one is looked at ([`no_oid`]).
pub(crate) fn is_unsigned(ty: usize) -> bool {
    ty != UNKNOWN && matches!(oid(ty & !ARRAY), OID | XID | CID | XID8)
}

/// What PostgreSQL refuses the constant `text` for as a value of `ty`, one of
/// [`is_unsigned`]: a string (`quoted`) or a number.
pub(crate) fn no_oid(text: &str, quoted: bool, ty: usize) -> Option<user_types::Refusal> {
    if ty & ARRAY != 0 {
        // (Text that is no array is the engine's to refuse.)
        let parsed = crate::core::value_codec::parse_nested_array(text).filter(|_| quoted)?;
        return parsed.elements.iter().flatten().find_map(|element| no_oid(element, true, ty & !ARRAY));
    }
    let name = cast_name(ty)?;
    if !quoted && name != "oid" {
        let of = constant(text.trim_matches(['(', ')', ' '])).and_then(shown)?;
        return Some(user_types::refusal("42846", format!("cannot cast type {of} to {name}")));
    }
    let bare = if quoted { text.trim() } else { text.trim_matches(['(', ')', ' ']) };
    let digits = if quoted { bare.trim_start_matches(['-', '+']) } else { bare };
    if digits.is_empty() || !digits.bytes().all(|b| b.is_ascii_digit()) {
        // (A `0x1F` is one too, in a string.)
        let other = digits.as_bytes().get(..2).is_some_and(|w| w[0] == b'0' && matches!(w[1].to_ascii_lowercase(), b'x' | b'o' | b'b'));
        let none = quoted && !other;
        return none.then(|| user_types::refusal("22P02", format!("invalid input syntax for type {name}: \"{text}\"")));
    }
    // (An `xid8` is a `bigint` here, which refuses what it does not hold.)
    let fits = name == "xid8" || bare.parse::<i64>().is_ok_and(|n| u32::try_from(n).is_ok() || i32::try_from(n).is_ok());
    let message = if quoted { format!("value \"{text}\" is out of range for type {name}") } else { "OID out of range".to_string() };
    (!fits).then(|| user_types::refusal("22003", message))
}

/// The type a cast names. `varying` and `modifier` are what follows the name.
pub(crate) fn named(name: &str, quoted: bool, varying: bool, modifier: &str) -> Option<usize> {
    let length = || match modifier.trim() {
        "" => Some(-1),
        n => n.parse::<i32>().ok().filter(|n| (1..=10_485_760).contains(n)).map(|n| n + 4),
    };
    match name {
        "char" if quoted => typed(CHAR, -1),
        "name" => typed(NAME, -1),
        "refcursor" => typed(REFCURSOR, -1),
        "oid" => typed(OID, -1),
        "xid" => typed(XID, -1),
        "cid" => typed(CID, -1),
        "xid8" => typed(XID8, -1),
        "regtype" => typed(REGTYPE, -1),
        "regclass" => typed(REGCLASS, -1),
        "regnamespace" => typed(REGNAMESPACE, -1),
        "regproc" => typed(REGPROC, -1),
        "regprocedure" => typed(REGPROCEDURE, -1),
        "regoper" => typed(REGOPER, -1),
        "regoperator" => typed(REGOPERATOR, -1),
        "regrole" => typed(REGROLE, -1),
        "regconfig" => typed(REGCONFIG, -1),
        "regdictionary" => typed(REGDICTIONARY, -1),
        "regcollation" => typed(REGCOLLATION, -1),
        "text" => typed(TEXT, -1),
        "varchar" => typed(VARCHAR, length()?),
        "timestamp" | "timestamptz" | "time" | "timetz" => {
            let digits = match modifier.trim() {
                "" => -1,
                n => n.parse::<i32>().ok().filter(|n| *n >= 0)?.min(6),
            };
            typed(TIMES.iter().find(|(known, _)| *known == name)?.1, digits)
        }
        "char" | "character" | "nchar" if varying => typed(VARCHAR, length()?),
        "char" | "character" | "nchar" if modifier.trim().is_empty() => typed(BPCHAR, 5),
        "char" | "character" | "nchar" | "bpchar" => typed(BPCHAR, length()?),
        "int8" | "bigint" => typed(INT8, -1),
        "int4" | "int" | "integer" => typed(INT4, -1),
        "int2" | "smallint" => typed(INT2, -1),
        "numeric" | "decimal" => {
            if modifier.trim().is_empty() {
                return typed(NUMERIC, -1);
            }
            let (precision, scale) = modifier.split_once(',').unwrap_or((modifier, "0"));
            let (precision, scale) = (precision.trim().parse::<i32>().ok()?, scale.trim().parse::<i32>().ok()?);
            if !(1..=1000).contains(&precision) || !(0..=1000).contains(&scale) {
                return None;
            }
            typed(NUMERIC, (precision << 16 | scale) + 4)
        }
        // (One bit without a length; a varying one has none then.)
        "bit" | "varbit" => {
            let varying = varying || name == "varbit";
            let bits = match modifier.trim() {
                "" => if varying || quoted { -1 } else { 1 },
                n => n.parse::<i32>().ok().filter(|n| *n > 0)?,
            };
            typed(if varying { VARBIT } else { BIT }, bits)
        }
        _ => typed(UNSIZED.iter().find(|(known, _)| *known == name)?.1, -1),
    }
}

/// The types a cast names with a number of digits.
const TIMES: &[(&str, i32)] = &[("timestamp", 1114), ("timestamptz", 1184), ("time", 1083), ("timetz", 1266)];

/// Other types a cast names, by which an operand is told from one of another
/// kind.
const UNSIZED: &[(&str, i32)] = &[
    ("bool", BOOL),
    ("boolean", BOOL),
    ("json", JSON),
    ("jsonb", 3802),
    ("uuid", 2950),
    ("float4", 700),
    ("real", 700),
    ("float8", 701),
    ("date", 1082),
    ("interval", 1186),
    ("bytea", 17),
    ("inet", 869),
    ("cidr", 650),
    ("macaddr", 829),
    ("macaddr8", 774),
    ("point", 600),
    ("lseg", 601),
    ("path", 602),
    ("box", 603),
    ("polygon", 604),
    ("line", 628),
    ("circle", 718),
    ("int4range", 3904),
    ("numrange", 3906),
    ("tsrange", 3908),
    ("tstzrange", 3910),
    ("daterange", 3912),
    ("int8range", 3926),
    ("tsvector", 3614),
    ("tsquery", 3615),
];

// --- what PostgreSQL has no operator for -----------------------------------

/// The types `max` and `min` do not take. The engine folds them itself where
/// a group shows a column, so only a client's own call is refused.
const NO_EXTREME: &[i32] = &[
    BOOL, JSON, 3802, 2950, 1560, 1562, 829, 774, 600, 601, 602, 603, 604, 628, 718, 3904, 3906, 3908, 3910, 3912, 3926, 3614, 3615,
];

pub(crate) fn shown(ty: usize) -> Option<String> {
    if ty == UNKNOWN {
        return Some("unknown".to_string());
    }
    let of = oid(ty & !ARRAY);
    let name = enum_name(of).or_else(|| catalog_model::format_type(i64::from(of), None))?;
    Some(if ty & ARRAY != 0 { format!("{name}[]") } else { name })
}

/// The name of `ty` where the engine keeps its values as another type's, and
/// so does not know it of them.
pub(crate) fn own_name(ty: usize) -> Option<String> {
    let of = oid(ty & !ARRAY);
    // The engine has the array of whole numbers `VALUES` or a `CASE` gives as
    // one of the widest.
    let kept_as_another = matches!(of, CHAR | NAME | OID | XID | CID | XID8 | BPCHAR | VARCHAR | REFCURSOR | VOID)
        || shows_a_name(of)
        || (ty & ARRAY != 0 && matches!(of, INT2 | INT4 | INT8 | NUMERIC));
    (ty != UNKNOWN && kept_as_another).then(|| shown(ty)).flatten()
}

/// The function that gives the name a value of `ty` is shown as, for the
/// types whose worked out values are the oid here.
pub(crate) fn shown_by(ty: usize) -> Option<&'static str> {
    match oid(ty) {
        _ if ty == UNKNOWN || ty & ARRAY != 0 => None,
        REGCLASS => Some("__regclass_name"),
        REGTYPE => Some("__regtype_name"),
        REGROLE => Some("__regrole_name"),
        REGNAMESPACE => Some("__regnamespace_name"),
        REGOPER => Some("__regoper_name"),
        REGOPERATOR => Some("__regoperator_name"),
        REGCOLLATION => Some("__regcollation_name"),
        REGDICTIONARY => Some("__regdictionary_name"),
        _ => None,
    }
}

/// PostgreSQL's words for `a op b` of types that have no such operator.
pub(crate) fn not_of_type(a: usize, op: &str, b: usize) -> Option<String> {
    Some(format!("operator does not exist: {} {op} {}", shown(a)?, shown(b)?))
}

/// PostgreSQL's words for `a op b` between a boolean and a value of another
/// type, or of a `json`, which it compares with nothing; `None` for any other
/// pair.
pub(crate) fn no_operator(a: Option<usize>, op: &str, b: Option<usize>) -> Option<String> {
    let (a, b) = (a?, b?);
    let is = |ty: usize, wanted: i32| ty != UNKNOWN && ty & ARRAY == 0 && oid(ty) == wanted;
    let documents = |ty: usize| ty != UNKNOWN && ty & ARRAY != 0 && oid(ty) == JSON;
    if (documents(a) && (documents(b) || b == UNKNOWN)) || (documents(b) && a == UNKNOWN) {
        return Some(match op {
            "=" | "<>" => "could not identify an equality operator for type json".to_string(),
            _ => "could not identify a comparison function for type json".to_string(),
        });
    }
    if differ(a, op, b) || (COLLATED.get() && text_beside_a_number(a, op, b)) {
        return not_of_type(a, op, b);
    }
    let boolean = is(a, BOOL) != is(b, BOOL) && a != UNKNOWN && b != UNKNOWN;
    if !boolean && !is(a, JSON) && !is(b, JSON) {
        return None;
    }
    Some(format!("operator does not exist: {} {op} {}", shown(a)?, shown(b)?))
}

/// Whether `a op b` compares a text with a number.
fn text_beside_a_number(a: usize, op: &str, b: usize) -> bool {
    let kind = |ty: usize| (ty != UNKNOWN && ty & ARRAY == 0).then(|| category(oid(ty))).flatten();
    matches!(op, "=" | "<>" | "<" | "<=" | ">" | ">=" | "~~" | "!~~" | "~~*" | "!~~*")
        && matches!((kind(a), kind(b)), (Some('S'), Some('N')) | (Some('N'), Some('S')))
}

/// Whether the statement that is read compares a text by a collation's key
/// ([`COLLATED`]).
pub(crate) fn is_collated() -> bool {
    COLLATED.get()
}

/// [`no_operator`] of a value beside the elements of an array, where one is
/// an enum's.
pub(crate) fn no_label_beside(a: Option<usize>, op: &str, b: Option<usize>) -> Option<String> {
    let labels = |ty: Option<usize>| ty.is_some_and(|ty| ty != UNKNOWN && enum_name(oid(ty)).is_some());
    if labels(a) || labels(b) { no_operator(a, op, b) } else { None }
}

/// PostgreSQL's letter for the category of the type `oid`; `None` where the
/// engine may have another type under it.
fn category(oid: i32) -> Option<char> {
    match oid {
        INT2 | INT4 | INT8 | NUMERIC | 700 | 701 | OID => Some('N'),
        TEXT | VARCHAR | BPCHAR | NAME => Some('S'),
        BOOL => Some('B'),
        1082 | 1083 | 1114 | 1184 | 1266 => Some('D'),
        1186 => Some('T'),
        2950 | JSON | 3802 => Some('U'),
        _ if enum_name(oid).is_some() => Some('E'),
        _ => None,
    }
}

/// Whether the types `a` and `b`, of no array, are one to an operator that
/// takes two of one type. `None` where that is not certain: a `varchar[]` is
/// a `text[]` here, an `oid[]` a `bigint[]`.
fn one_kind(a: i32, b: i32) -> Option<bool> {
    let (x, y) = (category(a)?, category(b)?);
    match (a, b) {
        (INT8, OID) | (OID, INT8) => None,
        _ if x == 'S' && y == 'S' => None,
        _ => Some(a == b),
    }
}

/// Whether `a op b`, with an array or an enum on a side, is of two types
/// PostgreSQL has no such operator for.
fn differ(a: usize, op: &str, b: usize) -> bool {
    if a == UNKNOWN || b == UNKNOWN {
        return false;
    }
    let (x, y) = (oid(a & !ARRAY), oid(b & !ARRAY));
    let labels = enum_name(x).is_some() || enum_name(y).is_some();
    match (a & ARRAY != 0, b & ARRAY != 0) {
        // One is added to the other where their elements have a common type.
        (first, second) if op == "||" => (first || second) && !concatenates(x, y),
        (false, false) => labels && one_kind(x, y) == Some(false),
        (true, true) => one_kind(x, y) == Some(false),
        _ => category(x).is_some() && category(y).is_some(),
    }
}

/// Whether an array of the type `a` and one of `b`, or an element, may make
/// one array.
fn concatenates(a: i32, b: i32) -> bool {
    a == b
        || match (category(a), category(b)) {
            (Some(x), Some(y)) => x == y && matches!(x, 'N' | 'S' | 'D' | 'T'),
            _ => true,
        }
}

/// Whether PostgreSQL makes a `to` of a `from` by itself. The elements of two
/// arrays may be of two categories, and never do.
fn becomes(from: i32, to: i32) -> bool {
    const NUMBERS: &[i32] = &[INT2, INT4, INT8, NUMERIC, 700, 701];
    const TIMES: &[i32] = &[1082, 1114, 1184];
    // A `time` becomes an `interval`, of another category, and a `timetz`, and
    // neither of them another.
    if let (1083 | 1266, _) | (_, 1083 | 1266) = (from, to) {
        return from == to || (from == 1083 && matches!(to, 1266 | 1186));
    }
    let widens = |order: &[i32]| match (order.iter().position(|t| *t == from), order.iter().position(|t| *t == to)) {
        (Some(from), Some(to)) => Some(from <= to),
        _ => None,
    };
    from == to
        || (category(from) == category(to)
            && widens(NUMBERS).or_else(|| widens(TIMES)).unwrap_or(!matches!(category(from), Some('E' | 'U' | 'B'))))
}

/// What PostgreSQL refuses values of `types` for in one column or result of
/// `what` (`UNION`, `CASE`), where one is an array or an enum. `place` names
/// the value that does not become the common type.
pub(crate) fn no_common(what: &str, types: &[Option<usize>], place: impl Fn(usize) -> &'static str) -> Option<user_types::Refusal> {
    let array = |ty: usize| ty & ARRAY != 0;
    let kind = |ty: usize| if array(ty) { Some('A') } else { category(oid(ty)) };
    // Times in an array's list, which nothing else judges.
    let times = |ty: usize| what == "ARRAY" && matches!(kind(ty), Some('D' | 'T'));
    let implicit = |from: usize, to: usize| array(from) == array(to) && becomes(oid(from & !ARRAY), oid(to & !ARRAY));
    let mut chosen = UNKNOWN;
    for ty in types {
        let ty = bare((*ty)?);
        if ty == UNKNOWN || ty == chosen {
            continue;
        }
        category(oid(ty & !ARRAY))?;
        if chosen == UNKNOWN {
            chosen = ty;
        } else if kind(chosen) != kind(ty) {
            let of_ours = [chosen, ty].into_iter().any(|ty| matches!(kind(ty), Some('A' | 'E')));
            let message = format!("{what} types {} and {} cannot be matched", shown(chosen)?, shown(ty)?);
            return (of_ours || times(chosen) && times(ty)).then_some(("42804", message));
        } else if implicit(chosen, ty) && !implicit(ty, chosen) {
            chosen = ty;
        }
    }
    let left = types.iter().position(|ty| ty.is_some_and(|ty| ty != UNKNOWN && !implicit(bare(ty), chosen)))?;
    if !matches!(kind(chosen), Some('A' | 'E')) && !types.iter().all(|ty| ty.is_some_and(|ty| ty == UNKNOWN || times(bare(ty)))) {
        return None;
    }
    let message = format!("{what}{} could not convert type {} to {}", place(left), shown(bare(types[left]?))?, shown(chosen)?);
    Some(("42846", message))
}

/// PostgreSQL's words for a call of one of its functions of arrays whose
/// arguments have no common type of element.
pub(crate) fn no_such_call(name: &str, types: &[Option<usize>]) -> Option<String> {
    let of_elements = match name {
        "array_cat" | "array_append" | "array_prepend" | "array_remove" | "array_position" | "array_positions" => 2,
        "array_replace" => 3,
        _ => return None,
    };
    let given: Vec<i32> = types.iter().take(of_elements).filter_map(|ty| ty.filter(|ty| *ty != UNKNOWN)).map(|ty| oid(ty & !ARRAY)).collect();
    let apart = given.iter().skip(1).any(|ty| !concatenates(given[0], *ty));
    if !apart {
        return None;
    }
    let shown = types.iter().map(|ty| shown((*ty)?)).collect::<Option<Vec<_>>>()?;
    Some(format!("function {name}({}) does not exist", shown.join(", ")))
}

thread_local! {
    /// The enums of the statement that is read, for their names: what the
    /// catalogues know is of the last statement that read them.
    static ENUMS: std::cell::RefCell<Vec<(i32, String)>> = const { std::cell::RefCell::new(Vec::new()) };
    /// Whether the statement that is read names a column that a collation
    /// compares by a key of its own: written with that key's function, a
    /// comparison with a number is refused for the function's name.
    static COLLATED: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

/// How many are kept.
const MOST_ENUMS: usize = 256;

fn enum_name(oid: i32) -> Option<String> {
    if !is_row(oid) {
        return None;
    }
    ENUMS.with_borrow(|enums| enums.iter().find(|(known, _)| *known == oid).map(|(_, name)| name.clone()))
}

/// Whether `ty` is an enum of the statement that is read.
pub(crate) fn is_enum(ty: usize) -> bool {
    ty != UNKNOWN && ty & ARRAY == 0 && enum_name(oid(ty)).is_some()
}

/// The type of the enum `name`, whose name is kept.
fn of_enum(name: &str) -> Option<usize> {
    let of = i32::try_from(user_types::oid_of(name)).ok()?;
    ENUMS.with_borrow_mut(|enums| {
        if !enums.iter().any(|(known, _)| *known == of) {
            if enums.len() >= MOST_ENUMS {
                enums.clear();
            }
            enums.push((of, user_types::display_name(name)));
        }
    });
    typed(of, -1)
}

/// Before a type's name where a relation's is asked for: the reader has one
/// way to ask.
pub(crate) const A_TYPE: &str = "\u{1}type ";

/// The same before the number of arguments and the name of a call, where it
/// is asked whether a function of the database's own returns `void`.
pub(crate) const A_VOID: &str = "\u{1}void ";

/// PostgreSQL's words for a `DISTINCT`, a `GROUP BY` or a `UNION` of a value
/// of `ty`, when it is a `json` or an array of them.
pub(crate) fn not_told_apart(ty: Option<usize>) -> Option<String> {
    let ty = ty.filter(|ty| *ty != UNKNOWN && oid(*ty & !ARRAY) == JSON)?;
    Some(format!("could not identify an equality operator for type {}", shown(ty)?))
}

/// The same for an `ORDER BY`.
pub(crate) fn not_sorted(ty: Option<usize>) -> Option<String> {
    let ty = ty.filter(|ty| *ty != UNKNOWN && oid(*ty & !ARRAY) == JSON)?;
    Some(format!("could not identify an ordering operator for type {}", shown(ty)?))
}

/// The same for the call `name(…)` of `max` or `min`.
pub(crate) fn no_extreme(name: &str, ty: Option<usize>) -> Option<String> {
    let ty = ty.filter(|ty| *ty != UNKNOWN && *ty & ARRAY == 0 && NO_EXTREME.contains(&oid(*ty)))?;
    Some(format!("function {name}({}) does not exist", shown(ty)?))
}

/// What PostgreSQL refuses `sql`, as its client wrote it, for: `b = 1` with a
/// boolean `b`, a comparison of `json` values, `max(b)`. The engine compared
/// what it stores. `real` gives the name a session's temporary table is kept
/// under.
///
/// Not of a text with bound values in it, where a boolean's is `1`. MySQL and
/// SQL Server compare such values.
pub(crate) fn refusal(database: &Database, sql: &str, real: &dyn Fn(&str) -> Option<String>) -> Option<user_types::Refusal> {
    if sql.len() > LONGEST || crate::core::statement_clock::front_end() || !may_be_refused(database, sql, real) {
        return None;
    }
    let spaced = crate::core::sql_scan::spaced_identifiers(sql);
    ENUMS.with_borrow_mut(Vec::clear);
    COLLATED.set(super::lock_set::relation_references(sql).iter().any(|r| {
        let relation = database.relation(real(&r.name).as_deref().unwrap_or(&r.name));
        relation.is_some_and(|relation| names_a_collated_column(&relation.schema().fields, sql))
    }));
    let refused = enum_order::refusal_of(spaced.as_deref().unwrap_or(sql), &|name| as_declared(database, real(name).as_deref().unwrap_or(name)));
    COLLATED.set(false);
    refused
}

fn names_a_collated_column(fields: &[crate::core::row::schema::SchemaField], sql: &str) -> bool {
    fields.iter().any(|f| !f.is_deleted && contains_ignore_ascii_case(sql, f.name.as_bytes()) && super::collation::companion(&f.name, fields).is_some())
}

/// [`relation`], where an array of `varchar(5)` or `character(3)`, which is
/// described as one of text, is named as it was declared.
fn as_declared(database: &Database, name: &str) -> Option<Columns> {
    let mut columns = relation(database, name)?;
    if let Some(relation) = database.relation(name) {
        for field in relation.schema().fields.iter().filter(|f| !f.is_deleted) {
            let element = match super::type_modifier::text_array_name(field.text_typmod()) {
                Some("character[]") => BPCHAR,
                Some(_) => VARCHAR,
                None => continue,
            };
            if let Some((_, ty)) = columns.iter_mut().find(|(column, _)| column.eq_ignore_ascii_case(&field.name)) {
                *ty = typed(element, -1).map(|ty| ty | ARRAY);
            }
        }
    }
    Some(columns)
}

/// PostgreSQL's words for a value of type `from` assigned to `column`, of type
/// `to`, where `to` is an enum or an array of one: no other type becomes it.
/// (The rest is `rql::assignment`'s, which has no name for a client's types.)
pub(crate) fn no_assignment(column: &str, to: Option<usize>, from: Option<usize>) -> Option<user_types::Refusal> {
    let (to, from) = (bare(to?), bare(from?));
    if to == UNKNOWN || from == UNKNOWN || to == from || enum_name(oid(to & !ARRAY)).is_none() {
        return None;
    }
    // (Where the engine may have another type under it, it is not said.)
    category(oid(from & !ARRAY))?;
    Some(("42804", format!("column \"{column}\" is of type {} but expression is of type {}", shown(to)?, shown(from)?)))
}

/// The cheap test before [`refusal`]: a word that makes such a value, or the
/// name of a column that holds one.
fn may_be_refused(database: &Database, sql: &str, real: &dyn Fn(&str) -> Option<String>) -> bool {
    let has = |word: &str| contains_ignore_ascii_case(sql, word.as_bytes());
    let head = crate::core::sql_scan::after_leading_comments(sql).trim_start();
    let extreme = has("max") || has("min");
    if casts_a_constant_to_oid(sql) || has(" as oid") || has(" as xid") || has(" as cid") {
        return true;
    }
    if !sql.contains(['=', '<', '>', '|', '&'])
        && !extreme
        && !["distinct", "case", "between", "like", "nullif", "order", "group", "union", " in", "coalesce", "greatest", "least", "except", "intersect", "values", "array"]
            .into_iter()
            .any(has)
    {
        return false;
    }
    // The rows of an `INSERT` compare nothing, and assign an enum what it does
    // not take only where a type is written.
    let insert = crate::core::sql_scan::starts_with_keyword(head, "INSERT");
    let typed = !database.types.is_empty() && (sql.contains(['[', ':']) || has("cast"));
    if insert && !typed && !has("select") && !has("conflict") {
        return false;
    }
    if (sql.contains('[') && (has("array") || sql.contains("[]"))) || has("true") || has("false") || has("json") || (extreme && (has("::") || has("cast"))) || super::closer_operators::compares_a_test(sql) {
        return true;
    }
    // `'ok'::mood = 'ok'::text`
    if !database.types.is_empty() && !database.types.mentioned_in(sql).is_empty() {
        return true;
    }
    // Arrays in the branches of a set operation, whatever the items are named.
    let combined = ["union", "intersect", "except"].into_iter().any(has);
    if combined && sql.contains("[]") {
        return true;
    }
    super::lock_set::relation_references(sql).iter().any(|r| {
        let relation = database.relation(real(&r.name).as_deref().unwrap_or(&r.name));
        relation.is_some_and(|relation| {
            let schema = relation.schema();
            let labelled = |c: &super::check::CheckConstraint| !c.is_deleted && user_types::constraint_parts(&c.name, &c.expression).is_some_and(|(_, column)| insert || has(&column));
            schema.fields.iter().any(|f| {
                if combined && !f.is_deleted && matches!(f.db_type, DbType::ARRAY | DbType::ARRAYOF(_)) {
                    return true;
                }
                let oid = f.db_type.pg_oid() as i32;
                !f.is_deleted && (f.json_text || oid == 199 || NO_EXTREME.contains(&oid) || f.db_type == DbType::ARRAY) && (has(&f.name) || (sql.contains('*') && has("union")))
            }) || schema.checks.iter().any(labelled)
                || (!insert && super::collation::any(&schema.fields) && names_a_collated_column(&schema.fields, sql))
        })
    })
}

/// Whether a constant is cast to `oid` in `sql`, one of more digits than
/// each number fits, of others than digits or behind a sign.
fn casts_a_constant_to_oid(sql: &str) -> bool {
    let mut rest = sql;
    while let Some(at) = rest.find("::") {
        let (before, after) = (rest[..at].trim_end(), rest[at + 2..].trim_start());
        rest = &rest[at + 2..];
        let after = after.strip_prefix("pg_catalog.").unwrap_or(after);
        if ["xid", "cid"].iter().any(|ty| after.get(..3).is_some_and(|word| word.eq_ignore_ascii_case(ty))) {
            return true;
        }
        if !after.get(..3).is_some_and(|word| word.eq_ignore_ascii_case("oid")) {
            continue;
        }
        let constant = before.strip_suffix('\'').unwrap_or(before);
        let digits = constant.bytes().rev().take_while(u8::is_ascii_digit).count();
        if digits > 9 || constant[..constant.len() - digits].trim_end().ends_with(['-', '+']) || (constant.len() < before.len() && (digits == 0 || !constant[..constant.len() - digits].ends_with('\''))) {
            return true;
        }
    }
    false
}

/// The type a call of `name` with arguments of `types` gives.
pub(crate) fn of_call(name: &str, types: &[Option<usize>]) -> Option<usize> {
    let argument = |k: usize| types.get(k).copied().flatten();
    let array = |k: usize| argument(k).filter(|ty| ty & ARRAY != 0).map(bare);
    match name {
        "coalesce" | "greatest" | "least" => common(types.iter().copied()),
        // Compared as text, a `varchar` is one.
        "nullif" => argument(0).filter(|ty| *ty != UNKNOWN && oid(*ty) != VARCHAR),
        // (A range has these names for its bounds.)
        "lower" | "upper" => argument(0).filter(|ty| *ty == UNKNOWN || (*ty & ARRAY == 0 && matches!(oid(*ty), TEXT | VARCHAR | BPCHAR))).and_then(|_| typed(TEXT, -1)),
        // (They take the oid of what a name stands for.)
        "max" | "min" if argument(0).is_some_and(|ty| ty != UNKNOWN && ty & ARRAY == 0 && shows_a_name(oid(ty))) => typed(OID, -1),
        // (Of a table's rows they give a record.)
        "max" | "min" => argument(0).filter(|ty| *ty & ARRAY == 0 && matches!(oid(*ty), OID | BPCHAR | NUMERIC) || is_enum(*ty)).map(bare),
        "enum_first" | "enum_last" => argument(0).filter(|ty| is_enum(*ty)).map(bare),
        "enum_range" => array_of(argument(0).filter(|ty| is_enum(*ty)).or_else(|| argument(1).filter(|ty| is_enum(*ty))).map(bare)),
        "sum" => argument(0).filter(|ty| *ty & ARRAY == 0 && oid(*ty) == NUMERIC).map(bare),
        "first_value" | "last_value" | "nth_value" | "any_value" => argument(0).map(unmodified),
        "lag" | "lead" if types.len() == 3 => common([argument(0), argument(2)]).map(unmodified),
        "lag" | "lead" => argument(0).map(unmodified),
        "array_agg" => array_of(argument(0).map(bare)),
        "array_append" | "array_cat" | "array_remove" | "array_replace" | "trim_array" | "array_reverse" | "array_sort"
        | "array_shuffle" | "array_sample" => array(0),
        "array_prepend" => array(1),
        "unnest" => element(argument(0)),
        "current_user" | "current_role" | "session_user" | "current_catalog" | "current_schema" | "current_database"
        | "pg_get_userbyid" | "pg_client_encoding" | "getdatabaseencoding" | "pg_encoding_to_char" => typed(NAME, -1),
        "current_schemas" => array_of(typed(NAME, -1)),
        "pg_my_temp_schema" | "pg_relation_filenode" => typed(OID, -1),
        "pg_typeof" | "to_regtype" => typed(REGTYPE, -1),
        "to_regclass" => typed(REGCLASS, -1),
        "to_regproc" => typed(REGPROC, -1),
        "to_regprocedure" => typed(REGPROCEDURE, -1),
        "to_regnamespace" => typed(REGNAMESPACE, -1),
        "to_regrole" => typed(REGROLE, -1),
        "to_regoper" => typed(REGOPER, -1),
        "to_regoperator" => typed(REGOPERATOR, -1),
        "to_regcollation" => typed(REGCOLLATION, -1),
        "pg_sleep" | "pg_sleep_for" | "pg_sleep_until" | "pg_notify" | "pg_advisory_lock" | "pg_advisory_lock_shared"
        | "pg_advisory_xact_lock" | "pg_advisory_xact_lock_shared" | "pg_advisory_unlock_all" => typed(VOID, -1),
        _ => None,
    }
}

// --- a statement's columns -------------------------------------------------

/// The type and modifier each column of a result is described with, where it
/// is not the engine's own.
pub(crate) type Told = StdArc<[Option<(i32, i32)>]>;

/// A longer statement is described by the engine's types alone.
const LONGEST: usize = 256 * 1024;

/// Whether [`told`] may say more of `fields` than is known: the cheap test
/// that keeps it off the other statements. `origins` is what is known of
/// those that are columns of tables.
pub(crate) fn may_say_more<N>(database: &Database, sql: &str, fields: &[(N, DbType)], origins: Option<&[Option<ColumnOrigin>]>) -> bool {
    /// What keeps the type of a value it is given, or names one.
    const KEEP: &[&[u8]] = &[
        b"coalesce", b"nullif", b"case", b"greatest", b"least", b"::", b"cast", b"array", b"unnest", b"_value", b"lag", b"lead",
        b"current_", b"_user", b"userbyid", b"encoding", b"select ", b"select(", b"pg_typeof",
        b"to_reg",
    ];
    let mut head = crate::core::sql_scan::after_leading_comments(sql).trim_start();
    head = head.trim_start_matches(|c: char| c == '(' || c.is_whitespace());
    let reads = ["SELECT", "WITH", "VALUES", "TABLE", "INSERT", "UPDATE", "DELETE", "MERGE"]
        .iter()
        .any(|word| crate::core::sql_scan::starts_with_keyword(head, word));
    if !reads || sql.len() > LONGEST {
        return false;
    }
    let has = |word: &[u8]| contains_ignore_ascii_case(sql, word);
    let open = |oids: &[u32]| {
        fields.iter().enumerate().any(|(k, (_, ty))| origins.is_none_or(|o| o.get(k).is_none_or(Option::is_none)) && oids.contains(&ty.pg_oid()))
    };
    // (`SELECT` itself is no subquery.)
    let rest = head.get(7..).unwrap_or(head);
    // A record may be a table's row, which has a type.
    if open(&[2249, 2287]) {
        return true;
    }
    let kept = || KEEP.iter().any(|word| contains_ignore_ascii_case(rest, word));
    (open(&[25, 1009, 1042, 1231, 1700, 1083, 1114, 1184, 1266]) && ((origins.is_none() && (has(b"from") || has(b"user"))) || kept()))
        || (open(&[20, 25]) && super::type_modifier::has_catalogue_columns())
        || (open(&[25]) && (has(b"pg_sleep") || has(b"pg_notify") || has(b"pg_advisory_") || database.functions.some_void()))
        || (open(&[20, 23, 1007, 1016]) && (has(b"oid") || has(b"xid") || has(b"cid") || has(b"xmin") || has(b"pg_") || !views::names_no_view(database, sql)))
        || (open(&[20, 23]) && crate::pgwire::names_reg_types() && (has(b"reg") || super::type_modifier::has_reg_columns()))
}

/// The first of the `fields` `sql` puts out that is a `void`, which no
/// relation has a column of.
pub(crate) async fn first_void(database: &Arc<Database>, sql: &str, tx: Option<TxId>, fields: &[(String, DbType)]) -> Option<usize> {
    let has = |word: &[u8]| contains_ignore_ascii_case(sql, word);
    if !(has(b"pg_sleep") || has(b"pg_notify") || has(b"pg_advisory_") || database.functions.some_void()) {
        return None;
    }
    told(database, sql, tx, fields).await?.iter().position(|ty| ty.is_some_and(|(oid, _)| oid == VOID))
}

/// The types of `fields`, what `sql` puts out, that are not the engine's own.
pub(crate) async fn told<N: AsRef<str>>(database: &Arc<Database>, sql: &str, tx: Option<TxId>, fields: &[(N, DbType)]) -> Option<Told> {
    let found = columns(database, sql, tx).await?;
    let (columns, starred) = (&found.0, found.1);
    let of = |k: usize, name: &str| {
        if columns.len() == fields.len() {
            return columns[k].1;
        }
        // A join with `USING` puts out fewer columns than its tables have.
        let mut same = columns.iter().filter(|(c, _)| starred && c == name);
        let (_, first) = same.next()?;
        same.all(|(_, other)| other == first).then_some(*first)?
    };
    let types: Vec<Option<(i32, i32)>> =
        fields.iter().enumerate().map(|(k, (name, own))| accepted(own, parts(of(k, name.as_ref())?)?)).collect();
    types.iter().any(Option::is_some).then(|| types.into())
}

/// Whether column `k` of the `count` columns of `sql` is certainly a text, or
/// a constant that stands beside nothing.
pub(crate) async fn is_text(database: &Arc<Database>, sql: &str, tx: Option<TxId>, k: usize, count: usize) -> bool {
    let ty = certain(database, sql, tx, k, count).await;
    // (An enum's label is one here.)
    ty.is_some_and(|ty| ty == UNKNOWN || matches!(oid(ty), TEXT | CHAR | NAME | BPCHAR | VARCHAR | REFCURSOR) || (ty & ARRAY == 0 && is_row(oid(ty))))
}

/// Whether that column is certainly an `integer`.
pub(crate) async fn is_an_integer(database: &Arc<Database>, sql: &str, tx: Option<TxId>, k: usize, count: usize) -> bool {
    certain(database, sql, tx, k, count).await.is_some_and(|ty| ty != UNKNOWN && ty & ARRAY == 0 && oid(ty) == INT4)
}

async fn certain(database: &Arc<Database>, sql: &str, tx: Option<TxId>, k: usize, count: usize) -> Option<usize> {
    if sql.len() > LONGEST {
        return None;
    }
    let found = columns(database, sql, tx).await.filter(|found| found.0.len() == count)?;
    found.0.get(k).and_then(|(_, ty)| *ty)
}

/// The types of `sql`'s `count` columns for the table made of it, as
/// PostgreSQL's oid and modifier; nothing where they are not all known.
pub(crate) async fn declared_lengths(database: &Arc<Database>, sql: &str, tx: TxId, count: usize) -> Vec<Option<(i32, i32)>> {
    let all = all_lengths(database, sql, Some(tx)).await;
    if all.len() == count { all } else { Vec::new() }
}

/// The same of a query whose columns are not counted yet.
pub(crate) async fn all_lengths(database: &Arc<Database>, sql: &str, tx: Option<TxId>) -> Vec<Option<(i32, i32)>> {
    if sql.len() > LONGEST {
        return Vec::new();
    }
    match columns(database, sql, tx).await {
        Some(found) => found.0.iter().map(|(_, ty)| ty.and_then(parts)).collect(),
        None => Vec::new(),
    }
}

/// `sql_type`, what a new table's column would be declared as, with what the
/// type `ty` says more; `None` when it says nothing more.
pub(crate) fn with_length(sql_type: &str, (oid, typmod): (i32, i32)) -> Option<String> {
    let length = typmod - 4;
    Some(match (oid, sql_type) {
        (VARCHAR, "TEXT") if typmod < 0 => "VARCHAR".to_string(),
        (VARCHAR, "TEXT" | "VARCHAR") if length > 0 => format!("VARCHAR({length})"),
        (BPCHAR, "TEXT" | "BPCHAR") if length > 0 => format!("CHAR({length})"),
        // (A constant's number may be a short one.)
        (OID, "BIGINT" | "INTEGER") => "OID".to_string(),
        (oid, "BIGINT" | "INTEGER") if u32::try_from(oid).is_ok_and(|oid| super::type_modifier::reg_name(oid).is_some()) => {
            super::type_modifier::reg_name(oid as u32)?.to_ascii_uppercase()
        }
        // (A cast to `name` is one to a `varchar(63)` here.)
        (NAME, own) if own == "TEXT" || own.starts_with("VARCHAR") => "NAME".to_string(),
        (CHAR, "TEXT") => "\"char\"".to_string(),
        (NUMERIC, _) if length > 0 && length >> 16 <= 38 && sql_type.starts_with("NUMERIC") => {
            format!("NUMERIC({},{})", length >> 16, length & 0xFFFF)
        }
        // The engine's own for a value of no declared precision (`max(n)`): as
        // a column's type it rounded what is written later.
        (NUMERIC, _) if typmod < 0 && sql_type.starts_with("NUMERIC(38,") => "NUMERIC".to_string(),
        (1114, "TIMESTAMP") | (1083, "TIME") if (0..6).contains(&typmod) => format!("{sql_type}({typmod})"),
        (BIT, "\"bit\"") if typmod > 0 => format!("BIT({typmod})"),
        (VARBIT, "VARBIT") if typmod > 0 => format!("VARBIT({typmod})"),
        (1184, "TIMESTAMPTZ") | (1266, "TIMETZ") if (0..6).contains(&typmod) => format!("{sql_type}({typmod})"),
        _ => return None,
    })
}

/// Whether a column may have `name` for want of another, the engine's own
/// for a cast's.
pub(crate) fn named_by_the_engine(name: &str) -> bool {
    matches!(name, "int8" | "varchar" | "text") || name.starts_with("?column?")
}

/// Whether [`cast_names`] may find a name in `sql`: one of the types
/// [`cast_name`] has a name for is written in it.
pub(crate) fn may_name_a_cast(sql: &str) -> bool {
    sql.len() <= LONGEST && ["oid", "name", "char", "xid", "cid", "refcursor"].iter().any(|word| contains_ignore_ascii_case(sql, word.as_bytes()))
}

/// The names of `fields` that casts to a type of the catalogues give
/// (`1::oid` is `oid`), where the engine names them after its own type.
pub(crate) async fn cast_names<N: AsRef<str>>(database: &Arc<Database>, sql: &str, tx: Option<TxId>, fields: &[(N, DbType)]) -> Option<Vec<Option<&'static str>>> {
    let found = columns(database, sql, tx).await?;
    (found.2.len() == fields.len() && found.2.iter().any(Option::is_some))
        .then(|| found.2.iter().zip(fields).map(|(cast, (name, _))| cast.filter(|_| named_by_the_engine(name.as_ref()))).collect())
}

/// `ty` as what a value the engine has as `own` is described with; `None`
/// when it says nothing more, or is another kind of value.
fn accepted(own: &DbType, ty: (i32, i32)) -> Option<(i32, i32)> {
    let stands = match (own.pg_oid(), ty.0) {
        (25, CHAR | NAME | BPCHAR | VARCHAR | REFCURSOR) | (20 | 23, OID | XID | CID) => *own != DbType::U8,
        (25, oid) if shows_a_name(oid) || oid == VOID => *own != DbType::U8,
        // A statement of a body is given the oid, and reads whose it is.
        (20 | 23, oid) if shows_a_name(oid) => *own != DbType::U8 && crate::pgwire::names_reg_types(),
        (20, XID8) | (1016, 271) => true,
        (1009, 1002 | 1003 | 1014 | 1015) | (1007 | 1016, 1028 | 1011 | 1012) => true,
        (1009, array) if names_of(array).is_some() => true,
        (1114, 1114) | (1184, 1184) | (1083, 1083) | (1266, 1266) => ty.1 != own.pg_typmod(),
        (1042, BPCHAR) | (1700, NUMERIC) | (1231, 1231) => ty.1 != own.pg_typmod(),
        (1560, BIT) | (1562, VARBIT) => ty.1 > 0,
        (2249 | 2287, oid) => is_row(oid),
        _ => false,
    };
    stands.then_some(ty)
}

/// The length a type is described with; `own` is the engine's.
pub(crate) fn size(oid: i32, own: &DbType) -> i16 {
    match oid {
        CHAR => 1,
        NAME => 64,
        OID | XID | CID | VOID => 4,
        _ if shows_a_name(oid) => 4,
        _ => own.pg_type_size(),
    }
}

/// What a statement's text gives, by the text: what a schema made of it lasts
/// until the schema changes.
type Found = Option<StdArc<(Columns, bool, Vec<Option<&'static str>>)>>;

static FOUND: LazyLock<Mutex<HashMap<String, (u64, u64, Found)>>> = LazyLock::new(Mutex::default);

/// How many texts are kept, and how long one may be.
const KEPT: usize = 512;
const KEPT_LENGTH: usize = 4096;

async fn columns(database: &Arc<Database>, sql: &str, tx: Option<TxId>) -> Found {
    let generation = database.schema_generation.load(Ordering::Acquire);
    let kept = FOUND.lock().ok().and_then(|found| found.get(sql).cloned());
    if let Some((id, at, found)) = kept
        && (id, at) == (database.id, generation)
    {
        return found;
    }
    // A quoted name's spaces, as the tables' names are stored.
    let spaced = crate::core::sql_scan::spaced_identifiers(sql);
    let text = spaced.as_deref().unwrap_or(sql);
    let read = views_read(database, text, tx).await;
    let of_views = of_views(database, &read);
    let relation = |name: &str| of_views.get(name).cloned().or_else(|| relation(database, name));
    let found = enum_order::wire_columns(text, &relation).map(StdArc::new);
    // A view may be this transaction's alone.
    if read.is_empty()
        && sql.len() <= KEPT_LENGTH
        && let Ok(mut all) = FOUND.lock()
    {
        if all.len() >= KEPT {
            all.clear();
        }
        all.insert(sql.to_string(), (database.id, generation, found.clone()));
    }
    found
}

/// The types of what the calls in `sql` are given (`overloads`).
pub(super) async fn typing(database: &Arc<Database>, sql: &str, tx: Option<TxId>) -> enum_order::Typing {
    let of_views = of_views(database, &views_read(database, sql, tx).await);
    let own = user_types::temporaries();
    enum_order::typing(sql, &|name| {
        // The session's temporary table, asked for before one of its name.
        if let Some(name) = name.strip_prefix('\0') {
            return own.iter().find(|(n, _)| n == name).and_then(|(_, real)| relation(database, real));
        }
        of_views.get(name).cloned().or_else(|| relation(database, name)).or_else(|| table(database, name))
    })
}

/// The views `sql` reads, and those they read. Boxed: most statements read
/// none, and all that send a description hold its future.
fn views_read<'a>(database: &'a Arc<Database>, sql: &'a str, tx: Option<TxId>) -> Pin<Box<dyn Future<Output = Vec<ViewDef>> + Send + 'a>> {
    Box::pin(async move {
        if !views::may_name_a_view(database, sql).await {
            return Vec::new();
        }
        user_types::relations_of(database, sql, tx).await.map(|read| read.views).unwrap_or_default()
    })
}

/// The columns of `views`, each once those of the views it reads are known.
fn of_views(database: &Database, views: &[ViewDef]) -> HashMap<String, Columns> {
    let mut out: HashMap<String, Columns> = HashMap::new();
    let mut left: Vec<&ViewDef> = views.iter().collect();
    while !left.is_empty() {
        let names: Vec<String> = left.iter().map(|v| v.name.to_ascii_lowercase()).collect();
        let (ready, waiting): (Vec<_>, Vec<_>) =
            left.into_iter().partition(|v| !v.deps.iter().any(|d| names.contains(d) && *d != v.name.to_ascii_lowercase()));
        if ready.is_empty() {
            break;
        }
        for view in ready {
            let read = enum_order::wire_columns(&view.definition, &|name| out.get(name).cloned().or_else(|| relation(database, name)));
            let columns = match read {
                Some((read, ..)) if read.len() == view.columns.len() => {
                    view.columns.iter().cloned().zip(read.into_iter().map(|(_, ty)| ty)).collect()
                }
                _ => view.columns.iter().map(|c| (c.clone(), None)).collect(),
            };
            out.insert(view.name.clone(), columns);
        }
        left = waiting;
    }
    out
}

/// [`relation`], for what is read before a session's temporary tables have
/// their real names. A view is not one, and a domain's column has no type
/// here: the domain is.
pub(crate) fn table(database: &Database, name: &str) -> Option<Columns> {
    let real = super::own_temporaries::real_name(name);
    let name = real.as_deref().unwrap_or(name);
    let mut columns = relation(database, name)?;
    if let Some(view) = database.schema_view(name) {
        for (column, ty) in &mut columns {
            if ty.is_some() && super::type_changes::domain_of(view.schema(), column).is_some() {
                *ty = None;
            }
        }
    }
    Some(columns)
}

/// The columns of the table or the catalogue relation `name`, which has its
/// schema in front only when that is `information_schema`.
fn relation(database: &Database, name: &str) -> Option<Columns> {
    if let Some(asked) = name.strip_prefix(A_TYPE) {
        return database.types.contains(asked).then(|| vec![(asked.to_string(), of_enum(asked))]);
    }
    if let Some(asked) = name.strip_prefix(A_VOID) {
        let (arguments, called) = asked.split_once(' ')?;
        let void = database.functions.is_void(called, arguments.parse().ok()?);
        return void.then(|| vec![(called.to_string(), typed(VOID, -1))]);
    }
    // The one is the other here (`sql_scan::keyword_spellings`).
    let name = if name == "pg_stat_all_tables" { "pg_stat_user_tables" } else { name };
    let bare_name = name.strip_prefix("information_schema.");
    if bare_name.is_some() || catalog_views::is_catalog_view(name) {
        let built = catalog_views::columns_of(bare_name.unwrap_or(name))?;
        let of = |column: &str, own: &DbType| {
            match catalogue::type_of(name, column) {
                Some((oid, typmod)) => typed(oid, typmod),
                // Of what is said where the columns are listed: a text here.
                None if *own == DbType::ARRAY => None,
                None => typed(own.pg_oid() as i32, -1),
            }
        };
        return Some(built.iter().map(|(column, own)| (column.to_string(), of(column, own))).collect());
    }
    if let Some(columns) = catalogue::of_session(name) {
        return Some(columns.into_iter().map(|(column, ty)| (column.to_string(), ty.and_then(|(oid, typmod)| typed(oid, typmod)))).collect());
    }
    let columns = catalog_model::columns_with_modifiers(database, name)?;
    let mut columns: Columns = columns.into_iter().map(|(column, oid, typmod)| (column, typed(oid, typmod))).collect();
    // An enum's label is a text, and a check says whose it is.
    if let Some(relation) = database.relation(name) {
        for check in relation.schema().checks.iter().filter(|c| !c.is_deleted) {
            let Some((ty, own)) = user_types::constraint_parts(&check.name, &check.expression) else { continue };
            if let Some((_, column)) = columns.iter_mut().find(|(column, _)| column.eq_ignore_ascii_case(&own)) {
                let array = column.is_some_and(|ty| ty & ARRAY != 0);
                *column = of_enum(&ty).map(|ty| if array { ty | ARRAY } else { ty });
            }
        }
    }
    Some(columns)
}

/// The columns `columns` of the catalogue relation `name`, each with the type
/// a parameter beside it is of: `oid` and its kin, which are numbers here.
pub(crate) fn beside_a_parameter(name: &str, columns: &[(&'static str, DbType)]) -> Vec<(String, i32)> {
    let of = |column: &str, own: &DbType| match catalogue::type_of(name, column) {
        Some((oid @ (OID | XID | CID | XID8), _)) => oid,
        _ => own.pg_oid() as i32,
    };
    columns.iter().map(|(column, own)| (column.to_string(), of(column, own))).collect()
}

// --- the binary form -------------------------------------------------------

/// Whether a value described as `oid` differs, in the binary form, from what
/// the engine writes for its own type.
pub(crate) fn differs_in_binary(oid: i32) -> bool {
    matches!(oid, CHAR | OID | XID | CID | 1002 | 1003 | 1014 | 1015 | 1028 | 1011 | 1012 | 271)
        || shows_a_name(oid)
        || names_of(oid).is_some()
        || is_row(oid)
}

/// What a value cannot be sent as the type it was described with for.
pub(crate) type Unsent = (&'static str, String);

fn out_of_range(oid: i32) -> Unsent {
    let message = if matches!(oid, OID | 1028) { "OID out of range" } else { "a value is out of range for its type" };
    ("22003", message.to_string())
}

/// Makes the cell at `at` of `frame`, the text of a value described as the
/// type `ty`, an `oid` or an `xid`, one: below zero it is counted from the
/// top, as they have no sign.
pub(crate) fn write_oid_text(ty: i32, frame: &mut Vec<u8>, at: usize) -> Result<(), Unsent> {
    let data = at + 4;
    // Nine digits always fit.
    if frame.len() - data < 10 && frame.get(data) != Some(&b'-') {
        return Ok(());
    }
    let Some(value) = std::str::from_utf8(&frame[data..]).ok().and_then(|text| text.parse::<i64>().ok()) else { return Ok(()) };
    let text = short_oid(ty, value.to_be_bytes()).map(u32::from_be_bytes).ok_or_else(|| out_of_range(ty))?.to_string();
    frame.truncate(data);
    frame.extend_from_slice(text.as_bytes());
    frame[at..data].copy_from_slice(&(text.len() as i32).to_be_bytes());
    Ok(())
}

/// Whether `oid` is the type `oid`, whose text may differ from a `bigint`'s.
pub(crate) fn unsigned_text(oid: i32) -> bool {
    matches!(oid, OID | XID | CID)
}

/// Makes the cell at `at` of `frame`, its length and its value in the binary
/// form of the engine's type, one of the type `oid`. `named` gives the oid of
/// what a type, `regclass` or another such, prints as a name.
pub(crate) fn write_as(oid: i32, frame: &mut Vec<u8>, at: usize, named: &dyn Fn(i32, &str) -> Option<u32>) -> Result<(), Unsent> {
    let data = at + 4;
    let Some(length) = frame.get(at..data).and_then(|b| b.try_into().ok()).map(i32::from_be_bytes) else { return Ok(()) };
    // A NULL.
    if length < 0 {
        return Ok(());
    }
    // The four bytes of the value `text` of a type that prints a name.
    let of_name = |ty: i32, text: &[u8]| -> Result<[u8; 4], Unsent> {
        let text = String::from_utf8_lossy(text);
        let found = match ty {
            _ if text == "-" => Some(0),
            REGTYPE => Some(type_named(&text)),
            _ if text.bytes().all(|b| b.is_ascii_digit()) => text.parse::<u32>().ok(),
            REGNAMESPACE => match &*text {
                "pg_catalog" => Some(catalog_model::NS_CATALOG as u32),
                "public" => Some(catalog_model::NS_PUBLIC as u32),
                "information_schema" => Some(catalog_model::NS_INFORMATION_SCHEMA as u32),
                _ => None,
            },
            _ => named(ty, &text),
        };
        found.map(u32::to_be_bytes).ok_or_else(|| ("0A000", format!("the oid of \"{text}\" is not known here: read it as text")))
    };
    match oid {
        OID | XID | CID if length == 8 => {
            let value = frame[data..].try_into().map_err(|_| out_of_range(oid))?;
            let short = short_oid(oid, value).ok_or_else(|| out_of_range(oid))?;
            frame.truncate(data);
            frame.extend_from_slice(&short);
        }
        _ if shows_a_name(oid) => {
            let short = of_name(oid, &frame[data..])?;
            frame.truncate(data);
            frame.extend_from_slice(&short);
        }
        _ if names_of(oid).is_some() && element_oid(frame, data) == Some(TEXT) => {
            let ty = names_of(oid).unwrap_or(REGTYPE);
            let array = short_elements(&frame[data..], ty, &|text| of_name(ty, text))?;
            frame.truncate(data);
            frame.extend_from_slice(&array);
        }
        // One byte, a zero for the empty one; `\303` is one of no ASCII.
        CHAR => {
            if let [b'\\', a @ b'0'..=b'3', b @ b'0'..=b'7', c @ b'0'..=b'7'] = frame[data..] {
                frame[data] = (a - b'0') << 6 | (b - b'0') << 3 | (c - b'0');
            }
            frame.truncate(data + 1);
            if length == 0 {
                frame.push(0);
            }
        }
        1028 | 1011 | 1012 if element_oid(frame, data) == Some(INT8) => {
            let ty = ARRAYS.iter().find(|(array, _)| *array == oid).map_or(OID, |(_, element)| *element);
            let short = |value: &[u8]| value.try_into().ok().and_then(|value| short_oid(ty, value)).ok_or_else(|| out_of_range(ty));
            let array = short_elements(&frame[data..], ty, &short)?;
            frame.truncate(data);
            frame.extend_from_slice(&array);
        }
        1002 | 1003 | 1014 | 1015 | 1028 | 1011 | 1012 | 271 if element_oid(frame, data).is_some() => {
            let element = ARRAYS.iter().find(|(array, _)| *array == oid).map_or(TEXT, |(_, element)| *element);
            frame[data + 8..data + 12].copy_from_slice(&element.to_be_bytes());
        }
        // An array of a table's rows; a row itself says no type of its own.
        array if is_row(array) && array % 2 != 0 && element_oid(frame, data) == Some(2249) => {
            frame[data + 8..data + 12].copy_from_slice(&(array - 1).to_be_bytes());
        }
        _ => {}
    }
    let length = i32::try_from(frame.len() - data).unwrap_or(i32::MAX);
    frame[at..data].copy_from_slice(&length.to_be_bytes());
    Ok(())
}

/// The oid of the type `regtype` prints as `name`.
fn type_named(name: &str) -> u32 {
    let known = match name {
        "record" => 2249,
        "void" => 2278,
        "unknown" => 705,
        "\"char\"" => CHAR.into(),
        "bit varying" => 1562,
        "bit varying[]" => 1563,
        "regtype" => REGTYPE.into(),
        "regclass" => REGCLASS.into(),
        "regproc" => REGPROC.into(),
        "regprocedure" => REGPROCEDURE.into(),
        "regrole" => REGROLE.into(),
        "regnamespace" => REGNAMESPACE.into(),
        "xid" => XID.into(),
        "cid" => CID.into(),
        _ => name.parse::<i64>().unwrap_or_else(|_| catalog_model::type_oid_by_name(name)),
    };
    if known != 0 {
        return known as u32;
    }
    let (element, array) = name.strip_suffix("[]").map_or((name, 0), |element| (element, 1));
    let plain = element.strip_prefix('"').and_then(|n| n.strip_suffix('"')).map(|n| n.replace("\"\"", "\""));
    (user_types::oid_of(plain.as_deref().unwrap_or(element)) + array) as u32
}

/// An `int8` as the four bytes of an `oid`; one below zero is what it is in
/// PostgreSQL's cast, counted from the top. A row's version, its `xmin`, is
/// wider here (`row_version`): what a client reads of it is the lower half.
fn short_oid(ty: i32, value: [u8; 8]) -> Option<[u8; 4]> {
    let value = i64::from_be_bytes(value);
    if ty == XID {
        return Some((value as u32).to_be_bytes());
    }
    let short = u32::try_from(value).ok().or_else(|| i32::try_from(value).ok().map(|v| v as u32))?;
    Some(short.to_be_bytes())
}

/// The element type the array at `data` says it has.
fn element_oid(frame: &[u8], data: usize) -> Option<i32> {
    Some(i32::from_be_bytes(frame.get(data + 8..data + 12)?.try_into().ok()?))
}

/// The binary form of an array as that of an array of `ty`: the dimensions,
/// then each element with its length, the four bytes `short` makes of it.
fn short_elements(array: &[u8], ty: i32, short: &dyn Fn(&[u8]) -> Result<[u8; 4], Unsent>) -> Result<Vec<u8>, Unsent> {
    let damaged = || ("XX001", "an array could not be read: the value is damaged".to_string());
    let int = |at: usize| Some(i32::from_be_bytes(array.get(at..at.checked_add(4)?)?.try_into().ok()?));
    let dimensions = int(0).and_then(|n| usize::try_from(n).ok()).filter(|n| *n <= 6).ok_or_else(damaged)?;
    let mut at = 12 + dimensions * 8;
    let mut out = array.get(..at).ok_or_else(damaged)?.to_vec();
    out[8..12].copy_from_slice(&ty.to_be_bytes());
    while at < array.len() {
        let length = int(at).ok_or_else(damaged)?;
        at += 4;
        let Ok(length) = usize::try_from(length) else {
            out.extend_from_slice(&(-1i32).to_be_bytes());
            continue;
        };
        out.extend_from_slice(&4i32.to_be_bytes());
        out.extend_from_slice(&short(at.checked_add(length).and_then(|end| array.get(at..end)).ok_or_else(damaged)?)?);
        at += length;
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The types of `sql` over `t (v varchar(7), w varchar(9), m text,
    /// c char(4), n numeric(8,3), o oid, a name, k "char", b bigint, os oid[])`.
    fn types(sql: &str) -> String {
        let table = |name: &str| {
            let of = |(column, oid, typmod): (&str, i32, i32)| (column.to_string(), typed(oid, typmod));
            (name == "t").then(|| {
                [
                    ("v", 1043, 11),
                    ("w", 1043, 13),
                    ("m", 25, -1),
                    ("c", 1042, 8),
                    ("n", 1700, (8 << 16 | 3) + 4),
                    ("o", 26, -1),
                    ("a", 19, -1),
                    ("k", 18, -1),
                    ("b", 20, -1),
                    ("os", 1028, -1),
                ]
                .map(of)
                .to_vec()
            })
        };
        let Some((columns, ..)) = enum_order::wire_columns(sql, &table) else { return "unread".to_string() };
        let shown = |ty: Option<usize>| match ty.and_then(parts) {
            Some((oid, -1)) => oid.to_string(),
            Some((oid, typmod)) => format!("{oid}:{typmod}"),
            None => "-".to_string(),
        };
        columns.into_iter().map(|(_, ty)| shown(ty)).collect::<Vec<_>>().join(" ")
    }

    #[test]
    fn a_value_has_the_type_postgresql_gives_it() {
        for (sql, expected) in [
            ("SELECT * FROM (SELECT v, n, o FROM t) q", "1043:11 1700:524295 26"),
            ("SELECT x.v FROM t, LATERAL (SELECT t.v) x", "1043:11"),
            ("SELECT q.y FROM (SELECT v FROM t) q (y)", "1043:11"),
            ("SELECT (SELECT n FROM t), (SELECT v FROM t LIMIT 1)", "1700:524295 1043:11"),
            ("SELECT v FROM t UNION SELECT v FROM t", "1043:11"),
            ("SELECT v FROM t UNION ALL SELECT w FROM t ORDER BY 1", "1043"),
            ("SELECT v FROM t UNION SELECT m FROM t", "1043"),
            ("SELECT m FROM t UNION SELECT v FROM t", "25"),
            ("SELECT a FROM t UNION SELECT m FROM t", "25"),
            ("SELECT 'x' UNION SELECT v FROM t", "1043"),
            ("SELECT NULL UNION ALL SELECT o FROM t", "26"),
            ("SELECT coalesce(v, 'a'), coalesce(v, w), coalesce(v, v), coalesce(m, v), coalesce(c, v) FROM t", "1043 1043 1043:11 25 1042"),
            ("SELECT coalesce(o, 0), coalesce(o, -1), coalesce(b, o), coalesce(n, 0), coalesce(a, 'x'), coalesce(o, b + 1) FROM t", "26 26 26 1700 19 -"),
            ("SELECT nullif(v, 'x'), nullif(n, 1), nullif(o, 0), max(o), max(v), max(n) FROM t", "- 1700:524295 26 26 - 1700"),
            ("SELECT CASE WHEN true THEN v END, CASE WHEN true THEN v ELSE v END, CASE WHEN true THEN v ELSE m END FROM t", "1043 1043:11 25"),
            ("SELECT CASE k WHEN 'r' THEN 'table' ELSE 'x' END, CASE WHEN true THEN o ELSE NULL END FROM t", "25 26"),
            ("SELECT array_agg(o), array_agg(DISTINCT v ORDER BY v), ARRAY[a], ARRAY(SELECT v FROM t), os[1], os[1:2] FROM t", "1028 1015 1003 1015:11 26 1028"),
            ("SELECT x FROM t, unnest(t.os) AS x", "26"),
            ("SELECT 5::oid, 'a'::name, 'a'::\"char\", '1.5'::numeric(5,2), 'a'::varchar(3), CAST('a' AS character varying(4)), 'a'::char, '{1}'::oid[]", "26 19 18 1700:327686 1043:7 1043:8 1042:5 1028"),
            ("SELECT '5'::xid, '{5}'::cid[], xmin, 'x'::regclass, '{x}'::regclass[], b::xid8, 'x'::regnamespace FROM t", "28 1012 28 2205 2210 5069 4089"),
            ("SELECT 'x'::regproc, 'x()'::regprocedure, 'x'::regrole, 'x'::regconfig, '{x}'::regproc[], to_regproc('x'), to_regclass('x')", "24 2202 4096 3734 1008 24 2205"),
            ("SELECT '1'::bit, '101'::bit(3), '1'::bit varying(5), CAST('1' AS varbit)", "1560:1 1560:3 1562:5 1562"),
            ("SELECT -n, n::numeric, v || 'x', o = 5, v COLLATE \"C\" FROM t", "1700 1700 - - 1043:11"),
            ("SELECT current_user, session_user, current_schemas(true), pg_get_userbyid(o) FROM t", "19 19 1003 19"),
            ("SELECT lag(o, 1, 5) OVER (), lag(v) OVER (), first_value(n) OVER (ORDER BY v) FROM t", "26 1043 1700"),
            ("VALUES ('a'::varchar(3)), ('b'::varchar(3))", "1043:7"),
            ("VALUES ('a'::varchar(3), NULL), ('b', 5::oid)", "1043 26"),
            ("WITH q AS (SELECT v, o FROM t) SELECT * FROM q", "1043:11 26"),
            ("WITH RECURSIVE r (x, y) AS (SELECT o, NULL FROM t UNION ALL SELECT x, y FROM r) SELECT * FROM r", "26 25"),
            ("INSERT INTO t (v) VALUES ('x') RETURNING v, coalesce(o, 0)", "1043:11 26"),
            ("SELECT json_agg(DISTINCT v), CASE v WHEN 'x' THEN 1 END FROM t GROUP BY v ORDER BY v", "- 23"),
        ] {
            assert_eq!(types(sql), expected, "{sql}");
        }
        assert_eq!(types("SELECT * FROM nosuch"), "unread");
    }

    /// `t (ia int[], ba bigint[], ta text[], os oid[], ra int4range[], i int,
    /// n text, m mood, ma mood[], w weight)`.
    #[test]
    fn arrays_and_enums_of_two_kinds_have_no_operator() {
        let refused = |sql: &str| {
            let table = |name: &str| {
                let base = |oid: i32| typed(oid, -1);
                let array = |ty: Option<usize>| ty.map(|ty| ty | ARRAY);
                match name.strip_prefix(A_TYPE) {
                    Some(ty) => return matches!(ty, "mood" | "weight").then(|| vec![(String::new(), of_enum(ty))]),
                    None if name != "t" => return None,
                    None => {}
                }
                let own = [
                    ("ia", base(1007)),
                    ("ba", base(1016)),
                    ("ta", base(1009)),
                    ("ra", base(3905)),
                    ("i", base(23)),
                    ("n", base(25)),
                    ("m", of_enum("mood")),
                    ("ma", array(of_enum("mood"))),
                    ("w", of_enum("weight")),
                ];
                Some(own.into_iter().map(|(column, ty)| (column.to_string(), ty)).collect())
            };
            enum_order::refusal_of(sql, &table).map(|(code, message)| format!("{code} {message}"))
        };
        for (sql, expected) in [
            ("SELECT ia = ta FROM t", "42883 operator does not exist: integer[] = text[]"),
            ("SELECT 1 FROM t WHERE i = 1 AND ia <> ba", "42883 operator does not exist: integer[] <> bigint[]"),
            ("SELECT ia IS DISTINCT FROM i FROM t", "42883 operator does not exist: integer[] = integer"),
            ("SELECT ia && ta FROM t", "42883 operator does not exist: integer[] && text[]"),
            ("SELECT n = 'x' OR ia || n = '{1}' FROM t", "42883 operator does not exist: integer[] || text"),
            ("SELECT nullif(ia, ta) FROM t", "42883 operator does not exist: integer[] = text[]"),
            ("SELECT array_cat(ia, ta) FROM t", "42883 function array_cat(integer[], text[]) does not exist"),
            ("SELECT m = n FROM t", "42883 operator does not exist: mood = text"),
            ("SELECT m BETWEEN 'ok' AND n FROM t", "42883 operator does not exist: mood <= text"),
            ("SELECT m = w FROM t", "42883 operator does not exist: mood = weight"),
            ("SELECT m = 'heavy'::weight FROM t", "42883 operator does not exist: mood = weight"),
            ("SELECT (m, i) = (n, 1) FROM t", "42883 operator does not exist: mood = text"),
            ("SELECT (m, i) IN (SELECT n, i FROM t) FROM t", "42883 operator does not exist: mood = text"),
            ("SELECT n = ANY (ma) FROM t", "42883 operator does not exist: text = mood"),
            ("SELECT ma FROM t UNION SELECT ta FROM t", "42846 UNION could not convert type text[] to mood[]"),
            ("SELECT m FROM t EXCEPT SELECT n FROM t", "42804 EXCEPT types mood and text cannot be matched"),
            ("SELECT CASE WHEN true THEN ma ELSE ta END FROM t", "42846 CASE/WHEN could not convert type mood[] to text[]"),
            ("SELECT coalesce(ia, i) FROM t", "42804 COALESCE types integer[] and integer cannot be matched"),
            ("VALUES (ARRAY[1]), (ARRAY['a'])", "42846 VALUES could not convert type text[] to integer[]"),
            ("SELECT ARRAY['10:00'::time, '1 hour'::interval] FROM t", "42804 ARRAY types time without time zone and interval cannot be matched"),
            ("SELECT ARRAY['2020-01-01'::date, '1 hour'::interval]", "42804 ARRAY types date and interval cannot be matched"),
            ("UPDATE t SET i = 1, m = n WHERE i = 2", "42804 column \"m\" is of type mood but expression is of type text"),
            ("UPDATE t SET ma = '{ok}'::text[]", "42804 column \"ma\" is of type mood[] but expression is of type text[]"),
            ("INSERT INTO t (n, m) VALUES ('a', 'ok'::mood), ('b', 'sad'::text) ON CONFLICT DO NOTHING", "42804 column \"m\" is of type mood but expression is of type text"),
            ("INSERT INTO t (m, n) SELECT w, n FROM t", "42804 column \"m\" is of type mood but expression is of type weight"),
            ("INSERT INTO t (n) VALUES ('a') ON CONFLICT (n) DO UPDATE SET ma = excluded.ta", "42804 column \"ma\" is of type mood[] but expression is of type text[]"),
            ("SELECT ARRAY[ARRAY[1], ARRAY['x']]", "42846 ARRAY could not convert type text[] to integer[]"),
            ("SELECT ARRAY[ARRAY[1], ARRAY['x']]::text", "42846 ARRAY could not convert type text[] to integer[]"),
            ("SELECT f(ARRAY[ARRAY[1], ARRAY['x']])::int[]", "42846 ARRAY could not convert type text[] to integer[]"),
        ] {
            assert_eq!(refused(sql).as_deref(), Some(expected), "{sql}");
        }
        for sql in [
            "SELECT ia = '{1}', ia = NULL, ia = $1, ia = ARRAY[1], ba = ARRAY[1]::bigint[], ia = f(ta) FROM t",
            "SELECT ia || ba, ia || 1, 1.5 || ia, ta || 'x', ta || n, ia || NULL, ma || 'ok'::mood, m || n FROM t",
            "SELECT ia || ba || ARRAY[2] = '{1}', ia || i + 1 FROM t",
            "SELECT coalesce(ia, ba), array_append(ia, 5::bigint), array_position(ba, i), array_append(ta, $1) FROM t",
            "SELECT ia FROM t UNION SELECT ba FROM t UNION ALL SELECT '{1}'",
            "SELECT m = 'ok', m IN ('ok', 'sad'), m = ANY (ma), m::text = n, m IS NULL FROM t",
            "SELECT CASE m WHEN 'ok' THEN ma ELSE '{}' END FROM t",
            // Each element of an array that is cast is cast itself.
            "SELECT i = ANY (ARRAY[ARRAY[1], ARRAY['x']]::int[]) FROM t",
            "SELECT (ARRAY[ARRAY[ia], (ARRAY[n])])::int[][], CAST((ARRAY[ARRAY[1], ARRAY['x']]) AS int[]) FROM t",
            // What the engine keeps as an array of text.
            "SELECT ra = ta, ra = ARRAY['[1,2)'::int4range] FROM t",
            "INSERT INTO t (n, m) VALUES ('a', 'ok'::mood), ('b'::text, 'sad') ON CONFLICT DO NOTHING",
            "INSERT INTO t (m, n, ma) SELECT 'ok', m, ma FROM t",
            "UPDATE t SET m = 'ok'::mood, ma[1] = 'ok', n = m, ma = NULL WHERE n = 'a'::text",
            "UPDATE t SET ia = '{1}', m = 'ok' WHERE ia = '{2}'",
        ] {
            assert_eq!(refused(sql), None, "{sql}");
        }
    }

    fn cell(value: &[u8]) -> Vec<u8> {
        let mut frame = vec![9u8];
        frame.extend_from_slice(&(value.len() as i32).to_be_bytes());
        frame.extend_from_slice(value);
        frame
    }

    #[test]
    fn a_binary_value_is_one_of_the_type_told() {
        let written = |oid: i32, value: &[u8]| {
            let mut frame = cell(value);
            write_as(oid, &mut frame, 1, &|ty, name| (name == "items").then_some(if ty == 24 { 78 } else { 77 })).ok().map(|()| frame)
        };
        // A row's version goes out as its lower half.
        assert_eq!(written(28, &((5i64 << 32) + 7).to_be_bytes()), Some(cell(&7u32.to_be_bytes())));
        assert_eq!(written(2205, b"items"), Some(cell(&77u32.to_be_bytes())));
        assert_eq!(written(2205, b"nosuch"), None);
        assert_eq!(written(24, b"items"), Some(cell(&78u32.to_be_bytes())));
        assert_eq!(written(24, b"-"), Some(cell(&0u32.to_be_bytes())));
        assert_eq!(written(4096, b"nosuch"), None);
        assert_eq!(written(4089, b"public"), Some(cell(&2200u32.to_be_bytes())));
        let text = |ty: i32, value: &str| {
            let mut frame = cell(value.as_bytes());
            write_oid_text(ty, &mut frame, 1).map(|()| String::from_utf8_lossy(&frame[5..]).into_owned())
        };
        assert_eq!(text(26, "4294967295").as_deref(), Ok("4294967295"));
        assert_eq!(text(26, "-3").as_deref(), Ok("4294967293"));
        assert_eq!(text(26, "4294967296"), Err(("22003", "OID out of range".to_string())));
        assert_eq!(text(28, "1798113764577148").as_deref(), Ok("4231270268"));
        assert_eq!(written(26, &1259i64.to_be_bytes()), Some(cell(&1259u32.to_be_bytes())));
        assert_eq!(written(26, &4_294_967_295i64.to_be_bytes()), Some(cell(&u32::MAX.to_be_bytes())));
        assert_eq!(written(26, &(-1i64).to_be_bytes()), Some(cell(&u32::MAX.to_be_bytes())));
        assert_eq!(written(26, &4_294_967_296i64.to_be_bytes()), None);
        assert_eq!(written(18, b""), Some(cell(&[0])));
        assert_eq!(written(18, b"r"), Some(cell(b"r")));
        assert_eq!(written(18, b"\\303"), Some(cell(&[0o303])));
        // The name a parameter's cast gives.
        assert_eq!(enum_order::wire_columns("SELECT $1::oid", &|_| None).map(|found| found.2), Some(vec![Some("oid")]));
        assert_eq!(written(19, b"abc"), Some(cell(b"abc")));
        let array = |element: i32, values: &[Option<&[u8]>]| {
            let mut out = Vec::new();
            for n in [1, 1, element, values.len() as i32, 1] {
                out.extend_from_slice(&n.to_be_bytes());
            }
            for value in values {
                out.extend_from_slice(&value.map_or(-1, |v| v.len() as i32).to_be_bytes());
                out.extend_from_slice(value.unwrap_or_default());
            }
            out
        };
        let (long, short) = (23i64.to_be_bytes(), 23u32.to_be_bytes());
        assert_eq!(written(1028, &array(20, &[Some(&long), None])), Some(cell(&array(26, &[Some(&short), None]))));
        assert_eq!(written(2210, &array(25, &[Some(b"items"), None])), Some(cell(&array(2205, &[Some(&77u32.to_be_bytes()), None]))));
        assert_eq!(written(1008, &array(25, &[Some(b"items")])), Some(cell(&array(24, &[Some(&78u32.to_be_bytes())]))));
        assert_eq!(written(1003, &array(25, &[Some(b"ab")])), Some(cell(&array(19, &[Some(b"ab")]))));
        // A NULL stays one.
        let mut null = vec![0xFF; 4];
        assert!(write_as(26, &mut null, 0, &|_, _| None).is_ok() && null == [0xFF; 4]);
    }
}
