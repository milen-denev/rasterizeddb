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
const BPCHAR: i32 = 1042;
const VARCHAR: i32 = 1043;
const NUMERIC: i32 = 1700;

/// The array types that matter here, each with its element's.
const ARRAYS: &[(i32, i32)] = &[
    (1002, CHAR),
    (1003, NAME),
    (1016, INT8),
    (1005, INT2),
    (1007, INT4),
    (1009, TEXT),
    (1028, OID),
    (1014, BPCHAR),
    (1015, VARCHAR),
    (1231, NUMERIC),
    (199, JSON),
];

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
        _ => ARRAYS.iter().find(|(_, element)| *element == oid).map(|(array, _)| (*array, typmod)),
    }
}

/// `ty` without its modifier.
fn bare(ty: usize) -> usize {
    if ty == UNKNOWN { ty } else { ty & ARRAY | (ty as u64 & 0xFFFF_FFFF) as usize }
}

fn oid(ty: usize) -> i32 {
    (ty as u64 & 0xFFFF_FFFF) as i32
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
        return Some(bare(if a == UNKNOWN { b } else { a }));
    }
    if bare(a) == bare(b) {
        return Some(bare(a));
    }
    if (a | b) & ARRAY != 0 {
        return None;
    }
    let whole = |ty: i32| [INT2, INT4, INT8, NUMERIC].iter().position(|t| *t == ty);
    match (oid(a), oid(b)) {
        (TEXT | VARCHAR | BPCHAR, TEXT | VARCHAR | BPCHAR) => Some(bare(a)),
        (NAME, TEXT) | (TEXT, NAME) => typed(TEXT, -1),
        (OID, INT2 | INT4 | INT8) | (INT2 | INT4 | INT8, OID) => typed(OID, -1),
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
        _ => None,
    }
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
        "oid" => typed(OID, -1),
        "text" => typed(TEXT, -1),
        "varchar" => typed(VARCHAR, length()?),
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
        _ => typed(UNSIZED.iter().find(|(known, _)| *known == name)?.1, -1),
    }
}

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

fn shown(ty: usize) -> Option<String> {
    if ty == UNKNOWN {
        return Some("unknown".to_string());
    }
    let name = catalog_model::format_type(i64::from(oid(ty & !ARRAY)), None)?;
    Some(if ty & ARRAY != 0 { format!("{name}[]") } else { name })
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
    let boolean = is(a, BOOL) != is(b, BOOL) && a != UNKNOWN && b != UNKNOWN;
    if !boolean && !is(a, JSON) && !is(b, JSON) {
        return None;
    }
    Some(format!("operator does not exist: {} {op} {}", shown(a)?, shown(b)?))
}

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
    enum_order::refusal_of(spaced.as_deref().unwrap_or(sql), &|name| relation(database, real(name).as_deref().unwrap_or(name)))
}

/// The cheap test before [`refusal`]: a word that makes such a value, or the
/// name of a column that holds one.
fn may_be_refused(database: &Database, sql: &str, real: &dyn Fn(&str) -> Option<String>) -> bool {
    let has = |word: &str| contains_ignore_ascii_case(sql, word.as_bytes());
    let head = crate::core::sql_scan::after_leading_comments(sql).trim_start();
    let extreme = has("max") || has("min");
    if !sql.contains(['=', '<', '>'])
        && !extreme
        && !["distinct", "case", "between", "nullif", "order", "group", "union", " in"].into_iter().any(has)
    {
        return false;
    }
    // The rows of an `INSERT` compare nothing.
    if crate::core::sql_scan::starts_with_keyword(head, "INSERT") && !has("select") && !has("conflict") {
        return false;
    }
    if has("true") || has("false") || has("json") || (extreme && (has("::") || has("cast"))) {
        return true;
    }
    super::lock_set::relation_references(sql).iter().any(|r| {
        let relation = database.relation(real(&r.name).as_deref().unwrap_or(&r.name));
        relation.is_some_and(|relation| {
            relation.schema().fields.iter().any(|f| {
                let oid = f.db_type.pg_oid() as i32;
                !f.is_deleted && (f.json_text || oid == 199 || NO_EXTREME.contains(&oid)) && has(&f.name)
            })
        })
    })
}

/// The type a call of `name` with arguments of `types` gives.
pub(crate) fn of_call(name: &str, types: &[Option<usize>]) -> Option<usize> {
    let argument = |k: usize| types.get(k).copied().flatten();
    let array = |k: usize| argument(k).filter(|ty| ty & ARRAY != 0).map(bare);
    match name {
        "coalesce" | "greatest" | "least" => common(types.iter().copied()),
        // Compared as text, a `varchar` is one.
        "nullif" => argument(0).filter(|ty| *ty != UNKNOWN && oid(*ty) != VARCHAR),
        "max" | "min" => argument(0).filter(|ty| *ty & ARRAY == 0 && matches!(oid(*ty), OID | BPCHAR)).map(bare),
        "first_value" | "last_value" | "nth_value" | "any_value" => argument(0).map(bare),
        "lag" | "lead" if types.len() == 3 => common([argument(0), argument(2)]).map(bare),
        "lag" | "lead" => argument(0).map(bare),
        "array_agg" => array_of(argument(0).map(bare)),
        "array_append" | "array_cat" | "array_remove" | "array_replace" | "trim_array" | "array_reverse" | "array_sort"
        | "array_shuffle" | "array_sample" => array(0),
        "array_prepend" => array(1),
        "unnest" => element(argument(0)),
        "current_user" | "current_role" | "session_user" | "current_catalog" | "current_schema" | "current_database"
        | "pg_get_userbyid" | "pg_client_encoding" | "getdatabaseencoding" | "pg_encoding_to_char" => typed(NAME, -1),
        "current_schemas" => array_of(typed(NAME, -1)),
        "pg_my_temp_schema" | "pg_relation_filenode" => typed(OID, -1),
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
        b"current_", b"_user", b"userbyid", b"encoding", b"select ", b"select(",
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
    let kept = || KEEP.iter().any(|word| contains_ignore_ascii_case(rest, word));
    (open(&[25, 1009, 1042, 1231, 1700]) && ((origins.is_none() && (has(b"from") || has(b"user"))) || kept()))
        || (open(&[20, 23, 1007, 1016]) && (has(b"oid") || has(b"pg_") || !views::names_no_view(database, sql)))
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

/// `ty` as what a value the engine has as `own` is described with; `None`
/// when it says nothing more, or is another kind of value.
fn accepted(own: &DbType, ty: (i32, i32)) -> Option<(i32, i32)> {
    let stands = match (own.pg_oid(), ty.0) {
        (25, CHAR | NAME | BPCHAR | VARCHAR) | (20 | 23, OID) => *own != DbType::U8,
        (1009, 1002 | 1003 | 1014 | 1015) | (1007 | 1016, 1028) => true,
        (1042, BPCHAR) | (1700, NUMERIC) | (1231, 1231) => ty.1 != own.pg_typmod(),
        _ => false,
    };
    stands.then_some(ty)
}

/// The length a type is described with; `own` is the engine's.
pub(crate) fn size(oid: i32, own: &DbType) -> i16 {
    match oid {
        CHAR => 1,
        NAME => 64,
        OID => 4,
        _ => own.pg_type_size(),
    }
}

/// What a statement's text gives, by the text: what a schema made of it lasts
/// until the schema changes.
type Found = Option<StdArc<(Columns, bool)>>;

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
                Some((read, _)) if read.len() == view.columns.len() => {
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

/// The columns of the table or the catalogue relation `name`, which has its
/// schema in front only when that is `information_schema`.
fn relation(database: &Database, name: &str) -> Option<Columns> {
    // The one is the other here (`sql_scan::keyword_spellings`).
    let name = if name == "pg_stat_all_tables" { "pg_stat_user_tables" } else { name };
    let bare_name = name.strip_prefix("information_schema.");
    if bare_name.is_some() || catalog_views::is_catalog_view(name) {
        let built = catalog_views::columns_of(bare_name.unwrap_or(name))?;
        let of = |column: &str, own: &DbType| {
            let (oid, typmod) = catalogue::type_of(name, column).unwrap_or((own.pg_oid() as i32, -1));
            typed(oid, typmod)
        };
        return Some(built.iter().map(|(column, own)| (column.to_string(), of(column, own))).collect());
    }
    if let Some(columns) = catalogue::of_session(name) {
        return Some(columns.into_iter().map(|(column, ty)| (column.to_string(), ty.and_then(|(oid, typmod)| typed(oid, typmod)))).collect());
    }
    let columns = catalog_model::columns_with_modifiers(database, name)?;
    Some(columns.into_iter().map(|(column, oid, typmod)| (column, typed(oid, typmod))).collect())
}

// --- the binary form -------------------------------------------------------

/// Whether a value described as `oid` differs, in the binary form, from what
/// the engine writes for its own type.
pub(crate) fn differs_in_binary(oid: i32) -> bool {
    matches!(oid, CHAR | OID | 1002 | 1003 | 1014 | 1015 | 1028)
}

/// Makes the cell at `at` of `frame`, its length and its value in the binary
/// form of the engine's type, one of the type `oid`. `false` when the value
/// does not fit.
pub(crate) fn write_as(oid: i32, frame: &mut Vec<u8>, at: usize) -> bool {
    let data = at + 4;
    let Some(length) = frame.get(at..data).and_then(|b| b.try_into().ok()).map(i32::from_be_bytes) else { return true };
    // A NULL.
    if length < 0 {
        return true;
    }
    match oid {
        OID if length == 8 => match frame[data..].try_into().ok().and_then(short_oid) {
            Some(short) => {
                frame.truncate(data);
                frame.extend_from_slice(&short);
            }
            None => return false,
        },
        // One byte, a zero for the empty one.
        CHAR => {
            frame.truncate(data + 1);
            if length == 0 {
                frame.push(0);
            }
        }
        1028 if element_oid(frame, data) == Some(INT8) => match short_oids(&frame[data..]) {
            Some(array) => {
                frame.truncate(data);
                frame.extend_from_slice(&array);
            }
            None => return false,
        },
        1002 | 1003 | 1014 | 1015 | 1028 if element_oid(frame, data).is_some() => {
            let element = ARRAYS.iter().find(|(array, _)| *array == oid).map_or(TEXT, |(_, element)| *element);
            frame[data + 8..data + 12].copy_from_slice(&element.to_be_bytes());
        }
        _ => {}
    }
    let length = i32::try_from(frame.len() - data).unwrap_or(i32::MAX);
    frame[at..data].copy_from_slice(&length.to_be_bytes());
    true
}

/// An `int8` as the four bytes of an `oid`; one below zero is what it is in
/// PostgreSQL's cast, counted from the top.
fn short_oid(value: [u8; 8]) -> Option<[u8; 4]> {
    let value = i64::from_be_bytes(value);
    let short = u32::try_from(value).ok().or_else(|| i32::try_from(value).ok().map(|v| v as u32))?;
    Some(short.to_be_bytes())
}

/// The element type the array at `data` says it has.
fn element_oid(frame: &[u8], data: usize) -> Option<i32> {
    Some(i32::from_be_bytes(frame.get(data + 8..data + 12)?.try_into().ok()?))
}

/// The binary form of an `int8[]` as that of an `oid[]`: the dimensions, then
/// each element with its length, four bytes instead of eight.
fn short_oids(array: &[u8]) -> Option<Vec<u8>> {
    let dimensions = usize::try_from(i32::from_be_bytes(array.get(..4)?.try_into().ok()?)).ok()?;
    let mut at = 12 + dimensions.checked_mul(8)?;
    let mut out = array.get(..at)?.to_vec();
    out[8..12].copy_from_slice(&OID.to_be_bytes());
    while at < array.len() {
        let length: [u8; 4] = array.get(at..at + 4)?.try_into().ok()?;
        at += 4;
        if i32::from_be_bytes(length) < 0 {
            out.extend_from_slice(&length);
            continue;
        }
        out.extend_from_slice(&4i32.to_be_bytes());
        out.extend_from_slice(&short_oid(array.get(at..at + 8)?.try_into().ok()?)?);
        at += 8;
    }
    Some(out)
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
        let Some((columns, _)) = enum_order::wire_columns(sql, &table) else { return "unread".to_string() };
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
            ("SELECT nullif(v, 'x'), nullif(n, 1), nullif(o, 0), max(o), max(v), max(n) FROM t", "- 1700:524295 26 26 - -"),
            ("SELECT CASE WHEN true THEN v END, CASE WHEN true THEN v ELSE v END, CASE WHEN true THEN v ELSE m END FROM t", "1043 1043:11 25"),
            ("SELECT CASE k WHEN 'r' THEN 'table' ELSE 'x' END, CASE WHEN true THEN o ELSE NULL END FROM t", "25 26"),
            ("SELECT array_agg(o), array_agg(DISTINCT v ORDER BY v), ARRAY[a], ARRAY(SELECT v FROM t), os[1], os[1:2] FROM t", "1028 1015 1003 1015:11 26 1028"),
            ("SELECT x FROM t, unnest(t.os) AS x", "26"),
            ("SELECT 5::oid, 'a'::name, 'a'::\"char\", '1.5'::numeric(5,2), 'a'::varchar(3), CAST('a' AS character varying(4)), 'a'::char, '{1}'::oid[]", "26 19 18 1700:327686 1043:7 1043:8 1042:5 1028"),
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
            write_as(oid, &mut frame, 1).then_some(frame)
        };
        assert_eq!(written(26, &1259i64.to_be_bytes()), Some(cell(&1259u32.to_be_bytes())));
        assert_eq!(written(26, &4_294_967_295i64.to_be_bytes()), Some(cell(&u32::MAX.to_be_bytes())));
        assert_eq!(written(26, &(-1i64).to_be_bytes()), Some(cell(&u32::MAX.to_be_bytes())));
        assert_eq!(written(26, &4_294_967_296i64.to_be_bytes()), None);
        assert_eq!(written(18, b""), Some(cell(&[0])));
        assert_eq!(written(18, b"r"), Some(cell(b"r")));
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
        assert_eq!(written(1003, &array(25, &[Some(b"ab")])), Some(cell(&array(19, &[Some(b"ab")]))));
        // A NULL stays one.
        let mut null = vec![0xFF; 4];
        assert!(write_as(26, &mut null, 0) && null == [0xFF; 4]);
    }
}
