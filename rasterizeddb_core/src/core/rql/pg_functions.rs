//! PostgreSQL's everyday scalar functions: text, numbers, dates, encodings,
//! JSON builders and one-dimensional arrays.
//!
//! Each was "function '…' is not supported yet", though `left`, `substring`,
//! `trim`, `concat`, `floor`, `to_char` and `json_build_object` are in most
//! applications' queries. Every answer is PostgreSQL 17's
//! (`.claude/reviews/fn/p3.sql`). A function whose exact PostgreSQL answer
//! this engine cannot give is refused rather than approximated:
//! `exp`/`ln`/`log`/`power` over NUMERIC (PostgreSQL computes those to its
//! own scale rules in arbitrary precision), and `regexp_replace` with a
//! pattern whose match boundaries the translated regex may place elsewhere
//! (`pg_regex`).
//!
//! Strict as PostgreSQL's: a NULL argument makes the result NULL, except
//! for the functions PostgreSQL defines otherwise (`concat`, `concat_ws`,
//! `format`, the JSON builders, `num_nulls`).

use crate::core::db_type::DbType;
use crate::core::rql::expr::{Expr, Value};
use crate::core::rql::pg_numeric::{self as pgn, PgNum};
use crate::core::rql::wide_numeric::{AnyNum, WideNum};

pub mod more;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum PgFunc {
    /// One a table describes: its index in [`more::MORE`].
    More(u16),
    /// `ARRAY[e, …]`, the array constructor (`expr::parse` reads it; no
    /// function of this name can be called).
    ArrayCtor,
    /// `a[i]` (`expr::parse` reads it): its arguments are the array, the
    /// index, and the element type's byte code as a one-byte string (empty
    /// for text), fixed when it was parsed so the value is of the type the
    /// statement was described with.
    ArraySubscript,
    /// `a[lo:hi]`, either bound NULL when it was left out.
    ArraySlice,
    /// `x::T[]` / `CAST(x AS T[])` (`expr::parse` reads it): the value and
    /// the element type's byte code as a one-byte string (empty for text),
    /// as [`ArraySubscript`](Self::ArraySubscript) carries it. The value's
    /// text is read as an array literal (an array's own text when it is one)
    /// and each element as the element type reads it, as a typed column
    /// holds them.
    ArrayCast,
    /// `a & b`, `a | b`, `a # b`, `a << n`, `a >> n` and `~a` (`expr::parse`
    /// reads them): over integers, as the wider operand's type (a shift as
    /// its left operand's), and over bit strings of one length, as `bit`.
    BitAnd,
    BitOr,
    BitXor,
    ShiftLeft,
    ShiftRight,
    BitNot,
    /// `@>`, `<@`, `&&`, `?`, `?|`, `?&`, `<<=`, `>>=` over the values a row
    /// computes (`expr::parse`): the left, the right and the symbol, answered
    /// by `pg_ops::evaluate` as a `WHERE` between a column and a value is.
    StructOp,
    /// `x op ANY (array)` / `ALL`, over an array the row computes: the
    /// value, the array, the operator and `ANY` or `ALL`, as text
    /// (`expr::quantified_condition`). TRUE, FALSE, or NULL when no element
    /// decided it and one was unknown, as PostgreSQL's quantifiers are.
    QuantifiedCmp,
    Left,
    Right,
    Substr,
    Strpos,
    Reverse,
    Repeat,
    Concat,
    ConcatWs,
    SplitPart,
    SubstringIndex,
    Translate,
    Ascii,
    Chr,
    StartsWith,
    /// `pg_input_is_valid(text, type)`: whether the text reads as a value
    /// of the type, as a cast to it would (PostgreSQL 16): what T-SQL's
    /// `TRY_CAST` is translated over.
    PgInputIsValid,
    /// `__rdb_t7_digit(t)`: how many 100 ns a time value's text lies from
    /// the microsecond the engine reads it as (-5 to 5): its seven-digit
    /// fraction less ten times the engine's six, rounded half to even
    /// (`.0429169` is `.042917` less 1). The column keeps the engine's
    /// value, so every comparison that ignores the digit still reads it as
    /// before; [`TickText`](Self::TickText) puts them back together.
    TickDigit,
    MysqlNumber,
    RdbRegclass,
    RdbRegtype,
    /// `__rdb_t7_text(t, d)`: the time `t` moved `d` 100 ns, as text with
    /// seven fractional digits.
    TickText,
    /// `__rdb_t7_floor(t, d)`: the time `t` moved `d` 100 ns, cut to the
    /// microsecond: what everything at a microsecond or coarser reads
    /// (`23:59:59.9999996` is held as the next day's `00:00:00` less 4;
    /// its day is this one).
    TickFloor,
    Initcap,
    Md5,
    ToHex,
    /// `rdb_route_block(type, value)`: the level-0 block route_v1 gives
    /// `value` as a key of column type `type`, the unit a shard map assigns.
    RdbRouteBlock,
    /// `rdb_route_point(type, value)`: the same value's level-0 point,
    /// `0x…` hex (a point may pass `int8`'s range).
    RdbRoutePoint,
    /// `rdb_shard_of(type, value)`: the shard the served cluster map gives
    /// `value`'s block; NULL on a node that is not a shard.
    RdbShardOf,
    QuoteLiteral,
    Format,
    RegexpReplace,
    Ceil,
    Floor,
    Sign,
    Power,
    Sqrt,
    Cbrt,
    Exp,
    Ln,
    Log,
    Log10,
    Pi,
    Degrees,
    Radians,
    Random,
    Div,
    Gcd,
    WidthBucket,
    Factorial,
    JustifyHours,
    JustifyDays,
    JustifyInterval,
    Lcm,
    MakeDate,
    MakeTimestamp,
    ToTimestamp,
    /// `tsvector_to_array(v)`: its lexemes, sorted.
    TsVectorToArray,
    /// `setweight(v, 'A')`: the vector, every position of that class.
    SetWeight,
    /// `host(inet)`: the address as text, without its netmask.
    Host,
    /// `abbrev(inet)`: the address as it is displayed.
    Abbrev,
    ToDate,
    ToChar,
    Age,
    Encode,
    Decode,
    JsonBuildObject,
    JsonBuildArray,
    ToJson,
    /// `json_build_object`, `json_build_array`, `to_json`: the `json`
    /// builders, whose result is text in PostgreSQL's layout (`{"k" : v}`,
    /// arguments in order) rather than a stored document.
    JsonBuildObjectText,
    JsonBuildArrayText,
    ToJsonText,
    JsonbArrayLength,
    NumNonnulls,
    NumNulls,
    StringToArray,
    ArrayToString,
    Cardinality,
    /// pgvector's distances over `real[]` values or `'[…]'` text
    /// (`core::vector`): `l2_distance` (`<->`), `cosine_distance` (`<=>`),
    /// `inner_product`, `vector_negative_inner_product` (`<#>`),
    /// `l1_distance` (`<+>`); and `vector_dims`, `vector_norm`.
    L2Distance,
    CosineDistance,
    InnerProduct,
    NegativeInnerProduct,
    L1Distance,
    VectorDims,
    VectorNorm,
    /// `vector_knn_candidate(column, '[…]', 'k')`: true of every row. What
    /// `rql::vector_sql` adds to a nearest-neighbour query for an
    /// approximate index to answer with candidates (`index::gin`).
    Knn,
    /// What a `search_text` statement is rewritten into (`search::eval`):
    /// the companions' values, and the row functions of `search(...)`.
    SearchTerms,
    SearchTermsSimple,
    SearchVector,
    SearchVectorLater,
    SearchStore,
    SearchMatch,
    SearchScore,
    SearchHighlight,
    SearchSnippet,
    /// `array_append(a, e)`, `array_prepend(e, a)`, `array_cat(a, b)`: one
    /// dimension, as `||` concatenates (`value_codec::array_cat`). Not
    /// strict: a NULL array is the empty one.
    ArrayAppend,
    ArrayPrepend,
    ArrayCat,
    /// `ts AT TIME ZONE zone` over a `timestamptz` (or a date, cast to
    /// one): the wall-clock `timestamp` in `zone`. Arguments are the zone,
    /// then the value, as PostgreSQL's `timezone(zone, ts)`; `expr::parse`
    /// picks this or [`PgFunc::TimezoneToUtc`] from the value's type.
    TimezoneToLocal,
    /// `ts AT TIME ZONE zone` over a `timestamp`: that wall-clock time in
    /// `zone`, as a `timestamptz`.
    TimezoneToUtc,
    /// `jsonb_set(doc, path, value [, create_missing])`.
    JsonbSet,
    /// `jsonb_strip_nulls(doc)`.
    JsonbStripNulls,
    /// `nextval(regclass)`, `currval(regclass)`, `setval(regclass, n[,
    /// is_called])`, `lastval()`: a sequence's values (`rql::sequence`), for
    /// the database and session a statement's scope names.
    NextVal,
    CurrVal,
    SetVal,
    LastVal,
    /// The catalogue read by oid (`catalog_model`), as `psql` and drivers
    /// call it: `pg_get_userbyid`, `format_type`, `pg_get_indexdef`,
    /// `pg_get_constraintdef`, `pg_get_function_result`,
    /// `pg_get_function_arguments`, `pg_get_expr`, `pg_encoding_to_char`.
    PgGetUserById,
    /// `acldefault(type, owner)`: the grants an object has before any.
    AclDefault,
    FormatType,
    PgGetIndexDef,
    PgGetConstraintDef,
    /// `pg_get_partkeydef(oid)`: a partitioned table's key.
    PgGetPartKeyDef,
    PgGetFunctionResult,
    PgGetFunctionArguments,
    PgGetFunctionIdentityArguments,
    PgGetExpr,
    PgEncodingToChar,
    /// `obj_description`, `col_description`, `shobj_description`: no object
    /// here has a comment, so NULL.
    Description,
    /// `pg_relation_is_publishable(oid)`: whether the oid names a table a
    /// publication can carry (an ordinary or partitioned table).
    RelationIsPublishable,
    /// `pg_relation_is_updatable(oid, triggers)` and
    /// `pg_column_is_updatable(oid, attnum, triggers)`: what can be written
    /// through the relation the oid names.
    RelationIsUpdatable,
    ColumnIsUpdatable,
    /// `oid::regclass` read as text: the relation's name.
    RegclassName,
    /// `x::regtype` over a column: the type's name (`reg_casts`).
    RegtypeName,
    /// `x::regproc` and `x::regprocedure` over a column: the function's.
    RegprocName,
    RegprocedureName,
    /// The oid behind a function's name, where a derived table has the name
    /// alone (`catalog_model::with_oids`).
    RegprocOid,
    /// `x::regoper`, `x::regoperator`, `x::regcollation` and
    /// `x::regdictionary` over a column.
    RegoperName,
    RegoperatorName,
    RegcollationName,
    RegdictionaryName,
    /// A `regrole` or a `regnamespace` that is worked out (`named_types`).
    RegroleName,
    RegnamespaceName,
    /// `x::regtype[]` over a column of oids: an `oidvector`'s, which is text
    /// here, begins at 0.
    RegtypeNames,
    /// `sha224`, `sha256`, `sha384`, `sha512` of a `bytea` (or text's bytes):
    /// the digest as `bytea`.
    Sha1,
    Sha224,
    Sha256,
    Sha384,
    Sha512,
    /// `convert_to(text, encoding)` and `convert_from(bytea, encoding)`, for
    /// UTF8 (and SQL_ASCII, its subset); another encoding is refused rather
    /// than written in the wrong one.
    ConvertTo,
    ConvertFrom,
    Sin,
    Cos,
    Tan,
    Cot,
    Asin,
    Acos,
    Atan,
    Atan2,
    /// `point(x, y)`: the point at those coordinates, as `'(x,y)'::point`.
    Point,
    Sinh,
    Cosh,
    Tanh,
    Asinh,
    Acosh,
    Atanh,
    IsFinite,
    GetByte,
    RegexpCount,
    RegexpSubstr,
    RegexpSplitToArray,
    ArrayPosition,
    ArrayRemove,
    ArrayReplace,
    ArrayUpper,
    ArrayLower,
    ArrayDims,
    TrimArray,
    ArrayFill,
    Scale,
    MinScale,
    TrimScale,
    Overlay,
    JsonbPretty,
    JsonbInsert,
    /// `lower(r)` / `upper(r)` of a range (`expr::parse` routes a range
    /// argument here; a text one is `lower(text)`): the bound, NULL when it
    /// is infinite or the range empty.
    RangeLower,
    RangeUpper,
    /// `isempty`, `lower_inc`, `upper_inc`, `lower_inf`, `upper_inf`.
    RangeIsEmpty,
    RangeLowerInc,
    RangeUpperInc,
    RangeLowerInf,
    RangeUpperInf,
    /// `range_merge(a, b)`: the smallest range holding both.
    RangeMerge,
    /// `int4range(lo, hi [, bounds])` and its kin.
    Int4Range,
    Int8Range,
    NumRange,
    DateRange,
    TsRange,
    TstzRange,
    /// `__rdb_domain_value(value, domain, not_null, check, ok, …)`, a cast
    /// to a domain with constraints (`domains::checked_cast`): the value,
    /// or the error of the first constraint it violates.
    DomainValue,
    /// The operand of a simple `CASE`, or of an `IN` list, that is another
    /// value at each call (`expr::compared_once`): the construct's number
    /// and the value, computed here and kept for [`PgFunc::KeptAgain`].
    Kept,
    /// The value the [`PgFunc::Kept`] of the same number computed for this
    /// row, and a NULL of its type.
    KeptAgain,
    /// `__rdb_js(shape, source, …)`: a call of a `LANGUAGE javascript`
    /// function (`core::js`), as `functions::inline_calls` writes it.
    JsCall,
    /// `rdb_signal_backend(key, n, pid)` (`rql::session_calls`).
    SignalBackend,
    /// `pg_sleep(seconds)`, `pg_sleep_for(interval)`, `pg_sleep_until(timestamptz)`:
    /// a wait, made by the async caller of a `SELECT` with no `FROM`
    /// (`no_from::NoFrom::wait`) before it evaluates the row. Evaluated
    /// anywhere else it is refused ([`call`]): a synchronous evaluator could
    /// only wait by blocking its runtime worker.
    PgSleep,
    /// `pg_wal_lsn_diff(a, b)`: bytes from `b` to `a`, two `X/Y` positions.
    PgWalLsnDiff,
    /// `pg_tablespace_location(oid)`: the empty string, as PostgreSQL
    /// answers for `pg_default` and `pg_global`, the only tablespaces here.
    PgTablespaceLocation,
    /// `pg_postmaster_start_time()`: when this server process started.
    PgPostmasterStartTime,
    /// `pg_table_size(rel)` and `pg_relation_size(rel)`: the relation's files.
    PgTableSize,
    /// `pg_indexes_size(rel)`: zero. An index here lives in memory or in the
    /// shared index store, not in files of its table's, and
    /// `pg_table_size` already counts every file the table owns.
    PgIndexesSize,
    /// `pg_database_size(db)`: the current database's relations' files.
    PgDatabaseSize,
    PgSleepFor,
    PgSleepUntil,
}

/// The range type a constructor builds.
fn constructed_range(func: PgFunc) -> Option<DbType> {
    Some(match func {
        PgFunc::Int4Range => DbType::INT4RANGE,
        PgFunc::Int8Range => DbType::INT8RANGE,
        PgFunc::NumRange => DbType::NUMRANGE,
        PgFunc::DateRange => DbType::DATERANGE,
        PgFunc::TsRange => DbType::TSRANGE,
        PgFunc::TstzRange => DbType::TSTZRANGE,
        _ => return None,
    })
}

/// Whether a type is one of the built-in range types.
pub fn is_range(db_type: &DbType) -> bool {
    crate::core::pg_types::range_element(db_type).is_some()
}

/// The type `lower`/`upper` of a range type answers: its element, a
/// `tsrange`'s as `timestamp` (no zone).
fn range_bound_type(range: &DbType) -> DbType {
    match range {
        DbType::TSRANGE => DbType::TIMESTAMP,
        other => crate::core::pg_types::range_element(other).unwrap_or(DbType::STRING),
    }
}

/// PostgreSQL's `hash_bytes_extended` (Bob Jenkins' lookup3) over `key`:
/// `hashtextextended`'s value, whose low half with a zero seed is
/// `hashtext`'s, so a key made from a name is the key PostgreSQL makes.
pub(crate) fn hash_bytes(key: &[u8], seed: u64) -> u64 {
    let rot = |x: u32, k: u32| x.rotate_left(k);
    let word = |b: &[u8]| u32::from_le_bytes([b[0], b[1], b[2], b[3]]);
    let mix = |mut a: u32, mut b: u32, mut c: u32| {
        a = a.wrapping_sub(c) ^ rot(c, 4);
        c = c.wrapping_add(b);
        b = b.wrapping_sub(a) ^ rot(a, 6);
        a = a.wrapping_add(c);
        c = c.wrapping_sub(b) ^ rot(b, 8);
        b = b.wrapping_add(a);
        a = a.wrapping_sub(c) ^ rot(c, 16);
        c = c.wrapping_add(b);
        b = b.wrapping_sub(a) ^ rot(a, 19);
        a = a.wrapping_add(c);
        c = c.wrapping_sub(b) ^ rot(b, 4);
        b = b.wrapping_add(a);
        (a, b, c)
    };
    let mut a = 0x9e37_79b9u32.wrapping_add(key.len() as u32).wrapping_add(3_923_095);
    let (mut b, mut c) = (a, a);
    if seed != 0 {
        a = a.wrapping_add((seed >> 32) as u32);
        b = b.wrapping_add(seed as u32);
        (a, b, c) = mix(a, b, c);
    }
    let mut blocks = key.chunks_exact(12);
    for k in &mut blocks {
        (a, b, c) = mix(a.wrapping_add(word(&k[0..4])), b.wrapping_add(word(&k[4..8])), c.wrapping_add(word(&k[8..12])));
    }
    // (The lowest byte of `c` is the length's.)
    for (i, byte) in blocks.remainder().iter().enumerate() {
        let byte = *byte as u32;
        match i {
            0..4 => a = a.wrapping_add(byte << (8 * i)),
            4..8 => b = b.wrapping_add(byte << (8 * (i - 4))),
            _ => c = c.wrapping_add(byte << (8 * (i - 7))),
        }
    }
    c = (c ^ b).wrapping_sub(rot(b, 14));
    a = (a ^ c).wrapping_sub(rot(c, 11));
    b = (b ^ a).wrapping_sub(rot(a, 25));
    c = (c ^ b).wrapping_sub(rot(b, 16));
    a = (a ^ c).wrapping_sub(rot(c, 4));
    b = (b ^ a).wrapping_sub(rot(a, 14));
    c = (c ^ b).wrapping_sub(rot(b, 24));
    ((b as u64) << 32) | c as u64
}

/// Every name [`lookup`] answers, upper case: what routes a call to the
/// evaluator from a select list or a `WHERE` (`expr::is_function`).
pub const NAMES: &[&str] = &[
    "L2_DISTANCE", "COSINE_DISTANCE", "INNER_PRODUCT", "VECTOR_NEGATIVE_INNER_PRODUCT", "L1_DISTANCE", "VECTOR_DIMS",
    "VECTOR_NORM", "L2_NORM", "VECTOR_KNN_CANDIDATE",
    "__RDB_SEARCH_TERMS", "__RDB_SEARCH_TERMS_SIMPLE", "__RDB_SEARCH_VECTOR", "__RDB_SEARCH_VECTOR_LATER", "__RDB_SEARCH_STORE",
    "__RDB_SEARCH_MATCH", "__RDB_SEARCH_SCORE", "__RDB_SEARCH_HIGHLIGHT", "__RDB_SEARCH_SNIPPET",
    "__RDB_JS", "RDB_SIGNAL_BACKEND",
    "LEFT", "RIGHT", "SUBSTR", "SUBSTRING", "STRPOS", "POSITION", "REVERSE", "REPEAT", "CONCAT", "CONCAT_WS",
    "SPLIT_PART", "SUBSTRING_INDEX", "TRANSLATE", "ASCII", "CHR", "STARTS_WITH", "INITCAP", "MD5", "TO_HEX", "RDB_ROUTE_BLOCK", "RDB_ROUTE_POINT", "RDB_SHARD_OF", "QUOTE_LITERAL",
    "FORMAT", "REGEXP_REPLACE", "CEIL", "CEILING", "FLOOR", "SIGN", "POWER", "POW", "SQRT", "CBRT", "EXP", "LN",
    "LOG", "LOG10", "PI", "DEGREES", "RADIANS", "RANDOM", "DIV", "GCD", "LCM", "WIDTH_BUCKET", "FACTORIAL", "JUSTIFY_HOURS", "JUSTIFY_DAYS", "JUSTIFY_INTERVAL", "MAKE_DATE", "MAKE_TIMESTAMP", "HOST", "ABBREV", "TSVECTOR_TO_ARRAY", "SETWEIGHT",
    "TO_TIMESTAMP", "TO_DATE", "TO_CHAR", "AGE", "ENCODE", "DECODE", "JSON_BUILD_OBJECT", "JSONB_BUILD_OBJECT",
    "JSON_BUILD_ARRAY", "JSONB_BUILD_ARRAY", "TO_JSON", "TO_JSONB", "JSONB_ARRAY_LENGTH", "JSON_ARRAY_LENGTH",
    "NUM_NONNULLS", "NUM_NULLS", "STRING_TO_ARRAY", "ARRAY_TO_STRING", "CARDINALITY", "TRIM", "PG_TYPEOF", "PG_INPUT_IS_VALID", "__RDB_T7_DIGIT", "RDB_MYSQL_NUMBER", "RDB_REGCLASS", "RDB_REGTYPE", "__RDB_T7_TEXT", "__RDB_T7_FLOOR",
    "ARRAY_APPEND", "ARRAY_PREPEND", "ARRAY_CAT", "JSONB_SET", "JSONB_STRIP_NULLS", "NEXTVAL", "CURRVAL", "SETVAL",
    "LASTVAL", "PG_GET_USERBYID", "FORMAT_TYPE", "PG_GET_INDEXDEF", "PG_GET_CONSTRAINTDEF", "PG_GET_PARTKEYDEF",
    "PG_GET_FUNCTION_RESULT", "PG_GET_FUNCTION_ARGUMENTS", "PG_GET_FUNCTION_IDENTITY_ARGUMENTS", "PG_GET_EXPR",
    "PG_ENCODING_TO_CHAR", "OBJ_DESCRIPTION", "COL_DESCRIPTION", "SHOBJ_DESCRIPTION", "PG_RELATION_IS_PUBLISHABLE",
    "PG_RELATION_IS_UPDATABLE", "PG_COLUMN_IS_UPDATABLE", "__REGCLASS_NAME", "__REGTYPE_NAME", "__REGPROC_NAME", "__REGPROCEDURE_NAME", "__REGPROC_OID", "__REGOPER_NAME",
    "__REGOPERATOR_NAME", "__REGCOLLATION_NAME", "__REGDICTIONARY_NAME", "__REGROLE_NAME", "__REGNAMESPACE_NAME", "__REGTYPE_NAMES", "PG_GET_STATISTICSOBJDEF_COLUMNS",
    "PG_GET_RULEDEF", "SHA1", "SHA224", "SHA256", "SHA384", "SHA512", "CONVERT_TO", "CONVERT_FROM",
    "SIN", "COS", "TAN", "COT", "ASIN", "ACOS", "ATAN", "ATAN2", "POINT", "SINH", "COSH", "TANH", "ASINH", "ACOSH", "ATANH",
    "ISFINITE", "GET_BYTE", "REGEXP_COUNT", "REGEXP_SUBSTR", "REGEXP_SPLIT_TO_ARRAY", "ARRAY_POSITION",
    "ARRAY_REMOVE", "ARRAY_REPLACE", "ARRAY_UPPER", "ARRAY_LOWER", "ARRAY_DIMS", "TRIM_ARRAY", "ARRAY_FILL",
    "SCALE", "MIN_SCALE", "TRIM_SCALE", "OVERLAY", "JSONB_PRETTY", "JSONB_INSERT",
    "ISEMPTY", "LOWER_INC", "UPPER_INC", "LOWER_INF", "UPPER_INF", "RANGE_MERGE", "INT4RANGE", "INT8RANGE",
    "NUMRANGE", "DATERANGE", "TSRANGE", "TSTZRANGE", "__RDB_DOMAIN_VALUE",
    "PG_SLEEP", "PG_SLEEP_FOR", "PG_SLEEP_UNTIL",
    "PG_WAL_LSN_DIFF", "PG_TABLESPACE_LOCATION", "PG_POSTMASTER_START_TIME",
    "PG_TABLE_SIZE", "PG_RELATION_SIZE", "PG_INDEXES_SIZE", "PG_DATABASE_SIZE",
];

/// `a ~ b`, `a ~* b`, `a !~ b`, `a !~* b` (one, at the top level) as the
/// call it means ([`crate::core::rql::check::REGEXP_OPERATOR`]), for a select list: the expression grammar
/// reads no regular-expression operator, which a `WHERE` rewrites the same
/// way. `None` for text with none, or more than one.
pub fn regex_operator_as_call(text: &str) -> Option<String> {
    let bytes = text.as_bytes();
    let (mut depth, mut i) = (0i32, 0usize);
    let mut found: Option<(usize, usize, bool, bool)> = None;
    while i < bytes.len() {
        if let Some(end) = crate::core::sql_scan::skip_quoted(bytes, i) {
            i = end.max(i + 1);
            continue;
        }
        match bytes[i] {
            b'(' => depth += 1,
            b')' => depth -= 1,
            b'~' | b'!' if depth == 0 => {
                let negated = bytes[i] == b'!';
                let at = if negated { i + 1 } else { i };
                if bytes.get(at) != Some(&b'~') || bytes.get(at + 1) == Some(&b'~') || (at > 0 && bytes[at - 1] == b'~') {
                    i += 1;
                    continue;
                }
                let insensitive = bytes.get(at + 1) == Some(&b'*');
                let end = at + 1 + usize::from(insensitive);
                if found.is_some() {
                    return None;
                }
                found = Some((i, end, negated, insensitive));
                i = end;
                continue;
            }
            _ => {}
        }
        i += 1;
    }
    let (start, end, negated, insensitive) = found?;
    let (lhs, rhs) = (text[..start].trim(), text[end..].trim());
    if lhs.is_empty() || rhs.is_empty() {
        return None;
    }
    let flags = if insensitive { ", 'i'" } else { "" };
    let call = format!("{}({lhs}, {rhs}{flags})", crate::core::rql::check::REGEXP_OPERATOR);
    Some(if negated { format!("NOT {call}") } else { call })
}

/// The function `upper` names with `n` arguments; `None` for a name this
/// module does not know, `Err` with PostgreSQL's 42883 for a known name
/// called with a count it has no form for.
pub fn lookup(upper: &str, n: usize) -> Option<Result<PgFunc, String>> {
    use PgFunc::*;
    let (func, counts): (PgFunc, &[usize]) = match upper {
        "LEFT" => (Left, &[2]),
        "RIGHT" => (Right, &[2]),
        "SUBSTR" | "SUBSTRING" => (Substr, &[2, 3]),
        "STRPOS" => (Strpos, &[2]),
        "REVERSE" => (Reverse, &[1]),
        "REPEAT" => (Repeat, &[2]),
        "CONCAT" => (Concat, &[]),
        "CONCAT_WS" => (ConcatWs, &[]),
        "SPLIT_PART" => (SplitPart, &[3]),
        "SUBSTRING_INDEX" => (SubstringIndex, &[3]),
        "TRANSLATE" => (Translate, &[3]),
        "ASCII" => (Ascii, &[1]),
        "CHR" => (Chr, &[1]),
        "STARTS_WITH" => (StartsWith, &[2]),
        "PG_INPUT_IS_VALID" => (PgInputIsValid, &[2]),
        "__RDB_T7_DIGIT" => (TickDigit, &[1]),
        "RDB_MYSQL_NUMBER" => (MysqlNumber, &[1]),
        "RDB_REGCLASS" => (RdbRegclass, &[1, 2]),
        "RDB_REGTYPE" => (RdbRegtype, &[1]),
        "__RDB_T7_TEXT" => (TickText, &[2]),
        "__RDB_T7_FLOOR" => (TickFloor, &[2]),
        "INITCAP" => (Initcap, &[1]),
        "MD5" => (Md5, &[1]),
        "TO_HEX" => (ToHex, &[1]),
        "RDB_ROUTE_BLOCK" => (RdbRouteBlock, &[2]),
        "RDB_ROUTE_POINT" => (RdbRoutePoint, &[2]),
        "RDB_SHARD_OF" => (RdbShardOf, &[2]),
        "QUOTE_LITERAL" => (QuoteLiteral, &[1]),
        "FORMAT" => (Format, &[]),
        "REGEXP_REPLACE" => (RegexpReplace, &[3, 4]),
        "CEIL" | "CEILING" => (Ceil, &[1]),
        "FLOOR" => (Floor, &[1]),
        "SIGN" => (Sign, &[1]),
        "POWER" | "POW" => (Power, &[2]),
        "SQRT" => (Sqrt, &[1]),
        "CBRT" => (Cbrt, &[1]),
        "SIN" => (Sin, &[1]),
        "COS" => (Cos, &[1]),
        "TAN" => (Tan, &[1]),
        "COT" => (Cot, &[1]),
        "ASIN" => (Asin, &[1]),
        "ACOS" => (Acos, &[1]),
        "ATAN" => (Atan, &[1]),
        "ATAN2" => (Atan2, &[2]),
        "POINT" => (Point, &[2]),
        "SINH" => (Sinh, &[1]),
        "COSH" => (Cosh, &[1]),
        "TANH" => (Tanh, &[1]),
        "ASINH" => (Asinh, &[1]),
        "ACOSH" => (Acosh, &[1]),
        "ATANH" => (Atanh, &[1]),
        "ISFINITE" => (IsFinite, &[1]),
        "GET_BYTE" => (GetByte, &[2]),
        "REGEXP_COUNT" => (RegexpCount, &[2, 3, 4]),
        "REGEXP_SUBSTR" => (RegexpSubstr, &[2, 3, 4, 5, 6]),
        "REGEXP_SPLIT_TO_ARRAY" => (RegexpSplitToArray, &[2, 3]),
        "ARRAY_POSITION" => (ArrayPosition, &[2, 3]),
        "ARRAY_REMOVE" => (ArrayRemove, &[2]),
        "ARRAY_REPLACE" => (ArrayReplace, &[3]),
        "ARRAY_UPPER" => (ArrayUpper, &[2]),
        "ARRAY_LOWER" => (ArrayLower, &[2]),
        "ARRAY_DIMS" => (ArrayDims, &[1]),
        "TRIM_ARRAY" => (TrimArray, &[2]),
        "ARRAY_FILL" => (ArrayFill, &[2, 3]),
        "SCALE" => (Scale, &[1]),
        "MIN_SCALE" => (MinScale, &[1]),
        "TRIM_SCALE" => (TrimScale, &[1]),
        "OVERLAY" => (Overlay, &[3, 4]),
        "JSONB_PRETTY" => (JsonbPretty, &[1]),
        "JSONB_INSERT" => (JsonbInsert, &[3, 4]),
        "EXP" => (Exp, &[1]),
        "LN" => (Ln, &[1]),
        "LOG" => (Log, &[1, 2]),
        "LOG10" => (Log10, &[1]),
        "PI" => (Pi, &[0]),
        "DEGREES" => (Degrees, &[1]),
        "RADIANS" => (Radians, &[1]),
        "RANDOM" => (Random, &[0]),
        "DIV" => (Div, &[2]),
        "GCD" => (Gcd, &[2]),
        "WIDTH_BUCKET" => (WidthBucket, &[4]),
        "FACTORIAL" => (Factorial, &[1]),
        "JUSTIFY_HOURS" => (JustifyHours, &[1]),
        "JUSTIFY_DAYS" => (JustifyDays, &[1]),
        "JUSTIFY_INTERVAL" => (JustifyInterval, &[1]),
        "LCM" => (Lcm, &[2]),
        "MAKE_DATE" => (MakeDate, &[3]),
        "MAKE_TIMESTAMP" => (MakeTimestamp, &[6]),
        "TO_TIMESTAMP" => (ToTimestamp, &[1, 2]),
        "HOST" => (Host, &[1]),
        "TSVECTOR_TO_ARRAY" => (TsVectorToArray, &[1]),
        "SETWEIGHT" => (SetWeight, &[2]),
        "ABBREV" => (Abbrev, &[1]),
        "TO_DATE" => (ToDate, &[2]),
        "TO_CHAR" => (ToChar, &[2]),
        "AGE" => (Age, &[1, 2]),
        "ENCODE" => (Encode, &[2]),
        "DECODE" => (Decode, &[2]),
        "JSONB_BUILD_OBJECT" => (JsonBuildObject, &[]),
        "JSONB_BUILD_ARRAY" => (JsonBuildArray, &[]),
        "TO_JSONB" => (ToJson, &[1]),
        "JSON_BUILD_OBJECT" => (JsonBuildObjectText, &[]),
        "JSON_BUILD_ARRAY" => (JsonBuildArrayText, &[]),
        "TO_JSON" => (ToJsonText, &[1]),
        "JSONB_ARRAY_LENGTH" | "JSON_ARRAY_LENGTH" => (JsonbArrayLength, &[1]),
        "NUM_NONNULLS" => (NumNonnulls, &[]),
        "NUM_NULLS" => (NumNulls, &[]),
        "STRING_TO_ARRAY" => (StringToArray, &[2, 3]),
        "ARRAY_TO_STRING" => (ArrayToString, &[2, 3]),
        "CARDINALITY" => (Cardinality, &[1]),
        "L2_DISTANCE" => (L2Distance, &[2]),
        "COSINE_DISTANCE" => (CosineDistance, &[2]),
        "INNER_PRODUCT" => (InnerProduct, &[2]),
        "VECTOR_NEGATIVE_INNER_PRODUCT" => (NegativeInnerProduct, &[2]),
        "L1_DISTANCE" => (L1Distance, &[2]),
        "VECTOR_DIMS" => (VectorDims, &[1]),
        "VECTOR_NORM" | "L2_NORM" => (VectorNorm, &[1]),
        "VECTOR_KNN_CANDIDATE" => (Knn, &[3, 4]),
        "__RDB_SEARCH_TERMS" => (SearchTerms, &[1]),
        "__RDB_SEARCH_TERMS_SIMPLE" => (SearchTermsSimple, &[1]),
        "__RDB_SEARCH_VECTOR" => (SearchVector, &[1]),
        "__RDB_SEARCH_VECTOR_LATER" => (SearchVectorLater, &[1]),
        "__RDB_SEARCH_STORE" => (SearchStore, &[1]),
        "__RDB_SEARCH_MATCH" => (SearchMatch, &[]),
        "__RDB_SEARCH_SCORE" => (SearchScore, &[]),
        "__RDB_SEARCH_HIGHLIGHT" => (SearchHighlight, &[6]),
        "__RDB_SEARCH_SNIPPET" => (SearchSnippet, &[7]),
        "ARRAY_APPEND" => (ArrayAppend, &[2]),
        "ARRAY_PREPEND" => (ArrayPrepend, &[2]),
        "ARRAY_CAT" => (ArrayCat, &[2]),
        "JSONB_SET" => (JsonbSet, &[3, 4]),
        "JSONB_STRIP_NULLS" => (JsonbStripNulls, &[1]),
        "NEXTVAL" => (NextVal, &[1]),
        "CURRVAL" => (CurrVal, &[1]),
        "SETVAL" => (SetVal, &[2, 3]),
        "LASTVAL" => (LastVal, &[0]),
        "PG_GET_USERBYID" => (PgGetUserById, &[1]),
        "ACLDEFAULT" => (AclDefault, &[2]),
        "FORMAT_TYPE" => (FormatType, &[2]),
        "PG_GET_INDEXDEF" => (PgGetIndexDef, &[1, 3]),
        "PG_GET_CONSTRAINTDEF" => (PgGetConstraintDef, &[1, 2]),
        "PG_GET_PARTKEYDEF" => (PgGetPartKeyDef, &[1]),
        "PG_GET_FUNCTION_RESULT" => (PgGetFunctionResult, &[1]),
        "PG_GET_FUNCTION_ARGUMENTS" => (PgGetFunctionArguments, &[1]),
        "PG_GET_FUNCTION_IDENTITY_ARGUMENTS" => (PgGetFunctionIdentityArguments, &[1]),
        "PG_GET_EXPR" => (PgGetExpr, &[2, 3]),
        "PG_ENCODING_TO_CHAR" => (PgEncodingToChar, &[1]),
        "OBJ_DESCRIPTION" => (Description, &[1, 2]),
        "COL_DESCRIPTION" | "SHOBJ_DESCRIPTION" => (Description, &[2]),
        // No extended statistics or rules exist here.
        "PG_GET_STATISTICSOBJDEF_COLUMNS" => (Description, &[1]),
        "PG_GET_RULEDEF" => (Description, &[1, 2]),
        // Not PostgreSQL's (pgcrypto's digest(x, 'sha1')): SQL Server's
        // HASHBYTES('SHA1', …) is written to it.
        "SHA1" => (Sha1, &[1]),
        "SHA224" => (Sha224, &[1]),
        "SHA256" => (Sha256, &[1]),
        "SHA384" => (Sha384, &[1]),
        "SHA512" => (Sha512, &[1]),
        "CONVERT_TO" => (ConvertTo, &[2]),
        "CONVERT_FROM" => (ConvertFrom, &[2]),
        "PG_RELATION_IS_PUBLISHABLE" => (RelationIsPublishable, &[1]),
        "PG_RELATION_IS_UPDATABLE" => (RelationIsUpdatable, &[2]),
        "PG_COLUMN_IS_UPDATABLE" => (ColumnIsUpdatable, &[3]),
        "__REGCLASS_NAME" => (RegclassName, &[1]),
        "__REGTYPE_NAME" => (RegtypeName, &[1]),
        "__REGPROC_NAME" => (RegprocName, &[1]),
        "__REGPROCEDURE_NAME" => (RegprocedureName, &[1]),
        "__REGPROC_OID" => (RegprocOid, &[1]),
        "__REGOPER_NAME" => (RegoperName, &[1]),
        "__REGOPERATOR_NAME" => (RegoperatorName, &[1]),
        "__REGCOLLATION_NAME" => (RegcollationName, &[1]),
        "__REGDICTIONARY_NAME" => (RegdictionaryName, &[1]),
        "__REGROLE_NAME" => (RegroleName, &[1]),
        "__REGNAMESPACE_NAME" => (RegnamespaceName, &[1]),
        "__REGTYPE_NAMES" => (RegtypeNames, &[1]),
        "ISEMPTY" => (RangeIsEmpty, &[1]),
        "LOWER_INC" => (RangeLowerInc, &[1]),
        "UPPER_INC" => (RangeUpperInc, &[1]),
        "LOWER_INF" => (RangeLowerInf, &[1]),
        "UPPER_INF" => (RangeUpperInf, &[1]),
        "RANGE_MERGE" => (RangeMerge, &[2]),
        "INT4RANGE" => (Int4Range, &[2, 3]),
        "INT8RANGE" => (Int8Range, &[2, 3]),
        "NUMRANGE" => (NumRange, &[2, 3]),
        "DATERANGE" => (DateRange, &[2, 3]),
        "TSRANGE" => (TsRange, &[2, 3]),
        "TSTZRANGE" => (TstzRange, &[2, 3]),
        "__RDB_DOMAIN_VALUE" => (DomainValue, &[]),
        "__RDB_JS" => (JsCall, &[]),
        "RDB_SIGNAL_BACKEND" => (SignalBackend, &[3]),
        "PG_SLEEP" => (PgSleep, &[1]),
        "PG_WAL_LSN_DIFF" => (PgWalLsnDiff, &[2]),
        "PG_TABLESPACE_LOCATION" => (PgTablespaceLocation, &[1]),
        "PG_POSTMASTER_START_TIME" => (PgPostmasterStartTime, &[0]),
        "PG_TABLE_SIZE" => (PgTableSize, &[1]),
        "PG_RELATION_SIZE" => (PgTableSize, &[1, 2]),
        "PG_INDEXES_SIZE" => (PgIndexesSize, &[1]),
        "PG_DATABASE_SIZE" => (PgDatabaseSize, &[1]),
        "PG_SLEEP_FOR" => (PgSleepFor, &[1]),
        "PG_SLEEP_UNTIL" => (PgSleepUntil, &[1]),
        _ => {
            return more::find(upper, n).map(|found| {
                found.map(More).map_err(|()| {
                    format!("function {}({n} arguments) does not exist", upper.to_ascii_lowercase())
                })
            });
        }
    };
    let variadic_ok = match func {
        Concat | Format | NumNonnulls | NumNulls => n >= 1,
        ConcatWs => n >= 2,
        JsonBuildObject | JsonBuildObjectText => n % 2 == 0,
        JsonBuildArray | JsonBuildArrayText => true,
        DomainValue => n >= 3 && (n - 3) % 2 == 0,
        JsCall => n >= 2,
        SearchMatch | SearchScore => n >= 4,
        _ => counts.contains(&n),
    };
    if !variadic_ok {
        // Another form of the name (`random(1, 10)`, `width_bucket(x, array)`).
        if let Some(Ok(found)) = more::find(upper, n) {
            return Some(Ok(More(found)));
        }
        return Some(Err(if matches!(func, JsonBuildObject | JsonBuildObjectText) {
            "argument list must have even number of elements".to_string()
        } else if n == 0 {
            format!("function {}() does not exist", upper.to_ascii_lowercase())
        } else {
            format!("function {}({} arguments) does not exist", upper.to_ascii_lowercase(), n)
        }));
    }
    Some(Ok(func))
}

/// How long a call of the `pg_sleep` family over `arg` waits, as PostgreSQL
/// reads it: seconds (fractions allowed), an interval (a month as thirty
/// days), or an instant (a zone-less text as UTC). A NULL, a negative span or
/// an instant already past waits nothing. `None` for any other function.
pub fn sleep_span(func: PgFunc, arg: &Value) -> Option<Result<std::time::Duration, String>> {
    use std::time::Duration;
    let micros = |m: i128| Duration::from_micros(m.clamp(0, u64::MAX as i128) as u64);
    if arg.is_null() && matches!(func, PgFunc::PgSleep | PgFunc::PgSleepFor | PgFunc::PgSleepUntil) {
        return Some(Ok(Duration::ZERO));
    }
    Some(match func {
        PgFunc::PgSleep => float_of(arg).map(|secs| {
            // NaN and negatives wait nothing; past `Duration`'s range, its end.
            Duration::try_from_secs_f64(if secs > 0.0 { secs } else { 0.0 }).unwrap_or(Duration::MAX)
        }),
        PgFunc::PgSleepFor => match arg {
            Value::Data { bytes, db_type: DbType::INTERVAL } => crate::core::pg_types::decode_interval(bytes)
                .ok_or_else(|| "an interval could not be read".to_string()),
            other => crate::core::pg_types::parse_interval(&text_of(other))
                .ok_or_else(|| format!("invalid input syntax for type interval: \"{}\"", text_of(other))),
        }
        .map(|iv| micros(crate::core::pg_types::interval_sort_key(iv))),
        PgFunc::PgSleepUntil => {
            let at = match arg {
                Value::Data { db_type: DbType::DATE | DbType::DATETIME | DbType::TIMESTAMP, .. } => timestamp_of(arg),
                other => crate::core::value_codec::parse_timestamp_us(&text_of(other))
                    .ok_or_else(|| format!("invalid input syntax for type timestamp with time zone: \"{}\"", text_of(other))),
            };
            at.map(|at| {
                let now = std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .map_or(0, |d| d.as_micros() as i128);
                micros(at as i128 - now)
            })
        }
        _ => return None,
    })
}

/// What a call to `func` over `args` evaluates to, as PostgreSQL types it:
/// `ceil`, `floor`, `sign`, `sqrt` keep NUMERIC and are `double precision`
/// otherwise, `div` is NUMERIC, the text family is text.
pub fn result_type(func: PgFunc, args: &[Expr]) -> DbType {
    use PgFunc::*;
    let first = || args.first().map(crate::core::rql::expr::static_type).unwrap_or(DbType::NULL);
    match func {
        More(index) => {
            let types: Vec<DbType> = args.iter().map(crate::core::rql::expr::static_type).collect();
            more::answers(index, &types)
        }
        Strpos | Ascii | JsonbArrayLength | NumNonnulls | NumNulls | Cardinality | WidthBucket | VectorDims => DbType::I32,
        L2Distance | CosineDistance | InnerProduct | NegativeInnerProduct | L1Distance | VectorNorm => DbType::F64,
        Knn | SearchMatch => DbType::BOOL,
        SearchScore => DbType::F64,
        SearchTerms | SearchTermsSimple => DbType::BYTEA,
        SearchVector | SearchVectorLater | SearchStore => DbType::VECTOR,
        SearchHighlight | SearchSnippet => DbType::STRING,
        Factorial => DbType::DECIMAL,
        StartsWith | PgInputIsValid => DbType::BOOL,
        TickDigit => DbType::I32,
        MysqlNumber => DbType::F64,
        RdbRegclass => DbType::I64,
        RdbRegtype => DbType::STRING,
        TickText => DbType::STRING,
        TickFloor => first(),
        RdbRouteBlock | RdbShardOf => DbType::I64,
        Ceil | Floor | Sign | Sqrt => {
            if first() == DbType::DECIMAL {
                DbType::DECIMAL
            } else {
                DbType::F64
            }
        }
        Power | Exp | Ln | Log | Log10
            if numeric_call_typed(func, &args.iter().map(crate::core::rql::expr::static_type).collect::<Vec<_>>()) =>
        {
            DbType::DECIMAL
        }
        Power | Cbrt | Exp | Ln | Log | Log10 | Pi | Degrees | Radians | Random => DbType::F64,
        Sin | Cos | Tan | Cot | Asin | Acos | Atan | Atan2 | Sinh | Cosh | Tanh | Asinh | Acosh | Atanh => DbType::F64,
        Point => DbType::POINT,
        IsFinite => DbType::BOOL,
        GetByte | RegexpCount | ArrayPosition | ArrayUpper | ArrayLower => DbType::I32,
        RegexpSplitToArray | ArrayRemove | ArrayReplace | TrimArray | ArrayFill => DbType::ARRAY,
        Scale | MinScale | RelationIsUpdatable => DbType::I32,
        TrimScale => DbType::DECIMAL,
        NextVal | CurrVal | SetVal | LastVal => DbType::I64,
        PgGetUserById | FormatType | PgGetIndexDef | PgGetConstraintDef | PgGetPartKeyDef | PgGetFunctionResult
        | PgGetFunctionArguments | PgGetFunctionIdentityArguments | PgGetExpr | PgEncodingToChar | Description | RegclassName | RegtypeName | RegprocName
        | RegprocedureName | RegoperName | RegoperatorName | RegcollationName | RegdictionaryName | RegroleName | RegnamespaceName => DbType::STRING,
        RegtypeNames => DbType::ARRAY,
        RegprocOid => DbType::I64,
        RelationIsPublishable | ColumnIsUpdatable | SignalBackend => DbType::BOOL,
        Sha1 | Sha224 | Sha256 | Sha384 | Sha512 | ConvertTo => DbType::BYTEA,
        ConvertFrom | Host | Abbrev => DbType::STRING,
        TsVectorToArray => DbType::ARRAY,
        SetWeight => DbType::TSVECTOR,
        Div => DbType::DECIMAL,
        Gcd | Lcm => match first() {
            DbType::I64 => DbType::I64,
            DbType::DECIMAL => DbType::DECIMAL,
            _ => DbType::I32,
        },
        MakeDate | ToDate => DbType::DATE,
        MakeTimestamp | ToTimestamp | TimezoneToLocal | TimezoneToUtc => DbType::DATETIME,
        PgWalLsnDiff => DbType::DECIMAL,
        PgTablespaceLocation => DbType::STRING,
        PgPostmasterStartTime => DbType::DATETIME,
        PgTableSize | PgIndexesSize | PgDatabaseSize => DbType::I64,
        Age | JustifyHours | JustifyDays | JustifyInterval => DbType::INTERVAL,
        Decode => DbType::BYTEA,
        JsonBuildObject | JsonBuildArray | ToJson | JsonbSet | JsonbStripNulls | JsonbInsert => DbType::JSONB,
        Overlay if first() == DbType::BYTEA => DbType::BYTEA,
        Substr if first() == DbType::BYTEA => DbType::BYTEA,
        JsonBuildObjectText | JsonBuildArrayText | ToJsonText => DbType::JSONTEXT,
        AclDefault | StringToArray | ArrayCtor | ArraySlice | ArrayCast | ArrayAppend | ArrayPrepend | ArrayCat => DbType::ARRAY,
        BitAnd | BitOr | BitXor | ShiftLeft | ShiftRight | BitNot => bitwise_type(func, args),
        StructOp => DbType::BOOL,
        QuantifiedCmp => DbType::BOOL,
        ArraySubscript => subscript_type(args),
        RangeLower | RangeUpper => range_bound_type(&first()),
        RangeIsEmpty | RangeLowerInc | RangeUpperInc | RangeLowerInf | RangeUpperInf => DbType::BOOL,
        RangeMerge | DomainValue => first(),
        Kept | KeptAgain => args.get(1).map(crate::core::rql::expr::static_type).unwrap_or(DbType::NULL),
        // The shape's first letter: how the result is read (`js::shape`).
        JsCall => match args.first() {
            Some(Expr::Literal { bytes, .. }) => match bytes.first() {
                Some(b'b') => DbType::BOOL,
                Some(b'i') => DbType::I32,
                Some(b'l') => DbType::I64,
                Some(b'd') => DbType::F64,
                _ => DbType::STRING,
            },
            _ => DbType::STRING,
        },
        Int4Range | Int8Range | NumRange | DateRange | TsRange | TstzRange => constructed_range(func).expect("a constructor"),
        _ => DbType::STRING,
    }
}

/// Whether `func` yields an `integer[]` whatever it is given.
pub fn yields_integers(func: PgFunc) -> bool {
    matches!(func, PgFunc::More(index) if more::MORE.get(usize::from(index)).is_some_and(|m| m.name == "ARRAY_POSITIONS"))
}

/// Whether `func` yields `json`, text in PostgreSQL's layout, which travels
/// as text (`expr::yields_json_text`).
pub fn yields_json_text(func: PgFunc) -> bool {
    match func {
        PgFunc::More(index) => more::answers(index, &[]) == DbType::JSONTEXT,
        _ => matches!(func, PgFunc::JsonBuildObjectText | PgFunc::JsonBuildArrayText | PgFunc::ToJsonText),
    }
}

/// Whether `func` yields a `timestamp` (without time zone), which shows no
/// offset: `make_timestamp`. (`to_timestamp` is a `timestamptz`.)
pub fn yields_timestamp(func: PgFunc) -> bool {
    matches!(func, PgFunc::MakeTimestamp | PgFunc::TimezoneToLocal)
}

/// `overlay(s PLACING r FROM from FOR len)`, PostgreSQL's definition:
/// `substring(s, 1, from - 1) || r || substring(s, from + len)`, over
/// characters or bytes. A start before the first unit leaves a negative
/// length for the first part, which is refused as `substring` refuses it.
fn overlay_units<T: Clone>(s: &[T], placing: &[T], from: i64, len: i64) -> Result<Vec<T>, String> {
    if from < 1 {
        return Err("negative substring length not allowed".to_string());
    }
    let resume = i32::try_from(from)
        .ok()
        .zip(i32::try_from(len).ok())
        .and_then(|(f, l)| f.checked_add(l))
        .ok_or("integer out of range")? as i64;
    let head = ((from - 1) as usize).min(s.len());
    let tail = ((resume.max(1) - 1) as usize).min(s.len());
    let mut out = Vec::with_capacity(head + placing.len() + s.len() - tail);
    out.extend_from_slice(&s[..head]);
    out.extend_from_slice(placing);
    out.extend_from_slice(&s[tail..]);
    Ok(out)
}

/// A boolean argument (`create_missing`, `insert_after`): a boolean as it
/// is stored, or text PostgreSQL reads as one (`'yes'`, `'t'`, `'on'`).
fn bool_argument(v: &Value) -> Result<bool, String> {
    match v {
        Value::Data { bytes, db_type: DbType::BOOL } => Ok(bytes.first() == Some(&1)),
        other => {
            let text = text_of(other);
            crate::core::value_codec::parse_bool(&text)
                .ok_or_else(|| format!("invalid input syntax for type boolean: \"{text}\""))
        }
    }
}

/// A `text[]` path argument (`'{a,0}'`, `ARRAY['a','0']`), each element
/// present: a NULL one is refused with PostgreSQL's words.
fn json_path_of(v: &Value) -> Result<Vec<String>, String> {
    match v {
        Value::Data { bytes, db_type: DbType::ARRAY } => {
            array_elements(&crate::core::value_codec::format_array(bytes).ok_or("could not read the path")?)?
        }
        other => array_elements(&text_of(other))?,
    }
    .into_iter()
    .enumerate()
    .map(|(i, e)| e.ok_or_else(|| format!("path element at position {} is null", i + 1)))
    .collect()
}

/// A `jsonb` argument as an encoded document: a document as it is stored,
/// anything else read as `jsonb` input (an unknown literal, `'{"a":1}'`).
fn jsonb_of(v: &Value) -> Result<Vec<u8>, String> {
    match v {
        Value::Data { bytes, db_type: DbType::JSONB } => Ok(bytes.clone()),
        other => crate::core::jsonb::encode_text(&text_of(other)).map_err(|e| format!("invalid input syntax for type json: {e}")),
    }
}

/// A zone `AT TIME ZONE` resolved: a fixed offset east of UTC in seconds,
/// or a tz database zone.
pub(crate) enum Zone {
    Fixed(i64),
    Named(jiff::tz::TimeZone),
}

/// The zone an `AT TIME ZONE` names, as PostgreSQL 17 reads it with its
/// default abbreviation set:
/// - an interval: an offset east of UTC (`INTERVAL '02:00'`); one with
///   months or days is refused, as there;
/// - `UTC`, `GMT`, `UT`, `Z` (any case): UTC;
/// - a POSIX offset, `+02`, `-03:30`, `UTC+3`, `GMT-2`, up to 167 hours:
///   west of UTC for a `+`, as POSIX writes it (`'+02'` is two hours
///   *behind*);
/// - otherwise a tz database name (`Europe/Sofia`, `PST8PDT`), any case.
///
/// A name of letters only is refused (0A000): PostgreSQL reads those as
/// abbreviations first, and an abbreviation is a fixed offset (`CET` is
/// +1 in July, where the zone `CET` is +2; `IST` is Israel's), which the
/// tz database cannot say. "not recognized" is PostgreSQL's 22023.
fn zone_of(v: &Value) -> Result<Zone, String> {
    if let Value::Data { bytes, db_type: DbType::INTERVAL } = v {
        let iv = crate::core::pg_types::decode_interval(bytes).ok_or("could not read the interval time zone")?;
        if iv.infinity().is_some() {
            return Err("interval time zone \"{}\" must be finite".replace("{}", &text_of(v)));
        }
        if iv.months != 0 || iv.days != 0 {
            return Err("interval time zone \"{}\" must not include months or days".replace("{}", &text_of(v)));
        }
        return Ok(Zone::Fixed(iv.micros.div_euclid(1_000_000)));
    }
    let name = text_of(v);
    let name = name.trim();
    let upper = name.to_ascii_uppercase();
    if matches!(upper.as_str(), "UTC" | "GMT" | "UT" | "Z" | "UCT" | "ZULU" | "UNIVERSAL" | "GREENWICH") {
        return Ok(Zone::Fixed(0));
    }
    // `[UTC|GMT|UT]±hh[:mm[:ss]]`, POSIX's sign.
    let body = ["UTC", "GMT", "UT"].iter().find_map(|p| upper.strip_prefix(p)).unwrap_or(&upper);
    if let Some(sign) = body.chars().next().filter(|c| matches!(c, '+' | '-')) {
        let parts: Vec<&str> = body[1..].split(':').collect();
        let field = |i: usize, max: i64| -> Option<i64> {
            match parts.get(i) {
                None => Some(0),
                Some(p) if !p.is_empty() && p.len() <= 3 && p.bytes().all(|b| b.is_ascii_digit()) => {
                    p.parse::<i64>().ok().filter(|n| *n <= max)
                }
                _ => None,
            }
        };
        if parts.len() <= 3 {
            // POSIX allows up to 167 hours (a week less one), as PostgreSQL does.
            if let (Some(h), Some(m), Some(s)) = (field(0, 167), field(1, 59), field(2, 59)) {
                let west = h * 3600 + m * 60 + s;
                return Ok(Zone::Fixed(if sign == '+' { -west } else { west }));
            }
        }
        return Err(format!("time zone \"{name}\" not recognized"));
    }
    if !name.is_empty() && name.bytes().all(|b| b.is_ascii_alphabetic()) {
        return Err(format!(
            "time zone \"{name}\": time zone abbreviations are not supported yet; use a full zone name such as Europe/Berlin, or an offset"
        ));
    }
    jiff::tz::TimeZone::get(name).map(Zone::Named).map_err(|_| format!("time zone \"{name}\" not recognized"))
}

/// `us` (a `timestamptz`, microseconds since the epoch in UTC) as the
/// wall-clock time in `zone`, or the wall-clock `us` (a `timestamp`) in
/// `zone` as the UTC instant. A wall-clock time a transition skipped or
/// repeated is read at the later instant, as PostgreSQL's
/// `DetermineTimeZoneOffset` does: `2024-03-10 02:30` in New York is
/// 07:30 UTC, `2024-11-03 01:30` 06:30 UTC.
pub(crate) fn shift_zone(us: i64, zone: &Zone, to_local: bool) -> Result<i64, String> {
    let out_of_range = || "timestamp out of range".to_string();
    // An infinity is the same one in every zone.
    if crate::core::session_zone::is_infinite(us) {
        return Ok(us);
    }
    match zone {
        Zone::Fixed(east) => {
            let shift = east.checked_mul(1_000_000).ok_or_else(out_of_range)?;
            if to_local { us.checked_add(shift) } else { us.checked_sub(shift) }.ok_or_else(out_of_range)
        }
        Zone::Named(tz) => {
            let at = jiff::Timestamp::from_microsecond(us).map_err(|_| out_of_range())?;
            if to_local {
                let east = i64::from(tz.to_offset(at).seconds());
                us.checked_add(east * 1_000_000).ok_or_else(out_of_range)
            } else {
                let wall = jiff::tz::Offset::UTC.to_datetime(at);
                tz.to_ambiguous_timestamp(wall)
                    .disambiguate(jiff::tz::Disambiguation::Later)
                    .map(|t| t.as_microsecond())
                    .map_err(|_| out_of_range())
            }
        }
    }
}

/// `SUBSTRING(s FROM a FOR b)`, `POSITION(x IN y)`, `TRIM([BOTH | LEADING |
/// TRAILING] [chars] FROM s)` and `TRIM(s)`: the SQL-standard spellings as
/// the plain calls they mean (`substr`, `strpos`, `btrim`/`ltrim`/`rtrim`),
/// `None` when `args` is already a plain argument list.
pub fn standard_syntax(upper: &str, args: &str) -> Option<(String, String)> {
    use crate::core::rql::join::find_keyword;
    match upper {
        "SUBSTRING" => {
            let from = find_keyword(args, "FROM", 0);
            let for_ = find_keyword(args, "FOR", 0);
            if from.is_none() && for_.is_none() {
                return None;
            }
            let end_of_value = [from, for_].into_iter().flatten().min()?;
            let value = args[..end_of_value].trim();
            let start = match from {
                Some(f) => {
                    let end = for_.filter(|p| *p > f).unwrap_or(args.len());
                    args[f + 4..end].trim().to_string()
                }
                None => "1".to_string(),
            };
            Some(match for_ {
                Some(p) => ("SUBSTR".to_string(), format!("{value}, {start}, {}", args[p + 3..].trim())),
                None => ("SUBSTR".to_string(), format!("{value}, {start}")),
            })
        }
        "OVERLAY" => {
            let placing = find_keyword(args, "PLACING", 0)?;
            let from = find_keyword(args, "FROM", placing)?;
            let for_ = find_keyword(args, "FOR", from);
            let start = &args[from + 4..for_.unwrap_or(args.len())];
            let mut plain = format!("{}, {}, {}", args[..placing].trim(), args[placing + 7..from].trim(), start.trim());
            if let Some(p) = for_ {
                plain = format!("{plain}, {}", args[p + 3..].trim());
            }
            Some(("OVERLAY".to_string(), plain))
        }
        "POSITION" => {
            let at = find_keyword(args, "IN", 0)?;
            Some(("STRPOS".to_string(), format!("{}, {}", args[at + 2..].trim(), args[..at].trim())))
        }
        "TRIM" => {
            let mut rest = args.trim();
            let mut func = "BTRIM";
            for (word, name) in [("BOTH", "BTRIM"), ("LEADING", "LTRIM"), ("TRAILING", "RTRIM")] {
                if rest.len() > word.len()
                    && rest.as_bytes()[..word.len()].eq_ignore_ascii_case(word.as_bytes())
                    && !rest.as_bytes()[word.len()].is_ascii_alphanumeric()
                {
                    func = name;
                    rest = rest[word.len()..].trim_start();
                    break;
                }
            }
            Some(match find_keyword(rest, "FROM", 0) {
                Some(at) => {
                    let chars = rest[..at].trim();
                    let value = rest[at + 4..].trim();
                    if chars.is_empty() {
                        (func.to_string(), value.to_string())
                    } else {
                        (func.to_string(), format!("{value}, {chars}"))
                    }
                }
                None => (func.to_string(), rest.to_string()),
            })
        }
        _ => None,
    }
}

fn data(bytes: Vec<u8>, db_type: DbType) -> Value {
    Value::Data { bytes, db_type }
}

/// The integer type PostgreSQL resolves a bitwise operand of `t` to: its
/// own for `smallint`, `integer` and `bigint`, the engine's narrower ones
/// widened, `None` for anything else.
fn bitwise_integer(t: &DbType) -> Option<DbType> {
    match t {
        DbType::I16 | DbType::I32 | DbType::I64 => Some(t.clone()),
        DbType::I8 | DbType::U8 => Some(DbType::I16),
        DbType::U16 => Some(DbType::I32),
        DbType::U32 => Some(DbType::I64),
        _ => None,
    }
}

fn integer_width(t: &DbType) -> u8 {
    match t {
        DbType::I16 => 2,
        DbType::I32 => 4,
        _ => 8,
    }
}

/// A bitwise operator's result type from its operands' static types.
fn bitwise_type(func: PgFunc, args: &[Expr]) -> DbType {
    let types: Vec<DbType> = args.iter().map(crate::core::rql::expr::static_type).collect();
    // `<<` / `>>` between networks: containment; between ranges, position.
    // `&`, `|` and `~` of addresses are of their bits.
    if types.iter().any(|t| matches!(t, DbType::INET | DbType::CIDR)) {
        return if matches!(func, PgFunc::ShiftLeft | PgFunc::ShiftRight) { DbType::BOOL } else { DbType::INET };
    }
    if types.iter().any(is_range) {
        return DbType::BOOL;
    }
    if types.iter().any(|t| matches!(t, DbType::BIT | DbType::VARBIT)) {
        return DbType::BIT;
    }
    let ints: Vec<DbType> = types.iter().filter_map(bitwise_integer).collect();
    match func {
        PgFunc::ShiftLeft | PgFunc::ShiftRight | PgFunc::BitNot => ints.first().cloned().unwrap_or(DbType::I32),
        _ => ints.into_iter().max_by_key(integer_width).unwrap_or(DbType::I32),
    }
}

fn integer_of(v: i64, t: &DbType) -> Value {
    match t {
        DbType::I16 => data((v as i16).to_le_bytes().to_vec(), DbType::I16),
        DbType::I32 => data((v as i32).to_le_bytes().to_vec(), DbType::I32),
        _ => data(v.to_le_bytes().to_vec(), DbType::I64),
    }
}

/// An operand's integer and the type it is read as. An untyped string
/// literal is read as an integer, as PostgreSQL resolves `'5' & 1`.
fn bitwise_operand(v: &Value, op: &str, other: Option<&Value>) -> Result<(i64, DbType), String> {
    let t = v.db_type().cloned().unwrap_or(DbType::NULL);
    if let Some(int) = bitwise_integer(&t) {
        return Ok((crate::core::rql::expr::as_i64(v).ok_or("an integer could not be read")?, int));
    }
    let name = |v: &Value| v.db_type().map_or("unknown", crate::core::value_codec::pg_input_type_name);
    Err(match other {
        Some(o) => format!("operator does not exist: {} {op} {}", name(v), name(o)),
        None => format!("operator does not exist: {op} {}", name(v)),
    })
}

/// A bit string's length and its bits, MSB first.
fn bits_of(bytes: &[u8]) -> Option<(usize, Vec<bool>)> {
    let len = usize::try_from(i32::from_be_bytes(bytes.get(..4)?.try_into().ok()?)).ok()?;
    let packed = bytes.get(4..)?;
    let bits = (0..len).map(|i| packed.get(i / 8).is_some_and(|b| (b >> (7 - i % 8)) & 1 == 1)).collect();
    Some((len, bits))
}

fn bit_value(bits: &[bool]) -> Value {
    let mut out = (bits.len() as i32).to_be_bytes().to_vec();
    out.extend(bits.chunks(8).map(|c| c.iter().enumerate().fold(0u8, |b, (i, &on)| b | (u8::from(on) << (7 - i)))));
    data(out, DbType::BIT)
}

fn is_bit(v: &Value) -> bool {
    matches!(v, Value::Data { db_type: DbType::BIT | DbType::VARBIT, .. })
}

/// The range functions (`range_ops`); `None` for any other function. A
/// constructor's NULL bound is infinite, its NULL flags an error; every
/// other range function is strict, NULL already answered.
fn range_call(func: PgFunc, args: &[Value]) -> Option<Result<Value, String>> {
    use PgFunc::*;
    use crate::core::range_ops;
    if !matches!(
        func,
        RangeLower | RangeUpper | RangeIsEmpty | RangeLowerInc | RangeUpperInc | RangeLowerInf | RangeUpperInf | RangeMerge
    ) && constructed_range(func).is_none()
    {
        return None;
    }
    let range_of = |v: &Value| -> Result<(DbType, Vec<u8>), String> {
        match v {
            Value::Data { bytes, db_type } if is_range(db_type) => Ok((db_type.clone(), bytes.clone())),
            Value::Data { db_type, .. } => Err(format!(
                "function {}({}) does not exist",
                format!("{func:?}").to_ascii_lowercase(),
                crate::core::value_codec::pg_input_type_name(db_type)
            )),
            Value::Null => Err("unexpected NULL".to_string()),
        }
    };
    Some((|| -> Result<Value, String> {
        Ok(match func {
            RangeLower | RangeUpper => {
                let (t, bytes) = range_of(&args[0])?;
                let Some(text) = range_ops::bound_text(&t, &bytes, func == RangeUpper) else {
                    return Ok(Value::Null);
                };
                let bound = range_bound_type(&t);
                let malformed = || "malformed range bound".to_string();
                match bound {
                    DbType::DECIMAL => return Ok(numeric_value(pgn::parse_text(&text).ok_or_else(malformed)?)),
                    DbType::I32 => return Ok(int_value(text.parse::<i32>().map_err(|_| malformed())?.into())),
                    DbType::I64 => {
                        let v = text.parse::<i64>().map_err(|_| malformed())?;
                        return Ok(data(v.to_le_bytes().to_vec(), DbType::I64));
                    }
                    _ => {}
                }
                let bytes = crate::core::value_codec::encode_literal(&bound, &text).ok_or("malformed range bound")?;
                data(bytes, bound)
            }
            RangeIsEmpty | RangeLowerInc | RangeUpperInc | RangeLowerInf | RangeUpperInf => {
                let (t, bytes) = range_of(&args[0])?;
                let name = match func {
                    RangeIsEmpty => "isempty",
                    RangeLowerInc => "lower_inc",
                    RangeUpperInc => "upper_inc",
                    RangeLowerInf => "lower_inf",
                    _ => "upper_inf",
                };
                let answer = range_ops::bound_test(name, &t, &bytes).ok_or("malformed range value")?;
                data(vec![u8::from(answer)], DbType::BOOL)
            }
            RangeMerge => {
                // An untyped literal beside a range is that range type
                // (`range_merge(r, '[40,50)')`).
                let typed = |v: &Value, other: &Value| -> Result<(DbType, Vec<u8>), String> {
                    match (v, other) {
                        (Value::Data { bytes, db_type: DbType::STRING }, Value::Data { db_type: range, .. }) if is_range(range) => {
                            let text = String::from_utf8_lossy(bytes);
                            crate::core::pg_types::parse_range(range, &text)
                                .map(|b| (range.clone(), b))
                                .ok_or_else(|| format!("malformed range literal: \"{text}\""))
                        }
                        _ => range_of(v),
                    }
                };
                let (t, a) = typed(&args[0], &args[1])?;
                let (u, b) = typed(&args[1], &args[0])?;
                if t != u {
                    return Err(format!(
                        "function range_merge({}, {}) does not exist",
                        crate::core::value_codec::pg_input_type_name(&t),
                        crate::core::value_codec::pg_input_type_name(&u)
                    ));
                }
                data(range_ops::set_operation("range_merge", &t, &a, &b)?, t)
            }
            Int4Range | Int8Range | NumRange | DateRange | TsRange | TstzRange => {
                let t = constructed_range(func).expect("a constructor");
                let flags = match args.get(2) {
                    None => "[)".to_string(),
                    Some(Value::Null) => return Err("range constructor flags argument must not be null".to_string()),
                    Some(v) => text_of(v),
                };
                let bound = |v: &Value| (!v.is_null()).then(|| text_of(v));
                let (lo, hi) = (bound(&args[0]), bound(&args[1]));
                data(range_ops::construct(&t, lo.as_deref(), hi.as_deref(), &flags)?, t)
            }
            _ => unreachable!("checked above"),
        })
    })())
}

/// A structural operator (`PgFunc::StructOp`) over its evaluated operands.
fn structural(args: &[Value]) -> Result<Value, String> {
    crate::core::stack_limit::check()?;
    use crate::core::pg_ops::PgOp;
    let symbol = text_of(&args[2]);
    // A range's position against another: `&<`, `&>`, `-|-`.
    if matches!(symbol.as_str(), "&<" | "&>" | "-|-") {
        let (Value::Data { bytes: l, db_type: t }, Value::Data { bytes: r, db_type: u }) = (&args[0], &args[1]) else {
            return Ok(Value::Null);
        };
        // A text operand at the other's range type, as `@>` reads one.
        let encode = |bytes: &Vec<u8>, from: &DbType, to: &DbType| -> Option<Vec<u8>> {
            if from == to {
                return Some(bytes.clone());
            }
            (*from == DbType::STRING).then(|| crate::core::value_codec::encode_literal(to, &String::from_utf8_lossy(bytes))).flatten()
        };
        let name = crate::core::value_codec::pg_input_type_name;
        let missing = || format!("operator does not exist: {} {symbol} {}", name(t), name(u));
        let range = if is_range(t) { t } else { u };
        if !is_range(range) {
            return Err(missing());
        }
        let (Some(l), Some(r)) = (encode(l, t, range), encode(r, u, range)) else {
            return Err(missing());
        };
        let answer = crate::core::range_ops::position(&symbol, range, &l, &r).ok_or("malformed range value")?;
        return Ok(data(vec![u8::from(answer)], DbType::BOOL));
    }
    let op = PgOp::from_symbol(&symbol).ok_or_else(|| format!("operator {symbol} is not supported yet"))?;
    let (Value::Data { bytes: left, db_type: left_type }, Value::Data { bytes: right, db_type: right_type }) = (&args[0], &args[1])
    else {
        return Ok(Value::Null);
    };
    let name = |t: &DbType| crate::core::value_codec::pg_input_type_name(t);
    // `element <@ container` (`3 <@ int4range '[1,5)'`, `point <@ box`) is
    // the container's `@>` of the element.
    if op == PgOp::ContainedBy && !op.applies_to(left_type) && op.applies_to(right_type) {
        let swapped = [args[1].clone(), args[0].clone(), text_value("@>".to_string())];
        return structural(&swapped);
    }
    // An untyped text on the left is read at the right's type, as one on the
    // right is at the left's (`'[1,6)' @> r`, `'{1,2}' && tags`).
    if *left_type == DbType::STRING
        && !op.takes_text_operand()
        && (is_range(right_type) || matches!(right_type, DbType::ARRAY | DbType::INET | DbType::CIDR))
        && op.applies_to(right_type)
    {
        let text = String::from_utf8_lossy(left);
        let Some(bytes) = crate::core::value_codec::encode_literal(right_type, &text) else {
            if matches!(right_type, DbType::INET | DbType::CIDR) {
                return Err(format!("invalid input syntax for type inet: \"{text}\""));
            }
            let kind = if *right_type == DbType::ARRAY { "array" } else { "range" };
            return Err(format!("malformed {kind} literal: \"{text}\""));
        };
        let typed = [Value::Data { bytes, db_type: right_type.clone() }, args[1].clone(), args[2].clone()];
        return structural(&typed);
    }
    if !op.applies_to(left_type) {
        return Err(format!("operator does not exist: {} {symbol} {}", name(left_type), name(right_type)));
    }
    // A key list as an array (`?| ARRAY['a', 'b']`): its text, the form the
    // key reader takes.
    let array_text;
    let (right, right_type): (&[u8], DbType) = if *right_type == DbType::ARRAY && op.takes_text_operand() {
        array_text = crate::core::value_codec::format_array(right).unwrap_or_default().into_bytes();
        (&array_text, DbType::STRING)
    } else {
        (right, right_type.clone())
    };
    // A text right operand at the left's type, as the planner reads one
    // (`doc @> '{"a":1}'` is a document, `tags @> '{gift}'` an array).
    let encoded;
    let (right, right_type): (&[u8], DbType) = match (&right_type, op.takes_text_operand()) {
        (DbType::STRING, false) if *left_type != DbType::STRING => {
            let text = String::from_utf8_lossy(right).into_owned();
            match crate::core::value_codec::encode_literal(left_type, &text) {
                Some(bytes) => {
                    encoded = bytes;
                    (&encoded, left_type.clone())
                }
                None if *left_type == DbType::JSONB => {
                    return Err(format!("invalid input syntax for type json: {}", crate::core::value_codec::quote_sql(&text)));
                }
                None => (right, right_type),
            }
        }
        _ => (right, right_type),
    };
    crate::core::pg_ops::evaluate(op, left_type, left, &right_type, right)
        .map(|v| data(vec![u8::from(v)], DbType::BOOL))
        .ok_or_else(|| format!("operator does not exist: {} {symbol} {}", name(left_type), name(&right_type)))
}

/// `&`, `|`, `#`, `<<`, `>>` and `~` over their evaluated operands.
fn bitwise(func: PgFunc, args: &[Value]) -> Result<Value, String> {
    use PgFunc::*;
    let symbol = match func {
        BitAnd => "&",
        BitOr => "|",
        BitXor => "#",
        ShiftLeft => "<<",
        ShiftRight => ">>",
        _ => "~",
    };
    if func == BitNot {
        if let Value::Data { bytes, .. } = &args[0]
            && is_bit(&args[0])
        {
            let (_, bits) = bits_of(bytes).ok_or("could not read a bit string")?;
            return Ok(bit_value(&bits.iter().map(|b| !b).collect::<Vec<_>>()));
        }
        // An address with each of its bits turned; the netmask stays.
        if let Value::Data { bytes, db_type: DbType::INET | DbType::CIDR } = &args[0] {
            let mut net: [u8; crate::core::value_codec::INET_LEN] =
                bytes.as_slice().try_into().map_err(|_| "could not read an address")?;
            let last = if net[0] == 4 { 4 } else { 16 };
            net[1..=last].iter_mut().for_each(|b| *b = !*b);
            return Ok(data(net.to_vec(), DbType::INET));
        }
        let (v, t) = bitwise_operand(&args[0], symbol, None)?;
        return Ok(integer_of(!v, &t));
    }
    let (a, b) = (&args[0], &args[1]);
    // `<<` / `>>` between ranges: strictly left of, strictly right of.
    if let (Value::Data { bytes: l, db_type: t }, Value::Data { bytes: r, db_type: u }) = (a, b)
        && is_range(t)
        && matches!(func, ShiftLeft | ShiftRight)
    {
        if t != u {
            let name = crate::core::value_codec::pg_input_type_name;
            return Err(format!("operator does not exist: {} {symbol} {}", name(t), name(u)));
        }
        let answer = crate::core::range_ops::position(symbol, t, l, r).ok_or("malformed range value")?;
        return Ok(data(vec![u8::from(answer)], DbType::BOOL));
    }
    // `<<` / `>>` between networks are containment, the operators PostgreSQL
    // spells the same (a `WHERE` reads them as such between a column and a
    // value; a group reaches them here).
    if let (Value::Data { bytes: l, db_type: DbType::INET | DbType::CIDR }, Value::Data { bytes: r, db_type: DbType::INET | DbType::CIDR }) = (a, b)
        && matches!(func, ShiftLeft | ShiftRight)
    {
        let op = if func == ShiftLeft {
            crate::core::pg_ops::PgOp::NetContainedBy
        } else {
            crate::core::pg_ops::PgOp::NetContains
        };
        return crate::core::pg_ops::evaluate(op, &DbType::INET, l, &DbType::INET, r)
            .map(|v| data(vec![u8::from(v)], DbType::BOOL))
            .ok_or_else(|| "could not compare the networks".to_string());
    }
    // `&` / `|` of two addresses: bit by bit, under the longer netmask.
    if let (Value::Data { bytes: l, db_type: DbType::INET | DbType::CIDR }, Value::Data { bytes: r, db_type: DbType::INET | DbType::CIDR }) = (a, b)
        && matches!(func, BitAnd | BitOr)
    {
        const LEN: usize = crate::core::value_codec::INET_LEN;
        let (Ok(mut net), Ok(other)) = (<[u8; LEN]>::try_from(l.as_slice()), <[u8; LEN]>::try_from(r.as_slice())) else {
            return Err("could not read an address".to_string());
        };
        if net[0] != other[0] {
            let verb = if func == BitAnd { "AND" } else { "OR" };
            return Err(format!("cannot {verb} inet values of different sizes"));
        }
        for i in 1..LEN - 1 {
            net[i] = if func == BitAnd { net[i] & other[i] } else { net[i] | other[i] };
        }
        net[LEN - 1] = net[LEN - 1].max(other[LEN - 1]);
        return Ok(data(net.to_vec(), DbType::INET));
    }
    let name = |v: &Value| v.db_type().map_or("unknown", crate::core::value_codec::pg_input_type_name);
    let mismatch = || Err(format!("operator does not exist: {} {symbol} {}", name(a), name(b)));
    // A bit string with anything but a bit string (or a shift's count).
    if is_bit(a) != is_bit(b) && !(is_bit(a) && matches!(func, ShiftLeft | ShiftRight)) {
        return mismatch();
    }
    if let (Value::Data { bytes, .. }, true) = (a, is_bit(a)) {
        let (len, bits) = bits_of(bytes).ok_or("could not read a bit string")?;
        if matches!(func, ShiftLeft | ShiftRight) {
            let (n, _) = bitwise_operand(b, symbol, Some(a))?;
            // A negative shift goes the other way, as PostgreSQL's does.
            let left = (func == ShiftLeft) == (n >= 0);
            let n = usize::try_from(n.unsigned_abs()).unwrap_or(usize::MAX).min(len);
            let shifted: Vec<bool> = if left {
                bits[n..].iter().copied().chain(std::iter::repeat_n(false, n)).collect()
            } else {
                std::iter::repeat_n(false, n).chain(bits[..len - n].iter().copied()).collect()
            };
            return Ok(bit_value(&shifted));
        }
        let Value::Data { bytes: other, .. } = b else { return Ok(Value::Null) };
        let (other_len, other_bits) = bits_of(other).ok_or("could not read a bit string")?;
        if other_len != len {
            let verb = match func {
                BitAnd => "AND",
                BitOr => "OR",
                _ => "XOR",
            };
            return Err(format!("cannot {verb} bit strings of different sizes"));
        }
        let combined: Vec<bool> = bits
            .iter()
            .zip(&other_bits)
            .map(|(x, y)| match func {
                BitAnd => *x && *y,
                BitOr => *x || *y,
                _ => x != y,
            })
            .collect();
        return Ok(bit_value(&combined));
    }
    let (x, xt) = bitwise_operand(a, symbol, Some(b))?;
    let (y, yt) = bitwise_operand(b, symbol, Some(a))?;
    Ok(match func {
        // A shift keeps its left operand's type and width; past the width it
        // wraps as the C shift PostgreSQL compiles to does on x86.
        ShiftLeft | ShiftRight => {
            let n = y as u32;
            let v = match (&xt, func) {
                (DbType::I16, ShiftLeft) => i64::from((x as i16).wrapping_shl(n)),
                (DbType::I16, _) => i64::from((x as i16).wrapping_shr(n)),
                (DbType::I32, ShiftLeft) => i64::from((x as i32).wrapping_shl(n)),
                (DbType::I32, _) => i64::from((x as i32).wrapping_shr(n)),
                (_, ShiftLeft) => x.wrapping_shl(n),
                _ => x.wrapping_shr(n),
            };
            integer_of(v, &xt)
        }
        _ => {
            let t = if integer_width(&xt) >= integer_width(&yt) { xt } else { yt };
            let v = match func {
                BitAnd => x & y,
                BitOr => x | y,
                _ => x ^ y,
            };
            integer_of(v, &t)
        }
    })
}

/// A `bytea` argument's bytes. An untyped literal is read as `bytea`
/// reads it, so `'\x616263'` is the three bytes it spells: taken as text,
/// `sha256('\x616263')` hashed the eight characters and `convert_from` of
/// one answered the literal back.
pub(crate) fn bytea_argument(v: &Value) -> Vec<u8> {
    match v {
        Value::Data { bytes, db_type: DbType::BYTEA } => bytes.clone(),
        Value::Data { bytes, db_type: DbType::STRING } if bytes.starts_with(b"\\x") => std::str::from_utf8(bytes)
            .ok()
            .and_then(|text| crate::core::value_codec::byteain(text).ok())
            .unwrap_or_else(|| bytes.clone()),
        Value::Data { bytes, db_type: DbType::STRING } => bytes.clone(),
        other => text_of(other).into_bytes(),
    }
}

/// The object a `regclass` / `regtype` input names: its last dotted part
/// (the schema is the one namespace), unquoted, folded to lower case unless
/// it was quoted.
fn reg_name(text: &str) -> String {
    let t = text.trim();
    let mut parts = Vec::new();
    let mut current = String::new();
    let mut quoted = false;
    let mut was_quoted = false;
    let mut chars = t.chars().peekable();
    while let Some(c) = chars.next() {
        match c {
            '"' if quoted && chars.peek() == Some(&'"') => {
                current.push('"');
                chars.next();
            }
            '"' => {
                quoted = !quoted;
                was_quoted = true;
            }
            '.' if !quoted => {
                parts.push((std::mem::take(&mut current), was_quoted));
                was_quoted = false;
            }
            c => current.push(c),
        }
    }
    parts.push((current, was_quoted));
    let (name, quoted) = parts.pop().unwrap_or_default();
    if quoted { name } else { name.to_lowercase() }
}

/// A type's name as `format_type` prints it (`int4` is `integer`, `_int4`
/// `integer[]`).
fn regtype_display(name: &str) -> String {
    if let Some(element) = name.strip_prefix('_') {
        return format!("{}[]", regtype_display(element));
    }
    match name {
        "int2" => "smallint",
        "int4" | "int" => "integer",
        "int8" => "bigint",
        "float4" => "real",
        "float8" => "double precision",
        "bool" => "boolean",
        "varchar" => "character varying",
        "bpchar" => "character",
        "timestamp" => "timestamp without time zone",
        "timestamptz" => "timestamp with time zone",
        "time" => "time without time zone",
        "timetz" => "time with time zone",
        "varbit" => "bit varying",
        other => other,
    }
    .to_string()
}

/// A string compared with a number, as MySQL reads it: its leading number
/// (`'36-rasterizeddb'` is 36, `'x'` is 0), never an error.
fn mysql_leading_number(text: &str) -> f64 {
    leading_number_text(text).parse::<f64>().unwrap_or(0.0)
}

/// The part of `text` that [`mysql_leading_number`] reads, empty for none.
pub(crate) fn leading_number_text(text: &str) -> &str {
    let t = text.trim_start();
    let b = t.as_bytes();
    let mut end = 0usize;
    if b.first().is_some_and(|c| *c == b'+' || *c == b'-') {
        end = 1;
    }
    let digits = |from: usize| from + b[from..].iter().take_while(|c| c.is_ascii_digit()).count();
    let int_end = digits(end);
    let mut last = int_end;
    if b.get(int_end) == Some(&b'.') {
        last = digits(int_end + 1);
    }
    let mantissa_end = if last > end + 1 || (last == end + 1 && b.get(end).is_some_and(u8::is_ascii_digit)) { last } else { int_end };
    let mut stop = mantissa_end;
    if stop > end && b.get(stop).is_some_and(|c| *c == b'e' || *c == b'E') {
        let mut e = stop + 1;
        if b.get(e).is_some_and(|c| *c == b'+' || *c == b'-') {
            e += 1;
        }
        let exp_end = digits(e);
        if exp_end > e {
            stop = exp_end;
        }
    }
    &t[..stop]
}

/// A vector argument's numbers written over `out`: a `vector`'s, a
/// `real[]`'s, or `'[1,2,3]'` text's.
fn vector_into(v: &Value, out: &mut Vec<f32>) -> Result<(), String> {
    match v {
        Value::Data { bytes, db_type } => vector_bytes_into(bytes, db_type, out),
        Value::Null => vector_bytes_into(&[], &DbType::STRING, out),
    }
}

/// [`vector_into`] over a value's bytes where they lie.
fn vector_bytes_into(bytes: &[u8], db_type: &DbType, out: &mut Vec<f32>) -> Result<(), String> {
    thread_local! {
        /// The last vector written as text, and its numbers: a query's
        /// vector is the same text for every row it is compared with.
        static LAST_TEXT: std::cell::RefCell<(String, Vec<f32>)> = const { std::cell::RefCell::new((String::new(), Vec::new())) };
    }
    match db_type {
        DbType::SPARSEVEC => {
            *out = crate::core::vector::Sparse::decode(bytes).ok_or("a stored sparsevec is damaged")?.to_dense()?;
            Ok(())
        }
        DbType::VECTOR | DbType::HALFVEC => {
            crate::core::vector::decode_into(bytes, out).ok_or_else(|| "a stored vector is damaged".to_string())
        }
        DbType::ARRAY => {
            *out = crate::core::vector::parse_array(bytes)
                .ok_or_else(|| "a vector is a one-dimensional array of numbers without a NULL".to_string())?;
            Ok(())
        }
        other => {
            // A string's bytes are compared with the last text as they are:
            // making the text of a query's vector once per row (its bytes
            // checked as UTF-8 and copied) was a quarter of an exact scan.
            let written = (*other == DbType::STRING).then_some(bytes);
            LAST_TEXT.with(|last| {
                let mut last = last.borrow_mut();
                if last.1.is_empty() || written.is_none_or(|w| w != last.0.as_bytes()) {
                    let text = text_of(&Value::Data { bytes: bytes.to_vec(), db_type: other.clone() });
                    if last.0 != text || last.1.is_empty() {
                        last.1 = crate::core::vector::parse_text(&text)?;
                        last.0 = text;
                    }
                }
                out.clear();
                out.extend_from_slice(&last.1);
                Ok(())
            })
        }
    }
}

/// The distance function `func` is, if it is one.
pub(crate) fn distance_metric(func: PgFunc) -> Option<crate::core::vector::Metric> {
    use crate::core::vector::Metric;
    Some(match func {
        PgFunc::L2Distance => Metric::L2,
        PgFunc::CosineDistance => Metric::Cosine,
        PgFunc::InnerProduct => Metric::Inner,
        PgFunc::NegativeInnerProduct => Metric::NegativeInner,
        PgFunc::L1Distance => Metric::L1,
        _ => return None,
    })
}

/// The distance between two vector values read where their bytes lie (a
/// row's cell, a statement's literal): a scan copies neither.
pub(crate) fn distance_between(
    metric: crate::core::vector::Metric,
    a: (&[u8], &DbType),
    b: (&[u8], &DbType),
) -> Result<f64, String> {
    thread_local! {
        /// Both operands' numbers, kept between rows: a distance over a
        /// table allocates nothing.
        static OPERANDS: std::cell::RefCell<(Vec<f32>, Vec<f32>)> = const { std::cell::RefCell::new((Vec::new(), Vec::new())) };
    }
    if *a.1 == DbType::SPARSEVEC || *b.1 == DbType::SPARSEVEC {
        return crate::core::vector::Sparse::distance(metric, &sparse_of(a.0, a.1)?, &sparse_of(b.0, b.1)?);
    }
    OPERANDS.with(|both| {
        let mut both = both.borrow_mut();
        let (x, y) = &mut *both;
        vector_bytes_into(a.0, a.1, x)?;
        vector_bytes_into(b.0, b.1, y)?;
        crate::core::vector::distance(metric, x, y)
    })
}

/// A `sparsevec` operand: a stored one, `'{1:2}/3'` text, or a dense
/// vector's elements that are not zero.
fn sparse_of(bytes: &[u8], db_type: &DbType) -> Result<crate::core::vector::Sparse, String> {
    use crate::core::vector::Sparse;
    match db_type {
        DbType::SPARSEVEC => Sparse::decode(bytes).ok_or_else(|| "a stored sparsevec is damaged".to_string()),
        DbType::STRING => Sparse::parse(std::str::from_utf8(bytes).map_err(|e| e.to_string())?),
        other => {
            let mut dense = Vec::new();
            vector_bytes_into(bytes, other, &mut dense)?;
            Sparse::from_dense(&dense)
        }
    }
}

/// [`vector_into`], as a list of its own.
pub(crate) fn vector_of(v: &Value) -> Result<Vec<f32>, String> {
    let mut out = Vec::new();
    vector_into(v, &mut out)?;
    Ok(out)
}

fn text_value(text: String) -> Value {
    data(text.into_bytes(), DbType::STRING)
}

fn int_value(v: i64) -> Value {
    data((v as i32).to_le_bytes().to_vec(), DbType::I32)
}

fn float_value(v: f64) -> Value {
    data(v.to_le_bytes().to_vec(), DbType::F64)
}

/// The characters `from..to` of `text` (clamped to its length), as a slice.
fn char_span(text: &str, from: usize, to: usize) -> &str {
    let at = |n: usize| text.char_indices().nth(n).map_or(text.len(), |(i, _)| i);
    if from >= to {
        return "";
    }
    let start = at(from);
    let rest = &text[start..];
    let end = rest.char_indices().nth(to - from).map_or(rest.len(), |(i, _)| i);
    &rest[..end]
}

/// The text a value is held as in an array of its type: a record's says its
/// fields' types, any other's is the one it shows.
fn element_text(v: &Value) -> String {
    match v {
        Value::Data { bytes, db_type: DbType::RECORD } => crate::core::rql::records::held(bytes),
        _ => text_of(v),
    }
}

/// A value as the text PostgreSQL prints it.
pub(crate) fn text_of(v: &Value) -> String {
    match v {
        // `boolout`: what `concat` and `format` show (JSON writes `true`).
        Value::Data { bytes, db_type: DbType::BOOL } => {
            if bytes.first().is_some_and(|b| *b != 0) { "t" } else { "f" }.to_string()
        }
        Value::Data { bytes, db_type: DbType::INTERVAL } => {
            crate::core::pg_types::format_interval(bytes).unwrap_or_default()
        }
        Value::Data { bytes, db_type: DbType::BYTEA } => crate::core::value_codec::format_bytea(bytes),
        Value::Data { bytes, db_type: DbType::ARRAY } => crate::core::value_codec::format_array(bytes).unwrap_or_default(),
        Value::Data { bytes, db_type } if is_range(db_type) => crate::core::pg_types::format_range(db_type, bytes).unwrap_or_default(),
        // At the engine's nine places (no scale of its own): the places the
        // value needs. A NUMERIC whose expression has a display scale was
        // brought to it before the call (`shown_at`).
        Value::Data { db_type: DbType::DECIMAL, bytes } if bytes.len() == 16 => {
            let m = i128::from_le_bytes(bytes.as_slice().try_into().expect("sixteen bytes"));
            PgNum::trimmed(m, crate::core::value_codec::DECIMAL_SCALE).to_text()
        }
        Value::Data { db_type: DbType::DECIMAL, bytes } => {
            crate::core::rql::expr::decimal_value_as_any(bytes).map(|v| v.to_text()).unwrap_or_default()
        }
        other => crate::core::rql::expr::as_text(other),
    }
}

/// `rdb_route_block`'s answer: the level-0 block of `value` as a key of a
/// column declared `type_name`, through the same `rasterizeddb_router` code a
/// client routes with. The column's family decides, as in the engine: a UUID
/// given to a `text` column hashes as its text.
fn route_block(type_name: &str, value: &Value) -> Result<u64, String> {
    use rasterizeddb_router::key::{KeyFamily, KeyValue, shard_block};
    let t = type_name.trim().to_ascii_lowercase();
    let family = match t.as_str() {
        "smallint" | "int2" | "integer" | "int" | "int4" | "bigint" | "int8" | "tinyint" | "int1" => KeyFamily::Integer,
        "text" | "varchar" | "character varying" | "string" => KeyFamily::Text,
        "uuid" => KeyFamily::Uuid,
        _ => {
            return Err(format!(
                "rdb_route_block: \"{type_name}\" is not a type a partition or shard key may have (integer, text, varchar or uuid)"
            ));
        }
    };
    let Value::Data { bytes, db_type } = value else {
        return Err("rdb_route_block: a NULL key routes nowhere".to_string());
    };
    let text;
    let key = match family {
        KeyFamily::Integer => KeyValue::Int(match db_type {
            DbType::U64 if bytes.len() == 8 => u64::from_le_bytes(bytes.as_slice().try_into().unwrap()) as i128,
            DbType::I128 if bytes.len() == 16 => i128::from_le_bytes(bytes.as_slice().try_into().unwrap()),
            DbType::STRING => {
                let t = text_of(value);
                t.trim().parse::<i128>().map_err(|_| format!("invalid input syntax for type integer: \"{t}\""))?
            }
            _ => int_of(value, "the key")? as i128,
        }),
        KeyFamily::Uuid => KeyValue::Uuid(match db_type {
            DbType::UUID if bytes.len() == 16 => bytes.as_slice().try_into().unwrap(),
            _ => {
                let t = text_of(value);
                crate::core::value_codec::parse_uuid(t.trim())
                    .ok_or_else(|| format!("invalid input syntax for type uuid: \"{t}\""))?
            }
        }),
        KeyFamily::Text => {
            text = text_of(value);
            KeyValue::Text(&text)
        }
    };
    shard_block(key, family)
}

/// The shard owning `block` under the map this node serves as a shard.
#[cfg(feature = "sharding")]
fn served_shard_of(block: u64) -> Option<u32> {
    crate::core::shard::map_state::current().map(|s| s.map.shard_of_block(block))
}

#[cfg(not(feature = "sharding"))]
fn served_shard_of(_block: u64) -> Option<u32> {
    None
}

/// An integer argument; `Err` for one that is not an integer.
fn int_of(v: &Value, what: &str) -> Result<i64, String> {
    let Value::Data { bytes, db_type } = v else {
        return Err(format!("{what} is NULL"));
    };
    match db_type {
        DbType::I8 | DbType::I16 | DbType::I32 | DbType::I64 | DbType::U8 | DbType::U16 | DbType::U32 => {
            crate::core::rql::expr::as_i64(v).ok_or_else(|| format!("{what} is not an integer"))
        }
        DbType::DECIMAL => {
            let n = crate::core::rql::expr::decimal_value_as_pgnum(bytes)?;
            let r = n.round_to(0).ok_or("integer out of range")?;
            i64::try_from(r.m).map_err(|_| "integer out of range".to_string())
        }
        DbType::F32 | DbType::F64 => {
            let f = crate::core::rql::expr::as_f64(v).ok_or_else(|| format!("{what} is not a number"))?;
            Ok(f.round_ties_even() as i64)
        }
        DbType::STRING => text_of(v).trim().parse().map_err(|_| format!("invalid input syntax for type integer: \"{}\"", text_of(v))),
        _ => Err(format!("{what} is not an integer")),
    }
}

fn float_of(v: &Value) -> Result<f64, String> {
    crate::core::rql::expr::as_f64(v)
        .or_else(|| text_of(v).trim().parse().ok())
        .ok_or_else(|| format!("invalid input syntax for type double precision: \"{}\"", text_of(v)))
}

fn numeric_of(v: &Value) -> Result<PgNum, String> {
    match v {
        Value::Data { bytes, db_type: DbType::DECIMAL } => crate::core::rql::expr::decimal_value_as_pgnum(bytes),
        Value::Data { db_type: DbType::F32 | DbType::F64, .. } => {
            pgn::from_f64(float_of(v)?).ok_or_else(|| "cannot convert infinity or NaN to numeric".to_string())
        }
        other => pgn::parse_text(&text_of(other)).ok_or_else(|| format!("invalid input syntax for type numeric: \"{}\"", text_of(other))),
    }
}

/// A `pg_lsn`'s text, `X/Y` with each half in hex, as the 64-bit position
/// it names.
fn parse_lsn(text: &str) -> Option<u64> {
    let (hi, lo) = text.trim().split_once('/')?;
    let half = |h: &str| (!h.is_empty() && h.len() <= 8).then(|| u32::from_str_radix(h, 16).ok()).flatten();
    Some((u64::from(half(hi)?) << 32) | u64::from(half(lo)?))
}

/// When this process started, for `pg_postmaster_start_time()`: fixed the
/// first time anything asks, which the server's `main` does first thing.
pub fn server_started() -> std::time::SystemTime {
    static STARTED: std::sync::OnceLock<std::time::SystemTime> = std::sync::OnceLock::new();
    *STARTED.get_or_init(std::time::SystemTime::now)
}

fn numeric_value(v: PgNum) -> Value {
    data(v.to_cell(), DbType::DECIMAL)
}

/// [`numeric_of`] in whichever form holds the value, past 38 digits too.
fn numeric_any_of(v: &Value) -> Result<AnyNum, String> {
    match v {
        Value::Data { bytes, db_type: DbType::DECIMAL } => crate::core::rql::expr::decimal_value_as_any(bytes),
        Value::Data { db_type: DbType::F32 | DbType::F64, .. } => numeric_of(v).map(AnyNum::N),
        other => crate::core::rql::wide_numeric::parse_text(&text_of(other))
            .map(AnyNum::from)
            .ok_or_else(|| format!("invalid input syntax for type numeric: \"{}\"", text_of(other))),
    }
}

/// Whether `v` is a NUMERIC past 38 digits or places.
fn is_wide(v: &Value) -> bool {
    matches!(v, Value::Data { bytes, db_type: DbType::DECIMAL } if crate::core::rql::wide_numeric::is_wide_cell(bytes))
}

fn any_value(v: AnyNum) -> Value {
    data(v.to_cell(), DbType::DECIMAL)
}

fn is_numeric(v: &Value) -> bool {
    matches!(v, Value::Data { db_type: DbType::DECIMAL, .. })
}

fn is_float(v: &Value) -> bool {
    matches!(v, Value::Data { db_type: DbType::F32 | DbType::F64, .. })
}

/// Whether a call to one of the functions PostgreSQL defines over both
/// `numeric` and `double precision` takes the `numeric` one: any NUMERIC
/// argument and no float one (a float does not cast to NUMERIC implicitly,
/// NUMERIC does to a float). Integers alone take `double precision`, except
/// `log(b, x)`, which has no float form.
fn numeric_call(func: PgFunc, args: &[Value]) -> bool {
    !args.iter().any(is_float)
        && (args.iter().any(is_numeric) || (func == PgFunc::Log && args.len() == 2))
}

/// The same choice over the arguments' static types, for [`result_type`].
fn numeric_call_typed(func: PgFunc, types: &[DbType]) -> bool {
    !types.iter().any(|t| matches!(t, DbType::F32 | DbType::F64))
        && (types.contains(&DbType::DECIMAL) || (func == PgFunc::Log && types.len() == 2))
}

/// `dpow`: `x ^ y` over `double precision`, with its two domain errors and
/// its range check.
fn float_power(x: f64, y: f64) -> Result<f64, String> {
    use crate::core::rql::pg_numeric_math::{NEGATIVE_TO_FRACTION, ZERO_TO_NEGATIVE};
    if x == 0.0 && y < 0.0 {
        return Err(ZERO_TO_NEGATIVE.to_string());
    }
    if x < 0.0 && y.is_finite() && y.floor() != y {
        return Err(NEGATIVE_TO_FRACTION.to_string());
    }
    let r = x.powf(y);
    if r.is_infinite() && x.is_finite() && y.is_finite() {
        return Err("value out of range: overflow".to_string());
    }
    if r == 0.0 && x != 0.0 && x.is_finite() && y.is_finite() {
        return Err("value out of range: underflow".to_string());
    }
    Ok(r)
}

/// A NUMERIC argument carrying the display scale its expression has
/// (`expr::display_scale`), so it prints as PostgreSQL shows it: `2.50`, a
/// `NUMERIC(8,3)` column's `12.345`. Anything else unchanged.
pub fn shown_at(value: Value, scale: u32) -> Value {
    match &value {
        Value::Data { bytes, db_type: DbType::DECIMAL } => match crate::core::rql::expr::decimal_value_as_pgnum(bytes)
            .ok()
            .and_then(|n| n.round_to(scale))
        {
            Some(n) => numeric_value(n),
            None => value,
        },
        _ => value,
    }
}

/// Whether [`PgFunc::More`]`(index)` is `__rdb_in_keys`.
pub(crate) fn is_keys_test(index: u16) -> bool {
    more::MORE.get(index as usize).is_some_and(|f| f.name.eq_ignore_ascii_case(crate::core::rql::key_set::FUNCTION))
}

/// Calls `func` over its evaluated arguments.
pub fn call(func: PgFunc, args: &[Value]) -> Result<Value, String> {
    use crate::core::large_memory::{TOO_LONG, most_per_value, room_for_value};
    let bytes_of = |v: &Value| match v {
        Value::Data { bytes, .. } => bytes.len() as u64,
        Value::Null => 0,
    };
    // Most functions make a value about as large as what they are given;
    // those that make a larger one ask for it where they know it.
    let largest = args.iter().map(bytes_of).max().unwrap_or(0);
    let _room = if largest >= 16 << 20 { room_for_value(0, 2 * largest)? } else { None };
    crate::core::cancel::long_work(largest as usize)?;
    let made = call_inner(func, args)?;
    if bytes_of(&made) >= crate::core::large_memory::LARGE as u64 && bytes_of(&made) > most_per_value() {
        return Err(TOO_LONG.to_string());
    }
    Ok(made)
}

std::thread_local! {
    /// What [`PgFunc::Kept`] computed last, by its construct's number. A
    /// condition is evaluated on one thread from its first comparison to its
    /// last, so a value is read back where it was kept.
    static KEPT: std::cell::RefCell<Vec<(i64, Value)>> = const { std::cell::RefCell::new(Vec::new()) };
}

/// How many constructs' values stay: more than nest within one another.
const KEPT_MOST: usize = 128;

fn kept_number(args: &[Value]) -> Result<i64, String> {
    match args.first() {
        Some(Value::Data { bytes, .. }) => {
            bytes.as_slice().try_into().map(i64::from_le_bytes).map_err(|_| "a kept value has no number".to_string())
        }
        _ => Err("a kept value has no number".to_string()),
    }
}

fn keep(number: i64, value: &Value) {
    KEPT.with_borrow_mut(|kept| {
        if let Some((_, held)) = kept.iter_mut().rev().find(|(n, _)| *n == number) {
            held.clone_from(value);
            return;
        }
        if kept.len() == KEPT_MOST {
            kept.remove(0);
        }
        kept.push((number, value.clone()));
    });
}

fn kept(number: i64) -> Option<Value> {
    KEPT.with_borrow(|kept| kept.iter().rev().find(|(n, _)| *n == number).map(|(_, value)| value.clone()))
}

/// Memory for text in `pieces` pieces, `bytes` bytes of it in all, each piece
/// a string of its own until they are joined.
fn room_for_pieces(pieces: usize, bytes: usize) -> Result<Option<crate::core::large_memory::Room>, String> {
    crate::core::large_memory::room_for_value(bytes as u64, 64 * pieces as u64)
}

fn call_inner(func: PgFunc, args: &[Value]) -> Result<Value, String> {
    crate::core::stack_limit::check()?;
    use PgFunc::*;
    let non_strict = matches!(func, DomainValue | Int4Range | Int8Range | NumRange | DateRange | TsRange | TstzRange | ArrayCtor | ArraySlice | QuantifiedCmp | Concat | ConcatWs | Format | JsonBuildObject | JsonBuildArray | JsonBuildObjectText | JsonBuildArrayText | NumNonnulls | NumNulls | ToJson | ToJsonText | StringToArray | ArrayToString | ArrayAppend | ArrayPrepend | ArrayCat | ArrayPosition | ArrayRemove | ArrayReplace | ArrayFill | FormatType);
    if let More(index) = func {
        return more::eval(index, args);
    }
    // A `search_text` statement's functions read a row whose text, lexemes
    // or vector may each be NULL.
    match func {
        SearchTerms => return crate::core::search::eval::terms(false, args),
        SearchTermsSimple => return crate::core::search::eval::terms(true, args),
        SearchVector => return crate::core::search::eval::vector_now(args),
        SearchVectorLater => return Ok(Value::Null),
        SearchStore => return crate::core::search::eval::store(args),
        SearchMatch => return crate::core::search::eval::matches(args),
        SearchScore => return crate::core::search::eval::score(args),
        SearchHighlight => return crate::core::search::eval::highlight(args),
        SearchSnippet => return crate::core::search::eval::snippet(args),
        // Not strict: a NULL argument is `null` in the function.
        JsCall => return crate::core::js::call(args),
        SignalBackend => return crate::core::rql::session_calls::call(args),
        Kept => {
            keep(kept_number(args)?, &args[1]);
            return Ok(args[1].clone());
        }
        KeptAgain => return kept(kept_number(args)?).ok_or_else(|| "a value was read before it was computed".to_string()),
        _ => {}
    }
    // An element argument may be NULL (it finds, removes or replaces the
    // array's NULLs, as PostgreSQL's do); a NULL array is a NULL answer.
    if matches!(func, ArrayPosition | ArrayRemove | ArrayReplace) && (args[0].is_null() || args.get(2).is_some_and(|a| func == ArrayPosition && a.is_null())) {
        return Ok(Value::Null);
    }
    if !non_strict && args.iter().any(Value::is_null) {
        return Ok(Value::Null);
    }
    let s = |i: usize| text_of(&args[i]);
    if let Some(range) = range_call(func, args) {
        return range;
    }
    if func == DomainValue {
        // A check that is NULL passes, as a CHECK constraint does.
        let domain = text_of(&args[1]);
        if args[0].is_null() && bool_argument(&args[2]).unwrap_or(false) {
            return Err(format!("domain {domain} does not allow null values"));
        }
        let prefix = crate::core::rql::user_types::CONSTRAINT_PREFIX;
        for pair in args[3..].chunks(2) {
            // An enum type's labels, a line each (`domains::Domain::of_enum`).
            if matches!(&pair[0], Value::Data { bytes, .. } if bytes.starts_with(prefix.as_bytes())) {
                if args[0].is_null() {
                    continue;
                }
                let value = text_of(&args[0]);
                if !text_of(&pair[1]).split('\n').any(|label| label == value) {
                    return Err(format!("invalid input value for enum {domain}: \"{value}\""));
                }
                continue;
            }
            if matches!(&pair[0], Value::Data { bytes, .. } if bytes.starts_with(crate::core::rql::domains::ONCE.as_bytes())) {
                if let Some(broken) = crate::core::rql::domains::broken_by(&text_of(&pair[0]), &text_of(&pair[1]), &args[0])? {
                    return Err(format!("value for domain {domain} violates check constraint \"{broken}\""));
                }
                continue;
            }
            if !pair[1].is_null() && !bool_argument(&pair[1])? {
                return Err(format!("value for domain {domain} violates check constraint \"{}\"", text_of(&pair[0])));
            }
        }
        return Ok(args[0].clone());
    }
    Ok(match func {
        PgSleep | PgSleepFor | PgSleepUntil => {
            let name = match func {
                PgSleep => "pg_sleep",
                PgSleepFor => "pg_sleep_for",
                _ => "pg_sleep_until",
            };
            return Err(format!("0A000: {name}() is supported only as an item of a SELECT with no FROM"));
        }
        Left | Right => {
            let text = s(0);
            let n = int_of(&args[1], "the length")?;
            let len = text.chars().count() as i64;
            let take = if n >= 0 { n.min(len) } else { (len + n).max(0) } as usize;
            let (from, to) = if func == Left { (0, take) } else { (len as usize - take, len as usize) };
            text_value(char_span(&text, from, to).to_string())
        }
        Substr => {
            let start = int_of(&args[1], "the start")?;
            let end = match args.get(2) {
                Some(len) => {
                    let len = int_of(len, "the length")?;
                    if len < 0 {
                        return Err("negative substring length not allowed".to_string());
                    }
                    start.saturating_add(len)
                }
                None => i64::MAX,
            };
            let from = (start.max(1) - 1) as usize;
            // A bytea is cut by its bytes and stays a bytea, as PostgreSQL
            // cuts one: read as text, `substring('\x1e2f3a'::bytea from 1
            // for 2)` cut the `\x…` spelling and answered '\x' (the TDS
            // front end pads a binary(n) by cutting one).
            if let Value::Data { bytes, db_type: DbType::BYTEA } = &args[0] {
                let to = (end.max(1) - 1).min(bytes.len() as i64) as usize;
                return Ok(data(if from >= to { Vec::new() } else { bytes[from..to].to_vec() }, DbType::BYTEA));
            }
            // Cut by characters without a char per element: `substring(c_phone
            // from 1 for 2)` on every row of a scan collected the whole phone
            // into a Vec<char> (TPC-H Q22).
            let text = s(0);
            let to = (end.max(1) - 1).max(0) as usize;
            text_value(if from >= to { String::new() } else { char_span(&text, from, to).to_string() })
        }
        Strpos => {
            // Bytes are counted, and looked for, in a `bytea`.
            if args.iter().any(|a| matches!(a, Value::Data { db_type: DbType::BYTEA, .. })) {
                let (hay, needle) = (bytea_argument(&args[0]), bytea_argument(&args[1]));
                return Ok(int_value(memchr::memmem::find(&hay, &needle).map_or(0, |at| at as i64 + 1)));
            }
            let (hay, needle) = (s(0), s(1));
            int_value(match hay.find(&needle) {
                Some(at) => hay[..at].chars().count() as i64 + 1,
                None => 0,
            })
        }
        Reverse => text_value(s(0).chars().rev().collect()),
        Repeat => {
            let n = int_of(&args[1], "the count")?.max(0) as usize;
            let text = s(0);
            if text.len().saturating_mul(n) > crate::core::rql::type_modifier::MAX_TEXT_LENGTH as usize * 4 {
                return Err("requested length too large".to_string());
            }
            let _room = crate::core::large_memory::room_for_value((text.len() * n) as u64, 0)?;
            text_value(text.repeat(n))
        }
        Concat => {
            let _room = room_for_all(args)?;
            text_value(args.iter().filter(|a| !a.is_null()).map(text_of).collect())
        }
        ConcatWs => {
            if args[0].is_null() {
                return Ok(Value::Null);
            }
            let sep = s(0);
            let _room = room_for_all(args)?;
            text_value(args[1..].iter().filter(|a| !a.is_null()).map(text_of).collect::<Vec<_>>().join(&sep))
        }
        SplitPart => {
            let (text, delim) = (s(0), s(1));
            let n = int_of(&args[2], "the field position")?;
            if n == 0 {
                return Err("field position must not be zero".to_string());
            }
            let parts: Vec<&str> = if delim.is_empty() { vec![text.as_str()] } else { text.split(delim.as_str()).collect() };
            let at = if n > 0 { n - 1 } else { parts.len() as i64 + n };
            text_value(if (0..parts.len() as i64).contains(&at) { parts[at as usize].to_string() } else { String::new() })
        }
        // MySQL's: the text before the `n`th delimiter, or after the `n`th
        // from the end for a negative `n`; all of it when there are fewer.
        SubstringIndex => {
            let (text, delim) = (s(0), s(1));
            let n = int_of(&args[2], "the count")?;
            if n == 0 || delim.is_empty() {
                return Ok(text_value(String::new()));
            }
            let parts: Vec<&str> = text.split(delim.as_str()).collect();
            let k = n.unsigned_abs().min(parts.len() as u64) as usize;
            let kept = if n > 0 { &parts[..k] } else { &parts[parts.len() - k..] };
            text_value(kept.join(delim.as_str()))
        }
        Translate => {
            let (from, to): (Vec<char>, Vec<char>) = (s(1).chars().collect(), s(2).chars().collect());
            // A long list is looked up, not walked for every character of
            // the text; of one written twice the first counts.
            let mut index: ahash::HashMap<char, usize> = Default::default();
            if from.len() > 32 {
                for (i, c) in from.iter().enumerate() {
                    index.entry(*c).or_insert(i);
                }
            }
            let at = |c: char| if from.len() > 32 { index.get(&c).copied() } else { from.iter().position(|f| *f == c) };
            text_value(
                s(0)
                    .chars()
                    .filter_map(|c| match at(c) {
                        Some(i) => to.get(i).copied(),
                        None => Some(c),
                    })
                    .collect(),
            )
        }
        Ascii => int_value(s(0).chars().next().map_or(0, |c| c as i64)),
        Chr => {
            let code = int_of(&args[0], "the code")?;
            if code == 0 {
                return Err("null character not permitted".to_string());
            }
            let c = u32::try_from(code).ok().and_then(char::from_u32).ok_or_else(|| "requested character too large for encoding".to_string())?;
            text_value(c.to_string())
        }
        StartsWith => data(vec![u8::from(s(0).starts_with(&s(1)))], DbType::BOOL),
        // `point <-> point`: the operator is written to this name.
        L2Distance if args.iter().any(|a| a.db_type() == Some(&DbType::POINT)) => more::point_distance(args)?,
        L2Distance | CosineDistance | InnerProduct | NegativeInnerProduct | L1Distance => {
            use crate::core::vector::Metric;
            let metric = match func {
                L2Distance => Metric::L2,
                CosineDistance => Metric::Cosine,
                InnerProduct => Metric::Inner,
                NegativeInnerProduct => Metric::NegativeInner,
                _ => Metric::L1,
            };
            fn bytes_of(v: &Value) -> (&[u8], DbType) {
                match v {
                    Value::Data { bytes, db_type } => (bytes.as_slice(), db_type.clone()),
                    Value::Null => (&[], DbType::STRING),
                }
            }
            let ((a, at), (b, bt)) = (bytes_of(&args[0]), bytes_of(&args[1]));
            float_value(distance_between(metric, (a, &at), (b, &bt))?)
        }
        // A `sparsevec`'s without its zeros: its width may pass a vector's.
        VectorDims | VectorNorm if matches!(args[0].db_type(), Some(DbType::SPARSEVEC)) => {
            let Value::Data { bytes, .. } = &args[0] else { unreachable!() };
            let sparse = crate::core::vector::Sparse::decode(bytes).ok_or("a stored sparsevec is damaged")?;
            if matches!(func, VectorDims) {
                int_value(sparse.dims as i64)
            } else {
                float_value(crate::core::vector::norm(&sparse.val))
            }
        }
        VectorDims => int_value(vector_of(&args[0])?.len() as i64),
        VectorNorm => float_value(crate::core::vector::norm(&vector_of(&args[0])?)),
        Knn => data(vec![1], DbType::BOOL),
        PgInputIsValid => data(vec![u8::from(crate::core::rql::expr::input_is_valid(&s(0), &s(1))?)], DbType::BOOL),
        TickDigit => int_value(tick_offset(&s(0))),
        MysqlNumber => float_value(mysql_leading_number(&s(0))),
        // `('"' || schema || '"."' || name || '"')::regclass`: the oid the
        // catalogue gives that relation (TypeORM).
        RdbRegclass => {
            // An index's is its table's and its own (`catalog_model::index_oid`),
            // which the statement's model knows.
            let text = s(0);
            // (A subquery's oid is one.)
            if let Ok(oid) = text.trim().parse::<i64>() {
                return Ok(data(oid.to_le_bytes().to_vec(), DbType::I64));
            }
            let name = reg_name(&text);
            use crate::core::rql::catalog_model::{named_oid, regclass_name, regclass_oid};
            let oid = named_oid(&name).unwrap_or_else(|| regclass_oid(&name));
            // Where it is shown, the statement has the catalogue at hand.
            if args.len() == 2 && regclass_name(oid) == oid.to_string() {
                // (`to_regclass(n)`.)
                if matches!(&args[1], Value::Data { bytes, .. } if bytes.first() == Some(&0)) {
                    return Ok(Value::Null);
                }
                return Err(format!("relation \"{}\" does not exist", text.trim().trim_matches('"')));
            }
            int_value(oid)
        }
        // `…::regtype` of a computed type name: as `format_type` prints it.
        RdbRegtype => {
            let text = s(0);
            text_value(match text.trim().parse::<i64>() {
                Ok(oid) => crate::core::rql::catalog_model::format_type(oid, None).unwrap_or(text),
                Err(_) => regtype_display(&reg_name(&text)),
            })
        }
        TickFloor => {
            let offset = int_of(&args[1], "the 100 ns offset")?;
            tick_floor(&args[0], offset).unwrap_or_else(|| args[0].clone())
        }
        TickText => {
            let offset = int_of(&args[1], "the 100 ns offset")?.clamp(-9, 9);
            text_value(tick_shifted(&args[0], offset).unwrap_or_else(|| tick_text(&s(0), 0)))
        }
        Initcap => {
            let mut out = String::new();
            let mut in_word = false;
            for c in s(0).chars() {
                if c.is_alphanumeric() {
                    if in_word {
                        out.push(pg_lower_char(c));
                    } else {
                        out.push(pg_upper_char(c));
                    }
                    in_word = true;
                } else {
                    out.push(c);
                    in_word = false;
                }
            }
            text_value(out)
        }
        PgWalLsnDiff => {
            let at = |v: &Value| {
                let text = text_of(v);
                parse_lsn(&text).ok_or_else(|| format!("invalid input syntax for type pg_lsn: \"{text}\""))
            };
            let diff = i128::from(at(&args[0])?) - i128::from(at(&args[1])?);
            numeric_value(pgn::parse_text(&diff.to_string()).ok_or("numeric out of range")?)
        }
        PgTablespaceLocation => text_value(String::new()),
        PgTableSize | PgIndexesSize | PgDatabaseSize => {
            // An oid, or a name (`'t'::regclass` left as text, `'db'`).
            let (oid, name) = match &args[0] {
                Value::Data { db_type: DbType::I8 | DbType::I16 | DbType::I32 | DbType::I64 | DbType::U32 | DbType::U64, .. } => {
                    (Some(int_of(&args[0], "the oid")?), None)
                }
                other => {
                    let text = text_of(other);
                    match text.trim().parse::<i64>() {
                        Ok(oid) => (Some(oid), None),
                        Err(_) => (None, Some(text.trim().trim_matches('"').to_string())),
                    }
                }
            };
            let bytes = match func {
                PgDatabaseSize => crate::core::rql::catalog_model::database_bytes(oid, name.as_deref())?,
                // `pg_table_size`: the table without its indexes, as
                // PostgreSQL's; `pg_total_relation_size` is both.
                PgTableSize => crate::core::rql::catalog_model::relation_sizes(oid, name.as_deref()).map(|(all, ix)| all - ix),
                _ => crate::core::rql::catalog_model::relation_sizes(oid, name.as_deref()).map(|(_, ix)| ix),
            };
            match bytes {
                Some(b) => data(b.to_le_bytes().to_vec(), DbType::I64),
                None => Value::Null,
            }
        }
        PgPostmasterStartTime => {
            let micros = server_started()
                .duration_since(std::time::UNIX_EPOCH)
                .map_or(0, |d| d.as_micros() as i64);
            data(micros.to_le_bytes().to_vec(), DbType::DATETIME)
        }
        Md5 => {
            use md5::Digest;
            let digest = md5::Md5::digest(match &args[0] {
                Value::Data { bytes, db_type: DbType::BYTEA } => bytes.clone(),
                other => text_of(other).into_bytes(),
            });
            text_value(digest.iter().map(|b| format!("{b:02x}")).collect())
        }
        ToHex => {
            let v = int_of(&args[0], "the value")?;
            let wide = matches!(&args[0], Value::Data { db_type: DbType::I64, .. }) || i32::try_from(v).is_err();
            text_value(if wide { format!("{:x}", v as u64) } else { format!("{:x}", v as i32 as u32) })
        }
        RdbShardOf => {
            let block = route_block(&s(0), &args[1])?;
            match served_shard_of(block) {
                Some(shard) => data((shard as i64).to_le_bytes().to_vec(), DbType::I64),
                None => Value::Null,
            }
        }
        RdbRouteBlock | RdbRoutePoint => {
            let block = route_block(&s(0), &args[1])?;
            if func == RdbRouteBlock {
                data((block as i64).to_le_bytes().to_vec(), DbType::I64)
            } else {
                text_value(format!("{:#018x}", block << 16))
            }
        }
        QuoteLiteral => text_value(quote_literal(&s(0))),
        Format => text_value(format_text(args)?),
        RegexpReplace => {
            let flags = args.get(3).map(text_of).unwrap_or_default();
            regexp_replace(&s(0), &s(1), &s(2), &flags)?
        }
        Sin | Cos | Tan | Cot | Asin | Acos | Atan | Sinh | Cosh | Tanh | Asinh | Acosh | Atanh => {
            let x = float_of(&args[0])?;
            let out_of_range = || Err("input is out of range".to_string());
            float_value(match func {
                Sin => x.sin(),
                Cos => x.cos(),
                Tan => x.tan(),
                Cot => 1.0 / x.tan(),
                Asin if !(-1.0..=1.0).contains(&x) => return out_of_range(),
                Asin => x.asin(),
                Acos if !(-1.0..=1.0).contains(&x) => return out_of_range(),
                Acos => x.acos(),
                Atan => x.atan(),
                Sinh => x.sinh(),
                Cosh => x.cosh(),
                Tanh => x.tanh(),
                Asinh => x.asinh(),
                Acosh if x < 1.0 => return out_of_range(),
                Acosh => x.acosh(),
                Atanh if !(-1.0..=1.0).contains(&x) => return out_of_range(),
                Atanh if x == 1.0 => f64::INFINITY,
                Atanh if x == -1.0 => f64::NEG_INFINITY,
                _ => x.atanh(),
            })
        }
        Atan2 => float_value(float_of(&args[0])?.atan2(float_of(&args[1])?)),
        Point => data(crate::core::pg_types::encode_point(float_of(&args[0])?, float_of(&args[1])?), DbType::POINT),
        // Finite unless it is `infinity` or `-infinity`, as a date, a
        // timestamp or an interval can be.
        IsFinite => {
            let text = s(0);
            data(vec![u8::from(!matches!(text.as_str(), "infinity" | "-infinity"))], DbType::BOOL)
        }
        GetByte => {
            let Value::Data { bytes, db_type: DbType::BYTEA } = &args[0] else {
                return Err("function get_byte needs a bytea".to_string());
            };
            let n = int_of(&args[1], "the offset")?;
            match usize::try_from(n).ok().and_then(|i| bytes.get(i)) {
                Some(b) => int_value(i64::from(*b)),
                None => return Err(format!("index {n} out of valid range, 0..{}", bytes.len() as i64 - 1)),
            }
        }
        RegexpCount | RegexpSubstr | RegexpSplitToArray => regexp_spans_call(func, args)?,
        // A NUMERIC's scale as shown, the fewest places that keep its value,
        // and the value at that scale.
        Scale | MinScale | TrimScale if is_numeric(&args[0]) && is_wide(&args[0]) => {
            let mut w = numeric_any_of(&args[0])?.wide();
            if func != Scale {
                let ten = num_bigint::BigInt::from(10u32);
                while w.s > 0 && (&w.m % &ten) == num_bigint::BigInt::from(0u32) {
                    w.m /= &ten;
                    w.s -= 1;
                }
            }
            match func {
                TrimScale => any_value(AnyNum::from(w)),
                _ => int_value(i64::from(w.s)),
            }
        }
        Scale | MinScale | TrimScale => {
            let n = numeric_of(&args[0])?;
            let (mut m, mut scale) = (n.m, n.s);
            if func != Scale {
                while scale > 0 && m % 10 == 0 {
                    m /= 10;
                    scale -= 1;
                }
            }
            match func {
                TrimScale => numeric_value(PgNum::new(m, scale).ok_or("numeric out of range")?),
                _ => int_value(i64::from(scale)),
            }
        }
        // `array_fill(value, ARRAY[n, m] [, ARRAY[lo, lo]])`: `n` times `m`
        // copies, each dimension starting where the third argument says.
        // Its value may be NULL (`{NULL,NULL}`); its dimensions may not.
        ArrayFill => {
            let whole = |v: &Value| -> Result<Vec<i32>, String> {
                let Value::Data { bytes, db_type: DbType::ARRAY } = v else {
                    return Err(if v.is_null() {
                        "dimension array or low bound array cannot be null".to_string()
                    } else {
                        "array_fill needs its dimensions as an integer array".to_string()
                    });
                };
                let (_, dims, elements) = crate::core::value_codec::decode_array_dims(bytes).ok_or("could not read the array")?;
                if dims.len() > 1 {
                    return Err("wrong number of array subscripts".to_string());
                }
                elements
                    .into_iter()
                    .map(|e| {
                        let text = std::str::from_utf8(e.ok_or("dimension values cannot be null")?).unwrap_or("");
                        text.trim().parse::<i32>().map_err(|_| "array_fill needs a whole number of elements".to_string())
                    })
                    .collect()
            };
            let lengths = whole(&args[1])?;
            let lower = args.get(2).map(&whole).transpose()?;
            if lengths.len() > 6 {
                return Err(format!("number of array dimensions ({}) exceeds the maximum allowed (6)", lengths.len()));
            }
            if lower.as_ref().is_some_and(|l| l.len() != lengths.len()) {
                return Err("wrong number of array subscripts".to_string());
            }
            let too_large = || "array size exceeds the maximum allowed".to_string();
            let dims = lengths.iter().map(|n| usize::try_from(*n).map_err(|_| too_large())).collect::<Result<Vec<usize>, _>>()?;
            let n = if dims.is_empty() { 0 } else { dims.iter().try_fold(1usize, |all, d| all.checked_mul(*d)).ok_or_else(too_large)? };
            if n > 1_000_000 {
                return Err(too_large());
            }
            let _room = room_for_pieces(n, n * text_of(&args[0]).len())?;
            let copies: Vec<Value> = std::iter::repeat_n(args[0].clone(), n).collect();
            let filled = call(ArrayCtor, &copies)?;
            let flat = n == 0 || (dims.len() < 2 && lower.is_none());
            let shaped = match &filled {
                Value::Data { bytes, .. } if !flat => {
                    let (oid, _, elements) = crate::core::value_codec::decode_array_dims(bytes).ok_or("could not read the array")?;
                    let built = crate::core::value_codec::build_array_dims(oid, &dims, elements.into_iter());
                    Some(crate::core::value_codec::with_array_lower(built, &lower.unwrap_or_default()))
                }
                _ => None,
            };
            shaped.map_or(filled, |raw| data(raw, DbType::ARRAY))
        }
        ArrayPosition | ArrayRemove | ArrayReplace | ArrayUpper | ArrayLower | ArrayDims | TrimArray => array_call(func, args)?,
        Ceil | Floor => {
            if is_numeric(&args[0]) && is_wide(&args[0]) {
                let w = numeric_any_of(&args[0])?.wide();
                any_value(AnyNum::from(if func == Ceil { w.ceil() } else { w.floor() }))
            } else if is_numeric(&args[0]) {
                let n = numeric_of(&args[0])?;
                let t = n.trunc_places(0).ok_or("numeric out of range")?;
                let bump = if func == Ceil { n.cmp_value(t) == std::cmp::Ordering::Greater } else { n.cmp_value(t) == std::cmp::Ordering::Less };
                let step = if func == Ceil { 1 } else { -1 };
                numeric_value(if bump { PgNum::int(t.m + step) } else { PgNum::int(t.m) })
            } else {
                let f = float_of(&args[0])?;
                float_value(if func == Ceil { f.ceil() } else { f.floor() })
            }
        }
        Sign => {
            if is_numeric(&args[0]) {
                let n = numeric_any_of(&args[0])?;
                numeric_value(PgNum::int(if n.is_zero() { 0 } else if n.is_negative() { -1 } else { 1 }))
            } else {
                let f = float_of(&args[0])?;
                float_value(if f > 0.0 { 1.0 } else if f < 0.0 { -1.0 } else { 0.0 })
            }
        }
        Sqrt if is_numeric(&args[0]) => {
            let n = numeric_any_of(&args[0])?.wide();
            if n.is_negative() {
                return Err("cannot take square root of a negative number".to_string());
            }
            any_value(numeric_sqrt(&n)?)
        }
        // NUMERIC as PostgreSQL resolves them (`numeric_call`), at the scale
        // numeric.c gives each result (`pg_numeric_math`). `log(b, x)` exists
        // only over NUMERIC, so integers take it too.
        Exp | Ln | Log | Log10 | Power if numeric_call(func, args) => {
            use crate::core::rql::pg_numeric_math as math;
            let ten = WideNum::from(PgNum::int(10));
            let arg = |i: usize| numeric_any_of(&args[i]).map(|v| v.wide());
            any_value(match (func, args.len()) {
                (Exp, _) => math::exp(&arg(0)?)?,
                (Ln, _) => math::ln(&arg(0)?)?,
                (Log, 2) => math::log(&arg(0)?, &arg(1)?)?,
                (Log | Log10, _) => math::log(&ten, &arg(0)?)?,
                _ => math::power(&arg(0)?, &arg(1)?)?,
            })
        }
        Sqrt | Cbrt | Exp | Ln | Log10 | Degrees | Radians => {
            let x = float_of(&args[0])?;
            float_value(match func {
                Sqrt => {
                    if x < 0.0 {
                        return Err("cannot take square root of a negative number".to_string());
                    }
                    x.sqrt()
                }
                // The C library's `cbrt`, as PostgreSQL's `dcbrt`; its last
                // digit is that library's (3.0000000000000004 in the PG17
                // container for 27, 3 here).
                Cbrt => x.cbrt(),
                // `dexp`: an infinite or zero result from a finite argument
                // is out of range, not a value.
                Exp => match x.exp() {
                    r if r.is_infinite() && x.is_finite() => return Err("value out of range: overflow".to_string()),
                    r if r == 0.0 && x.is_finite() => return Err("value out of range: underflow".to_string()),
                    r => r,
                },
                Ln | Log10 if x == 0.0 => return Err("cannot take logarithm of zero".to_string()),
                Ln | Log10 if x < 0.0 => return Err("cannot take logarithm of a negative number".to_string()),
                Ln => x.ln(),
                Log10 => x.log10(),
                Degrees => x.to_degrees(),
                _ => x.to_radians(),
            })
        }
        Log => {
            if args.len() == 1 {
                let x = float_of(&args[0])?;
                if x <= 0.0 {
                    return Err(if x == 0.0 { "cannot take logarithm of zero" } else { "cannot take logarithm of a negative number" }.to_string());
                }
                float_value(x.log10())
            } else {
                let (b, x) = (float_of(&args[0])?, float_of(&args[1])?);
                float_value(x.ln() / b.ln())
            }
        }
        Power => float_value(float_power(float_of(&args[0])?, float_of(&args[1])?)?),
        Pi => float_value(std::f64::consts::PI),
        Random => float_value(fastrand::f64()),
        Div => {
            let (a, b) = (numeric_of(&args[0])?, numeric_of(&args[1])?);
            if b.m == 0 {
                return Err("division by zero".to_string());
            }
            let q = a.div(b).map_err(|e| e.to_string())?.ok_or("numeric out of range")?;
            numeric_value(PgNum::int(q.trunc_places(0).ok_or("numeric out of range")?.m))
        }
        // PostgreSQL's `width_bucket(operand, low, high, count)`: 0 below the
        // range, `count + 1` at or past its end, otherwise which of `count`
        // equal buckets holds the operand, exactly (each value brought to
        // one scale, the bucket an integer division of their differences).
        WidthBucket => {
            let count = int_of(&args[3], "the count")?;
            if count <= 0 {
                return Err("count must be greater than zero".to_string());
            }
            let (x, lo, hi) = (numeric_of(&args[0])?, numeric_of(&args[1])?, numeric_of(&args[2])?);
            let scale = x.s.max(lo.s).max(hi.s);
            let at = |n: PgNum| n.m.checked_mul(10i128.checked_pow(scale - n.s)?);
            let (Some(x), Some(lo), Some(hi)) = (at(x), at(lo), at(hi)) else {
                return Err("numeric out of range".to_string());
            };
            if lo == hi {
                return Err("lower bound cannot equal upper bound".to_string());
            }
            let (offset, width, past) = if lo < hi {
                (x.checked_sub(lo), hi - lo, x >= hi)
            } else {
                (lo.checked_sub(x), lo - hi, x <= hi)
            };
            let below = if lo < hi { x < lo } else { x > lo };
            let bucket = if below {
                0
            } else if past {
                count + 1
            } else {
                let offset = offset.ok_or("numeric out of range")?;
                let scaled = offset.checked_mul(count as i128).ok_or("numeric out of range")?;
                (scaled / width) as i64 + 1
            };
            int_value(i32::try_from(bucket).map_err(|_| "integer out of range")? as i64)
        }
        // `timestamp.c`'s three: whole days out of the time, whole months
        // out of the days (thirty each), then the signs made to agree.
        JustifyHours | JustifyDays | JustifyInterval => {
            let Value::Data { bytes, db_type: DbType::INTERVAL } = &args[0] else {
                return Err(format!("function {}(unknown) does not exist", format!("{func:?}").to_lowercase()));
            };
            let iv = crate::core::pg_types::decode_interval(bytes).ok_or("an interval could not be read")?;
            if iv.infinity().is_some() {
                return Ok(args[0].clone());
            }
            let (mut month, mut day, mut time) = (iv.months as i64, iv.days as i64, iv.micros);
            const DAY: i64 = 86_400_000_000;
            if func != JustifyDays {
                let whole = time / DAY;
                time -= whole * DAY;
                day += whole;
            }
            if func != JustifyHours {
                let whole = day / 30;
                day -= whole * 30;
                month += whole;
                if month > 0 && (day < 0 || (func == JustifyInterval && day == 0 && time < 0)) {
                    day += 30;
                    month -= 1;
                } else if month < 0 && (day > 0 || (func == JustifyInterval && day == 0 && time > 0)) {
                    day -= 30;
                    month += 1;
                }
            }
            if func != JustifyDays {
                if day > 0 && time < 0 {
                    time += DAY;
                    day -= 1;
                } else if day < 0 && time > 0 {
                    time -= DAY;
                    day += 1;
                }
            }
            let out = crate::core::pg_types::Interval {
                months: i32::try_from(month).map_err(|_| "interval out of range")?,
                days: i32::try_from(day).map_err(|_| "interval out of range")?,
                micros: time,
            };
            data(crate::core::pg_types::encode_interval(out), DbType::INTERVAL)
        }
        Factorial => {
            let n = int_of(&args[0], "the value")?;
            if n < 0 {
                return Err("factorial of a negative number is undefined".to_string());
            }
            let mut v: i128 = 1;
            for k in 2..=n as i128 {
                v = v.checked_mul(k).ok_or("value overflows numeric format")?;
            }
            numeric_value(PgNum::int(v))
        }
        Gcd | Lcm => {
            let (a, b) = (int_of(&args[0], "the value")? as i128, int_of(&args[1], "the value")? as i128);
            let g = {
                let (mut x, mut y) = (a.abs(), b.abs());
                while y != 0 {
                    (x, y) = (y, x % y);
                }
                x
            };
            let v = if func == Gcd { g } else if g == 0 { 0 } else { (a / g * b).abs() };
            match &args[0] {
                Value::Data { db_type: DbType::I64, .. } => data((v as i64).to_le_bytes().to_vec(), DbType::I64),
                _ => int_value(i64::try_from(v).map_err(|_| "integer out of range")?),
            }
        }
        MakeDate => {
            let (y, m, d) = (int_of(&args[0], "the year")?, int_of(&args[1], "the month")?, int_of(&args[2], "the day")?);
            data(date_bytes(y, m, d)?, DbType::DATE)
        }
        MakeTimestamp => {
            let (y, mo, d) = (int_of(&args[0], "the year")?, int_of(&args[1], "the month")?, int_of(&args[2], "the day")?);
            let (h, mi) = (int_of(&args[3], "the hour")?, int_of(&args[4], "the minute")?);
            let sec = float_of(&args[5])?;
            if !(0..24).contains(&h) || !(0..60).contains(&mi) || !(0.0..60.0).contains(&sec) {
                return Err(format!("date field value out of range: {y}-{mo:02}-{d:02} {h:02}:{mi:02}:{sec}"));
            }
            let days = days_of(y, mo, d)?;
            let us = days * 86_400_000_000 + (h * 3600 + mi * 60) * 1_000_000 + (sec * 1e6).round() as i64;
            data(us.to_le_bytes().to_vec(), DbType::DATETIME)
        }
        TsVectorToArray => {
            if args[0].is_null() {
                return Ok(Value::Null);
            }
            let vector = s(0);
            let lexemes: Vec<_> = crate::core::text_search::vector_entries(&vector).map(|(l, _)| l.into_owned()).collect();
            let dims = [lexemes.len()];
            data(
                crate::core::value_codec::build_array_dims(25, if lexemes.is_empty() { &[] } else { &dims }, lexemes.iter().map(|l| Some(l.as_bytes()))),
                DbType::ARRAY,
            )
        }
        SetWeight => {
            if args[0].is_null() || args[1].is_null() {
                return Ok(Value::Null);
            }
            data(crate::core::text_search::set_weight(&s(0), s(1).trim())?.into_bytes(), DbType::TSVECTOR)
        }
        Host | Abbrev => {
            if matches!(args[0], Value::Null) {
                return Ok(Value::Null);
            }
            // A stored address is its bytes; one written as text is read first.
            let shown = match &args[0] {
                // A `cidr` network abbreviates as one (`10.1/16`).
                Value::Data { bytes, db_type: t @ (DbType::INET | DbType::CIDR) } if func == Abbrev => {
                    crate::core::value_codec::abbrev_inet(bytes, *t == DbType::CIDR)
                        .ok_or_else(|| "invalid inet value".to_string())?
                }
                Value::Data { bytes, db_type: DbType::INET | DbType::CIDR } => crate::core::value_codec::format_inet(bytes)
                    .ok_or_else(|| "invalid inet value".to_string())?,
                _ => {
                    let written = s(0);
                    crate::core::value_codec::parse_inet(written.trim())
                        .and_then(|raw| crate::core::value_codec::format_inet(&raw))
                        .ok_or_else(|| format!("invalid input syntax for type inet: \"{}\"", written))?
                }
            };
            text_value(if func == Host { shown.split('/').next().unwrap_or_default().to_string() } else { shown })
        }
        ToTimestamp if args.len() == 1 => {
            let secs = float_of(&args[0])?;
            if !secs.is_finite() {
                return Err("timestamp out of range".to_string());
            }
            data(((secs * 1e6).round() as i64).to_le_bytes().to_vec(), DbType::DATETIME)
        }
        ToTimestamp | ToDate => {
            let parsed = parse_with_template(&s(0), &s(1))?;
            if func == ToDate {
                data(date_bytes(parsed.year, parsed.month, parsed.day)?, DbType::DATE)
            } else {
                let days = days_of(parsed.year, parsed.month, parsed.day)?;
                let us = days * 86_400_000_000 + parsed.micros_of_day;
                data(us.to_le_bytes().to_vec(), DbType::DATETIME)
            }
        }
        ToChar if matches!(&args[0], Value::Data { bytes, db_type: DbType::INTERVAL } if crate::core::pg_types::decode_interval(bytes).is_some_and(|iv| iv.infinity().is_some())) => {
            Value::Null
        }
        ToChar if matches!(&args[0], Value::Data { db_type: DbType::INTERVAL, .. }) => {
            text_value(more::to_char_interval(&args[0], &s(1))?)
        }
        // An infinite time has no text of a template: NULL there.
        ToChar if matches!(&args[0], Value::Data { bytes, db_type } if crate::core::date_input::infinity_of(db_type, bytes).is_some()) => Value::Null,
        ToChar => text_value(to_char(&args[0], &s(1))?),
        Age => {
            // From or to an infinity it is without end.
            let endless = |v: &Value| match v {
                Value::Data { bytes, db_type } => {
                    crate::core::date_input::infinity_of(db_type, bytes).map(|last| if last { i64::MAX } else { i64::MIN })
                }
                Value::Null => None,
            };
            let earlier = args.last().expect("one or two");
            let (from, to) = (endless(earlier), if args.len() == 2 { endless(&args[0]) } else { None });
            if from.is_some() || to.is_some() {
                let span = crate::core::pg_types::interval_of_instants(to.unwrap_or(0), from.unwrap_or(0)).ok_or("interval out of range")?;
                return Ok(data(crate::core::pg_types::encode_interval(span), DbType::INTERVAL));
            }
            let later = match args.len() {
                2 => timestamp_of(&args[0])?,
                _ => {
                    let now = std::time::SystemTime::now()
                        .duration_since(std::time::UNIX_EPOCH)
                        .map_err(|e| e.to_string())?
                        .as_micros() as i64;
                    now - now.rem_euclid(86_400_000_000)
                }
            };
            let earlier = timestamp_of(earlier)?;
            data(crate::core::pg_types::encode_interval(age(later, earlier)), DbType::INTERVAL)
        }
        Encode => {
            let bytes = match &args[0] {
                Value::Data { bytes, .. } => bytes.clone(),
                Value::Null => return Ok(Value::Null),
            };
            text_value(match s(1).to_ascii_lowercase().as_str() {
                "hex" => bytes.iter().map(|b| format!("{b:02x}")).collect(),
                "base64" => {
                    use base64::Engine;
                    // A line break after each 76 characters, the last included
                    // when its bytes fill it, as PostgreSQL writes it.
                    let mut text = String::with_capacity(bytes.len() / 57 * 77 + 80);
                    for line in bytes.chunks(57) {
                        base64::engine::general_purpose::STANDARD.encode_string(line, &mut text);
                        if line.len() == 57 {
                            text.push('\n');
                        }
                    }
                    text
                }
                "escape" => {
                    let mut out = String::with_capacity(bytes.len());
                    for b in bytes {
                        match b {
                            0 | 128.. => out.push_str(&format!("\\{b:03o}")),
                            b'\\' => out.push_str("\\\\"),
                            _ => out.push(b as char),
                        }
                    }
                    out
                }
                other => return Err(format!("unrecognized encoding: \"{other}\"")),
            })
        }
        Decode => {
            let text = s(0);
            let bytes = match s(1).to_ascii_lowercase().as_str() {
                "hex" => decode_hex(text.as_bytes())?,
                "base64" => decode_base64(text.as_bytes())?,
                // Not `byteain`: `\x` opens no hexadecimal form here.
                "escape" if text.starts_with("\\x") => return Err("invalid input syntax for type bytea".to_string()),
                "escape" => crate::core::value_codec::byteain(&text)?,
                other => return Err(format!("unrecognized encoding: \"{other}\"")),
            };
            data(bytes, DbType::BYTEA)
        }
        JsonBuildObject => {
            let mut out = String::from("{");
            for (i, pair) in args.chunks(2).enumerate() {
                if pair[0].is_null() {
                    return Err("null value not allowed for object key".to_string());
                }
                if i > 0 {
                    out.push_str(", ");
                }
                out.push_str(&json_string(&text_of(&pair[0])));
                out.push_str(": ");
                out.push_str(&json_of(&pair[1])?);
            }
            out.push('}');
            data(crate::core::jsonb::encode_text(&out)?, DbType::JSONB)
        }
        JsonBuildArray => {
            let items: Vec<String> = args.iter().map(json_of).collect::<Result<_, _>>()?;
            data(crate::core::jsonb::encode_text(&format!("[{}]", items.join(", ")))?, DbType::JSONB)
        }
        // The `json` forms: PostgreSQL's text, `"k" : v` with a space each
        // side of the colon, the arguments in order, a `json` argument as it
        // was written.
        JsonBuildObjectText => {
            let mut out = String::from("{");
            for (i, pair) in args.chunks(2).enumerate() {
                if pair[0].is_null() {
                    return Err("null value not allowed for object key".to_string());
                }
                if i > 0 {
                    out.push_str(", ");
                }
                out.push_str(&json_string(&text_of(&pair[0])));
                out.push_str(" : ");
                out.push_str(&json_of(&pair[1])?);
            }
            out.push('}');
            text_value(out)
        }
        JsonBuildArrayText => {
            let items: Vec<String> = args.iter().map(json_of).collect::<Result<_, _>>()?;
            text_value(format!("[{}]", items.join(", ")))
        }
        ToJsonText => {
            if args[0].is_null() {
                return Ok(Value::Null);
            }
            text_value(json_of(&args[0])?)
        }
        ToJson => {
            if args[0].is_null() {
                return Ok(Value::Null);
            }
            data(crate::core::jsonb::encode_text(&json_of(&args[0])?)?, DbType::JSONB)
        }
        JsonbArrayLength => {
            let document: serde_json::Value = match &args[0] {
                Value::Data { bytes, db_type: DbType::JSONB } => crate::core::jsonb::decode(bytes)?,
                other => serde_json::from_str(&text_of(other)).map_err(|e| format!("invalid input syntax for type json: {e}"))?,
            };
            match document {
                serde_json::Value::Array(items) => int_value(items.len() as i64),
                serde_json::Value::Object(_) => return Err("cannot get array length of a non-array".to_string()),
                _ => return Err("cannot get array length of a scalar".to_string()),
            }
        }
        NumNonnulls => int_value(args.iter().filter(|a| !a.is_null()).count() as i64),
        NumNulls => int_value(args.iter().filter(|a| a.is_null()).count() as i64),
        BitAnd | BitOr | BitXor | ShiftLeft | ShiftRight | BitNot => bitwise(func, args)?,
        StructOp => structural(args)?,
        ArrayCast => {
            if args[0].is_null() {
                return Ok(Value::Null);
            }
            let text = match &args[0] {
                Value::Data { bytes, db_type: DbType::ARRAY } => crate::core::value_codec::format_array(bytes)
                    .ok_or_else(|| "could not read an array".to_string())?,
                other => text_of(other),
            };
            let mut raw = crate::core::value_codec::parse_array_literal_as(&text, crate::core::value_codec::OID_TEXT)
                .ok_or_else(|| format!("malformed array literal: \"{text}\""))?;
            // An array of another type converts element by element, as that
            // type's cast does (`ARRAY[1.5, 2.25]::int[]` is `{2,2}`); its
            // text read as the new type's input would refuse `1.5`. To text,
            // only a boolean's differs from the text kept: `t` is `true`,
            // and an address's: `10.0.0.1` is `10.0.0.1/32`.
            // The element type, and the modifier when the tag carries one
            // (`expr::cast_to`).
            let (tag, modifier) = match &args[1] {
                Value::Data { bytes, .. } if bytes.len() == 5 => (
                    Some(DbType::from_byte(bytes[0])),
                    crate::core::rql::type_modifier::element_modifier(u32::from_le_bytes(
                        bytes[1..5].try_into().expect("four bytes"),
                    )),
                ),
                other => (tag_type(other), None),
            };
            if let Value::Data { bytes, db_type: DbType::ARRAY } = &args[0]
                && let Some(source) = crate::core::value_codec::array_element_type(bytes)
                && let zone = crate::core::session_zone::current()
                // In parentheses: without them the `matches!` is a condition of
                // the whole `if`, and only timestamps would be cast.
                && let stamped = (!zone.is_utc() && matches!(source, DbType::DATETIME | DbType::TIMESTAMP))
                && let Some(target) =
                    tag.clone().or_else(|| {
                        (matches!(source, DbType::BOOL | DbType::INET) || (stamped && source == DbType::DATETIME)).then_some(DbType::STRING)
                    })
                && source != target
                // (A numeric's text is what is kept, `1.50`.)
                && !(source == DbType::DECIMAL && target == DbType::STRING)
                && let Some((_, dims, elements)) = crate::core::value_codec::decode_array_dims(bytes)
            {
                let mut cast: Vec<Option<Vec<u8>>> = Vec::with_capacity(elements.len());
                for e in elements {
                    let Some(e) = e else {
                        cast.push(None);
                        continue;
                    };
                    let text = String::from_utf8_lossy(e);
                    // A numeric at the places it holds: read into the
                    // engine's nine, one with more is not a number.
                    let read = if source == DbType::DECIMAL {
                        crate::core::value_codec::own_scale_cell_any(&text)
                    } else {
                        crate::core::value_codec::encode_element(&source, &text)
                    };
                    let value = match read {
                        Some(b) => Value::Data { bytes: b, db_type: source.clone() },
                        None => text_value(text.into_owned()),
                    };
                    // One kind of timestamp from the other is moved by the
                    // session's zone.
                    let converted = if stamped {
                        crate::core::rql::zoned::element_as(value, &source, &target, zone)?
                    } else {
                        crate::core::rql::expr::cast(value, &target)?
                    };
                    cast.push((!converted.is_null()).then(|| text_of(&converted).into_bytes()));
                }
                raw = crate::core::value_codec::with_array_lower(
                    crate::core::value_codec::build_array_dims(
                        crate::core::value_codec::OID_TEXT,
                        &dims,
                        cast.iter().map(|e| e.as_deref()),
                    ),
                    &crate::core::value_codec::array_lower(bytes),
                );
            }
            match tag {
                None => data(raw, DbType::ARRAY),
                Some(element) => {
                    let held = crate::core::value_codec::hold_array_elements_to(&raw, &element, modifier, true)?;
                    data(held.unwrap_or(raw), DbType::ARRAY)
                }
            }
        }
        ArraySubscript => {
            if args[0].is_null() || args[2..].iter().any(Value::is_null) {
                return Ok(Value::Null);
            }
            let Value::Data { bytes, .. } = &args[0] else { return Ok(Value::Null) };
            let indexes = args[2..]
                .iter()
                .map(|a| crate::core::rql::expr::as_i64(a).ok_or_else(|| "array subscript must have type integer".to_string()))
                .collect::<Result<Vec<_>, _>>()?;
            // `more_syntax`'s `arg_max`: the first value `array_agg` took,
            // which is a row of the array when the values are arrays.
            let element = if indexes == [FIRST_COLLECTED] {
                crate::core::value_codec::array_first(bytes)
            } else if let [at] = indexes[..]
                && at >= COUNTED
            {
                crate::core::value_codec::array_element_counted(bytes, at - COUNTED)
            } else {
                crate::core::value_codec::array_element_at_all(bytes, &indexes)
            };
            let Some(element) = element else {
                return Err("cannot subscript a value that is not an array".to_string());
            };
            let Some(text) = element else { return Ok(Value::Null) };
            let text = String::from_utf8_lossy(&text).into_owned();
            match tag_type(&args[1]) {
                None => text_value(text),
                // A numeric element at the places it holds (`{2.00}`'s is
                // 2.00, as PostgreSQL's): read into the engine's own scale it
                // was 2, and `a[1] + 1` was 3 where PostgreSQL's is 3.00.
                Some(DbType::DECIMAL) if pgn::parse_text(&text).is_some() => {
                    numeric_value(pgn::parse_text(&text).expect("checked"))
                }
                Some(t) => match crate::core::value_codec::encode_element(&t, &text) {
                    Some(b) => data(b, t),
                    // An element its array's type would not read (none can
                    // be in a typed column): as the text it is.
                    None => text_value(text),
                },
            }
        }
        QuantifiedCmp => {
            let all = text_of(&args[3]) == "ALL";
            let op = text_of(&args[2]);
            let Value::Data { bytes, .. } = &args[1] else { return Ok(Value::Null) };
            let Some((oid, elements)) = crate::core::value_codec::decode_array(bytes) else {
                return Err("op ANY/ALL (array) requires array on right side".to_string());
            };
            let truth = |b: bool| data(vec![u8::from(b)], DbType::BOOL);
            if elements.is_empty() {
                return Ok(truth(all));
            }
            if args[0].is_null() {
                return Ok(Value::Null);
            }
            let typed = crate::core::value_codec::array_element_type(bytes);
            let left_type = args[0].db_type().cloned();
            let mut unknown = false;
            for e in elements {
                let Some(text) = e else {
                    unknown = true;
                    continue;
                };
                let text = String::from_utf8_lossy(text).into_owned();
                // The element as its array's type; an untyped array's as the
                // value's, as an untyped literal's would be (`'{1,5}'`).
                let as_type = typed.clone().or_else(|| left_type.clone().filter(|t| *t != DbType::STRING));
                let element = match as_type.and_then(|t| Some((crate::core::value_codec::encode_element(&t, &text)?, t))) {
                    Some((b, t)) => data(b, t),
                    None => text_value(text),
                };
                let Some(order) = crate::core::rql::expr::compare(&args[0], &element) else {
                    unknown = true;
                    continue;
                };
                use std::cmp::Ordering::*;
                let holds = match op.as_str() {
                    "=" => order == Equal,
                    "<>" | "!=" => order != Equal,
                    "<" => order == Less,
                    "<=" => order != Greater,
                    ">" => order == Greater,
                    ">=" => order != Less,
                    other => return Err(format!("operator {other} is not supported with ANY/ALL")),
                };
                if holds != all {
                    return Ok(truth(!all));
                }
            }
            let _ = oid;
            if unknown { Value::Null } else { truth(all) }
        }
        ArraySlice => {
            if args[0].is_null() {
                return Ok(Value::Null);
            }
            let Value::Data { bytes, .. } = &args[0] else { return Ok(Value::Null) };
            // An omitted bound is the array's own; a NULL one makes the
            // slice NULL.
            if args[1..].iter().any(Value::is_null) {
                return Ok(Value::Null);
            }
            let bound = |v: &Value| -> Result<Option<i64>, String> {
                match v {
                    Value::Data { bytes, db_type: DbType::STRING } if bytes == OPEN_BOUND => Ok(None),
                    v => crate::core::rql::expr::as_i64(v)
                        .map(Some)
                        .ok_or_else(|| "array subscript must have type integer".to_string()),
                }
            };
            let bounds = args[1..]
                .chunks(2)
                .map(|pair| Ok((bound(&pair[0])?, pair.get(1).map(&bound).transpose()?.flatten())))
                .collect::<Result<Vec<_>, String>>()?;
            match crate::core::value_codec::array_slice(bytes, &bounds) {
                Some(b) => data(b, DbType::ARRAY),
                None => return Err("cannot subscript a value that is not an array".to_string()),
            }
        }
        // `ARRAY[ARRAY[1,2], ARRAY[3,4]]`: the inner arrays, all of one
        // shape, as the rows of one more dimension.
        ArrayCtor if args.iter().any(|a| matches!(a, Value::Data { db_type: DbType::ARRAY, .. })) => {
            let mut dims: Option<Vec<usize>> = None;
            let mut lower: Vec<i32> = Vec::new();
            let mut oid = 0i32;
            let mut elements: Vec<Option<Vec<u8>>> = Vec::new();
            for a in args {
                let Value::Data { bytes, db_type: DbType::ARRAY } = a else {
                    return Err("multidimensional arrays must have array expressions with matching dimensions".to_string());
                };
                let (o, d, e) = crate::core::value_codec::decode_array_dims(bytes)
                    .ok_or_else(|| "could not read an inner array".to_string())?;
                match &dims {
                    Some(have) if *have != d || lower != crate::core::value_codec::array_lower(bytes) => {
                        return Err("multidimensional arrays must have array expressions with matching dimensions".to_string())
                    }
                    Some(_) => {}
                    None => {
                        dims = Some(d.clone());
                        lower = crate::core::value_codec::array_lower(bytes);
                        oid = o;
                    }
                }
                elements.extend(e.into_iter().map(|x| x.map(<[u8]>::to_vec)));
            }
            let inner = dims.unwrap_or_default();
            if inner.is_empty() {
                return Ok(data(crate::core::value_codec::parse_array_literal("{}").expect("empty"), DbType::ARRAY));
            }
            let mut all = vec![args.len()];
            all.extend(inner);
            lower.insert(0, 1);
            data(
                crate::core::value_codec::with_array_lower(
                    crate::core::value_codec::build_array_dims(if oid == 0 { 25 } else { oid }, &all, elements.iter().map(|e| e.as_deref())),
                    &lower,
                ),
                DbType::ARRAY,
            )
        }
        ArrayCtor => {
            // Each element as its type prints it, NULL as the null element,
            // under the elements' type OID when they share one, so the array
            // orders as that type's does (`value_codec::array_order`).
            let mut literal = String::from("{");
            for (i, a) in args.iter().enumerate() {
                if i > 0 {
                    literal.push(',');
                }
                if a.is_null() {
                    literal.push_str("NULL");
                } else {
                    literal.push_str(&array_element(&element_text(a)));
                }
            }
            literal.push('}');
            let oid = array_ctor_oid(args);
            data(
                crate::core::value_codec::parse_array_literal_as(&literal, oid)
                    .ok_or_else(|| format!("could not build the array {literal}"))?,
                DbType::ARRAY,
            )
        }
        StringToArray => {
            if args[0].is_null() {
                return Ok(Value::Null);
            }
            let text = s(0);
            let null_as = args.get(2).filter(|a| !a.is_null()).map(text_of);
            // Each part is held three times over while the array is made.
            let _room = if text.len() < 1 << 16 {
                None
            } else if args[1].is_null() {
                room_for_pieces(3 * text.len(), text.len())?
            } else if s(1).is_empty() {
                None
            } else {
                room_for_pieces(3 * text.matches(s(1).as_str()).count(), text.len())?
            };
            let parts: Vec<String> = if args[1].is_null() {
                text.chars().map(|c| c.to_string()).collect()
            } else if s(1).is_empty() {
                if text.is_empty() { Vec::new() } else { vec![text.clone()] }
            } else if text.is_empty() {
                Vec::new()
            } else {
                text.split(s(1).as_str()).map(str::to_string).collect()
            };
            let elements: Vec<String> = parts
                .iter()
                .map(|p| if null_as.as_deref() == Some(p.as_str()) { "NULL".to_string() } else { array_element(p) })
                .collect();
            let literal = format!("{{{}}}", elements.join(","));
            data(
                crate::core::value_codec::parse_array_literal(&literal).ok_or_else(|| format!("could not build the array {literal}"))?,
                DbType::ARRAY,
            )
        }
        ArrayToString => {
            if args[0].is_null() || args[1].is_null() {
                return Ok(Value::Null);
            }
            let elements = array_elements(&s(0))?;
            let null_as = args.get(2).filter(|a| !a.is_null()).map(text_of);
            let between = s(1);
            let whole = elements.iter().map(|e| between.len() + e.as_ref().or(null_as.as_ref()).map_or(0, String::len)).sum();
            let _room = room_for_pieces(elements.len(), whole)?;
            let shown: Vec<String> = elements.into_iter().filter_map(|e| e.or_else(|| null_as.clone())).collect();
            text_value(shown.join(&between))
        }
        Cardinality => match &args[0] {
            Value::Data { bytes, db_type: DbType::ARRAY } => {
                int_value(crate::core::value_codec::decode_array_dims(bytes).ok_or("could not read the array")?.2.len() as i64)
            }
            _ => int_value(array_elements(&s(0))?.len() as i64),
        },
        JsonbSet => {
            let create = args.get(3).map_or(Ok(true), bool_argument)?;
            data(crate::core::jsonb::set_path(&jsonb_of(&args[0])?, &json_path_of(&args[1])?, &jsonb_of(&args[2])?, create)?, DbType::JSONB)
        }
        JsonbInsert => {
            let after = args.get(3).map_or(Ok(false), bool_argument)?;
            data(crate::core::jsonb::insert_path(&jsonb_of(&args[0])?, &json_path_of(&args[1])?, &jsonb_of(&args[2])?, after)?, DbType::JSONB)
        }
        JsonbPretty => text_value(crate::core::jsonb::pretty(&jsonb_of(&args[0])?)?),
        Overlay => {
            let from = int_of(&args[2], "the start")?;
            match (&args[0], &args[1]) {
                (Value::Data { bytes, db_type: DbType::BYTEA }, placing) => {
                    let placing = match placing {
                        Value::Data { bytes, db_type: DbType::BYTEA } => bytes.clone(),
                        other => crate::core::value_codec::parse_bytea_literal(&text_of(other))
                            .ok_or("invalid input syntax for type bytea")?,
                    };
                    let len = args.get(3).map_or(Ok(placing.len() as i64), |l| int_of(l, "the length"))?;
                    data(overlay_units(bytes, &placing, from, len)?, DbType::BYTEA)
                }
                _ => {
                    let (text, placing): (Vec<char>, Vec<char>) = (s(0).chars().collect(), s(1).chars().collect());
                    let len = args.get(3).map_or(Ok(placing.len() as i64), |l| int_of(l, "the length"))?;
                    text_value(overlay_units(&text, &placing, from, len)?.into_iter().collect())
                }
            }
        }
        JsonbStripNulls => data(crate::core::jsonb::strip_nulls(&jsonb_of(&args[0])?)?, DbType::JSONB),
        PgGetUserById => text_value(crate::core::rql::catalog_model::user_by_id(int_of(&args[0], "the role's oid")?)),
        AclDefault => {
            let owner = crate::core::rql::catalog_model::user_by_id(int_of(&args[1], "the owner's oid")?);
            let literal = crate::core::rql::catalog_model::default_grants(&s(0), &owner)
                .ok_or_else(|| format!("unrecognized object type abbreviation: {}", s(0)))?;
            data(
                crate::core::value_codec::parse_array_literal(&literal).ok_or_else(|| format!("could not build the array {literal}"))?,
                DbType::ARRAY,
            )
        }
        // Not strict: a NULL modifier is none (`format_type(23, NULL)` is
        // `integer`), and only a NULL type is NULL.
        FormatType if args[0].is_null() => Value::Null,
        FormatType => {
            let typmod = int_of(&args[1], "the type modifier").ok();
            match crate::core::rql::catalog_model::format_type(int_of(&args[0], "the type's oid")?, typmod) {
                Some(name) => text_value(name),
                None => text_value("???".to_string()),
            }
        }
        PgGetIndexDef => {
            let column = match args.get(1) {
                Some(v) => int_of(v, "the column number")?,
                None => 0,
            };
            match crate::core::rql::catalog_model::index_definition(int_of(&args[0], "the index's oid")?, column) {
                Some(text) => text_value(text),
                None => Value::Null,
            }
        }
        PgGetConstraintDef => match crate::core::rql::catalog_model::constraint_definition(int_of(&args[0], "the constraint's oid")?) {
            Some(text) => text_value(text),
            None => Value::Null,
        },
        PgGetPartKeyDef => match crate::core::rql::catalog_model::partition_key_definition(int_of(&args[0], "the relation's oid")?) {
            Some(text) => text_value(text),
            None => Value::Null,
        },
        PgGetFunctionResult | PgGetFunctionArguments | PgGetFunctionIdentityArguments => {
            let what = match func {
                PgGetFunctionResult => "result",
                PgGetFunctionIdentityArguments => "identity",
                _ => "arguments",
            };
            match crate::core::rql::catalog_model::function_text(int_of(&args[0], "the function's oid")?, what) {
                Some(text) => text_value(text),
                None => Value::Null,
            }
        }
        // `pg_get_expr(adbin, relid)`: a stored expression is its text here.
        PgGetExpr => text_value(s(0)),
        PgEncodingToChar => text_value(if int_of(&args[0], "the encoding")? == 6 { "UTF8" } else { "" }.to_string()),
        Description => Value::Null,
        RelationIsPublishable => data(vec![crate::core::rql::catalog_model::relation_is_publishable(int_of(&args[0], "the relation's oid")?) as u8], DbType::BOOL),
        RelationIsUpdatable => {
            let oid = int_of(&args[0], "the relation's oid")?;
            let events = crate::core::rql::catalog_model::relation_is_updatable(oid, bool_argument(&args[1])?);
            data(events.to_le_bytes().to_vec(), DbType::I32)
        }
        ColumnIsUpdatable => {
            let (oid, column) = (int_of(&args[0], "the relation's oid")?, int_of(&args[1], "the column's number")?);
            let answer = crate::core::rql::catalog_model::column_is_updatable(oid, column, bool_argument(&args[2])?);
            data(vec![u8::from(answer)], DbType::BOOL)
        }
        Sha1 => {
            let sha1 = &aws_lc_rs::digest::SHA1_FOR_LEGACY_USE_ONLY;
            data(crate::core::fips::digest(sha1, &bytea_argument(&args[0])), DbType::BYTEA)
        }
        Sha224 | Sha256 | Sha384 | Sha512 => {
            use aws_lc_rs::digest::{SHA224, SHA256, SHA384, SHA512};
            let input = bytea_argument(&args[0]);
            let algorithm = match func {
                Sha224 => &SHA224,
                Sha256 => &SHA256,
                Sha384 => &SHA384,
                _ => &SHA512,
            };
            data(crate::core::fips::digest(algorithm, &input), DbType::BYTEA)
        }
        ConvertTo | ConvertFrom => {
            let encoding = s(1).to_ascii_uppercase().replace(['-', '_'], "");
            let ascii = encoding == "SQLASCII";
            // LATIN1 is Unicode's first 256 code points, one byte each.
            if matches!(encoding.as_str(), "LATIN1" | "ISO88591") {
                if func == ConvertTo {
                    let mut out = Vec::new();
                    for c in s(0).chars() {
                        match u8::try_from(u32::from(c)) {
                            Ok(byte) => out.push(byte),
                            Err(_) => {
                                let mut utf8 = [0u8; 4];
                                let shown: Vec<String> =
                                    c.encode_utf8(&mut utf8).bytes().map(|b| format!("0x{b:02x}")).collect();
                                return Err(format!(
                                    "character with byte sequence {} in encoding \"UTF8\" has no equivalent in \
                                     encoding \"LATIN1\"",
                                    shown.join(" ")
                                ));
                            }
                        }
                    }
                    return Ok(data(out, DbType::BYTEA));
                }
                return Ok(text_value(bytea_argument(&args[0]).iter().map(|b| char::from(*b)).collect()));
            }
            // UTF-16 little-endian: SQL Server's nvarchar bytes, for its
            // front end's CAST(N'…' AS varbinary) and HASHBYTES. Not one of
            // PostgreSQL's encodings.
            if encoding == "UTF16LE" {
                if func == ConvertTo {
                    return Ok(data(s(0).encode_utf16().flat_map(u16::to_le_bytes).collect(), DbType::BYTEA));
                }
                let bytes = bytea_argument(&args[0]);
                let units: Vec<u16> = bytes.chunks(2).map(|c| u16::from_le_bytes([c[0], *c.get(1).unwrap_or(&0)])).collect();
                return Ok(text_value(String::from_utf16_lossy(&units)));
            }
            if encoding != "UTF8" && !ascii {
                return Err(format!("conversion to or from encoding \"{}\" is not supported here", s(1)));
            }
            if func == ConvertTo {
                let text = s(0);
                if ascii && !text.is_ascii() {
                    return Err(format!("character not representable in encoding \"SQL_ASCII\": {text}"));
                }
                data(text.into_bytes(), DbType::BYTEA)
            } else {
                let bytes = bytea_argument(&args[0]);
                text_value(String::from_utf8(bytes).map_err(|_| "invalid byte sequence for encoding \"UTF8\"".to_string())?)
            }
        }
        // What a PL/pgSQL function returns is a text, of a name or an oid.
        RegclassName | RegtypeName | RegprocName | RegprocedureName | RegoperName | RegoperatorName | RegcollationName
        | RegdictionaryName | RegroleName | RegnamespaceName
            if matches!(&args[0], Value::Data { db_type: DbType::STRING, .. }) && s(0).parse::<u32>().is_ok() =>
        {
            let oid = i64::from(s(0).parse::<u32>().map_err(|e| e.to_string())?);
            return call_inner(func, &[data(oid.to_le_bytes().to_vec(), DbType::I64)]);
        }
        // (A `regclass` cast on the way is the name already.)
        RegclassName if matches!(&args[0], Value::Data { db_type: DbType::STRING, .. }) => text_value(s(0)),
        // Nor is a text the type's own name: `int4` is `integer`.
        RegtypeName if matches!(&args[0], Value::Data { db_type: DbType::STRING, .. }) => {
            let text = s(0);
            let named = match crate::core::rql::reg_casts::type_oid(&text) {
                0 => None,
                oid => crate::core::rql::catalog_model::format_type(oid, None),
            };
            text_value(named.unwrap_or(text))
        }
        RegclassName => text_value(crate::core::rql::catalog_model::regclass_name(int_of(&args[0], "the relation's oid")?)),
        // An oid no type has is shown as the number, as PostgreSQL shows it.
        RegtypeName => {
            let oid = int_of(&args[0], "the type's oid")?;
            text_value(crate::core::rql::catalog_model::format_type(oid, None).unwrap_or_else(|| oid.to_string()))
        }
        // `typinput` and its kin are the names already.
        RegprocName | RegprocedureName if matches!(&args[0], Value::Data { db_type: DbType::STRING, .. }) => text_value(s(0)),
        RegprocName | RegprocedureName => {
            let oid = int_of(&args[0], "the function's oid")?;
            text_value(crate::core::rql::catalog_model::routine_name(oid, func == RegprocedureName)?)
        }
        RegprocOid => {
            let oid = match &args[0] {
                Value::Data { db_type: DbType::STRING, .. } => crate::core::rql::catalog_model::function_named(&s(0)),
                number => int_of(number, "the function's oid")?,
            };
            data(oid.to_le_bytes().to_vec(), DbType::I64)
        }
        RegoperName | RegoperatorName | RegcollationName | RegdictionaryName | RegroleName | RegnamespaceName
            if matches!(&args[0], Value::Data { db_type: DbType::STRING, .. }) =>
        {
            text_value(s(0))
        }
        RegoperName | RegoperatorName => {
            text_value(crate::core::rql::catalog_model::operator_name(int_of(&args[0], "the operator's oid")?, func == RegoperatorName))
        }
        RegcollationName => text_value(crate::core::rql::catalog_model::collation_name(int_of(&args[0], "the collation's oid")?)),
        RegdictionaryName => text_value(crate::core::rql::catalog_model::dictionary_name(int_of(&args[0], "the dictionary's oid")?)),
        RegroleName => text_value(crate::core::rql::catalog_model::role_shown(int_of(&args[0], "the role's oid")?)),
        RegnamespaceName => text_value(crate::core::rql::catalog_model::namespace_shown(int_of(&args[0], "the schema's oid")?)),
        RegtypeNames => {
            use crate::core::value_codec::{format_array, parse_array_literal, with_array_lower};
            let (list, vector) = match &args[0] {
                Value::Data { db_type: DbType::STRING, .. } => (s(0), true),
                Value::Data { bytes, .. } => (format_array(bytes).ok_or("an array of oids was expected")?, false),
                Value::Null => return Ok(Value::Null),
            };
            let list = list.rsplit('=').next().unwrap_or_default().trim_matches(['{', '}']);
            let mut names = Vec::new();
            for oid in list.split([' ', ',']).filter(|oid| !oid.is_empty()) {
                names.push(match oid.parse::<i64>() {
                    Ok(oid) => {
                        let name = crate::core::rql::catalog_model::format_type(oid, None).unwrap_or_else(|| oid.to_string());
                        format!("\"{}\"", name.replace('\\', "\\\\").replace('"', "\\\""))
                    }
                    Err(_) if oid.eq_ignore_ascii_case("NULL") => "NULL".to_string(),
                    Err(_) => return Err(format!("invalid input syntax for type oid: \"{oid}\"")),
                });
            }
            let built = parse_array_literal(&format!("{{{}}}", names.join(","))).ok_or("the types could not be read")?;
            data(if vector && !names.is_empty() { with_array_lower(built, &[0]) } else { built }, DbType::ARRAY)
        }
        NextVal | CurrVal | SetVal | LastVal => {
            use crate::core::rql::sequence;
            let database = sequence::session::database()
                .ok_or_else(|| "sequence functions are not available in this context".to_string())?;
            let name = if func == LastVal { String::new() } else { sequence::sequence_name_of(&s(0)) };
            match func {
                NextVal => sequence::session::may_call("nextval", &name)?,
                CurrVal => sequence::session::may_call("currval", &name)?,
                SetVal => sequence::session::may_call("setval", &name)?,
                _ => {}
            }
            let value = match func {
                NextVal => sequence::next_called(database, &name)?,
                CurrVal => sequence::session::current(&name)?,
                LastVal => sequence::session::last()?,
                _ => {
                    let is_called = match args.get(2) {
                        Some(Value::Data { bytes, db_type: DbType::BOOL }) => bytes.first().is_some_and(|b| *b != 0),
                        Some(other) => text_of(other).eq_ignore_ascii_case("true") || text_of(other) == "t",
                        None => true,
                    };
                    sequence::set_value(database, &name, int_of(&args[1], "the value")?, is_called)?
                }
            };
            data(value.to_le_bytes().to_vec(), DbType::I64)
        }
        TimezoneToLocal | TimezoneToUtc => {
            let Value::Data { bytes, .. } = &args[1] else {
                return Ok(Value::Null);
            };
            let us = i64::from_le_bytes(bytes.get(..8).and_then(|b| b.try_into().ok()).ok_or("could not read the timestamp")?);
            let shifted = shift_zone(us, &zone_of(&args[0])?, func == TimezoneToLocal)?;
            data(shifted.to_le_bytes().to_vec(), DbType::DATETIME)
        }
        ArrayAppend | ArrayPrepend | ArrayCat => {
            let name = match func {
                ArrayAppend => "array_append",
                ArrayPrepend => "array_prepend",
                _ => "array_cat",
            };
            // An array argument: its bytes, or `None` for a NULL one.
            let array = |v: &Value| -> Result<Option<Vec<u8>>, String> {
                match v {
                    Value::Data { bytes, db_type: DbType::ARRAY } => Ok(Some(bytes.clone())),
                    v if v.is_null() => Ok(None),
                    _ => Err(format!("function {name} needs an array where it was given {}", text_of(v))),
                }
            };
            // An element argument, as a one-element array (a NULL one too).
            let element = |v: &Value| -> Result<Vec<u8>, String> {
                match call(ArrayCtor, std::slice::from_ref(v))? {
                    Value::Data { bytes, db_type: DbType::ARRAY } => Ok(bytes),
                    _ => Err(format!("{name}: could not make an array of the element")),
                }
            };
            // A timestamp under the array's own kind of it: a value does not
            // say in a session under UTC which of the two it is.
            let held = |array: &Option<Vec<u8>>, one: Vec<u8>| -> Result<Vec<u8>, String> {
                use crate::core::value_codec::{array_element_type, hold_array_elements};
                match (array.as_deref().and_then(array_element_type), array_element_type(&one)) {
                    (Some(kind @ (DbType::TIMESTAMP | DbType::DATETIME)), Some(DbType::DATETIME))
                        if crate::core::session_zone::current().is_utc() =>
                    {
                        Ok(hold_array_elements(&one, &kind)?.unwrap_or(one))
                    }
                    _ => Ok(one),
                }
            };
            let (a, b) = match func {
                ArrayAppend => {
                    let array = array(&args[0])?;
                    let one = held(&array, element(&args[1])?)?;
                    (array, Some(one))
                }
                ArrayPrepend => {
                    let array = array(&args[1])?;
                    let one = held(&array, element(&args[0])?)?;
                    (Some(one), array)
                }
                _ => (array(&args[0])?, array(&args[1])?),
            };
            match func {
                ArrayAppend => a.as_deref().map_or(Ok(()), crate::core::value_codec::takes_an_element)?,
                ArrayPrepend => b.as_deref().map_or(Ok(()), crate::core::value_codec::takes_an_element)?,
                _ => {}
            }
            // An array an element is put before starts where it did.
            let lower = match (func, &b) {
                (ArrayPrepend, Some(b)) => crate::core::value_codec::array_lower(b),
                _ => Vec::new(),
            };
            match (a, b) {
                (None, None) => Value::Null,
                (Some(only), None) | (None, Some(only)) => data(only, DbType::ARRAY),
                (Some(a), Some(b)) => {
                    data(crate::core::value_codec::with_array_lower(crate::core::value_codec::array_cat(&a, &b)?, &lower), DbType::ARRAY)
                }
            }
        }
        // Answered by `range_call` above.
        RangeLower | RangeUpper | RangeIsEmpty | RangeLowerInc | RangeUpperInc | RangeLowerInf | RangeUpperInf
        | RangeMerge | Int4Range | Int8Range | NumRange | DateRange | TsRange | TstzRange | DomainValue => {
            unreachable!("range functions are answered by range_call")
        }
        SearchTerms | SearchTermsSimple | SearchVector | SearchVectorLater | SearchStore | SearchMatch | SearchScore
        | SearchHighlight | SearchSnippet | JsCall | SignalBackend | Kept | KeptAgain | More(_) => {
            unreachable!("search functions, a JavaScript call and a described function are answered first")
        }
    })
}

/// `numeric_sqrt`: the root at PostgreSQL's result scale, at least sixteen
/// significant digits and never fewer places than the argument shows.
fn numeric_sqrt(n: &WideNum) -> Result<AnyNum, String> {
    // The argument's weight in base-10000 digits, as `NumericVar.weight`
    // (zero's is 0).
    let weight = if n.is_zero() { 0 } else { n.leading_exponent().div_euclid(4) };
    let sweight = (weight + 1) * 4 / 2 - 1;
    let rscale = (16 - sweight).max(n.s as i64).clamp(0, 1000) as u32;
    n.sqrt_at(rscale).map(AnyNum::from).ok_or_else(|| "numeric out of range".to_string())
}

/// The memory a concatenation of all of `args` takes.
fn room_for_all(args: &[Value]) -> Result<Option<crate::core::large_memory::Room>, String> {
    let all: usize = args.iter().map(|a| if let Value::Data { bytes, .. } = a { bytes.len() } else { 0 }).sum();
    crate::core::large_memory::room_for_value(all as u64, 0)
}

fn quote_literal(text: &str) -> String {
    let escaped = text.replace('\'', "''");
    if text.contains('\\') {
        format!("E'{}'", escaped.replace('\\', "\\\\"))
    } else {
        format!("'{escaped}'")
    }
}

/// `format(fmt, …)`: `%s` (NULL as nothing), `%I` (an identifier, quoted
/// as needed), `%L` (a literal, NULL as `NULL`) and `%%`, each as
/// PostgreSQL's `text_format` reads it: `%[position$][flags][width]type`.
/// `position` is `n$`; the only flag is `-` (left-justify); the width is
/// digits (`%04s` is a width of 4: `0` is no flag there, so the pad is
/// spaces), `*` (the next argument) or `*n$` (the n-th), and a negative
/// width taken from an argument left-justifies.
fn format_text(args: &[Value]) -> Result<String, String> {
    if args[0].is_null() {
        return Ok(String::new());
    }
    let fmt: Vec<char> = text_of(&args[0]).chars().collect();
    let unterminated = || "unterminated format() type specifier".to_string();
    // Digits at `fmt[*i..]`, if any, as PostgreSQL's
    // `text_format_parse_digits`: leading zeros are allowed.
    let digits = |i: &mut usize| -> Result<Option<usize>, String> {
        let start = *i;
        let mut n: usize = 0;
        while let Some(d) = fmt.get(*i).and_then(|c| c.to_digit(10)) {
            n = n
                .checked_mul(10)
                .and_then(|n| n.checked_add(d as usize))
                .filter(|&n| n <= i32::MAX as usize)
                .ok_or("number is out of range")?;
            *i += 1;
        }
        Ok((*i > start).then_some(n))
    };
    let zero_position = || "format specifies argument 0, but arguments are numbered from 1".to_string();
    let mut out = String::new();
    let mut room = crate::core::large_memory::Growth::default();
    // The argument the next unnumbered specifier takes (`args[0]` is the
    // format itself).
    let mut next = 1usize;
    let mut i = 0;
    while i < fmt.len() {
        if fmt[i] != '%' {
            out.push(fmt[i]);
            i += 1;
            continue;
        }
        i += 1;
        if *fmt.get(i).ok_or_else(unterminated)? == '%' {
            out.push('%');
            i += 1;
            continue;
        }
        let mut position = None;
        let mut left = false;
        let mut width: usize = 0;
        // `Some(None)`: `*`, the next argument; `Some(Some(n))`: `*n$`.
        let mut width_arg: Option<Option<usize>> = None;
        let first = digits(&mut i)?;
        let plain_width = match first {
            Some(n) if fmt.get(i) == Some(&'$') => {
                if n == 0 {
                    return Err(zero_position());
                }
                position = Some(n);
                i += 1;
                false
            }
            // Digits with no `$`: a width straight before the type.
            Some(n) => {
                width = n;
                true
            }
            None => false,
        };
        if !plain_width {
            while fmt.get(i) == Some(&'-') {
                left = true;
                i += 1;
            }
            if fmt.get(i) == Some(&'*') {
                i += 1;
                match digits(&mut i)? {
                    Some(_) if fmt.get(i) != Some(&'$') => {
                        return Err("width argument position must be ended by \"$\"".to_string());
                    }
                    Some(0) => return Err(zero_position()),
                    Some(n) => {
                        i += 1;
                        width_arg = Some(Some(n));
                    }
                    None => width_arg = Some(None),
                }
            } else if let Some(n) = digits(&mut i)? {
                width = n;
            }
        }
        let kind = *fmt.get(i).ok_or_else(unterminated)?;
        if !matches!(kind, 's' | 'I' | 'L') {
            return Err(format!("unrecognized format() type specifier \"{kind}\""));
        }
        i += 1;
        if let Some(at) = width_arg {
            let at = at.unwrap_or(next);
            let arg = args.get(at).ok_or("too few arguments for format()")?;
            next = at + 1;
            // A NULL width is no width.
            if !arg.is_null() {
                let w = int_of(arg, "the format() width")?;
                let w = i32::try_from(w).map_err(|_| "integer out of range".to_string())?;
                if w < 0 {
                    left = true;
                }
                width = w.checked_abs().ok_or("number is out of range")? as usize;
            }
        }
        let at = position.unwrap_or(next);
        next = at + 1;
        let arg = args.get(at).ok_or("too few arguments for format()")?;
        let text = match kind {
            's' => {
                if arg.is_null() {
                    String::new()
                } else {
                    text_of(arg)
                }
            }
            'I' => {
                if arg.is_null() {
                    return Err("null values cannot be formatted as an SQL identifier".to_string());
                }
                let name = text_of(arg);
                let bare = name.chars().next().is_some_and(|c| c.is_ascii_lowercase() || c == '_')
                    && name.chars().all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_')
                    && !crate::core::rql::catalog_views::is_quoted_word(&name);
                if bare { name } else { format!("\"{}\"", name.replace('"', "\"\"")) }
            }
            _ => {
                if arg.is_null() {
                    "NULL".to_string()
                } else {
                    quote_literal(&text_of(arg))
                }
            }
        };
        // The pad counts characters, as PostgreSQL's `pg_mbstrlen`.
        let pad = width.saturating_sub(text.chars().count());
        // A width is a number of the client's, up to 2 GB for each `%s`.
        room.reach_value((out.len() + pad + text.len()) as u64)?;
        if !left {
            out.extend(std::iter::repeat_n(' ', pad));
        }
        out.push_str(&text);
        if left {
            out.extend(std::iter::repeat_n(' ', pad));
        }
    }
    Ok(out)
}

/// `regexp_replace`: the first match, or every one with flag `g`; `\n` in
/// the replacement is the n-th group and `\&` the whole match. Refused for
/// a pattern whose match boundaries the translated regex may not place
/// where PostgreSQL's longest-match engine does: alternation, a lazy
/// quantifier, or a quantified group.
fn regexp_replace(text: &str, pattern: &str, replacement: &str, flags: &str) -> Result<Value, String> {
    let quantified_group = {
        let b = pattern.as_bytes();
        (0..b.len()).any(|i| b[i] == b')' && matches!(b.get(i + 1), Some(b'*' | b'+' | b'?' | b'{')))
    };
    if pattern.contains('|') || pattern.contains("*?") || pattern.contains("+?") || pattern.contains("??") || quantified_group {
        return Err(format!(
            "regexp_replace with the pattern '{pattern}' is not supported yet: alternation, a lazy quantifier and a \
             quantified group may match differently here"
        ));
    }
    let global = flags.contains('g');
    let compile_flags: String = flags.chars().filter(|c| *c != 'g').collect();
    let re = crate::core::rql::pg_regex::compile_cached(pattern, &compile_flags).map_err(|e| e.message())?;
    match re.replace(text, replacement, global)? {
        Some(out) => Ok(text_value(out)),
        None => Err(format!("regexp_replace over non-ASCII text with the pattern '{pattern}' is not supported yet")),
    }
}

/// `regexp_count`, `regexp_substr` and `regexp_split_to_array`, with the
/// match boundaries `regexp_replace` vouches for (`exact_boundaries`).
fn regexp_spans_call(func: PgFunc, args: &[Value]) -> Result<Value, String> {
    use PgFunc::*;
    let name = match func {
        RegexpCount => "regexp_count",
        RegexpSubstr => "regexp_substr",
        _ => "regexp_split_to_array",
    };
    let text = text_of(&args[0]);
    let pattern = text_of(&args[1]);
    exact_boundaries(name, &pattern)?;
    // The 1-based character the search starts at, and the flags, where each
    // function takes them.
    let (start, flags, nth, group) = match func {
        RegexpCount => (args.get(2).map(|a| int_of(a, "the start")).transpose()?.unwrap_or(1), args.get(3).map(text_of).unwrap_or_default(), 1, 0),
        RegexpSubstr => (
            args.get(2).map(|a| int_of(a, "the start")).transpose()?.unwrap_or(1),
            args.get(4).map(text_of).unwrap_or_default(),
            args.get(3).map(|a| int_of(a, "the occurrence")).transpose()?.unwrap_or(1),
            args.get(5).map(|a| int_of(a, "the subexpression")).transpose()?.unwrap_or(0),
        ),
        _ => (1, args.get(2).map(text_of).unwrap_or_default(), 1, 0),
    };
    if start < 1 {
        return Err(format!("invalid value for parameter \"start\": {start}"));
    }
    if nth < 1 {
        return Err(format!("invalid value for parameter \"n\": {nth}"));
    }
    if group < 0 {
        return Err(format!("invalid value for parameter \"subexpr\": {group}"));
    }
    if flags.contains('g') {
        return Err(format!("{name}() does not support the \"global\" option"));
    }
    let re = crate::core::rql::pg_regex::compile_cached(&pattern, &flags).map_err(|e| e.message())?;
    let from = text.char_indices().nth(start as usize - 1).map(|(b, _)| b).unwrap_or(text.len());
    let spans = re
        .spans(&text, from)
        .ok_or_else(|| format!("{name} over non-ASCII text with the pattern '{pattern}' is not supported yet"))?;
    Ok(match func {
        RegexpCount => int_value(spans.len() as i64),
        RegexpSubstr => match spans.get(nth as usize - 1).and_then(|groups| groups.get(group as usize).copied().flatten()) {
            Some((a, b)) => text_value(text[a..b].to_string()),
            None => Value::Null,
        },
        _ => {
            // PostgreSQL's rule: a zero-length match at the start or the
            // end of the text, or right after the previous match, splits
            // nothing.
            let mut pieces: Vec<String> = Vec::new();
            let mut last = 0usize;
            for groups in &spans {
                let Some((a, b)) = groups[0] else { continue };
                if a == b && (a == 0 || a == text.len() || a == last) {
                    continue;
                }
                pieces.push(text[last..a].to_string());
                last = b;
            }
            pieces.push(text[last..].to_string());
            let items: Vec<Value> = pieces.into_iter().map(text_value).collect();
            call(ArrayCtor, &items)?
        }
    })
}

/// The patterns whose match boundaries the translated regex places where
/// PostgreSQL's longest-match engine does: refused, as `regexp_replace`
/// refuses them, with alternation, a lazy quantifier or a quantified group.
fn exact_boundaries(name: &str, pattern: &str) -> Result<(), String> {
    let b = pattern.as_bytes();
    let quantified_group = (0..b.len()).any(|i| b[i] == b')' && matches!(b.get(i + 1), Some(b'*' | b'+' | b'?' | b'{')));
    if pattern.contains('|') || pattern.contains("*?") || pattern.contains("+?") || pattern.contains("??") || quantified_group {
        return Err(format!(
            "{name} with the pattern '{pattern}' is not supported yet: alternation, a lazy quantifier and a quantified \
             group may match differently here"
        ));
    }
    Ok(())
}

/// The one-dimensional array functions over a stored array's elements.
fn array_call(func: PgFunc, args: &[Value]) -> Result<Value, String> {
    use PgFunc::*;
    let Value::Data { bytes: raw, db_type: DbType::ARRAY } = &args[0] else {
        return Err("the first argument must be an array".to_string());
    };
    let (oid, dims, elements) = crate::core::value_codec::decode_array_dims(raw).ok_or("could not read the array")?;
    let lower = crate::core::value_codec::array_lower(raw);
    let first = lower.first().map_or(1, |lo| i64::from(*lo));
    let multi = dims.len() > 1;
    // An element argument as the array's elements are held: its text.
    let probe = |v: &Value| -> Option<Vec<u8>> { (!v.is_null()).then(|| element_text(v).into_bytes()) };
    let same = |e: Option<&[u8]>, p: &Option<Vec<u8>>| match (e, p) {
        (None, None) => true,
        (Some(e), Some(p)) => crate::core::value_codec::array_elements_equal(oid, e, p),
        _ => false,
    };
    let rebuilt = |items: Vec<Option<&[u8]>>| {
        let dims: Vec<usize> = if items.is_empty() { Vec::new() } else { vec![items.len()] };
        let built = crate::core::value_codec::build_array_dims(oid, &dims, items.into_iter());
        data(if func == TrimArray { built } else { crate::core::value_codec::with_array_lower(built, &lower) }, DbType::ARRAY)
    };
    Ok(match func {
        ArrayUpper | ArrayLower => {
            let dim = int_of(&args[1], "the dimension")?;
            match usize::try_from(dim).ok().filter(|d| *d >= 1).and_then(|d| dims.get(d - 1).zip(lower.get(d - 1))) {
                Some((len, lo)) if func == ArrayUpper => int_value(i64::from(*lo) + *len as i64 - 1),
                Some((_, lo)) => int_value(i64::from(*lo)),
                None => Value::Null,
            }
        }
        ArrayDims => {
            if dims.is_empty() {
                Value::Null
            } else {
                text_value(dims.iter().zip(&lower).map(|(d, lo)| format!("[{lo}:{}]", i64::from(*lo) + *d as i64 - 1)).collect())
            }
        }
        _ if multi => return Err("searching for elements in multidimensional arrays is not supported".to_string()),
        ArrayPosition => {
            let p = probe(&args[1]);
            let from = args.get(2).map(|a| int_of(a, "the start")).transpose()?.unwrap_or(first).saturating_sub(first).max(0) as usize;
            match elements.iter().enumerate().skip(from).find(|(_, e)| same(**e, &p)) {
                Some((i, _)) => int_value(first + i as i64),
                None => Value::Null,
            }
        }
        ArrayRemove => {
            let p = probe(&args[1]);
            rebuilt(elements.iter().copied().filter(|e| !same(*e, &p)).collect())
        }
        ArrayReplace => {
            let (from, to) = (probe(&args[1]), probe(&args[2]));
            let items: Vec<Option<&[u8]>> = elements.iter().map(|e| if same(*e, &from) { to.as_deref() } else { *e }).collect();
            rebuilt(items)
        }
        _ => {
            let n = int_of(&args[1], "the number of elements")?;
            if n < 0 || n as usize > elements.len() {
                return Err("number of elements to trim must be between 0 and the array's length".to_string());
            }
            rebuilt(elements[..elements.len() - n as usize].to_vec())
        }
    })
}

/// What is added to a subscript that counts an array's elements from 1,
/// through every dimension, as `unnest` in a select list reads them
/// (`sql_scan::expand_array_calls`). No subscript a statement writes is as
/// large: PostgreSQL's are integers.
pub(crate) const COUNTED: i64 = 1 << 61;

/// A slice's bound that is not written, which no value a bound computes to is.
pub(crate) const OPEN_BOUND: &[u8] = b":";

/// The subscript that asks for the first value an `array_agg` collected,
/// one array of it when they are arrays. PostgreSQL answers NULL for such a
/// place in any array, so no written statement means it.
pub(crate) const FIRST_COLLECTED: i64 = -i64::MAX;

/// A JSON value's text for `v`, as `to_json` writes it.
pub(crate) fn json_of(v: &Value) -> Result<String, String> {
    Ok(match v {
        Value::Null => "null".to_string(),
        Value::Data { bytes, db_type } => match db_type {
            DbType::BOOL => if bytes.first().is_some_and(|b| *b != 0) { "true" } else { "false" }.to_string(),
            // A `json` argument, marked by the caller: its text as written.
            DbType::JSONTEXT => String::from_utf8_lossy(bytes).into_owned(),
            DbType::JSONB => {
                let mut out = Vec::new();
                crate::core::jsonb::render_text_into(bytes, &mut out)?;
                String::from_utf8(out).map_err(|e| e.to_string())?
            }
            DbType::I8 | DbType::I16 | DbType::I32 | DbType::I64 | DbType::U8 | DbType::U16 | DbType::U32 | DbType::U64
            | DbType::I128 | DbType::U128 | DbType::DECIMAL => text_of(v),
            DbType::F32 | DbType::F64 => {
                let t = text_of(v);
                if t.parse::<f64>().is_ok_and(f64::is_finite) { t } else { json_string(&t) }
            }
            DbType::DATETIME | DbType::TIMESTAMP => json_string(&text_of(v).replacen(' ', "T", 1)),
            DbType::ARRAY => more::array_json(v)?,
            DbType::RECORD => crate::core::rql::records::json(bytes)?,
            _ => json_string(&text_of(v)),
        },
    })
}

fn json_string(text: &str) -> String {
    serde_json::to_string(text).unwrap_or_else(|_| "\"\"".to_string())
}

/// One element of an array's text as `array_out` writes it.
/// The element type `a[i]`'s tag argument names; `None` for text.
fn tag_type(tag: &Value) -> Option<DbType> {
    match tag {
        Value::Data { bytes, .. } if bytes.len() == 1 => Some(DbType::from_byte(bytes[0])),
        _ => None,
    }
}

/// The type `a[i]` is described as: its tag's.
fn subscript_type(args: &[crate::core::rql::expr::Expr]) -> DbType {
    match args.get(1) {
        Some(crate::core::rql::expr::Expr::Literal { bytes, .. }) if bytes.len() == 1 => DbType::from_byte(bytes[0]),
        _ => DbType::STRING,
    }
}

/// The element OID of `ARRAY[…]` over `args`: their type when every
/// non-NULL one shares it (integers of any width as `bigint`, which orders
/// them alike), the other's where integers are beside NUMERICs or doubles,
/// text's otherwise. (As text, `to_json(ARRAY[1.50, 2])` was `["1.50","2"]`
/// and `array_position(ARRAY[1.50, 2], 1.5)` NULL.)
fn array_ctor_oid(args: &[Value]) -> i32 {
    let int = |t: &DbType| matches!(t, DbType::I8 | DbType::I16 | DbType::I32 | DbType::I64 | DbType::U8 | DbType::U16 | DbType::U32);
    let mut common: Option<DbType> = None;
    for t in args.iter().filter_map(Value::db_type) {
        let t = if int(t) { DbType::I64 } else { t.clone() };
        common = Some(match common {
            None => t,
            Some(c) if c == t => c,
            Some(DbType::I64) if matches!(t, DbType::DECIMAL | DbType::F64) => t,
            Some(c @ (DbType::DECIMAL | DbType::F64)) if t == DbType::I64 => c,
            Some(_) => return 25,
        });
    }
    common.map_or(25, |t| crate::core::value_codec::array_oid_for(&t))
}

fn array_element(text: &str) -> String {
    let quote = text.is_empty()
        || text.eq_ignore_ascii_case("NULL")
        || text.chars().any(|c| matches!(c, '{' | '}' | ',' | '"' | '\\') || c.is_whitespace());
    if !quote {
        return text.to_string();
    }
    format!("\"{}\"", text.replace('\\', "\\\\").replace('"', "\\\""))
}

/// [`array_elements`], for the table functions (`unnest`).
pub fn array_elements_of(text: &str) -> Result<Vec<Option<String>>, String> {
    array_elements(text)
}

/// The elements of a one-dimensional array's text, `None` for a NULL.
fn array_elements(text: &str) -> Result<Vec<Option<String>>, String> {
    // Every element, in row-major order, however many dimensions it has:
    // `cardinality`, `array_to_string` and `unnest` read a multidimensional
    // array flat, as PostgreSQL's do.
    crate::core::value_codec::parse_nested_array(text)
        .map(|parsed| parsed.elements)
        .ok_or_else(|| format!("malformed array literal: \"{text}\""))
}

/// Days since 1970-01-01 of a calendar date, refusing one that is not.
fn days_of(y: i64, m: i64, d: i64) -> Result<i64, String> {
    let ok = (1..=12).contains(&m) && d >= 1 && d <= crate::core::value_codec::days_in_month(y, m as u32) as i64;
    if !ok || y == 0 {
        return Err(format!("date field value out of range: {y}-{m:02}-{d:02}"));
    }
    Ok(crate::core::value_codec::days_from_civil(y, m as u32, d as u32))
}

fn date_bytes(y: i64, m: i64, d: i64) -> Result<Vec<u8>, String> {
    let days = days_of(y, m, d)? - crate::core::pg_types::PG_EPOCH_DAYS as i64;
    Ok(i32::try_from(days).map_err(|_| "date out of range")?.to_be_bytes().to_vec())
}

/// A timestamp or date argument as microseconds since 1970.
fn timestamp_of(v: &Value) -> Result<i64, String> {
    // An infinity has no fields, and no distance to another time.
    if let Value::Data { bytes, db_type } = v
        && crate::core::date_input::infinity_of(db_type, bytes).is_some()
    {
        return Err("timestamp out of range: a function of an infinite date or timestamp is not supported".to_string());
    }
    match v {
        Value::Data { bytes, db_type: DbType::DATE } => {
            let days = i32::from_be_bytes(bytes.as_slice().try_into().map_err(|_| "a date could not be read")?);
            Ok((days as i64 + crate::core::pg_types::PG_EPOCH_DAYS as i64) * 86_400_000_000)
        }
        Value::Data { bytes, db_type: DbType::DATETIME | DbType::TIMESTAMP } => {
            Ok(i64::from_le_bytes(bytes.as_slice().try_into().map_err(|_| "a timestamp could not be read")?))
        }
        other => crate::core::value_codec::parse_timestamp_local_us(&text_of(other))
            .ok_or_else(|| crate::core::value_codec::refusal_message(&DbType::TIMESTAMP, &text_of(other))),
    }
}

struct Fields {
    year: i64,
    month: i64,
    day: i64,
    hour: i64,
    minute: i64,
    second: i64,
    micros: i64,
}

fn fields_of(us: i64) -> Fields {
    let secs = us.div_euclid(1_000_000);
    let days = secs.div_euclid(86_400);
    let tod = secs.rem_euclid(86_400);
    let (y, m, d) = crate::core::value_codec::civil_from_days(days);
    Fields {
        year: y,
        month: m as i64,
        day: d as i64,
        hour: tod / 3600,
        minute: tod % 3600 / 60,
        second: tod % 60,
        micros: us.rem_euclid(1_000_000),
    }
}

/// `age(later, earlier)`, as PostgreSQL's `timestamp_age`: the difference
/// field by field, each negative field borrowed from the next, a negative
/// day count from the month the borrow crosses.
fn age(later: i64, earlier: i64) -> crate::core::pg_types::Interval {
    let (t1, t2) = (fields_of(later), fields_of(earlier));
    let mut f = [
        t1.micros - t2.micros,
        t1.second - t2.second,
        t1.minute - t2.minute,
        t1.hour - t2.hour,
        t1.day - t2.day,
        t1.month - t2.month,
        t1.year - t2.year,
    ];
    let flip = later < earlier;
    if flip {
        for v in f.iter_mut() {
            *v = -*v;
        }
    }
    while f[0] < 0 {
        f[0] += 1_000_000;
        f[1] -= 1;
    }
    while f[1] < 0 {
        f[1] += 60;
        f[2] -= 1;
    }
    while f[2] < 0 {
        f[2] += 60;
        f[3] -= 1;
    }
    while f[3] < 0 {
        f[3] += 24;
        f[4] -= 1;
    }
    while f[4] < 0 {
        let (y, m) = if flip { (t1.year, t1.month) } else { (t2.year, t2.month) };
        f[4] += crate::core::value_codec::days_in_month(y, m as u32) as i64;
        f[5] -= 1;
    }
    while f[5] < 0 {
        f[5] += 12;
        f[6] -= 1;
    }
    if flip {
        for v in f.iter_mut() {
            *v = -*v;
        }
    }
    crate::core::pg_types::Interval {
        months: (f[6] * 12 + f[5]) as i32,
        days: f[4] as i32,
        micros: ((f[3] * 60 + f[2]) * 60 + f[1]) * 1_000_000 + f[0],
    }
}

const MONTHS: [&str; 12] =
    ["January", "February", "March", "April", "May", "June", "July", "August", "September", "October", "November", "December"];
const DAYS: [&str; 7] = ["Sunday", "Monday", "Tuesday", "Wednesday", "Thursday", "Friday", "Saturday"];

/// A template's patterns: PostgreSQL's keyword table (`DCH_keywords` in
/// `formatting.c`), in its order, which puts the longer of two patterns
/// sharing a start first (`HH24` before `HH`, `IYYY` before `IY`). Each is
/// spelled in capitals or all lower case (`yyyy-mm-dd` is a template), and a
/// few in title case; any other spelling is text. Whatever is no pattern is
/// copied as written, which is why one missing here came back as its own
/// letters (`to_char(d, 'WW')` was `WW`, `IYYY` was `I` and a 3-digit year).
const PATTERNS: &[&str] = &[
    "A.D.", "A.M.", "AD", "AM", "B.C.", "BC", "CC", "DAY", "DDD", "DD", "DY", "Day", "Dy", "D", "FF1", "FF2", "FF3",
    "FF4", "FF5", "FF6", "HH24", "HH12", "HH", "IDDD", "ID", "IW", "IYYY", "IYY", "IY", "I", "J", "MI", "MM", "MONTH",
    "MON", "MS", "Month", "Mon", "OF", "P.M.", "PM", "Q", "RM", "SSSSS", "SSSS", "SS", "TZH", "TZM", "TZ", "US", "WW",
    "W", "Y,YYY", "YYYY", "YYY", "YY", "Y", "a.d.", "a.m.", "ad", "am", "b.c.", "bc", "cc", "day", "ddd", "dd", "dy",
    "d", "ff1", "ff2", "ff3", "ff4", "ff5", "ff6", "hh24", "hh12", "hh", "iddd", "id", "iw", "iyyy", "iyy", "iy", "i",
    "j", "mi", "mm", "month", "mon", "ms", "of", "p.m.", "pm", "q", "rm", "sssss", "ssss", "ss", "tzh", "tzm", "tz",
    "us", "ww", "w", "y,yyy", "yyyy", "yyy", "yy", "y",
];

enum Piece {
    /// `name` as written; `ordinal` for a `TH`/`th` suffix (`DDth` is `01st`);
    /// `tm` for the `TM` prefix, under which a name is not padded.
    Pattern { name: &'static str, fill: bool, tm: bool, ordinal: Option<bool> },
    Literal(String),
}

fn template(fmt: &str) -> Vec<Piece> {
    let mut out = Vec::new();
    let mut rest = fmt;
    let (mut fill, mut tm) = (false, false);
    while !rest.is_empty() {
        // Prefix modifiers: `FM` drops the padding of the pattern after it,
        // `TM` a month or day name's (its translation is the C locale's,
        // the same words); `FX` changes nothing `to_char` prints.
        if let Some(prefix) = ["FM", "fm", "FX", "fx", "TM", "tm"].iter().find(|p| rest.starts_with(**p)) {
            fill |= prefix.eq_ignore_ascii_case("FM");
            tm |= prefix.eq_ignore_ascii_case("TM");
            rest = &rest[2..];
            continue;
        }
        if let Some(stripped) = rest.strip_prefix('"') {
            // Quoted text, `\"` a quote within it.
            let mut text = String::new();
            let mut chars = stripped.char_indices();
            let mut end = stripped.len();
            while let Some((i, c)) = chars.next() {
                match c {
                    '\\' => {
                        if let Some((_, next)) = chars.next() {
                            text.push(next);
                        }
                    }
                    '"' => {
                        end = i + 1;
                        break;
                    }
                    c => text.push(c),
                }
            }
            out.push(Piece::Literal(text));
            rest = &stripped[end.min(stripped.len())..];
            continue;
        }
        if let Some(name) = PATTERNS.iter().find(|p| rest.starts_with(**p)) {
            rest = &rest[name.len()..];
            let ordinal = if rest.starts_with("TH") {
                Some(true)
            } else if rest.starts_with("th") {
                Some(false)
            } else {
                None
            };
            if ordinal.is_some() {
                rest = &rest[2..];
            }
            out.push(Piece::Pattern { name, fill, tm, ordinal });
            (fill, tm) = (false, false);
            continue;
        }
        let c = rest.chars().next().expect("non-empty");
        out.push(Piece::Literal(c.to_string()));
        rest = &rest[c.len_utf8()..];
    }
    out
}

fn cased(name: &str, word: &str) -> String {
    match name {
        n if n.chars().all(|c| !c.is_ascii_lowercase()) => word.to_ascii_uppercase(),
        n if n.chars().all(|c| !c.is_ascii_uppercase()) => word.to_ascii_lowercase(),
        _ => word.to_string(),
    }
}

/// `n` with its English ordinal suffix, as `TH` (upper) or `th` asks.
fn with_ordinal(digits: String, n: i64, upper: bool) -> String {
    let n = n.abs();
    let suffix = match (n % 100, n % 10) {
        (11..=13, _) => "th",
        (_, 1) => "st",
        (_, 2) => "nd",
        (_, 3) => "rd",
        _ => "th",
    };
    digits + &if upper { suffix.to_ascii_uppercase() } else { suffix.to_string() }
}

/// The ISO 8601 week-numbering year of the day `days` since 1970-01-01, its
/// week (1 to 53) and its weekday (Monday 1 to Sunday 7): the week is the
/// one holding its Thursday, and the year that Thursday's.
fn iso_week(days: i64) -> (i64, i64, i64) {
    let weekday = (days + 3).rem_euclid(7) + 1;
    let thursday = days + 4 - weekday;
    let (year, _, _) = crate::core::value_codec::civil_from_days(thursday);
    let week = (thursday - crate::core::value_codec::days_from_civil(year, 1, 1)) / 7 + 1;
    (year, week, weekday)
}

const ROMAN_MONTHS: [&str; 12] = ["I", "II", "III", "IV", "V", "VI", "VII", "VIII", "IX", "X", "XI", "XII"];

/// `to_char(value, template)`: a date or timestamp by its fields, a number
/// by the digit template.
fn to_char(value: &Value, fmt: &str) -> Result<String, String> {
    match value {
        Value::Data { db_type: DbType::DATE | DbType::DATETIME | DbType::TIMESTAMP, .. } => {}
        Value::Data { db_type: DbType::INTERVAL, .. } => return Err("to_char of an interval is not supported yet".to_string()),
        _ => return to_char_number(value, fmt),
    }
    let us = timestamp_of(value)?;
    let f = fields_of(us);
    let days = us.div_euclid(86_400_000_000);
    let weekday = (days + 4).rem_euclid(7) as usize;
    let day_of_year = days - crate::core::value_codec::days_from_civil(f.year, 1, 1) + 1;
    let (iso_year, iso_week_no, iso_weekday) = iso_week(days);
    // PostgreSQL's years: 1 BC is year 0 here, and prints as 1.
    let (bc, year) = if f.year <= 0 { (true, 1 - f.year) } else { (false, f.year) };
    let mut out = String::new();
    for piece in template(fmt) {
        let (name, fill, tm, ordinal) = match piece {
            Piece::Literal(text) => {
                out.push_str(&text);
                continue;
            }
            Piece::Pattern { name, fill, tm, ordinal } => (name, fill, tm, ordinal),
        };
        let num = |v: i64, width: usize| {
            let digits = if fill { v.to_string() } else { format!("{v:0width$}") };
            match ordinal {
                Some(upper) => with_ordinal(digits, v, upper),
                None => digits,
            }
        };
        let word = |w: &str, width: usize| {
            let w = cased(name, w);
            if fill || tm { w } else { format!("{w:<width$}") }
        };
        let hour12 = if f.hour % 12 == 0 { 12 } else { f.hour % 12 };
        let upper = name.to_ascii_uppercase();
        out.push_str(&match upper.as_str() {
            "YYYY" => num(year, 4),
            "Y,YYY" => {
                let digits = format!("{},{:03}", year / 1000, year % 1000);
                match ordinal {
                    Some(upper) => with_ordinal(digits, year, upper),
                    None => digits,
                }
            }
            "YYY" => num(year % 1000, 3),
            "YY" => num(year % 100, 2),
            "Y" => num(year % 10, 1),
            "IYYY" => num(iso_year, 4),
            "IYY" => num(iso_year % 1000, 3),
            "IY" => num(iso_year % 100, 2),
            "I" => num(iso_year % 10, 1),
            "IW" => num(iso_week_no, 2),
            "ID" => num(iso_weekday, 1),
            "IDDD" => num((iso_week_no - 1) * 7 + iso_weekday, 3),
            "CC" => num(if bc { -((year + 99) / 100) } else { (year + 99) / 100 }, 2),
            "MM" => num(f.month, 2),
            "DD" => num(f.day, 2),
            "DDD" => num(day_of_year, 3),
            "D" => num(weekday as i64 + 1, 1),
            "W" => num((f.day - 1) / 7 + 1, 1),
            "WW" => num((day_of_year - 1) / 7 + 1, 2),
            "Q" => num((f.month - 1) / 3 + 1, 1),
            "J" => num(days + 2_440_588, 1),
            "HH24" => num(f.hour, 2),
            "HH12" | "HH" => num(hour12, 2),
            "MI" => num(f.minute, 2),
            "SS" => num(f.second, 2),
            "SSSS" | "SSSSS" => num(f.hour * 3600 + f.minute * 60 + f.second, 1),
            "MS" => num(f.micros / 1000, 3),
            "US" => num(f.micros, 6),
            "FF1" | "FF2" | "FF3" | "FF4" | "FF5" | "FF6" => {
                let places = (upper.as_bytes()[2] - b'0') as u32;
                num(f.micros / 10i64.pow(6 - places), places as usize)
            }
            "AM" | "PM" => cased(name, if f.hour < 12 { "AM" } else { "PM" }),
            "A.M." | "P.M." => cased(name, if f.hour < 12 { "A.M." } else { "P.M." }),
            "AD" | "BC" => cased(name, if bc { "BC" } else { "AD" }),
            "A.D." | "B.C." => cased(name, if bc { "B.C." } else { "A.D." }),
            "MONTH" => word(MONTHS[f.month as usize - 1], 9),
            "MON" => cased(name, &MONTHS[f.month as usize - 1][..3]),
            "DAY" => word(DAYS[weekday], 9),
            "DY" => cased(name, &DAYS[weekday][..3]),
            "RM" => word(ROMAN_MONTHS[f.month as usize - 1], 4),
            // A zone this value does not carry; refused rather than guessed.
            _ => return Err(format!("the template pattern \"{name}\" is not supported in to_char yet")),
        });
    }
    Ok(out)
}

/// `to_char(number, '9.99EEEE')`: scientific notation with as many places
/// as the template has digits after its point, as PostgreSQL's
/// `numeric_out_sci`: the exponent is the value's own, taken before the
/// mantissa is rounded (`9.99` at one place is ` 10.0e+00`); a float goes
/// through `%e`. A sign or a space first, and an exponent of two digits at
/// least.
fn to_char_scientific(value: &Value, fmt: &str) -> Result<String, String> {
    let upper = fmt.to_ascii_uppercase();
    let at = upper.find("EEEE").unwrap_or(upper.len());
    if !upper[at + 4..].is_empty() {
        return Err("\"EEEE\" must be the last pattern used".to_string());
    }
    let body = upper[..at].replace('D', ".");
    if body.chars().any(|c| !matches!(c, '9' | '0' | '.')) || body.matches('.').count() > 1 {
        return Err("\"EEEE\" is incompatible with other formats".to_string());
    }
    let places = body.split_once('.').map_or(0, |(_, f)| f.len());
    let exponent = |e: i64| format!("e{}{:02}", if e < 0 { '-' } else { '+' }, e.unsigned_abs());
    if let Value::Data { db_type: DbType::F32 | DbType::F64, .. } = value {
        let f = float_of(value)?;
        if !f.is_finite() {
            let hashes = format!("#.{}", "#".repeat(places));
            return Ok(format!(" {hashes}"));
        }
        let text = format!("{:.*e}", places, f.abs());
        let (mantissa, e) = text.split_once('e').ok_or("a float could not be shown")?;
        let e: i64 = e.parse().map_err(|_| "a float could not be shown")?;
        return Ok(format!("{}{mantissa}{}", if f.is_sign_negative() && f != 0.0 { '-' } else { ' ' }, exponent(e)));
    }
    let text = match value {
        Value::Data { bytes, db_type: DbType::DECIMAL } => crate::core::rql::expr::decimal_value_as_any(bytes)?.to_text(),
        other => text_of(other),
    };
    let text = text.trim();
    let (negative, digits) = match text.strip_prefix('-') {
        Some(rest) => (true, rest),
        None => (false, text.strip_prefix('+').unwrap_or(text)),
    };
    let (whole, frac) = digits.split_once('.').unwrap_or((digits, ""));
    if !whole.chars().chain(frac.chars()).all(|c| c.is_ascii_digit()) || whole.is_empty() && frac.is_empty() {
        return Err(format!("invalid input syntax for type numeric: \"{text}\""));
    }
    let all: String = format!("{whole}{frac}");
    let lead = all.len() - all.trim_start_matches('0').len();
    let significant = &all[lead..];
    if significant.is_empty() {
        let zeros = if places > 0 { format!("0.{}", "0".repeat(places)) } else { "0".to_string() };
        return Ok(format!(" {zeros}{}", exponent(0)));
    }
    // The value is 0.<significant> × 10^(whole.len() − lead).
    let e = whole.len() as i64 - lead as i64 - 1;
    let keep = places + 1;
    let mut kept: Vec<u8> = significant.bytes().take(keep).map(|b| b - b'0').collect();
    kept.resize(keep, 0);
    if significant.as_bytes().get(keep).is_some_and(|&b| b >= b'5') {
        let mut i = kept.len();
        loop {
            if i == 0 {
                kept.insert(0, 1);
                break;
            }
            i -= 1;
            if kept[i] == 9 {
                kept[i] = 0;
            } else {
                kept[i] += 1;
                break;
            }
        }
    }
    let shown: String = kept.iter().map(|d| (b'0' + d) as char).collect();
    let point = shown.len() - places;
    let mantissa = if places > 0 { format!("{}.{}", &shown[..point], &shown[point..]) } else { shown };
    Ok(format!("{}{mantissa}{}", if negative { '-' } else { ' ' }, exponent(e)))
}

/// `to_char(number, template)` over the digit patterns `9` (a digit, a
/// leading zero shown as a space) and `0` (a digit always), `.`, `,`, and
/// `FM` (no padding, no trailing zeros a `9` holds). The value is rounded
/// half away from zero to the template's places; one too wide for it is
/// `#` in every digit place, as PostgreSQL shows it.
fn to_char_number(value: &Value, fmt: &str) -> Result<String, String> {
    if fmt.to_ascii_uppercase().contains("EEEE") {
        return to_char_scientific(value, fmt);
    }
    let fill = fmt.to_ascii_uppercase().contains("FM");
    let body: String = {
        let mut b = fmt.to_string();
        while let Some(at) = b.to_ascii_uppercase().find("FM") {
            b.replace_range(at..at + 2, "");
        }
        b
    };
    if body.chars().any(|c| !matches!(c, '9' | '0' | '.' | ',' | 'D' | 'G')) {
        return Err(format!("to_char with the template '{fmt}' is not supported yet"));
    }
    let body = body.replace('D', ".").replace('G', ",");
    let (int_part, frac_part) = match body.find('.') {
        Some(at) => (&body[..at], Some(&body[at + 1..])),
        None => (body.as_str(), None),
    };
    let places = frac_part.map_or(0, |f| f.chars().filter(|c| matches!(c, '9' | '0')).count()) as u32;
    let n = numeric_of(value)?.round_to(places).ok_or("numeric out of range")?;
    let negative = n.m < 0;
    let units = n.m.unsigned_abs();
    let whole = (units / 10u128.pow(places)).to_string();
    let frac_digits = format!("{:0width$}", units % 10u128.pow(places), width = places as usize);
    let int_slots = int_part.chars().filter(|c| matches!(c, '9' | '0')).count();
    let whole_digits: Vec<char> = if whole == "0" { Vec::new() } else { whole.chars().collect() };
    if whole_digits.len() > int_slots {
        let hashes: String = body.chars().map(|c| if matches!(c, '9' | '0') { '#' } else { c }).collect();
        return Ok(format!("{}{}", if fill { "" } else { " " }, hashes));
    }
    let mut int_out = String::new();
    let mut started = false;
    let mut slot = 0usize;
    let first_zero = int_part.chars().filter(|c| matches!(c, '9' | '0')).position(|c| c == '0');
    for c in int_part.chars() {
        match c {
            '9' | '0' => {
                let digit_at = slot as isize - (int_slots - whole_digits.len()) as isize;
                let forced = first_zero.is_some_and(|z| slot >= z);
                if digit_at >= 0 {
                    int_out.push(whole_digits[digit_at as usize]);
                    started = true;
                } else if forced || (c == '0') {
                    int_out.push('0');
                    started = true;
                } else if slot + 1 == int_slots && places == 0 {
                    // A value of zero with no fraction still shows one digit.
                    int_out.push('0');
                    started = true;
                } else if !fill {
                    int_out.push(' ');
                }
                slot += 1;
            }
            ',' => {
                if started {
                    int_out.push(',');
                } else if !fill {
                    int_out.push(' ');
                }
            }
            _ => {}
        }
    }
    let mut frac_out = String::new();
    if let Some(frac) = frac_part {
        let pattern: Vec<char> = frac.chars().filter(|c| matches!(c, '9' | '0')).collect();
        let digits: Vec<char> = frac_digits.chars().collect();
        let mut keep = digits.len();
        if fill {
            while keep > 0 && pattern[keep - 1] == '9' && digits[keep - 1] == '0' {
                keep -= 1;
            }
        }
        frac_out = digits[..keep].iter().collect();
    }
    // The sign sits just before the first character shown.
    let lead = int_out.len() - int_out.trim_start().len();
    let sign = if negative { "-" } else if fill { "" } else { " " };
    let mut out = format!("{}{}{}", &int_out[..lead], sign, &int_out[lead..]);
    if frac_part.is_some() {
        out.push('.');
        out.push_str(&frac_out);
    }
    Ok(out)
}

struct Parsed {
    year: i64,
    month: i64,
    day: i64,
    micros_of_day: i64,
}

/// `to_date`/`to_timestamp(text, template)`: the template's fields read
/// from the text, every other template character skipping one character
/// of it, as PostgreSQL's lenient reading does.
fn parse_with_template(text: &str, fmt: &str) -> Result<Parsed, String> {
    let mut p = Parsed { year: 1, month: 1, day: 1, micros_of_day: 0 };
    let (mut hour, mut minute, mut second, mut frac, mut pm) = (0i64, 0i64, 0i64, 0i64, None::<bool>);
    let chars: Vec<char> = text.chars().collect();
    let mut i = 0usize;
    let bad = |what: &str| format!("invalid value \"{}\" for \"{what}\"", text);
    for piece in template(fmt) {
        match piece {
            Piece::Literal(lit) => {
                for _ in lit.chars() {
                    if i < chars.len() && !chars[i].is_alphanumeric() {
                        i += 1;
                    }
                }
            }
            Piece::Pattern { name, .. } => {
                let upper = name.to_ascii_uppercase();
                while i < chars.len() && chars[i] == ' ' {
                    i += 1;
                }
                let mut read = |max: usize, what: &str| -> Result<i64, String> {
                    let start = i;
                    if chars.get(i) == Some(&'-') {
                        i += 1;
                    }
                    while i < chars.len() && i - start < max && chars[i].is_ascii_digit() {
                        i += 1;
                    }
                    chars[start..i].iter().collect::<String>().parse::<i64>().map_err(|_| bad(what))
                };
                match upper.as_str() {
                    "YYYY" => p.year = read(4, name)?,
                    "YY" => p.year = 2000 + read(2, name)?,
                    "MM" => p.month = read(2, name)?,
                    "DD" => p.day = read(2, name)?,
                    "HH24" | "HH12" | "HH" => hour = read(2, name)?,
                    "MI" => minute = read(2, name)?,
                    "SS" => second = read(2, name)?,
                    "MS" => frac = read(3, name)? * 1000,
                    "US" => frac = read(6, name)?,
                    "AM" | "PM" => {
                        let word: String = chars.iter().skip(i).take(2).collect();
                        pm = Some(word.eq_ignore_ascii_case("PM"));
                        i += 2;
                    }
                    "MON" | "MONTH" => {
                        let rest: String = chars[i..].iter().collect::<String>().to_ascii_lowercase();
                        let at = MONTHS
                            .iter()
                            .position(|m| rest.starts_with(&m.to_ascii_lowercase()[..3]))
                            .ok_or_else(|| bad(name))?;
                        p.month = at as i64 + 1;
                        let full = MONTHS[at].to_ascii_lowercase();
                        i += if name.len() > 3 && rest.starts_with(&full) { full.len() } else { 3 };
                    }
                    other => return Err(format!("the template pattern \"{other}\" is not supported in to_date/to_timestamp yet")),
                }
            }
        }
    }
    if let Some(pm) = pm {
        hour = hour % 12 + if pm { 12 } else { 0 };
    }
    if !(0..24).contains(&hour) || !(0..60).contains(&minute) || !(0..60).contains(&second) {
        return Err(format!("date/time field value out of range: \"{text}\""));
    }
    p.micros_of_day = ((hour * 60 + minute) * 60 + second) * 1_000_000 + frac;
    days_of(p.year, p.month, p.day)?;
    Ok(p)
}

/// `decode(text, 'hex')`.
pub(crate) fn decode_hex(text: &[u8]) -> Result<Vec<u8>, String> {
    let mut out = Vec::with_capacity(text.len() / 2);
    let mut high = None;
    for &b in text.iter().filter(|b| !b.is_ascii_whitespace()) {
        let digit = (b as char).to_digit(16).ok_or("invalid hexadecimal digit")? as u8;
        match high.take() {
            None => high = Some(digit << 4),
            Some(h) => out.push(h | digit),
        }
    }
    match high {
        Some(_) => Err("invalid hexadecimal data: odd number of digits".to_string()),
        None => Ok(out),
    }
}

/// `decode(text, 'base64')`.
pub(crate) fn decode_base64(text: &[u8]) -> Result<Vec<u8>, String> {
    use base64::Engine;
    let clean: std::borrow::Cow<'_, [u8]> = match text.iter().any(u8::is_ascii_whitespace) {
        true => text.iter().copied().filter(|b| !b.is_ascii_whitespace()).collect::<Vec<u8>>().into(),
        false => text.into(),
    };
    base64::engine::general_purpose::STANDARD.decode(&clean[..]).map_err(|e| format!("invalid base64 data: {e}"))
}

#[cfg(test)]
mod tests {
    #[test]
    fn char_span_cuts_by_characters_and_clamps() {
        use super::char_span;
        assert_eq!(char_span("héllo", 0, 2), "hé");
        assert_eq!(char_span("héllo", 1, 3), "él");
        assert_eq!(char_span("héllo", 3, 99), "lo");
        assert_eq!(char_span("héllo", 9, 12), "");
        assert_eq!(char_span("héllo", 2, 2), "");
        assert_eq!(char_span("", 0, 2), "");
        assert_eq!(char_span("日本語", 1, 2), "本");
    }

    use super::*;

    fn t(s: &str) -> Value {
        text_value(s.to_string())
    }
    fn i(v: i64) -> Value {
        int_value(v)
    }
    fn shown(v: Value) -> String {
        text_of(&v)
    }

    #[test]
    fn a_repeated_text_is_measured_before_it_is_made() {
        let many = |n: i64| call(PgFunc::Repeat, &[text_value("xy".to_string()), int_value(n)]);
        let Ok(Value::Data { bytes, .. }) = many(1 << 20) else { panic!("2 MB of text") };
        assert_eq!(bytes.len(), 2 << 20);
        assert!(many(1 << 30).unwrap_err().contains("requested length too large"));
    }

    #[test]
    fn a_width_of_two_gigabytes_is_refused_before_it_is_made() {
        let e = call(PgFunc::Format, &[t("%2000000000s"), t("a")]).unwrap_err();
        assert_eq!(e, crate::core::large_memory::TOO_LONG);
        assert_eq!(shown(call(PgFunc::Format, &[t("%5s|%-3s"), t("a"), t("b")]).unwrap()), "    a|b  ");
    }

    #[test]
    fn a_long_translate_list_takes_the_first_of_a_character() {
        let (from, to): (String, String) = (('a'..='z').chain('A'..='Z').chain(['a']).collect(), ('A'..='Z').chain('a'..='y').collect());
        // `Z` has nothing across from it, and the second `a` never counts.
        assert_eq!(shown(call(PgFunc::Translate, &[t("aZb-z"), t(&from), t(&to)]).unwrap()), "AB-Z");
    }

    #[test]
    fn overlay_is_postgresql_s() {
        assert_eq!(
            standard_syntax("OVERLAY", "'Txxxxas' placing 'hom' from 2 for 4"),
            Some(("OVERLAY".into(), "'Txxxxas', 'hom', 2, 4".into()))
        );
        assert_eq!(standard_syntax("OVERLAY", "s PLACING r FROM 2"), Some(("OVERLAY".into(), "s, r, 2".into())));
        assert_eq!(standard_syntax("OVERLAY", "s, r, 2"), None);
        let o = |s: &str, r: &str, from: i64, len: Option<i64>| {
            let mut args = vec![t(s), t(r), i(from)];
            args.extend(len.map(i));
            call(PgFunc::Overlay, &args).map(shown)
        };
        // What PostgreSQL 17 answers.
        assert_eq!(o("Txxxxas", "hom", 2, Some(4)).unwrap(), "Thomas");
        assert_eq!(o("abc", "XY", 2, None).unwrap(), "aXY");
        assert_eq!(o("abc", "XY", 5, None).unwrap(), "abcXY");
        assert_eq!(o("abc", "XY", 2, Some(0)).unwrap(), "aXYbc");
        assert_eq!(o("abc", "XY", 2, Some(10)).unwrap(), "aXY");
        assert_eq!(o("abc", "XY", 1, Some(-1)).unwrap(), "XYabc");
        assert_eq!(o("ñandú", "Ü", 2, Some(1)).unwrap(), "ñÜndú");
        assert_eq!(o("abc", "XY", 0, None).unwrap_err(), "negative substring length not allowed");
        let bytes = call(
            PgFunc::Overlay,
            &[Value::Data { bytes: vec![1, 2, 3], db_type: DbType::BYTEA }, t("\\xff"), i(2)],
        )
        .unwrap();
        assert!(matches!(bytes, Value::Data { ref bytes, db_type: DbType::BYTEA } if bytes == &[1, 0xff, 3]));
    }

    #[test]
    fn jsonb_insert_and_pretty_are_postgresql_s() {
        let j = |s: &str| Value::Data { bytes: crate::core::jsonb::encode_text(s).unwrap(), db_type: DbType::JSONB };
        let ins = |doc: &str, path: &str, v: &str, after: Option<bool>| {
            let mut args = vec![j(doc), t(path), j(v)];
            args.extend(after.map(|a| t(if a { "true" } else { "false" })));
            call(PgFunc::JsonbInsert, &args).map(shown)
        };
        // What PostgreSQL 17 answers.
        assert_eq!(ins(r#"{"a":[0,1,2]}"#, "{a,1}", r#""new""#, None).unwrap(), r#"{"a": [0, "new", 1, 2]}"#);
        assert_eq!(ins(r#"{"a":[0,1,2]}"#, "{a,1}", r#""new""#, Some(true)).unwrap(), r#"{"a": [0, 1, "new", 2]}"#);
        assert_eq!(ins(r#"{"a":[0,1,2]}"#, "{a,-1}", "9", None).unwrap(), r#"{"a": [0, 1, 9, 2]}"#);
        assert_eq!(ins(r#"{"a":[0,1,2]}"#, "{a,10}", "9", None).unwrap(), r#"{"a": [0, 1, 2, 9]}"#);
        assert_eq!(ins(r#"{"a":[0,1,2]}"#, "{a,-10}", "9", None).unwrap(), r#"{"a": [9, 0, 1, 2]}"#);
        assert_eq!(ins("[1,2]", "{-10}", "9", Some(true)).unwrap(), "[9, 1, 2]");
        assert_eq!(ins("[1,2]", "{-1}", "9", Some(true)).unwrap(), "[1, 2, 9]");
        assert_eq!(ins("[]", "{0}", "9", None).unwrap(), "[9]");
        assert_eq!(ins(r#"{"a":{"x":1}}"#, "{a,y}", "2", None).unwrap(), r#"{"a": {"x": 1, "y": 2}}"#);
        assert_eq!(ins(r#"{"a":1}"#, "{z,y}", "2", None).unwrap(), r#"{"a": 1}"#);
        assert_eq!(ins(r#"{"a":1}"#, "{a,0}", "2", None).unwrap(), r#"{"a": 1}"#);
        assert_eq!(ins("[1]", "{}", "2", None).unwrap(), "[1]");
        assert_eq!(ins(r#"{"a":1}"#, "{a}", "2", None).unwrap_err(), "cannot replace existing key");
        assert_eq!(ins("5", "{0}", "2", None).unwrap_err(), "cannot set path in scalar");
        assert_eq!(ins("[1]", "{x}", "2", None).unwrap_err(), "path element at position 1 is not an integer: \"x\"");
        assert_eq!(ins("[1]", "{NULL}", "2", None).unwrap_err(), "path element at position 1 is null");

        let pretty = |doc: &str| shown(call(PgFunc::JsonbPretty, &[j(doc)]).unwrap());
        assert_eq!(
            pretty(r#"{"a":1,"bb":[1,{"c":null},[]],"d":{}}"#),
            "{\n    \"a\": 1,\n    \"d\": {\n    },\n    \"bb\": [\n        1,\n        {\n            \"c\": null\n        },\n        [\n        ]\n    ]\n}"
        );
        assert_eq!(pretty("[]"), "[\n]");
        assert_eq!(pretty("{}"), "{\n}");
        assert_eq!(pretty("5"), "5");
        assert_eq!(pretty(r#""x""#), r#""x""#);
        assert_eq!(pretty(r#"{"s":"a\"b, [c]","n":1.50,"e":""}"#), "{\n    \"e\": \"\",\n    \"n\": 1.50,\n    \"s\": \"a\\\"b, [c]\"\n}");
    }

    #[test]
    fn text_functions_answer_as_postgresql() {
        assert_eq!(shown(call(PgFunc::Left, &[t("Hello World"), i(-2)]).unwrap()), "Hello Wor");
        assert_eq!(shown(call(PgFunc::Right, &[t("Hello World"), i(-2)]).unwrap()), "llo World");
        assert_eq!(shown(call(PgFunc::Substr, &[t("Hello World"), i(-1), i(4)]).unwrap()), "He");
        assert_eq!(shown(call(PgFunc::SplitPart, &[t("a,b,c"), t(","), i(-1)]).unwrap()), "c");
        assert_eq!(shown(call(PgFunc::SubstringIndex, &[t("www.mysql.com"), t("."), i(2)]).unwrap()), "www.mysql");
        assert_eq!(shown(call(PgFunc::SubstringIndex, &[t("www.mysql.com"), t("."), i(-2)]).unwrap()), "mysql.com");
        assert_eq!(shown(call(PgFunc::SubstringIndex, &[t("a.b"), t("."), i(5)]).unwrap()), "a.b");
        assert_eq!(shown(call(PgFunc::SubstringIndex, &[t("a.b"), t("."), i(0)]).unwrap()), "");
        for (text, want) in [("36-rasterizeddb", 36.0), ("x", 0.0), (" -2.5e1y", -25.0), ("7.", 7.0), (".5", 0.5), ("-", 0.0), ("1e", 1.0)] {
            assert_eq!(super::mysql_leading_number(text), want, "{text}");
        }
        assert_eq!(shown(call(PgFunc::Translate, &[t("abcabc"), t("ab"), t("x")]).unwrap()), "xcxc");
        assert_eq!(shown(call(PgFunc::Initcap, &[t("hello wORLD foo-bar 3rd")]).unwrap()), "Hello World Foo-Bar 3rd");
        assert_eq!(shown(call(PgFunc::Md5, &[t("")]).unwrap()), "d41d8cd98f00b204e9800998ecf8427e");
        assert_eq!(shown(call(PgFunc::ToHex, &[i(-1)]).unwrap()), "ffffffff");
        assert_eq!(
            shown(call(PgFunc::Format, &[t("%I.%L|%2$s"), t("my table"), t("it's")]).unwrap()),
            "\"my table\".'it''s'|it's"
        );
        assert!(call(PgFunc::Left, &[Value::Null, i(1)]).unwrap().is_null());
        assert_eq!(shown(call(PgFunc::Concat, &[t("a"), Value::Null, i(1)]).unwrap()), "a1");
    }

    #[test]
    fn standard_spellings_become_calls() {
        assert_eq!(standard_syntax("SUBSTRING", "s from 2 for 3"), Some(("SUBSTR".into(), "s, 2, 3".into())));
        assert_eq!(standard_syntax("SUBSTRING", "s for 4"), Some(("SUBSTR".into(), "s, 1, 4".into())));
        assert_eq!(standard_syntax("SUBSTRING", "s, 2"), None);
        assert_eq!(standard_syntax("POSITION", "'o' in s"), Some(("STRPOS".into(), "s, 'o'".into())));
        assert_eq!(standard_syntax("TRIM", "leading 'x' from s"), Some(("LTRIM".into(), "s, 'x'".into())));
        assert_eq!(standard_syntax("TRIM", "trailing from s"), Some(("RTRIM".into(), "s".into())));
        assert_eq!(standard_syntax("TRIM", "s"), Some(("BTRIM".into(), "s".into())));
    }

    #[test]
    fn age_borrows_as_postgresql_does() {
        let us = |y, m, d| crate::core::value_codec::days_from_civil(y, m, d) * 86_400_000_000;
        let a = age(us(2024, 3, 1), us(2024, 1, 15) + 10 * 3_600_000_000);
        assert_eq!((a.months, a.days, a.micros), (1, 16, 14 * 3_600_000_000));
        let b = age(us(2024, 1, 31), us(2023, 2, 28));
        assert_eq!((b.months, b.days, b.micros), (11, 3, 0));
    }
}

/// `c` lowered as PostgreSQL lowers text: one character at a time, each to
/// its single-character mapping, or kept when it has none. Rust's
/// `to_lowercase` follows the full mapping instead: `İ` became `i̇` (two
/// characters), and a word-final `Σ` became `ς` where PostgreSQL gives `σ`.
pub fn pg_lower_char(c: char) -> char {
    if c.is_ascii() {
        return c.to_ascii_lowercase();
    }
    let mut mapped = c.to_lowercase();
    match (mapped.next(), mapped.next()) {
        (Some(one), None) => one,
        // The one character whose full mapping is longer than its simple
        // one: `İ` (U+0130) lowers to `i`.
        _ if c == '\u{130}' => 'i',
        _ => c,
    }
}

/// `c` raised as PostgreSQL raises text: `ß` stays `ß` (its full mapping is
/// `SS`, two characters; PostgreSQL's `upper('straße')` is `STRAßE`).
pub fn pg_upper_char(c: char) -> char {
    if c.is_ascii() {
        return c.to_ascii_uppercase();
    }
    let mut mapped = c.to_uppercase();
    match (mapped.next(), mapped.next()) {
        (Some(one), None) => one,
        _ => c,
    }
}

/// `lower(text)` as PostgreSQL computes it (`pg_lower_char`).
pub fn pg_lower(text: &str) -> String {
    text.chars().map(pg_lower_char).collect()
}

/// `upper(text)` as PostgreSQL computes it (`pg_upper_char`).
pub fn pg_upper(text: &str) -> String {
    text.chars().map(pg_upper_char).collect()
}

#[cfg(test)]
mod case_mapping_tests {
    use super::*;

    /// PostgreSQL 17's answers (`.claude/reviews/pgdiff`, C.UTF-8).
    #[test]
    fn case_maps_one_character_at_a_time() {
        assert_eq!(pg_upper("straße"), "STRAßE");
        assert_eq!(pg_lower("ÄB"), "äb");
        assert_eq!(pg_lower("ΟΔΟΣ"), "οδοσ");
        assert_eq!(pg_lower("İ"), "i");
        assert_eq!(pg_upper("ǆ"), "Ǆ");
    }
}

/// How far (in 100 ns) a time's text lies from the microsecond the engine
/// reads it as: its seventh fractional digit, plus ten times the
/// microseconds the text cut to six digits is less what the whole text is
/// read as. Read by the engine's own parser both times, so the value a
/// column keeps and its offset agree however the engine rounds (it rounds
/// through a float: `.5046365` and `.5215135` go opposite ways).
pub(crate) fn tick_offset(text: &str) -> i64 {
    let Some(dot) = text.rfind('.') else { return 0 };
    let digits_end = text[dot + 1..].find(|c: char| !c.is_ascii_digit()).map_or(text.len(), |e| dot + 1 + e);
    let digits = &text[dot + 1..digits_end];
    if digits.len() <= 6 {
        return 0;
    }
    let seventh = i64::from(digits.as_bytes()[6] - b'0');
    let cut = format!("{}{}{}", &text[..=dot], &digits[..6], &text[digits_end..]);
    // A date before the time is a timestamp, a zone after it one with a
    // zone; else a time of day.
    let dated = text.trim_start().get(4..5) == Some("-");
    let zoned = !text[digits_end..].trim().is_empty();
    let target = match (dated, zoned) {
        (true, true) => "timestamptz",
        (true, false) => "timestamp",
        _ => "time",
    };
    match (crate::core::rql::expr::cast_text_micros(&cut, target), crate::core::rql::expr::cast_text_micros(text, target)) {
        (Some(cut), Some(whole)) => seventh + 10 * (cut - whole),
        _ => 0,
    }
}

/// The time `value` moved `offset` 100 ns and cut to the microsecond, as
/// a value of its type; `None` for a value of no time type.
pub(crate) fn tick_floor(value: &Value, offset: i64) -> Option<Value> {
    let Value::Data { bytes, db_type } = value else { return None };
    let (micros, big_endian) = match db_type {
        DbType::TIMESTAMP | DbType::DATETIME => (i64::from_le_bytes(bytes.get(..8)?.try_into().ok()?), false),
        DbType::TIME => (i64::from_be_bytes(bytes.get(..8)?.try_into().ok()?), true),
        _ => return None,
    };
    let us = micros.checked_mul(10)?.checked_add(offset)?.div_euclid(10);
    let mut out = if big_endian { us.to_be_bytes().to_vec() } else { us.to_le_bytes().to_vec() };
    out.extend_from_slice(bytes.get(8..).unwrap_or(&[]));
    Some(Value::Data { bytes: out, db_type: db_type.clone() })
}

/// The time `value` (a timestamp's or time's stored value) moved `offset`
/// 100 ns, as text with seven fractional digits; `None` for any other.
pub(crate) fn tick_shifted(value: &Value, offset: i64) -> Option<String> {
    let Value::Data { bytes, db_type } = value else { return None };
    let (micros, big_endian) = match db_type {
        DbType::TIMESTAMP | DbType::DATETIME => (i64::from_le_bytes(bytes.get(..8)?.try_into().ok()?), false),
        DbType::TIME => (i64::from_be_bytes(bytes.get(..8)?.try_into().ok()?), true),
        _ => return None,
    };
    let ticks = micros.checked_mul(10)?.checked_add(offset)?;
    let (us, digit) = (ticks.div_euclid(10), ticks.rem_euclid(10) as u8);
    let bytes = if big_endian { us.to_be_bytes().to_vec() } else { us.to_le_bytes().to_vec() };
    let literal = crate::core::rql::subquery::value_to_literal(db_type, &bytes)?;
    Some(tick_text(crate::core::value_codec::unquote_sql(&literal).as_ref(), digit))
}

/// A time value's text with seven fractional digits, the seventh `digit`.
pub(crate) fn tick_text(text: &str, digit: u8) -> String {
    let (head, tail, digits) = match text.rfind('.') {
        Some(dot) => {
            let end = text[dot + 1..].find(|c: char| !c.is_ascii_digit()).map_or(text.len(), |e| dot + 1 + e);
            (&text[..dot], &text[end..], &text[dot + 1..end])
        }
        // No fraction: after the seconds (`15:03:07`, `… 15:03:07+00`).
        None => {
            let end = text.rfind(':').map(|c| c + 3).filter(|&e| e <= text.len()).unwrap_or(text.len());
            (&text[..end], &text[end..], "")
        }
    };
    let mut fraction: String = digits.chars().take(6).collect();
    while fraction.len() < 6 {
        fraction.push('0');
    }
    format!("{head}.{fraction}{digit}{tail}")
}

#[cfg(test)]
mod tick_tests {
    use super::*;

    /// A time's seven digits come back whole from the microsecond the
    /// engine reads it as and the offset: for every rounding the engine's
    /// parser makes, the half cases included (the pilot's `.5046365` and
    /// `.5215135` came back a microsecond off when the offset assumed
    /// half-to-even).
    #[test]
    fn hundred_nanosecond_offsets() {
        let mut cases: Vec<String> = [
            "12:00:00.5046365", "18:10:23.5215135", "00:11:13.5227755", "13:44:54.2513405",
            "15:03:07.0429169", "15:03:07.0429165", "15:03:07.0429175", "15:03:07.0429161", "23:59:59.9999995",
            "23:59:59.9999999", "15:03:07.0000005",
        ]
        .iter()
        .map(|t| format!("2026-03-23 {t}"))
        .collect();
        for k in 0..2000u32 {
            cases.push(format!("2026-03-23 10:11:12.{:07}", k * 4999 % 10_000_000));
        }
        for text in &cases {
            let us = crate::core::rql::expr::cast_text_micros(text, "timestamp").unwrap();
            let v = Value::Data { bytes: us.to_le_bytes().to_vec(), db_type: DbType::TIMESTAMP };
            let off = tick_offset(text);
            assert!((-9..=9).contains(&off), "{text}: {off}");
            let back = tick_shifted(&v, off).unwrap();
            let want = if text.ends_with("23:59:59.9999995") || text.ends_with("23:59:59.9999999") {
                // Across midnight: the same instant, the next day's text is
                // not this one's, and the date is the value's own.
                back.clone()
            } else {
                text.clone()
            };
            assert_eq!(back, want, "{text}");
        }
        assert_eq!(tick_offset("2026-03-23 15:03:07.042916"), 0);
        assert_eq!(tick_offset("15:03:07"), 0);
        let t = "15:03:07.9999996";
        let us = crate::core::rql::expr::cast_text_micros(t, "time").unwrap();
        let v = Value::Data { bytes: us.to_be_bytes().to_vec(), db_type: DbType::TIME };
        assert_eq!(tick_shifted(&v, tick_offset(t)).as_deref(), Some(t));
        assert_eq!(tick_text("15:03:07+00", 4), "15:03:07.0000004+00");
    }
}
