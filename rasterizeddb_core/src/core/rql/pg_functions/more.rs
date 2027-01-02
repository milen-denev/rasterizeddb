//! Functions a table describes: a name, how many arguments it takes, the
//! type it answers and what works it out. [`PgFunc::More`] is an index into
//! [`MORE`], so one added here is known to every clause that reads a call
//! (`lookup`, `result_type`, `call`, `known`) at once.
//!
//! The answers are PostgreSQL 18's, recorded from a server in
//! `more_pg18.txt`; the few names PostgreSQL has not (`time_bucket`,
//! `date_diff`, …) say so.

use super::*;
use crate::core::jsonb;
use crate::core::json_text;
use crate::core::jsonb::jsonpath;
use crate::core::pg_types::{self, Interval};
use crate::core::text_search as ts;
use crate::core::value_codec as codec;

type Eval = fn(&[Value]) -> Result<Value, String>;

/// The type a call answers, from its arguments' types.
type Answers = fn(&[DbType]) -> DbType;

pub struct More {
    pub name: &'static str,
    /// The least and the most arguments.
    args: (usize, usize),
    /// NULL for any NULL argument, as most functions are.
    strict: bool,
    answers: Answers,
    eval: Eval,
    /// Whether the arguments alone fix the answer.
    pub fixed: bool,
}

const ANY: usize = usize::MAX;

const fn f(name: &'static str, args: (usize, usize), answers: Answers, eval: Eval) -> More {
    More { name, args, strict: true, answers, eval, fixed: true }
}

const fn nullable(name: &'static str, args: (usize, usize), answers: Answers, eval: Eval) -> More {
    More { name, args, strict: false, answers, eval, fixed: true }
}

const fn volatile(name: &'static str, args: (usize, usize), answers: Answers, eval: Eval) -> More {
    More { name, args, strict: true, answers, eval, fixed: false }
}

macro_rules! answer {
    ($($name:ident = $ty:expr;)*) => { $(fn $name(_: &[DbType]) -> DbType { $ty })* };
}
answer! {
    i32_ = DbType::I32;
    i64_ = DbType::I64;
    f64_ = DbType::F64;
    text_ = DbType::STRING;
    bool_ = DbType::BOOL;
    bytea_ = DbType::BYTEA;
    array_ = DbType::ARRAY;
    numeric_ = DbType::DECIMAL;
    jsonb_ = DbType::JSONB;
    json_ = DbType::JSONTEXT;
    inet_ = DbType::INET;
    cidr_ = DbType::CIDR;
    time_ = DbType::TIME;
    stamp_ = DbType::DATETIME;
    vector_ = DbType::TSVECTOR;
    point_ = DbType::POINT;
    record_ = DbType::RECORD;
}

fn as_first(types: &[DbType]) -> DbType {
    match types.first() {
        None | Some(DbType::NULL) => DbType::STRING,
        Some(t) => t.clone(),
    }
}

/// The bucketed or binned value's own type; text reads as a `timestamptz`.
fn as_second(types: &[DbType]) -> DbType {
    match types.get(1) {
        Some(t @ (DbType::DATE | DbType::TIMESTAMP)) => t.clone(),
        _ => DbType::DATETIME,
    }
}

fn random_range_type(types: &[DbType]) -> DbType {
    if types.iter().any(|t| *t == DbType::DECIMAL) {
        DbType::DECIMAL
    } else if types.iter().any(|t| *t == DbType::I64) {
        DbType::I64
    } else {
        DbType::I32
    }
}

pub static MORE: &[More] = &[
    // Binary strings and bits.
    f("BIT_LENGTH", (1, 1), i32_, bit_length),
    f("SET_BYTE", (3, 3), bytea_, set_byte),
    f("GET_BIT", (2, 2), i32_, get_bit),
    f("SET_BIT", (3, 3), as_first, set_bit),
    f("BIT_COUNT", (1, 1), i64_, bit_count),
    f("CRC32", (1, 1), i64_, |a| Ok(i64_value(crc(&bytea_argument(&a[0]), 0xEDB8_8320) as i64))),
    f("CRC32C", (1, 1), i64_, |a| Ok(i64_value(crc(&bytea_argument(&a[0]), 0x82F6_3B78) as i64))),
    f("HASHTEXT", (1, 1), i32_, |a| Ok(i32_value(hash_bytes(text_of(&a[0]).as_bytes(), 0) as i32))),
    f("HASHTEXTEXTENDED", (2, 2), i64_, |a| {
        Ok(i64_value(hash_bytes(text_of(&a[0]).as_bytes(), int_of(&a[1], "the seed")? as u64) as i64))
    }),
    // Mathematics.
    f("SIND", (1, 1), f64_, |a| degrees(&a[0], sind)),
    f("COSD", (1, 1), f64_, |a| degrees(&a[0], cosd)),
    f("TAND", (1, 1), f64_, |a| degrees(&a[0], tand)),
    f("COTD", (1, 1), f64_, |a| degrees(&a[0], cotd)),
    f("ASIND", (1, 1), f64_, |a| inverse_degrees(&a[0], asind)),
    f("ACOSD", (1, 1), f64_, |a| inverse_degrees(&a[0], |x| 90.0 - asind(x))),
    f("ATAND", (1, 1), f64_, |a| Ok(float_value(atand(float_of(&a[0])?)))),
    f("ATAN2D", (2, 2), f64_, |a| {
        let (y, x) = (float_of(&a[0])?, float_of(&a[1])?);
        Ok(float_value(y.atan2(x) / 1.0f64.atan() * 45.0))
    }),
    f("ERF", (1, 1), f64_, |a| float_of(&a[0]).map(|x| float_value(c_math(x, erf)))),
    f("ERFC", (1, 1), f64_, |a| float_of(&a[0]).map(|x| float_value(c_math(x, erfc)))),
    f("GAMMA", (1, 1), f64_, |a| {
        let x = float_of(&a[0])?;
        let v = c_math(x, tgamma);
        if x == 0.0 || x == f64::NEG_INFINITY || (x < 0.0 && x.fract() == 0.0) || (v.is_infinite() && x.is_finite()) {
            return Err("value out of range: overflow".to_string());
        }
        Ok(float_value(v))
    }),
    f("LGAMMA", (1, 1), f64_, |a| {
        let x = float_of(&a[0])?;
        let v = c_math(x, lgamma);
        if v.is_infinite() && x.is_finite() { Err("value out of range: overflow".to_string()) } else { Ok(float_value(v)) }
    }),
    f("WIDTH_BUCKET", (2, 2), i32_, width_bucket_of),
    f("TO_BIN", (1, 1), text_, |a| based(&a[0], 1)),
    f("TO_OCT", (1, 1), text_, |a| based(&a[0], 3)),
    f("TO_NUMBER", (2, 2), numeric_, to_number),
    volatile("RANDOM", (2, 2), random_range_type, random_range),
    volatile("RANDOM_NORMAL", (0, 2), f64_, random_normal),
    // Text.
    f("NORMALIZE", (1, 2), text_, |a| Ok(text_value(normalized(&text_of(&a[0]), a.get(1))?))),
    f("IS_NORMALIZED", (1, 2), bool_, |a| {
        let text = text_of(&a[0]);
        Ok(bool_value(normalized(&text, a.get(1))? == text))
    }),
    f("PARSE_IDENT", (1, 2), array_, parse_ident),
    nullable("QUOTE_NULLABLE", (1, 1), text_, |a| {
        if a[0].is_null() { Ok(text_value("NULL".to_string())) } else { call(PgFunc::QuoteLiteral, a) }
    }),
    f("UNISTR", (1, 1), text_, |a| unistr(&text_of(&a[0])).map(text_value)),
    nullable("__RDB_CI_SPELL", (3, 3), text_, spelled_as),
    nullable("__RDB_CI_SPELL_ARRAY", (3, 3), array_, spelled_elements),
    f("__RDB_CI_KEYS", (2, 2), array_, keys_of),
    // A text under a collation the statement gives it (`collated::GIVEN`).
    f("__RDB_CI_TEXT", (1, 1), as_first, |a| Ok(a[0].clone())),
    f("__RDB_CI_AI_TEXT", (1, 1), as_first, |a| Ok(a[0].clone())),
    nullable("__RDB_CI_GREATEST", (2, ANY), as_first, |a| Ok(furthest(a, std::cmp::Ordering::Greater))),
    nullable("__RDB_CI_LEAST", (2, ANY), as_first, |a| Ok(furthest(a, std::cmp::Ordering::Less))),
    f("CASEFOLD", (1, 1), text_, |a| Ok(text_value(pg_lower(&text_of(&a[0])).replace('ß', "ss").replace('ς', "σ")))),
    f("__RDB_SUBSTRING_REGEX", (2, 2), text_, |a| substring_regex(&text_of(&a[0]), &text_of(&a[1]))),
    nullable("__RDB_SUBSTRING_SIMILAR", (3, 3), text_, substring_similar),
    f("REGEXP_INSTR", (2, 7), i32_, regexp_instr),
    f("REGEXP_MATCH", (2, 3), array_, regexp_match),
    f("__RDB_REGEXP_REPLACE_FROM", (4, 6), text_, regexp_replace_from),
    // Dates and times.
    f("DATE_BIN", (3, 3), as_second, |a| bin(&a[0], &a[1], timestamp_of(&a[2])?)),
    f("MAKE_TIME", (3, 3), time_, make_time),
    f("MAKE_TIMESTAMPTZ", (6, 7), stamp_, make_timestamptz),
    f("__RDB_DATE_SHIFT", (3, 4), stamp_, date_shift),
    // `date_trunc(unit, at, zone)`, `at` an instant.
    f("__RDB_DATE_TRUNC_ZONE", (3, 3), stamp_, date_trunc_zone),
    // TimescaleDB's: the start of the `width`-long bucket `at` falls in,
    // counted from 2000-01-03, a Monday, or for months from 2000-01-01.
    f("TIME_BUCKET", (2, 3), as_second, time_bucket),
    // DuckDB's: how many boundaries of the unit lie between two instants.
    f("DATE_DIFF", (3, 3), i64_, date_diff),
    // Arrays.
    nullable("ARRAY_POSITIONS", (2, 2), array_, array_positions),
    // The places in an enum's labels of an array's elements
    // (`rql::enum_order`): the type's name, its labels, the array.
    f("__RDB_LABELS_AT", (3, 3), array_, labels_at),
    // The labels at an array's places in them: the labels, the array.
    f("__RDB_LABELS_OF", (2, 2), array_, labels_of),
    // A `character(n)` value with its blanks (`rql::char_blanks`), which the
    // expression reader makes a cast of its own: any other argument is itself.
    f("__RDB_SHOWN", (1, 1), as_first, |a| Ok(a[0].clone())),
    // `x LIKE ANY (array)` and its kin over the array of a row
    // (`rql::pattern_arrays`): the value, the array, the operator and `ANY`
    // or `ALL`.
    nullable("__RDB_MATCHES", (3, 3), bool_, matches_of),
    f("ARRAY_REVERSE", (1, 1), array_, array_reverse),
    // PL/pgSQL's `FOREACH … SLICE n` (`triggers::foreach_loop`).
    nullable("__RDB_ARRAY_SLICES", (2, 2), array_, array_slices),
    f("ARRAY_SORT", (1, 3), array_, array_sort),
    f("ARRAY_TO_JSON", (1, 2), json_, |a| Ok(data(array_json(&a[0])?.into_bytes(), DbType::JSONTEXT))),
    nullable("__RDB_ARRAY_NESTED", (1, ANY), array_, array_nested),
    // An `UPDATE`'s or an `INSERT`'s `a[1] = v` and `a[1:2] = v`
    // (`rql::subscript_assignments`): the column, the value, then the
    // subscripts, or for each bound of the slice whether it is written, and it.
    nullable("__RDB_ARRAY_ASSIGN", (3, ANY), array_, array_assign),
    nullable("__RDB_ARRAY_ASSIGN_SLICE", (6, ANY), array_, array_assign_slice),
    // `x IN (SELECT …)` over a long list (`rql::key_set`).
    f("__RDB_IN_KEYS", (2, 2), bool_, |a| {
        let (key, id) = (int_of(&a[0], "the value")?, int_of(&a[1], "the list")?);
        Ok(crate::core::rql::key_set::test(id as u64, key)?.map_or(Value::Null, bool_value))
    }),
    // Documents.
    // `JSON_ARRAY(…)` and `JSON_OBJECT(…)` with ABSENT ON NULL.
    nullable("__RDB_JSON_ARRAY", (0, ANY), json_, |a| call(PgFunc::JsonBuildArrayText, &present(a, 1))),
    nullable("__RDB_JSON_ARRAY_B", (0, ANY), jsonb_, |a| call(PgFunc::JsonBuildArray, &present(a, 1))),
    nullable("__RDB_JSON_OBJECT", (0, ANY), json_, |a| call(PgFunc::JsonBuildObjectText, &present(a, 2))),
    nullable("__RDB_JSON_OBJECT_B", (0, ANY), jsonb_, |a| call(PgFunc::JsonBuildObject, &present(a, 2))),
    f("JSON_OBJECT", (1, 2), json_, |a| Ok(data(object_of_texts(a, " : ")?.into_bytes(), DbType::JSONTEXT))),
    f("JSONB_OBJECT", (1, 2), jsonb_, |a| Ok(data(jsonb::encode_text(&object_of_texts(a, ": ")?)?, DbType::JSONB))),
    f("JSONB_EXTRACT_PATH", (1, ANY), jsonb_, |a| extract_path(a, false, false)),
    f("JSONB_EXTRACT_PATH_TEXT", (1, ANY), text_, |a| extract_path(a, true, false)),
    f("JSON_EXTRACT_PATH", (1, ANY), json_, |a| extract_path(a, false, true)),
    f("JSON_EXTRACT_PATH_TEXT", (1, ANY), text_, |a| extract_path(a, true, true)),
    nullable("JSONB_SET_LAX", (3, 5), jsonb_, jsonb_set_lax),
    // An `UPDATE`'s `js['k'] = v` (`rql::subscript_assignments`): the
    // column, its name, the value, the subscripts.
    nullable("__RDB_JSONB_ASSIGN", (4, ANY), jsonb_, jsonb_assign),
    f("JSONB_PATH_EXISTS", (2, 4), bool_, |a| path_call(a, |p, d, v, silent| p.exists(d, v, silent).map(bool_or_null))),
    f("JSONB_PATH_MATCH", (2, 4), bool_, |a| path_call(a, |p, d, v, silent| p.matches(d, v, silent).map(bool_or_null))),
    f("JSONB_PATH_QUERY_ARRAY", (2, 4), jsonb_, |a| {
        path_call(a, |p, d, v, silent| Ok(data(jsonpath::array_of(&silenced(p.query(d, v), silent)?), DbType::JSONB)))
    }),
    f("JSONB_PATH_QUERY_FIRST", (2, 4), jsonb_, |a| {
        path_call(a, |p, d, v, silent| {
            Ok(silenced(p.query(d, v), silent)?.into_iter().next().map_or(Value::Null, |i| data(i, DbType::JSONB)))
        })
    }),
    f("__RDB_PATH_EXISTS", (2, 2), bool_, |a| Ok(bool_or_null(path_of(&a[1])?.exists(&jsonb_of(&a[0])?, None, true)?))),
    f("__RDB_PATH_MATCH", (2, 2), bool_, |a| Ok(bool_or_null(path_of(&a[1])?.matches(&jsonb_of(&a[0])?, None, true)?))),
    f("JSONB_DELETE", (2, 2), jsonb_, jsonb_delete),
    f("JSONB_DELETE_PATH", (2, 2), jsonb_, |a| {
        Ok(data(jsonpath::without_path(&jsonb_of(&a[0])?, &json_path_of(&a[1])?)?, DbType::JSONB))
    }),
    nullable("__RDB_IS_JSON", (3, 3), bool_, is_json),
    nullable("__RDB_JSON_VALUE", (4, 6), text_, |a| sql_json(a, Wanted::Value)),
    nullable("__RDB_JSON_QUERY", (4, 8), jsonb_, |a| sql_json(a, Wanted::Query)),
    nullable("__RDB_JSON_EXISTS", (4, 4), bool_, |a| sql_json(a, Wanted::Exists)),
    f("JSON_SCALAR", (1, 1), json_, |a| {
        Ok(data(
            match &a[0] {
                Value::Data { db_type: DbType::ARRAY, .. } => return Err("cannot cast type array to json scalar".to_string()),
                v => json_of(v)?,
            }
            .into_bytes(),
            DbType::JSONTEXT,
        ))
    }),
    f("JSON_SERIALIZE", (1, 1), text_, |a| Ok(text_value(text_of(&a[0])))),
    // Networks.
    f("MASKLEN", (1, 1), i32_, |a| inet_of(&a[0]).map(|n| i32_value(n[17] as i32))),
    f("FAMILY", (1, 1), i32_, |a| inet_of(&a[0]).map(|n| i32_value(n[0] as i32))),
    f("NETWORK", (1, 1), cidr_, |a| inet_of(&a[0]).map(|n| data(masked(n, n[17], false).to_vec(), DbType::CIDR))),
    f("BROADCAST", (1, 1), inet_, |a| inet_of(&a[0]).map(|n| data(masked(n, n[17], true).to_vec(), DbType::INET))),
    f("NETMASK", (1, 1), inet_, |a| inet_of(&a[0]).map(|n| data(mask_of(n, true).to_vec(), DbType::INET))),
    f("HOSTMASK", (1, 1), inet_, |a| inet_of(&a[0]).map(|n| data(mask_of(n, false).to_vec(), DbType::INET))),
    f("SET_MASKLEN", (2, 2), |t| if t.first() == Some(&DbType::CIDR) { DbType::CIDR } else { DbType::INET }, set_masklen),
    f("INET_SAME_FAMILY", (2, 2), bool_, |a| Ok(bool_value(inet_of(&a[0])?[0] == inet_of(&a[1])?[0]))),
    f("INET_MERGE", (2, 2), cidr_, inet_merge),
    // Full text.
    f("STRIP", (1, 1), vector_, |a| {
        let mut entries = ts::parse_tsvector(&text_of(&a[0]))?;
        entries.iter_mut().for_each(|e| e.positions.clear());
        Ok(vector_value(&entries))
    }),
    f("NUMNODE", (1, 1), i32_, |a| ts::query_nodes(&text_of(&a[0])).map(|n| i32_value(n as i32))),
    f("QUERYTREE", (1, 1), text_, |a| ts::query_tree(&text_of(&a[0])).map(text_value)),
    f("TS_DELETE", (2, 2), vector_, ts_delete),
    f("TS_FILTER", (2, 2), vector_, ts_filter),
    // A vector's lexemes and how often each is in it, for `ts_stat`.
    f("__RDB_LEXEME_COUNTS", (1, 1), jsonb_, |a| {
        let entries = ts::parse_tsvector(&text_of(&a[0]))?;
        let counts: Vec<String> =
            entries.iter().map(|e| format!("{}: {}", json_string(&e.lexeme), e.positions.len().max(1))).collect();
        Ok(data(jsonb::encode_text(&format!("{{{}}}", counts.join(", ")))?, DbType::JSONB))
    }),
    f("ARRAY_TO_TSVECTOR", (1, 1), vector_, array_to_tsvector),
    f("TSQUERY_PHRASE", (2, 3), text_, |a| {
        let distance = a.get(2).map(|d| int_of(d, "the distance")).transpose()?.unwrap_or(1);
        ts::phrase_tsquery(&text_of(&a[0]), &text_of(&a[1]), distance).map(text_value)
    }),
    f("TS_HEADLINE", (2, 4), text_, ts_headline),
    f("TS_RANK_CD", (2, 4), |_| DbType::F32, ts_rank_cd),
    // Sizes and shapes.
    f("PG_SIZE_PRETTY", (1, 1), text_, |a| size_pretty(&a[0]).map(text_value)),
    f("PG_SIZE_BYTES", (1, 1), i64_, |a| size_bytes(&text_of(&a[0])).map(i64_value)),
    f("AREA", (1, 1), f64_, area),
    f("CENTER", (1, 1), point_, center),
    f("DIAMETER", (1, 1), f64_, |a| radius_of(&a[0]).map(|r| float_value(2.0 * r))),
    f("RADIUS", (1, 1), f64_, |a| radius_of(&a[0]).map(float_value)),
    // What the catalogue knows by an oid (`catalog_model`, the statement's
    // model). NULL for an oid that names nothing, as PostgreSQL answers.
    volatile("PG_GET_TRIGGERDEF", (1, 2), text_, |a| {
        let pretty = a.get(1).is_some_and(|v| text_of(v).starts_with('t'));
        let text = crate::core::rql::catalog_model::trigger_definition_of(int_of(&a[0], "the trigger's oid")?, pretty);
        Ok(text.map_or(Value::Null, text_value))
    }),
    volatile("PG_GET_FUNCTIONDEF", (1, 1), text_, |a| {
        let text = crate::core::rql::catalog_model::function_definition(int_of(&a[0], "the function's oid")?);
        Ok(text.map_or(Value::Null, text_value))
    }),
    // A body here is always text, never the SQL-standard form (`prosqlbody`).
    volatile("PG_GET_FUNCTION_SQLBODY", (1, 1), text_, |_| Ok(Value::Null)),
    // No extended statistics exist here.
    volatile("PG_GET_STATISTICSOBJDEF_EXPRESSIONS", (1, 1), array_, |_| Ok(Value::Null)),
    volatile("PG_TABLESPACE_SIZE", (1, 1), i64_, |a| {
        let bytes = crate::core::rql::catalog_model::tablespace_bytes(&text_of(&a[0]))?;
        Ok(bytes.map_or(Value::Null, i64_value))
    }),
    volatile("PG_IS_WAL_REPLAY_PAUSED", (0, 0), bool_, |_| Err("recovery is not in progress".to_string())),
    // A relation's counters. PostgreSQL answers 0 for one it has counted
    // nothing for; this engine counts rows alone.
    volatile("PG_STAT_GET_NUMSCANS", (1, 1), i64_, |_| Ok(i64_value(0))),
    volatile("PG_STAT_GET_LIVE_TUPLES", (1, 1), i64_, |a| {
        Ok(i64_value(crate::core::rql::catalog_model::live_tuples(int_of(&a[0], "the relation's oid")?)))
    }),
    volatile("PG_STAT_GET_TUPLES_RETURNED", (1, 1), i64_, |_| Ok(i64_value(0))),
    volatile("PG_STAT_GET_TUPLES_FETCHED", (1, 1), i64_, |_| Ok(i64_value(0))),
    volatile("PG_STAT_GET_TUPLES_INSERTED", (1, 1), i64_, |_| Ok(i64_value(0))),
    volatile("PG_STAT_GET_TUPLES_UPDATED", (1, 1), i64_, |_| Ok(i64_value(0))),
    volatile("PG_STAT_GET_TUPLES_DELETED", (1, 1), i64_, |_| Ok(i64_value(0))),
    volatile("PG_STAT_GET_TUPLES_HOT_UPDATED", (1, 1), i64_, |_| Ok(i64_value(0))),
    volatile("PG_STAT_GET_DEAD_TUPLES", (1, 1), i64_, |_| Ok(i64_value(0))),
    volatile("PG_STAT_GET_MOD_SINCE_ANALYZE", (1, 1), i64_, |_| Ok(i64_value(0))),
    volatile("PG_STAT_GET_INS_SINCE_VACUUM", (1, 1), i64_, |_| Ok(i64_value(0))),
    volatile("PG_STAT_GET_BLOCKS_FETCHED", (1, 1), i64_, |_| Ok(i64_value(0))),
    volatile("PG_STAT_GET_BLOCKS_HIT", (1, 1), i64_, |_| Ok(i64_value(0))),
    volatile("PG_STAT_GET_VACUUM_COUNT", (1, 1), i64_, |_| Ok(i64_value(0))),
    volatile("PG_STAT_GET_AUTOVACUUM_COUNT", (1, 1), i64_, |_| Ok(i64_value(0))),
    volatile("PG_STAT_GET_ANALYZE_COUNT", (1, 1), i64_, |_| Ok(i64_value(0))),
    volatile("PG_STAT_GET_AUTOANALYZE_COUNT", (1, 1), i64_, |_| Ok(i64_value(0))),
    volatile("PG_STAT_GET_LASTSCAN", (1, 1), stamp_, |_| Ok(Value::Null)),
    volatile("PG_STAT_GET_LAST_VACUUM_TIME", (1, 1), stamp_, |_| Ok(Value::Null)),
    volatile("PG_STAT_GET_LAST_AUTOVACUUM_TIME", (1, 1), stamp_, |_| Ok(Value::Null)),
    volatile("PG_STAT_GET_LAST_ANALYZE_TIME", (1, 1), stamp_, |_| Ok(Value::Null)),
    volatile("PG_STAT_GET_LAST_AUTOANALYZE_TIME", (1, 1), stamp_, |_| Ok(Value::Null)),
    // What `more_syntax` writes its spellings to.
    f("__RDB_JULIAN", (1, 2), numeric_, julian),
    nullable("__RDB_RECORD_JSON", (0, ANY), json_, |a| record_json(a, ",")),
    // A row an outer join may leave out, NULL where the first argument is 0,
    // as `json_agg`'s element and as a value (`whole_rows`).
    nullable("__RDB_ROW_JSON", (1, ANY), json_, |a| if is_there(&a[0]) { record_json(&a[1..], ",") } else { Ok(Value::Null) }),
    nullable("__RDB_RECORD_JSON_OF", (2, ANY), json_, |a| {
        if is_there(&a[1]) { record_json(&a[2..], if is_there(&a[0]) { ",\n " } else { "," }) } else { Ok(Value::Null) }
    }),
    // A row as a value, and one an outer join may leave out (`records`).
    nullable("__RDB_RECORD", (0, ANY), record_, |a| crate::core::rql::records::make(a)),
    nullable("__RDB_RECORD_OF", (1, ANY), record_, |a| {
        if is_there(&a[0]) { crate::core::rql::records::make(&a[1..]) } else { Ok(Value::Null) }
    }),
    // Where a privilege function was given a name nothing has (its code, and
    // the message): an error for the row that asks, not for the statement.
    f("__RDB_REFUSED", (2, 2), bool_, |a| Err(format!("{}: {}", text_of(&a[0]), text_of(&a[1])))),
    // One field of a row that is a value, as its text (`whole_rows`).
    f("__RDB_RECORD_FIELD", (2, 2), text_, |a| {
        let n = crate::core::rql::expr::as_i64(&a[1]).and_then(|n| usize::try_from(n).ok()).unwrap_or(0);
        crate::core::rql::records::field_text(&a[0], n)
    }),
    // Of a relation's row it is `__rdb_record_json` (`whole_rows`).
    f("ROW_TO_JSON", (1, 1), json_, |a| match &a[0] {
        Value::Data { bytes, db_type: DbType::RECORD } => Ok(data(crate::core::rql::records::json(bytes)?.into_bytes(), DbType::JSONTEXT)),
        Value::Data { db_type, .. } => Err(format!("function row_to_json({}) does not exist", codec::pg_input_type_name(db_type))),
        Value::Null => Ok(Value::Null),
    }),
    // One text for every row value `=` calls equal (`count(DISTINCT (a, b))`).
    nullable("__RDB_ROW_KEY", (0, ANY), text_, row_key),
    nullable("__RDB_WITH_DELIMITER", (2, 2), as_first, with_delimiter),
    // The rows a PL/pgSQL function returned for these arguments.
    More { name: "__RDB_KEPT_ROWS", args: (1, ANY), strict: false, answers: text_, eval: crate::core::rql::kept_rows::find, fixed: false },
    // The first argument, evaluated in the zone the second names
    // (`expr::in_its_own_zone`).
    nullable("__RDB_IN_ZONE", (2, 2), as_first, |a| Ok(a[0].clone())),
    // Its argument, evaluated over the row an `UPDATE` makes (`expr::of_new_row`).
    nullable("__RDB_OF_NEW_ROW", (1, 1), as_first, |a| Ok(a[0].clone())),
    f("__RDB_OBJECT_AGG", (4, 4), |_| DbType::JSONTEXT, |a| object_agg(a, false)),
    f("__RDB_OBJECT_AGG_B", (4, 4), jsonb_, |a| object_agg(a, true)),
    f("__RDB_REGRESSION", (3, 3), f64_, regression),
    f("__RDB_RANGE_INTERSECT", (2, 2), as_first, range_intersect),
    // `TRY_CAST(x AS type)`, SQL Server's and DuckDB's: the text of what the
    // cast gives, NULL where it fails.
    f("__RDB_TRY_CAST", (2, 2), text_, try_cast),
    // Other databases' names for what PostgreSQL spells otherwise.
    f("LOG2", (1, 1), f64_, |a| {
        let x = float_of(&a[0])?;
        if x == 0.0 {
            return Err("cannot take logarithm of zero".to_string());
        }
        if x < 0.0 {
            return Err("cannot take logarithm of a negative number".to_string());
        }
        Ok(float_value(x.log2()))
    }),
    f("ENDS_WITH", (2, 2), bool_, |a| Ok(bool_value(text_of(&a[0]).ends_with(&text_of(&a[1]))))),
    f("GETDATABASEENCODING", (0, 0), text_, |_| Ok(text_value("UTF8".to_string()))),
    f("PG_CLIENT_ENCODING", (0, 0), text_, |_| Ok(text_value("UTF8".to_string()))),
    f("PG_CHAR_TO_ENCODING", (1, 1), i32_, |a| Ok(i32_value(encoding_number(&text_of(&a[0]))))),
];

/// The encodings' names, each at its number.
const ENCODINGS: [&str; 42] = [
    "SQL_ASCII", "EUC_JP", "EUC_CN", "EUC_KR", "EUC_TW", "EUC_JIS_2004", "UTF8", "MULE_INTERNAL", "LATIN1", "LATIN2", "LATIN3",
    "LATIN4", "LATIN5", "LATIN6", "LATIN7", "LATIN8", "LATIN9", "LATIN10", "WIN1256", "WIN1258", "WIN866", "WIN874", "KOI8R",
    "WIN1251", "WIN1252", "ISO_8859_5", "ISO_8859_6", "ISO_8859_7", "ISO_8859_8", "WIN1250", "WIN1253", "WIN1254", "WIN1255",
    "WIN1257", "KOI8U", "SJIS", "BIG5", "GBK", "UHC", "GB18030", "JOHAB", "SHIFT_JIS_2004",
];

/// `pg_encoding_to_char`: empty for a number that is none's.
pub(super) fn encoding_name(number: i64) -> &'static str {
    usize::try_from(number).ok().and_then(|n| ENCODINGS.get(n)).copied().unwrap_or("")
}

/// `pg_char_to_encoding`: -1 for a name that is none's. As PostgreSQL reads
/// one, only its letters and digits count.
fn encoding_number(name: &str) -> i32 {
    let plain = |name: &str| name.chars().filter(char::is_ascii_alphanumeric).collect::<String>().to_ascii_lowercase();
    let mut asked = plain(name);
    if let Some(page) = asked.strip_prefix("windows") {
        asked = format!("win{page}");
    }
    let known = match asked.as_str() {
        "unicode" => "utf8",
        "iso88591" => "latin1",
        "iso88592" => "latin2",
        "iso88593" => "latin3",
        "iso88594" => "latin4",
        "iso88599" => "latin5",
        "iso885910" => "latin6",
        "iso885913" => "latin7",
        "iso885914" => "latin8",
        "iso885915" => "latin9",
        "iso885916" => "latin10",
        "koi8" => "koi8r",
        "abc" | "tcvn" | "tcvn5712" | "vscii" => "win1258",
        "alt" => "win866",
        "win" => "win1251",
        "mskanji" | "shiftjis" => "sjis",
        other => other,
    };
    ENCODINGS.iter().position(|e| plain(e) == known).map_or(-1, |at| at as i32)
}

/// The entry `upper` names, called with `n` arguments: `Some(Err(()))` for
/// one that takes another number of them.
pub fn find(upper: &str, n: usize) -> Option<Result<u16, ()>> {
    let index = by_name().get(upper)?;
    let found = index.iter().find(|i| {
        let (least, most) = MORE[**i as usize].args;
        (least..=most).contains(&n)
    });
    // (A text that came here rewritten: a stored one, or another node's.)
    if upper.starts_with("__RDB_CI_") {
        crate::core::rql::collated::mark_given();
    }
    Some(found.copied().ok_or(()))
}

fn by_name() -> &'static std::collections::HashMap<&'static str, Vec<u16>> {
    static INDEX: std::sync::OnceLock<std::collections::HashMap<&'static str, Vec<u16>>> = std::sync::OnceLock::new();
    INDEX.get_or_init(|| {
        let mut index: std::collections::HashMap<&'static str, Vec<u16>> = std::collections::HashMap::new();
        for (i, entry) in MORE.iter().enumerate() {
            index.entry(entry.name).or_default().push(i as u16);
        }
        index
    })
}

/// Whether a call of this name is one of these, in any case.
pub fn is_name(name: &str) -> bool {
    name.len() <= 48 && by_name().contains_key(name.to_ascii_uppercase().as_str())
}

pub fn answers(index: u16, types: &[DbType]) -> DbType {
    (MORE[index as usize].answers)(types)
}

/// The function's name, in capitals.
pub fn name(index: u16) -> &'static str {
    MORE[index as usize].name
}

/// Whether a call answers a timestamp when its second argument is one.
pub fn is_of_its_second(index: u16) -> bool {
    matches!(MORE[index as usize].name, "DATE_BIN" | "TIME_BUCKET")
}

/// Where the names and values of a row written as JSON start among the
/// arguments; `None` for any other function.
pub fn record_fields(index: u16) -> Option<usize> {
    match MORE[index as usize].name {
        "__RDB_RECORD_JSON" => Some(0),
        "__RDB_ROW_JSON" => Some(1),
        "__RDB_RECORD_JSON_OF" => Some(2),
        _ => None,
    }
}

/// As [`record_fields`], of a call that makes a record.
pub fn record_value_fields(index: u16) -> Option<usize> {
    match MORE[index as usize].name {
        "__RDB_RECORD" => Some(0),
        "__RDB_RECORD_OF" => Some(1),
        _ => None,
    }
}

/// Whether this is `__rdb_in_zone(x, 'zone')`.
pub fn is_in_zone(index: u16) -> bool {
    MORE[index as usize].name == "__RDB_IN_ZONE"
}

/// Whether this is `__rdb_of_new_row(x)`.
pub fn is_of_new_row(index: u16) -> bool {
    MORE[index as usize].name == "__RDB_OF_NEW_ROW"
}

pub fn eval(index: u16, args: &[Value]) -> Result<Value, String> {
    let entry = &MORE[index as usize];
    if entry.strict && args.iter().any(Value::is_null) {
        return Ok(Value::Null);
    }
    (entry.eval)(args)
}

// ---------------------------------------------------------------------------

fn i32_value(v: i32) -> Value {
    data(v.to_le_bytes().to_vec(), DbType::I32)
}

fn i64_value(v: i64) -> Value {
    data(v.to_le_bytes().to_vec(), DbType::I64)
}

fn bool_value(b: bool) -> Value {
    data(vec![b as u8], DbType::BOOL)
}

fn bool_or_null(b: Option<bool>) -> Value {
    b.map_or(Value::Null, bool_value)
}

/// A `bytea`'s bytes, or a text's.
fn octets(v: &Value) -> Vec<u8> {
    match v {
        Value::Data { db_type: DbType::BYTEA, .. } => bytea_argument(v),
        other => text_of(other).into_bytes(),
    }
}

fn bit_length(a: &[Value]) -> Result<Value, String> {
    if let Value::Data { bytes, db_type: DbType::BIT | DbType::VARBIT } = &a[0] {
        return Ok(i32_value(bits_of(bytes).ok_or("could not read the bit string")?.0 as i32));
    }
    Ok(i32_value(octets(&a[0]).len() as i32 * 8))
}

fn set_byte(a: &[Value]) -> Result<Value, String> {
    let mut bytes = bytea_argument(&a[0]);
    let (at, v) = (int_of(&a[1], "the index")?, int_of(&a[2], "the new value")?);
    let n = bytes.len();
    *usize::try_from(at).ok().and_then(|at| bytes.get_mut(at)).ok_or_else(|| out_of_index(at, n))? = v as u8;
    Ok(data(bytes, DbType::BYTEA))
}

fn out_of_index(at: i64, n: usize) -> String {
    format!("index {at} out of valid range, 0..{}", n as i64 - 1)
}

fn get_bit(a: &[Value]) -> Result<Value, String> {
    let at = int_of(&a[1], "the index")?;
    if is_bit(&a[0]) {
        let Value::Data { bytes, .. } = &a[0] else { return Ok(Value::Null) };
        let (n, bits) = bits_of(bytes).ok_or("could not read the bit string")?;
        let bit = usize::try_from(at).ok().and_then(|at| bits.get(at));
        return bit.map(|b| i32_value(*b as i32)).ok_or_else(|| format!("bit index {at} out of valid range (0..{})", n as i64 - 1));
    }
    let bytes = bytea_argument(&a[0]);
    let n = bytes.len() * 8;
    if at < 0 || at >= n as i64 {
        return Err(out_of_index(at, n));
    }
    Ok(i32_value((bytes[at as usize / 8] >> (at % 8) & 1) as i32))
}

fn set_bit(a: &[Value]) -> Result<Value, String> {
    let (at, v) = (int_of(&a[1], "the index")?, int_of(&a[2], "the new value")?);
    if !(0..=1).contains(&v) {
        return Err("new bit must be 0 or 1".to_string());
    }
    if is_bit(&a[0]) {
        let Value::Data { bytes, .. } = &a[0] else { return Ok(Value::Null) };
        let (n, mut bits) = bits_of(bytes).ok_or("could not read the bit string")?;
        let bit = usize::try_from(at).ok().and_then(|at| bits.get_mut(at));
        *bit.ok_or_else(|| format!("bit index {at} out of valid range (0..{})", n as i64 - 1))? = v == 1;
        return Ok(bit_value(&bits));
    }
    let mut bytes = bytea_argument(&a[0]);
    let n = bytes.len() * 8;
    if at < 0 || at >= n as i64 {
        return Err(out_of_index(at, n));
    }
    let (byte, bit) = (at as usize / 8, at % 8);
    bytes[byte] = bytes[byte] & !(1 << bit) | (v as u8) << bit;
    Ok(data(bytes, DbType::BYTEA))
}

fn bit_count(a: &[Value]) -> Result<Value, String> {
    if is_bit(&a[0]) {
        let Value::Data { bytes, .. } = &a[0] else { return Ok(Value::Null) };
        let (_, bits) = bits_of(bytes).ok_or("could not read the bit string")?;
        return Ok(i64_value(bits.iter().filter(|b| **b).count() as i64));
    }
    Ok(i64_value(bytea_argument(&a[0]).iter().map(|b| b.count_ones() as i64).sum()))
}

/// A reflected CRC-32 under `polynomial`.
fn crc(bytes: &[u8], polynomial: u32) -> u32 {
    let mut crc = !0u32;
    for b in bytes {
        crc ^= *b as u32;
        for _ in 0..8 {
            crc = crc >> 1 ^ (polynomial & (crc & 1).wrapping_neg());
        }
    }
    !crc
}

// The C library's, which the standard library links already.
unsafe extern "C" {
    fn erf(x: f64) -> f64;
    fn erfc(x: f64) -> f64;
    fn tgamma(x: f64) -> f64;
    fn lgamma(x: f64) -> f64;
}

fn c_math(x: f64, function: unsafe extern "C" fn(f64) -> f64) -> f64 {
    // SAFETY: each takes a double by value and reads nothing else.
    unsafe { function(x) }
}

fn degrees(v: &Value, function: fn(f64) -> f64) -> Result<Value, String> {
    let x = float_of(v)?;
    if x.is_infinite() {
        return Err("input is out of range".to_string());
    }
    Ok(float_value(if x.is_nan() { x } else { function(x) }))
}

fn inverse_degrees(v: &Value, function: fn(f64) -> f64) -> Result<Value, String> {
    let x = float_of(v)?;
    if x.is_nan() {
        return Ok(float_value(x));
    }
    if !(-1.0..=1.0).contains(&x) {
        return Err("input is out of range".to_string());
    }
    Ok(float_value(function(x)))
}

/// `sin` of `x` degrees in 0..=30, exact at 0 and 30.
fn sind_low(x: f64) -> f64 {
    x.to_radians().sin() / 30f64.to_radians().sin() / 2.0
}

/// `cos` of `x` degrees in 0..=60, exact at 0 and 60.
fn cosd_low(x: f64) -> f64 {
    1.0 - (1.0 - x.to_radians().cos()) / (1.0 - 60f64.to_radians().cos()) / 2.0
}

fn sind_quadrant(x: f64) -> f64 {
    if x <= 30.0 { sind_low(x) } else { cosd_low(90.0 - x) }
}

fn cosd_quadrant(x: f64) -> f64 {
    if x <= 60.0 { cosd_low(x) } else { sind_low(90.0 - x) }
}

fn sind(x: f64) -> f64 {
    let mut x = x % 360.0;
    let mut sign = 1.0;
    if x < 0.0 {
        x = -x;
        sign = -sign;
    }
    if x > 180.0 {
        x = 360.0 - x;
        sign = -sign;
    }
    sign * sind_quadrant(if x > 90.0 { 180.0 - x } else { x })
}

fn cosd(x: f64) -> f64 {
    let mut x = (x % 360.0).abs();
    if x > 180.0 {
        x = 360.0 - x;
    }
    if x > 90.0 { -cosd_quadrant(180.0 - x) } else { cosd_quadrant(x) }
}

fn tand(x: f64) -> f64 {
    let mut x = x % 360.0;
    let mut sign = 1.0;
    if x < 0.0 {
        x = -x;
        sign = -sign;
    }
    if x > 180.0 {
        x = 360.0 - x;
        sign = -sign;
    }
    if x > 90.0 {
        x = 180.0 - x;
        sign = -sign;
    }
    let one = sind_quadrant(45.0) / cosd_quadrant(45.0);
    let v = sign * (sind_quadrant(x) / cosd_quadrant(x) / one);
    if v == 0.0 { 0.0 } else { v }
}

fn cotd(x: f64) -> f64 {
    let mut x = x % 360.0;
    let mut sign = 1.0;
    if x < 0.0 {
        x = -x;
        sign = -sign;
    }
    if x > 180.0 {
        x = 360.0 - x;
        sign = -sign;
    }
    if x > 90.0 {
        x = 180.0 - x;
        sign = -sign;
    }
    let one = cosd_quadrant(45.0) / sind_quadrant(45.0);
    let v = sign * (cosd_quadrant(x) / sind_quadrant(x) / one);
    if v == 0.0 { 0.0 } else { v }
}

fn asind(x: f64) -> f64 {
    let quadrant = |x: f64| {
        if x <= 0.5 { x.asin() / 0.5f64.asin() * 30.0 } else { 90.0 - x.acos() / 0.5f64.acos() * 60.0 }
    };
    if x >= 0.0 { quadrant(x) } else { -quadrant(-x) }
}

fn atand(x: f64) -> f64 {
    x.atan() / 1.0f64.atan() * 45.0
}

fn width_bucket_of(a: &[Value]) -> Result<Value, String> {
    let Value::Data { bytes: raw, db_type: DbType::ARRAY } = &a[1] else {
        return Err("function width_bucket(anycompatible, text) does not exist".to_string());
    };
    let (oid, dims, thresholds) = codec::decode_array_dims(raw).ok_or("could not read the array")?;
    if dims.len() > 1 {
        return Err("thresholds must be one-dimensional array".to_string());
    }
    let operand = text_of(&a[0]);
    // How many of the thresholds the operand has reached.
    let mut reached = 0;
    for t in &thresholds {
        let t = t.ok_or("thresholds array must not contain NULLs")?;
        if codec::compare_array_elements(oid, operand.as_bytes(), t) == std::cmp::Ordering::Less {
            break;
        }
        reached += 1;
    }
    Ok(i32_value(reached))
}

/// `to_bin`, `to_oct`: the integer's two's complement, `bits` at a time.
fn based(v: &Value, bits: u32) -> Result<Value, String> {
    let n = int_of(v, "the value")?;
    let wide = matches!(v, Value::Data { db_type: DbType::I64 | DbType::U64 | DbType::U32, .. });
    let n = if wide { n as u64 } else { n as i32 as u32 as u64 };
    Ok(text_value(if bits == 1 { format!("{n:b}") } else { format!("{n:o}") }))
}

/// `to_number(text, template)`: the digits the template places, and a sign.
fn to_number(a: &[Value]) -> Result<Value, String> {
    let (text, template) = (text_of(&a[0]), text_of(&a[1]).to_ascii_uppercase());
    let text: Vec<char> = text.chars().collect();
    let t: Vec<char> = template.chars().collect();
    let (mut at, mut i) = (0usize, 0usize);
    let (mut digits, mut negative, mut point, mut shift) = (String::new(), false, false, 0u32);
    let leading_space = |at: &mut usize| {
        while text.get(*at) == Some(&' ') {
            *at += 1;
        }
    };
    let starts = |i: usize, w: &str| w.chars().enumerate().all(|(k, c)| t.get(i + k) == Some(&c));
    let has_sign_word = template.contains('S') || template.contains("MI") || template.contains("PL") || template.contains("SG");
    leading_space(&mut at);
    while i < t.len() {
        if starts(i, "FM") || starts(i, "TH") {
            i += 2;
            continue;
        }
        if starts(i, "PR") {
            if matches!(text.get(at), Some('>')) {
                at += 1;
            }
            i += 2;
            continue;
        }
        if starts(i, "MI") || starts(i, "PL") || starts(i, "SG") || t[i] == 'S' {
            match text.get(at) {
                Some('-') => {
                    negative = true;
                    at += 1;
                }
                Some('+') => at += 1,
                _ => {}
            }
            i += if t[i] == 'S' && !starts(i, "SG") { 1 } else { 2 };
            continue;
        }
        match t[i] {
            '9' | '0' => {
                if digits.is_empty() {
                    leading_space(&mut at);
                    match text.get(at) {
                        Some('-') if !has_sign_word => {
                            negative = true;
                            at += 1;
                        }
                        Some('+') if !has_sign_word => at += 1,
                        Some('<') if template.contains("PR") => {
                            negative = true;
                            at += 1;
                        }
                        _ => {}
                    }
                }
                match text.get(at) {
                    Some(c) if c.is_ascii_digit() => {
                        digits.push(*c);
                        at += 1;
                    }
                    // Fewer digits than places before the point: the point
                    // is met early and the place left empty.
                    _ => {}
                }
            }
            '.' | 'D' => {
                if text.get(at) == Some(&'.') {
                    at += 1;
                    digits.push('.');
                    point = true;
                }
            }
            ',' | 'G' => {
                if text.get(at) == Some(&',') {
                    at += 1;
                }
            }
            'V' => shift = t[i + 1..].iter().filter(|c| matches!(c, '9' | '0')).count() as u32,
            'L' => {
                if text.get(at).is_some_and(|c| !c.is_ascii_digit() && !matches!(c, '-' | '+' | '.' | ',')) {
                    at += 1;
                }
            }
            '"' => {
                i += 1;
                while i < t.len() && t[i] != '"' {
                    at += 1;
                    i += 1;
                }
            }
            _ => at += 1,
        }
        i += 1;
    }
    if !digits.bytes().any(|b| b.is_ascii_digit()) {
        return Err(format!("invalid input syntax for type numeric: \"{}\"", text_of(&a[0])));
    }
    // The declared places after the point, as the template writes them.
    let places = match template.split_once(['.', 'D']) {
        Some((_, after)) => after.chars().filter(|c| matches!(c, '9' | '0')).count() as u32,
        None => 0,
    };
    let _ = point;
    let written = if digits.starts_with('.') { format!("0{digits}") } else { digits };
    let mut n = pgn::parse_text(written.trim_end_matches('.')).ok_or("invalid input syntax for type numeric")?;
    if shift > 0 {
        n = n.div(PgNum::int(10i128.pow(shift.min(30))))?.ok_or("numeric field overflow")?;
        n = PgNum::trimmed(n.m, n.s);
    } else {
        n = n.round_to(places.min(n.s)).ok_or("numeric field overflow")?;
    }
    if negative {
        n = PgNum::int(0).sub(n).ok_or("numeric field overflow")?;
    }
    Ok(numeric_value(n))
}

fn random_range(a: &[Value]) -> Result<Value, String> {
    use rand::RngExt;
    let mut rng = rand::rng();
    let kinds: Vec<DbType> = a.iter().filter_map(|v| v.db_type().cloned()).collect();
    match random_range_type(&kinds) {
        DbType::DECIMAL => {
            let (lo, hi) = (numeric_of(&a[0])?, numeric_of(&a[1])?);
            let scale = lo.s.max(hi.s);
            let (lo, hi) = (lo.units_at(scale).ok_or("numeric field overflow")?, hi.units_at(scale).ok_or("numeric field overflow")?);
            if lo > hi {
                return Err("lower bound must be less than or equal to upper bound".to_string());
            }
            Ok(numeric_value(PgNum::new(rng.random_range(lo..=hi), scale).ok_or("numeric field overflow")?))
        }
        kind => {
            let (lo, hi) = (int_of(&a[0], "the lower bound")?, int_of(&a[1], "the upper bound")?);
            if lo > hi {
                return Err("lower bound must be less than or equal to upper bound".to_string());
            }
            let v = rng.random_range(lo..=hi);
            Ok(if kind == DbType::I64 { i64_value(v) } else { i32_value(v as i32) })
        }
    }
}

fn random_normal(a: &[Value]) -> Result<Value, String> {
    use rand::RngExt;
    let mean = a.first().map(float_of).transpose()?.unwrap_or(0.0);
    let deviation = a.get(1).map(float_of).transpose()?.unwrap_or(1.0);
    let mut rng = rand::rng();
    // Box and Muller's; the first is kept off zero, whose logarithm is not.
    let (u, v): (f64, f64) = (1.0 - rng.random::<f64>(), rng.random());
    Ok(float_value(mean + deviation * (-2.0 * u.ln()).sqrt() * (std::f64::consts::TAU * v).cos()))
}

fn normalized(text: &str, form: Option<&Value>) -> Result<String, String> {
    use unicode_normalization::UnicodeNormalization;
    let form = form.map_or("NFC".to_string(), |f| text_of(f).to_ascii_uppercase());
    Ok(match form.as_str() {
        "NFC" => text.nfc().collect(),
        "NFD" => text.nfd().collect(),
        "NFKC" => text.nfkc().collect(),
        "NFKD" => text.nfkd().collect(),
        other => return Err(format!("invalid normalization form: {}", other.to_ascii_lowercase())),
    })
}

fn text_array(items: &[String]) -> Value {
    let dims = [items.len()];
    data(
        codec::build_array_dims(25, if items.is_empty() { &[] } else { &dims }, items.iter().map(|i| Some(i.as_bytes()))),
        DbType::ARRAY,
    )
}

fn parse_ident(a: &[Value]) -> Result<Value, String> {
    let text = text_of(&a[0]);
    let strict = a.get(1).map(bool_argument).transpose()?.unwrap_or(true);
    let invalid = |why: &str| {
        if why.is_empty() {
            format!("string is not a valid identifier: \"{text}\"")
        } else {
            format!("string is not a valid identifier: \"{text}\": {why}")
        }
    };
    let mut names = Vec::new();
    let mut rest = text.trim_start();
    loop {
        if let Some(quoted) = rest.strip_prefix('"') {
            let (mut name, mut closed) = (String::new(), None);
            let mut chars = quoted.char_indices().peekable();
            while let Some((i, c)) = chars.next() {
                if c != '"' {
                    name.push(c);
                } else if chars.peek().is_some_and(|(_, n)| *n == '"') {
                    chars.next();
                    name.push('"');
                } else {
                    closed = Some(i + 1);
                    break;
                }
            }
            let end = closed.ok_or_else(|| invalid("String has unclosed double quotes."))?;
            if name.is_empty() {
                return Err(invalid("Quoted identifier must not be empty."));
            }
            names.push(name);
            rest = &quoted[end..];
        } else {
            let starts = |c: char| c == '_' || c.is_alphabetic();
            let end = rest.find(|c: char| !(starts(c) || c.is_ascii_digit() || c == '$')).unwrap_or(rest.len());
            if end == 0 || !rest.starts_with(starts) {
                return Err(invalid(if names.is_empty() && !rest.starts_with('.') { "" } else { "No valid identifier before \".\"." }));
            }
            names.push(rest[..end].to_ascii_lowercase());
            rest = &rest[end..];
        }
        rest = rest.trim_start();
        match rest.strip_prefix('.') {
            Some(after) => {
                rest = after.trim_start();
                if rest.is_empty() {
                    return Err(invalid("No valid identifier after \".\"."));
                }
            }
            None if rest.is_empty() || !strict => break,
            None => return Err(invalid("")),
        }
    }
    Ok(text_array(&names))
}

fn unistr(text: &str) -> Result<String, String> {
    let mut out = String::with_capacity(text.len());
    let mut rest = text;
    let bad = || "invalid Unicode escape".to_string();
    let mut high: Option<u32> = None;
    while let Some(at) = rest.find('\\') {
        if at > 0 && high.is_some() {
            return Err("invalid Unicode surrogate pair".to_string());
        }
        out.push_str(&rest[..at]);
        rest = &rest[at + 1..];
        if let Some(after) = rest.strip_prefix('\\') {
            out.push('\\');
            rest = after;
            continue;
        }
        let (skip, digits) = match rest.chars().next() {
            Some('+') => (1, 6),
            Some('u') => (1, 4),
            Some('U') => (1, 8),
            _ => (0, 4),
        };
        let hex = rest.get(skip..skip + digits).filter(|h| h.bytes().all(|b| b.is_ascii_hexdigit())).ok_or_else(bad)?;
        let code = u32::from_str_radix(hex, 16).map_err(|_| bad())?;
        rest = &rest[skip + digits..];
        match (high.take(), code) {
            (None, 0xD800..=0xDBFF) => high = Some(code),
            (Some(h), 0xDC00..=0xDFFF) => {
                out.push(char::from_u32(0x10000 + ((h - 0xD800) << 10) + (code - 0xDC00)).ok_or_else(bad)?)
            }
            (Some(_), _) | (None, 0xDC00..=0xDFFF) => return Err("invalid Unicode surrogate pair".to_string()),
            (None, c) => out.push(char::from_u32(c).filter(|c| *c != '\0').ok_or("invalid Unicode code point")?),
        }
    }
    if high.is_some() {
        return Err("invalid Unicode surrogate pair".to_string());
    }
    out.push_str(rest);
    Ok(out)
}

/// The spans of `pattern`'s matches in `text` from its `start`th character.
#[allow(clippy::type_complexity)]
fn spans(name: &str, text: &str, pattern: &str, start: i64, flags: &str) -> Result<Vec<Vec<Option<(usize, usize)>>>, String> {
    if start < 1 {
        return Err(format!("invalid value for parameter \"start\": {start}"));
    }
    exact_boundaries(name, pattern)?;
    let re = crate::core::rql::pg_regex::compile_cached(pattern, flags).map_err(|e| e.message())?;
    let from = text.char_indices().nth(start as usize - 1).map_or(text.len(), |(b, _)| b);
    re.spans(text, from)
        .ok_or_else(|| format!("{name} over non-ASCII text with the pattern '{pattern}' is not supported yet"))
}

/// `substring(s FROM pattern)`: the first parenthesised part of the first
/// match, or the whole match when the pattern has none.
fn substring_regex(text: &str, pattern: &str) -> Result<Value, String> {
    let found = spans("substring", text, pattern, 1, "")?;
    Ok(match found.first() {
        None => Value::Null,
        Some(groups) => match if groups.len() > 1 { groups[1] } else { groups[0] } {
            Some((a, b)) => text_value(text[a..b].to_string()),
            None => Value::Null,
        },
    })
}

/// `x` cast to the type `a[1]` names, as the type's text; NULL when the cast
/// fails. The value itself is cast (`3.7` to an integer is 4), and what it
/// gives has to fit the type as written (`numeric(3, 1)`).
fn try_cast(a: &[Value]) -> Result<Value, String> {
    let name = text_of(&a[1]);
    // A type that does not exist is an error, not a value that fails.
    let reads = |text: &str| crate::core::rql::expr::input_is_valid(text, &name);
    let text = match crate::core::rql::expr::cast_target(&name) {
        Some(target) => match crate::core::rql::expr::cast(a[0].clone(), &target) {
            Ok(value) => text_of(&value),
            Err(_) => return reads("").map(|_| Value::Null),
        },
        None => text_of(&a[0]),
    };
    Ok(if reads(&text)? { text_value(text) } else { Value::Null })
}

/// `substring(s SIMILAR pattern ESCAPE e)`: the part of `s` between the
/// pattern's two `e"` marks when the whole of it is like the pattern. The
/// first part takes as little as it can and the second as much.
fn substring_similar(a: &[Value]) -> Result<Value, String> {
    if a.iter().any(Value::is_null) {
        return Ok(Value::Null);
    }
    let (text, pattern, escape) = (text_of(&a[0]), text_of(&a[1]), text_of(&a[2]));
    let mut escapes = escape.chars();
    let escape = escapes.next();
    if escapes.next().is_some() {
        return Err("invalid escape string".to_string());
    }
    let mut parts = vec![String::new()];
    let mut chars = pattern.chars();
    while let Some(c) = chars.next() {
        if Some(c) != escape {
            parts.last_mut().expect("one").push(c);
            continue;
        }
        match chars.next() {
            Some('"') => parts.push(String::new()),
            next => {
                let part = parts.last_mut().expect("one");
                part.push(c);
                part.extend(next);
            }
        }
    }
    if parts.len() > 3 {
        return Err("SQL regular expression may not contain more than two escape-double-quote separators".to_string());
    }
    let is_like = |t: &str, p: &str| crate::core::similar_to::matches(t, p, escape);
    if parts.len() == 1 {
        return Ok(if is_like(&text, &parts[0])? { text_value(text) } else { Value::Null });
    }
    let (first, middle, last) = (&parts[0], &parts[1], parts.get(2).map_or("", String::as_str));
    let ends: Vec<usize> = text.char_indices().map(|(i, _)| i).chain([text.len()]).collect();
    // Every place the last part may start at, once, the latest first.
    let mut tails = Vec::new();
    for to in ends.iter().rev() {
        stop_if_told()?;
        if is_like(&text[*to..], last)? {
            tails.push(*to);
        }
    }
    for from in &ends {
        stop_if_told()?;
        if !is_like(&text[..*from], first)? {
            continue;
        }
        for to in tails.iter().take_while(|to| *to >= from) {
            stop_if_told()?;
            if is_like(&text[*from..*to], middle)? {
                return Ok(text_value(text[*from..*to].to_string()));
            }
        }
    }
    Ok(Value::Null)
}

/// The error of a statement told to stop (a timeout, a cancel), for a loop
/// over the places in one value.
fn stop_if_told() -> Result<(), String> {
    crate::core::cancel::tripped().map_or(Ok(()), |reason| Err(reason.eval_error().to_string()))
}

fn regexp_instr(a: &[Value]) -> Result<Value, String> {
    let (text, pattern) = (text_of(&a[0]), text_of(&a[1]));
    let at = |i: usize, what: &str, or: i64| a.get(i).map(|v| int_of(v, what)).transpose().map(|v| v.unwrap_or(or));
    let (start, nth, end) = (at(2, "the start", 1)?, at(3, "the occurrence", 1)?, at(4, "the end option", 0)?);
    let flags = a.get(5).map(text_of).unwrap_or_default();
    let group = at(6, "the subexpression", 0)?;
    for (value, name, ok) in [(start, "start", start >= 1), (nth, "n", nth >= 1), (end, "endoption", (0..=1).contains(&end)), (group, "subexpr", group >= 0)] {
        if !ok {
            return Err(format!("invalid value for parameter \"{name}\": {value}"));
        }
    }
    if flags.contains('g') {
        return Err("regexp_instr() does not support the \"global\" option".to_string());
    }
    let found = spans("regexp_instr", &text, &pattern, start, &flags)?;
    let span = found.get(nth as usize - 1).and_then(|g| g.get(group as usize).copied().flatten());
    Ok(i32_value(span.map_or(0, |(from, to)| text[..if end == 1 { to } else { from }].chars().count() as i32 + 1)))
}

/// What `regexp_match` gives for one match: its groups, or all of it.
pub(super) fn groups_value(text: &str, groups: &[Option<(usize, usize)>]) -> Value {
    let wanted = if groups.len() > 1 { &groups[1..] } else { groups };
    let dims = [wanted.len()];
    data(codec::build_array_dims(25, &dims, wanted.iter().map(|g| g.map(|(a, b)| text[a..b].as_bytes()))), DbType::ARRAY)
}

/// The arguments in runs of `each`, without those whose last is NULL.
fn present(a: &[Value], each: usize) -> Vec<Value> {
    a.chunks(each).filter(|run| run.last().is_some_and(|v| !v.is_null())).flatten().cloned().collect()
}

fn regexp_match(a: &[Value]) -> Result<Value, String> {
    let (text, flags) = (text_of(&a[0]), a.get(2).map(text_of).unwrap_or_default());
    if flags.contains('g') {
        return Err("regexp_match() does not support the \"global\" option".to_string());
    }
    let found = spans("regexp_match", &text, &text_of(&a[1]), 1, &flags)?;
    Ok(found.first().map_or(Value::Null, |g| groups_value(&text, g)))
}

/// Every match's groups, or the first's without the flag `g`:
/// `regexp_matches`, a row each.
pub fn regexp_matches(a: &[Value]) -> Result<Vec<Value>, String> {
    if a.iter().any(Value::is_null) {
        return Ok(Vec::new());
    }
    let (text, flags) = (text_of(&a[0]), a.get(2).map(text_of).unwrap_or_default());
    let found = spans("regexp_matches", &text, &text_of(&a[1]), 1, &flags.replace('g', ""))?;
    let take = if flags.contains('g') { found.len() } else { 1 };
    Ok(found.iter().take(take).map(|g| groups_value(&text, g)).collect())
}

/// `regexp_replace(s, pattern, replacement, start [, n [, flags]])`.
fn regexp_replace_from(a: &[Value]) -> Result<Value, String> {
    let (text, pattern, replacement) = (text_of(&a[0]), text_of(&a[1]), text_of(&a[2]));
    let start = int_of(&a[3], "the start")?;
    let nth = a.get(4).map(|v| int_of(v, "the occurrence")).transpose()?;
    let flags = a.get(5).map(text_of).unwrap_or_default();
    if nth.is_some_and(|n| n < 0) {
        return Err(format!("invalid value for parameter \"n\": {}", nth.unwrap_or(0)));
    }
    // A given `n` decides; without one the flag does.
    let only = match nth {
        Some(0) => None,
        Some(n) => Some(n as usize),
        None if flags.contains('g') => None,
        None => Some(1),
    };
    let found = spans("regexp_replace", &text, &pattern, start, &flags.replace('g', ""))?;
    let mut out = String::with_capacity(text.len());
    let mut growth = crate::core::large_memory::Growth::default();
    let mut last = 0;
    for (i, groups) in found.iter().enumerate() {
        let Some((from, to)) = groups[0] else { continue };
        if only.is_some_and(|n| n != i + 1) {
            continue;
        }
        out.push_str(&text[last..from]);
        growth.reach_value(out.len() as u64)?;
        let mut chars = replacement.chars();
        while let Some(c) = chars.next() {
            if c != '\\' {
                out.push(c);
                continue;
            }
            match chars.next() {
                Some('&') => out.push_str(&text[from..to]),
                Some(d @ '1'..='9') => {
                    if let Some((x, y)) = groups.get(d as usize - '0' as usize).copied().flatten() {
                        out.push_str(&text[x..y]);
                    }
                }
                Some('\\') => out.push('\\'),
                Some(other) => {
                    out.push('\\');
                    out.push(other);
                }
                None => out.push('\\'),
            }
        }
        last = to;
    }
    out.push_str(&text[last..]);
    Ok(text_value(out))
}

/// `__rdb_with_delimiter(value, delimiter)`: what `string_agg`
/// collects where each value has a delimiter of its own.
fn with_delimiter(a: &[Value]) -> Result<Value, String> {
    use crate::core::rql::aggregate;
    let Value::Data { bytes, db_type } = &a[0] else { return Ok(Value::Null) };
    let of_kind = |v: &Value| match v {
        Value::Null => true,
        Value::Data { db_type: t, .. } => (*db_type == DbType::BYTEA) == (*t == DbType::BYTEA) && matches!(t, DbType::STRING | DbType::CHAR | DbType::BYTEA),
    };
    if !of_kind(&a[0]) || !of_kind(&a[1]) {
        let named = |v: &Value| match v {
            Value::Data { db_type, .. } => codec::pg_input_type_name(db_type),
            Value::Null => "unknown",
        };
        return Err(format!("function string_agg({}, {}) does not exist", named(&a[0]), named(&a[1])));
    }
    if *db_type == DbType::BYTEA {
        let own = match &a[1] {
            Value::Data { bytes, .. } => Some(bytes.as_slice()),
            Value::Null => None,
        };
        return Ok(data(aggregate::bytes_with_delimiter(bytes, own), DbType::BYTEA));
    }
    let own = (!a[1].is_null()).then(|| text_of(&a[1]));
    Ok(text_value(aggregate::with_delimiter(&text_of(&a[0]), own.as_deref())))
}

// ---------------------------------------------------------------------------
// dates and times

fn interval_of(v: &Value) -> Result<Interval, String> {
    match v {
        Value::Data { bytes, db_type: DbType::INTERVAL } => pg_types::decode_interval(bytes).ok_or("an interval could not be read".to_string()),
        other => pg_types::parse_interval(&text_of(other))
            .ok_or_else(|| format!("invalid input syntax for type interval: \"{}\"", text_of(other))),
    }
}

/// An instant as `like`'s type holds it.
fn stamp_like(us: i64, like: &Value) -> Value {
    match like {
        Value::Data { db_type: t @ (DbType::TIMESTAMP | DbType::DATETIME), .. } => data(us.to_le_bytes().to_vec(), t.clone()),
        Value::Data { db_type: DbType::DATE, .. } => {
            let days = us.div_euclid(86_400_000_000) - pg_types::PG_EPOCH_DAYS as i64;
            data((days as i32).to_be_bytes().to_vec(), DbType::DATE)
        }
        _ => data(us.to_le_bytes().to_vec(), DbType::DATETIME),
    }
}

/// Whether `v` is `infinity` or `-infinity`, which stays itself whatever is
/// added to it.
fn is_infinite(v: &Value) -> bool {
    matches!(v, Value::Data { bytes, db_type } if crate::core::date_input::infinity_of(db_type, bytes).is_some())
}

/// `at` brought down to a multiple of `stride` from `origin`.
fn bin(stride: &Value, at: &Value, origin: i64) -> Result<Value, String> {
    let iv = interval_of(stride)?;
    if iv.infinity().is_some() {
        return Err("timestamps cannot be binned into infinite intervals".to_string());
    }
    if iv.months != 0 {
        return Err("0A000: timestamps cannot be binned into intervals containing months or years".to_string());
    }
    let width = iv.days as i64 * 86_400_000_000 + iv.micros;
    if width <= 0 {
        return Err("stride must be greater than zero".to_string());
    }
    if is_infinite(at) {
        return Ok(at.clone());
    }
    let us = timestamp_of(at)?;
    let moved = us.checked_sub(origin).ok_or("interval out of range")?.div_euclid(width) * width + origin;
    Ok(stamp_like(moved, at))
}

fn time_bucket(a: &[Value]) -> Result<Value, String> {
    let iv = interval_of(&a[0])?;
    if iv.infinity().is_some() {
        return Err("timestamps cannot be binned into infinite intervals".to_string());
    }
    if iv.months == 0 {
        // 2000-01-03.
        let origin = a.get(2).map(timestamp_of).transpose()?.unwrap_or(946_857_600_000_000);
        return bin(&a[0], &a[1], origin);
    }
    if iv.days != 0 || iv.micros != 0 {
        return Err("month intervals cannot have day or time component".to_string());
    }
    if iv.months < 0 {
        return Err("stride must be greater than zero".to_string());
    }
    let origin = fields_of(a.get(2).map(timestamp_of).transpose()?.unwrap_or(946_684_800_000_000));
    let at = fields_of(timestamp_of(&a[1])?);
    let since = (at.year - origin.year) * 12 + at.month - origin.month;
    let months = since.div_euclid(iv.months as i64) * iv.months as i64 + (origin.year * 12 + origin.month - 1);
    let days = codec::days_from_civil(months.div_euclid(12), months.rem_euclid(12) as u32 + 1, 1);
    Ok(stamp_like(days * 86_400_000_000, &a[1]))
}

fn date_diff(a: &[Value]) -> Result<Value, String> {
    let unit = text_of(&a[0]).trim().to_ascii_lowercase();
    let (from, to) = (timestamp_of(&a[1])?, timestamp_of(&a[2])?);
    let (f, t) = (fields_of(from), fields_of(to));
    let crossed = |width: i64, origin: i64| (to - origin).div_euclid(width) - (from - origin).div_euclid(width);
    const DAY: i64 = 86_400_000_000;
    Ok(i64_value(match unit.trim_end_matches('s') {
        "year" => t.year - f.year,
        "quarter" => (t.year * 4 + (t.month - 1) / 3) - (f.year * 4 + (f.month - 1) / 3),
        "month" => (t.year * 12 + t.month) - (f.year * 12 + f.month),
        // Weeks start on a Monday; 1970-01-05 was one.
        "week" => crossed(7 * DAY, 4 * DAY),
        "day" => crossed(DAY, 0),
        "hour" => crossed(3_600_000_000, 0),
        "minute" => crossed(60_000_000, 0),
        "second" => crossed(1_000_000, 0),
        "millisecond" => crossed(1_000, 0),
        "microsecond" => to - from,
        _ => return Err(format!("unit \"{unit}\" not recognized for date_diff")),
    }))
}

fn make_time(a: &[Value]) -> Result<Value, String> {
    let (h, m, s) = (int_of(&a[0], "the hour")?, int_of(&a[1], "the minute")?, float_of(&a[2])?);
    if !(0..=24).contains(&h) || !(0..60).contains(&m) || !(0.0..=60.0).contains(&s) || (h == 24 && (m > 0 || s > 0.0)) {
        return Err(format!("time field value out of range: {h}:{m:02}:{s}"));
    }
    let us = (h * 3600 + m * 60) * 1_000_000 + (s * 1e6).round() as i64;
    let text = format!("{:02}:{:02}:{:02}.{:06}", us / 3_600_000_000, us / 60_000_000 % 60, us / 1_000_000 % 60, us % 1_000_000);
    crate::core::rql::expr::cast(text_value(text), &DbType::TIME)
}

fn make_timestamptz(a: &[Value]) -> Result<Value, String> {
    let Value::Data { bytes, .. } = call(PgFunc::MakeTimestamp, &a[..6])? else { return Ok(Value::Null) };
    let local = i64::from_le_bytes(bytes.as_slice().try_into().map_err(|_| "a timestamp could not be read")?);
    let us = match a.get(6) {
        None => local,
        Some(zone) => shift_zone(local, &zone_of(zone)?, false)?,
    };
    Ok(data(us.to_le_bytes().to_vec(), DbType::DATETIME))
}

/// `date_add(at, span [, zone])` and, with a first argument of -1,
/// `date_subtract`: the days and months counted on the zone's clock.
fn date_shift(a: &[Value]) -> Result<Value, String> {
    let sign = int_of(&a[0], "the direction")?;
    let iv = interval_of(&a[2])?;
    let iv = if sign < 0 { iv.negated().ok_or("interval out of range")? } else { iv };
    let out_of_range = || "timestamp out of range".to_string();
    if is_infinite(&a[1]) || iv.infinity().is_some() {
        let Value::Data { bytes, .. } = crate::core::rql::expr::cast(a[1].clone(), &DbType::DATETIME)? else { return Ok(Value::Null) };
        let at = i64::from_le_bytes(bytes.as_slice().try_into().map_err(|_| "a timestamp could not be read")?);
        let us = pg_types::shift_timestamp(at, iv).ok_or_else(out_of_range)?;
        return Ok(data(us.to_le_bytes().to_vec(), DbType::DATETIME));
    }
    let at = timestamp_of(&a[1])?;
    let us = match a.get(3) {
        None => pg_types::shift_timestamp(at, iv).ok_or_else(out_of_range)?,
        Some(zone) => {
            let zone = zone_of(zone)?;
            let local = shift_zone(at, &zone, true)?;
            let moved = pg_types::shift_timestamp(local, Interval { micros: 0, ..iv }).ok_or_else(out_of_range)?;
            shift_zone(moved, &zone, false)?.checked_add(iv.micros).ok_or_else(out_of_range)?
        }
    };
    Ok(data(us.to_le_bytes().to_vec(), DbType::DATETIME))
}

/// The instant `at` truncated to a unit of the wall clock of a zone.
fn date_trunc_zone(a: &[Value]) -> Result<Value, String> {
    let unit = text_of(&a[0]).trim().to_ascii_lowercase();
    let truncated = |us: i64| {
        codec::truncate_timestamp_us(us, &unit).ok_or_else(|| {
            format!("unit \"{unit}\" not recognized for type timestamp with time zone")
        })
    };
    truncated(0)?;
    let zone = zone_of(&a[2])?;
    if let Value::Data { bytes, .. } = &a[1]
        && is_infinite(&a[1])
    {
        return Ok(data(bytes.clone(), DbType::DATETIME));
    }
    let at = timestamp_of(&a[1])?;
    let local = shift_zone(at, &zone, true)?;
    let start = truncated(local)?;
    // Below a day the offset stays: an hour the clock repeats is truncated
    // to itself, not to the other one.
    let below_a_day = ["microsecond", "millisecond", "second", "minute", "hour"].contains(&unit.trim_end_matches('s'));
    let us = if below_a_day {
        at.checked_sub(local - start).ok_or("timestamp out of range")?
    } else {
        shift_zone(start, &zone, false)?
    };
    Ok(data(us.to_le_bytes().to_vec(), DbType::DATETIME))
}

/// `extract(julian from at)`: a date's number, or a timestamp's with the
/// part of the day that has passed. `date_part`'s has a second argument, and
/// is then cast to a float: only a float has an infinity here.
fn julian(a: &[Value]) -> Result<Value, String> {
    if let Value::Data { bytes, db_type } = &a[0]
        && let Some(last) = crate::core::date_input::infinity_of(db_type, bytes)
    {
        if a.len() < 2 {
            return Err("the julian of an infinite date or timestamp is not supported".to_string());
        }
        return Ok(float_value(if last { f64::INFINITY } else { f64::NEG_INFINITY }));
    }
    let us = timestamp_of(&a[0])?;
    let day = PgNum::int(2_440_588 + us.div_euclid(86_400_000_000) as i128);
    if matches!(&a[0], Value::Data { db_type: DbType::DATE, .. }) {
        return Ok(numeric_value(day));
    }
    let passed = PgNum::int(us.rem_euclid(86_400_000_000) as i128).div(PgNum::int(86_400_000_000))?;
    passed.and_then(|p| day.add(p)).map(numeric_value).ok_or("numeric field overflow".to_string())
}

/// `to_char(interval, template)`.
pub(super) fn to_char_interval(value: &Value, fmt: &str) -> Result<String, String> {
    let iv = interval_of(value)?;
    let (years, months) = (iv.months as i64 / 12, iv.months as i64 % 12);
    let seconds = iv.micros / 1_000_000;
    let (hour, minute, second, micros) = (seconds / 3600, seconds / 60 % 60, seconds % 60, iv.micros % 1_000_000);
    let mut out = String::new();
    for piece in template(fmt) {
        let (name, fill, ordinal) = match piece {
            Piece::Literal(text) => {
                out.push_str(&text);
                continue;
            }
            Piece::Pattern { name, fill, ordinal, .. } => (name, fill, ordinal),
        };
        let num = |v: i64, width: usize| {
            let digits = if fill {
                v.to_string()
            } else if v < 0 {
                format!("-{:0width$}", -v)
            } else {
                format!("{v:0width$}")
            };
            match ordinal {
                Some(upper) => with_ordinal(digits, v, upper),
                None => digits,
            }
        };
        let upper = name.to_ascii_uppercase();
        let hour12 = if hour % 12 == 0 { 12 * if hour < 0 { -1 } else { 1 } } else { hour % 12 };
        out.push_str(&match upper.as_str() {
            "YYYY" => num(years, 4),
            "YYY" => num(years % 1000, 3),
            "YY" => num(years % 100, 2),
            "Y" => num(years % 10, 1),
            "Y,YYY" => format!("{},{:03}", years / 1000, years % 1000),
            "CC" => num(years / 100, 2),
            "MM" => num(months, 2),
            "DD" => num(iv.days as i64, 2),
            "DDD" => num(iv.months as i64 * 30 + iv.days as i64, 3),
            "HH24" => num(hour, 2),
            "HH12" | "HH" => num(hour12, 2),
            "MI" => num(minute, 2),
            "SS" => num(second, 2),
            "SSSS" | "SSSSS" => num(seconds, 1),
            "MS" => num(micros / 1000, 3),
            "US" => num(micros, 6),
            "FF1" | "FF2" | "FF3" | "FF4" | "FF5" | "FF6" => {
                let places = (upper.as_bytes()[2] - b'0') as u32;
                num(micros / 10i64.pow(6 - places), places as usize)
            }
            "AM" | "PM" => cased(name, if hour.rem_euclid(24) < 12 { "AM" } else { "PM" }),
            _ => return Err("invalid format specification for an interval value".to_string()),
        });
    }
    Ok(out)
}

// ---------------------------------------------------------------------------
// arrays

type Parts<'a> = (i32, Vec<usize>, Vec<Option<&'a [u8]>>);

fn array_of(v: &Value) -> Result<Parts<'_>, String> {
    match v {
        Value::Data { bytes, db_type: DbType::ARRAY } => codec::decode_array_dims(bytes).ok_or("could not read the array".to_string()),
        _ => Err("the first argument must be an array".to_string()),
    }
}

/// Where each dimension of `v` starts; nothing for one that is no array.
fn array_lower_of(v: &Value) -> Vec<i32> {
    match v {
        Value::Data { bytes, db_type: DbType::ARRAY } => codec::array_lower(bytes),
        _ => Vec::new(),
    }
}

/// `built`, an array of the dimensions of `like`, starting where that does.
fn placed_as(built: Vec<u8>, like: &Value) -> Value {
    data(codec::with_array_lower(built, &array_lower_of(like)), DbType::ARRAY)
}

fn labels_at(a: &[Value]) -> Result<Value, String> {
    let (_, _, labels) = array_of(&a[1])?;
    let (_, dims, elements) = array_of(&a[2])?;
    let mut found: Vec<Option<String>> = Vec::with_capacity(elements.len());
    for element in &elements {
        found.push(match element {
            None => None,
            Some(value) => match labels.iter().position(|l| *l == Some(*value)) {
                Some(at) => Some((at + 1).to_string()),
                None => {
                    return Err(format!(
                        "invalid input value for enum {}: \"{}\"",
                        text_of(&a[0]),
                        String::from_utf8_lossy(value)
                    ));
                }
            },
        });
    }
    Ok(placed_as(
        codec::build_array_dims(23, if found.is_empty() { &[] } else { &dims }, found.iter().map(|f| f.as_ref().map(|f| f.as_bytes()))),
        &a[2],
    ))
}

/// The labels `a[0]` at the places `a[1]`, what [`labels_at`] was given.
fn labels_of(a: &[Value]) -> Result<Value, String> {
    let (oid, _, labels) = array_of(&a[0])?;
    let (_, dims, places) = array_of(&a[1])?;
    let mut found: Vec<Option<&[u8]>> = Vec::with_capacity(places.len());
    for place in &places {
        found.push(match place {
            None => None,
            Some(at) => std::str::from_utf8(at)
                .ok()
                .and_then(|at| at.parse::<usize>().ok())
                .and_then(|at| at.checked_sub(1))
                .and_then(|at| labels.get(at).copied())
                .flatten(),
        });
    }
    Ok(placed_as(codec::build_array_dims(oid, if found.is_empty() { &[] } else { &dims }, found.iter().copied()), &a[1]))
}

fn array_positions(a: &[Value]) -> Result<Value, String> {
    if a[0].is_null() {
        return Ok(Value::Null);
    }
    let (oid, dims, elements) = array_of(&a[0])?;
    if dims.len() > 1 {
        return Err("searching for elements in multidimensional arrays is not supported".to_string());
    }
    let wanted = (!a[1].is_null()).then(|| element_text(&a[1]).into_bytes());
    let first = array_lower_of(&a[0]).first().map_or(1, |lo| i64::from(*lo));
    let found: Vec<String> = elements
        .iter()
        .enumerate()
        .filter(|(_, e)| match (e, &wanted) {
            (None, None) => true,
            (Some(e), Some(w)) => codec::array_elements_equal(oid, e, w),
            _ => false,
        })
        .map(|(i, _)| (first + i as i64).to_string())
        .collect();
    let dims = [found.len()];
    Ok(data(
        codec::build_array_dims(23, if found.is_empty() { &[] } else { &dims }, found.iter().map(|f| Some(f.as_bytes()))),
        DbType::ARRAY,
    ))
}

/// The array's elements in the slices its first dimension cuts it into.
fn slices<'a>(dims: &[usize], elements: &'a [Option<&'a [u8]>]) -> Vec<&'a [Option<&'a [u8]>]> {
    let each = dims.iter().skip(1).product::<usize>().max(1);
    elements.chunks(each).collect()
}

/// The most elements an assignment past an array's end may add before it:
/// one written `a[2000000000] = 1` asks for that many.
const MOST_ADDED: i64 = 1 << 22;

fn subscript(v: &Value) -> Result<i64, String> {
    if v.is_null() {
        return Err("array subscript in assignment must not be null".to_string());
    }
    crate::core::rql::expr::as_i64(v).ok_or_else(|| "array subscript must have type integer".to_string())
}

/// What an array of one dimension of `count` elements that starts at `first`
/// is once it also takes in the subscripts `lo` to `hi`: how many elements it
/// gains before its first, and how many it has then.
fn widened(first: i64, count: usize, lo: i64, hi: i64) -> Result<(usize, usize), String> {
    let end = first + count as i64;
    let (from, to) = (lo.min(first), hi.saturating_add(1).max(end));
    // A subscript is an integer, and so is one past the last.
    let kept = i64::from(i32::MIN)..=i64::from(i32::MAX);
    if !kept.contains(&from) || !kept.contains(&to) {
        return Err("array subscript out of range".to_string());
    }
    if to - from - count as i64 > MOST_ADDED {
        return Err(format!("array size exceeds the maximum allowed ({MOST_ADDED})"));
    }
    Ok(((first - from) as usize, (to - from) as usize))
}

/// `array[i][j] = value`: the array with the element, longer where `i` is
/// past either end of one with one dimension.
fn array_assign(a: &[Value]) -> Result<Value, String> {
    let at: Vec<i64> = a[2..].iter().map(subscript).collect::<Result<_, _>>()?;
    if at.len() > 6 {
        return Err(format!("number of array dimensions ({}) exceeds the maximum allowed (6)", at.len()));
    }
    let (oid, dims, elements) = if a[0].is_null() { (0, Vec::new(), Vec::new()) } else { array_of(&a[0])? };
    let mut lower = array_lower_of(&a[0]);
    // The value as an array of one has it: its text, and its type.
    let one = call(PgFunc::ArrayCtor, std::slice::from_ref(&a[1]))?;
    let Value::Data { bytes: mut one, .. } = one else { return Err("could not read the value assigned".to_string()) };
    if let Some(kind @ (DbType::TIMESTAMP | DbType::DATETIME)) = codec::element_type_of_oid(oid)
        && crate::core::session_zone::current().is_utc()
    {
        // Under UTC a value does not say which of the two it is.
        one = codec::hold_array_elements(&one, &kind)?.unwrap_or(one);
    }
    let (own, _, values) = codec::decode_array_dims(&one).ok_or("could not read the value assigned")?;
    let value = values.first().copied().flatten();
    if elements.is_empty() {
        // One element, at the place it is assigned to.
        for i in &at {
            widened(*i, 0, *i, *i)?;
        }
        let lower: Vec<i32> = at.iter().map(|i| *i as i32).collect();
        let built = codec::build_array_dims(own, &vec![1usize; at.len()], std::iter::once(value));
        return Ok(data(codec::with_array_lower(built, &lower), DbType::ARRAY));
    }
    if at.len() != dims.len() {
        return Err("wrong number of array subscripts".to_string());
    }
    let mut elements = elements;
    let mut dims = dims;
    if let [i] = at[..] {
        let first = i64::from(lower[0]);
        let (before, count) = widened(first, elements.len(), i, i)?;
        if before > 0 {
            drop(elements.splice(0..0, std::iter::repeat_n(None, before)));
        }
        elements.resize(count, None);
        dims[0] = count;
        lower[0] = i.min(first) as i32;
        elements[(i - i64::from(lower[0])) as usize] = value;
    } else {
        let mut flat = 0usize;
        for ((i, d), lo) in at.iter().zip(&dims).zip(&lower) {
            let i = i.saturating_sub(i64::from(*lo));
            if i < 0 || i as u64 >= *d as u64 {
                return Err("array subscript out of range".to_string());
            }
            flat = flat * d + i as usize;
        }
        elements[flat] = value;
    }
    Ok(data(codec::with_array_lower(codec::build_array_dims(oid, &dims, elements.into_iter()), &lower), DbType::ARRAY))
}

/// `array[lo:hi][lo:hi]… = value`, an array: for each dimension whether its
/// lower bound is written, that bound, and the same of its upper one.
fn array_assign_slice(a: &[Value]) -> Result<Value, String> {
    let mut bounds: Vec<(Option<i64>, Option<i64>)> = Vec::with_capacity(a.len() / 4);
    for given in a[2..].chunks_exact(4) {
        let bound = |written: &Value, at: &Value| -> Result<Option<i64>, String> {
            if bool_argument(written)? { subscript(at).map(Some) } else { Ok(None) }
        };
        bounds.push((bound(&given[0], &given[1])?, bound(&given[2], &given[3])?));
    }
    if bounds.len() > 6 {
        return Err(format!("number of array dimensions ({}) exceeds the maximum allowed (6)", bounds.len()));
    }
    // As PostgreSQL has it: no array is assigned nowhere.
    if a[1].is_null() {
        return Ok(a[0].clone());
    }
    let (oid, dims, mut elements) = if a[0].is_null() { (0, Vec::new(), Vec::new()) } else { array_of(&a[0])? };
    let mut lower = array_lower_of(&a[0]);
    let (own, _, values) = array_of(&a[1])?;
    let oid = if oid == 0 { own } else { oid };
    let crossed = || "upper bound cannot be less than lower bound".to_string();
    let short = || "source array too small".to_string();
    if elements.is_empty() {
        // An array of its own, which starts where the slice does.
        let mut dims = Vec::with_capacity(bounds.len());
        let mut lower = Vec::with_capacity(bounds.len());
        for bound in &bounds {
            let (Some(lo), Some(hi)) = *bound else {
                return Err("array slice subscript must provide both boundaries".to_string());
            };
            if lo > hi {
                return Err(crossed());
            }
            widened(lo, 0, lo, hi)?;
            dims.push((hi - lo + 1) as usize);
            lower.push(lo as i32);
        }
        let count = dims.iter().try_fold(1usize, |all, d| all.checked_mul(*d)).ok_or_else(short)?;
        if count > values.len() {
            return Err(short());
        }
        let built = codec::build_array_dims(oid, &dims, values[..count].iter().copied());
        return Ok(data(codec::with_array_lower(built, &lower), DbType::ARRAY));
    }
    if bounds.len() > dims.len() {
        return Err("wrong number of array subscripts".to_string());
    }
    if dims.len() == 1 {
        let first = i64::from(lower[0]);
        let last = first + elements.len() as i64 - 1;
        let (lo, hi) = (bounds[0].0.unwrap_or(first), bounds[0].1.unwrap_or(last));
        if lo > hi {
            return Err(crossed());
        }
        let (before, count) = widened(first, elements.len(), lo, hi)?;
        let wanted = (hi - lo + 1) as usize;
        if wanted > values.len() {
            return Err(short());
        }
        if before > 0 {
            drop(elements.splice(0..0, std::iter::repeat_n(None, before)));
        }
        elements.resize(count, None);
        lower[0] = lo.min(first) as i32;
        let at = (lo - i64::from(lower[0])) as usize;
        elements[at..at + wanted].copy_from_slice(&values[..wanted]);
        let built = codec::build_array_dims(oid, &[count], elements.into_iter());
        return Ok(data(codec::with_array_lower(built, &lower), DbType::ARRAY));
    }
    // One of several dimensions keeps its shape.
    let mut ranges = Vec::with_capacity(dims.len());
    for (n, (len, first)) in dims.iter().zip(&lower).enumerate() {
        let first = i64::from(*first);
        let last = first + *len as i64 - 1;
        let (lo, hi) = bounds.get(n).copied().unwrap_or((None, None));
        let (lo, hi) = (lo.unwrap_or(first), hi.unwrap_or(last));
        if lo > hi {
            return Err(crossed());
        }
        if lo < first || hi > last {
            return Err("array subscript out of range".to_string());
        }
        ranges.push((lo - first) as usize..(hi - first + 1) as usize);
    }
    let places = codec::slice_places(&dims, &ranges);
    if places.len() > values.len() {
        return Err(short());
    }
    for (at, value) in places.into_iter().zip(&values) {
        elements[at] = *value;
    }
    Ok(data(codec::with_array_lower(codec::build_array_dims(oid, &dims, elements.into_iter()), &lower), DbType::ARRAY))
}

fn array_reverse(a: &[Value]) -> Result<Value, String> {
    let (oid, dims, elements) = array_of(&a[0])?;
    let turned: Vec<Option<&[u8]>> = slices(&dims, &elements).into_iter().rev().flatten().copied().collect();
    Ok(placed_as(codec::build_array_dims(oid, &dims, turned.into_iter()), &a[0]))
}

fn array_sort(a: &[Value]) -> Result<Value, String> {
    let (oid, dims, elements) = array_of(&a[0])?;
    let descending = a.get(1).map(bool_argument).transpose()?.unwrap_or(false);
    let nulls_first = a.get(2).map(bool_argument).transpose()?.unwrap_or(descending);
    let mut parts = slices(&dims, &elements);
    parts.sort_by(|x, y| {
        for (p, q) in x.iter().zip(y.iter()) {
            let order = match (p, q) {
                (None, None) => std::cmp::Ordering::Equal,
                (None, _) => if nulls_first { std::cmp::Ordering::Less } else { std::cmp::Ordering::Greater },
                (_, None) => if nulls_first { std::cmp::Ordering::Greater } else { std::cmp::Ordering::Less },
                (Some(p), Some(q)) => {
                    let order = codec::compare_array_elements(oid, p, q);
                    if descending { order.reverse() } else { order }
                }
            };
            if order.is_ne() {
                return order;
            }
        }
        std::cmp::Ordering::Equal
    });
    let sorted: Vec<Option<&[u8]>> = parts.into_iter().flatten().copied().collect();
    Ok(placed_as(codec::build_array_dims(oid, &dims, sorted.into_iter()), &a[0]))
}

/// One element of an array of `oid`s as JSON.
fn element_json(oid: i32, e: &Option<&[u8]>) -> String {
    let Some(e) = e else { return "null".to_string() };
    let text = String::from_utf8_lossy(e);
    match oid {
        20 | 21 | 23 => text.into_owned(),
        700 | 701 | 1700 if text.parse::<f64>().is_ok_and(f64::is_finite) => text.into_owned(),
        16 => if matches!(&*text, "t" | "true") { "true" } else { "false" }.to_string(),
        114 | 3802 => text.into_owned(),
        2249 => crate::core::rql::records::read_held(&text)
            .and_then(|raw| crate::core::rql::records::json(&raw).ok())
            .unwrap_or_else(|| "null".to_string()),
        1184 if !crate::core::session_zone::current().is_utc() => {
            json_string(&crate::core::rql::aggregate::json_timestamptz(&codec::session_element(&text)))
        }
        // (`ARRAY[…]` of a `timestamp` is of this type too, and has no offset.)
        1184 => json_string(&crate::core::rql::aggregate::json_timestamptz(&text)),
        1114 => json_string(&text.replacen(' ', "T", 1)),
        _ => json_string(&text),
    }
}

/// An array as the JSON `array_to_json` writes.
pub(crate) fn array_json(v: &Value) -> Result<String, String> {
    let (oid, dims, elements) = array_of(v)?;
    fn level(dims: &[usize], items: &[String], out: &mut String) {
        crate::core::stack_limit::must();
        out.push('[');
        match dims {
            [] | [_] => out.push_str(&items.join(",")),
            [n, rest @ ..] => {
                let each = items.len() / n.max(&1);
                for (i, part) in items.chunks(each.max(1)).enumerate() {
                    if i > 0 {
                        out.push(',');
                    }
                    level(rest, part, out);
                }
            }
        }
        out.push(']');
    }
    let items: Vec<String> = elements.iter().map(|e| element_json(oid, e)).collect();
    let mut out = String::new();
    level(&dims, &items, &mut out);
    Ok(out)
}

/// The parts of an array over its last `n` dimensions, in storage order, each
/// as an array's text: a `text[]`, as no array holds arrays. Each keeps the
/// bounds of those dimensions.
fn array_slices(a: &[Value]) -> Result<Value, String> {
    if a[0].is_null() {
        return Err("FOREACH expression must not be null".to_string());
    }
    if !matches!(a[0], Value::Data { db_type: DbType::ARRAY, .. }) {
        return Err("FOREACH expression must yield an array".to_string());
    }
    let n = subscript(&a[1])?;
    let (oid, dims, elements) = array_of(&a[0])?;
    let Some(outer) = usize::try_from(n).ok().and_then(|n| dims.len().checked_sub(n)) else {
        return Err(format!("slice dimension ({n}) is out of the valid range 0..{}", dims.len()));
    };
    let (inner, lower) = (&dims[outer..], array_lower_of(&a[0]));
    let size = inner.iter().product::<usize>().max(1);
    let mut room = crate::core::large_memory::Growth::default();
    let (mut parts, mut made) = (Vec::with_capacity(elements.len() / size), 0u64);
    for part in elements.chunks(size) {
        let part = codec::with_array_lower(codec::build_array_dims(oid, inner, part.iter().copied()), &lower[outer..]);
        let text = codec::format_array(&part).ok_or("could not read the array")?;
        made += text.len() as u64;
        room.reach_value(made)?;
        parts.push(text);
    }
    Ok(text_array(&parts))
}

/// `ARRAY[ARRAY[…], ARRAY[…]]`: arrays of one shape as one array of a
/// dimension more.
fn array_nested(a: &[Value]) -> Result<Value, String> {
    let mismatch = || "multidimensional arrays must have array expressions with matching dimensions".to_string();
    let parts = a.iter().map(|v| if v.is_null() { Err(mismatch()) } else { array_of(v) }).collect::<Result<Vec<_>, _>>()?;
    let (oid, inner, _) = &parts[0];
    let mut lower = array_lower_of(&a[0]);
    if parts.iter().any(|(_, dims, _)| dims != inner) || a.iter().any(|v| array_lower_of(v) != lower) {
        return Err(mismatch());
    }
    if inner.len() >= 6 {
        return Err("number of array dimensions (7) exceeds the maximum allowed (6)".to_string());
    }
    if inner.is_empty() {
        return Ok(data(codec::build_array_dims(*oid, &[], std::iter::empty()), DbType::ARRAY));
    }
    let oid = if parts.iter().all(|(o, ..)| o == oid) { *oid } else { 25 };
    let mut dims = vec![parts.len()];
    dims.extend(inner);
    let elements: Vec<Option<&[u8]>> = parts.iter().flat_map(|(_, _, e)| e.iter().copied()).collect();
    lower.insert(0, 1);
    Ok(data(codec::with_array_lower(codec::build_array_dims(oid, &dims, elements.into_iter()), &lower), DbType::ARRAY))
}

// ---------------------------------------------------------------------------
// documents

/// `json_object('{k, v, …}')`, `json_object('{{k, v}, …}')` or
/// `json_object(keys, values)`, as JSON text.
fn object_of_texts(a: &[Value], between: &str) -> Result<String, String> {
    let read = |v: &Value| -> Result<(Vec<usize>, Vec<Option<String>>), String> {
        let raw = match v {
            Value::Data { bytes, db_type: DbType::ARRAY } => bytes.clone(),
            other => codec::parse_array_literal(&text_of(other)).ok_or_else(|| format!("malformed array literal: \"{}\"", text_of(other)))?,
        };
        let (_, dims, elements) = codec::decode_array_dims(&raw).ok_or("could not read the array")?;
        Ok((dims, elements.into_iter().map(|e| e.map(|e| String::from_utf8_lossy(e).into_owned())).collect()))
    };
    let pairs: Vec<(Option<String>, Option<String>)> = match a {
        [one] => {
            let (dims, items) = read(one)?;
            match dims.as_slice() {
                [] => {}
                [n] if n % 2 == 0 => {}
                [_] => return Err("array must have even number of elements".to_string()),
                [_, 2] => {}
                [_, _] => return Err("array must have two columns".to_string()),
                _ => return Err("wrong number of array subscripts".to_string()),
            }
            let mut items = items.into_iter();
            std::iter::from_fn(|| Some((items.next()?, items.next()?))).collect()
        }
        _ => {
            let ((d1, keys), (d2, values)) = (read(&a[0])?, read(&a[1])?);
            if d1.len() > 1 || d2.len() > 1 {
                return Err("wrong number of array subscripts".to_string());
            }
            if keys.len() != values.len() {
                return Err("mismatched array dimensions".to_string());
            }
            keys.into_iter().zip(values).collect()
        }
    };
    let mut out = Vec::with_capacity(pairs.len());
    for (k, v) in pairs {
        let k = k.ok_or("null value not allowed for object key")?;
        out.push(format!("{}{between}{}", json_string(&k), v.map_or("null".to_string(), |v| json_string(&v))));
    }
    Ok(format!("{{{}}}", out.join(", ")))
}

fn extract_path(a: &[Value], wants_text: bool, json: bool) -> Result<Value, String> {
    // `json_extract_path(doc, VARIADIC '{a,b}')` and the plain arguments.
    let steps: Vec<jsonb::Step> = match &a[1..] {
        [one @ Value::Data { db_type: DbType::ARRAY, .. }] => json_path_of(one)?,
        rest => rest.iter().map(text_of).collect(),
    }
    .into_iter()
    .map(jsonb::Step::Either)
    .collect();
    if json {
        // `json` keeps its spelling, which a document encoded does not.
        let text = text_of(&a[0]);
        return Ok(match json_text::get_path(&text, &steps)? {
            None => Value::Null,
            Some(span) if wants_text => json_text::as_text(&text, span)?.map_or(Value::Null, text_value),
            Some(span) => data(text[span].as_bytes().to_vec(), DbType::JSONTEXT),
        });
    }
    let doc = jsonb_of(&a[0])?;
    Ok(match jsonb::get_path(&doc, &steps) {
        None => Value::Null,
        Some(found) if wants_text => jsonb::as_text(found).map_or(Value::Null, text_value),
        Some(found) => data(found.to_vec(), DbType::JSONB),
    })
}

fn jsonb_set_lax(a: &[Value]) -> Result<Value, String> {
    if a[0].is_null() || a[1].is_null() || a.get(3).is_some_and(Value::is_null) {
        return Ok(Value::Null);
    }
    let create = a.get(3).map(bool_argument).transpose()?.unwrap_or(true);
    let (doc, path) = (jsonb_of(&a[0])?, json_path_of(&a[1])?);
    if !a[2].is_null() {
        return Ok(data(jsonb::set_path(&doc, &path, &jsonb_of(&a[2])?, create)?, DbType::JSONB));
    }
    let treatment = match a.get(4) {
        None => "use_json_null".to_string(),
        Some(v) if v.is_null() => return Err("null_value_treatment must be \"delete_key\", \"return_target\", \"use_json_null\", or \"raise_exception\"".to_string()),
        Some(v) => text_of(v),
    };
    Ok(data(
        match treatment.as_str() {
            "raise_exception" => return Err("JSON value must not be null".to_string()),
            "use_json_null" => jsonb::set_path(&doc, &path, &jsonb::encode_text("null")?, create)?,
            "delete_key" => jsonpath::without_path(&doc, &path)?,
            "return_target" => doc,
            _ => {
                return Err("null_value_treatment must be \"delete_key\", \"return_target\", \"use_json_null\", or \"raise_exception\"".to_string());
            }
        },
        DbType::JSONB,
    ))
}

/// `document[k1][k2] = value`.
fn jsonb_assign(a: &[Value]) -> Result<Value, String> {
    let value = match &a[2] {
        // A NULL is the document `null`.
        v if v.is_null() => jsonb::encode_text("null")?,
        v @ Value::Data { db_type: DbType::JSONB | DbType::JSONTEXT | DbType::JSON, .. } => jsonb_of(v)?,
        Value::Data { bytes, db_type } => {
            let of = match db_type {
                DbType::ARRAY => {
                    let element = codec::array_element_type(bytes);
                    format!("{}[]", element.as_ref().map_or("text", codec::pg_input_type_name))
                }
                t => codec::pg_input_type_name(t).to_string(),
            };
            return Err(format!(
                "subscripted assignment to \"{}\" requires type jsonb but expression is of type {of}",
                text_of(&a[1])
            ));
        }
        Value::Null => return Ok(Value::Null),
    };
    let mut steps = Vec::with_capacity(a.len() - 3);
    for step in &a[3..] {
        match step {
            v if v.is_null() => return Err("jsonb subscript in assignment must not be null".to_string()),
            Value::Data { db_type: t @ (DbType::DECIMAL | DbType::F32 | DbType::F64 | DbType::BOOL), .. } => {
                return Err(format!("subscript type {} is not supported", codec::pg_input_type_name(t)));
            }
            v => steps.push(text_of(v)),
        }
    }
    // A missing document is an array for a number, an object for a name.
    let number = crate::core::rql::expr::as_i64(&a[3]).is_some();
    let doc = if a[0].is_null() { jsonb::encode_text(if number { "[]" } else { "{}" })? } else { jsonb_of(&a[0])? };
    Ok(data(jsonb::assign_path(&doc, &steps, &value)?, DbType::JSONB))
}

fn path_of(v: &Value) -> Result<std::sync::Arc<jsonpath::JsonPath>, String> {
    jsonpath::cached(&text_of(v))
}

fn silenced<T: Default>(answer: Result<T, String>, silent: bool) -> Result<T, String> {
    if silent { Ok(answer.unwrap_or_default()) } else { answer }
}

/// A `jsonb_path_*(doc, path [, vars [, silent]])` call.
fn path_call(
    a: &[Value],
    answer: impl FnOnce(&jsonpath::JsonPath, &[u8], Option<&[u8]>, bool) -> Result<Value, String>,
) -> Result<Value, String> {
    let doc = jsonb_of(&a[0])?;
    let path = path_of(&a[1])?;
    let vars = a.get(2).map(jsonb_of).transpose()?;
    let silent = a.get(3).map(bool_argument).transpose()?.unwrap_or(false);
    answer(&path, &doc, vars.as_deref(), silent)
}

/// `jsonb_path_query(doc, path [, vars [, silent]])`, a row per item.
pub fn jsonb_path_query(a: &[Value]) -> Result<Vec<Vec<u8>>, String> {
    if a.iter().any(Value::is_null) {
        return Ok(Vec::new());
    }
    let silent = a.get(3).map(bool_argument).transpose()?.unwrap_or(false);
    let vars = a.get(2).map(jsonb_of).transpose()?;
    silenced(path_of(&a[1])?.query(&jsonb_of(&a[0])?, vars.as_deref()), silent)
}

/// `doc - key`, `doc - index`, `doc - keys`.
fn jsonb_delete(a: &[Value]) -> Result<Value, String> {
    let doc = jsonb_of(&a[0])?;
    let left = match &a[1] {
        Value::Data { db_type: DbType::ARRAY, .. } => {
            let keys: Vec<String> = array_elements(&text_of(&a[1]))?.into_iter().flatten().collect();
            jsonpath::without_keys(&doc, &keys)?
        }
        Value::Data { db_type: DbType::I8 | DbType::I16 | DbType::I32 | DbType::I64, .. } => {
            jsonpath::without_element(&doc, int_of(&a[1], "the index")?)?
        }
        // A whole decimal is an index too, as `j - 1` is: a client writes one
        // with its type (`1::numeric`), and as a key it removed nothing.
        Value::Data { db_type: DbType::DECIMAL, .. } if text_of(&a[1]).parse::<i64>().is_ok() => {
            jsonpath::without_element(&doc, int_of(&a[1], "the index")?)?
        }
        key => jsonpath::without_keys(&doc, &[text_of(key)])?,
    };
    Ok(data(left, DbType::JSONB))
}

/// `x IS JSON [VALUE | SCALAR | ARRAY | OBJECT] [WITH UNIQUE KEYS]`.
fn is_json(a: &[Value]) -> Result<Value, String> {
    if a[0].is_null() {
        return Ok(Value::Null);
    }
    let text = text_of(&a[0]);
    let (kind, unique) = (text_of(&a[1]), bool_argument(&a[2])?);
    let doc = match jsonb::encode_text(&text) {
        Ok(doc) => doc,
        // What `json` holds and `jsonb` cannot is JSON still.
        Err(_) => return Ok(bool_value(kind != "ARRAY" && kind != "OBJECT" && codec::check_json_text(&text).is_ok())),
    };
    let shape = match kind.as_str() {
        "SCALAR" => jsonpath::is_scalar(&doc),
        "ARRAY" => text.trim_start().starts_with('['),
        "OBJECT" => text.trim_start().starts_with('{'),
        _ => true,
    };
    Ok(bool_value(shape && (!unique || !repeats_a_key(&text))))
}

/// Whether an object anywhere in the document has one key twice.
fn repeats_a_key(text: &str) -> bool {
    crate::core::stack_limit::must();
    if let Ok(Ok(members)) = json_text::object_members(text) {
        let mut seen = std::collections::HashSet::new();
        return members.into_iter().any(|(k, span)| repeats_a_key(&text[span]) || !seen.insert(k));
    }
    if let Ok(Ok(items)) = json_text::array_elements(text) {
        return items.into_iter().any(|span| repeats_a_key(&text[span]));
    }
    false
}

fn is_there(count: &Value) -> bool {
    !count.is_null() && text_of(count) != "0"
}

/// The fields of a row value as one text, the same for two rows exactly when
/// each field of one equals the other's or both are NULL. A field's length
/// stands before it, so that no field's text reads as two.
fn row_key(a: &[Value]) -> Result<Value, String> {
    use std::fmt::Write;
    let mut out = String::new();
    for value in a {
        let Value::Data { bytes, db_type } = value else {
            out.push('n');
            continue;
        };
        if *db_type == DbType::DECIMAL {
            // 1.50 is 1.5, by its digits: a cell need not say its scale.
            let text = text_of(value);
            let text = if text.contains('.') { text.trim_end_matches('0').trim_end_matches('.') } else { text.as_str() };
            let text = if text == "-0" { "0" } else { text };
            let _ = write!(out, "t{}:{text}", text.len());
            continue;
        }
        let key = codec::computed_equality_key(db_type, bytes);
        match std::str::from_utf8(&key) {
            Ok(text) => {
                let _ = write!(out, "t{}:{text}", text.len());
            }
            Err(_) => {
                let _ = write!(out, "h{}:", key.len());
                for b in key.iter() {
                    let _ = write!(out, "{b:02x}");
                }
            }
        }
    }
    Ok(text_value(out))
}

/// `row_to_json(row(…))`: the names and values in turn, written tight.
fn record_json(a: &[Value], between: &str) -> Result<Value, String> {
    let fields =
        a.chunks(2).map(|p| Ok(format!("{}:{}", json_string(&text_of(&p[0])), json_of(&p[1])?))).collect::<Result<Vec<_>, String>>()?;
    Ok(data(format!("{{{}}}", fields.join(between)).into_bytes(), DbType::JSONTEXT))
}

/// `json_object_agg` and its like from the keys' array and the values':
/// `(null key's error, unique, keys, values)`.
fn object_agg(a: &[Value], binary: bool) -> Result<Value, String> {
    let unique = bool_argument(&a[1])?;
    // The values are JSON already (`array_agg(to_json(v))`): an array of
    // `json`, of arrays or of rows has no other way to say what it holds.
    // Or booleans, which `more_syntax::json_value` leaves as they are.
    let ((_, _, keys), (oid, _, values)) = (array_of(&a[2])?, array_of(&a[3])?);
    let mut seen = std::collections::HashSet::new();
    let mut out = String::from("{");
    for (i, (k, v)) in keys.iter().zip(&values).enumerate() {
        let k: &[u8] = k.ok_or_else(|| text_of(&a[0]))?;
        if unique && !seen.insert(k) {
            let key = json_string(&String::from_utf8_lossy(k));
            return Err(if binary { "duplicate JSON object key value".to_string() } else { format!("duplicate JSON object key value: {key}") });
        }
        out.push_str(if i > 0 { ", " } else { " " });
        out.push_str(&json_string(&String::from_utf8_lossy(k)));
        out.push_str(" : ");
        if oid == 16 {
            out.push_str(&element_json(oid, v));
        } else {
            out.push_str(&v.map_or(std::borrow::Cow::Borrowed("null"), String::from_utf8_lossy));
        }
    }
    out.push_str(" }");
    Ok(if binary { data(jsonb::encode_text(&out)?, DbType::JSONB) } else { data(out.into_bytes(), DbType::JSONTEXT) })
}

#[derive(Clone, Copy, PartialEq)]
pub enum Wanted {
    Value,
    Query,
    Exists,
}

/// `JSON_VALUE`, `JSON_QUERY` and `JSON_EXISTS`: `(doc, path, on empty, on
/// error, default on empty, default on error, wrapper, quotes)`, each
/// behaviour a word (`NULL`, `ERROR`, `DEFAULT`, `EMPTY ARRAY`, `EMPTY
/// OBJECT`, `TRUE`, `FALSE`, `UNKNOWN`).
fn sql_json(a: &[Value], wanted: Wanted) -> Result<Value, String> {
    if a[0].is_null() || a[1].is_null() {
        return Ok(Value::Null);
    }
    let (on_empty, on_error) = (text_of(&a[2]), text_of(&a[3]));
    let default = |i: usize| a.get(i).cloned().unwrap_or(Value::Null);
    let behave = |word: &str, default: Value, error: String| -> Result<Value, String> {
        Ok(match word {
            "ERROR" => return Err(error),
            "DEFAULT" => default,
            "EMPTY ARRAY" => data(jsonb::encode_text("[]")?, DbType::JSONB),
            "EMPTY OBJECT" => data(jsonb::encode_text("{}")?, DbType::JSONB),
            "TRUE" => bool_value(true),
            "FALSE" => bool_value(false),
            _ => Value::Null,
        })
    };
    let found = jsonb_of(&a[0]).and_then(|doc| path_of(&a[1])?.query(&doc, None));
    let items = match found {
        Ok(items) => items,
        Err(e) => return behave(&on_error, default(5), e),
    };
    if wanted == Wanted::Exists {
        return Ok(bool_value(!items.is_empty()));
    }
    if items.is_empty() {
        return behave(&on_empty, default(4), "no SQL/JSON item found for specified path".to_string());
    }
    if wanted == Wanted::Value {
        return match items.as_slice() {
            [one] if jsonpath::is_scalar(one) => Ok(jsonb::as_text(one).map_or(Value::Null, text_value)),
            [_] => behave(&on_error, default(5), "JSON path expression in JSON_VALUE must return single scalar item".to_string()),
            _ => behave(&on_error, default(5), "JSON path expression in JSON_VALUE must return single scalar item".to_string()),
        };
    }
    let wrapper = a.get(6).map_or("WITHOUT".to_string(), text_of);
    let keeps_quotes = a.get(7).is_none_or(|q| text_of(q) != "OMIT");
    let wrapped = match (wrapper.as_str(), items.as_slice()) {
        ("UNCONDITIONAL", _) => jsonpath::array_of(&items),
        ("CONDITIONAL", [one]) => one.clone(),
        ("CONDITIONAL", _) => jsonpath::array_of(&items),
        (_, [one]) => one.clone(),
        _ => {
            return behave(
                &on_error,
                default(5),
                "JSON path expression in JSON_QUERY must return single item when no wrapper is requested".to_string(),
            );
        }
    };
    if !keeps_quotes {
        if let Some(text) = jsonb::as_text(&wrapped) {
            return match jsonb::encode_text(&text) {
                Ok(doc) => Ok(data(doc, DbType::JSONB)),
                Err(e) => behave(&on_error, default(5), e),
            };
        }
    }
    Ok(data(wrapped, DbType::JSONB))
}

/// One cell of a `JSON_TABLE` row: what `path` finds in `item` read as `ty`,
/// with what stands for nothing found and for an error.
#[allow(clippy::too_many_arguments)]
pub fn json_table_cell(
    item: &Value,
    path: &str,
    wanted: Wanted,
    ty: &str,
    (on_empty, empty): (&str, Value),
    (on_error, error): (&str, Value),
    wrapper: &str,
    quotes: &str,
) -> Result<Value, String> {
    let word = |w: &str| text_value(w.to_string());
    let args =
        [item.clone(), word(path), word(on_empty), word(on_error), empty, error.clone(), word(wrapper), word(quotes)];
    let found = sql_json(&args, wanted)?;
    if wanted == Wanted::Exists {
        // Shown as the column's type reads it: `1` for an integer column.
        let is_bool = ty.to_ascii_lowercase().starts_with("bool");
        return Ok(match found {
            Value::Data { bytes, .. } if !is_bool => word(if bytes == [1] { "1" } else { "0" }),
            other => other,
        });
    }
    if found.is_null() || on_error == "ERROR" {
        return Ok(found);
    }
    let valid = call(PgFunc::PgInputIsValid, &[word(&text_of(&found)), word(ty)])?;
    Ok(match valid {
        Value::Data { bytes, .. } if bytes == [0] => error,
        _ => found,
    })
}

// ---------------------------------------------------------------------------
// networks

fn inet_of(v: &Value) -> Result<[u8; 18], String> {
    match v {
        Value::Data { bytes, db_type: DbType::INET | DbType::CIDR } => bytes.as_slice().try_into().map_err(|_| "invalid inet value".to_string()),
        other => {
            let text = text_of(other);
            codec::parse_inet(text.trim()).ok_or_else(|| format!("invalid input syntax for type inet: \"{text}\""))
        }
    }
}

fn address_bytes(net: &[u8; 18]) -> usize {
    if net[0] == 4 { 4 } else { 16 }
}

/// The address with every bit past `bits` cleared, or set.
fn masked(mut net: [u8; 18], bits: u8, set: bool) -> [u8; 18] {
    for i in 0..address_bytes(&net) {
        let kept = (bits as usize).saturating_sub(i * 8).min(8) as u32;
        let host = 0xFFu8.checked_shr(kept).unwrap_or(0);
        net[1 + i] = if set { net[1 + i] | host } else { net[1 + i] & !host };
    }
    net
}

fn mask_of(net: [u8; 18], network: bool) -> [u8; 18] {
    let full = address_bytes(&net) as u8 * 8;
    let mut out = [0u8; 18];
    out[0] = net[0];
    for i in 0..address_bytes(&net) {
        out[1 + i] = 0xFF;
    }
    let mut out = masked(out, net[17], false);
    if !network {
        for i in 0..address_bytes(&net) {
            out[1 + i] = !out[1 + i];
        }
    }
    out[17] = full;
    out
}

fn set_masklen(a: &[Value]) -> Result<Value, String> {
    let mut net = inet_of(&a[0])?;
    let full = address_bytes(&net) as i64 * 8;
    let bits = match int_of(&a[1], "the mask length")? {
        -1 => full,
        n if (0..=full).contains(&n) => n,
        n => return Err(format!("invalid mask length: {n}")),
    };
    net[17] = bits as u8;
    let is_cidr = matches!(&a[0], Value::Data { db_type: DbType::CIDR, .. });
    if is_cidr {
        net = masked(net, bits as u8, false);
    }
    Ok(data(net.to_vec(), if is_cidr { DbType::CIDR } else { DbType::INET }))
}

fn inet_merge(a: &[Value]) -> Result<Value, String> {
    let (x, y) = (inet_of(&a[0])?, inet_of(&a[1])?);
    if x[0] != y[0] {
        return Err("cannot merge addresses from different families".to_string());
    }
    let mut shared = 0u8;
    for i in 0..address_bytes(&x) {
        let differs = (x[1 + i] ^ y[1 + i]).leading_zeros() as u8;
        shared += differs;
        if differs < 8 {
            break;
        }
    }
    let bits = shared.min(x[17]).min(y[17]);
    let mut out = masked(x, bits, false);
    out[17] = bits;
    Ok(data(out.to_vec(), DbType::CIDR))
}

// ---------------------------------------------------------------------------
// full text

fn vector_value(entries: &[ts::VectorEntry]) -> Value {
    data(ts::format_tsvector(entries).into_bytes(), DbType::TSVECTOR)
}

fn ts_delete(a: &[Value]) -> Result<Value, String> {
    let gone: Vec<String> = match &a[1] {
        v @ Value::Data { db_type: DbType::ARRAY, .. } => array_elements(&text_of(v))?.into_iter().flatten().collect(),
        v => vec![text_of(v)],
    };
    let mut entries = ts::parse_tsvector(&text_of(&a[0]))?;
    entries.retain(|e| !gone.contains(&e.lexeme));
    Ok(vector_value(&entries))
}

fn ts_filter(a: &[Value]) -> Result<Value, String> {
    let mut classes = Vec::new();
    for w in array_elements(&text_of(&a[1]))? {
        let w = w.ok_or("weight array may not contain nulls")?;
        classes.push(match w.to_ascii_uppercase().as_str() {
            "A" => 3,
            "B" => 2,
            "C" => 1,
            "D" => 0,
            _ => return Err(format!("unrecognized weight: \"{w}\"")),
        });
    }
    let mut entries = ts::parse_tsvector(&text_of(&a[0]))?;
    entries.iter_mut().for_each(|e| e.positions.retain(|(_, w)| classes.contains(w)));
    entries.retain(|e| !e.positions.is_empty());
    Ok(vector_value(&entries))
}

fn array_to_tsvector(a: &[Value]) -> Result<Value, String> {
    let mut lexemes = Vec::new();
    for e in array_elements(&text_of(&a[0]))? {
        let e = e.ok_or("lexeme array may not contain nulls")?;
        if e.is_empty() {
            return Err("lexeme array may not contain empty strings".to_string());
        }
        lexemes.push(e);
    }
    lexemes.sort_by(|x, y| x.len().cmp(&y.len()).then_with(|| x.cmp(y)));
    lexemes.sort();
    lexemes.dedup();
    Ok(vector_value(&lexemes.into_iter().map(|lexeme| ts::VectorEntry { lexeme, positions: Vec::new() }).collect::<Vec<_>>()))
}

fn ts_headline(a: &[Value]) -> Result<Value, String> {
    // `([config,] document, query [, options])`: a query is text here, so
    // of three arguments the first is the configuration when it names one.
    let names_one = |v: &Value| ts::Config::named(&text_of(v)).is_some();
    let (config, document, query, options) = match a {
        [d, q] => (None, d, q, None),
        [d, q, o] if !names_one(d) => (None, d, q, Some(o)),
        [c, d, q] => (Some(c), d, q, None),
        [c, d, q, o] => (Some(c), d, q, Some(o)),
        _ => return Err("function ts_headline does not exist".to_string()),
    };
    let config = config.map_or("english".to_string(), text_of);
    ts::Config::read(&config)?;
    ts::headline(&config, &text_of(document), &text_of(query), &options.map(text_of).unwrap_or_default()).map(text_value)
}

fn ts_rank_cd(a: &[Value]) -> Result<Value, String> {
    let (weights, rest) = match &a[0] {
        v @ Value::Data { db_type: DbType::ARRAY, .. } => (Some(v), &a[1..]),
        _ => (None, a),
    };
    let mut w = [0.1f32, 0.2, 0.4, 1.0];
    if let Some(given) = weights {
        let given = array_elements(&text_of(given))?;
        if given.len() < 4 {
            return Err("array of weight is too short".to_string());
        }
        for (slot, v) in w.iter_mut().zip(given) {
            let v: f32 = v.ok_or("array of weight must not contain nulls")?.parse().map_err(|_| "invalid weight")?;
            if v > 1.0 {
                return Err("weight out of range".to_string());
            }
            if v >= 0.0 {
                *slot = v;
            }
        }
    }
    let [vector, query, more @ ..] = rest else { return Err("function ts_rank_cd does not exist".to_string()) };
    let method = more.first().map(|m| int_of(m, "the normalization")).transpose()?.unwrap_or(0);
    let rank = ts::ts_rank_cd(w, &text_of(vector), &text_of(query), method as i32);
    Ok(data(rank.to_le_bytes().to_vec(), DbType::F32))
}

// ---------------------------------------------------------------------------
// aggregates over arrays

/// `corr`, `covar_*` and `regr_*` over the two arrays of their arguments, a
/// pair with a NULL left out; by Youngs and Cramer's updates, as PostgreSQL
/// adds them up.
fn regression(a: &[Value]) -> Result<Value, String> {
    let ((_, _, ys), (_, _, xs)) = (array_of(&a[1])?, array_of(&a[2])?);
    let number = |e: &[u8]| std::str::from_utf8(e).ok().and_then(|t| t.parse::<f64>().ok()).ok_or("could not read a number");
    let (mut n, mut sx, mut sxx, mut sy, mut syy, mut sxy) = (0f64, 0f64, 0f64, 0f64, 0f64, 0f64);
    for (y, x) in ys.iter().zip(&xs) {
        let (Some(y), Some(x)) = (y, x) else { continue };
        let (y, x) = (number(y)?, number(x)?);
        n += 1.0;
        sx += x;
        sy += y;
        if n > 1.0 {
            let (tx, ty, scale) = (x * n - sx, y * n - sy, 1.0 / (n * (n - 1.0)));
            sxx += tx * tx * scale;
            syy += ty * ty * scale;
            sxy += tx * ty * scale;
        } else if !x.is_finite() || !y.is_finite() {
            (sxx, syy, sxy) = (if x.is_finite() { 0.0 } else { f64::NAN }, if y.is_finite() { 0.0 } else { f64::NAN }, f64::NAN);
        }
    }
    if n < 1.0 {
        return Ok(Value::Null);
    }
    let answer = match text_of(&a[0]).as_str() {
        "corr" => (sxx != 0.0 && syy != 0.0).then(|| {
            // The product's root, as PostgreSQL takes it; the roots' product
            // where that one leaves the type.
            let both = sxx * syy;
            let root = if both.is_normal() { both.sqrt() } else { sxx.sqrt() * syy.sqrt() };
            (sxy / root).clamp(-1.0, 1.0)
        }),
        "covar_pop" => Some(sxy / n),
        "covar_samp" => (n >= 2.0).then(|| sxy / (n - 1.0)),
        "regr_avgx" => Some(sx / n),
        "regr_avgy" => Some(sy / n),
        "regr_sxx" => Some(sxx),
        "regr_syy" => Some(syy),
        "regr_sxy" => Some(sxy),
        "regr_slope" => (sxx != 0.0).then(|| sxy / sxx),
        "regr_intercept" => (sxx != 0.0).then(|| (sy - sx * sxy / sxx) / n),
        "regr_r2" => (sxx != 0.0).then(|| if syy == 0.0 { 1.0 } else { (sxy * sxy) / (sxx * syy) }),
        other => return Err(format!("function {other} does not exist")),
    };
    Ok(answer.map_or(Value::Null, float_value))
}

/// `range_intersect_agg`: one of the ranges, for its type, and all of them.
fn range_intersect(a: &[Value]) -> Result<Value, String> {
    let Value::Data { db_type, .. } = &a[0] else { return Ok(Value::Null) };
    let (_, _, ranges) = array_of(&a[1])?;
    let mut shared: Option<Vec<u8>> = None;
    for r in ranges.into_iter().flatten() {
        let text = String::from_utf8_lossy(r);
        let r = pg_types::parse_range(db_type, &text).ok_or_else(|| format!("malformed range literal: \"{text}\""))?;
        shared = Some(match shared {
            None => r,
            Some(s) => crate::core::range_ops::set_operation("*", db_type, &s, &r)?,
        });
    }
    Ok(shared.map_or(Value::Null, |s| data(s, db_type.clone())))
}

// ---------------------------------------------------------------------------
// sizes and shapes

const UNITS: [(&str, u32); 6] = [("bytes", 0), ("kB", 10), ("MB", 20), ("GB", 30), ("TB", 40), ("PB", 50)];

fn size_pretty(v: &Value) -> Result<String, String> {
    // Halved by rounding away from zero, unit by unit, as `numeric` and
    // `bigint` both are.
    let mut size = numeric_of(v)?;
    let limit = |n: i128| PgNum::int(n);
    let is_numeric = is_numeric(v);
    if is_numeric && size.abs().is_some_and(|s| s.cmp_value(limit(10 * 1024)).is_lt()) {
        return Ok(format!("{} bytes", size.to_text()));
    }
    size = size.trunc_places(0).ok_or("numeric field overflow")?;
    let mut n = size.units_at(0).ok_or("numeric field overflow")?;
    if n.unsigned_abs() < 10 * 1024 {
        return Ok(format!("{n} bytes"));
    }
    n >>= 9;
    for (i, (unit, _)) in UNITS.iter().enumerate().skip(1) {
        let half = |n: i128| if n >= 0 { (n + 1) / 2 } else { (n - 1) / 2 };
        if i + 1 == UNITS.len() || n.unsigned_abs() < 20 * 1024 - 1 {
            return Ok(format!("{} {unit}", half(n)));
        }
        n >>= 10;
    }
    unreachable!("the last unit takes any size")
}

fn size_bytes(text: &str) -> Result<i64, String> {
    let t = text.trim();
    let invalid = || format!("invalid size: \"{text}\"");
    let end = t.find(|c: char| !(c.is_ascii_digit() || matches!(c, '.' | '-' | '+'))).unwrap_or(t.len());
    // `1e3 kB`: an exponent is part of the number.
    let end = match t[end..].strip_prefix(['e', 'E']) {
        Some(rest) => {
            let digits = rest.trim_start_matches(['+', '-']);
            let n = digits.find(|c: char| !c.is_ascii_digit()).unwrap_or(digits.len());
            if n > 0 { end + 1 + (rest.len() - digits.len()) + n } else { end }
        }
        None => end,
    };
    let size = pgn::parse_text(&t[..end]).ok_or_else(invalid)?;
    let unit = t[end..].trim();
    let shift = if unit.is_empty() || unit.eq_ignore_ascii_case("b") {
        0
    } else {
        UNITS
            .iter()
            .find(|(u, _)| u.eq_ignore_ascii_case(unit))
            .map(|(_, s)| *s)
            .ok_or_else(|| format!("invalid size: \"{text}\": Invalid size unit: \"{unit}\"."))?
    };
    let total = size.mul(PgNum::int(1i128 << shift)).and_then(|n| n.round_to(0)).ok_or("bigint out of range")?;
    i64::try_from(total.m).map_err(|_| "bigint out of range".to_string())
}

fn point_of(v: &Value) -> Result<(f64, f64), String> {
    let raw = match v {
        Value::Data { bytes, db_type: DbType::POINT } => bytes.clone(),
        other => pg_types::parse_point(&text_of(other)).ok_or_else(|| format!("invalid input syntax for type point: \"{}\"", text_of(other)))?,
    };
    pg_types::geometry_points(&DbType::POINT, &raw).and_then(|p| p.first().copied()).ok_or("could not read the point".to_string())
}

/// `__rdb_ci_spell(text, part, accents)`: `text` with each place that is
/// `part` under a case-insensitive collation written as `part` is, so that a
/// search by the bytes finds it (`collated::searched`).
fn spelled_as(a: &[Value]) -> Result<Value, String> {
    if a[0].is_null() || a[1].is_null() {
        return Ok(a[0].clone());
    }
    Ok(text_value(crate::core::rql::collation::spelled(&text_of(&a[0]), &text_of(&a[1]), strength_said(&a[2]))))
}

/// `__rdb_ci_spell_array(array, value, accents)`: `array` with each element
/// that is `value` under a case-insensitive collation written as `value` is
/// (`collated::searched_array`).
fn spelled_elements(a: &[Value]) -> Result<Value, String> {
    let (false, false, Ok((oid, dims, elements))) = (a[0].is_null(), a[1].is_null(), array_of(&a[0])) else {
        return Ok(a[0].clone());
    };
    let strength = strength_said(&a[2]);
    let value = element_text(&a[1]).into_bytes();
    let key = crate::core::rql::collation::key_bytes(&value, strength);
    let is_it = |e: &[u8]| e != value.as_slice() && crate::core::rql::collation::key_bytes(e, strength) == key;
    if !elements.iter().flatten().any(|e| is_it(*e)) {
        return Ok(a[0].clone());
    }
    let spelled = elements.iter().map(|e| e.map(|e| if is_it(e) { value.as_slice() } else { e }));
    Ok(placed_as(codec::build_array_dims(oid, &dims, spelled), &a[0]))
}

fn strength_said(tag: &Value) -> crate::core::rql::collation::Strength {
    match text_of(tag).as_str() {
        "accents" => crate::core::rql::collation::Strength::CaseAccentInsensitive,
        _ => crate::core::rql::collation::Strength::CaseInsensitive,
    }
}

/// The array `a[0]` with each element's text as the key it compares by under
/// the collation `a[1]` says.
fn keys_of(a: &[Value]) -> Result<Value, String> {
    let (oid, dims, elements) = array_of(&a[0])?;
    let strength = strength_said(&a[1]);
    let keys: Vec<Option<Vec<u8>>> =
        elements.iter().map(|e| e.map(|e| crate::core::rql::collation::key_bytes(e, strength))).collect();
    Ok(data(
        codec::build_array_dims(oid, if keys.is_empty() { &[] } else { &dims }, keys.iter().map(|k| k.as_deref())),
        DbType::ARRAY,
    ))
}

/// `value op ANY (array)`, or `ALL`, for the operators that match a pattern.
/// No element decides it for a value that is NULL too, as in PostgreSQL.
fn matches_of(a: &[Value]) -> Result<Value, String> {
    if a[1].is_null() {
        return Ok(Value::Null);
    }
    let tag = text_of(&a[2]);
    let Some((operator, quantifier)) = tag.rsplit_once(' ') else {
        return Err("__rdb_matches takes an operator and ANY or ALL".to_string());
    };
    let all = quantifier == "ALL";
    let Ok((oid, _, elements)) = array_of(&a[1]) else {
        return Err("op ANY/ALL (array) requires array on right side".to_string());
    };
    if elements.is_empty() {
        return Ok(bool_value(all));
    }
    let (negated, like, fold) = match operator {
        "LIKE" => (false, true, false),
        "NOT LIKE" => (true, true, false),
        "ILIKE" => (false, true, true),
        "NOT ILIKE" => (true, true, true),
        "~" => (false, false, false),
        "!~" => (true, false, false),
        "~*" => (false, false, true),
        "!~*" => (true, false, true),
        other => return Err(format!("operator {other} is not supported with ANY/ALL")),
    };
    if let Some(element) = codec::element_type_of_oid(oid).filter(|t| !matches!(t, DbType::STRING | DbType::CHAR | DbType::BPCHAR(_))) {
        let sign = match operator {
            "LIKE" => "~~",
            "NOT LIKE" => "!~~",
            "ILIKE" => "~~*",
            "NOT ILIKE" => "!~~*",
            other => other,
        };
        return Err(format!("operator does not exist: text {sign} {}", codec::pg_input_type_name(&element)));
    }
    if a[0].is_null() {
        return Ok(Value::Null);
    }
    let value = if like && fold { pg_lower(&text_of(&a[0])) } else { text_of(&a[0]) };
    let mut unknown = false;
    for element in elements {
        let Some(element) = element else {
            unknown = true;
            continue;
        };
        let pattern = String::from_utf8_lossy(element);
        let found = if like {
            if pattern.bytes().rev().take_while(|b| *b == b'\\').count() % 2 == 1 {
                return Err("LIKE pattern must not end with escape character".to_string());
            }
            let folded = if fold { std::borrow::Cow::Owned(pg_lower(&pattern)) } else { pattern };
            crate::core::row::common::like_match(value.as_bytes(), folded.as_bytes(), false)
        } else {
            let re = crate::core::rql::pg_regex::compile_cached(&pattern, if fold { "i" } else { "" }).map_err(|e| e.message())?;
            match re.matches(&value) {
                Some(found) => found,
                None => {
                    let what = "a locale-dependent class or case-insensitivity over a non-ASCII value".to_string();
                    return Err(crate::core::rql::pg_regex::PgRegexError::Unsupported(what).message());
                }
            }
        };
        if (found != negated) != all {
            return Ok(bool_value(!all));
        }
    }
    Ok(if unknown { Value::Null } else { bool_value(all) })
}

/// The value that goes furthest `towards` one end under the collation the
/// last argument says: the first of equal ones, a NULL left out.
fn furthest(a: &[Value], towards: std::cmp::Ordering) -> Value {
    let Some((tag, values)) = a.split_last() else { return Value::Null };
    let strength = strength_said(tag);
    let mut best: Option<(Vec<u8>, &Value)> = None;
    for value in values.iter().filter(|v| !v.is_null()) {
        let key = crate::core::rql::collation::key_bytes(text_of(value).as_bytes(), strength);
        if best.as_ref().is_none_or(|(held, _)| key.cmp(held) == towards) {
            best = Some((key, value));
        }
    }
    best.map_or(Value::Null, |(_, value)| value.clone())
}

pub(super) fn point_distance(a: &[Value]) -> Result<Value, String> {
    let ((x1, y1), (x2, y2)) = (point_of(&a[0])?, point_of(&a[1])?);
    Ok(float_value((x1 - x2).hypot(y1 - y2)))
}

fn circle_of(v: &Value) -> Option<(f64, f64, f64)> {
    match v {
        Value::Data { bytes, db_type: DbType::CIRCLE } => pg_types::circle_parts(bytes),
        Value::Data { db_type: DbType::STRING, .. } => pg_types::circle_parts(&pg_types::parse_circle(&text_of(v))?),
        _ => None,
    }
}

fn radius_of(v: &Value) -> Result<f64, String> {
    circle_of(v).map(|(_, _, r)| r).ok_or_else(|| "the argument must be a circle".to_string())
}

fn box_corners(v: &Value) -> Option<[(f64, f64); 2]> {
    match v {
        Value::Data { bytes, db_type: DbType::BOX } => pg_types::geometry_points(&DbType::BOX, bytes)?.try_into().ok(),
        _ => None,
    }
}

fn area(a: &[Value]) -> Result<Value, String> {
    if let Some([(x1, y1), (x2, y2)]) = box_corners(&a[0]) {
        return Ok(float_value((x1 - x2) * (y1 - y2)));
    }
    if let Some((_, _, r)) = circle_of(&a[0]) {
        return Ok(float_value(r * r * std::f64::consts::PI));
    }
    if let Value::Data { bytes, db_type: DbType::PATH } = &a[0] {
        let points = pg_types::geometry_points(&DbType::PATH, bytes).ok_or("could not read the path")?;
        // An open path has none.
        if pg_types::format_path(bytes).is_some_and(|t| t.starts_with('[')) {
            return Ok(Value::Null);
        }
        let twice: f64 = (0..points.len())
            .map(|i| {
                let (p, q) = (points[i], points[(i + 1) % points.len()]);
                p.0 * q.1 - p.1 * q.0
            })
            .sum();
        return Ok(float_value((twice / 2.0).abs()));
    }
    Err("function area does not exist for this type".to_string())
}

fn center(a: &[Value]) -> Result<Value, String> {
    let (x, y) = if let Some([(x1, y1), (x2, y2)]) = box_corners(&a[0]) {
        ((x1 + x2) / 2.0, (y1 + y2) / 2.0)
    } else if let Some((x, y, _)) = circle_of(&a[0]) {
        (x, y)
    } else {
        return Err("function center does not exist for this type".to_string());
    };
    Ok(data(pg_types::encode_point(x, y), DbType::POINT))
}
