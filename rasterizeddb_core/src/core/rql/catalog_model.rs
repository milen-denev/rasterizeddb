//! The PostgreSQL catalogue a driver or `psql` reads, as one model per
//! statement.
//!
//! A driver learns the server's types from `pg_type` when it connects
//! (Npgsql refused to connect: "relation pg_type does not exist"), and a
//! tool describes a table from `pg_attribute`, `pg_attrdef`, `pg_constraint`
//! and `pg_index` joined to `pg_class` (`psql`'s `\d` failed on each). The
//! relations here are built from one [`Model`] of the database, so a
//! column's `attnum` in `pg_attribute` is the one `pg_index.indkey` and
//! `pg_constraint.conkey` name, and a relation's oid is the one every view
//! gives it.
//!
//! The functions that read the catalogue by oid (`pg_get_indexdef`,
//! `pg_get_constraintdef`, `pg_get_userbyid`, `pg_get_function_result`, …)
//! read the model the statement built ([`lookup`]); `format_type` needs none.
//!
//! Built-in types carry PostgreSQL 17's oids, so a type a `RowDescription`
//! advertises (`DbType::pg_oid`) is found by the oid the driver was given.

use std::collections::HashMap;
use std::sync::{Arc as StdArc, Mutex};

use rclite::Arc;

use crate::core::database::Database;
use crate::core::database::relation::Relation;
use crate::core::db_type::DbType;
use crate::core::row::schema::{SchemaField, TableSchema};
use crate::core::sql_scan::{in_own_parentheses, same_stored_name};

mod built_in;
mod objects;
mod relations;

pub(crate) use built_in::{Needed, OID_BESIDE, function_named, function_oid_of, needed, operator_name, operator_oid, takes_an_oid, with_oids};
pub(crate) use objects::{Described, ProcRow, UserTypes, mode_word, trigger_definition, typed_columns, view_columns_in};
pub(crate) use relations::{information_schema_names, names as tool_relations};

/// [`objects::view_columns`] by each view's text alone: no subquery of one is
/// run, so the answer is the same whatever the rows and whoever asks. A second
/// time with constants of their types in the subqueries' places, for a view
/// that NULLs there left without columns (as `pgwire::describe_by_text`).
pub(crate) async fn view_columns(
    database: &Arc<Database>,
    views: &[crate::core::rql::views::ViewDef],
    types: &UserTypes,
) -> Vec<(String, Vec<Column>)> {
    use std::sync::atomic::{AtomicBool, Ordering};
    let left = StdArc::new(AtomicBool::new(false));
    let by_text = |constants: bool| {
        crate::core::rights::by_text(constants, left.clone(), Box::pin(objects::view_columns(database, views, types)))
    };
    let mut columns = by_text(false).await;
    if left.load(Ordering::Relaxed) && columns.iter().any(|(_, c)| c.is_empty()) {
        for (view, again) in by_text(true).await {
            if let Some((_, c)) = columns.iter_mut().find(|(name, c)| *name == view && c.is_empty()) {
                *c = again;
            }
        }
    }
    columns
}

/// `pg_catalog`'s oid.
pub const NS_CATALOG: i64 = 11;
/// `public`'s oid.
pub const NS_PUBLIC: i64 = 2200;
/// `information_schema`'s oid (PostgreSQL 17's initdb gives it one past
/// 13000; nothing reads it but a join to `pg_namespace`).
pub const NS_INFORMATION_SCHEMA: i64 = 13178;
/// The bootstrap superuser's oid, which owns what no role was recorded as
/// owning.
pub const BOOTSTRAP_ROLE: i64 = 10;
/// `pg_database_owner`, the role standing for whoever owns the database.
pub const DATABASE_OWNER_ROLE: i64 = 6171;
/// `pg_class`'s own oid, the `classid` of a relation in `pg_depend`.
const PG_CLASS_OID: i64 = 1259;

/// A value of a catalogue row.
#[derive(Debug, Clone)]
pub(crate) enum V {
    I(i64),
    T(String),
    B(bool),
    /// An array of integers (`int2vector`, `int2[]`).
    A(Vec<i64>),
    /// An array of text (`text[]`): `pg_class.reloptions`.
    TA(Vec<String>),
    /// A user's own text (a comment, an enum's label), listed as it is: in
    /// a [`V::T`] what looks like a stand-in is read as one.
    W(String),
    N,
}

/// `values` as an array, NULL for none of them, as PostgreSQL lists an ACL
/// or an option list that was never set.
fn array_or_null(values: Vec<String>) -> V {
    if values.is_empty() { V::N } else { V::TA(values) }
}

fn t(s: impl Into<String>) -> V {
    V::T(s.into())
}

impl V {
    fn literal(&self) -> String {
        match self {
            V::I(n) => n.to_string(),
            // A name stored with its spaces and punctuation stood in for, as
            // it was written: alone, or in a definition's text.
            V::T(s) => crate::auth::quote(&crate::core::sql_scan::shown_sql(s)),
            V::W(s) => crate::auth::quote(s),
            V::B(b) => if *b { "TRUE" } else { "FALSE" }.to_string(),
            V::A(items) => format!(
                "'{{{}}}'",
                items
                    .iter()
                    .map(i64::to_string)
                    .collect::<Vec<_>>()
                    .join(",")
            ),
            V::TA(items) => crate::auth::quote(&format!(
                "{{{}}}",
                items
                    .iter()
                    .map(|i| format!("\"{}\"", crate::core::sql_scan::shown_sql(i).replace('\\', "\\\\").replace('"', "\\\"")))
                    .collect::<Vec<_>>()
                    .join(",")
            )),
            V::N => "NULL".to_string(),
        }
    }
}

/// The SQL type a catalogue column is created with.
fn sql_type(ty: &DbType) -> &'static str {
    match ty {
        DbType::I64 => "BIGINT",
        DbType::I32 => "INTEGER",
        DbType::I16 => "SMALLINT",
        DbType::BOOL => "BOOLEAN",
        DbType::F64 => "DOUBLE PRECISION",
        // An `oid[]`: an oid is a BIGINT here (`DbType::I64`'s code).
        DbType::ARRAYOF(4) => "BIGINT[]",
        DbType::ARRAYOF(_) => "SMALLINT[]",
        DbType::ARRAY => "TEXT[]",
        DbType::DATETIME => "TIMESTAMPTZ",
        _ => "TEXT",
    }
}

/// `CREATE TABLE` and the rows' `INSERT`s for one catalogue relation.
pub(crate) fn table_sql(
    temp: &str,
    columns: &[(&str, DbType)],
    rows: &[Vec<V>],
) -> (String, Vec<String>) {
    let create = format!(
        "CREATE TABLE {} ({})",
        temp,
        columns
            .iter()
            .map(|(n, ty)| format!("{} {}", n, sql_type(ty)))
            .collect::<Vec<_>>()
            .join(", ")
    );
    let names = columns
        .iter()
        .map(|(n, _)| *n)
        .collect::<Vec<_>>()
        .join(", ");
    let inserts = rows
        .iter()
        .map(|row| {
            format!(
                "INSERT INTO {} ({}) VALUES ({})",
                temp,
                names,
                row.iter().map(V::literal).collect::<Vec<_>>().join(", ")
            )
        })
        .collect();
    (create, inserts)
}

// ------------------------------------------------------------------ types

/// One built-in type: oid, name, length, `typtype`, category, its array's
/// oid (0 for none), collation.
struct BuiltinType(i64, &'static str, i64, char, char, i64, i64);

const BUILTIN_TYPES: &[BuiltinType] = &[
    BuiltinType(16, "bool", 1, 'b', 'B', 1000, 0),
    BuiltinType(17, "bytea", -1, 'b', 'U', 1001, 0),
    BuiltinType(18, "char", 1, 'b', 'Z', 1002, 0),
    BuiltinType(19, "name", 64, 'b', 'S', 1003, 950),
    BuiltinType(20, "int8", 8, 'b', 'N', 1016, 0),
    BuiltinType(21, "int2", 2, 'b', 'N', 1005, 0),
    BuiltinType(22, "int2vector", -1, 'b', 'A', 1006, 0),
    BuiltinType(23, "int4", 4, 'b', 'N', 1007, 0),
    BuiltinType(24, "regproc", 4, 'b', 'N', 1008, 0),
    BuiltinType(25, "text", -1, 'b', 'S', 1009, 100),
    BuiltinType(26, "oid", 4, 'b', 'N', 1028, 0),
    BuiltinType(27, "tid", 6, 'b', 'U', 1010, 0),
    BuiltinType(28, "xid", 4, 'b', 'U', 1011, 0),
    BuiltinType(29, "cid", 4, 'b', 'U', 1012, 0),
    BuiltinType(30, "oidvector", -1, 'b', 'A', 1013, 0),
    BuiltinType(114, "json", -1, 'b', 'U', 199, 0),
    BuiltinType(142, "xml", -1, 'b', 'U', 143, 0),
    BuiltinType(600, "point", 16, 'b', 'G', 1017, 0),
    BuiltinType(601, "lseg", 32, 'b', 'G', 1018, 0),
    BuiltinType(602, "path", -1, 'b', 'G', 1019, 0),
    // pgvector's type, at the fixed OID `core::vector::VECTOR_OID`: clients
    // find it here by name.
    BuiltinType(8490, "vector", -1, 'b', 'U', 0, 0),
    BuiltinType(8492, "halfvec", -1, 'b', 'U', 0, 0),
    BuiltinType(8494, "sparsevec", -1, 'b', 'U', 0, 0),
    BuiltinType(603, "box", 32, 'b', 'G', 1020, 0),
    BuiltinType(604, "polygon", -1, 'b', 'G', 1027, 0),
    BuiltinType(628, "line", 24, 'b', 'G', 629, 0),
    BuiltinType(650, "cidr", -1, 'b', 'I', 651, 0),
    BuiltinType(700, "float4", 4, 'b', 'N', 1021, 0),
    BuiltinType(701, "float8", 8, 'b', 'N', 1022, 0),
    BuiltinType(705, "unknown", -2, 'p', 'X', 0, 0),
    BuiltinType(718, "circle", 24, 'b', 'G', 719, 0),
    BuiltinType(774, "macaddr8", 8, 'b', 'U', 775, 0),
    BuiltinType(790, "money", 8, 'b', 'N', 791, 0),
    BuiltinType(829, "macaddr", 6, 'b', 'U', 1040, 0),
    BuiltinType(869, "inet", -1, 'b', 'I', 1041, 0),
    BuiltinType(1033, "aclitem", 16, 'b', 'U', 1034, 0),
    BuiltinType(1042, "bpchar", -1, 'b', 'S', 1014, 100),
    BuiltinType(1043, "varchar", -1, 'b', 'S', 1015, 100),
    BuiltinType(1082, "date", 4, 'b', 'D', 1182, 0),
    BuiltinType(1083, "time", 8, 'b', 'D', 1183, 0),
    BuiltinType(1114, "timestamp", 8, 'b', 'D', 1115, 0),
    BuiltinType(1184, "timestamptz", 8, 'b', 'D', 1185, 0),
    BuiltinType(1186, "interval", 16, 'b', 'T', 1187, 0),
    BuiltinType(1266, "timetz", 12, 'b', 'D', 1270, 0),
    BuiltinType(1560, "bit", -1, 'b', 'V', 1561, 0),
    BuiltinType(1562, "varbit", -1, 'b', 'V', 1563, 0),
    BuiltinType(1700, "numeric", -1, 'b', 'N', 1231, 0),
    BuiltinType(1790, "refcursor", -1, 'b', 'U', 2201, 0),
    BuiltinType(2202, "regprocedure", 4, 'b', 'N', 2207, 0),
    BuiltinType(2203, "regoper", 4, 'b', 'N', 2208, 0),
    BuiltinType(2204, "regoperator", 4, 'b', 'N', 2209, 0),
    BuiltinType(2205, "regclass", 4, 'b', 'N', 2210, 0),
    BuiltinType(2206, "regtype", 4, 'b', 'N', 2211, 0),
    BuiltinType(2249, "record", -1, 'p', 'P', 2287, 0),
    BuiltinType(2275, "cstring", -2, 'p', 'P', 1263, 0),
    BuiltinType(2276, "any", 4, 'p', 'P', 0, 0),
    BuiltinType(2277, "anyarray", -1, 'p', 'P', 0, 0),
    BuiltinType(2278, "void", 4, 'p', 'P', 0, 0),
    BuiltinType(2279, "trigger", 4, 'p', 'P', 0, 0),
    BuiltinType(2283, "anyelement", 4, 'p', 'P', 0, 0),
    BuiltinType(2950, "uuid", 16, 'b', 'U', 2951, 0),
    BuiltinType(3220, "pg_lsn", 8, 'b', 'U', 3221, 0),
    BuiltinType(3614, "tsvector", -1, 'b', 'U', 3643, 0),
    BuiltinType(3615, "tsquery", -1, 'b', 'U', 3645, 0),
    BuiltinType(3802, "jsonb", -1, 'b', 'U', 3807, 0),
    BuiltinType(3734, "regconfig", 4, 'b', 'N', 3735, 0),
    BuiltinType(3769, "regdictionary", 4, 'b', 'N', 3770, 0),
    BuiltinType(4191, "regcollation", 4, 'b', 'N', 4192, 0),
    BuiltinType(4072, "jsonpath", -1, 'b', 'U', 4073, 0),
    BuiltinType(4089, "regnamespace", 4, 'b', 'N', 4090, 0),
    BuiltinType(4096, "regrole", 4, 'b', 'N', 4097, 0),
    BuiltinType(5069, "xid8", 8, 'b', 'U', 271, 0),
    // What the built-in functions alone take and return.
    BuiltinType(32, "pg_ddl_command", 8, 'p', 'P', 0, 0),
    BuiltinType(194, "pg_node_tree", -1, 'b', 'Z', 0, 100),
    BuiltinType(269, "table_am_handler", 4, 'p', 'P', 0, 0),
    BuiltinType(325, "index_am_handler", 4, 'p', 'P', 0, 0),
    BuiltinType(2280, "language_handler", 4, 'p', 'P', 0, 0),
    BuiltinType(2281, "internal", 8, 'p', 'P', 0, 0),
    BuiltinType(2776, "anynonarray", 4, 'p', 'P', 0, 0),
    BuiltinType(2970, "txid_snapshot", -1, 'b', 'U', 2949, 0),
    BuiltinType(3115, "fdw_handler", 4, 'p', 'P', 0, 0),
    BuiltinType(3310, "tsm_handler", 4, 'p', 'P', 0, 0),
    BuiltinType(3361, "pg_ndistinct", -1, 'b', 'Z', 0, 100),
    BuiltinType(3402, "pg_dependencies", -1, 'b', 'Z', 0, 100),
    BuiltinType(3500, "anyenum", 4, 'p', 'P', 0, 0),
    BuiltinType(3642, "gtsvector", -1, 'b', 'U', 3644, 0),
    BuiltinType(3831, "anyrange", -1, 'p', 'P', 0, 0),
    BuiltinType(3838, "event_trigger", 4, 'p', 'P', 0, 0),
    BuiltinType(4537, "anymultirange", -1, 'p', 'P', 0, 0),
    BuiltinType(4538, "anycompatiblemultirange", -1, 'p', 'P', 0, 0),
    BuiltinType(4600, "pg_brin_bloom_summary", -1, 'b', 'Z', 0, 100),
    BuiltinType(4601, "pg_brin_minmax_multi_summary", -1, 'b', 'Z', 0, 100),
    BuiltinType(5017, "pg_mcv_list", -1, 'b', 'Z', 0, 100),
    BuiltinType(5038, "pg_snapshot", -1, 'b', 'U', 5039, 0),
    BuiltinType(5077, "anycompatible", 4, 'p', 'P', 0, 0),
    BuiltinType(5078, "anycompatiblearray", -1, 'p', 'P', 0, 0),
    BuiltinType(5079, "anycompatiblenonarray", 4, 'p', 'P', 0, 0),
    BuiltinType(5080, "anycompatiblerange", -1, 'p', 'P', 0, 0),
    // Ranges and multiranges: `pg_range` pairs them with their subtypes.
    BuiltinType(3904, "int4range", -1, 'r', 'R', 3905, 0),
    BuiltinType(3906, "numrange", -1, 'r', 'R', 3907, 0),
    BuiltinType(3908, "tsrange", -1, 'r', 'R', 3909, 0),
    BuiltinType(3910, "tstzrange", -1, 'r', 'R', 3911, 0),
    BuiltinType(3912, "daterange", -1, 'r', 'R', 3913, 0),
    BuiltinType(3926, "int8range", -1, 'r', 'R', 3927, 0),
    BuiltinType(4451, "int4multirange", -1, 'm', 'R', 6150, 0),
    BuiltinType(4532, "nummultirange", -1, 'm', 'R', 6151, 0),
    BuiltinType(4533, "tsmultirange", -1, 'm', 'R', 6152, 0),
    BuiltinType(4534, "tstzmultirange", -1, 'm', 'R', 6153, 0),
    BuiltinType(4535, "datemultirange", -1, 'm', 'R', 6155, 0),
    BuiltinType(4536, "int8multirange", -1, 'm', 'R', 6157, 0),
];

/// `(range, subtype, multirange)`.
const RANGES: &[(i64, i64, i64)] = &[
    (3904, 23, 4451),
    (3906, 1700, 4532),
    (3908, 1114, 4533),
    (3910, 1184, 4534),
    (3912, 1082, 4535),
    (3926, 20, 4536),
];

struct TypeRow {
    oid: i64,
    name: String,
    len: i64,
    typtype: char,
    category: char,
    elem: i64,
    array: i64,
    collation: i64,
    namespace: i64,
    /// A domain's base type, its modifier, `NOT NULL` and default.
    base: i64,
    base_typmod: i64,
    not_null: bool,
    default: Option<String>,
    /// The table or view a row type is of.
    relation: i64,
}

impl Default for TypeRow {
    fn default() -> Self {
        TypeRow {
            oid: 0,
            name: String::new(),
            len: -1,
            typtype: 'b',
            category: 'A',
            elem: 0,
            array: 0,
            collation: 0,
            namespace: NS_CATALOG,
            base: 0,
            base_typmod: -1,
            not_null: false,
            default: None,
            relation: 0,
        }
    }
}

/// A type's `typalign`, and a column's `attalign`, by its length.
fn alignment(len: i64) -> &'static str {
    match len {
        8 => "d",
        2 => "s",
        1 => "c",
        _ => "i",
    }
}

/// The functions `pg_type.typmodin` and `typmodout` name for a type that
/// takes a modifier; `-` for one that takes none.
fn typmod_functions(name: &str) -> (String, String) {
    match name {
        "varchar" | "bpchar" | "numeric" | "bit" | "varbit" | "timestamp" | "timestamptz" | "time" | "timetz" | "interval" => {
            (format!("{name}typmodin"), format!("{name}typmodout"))
        }
        _ => ("-".to_string(), "-".to_string()),
    }
}

fn type_rows() -> Vec<TypeRow> {
    let mut out = Vec::new();
    for b in BUILTIN_TYPES {
        out.push(TypeRow {
            oid: b.0,
            name: b.1.to_string(),
            len: b.2,
            typtype: b.3,
            category: b.4,
            elem: 0,
            array: b.5,
            collation: b.6,
            ..TypeRow::default()
        });
        if b.5 != 0 {
            out.push(TypeRow {
                oid: b.5,
                name: format!("_{}", b.1),
                elem: b.0,
                collation: b.6,
                ..TypeRow::default()
            });
        }
    }
    out
}

/// [`type_rows`] and the two of each enum type and domain (itself and its
/// array), in `public`.
fn type_rows_with(types: &UserTypes) -> Vec<TypeRow> {
    let mut out = type_rows();
    for e in &types.enums {
        let oid = e.oid();
        out.push(TypeRow {
            oid,
            name: e.name.clone(),
            len: 4,
            typtype: 'e',
            category: 'E',
            array: oid + 1,
            namespace: NS_PUBLIC,
            ..TypeRow::default()
        });
        out.push(TypeRow { oid: oid + 1, name: format!("_{}", e.name), elem: oid, namespace: NS_PUBLIC, ..TypeRow::default() });
    }
    for d in &types.domains {
        let oid = crate::core::rql::user_types::oid_of(&d.name);
        let (base, base_typmod) = types.base_of(d);
        // A domain's length, category and collation are its base type's.
        let (len, category, collation) = out
            .iter()
            .find(|r| r.oid == base)
            .map_or((-1, 'U', 0), |r| (r.len, r.category, r.collation));
        out.push(TypeRow {
            oid,
            name: d.name.clone(),
            len,
            typtype: 'd',
            category,
            array: oid + 1,
            collation,
            namespace: NS_PUBLIC,
            base,
            base_typmod,
            not_null: d.not_null,
            default: types.domain_default(d),
            ..TypeRow::default()
        });
        out.push(TypeRow {
            oid: oid + 1,
            name: format!("_{}", d.name),
            elem: oid,
            collation,
            namespace: NS_PUBLIC,
            ..TypeRow::default()
        });
    }
    out
}

/// The oid of the type of a row of `rel`, zero for a relation that has none.
fn row_type(rel: &Rel) -> i64 {
    if matches!(rel.kind, "r" | "p" | "v" | "m") { crate::core::rql::user_types::oid_of(&rel.name) } else { 0 }
}

/// [`type_rows_with`], and the row type of each table and view with its array.
fn type_rows_of(model: &Model) -> Vec<TypeRow> {
    let mut out = type_rows_with(&model.types);
    // Two names may come to one number: the type there keeps it.
    let mut taken: ahash::HashSet<i64> = out.iter().map(|r| r.oid).collect();
    for rel in &model.rels {
        let oid = row_type(rel);
        if oid == 0 || !taken.insert(oid) {
            continue;
        }
        out.push(TypeRow {
            oid,
            name: rel.name.clone(),
            typtype: 'c',
            category: 'C',
            array: oid + 1,
            namespace: NS_PUBLIC,
            relation: rel.oid,
            ..TypeRow::default()
        });
        out.push(TypeRow { oid: oid + 1, name: format!("_{}", rel.name), elem: oid, namespace: NS_PUBLIC, ..TypeRow::default() });
    }
    out
}

/// A type's name by its oid, as `format_type` writes it, without a modifier.
fn type_display(oid: i64) -> Option<String> {
    let rows = BUILTIN_TYPES;
    if let Some(b) = rows.iter().find(|b| b.0 == oid) {
        return Some(
            match b.1 {
                "bool" => "boolean",
                "int8" => "bigint",
                "int2" => "smallint",
                "int4" => "integer",
                "float4" => "real",
                "float8" => "double precision",
                "varchar" => "character varying",
                "bpchar" => "character",
                "timestamp" => "timestamp without time zone",
                "timestamptz" => "timestamp with time zone",
                "time" => "time without time zone",
                "timetz" => "time with time zone",
                "varbit" => "bit varying",
                "char" => "\"char\"",
                other => other,
            }
            .to_string(),
        );
    }
    rows.iter()
        // A type with no array type has 0 there, which is no type.
        .find(|b| b.5 != 0 && b.5 == oid)
        .and_then(|b| type_display(b.0))
        .map(|e| format!("{e}[]"))
}

/// The name of the enum or domain `oid` is, off the statement's model.
/// Asked only for an oid in the range user types have, so naming a built-in
/// type reads no model.
fn user_type_display(oid: i64) -> Option<String> {
    if !(900_000_000..1_000_000_000).contains(&oid) {
        return None;
    }
    let model = lookup()?;
    model.types.display(oid).or_else(|| {
        let of = |rel: &&Rel| matches!(oid - row_type(rel), 0 | 1);
        let name = crate::core::rql::user_types::display_name(&model.rels.iter().find(of)?.name);
        Some(if oid % 2 == 0 { name } else { format!("{name}[]") })
    })
}

/// Whether `oid` is the type of a table's row, or of an array of them.
pub(crate) fn is_row_type(oid: i64) -> bool {
    (900_000_000..1_000_000_000).contains(&oid) && lookup().is_none_or(|model| model.types.display(oid).is_none())
}

/// `format_type(oid, typmod)`: the type's SQL name with its modifier, as
/// PostgreSQL writes it (`character varying(20)`, `numeric(10,2)`,
/// `timestamp(3) without time zone`, `integer[]`). `None` for an oid that
/// names no type, which PostgreSQL shows as `???`.
pub fn format_type(oid: i64, typmod: Option<i64>) -> Option<String> {
    let base = type_display(oid).or_else(|| user_type_display(oid))?;
    // A `bit` column with no length, which `bit` alone, one bit to
    // PostgreSQL, would not declare: a dump of it says `"bit"`.
    if oid == 1560 && typmod.is_some_and(|m| m < 0) {
        return Some("\"bit\"".to_string());
    }
    // `character` alone would be one character too.
    if oid == 1042 && typmod.is_some_and(|m| m < 0) {
        return Some("bpchar".to_string());
    }
    let typmod = typmod.filter(|m| *m >= 0);
    let Some(m) = typmod else {
        return Some(base);
    };
    Some(match oid {
        1043 | 1042 | 1560 | 1562 if m >= 4 || matches!(oid, 1560 | 1562) => {
            let n = if matches!(oid, 1560 | 1562) { m } else { m - 4 };
            format!("{base}({n})")
        }
        1700 if m >= 4 => {
            let m = m - 4;
            format!("numeric({},{})", (m >> 16) & 0xffff, m & 0xffff)
        }
        1114 => format!("timestamp({m}) without time zone"),
        1184 => format!("timestamp({m}) with time zone"),
        1083 => format!("time({m}) without time zone"),
        1266 => format!("time({m}) with time zone"),
        1186 => format!("interval({m})"),
        _ => base,
    })
}

// ------------------------------------------------------------------ model

/// A column as the catalogue describes it.
#[derive(Debug, Clone)]
pub(crate) struct Column {
    pub attnum: i64,
    pub name: String,
    pub type_oid: i64,
    pub typmod: i64,
    pub len: i64,
    pub not_null: bool,
    pub default: Option<String>,
    /// `a` (always), `d` (by default) or empty.
    pub identity: &'static str,
    /// `s` for a stored generated column, or empty.
    pub generated: &'static str,
    pub collation: i64,
    /// `pg_attribute.attcompression`: the method a variable-width column
    /// stores its values with (`zstd`, `zstd(9)`; `core::compression`), or
    /// empty for none, as PostgreSQL leaves it for the default.
    pub compression: String,
}

/// [`Rel::replica`] of a table, whose columns these are.
fn replica_of(schema: &TableSchema, columns: &[Column]) -> (&'static str, Vec<i64>, String) {
    use crate::core::rql::replica_identity;
    let of = replica_identity::index_columns(&schema.type_modifiers);
    let keys = columns.iter().filter(|c| of.iter().any(|name| c.name.eq_ignore_ascii_case(name))).map(|c| c.attnum).collect();
    let name = replica_identity::index_name(&schema.type_modifiers).unwrap_or_default().to_string();
    (replica_identity::letter(&schema.type_modifiers), keys, name)
}

/// An index, as `pg_index` and `pg_class` list it.
#[derive(Debug, Clone)]
pub(crate) struct Index {
    /// `NULLS NOT DISTINCT`.
    pub nulls_equal: bool,
    pub oid: i64,
    pub name: String,
    pub unique: bool,
    pub primary: bool,
    pub ready: bool,
    pub keys: Vec<i64>,
    /// The columns of its `INCLUDE` (`rql::index_forms`).
    pub included: Vec<i64>,
    /// The type of each key that is an expression, in their order.
    pub expression_types: Vec<i64>,
    pub method: &'static str,
    pub definition: String,
    /// A partial index's predicate (`pg_index.indpred`), as written.
    pub predicate: Option<String>,
}

impl Index {
    /// `pg_index.indexprs`: the keys that are no columns, as `pg_get_expr`
    /// prints them.
    fn expressions(&self) -> Option<String> {
        let texts: Vec<String> =
            (0..self.keys.len()).filter(|at| self.keys[*at] == 0).filter_map(|at| expression_of(&self.definition, at)).collect();
        (!texts.is_empty()).then(|| texts.join(", "))
    }

    /// `pg_index.indkey`.
    fn attributes(&self) -> Vec<i64> {
        self.keys.iter().chain(&self.included).copied().collect()
    }

    /// Its columns as `pg_attribute` lists them: each a name of its own and,
    /// of an expression, its type.
    fn columns(&self, table: &[Column]) -> Vec<Column> {
        let mut out: Vec<Column> = Vec::new();
        let mut types = self.expression_types.iter();
        for (at, attnum) in self.attributes().into_iter().enumerate() {
            let mut column = match table.iter().find(|c| c.attnum == attnum) {
                Some(column) => column.clone(),
                None => {
                    let type_oid = types.next().copied().unwrap_or(25);
                    let len = type_len(type_oid);
                    let key = key_text(&self.definition, at).unwrap_or_default();
                    Column {
                        attnum: 0,
                        name: crate::core::rql::expression_key::label(key),
                        type_oid,
                        typmod: -1,
                        len,
                        not_null: false,
                        default: None,
                        identity: "",
                        generated: "",
                        collation: if matches!(type_oid, 25 | 1042 | 1043) { 100 } else { 0 },
                        compression: String::new(),
                    }
                }
            };
            let name = column.name.clone();
            let mut nth = 0;
            while out.iter().any(|c| c.name == column.name) {
                nth += 1;
                column.name = format!("{name}{nth}");
            }
            column.attnum = at as i64 + 1;
            (column.not_null, column.default, column.identity, column.generated) = (false, None, "", "");
            out.push(column);
        }
        out
    }

    /// `pg_index.indoption`: 1 for a key declared `DESC`, and 2 for one with
    /// its NULLs first. An index that is built is ascending.
    fn options(&self) -> Vec<i64> {
        let mut options = vec![0; self.keys.len()];
        if crate::core::sql_scan::contains_ignore_ascii_case(&self.definition, b" desc")
            || crate::core::sql_scan::contains_ignore_ascii_case(&self.definition, b" nulls ")
        {
            for (at, option) in options.iter_mut().enumerate() {
                let key = key_text(&self.definition, at).unwrap_or_default().to_ascii_lowercase();
                let words: Vec<&str> = key.split_whitespace().rev().take(3).collect();
                let (nulls, order) = match words.as_slice() {
                    [end @ ("first" | "last"), "nulls", rest @ ..] => (Some(*end == "first"), rest.first().copied()),
                    all => (None, all.first().copied()),
                };
                let descending = order == Some("desc");
                *option = i64::from(descending) | if nulls.unwrap_or(descending) { 2 } else { 0 };
            }
        }
        options
    }
}

/// A constraint, as `pg_constraint` lists it.
#[derive(Debug, Clone)]
pub(crate) struct Constraint {
    pub oid: i64,
    pub name: String,
    pub contype: &'static str,
    pub index: i64,
    pub keys: Vec<i64>,
    pub foreign_table: i64,
    pub foreign_keys: Vec<i64>,
    pub on_update: &'static str,
    pub on_delete: &'static str,
    /// A foreign key's `confmatchtype`: `s` (MATCH SIMPLE) or `f` (MATCH
    /// FULL); a blank for any other constraint.
    pub match_type: &'static str,
    /// A foreign key's referenced columns, in key order, resolved to the
    /// parent's attnums into `foreign_keys` once the model is complete.
    pub foreign_columns: Vec<String>,
    pub definition: String,
    /// A CHECK's expression in its own parentheses, which `conbin` holds and
    /// `pg_get_expr` prints. It held the whole `CHECK (…)`, and the SQL a
    /// tool built from it was no SQL.
    pub expression: Option<String>,
    /// `ON DELETE SET NULL (a)`: the columns it names.
    pub delete_columns: Vec<i64>,
    /// A foreign key's `DEFERRABLE` / `INITIALLY DEFERRED`.
    pub deferral: crate::core::rql::foreign_key::Deferral,
    /// An exclusion constraint's operators, in key order (`conexclop`).
    pub operators: Vec<i64>,
}

impl Constraint {
    /// Whether the rows stored before it are known to keep it.
    pub(crate) fn validated(&self) -> bool {
        !matches!(self.contype, "c" | "f") || !self.definition.ends_with(" NOT VALID") && self.enforced()
    }

    /// Whether any row is held to it.
    pub(crate) fn enforced(&self) -> bool {
        !matches!(self.contype, "c" | "f") || !self.definition.ends_with(crate::core::rql::unenforced::MARK)
    }
}

/// `pg_am.oid` of the `columnar` table access method (`USING columnar`),
/// clear of PostgreSQL's built-in ones.
pub(crate) const COLUMNAR_AM: i64 = 16_390;
/// `pg_am.oid` of the `column_only` access method.
pub(crate) const COLUMN_ONLY_AM: i64 = 16_391;
/// `pg_am.oid` of the `hnsw` index method, a vector index's.
const HNSW_AM: i64 = 16_392;

/// A relation: a table (`r`), view (`v`), materialized view (`m`) or
/// sequence (`S`).
#[derive(Debug, Clone)]
pub(crate) struct Rel {
    pub oid: i64,
    pub name: String,
    pub kind: &'static str,
    pub owner: i64,
    pub columns: Vec<Column>,
    pub indexes: Vec<Index>,
    pub constraints: Vec<Constraint>,
    pub bytes: i64,
    /// The part of `bytes` its indexes take.
    pub index_bytes: i64,
    pub tuples: i64,
    /// A partitioned table's key columns, outermost first, by `attnum`
    /// (`pg_partitioned_table.partattrs`); empty for any other relation.
    pub partition_key: Vec<i64>,
    /// `pg_class.reloptions`: `row_compression=zstd(9)` for a table that
    /// compresses its row tails (`core::compression`); empty otherwise, which
    /// is listed as NULL, as PostgreSQL lists a table with no options.
    pub options: Vec<String>,
    /// `pg_class.relacl` as aclitem text (`alice=arw/owner`); empty, listed
    /// as NULL, while the relation has its owner's default rights only.
    pub acl: Vec<String>,
    /// Row-level security on, and forced on its owner (R3).
    pub rls: (bool, bool),
    /// `relreplident`, and the columns of the index that is it, by number.
    pub replica: (&'static str, Vec<i64>, String),
    /// Its `search_text` columns, as `pg_rdb_search_columns` lists them:
    /// (column, configuration, embedding, declaration, pending). The
    /// embedding is `none`, `background` or `immediate`; pending is how many
    /// of a semantic column's texts have no vector yet, when that is known.
    pub search: Vec<(String, &'static str, &'static str, String, Option<i64>)>,
    /// A columnar table (`USING columnar`): `pg_class.relam` names the
    /// `columnar` access method, and pg_dump writes the table with it.
    pub columnar: bool,
    /// Of those, a column-only one (`USING column_only`).
    pub column_only: bool,
}

impl Rel {
    /// The index that is the table's replica identity, by oid.
    pub(crate) fn replica_index(&self) -> Option<i64> {
        let of = &self.replica.1;
        let is = |i: &&Index| i.unique && i.predicate.is_none() && i.keys.len() == of.len() && i.keys.iter().all(|k| of.contains(k));
        let named = self.indexes.iter().filter(is).find(|i| i.name.eq_ignore_ascii_case(&self.replica.2));
        (!of.is_empty()).then(|| named.or_else(|| self.indexes.iter().find(is)).map(|i| i.oid)).flatten()
    }
}

/// A table's `search_text` columns (`core::search`), for [`Rel::search`].
#[cfg(feature = "search")]
fn search_columns(database: u64, table: &str, schema: &TableSchema) -> Vec<(String, &'static str, &'static str, String, Option<i64>)> {
    use crate::core::search::Embed;
    crate::core::search::declared(&schema.fields, &schema.generated)
        .into_iter()
        .map(|decl| {
            let declaration = decl.display();
            #[cfg(feature = "semantic")]
            let pending = decl
                .semantic
                .is_some()
                .then(|| crate::core::semantic::pending::pending_of(database, table, &decl.column))
                .flatten()
                .map(|n| n as i64);
            #[cfg(not(feature = "semantic"))]
            let pending = {
                let _ = (database, table);
                None
            };
            (
                decl.column,
                if decl.simple { "simple" } else { "english" },
                match decl.semantic {
                    None => "none",
                    Some(Embed::Later) => "background",
                    Some(Embed::Now) => "immediate",
                },
                declaration,
                pending,
            )
        })
        .collect()
}

#[cfg(not(feature = "search"))]
fn search_columns(_database: u64, _table: &str, _schema: &TableSchema) -> Vec<(String, &'static str, &'static str, String, Option<i64>)> {
    Vec::new()
}

/// A role, as `pg_roles` lists it.
#[derive(Debug, Clone)]
pub(crate) struct RoleRow {
    pub oid: i64,
    pub name: String,
    pub superuser: bool,
    pub login: bool,
    pub create_role: bool,
    pub create_db: bool,
    /// `-1`: no limit.
    pub conn_limit: i64,
    pub valid_until_us: Option<i64>,
    /// `ALTER ROLE … SET` values, `param=value`.
    pub config: Vec<String>,
    pub bypass_rls: bool,
}

/// One privilege one role holds on one object.
#[derive(Debug, Clone)]
pub(crate) struct GrantRow {
    pub grantor: String,
    pub grantee: String,
    pub object: String,
    /// `TABLE`, `SEQUENCE`, `FUNCTION` or `PROCEDURE`.
    pub kind: &'static str,
    pub privilege: String,
    pub grantable: bool,
}

/// The grants on the relations `rels` lists and on routines, with each
/// owner's own privileges first (held with their grant option, as an
/// owner's are).
fn grants(acl: &[crate::core::rql::privileges::AclRow], rels: &[Rel]) -> Vec<GrantRow> {
    use crate::core::rql::privileges::{self, ROUTINE_PRIVILEGES, SEQUENCE_PRIVILEGES, TABLE_PRIVILEGES};
    let acl = &*crate::core::rql::routine_rights::by_name(acl);
    let kind_of = |object: &str| -> Option<(&'static str, &'static [&'static str], String)> {
        if object.starts_with("@function:") {
            return crate::core::rql::routine_rights::listed(acl, object).map(|name| ("FUNCTION", ROUTINE_PRIVILEGES, name.to_string()));
        }
        if object.starts_with("@procedure:") {
            return crate::core::rql::routine_rights::listed(acl, object).map(|name| ("PROCEDURE", ROUTINE_PRIVILEGES, name.to_string()));
        }
        let rel = rels.iter().find(|r| r.name == object)?;
        Some(if rel.kind == "S" { ("SEQUENCE", SEQUENCE_PRIVILEGES, rel.name.clone()) } else { ("TABLE", TABLE_PRIVILEGES, rel.name.clone()) })
    };
    let mut out = Vec::new();
    for owner in acl.iter().filter(|a| a.privilege == "OWNER") {
        let Some((kind, all, object)) = kind_of(&owner.relation) else { continue };
        let kept = |p: &str| !acl.iter().any(|a| a.relation == owner.relation && privileges::gives_up(a) == Some(p));
        for p in all.iter().filter(|p| kept(p)) {
            out.push(GrantRow {
                grantor: owner.grantee.clone(),
                grantee: owner.grantee.clone(),
                object: object.clone(),
                kind,
                privilege: p.to_string(),
                grantable: true,
            });
        }
    }
    for a in acl.iter().filter(|a| a.privilege != "OWNER" && acl_letter(&a.privilege).is_some()) {
        let Some((kind, all, object)) = kind_of(&a.relation) else { continue };
        if !all.contains(&a.privilege.as_str()) {
            continue;
        }
        // The owner's are listed above.
        if privileges::owner_of(acl, &a.relation) == Some(a.grantee.as_str()) {
            continue;
        }
        out.push(GrantRow {
            grantor: a.grantor.clone(),
            grantee: if a.grantee == "public" { "PUBLIC".to_string() } else { a.grantee.clone() },
            object,
            kind,
            privilege: a.privilege.clone(),
            grantable: a.grantable,
        });
    }
    out
}

/// The column privileges: a table-wide SELECT, INSERT, UPDATE or REFERENCES
/// is one on each of the table's columns, as PostgreSQL lists it, and a
/// column grant (`GRANT UPDATE (a) ON t`) is one on its column.
fn column_grants(acl: &[crate::core::rql::privileges::AclRow], rels: &[Rel], grants: &[GrantRow]) -> Vec<(GrantRow, String)> {
    const COLUMN_WIDE: [&str; 4] = ["SELECT", "INSERT", "UPDATE", "REFERENCES"];
    let mut out: Vec<(GrantRow, String)> = Vec::new();
    for g in grants.iter().filter(|g| g.kind == "TABLE" && COLUMN_WIDE.contains(&g.privilege.as_str())) {
        let Some(rel) = rels.iter().find(|r| r.name == g.object) else { continue };
        for column in &rel.columns {
            out.push((g.clone(), column.name.clone()));
        }
    }
    for a in acl {
        let Some((privilege, column)) = a.privilege.split_once(':') else { continue };
        if !COLUMN_WIDE.contains(&privilege) {
            continue;
        }
        let Some(rel) = rels.iter().find(|r| r.name == a.relation && r.kind != "S") else { continue };
        if !rel.columns.iter().any(|c| c.name == column) {
            continue;
        }
        out.push((
            GrantRow {
                grantor: a.grantor.clone(),
                grantee: if a.grantee == "public" { "PUBLIC".to_string() } else { a.grantee.clone() },
                object: rel.name.clone(),
                kind: "TABLE",
                privilege: privilege.to_string(),
                grantable: a.grantable,
            },
            column.to_string(),
        ));
    }
    out
}

/// Each role's default privileges per kind (`@default:role[:kind]`), as
/// aclitems, PUBLIC's EXECUTE taken away where a marker says so; and those
/// given `IN SCHEMA`, with what they add alone.
fn default_acls(acl: &[crate::core::rql::privileges::AclRow], roles: &[RoleRow]) -> Vec<DefaultAcl> {
    use crate::core::rql::privileges::{DefaultKind, NOEXECUTE};
    let mut out = Vec::new();
    for role in roles {
        let kinds = [(DefaultKind::Tables, "r"), (DefaultKind::Sequences, "S"), (DefaultKind::Functions, "f")];
        for (kind, letter, in_schema) in [false, true].into_iter().flat_map(|of| kinds.map(|(kind, letter)| (kind, letter, of))) {
            let key = if in_schema { kind.relation_in_schema(&role.name) } else { kind.relation(&role.name) };
            let rows: Vec<&crate::core::rql::privileges::AclRow> = acl.iter().filter(|a| a.relation == key).collect();
            if rows.is_empty() {
                continue;
            }
            let mut items: Vec<String> = Vec::new();
            let mut by_grantee: Vec<(&str, String)> = Vec::new();
            // (What the role gives itself is in its own item.)
            for r in rows.iter().filter(|r| r.privilege != NOEXECUTE && r.grantee != role.name) {
                let Some(letter) = acl_letter(&r.privilege) else { continue };
                let letters = if r.grantable { format!("{letter}*") } else { letter.to_string() };
                match by_grantee.iter_mut().find(|(g, _)| *g == r.grantee) {
                    Some((_, l)) => l.push_str(&letters),
                    None => by_grantee.push((r.grantee.as_str(), letters)),
                }
            }
            // PostgreSQL lists what an object gets in all, the owner's own
            // among it: a dump writes what is missing here as a REVOKE.
            if !in_schema && kind == DefaultKind::Functions && !rows.iter().any(|r| r.privilege == NOEXECUTE) {
                items.push(format!("=X/{}", acl_name(&role.name)));
            }
            let own = match kind {
                DefaultKind::Functions => "X",
                DefaultKind::Sequences => "rwU",
                _ => "arwdDxtm",
            };
            if !in_schema {
                items.push(format!("{0}={own}/{0}", acl_name(&role.name)));
            }
            for (grantee, letters) in by_grantee {
                let grantee = if grantee == "public" { String::new() } else { acl_name(grantee) };
                items.push(format!("{grantee}={letters}/{}", acl_name(&role.name)));
            }
            if !items.is_empty() {
                out.push((role.oid, if in_schema { NS_PUBLIC } else { 0 }, letter, items));
            }
        }
    }
    out
}

/// A row of `pg_default_acl`: the role, the schema (0 for every), the kind of
/// object and the items.
type DefaultAcl = (i64, i64, &'static str, Vec<String>);

/// Where `pg_auth_members` row oids start: above the fixed catalogue oids,
/// below the hashed oids of user objects' usual range.
const AUTH_MEMBERS_OID_BASE: i64 = 60_000;
/// Where `pg_default_acl` row oids start.
const DEFAULT_ACL_OID_BASE: i64 = 62_000;

/// One role membership (`GRANT role TO member`), with its options (R2).
#[derive(Debug, Clone)]
pub(crate) struct MemberRow {
    pub roleid: i64,
    pub member: i64,
    pub grantor: i64,
    pub admin: bool,
    pub inherit: bool,
    pub set: bool,
}

/// The PRIMARY KEY or UNIQUE constraint of `fk`'s referenced table whose
/// columns are exactly the ones `fk` references, in any order: what
/// `information_schema` calls its unique constraint.
fn referenced_key<'m>(model: &'m Model, fk: &Constraint) -> Option<&'m Constraint> {
    let parent = model.rels.iter().find(|r| r.oid == fk.foreign_table)?;
    parent.constraints.iter().find(|k| {
        matches!(k.contype, "p" | "u")
            && !fk.foreign_keys.is_empty()
            && k.keys.len() == fk.foreign_keys.len()
            && fk.foreign_keys.iter().all(|a| k.keys.contains(a))
    })
}

/// What one statement's catalogue relations are built from.
#[derive(Debug, Clone, Default)]
pub(crate) struct Model {
    /// The database's name: the `…_catalog` columns of `information_schema`.
    pub database: String,
    pub rels: Vec<Rel>,
    /// The session's own temporary tables, listed in a schema of theirs
    /// ([`Model::list_temporaries`]).
    pub temporaries: Vec<Rel>,
    /// The real name of each of those, by its oid.
    pub real_names: Vec<(i64, String)>,
    /// The constraints of temporary tables that are not enforced, by the
    /// table's real name: name and definition.
    pub unenforced_of_temporaries: Vec<(String, String, String)>,
    pub roles: Vec<RoleRow>,
    /// `ALTER DATABASE … SET` values, `param=value`.
    pub database_config: Vec<String>,
    /// Role memberships, as `pg_auth_members` lists them.
    pub memberships: Vec<MemberRow>,
    /// Every privilege held on a table, view, sequence or routine, the
    /// owners' own included: the `information_schema` privilege views.
    pub grants: Vec<GrantRow>,
    /// Each column a role may read or write, with the column's name: every
    /// column of a table it holds the privilege on, and the columns of a
    /// column grant (`information_schema.column_privileges`).
    pub column_grants: Vec<(GrantRow, String)>,
    /// Row-level security policies, as `pg_policy` lists them.
    pub policies: Vec<crate::core::rql::policies::Policy>,
    /// Default privileges, as `pg_default_acl` lists them: (owner oid,
    /// object type letter, aclitems).
    pub default_acls: Vec<DefaultAcl>,
    pub procs: Vec<ProcRow>,
    /// The enum types and the domains.
    pub types: UserTypes,
    pub triggers: Vec<crate::core::rql::triggers::TriggerDef>,
    pub sequences: Vec<crate::core::rql::catalog_views::SequenceRow>,
    /// Each view with the relations its query reads
    /// (`information_schema.view_table_usage`), lowercased.
    pub view_reads: Vec<(String, Vec<String>)>,
    /// `pg_description`: (objoid, classoid, objsubid, description).
    pub descriptions: Vec<(i64, i64, i32, String)>,
    /// `pg_shdescription`: (objoid, classoid, description).
    pub shared_descriptions: Vec<(i64, i64, String)>,
    /// The privileges the model was read with, for what a view of
    /// `information_schema` shows only to some.
    pub acl: Vec<crate::core::rql::privileges::AclRow>,
    /// The role it was built for; `None` for a superuser and for the engine
    /// itself, who see everything.
    pub viewer: Option<String>,
    /// Publications, as `pg_publication` lists them.
    pub publications: Vec<crate::core::rql::publications::Publication>,
    /// `public`'s owner (an oid) and `nspacl`
    /// (`privileges::public_schema_acl`).
    pub public_schema: (i64, Vec<String>),
    /// Each sequence a column owns, as `pg_depend` lists it: (sequence oid,
    /// table oid, column attnum, by an identity column).
    pub owned_sequences: Vec<(i64, i64, i64, bool)>,
    /// What can be written through each view: for the two functions that
    /// tell it, and read only for a statement that calls one.
    pub writable: crate::pgwire::view_catalogue::Writable,
    /// The rows of PostgreSQL's own functions and operators its statement is
    /// given (`built_in`).
    pub functions_needed: Needed,
    pub operators_needed: Needed,
}

/// The relation of a temporary sequence.
fn temporary_sequence(oid: i64, name: &str, owner: i64) -> Rel {
    Rel {
        oid,
        name: name.to_string(),
        kind: "S",
        owner,
        columns: Vec::new(),
        indexes: Vec::new(),
        constraints: Vec::new(),
        bytes: 0,
        index_bytes: 0,
        tuples: 1,
        partition_key: Vec::new(),
        options: Vec::new(),
        acl: Vec::new(),
        rls: (false, false),
        replica: ("n", Vec::new(), String::new()),
        search: Vec::new(),
        columnar: false,
        column_only: false,
    }
}

impl Model {
    /// Every relation the session is shown, its temporary tables first: a
    /// name is theirs before it is a permanent table's.
    fn listed(&self) -> impl Iterator<Item = &Rel> {
        self.temporaries.iter().chain(&self.rels)
    }

    /// The schema `rel` is in, and `pg_class.relpersistence`.
    fn schema_of(&self, rel: &Rel) -> (i64, &'static str) {
        match self.temporaries.iter().any(|r| r.oid == rel.oid) {
            true => (crate::core::rql::own_temporaries::SCHEMA_OID, "t"),
            false => (NS_PUBLIC, "p"),
        }
    }

    /// The name `rel` is kept under in what is read by a relation's name.
    fn name_kept<'m>(&'m self, rel: &'m Rel) -> &'m str {
        self.real_names.iter().find(|(oid, _)| *oid == rel.oid).map_or(rel.name.as_str(), |(_, real)| real)
    }

    /// The relation that is kept under `kept`, which is what a trigger or a
    /// policy of it names; `None` where the session is not shown it.
    fn listed_by(&self, kept: &str) -> Option<&Rel> {
        match self.real_names.iter().find(|(_, real)| real == kept) {
            Some((oid, _)) => self.temporaries.iter().find(|r| r.oid == *oid),
            None => self.rels.iter().find(|r| r.name == kept),
        }
    }

    /// Whether `kept` is a temporary table of another session's.
    fn is_anothers(&self, kept: &str) -> bool {
        kept.starts_with(crate::core::rql::cte::SESSION_TABLE_PREFIX) && self.listed_by(kept).is_none()
    }

    /// The schema and the name that `name`, a relation as it is kept, is
    /// listed by.
    fn name_listed<'m>(&'m self, name: &'m str) -> (&'static str, &'m str) {
        let own = self.real_names.iter().find(|(_, real)| real == name);
        match own.and_then(|(oid, _)| self.temporaries.iter().find(|r| r.oid == *oid)) {
            Some(rel) => (crate::core::rql::own_temporaries::SCHEMA, rel.name.as_str()),
            None => ("public", name),
        }
    }

    /// The sequences [`Self::list_temporaries`] listed: the name each is shown
    /// by, its facts, and whether an identity column's.
    pub(crate) fn temporary_sequences(&self) -> impl Iterator<Item = (&str, &crate::core::rql::catalog_views::SequenceRow, bool)> {
        self.sequences.iter().filter_map(|seq| {
            let (oid, _) = self.real_names.iter().find(|(_, real)| *real == seq.name)?;
            let shown = self.temporaries.iter().find(|r| r.oid == *oid && r.kind == "S")?;
            let identity = self.owned_sequences.iter().any(|(sequence, _, _, identity)| sequence == oid && *identity);
            Some((shown.name.as_str(), seq, identity))
        })
    }

    /// Lists the session's temporary views, (the name it writes, the real
    /// one), which the model was built with under their real names, as its
    /// temporary tables are listed.
    pub(crate) fn list_temporary_views(&mut self, own: &[(String, String)]) {
        for (name, real) in own {
            let Some(at) = self.rels.iter().position(|r| r.name == *real) else { continue };
            let mut rel = self.rels.remove(at);
            rel.name = name.clone();
            self.real_names.push((rel.oid, real.clone()));
            self.temporaries.push(rel);
        }
    }

    /// Lists the session's temporary tables, (the name it writes, the real
    /// one), under the names it writes. The oids are the real names', which
    /// no permanent table's is.
    pub(crate) fn list_temporaries(&mut self, database: &Database, own: &[(String, String)], sizes: &HashMap<String, (i64, i64, i64)>) {
        let user = crate::core::cancel::reader().map(|r| r.user);
        let owner = user.and_then(|u| self.roles.iter().find(|r| r.name == u)).map_or(BOOTSTRAP_ROLE, |r| r.oid);
        for (name, real) in own {
            let Some(relation) = database.relation(real) else {
                // (A column's own is listed with its table.)
                let of_a_column = crate::core::rql::sequence_catalog::is_of_a_column(database.id, real);
                if let Some(def) = crate::core::rql::sequence_catalog::temporary_def(database, real).filter(|_| !of_a_column) {
                    let oid = oid_of(real);
                    self.sequences.push(crate::core::rql::catalog_views::SequenceRow {
                        name: def.name,
                        data_type: def.data_type,
                        start: def.start,
                        min: def.min,
                        max: def.max,
                        increment: def.increment,
                        cycle: def.cycle,
                        cache: def.cache,
                        last: def.is_called.then_some(def.last_value),
                        table: None,
                    });
                    self.temporaries.push(temporary_sequence(oid, name, owner));
                    self.real_names.push((oid, real.clone()));
                }
                continue;
            };
            let schema = relation.schema();
            let mut columns = typed_columns(&schema, &self.types);
            let shared = crate::core::rql::catalog_views::shared_declarations(&schema);
            let (mut indexes, mut constraints) = table_indexes(real, &schema, &columns, shared, true);
            for default in columns.iter_mut().filter_map(|c| c.default.as_mut()) {
                if let Some(shown) = crate::core::rql::temp_views::as_shown(default) {
                    *default = shown;
                }
            }
            constraints.retain(|c| c.contype != "c" || !is_type_check(&c.name));
            let unenforced = self.unenforced_of_temporaries.iter().filter(|(table, ..)| table == real);
            constraints.extend(unenforced.filter_map(|(_, name, definition)| unenforced_constraint(real, name, definition, &columns)));
            let written = |text: &mut String| *text = crate::core::rql::own_temporaries::as_written(text, name, real);
            // (A serial column's reads the sequence named after the table.)
            columns.iter_mut().filter_map(|c| c.default.as_mut()).for_each(written);
            crate::core::rql::pg_spelling::print_conditions(&columns, &mut constraints, &mut indexes);
            for index in &mut indexes {
                written(&mut index.name);
                written(&mut index.definition);
            }
            for constraint in &mut constraints {
                written(&mut constraint.name);
                written(&mut constraint.definition);
            }
            let (bytes, tuples, index_bytes) = sizes.get(real).copied().unwrap_or((0, -1, 0));
            for (counter, column) in crate::core::rql::sequence_catalog::temporary_counters(database, real) {
                let Some(shown) = crate::core::rql::temp_views::shown_name(&counter) else { continue };
                // (A `CREATE TEMP SEQUENCE`'s that a default reads is no column's.)
                let kept = crate::core::rql::sequence_catalog::temporary_def(database, &counter);
                if kept.is_some() && !crate::core::rql::sequence_catalog::is_of_a_column(database.id, &counter) {
                    continue;
                }
                let Some(of) = columns.iter().find(|c| c.name.eq_ignore_ascii_case(&column)) else { continue };
                let (data_type, max) = match of.type_oid {
                    21 => ("smallint", i16::MAX as i64),
                    23 => ("integer", i32::MAX as i64),
                    _ => ("bigint", i64::MAX),
                };
                let oid = oid_of(&counter);
                self.owned_sequences.push((oid, oid_of(real), of.attnum, !of.identity.is_empty()));
                self.sequences.push(crate::core::rql::catalog_views::SequenceRow {
                    name: counter.clone(),
                    data_type: data_type.to_string(),
                    start: kept.as_ref().map_or(1, |def| def.start),
                    min: kept.as_ref().map_or(1, |def| def.min),
                    max: kept.as_ref().map_or(max, |def| def.max),
                    increment: kept.as_ref().map_or(1, |def| def.increment),
                    cycle: kept.as_ref().is_some_and(|def| def.cycle),
                    cache: kept.as_ref().map_or(1, |def| def.cache),
                    last: match &kept {
                        Some(def) => def.is_called.then_some(def.last_value),
                        None => crate::core::rql::sequence::current(database.id, &counter).filter(|v| *v > 0),
                    },
                    table: Some(real.clone()),
                });
                self.temporaries.push(temporary_sequence(oid, shown, owner));
                self.real_names.push((oid, counter));
            }
            self.real_names.push((oid_of(real), real.clone()));
            self.temporaries.push(Rel {
                oid: oid_of(real),
                name: name.clone(),
                kind: "r",
                owner,
                replica: replica_of(&schema, &columns),
                columns,
                indexes,
                constraints,
                bytes,
                index_bytes,
                tuples,
                partition_key: Vec::new(),
                options: Vec::new(),
                acl: aclitems(&self.acl, real, "arwdDxtm"),
                rls: crate::core::rql::policies::rls_state(&self.acl, real),
                search: Vec::new(),
                columnar: false,
                column_only: false,
            });
        }
    }

    fn index(&self, oid: i64) -> Option<(&Rel, &Index)> {
        self.listed()
            .find_map(|r| r.indexes.iter().find(|i| i.oid == oid).map(|i| (r, i)))
    }

    fn constraint(&self, oid: i64) -> Option<(&Rel, &Constraint)> {
        self.listed()
            .find_map(|r| r.constraints.iter().find(|c| c.oid == oid).map(|c| (r, c)))
    }

    /// Each domain's checks: the domain's name and oid, the check's name and
    /// its expression over `VALUE`.
    pub(crate) fn domain_checks(&self) -> impl Iterator<Item = (&str, i64, &str, &str)> {
        self.types.domains.iter().flat_map(|d| {
            let oid = crate::core::rql::user_types::oid_of(&d.name);
            d.checks.iter().map(move |(name, expression)| (d.name.as_str(), oid, name.as_str(), expression.as_str()))
        })
    }

    /// The checks and the `NOT NULL` of every domain: the domain, its oid, the
    /// constraint's name, and what a check asks.
    pub(crate) fn domain_constraints(&self) -> impl Iterator<Item = (&str, i64, String, Option<&str>)> {
        let not_null = self.types.domains.iter().filter(|d| d.not_null).map(|d| {
            let taken = |name: &str| d.checks.iter().any(|(check, _)| check.eq_ignore_ascii_case(name));
            let name = crate::core::rql::unique_key::choose_name(&d.name, "_not_null", taken).unwrap_or_else(|_| format!("{}_not_null", d.name));
            (d.name.as_str(), crate::core::rql::user_types::oid_of(&d.name), name, None)
        });
        self.domain_checks().map(|(domain, oid, name, expression)| (domain, oid, name.to_string(), Some(expression))).chain(not_null)
    }

    /// The check `expression` of a domain as `pg_get_expr` prints it, and as
    /// it does for a person to read.
    fn domain_check_printed(&self, domain: i64, expression: &str) -> (String, String) {
        let base = self.types.domains.iter().find(|d| crate::core::rql::user_types::oid_of(&d.name) == domain).map_or(0, |d| self.types.base_of(d).0);
        crate::core::rql::pg_spelling::domain_check(expression, base).unwrap_or_else(|| {
            let peeled = crate::core::rql::column_default::peel_enclosing_parens(expression);
            (in_own_parentheses(expression).to_string(), peeled.to_string())
        })
    }

    /// Whether a domain's check has been tested against the rows stored
    /// before it.
    pub(crate) fn domain_check_is_valid(&self, domain: &str, name: &str) -> bool {
        !self.types.domains.iter().any(|d| d.name == domain && d.not_valid.iter().any(|n| n == name))
    }

    /// Whether `information_schema` shows the viewer what only the owner of
    /// the object kept under `key` sees.
    fn owned_by_viewer(&self, key: &str) -> bool {
        self.viewer.as_deref().is_none_or(|who| crate::core::rql::privileges::owns(&self.acl, who, key))
    }

    /// Whether the viewer may call the routine, which is what lists it.
    fn callable_by_viewer(&self, key: &str) -> bool {
        self.viewer.as_deref().is_none_or(|who| crate::core::rql::privileges::may_execute(&self.acl, who, key))
    }

    /// Whether the viewer owns `table` or holds a privilege on it past
    /// SELECT: who `information_schema.triggers` lists its triggers to.
    fn writable_by_viewer(&self, table: &str) -> bool {
        self.viewer.as_deref().is_none_or(|who| {
            crate::core::rql::privileges::owns(&self.acl, who, table)
                || ["INSERT", "UPDATE", "DELETE", "TRUNCATE", "REFERENCES", "TRIGGER"]
                    .iter()
                    .any(|p| crate::core::rql::privileges::allows(&self.acl, who, table, p))
        })
    }

    /// `pg_attribute.attacl`: the grants on one column, as aclitems.
    pub fn column_acl(&self, table: &str, column: &str) -> Vec<String> {
        let mut out: Vec<((&str, &str), String)> = Vec::new();
        for a in self.acl.iter().filter(|a| a.relation == table) {
            let Some((privilege, on)) = a.privilege.split_once(':') else { continue };
            let Some(letter) = acl_letter(privilege).filter(|_| on == column) else { continue };
            let who = (a.grantee.as_str(), a.grantor.as_str());
            let at = out.iter().position(|(k, _)| *k == who).unwrap_or_else(|| {
                out.push((who, String::new()));
                out.len() - 1
            });
            out[at].1.push(letter);
            if a.grantable {
                out[at].1.push('*');
            }
        }
        out.into_iter()
            .map(|((grantee, grantor), letters)| {
                let grantee = if grantee == "public" { String::new() } else { acl_name(grantee) };
                format!("{grantee}={letters}/{}", acl_name(grantor))
            })
            .collect()
    }

    /// The relation an oid names, a table's or an index's.
    pub fn relation_name(&self, oid: i64) -> Option<String> {
        self.listed()
            .find(|r| r.oid == oid)
            .map(|r| r.name.clone())
            .or_else(|| self.index(oid).map(|(_, i)| i.name.clone()))
    }

    /// What was called `from`, and what is called after it, before a block
    /// that has not ended renamed it `to`: the type (`regclass`, `regtype`)
    /// and the oid of each, with its name as that type shows it.
    #[cfg(feature = "logical_replication")]
    pub(crate) fn names_before(&self, from: &str, to: &str) -> Vec<((&'static str, i64), String)> {
        use crate::core::rql::reg_casts::regclass_text;
        let mut out = names_of_table(from);
        let to_oid = oid_of(to);
        let Some(rel) = self.rels.iter().find(|r| r.oid == to_oid) else { return out };
        // `t_pkey` and `t_id_seq` follow the table.
        let followed = |name: &str| name.strip_prefix(&*rel.name).filter(|rest| rest.starts_with('_')).map(|rest| format!("{from}{rest}"));
        for index in &rel.indexes {
            for name in std::iter::once(index.name.clone()).chain(followed(&index.name)) {
                out.push((("regclass", index_oid(from, &name)), regclass_text(&name)));
            }
        }
        for name in self.sequences.iter().filter_map(|s| followed(&s.name)) {
            out.push((("regclass", oid_of(&name)), regclass_text(&name)));
        }
        out
    }

    /// The same of those of `tables` it does not list, which it was read
    /// without.
    #[cfg(feature = "logical_replication")]
    pub(crate) fn names_since(&self, tables: &[String]) -> Vec<((&'static str, i64), String)> {
        let listed: std::collections::HashSet<i64> = self.listed().map(|r| r.oid).collect();
        let since = |name: &&String| !crate::core::rql::catalog_views::is_internal(name) && !listed.contains(&oid_of(name));
        tables.iter().filter(since).flat_map(|name| names_of_table(name)).collect()
    }

    /// Each default ACL's oid, role, schema, kind of object and items.
    pub fn default_acl_rows(&self) -> impl Iterator<Item = (i64, i64, i64, &'static str, &[String])> + '_ {
        self.default_acls
            .iter()
            .enumerate()
            .map(|(i, (role, schema, kind, items))| (DEFAULT_ACL_OID_BASE + i as i64, *role, *schema, *kind, items.as_slice()))
    }

    pub fn role_name(&self, oid: i64) -> Option<String> {
        self.roles
            .iter()
            .find(|r| r.oid == oid)
            .map(|r| r.name.clone())
    }
}

/// The oids of the table `name`, of its row's type and of the array of that,
/// each with its name as `regclass` and `regtype` show it. None for one of
/// the engine's own.
#[cfg(feature = "logical_replication")]
fn names_of_table(name: &str) -> Vec<((&'static str, i64), String)> {
    use crate::core::rql::{reg_casts, user_types};
    if crate::core::rql::catalog_views::is_internal(name) {
        return Vec::new();
    }
    let (row, shown) = (user_types::oid_of(name), user_types::display_name(name));
    vec![
        (("regclass", oid_of(name)), reg_casts::regclass_text(name)),
        (("regtype", row + 1), format!("{shown}[]")),
        (("regtype", row), shown),
    ]
}

/// A publication's oid.
pub fn publication_oid(name: &str) -> i64 {
    oid_of(&format!("publication:{name}"))
}

/// The fixed oid of a PostgreSQL system catalogue that a row elsewhere
/// names as a class (`classid`, `classoid`, `refclassid`).
pub fn catalogue_relation_oid(name: &str) -> Option<i64> {
    Some(match name {
        "pg_class" => 1259,
        "pg_type" => 1247,
        "pg_attribute" => 1249,
        "pg_proc" => 1255,
        "pg_namespace" => 2615,
        "pg_constraint" => 2606,
        "pg_index" => 2610,
        "pg_database" => 1262,
        "pg_authid" => 1260,
        "pg_description" => 2609,
        "pg_depend" => 2608,
        "pg_trigger" => 2620,
        "pg_extension" => 3079,
        "pg_collation" => 3456,
        "pg_ts_config" => 3602,
        "pg_am" => 2601,
        "pg_attrdef" => 2604,
        "pg_rewrite" => 2618,
        "pg_language" => 2612,
        "pg_operator" => 2617,
        "pg_cast" => 2605,
        "pg_enum" => 3501,
        "pg_sequence" => 2224,
        "pg_policy" => 3256,
        "pg_publication" => 6104,
        "pg_tablespace" => 1213,
        "pg_default_acl" => 826,
        "pg_init_privs" => 3394,
        "pg_foreign_table" => 3118,
        "pg_event_trigger" => 3466,
        "pg_shdescription" => 2396,
        "pg_opclass" => 2616,
        "pg_opfamily" => 2753,
        "pg_conversion" => 2607,
        "pg_ts_parser" => 3601,
        "pg_ts_dict" => 3600,
        "pg_ts_template" => 3764,
        "pg_foreign_data_wrapper" => 2328,
        "pg_foreign_server" => 1417,
        "pg_statistic_ext" => 3381,
        "pg_transform" => 3576,
        "pg_subscription" => 6100,
        "pg_largeobject" => 2613,
        _ => return None,
    })
}

/// The oid `'name'::regclass` gives: a system catalogue's fixed oid, any
/// other relation's [`oid_of`].
pub fn regclass_oid(name: &str) -> i64 {
    catalogue_relation_oid(name).unwrap_or_else(|| oid_of(name))
}

pub fn oid_of(name: &str) -> i64 {
    // One oid for a name's two spellings: `'"a-b"'::regclass` is read
    // without knowing how the database holds it (`Database::keeps_name`).
    let name = crate::core::sql_scan::once_stored(name);
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    for byte in name.as_bytes() {
        hash ^= *byte as u64;
        hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
    }
    ((hash % 2_000_000_000) + 16_384) as i64
}

/// The names of every index the catalogue lists (`declared_indexes` asks,
/// before it takes a name).
pub(crate) async fn index_names(database: &Arc<Database>, tx: Option<crate::core::mvcc::transaction::TxId>) -> Option<Vec<String>> {
    let model = Box::pin(crate::core::rql::catalog_views::model_for(database, tx.unwrap_or(crate::core::mvcc::transaction::FROZEN_TX))).await.ok()?;
    Some(model.rels.iter().flat_map(|r| r.indexes.iter().map(|i| i.name.clone())).collect())
}

/// The oid of an index of `table`.
pub fn index_oid(table: &str, index: &str) -> i64 {
    oid_of(&format!("{table}.{index}"))
}

/// The oid of a constraint of `table` in `pg_constraint`.
pub(crate) fn constraint_oid(table: &str, name: &str) -> i64 {
    oid_of(&format!("{table}.{name}.con"))
}

/// The oid of a domain's check there. A domain may have a table's name.
pub(crate) fn domain_constraint_oid(domain: &str, name: &str) -> i64 {
    oid_of(&format!("{domain}.{name}.domcon"))
}

/// The oid of a trigger of `table` in `pg_trigger`.
pub(crate) fn trigger_oid(table: &str, name: &str) -> i64 {
    oid_of(&format!("{table}.{name}.trg"))
}

/// The oid of a policy of `table` in `pg_policy`: its own while it exists.
/// It was its place in the list, and another policy's CREATE moved it.
pub(crate) fn policy_oid(table: &str, name: &str) -> i64 {
    oid_of(&format!("{table}.{name}.pol"))
}

/// The oid of a routine in `pg_proc`, by its name and argument types.
pub(crate) fn routine_oid(name: &str, args: &[String]) -> i64 {
    oid_of(&format!("{name}({})", args.join(",")))
}

/// Whether a check is the one that keeps a column to its enum or domain
/// type: part of the column's type, which no catalogue lists.
pub(crate) fn is_type_check(name: &str) -> bool {
    name.starts_with(crate::core::rql::user_types::CONSTRAINT_PREFIX) || name.starts_with(crate::core::rql::domains::CONSTRAINT_PREFIX)
}

/// Every index a client can name, with its table, as `pg_class` lists them:
/// what `'i'::regclass` and `COMMENT ON INDEX i` look a name up in. Reads
/// schemas alone, no table's size.
pub(crate) async fn table_index_names(
    database: &Arc<Database>,
    tx: Option<crate::core::mvcc::transaction::TxId>,
) -> Vec<(String, String)> {
    let mut out: Vec<(String, String)> = Vec::new();
    for table in database.relation_names() {
        if crate::core::rql::catalog_views::is_internal(&table) {
            continue;
        }
        let listed = table_parts(database, &table).map(|(_, indexes, _)| indexes).unwrap_or_default().into_iter().map(|i| i.name);
        let defined = database
            .relation(&table)
            .and_then(|r| crate::core::rql::catalog_views::index_definitions(&table, &r).ok())
            .unwrap_or_default();
        for index in listed.chain(defined.into_iter().map(|(name, _)| name)) {
            if !out.iter().any(|(t, i)| *t == table && *i == index) {
                out.push((table.clone(), index));
            }
        }
    }
    for d in Box::pin(crate::core::rql::declared_indexes::load(database, tx)).await {
        out.push((d.table, d.name));
    }
    out
}

/// Each role's oid in `pg_roles` with its name.
pub(crate) async fn role_oids(database: &Arc<Database>) -> Vec<(i64, String)> {
    let acl = Box::pin(crate::core::rql::privileges::load_shared(database, None)).await.unwrap_or_default();
    roles(database, &acl).await.into_iter().map(|r| (r.oid, r.name)).collect()
}

/// `pg_type.typlen` of a built-in type.
fn type_len(oid: i64) -> i64 {
    match oid {
        16 | 18 => 1,
        21 => 2,
        23 | 26 | 700 | 1082 => 4,
        20 | 701 | 1083 | 1114 | 1184 => 8,
        1266 => 12,
        1186 | 2950 => 16,
        19 => 64,
        _ => -1,
    }
}

/// A column's type oid, modifier and storage length.
fn column_type(field: &SchemaField, schema: &TableSchema) -> (i64, i64, i64) {
    use crate::core::rql::type_modifier::TextTypmod;
    if crate::core::rql::json_map::shadow_for(&field.name, &schema.json_columns).is_some() {
        return (3802, -1, -1);
    }
    if let Some(oid) = crate::core::rql::type_modifier::catalogue_type_of(field) {
        return (i64::from(oid), -1, match oid { 18 => 1, 19 => 64, _ => 4 });
    }
    let ty = field.literal_type();
    let typmod = field.text_typmod();
    let (oid, modifier) = match (&ty, typmod) {
        (DbType::STRING | DbType::BPCHAR(_), Some(TextTypmod::Varchar(n))) => {
            (1043, if n > 0 { n as i64 + 4 } else { -1 })
        }
        (DbType::STRING | DbType::BPCHAR(_), Some(TextTypmod::Bpchar(n))) => {
            (1042, if n > 0 { n as i64 + 4 } else { -1 })
        }
        (DbType::BPCHAR(n), _) => (1042, if *n > 0 { *n as i64 + 4 } else { -1 }),
        (DbType::ARRAY, Some(TextTypmod::Element(code))) => (
            crate::core::rql::type_modifier::described_element(code)
                .map_or(1009, |c| DbType::ARRAYOF(c).pg_oid() as i64),
            -1,
        ),
        (DbType::DECIMAL, _) => {
            let declared = schema
                .type_modifiers
                .iter()
                .find(|m| !m.is_deleted && m.column == field.name);
            (
                1700,
                declared.map_or(-1, |m| {
                    ((i64::from(m.precision) << 16) | i64::from(m.scale)) + 4
                }),
            )
        }
        (
            DbType::DATETIME | DbType::TIMESTAMP | DbType::TIME | DbType::TIMETZ | DbType::INTERVAL,
            Some(TextTypmod::Precision(p)),
        ) => (ty.pg_oid() as i64, (p & crate::core::rql::type_modifier::PRECISION_DIGITS) as i64),
        (DbType::BIT | DbType::VARBIT, Some(TextTypmod::Bits(n))) => (ty.pg_oid() as i64, i64::from(n)),
        _ => (ty.pg_oid() as i64, -1),
    };
    let len = BUILTIN_TYPES
        .iter()
        .find(|b| b.0 == oid)
        .map_or(-1, |b| b.2);
    (oid, modifier, len)
}

/// A column's type oid and modifier, as `pg_attribute` gives them
/// (`atttypid`, `atttypmod`).
pub(crate) fn column_type_and_modifier(field: &SchemaField, schema: &TableSchema) -> (i64, i64) {
    let (oid, modifier, _) = column_type(field, schema);
    (oid, modifier)
}

/// A column's type oid, as `pg_attribute.atttypid` gives it.
pub(crate) fn column_type_oid(field: &SchemaField, schema: &TableSchema) -> i64 {
    column_type(field, schema).0
}

/// The oid of a collation a client made, or of PostgreSQL's own.
pub(crate) fn collation_oid(name: &str) -> i64 {
    if let Some((oid, _)) = COLLATIONS.iter().find(|(_, known)| *known == name) {
        return *oid;
    }
    crate::core::rql::user_types::oid_of(&format!("collation {name}"))
}

/// The oid of the role that owns the collation `name`.
pub(crate) fn collation_owner(model: &Model, name: &str) -> i64 {
    crate::core::rql::privileges::owner_of(&model.acl, &format!("@collation:{name}"))
        .and_then(|owner| model.roles.iter().find(|r| r.name == owner))
        .map_or(BOOTSTRAP_ROLE, |r| r.oid)
}

fn collation_of(type_oid: i64) -> i64 {
    if matches!(type_oid, 25 | 1042 | 1043) {
        100
    } else {
        0
    }
}

/// What [`column_origins`] reads of a column: its number, name and declared
/// type, as [`table_columns`] gives them.
#[derive(Debug, Clone, PartialEq)]
struct OriginColumn {
    attnum: i64,
    name: String,
    type_oid: i64,
    typmod: i64,
}

/// [`table_columns`]' numbering, names and types alone. Every
/// `RowDescription` of a SELECT reads them, and the rest of
/// `table_columns` (defaults, identity, generated expressions, a search
/// of every field for each one's NULL flag) was most of what describing a
/// point query cost.
fn origin_columns(schema: &TableSchema) -> Vec<OriginColumn> {
    use crate::core::rql::nullable;
    let mut fields: Vec<&SchemaField> = schema
        .fields
        .iter()
        .filter(|f| !f.is_deleted && !nullable::is_hidden(&f.name))
        .collect();
    fields.sort_by_key(|f| f.write_order);
    fields
        .iter()
        .enumerate()
        .map(|(i, field)| {
            let (type_oid, typmod, _) = column_type(field, schema);
            OriginColumn { attnum: i as i64 + 1, name: field.name.clone(), type_oid, typmod }
        })
        .collect()
}

fn table_columns(schema: &TableSchema) -> Vec<Column> {
    use crate::core::rql::nullable;
    let mut fields: Vec<&SchemaField> = schema
        .fields
        .iter()
        .filter(|f| !f.is_deleted && !nullable::is_hidden(&f.name))
        .collect();
    fields.sort_by_key(|f| f.write_order);
    fields
        .iter()
        .enumerate()
        .map(|(i, field)| {
            let (type_oid, typmod, len) = column_type(field, schema);
            let nullable = schema.fields.iter().any(|f| {
                !f.is_deleted
                    && f.name
                        .eq_ignore_ascii_case(&nullable::flag_column_name(&field.name))
            });
            let identity = match crate::core::rql::column_default::identity_of(
                &field.name,
                &schema.defaults,
            ) {
                Some(crate::core::rql::column_default::IdentityKind::Always) => "a",
                Some(_) => "d",
                None => "",
            };
            let generated =
                crate::core::rql::generated::shown_for(&field.name, &schema.generated);
            let default = if !identity.is_empty() {
                None
            } else {
                generated.as_deref().map(str::to_string).or_else(|| {
                    crate::core::rql::column_default::shown_for(&field.name, &schema.defaults)
                        .map(|d| d.into_owned())
                })
            };
            Column {
                attnum: i as i64 + 1,
                name: field.name.clone(),
                type_oid,
                typmod,
                len,
                not_null: !nullable,
                default,
                identity,
                generated: if generated.is_some() { "s" } else { "" },
                collation: collation_of(type_oid),
                compression: crate::core::compression::method_name(crate::core::compression::level_of(
                    &schema.compression,
                    field.write_order,
                ))
                .unwrap_or_default(),
            }
        })
        .collect()
}

/// Where a result column comes from: the relation's oid, the column's
/// number, its type and modifier, as a `RowDescription` names them.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct ColumnOrigin {
    pub table_oid: i32,
    pub attnum: i16,
    pub type_oid: i32,
    pub typmod: i32,
}

/// Each `RETURNING` item of `table`'s write `sql` that echoes a column, as
/// its type and modifier; `None` for an item that computes. As PostgreSQL
/// describes it: no table or column number (a write's targets are not marked
/// with their origin), but the column's own typmod, so `RETURNING price` over
/// a `numeric(10,2)` is described with its precision and scale, not -1, and
/// a client can read the value at that scale.
pub(crate) fn returning_origins(database: &Database, table: &str, sql: &str) -> Option<Vec<Option<ColumnOrigin>>> {
    let relation = database.relation(table)?;
    let schema = relation.schema();
    let sql = crate::core::rql::executor::returning_as_described(sql, database);
    let items = crate::core::rql::lexer_ir::returning_items(&sql, &schema.fields)?.ok()?;
    let columns = origin_columns(&schema);
    Some(
        items
            .iter()
            .map(|item| match item {
                crate::core::rql::lexer_ir::ReturningItem::Column(field) => {
                    columns.iter().find(|c| c.name.eq_ignore_ascii_case(&field.name)).map(|c| ColumnOrigin {
                        table_oid: 0,
                        attnum: 0,
                        type_oid: c.type_oid as i32,
                        typmod: c.typmod as i32,
                    })
                }
                crate::core::rql::lexer_ir::ReturningItem::Computed { .. } => None,
            })
            .collect(),
    )
}

/// The columns of table `name`, in order, each with its type's oid; `None`
/// for a relation that is no table here.
pub(crate) fn column_types(database: &Database, name: &str) -> Option<Vec<(String, i64)>> {
    let relation = database.relation(name)?;
    let schema = relation.schema();
    Some(origin_columns(&schema).into_iter().map(|c| (c.name, c.type_oid)).collect())
}

/// [`column_types`] with each type's modifier.
pub(crate) fn columns_with_modifiers(database: &Database, name: &str) -> Option<Vec<(String, i32, i32)>> {
    let relation = database.relation(name)?;
    let schema = relation.schema();
    Some(origin_columns(&schema).into_iter().map(|c| (c.name, c.type_oid as i32, c.typmod as i32)).collect())
}

/// Each result column of `sql`, a SELECT whose items are columns of the
/// tables it names (`*`, `t.*`, `col`, `t.col`, aliased or not), as the
/// table and column it reads; `None` for an item that computes. `None`
/// overall for a statement whose items cannot be read so (a UNION, a derived
/// table, a view or a relation this database has not).
pub(crate) fn column_origins(database: &Database, sql: &str) -> Option<Vec<Option<ColumnOrigin>>> {
    origins_over(sql, &|name| {
        let relation = database.relation(name)?;
        Some((oid_of(name), origin_columns(&relation.schema())))
    })
}

/// [`column_origins`] over the relations `columns_of` knows: a name's oid and
/// its columns.
///
/// The text may come as the client wrote it. A quoted name's spaces are
/// stood in for first, as the stored names have them (`sql_scan::
/// spaced_identifiers`): `"Mixed Case"` was read as a table `Mixed` with the
/// alias `Case`, and a grid over it was marked read-only. A leading `WITH`
/// is passed over when the statement after it names none of its relations.
fn origins_over(sql: &str, columns_of: &dyn Fn(&str) -> Option<(i64, Vec<OriginColumn>)>) -> Option<Vec<Option<ColumnOrigin>>> {
    use crate::core::rql::join::find_keyword;
    let spaced = crate::core::sql_scan::spaced_identifiers(sql);
    let sql = spaced.as_deref().unwrap_or(sql);
    let with = if sql.trim_start().get(..4).is_some_and(|w| w.eq_ignore_ascii_case("WITH")) {
        crate::core::rql::cte::split_with(sql).ok().flatten()
    } else {
        None
    };
    let (defined, sql) = match &with {
        Some((defs, body)) => (defs.as_slice(), body.as_str()),
        None => (&[][..], sql),
    };
    let sql = sql.trim().trim_end_matches(';').trim_end();
    if !sql.get(..6).is_some_and(|w| w.eq_ignore_ascii_case("SELECT")) || find_keyword(sql, "UNION", 0).is_some() {
        return None;
    }
    let from = find_keyword(sql, "FROM", 0)?;
    let list = sql[6..from].trim_start();
    let list = if list.get(..8).is_some_and(|w| w.eq_ignore_ascii_case("DISTINCT")) { &list[8..] } else { list };
    let rest = &sql[from + 4..];
    let end = ["WHERE", "GROUP", "HAVING", "ORDER", "LIMIT", "OFFSET", "FOR", "WINDOW", "INTERSECT", "EXCEPT"]
        .iter()
        .filter_map(|k| find_keyword(rest, k, 0))
        .min()
        .unwrap_or(rest.len());
    let from_text = rest[..end].trim();
    if from_text.contains('(') {
        return None;
    }
    let relations = crate::core::rql::join::parse_from_clause(from_text).ok()?;
    // Each relation's columns, numbered as `pg_attribute` numbers them.
    let mut tables: Vec<(String, i64, Vec<OriginColumn>)> = Vec::with_capacity(relations.len());
    for r in &relations {
        if defined.iter().any(|d| d.name.eq_ignore_ascii_case(&r.table)) {
            return None;
        }
        let (oid, columns) = columns_of(&r.table)?;
        tables.push((r.label.clone(), oid, columns));
    }
    let origin = |oid: i64, c: &OriginColumn| ColumnOrigin {
        table_oid: oid as i32,
        attnum: c.attnum as i16,
        type_oid: c.type_oid as i32,
        typmod: c.typmod as i32,
    };
    let unquote = |s: &str| {
        let s = s.trim();
        if s.starts_with('"') { s.trim_matches('"').to_string() } else { s.to_ascii_lowercase() }
    };
    let mut out = Vec::new();
    for item in crate::core::sql_scan::split_top_level(list, b',') {
        let (expr, _) = crate::core::rql::lexer_query::split_alias(item.trim());
        let expr = expr.trim();
        if expr == "*" {
            for (_, oid, columns) in &tables {
                out.extend(columns.iter().map(|c| Some(origin(*oid, c))));
            }
            continue;
        }
        let is_name = |s: &str| {
            let s = s.trim();
            !s.is_empty()
                && (s.starts_with('"') && s.ends_with('"') && s.len() >= 2
                    || s.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_') && !s.as_bytes()[0].is_ascii_digit())
        };
        let (qualifier, column) = match expr.split_once('.') {
            Some((q, c)) if is_name(q) && (c.trim() == "*" || is_name(c)) => (Some(unquote(q)), c.trim()),
            _ if is_name(expr) => (None, expr),
            _ => {
                out.push(None);
                continue;
            }
        };
        if column == "*" {
            let (_, oid, columns) = tables.iter().find(|(label, _, _)| Some(label.to_ascii_lowercase()) == qualifier.as_ref().map(|q| q.to_ascii_lowercase()))?;
            out.extend(columns.iter().map(|c| Some(origin(*oid, c))));
            continue;
        }
        let column = unquote(column);
        let found: Vec<ColumnOrigin> = tables
            .iter()
            .filter(|(label, _, _)| qualifier.as_ref().is_none_or(|q| label.eq_ignore_ascii_case(q)))
            .filter_map(|(_, oid, columns)| columns.iter().find(|c| c.name == column).map(|c| origin(*oid, c)))
            .collect();
        out.push(if found.len() == 1 { Some(found[0]) } else { None });
    }
    Some(out)
}

fn quote_ident(name: &str) -> String {
    // As PostgreSQL's `quote_ident`: quoted only where it must be.
    crate::core::rql::catalog_views::pg_ident(name)
}

/// The names of the columns `pairs` point at, `(table oid, attnum)` as a
/// `RowDescription` from [`column_origins`] names them, grouped by table in
/// the order the tables are first named: (table oid, table name, its
/// (attnum, column name)s). A pair naming no column of a table here is
/// left out, as an inner join with `pg_attribute` leaves it.
pub(crate) fn origin_names(database: &Database, pairs: &[(i64, i64)]) -> Vec<(i64, String, Vec<(i64, String)>)> {
    let mut out: Vec<(i64, String, Vec<(i64, String)>)> = Vec::new();
    let mut tables: Vec<(i64, String, Vec<Column>)> = Vec::new();
    for (oid, attnum) in pairs {
        if !tables.iter().any(|(o, _, _)| o == oid) {
            if let Some(name) = database.table_names().into_iter().find(|n| oid_of(n) == *oid)
                && let Some(relation) = database.relation(&name)
            {
                tables.push((*oid, name, table_columns(&relation.schema())));
            }
        }
        let Some((_, name, columns)) = tables.iter().find(|(o, _, _)| o == oid) else { continue };
        let Some(column) = columns.iter().find(|c| c.attnum == *attnum) else { continue };
        match out.iter_mut().find(|(o, _, _)| o == oid) {
            Some((_, _, named)) => {
                if !named.iter().any(|(n, _)| n == attnum) {
                    named.push((*attnum, column.name.clone()));
                }
            }
            None => out.push((*oid, name.clone(), vec![(*attnum, column.name.clone())])),
        }
    }
    out
}

fn action_code(
    a: &crate::core::rql::foreign_key::ReferentialAction,
) -> (&'static str, &'static str) {
    use crate::core::rql::foreign_key::ReferentialAction::*;
    match a {
        NoAction => ("a", ""),
        Restrict => ("r", "RESTRICT"),
        Cascade => ("c", "CASCADE"),
        SetNull => ("n", "SET NULL"),
        SetDefault => ("d", "SET DEFAULT"),
    }
}

/// The columns, indexes and constraints of the table `name`, as the
/// catalogues list them; `None` for a name that is no table here. What
/// `CREATE TABLE … (LIKE name …)` copies (`rql::create_like`).
pub(crate) fn table_parts(database: &Database, name: &str) -> Option<(Vec<Column>, Vec<Index>, Vec<Constraint>)> {
    let relation = database.relation(name)?;
    let schema = relation.schema();
    let columns = table_columns(&schema);
    let (indexes, constraints) =
        table_indexes(name, &schema, &columns, crate::core::rql::catalog_views::shared_declarations(&schema), true);
    Some((columns, indexes, constraints))
}

/// A table's indexes and constraints, from the declarations `pg_indexes`
/// lists (`shared` is `catalog_views::shared_declarations`).
fn table_indexes(
    name: &str,
    schema: &TableSchema,
    columns: &[Column],
    shared: Vec<(String, bool, Vec<u32>, Option<String>)>,
    ready: bool,
) -> (Vec<Index>, Vec<Constraint>) {
    use crate::core::rql::unique_key::pkey_name;
    let attnum_of_order = |wo: u32| {
        schema
            .fields
            .iter()
            .find(|f| !f.is_deleted && f.write_order as u32 == wo)
            .and_then(|f| match columns.iter().find(|c| c.name == f.name) {
                Some(c) => Some((c.attnum, c.name.clone())),
                // An expression of a unique index (`rql::expression_key`):
                // no attribute of the table, which PostgreSQL's `indkey`
                // writes as 0, and the expression is what a definition shows.
                None if crate::core::rql::expression_key::is_column(&f.name) => {
                    Some((0, crate::core::rql::expression_key::shown(&f.name, &schema.generated)))
                }
                // A key of a text that ignores case is kept on its companion:
                // it is a key of the column.
                None => {
                    let (base, _) = crate::core::rql::collation::companion_of(&f.name)?;
                    columns.iter().find(|c| c.name.eq_ignore_ascii_case(base)).map(|c| (c.attnum, c.name.clone()))
                }
            })
    };
    let pkey = crate::core::rql::unique_key::primary_key_of(schema).map_or_else(|| pkey_name(&schema.name), |key| key.name);
    let mut indexes = Vec::new();
    let mut constraints = Vec::new();
    for (index_name, unique, keys, predicate) in shared {
        if unique && crate::core::rql::collation::kept_for_primary_key(schema, &index_name) {
            continue;
        }
        let Some(resolved) = keys
            .iter()
            .map(|k| attnum_of_order(*k))
            .collect::<Option<Vec<_>>>()
        else {
            continue;
        };
        if indexes
            .iter()
            .any(|i: &Index| i.name.eq_ignore_ascii_case(&index_name))
        {
            continue;
        }
        let primary = unique && index_name == pkey;
        let method = schema
            .secondary_indexes
            .iter()
            .find(|d| !d.is_deleted && d.name.eq_ignore_ascii_case(&index_name))
            .map_or("btree", |d| d.method.name());
        let column_list = resolved
            .iter()
            .map(|(attnum, n)| if *attnum == 0 { crate::core::rql::expression_key::as_key(n) } else { quote_ident(n) })
            .collect::<Vec<_>>()
            .join(", ");
        let oid = index_oid(name, &index_name);
        let nulls_equal = unique && crate::core::rql::unique_key::nulls_equal_in(schema, &index_name);
        indexes.push(Index {
            included: Vec::new(),
            expression_types: Vec::new(),
            nulls_equal,
            oid,
            name: index_name.clone(),
            unique,
            primary,
            ready,
            keys: resolved.iter().map(|(a, _)| *a).collect(),
            method,
            definition: format!(
                "CREATE {}INDEX {} ON public.{} USING {} ({}){}{}",
                if unique { "UNIQUE " } else { "" },
                quote_ident(&index_name),
                quote_ident(name),
                method,
                column_list,
                if nulls_equal { " NULLS NOT DISTINCT" } else { "" },
                predicate
                    .as_ref()
                    .map(|p| format!(" WHERE {}", in_own_parentheses(p)))
                    .unwrap_or_default()
            ),
            predicate: predicate.as_deref().map(in_own_parentheses),
        });
        // A unique index under a predicate is an index, not a constraint, and
        // so is one `CREATE UNIQUE INDEX` made: PostgreSQL gives either no
        // `pg_constraint` row, and psql's `\d` lists it as `UNIQUE`, not
        // `UNIQUE CONSTRAINT`.
        let made_as_index = schema
            .unique_keys
            .iter()
            .any(|k| !k.is_deleted && k.from_index && k.name.eq_ignore_ascii_case(&index_name));
        if unique && predicate.is_none() && !made_as_index {
            let deferral = crate::core::rql::unique_key::deferral_of(schema, &index_name);
            constraints.push(Constraint {
                oid: constraint_oid(name, &index_name),
                name: index_name.clone(),
                contype: if primary { "p" } else { "u" },
                index: oid,
                keys: resolved.iter().map(|(a, _)| *a).collect(),
                foreign_table: 0,
                foreign_keys: Vec::new(),
                on_update: "a",
                on_delete: "a",
                match_type: " ",
                foreign_columns: Vec::new(),
                definition: format!(
                    "{} ({}){}",
                    match (primary, nulls_equal) {
                        (true, _) => "PRIMARY KEY",
                        (_, true) => "UNIQUE NULLS NOT DISTINCT",
                        _ => "UNIQUE",
                    },
                    column_list,
                    deferral.sql()
                ),
                expression: None,
                delete_columns: Vec::new(),
                deferral,
                operators: Vec::new(),
            });
        }
    }
    // An exclusion constraint has an index of its own, which finds no key.
    for key in schema.unique_keys.iter().filter(|k| !k.is_deleted) {
        let Some(exclusion) = &key.exclusion else { continue };
        let shown = |c: &str| crate::core::rql::exclusion::defined_column(c, &schema.generated);
        let fields: Option<Vec<&SchemaField>> =
            key.columns.iter().map(|c| schema.fields.iter().find(|f| !f.is_deleted && f.name.eq_ignore_ascii_case(c))).collect();
        let Some(fields) = fields else { continue };
        let Some(keys) =
            fields.iter().map(|f| attnum_of_order(f.write_order as u32).map(|(attnum, _)| attnum)).collect::<Option<Vec<i64>>>()
        else {
            continue;
        };
        let operator = |f: &SchemaField, text: &str| {
            let of = match column_type(f, schema).0 {
                _ if crate::core::pg_types::range_element(&f.literal_type()).is_some() => "anyrange".to_string(),
                1043 => "text".to_string(),
                oid => format_type(oid, None)?,
            };
            operator_oid(&format!("{text}({of},{of})"), true, &|_| false).ok()
        };
        let operators = fields.iter().zip(&exclusion.operators).map(|(f, op)| operator(f, op.text()).unwrap_or(0)).collect();
        let oid = index_oid(name, &key.name);
        indexes.push(Index {
            included: Vec::new(),
            expression_types: Vec::new(),
            nulls_equal: false,
            oid,
            name: key.name.clone(),
            unique: false,
            primary: false,
            ready,
            keys: keys.clone(),
            method: exclusion.method.name(),
            definition: crate::core::rql::exclusion::index_definition(key, name, shown).unwrap_or_default(),
            predicate: key.predicate_display(),
        });
        constraints.push(Constraint {
            oid: constraint_oid(name, &key.name),
            name: key.name.clone(),
            contype: "x",
            index: oid,
            keys,
            foreign_table: 0,
            foreign_keys: Vec::new(),
            on_update: "a",
            on_delete: "a",
            match_type: " ",
            foreign_columns: Vec::new(),
            definition: crate::core::rql::exclusion::definition(key, shown).unwrap_or_default(),
            expression: None,
            delete_columns: Vec::new(),
            deferral: key.deferral,
            operators,
        });
    }
    // GIN indexes over one document column.
    for decl in schema
        .secondary_indexes
        .iter()
        .filter(|d| !d.is_deleted && (d.method.opclass().is_some() || d.method.is_trgm() || d.method.is_ann()))
    {
        let Some(resolved) = decl
            .columns
            .iter()
            .map(|k| attnum_of_order(*k))
            .collect::<Option<Vec<_>>>()
        else {
            continue;
        };
        let class = match (decl.method.opclass(), decl.method) {
            (Some(crate::core::jsonb::GinOpclass::PathOps), _) => " jsonb_path_ops".to_string(),
            (None, _) if decl.method.is_trgm() => " gin_trgm_ops".to_string(),
            (None, crate::core::index::decl::Method::Ann { metric }) => format!(" {}", metric.opclass()),
            _ => String::new(),
        };
        indexes.push(Index {
            included: Vec::new(),
            expression_types: Vec::new(),
            nulls_equal: false,
            oid: index_oid(name, &decl.name),
            name: decl.name.clone(),
            unique: false,
            primary: false,
            ready,
            keys: resolved.iter().map(|(a, _)| *a).collect(),
            method: decl.method.name(),
            definition: format!(
                "CREATE INDEX {} ON public.{} USING {} ({}{})",
                quote_ident(&decl.name),
                quote_ident(name),
                decl.method.name(),
                resolved
                    .iter()
                    .map(|(_, n)| quote_ident(n))
                    .collect::<Vec<_>>()
                    .join(", "),
                class
            ),
            predicate: None,
        });
    }
    constraints.extend(schema.foreign_keys.iter().filter(|f| !f.is_deleted).map(|fk| foreign_constraint(name, fk, columns)));
    for check in schema.checks.iter().filter(|c| !c.is_deleted) {
        // As its client wrote it, a call of a function a call of it.
        let written = check.shown();
        constraints.push(Constraint {
            oid: constraint_oid(name, &check.name),
            name: check.name.clone(),
            contype: "c",
            index: 0,
            keys: columns_read(&written, columns),
            foreign_table: 0,
            foreign_keys: Vec::new(),
            on_update: "a",
            on_delete: "a",
            match_type: " ",
            foreign_columns: Vec::new(),
            definition: format!("CHECK ({}){}", in_own_parentheses(&written), if check.not_valid { " NOT VALID" } else { "" }),
            expression: Some(in_own_parentheses(&written)),
            delete_columns: Vec::new(),
            deferral: Default::default(),
            operators: Vec::new(),
        });
    }
    let not_null: Vec<&Column> = columns.iter().filter(|c| c.not_null).collect();
    let names = crate::core::rql::not_null_names::names(schema, name, &not_null.iter().map(|c| c.name.as_str()).collect::<Vec<_>>());
    for (column, constraint) in not_null.into_iter().zip(names) {
        constraints.push(Constraint {
            oid: constraint_oid(name, &constraint),
            name: constraint,
            contype: "n",
            index: 0,
            keys: vec![column.attnum],
            foreign_table: 0,
            foreign_keys: Vec::new(),
            on_update: "a",
            on_delete: "a",
            match_type: " ",
            foreign_columns: Vec::new(),
            definition: format!("NOT NULL {}", quote_ident(&column.name)),
            expression: None,
            delete_columns: Vec::new(),
            deferral: Default::default(),
            operators: Vec::new(),
        });
    }
    (indexes, constraints)
}

/// The row of the foreign key `fk` of `table`, which has `columns`.
fn foreign_constraint(table: &str, fk: &crate::core::rql::foreign_key::ForeignKey, columns: &[Column]) -> Constraint {
    let shown = |column: &String| {
        crate::core::rql::collation::companion_of(column).map_or_else(|| column.clone(), |(base, _)| base.to_string())
    };
    let attnum_of = |column: &str| columns.iter().find(|c| c.name.eq_ignore_ascii_case(column)).map(|c| c.attnum);
    let (on_update, update_text) = action_code(&fk.on_update);
    let (on_delete, delete_text) = action_code(&fk.on_delete);
    let list = |columns: &[String]| columns.iter().map(|c| quote_ident(&shown(c))).collect::<Vec<_>>().join(", ");
    // PostgreSQL's `pg_get_constraintdef`: `FOREIGN KEY (a, b)
    // REFERENCES p(x, y) [MATCH FULL] [ON UPDATE …] [ON DELETE … [(cols)]]`.
    let mut definition = format!(
        "FOREIGN KEY ({}) REFERENCES {}({})",
        list(&fk.columns),
        quote_ident(&fk.parent_table),
        list(&fk.parent_columns)
    );
    if fk.match_full {
        definition.push_str(" MATCH FULL");
    }
    if !update_text.is_empty() {
        definition.push_str(&format!(" ON UPDATE {update_text}"));
    }
    if !delete_text.is_empty() {
        definition.push_str(&format!(" ON DELETE {delete_text}"));
        if !fk.on_delete_columns.is_empty() {
            definition.push_str(&format!(" ({})", list(&fk.on_delete_columns)));
        }
    }
    definition.push_str(fk.deferral.sql());
    if fk.not_valid {
        definition.push_str(" NOT VALID");
    }
    Constraint {
        oid: constraint_oid(table, &fk.name),
        name: fk.name.clone(),
        contype: "f",
        index: 0,
        // In key order, as `conkey` lists them; a column that is not
        // there leaves the whole list out rather than a part of it.
        keys: fk.columns.iter().map(|c| attnum_of(&shown(c))).collect::<Option<Vec<i64>>>().unwrap_or_default(),
        foreign_table: oid_of(&fk.parent_table),
        // The parent's attnums are resolved when the model is complete.
        foreign_keys: Vec::new(),
        on_update,
        on_delete,
        match_type: if fk.match_full { "f" } else { "s" },
        foreign_columns: fk.parent_columns.iter().map(shown).collect(),
        definition,
        expression: None,
        delete_columns: fk.on_delete_columns.iter().filter_map(|c| attnum_of(&shown(c))).collect(),
        deferral: fk.deferral,
        operators: Vec::new(),
    }
}

/// The row of the constraint `name` of `table` that is not enforced
/// (`rql::unenforced`), by its definition; `None` for one it cannot read, or
/// over a column that is gone.
fn unenforced_constraint(table: &str, name: &str, definition: &str, columns: &[Column]) -> Option<Constraint> {
    let body = definition.strip_suffix(crate::core::rql::unenforced::MARK)?;
    let mut row = match body.strip_prefix("CHECK ") {
        None => {
            let fk = crate::core::rql::foreign_key::parse_clause(body, table, Some(name.to_string()), None).ok()?;
            Some(foreign_constraint(table, &fk, columns)).filter(|c| !c.keys.is_empty())?
        }
        Some(checked) => {
            let checked = checked.trim_start();
            let close = crate::core::sql_scan::matching_close(checked, 0)?;
            let expression = in_own_parentheses(&checked[1..close]);
            Constraint {
                oid: constraint_oid(table, name),
                name: name.to_string(),
                contype: "c",
                index: 0,
                keys: columns_read(&expression, columns),
                foreign_table: 0,
                foreign_keys: Vec::new(),
                on_update: "a",
                on_delete: "a",
                match_type: " ",
                foreign_columns: Vec::new(),
                definition: String::new(),
                expression: Some(expression),
                delete_columns: Vec::new(),
                deferral: Default::default(),
                operators: Vec::new(),
            }
        }
    };
    row.definition = definition.to_string();
    Some(row)
}

/// The columns a check's expression names, by number: its `conkey`.
fn columns_read(expression: &str, columns: &[Column]) -> Vec<i64> {
    use crate::core::sql_scan::{is_identifier_byte, quoted_end, skip_quoted};
    let bytes = expression.as_bytes();
    let mut out: Vec<i64> = Vec::new();
    let mut i = 0usize;
    while i < bytes.len() {
        let start = i;
        let word = if bytes[i] == b'"' {
            i = quoted_end(bytes, i, b'"').max(i + 1).min(bytes.len());
            crate::core::rql::user_types::fold(&expression[start..i])
        } else if let Some(end) = skip_quoted(bytes, i) {
            i = end.max(i + 1);
            continue;
        } else if is_identifier_byte(bytes[i]) {
            while i < bytes.len() && is_identifier_byte(bytes[i]) {
                i += 1;
            }
            expression[start..i].to_ascii_lowercase()
        } else {
            i += 1;
            continue;
        };
        if let Some(c) = columns.iter().find(|c| c.name.eq_ignore_ascii_case(&word))
            && !out.contains(&c.attnum)
        {
            out.push(c.attnum);
        }
    }
    out
}

/// The input a model is built from: what `catalog_views::build` has already
/// gathered for the statement.
pub(crate) struct Gathered {
    pub tables: Vec<String>,
    pub views: Vec<crate::core::rql::views::ViewDef>,
    pub sequences: Vec<crate::core::rql::catalog_views::SequenceRow>,
}

/// Builds the model of `database` as `tx` sees it.
pub(crate) async fn build_model(
    database: &Arc<Database>,
    tx: Option<crate::core::mvcc::transaction::TxId>,
    gathered: Gathered,
    shared: &(dyn Fn(&TableSchema) -> Vec<(String, bool, Vec<u32>, Option<String>)> + Sync),
    ready_of: &(dyn Fn(&Relation) -> bool + Sync),
    sizes: &HashMap<String, (i64, i64, i64)>,
) -> Model {
    let mut acl = if crate::core::rql::privileges::has_any(database) {
        crate::core::rql::privileges::load(database, tx)
            .await
            .unwrap_or_default()
    } else {
        Vec::new()
    };
    // A column's sequence is listed as its table's owner's, as PostgreSQL's
    // is: the ACL has no owner for it.
    let of_columns: Vec<crate::core::rql::privileges::AclRow> = gathered
        .sequences
        .iter()
        .filter_map(|s| {
            let owner = crate::core::rql::privileges::owner_of(&acl, s.table.as_deref()?)?;
            crate::core::rql::privileges::owner_of(&acl, &s.name).is_none().then(|| crate::core::rql::privileges::AclRow {
                relation: s.name.clone(),
                grantee: owner.to_string(),
                privilege: "OWNER".to_string(),
                grantor: owner.to_string(),
                grantable: false,
            })
        })
        .collect();
    acl.extend(of_columns);
    let roles = roles(database, &acl).await;
    let database_config = acl
        .iter()
        .filter(|a| a.relation == crate::auth::ROLE_ATTR_RELATION && a.grantee == crate::auth::DATABASE_SETTINGS)
        .filter_map(|a| a.privilege.strip_prefix("SET:").map(|p| format!("{}={}", crate::auth::setting_shown(p), a.grantor)))
        .collect();
    let owner = |relation: &str| {
        crate::core::rql::privileges::owner_of(&acl, relation)
            .and_then(|o| roles.iter().find(|r| r.name == o).map(|r| r.oid))
            .unwrap_or(BOOTSTRAP_ROLE)
    };
    let types = UserTypes::load(database, tx).await;
    let view_columns = Box::pin(view_columns(database, &gathered.views, &types)).await;
    let mut rels: Vec<Rel> = Vec::new();
    let materialized: Vec<&str> = gathered
        .views
        .iter()
        .filter(|v| v.kind == crate::core::rql::views::ViewKind::Materialized)
        .map(|v| v.name.as_str())
        .collect();
    // Not the role catalogue: a system catalogue, as `pg_authid` is to
    // PostgreSQL, which no client statement may read whole
    // (`privileges::catalog_refusal`). Listed here, `pg_dump` dumped it with
    // a `COPY` that the guard refuses, and every dump failed.
    for name in gathered
        .tables
        .iter()
        .map(String::as_str)
        .filter(|name| *name != crate::auth::ROLE_TABLE)
        .chain(materialized.iter().copied())
    {
        let Some(relation) = database.relation(name) else {
            continue;
        };
        let schema = relation.schema();
        let mut columns = typed_columns(&schema, &types);
        for (_, column, collation) in types.collated.iter().filter(|(table, ..)| table == name) {
            if let Some(c) = columns.iter_mut().find(|c| c.name == *column) {
                c.collation = collation_oid(collation);
            }
        }
        if let Some(view) = gathered.views.iter().find(|v| materialized.contains(&name) && v.name == name) {
            objects::settle_materialized(database, view, &gathered.views, &view_columns, &types, &mut columns);
        }
        let ready = ready_of(&relation);
        let (mut indexes, mut constraints) = table_indexes(name, &schema, &columns, shared(&schema), ready);
        constraints.retain(|c| c.contype != "c" || !is_type_check(&c.name));
        if materialized.contains(&name) {
            constraints.retain(|c| c.contype != "n");
        }
        // Those keyed by no column of the table, a text search's document or
        // a path of a JSON one: `pg_indexes` listed them and `pg_class` not.
        for (index_name, definition) in crate::core::rql::catalog_views::index_definitions(name, &relation).unwrap_or_default() {
            if indexes.iter().any(|i| i.name.eq_ignore_ascii_case(&index_name)) {
                continue;
            }
            let method = ["hash", "gin", "hnsw"].into_iter().find(|m| definition.contains(&format!(" USING {m} (")));
            indexes.push(Index {
                included: Vec::new(),
                expression_types: Vec::new(),
                nulls_equal: false,
                oid: index_oid(name, &index_name),
                name: index_name,
                unique: false,
                primary: false,
                ready,
                keys: vec![0],
                method: method.unwrap_or("btree"),
                definition,
                predicate: None,
            });
        }
        let (bytes, tuples, index_bytes) = sizes.get(name).copied().unwrap_or((0, 0, 0));
        // A partitioned table is PostgreSQL's partitioned parent, relkind
        // 'p' with its `pg_partitioned_table` row. Its partitions are not
        // relations a client can name, so nothing lists them as children
        // (`pg_inherits` stays empty).
        let partition_key: Vec<i64> = match &relation {
            Relation::Partitioned(pt) => pt
                .key_columns()
                .unwrap_or_default()
                .iter()
                .filter_map(|k| columns.iter().find(|c| c.name.eq_ignore_ascii_case(k)).map(|c| c.attnum))
                .collect(),
            Relation::Plain(_) => Vec::new(),
        };
        rels.push(Rel {
            acl: Vec::new(),
            rls: (false, false),
            replica: replica_of(&schema, &columns),
            search: search_columns(database.id, name, &schema),
            columnar: schema.special.is_columnar(),
            column_only: schema.special.is_column_only(),
            oid: oid_of(name),
            name: name.to_string(),
            kind: if materialized.contains(&name) {
                "m"
            } else if matches!(relation, Relation::Partitioned(_)) {
                "p"
            } else {
                "r"
            },
            partition_key,
            options: crate::core::compression::method_name(schema.compression.row.as_ref().map(|c| c.level))
                .map(|m| vec![format!("row_compression={m}")])
                .unwrap_or_default(),
            owner: owner(name),
            columns,
            indexes,
            constraints,
            bytes,
            index_bytes,
            tuples,
        });
    }
    // (One whose referenced table was dropped went with it.)
    let there: Vec<i64> = rels.iter().map(|r| r.oid).collect();
    let mut unenforced_of_temporaries = Vec::new();
    for (table, kept) in Box::pin(crate::core::rql::unenforced::load(database, tx)).await {
        let Some(rel) = rels.iter_mut().find(|r| r.name == table) else {
            if table.starts_with(crate::core::rql::cte::SESSION_TABLE_PREFIX) {
                unenforced_of_temporaries.push((table, kept.name, kept.definition));
            }
            continue;
        };
        let row = unenforced_constraint(&table, &kept.name, &kept.definition, &rel.columns);
        rel.constraints.extend(row.filter(|c| c.contype != "f" || there.contains(&c.foreign_table)));
    }
    // A foreign key's referenced column, by the parent's numbering.
    let parents: HashMap<i64, Vec<(String, i64)>> = rels
        .iter()
        .map(|r| {
            (
                r.oid,
                r.columns
                    .iter()
                    .map(|c| (c.name.clone(), c.attnum))
                    .collect(),
            )
        })
        .collect();
    for rel in rels.iter_mut() {
        for con in rel.constraints.iter_mut().filter(|c| c.contype == "f") {
            let Some(columns) = parents.get(&con.foreign_table) else {
                continue;
            };
            // In key order, `confkey` index for index with `conkey`.
            con.foreign_keys = con
                .foreign_columns
                .iter()
                .map(|wanted| columns.iter().find(|(n, _)| n.eq_ignore_ascii_case(wanted)).map(|(_, a)| *a))
                .collect::<Option<Vec<i64>>>()
                .unwrap_or_default();
        }
    }
    // A foreign key's `conindid`: the parent's unique index over exactly the
    // referenced columns, the primary key first, as PostgreSQL records the
    // index the key depends on. It was 0, and pgjdbc's getImportedKeys joins
    // `pkic.oid = con.conindid`, so every JDBC schema tool (Liquibase,
    // Flyway, Hibernate validate) saw no foreign keys at all.
    let unique_indexes: HashMap<i64, Vec<(Vec<i64>, i64, bool)>> = rels
        .iter()
        .map(|r| {
            (
                r.oid,
                r.indexes
                    .iter()
                    .filter(|i| i.unique || i.primary)
                    .map(|i| {
                        let mut keys = i.keys.clone();
                        keys.sort_unstable();
                        (keys, i.oid, i.primary)
                    })
                    .collect(),
            )
        })
        .collect();
    for rel in rels.iter_mut() {
        for con in rel.constraints.iter_mut().filter(|c| c.contype == "f" && c.index == 0) {
            let mut wanted = con.foreign_keys.clone();
            wanted.sort_unstable();
            if wanted.is_empty() {
                continue;
            }
            if let Some(candidates) = unique_indexes.get(&con.foreign_table) {
                con.index = candidates
                    .iter()
                    .filter(|(keys, _, _)| *keys == wanted)
                    .max_by_key(|(_, _, primary)| *primary)
                    .map(|(_, oid, _)| *oid)
                    .unwrap_or(0);
            }
        }
    }
    for view in gathered
        .views
        .iter()
        .filter(|v| v.kind != crate::core::rql::views::ViewKind::Materialized)
    {
        let columns = view_columns.iter().find(|(n, _)| *n == view.name).map(|(_, c)| c.clone()).unwrap_or_default();
        rels.push(Rel {
            acl: Vec::new(),
            rls: (false, false),
            // (A materialized view has the default: pg_dump writes a statement
            // for any other, which no view takes.)
            replica: (if view.rollup.is_some() { "d" } else { "n" }, Vec::new(), String::new()),
            search: Vec::new(),
            columnar: false,
            column_only: false,
            oid: oid_of(&view.name),
            name: view.name.clone(),
            kind: if view.rollup.is_some() { "m" } else { "v" },
            partition_key: Vec::new(),
            options: match &view.rollup {
                Some(r) => std::iter::once("refresh=continuous".to_string())
                    .chain(r.every.iter().map(|e| format!("refresh_every={e}")))
                    .collect(),
                None => {
                    let settings = &view.settings;
                    let mut options = Vec::new();
                    options.extend(settings.barrier.then(|| "security_barrier=true".to_string()));
                    options.extend(view.invoker.then(|| "security_invoker=true".to_string()));
                    options.extend(settings.check.map(|c| format!("check_option={}", c.word())));
                    options
                }
            },
            owner: owner(&view.name),
            columns,
            indexes: Vec::new(),
            constraints: Vec::new(),
            bytes: 0,
            index_bytes: 0,
            tuples: 0,
        });
    }
    for name in gathered.sequences.iter().map(|s| &s.name) {
        rels.push(Rel {
            search: Vec::new(),
            columnar: false,
            column_only: false,
            oid: oid_of(name),
            name: name.clone(),
            kind: "S",
            partition_key: Vec::new(),
            options: Vec::new(),
            acl: Vec::new(),
            rls: (false, false),
            replica: ("n", Vec::new(), String::new()),
            owner: owner(name),
            columns: Vec::new(),
            indexes: Vec::new(),
            constraints: Vec::new(),
            bytes: 0,
            index_bytes: 0,
            tuples: 1,
        });
    }
    let procs = Box::pin(objects::procs(database, tx, &types, &acl, &roles)).await;
    let triggers = Box::pin(crate::core::rql::triggers::load(database, None, tx)).await.unwrap_or_default();
    // Boxed: inline, the model future grew past what the Send check of a
    // caller that spawns it can follow.
    let policies = Box::pin(crate::core::rql::policies::load(database, None, tx)).await.unwrap_or_default();
    // Grouped once, so each relation reads its own rows and not the whole
    // ACL (`aclitems` needs only those: the owner's row has the same key).
    let mut by_relation: HashMap<&str, Vec<crate::core::rql::privileges::AclRow>> = HashMap::new();
    for a in &acl {
        by_relation.entry(a.relation.as_str()).or_default().push(a.clone());
    }
    for rel in &mut rels {
        if let Some(rows) = by_relation.get(rel.name.as_str()) {
            rel.acl = aclitems(rows, &rel.name, if rel.kind == "S" { "rwU" } else { "arwdDxtm" });
            rel.rls = crate::core::rql::policies::rls_state(rows, &rel.name);
        }
    }
    // An analytics table's settings, after its row compression.
    for (name, settings) in Box::pin(crate::core::rql::declared_partitions::analytics_settings(database, tx)).await {
        if let Some(rel) = rels.iter_mut().find(|r| r.name.eq_ignore_ascii_case(&name)) {
            rel.options.extend(settings);
        }
    }
    let memberships = memberships(&acl, &roles);
    let grants = grants(&acl, &rels);
    let column_grants = column_grants(&acl, &rels, &grants);
    let default_acls = default_acls(&acl, &roles);
    // Partial and expression indexes accepted without being built
    // (`declared_indexes`), each with its relation.
    let declared = Box::pin(crate::core::rql::declared_indexes::load(database, tx)).await;
    for d in declared {
        let Some(rel) = rels.iter_mut().find(|r| r.name == d.table) else { continue };
        let keys: Vec<i64> = crate::core::rql::join::split_top_level_commas(&d.items)
            .iter()
            .map(|item| {
                // (A quoted name may hold a space.)
                let item = item.trim();
                let word = match item.strip_prefix('"') {
                    Some(quoted) => quoted.split('"').next().unwrap_or(""),
                    None => item.split_whitespace().next().unwrap_or(""),
                };
                let is = |c: &&Column| crate::core::sql_scan::shown_spaces(&c.name).eq_ignore_ascii_case(word);
                rel.columns.iter().find(|c| c.name == word).or_else(|| rel.columns.iter().find(is)).map_or(0, |c| c.attnum)
            })
            .collect();
        rel.indexes.push(Index {
            included: Vec::new(),
            expression_types: Vec::new(),
            nulls_equal: false,
            oid: index_oid(&d.table, &d.name),
            name: d.name.clone(),
            unique: false,
            primary: false,
            ready: true,
            keys,
            method: "btree",
            definition: format!(
                "CREATE INDEX {} ON public.{} USING btree ({}){}",
                quote_ident(&d.name),
                quote_ident(&d.table),
                d.items,
                d.predicate.as_ref().map(|p| format!(" WHERE {}", in_own_parentheses(p))).unwrap_or_default()
            ),
            predicate: d.predicate.as_deref().map(in_own_parentheses),
        });
    }
    for form in Box::pin(crate::core::rql::index_forms::load(database, tx)).await {
        let Some(rel) = rels.iter_mut().find(|r| r.name == form.table) else { continue };
        let columns = &rel.columns;
        let Some(index) = rel.indexes.iter_mut().find(|i| i.name == form.name) else { continue };
        let has = |column: &str| columns.iter().any(|c| c.name == column);
        index.definition = form.applied(&index.definition, &has);
        index.included = form.included.iter().filter_map(|name| columns.iter().find(|c| c.name == *name).map(|c| c.attnum)).collect();
        if let (Some(kept), Some(written)) = (&mut index.predicate, &form.predicate) {
            *kept = in_own_parentheses(written);
        }
        let of_it = |c: &&mut Constraint| c.index == index.oid && matches!(c.contype, "p" | "u" | "x");
        if let Some(constraint) = rel.constraints.iter_mut().find(of_it) {
            constraint.definition = form.applied(&constraint.definition, &has);
        }
    }
    for rel in rels.iter_mut() {
        if !rel.indexes.iter().any(|i| i.keys.contains(&0)) {
            continue;
        }
        let fields = database.schema_view(&rel.name).map(|v| v.schema().fields.clone()).unwrap_or_default();
        for index in rel.indexes.iter_mut() {
            index.expression_types = (0..index.keys.len())
                .filter(|at| index.keys[*at] == 0)
                .map(|at| expression_type(expression_of(&index.definition, at).as_deref().unwrap_or_default(), &fields, &procs))
                .collect();
        }
    }
    for rel in rels.iter_mut() {
        crate::core::rql::pg_spelling::print_conditions(&rel.columns, &mut rel.constraints, &mut rel.indexes);
    }
    let owned_sequences = {
        use crate::core::rql::sequence_catalog;
        let column_of = |table: &str, column: &str| -> Option<(i64, i64, bool)> {
            let table = table.rsplit('.').next().unwrap_or(table).trim_matches('"');
            let rel = rels.iter().find(|r| r.name.eq_ignore_ascii_case(table))?;
            let col = rel.columns.iter().find(|c| c.name.eq_ignore_ascii_case(column))?;
            Some((rel.oid, col.attnum, !col.identity.is_empty()))
        };
        let explicit = Box::pin(sequence_catalog::load(database, None, tx)).await.unwrap_or_default();
        let mut out: Vec<(i64, i64, i64, bool)> = Vec::new();
        for def in &explicit {
            if let Some((table, column)) = def.owned_by.rsplit_once('.')
                && let Some((rel, attnum, identity)) = column_of(table, column)
            {
                out.push((oid_of(&def.name), rel, attnum, identity));
            }
        }
        for (sequence, table, column) in sequence_catalog::owned_sequences(database) {
            if explicit.iter().any(|d| d.name == sequence) {
                continue;
            }
            if let Some((rel, attnum, identity)) = column_of(&table, &column) {
                out.push((oid_of(&sequence), rel, attnum, identity));
            }
        }
        out.sort_unstable();
        out.dedup();
        out
    };
    let comments = Box::pin(crate::core::rql::comments::load(database, tx)).await;
    let descriptions = crate::core::rql::comments::description_rows(database, &comments);
    let role_names: Vec<(i64, String)> = roles.iter().map(|r| (r.oid, r.name.clone())).collect();
    let shared_descriptions = crate::core::rql::comments::shared_description_rows(&comments, &role_names);
    let publications = Box::pin(crate::core::rql::publications::load(database, tx)).await.unwrap_or_default();
    let public_schema = {
        let (owner, items) = crate::core::rql::privileges::public_schema_acl(&acl);
        let oid = roles.iter().find(|r| r.name == owner).map_or(DATABASE_OWNER_ROLE, |r| r.oid);
        (oid, items)
    };
    Model {
        database: database.name.clone(),
        rels,
        temporaries: Vec::new(),
        real_names: Vec::new(),
        unenforced_of_temporaries,
        roles,
        database_config,
        memberships,
        grants,
        column_grants,
        default_acls,
        policies,
        procs,
        types,
        triggers,
        view_reads: gathered.views.iter().map(|v| (v.name.clone(), v.deps.clone())).collect(),
        sequences: gathered.sequences,
        descriptions,
        shared_descriptions,
        viewer: crate::core::cancel::reader().filter(|v| !v.superuser).map(|v| v.user),
        acl,
        publications,
        public_schema,
        owned_sequences,
        writable: Default::default(),
        functions_needed: Default::default(),
        operators_needed: Default::default(),
    }
}

/// PostgreSQL's letter for a privilege in an aclitem.
fn acl_letter(privilege: &str) -> Option<char> {
    Some(match privilege {
        "SELECT" => 'r',
        "INSERT" => 'a',
        "UPDATE" => 'w',
        "DELETE" => 'd',
        "TRUNCATE" => 'D',
        "REFERENCES" => 'x',
        "TRIGGER" => 't',
        "MAINTAIN" => 'm',
        "EXECUTE" => 'X',
        "USAGE" => 'U',
        "CREATE" => 'C',
        "CONNECT" => 'c',
        "TEMPORARY" | "TEMP" => 'T',
        _ => return None,
    })
}

/// The aclitems of the object kept under `key`, as PostgreSQL prints them
/// (`grantee=privs/grantor`, `*` after a privilege held with its grant
/// option, an empty grantee for PUBLIC), the owner's own item first. Empty
/// while no one but the owner holds anything and it was granted nothing
/// itself, which is NULL there too.
/// `all`: the letters of what the object's kind takes.
pub(crate) fn aclitems(acl: &[crate::core::rql::privileges::AclRow], key: &str, all: &str) -> Vec<String> {
    let owner = crate::core::rql::privileges::owner_of(acl, key).unwrap_or("postgres");
    // What the owner was granted besides is in its own item already.
    let mut grants: Vec<&crate::core::rql::privileges::AclRow> =
        acl.iter().filter(|a| a.relation == key && a.grantee != owner && acl_letter(&a.privilege).is_some()).collect();
    // The letters of an item stand in PostgreSQL's order, not the grants'.
    let place = |a: &crate::core::rql::privileges::AclRow| acl_letter(&a.privilege).and_then(|c| "arwdDxtXUCcTm".find(c));
    let mut whom: Vec<(&str, &str)> = Vec::new();
    for g in &grants {
        let who = (g.grantee.as_str(), g.grantor.as_str());
        if !whom.contains(&who) {
            whom.push(who);
        }
    }
    grants.sort_by_key(|a| (whom.iter().position(|w| *w == (a.grantee.as_str(), a.grantor.as_str())), place(a)));
    let given_up: Vec<char> =
        acl.iter().filter(|a| a.relation == key).filter_map(|a| acl_letter(crate::core::rql::privileges::gives_up(a)?)).collect();
    let written_out = acl.iter().any(|a| a.relation == key && a.grantee == owner && acl_letter(&a.privilege).is_some());
    if grants.is_empty() && given_up.is_empty() && !written_out {
        return Vec::new();
    }
    let kept: String = all.chars().filter(|c| !given_up.contains(c)).collect();
    let mut out = Vec::new();
    // (None at all is written where it stands alone: no item is the default.)
    if !kept.is_empty() || grants.is_empty() {
        out.push(format!("{}={kept}/{}", acl_name(owner), acl_name(owner)));
    }
    let mut groups: Vec<((&str, &str), String)> = Vec::new();
    for g in grants {
        let who = (g.grantee.as_str(), g.grantor.as_str());
        let letters = match groups.iter_mut().find(|(k, _)| *k == who) {
            Some((_, letters)) => letters,
            None => {
                groups.push((who, String::new()));
                &mut groups.last_mut().expect("pushed just above").1
            }
        };
        letters.push(acl_letter(&g.privilege).expect("filtered above"));
        if g.grantable {
            letters.push('*');
        }
    }
    for ((grantee, grantor), letters) in groups {
        let grantee = if grantee == "public" { String::new() } else { acl_name(grantee) };
        out.push(format!("{grantee}={letters}/{}", acl_name(grantor)));
    }
    out
}

/// A role name inside an aclitem: double-quoted unless plain.
pub(crate) fn acl_name(name: &str) -> String {
    if name.chars().all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_') && !name.is_empty() {
        name.to_string()
    } else {
        format!("\"{}\"", name.replace('"', "\"\""))
    }
}

/// The memberships the ACL holds, between roles that exist.
fn memberships(acl: &[crate::core::rql::privileges::AclRow], roles: &[RoleRow]) -> Vec<MemberRow> {
    use crate::core::rql::privileges::{NOINHERIT, NOSET};
    let oid = |name: &str| roles.iter().find(|r| r.name == name).map(|r| r.oid);
    acl.iter()
        .filter(|a| a.privilege == "MEMBER")
        .filter_map(|a| {
            let role = a.relation.strip_prefix("@role:")?;
            let off = |companion: &str| {
                acl.iter().any(|x| x.privilege == companion && x.relation == a.relation && x.grantee == a.grantee)
            };
            Some(MemberRow {
                roleid: oid(role)?,
                member: oid(&a.grantee)?,
                grantor: oid(&a.grantor).unwrap_or(BOOTSTRAP_ROLE),
                admin: a.grantable,
                inherit: !off(NOINHERIT),
                set: !off(NOSET),
            })
        })
        .collect()
}

/// The role that has [`BOOTSTRAP_ROLE`] in each database, by its last read.
static FIRST_ROLES: std::sync::LazyLock<std::sync::Mutex<HashMap<u64, String>>> = std::sync::LazyLock::new(Default::default);

/// The oid of the role `name`, one that was read just now and is there: for
/// `regrole` in the binary form, which cannot wait for a read. `None` before
/// any read.
pub(crate) fn role_oid_read(database: &Database, name: &str) -> Option<i64> {
    let known = FIRST_ROLES.lock().ok()?;
    let first = known.get(&database.id)?;
    Some(if first == name { BOOTSTRAP_ROLE } else { oid_of(name) })
}

/// The roles `rdb_roles` holds, with the bootstrap superuser's oid given to
/// the first superuser; one `postgres` superuser when there is no catalogue
/// (a server without authentication).
async fn roles(database: &Arc<Database>, acl: &[crate::core::rql::privileges::AclRow]) -> Vec<RoleRow> {
    use crate::core::rql::{executor, lexer_s1::recognize_query_purpose};
    let mut out: Vec<RoleRow> = Vec::new();
    if database.has_table(crate::auth::ROLE_TABLE) {
        let sql = format!(
            "SELECT name, can_login, is_superuser FROM {}",
            crate::auth::ROLE_TABLE
        );
        if let Some(purpose) = recognize_query_purpose(&sql) {
            let read = executor::execute_as(crate::core::mvcc::owner::OwnerKind::Auth, purpose, database.clone());
            let response = crate::core::rights::engine_step(crate::core::rights::Step::Catalogue, read).await;
            if response.first() == Some(&2)
                && let Ok(rows) = crate::core::row::row::vec_into_rows(&response[1..])
            {
                for row in rows {
                    let text = |i: usize| {
                        row.columns
                            .get(i)
                            .map(|c| String::from_utf8_lossy(c.data.into_slice()).to_string())
                    };
                    let flag = |i: usize| {
                        row.columns
                            .get(i)
                            .is_some_and(|c| c.data.into_slice().first() == Some(&1))
                    };
                    let Some(name) = text(0) else { continue };
                    out.push(RoleRow {
                        oid: oid_of(&name),
                        name,
                        login: flag(1),
                        superuser: flag(2),
                        create_role: false,
                        create_db: false,
                        conn_limit: -1,
                        valid_until_us: None,
                        config: Vec::new(),
                        bypass_rls: false,
                    });
                }
            }
        }
    }
    match out.iter_mut().find(|r| r.superuser) {
        Some(first) => first.oid = BOOTSTRAP_ROLE,
        None => out.insert(
            0,
            RoleRow {
                oid: BOOTSTRAP_ROLE,
                name: "postgres".to_string(),
                superuser: true,
                login: true,
                create_role: true,
                create_db: true,
                conn_limit: -1,
                valid_until_us: None,
                config: Vec::new(),
                bypass_rls: true,
            },
        ),
    }
    if let (Some(first), Ok(mut known)) = (out.iter().find(|r| r.oid == BOOTSTRAP_ROLE), FIRST_ROLES.lock())
        && known.get(&database.id) != Some(&first.name)
    {
        known.insert(database.id, first.name.clone());
    }
    // The attributes kept beside the role catalogue (`auth::RoleAttrs`).
    for a in acl.iter().filter(|a| a.relation == crate::auth::ROLE_ATTR_RELATION) {
        let Some(r) = out.iter_mut().find(|r| r.name == a.grantee) else { continue };
        match a.privilege.as_str() {
            "CREATEDB" => r.create_db = true,
            "CREATEROLE" => r.create_role = true,
            "BYPASSRLS" => r.bypass_rls = true,
            "CONNECTION LIMIT" => r.conn_limit = a.grantor.parse().unwrap_or(-1),
            "VALID UNTIL" => r.valid_until_us = a.grantor.parse().ok(),
            p => {
                if let Some(param) = p.strip_prefix("SET:") {
                    r.config.push(format!("{}={}", crate::auth::setting_shown(param), a.grantor));
                }
            }
        }
    }
    out
}

/// A type name as a routine declares it, as an oid.
pub(crate) fn type_oid_by_name(name: &str) -> i64 {
    let lower = name.trim().to_ascii_lowercase();
    let (base, array) = match lower.strip_suffix("[]") {
        Some(b) => (b.trim().to_string(), true),
        None => (lower, false),
    };
    // Without its modifier, wherever it is written: `numeric(10,2)`,
    // `timestamp(3) with time zone`.
    let base = match (base.find('('), base.find(')')) {
        (Some(open), Some(close)) if open < close => {
            format!("{} {}", base[..open].trim_end(), base[close + 1..].trim_start()).trim().to_string()
        }
        _ => base,
    };
    let canonical = match base.as_str() {
        "integer" | "int" | "int4" => "int4",
        "bigint" | "int8" => "int8",
        "smallint" | "int2" => "int2",
        "boolean" | "bool" => "bool",
        "real" | "float4" => "float4",
        "double precision" | "float8" | "float" => "float8",
        "character varying" | "varchar" => "varchar",
        "character" | "char" | "bpchar" => "bpchar",
        "decimal" | "numeric" => "numeric",
        "timestamp" | "timestamp without time zone" => "timestamp",
        "timestamptz" | "timestamp with time zone" => "timestamptz",
        "time" | "time without time zone" => "time",
        "timetz" | "time with time zone" => "timetz",
        other => {
            return BUILTIN_TYPES
                .iter()
                .find(|b| b.1 == other)
                .map_or(0, |b| if array { b.5 } else { b.0 });
        }
    };
    BUILTIN_TYPES
        .iter()
        .find(|b| b.1 == canonical)
        .map_or(0, |b| if array { b.5 } else { b.0 })
}

// ------------------------------------------------------------------ lookup

/// The model each database's last catalogue statement built, for the
/// functions that read the catalogue by oid while it runs.
static MODELS: Mutex<Option<HashMap<u64, StdArc<Model>>>> = Mutex::new(None);

pub(crate) fn publish(database: u64, model: StdArc<Model>) {
    // A session's temporary tables are listed to that session only.
    let model = match model.temporaries.is_empty() && !model.procs.iter().any(|p| p.temporary) {
        true => model,
        false => {
            crate::core::rql::own_temporaries::keep_model(model.clone());
            let mut shared = Model { temporaries: Vec::new(), real_names: Vec::new(), ..Model::clone(&model) };
            shared.procs.retain(|p| !p.temporary);
            shared.sequences.retain(|s| !s.name.starts_with(crate::core::rql::cte::SESSION_TABLE_PREFIX));
            StdArc::new(shared)
        }
    };
    let mut guard = MODELS.lock().unwrap_or_else(|e| e.into_inner());
    guard
        .get_or_insert_with(HashMap::new)
        .insert(database, model);
}

/// The model of the statement's database (`sequence::session::database`),
/// or of the only database that has one.
fn lookup() -> Option<StdArc<Model>> {
    if let Some(own) = crate::core::rql::own_temporaries::kept_model() {
        return Some(own);
    }
    let guard = MODELS.lock().unwrap_or_else(|e| e.into_inner());
    let models = guard.as_ref()?;
    match crate::core::rql::sequence::session::database() {
        Some(id) => models.get(&id).cloned(),
        None if models.len() == 1 => models.values().next().cloned(),
        None => None,
    }
}

/// `pg_table_size(rel)` / `pg_relation_size(rel)`: every file the relation
/// owns, as `pg_class.relpages` reads it, for an oid or a name. `None`
/// (NULL, as PostgreSQL answers an oid that names nothing) for neither, and
/// when no model has been built for this database.
pub fn relation_bytes(oid: Option<i64>, name: Option<&str>) -> Option<i64> {
    relation_sizes(oid, name).map(|(all, _)| all)
}

/// A relation's (every file, its indexes' files), by oid or name.
pub fn relation_sizes(oid: Option<i64>, name: Option<&str>) -> Option<(i64, i64)> {
    let model = lookup()?;
    let name = name.map(relation_argument);
    model
        .listed()
        .find(|r| oid.is_some_and(|o| r.oid == o) || name.as_ref().is_some_and(|n| r.name.eq_ignore_ascii_case(n) || same_stored_name(&r.name, n)))
        .map(|r| (r.bytes, r.index_bytes))
}

/// The relation a function's text argument names, read as `regclass` reads
/// it (`public.t`, `"Mixed Case"`). The callers trim the outer quotes, which
/// leaves `public"."Mixed Case`: read again with them back.
fn relation_argument(text: &str) -> String {
    [text.to_string(), format!("{text}\""), format!("\"{text}\"")]
        .iter()
        .find_map(|t| crate::core::rql::reg_casts::relation_name(t))
        .unwrap_or_else(|| text.to_string())
}

/// The oid a name has in the statement's model, a table's or an index's.
/// `None` when it names neither, or no model has been built.
pub fn named_oid(name: &str) -> Option<i64> {
    let model = lookup()?;
    let relation = model.listed().find(|r| same_stored_name(&r.name, name)).map(|r| r.oid);
    relation.or_else(|| model.listed().find_map(|r| r.indexes.iter().find(|i| same_stored_name(&i.name, name)).map(|i| i.oid)))
}

/// `pg_database_size(db)`: the files of every relation of the current
/// database, for its name or oid. `Err` for another database, whose model
/// this session does not have: PostgreSQL measures any, so a figure for the
/// wrong one would be the silent kind of wrong.
pub fn database_bytes(oid: Option<i64>, name: Option<&str>) -> Result<Option<i64>, String> {
    let Some(model) = lookup() else { return Ok(None) };
    let current = oid.is_some_and(|o| o == oid_of(&model.database)) || name.is_some_and(|n| n == model.database);
    // Another database: a superuser's to measure, as PostgreSQL's needs
    // CONNECT on it; on a server of tenants anyone else would learn of
    // theirs.
    let administers = || {
        crate::core::cancel::reader().is_some_and(|v| v.superuser)
            && crate::core::policy_hooks::session_is_process_admin(&model.database)
    };
    if !current && !administers() {
        return Err(match name {
            Some(n) => format!("permission denied for database {n}"),
            None => "permission denied for that database".to_string(),
        });
    }
    let sizes = DATABASE_SIZES.lock().unwrap_or_else(|e| e.into_inner());
    let found = sizes
        .iter()
        .find(|(n, _)| oid.is_some_and(|o| o == oid_of(n)) || name.is_some_and(|w| w == n))
        .map(|(_, b)| *b);
    match found {
        Some(b) => Ok(Some(b)),
        None if current => Ok(Some(model.rels.iter().filter(|r| matches!(r.kind, "r" | "p" | "m")).map(|r| r.bytes).sum())),
        None => Err(match name {
            Some(n) => format!("database \"{n}\" does not exist"),
            None => format!("database with OID {} does not exist", oid.unwrap_or_default()),
        }),
    }
}

/// `pg_tablespace_size(tablespace)`, by oid or name. Every database is in
/// `pg_default`, and nothing is in `pg_global`: this engine shares no
/// catalogue between databases. All of them for a superuser; for anyone
/// else the current one, the only one they may measure.
pub fn tablespace_bytes(tablespace: &str) -> Result<Option<i64>, String> {
    match tablespace.trim() {
        "1664" | "pg_global" => Ok(Some(0)),
        "1663" | "pg_default" => {
            if !crate::core::cancel::reader().is_some_and(|v| v.superuser) {
                let Some(model) = lookup() else { return Ok(None) };
                return database_bytes(None, Some(&model.database));
            }
            let sizes = DATABASE_SIZES.lock().unwrap_or_else(|e| e.into_inner());
            Ok(Some(sizes.iter().map(|(_, bytes)| *bytes).sum()))
        }
        other if other.parse::<i64>().is_ok() => Ok(None),
        other => Err(format!("tablespace \"{other}\" does not exist")),
    }
}

/// `pg_stat_get_live_tuples(oid)`: 0 for an oid that names no table.
pub fn live_tuples(oid: i64) -> i64 {
    lookup().and_then(|m| m.rels.iter().find(|r| r.oid == oid).map(|r| r.tuples.max(0))).unwrap_or(0)
}

/// What the statement's `pg_database_size` reads: each database's bytes, as
/// `catalog_views::measure_databases` measured them for it.
static DATABASE_SIZES: std::sync::Mutex<Vec<(String, i64)>> = std::sync::Mutex::new(Vec::new());

/// Records the databases just measured (`catalog_views::measure_databases`).
/// Each is replaced by name, never the list: a statement measuring only its
/// own database leaves the others a concurrent superuser's measured.
pub fn set_database_sizes(sizes: Vec<(String, i64)>) {
    let mut held = DATABASE_SIZES.lock().unwrap_or_else(|e| e.into_inner());
    for (name, bytes) in sizes {
        match held.iter_mut().find(|(n, _)| *n == name) {
            Some(entry) => entry.1 = bytes,
            None => held.push((name, bytes)),
        }
    }
}

/// `pg_get_userbyid(oid)`: the role's name, or PostgreSQL's
/// `unknown (OID=n)`.
pub fn user_by_id(oid: i64) -> String {
    lookup()
        .and_then(|m| m.role_name(oid))
        .unwrap_or_else(|| match oid {
            BOOTSTRAP_ROLE => "postgres".to_string(),
            DATABASE_OWNER_ROLE => "pg_database_owner".to_string(),
            _ => format!("unknown (OID={oid})"),
        })
}

/// `acldefault(kind, owner)`: the grants an object of `kind`, PostgreSQL's
/// letter for it, has before any is made, as an array literal: `owner`'s
/// own, after those of PUBLIC where there are any. `None` for another letter.
pub fn default_grants(kind: &str, owner: &str) -> Option<String> {
    let (public, own) = match kind {
        "c" => return Some("{}".to_string()),
        "r" => ("", "arwdDxtm"),
        "s" => ("", "rwU"),
        "d" => ("Tc", "CTc"),
        "f" => ("X", "X"),
        "l" | "T" => ("U", "U"),
        "L" => ("", "rw"),
        "n" => ("", "UC"),
        "t" => ("", "C"),
        "F" | "S" => ("", "U"),
        "p" => ("", "sA"),
        _ => return None,
    };
    let plain = !owner.is_empty() && owner.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_' || b >= 0x80);
    let role = if plain { owner.to_string() } else { format!("\"{}\"", owner.replace('"', "\"\"")) };
    let mut grants = Vec::new();
    if !public.is_empty() {
        grants.push(format!("={public}/{role}"));
    }
    grants.push(format!("{role}={own}/{role}"));
    // As an element of an array: one with a quote in it is quoted again.
    let elements: Vec<String> = grants
        .into_iter()
        .map(|g| if plain { g } else { format!("\"{}\"", g.replace('\\', "\\\\").replace('"', "\\\"")) })
        .collect();
    Some(format!("{{{}}}", elements.join(",")))
}

/// `pg_get_indexdef(oid[, column, pretty])`: the index's `CREATE INDEX`, or
/// with a column number, that key column's name or expression. `None` (NULL)
/// for an oid that names no index.
pub fn index_definition(oid: i64, column: i64, plain: bool) -> Option<String> {
    let model = lookup()?;
    let (rel, index) = model.index(oid)?;
    if column > 0 {
        let attnum = *index.attributes().get(column as usize - 1)?;
        if attnum == 0 {
            return expression_of(&index.definition, column as usize - 1);
        }
        return rel
            .columns
            .iter()
            .find(|c| c.attnum == attnum)
            .map(|c| quote_ident(&c.name));
    }
    if !plain {
        return Some(index.definition.clone());
    }
    let definition = index.definition.replacen(" ON public.", " ON ", 1);
    let Some(predicate) = &index.predicate else { return Some(definition) };
    let shown = crate::core::rql::pg_spelling::plain(predicate, &rel.columns);
    Some(match definition.strip_suffix(predicate.as_str()) {
        Some(before) => format!("{before}{shown}"),
        None => definition,
    })
}

/// `pg_get_expr(text, relation, true)`.
pub fn plain_expression(text: &str, relation: i64) -> String {
    let model = lookup();
    let columns = model.as_ref().and_then(|m| m.listed().find(|r| r.oid == relation)).map_or(&[][..], |rel| rel.columns.as_slice());
    crate::core::rql::pg_spelling::plain(text, columns)
}

/// The oid of the type of `text`, an index's key over `fields`; that of
/// `text` where it cannot be told.
fn expression_type(text: &str, fields: &[SchemaField], procs: &[ProcRow]) -> i64 {
    let called = text.split('(').next().unwrap_or_default().trim();
    let of_it = |p: &&ProcRow| p.kind == "f" && !p.temporary && p.name.eq_ignore_ascii_case(called);
    if crate::core::rql::expression_key::is_call(text)
        && let Some(p) = procs.iter().find(of_it)
    {
        return p.result_oid;
    }
    crate::core::rql::expr::parse(text, fields).map_or(25, |e| crate::core::rql::expr::static_type(&e).pg_oid() as i64)
}

/// The key at `at` of the list in `definition`, a `CREATE INDEX`, as written.
fn key_text(definition: &str, at: usize) -> Option<&str> {
    let using = definition.find(" USING ")?;
    let open = using + definition[using..].find('(')?;
    let close = crate::core::sql_scan::matching_close(definition, open)?;
    crate::core::sql_scan::split_top_level(&definition[open + 1..close], b',').get(at).map(|key| key.trim())
}

/// The expression that key is, without its sort order and operator class.
fn expression_of(definition: &str, at: usize) -> Option<String> {
    use crate::core::sql_scan::matching_close;
    let mut item = key_text(definition, at)?;
    let end = matching_close(item, item.find('(')?)?;
    item = &item[..=end];
    // One pair of parentheses around an expression that is no call.
    while item.starts_with("((") && matching_close(item, 1) == Some(item.len() - 2) {
        item = &item[1..item.len() - 1];
    }
    Some(item.to_string())
}

/// `pg_get_constraintdef(oid[, pretty])`.
pub fn constraint_definition(oid: i64, plain: bool) -> Option<String> {
    let model = lookup()?;
    if let Some((rel, c)) = model.constraint(oid) {
        if let (true, Some(kept)) = (plain, &c.expression)
            && let Some(rest) = c.definition.strip_prefix(&format!("CHECK ({kept})"))
        {
            return Some(format!("CHECK ({}){rest}", crate::core::rql::pg_spelling::plain(kept, &rel.columns)));
        }
        return Some(c.definition.clone());
    }
    model
        .domain_constraints()
        .find(|(domain, _, name, _)| domain_constraint_oid(domain, name) == oid)
        .map(|(domain, of, name, expression)| {
            let Some(expression) = expression else { return "NOT NULL".to_string() };
            let not_valid = if model.domain_check_is_valid(domain, &name) { "" } else { " NOT VALID" };
            let (printed, shown) = model.domain_check_printed(of, expression);
            format!("CHECK ({}){not_valid}", if plain { shown } else { printed })
        })
}

/// `pg_get_triggerdef(oid[, pretty])`.
pub fn trigger_definition_of(oid: i64, pretty: bool) -> Option<String> {
    let model = lookup()?;
    let trigger = model.triggers.iter().find(|t| trigger_oid(&t.table, &t.name) == oid)?;
    Some(trigger_definition(trigger, pretty, false))
}

/// `pg_get_functiondef(oid)`; `None` for an oid that names no routine.
pub fn function_definition(oid: i64) -> Option<String> {
    lookup()?.procs.iter().find(|p| p.oid == oid).map(ProcRow::definition)
}

/// `pg_get_function_result(oid)`, `pg_get_function_arguments(oid)` and
/// `pg_get_function_identity_arguments(oid)`.
pub fn function_text(oid: i64, what: &str) -> Option<String> {
    if let Some(text) = built_in::function_text(oid, what) {
        return text;
    }
    let model = lookup()?;
    let p = model.procs.iter().find(|p| p.oid == oid)?;
    Some(match what {
        "result" => {
            if p.kind == "p" {
                return None;
            }
            p.result.clone()
        }
        "identity" => p.identity.clone(),
        _ => p.arguments.clone(),
    })
}

/// `pg_get_partkeydef(oid)`: a partitioned table's key as PostgreSQL
/// prints it, `HASH (tenant_id, id)`; `None` (NULL) for any other oid.
pub fn partition_key_definition(oid: i64) -> Option<String> {
    let model = lookup()?;
    let rel = model.rels.iter().find(|r| r.oid == oid && r.kind == "p")?;
    let names: Vec<String> = rel
        .partition_key
        .iter()
        .filter_map(|n| rel.columns.iter().find(|c| c.attnum == *n).map(|c| key_ident(&c.name)))
        .collect();
    Some(format!("HASH ({})", names.join(", ")))
}

/// A key column's name as `pg_get_partkeydef` prints it: bare when it is a
/// plain lower-case identifier, quoted otherwise. Reserved words are not
/// told apart; a key column named `user` prints bare.
fn key_ident(name: &str) -> String {
    let name = &*crate::core::sql_scan::shown_spaces(name);
    let plain = name.starts_with(|c: char| c.is_ascii_lowercase() || c == '_')
        && name.chars().all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_' || c == '$');
    if plain { name.to_string() } else { quote_ident(name) }
}

/// A relation's name by its oid (`oid::regclass` as text), or the number
/// for an oid that names none, as PostgreSQL prints it.
pub fn regclass_name(oid: i64) -> String {
    // No relation has the oid 0, which prints as `-`.
    if oid == 0 {
        return "-".to_string();
    }
    lookup()
        .and_then(|m| m.relation_name(oid))
        .map(|name| crate::core::rql::reg_casts::regclass_text(&name))
        // (`pg_class` does not list the catalogues here.)
        .or_else(|| crate::core::rql::reg_casts::pg_catalog_relation_of(oid).or_else(|| crate::core::rql::catalog_views::relation_of(oid)).map(str::to_string))
        .unwrap_or_else(|| oid.to_string())
}

/// `oid::regproc` as text: the function's name, `-` for 0 and the number for
/// an oid no function has. `with_arguments`: as `regprocedure` prints it.
pub fn routine_name(oid: i64, with_arguments: bool) -> Result<String, String> {
    use crate::core::rql::{reg_casts, routine_names};
    if oid == 0 {
        return Ok("-".to_string());
    }
    let built_in = if with_arguments { routine_names::signature_of(oid) } else { reg_casts::pg_catalog_function_of(oid) };
    if let Some(name) = built_in {
        return Ok(name.to_string());
    }
    let model = lookup().ok_or_else(|| "the functions could not be read".to_string())?;
    let name = |p: &ProcRow| {
        let name = reg_casts::regclass_text(&p.name);
        if !with_arguments {
            return name;
        }
        let of = |oid: &i64| format_type(*oid, None).or_else(|| model.types.display(*oid)).unwrap_or_else(|| oid.to_string());
        format!("{name}({})", p.arg_oids.iter().map(of).collect::<Vec<_>>().join(","))
    };
    Ok(model.procs.iter().find(|p| p.oid == oid).map_or_else(|| oid.to_string(), name))
}

/// `oid::regcollation` as text: a built-in collation's name or a client's,
/// `-` for 0 and the number for an oid none has.
pub fn collation_name(oid: i64) -> String {
    if oid == 0 {
        return "-".to_string();
    }
    if let Some((_, name)) = COLLATIONS.iter().find(|(known, _)| *known == oid) {
        return crate::core::rql::reg_casts::regclass_text(name);
    }
    lookup()
        .and_then(|model| model.types.collations.iter().find(|c| collation_oid(&c.name) == oid).map(|c| c.name.clone()))
        .map_or_else(|| oid.to_string(), |name| crate::core::rql::reg_casts::regclass_text(&name))
}

/// `oid::regrole` as text, the number for an oid of no role.
pub fn role_shown(oid: i64) -> String {
    role_text(oid, lookup().and_then(|model| model.role_name(oid)))
}

/// [`role_shown`] of the role called `name`, `None` for an oid of no role.
pub(crate) fn role_text(oid: i64, name: Option<String>) -> String {
    match name {
        Some(name) => crate::core::rql::reg_casts::regclass_text(&name),
        None if oid == 0 => "-".to_string(),
        None => oid.to_string(),
    }
}

/// `oid::regnamespace` as text.
pub fn namespace_shown(oid: i64) -> String {
    match oid {
        0 => "-".to_string(),
        NS_CATALOG => "pg_catalog".to_string(),
        NS_PUBLIC => "public".to_string(),
        NS_INFORMATION_SCHEMA => "information_schema".to_string(),
        other => other.to_string(),
    }
}

/// `oid::regtype` as text, `-` for 0 and the number for an oid no type has.
pub fn regtype_name(oid: i64) -> String {
    match oid {
        0 => "-".to_string(),
        _ => format_type(oid, None).unwrap_or_else(|| oid.to_string()),
    }
}

/// `oid` as a column of the type `ty`, one of
/// `type_modifier::REG_COLUMN_TYPES`, shows it: what a `SELECT` of the column
/// calls, for who gives out rows without one. `Err` where no model is there to
/// read a function's name by.
#[cfg(feature = "logical_replication")]
pub(crate) fn reg_shown(ty: &str, oid: i64) -> Result<String, String> {
    Ok(match ty {
        "regclass" => regclass_name(oid),
        "regtype" => regtype_name(oid),
        "regproc" | "regprocedure" => return routine_name(oid, ty == "regprocedure"),
        "regrole" => role_shown(oid),
        "regnamespace" => namespace_shown(oid),
        _ => oid.to_string(),
    })
}

/// The collations every database lists.
pub(crate) const COLLATIONS: &[(i64, &str)] = &[(100, "default"), (950, "C"), (951, "POSIX")];

/// `oid::regdictionary` as text.
pub fn dictionary_name(oid: i64) -> String {
    match crate::core::text_search::dictionaries().into_iter().find(|(known, _)| *known == oid) {
        Some((_, name)) => name,
        None if oid == 0 => "-".to_string(),
        None => oid.to_string(),
    }
}

/// `pg_relation_is_updatable(oid, triggers)`: the writes it takes, counted
/// up as `1 << CmdType`; 0 for what is no relation.
pub fn relation_is_updatable(oid: i64, triggers: bool) -> i32 {
    let Some(model) = lookup() else { return 0 };
    let Some(rel) = model.listed().find(|r| r.oid == oid && matches!(r.kind, "r" | "p" | "v")) else { return 0 };
    model.writable.events(model.name_kept(rel), triggers, None) as i32
}

/// `pg_column_is_updatable(oid, attnum, triggers)`.
pub fn column_is_updatable(oid: i64, attnum: i64, triggers: bool) -> bool {
    use crate::pgwire::view_catalogue::updatable;
    let Ok(position) = usize::try_from(attnum - 1) else { return false };
    let Some(model) = lookup() else { return false };
    let rel = model.listed().find(|r| r.oid == oid && matches!(r.kind, "r" | "p" | "v"));
    rel.is_some_and(|r| updatable(model.writable.column_events(model.name_kept(r), triggers, position)))
}

/// `pg_relation_is_publishable(oid)`: the oid names an ordinary or a
/// partitioned table (not a view, sequence or index).
pub fn relation_is_publishable(oid: i64) -> bool {
    lookup().is_some_and(|m| m.rels.iter().any(|r| r.oid == oid && matches!(r.kind, "r" | "p")))
}

// ------------------------------------------------------------------ relations

pub(crate) const NEW_VIEWS: &[&str] = &[
    "pg_tables",
    "pg_partitioned_table",
    "pg_type",
    "pg_proc",
    "pg_range",
    "pg_enum",
    "pg_attribute",
    "pg_attrdef",
    "pg_constraint",
    "pg_rdb_constraint_keys",
    "pg_rdb_search_columns",
    "pg_am",
    "pg_roles",
    "pg_authid",
    "pg_auth_members",
    "pg_default_acl",
    "pg_user",
    "pg_collation",
    "pg_ts_config",
    "pg_description",
    "pg_tablespace",
    "pg_policy",
    "pg_statistic_ext",
    "pg_publication",
    "pg_publication_rel",
    "pg_publication_namespace",
    "pg_publication_tables",
    "pg_trigger",
    "pg_rewrite",
    "pg_depend",
    "pg_extension",
    // `information_schema`'s constraint views, built from `pg_constraint`'s
    // rows: what an ORM's schema reader joins to find the keys.
    "table_constraints",
    "table_privileges",
    "role_table_grants",
    "column_privileges",
    "role_column_grants",
    "usage_privileges",
    "routine_privileges",
    "key_column_usage",
    "referential_constraints",
];

/// Whether [`rows_of`] builds `view`.
pub(crate) fn is_new_view(view: &str) -> bool {
    NEW_VIEWS.contains(&view) || relations::is_relation(view)
}

/// The columns of the relations this module builds, and of those
/// `catalog_views` builds from the model.
pub(crate) fn columns_of(view: &str) -> Option<&'static [(&'static str, DbType)]> {
    use DbType::{ARRAY, BOOL, DATETIME, F64, I16, I32, I64, STRING};
    // `oid[]`: `DbType::I64` is element code 4.
    const OID_ARRAY: DbType = DbType::ARRAYOF(4);
    // `int2[]`: `DbType::I16` is element code 2.
    const INT2_ARRAY: DbType = DbType::ARRAYOF(2);
    Some(match view {
        // PostgreSQL's eight columns, read off `pg_class`'s rows: a table or
        // partitioned table, its owner's name, its indexes and row-level
        // security; no tablespace and no rules, as `pg_class` says.
        "pg_tables" => &[
            ("schemaname", STRING),
            ("tablename", STRING),
            ("tableowner", STRING),
            ("tablespace", STRING),
            ("hasindexes", BOOL),
            ("hasrules", BOOL),
            ("hastriggers", BOOL),
            ("rowsecurity", BOOL),
        ],
        "pg_type" => &[
            ("oid", I64),
            ("typname", STRING),
            ("typnamespace", I64),
            ("typowner", I64),
            ("typlen", I16),
            ("typbyval", BOOL),
            ("typtype", STRING),
            ("typcategory", STRING),
            ("typispreferred", BOOL),
            ("typisdefined", BOOL),
            ("typdelim", STRING),
            ("typrelid", I64),
            ("typelem", I64),
            ("typarray", I64),
            ("typinput", STRING),
            ("typoutput", STRING),
            ("typreceive", STRING),
            ("typsend", STRING),
            ("typalign", STRING),
            ("typstorage", STRING),
            ("typnotnull", BOOL),
            ("typbasetype", I64),
            ("typtypmod", I32),
            ("typndims", I32),
            ("typcollation", I64),
            ("typdefault", STRING),
            ("typsubscript", STRING),
            ("typmodin", STRING),
            ("typmodout", STRING),
            ("typanalyze", STRING),
            ("typdefaultbin", STRING),
            ("typacl", ARRAY),
        ],
        "pg_proc" => &[
            ("oid", I64),
            ("proname", STRING),
            ("pronamespace", I64),
            ("proowner", I64),
            ("prolang", I64),
            ("prokind", STRING),
            ("prorettype", I64),
            ("proretset", BOOL),
            ("pronargs", I16),
            ("proargtypes", STRING),
            ("provolatile", STRING),
            ("prosrc", STRING),
            ("prosecdef", BOOL),
            ("proisstrict", BOOL),
            ("procost", F64),
            ("prorows", F64),
            ("provariadic", I64),
            ("prosupport", STRING),
            ("proleakproof", BOOL),
            ("proparallel", STRING),
            ("pronargdefaults", I16),
            ("proallargtypes", OID_ARRAY),
            ("proargmodes", ARRAY),
            ("proargnames", ARRAY),
            ("proargdefaults", STRING),
            ("protrftypes", OID_ARRAY),
            ("probin", STRING),
            ("prosqlbody", STRING),
            ("proconfig", ARRAY),
            ("proacl", ARRAY),
        ],
        "pg_range" => &[
            ("rngtypid", I64),
            ("rngsubtype", I64),
            ("rngmultitypid", I64),
            ("rngcollation", I64),
            ("rngsubopc", I64),
            ("rngcanonical", STRING),
            ("rngsubdiff", STRING),
        ],
        "pg_enum" => &[
            ("oid", I64),
            ("enumtypid", I64),
            ("enumsortorder", DbType::F64),
            ("enumlabel", STRING),
        ],
        "pg_attribute" => &[
            ("attrelid", I64),
            ("attname", STRING),
            ("atttypid", I64),
            ("attlen", I16),
            ("attnum", I16),
            ("atttypmod", I32),
            ("attndims", I16),
            ("attnotnull", BOOL),
            ("atthasdef", BOOL),
            ("atthasmissing", BOOL),
            ("attidentity", STRING),
            ("attgenerated", STRING),
            ("attisdropped", BOOL),
            ("attislocal", BOOL),
            ("attinhcount", I16),
            ("attcollation", I64),
            ("attstattarget", I16),
            // What `psql`'s `\d+` selects: `p` (plain) for a fixed-width
            // type, `x` (extended) for a variable one, as PostgreSQL's
            // defaults. `attcompression` names the method a column
            // compresses with (`zstd(9)`), empty for none.
            ("attstorage", STRING),
            ("attcompression", STRING),
            ("attbyval", BOOL),
            ("attalign", STRING),
            ("attacl", ARRAY),
            ("attoptions", ARRAY),
            ("attfdwoptions", ARRAY),
            ("attmissingval", STRING),
        ],
        "pg_attrdef" => &[
            ("oid", I64),
            ("adrelid", I64),
            ("adnum", I16),
            ("adbin", STRING),
        ],
        "table_privileges" | "role_table_grants" => &[
            ("grantor", STRING),
            ("grantee", STRING),
            ("table_catalog", STRING),
            ("table_schema", STRING),
            ("table_name", STRING),
            ("privilege_type", STRING),
            ("is_grantable", STRING),
            ("with_hierarchy", STRING),
        ],
        "column_privileges" | "role_column_grants" => &[
            ("grantor", STRING),
            ("grantee", STRING),
            ("table_catalog", STRING),
            ("table_schema", STRING),
            ("table_name", STRING),
            ("column_name", STRING),
            ("privilege_type", STRING),
            ("is_grantable", STRING),
        ],
        "usage_privileges" => &[
            ("grantor", STRING),
            ("grantee", STRING),
            ("object_catalog", STRING),
            ("object_schema", STRING),
            ("object_name", STRING),
            ("object_type", STRING),
            ("privilege_type", STRING),
            ("is_grantable", STRING),
        ],
        "routine_privileges" => &[
            ("grantor", STRING),
            ("grantee", STRING),
            ("specific_catalog", STRING),
            ("specific_schema", STRING),
            ("specific_name", STRING),
            ("routine_catalog", STRING),
            ("routine_schema", STRING),
            ("routine_name", STRING),
            ("privilege_type", STRING),
            ("is_grantable", STRING),
        ],
        "table_constraints" => &[
            ("constraint_catalog", STRING),
            ("constraint_schema", STRING),
            ("constraint_name", STRING),
            ("table_catalog", STRING),
            ("table_schema", STRING),
            ("table_name", STRING),
            ("constraint_type", STRING),
            ("is_deferrable", STRING),
            ("initially_deferred", STRING),
            ("enforced", STRING),
            ("nulls_distinct", STRING),
        ],
        "key_column_usage" => &[
            ("constraint_catalog", STRING),
            ("constraint_schema", STRING),
            ("constraint_name", STRING),
            ("table_catalog", STRING),
            ("table_schema", STRING),
            ("table_name", STRING),
            ("column_name", STRING),
            ("ordinal_position", I32),
            ("position_in_unique_constraint", I32),
        ],
        "referential_constraints" => &[
            ("constraint_catalog", STRING),
            ("constraint_schema", STRING),
            ("constraint_name", STRING),
            ("unique_constraint_catalog", STRING),
            ("unique_constraint_schema", STRING),
            ("unique_constraint_name", STRING),
            ("match_option", STRING),
            ("update_rule", STRING),
            ("delete_rule", STRING),
        ],
        // One row per key position of a constraint: what pgjdbc's
        // `generate_series(1, 32) pos(n)` with `con.conkey[pos.n]` computes,
        // as plain columns a join can key on (`catalog_views::
        // constraint_key_positions`).
        "pg_rdb_constraint_keys" => &[("conoid", I64), ("n", I32), ("conkey", I16), ("confkey", I16)],
        // The `search_text` columns of the database (`core::search`): the
        // table and column, the language configuration, how the column is
        // embedded (`none`, `background`, `immediate`), the type as it was
        // declared, and how many of a semantic column's texts still wait for
        // their vector (NULL: not a semantic column, or not counted yet).
        "pg_rdb_search_columns" => &[
            ("table_name", STRING),
            ("column_name", STRING),
            ("configuration", STRING),
            ("embedding", STRING),
            ("declaration", STRING),
            ("pending", I64),
        ],
        "pg_constraint" => &[
            ("oid", I64),
            ("conname", STRING),
            ("connamespace", I64),
            ("contype", STRING),
            ("condeferrable", BOOL),
            ("condeferred", BOOL),
            ("convalidated", BOOL),
            ("conrelid", I64),
            ("contypid", I64),
            ("conindid", I64),
            ("conparentid", I64),
            ("confrelid", I64),
            ("confupdtype", STRING),
            ("confdeltype", STRING),
            ("confmatchtype", STRING),
            ("conislocal", BOOL),
            ("coninhcount", I16),
            ("connoinherit", BOOL),
            ("conkey", INT2_ARRAY),
            ("confkey", INT2_ARRAY),
            ("conbin", STRING),
            ("conpfeqop", OID_ARRAY),
            ("conppeqop", OID_ARRAY),
            ("conffeqop", OID_ARRAY),
            ("confdelsetcols", INT2_ARRAY),
            ("conexclop", OID_ARRAY),
            ("conenforced", BOOL),
            ("conperiod", BOOL),
        ],
        "pg_am" => &[
            ("oid", I64),
            ("amname", STRING),
            ("amhandler", STRING),
            ("amtype", STRING),
        ],
        "pg_roles" => &[
            ("rolname", STRING),
            ("rolsuper", BOOL),
            ("rolinherit", BOOL),
            ("rolcreaterole", BOOL),
            ("rolcreatedb", BOOL),
            ("rolcanlogin", BOOL),
            ("rolreplication", BOOL),
            ("rolconnlimit", I32),
            ("rolpassword", STRING),
            ("rolvaliduntil", DATETIME),
            ("rolbypassrls", BOOL),
            ("rolconfig", ARRAY),
            ("oid", I64),
        ],
        // A superuser's alone (`privilege_statements::check`). `rolpassword`
        // is NULL through SQL whoever asks: the verifiers stay in the role
        // catalogue no statement reads.
        "pg_authid" => &[
            ("oid", I64),
            ("rolname", STRING),
            ("rolsuper", BOOL),
            ("rolinherit", BOOL),
            ("rolcreaterole", BOOL),
            ("rolcreatedb", BOOL),
            ("rolcanlogin", BOOL),
            ("rolreplication", BOOL),
            ("rolbypassrls", BOOL),
            ("rolconnlimit", I32),
            ("rolpassword", STRING),
            ("rolvaliduntil", DATETIME),
        ],
        "pg_default_acl" => &[
            ("oid", I64),
            ("defaclrole", I64),
            ("defaclnamespace", I64),
            ("defaclobjtype", STRING),
            ("defaclacl", ARRAY),
        ],
        "pg_auth_members" => &[
            ("oid", I64),
            ("roleid", I64),
            ("member", I64),
            ("grantor", I64),
            ("admin_option", BOOL),
            ("inherit_option", BOOL),
            ("set_option", BOOL),
        ],
        "pg_user" => &[
            ("usename", STRING),
            ("usesysid", I64),
            ("usecreatedb", BOOL),
            ("usesuper", BOOL),
            ("userepl", BOOL),
            ("usebypassrls", BOOL),
            ("passwd", STRING),
            ("valuntil", DATETIME),
            ("useconfig", ARRAY),
        ],
        "pg_ts_config" => &[
            ("oid", I64),
            ("cfgname", STRING),
            ("cfgnamespace", I64),
            ("cfgowner", I64),
            ("cfgparser", I64),
        ],
        "pg_collation" => &[
            ("oid", I64),
            ("collname", STRING),
            ("collnamespace", I64),
            ("collowner", I64),
            ("collprovider", STRING),
            ("collisdeterministic", BOOL),
            ("collencoding", I32),
            ("collcollate", STRING),
            ("collctype", STRING),
            ("colliculocale", STRING),
            ("collicurules", STRING),
            ("collversion", STRING),
        ],
        "pg_description" => &[
            ("objoid", I64),
            ("classoid", I64),
            ("objsubid", I32),
            ("description", STRING),
        ],
        "pg_tablespace" => &[
            ("oid", I64),
            ("spcname", STRING),
            ("spcowner", I64),
            ("spcacl", ARRAY),
            ("spcoptions", ARRAY),
        ],
        "pg_policy" => &[
            ("oid", I64),
            ("polname", STRING),
            ("polrelid", I64),
            ("polcmd", STRING),
            ("polpermissive", BOOL),
            ("polroles", OID_ARRAY),
            ("polqual", STRING),
            ("polwithcheck", STRING),
        ],
        "pg_statistic_ext" => &[
            ("oid", I64),
            ("stxrelid", I64),
            ("stxname", STRING),
            ("stxnamespace", I64),
            ("stxowner", I64),
            ("stxkind", ARRAY),
            ("stxstattarget", I32),
            ("stxkeys", INT2_ARRAY),
            ("stxexprs", STRING),
        ],
        "pg_publication" => &[
            ("oid", I64),
            ("pubname", STRING),
            ("pubowner", I64),
            ("puballtables", BOOL),
            ("pubinsert", BOOL),
            ("pubupdate", BOOL),
            ("pubdelete", BOOL),
            ("pubtruncate", BOOL),
            ("pubviaroot", BOOL),
        ],
        "pg_publication_rel" => &[
            ("oid", I64),
            ("prpubid", I64),
            ("prrelid", I64),
            ("prqual", STRING),
            ("prattrs", STRING),
        ],
        "pg_publication_namespace" => &[("oid", I64), ("pnpubid", I64), ("pnnspid", I64)],
        "pg_publication_tables" => &[
            ("pubname", STRING),
            ("schemaname", STRING),
            ("tablename", STRING),
            ("attnames", STRING),
            ("rowfilter", STRING),
        ],
        "pg_trigger" => &[
            ("oid", I64),
            ("tgrelid", I64),
            ("tgparentid", I64),
            ("tgname", STRING),
            ("tgfoid", I64),
            ("tgtype", I16),
            ("tgenabled", STRING),
            ("tgisinternal", BOOL),
            ("tgconstraint", I64),
            ("tgconstrrelid", I64),
            ("tgconstrindid", I64),
            ("tgdeferrable", BOOL),
            ("tginitdeferred", BOOL),
            ("tgnargs", I16),
            ("tgattr", INT2_ARRAY),
            ("tgargs", STRING),
            ("tgqual", STRING),
            ("tgoldtable", STRING),
            ("tgnewtable", STRING),
        ],
        "pg_rewrite" => &[
            ("oid", I64),
            ("rulename", STRING),
            ("ev_class", I64),
            ("ev_type", STRING),
            ("ev_enabled", STRING),
            ("is_instead", BOOL),
            ("ev_qual", STRING),
            ("ev_action", STRING),
        ],
        "pg_depend" => &[
            ("classid", I64),
            ("objid", I64),
            ("objsubid", I32),
            ("refclassid", I64),
            ("refobjid", I64),
            ("refobjsubid", I32),
            ("deptype", STRING),
        ],
        "pg_extension" => &[
            ("oid", I64),
            ("extname", STRING),
            ("extowner", I64),
            ("extnamespace", I64),
            ("extrelocatable", BOOL),
            ("extversion", STRING),
            ("extconfig", OID_ARRAY),
            ("extcondition", ARRAY),
        ],
        "pg_class" => &[
            ("oid", I64),
            ("relname", STRING),
            ("relnamespace", I64),
            ("relkind", STRING),
            ("relsize", I64),
            ("reltuples", I64),
            ("reltype", I64),
            ("reloftype", I64),
            ("relowner", I64),
            ("relam", I64),
            ("relpages", I32),
            ("relallvisible", I32),
            ("reltoastrelid", I64),
            ("reltablespace", I64),
            ("relhasindex", BOOL),
            ("relisshared", BOOL),
            ("relpersistence", STRING),
            ("relnatts", I16),
            ("relchecks", I16),
            ("relhasrules", BOOL),
            ("relhastriggers", BOOL),
            ("relhassubclass", BOOL),
            ("relrowsecurity", BOOL),
            ("relforcerowsecurity", BOOL),
            ("relispopulated", BOOL),
            ("relreplident", STRING),
            ("relispartition", BOOL),
            ("relacl", ARRAY),
            ("reloptions", ARRAY),
            ("relpartbound", STRING),
            ("relfilenode", I64),
            ("relrewrite", I64),
            ("relfrozenxid", I64),
            ("relminmxid", I64),
        ],
        "pg_index" => &[
            ("indexrelid", I64),
            ("indrelid", I64),
            ("indnatts", I64),
            ("indisunique", BOOL),
            ("indisprimary", BOOL),
            ("indisvalid", BOOL),
            ("indisready", BOOL),
            ("indislive", BOOL),
            ("indpred", STRING),
            ("indexprs", STRING),
            ("indnkeyatts", I16),
            ("indnullsnotdistinct", BOOL),
            ("indisexclusion", BOOL),
            ("indimmediate", BOOL),
            ("indisclustered", BOOL),
            ("indcheckxmin", BOOL),
            ("indisreplident", BOOL),
            ("indkey", INT2_ARRAY),
            // One operator class per key column, zero each: a key compares
            // by the engine's own rule for its type. What a catalogue query
            // needs of them is that two indexes over the same columns answer
            // the same.
            ("indclass", INT2_ARRAY),
            ("indoption", INT2_ARRAY),
            ("indcollation", INT2_ARRAY),
        ],
        // `partclass` and `partcollation` (oidvectors) as arrays, one zero
        // each: the key hashes by the engine's own rule, not an operator
        // class. No default partition, no key expressions.
        "pg_partitioned_table" => &[
            ("partrelid", I64),
            ("partstrat", STRING),
            ("partnatts", I16),
            ("partdefid", I64),
            ("partattrs", INT2_ARRAY),
            ("partclass", INT2_ARRAY),
            ("partcollation", INT2_ARRAY),
            ("partexprs", STRING),
        ],
        "pg_namespace" => &[
            ("oid", I64),
            ("nspname", STRING),
            ("nspowner", I64),
            ("nspacl", ARRAY),
        ],
        _ => return relations::columns_of(view),
    })
}

/// The roles a policy is for, as oids: 0, PUBLIC, makes the others idle.
fn policy_roles(model: &Model, roles: &[String]) -> Vec<i64> {
    if roles.is_empty() || roles.iter().any(|r| r.eq_ignore_ascii_case("public")) {
        return vec![0];
    }
    roles.iter().map(|role| model.roles.iter().find(|r| r.name == *role).map_or_else(|| oid_of(role), |r| r.oid)).collect()
}

fn am_oid(method: &str) -> i64 {
    match method {
        "hash" => 405,
        "gin" => 2742,
        "gist" => 783,
        "brin" => 3580,
        "hnsw" => HNSW_AM,
        _ => 403,
    }
}

/// The rows of a relation this module builds, `None` for one it does not.
pub(crate) fn rows_of(view: &str, model: &Model) -> Option<Vec<Vec<V>>> {
    Some(match view {
        "pg_type" => {
            let rows = type_rows_of(model);
            let names: HashMap<i64, (String, char)> =
                rows.iter().filter(|r| r.namespace == NS_CATALOG).map(|r| (r.oid, (r.name.clone(), r.typtype))).collect();
            // The function a type's values are read or written with.
            let function = |r: &TypeRow, way: &str| match r.typtype {
                _ if r.elem != 0 && r.name.starts_with('_') => format!("array_{way}"),
                // A domain is read as one, and written as its base type.
                'd' if matches!(way, "in" | "recv") => format!("domain_{way}"),
                'd' => match names.get(&r.base) {
                    Some((name, _)) if name.starts_with('_') => format!("array_{way}"),
                    Some((name, kind)) => built_in::type_function(name, *kind, way),
                    None => format!("enum_{way}"),
                },
                kind => built_in::type_function(&r.name, kind, way),
            };
            rows
            .into_iter()
            .map(|r| {
                let array = r.elem != 0 && r.name.starts_with('_');
                let (modifier_in, modifier_out) = typmod_functions(&r.name);
                vec![
                    V::I(r.oid),
                    t(&r.name),
                    V::I(r.namespace),
                    V::I(BOOTSTRAP_ROLE),
                    V::I(r.len),
                    V::B(r.len > 0 && r.len <= 8),
                    t(r.typtype.to_string()),
                    t(r.category.to_string()),
                    V::B(matches!(r.oid, 16 | 25 | 701 | 1184 | 1186 | 869)),
                    V::B(true),
                    t(if r.oid == 603 { ";" } else { "," }),
                    V::I(r.relation),
                    V::I(r.elem),
                    V::I(r.array),
                    // An array type's are `array_in` / `array_out`, as in
                    // PostgreSQL: pgjdbc's type cache tells arrays by
                    // `typinput = 'array_in'::regproc`.
                    t(function(&r, "in")),
                    t(function(&r, "out")),
                    t(function(&r, "recv")),
                    t(function(&r, "send")),
                    t(alignment(r.len)),
                    t(if r.len == -1 { "x" } else { "p" }),
                    V::B(r.not_null),
                    V::I(r.base),
                    V::I(r.base_typmod),
                    V::I(0),
                    V::I(r.collation),
                    r.default.as_ref().map_or(V::N, |d| t(crate::core::rql::sequence_catalog::as_catalogued(d))),
                    t(match r.typtype {
                        _ if array => "array_subscript_handler",
                        'b' => built_in::subscript_function(&r.name),
                        _ => "-",
                    }),
                    t(modifier_in),
                    t(modifier_out),
                    t(if array { "array_typanalyze" } else { built_in::analyze_function(&r.name, r.typtype) }),
                    r.default.as_ref().map_or(V::N, |d| t(crate::core::rql::sequence_catalog::as_catalogued(d))),
                    V::N,
                ]
            })
            .collect()
        }
        "pg_proc" => {
            let mut rows: Vec<Vec<V>> = built_in::function_rows(model);
            for p in &model.procs {
                // `proargnames` holds every parameter's name, or is NULL
                // when none has one; `RETURNS TABLE` adds its columns, mode
                // `t`, after the parameters.
                let every: Vec<(char, &String, i64)> = p
                    .declared
                    .iter()
                    .map(|(mode, name, oid)| (*mode, name, *oid))
                    .chain(p.table_columns.iter().map(|(name, oid)| ('t', name, *oid)))
                    .collect();
                let names: Vec<String> = every.iter().map(|(_, name, _)| name.to_string()).collect();
                let (types, modes) = if every.iter().all(|(mode, ..)| *mode == 'i') {
                    (V::N, V::N)
                } else {
                    (V::A(every.iter().map(|(.., oid)| *oid).collect()), V::TA(every.iter().map(|(mode, ..)| mode.to_string()).collect()))
                };
                let given = p.given_oids();
                rows.push(vec![
                    V::I(p.oid),
                    t(&p.name),
                    V::I(p.schema().0),
                    V::I(p.owner),
                    V::I(p.language_oid()),
                    t(p.kind),
                    V::I(p.result_oid),
                    V::B(p.returns_set),
                    V::I(given.len() as i64),
                    t(given.iter().map(i64::to_string).collect::<Vec<_>>().join(" ")),
                    t(p.volatility.to_string()),
                    t(&p.body),
                    V::B(p.definer),
                    V::B(p.strict),
                    t(p.cost()),
                    t(p.rows()),
                    V::I(p.variadic),
                    t("-"),
                    V::B(p.planning.leakproof),
                    t(p.parallel()),
                    V::I(p.defaults.len() as i64),
                    types,
                    modes,
                    if names.iter().all(String::is_empty) { V::N } else { V::TA(names) },
                    if p.defaults.is_empty() { V::N } else { t(p.defaults.join(", ")) },
                    V::N,
                    V::N,
                    V::N,
                    array_or_null(p.settings.clone()),
                    array_or_null(p.acl.clone()),
                ]);
            }
            rows
        }
        "pg_range" => RANGES
            .iter()
            .map(|(r, sub, multi)| {
                vec![
                    V::I(*r),
                    V::I(*sub),
                    V::I(*multi),
                    V::I(0),
                    V::I(0),
                    t("-"),
                    t("-"),
                ]
            })
            .collect(),
        "pg_attribute" => {
            // Most databases have none, and each column would read the ACL.
            let column_grants = model.acl.iter().any(|a| a.privilege.contains(':'));
            let mut rows = Vec::new();
            for rel in model.listed() {
                let of_indexes = rel.indexes.iter().flat_map(|i| i.columns(&rel.columns).into_iter().map(move |c| (i.oid, std::borrow::Cow::Owned(c))));
                for (oid, c) in rel.columns.iter().map(|c| (rel.oid, std::borrow::Cow::Borrowed(c))).chain(of_indexes) {
                    let of_a_table = oid == rel.oid;
                    rows.push(vec![
                        V::I(oid),
                        t(&c.name),
                        V::I(c.type_oid),
                        V::I(c.len),
                        V::I(c.attnum),
                        V::I(c.typmod),
                        V::I(i64::from(objects::is_array_type(c.type_oid))),
                        V::B(c.not_null),
                        V::B(c.default.is_some()),
                        V::B(false),
                        t(c.identity),
                        t(c.generated),
                        V::B(false),
                        V::B(true),
                        V::I(0),
                        V::I(c.collation),
                        V::I(-1),
                        t(if c.len > 0 { "p" } else { "x" }),
                        t(&c.compression),
                        V::B(c.len > 0 && c.len <= 8),
                        t(alignment(c.len)),
                        if column_grants && of_a_table { array_or_null(model.column_acl(model.name_kept(rel), &c.name)) } else { V::N },
                        V::N,
                        V::N,
                        V::N,
                    ]);
                }
            }
            rows
        }
        "pg_attrdef" => model
            .listed()
            .flat_map(|rel| {
                rel.columns.iter().filter_map(move |c| {
                    c.default.as_ref().map(|d| {
                        vec![
                            V::I(oid_of(&format!("{}.{}.def", model.name_kept(rel), c.name))),
                            V::I(rel.oid),
                            V::I(c.attnum),
                            t(crate::core::rql::sequence_catalog::as_catalogued(d)),
                        ]
                    })
                })
            })
            .collect(),
        "table_privileges" | "role_table_grants" => model
            .grants
            .iter()
            .filter(|g| g.kind == "TABLE")
            .map(|g| {
                let (schema, name) = model.name_listed(&g.object);
                vec![
                    t(&g.grantor),
                    t(&g.grantee),
                    t(&model.database),
                    t(schema),
                    t(name),
                    t(&g.privilege),
                    t(if g.grantable { "YES" } else { "NO" }),
                    t(if g.privilege == "SELECT" { "YES" } else { "NO" }),
                ]
            })
            .collect(),
        "column_privileges" | "role_column_grants" => model
            .column_grants
            .iter()
            .map(|(g, column)| {
                let (schema, name) = model.name_listed(&g.object);
                vec![
                    t(&g.grantor),
                    t(&g.grantee),
                    t(&model.database),
                    t(schema),
                    t(name),
                    t(column),
                    t(&g.privilege),
                    t(if g.grantable { "YES" } else { "NO" }),
                ]
            })
            .collect(),
        // USAGE on sequences, as PostgreSQL lists it there; their SELECT
        // and UPDATE are in no information_schema view.
        "usage_privileges" => model
            .grants
            .iter()
            .filter(|g| g.kind == "SEQUENCE" && g.privilege == "USAGE")
            .map(|g| {
                vec![
                    t(&g.grantor),
                    t(&g.grantee),
                    t(&model.database),
                    t("public"),
                    t(&g.object),
                    t("SEQUENCE"),
                    t("USAGE"),
                    t(if g.grantable { "YES" } else { "NO" }),
                ]
            })
            .collect(),
        "routine_privileges" => model
            .grants
            .iter()
            .filter(|g| matches!(g.kind, "FUNCTION" | "PROCEDURE"))
            .map(|g| {
                vec![
                    t(&g.grantor),
                    t(&g.grantee),
                    t(&model.database),
                    t("public"),
                    t(&g.object),
                    t(&model.database),
                    t("public"),
                    t(&g.object),
                    t("EXECUTE"),
                    t(if g.grantable { "YES" } else { "NO" }),
                ]
            })
            .collect(),
        "table_constraints" => {
            let mut rows = Vec::new();
            for rel in model.rels.iter().filter(|r| matches!(r.kind, "r" | "p")) {
                for c in &rel.constraints {
                    let kind = match c.contype {
                        "p" => "PRIMARY KEY",
                        "u" => "UNIQUE",
                        "f" => "FOREIGN KEY",
                        // (A `NOT NULL` too, as the standard has it.)
                        "c" | "n" => "CHECK",
                        _ => continue,
                    };
                    rows.push(vec![
                        t(&model.database),
                        t("public"),
                        t(&c.name),
                        t(&model.database),
                        t("public"),
                        t(&rel.name),
                        t(kind),
                        t(if c.deferral.deferrable() { "YES" } else { "NO" }),
                        t(if c.deferral.initially_deferred() { "YES" } else { "NO" }),
                        t(if c.enforced() { "YES" } else { "NO" }),
                        match c.contype {
                            "u" if rel.indexes.iter().any(|i| i.oid == c.index && i.nulls_equal) => t("NO"),
                            "u" => t("YES"),
                            _ => V::N,
                        },
                    ]);
                }
            }
            rows
        }
        // Each column of a PRIMARY KEY, UNIQUE or FOREIGN KEY constraint,
        // in key order; a foreign key's column with the position of the
        // column it references within the referenced key.
        "key_column_usage" => {
            let mut rows = Vec::new();
            for rel in model.rels.iter().filter(|r| matches!(r.kind, "r" | "p")) {
                for c in rel.constraints.iter().filter(|c| matches!(c.contype, "p" | "u" | "f")) {
                    let referenced = (c.contype == "f").then(|| referenced_key(model, c)).flatten();
                    for (i, attnum) in c.keys.iter().enumerate() {
                        let Some(column) = rel.columns.iter().find(|col| col.attnum == *attnum) else {
                            continue;
                        };
                        let position = match (&referenced, c.foreign_keys.get(i)) {
                            (Some(key), Some(parent)) => {
                                key.keys.iter().position(|k| k == parent).map_or(V::N, |p| V::I(p as i64 + 1))
                            }
                            _ => V::N,
                        };
                        rows.push(vec![
                            t(&model.database),
                            t("public"),
                            t(&c.name),
                            t(&model.database),
                            t("public"),
                            t(&rel.name),
                            t(&column.name),
                            V::I(i as i64 + 1),
                            position,
                        ]);
                    }
                }
            }
            rows
        }
        "referential_constraints" => {
            let rule = |code: &str| match code {
                "r" => "RESTRICT",
                "c" => "CASCADE",
                "n" => "SET NULL",
                "d" => "SET DEFAULT",
                _ => "NO ACTION",
            };
            let mut rows = Vec::new();
            for rel in model.rels.iter().filter(|r| matches!(r.kind, "r" | "p")) {
                for c in rel.constraints.iter().filter(|c| c.contype == "f") {
                    let key = referenced_key(model, c);
                    let unique = |v: &str| if key.is_some() { t(v) } else { V::N };
                    rows.push(vec![
                        t(&model.database),
                        t("public"),
                        t(&c.name),
                        unique(&model.database),
                        unique("public"),
                        key.map_or(V::N, |k| t(&k.name)),
                        t(if c.match_type == "f" { "FULL" } else { "NONE" }),
                        t(rule(c.on_update)),
                        t(rule(c.on_delete)),
                    ]);
                }
            }
            rows
        }
        "pg_rdb_search_columns" => model
            .rels
            .iter()
            .flat_map(|rel| {
                rel.search.iter().map(move |(column, configuration, embedding, declaration, pending)| {
                    vec![t(&rel.name), t(column), t(*configuration), t(*embedding), t(declaration), pending.map_or(V::N, V::I)]
                })
            })
            .collect(),
        "pg_rdb_constraint_keys" => model
            .rels
            .iter()
            .flat_map(|rel| rel.constraints.iter())
            .flat_map(|c| {
                let len = c.keys.len().max(c.foreign_keys.len());
                (0..len).map(move |i| {
                    vec![
                        V::I(c.oid),
                        V::I(i as i64 + 1),
                        c.keys.get(i).map_or(V::N, |k| V::I(*k)),
                        c.foreign_keys.get(i).map_or(V::N, |k| V::I(*k)),
                    ]
                })
            })
            .collect(),
        "pg_constraint" => model
            .listed()
            .flat_map(|rel| {
                let (schema, _) = model.schema_of(rel);
                rel.constraints.iter().map(move |c| {
                    vec![
                        V::I(c.oid),
                        t(&c.name),
                        V::I(schema),
                        t(c.contype),
                        V::B(c.deferral.deferrable()),
                        V::B(c.deferral.initially_deferred()),
                        V::B(c.validated()),
                        V::I(rel.oid),
                        V::I(0),
                        V::I(c.index),
                        V::I(0),
                        V::I(c.foreign_table),
                        t(if c.contype == "f" { c.on_update } else { " " }),
                        t(if c.contype == "f" { c.on_delete } else { " " }),
                        t(if c.contype == "f" { c.match_type } else { " " }),
                        V::B(true),
                        V::I(0),
                        // What no table that inherits would have: a key.
                        V::B(matches!(c.contype, "p" | "u" | "f" | "x")),
                        if c.keys.is_empty() {
                            V::N
                        } else {
                            V::A(c.keys.clone())
                        },
                        if c.foreign_keys.is_empty() {
                            V::N
                        } else {
                            V::A(c.foreign_keys.clone())
                        },
                        c.expression.as_ref().map_or(V::N, t),
                        V::N,
                        V::N,
                        V::N,
                        if c.delete_columns.is_empty() { V::N } else { V::A(c.delete_columns.clone()) },
                        if c.operators.is_empty() { V::N } else { V::A(c.operators.clone()) },
                        V::B(c.enforced()),
                        V::B(false),
                    ]
                })
            })
            // A domain's: `contypid` names it, and no table.
            .chain(model.domain_constraints().map(|(domain, oid, name, expression)| {
                vec![
                    V::I(domain_constraint_oid(domain, &name)),
                    t(&name),
                    V::I(NS_PUBLIC),
                    t(if expression.is_some() { "c" } else { "n" }),
                    V::B(false),
                    V::B(false),
                    V::B(model.domain_check_is_valid(domain, &name)),
                    V::I(0),
                    V::I(oid),
                    V::I(0),
                    V::I(0),
                    V::I(0),
                    t(" "),
                    t(" "),
                    t(" "),
                    V::B(true),
                    V::I(0),
                    V::B(false),
                    V::N,
                    V::N,
                    expression.map_or(V::N, |e| t(model.domain_check_printed(oid, e).0)),
                    V::N,
                    V::N,
                    V::N,
                    V::N,
                    V::N,
                    V::B(true),
                    V::B(false),
                ]
            }))
            .collect(),
        "pg_am" => [
            (2, "heap", "heap_tableam_handler", "t"),
            (403, "btree", "bthandler", "i"),
            (405, "hash", "hashhandler", "i"),
            (783, "gist", "gisthandler", "i"),
            (2742, "gin", "ginhandler", "i"),
            (4000, "spgist", "spghandler", "i"),
            (3580, "brin", "brinhandler", "i"),
            (HNSW_AM, "hnsw", "hnswhandler", "i"),
            #[cfg(feature = "columnar")]
            (COLUMNAR_AM, "columnar", "columnar_tableam_handler", "t"),
            (COLUMN_ONLY_AM, "column_only", "column_only_tableam_handler", "t"),
        ]
        .iter()
        .map(|(oid, name, handler, kind)| vec![V::I(*oid), t(*name), t(*handler), t(*kind)])
        .collect(),
        "pg_roles" => model
            .roles
            .iter()
            .map(|r| {
                vec![
                    t(&r.name),
                    V::B(r.superuser),
                    V::B(true),
                    V::B(r.superuser || r.create_role),
                    V::B(r.superuser || r.create_db),
                    V::B(r.login),
                    V::B(r.superuser),
                    V::I(r.conn_limit),
                    t("********"),
                    r.valid_until_us.map_or(V::N, |us| t(crate::core::value_codec::format_timestamp_us(us))),
                    V::B(r.superuser || r.bypass_rls),
                    if r.config.is_empty() { V::N } else { V::TA(r.config.clone()) },
                    V::I(r.oid),
                ]
            })
            .collect(),
        "pg_authid" => model
            .roles
            .iter()
            .map(|r| {
                vec![
                    V::I(r.oid),
                    t(&r.name),
                    V::B(r.superuser),
                    V::B(true),
                    V::B(r.superuser || r.create_role),
                    V::B(r.superuser || r.create_db),
                    V::B(r.login),
                    V::B(r.superuser),
                    V::B(r.superuser || r.bypass_rls),
                    V::I(r.conn_limit),
                    V::N,
                    r.valid_until_us.map_or(V::N, |us| t(crate::core::value_codec::format_timestamp_us(us))),
                ]
            })
            .collect(),
        "pg_default_acl" => model
            .default_acl_rows()
            .map(|(oid, role, schema, kind, items)| vec![V::I(oid), V::I(role), V::I(schema), t(kind), V::TA(items.to_vec())])
            .collect(),
        "pg_auth_members" => model
            .memberships
            .iter()
            .enumerate()
            .map(|(i, m)| {
                vec![
                    V::I(AUTH_MEMBERS_OID_BASE + i as i64),
                    V::I(m.roleid),
                    V::I(m.member),
                    V::I(m.grantor),
                    V::B(m.admin),
                    V::B(m.inherit),
                    V::B(m.set),
                ]
            })
            .collect(),
        "pg_user" => model
            .roles
            .iter()
            .filter(|r| r.login)
            .map(|r| {
                vec![
                    t(&r.name),
                    V::I(r.oid),
                    V::B(r.superuser || r.create_db),
                    V::B(r.superuser),
                    V::B(r.superuser),
                    V::B(r.superuser),
                    t("********"),
                    r.valid_until_us.map_or(V::N, |us| t(crate::core::value_codec::format_timestamp_us(us))),
                    V::N,
                ]
            })
            .collect(),
        // The default parser is PostgreSQL's 3722.
        "pg_ts_config" => crate::core::text_search::Config::all()
            .into_iter()
            .map(|(oid, name)| vec![V::I(oid), t(name), V::I(NS_CATALOG), V::I(BOOTSTRAP_ROLE), V::I(3722)])
            .collect(),
        "pg_collation" => [(100, "default", "d"), (950, "C", "c"), (951, "POSIX", "c")]
            .iter()
            .map(|(oid, name, provider)| {
                let locale = if *oid == 100 { V::N } else { t(*name) };
                vec![
                    V::I(*oid),
                    t(*name),
                    V::I(NS_CATALOG),
                    V::I(BOOTSTRAP_ROLE),
                    t(*provider),
                    V::B(true),
                    V::I(-1),
                    locale.clone(),
                    locale,
                    V::N,
                    V::N,
                    V::N,
                ]
            })
            .chain(model.types.collations.iter().map(|c| {
                // An operating system's is `collcollate`, any other the locale.
                let of = |provided: bool| if provided { t(&c.locale) } else { V::N };
                vec![
                    V::I(collation_oid(&c.name)),
                    t(&c.name),
                    V::I(NS_PUBLIC),
                    V::I(collation_owner(model, &c.name)),
                    t(c.provider),
                    V::B(c.strength.is_binary()),
                    V::I(-1),
                    of(c.provider == "c"),
                    of(c.provider == "c"),
                    of(c.provider != "c"),
                    V::N,
                    V::N,
                ]
            }))
            .collect(),
        "pg_tablespace" => vec![
            vec![V::I(1663), t("pg_default"), V::I(BOOTSTRAP_ROLE), V::N, V::N],
            vec![V::I(1664), t("pg_global"), V::I(BOOTSTRAP_ROLE), V::N, V::N],
        ],
        "pg_namespace" => vec![
            vec![
                V::I(NS_CATALOG),
                t("pg_catalog"),
                V::I(BOOTSTRAP_ROLE),
                V::N,
            ],
            // Owned by `pg_database_owner`, as PostgreSQL 15 on creates it,
            // until `ALTER SCHEMA public OWNER TO`; its ACL says whether
            // PUBLIC may create in it.
            vec![
                V::I(NS_PUBLIC),
                t("public"),
                V::I(model.public_schema.0),
                V::TA(model.public_schema.1.clone()),
            ],
            vec![
                V::I(NS_INFORMATION_SCHEMA),
                t("information_schema"),
                V::I(BOOTSTRAP_ROLE),
                V::N,
            ],
        ]
        .into_iter()
        // That of the session's temporary tables and functions, while it has any.
        .chain((!model.temporaries.is_empty() || model.procs.iter().any(|p| p.temporary)).then(|| {
            use crate::core::rql::own_temporaries::{SCHEMA, SCHEMA_OID};
            vec![V::I(SCHEMA_OID), t(SCHEMA), V::I(BOOTSTRAP_ROLE), V::N]
        }))
        .collect(),
        "pg_tables" => model
            .listed()
            .filter(|rel| matches!(rel.kind, "r" | "p"))
            .map(|rel| {
                vec![
                    t(if model.schema_of(rel).0 == NS_PUBLIC { "public" } else { crate::core::rql::own_temporaries::SCHEMA }),
                    t(&rel.name),
                    model.role_name(rel.owner).map_or(V::N, |name| t(&name)),
                    V::N,
                    V::B(!rel.indexes.is_empty()),
                    V::B(false),
                    V::B(model.triggers.iter().any(|t| t.table == model.name_kept(rel))),
                    V::B(rel.rls.0),
                ]
            })
            .collect(),
        "pg_class" => {
            let mut rows = Vec::new();
            // A foreign key's triggers sit on both its tables: `psql` before
            // 18 shows a table's keys only where it has triggers.
            let keys = || model.listed().flat_map(|r| r.constraints.iter().filter(|c| c.contype == "f").map(move |c| (r.oid, c.foreign_table)));
            let keyed: ahash::HashSet<i64> = keys().flat_map(|(of, to)| [of, to]).collect();
            for rel in model.listed() {
                let (schema, persistence) = model.schema_of(rel);
                rows.push(vec![
                    V::I(rel.oid),
                    t(&rel.name),
                    V::I(schema),
                    t(rel.kind),
                    V::I(rel.bytes),
                    V::I(rel.tuples),
                    // (`pg_type` lists no row type of a temporary table.)
                    V::I(if persistence == "t" { 0 } else { row_type(rel) }),
                    V::I(0),
                    V::I(rel.owner),
                    V::I(if rel.column_only { COLUMN_ONLY_AM } else if rel.columnar { COLUMNAR_AM } else if matches!(rel.kind, "r" | "m") { 2 } else { 0 }),
                    V::I(rel.bytes / 8192),
                    V::I(0),
                    V::I(0),
                    V::I(0),
                    V::B(!rel.indexes.is_empty()),
                    V::B(false),
                    t(persistence),
                    V::I(rel.columns.len() as i64),
                    V::I(rel.constraints.iter().filter(|c| c.contype == "c").count() as i64),
                    V::B(false),
                    V::B(keyed.contains(&rel.oid) || model.triggers.iter().any(|t| t.table == model.name_kept(rel))),
                    V::B(false),
                    V::B(rel.rls.0),
                    V::B(rel.rls.1),
                    V::B(true),
                    t(rel.replica.0),
                    V::B(false),
                    if rel.acl.is_empty() { V::N } else { V::TA(rel.acl.clone()) },
                    if rel.options.is_empty() { V::N } else { V::TA(rel.options.clone()) },
                    V::N,
                    // A relation is named by its oid here, and keeps it; a
                    // view has no file. No row is frozen, so there is no
                    // frozen transaction: 0, PostgreSQL's invalid one.
                    V::I(if rel.kind == "v" { 0 } else { rel.oid }),
                    V::I(0),
                    V::I(0),
                    V::I(0),
                ]);
                for index in &rel.indexes {
                    rows.push(vec![
                        V::I(index.oid),
                        t(&index.name),
                        V::I(schema),
                        t("i"),
                        V::I(0),
                        V::I(rel.tuples),
                        V::I(0),
                        V::I(0),
                        V::I(rel.owner),
                        V::I(am_oid(index.method)),
                        V::I(0),
                        V::I(0),
                        V::I(0),
                        V::I(0),
                        V::B(false),
                        V::B(false),
                        t(persistence),
                        V::I(index.attributes().len() as i64),
                        V::I(0),
                        V::B(false),
                        V::B(false),
                        V::B(false),
                        V::B(false),
                        V::B(false),
                        V::B(true),
                        t("n"),
                        V::B(false),
                        V::N,
                        V::N,
                        V::N,
                        V::I(index.oid),
                        V::I(0),
                        V::I(0),
                        V::I(0),
                    ]);
                }
            }
            rows
        }
        "pg_index" => model
            .listed()
            .flat_map(|rel| {
                rel.indexes.iter().map(move |i| {
                    vec![
                        V::I(i.oid),
                        V::I(rel.oid),
                        V::I(i.attributes().len() as i64),
                        V::B(i.unique),
                        V::B(i.primary),
                        V::B(true),
                        V::B(i.ready),
                        V::B(true),
                        // A partial index's predicate; NULL for any other,
                        // as PostgreSQL has it (the empty string made
                        // `indpred IS NOT NULL` true of every index).
                        i.predicate.as_ref().map_or(V::N, t),
                        i.expressions().map_or(V::N, t),
                        V::I(i.keys.len() as i64),
                        V::B(i.nulls_equal),
                        V::B(rel.constraints.iter().any(|c| c.contype == "x" && c.index == i.oid)),
                        V::B(!rel.constraints.iter().any(|c| c.index == i.oid && c.contype != "f" && c.deferral.deferrable())),
                        V::B(false),
                        V::B(false),
                        V::B(rel.replica_index() == Some(i.oid)),
                        V::A(i.attributes()),
                        V::A(vec![0; i.keys.len()]),
                        V::A(i.options()),
                        V::A(vec![0; i.keys.len()]),
                    ]
                })
            })
            .collect(),
        "pg_partitioned_table" => model
            .rels
            .iter()
            .filter(|rel| rel.kind == "p")
            .map(|rel| {
                vec![
                    V::I(rel.oid),
                    t("h"),
                    V::I(rel.partition_key.len() as i64),
                    V::I(0),
                    V::A(rel.partition_key.clone()),
                    V::A(vec![0; rel.partition_key.len()]),
                    V::A(vec![0; rel.partition_key.len()]),
                    V::N,
                ]
            })
            .collect(),
        "pg_enum" => model
            .types
            .enums
            .iter()
            .flat_map(|e| {
                let base = 2_000_000_000 + ((e.oid() - 900_000_000) / 2 % 30_000_000) * 64;
                e.labels.iter().enumerate().map(move |(i, label)| {
                    vec![V::I(base + i as i64), V::I(e.oid()), V::I((i + 1) as i64), V::W(label.clone())]
                })
            })
            .collect(),
        // In `polroles` 0 is PUBLIC; `polcmd` is the command's letter.
        "pg_policy" => model
            .policies
            .iter()
            .filter(|p| !model.is_anothers(&p.table))
            .map(|p| {
                let relid = model.listed_by(&p.table).map_or(0, |r| r.oid);
                let cmd = match p.command.as_str() {
                    "SELECT" => "r",
                    "INSERT" => "a",
                    "UPDATE" => "w",
                    "DELETE" => "d",
                    _ => "*",
                };
                vec![
                    V::I(policy_oid(&p.table, &p.name)),
                    t(&p.name),
                    V::I(relid),
                    t(cmd),
                    V::B(p.permissive),
                    V::A(policy_roles(model, &p.roles)),
                    p.using.as_ref().map_or(V::N, t),
                    p.check.as_ref().map_or(V::N, t),
                ]
            })
            .collect(),
        "pg_description" => model
            .descriptions
            .iter()
            .map(|(objoid, classoid, sub, text)| vec![V::I(*objoid), V::I(*classoid), V::I(i64::from(*sub)), V::W(text.clone())])
            .collect(),
        "pg_publication" => model
            .publications
            .iter()
            .map(|p| {
                vec![
                    V::I(publication_oid(&p.name)),
                    t(&p.name),
                    V::I(10),
                    V::B(p.all_tables),
                    V::B(true),
                    V::B(true),
                    V::B(true),
                    V::B(false),
                    V::B(false),
                ]
            })
            .collect(),
        "pg_publication_rel" => model
            .publications
            .iter()
            .flat_map(|p| {
                p.tables.iter().map(move |table| {
                    vec![
                        V::I(oid_of(&format!("pubrel:{}:{table}", p.name))),
                        V::I(publication_oid(&p.name)),
                        V::I(oid_of(table)),
                        V::N,
                        V::N,
                    ]
                })
            })
            .collect(),
        "pg_publication_tables" => model
            .publications
            .iter()
            .flat_map(|p| {
                let tables: Vec<String> = if p.all_tables {
                    model.rels.iter().filter(|r| r.kind == "r" || r.kind == "p").map(|r| r.name.clone()).collect()
                } else {
                    p.tables.clone()
                };
                tables.into_iter().map(move |table| vec![t(&p.name), t("public"), t(table), V::N, V::N])
            })
            .collect(),
        // Each trigger a client made. A foreign key's own are not listed: the
        // engine keeps it without any.
        "pg_trigger" => model
            .triggers
            .iter()
            .filter_map(|trigger| {
                let rel = model.listed_by(&trigger.table)?;
                let columns = trigger
                    .update_columns
                    .iter()
                    .filter_map(|n| rel.columns.iter().find(|c| c.name.eq_ignore_ascii_case(n)).map(|c| c.attnum))
                    .collect();
                // Each argument followed by a zero byte, as a `bytea` prints.
                let mut args = String::from("\\x");
                for arg in &trigger.args {
                    for byte in arg.bytes().chain([0]) {
                        args.push_str(&format!("{byte:02x}"));
                    }
                }
                Some(vec![
                    V::I(trigger_oid(&trigger.table, &trigger.name)),
                    V::I(rel.oid),
                    V::I(0),
                    t(&trigger.name),
                    V::I(routine_oid(&trigger.function, &[])),
                    V::I(objects::trigger_type(trigger)),
                    t(if trigger.disabled { "D" } else { "O" }),
                    V::B(false),
                    V::I(0),
                    V::I(0),
                    V::I(0),
                    V::B(false),
                    V::B(false),
                    V::I(trigger.args.len() as i64),
                    V::A(columns),
                    t(args),
                    if trigger.when.is_empty() { V::N } else { t(format!("({})", crate::core::rql::overloads::uncoded(&trigger.when))) },
                    trigger.old_table.as_ref().map_or(V::N, |name| t(name)),
                    trigger.new_table.as_ref().map_or(V::N, |name| t(name)),
                ])
            })
            .collect(),
        "pg_statistic_ext"
        | "pg_publication_namespace"
        | "pg_rewrite"
        | "pg_extension" => Vec::new(),
        // A column's sequence depends on its column: `a` for a SERIAL's
        // (`OWNED BY`), `i` for an identity's. Nothing else is recorded.
        "pg_depend" => model
            .owned_sequences
            .iter()
            .map(|(sequence, table, attnum, identity)| {
                vec![
                    V::I(PG_CLASS_OID),
                    V::I(*sequence),
                    V::I(0),
                    V::I(PG_CLASS_OID),
                    V::I(*table),
                    V::I(*attnum),
                    t(if *identity { "i" } else { "a" }),
                ]
            })
            .collect(),
        _ => return relations::rows_of(view, model),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    /// `origin_columns` is `table_columns` cut to what a RowDescription
    /// reads: the same numbers, names, types and modifiers, column for
    /// column, over NULL flags, a dropped column, typmods, defaults, an
    /// identity and a generated column.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn origin_columns_are_table_columns_cut_down() {
        use crate::core::rql::lexer_s1::recognize_query_purpose;
        let dir = std::env::temp_dir().join(format!("origin_columns_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let db = rclite::Arc::new(crate::core::database::Database::new_with_backend(&dir.to_string_lossy(), true).await);
        for sql in [
            "CREATE TABLE oc (id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY, name VARCHAR(20), \
             price NUMERIC(10, 2) NOT NULL DEFAULT 0, at TIMESTAMP(3), gone INT, note TEXT, \
             doubled BIGINT GENERATED ALWAYS AS (id * 2) STORED, flag BOOLEAN)",
            "ALTER TABLE oc DROP COLUMN gone",
            "ALTER TABLE oc ADD COLUMN later CHAR(4)",
        ] {
            let reply = crate::core::rql::executor::execute(recognize_query_purpose(sql).unwrap(), db.clone()).await;
            assert!(reply.first() != Some(&3), "{sql}: {}", String::from_utf8_lossy(&reply));
        }
        let relation = db.relation("oc").unwrap();
        let schema = relation.schema();
        let full: Vec<OriginColumn> = table_columns(&schema)
            .into_iter()
            .map(|c| OriginColumn { attnum: c.attnum, name: c.name, type_oid: c.type_oid, typmod: c.typmod })
            .collect();
        assert_eq!(origin_columns(&schema), full);
        assert_eq!(full.len(), 8, "{full:?}");
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Catches a size function that looks its argument up as written.
    #[test]
    fn a_size_function_reads_a_qualified_or_quoted_name() {
        assert_eq!(relation_argument("customers"), "customers");
        assert_eq!(relation_argument("public.Customers"), "customers");
        // `"a.b"` without its quotes, as it is stored: no schema `a` is known.
        assert_eq!(relation_argument("a.b"), "a_0x2e_b");
        let stored = "Mixed Case".replace(' ', crate::core::sql_scan::SPACE_IN_NAME);
        for text in ["Mixed Case", "public.\"Mixed Case", "public\".\"Mixed Case", "\"Mixed Case\""] {
            assert_eq!(relation_argument(text), stored, "{text}");
        }
    }

    #[test]
    fn format_type_writes_modifiers_as_postgresql_does() {
        // Oid 0 is no type; it was `vector[]`, a type with no array type.
        assert_eq!(format_type(0, None), None);
        assert_eq!(
            format_type(1043, Some(24)).as_deref(),
            Some("character varying(20)")
        );
        assert_eq!(
            format_type(1043, Some(-1)).as_deref(),
            Some("character varying")
        );
        assert_eq!(
            format_type(1700, Some(((10 << 16) | 2) + 4)).as_deref(),
            Some("numeric(10,2)")
        );
        assert_eq!(
            format_type(1114, Some(3)).as_deref(),
            Some("timestamp(3) without time zone")
        );
        assert_eq!(format_type(1560, Some(3)).as_deref(), Some("bit(3)"));
        assert_eq!(format_type(1562, Some(5)).as_deref(), Some("bit varying(5)"));
        assert_eq!(format_type(1562, Some(-1)).as_deref(), Some("bit varying"));
        // With no length it is not the `bit(1)` that `bit` declares.
        assert_eq!(format_type(1560, Some(-1)).as_deref(), Some("\"bit\""));
        assert_eq!(format_type(1560, None).as_deref(), Some("bit"));
        assert_eq!(format_type(1007, None).as_deref(), Some("integer[]"));
        assert_eq!(format_type(20, Some(-1)).as_deref(), Some("bigint"));
        assert_eq!(format_type(3802, None).as_deref(), Some("jsonb"));
        assert_eq!(format_type(424242, None), None);
    }

    /// A session's temporary tables are in no model other sessions read.
    #[tokio::test]
    async fn temporaries_are_published_to_their_session_alone() {
        use crate::core::rql::own_temporaries;
        let mut model = full_model();
        model.temporaries = vec![Rel { name: "mine".to_string(), oid: 77_777, ..model.rels[0].clone() }];
        let database = 0xdead_beef_7777;
        let own: own_temporaries::Own = std::sync::Arc::from(vec![("mine".to_string(), "real".to_string())]);
        own_temporaries::listing(Some(own), async {
            publish(database, StdArc::new(model));
            assert_eq!(named_oid("mine"), Some(77_777));
        })
        .await;
        assert!(own_temporaries::kept_model().is_none());
        let others = MODELS.lock().unwrap().as_mut().unwrap().remove(&database).unwrap();
        assert!(others.temporaries.is_empty() && others.rels.len() == 3);
    }

    /// A model holding one of each object.
    fn full_model() -> Model {
        use crate::core::rql::{domains::Domain, triggers, user_types::EnumType};
        let column = |attnum: i64, name: &str| Column {
            attnum,
            name: name.to_string(),
            type_oid: 23,
            typmod: -1,
            len: 4,
            not_null: true,
            default: Some("0".to_string()),
            identity: "",
            generated: "",
            collation: 0,
            compression: String::new(),
        };
        let rel = |name: &str, kind: &'static str| Rel {
            oid: oid_of(name),
            name: name.to_string(),
            kind,
            owner: BOOTSTRAP_ROLE,
            columns: vec![column(1, "id"), column(2, "note")],
            indexes: Vec::new(),
            constraints: Vec::new(),
            bytes: 8192,
            index_bytes: 0,
            tuples: 1,
            partition_key: Vec::new(),
            options: Vec::new(),
            acl: Vec::new(),
            rls: (false, false),
            replica: ("d", Vec::new(), String::new()),
            search: Vec::new(),
            columnar: false,
            column_only: false,
        };
        let mut table = rel("orders", "r");
        table.indexes.push(Index {
            included: Vec::new(),
            expression_types: Vec::new(),
            nulls_equal: false,
            oid: index_oid("orders", "orders_pkey"),
            name: "orders_pkey".to_string(),
            unique: true,
            primary: true,
            ready: true,
            keys: vec![1],
            method: "btree",
            definition: "CREATE UNIQUE INDEX orders_pkey ON public.orders USING btree (id)".to_string(),
            predicate: None,
        });
        table.constraints.push(Constraint {
            oid: constraint_oid("orders", "orders_note_check"),
            name: "orders_note_check".to_string(),
            contype: "c",
            index: 0,
            keys: vec![2],
            foreign_table: 0,
            foreign_keys: Vec::new(),
            on_update: "a",
            on_delete: "a",
            match_type: " ",
            foreign_columns: Vec::new(),
            definition: "CHECK ((note >= 0))".to_string(),
            expression: Some("(note >= 0)".to_string()),
            delete_columns: Vec::new(),
            deferral: Default::default(),
            operators: Vec::new(),
        });
        Model {
            database: "shop".to_string(),
            rels: vec![table, rel("big_orders", "v"), rel("ticket_no", "S")],
            temporaries: Vec::new(),
            real_names: Vec::new(),
            unenforced_of_temporaries: Vec::new(),
            roles: vec![RoleRow {
                oid: BOOTSTRAP_ROLE,
                name: "postgres".to_string(),
                superuser: true,
                login: true,
                create_role: true,
                create_db: true,
                conn_limit: -1,
                valid_until_us: None,
                config: vec!["work_mem=1MB".to_string()],
                bypass_rls: true,
            }],
            types: UserTypes {
                enums: vec![EnumType { name: "mood".to_string(), labels: vec!["sad".to_string(), "ok".to_string()] }],
                domains: vec![Domain {
                    name: "email".to_string(),
                    base: "varchar(80)".to_string(),
                    not_null: false,
                    default: None,
                    checks: vec![("email_check".to_string(), "VALUE LIKE '%@%'".to_string())],
                    not_valid: Vec::new(),
                }],
                collations: Vec::new(),
                collated: Vec::new(),
            },
            procs: vec![ProcRow {
                oid: routine_oid("add_vat", &["numeric".to_string()]),
                name: "add_vat".to_string(),
                temporary: false,
                key: "@function:add_vat".to_string(),
                owner: BOOTSTRAP_ROLE,
                acl: Vec::new(),
                kind: "f",
                result: "TABLE(total numeric)".to_string(),
                result_oid: 1700,
                arguments: "x numeric".to_string(),
                identity: "x numeric".to_string(),
                defaults: Vec::new(),
                variadic: 0,
                declared: vec![('i', "x".to_string(), 1700)],
                arg_oids: vec![1700],
                arg_names: vec!["x".to_string()],
                arg_modes: String::new(),
                table_columns: vec![("total".to_string(), 1700)],
                returns_set: true,
                language: "sql".to_string(),
                body: "SELECT x * 1.2".to_string(),
                strict: true,
                definer: false,
                volatility: 'i',
                settings: vec!["search_path=public, pg_temp".to_string()],
                planning: Default::default(),
            }],
            triggers: vec![triggers::TriggerDef {
                name: "orders_touch".to_string(),
                table: "orders".to_string(),
                timing: triggers::Timing::Before,
                events: vec![triggers::Event::Update, triggers::Event::Insert],
                update_columns: vec!["note".to_string()],
                row_level: true,
                when: "NEW.note > 0".to_string(),
                function: "touch".to_string(),
                args: vec!["it's".to_string()],
                old_table: None,
                new_table: None,
                disabled: false,
            }],
            policies: vec![crate::core::rql::policies::Policy {
                table: "orders".to_string(),
                name: "own".to_string(),
                command: "ALL".to_string(),
                permissive: true,
                roles: vec!["public".to_string()],
                using: Some("id > 0".to_string()),
                check: None,
            }],
            sequences: vec![crate::core::rql::catalog_views::SequenceRow {
                name: "ticket_no".to_string(),
                data_type: "bigint".to_string(),
                start: 100,
                min: 1,
                max: i64::MAX,
                increment: 5,
                cycle: false,
                cache: 1,
                last: None,
                table: None,
            }],
            view_reads: vec![("big_orders".to_string(), vec!["orders".to_string()])],
            shared_descriptions: vec![(oid_of("shop"), 1262, "the shop".to_string())],
            ..Model::default()
        }
    }

    /// The statements a tool rebuilds an object from, as PostgreSQL 16
    /// prints them. Catches events printed in the order they were written,
    /// an argument whose quote is not doubled, a missing attribute line.
    #[test]
    fn definitions_are_printed_as_postgresql_does() {
        let model = full_model();
        assert_eq!(
            trigger_definition(&model.triggers[0], false, false),
            "CREATE TRIGGER orders_touch BEFORE INSERT OR UPDATE OF note ON public.orders FOR EACH ROW \
             WHEN ((NEW.note > 0)) EXECUTE FUNCTION touch('it''s')"
        );
        assert!(trigger_definition(&model.triggers[0], true, true).contains(" ON orders FOR EACH ROW "));
        assert!(trigger_definition(&model.triggers[0], true, true).ends_with("EXECUTE FUNCTION public.touch('it''s')"));
        // ROW 1, BEFORE 2, INSERT 4, UPDATE 16.
        assert_eq!(objects::trigger_type(&model.triggers[0]), 23);
        let mut routine = model.procs[0].clone();
        assert_eq!(
            routine.definition(),
            "CREATE OR REPLACE FUNCTION public.add_vat(x numeric)\n RETURNS TABLE(total numeric)\n LANGUAGE sql\n \
             IMMUTABLE STRICT\n SET search_path TO 'public', 'pg_temp'\nAS $function$SELECT x * 1.2$function$\n"
        );
        routine.body = "SELECT '$function$'".to_string();
        assert!(routine.definition().ends_with("AS $functionx$SELECT '$function$'$functionx$\n"));
    }

    /// A domain is its base type with its name beside it, an enum its own
    /// type. Catches a domain described as a user type, or without the base
    /// type's length.
    #[test]
    fn user_types_are_described_as_information_schema_has_them() {
        let types = full_model().types;
        let email = types.described(types.oid_named("email"), -1);
        assert_eq!(
            (email.data_type.as_str(), email.udt_name.as_str(), email.character_length, email.domain.as_deref()),
            ("character varying", "varchar", Some(80), Some("email"))
        );
        let mood = types.described(types.oid_named("public.mood"), -1);
        assert_eq!((mood.data_type.as_str(), mood.udt_schema, mood.udt_name.as_str()), ("USER-DEFINED", "public", "mood"));
        assert_eq!(types.described(types.oid_named("mood[]"), -1).udt_name, "_mood");
        assert_eq!(types.display(types.oid_named("mood[]")).as_deref(), Some("mood[]"));
        let price = types.described(1700, ((10 << 16) | 2) + 4);
        assert_eq!((price.precision, price.radix, price.scale), (Some(10), Some(10), Some(2)));
        assert_eq!(types.oid_named("nosuch"), 0);
    }

    #[test]
    fn every_column_list_matches_its_rows() {
        let model = full_model();
        for view in NEW_VIEWS.iter().copied().chain(relations::names()).chain(["pg_class", "pg_index", "pg_namespace"]) {
            let columns = columns_of(view).unwrap_or_else(|| panic!("{view} has no columns"));
            let mut names: Vec<&str> = columns.iter().map(|(n, _)| *n).collect();
            names.sort_unstable();
            names.dedup();
            assert_eq!(names.len(), columns.len(), "{view} names a column twice");
            for row in rows_of(view, &model).unwrap_or_else(|| panic!("{view} has no rows")) {
                assert_eq!(row.len(), columns.len(), "{view}");
            }
        }
        // The model has one of everything, or the rows above were never made.
        for view in [
            "pg_proc", "pg_trigger", "pg_policies", "pg_sequence", "pg_language", "pg_shdescription", "pg_db_role_setting",
            "pg_stat_user_indexes", "pg_statio_user_tables", "pg_statio_user_sequences", "check_constraints",
            "constraint_column_usage", "domains", "domain_constraints", "routines", "parameters", "triggers",
            "triggered_update_columns", "view_table_usage", "pg_constraint", "pg_attribute", "pg_class", "pg_index",
        ] {
            assert!(!rows_of(view, &model).unwrap().is_empty(), "{view} lists nothing");
        }
    }

    #[test]
    fn arrays_name_their_elements_and_array_recv() {
        let rows = type_rows();
        let int4_array = rows.iter().find(|r| r.oid == 1007).unwrap();
        assert_eq!(
            (int4_array.name.as_str(), int4_array.elem),
            ("_int4", 23)
        );
        let model = full_model();
        let listed = rows_of("pg_type", &model).unwrap();
        let received = |oid: i64| listed.iter().find(|row| matches!(row[0], V::I(o) if o == oid)).map(|row| row[16].literal());
        assert_eq!((received(1007).as_deref(), received(23).as_deref()), (Some("'array_recv'"), Some("'int4recv'")));
        assert_eq!(rows.iter().find(|r| r.oid == 23).unwrap().array, 1007);
        // Every oid is listed once.
        let mut oids: Vec<i64> = rows.iter().map(|r| r.oid).collect();
        oids.sort();
        oids.dedup();
        assert_eq!(oids.len(), rows.len());
    }
}

#[cfg(test)]
mod r2r3_acl_tests {
    use crate::core::rql::privileges::AclRow;

    fn row(relation: &str, grantee: &str, privilege: &str, grantor: &str, grantable: bool) -> AclRow {
        AclRow { relation: relation.into(), grantee: grantee.into(), privilege: privilege.into(), grantor: grantor.into(), grantable }
    }

    #[test]
    fn r2r3_aclitems_print_as_postgresql_prints_them() {
        let only_owner = vec![row("t", "own", "OWNER", "own", false)];
        assert!(super::aclitems(&only_owner, "t", "arwdDxtm").is_empty(), "the owner's defaults alone are NULL");
        let acl = vec![
            row("t", "own", "OWNER", "own", false),
            row("t", "alice", "SELECT", "own", true),
            row("t", "alice", "UPDATE", "own", false),
            row("t", "public", "SELECT", "own", false),
            row("t", "Mixed", "INSERT", "own", false),
            // A column grant and a marker are no table privilege.
            row("t", "bob", "SELECT:a", "own", false),
            row("t", "-", "RLS", "own", false),
        ];
        assert_eq!(
            super::aclitems(&acl, "t", "arwdDxtm"),
            vec![
                "own=arwdDxtm/own".to_string(),
                "alice=r*w/own".to_string(),
                "=r/own".to_string(),
                "\"Mixed\"=a/own".to_string(),
            ]
        );
        let taken_over = vec![row("t", "own", "OWNER", "own", false), row("t", "own", "SELECT", "own", false)];
        assert_eq!(super::aclitems(&taken_over, "t", "arwdDxtm"), vec!["own=arwdDxtm/own".to_string()]);
        let given_up = vec![row("t", "own", "OWNER", "own", false), row("t", "public", "NOSELECT", "own", false)];
        assert_eq!(super::aclitems(&given_up, "t", "arwdDxtm"), vec!["own=awdDxtm/own".to_string()]);
        let sequence = vec![row("s", "own", "OWNER", "own", false), row("s", "own", "SELECT", "own", false), row("s", "al", "USAGE", "own", false)];
        assert_eq!(super::aclitems(&sequence, "s", "rwU"), vec!["own=rwU/own".to_string(), "al=U/own".to_string()]);
    }
}
