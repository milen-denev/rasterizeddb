//! The catalogue relations a management tool opens a folder or a tab with,
//! past those a driver reads (`super::NEW_VIEWS`).
//!
//! Each one missing failed the whole folder: "relation pg_language does not
//! exist". Those naming something this engine has list it (languages,
//! policies, sequences, routines, triggers, checks, domains); the rest are
//! empty, which is the answer of a server that has no foreign server, no
//! large object, no event trigger. A figure the engine does not count
//! (`idx_scan`, `heap_blks_read`) is NULL, not a zero that reads "never
//! used". The columns are PostgreSQL 16's, the version the server reports.

use super::*;
use DbType::{ARRAY, BOOL, DATETIME, F64, I16, I32, I64, STRING};

type Columns = &'static [(&'static str, DbType)];

/// Relations with no rows here, but for the first of [`rows_of`].
#[rustfmt::skip]
const EMPTY: &[(&str, Columns)] = &[
    (
        "pg_aggregate",
        &[
            ("aggfnoid", I64), ("aggkind", STRING), ("aggnumdirectargs", I16), ("aggtransfn", STRING),
            ("aggfinalfn", STRING), ("aggcombinefn", STRING), ("aggserialfn", STRING), ("aggdeserialfn", STRING),
            ("aggmtransfn", STRING), ("aggminvtransfn", STRING), ("aggmfinalfn", STRING), ("aggfinalextra", BOOL),
            ("aggmfinalextra", BOOL), ("aggfinalmodify", STRING), ("aggmfinalmodify", STRING), ("aggsortop", I64),
            ("aggtranstype", I64), ("aggtransspace", I32), ("aggmtranstype", I64), ("aggmtransspace", I32),
            ("agginitval", STRING), ("aggminitval", STRING),
        ],
    ),
    (
        "pg_amop",
        &[
            ("oid", I64), ("amopfamily", I64), ("amoplefttype", I64), ("amoprighttype", I64), ("amopstrategy", I16),
            ("amoppurpose", STRING), ("amopopr", I64), ("amopmethod", I64), ("amopsortfamily", I64),
        ],
    ),
    (
        "pg_amproc",
        &[
            ("oid", I64), ("amprocfamily", I64), ("amproclefttype", I64), ("amprocrighttype", I64),
            ("amprocnum", I16), ("amproc", STRING),
        ],
    ),
    (
        "pg_available_extension_versions",
        &[
            ("name", STRING), ("version", STRING), ("installed", BOOL), ("superuser", BOOL), ("trusted", BOOL),
            ("relocatable", BOOL), ("schema", STRING), ("requires", ARRAY), ("comment", STRING),
        ],
    ),
    (
        "pg_available_extensions",
        &[
            ("name", STRING), ("default_version", STRING), ("installed_version", STRING), ("comment", STRING),
        ],
    ),
    (
        "pg_conversion",
        &[
            ("oid", I64), ("conname", STRING), ("connamespace", I64), ("conowner", I64), ("conforencoding", I32),
            ("contoencoding", I32), ("conproc", STRING), ("condefault", BOOL),
        ],
    ),
    (
        "pg_event_trigger",
        &[
            ("oid", I64), ("evtname", STRING), ("evtevent", STRING), ("evtowner", I64), ("evtfoid", I64),
            ("evtenabled", STRING), ("evttags", ARRAY),
        ],
    ),
    (
        "pg_foreign_data_wrapper",
        &[
            ("oid", I64), ("fdwname", STRING), ("fdwowner", I64), ("fdwhandler", I64), ("fdwvalidator", I64),
            ("fdwacl", ARRAY), ("fdwoptions", ARRAY),
        ],
    ),
    (
        "pg_foreign_server",
        &[
            ("oid", I64), ("srvname", STRING), ("srvowner", I64), ("srvfdw", I64), ("srvtype", STRING),
            ("srvversion", STRING), ("srvacl", ARRAY), ("srvoptions", ARRAY),
        ],
    ),
    ("pg_foreign_table", &[("ftrelid", I64), ("ftserver", I64), ("ftoptions", ARRAY)]),
    (
        "pg_init_privs",
        &[
            ("objoid", I64), ("classoid", I64), ("objsubid", I32), ("privtype", STRING), ("initprivs", ARRAY),
        ],
    ),
    ("pg_largeobject", &[("loid", I64), ("pageno", I32), ("data", STRING)]),
    ("pg_largeobject_metadata", &[("oid", I64), ("lomowner", I64), ("lomacl", ARRAY)]),
    (
        "pg_opclass",
        &[
            ("oid", I64), ("opcmethod", I64), ("opcname", STRING), ("opcnamespace", I64), ("opcowner", I64),
            ("opcfamily", I64), ("opcintype", I64), ("opcdefault", BOOL), ("opckeytype", I64),
        ],
    ),
    (
        "pg_operator",
        &[
            ("oid", I64), ("oprname", STRING), ("oprnamespace", I64), ("oprowner", I64), ("oprkind", STRING),
            ("oprcanmerge", BOOL), ("oprcanhash", BOOL), ("oprleft", I64), ("oprright", I64), ("oprresult", I64),
            ("oprcom", I64), ("oprnegate", I64), ("oprcode", STRING), ("oprrest", STRING), ("oprjoin", STRING),
        ],
    ),
    ("pg_opfamily", &[("oid", I64), ("opfmethod", I64), ("opfname", STRING), ("opfnamespace", I64), ("opfowner", I64)]),
    ("pg_parameter_acl", &[("oid", I64), ("parname", STRING), ("paracl", ARRAY)]),
    (
        "pg_prepared_xacts",
        &[
            ("transaction", I64), ("gid", STRING), ("prepared", DATETIME), ("owner", STRING), ("database", STRING),
        ],
    ),
    ("pg_replication_origin", &[("roident", I64), ("roname", STRING)]),
    ("pg_rules", &[("schemaname", STRING), ("tablename", STRING), ("rulename", STRING), ("definition", STRING)]),
    ("pg_seclabel", &[("objoid", I64), ("classoid", I64), ("objsubid", I32), ("provider", STRING), ("label", STRING)]),
    (
        "pg_seclabels",
        &[
            ("objoid", I64), ("classoid", I64), ("objsubid", I32), ("objtype", STRING), ("objnamespace", I64),
            ("objname", STRING), ("provider", STRING), ("label", STRING),
        ],
    ),
    (
        "pg_shdepend",
        &[
            ("dbid", I64), ("classid", I64), ("objid", I64), ("objsubid", I32), ("refclassid", I64),
            ("refobjid", I64), ("deptype", STRING),
        ],
    ),
    ("pg_shseclabel", &[("objoid", I64), ("classoid", I64), ("provider", STRING), ("label", STRING)]),
    (
        "pg_stat_subscription",
        &[
            ("subid", I64), ("subname", STRING), ("pid", I32), ("leader_pid", I32), ("relid", I64),
            ("received_lsn", STRING), ("last_msg_send_time", DATETIME), ("last_msg_receipt_time", DATETIME),
            ("latest_end_lsn", STRING), ("latest_end_time", DATETIME),
        ],
    ),
    (
        "pg_stat_user_functions",
        &[
            ("funcid", I64), ("schemaname", STRING), ("funcname", STRING), ("calls", I64), ("total_time", F64),
            ("self_time", F64),
        ],
    ),
    (
        "pg_statistic",
        &[
            ("starelid", I64), ("staattnum", I16), ("stainherit", BOOL), ("stanullfrac", F64), ("stawidth", I32),
            ("stadistinct", F64), ("stakind1", I16), ("stakind2", I16), ("stakind3", I16), ("stakind4", I16),
            ("stakind5", I16), ("staop1", I64), ("staop2", I64), ("staop3", I64), ("staop4", I64), ("staop5", I64),
            ("stacoll1", I64), ("stacoll2", I64), ("stacoll3", I64), ("stacoll4", I64), ("stacoll5", I64),
            ("stanumbers1", ARRAY), ("stanumbers2", ARRAY), ("stanumbers3", ARRAY), ("stanumbers4", ARRAY),
            ("stanumbers5", ARRAY), ("stavalues1", STRING), ("stavalues2", STRING), ("stavalues3", STRING),
            ("stavalues4", STRING), ("stavalues5", STRING),
        ],
    ),
    (
        "pg_statistic_ext_data",
        &[
            ("stxoid", I64), ("stxdinherit", BOOL), ("stxdndistinct", STRING), ("stxddependencies", STRING),
            ("stxdmcv", STRING), ("stxdexpr", ARRAY),
        ],
    ),
    (
        "pg_stats",
        &[
            ("schemaname", STRING), ("tablename", STRING), ("attname", STRING), ("inherited", BOOL),
            ("null_frac", F64), ("avg_width", I32), ("n_distinct", F64), ("most_common_vals", STRING),
            ("most_common_freqs", ARRAY), ("histogram_bounds", STRING), ("correlation", F64),
            ("most_common_elems", STRING), ("most_common_elem_freqs", ARRAY), ("elem_count_histogram", ARRAY),
        ],
    ),
    (
        "pg_stats_ext",
        &[
            ("schemaname", STRING), ("tablename", STRING), ("statistics_schemaname", STRING),
            ("statistics_name", STRING), ("statistics_owner", STRING), ("attnames", ARRAY), ("exprs", ARRAY),
            ("kinds", ARRAY), ("inherited", BOOL), ("n_distinct", STRING), ("dependencies", STRING),
            ("most_common_vals", STRING), ("most_common_val_nulls", ARRAY), ("most_common_freqs", ARRAY),
            ("most_common_base_freqs", ARRAY),
        ],
    ),
    (
        "pg_subscription",
        &[
            ("oid", I64), ("subdbid", I64), ("subskiplsn", STRING), ("subname", STRING), ("subowner", I64),
            ("subenabled", BOOL), ("subbinary", BOOL), ("substream", STRING), ("subtwophasestate", STRING),
            ("subdisableonerr", BOOL), ("subpasswordrequired", BOOL), ("subrunasowner", BOOL),
            ("subconninfo", STRING), ("subslotname", STRING), ("subsynccommit", STRING), ("subpublications", ARRAY),
            ("suborigin", STRING),
        ],
    ),
    ("pg_subscription_rel", &[("srsubid", I64), ("srrelid", I64), ("srsubstate", STRING), ("srsublsn", STRING)]),
    ("pg_transform", &[("oid", I64), ("trftype", I64), ("trflang", I64), ("trffromsql", STRING), ("trftosql", STRING)]),
    ("pg_ts_config_map", &[("mapcfg", I64), ("maptokentype", I32), ("mapseqno", I32), ("mapdict", I64)]),
    (
        "pg_ts_dict",
        &[
            ("oid", I64), ("dictname", STRING), ("dictnamespace", I64), ("dictowner", I64), ("dicttemplate", I64),
            ("dictinitoption", STRING),
        ],
    ),
    (
        "pg_ts_template",
        &[
            ("oid", I64), ("tmplname", STRING), ("tmplnamespace", I64), ("tmplinit", STRING), ("tmpllexize", STRING),
        ],
    ),
    ("pg_user_mapping", &[("oid", I64), ("umuser", I64), ("umserver", I64), ("umoptions", ARRAY)]),
    (
        "pg_user_mappings",
        &[
            ("umid", I64), ("srvid", I64), ("srvname", STRING), ("umuser", I64), ("usename", STRING),
            ("umoptions", ARRAY),
        ],
    ),
];

/// Relations of `pg_catalog` that list something.
#[rustfmt::skip]
const LISTED: &[(&str, Columns)] = &[
    (
        "pg_cast",
        &[
            ("oid", I64), ("castsource", I64), ("casttarget", I64), ("castfunc", I64), ("castcontext", STRING),
            ("castmethod", STRING),
        ],
    ),
    ("pg_db_role_setting", &[("setdatabase", I64), ("setrole", I64), ("setconfig", ARRAY)]),
    (
        "pg_language",
        &[
            ("oid", I64), ("lanname", STRING), ("lanowner", I64), ("lanispl", BOOL), ("lanpltrusted", BOOL),
            ("lanplcallfoid", I64), ("laninline", I64), ("lanvalidator", I64), ("lanacl", ARRAY),
        ],
    ),
    (
        "pg_policies",
        &[
            ("schemaname", STRING), ("tablename", STRING), ("policyname", STRING), ("permissive", STRING),
            ("roles", ARRAY), ("cmd", STRING), ("qual", STRING), ("with_check", STRING),
        ],
    ),
    (
        "pg_sequence",
        &[
            ("seqrelid", I64), ("seqtypid", I64), ("seqstart", I64), ("seqincrement", I64), ("seqmax", I64),
            ("seqmin", I64), ("seqcache", I64), ("seqcycle", BOOL),
        ],
    ),
    ("pg_shdescription", &[("objoid", I64), ("classoid", I64), ("description", STRING)]),
    (
        "pg_stat_all_indexes",
        &[
            ("relid", I64), ("indexrelid", I64), ("schemaname", STRING), ("relname", STRING),
            ("indexrelname", STRING), ("idx_scan", I64), ("last_idx_scan", DATETIME), ("idx_tup_read", I64),
            ("idx_tup_fetch", I64),
        ],
    ),
    (
        "pg_stat_user_indexes",
        &[
            ("relid", I64), ("indexrelid", I64), ("schemaname", STRING), ("relname", STRING),
            ("indexrelname", STRING), ("idx_scan", I64), ("last_idx_scan", DATETIME), ("idx_tup_read", I64),
            ("idx_tup_fetch", I64),
        ],
    ),
    (
        "pg_statio_all_indexes",
        &[
            ("relid", I64), ("indexrelid", I64), ("schemaname", STRING), ("relname", STRING),
            ("indexrelname", STRING), ("idx_blks_read", I64), ("idx_blks_hit", I64),
        ],
    ),
    (
        "pg_statio_all_sequences",
        &[
            ("relid", I64), ("schemaname", STRING), ("relname", STRING), ("blks_read", I64), ("blks_hit", I64),
        ],
    ),
    (
        "pg_statio_all_tables",
        &[
            ("relid", I64), ("schemaname", STRING), ("relname", STRING), ("heap_blks_read", I64),
            ("heap_blks_hit", I64), ("idx_blks_read", I64), ("idx_blks_hit", I64), ("toast_blks_read", I64),
            ("toast_blks_hit", I64), ("tidx_blks_read", I64), ("tidx_blks_hit", I64),
        ],
    ),
    (
        "pg_statio_user_indexes",
        &[
            ("relid", I64), ("indexrelid", I64), ("schemaname", STRING), ("relname", STRING),
            ("indexrelname", STRING), ("idx_blks_read", I64), ("idx_blks_hit", I64),
        ],
    ),
    (
        "pg_statio_user_sequences",
        &[
            ("relid", I64), ("schemaname", STRING), ("relname", STRING), ("blks_read", I64), ("blks_hit", I64),
        ],
    ),
    (
        "pg_statio_user_tables",
        &[
            ("relid", I64), ("schemaname", STRING), ("relname", STRING), ("heap_blks_read", I64),
            ("heap_blks_hit", I64), ("idx_blks_read", I64), ("idx_blks_hit", I64), ("toast_blks_read", I64),
            ("toast_blks_hit", I64), ("tidx_blks_read", I64), ("tidx_blks_hit", I64),
        ],
    ),
    (
        "pg_ts_parser",
        &[
            ("oid", I64), ("prsname", STRING), ("prsnamespace", I64), ("prsstart", STRING), ("prstoken", STRING),
            ("prsend", STRING), ("prsheadline", STRING), ("prslextype", STRING),
        ],
    ),
];

/// Relations of `information_schema`, matched only with that schema written
/// in front (`catalog_views::needs_qualifier`): `domains` and `parameters`
/// are ordinary table names.
#[rustfmt::skip]
const INFORMATION_SCHEMA: &[(&str, Columns)] = &[
    (
        "check_constraints",
        &[
            ("constraint_catalog", STRING), ("constraint_schema", STRING), ("constraint_name", STRING),
            ("check_clause", STRING),
        ],
    ),
    (
        "constraint_column_usage",
        &[
            ("table_catalog", STRING), ("table_schema", STRING), ("table_name", STRING), ("column_name", STRING),
            ("constraint_catalog", STRING), ("constraint_schema", STRING), ("constraint_name", STRING),
        ],
    ),
    (
        "domain_constraints",
        &[
            ("constraint_catalog", STRING), ("constraint_schema", STRING), ("constraint_name", STRING),
            ("domain_catalog", STRING), ("domain_schema", STRING), ("domain_name", STRING), ("is_deferrable", STRING),
            ("initially_deferred", STRING),
        ],
    ),
    (
        "domains",
        &[
            ("domain_catalog", STRING), ("domain_schema", STRING), ("domain_name", STRING), ("data_type", STRING),
            ("character_maximum_length", I32), ("character_octet_length", I32), ("character_set_catalog", STRING),
            ("character_set_schema", STRING), ("character_set_name", STRING), ("collation_catalog", STRING),
            ("collation_schema", STRING), ("collation_name", STRING), ("numeric_precision", I32),
            ("numeric_precision_radix", I32), ("numeric_scale", I32), ("datetime_precision", I32),
            ("interval_type", STRING), ("interval_precision", I32), ("domain_default", STRING),
            ("udt_catalog", STRING), ("udt_schema", STRING), ("udt_name", STRING), ("scope_catalog", STRING),
            ("scope_schema", STRING), ("scope_name", STRING), ("maximum_cardinality", I32),
            ("dtd_identifier", STRING),
        ],
    ),
    (
        "parameters",
        &[
            ("specific_catalog", STRING), ("specific_schema", STRING), ("specific_name", STRING),
            ("ordinal_position", I32), ("parameter_mode", STRING), ("is_result", STRING), ("as_locator", STRING),
            ("parameter_name", STRING), ("data_type", STRING), ("character_maximum_length", I32),
            ("character_octet_length", I32), ("character_set_catalog", STRING), ("character_set_schema", STRING),
            ("character_set_name", STRING), ("collation_catalog", STRING), ("collation_schema", STRING),
            ("collation_name", STRING), ("numeric_precision", I32), ("numeric_precision_radix", I32),
            ("numeric_scale", I32), ("datetime_precision", I32), ("interval_type", STRING),
            ("interval_precision", I32), ("udt_catalog", STRING), ("udt_schema", STRING), ("udt_name", STRING),
            ("scope_catalog", STRING), ("scope_schema", STRING), ("scope_name", STRING), ("maximum_cardinality", I32),
            ("dtd_identifier", STRING), ("parameter_default", STRING),
        ],
    ),
    (
        "routines",
        &[
            ("specific_catalog", STRING), ("specific_schema", STRING), ("specific_name", STRING),
            ("routine_catalog", STRING), ("routine_schema", STRING), ("routine_name", STRING),
            ("routine_type", STRING), ("module_catalog", STRING), ("module_schema", STRING), ("module_name", STRING),
            ("udt_catalog", STRING), ("udt_schema", STRING), ("udt_name", STRING), ("data_type", STRING),
            ("character_maximum_length", I32), ("character_octet_length", I32), ("character_set_catalog", STRING),
            ("character_set_schema", STRING), ("character_set_name", STRING), ("collation_catalog", STRING),
            ("collation_schema", STRING), ("collation_name", STRING), ("numeric_precision", I32),
            ("numeric_precision_radix", I32), ("numeric_scale", I32), ("datetime_precision", I32),
            ("interval_type", STRING), ("interval_precision", I32), ("type_udt_catalog", STRING),
            ("type_udt_schema", STRING), ("type_udt_name", STRING), ("scope_catalog", STRING),
            ("scope_schema", STRING), ("scope_name", STRING), ("maximum_cardinality", I32),
            ("dtd_identifier", STRING), ("routine_body", STRING), ("routine_definition", STRING),
            ("external_name", STRING), ("external_language", STRING), ("parameter_style", STRING),
            ("is_deterministic", STRING), ("sql_data_access", STRING), ("is_null_call", STRING), ("sql_path", STRING),
            ("schema_level_routine", STRING), ("max_dynamic_result_sets", I32), ("is_user_defined_cast", STRING),
            ("is_implicitly_invocable", STRING), ("security_type", STRING), ("to_sql_specific_catalog", STRING),
            ("to_sql_specific_schema", STRING), ("to_sql_specific_name", STRING), ("as_locator", STRING),
            ("created", DATETIME), ("last_altered", DATETIME), ("new_savepoint_level", STRING),
            ("is_udt_dependent", STRING), ("result_cast_from_data_type", STRING), ("result_cast_as_locator", STRING),
            ("result_cast_char_max_length", I32), ("result_cast_char_octet_length", I32),
            ("result_cast_char_set_catalog", STRING), ("result_cast_char_set_schema", STRING),
            ("result_cast_char_set_name", STRING), ("result_cast_collation_catalog", STRING),
            ("result_cast_collation_schema", STRING), ("result_cast_collation_name", STRING),
            ("result_cast_numeric_precision", I32), ("result_cast_numeric_precision_radix", I32),
            ("result_cast_numeric_scale", I32), ("result_cast_datetime_precision", I32),
            ("result_cast_interval_type", STRING), ("result_cast_interval_precision", I32),
            ("result_cast_type_udt_catalog", STRING), ("result_cast_type_udt_schema", STRING),
            ("result_cast_type_udt_name", STRING), ("result_cast_scope_catalog", STRING),
            ("result_cast_scope_schema", STRING), ("result_cast_scope_name", STRING),
            ("result_cast_maximum_cardinality", I32), ("result_cast_dtd_identifier", STRING),
        ],
    ),
    (
        "triggered_update_columns",
        &[
            ("trigger_catalog", STRING), ("trigger_schema", STRING), ("trigger_name", STRING),
            ("event_object_catalog", STRING), ("event_object_schema", STRING), ("event_object_table", STRING),
            ("event_object_column", STRING),
        ],
    ),
    (
        "triggers",
        &[
            ("trigger_catalog", STRING), ("trigger_schema", STRING), ("trigger_name", STRING),
            ("event_manipulation", STRING), ("event_object_catalog", STRING), ("event_object_schema", STRING),
            ("event_object_table", STRING), ("action_order", I32), ("action_condition", STRING),
            ("action_statement", STRING), ("action_orientation", STRING), ("action_timing", STRING),
            ("action_reference_old_table", STRING), ("action_reference_new_table", STRING),
            ("action_reference_old_row", STRING), ("action_reference_new_row", STRING), ("created", DATETIME),
        ],
    ),
    (
        "view_table_usage",
        &[
            ("view_catalog", STRING), ("view_schema", STRING), ("view_name", STRING), ("table_catalog", STRING),
            ("table_schema", STRING), ("table_name", STRING),
        ],
    ),
];

fn find(view: &str) -> Option<Columns> {
    [EMPTY, LISTED, INFORMATION_SCHEMA]
        .into_iter()
        .find_map(|list| list.iter().find(|(name, _)| *name == view).map(|(_, columns)| *columns))
}

pub(crate) fn is_relation(view: &str) -> bool {
    find(view).is_some()
}

/// The dictionary each text search configuration reads words with.
fn dictionary_rows() -> Vec<Vec<V>> {
    // Those of the languages whose stop words PostgreSQL ships.
    const STOPS: &[&str] = &[
        "danish", "dutch", "english", "finnish", "french", "german", "hungarian", "italian", "nepali", "norwegian", "portuguese", "russian",
        "spanish", "swedish", "turkish",
    ];
    crate::core::text_search::dictionaries()
        .into_iter()
        .map(|(oid, name)| {
            let options = name.strip_suffix("_stem").map(|language| {
                let stops = if STOPS.contains(&language) { format!(", stopwords = '{language}'") } else { String::new() };
                format!("language = '{language}'{stops}")
            });
            let template = if options.is_some() { 13226 } else { 3727 };
            vec![V::I(oid), t(&name), V::I(NS_CATALOG), V::I(BOOTSTRAP_ROLE), V::I(template), options.map_or(V::N, t)]
        })
        .collect()
}

pub(super) fn columns_of(view: &str) -> Option<Columns> {
    find(view)
}

/// Every relation of this module.
pub(crate) fn names() -> impl Iterator<Item = &'static str> {
    [EMPTY, LISTED, INFORMATION_SCHEMA].into_iter().flatten().map(|(name, _)| *name)
}

/// Those `information_schema` has.
pub(crate) fn information_schema_names() -> impl Iterator<Item = &'static str> {
    INFORMATION_SCHEMA.iter().map(|(name, _)| *name)
}

/// A row of `view` holding `values` by column name, NULL in every other
/// column: `routines` has eighty of them, and a function here fills twenty.
fn row(view: &str, values: Vec<(&str, V)>) -> Vec<V> {
    let columns = find(view).unwrap_or_default();
    let mut out = vec![V::N; columns.len()];
    for (name, value) in values {
        match columns.iter().position(|(n, _)| *n == name) {
            Some(at) => out[at] = value,
            None => debug_assert!(false, "{view} has no column {name}"),
        }
    }
    out
}

fn number(value: Option<i64>) -> V {
    value.map_or(V::N, V::I)
}

/// The columns `information_schema` describes a type with, in `domains`,
/// `parameters` and, as a function's result, `routines`.
fn type_columns(model: &Model, oid: i64, typmod: i64) -> Vec<(&'static str, V)> {
    let d = model.types.described(oid, typmod);
    vec![
        ("data_type", t(d.data_type)),
        ("character_maximum_length", number(d.character_length)),
        ("character_octet_length", number(d.octet_length)),
        ("numeric_precision", number(d.precision)),
        ("numeric_precision_radix", number(d.radix)),
        ("numeric_scale", number(d.scale)),
        ("datetime_precision", number(d.datetime)),
        ("udt_schema", t(d.udt_schema)),
        ("udt_name", t(d.udt_name)),
    ]
}

/// The relations of `model` whose columns or indexes a statistics view
/// lists, with each index.
fn index_rows(model: &Model, view: &str, more: &[&'static str]) -> Vec<Vec<V>> {
    let mut rows = Vec::new();
    for rel in &model.rels {
        for index in &rel.indexes {
            let mut values = vec![
                ("relid", V::I(rel.oid)),
                ("indexrelid", V::I(index.oid)),
                ("schemaname", t("public")),
                ("relname", t(&rel.name)),
                ("indexrelname", t(&index.name)),
            ];
            values.extend(more.iter().map(|name| (*name, V::N)));
            rows.push(row(view, values));
        }
    }
    rows
}

fn relation_rows(model: &Model, view: &str, kinds: &[&str]) -> Vec<Vec<V>> {
    model
        .rels
        .iter()
        .filter(|rel| kinds.contains(&rel.kind))
        .map(|rel| row(view, vec![("relid", V::I(rel.oid)), ("schemaname", t("public")), ("relname", t(&rel.name))]))
        .collect()
}

pub(super) fn rows_of(view: &str, model: &Model) -> Option<Vec<Vec<V>>> {
    match view {
        "pg_operator" => return Some(built_in::operator_rows(model)),
        "pg_ts_dict" => return Some(dictionary_rows()),
        "pg_cast" => return Some(built_in::cast_rows()),
        _ => {}
    }
    if EMPTY.iter().any(|(name, _)| *name == view) {
        return Some(Vec::new());
    }
    let database = || t(&model.database);
    let public = || t("public");
    let yes_no = |yes: bool| t(if yes { "YES" } else { "NO" });
    Some(match view {
        // The languages a routine may be written in, and the two its
        // built-in functions are.
        "pg_language" => {
            let mut languages = vec![(12, "internal", false, false), (13, "c", false, false), (14, "sql", false, true), (objects::PLPGSQL, "plpgsql", true, true)];
            if crate::core::js::enabled() || model.procs.iter().any(|p| p.language_oid() == objects::JAVASCRIPT) {
                languages.push((objects::JAVASCRIPT, crate::core::js::LANGUAGE, true, true));
            }
            languages
                .into_iter()
                .map(|(oid, name, procedural, trusted)| {
                    // The handlers of a procedural one are named by oids of
                    // PostgreSQL's that `pg_proc` does not list.
                    let handler = |its: i64| V::I(if procedural { its } else { 0 });
                    let validator = match name {
                        "internal" => 2246,
                        "c" => 2247,
                        "sql" => 2248,
                        _ => 13_646,
                    };
                    vec![
                        V::I(oid),
                        t(name),
                        V::I(BOOTSTRAP_ROLE),
                        V::B(procedural),
                        V::B(trusted),
                        handler(13_644),
                        handler(13_645),
                        V::I(validator),
                        V::N,
                    ]
                })
                .collect()
        }
        "pg_db_role_setting" => model
            .roles
            .iter()
            .filter(|r| !r.config.is_empty())
            .map(|r| vec![V::I(0), V::I(r.oid), V::TA(r.config.clone())])
            .chain(
                (!model.database_config.is_empty())
                    .then(|| vec![V::I(oid_of(&model.database)), V::I(0), V::TA(model.database_config.clone())]),
            )
            .collect(),
        "pg_shdescription" => {
            model.shared_descriptions.iter().map(|(oid, class, text)| vec![V::I(*oid), V::I(*class), V::W(text.clone())]).collect()
        }
        "pg_policies" => model
            .policies
            .iter()
            .filter(|p| !model.is_anothers(&p.table))
            .map(|p| {
                let (schema, table) = model.name_listed(&p.table);
                vec![
                    t(schema),
                    t(table),
                    t(&p.name),
                    t(if p.permissive { "PERMISSIVE" } else { "RESTRICTIVE" }),
                    V::TA(p.roles.clone()),
                    t(&p.command),
                    p.using.as_ref().map_or(V::N, t),
                    p.check.as_ref().map_or(V::N, t),
                ]
            })
            .collect(),
        "pg_sequence" => model
            .sequences
            .iter()
            .map(|s| {
                vec![
                    V::I(oid_of(&s.name)),
                    V::I(type_oid_by_name(&s.data_type)),
                    V::I(s.start),
                    V::I(s.increment),
                    V::I(s.max),
                    V::I(s.min),
                    V::I(s.cache),
                    V::B(s.cycle),
                ]
            })
            .collect(),
        "pg_ts_parser" => vec![vec![
            V::I(3722),
            t("default"),
            V::I(NS_CATALOG),
            t("prsd_start"),
            t("prsd_nexttoken"),
            t("prsd_end"),
            t("prsd_headline"),
            t("prsd_lextype"),
        ]],
        "pg_stat_all_indexes" | "pg_stat_user_indexes" => {
            index_rows(model, view, &["idx_scan", "last_idx_scan", "idx_tup_read", "idx_tup_fetch"])
        }
        "pg_statio_all_indexes" | "pg_statio_user_indexes" => index_rows(model, view, &["idx_blks_read", "idx_blks_hit"]),
        "pg_statio_all_tables" | "pg_statio_user_tables" => relation_rows(model, view, &["r", "p", "m"]),
        "pg_statio_all_sequences" | "pg_statio_user_sequences" => relation_rows(model, view, &["S"]),
        "check_constraints" => {
            let mut rows = Vec::new();
            let mut push = |name: String, clause: String| rows.push(vec![database(), public(), t(name), t(clause)]);
            for rel in model.rels.iter().filter(|r| matches!(r.kind, "r" | "p") && model.owned_by_viewer(&r.name)) {
                for c in &rel.constraints {
                    if let Some(expression) = &c.expression {
                        push(c.name.clone(), format!("({expression})"));
                    }
                    // (With the column as it is called, unquoted.)
                    let of = rel.columns.iter().find(|col| c.contype == "n" && c.keys.contains(&col.attnum));
                    if let Some(column) = of {
                        push(c.name.clone(), format!("{} IS NOT NULL", column.name));
                    }
                }
            }
            // Shown to the domain's owner, whom no catalogue here records: to
            // a superuser alone.
            for (_, _, name, expression) in model.domain_constraints().filter(|_| model.viewer.is_none()) {
                push(name, expression.map_or_else(|| "VALUE IS NOT NULL".to_string(), |e| format!("(({}))", e.trim())));
            }
            rows
        }
        "constraint_column_usage" => {
            let mut rows = Vec::new();
            for rel in model.rels.iter().filter(|r| matches!(r.kind, "r" | "p")) {
                // (PostgreSQL's view leaves out an exclusion's.)
                for c in rel.constraints.iter().filter(|c| c.contype != "x") {
                    // A foreign key uses the columns it references.
                    let (table, keys) = if c.contype == "f" {
                        match model.rels.iter().find(|r| r.oid == c.foreign_table) {
                            Some(parent) => (parent, &c.foreign_keys),
                            None => continue,
                        }
                    } else {
                        (rel, &c.keys)
                    };
                    if !model.owned_by_viewer(&table.name) {
                        continue;
                    }
                    for column in keys.iter().filter_map(|k| table.columns.iter().find(|c| c.attnum == *k)) {
                        rows.push(vec![
                            database(),
                            public(),
                            t(&table.name),
                            t(&column.name),
                            database(),
                            public(),
                            t(&c.name),
                        ]);
                    }
                }
            }
            rows
        }
        "domains" => model
            .types
            .domains
            .iter()
            .map(|d| {
                let (base, typmod) = model.types.base_of(d);
                let mut values = type_columns(model, base, typmod);
                values.extend([
                    ("domain_catalog", database()),
                    ("domain_schema", public()),
                    ("domain_name", t(&d.name)),
                    ("domain_default", model.types.domain_default(d).map_or(V::N, V::T)),
                    ("udt_catalog", database()),
                    ("dtd_identifier", t("1")),
                ]);
                row(view, values)
            })
            .collect(),
        "domain_constraints" => model
            .domain_constraints()
            .map(|(domain, _, name, _)| {
                vec![database(), public(), t(name), database(), public(), t(domain), yes_no(false), yes_no(false)]
            })
            .collect(),
        // Those the role may call, as PostgreSQL lists them; the body only
        // to the routine's owner.
        "routines" => model
            .procs
            .iter()
            .filter(|p| model.callable_by_viewer(&p.key))
            .map(|p| {
                let mut values = if p.kind == "p" { Vec::new() } else { type_columns(model, p.result_oid, -1) };
                // Only `type_udt_*` name a function's result type; the plain
                // `udt_*` are the standard's, for a method.
                values.retain(|(name, _)| !name.starts_with("udt_"));
                if p.kind != "p" {
                    let d = model.types.described(p.result_oid, -1);
                    values.extend([
                        ("type_udt_catalog", database()),
                        ("type_udt_schema", t(d.udt_schema)),
                        ("type_udt_name", t(d.udt_name)),
                        ("dtd_identifier", t("0")),
                    ]);
                }
                let sql = p.language_oid() == 14;
                values.extend([
                    ("specific_catalog", database()),
                    ("specific_schema", t(p.schema().1)),
                    ("specific_name", t(format!("{}_{}", p.name, p.oid))),
                    ("routine_catalog", database()),
                    ("routine_schema", t(p.schema().1)),
                    ("routine_name", t(&p.name)),
                    ("routine_type", t(if p.kind == "p" { "PROCEDURE" } else { "FUNCTION" })),
                    ("routine_body", t(if sql { "SQL" } else { "EXTERNAL" })),
                    ("routine_definition", if model.owned_by_viewer(&p.key) { t(&p.body) } else { V::N }),
                    ("external_language", t(p.language.to_ascii_uppercase())),
                    ("parameter_style", t("GENERAL")),
                    ("is_deterministic", yes_no(p.volatility == 'i')),
                    ("sql_data_access", t("MODIFIES")),
                    ("is_null_call", if p.kind == "p" { V::N } else { yes_no(p.strict) }),
                    ("schema_level_routine", yes_no(true)),
                    ("max_dynamic_result_sets", V::I(0)),
                    ("security_type", t(if p.definer { "DEFINER" } else { "INVOKER" })),
                    ("as_locator", yes_no(false)),
                    ("is_udt_dependent", yes_no(false)),
                ]);
                row(view, values)
            })
            .collect(),
        "parameters" => {
            let mut rows = Vec::new();
            for p in model.procs.iter().filter(|p| model.callable_by_viewer(&p.key)) {
                // (Each with its default, of the last a call gives.)
                let given = |mode: char| mode != 'o' || p.kind == "p";
                let first = p.declared.iter().filter(|(mode, ..)| given(*mode)).count().saturating_sub(p.defaults.len());
                let mut at = 0;
                let arguments = p.declared.iter().map(|(mode, name, oid)| {
                    let default = if given(*mode) { usize::checked_sub(at, first).and_then(|n| p.defaults.get(n)) } else { None };
                    at += usize::from(given(*mode));
                    (super::objects::mode_name(*mode), name.clone(), *oid, default)
                });
                let results = p.table_columns.iter().map(|(name, oid)| ("OUT", name.clone(), *oid, None));
                for (i, (mode, name, oid, default)) in arguments.chain(results).enumerate() {
                    let mut values = type_columns(model, oid, -1);
                    if let Some(default) = default {
                        values.push(("parameter_default", t(default)));
                    }
                    values.extend([
                        ("specific_catalog", database()),
                        ("specific_schema", t(p.schema().1)),
                        ("specific_name", t(format!("{}_{}", p.name, p.oid))),
                        ("ordinal_position", V::I(i as i64 + 1)),
                        ("parameter_mode", t(mode)),
                        ("is_result", yes_no(false)),
                        ("as_locator", yes_no(false)),
                        ("parameter_name", if name.is_empty() { V::N } else { t(name) }),
                        ("udt_catalog", database()),
                        ("dtd_identifier", t((i + 1).to_string())),
                    ]);
                    rows.push(row(view, values));
                }
            }
            rows
        }
        // One row per event. The standard has no TRUNCATE trigger, and
        // PostgreSQL leaves it out.
        "triggers" => {
            use crate::core::rql::triggers::Event;
            let mut rows = Vec::new();
            for trigger in model.triggers.iter().filter(|t| !model.is_anothers(&t.table) && model.writable_by_viewer(&t.table)) {
                let (schema, table) = model.name_listed(&trigger.table);
                for event in trigger.events.iter().filter(|e| **e != Event::Truncate) {
                    // Its place among the table's triggers for the same
                    // event, level and timing, which fire by name.
                    let before = model.triggers.iter().filter(|other| {
                        other.table == trigger.table
                            && other.events.contains(event)
                            && other.row_level == trigger.row_level
                            && other.timing == trigger.timing
                            && other.name < trigger.name
                    });
                    rows.push(row(
                        view,
                        vec![
                            ("trigger_catalog", database()),
                            ("trigger_schema", t(schema)),
                            ("trigger_name", t(&trigger.name)),
                            ("event_manipulation", t(event.word())),
                            ("event_object_catalog", database()),
                            ("event_object_schema", t(schema)),
                            ("event_object_table", t(table)),
                            ("action_order", V::I(before.count() as i64 + 1)),
                            ("action_condition", if trigger.when.is_empty() { V::N } else { t(format!("({})", crate::core::rql::overloads::uncoded(&trigger.when))) }),
                            ("action_statement", t(objects::trigger_action(trigger, false))),
                            ("action_orientation", t(if trigger.row_level { "ROW" } else { "STATEMENT" })),
                            ("action_timing", t(objects::timing_word(trigger))),
                            ("action_reference_old_table", trigger.old_table.as_ref().map_or(V::N, |name| t(name))),
                            ("action_reference_new_table", trigger.new_table.as_ref().map_or(V::N, |name| t(name))),
                        ],
                    ));
                }
            }
            rows
        }
        "triggered_update_columns" => model
            .triggers
            .iter()
            .filter(|trigger| !model.is_anothers(&trigger.table) && model.writable_by_viewer(&trigger.table))
            .flat_map(|trigger| {
                let (schema, table) = model.name_listed(&trigger.table);
                trigger.update_columns.iter().map(move |column| {
                    vec![
                        t(&model.database),
                        t(schema),
                        t(&trigger.name),
                        t(&model.database),
                        t(schema),
                        t(table),
                        t(column),
                    ]
                })
            })
            .collect(),
        "view_table_usage" => {
            let mut rows = Vec::new();
            for (name, reads) in &model.view_reads {
                for read in reads {
                    let Some(rel) = model.rels.iter().find(|r| r.name.eq_ignore_ascii_case(read)) else { continue };
                    let (schema, shown) = model.name_listed(name);
                    if model.owned_by_viewer(&rel.name) && model.listed().any(|r| r.kind == "v" && model.name_kept(r) == *name) {
                        rows.push(vec![database(), t(schema), t(shown), database(), public(), t(&rel.name)]);
                    }
                }
            }
            rows
        }
        _ => return None,
    })
}
