//! PostgreSQL catalogue relations, built only when a statement names one.
//!
//! [`crate::core::introspect`] explains why the catalogue is not stored as
//! tables here: the schema lives in a per-table sidecar, the sizes live in the
//! filesystem, and materialising all three into rows costs the whole price of a
//! catalogue to answer questions that are a field read each.
//!
//! That argument is against keeping them. It is not an argument against
//! *producing* them when someone asks: an application written for PostgreSQL
//! reads `pg_stat_user_tables` rather than `SHOW TABLES`, and rewriting the
//! application is not always the caller's option. So a statement naming one of
//! these gets a temporary table built from the same field reads `SHOW` would
//! have made, and nothing is built for a statement that names none.
//!
//! The rows are a snapshot taken when the statement runs, which is what
//! PostgreSQL's statistics views are too.

use rclite::Arc;

use crate::core::database::Database;
use crate::core::database::relation::Relation;
use crate::core::db_type::DbType;
use crate::core::row::schema::SchemaField;
use crate::core::rql::catalog_model::{Described, UserTypes, V};
use crate::core::rql::cte::Materialized;
use crate::pgwire::view_catalogue::{self, Writable};
use smallvec::SmallVec;

/// The catalogue relations this module can produce.
///
/// A slice rather than an array because `pg_stat_statements` is only one of
/// them in a build that records what runs. Without the feature the name is not
/// claimed at all, so a statement selecting from it fails the way PostgreSQL
/// fails when the extension is not installed — rather than returning an empty
/// relation, which a monitor would read as "this server has run nothing".
const VIEWS: &[&str] = &[
    #[cfg(feature = "query_stats")]
    "pg_stat_statements",
    "pg_stat_user_tables",
    "pg_class",
    "pg_namespace",
    "pg_inherits",
    "pg_replication_slots",
    "pg_index",
    "pg_indexes",
    "pg_database",
    "pg_tables",
    "columns",
    "tables",
    "views",
    "pg_views",
    "pg_matviews",
    "sequences",
    "pg_sequences",
    // Built from one model of the database (`catalog_model`).
    "pg_type",
    "pg_proc",
    "pg_range",
    "pg_enum",
    "pg_attribute",
    "pg_attrdef",
    "pg_constraint",
    "pg_rdb_constraint_keys",
    "pg_rdb_search_columns",
    "pg_rdb_analytics_tables",
    "pg_rdb_analytics_jobs",
    "pg_rdb_settling_tables",
    "pg_rdb_columnar_partitions",
    "pg_rdb_columnar_columns",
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
    "pg_partitioned_table",
    "table_constraints",
    "key_column_usage",
    "referential_constraints",
    "table_privileges",
    "role_table_grants",
    "column_privileges",
    "role_column_grants",
    "usage_privileges",
    "routine_privileges",
    "schemata",
];

/// Every relation: [`VIEWS`] and those `catalog_model::relations` adds for
/// management tools.
fn all_views() -> impl Iterator<Item = &'static str> {
    VIEWS.iter().copied().chain(crate::core::rql::catalog_model::tool_relations())
}

/// The catalogue relation with the oid `oid`, which `pg_class` does not list.
pub(crate) fn relation_of(oid: i64) -> Option<&'static str> {
    all_views().find(|view| crate::core::rql::catalog_model::regclass_oid(view) == oid && !needs_qualifier(view))
}

/// The relations built from [`crate::core::rql::catalog_model::Model`].
fn from_model(view: &str) -> bool {
    matches!(view, "pg_class" | "pg_index" | "pg_namespace") || crate::core::rql::catalog_model::is_new_view(view)
}

/// The columns each view is built with, in order.
///
/// The extended query protocol asks what a statement returns *before* running
/// it, and a catalogue view does not exist until it is materialised — so the
/// describe path cannot look its columns up the way it does for a real
/// relation. Answering from here lets it describe one without building it,
/// which matters because materialising at describe time would give `Describe`
/// side effects.
///
/// Without this every catalogue view answered `Describe` with `NoData` and then
/// sent `DataRow`s from `Execute` anyway. Drivers read that as a protocol
/// violation; sqlx surfaced it as rows whose columns could not be read by name,
/// so `SELECT * FROM information_schema.columns` returned the right values under
/// no names at all and any schema introspection failed.
///
/// `catalogue_columns_match_what_is_built` holds this list to what `build`
/// actually creates, so the two cannot drift.
pub fn columns_of(view: &str) -> Option<&'static [(&'static str, DbType)]> {
    #[cfg(feature = "query_stats")]
    use DbType::F64;
    use DbType::{BOOL, DATETIME, I64, STRING};
    if from_model(view) {
        return crate::core::rql::catalog_model::columns_of(view);
    }
    if let Some(columns) = crate::pgwire::declared_partition_statements::analytics::columns_of(view) {
        return Some(columns);
    }
    Some(match view {
        // `pg_stat_statements`, as its extension defines it, minus the columns
        // this engine has no counterpart for. The block counters are the ones
        // dashboards select unconditionally, and are reported as zero rather
        // than omitted so that selecting them parses; `rows_scanned` and
        // `materialised` are this engine's additions, and are the two columns
        // that say *why* a statement is slow — one for scan-bound work and one
        // for the relations a CTE or derived table has to build first. Kept
        // apart rather than summed: they are different kinds of number, and a
        // statement can be expensive for either reason or both. See
        // `core::query_stats`.
        #[cfg(feature = "query_stats")]
        "pg_stat_statements" => &[
            ("userid", I64),
            ("dbid", I64),
            ("toplevel", BOOL),
            ("queryid", I64),
            ("query", STRING),
            ("calls", I64),
            ("total_exec_time", F64),
            ("min_exec_time", F64),
            ("max_exec_time", F64),
            ("mean_exec_time", F64),
            ("stddev_exec_time", F64),
            ("rows", I64),
            ("shared_blks_hit", I64),
            ("shared_blks_read", I64),
            ("rows_scanned", I64),
            ("materialised", I64),
            ("materialised_ms", F64),
        ],
        "columns" => &[
            ("table_catalog", STRING),
            ("table_schema", STRING),
            ("table_name", STRING),
            ("column_name", STRING),
            ("ordinal_position", I64),
            ("is_nullable", STRING),
            ("data_type", STRING),
            ("character_maximum_length", I64),
            ("numeric_precision", I64),
            ("numeric_precision_radix", I64),
            ("numeric_scale", I64),
            ("datetime_precision", I64),
            ("udt_name", STRING),
            ("column_default", STRING),
            ("is_identity", STRING),
            ("identity_generation", STRING),
            ("is_generated", STRING),
            ("generation_expression", STRING),
            ("is_updatable", STRING),
            ("udt_catalog", STRING),
            ("udt_schema", STRING),
            ("character_octet_length", I64),
            ("character_set_catalog", STRING),
            ("character_set_schema", STRING),
            ("character_set_name", STRING),
            ("collation_catalog", STRING),
            ("collation_schema", STRING),
            ("collation_name", STRING),
            ("domain_catalog", STRING),
            ("domain_schema", STRING),
            ("domain_name", STRING),
            ("dtd_identifier", STRING),
            ("interval_type", STRING),
            ("interval_precision", I64),
            ("scope_catalog", STRING),
            ("scope_schema", STRING),
            ("scope_name", STRING),
            ("maximum_cardinality", I64),
            ("is_self_referencing", STRING),
            ("identity_start", STRING),
            ("identity_increment", STRING),
            ("identity_maximum", STRING),
            ("identity_minimum", STRING),
            ("identity_cycle", STRING),
        ],
        "pg_stat_user_tables" => &[
            ("relid", I64),
            ("schemaname", STRING),
            ("relname", STRING),
            ("n_live_tup", I64),
            ("n_dead_tup", I64),
            ("seq_scan", I64),
            ("seq_tup_read", I64),
            ("idx_scan", I64),
            ("idx_tup_fetch", I64),
            ("n_tup_ins", I64),
            ("n_tup_upd", I64),
            ("n_tup_del", I64),
            ("n_tup_hot_upd", I64),
            ("n_mod_since_analyze", I64),
            ("n_ins_since_vacuum", I64),
            ("last_vacuum", DATETIME),
            ("last_autovacuum", DATETIME),
            ("last_analyze", DATETIME),
            ("last_autoanalyze", DATETIME),
            ("vacuum_count", I64),
            ("autovacuum_count", I64),
            ("analyze_count", I64),
            ("autoanalyze_count", I64),
            ("last_seq_scan", DATETIME),
            ("last_idx_scan", DATETIME),
            ("n_tup_newpage_upd", I64),
        ],
        "pg_replication_slots" => &[
            ("slot_name", STRING),
            ("plugin", STRING),
            ("slot_type", STRING),
            ("datoid", I64),
            ("database", STRING),
            ("temporary", BOOL),
            ("active", BOOL),
            ("active_pid", I64),
            ("xmin", I64),
            ("catalog_xmin", I64),
            ("restart_lsn", STRING),
            ("confirmed_flush_lsn", STRING),
            ("wal_status", STRING),
            ("safe_wal_size", I64),
            ("two_phase", BOOL),
            ("conflicting", BOOL),
        ],
        "pg_indexes" => &[
            ("schemaname", STRING),
            ("tablename", STRING),
            ("indexname", STRING),
            ("tablespace", STRING),
            ("indexdef", STRING),
        ],
        "pg_database" => &[
            ("oid", I64),
            ("datname", STRING),
            ("datdba", I64),
            ("encoding", I64),
            ("datcollate", STRING),
            ("datctype", STRING),
            ("datistemplate", BOOL),
            ("datallowconn", BOOL),
            ("datconnlimit", I64),
            ("datlocprovider", STRING),
            ("datlocale", STRING),
            ("daticulocale", STRING),
            ("daticurules", STRING),
            ("datacl", DbType::ARRAY),
            ("dattablespace", I64),
            ("datfrozenxid", I64),
            ("datminmxid", I64),
            ("datcollversion", STRING),
        ],
        "tables" => &[
            ("table_catalog", STRING),
            ("table_schema", STRING),
            ("table_name", STRING),
            ("table_type", STRING),
            ("self_referencing_column_name", STRING),
            ("reference_generation", STRING),
            ("user_defined_type_catalog", STRING),
            ("user_defined_type_schema", STRING),
            ("user_defined_type_name", STRING),
            ("is_insertable_into", STRING),
            ("is_typed", STRING),
            ("commit_action", STRING),
        ],
        "schemata" => &[
            ("catalog_name", STRING),
            ("schema_name", STRING),
            ("schema_owner", STRING),
            ("default_character_set_catalog", STRING),
            ("default_character_set_schema", STRING),
            ("default_character_set_name", STRING),
            ("sql_path", STRING),
        ],
        "pg_inherits" => &[("inhrelid", I64), ("inhparent", I64), ("inhseqno", I64), ("inhdetachpending", BOOL)],
        "views" => &[
            ("table_catalog", STRING),
            ("table_schema", STRING),
            ("table_name", STRING),
            ("view_definition", STRING),
            ("check_option", STRING),
            ("is_updatable", STRING),
            ("is_insertable_into", STRING),
            ("is_trigger_updatable", STRING),
            ("is_trigger_deletable", STRING),
            ("is_trigger_insertable_into", STRING),
        ],
        "pg_views" => &[("schemaname", STRING), ("viewname", STRING), ("viewowner", STRING), ("definition", STRING)],
        "pg_matviews" => &[
            ("schemaname", STRING),
            ("matviewname", STRING),
            ("matviewowner", STRING),
            ("ispopulated", BOOL),
            ("definition", STRING),
            ("tablespace", STRING),
            ("hasindexes", BOOL),
        ],
        "sequences" => &[
            ("sequence_catalog", STRING),
            ("sequence_schema", STRING),
            ("sequence_name", STRING),
            ("data_type", STRING),
            ("start_value", STRING),
            ("minimum_value", STRING),
            ("maximum_value", STRING),
            ("increment", STRING),
            ("cycle_option", STRING),
            ("numeric_precision", I64),
            ("numeric_precision_radix", I64),
            ("numeric_scale", I64),
        ],
        "pg_sequences" => &[
            ("schemaname", STRING),
            ("sequencename", STRING),
            ("data_type", STRING),
            ("start_value", I64),
            ("min_value", I64),
            ("max_value", I64),
            ("increment_by", I64),
            ("cycle", BOOL),
            ("cache_size", I64),
            ("last_value", I64),
            ("sequenceowner", STRING),
        ],
        _ => return None,
    })
}

/// Every catalogue view a statement reads.
pub fn views_named(sql: &str) -> Vec<&'static str> {
    if !may_name_a_view(sql) {
        return Vec::new();
    }
    let words = words_of(sql);
    all_views().filter(|view| words.contains(view) && names_relation(sql, view)).collect()
}

/// The catalogue view a statement reads, if it reads one.
///
/// The same test [`materialize`] applies, so a statement that merely contains
/// the word does not match.
pub fn view_of_statement(sql: &str) -> Option<&'static str> {
    if !may_name_a_view(sql) {
        return None;
    }
    let words = words_of(sql);
    all_views().find(|view| words.contains(view) && names_relation(sql, view))
}

/// The words of `sql`, lowercased: what a view's name is looked up in before
/// [`names_relation`] reads the statement for it. There are over a hundred
/// views, and each of them read the whole text.
struct Words(std::collections::HashSet<String>);

impl Words {
    fn contains(&self, word: &str) -> bool {
        self.0.contains(word)
    }
}

fn words_of(sql: &str) -> Words {
    Words(
        sql.split(|c: char| !(c.is_ascii_alphanumeric() || c == '_'))
            .filter(|w| !w.is_empty())
            .map(str::to_ascii_lowercase)
            .collect(),
    )
}

/// Whether `sql` could name any of [`VIEWS`]: each is `pg_…`, or is matched
/// only under an `information_schema.` or `pg_catalog.` qualifier
/// ([`needs_qualifier`]), so a statement holding neither `pg_` nor
/// `information_schema.`, in any case, names none. One pass, where
/// [`names_relation`] lowercases the whole statement once per view.
pub(crate) fn may_name_a_view(sql: &str) -> bool {
    let b = sql.as_bytes();
    let at = |word: &[u8]| {
        memchr::memchr2_iter(word[0], word[0].to_ascii_uppercase(), b)
            .any(|i| b.len() - i >= word.len() && b[i..i + word.len()].eq_ignore_ascii_case(word))
    };
    at(b"pg_") || at(b"__regclass_name") || at(b"__regproc") || at(b"__regcollation_name") || at(b"__regrole_name") || at(b"information_schema.") || at(b"information_schema\"")
}

/// A schema equivalent to the one the materialised view will have, for
/// describing a statement without building it.
pub fn synthetic_schema(view: &str) -> Option<SmallVec<[SchemaField; 20]>> {
    let columns = columns_of(view)?;
    let mut fields: SmallVec<[SchemaField; 20]> = SmallVec::new();
    let mut offset = 0u64;
    for (order, (name, ty)) in columns.iter().enumerate() {
        let size = ty.get_size();
        fields.push(SchemaField::new(
            name.to_string(),
            ty.clone(),
            size,
            offset,
            order as u64,
            false,
        ));
        offset += size as u64;
    }
    Some(fields)
}

/// The one schema this engine has.
const SCHEMA: &str = "public";

/// Catalogue relations that are only recognised when they are qualified.
///
/// `columns` is `information_schema.columns`, and the bare word is far too
/// common to claim: it is a keyword in `SHOW COLUMNS FROM t`, and it is a
/// perfectly ordinary table name. Claiming it rewrote the keyword — `SHOW
/// COLUMNS FROM "rdb_roles"` became `SHOW __cat_columns_… FROM "rdb_roles"`,
/// which returned one empty column and left every client that asks a table for
/// its columns believing it had none.
const QUALIFIED_ONLY: &[&str] = &[
    "schemata",
    "columns",
    "tables",
    "views",
    "sequences",
    "table_constraints",
    "key_column_usage",
    "referential_constraints",
    "table_privileges",
    "role_table_grants",
    "column_privileges",
    "role_column_grants",
    "usage_privileges",
    "routine_privileges",
];

/// Whether `view` may only be matched with its schema in front of it.
fn needs_qualifier(view: &str) -> bool {
    QUALIFIED_ONLY.iter().copied().chain(crate::core::rql::catalog_model::information_schema_names()).any(|v| v.eq_ignore_ascii_case(view))
}

/// True when `name` is a catalogue relation, with or without a `pg_catalog.`
/// qualifier.
pub fn is_catalog_view(name: &str) -> bool {
    let trimmed = name.trim().trim_matches('"');
    let qualified = trimmed.contains('.');
    let bare = trimmed
        .rsplit('.')
        .next()
        .unwrap_or(trimmed)
        .trim_matches('"');
    all_views().any(|v| v.eq_ignore_ascii_case(bare) && (qualified || !needs_qualifier(v)))
}

/// Whether a relation written so in a statement is the catalogue's, whatever
/// view or sequence a database keeps by its last name: `pg_tables`,
/// `information_schema.tables`. PostgreSQL finds `pg_catalog` first; the one
/// in `public` is `public.pg_tables`.
pub(crate) fn is_the_catalogues(written: &str) -> bool {
    let plain: String = written.chars().filter(|c| *c != '"' && !c.is_whitespace()).collect();
    match plain.rsplit_once('.') {
        Some((schema, _)) if !["information_schema", "pg_catalog"].iter().any(|s| s.eq_ignore_ascii_case(schema)) => false,
        _ => is_catalog_view(&plain),
    }
}

/// Builds every catalogue relation the statement names and points it at them.
///
/// Returns `None` when the statement names none, which is the ordinary case and
/// costs one scan of the text.
pub async fn materialize(
    sql: &str,
    database: &Arc<Database>,
    tx: crate::core::mvcc::transaction::TxId,
    // Only `pg_database` needs it, and only a session has one: a `Database`
    // is owned by the catalogue and holds no way back up to it. `None` builds
    // the view with the current database as its only row, which is the truth
    // for a process serving one.
    catalog: Option<&Arc<crate::core::database::catalog::DatabaseCatalog>>,
) -> Result<Option<Materialized>, String> {
    if !may_name_a_view(sql) {
        return Ok(None);
    }
    let unquoted = unquote_catalog_names(sql);
    let sql = unquoted.as_deref().unwrap_or(sql);
    let positions = constraint_key_positions(sql);
    let sql = positions.as_deref().unwrap_or(sql);
    // The publication relations are empty only while the database has no
    // publication: since logical replication they list what CREATE
    // PUBLICATION made, and an empty answer then hid them.
    let publications = crate::core::sql_scan::contains_ignore_ascii_case(sql, b"pg_publication")
        && Box::pin(crate::core::rql::publications::load(database, Some(tx)))
            .await
            .is_ok_and(|p| !p.is_empty());
    let column_lists = without_publication_column_lists(sql);
    let sql = column_lists.as_deref().unwrap_or(sql);
    // A name a `regclass` cast could not place, in a text no session read
    // yet (a view's query); `user_types::rewrite` has the rest.
    let view_tx = (tx != crate::core::mvcc::transaction::FROZEN_TX).then_some(tx);
    let named = crate::core::rql::reg_casts::resolve(database, sql, view_tx).await.map_err(|(_, message)| message)?;
    let sql = named.as_deref().unwrap_or(sql);
    let words = words_of(sql);
    // The triggers and the policies likewise, once there are any.
    let mut filled: Vec<&str> = Vec::new();
    if publications {
        filled.push("pg_publication");
    }
    if words.contains("pg_trigger")
        && Box::pin(crate::core::rql::triggers::load(database, None, view_tx)).await.is_ok_and(|t| !t.is_empty())
    {
        filled.push("pg_trigger");
    }
    if words.contains("pg_policy") && Box::pin(crate::core::rql::policies::load(database, None, view_tx)).await.is_ok_and(|p| !p.is_empty()) {
        filled.push("pg_policy");
    }
    let plainer = filled.contains(&"pg_trigger").then(|| psql_details(sql)).flatten();
    let sql = plainer.as_deref().unwrap_or(sql);
    let shortcut = empty_answer(sql, &filled);
    let sql = shortcut.as_deref().unwrap_or(sql);
    let wanted: Vec<String> =
        all_views().filter(|view| words.contains(view) && names_relation(sql, view)).map(str::to_string).collect();
    // The functions that read the catalogue by oid read the model
    // (`catalog_model::lookup`): a statement calling one on its own
    // (`SELECT pg_table_size('t'::regclass)`) builds it too, or it would
    // read whichever model an earlier statement left, or none.
    let reads_model = READS_MODEL.iter().any(|f| words.contains(f));
    if wanted.is_empty() && !reads_model {
        // No relation, but names now looked up.
        return Ok(named.is_some().then(|| Materialized { rewritten: sql.to_string(), temps: Vec::new() }));
    }
    // `pg_database_size`: every database's files measured here, where the
    // storage layer is, for the function to read (`database_bytes`).
    if words.contains("pg_database_size") || words.contains("pg_tablespace_size") {
        measure_databases(database, catalog).await?;
    }
    crate::owner_probe!(crate::core::mvcc::owner::probe::Site::Catalog, tx, database);

    let mut temps: Vec<String> = Vec::new();
    let mut rewritten = sql.to_string();

    // `pg_total_relation_size(c.oid)` becomes `c.relsize`: the figure is read
    // when `pg_class` is built, where the storage layer is reachable, rather
    // than by a function the row evaluator has no way to answer.
    if names_relation(sql, "pg_class") {
        rewritten = rewrite_size_calls(&rewritten);
    }

    // Same treatment for the WAL position functions: `pg_current_wal_lsn()`
    // becomes the engine's own commit LSN as a literal, and
    // `pg_wal_lsn_diff(a, b)` becomes the subtraction it is. The row evaluator
    // has no way to reach the WAL, and a monitor's `SELECT` should not fail on
    // a function that is one field read away.
    if wanted.iter().any(|v| v == "pg_replication_slots") {
        rewritten = rewrite_wal_calls(&rewritten, database);
    }

    // `pg_get_expr(indpred, indrelid)` renders an index's partial predicate.
    // No index here has one, so the answer is always the empty predicate, and
    // a client filtering on it — `pg_get_expr(...) ILIKE '%<uuid>%'`, looking
    // for the partial index covering one value — correctly matches nothing.
    // Left alone the whole statement failed instead, which reads as "the index
    // could not be checked" rather than "there is no such index".
    rewritten = rewrite_reg_casts(&rewritten);
    if let Some(oids) = crate::core::rql::catalog_model::with_oids(&rewritten) {
        rewritten = oids;
    }

    // One model for every relation of the statement built from it, and for
    // the functions that read the catalogue by oid while it runs
    // (`catalog_model::publish`).
    // Where a catalogue statement's time goes, at debug: the model, then each
    // relation built. Keycloak's install spent ~60 s in these.
    let started = std::time::Instant::now();
    let model = if reads_model || wanted.iter().any(|v| from_model(v)) {
        let mut model = model_for(database, tx).await?;
        if words.contains("pg_relation_is_updatable") || words.contains("pg_column_is_updatable") {
            let view_tx = (tx != crate::core::mvcc::transaction::FROZEN_TX).then_some(tx);
            let views = crate::core::rql::views::load_listed(database, view_tx).await?;
            model.writable = Box::pin(Writable::load(database, &views, view_tx)).await?;
        }
        // The built-in functions and operators the statement can use.
        for (view, rows) in [("pg_proc", &mut model.functions_needed), ("pg_operator", &mut model.operators_needed)] {
            if wanted.iter().any(|v| v == view) {
                *rows = crate::core::rql::catalog_model::needed(&rewritten, view);
            }
        }
        let model = std::sync::Arc::new(model);
        crate::core::rql::catalog_model::publish(database.id, model.clone());
        Some(model)
    } else {
        None
    };
    let model_us = started.elapsed().as_micros();
    let mut built_us: Vec<(&str, u128)> = Vec::new();
    let system = SystemColumns::named_in(&words);
    for view in &wanted {
        let at = std::time::Instant::now();
        let function_oids = function_columns(view, &rewritten);
        let result = build(view, database, tx, catalog, model.as_deref(), system, &function_oids).await;
        built_us.push((view.as_str(), at.elapsed().as_micros()));
        match result {
            Ok(temp) => {
                rewritten = replace_relation(&rewritten, view, &temp);
                temps.push(temp);
            }
            Err(e) => {
                // Whatever was built before the failure is dropped: the caller
                // is handed nothing by an `Err` and cannot clean up.
                crate::core::rql::cte::drop_temps(database, &temps, tx).await;
                return Err(e);
            }
        }
    }

    log::debug!("catalogue built in {} us: model {} us, {:?}", started.elapsed().as_micros(), model_us, built_us);
    Ok(Some(Materialized { rewritten, temps }))
}

/// The functions that read the statement's model.
const READS_MODEL: &[&str] = &[
    "pg_table_size",
    "pg_relation_size",
    "pg_total_relation_size",
    "pg_indexes_size",
    "pg_database_size",
    "pg_get_indexdef",
    "pg_get_constraintdef",
    "pg_get_triggerdef",
    "pg_get_functiondef",
    "pg_get_function_result",
    "pg_get_function_arguments",
    "pg_get_function_identity_arguments",
    "pg_get_partkeydef",
    "pg_get_userbyid",
    "acldefault",
    "pg_relation_is_publishable",
    "pg_relation_is_updatable",
    "pg_column_is_updatable",
    "pg_tablespace_size",
    "pg_stat_get_live_tuples",
    // What `relation::regclass` over `pg_locks` is written as.
    "__regclass_name",
    // `oid::regproc` and `oid::regprocedure`.
    "__regproc_name",
    "__regprocedure_name",
    // `oid::regcollation`.
    "__regcollation_name",
    "__regrole_name",
];

/// The system columns a statement asks a catalogue relation for. PostgreSQL
/// has them on every table and lists them in no `SELECT *`; built only for
/// a statement that names one, and then a `*` beside it shows them, which
/// no tool writes.
#[derive(Clone, Copy, Default)]
struct SystemColumns {
    xmin: bool,
    tableoid: bool,
}

impl SystemColumns {
    fn named_in(words: &Words) -> SystemColumns {
        SystemColumns { xmin: words.contains("xmin"), tableoid: words.contains("tableoid") }
    }
}

/// psql's `\d` asks which of a table's triggers were cloned from a parent
/// table's (`tgparentid`, through `pg_partition_ancestors`) and which
/// internal ones are such a clone's: no trigger here is either, so the CASE
/// is NULL and the test adds no row. (The CASE is in a call by now, that
/// shows its `regclass`: `named_types`.)
fn psql_details(sql: &str) -> Option<String> {
    let edits = [
        (r"(?is)(?:\b__regclass_name\()?\bCASE\s+WHEN\s+t\.tgparentid\s*!=\s*0\s+THEN\s*\(.*?\)\s*END\s*\)?\s+AS\s+parent\b", "NULL AS parent"),
        (
            r"(?is)\s+OR\s+EXISTS\s*\(\s*SELECT\s+1\s+FROM\s+(?:pg_catalog\.)?pg_depend\s+WHERE\s+objid\s*=\s*t\.oid\s+AND\s+refclassid\s*=\s*[^()]*\)",
            "",
        ),
    ];
    let mut out = sql.to_string();
    for (pattern, with) in edits {
        out = regex::Regex::new(pattern).ok()?.replace(&out, regex::NoExpand(with)).into_owned();
    }
    (out != sql).then_some(out)
}

/// pgjdbc's foreign-key queries (getImportedKeys, getExportedKeys,
/// getCrossReference) pair each constraint with key positions through
/// `pg_catalog.generate_series(1, 32) pos(n)` and read `con.conkey[pos.n]`
/// and `con.confkey[pos.n]`. A subscript over two relations is no key the
/// join planner can use, so it took cross products: 350 ms for one table,
/// 2.8 s filtered on the referenced table, and "the join would hold more
/// than 29826161 rows" over a whole schema (PG 18: ~6 ms).
///
/// Rewritten onto `pg_rdb_constraint_keys`, one row per constraint key
/// position: `pos` becomes that relation, the subscripts its `conkey` and
/// `confkey` columns, and `pos.conoid = con.oid AND pos.n <= 32` joins the
/// WHERE. Equal answers: past an array's end the subscript is NULL, and each
/// one is required to sit in an equality, which NULL fails, so those rows
/// went in neither form. Left as written when any of that does not hold: an
/// alias other than one `pg_constraint`, a subscript outside an equality, a
/// top-level OR (the added conjuncts would bind to one side of it).
fn constraint_key_positions(sql: &str) -> Option<String> {
    let lower = sql.to_ascii_lowercase();
    let call = lower.find("generate_series(")?;
    let mut start = call;
    if lower[..call].ends_with("pg_catalog.") {
        start -= "pg_catalog.".len();
    }
    let open = call + "generate_series".len();
    let close = open + lower[open..].find(')')?;
    let (first, last) = lower[open + 1..close].split_once(',')?;
    if first.trim() != "1" {
        return None;
    }
    let bound: u32 = last.trim().parse().ok()?;
    // ` pos(n)` after the call.
    let rest = &lower[close + 1..];
    let alias_at = close + 1 + (rest.len() - rest.trim_start().len());
    let alias_len = lower[alias_at..].bytes().take_while(|b| b.is_ascii_alphanumeric() || *b == b'_').count();
    if alias_len == 0 {
        return None;
    }
    let alias = &lower[alias_at..alias_at + alias_len];
    let after_alias = &lower[alias_at + alias_len..];
    let column_open = alias_at + alias_len + (after_alias.len() - after_alias.trim_start().len());
    if lower.as_bytes().get(column_open) != Some(&b'(') {
        return None;
    }
    let column_close = column_open + lower[column_open..].find(')')?;
    if lower[column_open + 1..column_close].trim() != "n" {
        return None;
    }
    let call_end = column_close + 1;

    // Every `X.conkey[alias.n]` / `X.confkey[alias.n]`, of one X, each beside
    // an `=` that is not `<=`, `>=` or `!=`; no other subscript by the alias.
    let subscript = format!("[{alias}.n]");
    let bytes = lower.as_bytes();
    let mut constraint: Option<&str> = None;
    let mut uses: Vec<(usize, usize, &str)> = Vec::new();
    let mut from = 0;
    while let Some(at) = lower[from..].find(&subscript) {
        let at = from + at;
        let column = ["conkey", "confkey"].into_iter().find(|c| lower[..at].ends_with(&format!(".{c}")))?;
        let dot = at - column.len() - 1;
        let owner_len = lower[..dot].bytes().rev().take_while(|b| b.is_ascii_alphanumeric() || *b == b'_').count();
        if owner_len == 0 {
            return None;
        }
        let owner = &lower[dot - owner_len..dot];
        if constraint.is_some_and(|c| c != owner) {
            return None;
        }
        constraint = Some(owner);
        let begin = dot - owner_len;
        let end = at + subscript.len();
        let before = lower[..begin].trim_end();
        let after = lower[end..].trim_start();
        let eq_before = before.ends_with('=') && !before[..before.len() - 1].ends_with(['<', '>', '!']);
        let eq_after = after.starts_with('=');
        if !(eq_before || eq_after) {
            return None;
        }
        uses.push((begin, end, column));
        from = end;
    }
    let constraint = constraint?;
    // The owner is `pg_constraint`, under that alias.
    let declared = [format!("pg_constraint {constraint}"), format!("pg_constraint as {constraint}")];
    if !declared.iter().any(|d| {
        lower.match_indices(d.as_str()).any(|(i, _)| {
            lower[i + d.len()..].bytes().next().is_none_or(|b| !(b.is_ascii_alphanumeric() || b == b'_'))
        })
    }) {
        return None;
    }
    // One top-level WHERE, with no top-level OR in what follows it.
    let mut depth = 0i32;
    let mut where_at = None;
    let mut i = 0;
    while i < bytes.len() {
        match bytes[i] {
            b'\'' => {
                i = crate::core::sql_scan::skip_quoted(bytes, i).unwrap_or(bytes.len());
                continue;
            }
            b'(' => depth += 1,
            b')' => depth -= 1,
            _ if depth == 0 => {
                let word = |w: &str| {
                    lower[i..].starts_with(w)
                        && (i == 0 || !(bytes[i - 1].is_ascii_alphanumeric() || bytes[i - 1] == b'_'))
                        && bytes.get(i + w.len()).is_none_or(|b| !(b.is_ascii_alphanumeric() || *b == b'_'))
                };
                if word("where") {
                    if where_at.is_some() {
                        return None;
                    }
                    where_at = Some(i);
                } else if where_at.is_some() && word("or") {
                    return None;
                }
            }
            _ => {}
        }
        i += 1;
    }
    let where_at = where_at?;
    if where_at < call_end {
        return None;
    }

    // Applied from the back, so earlier offsets hold.
    let mut edits: Vec<(usize, usize, String)> = uses
        .iter()
        .map(|(begin, end, column)| (*begin, *end, format!("{alias}.{column}")))
        .collect();
    edits.push((
        where_at,
        where_at + "where".len(),
        format!("WHERE {alias}.conoid = {constraint}.oid AND {alias}.n <= {bound} AND"),
    ));
    edits.push((start, call_end, format!("pg_rdb_constraint_keys {alias}")));
    edits.sort_by_key(|e| std::cmp::Reverse(e.0));
    let mut out = sql.to_string();
    for (begin, end, text) in edits {
        out.replace_range(begin..end, &text);
    }
    Some(out)
}

/// The `regclass` and `regtype` casts of a catalogue statement, as this
/// engine reads them: a name's cast (`'items'::regclass`, how an ORM asks for
/// a table's columns) as the oid it names, a number's as that number, and a
/// column's (`conrelid::regclass`, which `psql` prints) as the relation's
/// name, `__regclass_name(conrelid)`; `x::regtype` as `format_type(x, NULL)`.
/// `psql`'s `(SELECT pg_partition_ancestors(r) UNION ALL VALUES (r))`, the
/// relation and the ancestors it was partitioned from, is `(r)`: nothing
/// here is a partition of another relation. For the same reason
/// `pg_partition_ancestors(oid)` in a `FROM` list, which `psql`'s `\d` reads
/// a partitioned table's foreign keys through, is the one row `relid = oid`.
/// A cast qualified by `pg_catalog.`, as `psql` 18 writes them
/// (`'16384'::pg_catalog.regclass`), is the cast unqualified.
pub(crate) fn rewrite_reg_casts(sql: &str) -> String {
    let lower = sql.to_ascii_lowercase();
    if !lower.contains("::reg") && !lower.contains("pg_catalog.reg") && !lower.contains("pg_partition_ancestors") {
        return sql.to_string();
    }
    let sql = match regex::Regex::new(
        // (The `VALUES` is a `SELECT` by now: `set_branches::values_as_selects`.)
        r"(?i)\(\s*SELECT\s+(?:pg_catalog\s*\.\s*)?pg_partition_ancestors\s*\([^()]*\)\s+UNION\s+ALL\s+(?:VALUES\s*\(([^()]*)\)|SELECT\s+([^()]*?)\s+AS\s+column1)\s*\)",
    ) {
        Ok(re) => re.replace_all(sql, "($1$2)").into_owned(),
        Err(_) => sql.to_string(),
    };
    let sql = match regex::Regex::new(
        r"(?i)(,|\bFROM|\bJOIN)(\s*)(?:pg_catalog\s*\.\s*)?pg_partition_ancestors\s*\(\s*'?(\d+)'?\s*\)",
    ) {
        Ok(re) => re.replace_all(&sql, "$1$2(VALUES ($3)) AS pg_partition_ancestors(relid)").into_owned(),
        Err(_) => sql,
    };
    // A function named as `regproc` (`typinput = 'array_in'::regproc`,
    // pgjdbc's type cache): `pg_type.typinput` and its kin hold the name.
    let sql = match regex::Regex::new(r"(?i)'(?:pg_catalog\.)?([a-z0-9_]+)'\s*::\s*(?:pg_catalog\s*\.\s*)?regproc\b") {
        Ok(re) => re.replace_all(&sql, "'$1'").into_owned(),
        Err(_) => sql,
    };
    let sql = match regex::Regex::new(r"(?i)::\s*pg_catalog\s*\.\s*(reg(?:class|type|namespace|role))\b") {
        Ok(re) => re.replace_all(&sql, "::$1").into_owned(),
        Err(_) => sql,
    };
    let grouped = lower.contains("group by");
    let ordered = lower.contains("order by");
    let bytes = sql.as_bytes();
    let mut out = String::with_capacity(sql.len());
    let mut i = 0usize;
    while i < bytes.len() {
        if let Some(end) = crate::core::sql_scan::skip_quoted(bytes, i) {
            out.push_str(&sql[i..end]);
            i = end.max(i + 1);
            continue;
        }
        let rest = &sql[i..];
        let cast = ["::regclass", "::regtype", "::regnamespace", "::regrole"].iter().find(|c| {
            rest.len() >= c.len()
                && rest[..c.len()].eq_ignore_ascii_case(c)
                && !rest[c.len()..].starts_with(|ch: char| ch.is_ascii_alphanumeric() || ch == '_')
        });
        let Some(cast) = cast else {
            let ch = rest.chars().next().expect("in bounds");
            out.push(ch);
            i += ch.len_utf8();
            continue;
        };
        let class = *cast == "::regclass";
        let trimmed = out.trim_end().len();
        // A column cast on to its number (`oid::regclass::oid`) is that.
        let on = rest[cast.len()..].trim_start().strip_prefix("::").map(str::trim_start);
        let numbered = on.is_some_and(|ty| ["oid", "bigint", "int8", "integer", "int4", "int"].iter().any(|word| crate::core::sql_scan::starts_with_keyword(ty, word)));
        if numbered && out[..trimmed].ends_with(|c: char| c.is_ascii_alphabetic() || matches!(c, '_' | '"')) {
            // (The cast to `oid` too, of a column that is one: no reader of a
            // query's items after this knows the type. A name's, as in
            // `relname::regclass::oid`, is refused, and not read as an oid.)
            let word = out[..trimmed].trim_end_matches('"');
            let word = &word[word.rfind(|c: char| !(c.is_ascii_alphanumeric() || c == '_')).map_or(0, |at| at + 1)..];
            let word = word.to_ascii_lowercase();
            let is_an_oid = word == "oid" || word.ends_with("relid") || word.ends_with("typid");
            i = match on {
                Some(ty) if is_an_oid && crate::core::sql_scan::starts_with_keyword(ty, "oid") => sql.len() - ty.len() + "oid".len(),
                _ => i + cast.len(),
            };
            continue;
        }
        if *cast == "::regnamespace" && out[..trimmed].ends_with('\'') {
            // A literal is the input direction: the schema it names, as its
            // oid (Directus: `rel.relnamespace IN ('public'::regnamespace)`).
            // It was taken for a column, and the CASE went after the quote.
            let ob = out[..trimmed].as_bytes();
            let mut k = ob.len() - 1;
            let start = loop {
                match ob[..k].iter().rposition(|&b| b == b'\'') {
                    Some(q) if q > 0 && ob[q - 1] == b'\'' => k = q - 1,
                    found => break found,
                }
            };
            if let Some(start) = start {
                let text = out[start + 1..trimmed - 1].replace("''", "'");
                let text = text.trim();
                let name = if text.starts_with('"') { text.trim_matches('"').to_string() } else { text.to_ascii_lowercase() };
                let oid = match name.as_str() {
                    "pg_catalog" => Some(crate::core::rql::catalog_model::NS_CATALOG),
                    "public" => Some(crate::core::rql::catalog_model::NS_PUBLIC),
                    "information_schema" => Some(crate::core::rql::catalog_model::NS_INFORMATION_SCHEMA),
                    n => n.parse::<i64>().ok(),
                };
                // A schema this engine does not have stays as written, and
                // is refused, as PostgreSQL refuses it.
                if let Some(oid) = oid {
                    out.truncate(start);
                    out.push_str(&oid.to_string());
                    i += cast.len();
                    continue;
                }
            }
            out.push_str(cast);
            i += cast.len();
            continue;
        }
        if matches!(*cast, "::regnamespace" | "::regrole") {
            // A column's: the schema's or the role's name.
            let ob = out[..trimmed].as_bytes();
            let start = ob
                .iter()
                .rposition(|&b| !(b.is_ascii_alphanumeric() || b == b'_' || b == b'.' || b == b'"'))
                .map_or(0, |p| p + 1);
            let operand = out[start..trimmed].to_string();
            out.truncate(start);
            if *cast == "::regrole" {
                out.push_str(&format!("pg_get_userbyid({operand})"));
            } else {
                out.push_str(&format!(
                    "CASE {operand} WHEN {} THEN 'pg_catalog' WHEN {} THEN 'public' WHEN {} THEN 'information_schema' END",
                    crate::core::rql::catalog_model::NS_CATALOG,
                    crate::core::rql::catalog_model::NS_PUBLIC,
                    crate::core::rql::catalog_model::NS_INFORMATION_SCHEMA
                ));
            }
            i += cast.len();
            continue;
        }
        out.truncate(trimmed);
        let ob = out.as_bytes();
        if ob.last() == Some(&b'\'') {
            // The literal's opening quote, past doubled ones.
            let mut k = ob.len() - 1;
            let start = loop {
                match ob[..k].iter().rposition(|&b| b == b'\'') {
                    Some(q) if q > 0 && ob[q - 1] == b'\'' => k = q - 1,
                    Some(q) => break Some(q),
                    None => break None,
                }
            };
            if let Some(start) = start {
                let text = out[start + 1..out.len() - 1].replace("''", "'");
                let oid = match text.trim().parse::<i64>() {
                    Ok(n) => n,
                    Err(_) if class => {
                        let name = text.rsplit('.').next().unwrap_or(&text);
                        let name =
                            if name.starts_with('"') { name.trim_matches('"').to_string() } else { name.to_ascii_lowercase() };
                        // A system catalogue is its fixed oid, the one
                        // `pg_depend.classid` and `pg_description.classoid`
                        // hold: `classid = 'pg_class'::regclass` found none.
                        crate::core::rql::catalog_model::regclass_oid(&name)
                    }
                    Err(_) => crate::core::rql::catalog_model::type_oid_by_name(&text),
                };
                out.truncate(start);
                out.push_str(&oid.to_string());
                i += cast.len();
                continue;
            }
        }
        let start = ob
            .iter()
            .rposition(|&b| !(b.is_ascii_alphanumeric() || b == b'_' || b == b'.' || b == b'"'))
            .map_or(0, |p| p + 1);
        let operand = out[start..].to_string();
        if operand.is_empty() || operand.as_bytes()[0].is_ascii_digit() {
            // A number is its own oid; anything else is left as written.
            if !operand.is_empty() {
                i += cast.len();
            } else {
                out.push_str(cast);
                i += cast.len();
            }
            continue;
        }
        out.truncate(start);
        // A whole select item keeps the column's name, as PostgreSQL's does.
        // Not in a grouped query, whose key would then be the name; nor
        // under `::text` in an ordered one, where `ORDER BY 1` is read as
        // the item over again and the name would shadow its column.
        let shown = |end: usize| {
            crate::core::sql_scan::whole_select_item(&format!("{out}{operand}{}", &sql[end..]), out.len(), out.len() + operand.len())
        };
        let mut end = i + cast.len();
        let mut label = String::new();
        if class && !grouped && shown(end) {
            label = format!(" AS {}", crate::core::rql::reg_casts::cast_column_name(&operand));
        } else if class
            && !grouped
            && !ordered
            && let Some(text) = ["::text", "::varchar", "::name"].iter().find(|c| {
                sql.as_bytes().get(end..end + c.len()).is_some_and(|b| b.eq_ignore_ascii_case(c.as_bytes()))
                    && !sql.as_bytes().get(end + c.len()).is_some_and(|b| b.is_ascii_alphanumeric() || *b == b'_')
            })
            && shown(end + text.len())
        {
            // The name is text already.
            end += text.len();
            label = format!(" AS {}", crate::core::rql::reg_casts::cast_column_name(&operand));
        }
        if class {
            out.push_str(&format!("__regclass_name({operand}){label}"));
        } else {
            out.push_str(&format!("format_type({operand}, NULL)"));
        }
        i = end;
    }
    out
}

/// The catalogue relations that hold no rows here: no extended statistics,
/// rewrite rule or extension exists in this engine, and no publication,
/// trigger or policy until one is created ([`empty_answer`]'s `filled`).
const ALWAYS_EMPTY: &[&str] = &[
    "pg_inherits",
    "pg_trigger",
    "pg_policy",
    "pg_statistic_ext",
    "pg_publication",
    "pg_publication_rel",
    "pg_publication_namespace",
    "pg_rewrite",
    "pg_extension",
    "pg_foreign_data_wrapper",
    "pg_foreign_server",
    "pg_foreign_table",
    "pg_user_mappings",
    // Not `pg_depend`: it lists the sequences columns own.
    // Not `pg_description`: it holds the stored comments (`rql::comments`).
    // Not `pg_enum`: it holds the enum types' labels (`user_types`).
];

/// psql's `\d` lists a table's publications with each one's column list,
/// `CASE WHEN pr.prattrs IS NOT NULL THEN (SELECT string_agg(attname, …)
/// … WHERE attnum = prattrs[s]) ELSE NULL END`: a subquery correlated through
/// an array subscript, which this engine does not read. A publication here
/// never has a column list, so `prattrs` is always NULL and so is the CASE:
/// it becomes `NULL`. `None` when the statement has no such CASE.
fn without_publication_column_lists(sql: &str) -> Option<String> {
    fn find_ignore_ascii_case(hay: &[u8], needle: &[u8]) -> Option<usize> {
        hay.windows(needle.len()).position(|w| w.eq_ignore_ascii_case(needle))
    }
    let mut out = String::new();
    let mut rest = sql;
    let mut changed = false;
    while let Some(at) = find_ignore_ascii_case(rest.as_bytes(), b"CASE WHEN pr.prattrs IS NOT NULL THEN") {
        let Some(end_rel) = find_ignore_ascii_case(rest[at..].as_bytes(), b"ELSE NULL END") else { break };
        let end = at + end_rel + "ELSE NULL END".len();
        out.push_str(&rest[..at]);
        out.push_str("NULL");
        rest = &rest[end..];
        changed = true;
    }
    if !changed {
        return None;
    }
    out.push_str(rest);
    Some(out)
}

/// A SELECT whose every branch is driven by an [`ALWAYS_EMPTY`] relation,
/// reached only by inner, `LEFT` or comma joins and with no aggregate, as
/// the empty answer it is: its columns, by name, as NULLs, over that relation
/// `WHERE FALSE`. `psql`'s `\d` asks for a table's policies with a
/// correlated `array(SELECT …)` and for its publications with a correlated
/// subquery under UNION, neither of which this engine reads; with no policy
/// and no publication either answer has no rows whatever its select list
/// computes.
fn empty_answer(sql: &str, filled: &[&str]) -> Option<String> {
    let empty = |w: &str| ALWAYS_EMPTY.contains(&w) && !filled.iter().any(|f| w.starts_with(f));
    use crate::core::rql::join::find_keyword;
    let sql = sql.trim().trim_end_matches(';').trim_end();
    if !sql.get(..6).is_some_and(|w| w.eq_ignore_ascii_case("SELECT")) {
        return None;
    }
    let branches: Vec<String> = match crate::core::rql::join::split_union(sql) {
        Some(Ok(parts)) => parts.branches,
        Some(Err(_)) => return None,
        None => vec![sql.to_string()],
    };
    // Only where it is needed: a select list computing a subquery or an
    // `array(…)`, or a UNION. Anything else is answered as written, with its
    // columns' own types.
    let needed = branches.len() > 1
        || crate::core::sql_scan::contains_ignore_ascii_case(sql, b"(select")
        || crate::core::sql_scan::contains_ignore_ascii_case(sql, b"array(");
    // Or a relation joined to one that is always empty: its ORDER BY or
    // select list may compute what this engine's join does not read
    // (`psql`'s child tables, ordered by `pg_get_expr(…) = 'DEFAULT'`).
    let mut joined_empty = false;
    let aggregates: [&[u8]; 12] = [
        b"count(", b"sum(", b"avg(", b"min(", b"max(", b"array_agg(", b"string_agg(", b"json_agg(", b"jsonb_agg(",
        b"bool_and(", b"bool_or(", b"every(",
    ];
    let mut first: Option<(String, Vec<String>)> = None;
    for branch in &branches {
        let branch = branch.trim();
        let branch = branch.strip_prefix('(').and_then(|b| b.strip_suffix(')')).unwrap_or(branch).trim();
        let from = find_keyword(branch, "FROM", 0)?;
        let list = &branch[6..from];
        let list = list.trim_start();
        let list = if list.get(..8).is_some_and(|w| w.eq_ignore_ascii_case("DISTINCT")) { &list[8..] } else { list };
        // An aggregate of the branch's own (one inside a subquery aggregates
        // that subquery's rows, and leaves the branch's empty).
        let own = outside_subqueries(list);
        if aggregates.iter().any(|a| crate::core::sql_scan::contains_ignore_ascii_case(&own, a)) || own.contains('*') {
            return None;
        }
        let rest = &branch[from + 4..];
        let end = ["WHERE", "GROUP", "HAVING", "ORDER", "LIMIT", "OFFSET"]
            .iter()
            .filter_map(|k| find_keyword(rest, k, 0))
            .min()
            .unwrap_or(rest.len());
        let from_list = &rest[..end];
        if find_keyword(from_list, "RIGHT", 0).is_some() || find_keyword(from_list, "FULL", 0).is_some() {
            return None;
        }
        // A derived table or a parenthesised join: its words are not this
        // FROM list's. Read as if they were, `FROM (SELECT … FROM a LEFT
        // JOIN pg_description …) t` was "inner only", driven by the empty
        // relation, and answered with no rows and no error (pgjdbc's
        // getIndexInfo, so Liquibase found no index; xorm's grouped column
        // query, so Gitea found no column).
        if from_list.contains('(') {
            return None;
        }
        // The driving relation; or, when every join is inner, any relation.
        let words: Vec<String> = from_list
            .split(|c: char| c.is_whitespace() || c == ',' || c == '(' || c == ')')
            .filter(|w| !w.is_empty())
            .map(|w| w.trim_matches('"').to_ascii_lowercase())
            .collect();
        let inner_only = find_keyword(from_list, "LEFT", 0).is_none();
        joined_empty |= words.iter().skip(1).any(|w| empty(w));
        let relation = if inner_only {
            words.iter().find(|w| empty(w)).cloned()
        } else {
            words.first().filter(|w| empty(w)).cloned()
        };
        let Some(relation) = relation else {
            return None;
        };
        if first.is_none() {
            let names = crate::core::sql_scan::split_top_level(list, b',')
                .into_iter()
                .map(|item| {
                    let (expr, alias) = crate::core::rql::lexer_query::split_alias(item.trim());
                    alias
                        .map(|a| a.trim_matches('"').to_string())
                        .unwrap_or_else(|| crate::core::rql::join::pg_column_name(expr))
                })
                .collect();
            first = Some((relation, names));
        }
    }
    if !needed && !joined_empty {
        return None;
    }
    let (relation, names) = first?;
    let columns = names
        .iter()
        .map(|n| format!("NULL AS {}", crate::core::rql::views::quote_ident(n)))
        .collect::<Vec<_>>()
        .join(", ");
    // No rows to filter: the relation is empty.
    Some(format!("SELECT {columns} FROM {relation}"))
}

/// `text` with every parenthesised `SELECT` blanked, past quotes.
fn outside_subqueries(text: &str) -> String {
    let bytes = text.as_bytes();
    let mut out = String::with_capacity(text.len());
    let mut i = 0usize;
    while i < bytes.len() {
        if let Some(end) = crate::core::sql_scan::skip_quoted(bytes, i) {
            out.push_str(&text[i..end]);
            i = end.max(i + 1);
            continue;
        }
        if bytes[i] == b'(' && crate::core::sql_scan::starts_with_keyword(text[i + 1..].trim_start(), "SELECT") {
            let mut depth = 0i32;
            let mut j = i;
            while j < bytes.len() {
                if let Some(end) = crate::core::sql_scan::skip_quoted(bytes, j) {
                    j = end.max(j + 1);
                    continue;
                }
                match bytes[j] {
                    b'(' => depth += 1,
                    b')' => {
                        depth -= 1;
                        if depth == 0 {
                            break;
                        }
                    }
                    _ => {}
                }
                j += 1;
            }
            out.push_str("(NULL)");
            i = (j + 1).min(bytes.len());
            continue;
        }
        let ch = text[i..].chars().next().expect("in bounds");
        out.push(ch);
        i += ch.len_utf8();
    }
    out
}

/// `"information_schema"."tables"`: a quoted lower-case name is the same
/// name, and TypeORM quotes every part (`SELECT * FROM
/// "information_schema"."tables" WHERE …`, its check for its migrations
/// table). The quotes come off a catalogue schema, and off the name after
/// one, so the views are matched as when written bare. `None` when there is
/// nothing to unquote.
fn unquote_catalog_names(sql: &str) -> Option<String> {
    if !sql.contains("\"information_schema\"") && !sql.contains("\"pg_catalog\"") && !sql.contains("information_schema.\"") && !sql.contains("pg_catalog.\"") {
        return None;
    }
    let bytes = sql.as_bytes();
    let plain = |name: &str| !name.is_empty() && name.bytes().all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_') && !name.as_bytes()[0].is_ascii_digit();
    let mut out = String::with_capacity(sql.len());
    let mut i = 0usize;
    let mut after_schema = false;
    while i < bytes.len() {
        if bytes[i] == b'\'' {
            let end = crate::core::sql_scan::skip_quoted(bytes, i).unwrap_or(bytes.len());
            out.push_str(&sql[i..end]);
            i = end.max(i + 1);
            after_schema = false;
            continue;
        }
        if bytes[i] == b'"' {
            let end = sql[i + 1..].find('"').map(|e| i + 1 + e);
            if let Some(end) = end {
                let name = &sql[i + 1..end];
                let schema = matches!(name, "information_schema" | "pg_catalog") && bytes.get(end + 1) == Some(&b'.');
                if (schema || after_schema) && plain(name) {
                    out.push_str(name);
                    i = end + 1;
                    after_schema = schema;
                    if schema {
                        out.push('.');
                        i += 1;
                    }
                    continue;
                }
                out.push_str(&sql[i..=end]);
                i = end + 1;
                after_schema = false;
                continue;
            }
        }
        // A bare schema, then a quoted name: `information_schema."tables"`.
        let rest = &sql[i..];
        let boundary = i == 0 || !(bytes[i - 1].is_ascii_alphanumeric() || bytes[i - 1] == b'_');
        if boundary {
            if let Some(schema) = ["information_schema.", "pg_catalog."].iter().find(|s| rest.len() >= s.len() && rest[..s.len()].eq_ignore_ascii_case(s)) {
                out.push_str(&rest[..schema.len()]);
                i += schema.len();
                after_schema = true;
                continue;
            }
        }
        let ch = rest.chars().next().expect("in bounds");
        out.push(ch);
        after_schema = false;
        i += ch.len_utf8();
    }
    (out != sql).then_some(out)
}

/// Whether `sql` uses `view` as a relation, rather than merely containing the
/// word.
fn names_relation(sql: &str, view: &str) -> bool {
    if needs_qualifier(view) {
        // Matched only as `information_schema.columns`, never as the bare word.
        return names_relation(sql, &format!("information_schema.{}", view))
            || names_relation(sql, &format!("pg_catalog.{}", view));
    }
    let lower = sql.to_ascii_lowercase();
    // Where string literals are: `dc.relname = 'pg_class'` and
    // `obj_description(x, 'pg_class')` compare with the *name*, as
    // `replace_relation` reads them. Matched here, a statement still named
    // the view after it had been built, and describing it built it again,
    // until the stack ran out and the server aborted (pgjdbc getColumns).
    let bytes = lower.as_bytes();
    let mut literal: Vec<(usize, usize)> = Vec::new();
    {
        let mut i = 0usize;
        while i < bytes.len() {
            if bytes[i] == b'\'' {
                let end = crate::core::sql_scan::skip_quoted(bytes, i).unwrap_or(bytes.len());
                literal.push((i, end));
                i = end.max(i + 1);
            } else {
                i += 1;
            }
        }
    }
    let in_literal = |at: usize| literal.iter().any(|&(a, b)| at > a && at < b);
    let mut from = 0usize;
    while let Some(at) = lower[from..].find(view) {
        let start = from + at;
        let end = start + view.len();
        if in_literal(start) {
            from = end;
            continue;
        }
        let before_ok = start == 0 || {
            let b = lower.as_bytes()[start - 1];
            // A `pg_catalog.` qualifier is part of the name, not a different one.
            !(b.is_ascii_alphanumeric() || b == b'_')
        };
        let after_ok = end >= lower.len() || {
            let b = lower.as_bytes()[end];
            !(b.is_ascii_alphanumeric() || b == b'_')
        };
        if before_ok && after_ok {
            return true;
        }
        from = end;
    }
    false
}

/// Whether the text after a FROM item gives it an alias (`AS x`, or a name
/// that is no clause keyword) or continues a qualified name (`.col`).
fn aliased_after(rest: &str) -> bool {
    let t = rest.trim_start();
    if t.starts_with('.') || t.starts_with('"') {
        return true;
    }
    let word: String = t.chars().take_while(|c| c.is_ascii_alphanumeric() || *c == '_').collect();
    if word.is_empty() {
        return false;
    }
    const CLAUSE: &[&str] = &[
        "WHERE", "LEFT", "RIGHT", "FULL", "INNER", "CROSS", "NATURAL", "JOIN", "ON", "USING", "GROUP", "ORDER", "LIMIT",
        "OFFSET", "FETCH", "HAVING", "WINDOW", "UNION", "INTERSECT", "EXCEPT", "FOR", "RETURNING", "SET",
    ];
    !CLAUSE.iter().any(|k| word.eq_ignore_ascii_case(k))
}

/// Points every reference to `view` at `temp`, qualifier included.
///
/// Skips string literals: `WHERE relname = 'pg_class'` compares against the
/// *name* `pg_class`, and rewriting it would silently change what the statement
/// asks for.
fn replace_relation(sql: &str, view: &str, temp: &str) -> String {
    let bytes = sql.as_bytes();
    let lower = sql.to_ascii_lowercase();
    // Both schemas a catalogue relation is written under. The qualifier is
    // part of the name being replaced, not a separate token — leaving it behind
    // produced `information_schema.__cat_columns_…`, which names nothing.
    let qualified: [String; 2] = [
        format!("pg_catalog.{}", view),
        format!("information_schema.{}", view),
    ];
    let mut out = String::with_capacity(sql.len());
    let mut i = 0usize;

    while i < bytes.len() {
        // A quoted literal is data; copy it through untouched.
        if bytes[i] == b'\'' {
            let start = i;
            i += 1;
            while i < bytes.len() {
                if bytes[i] == b'\'' {
                    if bytes.get(i + 1) == Some(&b'\'') {
                        i += 2;
                        continue;
                    }
                    i += 1;
                    break;
                }
                i += 1;
            }
            out.push_str(&sql[start..i]);
            continue;
        }

        let matched = qualified
            .iter()
            .find(|q| lower[i..].starts_with(q.as_str()))
            .map(|q| q.len())
            .or_else(|| {
                // A qualifier-only view is never matched bare. See
                // `QUALIFIED_ONLY`.
                (!needs_qualifier(view) && lower[i..].starts_with(view)).then(|| view.len())
            });

        if let Some(len) = matched {
            let end = i + len;
            let before_ok = i == 0 || {
                let b = bytes[i - 1];
                !(b.is_ascii_alphanumeric() || b == b'_' || b == b'.')
            };
            let after_ok = end >= bytes.len() || {
                let b = bytes[end];
                !(b.is_ascii_alphanumeric() || b == b'_')
            };
            if before_ok && after_ok {
                out.push_str(temp);
                // A view read only under its schema (`information_schema.
                // columns`) and given no alias is still named by its own name
                // (`columns.table_name`, TypeORM's correlated subquery), which
                // is not rewritten: the relation keeps that name as its alias.
                if len > view.len() && needs_qualifier(view) && !aliased_after(&sql[end..]) {
                    out.push_str(" AS ");
                    out.push_str(view);
                }
                i = end;
                continue;
            }
        }

        let ch = sql[i..].chars().next().expect("in bounds");
        out.push(ch);
        i += ch.len_utf8();
    }
    out
}

/// Turns `pg_total_relation_size(x.oid)` into `x.relsize`.
///
/// Only the `<alias>.oid` form is rewritten. Any other argument is left alone
/// and fails as an unsupported function, rather than being answered with a size
/// for a relation nobody named.
fn rewrite_size_calls(sql: &str) -> String {
    let mut out = sql.to_string();
    for func in ["pg_total_relation_size", "pg_relation_size"] {
        loop {
            let lower = out.to_ascii_lowercase();
            let Some(at) = lower.find(func) else { break };
            let after = &out[at + func.len()..];
            let Some(open) = after.find('(') else { break };
            if !after[..open].trim().is_empty() {
                break;
            }
            let Some(close) = after.find(')') else { break };
            let arg = after[open + 1..close].trim();
            let Some(alias) = arg
                .strip_suffix(".oid")
                .or_else(|| arg.strip_suffix(".OID"))
            else {
                break;
            };
            out = format!(
                "{}{}.relsize{}",
                &out[..at],
                alias.trim(),
                &after[close + 1..]
            );
        }
    }
    out
}

/// Replaces the WAL position functions with values the evaluator can read.
///
/// `pg_current_wal_lsn()` becomes the engine's commit LSN — a real, monotonic
/// position, not a placeholder — and `pg_wal_lsn_diff(a, b)` becomes `(a - b)`.
fn rewrite_wal_calls(sql: &str, database: &Arc<Database>) -> String {
    let lsn = database
        .location
        .as_deref()
        .and_then(crate::core::wal::wal_for)
        .map(|w| w.commit_lsn())
        .unwrap_or(0);

    let mut out = sql.to_string();

    // The nullary one first, so the diff below sees a literal where its
    // argument was.
    loop {
        let lower = out.to_ascii_lowercase();
        let Some(at) = lower.find("pg_current_wal_lsn") else {
            break;
        };
        let after = &out[at + "pg_current_wal_lsn".len()..];
        let Some(open) = after.find('(') else { break };
        if !after[..open].trim().is_empty() {
            break;
        }
        let Some(close) = after[open..].find(')') else {
            break;
        };
        out = format!("{}{}{}", &out[..at], lsn, &after[open + close + 1..]);
    }

    loop {
        let lower = out.to_ascii_lowercase();
        let Some(at) = lower.find("pg_wal_lsn_diff") else {
            break;
        };
        let after = &out[at + "pg_wal_lsn_diff".len()..];
        let Some(open) = after.find('(') else { break };
        if !after[..open].trim().is_empty() {
            break;
        }
        let Some(close) = matching_paren_from(after, open) else {
            break;
        };
        let args = &after[open + 1..close];
        let Some(comma) = top_level_comma(args) else {
            break;
        };
        out = format!(
            "{}({} - {}){}",
            &out[..at],
            args[..comma].trim(),
            args[comma + 1..].trim(),
            &after[close + 1..]
        );
    }

    out
}

/// Index of the parenthesis matching the one at `open`, ignoring quoted text.
fn matching_paren_from(text: &str, open: usize) -> Option<usize> {
    let bytes = text.as_bytes();
    let mut depth = 0usize;
    let mut quote: Option<u8> = None;
    for (i, b) in bytes.iter().enumerate().skip(open) {
        match quote {
            Some(q) => {
                if *b == q {
                    quote = None;
                }
            }
            None => match b {
                b'\'' | b'"' => quote = Some(*b),
                b'(' => depth += 1,
                b')' => {
                    depth -= 1;
                    if depth == 0 {
                        return Some(i);
                    }
                }
                _ => {}
            },
        }
    }
    None
}

/// Index of the first comma at nesting depth zero.
fn top_level_comma(text: &str) -> Option<usize> {
    let bytes = text.as_bytes();
    let mut depth = 0i32;
    let mut quote: Option<u8> = None;
    for (i, b) in bytes.iter().enumerate() {
        match quote {
            Some(q) => {
                if *b == q {
                    quote = None;
                }
            }
            None => match b {
                b'\'' | b'"' => quote = Some(*b),
                b'(' => depth += 1,
                b')' => depth -= 1,
                b',' if depth == 0 => return Some(i),
                _ => {}
            },
        }
    }
    None
}

/// Merges single-row `INSERT`s that share a target into multi-row ones.
///
/// Every row of a catalogue relation is generated as its own statement, which
/// keeps the builders simple. Executing them that way does not scale: the cost
/// is per statement, and a relation describing every column of every table has
/// thousands. Statements that agree up to `VALUES` are joined; anything that
/// does not fit the shape is passed through untouched, so a builder that emits
/// something unusual still works.
fn batch_inserts(inserts: &[String], per_statement: usize) -> Vec<String> {
    let mut out: Vec<String> = Vec::new();
    let mut prefix: Option<&str> = None;
    let mut tuples: Vec<&str> = Vec::new();

    let flush = |out: &mut Vec<String>, prefix: Option<&str>, tuples: &mut Vec<&str>| {
        if let (Some(prefix), false) = (prefix, tuples.is_empty()) {
            out.push(format!("{}{}", prefix, tuples.join(", ")));
        }
        tuples.clear();
    };

    for insert in inserts {
        let split = insert.find(" VALUES ").map(|at| at + " VALUES ".len());
        let Some(at) = split else {
            flush(&mut out, prefix, &mut tuples);
            prefix = None;
            out.push(insert.clone());
            continue;
        };
        let (head, tail) = insert.split_at(at);
        if prefix != Some(head) || tuples.len() >= per_statement {
            flush(&mut out, prefix, &mut tuples);
            prefix = Some(head);
        }
        tuples.push(tail.trim());
    }
    flush(&mut out, prefix, &mut tuples);
    out
}

/// One column as `information_schema.columns` describes it, PostgreSQL 17's
/// values: the standard's type name, the type's own (`udt_name`), and the
/// length, precision and scale the column was declared with.
#[derive(Debug, PartialEq, Eq)]
struct ColumnInfo {
    data_type: &'static str,
    udt_name: &'static str,
    character_maximum_length: Option<u32>,
    numeric_precision: Option<u32>,
    numeric_precision_radix: Option<u32>,
    numeric_scale: Option<u32>,
    datetime_precision: Option<u32>,
}

/// PostgreSQL's keywords that are neither reserved nor plain names: a name
/// that is one is quoted all the same.
const QUOTED_TOO: &[&str] = &[
    "authorization", "bigint", "binary", "bit", "boolean", "char", "character", "coalesce", "collation", "concurrently",
    "current_schema", "dec", "decimal", "extract", "float", "freeze", "greatest", "grouping", "inout", "int", "integer", "interval",
    "json", "json_array", "json_arrayagg", "json_exists", "json_object", "json_objectagg", "json_query", "json_scalar",
    "json_serialize", "json_table", "json_value", "least", "left", "merge_action", "national", "nchar", "none", "normalize",
    "nullif", "numeric", "out", "overlay", "position", "precision", "real", "right", "row", "setof", "smallint", "substring",
    "tablesample", "time", "timestamp", "treat", "trim", "values", "varchar", "verbose", "xmlattributes", "xmlconcat",
    "xmlelement", "xmlexists", "xmlforest", "xmlnamespaces", "xmlparse", "xmlpi", "xmlroot", "xmlserialize", "xmltable",
];

/// Whether `quote_ident` puts quotes around the lower-case word `name`.
pub(crate) fn is_quoted_word(name: &str) -> bool {
    crate::core::sql_scan::RESERVED_WORDS.iter().any(|w| w.eq_ignore_ascii_case(name)) || QUOTED_TOO.contains(&name)
}

/// How `information_schema.columns` describes `field` of `schema`.
///
/// The type is the one the wire advertises for the column
/// (`pgwire::reported_type_of`): a JSON column is `jsonb`, a `character(n)`
/// one `character`, a `timestamp` one without time zone. Every type the
/// engine stores is named; only an unknown one is `text`, as the wire says.
/// Everything was `text` that a short list did not name, `date` and
/// `character varying` among them, and an ORM introspecting the table read
/// those columns as text.
///
/// What the engine does not record is `NULL`, never a guess: a bit string's
/// length.
/// A name as PostgreSQL's `quote_ident` writes it in `pg_indexes.indexdef`
/// and the other definitions: bare when it is lower-case letters, digits
/// and `_` (not first a digit) and no reserved word, quoted otherwise. Left
/// bare, `IDX_ed_obs_parent` re-ran as `idx_ed_obs_parent`.
pub(crate) fn pg_ident(name: &str) -> String {
    let name = crate::core::sql_scan::shown_spaces(name);
    let name: &str = &name;
    let bare = name.bytes().next().is_some_and(|b| b.is_ascii_lowercase() || b == b'_')
        && name.bytes().all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_')
        && !is_quoted_word(name);
    if bare { name.to_string() } else { format!("\"{}\"", name.replace('"', "\"\"")) }
}

fn column_info(field: &crate::core::row::schema::SchemaField, schema: &crate::core::row::schema::TableSchema) -> ColumnInfo {
    use crate::core::db_type::DbType;
    use crate::core::rql::type_modifier::TextTypmod;
    let typmod = field.text_typmod();
    let precision = |default: u32| match typmod {
        Some(TextTypmod::Precision(p)) => Some(p & crate::core::rql::type_modifier::PRECISION_DIGITS),
        _ => Some(default),
    };
    let info = |data_type, udt_name| ColumnInfo {
        data_type,
        udt_name,
        character_maximum_length: None,
        numeric_precision: None,
        numeric_precision_radix: None,
        numeric_scale: None,
        datetime_precision: None,
    };
    let binary = |data_type, udt_name, bits| ColumnInfo {
        numeric_precision: Some(bits),
        numeric_precision_radix: Some(2),
        ..info(data_type, udt_name)
    };
    if crate::core::rql::json_map::shadow_for(&field.name, &schema.json_columns).is_some() {
        return info("jsonb", "jsonb");
    }
    match crate::core::rql::type_modifier::catalogue_type_of(field) {
        Some(26) => return info("oid", "oid"),
        Some(18) => return info("\"char\"", "char"),
        Some(19) => return info("name", "name"),
        Some(oid) => {
            let name = crate::core::rql::type_modifier::reg_name(oid).unwrap_or("oid");
            return info(name, name);
        }
        None => {}
    }
    let bits = match typmod {
        Some(TextTypmod::Bits(n)) => Some(n),
        _ => None,
    };
    match field.literal_type() {
        DbType::BOOL => info("boolean", "bool"),
        DbType::I8 | DbType::I16 => ColumnInfo { numeric_scale: Some(0), ..binary("smallint", "int2", 16) },
        DbType::I32 => ColumnInfo { numeric_scale: Some(0), ..binary("integer", "int4", 32) },
        DbType::I64 | DbType::U8 | DbType::U16 | DbType::U32 => {
            ColumnInfo { numeric_scale: Some(0), ..binary("bigint", "int8", 64) }
        }
        DbType::F32 => binary("real", "float4", 24),
        DbType::F64 => binary("double precision", "float8", 53),
        // Wider than `bigint`; advertised as `numeric` on the wire too.
        DbType::U64 | DbType::I128 | DbType::U128 => ColumnInfo {
            numeric_precision_radix: Some(10),
            numeric_scale: Some(0),
            ..info("numeric", "numeric")
        },
        DbType::DECIMAL => {
            // `NUMERIC(p, s)` as declared; a bare `NUMERIC` has neither.
            let declared = schema
                .type_modifiers
                .iter()
                .find(|m| !m.is_deleted && m.column == field.name);
            ColumnInfo {
                numeric_precision: declared.map(|m| u32::from(m.precision)),
                numeric_precision_radix: Some(10),
                numeric_scale: declared.map(|m| u32::from(m.scale)),
                ..info("numeric", "numeric")
            }
        }
        DbType::STRING | DbType::BPCHAR(_) => match typmod {
            Some(TextTypmod::Varchar(n)) => ColumnInfo {
                character_maximum_length: (n > 0).then_some(n),
                ..info("character varying", "varchar")
            },
            Some(TextTypmod::Bpchar(n)) => ColumnInfo {
                character_maximum_length: (n > 0).then_some(n),
                ..info("character", "bpchar")
            },
            _ => match field.literal_type() {
                DbType::BPCHAR(n) => ColumnInfo {
                    character_maximum_length: (n > 0).then_some(u32::from(n)),
                    ..info("character", "bpchar")
                },
                _ => info("text", "text"),
            },
        },
        DbType::DATETIME => ColumnInfo { datetime_precision: precision(6), ..info("timestamp with time zone", "timestamptz") },
        DbType::TIMESTAMP => {
            ColumnInfo { datetime_precision: precision(6), ..info("timestamp without time zone", "timestamp") }
        }
        DbType::DATE => ColumnInfo { datetime_precision: Some(0), ..info("date", "date") },
        DbType::TIME => ColumnInfo { datetime_precision: precision(6), ..info("time without time zone", "time") },
        DbType::TIMETZ => ColumnInfo { datetime_precision: precision(6), ..info("time with time zone", "timetz") },
        DbType::INTERVAL => ColumnInfo { datetime_precision: precision(6), ..info("interval", "interval") },
        DbType::UUID => info("uuid", "uuid"),
        DbType::INET => info("inet", "inet"),
        DbType::CIDR => info("cidr", "cidr"),
        DbType::BYTEA => info("bytea", "bytea"),
        DbType::JSON | DbType::JSONB => info("jsonb", "jsonb"),
        // `json`: stored as the text it was written as (`literal_type`).
        DbType::JSONTEXT => info("json", "json"),
        DbType::ARRAY => info("ARRAY", array_type_name(typmod)),
        DbType::MACADDR => info("macaddr", "macaddr"),
        DbType::MACADDR8 => info("macaddr8", "macaddr8"),
        DbType::BIT => ColumnInfo { character_maximum_length: bits, ..info("bit", "bit") },
        DbType::VARBIT => ColumnInfo { character_maximum_length: bits, ..info("bit varying", "varbit") },
        DbType::POINT => info("point", "point"),
        DbType::LINE => info("line", "line"),
        DbType::LSEG => info("lseg", "lseg"),
        DbType::BOX => info("box", "box"),
        DbType::PATH => info("path", "path"),
        DbType::VECTOR => info("USER-DEFINED", "vector"),
        DbType::HALFVEC => info("USER-DEFINED", "halfvec"),
        DbType::SPARSEVEC => info("USER-DEFINED", "sparsevec"),
        DbType::TSVECTOR => info("tsvector", "tsvector"),
        DbType::RECORD => info("record", "record"),
        DbType::POLYGON => info("polygon", "polygon"),
        DbType::CIRCLE => info("circle", "circle"),
        DbType::INT4RANGE => info("int4range", "int4range"),
        DbType::INT8RANGE => info("int8range", "int8range"),
        DbType::NUMRANGE => info("numrange", "numrange"),
        DbType::TSRANGE => info("tsrange", "tsrange"),
        DbType::TSTZRANGE => info("tstzrange", "tstzrange"),
        DbType::DATERANGE => info("daterange", "daterange"),
        _ => info("text", "text"),
    }
}

/// The name of a typed array column's type (`_int4`); `_text` for one whose
/// element type is not kept, which the wire calls `text[]`.
fn array_type_name(typmod: Option<crate::core::rql::type_modifier::TextTypmod>) -> &'static str {
    use crate::core::db_type::DbType;
    use crate::core::rql::type_modifier::{element_db_type, element_modifier, ElementModifier, TextTypmod};
    let Some(TextTypmod::Element(raw)) = typmod else { return "_text" };
    match element_modifier(raw) {
        Some(ElementModifier::Varchar(_)) => return "_varchar",
        Some(ElementModifier::Bpchar(_)) => return "_bpchar",
        _ => {}
    }
    match element_db_type(raw) {
        Some(DbType::BOOL) => "_bool",
        Some(DbType::I8 | DbType::I16) => "_int2",
        Some(DbType::I32) => "_int4",
        Some(DbType::I64) => "_int8",
        Some(DbType::F32) => "_float4",
        Some(DbType::F64) => "_float8",
        Some(DbType::DECIMAL) => "_numeric",
        Some(DbType::UUID) => "_uuid",
        Some(DbType::DATE) => "_date",
        Some(DbType::TIME) => "_time",
        Some(DbType::TIMETZ) => "_timetz",
        Some(DbType::TIMESTAMP) => "_timestamp",
        Some(DbType::DATETIME) => "_timestamptz",
        Some(DbType::INTERVAL) => "_interval",
        Some(DbType::INET) => "_inet",
        Some(DbType::MACADDR) => "_macaddr",
        Some(DbType::MACADDR8) => "_macaddr8",
        Some(DbType::BIT) => "_bit",
        Some(DbType::VARBIT) => "_varbit",
        _ => "_text",
    }
}

impl ColumnInfo {
    fn described(&self) -> Described {
        let figure = |n: Option<u32>| n.map(i64::from);
        Described {
            data_type: self.data_type.to_string(),
            udt_schema: "pg_catalog",
            udt_name: self.udt_name.to_string(),
            character_length: figure(self.character_maximum_length),
            octet_length: octet_length(self),
            precision: figure(self.numeric_precision),
            radix: figure(self.numeric_precision_radix),
            scale: figure(self.numeric_scale),
            datetime: figure(self.datetime_precision),
            domain: None,
        }
    }
}

/// What `information_schema.columns` says of a column past its type.
#[derive(Default)]
struct ColumnFacts<'a> {
    nullable: bool,
    default: Option<String>,
    /// `ALWAYS` or `BY DEFAULT`.
    identity: Option<&'static str>,
    /// The identity's sequence.
    sequence: Option<&'a SequenceRow>,
    generated: Option<String>,
    /// Whether an UPDATE may write it: a table's, and a view's that stands for
    /// one.
    updatable: bool,
    /// The collation of a client's own it was given.
    collation: Option<&'a str>,
}

/// A row of `information_schema.columns`, in the order of [`columns_of`].
fn information_column(
    database: &str,
    table: &str,
    column: &str,
    position: usize,
    ty: &Described,
    facts: ColumnFacts<'_>,
) -> Vec<V> {
    let yes = |b: bool| text(if b { "YES" } else { "NO" });
    let figure = |n: Option<i64>| n.map_or(V::N, V::I);
    let words = |s: Option<String>| s.map_or(V::N, V::T);
    let sequence = |of: &dyn Fn(&SequenceRow) -> i64| facts.sequence.map_or(V::N, |s| V::T(of(s).to_string()));
    let domain = ty.domain.is_some();
    vec![
        // The catalog is the database, as `current_database()` names it.
        text(database),
        text(SCHEMA),
        text(table),
        text(column),
        V::I(position as i64 + 1),
        yes(facts.nullable),
        text(&ty.data_type),
        figure(ty.character_length),
        figure(ty.precision),
        figure(ty.radix),
        figure(ty.scale),
        figure(ty.datetime),
        text(&ty.udt_name),
        words(facts.default),
        yes(facts.identity.is_some()),
        facts.identity.map_or(V::N, text),
        text(if facts.generated.is_some() { "ALWAYS" } else { "NEVER" }),
        words(facts.generated),
        yes(facts.updatable),
        text(database),
        text(ty.udt_schema),
        figure(ty.octet_length),
        V::N,
        V::N,
        V::N,
        facts.collation.map_or(V::N, |_| text(database)),
        facts.collation.map_or(V::N, |name| {
            text(if crate::core::rql::catalog_model::COLLATIONS.iter().any(|(_, own)| *own == name) { "pg_catalog" } else { SCHEMA })
        }),
        facts.collation.map_or(V::N, text),
        if domain { text(database) } else { V::N },
        if domain { text(SCHEMA) } else { V::N },
        words(ty.domain.clone()),
        text(&(position + 1).to_string()),
        V::N,
        V::N,
        V::N,
        V::N,
        V::N,
        V::N,
        text("NO"),
        sequence(&|s| s.start),
        sequence(&|s| s.increment),
        sequence(&|s| s.max),
        sequence(&|s| s.min),
        // PostgreSQL's `identity_cycle` is NO for any column.
        yes(facts.sequence.is_some_and(|s| s.cycle)),
    ]
}

fn text(value: &str) -> V {
    V::T(value.to_string())
}

/// The columns of `view` that hold a function's name and whose oid `sql`
/// reads (`catalog_model::with_oids`), each with its place.
fn function_columns(view: &str, sql: &str) -> Vec<(usize, &'static str)> {
    use crate::core::rql::catalog_model::OID_BESIDE;
    if !from_model(view) || memchr::memmem::find(sql.as_bytes(), OID_BESIDE.as_bytes()).is_none() {
        return Vec::new();
    }
    let words = words_of(sql);
    let asked = |name: &str| words.contains(&format!("{OID_BESIDE}{name}"));
    columns_of(view)
        .unwrap_or_default()
        .iter()
        .enumerate()
        .filter(|(_, (name, _))| crate::core::rql::reg_casts::HOLD_A_FUNCTION.contains(name) && asked(name))
        .map(|(at, (name, _))| (at, *name))
        .collect()
}

/// Adds the system columns the statement names to a relation's texts:
/// `tableoid`, the relation's own, and `xmin`, the same for every row and
/// every statement, since the relation keeps no version of its rows. A tool
/// reads `xmin` to see whether a row changed since it last looked, and
/// reads the row again either way.
fn with_system_columns(view: &str, system: SystemColumns, create: &mut String, inserts: &mut [String]) {
    let has = |name: &str| columns_of(view).is_some_and(|columns| columns.iter().any(|(n, _)| *n == name));
    let oid = crate::core::rql::catalog_model::regclass_oid(view);
    for (wanted, name, value) in [(system.xmin, "xmin", 1), (system.tableoid, "tableoid", oid)] {
        // `pg_replication_slots` has an `xmin` of its own.
        if !wanted || has(name) || !create.ends_with(')') {
            continue;
        }
        create.truncate(create.len() - 1);
        create.push_str(&format!(", {name} BIGINT)"));
        for insert in inserts.iter_mut() {
            let Some(at) = insert.find(") VALUES (").filter(|_| insert.ends_with(')')) else { continue };
            insert.truncate(insert.len() - 1);
            insert.push_str(&format!(", {value})"));
            insert.insert_str(at, &format!(", {name}"));
        }
    }
}

/// `character_octet_length`: four bytes a character for a bounded text
/// column, PostgreSQL's 1 GB bound for `text`, NULL for anything else.
fn octet_length(info: &ColumnInfo) -> Option<i64> {
    match (info.character_maximum_length, info.udt_name) {
        (_, "bit" | "varbit") => None,
        (Some(n), _) => Some(i64::from(n) * 4),
        (None, "text" | "varchar" | "bpchar") => Some(1_073_741_824),
        _ => None,
    }
}

/// The prefix of every relation [`temp_name`] makes: statement-scoped, so
/// memory-backed and never in the catalogue (`database::is_statement_scoped`).
pub(crate) const TEMP_PREFIX: &str = "__cat_";

/// A temporary table name for one view, unique to this statement.
fn temp_name(view: &str, database: &Arc<Database>) -> String {
    // The address of the database is stable for its lifetime and different for
    // two of them, so two statements in flight against different databases
    // cannot collide on a name.
    format!(
        "__cat_{}_{:x}",
        view,
        Arc::as_ptr(database) as usize as u64 ^ fastrand::u64(..)
    )
}

/// The model of `database` as `tx` sees it: its tables, views, materialized
/// views and sequences, with every table's figures read here, where the
/// storage layer is reachable.
pub(crate) async fn model_for(
    database: &Arc<Database>,
    tx: crate::core::mvcc::transaction::TxId,
) -> Result<crate::core::rql::catalog_model::Model, String> {
    let view_tx = (tx != crate::core::mvcc::transaction::FROZEN_TX).then_some(tx);
    let views = crate::core::rql::views::load_listed(database, view_tx).await?;
    let own_views = listed_temporary_views(&views);
    let materialized: Vec<String> = views
        .iter()
        .filter(|v| v.kind == crate::core::rql::views::ViewKind::Materialized)
        .map(|v| v.name.clone())
        .collect();
    // A table this block has dropped is gone to the block, its drop only
    // deferred to COMMIT (`block_ddl`): n8n's migrations ask
    // information_schema / pg_class whether the table they just dropped
    // is still there.
    let dropped = view_tx
        .map(|tx| database.block_drops_pending(database.transactions.top_level(tx)))
        .unwrap_or_default();
    let tables: Vec<String> = database
        .relation_names()
        .into_iter()
        .filter(|name| !is_internal(name) && !materialized.contains(name))
        .filter(|name| !dropped.iter().any(|d| d.eq_ignore_ascii_case(name)))
        .collect();
    let mut sizes = std::collections::HashMap::new();
    for name in tables.iter().chain(materialized.iter()) {
        let (bytes, tuples, index_bytes) = relation_size(database, name).await?;
        sizes.insert(name.clone(), (bytes as i64, tuples, index_bytes as i64));
    }
    let sequences = sequence_rows(database, view_tx).await?;
    let gathered = crate::core::rql::catalog_model::Gathered { tables, views, sequences };
    let ready_of = |relation: &Relation| index_set(relation).ok().flatten().is_none_or(|(_, ready)| ready);
    let mut model = crate::core::rql::catalog_model::build_model(database, view_tx, gathered, &shared_declarations, &ready_of, &sizes).await;
    let temporaries = listed_temporaries(database, &dropped);
    if !temporaries.is_empty() {
        for (_, real) in temporaries.iter().filter(|(_, real)| database.has_table(real)) {
            let (bytes, tuples, index_bytes) = relation_size(database, real).await?;
            sizes.insert(real.clone(), (bytes as i64, tuples, index_bytes as i64));
        }
        model.list_temporaries(database, &temporaries, &sizes);
    }
    if !own_views.is_empty() {
        model.list_temporary_views(&own_views);
    }
    Ok(model)
}

/// Those of `views` that are the session's temporary ones, as
/// [`listed_temporaries`] has its tables.
fn listed_temporary_views(views: &[crate::core::rql::views::ViewDef]) -> Vec<(String, String)> {
    use crate::core::rql::{temp_views, views as stored};
    views
        .iter()
        .filter(|v| stored::is_temporary(&v.name))
        .filter_map(|v| Some((temp_views::shown_name(&v.name)?.to_string(), v.name.clone())))
        .collect()
}

/// The session's temporary tables and sequences, (the name it writes, the
/// real one), less those its block has dropped.
fn listed_temporaries(database: &Arc<Database>, dropped: &[String]) -> Vec<(String, String)> {
    let own = crate::core::rql::own_temporaries::all();
    let sequence = |real: &str| crate::core::rql::sequence_catalog::temporary_def(database, real).is_some();
    let there = |real: &str| (database.has_table(real) || sequence(real)) && !dropped.iter().any(|d| d.eq_ignore_ascii_case(real));
    own.iter().flat_map(|own| own.iter()).filter(|(_, real)| there(real)).cloned().collect()
}

/// [`build`], with the model made first when the relation needs one, as
/// [`materialize`] makes it.
#[cfg(test)]
pub(crate) async fn build_alone(
    view: &str,
    database: &Arc<Database>,
    tx: crate::core::mvcc::transaction::TxId,
    catalog: Option<&Arc<crate::core::database::catalog::DatabaseCatalog>>,
) -> Result<String, String> {
    let model = if from_model(view) { Some(model_for(database, tx).await?) } else { None };
    build(view, database, tx, catalog, model.as_ref(), SystemColumns::default(), &[]).await
}

/// Builds one catalogue relation as a temporary table and returns its name.
async fn build(
    view: &str,
    database: &Arc<Database>,
    tx: crate::core::mvcc::transaction::TxId,
    catalog: Option<&Arc<crate::core::database::catalog::DatabaseCatalog>>,
    model: Option<&crate::core::rql::catalog_model::Model>,
    system: SystemColumns,
    // The function columns whose oids the statement asks for.
    function_oids: &[(usize, &'static str)],
) -> Result<String, String> {
    let temp = temp_name(view, database);

    // Names are collected first so no map guard is held across an await. A
    // partitioned table whose schema could not be read has no shell in
    // `tables`; it is listed too, so a view that needs its data or schema
    // refuses rather than answering without it.
    // The views this statement's transaction sees (`rql::views`). A
    // materialized view is a table underneath, listed as what it is.
    let view_tx = (tx != crate::core::mvcc::transaction::FROZEN_TX).then_some(tx);
    let mut view_defs = crate::core::rql::views::load_listed(database, view_tx).await?;
    let own_views = listed_temporary_views(&view_defs);
    if !own_views.is_empty() && matches!(view, "views" | "pg_views") {
        let own = crate::core::rql::own_temporaries::all();
        for def in view_defs.iter_mut().filter(|v| crate::core::rql::views::is_temporary(&v.name)) {
            def.definition = crate::core::rql::own_temporaries::as_written_by(&def.definition, own.as_deref().unwrap_or_default());
        }
    }
    // The schema and the name a view is listed by.
    let shown_as = |name: &str| match own_views.iter().find(|(_, real)| real == name) {
        Some((written, _)) => (text(crate::core::rql::own_temporaries::SCHEMA), text(written)),
        None => (text(SCHEMA), text(name)),
    };
    let is_view_of = |name: &str, kind: crate::core::rql::views::ViewKind| {
        view_defs.iter().any(|v| v.kind == kind && v.name == name)
    };
    // Less what this block has dropped (as `model_for` leaves them out).
    let dropped = view_tx
        .map(|tx| database.block_drops_pending(database.transactions.top_level(tx)))
        .unwrap_or_default();
    let tables: Vec<String> = database
        .relation_names()
        .into_iter()
        .filter(|name| !is_internal(name))
        .filter(|name| !is_view_of(name, crate::core::rql::views::ViewKind::Materialized))
        .filter(|name| !dropped.iter().any(|d| d.eq_ignore_ascii_case(name)))
        .collect();
    let temporaries = match view {
        "tables" | "columns" => listed_temporaries(database, &dropped).into_iter().filter(|(_, real)| database.has_table(real)).collect(),
        "sequences" | "pg_sequences" => listed_temporaries(database, &dropped),
        _ => Vec::new(),
    };
    // Every sequence: those `CREATE SEQUENCE` made, and those a column's
    // default reads (a `SERIAL`'s, an identity column's), as PostgreSQL
    // lists both.
    let sequences: Vec<SequenceRow> = if matches!(view, "sequences" | "pg_sequences" | "columns") {
        sequence_rows(database, view_tx).await?
    } else {
        Vec::new()
    };

    // Who owns a view, a materialized view or a sequence.
    let acl = if matches!(view, "pg_views" | "pg_matviews" | "pg_sequences") {
        crate::core::rql::privileges::load_shared(database, view_tx).await.unwrap_or_default()
    } else {
        Default::default()
    };
    let owner = |name: &str| V::T(crate::core::rql::privileges::owner_of(&acl, name).unwrap_or("postgres").to_string());
    // A relation whose rows are values, under the columns `columns_of` says.
    let listed = |rows: Vec<Vec<V>>| {
        crate::core::rql::catalog_model::table_sql(&temp, columns_of(view).expect("a catalogue relation has columns"), &rows)
    };

    let (mut create, mut inserts) = match view {
        // Built from the statement's model (`catalog_model`), which
        // `materialize` makes once for every relation of it that needs one.
        v if from_model(v) => {
            let model = model.ok_or_else(|| format!("{v} was asked for without the catalogue's model"))?;
            let columns = crate::core::rql::catalog_model::columns_of(v).expect("a model relation has columns");
            let mut rows = crate::core::rql::catalog_model::rows_of(v, model).expect("a model relation has rows");
            if function_oids.is_empty() {
                crate::core::rql::catalog_model::table_sql(&temp, columns, &rows)
            } else {
                use crate::core::rql::catalog_model::{OID_BESIDE, function_oid_of};
                let names: Vec<String> = function_oids.iter().map(|(_, column)| format!("{OID_BESIDE}{column}")).collect();
                let columns: Vec<(&str, DbType)> =
                    columns.iter().cloned().chain(names.iter().map(|name| (name.as_str(), DbType::I64))).collect();
                for row in &mut rows {
                    let oid = if let Some(V::I(oid)) = row.first() { *oid } else { 0 };
                    let beside: Vec<V> = function_oids.iter().map(|(at, column)| function_oid_of(v, column, oid, &row[*at])).collect();
                    row.extend(beside);
                }
                crate::core::rql::catalog_model::table_sql(&temp, &columns, &rows)
            }
        }
        v if let Some(columns) = crate::pgwire::declared_partition_statements::analytics::columns_of(v) => {
            let rows = crate::pgwire::declared_partition_statements::analytics::rows_of(v, database, &tables, view_tx).await?;
            crate::core::rql::catalog_model::table_sql(&temp, columns, &rows)
        }
        // `information_schema.columns`, which is how an application asks
        // whether a column exists before using it. Named `columns` here because
        // the qualifier is stripped before the lookup.
        "columns" => {
            let types = UserTypes::load(database, view_tx).await;
            // An identity column's sequence, by its table and column.
            let implicit = crate::core::rql::sequence_catalog::implicit_sequences(database);
            let mut rows = Vec::new();
            for name in tables.iter().chain(temporaries.iter().map(|(_, real)| real)) {
                let Some(table) = database.schema_view(name) else {
                    if let Some(Relation::Partitioned(t)) = database.relation(name) {
                        return Err(t.broken().unwrap_or("its schema is unavailable").to_string());
                    }
                    continue;
                };
                let schema = table.schema();
                let typed = crate::core::rql::catalog_model::typed_columns(schema, &types);
                let mut fields: Vec<_> =
                    schema.fields.iter().filter(|f| !f.is_deleted && !crate::core::rql::nullable::is_hidden(&f.name)).collect();
                fields.sort_by_key(|f| f.write_order);
                for (position, field) in fields.into_iter().enumerate() {
                    // A column is nullable exactly when it has a companion
                    // recording that, which is the same test the writer uses.
                    // A NOT NULL domain's column has none, and PostgreSQL
                    // calls it not nullable too.
                    let flag = crate::core::rql::nullable::flag_column_name(&field.name);
                    let companion = schema.fields.iter().any(|f| !f.is_deleted && f.name.eq_ignore_ascii_case(&flag));
                    let column = typed.iter().find(|c| c.name == field.name);
                    // An enum's or a domain's column says so (`UserTypes`).
                    let user_type = column.filter(|c| c.type_oid >= 900_000_000);
                    let described = match user_type {
                        Some(c) => types.described(c.type_oid, c.typmod),
                        None => column_info(field, schema).described(),
                    };
                    let nullable = companion;
                    let identity = crate::core::rql::column_default::identity_of(&field.name, &schema.defaults).map(|k| match k {
                        crate::core::rql::column_default::IdentityKind::Always => "ALWAYS",
                        _ => "BY DEFAULT",
                    });
                    let generated = crate::core::rql::generated::shown_for(&field.name, &schema.generated);
                    let default = match (identity, &generated) {
                        (None, None) => column.and_then(|c| c.default.clone()),
                        _ => None,
                    };
                    let default = match temporaries.iter().find(|(_, real)| real == name) {
                        Some((shown, real)) => default.map(|d: String| crate::core::rql::own_temporaries::as_written(&d, shown, real)),
                        None => default,
                    };
                    let default = default.map(|d| crate::core::rql::sequence_catalog::as_catalogued(&d));
                    let sequence = identity
                        .and_then(|_| implicit.iter().find(|(_, t, c)| t == name && c.eq_ignore_ascii_case(&field.name)))
                        .and_then(|(s, _, _)| sequences.iter().find(|r| r.name == *s));
                    rows.push(information_column(
                        &database.name,
                        name,
                        &field.name,
                        position,
                        &described,
                        ColumnFacts {
                            nullable,
                            default,
                            identity,
                            sequence,
                            // (Kept beside a default, printed as one is.)
                            generated: generated.map(|g| column.and_then(|c| c.default.clone()).unwrap_or_else(|| g.to_string())),
                            updatable: true,
                            collation: types
                                .collated
                                .iter()
                                .find(|(table, column, _)| table == name && *column == field.name)
                                .map(|(_, _, collation)| collation.as_str()),
                        },
                    ));
                }
            }
            // A view's columns and their types, as its query describes them,
            // with none of its subqueries run: a type is no answer about rows.
            let writable = Box::pin(Writable::load(database, &view_defs, view_tx)).await?;
            for (view, columns) in crate::core::rql::catalog_model::view_columns(database, &view_defs, &types).await {
                for (position, column) in columns.iter().enumerate() {
                    let described = types.described(column.type_oid, column.typmod);
                    let facts = ColumnFacts {
                        nullable: true,
                        default: column.default.as_deref().map(crate::core::rql::sequence_catalog::as_catalogued),
                        updatable: view_catalogue::updatable(writable.column_events(&view, false, position)),
                        ..ColumnFacts::default()
                    };
                    rows.push(information_column(&database.name, &view, &column.name, position, &described, facts));
                }
            }
            // A temporary relation's, under the name the session gave it.
            for row in rows.iter_mut().filter(|_| !(temporaries.is_empty() && own_views.is_empty())) {
                let own = temporaries.iter().chain(&own_views).find(|(_, real)| matches!(&row[2], V::T(table) if table == real));
                if let Some((name, _)) = own {
                    row[1] = text(crate::core::rql::own_temporaries::SCHEMA);
                    row[2] = text(name);
                    // (A serial column's default names its counter.)
                    for cell in row.iter_mut() {
                        if let V::T(said) = cell
                            && let Some(shown) = crate::core::rql::temp_views::as_shown(said)
                        {
                            *said = shown;
                        }
                    }
                }
            }
            listed(rows)
        }
        "sequences" | "pg_sequences" => {
            use crate::core::rql::{sequence_catalog, sequence_rights};
            // The value a sequence is at is NULL to who may not read it, as in
            // PostgreSQL.
            let reader = crate::core::cancel::reader().filter(|v| view == "pg_sequences" && !v.superuser).map(|v| v.user);
            let implicit = if reader.is_some() { sequence_catalog::implicit_sequences(database) } else { Vec::new() };
            let readable = |name: &str| {
                reader.as_deref().is_none_or(|role| sequence_rights::told(&acl, role, name, &implicit))
            };
            // An identity column's is a part of the column in the standard.
            let identities: Vec<String> = match view {
                "sequences" => sequence_catalog::implicit_sequences(database)
                    .into_iter()
                    .filter(|(_, table, column)| {
                        database.schema_view(table).is_some_and(|v| crate::core::rql::column_default::identity_of(column, &v.schema().defaults).is_some())
                    })
                    .map(|(name, _, _)| name)
                    .collect(),
                _ => Vec::new(),
            };
            let mut own = crate::core::rql::catalog_model::Model::default();
            if !temporaries.is_empty() {
                own.list_temporaries(database, &temporaries, &Default::default());
            }
            let me = crate::core::cancel::reader().map_or_else(|| "postgres".to_string(), |r| r.user);
            let rows = own
                .temporary_sequences()
                .filter(|(_, _, identity)| !identity || view == "pg_sequences")
                .map(|(shown, seq, _)| (shown, seq, true))
                .chain(sequences.iter().filter(|s| !identities.contains(&s.name)).map(|s| (s.name.as_str(), s, false)))
                .map(|(shown, seq, temporary)| (if temporary { crate::core::rql::own_temporaries::SCHEMA } else { SCHEMA }, shown, seq, temporary))
                .map(|(schema, shown, seq, temporary)| match view {
                    "sequences" => vec![
                        text(&database.name),
                        text(schema),
                        text(shown),
                        text(&seq.data_type),
                        text(&seq.start.to_string()),
                        text(&seq.min.to_string()),
                        text(&seq.max.to_string()),
                        text(&seq.increment.to_string()),
                        text(if seq.cycle { "YES" } else { "NO" }),
                        V::I(match seq.data_type.as_str() {
                            "smallint" => 16,
                            "integer" => 32,
                            _ => 64,
                        }),
                        V::I(2),
                        V::I(0),
                    ],
                    _ => vec![
                        text(schema),
                        text(shown),
                        text(&seq.data_type),
                        V::I(seq.start),
                        V::I(seq.min),
                        V::I(seq.max),
                        V::I(seq.increment),
                        V::B(seq.cycle),
                        V::I(seq.cache),
                        seq.last.filter(|_| temporary || readable(&seq.name)).map_or(V::N, V::I),
                        if temporary { text(&me) } else { owner(seq.table.as_deref().unwrap_or(&seq.name)) },
                    ],
                })
                .collect();
            listed(rows)
        }
        "views" | "pg_views" | "pg_matviews" => {
            use crate::core::rql::views::ViewKind;
            let wanted = if view == "pg_matviews" { ViewKind::Materialized } else { ViewKind::View };
            let writable = match view {
                "views" => Box::pin(Writable::load(database, &view_defs, view_tx)).await?,
                _ => Writable::default(),
            };
            let yes = |b: bool| text(if b { "YES" } else { "NO" });
            let mut rows = Vec::new();
            for def in view_defs.iter().filter(|v| v.kind.is(wanted)) {
                let itself = writable.events(&def.name, false, None);
                let by_triggers = writable.by_triggers(&def.name);
                let (schema, name) = shown_as(&def.name);
                rows.push(match view {
                    "views" => vec![
                        text(&database.name),
                        schema,
                        name,
                        text(&def.definition),
                        text(def.settings.check.map_or("NONE".to_string(), |c| c.word().to_ascii_uppercase()).as_str()),
                        yes(view_catalogue::updatable(itself)),
                        yes(itself & view_catalogue::INSERT != 0),
                        yes(by_triggers & view_catalogue::UPDATE != 0),
                        yes(by_triggers & view_catalogue::DELETE != 0),
                        yes(by_triggers & view_catalogue::INSERT != 0),
                    ],
                    "pg_views" => vec![schema, name, owner(&def.name), text(&def.definition)],
                    _ => {
                        let indexed = match database.relation(&def.name) {
                            Some(relation) => !index_definitions(&def.name, &relation)?.is_empty(),
                            None => false,
                        };
                        vec![
                            text(SCHEMA),
                            text(&def.name),
                            owner(&def.name),
                            V::B(true),
                            text(&def.definition),
                            V::N,
                            V::B(indexed),
                        ]
                    }
                });
            }
            listed(rows)
        }
        // The schemas this engine has, as PostgreSQL lists them in a new
        // database (Doctrine lists the schemas before anything else, and
        // Nextcloud's install stopped there; TypeORM reads it too).
        "schemata" => {
            let rows = [
                ("information_schema", "pg_database_owner"),
                ("pg_catalog", "pg_database_owner"),
                ("pg_toast", "pg_database_owner"),
                ("public", "pg_database_owner"),
            ]
            .iter()
            .map(|(schema, owner)| {
                format!(
                    "INSERT INTO {} (catalog_name, schema_name, schema_owner, default_character_set_catalog, \
                     default_character_set_schema, default_character_set_name, sql_path) \
                     VALUES ('{}', '{}', '{}', NULL, NULL, NULL, NULL)",
                    temp,
                    escape(&database.name),
                    schema,
                    owner
                )
            })
            .collect();
            (
                format!(
                    "CREATE TABLE {} (catalog_name TEXT, schema_name TEXT, schema_owner TEXT, \
                     default_character_set_catalog TEXT, default_character_set_schema TEXT, \
                     default_character_set_name TEXT, sql_path TEXT)",
                    temp
                ),
                rows,
            )
        }
        "tables" => {
            let kinds = tables.iter().map(|n| (n.as_str(), "BASE TABLE")).chain(
                view_defs
                    .iter()
                    .filter(|v| v.kind == crate::core::rql::views::ViewKind::View && !own_views.iter().any(|(_, real)| *real == v.name))
                    .map(|v| (v.name.as_str(), "VIEW")),
            );
            // The catalog is the database, as in `columns`.
            let writable = Box::pin(Writable::load(database, &view_defs, view_tx)).await?;
            let rows = kinds
                .map(|(name, kind)| {
                    vec![
                        text(&database.name),
                        text(SCHEMA),
                        text(name),
                        text(kind),
                        V::N,
                        V::N,
                        V::N,
                        V::N,
                        V::N,
                        text(if writable.events(name, false, None) & view_catalogue::INSERT != 0 { "YES" } else { "NO" }),
                        text("NO"),
                        V::N,
                    ]
                })
                .chain(temporaries.iter().chain(&own_views).map(|(name, real)| {
                    let schema = crate::core::rql::own_temporaries::SCHEMA;
                    let taken = writable.events(real, false, None) & view_catalogue::INSERT != 0;
                    let mut row = vec![text(&database.name), text(schema), text(name), text("LOCAL TEMPORARY")];
                    row.extend([V::N, V::N, V::N, V::N, V::N, text(if taken { "YES" } else { "NO" }), text("NO"), text("PRESERVE")]);
                    row
                }))
                .collect();
            listed(rows)
        }
        // Times are milliseconds, which is what `pg_stat_statements` reports
        // and what every dashboard built on it divides and sorts by. The
        // engine keeps microseconds, so the conversion happens here rather
        // than in the caller's arithmetic.
        #[cfg(feature = "query_stats")]
        "pg_stat_statements" => {
            // This database's statements only: on a server that holds several
            // databases (tenants among them) one never reads another's.
            let stats = crate::core::query_stats::aggregated_in(&database.name);
            let mut rows = Vec::with_capacity(stats.len());
            for agg in &stats {
                rows.push(format!(
                    "INSERT INTO {} (userid, dbid, toplevel, queryid, query, calls, \
                     total_exec_time, min_exec_time, max_exec_time, mean_exec_time, \
                     stddev_exec_time, rows, shared_blks_hit, shared_blks_read, rows_scanned, \
                     materialised, materialised_ms) \
                     VALUES (0, {}, TRUE, {}, '{}', {}, {}, {}, {}, {}, {}, {}, 0, 0, {}, {}, {})",
                    temp,
                    oid_of(&database.name),
                    // The whole 64-bit hash, read as signed — `queryid` is a
                    // `bigint` in PostgreSQL and half of them are negative
                    // there too.
                    agg.queryid as i64,
                    escape(&agg.query),
                    agg.calls,
                    ms(agg.total_us as f64),
                    ms(agg.min_us as f64),
                    ms(agg.max_us as f64),
                    ms(agg.mean_us()),
                    ms(agg.stddev_us()),
                    agg.rows,
                    agg.rows_scanned,
                    agg.materialised,
                    ms(agg.materialised_us as f64)
                ));
            }
            (
                format!(
                    "CREATE TABLE {} (userid BIGINT, dbid BIGINT, toplevel BOOL, \
                     queryid BIGINT, query TEXT, calls BIGINT, \
                     total_exec_time DOUBLE PRECISION, min_exec_time DOUBLE PRECISION, \
                     max_exec_time DOUBLE PRECISION, mean_exec_time DOUBLE PRECISION, \
                     stddev_exec_time DOUBLE PRECISION, rows BIGINT, \
                     shared_blks_hit BIGINT, shared_blks_read BIGINT, rows_scanned BIGINT, \
                     materialised BIGINT, materialised_ms DOUBLE PRECISION)",
                    temp
                ),
                rows,
            )
        }
        "pg_stat_user_tables" => {
            let mut rows = Vec::with_capacity(tables.len());
            for name in &tables {
                let (live, dead, totals) = tuple_counts(database, name).await?;
                // Inserts and deletes this server counted since the table
                // opened, as PostgreSQL's count since its last stats reset.
                rows.push(format!(
                    "INSERT INTO {} (relid, schemaname, relname, n_live_tup, n_dead_tup, n_tup_ins, n_tup_del) \
                     VALUES ({}, '{}', '{}', {}, {}, {}, {})",
                    temp,
                    oid_of(name),
                    SCHEMA,
                    escape(name),
                    live,
                    dead,
                    totals.inserted_rows,
                    totals.deleted_rows
                ));
            }
            (
                format!(
                    // PostgreSQL's columns after the tuple counts are
                    // counters this engine does not keep: NULL, not a zero
                    // that reads as "never scanned".
                    "CREATE TABLE {} (relid BIGINT, schemaname TEXT, relname TEXT, \
                     n_live_tup BIGINT, n_dead_tup BIGINT, seq_scan BIGINT, seq_tup_read BIGINT, \
                     idx_scan BIGINT, idx_tup_fetch BIGINT, n_tup_ins BIGINT, n_tup_upd BIGINT, \
                     n_tup_del BIGINT, n_tup_hot_upd BIGINT, n_mod_since_analyze BIGINT, \
                     n_ins_since_vacuum BIGINT, last_vacuum TIMESTAMPTZ, last_autovacuum TIMESTAMPTZ, \
                     last_analyze TIMESTAMPTZ, last_autoanalyze TIMESTAMPTZ, vacuum_count BIGINT, \
                     autovacuum_count BIGINT, analyze_count BIGINT, autoanalyze_count BIGINT, \
                     last_seq_scan TIMESTAMPTZ, last_idx_scan TIMESTAMPTZ, n_tup_newpage_upd BIGINT)",
                    temp
                ),
                rows,
            )
        }
        // Empty, and honestly so: this engine replicates statements between
        // its own nodes and has no PostgreSQL replication slots to report.
        // A monitor asking after one gets "there is no such slot" instead of
        // "relation does not exist", which is the true answer to its question.
        // The columns are PostgreSQL's, so a query that selects any of them
        // parses.
        "pg_replication_slots" => (
            format!(
                "CREATE TABLE {} (slot_name TEXT, plugin TEXT, slot_type TEXT, \
                 datoid BIGINT, database TEXT, temporary BOOL, active BOOL, \
                 active_pid BIGINT, xmin BIGINT, catalog_xmin BIGINT, \
                 restart_lsn TEXT, confirmed_flush_lsn TEXT, wal_status TEXT, \
                 safe_wal_size BIGINT, two_phase BOOL, conflicting BOOL)",
                temp
            ),
            slot_rows(&temp, database),
        ),
        // One row per uniqueness constraint. This engine maintains its own
        // access paths and has no user-visible indexes, so the only entries are
        // the ones a client can reason about: what is unique, and what is the
        // key.
        // One row per index a table has: the implicit ones its `PRIMARY KEY`
        // and `UNIQUE` constraints bring, and the ones `CREATE INDEX`
        // declared, with the statement that would recreate each. This is the
        // view a migration tool reads to decide whether an index it wants
        // already exists.
        "pg_indexes" => {
            let mut rows = Vec::new();
            // Partial and expression indexes accepted without being built
            // (`declared_indexes`), each listed under its table.
            let declared = Box::pin(crate::core::rql::declared_indexes::load(
                database,
                (tx != crate::core::mvcc::transaction::FROZEN_TX).then_some(tx),
            ))
            .await;
            let forms = Box::pin(crate::core::rql::index_forms::load(
                database,
                (tx != crate::core::mvcc::transaction::FROZEN_TX).then_some(tx),
            ))
            .await;
            let types = Box::pin(UserTypes::load(database, (tx != crate::core::mvcc::transaction::FROZEN_TX).then_some(tx))).await;
            for name in &tables {
                let Some(relation) = database.relation(name) else {
                    continue;
                };
                let mut defs = index_definitions(name, &relation)?;
                for d in declared.iter().filter(|d| d.table == *name) {
                    defs.push((
                        d.name.clone(),
                        format!(
                            "CREATE INDEX {} ON {}.{} USING btree ({}){}",
                            pg_ident(&d.name),
                            SCHEMA,
                            pg_ident(name),
                            d.items,
                            d.predicate.as_ref().map(|p| format!(" WHERE {}", crate::core::sql_scan::in_own_parentheses(p))).unwrap_or_default()
                        ),
                    ));
                }
                for (index_name, mut def) in defs {
                    if let Some(form) = forms.iter().find(|f| f.table == *name && f.name == index_name) {
                        def = form.applied(&def, &|column| relation.schema().fields.iter().any(|f| !f.is_deleted && f.name == column));
                    }
                    // As `pg_get_indexdef` prints it.
                    if def.contains(" WHERE ") {
                        let columns = crate::core::rql::catalog_model::typed_columns(&relation.schema(), &types);
                        def = crate::core::rql::pg_spelling::index_definition(&def, &columns).map_or(def, |(printed, _)| printed);
                    }
                    rows.push(format!(
                        "INSERT INTO {} (schemaname, tablename, indexname, tablespace, indexdef) \
                         VALUES ('{}', '{}', '{}', '', '{}')",
                        temp,
                        SCHEMA,
                        escape(name),
                        escape(&index_name),
                        escape(&def),
                    ));
                }
            }
            (
                format!(
                    "CREATE TABLE {} (schemaname TEXT, tablename TEXT, indexname TEXT, \
                     tablespace TEXT, indexdef TEXT)",
                    temp
                ),
                rows,
            )
        }
        "pg_database" => {
            // `datallowconn` and `datistemplate` are constants: every database
            // here accepts connections and none is a template.
            // Strict tenant mode shows a session only its own database (T3).
            let names: Vec<String> = match catalog {
                Some(catalog) if !crate::core::policy_hooks::installed() => catalog.names(),
                _ => vec![database.name.clone()],
            };
            // Each database's ACL is its own: its `datacl` is read from it.
            let mut rows = Vec::with_capacity(names.len());
            for name in &names {
                let held = if *name == database.name {
                    Some(database.clone())
                } else {
                    catalog.and_then(|c| c.get(name))
                };
                let acl = match held {
                    Some(db) => {
                        let rows = crate::core::rql::privileges::load_shared(&db, None).await.unwrap_or_default();
                        let owner = crate::auth::database_owner(&db, "postgres").await;
                        crate::core::rql::privileges::database_acl(&rows, &owner)
                    }
                    None => Vec::new(),
                };
                let datacl = if acl.is_empty() {
                    "NULL".to_string()
                } else {
                    format!(
                        "ARRAY[{}]",
                        acl.iter().map(|item| format!("'{}'", escape(item))).collect::<Vec<_>>().join(", ")
                    )
                };
                rows.push(format!(
                    "INSERT INTO {} (oid, datname, datdba, encoding, datcollate, \
                     datctype, datistemplate, datallowconn, datconnlimit, datlocprovider, \
                     datlocale, daticulocale, daticurules, datacl, dattablespace, datfrozenxid, \
                     datminmxid, datcollversion) \
                     VALUES ({}, '{}', 10, 6, 'en_US.UTF-8', 'en_US.UTF-8', 'f', 't', -1, 'c', \
                     NULL, NULL, NULL, {datacl}, 1663, 0, 0, NULL)",
                    temp,
                    oid_of(name),
                    escape(name)
                ));
            }
            (
                format!(
                    "CREATE TABLE {} (oid BIGINT, datname TEXT, datdba BIGINT, \
                     encoding BIGINT, datcollate TEXT, datctype TEXT, \
                     datistemplate BOOL, datallowconn BOOL, datconnlimit BIGINT, \
                     datlocprovider TEXT, datlocale TEXT, daticulocale TEXT, daticurules TEXT, datacl TEXT[], \
                     dattablespace BIGINT, datfrozenxid BIGINT, datminmxid BIGINT, datcollversion TEXT)",
                    temp
                ),
                rows,
            )
        }
        // Nothing inherits from anything here. A partitioned table is one
        // relation (relkind 'p' above, with its `pg_partitioned_table` row)
        // whose partitions no client can name, so they are not children. Produced empty rather than refused: a
        // query that anti-joins against it, which is how a caller excludes
        // partitions, then gets the right answer.
        "pg_inherits" => (
            format!(
                "CREATE TABLE {} (inhrelid BIGINT, inhparent BIGINT, inhseqno BIGINT, inhdetachpending BOOL)",
                temp
            ),
            Vec::new(),
        ),
        other => return Err(format!("'{}' is not a catalogue relation", other)),
    };

    with_system_columns(view, system, &mut create, &mut inserts);
    crate::core::cancel::note_temporary(database, &temp);
    crate::core::rql::executor::run_statement(&create, database, tx)
        .await
        .map_err(|e| format!("could not build {}: {}", view, e))?;
    // Filled in batches. A catalogue relation is one row per column of every
    // table — thousands for a real schema — and running one statement each cost
    // about a second and a half per thousand: `SELECT … FROM
    // information_schema.columns` took four and a half seconds, which a client
    // polling it feels as the whole database being slow. The rows are known and
    // identical in shape, so they go in a few statements instead of thousands.
    for statement in batch_inserts(&inserts, 200) {
        crate::core::rql::executor::run_statement(&statement, database, tx)
            .await
            .map_err(|e| format!("could not fill {}: {}", view, e))?;
    }
    Ok(temp)
}

/// Bytes one relation occupies, and its estimated tuple count.
///
/// Every file the table owns is counted — rows, pointers, schema sidecar,
/// filter checkpoint and sequence — which is what `pg_total_relation_size`
/// means: the relation and everything stored with it.
///
/// A partitioned table's figure is the running total over its materialized
/// partitions plus its parent files (schema, map log, ids): one length load
/// per file, never a scan. A table that cannot serve data (a broken
/// partitioned table, or a shell with no partitioned entry) errs rather than
/// reporting itself empty.
/// Measures the databases `pg_database_size` may be asked about: every one
/// the catalogue holds for a superuser, the current one for anyone else
/// (`catalog_model::database_bytes` refuses the others to them), nor to a
/// superuser a tenancy policy holds to its own. A
/// database's size is every file of every relation it has, its internal
/// catalogue tables too: what it holds on disk.
async fn measure_databases(
    database: &Arc<Database>,
    catalog: Option<&Arc<crate::core::database::catalog::DatabaseCatalog>>,
) -> Result<(), String> {
    let everyone = crate::core::cancel::reader().is_some_and(|v| v.superuser)
        && crate::core::policy_hooks::session_is_process_admin(&database.name);
    let mut databases = vec![database.clone()];
    if everyone && let Some(catalog) = catalog {
        for name in catalog.names() {
            if name != database.name && let Some(other) = catalog.get(&name) {
                databases.push(other);
            }
        }
    }
    let mut sizes = Vec::with_capacity(databases.len());
    for db in &databases {
        sizes.push((db.name.clone(), database_bytes(db).await as i64));
    }
    crate::core::rql::catalog_model::set_database_sizes(sizes);
    Ok(())
}

/// The files of every relation `db` has, its internal catalogue tables too:
/// what `pg_database_size` reports and a storage quota is held against.
pub(crate) async fn database_bytes(db: &Arc<Database>) -> u64 {
    let mut bytes = 0u64;
    for name in db.relation_names() {
        // Not a statement's own relation (a CTE's, a derived table's):
        // it is in memory and gone when its statement ends. Counted, a
        // database's size swung by whatever other sessions were reading
        // at that moment (130 MB second to second under a rollup).
        if name.starts_with(crate::core::rql::cte::TEMP_TABLE_PREFIX) || name.starts_with(TEMP_PREFIX) {
            continue;
        }
        bytes += totals_of(db, &name).await.map(|t| t.bytes).unwrap_or(0);
    }
    bytes
}

pub(crate) async fn relation_size(database: &Arc<Database>, name: &str) -> Result<(u64, i64, u64), String> {
    let totals = totals_of(database, name).await?;
    let live = live_and_dead(&totals).0.saturating_add(grouped_rows(database, name).await);
    Ok((totals.bytes, live, totals.index_bytes))
}

/// The rows of a column-only table that no pointer record counts: those in
/// its row groups. 0 for any other table, and for one whose groups cannot be
/// read, which a query of it reports.
pub(crate) async fn grouped_rows(database: &Arc<Database>, name: &str) -> i64 {
    #[cfg(feature = "columnar")]
    if let Some(Relation::Plain(table)) = database.relation(name)
        && table.schema.special.is_column_only()
    {
        let rows = crate::core::columnar::store::grouped_rows(&*table).await.unwrap_or(0);
        return i64::try_from(rows).unwrap_or(i64::MAX);
    }
    #[cfg(not(feature = "columnar"))]
    let _ = (database, name);
    0
}

/// One relation's figures through its [`SchemaView`]'s stats accessor: no
/// lock, no scan, and the schema and figures of one instance (Q3). `None`
/// from `schema_view` is a missing table, `(0, 0)`, unless it is a
/// partitioned table whose schema could not be read, which has no shell and
/// errs with its reason.
///
/// [`SchemaView`]: crate::core::database::SchemaView
async fn totals_of(database: &Arc<Database>, name: &str) -> Result<crate::core::database::RelationTotals, String> {
    match database.schema_view(name) {
        Some(view) => view.stats().totals().await.map_err(|e| e.to_string()),
        None => match database.relation(name) {
            Some(Relation::Partitioned(t)) => Err(t
                .check()
                .err()
                .map(|e| e.to_string())
                .unwrap_or_else(|| "its schema is unavailable".to_string())),
            _ => Ok(Default::default()),
        },
    }
}

/// Live and dead tuple counts for one table.
///
/// Both are **estimates**, which is what PostgreSQL's are too — its own
/// documentation says these columns are approximate. Counting exactly would
/// mean a scan per table on every catalogue query; a caller that needs the
/// exact figure runs `SELECT COUNT(*)`, as it would against PostgreSQL.
///
/// ```text
/// slots = pointer file length / record length            (exact, and free)
/// live  = swept + inserted since - deleted since         (once a sweep ran)
///       = last_row_id - deleted since open               (before one has)
///         either clamped to slots
/// dead  = slots - live
/// ```
///
/// A column-only table's rows in row groups have no slot: they are added to
/// `live` after the clamp ([`grouped_rows`]).
///
/// # Why not from dead bytes
///
/// This used to derive `dead` as `last_dead_bytes / row_width`, and that is
/// blind to the failure these columns exist to reveal. Incremental vacuum never
/// reclaims pointer *slots* — the filter index refers to them as stable
/// addresses — so a table can accumulate thousands of dead slots per live row
/// while its dead *bytes* stay near zero. Measured on a live node: a heartbeat
/// table with **8 live rows in 38 030 slots** reported ~37 500 live and ~550
/// dead, a dead ratio of 1.5 % against a true 99.98 %.
///
/// That error ran in the reassuring direction, which is what made it serious.
/// `n_dead_tup` is what every PostgreSQL-shaped monitoring tool reads to decide
/// whether a table needs vacuuming, and those tools never see `SHOW TABLE
/// STATS` — so this number was the only one they got, and it told them the
/// table was healthy while it degraded.
///
/// # Why `last_row_id`
///
/// It is the id sequence's high-water mark, and an `UPDATE` does not draw from
/// it — pinned by `write_path_tests::updates_do_not_consume_row_ids`. So it is
/// at least the number of rows ever inserted, it is maintained by the write
/// path at no cost, and it needs no vacuum sweep to have run. That is the same
/// shape as PostgreSQL, where `n_live_tup` is maintained by the writes and
/// merely *corrected* by `ANALYZE`.
///
/// It errs by counting deleted rows as live, since their ids were still handed
/// out. Taking off the deletes this instance has counted narrows that to the
/// deletes from before it opened. It is an upper bound but for one case: a
/// delete is counted when its statement ends, so one that then rolls back is
/// taken off a row that is still there, until a sweep measures the table.
///
/// # Once a sweep has run
///
/// Vacuum's sweep already walks every pointer record, and counting the live
/// ones costs it one increment. From then on `live` is that count, carried
/// forward by the rows inserted and deleted since (`VacuumStats::live_rows`):
/// the only figure here that is a measurement rather than a bound, and the
/// one that sees deletes from before a restart.
///
/// A partitioned table takes it only when every materialized partition is
/// open and has been swept, each clamped to its own slots. A sum that left a
/// closed partition out would count its rows as gone.
///
/// # The clamp is load-bearing
///
/// `min(…, slots)` is not defensive. **Any path that advances the sequence
/// faster than it inserts rows** puts `last_row_id` above the slot count, and
/// compaction is a permanent one: `Table::compact` ends with
/// `last_row_id.fetch_max(…)`, which only ever raises, while the slot count
/// drops to the compacted total. A table compacted from 1 000 sparse ids to 10
/// slots keeps the mark at 1 000, and the clamp is what makes it report 10 —
/// the correct post-compaction answer. Historically, updates burning ids before
/// 2026-08-26 were another such path.
///
/// Without it, `live` exceeds `slots` and `dead` goes negative, which the
/// consumers of these two columns render as a negative dead-tuple count.
///
/// A partitioned table applies the same formula to its totals: slots summed
/// over the materialized partitions, and the ids its one shared sequence has
/// handed out, so it reports what a plain table with the same writes would.
/// Errs on a table that cannot serve data, never `(0, 0)`.
/// The totals it read come back with them, for the write counters.
async fn tuple_counts(
    database: &Arc<Database>,
    name: &str,
) -> Result<(i64, i64, crate::core::database::RelationTotals), String> {
    let totals = totals_of(database, name).await?;
    let (live, dead) = live_and_dead(&totals);
    let live = live.saturating_add(grouped_rows(database, name).await);
    Ok((live, dead, totals))
}

/// `live` as measured or bounded, at most `slots`, and `dead = slots - live`;
/// see [`tuple_counts`] for why, and why the clamp is load-bearing.
fn live_and_dead(totals: &crate::core::database::RelationTotals) -> (i64, i64) {
    let slots = totals.slots;
    let live = totals
        .swept_live
        .unwrap_or_else(|| totals.ids_handed_out.saturating_sub(totals.deleted_since_open))
        .min(slots);
    let slots = i64::try_from(slots).unwrap_or(i64::MAX);
    let live = i64::try_from(live).unwrap_or(i64::MAX).min(slots);
    (live, slots - live)
}

/// Every column index a schema declares, as `(name, unique, columns by
/// write_order, predicate)`, in the order and under the names
/// [`crate::core::index::for_schema`] builds them: `CREATE INDEX`, then the
/// primary key, inline UNIQUE columns and table-level keys. Gin and path
/// indexes are left out; each is always built under its own name.
pub(crate) fn shared_declarations(schema: &crate::core::row::schema::TableSchema) -> Vec<(String, bool, Vec<u32>, Option<String>)> {
    use crate::core::rql::unique_key::{implicit_key_name, pkey_name};
    let by_name = |name: &str| {
        schema
            .fields
            .iter()
            .find(|f| !f.is_deleted && f.name.eq_ignore_ascii_case(name))
            .map(|f| f.write_order as u32)
    };
    let mut out = Vec::new();
    for decl in schema.secondary_indexes.iter().filter(|d| !d.is_deleted && !d.method.is_gin()) {
        out.push((decl.name.clone(), false, decl.columns.clone(), None));
    }
    let pk = schema.primary_key.as_deref().and_then(by_name);
    if let Some(pk) = pk {
        let name = crate::core::rql::unique_key::primary_key_of(schema).map_or_else(|| pkey_name(&schema.name), |key| key.name);
        out.push((name, true, vec![pk], None));
    }
    // An inline `PRIMARY KEY` flags its column unique too; that is the
    // primary key's index, not a `<table>_<column>_key` of its own.
    for f in schema.fields.iter().filter(|f| f.is_unique && !f.is_deleted && Some(f.write_order as u32) != pk) {
        out.push((implicit_key_name(&schema.name, &f.name), true, vec![f.write_order as u32], None));
    }
    // (An exclusion constraint's index is listed from the constraint: what is
    // built is over a part of its columns, or not at all.)
    for key in schema.unique_keys.iter().filter(|k| !k.is_deleted && k.exclusion.is_none()) {
        if let Some(columns) = key.columns.iter().map(|c| by_name(c)).collect::<Option<Vec<u32>>>() {
            out.push((key.name.clone(), true, columns, key.predicate_display()));
        }
    }
    out
}

/// Every index `relation`, the table `name`, has: its name and the statement
/// that would make it, as `pg_indexes` lists it. Those accepted without
/// being built (`declared_indexes`) are not among them.
pub(crate) fn index_definitions(name: &str, relation: &Relation) -> Result<Vec<(String, String)>, String> {
    let Some((owned, _)) = index_set(relation)? else {
        return Ok(Vec::new());
    };
    let indexes = owned.view();
    let schema = relation.schema();
    // An index keyed by a collation's companion is an index on
    // its column, as it was declared.
    let column_name = |wo: u32| {
        schema
            .fields
            .iter()
            .find(|f| f.write_order as u32 == wo && !f.is_deleted)
            .map(|f| match crate::core::rql::collation::companion_of(&f.name) {
                Some((base, _)) => pg_ident(base),
                // An expression of a unique index, as it was
                // written (`rql::expression_key`).
                None if crate::core::rql::expression_key::is_column(&f.name) => {
                    let expression = crate::core::rql::expression_key::shown(&f.name, &schema.generated);
                    crate::core::rql::expression_key::as_key(&expression)
                }
                None => pg_ident(&f.name),
            })
    };
    // As it was declared, not as the one index several declarations
    // over the same columns share is built: a primary key was
    // listed `USING hash` once its column had a hash index.
    let declared_method = |name: &str| {
        schema
            .secondary_indexes
            .iter()
            .find(|d| !d.is_deleted && d.name.eq_ignore_ascii_case(name))
            .map_or("btree", |d| d.method.name())
    };
    let nulls_of = |unique: bool, name: &str| {
        if unique && crate::core::rql::unique_key::nulls_equal_in(schema, name) { " NULLS NOT DISTINCT" } else { "" }
    };
    let mut defs: Vec<(String, String)> = Vec::new();
    let hidden = |name: &str| crate::core::rql::collation::kept_for_primary_key(&schema, name);
    for index in indexes.list().iter() {
        // A primary key over a text that ignores case has an index on the
        // column and one on its companion, of one name.
        if hidden(&index.decl.name) || crate::core::rql::exclusion::named(&schema, &index.decl.name).is_some() || defs.iter().any(|(listed, _)| listed.eq_ignore_ascii_case(&index.decl.name)) {
            continue;
        }
        let columns: Vec<String> = match &index.path {
            // An index over `doc->>'k'`, written as PostgreSQL
            // writes an expression index: the expression in its
            // own parentheses.
            Some((document, steps)) => vec![format!(
                "(({}))",
                crate::core::jsonb::path_text(&column_name(*document).unwrap_or_default(), steps, true)
            )],
            None => index.columns.iter().filter_map(|(wo, _)| column_name(*wo)).collect(),
        };
        // A partial unique index is listed with its predicate, as
        // PostgreSQL lists it. The index underneath holds every
        // row; only the uniqueness is partial.
        let predicate = schema
            .unique_keys
            .iter()
            .find(|k| index.decl.unique && !k.is_deleted && k.name.eq_ignore_ascii_case(&index.decl.name))
            .and_then(|k| k.predicate_display());
        defs.push((
            index.decl.name.clone(),
            format!(
                "CREATE {}INDEX {} ON {}.{} USING {} ({}){}{}",
                if index.decl.unique { "UNIQUE " } else { "" },
                pg_ident(&index.decl.name),
                SCHEMA,
                pg_ident(name),
                if index.path.is_some() { index.method().name() } else { declared_method(&index.decl.name) },
                columns.join(", "),
                nulls_of(index.decl.unique, &index.decl.name),
                predicate.map(|p| format!(" WHERE {}", p)).unwrap_or_default()
            ),
        ));
    }
    // A declaration over the columns of one already built shares
    // that index, so the loop above never met it: a second
    // `CREATE INDEX` on the same columns, a UNIQUE over indexed
    // columns, a primary key under an earlier `CREATE INDEX (id)`.
    // PostgreSQL lists each by its own name, and a migration tool
    // that cannot find its index or the table's pkey creates it
    // again or decides the key is gone.
    for (index_name, unique, columns, predicate) in shared_declarations(&schema) {
        if hidden(&index_name) || defs.iter().any(|(listed, _)| listed.eq_ignore_ascii_case(&index_name)) {
            continue;
        }
        if !indexes.list().iter().any(|i| i.path.is_none() && i.decl.columns == columns) {
            continue;
        }
        let method = declared_method(&index_name);
        defs.push((
            index_name.clone(),
            format!(
                "CREATE {}INDEX {} ON {}.{} USING {} ({}){}{}",
                if unique { "UNIQUE " } else { "" },
                pg_ident(&index_name),
                SCHEMA,
                pg_ident(name),
                method,
                columns.iter().filter_map(|wo| column_name(*wo)).collect::<Vec<_>>().join(", "),
                nulls_of(unique, &index_name),
                predicate.map(|p| format!(" WHERE {}", p)).unwrap_or_default()
            ),
        ));
    }
    for key in schema.unique_keys.iter().filter(|k| !k.is_deleted && k.exclusion.is_some()) {
        let shown = |c: &str| crate::core::rql::exclusion::defined_column(c, &schema.generated);
        defs.extend(crate::core::rql::exclusion::index_definition(key, name, shown).map(|definition| (key.name.clone(), definition)));
    }
    for g in indexes.gin().iter() {
        if let Some(source) = g.text.as_ref().filter(|s| s.ann) {
            defs.push((
                g.decl.name.clone(),
                format!(
                    "CREATE INDEX {} ON {}.{} USING hnsw ({} {})",
                    pg_ident(&g.decl.name),
                    SCHEMA,
                    pg_ident(name),
                    source.columns.first().and_then(|wo| column_name(*wo)).unwrap_or_default(),
                    g.metric().map_or("vector_l2_ops", |m| m.opclass())
                ),
            ));
            continue;
        }
        if let Some(source) = g.text.as_ref().filter(|s| s.trigram) {
            defs.push((
                g.decl.name.clone(),
                format!(
                    "CREATE INDEX {} ON {}.{} USING gin ({} gin_trgm_ops)",
                    pg_ident(&g.decl.name),
                    SCHEMA,
                    pg_ident(name),
                    source.columns.first().and_then(|wo| column_name(*wo)).unwrap_or_default()
                ),
            ));
            continue;
        }
        if let Some(source) = &g.text {
            // As PostgreSQL prints an expression index: the
            // configuration cast to regconfig, each column
            // NULL-safe.
            let document = source
                .columns
                .iter()
                .filter_map(|wo| column_name(*wo))
                .map(|c| format!("COALESCE({c}, ''::text)"))
                .collect::<Vec<_>>()
                .join(" || ' '::text || ");
            defs.push((
                g.decl.name.clone(),
                format!(
                    "CREATE INDEX {} ON {}.{} USING gin (to_tsvector('{}'::regconfig, {}))",
                    pg_ident(&g.decl.name),
                    SCHEMA,
                    pg_ident(name),
                    source.config.name(),
                    document
                ),
            ));
            continue;
        }
        let class = match g.opclass {
            crate::core::jsonb::GinOpclass::Ops => "",
            crate::core::jsonb::GinOpclass::PathOps => " jsonb_path_ops",
        };
        defs.push((
            g.decl.name.clone(),
            format!(
                "CREATE INDEX {} ON {}.{} USING gin ({}{})",
                pg_ident(&g.decl.name),
                SCHEMA,
                pg_ident(name),
                column_name(g.column).unwrap_or_default(),
                class
            ),
        ));
    }
    Ok(defs)
}

/// The indexes a table has and whether they are ready, or `None` when it has
/// none. A plain table's are its live ones. A partitioned table's are built
/// from its shell's schema (its declarations, and the implicit ones of its
/// `PRIMARY KEY` and `UNIQUE` constraints), since every partition builds its
/// own from the same schema and the shell builds none; they are ready once
/// every materialized partition's are. Errs on a table that cannot serve
/// data: "no indexes" would make a migration tool re-issue every one.
/// The readiness `pg_indexes` reports for `name`'s index set, for tests.
#[cfg(test)]
pub(crate) fn index_ready_for_tests(database: &crate::core::database::Database, name: &str) -> Result<Option<bool>, String> {
    let relation = database.relation(name).ok_or_else(|| format!("no relation {name}"))?;
    Ok(index_set(&relation)?.map(|(_, ready)| ready))
}

fn index_set(relation: &Relation) -> Result<Option<(std::sync::Arc<crate::core::index::TableIndexes>, bool)>, String> {
    match relation {
        Relation::Plain(table) => Ok(table
            .data()
            .map_err(|e| e.to_string())?
            .indexes
            .clone()
            .map(|indexes| {
                let ready = indexes.is_ready();
                (indexes, ready)
            })),
        Relation::Partitioned(table) => {
            table.check().map_err(|e| e.to_string())?;
            let indexes = crate::core::index::for_schema(&table.shell().schema);
            if indexes.is_empty() {
                return Ok(None);
            }
            // Over the open partitions: a closed one serves no index until it
            // opens, and its open builds or loads one before queries use it,
            // so it is not ready (never reported ready vacuously).
            let open = table.open_partitions_now();
            let mut ready = open.len() >= table.materialized_pids().map_err(|e| e.to_string())?.len();
            for (_, partition) in open {
                ready &= partition
                    .indexes()
                    .map_err(|e| e.to_string())?
                    .is_some_and(|i| i.is_ready());
            }
            Ok(Some((std::sync::Arc::new(indexes), ready)))
        }
    }
}

/// A stable identifier for a name, standing in for PostgreSQL's OID.
///
/// Derived from the name so it is the same across statements and across
/// restarts — a client that reads an oid from one query and joins on it in the
/// next gets the relation it asked for.
fn oid_of(name: &str) -> i64 {
    crate::core::rql::catalog_model::oid_of(name)
}

/// One sequence as the catalogue relations list it.
#[derive(Debug, Clone)]
pub(crate) struct SequenceRow {
    pub(crate) name: String,
    pub(crate) data_type: String,
    pub(crate) start: i64,
    pub(crate) min: i64,
    pub(crate) max: i64,
    pub(crate) increment: i64,
    pub(crate) cycle: bool,
    pub(crate) cache: i64,
    pub(crate) last: Option<i64>,
    /// The table whose column it is, for an implicit one: its owner's too.
    pub(crate) table: Option<String>,
}

/// Every sequence of `database` as `tx` sees it: each explicit one with its
/// counter as it stands, and each implicit one a column default reads.
pub(crate) async fn sequence_rows(
    database: &Arc<Database>,
    tx: Option<crate::core::mvcc::transaction::TxId>,
) -> Result<Vec<SequenceRow>, String> {
    use crate::core::rql::{sequence, sequence_catalog};
    let mut out: Vec<SequenceRow> = Vec::new();
    for def in sequence_catalog::load(database, None, tx).await? {
        let live = sequence::explicit(database.id, &def.name);
        let last = match &live {
            Some(s) if s.called.load(std::sync::atomic::Ordering::SeqCst) => Some(s.last.load(std::sync::atomic::Ordering::SeqCst)),
            Some(_) => None,
            None => def.is_called.then_some(def.last_value),
        };
        out.push(SequenceRow {
            name: def.name,
            data_type: def.data_type,
            start: def.start,
            min: def.min,
            max: def.max,
            increment: def.increment,
            cycle: def.cycle,
            cache: def.cache,
            last,
            table: None,
        });
    }
    for (name, table, column) in sequence_catalog::implicit_sequences(database) {
        if out.iter().any(|s| s.name == name) {
            continue;
        }
        let data_type = database
            .schema_view(&table)
            .and_then(|v| {
                v.schema().fields.iter().find(|f| !f.is_deleted && f.name.eq_ignore_ascii_case(&column)).map(|f| f.db_type.clone())
            })
            .map_or("bigint", |t| match t {
                crate::core::db_type::DbType::I16 => "smallint",
                crate::core::db_type::DbType::I32 => "integer",
                _ => "bigint",
            });
        let max = match data_type {
            "smallint" => i16::MAX as i64,
            "integer" => i32::MAX as i64,
            _ => i64::MAX,
        };
        out.push(SequenceRow {
            name: name.clone(),
            data_type: data_type.to_string(),
            start: 1,
            min: 1,
            max,
            increment: 1,
            cycle: false,
            cache: 1,
            last: sequence::current(database.id, &name).filter(|v| *v > 0),
            table: Some(table),
        });
    }
    out.sort_by(|a, b| a.name.cmp(&b.name));
    Ok(out)
}

/// Tables the engine keeps for itself, which PostgreSQL's catalogue would not
/// list as user tables.
/// The engine's own relations, which no catalogue view lists: its
/// catalogues, a statement's and a session's temporary tables, the MySQL and
/// SQL Server front ends' (`__rdb_tmp_`), what a transaction or a conversion
/// sets aside, JSON shadow tables, and the role table every database holds (a
/// client listing a new database's tables found `rdb_roles`, a table it never
/// made; xorm, Doctrine and Liquibase diff against that list).
///
/// By their own prefixes, not by `__`: a client's `__t` is a table as any
/// other, and `pg_dump`, which reads the list, left it out of the dump.
pub(crate) fn is_internal(name: &str) -> bool {
    use crate::core::database::{PARTITION_FILE_PREFIX, block_ddl, rewrite};
    name.eq_ignore_ascii_case(crate::auth::ROLE_TABLE)
        || name.starts_with("__")
            && [
                "__rdb_",
                crate::core::rql::cte::TEMP_TABLE_PREFIX,
                TEMP_PREFIX,
                crate::core::rql::json_map::SHADOW_TABLE_PREFIX,
                PARTITION_FILE_PREFIX,
                rewrite::BACKUP_PREFIX,
                block_ddl::COPY_PREFIX,
                block_ddl::ASIDE_PREFIX,
            ]
            .iter()
            .any(|prefix| name.starts_with(prefix))
}

/// Microseconds as a millisecond literal a `DOUBLE PRECISION` column accepts.
///
/// Written out at fixed precision rather than through `{}`: an f64 formatted
/// the short way can come out as `1e-5`, and the value parser reads that as an
/// identifier rather than a number — a statement log with one sub-microsecond
/// entry in it would have failed the whole view.
#[cfg(feature = "query_stats")]
fn ms(micros: f64) -> String {
    format!("{:.6}", micros / 1_000.0)
}

fn escape(text: &str) -> String {
    // A name stored with stand-ins (`sql_scan::stored_identifiers`) is listed
    // as it was written, alone or in a definition.
    crate::core::sql_scan::shown_sql(text).replace('\'', "''")
}

#[cfg(test)]
#[path = "catalog_partition_tests.rs"]
mod catalog_partition_tests;

#[cfg(test)]
#[path = "unique_index_origin_tests.rs"]
mod unique_index_origin_tests;

#[cfg(test)]
mod tests {
    use super::*;

    /// A literal cast to `regnamespace` is the schema's oid; a column cast
    /// to it is the schema's name.
    #[test]
    fn quoted_catalogue_names_are_the_names() {
        for sql in [
            "SELECT * FROM \"information_schema\".\"tables\" WHERE \"table_schema\" = $1",
            "SELECT * FROM information_schema.\"tables\" WHERE \"table_schema\" = $1",
            "SELECT * FROM \"information_schema\".tables WHERE \"table_schema\" = $1",
        ] {
            assert_eq!(
                unquote_catalog_names(sql).as_deref(),
                Some("SELECT * FROM information_schema.tables WHERE \"table_schema\" = $1"),
                "{sql}"
            );
        }
        // A mixed-case quoted name is another name; a literal is data.
        assert_eq!(unquote_catalog_names("SELECT \"Tables\" FROM information_schema.\"Tables\""), None);
        assert_eq!(unquote_catalog_names("SELECT 'é \"pg_catalog\".x' FROM t"), None);
    }

    #[test]
    fn a_regnamespace_literal_is_its_oid() {
        assert_eq!(
            rewrite_reg_casts("SELECT 1 FROM c WHERE c.relnamespace IN ('public'::regnamespace)"),
            "SELECT 1 FROM c WHERE c.relnamespace IN (2200)"
        );
        assert_eq!(rewrite_reg_casts("SELECT 'pg_catalog'::regnamespace"), "SELECT 11");
        assert_eq!(rewrite_reg_casts("SELECT 'nowhere'::regnamespace"), "SELECT 'nowhere'::regnamespace");
        assert!(rewrite_reg_casts("SELECT c.relnamespace::regnamespace FROM c").contains("CASE c.relnamespace WHEN 11"));
    }

    #[test]
    fn only_a_statement_naming_a_view_is_recognised() {
        assert!(names_relation("SELECT * FROM pg_class", "pg_class"));
        assert!(names_relation(
            "SELECT * FROM pg_catalog.pg_class c",
            "pg_class"
        ));
        // A longer name that merely contains it is a different relation.
        assert!(!names_relation("SELECT * FROM pg_classroom", "pg_class"));
        assert!(!names_relation("SELECT * FROM my_pg_class", "pg_class"));
        assert!(!names_relation("SELECT * FROM users", "pg_class"));
    }

    #[test]
    fn a_reference_is_repointed_qualifier_and_all() {
        let out = replace_relation(
            "SELECT c.relname FROM pg_catalog.pg_class c WHERE c.relname = 'pg_class'",
            "pg_class",
            "__cat_1",
        );
        assert!(
            out.starts_with("SELECT c.relname FROM __cat_1 c"),
            "{}",
            out
        );
        // The string literal is data, not a relation, so it stays as written.
        assert!(out.ends_with("'pg_class'"), "{}", out);
    }

    /// psql 16's `\d t` reads. Catches a trigger or a policy that turns the
    /// whole `\d` into an error, or is left out of it.
    #[test]
    fn the_parts_of_psqls_details_with_no_counterpart_are_written_out() {
        let triggers = "SELECT t.tgname, pg_get_triggerdef(t.oid, true), t.tgenabled, t.tgisinternal,\n  \
             CASE WHEN t.tgparentid != 0 THEN\n    (SELECT u.tgrelid::regclass FROM pg_trigger AS u, \
             pg_partition_ancestors(t.tgparentid) WITH ORDINALITY AS a(relid, depth)\n     WHERE u.tgname = t.tgname \
             AND u.tgrelid = a.relid AND u.tgparentid = 0 ORDER BY a.depth LIMIT 1)\n  END AS parent\nFROM pg_trigger t\n\
             WHERE t.tgrelid = '5' AND (NOT t.tgisinternal OR (t.tgisinternal AND t.tgenabled = 'D') \n    \
             OR EXISTS (SELECT 1 FROM pg_catalog.pg_depend WHERE objid = t.oid \n        \
             AND refclassid = 'pg_catalog.pg_trigger'::regclass))\nORDER BY 1";
        assert_eq!(
            psql_details(triggers).as_deref(),
            Some(
                "SELECT t.tgname, pg_get_triggerdef(t.oid, true), t.tgenabled, t.tgisinternal,\n  NULL AS parent\n\
                 FROM pg_trigger t\nWHERE t.tgrelid = '5' AND (NOT t.tgisinternal OR (t.tgisinternal AND t.tgenabled = 'D'))\n\
                 ORDER BY 1"
            )
        );
        assert_eq!(
            psql_details(
                "SELECT t.tgname, __regclass_name(CASE WHEN t.tgparentid != 0 THEN (SELECT u.tgrelid::regclass FROM pg_trigger AS u) \
                 END) AS parent FROM pg_trigger t"
            )
            .as_deref(),
            Some("SELECT t.tgname, NULL AS parent FROM pg_trigger t")
        );
        assert_eq!(psql_details("SELECT tgname FROM pg_trigger"), None);
        assert!(empty_answer("SELECT array(SELECT 1) FROM pg_trigger t", &[]).is_some());
        assert_eq!(empty_answer("SELECT array(SELECT 1) FROM pg_trigger t", &["pg_trigger"]), None);
    }

    /// Catches `xmin` built for a relation that has its own, and a value
    /// under the wrong name.
    #[test]
    fn a_named_system_column_is_added_to_every_row() {
        let system = SystemColumns::named_in(&words_of("SELECT oid, xmin, tableoid FROM pg_class"));
        let mut create = "CREATE TABLE x (oid BIGINT)".to_string();
        let mut inserts = vec!["INSERT INTO x (oid) VALUES (5)".to_string()];
        with_system_columns("pg_class", system, &mut create, &mut inserts);
        assert_eq!(create, "CREATE TABLE x (oid BIGINT, xmin BIGINT, tableoid BIGINT)");
        assert_eq!(inserts, ["INSERT INTO x (oid, xmin, tableoid) VALUES (5, 1, 1259)"]);
        let mut create = "CREATE TABLE x (xmin BIGINT)".to_string();
        with_system_columns("pg_replication_slots", SystemColumns { xmin: true, tableoid: false }, &mut create, &mut []);
        assert_eq!(create, "CREATE TABLE x (xmin BIGINT)");
    }

    /// The `VALUES` is a `SELECT` by the time the casts are read
    /// (`set_branches::values_as_selects`): `psql`'s `\d t` needs both.
    #[test]
    fn the_ancestors_of_a_table_are_the_table_in_either_spelling() {
        let psql = "SELECT 1 FROM c WHERE confrelid IN (SELECT pg_partition_ancestors('16384')\n                      UNION ALL VALUES ('16384'::regclass)) AND contype = 'f'";
        let read = crate::core::rql::set_branches::values_as_selects(psql).unwrap();
        for sql in [psql, &read] {
            let out = rewrite_reg_casts(sql);
            assert!(out.contains("confrelid IN (") && out.contains("16384"), "{out}");
            assert!(!out.contains("pg_partition_ancestors") && !out.contains("SELECT 16384"), "{out}");
        }
    }

    /// Catches the label `__regclass_name` a client reading by name misses.
    #[test]
    fn a_regclass_item_keeps_its_columns_name() {
        let r = |sql: &str| rewrite_reg_casts(sql);
        for of in ["VALUES (7)", "SELECT 7 AS column1"] {
            let asked = format!("SELECT 1 FROM c WHERE confrelid IN (SELECT pg_partition_ancestors('7')\n  UNION ALL {of}) AND contype = 'f'");
            assert_eq!(r(&asked), "SELECT 1 FROM c WHERE confrelid IN (7) AND contype = 'f'");
        }
        assert_eq!(r("SELECT oid::regclass FROM pg_class"), "SELECT __regclass_name(oid) AS oid FROM pg_class");
        assert_eq!(r("SELECT c.oid::regclass::text, 1 FROM pg_class c"), "SELECT __regclass_name(c.oid) AS oid, 1 FROM pg_class c");
        assert_eq!(r("SELECT oid::regclass AS t FROM pg_class"), "SELECT __regclass_name(oid) AS t FROM pg_class");
        assert_eq!(r("SELECT oid::regclass::oid AS t FROM pg_class"), "SELECT oid AS t FROM pg_class");
        assert_eq!(r("SELECT oid::regclass::bigint AS t FROM pg_class"), "SELECT oid::bigint AS t FROM pg_class");
        assert_eq!(r("SELECT a.\"attrelid\"::regclass::oid AS t FROM pg_attribute a"), "SELECT a.\"attrelid\" AS t FROM pg_attribute a");
        assert_eq!(r("SELECT 1 FROM pg_class WHERE relname::regclass::oid = 1"), "SELECT 1 FROM pg_class WHERE relname::oid = 1");
        assert_eq!(r("SELECT 1 FROM c WHERE oid::regclass = 'a'"), "SELECT 1 FROM c WHERE __regclass_name(oid) = 'a'");
    }

    #[test]
    fn a_name_that_merely_contains_the_view_is_left_alone() {
        let out = replace_relation("SELECT * FROM pg_classroom", "pg_class", "__cat_1");
        assert_eq!(out, "SELECT * FROM pg_classroom");
    }

    #[test]
    fn a_size_call_becomes_a_column_reference() {
        // The size is read when pg_class is built, where the storage layer is
        // reachable; the row evaluator could not answer the function.
        assert_eq!(
            rewrite_size_calls("SELECT pg_total_relation_size(c.oid) FROM pg_class c"),
            "SELECT c.relsize FROM pg_class c"
        );
        assert_eq!(
            rewrite_size_calls("SELECT SUM(pg_relation_size(x.oid)) FROM pg_class x"),
            "SELECT SUM(x.relsize) FROM pg_class x"
        );
    }

    #[test]
    fn a_size_call_on_something_else_is_left_to_fail() {
        // Answering it would mean reporting a size for a relation nobody named.
        let sql = "SELECT pg_total_relation_size('users') FROM pg_class c";
        assert_eq!(rewrite_size_calls(sql), sql);
    }

    #[test]
    fn an_oid_is_stable_and_in_range() {
        // A client may decode `oid` as a 32-bit unsigned value, and a join
        // across two statements needs the same answer both times.
        assert_eq!(oid_of("users"), oid_of("users"));
        assert_ne!(oid_of("users"), oid_of("orders"));
        for name in [
            "users",
            "orders",
            "a",
            "",
            "user_table_row_archive_manifest",
        ] {
            let oid = oid_of(name);
            assert!(oid > 0 && oid < u32::MAX as i64, "{} -> {}", name, oid);
        }
    }

    #[test]
    fn the_engines_own_tables_are_not_user_tables() {
        assert!(is_internal("__cte_x_0_ab"));
        assert!(is_internal("__json_users_doc_1234"));
        for own in ["__rdb_views", "__rdb_tmp_tds_1_2_t", "__cat_tables_1f", "__txd_3_1", "rdb_roles"] {
            assert!(is_internal(own), "{own}");
        }
        assert!(!is_internal("users") && !is_internal("__users"));
    }

    #[test]
    fn every_listed_view_is_recognised_with_or_without_a_qualifier() {
        for view in all_views() {
            // A qualifier-only view is deliberately *not* recognised bare:
            // `columns` is a keyword in `SHOW COLUMNS FROM t` and an ordinary
            // table name besides. See `QUALIFIED_ONLY`.
            assert_eq!(is_catalog_view(view), !needs_qualifier(view), "{}", view);
            assert!(is_catalog_view(&format!("pg_catalog.{}", view)), "{}", view);
            assert_eq!(
                is_catalog_view(&format!("\"{}\"", view)),
                !needs_qualifier(view),
                "{}",
                view
            );
        }
        assert!(!is_catalog_view("users"));
    }

    /// `may_name_a_view` relies on every view being `pg_…` or matched only
    /// under a qualifier. A view added outside that would be skipped by it.
    #[test]
    fn every_view_is_one_the_cheap_guard_can_see() {
        for view in all_views() {
            assert!(view.starts_with("pg_") || needs_qualifier(view), "{view}");
            assert!(may_name_a_view(&format!("SELECT * FROM {}", if needs_qualifier(view) { format!("information_schema.{view}") } else { view.to_uppercase() })));
        }
        assert!(!may_name_a_view("UPDATE acc SET balance = 70 WHERE id = 10"));
        assert!(may_name_a_view("SELECT * FROM PG_CATALOG.tables"));
    }
}

#[cfg(test)]
mod batching_tests {
    use super::batch_inserts;

    #[test]
    fn statements_sharing_a_target_become_one() {
        let inserts = vec![
            "INSERT INTO t (a, b) VALUES (1, 'x')".to_string(),
            "INSERT INTO t (a, b) VALUES (2, 'y')".to_string(),
            "INSERT INTO t (a, b) VALUES (3, 'z')".to_string(),
        ];
        let out = batch_inserts(&inserts, 200);
        assert_eq!(
            out,
            vec!["INSERT INTO t (a, b) VALUES (1, 'x'), (2, 'y'), (3, 'z')"]
        );
    }

    #[test]
    fn a_batch_is_capped() {
        let inserts: Vec<String> = (0..5)
            .map(|i| format!("INSERT INTO t (a) VALUES ({})", i))
            .collect();
        assert_eq!(batch_inserts(&inserts, 2).len(), 3);
    }

    #[test]
    fn different_targets_are_not_merged() {
        let inserts = vec![
            "INSERT INTO a (x) VALUES (1)".to_string(),
            "INSERT INTO b (x) VALUES (2)".to_string(),
        ];
        assert_eq!(batch_inserts(&inserts, 200).len(), 2);
    }

    #[test]
    fn a_statement_of_another_shape_passes_through() {
        // A builder that emits something without a `VALUES` must still run.
        let inserts = vec!["INSERT INTO t SELECT * FROM other".to_string()];
        assert_eq!(batch_inserts(&inserts, 200), inserts);
    }

    #[test]
    fn nothing_in_nothing_out() {
        assert!(batch_inserts(&[], 200).is_empty());
    }
}

#[cfg(test)]
mod qualified_only_tests {
    use super::*;

    #[test]
    fn a_bare_columns_is_not_the_catalogue_relation() {
        // `SHOW COLUMNS FROM t` is the case that broke: the keyword was
        // rewritten to the temporary table's name, so the statement returned
        // one empty column and every client asking a table for its columns was
        // told it had none.
        assert!(!names_relation(
            "SHOW COLUMNS FROM \"rdb_roles\"",
            "columns"
        ));
        assert!(!names_relation("SELECT * FROM columns", "columns"));
        assert!(!is_catalog_view("columns"));
    }

    #[test]
    fn a_qualified_columns_still_is() {
        assert!(names_relation(
            "SELECT 1 FROM information_schema.columns WHERE table_name = 't'",
            "columns"
        ));
        assert!(is_catalog_view("information_schema.columns"));
    }

    #[test]
    fn the_keyword_survives_the_rewrite() {
        let sql = "SHOW COLUMNS FROM \"rdb_roles\"";
        assert_eq!(replace_relation(sql, "columns", "__cat_columns_1"), sql);
    }

    #[test]
    fn constraint_key_positions_become_columns() {
        let sql = "SELECT pos.n AS KEY_SEQ FROM pg_catalog.pg_attribute pka, pg_catalog.pg_constraint con, \
                   pg_catalog.generate_series(1, 32) pos(n) WHERE pka.attnum = con.confkey[pos.n] \
                   AND con.conkey[pos.n] = 2 AND (con.contype = 'f' OR con.contype = 'F') ORDER BY pos.n";
        assert_eq!(
            super::constraint_key_positions(sql).as_deref(),
            Some(
                "SELECT pos.n AS KEY_SEQ FROM pg_catalog.pg_attribute pka, pg_catalog.pg_constraint con, \
                 pg_rdb_constraint_keys pos WHERE pos.conoid = con.oid AND pos.n <= 32 AND pka.attnum = pos.confkey \
                 AND pos.conkey = 2 AND (con.contype = 'f' OR con.contype = 'F') ORDER BY pos.n"
            )
        );
        // Left as written: a subscript outside an equality, a top-level OR,
        // a subscript of something that is not the constraint.
        for sql in [
            "SELECT con.conkey[pos.n] FROM pg_constraint con, generate_series(1, 32) pos(n) WHERE con.conkey[pos.n] > 0",
            "SELECT 1 FROM pg_constraint con, generate_series(1, 32) pos(n) WHERE a = con.conkey[pos.n] OR b = 1",
            "SELECT 1 FROM pg_index i, generate_series(1, 32) pos(n) WHERE a = i.indkey[pos.n]",
            "SELECT 1 FROM pg_constraint con, generate_series(0, 32) pos(n) WHERE a = con.conkey[pos.n]",
        ] {
            assert_eq!(super::constraint_key_positions(sql), None, "{sql}");
        }
    }
}

/// `pg_replication_slots`: this database's logical slots, positions as
/// `pg_lsn` prints them (`X/Y`: Debezium parses them so).
fn slot_rows(temp: &str, database: &Arc<Database>) -> Vec<String> {
    #[cfg(feature = "logical_replication")]
    {
        crate::core::cdc::slots()
            .into_iter()
            .filter(|s| s.database == database.name)
            .map(|s| {
                format!(
                    "INSERT INTO {temp} (slot_name, plugin, slot_type, datoid, database, temporary, active, \
                     restart_lsn, confirmed_flush_lsn) VALUES ('{}', '{}', 'logical', {}, '{}', {}, {}, '{}', '{}')",
                    escape(&s.name),
                    escape(&s.plugin),
                    oid_of(&s.database),
                    escape(&s.database),
                    if s.temporary { "TRUE" } else { "FALSE" },
                    if s.active { "TRUE" } else { "FALSE" },
                    // `confirmed` is the first position not yet confirmed;
                    // the last transaction the consumer has is below it.
                    // PostgreSQL's `restart_lsn` trails the confirmed one,
                    // and Debezium takes an offset (its last commit's
                    // position) above `restart_lsn` for one the server no
                    // longer has: a fresh snapshot under `when_needed`.
                    crate::core::cdc::lsn_text(s.confirmed.saturating_sub(1)),
                    crate::core::cdc::lsn_text(s.confirmed)
                )
            })
            .collect()
    }
    #[cfg(not(feature = "logical_replication"))]
    {
        let _ = (temp, database);
        Vec::new()
    }
}
