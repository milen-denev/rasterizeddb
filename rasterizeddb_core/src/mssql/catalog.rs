//! What the SQL Server catalogue shows beyond tables (`translate`'s own
//! `catalog_view_stored`): the session's findings a view is filled from
//! ([`Extras`]: views, roles, sessions, comments), the views of features the
//! engine does not have, which are empty with their columns' types, and the
//! statements the `sp_` help procedures are.
//!
//! A name, a definition, a session or a setting is shown to a plain role as
//! SQL Server shows it: an object it holds a permission on, a definition of
//! its own objects, its own session. The session fills [`Extras`] with what
//! its login may see and nothing else (`conn::Session::read_extras`).

use std::collections::HashSet;

use crate::sqlcompat::{ident_sql, kw};

use super::lex;
use super::translate::{TsqlError, object_id, sql_str};

/// A view of the database.
#[derive(Clone, Debug, Default)]
pub(crate) struct ViewInfo {
    /// The engine's name.
    pub(crate) name: String,
    /// Its columns: name, engine type and type modifier. The types are read
    /// only for a statement that asks for columns (else text's).
    pub(crate) columns: Vec<(String, u32, i32)>,
    /// `CREATE VIEW …`; `None` for a role that may not read it.
    pub(crate) definition: Option<String>,
}

#[derive(Clone, Debug, Default)]
pub(crate) struct RoleInfo {
    pub(crate) name: String,
    pub(crate) login: bool,
    pub(crate) superuser: bool,
}

/// A permission on a table or view, in the engine's words.
#[derive(Clone, Debug)]
pub(crate) struct Permission {
    pub(crate) relation: String,
    pub(crate) grantee: String,
    pub(crate) grantor: String,
    pub(crate) privilege: String,
    pub(crate) grantable: bool,
}

#[derive(Clone, Debug, Default)]
pub(crate) struct SessionInfo {
    pub(crate) id: i64,
    pub(crate) login: String,
    pub(crate) database: String,
    pub(crate) program: String,
    pub(crate) host: Option<String>,
    pub(crate) address: Option<String>,
    pub(crate) port: Option<u16>,
    pub(crate) running: bool,
    pub(crate) in_transaction: bool,
    pub(crate) command: String,
    /// `YYYY-MM-DD HH:MM:SS.mmm`, UTC.
    pub(crate) started: String,
    pub(crate) request_started: Option<String>,
}

/// What a statement over the catalogue reads besides the tables. Each part
/// is read only for a statement that names what it fills.
#[derive(Clone, Debug, Default)]
pub(crate) struct Extras {
    pub(crate) views: Vec<ViewInfo>,
    pub(crate) roles: Vec<RoleInfo>,
    /// (role, member)
    pub(crate) members: Vec<(String, String)>,
    pub(crate) permissions: Vec<Permission>,
    pub(crate) sessions: Vec<SessionInfo>,
    /// (table, column, comment)
    pub(crate) comments: Vec<(String, Option<String>, String)>,
    /// The engine's row estimate by table.
    pub(crate) rows: Vec<(String, i64)>,
    /// A sequence's start and increment, by its name.
    pub(crate) sequences: Vec<(String, i64, i64)>,
    /// The tables whose CHECK constraints the role may see; `None`: all.
    pub(crate) visible: Option<HashSet<String>>,
    /// The tables whose definitions it may read; `None`: all.
    pub(crate) defined: Option<HashSet<String>>,
    pub(crate) superuser: bool,
}

impl Extras {
    pub(crate) fn sees(&self, table: &str) -> bool {
        self.visible.as_ref().is_none_or(|v| v.contains(table))
    }

    pub(crate) fn defines(&self, table: &str) -> bool {
        self.defined.as_ref().is_none_or(|v| v.contains(table))
    }
}

/// A column every row of a view holds alike, being about something the
/// engine does not have or does one way: name, type, value (`""`: NULL).
pub(crate) type Constant = (&'static str, &'static str, &'static str);

const NO: &str = "false";
const YES: &str = "true";

/// The constant columns of `view`, after the ones `translate` builds.
pub(crate) fn constants(view: &str) -> &'static [Constant] {
    match view {
        "tables" => &[
            ("filestream_data_space_id", "integer", ""),
            ("lob_data_space_id", "integer", "0"),
            ("is_published", "boolean", NO),
            ("is_schema_published", "boolean", NO),
            ("lock_on_bulk_load", "boolean", NO),
            ("uses_ansi_nulls", "boolean", YES),
            ("is_replicated", "boolean", NO),
            ("has_replication_filter", "boolean", NO),
            ("is_merge_published", "boolean", NO),
            ("is_sync_tran_subscribed", "boolean", NO),
            ("has_unchecked_assembly_data", "boolean", NO),
            ("text_in_row_limit", "integer", "0"),
            ("large_value_types_out_of_row", "boolean", NO),
            ("is_tracked_by_cdc", "boolean", NO),
            ("lock_escalation", "integer", "0"),
            ("lock_escalation_desc", "text", "'TABLE'"),
            ("is_filetable", "boolean", NO),
            ("is_memory_optimized", "boolean", NO),
            ("durability", "integer", "0"),
            ("durability_desc", "text", "'SCHEMA_AND_DATA'"),
            ("temporal_type", "integer", "0"),
            ("temporal_type_desc", "text", "'NON_TEMPORAL_TABLE'"),
            ("history_table_id", "integer", ""),
            ("is_remote_data_archive_enabled", "boolean", NO),
            ("is_external", "boolean", NO),
            ("history_retention_period", "integer", ""),
            ("history_retention_period_unit", "integer", ""),
            ("history_retention_period_unit_desc", "text", ""),
            ("is_node", "boolean", NO),
            ("is_edge", "boolean", NO),
            ("data_retention_period", "integer", "-1"),
            ("data_retention_period_unit", "integer", "-1"),
            ("data_retention_period_unit_desc", "text", "'INFINITE'"),
            ("ledger_type", "integer", "0"),
            ("ledger_type_desc", "text", "'NON_LEDGER_TABLE'"),
            ("ledger_view_id", "integer", ""),
            ("is_dropped_ledger_table", "boolean", NO),
        ],
        "objects" | "all_objects" => &[("is_published", "boolean", NO), ("is_schema_published", "boolean", NO)],
        "procedures" => &[
            ("is_published", "boolean", NO),
            ("is_schema_published", "boolean", NO),
            ("is_auto_executed", "boolean", NO),
            ("is_execution_replicated", "boolean", NO),
            ("is_repl_serializable_only", "boolean", NO),
            ("skips_repl_constraints", "boolean", NO),
        ],
        "views" | "all_views" => &[
            ("is_published", "boolean", NO),
            ("is_schema_published", "boolean", NO),
            ("is_replicated", "boolean", NO),
            ("has_replication_filter", "boolean", NO),
            ("has_opaque_metadata", "boolean", NO),
            ("has_unchecked_assembly_data", "boolean", NO),
            ("with_check_option", "boolean", NO),
            ("is_date_correlation_view", "boolean", NO),
            ("is_tracked_by_cdc", "boolean", NO),
            ("has_snapshot", "boolean", NO),
            ("ledger_view_type", "integer", "0"),
            ("ledger_view_type_desc", "text", "'NON_LEDGER_VIEW'"),
            ("is_dropped_ledger_view", "boolean", NO),
        ],
        "sql_modules" | "all_sql_modules" | "system_sql_modules" => &[
            ("uses_database_collation", "boolean", NO),
            ("is_recompiled", "boolean", NO),
            ("null_on_null_input", "boolean", NO),
            ("execute_as_principal_id", "integer", ""),
            ("uses_native_compilation", "boolean", NO),
            ("inline_type", "boolean", NO),
            ("is_inlineable", "boolean", NO),
        ],
        "columns" | "all_columns" => &[
            ("encryption_type_desc", "text", ""),
            ("encryption_algorithm_name", "text", ""),
            ("column_encryption_key_id", "integer", ""),
            ("column_encryption_key_database_name", "text", ""),
            ("graph_type", "integer", ""),
            ("graph_type_desc", "text", ""),
            ("is_data_deletion_filter_column", "boolean", NO),
            ("ledger_view_column_type", "integer", ""),
            ("ledger_view_column_type_desc", "text", ""),
        ],
        "indexes" => &[
            ("data_space_id", "integer", "1"),
            ("ignore_dup_key", "boolean", NO),
            ("fill_factor", "integer", "0"),
            ("is_padded", "boolean", NO),
            ("is_disabled", "boolean", NO),
            ("is_hypothetical", "boolean", NO),
            ("is_ignored_in_optimization", "boolean", NO),
            ("allow_row_locks", "boolean", YES),
            ("allow_page_locks", "boolean", YES),
            ("compression_delay", "integer", ""),
            ("suppress_dup_key_messages", "boolean", NO),
            ("auto_created", "boolean", NO),
            ("optimize_for_sequential_key", "boolean", NO),
        ],
        "index_columns" => &[("column_store_order_ordinal", "integer", "0")],
        "foreign_keys" => &[
            ("principal_id", "integer", ""),
            ("create_date", "timestamp", "localtimestamp"),
            ("modify_date", "timestamp", "localtimestamp"),
            ("is_ms_shipped", "boolean", NO),
            ("is_not_for_replication", "boolean", NO),
        ],
        "key_constraints" => &[
            ("principal_id", "integer", ""),
            ("create_date", "timestamp", "localtimestamp"),
            ("modify_date", "timestamp", "localtimestamp"),
            ("is_ms_shipped", "boolean", NO),
            ("is_enforced", "boolean", YES),
        ],
        "default_constraints" | "check_constraints" => &[
            ("principal_id", "integer", ""),
            ("create_date", "timestamp", "localtimestamp"),
            ("modify_date", "timestamp", "localtimestamp"),
            ("is_ms_shipped", "boolean", NO),
        ],
        "databases" => &[
            ("create_date", "timestamp", ""),
            ("source_database_id", "integer", ""),
            ("owner_sid", "bytea", "'\\x01'::bytea"),
            ("user_access", "integer", "0"),
            ("recovery_model", "integer", "1"),
            ("is_auto_shrink_on", "boolean", NO),
            ("is_in_standby", "boolean", NO),
            ("is_cleanly_shutdown", "boolean", NO),
            ("is_supplemental_logging_enabled", "boolean", NO),
            ("page_verify_option", "integer", "2"),
            ("page_verify_option_desc", "text", "'CHECKSUM'"),
            ("is_auto_create_stats_on", "boolean", YES),
            ("is_auto_create_stats_incremental_on", "boolean", NO),
            ("is_auto_update_stats_on", "boolean", YES),
            ("is_auto_update_stats_async_on", "boolean", NO),
            ("is_ansi_null_default_on", "boolean", NO),
            ("is_ansi_nulls_on", "boolean", NO),
            ("is_ansi_padding_on", "boolean", NO),
            ("is_ansi_warnings_on", "boolean", NO),
            ("is_arithabort_on", "boolean", NO),
            ("is_concat_null_yields_null_on", "boolean", NO),
            ("is_numeric_roundabort_on", "boolean", NO),
            ("is_quoted_identifier_on", "boolean", NO),
            ("is_recursive_triggers_on", "boolean", NO),
            ("is_cursor_close_on_commit_on", "boolean", NO),
            ("is_local_cursor_default", "boolean", NO),
            ("is_fulltext_enabled", "boolean", YES),
            ("is_trustworthy_on", "boolean", NO),
            ("is_db_chaining_on", "boolean", NO),
            ("is_parameterization_forced", "boolean", NO),
            ("is_master_key_encrypted_by_server", "boolean", NO),
            ("is_query_store_on", "boolean", NO),
            ("is_published", "boolean", NO),
            ("is_subscribed", "boolean", NO),
            ("is_merge_published", "boolean", NO),
            ("is_distributor", "boolean", NO),
            ("is_sync_with_backup", "boolean", NO),
            ("service_broker_guid", "uuid", ""),
            ("is_broker_enabled", "boolean", NO),
            ("log_reuse_wait", "integer", "0"),
            ("log_reuse_wait_desc", "text", "'NOTHING'"),
            ("is_date_correlation_on", "boolean", NO),
            ("is_cdc_enabled", "boolean", NO),
            ("is_encrypted", "boolean", ""),
            ("is_honor_broker_priority_on", "boolean", NO),
            ("replica_id", "uuid", ""),
            ("group_database_id", "uuid", ""),
            ("resource_pool_id", "integer", ""),
            ("default_language_lcid", "integer", ""),
            ("default_language_name", "text", ""),
            ("default_fulltext_language_lcid", "integer", ""),
            ("default_fulltext_language_name", "text", ""),
            ("is_nested_triggers_on", "boolean", ""),
            ("is_transform_noise_words_on", "boolean", ""),
            ("two_digit_year_cutoff", "integer", ""),
            ("containment_desc", "text", "'NONE'"),
            ("target_recovery_time_in_seconds", "integer", "0"),
            ("delayed_durability", "integer", "0"),
            ("is_memory_optimized_elevate_to_snapshot_on", "boolean", NO),
            ("is_federation_member", "boolean", NO),
            ("is_remote_data_archive_enabled", "boolean", NO),
            ("is_mixed_page_allocation_on", "boolean", NO),
            ("is_temporal_history_retention_enabled", "boolean", NO),
            ("catalog_collation_type", "integer", "0"),
            ("catalog_collation_type_desc", "text", "'DATABASE_DEFAULT'"),
            ("physical_database_name", "text", ""),
            ("is_result_set_caching_on", "boolean", NO),
            ("is_accelerated_database_recovery_on", "boolean", NO),
            ("is_tempdb_spill_to_remote_store", "boolean", NO),
            ("is_stale_page_detection_on", "boolean", NO),
            ("is_memory_optimized_enabled", "boolean", NO),
            ("is_data_retention_enabled", "boolean", NO),
            ("is_ledger_on", "boolean", NO),
            ("is_change_feed_enabled", "boolean", NO),
        ],
        _ => &[],
    }
}

/// `rows` and `fallback` (the view with no rows) with `extra`'s columns, and
/// all the columns' names.
pub(crate) fn with_constants<'c>(
    rows: Vec<String>,
    cols: &[&'c str],
    fallback: String,
    extra: &[Constant],
) -> (Vec<String>, Vec<&'c str>, String) {
    if extra.is_empty() {
        return (rows, cols.to_vec(), fallback);
    }
    let null = |ty: &str| format!("CAST(NULL AS {ty})");
    let tail: String = extra
        .iter()
        .map(|(_, ty, value)| format!(", {}", if value.is_empty() { null(ty) } else { value.to_string() }))
        .collect();
    let rows = rows
        .into_iter()
        .map(|mut r| {
            r.truncate(r.len() - 1);
            r.push_str(&tail);
            r.push(')');
            r
        })
        .collect();
    let mut names: Vec<&'c str> = cols.to_vec();
    names.extend(extra.iter().map(|(n, ..)| *n));
    let empty: String = extra.iter().map(|(n, ty, _)| format!(", {} AS {}", null(ty), ident_sql(n))).collect();
    let fallback = match fallback.strip_suffix(" WHERE 1 = 0)") {
        Some(head) => format!("{head}{empty} WHERE 1 = 0)"),
        None => fallback,
    };
    (rows, names, fallback)
}

/// The type of a column of an empty view, by its name (`name:type` says
/// another).
fn column_type(column: &str) -> &'static str {
    let c = column;
    if ["is_", "has_", "uses_", "auto_", "allow_"].iter().any(|p| c.starts_with(p)) {
        "boolean"
    } else if c.ends_with("_desc") || c.ends_with("name") {
        "text"
    } else if c.ends_with("_date") || c.ends_with("_time") {
        "timestamp"
    } else if c.ends_with("_guid") {
        "uuid"
    } else if c.ends_with("sid") {
        "bytea"
    } else if ["_id", "_ordinal", "_type", "_number", "_count", "_unit", "_period", "_option", "_grid", "_object"].iter().any(|s| c.ends_with(s)) {
        "integer"
    } else {
        "text"
    }
}

/// The view with these columns (`a b:type c`) and no rows.
fn empty_of(columns: &str) -> String {
    let list: Vec<String> = columns
        .split_whitespace()
        .map(|c| {
            let (name, ty) = c.split_once(':').unwrap_or_else(|| (c, column_type(c)));
            format!("CAST(NULL AS {ty}) AS {}", ident_sql(name))
        })
        .collect();
    format!("(SELECT {} WHERE 1 = 0)", list.join(", "))
}

/// The `sys` views of what the engine does not have: no rows, their columns
/// typed. `None`: no such view here.
pub(crate) fn empty_view(view: &str) -> Option<String> {
    const OBJECT: &str = "name object_id principal_id schema_id parent_object_id type type_desc create_date modify_date is_ms_shipped is_published is_schema_published";
    let columns = match view {
        "synonyms" => return Some(empty_of(&format!("{OBJECT} base_object_name"))),
        "sequences" => {
            return Some(empty_of(&format!(
                "{OBJECT} start_value:bigint increment:bigint minimum_value:bigint maximum_value:bigint is_cycling is_cached cache_size:integer system_type_id user_type_id precision:integer scale:integer current_value:bigint is_exhausted last_used_value:bigint"
            )));
        }
        "triggers" | "server_triggers" => {
            "name object_id parent_class:integer parent_class_desc parent_id type type_desc create_date modify_date is_ms_shipped is_disabled is_not_for_replication is_instead_of_trigger"
        }
        "trigger_events" => "object_id type:integer type_desc is_first is_last event_group_type event_group_type_desc is_trigger_event",
        "table_types" => {
            "name system_type_id user_type_id schema_id principal_id max_length:integer precision:integer scale:integer collation_name is_nullable is_user_defined is_assembly_type default_object_id rule_object_id is_table_type type_table_object_id is_memory_optimized"
        }
        "assemblies" => "name principal_id assembly_id clr_name permission_set:integer permission_set_desc is_visible create_date modify_date is_user_defined",
        "assembly_types" => "name system_type_id user_type_id schema_id principal_id max_length:integer precision:integer scale:integer collation_name is_nullable is_user_defined is_assembly_type default_object_id rule_object_id assembly_id assembly_class is_binary_ordered is_fixed_length prog_id:text assembly_qualified_name is_table_type",
        "assembly_modules" => "object_id assembly_id assembly_class assembly_method null_on_null_input:boolean execute_as_principal_id",
        "assembly_references" => "assembly_id referenced_assembly_id",
        "asymmetric_keys" | "certificates" => "name principal_id certificate_id asymmetric_key_id pvt_key_encryption_type:text pvt_key_encryption_type_desc sid string_sid:text subject issuer_name start_date expiry_date thumbprint:bytea",
        "symmetric_keys" => "name principal_id symmetric_key_id key_length:integer key_algorithm:text algorithm_desc create_date modify_date key_guid",
        "backup_devices" => "name type:integer type_desc physical_name",
        "allocation_units" => "allocation_unit_id:bigint type:integer type_desc container_id:bigint data_space_id total_pages:bigint used_pages:bigint data_pages:bigint",
        "change_tracking_databases" => "database_id is_auto_cleanup_on retention_period retention_period_units:integer retention_period_units_desc max_cleanup_version:bigint",
        "change_tracking_tables" => "object_id is_track_columns_updated_on begin_version:bigint cleanup_version:bigint min_valid_version:bigint",
        "column_encryption_keys" | "column_master_keys" => "name column_encryption_key_id column_master_key_id create_date modify_date key_store_provider_name key_path allow_enclave_computations",
        "conversation_priorities" => "name priority_id service_contract_id local_service_id remote_service_name priority:integer",
        "credentials" | "database_scoped_credentials" => "credential_id name credential_identity create_date modify_date target_type:text target_id",
        "database_filestream_options" => "database_id non_transacted_access:integer non_transacted_access_desc directory_name",
        "database_mirroring" => "database_id mirroring_guid mirroring_state:integer mirroring_state_desc mirroring_role:integer mirroring_role_desc mirroring_partner_name mirroring_witness_name mirroring_safety_level:integer",
        "database_query_store_options" => {
            "desired_state:integer desired_state_desc actual_state:integer actual_state_desc readonly_reason:integer current_storage_size_mb:bigint flush_interval_seconds:bigint interval_length_minutes:bigint max_storage_size_mb:bigint stale_query_threshold_days:bigint max_plans_per_query:bigint query_capture_mode:integer query_capture_mode_desc size_based_cleanup_mode:integer size_based_cleanup_mode_desc wait_stats_capture_mode:integer wait_stats_capture_mode_desc capture_policy_execution_count capture_policy_total_compile_cpu_time_ms:bigint capture_policy_total_execution_cpu_time_ms:bigint capture_policy_stale_threshold_hours:integer"
        }
        "database_recovery_status" => "database_id database_guid family_guid last_log_backup_lsn:numeric recovery_fork_guid first_recovery_fork_guid fork_point_lsn:numeric",
        "database_scoped_configurations" => "configuration_id name value value_for_secondary is_value_default",
        "destination_data_spaces" => "partition_scheme_id destination_id data_space_id",
        "dm_database_encryption_keys" => "database_id encryption_state:integer create_date regenerate_date modify_date set_date opened_date key_algorithm:text key_length:integer encryptor_thumbprint:bytea encryptor_type:text percent_complete:real encryption_state_desc encryption_scan_state:integer",
        "dm_db_xtp_table_memory_stats" => "object_id memory_allocated_for_table_kb:bigint memory_used_by_table_kb:bigint memory_allocated_for_indexes_kb:bigint memory_used_by_indexes_kb:bigint",
        "dm_hadr_cluster" => "cluster_name quorum_type quorum_type_desc quorum_state:integer quorum_state_desc",
        "dm_hadr_database_replica_states" => "database_id group_id:uuid replica_id:uuid group_database_id:uuid is_local is_primary_replica synchronization_state:integer synchronization_state_desc is_suspended database_state:integer database_state_desc",
        "availability_replicas" => "replica_id:uuid group_id:uuid replica_server_name owner_sid endpoint_url availability_mode:integer failover_mode:integer",
        "availability_groups" => "group_id:uuid name resource_id:text resource_group_id:text failure_condition_level:integer",
        "endpoints" => "name endpoint_id principal_id protocol:integer protocol_desc type:integer type_desc state:integer state_desc is_admin_endpoint",
        "extended_procedures" => return Some(empty_of(&format!("{OBJECT} dll_name"))),
        "external_data_sources" => "data_source_id name location type_desc type:integer resource_manager_location credential_id database_name shard_map_name connection_options pushdown",
        "external_file_formats" => "file_format_id name format_type:text field_terminator string_delimiter date_format use_type_default:boolean serde_method row_terminator encoding data_compression",
        "external_tables" => return Some(empty_of(&format!("{OBJECT} location data_source_id file_format_id reject_type:text reject_value:real reject_sample_value:real distribution_type distribution_desc sharding_col_id remote_schema_name remote_object_name"))),
        "filetable_system_defined_objects" => "object_id parent_object_id",
        "filetables" => "object_id is_enabled directory_name filename_collation_id filename_collation_name",
        "fulltext_catalogs" => "fulltext_catalog_id name path is_default is_accent_sensitivity_on data_space_id file_id principal_id is_importing",
        "fulltext_index_columns" => "object_id column_id type_column_id language_id statistical_semantics:integer",
        "fulltext_indexes" => "object_id unique_index_id fulltext_catalog_id is_enabled change_tracking_state:text change_tracking_state_desc has_crawl_completed crawl_type:text crawl_type_desc crawl_start_date crawl_end_date stoplist_id data_space_id property_list_id",
        "fulltext_languages" => "lcid:integer name",
        "fulltext_stoplists" => "stoplist_id name create_date modify_date principal_id",
        "hash_indexes" => "object_id name index_id type:integer type_desc is_unique data_space_id bucket_count auto_created",
        "index_resumable_operations" => "object_id index_id name sql_text last_max_dop_used:integer partition_number state:integer state_desc start_time last_pause_time total_execution_time:integer percent_complete:real page_count:bigint",
        "internal_tables" => return Some(empty_of(&format!("{OBJECT} internal_type internal_type_desc parent_id parent_minor_id lob_data_space_id filestream_data_space_id"))),
        "masked_columns" => "object_id name column_id is_masked masking_function",
        "message_type_xml_schema_collection_usages" => "message_type_id xml_collection_id",
        "numbered_procedures" => "object_id procedure_number definition",
        "partition_functions" => "name function_id type type_desc fanout:integer boundary_value_on_right:boolean is_system create_date modify_date",
        "partition_parameters" => "function_id parameter_id system_type_id max_length:integer precision:integer scale:integer collation_name user_type_id",
        "partition_range_values" => "function_id boundary_id parameter_id value",
        "partition_schemes" => "name data_space_id type type_desc is_default is_system function_id",
        "periods" => "name period_type period_type_desc object_id start_column_id end_column_id",
        "plan_guides" => "plan_guide_id name create_date modify_date is_disabled query_text scope_type scope_type_desc scope_object_id scope_batch parameters hints",
        "registered_search_property_lists" => "property_list_id name create_date modify_date principal_id",
        "registered_search_properties" => "property_list_id property_set_guid property_int_id property_name property_description property_id",
        "remote_service_bindings" => "name remote_service_binding_id principal_id remote_service_name service_contract_id remote_principal_id is_anonymous_on",
        "routes" => "name route_id principal_id remote_service_name broker_instance:text lifetime:timestamp address mirror_address",
        "security_policies" => return Some(empty_of(&format!("{OBJECT} is_enabled is_not_for_replication uses_database_collation is_schema_bound"))),
        "security_predicates" => "object_id security_predicate_id target_object_id predicate_definition predicate_type predicate_type_desc operation:integer operation_desc",
        "selective_xml_index_paths" => "object_id index_id path_id path name path_type path_type_desc xml_component_id xquery_type_description is_xquery_type_inferred xquery_max_length:integer is_xquery_max_length_inferred is_node system_type_id user_type_id max_length:integer precision:integer scale:integer collation_name is_singleton",
        "sensitivity_classifications" => "class:integer class_desc major_id minor_id label label_id:text information_type:text information_type_id:text rank:integer rank_desc",
        "server_audits" | "server_file_audits" => "audit_id name audit_guid create_date modify_date principal_id type type_desc on_failure:integer on_failure_desc is_state_enabled queue_delay:integer predicate",
        "server_audit_specifications" | "database_audit_specifications" => "server_specification_id database_specification_id name create_date modify_date audit_guid is_state_enabled",
        "server_permissions" => "class:integer class_desc major_id minor_id grantee_principal_id grantor_principal_id type permission_name state state_desc",
        "server_resource_stats" => "start_time end_time resource_type:text resource_name sku hardware_generation virtual_core_count avg_cpu_percent:real reserved_storage_mb:bigint storage_space_used_mb:real io_requests:bigint",
        "service_contracts" => "name service_contract_id principal_id",
        "service_message_types" => "name message_type_id principal_id validation:text validation_desc xml_collection_id",
        "service_queues" => return Some(empty_of(&format!("{OBJECT} max_readers:integer activation_procedure execute_as_principal_id is_activation_enabled is_receive_enabled is_enqueue_enabled is_retention_enabled is_poison_message_handling_enabled"))),
        "services" => "name service_id principal_id service_queue_id",
        "spatial_index_tessellations" => "object_id index_id tessellation_scheme bounding_box_xmin:real bounding_box_ymin:real bounding_box_xmax:real bounding_box_ymax:real level_1_grid level_1_grid_desc level_2_grid level_2_grid_desc level_3_grid level_3_grid_desc level_4_grid level_4_grid_desc cells_per_object",
        "spatial_indexes" => "object_id name index_id type:integer type_desc is_unique data_space_id spatial_index_type spatial_index_type_desc tessellation_scheme",
        "sql_dependencies" => "class:integer class_desc object_id column_id referenced_major_id referenced_minor_id is_selected is_updated is_select_all",
        "sql_expression_dependencies" => "referencing_id referencing_minor_id referencing_class:integer referencing_class_desc is_schema_bound_reference referenced_class:integer referenced_class_desc referenced_server_name referenced_database_name referenced_schema_name referenced_entity_name referenced_id referenced_minor_id is_caller_dependent is_ambiguous",
        "xml_indexes" => "object_id name index_id type:integer type_desc is_unique data_space_id ignore_dup_key:boolean is_primary_key is_unique_constraint fill_factor:integer is_padded is_disabled is_hypothetical allow_row_locks allow_page_locks has_filter filter_definition using_xml_index_id secondary_type:text secondary_type_desc xml_index_type xml_index_type_description path_id",
        "xml_schema_collections" => "xml_collection_id schema_id principal_id name create_date modify_date",
        "dm_os_wait_stats" => "wait_type:text waiting_tasks_count:bigint wait_time_ms:bigint max_wait_time_ms:bigint signal_wait_time_ms:bigint",
        "dm_tran_locks" => {
            "resource_type:text resource_subtype:text resource_database_id resource_description resource_associated_entity_id:bigint resource_lock_partition:integer request_mode request_type:text request_status request_reference_count request_lifetime:integer request_session_id request_exec_context_id request_request_id request_owner_type:text request_owner_id:bigint lock_owner_address:bytea"
        }
        _ => return None,
    };
    Some(empty_of(columns))
}

/// The `sys` columns SQL Server keeps in a `tinyint` or a `smallint`, where
/// the views here are built of `integer`s: the session sends them so
/// (`Forward::ticks`).
pub(crate) const NARROW: &[(&str, &str)] = &[
    ("system_type_id", "tinyint"),
    ("precision", "tinyint"),
    ("scale", "tinyint"),
    ("compatibility_level", "tinyint"),
    ("state", "tinyint"),
    ("user_access", "tinyint"),
    ("snapshot_isolation_state", "tinyint"),
    ("recovery_model", "tinyint"),
    ("page_verify_option", "tinyint"),
    ("log_reuse_wait", "tinyint"),
    ("containment", "tinyint"),
    ("type", "tinyint"),
    ("fill_factor", "tinyint"),
    ("key_ordinal", "tinyint"),
    ("partition_ordinal", "tinyint"),
    ("column_store_order_ordinal", "tinyint"),
    ("delete_referential_action", "tinyint"),
    ("update_referential_action", "tinyint"),
    ("generated_always_type", "tinyint"),
    ("lock_escalation", "tinyint"),
    ("durability", "tinyint"),
    ("temporal_type", "tinyint"),
    ("ledger_type", "tinyint"),
    ("data_compression", "tinyint"),
    ("class", "tinyint"),
    ("max_length", "smallint"),
    ("session_id", "smallint"),
    ("blocking_session_id", "smallint"),
    ("spid", "smallint"),
    ("langid", "smallint"),
];

/// The built-in types' names by `system_type_id` / `user_type_id`.
pub(crate) const TYPE_NAMES: &[(i32, &str)] = &[
    (34, "image"),
    (35, "text"),
    (36, "uniqueidentifier"),
    (40, "date"),
    (41, "time"),
    (42, "datetime2"),
    (43, "datetimeoffset"),
    (48, "tinyint"),
    (52, "smallint"),
    (56, "int"),
    (58, "smalldatetime"),
    (59, "real"),
    (60, "money"),
    (61, "datetime"),
    (62, "float"),
    (98, "sql_variant"),
    (99, "ntext"),
    (104, "bit"),
    (106, "decimal"),
    (108, "numeric"),
    (122, "smallmoney"),
    (127, "bigint"),
    (165, "varbinary"),
    (167, "varchar"),
    (173, "binary"),
    (175, "char"),
    (189, "timestamp"),
    (231, "nvarchar"),
    (239, "nchar"),
    (241, "xml"),
    (256, "sysname"),
];

/// An engine type as SQL Server writes it (`nvarchar(40)`, `decimal(9,2)`),
/// for a view's column.
pub(crate) fn type_of_oid(oid: u32, typmod: i32) -> String {
    match oid {
        16 => "bit".into(),
        20 if typmod == crate::core::db_type::U8_TYPMOD => "tinyint".into(),
        20 => "bigint".into(),
        21 => "smallint".into(),
        23 => "int".into(),
        700 => "real".into(),
        701 => "float".into(),
        1700 if typmod >= 4 => {
            let m = typmod - 4;
            format!("decimal({},{})", (m >> 16) & 0xffff, m & 0x7ff)
        }
        1700 => "decimal(38,6)".into(),
        1082 => "date".into(),
        1083 => "time".into(),
        1114 => "datetime2".into(),
        1184 => "datetimeoffset".into(),
        2950 => "uniqueidentifier".into(),
        17 => "varbinary(max)".into(),
        1042 if typmod > 4 => format!("nchar({})", typmod - 4),
        1043 if (5..=4004).contains(&typmod) => format!("nvarchar({})", typmod - 4),
        _ => "nvarchar(max)".into(),
    }
}

/// `precision` and `scale` of a type written as [`type_of_oid`] writes it,
/// as `sys.columns` gives them. `fraction`: the digits of a second a time
/// keeps.
pub(crate) fn precision_and_scale(ty: &str, fraction: i64) -> (i64, i64) {
    let base = ty.split('(').next().unwrap_or(ty);
    // The digits and the point they add: none, no point.
    let digits = |whole: i64| (whole + if fraction > 0 { fraction + 1 } else { 0 }, fraction);
    match base {
        "bit" => (1, 0),
        "tinyint" => (3, 0),
        "smallint" => (5, 0),
        "int" => (10, 0),
        "bigint" => (19, 0),
        "real" => (24, 0),
        "float" => (53, 0),
        "decimal" | "numeric" => {
            let mut parts = ty
                .split_once('(')
                .map(|(_, r)| r.trim_end_matches(')'))
                .unwrap_or("38,0")
                .split(',')
                .map(|p| p.trim().parse::<i64>().unwrap_or(0));
            (parts.next().unwrap_or(38), parts.next().unwrap_or(0))
        }
        "date" => (10, 0),
        "time" => digits(8),
        "datetime2" => digits(19),
        "datetimeoffset" => digits(26),
        "datetime" => (23, 3),
        "smalldatetime" => (16, 0),
        _ => (0, 0),
    }
}

/// The bytes SQL Server keeps a `decimal(p, …)` in.
pub(crate) fn decimal_bytes(precision: i64) -> i64 {
    match precision {
        0..=9 => 5,
        10..=19 => 9,
        20..=28 => 13,
        _ => 17,
    }
}

/// A procedure's name as its CREATE PROCEDURE spelled it; the stored name
/// is folded.
pub(crate) fn routine_shown(name: &str, definition: &str) -> String {
    crate::core::cancel::text_read(definition.len());
    let Ok(tokens) = lex::lex(definition) else { return name.to_string() };
    if !(kw(&tokens, 0, "CREATE") && (kw(&tokens, 1, "PROC") || kw(&tokens, 1, "PROCEDURE"))) {
        return name.to_string();
    }
    let mut i = 2;
    while tokens.get(i + 1).is_some_and(|t| t.is_op(".")) {
        i += 2;
    }
    match tokens.get(i).and_then(|t| t.ident()) {
        Some(shown) if shown.to_lowercase() == name => shown.to_string(),
        _ => name.to_string(),
    }
}

/// A role's id in `sys.database_principals` and `sys.server_principals`.
pub(crate) fn principal_id(name: &str) -> i64 {
    match name.to_lowercase().as_str() {
        "public" => 0,
        "dbo" => 1,
        folded => object_id(&format!("\u{1}principal\u{1}{folded}")),
    }
}

/// The security id of a role: the bytes of its principal id.
fn sid(name: &str) -> String {
    format!("'\\x{:08x}'::bytea", principal_id(name))
}

fn text(v: Option<&str>) -> String {
    v.map(sql_str).unwrap_or_else(|| "CAST(NULL AS text)".into())
}

fn stamp(v: Option<&str>) -> String {
    v.map(|v| format!("CAST({} AS timestamp)", sql_str(v))).unwrap_or_else(|| "CAST(NULL AS timestamp)".into())
}

/// `VALUES` rows as a derived table; `columns` as [`empty_of`] takes them,
/// for no rows.
fn filled(columns: &str, rows: Vec<String>) -> String {
    if rows.is_empty() {
        return empty_of(columns);
    }
    let names: Vec<String> =
        columns.split_whitespace().map(|c| ident_sql(c.split_once(':').map_or(c, |(n, _)| n))).collect();
    format!("(SELECT * FROM (VALUES {}) AS v({}))", rows.join(", "), names.join(", "))
}

/// What a login needs to read a view of the whole server.
fn needs_server_state(x: &Extras, view: &str) -> Result<(), TsqlError> {
    if x.superuser {
        return Ok(());
    }
    Err(TsqlError::new(
        300,
        format!("VIEW SERVER PERFORMANCE STATE permission was denied on object 'sys.{view}', database 'master'."),
    ))
}

/// The permission a privilege of the engine is: its type and name.
fn permission_name(privilege: &str) -> Option<(&'static str, &'static str)> {
    Some(match privilege {
        "SELECT" => ("SL", "SELECT"),
        "INSERT" => ("IN", "INSERT"),
        "UPDATE" => ("UP", "UPDATE"),
        "DELETE" => ("DL", "DELETE"),
        "REFERENCES" => ("RF", "REFERENCES"),
        "EXECUTE" => ("EX", "EXECUTE"),
        _ => return None,
    })
}

/// A `sys` view over the server, its databases, roles or sessions; `None`
/// for one this does not fill. `databases`: (name, id), `current` the id of
/// the session's own.
pub(crate) fn server_view(
    view: &str,
    x: &Extras,
    databases: &[(String, i64)],
    current: (&str, i64),
) -> Result<Option<String>, TsqlError> {
    Ok(Some(match view {
        "dm_os_host_info" => {
            let platform = match std::env::consts::OS {
                "windows" => "Windows",
                "macos" => "macOS",
                _ => "Linux",
            };
            let arch = match std::env::consts::ARCH {
                "x86_64" => "X64",
                "aarch64" => "ARM64",
                other => other,
            };
            filled(
                "host_platform host_distribution host_release host_service_pack_level host_sku:integer os_language_version:integer host_architecture",
                vec![format!("({}, {}, '', '', CAST(NULL AS integer), 0, {})", sql_str(platform), sql_str(platform), sql_str(arch))],
            )
        }
        "dm_os_sys_info" => {
            needs_server_state(x, view)?;
            let cpus = std::thread::available_parallelism().map_or(1, |n| n.get());
            filled(
                "cpu_count hyperthread_ratio:integer physical_memory_kb:bigint virtual_memory_kb:bigint committed_kb:bigint committed_target_kb:bigint max_workers_count scheduler_count sqlserver_start_time virtual_machine_type virtual_machine_type_desc softnuma_configuration:integer socket_count cores_per_socket:integer numa_node_count",
                vec![format!(
                    "({cpus}, CAST(NULL AS integer), CAST(NULL AS bigint), CAST(NULL AS bigint), CAST(NULL AS bigint), CAST(NULL AS bigint), \
                     CAST(NULL AS integer), {cpus}, CAST(NULL AS timestamp), 0, 'NONE', 0, CAST(NULL AS integer), CAST(NULL AS integer), CAST(NULL AS integer))"
                )],
            )
        }
        // Not measured here: NULL, not a number that is not so.
        "dm_os_process_memory" => {
            needs_server_state(x, view)?;
            filled(
                "physical_memory_in_use_kb:bigint large_page_allocations_kb:bigint locked_page_allocations_kb:bigint memory_utilization_percentage:integer available_commit_limit_kb:bigint process_physical_memory_low:boolean process_virtual_memory_low:boolean",
                vec![
                    "(CAST(NULL AS bigint), CAST(NULL AS bigint), CAST(NULL AS bigint), CAST(NULL AS integer), CAST(NULL AS bigint), CAST(NULL AS boolean), CAST(NULL AS boolean))"
                        .to_string(),
                ],
            )
        }
        // The settings a tool asks about before it uses the feature: none of
        // the features is here, so each is off.
        "configurations" => {
            const OFF: &[(i32, &str, &str)] = &[
                (518, "show advanced options", "show advanced options"),
                (1562, "clr enabled", "CLR user code execution enabled in the server"),
                (1580, "filestream access level", "Sets the FILESTREAM access level"),
                (16384, "Agent XPs", "Enable or disable Agent XPs"),
                (16385, "SQL Mail XPs", "Enable or disable SQL Mail XPs"),
                (16386, "Database Mail XPs", "Enable or disable Database Mail XPs"),
                (16387, "SMO and DMO XPs", "Enable or disable SMO and DMO XPs"),
                (16388, "Ole Automation Procedures", "Enable or disable Ole Automation Procedures"),
                (16390, "xp_cmdshell", "Enable or disable command shell"),
                (16391, "Ad Hoc Distributed Queries", "Enable or disable Ad Hoc Distributed Queries"),
                (16393, "contained database authentication", "Enables contained databases and contained authentication"),
            ];
            filled(
                "configuration_id name value:integer minimum:integer maximum:integer value_in_use:integer description is_dynamic is_advanced",
                OFF.iter()
                    .map(|(id, n, d)| format!("({id}, {}, 0, 0, 0, 0, {}, true, {})", sql_str(n), sql_str(d), *id != 518))
                    .collect(),
            )
        }
        "data_spaces" | "filegroups" => {
            let more = view == "filegroups";
            filled(
                if more {
                    "name data_space_id type type_desc is_default is_system filegroup_guid log_filegroup_id is_read_only is_autogrow_all_files"
                } else {
                    "name data_space_id type type_desc is_default is_system"
                },
                vec![format!(
                    "('PRIMARY', 1, 'FG', 'ROWS_FILEGROUP', true, false{})",
                    if more { ", CAST(NULL AS uuid), CAST(NULL AS integer), false, false" } else { "" }
                )],
            )
        }
        // A database's data as one file. Its size and place are not told:
        // the engine keeps a directory, not a file.
        "database_files" | "master_files" => {
            let columns = "file_id file_guid type:integer type_desc data_space_id name physical_name state:integer state_desc size:integer max_size:integer growth:integer is_media_read_only is_read_only is_sparse is_percent_growth is_name_reserved is_persistent_log_buffer create_lsn:numeric drop_lsn:numeric database_id";
            let row = |name: &str, id: i64| {
                format!(
                    "(1, CAST(NULL AS uuid), 0, 'ROWS', 1, {n}, CAST(NULL AS text), 0, 'ONLINE', CAST(NULL AS integer), -1, 0, false, false, false, false, false, false, \
                     CAST(NULL AS numeric), CAST(NULL AS numeric), {id})",
                    n = sql_str(name)
                )
            };
            filled(
                columns,
                if view == "master_files" {
                    databases.iter().map(|(n, id)| row(n, *id)).collect()
                } else {
                    vec![row(current.0, current.1)]
                },
            )
        }
        "servers" => filled(
            "server_id name product provider data_source location provider_string catalog connect_timeout:integer query_timeout:integer is_linked is_remote_login_enabled is_rpc_out_enabled is_data_access_enabled is_collation_compatible uses_remote_collation collation_name modify_date",
            vec![
                "(0, 'rasterizeddb', 'SQL Server', 'SQLNCLI', 'rasterizeddb', CAST(NULL AS text), CAST(NULL AS text), CAST(NULL AS text), 0, 0, false, true, true, false, \
                 false, true, CAST(NULL AS text), CAST(NULL AS timestamp))"
                    .to_string(),
            ],
        ),
        "syslanguages" => filled(
            "langid:integer dateformat datefirst:integer upgrade:integer name alias months shortmonths days lcid:integer msglangid:integer",
            vec![
                "(0, 'mdy', 7, 0, 'us_english', 'English', 'January,February,March,April,May,June,July,August,September,October,November,December', \
                 'Jan,Feb,Mar,Apr,May,Jun,Jul,Aug,Sep,Oct,Nov,Dec', 'Monday,Tuesday,Wednesday,Thursday,Friday,Saturday,Sunday', 1033, 1033)"
                    .to_string(),
            ],
        ),
        "database_principals" => {
            let columns = "name principal_id type type_desc default_schema_name create_date modify_date owning_principal_id sid is_fixed_role authentication_type authentication_type_desc default_language_name default_language_lcid:integer allow_encrypted_value_modifications";
            let row = |name: &str, role: bool, login: bool| {
                format!(
                    "({}, {}, {}, {}, CAST(NULL AS timestamp), CAST(NULL AS timestamp), {}, {}, false, {}, CAST(NULL AS text), CAST(NULL AS integer), false)",
                    sql_str(name),
                    principal_id(name),
                    if role { "'R', 'DATABASE_ROLE'" } else { "'S', 'SQL_USER'" },
                    if role { "CAST(NULL AS text)" } else { "'dbo'" },
                    if role { "1" } else { "CAST(NULL AS integer)" },
                    sid(name),
                    if login { "1, 'INSTANCE'" } else { "0, 'NONE'" },
                )
            };
            let mut rows = vec![row("public", true, false), row("dbo", false, true)];
            rows.extend(
                x.roles.iter().filter(|r| !matches!(r.name.as_str(), "public" | "dbo")).map(|r| row(&r.name, !r.login, r.login)),
            );
            filled(columns, rows)
        }
        "server_principals" | "sql_logins" => {
            let columns = "name principal_id sid type type_desc is_disabled create_date modify_date default_database_name default_language_name credential_id owning_principal_id is_fixed_role is_policy_checked is_expiration_checked";
            let row = |name: &str, id: i64, role: bool| {
                format!(
                    "({}, {id}, {}, {}, false, CAST(NULL AS timestamp), CAST(NULL AS timestamp), {}, CAST(NULL AS integer), {}, {}, false, false)",
                    sql_str(name),
                    sid(name),
                    if role { "'R', 'SERVER_ROLE'" } else { "'S', 'SQL_LOGIN'" },
                    if role { "CAST(NULL AS text), CAST(NULL AS text)" } else { "'master', 'us_english'" },
                    if role { "1" } else { "CAST(NULL AS integer)" },
                    role && name != "public",
                )
            };
            let mut rows: Vec<String> = x.roles.iter().filter(|r| r.login).map(|r| row(&r.name, principal_id(&r.name), false)).collect();
            if view == "server_principals" {
                rows.push(row("public", 2, true));
                rows.push(row("sysadmin", 3, true));
            }
            filled(columns, rows)
        }
        "server_role_members" => filled(
            "role_principal_id member_principal_id",
            x.roles.iter().filter(|r| r.superuser && r.login).map(|r| format!("(3, {})", principal_id(&r.name))).collect(),
        ),
        "database_role_members" => filled(
            "role_principal_id member_principal_id",
            x.members.iter().map(|(role, member)| format!("({}, {})", principal_id(role), principal_id(member))).collect(),
        ),
        "database_permissions" => filled(
            "class:integer class_desc major_id minor_id grantee_principal_id grantor_principal_id type permission_name state state_desc",
            x.permissions
                .iter()
                .filter_map(|p| {
                    let (ty, name) = permission_name(&p.privilege)?;
                    Some(format!(
                        "(1, 'OBJECT_OR_COLUMN', {}, 0, {}, {}, '{ty}', '{name}', {})",
                        object_id(&p.relation),
                        principal_id(&p.grantee),
                        principal_id(&p.grantor),
                        if p.grantable { "'W', 'GRANT_WITH_GRANT_OPTION'" } else { "'G', 'GRANT'" }
                    ))
                })
                .collect(),
        ),
        "dm_exec_sessions" => {
            let id = |db: &str| databases.iter().find(|(n, _)| n.eq_ignore_ascii_case(db)).map_or(current.1, |(_, id)| *id);
            filled(
                "session_id login_time host_name program_name client_version:integer client_interface_name security_id:bytea login_name nt_domain nt_user_name status cpu_time:integer memory_usage:integer total_elapsed_time:integer last_request_start_time last_request_end_time reads:bigint writes:bigint logical_reads:bigint is_user_process original_login_name database_id open_transaction_count transaction_isolation_level:integer authenticating_database_id:integer",
                x.sessions
                    .iter()
                    .map(|s| {
                        format!(
                            "({}, {}, {}, {}, CAST(NULL AS integer), CAST(NULL AS text), {}, {}, '', '', {}, CAST(NULL AS integer), CAST(NULL AS integer), CAST(NULL AS integer), \
                             {}, CAST(NULL AS timestamp), CAST(NULL AS bigint), CAST(NULL AS bigint), CAST(NULL AS bigint), true, {}, {}, {}, 2, 1)",
                            s.id,
                            stamp(Some(&s.started)),
                            text(s.host.as_deref()),
                            sql_str(&s.program),
                            sid(&s.login),
                            sql_str(&s.login),
                            if s.running { "'running'" } else { "'sleeping'" },
                            stamp(s.request_started.as_deref()),
                            sql_str(&s.login),
                            id(&s.database),
                            i32::from(s.in_transaction),
                        )
                    })
                    .collect(),
            )
        }
        "dm_exec_requests" => {
            let id = |db: &str| databases.iter().find(|(n, _)| n.eq_ignore_ascii_case(db)).map_or(current.1, |(_, id)| *id);
            filled(
                "session_id request_id start_time status command sql_handle:bytea statement_start_offset:integer statement_end_offset:integer plan_handle:bytea database_id user_id connection_id:uuid blocking_session_id wait_type:text wait_time:integer last_wait_type:text wait_resource open_transaction_count percent_complete:real cpu_time:integer total_elapsed_time:integer reads:bigint writes:bigint logical_reads:bigint",
                x.sessions
                    .iter()
                    .filter(|s| s.running)
                    .map(|s| {
                        format!(
                            "({}, 0, {}, 'running', {}, CAST(NULL AS bytea), 0, -1, CAST(NULL AS bytea), {}, {}, CAST(NULL AS uuid), 0, CAST(NULL AS text), 0, CAST(NULL AS text), '', {}, \
                             CAST(NULL AS real), CAST(NULL AS integer), CAST(NULL AS integer), CAST(NULL AS bigint), CAST(NULL AS bigint), CAST(NULL AS bigint))",
                            s.id,
                            stamp(s.request_started.as_deref()),
                            sql_str(&s.command),
                            id(&s.database),
                            principal_id(&s.login),
                            i32::from(s.in_transaction),
                        )
                    })
                    .collect(),
            )
        }
        "dm_exec_connections" => {
            needs_server_state(x, view)?;
            filled(
                "session_id most_recent_session_id connect_time net_transport protocol_type:text protocol_version:integer endpoint_id encrypt_option:text auth_scheme node_affinity:integer num_reads:integer num_writes:integer last_read:timestamp last_write:timestamp net_packet_size:integer client_net_address client_tcp_port:integer local_net_address local_tcp_port:integer connection_id:uuid parent_connection_id:uuid most_recent_sql_handle:bytea",
                x.sessions
                    .iter()
                    .map(|s| {
                        format!(
                            "({id}, {id}, {}, {}, 'TSQL', CAST(NULL AS integer), 4, CAST(NULL AS text), 'SQL', 0, CAST(NULL AS integer), CAST(NULL AS integer), CAST(NULL AS timestamp), \
                             CAST(NULL AS timestamp), CAST(NULL AS integer), {}, {}, CAST(NULL AS text), CAST(NULL AS integer), CAST(NULL AS uuid), CAST(NULL AS uuid), CAST(NULL AS bytea))",
                            stamp(Some(&s.started)),
                            if s.address.is_some() { "'TCP'" } else { "CAST(NULL AS text)" },
                            text(s.address.as_deref()),
                            s.port.map_or_else(|| "CAST(NULL AS integer)".to_string(), |p| p.to_string()),
                            id = s.id,
                        )
                    })
                    .collect(),
            )
        }
        "sysprocesses" => {
            let id = |db: &str| databases.iter().find(|(n, _)| n.eq_ignore_ascii_case(db)).map_or(current.1, |(_, id)| *id);
            filled(
                "spid:integer kpid:integer blocked:integer waittype:bytea waittime:bigint lastwaittype waitresource dbid:integer uid:integer cpu:integer physical_io:bigint memusage:integer login_time last_batch:timestamp ecid:integer open_tran:integer status sid hostname program_name hostprocess cmd nt_domain nt_username net_address net_library loginame request_id",
                x.sessions
                    .iter()
                    .map(|s| {
                        format!(
                            "({}, 0, 0, CAST(NULL AS bytea), CAST(0 AS bigint), '', '', {}, {}, CAST(NULL AS integer), CAST(NULL AS bigint), CAST(NULL AS integer), {}, {}, 0, {}, {}, {}, {}, {}, '', {}, '', '', '', '', {}, 0)",
                            s.id,
                            id(&s.database),
                            principal_id(&s.login),
                            stamp(Some(&s.started)),
                            stamp(s.request_started.as_deref()),
                            i32::from(s.in_transaction),
                            if s.running { "'running'" } else { "'sleeping'" },
                            sid(&s.login),
                            text(s.host.as_deref()),
                            sql_str(&s.program),
                            sql_str(if s.running { &s.command } else { "AWAITING COMMAND" }),
                            sql_str(&s.login),
                        )
                    })
                    .collect(),
            )
        }
        _ => return Ok(None),
    }))
}

/// A `sp_` help procedure's argument: by its name, else by its place.
pub(crate) fn argument<'a>(named: &'a [(Option<String>, Option<String>)], name: &str, at: usize) -> Option<&'a str> {
    named
        .iter()
        .find(|(n, _)| n.as_deref().is_some_and(|n| n.eq_ignore_ascii_case(name)))
        .or_else(|| named.get(at).filter(|(n, _)| n.is_none()))
        .and_then(|(_, v)| v.as_deref())
}

/// The T-SQL a help procedure is, from its arguments as text (`None`: NULL);
/// `None` for a procedure this does not know. Names are compared without
/// case, by a pattern where SQL Server takes one.
pub(crate) fn help_batch(procedure: &str, args: &[(Option<String>, Option<String>)]) -> Option<String> {
    let arg = |name: &str, at: usize| argument(args, name, at).filter(|v| !v.is_empty());
    let n = |v: &str| format!("N{}", sql_str(v));
    // `[a]`, `dbo.a`: the name alone, as the views show it.
    let plain = |v: &str| {
        let shown = lex::decode_dots(&lex::last_name_part(v)).into_owned();
        crate::core::sql_scan::shown_spaces(&shown).into_owned()
    };
    // `t` or a pattern `%x_`. An underscore in a name is most often itself.
    let like = |column: &str, v: &str| {
        if v.contains(['%', '[']) || v.contains('_') {
            format!("LOWER({column}) LIKE {}", n(&v.to_lowercase()))
        } else {
            format!("LOWER({column}) = {}", n(&v.to_lowercase()))
        }
    };
    let spelled = |columns: &[&str]| columns.iter().map(|c| format!("{c} AS [{c}]")).collect::<Vec<_>>().join(", ");
    Some(match procedure {
        "sp_columns" | "sp_columns_90" | "sp_columns_100" => {
            let mut columns = vec![
                "TABLE_QUALIFIER", "TABLE_OWNER", "TABLE_NAME", "COLUMN_NAME", "DATA_TYPE", "TYPE_NAME", "PRECISION", "LENGTH",
                "SCALE", "RADIX", "NULLABLE", "REMARKS", "COLUMN_DEF", "SQL_DATA_TYPE", "SQL_DATETIME_SUB", "CHAR_OCTET_LENGTH",
                "ORDINAL_POSITION", "IS_NULLABLE",
            ];
            if procedure != "sp_columns" {
                columns.extend([
                    "SS_IS_SPARSE", "SS_IS_COLUMN_SET", "SS_IS_COMPUTED", "SS_IS_IDENTITY", "SS_UDT_CATALOG_NAME", "SS_UDT_SCHEMA_NAME",
                    "SS_UDT_ASSEMBLY_TYPE_NAME", "SS_XML_SCHEMACOLLECTION_CATALOG_NAME", "SS_XML_SCHEMACOLLECTION_SCHEMA_NAME",
                    "SS_XML_SCHEMACOLLECTION_NAME",
                ]);
            }
            columns.push("SS_DATA_TYPE");
            let mut conds = vec!["1 = 1".to_string()];
            conds.extend(arg("table_name", 0).map(|v| like("TABLE_NAME", v)));
            conds.extend(arg("table_owner", 1).map(|v| like("TABLE_OWNER", v)));
            conds.extend(arg("column_name", 3).map(|v| like("COLUMN_NAME", v)));
            format!("SELECT {} FROM sys.rdb_columns WHERE {} ORDER BY TABLE_NAME, ORDINAL_POSITION", spelled(&columns), conds.join(" AND "))
        }
        "sp_tables" => {
            let mut conds = vec!["1 = 1".to_string()];
            conds.extend(arg("table_name", 0).map(|v| like("TABLE_NAME", v)));
            conds.extend(arg("table_owner", 1).map(|v| like("TABLE_SCHEMA", v)));
            if let Some(kinds) = arg("table_type", 3) {
                // `"'TABLE','VIEW'"`.
                let kinds = kinds.to_ascii_uppercase();
                let mut wanted = Vec::new();
                if kinds.contains("'TABLE'") {
                    wanted.push("'BASE TABLE'");
                }
                if kinds.contains("'VIEW'") {
                    wanted.push("'VIEW'");
                }
                conds.push(if wanted.is_empty() { "1 = 0".to_string() } else { format!("TABLE_TYPE IN ({})", wanted.join(", ")) });
            }
            format!(
                "SELECT TABLE_CATALOG AS [TABLE_QUALIFIER], TABLE_SCHEMA AS [TABLE_OWNER], TABLE_NAME AS [TABLE_NAME], \
                 CASE TABLE_TYPE WHEN 'VIEW' THEN 'VIEW' ELSE 'TABLE' END AS [TABLE_TYPE], CAST(NULL AS varchar(254)) AS [REMARKS] \
                 FROM INFORMATION_SCHEMA.TABLES WHERE {} ORDER BY TABLE_TYPE, TABLE_NAME",
                conds.join(" AND ")
            )
        }
        "sp_pkeys" => {
            let table = arg("table_name", 0).unwrap_or_default();
            format!(
                "SELECT {} FROM sys.rdb_pkeys WHERE LOWER(TABLE_NAME) = {} ORDER BY KEY_SEQ",
                spelled(&["TABLE_QUALIFIER", "TABLE_OWNER", "TABLE_NAME", "COLUMN_NAME", "KEY_SEQ", "PK_NAME"]),
                n(&plain(table).to_lowercase())
            )
        }
        "sp_databases" => "SELECT name AS [DATABASE_NAME], CAST(NULL AS int) AS [DATABASE_SIZE], CAST(NULL AS varchar(254)) AS [REMARKS] \
                           FROM sys.databases ORDER BY name"
            .to_string(),
        "sp_who" => {
            let who = arg("loginame", 0);
            let cond = match who {
                None => String::new(),
                Some(v) if v.eq_ignore_ascii_case("active") => " WHERE status = 'running'".to_string(),
                Some(v) => match v.parse::<i64>() {
                    Ok(spid) => format!(" WHERE spid = {spid}"),
                    Err(_) => format!(" WHERE loginame = {}", n(v)),
                },
            };
            format!(
                "SELECT spid AS [spid], ecid AS [ecid], status AS [status], loginame AS [loginame], hostname AS [hostname], blocked AS [blk], DB_NAME(dbid) AS [dbname], \
                 cmd AS [cmd], request_id AS [request_id] FROM sys.sysprocesses{cond} ORDER BY spid"
            )
        }
        "sp_who2" => "SELECT spid AS [SPID], status AS [Status], loginame AS [Login], hostname AS [HostName], '  .' AS [BlkBy], DB_NAME(dbid) AS [DBName], cmd AS [Command], \
                      cpu AS [CPUTime], physical_io AS [DiskIO], last_batch AS [LastBatch], program_name AS [ProgramName], spid AS [SPID ], request_id AS [REQUESTID] \
                      FROM sys.sysprocesses ORDER BY spid"
            .to_string(),
        "sp_helpindex" => {
            let table = plain(arg("objname", 0).unwrap_or_default()).to_lowercase();
            format!(
                "SELECT index_name AS [index_name], index_description AS [index_description], index_keys AS [index_keys] FROM sys.rdb_helpindex \
                 WHERE LOWER(table_name) = {} ORDER BY index_name",
                n(&table)
            )
        }
        "sp_help" => match arg("objname", 0) {
            None => "SELECT name AS [Name], 'dbo' AS [Owner], type_desc AS [Object_type] FROM sys.objects ORDER BY type_desc, name".to_string(),
            Some(object) => {
                let id = format!("OBJECT_ID({})", n(object));
                let table = n(&plain(object).to_lowercase());
                format!(
                    "SELECT name AS [Name], 'dbo' AS [Owner], type_desc AS [Type], create_date AS [Created_datetime] FROM sys.objects WHERE object_id = {id}; \
                     SELECT COLUMN_NAME AS [Column_name], TYPE_NAME AS [Type], CASE SS_IS_COMPUTED WHEN 1 THEN 'yes' ELSE 'no' END AS [Computed], LENGTH AS [Length], \
                     PRECISION AS [Prec], SCALE AS [Scale], CASE NULLABLE WHEN 1 THEN 'yes' ELSE 'no' END AS [Nullable] FROM sys.rdb_columns WHERE LOWER(TABLE_NAME) = {table} \
                     ORDER BY ORDINAL_POSITION; \
                     SELECT index_name AS [index_name], index_description AS [index_description], index_keys AS [index_keys] FROM sys.rdb_helpindex WHERE LOWER(table_name) = {table} \
                     ORDER BY index_name"
                )
            }
        },
        // The rows are the engine's estimate; what a table takes on disk is
        // not kept by table.
        "sp_spaceused" => match arg("objname", 0) {
            None => "SELECT DB_NAME() AS [database_name], CAST(NULL AS varchar(18)) AS [database_size], CAST(NULL AS varchar(18)) AS [unallocated space]".to_string(),
            Some(object) => format!(
                "SELECT t.name AS [name], CAST(p.rows AS varchar(20)) AS [rows], CAST(NULL AS varchar(18)) AS [reserved], CAST(NULL AS varchar(18)) AS [data], \
                 CAST(NULL AS varchar(18)) AS [index_size], CAST(NULL AS varchar(18)) AS [unused] FROM sys.tables t \
                 JOIN sys.partitions p ON p.object_id = t.object_id AND p.index_id < 2 WHERE t.object_id = OBJECT_ID({})",
                n(object)
            ),
        },
        "xp_msver" => {
            let cpus = std::thread::available_parallelism().map_or(1, |n| n.get());
            let platform = format!("{} {}", std::env::consts::OS, std::env::consts::ARCH);
            let rows: Vec<(i32, &str, Option<i64>, String)> = vec![
                (1, "ProductName", None, "Microsoft SQL Server".into()),
                (2, "ProductVersion", Some(1048576), "16.0.4000.0".into()),
                (3, "Language", Some(1033), "English (United States)".into()),
                (4, "Platform", None, platform),
                (16, "ProcessorCount", Some(cpus as i64), cpus.to_string()),
            ];
            let wanted: Vec<String> = args.iter().filter_map(|(_, v)| v.as_deref()).map(str::to_lowercase).collect();
            let list: Vec<String> = rows
                .iter()
                .filter(|(_, name, ..)| wanted.is_empty() || wanted.contains(&name.to_lowercase()))
                .map(|(k, name, value, shown)| {
                    format!(
                        "({k}, {}, {}, {})",
                        n(name),
                        value.map_or_else(|| "CAST(NULL AS int)".to_string(), |v| v.to_string()),
                        n(shown)
                    )
                })
                .collect();
            if list.is_empty() {
                "SELECT 0 AS [Index], N'' AS [Name], 0 AS [Internal_Value], N'' AS [Character_Value] WHERE 1 = 0".to_string()
            } else {
                format!("SELECT k AS [Index], n AS [Name], v AS [Internal_Value], c AS [Character_Value] FROM (VALUES {}) AS x(k, n, v, c) ORDER BY k", list.join(", "))
            }
        }
        _ => return None,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Mutation: leaving the constant columns out of the empty form gives a
    /// view that fails only in an empty database.
    #[test]
    fn constants_are_in_rows_and_in_the_empty_form() {
        let extra: &[Constant] = &[("is_hypothetical", "boolean", "false"), ("compression_delay", "integer", "")];
        let (rows, cols, fallback) =
            with_constants(vec!["(1, 'a')".into()], &["id", "name"], "(SELECT CAST(NULL AS integer) AS id WHERE 1 = 0)".into(), extra);
        assert_eq!(rows, ["(1, 'a', false, CAST(NULL AS integer))"]);
        assert_eq!(cols, ["id", "name", "is_hypothetical", "compression_delay"]);
        assert_eq!(
            fallback,
            "(SELECT CAST(NULL AS integer) AS id, CAST(NULL AS boolean) AS is_hypothetical, CAST(NULL AS integer) AS compression_delay WHERE 1 = 0)"
        );
    }

    /// SQL Server 2022's `sys.columns` for each type. Mutation: the literal
    /// 0, 0 the view had made every decimal `decimal(38,0)` in DDL a tool
    /// writes.
    #[test]
    fn precision_and_scale_are_sql_servers() {
        for (ty, fraction, want) in [
            ("decimal(10,2)", 0, (10, 2)),
            ("int", 0, (10, 0)),
            ("tinyint", 0, (3, 0)),
            ("bit", 0, (1, 0)),
            ("float", 0, (53, 0)),
            ("datetime2", 7, (27, 7)),
            ("datetime2", 0, (19, 0)),
            ("datetimeoffset", 3, (30, 3)),
            ("time", 7, (16, 7)),
            ("datetime", 3, (23, 3)),
            ("nvarchar(40)", 0, (0, 0)),
        ] {
            assert_eq!(precision_and_scale(ty, fraction), want, "{ty}");
        }
    }

    /// Mutation: showing the stored name lists `getcustomer`.
    #[test]
    fn a_procedure_is_shown_as_declared() {
        assert_eq!(routine_shown("getcustomer", "CREATE PROCEDURE [dbo].[GetCustomer] @id int AS SELECT 1"), "GetCustomer");
        assert_eq!(routine_shown("p", "CREATE PROC P AS SELECT 1"), "P");
        assert_eq!(routine_shown("p", "not a definition"), "p");
    }

    /// Mutation: reading arguments by place alone takes `@table_owner`'s
    /// value for the table.
    #[test]
    fn help_arguments_go_by_name_first() {
        let args = vec![(Some("table_owner".to_string()), Some("dbo".to_string())), (Some("table_name".to_string()), Some("Orders".to_string()))];
        let sql = help_batch("sp_columns", &args).unwrap();
        assert!(sql.contains("LOWER(TABLE_NAME) = N'orders'"), "{sql}");
        assert!(sql.contains("LOWER(TABLE_OWNER) = N'dbo'"), "{sql}");
        assert!(help_batch("sp_nothing", &[]).is_none());
    }

    /// Mutation: a plain role reading every session's address.
    #[test]
    fn server_state_is_a_superusers() {
        let mut x = Extras::default();
        let db = [("master".to_string(), 1)];
        assert!(matches!(server_view("dm_exec_connections", &x, &db, ("master", 1)), Err(e) if e.number == 300));
        x.superuser = true;
        assert!(server_view("dm_exec_connections", &x, &db, ("master", 1)).unwrap().is_some());
        assert!(server_view("dm_os_host_info", &Extras::default(), &db, ("master", 1)).unwrap().is_some());
    }
}
