//! The session's settings PostgreSQL has and this server has no use for, with
//! the values they start with there.
//!
//! `SET` of any of them is taken and kept, as clients and dumps write them;
//! read before it was set, one was "unrecognized": asyncpg asks for `jit`
//! before it looks up a type, and a transaction it did that in was aborted.

/// Name and value, by name. `jit` is off: nothing here is compiled so.
const SETTINGS: &[(&str, &str)] = &[
    ("DateStyle", "ISO, MDY"),
    ("IntervalStyle", "postgres"),
    ("TimeZone", "Etc/UTC"),
    ("allow_in_place_tablespaces", "off"),
    ("allow_system_table_mods", "off"),
    ("array_nulls", "on"),
    ("backend_flush_after", "0"),
    ("backslash_quote", "safe_encoding"),
    ("backtrace_functions", ""),
    ("check_function_bodies", "on"),
    ("client_connection_check_interval", "0"),
    ("client_min_messages", "notice"),
    ("commit_delay", "0"),
    ("commit_siblings", "5"),
    ("composite_type_mismatch", "error"),
    ("compute_query_id", "auto"),
    ("constraint_exclusion", "partition"),
    ("cpu_index_tuple_cost", "0.005"),
    ("cpu_operator_cost", "0.0025"),
    ("cpu_tuple_cost", "0.01"),
    ("createrole_self_grant", ""),
    ("cursor_tuple_fraction", "0.1"),
    ("deadlock_timeout", "1s"),
    ("debug_discard_caches", "0"),
    ("debug_logical_replication_streaming", "buffered"),
    ("debug_parallel_query", "off"),
    ("debug_pretty_print", "on"),
    ("debug_print_parse", "off"),
    ("debug_print_plan", "off"),
    ("debug_print_rewritten", "off"),
    ("default_statistics_target", "100"),
    ("default_text_search_config", "pg_catalog.english"),
    ("default_toast_compression", "pglz"),
    ("default_transaction_deferrable", "off"),
    ("dynamic_library_path", "$libdir"),
    ("effective_cache_size", "4GB"),
    ("effective_io_concurrency", "16"),
    ("enable_async_append", "on"),
    ("enable_bitmapscan", "on"),
    ("enable_distinct_reordering", "on"),
    ("enable_gathermerge", "on"),
    ("enable_group_by_reordering", "on"),
    ("enable_hashagg", "on"),
    ("enable_hashjoin", "on"),
    ("enable_incremental_sort", "on"),
    ("enable_indexonlyscan", "on"),
    ("enable_indexscan", "on"),
    ("enable_material", "on"),
    ("enable_memoize", "on"),
    ("enable_mergejoin", "on"),
    ("enable_nestloop", "on"),
    ("enable_parallel_append", "on"),
    ("enable_parallel_hash", "on"),
    ("enable_partition_pruning", "on"),
    ("enable_partitionwise_aggregate", "off"),
    ("enable_partitionwise_join", "off"),
    ("enable_presorted_aggregate", "on"),
    ("enable_self_join_elimination", "on"),
    ("enable_seqscan", "on"),
    ("enable_sort", "on"),
    ("enable_tidscan", "on"),
    ("escape_string_warning", "on"),
    ("event_triggers", "on"),
    ("exit_on_error", "off"),
    ("extension_control_path", "$system"),
    ("file_copy_method", "copy"),
    ("from_collapse_limit", "8"),
    ("geqo", "on"),
    ("geqo_effort", "5"),
    ("geqo_generations", "0"),
    ("geqo_pool_size", "0"),
    ("geqo_seed", "0"),
    ("geqo_selection_bias", "2"),
    ("geqo_threshold", "12"),
    ("gin_fuzzy_search_limit", "0"),
    ("gin_pending_list_limit", "4MB"),
    ("hash_mem_multiplier", "2"),
    ("icu_validation_level", "warning"),
    ("ignore_checksum_failure", "off"),
    ("io_combine_limit", "128kB"),
    ("jit", "off"),
    ("jit_above_cost", "100000"),
    ("jit_dump_bitcode", "off"),
    ("jit_expressions", "on"),
    ("jit_inline_above_cost", "500000"),
    ("jit_optimize_above_cost", "500000"),
    ("jit_tuple_deforming", "on"),
    ("join_collapse_limit", "8"),
    ("lc_messages", "C"),
    ("lc_monetary", "C"),
    ("lc_numeric", "C"),
    ("lc_time", "C"),
    ("lo_compat_privileges", "off"),
    ("local_preload_libraries", ""),
    ("log_duration", "off"),
    ("log_error_verbosity", "default"),
    ("log_executor_stats", "off"),
    ("log_lock_failures", "off"),
    ("log_lock_waits", "off"),
    ("log_min_duration_sample", "-1"),
    ("log_min_duration_statement", "-1"),
    ("log_min_error_statement", "error"),
    ("log_min_messages", "warning"),
    ("log_parameter_max_length", "-1"),
    ("log_parameter_max_length_on_error", "0"),
    ("log_parser_stats", "off"),
    ("log_planner_stats", "off"),
    ("log_replication_commands", "off"),
    ("log_statement", "none"),
    ("log_statement_sample_rate", "1"),
    ("log_statement_stats", "off"),
    ("log_temp_files", "-1"),
    ("log_transaction_sample_rate", "0"),
    ("logical_decoding_work_mem", "64MB"),
    ("maintenance_io_concurrency", "16"),
    ("maintenance_work_mem", "64MB"),
    ("max_parallel_maintenance_workers", "2"),
    ("max_parallel_workers", "8"),
    ("max_parallel_workers_per_gather", "2"),
    ("max_stack_depth", "2MB"),
    ("md5_password_warnings", "on"),
    ("min_parallel_index_scan_size", "512kB"),
    ("min_parallel_table_scan_size", "8MB"),
    ("output_plugin_libraries", "pgoutput, test_decoding"),
    ("parallel_leader_participation", "on"),
    ("parallel_setup_cost", "1000"),
    ("parallel_tuple_cost", "0.1"),
    ("password_encryption", "scram-sha-256"),
    ("plan_cache_mode", "auto"),
    ("quote_all_identifiers", "off"),
    ("random_page_cost", "4"),
    ("recursive_worktable_factor", "10"),
    ("restrict_nonsystem_relation_kind", ""),
    ("row_security", "on"),
    ("scram_iterations", "4096"),
    ("seq_page_cost", "1"),
    ("session_preload_libraries", ""),
    ("session_replication_role", "origin"),
    ("stats_fetch_consistency", "cache"),
    ("synchronize_seqscans", "on"),
    ("tcp_keepalives_count", "9"),
    ("tcp_keepalives_idle", "7200"),
    ("tcp_keepalives_interval", "75"),
    ("tcp_user_timeout", "0"),
    ("temp_buffers", "8MB"),
    ("temp_file_limit", "-1"),
    ("timezone_abbreviations", "Default"),
    ("trace_notify", "off"),
    ("trace_sort", "off"),
    ("track_activities", "on"),
    ("track_cost_delay_timing", "off"),
    ("track_counts", "on"),
    ("track_functions", "none"),
    ("track_io_timing", "off"),
    ("track_wal_io_timing", "off"),
    ("transaction_deferrable", "off"),
    ("transaction_timeout", "0"),
    ("transform_null_equals", "off"),
    ("update_process_title", "on"),
    ("vacuum_buffer_usage_limit", "2MB"),
    ("vacuum_cost_delay", "0"),
    ("vacuum_cost_limit", "200"),
    ("vacuum_cost_page_dirty", "20"),
    ("vacuum_cost_page_hit", "1"),
    ("vacuum_cost_page_miss", "2"),
    ("vacuum_failsafe_age", "1600000000"),
    ("vacuum_freeze_min_age", "50000000"),
    ("vacuum_freeze_table_age", "150000000"),
    ("vacuum_max_eager_freeze_failure_rate", "0.03"),
    ("vacuum_multixact_failsafe_age", "1600000000"),
    ("vacuum_multixact_freeze_min_age", "5000000"),
    ("vacuum_multixact_freeze_table_age", "150000000"),
    ("vacuum_truncate", "on"),
    ("wal_compression", "off"),
    ("wal_consistency_checking", ""),
    ("wal_init_zero", "on"),
    ("wal_recycle", "on"),
    ("wal_sender_timeout", "1min"),
    ("wal_skip_threshold", "2MB"),
    ("work_mem", "4MB"),
    ("xmlbinary", "base64"),
    ("xmloption", "content"),
    ("zero_damaged_pages", "off"),
];

/// Those only a server's start or its configuration changes: what PostgreSQL
/// says of a `SET` of one, and their names.
const FIXED: &[(&str, &str)] = &[
    (
        "cannot be changed without restarting the server",
        "archive_mode autovacuum_freeze_max_age autovacuum_multixact_freeze_max_age autovacuum_worker_slots bonjour \
         bonjour_name cluster_name commit_timestamp_buffers config_file data_directory data_sync_retry debug_io_direct \
         dynamic_shared_memory_type event_source external_pid_file hba_file hot_standby huge_page_size huge_pages ident_file \
         ignore_invalid_pages io_max_combine_limit io_max_concurrency io_method jit_provider listen_addresses \
         logging_collector max_active_replication_origins max_connections max_files_per_process max_locks_per_transaction \
         max_logical_replication_workers max_notify_queue_pages max_pred_locks_per_transaction max_prepared_transactions \
         max_replication_slots max_wal_senders max_worker_processes min_dynamic_shared_memory multixact_member_buffers \
         multixact_offset_buffers notify_buffers port recovery_target recovery_target_action recovery_target_inclusive \
         recovery_target_lsn recovery_target_name recovery_target_time recovery_target_timeline recovery_target_xid \
         reserved_connections serializable_buffers shared_buffers shared_memory_type shared_preload_libraries \
         subtransaction_buffers superuser_reserved_connections trace_connection_negotiation track_activity_query_size \
         track_commit_timestamp transaction_buffers unix_socket_directories unix_socket_group unix_socket_permissions \
         wal_buffers wal_decode_buffer_size wal_level wal_log_hints",
    ),
    (
        "cannot be changed now",
        "allow_alter_system archive_cleanup_command archive_command archive_library archive_timeout authentication_timeout \
         autovacuum autovacuum_analyze_scale_factor autovacuum_analyze_threshold autovacuum_max_workers autovacuum_naptime \
         autovacuum_vacuum_cost_delay autovacuum_vacuum_cost_limit autovacuum_vacuum_insert_scale_factor \
         autovacuum_vacuum_insert_threshold autovacuum_vacuum_max_threshold autovacuum_vacuum_scale_factor \
         autovacuum_vacuum_threshold autovacuum_work_mem bgwriter_delay bgwriter_flush_after bgwriter_lru_maxpages \
         bgwriter_lru_multiplier checkpoint_completion_target checkpoint_flush_after checkpoint_timeout checkpoint_warning \
         file_extend_method fsync full_page_writes gss_accept_delegation hot_standby_feedback idle_replication_slot_timeout \
         io_workers krb_caseins_users krb_server_keyfile log_autovacuum_min_duration log_checkpoints log_destination \
         log_directory log_file_mode log_filename log_hostname log_line_prefix log_recovery_conflict_waits log_rotation_age \
         log_rotation_size log_startup_progress_interval log_timezone log_truncate_on_rotation \
         max_parallel_apply_workers_per_subscription max_pred_locks_per_page max_pred_locks_per_relation \
         max_slot_wal_keep_size max_standby_archive_delay max_standby_streaming_delay max_sync_workers_per_subscription \
         max_wal_size min_wal_size oauth_validator_libraries pre_auth_delay primary_conninfo primary_slot_name \
         recovery_end_command recovery_init_sync_method recovery_min_apply_delay recovery_prefetch \
         remove_temp_files_after_crash restart_after_crash restore_command send_abort_for_crash send_abort_for_kill ssl \
         ssl_ca_file ssl_cert_file ssl_ciphers ssl_crl_dir ssl_crl_file ssl_dh_params_file ssl_groups ssl_key_file \
         ssl_max_protocol_version ssl_min_protocol_version ssl_passphrase_command ssl_passphrase_command_supports_reload \
         ssl_prefer_server_ciphers ssl_tls13_ciphers summarize_wal sync_replication_slots synchronized_standby_slots \
         synchronous_standby_names syslog_facility syslog_ident syslog_sequence_numbers syslog_split_messages wal_keep_size \
         wal_receiver_create_temp_slot wal_receiver_status_interval wal_receiver_timeout wal_retrieve_retry_interval \
         wal_summary_keep_time wal_sync_method wal_writer_delay wal_writer_flush_after",
    ),
    (
        "cannot be changed",
        "block_size data_checksums data_directory_mode debug_assertions huge_pages_status in_hot_standby integer_datetimes \
         max_function_args max_identifier_length max_index_keys num_os_semaphores segment_size server_encoding server_version \
         server_version_num is_superuser shared_memory_size shared_memory_size_in_huge_pages ssl_library wal_block_size wal_segment_size",
    ),
    (
        "cannot be set after connection start",
        "ignore_system_indexes jit_debugging_support jit_profiling_support log_connections log_disconnections post_auth_delay",
    ),
];

/// Those a superuser alone sets.
const SUPERUSERS: &str = "allow_in_place_tablespaces allow_system_table_mods backtrace_functions commit_delay composite_type_mismatch \
    compute_query_id deadlock_timeout debug_discard_caches dynamic_library_path event_triggers extension_control_path \
    ignore_checksum_failure jit_dump_bitcode lc_messages lo_compat_privileges log_duration log_error_verbosity log_executor_stats \
    log_lock_failures log_lock_waits log_min_duration_sample log_min_duration_statement log_min_error_statement log_min_messages \
    log_parameter_max_length log_parser_stats log_planner_stats log_replication_commands log_statement log_statement_sample_rate \
    log_statement_stats log_temp_files log_transaction_sample_rate max_stack_depth output_plugin_libraries session_preload_libraries \
    session_replication_role temp_file_limit track_activities track_cost_delay_timing track_counts track_functions track_io_timing \
    track_wal_io_timing update_process_title wal_compression wal_consistency_checking wal_init_zero wal_recycle zero_damaged_pages";

/// Whether a superuser alone sets `name`.
pub(super) fn is_superusers(name: &str) -> bool {
    SUPERUSERS.split(' ').any(|n| n == name)
}

/// Their names.
pub(super) fn names() -> Vec<&'static str> {
    SETTINGS.iter().map(|(name, _)| *name).collect()
}

/// The value `name`, in lower case, has until it is set.
pub(super) fn value(name: &str) -> Option<&'static str> {
    SETTINGS.binary_search_by(|(known, _)| (*known).cmp(name)).ok().map(|at| SETTINGS[at].1)
}

/// The refusal of a `SET` or `RESET` of `name`, which nothing here reads:
/// one that only the server's start changes, or a name PostgreSQL has not.
pub(super) fn refused(name: &str) -> Option<(&'static str, String)> {
    if value(name).is_some() {
        return None;
    }
    Some(match FIXED.iter().find(|(_, names)| names.split(' ').any(|n| n == name)) {
        Some((why, _)) => ("55P02", format!("parameter \"{name}\" {why}")),
        None => ("42704", format!("unrecognized configuration parameter \"{name}\"")),
    })
}

#[cfg(test)]
mod tests {
    use super::super::feature_round_tests::{db, ok};
    use super::super::owner_tests::session;
    use super::*;

    #[test]
    fn the_names_are_in_order() {
        assert!(SETTINGS.is_sorted_by(|a, b| a.0 < b.0));
        assert_eq!(value("work_mem"), Some("4MB"));
        assert_eq!(value("no_such"), None);
        let told = |name: &str| refused(name).map(|(code, message)| format!("{code} {message}"));
        assert_eq!(told("work_mem"), None);
        assert!(SUPERUSERS.split(' ').all(|n| value(n).is_some()));
        assert_eq!(told("no_such").as_deref(), Some("42704 unrecognized configuration parameter \"no_such\""));
        assert_eq!(told("fsync").as_deref(), Some("55P02 parameter \"fsync\" cannot be changed now"));
        assert_eq!(told("wal_buffers").as_deref(), Some("55P02 parameter \"wal_buffers\" cannot be changed without restarting the server"));
    }

    /// What asyncpg sends inside a transaction before the first array.
    #[tokio::test]
    async fn a_setting_is_read_before_it_is_set() {
        let db = db().await;
        let mut s = session(&db);
        let one = |v: &str| vec![vec![Some(v.to_string())]];
        ok(&db, &mut s, "BEGIN").await;
        let rows = ok(&db, &mut s, "SELECT current_setting('jit') AS cur, set_config('jit', 'off', false) AS new").await;
        assert_eq!(rows, vec![vec![Some("off".to_string()), Some("off".to_string())]]);
        assert_eq!(ok(&db, &mut s, "SHOW enable_seqscan").await, one("on"));
        ok(&db, &mut s, "SET enable_seqscan = off").await;
        assert_eq!(ok(&db, &mut s, "SHOW enable_seqscan").await, one("off"));
        ok(&db, &mut s, "COMMIT").await;
        ok(&db, &mut s, "RESET enable_seqscan").await;
        assert_eq!(ok(&db, &mut s, "SELECT current_setting('enable_seqscan')").await, one("on"));
    }
}
