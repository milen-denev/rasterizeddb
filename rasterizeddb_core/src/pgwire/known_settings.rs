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
    ("wal_init_zero", "on"),
    ("wal_recycle", "on"),
    ("wal_sender_timeout", "1min"),
    ("wal_skip_threshold", "2MB"),
    ("work_mem", "4MB"),
    ("xmlbinary", "base64"),
    ("xmloption", "content"),
];

/// The value `name`, in lower case, has until it is set.
pub(super) fn value(name: &str) -> Option<&'static str> {
    SETTINGS.binary_search_by(|(known, _)| (*known).cmp(name)).ok().map(|at| SETTINGS[at].1)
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
