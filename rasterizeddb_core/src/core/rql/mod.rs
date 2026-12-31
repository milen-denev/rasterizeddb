/// Step 1
pub mod lexer_s1;
pub(crate) mod no_from;
mod number_format;
pub(crate) mod from_less_values;
pub(crate) mod pattern_arrays;
pub(crate) mod count_over_derived;
pub(crate) mod session_calls;

// Create Table
pub mod lexer_ct;
pub mod ledger_ddl;

/// Drop Table
pub mod lexer_dt;

/// Add Column
pub mod lexer_ac;

/// Drop Column
pub mod lexer_dc;

/// Rename Column
pub mod lexer_rc;

/// Insert Row
pub mod lexer_ir;

/// Update Row
pub mod lexer_ur;

/// Delete Row
pub mod lexer_dr;

/// Query Rows
pub mod lexer_query;

/// `ORDER BY` clause parsing, shared by the single-table and join planners.
pub mod order_by;

pub mod agg_program;
pub mod aggregate;
/// `HAVING` parsing and evaluation, shared by the single-table and join planners.
pub mod having;
pub mod held_rows;
pub(crate) mod run_once;
pub mod column_default;
pub(crate) mod table_defaults;
pub(crate) mod asked;
/// What may not stand in an expression a table keeps, by the client's text.
pub(crate) mod declared_text;
/// A `DROP`, an `ALTER` or a `TRUNCATE` with words nobody reads.
pub(crate) mod ddl_words;
/// Whether a declared column takes the type of its `DEFAULT`.
pub(crate) mod default_types;
/// Conflict retries waiting on the transaction they met (slice B6).
pub(crate) mod conflict_wait;
/// A joined write's lost rows, locked before its next attempt.
pub(crate) mod lock_first;
pub mod cte;
/// The rows of an `INSERT … SELECT` after its first, stored many at a time.
pub(crate) mod insert_lane;
pub(crate) mod ctas;
pub(crate) mod distinct_on;
pub(crate) mod join_on;
pub(crate) mod nested_join;
pub(crate) mod comments;
pub(crate) mod row_address;
mod row_calls;
pub(crate) mod row_version;
pub mod replica_identity;
pub(crate) mod not_null_names;
pub(crate) mod declared_indexes;
pub(crate) mod index_forms;
pub(crate) mod unenforced;
pub(crate) mod join_using;
pub(crate) mod join_write;
/// The values of a joined write's batch, found by each row's key.
pub(crate) mod joined_values;
pub(crate) mod delete_using;
pub(crate) mod type_names;
pub(crate) mod grouping_sets;
pub(crate) mod grouped_select;
pub(crate) mod assignment;
pub(crate) mod at_local;
pub(crate) mod output_names;
pub(crate) mod whole_rows;
pub(crate) mod records;
pub(crate) mod alias_marks;
pub(crate) mod column_reads;
pub(crate) mod item_names;
pub(crate) mod repeated_names;
pub(crate) mod merge_join;
pub(crate) mod create_like;
pub mod derived_pushdown;
pub(crate) mod lateral;
mod asked_together;
pub(crate) mod with_ties;
pub(crate) mod empty_group;
pub(crate) mod row_values;
pub(crate) mod correlated;
mod body_names;
pub(crate) mod boolean_constants;
pub(crate) mod char_blanks;
pub(crate) mod enum_order;
pub(crate) mod outer_columns;
pub(crate) mod outer_aggregates;
pub(crate) mod overloads;
pub(crate) mod table_column_lists;
pub(crate) mod reg_casts;
pub(crate) mod reg_columns;
mod reg_order;
pub(crate) mod routine_names;
pub(crate) mod domains;
pub(crate) mod collations;
pub mod user_types;
pub mod truncate;
pub(crate) mod case_marks;
pub(crate) mod closer_operators;
pub(crate) mod exact_names;
pub(crate) mod tested_subqueries;
pub(crate) mod unread_columns;
pub(crate) mod subscript_assignments;
pub mod literal_spellings;
pub mod more_syntax;
pub mod named_arguments;
pub(crate) mod named_types;
pub mod pg_functions;
pub mod table_functions;
#[cfg(feature = "logical_replication")]
pub(crate) mod slot_changes;
pub(crate) mod long_series;
pub(crate) mod window_join;
pub mod expr;
/// PostgreSQL's `numeric` arithmetic with display scales.
pub(crate) mod pg_numeric;
pub(crate) mod pg_numeric_math;
pub(crate) mod wide_numeric;
pub mod foreign_key;
pub mod deferred_constraints;
pub mod join;
pub mod join_fold;
pub(crate) mod join_parts;
pub mod key_set;
pub mod lock_set;
pub mod json_map;
pub mod path_index;
pub mod express;
pub mod prepared;
pub mod replicated_values;

pub mod catalog_model;
pub mod catalog_views;
pub mod check;
pub(crate) mod collated;
pub(crate) mod collation_given;
pub(crate) mod conflict_arbiter;
pub mod collation;
pub mod pg_regex;
pub(crate) mod pg_spelling;
pub mod executor;
pub mod exclusion;
pub mod expression_key;
pub(crate) mod failing_row;
pub mod generated;
pub mod lexer_alter;
pub mod nullable;
pub mod returning_rows;
pub mod row_lock;
/// What a single-table `SELECT` reads: one table, or a partitioned table's
/// partitions under one snapshot.
pub(crate) mod row_source;
pub mod sequence;
pub mod sequence_rights;
pub(crate) mod shadow_lock;
/// Combining the branches of a `UNION`.
pub mod set_ops;
pub(crate) mod union_stream;
/// A select item's alias written without `AS`.
pub(crate) mod select_aliases;
pub(crate) mod search_cycle;
pub(crate) mod select_sets;
pub(crate) mod kept_rows;
/// The branches of a set operation, one at a time.
pub(crate) mod set_branches;
pub mod statement_snapshot;
/// A query's rows, held as they were answered and decoded some at a time.
pub(crate) mod row_pieces;
/// The row versions an `ALTER TABLE` writes again.
mod rewritten_rows;
pub mod subquery;
pub(crate) mod output_types;
pub(crate) mod own_temporaries;
pub(crate) mod temp_views;
pub(crate) mod type_changes;
pub(crate) mod wire_types;
pub(crate) mod subquery_rows;
pub(crate) mod subquery_operands;
pub mod type_modifier;
/// Table-level and composite `UNIQUE` constraints.
pub mod unique_key;
pub mod window;
pub mod views;
pub mod view_marks;
pub mod view_settings;
pub(crate) mod view_targets;
pub(crate) mod whole_clauses;
pub(crate) mod read_as;
pub mod vector_sql;
pub mod analytics;
pub(crate) mod applied_names;
pub mod rollups;
pub mod declared_partitions;
pub mod publications;
pub mod sequence_catalog;
/// How far the counters without a row of their own got, for a next leader.
#[cfg_attr(not(feature = "sharding_raft"), allow(dead_code))]
pub(crate) mod serial_records;
pub mod functions;
pub(crate) mod routine_settings;
pub(crate) mod run_form;
pub(crate) mod call_scope;
pub(crate) mod call_sites;
pub(crate) mod stored_calls;
pub(crate) mod plpgsql_inline;
pub(crate) mod plpgsql_conditions;
pub(crate) mod plpgsql_types;
pub(crate) mod plpgsql_statements;
pub(crate) mod plpgsql_cursors;
pub mod triggers;
pub mod merge;
pub mod policies;
pub(crate) mod zoned;
pub mod privileges;
pub mod routine_rights;

#[cfg(test)]
mod catalogue_mark_tests;

#[cfg(test)]
mod rename_column_tests;

#[cfg(test)]
mod alter_declaration_tests;

#[cfg(test)]
mod fk_partition_tests;

#[cfg(test)]
mod fk_composite_tests;

#[cfg(test)]
mod rename_column_crash_tests;

pub(crate) mod column_declarations;

#[cfg(feature = "s3_backup")]
pub mod backup_exec;
/// `BACKUP`, `RESTORE` and `SHOW BACKUPS`, behind the `s3_backup` feature.
#[cfg(feature = "s3_backup")]
pub mod lexer_backup;
