pub mod auto_compact;
#[cfg(feature = "s3_backup")]
pub mod backup;
pub mod bulk_load;
#[cfg(feature = "columnar")]
pub mod columnar;
pub mod compression;
#[cfg(test)]
mod compression_tests;
pub mod cancel;
pub mod notice;
/// Hash partitioning's routing hash and range map; not wired in yet.
pub mod partition;
pub mod sync_audit;
/// Ownership hooks on every path that stamps a row: no-ops without the
/// `sharding` feature (sharding-plan.md B0.7).
pub mod shard_hooks;
/// The GPL hook traits licensed tenancy and placement plug into; their
/// defaults are today's behaviour (sharding-plan.md §10).
pub mod policy_hooks;
/// The features a hosted service switches per database, where a table or a
/// routine that uses one is made.
pub mod feature_gate;
pub mod ledger_hooks;
pub mod column_crypto;
pub mod fips;
/// A shard's side of sharding; dormant until `--role shard`.
#[cfg(feature = "sharding")]
pub mod shard;
/// Crash images, failpoints and the index twin suites through restarts
/// and power cuts (persistent-indexes design §11). Public only under the
/// test-only `index_store_failpoints` feature, for the compat suites.
#[cfg(any(test, feature = "index_store_failpoints"))]
#[doc(hidden)]
pub mod power_loss;
#[cfg(test)]
mod downgrade_tests;
pub mod database;
pub mod db_type;
pub mod filter;
pub mod framed_log;
/// Frozen hashes for anything persisted (in-tree XXH64; rapidhash for GIN items).
pub mod hash;
pub mod helpers;
pub mod introspect;
pub mod jsonb;
pub mod vector;
pub mod vector_graph;
/// `search_text` columns: lexemes, typos, ranking, the statement rewrite.
pub mod search;
/// The embedding model a semantic `search_text` column is searched with.
pub mod semantic;
/// PREVIEW: `LANGUAGE javascript` scalar functions, run by QuickJS-ng.
pub mod js;
#[cfg(feature = "logical_replication")]
pub mod cdc;
#[cfg(feature = "logical_replication")]
pub mod cdc_spool;
#[cfg(feature = "logical_replication")]
pub mod cdc_large;
pub mod json_text;
pub mod log_writer;
/// One-way import of a live PostgreSQL database, behind the `pg_import`
/// feature.
#[cfg(feature = "pg_import")]
pub mod migrate;
pub mod mock_helpers;
pub mod mock_table;
/// Room for large statements: they wait for memory, or are refused.
pub mod large_memory;
/// `--memory-limit`: end a statement before the kernel ends the server.
pub mod memory_guard;
/// The stack that is left, for everything that calls itself.
pub mod stack_limit;
/// Sockets are answered while statements compute.
pub mod pulse;
/// A database's own limits, the same on every front end.
pub mod tenant_limits;
/// Connections that have not logged in yet.
pub mod arrivals;
/// Large commands still being received are counted, and may be closed.
pub mod receive;
/// What sessions keep (prepared statements, variables) has a total.
pub(crate) mod kept;
pub mod mvcc;
pub mod pg_ops;
pub mod pg_types;
pub mod range_ops;
pub mod processor;
pub mod pos_io;
pub mod sync_path;
/// What ran recently and what it cost, behind the `query_stats` feature.
#[cfg(feature = "query_stats")]
pub mod query_stats;
/// Cutting statement text at a secret, for every surface that keeps one.
pub mod redact;
pub mod row;
/// What a role's statement may open, asked again where a table is opened.
pub(crate) mod rights;
pub mod rql;
pub mod similar_to;
/// Dates and timestamps in PostgreSQL's spellings besides ISO.
pub mod date_input;
/// The transaction's and the statement's start, which `now()` and
/// `statement_timestamp()` read.
pub mod session_zone;
pub mod statement_clock;
/// A counter many threads add to without sharing a cache line.
pub mod striped;
/// The shared quote-aware scanner, and escape/dollar-string normalisation.
pub mod sql_scan;
pub mod index;
/// Persistent indexes; phase 0 has only the write gate's proofs.
pub mod index_store;
#[cfg(feature = "kv_cache")]
pub mod kv_cache;
/// Listener plumbing for the ports served beside SQL.
#[cfg(any(feature = "kv_cache", feature = "broker"))]
pub mod listen;
/// The message broker (docs/broker.md).
#[cfg(feature = "broker")]
pub mod broker;
/// Several storage directories for one database, behind the `storage_pools`
/// feature.
#[cfg(feature = "storage_pools")]
pub mod storage;
pub mod storage_providers;
pub mod support_types;
pub mod text_search;
/// A fixed-record file torn by a power cut is cut back before the log replays.
#[cfg(feature = "tde")]
pub mod tde;
pub mod torn_tail;
pub mod tokenizer;
pub mod vacuum;
/// `--scrub-interval-hours`: every row read back on a schedule.
pub mod scrub;
/// `--storage-check`: what the data directories are mounted on, at start.
pub mod storage_check;
/// What a clean stop hands to the next start, in a file used once.
#[cfg(any(feature = "kv_cache", feature = "query_stats"))]
pub mod warm_file;
/// `--write-min-free`: refuse writes before the data disk fills.
pub mod tenant_quota;
pub mod temp_files;
pub mod write_floor;
/// `rdb_verify_table` / `rdb_verify_database`: read back and cross-check.
pub mod verify;
/// Per-row CRCs in `<table>_crc.db` (`--data-checksums`).
pub mod row_checksums;
pub mod set_aside;
pub mod value_codec;
pub mod wal;
