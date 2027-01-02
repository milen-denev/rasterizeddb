// The library's limit (`lib.rs`): the native listener's server is
// instantiated here with the database's handler, and proving its futures
// `Send` runs as deep as the library's own.
#![recursion_limit = "512"]

use std::env;

/// On musl (the static Linux build the Alpine image runs) the system
/// allocator is musl's own, which serialises a many-threaded server on one
/// lock. mimalloc is already linked for the memory pool, so every allocation
/// goes there instead. glibc builds keep glibc's malloc, which the allocator
/// tuning in `lib.rs` (`mallopt`, `malloc_trim`) is written for.
#[cfg(target_env = "musl")]
mod musl_allocator {
    use std::alloc::{GlobalAlloc, Layout};

    use libmimalloc_sys::{mi_free, mi_malloc_aligned, mi_realloc_aligned, mi_zalloc_aligned};

    struct Mimalloc;

    // SAFETY: each method forwards to mimalloc's aligned API with the
    // layout's size and alignment, which is what GlobalAlloc requires; a
    // pointer is only ever freed or resized by the allocator that made it.
    unsafe impl GlobalAlloc for Mimalloc {
        unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
            unsafe { mi_malloc_aligned(layout.size(), layout.align()) as *mut u8 }
        }
        unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
            unsafe { mi_zalloc_aligned(layout.size(), layout.align()) as *mut u8 }
        }
        unsafe fn dealloc(&self, ptr: *mut u8, _layout: Layout) {
            unsafe { mi_free(ptr as *mut _) }
        }
        unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
            unsafe { mi_realloc_aligned(ptr as *mut _, new_size, layout.align()) as *mut u8 }
        }
    }

    #[global_allocator]
    static GLOBAL: Mimalloc = Mimalloc;
}

use clap::Parser;

use log::LevelFilter;
use rasterizeddb_core::{
    BATCH_SIZE, MAX_PERMITS_THREADS, cache::query_cache, core::database::Database,
};
use tokio::runtime::Builder;

use clap::ValueEnum;
use rasterizeddb_core::simds::cpu::SimdRequest;
use rasterizeddb_core::configuration::Configuration;

/// S3 backup and restore flags. Off by default and absent from the binary
/// entirely without the feature.
#[cfg(feature = "s3_backup")]
mod backup_args;

/// PostgreSQL import flags. Off by default and absent from the binary entirely
/// without the feature.
#[cfg(feature = "pg_import")]
mod pg_import_args;

/// Redis-compatible key/value store flags.
#[cfg(feature = "kv_cache")]
mod kv_args;
#[cfg(feature = "broker")]
mod broker_args;
mod shard_args;
/// `--kv-warm-restart` and `--stats-warm-restart`.
#[cfg(any(feature = "kv_cache", feature = "query_stats"))]
mod warm_args;

#[derive(Clone, Debug, ValueEnum)]
enum PgTlsMode {
    /// No TLS. Uses cleartext only.
    Disable,
    /// Use TLS if client requests it (SSLRequest), otherwise allow cleartext.
    Prefer,
    /// Require TLS (reject cleartext StartupMessage).
    Require,
}
#[derive(Clone, Debug, ValueEnum)]
enum Protocol {
    /// Custom rastcp protocol (existing default)
    Rastcp,
    /// PostgreSQL wire protocol (pgwire) for network-level Postgres compatibility
    Pgwire,
    /// Both at once, on one catalogue: the `--pg-*` flags configure the
    /// PostgreSQL listener and the `--rdb-*` flags the native one. They share
    /// the role catalogue, which the PostgreSQL side seeds first, so its
    /// `--pg-user`/`--pg-password` log in on either protocol (under
    /// `--pg-auth scram-sha-256`: the native protocol answers SCRAM only)
    #[value(alias = "all")]
    Both,
}

#[derive(Parser, Debug)]
#[command(
    name = "rasterizeddb_core",
    version = rasterizeddb_core::VERSION,
    about = "RasterizedDB Core Server"
)]
struct Args {
    /// Database location directory path (default: none, required)
    #[arg(long, value_name = "PATH")]
    location: Option<String>,

    /// Batch size for processing (default: 10_000)
    #[arg(long = "batch-size", alias = "batch_size", value_name = "N")]
    batch_size: Option<usize>,

    /// Number of concurrent worker threads (default: 16)
    #[arg(
        long = "concurrent-threads",
        alias = "concurrent_threads",
        value_name = "N"
    )]
    concurrent_threads: Option<usize>,

    /// Whether a commit waits for its fdatasync (default: on)
    ///
    /// PostgreSQL's `synchronous_commit`, and the same trade. `off` lets a
    /// commit return once its records are in the page cache, leaving the sync
    /// to the log writer.
    ///
    /// The bytes are in the kernel's cache, not the server's, so this process
    /// dying loses nothing — only an OS crash or a power loss can, and then
    /// only the last `--wal-writer-delay-ms` of transactions. It cannot corrupt
    /// the database either way: what is lost is whole transactions off the end
    /// of the log, never part of one.
    ///
    /// A session can override it for itself with `SET synchronous_commit = off`,
    /// and it can be changed on a running server with
    /// `SET CONFIG wal.synchronous_commit = off`.
    #[arg(
        long = "synchronous-commit",
        alias = "synchronous_commit",
        value_name = "on|off"
    )]
    synchronous_commit: Option<String>,

    /// How long an asynchronous commit may go unsynced, in milliseconds
    /// (default: 200)
    ///
    /// The bound on what `--synchronous-commit off` can lose. Ignored while
    /// synchronous commit is on, because nothing is then left for the writer.
    #[arg(
        long = "wal-writer-delay-ms",
        alias = "wal_writer_delay_ms",
        value_name = "MS"
    )]
    wal_writer_delay_ms: Option<u64>,

    /// Whether statements are recorded for `SHOW QUERIES`, `SHOW QUERY STATS`
    /// and `pg_stat_statements` (default: on)
    ///
    /// Off, a statement skips the record: no redaction, normalisation or hash
    /// of its text, and no turn at the one lock every statement on the server
    /// otherwise takes. Nothing else changes; what a statement answers is the
    /// same either way. It can be changed on a running server with
    /// `SET CONFIG query_stats.enabled = off`.
    #[cfg(feature = "query_stats")]
    #[arg(long = "query-stats", alias = "query_stats", value_name = "on|off")]
    query_stats: Option<String>,

    /// Whether tables and partitions whose pointer slots are mostly dead are
    /// compacted (`VACUUM FULL`) without being asked (default: on)
    ///
    /// Pointer slots are given back only by a compaction; plain `VACUUM`
    /// reuses row bytes, not slots. A table or partition is due when it has at
    /// least `--auto-compact-min-slots` slots and either its slots are
    /// `--auto-compact-ratio` times its live rows or `--auto-compact-dead-fraction`
    /// of them are dead. A busy one is skipped, never waited for. Every
    /// `--auto-compact-*` flag is the starting value of the hot
    /// `SET CONFIG auto_compact.*` key of the same name.
    #[arg(long = "auto-compact", alias = "auto_compact", value_name = "on|off")]
    auto_compact: Option<String>,

    /// Whether texts are embedded for `search_text` columns declared
    /// `semantic` (default: on). Off, nothing is embedded: such a column is
    /// searched by its words, and its texts are embedded once this is on
    /// again. The starting value of the hot `SET CONFIG semantic.enabled`.
    #[arg(long = "semantic", value_name = "on|off")]
    semantic: Option<String>,

    /// Where the semantic model's files are (`model.safetensors`,
    /// `tokenizer.json`, `config.json`). Default: `share/rasterizeddb/model`
    /// beside the binary's directory, then `model` in it, then
    /// `/usr/share/rasterizeddb/model`; the environment's
    /// `RDB_SEMANTIC_MODEL_DIR` is read before those. Without the files the
    /// server runs and semantic columns are searched by their words.
    #[arg(long = "semantic-model-dir", value_name = "DIR")]
    semantic_model_dir: Option<String>,

    /// Texts embedded at once (default: half the cores). The starting value
    /// of the hot `SET CONFIG semantic.threads`.
    #[arg(long = "semantic-threads", value_name = "N")]
    semantic_threads: Option<usize>,

    /// Whether the semantic model computes every product in `f32`, as it was
    /// published (default: off). Off, its large products are made from
    /// eight-bit numbers: nearly twice as fast, and a vector moves by about
    /// a thousandth of its length. The starting value of the hot
    /// `SET CONFIG semantic.exact`.
    #[arg(long = "semantic-exact", value_name = "on|off")]
    semantic_exact: Option<String>,

    /// PREVIEW. Whether functions written in JavaScript (`CREATE FUNCTION …
    /// LANGUAGE javascript`) can be created and called (default: off). The
    /// starting value of the hot `SET CONFIG js.enabled`.
    #[arg(long = "js", value_name = "on|off")]
    js: Option<String>,

    /// Whether the server log keeps the values written into a statement's
    /// text when it logs one (a failed statement, a describe gap). `off`
    /// blanks every string literal, as a hosted server needs: the operator's
    /// log must not hold the customer's rows. Default: on.
    #[arg(long = "log-statement-values", value_name = "on|off")]
    log_statement_values: Option<String>,

    /// The `statement_timeout` a pgwire session starts with, in milliseconds
    /// (default: 0, none). A runaway query then fails with SQLSTATE 57014
    /// instead of holding its locks and memory for ever. A session can still
    /// set its own (`SET statement_timeout`, the startup packet, a role
    /// setting), and a tenant's cap bounds both.
    #[arg(long = "statement-timeout-ms", value_name = "MS")]
    statement_timeout_ms: Option<u64>,

    /// Whether a new table keeps a CRC of every row it writes, in
    /// `<table>_crc.db`, which `rdb_verify_*` and `VERIFY BACKUP` check
    /// (default: off; docs/data-checksums.md). Costs a 16-byte logged write
    /// per row written, and turns off the in-place column update for those
    /// tables. Tables created before keep none.
    #[arg(long = "data-checksums", value_name = "on|off")]
    data_checksums: Option<String>,
    /// Whether a scan compares every row it reads with its checksum, on a
    /// table that keeps them (`--data-checksums`), and fails the statement
    /// with XX001 instead of serving a row whose bytes changed on disk
    /// (default: off; docs/data-checksums.md). Costs one more read of each row
    /// whole and its CRC, and a read of the checksum entries per batch. The
    /// mission-critical profile sets it. `SET CONFIG data_checksums.verify`.
    #[arg(long = "data-checksums-verify", value_name = "on|off")]
    data_checksums_verify: Option<String>,
    /// Whether reclamation frees a deleted version that no live snapshot can
    /// see, rather than only those deleted before the oldest live snapshot
    /// began (default: off; docs/mvcc.md). Off, one long transaction holds
    /// back the space of every version deleted while it runs. Costs a copy of
    /// each snapshot while it lives and a pass over the live snapshots per
    /// version the older rule would hold. The mission-critical profile sets
    /// it. `SET CONFIG vacuum.precise_horizon`.
    #[arg(long = "vacuum-precise-horizon", value_name = "on|off")]
    vacuum_precise_horizon: Option<String>,
    /// Whether a row the scrub finds damaged is rewritten from a replication
    /// peer's copy: the peer's row with the same length and checksum, written
    /// back through the log and read again (default: off; docs/data-checksums.md).
    /// Needs `--data-checksums` and peers. Costs a read of the table on the
    /// peer for each table with damage. The mission-critical profile sets it.
    /// `SET CONFIG scrub.repair_from_peers`.
    #[arg(long = "repair-from-peers", value_name = "on|off")]
    repair_from_peers: Option<String>,

    /// Named sets of defaults, comma-separated (default: none):
    /// mission-critical, high-availability, throughput, analytics, hosted,
    /// development. `--list-profiles` says what each sets and why
    /// (docs/profiles.md). A flag given explicitly keeps its value, except
    /// against a setting the profile requires, which refuses to start; two
    /// profiles that disagree on a setting refuse to combine.
    #[arg(long = "profile", value_name = "NAME")]
    profile: Option<String>,

    /// Shorthand for `--profile mission-critical`.
    #[arg(long = "mission-critical", default_value_t = false)]
    mission_critical: bool,

    /// Print every profile, what it sets and why, and exit. With `--json`,
    /// as JSON (what the hosted portal reads).
    #[arg(long = "list-profiles", default_value_t = false)]
    list_profiles: bool,

    /// With `--list-profiles`: JSON instead of text (alone, nothing).
    ///
    /// Not a field named `json`: clap names an argument by its field, and the
    /// flattened `--pg-import-json` is `json` already; sharing the id made
    /// every start without `--list-profiles` fail.
    #[arg(long = "json", default_value_t = false)]
    list_profiles_json: bool,

    /// Serve `/livez`, `/readyz` and `/metrics` (Prometheus) over HTTP at
    /// this address (default: off). `/readyz` answers 503 until the server
    /// has started, from the moment it is told to stop, and while a log is
    /// poisoned or, under strict replication, too few peers stream. No
    /// authentication: bind it to loopback or a management network.
    #[cfg(feature = "ops_http")]
    #[arg(long = "ops-listen", value_name = "ADDR:PORT")]
    ops_listen: Option<std::net::SocketAddr>,

    /// What `SERIALIZABLE` means: `ssi` (default) detects read/write
    /// dependencies among serializable transactions and fails one with
    /// 40001 rather than let write skew commit; `snapshot` runs the level
    /// as `REPEATABLE READ`, as releases before 1.2 did, with none of the
    /// tracking.
    #[arg(long = "serializable", value_name = "ssi|snapshot", default_value = "ssi")]
    serializable: String,

    /// Megabytes of committed changes one logical replication slot may hold
    /// in memory for a consumer that is behind (default: 256). Past it a
    /// durable slot reads from its on-disk spool until the consumer catches
    /// up; a temporary slot is invalidated.
    #[cfg(feature = "logical_replication")]
    #[arg(long = "replication-slot-memory-mb", value_name = "MB", default_value_t = 256)]
    replication_slot_memory_mb: usize,

    /// `off` builds every vector index's graph from the rows at each open.
    /// `on` (the default) saves its shape beside the table
    /// (`<table>.<index>.hnsw`) and reads it back, confirming each node
    /// against its row.
    #[arg(long = "vector-index-cache", value_name = "on|off", default_value = "on")]
    vector_index_cache: String,

    /// `on` keeps a vector index's vectors in memory at one byte an element
    /// instead of four (a scale per row): a quarter of the memory, at a
    /// small cost in which rows a search proposes. The rows it proposes are
    /// still ordered by their exact distances. `off` (the default) keeps
    /// them whole. Read when an index is built or opened.
    #[arg(long = "vector-index-quantize", value_name = "on|off", default_value = "off")]
    vector_index_quantize: String,

    /// `off` hands every row of an un-indexed `ORDER BY distance LIMIT k`
    /// to the sort. `on` (the default) has the scan leave out rows it
    /// already knows are not among the `k` nearest.
    #[arg(long = "vector-nearest-scan", value_name = "on|off", default_value = "on")]
    vector_nearest_scan: String,

    /// `on` (the default): a `search_text` column's index also keeps what
    /// ranks its rows (per word, the rows having it and how often), in
    /// memory and in a `.rnk` file beside the table, so `ORDER BY
    /// search_score() DESC LIMIT k` reads only the best rows. `off` keeps
    /// none of it, and such a search reads every row that matches. Read
    /// when an index is built or opened; turning it on builds the indexes
    /// of `search_text` columns again at the next start.
    #[arg(long = "search-rank-index", value_name = "on|off", default_value = "on")]
    search_rank_index: String,

    /// Seconds between two looks at every table and open partition (default: 60)
    #[arg(long = "auto-compact-interval-secs", value_name = "SECS")]
    auto_compact_interval_secs: Option<u64>,

    /// Pointer slots a table or partition has before it can be due at all
    /// (default: 2048)
    #[arg(long = "auto-compact-min-slots", value_name = "N")]
    auto_compact_min_slots: Option<u64>,

    /// Due when the slots are this many times the live rows, an update-heavy
    /// table's shape (default: 8; 0 turns this rule off)
    #[arg(long = "auto-compact-ratio", value_name = "N")]
    auto_compact_ratio: Option<u64>,

    /// Due when this fraction of the slots is dead, a retention table's
    /// shape (default: 0.25; 0 turns this rule off)
    #[arg(long = "auto-compact-dead-fraction", value_name = "0..1")]
    auto_compact_dead_fraction: Option<f64>,

    /// The dead-fraction rule applies only to a table or partition of at most
    /// this many slots, bounding how long it stops one (default: 131072, about
    /// 2 s; 0 is no limit)
    #[arg(long = "auto-compact-dead-fraction-max-slots", value_name = "N")]
    auto_compact_dead_fraction_max_slots: Option<u64>,

    /// Least seconds between two automatic compactions of one table or
    /// partition (default: 600)
    #[arg(long = "auto-compact-cooldown-secs", value_name = "SECS")]
    auto_compact_cooldown_secs: Option<u64>,

    /// Percent of its time a table may spend stopped by automatic
    /// compaction: a quick run is followed by a shorter wait than the
    /// cooldown (default: 2; 0 always waits the cooldown)
    #[arg(long = "auto-compact-time-share-pct", value_name = "PCT")]
    auto_compact_time_share_pct: Option<u64>,

    /// How long an automatic compaction retries the log checkpoint, its table
    /// stopped, before cutting the files without one (default: 250; 0 never
    /// checkpoints and never cuts them, so the pointer file only grows)
    #[arg(long = "auto-compact-checkpoint-wait-ms", value_name = "MS")]
    auto_compact_checkpoint_wait_ms: Option<u64>,

    /// glibc malloc arenas, a low-memory mode (default: 0, glibc's own, 8 per
    /// core)
    ///
    /// Fewer arenas keep less freed memory per thread and cost throughput
    /// under concurrency, since allocating threads share their locks.
    /// Measured at 16 clients against the default: 4 arenas -20% point reads
    /// and -12% inserts for -16% RSS; 1 arena -61% and -53% for -11%.
    #[arg(long = "malloc-arenas", alias = "malloc_arenas", value_name = "N")]
    malloc_arenas: Option<usize>,

    /// Log bytes between checkpoints (default: 67108864, 64 MiB)
    ///
    /// A checkpoint flushes every data file and discards the log. Larger
    /// means fewer checkpoints and a longer replay after a crash.
    #[arg(long = "wal-checkpoint-bytes", alias = "wal_checkpoint_bytes", value_name = "N")]
    wal_checkpoint_bytes: Option<u64>,

    /// KiB of zeros the log is extended by ahead of its appends (default: 1024, 0 = off)
    ///
    /// A commit then syncs blocks the log already owns instead of growing
    /// the file, which about halves the sync on ext4. Costs up to this much
    /// disk per log, and each chunk of log is written twice.
    #[arg(long = "wal-prealloc-kb", alias = "wal_prealloc_kb", value_name = "KB")]
    wal_prealloc_kb: Option<u64>,

    /// Start past a damaged log, losing what follows the damage (one start; never saved)
    ///
    /// A log with a record that fails its checks and whole records after it
    /// is damage, not the torn tail of a crash, and the start refuses: it
    /// names the log, the byte and the commits after it. With this flag the
    /// records before the damage are replayed and everything from it on is
    /// dropped, and an ERROR says what went. Writes after the damage that had
    /// reached the data files may survive in part, so the result is not a
    /// clean point in time: check it. Restore from a backup instead when the
    /// commits matter; copy the log first.
    #[arg(long = "wal-truncate-damaged", alias = "wal_truncate_damaged")]
    wal_truncate_damaged: bool,

    /// Logging level off, error, warn, info, debug, trace (default: error)
    #[arg(long = "log-level", alias = "log_level", value_name = "LEVEL")]
    log_level: Option<LevelFilter>,

    /// The most partitions a derived open budget allows, across tables
    /// (default: 4096; `partition.max_open`). The start raises the soft
    /// open-file limit for it, ten descriptors a partition over a 2,048
    /// reserve, within the hard limit. `RDB_PARTITION_MAX_OPEN` sets it when
    /// the flag is not given.
    #[arg(long = "partition-max-open", value_name = "N")]
    partition_max_open: Option<usize>,

    /// How many databases open at once when the server starts. 0 (the
    /// default) decides from the cores and the memory, 8 at most; 1 opens
    /// them one after the other, as through 1.2.9. The default database
    /// opens first and alone, and those that share a storage location or
    /// have key/value stores open in turn.
    #[arg(long = "open-parallel", value_name = "N", default_value_t = 0)]
    open_parallel: usize,

    /// How long a starting server reads what each database's first statement
    /// needs of its catalogue (types, domains, views, functions, triggers and
    /// grants) before it serves, in milliseconds. What is not read by then is
    /// read while it serves. 0 serves at once.
    #[arg(long = "warm-ready-wait-ms", value_name = "MILLISECONDS", default_value_t = 1000)]
    warm_ready_wait_ms: u64,

    /// Cache size in number of entries (default: 100_000)
    #[arg(long = "cache-size", alias = "cache_size", value_name = "N")]
    cache_size: Option<usize>,

    /// Enable or disable cache (default: false)
    #[arg(long = "enable-cache", alias = "enable_cache", value_name = "BOOL")]
    enable_cache: Option<bool>,

    /// Keep large buffers out of the kernel's hands between statements
    /// (default: false).
    ///
    /// Worth 1.4x on a single large scan and nothing at all on point lookups;
    /// costs about 15% when several clients run large scans at once. See
    /// `rasterizeddb_core::tune_allocator` for why it is a trade rather than a
    /// win, and what would remove the need for it. Off, glibc's thresholds
    /// are fixed at 32 and 4 MiB instead (`bound_allocator`: left to
    /// ratchet, its arenas kept their high-water marks);
    /// `RDB_BOUND_ALLOCATOR=0` leaves glibc's own behaviour.
    #[arg(long = "tune-allocator", alias = "tune_allocator", value_name = "BOOL")]
    tune_allocator: Option<bool>,

    /// Instruction set for the SIMD kernels: auto, avx512, avx2 or scalar
    /// (default: auto, the best this CPU supports).
    ///
    /// An explicit level the CPU cannot run refuses to start rather than
    /// quietly falling back. `avx2` on an AVX-512 machine is how to measure
    /// what an AVX2-only server (such as the i5-10400 in production) will do.
    #[arg(long = "simd", value_name = "LEVEL")]
    simd: Option<SimdRequest>,

    /// Drop rows a WHERE clause cannot match before fetching them, a batch at
    /// a time, using SIMD compares on fixed-width columns (default: true).
    #[arg(long = "scan-prefilter", alias = "scan_prefilter", value_name = "BOOL")]
    scan_prefilter: Option<bool>,

    /// Run an in-memory database (no files are created).
    /// Master switch for the bit-level filter index.
    #[arg(long = "filter", alias = "filter_enabled", value_name = "BOOL")]
    filter_enabled: Option<bool>,

    /// Index rows that predate the filter when a table opens.
    #[arg(
        long = "filter-backfill",
        alias = "filter_backfill",
        value_name = "BOOL"
    )]
    filter_backfill: Option<bool>,

    /// Skip the candidate mask when it would prune less than this fraction.
    #[arg(long = "filter-min-pruning-ratio", value_name = "0..1")]
    filter_min_pruning_ratio: Option<f64>,

    /// Seconds between filter checkpoints by the maintenance task.
    #[arg(long = "filter-checkpoint-secs", value_name = "N")]
    filter_checkpoint_secs: Option<u64>,

    /// What an open does with the B-tree, hash and path indexes:
    /// load the `snapshot` a clean shutdown, `rdb_index_checkpoint` or the
    /// idle checkpoint wrote (the default), or `rebuild` them from rows
    /// (docs/persistent-indexes.md §4). The startup value of `SET CONFIG
    /// index_snapshot.index_storage`; it must be set here for the opens at
    /// startup to load.
    #[arg(long = "index-storage", value_name = "rebuild|snapshot")]
    index_storage: Option<String>,

    /// Where B-tree, hash and path indexes keep their entries (default:
    /// memory)
    ///
    /// `memory` holds every entry in RAM, as always. `hybrid` and `disk` keep
    /// them in sorted files beside the table, searched through a block cache,
    /// with only recent changes in memory: `hybrid` with a large cache and
    /// memory part, `disk` with small ones. Takes effect for tables opened
    /// after it is set; a paged index is rebuilt at every open
    /// (docs/disk-indexes.md).
    #[arg(long = "index-residency", value_name = "memory|hybrid|disk")]
    index_residency: Option<String>,

    /// The paged indexes' block cache, in MiB, shared by every table
    /// (default: 1024 for hybrid, 64 for disk)
    #[arg(long = "index-cache-mb", value_name = "MIB")]
    index_cache_mb: Option<u64>,

    /// The memory part each paged index holds before writing it out as a
    /// run, in MiB (default: 256 for hybrid, 16 for disk)
    #[arg(long = "index-delta-mb", value_name = "MIB")]
    index_delta_mb: Option<u64>,

    /// Floor on fingerprint bits per row (4..16).
    #[arg(long = "filter-min-f", value_name = "N")]
    filter_min_f: Option<u8>,

    /// Fingerprint bits used before a column's cardinality is known.
    #[arg(long = "filter-default-f", value_name = "N")]
    filter_default_f: Option<u8>,

    /// Ceiling on fingerprint bits per row (4..16). Higher costs storage and
    /// buys a lower false-positive rate.
    #[arg(long = "filter-max-f", value_name = "N")]
    filter_max_f: Option<u8>,

    /// Largest row fraction an equality predicate may match and still be worth
    /// indexing.
    #[arg(long = "filter-min-selectivity", value_name = "0..1")]
    filter_min_selectivity: Option<f64>,

    /// Tables smaller than this are not indexed.
    #[arg(long = "filter-min-table-rows", value_name = "N")]
    filter_min_table_rows: Option<u64>,

    /// Maintain per-zone min/max bounds for range pruning.
    #[arg(long = "filter-zone-bounds", value_name = "BOOL")]
    filter_zone_bounds: Option<bool>,

    /// Maintain a per-superzone span summary. Cuts how many index bytes a probe
    /// streams; does not change how many rows it fetches.
    #[arg(long = "filter-bloom", value_name = "BOOL")]
    filter_bloom: Option<bool>,

    /// Store a JSON/JSONB column by taking its documents apart into a table of
    /// their own, instead of storing each document as bytes. Default: off.
    ///
    /// Shredding makes a document's fields ordinary typed columns, which the
    /// filter index can prune on directly — worth having when documents share a
    /// small, stable set of keys. It cannot hold documents whose *keys are
    /// data*: the table grows a column per distinct key and each new one
    /// rewrites every row, so such a column loads quadratically.
    ///
    /// Only affects columns created from now on; what an existing column is, is
    /// recorded in its schema.
    #[arg(
        long = "json-shadow-tables",
        alias = "json_shadow_tables",
        value_name = "BOOL"
    )]
    json_shadow_tables: Option<bool>,

    /// Settle long-finished transaction outcomes, at open and while running.
    /// Default: on. `false` (or `RASTERIZEDDB_SETTLE_STATUS=0`) is the kill
    /// switch.
    ///
    /// The status log keeps two bits per transaction in memory. Settling
    /// replaces everything below the oldest running transaction and the oldest
    /// open snapshot with a compact record of the transactions that did *not*
    /// commit, and keeps a bitmap only for the window still in play — so
    /// memory stops growing with every transaction ever run (≈ 120 KiB instead
    /// of 4 MiB at 12 million). Answers are identical either way. A summary is
    /// kept in a sidecar file (`db_transactions.status.settled`) so the next
    /// open need not reread the history. The status file itself is never
    /// rewritten or truncated: builds without settling, and older builds,
    /// ignore the sidecar and read the file as always.
    #[arg(
        long = "settle-status-at-open",
        alias = "settle_status_at_open",
        value_name = "BOOL"
    )]
    settle_status_at_open: Option<bool>,

    #[arg(long = "in-memory", alias = "in_memory", default_value_t = false)]
    in_memory: bool,

    /// Server protocol to use: rastcp, pgwire or both (default: rastcp)
    #[arg(long, value_enum, default_value_t = Protocol::Rastcp)]
    protocol: Protocol,

    /// pgwire listen address (default: 127.0.0.1)
    #[arg(long = "pg-addr", default_value = "127.0.0.1")]
    pg_addr: String,

    /// pgwire listen port (default: 5432)
    #[arg(long = "pg-port", default_value_t = 5432)]
    pg_port: u16,

    /// Also serve the PostgreSQL protocol on a unix socket in this directory,
    /// named `.s.PGSQL.<pg-port>` as every PostgreSQL client expects: libpq,
    /// psql and tokio-postgres connect with `host=<DIR> port=<pg-port>`.
    ///
    /// No TLS on it: an `SSLRequest` is answered "no" whatever `--pg-tls`
    /// says, as PostgreSQL does. Its permissions and group are
    /// `--socket-mode` and `--socket-group`. The whole path, file name
    /// included, has to fit a socket address: about 107 bytes on Linux.
    #[arg(long = "pg-socket-dir", value_name = "DIR")]
    pg_socket_dir: Option<std::path::PathBuf>,

    /// `off` serves the PostgreSQL protocol on `--pg-socket-dir` alone, with no
    /// TCP port open. Default `on`.
    #[arg(long = "pg-tcp", value_name = "on|off", default_value = "on")]
    pg_tcp: String,

    /// How callers on `--pg-socket-dir` authenticate: trust, password, md5,
    /// scram-sha-256, or peer — a role may log in without a password when its
    /// name is the operating-system user connecting, as the kernel reports it.
    /// Defaults to `--pg-auth`. trust is refused on a socket that admits users
    /// outside its owner and group.
    #[arg(long = "pg-socket-auth", value_name = "METHOD")]
    pg_socket_auth: Option<String>,

    /// pgwire TLS mode (default: require)
    #[arg(long = "pg-tls", value_enum, default_value_t = PgTlsMode::Require)]
    pg_tls: PgTlsMode,

    /// TLS key exchange for every listener and outgoing connection:
    /// `hybrid` (default: ML-KEM-768 + X25519 first, classical for clients
    /// that lack it), `pq-only` (refuse clients without ML-KEM) or `classic`
    /// (no post-quantum protection). Default from RDB_TLS_KEY_EXCHANGE.
    #[arg(long = "tls-key-exchange", value_name = "hybrid|pq-only|classic")]
    tls_key_exchange: Option<String>,

    /// Path to PEM-encoded TLS certificate chain for pgwire (optional)
    #[arg(long = "pg-cert", value_name = "PATH")]
    pg_cert: Option<String>,

    /// Path to PEM-encoded TLS private key for pgwire (optional)
    #[arg(long = "pg-key", value_name = "PATH")]
    pg_key: Option<String>,

    /// PEM CA certificates that client certificates are verified against.
    /// Set, a client may log in with a certificate (`--pg-auth cert`): as
    /// the role its subject common name names, or the role `--pg-cert-map`
    /// gives its fingerprint.
    #[arg(long = "pg-client-ca", value_name = "PATH")]
    pg_client_ca: Option<String>,

    /// Lines `<sha256 fingerprint hex> <role>`: which role each client
    /// certificate logs in as under `--pg-auth cert`, ahead of its CN.
    #[arg(long = "pg-cert-map", value_name = "PATH")]
    pg_cert_map: Option<String>,

    /// How pgwire connections authenticate: trust, password, md5 or
    /// scram-sha-256 (default).
    #[arg(long = "pg-auth", default_value = "scram-sha-256")]
    pg_auth: String,

    /// Database a connection reaches when it names none, and the one that lives
    /// in the location directory itself rather than a subdirectory of it.
    #[arg(long = "pg-default-db", default_value = "postgres")]
    pg_default_db: String,

    /// Role created when the role catalogue is empty, so a fresh database can
    /// be connected to at all.
    #[arg(long = "pg-user", default_value = "rasterized")]
    pg_user: String,

    /// Password for that role. Without it the role can only be reached under
    /// `--pg-auth trust`, rather than being a passwordless superuser.
    ///
    /// Prefer the `RASTERIZEDDB_PG_PASSWORD` environment variable, which this
    /// falls back to: a password given on the command line is visible in `ps`
    /// to every other user on the machine.
    #[arg(long = "pg-password", value_name = "PASSWORD")]
    pg_password: Option<String>,

    /// Most pgwire sessions served at once (default: 500). A connection over
    /// it is refused with SQLSTATE 53300, "sorry, too many clients already".
    /// Must be at least 1: there is no unlimited setting. Needs 4n + 256 open
    /// files: the soft limit is raised to that if the hard limit allows, and
    /// otherwise the cap is lowered to fit, with a warning.
    #[arg(
        long = "max-connections",
        alias = "max_connections",
        default_value_t = 500,
        value_parser = clap::value_parser!(u32).range(1..)
    )]
    max_connections: u32,

    /// How long a pgwire connection has to send its startup packet, finish
    /// TLS and authenticate before it is closed (default: 60s). A bare number
    /// is seconds; `500ms`, `30s` and `2min` are accepted too.
    #[arg(
        long = "authentication-timeout",
        alias = "authentication_timeout",
        value_name = "TIME",
        default_value = "60s",
        value_parser = parse_authentication_timeout
    )]
    authentication_timeout: std::time::Duration,

    /// Default `idle_in_transaction_session_timeout` for pgwire sessions: a
    /// session idle inside an open transaction for longer is ended with
    /// SQLSTATE 25P03 and its transaction rolled back. A bare number is
    /// milliseconds. 0 (the default) disables it; sessions may `SET` their own.
    #[arg(
        long = "idle-in-transaction-session-timeout",
        alias = "idle_in_transaction_session_timeout",
        value_name = "TIME",
        default_value = "0",
        value_parser = parse_idle_timeout
    )]
    idle_in_transaction_session_timeout: std::time::Duration,

    /// Default `idle_session_timeout` for pgwire sessions: a session idle
    /// outside a transaction for longer is ended with SQLSTATE 57P05. A bare
    /// number is milliseconds. 0 (the default) disables it.
    #[arg(
        long = "idle-session-timeout",
        alias = "idle_session_timeout",
        value_name = "TIME",
        default_value = "0",
        value_parser = parse_idle_timeout
    )]
    idle_session_timeout: std::time::Duration,

    // --- replacing a running server (SIGUSR2, docs/zero-downtime.md) -------
    /// On SIGUSR2 the binary now at this server's path takes its place, and
    /// no connection is refused meanwhile: how many seconds open
    /// transactions and running statements have to end before they are
    /// closed. New connections wait that long at most, plus the time the
    /// data directory takes to close and open. Counted from the moment the
    /// server closes, after `--handover-wait-secs`.
    #[arg(long = "handover-drain-secs", value_name = "SECONDS", default_value_t = 10)]
    handover_drain_secs: u64,

    /// How long this server may prepare a handover while it still serves, in
    /// seconds: it writes the index snapshots and checkpoints the logs before
    /// the sessions are told to go, so that closing the data directory takes
    /// a moment. 0 leaves all of it to the close.
    #[arg(
        long = "handover-prepare-secs",
        value_name = "SECONDS",
        default_value_t = rasterizeddb_core::prepare::DEFAULT_SECS
    )]
    handover_prepare_secs: u64,

    /// How long a stop may take in all, in seconds: ending the sessions, the
    /// index snapshots, the last upload to S3 and the checkpoint. What does
    /// not fit is left out, which loses nothing and makes the next start
    /// slower. Keep it below the service manager's stop timeout. 0: each part has only its own limit.
    #[arg(long = "stop-deadline-secs", value_name = "SECONDS", default_value_t = 50)]
    stop_deadline_secs: u64,

    /// How long a server being replaced goes on serving, new connections
    /// included, for the transactions open at that moment to end. Nothing is
    /// closed before they have. 0: it closes at once, and they have
    /// `--handover-drain-secs`.
    #[arg(long = "handover-wait-secs", value_name = "SECONDS", default_value_t = 30)]
    handover_wait_secs: u64,

    /// What happens when one of them has not ended by then: `give-up` (the
    /// default) calls the update off and the server serves on; `end` goes on
    /// with it, and the transaction is closed after the drain.
    #[arg(long = "handover-overrun", value_name = "end|give-up", default_value = "give-up")]
    handover_overrun: rasterizeddb_core::handover::Overrun,

    /// How long the new server has to open the data directory. Past it, it
    /// is ended and this server's binary serves again.
    #[arg(long = "handover-open-secs", value_name = "SECONDS", default_value_t = 600)]
    handover_open_secs: u64,

    /// Replaces a running server by the program now at its path, and exits:
    /// 0 when the new process serves, 1 when the update was called off and
    /// the server serves on, 3 when only a restart can update it, 2 when the
    /// outcome is not known. Names the server by its process id or its
    /// systemd unit. Linux.
    #[arg(long = "update-running", value_name = "PID|UNIT")]
    update_running: Option<String>,

    /// After the stop signal, how many seconds the server still serves while
    /// `/readyz` (`--ops-listen`) answers 503, so that a load balancer sends
    /// its clients elsewhere first. Must be below the service manager's stop
    /// timeout. 0: it stops at once.
    #[arg(long = "stop-delay-secs", value_name = "SECONDS", default_value_t = 0)]
    stop_delay_secs: u64,

    // --- native (rastcp) protocol authentication --------------------------
    /// How native connections authenticate: `scram-sha-256` (default) or
    /// `trust`.
    ///
    /// `md5` and cleartext are not offered here — they exist in the PostgreSQL
    /// listener only for drivers that speak nothing else, and nothing but this
    /// crate speaks the native protocol.
    #[arg(long = "rdb-auth", default_value = "scram-sha-256")]
    rdb_auth: String,

    /// Address the native (rastcp) listener binds (default: 127.0.0.1).
    ///
    /// Binding an address other machines can reach is refused unless the
    /// listener actually authenticates — set `--rdb-password`, or have a role
    /// with a password, before opening it up.
    #[arg(long = "rdb-addr", value_name = "IP")]
    rdb_addr: Option<String>,

    /// Port the native (rastcp) listener binds (default: 61170).
    ///
    /// The replication listener's default is the *built-in* native port plus
    /// one and does not follow this; set `--replication-port` too when running
    /// more than one node on a host.
    #[arg(long = "rdb-port", value_name = "PORT")]
    rdb_port: Option<u16>,

    /// Also serve the native protocol on this unix socket, for clients on the
    /// same machine (`rasterizeddb_client` address `unix:<path>`).
    ///
    /// No TLS and no TCP stack on it: only root can watch a local socket, and
    /// who may connect is decided by the file's permissions. A socket file
    /// left behind by a server that did not shut down is replaced; one another
    /// server is listening on, or a path that is not a socket, is refused.
    /// The path has to fit a socket address: about 107 bytes on Linux.
    #[arg(long = "rdb-socket", value_name = "PATH")]
    rdb_socket: Option<std::path::PathBuf>,

    /// `off` serves the native protocol on `--rdb-socket` alone, with no TCP
    /// listener: a deployment whose clients are all on this machine has no
    /// port open at all. Default `on`.
    #[arg(long = "rdb-tcp", value_name = "on|off", default_value = "on")]
    rdb_tcp: String,

    /// How long one native-protocol statement may run, in seconds, before it
    /// is stopped and answered with an error, SQLSTATE 57014 (default 30):
    /// the connection survives, and a transaction block on it is failed as
    /// any failed statement fails it. A connection idle this long is closed
    /// too. Raise it for long statements sent over the native protocol (a
    /// backup, an import, a rebalance, a large report), or `SET
    /// statement_timeout` inside a block; pgwire has no such limit.
    #[arg(long = "rdb-request-timeout", value_name = "SECONDS")]
    rdb_request_timeout: Option<u64>,

    /// PEM certificate chain the native TCP listener presents (with
    /// --rdb-key). Without one it makes a self-signed certificate at every
    /// start, which a client can encrypt to but never verify.
    #[arg(long = "rdb-cert", value_name = "PATH", requires = "rdb_key")]
    rdb_cert: Option<String>,

    /// PEM private key for --rdb-cert.
    #[arg(long = "rdb-key", value_name = "PATH", requires = "rdb_cert")]
    rdb_key: Option<String>,

    /// Permissions of every unix socket this server serves, in octal (default
    /// 600: this server's user only; 660 admits its group too). Connecting
    /// needs write permission. A socket that admits users outside its owner
    /// and group must authenticate its callers.
    #[arg(long = "socket-mode", value_name = "MODE", default_value = "600")]
    socket_mode: String,

    /// Group to give every unix socket this server serves, by name or id.
    /// With `--socket-mode 660` its members may connect: how a socket is
    /// shared with a service running as another user. This server's user must
    /// belong to the group.
    #[arg(long = "socket-group", value_name = "GROUP")]
    socket_group: Option<String>,

    /// Run as a front-end node (B4.7): MySQL and SQL Server clients' sessions
    /// go to this gateway (`host:port` of its PostgreSQL listener), logged in
    /// as each client's own role; this server keeps only a copy of the
    /// cluster's schema (`rdb-shard ddl --frontend`). MySQL logins then need
    /// TLS.
    #[cfg(any(feature = "mysql_wire", feature = "mssql_wire"))]
    #[arg(long = "frontend-upstream", value_name = "HOST:PORT")]
    frontend_upstream: Option<String>,

    // --- MySQL / MariaDB protocol ------------------------------------------
    /// Also serve the MySQL / MariaDB client protocol on this TCP port (3306
    /// is MySQL's), beside whichever other listeners run, on the same
    /// databases and roles. Off unless this or `--mysql-socket` is given.
    #[cfg(feature = "mysql_wire")]
    #[arg(long = "mysql-port", value_name = "PORT")]
    mysql_port: Option<u16>,

    /// Address the MySQL protocol listens on (default: 127.0.0.1).
    #[cfg(feature = "mysql_wire")]
    #[arg(long = "mysql-addr", default_value = "127.0.0.1")]
    mysql_addr: String,

    /// Also serve the MySQL protocol on this unix socket (what
    /// `mysql --socket=PATH` connects to). Its permissions are
    /// `--socket-mode` and `--socket-group`; no TLS on it.
    #[cfg(feature = "mysql_wire")]
    #[arg(long = "mysql-socket", value_name = "PATH")]
    mysql_socket: Option<std::path::PathBuf>,

    /// How MySQL clients authenticate: `password` (caching_sha2_password
    /// against the role catalogue, the default) or `trust`.
    #[cfg(feature = "mysql_wire")]
    #[arg(long = "mysql-auth", default_value = "password")]
    mysql_auth: String,

    /// How callers on `--mysql-socket` authenticate; defaults to
    /// `--mysql-auth`. trust is refused on a socket that admits users outside
    /// its owner and group.
    #[cfg(feature = "mysql_wire")]
    #[arg(long = "mysql-socket-auth", value_name = "METHOD")]
    mysql_socket_auth: Option<String>,

    /// MySQL protocol TLS: disable, prefer (default) or require. A first
    /// password login over TCP needs TLS (there is no RSA key exchange).
    #[cfg(feature = "mysql_wire")]
    #[arg(long = "mysql-tls", default_value = "prefer")]
    mysql_tls: String,

    /// PEM certificate chain for the MySQL listener (default: `--pg-cert`,
    /// else a self-signed one made at start-up).
    #[cfg(feature = "mysql_wire")]
    #[arg(long = "mysql-cert", value_name = "PATH")]
    mysql_cert: Option<String>,

    /// PEM private key for the MySQL listener (default: `--pg-key`).
    #[cfg(feature = "mysql_wire")]
    #[arg(long = "mysql-key", value_name = "PATH")]
    mysql_key: Option<String>,

    // --- SQL Server protocol (TDS) -----------------------------------------
    /// Also serve the SQL Server (TDS) client protocol on this TCP port (1433
    /// is SQL Server's), beside the other listeners, on the same databases
    /// and roles. Off unless this or `--mssql-socket` is given.
    #[cfg(feature = "mssql_wire")]
    #[arg(long = "mssql-port", value_name = "PORT")]
    mssql_port: Option<u16>,

    /// Address the SQL Server protocol listens on (default: 127.0.0.1).
    #[cfg(feature = "mssql_wire")]
    #[arg(long = "mssql-addr", default_value = "127.0.0.1")]
    mssql_addr: String,

    /// Also serve the SQL Server protocol on this unix socket. Its
    /// permissions are `--socket-mode` and `--socket-group`; no TLS on it.
    #[cfg(feature = "mssql_wire")]
    #[arg(long = "mssql-socket", value_name = "PATH")]
    mssql_socket: Option<std::path::PathBuf>,

    /// How SQL Server clients authenticate: `password` (SQL Server
    /// authentication against the role catalogue, the default) or `trust`.
    #[cfg(feature = "mssql_wire")]
    #[arg(long = "mssql-auth", default_value = "password")]
    mssql_auth: String,

    /// How callers on `--mssql-socket` authenticate; defaults to
    /// `--mssql-auth`.
    #[cfg(feature = "mssql_wire")]
    #[arg(long = "mssql-socket-auth", value_name = "METHOD")]
    mssql_socket_auth: Option<String>,

    /// SQL Server protocol TLS: disable, prefer (default) or require. A client
    /// that asks for encryption gets the whole connection encrypted.
    #[cfg(feature = "mssql_wire")]
    #[arg(long = "mssql-tls", default_value = "prefer")]
    mssql_tls: String,

    /// The collation text columns made over the SQL Server protocol take
    /// when they name none: `ci` (SQL Server's default, case-insensitive,
    /// `SQL_Latin1_General_CP1_CI_AS`) or `bin` (compared by their bytes).
    #[cfg(feature = "mssql_wire")]
    #[arg(long = "mssql-collation", default_value = "ci")]
    mssql_collation: String,

    /// The error number for a duplicate in a unique index over the SQL
    /// Server protocol: `2601`, SQL Server's own, or `2627` (what a PRIMARY
    /// KEY or UNIQUE constraint reports) for applications testing only that.
    #[cfg(feature = "mssql_wire")]
    #[arg(long = "mssql-unique-index-error", default_value_t = 2601)]
    mssql_unique_index_error: i32,

    /// How `uniqueidentifier` columns made over the SQL Server protocol
    /// order: `sqlserver` (its last six bytes first, as SQL Server sorts
    /// them; each such column keeps a hidden key column) or `binary` (by
    /// their bytes, as PostgreSQL's `uuid`).
    #[cfg(feature = "mssql_wire")]
    #[arg(long = "mssql-guid-order", default_value = "sqlserver")]
    mssql_guid_order: String,

    /// PEM certificate chain for the SQL Server listener (default:
    /// `--pg-cert`, else a self-signed one made at start-up).
    #[cfg(feature = "mssql_wire")]
    #[arg(long = "mssql-cert", value_name = "PATH")]
    mssql_cert: Option<String>,

    /// PEM private key for the SQL Server listener (default: `--pg-key`).
    #[cfg(feature = "mssql_wire")]
    #[arg(long = "mssql-key", value_name = "PATH")]
    mssql_key: Option<String>,

    /// How callers on `--rdb-socket` authenticate: `scram-sha-256`, `trust`,
    /// or `peer` — a role may log in without a password when its name is the
    /// operating-system user connecting, which the kernel reports. Defaults to
    /// `--rdb-auth`.
    #[arg(long = "rdb-socket-auth", value_name = "METHOD")]
    rdb_socket_auth: Option<String>,

    /// Role created for the native protocol when the role catalogue is empty.
    #[arg(long = "rdb-user", default_value = "rasterized")]
    rdb_user: String,

    /// Password for that role.
    ///
    /// Prefer the `RASTERIZEDDB_PASSWORD` environment variable, which this
    /// falls back to: a password given on the command line is visible in `ps`
    /// to every other user on the machine.
    ///
    /// With neither given, and no account in the database holding a password,
    /// the loopback listener accepts any caller and says so at start-up. It
    /// starts demanding a password as soon as there is one to demand.
    #[arg(long = "rdb-password", value_name = "PASSWORD")]
    rdb_password: Option<String>,

    // --- storage placement -------------------------------------------------
    /// An extra directory this database may write into, as
    /// `PATH`, `PATH:ROLE` or `PATH:ROLE:WEIGHT`. Repeatable.
    ///
    /// `ROLE` is `primary` (holds tables; the default) or `backup` (receives a
    /// mirrored copy of every write). `WEIGHT` multiplies a primary's share
    /// under the `free-space` policy.
    ///
    /// Applied on top of what the database's own pool file records, never
    /// replacing it: where each table's files are is persisted, and a flag that
    /// reset the pool would leave tables on a second disk unfindable.
    #[cfg(feature = "storage_pools")]
    #[arg(long = "storage-location", value_name = "PATH[:ROLE[:WEIGHT]]")]
    storage_location: Vec<String>,

    /// How a new table's directory is chosen: `primary` (default),
    /// `round-robin` or `free-space`.
    #[cfg(feature = "storage_pools")]
    #[arg(long = "storage-policy", value_name = "POLICY")]
    storage_policy: Option<String>,

    /// A location with less free space than this is not chosen for new tables.
    /// Written as `512MB`, `2GiB` or a plain byte count (default: 256MiB).
    #[cfg(feature = "storage_pools")]
    #[arg(long = "storage-min-free", value_name = "SIZE")]
    storage_min_free: Option<String>,

    /// Whether a database over the storage limit its tenancy policy gives it
    /// (`CREATE TENANT … LIMITS (storage = '20GB')`, enterprise builds) has
    /// its writes refused with 53100 (default on). Off, the limits only
    /// reserve room at `CREATE TENANT`.
    #[arg(long = "tenant-quotas", value_name = "on|off", default_value = "on")]
    tenant_quotas: String,

    /// Refuse writes (53100) while the data disk has less free space than
    /// this, keeping the rest for the log, checkpoints and the statements that
    /// free space. Reads continue. `512MB`, `2GiB` or bytes; `0` is off
    /// (default off; the mission-critical profile sets 1GiB).
    #[arg(long = "write-min-free", value_name = "SIZE")]
    write_min_free: Option<String>,

    /// What to do about the file systems the data lives on, checked once at
    /// start (docs/mission-critical.md): `off`, `warn` (the default) logs
    /// what it finds, `refuse` also stops the start on an unsafe finding — a
    /// memory file system, or write barriers off (`nobarrier`), where an
    /// acknowledged commit can be lost with the server doing everything
    /// right. Cautions (a network file system, ext4 `data=writeback` or
    /// `errors=continue`, btrfs `nodatasum`) are logged, never refused. The
    /// mission-critical profile sets `refuse`.
    #[arg(long = "storage-check", value_name = "off|warn|refuse")]
    storage_check: Option<String>,

    /// Log a warning when one fsync of the write-ahead log takes longer than
    /// this, in milliseconds (default: 1000; 0 is off). A disk that is failing
    /// slowly stalls for seconds long before it fails outright; this, and
    /// `rdb_wal_syncs_slow_total` in `/metrics`, are how it shows. At most one
    /// warning per log every ten seconds.
    #[arg(long = "slow-sync-warn-ms", value_name = "MS")]
    slow_sync_warn_ms: Option<u64>,

    /// Hours between two background scrubs (default: 0, off; fractions
    /// allowed). A scrub reads every row of every table back, comparing it
    /// with its checksum where the table keeps one (`--data-checksums`) and
    /// finding sectors the disk can no longer read where it does not, long
    /// before a query or a restore needs them. Costs disk bandwidth (bounded
    /// by `--scrub-rate-mb`) and a CRC per row while it runs. Findings are
    /// errors in the log and `rdb_scrub_*` in `/metrics`. The
    /// mission-critical profile sets 24. `SET CONFIG scrub.interval_hours`.
    #[arg(long = "scrub-interval-hours", value_name = "HOURS")]
    scrub_interval_hours: Option<f64>,

    /// The most a scrub reads, in MiB a second (default: 32; 0 is no limit).
    /// `SET CONFIG scrub.rate_mb`.
    #[arg(long = "scrub-rate-mb", value_name = "MIB")]
    scrub_rate_mb: Option<u64>,

    /// End the statement holding the most memory (the oldest when none has
    /// charged any) with 53200 when the server's resident memory passes this, then every running one if it stays above, before
    /// the kernel's out-of-memory killer ends the server. `8GiB`, bytes, or
    /// `N%` of the memory this process may use; `0` is off (default off, but
    /// 80% where customers share the server; the mission-critical profile
    /// sets 90%). Linux and Windows.
    #[arg(long = "memory-limit", value_name = "SIZE|N%")]
    memory_limit: Option<String>,

    /// End a statement (53200) once what it holds (its scans' rows, its
    /// groups) passes this, instead of letting it grow until the memory guard
    /// or the kernel steps in. `256MB`, `1GiB` or bytes; `0` is off (default
    /// off). A session can set its own with `SET statement_memory`.
    #[arg(long = "statement-memory", value_name = "SIZE")]
    statement_memory: Option<String>,

    /// Past --memory-limit, drop the query cache and hand the freed pages
    /// back before ending any statement (default on). `off` ends a statement
    /// at once and keeps the cache.
    #[arg(long = "memory-guard-drop-caches", value_name = "on|off")]
    memory_guard_drop_caches: Option<String>,

    /// The query cache's byte budget (with --enable-cache). `256MB`, `1GiB`
    /// or bytes; `0` or unset is automatic: 256 MiB, or a sixteenth of the
    /// memory this process may use when that is less.
    #[arg(long = "query-cache-bytes", value_name = "SIZE")]
    query_cache_bytes: Option<String>,

    /// Stamp each commit in the write-ahead log with its time (default on;
    /// one 36-byte record per millisecond that has commits), so `RESTORE …
    /// AT TIME` stops at the last commit at or before the instant. Off, it
    /// stops at the last log bundle archived by then.
    #[arg(long = "wal-commit-time", value_name = "on|off")]
    wal_commit_time: Option<String>,

    // --- replication ------------------------------------------------------
    /// Replicate committed transactions to and from the configured peers.
    /// Every node accepts writes; see `--node-id` and `--peer`.
    #[arg(long = "replication", default_value_t = false)]
    replication: bool,

    /// This node's id. Must be unique across the cluster and non-zero, since it
    /// is half of every transaction's global identifier.
    #[arg(long = "node-id", alias = "node_id", value_name = "N")]
    node_id: Option<u64>,

    /// Cluster name. Nodes refuse to talk to peers naming a different one.
    #[arg(long = "replication-cluster", value_name = "NAME")]
    replication_cluster: Option<String>,

    /// Shared secret every member presents in its handshake.
    #[arg(long = "replication-token", value_name = "SECRET")]
    replication_token: Option<String>,

    /// Address the replication listener binds (default: 127.0.0.1).
    #[arg(long = "replication-addr", value_name = "IP")]
    replication_addr: Option<String>,

    /// Port the replication listener binds (default: the SQL port plus one).
    #[arg(long = "replication-port", value_name = "PORT")]
    replication_port: Option<u16>,

    /// A peer, as `name@host:port` or bare `host:port`. Repeatable.
    #[arg(long = "peer", value_name = "NAME@HOST:PORT")]
    peer: Vec<String>,

    /// How transactions are compressed on the wire: `none`, `zstd[:level]` or
    /// `auto[:zstd[:level]]` (default: `auto:zstd:1`).
    #[arg(long = "replication-compression", value_name = "SPEC")]
    replication_compression: Option<String>,

    /// How long a commit waits for its peers: `async` (default), `sync`,
    /// `majority` (of the cluster, this node counted), `quorum:N` or `all`.
    #[arg(long = "replication-mode", value_name = "MODE")]
    replication_mode: Option<String>,

    /// How long a synchronous commit waits before returning anyway.
    #[arg(long = "replication-ack-timeout-ms", value_name = "MS")]
    replication_ack_timeout_ms: Option<u64>,

    /// What to do with a transaction that will not apply: `abort` (default),
    /// `skip` or `last-writer-wins`.
    #[arg(long = "replication-conflict", value_name = "POLICY")]
    replication_conflict: Option<String>,

    /// Records in one outbound batch (default: 256).
    #[arg(long = "replication-batch-records", value_name = "N")]
    replication_batch_records: Option<usize>,

    /// Uncompressed bytes in one outbound batch (default: 1 MiB).
    #[arg(long = "replication-batch-bytes", value_name = "N")]
    replication_batch_bytes: Option<usize>,

    /// Batches of this node's stream a link keeps in flight before it waits
    /// for an answer (default: 8). `1` waits for each. More helps a long link,
    /// where waiting for every answer caps it at one batch per round trip.
    #[arg(long = "replication-pipeline-depth", value_name = "N")]
    replication_pipeline_depth: Option<usize>,

    /// How long a sender waits for more records before sending a partial
    /// batch, in microseconds (default: 500).
    #[arg(long = "replication-linger-us", value_name = "US")]
    replication_linger_us: Option<u64>,

    /// Records a peer's queue holds before overflowing to the log (default:
    /// 8192).
    #[arg(long = "replication-queue", value_name = "N")]
    replication_queue: Option<usize>,

    /// Forward transactions received from one peer to the others. Off by
    /// default, which is right for a full mesh.
    #[arg(long = "replication-relay", default_value_t = false)]
    replication_relay: bool,

    /// Make `--replication-mode` a guarantee (default: off). A commit its
    /// peers have not acknowledged within `--replication-ack-timeout-ms`
    /// fails with SQLSTATE 08007 instead of succeeding with a warning (a
    /// timeout of 0 waits without bound), paused peers still count, and a
    /// node that sees fewer streaming peers than the mode needs refuses
    /// writes with 25006. Trades write availability for no silent loss.
    #[arg(long = "replication-strict", default_value_t = false)]
    replication_strict: bool,

    /// History kept for peers that fall behind, in MiB (default: 256).
    #[arg(long = "replication-retention-mb", value_name = "N")]
    replication_retention_mb: Option<u64>,

    /// How peers prove they belong to the cluster: `insecure`, `pinned`
    /// (default when certificates are given) or `ca`.
    ///
    /// `insecure` encrypts but does not authenticate, so anyone able to
    /// intercept the link can impersonate a peer. It is refused on any listen
    /// address other than loopback.
    #[arg(long = "replication-auth", value_name = "MODE")]
    replication_auth: Option<String>,

    /// PEM certificate this node presents to its peers, in both directions.
    #[arg(long = "replication-cert", value_name = "PATH")]
    replication_cert: Option<String>,

    /// PEM private key for `--replication-cert`.
    #[arg(long = "replication-key", value_name = "PATH")]
    replication_key: Option<String>,

    /// PEM certificate authority for the cluster, under `--replication-auth ca`.
    #[arg(long = "replication-ca", value_name = "PATH")]
    replication_ca: Option<String>,

    /// SHA-256 fingerprint of a peer's certificate, under
    /// `--replication-auth pinned`. Repeatable; list every node.
    #[arg(long = "replication-peer-fingerprint", value_name = "HEX")]
    replication_peer_fingerprint: Vec<String>,

    /// Generate a self-signed replication identity into this directory, print
    /// its fingerprint, and exit. Run once per node.
    #[arg(long = "replication-generate-identity", value_name = "DIR")]
    replication_generate_identity: Option<String>,

    #[cfg(feature = "s3_backup")]
    #[command(flatten)]
    backup: backup_args::BackupArgs,

    #[cfg(feature = "pg_import")]
    #[command(flatten)]
    pg_import: pg_import_args::PgImportArgs,

    #[cfg(feature = "kv_cache")]
    #[command(flatten)]
    kv: kv_args::KvArgs,

    #[cfg(any(feature = "kv_cache", feature = "query_stats"))]
    #[command(flatten)]
    warm: warm_args::WarmArgs,

    #[cfg(feature = "broker")]
    #[command(flatten)]
    broker: broker_args::BrokerArgs,

    #[cfg(feature = "broker_kafka")]
    #[command(flatten)]
    kafka: broker_args::KafkaArgs,

    #[cfg(feature = "broker_amqp")]
    #[command(flatten)]
    amqp: broker_args::AmqpArgs,

    #[cfg(feature = "broker_mqtt")]
    #[command(flatten)]
    mqtt: broker_args::MqttArgs,

    // --- sharding (docs/sharding-plan.md) ---------------------------------
    #[command(flatten)]
    shard: shard_args::ShardArgs,

    /// The enterprise build's configuration (strict tenant mode, placement
    /// policies, per-user-shard roles): `rasterizeddb_enterprise`'s file
    /// format. Only in the `rasterizeddb_core_enterprise` binary.
    #[cfg(feature = "enterprise")]
    #[arg(long = "enterprise-config", value_name = "FILE")]
    enterprise_config: Option<std::path::PathBuf>,
}

/// Applies `--storage-location`, `--storage-policy` and `--storage-min-free`
/// to the database's pool.
///
/// Additive by design. The pool is *persisted* — unlike replication, where a
/// flag is the whole configuration and a runtime change is deliberately
/// forgotten at restart — because a location holds files. Re-adding a location
/// that is already there is therefore not an error worth stopping for: the
/// usual case is a service unit that names its disks on every start.
#[cfg(feature = "storage_pools")]
fn apply_storage_flags(config: &Configuration, location: &str) -> Result<(), String> {
    use rasterizeddb_core::core::storage::{PlacementPolicy, StorageManager, parse_bytes};

    if config.storage_locations.is_empty()
        && config.storage_policy.is_none()
        && config.storage_min_free.is_none()
    {
        return Ok(());
    }

    // A pool opened purely to rewrite its file, then dropped. The database that
    // opens a moment later reads the result — which is the only ordering that
    // gets the catalogue's own files mirrored from the first start.
    let pool = StorageManager::try_open(location)?;

    for spec in &config.storage_locations {
        let (path, role, weight) = parse_location_spec(spec)?;
        // One there under another name of the directory is there.
        let path = pool.as_named(&path);
        // Already present (the root included): reported at info rather than
        // refused, since the flag describes intent and the intent is satisfied.
        if pool.role_of(&path).is_some() {
            log::info!("storage location {} is already in the pool", path);
            continue;
        }
        // Anything else that keeps it out is refused, as `open` refuses a
        // recorded location: a log there that recovery would not replay, an
        // overlap, a path that cannot be written. Starting without a disk the
        // operator named is only noticed when the one that is left fills.
        let added = pool
            .add_location(&path, role, weight, true)
            .map_err(|e| format!("--storage-location {}: {}", path, e))?;
        log::info!(
            "storage location {} ({}, weight {})",
            added,
            role.as_str(),
            weight
        );
    }

    if let Some(policy) = &config.storage_policy {
        let policy = PlacementPolicy::parse(policy).ok_or_else(|| {
            format!(
                "unknown --storage-policy {:?}: expected one of {}",
                policy,
                PlacementPolicy::names()
            )
        })?;
        pool.set_policy(policy);
    }

    if let Some(size) = &config.storage_min_free {
        let bytes = parse_bytes(size).ok_or_else(|| {
            format!(
                "--storage-min-free {:?} is not a size: write it as 512MB, 2GiB or a byte count",
                size
            )
        })?;
        pool.set_min_free_bytes(bytes);
    }

    Ok(())
}

/// Splits `PATH`, `PATH:ROLE` or `PATH:ROLE:WEIGHT`.
///
/// Read from the right, and each optional field only claimed when it parses as
/// what it should be — so an absolute Windows path or any path containing a
/// colon is not mistaken for a role.
#[cfg(feature = "storage_pools")]
fn parse_location_spec(
    spec: &str,
) -> Result<(String, rasterizeddb_core::core::storage::LocationRole, u32), String> {
    use rasterizeddb_core::core::storage::LocationRole;

    let mut parts: Vec<&str> = spec.split(':').collect();
    let mut weight = 1u32;
    let mut role = LocationRole::Primary;

    if parts.len() >= 2 {
        if let Ok(parsed) = parts[parts.len() - 1].trim().parse::<u32>() {
            if parsed == 0 {
                return Err(format!("{}: weight must be at least 1", spec));
            }
            weight = parsed;
            parts.pop();
        }
    }
    if parts.len() >= 2 {
        if let Some(parsed) = LocationRole::parse(parts[parts.len() - 1]) {
            role = parsed;
            parts.pop();
        }
    }

    let path = parts.join(":");
    if path.trim().is_empty() {
        return Err(format!("--storage-location {:?} has no path", spec));
    }
    Ok((path.trim().to_string(), role, weight))
}

/// Builds the replication configuration from the flags, or explains what is
/// wrong with them.
fn replication_config(
    args: &Args,
) -> Result<rasterizeddb_core::replication::ReplicationConfig, String> {
    use rasterizeddb_core::replication::{
        AuthMode, Compression, ConflictPolicy, PeerConfig, ReplicationConfig, SyncMode,
    };
    use std::time::Duration;

    let mut config = ReplicationConfig {
        node_id: args.node_id.unwrap_or(0),
        ..Default::default()
    };

    config.tls.cert_path = args.replication_cert.clone();
    config.tls.key_path = args.replication_key.clone();
    config.tls.ca_path = args.replication_ca.clone();
    config.tls.peer_fingerprints = args.replication_peer_fingerprint.clone();

    // Naming the mode wins. Otherwise it is inferred from what was supplied, so
    // an operator who went to the trouble of providing certificates gets them
    // used instead of silently running unauthenticated.
    config.auth = match args.replication_auth.as_deref() {
        Some(text) => AuthMode::parse(text).ok_or_else(|| {
            format!(
                "--replication-auth {:?}: expected insecure, pinned or ca",
                text
            )
        })?,
        None if args.replication_ca.is_some() => AuthMode::Ca,
        None if args.replication_cert.is_some() => AuthMode::Pinned,
        None => AuthMode::Insecure,
    };

    if let Some(cluster) = args.replication_cluster.clone() {
        config.cluster = cluster;
    }
    if let Some(token) = args.replication_token.clone() {
        config.token = token;
    }
    if let Some(addr) = args.replication_addr.clone() {
        config.listen_addr = addr;
    }
    if let Some(port) = args.replication_port {
        config.listen_port = port;
    }
    if let Some(spec) = args.replication_compression.as_deref() {
        config.compression = Compression::parse(spec).ok_or_else(|| {
            format!(
                "--replication-compression {:?}: expected none, zstd[:level] or auto[:zstd[:level]]",
                spec
            )
        })?;
    }
    if let Some(mode) = args.replication_mode.as_deref() {
        config.sync_mode = SyncMode::parse(mode).ok_or_else(|| {
            format!(
                "--replication-mode {:?}: expected async, sync, majority, quorum:N or all",
                mode
            )
        })?;
    }
    if let Some(ms) = args.replication_ack_timeout_ms {
        config.ack_timeout = Duration::from_millis(ms);
    }
    if let Some(policy) = args.replication_conflict.as_deref() {
        config.conflict = ConflictPolicy::parse(policy).ok_or_else(|| {
            format!(
                "--replication-conflict {:?}: expected abort, skip or last-writer-wins",
                policy
            )
        })?;
    }
    if let Some(n) = args.replication_batch_records {
        config.batch_max_records = n;
    }
    if let Some(n) = args.replication_batch_bytes {
        config.batch_max_bytes = n;
    }
    if let Some(n) = args.replication_pipeline_depth {
        config.pipeline_depth = n;
    }
    if let Some(us) = args.replication_linger_us {
        config.batch_linger = Duration::from_micros(us);
    }
    if let Some(n) = args.replication_queue {
        config.queue_capacity = n;
    }
    config.relay = args.replication_relay;
    config.strict = args.replication_strict;
    if let Some(mb) = args.replication_retention_mb {
        config.log_retention_bytes = mb * 1024 * 1024;
    }

    for flag in &args.peer {
        config.peers.push(PeerConfig::parse_flag(flag)?);
    }

    config.validate()?;
    Ok(config)
}

/// `--authentication-timeout`: PostgreSQL's unit for it is seconds, and zero
/// would remove the bound rather than set one, so it is refused.
fn parse_authentication_timeout(value: &str) -> Result<std::time::Duration, String> {
    let timeout = rasterizeddb_core::pgwire::parse_time_setting(value, 1_000)?;
    if timeout.is_zero() {
        return Err("must be greater than zero".to_string());
    }
    Ok(timeout)
}

/// The idle timeouts: milliseconds when bare, as in PostgreSQL, and 0 to
/// disable.
fn parse_idle_timeout(value: &str) -> Result<std::time::Duration, String> {
    rasterizeddb_core::pgwire::parse_time_setting(value, 1)
}

/// Fills each startup flag not given on the command line from the settings
/// file, and records every startup key's running value and where it came from
/// for SHOW CONFIG. A saved value that does not parse is reported and
/// ignored: a bad file must never keep the server from starting.
///
/// Returns what the file holds, for the hot keys it saved, which are applied
/// once the flags have seeded theirs (`apply_saved_hot_keys`).
fn apply_saved_settings(args: &mut Args) -> std::collections::BTreeMap<String, String> {
    use rasterizeddb_core::configuration::saved::{self, Source};
    use std::collections::BTreeMap;
    let location = if args.in_memory {
        None
    } else {
        args.location
            .clone()
            .or_else(|| cfg!(debug_assertions).then(|| "/mnt/Volume4/test_db".to_string()))
    };
    let stored: BTreeMap<String, String> = match location.as_deref() {
        Some(dir) => saved::load(std::path::Path::new(dir)).unwrap_or_else(|e| {
            eprintln!("{e}; starting without the saved settings");
            BTreeMap::new()
        }),
        None => BTreeMap::new(),
    };
    fn one<T: std::str::FromStr + ToString>(
        key: &str,
        flag: &mut Option<T>,
        stored: &BTreeMap<String, String>,
        default: &str,
    ) {
        let source = if flag.is_some() {
            Source::CommandLine
        } else if let Some(v) = stored.get(key) {
            // Checked as `SET CONFIG` checks it before saving: a hand-edited
            // `cache.size = 0` would otherwise build an unbounded cache.
            let (section, name) = key.split_once('.').expect("a startup key is section.key");
            match rasterizeddb_core::core::introspect::startup_value(section, name, v)
                .and_then(|canonical| canonical.parse::<T>().map_err(|_| format!("`{v}` does not parse")))
            {
                Ok(t) => {
                    *flag = Some(t);
                    Source::Saved
                }
                Err(e) => {
                    eprintln!("{}: `{key} = {v}` is not a valid value ({e}); ignored", saved::FILE_NAME);
                    Source::Default
                }
            }
        } else {
            Source::Default
        };
        let text = flag.as_ref().map(|v| v.to_string()).unwrap_or_else(|| default.to_string());
        saved::record(key, text, source);
    }
    one("server.batch_size", &mut args.batch_size, &stored, "10000");
    one("server.concurrent_threads", &mut args.concurrent_threads, &stored, "16");
    one("server.malloc_arenas", &mut args.malloc_arenas, &stored, "0");
    one("wal.checkpoint_bytes", &mut args.wal_checkpoint_bytes, &stored, "67108864");
    one("wal.prealloc_kb", &mut args.wal_prealloc_kb, &stored, "1024");
    one("cache.enabled", &mut args.enable_cache, &stored, "false");
    one("cache.size", &mut args.cache_size, &stored, "100000");
    one("index.residency", &mut args.index_residency, &stored, "memory");
    one("index.cache_mb", &mut args.index_cache_mb, &stored, "0");
    one("index.delta_mb", &mut args.index_delta_mb, &stored, "0");
    // The environment stands in for the flag, and wins over the file as it
    // does: it is part of how the server was started (a unit's
    // Environment=).
    if args.partition_max_open.is_none()
        && let Ok(v) = std::env::var("RDB_PARTITION_MAX_OPEN")
    {
        match v.trim().parse() {
            Ok(n) => args.partition_max_open = Some(n),
            Err(_) => {
                eprintln!("RDB_PARTITION_MAX_OPEN={v:?}: expected a whole number of partitions");
                std::process::exit(2);
            }
        }
    }
    one("partition.max_open", &mut args.partition_max_open, &stored, "4096");
    // Hot keys a profile also sets: a value saved with `SET CONFIG` is the
    // operator's, so it goes in before the profile fills what nothing gave
    // (docs/profiles.md, "your settings win"). Applied after this, the
    // profile's `on` won over a saved `off`. A flag still wins over both.
    let mut before_profile = SAVED_BEFORE_PROFILE.lock().unwrap_or_else(|e| e.into_inner());
    for (key, slot) in [
        ("data_checksums.verify", &mut args.data_checksums_verify),
        ("vacuum.precise_horizon", &mut args.vacuum_precise_horizon),
        ("scrub.repair_from_peers", &mut args.repair_from_peers),
    ] {
        if let (None, Some(v)) = (slot.as_ref(), stored.get(key))
            && rasterizeddb_core::core::introspect::parse_bool(v.trim().trim_matches('\'')).is_ok()
        {
            *slot = Some(v.trim().trim_matches('\'').to_string());
            before_profile.push(key);
        }
    }
    if let (None, Some(hours)) = (
        args.scrub_interval_hours,
        stored.get("scrub.interval_hours").and_then(|v| v.trim().trim_matches('\'').parse::<f64>().ok()),
    ) && hours.is_finite()
        && hours >= 0.0
    {
        args.scrub_interval_hours = Some(hours);
        before_profile.push("scrub.interval_hours");
    }
    drop(before_profile);
    stored
}

/// The hot keys [`apply_saved_settings`] filled from the saved settings
/// rather than a flag: [`apply_saved_hot_keys`] records them as saved.
static SAVED_BEFORE_PROFILE: std::sync::Mutex<Vec<&'static str>> = std::sync::Mutex::new(Vec::new());

/// Applies the hot keys a session's `SET CONFIG` saved, after the flags have
/// seeded theirs: a key with a flag keeps the flag's value.
fn apply_saved_hot_keys(args: &Args, stored: &std::collections::BTreeMap<String, String>) {
    let saved_first =
        |key: &str| SAVED_BEFORE_PROFILE.lock().unwrap_or_else(|e| e.into_inner()).iter().any(|k| *k == key);
    let given = |key: &str| -> bool {
        match key {
            "wal.synchronous_commit" => args.synchronous_commit.is_some(),
            "wal.writer_delay_ms" => args.wal_writer_delay_ms.is_some(),
            "filter.enabled" => args.filter_enabled.is_some(),
            "filter.backfill_on_open" => args.filter_backfill.is_some(),
            "filter.min_pruning_ratio" => args.filter_min_pruning_ratio.is_some(),
            "filter.checkpoint_interval_secs" => args.filter_checkpoint_secs.is_some(),
            "filter.min_f" => args.filter_min_f.is_some(),
            "filter.default_f" => args.filter_default_f.is_some(),
            "filter.max_f" => args.filter_max_f.is_some(),
            "filter.min_selectivity" => args.filter_min_selectivity.is_some(),
            "filter.min_table_rows" => args.filter_min_table_rows.is_some(),
            "filter.zone_bounds" => args.filter_zone_bounds.is_some(),
            "filter.bloom" => args.filter_bloom.is_some(),
            #[cfg(feature = "query_stats")]
            "query_stats.enabled" => args.query_stats.is_some(),
            "auto_compact.enabled" => args.auto_compact.is_some(),
            "semantic.enabled" => args.semantic.is_some(),
            "semantic.threads" => args.semantic_threads.is_some(),
            "semantic.exact" => args.semantic_exact.is_some(),
            "js.enabled" => args.js.is_some(),
            "auto_compact.interval_secs" => args.auto_compact_interval_secs.is_some(),
            "auto_compact.min_slots" => args.auto_compact_min_slots.is_some(),
            "auto_compact.ratio" => args.auto_compact_ratio.is_some(),
            "auto_compact.dead_fraction" => args.auto_compact_dead_fraction.is_some(),
            "auto_compact.dead_fraction_max_slots" => args.auto_compact_dead_fraction_max_slots.is_some(),
            "auto_compact.cooldown_secs" => args.auto_compact_cooldown_secs.is_some(),
            "auto_compact.time_share_pct" => args.auto_compact_time_share_pct.is_some(),
            "auto_compact.checkpoint_wait_ms" => args.auto_compact_checkpoint_wait_ms.is_some(),
            "index_snapshot.index_storage" => args.index_storage.is_some(),
            // A flag or the profile gave it, not the saved settings.
            "data_checksums.verify" => args.data_checksums_verify.is_some() && !saved_first(key),
            "vacuum.precise_horizon" => args.vacuum_precise_horizon.is_some() && !saved_first(key),
            "scrub.repair_from_peers" => args.repair_from_peers.is_some() && !saved_first(key),
            "scrub.interval_hours" => args.scrub_interval_hours.is_some() && !saved_first(key),
            "scrub.rate_mb" => args.scrub_rate_mb.is_some(),
            // No flag: partition.*, the other index_snapshot.* keys,
            // query_stats.recent.
            _ => false,
        }
    };
    for warning in rasterizeddb_core::core::introspect::apply_saved_hot_keys(stored, &given) {
        eprintln!("{warning}");
    }
}

/// `--socket-mode` and `--socket-group`, checked, for every unix socket the
/// server serves. Exits with the reason if either is wrong, as the other flags
/// do: a socket with permissions an operator did not ask for is worse than no
/// start-up.
/// The role an empty role catalogue is given: the one the main protocol
/// would create, so whichever listener seeds first, the same role exists.
fn bootstrap_role(args: &Args) -> (String, Option<String>) {
    match args.protocol {
        Protocol::Rastcp => (
            args.rdb_user.clone(),
            args.rdb_password
                .clone()
                .or_else(|| std::env::var("RASTERIZEDDB_PASSWORD").ok())
                .filter(|p| !p.is_empty()),
        ),
        _ => (
            args.pg_user.clone(),
            args.pg_password
                .clone()
                .or_else(|| std::env::var("RASTERIZEDDB_PG_PASSWORD").ok())
                .filter(|p| !p.is_empty()),
        ),
    }
}

fn compat_limits(args: &Args) -> rasterizeddb_core::pgwire::ConnectionLimits {
    rasterizeddb_core::pgwire::ConnectionLimits {
        max_connections: args.max_connections as usize,
        handshake_timeout: args.authentication_timeout,
        idle_in_transaction_session_timeout: args.idle_in_transaction_session_timeout,
        idle_session_timeout: args.idle_session_timeout,
    }
}

/// The MySQL listener's configuration, or `None` when it is not asked for.
#[cfg(feature = "mysql_wire")]
fn mysql_config(args: &Args) -> Result<Option<rasterizeddb_core::mysql::MyConfig>, String> {
    use rasterizeddb_core::mysql::{MyAuth, MyConfig, MySocket, MyTls};
    if args.mysql_port.is_none() && args.mysql_socket.is_none() {
        if args.mysql_socket_auth.is_some() {
            return Err("--mysql-socket-auth needs --mysql-socket".into());
        }
        return Ok(None);
    }
    let auth = MyAuth::parse(&args.mysql_auth)
        .ok_or_else(|| format!("unknown --mysql-auth {:?}: expected password or trust", args.mysql_auth))?;
    let tls = MyTls::parse(&args.mysql_tls)
        .ok_or_else(|| format!("unknown --mysql-tls {:?}: expected disable, prefer or require", args.mysql_tls))?;
    let socket = match &args.mysql_socket {
        Some(path) => {
            let auth = match args.mysql_socket_auth.as_deref() {
                None => None,
                Some(text) => Some(MyAuth::parse(text).ok_or_else(|| {
                    format!("unknown --mysql-socket-auth {text:?}: expected password or trust")
                })?),
            };
            let (mode, group) = socket_permissions(args);
            Some(MySocket { path: path.clone(), mode, group, auth })
        }
        None => {
            if args.mysql_socket_auth.is_some() {
                return Err("--mysql-socket-auth needs --mysql-socket".into());
            }
            None
        }
    };
    let (bootstrap_user, bootstrap_password) = bootstrap_role(args);
    Ok(Some(MyConfig {
        tcp: args.mysql_port.map(|port| (args.mysql_addr.clone(), port)),
        socket,
        auth,
        tls,
        cert_path: args.mysql_cert.clone().or_else(|| args.pg_cert.clone()),
        key_path: args.mysql_key.clone().or_else(|| args.pg_key.clone()),
        bootstrap_user,
        bootstrap_password,
        limits: compat_limits(args),
    }))
}

/// The SQL Server listener's configuration, or `None` when it is not asked for.
#[cfg(feature = "mssql_wire")]
fn mssql_config(args: &Args) -> Result<Option<rasterizeddb_core::mssql::MsConfig>, String> {
    use rasterizeddb_core::mssql::{MsAuth, MsConfig, MsSocket, MsTls};
    if args.mssql_port.is_none() && args.mssql_socket.is_none() {
        if args.mssql_socket_auth.is_some() {
            return Err("--mssql-socket-auth needs --mssql-socket".into());
        }
        return Ok(None);
    }
    let auth = MsAuth::parse(&args.mssql_auth)
        .ok_or_else(|| format!("unknown --mssql-auth {:?}: expected password or trust", args.mssql_auth))?;
    let tls = MsTls::parse(&args.mssql_tls)
        .ok_or_else(|| format!("unknown --mssql-tls {:?}: expected disable, prefer or require", args.mssql_tls))?;
    let socket = match &args.mssql_socket {
        Some(path) => {
            let auth = match args.mssql_socket_auth.as_deref() {
                None => None,
                Some(text) => Some(MsAuth::parse(text).ok_or_else(|| {
                    format!("unknown --mssql-socket-auth {text:?}: expected password or trust")
                })?),
            };
            let (mode, group) = socket_permissions(args);
            Some(MsSocket { path: path.clone(), mode, group, auth })
        }
        None => {
            if args.mssql_socket_auth.is_some() {
                return Err("--mssql-socket-auth needs --mssql-socket".into());
            }
            None
        }
    };
    let case_insensitive = match args.mssql_collation.to_ascii_lowercase().as_str() {
        "ci" => true,
        "bin" => false,
        other => return Err(format!("unknown --mssql-collation {other:?}: expected ci or bin")),
    };
    if !matches!(args.mssql_unique_index_error, 2601 | 2627) {
        return Err(format!(
            "unknown --mssql-unique-index-error {}: expected 2601 or 2627",
            args.mssql_unique_index_error
        ));
    }
    let (bootstrap_user, bootstrap_password) = bootstrap_role(args);
    Ok(Some(MsConfig {
        case_insensitive,
        unique_index_error: args.mssql_unique_index_error,
        guid_order: match args.mssql_guid_order.to_ascii_lowercase().as_str() {
            "sqlserver" => true,
            "binary" => false,
            other => return Err(format!("unknown --mssql-guid-order {other:?}: expected sqlserver or binary")),
        },
        tcp: args.mssql_port.map(|port| (args.mssql_addr.clone(), port)),
        socket,
        auth,
        tls,
        cert_path: args.mssql_cert.clone().or_else(|| args.pg_cert.clone()),
        key_path: args.mssql_key.clone().or_else(|| args.pg_key.clone()),
        bootstrap_user,
        bootstrap_password,
        limits: compat_limits(args),
    }))
}

fn socket_permissions(args: &Args) -> (u32, Option<u32>) {
    let mode = match u32::from_str_radix(args.socket_mode.trim_start_matches("0o"), 8) {
        Ok(mode) if mode <= 0o777 => mode,
        _ => {
            eprintln!(
                "--socket-mode {:?} is not a file mode: expected octal such as 600 or 660",
                args.socket_mode
            );
            std::process::exit(2);
        }
    };

    let group = match args.socket_group.as_deref() {
        None => None,
        #[cfg(unix)]
        Some(name) => match rastcp::net::group_id(name) {
            Ok(id) => Some(id),
            Err(e) => {
                eprintln!("--socket-group: {e}");
                std::process::exit(2);
            }
        },
        #[cfg(not(unix))]
        Some(_) => {
            eprintln!("--socket-group: unix sockets are not supported on this platform");
            std::process::exit(2);
        }
    };

    (mode, group)
}

/// `--profile` / `--mission-critical` (`rasterizeddb_core::profiles`): fills
/// every setting the profiles name that no flag or saved setting gave,
/// refuses a combination that disagrees and an explicit flag that contradicts
/// a required setting, and says what it did.
/// What a mission-critical deployment is missing that no setting can give
/// it: the profile promises no silent loss, and these break that promise
/// whatever the flags. Warnings, not refusals (a test or a first install
/// may run this way on purpose); nothing here costs anything at run time.
fn profile_advisories(args: &Args) -> Vec<(&'static str, String)> {
    let mission_critical = args.mission_critical
        || args.profile.as_deref().is_some_and(|p| p.split(',').any(|n| n.trim().eq_ignore_ascii_case("mission-critical")));
    if !mission_critical {
        return Vec::new();
    }
    let mut out = Vec::new();
    let raft = args.shard.raft_id.is_some();
    if !raft && !args.replication && args.peer.is_empty() {
        out.push((
            "no_replica",
            "this node replicates to no one (no --raft-id, --replication or --peer): losing its disk or machine \
             loses every commit since the last backup"
                .to_string(),
        ));
    }
    if args.pg_auth.eq_ignore_ascii_case("trust") {
        out.push(("trust_auth", "--pg-auth trust: anyone who reaches the port is any user".to_string()));
    }
    if !matches!(args.pg_tls, PgTlsMode::Require) {
        out.push(("no_tls", "--pg-tls is not require: clients may connect without encryption".to_string()));
    }
    #[cfg(feature = "s3_backup")]
    if args.backup.bucket.is_none() {
        out.push(("no_backup", "no backup target (--s3-bucket): nothing to restore from if every replica is lost".to_string()));
    }
    #[cfg(not(feature = "s3_backup"))]
    out.push(("no_backup", "this build has no backups (s3_backup): nothing to restore from if every replica is lost".to_string()));
    if raft && args.shard.raft_log_keep == 0 {
        out.push((
            "raft_log_unbounded",
            "--raft-log-keep 0: the Raft log is never cut, grows without bound, and a rebuilt member replays it whole"
                .to_string(),
        ));
    }
    out
}

fn apply_profile(args: &mut Args) -> Result<Option<String>, String> {
    use rasterizeddb_core::profiles;
    let mut names: Vec<String> = args
        .profile
        .as_deref()
        .map(|p| p.split(',').map(|n| n.trim().to_string()).filter(|n| !n.is_empty()).collect())
        .unwrap_or_default();
    names.retain(|n| !matches!(n.to_ascii_lowercase().as_str(), "default" | "none"));
    if args.mission_critical && !names.iter().any(|n| profiles::find(n).is_some_and(|p| p.name == "mission-critical")) {
        names.push("mission-critical".to_string());
    }
    if names.is_empty() {
        return Ok(None);
    }
    let refs: Vec<&str> = names.iter().map(String::as_str).collect();
    let settings = profiles::combine(&refs)?;
    let mut active: Vec<&'static str> = Vec::new();
    for (p, _) in &settings {
        if !active.contains(&p.name) {
            active.push(p.name);
        }
    }

    let on = |v: &str| matches!(v, "on" | "true");
    let mut filled = Vec::new();
    for (profile, setting) in &settings {
        let (flag, value) = (setting.flag, setting.value);
        // What the flag holds now: `None` when nothing gave it.
        let current: Option<String> = match flag {
            "synchronous-commit" => args
                .synchronous_commit
                .as_deref()
                .map(|v| if rasterizeddb_core::parse_synchronous_commit(v) == Some(false) { "off" } else { "on" }.to_string()),
            "wal-truncate-damaged" => args.wal_truncate_damaged.then(|| "on".to_string()),
            "replication-strict" => args.replication_strict.then(|| "on".to_string()),
            "replication-mode" => args.replication_mode.clone(),
            "replication-ack-timeout-ms" => args.replication_ack_timeout_ms.map(|v| v.to_string()),
            "statement-timeout-ms" => args.statement_timeout_ms.map(|v| v.to_string()),
            "idle-in-transaction-session-timeout" => (!args.idle_in_transaction_session_timeout.is_zero())
                .then(|| args.idle_in_transaction_session_timeout.as_millis().to_string()),
            "idle-session-timeout" => {
                (!args.idle_session_timeout.is_zero()).then(|| args.idle_session_timeout.as_millis().to_string())
            }
            "log-level" => args.log_level.map(|l| l.to_string().to_ascii_lowercase()),
            "log-statement-values" => args.log_statement_values.clone(),
            #[cfg(feature = "query_stats")]
            "query-stats" => args.query_stats.clone(),
            #[cfg(not(feature = "query_stats"))]
            "query-stats" => continue,
            "wal-writer-delay-ms" => args.wal_writer_delay_ms.map(|v| v.to_string()),
            "data-checksums" => args.data_checksums.clone(),
            "data-checksums-verify" => args.data_checksums_verify.clone(),
            "vacuum-precise-horizon" => args.vacuum_precise_horizon.clone(),
            "repair-from-peers" => args.repair_from_peers.clone(),
            "write-min-free" => args.write_min_free.clone(),
            "storage-check" => args.storage_check.clone(),
            "scrub-interval-hours" => args.scrub_interval_hours.map(|v| v.to_string()),
            "memory-limit" => args.memory_limit.clone(),
            "statement-memory" => args.statement_memory.clone(),
            "memory-guard-drop-caches" => args.memory_guard_drop_caches.clone(),
            "query-cache-bytes" => args.query_cache_bytes.clone(),
            "wal-commit-time" => args.wal_commit_time.clone(),
            #[cfg(feature = "sharding_raft")]
            "raft-mode" => (args.shard.raft_mode != "leader").then(|| args.shard.raft_mode.clone()),
            #[cfg(feature = "sharding_raft")]
            "raft-fsync" => (!args.shard.raft_fsync.eq_ignore_ascii_case("on")).then(|| args.shard.raft_fsync.clone()),
            #[cfg(feature = "sharding_raft")]
            "raft-reads" => (!args.shard.raft_reads.eq_ignore_ascii_case("lease")).then(|| args.shard.raft_reads.clone()),
            #[cfg(not(feature = "sharding_raft"))]
            "raft-mode" | "raft-fsync" | "raft-reads" => continue,
            #[cfg(feature = "ops_http")]
            "ops-listen" => args.ops_listen.map(|a| a.to_string()),
            #[cfg(not(feature = "ops_http"))]
            "ops-listen" => continue,
            #[cfg(feature = "s3_backup")]
            "s3-verify-hours" => (args.backup.verify_hours != 0).then(|| args.backup.verify_hours.to_string()),
            #[cfg(not(feature = "s3_backup"))]
            "s3-verify-hours" => continue,
            other => return Err(format!("profile {}: setting --{other} is not known to this build", profile.name)),
        };
        if let Some(current) = current {
            let same = current.eq_ignore_ascii_case(value) || (on(value) && on(&current.to_ascii_lowercase()));
            if setting.hard && !same {
                return Err(format!(
                    "--profile {} requires --{flag} {value} ({}), and --{flag} {current} was given",
                    profile.name, setting.why
                ));
            }
            continue;
        }
        match flag {
            "synchronous-commit" => args.synchronous_commit = Some(value.to_string()),
            "wal-truncate-damaged" => args.wal_truncate_damaged = on(value),
            "replication-strict" => args.replication_strict = on(value),
            "replication-mode" if value == "majority" => {
                // A majority of the cluster (this node and its peers) has the
                // commit: half the peers, rounded up, must acknowledge it.
                let acks = args.peer.len().div_ceil(2);
                if acks == 0 {
                    continue;
                }
                args.replication_mode = Some(format!("quorum:{acks}"));
            }
            "replication-mode" => args.replication_mode = Some(value.to_string()),
            "replication-ack-timeout-ms" => args.replication_ack_timeout_ms = value.parse().ok(),
            "statement-timeout-ms" => args.statement_timeout_ms = value.parse().ok(),
            "idle-in-transaction-session-timeout" => {
                args.idle_in_transaction_session_timeout = std::time::Duration::from_millis(value.parse().unwrap_or(0))
            }
            "idle-session-timeout" => args.idle_session_timeout = std::time::Duration::from_millis(value.parse().unwrap_or(0)),
            "log-level" => args.log_level = value.parse().ok(),
            "log-statement-values" => args.log_statement_values = Some(value.to_string()),
            #[cfg(feature = "query_stats")]
            "query-stats" => args.query_stats = Some(value.to_string()),
            "wal-writer-delay-ms" => args.wal_writer_delay_ms = value.parse().ok(),
            "data-checksums" => args.data_checksums = Some(value.to_string()),
            "data-checksums-verify" => args.data_checksums_verify = Some(value.to_string()),
            "vacuum-precise-horizon" => args.vacuum_precise_horizon = Some(value.to_string()),
            "repair-from-peers" => args.repair_from_peers = Some(value.to_string()),
            "write-min-free" => args.write_min_free = Some(value.to_string()),
            "storage-check" => args.storage_check = Some(value.to_string()),
            "scrub-interval-hours" => args.scrub_interval_hours = value.parse().ok(),
            "memory-limit" => args.memory_limit = Some(value.to_string()),
            "statement-memory" => args.statement_memory = Some(value.to_string()),
            "memory-guard-drop-caches" => args.memory_guard_drop_caches = Some(value.to_string()),
            "query-cache-bytes" => args.query_cache_bytes = Some(value.to_string()),
            "wal-commit-time" => args.wal_commit_time = Some(value.to_string()),
            #[cfg(feature = "sharding_raft")]
            "raft-mode" => args.shard.raft_mode = value.to_string(),
            #[cfg(feature = "sharding_raft")]
            "raft-fsync" => args.shard.raft_fsync = value.to_string(),
            #[cfg(feature = "sharding_raft")]
            "raft-reads" => args.shard.raft_reads = value.to_string(),
            #[cfg(feature = "ops_http")]
            "ops-listen" => args.ops_listen = value.parse().ok(),
            #[cfg(feature = "s3_backup")]
            "s3-verify-hours" => args.backup.verify_hours = value.parse().unwrap_or(0),
            _ => continue,
        }
        filled.push(format!("--{flag} {value}"));
    }
    profiles::set_active(active.clone());
    #[cfg(feature = "ops_http")]
    let probes = if args.ops_listen.is_none() { "; add --ops-listen for /readyz and /metrics" } else { "" };
    #[cfg(not(feature = "ops_http"))]
    let probes = "";
    Ok(Some(format!(
        "Profile {}: {}{}",
        active.join(" + "),
        if filled.is_empty() { "every setting already given".to_string() } else { filled.join(", ") },
        probes
    )))
}

fn main() -> std::io::Result<()> {
    // Before all else: started as a worker for JavaScript functions, this
    // process becomes one here and does nothing of what follows.
    rasterizeddb_core::core::js::run_if_asked();
    // `--supports handover`: exit 0 when this build can take over from a
    // running server (`rasterizeddb_core::handover`).
    if std::env::args().nth(1).as_deref() == Some("--supports") {
        // `--supports snapshots=<versions>`: exit 0 when it loads the index
        // snapshots of a build of those versions, and `--supports snapshots`
        // prints its own (`index_store::versions`).
        use rasterizeddb_core::core::index_store::versions;
        std::process::exit(match std::env::args().nth(2).as_deref() {
            Some("handover") if cfg!(unix) => 0,
            // It tells `--update-running` what becomes of one.
            Some("handover-report") if cfg!(target_os = "linux") => 0,
            Some("snapshots") => {
                println!("{}", versions::tuple());
                0
            }
            Some(what) => match what.strip_prefix("snapshots=").map(versions::loads) {
                Some(Ok(())) => 0,
                Some(Err(why)) => {
                    eprintln!("the index snapshots would be rebuilt: {why}");
                    1
                }
                None => 1,
            },
            None => 1,
        });
    }
    // `--data-dir-oldest DIR`: the oldest version that can open what is in
    // DIR, alone on standard output. No answer is exit 1 and nothing there.
    if std::env::args_os().nth(1).as_deref() == Some(std::ffi::OsStr::new("--data-dir-oldest")) {
        let Some(dir) = std::env::args_os().nth(2) else {
            eprintln!("--data-dir-oldest needs a data directory");
            std::process::exit(2);
        };
        match rasterizeddb_core::core::database::incompat::oldest_version(std::path::Path::new(&dir)) {
            Ok(version) => {
                println!("{version}");
                std::process::exit(0);
            }
            Err(e) => {
                eprintln!("the oldest version that can open {} is not known: {e}", dir.to_string_lossy());
                std::process::exit(1);
            }
        }
    }
    // Before anything else is open: the sockets of the server this one
    // replaces, if it does.
    rasterizeddb_core::handover::begin();
    // `pg_postmaster_start_time()` answers this moment.
    rasterizeddb_core::core::rql::pg_functions::server_started();
    // First, before anything compiled for x86-64-v3 has a chance to run: on a
    // CPU without AVX2 the alternative is a SIGILL with no explanation.
    rasterizeddb_core::simds::cpu::ensure_baseline_or_exit();

    // 32 MiB
    const STACK_SIZE: usize = 32 * 1024 * 1024;

    // `test_tokens` lets any caller mint a write ticket, which only tests and
    // benches may (docs/persistent-indexes.md §2), and `index_store_failpoints`
    // puts named failpoints and the crash-image recorder on the I/O paths
    // (§11), which only the compat suites may arm. Feature unification can
    // still build this binary with either (`cargo bench --features
    // test_tokens`, `cargo test --workspace`, whose compat dev-dependency
    // enables the failpoints), so it refuses here rather than at compile
    // time, which would break those builds.
    if let Some(feature) = rasterizeddb_core::TEST_ONLY_FEATURES.first() {
        eprintln!(
            "this server was built with the test-only `{feature}` feature and will not start; rebuild without it"
        );
        std::process::exit(2);
    }

    // Parse command line arguments with clap
    let mut args = Args::parse();
    if args.list_profiles {
        if args.list_profiles_json {
            println!("{}", rasterizeddb_core::profiles::to_json());
        } else {
            print!("{}", rasterizeddb_core::profiles::to_text());
        }
        return Ok(());
    }
    if let Some(which) = &args.update_running {
        std::process::exit(rasterizeddb_core::update_running::run(which));
    }
    rasterizeddb_core::shutdown::set_stop_delay(args.stop_delay_secs);
    // The clone split this shard came from, if it came from one.
    #[cfg(feature = "sharding_raft")]
    let mut raft_split_off = None;
    // A Raft snapshot fetched before the last restart: swapped in now,
    // before anything reads the data directory (saved settings, the shard
    // marker, the catalogue).
    #[cfg(feature = "sharding_raft")]
    if args.shard.raft_id.is_some()
        && !rasterizeddb_core::handover::taking_over()
        && let Some(root) = args.location.as_deref()
    {
        use rasterizeddb_core::core::shard::raft_snapshot;
        // Or the group of the shard this node was cloned from, left.
        match raft_snapshot::finish_detach(std::path::Path::new(root)) {
            Ok(off) => raft_split_off = off,
            Err(e) => {
                eprintln!("leaving the source shard's raft group: {e}");
                std::process::exit(2);
            }
        }
        match raft_snapshot::finish_install(std::path::Path::new(root), args.shard.raft_clone && raft_split_off.is_none()) {
            Ok(true) => println!("Installed the raft snapshot fetched before the restart"),
            Ok(false) => {}
            Err(e) => {
                eprintln!("installing the fetched raft snapshot: {e}");
                std::process::exit(2);
            }
        }
    }
    #[cfg(any(feature = "mysql_wire", feature = "mssql_wire"))]
    if let Some(gateway) = args.frontend_upstream.clone()
        && let Err(e) = rasterizeddb_core::pgwire::set_frontend_upstream(gateway)
    {
        eprintln!("{e}");
        std::process::exit(2);
    }
    // The descriptors the partitions' open budget is derived from: a stock
    // systemd unit's soft limit of 1,024 would leave a budget of 16 open
    // partitions; raised toward the hard limit, as far as the largest
    // budget needs (docs/partitioning.md, "Phase 3 P5b-2a as built").
    //
    // Startup settings `SET CONFIG` saved, under the flags: a flag given here
    // wins (configuration::saved). First, as `partition.max_open` sizes the
    // raise.
    let stored_settings = apply_saved_settings(&mut args);
    // After the saved settings and the flags, so it fills only what neither set.
    match apply_profile(&mut args) {
        Ok(Some(summary)) => {
            println!("{summary}");
            let advisories = profile_advisories(&args);
            for (_, warning) in &advisories {
                eprintln!("WARNING (mission-critical): {warning}");
            }
            // Kept for /metrics (rdb_profile_advisory), so a monitor sees the
            // gap after the start-up log has scrolled away.
            rasterizeddb_core::profiles::set_advisories(advisories);
        }
        Ok(None) => {}
        Err(e) => {
            eprintln!("{e}");
            std::process::exit(2);
        }
    }
    let max_open = args.partition_max_open.unwrap_or(rasterizeddb_core::core::partition::budget::DEFAULT_MAX_OPEN);
    if let Err(e) = rasterizeddb_core::core::introspect::startup_value("partition", "max_open", &max_open.to_string()) {
        eprintln!("--partition-max-open: {e}");
        std::process::exit(2);
    }
    rasterizeddb_core::core::partition::budget::settings::set_max_open(max_open);
    let (nofile_before, nofile_now, open_budget) = rasterizeddb_core::core::partition::budget::raise_descriptor_limit();
    // Before the runtime starts a thread: an arena made is not undone.
    if let Some(n) = args.malloc_arenas {
        if !rasterizeddb_core::set_malloc_arenas(n) {
            eprintln!("--malloc-arenas {n}: this platform's allocator refused it; using its default");
        }
    }

    // Before any kernel resolves its path: the filter index's probe caches the
    // first one it sees.
    let simd_level =
        match rasterizeddb_core::simds::cpu::init(args.simd.unwrap_or(SimdRequest::Auto)) {
            Ok(level) => level,
            Err(e) => {
                eprintln!("{e}");
                std::process::exit(2);
            }
        };
    rasterizeddb_core::core::processor::prefilter::set_enabled(args.scan_prefilter.unwrap_or(true));

    // Before the database opens, so every buffer a statement allocates is
    // governed by it. Off by default: see `tune_allocator` for the measurements
    // and for which workload it costs.
    // Otherwise glibc's thresholds are fixed (`bound_allocator`): left to
    // ratchet, they kept every arena at its high-water mark.
    if args.tune_allocator.unwrap_or(false) {
        rasterizeddb_core::tune_allocator();
    } else {
        rasterizeddb_core::bound_allocator();
    }
    // Huge pages kept the memory pool at its high-water mark: see
    // `no_transparent_huge_pages`. `RDB_HUGE_PAGES=1` keeps them.
    rasterizeddb_core::no_transparent_huge_pages();

    // Before anything opens a database: this writes two files and exits, so a
    // node can be given an identity without also being started.
    if let Some(dir) = args.replication_generate_identity.as_deref() {
        let mut names = vec!["localhost".to_string()];
        let addr = args
            .replication_addr
            .clone()
            .unwrap_or_else(|| "127.0.0.1".to_string());
        if !names.contains(&addr) {
            names.push(addr);
        }

        match rastcp::cert::write_self_signed_identity(std::path::Path::new(dir), &names) {
            Ok((cert_path, key_path, fingerprint)) => {
                println!("wrote {}", cert_path.display());
                println!("wrote {} (mode 0600)", key_path.display());
                println!();
                println!(
                    "fingerprint: {}",
                    rastcp::tls::format_fingerprint(&fingerprint)
                );
                println!();
                println!("Start this node with:");
                println!(
                    "  --replication-auth pinned --replication-cert {} --replication-key {}",
                    cert_path.display(),
                    key_path.display()
                );
                println!("and give every *other* node:");
                println!(
                    "  --replication-peer-fingerprint {}",
                    rastcp::tls::format_fingerprint(&fingerprint)
                );
                return Ok(());
            }
            Err(e) => {
                eprintln!(
                    "could not generate a replication identity in {}: {}",
                    dir, e
                );
                std::process::exit(2);
            }
        }
    }

    // The TLS key exchange every listener and client in this process uses:
    // hybrid ML-KEM-768 first unless told otherwise.
    if let Some(kx) = &args.tls_key_exchange {
        let set = rastcp::tls::KeyExchange::parse(kx).and_then(rastcp::tls::set_key_exchange);
        if let Err(e) = set {
            eprintln!("--tls-key-exchange: {e}");
            std::process::exit(2);
        }
    }

    // FIPS mode, before any TLS or crypto is used: the module's self-tests
    // pass and the FIPS TLS provider is the process's, or nothing starts.
    if rasterizeddb_core::core::fips::ENABLED {
        if let Err(e) = rasterizeddb_core::core::fips::self_check() {
            eprintln!("FIPS: {e}");
            std::process::exit(2);
        }
        log::info!("FIPS 140-3 mode: cryptography through the AWS-LC FIPS module");
    }
    rasterizeddb_core::core::fips::install_tls_provider();
    match rastcp::tls::key_exchange() {
        rastcp::tls::KeyExchange::Hybrid => log::info!("TLS key exchange: hybrid ML-KEM-768 first, classical for clients without it"),
        rastcp::tls::KeyExchange::PqOnly => log::info!("TLS key exchange: hybrid ML-KEM-768 only; clients without it cannot connect"),
        rastcp::tls::KeyExchange::Classic => log::warn!("TLS key exchange: classical only (--tls-key-exchange classic): not safe against a quantum computer"),
    }

    // Client certificates (`--pg-auth cert`, `--rdb-auth cert`): one CA and
    // one fingerprint map for every listener that offers certificate login.
    if let Some(ca) = &args.pg_client_ca {
        rasterizeddb_core::pgwire::client_cert::set_ca(ca.clone());
    }
    if let Some(map) = &args.pg_cert_map {
        if let Err(e) = rasterizeddb_core::pgwire::client_cert::load_map(map) {
            eprintln!("--pg-cert-map: {e}");
            std::process::exit(2);
        }
    }

    // The licensed hooks, before anything can open a session. The ledger
    // guard first and always: a ledger table must not open unguarded.
    #[cfg(feature = "enterprise")]
    if let Err(e) = rasterizeddb_enterprise::install_always() {
        eprintln!("enterprise hooks: {e}");
        std::process::exit(2);
    }
    #[cfg(feature = "enterprise")]
    if let Some(path) = &args.enterprise_config {
        if let Err(e) = rasterizeddb_enterprise::install(path) {
            eprintln!("--enterprise-config: {e}");
            std::process::exit(2);
        }
        // T6: strict tenant mode refuses to start where any login would be
        // let in without a credential.
        if rasterizeddb_core::core::policy_hooks::installed() && args.pg_auth.eq_ignore_ascii_case("trust") {
            eprintln!("strict tenant mode needs password authentication: --pg-auth trust is refused");
            std::process::exit(2);
        }
    }
    // Where the ledgers' files are is known now, and nothing has read one.
    #[cfg(feature = "sharding_raft")]
    if args.shard.raft_id.is_some()
        && !rasterizeddb_core::handover::taking_over()
        && let Some(root) = args.location.as_deref()
        && let Err(e) = rasterizeddb_core::core::shard::raft_snapshot::adopt_ledgers(std::path::Path::new(root))
    {
        eprintln!("the ledger files of the raft snapshot just installed: {e}");
        std::process::exit(2);
    }

    // Before the database opens: a shard's directory is marked, its map
    // epoch checked and its ownership installed, so no statement ever runs
    // unguarded.
    let shard_location = if args.in_memory { None } else { args.location.clone() };
    match args.shard.start(shard_location.as_deref()) {
        Ok(Some(started)) => {
            #[cfg(feature = "sharding")]
            eprintln!(
                "shard {} of cluster {:032x}, map epoch {} ({} ranges owned)",
                started.shard_id,
                started.map.cluster_id(),
                started.map.epoch(),
                started.map.ranges_of(started.shard_id).len()
            );
            #[cfg(not(feature = "sharding"))]
            let () = started;
        }
        Ok(None) => {}
        Err(e) => {
            eprintln!("{e}");
            std::process::exit(2);
        }
    }

    let config = Configuration {
        location: args.location.clone(),
        batch_size: args.batch_size,
        concurrent_threads: args.concurrent_threads,
        #[cfg(feature = "storage_pools")]
        storage_locations: args.storage_location.clone(),
        #[cfg(not(feature = "storage_pools"))]
        storage_locations: Vec::new(),
        #[cfg(feature = "storage_pools")]
        storage_policy: args.storage_policy.clone(),
        #[cfg(not(feature = "storage_pools"))]
        storage_policy: None,
        #[cfg(feature = "storage_pools")]
        storage_min_free: args.storage_min_free.clone(),
        #[cfg(not(feature = "storage_pools"))]
        storage_min_free: None,
        settle_status_at_open: args.settle_status_at_open,
    };
    // Before any database opens: the status log reads it at open.
    config.apply_runtime_switches();

    MAX_PERMITS_THREADS
        .set(config.concurrent_threads.unwrap_or(16))
        .unwrap();
    BATCH_SIZE.set(config.batch_size.unwrap_or(10_000)).unwrap();

    // Durability. These seed the same runtime state `SET synchronous_commit` and
    // `SET CONFIG wal.*` write, so a flag is the starting value rather than a
    // second mechanism — the same shape the filter flags below use.
    if let Some(spec) = args.synchronous_commit.as_deref() {
        match rasterizeddb_core::parse_synchronous_commit(spec) {
            Some(on) => rasterizeddb_core::set_synchronous_commit(on),
            None => {
                return Err(std::io::Error::other(format!(
                    "--synchronous-commit {:?}: expected on or off",
                    spec
                )));
            }
        }
    }
    if let Some(ms) = args.wal_writer_delay_ms {
        rasterizeddb_core::set_wal_writer_delay_ms(ms);
    }
    // Before any database opens: the log's checkpoint trigger reads it.
    if let Some(bytes) = args.wal_checkpoint_bytes {
        if bytes == 0 {
            return Err(std::io::Error::other("--wal-checkpoint-bytes must be above 0"));
        }
        let _ = rasterizeddb_core::WAL_CHECKPOINT_BYTES.set(bytes);
    }
    // Before any database opens too: the first record of each log reads it.
    if let Some(kb) = args.wal_prealloc_kb {
        let _ = rasterizeddb_core::WAL_PREALLOC_BYTES.set(kb.saturating_mul(1024));
    }
    // And this, which recovery reads as each log opens.
    if args.wal_truncate_damaged {
        rasterizeddb_core::core::wal::set_truncate_damaged(true);
    }
    #[cfg(feature = "query_stats")]
    if let Some(spec) = args.query_stats.as_deref() {
        match rasterizeddb_core::core::introspect::parse_bool(spec) {
            Ok(on) => rasterizeddb_core::core::query_stats::set_enabled(on),
            Err(e) => return Err(std::io::Error::other(format!("--query-stats: {}", e))),
        }
    }
    // Before any database opens: each reads what the last stop left it.
    #[cfg(any(feature = "kv_cache", feature = "query_stats"))]
    args.warm.apply().map_err(std::io::Error::other)?;
    // The same runtime state `SET CONFIG auto_compact.*` writes; before any
    // catalogue opens, so its task's first pass sees them.
    if let Some(spec) = args.log_statement_values.as_deref() {
        match rasterizeddb_core::core::introspect::parse_bool(spec) {
            Ok(on) => rasterizeddb_core::core::redact::set_log_values(on),
            Err(e) => return Err(std::io::Error::other(format!("--log-statement-values: {}", e))),
        }
    }
    if let Some(ms) = args.statement_timeout_ms {
        rasterizeddb_core::pgwire::set_default_statement_timeout_ms(ms);
    }
    if let Some(spec) = args.data_checksums.as_deref() {
        match rasterizeddb_core::core::introspect::parse_bool(spec) {
            Ok(on) => rasterizeddb_core::core::row_checksums::set_enabled(on),
            Err(e) => return Err(std::io::Error::other(format!("--data-checksums: {}", e))),
        }
    }
    if let Some(spec) = args.semantic.as_deref() {
        match rasterizeddb_core::core::introspect::parse_bool(spec) {
            Ok(on) => rasterizeddb_core::core::semantic::set_enabled(on),
            Err(e) => return Err(std::io::Error::other(format!("--semantic: {}", e))),
        }
    }
    if let Some(spec) = args.js.as_deref() {
        match rasterizeddb_core::core::introspect::parse_bool(spec) {
            Ok(on) => rasterizeddb_core::core::js::set_enabled(on),
            Err(e) => return Err(std::io::Error::other(format!("--js: {}", e))),
        }
    }
    if let Some(dir) = args.semantic_model_dir.as_deref() {
        rasterizeddb_core::core::semantic::set_model_dir(std::path::Path::new(dir));
    }
    if let Some(n) = args.semantic_threads {
        rasterizeddb_core::core::semantic::set_threads(n);
    }
    if let Some(spec) = args.semantic_exact.as_deref() {
        match rasterizeddb_core::core::introspect::parse_bool(spec) {
            Ok(on) => rasterizeddb_core::core::semantic::set_exact(on),
            Err(e) => return Err(std::io::Error::other(format!("--semantic-exact: {}", e))),
        }
    }
    if let Some(spec) = args.data_checksums_verify.as_deref() {
        match rasterizeddb_core::core::introspect::parse_bool(spec) {
            Ok(on) => rasterizeddb_core::core::row_checksums::set_verify(on),
            Err(e) => return Err(std::io::Error::other(format!("--data-checksums-verify: {}", e))),
        }
    }
    if let Some(spec) = args.vacuum_precise_horizon.as_deref() {
        match rasterizeddb_core::core::introspect::parse_bool(spec) {
            Ok(on) => rasterizeddb_core::core::vacuum::set_precise_horizon(on),
            Err(e) => return Err(std::io::Error::other(format!("--vacuum-precise-horizon: {}", e))),
        }
    }
    if let Some(spec) = args.repair_from_peers.as_deref() {
        match rasterizeddb_core::core::introspect::parse_bool(spec) {
            Ok(on) => rasterizeddb_core::core::scrub::set_repair_from_peers(on),
            Err(e) => return Err(std::io::Error::other(format!("--repair-from-peers: {}", e))),
        }
    }
    if let Some(spec) = args.auto_compact.as_deref() {
        match rasterizeddb_core::core::introspect::parse_bool(spec) {
            Ok(on) => rasterizeddb_core::set_auto_compact_enabled(on),
            Err(e) => return Err(std::io::Error::other(format!("--auto-compact: {}", e))),
        }
    }
    if let Some(secs) = args.auto_compact_interval_secs {
        rasterizeddb_core::set_auto_compact_interval_secs(secs);
    }
    if let Some(n) = args.auto_compact_min_slots {
        rasterizeddb_core::set_auto_compact_min_slots(n);
    }
    if let Some(n) = args.auto_compact_ratio {
        rasterizeddb_core::set_auto_compact_ratio(n);
    }
    if let Some(f) = args.auto_compact_dead_fraction {
        rasterizeddb_core::set_auto_compact_dead_fraction(f)
            .map_err(|e| std::io::Error::other(format!("--auto-compact-dead-fraction: {e}")))?;
    }
    if let Some(n) = args.auto_compact_dead_fraction_max_slots {
        rasterizeddb_core::set_auto_compact_dead_fraction_max_slots(n);
    }
    if let Some(secs) = args.auto_compact_cooldown_secs {
        rasterizeddb_core::set_auto_compact_cooldown_secs(secs);
    }
    if let Some(pct) = args.auto_compact_time_share_pct {
        rasterizeddb_core::set_auto_compact_time_share_pct(pct);
    }
    if let Some(ms) = args.auto_compact_checkpoint_wait_ms {
        rasterizeddb_core::set_auto_compact_checkpoint_wait_ms(ms);
    }
    {
        use rasterizeddb_core::core::index::paged;
        if let Some(spec) = args.index_residency.as_deref() {
            match paged::Residency::parse(spec) {
                Some(r) => paged::set_residency(r),
                None => {
                    return Err(std::io::Error::other(format!(
                        "--index-residency {:?}: expected memory, hybrid or disk",
                        spec
                    )));
                }
            }
        }
        if let Some(mb) = args.index_cache_mb {
            paged::set_cache_mb(mb);
        }
        if let Some(mb) = args.index_delta_mb {
            paged::set_delta_mb(mb);
        }
    }
    if let Some(spec) = args.index_storage.as_deref() {
        use rasterizeddb_core::core::index_store::load::settings::{IndexStorage, set_index_storage};
        match IndexStorage::parse(spec) {
            Some(s) => set_index_storage(s),
            None => {
                return Err(std::io::Error::other(format!(
                    "--index-storage {:?}: expected rebuild or snapshot",
                    spec
                )));
            }
        }
    }

    // Filter tuning. These seed the same runtime state `SET FILTER ...` writes,
    // so a flag is just the starting value rather than a separate mechanism.
    {
        let f = rasterizeddb_core::filter_settings();
        if let Some(v) = args.filter_enabled {
            f.set_enabled(v);
        }
        if let Some(v) = args.filter_backfill {
            f.set_backfill_on_open(v);
        }
        if let Some(v) = args.filter_min_pruning_ratio {
            f.set_min_pruning_ratio(v);
        }
        if let Some(v) = args.filter_checkpoint_secs {
            f.set_checkpoint_interval_secs(v);
        }
        f.update_global(|o| {
            if let Some(v) = args.filter_min_f {
                o.min_f = Some(v);
            }
            if let Some(v) = args.filter_default_f {
                o.default_f = Some(v);
            }
            if let Some(v) = args.filter_max_f {
                o.max_f = Some(v);
            }
            if let Some(v) = args.filter_min_selectivity {
                o.min_selectivity = Some(v);
            }
            if let Some(v) = args.filter_min_table_rows {
                o.min_table_rows = Some(v);
            }
            if let Some(v) = args.filter_bloom {
                o.bloom = Some(v);
            }
            if let Some(v) = args.filter_zone_bounds {
                o.zone_bounds = Some(v);
            }
        });
    }

    if let Some(v) = args.json_shadow_tables {
        // Shadow tables are plain tables keyed by a per-row reference, not by
        // the document's shard key, so a shard cannot keep them with their
        // rows (sharding-plan.md B1a.11).
        #[cfg(feature = "sharding")]
        if v && rasterizeddb_core::core::shard::map_state::current().is_some() {
            eprintln!("--json-shadow-tables is not supported on a shard (--role shard)");
            std::process::exit(2);
        }
        let _ = rasterizeddb_core::JSON_SHADOW_TABLES.set(v);
        if v {
            log::info!(
                "JSON columns will be shredded into shadow tables; documents whose keys are \
                 data load quadratically under this setting"
            );
        }
    }

    // Under the flags, which seeded their keys above; before any database
    // opens, so the opens see the values.
    apply_saved_hot_keys(&args, &stored_settings);

    let cache_size = args.cache_size.unwrap_or(query_cache::DEFAULT_ENTRIES);
    let enable_cache = args.enable_cache.unwrap_or(false);
    query_cache::set_entries(cache_size);
    if let Some(budget) = args.query_cache_bytes.as_deref() {
        match rasterizeddb_core::core::write_floor::parse_size(budget) {
            Some(bytes) => query_cache::set_byte_budget(bytes),
            None => {
                eprintln!("--query-cache-bytes {budget:?} is not a size: write it as 256MB, 1GiB or a byte count");
                std::process::exit(2);
            }
        }
    }
    if let Some(on) = args.wal_commit_time.as_deref() {
        match on.trim().to_ascii_lowercase().as_str() {
            "on" | "true" | "1" | "yes" => rasterizeddb_core::core::wal::set_commit_times(true),
            "off" | "false" | "0" | "no" => rasterizeddb_core::core::wal::set_commit_times(false),
            _ => {
                eprintln!("--wal-commit-time {on:?}: write on or off");
                std::process::exit(2);
            }
        }
    }
    if let Some(on) = args.memory_guard_drop_caches.as_deref() {
        match on.trim().to_ascii_lowercase().as_str() {
            "on" | "true" | "1" | "yes" => rasterizeddb_core::core::memory_guard::set_drop_caches(true),
            "off" | "false" | "0" | "no" => rasterizeddb_core::core::memory_guard::set_drop_caches(false),
            _ => {
                eprintln!("--memory-guard-drop-caches {on:?}: write on or off");
                std::process::exit(2);
            }
        }
    }

    // `init` sizes the slot array itself; the cache is only reachable once the
    // flag is set, so building it first keeps a query from ever seeing a
    // half-configured cache.
    if enable_cache {
        query_cache::init(cache_size);
    }

    query_cache::ENABLE_CACHE.get_or_init(|| enable_cache);

    let rt = Builder::new_multi_thread()
        .worker_threads(
            config
                .concurrent_threads
                .unwrap_or(rasterizeddb_core::max_permits_threads()),
        )
        .thread_stack_size(STACK_SIZE)
        // A worker collects its own allocator heap after an idle trim.
        .on_thread_park(rasterizeddb_core::idle_trim::on_worker_park)
        .on_thread_stop(rasterizeddb_core::idle_trim::on_thread_stop)
        .enable_all()
        .build()?;

    rt.block_on(async {
        unsafe { env::set_var("RUST_BACKTRACE", "full"); }

        let level = args.log_level.unwrap_or(LevelFilter::Error);

        // `--log-level` sets every module's level; `RUST_LOG`, when set,
        // refines it per module (`warn,rasterizeddb_core::core::auto_compact=info`).
        env_logger::Builder::new()
            .filter_level(level)
            .parse_default_env()
            .init();

        // A panic is caught where a statement or a background task runs and
        // the server goes on, so the default hook's stderr line was its only
        // trace, and outside a terminal often lost. Sent to the log as well,
        // with where it happened and a backtrace. Its message is withheld
        // under `--log-statement-values off`: a panic's text can quote a value.
        {
            let default_hook = std::panic::take_hook();
            std::panic::set_hook(Box::new(move |info| {
                let location = info
                    .location()
                    .map(|l| format!("{}:{}", l.file(), l.line()))
                    .unwrap_or_else(|| "an unknown place".to_string());
                let message = if rasterizeddb_core::core::redact::log_values() {
                    info.payload()
                        .downcast_ref::<&str>()
                        .map(|s| s.to_string())
                        .or_else(|| info.payload().downcast_ref::<String>().cloned())
                        .unwrap_or_else(|| "(no message)".to_string())
                } else {
                    "(message withheld: --log-statement-values off)".to_string()
                };
                log::error!(
                    "panic at {location} on thread {:?}: {message}\n{}",
                    std::thread::current().name().unwrap_or("unnamed"),
                    std::backtrace::Backtrace::force_capture()
                );
                default_hook(info);
            }));
        }

        // SIGUSR2: this server's place taken by the binary now at its path.
        rasterizeddb_core::handover::watch_signal(handover_options(&args));
        rasterizeddb_core::shutdown::set_stop_deadline(args.stop_deadline_secs);

        // Freed heap goes back to the kernel once the server has been quiet
        // for a few seconds (`idle_trim`); `RDB_IDLE_TRIM=0` turns it off.
        rasterizeddb_core::idle_trim::server_runtime();
        rasterizeddb_core::idle_trim::spawn();
        // With a tenancy policy, a statement that computes holds up no
        // other connection; `RDB_RUNTIME_PULSE` (0 or 1) decides it.
        rasterizeddb_core::core::pulse::start();

        {
            let cpu = rasterizeddb_core::simds::cpu::features();
            // Printed, not logged: the default level is `error`, and which
            // path the kernels run is the first thing to know when a number
            // measured on one machine does not reproduce on another.
            println!(
                "SIMD: {} on {} [{}]{}; scan prefilter {}",
                simd_level,
                rasterizeddb_core::simds::cpu::describe_cpu(cpu),
                cpu.flag_list(),
                if cpu.fast_pext() { ", fast PEXT" } else { "" },
                if rasterizeddb_core::core::processor::prefilter::enabled() { "on" } else { "off" },
            );
            // Printed for the same reason: a unit without LimitNOFILE leaves
            // a small partition budget, which shows as closes and reopens.
            println!(
                "descriptors: soft limit {nofile_now}{}; partition open budget {open_budget} of max_open {max_open}",
                if nofile_now != nofile_before { format!(" (raised from {nofile_before})") } else { String::new() },
            );
            // Said plainly when the hard limit is what stops the budget
            // short of max_open: no setting here can fix it, the unit can.
            let wanted = rasterizeddb_core::core::partition::budget::descriptors_for(max_open);
            if let Some(hard) = rasterizeddb_core::core::partition::budget::hard_descriptor_limit()
                && nofile_now < wanted
                && hard <= nofile_now
            {
                println!(
                    "descriptors: the hard limit {hard} caps the soft limit below the {wanted} that \
                     {max_open} open partitions need, so at most {open_budget} stay open; raise the \
                     hard limit (LimitNOFILE= in the unit, or ulimit -Hn) to at least {wanted}"
                );
            }
        }

        #[cfg(debug_assertions)]
        let db_location = if args.in_memory {
            ""
        } else {
            config.location.as_deref().unwrap_or("/mnt/Volume4/test_db")
        };

        // `--restore-to` writes somewhere else and exits: it opens nothing at
        // the location, so it does not need one.
        #[cfg(feature = "s3_backup")]
        let standalone_restore = args.backup.restore_to.is_some();
        #[cfg(not(feature = "s3_backup"))]
        let standalone_restore = false;
        #[cfg(not(debug_assertions))]
        let db_location = if args.in_memory {
            ""
        } else {
            match config.location.as_deref() {
                Some(location) => location,
                None if standalone_restore => "",
                None => {
                    eprintln!("error: --location <PATH> is required unless --in-memory or --restore-to is given");
                    std::process::exit(2);
                }
            }
        };
        #[cfg(debug_assertions)]
        let _ = standalone_restore;

        // While nothing is waited for yet: the first login needs it.
        rasterizeddb_core::auth::seed_random_early();

        // Everything above only read. A server taking over from a running
        // one waits here until that one has closed the data directory.
        rasterizeddb_core::handover::take_data(std::path::Path::new(db_location));

        // The probes and metrics, before the databases: opening them can take
        // long, and from outside a server that does it must not look dead.
        // Not for a run that serves nothing.
        #[cfg(feature = "ops_http")]
        let ops = {
            let one_shot = standalone_restore;
            #[cfg(feature = "pg_import")]
            let one_shot = one_shot || args.pg_import.wants_import();
            match args.ops_listen {
                Some(addr) if !one_shot => match rasterizeddb_core::ops_http::open(addr).await {
                    Ok(ops) => {
                        println!("Ops endpoints (/livez, /readyz, /metrics) on http://{addr}");
                        Some(ops)
                    }
                    Err(e) => {
                        eprintln!("--ops-listen {addr}: {e}");
                        std::process::exit(2);
                    }
                },
                _ => None,
            }
        };

        // Before anything opens a table: a restore rewrites the files the
        // engine is about to memory-map, and the WAL recovery that
        // `Database::new_with_backend` runs would otherwise replay the old
        // log over the newly restored data.
        #[cfg(feature = "s3_backup")]
        if args.backup.wants_restore() {
            match backup_args::run_restore(&args.backup, db_location).await {
                Ok(true) => return,
                Ok(false) => {}
                Err(e) => {
                    eprintln!("{e}");
                    std::process::exit(2);
                }
            }
        }

        // Storage locations before the catalogue opens, not after. A backup
        // location decides whether a file is mirrored *when that file is
        // opened*, so a location applied to an already-open database would
        // leave the catalogue's own files unmirrored until the next restart —
        // and a backup directory holding every table but not the list of them
        // does not open as a database.
        //
        // Refused rather than warned about: an operator who asked for a second
        // disk and silently got one directory finds out when it fills.
        #[cfg(feature = "storage_pools")]
        if !args.in_memory {
            if let Err(e) = apply_storage_flags(&config, db_location) {
                eprintln!("{e}");
                std::process::exit(2);
            }
        }

        // The storage check: what the data root and every other storage
        // location are mounted on.
        if !args.in_memory {
            let mode = match rasterizeddb_core::core::storage_check::Mode::parse(args.storage_check.as_deref().unwrap_or("warn")) {
                Ok(mode) => mode,
                Err(e) => {
                    eprintln!("--storage-check: {e}");
                    std::process::exit(2);
                }
            };
            let mut paths = vec![db_location.to_string()];
            #[cfg(feature = "storage_pools")]
            paths.extend(args.storage_location.iter().filter_map(|spec| parse_location_spec(spec).ok().map(|(p, _, _)| p)));
            if let Err(e) = rasterizeddb_core::core::storage_check::run(mode, &paths) {
                eprintln!("{e}");
                std::process::exit(2);
            }
        }
        if let Some(ms) = args.slow_sync_warn_ms {
            rasterizeddb_core::core::wal::set_slow_sync_warn_ms(ms);
        }
        if let Some(hours) = args.scrub_interval_hours {
            if !hours.is_finite() || hours < 0.0 {
                eprintln!("--scrub-interval-hours {hours} is not a number of hours (0 is off)");
                std::process::exit(2);
            }
            rasterizeddb_core::core::scrub::set_interval_hours(hours);
        }
        if let Some(mb) = args.scrub_rate_mb {
            rasterizeddb_core::core::scrub::set_rate_mb(mb);
        }

        // The write floor: the data root and every other storage location.
        if let Some(size) = args.write_min_free.as_deref()
            && !args.in_memory
        {
            let Some(floor) = rasterizeddb_core::core::write_floor::parse_size(size) else {
                eprintln!("--write-min-free {size:?} is not a size: write it as 512MB, 2GiB or a byte count");
                std::process::exit(2);
            };
            let mut paths = vec![db_location.to_string()];
            #[cfg(feature = "storage_pools")]
            paths.extend(args.storage_location.iter().filter_map(|spec| parse_location_spec(spec).ok().map(|(p, _, _)| p)));
            rasterizeddb_core::core::write_floor::start(floor, paths);
        }
        let shared = rasterizeddb_core::core::policy_hooks::installed();
        if let Some(limit) = rasterizeddb_core::core::memory_guard::limit_or_default(args.memory_limit.as_deref(), shared) {
            match rasterizeddb_core::core::memory_guard::parse_limit(limit) {
                Some(bytes) => rasterizeddb_core::core::memory_guard::start(bytes),
                // A share of memory this platform cannot read (a profile's
                // 90% off Linux and Windows) leaves the guard off rather
                // than refusing the start.
                None if limit.trim().ends_with('%') && !cfg!(any(target_os = "linux", windows)) => {
                    eprintln!("WARNING: --memory-limit {limit}: this platform does not report memory; the guard is off")
                }
                None => {
                    eprintln!("--memory-limit {limit:?} is not a size: write it as 8GiB, a byte count or a share like 90%");
                    std::process::exit(2);
                }
            }
        }

        if let Some(budget) = args.statement_memory.as_deref() {
            match rasterizeddb_core::core::write_floor::parse_size(budget) {
                Some(bytes) => rasterizeddb_core::core::cancel::set_default_memory_budget(bytes),
                None => {
                    eprintln!("--statement-memory {budget:?} is not a size: write it as 256MB, 1GiB or a byte count");
                    std::process::exit(2);
                }
            }
        }

        rasterizeddb_core::core::database::opening::set_open_parallel(args.open_parallel);

        // One catalogue, holding the default database and every other database
        // found under the location. The root directory *is* the default
        // database, so a data directory written by a single-database build
        // opens as a catalogue of one with nothing moved.
        let catalog = match rasterizeddb_core::core::database::catalog::DatabaseCatalog::open(
            (!args.in_memory).then_some(db_location),
            &args.pg_default_db,
        )
        .await
        {
            Ok(catalog) => catalog,
            Err(e) => {
                eprintln!("could not open the database catalogue: {e}");
                std::process::exit(2);
            }
        };

        // An import builds a database and stops. Run here, after the catalogue
        // is open — it needs somewhere to create the new database — and before
        // replication, backups or a listener start, none of which have anything
        // to do with a one-shot migration.
        #[cfg(feature = "pg_import")]
        if args.pg_import.wants_import() {
            match pg_import_args::run_import(&args.pg_import, &catalog).await {
                Ok(true) => return,
                Ok(false) => {}
                Err(e) => {
                    eprintln!("{e}");
                    std::process::exit(2);
                }
            }
        }

        #[cfg(feature = "logical_replication")]
        rasterizeddb_core::core::cdc::set_slot_budget(args.replication_slot_memory_mb.saturating_mul(1 << 20));

        match args.vector_index_cache.trim().to_ascii_lowercase().as_str() {
            "on" => {}
            "off" => rasterizeddb_core::core::vector::set_graph_cache(false),
            other => {
                eprintln!("--vector-index-cache takes on or off, not {other:?}");
                std::process::exit(2);
            }
        }
        match args.vector_index_quantize.trim().to_ascii_lowercase().as_str() {
            "off" => {}
            "on" => rasterizeddb_core::core::vector::set_graph_quantize(true),
            other => {
                eprintln!("--vector-index-quantize takes on or off, not {other:?}");
                std::process::exit(2);
            }
        }
        match args.search_rank_index.trim().to_ascii_lowercase().as_str() {
            "on" => {}
            "off" => rasterizeddb_core::core::search::ranks::set_enabled(false),
            other => {
                eprintln!("--search-rank-index takes on or off, not {other:?}");
                std::process::exit(2);
            }
        }
        match args.vector_nearest_scan.trim().to_ascii_lowercase().as_str() {
            "on" => {}
            "off" => rasterizeddb_core::core::vector::set_nearest_scan(false),
            other => {
                eprintln!("--vector-nearest-scan takes on or off, not {other:?}");
                std::process::exit(2);
            }
        }

        match args.serializable.to_ascii_lowercase().as_str() {
            "ssi" => {}
            "snapshot" => rasterizeddb_core::core::mvcc::ssi::set_enforced(false),
            other => {
                eprintln!("--serializable {other}: expected ssi or snapshot");
                std::process::exit(2);
            }
        }

        // The probes are about the databases from here on; `/readyz` waits
        // for the listeners.
        #[cfg(feature = "ops_http")]
        if let Some(ops) = &ops {
            ops.serves(catalog.clone());
        }

        // Commit timestamps (`core::shard::clock`), before the first commit
        // or replicated entry of this run.
        #[cfg(feature = "sharding")]
        match args.shard.stamps_commits() {
            Ok(false) => {}
            Ok(true) => {
                let root = catalog.root_path().ok_or_else(|| "the shard has no data directory".to_string());
                if let Err(e) = root.and_then(|r| rasterizeddb_core::core::shard::clock::activate(&r, &catalog)) {
                    eprintln!("--commit-timestamps: {e}");
                    std::process::exit(2);
                }
            }
            Err(e) => {
                eprintln!("{e}");
                std::process::exit(2);
            }
        }

        // The shard's Raft group (sharding-plan.md B3): its store, its
        // runtime, the apply into the catalogue, and the peers' listener.
        #[cfg(feature = "sharding_raft")]
        match args.shard.raft() {
            Ok(Some((id, mut net))) => {
                use rasterizeddb_core::core::shard::{raft_apply, raft_group, raft_net, raft_store};
                match args.shard.raft_fsync.to_ascii_lowercase().as_str() {
                    "on" | "true" | "1" => raft_store::set_sync(true),
                    "off" | "false" | "0" => raft_store::set_sync(false),
                    other => {
                        eprintln!("--raft-fsync {other}: write on or off");
                        std::process::exit(2);
                    }
                }
                let lease = match args.shard.raft_reads() {
                    Ok((mode, lease)) => {
                        raft_apply::set_read_mode(mode);
                        // Certified members serve reads at their own
                        // snapshots: no lease to keep.
                        lease.filter(|_| args.shard.raft_mode != "certified")
                    }
                    Err(e) => {
                        eprintln!("{e}");
                        std::process::exit(2);
                    }
                };
                let dir = std::path::Path::new(args.location.as_deref().unwrap_or(".")).join("raft");
                let (store, restored) = match raft_store::RaftStore::open(&dir) {
                    Ok(s) => s,
                    Err(e) => {
                        eprintln!("the raft store: {e}");
                        std::process::exit(2);
                    }
                };
                // A clone that split off begins a group of its own, alone;
                // `--raft-join` still names the source's, which may go on
                // sending to it.
                let split_off = args.shard.raft_clone && raft_split_off.is_some();
                let mut refused: Vec<u64> = raft_split_off.iter().flat_map(|o| o.source.iter().copied()).collect();
                if split_off {
                    refused.extend(net.peers.keys().copied());
                    net.peers.clear();
                }
                let joining = !args.shard.raft_join.is_empty() && !split_off;
                if joining && args.shard.raft_clone {
                    let shard = args.shard.shard_id.unwrap_or(0);
                    raft_apply::set_clone(shard);
                    println!("Raft learner {id}: copying the shard of {:?} to become shard {shard}", args.shard.raft_join);
                }
                let peer_ids: Vec<u64> = net.peers.keys().copied().collect();
                let leadership = match args.shard.raft_leadership(id, &peer_ids) {
                    Ok(l) => l,
                    Err(e) => {
                        eprintln!("{e}");
                        std::process::exit(2);
                    }
                };
                let witness = leadership.witnesses.contains(&id);
                // A snapshot installed before this start: each database's
                // first transaction id from now on, before any is issued.
                if let Some(root) = args.location.as_deref()
                    && let Err(e) = rasterizeddb_core::core::shard::raft_snapshot::record_horizons(std::path::Path::new(root), &catalog)
                {
                    eprintln!("the raft snapshot just installed: {e}");
                    std::process::exit(2);
                }
                if let Some(root) = args.location.as_deref()
                    && let Err(e) = rasterizeddb_core::core::shard::raft_snapshot::settle_vaults(std::path::Path::new(root), &catalog).await
                {
                    eprintln!("the vaults of the raft snapshot just installed: {e}");
                    std::process::exit(2);
                }
                if restored.snapshot.is_some()
                    && let Err(e) = rasterizeddb_core::core::shard::raft_snapshot::drop_prepared_once(
                        std::path::Path::new(args.location.as_deref().unwrap_or(".")),
                        &catalog,
                    )
                {
                    eprintln!("the raft snapshot just installed: {e}");
                    std::process::exit(2);
                }
                let machine: Box<dyn raft_group::StateMachine> = if witness {
                    println!("Raft witness {id}: votes and keeps the log, holds no data and serves no sessions");
                    Box::new(raft_apply::WitnessMachine::default())
                } else {
                    match raft_apply::ShardMachine::new(catalog.clone(), id, args.shard.raft_log_keep) {
                        Ok(m) => Box::new(m),
                        Err(e) => {
                            eprintln!("the raft state machine: {e}");
                            std::process::exit(2);
                        }
                    }
                };
                let transport = match raft_net::RastcpTransport::new(net.clone(), &dir) {
                    Ok(t) => t,
                    Err(e) => {
                        eprintln!("the raft group's members: {e}");
                        std::process::exit(2);
                    }
                };
                let ask: rasterizeddb_core::core::shard::raft_snapshot::ChunkFetcher = {
                    let transport = transport.clone();
                    std::sync::Arc::new(move |to, bytes| {
                        let transport = transport.clone();
                        Box::pin(async move { transport.request(to, bytes).await })
                    })
                };
                let snapshots: std::sync::Arc<dyn raft_group::Snapshots> =
                    std::sync::Arc::new(rasterizeddb_core::core::shard::raft_snapshot::NodeSnapshots { catalog: catalog.clone(), node: id, ask });
                let initial = if joining {
                    rasterizeddb_raft::Config { voters: net.peers.keys().copied().collect(), learners: [id].into() }
                } else {
                    rasterizeddb_raft::Config::new(std::iter::once(id).chain(net.peers.keys().copied()))
                };
                let group = raft_group::Group::start(
                    id,
                    store,
                    restored,
                    initial,
                    rasterizeddb_raft::Timing::default(),
                    machine,
                    std::sync::Arc::new(raft_net::Sender(transport.clone())),
                    raft_group::Options { leadership, log_keep: args.shard.raft_log_keep, snapshots: Some(snapshots), lease, joining, refused },
                );
                raft_apply::install(group.clone(), id, catalog.clone());
                rasterizeddb_core::core::shard::members::start(transport, &dir);
                // Certified multi-primary: every member takes writes, and
                // sequences interleave by this member's place among the
                // voters (docs/certified-replication.md).
                if args.shard.raft_mode == "certified" {
                    if args.replication || !args.peer.is_empty() {
                        eprintln!(
                            "--raft-mode certified replicates every write itself: leave out --replication and --peer \
                             (one replication path per node)"
                        );
                        std::process::exit(2);
                    }
                    let mut voters: Vec<u64> = std::iter::once(id).chain(net.peers.keys().copied()).collect();
                    voters.sort_unstable();
                    let slot = voters.iter().position(|v| *v == id).unwrap_or(0) as u64;
                    rasterizeddb_core::core::shard::certified::set_leader_wait(args.shard.raft_leader_wait_ms);
                    rasterizeddb_core::core::shard::certified::activate(args.shard.raft_seq_stride, slot);
                    // The other members commit through this one while it
                    // leads. It hands leadership over as it begins to stop,
                    // and again when it comes back (`--raft-preferred-leader`)
                    // before the last session has ended.
                    let leading = group.clone();
                    rasterizeddb_core::shutdown::on_termination(move || {
                        tokio::spawn(async move {
                            loop {
                                leading.step_down(RAFT_STEP_DOWN).await;
                                tokio::time::sleep(std::time::Duration::from_millis(200)).await;
                            }
                        });
                    });
                    println!(
                        "Certified multi-primary replication: member {id} of {} (sequence class {slot} of {})",
                        voters.len(),
                        args.shard.raft_seq_stride
                    );
                }
                // Bound here, not in the task: a socket handed over by the
                // server before this one is closed if nobody has taken it
                // when this one says it serves.
                match raft_net::bind(&net).await {
                    Ok(server) => {
                        tokio::spawn(async move {
                            if let Err(e) = raft_net::serve(server, group).await {
                                log::error!("the raft listener stopped: {e}");
                            }
                        });
                    }
                    Err(e) => log::error!("the raft listener stopped: {e}"),
                }
            }
            Ok(None) => {}
            Err(e) => {
                eprintln!("{e}");
                std::process::exit(2);
            }
        }

        // The gateways' endpoint on a shard (rshard, mTLS), on the catalogue
        // so a virtual session can attach to any database.
        #[cfg(feature = "sharding")]
        match args.shard.listener() {
            Ok(Some(config)) => {
                let catalog = catalog.clone();
                // At the stop signal the gateways' requests are refused
                // before effect, so a gateway holds them for the process
                // that starts next; those running finish (`drain`, below).
                rasterizeddb_core::shutdown::on_termination(rasterizeddb_core::core::shard::rshard::stop_admitting);
                // A shard the gateways cannot reach only looks alive: its
                // own pgwire answers, every routed statement fails. Its
                // listener failing (a port in use, a bad certificate)
                // ends the process, for the supervisor to see.
                let stopped = |e: std::io::Error| -> ! {
                    log::error!("the rshard listener stopped: {e}; a shard cannot run without it, exiting");
                    eprintln!("the rshard listener stopped: {e}; a shard cannot run without it, exiting");
                    std::process::exit(2);
                };
                // Bound before the start goes on, as the raft listener is.
                let server = match rasterizeddb_core::core::shard::rshard::bind(&config).await {
                    Ok(server) => server,
                    Err(e) => stopped(e),
                };
                tokio::spawn(async move {
                    if let Err(e) = rasterizeddb_core::core::shard::rshard::serve_on(catalog, server).await {
                        stopped(e);
                    }
                });
            }
            Ok(None) => {}
            Err(e) => {
                eprintln!("{e}");
                std::process::exit(2);
            }
        }

        // Backups and the rastcp protocol are single-database and act on the
        // default one. Replication starts from it and carries every database
        // (`Database::start_replication_with`); the PostgreSQL listener routes
        // by name.
        let arc_database = catalog
            .get(&args.pg_default_db)
            .expect("the catalogue always holds its default database");

        // Replication's files are settled at every start that finds them,
        // switched on or not: see `Database::open_replication_storage`. Before
        // the configuration below, which does not change what they hold.
        rasterizeddb_core::core::database::catalog::register_served(catalog.clone());
        // Databases held to a number of bytes by a tenancy policy.
        match args.tenant_quotas.to_ascii_lowercase().as_str() {
            "on" | "true" | "1" => {
                if rasterizeddb_core::core::policy_hooks::installed() {
                    tokio::spawn(rasterizeddb_core::core::tenant_quota::run(catalog.clone()));
                }
                rasterizeddb_core::core::tenant_limits::start(catalog.clone());
            }
            "off" | "false" | "0" => rasterizeddb_core::core::tenant_quota::set_enabled(false),
            other => {
                eprintln!("--tenant-quotas {other}: write on or off");
                std::process::exit(2);
            }
        }
        // Every database's, each in its own directory: they all replicate.
        for database in catalog.all() {
            if database.has_replication_files() {
                if let Err(e) = database.open_replication_storage() {
                    eprintln!("replication storage of database \"{}\" could not be opened: {e}", database.name);
                    std::process::exit(2);
                }
            }
        }

        // Started before the SQL listener, so a node is ready to take its
        // peers' transactions by the time it is ready to take a client's.
        // Configuration is applied either way: a node started without
        // `--replication` can still be brought up later with
        // `REPLICATION ENABLE`, and the flags are what it comes up as.
        if args.node_id.is_some() || args.replication || !args.peer.is_empty() {
            match replication_config(&args) {
                Ok(replication) => {
                    if let Err(e) = arc_database.replication.set_config(replication) {
                        eprintln!("replication configuration rejected: {e}");
                        std::process::exit(2);
                    }
                    if args.replication {
                        // With the catalogue: every database replicates,
                        // each over links of its own to the one listener.
                        if let Err(e) = Database::start_replication_with(arc_database.clone(), Some(catalog.clone())) {
                            eprintln!("replication could not start: {e}");
                            std::process::exit(2);
                        }
                    }
                }
                Err(e) => {
                    eprintln!("{e}");
                    std::process::exit(2);
                }
            }
        }

        // After the database is open, so the log exists for checkpoints to
        // hand their segments to, and so a first snapshot describes a
        // recovered database rather than one mid-replay.
        #[cfg(feature = "s3_backup")]
        if args.backup.enabled() {
            match args.backup.to_config() {
                Ok(config) => {
                    let installed = if args.backup.start_offline {
                        rasterizeddb_core::core::backup::install_waiting(config, db_location).await
                    } else {
                        rasterizeddb_core::core::backup::install(config, db_location).await
                    };
                    match installed {
                        Ok(service) => {
                            log::info!(
                                "Backing up to s3://{}/{} as instance {}{}",
                                service.config().bucket,
                                service.config().normalized_prefix(),
                                service.instance_id(),
                                if service.catalogue_state()
                                    == rasterizeddb_core::core::backup::CatalogueState::Loaded
                                {
                                    ""
                                } else {
                                    " (bucket unreachable: holding the log locally until it answers)"
                                }
                            );
                            // Flush what is still staged before the process
                            // leaves, so a clean stop costs no recovery window.
                            let on_exit = service.clone();
                            rasterizeddb_core::shutdown::on_termination(move || {
                                let service = on_exit.clone();
                                tokio::spawn(async move { service.shutdown().await });
                            });
                            // Standby copies of other servers' databases read
                            // their prefixes with this bucket's settings, and
                            // resume what they followed before the restart.
                            match rasterizeddb_core::core::backup::standby::install(
                                service.config().clone(),
                                std::path::Path::new(db_location),
                                Some(catalog.clone()),
                                rasterizeddb_core::core::backup::standby::StandbyConfig {
                                    round_secs: args.backup.standby_round_secs,
                                    ..Default::default()
                                },
                            )
                            .await
                            {
                                Ok(standby) if !standby.is_empty() => {
                                    log::info!("Standby: resumed {} followed database(s)", standby.status().len())
                                }
                                Ok(_) => {}
                                Err(e) => {
                                    eprintln!("could not resume the standby copies: {e}");
                                    std::process::exit(2);
                                }
                            }
                            // Only on top of a catalogue that already holds
                            // one. An empty prefix has its base snapshot on the
                            // way from the service itself, and taking one here
                            // as well would upload the whole database twice on
                            // a first boot.
                            if args.backup.backup_now
                                && !service.manifest_snapshot().await.snapshots.is_empty()
                            {
                                if let Err(e) = service.snapshot_now().await {
                                    eprintln!("initial snapshot failed: {e}");
                                }
                            }
                        }
                        // Refusing to start: an operator who asked for backups
                        // and silently got none is worse off than one who is
                        // told why at boot. With --s3-start-offline only a
                        // bucket that answers wrongly (another instance's
                        // catalogue) gets here; one that does not answer is
                        // waited for instead.
                        Err(e) => {
                            eprintln!("could not start backups: {e}");
                            std::process::exit(2);
                        }
                    }
                }
                Err(e) => {
                    eprintln!("{e}");
                    std::process::exit(2);
                }
            }
        }

        // The Redis protocol, beside whichever SQL protocol runs below. Bound
        // here so a port that cannot be had stops the start-up with the
        // reason, rather than failing quietly in a task.
        #[cfg(feature = "kv_cache")]
        {
            if let Err(e) = args.kv.apply() {
                eprintln!("{e}");
                std::process::exit(2);
            }
            let (socket_mode, socket_group) = socket_permissions(&args);
            match args.kv.listener(
                &args.pg_user,
                socket_mode,
                socket_group,
                args.pg_cert.as_deref(),
                args.pg_key.as_deref(),
            ) {
                Ok(Some(config)) => {
                    match rasterizeddb_core::core::kv_cache::resp::bind(&config).await {
                        Ok(listener) => {
                            // `AUTH role@database` reaches every database.
                            let database = rasterizeddb_core::core::listen::Served::new(arc_database.clone(), Some(catalog.clone()));
                            let handle = arc_database.kv_cache.clone();
                            // Moved into the task: the socket file is removed
                            // when the listener is dropped.
                            tokio::spawn(async move {
                                if let Err(e) =
                                    rasterizeddb_core::core::kv_cache::resp::serve(listener, database, handle, config)
                                        .await
                                {
                                    log::error!("kv cache: the Redis listener stopped: {e}");
                                }
                            });
                        }
                        Err(e) => {
                            eprintln!("could not start the Redis protocol listener: {e}");
                            std::process::exit(2);
                        }
                    }
                }
                Ok(None) => {}
                Err(e) => {
                    eprintln!("{e}");
                    std::process::exit(2);
                }
            }
        }

        let serves_native = matches!(args.protocol, Protocol::Rastcp | Protocol::Both);
        let serves_pgwire = matches!(args.protocol, Protocol::Pgwire | Protocol::Both);

        // Each side's flags are read and checked before either listener
        // starts, so a bad flag for one protocol never leaves the other
        // serving in a process that is about to exit.
        let native = if serves_native {
            Some({
                let Some(method) = rasterizeddb_core::auth::AuthMethod::parse(&args.rdb_auth)
                else {
                    eprintln!(
                        "unknown --rdb-auth {:?}: expected trust, scram-sha-256 or cert (with --pg-client-ca)",
                        args.rdb_auth
                    );
                    std::process::exit(2);
                };

                let auth = rasterizeddb_core::native_auth::NativeAuthConfig {
                    method,
                    bootstrap_user: args.rdb_user.clone(),
                    // The environment variable keeps the password out of `ps`.
                    bootstrap_password: args
                        .rdb_password
                        .clone()
                        .or_else(|| std::env::var("RASTERIZEDDB_PASSWORD").ok())
                        .filter(|password| !password.is_empty()),
                };

                if let Err(e) = auth.validate() {
                    eprintln!("{e}");
                    std::process::exit(2);
                }

                let mut listen =
                    rasterizeddb_core::core::database::NativeListen::default();
                if let Some(addr) = args.rdb_addr.clone() {
                    listen.addr = addr;
                }
                if let Some(port) = args.rdb_port {
                    listen.port = port;
                }
                if let Some(seconds) = args.rdb_request_timeout {
                    if seconds == 0 {
                        eprintln!("--rdb-request-timeout 0: a request has to be given some time; use a number of seconds");
                        std::process::exit(2);
                    }
                    listen.request_timeout = Some(std::time::Duration::from_secs(seconds));
                }
                if let (Some(cert), Some(key)) = (&args.rdb_cert, &args.rdb_key) {
                    // Read now, so a wrong path stops the start-up with its
                    // own message rather than as a failed bind.
                    if let Err(e) = rastcp::tls::load_certificates(cert)
                        .and_then(|_| rastcp::tls::load_private_key(key))
                    {
                        eprintln!("--rdb-cert/--rdb-key: {e}");
                        std::process::exit(2);
                    }
                    listen.certificate = Some((cert.clone(), key.clone()));
                }
                listen.tcp = match args.rdb_tcp.trim().to_ascii_lowercase().as_str() {
                    "on" | "true" | "yes" => true,
                    "off" | "false" | "no" => false,
                    other => {
                        eprintln!("--rdb-tcp {other:?}: expected on or off");
                        std::process::exit(2);
                    }
                };
                if !listen.tcp && args.rdb_socket.is_none() {
                    eprintln!("--rdb-tcp off needs --rdb-socket: there would be nothing to connect to");
                    std::process::exit(2);
                }
                if let Some(path) = args.rdb_socket.clone() {
                    let mut socket = rasterizeddb_core::core::database::NativeSocket::new(path);
                    let (mode, group) = socket_permissions(&args);
                    socket.mode = mode;
                    socket.group = group;

                    if let Some(text) = args.rdb_socket_auth.as_deref() {
                        let Some(method) = rasterizeddb_core::auth::AuthMethod::parse(text) else {
                            eprintln!(
                                "unknown --rdb-socket-auth {:?}: expected peer, scram-sha-256 or trust",
                                text
                            );
                            std::process::exit(2);
                        };
                        if let Err(e) =
                            rasterizeddb_core::native_auth::NativeAuthConfig::validate_socket_method(
                                method,
                            )
                        {
                            eprintln!("{e}");
                            std::process::exit(2);
                        }
                        socket.method = Some(method);
                    }

                    listen.socket = Some(socket);
                } else if args.rdb_socket_auth.is_some() {
                    eprintln!("--rdb-socket-auth needs --rdb-socket");
                    std::process::exit(2);
                }

                (auth, listen)
            })
        } else {
            None
        };

        let pgwire = if serves_pgwire {
            Some({
                // Run a PostgreSQL-wire-compatible server.
                let tls_mode = match args.pg_tls {
                    PgTlsMode::Disable => rasterizeddb_core::pgwire::TlsMode::Disable,
                    PgTlsMode::Prefer => rasterizeddb_core::pgwire::TlsMode::Prefer,
                    PgTlsMode::Require => rasterizeddb_core::pgwire::TlsMode::Require,
                };

                let tls = rasterizeddb_core::pgwire::TlsConfig {
                    mode: tls_mode,
                    // With neither path given a self-signed certificate is
                    // generated at start-up, so an encrypted listener needs no
                    // preparation.
                    cert_path: args.pg_cert.clone(),
                    key_path: args.pg_key.clone(),
                };

                let Some(method) = rasterizeddb_core::auth::AuthMethod::parse(&args.pg_auth) else {
                    eprintln!(
                        "unknown --pg-auth {:?}: expected trust, password, md5 or scram-sha-256",
                        args.pg_auth
                    );
                    std::process::exit(2);
                };
                if let Err(e) = rasterizeddb_core::core::fips::check_auth_method(method) {
                    eprintln!("--pg-auth: {e}");
                    std::process::exit(2);
                }
                if method == rasterizeddb_core::auth::AuthMethod::Cert
                    && (args.pg_client_ca.is_none() || matches!(args.pg_tls, PgTlsMode::Disable))
                {
                    eprintln!(
                        "--pg-auth cert needs TLS and --pg-client-ca: a certificate is only a \
                         login once a CA you trust has signed it"
                    );
                    std::process::exit(2);
                }
                if method == rasterizeddb_core::auth::AuthMethod::Peer {
                    eprintln!(
                        "--pg-auth peer is not offered: over TCP the user would be the caller's \
                         word. Peer authentication is for the unix socket: --pg-socket-auth peer"
                    );
                    std::process::exit(2);
                }

                let pg_tcp = match args.pg_tcp.trim().to_ascii_lowercase().as_str() {
                    "on" | "true" | "yes" => true,
                    "off" | "false" | "no" => false,
                    other => {
                        eprintln!("--pg-tcp {other:?}: expected on or off");
                        std::process::exit(2);
                    }
                };
                if !pg_tcp && args.pg_socket_dir.is_none() {
                    eprintln!("--pg-tcp off needs --pg-socket-dir: there would be nothing to connect to");
                    std::process::exit(2);
                }
                if args.pg_socket_auth.is_some() && args.pg_socket_dir.is_none() {
                    eprintln!("--pg-socket-auth needs --pg-socket-dir");
                    std::process::exit(2);
                }

                let pg_socket = match args.pg_socket_dir.clone() {
                    Some(dir) => {
                        let socket_method = match args.pg_socket_auth.as_deref() {
                            None => None,
                            Some(text) => match rasterizeddb_core::auth::AuthMethod::parse(text) {
                                Some(method) => Some(method),
                                None => {
                                    eprintln!(
                                        "unknown --pg-socket-auth {:?}: expected peer, trust, \
                                         password, md5 or scram-sha-256",
                                        text
                                    );
                                    std::process::exit(2);
                                }
                            },
                        };
                        let (mode, group) = socket_permissions(&args);
                        Some(rasterizeddb_core::pgwire::PgSocket {
                            dir,
                            port: args.pg_port,
                            mode,
                            group,
                            method: socket_method,
                        })
                    }
                    None => None,
                };

                let auth = rasterizeddb_core::pgwire::AuthConfig {
                    method,
                    bootstrap_user: args.pg_user.clone(),
                    bootstrap_password: args
                        .pg_password
                        .clone()
                        .or_else(|| std::env::var("RASTERIZEDDB_PG_PASSWORD").ok())
                        .filter(|p| !p.is_empty()),
                };

                // The native listener refuses a public bind it cannot
                // authenticate; this one always authenticates, but a mode that
                // lets a client downgrade to cleartext puts the SCRAM exchange
                // — and every row after it — on the wire in the clear. Said
                // loudly rather than refused: an operator may terminate TLS in
                // front of the process.
                let public = pg_tcp
                    && args
                        .pg_addr
                        .parse::<std::net::IpAddr>()
                        .map(|ip| !ip.is_loopback())
                        .unwrap_or(true);
                if public && tls_mode != rasterizeddb_core::pgwire::TlsMode::Require {
                    log::warn!(
                        "pgwire is bound to {} with --pg-tls {:?}: clients may connect \
                         unencrypted over a network interface; use --pg-tls require \
                         unless TLS is terminated in front of this process",
                        args.pg_addr,
                        tls_mode
                    );
                }

                let limits = rasterizeddb_core::pgwire::ConnectionLimits {
                    max_connections: args.max_connections as usize,
                    handshake_timeout: args.authentication_timeout,
                    idle_in_transaction_session_timeout: args.idle_in_transaction_session_timeout,
                    idle_session_timeout: args.idle_session_timeout,
                };

                let listen = rasterizeddb_core::pgwire::PgListen {
                    tcp: pg_tcp.then(|| (args.pg_addr.clone(), args.pg_port)),
                    socket: pg_socket,
                };
                (listen, tls, auth, limits)
            })
        } else {
            None
        };

        // Both listeners would otherwise seed an empty role catalogue at
        // once, each checking for roles and each creating its own bootstrap
        // role. The PostgreSQL side goes first, so `--pg-user` with its
        // password is the role a fresh catalogue gets; the native side then
        // finds roles and adds none.
        if let (Some(_), Some((_, _, auth, _))) = (&native, &pgwire) {
            if let Err(e) =
                rasterizeddb_core::pgwire::seed_catalogue_roles(&catalog, auth).await
            {
                eprintln!("could not prepare the role catalogue: {e}");
                rasterizeddb_core::shutdown::finalize();
                std::process::exit(2);
            }
        }

        // The broker's ports, beside the SQL ones. They open only once the
        // role catalogue exists, so a broker client's first login on a new
        // database finds its role: the SQL listeners seed it as they start,
        // which is after this, so it is seeded here the way they would.
        #[cfg(feature = "broker")]
        {
            match (&native, &pgwire) {
                (_, Some((_, _, auth, _))) => {
                    if let Err(e) = rasterizeddb_core::pgwire::seed_catalogue_roles(&catalog, auth).await {
                        eprintln!("could not prepare the role catalogue: {e}");
                        rasterizeddb_core::shutdown::finalize();
                        std::process::exit(2);
                    }
                }
                (Some((auth, _)), None) => {
                    let can_log_in = auth.bootstrap_password.is_some()
                        || rasterizeddb_core::auth::has_login_role(&arc_database).await;
                    if auth.authenticates() && can_log_in {
                        if let Err(e) = rasterizeddb_core::native_auth::seed_roles(&arc_database, auth).await {
                            eprintln!("could not prepare the role catalogue: {e}");
                            rasterizeddb_core::shutdown::finalize();
                            std::process::exit(2);
                        }
                    }
                }
                (None, None) => {}
            }
        }

        // The broker's native protocol, beside the SQL ports. Bound here for
        // the same reason as the Redis port above.
        #[cfg(feature = "broker")]
        {
            if let Err(e) = args.broker.apply() {
                eprintln!("{e}");
                std::process::exit(2);
            }
            // Messages of transactions that committed just before the last
            // stop, under the broker's settings as given.
            for database in catalog.all() {
                rasterizeddb_core::pgwire::broker_outbox::drain_at_start(&database).await;
            }
            #[cfg(feature = "sharding_raft")]
            {
                let catalog = catalog.clone();
                tokio::spawn(rasterizeddb_core::pgwire::broker_outbox::follow_leadership(move || catalog.all()));
            }
            let (socket_mode, socket_group) = socket_permissions(&args);
            match args.broker.native(socket_mode, socket_group, args.pg_cert.as_deref(), args.pg_key.as_deref()) {
                Ok(Some(config)) => match rasterizeddb_core::core::broker::net::bind(&config).await {
                    Ok(listeners) => {
                        // Opened before the port answers, so a damaged log
                        // stops the start-up with its reason.
                        if let Err(e) = arc_database.broker.get() {
                            eprintln!("could not open the broker: {e}");
                            std::process::exit(2);
                        }
                        // `role@database` logins reach every database.
                        let database = rasterizeddb_core::core::listen::Served::new(arc_database.clone(), Some(catalog.clone()));
                        tokio::spawn(async move {
                            if let Err(e) = rasterizeddb_core::core::broker::net::serve(listeners, database, config).await {
                                log::error!("broker: the native listener stopped: {e}");
                            }
                        });
                    }
                    Err(e) => {
                        eprintln!("could not start the broker's native listener: {e}");
                        std::process::exit(2);
                    }
                },
                Ok(None) => {}
                Err(e) => {
                    eprintln!("{e}");
                    std::process::exit(2);
                }
            }
            #[cfg(feature = "broker_kafka")]
            match args.kafka.config(&args.broker, args.pg_cert.as_deref(), args.pg_key.as_deref()) {
                Ok(Some(config)) => match rasterizeddb_core::core::broker::kafka::bind(&config).await {
                    Ok(listeners) => {
                        if let Err(e) = arc_database.broker.get() {
                            eprintln!("could not open the broker: {e}");
                            std::process::exit(2);
                        }
                        // `role@database` logins reach every database.
                        let database = rasterizeddb_core::core::listen::Served::new(arc_database.clone(), Some(catalog.clone()));
                        tokio::spawn(async move {
                            if let Err(e) = rasterizeddb_core::core::broker::kafka::serve(listeners, database, config).await {
                                log::error!("broker: the Kafka listener stopped: {e}");
                            }
                        });
                    }
                    Err(e) => {
                        eprintln!("could not start the Kafka listener: {e}");
                        std::process::exit(2);
                    }
                },
                Ok(None) => {}
                Err(e) => {
                    eprintln!("{e}");
                    std::process::exit(2);
                }
            }
            #[cfg(feature = "broker_amqp")]
            match args.amqp.config(&args.broker, args.pg_cert.as_deref(), args.pg_key.as_deref()) {
                Ok(Some(config)) => match rasterizeddb_core::core::broker::amqp::bind(&config).await {
                    Ok(listeners) => {
                        if let Err(e) = arc_database.broker.get() {
                            eprintln!("could not open the broker: {e}");
                            std::process::exit(2);
                        }
                        // `role@database` logins reach every database.
                        let database = rasterizeddb_core::core::listen::Served::new(arc_database.clone(), Some(catalog.clone()));
                        tokio::spawn(async move {
                            if let Err(e) = rasterizeddb_core::core::broker::amqp::serve(listeners, database, config).await {
                                log::error!("broker: the AMQP listener stopped: {e}");
                            }
                        });
                    }
                    Err(e) => {
                        eprintln!("could not start the AMQP listener: {e}");
                        std::process::exit(2);
                    }
                },
                Ok(None) => {}
                Err(e) => {
                    eprintln!("{e}");
                    std::process::exit(2);
                }
            }
            #[cfg(feature = "broker_mqtt")]
            match args.mqtt.config(&args.broker, args.pg_cert.as_deref(), args.pg_key.as_deref()) {
                Ok(Some(config)) => match rasterizeddb_core::core::broker::mqtt::bind(&config).await {
                    Ok(listeners) => {
                        if let Err(e) = arc_database.broker.get() {
                            eprintln!("could not open the broker: {e}");
                            std::process::exit(2);
                        }
                        // `role@database` logins reach every database.
                        let database = rasterizeddb_core::core::listen::Served::new(arc_database.clone(), Some(catalog.clone()));
                        tokio::spawn(async move {
                            if let Err(e) = rasterizeddb_core::core::broker::mqtt::serve(listeners, database, config).await {
                                log::error!("broker: the MQTT listener stopped: {e}");
                            }
                        });
                    }
                    Err(e) => {
                        eprintln!("could not start the MQTT listener: {e}");
                        std::process::exit(2);
                    }
                },
                Ok(None) => {}
                Err(e) => {
                    eprintln!("{e}");
                    std::process::exit(2);
                }
            }
        }


        // A listener returns an error only when it could not start — the port
        // taken, the certificate unreadable — since a failed accept is retried
        // rather than returned. That used to be discarded, and the process
        // exited 0 having served nothing, which a supervisor reads as a clean
        // stop. With both listeners, the first such error stops the process
        // whatever the other is doing: half a server is not what was asked
        // for. Otherwise each returns once a termination signal has drained
        // it, and both are waited for.
        // The MySQL protocol, beside the others: bound and started before
        // them, so a port that cannot be had stops the start-up with the
        // reason. Drained before the databases are sealed.
        #[cfg(feature = "mysql_wire")]
        let mysql_server = match mysql_config(&args) {
            Ok(None) => None,
            Ok(Some(config)) => {
                let started = match rasterizeddb_core::mysql::bind(config).await {
                    Ok(listener) => rasterizeddb_core::mysql::serve(listener, catalog.clone()).await,
                    Err(e) => Err(e),
                };
                match started {
                    Ok(server) => Some(server),
                    Err(e) => {
                        eprintln!("could not start the MySQL protocol listener: {e}");
                        rasterizeddb_core::shutdown::finalize();
                        std::process::exit(2);
                    }
                }
            }
            Err(e) => {
                eprintln!("{e}");
                std::process::exit(2);
            }
        };

        // The SQL Server protocol, the same way.
        #[cfg(feature = "mssql_wire")]
        let mssql_server = match mssql_config(&args) {
            Ok(None) => None,
            Ok(Some(config)) => {
                let started = match rasterizeddb_core::mssql::bind(config).await {
                    Ok(listener) => rasterizeddb_core::mssql::serve(listener, catalog.clone()).await,
                    Err(e) => Err(e),
                };
                match started {
                    Ok(server) => Some(server),
                    Err(e) => {
                        eprintln!("could not start the SQL Server protocol listener: {e}");
                        rasterizeddb_core::shutdown::finalize();
                        std::process::exit(2);
                    }
                }
            }
            Err(e) => {
                eprintln!("{e}");
                std::process::exit(2);
            }
        };

        // What each database's first statement would read of its catalogue.
        rasterizeddb_core::core::database::opening::read_registries(
            &catalog,
            std::time::Duration::from_millis(args.warm_ready_wait_ms),
        )
        .await;

        // Before a hand-over may begin, which asks it for the databases.
        rasterizeddb_core::prepare::set_handover_secs(args.handover_prepare_secs);
        rasterizeddb_core::prepare::serve(catalog.clone());
        rasterizeddb_core::handover::expect_listeners(native.is_some() as usize + pgwire.is_some() as usize);
        let sealing = catalog.clone();
        let native_catalog = catalog.clone();
        let native_side = async move {
            match native {
                Some((auth, listen)) => {
                    Database::start_db_with_auth_in(native_catalog, auth, listen)
                        .await
                        .map_err(|e| e.to_string())
                }
                None => Ok(()),
            }
        };
        let pgwire_side = async move {
            match pgwire {
                Some((listen, tls, auth, limits)) => {
                    rasterizeddb_core::pgwire::start_pgwire_on(catalog, listen, tls, auth, limits)
                        .await
                        .map_err(|e| format!("pgwire server failed: {e}"))
                }
                None => Ok(()),
            }
        };
        // Once the stop begins, all the others drain beside these two: one
        // after another, each of them added its grace to the stop.
        let others = async move {
            let mysql = async move {
                #[cfg(feature = "mysql_wire")]
                {
                    if let Some(server) = mysql_server {
                        server.drain(rasterizeddb_core::shutdown::drain_grace(std::time::Duration::from_secs(10))).await;
                    }
                }
            };
            let mssql = async move {
                #[cfg(feature = "mssql_wire")]
                {
                    if let Some(server) = mssql_server {
                        server.drain(rasterizeddb_core::shutdown::drain_grace(std::time::Duration::from_secs(10))).await;
                    }
                }
            };
            // The gateways' requests that were running answer, then their
            // connections close.
            let shard = async {
                #[cfg(feature = "sharding")]
                rasterizeddb_core::core::shard::rshard::drain(rasterizeddb_core::shutdown::drain_grace(std::time::Duration::from_secs(10))).await;
            };
            // The Redis and broker connections, which finish what they were
            // sent.
            let lines = async {
                #[cfg(any(feature = "kv_cache", feature = "broker"))]
                {
                    let left = rasterizeddb_core::core::listen::drain(rasterizeddb_core::shutdown::drain_grace(std::time::Duration::from_secs(5))).await;
                    if left > 0 {
                        log::warn!("{left} Redis or broker connection(s) still open at the end; they are cut");
                    }
                }
            };
            tokio::join!(mysql, mssql, shard, lines);
        };
        let sides = futures::future::try_join(native_side, pgwire_side);
        tokio::pin!(sides);
        let stopped = tokio::select! {
            // Before the stop only an error ends them.
            ended = &mut sides => {
                if ended.is_ok() {
                    others.await;
                }
                ended
            }
            _ = rasterizeddb_core::shutdown::stopping() => tokio::join!(&mut sides, others).0,
        };
        if let Err(e) = stopped {
            log::error!("{}", e);
            eprintln!("{e}");
            rasterizeddb_core::shutdown::finalize();
            std::process::exit(2);
        }
        // This member's own writes are done: another one leads from here on,
        // rather than the group finding out by an election timeout. Where its
        // sequences are goes before, which only a leader can write.
        #[cfg(feature = "sharding_raft")]
        if rasterizeddb_core::core::shard::raft_apply::group().is_some() {
            rasterizeddb_core::shutdown::record_before_step_down(&sealing).await;
        }
        #[cfg(feature = "sharding_raft")]
        if let Some((group, _)) = rasterizeddb_core::core::shard::raft_apply::group()
            && !group.step_down(RAFT_STEP_DOWN).await
        {
            log::warn!("no other voter took the raft group's leadership; the group elects a leader when it can");
        }
        rasterizeddb_core::prepare::end(std::time::Duration::from_secs(3)).await;
        // Every listener has drained and ended its sessions: the shutdown
        // clean point (docs/persistent-indexes.md §3).
        rasterizeddb_core::shutdown::seal_all(&sealing).await;

        #[cfg(feature = "s3_backup")]
        rasterizeddb_core::shutdown::last_upload().await;

        // Both servers return once they have drained, so this is the last thing
        // the process does: flush what the WAL still holds so the next start-up
        // has nothing to replay.
        rasterizeddb_core::shutdown::finalize();
    });

    // Replaced by another process: this one lets it have the directory and
    // stands by until it serves.
    rasterizeddb_core::handover::finish();
    Ok(())
}

/// How long a stop tries to hand the Raft group's leadership over.
#[cfg(feature = "sharding_raft")]
const RAFT_STEP_DOWN: std::time::Duration = std::time::Duration::from_secs(5);

/// How this server hands over on SIGUSR2, and what of its configuration
/// cannot be: starting the same command line again must open the same
/// server, beside this one until the directory is free.
fn handover_options(args: &Args) -> rasterizeddb_core::handover::Options {
    let mut refused = args.in_memory.then(|| "an in-memory server's data ends with it".to_string());
    #[cfg(feature = "s3_backup")]
    if args.backup.wants_restore() {
        refused = Some("it was started with a restore, which starting it again would repeat; restart it without the restore's flags".into());
    }
    #[cfg(feature = "sharding_raft")]
    if args.shard.raft_id.is_some() {
        refused = Some("a Raft member is updated by restarting it, one member at a time: the others serve meanwhile".into());
    }
    rasterizeddb_core::handover::Options {
        wait: std::time::Duration::from_secs(args.handover_wait_secs),
        overrun: args.handover_overrun,
        drain: std::time::Duration::from_secs(args.handover_drain_secs),
        open: std::time::Duration::from_secs(args.handover_open_secs.max(1)),
        refused,
    }
}

#[cfg(all(test, feature = "storage_pools"))]
mod storage_flag_tests {
    use super::*;

    fn config(locations: &[&str]) -> Configuration {
        Configuration {
            location: None,
            batch_size: None,
            concurrent_threads: None,
            storage_locations: locations.iter().map(|s| s.to_string()).collect(),
            storage_policy: None,
            storage_min_free: None,
            settle_status_at_open: None,
        }
    }

    /// A flag naming a location that is already there is the service unit's
    /// every-start case and passes; one that cannot be added stops startup
    /// instead of starting without it.
    #[cfg(unix)]
    #[test]
    fn a_location_flag_refuses_unless_already_present() {
        use rasterizeddb_core::core::storage::StorageManager;
        use std::os::unix::fs::PermissionsExt;

        let tmp = tempfile::Builder::new().prefix("rastdb_flags_").tempdir().unwrap();
        let root = tmp.path().join("root");
        let disk = tmp.path().join("disk");
        let bad = tmp.path().join("bad");
        std::fs::create_dir_all(&root).unwrap();
        let (root_s, disk_s, bad_s) = (
            root.to_string_lossy().into_owned(),
            disk.to_string_lossy().into_owned(),
            bad.to_string_lossy().into_owned(),
        );

        apply_storage_flags(&config(&[&disk_s]), &root_s).expect("a new location");
        apply_storage_flags(&config(&[&disk_s, &root_s]), &root_s).expect("already present");
        assert!(apply_storage_flags(&config(&["relative/dir"]), &root_s).is_err());

        // A directory whose log recovery cannot read: refused, not recorded,
        // and the log left as it was.
        std::fs::create_dir_all(&bad).unwrap();
        let log = bad.join(rasterizeddb_core::core::wal::DEFAULT_WAL_NAME);
        std::fs::write(&log, b"unreadable").unwrap();
        std::fs::set_permissions(&log, std::fs::Permissions::from_mode(0o000)).unwrap();
        let refused = apply_storage_flags(&config(&[&bad_s]), &root_s);
        std::fs::set_permissions(&log, std::fs::Permissions::from_mode(0o600)).unwrap();
        let message = refused.expect_err("a location whose log recovery refused was accepted");
        assert!(message.contains(&bad_s), "{message}");
        assert_eq!(std::fs::read(&log).unwrap(), b"unreadable");
        let paths = StorageManager::open(&root_s).all_paths();
        assert!(!paths.contains(&bad_s), "the refused location was recorded: {paths:?}");
        assert!(paths.contains(&disk_s), "{paths:?}");

        for dir in [&root_s, &disk_s] {
            let _ = rasterizeddb_core::core::wal::remove_for(dir);
        }
    }
}

#[cfg(test)]
mod args_tests {
    use super::Args;
    use clap::Parser;

    /// A plain start parses. `--list-profiles --json` once shared the id
    /// `json` with `--pg-import-json` (flattened), and every start failed
    /// with "the following required argument was not provided: json".
    #[test]
    fn a_plain_start_and_the_profile_flags_parse() {
        let parse = |extra: &[&str]| {
            let mut argv = vec!["rasterizeddb_core", "--location", "/tmp/x"];
            argv.extend_from_slice(extra);
            Args::try_parse_from(argv).map_err(|e| e.to_string())
        };
        parse(&[]).expect("a plain start");
        parse(&["--profile", "mission-critical", "--data-checksums", "on"]).expect("a profile");
        assert!(parse(&["--list-profiles", "--json"]).unwrap().list_profiles_json);
        #[cfg(feature = "pg_import")]
        assert_eq!(parse(&["--pg-import-json", "text"]).unwrap().pg_import.json, "text");
        <Args as clap::CommandFactory>::command().debug_assert();
    }

    /// An update waits for the open transactions, and is called off rather
    /// than cut one, unless it is told otherwise.
    #[test]
    fn a_handover_waits_and_gives_up_by_default() {
        use rasterizeddb_core::handover::Overrun;
        let parse = |extra: &[&str]| {
            let mut argv = vec!["rasterizeddb_core", "--location", "/tmp/x"];
            argv.extend_from_slice(extra);
            Args::try_parse_from(argv)
        };
        let options = super::handover_options(&parse(&[]).unwrap());
        assert_eq!((options.wait.as_secs(), options.drain.as_secs(), options.overrun), (30, 10, Overrun::GiveUp));
        let options = super::handover_options(&parse(&["--handover-wait-secs", "0", "--handover-overrun", "end"]).unwrap());
        assert_eq!((options.wait.as_secs(), options.overrun), (0, Overrun::End));
        assert!(parse(&["--handover-overrun", "maybe"]).is_err());
        let args = parse(&[]).unwrap();
        assert_eq!((args.stop_delay_secs, args.update_running), (0, None));
    }

    /// Mission-critical on one unprotected node says what it is missing;
    /// a replicated, authenticated, encrypted, backed-up one says nothing;
    /// without the profile nothing is said at all.
    #[test]
    fn mission_critical_names_what_no_setting_can_give() {
        let parse = |extra: &[&str]| {
            let mut argv = vec!["rasterizeddb_core", "--location", "/tmp/x"];
            argv.extend_from_slice(extra);
            Args::try_parse_from(argv).unwrap()
        };
        let bare = super::profile_advisories(&parse(&["--mission-critical", "--pg-auth", "trust"]));
        assert!(bare.iter().any(|(c, w)| *c == "no_replica" && w.contains("replicates to no one")), "{bare:?}");
        assert!(bare.iter().any(|(c, w)| *c == "trust_auth" && w.contains("trust")), "{bare:?}");
        assert!(super::profile_advisories(&parse(&["--pg-auth", "trust"])).is_empty());
        #[cfg(feature = "s3_backup")]
        {
            let good = parse(&[
                "--profile", "mission-critical", "--pg-auth", "scram-sha-256", "--peer", "10.0.0.2:7000", "--replication",
                "--s3-bucket", "b",
            ]);
            assert_eq!(super::profile_advisories(&good), Vec::<(&str, String)>::new());
        }
    }
}
