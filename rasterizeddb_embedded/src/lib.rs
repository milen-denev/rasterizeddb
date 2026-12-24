//! RasterizedDB inside your process.
//!
//! [`Builder::start`] opens a database (a directory, or memory) and runs the
//! full server engine on a thread of its own, the way the `rasterizeddb_core`
//! binary runs it. It then serves the native protocol on a private endpoint,
//! and [`Embedded::connect`] hands back a [`rasterizeddb_client::Client`]
//! for it. Everything the client SDK offers works here unchanged: typed
//! queries, transactions, the ORM, migrations and the key/value API.
//!
//! ```no_run
//! # async fn demo() -> Result<(), Box<dyn std::error::Error>> {
//! use rasterizeddb_embedded::Builder;
//!
//! let db = Builder::open("./data").start().await?;
//! let client = db.connect().await?;
//! client.execute("CREATE TABLE IF NOT EXISTS notes (id BIGINT, body TEXT)", &[]).await?;
//! client.execute("INSERT INTO notes VALUES (1, 'hello')", &[]).await?;
//! let rows = client.query("SELECT body FROM notes WHERE id = 1", &[]).await?;
//! # let _ = rows;
//! db.shutdown().await?;
//! # Ok(()) }
//! ```
//!
//! # In-process statements
//!
//! [`Embedded::database`] skips the endpoint: an [`EmbeddedDatabase`] hands
//! each statement to the engine's runtime in memory and reads its answer as
//! a [`Client`] would, with no socket, framing or connection task between.
//! It is one session (open one per task that runs statements at once) and
//! offers the statement calls (`run`, `query`, `query_with`, `execute`,
//! `exec`); [`Embedded::connect`] has the rest of the client SDK.
//!
//! ```no_run
//! # async fn demo() -> Result<(), Box<dyn std::error::Error>> {
//! use rasterizeddb_embedded::Builder;
//!
//! let db = Builder::open("./data").start().await?;
//! let notes = db.database().await?;
//! notes.run("CREATE TABLE IF NOT EXISTS notes (id BIGINT, body TEXT)").await?;
//! notes.exec("INSERT INTO notes VALUES ($1, $2)", &[&1i64, &"hello"]).await?;
//! let rows = notes.query_with("SELECT body FROM notes WHERE id = $1", &[&1i64]).await?;
//! # let _ = rows;
//! drop(notes);
//! db.shutdown().await?;
//! # Ok(()) }
//! ```
//!
//! # Why a thread and an endpoint of its own
//!
//! - **Stacks.** The engine runs every statement on 32 MiB stacks, as the
//!   server binary does; on tokio's 2 MiB default a nested statement can
//!   overflow. Its own runtime gives it those stacks whatever runtime (or
//!   none) the application uses.
//! - **One code path.** Statements reach the engine through the same native
//!   session layer a network client's do (transactions, views, sequences,
//!   functions, privileges), so an embedded database answers exactly as a
//!   server would.
//! - **Signals stay yours.** Nothing here installs a Ctrl+C or SIGTERM
//!   handler: a start turns the engine's own off for the whole process
//!   (`engine::shutdown::set_signal_hooks(false)`), so neither the native
//!   listener nor a replication listener brought up later by `REPLICATION
//!   ENABLE` takes them. Stop the engine with [`Embedded::shutdown`]: it drains the
//!   requests in flight, seals the index snapshots and checkpoints the
//!   write-ahead log, so the next open has nothing to replay. Dropping an
//!   [`Embedded`] does the same, blocking the dropping thread until it is
//!   done.
//!
//! # The endpoint
//!
//! On unix it is a socket in a fresh `0700` directory under the temporary
//! directory, with the socket file `0600`. Only processes of the same
//! operating-system user can open it, so no password is needed. On other
//! platforms (Windows) there are no unix sockets, and the endpoint is a TLS
//! listener on `127.0.0.1` with a port the system picks. Any local process can
//! reach that port, so [`Builder::password`] is required there unless
//! [`Builder::allow_unauthenticated_loopback`] says otherwise.
//!
//! # CPU
//!
//! On x86-64 the engine needs AVX2 (an x86-64-v3 CPU: Intel Haswell, AMD
//! Excavator or later). [`Builder::start`] refuses on a CPU without it rather
//! than fail later with an illegal instruction. Build with
//! `-C target-cpu=x86-64-v3` (as the server binary is) so the vector paths
//! inline. aarch64 needs nothing extra.
//!
//! # Settings
//!
//! Everything the server binary takes as a flag, [`Builder`] takes as a
//! method: memory ([`Builder::low_memory`], [`Builder::malloc_arenas`],
//! [`Builder::index_residency`], [`Builder::join_memory_mb`],
//! [`Builder::kv_max_memory`], …), durability
//! ([`Builder::synchronous_commit`], [`Builder::wal_checkpoint_bytes`], …),
//! safety ([`Builder::data_checksums`], [`Builder::write_min_free`],
//! [`Builder::memory_limit`]), transactions ([`Builder::serializable`]),
//! vector indexes ([`Builder::vector_index_cache`]), threads, and through
//! [`Builder::config`] every key `SHOW CONFIG KEYS` lists.
//!
//! ```no_run
//! # async fn demo() -> Result<(), Box<dyn std::error::Error>> {
//! use rasterizeddb_embedded::{Builder, IndexResidency};
//!
//! let db = Builder::open("./data")
//!     .worker_threads(4)
//!     .query_threads(4)
//!     .malloc_arenas(4)
//!     .index_residency(IndexResidency::Disk)
//!     .join_memory_mb(256)
//!     .synchronous_commit(false)
//!     .config("auto_compact.interval_secs", "300")
//!     .start()
//!     .await?;
//! # let _ = db;
//! # Ok(()) }
//! ```
//!
//! The keys come in two kinds, as on a server:
//!
//! - **Hot keys** (`wal.synchronous_commit`, `auto_compact.*`, `filter.*`,
//!   `partition.*`, `index_snapshot.*`, `query_stats.*`, `vacuum.enabled`)
//!   can also be changed on the running engine, with `SET CONFIG key = value`
//!   through any client, which also saves the process-wide ones to
//!   `rasterizeddb.conf` for the next start. A Builder value is only where
//!   they start.
//! - **Startup keys** (`server.*`, `index.*`, `wal.checkpoint_bytes`,
//!   `wal.prealloc_kb`, `cache.enabled`, `cache.size`, `partition.max_open`)
//!   are read once. `SET CONFIG` on one
//!   saves it to `rasterizeddb.conf` in the database directory, and the next
//!   [`Builder::start`] on that directory applies it. A value given to the
//!   Builder wins over a saved one, as a server's flag does; `SHOW CONFIG`
//!   shows each value's source (a Builder value reads `command line`).
//!
//! **One engine at a time in a process.** The engine keeps its settings in
//! process-wide state, and `SET CONFIG` saves to the running engine's
//! directory, so a second engine alongside the first would change the
//! first's settings and save into the wrong file. [`Builder::start`] refuses
//! while another [`Embedded`] runs (`ErrorKind::AlreadyExists`); serve
//! several databases from one engine with `CREATE DATABASE` instead. A start
//! after a stop is fine. Startup values the first engine fixed (the
//! `OnceLock`s: batch size, worker permits, log checkpoint size, …) stay
//! fixed for the process: a later start asking for another value fails
//! rather than run with a value nobody asked for.
//!
//! **One process per directory.** The directory is locked
//! (`rasterizeddb.lock`, an operating-system lock that ends with its holder)
//! for as long as an engine has it open: a second process, or a server
//! binary, opening it is refused instead of corrupting it.
//!
//! Freed memory goes back to the operating system once the engine has been
//! idle for a few seconds ([`Builder::idle_trim`], on by default, glibc
//! only).
//!
//! Ledger tables and secret vaults need the separately licensed
//! `rasterizeddb_enterprise` crate: an application that uses them depends on
//! it and calls `rasterizeddb_enterprise::install_always()` before
//! [`Builder::start`]. This crate never links it. Without it, a ledger table or
//! vault in the directory is refused, never opened unguarded.

// The engine's statement futures nest deeply: as the core's own crates,
// a compiler before 1.100 needs more room to normalise them.
#![recursion_limit = "256"]

mod settings;

use std::io;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use rasterizeddb_core::auth::AuthMethod;
use rasterizeddb_core::core::database::catalog::DatabaseCatalog;
use rasterizeddb_core::core::database::{DEFAULT_DATABASE_NAME, Database, DirectEndpoint, NativeDirect, NativeListen};
use rasterizeddb_core::native_auth::NativeAuthConfig;
use settings::{Deferred, Settings};
use tokio::sync::oneshot;

pub use rasterizeddb_client as client;
pub use rasterizeddb_client::{Client, Login, Options};
/// The engine itself, for what the client cannot express (counters, internal
/// state). Its API is the server's internals and changes in any release
/// (`rasterizeddb_core` does not follow semver), so it is hidden from these
/// docs and outside this crate's semver promise: code that reaches into it
/// may need changes on any upgrade.
#[doc(hidden)]
pub use rasterizeddb_core as engine;
/// For an application that uses functions written in JavaScript: call it
/// first in `main`, before any thread is started. They run in worker
/// processes, which are the application's own executable started again; this
/// is where such a process turns into a worker, and it then never returns.
/// Without the call JavaScript functions are refused.
///
/// ```no_run
/// fn main() {
///     rasterizeddb_embedded::js_worker();
///     // the application
/// }
/// ```
pub use rasterizeddb_core::core::js::run_if_asked as js_worker;
/// Where indexes keep their entries; see [`Builder::index_residency`].
pub use rasterizeddb_core::core::index::paged::Residency as IndexResidency;
/// What an open does with the indexes; see [`Builder::index_storage`].
pub use rasterizeddb_core::core::index_store::load::settings::IndexStorage;
/// What the key/value store drops when full; see [`Builder::kv_eviction`].
pub use rasterizeddb_core::core::kv_cache::EvictionPolicy as KvEviction;
/// A vector instruction set; see [`Builder::simd`].
pub use rasterizeddb_core::simds::cpu::SimdLevel;

/// What `SERIALIZABLE` means ([`Builder::serializable`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum Serializable {
    /// Serializable snapshot isolation: read/write dependencies among
    /// serializable transactions are tracked, and one that would complete a
    /// write skew fails with 40001.
    #[default]
    Ssi,
    /// The level runs as `REPEATABLE READ`, as releases before 1.2.1 did,
    /// with none of the tracking.
    Snapshot,
}

/// The stack every engine thread gets, as in the server binary.
const ENGINE_STACK: usize = 32 * 1024 * 1024;

/// The role a fresh database is given when [`Builder::password`] names none.
const DEFAULT_USER: &str = "rasterized";

enum Location {
    Memory,
    Directory(PathBuf),
}

/// What to open and how to serve it. Start with [`Builder::open`] or
/// [`Builder::in_memory`].
pub struct Builder {
    location: Location,
    worker_threads: Option<usize>,
    credentials: Option<(String, String)>,
    allow_unauthenticated_loopback: bool,
    request_timeout: Option<Duration>,
    settings: Settings,
}

/// Shows where and how the engine would start, and the settings given as
/// `section.key` values; never the password.
impl std::fmt::Debug for Builder {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Builder")
            .field(
                "location",
                &match &self.location {
                    Location::Memory => "memory".to_string(),
                    Location::Directory(dir) => dir.display().to_string(),
                },
            )
            .field("worker_threads", &self.worker_threads)
            .field("user", &self.credentials.as_ref().map(|(user, _)| user))
            .field("password", &self.credentials.as_ref().map(|_| "<hidden>"))
            .field("allow_unauthenticated_loopback", &self.allow_unauthenticated_loopback)
            .field("request_timeout", &self.request_timeout)
            .field("config", &self.settings.config)
            .finish_non_exhaustive()
    }
}

impl Builder {
    /// A database kept in `directory`, created if it does not exist. A
    /// directory written by the server binary opens here, and the reverse.
    /// One process at a time may open a directory: another one's open (or
    /// the server binary's) is refused while this engine runs.
    pub fn open(directory: impl Into<PathBuf>) -> Self {
        Self::new(Location::Directory(directory.into()))
    }

    /// A database held in memory only, gone when the engine stops.
    pub fn in_memory() -> Self {
        Self::new(Location::Memory)
    }

    fn new(location: Location) -> Self {
        Builder {
            location,
            worker_threads: None,
            credentials: None,
            allow_unauthenticated_loopback: false,
            request_timeout: None,
            settings: Settings::default(),
        }
    }

    /// Threads the engine's runtime runs on (default: one per CPU, as
    /// tokio chooses). How many of them one query may use is
    /// [`Builder::query_threads`].
    pub fn worker_threads(mut self, threads: usize) -> Self {
        self.worker_threads = Some(threads.max(1));
        self
    }

    /// Require a SCRAM-SHA-256 login as `user`. A fresh database gets that
    /// role with this password; an existing one must already have it.
    /// Required off unix (see the crate documentation).
    pub fn password(mut self, user: impl Into<String>, password: impl Into<String>) -> Self {
        self.credentials = Some((user.into(), password.into()));
        self
    }

    /// Off unix, serve the loopback endpoint without authentication, so that
    /// any local process can use the database. Ignored on unix, whose socket
    /// admits this user only.
    pub fn allow_unauthenticated_loopback(mut self, allow: bool) -> Self {
        self.allow_unauthenticated_loopback = allow;
        self
    }

    /// How long one statement may run before it is abandoned (default
    /// 30 s, the server's). A connection idle this long is closed too; the
    /// client reopens it before its next statement.
    pub fn request_timeout(mut self, timeout: Duration) -> Self {
        self.request_timeout = Some(timeout);
        self
    }


    // ----------------------------------------------------------------
    // Settings. See the crate documentation, "Settings": they are
    // process-wide, and each method names the server flag it stands for.
    // ----------------------------------------------------------------

    /// Sets any key `SHOW CONFIG KEYS` lists, as `SET CONFIG key = value`
    /// spells it: `config("auto_compact.enabled", "off")`,
    /// `config("filter.max_f", "14")`, `config("index.residency", "disk")`.
    /// The typed methods below are this with the key filled in, so the last
    /// call for a key wins whichever of them made it.
    ///
    /// A hot key is set before the database opens (`replication.*` and
    /// `vacuum.enabled`, which act on the open database, right after) and
    /// stays changeable with `SET CONFIG`. An unknown key or a value the
    /// key refuses makes [`Builder::start`] fail.
    pub fn config(mut self, key: impl Into<String>, value: impl Into<String>) -> Self {
        self.settings.config.push((key.into(), value.into()));
        self
    }

    /// Trades throughput for memory, for a small machine or a process that
    /// shares its memory with an application: four allocator arenas
    /// ([`Builder::malloc_arenas`]), indexes on disk behind a 64 MiB cache
    /// ([`Builder::index_residency`]) and 256 MiB a join
    /// ([`Builder::join_memory_mb`]). A call after it overrides its choice
    /// for that setting.
    pub fn low_memory(self) -> Self {
        self.malloc_arenas(4).index_residency(IndexResidency::Disk).join_memory_mb(256)
    }

    /// Workers one query may use (`--concurrent-threads`, default 16).
    /// Read once.
    pub fn query_threads(self, threads: usize) -> Self {
        self.config("server.concurrent_threads", threads.max(1).to_string())
    }

    /// Row pointers a scan fetches per batch (`--batch-size`, default
    /// 10 000). Read once.
    pub fn batch_size(self, rows: usize) -> Self {
        self.config("server.batch_size", rows.to_string())
    }

    /// Caps glibc's malloc arenas (`--malloc-arenas`; 0, the default, is
    /// glibc's own 8 per core). Fewer arenas keep less freed memory per
    /// thread and cost throughput under concurrency: measured at 16 clients,
    /// 4 arenas cost 20% of point reads and 12% of inserts for 16% less
    /// resident memory, and 1 arena 61% and 53% for 11%.
    ///
    /// It is the whole process's allocator, the application's threads
    /// included, and it binds only arenas not yet made: start the engine
    /// before the application's own thread pools for the full effect. A
    /// limit once set is not lifted. Ignored (with a logged warning) where
    /// the allocator is not glibc's.
    pub fn malloc_arenas(self, arenas: usize) -> Self {
        self.config("server.malloc_arenas", arenas.to_string())
    }

    /// Keeps large buffers out of the kernel's hands between statements
    /// (`--tune-allocator`, default off; glibc only). Worth 1.4x on a single
    /// large scan and nothing on point lookups; costs about 15% when several
    /// clients run large scans at once, and holds more memory.
    pub fn tune_allocator(mut self, on: bool) -> Self {
        self.settings.tune_allocator = on;
        self
    }

    /// Hands freed memory back to the operating system once no statement
    /// has run for a few seconds (default on; glibc only, where a process
    /// otherwise holds its high-water mark until it exits). On, it also
    /// fixes glibc's mmap and trim thresholds at 32 and 4 MiB unless
    /// `tune_allocator` or glibc's own `MALLOC_*_THRESHOLD_` variables say
    /// otherwise (`rasterizeddb_core::bound_allocator`): left to ratchet,
    /// glibc's per-thread arenas never gave memory back. `false` leaves the
    /// allocator alone, for an application that manages it itself.
    pub fn idle_trim(mut self, on: bool) -> Self {
        self.settings.idle_trim = on;
        self
    }

    /// Where B-tree, hash, path and gin indexes keep their entries
    /// (`--index-residency`, default [`IndexResidency::Memory`], every entry
    /// in RAM). `Hybrid` and `Disk` keep them in sorted files beside the
    /// table, searched through a block cache, with only recent changes in
    /// memory. Applies to tables opened afterwards.
    pub fn index_residency(self, residency: IndexResidency) -> Self {
        self.config("index.residency", residency.name())
    }

    /// The paged indexes' block cache in MiB, shared by every table
    /// (`--index-cache-mb`; 0, the default, is the residency's own: 1024
    /// for hybrid, 64 for disk).
    pub fn index_cache_mb(self, mib: u64) -> Self {
        self.config("index.cache_mb", mib.to_string())
    }

    /// The memory part each paged index holds before writing it out, in MiB
    /// (`--index-delta-mb`; 0, the default, is the residency's own: 256 for
    /// hybrid, 16 for disk).
    pub fn index_delta_mb(self, mib: u64) -> Self {
        self.config("index.delta_mb", mib.to_string())
    }

    /// What an open does with the B-tree, hash and path indexes
    /// (`--index-storage`): load the snapshot a clean shutdown or checkpoint
    /// wrote, extended after a crash (the default), or rebuild them from
    /// rows. Hot:
    /// `index_snapshot.index_storage`.
    pub fn index_storage(self, storage: IndexStorage) -> Self {
        self.config("index_snapshot.index_storage", storage.name())
    }

    /// The most memory one join may hold for its tuples, in MiB (the
    /// server's `RDB_JOIN_MEMORY_MB`, default 1024). A join that would grow
    /// past it fails with SQLSTATE 53200 instead of taking the process
    /// down. Read once.
    pub fn join_memory_mb(mut self, mib: usize) -> Self {
        self.settings.join_memory_mb = Some(mib);
        self
    }

    /// Serves repeated queries from a remembered position (`--enable-cache`,
    /// default off). Read once.
    pub fn query_cache(self, on: bool) -> Self {
        self.config("cache.enabled", if on { "true" } else { "false" })
    }

    /// Entries the query cache holds when it is on (`--cache-size`, default
    /// 100 000). The first engine in a process to turn the cache on sizes
    /// it.
    pub fn query_cache_entries(self, entries: usize) -> Self {
        self.config("cache.size", entries.to_string())
    }

    /// Bytes the key/value store may hold, as Redis's `maxmemory`
    /// (`--kv-max-memory`; 0, the default, is unbounded).
    pub fn kv_max_memory(mut self, bytes: usize) -> Self {
        self.settings.kv_max_memory = Some(bytes);
        self
    }

    /// What goes when the key/value store is full, as Redis's
    /// `maxmemory-policy` (`--kv-eviction`, default
    /// [`KvEviction::NoEviction`]: writes fail instead).
    pub fn kv_eviction(mut self, policy: KvEviction) -> Self {
        self.settings.kv_eviction = Some(policy);
        self
    }

    /// Saves the key/value store periodically and at a clean shutdown
    /// (`--kv-persist`, default off: it is a cache).
    pub fn kv_persist(mut self, on: bool) -> Self {
        self.settings.kv_persist = Some(on);
        self
    }

    /// Keeps the key/value store over a clean stop and the next start, once
    /// (`--kv-warm-restart`, default off). After a crash the store is empty.
    /// Does nothing beside [`Builder::kv_persist`].
    pub fn kv_warm_restart(mut self, on: bool) -> Self {
        self.settings.kv_warm_restart = Some(on);
        self
    }

    /// Time between two periodic saves under [`Builder::kv_persist`]
    /// (`--kv-save-interval-secs`); at least one second.
    pub fn kv_save_interval(mut self, interval: Duration) -> Self {
        self.settings.kv_save_interval = Some(interval);
        self
    }

    /// Partitions open at once in this process, across tables
    /// (`partition.open_budget`, hot). 0, the default, derives it from the
    /// process's open-file limit: a soft limit of 1024 leaves 16, and
    /// [`Builder::raise_descriptor_limit`] is the other way out.
    pub fn partition_open_budget(self, partitions: u64) -> Self {
        self.config("partition.open_budget", partitions.to_string())
    }

    /// The most partitions a derived open budget allows (`partition.max_open`,
    /// `--partition-max-open`, default 4096). With
    /// [`Builder::raise_descriptor_limit`], the open-file limit is raised for
    /// this many, ten descriptors each. Read once.
    pub fn partition_max_open(self, partitions: usize) -> Self {
        self.config("partition.max_open", partitions.to_string())
    }

    /// Raises this process's soft open-file limit toward its hard limit, as
    /// far as the largest partition budget needs, the way the server binary
    /// does at start (default off: the limit is the application's). Unix
    /// only. Leave it off in a process that still uses `select(2)`, which
    /// cannot watch a descriptor above 1023.
    pub fn raise_descriptor_limit(mut self, raise: bool) -> Self {
        self.settings.raise_descriptor_limit = raise;
        self
    }

    /// Whether a commit waits for its `fdatasync` (`--synchronous-commit`,
    /// default on; hot: `wal.synchronous_commit`). Off, a commit returns
    /// once its records are in the page cache: an operating-system crash or
    /// power loss can then lose the last [`Builder::wal_writer_delay`] of
    /// transactions, whole ones off the end of the log, never part of one.
    /// A crash of the process alone loses nothing.
    pub fn synchronous_commit(self, on: bool) -> Self {
        self.config("wal.synchronous_commit", if on { "on" } else { "off" })
    }

    /// How long an asynchronous commit may go unsynced
    /// (`--wal-writer-delay-ms`, default 200 ms; hot:
    /// `wal.writer_delay_ms`). Unused while commits are synchronous.
    pub fn wal_writer_delay(self, delay: Duration) -> Self {
        self.config("wal.writer_delay_ms", delay.as_millis().to_string())
    }

    /// Log bytes between checkpoints (`--wal-checkpoint-bytes`, default
    /// 64 MiB). Larger means fewer checkpoints and a longer replay after a
    /// crash. Read once.
    pub fn wal_checkpoint_bytes(self, bytes: u64) -> Self {
        self.config("wal.checkpoint_bytes", bytes.to_string())
    }

    /// KiB of zeros the log is extended by ahead of its appends
    /// (`--wal-prealloc-kb`, default 1024; 0 turns it off). It about halves
    /// a commit's sync on ext4 and costs up to this much disk per log. Read
    /// once.
    pub fn wal_prealloc_kb(self, kib: u64) -> Self {
        self.config("wal.prealloc_kb", kib.to_string())
    }

    /// Starts past a damaged log, losing what follows the damage
    /// (`--wal-truncate-damaged`, default off). A log with a record that
    /// fails its checks and whole records after it is damage, not the torn
    /// tail of a crash, and the start refuses, naming the log, the byte and
    /// the commits after it. With this on, the records before the damage are
    /// replayed, everything from it on is dropped, and an ERROR says what
    /// went. Writes after the damage that had reached the data files may
    /// survive in part, so the result is not a clean point in time: check
    /// it. Restore from a backup instead when those commits matter, and copy
    /// the log first. This start only: never saved to the settings file.
    pub fn wal_truncate_damaged(mut self, on: bool) -> Self {
        self.settings.wal_truncate_damaged = on;
        self
    }

    /// Compacts tables and partitions whose pointer slots are mostly dead
    /// without being asked (`--auto-compact`, default on; hot:
    /// `auto_compact.enabled`, and the other `auto_compact.*` keys through
    /// [`Builder::config`]).
    pub fn auto_compact(self, on: bool) -> Self {
        self.config("auto_compact.enabled", if on { "on" } else { "off" })
    }

    /// Records what each statement cost, for `SHOW QUERIES` and
    /// `SHOW QUERY STATS` (`--query-stats`, default on; hot:
    /// `query_stats.enabled`). Off, a statement skips the record and the one
    /// lock every statement otherwise takes for it.
    pub fn query_stats(self, on: bool) -> Self {
        self.config("query_stats.enabled", if on { "on" } else { "off" })
    }

    /// The instruction set the vector kernels use (`--simd`; default: the
    /// best this CPU supports). A level the CPU cannot run makes
    /// [`Builder::start`] fail rather than fall back.
    pub fn simd(mut self, level: SimdLevel) -> Self {
        self.settings.simd = Some(level);
        self
    }

    /// Drops rows a `WHERE` clause cannot match before fetching them
    /// (`--scan-prefilter`, default on).
    pub fn scan_prefilter(mut self, on: bool) -> Self {
        self.settings.scan_prefilter = Some(on);
        self
    }

    /// Stores a new JSON/JSONB column by taking its documents apart into a
    /// table of their own instead of as bytes (`--json-shadow-tables`,
    /// default off). Only for documents that share a small, stable set of
    /// keys: with keys that are data, such a column loads quadratically.
    /// Columns that already exist keep what they are. Read once.
    pub fn json_shadow_tables(mut self, on: bool) -> Self {
        self.settings.json_shadow_tables = Some(on);
        self
    }

    /// Whether a table created from now on keeps a CRC-32 of each row it
    /// writes, in `<table>_crc.db` (`--data-checksums`, default off), which
    /// `rdb_verify_table` / `rdb_verify_database` check. Costs a 16-byte
    /// logged write per row written and turns off the in-place column update
    /// for those tables; tables created before keep none. Set at every
    /// start. See the server's `docs/data-checksums.md`.
    pub fn data_checksums(mut self, on: bool) -> Self {
        self.settings.data_checksums = on;
        self
    }

    /// What `SERIALIZABLE` means (`--serializable`, default
    /// [`Serializable::Ssi`]). Set at every start.
    pub fn serializable(mut self, mode: Serializable) -> Self {
        self.settings.serializable = mode;
        self
    }

    /// Whether a vector index's graph is saved beside its table
    /// (`<table>.<index>.hnsw`) and read back at the next open, each node
    /// confirmed against its row (`--vector-index-cache`, default on). Off,
    /// every open builds the graph from the rows again, and queries are
    /// answered exactly by a scan until it is built. Set at every start.
    pub fn vector_index_cache(mut self, on: bool) -> Self {
        self.settings.vector_index_cache = on;
        self
    }

    /// Whether a vector index keeps its vectors in memory at one byte an
    /// element instead of four (`--vector-index-quantize`, default off): a
    /// quarter of the memory, the rows a search proposes still ordered by
    /// their exact distances. Read when an index is built or opened; set
    /// at every start.
    pub fn vector_index_quantize(mut self, on: bool) -> Self {
        self.settings.vector_index_quantize = on;
        self
    }

    /// How many bytes of committed changes one logical replication slot may
    /// hold in memory for a consumer that is behind
    /// (`--replication-slot-memory-mb`, default 256 MiB; at least 1 MiB).
    /// Past it a durable slot reads from its spool on disk until the
    /// consumer catches up; a temporary slot is invalidated. Set at every
    /// start.
    pub fn logical_slot_memory(mut self, bytes: usize) -> Self {
        self.settings.logical_slot_memory = bytes;
        self
    }

    /// Refuses writes (SQLSTATE 53100) while the database directory's disk
    /// has fewer free bytes than this, keeping the rest for the log,
    /// checkpoints and the statements that free space; reads continue
    /// (`--write-min-free`, default off). The free space is sampled once a
    /// second by a thread that runs for the life of the process, so a later
    /// start in the process must ask for the same floor on the same
    /// directory, or none. Not for [`Builder::in_memory`].
    pub fn write_min_free(mut self, bytes: u64) -> Self {
        self.settings.write_min_free = Some(bytes);
        self
    }

    /// Ends the statement holding the most memory (SQLSTATE 53200; the
    /// oldest when none has charged any) when the
    /// **process's** resident memory passes this, then every running one if
    /// it stays above, before the kernel's out-of-memory killer ends the
    /// process (`--memory-limit`, default off; Linux and Windows). `"8GiB"`,
    /// a byte count, or `"90%"` of the memory the process may use. Embedded,
    /// the resident memory is your application's as well as the engine's.
    /// The guard runs for the life of the process: a later start must ask
    /// for the same limit, or none.
    pub fn memory_limit(mut self, limit: impl Into<String>) -> Self {
        self.settings.memory_limit = Some(limit.into());
        self
    }

    /// Ends a statement (SQLSTATE 53200) once what it holds (its scans'
    /// rows, its groups) passes `bytes`, instead of letting it grow
    /// (`--statement-memory`, default off; `0` is off). A process-wide
    /// default: the last start to set it decides.
    pub fn statement_memory(mut self, bytes: u64) -> Self {
        self.settings.statement_memory = Some(bytes);
        self
    }

    /// Whether the memory guard drops the query cache, and hands freed
    /// pages back, before it ends a statement
    /// (`--memory-guard-drop-caches`, default on). Process-wide.
    pub fn memory_guard_drop_caches(mut self, on: bool) -> Self {
        self.settings.memory_guard_drop_caches = Some(on);
        self
    }

    /// The query cache's byte budget (`--query-cache-bytes`); `0` is
    /// automatic: 256 MiB, or a sixteenth of the memory this process may
    /// use when that is less. Process-wide.
    pub fn query_cache_bytes(mut self, bytes: u64) -> Self {
        self.settings.query_cache_bytes = Some(bytes);
        self
    }

    /// Whether commits are stamped with their time in the write-ahead log
    /// (`--wal-commit-time`, default on), which makes a restore `AT TIME`
    /// exact. Process-wide.
    pub fn wal_commit_time(mut self, on: bool) -> Self {
        self.settings.wal_commit_time = Some(on);
        self
    }

    /// Settles long-finished transaction outcomes so the status log's
    /// memory stops growing with every transaction ever run
    /// (`--settle-status-at-open`, default on; `false` is the kill switch).
    pub fn settle_status(mut self, on: bool) -> Self {
        self.settings.settle_status = Some(on);
        self
    }

    /// Opens the database and starts serving it. Callable from any async
    /// runtime: the engine runs on threads of its own.
    pub async fn start(self) -> io::Result<Embedded> {
        let (ready_rx, embedded) = self.launch()?;
        match ready_rx.await {
            Ok(Ok(ready)) => Ok(embedded.ready(ready)),
            Ok(Err(e)) => Err(embedded.failed(e)),
            Err(_) => Err(embedded.failed(io::Error::other("the engine thread ended before it started"))),
        }
    }

    /// [`Builder::start`] for a caller outside any async runtime. Must not be
    /// called from inside one (it blocks until the engine is up).
    pub fn start_blocking(self) -> io::Result<Embedded> {
        let (ready_rx, embedded) = self.launch()?;
        match ready_rx.blocking_recv() {
            Ok(Ok(ready)) => Ok(embedded.ready(ready)),
            Ok(Err(e)) => Err(embedded.failed(e)),
            Err(_) => Err(embedded.failed(io::Error::other("the engine thread ended before it started"))),
        }
    }

    fn launch(self) -> io::Result<(oneshot::Receiver<io::Result<Ready>>, Embedded)> {
        // First: a refused start must leave the running engine's settings
        // alone. Held by the engine thread until it ends; dropped here if
        // the start fails before that thread exists.
        let slot = EngineSlot::take()?;
        // Before anything the engine starts: none of it may take the
        // host's Ctrl+C or SIGTERM.
        rasterizeddb_core::shutdown::set_signal_hooks(false);

        let missing = rasterizeddb_core::simds::cpu::features().baseline_missing();
        if !missing.is_empty() {
            return Err(io::Error::new(
                io::ErrorKind::Unsupported,
                format!(
                    "RasterizedDB needs an x86-64-v3 CPU (AVX2, BMI1/2, FMA, LZCNT, MOVBE); this one lacks: {}",
                    missing.join(", ")
                ),
            ));
        }
        if rasterizeddb_core::TEST_ONLY_FEATURES.first().is_some() {
            return Err(io::Error::new(
                io::ErrorKind::Unsupported,
                format!(
                    "rasterizeddb_core was built with the test-only `{}` feature, which a database must not run with",
                    rasterizeddb_core::TEST_ONLY_FEATURES[0]
                ),
            ));
        }

        let root = match &self.location {
            Location::Memory => None,
            Location::Directory(dir) => {
                std::fs::create_dir_all(dir)?;
                Some(
                    dir.to_str()
                        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "the database path is not UTF-8"))?
                        .to_string(),
                )
            }
        };

        let (auth, login) = match &self.credentials {
            Some((user, password)) => (
                NativeAuthConfig {
                    method: AuthMethod::ScramSha256,
                    bootstrap_user: user.clone(),
                    bootstrap_password: Some(password.clone()),
                },
                Login::password(user.clone(), password.clone()),
            ),
            None => {
                if cfg!(not(unix)) && !self.allow_unauthenticated_loopback {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidInput,
                        "off unix the embedded endpoint is a loopback TCP port any local process can reach: \
                         set Builder::password, or Builder::allow_unauthenticated_loopback(true)",
                    ));
                }
                (
                    NativeAuthConfig {
                        method: AuthMethod::Trust,
                        bootstrap_user: DEFAULT_USER.to_string(),
                        bootstrap_password: None,
                    },
                    Login::Trust,
                )
            }
        };

        // After the checks on this Builder's own arguments, so a start they
        // refuse leaves the process's settings alone; before any engine
        // thread exists.
        let deferred = self
            .settings
            .apply(root.as_deref().map(std::path::Path::new))?;

        let private_dir = private_socket_dir()?;
        let listen = NativeListen {
            addr: "127.0.0.1".to_string(),
            port: 0,
            tcp: private_dir.is_none(),
            socket: private_dir.as_ref().map(|dir| {
                let mut socket = rasterizeddb_core::core::database::NativeSocket::new(dir.join("native.sock"));
                socket.mode = 0o600;
                socket
            }),
            request_timeout: self.request_timeout,
            certificate: None,
        };

        let (ready_tx, ready_rx) = oneshot::channel();
        let (stop_tx, stop_rx) = oneshot::channel();
        let (done_tx, done_rx) = oneshot::channel();
        let workers = self.worker_threads;
        let spawned = std::thread::Builder::new()
            .name("rasterizeddb-engine".to_string())
            .stack_size(ENGINE_STACK)
            .spawn(move || {
                let result = engine_thread(root, auth, listen, workers, deferred, ready_tx, stop_rx);
                // Free before the result is sent: a caller that awaits
                // `shutdown` and starts again at once must find it free.
                drop(slot);
                let _ = done_tx.send(result);
            });
        let thread = match spawned {
            Ok(thread) => thread,
            Err(e) => {
                remove_private_dir(&private_dir);
                return Err(e);
            }
        };
        Ok((
            ready_rx,
            Embedded {
                endpoint: String::new(),
                login,
                fingerprint: None,
                catalog: None,
                direct: None,
                user: self.credentials.as_ref().map(|(user, _)| user.clone()),
                stop: Some(stop_tx),
                done: Some(done_rx),
                thread: Some(thread),
                private_dir,
            },
        ))
    }
}

/// The process's one running engine ([`Builder::start`]).
static ENGINE_RUNNING: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);

/// Holds [`ENGINE_RUNNING`] until dropped.
struct EngineSlot;

impl EngineSlot {
    fn take() -> io::Result<Self> {
        ENGINE_RUNNING
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .map(|_| EngineSlot)
            .map_err(|_| {
                io::Error::new(
                    io::ErrorKind::AlreadyExists,
                    "an embedded engine already runs in this process: its settings are process-wide \
                     and SET CONFIG saves to its directory, so a second engine alongside it would \
                     change both. Stop the first (Embedded::shutdown), or serve more databases \
                     from it with CREATE DATABASE",
                )
            })
    }
}

impl Drop for EngineSlot {
    fn drop(&mut self) {
        ENGINE_RUNNING.store(false, Ordering::Release);
    }
}

struct Ready {
    endpoint: String,
    /// The engine's runtime and its in-memory endpoint ([`Embedded::database`]).
    direct: (tokio::runtime::Handle, DirectEndpoint),
    catalog: rclite::Arc<DatabaseCatalog>,
    /// The loopback TCP listener's certificate, off unix.
    fingerprint: Option<[u8; 32]>,
}

fn engine_thread(
    root: Option<String>,
    auth: NativeAuthConfig,
    listen: NativeListen,
    workers: Option<usize>,
    deferred: Deferred,
    ready_tx: oneshot::Sender<io::Result<Ready>>,
    stop_rx: oneshot::Receiver<()>,
) -> io::Result<()> {
    let mut runtime = tokio::runtime::Builder::new_multi_thread();
    runtime
        .thread_name("rasterizeddb-worker")
        .thread_stack_size(ENGINE_STACK)
        .enable_all();
    if let Some(workers) = workers {
        runtime.worker_threads(workers);
    }
    let runtime = match runtime.build() {
        Ok(runtime) => runtime,
        Err(e) => {
            let _ = ready_tx.send(Err(io::Error::new(e.kind(), e.to_string())));
            return Err(e);
        }
    };
    let result = runtime.block_on(async move {
        let started = async {
            use rasterizeddb_core::core::introspect::set_config_at_start;
            // Named by its key: the engine's own message often is not
            // ("`x` is not an integer").
            let refused = |key: &str, value: &str, e: String| {
                io::Error::new(io::ErrorKind::InvalidInput, format!("{key} = {value}: {e}"))
            };
            // The hot keys, where the server's flags leave them: set before
            // a database opens, so the opens see them.
            for (key, value) in &deferred.before_open {
                set_config_at_start(None, key, value).await.map_err(|e| refused(key, value, e))?;
            }
            let catalog = DatabaseCatalog::open(root.as_deref(), DEFAULT_DATABASE_NAME)
                .await
                .map_err(|e| io::Error::other(format!("could not open the database: {e}")))?;
            if !deferred.after_open.is_empty() {
                let database = catalog
                    .get(catalog.default_name())
                    .ok_or_else(|| io::Error::other("the catalogue holds no default database"))?;
                for (key, value) in &deferred.after_open {
                    set_config_at_start(Some(&database), key, value)
                        .await
                        .map_err(|e| refused(key, value, e))?;
                }
            }
            if deferred.idle_trim {
                rasterizeddb_core::idle_trim::spawn();
            }
            let server = Database::bind_native_in(catalog.clone(), auth, listen).await?;
            let endpoint = server
                .socket_endpoint()
                .or_else(|| server.tcp_endpoint())
                .ok_or_else(|| io::Error::other("the engine bound no endpoint"))?;
            let fingerprint = server.tcp_certificate_fingerprint();
            io::Result::Ok((catalog, server, endpoint, fingerprint))
        };
        let (catalog, server, endpoint, fingerprint) = match started.await {
            Ok(started) => started,
            Err(e) => {
                let _ = ready_tx.send(Err(io::Error::new(e.kind(), e.to_string())));
                return Err(e);
            }
        };
        let handles = server.shutdown_handles();
        let direct = (tokio::runtime::Handle::current(), server.direct_endpoint());
        let serving = tokio::spawn(server.run());
        let _ = ready_tx.send(Ok(Ready {
            endpoint,
            direct,
            catalog: catalog.clone(),
            fingerprint,
        }));

        // A stop request, or the Embedded gone without one: either way, stop.
        let _ = stop_rx.await;
        for handle in &handles {
            handle.shutdown();
        }
        let served = match serving.await {
            Ok(result) => result,
            Err(e) => Err(io::Error::other(format!("the native listener panicked: {e}"))),
        };
        // The listeners have drained: the clean point the server binary
        // seals and checkpoints at.
        rasterizeddb_core::shutdown::seal_all(&catalog).await;
        rasterizeddb_core::shutdown::finalize();
        // The logs are checkpointed and this was the process's one engine:
        // forget them, or every stop and start on another directory would
        // keep one more open log (and its descriptor) for the life of the
        // host, and checkpoint it again at every later stop.
        for (dir, _) in rasterizeddb_core::core::wal::registered() {
            rasterizeddb_core::core::wal::remove_for(&dir);
        }
        served
    });
    // Connection tasks may still be parked; bounded so a client that never
    // disconnects cannot hold the host's shutdown.
    runtime.shutdown_timeout(Duration::from_secs(5));
    result
}

/// A running embedded database. Stop it with [`Embedded::shutdown`] (or by
/// dropping it).
pub struct Embedded {
    endpoint: String,
    login: Login,
    /// The loopback TCP listener's certificate (off unix): what
    /// [`Embedded::options`] pins.
    fingerprint: Option<[u8; 32]>,
    catalog: Option<rclite::Arc<DatabaseCatalog>>,
    /// The engine's runtime and its in-memory endpoint, once started.
    direct: Option<(tokio::runtime::Handle, DirectEndpoint)>,
    /// The role [`Builder::password`] named: who [`Embedded::database`]
    /// runs as.
    user: Option<String>,
    stop: Option<oneshot::Sender<()>>,
    done: Option<oneshot::Receiver<io::Result<()>>>,
    thread: Option<std::thread::JoinHandle<()>>,
    private_dir: Option<PathBuf>,
}

/// The endpoint, and whether the engine is still running; never the login.
impl std::fmt::Debug for Embedded {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Embedded")
            .field("endpoint", &self.endpoint)
            .field("running", &self.thread.as_ref().is_some_and(|t| !t.is_finished()))
            .finish_non_exhaustive()
    }
}

impl Embedded {
    fn ready(mut self, ready: Ready) -> Self {
        self.endpoint = ready.endpoint;
        self.catalog = Some(ready.catalog);
        self.direct = Some(ready.direct);
        self.fingerprint = ready.fingerprint;
        self
    }

    /// The thread is ending (or never started): reap it and its directory.
    fn failed(mut self, e: io::Error) -> io::Error {
        self.stop.take();
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
        remove_private_dir(&self.private_dir.take());
        e
    }

    /// The address a [`Client`] connects to: `unix:/…/native.sock`, or
    /// `127.0.0.1:<port>` off unix.
    pub fn endpoint(&self) -> &str {
        &self.endpoint
    }

    /// The [`Options`] [`Embedded::connect`] uses: the client's defaults with
    /// this database's login, and off unix, where the endpoint is a loopback
    /// TCP port, trust in this engine's own certificate alone (pinned by its
    /// fingerprint): a process that took the port first cannot pose as it.
    /// Adjust and pass to [`Embedded::connect_with`].
    pub fn options(&self) -> Options {
        Options {
            login: self.login.clone(),
            trust: match self.fingerprint {
                Some(fingerprint) => rasterizeddb_client::Trust::Pinned(vec![fingerprint]),
                None => Options::default().trust,
            },
            ..Options::default()
        }
    }

    /// A client for this database, with [`Embedded::options`]. Clients are
    /// cheap to clone and share; one usually serves a whole application.
    pub async fn connect(&self) -> Result<Client, rasterizeddb_client::Error> {
        Client::connect(&self.endpoint, self.options()).await
    }

    /// The database itself, with no socket between: an [`EmbeddedDatabase`]
    /// runs statements in this process, handing each to the engine's
    /// runtime in memory. It is one session, as one [`Client`] connection
    /// is; open one per task that runs statements at the same time. It
    /// answers as a [`Client`] does, from the same session code, for the
    /// statements it offers; [`Embedded::connect`] has the rest (the ORM,
    /// migrations, key/value, a pool).
    pub async fn database(&self) -> io::Result<EmbeddedDatabase> {
        let (handle, endpoint) = self
            .direct
            .clone()
            .ok_or_else(|| io::Error::other("the engine is not running"))?;
        let user = self.user.clone();
        let opened = handle.spawn(async move { endpoint.connect(user.as_deref()).await });
        let direct = opened.await.map_err(|_| io::Error::other("the engine stopped"))?;
        Ok(EmbeddedDatabase {
            handle,
            direct: Some(std::sync::Arc::new(tokio::sync::Mutex::new(direct))),
        })
    }

    /// [`Embedded::database`] in another database of this engine, `name`,
    /// made with `CREATE DATABASE` (from [`Embedded::database`] or a client).
    /// One engine serves them all; each database has its own tables, so two
    /// stores can each have a table of one name. With [`Builder::password`],
    /// that role must exist in `name` too: roles are per database.
    pub async fn database_named(&self, name: &str) -> io::Result<EmbeddedDatabase> {
        let (handle, endpoint) = self
            .direct
            .clone()
            .ok_or_else(|| io::Error::other("the engine is not running"))?;
        let user = self.user.clone();
        let name = name.to_string();
        let opened = handle.spawn(async move { endpoint.connect_to(user.as_deref(), &name).await });
        let direct = opened
            .await
            .map_err(|_| io::Error::other("the engine stopped"))?
            .map_err(|e| {
                let kind = if e.starts_with("3D000") { io::ErrorKind::NotFound } else { io::ErrorKind::Other };
                io::Error::new(kind, e)
            })?;
        Ok(EmbeddedDatabase {
            handle,
            direct: Some(std::sync::Arc::new(tokio::sync::Mutex::new(direct))),
        })
    }

    /// A client with `options` (connections, timeouts, migrations, …).
    /// Their `login` is used as given.
    pub async fn connect_with(&self, options: Options) -> Result<Client, rasterizeddb_client::Error> {
        Client::connect(&self.endpoint, options).await
    }

    /// The engine's catalogue of databases, for what SQL cannot reach.
    pub fn catalog(&self) -> &rclite::Arc<DatabaseCatalog> {
        self.catalog.as_ref().expect("a started Embedded has its catalogue")
    }

    /// Stops the engine: no new connections, requests in flight finish,
    /// index snapshots are sealed and the write-ahead log is checkpointed.
    /// Returns what the listener ended with.
    pub async fn shutdown(mut self) -> io::Result<()> {
        self.stop.take().map(|stop| stop.send(()));
        let result = match self.done.take() {
            Some(done) => done
                .await
                .unwrap_or_else(|_| Err(io::Error::other("the engine thread panicked"))),
            None => Ok(()),
        };
        // It has sent its result, so it is about to end; joining is brief.
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
        remove_private_dir(&self.private_dir.take());
        result
    }

    /// [`Embedded::shutdown`] for a caller outside any async runtime.
    pub fn shutdown_blocking(mut self) -> io::Result<()> {
        self.stop.take().map(|stop| stop.send(()));
        let result = match self.done.take() {
            Some(done) => done
                .blocking_recv()
                .unwrap_or_else(|_| Err(io::Error::other("the engine thread panicked"))),
            None => Ok(()),
        };
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
        remove_private_dir(&self.private_dir.take());
        result
    }
}

impl Drop for Embedded {
    fn drop(&mut self) {
        // Dropping the sender is the stop request; the join waits for the
        // seal and checkpoint so the directory is left clean.
        self.stop.take();
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
        remove_private_dir(&self.private_dir.take());
    }
}

/// A fresh `0700` directory for the socket, short enough for a socket path
/// (at most 107 bytes). `None` off unix.
#[cfg(unix)]
fn private_socket_dir() -> io::Result<Option<PathBuf>> {
    use std::os::unix::fs::DirBuilderExt;
    use std::hash::{BuildHasher, Hasher};
    static NEXT: AtomicU64 = AtomicU64::new(0);
    // The whole socket path must fit a sockaddr_un (107 bytes on Linux, 103
    // on macOS); checking only the base left room for a TMPDIR whose
    // directory and socket names together ran past it.
    const SOCKET_PATH_MAX: usize = 100;
    let fits = |dir: &std::path::Path| dir.join("native.sock").as_os_str().len() <= SOCKET_PATH_MAX;
    let temp = std::env::temp_dir();
    for _ in 0..16 {
        // Unpredictable, so that another local user cannot claim the names
        // ahead of this process and block its start.
        let mut random = std::collections::hash_map::RandomState::new().build_hasher();
        random.write_u64(NEXT.fetch_add(1, Ordering::Relaxed));
        let name = format!("rdb-embedded-{}-{:016x}", std::process::id(), random.finish());
        let dir = match temp.join(&name) {
            dir if fits(&dir) => dir,
            _ => PathBuf::from("/tmp").join(&name),
        };
        match std::fs::DirBuilder::new().mode(0o700).create(&dir) {
            Ok(()) => return Ok(Some(dir)),
            Err(e) if e.kind() == io::ErrorKind::AlreadyExists => continue,
            Err(e) => return Err(e),
        }
    }
    Err(io::Error::other("could not create a private directory for the embedded socket"))
}

#[cfg(not(unix))]
fn private_socket_dir() -> io::Result<Option<PathBuf>> {
    let _ = (&AtomicU64::new(0), Ordering::Relaxed);
    Ok(None)
}

fn remove_private_dir(dir: &Option<PathBuf>) {
    if let Some(dir) = dir {
        let _ = std::fs::remove_dir_all(dir);
    }
}

/// A session of the embedded engine with no socket under it
/// ([`Embedded::database`]). Its statements are built and its answers read
/// as a [`Client`]'s are, and run on the engine's own runtime, whose 32 MiB
/// stacks they need, whatever runtime the caller uses.
///
/// One session: its statements run one at a time, in order, and a
/// `BEGIN … COMMIT` holds it as it would a connection. Open one per task
/// that runs statements at the same time. Dropping it ends the session (an
/// open transaction rolls back), as a disconnect does.
pub struct EmbeddedDatabase {
    handle: tokio::runtime::Handle,
    direct: Option<std::sync::Arc<tokio::sync::Mutex<NativeDirect>>>,
}

impl std::fmt::Debug for EmbeddedDatabase {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("EmbeddedDatabase").finish_non_exhaustive()
    }
}

impl EmbeddedDatabase {
    /// Runs `request` on the engine's runtime; the answer as rows.
    async fn send(&self, request: Vec<u8>) -> rasterizeddb_client::Result<rasterizeddb_client::Rows> {
        // A learned point read by a unique key is answered here, on the
        // caller's thread, with no hop to the engine's runtime (the engine's
        // express lane, which waits for nothing). Anything else, and any
        // request while another of this session is being served, goes the
        // usual way.
        if let Some(direct) = self.direct.as_ref()
            && let Ok(session) = direct.try_lock()
            && let Some(answer) = session.try_express(&request)
        {
            return rasterizeddb_client::__private::decode_answer(answer);
        }
        let direct = self.direct.clone().expect("held until drop");
        let answer = self
            .handle
            .spawn(async move { direct.lock().await.request(request).await })
            .await
            .map_err(|_| rasterizeddb_client::Error::Protocol("the engine stopped".to_string()))?;
        rasterizeddb_client::__private::decode_answer(answer)
    }

    /// [`Client::run`]: one statement, as written.
    pub async fn run(&self, sql: &str) -> rasterizeddb_client::Result<rasterizeddb_client::Rows> {
        self.send(sql.as_bytes().to_vec()).await
    }

    /// [`Client::query`]: `sql` with `$1`…`$n` taken from `params`.
    pub async fn query(
        &self,
        sql: &str,
        params: &[rasterizeddb_client::Param<'_>],
    ) -> rasterizeddb_client::Result<rasterizeddb_client::Rows> {
        self.send(rasterizeddb_client::__private::request(sql, params)?).await
    }

    /// [`Client::query_with`]: values given as [`ToSql`](rasterizeddb_client::ToSql).
    pub async fn query_with(
        &self,
        sql: &str,
        params: &[&dyn rasterizeddb_client::ToSql],
    ) -> rasterizeddb_client::Result<rasterizeddb_client::Rows> {
        self.send(rasterizeddb_client::__private::request_with(sql, params)?).await
    }

    /// [`Client::execute`]: the rows the statement affected.
    pub async fn execute(&self, sql: &str, params: &[rasterizeddb_client::Param<'_>]) -> rasterizeddb_client::Result<u64> {
        let rows = self.query(sql, params).await?;
        Ok(rows.rows_affected().unwrap_or(rows.len() as u64))
    }

    /// [`Client::exec`]: [`execute`](Self::execute) with values given as
    /// [`ToSql`](rasterizeddb_client::ToSql).
    pub async fn exec(&self, sql: &str, params: &[&dyn rasterizeddb_client::ToSql]) -> rasterizeddb_client::Result<u64> {
        let rows = self.query_with(sql, params).await?;
        Ok(rows.rows_affected().unwrap_or(rows.len() as u64))
    }
}

/// The session ends on the engine's runtime: rolling back an open block
/// needs one, and the caller's thread may have none.
impl Drop for EmbeddedDatabase {
    fn drop(&mut self) {
        if let Some(direct) = self.direct.take() {
            let _ = self.handle.spawn(async move { drop(direct) });
        }
    }
}
