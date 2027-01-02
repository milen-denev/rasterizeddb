//! The RasterizedDB engine and server, as a library.
//!
//! # API stability
//!
//! What is stable is the server: the `rasterizeddb` binary, its flags, its
//! wire protocols and the SQL it answers. The Rust API of this crate is the
//! server's internals. It is published so that the server and the embedded
//! SDK build from crates.io, and **any of it may change in any release, a
//! patch release included**: it does not follow semver.
//!
//! To run the database inside an application use
//! [`rasterizeddb_embedded`](https://docs.rs/rasterizeddb_embedded); to talk
//! to a server, [`rasterizeddb_client`](https://docs.rs/rasterizeddb_client).
//! Both follow semver.

// The pgwire connection future nests every statement path's future, and
// proving it `Send` walks that whole type: the default limit of 128 was met
// exactly, so a one-line change to any statement path stopped the crate
// compiling (E0275, "overflow evaluating the requirement … Send"). A
// compile-time limit only; nothing at run time depends on it.
#![recursion_limit = "512"]

use cacheguard::CacheGuard;
use std::sync::OnceLock;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering as AtomicOrdering};

pub(crate) const SERVER_PORT: u16 = 61170;

/// The server's version: this library's, whichever crate builds the binary.
/// `rasterizeddb_server` compiles the same `main.rs` into the enterprise
/// server, and there `CARGO_PKG_VERSION` is that wrapper crate's own (stuck at
/// 1.0.0), so `--version` printed 1.0.0 for every enterprise build.
pub const VERSION: &str = env!("CARGO_PKG_VERSION");

/// The test-only Cargo features this library was built with. A server binary
/// refuses to start when this is not empty (`main.rs`): `test_tokens` mints
/// write tickets for any caller, and `index_store_failpoints` puts named
/// failpoints and the crash-image recorder on the I/O paths
/// (docs/persistent-indexes.md §2, §11).
pub const TEST_ONLY_FEATURES: &[&str] = &[
    #[cfg(feature = "test_tokens")]
    "test_tokens",
    #[cfg(feature = "index_store_failpoints")]
    "index_store_failpoints",
];

pub static MAX_PERMITS_THREADS: OnceLock<usize> = OnceLock::new(); // 16 by default

/// Worker threads for a query, defaulting when nothing has set it.
///
/// Read through this rather than unwrapping the `OnceLock`. The binary sets it
/// from a CLI flag, so every code path that builds a database *without* going
/// through `main` — every test module, embedded use, and anything reached from a
/// new entry point — panicked on the bare unwrap instead of running. Three test
/// modules discovered that trap independently before it was removed.
pub fn max_permits_threads() -> usize {
    MAX_PERMITS_THREADS.get().copied().unwrap_or(16)
}

// Number of row pointers to fetch at once in next_row_pointers
pub static BATCH_SIZE: OnceLock<usize> = OnceLock::new(); // 10K by default

/// Rows read per batch, defaulting when nothing has set it. See
/// [`max_permits_threads`] for why this is an accessor.
pub fn batch_size() -> usize {
    BATCH_SIZE.get().copied().unwrap_or(10_000)
}

/// Filter tuning lives in `core::filter::settings`, which is runtime-mutable
/// so `SET FILTER ...` and the `--filter-*` CLI flags reach the same state.
/// A `OnceLock` could not serve both: it is set-once, and these are not.
pub use crate::core::filter::settings::settings as filter_settings;

// ---------------------------------------------------------------------------
// WAL and vacuum knobs
//
/// Route durable writes through the write-ahead log (`core::wal`).
/// Default: **enabled**.
///
/// With the log on, an append is made durable by one sequential record plus a
/// shared flush of a single file, instead of each data file being flushed on its
/// own. Turning it off restores per-file flushing; it does not skip recovery,
/// which always runs when a log file is present so that disabling the feature
/// cannot strand un-checkpointed writes.
pub static WAL_ENABLED: OnceLock<bool> = OnceLock::new();

/// Log bytes after which a checkpoint is taken: every data file is flushed and
/// the log is discarded. Larger means fewer checkpoints but a longer replay
/// after a crash. Default: 64 MiB.
pub static WAL_CHECKPOINT_BYTES: OnceLock<u64> = OnceLock::new();

#[inline]
pub fn wal_enabled() -> bool {
    *WAL_ENABLED.get().unwrap_or(&true)
}

#[inline]
pub fn wal_checkpoint_bytes() -> u64 {
    *WAL_CHECKPOINT_BYTES.get().unwrap_or(&(64 * 1024 * 1024))
}

/// Bytes of zeros the log is extended by ahead of its append point, so a
/// commit's `fdatasync` overwrites blocks the file already owns instead of
/// growing it. 0 turns it off. Default: 1 MiB.
///
/// A sync of a file that grew also commits the filesystem journal for the new
/// length; one of a file that did not is the data flush alone. Measured
/// 2026-11-19 on ext4/NVMe, one small record per sync: 4.7-4.9 ms growing,
/// 2.2-2.4 ms into zero-filled space. Zero-filled rather than `fallocate`d:
/// the first write into an allocated-but-unwritten block commits the journal
/// too, so a record over 4 KiB gained nothing there (5.0-5.2 ms against
/// 2.3-2.6 ms zero-filled).
///
/// Set by `--wal-prealloc-kb` before any database opens; otherwise read once
/// from `RASTERIZEDDB_WAL_PREALLOC_KB`, which is how the test routine runs a
/// suite both ways.
pub static WAL_PREALLOC_BYTES: OnceLock<u64> = OnceLock::new();

/// The default of [`WAL_PREALLOC_BYTES`].
pub const DEFAULT_WAL_PREALLOC_BYTES: u64 = 1024 * 1024;

#[inline]
pub fn wal_prealloc_bytes() -> u64 {
    *WAL_PREALLOC_BYTES.get_or_init(|| {
        std::env::var("RASTERIZEDDB_WAL_PREALLOC_KB")
            .ok()
            .and_then(|kb| kb.trim().parse::<u64>().ok())
            .map_or(DEFAULT_WAL_PREALLOC_BYTES, |kb| kb.saturating_mul(1024))
    })
}

// ---------------------------------------------------------------------------
// Allocator
// ---------------------------------------------------------------------------

/// Keeps glibc's allocator from handing large buffers back to the kernel
/// between statements.
///
/// Measured 2026-08-26: a 200 000-row scan took **77 000 minor page faults per
/// query** — about 315 MB of freshly-touched pages to return a 10.6 MB result —
/// and 98.8% of the faults were inside the `memmove` that fills a buffer that
/// was allocated a moment earlier. glibc was releasing every large result
/// buffer at `free` (over the mmap threshold it is `munmap`ed; under it, the
/// heap is trimmed back with `brk`) and the next statement faulted every page
/// of it back in. Setting both thresholds so that neither happens took the same
/// scan from 141 ms to 80 ms and the aggregate from 82 ms to 48 ms.
///
/// Both matter: raising only one of them changed nothing, because the buffer
/// then left by the other route.
///
/// The cost is that freed memory stays with the process — RSS reflects the
/// high-water mark of a workload rather than its current one, which is the
/// usual trade for a server and the reason `MALLOC_MMAP_THRESHOLD_` and
/// `MALLOC_TRIM_THRESHOLD_` are honoured: an operator who has set either is
/// left alone entirely.
///
/// **It is a trade, not a win, and it is off by default** (`--tune-allocator
/// true` turns it on). Measured against the same 200 000-row table:
///
/// | workload | off | on |
/// |---|---|---|
/// | one scan, on a worker thread | 117 ms | **83 ms** |
/// | one scan, on the main thread | 143 ms | **75 ms** |
/// | 8 clients scanning at once | **27 ms** | 31 ms |
/// | 8 clients, aggregate | 32 ms | 30 ms |
/// | 8 clients, point lookups | 13.5 us | 13.5 us |
///
/// The concurrent case loses because eight 156 MB buffers is more than a
/// process wants to hold on to, and because a *worker* thread's arena caps its
/// heap at 64 MiB — a buffer bigger than that is mmap'ed however the threshold
/// is set, so the tuning cannot help the one allocation that matters and only
/// retains the rest.
///
/// **The buffer is the actual bug.** A scan materialises `Vec<Row>`, and `Row`
/// was 1560 bytes whatever it held, because `columns` inlined 32 columns for a
/// five-column table. It now inlines `row::ROW_INLINE_COLUMNS` (12); making
/// that buffer proportional to the data is what makes this tuning unneeded.
///
/// Idempotent, and a no-op off glibc.
/// The glibc malloc arena limit `--malloc-arenas` set; 0 is glibc's default
/// (8 per core on 64-bit).
static MALLOC_ARENAS: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);

pub fn malloc_arenas() -> usize {
    MALLOC_ARENAS.load(std::sync::atomic::Ordering::Relaxed)
}

/// Caps glibc's malloc arenas (`M_ARENA_MAX`), a low-memory mode: each
/// thread that allocates under contention otherwise gets an arena of its own,
/// and freed memory stays in it. 0 leaves glibc's default.
///
/// A trade, measured on prepared reads and inserts at 16 clients against the
/// default: 4 arenas cost -20% / -12% for -16% RSS, 1 arena -61% / -53% for
/// -11%, since every allocating thread then shares one lock. Call before the
/// runtime starts its threads; arenas already made are not undone. `false`
/// when the platform has no such knob or glibc refused it.
pub fn set_malloc_arenas(n: usize) -> bool {
    if n == 0 {
        return true;
    }
    #[cfg(all(target_os = "linux", target_env = "gnu"))]
    {
        // glibc's M_ARENA_MAX, from <malloc.h>.
        const M_ARENA_MAX: libc::c_int = -8;
        let Ok(value) = libc::c_int::try_from(n) else {
            return false;
        };
        // SAFETY: mallopt only reads its two integer arguments.
        if unsafe { libc::mallopt(M_ARENA_MAX, value) } == 1 {
            MALLOC_ARENAS.store(n, std::sync::atomic::Ordering::Relaxed);
            return true;
        }
        false
    }
    #[cfg(not(all(target_os = "linux", target_env = "gnu")))]
    {
        false
    }
}

/// Returns the free pages of every glibc arena to the kernel
/// (`malloc_trim(0)`). glibc keeps what a thread frees in that thread's arena,
/// so work spread over threads that then exit holds its high-water mark; the
/// index load calls this after a parallel load (`index_store::load`, which
/// may hold no `unsafe` itself). Elsewhere it does nothing.
///
/// It also forces mimalloc's purge (`mi_collect(true)`). The memory pool
/// takes its buffers from mimalloc, which hands a freed span back to the
/// kernel only a second after it was freed and only when some thread
/// allocates or frees again later, so a server gone quiet kept every span
/// its last burst freed. `mi_collect(true)` purges every arena at once,
/// whichever thread calls it.
pub fn release_freed_memory() {
    #[cfg(all(target_os = "linux", target_env = "gnu"))]
    // SAFETY: `malloc_trim` takes no pointers and is thread-safe; it only
    // hands free pages back. `mi_collect` is thread-safe and only frees what
    // the calling thread owns and what no thread uses.
    unsafe {
        // `libmimalloc-sys` declares it only under its `extended` feature,
        // which this crate does not enable; the C library always has it.
        unsafe extern "C" {
            fn mi_collect(force: bool);
        }
        libc::malloc_trim(0);
        mi_collect(true);
    }
}

/// `mi_collect(true)` on the calling thread: its own mimalloc heap, which
/// only it can collect, and the abandoned segments.
pub fn release_freed_memory_of_this_thread() {
    // SAFETY: as in `release_freed_memory`.
    unsafe {
        unsafe extern "C" {
            fn mi_collect(force: bool);
        }
        mi_collect(true);
    }
}

/// Fixes glibc's mmap and trim thresholds (32 MiB and 4 MiB), the default
/// when [`tune_allocator`] is not chosen. `RDB_BOUND_ALLOCATOR=0`, or either
/// of glibc's own `MALLOC_MMAP_THRESHOLD_` / `MALLOC_TRIM_THRESHOLD_`, leaves
/// glibc as it is. Off glibc it does nothing.
///
/// Left to itself glibc raises both thresholds each time a large buffer it
/// mmapped is freed (the mmap threshold to that size, up to 32 MiB; the trim
/// threshold to twice it, up to 64 MiB). A worker thread's arena is capped at
/// 64 MiB, so once a few large statements had run, no arena ever handed its
/// free top back, `malloc_trim` (which trims only the main arena's top) could
/// not either, and every arena kept its high-water mark: the server's RSS
/// grew with each burst of work, 98 → 162 → 230 MB over three passes of the
/// same 300 statements (protocheck's wire fuzzer), and 83 MB against 429 MB
/// after a few large scans. Fixed, an arena keeps at most 4 MiB of free top
/// while the server works, and `idle_trim` takes that down to 128 KiB in
/// every arena once it is quiet.
///
/// `malloc_trim` never trims a thread arena's top, so the trim threshold is
/// what bounds each arena, and the price of a smaller one is a statement
/// faulting its buffers in again. Measured on three passes of the same 150
/// fuzzer statements and then, interleaved, 30 rounds each of a 200 000-row
/// result, a 40 000-row range, a GROUP BY and a point lookup (huge pages off,
/// see [`no_transparent_huge_pages`]): idle anonymous memory 79 / 42 / 23 MB
/// with a 16 / 4 / 1 MiB trim threshold, and the 40 000-row range about 4%
/// slower for each step down; the other three the same within noise.
/// `MALLOC_TRIM_THRESHOLD_` picks another point on that line.
/// The trim threshold [`bound_allocator`] sets while the server works.
/// `idle_trim` lowers it while the server is quiet and puts it back.
#[cfg(all(target_os = "linux", target_env = "gnu"))]
pub(crate) const BOUND_TRIM_THRESHOLD: libc::c_int = 4 * 1024 * 1024;

/// Whether [`bound_allocator`] fixed glibc's thresholds, so that they are
/// this process's to change.
pub(crate) static ALLOCATOR_BOUND: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);

pub fn bound_allocator() {
    #[cfg(all(target_os = "linux", target_env = "gnu"))]
    {
        static ONCE: std::sync::Once = std::sync::Once::new();
        ONCE.call_once(|| {
            if std::env::var_os("RDB_BOUND_ALLOCATOR").is_some_and(|v| v == "0") {
                return;
            }
            let tuned = ["MALLOC_MMAP_THRESHOLD_", "MALLOC_TRIM_THRESHOLD_"].iter().any(|k| std::env::var_os(k).is_some());
            if tuned {
                return;
            }
            const MMAP_THRESHOLD: libc::c_int = 32 * 1024 * 1024;
            // SAFETY: mallopt only reads its two integer arguments.
            unsafe {
                libc::mallopt(libc::M_MMAP_THRESHOLD, MMAP_THRESHOLD);
                libc::mallopt(libc::M_TRIM_THRESHOLD, BOUND_TRIM_THRESHOLD);
            }
            ALLOCATOR_BOUND.store(true, std::sync::atomic::Ordering::Relaxed);
        });
    }
}

/// Turns transparent huge pages off for this process, unless
/// `RDB_HUGE_PAGES=1` (or mimalloc's own `MIMALLOC_ALLOW_THP`) is set. Linux
/// only; elsewhere it does nothing. The server calls it at start; the embedded
/// crate does not, as it would change its host process.
///
/// mimalloc, which the memory pool allocates from, asks for huge pages on its
/// arena (`MADV_HUGEPAGE`), and with the kernel's default
/// `khugepaged/max_ptes_none` of 511 a 2 MiB page that mimalloc had purged
/// down to a few live 4 KiB pages is collapsed back into a whole resident one.
/// The pool's resident memory then only grew: 22 → 45 → 63 MiB over three
/// passes of the same 150 statements (protocheck's wire fuzzer), against
/// 2.6 → 2.7 MiB with huge pages off, and forcing mimalloc's purge
/// (`mi_collect`) changed nothing. On a kernel set to `always` the same goes
/// for every glibc arena.
pub fn no_transparent_huge_pages() {
    #[cfg(target_os = "linux")]
    {
        static ONCE: std::sync::Once = std::sync::Once::new();
        ONCE.call_once(|| {
            if std::env::var_os("RDB_HUGE_PAGES").is_some_and(|v| v == "1") {
                return;
            }
            if std::env::var_os("MIMALLOC_ALLOW_THP").is_some() {
                return;
            }
            // SAFETY: PR_SET_THP_DISABLE takes integer arguments only and
            // changes a flag on this process's memory map.
            let done = unsafe { libc::prctl(libc::PR_SET_THP_DISABLE, 1, 0, 0, 0) };
            if done != 0 {
                log::warn!("could not turn transparent huge pages off: {}", std::io::Error::last_os_error());
            }
        });
    }
}

pub fn tune_allocator() {
    static ONCE: std::sync::Once = std::sync::Once::new();
    ONCE.call_once(|| {
        #[cfg(all(target_os = "linux", target_env = "gnu"))]
        {
            // Both have to clear the largest buffer a statement allocates, and
            // that is *not* the size of its result: a scan materialises a
            // `Vec<Row>`, and `Row` is 1560 bytes whatever it holds, so 100 000
            // result rows is a 156 MB allocation to return 10.6 MB. Anything
            // smaller than the buffer and it leaves by the other route — 32 MB
            // and 128 MB measured exactly the same as no tuning at all.
            //
            // A gigabyte covers a result of roughly 700 000 rows. Past that the
            // faults come back, which is the sign that the fix belongs in the
            // row buffer rather than here.
            const MMAP_THRESHOLD: libc::c_int = 1024 * 1024 * 1024;
            const TRIM_THRESHOLD: libc::c_int = 1024 * 1024 * 1024;

            let tuned = ["MALLOC_MMAP_THRESHOLD_", "MALLOC_TRIM_THRESHOLD_"]
                .iter()
                .any(|k| std::env::var_os(k).is_some());
            if tuned {
                return;
            }

            // Setting either one also switches off glibc's dynamic adjustment
            // of the mmap threshold, which is the mechanism that was releasing
            // the buffers in the first place.
            //
            // `M_ARENA_MAX` is deliberately not touched. A worker thread gets
            // its own arena whose heap is capped at 64 MiB, so a buffer larger
            // than that is mmap'ed however these are set, and confining every
            // thread to one arena does recover the rest of the win — for a
            // single client. With eight concurrent ones it costs 3.4x on point
            // lookups and 2.1x on inserts, because one arena is one malloc
            // lock. Measured, not assumed.
            unsafe {
                libc::mallopt(libc::M_MMAP_THRESHOLD, MMAP_THRESHOLD);
                libc::mallopt(libc::M_TRIM_THRESHOLD, TRIM_THRESHOLD);
            }
        }
    });
}

/// Whether a commit waits for the log to reach the disk before reporting
/// success. PostgreSQL's `synchronous_commit`, and the same trade.
/// Default: **on**.
///
/// **On**: nothing is acknowledged until its records are durable, so a crash
/// loses nothing that was reported as committed. That costs one `fdatasync` per
/// writing statement, which on a drive without a power-loss-protected cache is
/// most of what the statement takes — measured here at 4.8 ms of a 5.2 ms
/// `INSERT`.
///
/// **Off**: the records are written to the log, but the sync is left to
/// [`crate::core::log_writer`], so a commit returns once the bytes are in the
/// page cache.
///
/// What that risks is narrower than it sounds, and worth being exact about
/// because it is the whole basis for choosing it. The bytes are in the kernel's
/// page cache, not this process's memory, so **the server process dying loses
/// nothing** — `kill -9` and a panic are both survivable, and this was measured
/// rather than assumed: 200 asynchronously committed rows came back in full
/// after a `SIGKILL` with the writer delay set to a minute. Only an **operating
/// system crash or a power loss** can lose them, and then only the last
/// [`wal_writer_delay_ms`] of them. PostgreSQL draws the same line for the same
/// reason.
///
/// What it does **not** do is risk the database. Records are appended in order
/// and replay stops at the first one it cannot read whole, so what is lost is
/// whole transactions off the end of the log — never half of one, and never a
/// transaction whose outcome survived its rows. This is a durability knob, not
/// a consistency one, and that distinction is the whole reason it is safe to
/// offer.
///
/// An `AtomicBool` rather than a `OnceLock` because it is settable per session
/// (`SET synchronous_commit = off`) and per server at runtime (`SET CONFIG
/// wal.synchronous_commit = off`), not only at start-up.
pub static SYNCHRONOUS_COMMIT: CacheGuard<AtomicBool> = CacheGuard::new(AtomicBool::new(true));

/// How long the log writer waits between flushes, in milliseconds.
///
/// This is the bound on what an asynchronous commit can lose. PostgreSQL calls
/// it `wal_writer_delay` and defaults it to 200 ms; so does this.
/// Padded alongside [`SYNCHRONOUS_COMMIT`]. Two process-wide knobs that every
/// commit reads and a `SET` writes once in a blue moon are precisely the values
/// that should never be evicted from a core's L1, and consecutive statics land
/// on one line by default.
pub static WAL_WRITER_DELAY_MS: CacheGuard<AtomicU64> = CacheGuard::new(AtomicU64::new(200));

/// The server-wide default. A pgwire session may override it for itself.
#[inline]
pub fn synchronous_commit() -> bool {
    SYNCHRONOUS_COMMIT.load(AtomicOrdering::Relaxed)
}

#[inline]
pub fn set_synchronous_commit(on: bool) {
    SYNCHRONOUS_COMMIT.store(on, AtomicOrdering::Relaxed);
}

/// Never zero: a zero delay would spin the writer on a busy loop of syncs.
#[inline]
pub fn wal_writer_delay_ms() -> u64 {
    WAL_WRITER_DELAY_MS.load(AtomicOrdering::Relaxed).max(1)
}

#[inline]
pub fn set_wal_writer_delay_ms(ms: u64) {
    WAL_WRITER_DELAY_MS.store(ms.max(1), AtomicOrdering::Relaxed);
}

/// Parses what `synchronous_commit` accepts.
///
/// PostgreSQL's `local`, `remote_write` and `remote_apply` are about waiting for
/// standbys, which this engine expresses through `REPLICATION SET mode`. They
/// are accepted and read as **on**, because every one of them waits for the
/// local log — answering "off" to any of them would be quietly weaker than what
/// was asked for.
pub fn parse_synchronous_commit(value: &str) -> Option<bool> {
    match value
        .trim()
        .trim_matches(['\'', '"'])
        .to_ascii_lowercase()
        .as_str()
    {
        "on" | "true" | "yes" | "1" | "t" | "local" | "remote_write" | "remote_apply" => Some(true),
        "off" | "false" | "no" | "0" | "f" => Some(false),
        _ => None,
    }
}

/// Reclaim the space that deleted and relocated rows leave behind in the rows
/// file (`core::vacuum`). Default: **enabled**.
///
/// A tombstone frees no bytes on its own, so a table that deletes and reinserts
/// the same working set grows without bound. With this on, a background scan
/// works out which byte ranges no live pointer refers to and the write path
/// allocates from them before extending the file.
///
/// Turning it off restores append-only behaviour and also skips the per-query
/// epoch registration the reclamation safety argument depends on.
pub static VACUUM_ENABLED: OnceLock<bool> = OnceLock::new();

/// Store a `JSON`/`JSONB` column by taking the document apart into a table of
/// its own, rather than storing it as bytes. Default: **off**.
///
/// Shredding was the original mapping and it is kept because it makes a
/// document's fields ordinary typed columns, which the filter index and the
/// comparison evaluator can see into without any JSON-aware code. What it
/// cannot do is hold a document whose *keys are data*: the table grows a column
/// per distinct key, and since adding a column to a populated table rewrites
/// every row of it, loading such a column is quadratic. One real import reached
/// 217 shadow tables against 154 real ones and stalled.
///
/// So the default is now [`crate::core::jsonb`] — one row write, whatever the
/// document. Turn this on for a workload whose documents have a small, stable
/// set of keys and that leans on querying them.
///
/// **It decides only what a newly created column becomes.** The choice is
/// recorded in the schema — a shredded column is a `UUID` with a sidecar entry,
/// a stored one is [`crate::core::db_type::DbType::JSONB`] — so changing this
/// never reinterprets a column that already exists, and the two kinds coexist
/// in one database.
pub static JSON_SHADOW_TABLES: OnceLock<bool> = OnceLock::new();

/// How often the per-table reclamation service scans. Default: 30 seconds.
///
/// The sweep costs ~4.5 ns a row (`benches/vacuum_benchmarks.rs`), so this is
/// not chosen to limit scan cost — a ten-million-row table is ~45 ms — and a
/// table with no `DELETE` or `UPDATE` since its last scan skips the sweep
/// entirely.
pub static VACUUM_INTERVAL_SECS: OnceLock<u64> = OnceLock::new();

// Automatic compaction (`core::auto_compact`): process-wide and changed live
// by `SET CONFIG auto_compact.<key>` and seeded by the `--auto-compact-*`
// flags, so atomics rather than `OnceLock`s. Every pass reads them afresh.
//
// The defaults are chosen for a hash-partitioned retention table, the case the
// first rule (slots ≥ 20 000 *and* ≥ 8× live, nothing else) never reached: a
// 32-partition telemetry table at 500 000 rows holds ~15 600 slots per
// partition, 31 % of them dead, so no partition ever passed the floor, and
// even one that had would have needed 87.5 % dead slots to pass the ratio. Its
// operator ran a nightly `VACUUM FULL` of every partition at once (5.5 s under
// ACCESS EXCLUSIVE) because of it, as pointer slots are only ever given back
// by a compaction.
//
// So a relation is now also due when a quarter of its slots are dead
// ([`auto_compact_dead_fraction`] 0.25: PostgreSQL's autovacuum scale factor
// is 0.2, and at 0.25 a compaction rewrites at most four slots for each one it
// gives back), from a floor of 2 048 slots ([`auto_compact_min_slots`]: a
// pointer file of ~70 KiB, below which there is nothing worth stopping a
// table for). The dead-fraction rule stops at 131 072 slots
// ([`auto_compact_dead_fraction_max_slots`], a run of about 1.5–2.5 s at the
// measured 11–20 µs a slot): a large plain table is not stopped for seconds
// because a quarter of it turned over, while a partition — the unit a
// partitioned table is compacted in — stays well under it (131 072 a
// partition is 4 million rows over 32). The 8× amplification rule keeps no
// such cap: a heartbeat table at 8 live rows in 38 030 slots is due however
// large it is, as before. The 600 s cooldown bounds how often any one table
// or partition is stopped.

static AUTO_COMPACT_ENABLED: AtomicBool = AtomicBool::new(true);
static AUTO_COMPACT_INTERVAL_SECS: AtomicU64 = AtomicU64::new(60);
static AUTO_COMPACT_MIN_SLOTS: AtomicU64 = AtomicU64::new(2_048);
static AUTO_COMPACT_RATIO: AtomicU64 = AtomicU64::new(8);
static AUTO_COMPACT_DEAD_FRACTION: AtomicU64 = AtomicU64::new(0.25f64.to_bits());
static AUTO_COMPACT_DEAD_FRACTION_MAX_SLOTS: AtomicU64 = AtomicU64::new(131_072);
static AUTO_COMPACT_COOLDOWN_SECS: AtomicU64 = AtomicU64::new(600);
static AUTO_COMPACT_TIME_SHARE_PCT: AtomicU64 = AtomicU64::new(2);
// 250 ms: a compaction holds its table exclusively while it waits for the
// log to checkpoint before giving the tails back, and under write load on
// the database's other tables the checkpoint keeps declining. The old
// unbounded retry (40 attempts, ~7 s of sleeps) stopped a hot table for that
// long; n8n's pool timed out behind it on 192.168.1.7 (2026-12-02).
static AUTO_COMPACT_CHECKPOINT_WAIT_MS: AtomicU64 = AtomicU64::new(250);

/// Whether tables and partitions whose pointer slots are mostly dead are
/// compacted automatically. Default: on.
#[inline]
pub fn auto_compact_enabled() -> bool {
    AUTO_COMPACT_ENABLED.load(AtomicOrdering::Relaxed)
}
/// How often the automatic compaction looks, in seconds. Default: 60.
#[inline]
pub fn auto_compact_interval_secs() -> u64 {
    AUTO_COMPACT_INTERVAL_SECS.load(AtomicOrdering::Relaxed)
}
/// The fewest pointer slots a table or partition has before either rule
/// makes it due. Default: 2 048.
#[inline]
pub fn auto_compact_min_slots() -> u64 {
    AUTO_COMPACT_MIN_SLOTS.load(AtomicOrdering::Relaxed)
}
/// Due when the slots are at least this many times the live rows. Default:
/// 8. 0 turns this rule off.
#[inline]
pub fn auto_compact_ratio() -> u64 {
    AUTO_COMPACT_RATIO.load(AtomicOrdering::Relaxed)
}
/// Due when at least this fraction of the slots is dead (0..1). Default:
/// 0.25. 0 turns this rule off.
#[inline]
pub fn auto_compact_dead_fraction() -> f64 {
    f64::from_bits(AUTO_COMPACT_DEAD_FRACTION.load(AtomicOrdering::Relaxed))
}
/// The most slots a table or partition has for the dead-fraction rule to
/// apply to it. Default: 131 072. 0 is no limit.
#[inline]
pub fn auto_compact_dead_fraction_max_slots() -> u64 {
    AUTO_COMPACT_DEAD_FRACTION_MAX_SLOTS.load(AtomicOrdering::Relaxed)
}
/// The time between two automatic compactions of one table or partition, in
/// seconds; with [`auto_compact_time_share_pct`] on, the most it waits.
/// Default: 600.
#[inline]
pub fn auto_compact_cooldown_secs() -> u64 {
    AUTO_COMPACT_COOLDOWN_SECS.load(AtomicOrdering::Relaxed)
}
/// The share of its time, in percent, a table may spend stopped by automatic
/// compaction: after a run of `d`, the next waits `d * 100 / pct` (never
/// more than [`auto_compact_cooldown_secs`]). A table updated all the time
/// whose compaction takes 40 ms is compacted every pass, not every ten
/// minutes, so its pointer file stops growing between runs. Default: 2. 0
/// waits the cooldown after every run, as before 1.2.4.
#[inline]
pub fn auto_compact_time_share_pct() -> u64 {
    AUTO_COMPACT_TIME_SHARE_PCT.load(AtomicOrdering::Relaxed)
}
/// At most 100.
pub fn set_auto_compact_time_share_pct(pct: u64) {
    AUTO_COMPACT_TIME_SHARE_PCT.store(pct.min(100), AtomicOrdering::Relaxed);
}

/// How long an automatic compaction keeps retrying the log checkpoint (with
/// its table stopped) before it cuts the files without one, in milliseconds.
/// Default: 250. 0 never checkpoints and never cuts: no flush runs under the
/// lock, and the tails are always kept (the rows' space stays reusable, the
/// pointer file only grows).
/// An operator's `VACUUM FULL` is not bounded by it.
#[inline]
pub fn auto_compact_checkpoint_wait_ms() -> u64 {
    AUTO_COMPACT_CHECKPOINT_WAIT_MS.load(AtomicOrdering::Relaxed)
}
pub fn set_auto_compact_checkpoint_wait_ms(ms: u64) {
    AUTO_COMPACT_CHECKPOINT_WAIT_MS.store(ms, AtomicOrdering::Relaxed);
}

pub fn set_auto_compact_enabled(on: bool) {
    AUTO_COMPACT_ENABLED.store(on, AtomicOrdering::Relaxed);
}
/// At least 1 second.
pub fn set_auto_compact_interval_secs(secs: u64) {
    AUTO_COMPACT_INTERVAL_SECS.store(secs.max(1), AtomicOrdering::Relaxed);
}
pub fn set_auto_compact_min_slots(n: u64) {
    AUTO_COMPACT_MIN_SLOTS.store(n, AtomicOrdering::Relaxed);
}
pub fn set_auto_compact_ratio(n: u64) {
    AUTO_COMPACT_RATIO.store(n, AtomicOrdering::Relaxed);
}
/// A fraction outside 0..1 (or not a number) is refused.
pub fn set_auto_compact_dead_fraction(fraction: f64) -> Result<(), String> {
    if !(0.0..=1.0).contains(&fraction) {
        return Err(format!("auto_compact.dead_fraction takes 0 to 1, not {fraction}"));
    }
    AUTO_COMPACT_DEAD_FRACTION.store(fraction.to_bits(), AtomicOrdering::Relaxed);
    Ok(())
}
pub fn set_auto_compact_dead_fraction_max_slots(n: u64) {
    AUTO_COMPACT_DEAD_FRACTION_MAX_SLOTS.store(n, AtomicOrdering::Relaxed);
}
pub fn set_auto_compact_cooldown_secs(secs: u64) {
    AUTO_COMPACT_COOLDOWN_SECS.store(secs, AtomicOrdering::Relaxed);
}

/// Dead bytes below which a scan does not bother publishing a free list.
/// Default: 8 MiB. Either this or [`VACUUM_MIN_DEAD_RATIO`] being met is enough.
pub static VACUUM_MIN_DEAD_BYTES: OnceLock<u64> = OnceLock::new();

/// Fraction of the heap that has to be dead before a scan publishes, for tables
/// too small to reach [`VACUUM_MIN_DEAD_BYTES`]. Default: 0.20.
pub static VACUUM_MIN_DEAD_RATIO: OnceLock<f64> = OnceLock::new();

/// How long a reclamation run waits for queries older than its scan to finish
/// before giving up and leaving the batch for the next run. Default: 30s.
///
/// Raising it trades reclamation latency for a better chance of publishing on a
/// table with long-running queries; lowering it keeps the service responsive on
/// one where a query is always in flight. Correctness does not depend on the
/// value — a run that times out publishes nothing, and holds its findings for
/// the next run rather than discarding them.
pub static VACUUM_DRAIN_TIMEOUT_SECS: OnceLock<u64> = OnceLock::new();

#[inline]
pub fn vacuum_enabled() -> bool {
    *VACUUM_ENABLED.get().unwrap_or(&true)
}

/// Whether a new JSON column is shredded into a table of its own rather than
/// stored as bytes. See [`JSON_SHADOW_TABLES`].
#[inline]
pub fn json_shadow_tables() -> bool {
    *JSON_SHADOW_TABLES.get().unwrap_or(&false)
}

#[inline]
pub fn vacuum_interval_secs() -> u64 {
    *VACUUM_INTERVAL_SECS.get().unwrap_or(&30)
}

#[inline]
pub fn vacuum_min_dead_bytes() -> u64 {
    *VACUUM_MIN_DEAD_BYTES.get().unwrap_or(&(8 * 1024 * 1024))
}

#[inline]
pub fn vacuum_min_dead_ratio() -> f64 {
    *VACUUM_MIN_DEAD_RATIO.get().unwrap_or(&0.20)
}

#[inline]
pub fn vacuum_drain_timeout_secs() -> u64 {
    *VACUUM_DRAIN_TIMEOUT_SECS.get().unwrap_or(&30)
}

pub mod core;

pub mod auth;
pub mod cache;
pub mod configuration;
pub mod instructions;
pub mod idle_trim;
pub mod memory_pool;
pub mod native_auth;
pub mod pg_params;
pub mod pgwire;
#[cfg(any(feature = "mysql_wire", feature = "mssql_wire"))]
pub(crate) mod sqlcompat;
#[cfg(feature = "mysql_wire")]
pub mod mysql;
#[cfg(feature = "mssql_wire")]
pub mod mssql;

/// Multi-primary replication between instances, over `rastcp`.
pub mod replication;
/// `/livez`, `/readyz`, `/metrics` for orchestrators (`--ops-listen`).
#[cfg(feature = "ops_http")]
pub mod ops_http;
/// Named start-up profiles (`--profile`), and their descriptions.
pub mod profiles;
pub mod handover;
/// The work of a stop done ahead of it, while the server still serves.
pub mod prepare;
/// `--update-running`: replaces a running server from the command line.
pub mod update_running;
pub mod shutdown;
pub mod simds;

#[cfg(test)]
mod ext_cov_tests;

#[cfg(test)]
mod synchronous_commit_tests {
    use super::*;

    #[test]
    fn the_boolean_spellings_are_accepted() {
        for on in ["on", "ON", "true", "yes", "1", "t", " on "] {
            assert_eq!(parse_synchronous_commit(on), Some(true), "{:?}", on);
        }
        for off in ["off", "OFF", "false", "no", "0", "f", "'off'"] {
            assert_eq!(parse_synchronous_commit(off), Some(false), "{:?}", off);
        }
    }

    /// PostgreSQL's replication levels all wait for the local log, so reading
    /// them as anything but `on` would be quietly weaker than what was asked
    /// for. They are about standbys, which this engine expresses through
    /// `REPLICATION SET mode`.
    #[test]
    fn the_replication_levels_read_as_on() {
        for level in ["local", "remote_write", "remote_apply"] {
            assert_eq!(parse_synchronous_commit(level), Some(true), "{}", level);
        }
    }

    #[test]
    fn nonsense_is_refused_rather_than_guessed() {
        for bad in ["maybe", "", "onn", "2"] {
            assert_eq!(parse_synchronous_commit(bad), None, "{:?}", bad);
        }
    }

    /// The delay is the bound on what an asynchronous commit can lose, so a
    /// zero would mean the writer spins instead of meaning "never wait".
    #[test]
    fn the_writer_delay_is_never_zero() {
        let restore = wal_writer_delay_ms();
        set_wal_writer_delay_ms(0);
        assert_eq!(wal_writer_delay_ms(), 1);
        set_wal_writer_delay_ms(restore);
    }
}
