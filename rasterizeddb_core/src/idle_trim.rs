//! Hands freed heap back to the kernel once the server goes quiet.
//!
//! glibc keeps what a thread frees in that thread's arena, and an arena only
//! shrinks from its top, so after a heavy statement the process holds its
//! high-water mark: measured on a live server, 0.6 GB before a run of large
//! scans and aggregates and 8 GB idle after it, until the next restart.
//! `malloc_trim(0)` returns every arena's free pages, but it walks the heap
//! and takes each arena's lock, so it runs only when no statement has run
//! for a whole tick ([`TICK`]) and only once per burst of work: an idle
//! server is not trimmed again and again, and a busy one never is.
//!
//! The trim runs on a blocking thread, and that reaches glibc's arenas but
//! not the memory pool's: mimalloc frees a worker's pages only on that
//! worker. A block freed by another thread waits on its page until the owner
//! allocates or collects again, and an emptied page is purged only by its
//! owner's later activity, so `mi_collect` from the trimming thread left
//! every worker's freed pages resident. The pool's resident size then rose
//! about 1 MB a pass of the same 150 statements (protocheck's wire fuzzer;
//! smaps per mapping), in every glibc setting tried, while the glibc arenas
//! stayed flat. So each trim also raises an epoch, and a tokio worker that
//! parks with an epoch it has not seen empties its pool free lists and
//! collects its own mimalloc heap ([`on_worker_park`]: one atomic load per
//! park otherwise). A few no-op tasks wake the parked workers to do it now,
//! not at the end of the next burst.
//!
//! And `malloc_trim` hands back a thread arena's free chunks but never its
//! free top, which glibc keeps up to the trim threshold: 4 MiB while the
//! server works (`bound_allocator`), in each of up to 8 arenas a core. In
//! glibc's own accounting (`mallinfo2`, `malloc_info`) that was most of the
//! idle growth: 16 arenas after one pass, three holding 2.6 to 4.1 MiB of
//! free top each, and more of them full with each pass. glibc trims an
//! arena's top when a chunk of 64 KiB or more is freed in it, against the
//! threshold of that moment. So a quiet server lowers the threshold to
//! [`IDLE_TRIM_THRESHOLD`], each worker frees one such chunk in its own arena
//! when it collects, and so does each runtime thread that exits while it is
//! low (a blocking thread retires after ten idle seconds, and its arena
//! waits for the next thread with its top as it was). The first statement
//! after the quiet spell puts the working threshold back (one atomic load per
//! statement otherwise), so work pays nothing for it.
//!
//! `RDB_IDLE_TRIM=0` turns it off, every part.

use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::time::Duration;

/// Statements running now.
static RUNNING: AtomicUsize = AtomicUsize::new(0);
/// Statements finished since the process began.
static FINISHED: AtomicU64 = AtomicU64::new(0);
/// Trims done, for tests and introspection.
static TRIMS: AtomicU64 = AtomicU64::new(0);
/// Whether the runtime is the server's own (`server_runtime`): only then are
/// its workers held to spread the collection and glibc's threshold lowered.
/// An embedding host's runtime and allocator are the host's, and the engine
/// being quiet says nothing about the host.
static OWN_RUNTIME: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);

/// Called by the server, whose runtime and allocator settings are its own.
pub fn server_runtime() {
    OWN_RUNTIME.store(true, Ordering::Relaxed);
}

/// Raised by each trim, for the workers to collect their own heaps; 0 while
/// the trimmer is off.
static EPOCH: AtomicU64 = AtomicU64::new(0);

thread_local! {
    /// The last [`EPOCH`] this thread collected for.
    static SEEN_EPOCH: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

/// For tokio's `on_thread_park`: the first park after a trim empties this
/// worker's pool free lists and collects its own mimalloc heap, which no
/// other thread can.
#[inline]
pub fn on_worker_park() {
    collect_on_this_thread();
}

/// Collects what this thread holds, once per trim; whether it did now.
fn collect_on_this_thread() -> bool {
    let epoch = EPOCH.load(Ordering::Relaxed);
    if epoch == 0 {
        return false;
    }
    SEEN_EPOCH
        .try_with(|seen| {
            if seen.get() == epoch {
                return false;
            }
            seen.set(epoch);
            crate::memory_pool::flush_thread_free_lists();
            crate::release_freed_memory_of_this_thread();
            glibc::trim_this_arena();
            true
        })
        .unwrap_or(false)
}

/// How often the trimmer looks. A trim follows between one and two ticks
/// after the last statement ends.
pub const TICK: Duration = Duration::from_secs(5);

/// Held for the length of one statement. See [`statement`].
pub struct Running(());

impl Drop for Running {
    fn drop(&mut self) {
        RUNNING.fetch_sub(1, Ordering::AcqRel);
        FINISHED.fetch_add(1, Ordering::AcqRel);
    }
}

/// Marks a statement as running until the guard is dropped.
pub fn statement() -> Running {
    RUNNING.fetch_add(1, Ordering::AcqRel);
    glibc::restore();
    Running(())
}

/// A statement answered start to end on its caller's thread, in a
/// microsecond or two (`core::rql::express`): [`statement`] for it. Being
/// counted in and out of [`RUNNING`] and into [`FINISHED`] is three writes
/// to a line every thread writes, a good part of what such a statement
/// costs; so a thread counts one in every [`EXPRESS_EVERY`] as finished,
/// the first included, and none as running: each is over before a trim
/// could look. A thread that answers fewer than that between two ticks is
/// quiet as far as the trimmer is concerned, which is right.
#[inline]
pub fn express_statement() {
    thread_local! {
        static SINCE: std::cell::Cell<u32> = const { std::cell::Cell::new(0) };
    }
    let noted = SINCE
        .try_with(|since| {
            let n = since.get();
            since.set(if n + 1 >= EXPRESS_EVERY { 0 } else { n + 1 });
            n == 0
        })
        .unwrap_or(true);
    if noted {
        FINISHED.fetch_add(1, Ordering::AcqRel);
    }
    glibc::restore();
}

/// See [`express_statement`].
const EXPRESS_EVERY: u32 = 64;

/// Called by a columnar statement. Its workers fill and free buffers of
/// many megabytes each, and at the working threshold (4 MiB) every one is
/// handed back to the kernel and faulted in again by the next statement:
/// TPC-H Q13 at scale 1 spent 133 ms of its 371 ms of processor time so, and
/// 7 ms with 32 MiB kept. So the threshold is [`COLUMNAR_TRIM_THRESHOLD`]
/// from the first such statement until the server is next quiet.
/// `RDB_COLUMNAR_KEEP_MEMORY=0` leaves it alone.
pub fn columnar_statement() {
    static ON: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    if *ON.get_or_init(|| std::env::var_os("RDB_COLUMNAR_KEEP_MEMORY").is_none_or(|v| v != "0")) {
        glibc::raise();
    }
}

/// What each arena may keep while columnar statements run.
pub const COLUMNAR_TRIM_THRESHOLD: i32 = 32 * 1024 * 1024;

/// The trim threshold while the server is quiet: glibc's own default.
pub const IDLE_TRIM_THRESHOLD: i32 = 128 * 1024;

#[cfg(all(target_os = "linux", target_env = "gnu"))]
mod glibc {
    use std::sync::atomic::{AtomicBool, Ordering};

    /// Whether the threshold is lowered now.
    static LOWERED: AtomicBool = AtomicBool::new(false);
    /// Whether a columnar statement raised it since the last quiet spell.
    static RAISED: AtomicBool = AtomicBool::new(false);

    /// See [`super::columnar_statement`].
    pub(super) fn raise() {
        if !RAISED.load(Ordering::Relaxed)
            && crate::ALLOCATOR_BOUND.load(Ordering::Relaxed)
            && super::OWN_RUNTIME.load(Ordering::Relaxed)
            && !RAISED.swap(true, Ordering::AcqRel)
        {
            // SAFETY: mallopt only reads its integer arguments.
            unsafe { libc::mallopt(libc::M_TRIM_THRESHOLD, super::COLUMNAR_TRIM_THRESHOLD) };
        }
    }

    /// Lowers the trim threshold for a quiet spell, when `bound_allocator`
    /// set it (left alone when the operator chose glibc's settings).
    pub(super) fn lower() {
        if crate::ALLOCATOR_BOUND.load(Ordering::Relaxed)
            && super::OWN_RUNTIME.load(Ordering::Relaxed)
            && !LOWERED.swap(true, Ordering::AcqRel)
        {
            RAISED.store(false, Ordering::Release);
            // SAFETY: mallopt only reads its integer arguments.
            unsafe { libc::mallopt(libc::M_TRIM_THRESHOLD, super::IDLE_TRIM_THRESHOLD) };
        }
    }

    /// Puts the working threshold back, once per quiet spell.
    #[inline]
    pub(super) fn restore() {
        if LOWERED.load(Ordering::Relaxed) && LOWERED.swap(false, Ordering::AcqRel) {
            // SAFETY: as in `lower`.
            unsafe { libc::mallopt(libc::M_TRIM_THRESHOLD, crate::BOUND_TRIM_THRESHOLD) };
        }
    }

    /// Frees a 256 KiB chunk in the calling thread's arena, past the 64 KiB
    /// at which glibc trims that arena's free top against the threshold.
    /// Only while it is lowered: otherwise it would trim nothing.
    pub(super) fn trim_this_arena() {
        if !LOWERED.load(Ordering::Relaxed) {
            return;
        }
        // SAFETY: a block from malloc, written once and freed once.
        unsafe {
            let p = libc::malloc(256 * 1024);
            if !p.is_null() {
                std::ptr::write_volatile(p as *mut u8, 0);
                libc::free(p);
            }
        }
    }
}

#[cfg(not(all(target_os = "linux", target_env = "gnu")))]
mod glibc {
    pub(super) fn lower() {}
    pub(super) fn raise() {}
    #[inline]
    pub(super) fn restore() {}
    pub(super) fn trim_this_arena() {}
}

/// For tokio's `on_thread_stop`: a thread leaving while the server is quiet
/// trims its arena's top first, as nothing else will until another thread
/// takes the arena up.
pub fn on_thread_stop() {
    if EPOCH.load(Ordering::Relaxed) != 0 {
        glibc::trim_this_arena();
    }
}

pub fn trims() -> u64 {
    TRIMS.load(Ordering::Relaxed)
}

/// What the trimmer remembers between ticks.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct Seen {
    /// `FINISHED` at the previous tick.
    pub finished: u64,
    /// `FINISHED` when the last trim ran.
    pub trimmed_at: u64,
}

/// Whether to trim now: nothing running, nothing finished since the previous
/// tick (a whole tick of quiet), and something finished since the last trim.
pub fn due(running: usize, finished: u64, seen: Seen) -> bool {
    running == 0 && finished == seen.finished && finished != seen.trimmed_at
}

/// Starts the trimmer on the current runtime. Does nothing off glibc or with
/// `RDB_IDLE_TRIM=0`.
pub fn spawn() {
    if !cfg!(all(target_os = "linux", target_env = "gnu")) {
        return;
    }
    if std::env::var_os("RDB_IDLE_TRIM").is_some_and(|v| v == "0") {
        return;
    }
    let workers = tokio::runtime::Handle::current().metrics().num_workers();
    tokio::spawn(async move {
        let mut seen = Seen::default();
        let mut tick = tokio::time::interval(TICK);
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            tick.tick().await;
            let finished = FINISHED.load(Ordering::Acquire);
            let running = RUNNING.load(Ordering::Acquire);
            if due(running, finished, seen) {
                let started = std::time::Instant::now();
                glibc::lower();
                let _ = tokio::task::spawn_blocking(|| {
                    crate::release_freed_memory();
                    glibc::trim_this_arena();
                })
                .await;
                TRIMS.fetch_add(1, Ordering::Relaxed);
                // The workers' own heaps. Each collects on its next park;
                // these tasks reach the parked ones now. A task landing on a
                // worker that has already collected holds that worker a few
                // milliseconds, so the rest go to the others: woken by plain
                // no-op tasks, only one or two of 16 workers collected, and
                // the other arenas kept their 4 MiB tops.
                EPOCH.fetch_add(1, Ordering::Relaxed);
                #[cfg(feature = "columnar")]
                crate::core::columnar::exec::quiet();
                for _ in 0..workers * 2 {
                    tokio::spawn(async {
                        if !collect_on_this_thread() && OWN_RUNTIME.load(Ordering::Relaxed) {
                            std::thread::sleep(Duration::from_millis(5));
                        }
                    });
                }
                log::debug!("idle: returned freed heap to the kernel in {:?}", started.elapsed());
                seen.trimmed_at = finished;
            }
            seen.finished = finished;
        }
    });
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_trim_waits_for_a_quiet_tick_and_happens_once_per_burst() {
        let fresh = Seen::default();
        // Nothing has ever run: nothing to give back.
        assert!(!due(0, 0, fresh));
        // Work finished during the last tick: wait for a quiet one.
        assert!(!due(0, 5, fresh));
        // A whole tick with no statement finishing and none running: trim.
        let quiet = Seen { finished: 5, trimmed_at: 0 };
        assert!(due(0, 5, quiet));
        // Already trimmed after that burst: not again while idle.
        let trimmed = Seen { finished: 5, trimmed_at: 5 };
        assert!(!due(0, 5, trimmed));
        // A long statement still running is not quiet, whatever the count says.
        assert!(!due(1, 5, quiet));
    }

    #[test]
    fn the_guard_counts_a_statement_while_it_runs() {
        let before = FINISHED.load(Ordering::Acquire);
        let guard = statement();
        assert!(RUNNING.load(Ordering::Acquire) >= 1);
        drop(guard);
        assert!(FINISHED.load(Ordering::Acquire) > before);
    }
}
