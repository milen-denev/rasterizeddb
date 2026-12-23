//! The memory guard (`--memory-limit`): a statement is ended with `53200
//! out_of_memory` before the kernel ends the server.
//!
//! A join has its own budget; a large aggregate, sort or result does not, and
//! one such statement can take the process to the out-of-memory killer. That
//! ends every session, and on a primary it is a failover and a log replay.
//! Ending the statement that is growing costs its one client.
//!
//! Which statement grows is estimated, not measured (an exact count would be
//! an atomic on every allocation): statements charge what their scans,
//! groups and results hold at coarse points (`cancel::StatementCancel::charge`).
//! The guard reads the process's resident size every 100 ms, without the pages
//! of files mapped into it (the system takes those back by itself, and a few
//! reads of large rows were ended for them while the server held half of its
//! limit), and, above the
//! limit, ends the client statement that charged the most, or the one that
//! has run longest when none charged anything. Still above the
//! limit a second later, it ends every running client statement. Internal
//! work (replication and Raft apply, vacuum, checkpoints) is never chosen.
//! Before judging again it asks the allocator to hand freed pages back, so
//! the memory an ended statement let go of counts as gone.
//!
//! Two things keep it ahead of a statement that grows fast. Freed memory is
//! handed back to the system whenever the resident size passes half the
//! limit (at most every TRIM_EVERY), since glibc otherwise keeps up to its
//! trim threshold (a gigabyte here, see `tune_allocator`) of freed pages,
//! which on a small machine is most of the room the next statement has. And
//! when the size is still climbing by ESCALATE_GROWTH after a statement was
//! ended, the rest are ended at the next look rather than after GRACE: on a
//! 2 GB machine three wide statements went from the limit to the kernel's
//! killer in under a second.
//!
//! Before ending any statement it drops what the server holds only to be
//! faster (the query cache) and hands the pages back: that costs cache
//! misses, not a client's statement. The worker processes of JavaScript
//! functions (`core::js`) count as the server's memory, and those that answer
//! nothing are ended at the same point. Over the limit with no statement
//! running, it is the only thing the guard can do; on a 2 GB shard the
//! server sat at its limit at rest and the kernel's killer ended it while
//! the guard had nothing to end.
//!
//! Off unless set; one thread reading `/proc/self/statm` (the working set on
//! Windows) ten times a second when on. On Linux and Windows only:
//! elsewhere the flag is accepted, a warning says the guard does not run,
//! and nothing else happens.

use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

/// The message a statement ended by the guard fails with.
pub const CANCELLED: &str = "out of memory: the server passed its memory limit (--memory-limit) and ended this \
                             statement to stay up; narrow it, or raise the limit";

static LIMIT: AtomicU64 = AtomicU64::new(0);
static RSS: AtomicU64 = AtomicU64::new(0);
static CANCELS: AtomicU64 = AtomicU64::new(0);
/// Whether the guard drops the caches before ending a statement
/// (`--memory-guard-drop-caches`, default on).
static DROP_CACHES: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(true);

/// `--memory-guard-drop-caches`: `false` leaves the caches alone, so past the
/// limit a statement is ended at once, as before the caches were dropped.
pub fn set_drop_caches(on: bool) {
    DROP_CACHES.store(on, Ordering::Relaxed);
}

/// How often the resident size is read.
const SAMPLE: Duration = Duration::from_millis(100);
/// How long one ended statement is given to free its memory before the
/// guard ends the rest.
const GRACE: Duration = Duration::from_secs(1);
/// How long the guard waits when it found nothing to end.
const IDLE_BACKOFF: Duration = Duration::from_secs(9);
/// How often, at most, freed memory is handed back while the resident size is
/// over half the limit; once a hand-back frees little, TRIM_IDLE instead.
const TRIM_EVERY: Duration = Duration::from_secs(2);
const TRIM_IDLE: Duration = Duration::from_secs(30);
/// What a hand-back must free to be worth repeating at TRIM_EVERY.
const TRIM_WORTH: u64 = 32 << 20;
/// Growth since a statement was ended, as a share of the limit, past which
/// the rest are ended at once instead of after GRACE.
const ESCALATE_GROWTH: u64 = 20;

/// The share of the limit, in tenths, past which [`near_limit`] says so.
const NEAR_TENTHS: u64 = 9;

/// Whether `need` more bytes would leave the server within a tenth of its
/// limit or past it, by the size the guard last read. For memory that no
/// statement holds and the guard cannot take back (the key/value stores): it
/// must stop growing before the guard starts to end statements for it.
/// Never without a guard.
pub fn near_limit(need: usize) -> bool {
    near(LIMIT.load(Ordering::Relaxed), RSS.load(Ordering::Relaxed), need as u64)
}

fn near(limit: u64, resident: u64, need: u64) -> bool {
    limit != 0 && resident.saturating_add(need) > limit / 10 * NEAR_TENTHS
}

/// Starts the guard at `limit` bytes; 0 does nothing.
pub fn start(limit: u64) {
    if limit == 0 {
        return;
    }
    if held_bytes().is_none() {
        log::warn!("--memory-limit: this server's resident memory cannot be read on this system, so the memory guard does not run");
        return;
    }
    if LIMIT.swap(limit, Ordering::Relaxed) != 0 {
        return;
    }
    let _ = std::thread::Builder::new().name("rdb-memory-guard".into()).spawn(move || {
        // When the guard last ended a statement, and how far it then went.
        let mut acted: Option<(Instant, Step)> = None;
        // The resident size when the guard last ended statements.
        let mut acted_at_rss = 0u64;
        // When freed memory may next be handed back.
        let mut trim_after = Instant::now();
        loop {
            std::thread::sleep(SAMPLE);
            let Some(mut rss) = held_bytes() else { continue };
            if rss > limit / 2 && Instant::now() >= trim_after {
                crate::release_freed_memory();
                let after = held_bytes().unwrap_or(rss);
                let freed = rss.saturating_sub(after);
                trim_after = Instant::now() + if freed >= TRIM_WORTH { TRIM_EVERY } else { TRIM_IDLE };
                rss = after;
            }
            if rss > limit && DROP_CACHES.load(Ordering::Relaxed) {
                let idle = crate::core::js::drop_idle();
                if idle > 0 {
                    let after = held_bytes().unwrap_or(rss);
                    log::warn!(
                        "resident memory {} is over the limit {} (--memory-limit): ended {idle} idle JavaScript worker processes; now {}",
                        human(rss),
                        human(limit),
                        human(after)
                    );
                    rss = after;
                }
            }
            if rss > limit && DROP_CACHES.load(Ordering::Relaxed) {
                let cached = crate::cache::query_cache::cached_bytes();
                if let Some(after) = shed(rss, cached, crate::cache::query_cache::clear, held_bytes) {
                    log::warn!(
                        "resident memory {} is over the limit {} (--memory-limit): dropped the query cache ({}); now {}",
                        human(rss),
                        human(limit),
                        human(cached),
                        human(after)
                    );
                    rss = after;
                }
            }
            RSS.store(rss, Ordering::Relaxed);
            if rss <= limit {
                if acted.take().is_some() {
                    log::warn!("resident memory {} is under the limit {} again", human(rss), human(limit));
                }
                continue;
            }
            let now = Instant::now();
            let shared = crate::core::policy_hooks::installed();
            let step = match acted {
                None => Step::One,
                // Still climbing well past where a statement was ended: the
                // ended one has not stopped, or others grow with it. Also
                // while the guard waits because it found nothing to end: a
                // statement that began since is what grows.
                Some((_, last)) if rss >= acted_at_rss.saturating_add(limit / ESCALATE_GROWTH) => last.next(shared),
                Some((at, _)) if now.duration_since(at) < GRACE => continue,
                Some((_, last)) => {
                    // What the ended statements freed, handed back before
                    // the size is judged again.
                    crate::release_freed_memory();
                    match held_bytes() {
                        Some(rss) if rss <= limit => {
                            RSS.store(rss, Ordering::Relaxed);
                            acted = None;
                            log::warn!("resident memory {} is under the limit {} again", human(rss), human(limit));
                            continue;
                        }
                        _ => last.next(shared),
                    }
                }
            };
            let everyone = step == Step::Everyone;
            let ended = end_statements(step, shared);
            acted_at_rss = rss;
            if ended > 0 {
                CANCELS.fetch_add(ended as u64, Ordering::Relaxed);
                log::error!(
                    "resident memory {} is over the limit {} (--memory-limit): ended {}",
                    human(rss),
                    human(limit),
                    match step {
                        Step::Everyone => format!("all {ended} running statements"),
                        Step::Database => format!("all {ended} running statements of the database holding the most memory"),
                        Step::One => "the statement holding the most memory".into(),
                    }
                );
            }
            // Over the limit with no client statement to end (the caches, a
            // limit under what the server holds at rest): looked at again in
            // ten seconds rather than trimmed every second.
            let next = if ended == 0 && everyone {
                log::warn!(
                    "resident memory {} is over the limit {} (--memory-limit) with no client statement running; \
                     the limit may be below what this server holds at rest",
                    human(rss),
                    human(limit)
                );
                now + IDLE_BACKOFF
            } else {
                now
            };
            acted = Some((next, step));
        }
    });
}

/// Drops the caches (`drop`) when they hold anything (`cached` bytes) and
/// hands the freed pages back; the resident size after, or `None` when there
/// was nothing to drop.
fn shed(rss: u64, cached: u64, drop: impl FnOnce(), measure: impl FnOnce() -> Option<u64>) -> Option<u64> {
    if cached == 0 {
        return None;
    }
    drop();
    crate::release_freed_memory();
    Some(measure().unwrap_or(rss))
}

/// How far the guard goes to get under its limit. Where customers share the
/// server, the one whose statements hold the most pays for it first, with
/// one statement and then with all of its own; the others' are ended only
/// when that was not enough.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Step {
    One,
    Database,
    Everyone,
}

impl Step {
    fn next(self, shared: bool) -> Step {
        match self {
            Step::One if shared => Step::Database,
            _ => Step::Everyone,
        }
    }
}

type Statement = std::sync::Arc<crate::core::cancel::StatementCancel>;

/// Ends the client statement holding the most memory (the oldest when none
/// charged any), or those of `step`; how many. A connection still sending a
/// large command (`core::receive`) counts as a statement that holds it.
fn end_statements(step: Step, shared: bool) -> usize {
    use crate::core::{cancel, receive};
    if step == Step::Everyone {
        return end_among(cancel::running_statements(), true) + receive::close(None, true);
    }
    if !shared {
        let ended = end_among(cancel::running_statements(), false);
        return if ended == 0 { receive::close(None, false) } else { ended };
    }
    let running = cancel::running_by_database();
    let buffers = receive::by_database();
    let Some(database) = largest_database(&running, &buffers) else { return 0 };
    let mine: Vec<Statement> = running.into_iter().filter(|(d, _)| *d == database).map(|(_, s)| s).collect();
    if step == Step::Database {
        return end_among(mine, true) + receive::close(Some(&database), true);
    }
    let most = mine.iter().filter(|s| s.tripped().is_none()).map(|s| s.holding()).max();
    if most.is_none_or(|m| receive::largest(Some(&database)) > m) {
        let closed = receive::close(Some(&database), false);
        if closed > 0 {
            return closed;
        }
    }
    end_among(mine, false)
}

/// The database whose statements and buffers hold the most, an ended
/// statement that has not stopped yet included; that of the oldest statement
/// when nothing is counted.
fn largest_database(
    running: &[(String, Statement)],
    buffers: &std::collections::HashMap<String, u64>,
) -> Option<String> {
    let mut totals = buffers.clone();
    for (database, statement) in running {
        *totals.entry(database.clone()).or_insert(0) += statement.holding();
    }
    match totals.into_iter().max_by_key(|(_, bytes)| *bytes) {
        Some((database, bytes)) if bytes > 0 => Some(database),
        _ => running.iter().min_by_key(|(_, s)| s.started()).map(|(d, _)| d.clone()),
    }
}

fn end_among(mut running: Vec<Statement>, everyone: bool) -> usize {
    use crate::core::cancel::CancelReason;
    running.retain(|s| s.tripped().is_none());
    if everyone {
        for s in &running {
            s.flag(CancelReason::OutOfMemory);
        }
        return running.len();
    }
    // The statement holding the most, by what it charged
    // (`StatementCancel::charge`) and was given for a large text; the oldest
    // when none holds anything so counted.
    let chosen = match running.iter().max_by_key(|s| s.holding()) {
        Some(most) if most.holding() > 0 => Some(most),
        _ => running.iter().min_by_key(|s| s.started()),
    };
    match chosen {
        Some(s) => {
            s.flag(CancelReason::OutOfMemory);
            1
        }
        None => 0,
    }
}

/// `(limit, resident, statements ended)` for `/metrics`; `None` when off.
pub fn stats() -> Option<(u64, u64, u64)> {
    let limit = LIMIT.load(Ordering::Relaxed);
    (limit > 0).then(|| (limit, RSS.load(Ordering::Relaxed), CANCELS.load(Ordering::Relaxed)))
}

/// `8GiB`, `512MB`, a byte count, or `N%` of the memory this process may
/// use (its cgroup's limit when it has one, else the machine's).
pub fn parse_limit(text: &str) -> Option<u64> {
    let t = text.trim();
    if let Some(percent) = t.strip_suffix('%') {
        let p: f64 = percent.trim().parse().ok()?;
        if !(p > 0.0 && p <= 100.0) {
            return None;
        }
        return Some((available_memory()? as f64 * p / 100.0) as u64);
    }
    crate::core::write_floor::parse_size(t)
}

/// The memory this process may use: the physical memory.
#[cfg(windows)]
pub(crate) fn available_memory() -> Option<u64> {
    #[repr(C)]
    struct MemoryStatusEx {
        length: u32,
        memory_load: u32,
        total_phys: u64,
        avail_phys: u64,
        total_page_file: u64,
        avail_page_file: u64,
        total_virtual: u64,
        avail_virtual: u64,
        avail_extended_virtual: u64,
    }
    // kernel32 is linked into every Windows binary.
    unsafe extern "system" {
        fn GlobalMemoryStatusEx(status: *mut MemoryStatusEx) -> i32;
    }
    // SAFETY: the struct is plain integers, its length set as the call asks.
    let mut status: MemoryStatusEx = unsafe { std::mem::zeroed() };
    status.length = std::mem::size_of::<MemoryStatusEx>() as u32;
    (unsafe { GlobalMemoryStatusEx(&mut status) } != 0 && status.total_phys > 0).then_some(status.total_phys)
}

/// The memory this process may use: the cgroup v2 limit, else `MemTotal`.
#[cfg(not(windows))]
pub(crate) fn available_memory() -> Option<u64> {
    let total = std::fs::read_to_string("/proc/meminfo")
        .ok()?
        .lines()
        .find_map(|l| l.strip_prefix("MemTotal:"))
        .and_then(|v| v.trim().trim_end_matches("kB").trim().parse::<u64>().ok())
        .map(|kb| kb * 1024)?;
    let cgroup = std::fs::read_to_string("/proc/self/cgroup")
        .ok()
        .and_then(|s| s.lines().find_map(|l| l.strip_prefix("0::")).map(str::to_string))
        .and_then(|path| std::fs::read_to_string(format!("/sys/fs/cgroup{}/memory.max", path.trim())).ok())
        .and_then(|v| v.trim().parse::<u64>().ok());
    Some(cgroup.map_or(total, |c| c.min(total)))
}

/// The limit the guard was started with, 0 when it is off.
pub(crate) fn limit() -> u64 {
    LIMIT.load(Ordering::Relaxed)
}

/// What the server holds: this process ([`own_bytes`]) and the worker
/// processes of JavaScript functions, which came to be for its statements.
pub(crate) fn held_bytes() -> Option<u64> {
    own_bytes().map(|own| own.saturating_add(crate::core::js::resident_bytes()))
}

/// What the process holds of its own: the resident size without the pages of
/// files, which the system takes back by itself.
#[cfg(target_os = "linux")]
fn own_bytes() -> Option<u64> {
    let statm = std::fs::read_to_string("/proc/self/statm").ok()?;
    let mut fields = statm.split_whitespace().skip(1).map(|f| f.parse::<u64>());
    let (resident, shared) = (fields.next()?.ok()?, fields.next()?.ok()?);
    // SAFETY: sysconf reads a constant.
    let page = unsafe { libc::sysconf(libc::_SC_PAGESIZE) };
    Some(resident.saturating_sub(shared) * if page > 0 { page as u64 } else { 4096 })
}

#[cfg(not(target_os = "linux"))]
fn own_bytes() -> Option<u64> {
    resident_bytes()
}

#[cfg(all(test, target_os = "linux"))]
fn resident_bytes() -> Option<u64> {
    let statm = std::fs::read_to_string("/proc/self/statm").ok()?;
    let pages: u64 = statm.split_whitespace().nth(1)?.parse().ok()?;
    // SAFETY: sysconf reads a constant.
    let page = unsafe { libc::sysconf(libc::_SC_PAGESIZE) };
    Some(pages * if page > 0 { page as u64 } else { 4096 })
}

#[cfg(windows)]
fn resident_bytes() -> Option<u64> {
    #[repr(C)]
    struct ProcessMemoryCounters {
        cb: u32,
        page_fault_count: u32,
        peak_working_set_size: usize,
        working_set_size: usize,
        quota_peak_paged_pool_usage: usize,
        quota_paged_pool_usage: usize,
        quota_peak_non_paged_pool_usage: usize,
        quota_non_paged_pool_usage: usize,
        pagefile_usage: usize,
        peak_pagefile_usage: usize,
    }
    // kernel32 is linked into every Windows binary.
    unsafe extern "system" {
        fn GetCurrentProcess() -> *mut core::ffi::c_void;
        fn K32GetProcessMemoryInfo(process: *mut core::ffi::c_void, counters: *mut ProcessMemoryCounters, cb: u32) -> i32;
    }
    let cb = std::mem::size_of::<ProcessMemoryCounters>() as u32;
    // SAFETY: the struct is plain integers, sized by `cb`; the handle is the
    // current process's pseudo-handle, which needs no closing.
    let mut counters: ProcessMemoryCounters = unsafe { std::mem::zeroed() };
    counters.cb = cb;
    let ok = unsafe { K32GetProcessMemoryInfo(GetCurrentProcess(), &mut counters, cb) };
    (ok != 0).then_some(counters.working_set_size as u64)
}

#[cfg(not(any(target_os = "linux", windows)))]
fn resident_bytes() -> Option<u64> {
    None
}

fn human(bytes: u64) -> String {
    format!("{:.1} GiB", bytes as f64 / (1u64 << 30) as f64)
}

#[cfg(test)]
mod tests {
    #[test]
    fn near_the_limit_is_within_a_tenth_of_it() {
        assert!(!super::near(0, u64::MAX, 1), "no guard");
        assert!(!super::near(1000, 800, 100));
        assert!(super::near(1000, 800, 101));
        assert!(super::near(1000, 1200, 0));
        assert!(super::near(1000, 10, u64::MAX));
    }

    #[test]
    fn caches_are_dropped_before_a_statement_is_ended() {
        let mut dropped = false;
        assert_eq!(super::shed(900, 0, || dropped = true, || Some(1)), None, "nothing cached: nothing to drop");
        assert!(!dropped);
        assert_eq!(super::shed(900, 300, || dropped = true, || Some(600)), Some(600));
        assert!(dropped);
        let mut again = false;
        assert_eq!(super::shed(900, 300, || again = true, || None), Some(900), "unmeasured: the size before");
        assert!(again);
    }

    use super::*;
    use crate::core::cancel::{CancelReason, StatementCancel};
    use std::sync::Arc;

    #[test]
    fn limits_parse() {
        assert_eq!(parse_limit("2GiB"), Some(2 << 30));
        assert_eq!(parse_limit("0"), Some(0));
        assert_eq!(parse_limit("lots"), None);
        assert_eq!(parse_limit("0%"), None);
        assert_eq!(parse_limit("101%"), None);
        #[cfg(target_os = "linux")]
        {
            let half = parse_limit("50%").expect("meminfo");
            let all = parse_limit("100%").expect("meminfo");
            assert!(half > 0 && half <= all, "{half} {all}");
            assert!(resident_bytes().is_some_and(|r| r > 0));
        }
        #[cfg(windows)]
        {
            assert!(resident_bytes().is_some_and(|r| r > 0));
            assert!(parse_limit("90%").is_some_and(|l| l > 0));
        }
    }

    /// The statement that charged the most is ended first, whatever its age.
    #[test]
    fn the_statement_holding_the_most_is_ended_first() {
        let old = Arc::new(StatementCancel::new(None));
        std::thread::sleep(Duration::from_millis(5));
        let big = Arc::new(StatementCancel::new(None));
        big.charge(64 << 20);
        old.charge(1 << 20);
        assert_eq!(end_among(vec![old.clone(), big.clone()], false), 1);
        assert_eq!(big.tripped(), Some(CancelReason::OutOfMemory));
        assert_eq!(old.tripped(), None);
    }

    /// The database is chosen by what all of its statements hold, so one
    /// customer's hundred middling statements go before another's single
    /// larger one; and everybody's only after all of that database's.
    #[test]
    fn the_database_holding_the_most_is_chosen_by_its_total() {
        let many: Vec<_> = (0..4).map(|_| Arc::new(StatementCancel::new(None))).collect();
        many.iter().for_each(|s| s.charge(10 << 20));
        let single = Arc::new(StatementCancel::new(None));
        single.charge(30 << 20);
        let mut running: Vec<(String, Statement)> = many.iter().map(|s| ("many".to_string(), s.clone())).collect();
        running.push(("single".to_string(), single.clone()));
        let none = std::collections::HashMap::new();
        assert_eq!(largest_database(&running, &none).as_deref(), Some("many"));
        // One already told to stop, and still holding, keeps its database first.
        many[0].flag(CancelReason::OutOfMemory);
        assert_eq!(largest_database(&running, &none).as_deref(), Some("many"));
        // What a connection is sending counts too.
        let sending = std::collections::HashMap::from([("single".to_string(), 20 << 20)]);
        assert_eq!(largest_database(&running, &sending).as_deref(), Some("single"));
        // Nothing counted: the oldest statement's.
        let old = Arc::new(StatementCancel::new(None));
        std::thread::sleep(Duration::from_millis(5));
        let young = Arc::new(StatementCancel::new(None));
        let bare = vec![("young".to_string(), young), ("old".to_string(), old)];
        assert_eq!(largest_database(&bare, &none).as_deref(), Some("old"));
        assert_eq!(largest_database(&[], &none), None);

        assert_eq!(Step::One.next(true), Step::Database);
        assert_eq!(Step::Database.next(true), Step::Everyone);
        assert_eq!(Step::One.next(false), Step::Everyone, "without customers, as before");
    }

    /// One reading a large text holds what it was given for that.
    #[test]
    fn a_statement_reading_a_large_text_is_ended_before_small_ones() {
        let small = Arc::new(StatementCancel::new(None));
        small.charge(1 << 20);
        let large = Arc::new(StatementCancel::new(None).with_reserved(1 << 30));
        assert_eq!(end_among(vec![small.clone(), large.clone()], false), 1);
        assert_eq!(large.tripped(), Some(CancelReason::OutOfMemory));
        assert_eq!(small.tripped(), None);
    }

    /// The oldest running statement is the one ended (none charged), then
    /// everyone; the error is 53200's words.
    #[test]
    fn the_oldest_statement_is_ended_first() {
        // Chosen among these two only: the process-wide list holds other
        // tests' statements, which must not be ended.
        let old = Arc::new(StatementCancel::new(None));
        std::thread::sleep(Duration::from_millis(5));
        let young = Arc::new(StatementCancel::new(None));
        assert_eq!(end_among(vec![young.clone(), old.clone()], false), 1);
        assert_eq!(old.tripped(), Some(CancelReason::OutOfMemory));
        assert_eq!(young.tripped(), None, "only the oldest first");
        // An ended statement is not counted again.
        assert_eq!(end_among(vec![young.clone(), old.clone()], true), 1);
        assert_eq!(young.tripped(), Some(CancelReason::OutOfMemory));
        assert!(CancelReason::OutOfMemory.eval_error().as_str().starts_with("out of memory: the server passed its memory limit"));
        // A published statement is listed while it runs.
        let session = crate::core::cancel::register_session([7, 1, 1, 1]);
        let mine = Arc::new(StatementCancel::new(None));
        {
            let _published = session.session.publish(mine.clone());
            assert!(crate::core::cancel::running_statements().iter().any(|s| Arc::ptr_eq(s, &mine)));
        }
        assert!(!crate::core::cancel::running_statements().iter().any(|s| Arc::ptr_eq(s, &mine)));
    }
}
