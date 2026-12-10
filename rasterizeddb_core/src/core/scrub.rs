//! The background scrub (`--scrub-interval-hours`, `--scrub-rate-mb`): every
//! row of every table read back on a schedule, at a bounded rate, and
//! compared with its checksum where the table keeps one.
//!
//! A disk loses data silently and in clusters. In 1.53 million drives over 41
//! months, checksum mismatches came in bursts close in space and time, and a
//! sector that can no longer be read is found only when something reads it
//! (Bairavasundaram et al., "An Analysis of Data Corruption in the Storage
//! Stack", FAST '08). A row nobody queries for a year is exactly the one
//! whose loss is found too late: after the backups that still held it have
//! expired. The scrub reads it while there is time to restore it.
//!
//! What it reads: every visible row of every table and partition (not a
//! statement's scratch relations), whole. A table with `--data-checksums`
//! has each row compared with its CRC (`row_checksums`); one without is
//! still read, so an unreadable sector is reported. Reads only: it repairs
//! nothing, and takes the same `AccessShare` lock a `SELECT` does.
//!
//! What it costs: disk bandwidth (`--scrub-rate-mb`, default 32 MiB/s) and
//! the CPU of one CRC per row, for as long as a pass takes. Off (0) unless
//! set; the mission-critical profile sets a daily pass.
//!
//! Findings: an ERROR in the log per damaged row (from the checksum check)
//! and per table, the `rdb_scrub_*` metrics, and `SHOW STATS`.

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};

use crate::core::database::Database;

/// Hours between the starts of two passes; 0 is off.
static INTERVAL_SECS: AtomicU64 = AtomicU64::new(0);
/// Bytes per second a pass reads at most; 0 is no limit.
static RATE_BYTES: AtomicU64 = AtomicU64::new(32 * 1024 * 1024);

static PASSES: AtomicU64 = AtomicU64::new(0);
static ROWS: AtomicU64 = AtomicU64::new(0);
static BYTES: AtomicU64 = AtomicU64::new(0);
static MISMATCHED: AtomicU64 = AtomicU64::new(0);
static UNREADABLE: AtomicU64 = AtomicU64::new(0);
static LAST_FINISHED: AtomicU64 = AtomicU64::new(0);
static LAST_OK: AtomicBool = AtomicBool::new(true);
static RUNNING: AtomicBool = AtomicBool::new(false);
static REPAIR: AtomicBool = AtomicBool::new(false);
static REPAIRED: AtomicU64 = AtomicU64::new(0);
static REPAIR_LEFT: AtomicU64 = AtomicU64::new(0);

/// Whether a damaged row the scrub finds is repaired from a replication peer's
/// copy (`--repair-from-peers`, `SET CONFIG scrub.repair_from_peers`;
/// `replication::repair`). Costs a read of the table on the peer per table
/// with damage, and the copies over the link.
pub fn set_repair_from_peers(on: bool) {
    REPAIR.store(on, Ordering::Release);
}

pub fn repair_from_peers() -> bool {
    REPAIR.load(Ordering::Acquire)
}

/// Rows repaired from a peer, and rows a repair could not fix, so far.
pub fn repair_totals() -> (u64, u64) {
    (REPAIRED.load(Ordering::Relaxed), REPAIR_LEFT.load(Ordering::Relaxed))
}

/// Sets `--scrub-interval-hours` (fractions allowed; 0 is off).
pub fn set_interval_hours(hours: f64) {
    let secs = if hours.is_finite() && hours > 0.0 { (hours * 3600.0).max(1.0) as u64 } else { 0 };
    INTERVAL_SECS.store(secs, Ordering::Relaxed);
}

/// The interval in hours (0: off).
pub fn interval_hours() -> f64 {
    INTERVAL_SECS.load(Ordering::Relaxed) as f64 / 3600.0
}

/// Sets `--scrub-rate-mb` (MiB per second; 0 is no limit).
pub fn set_rate_mb(mb: u64) {
    RATE_BYTES.store(mb.saturating_mul(1024 * 1024), Ordering::Relaxed);
}

pub fn rate_mb() -> u64 {
    RATE_BYTES.load(Ordering::Relaxed) / (1024 * 1024)
}

/// What every pass so far found, for `/metrics` and `SHOW STATS`.
#[derive(Clone, Copy, Debug, Default)]
pub struct Totals {
    pub passes: u64,
    pub rows: u64,
    pub bytes: u64,
    pub mismatched: u64,
    pub unreadable: u64,
    /// Seconds since the epoch the last pass ended; 0 for never.
    pub last_finished: u64,
    /// Whether the last pass found nothing wrong (true before any).
    pub last_ok: bool,
    pub running: bool,
}

pub fn totals() -> Totals {
    Totals {
        passes: PASSES.load(Ordering::Relaxed),
        rows: ROWS.load(Ordering::Relaxed),
        bytes: BYTES.load(Ordering::Relaxed),
        mismatched: MISMATCHED.load(Ordering::Relaxed),
        unreadable: UNREADABLE.load(Ordering::Relaxed),
        last_finished: LAST_FINISHED.load(Ordering::Relaxed),
        last_ok: LAST_OK.load(Ordering::Relaxed),
        running: RUNNING.load(Ordering::Relaxed),
    }
}

/// Holds a reader to a byte rate: after each row, sleeps as long as it is
/// ahead of `rate` bytes a second since it started.
pub struct Pacer {
    rate: u64,
    started: Instant,
    bytes: u64,
}

impl Pacer {
    pub fn new(rate_bytes_per_sec: u64) -> Pacer {
        Pacer { rate: rate_bytes_per_sec, started: Instant::now(), bytes: 0 }
    }

    /// The current setting's rate.
    pub fn from_settings() -> Pacer {
        Pacer::new(RATE_BYTES.load(Ordering::Relaxed))
    }

    pub fn bytes(&self) -> u64 {
        self.bytes
    }

    /// Counts `n` bytes read, then waits while ahead of the rate. Sleeps in
    /// steps of at least 10 ms, so a slow rate is not a sleep per row.
    pub async fn pace(&mut self, n: usize) {
        self.bytes += n as u64;
        if self.rate == 0 {
            return;
        }
        let due = Duration::from_secs_f64(self.bytes as f64 / self.rate as f64);
        let elapsed = self.started.elapsed();
        if due > elapsed + Duration::from_millis(10) {
            tokio::time::sleep(due - elapsed).await;
        }
    }
}

/// One pass over `database`: every table and partition, paced by `pacer`.
/// Returns (rows read, damaged rows, unreadable rows).
pub async fn scrub_database(database: &Database, pacer: &mut Pacer) -> (u64, u64, u64) {
    let mut names: Vec<String> = database
        .table_names()
        .into_iter()
        .chain(database.partitioned_tables_all().iter().map(|t| t.name().to_string()))
        .collect();
    names.sort();
    names.dedup();
    let (mut rows, mut bad, mut unreadable) = (0, 0, 0);
    for name in names {
        if name.starts_with(crate::core::rql::cte::TEMP_TABLE_PREFIX)
            || name.starts_with(crate::core::database::rewrite::BACKUP_PREFIX)
        {
            continue;
        }
        // Read again each table, so `SET CONFIG scrub.rate_mb` applies to a
        // pass already running.
        pacer.rate = RATE_BYTES.load(Ordering::Relaxed);
        let Ok(reports) = database.scrub_table(&name, pacer).await else {
            // Dropped or renamed since the list was taken.
            continue;
        };
        for (label, r) in reports {
            rows += r.matched + r.unchecked + r.mismatched + r.unreadable;
            bad += r.mismatched;
            unreadable += r.unreadable;
            let mut repaired_here = 0;
            if !r.damaged.is_empty() && repair_from_peers() && database.replication.peer_count() > 0 {
                let done = crate::replication::repair::repair(database, &name, &label, &r.damaged).await;
                REPAIRED.fetch_add(done.repaired, Ordering::Relaxed);
                REPAIR_LEFT.fetch_add(done.left, Ordering::Relaxed);
                repaired_here = done.repaired;
            }
            let left = r.mismatched.saturating_sub(repaired_here);
            if left > 0 || r.unreadable > 0 {
                log::error!(
                    "scrub: {label} in database {:?}: {} row(s) damaged (checksum mismatch), {repaired_here} repaired from a peer, \
                     {left} left, {} unreadable; restore what is left from a backup or a replica. {}",
                    database.name,
                    r.mismatched,
                    r.unreadable,
                    r.examples.join("; ")
                );
            } else if r.mismatched > 0 {
                // All repaired: still worth a warning, since the disk under
                // this table changed bytes it was given.
                log::warn!(
                    "scrub: {label} in database {:?}: {} row(s) damaged (checksum mismatch), all repaired from a peer; \
                     the disk under it changed data, so check its health. {}",
                    database.name,
                    r.mismatched,
                    r.examples.join("; ")
                );
            }
        }
    }
    (rows, bad, unreadable)
}

/// One pass over every database the catalogue holds.
pub async fn pass(databases: Vec<rclite::Arc<Database>>) -> (u64, u64, u64) {
    RUNNING.store(true, Ordering::Relaxed);
    let mut pacer = Pacer::from_settings();
    let started = Instant::now();
    let repaired_before = REPAIRED.load(Ordering::Relaxed);
    let (mut rows, mut bad, mut unreadable) = (0, 0, 0);
    for database in databases {
        let (r, b, u) = scrub_database(&database, &mut pacer).await;
        rows += r;
        bad += b;
        unreadable += u;
    }
    PASSES.fetch_add(1, Ordering::Relaxed);
    ROWS.fetch_add(rows, Ordering::Relaxed);
    BYTES.fetch_add(pacer.bytes(), Ordering::Relaxed);
    MISMATCHED.fetch_add(bad, Ordering::Relaxed);
    UNREADABLE.fetch_add(unreadable, Ordering::Relaxed);
    LAST_OK.store(bad == 0 && unreadable == 0, Ordering::Relaxed);
    LAST_FINISHED.store(
        std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map(|d| d.as_secs()).unwrap_or(0),
        Ordering::Relaxed,
    );
    RUNNING.store(false, Ordering::Relaxed);
    // Another pass cannot run at once (one scrub task), so the counter's rise
    // is this pass's.
    let repaired = REPAIRED.load(Ordering::Relaxed).saturating_sub(repaired_before);
    let level = if bad == 0 && unreadable == 0 {
        log::Level::Info
    } else if repaired >= bad && unreadable == 0 {
        log::Level::Warn
    } else {
        log::Level::Error
    };
    log::log!(
        level,
        "scrub: pass read {rows} row(s), {} MiB in {:.0} s: {bad} damaged ({repaired} repaired from a peer), {unreadable} unreadable",
        pacer.bytes() / (1024 * 1024),
        started.elapsed().as_secs_f64()
    );
    (rows, bad, unreadable)
}

/// Starts the scrub over `databases` (the catalogue's map, held weakly). It
/// runs whatever the interval is now, since `SET CONFIG scrub.interval_hours`
/// can turn it on later; while 0 it only waits. The first pass starts one
/// interval after start, so a restart loop does not scrub on every start.
pub fn spawn<M>(databases: std::sync::Weak<M>, all: fn(&M) -> Vec<rclite::Arc<Database>>)
where
    M: Send + Sync + 'static,
{
    let Ok(handle) = tokio::runtime::Handle::try_current() else {
        return;
    };
    handle.spawn(async move {
        const POLL: Duration = Duration::from_secs(5);
        let mut since = Instant::now();
        loop {
            let secs = INTERVAL_SECS.load(Ordering::Relaxed);
            if secs == 0 || since.elapsed() < Duration::from_secs(secs) {
                tokio::time::sleep(POLL).await;
                if databases.strong_count() == 0 {
                    return;
                }
                if secs == 0 {
                    since = Instant::now();
                }
                continue;
            }
            since = Instant::now();
            let Some(map) = databases.upgrade() else { return };
            let all_databases = all(&map);
            drop(map);
            pass(all_databases).await;
        }
    });
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn a_pacer_holds_its_rate() {
        // 1 MiB/s, 200 KiB read: at least ~190 ms.
        let mut p = Pacer::new(1024 * 1024);
        let start = Instant::now();
        for _ in 0..200 {
            p.pace(1024).await;
        }
        assert!(start.elapsed() >= Duration::from_millis(170), "{:?}", start.elapsed());
        assert_eq!(p.bytes(), 200 * 1024);
        // No limit: no wait.
        let mut p = Pacer::new(0);
        let start = Instant::now();
        p.pace(1 << 30).await;
        assert!(start.elapsed() < Duration::from_millis(50));
    }

    #[test]
    fn interval_settings() {
        set_interval_hours(0.0);
        assert_eq!(interval_hours(), 0.0);
        set_interval_hours(-1.0);
        assert_eq!(INTERVAL_SECS.load(Ordering::Relaxed), 0);
    }
}
