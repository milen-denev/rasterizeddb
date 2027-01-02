//! Several seals at once, within a byte budget
//! (docs/persistent-indexes.md §3 "Several at once").
//!
//! A stop and the prepare phase of a restart seal many file sets, across
//! every database of the server. One after another that is minutes; all at
//! once, each holding what it builds its snapshot from, it is memory a shard
//! at its limit does not have. So a seal is admitted by two counts: at most
//! [`parallel`] run, and what they are estimated to hold together stays
//! under a quarter of the memory still free below the server's limit. A
//! table whose estimate is over the whole budget runs alone, so none is ever
//! left out for its size.

use std::sync::Arc;
use std::time::Duration;

use tokio::sync::{OwnedSemaphorePermit, Semaphore};

use super::seal::settings;

/// The most seals one stop runs at once, whatever the machine.
pub const MOST_AT_ONCE: usize = 16;
/// The least the budget is ever taken for: a server at its memory limit
/// still seals its small tables several at a time.
const LEAST_BYTES: u64 = 16 << 20;
/// The budget's grain. A semaphore counts at most `u32::MAX` a time, so the
/// bytes are counted in these.
const UNIT: u64 = 64 << 10;

/// How many seals run at once: `index_snapshot.parallel_seals`, or, at 0,
/// four per core within 2 to [`MOST_AT_ONCE`]. A seal waits for the disk
/// most of its time, so more than one per core keeps the disk busy.
pub fn parallel() -> usize {
    match settings::parallel_seals() {
        0 => std::thread::available_parallelism().map_or(4, |n| n.get()).saturating_mul(4).clamp(2, MOST_AT_ONCE),
        n => (n as usize).min(MOST_AT_ONCE),
    }
}

/// A quarter of the memory free below the server's limit: the memory guard's
/// when it runs, never more than the machine or the control group has.
/// `None` (nothing readable) counts as the least.
pub fn budget() -> u64 {
    use crate::core::memory_guard;
    let top = match (memory_guard::limit(), memory_guard::available_memory()) {
        (0, Some(all)) => all,
        (0, None) => return LEAST_BYTES,
        (limit, Some(all)) => limit.min(all),
        (limit, None) => limit,
    };
    let held = memory_guard::held_bytes().unwrap_or(top);
    (top.saturating_sub(held) / 4).max(LEAST_BYTES)
}

/// What one seal costs and saves, estimated without reading its rows.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct SealCost {
    /// Rows times one plus the index count: the rebuild a snapshot saves.
    pub saved: u64,
    /// The snapshot's size.
    pub snapshot: u64,
    /// What the seal holds in memory at its peak.
    pub memory: u64,
}

impl SealCost {
    /// The rebuild saved per snapshot byte: what a stop orders its seals by.
    pub fn worth(&self) -> f64 {
        self.saved as f64 / self.snapshot.max(1) as f64
    }
}

/// The two counts seals are admitted by.
#[derive(Clone)]
pub struct Allowance {
    slots: Arc<Semaphore>,
    memory: Arc<Semaphore>,
    units: u32,
}

/// One seal's place, given back when dropped.
pub struct Admitted {
    _slot: OwnedSemaphorePermit,
    _memory: OwnedSemaphorePermit,
}

impl Allowance {
    /// At most `parallel` seals holding at most `bytes` together.
    pub fn new(parallel: usize, bytes: u64) -> Allowance {
        let units = (bytes / UNIT).clamp(1, u32::MAX as u64 / 8) as u32;
        Allowance {
            slots: Arc::new(Semaphore::new(parallel.max(1))),
            memory: Arc::new(Semaphore::new(units as usize)),
            units,
        }
    }

    /// By the settings and the memory free now.
    pub fn now() -> Allowance {
        Allowance::new(parallel(), budget())
    }

    /// Waits for a place for a seal estimated to hold `bytes`, first come
    /// first served, so a large one is not overtaken for ever. One over the
    /// whole budget waits for all of it, and so runs alone.
    pub async fn admit(&self, bytes: u64) -> Admitted {
        let units = bytes.div_ceil(UNIT).clamp(1, self.units as u64) as u32;
        let slot = Arc::clone(&self.slots).acquire_owned().await.expect("never closed");
        let memory = Arc::clone(&self.memory).acquire_many_owned(units).await.expect("never closed");
        Admitted {
            _slot: slot,
            _memory: memory,
        }
    }

    /// [`Allowance::admit`], or `None` once `until` has passed.
    pub async fn admit_until(&self, bytes: u64, until: tokio::time::Instant) -> Option<Admitted> {
        if tokio::time::Instant::now() >= until {
            return None;
        }
        tokio::time::timeout_at(until, self.admit(bytes)).await.ok()
    }
}

/// How long past its deadline a stop waits for a cancelled seal to notice.
pub(crate) const CANCEL_GRACE: Duration = Duration::from_secs(2);

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};

    use super::*;

    /// Eight large tables and many small ones: never more at once than the
    /// count, never more bytes than the budget, and everything runs.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn the_bytes_held_together_stay_under_the_budget() {
        let budget = 64u64 << 20;
        let allowance = Allowance::new(16, budget);
        let (held, peak, running, most) =
            (Arc::new(AtomicU64::new(0)), Arc::new(AtomicU64::new(0)), Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0)));
        let sizes: Vec<u64> = (0..8).map(|_| 30 << 20).chain((0..64).map(|_| 1 << 20)).collect();
        let mut tasks = Vec::new();
        for size in sizes {
            let (allowance, held, peak, running, most) =
                (allowance.clone(), held.clone(), peak.clone(), running.clone(), most.clone());
            tasks.push(tokio::spawn(async move {
                let _place = allowance.admit(size).await;
                peak.fetch_max(held.fetch_add(size, Ordering::SeqCst) + size, Ordering::SeqCst);
                most.fetch_max(running.fetch_add(1, Ordering::SeqCst) + 1, Ordering::SeqCst);
                tokio::time::sleep(Duration::from_millis(5)).await;
                running.fetch_sub(1, Ordering::SeqCst);
                held.fetch_sub(size, Ordering::SeqCst);
            }));
        }
        for t in tasks {
            tokio::time::timeout(Duration::from_secs(20), t).await.expect("a seal never got a place").unwrap();
        }
        assert!(peak.load(Ordering::SeqCst) <= budget, "{} bytes at once", peak.load(Ordering::SeqCst));
        assert!((2..=16).contains(&most.load(Ordering::SeqCst)), "{} at once", most.load(Ordering::SeqCst));
    }

    /// A table larger than the whole budget still runs, by itself.
    #[tokio::test]
    async fn a_table_over_the_budget_runs_alone() {
        let allowance = Allowance::new(4, 1 << 20);
        let small = allowance.admit(1).await;
        let soon = tokio::time::Instant::now() + Duration::from_millis(50);
        assert!(allowance.admit_until(1 << 40, soon).await.is_none(), "it ran beside another");
        drop(small);
        let large = allowance.admit_until(1 << 40, tokio::time::Instant::now() + Duration::from_secs(5)).await;
        assert!(large.is_some());
        let soon = tokio::time::Instant::now() + Duration::from_millis(50);
        assert!(allowance.admit_until(1, soon).await.is_none(), "another ran beside it");
    }

    #[test]
    fn worth_is_the_rebuild_saved_per_byte() {
        let small = SealCost { saved: 1_000, snapshot: 10, memory: 10 };
        let large = SealCost { saved: 1_000, snapshot: 1_000, memory: 10 };
        assert!(small.worth() > large.worth());
        assert_eq!(SealCost::default().worth(), 0.0);
    }
}
