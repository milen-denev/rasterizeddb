//! A counter many threads add to without sharing a cache line.
//!
//! A plain `AtomicU64` that every thread adds to is one cache line passed
//! from core to core on every add: a few nanoseconds alone, tens with eight
//! threads at it. A point read answered in two microseconds cannot spend
//! that on being counted. Here each thread adds to one of [`STRIPES`] padded
//! cells, its own unless more threads than cells are alive, and a reader
//! sums them.
//!
//! The sum is what `AtomicU64::load` gives a counter under concurrent adds:
//! every add that finished before the read began is in it.

use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};

/// How many cells a counter has.
pub const STRIPES: usize = 64;

#[repr(align(128))]
struct Cell(AtomicU64);

/// See the module.
pub struct Striped([Cell; STRIPES]);

/// This thread's cell in every counter.
#[inline]
pub fn stripe() -> usize {
    static NEXT: AtomicUsize = AtomicUsize::new(0);
    thread_local! {
        static STRIPE: usize = NEXT.fetch_add(1, Ordering::Relaxed) % STRIPES;
    }
    // A thread being torn down has no cell of its own left: the first.
    STRIPE.try_with(|s| *s).unwrap_or(0)
}

impl Striped {
    /// A counter at zero.
    #[allow(clippy::new_without_default)]
    pub const fn new() -> Self {
        Striped([const { Cell(AtomicU64::new(0)) }; STRIPES])
    }

    /// Adds `n`. The ordering is accepted so a plain atomic can be replaced
    /// by this where it is declared, and nowhere else.
    #[inline]
    pub fn fetch_add(&self, n: u64, _order: Ordering) {
        self.0[stripe()].0.fetch_add(n, Ordering::Relaxed);
    }

    /// The total.
    pub fn load(&self, _order: Ordering) -> u64 {
        self.0.iter().map(|c| c.0.load(Ordering::Relaxed)).fold(0, u64::wrapping_add)
    }
}

impl std::fmt::Debug for Striped {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Striped({})", self.load(Ordering::Relaxed))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn adds_from_many_threads_are_all_counted() {
        static N: Striped = Striped::new();
        let threads: Vec<_> = (0..(STRIPES + 9))
            .map(|_| {
                std::thread::spawn(|| {
                    for _ in 0..1_000 {
                        N.fetch_add(3, Ordering::Relaxed);
                    }
                })
            })
            .collect();
        for t in threads {
            t.join().unwrap();
        }
        assert_eq!(N.load(Ordering::Relaxed), (STRIPES as u64 + 9) * 3_000);
    }
}
