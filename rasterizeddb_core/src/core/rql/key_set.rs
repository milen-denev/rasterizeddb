//! The keys of a long `x IN (SELECT …)`, held as a set rather than written
//! into the statement.
//!
//! A subquery's values become a list in the statement's text, which the
//! rewrite, the tokenizer and the planner each read. Of 300 000 keys that
//! reading was most of the query: `NOT EXISTS` over 900 000 rows took 1.1
//! seconds, of which testing the rows was a few dozen milliseconds. Here
//! the values stay integers: the list is replaced by `__rdb_in_keys(x, n)`,
//! `n` naming a [`KeySet`] the statement holds, and the scan's prefilter
//! tests a batch of cells against it (`prefilter::Node::Keys`).
//!
//! A set lives as long as the statement that built it
//! (`StatementCancel::hold`); the registry here only points at it. A number
//! is never used twice, so nothing kept by the text of a clause can answer
//! for another statement's keys, and a number whose set is gone is an
//! error, never an empty list.

use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Weak};

use rasterizeddb_asm::table::KeyTable;

/// The name a statement calls the test by.
pub const FUNCTION: &str = "__rdb_in_keys";

static ON: AtomicBool = AtomicBool::new(true);
static BUILT: AtomicU64 = AtomicU64::new(0);
static LEAST: AtomicUsize = AtomicUsize::new(20_000);

/// The fewest rows an `IN (SELECT …)` gives before its list is kept as a
/// set, or cut to what the outer side holds: below it the list is cheap as
/// it is.
pub(crate) fn least() -> usize {
    LEAST.load(Ordering::Relaxed)
}

/// For a test that asks on a small table what a large one is asked.
#[doc(hidden)]
pub fn set_least(rows: usize) {
    LEAST.store(rows, Ordering::Relaxed);
}

/// On unless `RDB_KEY_SETS=0`, which writes every list out as before.
pub fn enabled() -> bool {
    static ENV: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    ON.load(Ordering::Relaxed) && *ENV.get_or_init(|| std::env::var_os("RDB_KEY_SETS").is_none_or(|v| v != "0"))
}

pub fn set_enabled(on: bool) {
    ON.store(on, Ordering::Relaxed);
}

/// How many sets were built since the process started.
pub fn built() -> u64 {
    BUILT.load(Ordering::Relaxed)
}

fn registry() -> &'static parking_lot::Mutex<ahash::HashMap<u64, Weak<KeySet>>> {
    static SETS: std::sync::OnceLock<parking_lot::Mutex<ahash::HashMap<u64, Weak<KeySet>>>> = std::sync::OnceLock::new();
    SETS.get_or_init(Default::default)
}

enum Keys {
    /// A bit for each integer from `least` on, for keys close together.
    Bits { least: i64, bits: Vec<u64> },
    Table(KeyTable<u64>),
}

/// A set of integers, and whether a NULL was among them.
pub struct KeySet {
    id: u64,
    keys: Keys,
    has_null: bool,
    /// Its statement still holds it ([`Holding`]). Read on every row a
    /// thread tests while it keeps the set itself (`HELD`).
    live: AtomicBool,
    /// About how many bytes `keys` takes.
    size: usize,
}

/// A statement's hold on its set: the set is answered for while this
/// lives, and not after, whoever else still points at it.
pub struct Holding(Arc<KeySet>);

impl std::ops::Deref for Holding {
    type Target = KeySet;
    fn deref(&self) -> &KeySet {
        &self.0
    }
}

impl Drop for Holding {
    fn drop(&mut self) {
        self.0.live.store(false, Ordering::Release);
    }
}

impl std::fmt::Debug for KeySet {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("KeySet").field("id", &self.id).field("has_null", &self.has_null).finish()
    }
}

impl Drop for KeySet {
    fn drop(&mut self) {
        registry().lock().remove(&self.id);
    }
}

/// The most bits a key may cost before a table is the smaller.
const BITS_A_KEY: u128 = 64;

/// How far ahead of the probe a table's slot is asked for.
const AHEAD: usize = 12;

impl KeySet {
    /// A set of `keys`, findable by its [`Self::id`] for as long as it is
    /// held. `has_null`: a NULL was one of the list's values.
    pub fn new(keys: &[i64], has_null: bool) -> Holding {
        let least = keys.iter().copied().min().unwrap_or(0);
        let most = keys.iter().copied().max().unwrap_or(0);
        let span = (most as i128 - least as i128) as u128 + 1;
        let held = if span <= keys.len() as u128 * BITS_A_KEY {
            let mut bits = vec![0u64; (span as usize).div_ceil(64)];
            for key in keys {
                let at = key.wrapping_sub(least) as u64 as usize;
                bits[at >> 6] |= 1u64 << (at & 63);
            }
            Keys::Bits { least, bits }
        } else {
            let mut table = KeyTable::with_capacity(keys.len());
            for key in keys {
                table.entry(*key as u64, 0);
            }
            Keys::Table(table)
        };
        // At random, so one statement's set is not found by counting from
        // another's. 0 is no set (`LAST`).
        let mut id = [0u8; 8];
        rand::fill(&mut id);
        let id = (u64::from_le_bytes(id) >> 1).max(1);
        let size = match &held {
            Keys::Bits { bits, .. } => bits.len() * 8,
            Keys::Table(_) => keys.len() * 16,
        };
        let set = Arc::new(KeySet { id, keys: held, has_null, live: AtomicBool::new(true), size });
        registry().lock().insert(set.id, Arc::downgrade(&set));
        BUILT.fetch_add(1, Ordering::Relaxed);
        Holding(set)
    }

    pub fn id(&self) -> u64 {
        self.id
    }

    /// Whether the list held a NULL: a value not found is then unknown.
    pub fn has_null(&self) -> bool {
        self.has_null
    }

    /// About how many bytes `keys` keys are held in, at most.
    pub fn bytes_for(keys: usize) -> u64 {
        keys as u64 * 64
    }

    #[inline]
    pub fn holds(&self, key: i64) -> bool {
        match &self.keys {
            Keys::Bits { least, bits } => in_bits(bits, *least, key),
            Keys::Table(table) => table.get(key as u64).is_some(),
        }
    }

    /// Sets bit `i` of `out` where `cells`' `i`th integer is in the set.
    /// `out` is zeroed by the caller.
    pub fn mark<const W: usize>(&self, cells: &[u8], widen: impl Fn([u8; W]) -> i64, out: &mut [u64]) {
        let (cells, _) = cells.as_chunks::<W>();
        match &self.keys {
            Keys::Bits { least, bits } => {
                for (word, cells) in out.iter_mut().zip(cells.chunks(64)) {
                    for (i, cell) in cells.iter().enumerate() {
                        *word |= (in_bits(bits, *least, widen(*cell)) as u64) << i;
                    }
                }
            }
            Keys::Table(table) => {
                for (i, cell) in cells.iter().enumerate() {
                    if let Some(next) = cells.get(i + AHEAD) {
                        table.prefetch(widen(*next) as u64);
                    }
                    out[i >> 6] |= (table.get(widen(*cell) as u64).is_some() as u64) << (i & 63);
                }
            }
        }
    }
}

#[inline(always)]
fn in_bits(bits: &[u64], least: i64, key: i64) -> bool {
    // A key below `least` wraps to one past every bit.
    let at = (key as i128 - least as i128) as u128;
    at < bits.len() as u128 * 64 && bits[(at >> 6) as usize] & (1u64 << (at as u64 & 63)) != 0
}

/// The set `id` names, while its statement runs.
pub fn find(id: u64) -> Option<Arc<KeySet>> {
    registry().lock().get(&id).and_then(Weak::upgrade).filter(|s| s.live.load(Ordering::Acquire))
}

/// The largest set a thread keeps itself between rows (`HELD`). A thread
/// lets go of a set only at its next test of another, so this bounds what
/// one may keep after its statement ended.
const HELD_AT_MOST: usize = 16 << 20;

thread_local! {
    /// The set this thread last tested a row against.
    static LAST: std::cell::RefCell<(u64, Weak<KeySet>)> = const { std::cell::RefCell::new((0, Weak::new())) };
    /// The same, kept: a row's test reads whether the statement still holds
    /// it, and writes nothing. Upgrading `LAST` for each row wrote the
    /// set's count from every scanning thread, and that one contended
    /// line was 30% of TPC-H Q4.
    static HELD: std::cell::RefCell<Option<Arc<KeySet>>> = const { std::cell::RefCell::new(None) };
}

/// `key IN (the list)`, three-valued: `None` when `key` is not found and the
/// list holds a NULL.
pub fn test(id: u64, key: i64) -> Result<Option<bool>, String> {
    let kept = HELD.with_borrow_mut(|held| {
        match held {
            Some(set) if set.id == id => {
                if !set.live.load(Ordering::Acquire) {
                    *held = None;
                    return Some(Err("the subquery's values are no longer held".to_string()));
                }
            }
            _ => {
                let set = find(id).filter(|s| s.live.load(Ordering::Acquire))?;
                if set.size > HELD_AT_MOST {
                    *held = None;
                    return None;
                }
                *held = Some(set);
            }
        }
        let set = held.as_ref()?;
        Some(Ok(if set.holds(key) { Some(true) } else if set.has_null { None } else { Some(false) }))
    });
    if let Some(answer) = kept {
        return answer;
    }
    LAST.with_borrow_mut(|last| {
        if last.0 != id || last.1.strong_count() == 0 {
            let set = find(id).ok_or("the subquery's values are no longer held")?;
            *last = (id, Arc::downgrade(&set));
        }
        let set = last.1.upgrade().filter(|s| s.live.load(Ordering::Acquire)).ok_or("the subquery's values are no longer held")?;
        Ok(if set.holds(key) { Some(true) } else if set.has_null { None } else { Some(false) })
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A thread keeps the set it tests, and answers from it while its
    /// statement holds it; once the statement lets go, the number is an
    /// error on that thread too, never an empty list.
    #[test]
    fn a_kept_set_answers_only_while_its_statement_holds_it() {
        let holding = KeySet::new(&[3, 5, 7], false);
        let id = holding.id();
        assert_eq!(test(id, 5), Ok(Some(true)));
        assert_eq!(test(id, 6), Ok(Some(false)));
        assert!(HELD.with_borrow(|h| h.as_ref().is_some_and(|s| s.id == id)), "the thread did not keep the set");
        let other = std::thread::spawn(move || test(id, 7)).join().unwrap();
        assert_eq!(other, Ok(Some(true)));
        drop(holding);
        assert!(test(id, 5).is_err(), "a set its statement let go of still answered");
        assert!(HELD.with_borrow(|h| h.is_none()), "the thread kept a set no statement holds");
        assert!(find(id).is_none());
    }

    /// Close together, far apart, at the ends of the type, none at all: a
    /// cell at a time and a batch at a time find what a set does.
    #[test]
    fn a_key_set_holds_what_it_was_given() {
        let mut rng = fastrand::Rng::with_seed(9);
        let lists: Vec<Vec<i64>> = vec![
            vec![],
            vec![i64::MIN, i64::MAX, 0, -1],
            (0..5000).map(|_| rng.i64(-3000..9000)).collect(),
            (0..5000).map(|_| rng.i64(..)).collect(),
            (0..300).map(|i| i64::MAX - i).collect(),
            (0..300).map(|i| i64::MIN + i * 7).collect(),
        ];
        for list in lists {
            let set = KeySet::new(&list, false);
            let map: std::collections::HashSet<i64> = list.iter().copied().collect();
            let mut asked: Vec<i64> = list.iter().flat_map(|k| [*k, k.wrapping_add(1), k.wrapping_sub(1), k.wrapping_neg()]).collect();
            asked.extend((0..1000).map(|_| rng.i64(-5000..12_000)));
            let cells: Vec<u8> = asked.iter().flat_map(|k| k.to_le_bytes()).collect();
            let mut marked = vec![0u64; asked.len().div_ceil(64)];
            set.mark::<8>(&cells, i64::from_le_bytes, &mut marked);
            for (i, key) in asked.iter().enumerate() {
                assert_eq!(set.holds(*key), map.contains(key), "{key}");
                assert_eq!(marked[i >> 6] >> (i & 63) & 1 == 1, map.contains(key), "{key} in a batch");
                assert_eq!(test(set.id(), *key), Ok(Some(map.contains(key))));
            }
        }
    }

    /// A set is found while it is held and is an error after, and a NULL in
    /// the list leaves a value not found unknown.
    #[test]
    fn a_key_set_ends_with_its_holder() {
        let set = KeySet::new(&[1, 2], true);
        let id = set.id();
        assert_eq!(test(id, 1), Ok(Some(true)));
        assert_eq!(test(id, 3), Ok(None));
        drop(set);
        assert!(find(id).is_none());
        assert!(test(id, 1).is_err());
    }
}
