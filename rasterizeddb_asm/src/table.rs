//! A hash table for integer keys, the key kept beside its value.
//!
//! A join's build side maps a key to the first row holding it. Kept as a
//! table of row numbers, a probe reads a bucket, then the row's key
//! somewhere else to compare it, then perhaps the next: two or three cache
//! misses a probe once the build side is out of cache. Here a slot is the
//! key and its value together, the hash is two multiplies, and a collision
//! is the next slot on the same line, so a probe is one miss; and since the
//! slot a key lands in is known before it is read, the probes ahead can be
//! asked for early ([`KeyTable::prefetch`]).
//!
//! Open addressing, linear probing, at most half full. The hash is seeded
//! for each table, so a client that chooses the keys cannot choose the
//! slots.

/// A key the table holds: an integer of 8 or 16 bytes.
pub trait Key: Copy + Eq + Default {
    /// The key mixed with a table's two seeds.
    fn mixed(self, seeds: (u64, u64)) -> u64;
}

/// Two 64-bit halves multiplied to 128 bits and folded.
#[inline(always)]
fn fold(a: u64, b: u64) -> u64 {
    let wide = (a as u128).wrapping_mul(b as u128);
    (wide as u64) ^ ((wide >> 64) as u64)
}

impl Key for u64 {
    #[inline(always)]
    fn mixed(self, seeds: (u64, u64)) -> u64 {
        fold(self ^ seeds.0, seeds.1)
    }
}

impl Key for u128 {
    #[inline(always)]
    fn mixed(self, seeds: (u64, u64)) -> u64 {
        fold(fold(self as u64 ^ seeds.0, seeds.1) ^ (self >> 64) as u64, seeds.1)
    }
}

/// No value: what an empty slot holds, and so not a value a key may have.
pub const NONE: u32 = u32::MAX;

#[derive(Clone, Copy)]
struct Slot<K> {
    key: K,
    value: u32,
}

pub struct KeyTable<K> {
    slots: Vec<Slot<K>>,
    /// `64 - log2(slots.len())`: a hash's top bits are its slot.
    shift: u32,
    len: usize,
    seeds: (u64, u64),
}

impl<K: Key> KeyTable<K> {
    /// What it holds.
    pub fn bytes(&self) -> usize {
        std::mem::size_of_val(&self.slots[..])
    }

    /// A table that holds `keys` keys without growing.
    pub fn with_capacity(keys: usize) -> KeyTable<K> {
        use std::hash::BuildHasher;
        let random = std::collections::hash_map::RandomState::new();
        // The multiplier odd, so no key bit is lost.
        KeyTable::seeded(keys, (random.hash_one(1u64), random.hash_one(2u64) | 1))
    }

    fn seeded(keys: usize, seeds: (u64, u64)) -> KeyTable<K> {
        let slots = (keys.max(8) * 2).next_power_of_two();
        KeyTable {
            slots: vec![Slot { key: K::default(), value: NONE }; slots],
            shift: 64 - slots.trailing_zeros(),
            len: 0,
            seeds,
        }
    }

    pub fn len(&self) -> usize {
        self.len
    }

    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    #[inline(always)]
    fn home(&self, key: K) -> usize {
        (key.mixed(self.seeds) >> self.shift) as usize
    }

    /// Asks the processor for the line `key`'s slot is on, for a probe a
    /// few keys from now.
    #[inline(always)]
    pub fn prefetch(&self, key: K) {
        let at = self.home(key);
        #[cfg(target_arch = "x86_64")]
        // SAFETY: a prefetch reads nothing and faults on nothing; the slot
        // is inside the table besides.
        unsafe {
            use std::arch::x86_64::{_MM_HINT_T0, _mm_prefetch};
            _mm_prefetch::<_MM_HINT_T0>(self.slots.as_ptr().add(at) as *const i8);
        }
        let _ = at;
    }

    /// The value `key` has.
    #[inline]
    pub fn get(&self, key: K) -> Option<u32> {
        let mask = self.slots.len() - 1;
        let mut at = self.home(key);
        loop {
            let slot = &self.slots[at];
            if slot.value == NONE {
                return None;
            }
            if slot.key == key {
                return Some(slot.value);
            }
            at = (at + 1) & mask;
        }
    }

    /// `key`'s value to change, when it has one; otherwise `key` is given
    /// `value` and the answer is `None`.
    ///
    /// # Panics
    /// When `value` is [`NONE`].
    #[inline]
    pub fn entry(&mut self, key: K, value: u32) -> Option<&mut u32> {
        assert!(value != NONE, "the value an empty slot holds");
        if (self.len + 1) * 2 > self.slots.len() {
            self.grow();
        }
        let mask = self.slots.len() - 1;
        let mut at = self.home(key);
        loop {
            if self.slots[at].value == NONE {
                self.slots[at] = Slot { key, value };
                self.len += 1;
                return None;
            }
            if self.slots[at].key == key {
                return Some(&mut self.slots[at].value);
            }
            at = (at + 1) & mask;
        }
    }

    fn grow(&mut self) {
        let mut wider = KeyTable::seeded(self.slots.len(), self.seeds);
        for slot in self.slots.iter().filter(|s| s.value != NONE) {
            wider.entry(slot.key, slot.value);
        }
        *self = wider;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    macro_rules! held_to_a_map {
        ($test:ident, $ty:ty) => {
            #[test]
            fn $test() {
                let mut rng = fastrand::Rng::with_seed(71);
                let (mut hits, mut misses) = (0usize, 0usize);
                for round in 0..300 {
                    // Sometimes sized for its keys, sometimes left to grow.
                    let keys = rng.usize(..3000);
                    let mut table: KeyTable<$ty> = KeyTable::with_capacity(if round % 2 == 0 { keys } else { 0 });
                    let mut map: std::collections::HashMap<$ty, u32> = std::collections::HashMap::new();
                    // Keys that share their low or their high bits, and
                    // zero, which is also what an empty slot's key is.
                    let draw = |rng: &mut fastrand::Rng| -> $ty {
                        match rng.u8(..4) {
                            0 => rng.u64(..200) as $ty,
                            1 => (rng.u64(..200) as $ty) << (<$ty>::BITS - 9),
                            2 => (rng.u64(..) as $ty).wrapping_mul(0x9E37_79B9_7F4A_7C15),
                            _ => rng.u64(..keys as u64 + 1) as $ty,
                        }
                    };
                    for i in 0..keys {
                        let key = draw(&mut rng);
                        let value = i as u32;
                        match (table.entry(key, value), map.get_mut(&key)) {
                            (Some(ours), Some(theirs)) => {
                                assert_eq!(*ours, *theirs);
                                // A chain's new head.
                                *ours = value;
                                *theirs = value;
                            }
                            (None, None) => {
                                map.insert(key, value);
                            }
                            (ours, theirs) => panic!("{key}: {:?} here, {theirs:?} in the map", ours.map(|v| *v)),
                        }
                    }
                    assert_eq!(table.len(), map.len());
                    for (key, value) in &map {
                        assert_eq!(table.get(*key), Some(*value));
                    }
                    for _ in 0..keys {
                        let key = draw(&mut rng);
                        table.prefetch(key);
                        let got = table.get(key);
                        assert_eq!(got, map.get(&key).copied(), "{key}");
                        if got.is_some() { hits += 1 } else { misses += 1 }
                    }
                }
                assert!(hits > 50_000 && misses > 50_000, "{hits} hits, {misses} misses");
            }
        };
    }
    held_to_a_map!(eight_byte_keys, u64);
    held_to_a_map!(sixteen_byte_keys, u128);

    /// Two tables of the same keys do not put them in the same slots.
    #[test]
    fn each_table_has_its_own_seeds() {
        let (a, b): (KeyTable<u64>, KeyTable<u64>) = (KeyTable::with_capacity(1000), KeyTable::with_capacity(1000));
        let same = (0..1000u64).filter(|k| a.home(*k) == b.home(*k)).count();
        assert!(same < 100, "{same} of 1000 keys share a slot in two tables");
    }
}
