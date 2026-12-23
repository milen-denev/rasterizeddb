//! Rows deleted from row groups that keep their bytes.
//!
//! A `DELETE` of some of a group's rows writes which ones into the manifest,
//! with the transaction that deleted them ([`super::group::KIND_MARKS`]). A
//! mark is judged as a row's `xmax` is: the row is gone for a snapshot that
//! sees that transaction committed, and there for any other, so a rollback
//! has nothing to take back.

use std::sync::Arc;

use crate::core::mvcc::transaction::{FROZEN_TX, NO_TX};
use crate::core::mvcc::Visibility;

/// Some rows of a row group, by their numbers in it.
#[derive(Clone, Debug)]
pub enum Rows {
    /// Few of them, ascending.
    List(Vec<u32>),
    /// A bit for each row of the group.
    Bits(Vec<u64>),
}

/// Two sets are equal when they name the same rows, however each is kept.
impl PartialEq for Rows {
    fn eq(&self, other: &Rows) -> bool {
        self.iter().eq(other.iter())
    }
}

impl Rows {
    /// `rows`, ascending and each once, of a group of `of` rows.
    pub fn new(rows: Vec<u32>, of: u32) -> Rows {
        if rows.len() <= of as usize / 32 {
            return Rows::List(rows);
        }
        let mut bits = vec![0u64; (of as usize).div_ceil(64)];
        for r in rows {
            bits[r as usize / 64] |= 1 << (r % 64);
        }
        Rows::Bits(bits)
    }

    pub fn len(&self) -> usize {
        match self {
            Rows::List(rows) => rows.len(),
            Rows::Bits(bits) => count(bits),
        }
    }

    pub fn is_empty(&self) -> bool {
        self.iter().next().is_none()
    }

    pub fn contains(&self, row: u32) -> bool {
        match self {
            Rows::List(rows) => rows.binary_search(&row).is_ok(),
            Rows::Bits(bits) => bit(bits, row as usize),
        }
    }

    pub fn iter(&self) -> Box<dyn Iterator<Item = u32> + '_> {
        match self {
            Rows::List(rows) => Box::new(rows.iter().copied()),
            Rows::Bits(bits) => Box::new(set(bits)),
        }
    }

    /// Sets the bit of each of them in `bits`, which has one for every row.
    fn or_into(&self, bits: &mut [u64]) {
        match self {
            Rows::List(rows) => rows.iter().for_each(|r| bits[*r as usize / 64] |= 1 << (r % 64)),
            Rows::Bits(more) => bits.iter_mut().zip(more).for_each(|(b, m)| *b |= m),
        }
    }

    /// These and `more`, of a group of `of` rows.
    fn with(&self, more: &Rows, of: u32) -> Rows {
        let mut bits = vec![0u64; (of as usize).div_ceil(64)];
        self.or_into(&mut bits);
        more.or_into(&mut bits);
        Rows::of_bits(bits, of)
    }

    /// The rows whose bits are set, of a group of `of`.
    fn of_bits(bits: Vec<u64>, of: u32) -> Rows {
        if count(&bits) <= of as usize / 32 { Rows::List(set(&bits).collect()) } else { Rows::Bits(bits) }
    }
}

/// Whether `row`'s bit is set.
pub fn bit(bits: &[u64], row: usize) -> bool {
    bits.get(row / 64).is_some_and(|w| w >> (row % 64) & 1 == 1)
}

/// How many bits are set.
pub fn count(bits: &[u64]) -> usize {
    bits.iter().map(|w| w.count_ones() as usize).sum()
}

/// The numbers of the bits that are set, ascending.
fn set(bits: &[u64]) -> impl Iterator<Item = u32> + '_ {
    bits.iter().enumerate().flat_map(|(i, word)| {
        let mut left = *word;
        std::iter::from_fn(move || {
            if left == 0 {
                return None;
            }
            let at = left.trailing_zeros();
            left &= left - 1;
            Some(i as u32 * 64 + at)
        })
    })
}

/// The rows of one group that transactions deleted, by transaction.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Marks {
    /// Ascending by transaction; a row may be in several, when all but the
    /// last came to nothing.
    sets: Vec<(u64, Arc<Rows>)>,
}

impl Marks {
    pub fn sets(&self) -> &[(u64, Arc<Rows>)] {
        &self.sets
    }

    pub fn is_empty(&self) -> bool {
        self.sets.is_empty()
    }

    /// Adds `rows` of a group of `of` as deleted by `tx`, to those it deleted
    /// before.
    pub fn add(&mut self, tx: u64, rows: Rows, of: u32) {
        match self.sets.binary_search_by_key(&tx, |(t, _)| *t) {
            Ok(at) => {
                let both = self.sets[at].1.with(&rows, of);
                self.sets[at].1 = Arc::new(both);
            }
            Err(at) => self.sets.insert(at, (tx, Arc::new(rows))),
        }
    }

    /// These, but for those of the transactions `left_out` says yes to.
    pub fn without(&self, left_out: impl Fn(u64) -> bool) -> Marks {
        Marks { sets: self.sets.iter().filter(|(tx, _)| !left_out(*tx)).cloned().collect() }
    }

    /// [`Self::without`], those of the transactions `settled` says yes to made
    /// one: gone for everyone. Of a group of `of` rows.
    pub fn folded(&self, of: u32, left_out: impl Fn(u64) -> bool, settled: impl Fn(u64) -> bool) -> Marks {
        let mut out = self.without(|tx| left_out(tx) || settled(tx));
        if let Some(bits) = self.of_those(of, &settled) {
            out.add(FROZEN_TX, Rows::of_bits(bits, of), of);
        }
        out
    }

    /// The rows some transaction `counts` says yes to has marked: a bit for
    /// each of the group's `of`. `None` for no such transaction.
    pub fn of_those(&self, of: u32, mut counts: impl FnMut(u64) -> bool) -> Option<Vec<u64>> {
        let mut bits: Option<Vec<u64>> = None;
        for (tx, rows) in &self.sets {
            if counts(*tx) {
                rows.or_into(bits.get_or_insert_with(|| vec![0u64; (of as usize).div_ceil(64)]));
            }
        }
        bits
    }

    /// The rows that are gone for `visibility`, of a group of `of` rows that
    /// `created_tx` added: a bit for each. `None` when none is. This is the
    /// one rule; no reader works it out for itself.
    pub fn gone(&self, created_tx: u64, of: u32, visibility: &Visibility) -> Option<Arc<Vec<u64>>> {
        self.of_those(of, |tx| deleted_for(created_tx, tx, visibility)).map(Arc::new)
    }
}

/// 0: not asked yet; 1: on; 2: off.
static ON: std::sync::atomic::AtomicU8 = std::sync::atomic::AtomicU8::new(0);

/// Whether a `DELETE` notes the rows it takes out of a row group, or writes
/// the group again without them, as before 1.2.10 (`analytics.delete_marks`,
/// `RDB_COLUMN_ONLY_DELETE_MARKS=0` at start). Rows noted so are left out of
/// every read either way.
pub fn enabled() -> bool {
    match ON.load(std::sync::atomic::Ordering::Relaxed) {
        1 => true,
        2 => false,
        _ => {
            let on = !std::env::var("RDB_COLUMN_ONLY_DELETE_MARKS").is_ok_and(|v| matches!(v.trim(), "0" | "off" | "false"));
            set_enabled(on);
            on
        }
    }
}

pub fn set_enabled(on: bool) {
    ON.store(if on { 1 } else { 2 }, std::sync::atomic::Ordering::Relaxed);
}

/// Whether `visibility` sees that `tx` deleted something of a group it sees,
/// which `created_tx` added.
pub fn deleted_for(created_tx: u64, tx: u64, visibility: &Visibility) -> bool {
    // (One is no transaction to ask about: gone for everyone.)
    tx == FROZEN_TX || (tx != NO_TX && !visibility.visible(false, created_tx, tx))
}

// ---------------------------------------------------------------- on disk

/// How the rows of a record are written.
const FORM_LIST: u8 = 0;
const FORM_BITS: u8 = 1;

/// Writes `rows` of a group of `of`: the form, how many, and the numbers (the
/// first as it is, each other by how far it is behind the one before) or a
/// bit a row, whichever is shorter.
pub(super) fn encode(rows: &Rows, of: u32, out: &mut Vec<u8>) {
    let bitmap = (of as usize).div_ceil(8);
    let mut list = Vec::new();
    let mut last = 0u32;
    for r in rows.iter() {
        let mut v = r - last;
        last = r;
        while v >= 0x80 {
            list.push(v as u8 | 0x80);
            v >>= 7;
        }
        list.push(v as u8);
        if list.len() >= bitmap {
            break;
        }
    }
    let n = (rows.len() as u32).to_le_bytes();
    if list.len() < bitmap {
        out.push(FORM_LIST);
        out.extend_from_slice(&n);
        out.extend_from_slice(&list);
        return;
    }
    out.push(FORM_BITS);
    out.extend_from_slice(&n);
    let at = out.len();
    out.resize(at + bitmap, 0);
    for r in rows.iter() {
        out[at + r as usize / 8] |= 1 << (r % 8);
    }
}

/// Reads what [`encode`] wrote for a group of `of` rows; anything else is
/// refused.
pub(super) fn decode(bytes: &[u8], of: u32) -> Result<Rows, String> {
    let bad = || "a record of deleted rows is damaged".to_string();
    let (head, body) = bytes.split_at_checked(5).ok_or_else(bad)?;
    let n = u32::from_le_bytes(head[1..5].try_into().unwrap());
    if n == 0 || n > of {
        return Err(bad());
    }
    let mut rows: Vec<u32> = Vec::with_capacity(n as usize);
    match head[0] {
        FORM_LIST => {
            let mut at = 0;
            let mut last = 0u64;
            while at < body.len() {
                let mut v = 0u64;
                let mut shift = 0;
                loop {
                    let b = *body.get(at).ok_or_else(bad)?;
                    at += 1;
                    v |= ((b & 0x7f) as u64) << shift;
                    if b & 0x80 == 0 {
                        break;
                    }
                    shift += 7;
                    if shift > 28 {
                        return Err(bad());
                    }
                }
                // (No row twice.)
                if v == 0 && !rows.is_empty() {
                    return Err(bad());
                }
                last += v;
                if last >= of as u64 || rows.len() == n as usize {
                    return Err(bad());
                }
                rows.push(last as u32);
            }
        }
        FORM_BITS => {
            if body.len() != (of as usize).div_ceil(8) {
                return Err(bad());
            }
            for (i, b) in body.iter().enumerate() {
                for k in (0..8u32).filter(|k| b >> k & 1 == 1) {
                    let r = i as u32 * 8 + k;
                    if r >= of || rows.len() == n as usize {
                        return Err(bad());
                    }
                    rows.push(r);
                }
            }
        }
        f => return Err(format!("unknown form {f} of a record of deleted rows")),
    }
    if rows.len() != n as usize {
        return Err(bad());
    }
    Ok(Rows::new(rows, of))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rows_round_trip_in_the_shorter_form() {
        for of in [1u32, 64, 1024, 122_880] {
            for step in [1u32, 2, 7, 9, 130, 20_000] {
                let rows: Vec<u32> = (0..of).step_by(step as usize).collect();
                let set = Rows::new(rows.clone(), of);
                assert_eq!(set.len(), rows.len());
                let mut bytes = Vec::new();
                encode(&set, of, &mut bytes);
                let list: usize = rows.iter().scan(0, |last, r| {
                    let v = r - std::mem::replace(last, *r);
                    Some(if v < 0x80 { 1 } else if v < 0x4000 { 2 } else { 3 })
                }).sum();
                assert_eq!(bytes.len(), 5 + list.min((of as usize).div_ceil(8)), "{of} {step}");
                let back = decode(&bytes, of).unwrap();
                assert_eq!(back, set);
                assert_eq!(back.iter().collect::<Vec<_>>(), rows);
                assert!(rows.iter().all(|r| back.contains(*r)));
                // Cut or lengthened, it is refused.
                assert!(decode(&bytes[..bytes.len() - 1], of).is_err());
                bytes.push(0);
                assert!(decode(&bytes, of).is_err(), "{of} {step}");
            }
        }
    }

    #[test]
    fn damaged_rows_are_refused() {
        let list = |n: u32, body: &[u8]| {
            let mut b = vec![FORM_LIST];
            b.extend_from_slice(&n.to_le_bytes());
            b.extend_from_slice(body);
            b
        };
        assert!(decode(&list(2, &[3, 4]), 100).is_ok());
        assert!(decode(&list(0, &[]), 100).is_err(), "no row");
        assert!(decode(&list(1, &[3, 4]), 100).is_err(), "more than said");
        assert!(decode(&list(3, &[3, 4]), 100).is_err(), "fewer than said");
        assert!(decode(&list(2, &[3, 0]), 100).is_err(), "one twice");
        assert!(decode(&list(1, &[100]), 100).is_err(), "past the last row");
        assert!(decode(&list(1, &[0x80]), 100).is_err(), "cut");
        assert!(decode(&list(1, &[0xff, 0xff, 0xff, 0xff, 0xff, 1]), 100).is_err(), "too long a number");
        assert!(decode(&[2, 1, 0, 0, 0, 1], 100).is_err(), "unknown form");
        assert!(decode(&[FORM_BITS, 1, 0, 0, 0, 0b10], 1).is_err(), "a bit past the last row");
        assert!(decode(&[1, 0], 100).is_err());
    }

    #[test]
    fn marks_of_one_transaction_add_up() {
        let mut m = Marks::default();
        m.add(9, Rows::new(vec![1], 100), 100);
        m.add(5, Rows::new(vec![2], 100), 100);
        m.add(9, Rows::new(vec![0, 1, 7], 100), 100);
        assert_eq!(m.sets().iter().map(|(t, r)| (*t, r.iter().collect::<Vec<_>>())).collect::<Vec<_>>(), [(5, vec![2]), (9, vec![0, 1, 7])]);
        assert_eq!(m.of_those(100, |tx| tx == 9).map(|b| set(&b).collect::<Vec<_>>()), Some(vec![0, 1, 7]));
        assert_eq!(m.of_those(100, |_| false), None);
    }
}
