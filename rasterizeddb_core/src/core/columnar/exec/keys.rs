//! Rows told apart by their keys: what GROUP BY, DISTINCT and the hash
//! joins look rows up by.
//!
//! One integer is its own key. Any other key, of several columns or of
//! text, is never put together: its columns are hashed one after another
//! into a word a row ([`hash_rows`]), the word is looked up, and the rows
//! found are compared with the rows that looked, again a column at a time
//! ([`same`]). Two keys of one hash are therefore told apart, they only
//! cost more.

use std::sync::{Arc, LazyLock};

use hashbrown::HashMap;
use rasterizeddb_asm::rank::Ranks;
use rasterizeddb_asm::table::KeyTable;
use rasterizeddb_asm::{hash, probe, vec64};

use super::expr::{BE, K, eval_col, trim_pad};
use super::value::*;
use crate::simds::cpu::kernels;

/// No row, no group.
pub const NONE: u32 = u32::MAX;

/// How many lookups ahead a slot is asked for, once the table is too large
/// for the cache.
const AHEAD: usize = 12;

/// Each expression's column, the batch's own borrowed.
pub fn eval_cols<'a>(b: &'a Batch, exprs: &[BE]) -> Result<Vec<std::borrow::Cow<'a, Col>>, String> {
    exprs.iter().map(|e| eval_col(e, b)).collect()
}

// --------------------------------------------------------------- hashes

/// What keys are hashed by, drawn once a process: a client choosing the
/// keys cannot choose hashes that meet.
static BY: LazyLock<(u64, ahash::RandomState)> = LazyLock::new(|| {
    let s = ahash::RandomState::new();
    (s.hash_one(1u64) | 1, s)
});

/// The word a NULL is hashed as.
const NULL_WORD: i64 = 0x5DEE_CE66_D1CE_4E5B;

/// For each key column the dictionary last met and its strings' words.
pub type DictWords = Vec<Option<(Arc<StrVec>, Vec<i64>)>>;

fn text_word(s: &[u8], pad: bool) -> i64 {
    BY.1.hash_one(if pad { trim_pad(s) } else { s }) as i64
}

#[inline(always)]
fn wide_word(v: i128) -> i64 {
    // The high half is the low one's sign in nearly every value: folded in
    // as what it differs by, so that a decimal is its low half.
    (v as i64) ^ (((v >> 64) as i64) ^ ((v as i64) >> 63)).wrapping_mul(0x2545_F491_4F6C_DD1D)
}

/// The bits a double is told apart by: one zero, and one NaN, whose sign is
/// the processor's (`'Infinity' - 'Infinity'` has the other one).
#[inline(always)]
fn float_bits(v: f64) -> u64 {
    if v == 0.0 {
        0
    } else if v.is_nan() {
        f64::NAN.to_bits()
    } else {
        v.to_bits()
    }
}

/// A word for every row's key. Equal keys (NULLs equal, blank padding and
/// the signs of zero and NaN aside) have equal words. With `dicts`, a dictionary's
/// strings are hashed once for as long as batches share it.
pub fn hash_rows<C: AsRef<Col>>(cols: &[C], rows: usize, mut dicts: Option<&mut DictWords>) -> Vec<u64> {
    let mut out = vec![0u64; rows];
    let mut words: Vec<i64> = Vec::new();
    if let Some(d) = dicts.as_deref_mut() {
        d.resize_with(cols.len(), || None);
    }
    for (j, c) in cols.iter().enumerate() {
        let c = c.as_ref();
        words.clear();
        let direct: Option<&[i64]> = match &c.data {
            Data::I64(v) if c.nulls.is_none() => Some(v),
            Data::I64(v) => {
                words.extend_from_slice(v);
                None
            }
            Data::Bool(v) => {
                words.extend(v.iter().map(|b| *b as i64));
                None
            }
            Data::I128(v) => {
                words.extend(v.iter().map(|x| wide_word(*x)));
                None
            }
            Data::D64(v, s) => {
                let m = dec_mul(*s);
                words.extend(v.iter().map(|x| wide_word(*x as i128 * m)));
                None
            }
            // By value: 1.5 and 1.50 are one key.
            Data::Num(v) => {
                words.extend(v.iter().map(|x| {
                    let x = PgNum::trimmed(x.m, x.s);
                    wide_word(x.m) ^ (x.s as i64).rotate_right(8)
                }));
                None
            }
            Data::F64(v) => {
                words.extend(v.iter().map(|x| float_bits(*x) as i64));
                None
            }
            Data::Str(v) => {
                let pad = padded(&c.db);
                match (v.dict(), dicts.as_deref_mut()) {
                    (Some((d, codes)), Some(kept)) => {
                        let kept = &mut kept[j];
                        if !kept.as_ref().is_some_and(|(a, _)| Arc::ptr_eq(a, d)) {
                            *kept = Some((d.clone(), (0..d.len()).map(|i| text_word(d.get(i), pad)).collect()));
                        }
                        let of = &kept.as_ref().expect("just set").1;
                        words.resize(rows, 0);
                        vec64::take_i64(kernels(), of, codes, &mut words);
                    }
                    (Some((d, codes)), None) if d.len() <= rows => {
                        let of: Vec<i64> = (0..d.len()).map(|i| text_word(d.get(i), pad)).collect();
                        words.resize(rows, 0);
                        vec64::take_i64(kernels(), &of, codes, &mut words);
                    }
                    _ => words.extend((0..rows).map(|i| text_word(v.get(i), pad))),
                }
                None
            }
        };
        if let Some(n) = &c.nulls {
            words.iter_mut().zip(n).filter(|(_, n)| **n).for_each(|(w, _)| *w = NULL_WORD);
        }
        hash::mix(kernels(), &mut out, direct.unwrap_or(&words), BY.0);
    }
    out
}

/// Which rows have a NULL in any of `cols`; `None` when none has.
pub fn any_null<C: AsRef<Col>>(cols: &[C]) -> Option<Vec<bool>> {
    let mut out: Option<Vec<bool>> = None;
    for n in cols.iter().filter_map(|c| c.as_ref().nulls.as_ref()) {
        match &mut out {
            None => out = Some(n.clone()),
            Some(o) => o.iter_mut().zip(n).for_each(|(a, b)| *a |= *b),
        }
    }
    // (A computed column may say of every row that it is no NULL: NOT IN of
    // such a list is not of a list with a NULL.)
    out.filter(|n| n.iter().any(|x| *x))
}

/// Clears `ok[i]` where `a`'s row `ai[i]` and `b`'s row `bi[i]` (row `i`
/// when `bi` is `None`) differ. NULL is the same as NULL here.
pub fn same(a: &Col, ai: &[u32], b: &Col, bi: Option<&[u32]>, ok: &mut [bool]) {
    #[inline(always)]
    fn go(ai: &[u32], bi: Option<&[u32]>, ok: &mut [bool], eq: impl Fn(usize, usize) -> bool) {
        match bi {
            Some(bi) => ok.iter_mut().zip(ai).zip(bi).for_each(|((o, i), j)| *o &= eq(*i as usize, *j as usize)),
            None => ok.iter_mut().zip(ai).enumerate().for_each(|(j, (o, i))| *o &= eq(*i as usize, j)),
        }
    }
    #[inline(always)]
    fn nulls(a: &Col, ai: &[u32], b: &Col, bi: Option<&[u32]>, ok: &mut [bool], eq: impl Fn(usize, usize) -> bool) {
        if a.nulls.is_none() && b.nulls.is_none() {
            return go(ai, bi, ok, eq);
        }
        go(ai, bi, ok, |i, j| match (a.is_null(i), b.is_null(j)) {
            (false, false) => eq(i, j),
            (x, y) => x == y,
        })
    }
    match (&a.data, &b.data) {
        (Data::I64(x), Data::I64(y)) => nulls(a, ai, b, bi, ok, |i, j| x[i] == y[j]),
        (Data::D64(x, s), Data::D64(y, t)) if s == t => nulls(a, ai, b, bi, ok, |i, j| x[i] == y[j]),
        (Data::D64(..) | Data::I128(_), Data::D64(..) | Data::I128(_)) => {
            #[inline(always)]
            fn at(d: &Data, i: usize) -> i128 {
                match d {
                    Data::I128(v) => v[i],
                    Data::D64(v, s) => v[i] as i128 * dec_mul(*s),
                    _ => 0,
                }
            }
            nulls(a, ai, b, bi, ok, |i, j| at(&a.data, i) == at(&b.data, j))
        }
        (Data::Num(x), Data::Num(y)) => nulls(a, ai, b, bi, ok, |i, j| x[i].cmp_value(y[j]).is_eq()),
        (Data::Bool(x), Data::Bool(y)) => nulls(a, ai, b, bi, ok, |i, j| x[i] == y[j]),
        (Data::F64(x), Data::F64(y)) => nulls(a, ai, b, bi, ok, |i, j| float_bits(x[i]) == float_bits(y[j])),
        (Data::Str(x), Data::Str(y)) => {
            let (p, q) = (padded(&a.db), padded(&b.db));
            match (x.dict(), y.dict()) {
                (Some((d, cx)), Some((e, cy))) if Arc::ptr_eq(d, e) && !p && !q => {
                    nulls(a, ai, b, bi, ok, |i, j| cx[i] == cy[j])
                }
                _ if p || q => nulls(a, ai, b, bi, ok, |i, j| {
                    let (s, t) = (x.get(i), y.get(j));
                    (if p { trim_pad(s) } else { s }) == (if q { trim_pad(t) } else { t })
                }),
                _ => nulls(a, ai, b, bi, ok, |i, j| x.get(i) == y.get(j)),
            }
        }
        // Columns of two types hold no equal values but NULL.
        _ => nulls(a, ai, b, bi, ok, |_, _| false),
    }
}

// --------------------------------------------------------------- groups

/// The distinct keys met so far, numbered in the order they were met.
pub struct Groups {
    table: KeyTable<u64>,
    /// Groups whose hash an earlier group of another key has, by hash.
    odd: HashMap<u64, Vec<u32>, ahash::RandomState>,
    /// Each group's key columns; empty while there is no group.
    pub cols: Vec<Col>,
    /// Each group's hash.
    pub hashes: Vec<u64>,
    dicts: DictWords,
}

impl Groups {
    pub fn new(expected: usize) -> Groups {
        Groups {
            table: KeyTable::with_capacity(expected),
            odd: HashMap::with_hasher(ahash::RandomState::new()),
            cols: Vec::new(),
            hashes: Vec::new(),
            dicts: Vec::new(),
        }
    }

    pub fn len(&self) -> usize {
        self.hashes.len()
    }

    /// About what it holds.
    pub fn bytes(&self) -> usize {
        self.table.bytes() + self.hashes.capacity() * 8 + self.cols.iter().map(|c| c.data.bytes()).sum::<usize>()
    }

    /// Each row's hash by the key columns `cols`: what [`Self::of_hashed`]
    /// takes.
    pub fn hash<C: AsRef<Col>>(&mut self, cols: &[C], rows: usize) -> Vec<u64> {
        hash_rows(cols, rows, Some(&mut self.dicts))
    }

    /// Each row's group by the key columns `cols`.
    pub fn of<C: AsRef<Col>>(&mut self, cols: &[C], rows: usize) -> Vec<u32> {
        let h = hash_rows(cols, rows, Some(&mut self.dicts));
        self.of_hashed(cols, None, &h)
    }

    /// The group of each row of `cols` that `rows` names (every row, when
    /// `None`), whose hashes are `hashes`.
    pub fn of_hashed<C: AsRef<Col>>(&mut self, cols: &[C], rows: Option<&[u32]>, hashes: &[u64]) -> Vec<u32> {
        crate::core::cancel::must_turn(hashes.len() * 8);
        let before = self.len();
        let mut gid = vec![0u32; hashes.len()];
        let mut fresh: Vec<u32> = Vec::new();
        let far = self.table.len() > 8192;
        let mut last = (0u64, NONE);
        for (i, (g, h)) in gid.iter_mut().zip(hashes).enumerate() {
            if far && let Some(next) = hashes.get(i + AHEAD) {
                self.table.prefetch(*next);
            }
            if last.0 != *h || last.1 == NONE {
                let n = self.hashes.len() as u32;
                last = (*h, self.table.entry(*h, n).map_or(n, |g| *g));
                if last.1 == n {
                    self.hashes.push(*h);
                    fresh.push(rows.map_or(i as u32, |r| r[i]));
                }
            }
            *g = last.1;
        }
        self.add(cols, &fresh);
        if before == 0 && fresh.len() == hashes.len() {
            return gid;
        }
        // A row of a group's hash is the group's when the keys are equal.
        let mut ok = vec![true; gid.len()];
        for (a, b) in self.cols.iter().zip(cols) {
            same(a, &gid, b.as_ref(), rows, &mut ok);
        }
        if ok.iter().all(|x| *x) {
            return gid;
        }
        for i in (0..gid.len()).filter(|i| !ok[*i]) {
            crate::core::cancel::must_turn(256);
            let row = rows.map_or(i as u32, |r| r[i]);
            let held = self.odd.get(&hashes[i]).into_iter().flatten().copied().find(|g| {
                let mut ok = [true];
                self.cols.iter().zip(cols).for_each(|(a, b)| same(a, &[*g], b.as_ref(), Some(&[row]), &mut ok));
                ok[0]
            });
            gid[i] = held.unwrap_or_else(|| {
                let n = self.hashes.len() as u32;
                self.hashes.push(hashes[i]);
                self.odd.entry(hashes[i]).or_default().push(n);
                self.add(cols, &[row]);
                n
            });
        }
        gid
    }

    /// The rows `fresh` of `cols` as the newest groups' keys.
    fn add<C: AsRef<Col>>(&mut self, cols: &[C], fresh: &[u32]) {
        if fresh.is_empty() {
            return;
        }
        let new = cols.iter().map(|c| c.as_ref().gather(fresh));
        if self.cols.is_empty() {
            self.cols = new.collect();
        } else {
            self.cols.iter_mut().zip(new).for_each(|(a, b)| a.append(&b));
        }
    }
}

// --------------------------------------------------------------- tables

/// Integer keys, each with the first row that has it.
pub struct IntTable {
    heads: Heads,
    /// The smallest key, and a bit for each from it to the largest, where
    /// they lie close enough for that: what [`Self::contains`] asks.
    set: Option<(i64, Vec<u32>)>,
    range: Option<(i64, i64)>,
    rows: usize,
}

/// How a key's first row is found.
enum Heads {
    /// In an array, by the key's distance from the smallest.
    Dense(i64, Vec<u32>),
    /// By the key's number among the keys in order ([`Ranks`]): the row
    /// itself where the rows are in that order, else its place in the list
    /// of first rows.
    Rank(Ranks, Option<Vec<u32>>),
    /// In a hash table: the keys lie too far apart.
    Sparse(KeyTable<u64>),
}

/// Keys from which on their numbers pay for being counted.
const MANY: usize = 4096;

impl IntTable {
    /// A table of the keys `v`, those of NULL rows aside, and whether each
    /// key is there once. With `next`, after every row the next one with its
    /// key is noted there, so that a key's rows are a chain in row order.
    pub fn new(v: &[i64], nulls: Option<&[bool]>, mut next: Option<&mut [u32]>) -> (IntTable, bool) {
        let (lo, hi) = match nulls {
            None => vec64::min_max(kernels(), v),
            Some(n) => v
                .iter()
                .zip(n)
                .filter(|(_, n)| !**n)
                .fold((i64::MAX, i64::MIN), |(lo, hi), (k, _)| (lo.min(*k), hi.max(*k))),
        };
        if lo > hi {
            let heads = Heads::Sparse(KeyTable::with_capacity(0));
            return (IntTable { heads, set: None, range: None, rows: 0 }, true);
        }
        let span = hi as i128 - lo as i128 + 1;
        let n = v.len() as i128;
        // At most 32 MiB of bits and no more than a few lines a key, or
        // eight bytes a key however many there are.
        let bits = span <= (n * 1024 + 65_536).min(1 << 28) || span <= n * 64;
        let held = |i: &usize| !nulls.is_some_and(|n| n[*i]);
        let mut unique = true;
        let mut note = |was: u32, i: usize| {
            if was != NONE {
                unique = false;
                if let Some(next) = &mut next {
                    next[i] = was;
                }
            }
        };
        // (From the last row to the first, so that the chains are in order.)
        let rows = (0..v.len()).rev().filter(held);
        let mut set = None;
        let heads = if v.len() >= MANY && span <= n * 128 {
            let mut ranks = Ranks::over(lo, hi);
            rows.clone().for_each(|i| ranks.add(v[i]));
            set = Some((lo, ranks.bits()));
            ranks.seal();
            let in_order = nulls.is_none() && ranks.len() == v.len() && vec64::ascending(kernels(), v);
            let first = (!in_order).then(|| {
                let mut first = vec![NONE; ranks.len()];
                rows.for_each(|i| note(std::mem::replace(&mut first[ranks.rank(v[i]) as usize], i as u32), i));
                first
            });
            Heads::Rank(ranks, first)
        } else if span <= n * 4 + 1024 {
            let mut first = vec![NONE; span as usize];
            rows.for_each(|i| note(std::mem::replace(&mut first[v[i].wrapping_sub(lo) as u64 as usize], i as u32), i));
            Heads::Dense(lo, first)
        } else {
            let mut t = KeyTable::with_capacity(v.len());
            for i in rows {
                if let Some(head) = t.entry(v[i] as u64, i as u32) {
                    note(std::mem::replace(head, i as u32), i);
                }
            }
            Heads::Sparse(t)
        };
        if bits && set.is_none() {
            let mut words = vec![0u32; (span as usize).div_ceil(32)];
            for i in (0..v.len()).filter(held) {
                let at = v[i].wrapping_sub(lo) as u64 as usize;
                words[at / 32] |= 1 << (at % 32);
            }
            set = Some((lo, words));
        }
        (IntTable { heads, set, range: Some((lo, hi)), rows: v.len() }, unique)
    }

    /// The range its keys lie in; `None` without a key.
    pub fn range(&self) -> Option<(i64, i64)> {
        self.range
    }

    /// How many rows it was made over: what tests are ordered by.
    pub fn len(&self) -> usize {
        self.rows
    }

    /// Each key's first row ([`NONE`]: none).
    pub fn heads(&self, keys: &[i64]) -> Vec<u32> {
        let mut out = vec![NONE; keys.len()];
        match &self.heads {
            Heads::Dense(lo, first) => probe::lookup(kernels(), keys, *lo, first, &mut out),
            Heads::Rank(ranks, first) => {
                ranks.lookup(kernels(), keys, &mut out);
                if let Some(first) = first {
                    out.iter_mut().filter(|o| **o != NONE).for_each(|o| *o = first[*o as usize]);
                }
            }
            Heads::Sparse(t) => look_up(t, keys.len(), |i| keys[i] as u64, &mut out),
        }
        out
    }

    /// Bit `i` set when the table has key `i`.
    pub fn contains(&self, keys: &[i64], out: &mut [u64]) {
        match (&self.set, &self.heads) {
            (Some((lo, set)), _) => probe::member(kernels(), keys, *lo, set, out),
            (None, Heads::Dense(lo, first)) => probe::contains(kernels(), keys, *lo, first, out),
            (None, Heads::Rank(ranks, _)) => {
                for (o, k) in out.iter_mut().zip(keys.chunks(64)) {
                    *o = k.iter().enumerate().fold(0, |m, (i, k)| m | ((ranks.rank(*k) != NONE) as u64) << i);
                }
            }
            (None, Heads::Sparse(t)) => {
                for (o, k) in out.iter_mut().zip(keys.chunks(64)) {
                    *o = k.iter().enumerate().fold(0, |m, (i, k)| m | (t.get(*k as u64).is_some() as u64) << i);
                }
            }
        }
    }
}

/// `out[i]` the value of key `key(i)`, when `table` has it.
#[inline(always)]
fn look_up(table: &KeyTable<u64>, n: usize, key: impl Fn(usize) -> u64, out: &mut [u32]) {
    let far = table.len() > 8192;
    for (i, o) in out.iter_mut().enumerate().take(n) {
        if far && i + AHEAD < n {
            table.prefetch(key(i + AHEAD));
        }
        *o = table.get(key(i)).unwrap_or(NONE);
    }
}

enum Found {
    /// One integer key.
    Int(Arc<IntTable>),
    /// Several integer keys whose combinations can be numbered: the numbers,
    /// and each column's least value and how far its values reach.
    Packed(IntTable, Vec<(i64, u64)>),
    /// Any other: the rows' hashes, and the key columns.
    Hash(KeyTable<u64>, Vec<KeyCol>),
}

/// A key column: the batch's own, or a computed one.
enum KeyCol {
    At(usize),
    Own(Col),
}

impl KeyCol {
    /// The column, of the batch `build` the table was made over.
    fn of<'a>(&'a self, build: &'a Batch) -> &'a Col {
        match self {
            KeyCol::At(i) => &build.cols[*i],
            KeyCol::Own(c) => c,
        }
    }
}

/// A batch's rows by their join keys: the first row of each key, and after
/// every row the next with its key. A row with a NULL in its key is in
/// neither.
pub struct RowTable {
    found: Found,
    next: Vec<u32>,
    /// No two rows have one key (or one hash).
    pub unique: bool,
    /// The rows with a NULL key column; `None` when none has.
    pub nulls: Option<Vec<bool>>,
}

/// Each row's number among the combinations of `cols`' values, -1 for one
/// with a value outside its column's part.
fn place<C: AsRef<Col>>(cols: &[C], parts: &[(i64, u64)], rows: usize) -> Option<Vec<i64>> {
    let mut at = vec![0i64; rows];
    for (c, (lo, span)) in cols.iter().zip(parts) {
        let Data::I64(v) = &c.as_ref().data else { return None };
        vec64::place(kernels(), &mut at, v, *lo, *span);
    }
    Some(at)
}

/// The parts for [`place`], of two or more integer columns whose
/// combinations are few enough to number.
fn parts_of<C: AsRef<Col>>(cols: &[C], rows: usize) -> Option<Vec<(i64, u64)>> {
    if cols.len() < 2 || rows == 0 {
        return None;
    }
    let mut all = 1u128;
    cols.iter()
        .map(|c| {
            let Data::I64(v) = &c.as_ref().data else { return None };
            let (lo, hi) = vec64::min_max(kernels(), v);
            let span = u64::try_from(hi as i128 - lo as i128 + 1).ok()?;
            all = all.checked_mul(span as u128).filter(|a| *a < 1 << 62)?;
            Some((lo, span))
        })
        .collect()
}

/// The pairs of rows with equal keys, by probe row.
pub struct Pairs {
    pub probe: Vec<u32>,
    pub build: Vec<u32>,
}

/// The most pairs handed on at a time.
pub const PAIRS: usize = 1 << 16;

/// The pairs to hand on at a time when `columns` columns are gathered for
/// them: some megabytes, however many columns there are.
pub fn lot(columns: usize) -> usize {
    ((8 << 20) / (columns.max(1) * 16)).clamp(1024, PAIRS)
}

fn int_key(keys: &[BE]) -> bool {
    matches!(keys, [BE { ty: Ty::Int | Ty::Date | Ty::Ts, .. }])
}

impl RowTable {
    /// About what it holds.
    pub fn bytes(&self) -> usize {
        let own = match &self.found {
            Found::Hash(_, own) => own.iter().map(|c| if let KeyCol::Own(c) = c { c.data.bytes() } else { 0 }).sum(),
            Found::Int(_) | Found::Packed(..) => 0,
        };
        self.next.len() * 16 + self.nulls.as_ref().map_or(0, Vec::len) + own
    }

    pub fn new(b: &Batch, keys: &[BE]) -> Result<RowTable, String> {
        let cols = eval_cols(b, keys)?;
        let nulls = any_null(&cols);
        let mut next = vec![NONE; b.rows];
        let mut unique = true;
        let found = match &cols[..] {
            [c] if int_key(keys) && let Data::I64(v) = &c.data => {
                let (t, once) = IntTable::new(v, nulls.as_deref(), Some(&mut next));
                unique = once;
                Found::Int(Arc::new(t))
            }
            _ if let Some(parts) = parts_of(&cols, b.rows)
                && let Some(at) = place(&cols, &parts, b.rows) =>
            {
                let (t, once) = IntTable::new(&at, nulls.as_deref(), Some(&mut next));
                unique = once;
                Found::Packed(t, parts)
            }
            _ => {
                let h = hash_rows(&cols, b.rows, None);
                let mut t: KeyTable<u64> = KeyTable::with_capacity(b.rows);
                // Back to front, so that a key's chain is in row order.
                for i in (0..b.rows).rev().filter(|i| !nulls.as_ref().is_some_and(|n| n[*i])) {
                    if i % 1024 == 0 {
                        crate::core::cancel::turn(1024 * 16)?;
                    }
                    if let Some(head) = t.entry(h[i], i as u32) {
                        next[i] = std::mem::replace(head, i as u32);
                        unique = false;
                    }
                }
                let cols = keys
                    .iter()
                    .zip(cols)
                    .map(|(k, c)| match k.k {
                        K::Col(i) => KeyCol::At(i),
                        _ => KeyCol::Own(c.into_owned()),
                    })
                    .collect();
                Found::Hash(t, cols)
            }
        };
        Ok(RowTable { found, next, unique, nulls })
    }

    /// The table of one integer key, for a scan to test its rows by.
    pub fn ints(&self) -> Option<&Arc<IntTable>> {
        match &self.found {
            Found::Int(t) => Some(t),
            Found::Packed(..) | Found::Hash(..) => None,
        }
    }

    /// Whether the rows of a chain all have one key, not only one hash;
    /// `build` is the batch the table was made over. Looks at every row that
    /// has another after it: to be asked once.
    pub fn exact(&self, build: &Batch) -> bool {
        let Found::Hash(_, own) = &self.found else { return true };
        let (at, after): (Vec<u32>, Vec<u32>) =
            self.next.iter().enumerate().filter(|(_, n)| **n != NONE).map(|(i, n)| (i as u32, *n)).unzip();
        let mut ok = vec![true; at.len()];
        for o in own {
            let c = o.of(build);
            same(c, &at, c, Some(&after), &mut ok);
        }
        ok.iter().all(|x| *x)
    }

    /// The rows of `probe` paired with those of `build` (the batch the
    /// table was made over) that have the same key. For tables whose keys
    /// repeat little: [`RowTable::each_pairs`] is for the others.
    pub fn pairs(&self, build: &Batch, probe: &Batch, keys: &[BE]) -> Result<Pairs, String> {
        let mut out = Pairs { probe: Vec::new(), build: Vec::new() };
        self.each_pairs(build, probe, keys, PAIRS, &|_| false, &mut |pi, bi, _| {
            if out.probe.is_empty() {
                out = Pairs { probe: pi, build: bi };
            } else {
                out.probe.extend(pi);
                out.build.extend(bi);
            }
            Ok(())
        })?;
        Ok(out)
    }

    /// Hands on the pairs of `probe`'s rows with `build`'s of the same key,
    /// by probe row, at most `lot` at a time (but at most one a probe row where
    /// no key repeats): a few keys with many rows on both sides make more
    /// pairs than there is memory for. With each lot
    /// comes the probe row before which every row has had all its pairs; the
    /// last lot, which may be empty, comes with the number of rows. Rows whose
    /// first candidate `skip` names are left out. The answer: the probe rows
    /// with a NULL in their key.
    pub fn each_pairs(
        &self,
        build: &Batch,
        probe: &Batch,
        keys: &[BE],
        lot: usize,
        skip: &dyn Fn(u32) -> bool,
        f: &mut dyn FnMut(Vec<u32>, Vec<u32>, usize) -> Result<(), String>,
    ) -> Result<Option<Vec<bool>>, String> {
        let cols = eval_cols(probe, keys)?;
        let (heads, nulls) = self.heads(&cols, probe.rows);
        let mut hand = |mut pi: Vec<u32>, mut bi: Vec<u32>, done: usize| {
            if let Some(ok) = self.alike(build, &cols, &pi, &bi) {
                keep(&ok, &mut pi, &mut bi);
            }
            f(pi, bi, done)
        };
        let (mut pi, mut bi): (Vec<u32>, Vec<u32>) = (Vec::new(), Vec::new());
        if self.unique {
            probe::hits(kernels(), &heads, &mut pi, &mut bi);
        } else {
            for (i, h) in heads.iter().enumerate() {
                let mut j = *h;
                if j == NONE || skip(j) {
                    continue;
                }
                let mut met = 0usize;
                while j != NONE {
                    if pi.len() >= lot {
                        super::room::check()?;
                        let next = || Vec::with_capacity(lot);
                        hand(std::mem::replace(&mut pi, next()), std::mem::replace(&mut bi, next()), i)?;
                    }
                    met += 1;
                    if met % 1024 == 0 {
                        crate::core::cancel::turn(1024 * 8)?;
                    }
                    pi.push(i as u32);
                    bi.push(j);
                    j = self.next[j as usize];
                }
                crate::core::cancel::turn(8 + 8 * (met % 1024))?;
            }
        }
        hand(pi, bi, probe.rows)?;
        Ok(nulls)
    }

    /// Which probe rows have a build row of their keys that passes `test`
    /// (the pairs' places on both sides): each row's candidates are tried
    /// one after another, and no further than the first that does.
    pub fn any(
        &self,
        build: &Batch,
        probe: &Batch,
        keys: &[BE],
        test: &mut dyn FnMut(&[u32], &[u32]) -> Result<Vec<bool>, String>,
    ) -> Result<(Vec<bool>, Option<Vec<bool>>), String> {
        let cols = eval_cols(probe, keys)?;
        let (heads, nulls) = self.heads(&cols, probe.rows);
        let mut found = vec![false; probe.rows];
        let mut passing = |pi: &[u32], bi: &[u32], found: &mut [bool]| -> Result<Vec<bool>, String> {
            super::room::check()?;
            let mut ok = test(pi, bi)?;
            if let Some(alike) = self.alike(build, &cols, pi, bi) {
                ok.iter_mut().zip(alike).for_each(|(o, a)| *o &= a);
            }
            pi.iter().zip(&ok).filter(|(_, ok)| **ok).for_each(|(i, _)| found[*i as usize] = true);
            Ok(ok)
        };
        let (mut pi, mut bi): (Vec<u32>, Vec<u32>) = (Vec::new(), Vec::new());
        probe::hits(kernels(), &heads, &mut pi, &mut bi);
        let mut round = 0;
        while !pi.is_empty() {
            // A few rows with many candidates each: many of those at once.
            round += 1;
            crate::core::cancel::turn(pi.len() * 16)?;
            if round == 8 && !self.unique {
                let (mut p, mut b) = (Vec::new(), Vec::new());
                for (i, h) in pi.iter().zip(&bi) {
                    let mut j = *h;
                    while j != NONE {
                        p.push(*i);
                        b.push(j);
                        j = self.next[j as usize];
                        if p.len() == PAIRS {
                            passing(&p, &b, &mut found)?;
                            p.clear();
                            b.clear();
                            if found[*i as usize] {
                                break;
                            }
                        }
                    }
                }
                passing(&p, &b, &mut found)?;
                break;
            }
            let ok = passing(&pi, &bi, &mut found)?;
            if self.unique {
                break;
            }
            let mut n = 0;
            for k in 0..pi.len() {
                let next = self.next[bi[k] as usize];
                (pi[n], bi[n]) = (pi[k], next);
                n += (!ok[k] && next != NONE) as usize;
            }
            pi.truncate(n);
            bi.truncate(n);
        }
        Ok((found, nulls))
    }

    /// Which pairs' keys are the same, where the table goes by their hash.
    fn alike<C: AsRef<Col>>(&self, build: &Batch, cols: &[C], pi: &[u32], bi: &[u32]) -> Option<Vec<bool>> {
        let Found::Hash(_, own) = &self.found else { return None };
        let mut ok = vec![true; pi.len()];
        for (o, c) in own.iter().zip(cols) {
            same(o.of(build), bi, c.as_ref(), Some(pi), &mut ok);
        }
        Some(ok)
    }

    /// Each row's first candidate, and the rows with a NULL key.
    fn heads(&self, cols: &[std::borrow::Cow<'_, Col>], rows: usize) -> (Vec<u32>, Option<Vec<bool>>) {
        let nulls = any_null(cols);
        let mut heads = match &self.found {
            Found::Int(t) => match cols {
                [c] if let Data::I64(v) = &c.data => t.heads(v),
                _ => vec![NONE; rows],
            },
            Found::Packed(t, parts) => match place(cols, parts, rows) {
                Some(at) => t.heads(&at),
                None => vec![NONE; rows],
            },
            Found::Hash(t, _) => {
                let h = hash_rows(cols, rows, None);
                let mut out = vec![NONE; rows];
                look_up(t, h.len(), |i| h[i], &mut out);
                out
            }
        };
        if let Some(n) = &nulls {
            heads.iter_mut().zip(n).filter(|(_, n)| **n).for_each(|(h, _)| *h = NONE);
        }
        (heads, nulls)
    }
}

/// Leaves the pairs where `ok` is true.
pub fn keep(ok: &[bool], a: &mut Vec<u32>, b: &mut Vec<u32>) {
    if ok.iter().all(|x| *x) {
        return;
    }
    let mut n = 0;
    for (i, k) in ok.iter().enumerate() {
        a[n] = a[i];
        b[n] = b[i];
        n += *k as usize;
    }
    a.truncate(n);
    b.truncate(n);
}

#[cfg(test)]
mod tests {
    use super::*;

    fn texts(rows: usize, of: impl Fn(usize) -> Option<String>) -> Batch {
        let db = crate::core::db_type::DbType::STRING;
        let mut b = ColBuilder::new(Ty::Str, db, rows);
        (0..rows).for_each(|i| b.push(&of(i).map_or(Scalar::Null, |t| Scalar::Str(t.into_bytes()))));
        Batch::new(vec![b.finish()], rows)
    }

    /// Text keys found by their hash: the rows of a chain have one key, so
    /// its first row tells of the others, and what was matched is not
    /// matched again.
    #[test]
    fn a_text_key_with_many_rows_is_matched_once() {
        let left = texts(5000, |i| (i % 7 != 0).then(|| format!("key {}", i % 4)));
        let right = texts(5000, |i| Some(format!("key {}", i % 5)));
        let key = [BE::col(0, Ty::Str, crate::core::db_type::DbType::STRING)];
        let table = RowTable::new(&left, &key).unwrap();
        assert!(!table.unique && table.exact(&left));
        let matched = std::cell::RefCell::new(vec![false; left.rows]);
        let mut pairs = 0;
        let nulls = table
            .each_pairs(&left, &right, &key, 1024, &|l| matched.borrow()[l as usize], &mut |_, li, _| {
                assert!(li.len() <= 1024);
                pairs += li.len();
                li.iter().for_each(|l| matched.borrow_mut()[*l as usize] = true);
                Ok(())
            })
            .unwrap();
        assert!(nulls.is_none());
        let want: Vec<bool> = (0..left.rows).map(|i| i % 7 != 0).collect();
        assert_eq!(*matched.borrow(), want);
        // (Of the first lots only: not five thousand times five thousand.)
        assert!(pairs < 10 * left.rows, "{pairs} pairs");
    }

    /// Every NaN is one key, and both zeros are one.
    #[test]
    fn a_nan_is_one_key_whatever_its_bits() {
        let v = vec![f64::NAN, -f64::NAN, f64::from_bits(f64::NAN.to_bits() | 1), 0.0, -0.0, 1.0];
        let col = Col { ty: Ty::F64, db: crate::core::db_type::DbType::F64, data: Data::F64(v), nulls: None };
        let h = hash_rows(&[&col], 6, None);
        assert!(h[0] == h[1] && h[1] == h[2] && h[3] == h[4] && h[0] != h[3] && h[3] != h[5]);
        let mut ok = vec![true; 6];
        same(&col, &[1, 2, 0, 4, 3, 0], &col, None, &mut ok);
        assert_eq!(ok, [true, true, true, true, true, false]);
    }

    /// A column that says of every row that it is no NULL has none.
    #[test]
    fn no_null_among_many_that_are_none() {
        let mut b = texts(3, |i| Some(i.to_string()));
        b.cols[0].nulls = Some(vec![false; 3]);
        assert!(any_null(&b.cols).is_none());
        b.cols[0].nulls = Some(vec![false, true, false]);
        assert_eq!(any_null(&b.cols), Some(vec![false, true, false]));
    }
}
