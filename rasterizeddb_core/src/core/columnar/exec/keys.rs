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

#[inline(always)]
fn float_bits(v: f64) -> u64 {
    if v == 0.0 { 0 } else { v.to_bits() }
}

/// A word for every row's key. Equal keys (NULLs equal, blank padding and
/// the sign of zero aside) have equal words. With `dicts`, a dictionary's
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
            Data::F64(v) => {
                words.extend(v.iter().map(|x| float_bits(*x) as i64));
                None
            }
            Data::Str(v) => {
                let pad = padded(&c.db);
                match (v.dict(), dicts.as_deref_mut()) {
                    // (Not a join's shared column: as long as the table.)
                    (Some((d, codes)), Some(kept)) if !v.repeats() => {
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
    out
}

/// Clears `ok[i]` where `a`'s row `ai[i]` and `b`'s row `bi[i]` (row `i`
/// when `bi` is `None`) differ. NULL is the same as NULL here.
fn same(a: &Col, ai: &[u32], b: &Col, bi: Option<&[u32]>, ok: &mut [bool]) {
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
        (Data::Bool(x), Data::Bool(y)) => nulls(a, ai, b, bi, ok, |i, j| x[i] == y[j]),
        (Data::F64(x), Data::F64(y)) => nulls(a, ai, b, bi, ok, |i, j| float_bits(x[i]) == float_bits(y[j])),
        (Data::Str(x), Data::Str(y)) => {
            let (p, q) = (padded(&a.db), padded(&b.db));
            match (x.dict(), y.dict()) {
                (Some((d, cx)), Some((e, cy))) if Arc::ptr_eq(d, e) && !p && !q => {
                    let again = x.repeats();
                    nulls(a, ai, b, bi, ok, |i, j| cx[i] == cy[j] || (again && x.get(i) == y.get(j)))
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

    /// Each row's group by the key columns `cols`.
    pub fn of<C: AsRef<Col>>(&mut self, cols: &[C], rows: usize) -> Vec<u32> {
        let h = hash_rows(cols, rows, Some(&mut self.dicts));
        self.of_hashed(cols, None, &h)
    }

    /// The group of each row of `cols` that `rows` names (every row, when
    /// `None`), whose hashes are `hashes`.
    pub fn of_hashed<C: AsRef<Col>>(&mut self, cols: &[C], rows: Option<&[u32]>, hashes: &[u64]) -> Vec<u32> {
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

/// Integer keys, each with the first row that has it. Keys in a range at
/// most a few times their count (ids, dates) are an array indexed by the
/// key's distance from the smallest, with no hashing; others a hash table.
pub struct IntTable {
    dense: Option<(i64, Vec<u32>)>,
    sparse: KeyTable<u64>,
    /// The smallest key, and a bit for each from it to the largest, where
    /// they lie close enough for that: what [`Self::contains`] asks.
    set: Option<(i64, Vec<u32>)>,
    range: Option<(i64, i64)>,
}

impl IntTable {
    /// Room for the keys `v`, those of NULL rows aside.
    pub fn over(v: &[i64], nulls: Option<&[bool]>) -> IntTable {
        let (lo, hi) = match nulls {
            None => vec64::min_max(kernels(), v),
            Some(n) => v
                .iter()
                .zip(n)
                .filter(|(_, n)| !**n)
                .fold((i64::MAX, i64::MIN), |(lo, hi), (k, _)| (lo.min(*k), hi.max(*k))),
        };
        if lo > hi {
            return IntTable { dense: None, sparse: KeyTable::with_capacity(0), set: None, range: None };
        }
        let span = hi as i128 - lo as i128 + 1;
        let n = v.len() as i128;
        // At most 32 MiB of bits, and no more than a few lines a key.
        let set = (span <= (n * 1024 + 65_536).min(1 << 28)).then(|| (lo, vec![0u32; (span as usize).div_ceil(32)]));
        let (dense, keys) = if span <= n * 4 + 1024 { (Some((lo, vec![NONE; span as usize])), 0) } else { (None, v.len()) };
        IntTable { dense, sparse: KeyTable::with_capacity(keys), set, range: Some((lo, hi)) }
    }

    /// Makes `row` the first row of `k` (one of the keys it was made
    /// over); the one that was, if any.
    #[inline]
    pub fn insert(&mut self, k: i64, row: u32) -> Option<u32> {
        if let Some((lo, set)) = &mut self.set {
            let at = k.wrapping_sub(*lo) as u64 as usize;
            set[at / 32] |= 1 << (at % 32);
        }
        match &mut self.dense {
            Some((lo, heads)) => {
                let was = std::mem::replace(&mut heads[k.wrapping_sub(*lo) as u64 as usize], row);
                (was != NONE).then_some(was)
            }
            None => self.sparse.entry(k as u64, row).map(|v| std::mem::replace(v, row)),
        }
    }

    /// The range its keys lie in, or a little more; `None` without a key.
    pub fn range(&self) -> Option<(i64, i64)> {
        self.range
    }

    /// How many slots or keys, roughly: what tests are ordered by.
    pub fn len(&self) -> usize {
        self.dense.as_ref().map_or(self.sparse.len(), |(_, h)| h.len())
    }

    /// Each key's first row ([`NONE`]: none).
    pub fn heads(&self, keys: &[i64]) -> Vec<u32> {
        let mut out = vec![NONE; keys.len()];
        match &self.dense {
            Some((lo, heads)) => probe::lookup(kernels(), keys, *lo, heads, &mut out),
            None => look_up(&self.sparse, keys.len(), |i| keys[i] as u64, &mut out),
        }
        out
    }

    /// Bit `i` set when the table has key `i`.
    pub fn contains(&self, keys: &[i64], out: &mut [u64]) {
        match (&self.set, &self.dense) {
            (Some((lo, set)), _) => probe::member(kernels(), keys, *lo, set, out),
            (None, Some((lo, heads))) => probe::contains(kernels(), keys, *lo, heads, out),
            _ => {
                for (o, k) in out.iter_mut().zip(keys.chunks(64)) {
                    *o = k.iter().enumerate().fold(0, |m, (i, k)| m | (self.sparse.get(*k as u64).is_some() as u64) << i);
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
    /// Any other: the rows' hashes, and the key columns.
    Hash(KeyTable<u64>, Vec<KeyCol>),
}

/// A key column: the batch's own, or a computed one.
enum KeyCol {
    At(usize),
    Own(Col),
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

/// The pairs of rows with equal keys, by probe row, and the probe rows
/// with a NULL in their key.
pub struct Pairs {
    pub probe: Vec<u32>,
    pub build: Vec<u32>,
    pub nulls: Option<Vec<bool>>,
}

fn int_key(keys: &[BE]) -> bool {
    matches!(keys, [BE { ty: Ty::Int | Ty::Date | Ty::Ts, .. }])
}

impl RowTable {
    pub fn new(b: &Batch, keys: &[BE]) -> Result<RowTable, String> {
        let cols = eval_cols(b, keys)?;
        let nulls = any_null(&cols);
        let mut next = vec![NONE; b.rows];
        let mut unique = true;
        // Back to front, so that a key's chain is in row order.
        let rows = (0..b.rows).rev().filter(|i| !nulls.as_ref().is_some_and(|n| n[*i]));
        let found = match &cols[..] {
            [c] if int_key(keys) && let Data::I64(v) = &c.data => {
                let mut t = IntTable::over(v, nulls.as_deref());
                for i in rows {
                    if let Some(head) = t.insert(v[i], i as u32) {
                        next[i] = head;
                        unique = false;
                    }
                }
                Found::Int(Arc::new(t))
            }
            _ => {
                let h = hash_rows(&cols, b.rows, None);
                let mut t: KeyTable<u64> = KeyTable::with_capacity(b.rows);
                for i in rows {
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
            Found::Hash(..) => None,
        }
    }

    /// The rows of `probe` paired with those of `build` (the batch the
    /// table was made over) that have the same key.
    pub fn pairs(&self, build: &Batch, probe: &Batch, keys: &[BE]) -> Result<Pairs, String> {
        let cols = eval_cols(probe, keys)?;
        let nulls = any_null(&cols);
        let mut heads = match &self.found {
            Found::Int(t) => match &cols[..] {
                [c] if let Data::I64(v) = &c.data => t.heads(v),
                _ => vec![NONE; probe.rows],
            },
            Found::Hash(t, _) => {
                let h = hash_rows(&cols, probe.rows, None);
                let mut out = vec![NONE; probe.rows];
                look_up(t, h.len(), |i| h[i], &mut out);
                out
            }
        };
        if let Some(n) = &nulls {
            heads.iter_mut().zip(n).filter(|(_, n)| **n).for_each(|(h, _)| *h = NONE);
        }
        let (mut pi, mut bi): (Vec<u32>, Vec<u32>) = (Vec::new(), Vec::new());
        if self.unique {
            probe::hits(kernels(), &heads, &mut pi, &mut bi);
        } else {
            for (i, h) in heads.iter().enumerate() {
                let mut j = *h;
                while j != NONE {
                    pi.push(i as u32);
                    bi.push(j);
                    j = self.next[j as usize];
                }
            }
        }
        if let Found::Hash(_, own) = &self.found {
            let mut ok = vec![true; pi.len()];
            for (o, c) in own.iter().zip(&cols) {
                let a = match o {
                    KeyCol::At(i) => &build.cols[*i],
                    KeyCol::Own(c) => c,
                };
                same(a, &bi, c, Some(&pi), &mut ok);
            }
            keep(&ok, &mut pi, &mut bi);
        }
        Ok(Pairs { probe: pi, build: bi, nulls })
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
