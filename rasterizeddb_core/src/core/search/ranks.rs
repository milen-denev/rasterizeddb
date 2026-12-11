//! What a `search_text` column's index keeps to rank rows without reading
//! them: per lexeme, the slots whose text has it, each with how often and
//! where first; per slot, the text's length.
//!
//! `WHERE search(…) ORDER BY search_score() DESC LIMIT k` over a common
//! word matches a large part of the table. Answered from the rows, every
//! match is fetched and scored to keep `k`. With this the best slots are
//! found here ([`top`]), by the arithmetic the rows are scored with
//! (`query::ColumnPlan::value`, `query::Compiled::finish`), and only those
//! rows are fetched; they are matched, scored and sorted as any row is, so
//! what this proposes is a set of candidates and never the answer itself.
//!
//! A slot this has not seen (`covered` clear) while the index holds it is
//! always proposed: a file older than the lists a snapshot restored costs
//! time, never a row. Slots are not reused until the index is built again,
//! which clears this with it (`Lexicon::clear`).
//!
//! A posting is one `u64`: the slot in the high 40 bits, the first position
//! in 16, the count in 8, so a list sorted by value is sorted by slot. A
//! list is kept packed ([`Packed`]): about three bytes a posting, not eight.
//!
//! Kept by default; `--search-rank-index off` keeps none, and such searches
//! are answered from the rows.

use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

use ahash::RandomState;
use hashbrown::HashMap;
use parking_lot::RwLock;

use super::query::{Compiled, Mode};

const SHARDS: usize = 64;
const SLOT_SHIFT: u32 = 24;
const MAX_SLOT: u64 = (1 << 40) - 1;
const MAGIC: &[u8; 8] = b"RDBRANK1";

/// The most rows equal to the page's last that are proposed with it when
/// further sort keys choose among them; past it the rows answer.
const TIES_MOST: usize = 20_000;
/// The most slots this has not seen that are proposed unranked; past it the
/// rows answer.
const UNSEEN_MOST: usize = 20_000;
/// The most memory one search's accumulators take.
const CELLS_MOST: usize = 256 << 20;
/// Text lengths whose share of a score is worked out once a search, not
/// once a posting.
const NORMS: usize = 2048;
/// The most accumulator memory a thread keeps between searches.
const KEPT_MOST: usize = 16 << 20;

static ENABLED: AtomicBool = AtomicBool::new(true);

pub fn set_enabled(on: bool) {
    ENABLED.store(on, Ordering::Relaxed);
}

pub fn enabled() -> bool {
    ENABLED.load(Ordering::Relaxed)
}

/// Searches answered with candidates from here, and those it declined.
pub static TOPS: AtomicU64 = AtomicU64::new(0);
pub static DECLINED: AtomicU64 = AtomicU64::new(0);

fn pack(slot: u64, count: u8, first: u16) -> u64 {
    slot << SLOT_SHIFT | u64::from(first) << 8 | u64::from(count)
}

/// Bytes before a packed list's blocks: how many postings (`u32`) and the
/// last one's slot (five bytes).
const HEAD: usize = 9;
/// Bytes in a block of a packed list.
const BLOCK: usize = 128;

fn varint_put(out: &mut Vec<u8>, mut value: u64) {
    while value >= 128 {
        out.push(value as u8 | 128);
        value >>= 7;
    }
    out.push(value as u8);
}

fn varint_len(value: u64) -> usize {
    (64 - (value | 1).leading_zeros() as usize).div_ceil(7)
}

/// The slot a block opens with.
fn slot_at(body: &[u8], at: usize) -> u64 {
    let mut bytes = [0u8; 8];
    bytes[..5].copy_from_slice(&body[at..at + 5]);
    u64::from_le_bytes(bytes)
}

/// Postings in slot order, packed. After the head come blocks of [`BLOCK`]
/// bytes. A block opens with its first posting's slot in five bytes; every
/// later posting gives how far its slot is past the one before, as a
/// varint. After the slot, a varint holds the first position and, in its
/// low two bits, the count less one (three: the count is the next byte). A
/// posting is never split over two blocks: a zero where a distance would be
/// ends a block early. So a slot is found by the blocks' first slots and
/// one block read, and a posting is added at the end without a second look
/// at the list.
struct Packed(Vec<u8>);

impl Packed {
    fn of(postings: &[u64]) -> Packed {
        let mut packed = Packed(Vec::with_capacity(HEAD + postings.len() * 4));
        packed.0.resize(HEAD, 0);
        for &posting in postings {
            packed.push(posting);
        }
        packed
    }

    fn count(&self) -> usize {
        u32::from_le_bytes(self.0[..4].try_into().expect("four")) as usize
    }

    fn last(&self) -> u64 {
        slot_at(&self.0, 4)
    }

    fn set_head(&mut self, count: usize, last: u64) {
        self.0[..4].copy_from_slice(&(count as u32).to_le_bytes());
        self.0[4..HEAD].copy_from_slice(&last.to_le_bytes()[..5]);
    }

    /// Adds a posting whose slot is past every one held.
    fn push(&mut self, posting: u64) {
        let (slot, first, count) = (posting >> SLOT_SHIFT, (posting >> 8) as u16, posting as u8);
        let code = if (1..=3).contains(&count) { count - 1 } else { 3 };
        let rest = u64::from(first) << 2 | u64::from(code);
        let held = self.count();
        // Grown by a quarter, not doubled: the lists are most of what this
        // holds.
        if self.0.len() + 16 > self.0.capacity() {
            self.0.reserve_exact((self.0.len() / 4).max(16));
        }
        let body = self.0.len() - HEAD;
        let within = body % BLOCK;
        let past = slot.wrapping_sub(self.last());
        if within != 0 && within + varint_len(past) + varint_len(rest) + usize::from(code == 3) <= BLOCK {
            varint_put(&mut self.0, past);
        } else {
            self.0.resize(HEAD + body.next_multiple_of(BLOCK), 0);
            self.0.extend_from_slice(&slot.to_le_bytes()[..5]);
        }
        varint_put(&mut self.0, rest);
        if code == 3 {
            self.0.push(count);
        }
        self.set_head(held + 1, slot);
    }

    fn body(&self) -> &[u8] {
        &self.0[HEAD..]
    }

    /// The block `slot` is in if it is held: the last that opens at or
    /// before it.
    fn block_of(&self, slot: u64) -> Option<usize> {
        let body = self.body();
        let (mut low, mut high) = (0, body.len().div_ceil(BLOCK));
        while low < high {
            let middle = (low + high) / 2;
            if slot_at(body, middle * BLOCK) <= slot {
                low = middle + 1;
            } else {
                high = middle;
            }
        }
        low.checked_sub(1)
    }

    fn from_block(&self, block: usize) -> Postings<'_> {
        Postings { one: None, body: self.body(), at: block * BLOCK, slot: 0 }
    }

    fn find(&self, slot: u64) -> Option<u64> {
        self.from_block(self.block_of(slot)?).take_while(|p| p >> SLOT_SHIFT <= slot).find(|p| p >> SLOT_SHIFT == slot)
    }

    /// Adds `posting`, or replaces the one of its slot; whether it added.
    fn put(&mut self, slot: u64, posting: u64) -> bool {
        let held = self.count();
        if held == 0 || slot > self.last() {
            self.push(posting);
            return true;
        }
        // Not at the end: the slot's block is written again, as two when
        // it no longer fits in one (half the postings each, so that blocks
        // filled out of order stay at least half full).
        let last = self.last();
        let body = self.body();
        let start = self.block_of(slot).unwrap_or(0) * BLOCK;
        let end = (start + BLOCK).min(body.len());
        let is_last = end == body.len();
        let mut block: smallvec::SmallVec<[u64; 64]> = Postings { one: None, body: &body[..end], at: start, slot: 0 }.collect();
        let added = match block.binary_search_by_key(&slot, |p| p >> SLOT_SHIFT) {
            Ok(at) => {
                block[at] = posting;
                false
            }
            Err(at) => {
                block.insert(at, posting);
                true
            }
        };
        let mut bytes = Packed::of(&block).0.split_off(HEAD);
        if bytes.len() > BLOCK {
            let (low, high) = block.split_at(block.len() / 2);
            bytes = Packed::of(low).0.split_off(HEAD);
            bytes.resize(bytes.len().next_multiple_of(BLOCK), 0);
            bytes.extend_from_slice(Packed::of(high).body());
        }
        if !is_last {
            bytes.resize(bytes.len().next_multiple_of(BLOCK), 0);
        }
        self.0.splice(HEAD + start..HEAD + end, bytes);
        self.set_head(held + usize::from(added), last);
        added
    }
}

/// The postings of a list, in slot order.
struct Postings<'a> {
    one: Option<u64>,
    body: &'a [u8],
    at: usize,
    slot: u64,
}

impl Postings<'_> {
    #[inline(always)]
    fn varint(&mut self) -> u64 {
        let mut value = 0u64;
        let mut shift = 0;
        while let Some(&byte) = self.body.get(self.at) {
            self.at += 1;
            value |= u64::from(byte & 127) << shift;
            if byte < 128 || shift >= 56 {
                break;
            }
            shift += 7;
        }
        value
    }
}

impl Iterator for Postings<'_> {
    type Item = u64;

    #[inline]
    fn next(&mut self) -> Option<u64> {
        if let Some(only) = self.one.take() {
            return Some(only);
        }
        loop {
            if self.at >= self.body.len() {
                return None;
            }
            if self.at % BLOCK == 0 {
                if self.at + 5 > self.body.len() {
                    return None;
                }
                self.slot = slot_at(self.body, self.at);
                self.at += 5;
            } else {
                let opened = self.at / BLOCK;
                let past = self.varint();
                if past == 0 {
                    self.at = (opened + 1) * BLOCK;
                    continue;
                }
                self.slot += past;
            }
            let rest = self.varint();
            let count = match rest & 3 {
                3 => {
                    let count = self.body.get(self.at).copied().unwrap_or(0);
                    self.at += 1;
                    count
                }
                code => code as u8 + 1,
            };
            return Some(pack(self.slot, count, (rest >> 2) as u16));
        }
    }
}

/// A lexeme's postings. Most lexemes are in one text (a code, a name, a
/// misspelling), and that one posting is kept without a list of its own.
enum List {
    One(u64),
    Many(Packed),
}

impl List {
    fn of(postings: &[u64]) -> List {
        match postings {
            [only] => List::One(*only),
            _ => List::Many(Packed::of(postings)),
        }
    }

    fn iter(&self) -> Postings<'_> {
        match self {
            List::One(posting) => Postings { one: Some(*posting), body: &[], at: 0, slot: 0 },
            List::Many(packed) => packed.from_block(0),
        }
    }

    fn len(&self) -> usize {
        match self {
            List::One(_) => 1,
            List::Many(packed) => packed.count(),
        }
    }

    /// The posting of `slot`.
    fn find(&self, slot: u64) -> Option<u64> {
        match self {
            List::One(posting) => (*posting >> SLOT_SHIFT == slot).then_some(*posting),
            List::Many(packed) => packed.find(slot),
        }
    }

    /// Adds `posting`, or replaces the one of its slot; whether it added.
    fn put(&mut self, slot: u64, posting: u64) -> bool {
        match self {
            List::One(only) if *only >> SLOT_SHIFT == slot => {
                *only = posting;
                false
            }
            List::One(only) => {
                *self = List::Many(Packed::of(&[(*only).min(posting), (*only).max(posting)]));
                true
            }
            List::Many(packed) => packed.put(slot, posting),
        }
    }
}

pub struct Ranks {
    shards: Box<[RwLock<HashMap<u64, List, RandomState>>]>,
    /// Lexemes in each slot's text.
    lens: RwLock<Vec<u32>>,
    /// One bit per slot whose text is in the lists (or has no lexeme).
    covered: RwLock<Vec<u64>>,
    postings: AtomicU64,
}

impl Default for Ranks {
    fn default() -> Self {
        Self::new()
    }
}

impl Ranks {
    pub fn new() -> Ranks {
        Ranks {
            shards: (0..SHARDS).map(|_| RwLock::new(HashMap::with_hasher(RandomState::new()))).collect(),
            lens: RwLock::new(Vec::new()),
            covered: RwLock::new(Vec::new()),
            postings: AtomicU64::new(0),
        }
    }

    fn shard(item: u64) -> usize {
        (item >> 32) as usize % SHARDS
    }

    /// The text at `slot`: its length in lexemes and each distinct lexeme
    /// (item, how often, where first), as its companion value has them
    /// (`doc::entries_of`).
    pub fn insert(&self, slot: u64, length: u32, entries: &[(u64, u8, u16)]) {
        if slot > MAX_SLOT {
            return;
        }
        let mut added = 0u64;
        for &(item, count, first) in entries {
            let posting = pack(slot, count, first);
            let mut shard = self.shards[Self::shard(item)].write();
            match shard.entry(item) {
                hashbrown::hash_map::Entry::Vacant(entry) => {
                    entry.insert(List::One(posting));
                    added += 1;
                }
                hashbrown::hash_map::Entry::Occupied(mut entry) => added += u64::from(entry.get_mut().put(slot, posting)),
            }
        }
        self.postings.fetch_add(added, Ordering::Relaxed);
        {
            let mut lens = self.lens.write();
            if lens.len() <= slot as usize {
                lens.resize(slot as usize + 1, 0);
            }
            lens[slot as usize] = length;
        }
        // Last: a slot whose bit is set has its length and every posting.
        let mut covered = self.covered.write();
        let word = (slot / 64) as usize;
        if covered.len() <= word {
            covered.resize(word + 1, 0);
        }
        covered[word] |= 1 << (slot % 64);
    }

    /// Drops the slots whose bit is set in `gone` (the index's compaction).
    pub fn compact(&self, gone: &[u64]) {
        let is_gone = |slot: u64| gone.get((slot / 64) as usize).is_some_and(|w| w & (1 << (slot % 64)) != 0);
        {
            let mut covered = self.covered.write();
            for (word, bits) in covered.iter_mut().zip(gone) {
                *word &= !*bits;
            }
        }
        let mut removed = 0u64;
        for shard in self.shards.iter() {
            let mut shard = shard.write();
            shard.retain(|_, list| {
                let before = list.len();
                let left = match list {
                    List::One(posting) => usize::from(!is_gone(*posting >> SLOT_SHIFT)),
                    List::Many(packed) => {
                        let kept: Vec<u64> = packed.from_block(0).filter(|p| !is_gone(*p >> SLOT_SHIFT)).collect();
                        if kept.len() != before {
                            *packed = Packed::of(&kept);
                        }
                        kept.len()
                    }
                };
                removed += (before - left) as u64;
                left != 0
            });
        }
        let _ = self.postings.try_update(Ordering::Relaxed, Ordering::Relaxed, |c| Some(c.saturating_sub(removed)));
    }

    pub fn clear(&self) {
        for shard in self.shards.iter() {
            *shard.write() = HashMap::with_hasher(RandomState::new());
        }
        *self.lens.write() = Vec::new();
        *self.covered.write() = Vec::new();
        self.postings.store(0, Ordering::Relaxed);
    }

    /// Memory given back after a load or a build.
    pub fn fit(&self) {
        for shard in self.shards.iter() {
            let mut shard = shard.write();
            for list in shard.values_mut() {
                match list {
                    List::Many(packed) if packed.count() == 1 => {
                        if let Some(only) = packed.from_block(0).next() {
                            *list = List::One(only);
                        }
                    }
                    List::Many(packed) => {
                        // Blocks filled out of order are part empty.
                        if packed.0.len() > HEAD + BLOCK {
                            let postings: Vec<u64> = packed.from_block(0).collect();
                            let again = Packed::of(&postings);
                            if again.0.len() + again.0.len() / 8 < packed.0.len() {
                                *packed = again;
                            }
                        }
                        if packed.0.capacity() > packed.0.len() + packed.0.len() / 8 {
                            packed.0.shrink_to_fit();
                        }
                    }
                    _ => {}
                }
            }
            shard.shrink_to_fit();
        }
    }

    pub fn postings(&self) -> u64 {
        self.postings.load(Ordering::Relaxed)
    }

    /// Bytes held, about.
    pub fn bytes(&self) -> usize {
        let lists: usize = self
            .shards
            .iter()
            .map(|s| {
                let shard = s.read();
                shard.capacity() * 33
                    + shard.values().map(|l| if let List::Many(l) = l { l.0.capacity() + 16 } else { 0 }).sum::<usize>()
            })
            .sum();
        lists + self.lens.read().capacity() * 4 + self.covered.read().capacity() * 8
    }

    #[cfg(test)]
    fn is_covered(covered: &[u64], slot: u64) -> bool {
        covered.get((slot / 64) as usize).is_some_and(|w| w & (1 << (slot % 64)) != 0)
    }

    /// Writes everything to `path`: to a temporary name, renamed over the
    /// last. The covered bits are read first, so every slot the file calls
    /// covered has its postings in it.
    pub fn save(&self, path: &Path) -> std::io::Result<()> {
        use std::io::Write;
        let covered = self.covered.read().clone();
        let lens = self.lens.read().clone();
        let tmp = std::path::PathBuf::from(format!("{}.tmp", path.display())); // `lexicon::RANK_TMP_SUFFIX`
        let mut digest = crate::core::hash::crc32c::Digest::new();
        let mut file = std::io::BufWriter::with_capacity(1 << 20, std::fs::File::create(&tmp)?);
        let mut put = |file: &mut std::io::BufWriter<std::fs::File>, bytes: &[u8]| -> std::io::Result<()> {
            digest.update(bytes);
            file.write_all(bytes)
        };
        let written = (|| {
            put(&mut file, MAGIC)?;
            put(&mut file, &(lens.len() as u64).to_le_bytes())?;
            for chunk in lens.chunks(1 << 16) {
                let bytes: Vec<u8> = chunk.iter().flat_map(|l| l.to_le_bytes()).collect();
                put(&mut file, &bytes)?;
            }
            put(&mut file, &(covered.len() as u64).to_le_bytes())?;
            for chunk in covered.chunks(1 << 15) {
                let bytes: Vec<u8> = chunk.iter().flat_map(|w| w.to_le_bytes()).collect();
                put(&mut file, &bytes)?;
            }
            let mut bytes: Vec<u8> = Vec::new();
            for shard in self.shards.iter() {
                // One list at a time is copied out, so a writer waits for a
                // list and not for the file.
                let items: Vec<u64> = shard.read().keys().copied().collect();
                for item in items {
                    bytes.clear();
                    {
                        let shard = shard.read();
                        let Some(list) = shard.get(&item) else { continue };
                        bytes.reserve(12 + list.len() * 8);
                        bytes.extend_from_slice(&item.to_le_bytes());
                        bytes.extend_from_slice(&(list.len() as u32).to_le_bytes());
                        for posting in list.iter() {
                            bytes.extend_from_slice(&posting.to_le_bytes());
                        }
                    }
                    put(&mut file, &bytes)?;
                }
            }
            // No list is this long: the end of the lists.
            put(&mut file, &[0u8; 8])?;
            put(&mut file, &u32::MAX.to_le_bytes())?;
            Ok::<(), std::io::Error>(())
        })();
        let sum = digest.finalize();
        let finished = written
            .and_then(|()| file.write_all(&sum.to_le_bytes()))
            .and_then(|()| file.into_inner().map_err(|e| e.into_error()))
            .and_then(|file| file.sync_data())
            .and_then(|()| std::fs::rename(&tmp, path));
        if finished.is_err() {
            let _ = std::fs::remove_file(&tmp);
        }
        finished
    }

    /// What [`save`](Self::save) wrote at `path`; `None` when there is no
    /// such file or it is not whole.
    pub fn load(path: &Path) -> Option<Ranks> {
        let bytes = std::fs::read(path).ok()?;
        let (body, sum) = bytes.split_at_checked(bytes.len().checked_sub(4)?)?;
        if !body.starts_with(MAGIC) || crate::core::hash::crc32c::crc32c(body).to_le_bytes() != sum {
            return None;
        }
        let mut at = MAGIC.len();
        let mut take = |n: usize| -> Option<&[u8]> {
            let out = body.get(at..at.checked_add(n)?)?;
            at += n;
            Some(out)
        };
        let u64_of = |b: &[u8]| u64::from_le_bytes(b.try_into().expect("eight"));
        let n = u64_of(take(8)?) as usize;
        let lens: Vec<u32> = take(n.checked_mul(4)?)?.chunks_exact(4).map(|b| u32::from_le_bytes(b.try_into().expect("four"))).collect();
        let n = u64_of(take(8)?) as usize;
        let covered: Vec<u64> = take(n.checked_mul(8)?)?.chunks_exact(8).map(u64_of).collect();
        let ranks = Ranks::new();
        let mut postings = 0u64;
        loop {
            let item = u64_of(take(8)?);
            let n = u32::from_le_bytes(take(4)?.try_into().expect("four"));
            if n == u32::MAX {
                break;
            }
            let list: Vec<u64> = take((n as usize).checked_mul(8)?)?.chunks_exact(8).map(u64_of).collect();
            if !list.is_sorted() || list.is_empty() {
                return None;
            }
            postings += list.len() as u64;
            // Slots a list has once, and none past what a posting holds.
            if list.windows(2).any(|pair| pair[0] >> SLOT_SHIFT == pair[1] >> SLOT_SHIFT) {
                return None;
            }
            ranks.shards[Self::shard(item)].write().insert(item, List::of(&list));
        }
        *ranks.lens.write() = lens;
        *ranks.covered.write() = covered;
        ranks.postings.store(postings, Ordering::Relaxed);
        Some(ranks)
    }
}

/// What [`top`] proposes.
pub struct Top {
    /// Slots to read, ascending.
    pub slots: Vec<u64>,
    /// Each slot's score by its words, as the rows will be scored; infinite
    /// for a slot proposed unranked. Empty when the proposer has none.
    pub scores: Vec<f32>,
    /// Whether rows that match were left out: read short of what the
    /// statement can use (a row deleted since, another condition), the
    /// rows are asked instead.
    pub cut: bool,
}

/// One word's best in one row: the value, where first, which column.
#[derive(Clone, Copy)]
struct Cell(u64);

impl Cell {
    const SET: u64 = 1 << 56;

    #[inline(always)]
    fn new(value: f32, first: u16, place: u8) -> Cell {
        Cell(u64::from(value.to_bits()) | u64::from(first) << 32 | u64::from(place) << 48 | Cell::SET)
    }

    #[inline(always)]
    fn set(self) -> bool {
        self.0 & Cell::SET != 0
    }

    #[inline(always)]
    fn value(self) -> f32 {
        f32::from_bits(self.0 as u32)
    }

    fn first(self) -> u16 {
        (self.0 >> 32) as u16
    }

    fn place(self) -> u8 {
        (self.0 >> 48) as u8
    }
}

/// A search's accumulators, kept by the thread between searches when they
/// are no larger than [`KEPT_MOST`]: a fresh allocation a search is paid in
/// page faults. What is kept is all zeroes.
#[derive(Default)]
struct Scratch {
    cells: Vec<u64>,
    touched: Vec<u32>,
}

thread_local! {
    static SCRATCH: std::cell::RefCell<Scratch> = std::cell::RefCell::new(Scratch::default());
}

struct Held {
    cells: Vec<u64>,
    touched: Vec<u32>,
    words: usize,
    dense: bool,
}

impl Drop for Held {
    fn drop(&mut self) {
        if self.cells.capacity().saturating_mul(8) > KEPT_MOST || self.touched.capacity().saturating_mul(4) > KEPT_MOST {
            return;
        }
        if self.dense {
            for row in &self.touched {
                if let Some(own) = self.cells.get_mut(*row as usize * self.words..(*row as usize + 1) * self.words) {
                    own.fill(0);
                }
            }
        } else {
            self.cells.fill(0);
        }
        self.touched.clear();
        let kept = Scratch { cells: std::mem::take(&mut self.cells), touched: std::mem::take(&mut self.touched) };
        let _ = SCRATCH.try_with(|scratch| {
            if let Ok(mut scratch) = scratch.try_borrow_mut() {
                *scratch = kept;
            }
        });
    }
}

/// The slots of the `cap` best rows of a search by words, and the rows
/// equal to the last of them when `ties` says further sort keys choose
/// among those. `columns[i]` is what the index of the search's column `i`
/// keeps; `present` is the index's bit per slot it holds; `within`, when
/// given, is a sorted list of the only slots another condition leaves.
/// `None` when this cannot say: a search that compares meanings or has a
/// phrase, or one it would answer no faster than the rows.
pub fn top(compiled: &Compiled, columns: &[&Ranks], present: &[u64], within: Option<&[u64]>, cap: usize, ties: bool) -> Option<Top> {
    let answer = top_inner(compiled, columns, present, within, cap, ties);
    if answer.is_some() { &TOPS } else { &DECLINED }.fetch_add(1, Ordering::Relaxed);
    answer
}

fn top_inner(compiled: &Compiled, columns: &[&Ranks], present: &[u64], within: Option<&[u64]>, cap: usize, ties: bool) -> Option<Top> {
    if compiled.mode != Mode::Keyword
        || !compiled.parsed.phrases.is_empty()
        || !compiled.asks_words()
        || columns.len() != compiled.columns.len()
        || columns.len() > usize::from(u8::MAX)
        || cap == 0
    {
        return None;
    }
    let words = compiled.parsed.words.len();
    let slots: usize = columns.iter().map(|r| r.lens.read().len()).max().unwrap_or(0);
    let asked: smallvec::SmallVec<[usize; 8]> = compiled.asked().collect();
    let single = asked.len() == 1;
    let all = compiled.all;
    // What there is to read: each asked word's variants in each column, in
    // the order the rows are read (column, then item). How much decides how
    // it is gathered.
    struct Task {
        place: usize,
        item: u64,
        word: u16,
        scale: f32,
    }
    let mut tasks: Vec<Task> = Vec::new();
    let mut of_word = vec![0usize; words];
    for (place, (plan, ranks)) in compiled.columns.iter().zip(columns).enumerate() {
        for &(item, word, keeps) in plan.by_item() {
            if !asked.contains(&usize::from(word)) {
                continue;
            }
            let held = ranks.shards[Ranks::shard(item)].read().get(&item).map_or(0, List::len);
            if held != 0 {
                tasks.push(Task { place, item, word, scale: plan.scale(word, keeps) });
                of_word[usize::from(word)] += held;
            }
        }
    }
    // Every word is needed: the rarest is read first, and the others are
    // then looked up for the rows it left.
    let mut order = asked.clone();
    if all {
        order.sort_by_key(|w| of_word[*w]);
    }
    let postings: usize = if all { of_word[order[0]] } else { of_word.iter().sum() };
    // Rows with an excluded word are out.
    let mut excluded: hashbrown::HashSet<u64, RandomState> = hashbrown::HashSet::with_hasher(RandomState::new());
    for (plan, ranks) in compiled.columns.iter().zip(columns) {
        for item in &plan.excluded {
            if let Some(list) = ranks.shards[Ranks::shard(*item)].read().get(item) {
                excluded.extend(list.iter().map(|p| p >> SLOT_SHIFT));
            }
        }
    }
    // One word asked: a row's score is ordered as the best value any
    // column gives the word, so nothing is kept per row. Each posting is
    // weighed as it is read and dropped at once when it cannot reach the
    // page; a row found in two columns is in the list twice until it is
    // next put in order.
    fn one_word(
        compiled: &Compiled,
        columns: &[&Ranks],
        tasks: &[Task],
        present: &[u64],
        within: Option<&[u64]>,
        excluded: &hashbrown::HashSet<u64, RandomState>,
        cap: usize,
        ties: bool,
    ) -> (Vec<(f32, u64)>, bool) {
        let ideal = compiled.ideal();
        let most = |sum: f32| (sum / ideal * 1.55).min(1.0);
        let by_score = |a: &(f32, u64), b: &(f32, u64)| b.0.total_cmp(&a.0).then(a.1.cmp(&b.1));
        let once = |found: &mut Vec<(f32, u64)>| {
            found.sort_unstable_by(|a, b| a.1.cmp(&b.1).then(b.0.total_cmp(&a.0)));
            found.dedup_by_key(|f| f.1);
        };
        // A text's norm over the posting's count has to stay under this for
        // its value to reach `bar`: `scale * tf / (tf + norm) >= bar`, a
        // little wide so that the division decides the close ones.
        let reach_of = |scale: f32, bar: f32| if bar > 0.0 { (scale / bar - 1.0) * 1.001 + 1e-6 } else { f32::INFINITY };
        let norms: smallvec::SmallVec<[Vec<f32>; 4]> =
            compiled.columns.iter().map(|plan| (0..NORMS as u32).map(|length| plan.norm(length)).collect()).collect();
        let mut found: Vec<(f32, u64)> = Vec::new();
        let mut cut = false;
        let mut bar = f32::NEG_INFINITY;
        let mut settle_at = cap.saturating_mul(4).max(1024);
        for task in tasks {
            let plan = &compiled.columns[task.place];
            let norms = &norms[task.place];
            let lens = columns[task.place].lens.read();
            let shard = columns[task.place].shards[Ranks::shard(task.item)].read();
            let Some(list) = shard.get(&task.item) else { continue };
            let mut reach = reach_of(task.scale, bar);
            for posting in list.iter() {
                let slot = posting >> SLOT_SHIFT;
                let Some(&length) = lens.get(slot as usize) else { continue };
                let norm = match norms.get(length as usize) {
                    Some(norm) => *norm,
                    None => plan.norm(length),
                };
                if norm > f32::from(posting as u8) * reach {
                    cut = true;
                    continue;
                }
                let value = plan.scaled(task.scale, posting as u8, norm);
                if if ties { value < bar } else { value <= bar } {
                    cut = true;
                    continue;
                }
                if !present.get((slot / 64) as usize).is_some_and(|w| w & (1 << (slot % 64)) != 0)
                    || (!excluded.is_empty() && excluded.contains(&slot))
                    || within.is_some_and(|within| within.binary_search(&slot).is_err())
                {
                    continue;
                }
                found.push((value, slot));
                if found.len() >= settle_at {
                    once(&mut found);
                    if found.len() > cap {
                        let before = found.len();
                        found.select_nth_unstable_by(cap - 1, by_score);
                        let last = found[cap - 1].0;
                        if ties {
                            // Scores top out at 1: rows are compared with
                            // the last by the score, not the value.
                            let floor = most(last);
                            found.retain(|(value, _)| most(*value) >= floor);
                            bar = floor.min(1.0) * ideal / 1.55 * 0.9999;
                        } else {
                            bar = last;
                            found.truncate(cap);
                        }
                        cut |= found.len() < before;
                        reach = reach_of(task.scale, bar);
                    }
                    settle_at = found.len().saturating_mul(2).saturating_add(1024);
                }
            }
        }
        once(&mut found);
        (found, cut)
    }
    let streamed = single.then(|| one_word(compiled, columns, &tasks, present, within, &excluded, cap, ties));
    let dense_bytes = slots.saturating_mul(words).saturating_mul(8);
    let dense = !single && (dense_bytes <= KEPT_MOST || (dense_bytes <= CELLS_MOST && postings.saturating_mul(32) >= slots));
    if !single && !dense && of_word.iter().sum::<usize>().saturating_mul(words).saturating_mul(8) > CELLS_MOST {
        return None;
    }
    // A slot's cells are `words` in a row: dense, the row is the slot;
    // sparse, a slot is given the next free row when it is first seen.
    let kept = SCRATCH.try_with(|scratch| scratch.try_borrow_mut().map(|mut s| std::mem::take(&mut *s)).unwrap_or_default()).unwrap_or_default();
    let mut held = Held { cells: kept.cells, touched: kept.touched, words, dense };
    if dense {
        let need = slots * words;
        if held.cells.len() < need {
            if need.saturating_mul(8) > KEPT_MOST {
                // Zeroed pages the system hands out as they are written.
                held.cells = vec![0u64; need];
            } else {
                held.cells.resize(need, 0);
            }
        }
    } else {
        held.cells.clear();
    }
    let Held { cells, touched, .. } = &mut held;
    let mut rows: HashMap<u64, u32, RandomState> =
        HashMap::with_capacity_and_hasher(if dense || single { 0 } else { postings }, RandomState::new());
    // Sparse, the slot of each row.
    let mut slot_of: Vec<u64> = Vec::new();
    let lens: smallvec::SmallVec<[_; 4]> = columns.iter().map(|ranks| ranks.lens.read()).collect();
    let norms: smallvec::SmallVec<[Vec<f32>; 4]> =
        compiled.columns.iter().map(|plan| (0..NORMS as u32).map(|length| plan.norm(length)).collect()).collect();
    // The rows that have every word read so far, when every word is needed.
    let mut left: Option<Vec<u32>> = None;
    for (n, &w) in order.iter().enumerate() {
        for task in tasks.iter().filter(|task| !single && usize::from(task.word) == w) {
            let plan = &compiled.columns[task.place];
            let (lens, norms) = (&lens[task.place], &norms[task.place]);
            let shard = columns[task.place].shards[Ranks::shard(task.item)].read();
            let Some(list) = shard.get(&task.item) else { continue };
            let value_of = |posting: u64| -> Option<f32> {
                let length = *lens.get((posting >> SLOT_SHIFT) as usize)?;
                let norm = match norms.get(length as usize) {
                    Some(norm) => *norm,
                    None => plan.norm(length),
                };
                Some(plan.scaled(task.scale, posting as u8, norm))
            };
            // An earlier column wins a tie, and in one column the lexeme
            // read first, as the rows are read.
            let put = |cell: &mut u64, value: f32, posting: u64| {
                let now = Cell(*cell);
                if !now.set() || value > now.value() {
                    *cell = Cell::new(value, (posting >> 8) as u16, task.place as u8).0;
                }
            };
            let later = left.is_some();
            match &left {
                Some(left) if left.len().saturating_mul(8) < list.len() => {
                    for &row in left {
                        let slot = if dense { u64::from(row) } else { slot_of[row as usize] };
                        if let Some(posting) = list.find(slot)
                            && let Some(value) = value_of(posting)
                        {
                            put(&mut cells[row as usize * words + w], value, posting);
                        }
                    }
                }
                _ => {
                    for posting in list.iter() {
                        let slot = posting >> SLOT_SHIFT;
                        let Some(value) = value_of(posting) else { continue };
                        let row = if dense {
                            slot as usize
                        } else if later {
                            match rows.get(&slot) {
                                Some(row) => *row as usize,
                                None => continue,
                            }
                        } else {
                            let next = rows.len() as u32;
                            let row = *rows.entry(slot).or_insert(next) as usize;
                            if row == next as usize {
                                cells.resize(cells.len() + words, 0);
                                slot_of.push(slot);
                            }
                            row
                        };
                        let Some(own) = cells.get_mut(row * words..(row + 1) * words) else { continue };
                        if words == 1 {
                            if own[0] == 0 {
                                touched.push(row as u32);
                            }
                        } else if !own.iter().any(|c| *c != 0) {
                            // A row without the words read before this one
                            // is not one every word finds.
                            if later {
                                continue;
                            }
                            touched.push(row as u32);
                        }
                        put(&mut own[w], value, posting);
                    }
                }
            }
        }
        if all && n + 1 < order.len() {
            let have = &order[..=n];
            let cells = &*cells;
            let from: &[u32] = left.as_deref().unwrap_or(&touched[..]);
            left = Some(from.iter().filter(|row| have.iter().all(|w| Cell(cells[**row as usize * words + w]).set())).copied().collect());
        }
    }
    drop(lens);
    let (cells, touched) = (&*cells, &*touched);
    let ideal = compiled.ideal();
    // A row's score before the closeness of its words, which takes up to
    // 15% off: the most it can score.
    let most = |sum: f32| (sum / ideal * 1.55).min(1.0);
    let by_score = |a: &(f32, u64), b: &(f32, u64)| b.0.total_cmp(&a.0).then(a.1.cmp(&b.1));
    // Each matching slot with the sum of its words' values. Once more than
    // the page is held, a row that cannot be in it is not kept: one word
    // asked, the order of the sums is the order of the scores; more, a row
    // whose most is under 85% of the `cap`-th most cannot be among the
    // `cap` best.
    let mut found: Vec<(f32, u64)> = Vec::new();
    // Whether a row that matches was left out of `found`.
    let mut cut = false;
    // What a sum has to reach (`plain`: to pass) to be kept.
    let mut bar = f32::NEG_INFINITY;
    let plain = single && !ties;
    let mut settle_at = cap.saturating_mul(4).max(1024);
    let mut offer = |slot: u64, sum: f32| {
        if !present.get((slot / 64) as usize).is_some_and(|w| w & (1 << (slot % 64)) != 0)
            || (!excluded.is_empty() && excluded.contains(&slot))
            || within.is_some_and(|within| within.binary_search(&slot).is_err())
        {
            return;
        }
        // Scores top out at 1, so rows of different sums can be equal:
        // rows are compared with the last by the score, not the sum.
        if if plain { sum <= bar } else { sum < bar } {
            cut = true;
            return;
        }
        found.push((sum, slot));
        if found.len() >= settle_at {
            let before = found.len();
            found.select_nth_unstable_by(cap - 1, by_score);
            let last = found[cap - 1].0;
            if plain {
                bar = last;
                found.truncate(cap);
            } else {
                let floor = if single { most(last) } else { most(last) * 0.8499 };
                found.retain(|(sum, _)| most(*sum) >= floor);
                // A sum under this has a most under the floor: `most` grows
                // with the sum until it tops out at 1.
                bar = floor.min(1.0) * ideal / 1.55 * 0.9999;
            }
            cut |= found.len() < before;
            settle_at = found.len().saturating_mul(2).saturating_add(1024);
        }
    };
    {
        for &row in touched {
            let own = &cells[row as usize * words..][..words];
            let mut sum = 0.0f32;
            let mut have = 0usize;
            for &w in &asked {
                let cell = Cell(own[w]);
                if cell.set() {
                    have += 1;
                    sum += cell.value();
                }
            }
            if have != 0 && (!all || have == asked.len()) {
                offer(if dense { u64::from(row) } else { slot_of[row as usize] }, sum);
            }
        }
    }
    if let Some((one, one_cut)) = streamed {
        found = one;
        cut = one_cut;
    }
    if found.len() > cap {
        let before = found.len();
        found.select_nth_unstable_by(cap - 1, by_score);
        let last = found[cap - 1].0;
        found = if !single {
            let row_of = |slot: u64| -> &[u64] {
                let row = if dense { slot as usize } else { rows[&slot] as usize };
                &cells[row * words..][..words]
            };
            let floor = most(last) * 0.8499;
            // Of what could be in the page, the scores themselves.
            let mut scored: Vec<(f32, u64)> = found
                .iter()
                .filter(|(sum, _)| most(*sum) >= floor)
                .map(|&(_, slot)| {
                    let best: smallvec::SmallVec<[Option<(f32, usize, u16)>; 8]> =
                        row_of(slot).iter().map(|c| Cell(*c)).map(|c| c.set().then_some((c.value(), usize::from(c.place()), c.first()))).collect();
                    (compiled.finish(&best).unwrap_or(0.0), slot)
                })
                .collect();
            if scored.len() > cap {
                scored.select_nth_unstable_by(cap - 1, by_score);
                let last = scored[cap - 1].0;
                if ties {
                    scored.retain(|(score, _)| *score >= last);
                } else {
                    scored.truncate(cap);
                }
            }
            scored
        } else if ties {
            // Every row equal to the last, wherever it was put.
            let last = most(last);
            found.retain(|(sum, _)| most(*sum) >= last);
            found
        } else {
            found.truncate(cap);
            found
        };
        if found.len() > cap + TIES_MOST {
            return None;
        }
        cut |= found.len() < before;
    }
    let mut out: Vec<(u64, f32)> = found
        .into_iter()
        .map(|(value, slot)| {
            let score = if single {
                most(value)
            } else {
                let row = if dense { Some(slot as usize) } else { rows.get(&slot).map(|row| *row as usize) };
                row.and_then(|row| cells.get(row * words..(row + 1) * words))
                    .and_then(|own| {
                        let best: smallvec::SmallVec<[Option<(f32, usize, u16)>; 8]> =
                            own.iter().map(|c| Cell(*c)).map(|c| c.set().then_some((c.value(), usize::from(c.place()), c.first()))).collect();
                        compiled.finish(&best)
                    })
                    .unwrap_or(f32::INFINITY)
            };
            (slot, score)
        })
        .collect();
    // What the index holds and this has not seen.
    let mut unseen = 0usize;
    for ranks in columns {
        let covered = ranks.covered.read();
        for (at, word) in present.iter().enumerate() {
            let mut missing = word & !covered.get(at).copied().unwrap_or(0);
            while missing != 0 {
                out.push((at as u64 * 64 + u64::from(missing.trailing_zeros()), f32::INFINITY));
                missing &= missing - 1;
                unseen += 1;
                if unseen > UNSEEN_MOST {
                    return None;
                }
            }
        }
    }
    out.sort_unstable_by(|a, b| a.0.cmp(&b.0).then(b.1.total_cmp(&a.1)));
    out.dedup_by_key(|(slot, _)| *slot);
    Some(Top { slots: out.iter().map(|(slot, _)| *slot).collect(), scores: out.iter().map(|(_, score)| *score).collect(), cut })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn postings_are_kept_by_slot_and_replaced() {
        let ranks = Ranks::new();
        ranks.insert(5, 10, &[(1, 2, 3), (2, 1, 1)]);
        ranks.insert(2, 4, &[(1, 1, 7)]);
        ranks.insert(5, 11, &[(1, 9, 4)]);
        let list = ranks.shards[Ranks::shard(1)].read().get(&1).map(|l| l.iter().collect::<Vec<u64>>()).unwrap();
        assert_eq!(list, vec![pack(2, 1, 7), pack(5, 9, 4)]);
        assert_eq!(ranks.lens.read()[5], 11);
        assert_eq!(ranks.postings(), 3);
        assert!(Ranks::is_covered(&ranks.covered.read(), 5));
        assert!(!Ranks::is_covered(&ranks.covered.read(), 3));
        ranks.compact(&[1 << 5]);
        assert_eq!(ranks.shards[Ranks::shard(1)].read().get(&1).map(|l| l.iter().collect::<Vec<u64>>()).unwrap(), vec![pack(2, 1, 7)]);
        assert!(ranks.shards[Ranks::shard(2)].read().get(&2).is_none());
        assert!(!Ranks::is_covered(&ranks.covered.read(), 5));
    }

    #[test]
    fn a_packed_list_holds_what_a_plain_one_would() {
        let mut state = 9u64;
        let mut next = |under: u64| {
            state = state.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
            (state >> 33) % under
        };
        let mut model: Vec<u64> = Vec::new();
        let mut list = List::One(pack(40, 1, 0));
        model.push(pack(40, 1, 0));
        let mut end = 40u64;
        for round in 0..6000 {
            // Mostly a new slot past the end, near or far; now and then one
            // before it, or one held again with other numbers.
            let slot = match next(10) {
                0 => next(end + 1),
                1 if !model.is_empty() => model[next(model.len() as u64) as usize] >> SLOT_SHIFT,
                2 => end + 1 + next(1 << 30),
                _ => end + 1 + next(300),
            };
            end = end.max(slot);
            let count = if next(4) == 0 { next(256) as u8 } else { 1 + next(3) as u8 };
            let first = if next(3) == 0 { next(65536) as u16 } else { next(60) as u16 };
            let posting = pack(slot, count, first);
            let added = list.put(slot, posting);
            match model.binary_search_by_key(&slot, |p| p >> SLOT_SHIFT) {
                Ok(at) => {
                    assert!(!added, "round {round}");
                    model[at] = posting;
                }
                Err(at) => {
                    assert!(added, "round {round}");
                    model.insert(at, posting);
                }
            }
            assert_eq!(list.len(), model.len());
            if round % 500 == 0 {
                assert_eq!(list.iter().collect::<Vec<u64>>(), model, "round {round}");
            }
        }
        assert_eq!(list.iter().collect::<Vec<u64>>(), model);
        for (at, posting) in model.iter().enumerate() {
            let slot = posting >> SLOT_SHIFT;
            assert_eq!(list.find(slot), Some(*posting));
            let free = slot + 1;
            if model.get(at + 1).is_none_or(|p| p >> SLOT_SHIFT != free) {
                assert_eq!(list.find(free), None);
            }
        }
        assert_eq!(list.find(0).is_some(), model[0] >> SLOT_SHIFT == 0);
        assert_eq!(List::of(&model).iter().collect::<Vec<u64>>(), model);
        let List::Many(packed) = &list else { panic!("one posting") };
        assert!(packed.0.len() < model.len() * 6, "{} bytes for {} postings", packed.0.len(), model.len());
    }

    #[test]
    fn slots_put_last_to_first_are_held_in_order() {
        let ranks = Ranks::new();
        let slots = 20_000u64;
        let started = std::time::Instant::now();
        for slot in (0..slots).rev() {
            ranks.insert(slot * 3, 5, &[(1, 1 + (slot % 5) as u8, slot as u16), (2 + slot % 50, 1, 2)]);
        }
        // Each put writes a block, not the list.
        assert!(started.elapsed() < std::time::Duration::from_secs(5), "{:?}", started.elapsed());
        let expected: Vec<u64> = (0..slots).map(|slot| pack(slot * 3, 1 + (slot % 5) as u8, slot as u16)).collect();
        let held = |ranks: &Ranks| ranks.shards[Ranks::shard(1)].read().get(&1).map(|l| l.iter().collect::<Vec<u64>>()).unwrap();
        assert_eq!(held(&ranks), expected);
        let before = ranks.bytes();
        ranks.fit();
        assert_eq!(held(&ranks), expected);
        assert!(ranks.bytes() < before, "{} then {}", before, ranks.bytes());
        assert_eq!(ranks.postings(), slots * 2);
    }

    #[test]
    fn a_saved_file_is_read_back_and_a_damaged_one_is_not() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("r.rnk");
        let ranks = Ranks::new();
        for slot in 0..500u64 {
            ranks.insert(slot, slot as u32 % 40, &[(slot % 7, 1 + (slot % 3) as u8, slot as u16), (1000 + slot, 1, 1)]);
        }
        ranks.save(&path).unwrap();
        let back = Ranks::load(&path).unwrap();
        assert_eq!(back.postings(), ranks.postings());
        assert_eq!(*back.lens.read(), *ranks.lens.read());
        assert_eq!(*back.covered.read(), *ranks.covered.read());
        for item in [0u64, 3, 6, 1250] {
            assert_eq!(
                back.shards[Ranks::shard(item)].read().get(&item).map(|l| l.iter().collect::<Vec<u64>>()),
                ranks.shards[Ranks::shard(item)].read().get(&item).map(|l| l.iter().collect::<Vec<u64>>())
            );
        }
        let mut bytes = std::fs::read(&path).unwrap();
        let middle = bytes.len() / 2;
        bytes[middle] ^= 1;
        std::fs::write(&path, &bytes).unwrap();
        assert!(Ranks::load(&path).is_none());
        std::fs::write(&path, &bytes[..middle]).unwrap();
        assert!(Ranks::load(&path).is_none());
        assert!(Ranks::load(&dir.path().join("none.rnk")).is_none());
    }
}
