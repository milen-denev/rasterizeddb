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
//! in 16, the count in 8, so a list sorted by value is sorted by slot.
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

/// A lexeme's postings. Most lexemes are in one text (a code, a name, a
/// misspelling), and that one posting is kept without a list of its own.
enum List {
    One(u64),
    Many(Vec<u64>),
}

impl List {
    fn as_slice(&self) -> &[u64] {
        match self {
            List::One(posting) => std::slice::from_ref(posting),
            List::Many(list) => list,
        }
    }

    fn len(&self) -> usize {
        self.as_slice().len()
    }

    /// Adds `posting`, or replaces the one of its slot; whether it added.
    fn put(&mut self, slot: u64, posting: u64) -> bool {
        match self {
            List::One(only) if *only >> SLOT_SHIFT == slot => {
                *only = posting;
                false
            }
            List::One(only) => {
                let mut list = Vec::with_capacity(2);
                list.push((*only).min(posting));
                list.push((*only).max(posting));
                *self = List::Many(list);
                true
            }
            List::Many(list) => {
                // Grown by a quarter, not doubled: the lists are most of
                // what this holds.
                if list.len() == list.capacity() {
                    list.reserve_exact((list.len() / 4).max(2));
                }
                match list.last() {
                    Some(&last) if last >> SLOT_SHIFT >= slot => match list.binary_search_by_key(&slot, |p| p >> SLOT_SHIFT) {
                        Ok(at) => {
                            list[at] = posting;
                            false
                        }
                        Err(at) => {
                            list.insert(at, posting);
                            true
                        }
                    },
                    _ => {
                        list.push(posting);
                        true
                    }
                }
            }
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
                    List::Many(list) => {
                        list.retain(|p| !is_gone(*p >> SLOT_SHIFT));
                        list.len()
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
                    List::Many(many) if many.len() == 1 => *list = List::One(many[0]),
                    List::Many(many) if many.capacity() > many.len() + many.len() / 8 => many.shrink_to_fit(),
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
                    + shard.values().map(|l| if let List::Many(l) = l { l.capacity() * 8 + 16 } else { 0 }).sum::<usize>()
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
                        let list = list.as_slice();
                        bytes.reserve(12 + list.len() * 8);
                        bytes.extend_from_slice(&item.to_le_bytes());
                        bytes.extend_from_slice(&(list.len() as u32).to_le_bytes());
                        for posting in list {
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
            let list = if list.len() == 1 { List::One(list[0]) } else { List::Many(list) };
            ranks.shards[Self::shard(item)].write().insert(item, list);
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
    /// Whether rows that match were left out: read short of what the
    /// statement can use (a row deleted since, another condition), the
    /// rows are asked instead.
    pub cut: bool,
}

#[derive(Clone, Copy, Default)]
struct Cell {
    value: f32,
    first: u16,
    place: u8,
    set: bool,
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
    let dense_bytes = slots.saturating_mul(words).saturating_mul(8);
    let dense = dense_bytes <= CELLS_MOST && postings.saturating_mul(4) >= slots;
    if !dense && of_word.iter().sum::<usize>().saturating_mul(words).saturating_mul(8) > CELLS_MOST {
        return None;
    }
    // A slot's cells are `words` in a row; sparse, a slot is given the next
    // free row when it is first seen.
    let mut cells: Vec<Cell> = if dense { vec![Cell::default(); slots * words] } else { Vec::with_capacity(postings * words) };
    let mut rows: HashMap<u64, u32, RandomState> =
        HashMap::with_capacity_and_hasher(if dense { 0 } else { postings }, RandomState::new());
    // Each slot found, once, with its row of cells.
    let mut touched: Vec<(u64, u32)> = Vec::with_capacity(postings.min(slots.max(1024)));
    let lens: smallvec::SmallVec<[_; 4]> = columns.iter().map(|ranks| ranks.lens.read()).collect();
    let norms: smallvec::SmallVec<[Vec<f32>; 4]> =
        compiled.columns.iter().map(|plan| (0..NORMS as u32).map(|length| plan.norm(length)).collect()).collect();
    // The slots that have every word read so far, when every word is needed.
    let mut left: Option<Vec<(u64, u32)>> = None;
    for (n, &w) in order.iter().enumerate() {
        for task in tasks.iter().filter(|task| usize::from(task.word) == w) {
            let plan = &compiled.columns[task.place];
            let (lens, norms) = (&lens[task.place], &norms[task.place]);
            let shard = columns[task.place].shards[Ranks::shard(task.item)].read();
            let Some(list) = shard.get(&task.item) else { continue };
            let list = list.as_slice();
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
            let put = |cell: &mut Cell, value: f32, posting: u64| {
                if !cell.set || value > cell.value {
                    *cell = Cell { value, first: (posting >> 8) as u16, place: task.place as u8, set: true };
                }
            };
            let later = left.is_some();
            match &left {
                Some(left) if left.len().saturating_mul(8) < list.len() => {
                    for &(slot, row) in left {
                        if let Ok(at) = list.binary_search_by_key(&slot, |p| p >> SLOT_SHIFT)
                            && let Some(value) = value_of(list[at])
                        {
                            put(&mut cells[row as usize * words + w], value, list[at]);
                        }
                    }
                }
                _ => {
                    for &posting in list {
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
                                cells.resize(cells.len() + words, Cell::default());
                            }
                            row
                        };
                        let own = &mut cells[row * words..][..words];
                        if !own.iter().any(|c| c.set) {
                            // A row without the words read before this one
                            // is not one every word finds.
                            if later {
                                continue;
                            }
                            touched.push((slot, row as u32));
                        }
                        put(&mut own[w], value, posting);
                    }
                }
            }
        }
        if all && n + 1 < order.len() {
            let have = &order[..=n];
            let cells = &cells;
            let from: &[(u64, u32)] = left.as_deref().unwrap_or(&touched);
            left = Some(from.iter().filter(|(_, row)| have.iter().all(|w| cells[*row as usize * words + w].set)).copied().collect());
        }
    }
    drop(lens);
    // Rows with an excluded word are out.
    let mut excluded: hashbrown::HashSet<u64, RandomState> = hashbrown::HashSet::with_hasher(RandomState::new());
    for (plan, ranks) in compiled.columns.iter().zip(columns) {
        for item in &plan.excluded {
            if let Some(list) = ranks.shards[Ranks::shard(*item)].read().get(item) {
                excluded.extend(list.as_slice().iter().map(|p| p >> SLOT_SHIFT));
            }
        }
    }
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
    let mut matched = 0usize;
    let mut bar = f32::NEG_INFINITY;
    let mut settle_at = cap.saturating_mul(4).max(1024);
    let mut offer = |slot: u64, sum: f32| {
        if !present.get((slot / 64) as usize).is_some_and(|w| w & (1 << (slot % 64)) != 0)
            || (!excluded.is_empty() && excluded.contains(&slot))
            || within.is_some_and(|within| within.binary_search(&slot).is_err())
        {
            return;
        }
        matched += 1;
        // Scores top out at 1, so rows of different sums can be equal:
        // rows are compared with the last by the score, not the sum.
        let out = if !single || ties { most(sum) < bar } else { sum <= bar };
        if out {
            return;
        }
        found.push((sum, slot));
        if found.len() >= settle_at {
            found.select_nth_unstable_by(cap - 1, by_score);
            let last = found[cap - 1].0;
            if !single {
                bar = most(last) * 0.8499;
                found.retain(|(sum, _)| most(*sum) >= bar);
            } else if ties {
                bar = most(last);
                found.retain(|(sum, _)| most(*sum) >= bar);
            } else {
                bar = last;
                found.truncate(cap);
            }
            settle_at = found.len().saturating_mul(2).saturating_add(1024);
        }
    };
    if single {
        let w = asked[0];
        for &(slot, row) in &touched {
            let cell = &cells[row as usize * words + w];
            if cell.set {
                offer(slot, cell.value);
            }
        }
    } else {
        for &(slot, row) in &touched {
            let row = &cells[row as usize * words..][..words];
            let mut sum = 0.0f32;
            let mut have = 0usize;
            for &w in &asked {
                if row[w].set {
                    have += 1;
                    sum += row[w].value;
                }
            }
            if have != 0 && (!all || have == asked.len()) {
                offer(slot, sum);
            }
        }
    }
    if found.len() > cap {
        found.select_nth_unstable_by(cap - 1, by_score);
        let last = found[cap - 1].0;
        found = if !single {
            let row_of = |slot: u64| -> &[Cell] {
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
                        row_of(slot).iter().map(|c| c.set.then_some((c.value, usize::from(c.place), c.first))).collect();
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
    }
    let cut = found.len() < matched;
    let mut out: Vec<u64> = found.into_iter().map(|(_, slot)| slot).collect();
    // What the index holds and this has not seen.
    let mut unseen = 0usize;
    for ranks in columns {
        let covered = ranks.covered.read();
        for (at, word) in present.iter().enumerate() {
            let mut missing = word & !covered.get(at).copied().unwrap_or(0);
            while missing != 0 {
                out.push(at as u64 * 64 + u64::from(missing.trailing_zeros()));
                missing &= missing - 1;
                unseen += 1;
                if unseen > UNSEEN_MOST {
                    return None;
                }
            }
        }
    }
    out.sort_unstable();
    out.dedup();
    Some(Top { slots: out, cut })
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
        let list = ranks.shards[Ranks::shard(1)].read().get(&1).map(|l| l.as_slice().to_vec()).unwrap();
        assert_eq!(list, vec![pack(2, 1, 7), pack(5, 9, 4)]);
        assert_eq!(ranks.lens.read()[5], 11);
        assert_eq!(ranks.postings(), 3);
        assert!(Ranks::is_covered(&ranks.covered.read(), 5));
        assert!(!Ranks::is_covered(&ranks.covered.read(), 3));
        ranks.compact(&[1 << 5]);
        assert_eq!(ranks.shards[Ranks::shard(1)].read().get(&1).map(|l| l.as_slice().to_vec()).unwrap(), vec![pack(2, 1, 7)]);
        assert!(ranks.shards[Ranks::shard(2)].read().get(&2).is_none());
        assert!(!Ranks::is_covered(&ranks.covered.read(), 5));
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
                back.shards[Ranks::shard(item)].read().get(&item).map(|l| l.as_slice().to_vec()),
                ranks.shards[Ranks::shard(item)].read().get(&item).map(|l| l.as_slice().to_vec())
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
