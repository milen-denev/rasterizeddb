//! The words a search index has seen: what a misspelt or half-typed query
//! word is compared with.
//!
//! The full-text index keys a row by hashes of its lexemes, so it can find
//! the rows holding `knight` and cannot say which lexemes are one edit from
//! `knigth` or begin with `kni`. A lexicon keeps the lexemes themselves:
//! every distinct one the index was given, with the number of texts it was
//! in, the number of texts and their summed length (what a score weighs a
//! term by).
//!
//! # Kept by the index
//!
//! The index feeds it from the lexemes of every row it indexes
//! (`GinIndex::insert_from`): a write on the node that accepts it, a row a
//! replica applies, a build at open. So every node has the lexicon of its
//! own rows, with nothing replicated for it.
//!
//! It only grows. A lexeme whose last row is gone stays (a query expands to
//! a term no row has, which costs a lookup of an empty list), and counts
//! are of texts indexed, not of live rows: an updated row counts twice.
//! Weights read their ratio, which that moves little. A rebuild of the
//! index (`VACUUM FULL`, a build at open) starts it again from the rows.
//!
//! # The file
//!
//! An index loaded from a snapshot indexes no row, so the lexicon is saved
//! beside the table: a header line, a counts line, then one `lexeme<TAB>count`
//! line each. Between saves a new lexeme is appended as a line of its own
//! the moment it is seen (written, not synced), so the file never lacks a
//! lexeme the index holds after a crash of the process. It can hold more
//! than the index (a rolled-back row's), which is harmless. The file is
//! synced about a second after an append, and rewritten whole as the counts
//! move on. An index whose lexicon has no usable file is built from the
//! rows rather than loaded (`index_store::load::gin_loads`).
//!
//! After a power loss the file can lack the lexemes first seen in the last
//! second while the index's snapshot has their rows. Those rows are found
//! by the lexeme as written and not by a misspelling or a prefix of it,
//! until a row with the lexeme is written again or the index is rebuilt.

use std::collections::HashMap;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering};
use std::sync::{Arc, Weak};

use parking_lot::{Mutex, RwLock};

/// The suffix of a saved lexicon, and of the file it is written to before
/// it is renamed.
pub const FILE_SUFFIX: &str = ".lex";
pub const FILE_TMP_SUFFIX: &str = ".lex.tmp";
/// The suffix of the file beside it that holds what the index ranks rows by
/// (`super::ranks`), and of the file that one is written to first.
pub const RANK_SUFFIX: &str = ".rnk";
pub const RANK_TMP_SUFFIX: &str = ".rnk.tmp";

/// Where the ranks of the lexicon saved at `path` are saved.
fn rank_path(path: &Path) -> PathBuf {
    let name = path.file_name().map(|n| n.to_string_lossy().into_owned()).unwrap_or_default();
    let name = name.strip_suffix(FILE_SUFFIX).unwrap_or(&name);
    path.with_file_name(format!("{name}{RANK_SUFFIX}"))
}

const HEADER_PREFIX: &str = "rdb-lexicon 1";

/// A lexeme longer than this is not kept: no query word is misspelt into it.
const MAX_TERM_BYTES: usize = 64;

/// Most variants a query word expands to.
pub const MAX_FUZZY: usize = 24;
pub const MAX_PREFIX: usize = 64;

/// Laid out for its size: a table with a million distinct lexemes (codes,
/// names, numbers in the text) keeps a million entries here for as long as
/// it is open, so a lexeme is its bytes in one string and a few integers,
/// about 70 bytes with its share of `grams`, and nothing is allocated for
/// it alone.
struct Inner {
    /// Every lexeme's bytes, end to end, in the order they were first seen.
    text: String,
    /// Where each lexeme begins in `text`, by id, and where the last ends.
    starts: Vec<u32>,
    /// Texts each lexeme was in, by id: moved under the read lock.
    counts: Vec<AtomicU32>,
    /// The ids, found by a lexeme's item (`jsonb::gin_lexeme_item`).
    seen: hashbrown::HashTable<u32>,
    /// The ids in the order of their lexemes, for the lexemes a prefix
    /// begins; `recent` holds the ones not yet merged in, in no order.
    ordered: Vec<u32>,
    recent: Vec<u32>,
    /// Ids by (two neighbouring characters, the lexeme's length): the
    /// lexemes that share enough of these with a word are the ones worth
    /// measuring against it.
    grams: HashMap<u64, Vec<u32>, ahash::RandomState>,
}

pub struct Lexicon {
    id: u64,
    inner: RwLock<Inner>,
    /// Texts indexed and their summed length in lexemes.
    documents: AtomicU64,
    length: AtomicU64,
    /// Raised with every new lexeme: what a compiled query is cached under.
    generation: AtomicU64,
    file: Mutex<Option<Appender>>,
    path: Option<PathBuf>,
    header: String,
    /// The file was read at open: the lexicon holds what an earlier run saw.
    restored: bool,
    documents_at_save: AtomicU64,
    saving: Arc<AtomicBool>,
    syncing: Arc<AtomicBool>,
    /// What the index ranks rows by without reading them; `None` with
    /// `--search-rank-index off`.
    ranks: Option<super::ranks::Ranks>,
}

struct Appender {
    file: std::fs::File,
    dirty: bool,
}

/// One variant of a query word.
#[derive(Debug, Clone, PartialEq)]
pub struct Variant {
    pub term: String,
    /// Texts the lexeme was in.
    pub count: u32,
    /// Edits between the word and the lexeme (0 for the word itself and
    /// for a lexeme it is a prefix of).
    pub distance: u8,
    /// The lexeme only begins with the word.
    pub prefix: bool,
}

fn registry() -> &'static RwLock<HashMap<u64, Weak<Lexicon>>> {
    static REGISTRY: std::sync::OnceLock<RwLock<HashMap<u64, Weak<Lexicon>>>> = std::sync::OnceLock::new();
    REGISTRY.get_or_init(|| RwLock::new(HashMap::new()))
}

/// The id a lexicon is found by. One saved to `path` is named by its file: a
/// statement rewritten before the index was rebuilt, or before a restart,
/// still names it.
///
/// An id written by hand finds any lexicon of the process, and the function
/// that reads it (`search::query::compile`) has no database to hold it
/// against. Where customers share the server (`secret`) the id is therefore
/// one nobody can work out: keyed by a number this process drew at its
/// start, and learnt only from a statement over the index itself. What was
/// written with an id before a restart then finds none, and its words are
/// asked as typed.
fn id_for(path: Option<&Path>, secret: bool) -> u64 {
    use std::hash::{Hash, Hasher};
    static NEXT: AtomicU64 = AtomicU64::new(1);
    static KEY: std::sync::OnceLock<[u8; 32]> = std::sync::OnceLock::new();
    if secret {
        let key = KEY.get_or_init(|| {
            let mut key = [0u8; 32];
            crate::auth::fill_random(&mut key);
            key
        });
        // SipHash under the key: `DefaultHasher` alone has a known one.
        let mut state = std::collections::hash_map::DefaultHasher::new();
        key.hash(&mut state);
        match path {
            Some(path) => path.hash(&mut state),
            None => NEXT.fetch_add(1, Ordering::Relaxed).hash(&mut state),
        }
        return state.finish() | (1 << 63);
    }
    match path {
        Some(path) => {
            let mut hasher = std::collections::hash_map::DefaultHasher::new();
            path.hash(&mut hasher);
            hasher.finish() | (1 << 63)
        }
        None => NEXT.fetch_add(1, Ordering::Relaxed),
    }
}

/// The lexicon a statement names by its id (`search::sql` writes the ids of
/// a column's lexicons into the statement it rewrites).
pub fn by_id(id: u64) -> Option<Arc<Lexicon>> {
    registry().read().get(&id).and_then(Weak::upgrade)
}

fn gram(a: char, b: char, length: usize) -> u64 {
    (u64::from(a as u32) << 40) ^ (u64::from(b as u32) << 16) ^ (length.min(0xFFFF) as u64)
}

/// The neighbouring pairs of `^word$`.
fn pairs(word: &[char], mut each: impl FnMut(char, char)) {
    let mut last = '\u{2}';
    for &c in word {
        each(last, c);
        last = c;
    }
    each(last, '\u{3}');
}

/// Edits (insert, delete, substitute, swap two neighbours) between `a` and
/// `b`, or `None` past `limit`.
pub fn distance(a: &[char], b: &[char], limit: usize) -> Option<usize> {
    if a.len().abs_diff(b.len()) > limit {
        return None;
    }
    let width = b.len() + 1;
    let mut before: Vec<usize> = vec![0; width];
    let mut previous: Vec<usize> = (0..width).collect();
    let mut current: Vec<usize> = vec![0; width];
    for i in 1..=a.len() {
        current[0] = i;
        let mut best = current[0];
        for j in 1..=b.len() {
            let substitute = previous[j - 1] + usize::from(a[i - 1] != b[j - 1]);
            let mut value = substitute.min(previous[j] + 1).min(current[j - 1] + 1);
            if i > 1 && j > 1 && a[i - 1] == b[j - 2] && a[i - 2] == b[j - 1] {
                value = value.min(before[j - 2] + 1);
            }
            current[j] = value;
            best = best.min(value);
        }
        if best > limit {
            return None;
        }
        std::mem::swap(&mut before, &mut previous);
        std::mem::swap(&mut previous, &mut current);
    }
    Some(previous[b.len()]).filter(|d| *d <= limit)
}

/// How many edits a word of `length` characters is forgiven: none up to
/// four characters, one up to eight, two beyond.
pub fn forgiven(length: usize) -> usize {
    match length {
        0..=4 => 0,
        5..=8 => 1,
        _ => 2,
    }
}

/// Lexemes kept apart from the ordered ids before they are merged in: a
/// prefix reads all of them, so few; a merge moves every id, so not one at
/// a time.
const RECENT_MOST: usize = 4096;

impl Inner {
    fn count_more(&self, id: u32, by: u32) {
        let count = &self.counts[id as usize];
        // Saturating: a wrapped count would call a common lexeme rare.
        let _ = count.try_update(Ordering::Relaxed, Ordering::Relaxed, |c| Some(c.saturating_add(by)));
    }

    fn count_of(&self, id: u32) -> u32 {
        self.counts[id as usize].load(Ordering::Relaxed)
    }

    fn new() -> Inner {
        Inner {
            text: String::new(),
            starts: vec![0],
            counts: Vec::new(),
            seen: hashbrown::HashTable::new(),
            ordered: Vec::new(),
            recent: Vec::new(),
            grams: HashMap::with_hasher(ahash::RandomState::new()),
        }
    }

    fn len(&self) -> usize {
        self.counts.len()
    }

    fn term(&self, id: u32) -> &str {
        &self.text[self.starts[id as usize] as usize..self.starts[id as usize + 1] as usize]
    }

    /// The id of `term`, whose item is `item`.
    fn find(&self, term: &str, item: u64) -> Option<u32> {
        self.seen.find(item, |&id| self.term(id) == term).copied()
    }

    /// Adds `term` with `count`, or adds `count` to it; whether it is new.
    fn add(&mut self, term: &str, item: u64, count: u32) -> bool {
        if let Some(id) = self.find(term, item) {
            self.count_more(id, count);
            return false;
        }
        // Offsets are 32 bits: four gigabytes of distinct lexemes is past
        // what one index's lexicon is for, and the rest are found as written.
        let Ok(end) = u32::try_from(self.text.len() + term.len()) else { return false };
        let id = self.len() as u32;
        self.text.push_str(term);
        self.starts.push(end);
        self.counts.push(AtomicU32::new(count));
        {
            let (text, starts) = (&self.text, &self.starts);
            self.seen.insert_unique(item, id, |&held| {
                crate::core::jsonb::gin_lexeme_item(&text[starts[held as usize] as usize..starts[held as usize + 1] as usize])
            });
        }
        self.recent.push(id);
        if self.recent.len() > RECENT_MOST.max(self.ordered.len() / 16) {
            self.merge_recent();
        }
        let chars: Vec<char> = term.chars().collect();
        let length = chars.len();
        pairs(&chars, |a, b| {
            let list = self.grams.entry(gram(a, b, length)).or_default();
            if list.last() != Some(&id) {
                list.push(id);
            }
        });
        true
    }

    /// `recent` into `ordered`.
    fn merge_recent(&mut self) {
        if self.recent.is_empty() {
            return;
        }
        let mut recent = std::mem::take(&mut self.recent);
        recent.sort_unstable_by(|a, b| self.term(*a).cmp(self.term(*b)));
        let old = std::mem::take(&mut self.ordered);
        let mut merged = Vec::with_capacity(old.len() + recent.len());
        let (mut i, mut j) = (0, 0);
        while i < old.len() && j < recent.len() {
            if self.term(old[i]) <= self.term(recent[j]) {
                merged.push(old[i]);
                i += 1;
            } else {
                merged.push(recent[j]);
                j += 1;
            }
        }
        merged.extend_from_slice(&old[i..]);
        merged.extend_from_slice(&recent[j..]);
        self.ordered = merged;
    }

    /// The ids of the lexemes that begin with `prefix` and are longer, at
    /// most `most` of the ordered ones and every recent one.
    fn beginning(&self, prefix: &str, most: usize) -> Vec<u32> {
        let from = self.ordered.partition_point(|&id| self.term(id) <= prefix);
        let mut out: Vec<u32> = self.ordered[from..].iter().copied().take_while(|&id| self.term(id).starts_with(prefix)).take(most).collect();
        out.extend(self.recent.iter().copied().filter(|&id| {
            let term = self.term(id);
            term.len() > prefix.len() && term.starts_with(prefix)
        }));
        out
    }

    /// Memory given back after a load or a build: the lists grew by
    /// doubling.
    fn fit(&mut self) {
        self.merge_recent();
        self.text.shrink_to_fit();
        self.starts.shrink_to_fit();
        self.counts.shrink_to_fit();
        self.ordered.shrink_to_fit();
        for list in self.grams.values_mut() {
            list.shrink_to_fit();
        }
    }
}

fn valid(term: &str) -> bool {
    !term.is_empty() && term.len() <= MAX_TERM_BYTES && !term.chars().any(|c| c.is_control())
}

impl Lexicon {
    /// A lexicon kept in memory only.
    pub fn in_memory(simple: bool) -> Arc<Lexicon> {
        Self::make(None, simple)
    }

    /// The lexicon saved at `path`, or an empty one that will be.
    pub fn open(path: &Path, simple: bool) -> Arc<Lexicon> {
        Self::make(Some(path), simple)
    }

    fn make(path: Option<&Path>, simple: bool) -> Arc<Lexicon> {
        let header = format!(
            "{HEADER_PREFIX} {} {}",
            super::doc::configuration(simple),
            crate::core::text_search::INDEX_DERIVE_VERSION
        );
        let mut inner = Inner::new();
        let (mut documents, mut length, mut restored) = (0u64, 0u64, false);
        if let Some(path) = path {
            match std::fs::read(path) {
                Ok(bytes) => match Self::parse(&bytes, &header, &mut inner) {
                    Some((d, l)) => {
                        (documents, length, restored) = (d, l, true);
                    }
                    None => {
                        log::warn!("{} is not a lexicon of this index; it is built from the rows", path.display());
                        inner = Inner::new();
                    }
                },
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                Err(e) => log::warn!("reading {}: {e}; the lexicon is built from the rows", path.display()),
            }
        }
        // The ranks are saved beside the lexicon and read with it. A
        // lexicon whose ranks cannot be read holds nothing of the rows
        // either: the index is built from the rows, which fills both.
        let ranks = super::ranks::enabled().then(|| match path {
            Some(path) if restored => match super::ranks::Ranks::load(&rank_path(path)) {
                Some(ranks) => ranks,
                None => {
                    inner = Inner::new();
                    (documents, length, restored) = (0, 0, false);
                    super::ranks::Ranks::new()
                }
            },
            _ => super::ranks::Ranks::new(),
        });
        let lexicon = Arc::new(Lexicon {
            id: id_for(path, crate::core::policy_hooks::installed()),
            inner: RwLock::new(inner),
            documents: AtomicU64::new(documents),
            length: AtomicU64::new(length),
            generation: AtomicU64::new(1),
            file: Mutex::new(None),
            path: path.map(Path::to_path_buf),
            header,
            restored,
            documents_at_save: AtomicU64::new(documents),
            saving: Arc::new(AtomicBool::new(false)),
            syncing: Arc::new(AtomicBool::new(false)),
            ranks,
        });
        let mut all = registry().write();
        all.retain(|_, held| held.strong_count() > 0);
        all.insert(lexicon.id, Arc::downgrade(&lexicon));
        drop(all);
        lexicon
    }

    /// A saved lexicon's lines into `inner`: its text and length counts, or
    /// `None` when the bytes are another index's or no lexicon.
    fn parse(bytes: &[u8], header: &str, inner: &mut Inner) -> Option<(u64, u64)> {
        // A last line the crash cut short has no newline and is left out.
        let whole = &bytes[..bytes.iter().rposition(|b| *b == b'\n').map_or(0, |at| at + 1)];
        let mut lines = whole.split(|b| *b == b'\n');
        if lines.next()? != header.as_bytes() {
            return None;
        }
        let (mut documents, mut length) = (0u64, 0u64);
        for line in lines {
            // Bytes a power loss left unwritten are not text: what follows
            // them is not read.
            let Ok(line) = std::str::from_utf8(line) else { break };
            if line.is_empty() {
                continue;
            }
            if let Some(counts) = line.strip_prefix('\t') {
                let mut parts = counts.split('\t');
                if let (Some(Ok(d)), Some(Ok(l))) = (parts.next().map(str::parse::<u64>), parts.next().map(str::parse::<u64>)) {
                    (documents, length) = (d, l);
                }
                continue;
            }
            let (term, count) = match line.split_once('\t') {
                Some((term, count)) => (term, count.parse::<u32>().unwrap_or(1)),
                None => (line, 1),
            };
            if !valid(term) {
                break;
            }
            inner.add(term, crate::core::jsonb::gin_lexeme_item(term), count);
        }
        inner.fit();
        Some((documents, length))
    }

    pub fn id(&self) -> u64 {
        self.id
    }

    /// Whether the lexicon holds what an earlier run saw (its file was
    /// read): an index with one that does not is built from the rows.
    pub fn restored(&self) -> bool {
        self.restored
    }

    /// What the index ranks rows by, when it keeps that.
    pub fn ranks(&self) -> Option<&super::ranks::Ranks> {
        self.ranks.as_ref()
    }

    pub fn generation(&self) -> u64 {
        self.generation.load(Ordering::Acquire)
    }

    /// Texts indexed, and their mean length in lexemes (1 when none).
    pub fn totals(&self) -> (u64, f32) {
        let documents = self.documents.load(Ordering::Relaxed);
        let length = self.length.load(Ordering::Relaxed);
        (documents, if documents == 0 { 1.0 } else { (length as f32 / documents as f32).max(1.0) })
    }

    pub fn terms(&self) -> usize {
        self.inner.read().len()
    }

    /// One text's lexemes, each with its item: counted, and the new ones
    /// kept and written to the file.
    pub fn observe(&self, lexemes: &[(&str, u64)], length: usize) {
        self.documents.fetch_add(1, Ordering::Relaxed);
        self.length.fetch_add(length as u64, Ordering::Relaxed);
        // Known lexemes are counted under the read lock, which writers of
        // other rows share; only a text with a new lexeme takes the write
        // lock.
        let mut unknown: Vec<(&str, u64)> = Vec::new();
        {
            let inner = self.inner.read();
            for &(term, item) in lexemes {
                match inner.find(term, item) {
                    Some(id) => inner.count_more(id, 1),
                    None => unknown.push((term, item)),
                }
            }
        }
        if !unknown.is_empty() {
            let mut appended = Vec::new();
            {
                let mut inner = self.inner.write();
                for (term, item) in unknown {
                    if !valid(term) {
                        continue;
                    }
                    if inner.add(term, item, 1) {
                        appended.extend_from_slice(term.as_bytes());
                        appended.push(b'\n');
                    }
                }
            }
            if !appended.is_empty() {
                self.generation.fetch_add(1, Ordering::AcqRel);
                self.append(&appended);
            }
        }
        self.maybe_save();
    }

    /// Everything forgotten: the index is being built again from the rows.
    pub fn clear(&self) {
        let mut file = self.file.lock();
        *self.inner.write() = Inner::new();
        self.documents.store(0, Ordering::Relaxed);
        self.length.store(0, Ordering::Relaxed);
        self.documents_at_save.store(0, Ordering::Relaxed);
        self.generation.fetch_add(1, Ordering::AcqRel);
        *file = None;
        if let Some(ranks) = &self.ranks {
            ranks.clear();
        }
        if let Some(path) = &self.path {
            let _ = std::fs::remove_file(path);
            let _ = std::fs::remove_file(rank_path(path));
        }
    }

    fn append(&self, lines: &[u8]) {
        let Some(path) = &self.path else { return };
        let mut guard = self.file.lock();
        if guard.is_none() {
            // The first append of this run: the file is opened, with its
            // header when it is new or was another index's.
            let fresh = !self.restored || !path.exists();
            // Emptied by a handle of its own: one opened to append may not
            // shorten its file on Windows, where no lexicon was kept.
            let emptied = if fresh { std::fs::File::create(path).map(drop) } else { Ok(()) };
            let opened = emptied.and_then(|()| std::fs::OpenOptions::new().create(true).append(true).open(path)).and_then(|mut file| {
                if fresh {
                    file.write_all(format!("{}\n", self.header).as_bytes())?;
                }
                Ok(file)
            });
            match opened {
                Ok(file) => *guard = Some(Appender { file, dirty: false }),
                Err(e) => {
                    log::warn!("lexicon {}: {e}", path.display());
                    return;
                }
            }
        }
        let appender = guard.as_mut().expect("opened");
        if let Err(e) = appender.file.write_all(lines) {
            log::warn!("lexicon {}: {e}", path.display());
            return;
        }
        appender.dirty = true;
        drop(guard);
        self.sync_soon();
    }

    /// Syncs the file about a second from now, on a thread of its own, one
    /// at a time.
    fn sync_soon(&self) {
        if self.syncing.swap(true, Ordering::AcqRel) {
            return;
        }
        let Some(me) = by_id(self.id) else {
            self.syncing.store(false, Ordering::Release);
            return;
        };
        let syncing = self.syncing.clone();
        let run = move || {
            std::thread::sleep(std::time::Duration::from_secs(1));
            syncing.store(false, Ordering::Release);
            let mut guard = me.file.lock();
            if let Some(appender) = guard.as_mut().filter(|a| a.dirty) {
                appender.dirty = false;
                let _ = appender.file.sync_data();
            }
        };
        if std::thread::Builder::new().name("rdb-lexicon-sync".to_string()).spawn(run).is_err() {
            self.syncing.store(false, Ordering::Release);
        }
    }

    fn maybe_save(&self) {
        if self.path.is_none() {
            return;
        }
        let documents = self.documents.load(Ordering::Relaxed);
        let at_save = self.documents_at_save.load(Ordering::Relaxed);
        if documents.saturating_sub(at_save) < (at_save / 8).max(4096) {
            return;
        }
        self.save_in_background();
    }

    /// The build that read every row is done, or the server is stopping:
    /// the counts are worth writing down, and what the lists grew past
    /// their contents is given back.
    pub fn save_in_background(&self) {
        self.inner.write().fit();
        if let Some(ranks) = &self.ranks {
            ranks.fit();
        }
        if self.path.is_none() || self.saving.swap(true, Ordering::AcqRel) {
            return;
        }
        let Some(me) = by_id(self.id) else {
            self.saving.store(false, Ordering::Release);
            return;
        };
        self.documents_at_save.store(self.documents.load(Ordering::Relaxed), Ordering::Relaxed);
        let saving = self.saving.clone();
        let run = move || {
            me.save();
            saving.store(false, Ordering::Release);
        };
        if std::thread::Builder::new().name("rdb-lexicon-save".to_string()).spawn(run).is_err() {
            self.saving.store(false, Ordering::Release);
        }
    }

    /// Rewrites the file whole: to a temporary name, synced, renamed over
    /// the last. Appends wait for it, so none lands in the file it replaces.
    pub fn save(&self) {
        let Some(path) = &self.path else { return };
        let mut guard = self.file.lock();
        let mut bytes = Vec::new();
        {
            let inner = self.inner.read();
            bytes.reserve(inner.text.len() + inner.len() * 4 + 64);
            bytes.extend_from_slice(self.header.as_bytes());
            bytes.push(b'\n');
            bytes.extend_from_slice(
                format!("\t{}\t{}\n", self.documents.load(Ordering::Relaxed), self.length.load(Ordering::Relaxed)).as_bytes(),
            );
            for (id, count) in inner.counts.iter().enumerate() {
                bytes.extend_from_slice(inner.term(id as u32).as_bytes());
                bytes.push(b'\t');
                bytes.extend_from_slice(count.load(Ordering::Relaxed).to_string().as_bytes());
                bytes.push(b'\n');
            }
        }
        let tmp = PathBuf::from(format!("{}.tmp", path.display()));
        let written = std::fs::File::create(&tmp)
            .and_then(|mut file| file.write_all(&bytes).and_then(|()| file.sync_data()))
            .and_then(|()| std::fs::rename(&tmp, path));
        // Its table or database was dropped as it was written: the directory
        // went, with the temporary file in it. Nothing is left to save.
        let gone = |e: &std::io::Error| e.kind() == std::io::ErrorKind::NotFound;
        if let Err(e) = written {
            if gone(&e) {
                log::debug!("lexicon {}: not saved, its directory is gone", path.display());
            } else {
                log::warn!("lexicon {}: saving it: {e}", path.display());
            }
            let _ = std::fs::remove_file(&tmp);
            return;
        }
        // The ranks after the lexicon: a crash between the two leaves a
        // lexicon with older ranks, whose missing slots are read from the
        // rows (`ranks::top`).
        if let Some(ranks) = &self.ranks
            && let Err(e) = ranks.save(&rank_path(path))
            && !gone(&e)
        {
            log::warn!("lexicon {}: saving its ranks: {e}", path.display());
        }
        // The appender wrote to the file just replaced.
        *guard = std::fs::OpenOptions::new().append(true).open(path).ok().map(|file| Appender { file, dirty: false });
    }

    /// Texts `term` was in (0 for a lexeme never seen).
    pub fn count(&self, term: &str) -> u32 {
        let inner = self.inner.read();
        inner.find(term, crate::core::jsonb::gin_lexeme_item(term)).map_or(0, |id| inner.count_of(id))
    }

    /// The lexemes within `limit` edits of `word`, `word` itself left out,
    /// nearest and then most frequent first, at most [`MAX_FUZZY`].
    pub fn fuzzy(&self, word: &str, limit: usize) -> Vec<Variant> {
        if limit == 0 {
            return Vec::new();
        }
        let chars: Vec<char> = word.chars().collect();
        let mut wanted: Vec<(char, char)> = Vec::with_capacity(chars.len() + 1);
        pairs(&chars, |a, b| wanted.push((a, b)));
        wanted.sort_unstable();
        wanted.dedup();
        // An edit changes at most three of a word's pairs (a swap of two
        // neighbours does), so a lexeme within `limit` edits shares all but
        // `3 × limit` of them.
        let needed = wanted.len().saturating_sub(3 * limit).max(1);
        let inner = self.inner.read();
        let mut shared: HashMap<u32, u16, ahash::RandomState> = HashMap::with_hasher(ahash::RandomState::new());
        for length in chars.len().saturating_sub(limit).max(1)..=chars.len() + limit {
            for &(a, b) in &wanted {
                if let Some(ids) = inner.grams.get(&gram(a, b, length)) {
                    for &id in ids {
                        *shared.entry(id).or_insert(0) += 1;
                    }
                }
            }
        }
        let mut out: Vec<Variant> = Vec::new();
        let mut other: Vec<char> = Vec::new();
        for (id, count) in shared {
            if usize::from(count) < needed {
                continue;
            }
            let term = inner.term(id);
            if term == word {
                continue;
            }
            other.clear();
            other.extend(term.chars());
            if let Some(d) = distance(&chars, &other, limit) {
                out.push(Variant { term: term.to_string(), count: inner.count_of(id), distance: d as u8, prefix: false });
            }
        }
        out.sort_by(|a, b| a.distance.cmp(&b.distance).then(b.count.cmp(&a.count)).then(a.term.cmp(&b.term)));
        out.truncate(MAX_FUZZY);
        out
    }

    /// The lexemes that begin with `prefix` and are longer, most frequent
    /// first, at most [`MAX_PREFIX`].
    pub fn completions(&self, prefix: &str) -> Vec<Variant> {
        if prefix.is_empty() {
            return Vec::new();
        }
        let inner = self.inner.read();
        // A prefix as common as `a` names more lexemes than are worth
        // ranking: the most frequent of the first few thousand. Only the
        // ones kept are copied out.
        let mut ids = inner.beginning(prefix, 4096);
        ids.sort_unstable_by(|a, b| inner.count_of(*b).cmp(&inner.count_of(*a)).then_with(|| inner.term(*a).cmp(inner.term(*b))));
        ids.truncate(MAX_PREFIX);
        ids.into_iter().map(|id| Variant { term: inner.term(id).to_string(), count: inner.count_of(id), distance: 0, prefix: true }).collect()
    }
}

impl Drop for Lexicon {
    fn drop(&mut self) {
        if let Some(mut all) = registry().try_write() {
            // Unless a newer lexicon of the same file has taken the id.
            if all.get(&self.id).is_some_and(|held| std::ptr::eq(held.as_ptr(), self)) {
                all.remove(&self.id);
            }
        }
    }
}

/// Unlinks the saved lexicons of the stem `stem` in `dir`: what a DROP, and
/// a RENAME's or MOVE's source, leaves of them.
pub fn remove_files(dir: &Path, stem: &str) {
    let prefix = format!("{stem}.");
    let Ok(entries) = std::fs::read_dir(dir) else { return };
    for e in entries.flatten() {
        let name = e.file_name();
        let name = name.to_string_lossy();
        if name.starts_with(&prefix)
            && [FILE_SUFFIX, FILE_TMP_SUFFIX, RANK_SUFFIX, RANK_TMP_SUFFIX].iter().any(|suffix| name.ends_with(suffix))
        {
            let _ = std::fs::remove_file(e.path());
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::core::jsonb::gin_lexeme_item as item;

    fn chars(s: &str) -> Vec<char> {
        s.chars().collect()
    }

    fn fed(words: &[&str]) -> Arc<Lexicon> {
        let lexicon = Lexicon::in_memory(false);
        for w in words {
            lexicon.observe(&[(w, item(w))], 1);
        }
        lexicon
    }

    /// An id is all a hand-written call needs to read a lexicon, so where
    /// customers share the server it is not one they can work out.
    #[test]
    fn a_secret_id_is_not_worked_out_from_the_file_or_from_another() {
        let file = |name: &str| std::path::PathBuf::from(format!("/data/{name}/t_body.lex"));
        let (mine, theirs) = (file("c1"), file("c2"));
        // Anybody can hash a path; without a policy that is the id, as before.
        assert_eq!(id_for(Some(&theirs), false), id_for(Some(&theirs), false));
        assert_ne!(id_for(Some(&theirs), true), id_for(Some(&theirs), false));
        // The same while the process runs, so a rebuilt index keeps its id.
        assert_eq!(id_for(Some(&theirs), true), id_for(Some(&theirs), true));
        assert_ne!(id_for(Some(&theirs), true), id_for(Some(&mine), true));
        // One in memory is counted; the count is not the id.
        let (a, b) = (id_for(None, true), id_for(None, true));
        assert!(a.abs_diff(b) > 1 << 20 && a > 1 << 32 && b > 1 << 32, "{a} {b}");
    }

    #[test]
    fn edits_are_counted_with_a_swap_as_one() {
        assert_eq!(distance(&chars("knight"), &chars("knight"), 2), Some(0));
        assert_eq!(distance(&chars("knigth"), &chars("knight"), 1), Some(1));
        assert_eq!(distance(&chars("knigt"), &chars("knight"), 1), Some(1));
        assert_eq!(distance(&chars("knightt"), &chars("knight"), 1), Some(1));
        assert_eq!(distance(&chars("kmight"), &chars("knight"), 1), Some(1));
        assert_eq!(distance(&chars("kmigth"), &chars("knight"), 1), None);
        assert_eq!(distance(&chars("kmigth"), &chars("knight"), 2), Some(2));
        assert_eq!(distance(&chars("abc"), &chars("abcdef"), 2), None);
        assert_eq!(distance(&chars(""), &chars("ab"), 2), Some(2));
        assert_eq!(distance(&chars("ёлка"), &chars("елка"), 1), Some(1));
    }

    #[test]
    fn a_misspelt_word_finds_its_neighbours() {
        let lexicon = fed(&["knight", "night", "knit", "dark", "darker", "park", "restaurant", "restaurants"]);
        let names = |v: Vec<Variant>| v.into_iter().map(|x| (x.term.to_string(), x.distance)).collect::<Vec<_>>();
        assert_eq!(names(lexicon.fuzzy("knigth", 1)), vec![("knight".to_string(), 1)]);
        assert_eq!(names(lexicon.fuzzy("knight", 1)), vec![("night".to_string(), 1)]);
        assert_eq!(names(lexicon.fuzzy("restarant", 2)), vec![("restaurant".to_string(), 1), ("restaurants".to_string(), 2)]);
        assert!(lexicon.fuzzy("dark", 0).is_empty());
        assert_eq!(names(lexicon.fuzzy("zzzzzz", 2)), vec![]);
    }

    #[test]
    fn every_lexeme_within_the_limit_is_found() {
        // Against measuring the word with every lexeme.
        let words: Vec<String> = (0..400u32)
            .map(|i| {
                let mut x = i.wrapping_mul(2654435761);
                (0..3 + (i % 7) as usize).map(|_| { x = x.wrapping_mul(1103515245).wrapping_add(12345); (b'a' + ((x >> 16) % 6) as u8) as char }).collect()
            })
            .collect();
        let refs: Vec<&str> = words.iter().map(String::as_str).collect();
        let lexicon = fed(&refs);
        for word in words.iter().take(60) {
            for limit in 1..=2 {
                let got: std::collections::HashSet<String> = lexicon.fuzzy(word, limit).into_iter().map(|v| v.term.to_string()).collect();
                let mut want: Vec<(usize, String)> = words
                    .iter()
                    .filter(|w| *w != word)
                    .filter_map(|w| distance(&chars(word), &chars(w), limit).map(|d| (d, w.clone())))
                    .collect();
                want.sort();
                want.dedup();
                if want.len() <= MAX_FUZZY {
                    for (_, w) in &want {
                        assert!(got.contains(w), "{word} within {limit}: {w} missed");
                    }
                }
                assert!(got.len() <= MAX_FUZZY);
            }
        }
    }

    #[test]
    fn a_prefix_finds_the_lexemes_it_begins() {
        let lexicon = fed(&["knight", "knit", "knit", "knife", "king", "kn"]);
        let got: Vec<String> = lexicon.completions("kn").into_iter().map(|v| v.term.to_string()).collect();
        assert_eq!(got, vec!["knit", "knife", "knight"]);
        assert!(lexicon.completions("").is_empty());
        assert!(lexicon.completions("q").is_empty());
    }

    #[test]
    fn a_saved_lexicon_is_what_was_seen_with_its_counts() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("t.i.lex");
        {
            let lexicon = Lexicon::open(&path, false);
            assert!(!lexicon.restored());
            lexicon.observe(&[("dark", item("dark")), ("knight", item("knight"))], 2);
            lexicon.observe(&[("dark", item("dark"))], 1);
            lexicon.save();
            // After the save: appended to the new file.
            lexicon.observe(&[("rise", item("rise"))], 1);
        }
        let lexicon = Lexicon::open(&path, false);
        assert!(lexicon.restored());
        assert_eq!((lexicon.count("dark"), lexicon.count("knight"), lexicon.count("rise")), (2, 1, 1));
        assert_eq!(lexicon.totals().0, 2);
        // Another configuration's file is not this index's.
        assert!(!Lexicon::open(&path, true).restored());
    }

    #[test]
    fn a_torn_tail_is_left_out() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("t.i.lex");
        let header = format!("{HEADER_PREFIX} english {}\n", crate::core::text_search::INDEX_DERIVE_VERSION);
        std::fs::write(&path, [header.as_bytes(), b"dark\t3\nknight\nri"].concat()).unwrap();
        // A lexicon without the ranks saved beside it is built again with
        // them, from the rows.
        if crate::core::search::ranks::enabled() {
            assert!(!Lexicon::open(&path, false).restored());
            crate::core::search::ranks::Ranks::new().save(&rank_path(&path)).unwrap();
        }
        let lexicon = Lexicon::open(&path, false);
        assert!(lexicon.restored());
        assert_eq!((lexicon.count("dark"), lexicon.count("knight"), lexicon.count("ri")), (3, 1, 0));
        // Bytes that are not text end the read; what came before is kept.
        std::fs::write(&path, [header.as_bytes(), b"dark\n\xff\xfe\nknight\n"].concat()).unwrap();
        let lexicon = Lexicon::open(&path, false);
        assert_eq!((lexicon.count("dark"), lexicon.count("knight")), (1, 0));
    }
}
