//! An inverted index over a document column, PostgreSQL's GIN for `jsonb`,
//! and over text for full-text search.
//!
//! ```sql
//! CREATE INDEX docs_gin ON docs USING gin (doc);                 -- jsonb_ops
//! CREATE INDEX docs_gin ON docs USING gin (doc jsonb_path_ops);  -- path ops
//! CREATE INDEX docs_fts ON docs USING gin (to_tsvector('english', title || ' ' || body));
//! ```
//!
//! # Full text
//!
//! A full-text index ([`TextSource`]) keys each row by the lexemes of
//! `to_tsvector(<configuration>, <column>)` for each column it reads
//! (`jsonb::gin_lexeme_item`). Its declaration only joins columns with
//! separators that end a word (`ddl::tsvector_expression`), so those lexemes
//! are exactly the document's. A `to_tsvector` of the same configuration
//! over any of the columns, matched `@@` against a query, is answered from
//! `text_search::index_terms`: a lexeme's list, intersected under `&` and a
//! phrase, united under `|`, and nothing for a negation or a prefix.
//!
//! Each document is reduced to a set of 64-bit *items* (`jsonb::gin_items`):
//! its keys and scalars under `jsonb_ops`, its leaf paths under
//! `jsonb_path_ops`. The index maps an item to the slots whose document has
//! it. `doc @> q` is answered by intersecting the lists of `q`'s items, `?`
//! and `?&` likewise for key items, `?|` by their union.
//!
//! # A superset, never a subset
//!
//! The rest of the index layer's rule (see the parent module) holds here
//! through one property, pinned by a property test in `jsonb`: whenever
//! `contains(doc, q)` is true, every item of `q` is an item of `doc`. Items
//! are hashes, so two items may collide; a collision only adds candidates,
//! which the scan rechecks against the whole `WHERE` clause.
//!
//! A query with no items (`doc @> '{}'`, which every object satisfies) cannot
//! be narrowed and is declined.
//!
//! # Removal is lazy
//!
//! A common item (`"status": "shipped"`) has a posting list of a large share
//! of the table, and vacuum forgets reclaimed slots one at a time. Removing
//! each from every list it is on would cost a list's length per slot. Slots
//! are never reused until a rebuild renumbers them (`VACUUM FULL`), so a
//! forgotten slot only has to stop being *returned*: its presence bit is
//! cleared and lookups skip it. The lists are compacted once forgotten
//! slots are a quarter of the slots the lists hold.
//!
//! A compaction removes only slots it was told were forgotten, never every
//! slot whose presence bit is clear: an insert writes a new slot's entries
//! before it sets the slot's bit, and a compaction in between would take
//! that slot off its lists for good.
//!
//! An in-place overwrite adds the new document's items and leaves the old
//! ones: a stale item on a live slot costs a candidate, never an answer.

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};

use ahash::RandomState;
use parking_lot::{Mutex, RwLock};
use smallvec::SmallVec;

use crate::core::index::IndexDecl;
use crate::core::index::sorted::{SORTED_BLOCK, Sorted, SortedLoad, SortedReject};
use crate::core::index_store::gate::Proof;
use crate::core::jsonb::{self, GinOpclass};
use crate::core::text_search::Config;

const SHARDS: usize = 64;

/// The version of how a document becomes items: [`jsonb::gin_items`] and
/// [`jsonb::gin_key_item`], meaning the item tags, the number
/// canonicalisation in `hash_scalar`, `jsonb_path_ops` folding, the seed and
/// the byte feed. A persisted inverted index records it and is rebuilt when
/// it differs. Bump it with any change that moves one item: the item vectors
/// in `jsonb`'s tests fail on such a change; freeze the new items as the next
/// set, raise this and append that set's row, leaving the old set and row as
/// they are. Vectors that only add coverage go in the `*_ADDED` tables there,
/// with no bump.
///
/// 1: items under XXH64 (`GIN_HASHER_ID` 1). 2: the same byte feed under
/// rapidhash V3 (`GIN_HASHER_ID` 2).
pub const ITEM_DERIVE_VERSION: u32 = 2;

/// The hash under the items, in memory and on disk alike, since a lookup
/// probes every structure with one set of query items. 2: the in-tree
/// rapidhash, frozen at upstream `rapidhash_v3` (`core::hash::rapidhash`),
/// fed through `ItemFeed::rapid`. 1 was the in-tree XXH64, which everything
/// else persisted or routed still uses: an item is about forty bytes hashed
/// once per document and query, where XXH64's serial multiplies made builds
/// 22-25% slower than ahash, and a GIN index rechecks every candidate, so a
/// weaker hash costs only false positives. Raised with `ITEM_DERIVE_VERSION`.
pub const GIN_HASHER_ID: u32 = 2;

pub struct GinIndex {
    pub decl: IndexDecl,
    /// The document column's `write_order`; a full-text index's first
    /// column.
    pub column: u32,
    /// A `jsonb` index's operator class. A full-text index has none, and
    /// carries `Ops`, which nothing reads for it.
    pub opclass: GinOpclass,
    /// What a full-text index keys a row by; `None` for a `jsonb` index.
    pub text: Option<TextSource>,
    /// Item to the slots holding it, each list sorted and distinct. Unused,
    /// and empty, when the index is paged.
    shards: Box<[RwLock<HashMap<u64, Vec<u64>, RandomState>>]>,
    /// The lists on disk, keyed by each item's big-endian bytes, under
    /// `hybrid` or `disk` residency (docs/disk-indexes.md, phase 3).
    paged: Option<super::paged::PagedStore>,
    /// One bit per slot this index holds. A cleared bit is a slot vacuum has
    /// forgotten; its entries stay in the lists until a compaction (until a
    /// run merge, when paged). Shared with the paged store, whose merges drop
    /// the slots it clears.
    present: std::sync::Arc<RwLock<Vec<u64>>>,
    /// Slots whose document could not be read into items. Returned with
    /// every lookup.
    unkeyed: RwLock<Vec<u64>>,
    /// Entries in the lists, and how many slots were forgotten since the
    /// last compaction. A forgotten slot is on a list at most once, so a
    /// list's length less `forgotten` bounds the live slots on it.
    entries: AtomicU64,
    forgotten: AtomicU64,
    /// The slots `forgotten` counts: what the next compaction removes.
    forgotten_slots: Mutex<Vec<u64>>,
    /// Set bits in `present`, kept under its lock: what a list is measured
    /// against to tell whether it filters anything at all.
    live: AtomicU64,
    /// An approximate vector index's graph (`core::vector_graph`): what it
    /// answers from. Its lists stay empty; the presence bits and the
    /// unkeyed slots are kept as for any index.
    graph: Option<crate::core::vector_graph::Graph>,
    /// Where the graph's shape is saved (`Placement::graph_file`); `None`
    /// for a table with no directory of its own, or with the cache off.
    graph_file: Option<std::path::PathBuf>,
    /// Whether the build that reads every row has finished since the last
    /// clear: before it has, the graph is not saved.
    graph_built: std::sync::atomic::AtomicBool,
    /// A save is being written.
    graph_saving: std::sync::Arc<std::sync::atomic::AtomicBool>,
    /// The lexemes this index has seen, with how many texts each was in:
    /// what a `search_text` column's typed words are corrected and
    /// completed against (`core::search::lexicon`). Kept by the index a
    /// `search_text` column is given (`search::is_search_index`), fed with
    /// every text indexed and never taken from: a deleted text's lexemes
    /// stay counted until the index is built again.
    lexicon: Option<std::sync::Arc<crate::core::search::lexicon::Lexicon>>,
}

/// What a lookup is asked.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum GinQuery {
    /// Slots having every item (`@>`, `?`, `?&`).
    All(Vec<u64>),
    /// Slots having any item (`?|`).
    Any(Vec<u64>),
    /// About the `ef` nearest rows to `query` (its numbers' bits) in an
    /// approximate vector index's graph. Never declined for its breadth:
    /// it is as broad as it is asked to be.
    /// `width`: how wide the graph is walked (`hnsw.ef_search`), 0 for
    /// this index's own choice.
    Nearest { query: Vec<u32>, ef: usize, width: usize },
    /// Every row whose vector is near enough to `query` for a search by
    /// meaning to find it (`search::query::SIMILARITY_FLOOR`), by comparing
    /// each vector of a cosine index.
    Alike { query: Vec<u32> },
}

/// What the vectors an index holds may be off the rows' own by, as a cosine:
/// they are kept in fewer bits.
const COSINE_SLACK: f32 = 0.02;

/// How many rows a key index may leave of a table for a search by meaning
/// to read them all, rather than compare every vector the table has.
const FEW_ROWS: usize = 4096;

/// How many of them [`search_top`] compares one by one rather than walk the
/// graph for: the walk finds the nearest of the whole table, which may all
/// be rows the key index leaves out.
const WEIGHED_ROWS: usize = 65_536;

/// What a full-text index reduces a row to: the lexemes of
/// `to_tsvector(<configuration>, <column>)` for each of `columns`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TextSource {
    /// The text search configuration the lexemes are of.
    pub config: Config,
    /// The text columns, by `write_order`.
    pub columns: Vec<u32>,
    /// A trigram index (`gin_trgm_ops`): the row is keyed by the three-byte
    /// sequences of its one column (`jsonb::gin_trigram_items`), not by
    /// lexemes, and `config` means nothing.
    pub trigram: bool,
    /// An approximate vector index over one `real[]` column: the row is a
    /// node of the index's graph (`core::vector_graph`), not items.
    pub ann: bool,
    /// An index over one `tsvector` column (`USING gin (v)`): the row is
    /// keyed by the lexemes its stored vector holds, as written, with no
    /// configuration applied; `config` means nothing.
    pub stored_vector: bool,
    /// An index over one array column (`USING gin (tags)`, PostgreSQL's
    /// `array_ops`): the row is keyed by its elements
    /// (`jsonb::gin_element_item`), and answers `@>`, `&&` and `=`.
    pub elements: bool,
}

impl TextSource {
    /// The items of a row, or `None` when a column could not be read (or is
    /// not UTF-8), which makes the row a candidate for every lookup.
    pub fn items<'a>(&self, get: &dyn Fn(u32) -> Option<&'a [u8]>) -> Option<Vec<u64>> {
        let mut items = Vec::new();
        if self.ann {
            // Keyed by its graph (`GinIndex::insert_from`), not by items.
            return Some(items);
        }
        if self.elements {
            for &column in &self.columns {
                let raw = get(column)?;
                // A NULL array, or an empty one: no element to key.
                if raw.is_empty() {
                    continue;
                }
                let (oid, _, elements) = crate::core::value_codec::decode_array_dims(raw)?;
                if !elements.is_empty() && !jsonb::element_items_cover(oid) {
                    return None;
                }
                items.extend(elements.into_iter().flatten().map(jsonb::gin_element_item));
            }
            items.sort_unstable();
            items.dedup();
            return Some(items);
        }
        if self.trigram {
            for &column in &self.columns {
                jsonb::gin_trigram_items(get(column)?, &mut items);
            }
            // A long value repeats its trigrams; a list holds a slot once.
            items.sort_unstable();
            items.dedup();
            return Some(items);
        }
        for &column in &self.columns {
            let text = std::str::from_utf8(get(column)?).ok()?;
            if self.stored_vector {
                for (lexeme, _) in crate::core::text_search::vector_entries(text) {
                    items.push(jsonb::gin_lexeme_item(&lexeme));
                }
                continue;
            }
            for lexeme in crate::core::text_search::lexemes_in(self.config, text) {
                items.push(jsonb::gin_lexeme_item(&lexeme.text));
            }
        }
        Some(items)
    }

    /// Whether a `to_tsvector` of this configuration over `columns` is
    /// answered by this index: the same configuration, and columns it keys.
    ///
    /// A stored-vector index answers a match against its own column, under
    /// any configuration: the vector's lexemes are what it keys, and a
    /// stored-vector leaf (`text_leaf`) says so with `stored`.
    pub fn covers(&self, config: Config, columns: &[u32]) -> bool {
        !self.trigram
            && !self.ann
            && !self.stored_vector
            && !self.elements
            && self.config == config
            && columns.iter().all(|c| self.columns.contains(c))
    }

    /// Whether this is a stored-vector index over `column`.
    pub fn keys_vector(&self, column: u32) -> bool {
        self.stored_vector && self.columns == [column]
    }
}

impl GinIndex {
    /// The build that read every row is done (`TableIndexes::set_ready_at`,
    /// before the indexes are published): a restored graph drops the nodes
    /// no row confirmed, and a graph that is not what its file holds is
    /// saved.
    pub fn build_finished(&self, proof: Proof<'_>) {
        crate::core::index_store::census::mutation(proof, self as *const Self as usize, "GinIndex::build_finished");
        if let Some(lexicon) = &self.lexicon {
            lexicon.save_in_background();
        }
        let Some(graph) = &self.graph else { return };
        let differs = graph.build_finished();
        self.graph_built.store(true, Ordering::Release);
        if differs {
            self.save_graph();
        }
    }

    /// The lexicon of a `search_text` column's index.
    pub fn lexicon(&self) -> Option<&std::sync::Arc<crate::core::search::lexicon::Lexicon>> {
        self.lexicon.as_ref()
    }

    /// Whether what this index keeps beside its lists is what an earlier
    /// run saved: a lexicon that was not read from its file holds nothing
    /// of the rows a snapshot's lists would bring back, so such an index is
    /// built from the rows.
    pub fn lexicon_restored(&self) -> bool {
        self.lexicon.as_ref().is_none_or(|l| l.restored())
    }

    /// Writes the graph's shape beside the table, on a thread of its own:
    /// a file to a temporary name, renamed over the last. Not synced: a
    /// file a crash cut short fails its checksum and the graph is built.
    fn save_graph(&self) {
        let (Some(graph), Some(path)) = (&self.graph, &self.graph_file) else { return };
        if self.graph_saving.swap(true, Ordering::AcqRel) {
            return;
        }
        let bytes = graph.saved();
        let (path, saving, name) = (path.clone(), self.graph_saving.clone(), self.decl.name.clone());
        let write = move || {
            let tmp = path.with_extension("hnsw.tmp");
            if let Err(e) = std::fs::write(&tmp, &bytes).and_then(|()| std::fs::rename(&tmp, &path)) {
                log::warn!("index {name}: saving its graph to {}: {e}", path.display());
                let _ = std::fs::remove_file(&tmp);
            }
            saving.store(false, Ordering::Release);
        };
        if std::thread::Builder::new().name("rdb-hnsw-save".to_string()).spawn(write).is_err() {
            self.graph_saving.store(false, Ordering::Release);
        }
    }

    /// The distance an approximate vector index is built for.
    pub fn metric(&self) -> Option<crate::core::vector_graph::AnnMetric> {
        self.graph.as_ref().map(|g| g.metric())
    }

    pub fn new(decl: IndexDecl, column: u32, opclass: GinOpclass) -> GinIndex {
        Self::new_in(decl, column, opclass, None)
    }

    /// A full-text index over `source`, paged as [`Self::new_in`] decides.
    pub fn new_text_in(
        decl: IndexDecl,
        source: TextSource,
        placement: Option<&super::paged::Placement>,
    ) -> GinIndex {
        // A vector index is its graph, which lives in memory whatever the
        // residency.
        let budgets = placement
            .filter(|_| !source.ann && super::paged::residency() != super::paged::Residency::Memory)
            .map(|p| (p, super::paged::Budgets::current()));
        let column = source.columns.first().copied().unwrap_or(0);
        let graph_file = placement.filter(|_| source.ann && crate::core::vector::graph_cache()).map(|p| p.graph_file(&decl.name));
        let lexicon = (!source.ann && !source.trigram && source.columns.len() == 1 && crate::core::search::is_search_index(&decl.name)).then(|| {
            match placement {
                Some(p) => crate::core::search::lexicon::Lexicon::open(&p.lexicon_file(&decl.name), source.config == Config::SIMPLE),
                None => crate::core::search::lexicon::Lexicon::in_memory(source.config == Config::SIMPLE),
            }
        });
        let mut index = Self::build(decl, column, GinOpclass::Ops, Some(source), budgets);
        index.lexicon = lexicon;
        if let (Some(path), Some(graph)) = (graph_file, index.graph.as_mut()) {
            // What an earlier run saved of this graph: its nodes wait for
            // the build that reads every row to confirm them.
            match std::fs::read(&path) {
                Ok(bytes) => match crate::core::vector_graph::Graph::restore_quantized(graph.metric(), &bytes, graph.quantized()) {
                    Some(restored) => *graph = restored,
                    None => log::warn!("index {}: {} is not a saved graph of it; building it", index.decl.name, path.display()),
                },
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                Err(e) => log::warn!("index {}: reading {}: {e}; building it", index.decl.name, path.display()),
            }
            index.graph_file = Some(path);
        }
        index
    }

    /// [`Self::new`], paged under `placement` when the residency is `hybrid`
    /// or `disk`, as `LiveIndex::new_in` decides it.
    pub fn new_in(
        decl: IndexDecl,
        column: u32,
        opclass: GinOpclass,
        placement: Option<&super::paged::Placement>,
    ) -> GinIndex {
        let budgets = placement
            .filter(|_| super::paged::residency() != super::paged::Residency::Memory)
            .map(|p| (p, super::paged::Budgets::current()));
        Self::build(decl, column, opclass, None, budgets)
    }

    /// A paged gin index with budgets of its own, for tests.
    #[cfg(test)]
    pub(crate) fn new_paged(
        decl: IndexDecl,
        column: u32,
        opclass: GinOpclass,
        placement: &super::paged::Placement,
        budgets: super::paged::Budgets,
    ) -> GinIndex {
        let g = Self::build(decl, column, opclass, None, Some((placement, budgets)));
        assert!(g.paged.is_some(), "the store must open");
        g
    }

    fn build(
        decl: IndexDecl,
        column: u32,
        opclass: GinOpclass,
        text: Option<TextSource>,
        paged: Option<(&super::paged::Placement, super::paged::Budgets)>,
    ) -> GinIndex {
        let present = std::sync::Arc::new(RwLock::new(Vec::new()));
        let paged = paged.and_then(|(placement, budgets)| {
            super::paged::PagedStore::open(placement, &decl.name, budgets, present.clone())
                .map_err(|e| log::error!("index {}: cannot page it, kept in memory: {e}", decl.name))
                .ok()
        });
        let graph = text.as_ref().filter(|s| s.ann).map(|_| {
            let metric = match decl.method {
                super::decl::Method::Ann { metric } => metric,
                _ => crate::core::vector_graph::AnnMetric::L2,
            };
            // A semantic `search_text` column's index: one byte an element
            // in memory (384 bytes a row, not 1536). It only proposes rows;
            // a search scores each from the vector the row stores.
            if crate::core::search::is_vector_index(&decl.name) {
                crate::core::vector_graph::Graph::with_quantized(metric, true)
            } else {
                crate::core::vector_graph::Graph::new(metric)
            }
        });
        GinIndex {
            graph,
            graph_file: None,
            graph_built: std::sync::atomic::AtomicBool::new(false),
            graph_saving: std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false)),
            lexicon: None,
            decl,
            column,
            opclass,
            text,
            shards: (0..SHARDS).map(|_| RwLock::new(HashMap::with_hasher(RandomState::new()))).collect(),
            paged,
            present,
            unkeyed: RwLock::new(Vec::new()),
            entries: AtomicU64::new(0),
            forgotten: AtomicU64::new(0),
            forgotten_slots: Mutex::new(Vec::new()),
            live: AtomicU64::new(0),
        }
    }

    /// What decides this index's entries, for `TableIndexes::shape_hash`.
    /// Destructured whole, so a new field does not compile until it is placed
    /// on one side or the other; the rest is the entries themselves.
    pub(super) fn shape(&self) -> (&IndexDecl, u32, GinOpclass, Option<&TextSource>) {
        let GinIndex {
            decl,
            column,
            opclass,
            text,
            graph: _,
            graph_file: _,
            graph_built: _,
            graph_saving: _,
            lexicon: _,
            shards: _,
            paged: _,
            present: _,
            unkeyed: _,
            entries: _,
            forgotten: _,
            forgotten_slots: _,
            live: _,
        } = self;
        (decl, *column, *opclass, text.as_ref())
    }

    #[inline]
    fn shard(item: u64) -> usize {
        // The items are already hashes; their low bits spread evenly.
        (item as usize) % SHARDS
    }

    fn set_present(&self, slot: u64, on: bool) {
        let w = (slot / 64) as usize;
        let mut bits = self.present.write();
        if bits.len() <= w {
            if !on {
                return;
            }
            bits.resize((w + 1).next_power_of_two(), 0);
        }
        let was = bits[w] & (1 << (slot % 64)) != 0;
        if on {
            bits[w] |= 1 << (slot % 64);
        } else {
            bits[w] &= !(1 << (slot % 64));
        }
        if was != on {
            if on {
                self.live.fetch_add(1, Ordering::Relaxed);
            } else {
                self.live.fetch_sub(1, Ordering::Relaxed);
            }
        }
    }

    pub fn holds(&self, slot: u64) -> bool {
        let w = (slot / 64) as usize;
        self.present.read().get(w).is_some_and(|word| word & (1 << (slot % 64)) != 0)
    }

    /// Whether this index's lists live on disk.
    pub fn is_paged(&self) -> bool {
        self.paged.is_some()
    }

    /// `item`'s list, sorted and distinct: from its shard, or from every
    /// source of a paged index. `Err` when a run could not be read; the
    /// caller then answers without the index.
    fn list(&self, item: u64) -> std::io::Result<Vec<u64>> {
        match &self.paged {
            Some(store) => store.posting(&item.to_be_bytes()),
            None => Ok(self.shards[Self::shard(item)].read().get(&item).cloned().unwrap_or_default()),
        }
    }

    /// `item`'s list length: an upper bound when paged (a slot may sit in
    /// more than one source, and merged-away slots are counted until then);
    /// a failed read reads as "too many to use".
    fn list_len(&self, item: u64) -> usize {
        match &self.paged {
            Some(store) => store.listed_under(&item.to_be_bytes()).unwrap_or(usize::MAX),
            None => self.shards[Self::shard(item)].read().get(&item).map_or(0, |l| l.len()),
        }
    }

    /// Indexes a version, reading the columns this index keys from `get`:
    /// a `jsonb` index's document column, a full-text index's text columns.
    pub fn insert_from<'a>(&self, proof: Proof<'_>, slot: u64, get: &dyn Fn(u32) -> Option<&'a [u8]>) {
        match &self.text {
            None => self.insert(proof, slot, get(self.column)),
            Some(source) if source.ann => {
                // A NULL or an empty vector is in no answer (its distance
                // is NULL). One that cannot be read, or that the graph
                // cannot place, is a candidate of every search.
                let placed = match source.columns.first().and_then(|c| get(*c)) {
                    Some(raw) if !raw.is_empty() => match (crate::core::vector::stored_floats(raw), &self.graph) {
                        (Some(v), Some(graph)) => {
                            let placed = graph.insert(slot, &v);
                            // Saved again once a fifth of it is new, and
                            // not while the build that opens it runs.
                            if self.graph_file.is_some()
                                && self.graph_built.load(Ordering::Acquire)
                                && graph.unsaved() > (graph.len() as u64 / 5).max(10_000)
                            {
                                self.save_graph();
                            }
                            placed
                        }
                        _ => false,
                    },
                    _ => true,
                };
                self.insert_items(proof, slot, placed.then(Vec::new))
            }
            Some(source) => match &self.lexicon {
                // The text's lexemes once, for the lists and the lexicon.
                Some(lexicon) => {
                    let raw = source.columns.first().and_then(|c| get(*c));
                    // A NULL text has no lexeme: nothing to rank, and
                    // nothing left to read of it.
                    if raw.is_none()
                        && let Some(ranks) = lexicon.ranks()
                    {
                        ranks.insert(slot, 0, &[]);
                    }
                    let items = raw.and_then(|raw| std::str::from_utf8(raw).ok()).map(|text| {
                        let lexemes = crate::core::text_search::lexemes_in(source.config, text);
                        let seen: Vec<(&str, u64)> = lexemes.iter().map(|l| (l.text.as_str(), jsonb::gin_lexeme_item(&l.text))).collect();
                        if !seen.is_empty() {
                            lexicon.observe(&seen, lexemes.iter().map(|l| l.positions.len()).sum());
                        }
                        if let Some(ranks) = lexicon.ranks() {
                            let (length, entries) = crate::core::search::doc::entries_of(&lexemes);
                            ranks.insert(slot, length, &entries);
                        }
                        seen.into_iter().map(|(_, item)| item).collect::<Vec<u64>>()
                    });
                    self.insert_items(proof, slot, items)
                }
                None => self.insert_items(proof, slot, source.items(get)),
            },
        }
    }

    /// Indexes the document a version holds (its bytes; empty for `NULL`),
    /// or, given `None`, makes it a candidate for every lookup. A full-text
    /// index takes its columns through [`Self::insert_from`]; handed one
    /// document it can only make the row such a candidate.
    pub fn insert(&self, proof: Proof<'_>, slot: u64, document: Option<&[u8]>) {
        if self.text.is_some() {
            return self.insert_items(proof, slot, None);
        }
        let mut items = Vec::new();
        let items = match document.map(|d| jsonb::gin_items(d, self.opclass, &mut items)) {
            Some(Some(())) => Some(items),
            _ => None,
        };
        self.insert_items(proof, slot, items)
    }

    /// Indexes a version under `items`; `None` (unreadable) makes it a
    /// candidate for every lookup, never a missed row.
    fn insert_items(&self, _proof: Proof<'_>, slot: u64, items: Option<Vec<u64>>) {
        crate::core::index_store::census::mutation(_proof, self as *const Self as usize, "GinIndex::insert");
        let mut items = match items {
            Some(items) => items,
            // Unreadable: a candidate for every lookup, never a missed row.
            None => {
                let mut unkeyed = self.unkeyed.write();
                if !unkeyed.contains(&slot) {
                    unkeyed.push(slot);
                }
                drop(unkeyed);
                self.set_present(slot, true);
                return;
            }
        };
        items.sort_unstable();
        items.dedup();
        if let Some(store) = &self.paged {
            // The bit before the entries, the reverse of the maps: a run
            // merge drops the slots whose bit it reads clear
            // (`paged`'s module docs).
            self.set_present(slot, true);
            self.entries.fetch_add(items.len() as u64, Ordering::Relaxed);
            for item in items {
                store.insert(slot, super::KeyBuf::from_slice(&item.to_be_bytes()));
            }
            return;
        }
        let mut added = 0u64;
        for item in items {
            let mut shard = self.shards[Self::shard(item)].write();
            let list = shard.entry(item).or_default();
            // Slots arrive in ascending order almost always: a new version
            // is appended. Out of order only for concurrent writers and
            // in-place overwrites.
            match list.last() {
                Some(&last) if last < slot => list.push(slot),
                None => list.push(slot),
                _ => match list.binary_search(&slot) {
                    Ok(_) => continue,
                    Err(at) => list.insert(at, slot),
                },
            }
            added += 1;
        }
        self.entries.fetch_add(added, Ordering::Relaxed);
        self.set_present(slot, true);
    }

    /// Takes `slots`, about to be forgotten, off the unkeyed list in one pass.
    pub(super) fn forget_unkeyed(&self, proof: Proof<'_>, slots: &[u64]) {
        crate::core::index_store::census::mutation(proof, self as *const Self as usize, "GinIndex::forget_unkeyed");
        if self.unkeyed.read().is_empty() {
            return;
        }
        let gone: std::collections::HashSet<u64> = slots.iter().copied().collect();
        self.unkeyed.write().retain(|s| !gone.contains(s));
    }

    /// Forgets a reclaimed slot. See the module notes on why the lists keep
    /// it until a compaction.
    pub fn forget(&self, proof: Proof<'_>, slot: u64) {
        crate::core::index_store::census::mutation(proof, self as *const Self as usize, "GinIndex::forget");
        if !self.holds(slot) {
            return;
        }
        if !self.unkeyed.read().is_empty() {
            self.unkeyed.write().retain(|s| *s != slot);
        }
        self.set_present(slot, false);
        if let Some(graph) = &self.graph {
            graph.remove(slot);
        }
        // Paged: the cleared bit is the whole record; the run merges drop the
        // slot's entries, and lookups skip it meanwhile.
        if self.paged.is_some() {
            return;
        }
        // Counted before it is listed, so a compaction that takes the slot
        // never subtracts it before it was added: the count stays at least
        // the forgotten entries on any one list, which lookups rely on.
        let forgotten = self.forgotten.fetch_add(1, Ordering::Relaxed) + 1;
        self.forgotten_slots.lock().push(slot);
        // Compact once forgotten slots are a quarter of the slots the lists
        // hold. Counted in slots on both sides: a slot leaves as many
        // entries as its document had items, and a slot count measured
        // against entries never fired for documents of eight items or more,
        // so their lists grew until a rebuild.
        let held = self.live.load(Ordering::Relaxed) + forgotten;
        if forgotten.saturating_mul(4) > held.max(512) {
            self.compact(proof);
        }
    }

    /// Drops every entry of the slots forgotten so far from every list.
    ///
    /// Only those slots: a clear presence bit does not mean forgotten, it is
    /// also a slot whose insert has written its entries and not yet set its
    /// bit, and removing those would drop a live row from every answer.
    pub fn compact(&self, _proof: Proof<'_>) {
        crate::core::index_store::census::mutation(_proof, self as *const Self as usize, "GinIndex::compact");
        let gone = std::mem::take(&mut *self.forgotten_slots.lock());
        let Some(&max) = gone.iter().max() else {
            return;
        };
        let mut bits = vec![0u64; (max / 64) as usize + 1];
        for &s in &gone {
            bits[(s / 64) as usize] |= 1 << (s % 64);
        }
        if let Some(ranks) = self.lexicon.as_ref().and_then(|l| l.ranks()) {
            ranks.compact(&bits);
        }
        let mut removed = 0u64;
        for shard in self.shards.iter() {
            let mut shard = shard.write();
            shard.retain(|_, list| {
                let before = list.len();
                list.retain(|s| bits.get((*s / 64) as usize).is_none_or(|w| w & (1 << (s % 64)) == 0));
                removed += (before - list.len()) as u64;
                !list.is_empty()
            });
        }
        // Subtracted, not reset: inserts and forgets that ran beside this
        // were counted and are not part of what it removed. Saturating, as a
        // `clear` beside it may already have zeroed them.
        let sub = |counter: &AtomicU64, n: u64| {
            let _ = counter.try_update(Ordering::Relaxed, Ordering::Relaxed, |c| Some(c.saturating_sub(n)));
        };
        sub(&self.entries, removed);
        sub(&self.forgotten, gone.len() as u64);
    }

    pub fn clear(&self, _proof: Proof<'_>) {
        crate::core::index_store::census::mutation(_proof, self as *const Self as usize, "GinIndex::clear");
        for shard in self.shards.iter() {
            shard.write().clear();
        }
        if let Some(graph) = &self.graph {
            graph.clear();
            self.graph_built.store(false, Ordering::Release);
        }
        if let Some(store) = &self.paged {
            store.clear();
        }
        if let Some(lexicon) = &self.lexicon {
            lexicon.clear();
        }
        let mut present = self.present.write();
        present.clear();
        self.live.store(0, Ordering::Relaxed);
        drop(present);
        self.unkeyed.write().clear();
        self.entries.store(0, Ordering::Relaxed);
        self.forgotten.store(0, Ordering::Relaxed);
        self.forgotten_slots.lock().clear();
    }

    /// Every item's list, then the unkeyed slots, then the presence bits, as
    /// one sorted stream (hook C3, see [`super::sorted`]): what a snapshot's
    /// GIN section holds. Stops at the first error `f` returns, and returns
    /// it.
    ///
    /// The lists go out without the slots in `forgotten_slots`, exactly
    /// those, as a compaction would leave them (owner's invariant 3, N37).
    /// Not fewer: a forgotten slot whose entries went out would come back
    /// from a load with its presence bit clear and no record that it was
    /// forgotten, so no compaction would ever take it off its lists, and
    /// every later snapshot would carry it forward. Not more: a clear
    /// presence bit is also a slot whose insert has written its entries and
    /// not yet set its bit, so filtering by the bit would drop a live row
    /// from every answer after a load (the compaction bug of de3651a). This
    /// relies on slots never being reused until a rebuild renumbers them: a
    /// forgotten slot's entries are all stale.
    ///
    /// The presence bits are read before the lists are swept, though they
    /// go out last, as `LiveIndex::for_each_sorted` reads them and for the
    /// same reason: `insert` lists a slot's items before it sets its bit, so
    /// every slot whose bit the stream carries is on its lists when the
    /// sweep begins, and a loaded index never holds a slot it cannot find,
    /// whether or not the seal's gate kept writers out. They are read after
    /// `forgotten_slots`: a forget between the two then leaves the slot's
    /// bit clear and its items in, a stale superset (N37's leak), never a
    /// held slot whose items were dropped.
    ///
    /// Each list is read under its shard's lock and copied out, a block of
    /// [`super::sorted::SORTED_BLOCK`] items at a time, never across `f`; as
    /// for a `LiveIndex`, the stream is one state of the index only while
    /// nothing writes it, which a seal guarantees.
    pub fn for_each_sorted<E>(&self, mut f: impl FnMut(Sorted<'_, u64>) -> Result<(), E>) -> Result<(), E> {
        // As a compaction marks them.
        let gone = self.forgotten_slots.lock().clone();
        // Before the sweep, after `gone`: see above.
        let present = self.present.read().clone();
        let mut bits = vec![0u64; gone.iter().max().map_or(0, |m| (m / 64) as usize + 1)];
        for &s in &gone {
            bits[(s / 64) as usize] |= 1 << (s % 64);
        }
        let kept = |s: &u64| bits.get((*s / 64) as usize).is_none_or(|w| w & (1 << (s % 64)) == 0);
        if let Some(store) = &self.paged {
            // Every source merged, a superset; a read that fails ends the
            // stream before its closing parts, which a `SortedLoad` refuses.
            let mut stopped: Option<E> = None;
            let read = store.for_each_key(false, |key, slots| {
                let item = u64::from_be_bytes(key.try_into().map_err(|_| std::io::Error::other("an item key is not 8 bytes"))?);
                f(Sorted::Entry(item, slots)).map_err(|e| {
                    stopped = Some(e);
                    std::io::Error::other("stopped")
                })
            });
            if let Some(e) = stopped {
                return Err(e);
            }
            if let Err(e) = read {
                log::error!("index {}: reading its runs: {e}; the stream ends short", self.decl.name);
                return Ok(());
            }
        } else {
        let mut items: Vec<u64> = Vec::new();
        for shard in self.shards.iter() {
            items.extend(shard.read().keys().copied());
        }
        items.sort_unstable();
        let mut block: Vec<(u64, Vec<u64>)> = Vec::with_capacity(SORTED_BLOCK);
        for chunk in items.chunks(SORTED_BLOCK) {
            block.clear();
            for &item in chunk {
                let list: Vec<u64> = match self.shards[Self::shard(item)].read().get(&item) {
                    Some(list) if gone.is_empty() => list.clone(),
                    Some(list) => list.iter().copied().filter(kept).collect(),
                    None => continue,
                };
                // A list of forgotten slots only is one a compaction drops.
                if !list.is_empty() {
                    block.push((item, list));
                }
            }
            for (item, list) in &block {
                f(Sorted::Entry(*item, list))?;
            }
        }
        }
        // `forget` takes a slot off the unkeyed list itself.
        let mut unkeyed = self.unkeyed.read().clone();
        unkeyed.sort_unstable();
        unkeyed.dedup();
        f(Sorted::Unkeyed(&unkeyed))?;
        f(Sorted::Present(super::sorted::trimmed(&present)))
    }

    /// Builds this index from a sorted stream (hook C9, see
    /// [`super::sorted`]): a snapshot's GIN section, as
    /// [`Self::for_each_sorted`] gave it. Checked complete before anything
    /// is touched, and adding without removing, as `LiveIndex::load_sorted`
    /// does, for the same reasons: a refused stream leaves the index as it
    /// was, and an accepted one keeps it a superset.
    ///
    /// The counters are recomputed, not carried over (§4, RV19). `live` is
    /// the presence bits set, counted under their lock: it changes only in
    /// `set_present`, so words written straight in would leave it at 0, and
    /// the first forget would wrap it. `entries` grows by the entries added.
    /// `forgotten` and `forgotten_slots` are left as they are, 0 and empty
    /// on the fresh index an open builds: the stream holds no forgotten
    /// slot's entries (C3 left them out), so a compaction owes it nothing.
    pub fn load_sorted(&self, proof: Proof<'_>, stream: SortedLoad<u64>) -> Result<(), SortedReject> {
        crate::core::index_store::census::mutation(proof, self as *const Self as usize, "GinIndex::load_sorted");
        // A graph is not in the stream: refused, so the open rebuilds the
        // table's indexes from its rows, which builds it.
        if self.graph.is_some() {
            return Err(SortedReject::Truncated);
        }
        let (items, unkeyed, present) = stream.into_parts()?;
        if let Some(store) = &self.paged {
            // Bits and unkeyed slots first, then the lists as a run: the
            // order a paged insert keeps.
            {
                let mut held = self.unkeyed.write();
                held.extend(unkeyed);
                held.sort_unstable();
                held.dedup();
            }
            {
                let mut bits = self.present.write();
                if bits.len() < present.len() {
                    bits.resize(present.len(), 0);
                }
                for (held, loaded) in bits.iter_mut().zip(&present) {
                    *held |= *loaded;
                }
                let live: u64 = bits.iter().map(|w| w.count_ones() as u64).sum();
                self.live.store(live, Ordering::Relaxed);
            }
            let added: u64 = items.iter().map(|(_, l)| l.len() as u64).sum();
            let entries = items
                .into_iter()
                .map(|(item, slots)| (super::KeyBuf::from_slice(&item.to_be_bytes()), slots))
                .collect();
            if let Err(e) = store.load(entries) {
                log::error!("index {}: writing its loaded lists: {e}", self.decl.name);
                return Err(SortedReject::Truncated);
            }
            self.entries.fetch_add(added, Ordering::Relaxed);
            return Ok(());
        }
        // Dealt out to the shards first, so each is locked once.
        let mut dealt: Vec<Vec<(u64, &[u64])>> = (0..SHARDS).map(|_| Vec::new()).collect();
        for (item, listed) in &items {
            dealt[Self::shard(*item)].push((*item, &listed[..]));
        }
        let mut added = 0u64;
        for (shard, part) in self.shards.iter().zip(dealt) {
            let mut shard = shard.write();
            shard.reserve(part.len());
            for (item, listed) in part {
                let list = shard.entry(item).or_default();
                if list.is_empty() {
                    list.extend_from_slice(listed);
                    added += listed.len() as u64;
                    continue;
                }
                for &slot in listed {
                    if let Err(at) = list.binary_search(&slot) {
                        list.insert(at, slot);
                        added += 1;
                    }
                }
            }
        }
        self.entries.fetch_add(added, Ordering::Relaxed);
        {
            let mut held = self.unkeyed.write();
            if held.is_empty() {
                *held = unkeyed;
            } else {
                held.extend(unkeyed);
                held.sort_unstable();
                held.dedup();
            }
        }
        // Entries before presence bits, as `insert` orders them.
        let mut bits = self.present.write();
        if bits.len() < present.len() {
            bits.resize(present.len(), 0);
        }
        for (held, loaded) in bits.iter_mut().zip(&present) {
            *held |= *loaded;
        }
        let live: u64 = bits.iter().map(|w| w.count_ones() as u64).sum();
        self.live.store(live, Ordering::Relaxed);
        Ok(())
    }

    /// The lists an `All` query walks, as `(length, item)`: the shortest
    /// first, then each other one that removes enough to be worth walking.
    ///
    /// A list holding nearly every live slot (`jsonb_ops`'s key item for
    /// `status`, which every document has) removes almost nothing, and
    /// walking it costs a probe per candidate. Leaving a list out only keeps
    /// candidates it would have removed, so the answer stays a superset.
    ///
    /// A list's length still counts the entries of forgotten slots, and a
    /// `jsonb_ops` index whose documents have many items may go a long time
    /// between compactions, while `live` counts only present slots. So a
    /// list is measured by the live slots it is sure to hold, its length
    /// less `forgotten` (read by the caller before any list), as the
    /// single-list decline in `lookup` does. Measured by raw length, an
    /// update-heavy table's lists outgrow `live` and a list of two fifths of
    /// the table would be left out as if it held all of it.
    fn walked_lists(&self, items: &[u64], forgotten: usize) -> SmallVec<[(usize, u64); 8]> {
        let mut lists: SmallVec<[(usize, u64); 8]> = items
            .iter()
            .map(|i| (self.list_len(*i), *i))
            .collect();
        lists.sort_unstable();
        let live = self.live.load(Ordering::Relaxed) as usize;
        let universal = live - live / 10;
        let mut first = true;
        lists.retain(|(len, _)| {
            std::mem::take(&mut first) || live < 64 || len.saturating_sub(forgotten) < universal
        });
        lists
    }

    /// Candidate slots, sorted and distinct, or `None` when the answer would
    /// pass `cap` or the query has no items to narrow by.
    ///
    /// Declines as soon as the answer is known to pass `cap`: before copying
    /// anything when one list decides it, and otherwise the moment the walk
    /// has found more. A broad answer used to be built in full, through a
    /// binary search per candidate into every other list, only to be thrown
    /// away at the end.
    pub fn lookup(&self, query: &GinQuery, cap: usize) -> Option<Vec<u64>> {
        // Read first: a compaction that runs after this only makes the
        // bounds below more conservative, never less.
        let forgotten = self.forgotten.load(Ordering::Relaxed) as usize;
        let present = self.present.read();
        let live = |s: u64| present.get((s / 64) as usize).is_some_and(|w| w & (1 << (s % 64)) != 0);
        let mut out = match query {
            GinQuery::All(items) => {
                if items.is_empty() {
                    return None;
                }
                let lists = self.walked_lists(items, forgotten);
                // A forgotten slot is on a list at most once, so a list holds
                // at least its length less the forgotten count of live slots.
                // With one list those are the answer.
                if lists.len() == 1 && lists[0].0.saturating_sub(forgotten) > cap {
                    return None;
                }
                if self.paged.is_some() {
                    // Each list read whole from its sources, then walked as
                    // below. A list that cannot be read declines: a scan
                    // answers instead, never a short list.
                    let owned: Vec<Vec<u64>> = match lists.iter().map(|(_, i)| self.list(*i)).collect() {
                        Ok(v) => v,
                        Err(e) => {
                            log::error!("index {}: {e}; answering without it", self.decl.name);
                            return None;
                        }
                    };
                    let (shortest, rest) = owned.split_first().expect("an item");
                    let mut at: SmallVec<[usize; 8]> = smallvec::smallvec![0; rest.len()];
                    let mut out = Vec::new();
                    'paged_slots: for &s in shortest.iter() {
                        if !live(s) {
                            continue;
                        }
                        for (k, list) in rest.iter().enumerate() {
                            at[k] = super::gallop_to(list, at[k], s);
                            if list.get(at[k]) != Some(&s) {
                                continue 'paged_slots;
                            }
                        }
                        out.push(s);
                        if out.len() > cap {
                            return None;
                        }
                    }
                    out
                } else {
                // Every list is read at once, so their shards are locked in
                // ascending order, each once. Another lookup takes them in
                // the same order and a writer holds one at a time, so no two
                // can wait on each other.
                let mut shards: SmallVec<[usize; 8]> = lists.iter().map(|(_, i)| Self::shard(*i)).collect();
                shards.sort_unstable();
                shards.dedup();
                let guards: SmallVec<[_; 8]> = shards.iter().map(|s| self.shards[*s].read()).collect();
                let walked: SmallVec<[&[u64]; 8]> = lists
                    .iter()
                    .map(|(_, item)| {
                        let at = shards.binary_search(&Self::shard(*item)).expect("locked above");
                        guards[at].get(item).map_or(&[][..], |l| l.as_slice())
                    })
                    .collect();
                // Every list is sorted, so each is walked front to back once,
                // galloping to the next candidate, instead of searched from
                // the start for every one.
                let (shortest, rest) = walked.split_first().expect("an item");
                let mut at: SmallVec<[usize; 8]> = smallvec::smallvec![0; rest.len()];
                let mut out = Vec::new();
                'slots: for &s in shortest.iter() {
                    if !live(s) {
                        continue;
                    }
                    for (k, list) in rest.iter().enumerate() {
                        at[k] = super::gallop_to(list, at[k], s);
                        if list.get(at[k]) != Some(&s) {
                            continue 'slots;
                        }
                    }
                    out.push(s);
                    if out.len() > cap {
                        return None;
                    }
                }
                out
                }
            }
            GinQuery::Any(items) => {
                if items.is_empty() {
                    return None;
                }
                let mut out = Vec::new();
                for item in items {
                    if self.paged.is_some() {
                        if self.list_len(*item).saturating_sub(forgotten) > cap {
                            return None;
                        }
                        match self.list(*item) {
                            Ok(list) => out.extend(list.into_iter().filter(|s| live(*s))),
                            Err(e) => {
                                log::error!("index {}: {e}; answering without it", self.decl.name);
                                return None;
                            }
                        }
                    } else if let Some(list) = self.shards[Self::shard(*item)].read().get(item) {
                        // Every live slot of every list is in the answer.
                        if list.len().saturating_sub(forgotten) > cap {
                            return None;
                        }
                        out.extend(list.iter().copied().filter(|s| live(*s)));
                    }
                    if out.len() > cap {
                        return None;
                    }
                }
                out.sort_unstable();
                out.dedup();
                out
            }
            GinQuery::Nearest { query, ef, width } => {
                // As many as asked for, however many rows there are: the
                // caller orders them by their distance and keeps the best.
                let query: Vec<f32> = query.iter().map(|bits| f32::from_bits(*bits)).collect();
                // The graph is walked wider than the answer asked for: its own
                // distances are exact, so the width buys recall for the price
                // of the walk, and only the nearest `ef` rows are then read.
                // A session that set `hnsw.ef_search` walks that wide, as
                // pgvector does.
                let width = if *width != 0 { *width } else { ef.saturating_mul(4).max(400) };
                let mut out: Vec<u64> =
                    self.graph.as_ref()?.search(&query, width)?.into_iter().filter(|s| live(*s)).take(*ef).collect();
                out.extend(self.unkeyed.read().iter().copied().filter(|s| live(*s)));
                out.sort_unstable();
                out.dedup();
                return Some(out);
            }
            GinQuery::Alike { query } => {
                let query: Vec<f32> = query.iter().map(|bits| f32::from_bits(*bits)).collect();
                let least = crate::core::search::query::SIMILARITY_FLOOR - COSINE_SLACK;
                // Forgotten slots the graph still holds count towards the
                // bound until they are left out below.
                let found = self.graph.as_ref()?.alike(&query, least, cap.saturating_add(forgotten))?;
                found.into_iter().filter(|s| live(*s)).collect()
            }
        };
        out.extend(self.unkeyed.read().iter().copied().filter(|s| live(*s)));
        out.sort_unstable();
        out.dedup();
        if out.len() > cap {
            return None;
        }
        Some(out)
    }

    /// What [`lookup`](Self::lookup) answers, restricted to slots below
    /// `n_slots`, as one bit per slot: for an answer too broad for a slot
    /// list that still leaves most of the table out. `None` when it would
    /// name more than `limit` slots, or the query has no items.
    ///
    /// `n_slots` is the table length the caller sampled before asking. A
    /// listed slot at or past it is left out here because the caller's
    /// bitmap counts every such slot as a candidate anyway.
    ///
    /// Built a list at a time, each into its own bits, and combined a word
    /// at a time: no list is searched, and the presence bits drop every
    /// forgotten slot in one pass at the end.
    pub fn lookup_dense(&self, query: &GinQuery, n_slots: u64, limit: usize) -> Option<Vec<u64>> {
        // A search's candidates are a short list by construction, and the
        // rows near enough in meaning are found as one: as bits.
        if matches!(query, GinQuery::Nearest { .. } | GinQuery::Alike { .. }) {
            let slots = self.lookup(query, if matches!(query, GinQuery::Alike { .. }) { limit } else { usize::MAX })?;
            let mut words = vec![0u64; crate::core::filter::bitmap_words(n_slots)];
            for s in slots.into_iter().filter(|s| *s < n_slots) {
                words[(s / 64) as usize] |= 1 << (s % 64);
            }
            return Some(words);
        }
        let forgotten = self.forgotten.load(Ordering::Relaxed) as usize;
        let present = self.present.read();
        let n_words = crate::core::filter::bitmap_words(n_slots);
        // The slots of a sorted list below `n_slots`, as bits, and how many.
        let set = |list: &[u64], into: &mut [u64]| -> usize {
            let below = list.partition_point(|s| *s < n_slots);
            for &s in &list[..below] {
                into[(s / 64) as usize] |= 1 << (s % 64);
            }
            below
        };
        let mut words = vec![0u64; n_words];
        match query {
            GinQuery::All(items) => {
                if items.is_empty() {
                    return None;
                }
                let lists = self.walked_lists(items, forgotten);
                let (_, shortest) = lists[0];
                let first = match self.list(shortest) {
                    Ok(l) => l,
                    Err(e) => {
                        log::error!("index {}: {e}; answering without it", self.decl.name);
                        return None;
                    }
                };
                {
                    let list = &first;
                    let listed = set(list, &mut words);
                    // As in `lookup`: one list's live slots are the answer.
                    if lists.len() == 1 && listed.saturating_sub(forgotten) > limit {
                        return None;
                    }
                }
                let mut bits = Vec::new();
                for &(_, item) in &lists[1..] {
                    bits.clear();
                    bits.resize(n_words, 0u64);
                    match self.list(item) {
                        Ok(list) => {
                            set(&list, &mut bits);
                        }
                        Err(e) => {
                            log::error!("index {}: {e}; answering without it", self.decl.name);
                            return None;
                        }
                    }
                    for (w, b) in words.iter_mut().zip(&bits) {
                        *w &= *b;
                    }
                }
            }
            GinQuery::Nearest { .. } | GinQuery::Alike { .. } => return None,
            GinQuery::Any(items) => {
                if items.is_empty() {
                    return None;
                }
                for item in items {
                    let list = match self.list(*item) {
                        Ok(l) => l,
                        Err(e) => {
                            log::error!("index {}: {e}; answering without it", self.decl.name);
                            return None;
                        }
                    };
                    if set(&list, &mut words).saturating_sub(forgotten) > limit {
                        return None;
                    }
                }
            }
        }
        // A forgotten slot stays on its lists until a compaction. Its
        // presence bit is clear, and a word past `present` holds no slot this
        // index has.
        for (i, w) in words.iter_mut().enumerate() {
            *w &= present.get(i).copied().unwrap_or(0);
        }
        // Unkeyed slots are candidates for every lookup, and are live
        // exactly while their presence bit is set.
        for &s in self.unkeyed.read().iter() {
            let w = (s / 64) as usize;
            if s < n_slots && present.get(w).is_some_and(|p| p & (1 << (s % 64)) != 0) {
                words[w] |= 1 << (s % 64);
            }
        }
        let count: usize = words.iter().map(|w| w.count_ones() as usize).sum();
        if count > limit {
            return None;
        }
        Some(words)
    }

    /// An upper bound on what [`lookup`](Self::lookup) would return, from
    /// the lists' lengths alone: the shortest list for `All`, their sum for
    /// `Any`. One hash probe per item, and nothing copied.
    pub fn estimate(&self, query: &GinQuery) -> usize {
        self.estimate_and_cost(query).0
    }

    /// [`estimate`](Self::estimate), and the sum of the query's list
    /// lengths: what the planner orders indexes by. Two indexes often bound
    /// the answer equally (`{"status":"paid"}` is one list of a fifth of the
    /// table under `jsonb_path_ops`, and under `jsonb_ops` that value's list
    /// beside the `status` key list every document is on). The one with less
    /// to read is the cheaper to ask, and its lists name fewer extras.
    pub fn estimate_and_cost(&self, query: &GinQuery) -> (usize, usize) {
        let len = |i: &u64| self.list_len(*i);
        let unkeyed = self.unkeyed.read().len();
        let items = match query {
            // What it is asked for, at most what there is.
            GinQuery::Nearest { ef, .. } => {
                let bound = (*ef).min(self.live.load(Ordering::Relaxed) as usize).saturating_add(unkeyed);
                return (bound, bound);
            }
            // Known only once every vector is compared.
            GinQuery::Alike { .. } => {
                let bound = (self.live.load(Ordering::Relaxed) as usize).saturating_add(unkeyed);
                return (bound, bound);
            }
            GinQuery::All(items) | GinQuery::Any(items) if items.is_empty() => return (usize::MAX, usize::MAX),
            GinQuery::All(items) | GinQuery::Any(items) => items,
        };
        let lens: SmallVec<[usize; 8]> = items.iter().map(len).collect();
        let cost = lens.iter().fold(unkeyed, |a, b| a.saturating_add(*b));
        let estimate = match query {
            GinQuery::All(_) => lens.iter().copied().min().unwrap_or(0) + unkeyed,
            GinQuery::Any(_) | GinQuery::Nearest { .. } | GinQuery::Alike { .. } => cost,
        };
        (estimate, cost)
    }
    /// Distinct items, and entries under them.
    pub fn sizes(&self) -> (usize, usize) {
        if let Some(store) = &self.paged {
            return store.sizes();
        }
        self.shards.iter().fold((0, 0), |(k, e), s| {
            let s = s.read();
            (k + s.len(), e + s.values().map(|v| v.len()).sum::<usize>())
        })
    }
}

/// The items a `@>` query document asks for, or `None` when the literal is
/// not a document.
pub fn contains_query(literal: &[u8], opclass: GinOpclass) -> Option<GinQuery> {
    let mut items = Vec::new();
    jsonb::gin_items(literal, opclass, &mut items)?;
    items.sort_unstable();
    items.dedup();
    Some(GinQuery::All(items))
}

/// The items `?` (one key), `?&` (`all`) or `?|` asks for.
pub fn keys_query(keys: &[String], all: bool) -> GinQuery {
    let mut items: Vec<u64> = keys.iter().map(|k| jsonb::gin_key_item(k.as_bytes())).collect();
    items.sort_unstable();
    items.dedup();
    if all { GinQuery::All(items) } else { GinQuery::Any(items) }
}

// ---------------------------------------------------------------------------
// planning
// ---------------------------------------------------------------------------

use crate::core::db_type::DbType;
use crate::core::tokenizer::query_tokenizer::{NumericValue, Token};

/// A `WHERE` clause as far as an inverted index can read it: its JSON
/// operators under the clause's `AND`/`OR` structure, everything else opaque.
#[derive(Debug, Clone, PartialEq)]
pub enum JsonExpr {
    /// Not something an inverted index can narrow.
    Opaque,
    /// `doc @> 'lit'`, `doc ? 'k'`, `doc ?| …`, `doc ?& …`.
    Leaf { column: u32, op: JsonOp },
    And(Vec<JsonExpr>),
    Or(Vec<JsonExpr>),
}

#[derive(Debug, Clone, PartialEq)]
pub enum JsonOp {
    /// The encoded right-hand document.
    Contains(Vec<u8>),
    /// `?` (one key), `?&` (`all`) or `?|` (`!all`).
    Keys { keys: Vec<String>, all: bool },
    /// One lexeme a full-text match needs the document to have, where the
    /// document is `to_tsvector(<configuration>, <columns>)`
    /// ([`text_leaf`]). Answered by a full-text index over those columns.
    /// `stored`: of a `tsvector` column's own lexemes, answered by an index
    /// over that column (`TextSource::stored_vector`); `config` then means
    /// nothing.
    Lexeme { config: Config, stored: bool, columns: Vec<u32>, item: u64 },
    /// The trigram items a `LIKE`/`ILIKE` pattern's literal runs need the
    /// column's value to have, all of them ([`trigram_leaf`]). Answered by
    /// a trigram index over the column.
    Trigrams(Vec<u64>),
    /// The element items an array operator needs the column's array to
    /// have ([`array_leaf`]): every one for `@>` and `=` (`all`), any one
    /// for `&&`. Answered by an array index over the column.
    Elements { items: Vec<u64>, all: bool },
    /// The neighbours of a vector (its numbers' bits) by `metric`, `limit`
    /// candidates wanted ([`nearest_leaf`]). Answered by an approximate
    /// vector index over the column built for that metric, with
    /// candidates: never every row that qualifies, since every row does.
    Nearest { query: Vec<u32>, limit: usize, width: usize, metric: crate::core::vector_graph::AnnMetric },
    /// Every row near enough to a vector, by cosine, for a search by
    /// meaning to find it ([`search_leaf`]): what other conditions choose
    /// among, where the nearest few could all be rows they drop. Answered
    /// by the column's cosine index.
    Alike { query: Vec<u32> },
}

impl JsonExpr {
    /// Whether answering it compares every vector of an index.
    pub fn compares_every_vector(&self) -> bool {
        match self {
            JsonExpr::Leaf { op: JsonOp::Alike { .. }, .. } => true,
            JsonExpr::And(children) | JsonExpr::Or(children) => children.iter().any(JsonExpr::compares_every_vector),
            _ => false,
        }
    }
}

/// Whether a key index that leaves `rows` rows leaves few enough for a
/// search by meaning to read them all.
pub fn few_rows(rows: usize) -> bool {
    rows <= FEW_ROWS
}

/// Whether the clause has a condition besides one search: anything joined
/// to it but the guard the rewriter puts beside a search of one nullable
/// column, which drops no row the search finds. A NULL test of any other
/// column, or of one of several searched, is a condition like another.
fn has_other_conditions(tokens: &[Token]) -> bool {
    use crate::core::rql::nullable::is_flag;
    let mut evaluated = tokens.iter().filter_map(|t| match t {
        Token::Evaluated(operand) => Some(operand),
        _ => None,
    });
    let searched = match (evaluated.next(), evaluated.next()) {
        (Some(operand), None) => {
            let mut flags = operand
                .schema
                .iter()
                .filter(|f| is_flag(&f.name) && operand.reads.iter().any(|(order, _)| *order == f.write_order));
            match (flags.next(), flags.next()) {
                (Some(flag), None) => Some(flag.name.as_str()),
                _ => None,
            }
        }
        _ => None,
    };
    let zero = |n: &NumericValue| {
        matches!(
            n,
            NumericValue::I8(0) | NumericValue::I16(0) | NumericValue::I32(0) | NumericValue::I64(0) | NumericValue::U8(0) | NumericValue::U64(0)
        )
    };
    let guard = |atom: &[Token]| {
        matches!(atom, [Token::Ident((name, ..)), Token::Op(op), Token::Number(n), rest @ ..]
            if Some(name.as_str()) == searched && op == "=" && zero(n) && rest.iter().all(|t| matches!(t, Token::RPar)))
    };
    tokens
        .split(|t| matches!(t, Token::Next(_)))
        .map(|atom| {
            let start = atom.iter().take_while(|t| matches!(t, Token::LPar)).count();
            &atom[start..]
        })
        .filter(|atom| !guard(atom))
        .count()
        > 1
}

/// Reads the inverted-index predicates out of a tokenized `WHERE` clause.
/// Same grammar as `sarg`'s extractor: `AND` binds tighter than `OR`,
/// parentheses group, and the tokenizer has no `NOT`. `None` when the
/// structure could not be read.
///
/// `every`: a search by meaning is to be answered with every row near
/// enough, as it is whenever other conditions choose among its rows.
pub fn parse_json_where(tokens: &[Token], every: bool) -> Option<JsonExpr> {
    struct P<'a> {
        toks: &'a [Token],
        every: bool,
        pos: usize,
        bad: bool,
    }
    impl<'a> P<'a> {
        fn next_is(&self, kind: &str) -> bool {
            matches!(self.toks.get(self.pos), Some(Token::Next(k)) if k.eq_ignore_ascii_case(kind))
        }
        fn or(&mut self) -> JsonExpr {
            crate::core::stack_limit::must();
            let mut branches = vec![self.and()];
            while self.next_is("or") {
                self.pos += 1;
                branches.push(self.and());
            }
            if branches.len() == 1 { branches.pop().unwrap() } else { JsonExpr::Or(branches) }
        }
        fn and(&mut self) -> JsonExpr {
            let mut branches = vec![self.atom()];
            while self.next_is("and") {
                self.pos += 1;
                branches.push(self.atom());
            }
            if branches.len() == 1 { branches.pop().unwrap() } else { JsonExpr::And(branches) }
        }
        fn skip_to_separator(&mut self) {
            let mut depth = 0usize;
            while let Some(t) = self.toks.get(self.pos) {
                match t {
                    Token::LPar => depth += 1,
                    Token::RPar => {
                        if depth == 0 {
                            return;
                        }
                        depth -= 1;
                    }
                    Token::Next(_) if depth == 0 => return,
                    _ => {}
                }
                self.pos += 1;
            }
        }
        fn atom(&mut self) -> JsonExpr {
            crate::core::stack_limit::must();
            if matches!(self.toks.get(self.pos), Some(Token::LPar)) {
                let open = self.pos;
                self.pos += 1;
                let inner = self.or();
                match self.toks.get(self.pos) {
                    Some(Token::RPar) => self.pos += 1,
                    _ => {
                        self.bad = true;
                        return JsonExpr::Opaque;
                    }
                }
                // A parenthesised *operand* (`(a + 1) = 5`), not a group.
                if matches!(self.toks.get(self.pos), Some(Token::Op(_))) {
                    self.pos = open;
                    self.skip_to_separator();
                    return JsonExpr::Opaque;
                }
                return inner;
            }
            let start = self.pos;
            self.skip_to_separator();
            leaf(&self.toks[start..self.pos], self.every)
        }
    }
    if tokens.is_empty() {
        return None;
    }
    let mut p = P { toks: tokens, every: every || has_other_conditions(tokens), pos: 0, bad: false };
    let root = p.or();
    if p.bad || p.pos != tokens.len() {
        return None;
    }
    Some(root)
}

/// One `[jsonb column, operator, literal]` conjunct, a full-text match
/// ([`text_leaf`]), or opaque.
fn leaf(toks: &[Token], every: bool) -> JsonExpr {
    if let [Token::Evaluated(operand), Token::Op(eq), truth] = toks
        && eq == "="
        && is_true(truth)
    {
        if let Some(leaf) = search_leaf(&operand.expr, every) {
            return leaf;
        }
        return match nearest_leaf(&operand.expr) {
            Some(leaf) => leaf,
            None => text_leaf(&operand.expr),
        };
    }
    if let [Token::Ident((_, DbType::STRING, column)), Token::Ident((op, _, _)), Token::StringLit(pattern)] = toks {
        return trigram_leaf(*column as u32, op, pattern);
    }
    if let [Token::Ident((_, DbType::ARRAY, column)), Token::Op(op), Token::StringLit(lit)] = toks {
        return array_leaf(*column as u32, op, lit);
    }
    let [Token::Ident((_, DbType::JSONB, column)), Token::Op(op), Token::StringLit(lit)] = toks else {
        return JsonExpr::Opaque;
    };
    let column = *column as u32;
    let op = match op.as_str() {
        // Encoded exactly as the evaluator encodes the literal
        // (`value_codec::encode_literal` for JSONB is `jsonb::encode_text`),
        // so the items are the items of the document it compares against.
        "@>" => match jsonb::encode_text(lit) {
            Ok(bytes) => JsonOp::Contains(bytes),
            Err(_) => return JsonExpr::Opaque,
        },
        "?" => JsonOp::Keys { keys: vec![lit.clone()], all: true },
        "?|" | "?&" => {
            // The rewrite hands the key list over as one `'{"a","b"}'`
            // literal; a NULL element matches nothing, as in PostgreSQL.
            let Some(elements) = crate::core::tokenizer::predicate_rewrite::text_array_elements(lit) else {
                return JsonExpr::Opaque;
            };
            let all = op == "?&";
            if all && elements.iter().any(|e| e.is_none()) {
                return JsonExpr::Opaque;
            }
            JsonOp::Keys {
                keys: elements.into_iter().flatten().collect(),
                all,
            }
        }
        _ => return JsonExpr::Opaque,
    };
    JsonExpr::Leaf { column, op }
}

/// `array @> '{…}'`, `array && '{…}'` or `array = '{…}'`: the items of the
/// literal's elements. Opaque for `<@` (an empty array is contained by
/// every array, so no item is needed), for a literal that is not an array,
/// and where no item can be asked: an empty literal, or a NULL element under
/// `@>` or `=` (which match no row; the scan says so). A NULL element of
/// `&&` overlaps nothing, so the others are asked.
pub fn array_leaf(column: u32, op: &str, lit: &str) -> JsonExpr {
    let all = match op {
        "@>" | "=" => true,
        "&&" => false,
        _ => return JsonExpr::Opaque,
    };
    let Ok(elements) = crate::core::rql::pg_functions::array_elements_of(lit) else {
        return JsonExpr::Opaque;
    };
    if all && elements.iter().any(Option::is_none) {
        return JsonExpr::Opaque;
    }
    let mut items: Vec<u64> = elements.iter().flatten().map(|e| jsonb::gin_element_item(e.as_bytes())).collect();
    items.sort_unstable();
    items.dedup();
    if items.is_empty() {
        return JsonExpr::Opaque;
    }
    JsonExpr::Leaf { column, op: JsonOp::Elements { items, all } }
}

/// `__rdb_search_match('<options>', '<text>', column, lexemes[, vector], …)`:
/// what `search::sql` writes `search(...)` as. Its words become the lexemes
/// each needs of a column (the word itself, its corrections and its
/// completions, from the column's lexicon), under AND or OR as the call
/// matches all words or any; a mode that compares meanings adds the query
/// vector's neighbours in each semantic column's graph. What the index
/// cannot tell (an excluded word, a phrase's order) the row's own check
/// decides.
///
/// The neighbours are the nearest [`Compiled::neighbours`] of the table when
/// the search is the clause's only condition. With `every`, or for a call
/// that names no number (a join's, a query's inside another), they are all
/// the rows near enough to match.
///
/// [`Compiled::neighbours`]: crate::core::search::query::Compiled
fn search_leaf(expr: &crate::core::rql::expr::Expr, every: bool) -> Option<JsonExpr> {
    use crate::core::rql::expr::{Expr, TextFunc};
    use crate::core::rql::pg_functions::PgFunc;
    use crate::core::search::query::{self, Mode, Options};
    let Expr::Call(TextFunc::Pg(PgFunc::SearchMatch), args) = expr else {
        return None;
    };
    let leaf = (|| {
        let options = literal_text(args.first()?)?;
        let text = literal_text(args.get(1)?)?;
        let decoded = Options::decode(&options)?;
        let compiled = query::compiled(&options, &text, &|t| crate::core::semantic::embed_query(t)).ok()?;
        // Each column's text and vector, by `write_order`.
        let mut columns: Vec<(u32, Option<u32>)> = Vec::with_capacity(decoded.columns.len());
        let mut at = 2;
        for column in &decoded.columns {
            let Expr::Column(field) = args.get(at)? else { return None };
            let vector = if column.semantic {
                let Expr::Column(vector) = args.get(at + 2)? else { return None };
                Some(vector.write_order as u32)
            } else {
                None
            };
            columns.push((field.write_order as u32, vector));
            at += if column.semantic { 3 } else { 2 };
        }
        let words: Option<JsonExpr> = compiled.index_words().map(|words| {
            let mut each: Vec<JsonExpr> = words
                .into_iter()
                .map(|variants| {
                    JsonExpr::Or(
                        variants
                            .into_iter()
                            .map(|(place, item)| JsonExpr::Leaf {
                                column: columns[place].0,
                                op: JsonOp::Lexeme { config: Config::basic(decoded.columns[place].simple), stored: false, columns: vec![columns[place].0], item },
                            })
                            .collect(),
                    )
                })
                .collect();
            if each.len() == 1 {
                each.pop().expect("one")
            } else if compiled.all {
                JsonExpr::And(each)
            } else {
                JsonExpr::Or(each)
            }
        });
        let near: Vec<JsonExpr> = match (&compiled.vector, compiled.mode) {
            (Some(vector), Mode::Semantic | Mode::Hybrid) => columns
                .iter()
                .filter_map(|(_, v)| *v)
                .map(|column| JsonExpr::Leaf {
                    column,
                    op: if every || compiled.neighbours == 0 {
                        JsonOp::Alike { query: vector.iter().map(|x| x.to_bits()).collect() }
                    } else {
                        JsonOp::Nearest {
                            query: vector.iter().map(|x| x.to_bits()).collect(),
                            limit: compiled.neighbours,
                            width: 0,
                            metric: crate::core::vector_graph::AnnMetric::Cosine,
                        }
                    },
                })
                .collect(),
            _ => Vec::new(),
        };
        let mut any: Vec<JsonExpr> = match compiled.mode {
            Mode::Keyword => return words,
            Mode::Semantic => Vec::new(),
            Mode::Hybrid => words.into_iter().collect(),
        };
        if near.is_empty() {
            return None;
        }
        any.extend(near);
        Some(if any.len() == 1 { any.pop().expect("one") } else { JsonExpr::Or(any) })
    })();
    Some(leaf.unwrap_or(JsonExpr::Opaque))
}

/// The slots of the best rows of `ORDER BY <key> DESC LIMIT cap`, where
/// `key` is a `search_text` score (`__rdb_search_score('<options>',
/// '<text>', column, lexemes[, vector], …)`) and `indexes` are the table's
/// inverted indexes: what the columns' indexes rank rows by answers it
/// (`search::ranks::top`), `factor` times the page so that rows deleted
/// since, or dropped by another condition, do not leave it short; `within`
/// is what a key index leaves of the table. `None` when they cannot.
///
/// `alone`: the search is the statement's only condition. With another one,
/// a page the proposals leave short is always worth asking again
/// ([`Top::cut`](crate::core::search::ranks::Top)), unless every row that
/// could match was proposed: the graph's walk finds the nearest rows of the
/// whole table, whatever the condition thinks of them.
#[allow(clippy::too_many_arguments)]
pub fn search_top<'a>(
    indexes: impl Iterator<Item = &'a GinIndex> + Clone,
    key: &crate::core::rql::expr::Expr,
    within: Option<&[u64]>,
    cap: usize,
    factor: usize,
    ties: bool,
    alone: bool,
) -> Option<crate::core::search::ranks::Top> {
    use crate::core::rql::expr::{Expr, TextFunc};
    use crate::core::rql::pg_functions::PgFunc;
    use crate::core::search::query::Options;
    if !crate::core::search::ranks::enabled() {
        return None;
    }
    let Expr::Call(TextFunc::Pg(PgFunc::SearchScore), args) = key else {
        return None;
    };
    let options = literal_text(args.first()?)?;
    let text = literal_text(args.get(1)?)?;
    let decoded = Options::decode(&options)?;
    let compiled = crate::core::search::eval::compiled_for(&options, &text).ok()?;
    let mut held: Vec<&GinIndex> = Vec::with_capacity(decoded.columns.len());
    let mut at = 2;
    for column in &decoded.columns {
        let Expr::Column(field) = args.get(at)? else { return None };
        let own = [field.write_order as u32];
        held.push(indexes.clone().find(|g| {
            g.text.as_ref().is_some_and(|t| !t.ann && !t.trigram && t.columns.as_slice() == own.as_slice())
                && g.lexicon.as_ref().is_some_and(|l| l.ranks().is_some())
        })?);
        at += if column.semantic { 3 } else { 2 };
    }
    let ranks: Vec<&crate::core::search::ranks::Ranks> = held.iter().filter_map(|g| g.lexicon.as_ref()?.ranks()).collect();
    // Every index of a table holds the same slots.
    let present = held.first()?.present.read();
    let wanted = cap.saturating_mul(factor.max(1)).max(64);
    use crate::core::search::query::Mode;
    let Some(vector) = compiled.vector.as_ref().filter(|_| compiled.mode != Mode::Keyword) else {
        return crate::core::search::ranks::top(&compiled, &ranks, &present, within, wanted, ties);
    };
    // Words and meaning together: a row's score is a share of each, so the
    // page is among the best rows by the words and the nearest by meaning.
    // Each side proposes its own, several pages deep, and the rows are then
    // read and scored by both; reading every row the words find, to learn
    // which few score best, was most of such a search's time.
    //
    // By meaning alone, the nearest are the best: a graph's distances are
    // the score's own, so only the page, with its margin, is read.
    let (mut top, near) = if compiled.mode == Mode::Hybrid {
        let mut by_words = decoded.clone();
        by_words.mode = Mode::Keyword;
        // A row with some of the words has their share of the score.
        by_words.all = false;
        let by_words = crate::core::search::eval::compiled_for(&by_words.encode(), &text).ok()?;
        let top = crate::core::search::ranks::top(&by_words, &ranks, &present, within, wanted.saturating_mul(4).max(256), ties)?;
        (top, wanted)
    } else {
        (crate::core::search::ranks::Top { slots: Vec::new(), scores: Vec::new(), cut: true }, cap.saturating_mul(factor.max(1)).max(16))
    };
    // The graph is walked four times as wide as what is read from it, and
    // no narrower than 160: most of a search by meaning is that walk, and a
    // page of ten was walked as wide as a page of a hundred.
    let bits: Vec<u32> = vector.iter().map(|x| x.to_bits()).collect();
    let mut graphs: smallvec::SmallVec<[&GinIndex; 2]> = smallvec::SmallVec::new();
    let mut at = 2;
    for column in &decoded.columns {
        if column.semantic {
            let Expr::Column(field) = args.get(at + 2)? else { return None };
            let own = [field.write_order as u32];
            graphs.push(indexes.clone().find(|g| g.text.as_ref().is_some_and(|t| t.ann && t.columns.as_slice() == own.as_slice()))?);
        }
        at += if column.semantic { 3 } else { 2 };
    }
    use crate::core::search::query::{SIMILARITY_CEILING, SIMILARITY_FLOOR};
    let least = SIMILARITY_FLOOR - COSINE_SLACK;
    // The `near` nearest of each graph, in slot order, and whether no other
    // row is near enough in meaning to match.
    let nearest = |near: usize| -> Option<(Vec<u64>, bool)> {
        // Few enough rows are left by a key index: each is compared.
        if let Some(rows) = within.filter(|rows| rows.len() <= WEIGHED_ROWS) {
            let mut best: Vec<f32> = vec![f32::NEG_INFINITY; rows.len()];
            for graph in &graphs {
                let alike = graph.graph.as_ref()?.similarities(vector, rows)?;
                for (best, alike) in best.iter_mut().zip(alike) {
                    *best = best.max(alike.unwrap_or(f32::NEG_INFINITY));
                }
                // One whose vector the graph could not take is read.
                for slot in graph.unkeyed.read().iter() {
                    if let Ok(at) = rows.binary_search(slot) {
                        best[at] = f32::INFINITY;
                    }
                }
            }
            let mut ranked: Vec<f32> = best.iter().copied().filter(|alike| *alike > least).collect();
            let all = ranked.len() <= near;
            // Every row as near as the last one kept: a further sort key
            // may choose among them.
            let bar = if all {
                least
            } else {
                ranked.select_nth_unstable_by(near - 1, |a, b| b.total_cmp(a));
                ranked[near - 1]
            };
            let kept = |alike: f32| alike > least && alike >= bar;
            return Some((rows.iter().zip(&best).filter(|(_, alike)| kept(**alike)).map(|(slot, _)| *slot).collect(), all));
        }
        let mut out: Vec<u64> = Vec::new();
        // The walk is approximate. With another condition its word that
        // nothing else is near enough is not taken; without one it is only
        // when it reached every vector, or, walked wide, one too far to match.
        let mut all = alone;
        for graph in &graphs {
            let found = graph.lookup(&GinQuery::Nearest { query: bits.clone(), ef: near, width: near.saturating_mul(4).max(160) }, usize::MAX)?;
            all = all
                && (found.len() >= graph.graph.as_ref()?.len()
                    || factor >= 48 && graph.graph.as_ref()?.similarities(vector, &found)?.into_iter().flatten().any(|alike| alike < least));
            match within {
                Some(within) => out.extend(found.into_iter().filter(|s| within.binary_search(s).is_ok())),
                None => out.extend(found),
            }
        }
        out.sort_unstable();
        out.dedup();
        Some((out, all))
    };
    // What the words proposed, with each row's score by them.
    let by_words: Option<Vec<(u64, f32)>> = (compiled.mode == Mode::Hybrid && top.scores.len() == top.slots.len() && !graphs.is_empty())
        .then(|| top.slots.iter().copied().zip(top.scores.iter().copied()).collect());
    let words_cut = compiled.mode == Mode::Hybrid && top.cut;
    top.scores = Vec::new();
    top.cut = true;
    let Some(by_words) = by_words else {
        let (close, all) = nearest(near)?;
        top.slots.extend(close);
        top.slots.sort_unstable();
        top.slots.dedup();
        top.cut = words_cut || !all;
        return Some(top);
    };
    // Words and meaning together: both sides' rows are weighed here by
    // what the indexes hold of them (the words' score from the ranking, the
    // meaning's from the graph's vectors), and only those that can still be
    // in the page are read. A row one side did not propose has, by that
    // side, at most what its last proposal has. A row the indexes cannot
    // weigh is read.
    //
    // The graph is first asked for a page only. That is enough when no row
    // outside both sides' proposals could reach the page; when one could,
    // the graph is asked again as deep as the words were.
    let page = cap.saturating_mul(factor.max(1)).max(16);
    let ratio = compiled.ratio;
    let beyond = if words_cut { by_words.iter().map(|(_, s)| *s).filter(|s| s.is_finite()).fold(f32::INFINITY, f32::min) } else { 0.0 };
    let beyond = if beyond.is_finite() { beyond } else { 1.0 };
    let words: Vec<u64> = std::mem::take(&mut top.slots);
    // Under another condition's slots the graph's page is not the page.
    let narrow = if within.is_some() { near } else { page.min(near) };
    for (attempt, deep) in [narrow, near].into_iter().enumerate() {
        let last = attempt == 1 || narrow == near;
        let (close, all) = nearest(deep)?;
        // Whether a row that matches may be in neither side's proposals.
        let cut = words_cut || !all;
        let mut slots: Vec<u64> = words.iter().chain(&close).copied().collect();
        slots.sort_unstable();
        slots.dedup();
        let mut meaning: Vec<Option<f32>> = vec![Some(0.0); slots.len()];
        // The most a row no graph proposed can be alike.
        let mut past = 0f32;
        let mut weighed = true;
        for graph in &graphs {
            let Some(alike) = graph.graph.as_ref().and_then(|g| g.similarities(vector, &slots)) else {
                weighed = false;
                break;
            };
            let scaled = |alike: f32| ((alike - SIMILARITY_FLOOR) / (SIMILARITY_CEILING - SIMILARITY_FLOOR)).clamp(0.0, 1.0);
            let (mut proposed, mut least) = (0usize, 1f32);
            for ((slot, best), alike) in slots.iter().zip(meaning.iter_mut()).zip(alike) {
                if let Some(alike) = alike
                    && close.binary_search(slot).is_ok()
                {
                    proposed += 1;
                    least = least.min(scaled(alike));
                }
                *best = match (*best, alike) {
                    (Some(best), Some(alike)) => Some(best.max(scaled(alike))),
                    _ => None,
                };
            }
            // A graph that proposed none says nothing of the others.
            past = past.max(if all { 0.0 } else if proposed == 0 { 1.0 } else { least });
        }
        if !weighed {
            top.slots = slots;
            if last {
                top.cut = cut;
                return Some(top);
            }
            continue;
        }
        let Some((bar, keep)) = hybrid_page(&slots, &meaning, &by_words, beyond, ratio, page) else {
            // Too few weighed to say what the page's last row scores.
            top.slots = slots;
            if last {
                top.cut = cut;
                return Some(top);
            }
            continue;
        };
        if !last && (1.0 - ratio) * beyond + ratio * past >= bar {
            // A row neither side proposed could be in the page.
            continue;
        }
        // A row left out as worse than the page is wanted once another
        // condition has dropped rows of the page.
        top.cut = cut || keep.contains(&false);
        let mut keep = keep.into_iter();
        top.slots = slots;
        top.slots.retain(|_| keep.next().unwrap_or(true));
        return Some(top);
    }
    top.slots = words;
    Some(top)
}

/// What the indexes' numbers of a row's score may be off the row's by.
const HYBRID_SLACK: f32 = 0.03;

/// Which of `slots` (ascending) can be among the `page` best by words and
/// meaning together, and the score under which none can.
///
/// `meaning[i]` is slot `i`'s score by meaning (`None`: unknown, the row is
/// read). `by_words` holds, in slot order, the slots the words proposed and
/// each one's score by them (infinite: unknown, read); a slot not in it has
/// at most `beyond` by the words. `ratio` is the meaning's share of a
/// score. `None` when no more than a page of slots could be weighed.
fn hybrid_page(slots: &[u64], meaning: &[Option<f32>], by_words: &[(u64, f32)], beyond: f32, ratio: f32, page: usize) -> Option<(f32, Vec<bool>)> {
    // Per slot: the least and the most its score can be; `None`, read.
    let bounds: Vec<Option<(f32, f32)>> = slots
        .iter()
        .zip(meaning)
        .map(|(slot, meaning)| {
            let meaning = (*meaning)?;
            let (least, most) = match by_words.binary_search_by_key(slot, |(s, _)| *s) {
                Ok(at) if by_words[at].1.is_finite() => (by_words[at].1, by_words[at].1),
                Ok(_) => return None,
                Err(_) => (0.0, beyond),
            };
            Some(((1.0 - ratio) * least + ratio * meaning, (1.0 - ratio) * most + ratio * meaning))
        })
        .collect();
    let mut least: Vec<f32> = bounds.iter().flatten().map(|(least, _)| *least).collect();
    if page == 0 || least.len() <= page {
        return None;
    }
    least.select_nth_unstable_by(page - 1, |a, b| b.total_cmp(a));
    let bar = least[page - 1] - HYBRID_SLACK;
    Some((bar, bounds.iter().map(|b| b.is_none_or(|(_, most)| most >= bar)).collect()))
}

/// `__rdb_knn(column, '[…]', k)`: the conjunct `rql::vector_sql` adds to a
/// nearest-neighbour query whose column has an approximate index. True of
/// every row, so a scan answers it exactly; an index answers it with the
/// query's candidates.
fn nearest_leaf(expr: &crate::core::rql::expr::Expr) -> Option<JsonExpr> {
    use crate::core::rql::expr::{Expr, TextFunc};
    use crate::core::rql::pg_functions::PgFunc;
    let Expr::Call(TextFunc::Pg(PgFunc::Knn), args) = expr else {
        return None;
    };
    let [column, query, limit, metric] = args.as_slice() else {
        return Some(JsonExpr::Opaque);
    };
    let leaf = (|| {
        let Expr::Column(field) = column else { return None };
        let column = field.write_order;
        let query = crate::core::vector::parse_text(&literal_text(query)?).ok()?;
        // `'candidates'`, or `'candidates:width'` from a session that set
        // `hnsw.ef_search`.
        let limit_text = literal_text(limit)?;
        let (limit, width) = match limit_text.trim().split_once(':') {
            Some((limit, width)) => (limit.parse::<usize>().ok()?, width.parse::<usize>().ok()?),
            None => (limit_text.trim().parse::<usize>().ok()?, 0),
        };
        let metric = crate::core::vector_graph::AnnMetric::from_tag(literal_text(metric)?.trim())?;
        Some(JsonExpr::Leaf {
            column: column as u32,
            op: JsonOp::Nearest { query: query.iter().map(|x| x.to_bits()).collect(), limit, width, metric },
        })
    })();
    Some(leaf.unwrap_or(JsonExpr::Opaque))
}

/// A string operator over a text column as the trigrams its pattern needs,
/// or opaque: the operators `LIKE` and `ILIKE` lower to
/// (`predicate_rewrite::like_to_operator`). A value the pattern matches
/// holds every literal run of the pattern byte for byte, ASCII case aside
/// under the folding operators, so it has every trigram of every run: the
/// same bytes, folded as the index folds them. A pattern with no run of
/// three bytes narrows nothing.
pub fn trigram_leaf(column: u32, op: &str, pattern: &str) -> JsonExpr {
    let mut items = Vec::new();
    match op.to_ascii_uppercase().as_str() {
        "CONTAINS" | "ICONTAINS" | "STARTSWITH" | "ISTARTSWITH" | "ENDSWITH" | "IENDSWITH" => {
            jsonb::gin_trigram_items(pattern.as_bytes(), &mut items);
        }
        // The matcher's own pattern language: `%`, `_`, and a backslash
        // that makes the next byte literal.
        "LIKE" | "ILIKE" => {
            let mut run: Vec<u8> = Vec::new();
            let mut bytes = pattern.bytes();
            while let Some(b) = bytes.next() {
                match b {
                    b'%' | b'_' => {
                        jsonb::gin_trigram_items(&run, &mut items);
                        run.clear();
                    }
                    b'\\' => run.push(bytes.next().unwrap_or(b'\\')),
                    b => run.push(b),
                }
            }
            jsonb::gin_trigram_items(&run, &mut items);
        }
        _ => return JsonExpr::Opaque,
    }
    if items.is_empty() {
        return JsonExpr::Opaque;
    }
    items.sort_unstable();
    items.dedup();
    JsonExpr::Leaf { column, op: JsonOp::Trigrams(items) }
}

/// The token a lowered `@@` is compared with: `(ts_match_vq(…) = TRUE)`,
/// whose `TRUE` the tokenizer reads as the number 1.
fn is_true(token: &Token) -> bool {
    use crate::core::tokenizer::query_tokenizer::NumericValue as N;
    match token {
        Token::Number(n) => matches!(
            n,
            N::I8(1) | N::I16(1) | N::I32(1) | N::I64(1) | N::I128(1) | N::U8(1) | N::U16(1) | N::U32(1) | N::U64(1) | N::U128(1)
        ),
        Token::Ident((name, _, _)) => name.eq_ignore_ascii_case("true"),
        _ => false,
    }
}

/// A full-text match as a tree of [`JsonOp::Lexeme`] leaves, or opaque.
///
/// `expr` is what `check::lower_text_match` made of `a @@ b`, read as the
/// evaluator reads it: `ts_match_vq(to_tsvector(c, doc), query)`,
/// `ts_match_tq(doc, query)` (an `english` vector of `doc`) or
/// `ts_match_tt(doc, text)` (`plainto_tsquery('english', text)`). The query
/// is computed here only from literals, by the functions the evaluator
/// calls; a query read from a column, a parameter the planner never sees, or
/// anything else is left to the scan.
pub fn text_leaf(expr: &crate::core::rql::expr::Expr) -> JsonExpr {
    use crate::core::rql::expr::{Expr, TextFunc};
    use crate::core::text_search as ts;
    let Expr::Call(func, args) = expr else {
        return JsonExpr::Opaque;
    };
    let [left, right] = args.as_slice() else {
        return JsonExpr::Opaque;
    };
    // A `tsvector` column: its stored lexemes are the document's, whatever
    // the operator was read as from its spelling (the evaluator reads such
    // a value as a vector whichever `ts_match_*` it is).
    let stored = match left {
        Expr::Column(f) if f.db_type == DbType::TSVECTOR => Some(f.write_order as u32),
        _ => None,
    };
    let (config, document) = match func {
        _ if stored.is_some() => (Config::ENGLISH, left),
        TextFunc::TsMatchVq => match left {
            // A name that is no configuration is the evaluator's to refuse.
            Expr::Call(TextFunc::ToTsVector, a) if a.len() == 2 => match literal_text(&a[0]).and_then(|n| Config::named(&n)) {
                Some(config) => (config, &a[1]),
                None => return JsonExpr::Opaque,
            },
            _ => return JsonExpr::Opaque,
        },
        TextFunc::TsMatchTq | TextFunc::TsMatchTt => (Config::ENGLISH, left),
        _ => return JsonExpr::Opaque,
    };
    let mut columns = Vec::new();
    if let Some(column) = stored {
        columns.push(column);
    } else if !document_columns(document, &mut columns) || columns.is_empty() {
        return JsonExpr::Opaque;
    }
    // As the evaluator reads it: text against a stored vector is a
    // `tsquery` as written, text against text `plainto_tsquery`.
    let query = if *func == TextFunc::TsMatchTt && stored.is_none() {
        match literal_text(right) {
            Some(text) => ts::plainto_tsquery("english", &text),
            None => return JsonExpr::Opaque,
        }
    } else {
        match right {
            Expr::Call(f, a) if a.len() == 2 => {
                let (Some(configuration), Some(text)) = (literal_text(&a[0]), literal_text(&a[1])) else {
                    return JsonExpr::Opaque;
                };
                if configuration != ts::TSQUERY_INPUT && Config::named(&configuration).is_none() {
                    return JsonExpr::Opaque;
                }
                match f {
                    TextFunc::ToTsQuery => match ts::to_tsquery(&configuration, &text) {
                        Ok(q) => q,
                        Err(_) => return JsonExpr::Opaque,
                    },
                    TextFunc::PlainToTsQuery => ts::plainto_tsquery(&configuration, &text),
                    TextFunc::PhraseToTsQuery => ts::phraseto_tsquery(&configuration, &text),
                    TextFunc::WebsearchToTsQuery => ts::websearch_to_tsquery(&configuration, &text),
                    _ => return JsonExpr::Opaque,
                }
            }
            // A query written as text is matched as it stands.
            other => match literal_text(other) {
                Some(text) => text,
                None => return JsonExpr::Opaque,
            },
        }
    };
    fn tree(terms: ts::IndexTerms, config: Config, stored: bool, columns: &[u32]) -> JsonExpr {
        match terms {
            ts::IndexTerms::Lexeme(lexeme) => JsonExpr::Leaf {
                column: columns[0],
                op: JsonOp::Lexeme {
                    config,
                    stored,
                    columns: columns.to_vec(),
                    item: jsonb::gin_lexeme_item(&lexeme),
                },
            },
            ts::IndexTerms::All(c) => JsonExpr::And(c.into_iter().map(|t| tree(t, config, stored, columns)).collect()),
            ts::IndexTerms::Any(c) => JsonExpr::Or(c.into_iter().map(|t| tree(t, config, stored, columns)).collect()),
            ts::IndexTerms::Opaque => JsonExpr::Opaque,
        }
    }
    tree(ts::index_terms(&query), config, stored.is_some(), &columns)
}

/// A string literal's text, through a cast (`'english'::regconfig`).
fn literal_text(expr: &crate::core::rql::expr::Expr) -> Option<String> {
    use crate::core::rql::expr::Expr;
    match expr {
        Expr::Literal { bytes, db_type: DbType::STRING } => String::from_utf8(bytes.clone()).ok(),
        Expr::Cast(inner, _) => literal_text(inner),
        _ => None,
    }
}

/// The text columns a full-text document reads, appended to `out`, when it
/// is one a full-text index keys the same way: columns joined by `||` with a
/// separator between each two that holds only word-ending characters, each
/// bare, cast to text, or in `coalesce(column, <such a literal>)`
/// (`ddl::tsvector_expression`'s rule, which makes the document's lexemes
/// the union of each column's own). `false` for anything else.
fn document_columns(expr: &crate::core::rql::expr::Expr, out: &mut Vec<u32>) -> bool {
    use crate::core::rql::expr::Expr;
    fn pieces<'e>(e: &'e Expr, into: &mut Vec<&'e Expr>) {
        match e {
            Expr::Concat(a, b) => {
                pieces(a, into);
                pieces(b, into);
            }
            other => into.push(other),
        }
    }
    let separates = |e: &Expr| {
        literal_text(e).is_some_and(|t| t.chars().all(|c| !c.is_alphanumeric() && c != '\''))
    };
    fn column(e: &Expr) -> Option<u32> {
        match e {
            Expr::Column(f) if f.db_type == DbType::STRING && !f.json_text => Some(f.write_order as u32),
            Expr::Cast(inner, DbType::STRING) => column(inner),
            _ => None,
        }
    }
    let mut list = Vec::new();
    pieces(expr, &mut list);
    let mut after_column = false;
    for piece in list {
        if separates(piece) {
            if literal_text(piece).is_some_and(|t| !t.is_empty()) {
                after_column = false;
            }
            continue;
        }
        let found = match piece {
            Expr::Coalesce(args) if args.len() == 2 && separates(&args[1]) => column(&args[0]),
            other => column(other),
        };
        let Some(c) = found else { return false };
        if after_column {
            return false;
        }
        if !out.contains(&c) {
            out.push(c);
        }
        after_column = true;
    }
    true
}

impl GinIndex {
    /// Whether this index can answer `op`: `jsonb_path_ops` keeps no key
    /// items, so it answers containment only; a full-text index answers
    /// only lexemes, of its configuration over columns it keys.
    pub fn answers(&self, op: &JsonOp) -> bool {
        match (op, &self.text) {
            (JsonOp::Contains(_), None) => true,
            (JsonOp::Keys { .. }, None) => self.opclass == GinOpclass::Ops,
            (JsonOp::Lexeme { stored: true, columns, .. }, Some(source)) => {
                matches!(columns.as_slice(), [c] if source.keys_vector(*c))
            }
            (JsonOp::Lexeme { config, columns, .. }, Some(source)) => source.covers(*config, columns),
            // The caller matched the column (`TableIndexes::ask_order`).
            (JsonOp::Trigrams(_), Some(source)) => source.trigram,
            (JsonOp::Elements { .. }, Some(source)) => source.elements,
            (JsonOp::Nearest { metric, .. }, Some(source)) => source.ann && self.metric() == Some(*metric),
            (JsonOp::Alike { .. }, Some(source)) => source.ann && self.metric() == Some(crate::core::vector_graph::AnnMetric::Cosine),
            _ => false,
        }
    }

    pub fn query_for(&self, op: &JsonOp) -> Option<GinQuery> {
        match op {
            JsonOp::Contains(literal) => contains_query(literal, self.opclass),
            JsonOp::Keys { keys, all } => Some(keys_query(keys, *all)),
            JsonOp::Lexeme { item, .. } => Some(GinQuery::All(vec![*item])),
            JsonOp::Trigrams(items) => Some(GinQuery::All(items.clone())),
            JsonOp::Elements { items, all: true } => Some(GinQuery::All(items.clone())),
            JsonOp::Elements { items, all: false } => Some(GinQuery::Any(items.clone())),
            JsonOp::Nearest { query, limit, width, .. } => Some(GinQuery::Nearest { query: query.clone(), ef: *limit, width: *width }),
            JsonOp::Alike { query } => Some(GinQuery::Alike { query: query.clone() }),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The page of a search by words and meaning is among the rows kept,
    /// whichever side proposed them, and most of the others are not read.
    #[test]
    fn a_hybrid_page_keeps_its_rows_and_few_others() {
        let mut state = 5u64;
        let mut next = || {
            state = state.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
            (state >> 40) as f32 / (1u64 << 24) as f32
        };
        for (round, ratio) in [0.5f32, 0.25, 0.9, 0.5, 0.0, 1.0].into_iter().enumerate() {
            let rows = 3000usize;
            // Most rows have no word of the query; meanings are low but for a few.
            let words: Vec<f32> = (0..rows).map(|_| if next() < 0.4 { next() * next() } else { 0.0 }).collect();
            let meanings: Vec<f32> = (0..rows).map(|_| (next() * 1.6 - 0.6).max(0.0)).collect();
            let score = |row: usize| (1.0 - ratio) * words[row] + ratio * meanings[row];
            let best = |by: &dyn Fn(usize) -> f32, n: usize| -> Vec<usize> {
                let mut all: Vec<usize> = (0..rows).collect();
                all.sort_by(|a, b| by(*b).total_cmp(&by(*a)).then(a.cmp(b)));
                all.truncate(n);
                all
            };
            // What each side proposes: its 256 and its 64 best.
            let mut by_words: Vec<(u64, f32)> = best(&|row| words[row], 256).into_iter().map(|row| (row as u64, words[row])).collect();
            by_words.sort_by_key(|(slot, _)| *slot);
            let beyond = by_words.iter().map(|(_, s)| *s).fold(f32::INFINITY, f32::min);
            let close = best(&|row| meanings[row], 64);
            let mut slots: Vec<u64> = by_words.iter().map(|(slot, _)| *slot).chain(close.iter().map(|row| *row as u64)).collect();
            slots.sort_unstable();
            slots.dedup();
            // The indexes' numbers are a little off the rows'; one row of
            // each kind cannot be weighed.
            let mut meaning: Vec<Option<f32>> = slots.iter().map(|slot| Some(meanings[*slot as usize] + (next() - 0.5) * 0.02)).collect();
            meaning[3] = None;
            let unknown = by_words[7].0;
            by_words[7].1 = f32::INFINITY;
            let page = 16;
            let (bar, keep) = hybrid_page(&slots, &meaning, &by_words, beyond, ratio, page).expect("more than a page is weighed");
            let kept: Vec<u64> = slots.iter().zip(&keep).filter(|(_, keep)| **keep).map(|(slot, _)| *slot).collect();
            assert!(kept.contains(&slots[3]) && kept.contains(&unknown), "round {round}: a row that cannot be weighed is read");
            // The true page among the proposed rows is kept whole.
            let mut proposed: Vec<usize> = slots.iter().map(|slot| *slot as usize).collect();
            proposed.sort_by(|a, b| score(*b).total_cmp(&score(*a)).then(a.cmp(b)));
            for row in &proposed[..page] {
                assert!(kept.contains(&(*row as u64)), "round {round}: row {row} of the page (score {}) was dropped under {bar}", score(*row));
            }
            assert!(kept.len() < slots.len() / 2, "round {round}: {} of {} proposed rows are read", kept.len(), slots.len());
        }
        // No more than a page to weigh: nothing is said.
        assert!(hybrid_page(&[1, 2, 3], &[Some(0.5); 3], &[(1, 0.2)], 0.0, 0.5, 16).is_none());
    }
    use crate::core::index_store::gate::test_mint;

    fn decl(name: &str) -> IndexDecl {
        IndexDecl {
            name: name.into(),
            method: crate::core::index::Method::GinOps,
            unique: false,
            columns: vec![0],
            is_deleted: false,
        }
    }

    fn doc(t: &str) -> Vec<u8> {
        jsonb::encode_text(t).unwrap()
    }

    #[test]
    fn lookups_find_every_containing_document() {
        let ticket = test_mint();
        let proof = Proof::from(&ticket);
        for opclass in [GinOpclass::Ops, GinOpclass::PathOps] {
            let g = GinIndex::new(decl("g"), 0, opclass);
            let docs = [
                r#"{"a":1,"b":{"c":"x"}}"#,
                r#"{"a":1.0,"tags":["t1","t2"]}"#,
                r#"{"a":2,"b":{"c":"y"}}"#,
                r#"[1,2,"k"]"#,
                r#""k""#,
            ];
            for (slot, d) in docs.iter().enumerate() {
                g.insert(proof, slot as u64, Some(&doc(d)));
            }
            g.insert(proof, 5, None); // unreadable: always a candidate
            g.insert(proof, 6, Some(&[])); // NULL: never
            let ask = |q: &str| g.lookup(&contains_query(&doc(q), opclass).unwrap(), usize::MAX);
            for (q, want) in [
                (r#"{"a":1}"#, vec![0, 1]),
                (r#"{"b":{"c":"x"}}"#, vec![0]),
                (r#"{"tags":["t2"]}"#, vec![1]),
                (r#"2"#, vec![3]),
            ] {
                let got = ask(q).unwrap();
                for w in &want {
                    assert!(got.contains(w), "{opclass:?}: {q} missed slot {w}, got {got:?}");
                }
                assert!(got.contains(&5), "the unreadable slot is a candidate");
                assert!(!got.contains(&6), "NULL contains nothing");
            }
            // Nothing to narrow by: declined, not answered with everything.
            assert_eq!(ask("{}"), None);
            // A forgotten slot stops being returned, compaction or not.
            g.forget(proof, 0);
            assert!(!ask(r#"{"a":1}"#).unwrap().contains(&0));
            g.compact(proof);
            assert!(!ask(r#"{"a":1}"#).unwrap().contains(&0));
            assert!(ask(r#"{"a":1}"#).unwrap().contains(&1));
        }
        // `?` under jsonb_ops: top-level keys, string elements, a bare string.
        let g = GinIndex::new(decl("k"), 0, GinOpclass::Ops);
        g.insert(proof, 1, Some(&doc(r#"{"k":1}"#)));
        g.insert(proof, 2, Some(&doc(r#"["k"]"#)));
        g.insert(proof, 3, Some(&doc(r#""k""#)));
        g.insert(proof, 4, Some(&doc(r#"{"other":1}"#)));
        let got = g.lookup(&keys_query(&["k".into()], true), usize::MAX).unwrap();
        assert_eq!(got, vec![1, 2, 3]);
        let any = g.lookup(&keys_query(&["k".into(), "other".into()], false), usize::MAX).unwrap();
        assert_eq!(any, vec![1, 2, 3, 4]);
        let all = g.lookup(&keys_query(&["k".into(), "other".into()], true), usize::MAX).unwrap();
        assert!(all.is_empty());
    }

    #[test]
    fn the_where_structure_is_read_like_the_filters() {
        use crate::core::tokenizer::query_tokenizer::Token as T;
        let doc = T::Ident(("doc".into(), DbType::JSONB, 3));
        let other = T::Ident(("n".into(), DbType::I64, 1));
        let and = || T::Next("AND".into());
        let or = || T::Next("OR".into());
        let contains = |lit: &str| vec![doc.clone(), T::Op("@>".into()), T::StringLit(lit.into())];
        // a = 1 AND doc @> '{"x":1}'
        let mut toks = vec![other.clone(), T::Op("=".into()), T::Number(crate::core::tokenizer::query_tokenizer::NumericValue::I64(1)), and()];
        toks.extend(contains(r#"{"x":1}"#));
        let e = parse_json_where(&toks, false).unwrap();
        assert!(matches!(&e, JsonExpr::And(v) if v.len() == 2 && v[0] == JsonExpr::Opaque && matches!(v[1], JsonExpr::Leaf { column: 3, .. })));
        // doc @> 'x' OR n = 1: one opaque branch, so the OR cannot be answered.
        let mut toks = contains(r#"{"x":1}"#);
        toks.push(or());
        toks.extend([other.clone(), T::Op("=".into()), T::Number(crate::core::tokenizer::query_tokenizer::NumericValue::I64(1))]);
        assert!(matches!(parse_json_where(&toks, false).unwrap(), JsonExpr::Or(_)));
        // Not a document: opaque, never a guess.
        assert_eq!(parse_json_where(&contains("{not json"), false).unwrap(), JsonExpr::Opaque);
        // Unbalanced: declined.
        let mut toks = vec![T::LPar];
        toks.extend(contains("{}"));
        assert_eq!(parse_json_where(&toks, false), None);
    }

    /// The planner asks the index with the smallest estimate first and takes
    /// its answer, so an estimate below the answer would only misorder, but
    /// an estimate that is not a bound makes the order meaningless.
    #[test]
    fn an_estimate_bounds_its_lookup() {
        let ticket = test_mint();
        let proof = Proof::from(&ticket);
        for opclass in [GinOpclass::Ops, GinOpclass::PathOps] {
            let g = GinIndex::new(decl("e"), 0, opclass);
            for slot in 0..300u64 {
                let d = format!(
                    r#"{{"user":{{"id":{}}},"status":"s{}","tags":["t{}"]}}"#,
                    slot % 37,
                    slot % 5,
                    slot % 3
                );
                g.insert(proof, slot, Some(&doc(&d)));
            }
            g.insert(proof, 300, None);
            g.forget(proof, 7);
            for q in [r#"{"user":{"id":3}}"#, r#"{"status":"s1","tags":["t2"]}"#, r#"{"user":{}}"#, r#"{"nope":1}"#] {
                let query = contains_query(&doc(q), opclass).unwrap();
                let got = g.lookup(&query, usize::MAX).map_or(0, |a| a.len());
                assert!(g.estimate(&query) >= got, "{opclass:?} {q}: estimate {} < {got}", g.estimate(&query));
            }
            if opclass == GinOpclass::Ops {
                let keys = ["status".to_string(), "nope".to_string()];
                for all in [true, false] {
                    let query = keys_query(&keys, all);
                    let got = g.lookup(&query, usize::MAX).map_or(0, |a| a.len());
                    assert!(g.estimate(&query) >= got, "keys all={all}");
                }
            }
            // `{"user":{"id":3}}` under path ops is one list: its estimate is
            // the answer's size, which is what lets it win over `jsonb_ops`.
            if opclass == GinOpclass::PathOps {
                let query = contains_query(&doc(r#"{"user":{"id":3}}"#), opclass).unwrap();
                assert_eq!(g.estimate(&query), 9 + 1, "nine documents and the unreadable one");
            }
        }
    }

    struct Rng(u64);
    impl Rng {
        fn below(&mut self, n: u64) -> u64 {
            self.0 ^= self.0 << 13;
            self.0 ^= self.0 >> 7;
            self.0 ^= self.0 << 17;
            self.0 % n
        }
    }

    /// An index over `n` random documents, most of them objects with a
    /// `status` key (so its key item is on nearly every list), with some
    /// unreadable, some `NULL`, and some forgotten. Returns the documents
    /// by slot, `None` where nothing can match.
    fn random_index(r: &mut Rng, opclass: GinOpclass, n: u64) -> (GinIndex, Vec<Option<Vec<u8>>>) {
        random_index_with(r, n, &|| GinIndex::new(decl("r"), 0, opclass))
    }

    fn random_index_with(
        r: &mut Rng,
        n: u64,
        make: &dyn Fn() -> GinIndex,
    ) -> (GinIndex, Vec<Option<Vec<u8>>>) {
        let ticket = test_mint();
        let proof = Proof::from(&ticket);
        let g = make();
        let mut docs = Vec::new();
        for slot in 0..n {
            let d = match r.below(40) {
                0 => {
                    g.insert(proof, slot, None);
                    docs.push(None);
                    continue;
                }
                1 => {
                    g.insert(proof, slot, Some(&[]));
                    docs.push(None);
                    continue;
                }
                2 => format!(r#"["t{}","t{}"]"#, r.below(6), r.below(6)),
                _ => format!(
                    r#"{{"status":"s{}","cat":{},"tags":["t{}"],"user":{{"id":{}}}}}"#,
                    r.below(5),
                    r.below(10),
                    r.below(6),
                    r.below(7)
                ),
            };
            let bytes = doc(&d);
            g.insert(proof, slot, Some(&bytes));
            docs.push(Some(bytes));
        }
        for _ in 0..n / 20 {
            let slot = r.below(n);
            g.forget(proof, slot);
            docs[slot as usize] = None;
        }
        (g, docs)
    }

    fn random_query(r: &mut Rng, opclass: GinOpclass) -> GinQuery {
        let q = match r.below(6) {
            0 => format!(r#"{{"status":"s{}"}}"#, r.below(5)),
            1 => format!(r#"{{"status":"s{}","tags":["t{}"]}}"#, r.below(5), r.below(6)),
            2 => format!(r#"{{"cat":{},"user":{{"id":{}}}}}"#, r.below(10), r.below(7)),
            3 => format!(r#"["t{}"]"#, r.below(6)),
            4 if opclass == GinOpclass::Ops => {
                let keys = ["status".to_string(), format!("t{}", r.below(6)), "nope".to_string()];
                return keys_query(&keys[..1 + r.below(3) as usize], r.below(2) == 0);
            }
            _ => format!(r#"{{"tags":["t{}"],"user":{{}}}}"#, r.below(6)),
        };
        contains_query(&doc(&q), opclass).unwrap()
    }

    /// The walk gallops through every list at once and leaves out lists
    /// that hold nearly every slot. Over the lists it walks, it must keep
    /// exactly what a binary search per candidate kept, and every document
    /// that contains the query must be among what it keeps.
    #[test]
    fn the_walk_keeps_what_a_search_per_candidate_keeps() {
        let mut r = Rng(0x9e37_79b9);
        for round in 0..40 {
            let opclass = if round % 2 == 0 { GinOpclass::Ops } else { GinOpclass::PathOps };
            let n = 200 + r.below(400);
            let (g, docs) = random_index(&mut r, opclass, n);
            let live = |s: u64| g.holds(s);
            for _ in 0..30 {
                let query = random_query(&mut r, opclass);
                let got = g.lookup(&query, usize::MAX);
                let GinQuery::All(items) = &query else {
                    continue;
                };
                // The old walk, over the lists the new one walks.
                let lists = g.walked_lists(items, g.forgotten.load(Ordering::Relaxed) as usize);
                let list = |i: u64| g.shards[GinIndex::shard(i)].read().get(&i).cloned().unwrap_or_default();
                let mut want: Vec<u64> = list(lists[0].1).into_iter().filter(|s| live(*s)).collect();
                for &(_, item) in &lists[1..] {
                    let l = list(item);
                    want.retain(|s| l.binary_search(s).is_ok());
                }
                want.extend(g.unkeyed.read().iter().copied().filter(|s| live(*s)));
                want.sort_unstable();
                want.dedup();
                assert_eq!(got.as_ref(), Some(&want), "{opclass:?} {query:?}");
                // And never short of a document having every item, whatever
                // lists were left out.
                let got = got.unwrap();
                for (slot, d) in docs.iter().enumerate() {
                    let Some(d) = d else { continue };
                    let mut have = Vec::new();
                    jsonb::gin_items(d, opclass, &mut have).unwrap();
                    if items.iter().all(|i| have.contains(i)) {
                        assert!(got.contains(&(slot as u64)), "{opclass:?} {query:?} dropped slot {slot}");
                    }
                }
            }
        }
    }

    /// Paged (docs/disk-indexes.md, phase 3), with budgets so small that the
    /// lists spill into runs and merge as they are built: every lookup, list
    /// or bitmap, still holds every slot whose document has every item, and
    /// holds what the in-memory index answers whenever both answer.
    #[test]
    fn a_paged_gin_index_never_drops_a_containing_document() {
        let dir = tempfile::tempdir().unwrap();
        let placement = super::super::paged::Placement::for_table(dir.path(), "t");
        let budgets = super::super::paged::Budgets { delta_bytes: 1024, block_bytes: 128, runs_max: 3 };
        for round in 0..12u64 {
            let opclass = if round % 2 == 0 { GinOpclass::Ops } else { GinOpclass::PathOps };
            let seed = 0x5eed_0000 + round;
            let n = 300 + (round * 37) % 300;
            let (mem, _) = random_index_with(&mut Rng(seed), n, &|| GinIndex::new(decl("m"), 0, opclass));
            let (paged, docs) = random_index_with(&mut Rng(seed), n, &|| {
                GinIndex::new_paged(decl(&format!("p{round}")), 0, opclass, &placement, budgets)
            });
            assert!(paged.is_paged());
            paged.paged.as_ref().unwrap().settle();
            assert!(paged.paged.as_ref().unwrap().disk().0 > 0, "no run was written; nothing was paged");
            let mut q = Rng(seed ^ 0xabcd);
            for _ in 0..40 {
                let query = random_query(&mut q, opclass);
                let (GinQuery::All(items) | GinQuery::Any(items)) = &query else { unreachable!("a random query is All or Any") };
                let any = matches!(query, GinQuery::Any(_));
                let truth: Vec<u64> = docs
                    .iter()
                    .enumerate()
                    .filter_map(|(slot, d)| {
                        let d = d.as_ref()?;
                        let mut have = Vec::new();
                        jsonb::gin_items(d, opclass, &mut have).unwrap();
                        let hit = if any {
                            items.iter().any(|i| have.contains(i))
                        } else {
                            items.iter().all(|i| have.contains(i))
                        };
                        hit.then_some(slot as u64)
                    })
                    .collect();
                if let Some(got) = paged.lookup(&query, usize::MAX) {
                    for s in &truth {
                        assert!(got.binary_search(s).is_ok(), "{opclass:?} {query:?}: slot {s} dropped");
                    }
                    if let Some(want) = mem.lookup(&query, usize::MAX) {
                        for s in &want {
                            assert!(got.binary_search(s).is_ok(), "{opclass:?} {query:?}: {s} in memory, not paged");
                        }
                    }
                }
                if let Some(words) = paged.lookup_dense(&query, n, usize::MAX) {
                    for s in &truth {
                        assert!(words[(*s / 64) as usize] & (1 << (s % 64)) != 0, "{query:?}: bit {s} dropped");
                    }
                }
            }
        }
    }

    /// A bitmap answer is the slot-list answer below `n_slots`, unkeyed and
    /// forgotten slots included as the list has them, and nothing at or
    /// past `n_slots`, which the caller's bitmap counts as candidates.
    #[test]
    fn a_dense_answer_is_the_slot_list_below_n_slots() {
        let mut r = Rng(0x0dd_ba11);
        for round in 0..40 {
            let opclass = if round % 2 == 0 { GinOpclass::Ops } else { GinOpclass::PathOps };
            let n = 200 + r.below(400);
            let (g, _) = random_index(&mut r, opclass, n);
            for _ in 0..30 {
                let query = random_query(&mut r, opclass);
                // Below, at and past what the index holds.
                let n_slots = match r.below(3) {
                    0 => r.below(n),
                    1 => n,
                    _ => n + 1 + r.below(200),
                };
                let sparse = g.lookup(&query, usize::MAX).unwrap();
                let words = g.lookup_dense(&query, n_slots, usize::MAX).unwrap();
                assert_eq!(words.len(), crate::core::filter::bitmap_words(n_slots));
                let mut from_words = Vec::new();
                for (w, word) in words.iter().enumerate() {
                    let mut bits = *word;
                    while bits != 0 {
                        from_words.push(w as u64 * 64 + bits.trailing_zeros() as u64);
                        bits &= bits - 1;
                    }
                }
                let want: Vec<u64> = sparse.into_iter().filter(|s| *s < n_slots).collect();
                assert_eq!(from_words, want, "{opclass:?} {query:?} n_slots {n_slots}");
                // Past `n_slots` the bitmap admits everything.
                let bitmap = crate::core::filter::CandidateBitmap::dense(words, n_slots);
                for s in n_slots..n_slots + 70 {
                    assert!(bitmap.get(s), "appended slot {s} excluded");
                }
            }
        }
    }

    /// Both lookups decline exactly when the answer passes their bound, and
    /// answer when it does not, wherever in the walk that is decided.
    #[test]
    fn broad_answers_are_declined_at_their_bound() {
        let mut r = Rng(0xb0_0b5);
        for round in 0..20 {
            let opclass = if round % 2 == 0 { GinOpclass::Ops } else { GinOpclass::PathOps };
            let n = 300 + r.below(300);
            let (g, _) = random_index(&mut r, opclass, n);
            for _ in 0..30 {
                let query = random_query(&mut r, opclass);
                let size = g.lookup(&query, usize::MAX).unwrap().len();
                match &query {
                    GinQuery::All(_) => {
                        assert_eq!(g.lookup(&query, size).map(|a| a.len()), Some(size), "{query:?} at its size")
                    }
                    // A union is counted before its duplicates go, so it may
                    // decline early; declining is always allowed.
                    GinQuery::Any(_) => assert!(g.lookup(&query, size).is_none_or(|a| a.len() == size)),
                    GinQuery::Nearest { .. } | GinQuery::Alike { .. } => {}
                }
                if size > 0 {
                    assert_eq!(g.lookup(&query, size - 1), None, "{query:?} below its size");
                    assert!(g.lookup_dense(&query, n, size - 1).is_none(), "{query:?} dense below its size");
                }
                assert!(g.lookup_dense(&query, n, size).is_some(), "{query:?} dense at its size");
            }
        }
    }

    /// An update-heavy table: the old versions were forgotten, and are
    /// fewer than a quarter of the slots, so no compaction has run and the
    /// lists still hold them. `paid` and `eu` each hold seven tenths of the
    /// live rows, but by raw length more than nine tenths of `live`. They
    /// must still be walked as filters, and only the key lists every
    /// document is on left out, or the answer is the whole `paid` list and
    /// passes a cap the intersection fits under.
    #[test]
    fn forgotten_entries_do_not_make_a_list_look_universal() {
        let ticket = test_mint();
        let proof = Proof::from(&ticket);
        for opclass in [GinOpclass::Ops, GinOpclass::PathOps] {
            let g = GinIndex::new(decl("u"), 0, opclass);
            let d = |status: &str, region: &str, n: u64| {
                doc(&format!(
                    r#"{{"status":"{status}","region":"{region}","user":{{"id":{n}}},"tags":["x","y"],"n":{n}}}"#
                ))
            };
            // 300 old versions, all paid in eu.
            for slot in 0..300u64 {
                g.insert(proof, slot, Some(&d("paid", "eu", slot)));
            }
            // 1000 live rows: paid where slot % 10 < 7, eu where >= 3.
            let mut want = Vec::new();
            for slot in 300..1300u64 {
                let paid = slot % 10 < 7;
                let eu = slot % 10 >= 3;
                g.insert(proof, slot, Some(&d(if paid { "paid" } else { "open" }, if eu { "eu" } else { "us" }, slot)));
                if paid && eu {
                    want.push(slot);
                }
            }
            assert_eq!(want.len(), 400);
            // Vacuum forgets the old versions.
            for slot in 0..300u64 {
                g.forget(proof, slot);
            }
            assert_eq!(g.forgotten.load(Ordering::Relaxed), 300, "no compaction ran");
            let query = contains_query(&doc(r#"{"status":"paid","region":"eu"}"#), opclass).unwrap();
            let GinQuery::All(items) = &query else { unreachable!() };
            // Under a cap the intersection fits and `paid` alone does not.
            assert_eq!(g.lookup(&query, 500), Some(want.clone()), "{opclass:?}");
            let words = g.lookup_dense(&query, 1300, 500).expect("the intersection fits the limit");
            let mut from_words = Vec::new();
            for (w, word) in words.iter().enumerate() {
                let mut bits = *word;
                while bits != 0 {
                    from_words.push(w as u64 * 64 + bits.trailing_zeros() as u64);
                    bits &= bits - 1;
                }
            }
            assert_eq!(from_words, want, "{opclass:?} dense");
            // The key lists every document is on are still left out.
            let walked = g.walked_lists(items, g.forgotten.load(Ordering::Relaxed) as usize);
            assert_eq!(walked.len(), 2, "{opclass:?}: paid and eu walked, the key lists left out: {walked:?}");
        }
    }

    /// Documents of ten items each, as `jsonb_ops` makes of an ordinary
    /// object, and most of them forgotten. The lists are compacted once a
    /// quarter of the slots they hold are forgotten, so they stay within a
    /// third of the live slots, and every live document is still found.
    #[test]
    fn many_item_documents_are_compacted() {
        let ticket = test_mint();
        let proof = Proof::from(&ticket);
        let g = GinIndex::new(decl("c"), 0, GinOpclass::Ops);
        let d = |n: u64| {
            doc(&format!(
                r#"{{"status":"s{}","region":"r{}","user":{{"id":{n}}},"tags":["x","y"],"n":{n}}}"#,
                n % 5,
                n % 3
            ))
        };
        for slot in 0..4000u64 {
            g.insert(proof, slot, Some(&d(slot)));
        }
        let (_, full) = g.sizes();
        assert!(full >= 4000 * 9, "{full} entries: fewer items than this test means");
        // Every slot but each fourth, as vacuum reclaims old versions.
        for slot in (0..4000u64).filter(|s| s % 4 != 0) {
            g.forget(proof, slot);
        }
        let live = 1000u64;
        let forgotten = g.forgotten.load(Ordering::Relaxed);
        assert!(forgotten * 3 <= live, "{forgotten} forgotten slots still on the lists of {live} live");
        let (_, entries) = g.sizes();
        assert!(entries < full / 2, "{entries} of {full} entries left: the lists were not compacted");
        assert_eq!(g.entries.load(Ordering::Relaxed) as usize, entries);
        for status in 0..5u64 {
            let q = contains_query(&doc(&format!(r#"{{"status":"s{status}"}}"#)), GinOpclass::Ops).unwrap();
            let want: Vec<u64> = (0..4000u64).filter(|s| s % 4 == 0 && s % 5 == status).collect();
            assert_eq!(g.lookup(&q, usize::MAX), Some(want), "s{status}");
        }
    }

    /// An insert writes a new slot's entries and then sets its presence
    /// bit. A compaction between the two must leave the entries: the slot
    /// is live, and off its lists it would be dropped from every answer.
    #[test]
    fn a_compaction_keeps_a_slot_whose_insert_is_under_way() {
        let ticket = test_mint();
        let proof = Proof::from(&ticket);
        for opclass in [GinOpclass::Ops, GinOpclass::PathOps] {
            let g = GinIndex::new(decl("w"), 0, opclass);
            let d = doc(r#"{"k":1}"#);
            for slot in 0..10u64 {
                g.insert(proof, slot, Some(&d));
            }
            g.forget(proof, 3);
            // Slot 10's insert, stopped after its entries are written.
            let mut items = Vec::new();
            jsonb::gin_items(&d, opclass, &mut items).unwrap();
            for item in &items {
                g.shards[GinIndex::shard(*item)].write().entry(*item).or_default().push(10);
            }
            g.compact(proof);
            // The insert finishes.
            g.set_present(10, true);
            let q = contains_query(&d, opclass).unwrap();
            let want: Vec<u64> = (0..11u64).filter(|s| *s != 3).collect();
            assert_eq!(g.lookup(&q, usize::MAX), Some(want), "{opclass:?}");
        }
    }

    /// The same, with real threads: inserts of new slots while vacuum
    /// forgets the old ones and compactions run.
    #[test]
    fn compactions_beside_inserts_drop_no_live_slot() {
        use std::sync::Arc;
        let ticket = test_mint();
        let proof = Proof::from(&ticket);
        for round in 0..8 {
            let g = Arc::new(GinIndex::new(decl("t"), 0, GinOpclass::PathOps));
            let d = doc(r#"{"k":1}"#);
            for slot in 0..2000u64 {
                g.insert(proof, slot, Some(&d));
            }
            let writer = {
                let (g, d) = (g.clone(), d.clone());
                std::thread::spawn(move || {
                    let ticket = test_mint();
                    let proof = Proof::from(&ticket);
                    for slot in 10_000..30_000u64 {
                        g.insert(proof, slot, Some(&d));
                    }
                })
            };
            let vacuum = {
                let g = g.clone();
                std::thread::spawn(move || {
                    let ticket = test_mint();
                    let proof = Proof::from(&ticket);
                    for slot in 0..2000u64 {
                        g.forget(proof, slot);
                    }
                    for _ in 0..100 {
                        g.compact(proof);
                    }
                })
            };
            writer.join().unwrap();
            vacuum.join().unwrap();
            let got = g.lookup(&contains_query(&d, GinOpclass::PathOps).unwrap(), usize::MAX).unwrap();
            let missing = (10_000..30_000u64).filter(|s| got.binary_search(s).is_err()).count();
            assert_eq!(missing, 0, "round {round}: {missing} live slots dropped");
            assert!(got.iter().all(|s| *s >= 10_000), "a forgotten slot returned");
        }
    }

    /// What `for_each_sorted` gave, with the stream's order checked on the
    /// way: the lists, the unkeyed slots, the presence words.
    fn capture(g: &GinIndex) -> (Vec<(u64, Vec<u64>)>, Vec<u64>, Vec<u64>) {
        let (mut entries, mut unkeyed, mut present) = (Vec::new(), None, None);
        g.for_each_sorted(|part| -> Result<(), ()> {
            match part {
                Sorted::Entry(item, list) => {
                    assert!(unkeyed.is_none(), "an entry after the unkeyed slots");
                    entries.push((item, list.to_vec()));
                }
                Sorted::Unkeyed(slots) => {
                    assert!(unkeyed.is_none() && present.is_none(), "unkeyed slots out of place");
                    unkeyed = Some(slots.to_vec());
                }
                Sorted::Present(words) => {
                    assert!(unkeyed.is_some() && present.is_none(), "presence bits out of place");
                    present = Some(words.to_vec());
                }
            }
            Ok(())
        })
        .unwrap();
        (entries, unkeyed.expect("unkeyed slots"), present.expect("presence bits"))
    }

    /// An index from [`random_index`], plus documents with an item of their
    /// own each, so the stream spans several blocks and some lists hold only
    /// forgotten slots, and a slot whose insert has written its entries and
    /// not yet set its presence bit. Returns that slot.
    fn index_for_streaming(r: &mut Rng, opclass: GinOpclass) -> (GinIndex, u64) {
        let ticket = test_mint();
        let proof = Proof::from(&ticket);
        let n = 600 + r.below(400);
        let (g, _) = random_index(r, opclass, n);
        for slot in n..n + 1500 {
            g.insert(proof, slot, Some(&doc(&format!(r#"{{"own":{slot}}}"#))));
        }
        for _ in 0..40 {
            g.forget(proof, n + r.below(1500));
        }
        let under_way = n + 1500 + r.below(10);
        let mut items = Vec::new();
        jsonb::gin_items(&doc(r#"{"status":"s1","own":-1}"#), opclass, &mut items).unwrap();
        items.sort_unstable();
        items.dedup();
        for item in &items {
            g.shards[GinIndex::shard(*item)].write().entry(*item).or_default().push(under_way);
        }
        (g, under_way)
    }

    /// C3 leaves out the entries of the slots `forget` recorded, exactly
    /// those: a slot whose presence bit is clear because its insert is under
    /// way goes out, and a list of forgotten slots only does not.
    #[test]
    fn the_sorted_stream_drops_exactly_the_forgotten_slots() {
        let mut r = Rng(0xc3_9e17);
        for round in 0..12 {
            let opclass = if round % 2 == 0 { GinOpclass::Ops } else { GinOpclass::PathOps };
            let (g, under_way) = index_for_streaming(&mut r, opclass);
            let forgotten = g.forgotten_slots.lock().clone();
            assert!(!forgotten.is_empty(), "nothing forgotten to leave out");
            assert_eq!(g.forgotten.load(Ordering::Relaxed) as usize, forgotten.len(), "a compaction ran");
            let mut want: Vec<(u64, Vec<u64>)> = Vec::new();
            for shard in g.shards.iter() {
                for (item, list) in shard.read().iter() {
                    let kept: Vec<u64> = list.iter().copied().filter(|s| !forgotten.contains(s)).collect();
                    if !kept.is_empty() {
                        want.push((*item, kept));
                    }
                }
            }
            want.sort_unstable();
            let (entries, unkeyed, present) = capture(&g);
            assert!(entries.len() > SORTED_BLOCK, "{opclass:?}: too few items to span blocks");
            assert!(entries.windows(2).all(|w| w[0].0 < w[1].0), "{opclass:?}: items not ascending");
            assert_eq!(entries, want, "{opclass:?}");
            let listed = |s: u64| entries.iter().any(|(_, l)| l.contains(&s));
            assert!(listed(under_way), "{opclass:?}: the slot under way was filtered by its presence bit");
            assert!(!forgotten.iter().any(|s| listed(*s)), "{opclass:?}: a forgotten slot went out");
            let mut want_unkeyed = g.unkeyed.read().clone();
            want_unkeyed.sort_unstable();
            assert_eq!(unkeyed, want_unkeyed, "{opclass:?}");
            assert_eq!(present.as_slice(), crate::core::index::sorted::trimmed(&g.present.read()), "{opclass:?}");
        }
    }

    /// Loads `from`'s stream into a fresh index of its kind (hook C9).
    fn reloaded(from: &GinIndex, n_slots: u64) -> GinIndex {
        let ticket = test_mint();
        let proof = Proof::from(&ticket);
        let into = GinIndex::new(decl("loaded"), from.column, from.opclass);
        let mut load = SortedLoad::<u64>::new(n_slots);
        from.for_each_sorted(|part| load.push(part)).unwrap();
        into.load_sorted(proof, load).unwrap();
        into
    }

    fn popcount(g: &GinIndex) -> u64 {
        g.present.read().iter().map(|w| w.count_ones() as u64).sum()
    }

    /// A loaded index answers every lookup, sparse and dense, as the one
    /// captured, and its counters are recomputed (RV19): `live` from the
    /// presence bits, `entries` from the lists, nothing forgotten. Then it
    /// forgets and compacts like any other: a `live` left at 0 would wrap at
    /// the first forget.
    #[test]
    fn a_loaded_index_answers_as_the_one_captured() {
        let ticket = test_mint();
        let proof = Proof::from(&ticket);
        let mut r = Rng(0xc9_9e17);
        for round in 0..12 {
            let opclass = if round % 2 == 0 { GinOpclass::Ops } else { GinOpclass::PathOps };
            let (g, under_way) = index_for_streaming(&mut r, opclass);
            let n_slots = under_way + 1;
            let loaded = reloaded(&g, n_slots);
            assert_eq!(capture(&loaded), capture(&g), "{opclass:?}: restored");
            assert_eq!(loaded.live.load(Ordering::Relaxed), popcount(&g), "{opclass:?}: live");
            assert_eq!(loaded.live.load(Ordering::Relaxed), g.live.load(Ordering::Relaxed), "{opclass:?}: live");
            assert_eq!(loaded.entries.load(Ordering::Relaxed) as usize, loaded.sizes().1, "{opclass:?}: entries");
            assert_eq!(loaded.forgotten.load(Ordering::Relaxed), 0, "{opclass:?}");
            assert!(loaded.forgotten_slots.lock().is_empty(), "{opclass:?}");
            for _ in 0..60 {
                let query = random_query(&mut r, opclass);
                assert_eq!(loaded.lookup(&query, usize::MAX), g.lookup(&query, usize::MAX), "{opclass:?} {query:?}");
                assert_eq!(
                    loaded.lookup_dense(&query, n_slots, usize::MAX),
                    g.lookup_dense(&query, n_slots, usize::MAX),
                    "{opclass:?} {query:?} dense"
                );
            }
            for slot in 0..n_slots + 64 {
                assert_eq!(loaded.holds(slot), g.holds(slot), "{opclass:?}: slot {slot}");
            }
            // Forgets after the load count down from the true `live`, and
            // the compaction they trigger keeps every other slot.
            let held: Vec<u64> = (0..n_slots).filter(|s| loaded.holds(*s)).collect();
            let gone: Vec<u64> = held.iter().copied().filter(|s| s % 3 != 0).collect();
            for (i, slot) in gone.iter().enumerate() {
                loaded.forget(proof, *slot);
                assert_eq!(loaded.live.load(Ordering::Relaxed), (held.len() - i - 1) as u64, "{opclass:?}: live after forgetting {slot}");
            }
            assert!(loaded.forgotten.load(Ordering::Relaxed) < gone.len() as u64, "{opclass:?}: no compaction ran");
            assert_eq!(loaded.entries.load(Ordering::Relaxed) as usize, loaded.sizes().1, "{opclass:?}: entries after compactions");
            let q = contains_query(&doc(r#"{"status":"s1"}"#), opclass).unwrap();
            let got = loaded.lookup(&q, usize::MAX).unwrap();
            let want = g.lookup(&q, usize::MAX).unwrap();
            let kept: Vec<u64> = want.into_iter().filter(|s| s % 3 == 0).collect();
            assert_eq!(got, kept, "{opclass:?}: a live slot lost after a load and a compaction");
        }
    }

    /// Inserts land in the middle of a capture with no seal gate to keep
    /// them out: documents whose items the sweep has already passed (they
    /// share the first streamed item), and unreadable ones. Every slot the
    /// stream marks present must be findable after the load, on a list or
    /// unkeyed. Killed by reading the presence bits after the sweep.
    #[test]
    fn a_capture_overlapping_inserts_never_holds_a_slot_it_cannot_find() {
        let ticket = test_mint();
        let proof = Proof::from(&ticket);
        let mut r = Rng(0xb17_9e17);
        for opclass in [GinOpclass::Ops, GinOpclass::PathOps] {
            let (g, under_way) = index_for_streaming(&mut r, opclass);
            let n = under_way + 1;
            let mut next = n + 10;
            let mut load = SortedLoad::<u64>::new(n + 100_000);
            let mut seen = 0usize;
            let mut added = Vec::new();
            g.for_each_sorted(|part| {
                if let Sorted::Entry(..) = part {
                    seen += 1;
                    if seen % 37 == 0 {
                        // Every item of this document sorts somewhere in the
                        // stream; most of them behind the sweep by now.
                        g.insert(proof, next, Some(&doc(&format!(r#"{{"status":"s1","mid":{next}}}"#))));
                        g.insert(proof, next + 1, None);
                        added.push(next);
                        next += 2;
                    }
                }
                load.push(part)
            })
            .unwrap();
            assert!(added.len() > 5, "{opclass:?}: too few inserts landed mid-stream");
            let loaded = GinIndex::new(decl("loaded"), g.column, g.opclass);
            loaded.load_sorted(proof, load).unwrap();
            let (entries, unkeyed, _) = capture(&loaded);
            let findable: std::collections::BTreeSet<u64> =
                entries.iter().flat_map(|(_, l)| l.iter().copied()).chain(unkeyed.iter().copied()).collect();
            // A document with no items is held and on no list, in the
            // index captured too; only a slot listed there counts.
            let (g_entries, g_unkeyed, _) = capture(&g);
            let listed: std::collections::BTreeSet<u64> =
                g_entries.iter().flat_map(|(_, l)| l.iter().copied()).chain(g_unkeyed.iter().copied()).collect();
            let lost: Vec<u64> =
                (0..next).filter(|s| loaded.holds(*s) && listed.contains(s) && !findable.contains(s)).collect();
            assert!(lost.is_empty(), "{opclass:?}: the loaded index holds {lost:?}, which no lookup finds");
        }
    }

    /// A broken stream is refused and leaves a gin index as it was.
    #[test]
    fn a_broken_stream_leaves_a_gin_index_as_it_was() {
        let ticket = test_mint();
        let proof = Proof::from(&ticket);
        let g = GinIndex::new(decl("b"), 0, GinOpclass::Ops);
        g.insert(proof, 3, Some(&doc(r#"{"a":1}"#)));
        let before = (capture(&g), g.live.load(Ordering::Relaxed), g.entries.load(Ordering::Relaxed));
        for parts in [
            vec![Sorted::Entry(1, &[0][..]), Sorted::Entry(2, &[2, 1]), Sorted::Unkeyed(&[]), Sorted::Present(&[0b111])],
            vec![Sorted::Entry(1, &[0][..]), Sorted::Entry(2, &[1]), Sorted::Unkeyed(&[])],
            vec![Sorted::Entry(1, &[0][..]), Sorted::Unkeyed(&[]), Sorted::Present(&[1 << 40])],
        ] {
            let mut load = SortedLoad::<u64>::new(8);
            let result = parts.iter().try_for_each(|p| load.push(*p)).and_then(|()| g.load_sorted(proof, load));
            assert!(result.is_err(), "{parts:?}");
            let after = (capture(&g), g.live.load(Ordering::Relaxed), g.entries.load(Ordering::Relaxed));
            assert_eq!(after, before, "{parts:?}");
        }
    }
}

#[cfg(test)]
mod text_planning {
    use super::*;
    use crate::core::db_type::DbType;
    use crate::core::row::schema::SchemaField;

    fn schema() -> smallvec::SmallVec<[SchemaField; 20]> {
        let mut s = smallvec::SmallVec::new();
        s.push(SchemaField::new("id".into(), DbType::I32, 4, 0, 0, false));
        s.push(SchemaField::new("title".into(), DbType::STRING, 8, 4, 1, false));
        s.push(SchemaField::new("body".into(), DbType::STRING, 8, 12, 2, false));
        s
    }

    /// The tree the planner reads out of a `WHERE`, as the scan's own
    /// rewrite and tokenizer hand it over.
    fn plan(clause: &str) -> Option<JsonExpr> {
        let s = schema();
        let rewritten = crate::core::tokenizer::predicate_rewrite::rewrite_scan_where(clause, &s).unwrap();
        let tokens = crate::core::tokenizer::query_tokenizer::try_tokenize(&rewritten, &s).unwrap();
        parse_json_where(&tokens, false)
    }

    fn lexeme(simple: bool, columns: &[u32], word: &str) -> JsonExpr {
        JsonExpr::Leaf {
            column: columns[0],
            op: JsonOp::Lexeme { config: Config::basic(simple), stored: false, columns: columns.to_vec(), item: jsonb::gin_lexeme_item(word) },
        }
    }

    fn strip(e: JsonExpr) -> JsonExpr {
        // `( … )` around one leaf parses to the leaf itself or a one-child
        // node; flatten one-child nodes for comparison.
        match e {
            JsonExpr::And(mut v) | JsonExpr::Or(mut v) if v.len() == 1 => strip(v.pop().unwrap()),
            JsonExpr::And(v) => JsonExpr::And(v.into_iter().map(strip).collect()),
            JsonExpr::Or(v) => JsonExpr::Or(v.into_iter().map(strip).collect()),
            other => other,
        }
    }

    #[test]
    fn full_text_matches_become_lexeme_lookups() {
        let e = strip(plan("to_tsvector('english', body) @@ to_tsquery('english', 'foxes & dogs')").unwrap());
        assert_eq!(e, JsonExpr::And(vec![lexeme(false, &[2], "fox"), lexeme(false, &[2], "dog")]));
        let e = strip(plan("to_tsvector('simple', coalesce(title, '') || ' ' || coalesce(body, '')) @@ plainto_tsquery('simple', 'Fox')").unwrap());
        assert_eq!(e, lexeme(true, &[1, 2], "fox"));
        // `text @@ text` is `english` both sides, the query plain.
        let e = strip(plan("body @@ 'running'").unwrap());
        assert_eq!(e, lexeme(false, &[2], "run"));
        // `|` needs each side; a negation says nothing.
        let e = strip(plan("to_tsvector('english', body) @@ to_tsquery('english', 'fox | !dog')").unwrap());
        assert_eq!(e, JsonExpr::Or(vec![lexeme(false, &[2], "fox"), JsonExpr::Opaque]));
        // Beside another condition.
        let e = strip(plan("id > 3 AND to_tsvector('english', body) @@ to_tsquery('english', 'fox')").unwrap());
        assert!(matches!(&e, JsonExpr::And(v) if v.contains(&lexeme(false, &[2], "fox"))), "{e:?}");
    }

    #[test]
    fn documents_an_index_cannot_key_are_opaque() {
        for clause in [
            // Joined with no separator: a lexeme spanning both columns.
            "to_tsvector('english', title || body) @@ to_tsquery('english', 'fox')",
            // A literal with a word of its own.
            "to_tsvector('english', title || ' and ' || body) @@ to_tsquery('english', 'fox')",
            // Not a column.
            "to_tsvector('english', lower(body)) @@ to_tsquery('english', 'fox')",
            // A prefix: no hashed item names it.
            "to_tsvector('english', body) @@ to_tsquery('english', 'fo:*')",
        ] {
            let e = plan(clause).map(strip);
            assert!(e.is_none() || e == Some(JsonExpr::Opaque), "{clause}: {e:?}");
        }
    }

    #[test]
    fn a_text_index_answers_only_its_configuration_and_columns() {
        let decl = IndexDecl {
            name: "ft".into(),
            method: crate::core::index::Method::GinTsvector { config: Config::ENGLISH },
            unique: false,
            columns: vec![1, 2],
            is_deleted: false,
        };
        let g = GinIndex::new_text_in(decl, TextSource { config: Config::ENGLISH, columns: vec![1, 2], trigram: false, ann: false, stored_vector: false, elements: false }, None);
        let ask = |simple: bool, columns: &[u32]| JsonOp::Lexeme { config: Config::basic(simple), stored: false, columns: columns.to_vec(), item: 1 };
        assert!(g.answers(&ask(false, &[2])));
        assert!(g.answers(&ask(false, &[1, 2])));
        assert!(!g.answers(&ask(true, &[2])), "another configuration's lexemes");
        assert!(!g.answers(&ask(false, &[0, 2])), "a column it does not key");
        assert!(!g.answers(&JsonOp::Contains(b"{}".to_vec())), "a jsonb operator");
        let ticket = crate::core::index_store::gate::test_mint();
        let proof = crate::core::index_store::gate::Proof::from(&ticket);
        let rows: [(&[u8], &[u8]); 3] = [(b"The quick fox", b"jumps"), (b"Lazy dogs", b"sleep"), (b"", b"Foxes run")];
        for (slot, (title, body)) in rows.iter().enumerate() {
            let get = |c: u32| -> Option<&[u8]> {
                match c {
                    1 => Some(*title),
                    2 => Some(*body),
                    _ => None,
                }
            };
            g.insert_from(proof, slot as u64, &get);
        }
        let fox = GinQuery::All(vec![jsonb::gin_lexeme_item("fox")]);
        assert_eq!(g.lookup(&fox, usize::MAX), Some(vec![0, 2]));
        let dog = GinQuery::All(vec![jsonb::gin_lexeme_item("dog")]);
        assert_eq!(g.lookup(&dog, usize::MAX), Some(vec![1]));
    }
}
