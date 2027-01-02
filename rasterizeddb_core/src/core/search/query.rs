//! A search as it is run: the text typed into a search box, read into
//! words, each word widened to the lexemes it may stand for, and a row
//! tested and scored against them.
//!
//! # The text
//!
//! Words, in any order; a row matches when it has every word (`match =>
//! 'any'`: one of them). `"dark knight"` is a phrase: the words side by
//! side. `-batman` leaves out rows with the word. The last word is taken as
//! possibly unfinished (`kni` finds `knight`) unless a space or a quote
//! ends the text.
//!
//! # A word's variants
//!
//! Per column, by its configuration: the word's lexeme (stemmed under
//! `english`), the lexemes within one or two edits of it
//! ([`super::lexicon::forgiven`]), and for the last word the lexemes it
//! begins. A word the column's stop list drops is not asked of that
//! column. The variants come from the lexicons of the column's indexes,
//! one for a plain table and one per partition.
//!
//! # The score
//!
//! Between 0 and 1. Per word, the best of its variants over the columns:
//! the lexeme's weight (rarer is heavier), the column's weight (earlier in
//! the call is heavier), what the variant costs (a misspelling less than
//! an exact word), and how much of a short text the lexeme is (BM25's
//! term). Summed over the words and divided by what a perfect row would
//! get, then raised a little when the words begin close together.
//!
//! With a semantic column, the row's vector is compared with the query's
//! and the two scores are mixed (`ratio`, half each by default).

use std::sync::Arc;

use super::doc::Doc;
use super::lexicon::{self, Lexicon};
use crate::core::jsonb::gin_lexeme_item;
use crate::core::text_search;

/// BM25's two constants: how fast repeats of a term stop counting, and how
/// much a long text is held against it.
const K1: f32 = 1.2;
const B: f32 = 0.75;

/// What a variant keeps of a word's weight.
const COST_PREFIX: f32 = 0.9;
const COST_ONE_EDIT: f32 = 0.75;
const COST_TWO_EDITS: f32 = 0.55;

/// A column later in the call weighs this much of the one before it.
const COLUMN_STEP: f32 = 0.7;

/// Cosine similarities of the shipped model between a query and a text:
/// its unrelated pairs lie at 0.64 to 0.75 and its answers at 0.89 to 0.96
/// (the model card's own examples), so a pair at or under the first is
/// unrelated and one near the second says the same thing.
/// A row's semantic score is where its similarity falls between them.
pub const SIMILARITY_FLOOR: f32 = 0.75;
pub const SIMILARITY_CEILING: f32 = 0.95;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Mode {
    Keyword,
    Semantic,
    Hybrid,
}

/// What the rewrite says of a call beside its text: the mode, the options,
/// and each column's configuration and lexicons.
#[derive(Debug, Clone, PartialEq)]
pub struct Options {
    pub mode: Mode,
    /// Every word is needed; `false`: one is enough.
    pub all: bool,
    pub typos: bool,
    pub prefix: bool,
    /// The semantic score's share of a hybrid score.
    pub ratio: f32,
    /// Rows the semantic side proposes.
    pub neighbours: usize,
    /// Scores weigh a word by how many of the table's texts have it, and a
    /// text by their mean length. `false` for a table held to row-level
    /// security, whose figures are of rows the reader may not see: every
    /// word then weighs the same, and is forgiven by its lexeme's length
    /// whether or not a text has it.
    pub measured: bool,
    pub columns: Vec<ColumnOptions>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct ColumnOptions {
    pub simple: bool,
    /// The column has a vector companion, and this search reads it.
    pub semantic: bool,
    /// The column has a vector companion this search was told to leave
    /// alone (`mode => 'keyword'`): a plan says so.
    pub unread: bool,
    pub lexicons: Vec<u64>,
}

impl Options {
    /// As one literal: `h|1|1|1|0.5|100|e:s:12,13|s:-:14`; the mode is a
    /// capital letter where the scores are not `measured`.
    pub fn encode(&self) -> String {
        let mode = match self.mode {
            Mode::Keyword => 'k',
            Mode::Semantic => 's',
            Mode::Hybrid => 'h',
        };
        let mode = if self.measured { mode } else { mode.to_ascii_uppercase() };
        let mut out = format!(
            "{mode}|{}|{}|{}|{}|{}",
            u8::from(self.all),
            u8::from(self.typos),
            u8::from(self.prefix),
            self.ratio,
            self.neighbours
        );
        for c in &self.columns {
            let ids: Vec<String> = c.lexicons.iter().map(u64::to_string).collect();
            out.push_str(&format!("|{}:{}:{}", if c.simple { 's' } else { 'e' }, if c.semantic { 's' } else if c.unread { 'v' } else { '-' }, ids.join(",")));
        }
        out
    }

    pub fn decode(text: &str) -> Option<Options> {
        let mut parts = text.split('|');
        let (mode, measured) = match parts.next()? {
            "k" => (Mode::Keyword, true),
            "s" => (Mode::Semantic, true),
            "h" => (Mode::Hybrid, true),
            "K" => (Mode::Keyword, false),
            "S" => (Mode::Semantic, false),
            "H" => (Mode::Hybrid, false),
            _ => return None,
        };
        let flag = |p: Option<&str>| match p? {
            "1" => Some(true),
            "0" => Some(false),
            _ => None,
        };
        let all = flag(parts.next())?;
        let typos = flag(parts.next())?;
        let prefix = flag(parts.next())?;
        let ratio: f32 = parts.next()?.parse().ok().filter(|r: &f32| (0.0..=1.0).contains(r))?;
        let neighbours: usize = parts.next()?.parse().ok()?;
        let mut columns = Vec::new();
        for part in parts {
            let mut fields = part.split(':');
            let simple = match fields.next()? {
                "s" => true,
                "e" => false,
                _ => return None,
            };
            let (semantic, unread) = match fields.next()? {
                "s" => (true, false),
                "v" => (false, true),
                "-" => (false, false),
                _ => return None,
            };
            let ids = fields.next()?;
            let lexicons: Option<Vec<u64>> = if ids.is_empty() { Some(Vec::new()) } else { ids.split(',').map(|i| i.parse().ok()).collect() };
            columns.push(ColumnOptions { simple, semantic, unread, lexicons: lexicons? });
        }
        if columns.is_empty() {
            return None;
        }
        Some(Options { mode, all, typos, prefix, ratio, neighbours, measured, columns })
    }
}

/// The mean length of a text, in words, where the table's own is not told.
const UNMEASURED_LENGTH: f32 = 16.0;

/// One word of the text.
#[derive(Debug, Clone, PartialEq)]
pub struct Word {
    /// As typed, lowercased.
    pub text: String,
    /// The word may be unfinished: the last one, with nothing after it.
    pub open: bool,
    /// Which phrase it is a word of, if any.
    pub phrase: Option<usize>,
}

#[derive(Debug, Clone, PartialEq, Default)]
pub struct Parsed {
    pub words: Vec<Word>,
    pub excluded: Vec<String>,
    /// Each phrase's words, as typed and lowercased.
    pub phrases: Vec<Vec<String>>,
    /// The words typed with punctuation that is part of them (`c++`, `c#`,
    /// `.net`): the word's place, and what a text must have around it.
    pub marked: Vec<(usize, Marks)>,
    /// Such words with a minus before them.
    pub excluded_marked: Vec<(String, Marks)>,
}

impl Parsed {
    /// Whether the texts are read to answer it, and not their lexemes alone.
    pub fn reads_text(&self) -> bool {
        !self.phrases.is_empty() || !self.marked.is_empty() || !self.excluded_marked.is_empty()
    }
}

/// The punctuation that makes a word another one: `+` and `#` after it
/// (`c++`, `c#`, `notepad++`), one dot before it (`.net`). The lexemes a
/// column keeps have none, so a word typed with such is looked for by its
/// lexeme, and then in the text.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct Marks {
    pub dot: bool,
    pub after: String,
}

impl Marks {
    /// The marks of the word at `from..to` of a search box's text; `None`
    /// for a word without. A sum (`a+b`), a dot within a name (`asp.net`)
    /// and an ellipsis are none.
    fn of(text: &str, from: usize, to: usize) -> Option<Marks> {
        let rest = &text[to..];
        let run = rest.bytes().take_while(|b| matches!(b, b'+' | b'#')).count();
        let ends = rest[run..].chars().next().is_none_or(|c| !is_word_char(c, false));
        let after = if ends { rest[..run].to_string() } else { String::new() };
        let dot = text[..from].strip_suffix('.').is_some_and(|before| {
            before.chars().next_back().is_none_or(|c| c.is_whitespace() || matches!(c, '-' | '"' | '(' | ','))
        });
        (dot || !after.is_empty()).then_some(Marks { dot, after })
    }

    /// Whether the word at `from..to` of a row's text has them.
    fn around(&self, text: &str, from: usize, to: usize) -> bool {
        text[to..].starts_with(self.after.as_str()) && (!self.dot || text[..from].ends_with('.'))
    }
}

fn is_word_char(c: char, started: bool) -> bool {
    c.is_alphanumeric() || (c == '\'' && started)
}

/// The words of `text` as the document splitter cuts them
/// (`text_search`'s), each with its byte range.
pub fn word_spans(text: &str) -> Vec<(usize, usize)> {
    let mut out = Vec::new();
    let mut start: Option<usize> = None;
    for (at, c) in text.char_indices() {
        if is_word_char(c, start.is_some()) {
            start.get_or_insert(at);
        } else if let Some(from) = start.take() {
            out.push((from, at));
        }
    }
    if let Some(from) = start {
        out.push((from, text.len()));
    }
    out
}

/// Reads a search box's text.
pub fn parse(text: &str) -> Parsed {
    let mut parsed = Parsed::default();
    let bytes = text.as_bytes();
    let mut at = 0;
    let mut last_closed = true;
    while at < text.len() {
        let c = text[at..].chars().next().unwrap();
        if c == '"' {
            let end = text[at + 1..].find('"').map_or(text.len(), |e| at + 1 + e);
            let inside = &text[at + 1..end];
            let words: Vec<String> = word_spans(inside).into_iter().map(|(a, b)| inside[a..b].to_lowercase()).collect();
            if !words.is_empty() {
                let phrase = (words.len() > 1).then(|| {
                    parsed.phrases.push(words.clone());
                    parsed.phrases.len() - 1
                });
                for (w, (a, b)) in words.into_iter().zip(word_spans(inside)) {
                    if let Some(marks) = Marks::of(inside, a, b) {
                        parsed.marked.push((parsed.words.len(), marks));
                    }
                    parsed.words.push(Word { text: w, open: false, phrase });
                }
            }
            at = (end + 1).min(text.len());
            last_closed = true;
            continue;
        }
        if is_word_char(c, false) {
            // `-.net`: the minus is before the word's dot.
            let minus = if at > 1 && bytes[at - 1] == b'.' && bytes[at - 2] == b'-' { at - 1 } else { at };
            let negated = minus > 0 && bytes[minus - 1] == b'-' && (minus < 2 || !is_word_char(text[..minus - 1].chars().next_back().unwrap_or(' '), true));
            let mut end = at;
            for (offset, ch) in text[at..].char_indices() {
                if !is_word_char(ch, offset > 0) {
                    break;
                }
                end = at + offset + ch.len_utf8();
            }
            let word = text[at..end].to_lowercase();
            let marks = Marks::of(text, at, end);
            if negated {
                match marks {
                    Some(marks) => parsed.excluded_marked.push((word, marks)),
                    None => parsed.excluded.push(word),
                }
                last_closed = true;
            } else {
                if let Some(marks) = marks {
                    parsed.marked.push((parsed.words.len(), marks));
                }
                parsed.words.push(Word { text: word, open: false, phrase: None });
                last_closed = end < text.len();
            }
            at = end;
            continue;
        }
        at += c.len_utf8();
    }
    if !last_closed && let Some(last) = parsed.words.last_mut() {
        last.open = true;
    }
    parsed
}

/// One lexeme a word may stand for in one column.
#[derive(Debug, Clone, PartialEq)]
pub struct Variant {
    pub item: u64,
    /// What it keeps of the word's weight (1 for the word itself).
    pub keeps: f32,
}

#[derive(Debug, Clone, PartialEq)]
pub struct WordPlan {
    /// The word's weight in this column; 0 when the column's stop list
    /// drops the word.
    pub weight: f32,
    /// Sorted by item.
    pub variants: Vec<Variant>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct ColumnPlan {
    pub simple: bool,
    pub semantic: bool,
    /// What a word found here keeps of its weight.
    pub weight: f32,
    /// The mean length of the column's texts, in lexemes.
    pub mean_length: f32,
    /// One per word of the query.
    pub words: Vec<WordPlan>,
    /// The lexemes no matching row has, sorted.
    pub excluded: Vec<u64>,
    /// Every variant of every word, sorted by item: (item, the word's
    /// place, what the variant keeps). A row's lexemes are sorted by item
    /// too, so the two are read side by side once, instead of the row being
    /// searched for each of a word's ninety variants.
    by_item: Vec<(u64, u16, f32)>,
    /// A bit per variant's item, by [`sieve_bit`]: a row's lexeme whose bit
    /// is clear is no variant, which is most of every row.
    sieve: Box<[u64; SIEVE_WORDS]>,
}

const SIEVE_WORDS: usize = 64;

#[inline(always)]
fn sieve_bit(item: u64) -> (usize, u64) {
    let mixed = (item ^ item >> 29).wrapping_mul(0x9E37_79B9_7F4A_7C15) >> 52;
    ((mixed >> 6) as usize, 1 << (mixed & 63))
}

impl ColumnPlan {
    /// Where the variants of `item` start in `by_item`, when it has any.
    #[inline]
    fn variants_of(&self, item: u64) -> Option<usize> {
        let (word, bit) = sieve_bit(item);
        if self.sieve[word] & bit == 0 {
            return None;
        }
        let at = self.by_item.partition_point(|v| v.0 < item);
        (self.by_item.get(at)?.0 == item).then_some(at)
    }

    fn index(&mut self) {
        self.by_item = self
            .words
            .iter()
            .enumerate()
            .filter(|(_, word)| word.weight > 0.0)
            .flat_map(|(w, word)| word.variants.iter().map(move |v| (v.item, w as u16, v.keeps)))
            .collect();
        self.by_item.sort_unstable_by(|a, b| a.0.cmp(&b.0).then(a.1.cmp(&b.1)));
        self.sieve = Box::new([0; SIEVE_WORDS]);
        for (item, _, _) in &self.by_item {
            let (word, bit) = sieve_bit(*item);
            self.sieve[word] |= bit;
        }
    }
}

pub struct Compiled {
    pub mode: Mode,
    pub all: bool,
    pub ratio: f32,
    pub neighbours: usize,
    pub parsed: Parsed,
    pub columns: Vec<ColumnPlan>,
    /// Per word, the most any column gives it: what a perfect row scores.
    best: Vec<f32>,
    /// The query's vector, for a mode that compares meanings.
    pub vector: Option<Vec<f32>>,
    lexicons: Vec<Arc<Lexicon>>,
    generations: u64,
}

fn lexeme_of(word: &str, simple: bool) -> Option<String> {
    if simple {
        return Some(word.to_string());
    }
    text_search::lexemes("english", word).into_iter().next().map(|l| l.text)
}

/// How many times the way a query's vector is made has changed
/// (`semantic.exact`).
static VECTORS_MADE: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// Query vectors are made another way from now on: a compiled query that
/// holds one is compiled again when it is next asked for.
pub fn vectors_changed() {
    VECTORS_MADE.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
}

impl Compiled {
    fn stale(&self) -> bool {
        let made = if self.vector.is_some() { VECTORS_MADE.load(std::sync::atomic::Ordering::Relaxed) } else { 0 };
        self.lexicons.iter().map(|l| l.generation()).sum::<u64>().wrapping_add(made) != self.generations
    }

    /// Whether any word is asked of any column: a text of stop words and
    /// punctuation asks nothing.
    pub fn asks_words(&self) -> bool {
        self.best.iter().any(|b| *b > 0.0)
    }

    /// What an index is asked for the words: per word asked, each (column's
    /// place, lexeme item) that finds it. `None` when no word is asked, or
    /// one has nothing that could find it.
    pub fn index_words(&self) -> Option<Vec<Vec<(usize, u64)>>> {
        let mut out = Vec::new();
        for (w, best) in self.best.iter().enumerate() {
            if *best <= 0.0 {
                continue;
            }
            let mut variants: Vec<(usize, u64)> = Vec::new();
            for (place, plan) in self.columns.iter().enumerate() {
                let word = &plan.words[w];
                if word.weight > 0.0 {
                    variants.extend(word.variants.iter().map(|v| (place, v.item)));
                }
            }
            if variants.is_empty() {
                return None;
            }
            out.push(variants);
        }
        (!out.is_empty()).then_some(out)
    }
}

/// Compiles `text` under `options`. The query's vector is made by `embed`
/// when the mode needs one.
pub fn compile(options: &Options, text: &str, embed: &dyn Fn(&str) -> Result<Vec<f32>, String>) -> Result<Compiled, String> {
    let parsed = parse(text);
    let mut lexicons: Vec<Arc<Lexicon>> = Vec::new();
    let mut columns = Vec::with_capacity(options.columns.len());
    let mut weight = 1.0f32;
    for column in &options.columns {
        let mut own: Vec<Arc<Lexicon>> = Vec::with_capacity(column.lexicons.len());
        for id in &column.lexicons {
            // One that is gone (its index dropped, its partition closed) has
            // no lexeme to offer: the words are then asked as typed.
            if let Some(held) = lexicon::by_id(*id) {
                own.push(held);
            }
        }
        let (mut documents, mut length_sum) = (0u64, 0f64);
        for l in &own {
            let (d, mean) = l.totals();
            documents += d;
            length_sum += f64::from(mean) * d as f64;
        }
        let mean_length = if !options.measured { UNMEASURED_LENGTH } else if documents == 0 { 1.0 } else { ((length_sum / documents as f64) as f32).max(1.0) };
        let count_of = |term: &str| own.iter().map(|l| u64::from(l.count(term))).sum::<u64>();
        let mut words = Vec::with_capacity(parsed.words.len());
        for word in &parsed.words {
            let Some(lexeme) = lexeme_of(&word.text, column.simple) else {
                words.push(WordPlan { weight: 0.0, variants: Vec::new() });
                continue;
            };
            let exact = count_of(&lexeme);
            let mut variants: Vec<(String, f32, u64)> = vec![(lexeme.clone(), 1.0, exact)];
            if options.typos && word.phrase.is_none() {
                let lexeme_length = lexeme.chars().count();
                // A word no text has is the likelier misspelling: it is
                // forgiven by its typed length, which stemming may have cut.
                // Whether one has it is a figure of the table as well, and
                // not asked where those are left out: the typed length alone
                // would have `running` find `sun` beside a text with `run`.
                let limit = if exact == 0 && options.measured {
                    lexicon::forgiven(word.text.chars().count()).max(lexicon::forgiven(lexeme_length))
                } else {
                    lexicon::forgiven(lexeme_length)
                };
                for l in &own {
                    for v in l.fuzzy(&lexeme, limit) {
                        let keeps = if v.distance <= 1 { COST_ONE_EDIT } else { COST_TWO_EDITS };
                        variants.push((v.term.to_string(), keeps, u64::from(v.count)));
                    }
                }
            }
            if options.prefix && word.open {
                for l in &own {
                    for v in l.completions(&word.text) {
                        variants.push((v.term.to_string(), COST_PREFIX, u64::from(v.count)));
                    }
                }
            }
            // One entry a lexeme, its best cost and its counts summed over
            // the lexicons.
            variants.sort_by(|a, b| a.0.cmp(&b.0).then(b.1.total_cmp(&a.1)));
            let mut merged: Vec<(String, f32, u64)> = Vec::with_capacity(variants.len());
            for v in variants {
                match merged.last_mut() {
                    Some(last) if last.0 == v.0 => {
                        if (last.1 - v.1).abs() < f32::EPSILON {
                            last.2 += v.2;
                        }
                    }
                    _ => merged.push(v),
                }
            }
            // Most likely first, so a cap keeps the best.
            merged.sort_by(|a, b| b.1.total_cmp(&a.1).then(b.2.cmp(&a.2)));
            merged.truncate(1 + lexicon::MAX_FUZZY + lexicon::MAX_PREFIX);
            let in_texts: u64 = merged.iter().map(|v| v.2).sum::<u64>().min(documents);
            // BM25's weight of a term by how many texts have it.
            let idf = if options.measured {
                (1.0 + (documents.saturating_sub(in_texts) as f32 + 0.5) / (in_texts as f32 + 0.5)).ln().max(0.05)
            } else {
                1.0
            };
            let mut variants: Vec<Variant> = merged.into_iter().map(|(term, keeps, _)| Variant { item: gin_lexeme_item(&term), keeps }).collect();
            variants.sort_by_key(|v| v.item);
            variants.dedup_by_key(|v| v.item);
            words.push(WordPlan { weight: idf, variants });
        }
        let mut excluded: Vec<u64> = parsed.excluded.iter().filter_map(|w| lexeme_of(w, column.simple)).map(|l| gin_lexeme_item(&l)).collect();
        excluded.sort_unstable();
        excluded.dedup();
        let mut plan = ColumnPlan { simple: column.simple, semantic: column.semantic, weight, mean_length, words, excluded, by_item: Vec::new(), sieve: Box::new([0; SIEVE_WORDS]) };
        plan.index();
        columns.push(plan);
        weight *= COLUMN_STEP;
        lexicons.extend(own);
    }
    let best: Vec<f32> = (0..parsed.words.len())
        .map(|w| columns.iter().map(|c| c.words[w].weight * c.weight).fold(0.0f32, f32::max))
        .collect();
    let any_semantic = options.columns.iter().any(|c| c.semantic);
    let mode = match options.mode {
        Mode::Hybrid if !any_semantic => Mode::Keyword,
        Mode::Semantic if !any_semantic => {
            return Err("search: mode 'semantic' needs a column declared semantic".to_string());
        }
        mode => mode,
    };
    // Read before the vector is made: one made the old way is stale.
    let made = VECTORS_MADE.load(std::sync::atomic::Ordering::Relaxed);
    let vector = if mode == Mode::Keyword || text.trim().is_empty() { None } else { Some(embed(text)?) };
    let generations = lexicons.iter().map(|l| l.generation()).sum::<u64>().wrapping_add(if vector.is_some() { made } else { 0 });
    Ok(Compiled { mode, all: options.all, ratio: options.ratio, neighbours: options.neighbours, parsed, columns, best, vector, lexicons, generations })
}

/// One column of a row, as a call hands it over.
#[derive(Clone, Copy, Default)]
pub struct RowColumn<'a> {
    pub text: Option<&'a str>,
    pub terms: Option<Doc<'a>>,
    /// The companion vector, unit length.
    pub vector: Option<&'a [f32]>,
}

struct KeywordScore {
    matched: bool,
    score: f32,
}

/// Whether the words find the row: what [`keyword`] says of it, without
/// the score, and no further into the row than the answer takes.
fn keyword_matches(compiled: &Compiled, row: &[RowColumn<'_>]) -> bool {
    let words = compiled.parsed.words.len();
    if compiled.parsed.reads_text() || words > 64 {
        return keyword(compiled, row).matched;
    }
    for (plan, column) in compiled.columns.iter().zip(row) {
        if let Some(doc) = &column.terms
            && plan.excluded.iter().any(|item| doc.find(*item).is_some())
        {
            return false;
        }
    }
    let asked = compiled.asked().fold(0u64, |bits, w| bits | 1 << w);
    if asked == 0 {
        return false;
    }
    let enough = |found: u64| if compiled.all { found == asked } else { found != 0 };
    let mut found = 0u64;
    for (plan, column) in compiled.columns.iter().zip(row) {
        let Some(doc) = &column.terms else { continue };
        if plan.by_item.is_empty() || doc.terms() == 0 {
            continue;
        }
        if plan.by_item.len() * 8 < doc.terms() {
            for &(item, word, _) in &plan.by_item {
                if found & 1 << word == 0 && doc.find(item).is_some() {
                    found |= 1 << word;
                    if enough(found) {
                        return true;
                    }
                }
            }
        } else {
            for (item, _, _) in doc.entries() {
                let Some(mut at) = plan.variants_of(item) else { continue };
                while at < plan.by_item.len() && plan.by_item[at].0 == item {
                    found |= 1 << plan.by_item[at].1;
                    at += 1;
                }
                if enough(found) {
                    return true;
                }
            }
        }
    }
    enough(found)
}

fn keyword(compiled: &Compiled, row: &[RowColumn<'_>]) -> KeywordScore {
    keyword_needing(compiled, row, compiled.all)
}

/// [`keyword`], with the caller saying whether every word is needed. A
/// search that also compares meanings scores a row's words with one being
/// enough: a row the meaning found is ranked higher for each word it has.
fn keyword_needing(compiled: &Compiled, row: &[RowColumn<'_>], all: bool) -> KeywordScore {
    // A row with an excluded word is out whatever else it has.
    for (plan, column) in compiled.columns.iter().zip(row) {
        if let Some(doc) = &column.terms
            && plan.excluded.iter().any(|item| doc.find(*item).is_some())
        {
            return KeywordScore { matched: false, score: 0.0 };
        }
    }
    let said = |marks: &Marks, finds: &dyn Fn(&ColumnPlan, &str) -> bool| {
        compiled.columns.iter().zip(row).any(|(plan, column)| column.text.is_some_and(|t| has_marked(t, marks, &|word| finds(plan, word))))
    };
    for (word, marks) in &compiled.parsed.excluded_marked {
        if said(marks, &|plan, found| lexeme_of(found, plan.simple) == lexeme_of(word, plan.simple)) {
            return KeywordScore { matched: false, score: 0.0 };
        }
    }
    let words = compiled.parsed.words.len();
    // Per word, the best a column found of it: (value, column, first
    // position). An earlier column wins a tie, as it is read first.
    let mut best: smallvec::SmallVec<[Option<(f32, usize, u16)>; 8]> = smallvec::smallvec![None; words];
    for (c, (plan, column)) in compiled.columns.iter().zip(row).enumerate() {
        let Some(doc) = &column.terms else { continue };
        if plan.by_item.is_empty() || doc.terms() == 0 {
            continue;
        }
        let norm = plan.norm(doc.length);
        let mut take = |word: u16, keeps: f32, count: u8, first: u16| {
            let value = plan.value(word, keeps, count, norm);
            let slot = &mut best[word as usize];
            if slot.is_none_or(|(v, _, _)| value > v) {
                *slot = Some((value, c, first));
            }
        };
        if plan.by_item.len() * 8 < doc.terms() {
            // A long text and few variants: each is looked up.
            for &(item, word, keeps) in &plan.by_item {
                if let Some((count, first)) = doc.find(item) {
                    take(word, keeps, count, first);
                }
            }
        } else {
            for (item, count, first) in doc.entries() {
                let Some(mut at) = plan.variants_of(item) else { continue };
                while at < plan.by_item.len() && plan.by_item[at].0 == item {
                    take(plan.by_item[at].1, plan.by_item[at].2, count, first);
                    at += 1;
                }
            }
        }
    }
    // `c++` is not found by a `c`: a word typed with marks, or one of its
    // variants, has them in the text.
    for (word, marks) in &compiled.parsed.marked {
        let finds = |plan: &ColumnPlan, found: &str| {
            lexeme_of(found, plan.simple)
                .is_some_and(|l| plan.words[*word].variants.binary_search_by_key(&gin_lexeme_item(&l), |v| v.item).is_ok())
        };
        if best[*word].is_some() && !said(marks, &finds) {
            best[*word] = None;
        }
    }
    let Some(score) = compiled.finish_needing(&best, all) else {
        return KeywordScore { matched: false, score: 0.0 };
    };
    // Phrases are read in the text itself: positions past the first are
    // not kept.
    for phrase in &compiled.parsed.phrases {
        let anywhere = compiled.columns.iter().zip(row).any(|(plan, column)| column.text.is_some_and(|t| has_phrase(t, phrase, plan.simple)));
        if !anywhere {
            return KeywordScore { matched: false, score: 0.0 };
        }
    }
    KeywordScore { matched: true, score }
}

impl ColumnPlan {
    /// What a text of `length` lexemes adds under each count: longer than
    /// the column's mean, more.
    #[inline]
    pub(crate) fn norm(&self, length: u32) -> f32 {
        let length = length.max(1) as f32 / self.mean_length;
        K1 * (1.0 - B + B * length)
    }

    /// What the query's word `word` is worth found `count` times here, by a
    /// variant keeping `keeps` of it, in a text of [`norm`](Self::norm).
    #[inline]
    pub(crate) fn value(&self, word: u16, keeps: f32, count: u8, norm: f32) -> f32 {
        self.scaled(self.scale(word, keeps), count, norm)
    }

    /// The part of [`value`](Self::value) that is the same for every text.
    #[inline]
    pub(crate) fn scale(&self, word: u16, keeps: f32) -> f32 {
        self.words[word as usize].weight * self.weight * keeps
    }

    /// [`value`](Self::value) from its [`scale`](Self::scale).
    #[inline]
    pub(crate) fn scaled(&self, scale: f32, count: u8, norm: f32) -> f32 {
        let tf = f32::from(count);
        scale * (tf / (tf + norm))
    }

    /// Every variant of every word, sorted by item: (item, the word's
    /// place, what the variant keeps).
    pub(crate) fn by_item(&self) -> &[(u64, u16, f32)] {
        &self.by_item
    }
}

impl Compiled {
    /// The places of the words a row is asked for.
    pub(crate) fn asked(&self) -> impl Iterator<Item = usize> + '_ {
        self.best.iter().enumerate().filter(|(_, best)| **best > 0.0).map(|(w, _)| w)
    }

    /// What a perfect row's words sum to.
    pub(crate) fn ideal(&self) -> f32 {
        let mut ideal = 0.0f32;
        for best in &self.best {
            if *best > 0.0 {
                ideal += *best;
            }
        }
        ideal
    }

    /// The score of a row by its words: per word of the query, the best a
    /// column found of it (value, column, first position). `None` for a row
    /// the words do not find. Phrases and excluded words are the caller's.
    pub(crate) fn finish(&self, best: &[Option<(f32, usize, u16)>]) -> Option<f32> {
        self.finish_needing(best, self.all)
    }

    /// [`finish`](Self::finish), with every word needed or one enough as
    /// `all` says.
    pub(crate) fn finish_needing(&self, best: &[Option<(f32, usize, u16)>], all: bool) -> Option<f32> {
        let (mut asked, mut found, mut sum, mut ideal) = (0usize, 0usize, 0.0f32, 0.0f32);
        // The first position of each found word in the column that found it
        // best, for the closeness of the words.
        let mut firsts: smallvec::SmallVec<[(usize, u16); 8]> = smallvec::SmallVec::new();
        for w in 0..best.len().min(self.best.len()) {
            if self.best[w] <= 0.0 {
                continue;
            }
            asked += 1;
            ideal += self.best[w];
            if let Some((value, c, first)) = best[w] {
                found += 1;
                sum += value;
                firsts.push((c, first));
            }
        }
        let matched = if asked == 0 {
            false
        } else if all {
            found == asked
        } else {
            found > 0
        };
        if !matched || ideal <= 0.0 {
            return None;
        }
        let mut score = (sum / ideal * 1.55).min(1.0);
        if firsts.len() > 1 {
            let column = firsts[0].0;
            if firsts.iter().all(|(c, _)| *c == column) {
                let low = firsts.iter().map(|f| f.1).min().unwrap_or(0);
                let high = firsts.iter().map(|f| f.1).max().unwrap_or(0);
                let closeness = firsts.len() as f32 / (f32::from(high - low) + 1.0);
                score *= 0.85 + 0.15 * closeness.min(1.0);
            } else {
                score *= 0.85;
            }
        }
        Some(score)
    }
}

/// Whether `text` has a word with `marks` that `finds` takes, given it in
/// lower case.
fn has_marked(text: &str, marks: &Marks, finds: &dyn Fn(&str) -> bool) -> bool {
    // Most texts have no such mark at all.
    let held = if marks.after.is_empty() { text.contains('.') } else { text.contains(marks.after.as_str()) };
    held && word_spans(text).into_iter().any(|(a, b)| marks.around(text, a, b) && finds(&text[a..b].to_lowercase()))
}

/// Whether `text` has the words of `phrase` side by side, compared as the
/// column's configuration compares them.
fn has_phrase(text: &str, phrase: &[String], simple: bool) -> bool {
    let key = |w: &str| -> String {
        let lower = w.to_lowercase();
        if simple { lower } else { text_search::stem(&lower) }
    };
    let wanted: Vec<String> = phrase.iter().map(|w| key(w)).collect();
    let Some(lead) = wanted.first().and_then(|w| w.bytes().next()) else { return false };
    let spans = word_spans(text);
    if spans.len() < wanted.len() {
        return false;
    }
    // A word is brought to its key only where a phrase could start: a key
    // keeps its word's first letter, so most of a long text is passed over
    // by one byte. A word that does not start in ASCII is always looked at.
    let bytes = text.as_bytes();
    (0..=spans.len() - wanted.len()).any(|at| {
        let first = bytes[spans[at].0];
        (!first.is_ascii() || !lead.is_ascii() || first.to_ascii_lowercase() == lead)
            && wanted.iter().enumerate().all(|(k, want)| key(&text[spans[at + k].0..spans[at + k].1]) == *want)
    })
}

/// The row's best similarity to the query over its semantic columns, as a
/// score between 0 and 1; `None` when no column has a vector yet.
fn semantic(compiled: &Compiled, row: &[RowColumn<'_>]) -> Option<f32> {
    let query = compiled.vector.as_deref()?;
    let mut best: Option<f32> = None;
    for column in row {
        let Some(vector) = column.vector else { continue };
        if vector.len() != query.len() {
            continue;
        }
        let similarity: f32 = vector.iter().zip(query).map(|(a, b)| a * b).sum();
        if best.is_none_or(|b| similarity > b) {
            best = Some(similarity);
        }
    }
    best.map(|s| ((s - SIMILARITY_FLOOR) / (SIMILARITY_CEILING - SIMILARITY_FLOOR)).clamp(0.0, 1.0))
}

/// Whether the row is one the search finds.
///
/// By its words, in keyword mode. A mode that compares meanings also finds
/// a row whose vector is nearer the query's than [`SIMILARITY_FLOOR`]: the
/// rows whose meaning scores above nothing. An index proposes the
/// [`Compiled::neighbours`] nearest of those, as a nearest-neighbour query's
/// index does.
pub fn matches(compiled: &Compiled, row: &[RowColumn<'_>]) -> bool {
    match compiled.mode {
        Mode::Keyword => keyword_matches(compiled, row),
        Mode::Semantic => semantic(compiled, row).is_some_and(|s| s > 0.0),
        Mode::Hybrid => semantic(compiled, row).is_some_and(|s| s > 0.0) || keyword(compiled, row).matched,
    }
}

/// The row's score, between 0 and 1.
pub fn score(compiled: &Compiled, row: &[RowColumn<'_>]) -> f32 {
    match compiled.mode {
        Mode::Keyword => keyword(compiled, row).score,
        Mode::Semantic => semantic(compiled, row).unwrap_or(0.0),
        Mode::Hybrid => {
            let words = keyword_needing(compiled, row, false).score;
            let meaning = semantic(compiled, row).unwrap_or(0.0);
            // A text of stop words asks no word: the meaning is the score.
            if !compiled.asks_words() { meaning } else { (1.0 - compiled.ratio) * words + compiled.ratio * meaning }
        }
    }
}

/// `text` with each word the search found wrapped in `start` and `stop`.
/// `column` is the column's place in the call.
pub fn highlight(compiled: &Compiled, column: usize, text: &str, start: &str, stop: &str) -> String {
    let spans = found_spans(compiled, column, text);
    let mut out = String::with_capacity(text.len() + spans.len() * (start.len() + stop.len()));
    let mut copied = 0;
    for (a, b) in spans {
        out.push_str(&text[copied..a]);
        out.push_str(start);
        out.push_str(&text[a..b]);
        out.push_str(stop);
        copied = b;
    }
    out.push_str(&text[copied..]);
    out
}

/// The byte ranges of the words of `text` the search found.
fn found_spans(compiled: &Compiled, column: usize, text: &str) -> Vec<(usize, usize)> {
    let Some(plan) = compiled.columns.get(column) else { return Vec::new() };
    let mut items: Vec<u64> = plan.words.iter().filter(|w| w.weight > 0.0).flat_map(|w| w.variants.iter().map(|v| v.item)).collect();
    items.sort_unstable();
    items.dedup();
    if items.is_empty() {
        return Vec::new();
    }
    word_spans(text)
        .into_iter()
        .filter(|&(a, b)| {
            let Some(lexeme) = lexeme_of(&text[a..b].to_lowercase(), plan.simple) else { return false };
            let item = gin_lexeme_item(&lexeme);
            // Not the `c` beside a `c++` that was asked for.
            items.binary_search(&item).is_ok()
                && (compiled.parsed.marked.is_empty()
                    || plan.words.iter().enumerate().any(|(w, word)| {
                        word.weight > 0.0
                            && word.variants.binary_search_by_key(&item, |v| v.item).is_ok()
                            && compiled.parsed.marked.iter().filter(|(at, _)| *at == w).all(|(_, marks)| marks.around(text, a, b))
                    }))
        })
        .collect()
}

/// About `words` words of `text` around where the search found the most,
/// the found words wrapped, with `…` where text was cut.
pub fn snippet(compiled: &Compiled, column: usize, text: &str, words: usize, start: &str, stop: &str) -> String {
    let all = word_spans(text);
    let words = words.max(1);
    if all.len() <= words {
        return highlight(compiled, column, text, start, stop);
    }
    let found = found_spans(compiled, column, text);
    let is_found: Vec<bool> = all.iter().map(|span| found.binary_search(span).is_ok()).collect();
    // The window of `words` words holding the most found words; the first
    // such, so a text with none is cut from its start.
    let mut count: usize = is_found[..words].iter().filter(|f| **f).count();
    let (mut best, mut best_at) = (count, 0usize);
    for at in 1..=all.len() - words {
        count = count - usize::from(is_found[at - 1]) + usize::from(is_found[at + words - 1]);
        if count > best {
            (best, best_at) = (count, at);
        }
    }
    // Centred on its found words when the window has room on both sides.
    let from = all[best_at].0;
    let to = all[best_at + words - 1].1;
    let mut out = String::new();
    if best_at > 0 {
        out.push('…');
    }
    let mut copied = from;
    for &(a, b) in found.iter().filter(|(a, b)| *a >= from && *b <= to) {
        out.push_str(&text[copied..a]);
        out.push_str(start);
        out.push_str(&text[a..b]);
        out.push_str(stop);
        copied = b;
    }
    out.push_str(&text[copied..to]);
    if best_at + words < all.len() {
        out.push('…');
    }
    out
}

// ---------------------------------------------------------------------------
// The compiled query a statement's rows share
// ---------------------------------------------------------------------------

type Key = (String, String);

fn cache() -> &'static parking_lot::Mutex<Vec<(Key, Arc<Compiled>)>> {
    static CACHE: std::sync::OnceLock<parking_lot::Mutex<Vec<(Key, Arc<Compiled>)>>> = std::sync::OnceLock::new();
    CACHE.get_or_init(|| parking_lot::Mutex::new(Vec::new()))
}

/// Compiled queries kept: a statement's rows and its repeats (the next
/// page, the same box typed into again) share one.
const CACHED: usize = 256;

thread_local! {
    static LAST: std::cell::RefCell<Option<(Key, Arc<Compiled>)>> = const { std::cell::RefCell::new(None) };
}

/// The compiled form of a call's options and text, made once and shared
/// until a lexicon it read has a new lexeme.
pub fn compiled(options: &str, text: &str, embed: &dyn Fn(&str) -> Result<Vec<f32>, String>) -> Result<Arc<Compiled>, String> {
    let hit = LAST.with(|last| {
        last.borrow().as_ref().filter(|((o, t), c)| o == options && t == text && !c.stale()).map(|(_, c)| c.clone())
    });
    if let Some(hit) = hit {
        return Ok(hit);
    }
    let key: Key = (options.to_string(), text.to_string());
    let shared = {
        let mut all = cache().lock();
        match all.iter().position(|(k, _)| *k == key) {
            Some(at) if !all[at].1.stale() => {
                // Most recent last.
                let entry = all.remove(at);
                let hit = entry.1.clone();
                all.push(entry);
                Some(hit)
            }
            Some(at) => {
                all.remove(at);
                None
            }
            None => None,
        }
    };
    let compiled = match shared {
        Some(hit) => hit,
        None => {
            let decoded = Options::decode(options).ok_or("search: malformed options")?;
            let made = Arc::new(compile(&decoded, text, embed)?);
            let mut all = cache().lock();
            if all.len() >= CACHED {
                all.remove(0);
            }
            all.push((key.clone(), made.clone()));
            made
        }
    };
    LAST.with(|last| *last.borrow_mut() = Some((key, compiled.clone())));
    Ok(compiled)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn no_model(_: &str) -> Result<Vec<f32>, String> {
        Err("no model in this test".to_string())
    }

    /// A lexicon and the companion values of `texts`.
    fn indexed(texts: &[&str], simple: bool) -> (Arc<Lexicon>, Vec<Vec<u8>>) {
        let lexicon = Lexicon::in_memory(simple);
        let mut docs = Vec::new();
        for text in texts {
            let lexemes = text_search::lexemes(super::super::doc::configuration(simple), text);
            let pairs: Vec<(&str, u64)> = lexemes.iter().map(|l| (l.text.as_str(), gin_lexeme_item(&l.text))).collect();
            lexicon.observe(&pairs, lexemes.iter().map(|l| l.positions.len()).sum());
            docs.push(super::super::doc::encode_lexemes(&lexemes));
        }
        (lexicon, docs)
    }

    fn options(lexicons: &[&Arc<Lexicon>]) -> Options {
        Options {
            mode: Mode::Keyword,
            all: true,
            typos: true,
            prefix: true,
            ratio: 0.5,
            neighbours: 100,
            measured: true,
            columns: lexicons.iter().map(|l| ColumnOptions { simple: false, semantic: false, unread: false, lexicons: vec![l.id()] }).collect(),
        }
    }

    const MOVIES: &[&str] = &[
        "The Dark Knight",
        "The Dark Knight Rises",
        "A Knight's Tale",
        "Dark City",
        "Night at the Museum",
        "The Darkest Hour",
        "Knives Out",
        "Batman Begins",
    ];

    fn ranked(query: &str, all: bool) -> Vec<&'static str> {
        let (lexicon, docs) = indexed(MOVIES, false);
        let mut o = options(&[&lexicon]);
        o.all = all;
        let compiled = compile(&o, query, &no_model).unwrap();
        let mut out: Vec<(f32, &str)> = Vec::new();
        for (text, doc) in MOVIES.iter().zip(&docs) {
            let row = [RowColumn { text: Some(text), terms: Doc::read(doc), vector: None }];
            if matches(&compiled, &row) {
                out.push((score(&compiled, &row), text));
            }
        }
        out.sort_by(|a, b| b.0.total_cmp(&a.0).then(a.1.cmp(b.1)));
        out.into_iter().map(|(_, t)| t).collect()
    }

    #[test]
    fn the_text_is_read_into_words_phrases_and_exclusions() {
        let p = parse("dark \"the knight\" -batman kni");
        assert_eq!(p.words.iter().map(|w| (w.text.as_str(), w.open, w.phrase)).collect::<Vec<_>>(), vec![
            ("dark", false, None),
            ("the", false, Some(0)),
            ("knight", false, Some(0)),
            ("kni", true, None),
        ]);
        assert_eq!(p.excluded, vec!["batman"]);
        assert_eq!(p.phrases, vec![vec!["the".to_string(), "knight".to_string()]]);
        // A space after the last word finishes it; a hyphen inside a word
        // is no exclusion.
        assert!(!parse("dark kni ").words[1].open);
        let p = parse("spider-man");
        assert_eq!(p.words.len(), 2);
        assert!(p.excluded.is_empty());
        assert!(parse("  ").words.is_empty());
    }

    #[test]
    fn words_find_their_rows_exact_first() {
        assert_eq!(ranked("dark knight", true), vec!["The Dark Knight", "The Dark Knight Rises"]);
        // One word is enough: the rows with both first.
        let any = ranked("dark knight", false);
        assert_eq!(&any[..2], &["The Dark Knight", "The Dark Knight Rises"]);
        assert!(any.contains(&"Dark City") && any.contains(&"A Knight's Tale"));
    }

    #[test]
    fn a_misspelling_and_an_unfinished_word_still_find() {
        assert_eq!(ranked("dark knigth", true), vec!["The Dark Knight", "The Dark Knight Rises"]);
        assert_eq!(ranked("batmn", true), vec!["Batman Begins"]);
        assert_eq!(ranked("dark kni", true), vec!["The Dark Knight", "The Dark Knight Rises"]);
        // A finished word is not completed.
        assert!(ranked("dark kni ", true).is_empty());
        // A word of four letters is forgiven nothing.
        assert!(ranked("dqrk", true).is_empty());
    }

    #[test]
    fn exclusions_and_phrases_narrow() {
        assert_eq!(ranked("dark -knight", true), vec!["Dark City"]);
        assert_eq!(ranked("\"knight rises\"", true), vec!["The Dark Knight Rises"]);
        assert!(ranked("\"rises knight\"", true).is_empty());
    }

    #[test]
    fn a_words_own_punctuation_is_part_of_it() {
        let marks = |dot: bool, after: &str| Marks { dot, after: after.to_string() };
        assert_eq!(parse("notepad++ c# .net").marked, vec![(0, marks(false, "++")), (1, marks(false, "#")), (2, marks(true, ""))]);
        for text in ["a+b", "asp.net", "wait ...what", "end.", "#123", "c ++", "3.5"] {
            assert!(parse(text).marked.is_empty(), "{text}");
        }
        assert_eq!(parse("editor -notepad++").excluded_marked, vec![("notepad".to_string(), marks(false, "++"))]);

        const TOOLS: &[&str] = &["Notepad++ 8.6", "Notepad for Windows", "Learn C++ in a week", "Learn C# in a week", "Vitamin C", "ASP.NET and .NET", "A net for fish"];
        let found = |query: &str| {
            let (lexicon, docs) = indexed(TOOLS, false);
            let compiled = compile(&options(&[&lexicon]), query, &no_model).unwrap();
            let mut out = Vec::new();
            for (text, doc) in TOOLS.iter().zip(&docs) {
                let row = [RowColumn { text: Some(text), terms: Doc::read(doc), vector: None }];
                assert_eq!(matches(&compiled, &row), score(&compiled, &row) > 0.0, "{query}: {text}");
                if matches(&compiled, &row) {
                    out.push(*text);
                }
            }
            out
        };
        assert_eq!(found("notepad++"), ["Notepad++ 8.6"]);
        assert_eq!(found("notepda++"), ["Notepad++ 8.6"], "a misspelling is forgiven");
        assert_eq!(found("notepad "), ["Notepad++ 8.6", "Notepad for Windows"], "without them, either");
        assert_eq!(found("c++"), ["Learn C++ in a week"]);
        assert_eq!(found("c#"), ["Learn C# in a week"]);
        assert_eq!(found("learn -c++"), ["Learn C# in a week"]);
        assert_eq!(found(".net "), ["ASP.NET and .NET"]);
        assert_eq!(found("\"learn c++\""), ["Learn C++ in a week"]);

        let (lexicon, _) = indexed(TOOLS, false);
        let compiled = compile(&options(&[&lexicon]), "c++", &no_model).unwrap();
        assert_eq!(highlight(&compiled, 0, "C or C++", "<", ">"), "C or <C>++");
    }

    #[test]
    fn a_text_of_stop_words_finds_nothing() {
        assert!(ranked("the at a", true).is_empty());
        assert!(ranked("", true).is_empty());
    }

    #[test]
    fn an_earlier_column_weighs_more() {
        let (titles, title_docs) = indexed(&["knight", "castle"], false);
        let (bodies, body_docs) = indexed(&["castle", "knight"], false);
        let compiled = compile(&options(&[&titles, &bodies]), "knight", &no_model).unwrap();
        let row = |i: usize| [RowColumn { text: None, terms: Doc::read(&title_docs[i]), vector: None }, RowColumn { text: None, terms: Doc::read(&body_docs[i]), vector: None }];
        assert!(matches(&compiled, &row(0)) && matches(&compiled, &row(1)));
        assert!(score(&compiled, &row(0)) > score(&compiled, &row(1)));
    }

    #[test]
    fn found_words_are_wrapped() {
        let (lexicon, _) = indexed(MOVIES, false);
        let compiled = compile(&options(&[&lexicon]), "dark knigth", &no_model).unwrap();
        assert_eq!(highlight(&compiled, 0, "The Dark Knight rises, darkly.", "<em>", "</em>"), "The <em>Dark</em> <em>Knight</em> rises, <em>darkly</em>.", "a word of the same stem is the word");
        let long = "one two three four five six the dark knight seven eight nine ten eleven twelve";
        assert_eq!(snippet(&compiled, 0, long, 4, "[", "]"), "…six the [dark] [knight]…");
        assert_eq!(snippet(&compiled, 0, "dark", 4, "[", "]"), "[dark]");
    }

    #[test]
    fn options_are_one_literal() {
        let o = Options {
            mode: Mode::Hybrid,
            all: false,
            typos: true,
            prefix: false,
            ratio: 0.25,
            neighbours: 300,
            measured: true,
            columns: vec![
                ColumnOptions { simple: false, semantic: true, unread: false, lexicons: vec![12, 13] },
                ColumnOptions { simple: true, semantic: false, unread: true, lexicons: vec![] },
            ],
        };
        assert_eq!(o.encode(), "h|0|1|0|0.25|300|e:s:12,13|s:v:");
        assert_eq!(Options::decode(&o.encode()), Some(o.clone()));
        let o = Options { measured: false, ..o };
        assert_eq!(o.encode(), "H|0|1|0|0.25|300|e:s:12,13|s:v:");
        assert_eq!(Options::decode(&o.encode()), Some(o));
        assert_eq!(Options::decode("x|1"), None);
    }

    /// Unmeasured, a text scores the same whatever the other texts are.
    #[test]
    fn a_score_can_leave_the_other_texts_out() {
        let scored = |others: &[&str], measured: bool| {
            let mut texts = vec!["the dark knight"];
            texts.extend(others);
            let (lexicon, docs) = indexed(&texts, false);
            let mut o = options(&[&lexicon]);
            o.all = false;
            o.measured = measured;
            let compiled = compile(&o, "dark castle", &no_model).unwrap();
            score(&compiled, &[RowColumn { text: Some(texts[0]), terms: Doc::read(&docs[0]), vector: None }])
        };
        let others = ["dark", "dark and dark", "a dark night in a rather longer text than the others are"];
        assert_eq!(scored(&[], false), scored(&others, false));
        assert_ne!(scored(&[], true), scored(&others, true));
    }

    /// Unmeasured, a word whose stem is short finds no other short word,
    /// and what it finds does not tell whether some text has it.
    #[test]
    fn an_unmeasured_word_finds_no_more_than_a_measured_one() {
        let found = |texts: &[&str], query: &str, measured: bool| {
            let (lexicon, docs) = indexed(texts, false);
            let mut o = options(&[&lexicon]);
            o.measured = measured;
            let compiled = compile(&o, query, &no_model).unwrap();
            docs.iter().map(|doc| matches(&compiled, &[RowColumn { text: None, terms: Doc::read(doc), vector: None }])).collect::<Vec<_>>()
        };
        let texts = ["the sun and a gun", "running in the park", "a forgotten password"];
        for measured in [true, false] {
            assert_eq!(found(&texts, "running", measured), [false, true, false], "{measured}");
            assert_eq!(found(&texts, "pasword", measured), [false, false, true], "{measured}");
        }
        assert_eq!(found(&texts[..1], "running", true), [true], "the likelier misspelling");
        assert_eq!(found(&texts[..1], "running", false), [false]);
    }

    #[test]
    fn meanings_mix_into_the_score() {
        let (lexicon, docs) = indexed(&["castle walls", "dark knight"], false);
        let mut o = options(&[&lexicon]);
        o.mode = Mode::Hybrid;
        o.columns[0].semantic = true;
        let embed = |_: &str| -> Result<Vec<f32>, String> { Ok(vec![1.0, 0.0]) };
        let compiled = compile(&o, "knight", &embed).unwrap();
        let near = [0.95f32, 0.3122499];
        let far = [0.6f32, 0.8];
        // No word of it, but near in meaning: found, and scored by meaning.
        let row = [RowColumn { text: None, terms: Doc::read(&docs[0]), vector: Some(&near) }];
        assert!(matches(&compiled, &row));
        assert!((score(&compiled, &row) - 0.5).abs() < 0.01);
        // The word and a far meaning.
        let row = [RowColumn { text: None, terms: Doc::read(&docs[1]), vector: Some(&far) }];
        let words_only = score(&compiled, &row);
        assert!(words_only > 0.2 && words_only < 0.5);
        // No vector yet: found by its word alone.
        let row = [RowColumn { text: None, terms: Doc::read(&docs[1]), vector: None }];
        assert!(matches(&compiled, &row));
    }
}
