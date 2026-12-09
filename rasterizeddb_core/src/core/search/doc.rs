//! What a `search_text` column's hidden companion holds for a row: the
//! text's lexemes, reduced to what matching and scoring a row need, so
//! neither tokenises or stems the text again.
//!
//! ```text
//! [version u8] [length u32] [terms u32] terms × ([item u64] [count u8] [first u16])
//! ```
//!
//! `length` is how many lexemes the text has (stop words left out, repeats
//! counted). Each distinct lexeme is its inverted-index item
//! (`jsonb::gin_lexeme_item`, the hash the full-text index keys it by), how
//! often it occurs (at most 255) and the position of its first occurrence
//! (at most 65535, one-based among the text's words). Entries are sorted by
//! item, so a term is found by bisection. Little-endian throughout.

use crate::core::jsonb;
use crate::core::text_search;

pub const VERSION: u8 = 1;
const HEADER: usize = 1 + 4 + 4;
const ENTRY: usize = 8 + 1 + 2;

/// The companion value of `text` under the `simple` or `english`
/// configuration.
pub fn encode(simple: bool, text: &str) -> Vec<u8> {
    let lexemes = text_search::lexemes(configuration(simple), text);
    encode_lexemes(&lexemes)
}

pub fn configuration(simple: bool) -> &'static str {
    if simple { "simple" } else { "english" }
}

/// [`encode`] of lexemes already made.
pub fn encode_lexemes(lexemes: &[text_search::Lexeme]) -> Vec<u8> {
    let (length, entries) = entries_of(lexemes);
    let mut out = Vec::with_capacity(HEADER + entries.len() * ENTRY);
    out.push(VERSION);
    out.extend_from_slice(&length.to_le_bytes());
    out.extend_from_slice(&(entries.len() as u32).to_le_bytes());
    for (item, count, first) in entries {
        out.extend_from_slice(&item.to_le_bytes());
        out.push(count);
        out.extend_from_slice(&first.to_le_bytes());
    }
    out
}

/// What a companion value holds of `lexemes`: the text's length, and each
/// distinct lexeme (item, how often, where first), sorted by item. Also
/// what the column's index ranks rows by (`ranks`).
pub fn entries_of(lexemes: &[text_search::Lexeme]) -> (u32, Vec<(u64, u8, u16)>) {
    let mut entries: Vec<(u64, u8, u16)> = lexemes
        .iter()
        .map(|l| {
            let count = l.positions.len().min(255) as u8;
            let first = l.positions.first().copied().unwrap_or(0).min(u32::from(u16::MAX)) as u16;
            (jsonb::gin_lexeme_item(&l.text), count, first)
        })
        .collect();
    entries.sort_unstable_by_key(|e| e.0);
    // Two lexemes of one item (a hash collision) are one entry: their counts
    // added, the earlier position kept.
    entries.dedup_by(|next, kept| {
        if next.0 == kept.0 {
            kept.1 = kept.1.saturating_add(next.1);
            kept.2 = kept.2.min(next.2);
            true
        } else {
            false
        }
    });
    let length: usize = lexemes.iter().map(|l| l.positions.len()).sum();
    (length.min(u32::MAX as usize) as u32, entries)
}

/// A companion value, read in place.
#[derive(Clone, Copy)]
pub struct Doc<'a> {
    /// Lexemes in the text.
    pub length: u32,
    entries: &'a [u8],
}

impl<'a> Doc<'a> {
    /// `None` for bytes that are not a companion value of this version.
    pub fn read(bytes: &'a [u8]) -> Option<Doc<'a>> {
        if bytes.len() < HEADER || bytes[0] != VERSION {
            return None;
        }
        let length = u32::from_le_bytes(bytes[1..5].try_into().ok()?);
        let terms = u32::from_le_bytes(bytes[5..9].try_into().ok()?) as usize;
        let entries = bytes.get(HEADER..HEADER + terms.checked_mul(ENTRY)?)?;
        Some(Doc { length, entries })
    }

    pub fn terms(&self) -> usize {
        self.entries.len() / ENTRY
    }

    fn item_at(&self, i: usize) -> u64 {
        u64::from_le_bytes(self.entries[i * ENTRY..i * ENTRY + 8].try_into().unwrap())
    }

    /// Every lexeme of the text, in item order: (item, how often, where
    /// first).
    pub fn entries(&self) -> impl Iterator<Item = (u64, u8, u16)> + '_ {
        self.entries.chunks_exact(ENTRY).map(|e| (u64::from_le_bytes(e[..8].try_into().unwrap()), e[8], u16::from_le_bytes([e[9], e[10]])))
    }

    /// How often the lexeme `item` occurs and where it first does.
    pub fn find(&self, item: u64) -> Option<(u8, u16)> {
        let (mut low, mut high) = (0usize, self.terms());
        while low < high {
            let middle = (low + high) / 2;
            match self.item_at(middle).cmp(&item) {
                std::cmp::Ordering::Less => low = middle + 1,
                std::cmp::Ordering::Greater => high = middle,
                std::cmp::Ordering::Equal => {
                    let at = middle * ENTRY + 8;
                    return Some((self.entries[at], u16::from_le_bytes([self.entries[at + 1], self.entries[at + 2]])));
                }
            }
        }
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_text_is_its_lexemes_counts_and_first_positions() {
        let bytes = encode(false, "The dark knight rises; the Dark Knight returned to a dark city");
        let doc = Doc::read(&bytes).unwrap();
        // the/to/a are stop words: dark×3, knight×2, rise, return, citi.
        assert_eq!(doc.length, 8);
        assert_eq!(doc.terms(), 5);
        assert_eq!(doc.find(jsonb::gin_lexeme_item("dark")), Some((3, 2)));
        assert_eq!(doc.find(jsonb::gin_lexeme_item("knight")), Some((2, 3)));
        assert_eq!(doc.find(jsonb::gin_lexeme_item("citi")), Some((1, 12)));
        assert_eq!(doc.find(jsonb::gin_lexeme_item("the")), None);
        // `simple` keeps every word as written, lowercased.
        let simple = encode(true, "The Dark");
        let doc = Doc::read(&simple).unwrap();
        assert_eq!(doc.find(jsonb::gin_lexeme_item("the")), Some((1, 1)));
    }

    #[test]
    fn other_bytes_are_not_a_document() {
        assert!(Doc::read(&[]).is_none());
        assert!(Doc::read(&[9, 0, 0, 0, 0, 0, 0, 0, 0]).is_none());
        // A term count the bytes do not hold.
        assert!(Doc::read(&[VERSION, 0, 0, 0, 0, 5, 0, 0, 0]).is_none());
        let empty = encode(false, "");
        assert_eq!(Doc::read(&empty).unwrap().terms(), 0);
    }
}
