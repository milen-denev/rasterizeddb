//! The embedding model's tokenizer: byte-level BPE over a regex split, read
//! from the model's own `tokenizer.json`.
//!
//! Text is cut into pieces by [`SPLIT`] (a word with its leading space, a run
//! of up to three digits, punctuation, whitespace), each piece's bytes are
//! written in the byte-level alphabet, and a piece that is not a token whole
//! is built up from its characters by the file's merges, lowest rank first.
//! The ids are framed by the model's start and end tokens.
//!
//! The file's pattern ends `\s+(?!\S)|\s+`. The `regex` crate has no
//! lookahead, so [`SPLIT`] ends in `\s+` alone and [`Bpe::pieces`] gives
//! back the last character of a whitespace run that a non-space follows,
//! which is what the lookahead does.

use std::collections::HashMap;

use regex::Regex;

/// The model's split pattern, without its lookahead alternative.
const SPLIT: &str = concat!(
    r"[^\r\n\p{L}\p{N}]?[\p{Lu}\p{Lt}\p{Lm}\p{Lo}\p{M}]*[\p{Ll}\p{Lm}\p{Lo}\p{M}]+(?i:'s|'t|'re|'ve|'m|'ll|'d)?",
    r"|[^\r\n\p{L}\p{N}]?[\p{Lu}\p{Lt}\p{Lm}\p{Lo}\p{M}]+[\p{Ll}\p{Lm}\p{Lo}\p{M}]*(?i:'s|'t|'re|'ve|'m|'ll|'d)?",
    r"|\p{N}{1,3}",
    r"| ?[^\s\p{L}\p{N}]+[\r\n/]*",
    r"|\s*[\r\n]+",
    r"|\s+",
);

/// The pattern the file must carry for [`SPLIT`] to be its equal: a model
/// whose tokenizer splits otherwise is not this one.
const FILE_PATTERN_TAIL: &str = r"|\s*[\r\n]+|\s+(?!\S)|\s+";

const START_TOKEN: &str = "<|startoftext|>";
const END_TOKEN: &str = "<|return|>";

/// A piece longer than this many bytes is cut before merging: the merge loop
/// is quadratic in a piece's length, and no word is this long.
const MAX_PIECE_BYTES: usize = 512;

pub struct Bpe {
    split: Regex,
    /// The byte-level alphabet: the character each byte is written as.
    byte_chars: [char; 256],
    vocab: Vocab,
    /// (left id, right id) → (rank, merged id).
    merges: HashMap<(u32, u32), (u32, u32), ahash::RandomState>,
    /// The id of each byte's one-character token, `u32::MAX` when it has none.
    byte_ids: [u32; 256],
    pub start: u32,
    pub end: u32,
}

/// The tokens and their ids. 180,000 of them, so each is its bytes in one
/// string and two integers, and the file's map is read straight into that:
/// a map of owned strings took four times the memory and as much again
/// while it was being built.
#[derive(Default)]
struct Vocab {
    text: String,
    /// Where each token begins in `text`, in the file's order, and where the
    /// last ends.
    starts: Vec<u32>,
    ids: Vec<u32>,
    /// Places in `starts`, found by the token's hash.
    table: hashbrown::HashTable<u32>,
}

fn token_hash(token: &str) -> u64 {
    // Fixed keys: the table is rebuilt at every load and never shown.
    static STATE: std::sync::OnceLock<ahash::RandomState> = std::sync::OnceLock::new();
    STATE.get_or_init(|| ahash::RandomState::with_seeds(0x9E37_79B9, 0x7F4A_7C15, 0xF39C_C060, 0x5CED_C834)).hash_one(token)
}

impl Vocab {
    fn at(&self, place: u32) -> &str {
        &self.text[self.starts[place as usize] as usize..self.starts[place as usize + 1] as usize]
    }

    fn get(&self, token: &str) -> Option<u32> {
        self.table.find(token_hash(token), |&place| self.at(place) == token).map(|&place| self.ids[place as usize])
    }

    fn insert(&mut self, token: &str, id: u32) {
        if self.starts.is_empty() {
            self.starts.push(0);
        }
        if self.get(token).is_some() {
            return;
        }
        let Ok(end) = u32::try_from(self.text.len() + token.len()) else { return };
        let place = self.ids.len() as u32;
        self.text.push_str(token);
        self.starts.push(end);
        self.ids.push(id);
        let (text, starts) = (&self.text, &self.starts);
        self.table.insert_unique(token_hash(token), place, |&held| token_hash(&text[starts[held as usize] as usize..starts[held as usize + 1] as usize]));
    }
}

impl<'de> serde::Deserialize<'de> for Vocab {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct Read;
        impl<'de> serde::de::Visitor<'de> for Read {
            type Value = Vocab;
            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("a map of tokens to ids")
            }
            fn visit_map<A: serde::de::MapAccess<'de>>(self, mut map: A) -> Result<Vocab, A::Error> {
                let mut vocab = Vocab::default();
                while let Some((token, id)) = map.next_entry::<std::borrow::Cow<'de, str>, u32>()? {
                    vocab.insert(&token, id);
                }
                vocab.text.shrink_to_fit();
                vocab.starts.shrink_to_fit();
                vocab.ids.shrink_to_fit();
                Ok(vocab)
            }
        }
        deserializer.deserialize_map(Read)
    }
}

/// The file's merges, in rank order: each pair's two tokens end to end in
/// one string, with where the second begins and where the pair ends.
#[derive(Default)]
struct Merges {
    text: String,
    cuts: Vec<(u32, u32)>,
}

impl<'de> serde::Deserialize<'de> for Merges {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct Read;
        impl<'de> serde::de::Visitor<'de> for Read {
            type Value = Merges;
            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("a list of token pairs")
            }
            fn visit_seq<A: serde::de::SeqAccess<'de>>(self, mut seq: A) -> Result<Merges, A::Error> {
                let mut merges = Merges::default();
                while let Some((left, right)) = seq.next_element::<(std::borrow::Cow<'de, str>, std::borrow::Cow<'de, str>)>()? {
                    merges.text.push_str(&left);
                    let middle = merges.text.len();
                    merges.text.push_str(&right);
                    let (Ok(middle), Ok(end)) = (u32::try_from(middle), u32::try_from(merges.text.len())) else {
                        return Err(serde::de::Error::custom("too many merges"));
                    };
                    merges.cuts.push((middle, end));
                }
                Ok(merges)
            }
        }
        deserializer.deserialize_seq(Read)
    }
}

#[derive(serde::Deserialize)]
struct File {
    model: FileModel,
    pre_tokenizer: serde_json::Value,
    added_tokens: Vec<Added>,
}

#[derive(serde::Deserialize)]
struct FileModel {
    #[serde(rename = "type")]
    kind: String,
    #[serde(default)]
    ignore_merges: bool,
    vocab: Vocab,
    merges: Merges,
}

#[derive(serde::Deserialize)]
struct Added {
    id: u32,
    content: String,
}

/// GPT-2's byte-level alphabet: a printable byte is itself, any other is the
/// next unused character from U+0100 on.
fn byte_alphabet() -> [char; 256] {
    let mut out = ['\0'; 256];
    let mut next = 0u32;
    for b in 0..256u32 {
        let printable = (0x21..=0x7E).contains(&b) || (0xA1..=0xAC).contains(&b) || (0xAE..=0xFF).contains(&b);
        out[b as usize] = if printable {
            char::from_u32(b).unwrap()
        } else {
            next += 1;
            char::from_u32(255 + next).unwrap()
        };
    }
    out
}

impl Bpe {
    /// The tokenizer `tokenizer.json`'s bytes describe.
    pub fn from_json(bytes: &[u8]) -> Result<Bpe, String> {
        let file: File = serde_json::from_slice(bytes).map_err(|e| format!("tokenizer.json: {e}"))?;
        if file.model.kind != "BPE" || !file.model.ignore_merges {
            return Err("tokenizer.json: not the byte-level BPE this build reads".to_string());
        }
        let pattern = file.pre_tokenizer["pretokenizers"][0]["pattern"]["Regex"].as_str().unwrap_or("");
        if !pattern.ends_with(FILE_PATTERN_TAIL) || !SPLIT.starts_with(&pattern[..pattern.len() - FILE_PATTERN_TAIL.len()]) {
            return Err("tokenizer.json: its split pattern is not the one this build reads".to_string());
        }
        let vocab = file.model.vocab;
        let listed = file.model.merges;
        let mut merges = HashMap::with_capacity_and_hasher(listed.cuts.len(), ahash::RandomState::new());
        let mut from = 0usize;
        for (rank, &(middle, end)) in listed.cuts.iter().enumerate() {
            let (left, right, joined) = (&listed.text[from..middle as usize], &listed.text[middle as usize..end as usize], &listed.text[from..end as usize]);
            from = end as usize;
            let (Some(l), Some(r), Some(m)) = (vocab.get(left), vocab.get(right), vocab.get(joined)) else { continue };
            merges.entry((l, r)).or_insert((rank as u32, m));
        }
        merges.shrink_to_fit();
        drop(listed);
        let byte_chars = byte_alphabet();
        let mut byte_ids = [u32::MAX; 256];
        let mut one = [0u8; 4];
        for b in 0..256 {
            if let Some(id) = vocab.get(&*byte_chars[b].encode_utf8(&mut one)) {
                byte_ids[b] = id;
            }
        }
        let added = |name: &str| file.added_tokens.iter().find(|a| a.content == name).map(|a| a.id).ok_or_else(|| format!("tokenizer.json: no {name} token"));
        Ok(Bpe { split: Regex::new(SPLIT).map_err(|e| e.to_string())?, byte_chars, vocab, merges, byte_ids, start: added(START_TOKEN)?, end: added(END_TOKEN)? })
    }

    /// `text` cut as the model's pattern cuts it, the text between two
    /// matches a piece of its own.
    fn pieces<'t>(&self, text: &'t str, mut each: impl FnMut(&'t str)) {
        let mut at = 0;
        while at < text.len() {
            let Some(found) = self.split.find_at(text, at) else {
                each(&text[at..]);
                break;
            };
            if found.start() > at {
                each(&text[at..found.start()]);
            }
            let mut end = found.end();
            let piece = found.as_str();
            // `\s+(?!\S)`: a whitespace run a non-space follows stops one
            // character early, and that character starts the next piece.
            if end < text.len() && !piece.ends_with(['\r', '\n']) && piece.chars().all(char::is_whitespace) {
                let last = piece.chars().next_back().map_or(0, char::len_utf8);
                if piece.len() > last {
                    end -= last;
                }
            }
            if end == found.start() {
                // Cannot happen (every alternative takes a character); a
                // step forward keeps the loop finite if it ever does.
                end = found.start() + text[found.start()..].chars().next().map_or(1, char::len_utf8);
            }
            each(&text[found.start()..end]);
            at = end;
        }
    }

    /// One piece's ids, appended to `out`.
    fn piece_ids(&self, piece: &str, scratch: &mut String, word: &mut Vec<u32>, out: &mut Vec<u32>) {
        for part in piece.as_bytes().chunks(MAX_PIECE_BYTES) {
            scratch.clear();
            scratch.extend(part.iter().map(|&b| self.byte_chars[b as usize]));
            if let Some(id) = self.vocab.get(scratch.as_str()) {
                out.push(id);
                continue;
            }
            word.clear();
            word.extend(part.iter().map(|&b| self.byte_ids[b as usize]).filter(|&id| id != u32::MAX));
            loop {
                let mut best: Option<(u32, usize, u32)> = None;
                for i in 0..word.len().saturating_sub(1) {
                    if let Some(&(rank, merged)) = self.merges.get(&(word[i], word[i + 1])) {
                        if best.is_none_or(|(r, _, _)| rank < r) {
                            best = Some((rank, i, merged));
                        }
                    }
                }
                let Some((_, i, merged)) = best else { break };
                word[i] = merged;
                word.remove(i + 1);
            }
            out.extend_from_slice(word);
        }
    }

    /// `text`'s token ids without the start and end tokens.
    pub fn encode_plain(&self, text: &str) -> Vec<u32> {
        let mut out = Vec::with_capacity(text.len() / 3 + 2);
        let (mut scratch, mut word) = (String::new(), Vec::new());
        self.pieces(text, |piece| self.piece_ids(piece, &mut scratch, &mut word, &mut out));
        out
    }

    /// `text` as the model reads it: start token, at most `max_tokens - 2`
    /// of its ids, end token.
    pub fn encode(&self, text: &str, max_tokens: usize) -> Vec<u32> {
        let mut ids = self.encode_plain(text);
        ids.truncate(max_tokens.saturating_sub(2));
        ids.insert(0, self.start);
        ids.push(self.end);
        ids
    }
}
