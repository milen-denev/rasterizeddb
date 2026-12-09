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
    vocab: HashMap<String, u32>,
    /// (left id, right id) → (rank, merged id).
    merges: HashMap<(u32, u32), (u32, u32)>,
    /// The id of each byte's one-character token, `u32::MAX` when it has none.
    byte_ids: [u32; 256],
    pub start: u32,
    pub end: u32,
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
    vocab: HashMap<String, u32>,
    merges: Vec<(String, String)>,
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
        let mut merges = HashMap::with_capacity(file.model.merges.len());
        let mut joined = String::new();
        for (rank, (left, right)) in file.model.merges.iter().enumerate() {
            joined.clear();
            joined.push_str(left);
            joined.push_str(right);
            let (Some(&l), Some(&r), Some(&m)) = (vocab.get(left), vocab.get(right), vocab.get(&joined)) else { continue };
            merges.entry((l, r)).or_insert((rank as u32, m));
        }
        let byte_chars = byte_alphabet();
        let mut byte_ids = [u32::MAX; 256];
        let mut one = [0u8; 4];
        for b in 0..256 {
            if let Some(&id) = vocab.get(&*byte_chars[b].encode_utf8(&mut one)) {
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
            if let Some(&id) = self.vocab.get(scratch.as_str()) {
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
