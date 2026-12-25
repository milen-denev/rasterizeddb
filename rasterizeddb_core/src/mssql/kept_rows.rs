//! The rows of a SQL Server cursor, which may be fetched again and in any
//! order: past a [`BLOCK`] of them they lie in a file without a name, and a
//! fetch reads the blocks its window touches.

use std::ops::Range;

use rclite::Arc;

use crate::core::database::Database;
use crate::pgwire::result_rest::Rest;

/// A row's values as text, `None` a NULL.
pub(crate) type Values = Vec<Option<String>>;

/// The bytes of rows that go to the file together.
const BLOCK: usize = 1 << 20;

enum Place {
    Memory(Vec<u8>),
    /// This piece of the file.
    File(usize),
}

/// See the module docs.
pub(crate) struct KeptRows {
    rest: Rest,
    /// Full blocks: the number of each one's first row, and where it lies.
    blocks: Vec<(usize, Place)>,
    /// The rows after those, and the number of the first.
    filling: Vec<u8>,
    first: usize,
    len: usize,
    /// The block of the file read last.
    read: Option<(usize, Vec<u8>)>,
    /// Bytes of the blocks there was no file for.
    in_memory: u64,
    room: crate::core::large_memory::Growth,
}

impl KeptRows {
    pub(crate) fn new(database: &Arc<Database>) -> KeptRows {
        KeptRows {
            rest: Rest::new(database),
            blocks: Vec::new(),
            filling: Vec::new(),
            first: 0,
            len: 0,
            read: None,
            in_memory: 0,
            room: Default::default(),
        }
    }

    pub(crate) fn len(&self) -> usize {
        self.len
    }

    /// Adds a row. `53200` when there is neither a file nor memory for it.
    pub(crate) fn push(&mut self, row: &[Option<String>]) -> Result<(), String> {
        let start = self.filling.len();
        self.filling.extend_from_slice(&[0; 4]);
        for value in row {
            match value {
                None => self.filling.extend_from_slice(&u32::MAX.to_le_bytes()),
                Some(text) => {
                    self.filling.extend_from_slice(&(text.len() as u32).to_le_bytes());
                    self.filling.extend_from_slice(text.as_bytes());
                }
            }
        }
        let size = (self.filling.len() - start - 4) as u32;
        self.filling[start..start + 4].copy_from_slice(&size.to_le_bytes());
        self.len += 1;
        if self.filling.len() < BLOCK {
            return Ok(());
        }
        let block = std::mem::take(&mut self.filling);
        let first = std::mem::replace(&mut self.first, self.len);
        if self.rest.put(&block) {
            self.blocks.push((first, Place::File(self.rest.len() - 1)));
            return Ok(());
        }
        self.in_memory += block.len() as u64;
        self.room.reach(self.in_memory)?;
        self.blocks.push((first, Place::Memory(block)));
        Ok(())
    }

    /// The rows of `window`, those there are.
    pub(crate) fn rows(&mut self, window: Range<usize>) -> Result<Vec<Values>, String> {
        let window = window.start..window.end.min(self.len);
        let mut out = Vec::with_capacity(window.len());
        if window.is_empty() {
            return Ok(out);
        }
        let from = self.blocks.partition_point(|(first, _)| *first <= window.start).saturating_sub(1);
        for at in from..self.blocks.len() {
            let (first, place) = &self.blocks[at];
            if *first >= window.end {
                return Ok(out);
            }
            let block = match place {
                Place::Memory(block) => block,
                Place::File(i) => {
                    if self.read.as_ref().is_none_or(|(read, _)| read != i) {
                        let chunk = self.rest.chunk(*i).unwrap_or_else(|| Err("a part of a temporary file is missing".to_string()))?;
                        self.read = Some((*i, chunk));
                    }
                    self.read.as_ref().map(|(_, block)| block).ok_or_else(damaged)?
                }
            };
            take(block, *first, &window, &mut out)?;
        }
        take(&self.filling, self.first, &window, &mut out)?;
        Ok(out)
    }
}

fn damaged() -> String {
    "a row kept in a temporary file is damaged".to_string()
}

/// Adds the rows of `block`, whose first has the number `first`, that are in
/// `window`.
fn take(block: &[u8], first: usize, window: &Range<usize>, out: &mut Vec<Values>) -> Result<(), String> {
    let number = |bytes: &[u8], at: usize| bytes.get(at..at + 4).and_then(|b| b.try_into().ok()).map(u32::from_le_bytes);
    let mut at = 0;
    let mut n = first;
    while at < block.len() && n < window.end {
        let size = number(block, at).ok_or_else(damaged)? as usize;
        let row = block.get(at + 4..at + 4 + size).ok_or_else(damaged)?;
        at += 4 + size;
        n += 1;
        if n <= window.start {
            continue;
        }
        let mut values = Values::new();
        let mut i = 0;
        while i < row.len() {
            let len = number(row, i).ok_or_else(damaged)?;
            i += 4;
            values.push(match len {
                u32::MAX => None,
                len => {
                    let text = row.get(i..i + len as usize).ok_or_else(damaged)?;
                    i += len as usize;
                    Some(String::from_utf8(text.to_vec()).map_err(|_| damaged())?)
                }
            });
        }
        out.push(values);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn any_window_of_the_rows_comes_back_from_memory_and_file() {
        let db = crate::replication::test_support::in_memory_database().await;
        let pad = "p".repeat(1000);
        let row = |n: usize| vec![Some(n.to_string()), None, Some(String::new()), Some(pad.clone())];
        let mut kept = KeptRows::new(&db);
        assert_eq!(kept.rows(0..5), Ok(vec![]));
        for n in 0..5000 {
            kept.push(&row(n)).unwrap();
        }
        assert_eq!(kept.len(), 5000);
        assert!(kept.blocks.iter().filter(|(_, place)| matches!(place, Place::File(_))).count() >= 4, "nothing went to a file");
        // Over the blocks' edges, back again, and past the end.
        let edge = kept.blocks[1].0;
        for window in [0..3, edge - 2..edge + 2, 4990..5000, 0..5000, 1..1, 4999..6000, 10..11, edge..edge + 1, 6000..7000] {
            let want: Vec<Values> = (window.start..window.end.min(5000)).map(row).collect();
            assert_eq!(kept.rows(window.clone()), Ok(want), "{window:?}");
        }
    }
}
