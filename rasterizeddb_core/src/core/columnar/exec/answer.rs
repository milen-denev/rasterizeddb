//! A statement's answer as it is made: the rows' bytes, in chunks that the
//! engine's workers put out as they have them. Past an eighth of what the
//! statement may hold the chunks go to a file without a name, which is read
//! back a chunk at a time while they are sent: nothing goes out before the
//! statement has ended well, and a client that reads slowly, or has gone,
//! holds up no worker.

use std::ops::Range;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock, PoisonError};

use super::room;
use super::spill::Loose;
use super::value::{self, Batch};

/// About the bytes of a chunk.
const CHUNK: usize = 256 << 10;
/// Rows written out before the chunk's size is looked at.
const STEP: usize = 256;

enum Place {
    Held(Vec<u8>),
    /// Where in the file, and its length.
    File(u64, usize),
}

/// Takes the rows of an answer, from any number of workers.
pub struct Writer {
    /// The decimal places each column goes out with.
    scales: Vec<u32>,
    /// Whether a computed `character(n)` goes out without its trailing blanks.
    unpadded: bool,
    /// What may be held; the chunks past it go to the file.
    most: usize,
    held: AtomicUsize,
    /// Whether a chunk went to the file: those after it do too.
    full: AtomicBool,
    file: OnceLock<Result<Arc<Loose>, String>>,
    /// Each chunk under its piece and its number in it: their order.
    #[allow(clippy::type_complexity)]
    chunks: Mutex<Vec<((usize, usize), Place)>>,
}

impl Writer {
    pub fn new(scales: Vec<u32>) -> Writer {
        let most = if room::forced() { 1 << 12 } else { (room::most() / 8) as usize };
        Writer { scales, unpadded: false, most, held: AtomicUsize::new(0), full: AtomicBool::new(false), file: OnceLock::new(), chunks: Mutex::default() }
    }

    /// For a statement that takes the rows on (an INSERT, a set operation, a
    /// CTE): a `character(n)` without its blanks, as it is stored. They are
    /// no part of its value, and made another text of it there.
    pub fn unpadded(mut self) -> Writer {
        self.unpadded = true;
        self
    }

    /// The rows of piece `piece`, which stand after those of the pieces
    /// before it.
    pub fn lot(&self, piece: usize) -> Lot<'_> {
        Lot { to: self, piece, chunks: 0, rows: Vec::new() }
    }

    /// `batches` one after another, a large one by every worker; each let go
    /// of when it is written out.
    pub fn all(&self, batches: Vec<Batch>) -> Result<(), String> {
        const PART: usize = 8192;
        let (mut piece, mut lot) = (0, self.lot(0));
        for mut b in batches {
            if b.rows < 2 * PART {
                lot.put(b)?;
                continue;
            }
            self.scale(&mut b);
            lot.done()?;
            let parts: Vec<(usize, Range<usize>)> =
                (0..b.rows).step_by(PART).map(|i| i..(i + PART).min(b.rows)).enumerate().collect();
            let n = parts.len();
            super::run::try_par(parts, |(i, rows)| {
                let mut lot = self.lot(piece + 1 + i);
                lot.write(&b, rows)?;
                lot.done()
            })?;
            piece += n + 1;
            lot = self.lot(piece);
        }
        lot.done()
    }

    fn scale(&self, b: &mut Batch) {
        for (col, scale) in b.cols.iter_mut().zip(&self.scales) {
            value::rescale_out(col, *scale);
        }
        if self.unpadded {
            b.cols.iter_mut().for_each(value::without_padding);
        }
    }

    fn keep(&self, at: (usize, usize), bytes: Vec<u8>) -> Result<(), String> {
        room::check()?;
        let held = self.held.fetch_add(bytes.len(), Ordering::Relaxed) + bytes.len();
        let place = if held <= self.most && !self.full.load(Ordering::Relaxed) {
            room::take(bytes.len() as i64);
            Place::Held(bytes)
        } else {
            self.full.store(true, Ordering::Relaxed);
            let file = self.file.get_or_init(|| Loose::new().map(Arc::new)).clone()?;
            Place::File(file.put(&bytes)?, bytes.len())
        };
        self.chunks.lock().unwrap_or_else(PoisonError::into_inner).push((at, place));
        Ok(())
    }

    /// The answer, every row being in it.
    pub fn finish(self) -> Result<Answer, String> {
        let mut chunks = self.chunks.into_inner().unwrap_or_else(PoisonError::into_inner);
        chunks.sort_unstable_by_key(|(at, _)| *at);
        let chunks: Vec<Place> = chunks.into_iter().map(|(_, c)| c).collect();
        Ok(Answer { chunks: chunks.into_iter(), file: self.file.into_inner().transpose()? })
    }
}

/// One piece's rows, on their way to the [`Writer`].
pub struct Lot<'w> {
    to: &'w Writer,
    piece: usize,
    chunks: usize,
    rows: Vec<u8>,
}

impl Lot<'_> {
    pub fn put(&mut self, mut b: Batch) -> Result<(), String> {
        self.to.scale(&mut b);
        self.write(&b, 0..b.rows)
    }

    /// Rows `rows` of `b`, its decimals as they go out.
    fn write(&mut self, b: &Batch, rows: Range<usize>) -> Result<(), String> {
        for from in rows.clone().step_by(STEP) {
            value::put_some(&mut self.rows, b, from..(from + STEP).min(rows.end));
            if self.rows.len() >= CHUNK {
                self.done()?;
            }
        }
        Ok(())
    }

    /// Hands on what it still holds.
    pub fn done(&mut self) -> Result<(), String> {
        if self.rows.is_empty() {
            return Ok(());
        }
        let bytes = std::mem::take(&mut self.rows);
        self.chunks += 1;
        self.to.keep((self.piece, self.chunks), bytes)
    }
}

/// An answer's rows, in chunks. What it holds, and its file, go with it.
pub struct Answer {
    chunks: std::vec::IntoIter<Place>,
    file: Option<Arc<Loose>>,
}

impl Answer {
    /// Whether some of it lies in a file.
    pub fn in_file(&self) -> bool {
        self.file.is_some()
    }

    /// The next chunk of whole rows.
    pub async fn next(&mut self) -> Option<Result<Vec<u8>, String>> {
        Some(match (self.chunks.next()?, &self.file) {
            (Place::Held(bytes), _) => Ok(bytes),
            (Place::File(at, len), Some(file)) => {
                let file = file.clone();
                tokio::task::spawn_blocking(move || file.read(at, len)).await.unwrap_or_else(|e| Err(format!("columnar engine: {e}")))
            }
            (Place::File(..), None) => Err("columnar engine: a chunk of a file that is not there".into()),
        })
    }

    /// All of it in one buffer behind the byte that says rows follow, for who
    /// takes no chunks; an error where that is more than may be held. Called
    /// while the statement's room is this thread's.
    pub fn whole(self) -> Result<Vec<u8>, String> {
        let len: usize = self.chunks.as_slice().iter().map(|c| if let Place::Held(v) = c { v.len() } else { 0 }).sum();
        let written: usize = self.chunks.as_slice().iter().map(|c| if let Place::File(_, n) = c { *n } else { 0 }).sum();
        // (What is held is let go of as it is copied.)
        let _held = if written > 0 { Some(room::hold(written)?) } else { None };
        let mut out = Vec::with_capacity(1 + len + written);
        out.push(2u8);
        for c in self.chunks {
            match (c, &self.file) {
                (Place::Held(bytes), _) => out.extend_from_slice(&bytes),
                (Place::File(at, len), Some(file)) => out.extend_from_slice(&file.read(at, len)?),
                (Place::File(..), None) => return Err("columnar engine: a chunk of a file that is not there".into()),
            }
        }
        Ok(out)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::core::columnar::exec::value::{Col, Data, StrVec, Ty};

    fn batch(from: i64, n: usize) -> Batch {
        let mut s = StrVec::with_capacity(n);
        (0..n).for_each(|i| s.push(format!("text {}", from + i as i64).as_bytes()));
        let ids = (0..n as i64).map(|i| from + i).collect();
        let col = |ty: Ty, data| Col { ty, db: ty.db(), data, nulls: None };
        Batch::new(vec![col(Ty::Int, Data::I64(ids)), col(Ty::Str, Data::Str(s))], n)
    }

    /// Chunks put out of turn, held or in a file, are the rows in order.
    #[test]
    fn the_chunks_are_in_order_wherever_they_lie() {
        let mut want = vec![2u8];
        [batch(0, 100), batch(100, 30_000), batch(30_100, 5)].iter().for_each(|b| value::put_rows(&mut want, b));
        for given in [0u64, 2 << 20] {
            let room = room::Room::new(None, None);
            room.give(given);
            room::within(Some(room), || {
                let w = Writer::new(vec![0, 0]);
                w.all(vec![batch(0, 100), batch(100, 30_000), batch(30_100, 5)]).unwrap();
                let a = w.finish().unwrap();
                assert_eq!(a.in_file(), given > 0);
                assert!(a.whole().unwrap() == want);

                let w = Writer::new(vec![0, 0]);
                for piece in [2, 0, 1] {
                    let mut lot = w.lot(piece);
                    lot.put([batch(0, 100), batch(100, 30_000), batch(30_100, 5)][piece].clone()).unwrap();
                    lot.done().unwrap();
                }
                assert!(w.finish().unwrap().whole().unwrap() == want);
            });
        }
    }
}
