//! ORDER BY over more rows than there is room for: the rows are put in
//! order a stretch at a time, each stretch written to a file of its own (a
//! run), and the runs are merged as they are read back, a block of each at a
//! time. More runs than are merged at once are merged in rounds first.
//!
//! The files are [`super::spill::Parts`] of one part: nameless, gone with the
//! statement. A row's sort keys that are not columns of their own are
//! written after its columns, so a merge compares what was computed once.

use std::cmp::Ordering;
use std::sync::{Condvar, Mutex, PoisonError};

use super::expr::{K, eval_col};
use super::plan::SortKey;
use super::spill::{Block, Parts};
use super::value::*;
use crate::core::db_type::DbType;

/// Runs merged at once; when there are more, rounds of this many first.
const FAN: usize = 64;
/// Rows to each batch a merge gives.
const OUT: usize = 8192;

pub struct Runs<'k> {
    /// The rows' columns, and with the computed keys after them.
    shape: Vec<(Ty, DbType)>,
    wide: Vec<(Ty, DbType)>,
    keys: &'k [SortKey],
    /// Where each key is among the written columns.
    at: Vec<usize>,
    /// Rows not yet in a run, and their bytes.
    pending: Mutex<(Vec<Batch>, usize)>,
    runs: Mutex<Vec<Parts>>,
    /// Bytes a run is made of.
    budget: usize,
    /// Bytes taken to be written and not yet written: past two runs' worth,
    /// whoever has more rows waits, so that rows wait in memory for so much
    /// at most however many workers bring them.
    writing: (Mutex<usize>, Condvar),
}

impl<'k> Runs<'k> {
    pub fn new(shape: Vec<(Ty, DbType)>, keys: &'k [SortKey]) -> Runs<'k> {
        let mut wide = shape.clone();
        let at = keys
            .iter()
            .map(|k| match k.e.k {
                K::Col(i) => i,
                _ => {
                    wide.push((k.e.ty, k.e.db.clone()));
                    wide.len() - 1
                }
            })
            .collect();
        let budget = if super::room::forced() { 1 << 16 } else { (super::room::most() as usize / 16).clamp(8 << 20, 256 << 20) };
        Runs { shape, wide, keys, at, pending: Mutex::default(), runs: Mutex::default(), budget, writing: Default::default() }
    }

    /// Rows to be put in order with all the others.
    pub fn put(&self, b: Batch) -> Result<(), String> {
        if b.rows == 0 {
            return Ok(());
        }
        let bytes = b.bytes();
        {
            let mut w = self.writing.0.lock().unwrap_or_else(PoisonError::into_inner);
            while *w >= 2 * self.budget {
                w = self.writing.1.wait(w).unwrap_or_else(PoisonError::into_inner);
            }
        }
        super::room::take(bytes as i64);
        let full = {
            let mut p = self.pending.lock().unwrap_or_else(PoisonError::into_inner);
            p.0.push(b);
            p.1 += bytes;
            if p.1 < self.budget {
                None
            } else {
                *self.writing.0.lock().unwrap_or_else(PoisonError::into_inner) += p.1;
                Some((std::mem::take(&mut p.0), std::mem::take(&mut p.1)))
            }
        };
        let Some((rows, held)) = full else { return Ok(()) };
        // (Counted off however the write ends: a worker that waits for it
        // would wait for ever.)
        let _off = Writing { of: &self.writing, bytes: held };
        self.write(rows)
    }

    /// `rows` put in order and written as a run.
    fn write(&self, rows: Vec<Batch>) -> Result<(), String> {
        let run = self.sorted(rows)?;
        let file = Parts::new(1, self.wide.clone())?;
        file.push(0, run)?;
        file.finish()?;
        self.runs.lock().unwrap_or_else(PoisonError::into_inner).push(file);
        Ok(())
    }

    /// `rows` in order, the computed keys after their columns.
    fn sorted(&self, rows: Vec<Batch>) -> Result<Batch, String> {
        let all = Batch::concat(rows, &self.shape);
        let mut sorted = super::sort::sort_some(&all, self.keys)?;
        drop(all);
        for k in self.keys {
            if !matches!(k.e.k, K::Col(_)) {
                let c = eval_col(&k.e, &sorted)?.into_owned();
                sorted.cols.push(Col { db: k.e.db.clone(), ..c });
            }
        }
        Ok(sorted)
    }

    /// Whether any rows went to a file.
    #[cfg(test)]
    pub fn spilled(&self) -> bool {
        !self.runs.lock().unwrap_or_else(PoisonError::into_inner).is_empty()
    }

    /// Every row put, in order, to `sink` a batch at a time.
    pub fn finish(self, sink: &mut dyn FnMut(Batch) -> Result<(), String>) -> Result<(), String> {
        let (rest, _) = self.pending.into_inner().unwrap_or_else(PoisonError::into_inner);
        let held: usize = rest.iter().map(Batch::bytes).sum();
        let runs = self.runs.into_inner().unwrap_or_else(PoisonError::into_inner);
        let this = Runs { pending: Mutex::default(), runs: Mutex::default(), ..self };
        let mut sources: Vec<Source> = runs.into_iter().map(Source::file).collect();
        // Rounds, the first runs merged into one in their place, until few
        // enough are left.
        while sources.len() > FAN {
            let round: Vec<Source> = sources.drain(..FAN).collect();
            let file = Parts::new(1, this.wide.clone())?;
            this.merge(round, true, &mut |b| file.push(0, b))?;
            file.finish()?;
            sources.insert(0, Source::file(file));
        }
        // What waits for no run is the last, held.
        if !rest.is_empty() {
            sources.push(Source::Held(Some(this.sorted(rest)?)));
        }
        let done = this.merge(sources, false, sink);
        super::room::take(-(held as i64));
        done
    }

    /// The rows of `sources`, each in order, in order to `sink`; with
    /// `keys`, the computed keys kept after the columns.
    fn merge(&self, sources: Vec<Source>, keys: bool, sink: &mut dyn FnMut(Batch) -> Result<(), String>) -> Result<(), String> {
        let width = if keys { self.wide.len() } else { self.shape.len() };
        let mut cur: Vec<Cursor> = Vec::with_capacity(sources.len());
        for mut src in sources {
            if let Some(batch) = src.next()? {
                cur.push(Cursor { batch, row: 0, src });
            }
        }
        let less = |cur: &[Cursor], a: usize, b: usize| -> bool {
            let (x, y) = (&cur[a], &cur[b]);
            match super::sort::across_at(&x.batch, x.row, &y.batch, y.row, &self.at, self.keys) {
                Ordering::Less => true,
                Ordering::Greater => false,
                // The earlier run first: ties stay in the order they came.
                Ordering::Equal => a < b,
            }
        };
        let mut heap: Vec<usize> = (0..cur.len()).collect();
        for i in (0..heap.len() / 2).rev() {
            down(&mut heap, i, &cur, &less);
        }
        let new = |n: usize| -> Vec<ColBuilder> { self.wide[..width].iter().map(|(ty, db)| ColBuilder::new(*ty, db.clone(), n)).collect() };
        let mut out = new(OUT);
        let mut rows = 0;
        while let Some(&top) = heap.first() {
            // The run on top gives rows until one of another run comes
            // before its next: the runner-up is a child of the top.
            let next = match (heap.get(1), heap.get(2)) {
                (Some(&l), Some(&r)) => Some(if less(&cur, r, l) { r } else { l }),
                (Some(&l), None) => Some(l),
                _ => None,
            };
            let start = cur[top].row;
            let mut end = start + 1;
            let room = (OUT - rows).min(cur[top].batch.rows - start);
            while end - start < room
                && next.is_none_or(|n| {
                    let (x, y) = (&cur[top], &cur[n]);
                    match super::sort::across_at(&x.batch, end, &y.batch, y.row, &self.at, self.keys) {
                        Ordering::Less => true,
                        Ordering::Greater => false,
                        Ordering::Equal => top < n,
                    }
                })
            {
                end += 1;
            }
            let c = &mut cur[top];
            for (j, b) in out.iter_mut().enumerate() {
                let col = &c.batch.cols[j];
                (start..end).for_each(|i| b.push_from(col, i));
            }
            rows += end - start;
            c.row = end;
            if c.row == c.batch.rows {
                match c.src.next()? {
                    Some(b) => {
                        c.batch = b;
                        c.row = 0;
                    }
                    None => {
                        let last = heap.pop().unwrap_or(top);
                        if !heap.is_empty() {
                            heap[0] = last;
                        }
                    }
                }
            }
            if !heap.is_empty() {
                down(&mut heap, 0, &cur, &less);
            }
            if rows == OUT {
                super::room::check()?;
                sink(Batch::new(std::mem::replace(&mut out, new(OUT)).into_iter().map(ColBuilder::finish).collect(), rows))?;
                rows = 0;
            }
        }
        if rows > 0 {
            sink(Batch::new(out.into_iter().map(ColBuilder::finish).collect(), rows))?;
        }
        Ok(())
    }
}

/// Bytes being written, off the count when done or failed.
struct Writing<'a> {
    of: &'a (Mutex<usize>, Condvar),
    bytes: usize,
}

impl Drop for Writing<'_> {
    fn drop(&mut self) {
        super::room::take(-(self.bytes as i64));
        *self.of.0.lock().unwrap_or_else(PoisonError::into_inner) -= self.bytes;
        self.of.1.notify_all();
    }
}

/// A run being read: a file's blocks one after another, or rows held.
enum Source {
    File(Parts, std::vec::IntoIter<Block>),
    Held(Option<Batch>),
}

impl Source {
    fn file(p: Parts) -> Source {
        let blocks = p.blocks(0).into_iter();
        Source::File(p, blocks)
    }

    fn next(&mut self) -> Result<Option<Batch>, String> {
        loop {
            let b = match self {
                Source::File(p, blocks) => match blocks.next() {
                    Some(b) => p.read(b)?,
                    None => return Ok(None),
                },
                Source::Held(b) => match b.take() {
                    Some(b) => b,
                    None => return Ok(None),
                },
            };
            if b.rows > 0 {
                return Ok(Some(b));
            }
        }
    }
}

struct Cursor {
    batch: Batch,
    row: usize,
    src: Source,
}

/// The heap below `i` put right, the least on top.
fn down(heap: &mut [usize], mut i: usize, cur: &[Cursor], less: &impl Fn(&[Cursor], usize, usize) -> bool) {
    loop {
        let (l, r) = (2 * i + 1, 2 * i + 2);
        let mut least = i;
        if l < heap.len() && less(cur, heap[l], heap[least]) {
            least = l;
        }
        if r < heap.len() && less(cur, heap[r], heap[least]) {
            least = r;
        }
        if least == i {
            return;
        }
        heap.swap(i, least);
        i = least;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use super::super::expr::BE;

    fn ints(v: &[i64]) -> Batch {
        let c = Col { ty: Ty::Int, db: DbType::I64, data: Data::I64(v.to_vec()), nulls: None };
        Batch::new(vec![c], v.len())
    }

    #[test]
    fn runs_merge_in_order() {
        let keys = [SortKey { e: BE::col(0, Ty::Int, DbType::I64), desc: false, nulls_first: false }];
        let runs = Runs { budget: 64, ..Runs::new(vec![(Ty::Int, DbType::I64)], &keys) };
        let mut want = Vec::new();
        for i in 0..300i64 {
            let v: Vec<i64> = (0..37).map(|j| (i * 7919 + j * 104_729) % 1000).collect();
            want.extend_from_slice(&v);
            runs.put(ints(&v)).unwrap();
        }
        assert!(runs.spilled());
        want.sort();
        let mut got = Vec::new();
        runs.finish(&mut |b| {
            let Data::I64(v) = &b.cols[0].data else { panic!() };
            got.extend_from_slice(v);
            Ok(())
        })
        .unwrap();
        assert_eq!(got, want);
    }
}
