// ORDER BY score DESC LIMIT k without keeping every row.
// Build: rustc -O topn.rs
use std::cmp::Reverse;

/// One scan worker's bounded buffer: it never holds more than 2k rows.
struct TopN { k: usize, rows: Vec<(i64, u64)> } // (sort key, row id)

impl TopN {
    fn new(k: usize) -> Self { Self { k, rows: Vec::with_capacity(2 * k) } }

    fn offer(&mut self, key: i64, id: u64) {
        // The engine also drops a row that already loses to the worker's k-th
        // best before reading it; this demo keeps only the bounded buffer.
        self.rows.push((key, id));
        if self.rows.len() == 2 * self.k {
            self.trim();
        }
    }

    /// O(n) selection, run once every k rows, so the cost per row is constant.
    fn trim(&mut self) {
        if self.rows.len() > self.k {
            self.rows.select_nth_unstable_by_key(self.k - 1, |r| Reverse(r.0));
            self.rows.truncate(self.k);
        }
    }
}

fn main() {
    let k = 3;
    let workers = 4;
    let rows_per_worker = 250_000u64;
    // Each worker keeps only its own best k. A row it drops lost to k rows that
    // worker still holds, so the union of the survivors contains the answer.
    let mut survivors = Vec::new();
    let mut peak = 0;
    for w in 0..workers {
        let mut top = TopN::new(k);
        for i in 0..rows_per_worker {
            let id = w * rows_per_worker + i;
            let key = (id.wrapping_mul(2654435761) % 1_000_003) as i64;
            top.offer(key, id);
            peak = peak.max(top.rows.len());
        }
        top.trim();
        survivors.extend(top.rows);
    }
    survivors.sort_by_key(|r| Reverse(r.0));
    survivors.truncate(k);
    println!("top {k} of {} rows: {:?}", workers * rows_per_worker, survivors);
    println!("most rows any worker held at once: {peak}");
}
