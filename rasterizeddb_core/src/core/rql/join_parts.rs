//! A join read a part at a time.
//!
//! A join held the rows of every relation it reads, and gave its first row
//! once it had them all. One of them may be read in parts instead, where a
//! row of the result comes of one row of it: the parts are joined to the
//! others one after another and their rows handed on (`row::row_stream`). So
//! what a large join holds is its other relations, which are hashed, and two
//! parts. The largest relation is the one, where the joins allow it
//! ([`may_be_read_in_parts`]), and it is read last.
//!
//! It cannot be last where the rows it keeps say which rows of the others
//! are read. Its rows wait in a file then ([`Waiting`]), for who reads the
//! result in parts too (a cursor), if there are too many to say that.

use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use super::join::{JoinKind, JoinPlan, Joined, Pieces, RowSet, combine};
use crate::core::cancel::{A_ROW, computing, turn, turn_async};
use crate::core::database::{Database, Relation};
use crate::core::large_memory::Growth;
use crate::core::row::late_error;
use crate::core::row::row::{count_serialized_rows, serialized_rows};
use crate::core::row::row_stream::{CHUNK, Offered, RowStream, Statement};
use crate::core::row::table::Table;
use crate::core::storage_providers::backend::DbStorageProvider;
use crate::pgwire::result_rest::Rest;

/// Bytes of rows joined at once, or as many as the other relations hold: they
/// are hashed again for each part.
const PART: usize = 8 << 20;
/// But no more than this: the rows of a part are addressed by 32 bits.
const MOST_PART: usize = 1 << 30;
/// A relation with fewer rows is read whole.
const FROM_ROWS: u64 = 20_000;

/// Joins read in parts, and parts of them. For tests.
pub static JOINS: AtomicU64 = AtomicU64::new(0);
pub static PARTS: AtomicU64 = AtomicU64::new(0);

/// Bytes of a part beside `others` bytes of the other relations, for a
/// statement that may hold `budget` (0: no bound) and was charged `charged`.
/// Under a budget a part takes a share of what is left of it.
fn part_size(others: usize, budget: u64, charged: u64) -> usize {
    let size = others.clamp(PART, MOST_PART) as u64;
    let size = match budget {
        0 => size,
        _ => size.min((budget.saturating_sub(charged) / 4).max(budget / 8)),
    };
    (size as usize).max(CHUNK)
}

/// Whether joining `sets` is long enough to give its runtime worker to the
/// other sessions (`cancel::computing`).
pub(crate) fn is_long(sets: &[RowSet]) -> bool {
    let pairs = sets.iter().fold(1usize, |n, rows| n.saturating_mul(rows.len().max(1)));
    pairs >= 10_000_000 || sets.iter().any(|rows| rows.len() >= super::executor::FOLD_ROWS_AWAY)
}

/// Whether the rows of `plan` are those of the parts of its relation `at`,
/// joined each by itself: an outer join gives a row of its other side once
/// for the whole of `at`, not once for each part of it.
pub(crate) fn may_be_read_in_parts(plan: &JoinPlan, at: usize) -> bool {
    let kind = |i: usize| plan.relations[i].join.as_ref().map(|j| j.kind);
    let own = matches!(kind(at), None | Some(JoinKind::Inner | JoinKind::Cross | JoinKind::Right));
    own && !plan.relations[at].require_unmatched
        && (at + 1..plan.relations.len()).all(|i| !matches!(kind(i), Some(JoinKind::Right | JoinKind::Full)))
}

/// The relation of `plan` to read in parts, if it is large and one is to be;
/// and whether no other is larger.
pub(crate) async fn read_in_parts(plan: &JoinPlan, database: &rclite::Arc<Database>) -> Option<(usize, bool)> {
    if plan.relations.len() < 2 || !plan.gives_its_tuples() {
        return None;
    }
    let mut rows = Vec::with_capacity(plan.relations.len());
    for relation in &plan.relations {
        rows.push(rows_about(database, &relation.table).await);
    }
    let (at, most) = rows.iter().copied().enumerate().filter(|(at, _)| may_be_read_in_parts(plan, *at)).max_by_key(|(_, n)| *n)?;
    (most >= FROM_ROWS).then(|| (at, rows.iter().all(|n| *n <= most)))
}

/// How many rows one table's files have, those deleted lately among them.
async fn rows_in(table: &Table<DbStorageProvider>) -> u64 {
    let slots = table.row_slots().await.unwrap_or(0);
    #[cfg(feature = "columnar")]
    if table.schema.special.is_column_only() {
        return slots.saturating_add(crate::core::columnar::store::grouped_rows(table).await.unwrap_or(0));
    }
    slots
}

/// How many rows a relation has.
pub(super) async fn rows_about(database: &rclite::Arc<Database>, table: &str) -> u64 {
    match database.relation(table) {
        Some(Relation::Plain(t)) => rows_in(&t).await,
        // Of the partitions open now, as if the others were like them: a
        // statement that reads one is not to look at the files of all.
        Some(Relation::Partitioned(t)) => {
            let open = t.open_partitions_now();
            let mut rows = 0u64;
            for (_, part) in &open {
                rows = rows.saturating_add(rows_in(part).await);
            }
            let all = t.materialized_pids().map_or(0, |pids| pids.len()) as u64;
            rows / (open.len() as u64).max(1) * all.max(open.len() as u64)
        }
        None => 0,
    }
}

/// The answer of a join that folds nothing, on its way: its rows are handed
/// on a chunk at a time as they are made (`row::row_stream`) where they may
/// be, and the others stay in it.
pub(crate) struct Given<'a> {
    answer: Vec<u8>,
    /// The memory `answer` takes, over all parts of the join.
    room: Growth,
    to: Option<&'a Arc<RowStream>>,
    /// A row that fails ends the answer, where who reads it in parts is to
    /// have those before it (`row::late_error`).
    own: bool,
    sent: bool,
}

impl<'a> Given<'a> {
    pub(crate) fn new(own: bool, to: Option<&'a Arc<RowStream>>) -> Given<'a> {
        Given { answer: vec![2u8], room: Growth::in_engine(), to, own, sent: false }
    }

    pub(crate) fn answer(self) -> Vec<u8> {
        self.answer
    }

    /// Whether the answer ends at `error`, met after rows of it: they are
    /// given first.
    fn ends_at(&self, error: &str) -> bool {
        self.own && (self.sent || self.answer.len() > 1) && late_error::keep(error)
    }

    /// Adds the rows of `combined`; `false` when no more are wanted. `large`:
    /// they are worked out off the runtime's worker (`cancel::computing`).
    pub(crate) async fn add(&mut self, plan: &JoinPlan, combined: &Joined<'_>, large: bool) -> Result<bool, String> {
        let mut pieces = computing(large, || Pieces::of(plan, combined))?;
        loop {
            let before = self.answer.len();
            let size = if self.to.is_some() { before.saturating_add(CHUNK) } else { usize::MAX };
            let (answer, room) = (&mut self.answer, &mut self.room);
            let more = match computing(large, || pieces.fill(combined, answer, size, room)) {
                Ok(more) => more,
                Err(e) if self.ends_at(&e) => return Ok(false),
                Err(e) => return Err(e),
            };
            if let Some(stream) = self.to
                && stream.gathered((self.answer.len() - before) as u64)
                && self.answer.len() > 1
            {
                match stream.offer(self.answer.split_off(1)).await {
                    Offered::Sent => self.sent = true,
                    // It comes before all after it.
                    Offered::Kept(rows) => {
                        self.answer.extend_from_slice(&rows);
                        self.to = None;
                    }
                    // (Nobody reads the answer.)
                    Offered::Gone => return Ok(false),
                }
            }
            if !more {
                return Ok(true);
            }
        }
    }
}

/// Where the rows of the relation read in parts come together.
pub(crate) struct Parts<'a> {
    plan: &'a JoinPlan,
    /// The rows of the others, and in its own place the part being joined.
    sets: Vec<RowSet>,
    at: usize,
    given: Given<'a>,
    /// The next part, and how large it is to be.
    next: Vec<u8>,
    size: usize,
    /// The memory of a part, which is `next` and then its set. (The others'
    /// is the executor's to ask for.)
    room: Growth,
}

/// What a read of the relation gave.
type Read = std::io::Result<Vec<u8>>;

impl<'a> Parts<'a> {
    /// `sets`: what was read of each relation; of `at` nothing was.
    pub(crate) fn new(plan: &'a JoinPlan, sets: Vec<Option<RowSet>>, at: usize, to: &'a Arc<RowStream>) -> Parts<'a> {
        let sets: Vec<RowSet> = sets.into_iter().map(|s| s.unwrap_or(RowSet::Rows(Vec::new()))).collect();
        let (budget, charged) = crate::core::cancel::current().map_or((0, 0), |c| (c.memory_budget(), c.charged()));
        let size = part_size(sets.iter().map(RowSet::bytes).sum::<u64>() as usize, budget, charged);
        JOINS.fetch_add(1, Ordering::Relaxed);
        Parts { plan, sets, at, given: Given::new(true, Some(to)), next: Vec::new(), size, room: Growth::in_engine() }
    }

    /// Runs `read`, the scan of the relation, and joins its rows as they
    /// arrive; the statement's answer.
    pub(crate) async fn over<F>(mut self, database: &rclite::Arc<Database>, read: F) -> Result<Vec<u8>, String>
    where
        F: Future<Output = Read>,
    {
        let (rows, chunks, rest) = scanned(database);
        let join = async {
            // Dropped with the last row that is wanted: the scan ends at its
            // next chunk.
            let mut chunks = chunks;
            while let Some(chunk) = chunks.recv().await {
                if !self.put(chunk).await? {
                    return Ok(false);
                }
            }
            Ok::<bool, String>(true)
        };
        let (read, joined) = tokio::join!(rows.clone().over(read), join);
        if !joined? {
            return Ok(self.given.answer());
        }
        // (The scan's own failure: what it put by is not joined for that.)
        let read = read.map_err(|e| e.to_string())?;
        self.over_filed(&rest, read).await
    }

    /// The same of rows that were read already.
    pub(crate) async fn over_waiting(self, waiting: Waiting) -> Result<Vec<u8>, String> {
        let Waiting { rest, rows, room } = waiting;
        drop(room);
        self.over_filed(&rest, rows).await
    }

    /// Joins the rows of `rest` and of `last`, which end the relation.
    async fn over_filed(mut self, rest: &Rest, last: Vec<u8>) -> Result<Vec<u8>, String> {
        // (All of the relation, where no file was to be had.)
        let mut room = Growth::in_engine();
        room.reach(last.capacity() as u64)?;
        for i in 0..rest.len() {
            let chunk = rest.chunk(i).unwrap_or_else(|| Err("a part of a temporary file is missing".to_string()))?;
            if !self.put(chunk).await? {
                return Ok(self.given.answer());
            }
        }
        drop(room);
        if self.put(last).await? {
            self.join().await?;
        }
        Ok(self.given.answer())
    }

    /// Takes `rows`, and joins each part that is full; `false` when no more
    /// are wanted.
    async fn put(&mut self, rows: Vec<u8>) -> Result<bool, String> {
        if self.next.len() + rows.len() <= self.size {
            if self.next.capacity() == 0 {
                self.next = rows;
            } else {
                self.next.extend_from_slice(&rows);
            }
            self.room.reach(self.next.capacity() as u64)?;
            return if self.next.len() == self.size { self.join().await } else { Ok(true) };
        }
        // Beside the parts made of them.
        let mut room = Growth::in_engine();
        room.reach(rows.capacity() as u64)?;
        let mut from = 0;
        let mut to = 0;
        for row in serialized_rows(&rows) {
            turn(A_ROW)?;
            to += row.map_err(unread)?.len();
            if self.next.len() + to - from >= self.size {
                self.next.extend_from_slice(&rows[from..to]);
                from = to;
                if !self.join().await? {
                    return Ok(false);
                }
            }
        }
        self.next.extend_from_slice(&rows[from..]);
        self.room.reach(self.next.capacity() as u64)?;
        Ok(true)
    }

    /// Joins the part there is.
    async fn join(&mut self) -> Result<bool, String> {
        if self.next.is_empty() {
            return Ok(true);
        }
        PARTS.fetch_add(1, Ordering::Relaxed);
        // (Parts that give no rows wait for nobody: others get their turn.)
        turn_async(self.next.len()).await?;
        let part = RowSet::from_serialized(std::mem::take(&mut self.next))?;
        self.room.reach(part.bytes())?;
        self.sets[self.at] = part;
        let wanted = {
            let (plan, sets) = (self.plan, &self.sets);
            let large = is_long(sets);
            let combined = match computing(large, || combine(plan, sets)) {
                Ok(combined) => combined,
                // (A condition over the joined rows: those of the parts before.)
                Err(e) if self.given.ends_at(&e) => return Ok(false),
                Err(e) => return Err(e),
            };
            self.given.add(plan, &combined, large).await?
        };
        // Its memory is the next one's.
        if let RowSet::Serialized { mut bytes, .. } = std::mem::replace(&mut self.sets[self.at], RowSet::Rows(Vec::new())) {
            bytes.clear();
            self.next = bytes;
        }
        Ok(wanted)
    }
}

fn unread(e: std::io::Error) -> String {
    format!("a scanned row could not be read: {e}")
}

/// A stream for one scan of a relation, armed; where its chunks arrive, and
/// where those go that are not waited for.
fn scanned(database: &rclite::Arc<Database>) -> (Arc<RowStream>, tokio::sync::mpsc::Receiver<Vec<u8>>, Arc<Rest>) {
    let rest = Arc::new(Rest::new(database));
    let (rows, chunks) = RowStream::new(Statement::Learned);
    // A join finds its columns by their numbers: more of them do no harm.
    rows.finish_with(Box::new(|chunk: &[u8]| Ok(chunk.to_vec())));
    rows.rest_to(Box::new({
        let rest = rest.clone();
        move |chunk: &[u8]| rest.put(chunk)
    }));
    rows.arm(false);
    (rows, chunks, rest)
}

/// The rows of a relation, most of them in a file.
pub(crate) struct Waiting {
    rest: Arc<Rest>,
    rows: Vec<u8>,
    /// The memory `rows` take.
    room: Growth,
}

impl Waiting {
    /// Runs `read`, the scan of a relation.
    pub(crate) async fn of<F>(database: &rclite::Arc<Database>, read: F) -> Result<Waiting, String>
    where
        F: Future<Output = Read>,
    {
        let (rows, _nobody, rest) = scanned(database);
        rows.wait_no_more();
        let rows = rows.clone().over(read).await.map_err(|e| e.to_string())?;
        let mut room = Growth::in_engine();
        room.reach(rows.capacity() as u64)?;
        Ok(Waiting { rest, rows, room })
    }

    /// Whether they are to stay there: with fewer than `most` they may still
    /// say which rows of another relation are read.
    pub(crate) fn stays(&self, most: u64) -> Result<bool, String> {
        if self.rest.is_empty() {
            return Ok(false);
        }
        let mut count = count_serialized_rows(&self.rows);
        for i in 0..self.rest.len() {
            if count >= most {
                break;
            }
            let chunk = self.chunk(i)?;
            turn(chunk.len())?;
            count += count_serialized_rows(&chunk);
        }
        Ok(count >= most)
    }

    fn chunk(&self, i: usize) -> Result<Vec<u8>, String> {
        self.rest.chunk(i).unwrap_or_else(|| Err("a part of a temporary file is missing".to_string()))
    }

    /// All of them, in memory.
    pub(crate) fn whole(self) -> Result<Vec<u8>, String> {
        let mut out = Vec::new();
        // Until the executor has asked for them as a relation's.
        let mut room = Growth::in_engine();
        for i in 0..self.rest.len() {
            let chunk = self.chunk(i)?;
            turn(chunk.len())?;
            out.extend_from_slice(&chunk);
            room.reach(out.capacity() as u64)?;
        }
        if out.is_empty() {
            return Ok(self.rows);
        }
        out.extend_from_slice(&self.rows);
        room.reach(out.capacity() as u64)?;
        Ok(out)
    }
}

/// The rows the largest other relation has, for [`Waiting::stays`].
pub(crate) async fn most_rows_beside(plan: &JoinPlan, at: usize, database: &rclite::Arc<Database>) -> u64 {
    let mut most = 0;
    for (i, relation) in plan.relations.iter().enumerate() {
        if i != at {
            most = most.max(rows_about(database, &relation.table).await);
        }
    }
    most
}

/// What became of the read of one relation.
pub(crate) enum Side {
    /// Its rows, or why there are none.
    Set(Result<RowSet, String>),
    /// They wait in a file, for the others to be read.
    Waits(Waiting),
    /// It was the last to read, and this is the statement's answer.
    Answer(Vec<u8>),
}

/// How a relation is read in parts.
#[derive(Clone, Copy)]
pub(crate) enum How<'a> {
    /// All the others were read.
    Last(&'a Arc<RowStream>),
    First,
}

/// Runs `read`, the scan of relation `at`: `None`, whole.
pub(crate) async fn read<F>(
    how: Option<How<'_>>,
    plan: &JoinPlan,
    at: usize,
    sets: &mut Vec<Option<RowSet>>,
    database: &rclite::Arc<Database>,
    read: F,
) -> Side
where
    F: Future<Output = Read>,
{
    match how {
        None => Side::Set(read.await.map_err(|e| e.to_string()).and_then(RowSet::from_serialized)),
        Some(How::Last(to)) => {
            let parts = Parts::new(plan, std::mem::take(sets), at, to);
            match Box::pin(parts.over(database, read)).await {
                Ok(answer) => Side::Answer(answer),
                Err(e) => Side::Set(Err(e)),
            }
        }
        Some(How::First) => {
            let waiting = async {
                let waiting = Box::pin(Waiting::of(database, read)).await?;
                let stays = waiting.stays(most_rows_beside(plan, at, database).await)?;
                Ok::<_, String>((stays, waiting))
            };
            match waiting.await {
                Ok((true, waiting)) => Side::Waits(waiting),
                Ok((false, waiting)) => Side::Set(waiting.whole().and_then(RowSet::from_serialized)),
                Err(e) => Side::Set(Err(e)),
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// An error of a later part comes after the rows of those before it, for
    /// who takes them in parts; with no row before it, it is the answer.
    #[tokio::test]
    async fn an_error_after_rows_ends_them() {
        let ends = |own: bool, rows: &'static [u8], error: &'static str| async move {
            let mut given = Given::new(own, None);
            given.answer.extend_from_slice(rows);
            late_error::watching(async { given.ends_at(error) }).await
        };
        assert_eq!(ends(true, &[1], "division by zero").await, (true, Some("division by zero".to_string())));
        assert_eq!(ends(true, &[], "division by zero").await, (false, None));
        assert_eq!(ends(false, &[1], "division by zero").await, (false, None));
        assert_eq!(ends(true, &[1], "57014: canceling statement due to user request").await, (false, None));
    }

    #[test]
    fn a_part_is_as_large_as_the_others_and_fits_the_budget() {
        const MB: usize = 1 << 20;
        assert_eq!(part_size(0, 0, 0), PART);
        assert_eq!(part_size(100 * MB, 0, 0), 100 * MB);
        assert_eq!(part_size(usize::MAX, 0, 0), MOST_PART);
        assert_eq!(part_size(60 * MB, 100 * MB as u64, 60 * MB as u64), 100 * MB / 8);
        assert_eq!(part_size(60 * MB, 1000 * MB as u64, 60 * MB as u64), 60 * MB);
        assert_eq!(part_size(0, MB as u64, 2 * MB as u64), CHUNK);
    }
}
