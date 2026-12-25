//! The rows an `UPDATE` or `DELETE` changed, kept for its `RETURNING` list
//! and the checks that follow it.
//!
//! Serialized, as an answer is: a decoded row takes over a kilobyte whatever
//! is in it. Past a [`BLOCK`] of them they go to a file without a name, and
//! are read back a piece at a time.

use rclite::Arc;

use super::row::{Row, serialized_rows};
use crate::core::database::Database;
use crate::core::rql::row_pieces::piece_rows;
use crate::pgwire::result_rest::Rest;

/// The bytes of rows that go to the file together.
const BLOCK: usize = 1 << 20;

/// The most bytes of rows decoded at once, or one row that has more.
const PIECE_BYTES: usize = 1 << 20;

/// See the module docs.
#[derive(Default)]
pub struct WrittenRows {
    /// Whose files these are; without one they stay in memory.
    of: Option<Arc<Database>>,
    /// A partition's rows are a part of their own.
    parts: Vec<Part>,
}

#[derive(Default)]
struct Part {
    /// What comes before `held`.
    filed: Option<Rest>,
    held: Vec<u8>,
    /// The file took no more.
    full: bool,
}

/// How far the rows were read ([`WrittenRows::next_piece`]).
#[derive(Default)]
pub(crate) struct Place {
    part: usize,
    /// The part's chunks read from its file, and the last of them.
    chunks: usize,
    chunk: Vec<u8>,
    /// Into `chunk`, and into what the part holds.
    in_chunk: usize,
    in_held: usize,
}

impl WrittenRows {
    pub(crate) fn of(database: &Arc<Database>) -> WrittenRows {
        WrittenRows { of: Some(database.clone()), parts: Vec::new() }
    }

    /// Keeps `row`, and says how many bytes it takes in the answer that is
    /// made of these. `undone`: whether the write is, should it fail after
    /// this. One that is not must not depend on a file to be read.
    pub(crate) fn push(&mut self, row: &Row, undone: bool) -> u64 {
        if self.parts.is_empty() {
            self.parts.push(Part::default());
        }
        let Some(part) = self.parts.last_mut() else { return 0 };
        let before = part.held.len();
        row.extend_serialized(&mut part.held);
        let bytes = part.held.len() - before;
        if part.held.len() >= BLOCK
            && undone
            && !part.full
            && let Some(database) = &self.of
        {
            if part.filed.get_or_insert_with(|| Rest::new(database)).put(&part.held) {
                part.held.clear();
                #[cfg(test)]
                BLOCKS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            } else {
                part.full = true;
            }
        }
        bytes as u64
    }

    pub(crate) fn clear(&mut self) {
        self.parts.clear();
    }

    /// Adds the rows of `more` after these.
    pub(crate) fn append(&mut self, more: WrittenRows) {
        self.parts.extend(more.parts);
    }

    /// The next rows, as many as are held decoded at once; none after the
    /// last.
    pub(crate) fn next_piece(&self, place: &mut Place) -> Result<Vec<Row>, String> {
        let mut piece = Vec::new();
        let mut bytes = 0;
        while let Some(part) = self.parts.get(place.part) {
            if take(&place.chunk, &mut place.in_chunk, &mut piece, &mut bytes)? {
                return Ok(piece);
            }
            if let Some(chunk) = part.filed.as_ref().and_then(|filed| filed.chunk(place.chunks)) {
                place.chunk = chunk?;
                place.in_chunk = 0;
                place.chunks += 1;
                continue;
            }
            if take(&part.held, &mut place.in_held, &mut piece, &mut bytes)? {
                return Ok(piece);
            }
            *place = Place { part: place.part + 1, ..Place::default() };
        }
        Ok(piece)
    }
}

/// Decodes rows of `from` at `at` into `piece`; whether that is full.
fn take(from: &[u8], at: &mut usize, piece: &mut Vec<Row>, bytes: &mut usize) -> Result<bool, String> {
    let unread = |e: std::io::Error| format!("a written row could not be read: {e}");
    for row in serialized_rows(from.get(*at..).unwrap_or_default()) {
        if piece.len() >= piece_rows() || *bytes >= PIECE_BYTES {
            return Ok(true);
        }
        let row = row.map_err(unread)?;
        piece.push(Row::decode(row).map_err(unread)?);
        *at += row.len();
        *bytes += row.len();
    }
    Ok(false)
}

/// Blocks that went to a file.
#[cfg(test)]
pub(crate) static BLOCKS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

#[cfg(test)]
mod tests {
    use super::*;
    use crate::core::db_type::DbType;
    use crate::core::row::row::Column;

    fn row(n: u32) -> Row {
        let mut data = crate::memory_pool::MEMORY_POOL.acquire(4);
        data.into_slice_mut().copy_from_slice(&n.to_le_bytes());
        let mut columns = crate::core::row::row::RowColumns::new();
        columns.push(Column { schema_id: 7, data, column_type: DbType::U32 });
        Row { position: 0, columns, length: 0 }
    }

    fn read(rows: &WrittenRows) -> Vec<u32> {
        let (mut place, mut out) = (Place::default(), Vec::new());
        loop {
            let piece = rows.next_piece(&mut place).unwrap();
            if piece.is_empty() {
                return out;
            }
            assert!(piece.len() <= piece_rows());
            out.extend(piece.iter().map(|r| u32::from_le_bytes(r.columns[0].data.into_slice().try_into().unwrap())));
        }
    }

    #[tokio::test]
    async fn rows_come_back_in_their_order_from_memory_and_file() {
        let db = crate::replication::test_support::in_memory_database().await;
        let (mut all, mut other) = (WrittenRows::of(&db), WrittenRows::of(&db));
        assert_eq!(read(&all), Vec::<u32>::new());
        let blocks = BLOCKS.load(std::sync::atomic::Ordering::Relaxed);
        for n in 0..100_000 {
            assert!(all.push(&row(n), true) > 4);
        }
        assert!(BLOCKS.load(std::sync::atomic::Ordering::Relaxed) > blocks);
        assert!(all.parts[0].held.len() < BLOCK);
        // Of a write that cannot be undone all stays in memory.
        for n in 100_000..160_000 {
            other.push(&row(n), false);
        }
        assert!(other.parts[0].filed.is_none());
        all.append(WrittenRows::of(&db));
        all.append(other);
        assert_eq!(read(&all), (0..160_000).collect::<Vec<_>>());
        assert_eq!(read(&all).len(), 160_000, "read again");
        all.clear();
        assert_eq!(read(&all), Vec::<u32>::new());
    }
}
