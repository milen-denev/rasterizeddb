//! A query's rows as a statement that stores them holds them: serialized, as
//! the engine answered them, and decoded some at a time.
//!
//! `INSERT … SELECT`, `CREATE TABLE … AS` and a `WITH` item read all of their
//! rows before they write the first (PostgreSQL does too: the query may read
//! the table that is written). A decoded row takes over a kilobyte whatever
//! is in it, and a million of them more memory than many servers have. As
//! serialized, a row of three numbers takes some seventy bytes.

use std::borrow::Cow;

use crate::core::db_type::DbType;
use crate::core::large_memory::Growth;
use crate::core::row::row::{Row, count_serialized_rows, serialized_cells, serialized_rows};

/// The most rows decoded at once.
const PIECE_ROWS: usize = 1000;
/// And the most serialized bytes of them, or one row that has more: wide
/// rows are held as text too while they are written.
const PIECE_BYTES: usize = 1 << 20;

/// How many [`SmallPieces`] there are.
#[cfg(test)]
static SMALL: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);

/// While one lives, a piece is of three rows at most, so that a test needs
/// few rows to have several pieces. (Of every statement in the process: what
/// it answers is the same.)
#[cfg(test)]
pub(crate) struct SmallPieces;

#[cfg(test)]
impl SmallPieces {
    pub(crate) fn new() -> Self {
        SMALL.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        SmallPieces
    }
}

#[cfg(test)]
impl Drop for SmallPieces {
    fn drop(&mut self) {
        SMALL.fetch_sub(1, std::sync::atomic::Ordering::SeqCst);
    }
}

/// The most rows of one piece.
pub(crate) fn piece_rows() -> usize {
    #[cfg(test)]
    if SMALL.load(std::sync::atomic::Ordering::SeqCst) > 0 {
        return 3;
    }
    PIECE_ROWS
}

/// The rows of one answer, read once from the first to the last.
pub(crate) struct HeldRows {
    rows: Held,
    /// The memory the statement has asked for: for these rows, and for what
    /// it makes of them ([`Self::reach`]).
    room: Growth,
}

enum Held {
    /// An answer as the engine gives it, its tag first.
    Answer { bytes: Vec<u8>, at: usize },
    /// Rows no scan gave: those of a query without a `FROM`.
    Rows { rows: Vec<Row>, at: usize },
}

fn unread(e: std::io::Error) -> String {
    format!("subquery result could not be read: {e}")
}

impl HeldRows {
    /// The rows of `answer`, a result set with its tag; `53200` when the
    /// server has no room to keep them.
    pub(crate) fn of_answer(answer: Vec<u8>) -> Result<Self, String> {
        let mut held = HeldRows { rows: Held::Answer { bytes: answer, at: 1 }, room: Growth::default() };
        held.reach(0)?;
        Ok(held)
    }

    pub(crate) fn of_rows(rows: Vec<Row>) -> Self {
        HeldRows { rows: Held::Rows { rows, at: 0 }, room: Growth::default() }
    }

    /// Asked with the bytes the statement holds beside the rows, before they
    /// grow further.
    pub(crate) fn reach(&mut self, beside: u64) -> Result<(), String> {
        let rows = match &self.rows {
            Held::Answer { bytes, .. } => bytes.len(),
            Held::Rows { rows, .. } => rows.len() * std::mem::size_of::<Row>(),
        };
        self.room.reach(rows as u64 + beside)
    }

    /// Whether every row was read.
    pub(crate) fn is_done(&self) -> bool {
        match &self.rows {
            Held::Answer { bytes, at } => *at >= bytes.len(),
            Held::Rows { rows, at } => *at >= rows.len(),
        }
    }

    /// How many rows there are, those read included.
    pub(crate) fn count(&self) -> u64 {
        match &self.rows {
            Held::Answer { bytes, .. } => count_serialized_rows(bytes.get(1..).unwrap_or_default()),
            Held::Rows { rows, .. } => rows.len() as u64,
        }
    }

    /// The next row.
    pub(crate) fn next_row(&mut self) -> Result<Option<Row>, String> {
        match &mut self.rows {
            Held::Answer { bytes, at } => {
                let Some(row) = serialized_rows(bytes.get(*at..).unwrap_or_default()).next() else { return Ok(None) };
                let row = row.map_err(unread)?;
                *at += row.len();
                Row::decode(row).map(Some).map_err(unread)
            }
            Held::Rows { rows, at } => {
                let row = rows.get_mut(*at).map(std::mem::take);
                *at += usize::from(row.is_some());
                Ok(row)
            }
        }
    }

    /// The next rows, as many as are held decoded at once; none after the
    /// last.
    pub(crate) fn next_piece(&mut self) -> Result<Vec<Row>, String> {
        let most = piece_rows();
        let mut piece = Vec::new();
        let mut bytes = 0usize;
        while piece.len() < most && bytes < PIECE_BYTES {
            let Some(row) = self.next_row()? else { break };
            bytes += row.columns.iter().map(|c| c.data.len() + 17).sum::<usize>();
            piece.push(row);
        }
        Ok(piece)
    }

    /// Few of the rows, in their order, that tell of the first `width`
    /// columns what all of them do: the type of a column's first value, the
    /// element types of its arrays, and whether a decimal says its own scale
    /// (`cte::relation_columns`). Asked before the first row is read.
    pub(crate) fn telling(&self, width: usize) -> Result<Cow<'_, [Row]>, String> {
        let bytes = match &self.rows {
            Held::Rows { rows, .. } => return Ok(Cow::Borrowed(rows.as_slice())),
            Held::Answer { bytes, .. } => bytes,
        };
        let mut told: Vec<Vec<(u8, i32)>> = vec![Vec::new(); width];
        let mut out = Vec::new();
        for (n, row) in serialized_rows(bytes.get(1..).unwrap_or_default()).enumerate() {
            if n % 4096 == 4095
                && let Some(reason) = crate::core::cancel::tripped()
            {
                return Err(reason.eval_error().as_str().to_string());
            }
            let row = row.map_err(unread)?;
            // (The first row says how many columns there are.)
            let mut tells = out.is_empty();
            for (cell, told) in serialized_cells(row).map_err(unread)?.zip(told.iter_mut()) {
                let cell = cell.map_err(unread)?;
                if cell.column_type == DbType::NULL {
                    continue;
                }
                let kind = (cell.column_type.to_byte(), told_by(&cell.column_type, cell.data));
                if !told.contains(&kind) {
                    told.push(kind);
                    tells = true;
                }
            }
            if tells {
                out.push(Row::decode(row).map_err(unread)?);
            }
        }
        Ok(Cow::Owned(out))
    }
}

/// What a value tells of its column beside its type.
fn told_by(column_type: &DbType, data: &[u8]) -> i32 {
    use crate::core::value_codec::{decode_array, split_decimal_cell};
    match column_type {
        // (A scan reports an array as the string it is stored as.)
        DbType::STRING | DbType::ARRAY => match decode_array(data) {
            None => -1,
            Some((_, elements)) if elements.is_empty() => -2,
            Some((element, _)) => element,
        },
        DbType::DECIMAL => match split_decimal_cell(data) {
            Some((_, None)) => 0,
            Some((_, Some(_))) => 1,
            None => 1 + i32::from(super::wide_numeric::is_wide_cell(data)),
        },
        _ => 0,
    }
}
