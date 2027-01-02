//! The messages of a query's reply, kept until they are read, in their order.
//!
//! An `INSERT … SELECT` into a table with triggers, or into a columnar one,
//! reads all of its rows before it writes the first: the query may read the
//! table that is written. In one buffer they were the whole result in memory.
//! The first [`BLOCK`] bytes are kept there now, and what comes after them in
//! a file without a name (`result_rest`).
//!
//! The rows of a MySQL client's cursor wait here too until it fetches them,
//! and those of a SQL Server result until the scale of its numbers is known.
//! So do those of a portal that is read some at a time (`portal_rest`).

use std::collections::VecDeque;
use std::io;

use rclite::Arc;
use tokio::io::AsyncReadExt;

use super::SessionState;
use super::result_rest::Rest;
use super::trigger_exec::wire_onward;
use crate::core::database::Database;

/// Bytes of messages kept together, in memory or as one piece of the file.
const BLOCK: usize = 1 << 20;
/// Bytes of the reply on their way from the query at a time.
const PIPE: usize = 256 << 10;

enum Block {
    Memory(Vec<u8>),
    /// This piece of the file.
    File(usize),
}

/// See the module docs. Messages may be added while others are read.
pub(crate) struct HeldWire {
    rest: Rest,
    blocks: VecDeque<Block>,
    filling: Vec<u8>,
    /// The block being read, and how far it is.
    block: Vec<u8>,
    at: usize,
    /// Messages not read yet.
    left: usize,
    /// How many values the first row has.
    width: Option<usize>,
    /// The `RowDescription` of a query's rows.
    description: Vec<u8>,
    /// Bytes of the blocks there was no file for.
    in_memory: u64,
    room: crate::core::large_memory::Growth,
    /// See [`Self::keep_all`], and the memory its blocks were given.
    keeps_all: bool,
    given: Vec<crate::core::large_memory::Room>,
}

/// Where a write puts the messages of its reply, which waits until all of it
/// is done.
pub(super) trait Reply: Send {
    fn put(&mut self, message: &[u8]) -> Result<(), String>;
}

/// In memory, on the statement's account.
impl Reply for Vec<u8> {
    fn put(&mut self, message: &[u8]) -> Result<(), String> {
        crate::core::cancel::charge(message.len() as u64).map_err(|e| e.as_str().to_string())?;
        self.extend_from_slice(message);
        Ok(())
    }
}

impl Reply for HeldWire {
    fn put(&mut self, message: &[u8]) -> Result<(), String> {
        self.push(message)
    }
}

impl HeldWire {
    pub(crate) fn new(database: &Arc<Database>) -> HeldWire {
        HeldWire {
            rest: Rest::new(database),
            blocks: VecDeque::new(),
            filling: Vec::new(),
            block: Vec::new(),
            at: 0,
            left: 0,
            width: None,
            description: Vec::new(),
            in_memory: 0,
            room: Default::default(),
            keeps_all: false,
            given: Vec::new(),
        }
    }

    /// Refuses no message for the memory it takes where there is no file: for
    /// the reply of a write, which is done by the time it is told.
    pub(super) fn keep_all(&mut self) {
        self.keeps_all = true;
    }

    /// The rows of `sql`, whose tables are named by their own names.
    /// `as_caller`: the text is the client's still.
    pub(super) async fn of_query(
        database: &Arc<Database>,
        state: &mut SessionState,
        sql: &str,
        as_caller: bool,
    ) -> io::Result<Result<HeldWire, String>> {
        let mut held = HeldWire::new(database);
        let (to, mut from) = tokio::io::duplex(PIPE);
        let ran = Box::pin(wire_onward(database, state, sql, &[], as_caller, to));
        let kept = async {
            let mut read: Vec<u8> = Vec::with_capacity(16 << 10);
            let mut kept = Ok(());
            // `Ok(0)`: the query's end of the pipe is gone. After a failure
            // the rest is read all the same, so that the query can end.
            while from.read_buf(&mut read).await? > 0 {
                let mut at = 0;
                while let Some(message) = whole(&read[at..]) {
                    at += message.len();
                    if kept.is_ok() && message[0] == b'D' {
                        kept = held.push(message);
                    } else if message[0] == b'T' && held.description.is_empty() {
                        held.description = message.to_vec();
                    }
                }
                read.drain(..at);
            }
            Ok::<_, io::Error>(kept)
        };
        let (ran, kept) = tokio::join!(ran, kept);
        // The query's own error first: its rows end where it failed.
        if let Err(e) = ran? {
            return Ok(Err(e));
        }
        Ok(kept?.map(|()| held))
    }

    /// Adds `message`, its tag and length first.
    pub(super) fn push(&mut self, message: &[u8]) -> Result<(), String> {
        if self.width.is_none() {
            self.width = message.get(5..7).map(|n| u16::from_be_bytes([n[0], n[1]]) as usize);
        }
        self.filling.extend_from_slice(message);
        self.added()
    }

    /// Adds the row whose message, without its tag and length, is `body`.
    #[cfg(any(feature = "mysql_wire", feature = "mssql_wire", test))]
    pub(crate) fn push_row(&mut self, body: &[u8]) -> Result<(), String> {
        if self.width.is_none() {
            self.width = body.get(..2).map(|n| u16::from_be_bytes([n[0], n[1]]) as usize);
        }
        self.filling.push(b'D');
        self.filling.extend_from_slice(&((body.len() + 4) as u32).to_be_bytes());
        self.filling.extend_from_slice(body);
        self.added()
    }

    /// Counts the message put into `filling`, and files a full block.
    fn added(&mut self) -> Result<(), String> {
        self.left += 1;
        if self.filling.len() < BLOCK {
            return Ok(());
        }
        let block = std::mem::take(&mut self.filling);
        if self.rest.put(&block) {
            self.blocks.push_back(Block::File(self.rest.len() - 1));
            return Ok(());
        }
        if self.keeps_all {
            // Counted where the server has room, and kept where it has none.
            // (Not on the statement's account, whose budget would end it.)
            self.given.extend(crate::core::large_memory::take_now(block.len() as u64));
            self.blocks.push_back(Block::Memory(block));
            return Ok(());
        }
        self.in_memory += block.len() as u64;
        self.room.reach(self.in_memory)?;
        self.blocks.push_back(Block::Memory(block));
        Ok(())
    }

    pub(crate) fn left(&self) -> usize {
        self.left
    }

    /// How many values the first row has; `None` where there was no row.
    pub(super) fn width(&self) -> Option<usize> {
        self.width
    }

    /// The names of a query's columns, and their types' OIDs.
    pub(super) fn columns(&self) -> (Vec<String>, Vec<u32>) {
        let read = super::trigger_exec::decode(&self.description);
        (read.names, read.types)
    }

    /// The values of the next row; `None` after the last.
    pub(super) fn next_row(&mut self) -> Result<Option<Vec<Option<String>>>, String> {
        let text = |value: Option<&[u8]>| value.map(|v| String::from_utf8_lossy(v).into_owned());
        Ok(self.next()?.map(|row| super::copy::data_row_fields(row).into_iter().map(text).collect()))
    }

    /// The next message; `None` after the last there is now.
    pub(crate) fn next(&mut self) -> Result<Option<&[u8]>, String> {
        if !self.has_next()? {
            return Ok(None);
        }
        let len = whole(&self.block[self.at..]).map(<[u8]>::len).ok_or("a message kept in a temporary file is damaged")?;
        self.at += len;
        self.left = self.left.saturating_sub(1);
        Ok(Some(&self.block[self.at - len..self.at]))
    }

    /// The tag of the message [`Self::next`] gives.
    pub(super) fn next_tag(&mut self) -> Result<Option<u8>, String> {
        Ok(if self.has_next()? { self.block.get(self.at).copied() } else { None })
    }

    /// Lets go of every message.
    pub(super) fn clear(&mut self) {
        self.blocks.clear();
        self.filling = Vec::new();
        self.block = Vec::new();
        self.at = 0;
        self.left = 0;
        self.in_memory = 0;
        self.room = Default::default();
        self.given = Vec::new();
    }

    /// Reads the block of the next message, if there is one.
    fn has_next(&mut self) -> Result<bool, String> {
        while self.at >= self.block.len() {
            self.block = match self.blocks.pop_front() {
                Some(Block::Memory(block)) => block,
                Some(Block::File(i)) => {
                    self.rest.chunk(i).unwrap_or_else(|| Err("a part of a temporary file is missing".to_string()))?
                }
                None if self.filling.is_empty() => return Ok(false),
                None => std::mem::take(&mut self.filling),
            };
            self.at = 0;
        }
        Ok(true)
    }
}

/// The message at the start of `bytes`, if all of it is there.
pub(super) fn whole(bytes: &[u8]) -> Option<&[u8]> {
    let size = bytes.get(1..5)?;
    bytes.get(..1 + u32::from_be_bytes([size[0], size[1], size[2], size[3]]) as usize).filter(|m| m.len() >= 5)
}

/// Writes `values` as the message of a row, which `copy::data_row_fields`
/// takes apart.
pub(super) fn row_message<'v>(values: impl ExactSizeIterator<Item = Option<&'v str>>) -> Vec<u8> {
    let mut out = vec![b'D', 0, 0, 0, 0];
    out.extend_from_slice(&(values.len() as u16).to_be_bytes());
    for value in values {
        match value {
            None => out.extend_from_slice(&(-1i32).to_be_bytes()),
            Some(text) => {
                out.extend_from_slice(&(text.len() as i32).to_be_bytes());
                out.extend_from_slice(text.as_bytes());
            }
        }
    }
    let size = (out.len() - 1) as u32;
    out[1..5].copy_from_slice(&size.to_be_bytes());
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    fn text(message: &[u8]) -> Vec<Option<String>> {
        let fields = super::super::copy::data_row_fields(message);
        fields.into_iter().map(|v| v.map(|v| String::from_utf8_lossy(v).into_owned())).collect()
    }

    /// Rows come back in the order they were added, also those added while
    /// others are read; most of them from the file.
    #[tokio::test]
    async fn rows_are_read_in_the_order_they_were_added() {
        let db = crate::replication::test_support::in_memory_database().await;
        let mut held = HeldWire::new(&db);
        assert_eq!(held.next(), Ok(None));
        let pad = "p".repeat(100_000);
        let row = |n: usize| row_message([Some(n.to_string().as_str()), None, Some(pad.as_str())].into_iter());
        for n in 0..50 {
            held.push(&row(n)).unwrap();
        }
        assert_eq!((held.left(), held.width()), (50, Some(3)));
        assert!(held.rest.len() >= 3, "nothing went to a file");
        for n in 0..70 {
            if n < 20 {
                held.push(&row(50 + n)).unwrap();
            }
            let read = text(held.next().unwrap().expect("a row"));
            assert_eq!(read, [Some(n.to_string()), None, Some(pad.clone())]);
        }
        assert_eq!(held.next(), Ok(None));
        assert_eq!(held.left(), 0);
    }

    #[tokio::test]
    async fn a_row_added_by_its_body_is_the_same_message() {
        let db = crate::replication::test_support::in_memory_database().await;
        let mut held = HeldWire::new(&db);
        let row = row_message([Some("a"), None].into_iter());
        held.push_row(&row[5..]).unwrap();
        held.push(&row).unwrap();
        assert_eq!((held.left(), held.width()), (2, Some(2)));
        assert_eq!(held.next(), Ok(Some(&row[..])));
        assert_eq!(held.next(), Ok(Some(&row[..])));
        assert_eq!(held.next(), Ok(None));
    }

    #[test]
    fn a_message_cut_short_is_not_whole() {
        let row = row_message([Some("a")].into_iter());
        assert_eq!(whole(&row), Some(&row[..]));
        assert_eq!(whole(&row[..row.len() - 1]), None);
        assert_eq!(whole(&[b'D', 0, 0]), None);
        assert_eq!(whole(&[b'D', 0, 0, 0, 0]), None);
    }
}
