//! What a prepared transaction needs again after a restart and only memory
//! held: its locks, in a Raft group its captured changes, and under statement
//! replication its statements. One file per
//! transaction beside `rdb_prepared`, `rdb_prepared.<id>`, written and
//! synced before the transaction's line is, removed after it. Its name
//! becomes durable with the sync of the directory that ends the write of
//! `rdb_prepared`, which `PREPARE TRANSACTION` waits for. A server older than
//! 1.2.10 does not look at it.

use std::io::{self, Write};
use std::path::{Path, PathBuf};

use crate::core::mvcc::TxId;
use crate::core::mvcc::row_locks::{HeldKey, HeldLocks};
use crate::core::mvcc::table_locks::TableMode;

const MAGIC: &[u8; 8] = b"RDBPREP1";
const PREFIX: &str = "rdb_prepared.";

#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub(super) struct Kept {
    pub locks: HeldLocks,
    /// The certified snapshot (`u64::MAX`: none) and the changes, as
    /// `shard::capture::encode` writes them; `None` when no Raft group ran.
    pub changes: Option<(u64, Vec<u8>)>,
    /// Its statements and their tables, for the replication peers
    /// (`Replication::copy_capture`); `None` when replication was off.
    pub statements: Option<(Vec<String>, Vec<String>)>,
}

pub(super) fn path(dir: &Path, tx: TxId) -> PathBuf {
    dir.join(format!("{PREFIX}{tx}"))
}

/// Written and synced; the caller syncs the directory.
pub(super) fn write(dir: &Path, tx: TxId, kept: &Kept) -> io::Result<()> {
    let mut file = std::fs::File::create(path(dir, tx))?;
    file.write_all(&encode(kept))?;
    file.sync_all()
}

/// `None` when there is no file; an error for one that does not read whole.
pub(super) fn read(dir: &Path, tx: TxId) -> io::Result<Option<Kept>> {
    let path = path(dir, tx);
    let bytes = match std::fs::read(&path) {
        Ok(bytes) => bytes,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(io::Error::new(e.kind(), format!("{}: {e}", path.display()))),
    };
    decode(&bytes).map(Some).ok_or_else(|| io::Error::other(format!("{}: damaged", path.display())))
}

pub(super) fn remove(dir: &Path, tx: TxId) {
    let path = path(dir, tx);
    if let Err(e) = std::fs::remove_file(&path)
        && e.kind() != io::ErrorKind::NotFound
    {
        log::warn!("{}: could not be removed: {e}", path.display());
    }
}

/// Removes the files of transactions that are not in `prepared`: what a
/// crash inside a PREPARE or before the end of an outcome left.
pub(super) fn remove_others(dir: &Path, prepared: &[TxId]) {
    let Ok(entries) = std::fs::read_dir(dir) else { return };
    for entry in entries.flatten() {
        let name = entry.file_name();
        let tx = name.to_str().and_then(|n| n.strip_prefix(PREFIX)).and_then(|n| n.parse::<TxId>().ok());
        if let Some(tx) = tx.filter(|tx| !prepared.contains(tx)) {
            remove(dir, tx);
        }
    }
}

fn put(out: &mut Vec<u8>, bytes: &[u8]) {
    out.extend_from_slice(&(bytes.len() as u32).to_le_bytes());
    out.extend_from_slice(bytes);
}

fn encode(kept: &Kept) -> Vec<u8> {
    let count = |out: &mut Vec<u8>, n: usize| out.extend_from_slice(&(n as u32).to_le_bytes());
    let mut out = MAGIC.to_vec();
    count(&mut out, kept.locks.tables.len());
    for (table, mode) in &kept.locks.tables {
        out.push(*mode as u8);
        put(&mut out, table.as_bytes());
    }
    count(&mut out, kept.locks.rows.len());
    for row in &kept.locks.rows {
        out.push(u8::from(row.referenced) | u8::from(row.exclusive) << 1);
        put(&mut out, row.name.as_bytes());
        put(&mut out, &row.key);
    }
    count(&mut out, kept.locks.marks.len());
    for (table, key) in &kept.locks.marks {
        put(&mut out, table.as_bytes());
        put(&mut out, key);
    }
    count(&mut out, kept.locks.table_marks.len());
    for table in &kept.locks.table_marks {
        put(&mut out, table.as_bytes());
    }
    out.push(u8::from(kept.changes.is_some()));
    if let Some((snapshot, changes)) = &kept.changes {
        out.extend_from_slice(&snapshot.to_le_bytes());
        out.extend_from_slice(&(changes.len() as u64).to_le_bytes());
        out.extend_from_slice(changes);
    }
    // Last, and only when there are any: a file without them ends here.
    if let Some((statements, tables)) = &kept.statements {
        for list in [statements, tables] {
            count(&mut out, list.len());
            for text in list {
                put(&mut out, text.as_bytes());
            }
        }
    }
    let sum = crc32fast::hash(&out);
    out.extend_from_slice(&sum.to_le_bytes());
    out
}

fn decode(bytes: &[u8]) -> Option<Kept> {
    let (body, sum) = bytes.split_at_checked(bytes.len().checked_sub(4)?)?;
    if crc32fast::hash(body).to_le_bytes() != *sum {
        return None;
    }
    let mut at = Reader(body.strip_prefix(MAGIC.as_slice())?);
    let mut kept = Kept::default();
    for _ in 0..at.count()? {
        let mode = *TableMode::ALL.get(at.byte()? as usize)?;
        kept.locks.tables.push((at.text()?, mode));
    }
    for _ in 0..at.count()? {
        let bits = at.byte()?;
        kept.locks.rows.push(HeldKey {
            referenced: bits & 1 != 0,
            exclusive: bits & 2 != 0,
            name: at.text()?,
            key: at.bytes()?.to_vec(),
        });
    }
    for _ in 0..at.count()? {
        kept.locks.marks.push((at.text()?, at.bytes()?.to_vec()));
    }
    for _ in 0..at.count()? {
        kept.locks.table_marks.push(at.text()?);
    }
    if at.byte()? != 0 {
        let snapshot = at.long()?;
        let len = usize::try_from(at.long()?).ok()?;
        kept.changes = Some((snapshot, at.take(len)?.to_vec()));
    }
    if !at.0.is_empty() {
        let mut list = || (0..at.count()?).map(|_| at.text()).collect::<Option<Vec<String>>>();
        kept.statements = Some((list()?, list()?));
    }
    at.0.is_empty().then_some(kept)
}

struct Reader<'a>(&'a [u8]);

impl<'a> Reader<'a> {
    fn take(&mut self, n: usize) -> Option<&'a [u8]> {
        let (head, rest) = self.0.split_at_checked(n)?;
        self.0 = rest;
        Some(head)
    }
    fn byte(&mut self) -> Option<u8> {
        self.take(1).map(|b| b[0])
    }
    fn count(&mut self) -> Option<u32> {
        Some(u32::from_le_bytes(self.take(4)?.try_into().ok()?))
    }
    fn long(&mut self) -> Option<u64> {
        Some(u64::from_le_bytes(self.take(8)?.try_into().ok()?))
    }
    fn bytes(&mut self) -> Option<&'a [u8]> {
        let n = self.count()? as usize;
        self.take(n)
    }
    fn text(&mut self) -> Option<String> {
        String::from_utf8(self.bytes()?.to_vec()).ok()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn kept() -> Kept {
        Kept {
            locks: HeldLocks {
                tables: vec![("par".into(), TableMode::RowExclusive), ("ch".into(), TableMode::Share)],
                rows: vec![
                    HeldKey { referenced: true, exclusive: false, name: "par\0id".into(), key: vec![1, 0, 0, 0] },
                    HeldKey { referenced: false, exclusive: true, name: "par".into(), key: vec![] },
                ],
                marks: vec![("par".into(), b"\0\n\xff".to_vec())],
                table_marks: vec!["ch".into()],
            },
            changes: Some((u64::MAX, vec![9; 300])),
            statements: Some((vec!["INSERT INTO par VALUES (1)".into(), "é".into()], vec!["par".into()])),
        }
    }

    #[test]
    fn what_is_kept_reads_back_and_a_torn_file_does_not() {
        let none = Some((vec![], vec![]));
        let without = Kept { statements: None, ..kept() };
        for kept in [kept(), Kept::default(), Kept { changes: None, ..kept() }, without, Kept { statements: none, ..Kept::default() }] {
            let bytes = encode(&kept);
            assert_eq!(decode(&bytes).as_ref(), Some(&kept));
            for cut in 0..bytes.len() {
                assert!(decode(&bytes[..cut]).is_none(), "cut at {cut}");
            }
        }
    }

    #[test]
    fn only_files_of_ended_transactions_are_removed() {
        let dir = tempfile::tempdir().unwrap();
        for tx in [7, 8] {
            write(dir.path(), tx, &kept()).unwrap();
        }
        for other in ["rdb_prepared", "rdb_prepared.tmp"] {
            std::fs::write(dir.path().join(other), b"x").unwrap();
        }
        remove_others(dir.path(), &[8]);
        assert_eq!(read(dir.path(), 7).unwrap(), None);
        assert_eq!(read(dir.path(), 8).unwrap(), Some(kept()));
        assert!(dir.path().join("rdb_prepared").exists() && dir.path().join("rdb_prepared.tmp").exists());
        std::fs::write(path(dir.path(), 8), b"RDBPREP1").unwrap();
        assert!(read(dir.path(), 8).is_err());
    }
}
