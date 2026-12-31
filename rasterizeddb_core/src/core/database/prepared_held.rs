//! What a prepared transaction needs again after a restart and only memory
//! held: its locks, in a Raft group its captured changes, under statement
//! replication its statements, of a serializable one what it read and wrote
//! (`mvcc::ssi`), and what its commit adds to the ledger chain. One file per
//! transaction beside `rdb_prepared`, `rdb_prepared.<id>`, written and
//! synced before the transaction's line is, removed after it. Its name
//! becomes durable with the sync of the directory that ends the write of
//! `rdb_prepared`, which `PREPARE TRANSACTION` waits for. A server older than
//! 1.3.0 does not look at it.
//!
//! The first builds of 1.3.0 wrote it without a word on isolation, or on
//! whether it wrote ([`OLD_MAGIC`]). Such a transaction is taken for a
//! serializable one that read every table it locked and wrote those it did not
//! only read: at worst others are told to try again.
//!
//! After that comes the role that prepared it ([`Kept::by`]), which the file
//! keeps once the group has ended the transaction, too, and last the ledger's
//! part ([`Kept::ledger`]), after an empty role where that is not known. A
//! file ends before what it has none of. Earlier builds of 1.3.0 wrote
//! neither, and read no file that has one.

use std::collections::HashSet;
use std::io::{self, Write};
use std::path::{Path, PathBuf};

use crate::core::mvcc::TxId;
use crate::core::mvcc::row_locks::{HeldKey, HeldLocks};
use crate::core::mvcc::ssi::{Access, Key, Touched};
use crate::core::mvcc::table_locks::TableMode;

const MAGIC: &[u8; 8] = b"RDBPREP2";
const OLD_MAGIC: &[u8; 8] = b"RDBPREP1";
/// In the place of all that, once the Raft group ended the transaction: this,
/// a byte, 1 for committed, and the role that prepared it ([`note_ended`]).
const ENDED: &[u8; 8] = b"RDBPEND1";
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
    /// The replication clock at its PREPARE; 0 where that is not known.
    pub at: u64,
    /// Whether it wrote a row (`TransactionManager::wrote_family`): the peers
    /// miss nothing of one that only locked some.
    pub wrote: bool,
    /// What it read and wrote, of a serializable one (`Ssi::touched`).
    pub touched: Option<Vec<Touched>>,
    /// The role that prepared it, which may end it; `None` where that is not
    /// known.
    pub by: Option<String>,
    /// What its commit adds to the ledger chain, as the ledger hooks write it
    /// (`LedgerHooks::copy_pending`); `None` when it wrote no such table. Not
    /// chained at the PREPARE: an entry stays for good, also that of a
    /// transaction that is rolled back.
    pub ledger: Option<Vec<u8>>,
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

/// Writes down, durable on return, that the Raft group ended `tx`, whose
/// line stays until it is asked how: its outcome by its id is forgotten in
/// time. In a file of another name first: until it is there, what it keeps is.
pub(super) fn note_ended(dir: &Path, tx: TxId, committed: bool) -> io::Result<()> {
    let _replacing = REPLACING.lock().unwrap_or_else(|e| e.into_inner());
    // (Of one whose file does not read, a superuser's to end.)
    let by = prepared_by(dir, tx).ok().flatten().unwrap_or_default();
    replace(dir, tx, &ended_as(committed, &by))
}

/// Held over a read and replacement of a file that is there: the group may
/// end a transaction while its role is renamed.
static REPLACING: std::sync::Mutex<()> = std::sync::Mutex::new(());

fn ended_as(committed: bool, by: &str) -> Vec<u8> {
    [ENDED.as_slice(), &[u8::from(committed)], by.as_bytes()].concat()
}

/// Puts `bytes` in the place of `tx`'s file, durable on return.
fn replace(dir: &Path, tx: TxId, bytes: &[u8]) -> io::Result<()> {
    let tmp = dir.join(format!("{PREFIX}{tx}.tmp"));
    let mut file = std::fs::File::create(&tmp)?;
    file.write_all(bytes)?;
    file.sync_all()?;
    drop(file);
    std::fs::rename(&tmp, path(dir, tx))?;
    crate::core::sync_path::sync_dir(dir).map(|_| ())
}

/// Where role `from` prepared `tx`, it is `to`'s now, or nobody's (`None`).
pub(super) fn role_changed(dir: &Path, tx: TxId, from: &str, to: Option<&str>) -> io::Result<()> {
    let _replacing = REPLACING.lock().unwrap_or_else(|e| e.into_inner());
    if prepared_by(dir, tx)?.as_deref() != Some(from) {
        return Ok(());
    }
    if let Some(committed) = ended(dir, tx) {
        return replace(dir, tx, &ended_as(committed, to.unwrap_or_default()));
    }
    let Some(mut kept) = read(dir, tx)? else { return Ok(()) };
    kept.by = to.map(str::to_string);
    replace(dir, tx, &encode(&kept))
}

/// How the Raft group ended `tx` ([`note_ended`]): whether it is committed.
/// `None` where it did not.
pub(super) fn ended(dir: &Path, tx: TxId) -> Option<bool> {
    let bytes = std::fs::read(path(dir, tx)).ok()?;
    match bytes.strip_prefix(ENDED.as_slice())? {
        [committed, ..] => Some(*committed != 0),
        [] => None,
    }
}

/// The role that prepared `tx`; `None` where no file says it: the transaction
/// is of an older server.
pub(super) fn prepared_by(dir: &Path, tx: TxId) -> io::Result<Option<String>> {
    if ended(dir, tx).is_some() {
        let bytes = std::fs::read(path(dir, tx))?;
        let by = bytes.get(ENDED.len() + 1..).unwrap_or_default();
        return Ok(String::from_utf8(by.to_vec()).ok().filter(|by| !by.is_empty()));
    }
    Ok(read(dir, tx)?.and_then(|kept| kept.by))
}

/// `tx`'s file as a backup mark keeps it. The log its changes were certified
/// by ends with the restore, so they pass against no write of the new one;
/// and what waits there for the peers is theirs to ask for.
pub(crate) fn for_a_mark(dir: &Path, tx: TxId) -> io::Result<Option<Vec<u8>>> {
    if ended(dir, tx).is_some() {
        return std::fs::read(path(dir, tx)).map(Some);
    }
    let Some(mut kept) = read(dir, tx)? else { return Ok(None) };
    if let Some((snapshot, _)) = &mut kept.changes
        && *snapshot != u64::MAX
    {
        *snapshot = 0;
    }
    kept.statements = None;
    Ok(Some(encode(&kept)))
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
        // One that was being written when the server stopped.
        if name.to_str().is_some_and(|n| n.starts_with(PREFIX) && n.ends_with(".tmp") && n != "rdb_prepared.tmp") {
            let _ = std::fs::remove_file(entry.path());
        }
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
    out.extend_from_slice(&kept.at.to_le_bytes());
    out.push(u8::from(kept.wrote));
    out.push(u8::from(kept.statements.is_some()));
    if let Some((statements, tables)) = &kept.statements {
        for list in [statements, tables] {
            count(&mut out, list.len());
            for text in list {
                put(&mut out, text.as_bytes());
            }
        }
    }
    out.push(u8::from(kept.touched.is_some()));
    if let Some(touched) = &kept.touched {
        count(&mut out, touched.len());
        for of in touched {
            put(&mut out, of.table.as_bytes());
            put_access(&mut out, of.read.as_ref());
            put_access(&mut out, of.write.as_ref());
        }
    }
    if kept.by.is_some() || kept.ledger.is_some() {
        put(&mut out, kept.by.as_deref().unwrap_or_default().as_bytes());
    }
    if let Some(ledger) = &kept.ledger {
        out.extend_from_slice(&(ledger.len() as u64).to_le_bytes());
        out.extend_from_slice(ledger);
    }
    let sum = crc32fast::hash(&out);
    out.extend_from_slice(&sum.to_le_bytes());
    out
}

fn put_access(out: &mut Vec<u8>, access: Option<&Access>) {
    match access {
        None => out.push(0),
        Some(Access::All) => out.push(1),
        Some(Access::Keys { column, values }) => {
            out.push(2);
            put(out, column.as_bytes());
            out.extend_from_slice(&(values.len() as u32).to_le_bytes());
            for key in values {
                match key {
                    Key::Int(n) => {
                        out.push(0);
                        out.extend_from_slice(&n.to_le_bytes());
                    }
                    Key::Uuid(text) => {
                        out.push(1);
                        put(out, text.as_bytes());
                    }
                }
            }
        }
    }
}

/// What a transaction that holds `locks` may have read and written, where
/// nothing says it was not serializable.
fn touched_by(locks: &HeldLocks) -> Vec<Touched> {
    let of = |(table, mode): &(String, TableMode)| Touched {
        table: crate::core::mvcc::fold_lock_name(table).into_owned(),
        read: Some(Access::All),
        write: (*mode != TableMode::AccessShare).then_some(Access::All),
    };
    let mut all: Vec<Touched> = locks.tables.iter().map(of).collect();
    // One table held in two modes is there twice: the one that writes counts.
    all.sort_by(|a, b| (&a.table, a.write.is_none()).cmp(&(&b.table, b.write.is_none())));
    all.dedup_by(|a, b| a.table == b.table);
    all
}

fn decode(bytes: &[u8]) -> Option<Kept> {
    let (body, sum) = bytes.split_at_checked(bytes.len().checked_sub(4)?)?;
    if crc32fast::hash(body).to_le_bytes() != *sum {
        return None;
    }
    let old = body.starts_with(OLD_MAGIC);
    let magic: &[u8] = if old { OLD_MAGIC } else { MAGIC };
    let mut at = Reader(body.strip_prefix(magic)?);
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
    if old {
        if !at.0.is_empty() {
            kept.statements = Some((at.texts()?, at.texts()?));
        }
        kept.wrote = true;
        kept.touched = Some(touched_by(&kept.locks));
        return at.0.is_empty().then_some(kept);
    }
    kept.at = at.long()?;
    kept.wrote = at.byte()? != 0;
    if at.byte()? != 0 {
        kept.statements = Some((at.texts()?, at.texts()?));
    }
    if at.byte()? != 0 {
        let mut touched = Vec::new();
        for _ in 0..at.count()? {
            touched.push(Touched { table: at.text()?, read: at.access()?, write: at.access()? });
        }
        kept.touched = Some(touched);
    }
    if !at.0.is_empty() {
        kept.by = Some(at.text()?).filter(|by| !by.is_empty());
    }
    if !at.0.is_empty() {
        let len = usize::try_from(at.long()?).ok()?;
        kept.ledger = Some(at.take(len)?.to_vec());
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
    fn texts(&mut self) -> Option<Vec<String>> {
        (0..self.count()?).map(|_| self.text()).collect()
    }
    fn access(&mut self) -> Option<Option<Access>> {
        match self.byte()? {
            0 => Some(None),
            1 => Some(Some(Access::All)),
            2 => {
                let column = self.text()?.into_boxed_str();
                let mut values = HashSet::new();
                for _ in 0..self.count()? {
                    let key = match self.byte()? {
                        0 => Key::Int(i128::from_le_bytes(self.take(16)?.try_into().ok()?)),
                        1 => Key::Uuid(self.text()?.into_boxed_str()),
                        _ => return None,
                    };
                    values.insert(key);
                }
                Some(Some(Access::Keys { column, values }))
            }
            _ => None,
        }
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
            at: 77 << 16,
            wrote: true,
            touched: Some(vec![
                Touched {
                    table: "ch".into(),
                    read: Some(Access::Keys {
                        column: "id".into(),
                        values: HashSet::from([Key::Int(-5), Key::Uuid("a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11".into())]),
                    }),
                    write: None,
                },
                Touched { table: "par".into(), read: None, write: Some(Access::All) },
            ]),
            by: None,
            ledger: None,
        }
    }

    /// As the first builds of 1.3.0 wrote it.
    fn encode_old(kept: &Kept) -> Vec<u8> {
        let bare = Kept { statements: None, at: 0, touched: None, ..kept.clone() };
        let new = encode(&bare);
        // Without the magic, the clock, three flags and the sum.
        let mut out = OLD_MAGIC.to_vec();
        out.extend_from_slice(&new[MAGIC.len()..new.len() - 15]);
        if let Some((statements, tables)) = &kept.statements {
            for list in [statements, tables] {
                out.extend_from_slice(&(list.len() as u32).to_le_bytes());
                list.iter().for_each(|text| put(&mut out, text.as_bytes()));
            }
        }
        let sum = crc32fast::hash(&out);
        out.extend_from_slice(&sum.to_le_bytes());
        out
    }

    /// Breaks when a transaction an earlier build prepared loses its locks,
    /// or passes for one that was not serializable.
    #[test]
    fn a_file_without_a_word_on_isolation_is_read_as_a_serializable_ones() {
        let all = Some(Access::All);
        let touched = Some(vec![
            Touched { table: "ch".into(), read: all.clone(), write: all.clone() },
            Touched { table: "par".into(), read: all.clone(), write: all },
            Touched { table: "seen".into(), read: Some(Access::All), write: None },
        ]);
        let mut kept = kept();
        kept.locks.tables.push(("par".into(), TableMode::AccessShare));
        kept.locks.tables.push(("Seen".into(), TableMode::AccessShare));
        for kept in [Kept { statements: None, ..kept.clone() }, kept] {
            let read = decode(&encode_old(&kept)).unwrap();
            assert_eq!(read, Kept { at: 0, touched: touched.clone(), ..kept });
        }
    }

    #[test]
    fn what_is_kept_reads_back_and_a_torn_file_does_not() {
        let none = Some((vec![], vec![]));
        let without = Kept { statements: None, ..kept() };
        let not_serializable = Kept { touched: None, ..kept() };
        let all = [
            kept(),
            Kept::default(),
            Kept { changes: None, ..kept() },
            without,
            not_serializable,
            Kept { statements: none, ..Kept::default() },
            Kept { by: Some("ada".into()), ..kept() },
            Kept { by: Some("é".into()), ..Kept::default() },
            Kept { by: Some("ada".into()), ledger: Some(vec![3; 40]), ..kept() },
            Kept { ledger: Some(vec![]), ..Kept::default() },
        ];
        for kept in all {
            let bytes = encode(&kept);
            assert_eq!(decode(&bytes).as_ref(), Some(&kept));
            for cut in 0..bytes.len() {
                assert!(decode(&bytes[..cut]).is_none(), "cut at {cut}");
            }
        }
    }

    /// Breaks when a restart loses how the group ended a transaction, or a
    /// mark keeps a point of a log the restored one does not have.
    #[cfg(feature = "sharding_raft")]
    #[test]
    fn how_the_group_ended_one_is_kept_in_the_place_of_its_locks() {
        let dir = tempfile::tempdir().unwrap();
        let certified = Kept { changes: Some((40, vec![9])), by: Some("ada".into()), ledger: Some(vec![5]), ..kept() };
        write(dir.path(), 7, &certified).unwrap();
        assert_eq!((ended(dir.path(), 7), ended(dir.path(), 8)), (None, None));
        let marked = decode(&for_a_mark(dir.path(), 7).unwrap().unwrap()).unwrap();
        assert_eq!(marked, Kept { changes: Some((0, vec![9])), statements: None, ..certified });
        for committed in [true, false] {
            note_ended(dir.path(), 7, committed).unwrap();
            assert_eq!(ended(dir.path(), 7), Some(committed));
            assert_eq!(prepared_by(dir.path(), 7).unwrap().as_deref(), Some("ada"));
            assert_eq!(for_a_mark(dir.path(), 7).unwrap(), Some(std::fs::read(path(dir.path(), 7)).unwrap()));
        }
        remove_others(dir.path(), &[7]);
        assert_eq!(ended(dir.path(), 7), Some(false));
        assert_eq!(for_a_mark(dir.path(), 8).unwrap(), None);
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
