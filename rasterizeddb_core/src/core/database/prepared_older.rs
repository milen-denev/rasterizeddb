//! What 1.2.10 keeps of its prepared transactions, brought into this
//! release's files as a database opens.
//!
//! 1.2.10 writes the line of `rdb_prepared` without the savepoints, records
//! the first id alone as prepared in the status log, and puts the rest beside
//! it: the savepoints, the changes for a Raft group and the statements for
//! the replication peers, and where it wrote a ledger table what its commit
//! chains, in `rdb_prepared_kept.<id>`, and the role that prepared each in
//! `rdb_prepared_by`, a line `<id> <the name in hexadecimal>` each. Its file has its own id among its savepoints once the group's entry
//! was written in its stead.
//!
//! Those files go last, so a crash in between starts over. What an older
//! server than that prepared (1.2.9) has neither, and is found as it was.
//!
//! A file that is damaged has lost what a commit needs, and its transaction is
//! rolled back. One in a form this release does not know may be whole: the
//! database is not opened, for the savepoints it names would be taken for a
//! crash's, and vacuum would remove their rows.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use super::prepared::Prepared;
use super::prepared_held as held;
use crate::core::mvcc::status::StatusLog;
use crate::core::mvcc::{TxId, TxOutcome};

const BY_FILE: &str = "rdb_prepared_by";
const KEPT: &str = "rdb_prepared_kept.";
const KEPT_MAGIC: &[u8; 8] = b"RDBPKEP1";
/// What it begins with in any version of it.
const KEPT_FAMILY: &[u8] = b"RDBPKEP";

fn kept_path(dir: &Path, tx: TxId) -> PathBuf {
    dir.join(format!("{KEPT}{tx}"))
}

/// Whether what 1.2.10 kept of `tx` is still to be brought over: a start that
/// could not is followed by another.
pub(super) fn is_left(dir: &Path, tx: TxId) -> bool {
    kept_path(dir, tx).exists()
}

#[derive(Debug, Default, PartialEq, Eq)]
struct Kept {
    savepoints: Vec<TxId>,
    changes: Option<(u64, Vec<u8>)>,
    statements: Option<(Vec<String>, Vec<String>)>,
    /// The file ends before it when there is none.
    ledger: Option<Vec<u8>>,
}

/// Why a file does not read.
#[derive(Debug, PartialEq, Eq)]
enum Unread {
    /// It is not as it was written.
    Damaged,
    /// It is, or may be, and in a form that is not 1.2.10's.
    Unknown,
}

fn decode(bytes: &[u8]) -> Result<Kept, Unread> {
    if bytes.starts_with(KEPT_FAMILY) && bytes.len() >= KEPT_MAGIC.len() && !bytes.starts_with(KEPT_MAGIC) {
        // (Another version may have another sum.)
        return Err(Unread::Unknown);
    }
    let (body, sum) = bytes.len().checked_sub(4).and_then(|at| bytes.split_at_checked(at)).ok_or(Unread::Damaged)?;
    if crc32fast::hash(body).to_le_bytes() != *sum {
        return Err(Unread::Damaged);
    }
    fields(body).ok_or(Unread::Unknown)
}

/// What is before the sum.
fn fields(body: &[u8]) -> Option<Kept> {
    fn take<'a>(rest: &mut &'a [u8], n: usize) -> Option<&'a [u8]> {
        let (head, tail) = rest.split_at_checked(n)?;
        *rest = tail;
        Some(head)
    }
    fn number(rest: &mut &[u8]) -> Option<u64> {
        Some(u64::from_le_bytes(take(rest, 8)?.try_into().ok()?))
    }
    fn bytes_of<'a>(rest: &mut &'a [u8]) -> Option<&'a [u8]> {
        let n = usize::try_from(number(rest)?).ok()?;
        take(rest, n)
    }
    fn texts(rest: &mut &[u8]) -> Option<Vec<String>> {
        let n = number(rest)?;
        (0..n).map(|_| String::from_utf8(bytes_of(rest)?.to_vec()).ok()).collect()
    }
    let mut rest = body.strip_prefix(KEPT_MAGIC.as_slice())?;
    let n = number(&mut rest)?;
    let savepoints = (0..n).map(|_| number(&mut rest)).collect::<Option<Vec<TxId>>>()?;
    let changes = match take(&mut rest, 1)?[0] {
        0 => None,
        _ => Some((number(&mut rest)?, bytes_of(&mut rest)?.to_vec())),
    };
    let statements = match take(&mut rest, 1)?[0] {
        0 => None,
        _ => Some((texts(&mut rest)?, texts(&mut rest)?)),
    };
    let ledger = if rest.is_empty() { None } else { Some(bytes_of(&mut rest)?.to_vec()) };
    rest.is_empty().then_some(Kept { savepoints, changes, statements, ledger })
}

/// The roles of [`BY_FILE`]; a line that does not read is not known.
fn roles_in(text: &str) -> BTreeMap<TxId, String> {
    let name = |hex: &str| -> Option<String> {
        if hex.len() % 2 != 0 {
            return None;
        }
        let pairs = hex.as_bytes().chunks(2).map(|two| u8::from_str_radix(std::str::from_utf8(two).ok()?, 16).ok());
        String::from_utf8(pairs.collect::<Option<Vec<u8>>>()?).ok()
    };
    let line = |l: &str| l.split_once(' ').and_then(|(tx, by)| Some((tx.parse::<TxId>().ok()?, name(by)?)));
    text.lines().filter_map(line).collect()
}

/// Brings the prepared transactions of the database in `dir` over, before
/// `status` says how anything ended: what it has of their savepoints would be
/// taken for a crash's. Answers whether all is as this release keeps it; if
/// not, nothing may be ended, and the next start tries again. `Err`: what was
/// kept cannot be told, and the database is not to be opened.
pub(super) fn take_over(dir: &Path, status: &mut StatusLog) -> Result<bool, String> {
    let entries = match std::fs::read_dir(dir) {
        Ok(entries) => entries,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(true),
        Err(e) => return Err(format!("{}: {e}", dir.display())),
    };
    let mut files: BTreeMap<TxId, Option<Kept>> = BTreeMap::new();
    for entry in entries {
        let entry = entry.map_err(|e| format!("{}: {e}", dir.display()))?;
        let tx = entry.file_name().to_str().and_then(|name| name.strip_prefix(KEPT)).and_then(|id| id.parse().ok());
        if let Some(tx) = tx {
            files.insert(tx, kept_in(&entry.path())?);
        }
    }
    let by_file = dir.join(BY_FILE);
    if files.is_empty() && !by_file.exists() {
        return Ok(true);
    }
    // Every savepoint before anything that may fail: whatever is not brought
    // over now, this run does not take one for a crash's.
    let highest = status.highest_recorded();
    let mut families: BTreeMap<TxId, Family> = BTreeMap::new();
    for (tx, kept) in files {
        let stands = status.recorded_outcome(tx).map_err(|e| format!("how prepared transaction {tx} stands could not be read: {e}"))?;
        let damaged = kept.is_none();
        let kept = kept.unwrap_or_default();
        let replaced = kept.savepoints.contains(&tx);
        // A savepoint that has an outcome was ended by a server that did not
        // know of it.
        let undecided = |id: &TxId| *id > tx && (*id > highest || status.outcome(*id) == TxOutcome::InProgress);
        let open: Vec<TxId> = kept.savepoints.iter().copied().filter(undecided).collect();
        let whole = !damaged && open.len() == kept.savepoints.len();
        if !replaced {
            status.adopt_savepoints(&open);
        }
        families.insert(tx, Family { kept, stands, replaced, whole });
    }
    let mut all = match super::prepared::prepared_in(dir) {
        Ok(all) => all,
        Err(e) => {
            log::error!("the prepared transactions could not be read ({e}); every one stays undecided until a start that reads them");
            return Ok(false);
        }
    };
    let roles = std::fs::read_to_string(&by_file).map(|text| roles_in(&text)).unwrap_or_else(|e| {
        if e.kind() != std::io::ErrorKind::NotFound {
            log::error!("{}: {e}; its prepared transactions are a superuser's to end", by_file.display());
        }
        BTreeMap::new()
    });
    let files: Vec<PathBuf> = families.keys().map(|tx| kept_path(dir, *tx)).chain([by_file]).collect();
    if let Err(e) = bring_over(dir, status, families, &roles, &mut all) {
        log::error!("the prepared transactions of an earlier release could not be brought over ({e}); the next start tries again");
        return Ok(false);
    }
    for path in files {
        if let Err(e) = std::fs::remove_file(&path)
            && e.kind() != std::io::ErrorKind::NotFound
        {
            log::warn!("{}: could not be removed: {e}", path.display());
        }
    }
    Ok(true)
}

/// The file at `path`; `None` for a damaged one.
fn kept_in(path: &Path) -> Result<Option<Kept>, String> {
    let bytes = std::fs::read(path).map_err(|e| format!("{}: {e}", path.display()))?;
    match decode(&bytes) {
        Ok(kept) => Ok(Some(kept)),
        Err(Unread::Damaged) => Ok(None),
        Err(Unread::Unknown) => Err(format!(
            "{} keeps a prepared transaction in a form this release does not read. Start the release that wrote it, end the \
             transaction there with COMMIT PREPARED or ROLLBACK PREPARED, and start this one again",
            path.display()
        )),
    }
}

/// A transaction with a file, as [`take_over`] found it.
struct Family {
    kept: Kept,
    stands: TxOutcome,
    /// The group's entry was written in its stead.
    replaced: bool,
    /// The file reads, and nothing has ended a savepoint of it.
    whole: bool,
}

fn bring_over(
    dir: &Path,
    status: &mut StatusLog,
    mut families: BTreeMap<TxId, Family>,
    roles: &BTreeMap<TxId, String>,
    all: &mut BTreeMap<String, Prepared>,
) -> Result<(), String> {
    for (gid, t) in all.iter_mut() {
        let (tx, by) = (t.tx, roles.get(&t.tx).cloned());
        let family = match families.remove(&tx) {
            Some(family) => family,
            None if by.is_none() || held::path(dir, tx).exists() => continue,
            None => {
                let stands = status.recorded_outcome(tx).map_err(|e| e.to_string())?;
                Family { kept: Kept::default(), stands, replaced: false, whole: true }
            }
        };
        let Family { kept, stands, replaced, whole } = family;
        let ended = match stands {
            _ if replaced => Some(true),
            TxOutcome::InProgress if whole => None,
            TxOutcome::InProgress => {
                log::error!(
                    "prepared transaction \"{gid}\" cannot be committed whole: what was kept of it is damaged, or a server that \
                     does not read it was started since; it is rolled back, and ROLLBACK PREPARED ends it"
                );
                Some(false)
            }
            // Whoever asks for its outcome was not answered.
            outcome => Some(outcome == TxOutcome::Committed),
        };
        if !replaced {
            t.savepoints = kept.savepoints;
        }
        let held = held::Kept {
            changes: kept.changes,
            statements: kept.statements,
            ledger: kept.ledger,
            wrote: true,
            by,
            ..Default::default()
        };
        held::write(dir, tx, &held).map_err(|e| e.to_string())?;
        match ended {
            Some(committed) => held::note_ended(dir, tx, committed).map_err(|e| e.to_string())?,
            None => log::warn!(
                "prepared transaction \"{gid}\" was prepared by 1.2.10, which did not keep its locks: until it ends, rows it only \
                 locked and the tables it wrote are not protected"
            ),
        }
    }
    status.flush_all().map_err(|e| e.to_string())?;
    super::prepared::save_in(dir, all)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// As 1.2.10 writes it.
    fn encode(kept: &Kept) -> Vec<u8> {
        fn put(out: &mut Vec<u8>, bytes: &[u8]) {
            out.extend_from_slice(&(bytes.len() as u64).to_le_bytes());
            out.extend_from_slice(bytes);
        }
        let count = |out: &mut Vec<u8>, n: usize| out.extend_from_slice(&(n as u64).to_le_bytes());
        let mut out = KEPT_MAGIC.to_vec();
        count(&mut out, kept.savepoints.len());
        for id in &kept.savepoints {
            out.extend_from_slice(&id.to_le_bytes());
        }
        out.push(u8::from(kept.changes.is_some()));
        if let Some((snapshot, changes)) = &kept.changes {
            out.extend_from_slice(&snapshot.to_le_bytes());
            put(&mut out, changes);
        }
        out.push(u8::from(kept.statements.is_some()));
        if let Some((statements, tables)) = &kept.statements {
            for list in [statements, tables] {
                count(&mut out, list.len());
                for text in list {
                    put(&mut out, text.as_bytes());
                }
            }
        }
        if let Some(ledger) = &kept.ledger {
            put(&mut out, ledger);
        }
        summed(out)
    }

    fn summed(mut body: Vec<u8>) -> Vec<u8> {
        let sum = crc32fast::hash(&body);
        body.extend_from_slice(&sum.to_le_bytes());
        body
    }

    #[test]
    fn what_1_2_10_keeps_reads_and_a_damaged_file_does_not() {
        for kept in [
            Kept::default(),
            Kept {
                savepoints: vec![8, 9],
                changes: Some((u64::MAX, vec![7; 300])),
                statements: Some((vec!["INSERT INTO a VALUES (1)".into(), "é".into()], vec!["a".into()])),
                ledger: None,
            },
            Kept { savepoints: vec![8], ledger: Some(vec![4; 50]), ..Default::default() },
        ] {
            let bytes = encode(&kept);
            assert_eq!(decode(&bytes).as_ref(), Ok(&kept));
            for cut in 0..bytes.len() {
                assert_eq!(decode(&bytes[..cut]), Err(Unread::Damaged), "cut at {cut}");
            }
            // Not a bit of it changes unseen, but for the version: that may
            // be another release's.
            for at in 0..bytes.len() {
                let mut bytes = bytes.clone();
                bytes[at] ^= 1;
                let why = if at == KEPT_FAMILY.len() { Unread::Unknown } else { Unread::Damaged };
                assert_eq!(decode(&bytes), Err(why), "changed at {at}");
            }
            // One section more, or another form altogether.
            let mut longer = bytes[..bytes.len() - 4].to_vec();
            if kept.ledger.is_none() {
                longer.extend_from_slice(&0u64.to_le_bytes());
            }
            longer.push(1);
            assert_eq!(decode(&summed(longer)), Err(Unread::Unknown));
        }
        assert_eq!(decode(&summed(b"ANOTHER1 form".to_vec())), Err(Unread::Unknown));
        assert_eq!(roles_in("7 616461\n8 c3a9\nx 61\n9 6\n"), BTreeMap::from([(7, "ada".to_string()), (8, "é".to_string())]));
    }

    /// The bytes themselves, not by [`encode`]: savepoint 107, no changes, no
    /// statements, and a ledger part of three bytes; and the same without it.
    #[test]
    fn the_bytes_1_2_10_writes_are_read() {
        let mut plain = b"RDBPKEP1".to_vec();
        plain.extend_from_slice(&[1, 0, 0, 0, 0, 0, 0, 0, 107, 0, 0, 0, 0, 0, 0, 0, 0, 0]);
        let mut with_ledger = plain.clone();
        with_ledger.extend_from_slice(&[3, 0, 0, 0, 0, 0, 0, 0, b'x', b'y', b'z']);
        let kept = Kept { savepoints: vec![107], ..Default::default() };
        assert_eq!(decode(&summed(plain)), Ok(kept));
        let kept = Kept { savepoints: vec![107], ledger: Some(b"xyz".to_vec()), ..Default::default() };
        assert_eq!(decode(&summed(with_ledger)), Ok(kept));
    }

    /// Breaks when what cannot be read is taken for damaged and rolled back,
    /// or touched: the release that wrote it is to find it as it was.
    #[test]
    fn a_form_that_is_not_known_keeps_the_database_shut() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("db_transactions.status");
        let tx = crate::core::mvcc::transaction::FIRST_TX + 100;
        let mut status = StatusLog::open(&file).unwrap();
        status.record_prepared_family(&[tx], &[]);
        status.flush_all().unwrap();
        let line = format!("later {tx}\n");
        std::fs::write(dir.path().join("rdb_prepared"), &line).unwrap();
        let bytes = summed(b"RDBPKEP2 of a later release".to_vec());
        std::fs::write(kept_path(dir.path(), tx), &bytes).unwrap();
        let why = take_over(dir.path(), &mut status).unwrap_err();
        assert!(why.contains("rdb_prepared_kept.") && why.contains("does not read"), "{why}");
        assert_eq!(std::fs::read(kept_path(dir.path(), tx)).unwrap(), bytes);
        assert_eq!(std::fs::read_to_string(dir.path().join("rdb_prepared")).unwrap(), line);
        assert!(!held::path(dir.path(), tx).exists() && status.outcome(tx) == TxOutcome::InProgress);
    }

    /// What 1.2.9 leaves is a line and an outcome, and what this release
    /// leaves has files of another name: neither is touched.
    #[test]
    fn what_1_2_9_and_this_release_leave_is_not_brought_over() {
        let dir = tempfile::tempdir().unwrap();
        let mut status = StatusLog::open(&dir.path().join("db_transactions.status")).unwrap();
        let tx = crate::core::mvcc::transaction::FIRST_TX + 100;
        status.record_prepared_family(&[tx], &[]);
        let own = held::Kept { by: Some("ada".into()), ledger: Some(vec![6; 9]), ..Default::default() };
        held::write(dir.path(), tx + 5, &own).unwrap();
        let lines = format!("old {tx}\nown {}\t{}\n", tx + 5, tx + 6);
        std::fs::write(dir.path().join("rdb_prepared"), &lines).unwrap();
        assert_eq!(take_over(dir.path(), &mut status), Ok(true));
        assert_eq!(std::fs::read_to_string(dir.path().join("rdb_prepared")).unwrap(), lines);
        assert!(!held::path(dir.path(), tx).exists());
        assert_eq!(held::read(dir.path(), tx + 5).unwrap(), Some(own));
    }

    /// Breaks when a transaction 1.2.10 prepared loses the rows of its
    /// savepoints, its role, its changes or how it ended.
    #[test]
    fn a_transaction_1_2_10_prepared_is_this_releases() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("db_transactions.status");
        let first = crate::core::mvcc::transaction::FIRST_TX + 100;
        let (whole, torn, replaced, plain) = (first, first + 10, first + 20, first + 30);
        {
            let status = StatusLog::open(&file).unwrap();
            for tx in [whole, torn, plain] {
                status.record_prepared_family(&[tx], &[]);
            }
            status.record(torn + 1, TxOutcome::Aborted);
            status.record(replaced, TxOutcome::Aborted);
            status.flush_all().unwrap();
        }
        let changes = Some((40, vec![9]));
        for (tx, savepoints) in [(whole, vec![whole + 1, whole + 2]), (torn, vec![torn + 1]), (replaced, vec![replaced])] {
            let kept = Kept { savepoints, changes: changes.clone(), statements: None, ledger: Some(vec![2; 7]) };
            std::fs::write(kept_path(dir.path(), tx), encode(&kept)).unwrap();
        }
        // Of one that was not answered.
        std::fs::write(kept_path(dir.path(), 5), encode(&Kept::default())).unwrap();
        let lines = [("whole", whole), ("torn", torn), ("replaced", replaced), ("plain", plain)];
        let text: String = lines.iter().map(|(gid, tx)| format!("{gid} {tx}\n")).collect();
        std::fs::write(dir.path().join("rdb_prepared"), text).unwrap();
        std::fs::write(dir.path().join(BY_FILE), format!("{whole} 616461\n{plain} 626f62\n")).unwrap();

        let mut status = StatusLog::open(&file).unwrap();
        assert_eq!(take_over(dir.path(), &mut status), Ok(true));
        for id in [whole, whole + 1, whole + 2, torn, plain] {
            assert!(status.prepared_at_open().contains(&id), "{id}");
        }
        assert!(!status.prepared_at_open().contains(&(torn + 1)));
        let all = super::super::prepared::prepared_in(dir.path()).unwrap();
        assert_eq!(all["whole"].savepoints, [whole + 1, whole + 2]);
        assert!(all["plain"].savepoints.is_empty());
        let how = |tx| held::ended(dir.path(), tx);
        assert_eq!([whole, torn, replaced, plain].map(how), [None, Some(false), Some(true), None]);
        let by = |tx| held::prepared_by(dir.path(), tx).unwrap();
        assert_eq!([whole, torn, plain].map(by), [Some("ada".to_string()), None, Some("bob".to_string())]);
        let kept = held::read(dir.path(), whole).unwrap().unwrap();
        assert_eq!((kept.changes, kept.ledger), (changes, Some(vec![2; 7])));
        assert!(!is_left(dir.path(), whole) && !is_left(dir.path(), 5) && !dir.path().join(BY_FILE).exists());
        // Another start finds nothing to do, and the savepoints prepared.
        drop(status);
        let mut status = StatusLog::open(&file).unwrap();
        assert!(status.prepared_at_open().contains(&(whole + 2)));
        assert_eq!(take_over(dir.path(), &mut status), Ok(true));
    }
}
