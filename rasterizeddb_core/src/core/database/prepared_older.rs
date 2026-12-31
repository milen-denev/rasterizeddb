//! What 1.2.10 keeps of its prepared transactions, brought into this
//! release's files as a database opens.
//!
//! 1.2.10 writes the line of `rdb_prepared` without the savepoints, records
//! the first id alone as prepared in the status log, and puts the rest beside
//! it: the savepoints, the changes for a Raft group and the statements for
//! the replication peers in `rdb_prepared_kept.<id>`, and the role that
//! prepared each in `rdb_prepared_by`, a line `<id> <the name in hexadecimal>`
//! each. Its file has its own id among its savepoints once the group's entry
//! was written in its stead.
//!
//! Those files go last, so a crash in between starts over. What an older
//! server than that prepared has neither, and is found as it was.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use super::prepared::Prepared;
use super::prepared_held as held;
use crate::core::mvcc::status::StatusLog;
use crate::core::mvcc::{TxId, TxOutcome};

const BY_FILE: &str = "rdb_prepared_by";
const KEPT: &str = "rdb_prepared_kept.";
const KEPT_MAGIC: &[u8; 8] = b"RDBPKEP1";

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
}

fn decode(bytes: &[u8]) -> Option<Kept> {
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
    let (body, sum) = bytes.split_at_checked(bytes.len().checked_sub(4)?)?;
    if crc32fast::hash(body).to_le_bytes() != *sum {
        return None;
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
    rest.is_empty().then_some(Kept { savepoints, changes, statements })
}

/// The roles of [`BY_FILE`]; a line that does not read is not known.
fn roles_in(text: &str) -> BTreeMap<TxId, String> {
    let name = |hex: &str| -> Option<String> {
        let pairs = hex.as_bytes().chunks(2).map(|two| u8::from_str_radix(std::str::from_utf8(two).ok()?, 16).ok());
        String::from_utf8(pairs.collect::<Option<Vec<u8>>>()?).ok()
    };
    let line = |l: &str| l.split_once(' ').and_then(|(tx, by)| Some((tx.parse::<TxId>().ok()?, name(by)?)));
    text.lines().filter_map(line).collect()
}

/// Brings the prepared transactions of the database in `dir` over, before
/// `status` says how anything ended: what it has of their savepoints would be
/// taken for a crash's. Answers whether all is as this release keeps it; if
/// not, nothing may be ended, and the next start tries again.
pub(super) fn take_over(dir: &Path, status: &mut StatusLog) -> bool {
    let Ok(entries) = std::fs::read_dir(dir) else { return true };
    let files: Vec<TxId> =
        entries.flatten().filter_map(|e| e.file_name().to_str()?.strip_prefix(KEPT)?.parse().ok()).collect();
    let by_file = dir.join(BY_FILE);
    if files.is_empty() && !by_file.exists() {
        return true;
    }
    let mut all = match super::prepared::prepared_in(dir) {
        Ok(all) => all,
        // Said by `settle_at_open`.
        Err(_) => return false,
    };
    let roles = std::fs::read_to_string(&by_file).map(|text| roles_in(&text)).unwrap_or_else(|e| {
        if e.kind() != std::io::ErrorKind::NotFound {
            log::error!("{}: {e}; its prepared transactions are a superuser's to end", by_file.display());
        }
        BTreeMap::new()
    });
    let done = bring_over(dir, status, &files, &roles, &mut all);
    if let Err(e) = done {
        log::error!("the prepared transactions of an earlier release could not be brought over ({e}); the next start tries again");
        return false;
    }
    for path in files.iter().map(|tx| kept_path(dir, *tx)).chain([by_file]) {
        if let Err(e) = std::fs::remove_file(&path)
            && e.kind() != std::io::ErrorKind::NotFound
        {
            log::warn!("{}: could not be removed: {e}", path.display());
        }
    }
    true
}

fn bring_over(
    dir: &Path,
    status: &mut StatusLog,
    files: &[TxId],
    roles: &BTreeMap<TxId, String>,
    all: &mut BTreeMap<String, Prepared>,
) -> Result<(), String> {
    let highest = status.highest_recorded();
    for (gid, t) in all.iter_mut() {
        let (tx, by) = (t.tx, roles.get(&t.tx).cloned());
        if !files.contains(&tx) && (by.is_none() || held::path(dir, tx).exists()) {
            continue;
        }
        let kept = match std::fs::read(kept_path(dir, tx)) {
            Ok(bytes) => decode(&bytes),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Some(Kept::default()),
            Err(e) => return Err(format!("{}: {e}", kept_path(dir, tx).display())),
        };
        let replaced = kept.as_ref().is_some_and(|kept| kept.savepoints.contains(&tx));
        // A savepoint that has an outcome was ended by a server that did not
        // know of it.
        let undecided = |id: &TxId| *id > tx && (*id > highest || status.outcome(*id) == TxOutcome::InProgress);
        let whole = kept.as_ref().is_some_and(|kept| kept.savepoints.iter().all(undecided));
        let ended = match status.recorded_outcome(tx).map_err(|e| e.to_string())? {
            _ if replaced => Some(true),
            TxOutcome::InProgress if whole => None,
            TxOutcome::InProgress => {
                log::error!(
                    "prepared transaction \"{gid}\" cannot be committed whole: what was kept of it does not read, or a server that \
                     does not read it was started since; it is rolled back, and ROLLBACK PREPARED ends it"
                );
                Some(false)
            }
            // Whoever asks for its outcome was not answered.
            outcome => Some(outcome == TxOutcome::Committed),
        };
        let kept = kept.unwrap_or_default();
        if !replaced {
            let savepoints: Vec<TxId> = kept.savepoints.iter().copied().filter(undecided).collect();
            status.adopt_savepoints(&savepoints);
            t.savepoints = kept.savepoints;
        }
        let held = held::Kept { changes: kept.changes, statements: kept.statements, wrote: true, by, ..Default::default() };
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
        let sum = crc32fast::hash(&out);
        out.extend_from_slice(&sum.to_le_bytes());
        out
    }

    #[test]
    fn what_1_2_10_keeps_reads_and_a_damaged_file_does_not() {
        for kept in [
            Kept::default(),
            Kept {
                savepoints: vec![8, 9],
                changes: Some((u64::MAX, vec![7; 300])),
                statements: Some((vec!["INSERT INTO a VALUES (1)".into(), "é".into()], vec!["a".into()])),
            },
        ] {
            let bytes = encode(&kept);
            assert_eq!(decode(&bytes).as_ref(), Some(&kept));
            for cut in 0..bytes.len() {
                assert!(decode(&bytes[..cut]).is_none(), "cut at {cut}");
            }
        }
        assert_eq!(roles_in("7 616461\n8 c3a9\nx 61\n9 6\n"), BTreeMap::from([(7, "ada".to_string()), (8, "é".to_string())]));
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
            let kept = Kept { savepoints, changes: changes.clone(), statements: None };
            std::fs::write(kept_path(dir.path(), tx), encode(&kept)).unwrap();
        }
        // Of one that was not answered.
        std::fs::write(kept_path(dir.path(), 5), encode(&Kept::default())).unwrap();
        let lines = [("whole", whole), ("torn", torn), ("replaced", replaced), ("plain", plain)];
        let text: String = lines.iter().map(|(gid, tx)| format!("{gid} {tx}\n")).collect();
        std::fs::write(dir.path().join("rdb_prepared"), text).unwrap();
        std::fs::write(dir.path().join(BY_FILE), format!("{whole} 616461\n{plain} 626f62\n")).unwrap();

        let mut status = StatusLog::open(&file).unwrap();
        assert!(take_over(dir.path(), &mut status));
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
        assert_eq!(held::read(dir.path(), whole).unwrap().unwrap().changes, changes);
        assert!(!is_left(dir.path(), whole) && !is_left(dir.path(), 5) && !dir.path().join(BY_FILE).exists());
        // Another start finds nothing to do, and the savepoints prepared.
        drop(status);
        let mut status = StatusLog::open(&file).unwrap();
        assert!(status.prepared_at_open().contains(&(whole + 2)));
        assert!(take_over(dir.path(), &mut status));
    }
}
