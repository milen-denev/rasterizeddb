//! Large transactions of the change stream (`cdc_large`): spilled while they
//! are open, written aside at their commit, read a block at a time.

use super::*;
use crate::core::mvcc::status::StatusLog;
use crate::core::mvcc::{TransactionManager, TxOutcome};

/// `table`, with a column of texts called `column`.
fn layout(table: &str, column: &str) -> Arc<Layout> {
    let columns = vec![Column { name: column.into(), type_oid: 25, typmod: -1, key: false }];
    Layout::of_text(RelationDesc { id: 1, name: table.into(), columns, keyed: false })
}

/// A database with one durable slot, and nothing else of a database.
struct Bench {
    id: u64,
    dir: PathBuf,
    transactions: Arc<TransactionManager>,
    slot: Arc<Slot>,
    /// The table `t`: one column, a text.
    table: Arc<Layout>,
    _kept: tempfile::TempDir,
}

impl Bench {
    fn new(id: u64, record_limit: u64) -> Bench {
        let kept = tempfile::tempdir().unwrap();
        let dir = kept.path().join("rdb_cdc");
        let transactions = Arc::new(TransactionManager::new(StatusLog::open_with(kept.path().join("status"), true).unwrap()));
        let slot = create_slot(&format!("large_{id:x}"), "test_decoding", id, "d", Some(transactions.clone()), Some(dir.clone())).unwrap();
        set_spool_limits(id, SPILL_LEAST, record_limit);
        Bench { id, dir, transactions, slot, table: layout("t", "note"), _kept: kept }
    }

    fn insert(&self, tx: TxId, n: usize) {
        let text = format!("{n:06}{}", "x".repeat(100));
        record(self.id, tx, &self.table, Raw::Insert { new: vec![(0, 0, text.into_bytes())] });
    }

    fn commit(&self, root: TxId, members: &[(TxId, bool)]) -> Prepared {
        let prepared = self.prepared(root, members).unwrap().unwrap();
        self.transactions.commit(root);
        prepared
    }

    fn prepared(&self, root: TxId, members: &[(TxId, bool)]) -> io::Result<Option<Prepared>> {
        prepare(self.id, root, members, false)
    }

    fn files(&self, suffix: &str) -> usize {
        let names = std::fs::read_dir(&self.dir).unwrap().map(|e| e.unwrap().file_name().into_string().unwrap());
        names.filter(|n| n.ends_with(suffix)).count()
    }

    /// What the slot gives from its start: each transaction's id and the
    /// numbers of its rows.
    fn told(&self) -> Vec<(u32, Vec<usize>)> {
        let mut told = Vec::new();
        let mut from = 0;
        loop {
            let batch = self.slot.pending(from, 64).unwrap();
            let Some(last) = batch.last() else { return told };
            from = last.lsn + 1;
            for t in &batch {
                told.push((t.xid, rows(t).unwrap()));
            }
        }
    }

    /// The slot reads from the disk, as after a restart.
    fn behind(&self) {
        let mut q = self.slot.queue.lock().unwrap();
        q.spilled = true;
        q.transactions.clear();
        q.cursor = None;
    }

    fn over(self) {
        drop_slot(self.id, &self.slot.name).unwrap();
    }
}

fn rows(t: &Transaction) -> io::Result<Vec<usize>> {
    let mut rows = Vec::new();
    let mut changes = t.read();
    while let Some(block) = changes.next_block()? {
        for change in block.iter() {
            let Change::Insert { new, .. } = change else { panic!("{change:?}") };
            rows.push(new[0].as_deref().unwrap()[..6].parse().unwrap());
        }
    }
    Ok(rows)
}

/// Larger than memory may hold: spilled, in the order it was made, without
/// what a savepoint undid, and the same from the disk as from memory. Once
/// as the one record every version reads, once with its changes after it.
#[test]
fn a_large_transaction_is_told_whole_and_in_order() {
    for (id, limit) in [(0xC0DE_1001u64, u64::from(cdc_spool::RECORD_LIMIT)), (0xC0DE_1002, 10_000)] {
        let b = Bench::new(id, limit);
        let small = b.transactions.begin();
        b.insert(small, 1);
        b.commit(small, &[(small, true)]).release();
        let root = b.transactions.begin();
        let kept = b.transactions.begin_savepoint(root);
        let undone = b.transactions.begin_savepoint(root);
        b.transactions.rollback_savepoint(undone);
        let mut expected = Vec::new();
        for n in 0..6000 {
            match n % 3 {
                0 => b.insert(root, n),
                1 => b.insert(kept, n),
                _ => b.insert(undone, n),
            }
            if n % 3 != 2 {
                expected.push(n);
            }
        }
        assert!(b.files(".part") >= 3, "nothing was spilled, so nothing is shown");
        // A commit meanwhile is told first, and does not wait for this one.
        let between = b.transactions.begin();
        b.insert(between, 2);
        b.commit(between, &[(between, true)]).release();
        assert_eq!(b.told().len(), 2);
        b.commit(root, &[(root, true), (kept, true), (undone, false)]).release();
        let after = b.transactions.begin();
        b.insert(after, 3);
        b.commit(after, &[(after, true)]).release();
        assert_eq!(b.files(".part"), 0);
        let all = vec![(small as u32, vec![1]), (between as u32, vec![2]), (root as u32, expected), (after as u32, vec![3])];
        assert_eq!(b.told(), all, "from memory, limit {limit}");
        b.behind();
        assert_eq!(b.told(), all, "from the spool, limit {limit}");
        // Opened again, as a start does.
        cdc_large::clear(&b.dir).unwrap();
        let again = Spool::open(&b.dir).unwrap();
        let (read, end) = again.read(0, u64::MAX, 10, &mut None, |_| Ok(true)).unwrap();
        assert!(end);
        assert_eq!(read.iter().map(|t| (t.xid, rows(t).unwrap())).collect::<Vec<_>>(), all, "opened again, limit {limit}");
        // Confirmed, its room is free.
        let segments = b.files(".log");
        b.slot.confirm(read[2].lsn + 1);
        assert!(b.files(".log") < segments);
        b.over();
    }
}

/// Two ids of one transaction, spilled, that met a table under other names
/// and columns: each row is told as its own layout, also where an id saw the
/// layouts in another order; two instances of one layout are one relation.
#[test]
fn spilled_changes_keep_the_layout_they_were_made_in() {
    let b = Bench::new(0xC0DE_1008, u64::from(cdc_spool::RECORD_LIMIT));
    let root = b.transactions.begin();
    let nested = b.transactions.begin_savepoint(root);
    let (before, after, reopened) = (layout("t", "a"), layout("u", "b"), layout("u", "b"));
    let mut expected = Vec::new();
    for n in 0..3000 {
        let (tx, layout) = match n {
            0..1000 => (root, &before),
            1000..2000 => (nested, &after),
            _ if n % 2 == 0 => (nested, &reopened),
            _ => (root, &after),
        };
        record(b.id, tx, layout, Raw::Insert { new: vec![(0, 0, format!("{n:0100}").into_bytes())] });
        let (table, column) = if n < 1000 { ("t", "a") } else { ("u", "b") };
        expected.push(format!("table public.{table}: INSERT: {column}[text]:'{n:0100}'"));
    }
    assert!(b.files(".part") >= 2, "nothing was spilled, so nothing is shown");
    b.commit(root, &[(root, true), (nested, true)]).release();
    for from in ["memory", "the spool"] {
        let told = b.slot.pending(0, 10).unwrap();
        let mut lines = Vec::new();
        let mut rels: Vec<Arc<RelationDesc>> = Vec::new();
        let mut read = told[0].read();
        while let Some(block) = read.next_block().unwrap() {
            for change in block.iter() {
                lines.push(text_change(change));
                if !rels.iter().any(|r| Arc::ptr_eq(r, change.rel())) {
                    rels.push(change.rel().clone());
                }
            }
        }
        assert_eq!(lines, expected, "from {from}");
        assert_eq!(rels.len(), 2);
        b.behind();
    }
    b.over();
}

/// Few bytes stored that are more text than one record holds: told whole, by
/// what was handed over and from the disk.
#[test]
fn a_small_transaction_with_much_text_is_told_whole() {
    let b = Bench::new(0xC0DE_1006, 1_000);
    let root = b.transactions.begin();
    for n in 0..20 {
        b.insert(root, n);
    }
    assert_eq!(b.files(".part"), 0, "spilled, so nothing is shown");
    b.commit(root, &[(root, true)]).release();
    let next = b.transactions.begin();
    b.insert(next, 20);
    b.commit(next, &[(next, true)]).release();
    let all = vec![(root as u32, (0..20).collect::<Vec<usize>>()), (next as u32, vec![20])];
    assert_eq!(b.told(), all);
    b.behind();
    assert_eq!(b.told(), all);
    assert_eq!((b.files(".part"), b.files(".log")), (0, 2));
    b.over();
}

/// One that ends without a commit leaves no file and is not told: rolled
/// back while open, and after its record was written.
#[test]
fn a_large_transaction_that_does_not_commit_leaves_nothing() {
    let b = Bench::new(0xC0DE_1003, 10_000);
    let open = b.transactions.begin();
    for n in 0..2000 {
        b.insert(open, n);
    }
    assert_eq!(b.files(".part"), 1);
    b.transactions.abort(open);
    discard(b.id, open);
    assert_eq!(b.files(".part"), 0);

    let failed = b.transactions.begin();
    for n in 0..2000 {
        b.insert(failed, n);
    }
    let prepared = b.prepared(failed, &[(failed, true)]).unwrap().unwrap();
    assert_eq!((b.files(".part"), b.files(".log")), (0, 1));
    // The commit fails here.
    b.transactions.abort(failed);
    drop(prepared);
    b.behind();
    assert!(b.told().is_empty());
    discard(b.id, failed);
    assert_eq!(b.files(".log"), 0);
    b.over();
}

/// A commit that fails while its record is made keeps the changes, those in
/// a file too: given again it tells all of them, once. The abort of one that
/// failed frees them.
#[cfg(unix)]
#[test]
fn a_commit_that_failed_and_is_given_again_tells_every_change() {
    for (id, count) in [(0xC0DE_1009u64, 3usize), (0xC0DE_100A, 2000)] {
        let b = Bench::new(id, u64::from(cdc_spool::RECORD_LIMIT));
        // No file can be made in the spool: it is not a directory.
        let aside = b.dir.with_file_name("aside");
        let blocked = |what: &dyn Fn()| {
            std::fs::rename(&b.dir, &aside).unwrap();
            std::fs::write(&b.dir, b"").unwrap();
            what();
            std::fs::remove_file(&b.dir).unwrap();
            std::fs::rename(&aside, &b.dir).unwrap();
        };
        let given_up = b.transactions.begin();
        for n in 0..count {
            b.insert(given_up, n);
        }
        blocked(&|| drop(b.prepared(given_up, &[(given_up, true)]).unwrap_err()));
        b.transactions.abort(given_up);
        discard(b.id, given_up);
        assert!(!BUFFER.contains_key(&(b.id, given_up)));
        assert_eq!(b.files(".part"), 0);

        let root = b.transactions.begin();
        let (kept, undone) = (b.transactions.begin_savepoint(root), b.transactions.begin_savepoint(root));
        b.transactions.rollback_savepoint(undone);
        for n in 0..count {
            b.insert([root, kept][n % 2], n);
        }
        b.insert(undone, 9);
        let members = [(root, true), (kept, true), (undone, false)];
        let parts = b.files(".part");
        assert_eq!(parts > 0, count > 1000);
        blocked(&|| {
            for _ in 0..2 {
                b.prepared(root, &members).unwrap_err();
            }
        });
        assert_eq!(b.files(".part"), parts, "its changes went with the failure");
        b.commit(root, &members).release();
        assert_eq!(b.files(".part"), 0);
        for _ in 0..2 {
            assert_eq!(b.told(), [(root as u32, (0..count).collect::<Vec<_>>())]);
            b.behind();
        }
        b.over();
    }
}

/// One of which nobody can say whether it is on disk holds back those after
/// it, so that a slot does not confirm past it; the spool has them all.
#[test]
fn a_commit_that_may_not_be_durable_holds_back_the_next() {
    let b = Bench::new(0xC0DE_1007, 10_000);
    let doubted = b.transactions.begin();
    b.insert(doubted, 1);
    b.commit(doubted, &[(doubted, true)]).hold();
    let next = b.transactions.begin();
    b.insert(next, 2);
    b.commit(next, &[(next, true)]).release();
    assert!(b.told().is_empty());
    b.behind();
    assert!(b.told().is_empty());
    let (read, _) = Spool::open(&b.dir).unwrap().read(0, u64::MAX, 10, &mut None, |_| Ok(true)).unwrap();
    assert_eq!(read.iter().map(|t| t.xid).collect::<Vec<_>>(), [doubted as u32, next as u32]);
    b.over();
}

/// The server stops between a record and its commit, and while one is still
/// written: neither is told, also once the outcome is forgotten, and the
/// next start frees their room.
#[test]
fn a_large_transaction_cut_off_by_a_crash_is_not_told() {
    let b = Bench::new(0xC0DE_1004, 10_000);
    let cut = b.transactions.begin();
    for n in 0..2000 {
        b.insert(cut, n);
    }
    drop(b.prepared(cut, &[(cut, true)]).unwrap().unwrap());
    let open = b.transactions.begin();
    for n in 0..2000 {
        b.insert(open, n);
    }
    let copy = b.dir.with_file_name("copy");
    std::fs::create_dir(&copy).unwrap();
    for e in std::fs::read_dir(&b.dir).unwrap() {
        let e = e.unwrap();
        std::fs::copy(e.path(), copy.join(e.file_name())).unwrap();
    }
    b.transactions.abort(cut);
    b.transactions.abort(open);
    b.transactions.forget_all_so_far();
    assert_eq!(b.transactions.outcome(cut), TxOutcome::Committed, "not forgotten, so nothing is shown");

    cdc_large::clear(&copy).unwrap();
    let spool = Spool::open(&copy).unwrap();
    assert_eq!(std::fs::read_dir(&copy).unwrap().filter(|e| e.as_ref().unwrap().path().extension().is_some_and(|x| x == "part")).count(), 0);
    let committed = |root: u64| b.transactions.recorded_outcome(root).map(|o| o == TxOutcome::Committed);
    let (read, end) = spool.read(0, u64::MAX, 10, &mut None, committed).unwrap();
    assert!(end && read.is_empty());
    assert_eq!(spool.segments().len(), 1);
    spool.drop_large(|root| !committed(root).unwrap());
    assert!(spool.segments().is_empty());
    discard(b.id, open);
    b.over();
}

/// Changes damaged on disk end in an error before the transaction's end is
/// told, and a build that does not know them says it cannot read them.
#[test]
fn damaged_or_unknown_changes_are_an_error() {
    let b = Bench::new(0xC0DE_1005, 10_000);
    let root = b.transactions.begin();
    for n in 0..2000 {
        b.insert(root, n);
    }
    b.commit(root, &[(root, true)]).release();
    let segment = std::fs::read_dir(&b.dir).unwrap().map(|e| e.unwrap().path()).find(|p| p.extension().is_some_and(|x| x == "log")).unwrap();
    let mut bytes = std::fs::read(&segment).unwrap();
    // The one frame 1.2.9 finds there: it has the version it knows and
    // promises changes that are not in it.
    let len = u32::from_le_bytes(bytes[0..4].try_into().unwrap()) as usize;
    assert_eq!(bytes[8], 1);
    assert!(cdc_spool::decode_body(&bytes[8..8 + len]).is_none());
    let middle = (bytes.len() / 2..).find(|at| bytes[*at..].starts_with(b"xx")).unwrap();
    bytes[middle] ^= 1;
    std::fs::write(&segment, &bytes).unwrap();
    b.behind();
    let told = b.slot.pending(0, 10).unwrap();
    assert!(rows(&told[0]).is_err());
    // Cut short.
    std::fs::write(&segment, &bytes[..middle]).unwrap();
    b.behind();
    assert!(b.slot.pending(0, 10).is_err());
    b.over();
}

/// A record of several megabytes among others, as earlier versions wrote
/// them: its changes are read as they are sent, and what follows is found.
#[test]
fn a_long_record_within_a_segment_is_read_a_block_at_a_time() {
    let dir = tempfile::tempdir().unwrap();
    let spool = Spool::open(dir.path()).unwrap();
    let rel = Arc::new(RelationDesc { id: 1, name: "t".into(), columns: Vec::new(), keyed: false });
    let many = |count: usize| -> Vec<Change> {
        (0..count).map(|n| Change::Insert { rel: rel.clone(), new: vec![Some(format!("{n:06}{}", "y".repeat(200)))] }).collect()
    };
    for (lsn, count) in [(1u64, 1usize), (2, 40_000), (3, 2)] {
        let body = cdc_spool::encode_changes(lsn as u32, 0, &many(count));
        spool.append(|| ((), lsn, lsn, body)).unwrap();
    }
    for spool in [spool, Spool::open(dir.path()).unwrap()] {
        assert_eq!(spool.max_lsn(), Some(3));
        let (read, end) = spool.read(0, u64::MAX, 10, &mut None, |_| Ok(true)).unwrap();
        assert!(end);
        assert!(read[1].changes.is_empty(), "held whole");
        let counts: Vec<usize> = read.iter().map(|t| rows(t).unwrap().len()).collect();
        assert_eq!(counts, [1, 40_000, 2]);
    }
}
