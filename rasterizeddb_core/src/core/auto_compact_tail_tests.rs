//! Compactions that keep their files' tails, run one after another.
//!
//! A compaction whose checkpoint declines leaves the slots it moved records
//! out of in the pointer file. They used to carry the moved rows' stamps, and
//! `VersionHorizon::is_reclaimable` read a stamp before the `deleted` flag: a
//! slot whose `xmax` had rolled back, or was held by an open snapshot, counted
//! as one more live row naming the same bytes. The next compaction gave each
//! room of its own, moved real rows past the end of the rows file, and the one
//! after that dropped them.
//!
//! The tails are kept here with a zero [`CHECKPOINT_BUDGET`], so nothing
//! depends on timing.

use super::*;
use crate::core::mvcc::transaction::{NO_TX, TxId};
use crate::core::row::row_pointer::{ROW_POINTER_RECORD_LEN, RowPointer};
use crate::core::row::table::compact_test_hooks::UNREADABLE_ROW;
use crate::core::storage_providers::traits::StorageIO;
use crate::core::vacuum::CompactReport;

type Db = rclite::Arc<Database>;
type DbTable = crate::core::row::table::Table<crate::core::storage_providers::backend::DbStorageProvider>;

/// Rows deleted ahead of the live ones, so every live record has to move.
const DEAD: usize = 60;
const LIVE: usize = 30;

async fn open(root: &std::path::Path) -> Db {
    rclite::Arc::new(Database::new_named(root.to_str().expect("utf-8"), false, "compacttail").await)
}

fn close(db: Db, root: &std::path::Path) {
    drop(db);
    crate::core::wal::remove_for(root.to_str().expect("utf-8"));
}

fn purpose(sql: &str) -> crate::core::rql::lexer_s1::QueryPurpose {
    crate::core::rql::lexer_s1::recognize_query_purpose(sql).unwrap_or_else(|| panic!("{sql}"))
}

async fn run(db: &Db, sql: &str) -> Vec<u8> {
    let r = crate::core::rql::executor::execute_with_sync(purpose(sql), db.clone(), true).await;
    assert_ne!(r.first(), Some(&3), "{sql}: {}", String::from_utf8_lossy(&r));
    r
}

async fn run_in(db: &Db, tx: TxId, sql: &str) -> Vec<u8> {
    let r = crate::core::rql::executor::execute_in_txn(purpose(sql), db.clone(), tx).await;
    assert_ne!(r.first(), Some(&3), "{sql}: {}", String::from_utf8_lossy(&r));
    r
}

/// The one text column of a result, sorted.
fn texts(result: &[u8]) -> Vec<String> {
    let rows = crate::core::row::row::vec_into_rows(&result[1..]).expect("rows");
    let mut out: Vec<String> = rows
        .iter()
        .map(|r| {
            let c = r.columns.iter().next().expect("a column");
            String::from_utf8_lossy(c.data.into_slice()).into_owned()
        })
        .collect();
    out.sort();
    out
}

fn label(id: usize) -> String {
    format!("{id:05}-{}", "x".repeat(300))
}

fn labels(ids: std::ops::Range<usize>) -> Vec<String> {
    ids.map(label).collect()
}

async fn insert(db: &Db, table: &str, ids: std::ops::Range<usize>) {
    let values: Vec<String> = ids.map(|i| format!("({i}, '{}')", label(i))).collect();
    run(db, &format!("INSERT INTO {table} (id, label) VALUES {}", values.join(", "))).await;
}

/// Short rows inserted and deleted: slots to close, next to no bytes.
async fn dead_slots(db: &Db, table: &str) {
    let values: Vec<String> = (0..DEAD).map(|i| format!("({}, 'd')", 90_000 + i)).collect();
    run(db, &format!("INSERT INTO {table} (id, label) VALUES {}", values.join(", "))).await;
    run(db, &format!("DELETE FROM {table} WHERE id >= 90000")).await;
}

/// `table` with [`DEAD`] dead slots, then the rows `0..LIVE`.
async fn fill(db: &Db, table: &str) -> rclite::Arc<DbTable> {
    run(db, &format!("CREATE TABLE {table} (id INT, label TEXT)")).await;
    dead_slots(db, table).await;
    insert(db, table, 0..LIVE).await;
    let t = db.table_for_tests(table).expect("the table").clone();
    t.wait_filters_ready().await.expect("the filter");
    t
}

/// `sql` in a transaction that rolls back. Returns the transaction's id.
async fn rolled_back(db: &Db, sql: &str) -> TxId {
    let tx = db.transactions.begin();
    run_in(db, tx, sql).await;
    db.abort_transaction(tx);
    tx
}

async fn compact_keeping_tails(t: &DbTable) -> CompactReport {
    let report = CHECKPOINT_BUDGET.scope(Duration::ZERO, t.compact()).await.expect("compaction");
    assert!(report.truncation_skipped.is_some(), "the tails were cut");
    report
}

/// The whole of the rows file and of the pointer file.
async fn contents(t: &DbTable) -> (Vec<u8>, Vec<u8>) {
    let d = t.data().expect("data");
    let mut rows = vec![0u8; d.io_rows.get_len().await as usize];
    d.io_rows.read_data_into_buffer(&mut 0, &mut rows).await.expect("the rows file");
    let mut pointers = vec![0u8; d.io_pointers.get_len().await as usize];
    d.io_pointers.read_data_into_buffer(&mut 0, &mut pointers).await.expect("the pointer file");
    (rows, pointers)
}

async fn records(t: &DbTable) -> Vec<RowPointer> {
    let (_, pointers) = contents(t).await;
    pointers.chunks_exact(ROW_POINTER_RECORD_LEN).map(RowPointer::from_slice_unknown).collect()
}

/// Writes pointer records over the slots given, as another build left them.
async fn overwrite(t: &DbTable, changed: &[(usize, RowPointer)]) {
    let d = t.data().expect("data");
    let txn = d.io_pointers.begin_txn();
    for (slot, pointer) in changed {
        let at = (slot * ROW_POINTER_RECORD_LEN) as u64;
        pointer.save_at_in_txn(&*d.io_pointers, at, txn).await.expect("the record");
    }
    d.io_pointers.commit_durable(txn).await.expect("commit");
}

/// Rows a transaction stamped and then rolled back stay one row each, through
/// compactions that keep their tails, inserts between them and a restart.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rolled_back_writes_survive_compactions_that_keep_their_tails() {
    for (table, sql) in [
        ("tail_del", "DELETE FROM tail_del"),
        ("tail_upd", "UPDATE tail_upd SET label = 'gone'"),
    ] {
        let dir = tempfile::tempdir().expect("dir");
        let db = open(dir.path()).await;
        let t = fill(&db, table).await;
        rolled_back(&db, sql).await;
        let select = format!("SELECT label FROM {table}");
        let mut rows = LIVE;
        for round in 1..=3 {
            let report = compact_keeping_tails(&t).await;
            assert_eq!(report.live_rows, rows as u64, "{sql}, compaction {round}: {report:?}");
            assert_eq!(texts(&run(&db, &select).await), labels(0..rows), "{sql}, compaction {round}");
            insert(&db, table, rows..rows + 5).await;
            rows += 5;
            dead_slots(&db, table).await;
            rolled_back(&db, sql).await;
        }
        drop(t);
        close(db, dir.path());

        let db = open(dir.path()).await;
        assert_eq!(texts(&run(&db, &select).await), labels(0..rows), "{sql}, reopened");
        let t = db.table_for_tests(table).expect("the table").clone();
        assert_eq!(compact_keeping_tails(&t).await.live_rows, rows as u64, "{sql}, reopened");
        assert_eq!(texts(&run(&db, &select).await), labels(0..rows), "{sql}, reopened and compacted");
        drop(t);
        close(db, dir.path());
    }
}

/// The same where the deleter committed and an open repeatable-read snapshot
/// still sees what it deleted: both versions are carried, each once.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn versions_a_snapshot_holds_are_carried_once() {
    let dir = tempfile::tempdir().expect("dir");
    let db = open(dir.path()).await;
    let t = fill(&db, "tail_held").await;
    let reader = db.transactions.begin();
    db.transactions.pin_snapshot(reader);
    run(&db, "UPDATE tail_held SET label = 'new'").await;
    let select = "SELECT label FROM tail_held";
    for round in 1..=3 {
        let report = compact_keeping_tails(&t).await;
        assert_eq!(report.live_rows, 2 * LIVE as u64, "compaction {round}: {report:?}");
        assert_eq!(texts(&run_in(&db, reader, select).await), labels(0..LIVE), "the snapshot, compaction {round}");
        assert_eq!(texts(&run(&db, select).await), vec!["new".to_string(); LIVE], "compaction {round}");
    }
    db.abort_transaction(reader);
    assert_eq!(compact_keeping_tails(&t).await.live_rows, LIVE as u64);
    assert_eq!(texts(&run(&db, select).await), vec!["new".to_string(); LIVE]);
    drop(t);
    close(db, dir.path());
}

/// A partition is compacted by the same code, on its own.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_partition_keeps_its_rows_through_kept_tails() {
    let dir = tempfile::tempdir().expect("dir");
    let db = open(dir.path()).await;
    run(&db, "CREATE TABLE tail_part (id INT PRIMARY KEY, label TEXT) PARTITION BY HASH (id) PARTITIONS 2").await;
    dead_slots(&db, "tail_part").await;
    insert(&db, "tail_part", 0..LIVE).await;
    rolled_back(&db, "DELETE FROM tail_part").await;
    let Some(crate::core::database::Relation::Partitioned(pt)) = db.relation("tail_part") else {
        panic!("tail_part is not partitioned");
    };
    for round in 1..=3 {
        let mut live = 0;
        for (_, part) in pt.open_partitions_now() {
            live += compact_keeping_tails(&part).await.live_rows;
        }
        assert_eq!(live, LIVE as u64, "compaction {round}");
        assert_eq!(texts(&run(&db, "SELECT label FROM tail_part").await), labels(0..LIVE), "compaction {round}");
    }
    drop(pt);
    close(db, dir.path());
}

/// What an earlier build left on disk: emptied slots with the moved rows'
/// stamps. The slots this build leaves carry no deleter; the old ones are
/// dead too, and the next compaction is right.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn stamped_empty_slots_from_an_earlier_build_are_dead() {
    let dir = tempfile::tempdir().expect("dir");
    let db = open(dir.path()).await;
    let t = fill(&db, "tail_old").await;
    let tx = rolled_back(&db, "DELETE FROM tail_old").await;
    compact_keeping_tails(&t).await;
    let emptied: Vec<(usize, RowPointer)> =
        records(&t).await.into_iter().enumerate().filter(|(_, p)| p.deleted).collect();
    assert_eq!(emptied.len(), LIVE, "one emptied slot for each record moved");
    assert!(emptied.iter().all(|(_, p)| p.xmax == NO_TX), "an emptied slot kept the row's deleter");

    let stamped: Vec<(usize, RowPointer)> = emptied
        .into_iter()
        .map(|(slot, mut p)| {
            p.xmax = tx;
            (slot, p)
        })
        .collect();
    overwrite(&t, &stamped).await;
    for round in 1..=2 {
        assert_eq!(compact_keeping_tails(&t).await.live_rows, LIVE as u64, "compaction {round}");
        assert_eq!(texts(&run(&db, "SELECT label FROM tail_old").await), labels(0..LIVE), "compaction {round}");
    }
    drop(t);
    close(db, dir.path());
}

/// A row to keep that is not whole inside the rows file, wholly or partly
/// past its end, or that overlaps another: the compaction is refused, and
/// neither file changes. It used to drop the first and go on.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_row_outside_the_file_or_over_another_refuses_the_compaction() {
    let dir = tempfile::tempdir().expect("dir");
    let db = open(dir.path()).await;
    let t = fill(&db, "tail_out").await;
    let rows_len = t.data().expect("data").io_rows.get_len().await;
    let last = DEAD + LIVE - 1;
    let all = records(&t).await;
    let good = all[last].clone();
    for (position, why) in [
        (rows_len + 10, "lies outside"),
        (rows_len - 1, "lies outside"),
        (all[last - 1].position + 1, "overlaps"),
    ] {
        let mut bad = good.clone();
        bad.position = position;
        overwrite(&t, &[(last, bad)]).await;
        let before = contents(&t).await;
        let refused = CHECKPOINT_BUDGET.scope(Duration::ZERO, t.compact()).await;
        let e = refused.err().unwrap_or_else(|| panic!("compacted with a row at {position}")).to_string();
        assert!(e.contains(why), "{e}");
        assert!(contents(&t).await == before, "a refused compaction changed a file ({why})");
    }
    overwrite(&t, &[(last, good)]).await;
    assert_eq!(compact_keeping_tails(&t).await.live_rows, LIVE as u64);
    assert_eq!(texts(&run(&db, "SELECT label FROM tail_out").await), labels(0..LIVE));
    drop(t);
    close(db, dir.path());
}

/// A row that cannot be read ends the compaction and changes neither file:
/// found by the check before the first move (0), or by the move itself, after
/// other rows moved in the same transaction (1). It used to be left where it
/// was while the rows after it were packed over it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_row_that_cannot_be_read_aborts_the_compaction() {
    let dir = tempfile::tempdir().expect("dir");
    let db = open(dir.path()).await;
    let t = fill(&db, "tail_read").await;
    for reads_that_succeed in [0, 1] {
        let before = contents(&t).await;
        UNREADABLE_ROW.with(|h| h.set(Some(((DEAD + LIVE / 2) as u64, reads_that_succeed))));
        let outcome = t.compact().await;
        let left = UNREADABLE_ROW.with(|h| h.take());
        assert_eq!(left, None, "the failing read was never made");
        let e = outcome.expect_err("compacted past a row it could not read").to_string();
        assert!(e.contains("could not be read"), "{e}");
        assert!(contents(&t).await == before, "a compaction that failed changed a file ({reads_that_succeed})");
        assert_eq!(texts(&run(&db, "SELECT label FROM tail_read").await), labels(0..LIVE));
    }
    // The move's transaction was ended: an open one keeps the log from ever
    // being checkpointed, and the tails would be kept.
    let report = t.compact().await.expect("compaction");
    assert_eq!(report.live_rows, LIVE as u64);
    assert!(report.truncation_skipped.is_none(), "{report:?}");
    assert_eq!(texts(&run(&db, "SELECT label FROM tail_read").await), labels(0..LIVE));
    drop(t);
    close(db, dir.path());
}
