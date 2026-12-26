//! A table that is not open holds the forgotten horizon where it was left
//! (`unopened.rs`): below it an aborted id reads as committed, so once the
//! table opens again a rolled-back row would be back.

use std::path::Path;

use rclite::Arc;

use super::Database;
use crate::core::mvcc::transaction::TxId;
use crate::core::storage_providers::traits::StorageIO;

fn path_str(p: &Path) -> String {
    p.to_string_lossy().into_owned()
}

async fn open(dir: &Path) -> Arc<Database> {
    std::fs::create_dir_all(dir).unwrap();
    let _ = crate::MAX_PERMITS_THREADS.set(4);
    let _ = crate::BATCH_SIZE.set(512);
    let _ = crate::core::processor::concurrent_processor::ENABLE_CACHE.set(false);
    Arc::new(Database::try_new_named(&path_str(dir), false, "unopened").await.unwrap())
}

fn close(dirs: &[&Path], db: Arc<Database>) {
    db.sync_durable().unwrap();
    drop(db);
    for dir in dirs {
        crate::core::wal::remove_for(&path_str(dir));
    }
}

async fn exec(db: &Arc<Database>, sql: &str) -> Vec<u8> {
    let purpose = crate::core::rql::lexer_s1::recognize_query_purpose(sql).unwrap_or_else(|| panic!("cannot parse {sql}"));
    let out = crate::core::rql::executor::execute_with_sync(purpose, db.clone(), true).await;
    assert!(!out.is_empty() && out[0] != 3, "{sql}: {}", String::from_utf8_lossy(&out));
    out
}

async fn ids(db: &Arc<Database>, table: &str) -> Vec<i64> {
    let out = exec(db, &format!("SELECT id FROM {table}")).await;
    let mut ids: Vec<i64> = crate::core::row::row::vec_into_rows(&out[1..])
        .unwrap()
        .iter()
        .map(|r| i64::from_le_bytes(r.columns[0].data.into_slice().try_into().unwrap()))
        .collect();
    ids.sort();
    ids
}

/// Row 1 committed and row 999 inserted by a transaction that aborts: its id.
async fn fill(db: &Arc<Database>, table: &str) -> TxId {
    exec(db, &format!("INSERT INTO {table} (id) VALUES (1)")).await;
    let x = db.transactions.begin();
    let sql = format!("INSERT INTO {table} (id) VALUES (999)");
    let purpose = crate::core::rql::lexer_s1::recognize_query_purpose(&sql).unwrap();
    let out = Box::pin(crate::core::rql::executor::execute_with_context(purpose, db.clone(), 0, x)).await;
    assert!(!out.is_empty() && out[0] != 3, "{}", String::from_utf8_lossy(&out));
    db.abort_transaction(x);
    assert_eq!(ids(db, table).await, vec![1]);
    x
}

/// Forgets as far as the registry lets it, with every open table swept.
async fn forget(db: &Arc<Database>) -> TxId {
    for _ in 0..9_000 {
        let tx = db.transactions.begin();
        db.transactions.commit(tx);
    }
    db.transactions.settle_now();
    for name in db.table_names() {
        if let Some(t) = db.table_for_tests(&name)
            && !t.is_shell()
        {
            t.neutralize_aborted_now().await.unwrap();
        }
    }
    db.transactions.try_forget()
}

fn held(db: &Database) -> Vec<String> {
    db.partition_maintenance().broken_pins()
}

/// A table whose schema cannot be read at a start holds the horizon below its
/// aborted row; opened at the next, it lets go.
///
/// Mutation: no `not_open.hold` at the unreadable schema.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_table_left_unopened_at_start_holds_forgetting_back() {
    let base = tempfile::tempdir().unwrap();
    let dir = base.path().join("db");
    let db = open(&dir).await;
    exec(&db, "CREATE TABLE far (id BIGINT)").await;
    exec(&db, "CREATE TABLE here (id BIGINT)").await;
    let x = fill(&db, "far").await;
    assert!(held(&db).is_empty());
    close(&[&dir], db);

    let (schema, aside) = (dir.join("far_schema.db"), base.path().join("aside"));
    std::fs::rename(&schema, &aside).unwrap();
    let db = open(&dir).await;
    assert!(!db.has_table("far"));
    assert_eq!(held(&db), ["far"], "what the table holds back is not said");
    let forgotten = forget(&db).await;
    assert!(forgotten <= x, "forgotten below {forgotten}, past the aborted {x} of a table that is not open");
    close(&[&dir], db);

    std::fs::rename(&aside, &schema).unwrap();
    let db = open(&dir).await;
    assert!(held(&db).is_empty());
    assert_eq!(ids(&db, "far").await, vec![1], "the rolled-back row came back");
    let forgotten = forget(&db).await;
    assert!(forgotten > x, "forgotten below {forgotten} only: something still holds the horizon at {x}");
    assert_eq!(ids(&db, "far").await, vec![1]);
    close(&[&dir], db);
}

/// A catalogue row with no rows on disk holds nothing back: there is no stamp
/// whose outcome could be asked for, and nothing would ever end the hold.
///
/// Mutation: `may_hold_rows` always true.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_table_whose_files_are_gone_holds_nothing_back() {
    let base = tempfile::tempdir().unwrap();
    let dir = base.path().join("db");
    let db = open(&dir).await;
    exec(&db, "CREATE TABLE far (id BIGINT)").await;
    let x = fill(&db, "far").await;
    close(&[&dir], db);

    for entry in std::fs::read_dir(&dir).unwrap().flatten() {
        let name = entry.file_name().to_string_lossy().into_owned();
        if name == "far.db" || name == "far.db.tmp" || name.starts_with("far_") {
            std::fs::remove_file(entry.path()).unwrap();
        }
    }
    // Twice: the first start makes the files again, empty.
    for _ in 0..2 {
        let db = open(&dir).await;
        assert!(!db.has_table("far"));
        assert!(held(&db).is_empty(), "{:?}", held(&db));
        let forgotten = forget(&db).await;
        assert!(forgotten > x, "forgotten below {forgotten} only: something still holds the horizon at {x}");
        close(&[&dir], db);
    }
}

/// The same for a table on a storage location that is missing for a while.
///
/// Unix only: Windows does not rename a directory while a file in it is open,
/// and this process keeps handles of the files it has read.
#[cfg(all(unix, feature = "storage_pools"))]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_table_on_a_missing_location_holds_forgetting_back() {
    let base = tempfile::tempdir().unwrap();
    let (dir, disk, away) = (base.path().join("db"), base.path().join("disk"), base.path().join("away"));
    std::fs::create_dir(&disk).unwrap();
    let db = open(&dir).await;
    db.storage.add_location(&path_str(&disk), crate::core::storage::LocationRole::Primary, 1, true).unwrap();
    db.storage.pin("far", &path_str(&disk)).unwrap();
    exec(&db, "CREATE TABLE far (id BIGINT)").await;
    let x = fill(&db, "far").await;
    assert!(disk.join("far.db").exists());
    close(&[&dir, &disk], db);

    std::fs::rename(&disk, &away).unwrap();
    let db = open(&dir).await;
    assert!(!db.has_table("far"));
    assert_eq!(held(&db), ["far"]);
    let forgotten = forget(&db).await;
    assert!(forgotten <= x, "forgotten below {forgotten}, past the aborted {x} of a table whose location is missing");
    close(&[&dir, &disk], db);

    // The open may have made the directory again.
    let _ = std::fs::remove_dir_all(&disk);
    std::fs::rename(&away, &disk).unwrap();
    let db = open(&dir).await;
    assert_eq!(ids(&db, "far").await, vec![1], "the rolled-back row came back");
    assert!(held(&db).is_empty());
    close(&[&dir, &disk], db);
}

/// A schema change that leaves a table that cannot be opened: from there on
/// it is as one left unopened at a start.
///
/// Mutation: no `left_unopened` where the reload takes the table out.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_failed_reload_holds_forgetting_back() {
    let base = tempfile::tempdir().unwrap();
    let dir = base.path().join("db");
    let db = open(&dir).await;
    exec(&db, "CREATE TABLE far (id BIGINT)").await;
    let x = fill(&db, "far").await;
    let reloaded = db
        .reload_with("far", |old| async move { old.io_schema.truncate(0).await.map_err(|e| e.to_string()) })
        .await;
    assert!(matches!(reloaded, Err(super::reload::ReloadFailure::Reopen(_))), "{reloaded:?}");
    assert!(!db.has_table("far"));
    assert_eq!(held(&db), ["far"]);
    let forgotten = forget(&db).await;
    assert!(forgotten <= x, "forgotten below {forgotten}, past the aborted {x} of a table that is not open");
    close(&[&dir], db);
}

/// A rename that could not take the old name out of the catalogue leaves a
/// row and files that the next start may open: held until it has seen to them.
#[tokio::test]
async fn a_rename_left_half_done_holds_forgetting_back() {
    let base = tempfile::tempdir().unwrap();
    let dir = base.path().join("db");
    let db = open(&dir).await;
    exec(&db, "CREATE TABLE far (id BIGINT)").await;
    fill(&db, "far").await;
    super::test_hooks::FAIL_TOMBSTONE.with(|f| f.set(true));
    db.rename_table("far", "near").await.unwrap();
    assert!(!super::test_hooks::FAIL_TOMBSTONE.with(|f| f.replace(false)), "the tombstone was never attempted");
    assert_eq!(held(&db), ["far"]);
    assert_eq!(ids(&db, "near").await, vec![1]);
    close(&[&dir], db);

    let db = open(&dir).await;
    assert!(held(&db).is_empty());
    assert!(!db.has_table("far"));
    assert_eq!(ids(&db, "near").await, vec![1]);
    close(&[&dir], db);
}

/// What a name holds goes with a drop, but not while the catalogue still
/// names another table by it: one created while the first one's disk was away.
///
/// Mutation: `settle_unopened` lets go without looking at the rows.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_drop_lets_go_only_when_no_other_table_has_the_name() {
    let base = tempfile::tempdir().unwrap();
    let dir = base.path().join("db");
    let db = open(&dir).await;
    for (name, another) in [("one", false), ("two", true)] {
        exec(&db, &format!("CREATE TABLE {name} (id BIGINT)")).await;
        db.left_unopened(name);
        if another {
            db.write_catalogue_row(name, 0).await.unwrap();
        }
        db.settle_unopened(name).await;
        assert_eq!(held(&db).contains(&name.to_string()), another, "{name}, open");
        db.left_unopened(name);
        exec(&db, &format!("DROP TABLE {name}")).await;
        assert_eq!(held(&db).contains(&name.to_string()), another, "{name}, dropped");
    }
    close(&[&dir], db);
}
