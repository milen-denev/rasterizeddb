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

/// What `sql` is refused with.
async fn refused(db: &Arc<Database>, sql: &str) -> String {
    let purpose = crate::core::rql::lexer_s1::recognize_query_purpose(sql).unwrap_or_else(|| panic!("cannot parse {sql}"));
    let out = crate::core::rql::executor::execute_with_sync(purpose, db.clone(), true).await;
    assert!(out.first() == Some(&3), "{sql} was not refused");
    String::from_utf8_lossy(&out[1..]).into_owned()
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

/// A table whose schema is lost for good is given up with `FORCE`: what it
/// held is let go of then, and not taken again by the next start.
///
/// Mutation: no `drop_unopened` after `drop_table`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_table_that_is_not_open_is_dropped_with_force() {
    let base = tempfile::tempdir().unwrap();
    let dir = base.path().join("db");
    let db = open(&dir).await;
    exec(&db, "CREATE TABLE far (id BIGINT)").await;
    let x = fill(&db, "far").await;
    close(&[&dir], db);

    std::fs::remove_file(dir.join("far_schema.db")).unwrap();
    let db = open(&dir).await;
    assert_eq!(held(&db), ["far"]);
    for sql in ["DROP TABLE far", "DROP TABLE IF EXISTS far", "DROP TABLE IF EXISTS far, other"] {
        let said = refused(&db, sql).await;
        assert!(said.starts_with("55000: ") && said.contains("FORCE"), "{sql}: {said}");
    }
    assert!(db.unopened_drop_refusal("DROP TABLE far", false).is_some());
    assert!(db.unopened_drop_refusal("/* c */ DROP TABLE far FORCE", true).is_some_and(|m| m.contains("transaction block")));
    assert!(db.unopened_drop_refusal("DROP TABLE far FORCE", false).is_none());
    assert!(db.unopened_drop_refusal("DROP TABLE near", false).is_none());
    assert_eq!(held(&db), ["far"]);

    exec(&db, "DROP TABLE far FORCE").await;
    assert!(held(&db).is_empty());
    let forgotten = forget(&db).await;
    assert!(forgotten > x, "forgotten below {forgotten} only: a dropped table still holds the horizon at {x}");
    assert!(!dir.join("far_pointers.db").exists(), "its files were left");
    assert!(refused(&db, "DROP TABLE far FORCE").await.contains("does not exist"));
    close(&[&dir], db);

    let db = open(&dir).await;
    assert!(held(&db).is_empty(), "the next start found the dropped table again");
    exec(&db, "CREATE TABLE far (id BIGINT)").await;
    exec(&db, "INSERT INTO far (id) VALUES (7)").await;
    assert_eq!(ids(&db, "far").await, vec![7]);
    exec(&db, "DROP TABLE far FORCE").await;
    assert!(!db.has_table("far"), "FORCE is no reason to keep a table that is open");
    close(&[&dir], db);
}

/// A table that a peer has dropped goes here too when it is not open, and is
/// taken as gone when the record failed after that and comes again. Refused as
/// a table that does not exist, the peer's stream stood still.
///
/// Mutation: `replication::server::keep_aside` without `unopened_drop_refusal`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_table_that_is_not_open_goes_when_a_peer_dropped_it() {
    use crate::replication::protocol::{ApplyStatus, TxnRecord};
    let base = tempfile::tempdir().unwrap();
    let dir = base.path().join("db");
    let db = open(&dir).await;
    exec(&db, "CREATE TABLE far (id BIGINT)").await;
    close(&[&dir], db);
    std::fs::remove_file(dir.join("far_schema.db")).unwrap();

    let db = open(&dir).await;
    assert!(db.is_unopened("far"));
    let replication = db.replication.clone();
    replication.set_config(crate::replication::ReplicationConfig { node_id: 1, ..Default::default() }).unwrap();
    replication.open_storage(None).unwrap();
    let apply = async || {
        let record = TxnRecord {
            origin: 2,
            seq: 1,
            commit_hlc: 1000,
            flags: 0,
            statements: vec!["DROP TABLE \"far\"".to_string(), "INSERT INTO nowhere (id) VALUES (1)".to_string()],
            tables: Vec::new(),
        };
        crate::replication::server::apply_batch(&db, &replication, vec![record], 0).await.remove(0)
    };
    let outcome = apply().await;
    assert_eq!(outcome.status, ApplyStatus::Conflict, "{}", outcome.message);
    assert!(outcome.message.contains("nowhere"), "{}", outcome.message);
    assert!(!db.is_unopened("far"));
    exec(&db, "CREATE TABLE nowhere (id BIGINT)").await;
    let outcome = apply().await;
    assert_eq!(outcome.status, ApplyStatus::Applied, "{}", outcome.message);
    assert_eq!(ids(&db, "nowhere").await, vec![1]);
    drop(replication);
    close(&[&dir], db);
}

/// Files that the next start puts back over a table hold the horizon as a
/// table that is not open does, but are none: dropped, there would be nothing
/// to put back.
///
/// Mutation: `unopened_key` without its look at `is_kept_aside`.
#[tokio::test]
async fn files_kept_for_the_next_start_are_not_dropped_with_force() {
    let base = tempfile::tempdir().unwrap();
    let dir = base.path().join("db");
    let db = open(&dir).await;
    for name in ["__txb_5_0_t", "__rwb_t", "__pt_0000000000000009"] {
        db.left_unopened(name);
        assert!(!db.is_unopened(name), "{name}");
        assert!(!db.drop_unopened(name, true).await.unwrap(), "{name}");
        assert!(held(&db).contains(&name.to_string()), "{name}");
    }
    assert!(!super::block_ddl::is_kept_aside("t"));
    close(&[&dir], db);
}

/// A table whose files say it is a ledger's is not dropped while its policy
/// cannot be asked.
///
/// Mutation: `remains_of` without its `admit` refusal.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_ledger_table_that_is_not_open_is_not_dropped() {
    let base = tempfile::tempdir().unwrap();
    let dir = base.path().join("db");
    let db = open(&dir).await;
    exec(&db, "CREATE TABLE far (id BIGINT)").await;
    exec(&db, "INSERT INTO far VALUES (1)").await;
    close(&[&dir], db);
    std::fs::remove_file(dir.join("far_schema.db")).unwrap();
    std::fs::write(dir.join("far_schema_LEDGER.db"), b"a policy").unwrap();
    let db = open(&dir).await;
    assert_eq!(held(&db), ["far"]);
    let said = refused(&db, "DROP TABLE far FORCE").await;
    assert!(said.starts_with("55000: ") && said.contains("ledger"), "{said}");
    assert_eq!(held(&db), ["far"]);
    assert!(dir.join("far_pointers.db").exists());
    close(&[&dir], db);
}

/// A drop that a block committed and a crash cut short is finished by the
/// start that opens the table, not given up by one that cannot.
///
/// Mutation: `finish_committed_drop` answers `Ok` for a table that is not open.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_committed_drop_waits_for_the_table_to_open() {
    let base = tempfile::tempdir().unwrap();
    let dir = base.path().join("db");
    let db = open(&dir).await;
    exec(&db, "CREATE TABLE far (id BIGINT)").await;
    exec(&db, "INSERT INTO far VALUES (1)").await;
    let incarnation = db.incarnation_of("far");
    assert_ne!(incarnation, 0);
    let tx = db.transactions.begin();
    db.transactions.mark_wrote(tx);
    db.transactions.commit(tx);
    // Into the log, as COMMIT puts it there before the drop runs.
    db.transactions.flush_deferred().unwrap();
    close(&[&dir], db);
    // As `block_ddl::encode` writes it.
    let body = format!("{tx}\ndropcommit\tfar\t{incarnation:032x}");
    let intent = dir.join(format!("__txddl_{tx:020}_{:06}.intent", 0));
    std::fs::write(&intent, format!("{body}\n{:016x}\n", crate::core::wal::file_id_for_name(&body))).unwrap();

    let (schema, aside) = (dir.join("far_schema.db"), base.path().join("aside"));
    std::fs::rename(&schema, &aside).unwrap();
    let db = open(&dir).await;
    assert_eq!(held(&db), ["far"]);
    assert!(intent.exists(), "the drop is forgotten, and the table comes back");
    close(&[&dir], db);

    let _ = std::fs::remove_file(&schema);
    std::fs::rename(&aside, &schema).unwrap();
    let db = open(&dir).await;
    assert!(!db.has_table("far") && !intent.exists());
    assert!(held(&db).is_empty());
    close(&[&dir], db);
}

/// A table in a location that waits for the operator holds the horizon too,
/// though nothing of it is looked at; taken out with its location, it lets
/// go, and stays out.
///
/// Mutations: no `not_open.hold` where the backend is not openable;
/// `drop_location` leaves the catalogue as it is.
#[cfg(feature = "storage_pools")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_table_in_an_unconfirmed_location_holds_until_the_location_is_dropped() {
    let base = tempfile::tempdir().unwrap();
    let (dir, disk) = (base.path().join("db"), base.path().join("disk"));
    std::fs::create_dir(&disk).unwrap();
    let db = open(&dir).await;
    db.storage.add_location(&path_str(&disk), crate::core::storage::LocationRole::Primary, 1, true).unwrap();
    db.storage.pin("far", &path_str(&disk)).unwrap();
    exec(&db, "CREATE TABLE far (id BIGINT)").await;
    let x = fill(&db, "far").await;
    close(&[&dir, &disk], db);

    // As a server its customers share records what nobody has confirmed.
    let file = dir.join("db_storage.cfg");
    let at = path_str(&disk);
    let mut marked = 0;
    let text: String = std::fs::read_to_string(&file)
        .unwrap()
        .lines()
        .map(|line| {
            let waits = line.split('\t').any(|field| field == at);
            marked += usize::from(waits);
            format!("{}{line}\n", if waits { "unconfirmed\t" } else { "" })
        })
        .collect();
    assert_eq!(marked, 2, "{text}");
    std::fs::write(&file, text).unwrap();

    let db = open(&dir).await;
    assert!(db.storage.is_waiting("far") && !db.has_table("far"));
    assert_eq!(held(&db), ["far"]);
    let forgotten = forget(&db).await;
    assert!(forgotten <= x, "forgotten below {forgotten}, past the aborted {x} of a table that waits");

    let drop = format!("STORAGE DROP LOCATION '{at}'");
    let said = crate::core::storage::sql::execute(&drop, &db).await.unwrap_err();
    assert!(said.contains("FORCE"), "{said}");
    assert_eq!(held(&db), ["far"]);
    let said = crate::core::storage::sql::execute(&format!("{drop} FORCE"), &db).await.unwrap().join("; ");
    assert!(said.contains("no longer: far"), "{said}");
    assert!(held(&db).is_empty());
    assert!(forget(&db).await > x);
    assert!(disk.join("far_schema.db").exists() && disk.join("far_pointers.db").exists(), "a file there was deleted");
    close(&[&dir], db);

    let db = open(&dir).await;
    assert!(held(&db).is_empty(), "the next start looked for the table again");
    exec(&db, "CREATE TABLE far (id BIGINT)").await;
    assert!(ids(&db, "far").await.is_empty());
    close(&[&dir], db);
}

/// A catalogue row with no rows on disk holds nothing back: there is no stamp
/// whose outcome could be asked for, and nothing would ever end the hold.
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
