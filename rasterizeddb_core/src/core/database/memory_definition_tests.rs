//! A table placed on `memory:` through a restart: its rows go, the table
//! stays.
//!
//! It used to lose both. The catalogue row and the placement are on disk and
//! survived; the schema was a buffer of the process and did not, so the table
//! came back as a name that could not be read, dropped, or (cleanly) created
//! again, with an error logged at every start. The definition is now kept in
//! `<table>.memdef` beside the catalogue (`memory_seed`,
//! `storage_providers::memory::DefinitionSink`), and these hold what that
//! promises: the table reopens empty with the schema it had, every DDL keeps
//! the file in step, a move to or from memory writes or removes it, a drop
//! removes it, and a table from before the file existed is forgotten quietly.
//!
//! Driven through the executor and `STORAGE` statements, as the server drives
//! them, with a reopen of the database where the restart is the question.

use std::path::Path;

use rclite::Arc;

use super::{Database, catalogue_has_row};
use crate::core::row::row::{Row, vec_into_rows};
use crate::core::rql::executor::execute;
use crate::core::rql::lexer_s1::recognize_query_purpose;
use crate::core::storage::TableBackend;

fn init_globals() {
    let _ = crate::MAX_PERMITS_THREADS.set(4);
    let _ = crate::BATCH_SIZE.set(1024);
}

async fn open(dir: &Path) -> Arc<Database> {
    Arc::new(Database::new_named(&dir.to_string_lossy(), false, "memorydefinitiontests").await)
}

async fn run(database: &Arc<Database>, sql: &str) -> Vec<u8> {
    let purpose = recognize_query_purpose(sql).unwrap_or_else(|| panic!("unrecognised: {sql}"));
    execute(purpose, database.clone()).await
}

fn is_error(response: &[u8]) -> bool {
    response.first() == Some(&3)
}

#[track_caller]
fn expect_ok(response: &[u8], sql: &str) {
    if is_error(response) {
        panic!("`{}` failed: {}", sql, String::from_utf8_lossy(&response[1..]));
    }
}

async fn ok(database: &Arc<Database>, sql: &str) {
    expect_ok(&run(database, sql).await, sql);
}

async fn fails(database: &Arc<Database>, sql: &str) -> bool {
    is_error(&run(database, sql).await)
}

async fn rows(database: &Arc<Database>, sql: &str) -> Vec<Row> {
    let response = run(database, sql).await;
    expect_ok(&response, sql);
    vec_into_rows(&response[1..]).expect("a decodable result set")
}

async fn storage(database: &Arc<Database>, sql: &str) -> Vec<String> {
    crate::core::storage::sql::execute(sql, database)
        .await
        .unwrap_or_else(|e| panic!("{sql} failed: {e}"))
}

fn int(row: &Row, column: usize) -> Option<i64> {
    let cell = &row.columns[column];
    if cell.column_type == crate::core::db_type::DbType::NULL {
        return None;
    }
    let bytes = cell.data.into_slice();
    Some(match bytes.len() {
        0 => return None,
        2 => i16::from_le_bytes(bytes.try_into().unwrap()) as i64,
        4 => i32::from_le_bytes(bytes.try_into().unwrap()) as i64,
        8 => i64::from_le_bytes(bytes.try_into().unwrap()),
        n => panic!("an integer cell of {n} bytes"),
    })
}

async fn ints(database: &Arc<Database>, sql: &str) -> Vec<Option<i64>> {
    rows(database, sql).await.iter().map(|r| int(r, 0)).collect()
}

async fn count(database: &Arc<Database>, table: &str) -> usize {
    rows(database, &format!("SELECT id FROM {table}")).await.len()
}

/// The table's whole definition as it is open now: every column with its
/// type and flags, the primary key, and every declaration its sidecars hold
/// (defaults, keys, checks, index declarations).
fn definition(database: &Arc<Database>, table: &str) -> String {
    let handle = database
        .table_for_tests(table)
        .unwrap_or_else(|| panic!("{table} is not open"));
    format!("{:#?}", handle.schema)
}

/// Each live secondary index of `table`: its name, and the entries it holds.
fn indexes(database: &Arc<Database>, table: &str) -> Vec<(String, usize)> {
    let handle = database
        .table_for_tests(table)
        .unwrap_or_else(|| panic!("{table} is not open"));
    let mut out: Vec<(String, usize)> = handle
        .indexes()
        .unwrap()
        .map(|view| view.list().iter().map(|i| (i.decl.name.clone(), i.sizes().1)).collect())
        .unwrap_or_default();
    out.sort();
    out
}

/// Files in `dir` whose name begins with `prefix` or ends in `.memdef`.
fn files(dir: &Path, prefix: &str) -> Vec<String> {
    let mut out: Vec<String> = std::fs::read_dir(dir)
        .unwrap()
        .flatten()
        .map(|e| e.file_name().to_string_lossy().into_owned())
        .filter(|n| n.starts_with(prefix) || n.contains(".memdef"))
        .collect();
    out.sort();
    out
}

async fn in_catalogue(database: &Arc<Database>, table: &str) -> bool {
    catalogue_has_row(&database.db_io_pointers, &database.db_io_rows, &database.db_io_schema, table).await
}

const CREATE: &str = "CREATE TABLE scratch (id BIGINT PRIMARY KEY, label TEXT DEFAULT 'none', n INT NOT NULL)";

async fn create_in_memory(database: &Arc<Database>) {
    storage(database, "STORAGE PLACE TABLE scratch AT 'memory:'").await;
    ok(database, CREATE).await;
    ok(database, "CREATE INDEX scratch_n ON scratch (n)").await;
}

/// The restart itself: rows gone, everything else as it was, and usable.
///
/// Mutation: `memory_seed` builds a plain memory provider (no definition
/// kept); the reopened database has no table `scratch`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_memory_table_comes_back_empty_with_its_definition() {
    init_globals();
    let dir = tempfile::tempdir().unwrap();
    let (before, indexes_before) = {
        let db = open(dir.path()).await;
        create_in_memory(&db).await;
        ok(&db, "INSERT INTO scratch (id, label, n) VALUES (1, 'a', 10), (2, 'b', 20)").await;
        assert_eq!(count(&db, "scratch").await, 2);
        assert_eq!(
            files(dir.path(), "scratch"),
            vec!["scratch.memdef".to_string()],
            "an in-memory table keeps its definition file in the directory and nothing else"
        );
        let names: Vec<String> = indexes(&db, "scratch").into_iter().map(|(name, _)| name).collect();
        assert!(names.iter().any(|n| n == "scratch_n"), "no scratch_n among {names:?}");
        (definition(&db, "scratch"), names)
    };

    let db = open(dir.path()).await;
    assert_eq!(db.storage.backend_of("scratch"), Some(TableBackend::Memory));
    assert!(db.table_for_tests("scratch").is_some(), "the table did not come back");
    assert_eq!(count(&db, "scratch").await, 0, "its rows came back from memory");
    assert_eq!(definition(&db, "scratch"), before, "the definition changed across the restart");
    let after: Vec<(String, usize)> = indexes(&db, "scratch");
    assert_eq!(
        after.iter().map(|(name, _)| name.clone()).collect::<Vec<_>>(),
        indexes_before,
        "the indexes changed across the restart"
    );
    assert!(after.iter().all(|(_, entries)| *entries == 0), "an index came back with entries: {after:?}");

    // Usable: the default applies, NOT NULL and the primary key hold, and
    // the secondary index takes the new rows.
    ok(&db, "INSERT INTO scratch (id, n) VALUES (1, 5)").await;
    ok(&db, "INSERT INTO scratch (id, label, n) VALUES (2, 'two', 5), (3, 'three', 7)").await;
    assert!(fails(&db, "INSERT INTO scratch (id, n) VALUES (1, 9)").await, "a duplicate primary key went in");
    assert!(fails(&db, "INSERT INTO scratch (id, label) VALUES (4, 'x')").await, "a NULL went into a NOT NULL column");
    assert_eq!(rows(&db, "SELECT id FROM scratch WHERE label = 'none'").await.len(), 1, "the DEFAULT was lost");
    let mut by_n = ints(&db, "SELECT id FROM scratch WHERE n = 5").await;
    by_n.sort();
    assert_eq!(by_n, vec![Some(1), Some(2)]);
    let live = indexes(&db, "scratch");
    let n_index = live.iter().find(|(name, _)| name == "scratch_n").unwrap();
    assert_eq!(n_index.1, 3, "the rebuilt index does not hold the rows inserted since: {live:?}");
    assert_eq!(files(dir.path(), "scratch"), vec!["scratch.memdef".to_string()]);
}

/// Every DDL keeps the file in step: what is open before the restart is what
/// opens after it.
///
/// Mutation: `MemoryStorageProvider::changed` does nothing; the table reopens
/// with the columns `CREATE TABLE` gave it, or not at all.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn alters_and_indexes_on_a_memory_table_survive_a_restart() {
    init_globals();
    let dir = tempfile::tempdir().unwrap();
    let (before, indexes_before) = {
        let db = open(dir.path()).await;
        create_in_memory(&db).await;
        // With a row in it, so ADD COLUMN takes the rewrite (backup, discard,
        // recreate, fill), and then on the metadata path.
        ok(&db, "INSERT INTO scratch (id, label, n) VALUES (1, 'a', 10)").await;
        ok(&db, "ALTER TABLE scratch ADD COLUMN extra BIGINT DEFAULT 5").await;
        assert_eq!(ints(&db, "SELECT extra FROM scratch WHERE id = 1").await, vec![Some(5)]);
        ok(&db, "ALTER TABLE scratch RENAME COLUMN label TO title").await;
        ok(&db, "ALTER TABLE scratch ADD COLUMN gone INT").await;
        ok(&db, "ALTER TABLE scratch DROP COLUMN gone").await;
        ok(&db, "CREATE INDEX scratch_extra ON scratch (extra)").await;
        ok(&db, "CREATE INDEX scratch_tmp ON scratch (title)").await;
        ok(&db, "DROP INDEX scratch_tmp").await;
        ok(&db, "ALTER TABLE scratch RENAME TO renamed").await;
        assert_eq!(count(&db, "renamed").await, 1);
        assert_eq!(
            files(dir.path(), "scratch"),
            vec!["renamed.memdef".to_string()],
            "the definition did not follow the rename, or a backup's was left behind"
        );
        let names: Vec<String> = indexes(&db, "renamed").into_iter().map(|(name, _)| name).collect();
        (definition(&db, "renamed"), names)
    };

    let db = open(dir.path()).await;
    assert!(db.table_for_tests("scratch").is_none(), "the old name came back");
    assert!(!in_catalogue(&db, "scratch").await);
    assert_eq!(count(&db, "renamed").await, 0);
    assert_eq!(definition(&db, "renamed"), before, "the definition changed across the restart");
    let names: Vec<String> = indexes(&db, "renamed").into_iter().map(|(name, _)| name).collect();
    assert_eq!(names, indexes_before);
    assert!(!names.iter().any(|n| n == "scratch_tmp"), "a dropped index came back");
    ok(&db, "INSERT INTO renamed (id, n) VALUES (7, 1)").await;
    assert_eq!(ints(&db, "SELECT extra FROM renamed WHERE id = 7").await, vec![Some(5)]);
    assert_eq!(rows(&db, "SELECT id FROM renamed WHERE title = 'none'").await.len(), 1);
    assert!(fails(&db, "SELECT gone FROM renamed").await, "a dropped column came back");
}

/// A move onto memory writes the definition, a move off it removes it, and
/// each side of each move reopens as what it is.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_move_to_and_from_memory_keeps_the_definition_in_step() {
    init_globals();
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().to_string_lossy().into_owned();
    let before = {
        let db = open(dir.path()).await;
        ok(&db, CREATE).await;
        ok(&db, "CREATE INDEX scratch_n ON scratch (n)").await;
        ok(&db, "INSERT INTO scratch (id, label, n) VALUES (1, 'a', 10), (2, 'b', 20)").await;
        assert!(!files(dir.path(), "scratch").contains(&"scratch.memdef".to_string()));
        let before = definition(&db, "scratch");

        storage(&db, "STORAGE MOVE TABLE scratch TO 'memory:'").await;
        assert_eq!(count(&db, "scratch").await, 2, "the move lost the rows");
        assert_eq!(definition(&db, "scratch"), before);
        let left: Vec<String> = files(dir.path(), "scratch").into_iter().filter(|f| f.ends_with(".db")).collect();
        assert_eq!(left, Vec::<String>::new(), "the moved table's files stayed");
        assert!(files(dir.path(), "scratch").contains(&"scratch.memdef".to_string()));
        before
    };

    {
        let db = open(dir.path()).await;
        assert_eq!(db.storage.backend_of("scratch"), Some(TableBackend::Memory));
        assert_eq!(count(&db, "scratch").await, 0);
        assert_eq!(definition(&db, "scratch"), before, "the moved table's definition changed across the restart");
        ok(&db, "INSERT INTO scratch (id, n) VALUES (3, 30)").await;

        storage(&db, &format!("STORAGE MOVE TABLE scratch TO '{root}'")).await;
        assert_eq!(count(&db, "scratch").await, 1);
        assert!(
            !files(dir.path(), "scratch").iter().any(|f| f.contains(".memdef")),
            "a table moved off memory left its definition file: {:?}",
            files(dir.path(), "scratch")
        );
        db.sync_durable().unwrap();
    }

    let db = open(dir.path()).await;
    assert_eq!(ints(&db, "SELECT id FROM scratch").await, vec![Some(3)], "the table moved back to files lost its row");
    assert_eq!(definition(&db, "scratch"), before);
    assert_eq!(rows(&db, "SELECT id FROM scratch WHERE label = 'none'").await.len(), 1);
}

/// A dropped table leaves nothing: no file, no catalogue row, and its name
/// is a new table's to take, with that table's definition.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_dropped_memory_table_leaves_no_ghost() {
    init_globals();
    let dir = tempfile::tempdir().unwrap();
    {
        let db = open(dir.path()).await;
        create_in_memory(&db).await;
        ok(&db, "INSERT INTO scratch (id, n) VALUES (1, 1)").await;
        ok(&db, "DROP TABLE scratch").await;
        assert_eq!(files(dir.path(), "scratch"), Vec::<String>::new(), "the drop left files");
    }
    {
        let db = open(dir.path()).await;
        assert!(db.table_for_tests("scratch").is_none());
        assert!(!in_catalogue(&db, "scratch").await);
        // The same name again, another shape, in memory again.
        storage(&db, "STORAGE PLACE TABLE scratch AT 'memory:'").await;
        ok(&db, "CREATE TABLE scratch (id BIGINT PRIMARY KEY, other TEXT)").await;
        ok(&db, "INSERT INTO scratch (id, other) VALUES (1, 'x')").await;
    }
    let db = open(dir.path()).await;
    assert_eq!(count(&db, "scratch").await, 0);
    ok(&db, "INSERT INTO scratch (id, other) VALUES (1, 'y')").await;
    assert!(fails(&db, "SELECT n FROM scratch").await, "the dropped table's column came back");
}

/// A table from before definitions were kept: a catalogue row (two, where
/// the name was created again over the ghost) and a placement, no file.
/// Nothing to open and nothing to lose: the rows go, the name is free, and
/// the next start has nothing left to say about it.
///
/// Mutation: the open's `memory_definition_missing` arm removed; the table is
/// opened with no schema, reported unreadable, and its rows stay for the
/// next start to report again.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_memory_table_with_no_definition_is_forgotten_at_open() {
    init_globals();
    let dir = tempfile::tempdir().unwrap();
    {
        let db = open(dir.path()).await;
        create_in_memory(&db).await;
        // What the older build's CREATE over a ghost left: a second row.
        db.write_catalogue_row("scratch", 0).await.unwrap();
        db.sync_durable().unwrap();
    }
    std::fs::remove_file(dir.path().join("scratch.memdef")).unwrap();
    {
        let db = open(dir.path()).await;
        assert!(db.table_for_tests("scratch").is_none(), "a table with no definition was opened");
        assert!(!in_catalogue(&db, "scratch").await, "the ghost's catalogue rows stayed");
        assert_eq!(
            db.storage.backend_of("scratch"),
            Some(TableBackend::Memory),
            "the placement went with the ghost: a CREATE would land on disk"
        );
        db.sync_durable().unwrap();
    }
    {
        let db = open(dir.path()).await;
        assert!(!in_catalogue(&db, "scratch").await, "the ghost came back at the second start");
        ok(&db, CREATE).await;
        ok(&db, "INSERT INTO scratch (id, n) VALUES (1, 1)").await;
        assert_eq!(files(dir.path(), "scratch"), vec!["scratch.memdef".to_string()]);
    }
    let db = open(dir.path()).await;
    assert_eq!(count(&db, "scratch").await, 0);
    ok(&db, "INSERT INTO scratch (id, n) VALUES (1, 1)").await;
}

/// A definition file that is not whole (cut short, or not ours) reads as no
/// definition: the table is forgotten like any other ghost, and a temporary
/// file a cut left beside it is no definition either.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_damaged_definition_file_is_not_a_definition() {
    init_globals();
    let dir = tempfile::tempdir().unwrap();
    let whole = {
        let db = open(dir.path()).await;
        create_in_memory(&db).await;
        db.sync_durable().unwrap();
        std::fs::read(dir.path().join("scratch.memdef")).unwrap()
    };
    // A cut during the next write: the old file whole, a partial temporary
    // beside it. The old definition opens.
    std::fs::write(dir.path().join("scratch.memdef.tmp"), &whole[..whole.len() / 2]).unwrap();
    {
        let db = open(dir.path()).await;
        assert!(db.table_for_tests("scratch").is_some(), "a leftover temporary file hid the definition");
        db.sync_durable().unwrap();
    }
    // The file itself cut short.
    std::fs::write(dir.path().join("scratch.memdef"), &whole[..whole.len() - 7]).unwrap();
    let db = open(dir.path()).await;
    assert!(db.table_for_tests("scratch").is_none(), "half a definition was opened");
    assert!(!in_catalogue(&db, "scratch").await);
    ok(&db, CREATE).await;
    assert_eq!(count(&db, "scratch").await, 0);
}

/// A definition file under a name no table has (a crash between a drop's
/// catalogue tombstone and its sweep leaves one) is not the next table's:
/// a CREATE of the name makes the table it describes, not the old one.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_create_does_not_inherit_a_leftover_definition() {
    init_globals();
    let dir = tempfile::tempdir().unwrap();
    let old = {
        let db = open(dir.path()).await;
        create_in_memory(&db).await;
        db.sync_durable().unwrap();
        let old = std::fs::read(dir.path().join("scratch.memdef")).unwrap();
        ok(&db, "DROP TABLE scratch").await;
        db.sync_durable().unwrap();
        old
    };
    std::fs::write(dir.path().join("scratch.memdef"), &old).unwrap();
    {
        let db = open(dir.path()).await;
        assert!(db.table_for_tests("scratch").is_none());
        storage(&db, "STORAGE PLACE TABLE scratch AT 'memory:'").await;
        ok(&db, "CREATE TABLE scratch (id BIGINT PRIMARY KEY, other TEXT)").await;
        ok(&db, "INSERT INTO scratch (id, other) VALUES (1, 'x')").await;
        assert!(fails(&db, "SELECT n FROM scratch").await, "the new table has the leftover's columns");
    }
    let db = open(dir.path()).await;
    ok(&db, "INSERT INTO scratch (id, other) VALUES (1, 'x')").await;
    assert!(fails(&db, "SELECT n FROM scratch").await);
}

fn copy_dir(from: &Path, to: &Path) {
    std::fs::create_dir_all(to).unwrap();
    for entry in std::fs::read_dir(from).unwrap().flatten() {
        let target = to.join(entry.file_name());
        if entry.file_type().unwrap().is_dir() {
            copy_dir(&entry.path(), &target);
        } else {
            std::fs::copy(entry.path(), &target).unwrap();
        }
    }
}

/// A rewriting ALTER stopped anywhere (the process gone: the directory as it
/// was at each of the rewrite's points) opens with the table defined as it
/// was or as the ALTER left it, empty, never with no definition or half of
/// one, and leaves no intent and no backup's definition behind.
///
/// Mutation: `survives_a_crash` false for a `memory:` table (no intent); the
/// image taken after the rewrite released the old files opens with no table
/// `scratch` at all.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_alter_stopped_anywhere_leaves_the_old_definition_or_the_new() {
    use crate::core::power_loss::failpoint;
    use std::sync::Arc as StdArc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    const POINTS: &[&str] = &[
        "test.rewrite.after_backup",
        "test.rewrite.after_discard",
        "test.rewrite.after_create",
        "test.rewrite.after_fill",
        "test.rewrite.after_sync",
        "test.rewrite.after_commit",
    ];

    init_globals();
    let base = tempfile::tempdir().unwrap();
    let dir = base.path().join("db");
    std::fs::create_dir_all(&dir).unwrap();
    let db = open(&dir).await;
    create_in_memory(&db).await;
    ok(&db, "INSERT INTO scratch (id, label, n) VALUES (1, 'a', 10), (2, 'b', 20)").await;
    db.sync_durable().unwrap();
    let old = definition(&db, "scratch");

    let taken = StdArc::new(AtomicUsize::new(0));
    let mut guards = Vec::new();
    for (at, point) in POINTS.iter().enumerate() {
        let (from, to, taken) = (dir.clone(), base.path().join(format!("image{at}")), taken.clone());
        let action: failpoint::Action = StdArc::new(move |_hit| {
            copy_dir(&from, &to);
            taken.fetch_add(1, Ordering::SeqCst);
            failpoint::Outcome::Continue
        });
        guards.push(failpoint::arm(point, &dir, 1, action));
    }
    ok(&db, "ALTER TABLE scratch ADD COLUMN extra BIGINT DEFAULT 5").await;
    drop(guards);
    assert_eq!(taken.load(Ordering::SeqCst), POINTS.len(), "a point of the rewrite was never reached");
    let new = definition(&db, "scratch");
    assert_ne!(old, new);
    drop(db);

    let (mut olds, mut news) = (0, 0);
    for (at, point) in POINTS.iter().enumerate() {
        let image = base.path().join(format!("image{at}"));
        let db = open(&image).await;
        assert!(db.table_for_tests("scratch").is_some(), "{point}: the table is gone");
        let got = definition(&db, "scratch");
        if got == old {
            olds += 1;
        } else if got == new {
            news += 1;
        } else {
            panic!("{point}: neither the old definition nor the new:\n{got}");
        }
        assert_eq!(count(&db, "scratch").await, 0, "{point}: rows came back from memory");
        let left: Vec<String> = std::fs::read_dir(&image)
            .unwrap()
            .flatten()
            .map(|e| e.file_name().to_string_lossy().into_owned())
            .filter(|n| n.starts_with("__rewrite_") || n.starts_with("__rwb_"))
            .collect();
        assert_eq!(left, Vec::<String>::new(), "{point}: the interrupted rewrite left files");
        ok(&db, "INSERT INTO scratch (id, n) VALUES (9, 9)").await;
    }
    assert!(olds > 0 && news > 0, "old {olds}, new {news}: the points did not straddle the change");
}

/// A transaction block's ALTER of a memory table, and the process gone
/// before its COMMIT: the next open puts the definition back from the
/// block's copy, as it does a file-backed table's, and leaves no copy's
/// definition behind.
///
/// Mutation: `survives_a_crash` false for a `memory:` table (the block's
/// steps keep no intent); the table reopens with the uncommitted column.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_blocks_alter_of_a_memory_table_is_undone_by_a_crash_before_commit() {
    init_globals();
    let dir = tempfile::tempdir().unwrap();
    let before = {
        let db = open(dir.path()).await;
        create_in_memory(&db).await;
        db.sync_durable().unwrap();
        let before = definition(&db, "scratch");
        let root = db.transactions.begin();
        let sql = "ALTER TABLE scratch ADD COLUMN extra INT".to_string();
        let db2 = db.clone();
        crate::core::mvcc::owner::under(&db.transactions, root, crate::core::mvcc::owner::OwnerKind::Block, async move {
            assert!(db2.block_ddl_prepare(root, &sql).await.expect("prepare"), "{sql} is transactional");
            let purpose = recognize_query_purpose(&sql).expect("parse");
            let out = crate::core::rql::executor::execute_in_txn(purpose, db2.clone(), root).await;
            assert_ne!(out.first(), Some(&3), "{sql}: {}", String::from_utf8_lossy(&out[1..]));
        })
        .await;
        assert_ne!(definition(&db, "scratch"), before, "the block's ALTER changed nothing");
        // The crash: no commit, no abort.
        drop(db);
        crate::core::wal::remove_for(&dir.path().to_string_lossy());
        before
    };
    let db = open(dir.path()).await;
    assert_eq!(definition(&db, "scratch"), before, "the uncommitted ALTER survived the crash");
    assert_eq!(count(&db, "scratch").await, 0);
    assert_eq!(
        files(dir.path(), "scratch"),
        vec!["scratch.memdef".to_string()],
        "the block's copy left a definition behind"
    );
}
