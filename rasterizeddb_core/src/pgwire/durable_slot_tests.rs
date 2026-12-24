//! CDC v2: a durable replication slot survives a restart at its confirmed
//! position, skips what did not commit, spills to its spool rather than
//! being lost, and a temporary one keeps nothing on disk.

use rclite::Arc;

use super::feature_round_tests::{Rows, ok, q};
use super::owner_tests::session;
use crate::core::database::Database;

/// The `data` lines (the last column) without their BEGIN and COMMIT.
fn changes(rows: &Rows) -> Vec<String> {
    rows.iter()
        .filter_map(|r| r.last().cloned().flatten())
        .filter(|l| !l.starts_with("BEGIN") && !l.starts_with("COMMIT"))
        .collect()
}

async fn open(path: &str) -> Arc<Database> {
    Arc::new(Database::new_named(path, false, "cdc_durable").await)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_durable_slot_survives_a_restart_at_its_confirmed_position() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("live").to_string_lossy().into_owned();
    std::fs::create_dir_all(&path).unwrap();
    let spool_dir = std::path::Path::new(&path).join("rdb_cdc");

    let db = open(&path).await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE ev (id INT PRIMARY KEY, note TEXT)").await;
    ok(&db, &mut s, "SELECT pg_create_logical_replication_slot('cdc_durable_slot', 'test_decoding')").await;
    // A temporary slot beside it keeps nothing on disk of its own.
    ok(&db, &mut s, "SELECT pg_create_logical_replication_slot('cdc_durable_tmp', 'test_decoding', true)").await;
    let listed = ok(&db, &mut s, "SELECT slot_name, temporary FROM pg_replication_slots ORDER BY slot_name").await;
    assert!(listed.contains(&vec![Some("cdc_durable_slot".into()), Some("f".into())]) || listed.contains(&vec![Some("cdc_durable_slot".into()), Some("false".into())]), "{listed:?}");
    assert!(spool_dir.join("slots").exists(), "the durable slot is kept");
    let kept = std::fs::read_to_string(spool_dir.join("slots")).unwrap();
    assert!(kept.contains("cdc_durable_slot") && !kept.contains("cdc_durable_tmp"), "{kept}");

    ok(&db, &mut s, "INSERT INTO ev (id, note) VALUES (1, 'one')").await;
    ok(&db, &mut s, "INSERT INTO ev (id, note) VALUES (2, 'two')").await;
    ok(&db, &mut s, "BEGIN").await;
    ok(&db, &mut s, "INSERT INTO ev (id, note) VALUES (9, 'rolled back')").await;
    ok(&db, &mut s, "ROLLBACK").await;
    ok(&db, &mut s, "UPDATE ev SET note = 'deux' WHERE id = 2").await;
    // The first transaction consumed (BEGIN, INSERT, COMMIT).
    let first = ok(&db, &mut s, "SELECT * FROM pg_logical_slot_get_changes('cdc_durable_slot', NULL, 3)").await;
    assert_eq!(changes(&first), ["table public.ev: INSERT: id[integer]:1 note[text]:'one'"]);
    ok(&db, &mut s, "SELECT pg_drop_replication_slot('cdc_durable_tmp')").await;

    // The server stops.
    drop(s);
    drop(db);
    crate::core::wal::remove_for(&path);

    // A record whose transaction never committed (written, then the server
    // stopped before the commit): the transaction log has no commit for its
    // root, so it is never sent.
    {
        let spool = crate::core::cdc_spool::Spool::open(&spool_dir).unwrap();
        let next = spool.max_lsn().unwrap() + 1;
        let rel = std::sync::Arc::new(crate::core::cdc::RelationDesc { id: 1, name: "ev".into(), columns: vec![], keyed: false });
        let body = crate::core::cdc_spool::encode_changes(77, 0, &[crate::core::cdc::Change::Insert { rel, new: vec![] }]);
        let (_, mark) = spool.append(|| ((), next, 1 << 40, body)).unwrap();
        spool.sync(mark).unwrap();
    }

    let db = open(&path).await;
    let mut s = session(&db);
    let slot = crate::core::cdc::slot(db.id, "cdc_durable_slot").expect("the slot is open again");
    assert_eq!(slot.database, db.id);
    assert!(crate::core::cdc::slot(db.id, "cdc_durable_tmp").is_none());
    let after = ok(&db, &mut s, "SELECT * FROM pg_logical_slot_peek_changes('cdc_durable_slot', NULL, NULL)").await;
    assert_eq!(
        changes(&after),
        [
            "table public.ev: INSERT: id[integer]:2 note[text]:'two'",
            "table public.ev: UPDATE: id[integer]:2 note[text]:'deux'",
        ],
        "{after:?}"
    );
    // New commits follow the recovered ones, at higher positions.
    ok(&db, &mut s, "DELETE FROM ev WHERE id = 1").await;
    let all = ok(&db, &mut s, "SELECT * FROM pg_logical_slot_get_changes('cdc_durable_slot', NULL, NULL)").await;
    assert_eq!(changes(&all).len(), 3, "{all:?}");
    assert_eq!(changes(&all)[2], "table public.ev: DELETE: id[integer]:1");
    let lsns: Vec<u64> = all.iter().map(|r| crate::core::cdc::parse_lsn(r[0].as_deref().unwrap()).unwrap()).collect();
    assert!(lsns.windows(2).all(|w| w[0] <= w[1]), "{lsns:?}");
    assert!(ok(&db, &mut s, "SELECT * FROM pg_logical_slot_get_changes('cdc_durable_slot', NULL, NULL)").await.is_empty());

    // A consumer far behind reads from the spool instead of losing the slot.
    slot.set_memory_budget(64 << 10);
    let pad = "p".repeat(500);
    for chunk in 0..10 {
        let values: Vec<String> = (0..100).map(|i| format!("({}, '{pad}')", 1000 + chunk * 100 + i)).collect();
        ok(&db, &mut s, &format!("INSERT INTO ev (id, note) VALUES {}", values.join(", "))).await;
    }
    let info = crate::core::cdc::slots().into_iter().find(|i| i.name == "cdc_durable_slot").unwrap();
    assert!(info.spilled && !info.lost, "past its budget, a durable slot spills");
    let spilled = ok(&db, &mut s, "SELECT * FROM pg_logical_slot_get_changes('cdc_durable_slot', NULL, NULL)").await;
    assert_eq!(changes(&spilled).len(), 1000);
    // Caught up: memory again.
    ok(&db, &mut s, "INSERT INTO ev (id, note) VALUES (5000, 'small')").await;
    let info = crate::core::cdc::slots().into_iter().find(|i| i.name == "cdc_durable_slot").unwrap();
    assert!(!info.spilled, "a consumer that caught up reads from memory");
    let tail = ok(&db, &mut s, "SELECT * FROM pg_logical_slot_get_changes('cdc_durable_slot', NULL, NULL)").await;
    assert_eq!(changes(&tail), ["table public.ev: INSERT: id[integer]:5000 note[text]:'small'"]);

    // Dropped: its directory goes.
    ok(&db, &mut s, "SELECT pg_drop_replication_slot('cdc_durable_slot')").await;
    assert!(!spool_dir.exists());
    q(&db, &mut s, "SELECT * FROM pg_logical_slot_get_changes('cdc_durable_slot', NULL, NULL)").await.expect_err("a dropped slot");
    drop(s);
    drop(db);
    crate::core::wal::remove_for(&path);
}

/// A slot is made once whoever had written before is over: committed later,
/// that is not in the stream, and a consumer that has the slot copies the
/// tables. A transaction that writes while the slot is made is streamed whole.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_new_slot_waits_for_open_writers() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("live").to_string_lossy().into_owned();
    std::fs::create_dir_all(&path).unwrap();
    let db = open(&path).await;
    let [mut s, mut early, mut late, mut reader] = [(); 4].map(|()| session(&db));
    ok(&db, &mut s, "CREATE TABLE w (id INT PRIMARY KEY)").await;
    let creates = [
        ("a", "SELECT pg_create_logical_replication_slot('waits_a', 'test_decoding')", 100),
        ("b", "CREATE_REPLICATION_SLOT waits_b TEMPORARY LOGICAL test_decoding", 200),
    ];
    for (which, create, at) in creates {
        let slot = format!("waits_{which}");
        // One that only read is not waited for.
        ok(&db, &mut reader, "BEGIN").await;
        ok(&db, &mut reader, "SELECT * FROM w").await;
        ok(&db, &mut early, "BEGIN").await;
        ok(&db, &mut early, "SAVEPOINT p").await;
        ok(&db, &mut early, &format!("INSERT INTO w (id) VALUES ({at})")).await;
        let made = std::sync::atomic::AtomicBool::new(false);
        let making = async {
            ok(&db, &mut s, create).await;
            made.store(true, std::sync::atomic::Ordering::SeqCst);
        };
        let meanwhile = async {
            tokio::time::sleep(std::time::Duration::from_millis(300)).await;
            let waited = !made.load(std::sync::atomic::Ordering::SeqCst);
            ok(&db, &mut late, "BEGIN").await;
            ok(&db, &mut late, &format!("INSERT INTO w (id) VALUES ({})", at + 1)).await;
            ok(&db, &mut early, &format!("INSERT INTO w (id) VALUES ({})", at + 2)).await;
            ok(&db, &mut early, "COMMIT").await;
            waited
        };
        let ((), waited) = tokio::time::timeout(std::time::Duration::from_secs(30), async { tokio::join!(making, meanwhile) })
            .await
            .expect("the slot is never made");
        assert!(waited, "{create}: it did not wait");
        let copied = ok(&db, &mut s, &format!("SELECT id FROM w WHERE id >= {at} ORDER BY id")).await;
        assert_eq!(copied, [[Some(at.to_string())], [Some((at + 2).to_string())]]);
        ok(&db, &mut late, &format!("INSERT INTO w (id) VALUES ({})", at + 3)).await;
        ok(&db, &mut late, "COMMIT").await;
        ok(&db, &mut reader, "COMMIT").await;
        let streamed = ok(&db, &mut s, &format!("SELECT * FROM pg_logical_slot_get_changes('{slot}', NULL, NULL)")).await;
        let insert = |id: i32| format!("table public.w: INSERT: id[integer]:{id}");
        assert_eq!(changes(&streamed), [insert(at + 1), insert(at + 3)], "{create}");
        ok(&db, &mut s, &format!("SELECT pg_drop_replication_slot('{slot}')")).await;
        assert!(crate::core::cdc::slots().iter().all(|i| !i.name.starts_with("rdb_slot_in_making")));
    }

    // Given up: no slot is left, and the name is free.
    ok(&db, &mut early, "BEGIN").await;
    ok(&db, &mut early, "INSERT INTO w (id) VALUES (1)").await;
    let create = "SELECT pg_create_logical_replication_slot('waits_c', 'test_decoding')";
    let own = q(&db, &mut early, create).await.unwrap_err();
    assert!(own.contains("25001") && own.contains("has performed writes"), "{own}");
    ok(&db, &mut early, "ROLLBACK").await;
    ok(&db, &mut early, "BEGIN").await;
    ok(&db, &mut early, "INSERT INTO w (id) VALUES (1)").await;
    for (setting, code) in [("statement_timeout", "57014"), ("lock_timeout", "55P03")] {
        ok(&db, &mut s, &format!("SET {setting} = '200ms'")).await;
        let late = q(&db, &mut s, create).await.unwrap_err();
        assert!(late.contains(code), "{setting}: {late}");
        ok(&db, &mut s, &format!("SET {setting} = 0")).await;
        assert!(crate::core::cdc::slot(db.id, "waits_c").is_none());
    }
    ok(&db, &mut early, "COMMIT").await;
    ok(&db, &mut s, create).await;
    ok(&db, &mut s, "SELECT pg_drop_replication_slot('waits_c')").await;
}

/// Concurrent committers share the spool's fsyncs; every commit reaches the
/// slot once, in position order, and again after a restart.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn concurrent_commits_reach_a_durable_slot_once_each_in_order() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("live").to_string_lossy().into_owned();
    std::fs::create_dir_all(&path).unwrap();
    let db = open(&path).await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE hits (id INT PRIMARY KEY, who INT)").await;
    ok(&db, &mut s, "SELECT pg_create_logical_replication_slot('cdc_durable_many', 'test_decoding')").await;
    let mut tasks = Vec::new();
    for w in 0..8 {
        let db = db.clone();
        tasks.push(tokio::spawn(async move {
            let mut s = session(&db);
            for i in 0..40 {
                ok(&db, &mut s, &format!("INSERT INTO hits (id, who) VALUES ({}, {w})", w * 1000 + i)).await;
            }
        }));
    }
    for t in tasks {
        t.await.unwrap();
    }
    let check = |rows: &Rows| {
        let lsns: Vec<u64> = rows.iter().map(|r| crate::core::cdc::parse_lsn(r[0].as_deref().unwrap()).unwrap()).collect();
        assert!(lsns.windows(2).all(|w| w[0] <= w[1]), "positions in order");
        let mut ids: Vec<String> = changes(rows);
        let n = ids.len();
        ids.sort();
        ids.dedup();
        assert_eq!(ids.len(), n, "no change twice");
        n
    };
    let peeked = ok(&db, &mut s, "SELECT * FROM pg_logical_slot_peek_changes('cdc_durable_many', NULL, NULL)").await;
    assert_eq!(check(&peeked), 320);
    drop(s);
    drop(db);
    crate::core::wal::remove_for(&path);

    let db = open(&path).await;
    let mut s = session(&db);
    let again = ok(&db, &mut s, "SELECT * FROM pg_logical_slot_get_changes('cdc_durable_many', NULL, NULL)").await;
    assert_eq!(check(&again), 320, "all of them, after a restart");
    ok(&db, &mut s, "SELECT pg_drop_replication_slot('cdc_durable_many')").await;
    drop(s);
    drop(db);
    crate::core::wal::remove_for(&path);
}

/// A copy of a database's directory (a branch, a restore elsewhere) does not
/// open the original's slots: they are its consumers' places, not data.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_copied_directory_does_not_open_the_originals_slots() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("orig").to_string_lossy().into_owned();
    std::fs::create_dir_all(&path).unwrap();
    let db = open(&path).await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE t (id INT PRIMARY KEY)").await;
    ok(&db, &mut s, "SELECT pg_create_logical_replication_slot('cdc_durable_orig', 'test_decoding')").await;
    ok(&db, &mut s, "INSERT INTO t (id) VALUES (1)").await;
    // A copy of its slot directory beside another database's files.
    let copy = dir.path().join("copy");
    std::fs::create_dir_all(copy.join("rdb_cdc")).unwrap();
    for e in std::fs::read_dir(std::path::Path::new(&path).join("rdb_cdc")).unwrap() {
        let e = e.unwrap();
        std::fs::copy(e.path(), copy.join("rdb_cdc").join(e.file_name())).unwrap();
    }
    let copy_str = copy.to_string_lossy().into_owned();
    let other = Arc::new(Database::new_named(&copy_str, false, "cdc_copy").await);
    assert!(!copy.join("rdb_cdc").exists(), "the copy's slot files are removed");
    let slot = crate::core::cdc::slot(db.id, "cdc_durable_orig").expect("the original keeps its slot");
    assert_eq!(slot.database, db.id);
    ok(&db, &mut s, "SELECT pg_drop_replication_slot('cdc_durable_orig')").await;
    drop(other);
    crate::core::wal::remove_for(&copy_str);
    drop(s);
    drop(db);
    crate::core::wal::remove_for(&path);
}

/// A change names its columns' types as the catalogue does, modifiers and
/// all: a consumer that read `pg_attribute` for its snapshot (Debezium) and
/// then streams sees the same `numeric(10,2)`, not a scale-less `numeric`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_change_carries_the_columns_declared_modifiers() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("live").to_string_lossy().into_owned();
    std::fs::create_dir_all(&path).unwrap();
    let db = open(&path).await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE priced (id INT PRIMARY KEY, label VARCHAR(20), price NUMERIC(10,2))").await;
    ok(&db, &mut s, "SELECT pg_create_logical_replication_slot('cdc_modifiers', 'test_decoding', true)").await;
    ok(&db, &mut s, "INSERT INTO priced (id, label, price) VALUES (1, 'a', 1.5)").await;
    let rows = ok(&db, &mut s, "SELECT * FROM pg_logical_slot_get_changes('cdc_modifiers', NULL, NULL)").await;
    assert_eq!(
        changes(&rows),
        ["table public.priced: INSERT: id[integer]:1 label[character varying(20)]:'a' price[numeric(10,2)]:1.50"],
        "{rows:?}"
    );
    let schema = db.relation("priced").unwrap().schema().clone();
    let rel = crate::core::cdc::describe(&schema);
    let price = rel.columns.iter().find(|c| c.name == "price").unwrap();
    assert_eq!((price.type_oid, price.typmod), (1700, (10 << 16 | 2) + 4));
    ok(&db, &mut s, "SELECT pg_drop_replication_slot('cdc_modifiers')").await;
    drop(s);
    drop(db);
    crate::core::wal::remove_for(&path);
}

