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

/// A block that changes more than is held in memory, with savepoints, is
/// told in one piece at its commit, in the order of the statements, and again
/// after a restart; one rolled back is not. With its changes in one record
/// and, past a record's limit, after it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_block_larger_than_memory_reaches_a_durable_slot_whole() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("live").to_string_lossy().into_owned();
    std::fs::create_dir_all(&path).unwrap();
    let spool_dir = std::path::Path::new(&path).join("rdb_cdc");
    let parts = || {
        let files = std::fs::read_dir(&spool_dir).unwrap().map(|e| e.unwrap().file_name().into_string().unwrap());
        files.filter(|n| n.ends_with(".part")).count()
    };
    let db = open(&path).await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE big (id INT PRIMARY KEY, note TEXT)").await;
    ok(&db, &mut s, "SELECT pg_create_logical_replication_slot('cdc_large_block', 'test_decoding')").await;
    let mut expected = Vec::new();
    for (round, limit) in [1u64 << 30, 10_000].into_iter().enumerate() {
        crate::core::cdc::set_spool_limits(db.id, 64 << 10, limit);
        let base = 10_000 * (round + 1);
        ok(&db, &mut s, "BEGIN").await;
        ok(&db, &mut s, &format!("INSERT INTO big SELECT g, repeat('a', 100) FROM generate_series({base}, {}) g", base + 999)).await;
        assert!(parts() > 0, "nothing was spilled, so nothing is shown");
        ok(&db, &mut s, "SAVEPOINT one").await;
        ok(&db, &mut s, &format!("INSERT INTO big SELECT g, 'undone' FROM generate_series({}, {}) g", base + 3000, base + 3999)).await;
        ok(&db, &mut s, "ROLLBACK TO one").await;
        ok(&db, &mut s, &format!("DELETE FROM big WHERE id >= {base}")).await;
        ok(&db, &mut s, &format!("INSERT INTO big VALUES ({base}, 'last')")).await;
        ok(&db, &mut s, "COMMIT").await;
        assert_eq!(parts(), 0);
        for id in base..base + 1000 {
            expected.push(format!("table public.big: INSERT: id[integer]:{id} note[text]:'{}'", "a".repeat(100)));
        }
        for id in base..base + 1000 {
            expected.push(format!("table public.big: DELETE: id[integer]:{id}"));
        }
        expected.push(format!("table public.big: INSERT: id[integer]:{base} note[text]:'last'"));

        ok(&db, &mut s, "BEGIN").await;
        ok(&db, &mut s, "SAVEPOINT one").await;
        ok(&db, &mut s, "INSERT INTO big SELECT g, repeat('b', 100) FROM generate_series(50000, 50999) g").await;
        assert!(parts() > 0);
        ok(&db, &mut s, "ROLLBACK").await;
        assert_eq!(parts(), 0, "a block rolled back leaves its changes on disk");
    }
    let peeked = ok(&db, &mut s, "SELECT * FROM pg_logical_slot_peek_changes('cdc_large_block', NULL, NULL)").await;
    let same = |rows: &Rows| {
        let mut got = changes(rows);
        // The rows of one statement come in the order it took them.
        let mut want = expected.clone();
        got.sort();
        want.sort();
        got == want && rows.iter().filter(|r| r.last().unwrap().as_deref().is_some_and(|l| l.starts_with("COMMIT"))).count() == 2
    };
    assert!(same(&peeked), "{} rows", peeked.len());
    // Statements in their order.
    let kinds: Vec<bool> = changes(&peeked)[..2001].iter().map(|l| l.contains("DELETE")).collect();
    assert!(kinds[..1000].iter().all(|d| !d) && kinds[1000..2000].iter().all(|d| *d) && !kinds[2000]);
    drop(s);
    drop(db);
    crate::core::wal::remove_for(&path);

    let db = open(&path).await;
    let mut s = session(&db);
    let again = ok(&db, &mut s, "SELECT * FROM pg_logical_slot_get_changes('cdc_large_block', NULL, NULL)").await;
    assert!(same(&again), "{} rows after a restart", again.len());
    assert!(ok(&db, &mut s, "SELECT * FROM pg_logical_slot_get_changes('cdc_large_block', NULL, NULL)").await.is_empty());
    let left = std::fs::read_dir(&spool_dir).unwrap().filter(|e| e.as_ref().unwrap().path().extension().is_some_and(|x| x == "log")).count();
    assert_eq!(left, 0, "what is confirmed is deleted");
    ok(&db, &mut s, "SELECT pg_drop_replication_slot('cdc_large_block')").await;
    drop(s);
    drop(db);
    crate::core::wal::remove_for(&path);
}

/// A block that changes a table's schema after it wrote rows: each change is
/// told by the table's columns and name as they were when it was made, held
/// in memory and spilled, from memory and after a restart.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_change_is_told_by_the_schema_it_was_made_under() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("live").to_string_lossy().into_owned();
    std::fs::create_dir_all(&path).unwrap();
    let spool_dir = std::path::Path::new(&path).join("rdb_cdc");
    let db = open(&path).await;
    let mut s = session(&db);
    ok(&db, &mut s, "SELECT pg_create_logical_replication_slot('cdc_layouts', 'test_decoding')").await;
    let mut tables = vec![("plain", "plain", "")];
    if cfg!(feature = "columnar") {
        tables.extend([("mirrored", "mirrored", " USING columnar"), ("only_columns", "only_columns", " USING column_only")]);
    }
    tables.push(("parted", "parted_1", " PARTITION BY RANGE (id)"));
    let mut expected: Vec<String> = Vec::new();
    for spilled in [false, true] {
        if spilled {
            crate::core::cdc::set_spool_limits(db.id, 64 << 10, 1 << 30);
        }
        for (table, told, kind) in &tables {
            ok(&db, &mut s, &format!("CREATE TABLE {table} (id INT, v INT, w INT){kind}")).await;
            if table != told {
                ok(&db, &mut s, &format!("CREATE TABLE {told} PARTITION OF {table} FOR VALUES FROM (0) TO (1000000)")).await;
            }
            let rows = if spilled { 1000 } else { 2 };
            let mut row = |name: &str, columns: String| expected.push(format!("table public.{name}: INSERT: {columns}"));
            ok(&db, &mut s, "BEGIN").await;
            ok(&db, &mut s, &format!("INSERT INTO {table} SELECT g, g, 7 FROM generate_series(1, {rows}) g")).await;
            for g in 1..=rows {
                row(told, format!("id[integer]:{g} v[integer]:{g} w[integer]:7"));
            }
            if spilled {
                let parts = std::fs::read_dir(&spool_dir).unwrap().filter(|e| e.as_ref().unwrap().path().extension().is_some_and(|x| x == "part"));
                assert!(parts.count() > 0, "nothing was spilled, so nothing is shown");
            }
            ok(&db, &mut s, &format!("ALTER TABLE {table} DROP COLUMN w")).await;
            ok(&db, &mut s, &format!("INSERT INTO {table} VALUES (5001, 1)")).await;
            row(told, "id[integer]:5001 v[integer]:1".into());
            // A column-only table refuses to rewrite its rows.
            if !kind.contains("column_only") {
                ok(&db, &mut s, &format!("ALTER TABLE {table} ALTER COLUMN v TYPE TEXT")).await;
                ok(&db, &mut s, &format!("INSERT INTO {table} VALUES (5002, 'x')")).await;
                row(told, "id[integer]:5002 v[text]:'x'".into());
            }
            if table == told {
                ok(&db, &mut s, &format!("ALTER TABLE {table} RENAME TO {table}_new")).await;
                ok(&db, &mut s, &format!("INSERT INTO {table}_new (id) VALUES (5003)")).await;
                let v = if kind.contains("column_only") { "integer" } else { "text" };
                row(&format!("{told}_new"), format!("id[integer]:5003 v[{v}]:null"));
            }
            ok(&db, &mut s, "COMMIT").await;
            let last = if table == told { format!("{table}_new") } else { table.to_string() };
            ok(&db, &mut s, &format!("DROP TABLE {last}")).await;
        }
    }
    let sorted = |mut lines: Vec<String>| {
        lines.sort();
        lines
    };
    let peeked = ok(&db, &mut s, "SELECT * FROM pg_logical_slot_peek_changes('cdc_layouts', NULL, NULL)").await;
    // The rows of one statement come in the order it took them.
    let told = changes(&peeked);
    let wrong = told.iter().zip(&expected).find(|(got, want)| got.split(':').next() != want.split(':').next());
    assert_eq!((told.len(), wrong), (expected.len(), None));
    assert_eq!(sorted(told), sorted(expected.clone()));
    // `pgoutput` names a relation again where it is another than the last of
    // its id: it is told of each layout before the first row of it.
    let slot = crate::core::cdc::slot(db.id, "cdc_layouts").unwrap();
    let first = slot.pending(0, 1).unwrap().remove(0);
    let mut layouts: Vec<(String, Vec<(String, u32)>)> = Vec::new();
    let mut read = first.read();
    while let Some(block) = read.next_block().unwrap() {
        for change in block.iter() {
            let rel = change.rel();
            let one = (rel.name.clone(), rel.columns.iter().map(|c| (c.name.clone(), c.type_oid)).collect());
            if layouts.last() != Some(&one) {
                layouts.push(one);
            }
        }
    }
    let columns = |list: &[(&str, u32)]| list.iter().map(|(n, t)| (n.to_string(), *t)).collect::<Vec<_>>();
    assert_eq!(
        layouts,
        [
            ("plain".to_string(), columns(&[("id", 23), ("v", 23), ("w", 23)])),
            ("plain".to_string(), columns(&[("id", 23), ("v", 23)])),
            ("plain".to_string(), columns(&[("id", 23), ("v", 25)])),
            ("plain_new".to_string(), columns(&[("id", 23), ("v", 25)])),
        ]
    );
    drop(read);
    drop(first);
    drop(slot);
    drop(s);
    drop(db);
    crate::core::wal::remove_for(&path);

    let db = open(&path).await;
    let mut s = session(&db);
    let again = ok(&db, &mut s, "SELECT * FROM pg_logical_slot_get_changes('cdc_layouts', NULL, NULL)").await;
    assert_eq!(sorted(changes(&again)), sorted(expected), "after a restart");
    ok(&db, &mut s, "SELECT pg_drop_replication_slot('cdc_layouts')").await;
    drop(s);
    drop(db);
    crate::core::wal::remove_for(&path);
}

/// One key of a column-only table deleted and written again is told in that
/// order, in one transaction and by two of which the second waits: a consumer
/// that applies the changes one by one meets no key twice.
#[cfg(feature = "columnar")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_key_written_again_is_told_after_its_delete() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("live").to_string_lossy().into_owned();
    std::fs::create_dir_all(&path).unwrap();
    let db = open(&path).await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE again (id INT PRIMARY KEY, v INT) USING column_only").await;
    ok(&db, &mut s, "INSERT INTO again SELECT g, 0 FROM generate_series(1, 100) g").await;
    ok(&db, &mut s, "SELECT pg_create_logical_replication_slot('cdc_again', 'test_decoding')").await;
    ok(&db, &mut s, "BEGIN").await;
    ok(&db, &mut s, "DELETE FROM again WHERE id = 7").await;
    ok(&db, &mut s, "INSERT INTO again VALUES (7, 1)").await;
    ok(&db, &mut s, "DELETE FROM again WHERE id = 7").await;
    ok(&db, &mut s, "INSERT INTO again VALUES (7, 2)").await;
    ok(&db, &mut s, "COMMIT").await;
    ok(&db, &mut s, "BEGIN").await;
    ok(&db, &mut s, "DELETE FROM again WHERE id = 7").await;
    let second = tokio::spawn({
        let db = db.clone();
        async move {
            let mut other = session(&db);
            ok(&db, &mut other, "INSERT INTO again VALUES (7, 3)").await;
        }
    });
    // Its row is noted for the stream before it waits for the key.
    tokio::time::sleep(std::time::Duration::from_millis(300)).await;
    assert!(!second.is_finished(), "the second did not wait for the key");
    ok(&db, &mut s, "COMMIT").await;
    second.await.unwrap();
    let told = changes(&ok(&db, &mut s, "SELECT * FROM pg_logical_slot_get_changes('cdc_again', NULL, NULL)").await);
    let kinds: Vec<&str> = told.iter().map(|l| l.split(':').nth(1).unwrap().trim()).collect();
    assert_eq!(kinds, ["DELETE", "INSERT", "DELETE", "INSERT", "DELETE", "INSERT"], "{told:?}");
    let written: Vec<&String> = told.iter().filter(|l| l.contains("INSERT")).collect();
    for (line, v) in written.iter().zip(1..) {
        assert!(line.ends_with(&format!("id[integer]:7 v[integer]:{v}")), "{line}");
    }
    ok(&db, &mut s, "SELECT pg_drop_replication_slot('cdc_again')").await;
    drop(s);
    drop(db);
    crate::core::wal::remove_for(&path);
}

/// A commit whose outcome is in the log syncs nothing for others before the
/// slots are told: their outcomes stay where they wait. One that is not there
/// yet, as a prepared transaction's, goes there first.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn telling_a_slot_logs_an_outcome_only_where_it_is_missing() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("live").to_string_lossy().into_owned();
    std::fs::create_dir_all(&path).unwrap();
    let db = open(&path).await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE told (id INT)").await;
    ok(&db, &mut s, "SELECT pg_create_logical_replication_slot('cdc_told', 'test_decoding')").await;
    for logged in [true, false] {
        let tx = db.transactions.begin();
        let purpose = crate::core::rql::lexer_s1::recognize_query_purpose("INSERT INTO told (id) VALUES (1)").unwrap();
        let out = crate::core::rql::executor::execute_in_txn(purpose, db.clone(), tx).await;
        assert_ne!(out.first(), Some(&3), "{}", String::from_utf8_lossy(&out));
        let mut family = db.commit_written_transaction(tx).unwrap();
        if logged {
            db.transactions.flush_deferred().unwrap();
        }
        // One that only read, whose outcome waits for the next that writes.
        drop(db.commit_transaction(db.transactions.begin()));
        assert!(db.transactions.dirty_outcome_bytes() > 0, "nothing waits, so nothing is shown");
        db.tell_slots(&mut family, logged);
        assert_eq!(db.transactions.dirty_outcome_bytes() > 0, logged);
        db.release_owner(crate::core::mvcc::owner::LockOwner::block(tx).unwrap());
    }
    assert_eq!(changes(&ok(&db, &mut s, "SELECT * FROM pg_logical_slot_get_changes('cdc_told', NULL, NULL)").await).len(), 2);
    ok(&db, &mut s, "SELECT pg_drop_replication_slot('cdc_told')").await;
    drop(s);
    drop(db);
    crate::core::wal::remove_for(&path);
}

// ------------------------------------------- the slot functions in a FROM

/// A database with a slot `name` and three transactions of one row in it:
/// nine lines.
async fn three_commits(name: &str) -> (Arc<Database>, super::owner_tests::Session) {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE ev (id INT PRIMARY KEY, note TEXT)").await;
    ok(&db, &mut s, "CREATE TABLE names (id INT PRIMARY KEY, name TEXT)").await;
    ok(&db, &mut s, "INSERT INTO names VALUES (1, 'one'), (2, 'table public.ev: INSERT: id[integer]:2 note[text]:''n2''')").await;
    ok(&db, &mut s, &format!("SELECT pg_create_logical_replication_slot('{name}', 'test_decoding')")).await;
    for id in 1..=3 {
        ok(&db, &mut s, &format!("INSERT INTO ev VALUES ({id}, 'n{id}')")).await;
    }
    (db, s)
}

fn show(rows: Rows) -> Vec<String> {
    rows.into_iter().map(|r| r.into_iter().map(|c| c.unwrap_or_else(|| "NULL".into())).collect::<Vec<_>>().join("|")).collect()
}

/// How many lines the slot holds.
async fn left(db: &Arc<Database>, s: &mut super::owner_tests::Session, slot: &str) -> usize {
    ok(db, s, &format!("SELECT * FROM pg_logical_slot_peek_changes('{slot}', NULL, NULL)")).await.len()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_slot_is_read_in_any_from() {
    let (db, mut s) = three_commits("sf_any").await;
    let peek = "pg_logical_slot_peek_changes('sf_any', NULL, NULL)";
    for (sql, want) in [
        (format!("SELECT count(*) FROM {peek}"), vec!["9"]),
        (format!("SELECT count(*) FROM {peek} WHERE data LIKE 'table%'"), vec!["3"]),
        (format!("SELECT data FROM {peek} c WHERE c.data LIKE '%INSERT%' ORDER BY data DESC LIMIT 1"), vec![
            "table public.ev: INSERT: id[integer]:3 note[text]:'n3'",
        ]),
        (format!("SELECT n.id FROM {peek} c JOIN names n ON n.name = c.data"), vec!["2"]),
        (format!("SELECT count(DISTINCT xid::bigint) FROM {peek}"), vec!["3"]),
        (format!("SELECT a FROM {peek} AS c(l, x, a) WHERE a LIKE 'table%' LIMIT 1"), vec![
            "table public.ev: INSERT: id[integer]:1 note[text]:'n1'",
        ]),
        (format!("WITH c AS (SELECT data FROM {peek}) SELECT count(*) FROM c a, c b"), vec!["81"]),
        (format!("SELECT (SELECT count(*) FROM {peek}) + 1"), vec!["10"]),
        ("SELECT count(*) FROM pg_catalog.pg_logical_slot_peek_changes('sf_any', NULL, 1 + 1)".to_string(), vec!["3"]),
        // The name alone, in a string or a comment, is none of the function.
        ("SELECT 'pg_logical_slot_get_changes(1)' /* pg_drop_replication_slot('sf_any') */".to_string(), vec!["pg_logical_slot_get_changes(1)"]),
    ] {
        assert_eq!(show(ok(&db, &mut s, &sql).await), want, "{sql}");
    }
    assert_eq!(left(&db, &mut s, "sf_any").await, 9);
    // Copied away, and consumed by that.
    ok(&db, &mut s, "CREATE TABLE copied AS SELECT * FROM pg_logical_slot_get_changes('sf_any', NULL, 1) WHERE data LIKE 'table%'").await;
    assert_eq!(show(ok(&db, &mut s, "SELECT data FROM copied").await), ["table public.ev: INSERT: id[integer]:1 note[text]:'n1'"]);
    // (What the copy itself wrote is in the slot too.)
    ok(&db, &mut s, "INSERT INTO names SELECT 10, max(data) FROM pg_logical_slot_get_changes('sf_any', NULL, NULL) WHERE data LIKE '%n2%'").await;
    assert_eq!(
        show(ok(&db, &mut s, "SELECT name FROM names WHERE id = 10").await),
        ["table public.ev: INSERT: id[integer]:2 note[text]:'n2'"]
    );
    ok(&db, &mut s, "SELECT pg_drop_replication_slot('sf_any')").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn upto_lsn_and_the_options_hold_on_both_paths() {
    let (db, mut s) = three_commits("sf_upto").await;
    let all = ok(&db, &mut s, "SELECT * FROM pg_logical_slot_peek_changes('sf_upto', NULL, NULL)").await;
    let second = all[3][0].clone().unwrap();
    for upto in [format!("'{second}'"), format!("'{second}'::pg_lsn")] {
        let call = format!("pg_logical_slot_peek_changes('sf_upto', {upto}, NULL)");
        assert_eq!(ok(&db, &mut s, &format!("SELECT * FROM {call}")).await, all[..6], "{upto}");
        assert_eq!(ok(&db, &mut s, &format!("SELECT * FROM {call} WHERE true")).await, all[..6], "{upto}");
    }
    for tail in ["", " WHERE true"] {
        let read = |options: &str| format!("SELECT data FROM pg_logical_slot_peek_changes('sf_upto', NULL, 1, {options}){tail}");
        assert_eq!(
            show(ok(&db, &mut s, &read("'include-xids', '0', 'skip-empty-xacts', '1'")).await),
            ["BEGIN", "table public.ev: INSERT: id[integer]:1 note[text]:'n1'", "COMMIT"],
            "{tail}"
        );
        for (options, code) in [("'no-such', '1'", "22023"), ("'only-local', '1'", "0A000"), ("'include-xids'", "22023")] {
            let e = q(&db, &mut s, &read(options)).await.expect_err(options);
            assert!(e.contains(code), "{options}{tail}: {e}");
        }
        let e = q(&db, &mut s, &format!("SELECT * FROM pg_logical_slot_get_changes('sf_upto', 'x', NULL){tail}")).await.expect_err("no lsn");
        assert!(e.contains("22P02"), "{e}");
        let e = q(&db, &mut s, &format!("SELECT * FROM pg_logical_slot_get_changes('sf_none', NULL, NULL){tail}")).await.expect_err("no slot");
        assert!(e.contains("42704"), "{e}");
    }
    // Up to what was seen: that is taken, and no more.
    ok(&db, &mut s, &format!("SELECT * FROM pg_logical_slot_get_changes('sf_upto', '{second}', NULL)")).await;
    assert_eq!(ok(&db, &mut s, "SELECT * FROM pg_logical_slot_peek_changes('sf_upto', NULL, NULL)").await, all[6..]);
    ok(&db, &mut s, "SELECT pg_drop_replication_slot('sf_upto')").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn changes_are_consumed_once_their_statement_succeeded() {
    let (db, mut s) = three_commits("sf_once").await;
    let get = "pg_logical_slot_get_changes('sf_once', NULL, NULL)";
    for failing in [
        format!("SELECT 1 / (count(*) - 9) FROM {get}"),
        format!("SELECT no_such_column FROM {get}"),
        // Several statements of one query are one transaction.
        format!("SELECT count(*) FROM {get}; SELECT 1 / 0"),
    ] {
        q(&db, &mut s, &failing).await.expect_err(&failing);
        assert_eq!(left(&db, &mut s, "sf_once").await, 9, "{failing}");
    }
    ok(&db, &mut s, &format!("EXPLAIN SELECT count(*) FROM {get}")).await;
    assert_eq!(left(&db, &mut s, "sf_once").await, 9, "explained, not read");
    // Handled in a PL/pgSQL block, the error took the read back.
    ok(
        &db,
        &mut s,
        &format!("DO $$ BEGIN BEGIN PERFORM count(*) FROM {get}; RAISE EXCEPTION 'no'; EXCEPTION WHEN others THEN NULL; END; END $$"),
    )
    .await;
    assert_eq!(left(&db, &mut s, "sf_once").await, 9, "taken back by the handler");
    // Named twice, it is read once.
    let twice = format!("SELECT (SELECT count(*) FROM {get}), (SELECT count(*) FROM {get})");
    assert_eq!(show(ok(&db, &mut s, &twice).await), ["9|9"]);
    assert_eq!(left(&db, &mut s, "sf_once").await, 0);
    // Consumed in a block that is rolled back, as in PostgreSQL.
    ok(&db, &mut s, "INSERT INTO ev VALUES (4, 'n4')").await;
    ok(&db, &mut s, "BEGIN").await;
    assert_eq!(show(ok(&db, &mut s, &format!("SELECT count(*) FROM {get}")).await), ["3"]);
    ok(&db, &mut s, "ROLLBACK").await;
    assert_eq!(left(&db, &mut s, "sf_once").await, 0);
    // A batch reads on where the statement before it stopped.
    ok(&db, &mut s, "INSERT INTO ev VALUES (5, 'n5')").await;
    ok(&db, &mut s, "INSERT INTO ev VALUES (6, 'n6')").await;
    let one = "SELECT max(data) FROM pg_logical_slot_get_changes('sf_once', NULL, 1)";
    let batch = show(ok(&db, &mut s, &format!("{one}; {one}")).await);
    assert!(batch.len() == 2 && batch[0].contains("n5") && batch[1].contains("n6"), "{batch:?}");
    assert_eq!(left(&db, &mut s, "sf_once").await, 0);
    // And so does a loop, which ends when there are none left.
    for id in 7..10 {
        ok(&db, &mut s, &format!("INSERT INTO ev VALUES ({id}, 'n')")).await;
    }
    ok(
        &db,
        &mut s,
        "CREATE FUNCTION drained() RETURNS int LANGUAGE plpgsql AS $$ DECLARE n int; total int := 0; turns int := 0; BEGIN \
         LOOP SELECT count(*) INTO n FROM pg_logical_slot_get_changes('sf_once', NULL, 1); EXIT WHEN n = 0 OR turns > 9; \
         total := total + n; turns := turns + 1; END LOOP; RETURN total; END $$",
    )
    .await;
    assert_eq!(show(ok(&db, &mut s, "SELECT drained()").await), ["9"]);
    assert_eq!(left(&db, &mut s, "sf_once").await, 0);
    let slot = crate::core::cdc::slot(db.id, "sf_once").unwrap();
    assert!(!slot.streaming.load(std::sync::atomic::Ordering::Acquire), "nobody reads it now");
    ok(&db, &mut s, "SELECT pg_drop_replication_slot('sf_once')").await;
}

/// What `INSERT INTO ev VALUES (id, 'n<id>')` is told as.
fn told(id: u32) -> String {
    format!("table public.ev: INSERT: id[integer]:{id} note[text]:'n{id}'")
}

const TAKEN: &str = "SELECT data FROM audit ORDER BY data";

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn each_statement_of_a_routine_reads_on() {
    // (The audit's own rows are in the slot too, once they are committed.)
    let waiting = |slot: &str| format!("SELECT data FROM pg_logical_slot_peek_changes('{slot}', NULL, NULL) WHERE data LIKE 'table public.ev:%'");
    let get = "pg_logical_slot_get_changes('sf_each', NULL, 1)";
    let take = format!("INSERT INTO audit SELECT data FROM {get} WHERE data LIKE 'table public.ev:%'");
    let next = format!("SELECT max(data) INTO n FROM {get}; INSERT INTO audit VALUES (r.d); INSERT INTO audit VALUES (n);");
    for (make, run) in [
        (format!("CREATE PROCEDURE taken() LANGUAGE sql AS $$ {take}; {take} $$"), "CALL taken()"),
        // An equal call in a loop's body is not given the loop's own rows.
        (
            format!(
                "CREATE FUNCTION taken() RETURNS int LANGUAGE plpgsql AS $$ DECLARE r record; n text; BEGIN \
                 FOR r IN SELECT max(data) AS d FROM {get} LOOP {next} END LOOP; RETURN 1; END $$"
            ),
            "SELECT taken()",
        ),
        (
            format!(
                "CREATE FUNCTION taken() RETURNS int LANGUAGE plpgsql AS $$ DECLARE c CURSOR FOR SELECT max(data) AS d FROM {get}; n text; BEGIN \
                 FOR r IN c LOOP {next} END LOOP; RETURN 1; END $$"
            ),
            "SELECT taken()",
        ),
    ] {
        let (db, mut s) = three_commits("sf_each").await;
        ok(&db, &mut s, "CREATE TABLE audit (data TEXT)").await;
        ok(&db, &mut s, &make).await;
        ok(&db, &mut s, run).await;
        assert_eq!(show(ok(&db, &mut s, TAKEN).await), [told(1), told(2)], "{make}");
        assert_eq!(show(ok(&db, &mut s, &waiting("sf_each")).await), [told(3)], "{make}");
        ok(&db, &mut s, "SELECT pg_drop_replication_slot('sf_each')").await;
    }
}

/// What a body has committed is not given again by an error after it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_commit_in_a_body_consumes_what_was_read_before_it() {
    let body = "BEGIN FOR i IN 1..3 LOOP \
                INSERT INTO audit SELECT data FROM pg_logical_slot_get_changes('sf_commit', NULL, 1) WHERE data LIKE 'table public.ev:%'; \
                IF i = 3 THEN RAISE EXCEPTION 'stop'; END IF; COMMIT; END LOOP; END";
    for (make, run) in [
        (None, format!("DO $$ {body} $$")),
        (Some(format!("CREATE PROCEDURE taken() LANGUAGE plpgsql AS $$ {body} $$")), "CALL taken()".to_string()),
    ] {
        let (db, mut s) = three_commits("sf_commit").await;
        ok(&db, &mut s, "CREATE TABLE audit (data TEXT)").await;
        if let Some(make) = &make {
            ok(&db, &mut s, make).await;
        }
        let e = q(&db, &mut s, &run).await.expect_err("the third turn fails");
        assert!(e.contains("stop"), "{run}: {e}");
        assert_eq!(show(ok(&db, &mut s, TAKEN).await), [told(1), told(2)], "{run}");
        let slot = crate::core::cdc::slot(db.id, "sf_commit").unwrap();
        assert!(!slot.streaming.load(std::sync::atomic::Ordering::Acquire), "nobody reads it now");
        // The third, whose turn was undone, is the next one.
        let next = "SELECT max(data) FROM pg_logical_slot_get_changes('sf_commit', NULL, 1)";
        assert_eq!(show(ok(&db, &mut s, next).await), [told(3)], "{run}");
        ok(&db, &mut s, "SELECT pg_drop_replication_slot('sf_commit')").await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn what_a_slot_function_cannot_do_is_refused() {
    let (db, mut s) = three_commits("sf_not").await;
    for (sql, code) in [
        ("CREATE VIEW v AS SELECT * FROM pg_logical_slot_peek_changes('sf_not', NULL, NULL)", "0A000"),
        ("SELECT pg_drop_replication_slot('sf_not') WHERE false", "0A000"),
        ("SELECT pg_drop_replication_slot(note) FROM ev", "0A000"),
        ("SELECT pg_drop_replication_slot(slot_name), 1 FROM pg_replication_slots", "0A000"),
        ("SELECT * FROM pg_create_logical_replication_slot('sf_more', 'test_decoding') LIMIT 0", "0A000"),
        ("SELECT * FROM pg_create_logical_replication_slot('sf_more', 'test_decoding', false, true)", "0A000"),
        ("SELECT * FROM ROWS FROM (pg_logical_slot_get_changes('sf_not', NULL, NULL), generate_series(1, 2))", "0A000"),
    ] {
        let e = q(&db, &mut s, sql).await.expect_err(sql);
        assert!(e.contains(code), "{sql}: {e}");
    }
    assert!(crate::core::cdc::slot(db.id, "sf_more").is_none());
    // Those the slots' own table lists are dropped, after a statement that
    // failed too.
    ok(&db, &mut s, "SELECT pg_create_logical_replication_slot('sf_listed', 'test_decoding')").await;
    q(&db, &mut s, "SELECT 1 / 0").await.expect_err("22012");
    let listed = "SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name = 'sf_listed'";
    assert_eq!(show(ok(&db, &mut s, listed).await), [""]);
    assert!(crate::core::cdc::slot(db.id, "sf_listed").is_none());
    assert_eq!(show(ok(&db, &mut s, listed).await), [""; 0]);
    assert!(crate::core::cdc::slot(db.id, "sf_not").is_some());
    ok(&db, &mut s, "CREATE ROLE sf_reader LOGIN").await;
    ok(&db, &mut s, "SET ROLE sf_reader").await;
    for tail in ["", " WHERE true"] {
        let sql = format!("SELECT * FROM pg_logical_slot_get_changes('sf_not', NULL, NULL){tail}");
        let e = q(&db, &mut s, &sql).await.expect_err("not a superuser");
        assert!(e.contains("42501"), "{sql}: {e}");
    }
    ok(&db, &mut s, "RESET ROLE").await;
    // A slot someone reads is theirs.
    let slot = crate::core::cdc::slot(db.id, "sf_not").unwrap();
    let reader = crate::core::rql::slot_changes::Using::take(&slot).unwrap();
    for tail in ["", " WHERE true"] {
        let sql = format!("SELECT * FROM pg_logical_slot_get_changes('sf_not', NULL, NULL){tail}");
        let e = q(&db, &mut s, &sql).await.expect_err("in use");
        assert!(e.contains("55006"), "{sql}: {e}");
    }
    drop(reader);
    let kept = ok(&db, &mut s, "SELECT * FROM pg_logical_slot_peek_changes('sf_not', NULL, NULL)").await;
    assert_eq!(changes(&kept).iter().filter(|l| l.contains("public.ev:")).count(), 3);
    ok(&db, &mut s, "SELECT pg_drop_replication_slot('sf_not')").await;
}

/// Over the extended protocol: described by its columns with nothing read,
/// and consumed when it runs.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_slot_is_read_by_a_prepared_statement() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let (db, mut s) = three_commits("sf_ext").await;
    let mut other = session(&db);
    let (mut server, mut client) = tokio::io::duplex(1 << 20);
    let serve = Box::pin(super::run_message_loop_inner(&db, &mut other.state, &mut server));
    let message = |tag: u8, body: &[u8]| {
        let mut m = vec![tag];
        m.extend_from_slice(&((body.len() + 4) as i32).to_be_bytes());
        m.extend_from_slice(body);
        m
    };
    async fn answer(client: &mut tokio::io::DuplexStream) -> Vec<(u8, Vec<u8>)> {
        let mut got = Vec::new();
        loop {
            let tag = client.read_u8().await.unwrap();
            let len = client.read_i32().await.unwrap() as usize;
            let mut body = vec![0u8; len - 4];
            client.read_exact(&mut body).await.unwrap();
            assert_ne!(tag, b'E', "{}", String::from_utf8_lossy(&body));
            got.push((tag, body));
            if tag == b'Z' {
                return got;
            }
        }
    }
    let sql = "SELECT * FROM pg_logical_slot_get_changes($1, NULL, $2) WHERE data LIKE 'table%'";
    let drive = async {
        let mut prepare = message(b'P', format!("p\0{sql}\0\0\0").as_bytes());
        prepare.extend(message(b'D', b"Sp\0"));
        prepare.extend(message(b'S', b""));
        client.write_all(&prepare).await.unwrap();
        let described = answer(&mut client).await;
        let columns = &described.iter().find(|(tag, _)| *tag == b'T').expect("its columns").1;
        assert_eq!(columns[..2], [0, 3]);
        for name in ["lsn\0", "xid\0", "data\0"] {
            assert!(String::from_utf8_lossy(columns).contains(name), "{name}");
        }
        assert_eq!(left(&db, &mut s, "sf_ext").await, 9, "described, not read");
        let mut bind = b"\0p\0\0\0\0\x02".to_vec();
        for value in ["sf_ext", "4"] {
            bind.extend_from_slice(&(value.len() as i32).to_be_bytes());
            bind.extend_from_slice(value.as_bytes());
        }
        bind.extend_from_slice(&[0, 0]);
        let mut run = message(b'B', &bind);
        run.extend(message(b'E', b"\0\0\0\0\0"));
        run.extend(message(b'S', b""));
        client.write_all(&run).await.unwrap();
        let ran = answer(&mut client).await;
        assert_eq!(ran.iter().filter(|(tag, _)| *tag == b'D').count(), 2);
        // The second transaction reached four lines; the third is left.
        assert_eq!(left(&db, &mut s, "sf_ext").await, 3);
        client.write_all(&message(b'X', b"")).await.unwrap();
    };
    let (served, ()) = tokio::join!(serve, drive);
    served.expect("the session ended cleanly");
    ok(&db, &mut s, "SELECT pg_drop_replication_slot('sf_ext')").await;
}

/// A `regclass` and its kin are told by the name a `SELECT` shows, also in an
/// old key, `-` for 0 and the number for an object that is gone; an `oid` is a
/// number without quotes. As PostgreSQL's output functions and
/// `test_decoding` have it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn object_identifiers_are_told_by_name() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    for sql in [
        "CREATE TABLE rr (id INT)",
        "CREATE TABLE \"Odd one\" (id INT)",
        "CREATE TABLE gone (id INT)",
        "CREATE ROLE told_who",
        "CREATE TABLE regs (id INT, c REGCLASS, t REGTYPE, p REGPROC, q REGPROCEDURE, r REGROLE, n REGNAMESPACE, o OID, w NAME, PRIMARY KEY (id, c))",
        "SELECT pg_create_logical_replication_slot('sf_regs', 'test_decoding')",
    ] {
        ok(&db, &mut s, sql).await;
    }
    let gone = show(ok(&db, &mut s, "SELECT 'gone'::regclass::oid").await).remove(0);
    for sql in [
        "INSERT INTO regs VALUES (1, 'rr', 'int4', 'now', 'lower(text)', 'told_who', 'public', 25, 'rr')",
        "INSERT INTO regs (id, c, t, p, q) VALUES (2, '0', 0, '-', '0')",
        "INSERT INTO regs (id, c) VALUES (3, 'gone')",
        "UPDATE regs SET c = '\"Odd one\"' WHERE id = 3",
        "DELETE FROM regs WHERE id = 1",
        "DROP TABLE gone",
    ] {
        ok(&db, &mut s, sql).await;
    }
    let nulls = "t[regtype]:null p[regproc]:null q[regprocedure]:null r[regrole]:null n[regnamespace]:null o[oid]:null w[name]:null";
    let want = [
        "table public.regs: INSERT: id[integer]:1 c[regclass]:'rr' t[regtype]:'integer' p[regproc]:'now' q[regprocedure]:'lower(text)' \
         r[regrole]:'told_who' n[regnamespace]:'public' o[oid]:25 w[name]:'rr'"
            .to_string(),
        "table public.regs: INSERT: id[integer]:2 c[regclass]:'-' t[regtype]:'-' p[regproc]:'-' q[regprocedure]:'-' \
         r[regrole]:null n[regnamespace]:null o[oid]:null w[name]:null"
            .to_string(),
        format!("table public.regs: INSERT: id[integer]:3 c[regclass]:'{gone}' {nulls}"),
        format!("table public.regs: UPDATE: old-key: id[integer]:3 c[regclass]:'{gone}' new-tuple: id[integer]:3 c[regclass]:'\"Odd one\"' {nulls}"),
        "table public.regs: DELETE: id[integer]:1 c[regclass]:'rr'".to_string(),
    ];
    for call in ["pg_logical_slot_peek_changes('sf_regs', NULL, NULL)", "pg_logical_slot_get_changes('sf_regs', NULL, NULL)"] {
        assert_eq!(changes(&ok(&db, &mut s, "SELECT data FROM pg_logical_slot_peek_changes('sf_regs', NULL, NULL) WHERE true").await), want);
        assert_eq!(changes(&ok(&db, &mut s, &format!("SELECT * FROM {call}")).await), want, "{call}");
    }
    // One made after the names were read last.
    ok(&db, &mut s, "CREATE TABLE later (id INT)").await;
    ok(&db, &mut s, "INSERT INTO regs (id, c) VALUES (4, 'later')").await;
    assert_eq!(
        changes(&ok(&db, &mut s, "SELECT * FROM pg_logical_slot_get_changes('sf_regs', NULL, NULL)").await),
        [format!("table public.regs: INSERT: id[integer]:4 c[regclass]:'later' {nulls}")]
    );
    assert_eq!(show(ok(&db, &mut s, "SELECT t FROM regs WHERE id = 2").await), ["-"], "as a SELECT shows it");
    ok(&db, &mut s, "SELECT pg_drop_replication_slot('sf_regs')").await;
}

/// A `character(n)` is told with its blanks, as a `SELECT` gives it, and a
/// `timestamptz` in UTC, whatever the zone of the session that wrote it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_change_does_not_depend_on_the_writers_session() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE zoned (k CHAR(4) PRIMARY KEY, at TIMESTAMPTZ)").await;
    ok(&db, &mut s, "SELECT pg_create_logical_replication_slot('sf_zoned', 'test_decoding')").await;
    ok(&db, &mut s, "SET TIME ZONE 'Asia/Tokyo'").await;
    ok(&db, &mut s, "INSERT INTO zoned VALUES ('ab', '2026-01-01 09:00:00')").await;
    ok(&db, &mut s, "DELETE FROM zoned WHERE k = 'ab'").await;
    assert_eq!(changes(&ok(&db, &mut s, "SELECT * FROM pg_logical_slot_get_changes('sf_zoned', NULL, NULL)").await), [
        "table public.zoned: INSERT: k[character(4)]:'ab  ' at[timestamp with time zone]:'2026-01-01 00:00:00+00'",
        "table public.zoned: DELETE: k[character(4)]:'ab  '",
    ]);
    ok(&db, &mut s, "SELECT pg_drop_replication_slot('sf_zoned')").await;
}

/// A `RENAME` in a block that is still open is another session's: the change is
/// told by the name the table has for everybody else, which a ROLLBACK keeps.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_rename_that_has_not_committed_changes_no_name() {
    let db = crate::replication::test_support::in_memory_database().await;
    let (mut s, mut other) = (session(&db), session(&db));
    for sql in [
        "CREATE TABLE rr (id INT PRIMARY KEY, v INT)",
        "CREATE INDEX by_v ON rr (v)",
        "CREATE TABLE regs (id INT PRIMARY KEY, c REGCLASS, t REGTYPE)",
        "SELECT pg_create_logical_replication_slot('sf_open', 'test_decoding')",
        "INSERT INTO regs VALUES (1, 'rr', 'rr'), (2, 'rr_pkey', NULL), (3, 'by_v', NULL)",
    ] {
        ok(&db, &mut s, sql).await;
    }
    let want = [
        "table public.regs: INSERT: id[integer]:1 c[regclass]:'rr' t[regtype]:'rr'",
        "table public.regs: INSERT: id[integer]:2 c[regclass]:'rr_pkey' t[regtype]:null",
        "table public.regs: INSERT: id[integer]:3 c[regclass]:'by_v' t[regtype]:null",
    ];
    let peek = "SELECT * FROM pg_logical_slot_peek_changes('sf_open', NULL, NULL)";
    for sql in ["BEGIN", "ALTER TABLE rr RENAME TO rs", "SAVEPOINT a", "ALTER TABLE rs RENAME TO rt", "ROLLBACK TO a", "ROLLBACK"] {
        ok(&db, &mut other, sql).await;
        assert_eq!(changes(&ok(&db, &mut s, peek).await), want, "after {sql}");
    }
    ok(&db, &mut s, "SELECT pg_drop_replication_slot('sf_open')").await;
}

/// The catalogue is read again only for an object whose name is not known yet,
/// however new the transaction is.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_name_once_read_is_not_read_again() {
    use crate::core::cdc::{Change, Column, Names, RelationDesc, text_change};
    use crate::core::rql::catalog_model::regclass_oid;
    let of = |type_oid: u32, oid: i64| {
        let columns = vec![Column { name: "c".into(), type_oid, typmod: -1, key: false }];
        let rel = std::sync::Arc::new(RelationDesc { id: 7, name: "t".into(), columns, keyed: false });
        [Change::Insert { rel, new: vec![Some(oid.to_string())] }]
    };
    let told = |names: &Names, change: &[Change; 1]| text_change(&change[0], names).rsplit(':').next().unwrap_or_default().to_string();
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE kept (id INT)").await;

    let mut names = Names::default();
    for (type_oid, oid, name) in [(2206, 23, "'integer'"), (2205, 0, "'-'"), (2205, 1259, "'pg_class'"), (4096, 0, "'-'"), (4089, 2200, "'public'")] {
        let change = of(type_oid, oid);
        assert!(!names.lacks(u64::MAX, &change), "{name} is the same in every database");
        assert_eq!(told(&names, &change), name);
    }
    let (kept, later, never) = (of(2205, regclass_oid("kept")), of(2205, regclass_oid("later")), of(2205, regclass_oid("never")));
    assert!(names.lacks(1, &kept));
    names.read(&db, 1).await.unwrap();
    assert!(!names.lacks(u64::MAX, &kept), "its oid is made of its name");
    assert_eq!(told(&names, &kept), "'kept'");

    ok(&db, &mut s, "CREATE TABLE later (id INT)").await;
    ok(&db, &mut s, "DROP TABLE kept").await;
    assert!(names.lacks(u64::MAX, &later));
    names.read(&db, u64::MAX).await.unwrap();
    for (change, name) in [(&later, "'later'".to_string()), (&kept, "'kept'".to_string()), (&never, format!("'{}'", regclass_oid("never")))] {
        assert!(!names.lacks(u64::MAX, change), "{name}");
        assert_eq!(told(&names, change), name);
    }

    // The first superuser's oid stays when the role is renamed.
    let first = of(4096, 10);
    assert!(names.lacks(1, &first));
    names.read(&db, 1).await.unwrap();
    assert!(!names.lacks(1, &first) && names.lacks(u64::MAX, &first));
}
