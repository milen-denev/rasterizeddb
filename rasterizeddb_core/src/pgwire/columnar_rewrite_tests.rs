//! `ALTER TABLE` of a column-only table that gives its rows new values. The
//! rows and the codes are PostgreSQL 18's.

use super::*;
use declared_partition_statements::analytics::move_waiting;

const MADE: &str = "(id INT NOT NULL, v INT, w TEXT)";
const GIVEN: [&str; 4] = ["(1, 10, 'a')", "(2, 20, NULL)", "(3, NULL, 'c')", "(4, 40, 'd')"];

/// Each statement, and the whole table after it.
const STEPS: &[(&str, &str)] = &[
    (
        "ALTER TABLE {t} ADD COLUMN a INT DEFAULT 5",
        "1|10|a|5;2|20||5;3||c|5;4|40|d|5",
    ),
    (
        "INSERT INTO {t} (id) VALUES (5)",
        "1|10|a|5;2|20||5;3||c|5;4|40|d|5;5|||5",
    ),
    (
        "ALTER TABLE {t} ADD COLUMN b TEXT NOT NULL DEFAULT 'x y'",
        "1|10|a|5|x y;2|20||5|x y;3||c|5|x y;4|40|d|5|x y;5|||5|x y",
    ),
    (
        "ALTER TABLE {t} ALTER COLUMN a SET DEFAULT 6",
        "1|10|a|5|x y;2|20||5|x y;3||c|5|x y;4|40|d|5|x y;5|||5|x y",
    ),
    (
        "INSERT INTO {t} (id) VALUES (6)",
        "1|10|a|5|x y;2|20||5|x y;3||c|5|x y;4|40|d|5|x y;5|||5|x y;6|||6|x y",
    ),
    (
        "ALTER TABLE {t} ALTER COLUMN a DROP DEFAULT",
        "1|10|a|5|x y;2|20||5|x y;3||c|5|x y;4|40|d|5|x y;5|||5|x y;6|||6|x y",
    ),
    (
        "INSERT INTO {t} (id) VALUES (7)",
        "1|10|a|5|x y;2|20||5|x y;3||c|5|x y;4|40|d|5|x y;5|||5|x y;6|||6|x y;7||||x y",
    ),
    (
        "ALTER TABLE {t} ADD COLUMN c NUMERIC(8,2) DEFAULT 1.005",
        "1|10|a|5|x y|1.01;2|20||5|x y|1.01;3||c|5|x y|1.01;4|40|d|5|x y|1.01;5|||5|x y|1.01;6|||6|x y|1.01;7||||x y|1.01",
    ),
    (
        "ALTER TABLE {t} ADD COLUMN d BOOLEAN DEFAULT true, ADD COLUMN e INT DEFAULT NULL",
        "1|10|a|5|x y|1.01|t|;2|20||5|x y|1.01|t|;3||c|5|x y|1.01|t|;4|40|d|5|x y|1.01|t|;5|||5|x y|1.01|t|;6|||6|x y|1.01|t|;7||||x y|1.01|t|",
    ),
    (
        "UPDATE {t} SET a = a + 1 WHERE id = 2",
        "1|10|a|5|x y|1.01|t|;2|20||6|x y|1.01|t|;3||c|5|x y|1.01|t|;4|40|d|5|x y|1.01|t|;5|||5|x y|1.01|t|;6|||6|x y|1.01|t|;7||||x y|1.01|t|",
    ),
    (
        "DELETE FROM {t} WHERE id = 3",
        "1|10|a|5|x y|1.01|t|;2|20||6|x y|1.01|t|;4|40|d|5|x y|1.01|t|;5|||5|x y|1.01|t|;6|||6|x y|1.01|t|;7||||x y|1.01|t|",
    ),
    (
        "ALTER TABLE {t} ADD COLUMN f INT GENERATED ALWAYS AS (id * 2) STORED",
        "1|10|a|5|x y|1.01|t||2;2|20||6|x y|1.01|t||4;4|40|d|5|x y|1.01|t||8;5|||5|x y|1.01|t||10;6|||6|x y|1.01|t||12;7||||x y|1.01|t||14",
    ),
    (
        "ALTER TABLE {t} ALTER COLUMN v TYPE BIGINT",
        "1|10|a|5|x y|1.01|t||2;2|20||6|x y|1.01|t||4;4|40|d|5|x y|1.01|t||8;5|||5|x y|1.01|t||10;6|||6|x y|1.01|t||12;7||||x y|1.01|t||14",
    ),
    (
        "INSERT INTO {t} (id, v) VALUES (8, 8000000000)",
        "1|10|a|5|x y|1.01|t||2;2|20||6|x y|1.01|t||4;4|40|d|5|x y|1.01|t||8;5|||5|x y|1.01|t||10;6|||6|x y|1.01|t||12;7||||x y|1.01|t||14;8|8000000000|||x y|1.01|t||16",
    ),
    (
        "ALTER TABLE {t} ALTER COLUMN v TYPE TEXT USING 'v' || v",
        "1|v10|a|5|x y|1.01|t||2;2|v20||6|x y|1.01|t||4;4|v40|d|5|x y|1.01|t||8;5|||5|x y|1.01|t||10;6|||6|x y|1.01|t||12;7||||x y|1.01|t||14;8|v8000000000|||x y|1.01|t||16",
    ),
    (
        "ALTER TABLE {t} ALTER COLUMN a TYPE TEXT",
        "1|v10|a|5|x y|1.01|t||2;2|v20||6|x y|1.01|t||4;4|v40|d|5|x y|1.01|t||8;5|||5|x y|1.01|t||10;6|||6|x y|1.01|t||12;7||||x y|1.01|t||14;8|v8000000000|||x y|1.01|t||16",
    ),
    (
        "INSERT INTO {t} (id, a) VALUES (9, 'nine')",
        "1|v10|a|5|x y|1.01|t||2;2|v20||6|x y|1.01|t||4;4|v40|d|5|x y|1.01|t||8;5|||5|x y|1.01|t||10;6|||6|x y|1.01|t||12;7||||x y|1.01|t||14;8|v8000000000|||x y|1.01|t||16;9|||nine|x y|1.01|t||18",
    ),
    (
        "ALTER TABLE {t} ADD COLUMN g INT DEFAULT 7, DROP COLUMN a",
        "1|v10|a|x y|1.01|t||2|7;2|v20||x y|1.01|t||4|7;4|v40|d|x y|1.01|t||8|7;5|||x y|1.01|t||10|7;6|||x y|1.01|t||12|7;7|||x y|1.01|t||14|7;8|v8000000000||x y|1.01|t||16|7;9|||x y|1.01|t||18|7",
    ),
    (
        "ALTER TABLE {t} ALTER COLUMN w TYPE VARCHAR(3)",
        "1|v10|a|x y|1.01|t||2|7;2|v20||x y|1.01|t||4|7;4|v40|d|x y|1.01|t||8|7;5|||x y|1.01|t||10|7;6|||x y|1.01|t||12|7;7|||x y|1.01|t||14|7;8|v8000000000||x y|1.01|t||16|7;9|||x y|1.01|t||18|7",
    ),
    (
        "ALTER TABLE {t} DROP COLUMN g, DROP COLUMN c",
        "1|v10|a|x y|t||2;2|v20||x y|t||4;4|v40|d|x y|t||8;5|||x y|t||10;6|||x y|t||12;7|||x y|t||14;8|v8000000000||x y|t||16;9|||x y|t||18",
    ),
    (
        "ALTER TABLE {t} ADD COLUMN g INT",
        "1|v10|a|x y|t||2|;2|v20||x y|t||4|;4|v40|d|x y|t||8|;5|||x y|t||10|;6|||x y|t||12|;7|||x y|t||14|;8|v8000000000||x y|t||16|;9|||x y|t||18|",
    ),
    (
        "DELETE FROM {t}",
        "",
    ),
    (
        "INSERT INTO {t} (id, g) VALUES (10, 1)",
        "10|||x y|t||20|1",
    ),
];

/// What fails, and with what: the table stays as it was.
const FAILS: &[(&str, &str)] = &[
    ("ADD COLUMN z INT NOT NULL", "23502"),
    ("ADD COLUMN z INT NOT NULL DEFAULT NULL", "23502"),
    ("ADD COLUMN z INT DEFAULT 1 / 0", "22012"),
    ("ADD COLUMN z INT DEFAULT 'five'", "22P02"),
    ("ADD COLUMN z INT GENERATED ALWAYS AS (1 / (id - 4)) STORED", "22012"),
    ("ALTER COLUMN w TYPE INT", "42804"),
    ("ALTER COLUMN w TYPE INT USING w::int", "22P02"),
    ("ALTER COLUMN v TYPE SMALLINT USING v * 2000", "22003"),
    ("ADD COLUMN y INT DEFAULT 5, ALTER COLUMN w TYPE INT USING w::int", "22P02"),
];

fn named(lie: Lie) -> String {
    format!("rw_{}", format!("{lie:?}").to_lowercase())
}

async fn grouped(db: &Arc<Database>, table: &str) {
    move_waiting(db, table).await.map_err(|e| e.1.clone()).unwrap();
}

async fn kind_of(db: &Arc<Database>, s: &mut Session, t: &str) -> String {
    read(db, s, &format!("SELECT amname FROM pg_class c JOIN pg_am a ON a.oid = c.relam WHERE relname = '{t}'")).await
}

/// Step after step, the rows in groups or waiting, and again after a restart
/// and after `VACUUM FULL`.
#[tokio::test(flavor = "multi_thread")]
async fn each_alter_leaves_the_rows_postgresql_leaves() {
    crate::replication::test_support::init_globals();
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().to_string_lossy().to_string();
    let mut db = Arc::new(Database::new_named(&root, false, "rewritten").await);
    let mut s = session(&db);
    for lie in LIES {
        let t = named(lie);
        ok(&db, &mut s, &format!("CREATE TABLE {t} {MADE} USING column_only")).await;
        put(&db, &mut s, &t, &GIVEN, lie).await;
    }
    for (at, (sql, want)) in STEPS.iter().enumerate() {
        for lie in LIES {
            let t = named(lie);
            let all = format!("SELECT * FROM {t} ORDER BY id");
            ok(&db, &mut s, &sql.replace("{t}", &t)).await;
            assert_eq!(read(&db, &mut s, &all).await, *want, "{lie:?}: {sql}");
            if lie == Lie::Grouped {
                grouped(&db, &t).await;
                assert_eq!(read(&db, &mut s, &all).await, *want, "{lie:?}, moved: {sql}");
            }
            if at % 4 == 3 {
                ok(&db, &mut s, &format!("VACUUM FULL {t}")).await;
                assert_eq!(read(&db, &mut s, &all).await, *want, "{lie:?}, VACUUM FULL: {sql}");
            }
            assert_eq!(kind_of(&db, &mut s, &t).await, "column_only", "{sql}");
        }
        if at % 5 == 0 {
            drop(s);
            drop(db);
            crate::core::wal::remove_for(&root);
            db = Arc::new(Database::new_named(&root, false, "rewritten").await);
            s = session(&db);
            for lie in LIES {
                let got = read(&db, &mut s, &format!("SELECT * FROM {} ORDER BY id", named(lie))).await;
                assert_eq!(got, *want, "{lie:?}, restarted: {sql}");
            }
        }
    }
}

/// One that fails, and one rolled back, whole or to a savepoint, leaves the
/// rows, the columns and what a later column of the name reads.
#[tokio::test(flavor = "multi_thread")]
async fn an_alter_that_comes_to_nothing_leaves_the_table() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    let rows = "1|10|a;2|20|;3||c;4|40|d";
    for lie in LIES {
        let t = named(lie);
        let all = format!("SELECT * FROM {t} ORDER BY id");
        ok(&db, &mut s, &format!("CREATE TABLE {t} {MADE} USING column_only")).await;
        put(&db, &mut s, &t, &GIVEN, lie).await;
        for (what, code) in FAILS {
            assert_eq!(code_of(&db, &mut s, &format!("ALTER TABLE {t} {what}")).await, *code, "{lie:?}: {what}");
            assert!(s.state.transaction.is_none(), "{what}: no block is left open");
            assert_eq!(read(&db, &mut s, &all).await, rows, "{lie:?}: {what}");
        }
        for what in ["ADD COLUMN z INT DEFAULT 5", "ALTER COLUMN v TYPE TEXT", "ADD COLUMN z FLOAT8 DEFAULT random()"] {
            for to in ["", " TO sp"] {
                ok(&db, &mut s, "BEGIN").await;
                ok(&db, &mut s, "SAVEPOINT sp").await;
                ok(&db, &mut s, &format!("ALTER TABLE {t} {what}")).await;
                ok(&db, &mut s, &format!("INSERT INTO {t} (id) VALUES (9)")).await;
                assert_eq!(read(&db, &mut s, &format!("SELECT count(*), sum(id) FROM {t}")).await, "5|19", "{lie:?}: {what}");
                ok(&db, &mut s, &format!("ROLLBACK{to}")).await;
                if !to.is_empty() {
                    assert_eq!(read(&db, &mut s, &all).await, rows, "{lie:?}: {what}, back to a savepoint");
                    ok(&db, &mut s, "COMMIT").await;
                }
                assert_eq!(read(&db, &mut s, &all).await, rows, "{lie:?}: {what}, ROLLBACK{to}");
            }
        }
        ok(&db, &mut s, &format!("ALTER TABLE {t} ADD COLUMN z INT")).await;
        assert_eq!(read(&db, &mut s, &format!("SELECT count(*), count(z) FROM {t}")).await, "4|0", "{lie:?}");
        // After rows of the block's own.
        ok(&db, &mut s, "BEGIN").await;
        ok(&db, &mut s, &format!("INSERT INTO {t} (id) VALUES (6)")).await;
        ok(&db, &mut s, &format!("DELETE FROM {t} WHERE id = 1")).await;
        ok(&db, &mut s, &format!("ALTER TABLE {t} ADD COLUMN x INT DEFAULT 5")).await;
        ok(&db, &mut s, &format!("ALTER TABLE {t} ALTER COLUMN x TYPE TEXT")).await;
        assert_eq!(read(&db, &mut s, &format!("SELECT id, x FROM {t} ORDER BY id")).await, "2|5;3|5;4|5;6|5", "{lie:?}");
        ok(&db, &mut s, "ROLLBACK").await;
        assert_eq!(read(&db, &mut s, &format!("SELECT id FROM {t} ORDER BY id")).await, "1;2;3;4", "{lie:?}");
        // Added and used in one block.
        ok(&db, &mut s, "BEGIN").await;
        ok(&db, &mut s, &format!("ALTER TABLE {t} ADD COLUMN y INT DEFAULT 7")).await;
        ok(&db, &mut s, &format!("ALTER TABLE {t} ALTER COLUMN y TYPE BIGINT USING y * 2")).await;
        ok(&db, &mut s, &format!("INSERT INTO {t} (id) VALUES (5)")).await;
        ok(&db, &mut s, "COMMIT").await;
        assert_eq!(read(&db, &mut s, &format!("SELECT id, y FROM {t} ORDER BY id")).await, "1|14;2|14;3|14;4|14;5|7", "{lie:?}");
    }
}

/// `nextval`, `random` and `gen_random_uuid` give each row its own value,
/// `now()` all of them one.
#[tokio::test(flavor = "multi_thread")]
async fn a_default_that_changes_is_computed_for_each_row() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    for lie in LIES {
        let t = named(lie);
        ok(&db, &mut s, &format!("CREATE TABLE {t} {MADE} USING column_only")).await;
        put(&db, &mut s, &t, &GIVEN, lie).await;
        ok(&db, &mut s, &format!("CREATE SEQUENCE {t}_sq")).await;
        ok(
            &db,
            &mut s,
            &format!(
                "ALTER TABLE {t} ADD COLUMN n BIGINT DEFAULT nextval('{t}_sq'), ADD COLUMN u UUID NOT NULL DEFAULT gen_random_uuid(), \
                 ADD COLUMN r FLOAT8 DEFAULT random(), ADD COLUMN ts TIMESTAMPTZ DEFAULT now()"
            ),
        )
        .await;
        ok(&db, &mut s, &format!("INSERT INTO {t} (id) VALUES (5)")).await;
        let counts = "SELECT count(*), count(DISTINCT n), min(n), max(n), count(DISTINCT u), count(DISTINCT r), count(DISTINCT ts) FROM";
        for _ in 0..2 {
            assert_eq!(read(&db, &mut s, &format!("{counts} {t}")).await, "5|5|1|5|5|5|2", "{lie:?}");
            assert_eq!(read(&db, &mut s, &format!("SELECT id, v, w FROM {t} ORDER BY id")).await, "1|10|a;2|20|;3||c;4|40|d;5||", "{lie:?}");
            ok(&db, &mut s, &format!("VACUUM FULL {t}")).await;
        }
    }
}

/// `now()` and what else is one value for a statement is noted, as a constant
/// is: the groups stay the ones there were. `random()` writes them again.
#[tokio::test(flavor = "multi_thread")]
async fn one_value_for_all_rows_writes_no_group_again() {
    use crate::core::columnar::store;
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    ok(&db, &mut s, &format!("CREATE TABLE nt {MADE} USING column_only")).await;
    put(&db, &mut s, "nt", &GIVEN, Lie::Grouped).await;
    let mut seen: Option<(Vec<u64>, usize)> = None;
    for (n, (what, noted)) in [
        ("INT NOT NULL DEFAULT 5", true),
        ("TIMESTAMPTZ DEFAULT now()", true),
        ("TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP", true),
        ("DATE DEFAULT current_date", true),
        ("FLOAT8 DEFAULT random()", false),
        ("TIMESTAMPTZ DEFAULT clock_timestamp()", false),
    ]
    .into_iter()
    .enumerate()
    {
        ok(&db, &mut s, &format!("ALTER TABLE nt ADD COLUMN c{n} {what}")).await;
        let table = crate::pgwire::columnar_marks_tests::stored(&db, "nt");
        let manifest = store::manifest(&table.io_schema).await.unwrap();
        let now = (manifest.live().map(|g| g.addr).collect::<Vec<u64>>(), manifest.fills.len());
        if let Some((addrs, fills)) = &seen {
            assert_eq!(*addrs == now.0, noted, "{what}");
            assert_eq!(now.1 > *fills, noted, "{what}");
        }
        seen = Some(now);
        assert_eq!(read(&db, &mut s, &format!("SELECT count(*), count(c{n}) FROM nt")).await, "4|4", "{what}");
    }
    let one = "SELECT count(DISTINCT c1), count(DISTINCT c2), count(DISTINCT c3), count(DISTINCT c4) FROM nt";
    assert_eq!(read(&db, &mut s, one).await, "1|1|1|4");
}

/// More rows than one batch and one group take, some of them deleted.
#[tokio::test(flavor = "multi_thread")]
async fn many_rows_are_written_again_once_each() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE many (id INT NOT NULL, v INT) USING column_only").await;
    ok(&db, &mut s, "INSERT INTO many SELECT g, g % 10 FROM generate_series(1, 70000) g").await;
    grouped(&db, "many").await;
    ok(&db, &mut s, "INSERT INTO many SELECT g, NULL FROM generate_series(70001, 80000) g").await;
    grouped(&db, "many").await;
    ok(&db, &mut s, "DELETE FROM many WHERE id % 7 = 0").await;
    let want = "68572|60000|2742902858|270000";
    let sums = "SELECT count(*), count(v), sum(id), sum(v) FROM many";
    assert_eq!(read(&db, &mut s, sums).await, want);
    ok(&db, &mut s, "ALTER TABLE many ADD COLUMN d INT NOT NULL DEFAULT 3").await;
    assert_eq!(read(&db, &mut s, sums).await, want);
    assert_eq!(read(&db, &mut s, "SELECT sum(d), min(d), max(d) FROM many").await, "205716|3|3");
    assert_eq!(read(&db, &mut s, "SELECT count(*) FROM many WHERE d <> 3").await, "0");
    ok(&db, &mut s, "ALTER TABLE many ALTER COLUMN id TYPE BIGINT, ALTER COLUMN v TYPE BIGINT USING v * 10").await;
    assert_eq!(read(&db, &mut s, sums).await, "68572|60000|2742902858|2700000");
    assert_eq!(read(&db, &mut s, "SELECT sum(d) FROM many").await, "205716");
    ok(&db, &mut s, "VACUUM FULL many").await;
    assert_eq!(read(&db, &mut s, sums).await, "68572|60000|2742902858|2700000");
}

/// A second session waits for the ALTER's block, and an older snapshot is
/// refused, never shown the new layout's rows or none.
#[tokio::test(flavor = "multi_thread")]
async fn a_second_session_waits_and_an_older_snapshot_is_refused() {
    let db = crate::replication::test_support::in_memory_database().await;
    let (mut a, mut b) = (session(&db), session(&db));
    for (n, what) in ["ADD COLUMN z INT DEFAULT 5", "ALTER COLUMN v TYPE TEXT"].into_iter().enumerate() {
        let t = format!("two{n}");
        ok(&db, &mut a, &format!("CREATE TABLE {t} {MADE} USING column_only")).await;
        put(&db, &mut a, &t, &GIVEN, Lie::Both).await;
        ok(&db, &mut a, "BEGIN").await;
        ok(&db, &mut a, &format!("ALTER TABLE {t} {what}")).await;
        ok(&db, &mut b, "SET lock_timeout = '200ms'").await;
        assert_eq!(code_of(&db, &mut b, &format!("SELECT count(*) FROM {t}")).await, "55P03", "{what}");
        ok(&db, &mut a, "ROLLBACK").await;
        assert_eq!(read(&db, &mut b, &format!("SELECT count(*), sum(v) FROM {t}")).await, "4|70", "{what}");

        ok(&db, &mut b, "BEGIN ISOLATION LEVEL REPEATABLE READ").await;
        ok(&db, &mut b, "SELECT 1").await;
        ok(&db, &mut a, &format!("ALTER TABLE {t} {what}")).await;
        assert_eq!(code_of(&db, &mut b, &format!("SELECT count(*) FROM {t}")).await, "40001", "{what}");
        ok(&db, &mut b, "ROLLBACK").await;
        assert_eq!(read(&db, &mut b, &format!("SELECT count(*) FROM {t}")).await, "4", "{what}");
    }
}

/// A node whose peers run the statement again gives no row a value each of
/// them would make up: refused before a row is written. One value for all
/// rows is every node's.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_replicated_table_is_given_one_value_and_no_other() {
    use crate::replication::config::{PeerConfig, ReplicationConfig, SyncMode};
    let (socket, port) = crate::replication::test_support::listener();
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    ok(&db, &mut s, &format!("CREATE TABLE re {MADE} USING column_only")).await;
    put(&db, &mut s, "re", &GIVEN, Lie::Both).await;
    ok(&db, &mut s, "CREATE SEQUENCE re_sq").await;
    let second = std::time::Duration::from_millis(200);
    let config = ReplicationConfig {
        node_id: 1,
        listen_port: port,
        listen_addr: "127.0.0.1".to_string(),
        sync_mode: SyncMode::Async,
        ack_timeout: second,
        connect_timeout: second,
        peers: vec![PeerConfig::new("ghost", "127.0.0.1:1".to_string())],
        ..Default::default()
    };
    db.replication.set_config(config).unwrap();
    db.replication.serve_on(socket);
    Database::start_replication(db.clone()).unwrap();
    assert!(db.replication.is_active());
    let rows = "1|10|a;2|20|;3||c;4|40|d";
    for what in [
        "ADD COLUMN z BIGINT DEFAULT nextval('re_sq')",
        "ADD COLUMN z FLOAT8 DEFAULT random()",
        "ADD COLUMN z UUID NOT NULL DEFAULT gen_random_uuid()",
        "ALTER COLUMN v TYPE FLOAT8 USING random()",
    ] {
        assert_eq!(code_of(&db, &mut s, &format!("ALTER TABLE re {what}")).await, "0A000", "{what}");
        assert_eq!(read(&db, &mut s, "SELECT * FROM re ORDER BY id").await, rows, "{what}");
    }
    // A peer does the ALTER in a transaction beside the one it applies, which
    // would not see what that one has changed.
    for change in ["INSERT INTO re (id) VALUES (5)", "UPDATE re SET v = 1 WHERE id = 1", "DELETE FROM re WHERE id = 2"] {
        for what in ["ADD COLUMN z INT DEFAULT 5", "ALTER COLUMN v TYPE BIGINT", "SET ACCESS METHOD heap"] {
            ok(&db, &mut s, "BEGIN").await;
            ok(&db, &mut s, change).await;
            assert_eq!(code_of(&db, &mut s, &format!("ALTER TABLE re {what}")).await, "0A000", "{change}: {what}");
            ok(&db, &mut s, "ROLLBACK").await;
            assert_eq!(read(&db, &mut s, "SELECT * FROM re ORDER BY id").await, rows, "{change}: {what}");
        }
    }
    ok(&db, &mut s, "ALTER TABLE re ADD COLUMN z INT NOT NULL DEFAULT 5").await;
    assert_eq!(read(&db, &mut s, "SELECT * FROM re ORDER BY id").await, "1|10|a|5;2|20||5;3||c|5;4|40|d|5");
    // The clock's is written into the statement before it runs or is sent
    // (`replicated_values::fold_write`), and is the default of later rows.
    ok(&db, &mut s, "ALTER TABLE re ADD COLUMN seen TIMESTAMPTZ NOT NULL DEFAULT now()").await;
    assert_eq!(read(&db, &mut s, "SELECT count(*), count(DISTINCT seen) FROM re WHERE seen > now() - interval '1 hour'").await, "4|1");
    ok(&db, &mut s, "INSERT INTO re (id) VALUES (5)").await;
    assert_eq!(read(&db, &mut s, "SELECT count(DISTINCT seen) FROM re").await, "2");
}

/// The parent's ALTER is one of every partition, whatever its kind, or of
/// none; a partition made later is as they are.
#[tokio::test(flavor = "multi_thread")]
async fn a_parents_alter_reaches_every_partition_or_none() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    for mixed in [false, true] {
        let t = if mixed { "am" } else { "an" };
        ok(
            &db,
            &mut s,
            &format!(
                "CREATE ANALYTICS TABLE {t} (ts TIMESTAMPTZ NOT NULL, k INT, v INT, w TEXT) \
                 WITH (partition_interval = '1 month', column_only_after = '0')"
            ),
        )
        .await;
        let fill = format!(
            "INSERT INTO {t} SELECT TIMESTAMPTZ '2026-01-01 00:00:00+00' + g * interval '1 hour', g % 5, g, g::text \
             FROM generate_series(0, 2000) g"
        );
        ok(&db, &mut s, &fill).await;
        ok(&db, &mut s, &format!("DELETE FROM {t} WHERE v % 10 = 3")).await;
        if mixed {
            ok(&db, &mut s, &format!("ALTER TABLE {t}_p20260201 SET ACCESS METHOD heap")).await;
        }
        let kinds = format!("SELECT count(*), count(DISTINCT relam) FROM pg_class WHERE relname LIKE '{t}\\_p%' AND relkind = 'r'");
        assert_eq!(read(&db, &mut s, &kinds).await, if mixed { "3|2" } else { "3|1" }, "{t}");
        let sums = format!("SELECT count(*), sum(k), sum(v) FROM {t}");
        assert_eq!(read(&db, &mut s, &sums).await, "1801|3400|1801400", "{t}");

        ok(&db, &mut s, &format!("ALTER TABLE {t} ADD COLUMN a INT NOT NULL DEFAULT 5")).await;
        assert_eq!(read(&db, &mut s, &format!("SELECT sum(a) FROM {t}")).await, "9005", "{t}");
        ok(&db, &mut s, &format!("ALTER TABLE {t} ALTER COLUMN v TYPE BIGINT USING v * 2")).await;
        assert_eq!(read(&db, &mut s, &sums).await, "1801|3400|3602800", "{t}");
        ok(&db, &mut s, &format!("ALTER TABLE {t} ADD COLUMN g INT GENERATED ALWAYS AS (k + 1) STORED")).await;
        assert_eq!(read(&db, &mut s, &format!("SELECT sum(g) FROM {t}")).await, "5201", "{t}");
        // Into a partition that is not there yet.
        ok(&db, &mut s, &format!("INSERT INTO {t} (ts, k, v, w) VALUES ('2026-04-05 00:00:00+00', 1, 8000000000, 'late')")).await;
        let all = format!("SELECT count(*), sum(k), sum(v), sum(a), sum(g) FROM {t}");
        let want = "1802|3401|8003602800|9010|5203";
        assert_eq!(read(&db, &mut s, &all).await, want, "{t}");
        ok(&db, &mut s, "BEGIN").await;
        ok(&db, &mut s, &format!("ALTER TABLE {t} ALTER COLUMN g SET EXPRESSION AS (k * 2)")).await;
        assert_eq!(read(&db, &mut s, &all).await, "1802|3401|8003602800|9010|6802", "{t}");
        ok(&db, &mut s, "ROLLBACK").await;
        assert_eq!(read(&db, &mut s, &all).await, want, "{t}");
        // The last partition's one row does not convert.
        for (what, code) in [("ALTER COLUMN w TYPE INT USING w::int", "22P02"), ("ALTER COLUMN k TYPE BIGINT", "0A000"), ("ALTER COLUMN ts TYPE DATE", "0A000")] {
            assert_eq!(code_of(&db, &mut s, &format!("ALTER TABLE {t} {what}")).await, code, "{t}: {what}");
            assert_eq!(read(&db, &mut s, &all).await, want, "{t}: {what}");
            assert_eq!(read(&db, &mut s, &format!("SELECT pg_typeof(w), w FROM {t} WHERE v = 0")).await, "text|0", "{t}: {what}");
        }
        ok(&db, &mut s, "BEGIN").await;
        ok(&db, &mut s, &format!("ALTER TABLE {t} ADD COLUMN r FLOAT8 DEFAULT random()")).await;
        assert_eq!(read(&db, &mut s, &format!("SELECT count(DISTINCT r) > 1700 FROM {t}")).await, "t", "{t}");
        ok(&db, &mut s, "ROLLBACK").await;
        assert_eq!(read(&db, &mut s, &all).await, want, "{t}");
        assert_eq!(code_of(&db, &mut s, &format!("SELECT r FROM {t}")).await, "42703", "{t}");
    }
}

/// A rollup reads its columns as they were declared: one of them is not
/// changed under it, and another is, with the rollup right after it.
#[tokio::test(flavor = "multi_thread")]
async fn a_rollup_keeps_the_columns_it_reads() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    for sql in [
        "CREATE ANALYTICS TABLE ru (ts TIMESTAMPTZ NOT NULL, v INT, w INT, g INT GENERATED ALWAYS AS (v * 0) STORED, h INT GENERATED ALWAYS AS (v * 0 + 1) STORED) WITH (partition_interval = '1 month', column_only_after = '0')",
        "INSERT INTO ru SELECT TIMESTAMPTZ '2026-01-01 00:00:00+00' + g * interval '1 hour', g, g FROM generate_series(1, 1000) g",
        "CREATE MATERIALIZED VIEW ru_d WITH (refresh = 'continuous') AS \
         SELECT time_bucket('1 day', ts) AS d, sum(v) AS s, count(*) AS c, sum(g) AS g FROM ru GROUP BY 1",
    ] {
        ok(&db, &mut s, sql).await;
    }
    let sums = "SELECT sum(s), sum(c) FROM ru_d";
    assert_eq!(read(&db, &mut s, sums).await, "500500|1000");
    assert_eq!(code_of(&db, &mut s, "ALTER TABLE ru ALTER COLUMN v TYPE BIGINT").await, "0A000");
    assert_eq!(code_of(&db, &mut s, "ALTER TABLE ru ALTER COLUMN g SET EXPRESSION AS (w)").await, "0A000");
    ok(&db, &mut s, "ALTER TABLE ru ALTER COLUMN h SET EXPRESSION AS (v * 0 + 2)").await;
    assert_eq!(read(&db, &mut s, "SELECT sum(g), sum(h) FROM ru").await, "0|2000");
    ok(&db, &mut s, "ALTER TABLE ru ALTER COLUMN w TYPE BIGINT USING w * 3").await;
    ok(&db, &mut s, "ALTER TABLE ru ADD COLUMN n INT DEFAULT 1").await;
    ok(&db, &mut s, "INSERT INTO ru VALUES ('2026-01-05 00:30:00+00', 7, 7)").await;
    for _ in 0..2 {
        assert_eq!(read(&db, &mut s, sums).await, "500507|1001");
        assert_eq!(read(&db, &mut s, "SELECT sum(v), sum(w), sum(n) FROM ru").await, "500507|1501507|1001");
        ok(&db, &mut s, "REFRESH MATERIALIZED VIEW ru_d").await;
    }
}

/// `SET ACCESS METHOD` away from `column_only` is a block's like any other
/// ALTER: undone by a `ROLLBACK`, whole or to a savepoint, whatever was done
/// to the row table in between.
#[tokio::test(flavor = "multi_thread")]
async fn an_access_method_is_changed_in_a_block() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    for lie in LIES {
        for kind in ["heap", "columnar"] {
            let t = format!("{}_{kind}", named(lie));
            let all = format!("SELECT * FROM {t} ORDER BY id");
            ok(&db, &mut s, &format!("CREATE TABLE {t} {MADE} USING column_only")).await;
            put(&db, &mut s, &t, &GIVEN, lie).await;
            ok(&db, &mut s, &format!("ALTER TABLE {t} ADD COLUMN z INT DEFAULT 5")).await;
            ok(&db, &mut s, &format!("DELETE FROM {t} WHERE id = 3")).await;
            let rows = "1|10|a|5;2|20||5;4|40|d|5";
            let leave = format!("ALTER TABLE {t} SET ACCESS METHOD {kind}");

            ok(&db, &mut s, "BEGIN").await;
            ok(&db, &mut s, &leave).await;
            assert_eq!(kind_of(&db, &mut s, &t).await, kind);
            assert_eq!(read(&db, &mut s, &all).await, rows, "{t}");
            ok(&db, &mut s, "SAVEPOINT sp").await;
            ok(&db, &mut s, &format!("ALTER TABLE {t} ADD PRIMARY KEY (id)")).await;
            assert_eq!(code_of(&db, &mut s, &format!("INSERT INTO {t} VALUES (1, 1, 'again', 1)")).await, "23505", "{t}");
            ok(&db, &mut s, "ROLLBACK TO sp").await;
            assert_eq!(kind_of(&db, &mut s, &t).await, kind);
            ok(&db, &mut s, &format!("INSERT INTO {t} VALUES (1, 1, 'again', 1)")).await;
            // And back to what it was, before the end of the block.
            ok(&db, &mut s, &format!("ALTER TABLE {t} SET ACCESS METHOD column_only")).await;
            assert_eq!(read(&db, &mut s, &format!("SELECT count(*), sum(id) FROM {t}")).await, "4|8", "{t}");
            ok(&db, &mut s, "ROLLBACK").await;
            assert_eq!(kind_of(&db, &mut s, &t).await, "column_only", "{t}");
            assert_eq!(read(&db, &mut s, &all).await, rows, "{t}");
            ok(&db, &mut s, &format!("INSERT INTO {t} (id) VALUES (6)")).await;
            let rows = "1|10|a|5;2|20||5;4|40|d|5;6|||5";
            assert_eq!(read(&db, &mut s, &all).await, rows, "{t}");

            // The columns first, and the rows in a layout of before: refused.
            ok(&db, &mut s, "BEGIN").await;
            ok(&db, &mut s, &format!("ALTER TABLE {t} ADD COLUMN y INT")).await;
            assert_eq!(code_of(&db, &mut s, &leave).await, "0A000", "{t}");
            ok(&db, &mut s, "ROLLBACK").await;
            assert_eq!(read(&db, &mut s, &all).await, rows, "{t}");

            // In one statement the order is the server's.
            ok(&db, &mut s, "BEGIN").await;
            ok(&db, &mut s, &format!("ALTER TABLE {t} ADD COLUMN y INT DEFAULT 9, SET ACCESS METHOD {kind}")).await;
            ok(&db, &mut s, &format!("DELETE FROM {t} WHERE id = 6")).await;
            ok(&db, &mut s, "COMMIT").await;
            assert_eq!(kind_of(&db, &mut s, &t).await, kind, "{t}");
            assert_eq!(read(&db, &mut s, &all).await, "1|10|a|5|9;2|20||5|9;4|40|d|5|9", "{t}");
            // Once more a column-only table, without a trace of before.
            ok(&db, &mut s, &format!("ALTER TABLE {t} SET ACCESS METHOD column_only")).await;
            grouped(&db, &t).await;
            assert_eq!(read(&db, &mut s, &all).await, "1|10|a|5|9;2|20||5|9;4|40|d|5|9", "{t}");
        }
    }
}

/// A snapshot from before the change has the rows it had: none that was
/// written since, and each that was deleted since.
#[tokio::test(flavor = "multi_thread")]
async fn an_older_snapshot_keeps_its_rows_through_a_change_of_access_method() {
    let db = crate::replication::test_support::in_memory_database().await;
    let (mut a, mut b) = (session(&db), session(&db));
    for (n, kind) in ["heap", "columnar"].into_iter().enumerate() {
        let t = format!("os{n}");
        let sums = format!("SELECT count(*), sum(id), sum(v) FROM {t}");
        ok(&db, &mut b, &format!("CREATE TABLE {t} (id INT, v INT) USING column_only")).await;
        ok(&db, &mut b, &format!("INSERT INTO {t} SELECT g, g FROM generate_series(1, 3000) g")).await;
        grouped(&db, &t).await;
        ok(&db, &mut b, &format!("DELETE FROM {t} WHERE id = 1")).await;
        ok(&db, &mut b, &format!("INSERT INTO {t} VALUES (4000, 1)")).await;
        ok(&db, &mut a, "BEGIN ISOLATION LEVEL REPEATABLE READ").await;
        assert_eq!(read(&db, &mut a, &sums).await, "3000|4505499|4501500", "{kind}");
        ok(&db, &mut b, &format!("DELETE FROM {t} WHERE id <= 10")).await;
        ok(&db, &mut b, &format!("INSERT INTO {t} SELECT g, 0 FROM generate_series(5001, 5010) g")).await;
        // (The lock `a` has on what it read is given back at its end.)
        ok(&db, &mut a, "COMMIT").await;
        ok(&db, &mut a, "BEGIN ISOLATION LEVEL REPEATABLE READ").await;
        ok(&db, &mut a, "SELECT 1").await;
        ok(&db, &mut b, &format!("DELETE FROM {t} WHERE id = 4000 OR id = 11")).await;
        ok(&db, &mut b, &format!("INSERT INTO {t} VALUES (6000, 0)")).await;
        ok(&db, &mut b, &format!("ALTER TABLE {t} SET ACCESS METHOD {kind}")).await;
        assert_eq!(read(&db, &mut b, &sums).await, "3000|4557489|4501434", "{kind}");
        assert_eq!(read(&db, &mut a, &sums).await, "3001|4555500|4501446", "{kind}");
        ok(&db, &mut a, "COMMIT").await;
        assert_eq!(read(&db, &mut a, &sums).await, "3000|4557489|4501434", "{kind}");
    }
}

/// A table with keys written again: each key holds over the rows as they are
/// after it, whether the change made two of them one or not, and one that
/// comes to nothing leaves the rows and the keys of before.
#[tokio::test(flavor = "multi_thread")]
async fn a_table_with_keys_is_written_again_and_keeps_them() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    for kind in ["heap", "column_only"] {
        for lie in LIES {
            let t = format!("kw_{kind}_{}", format!("{lie:?}").to_lowercase());
            let t = t.as_str();
            let all = format!("SELECT * FROM {t} ORDER BY v");
            ok(&db, &mut s, &format!("CREATE TABLE {t} (a NUMERIC(6,2) PRIMARY KEY, b TEXT UNIQUE, v INT) USING {kind}")).await;
            let rows = ["(1.10, 'aa', 1)", "(1.90, 'ab', 2)", "(3, 'b', 3)", "(4, NULL, 4)", "(5, NULL, 5)"];
            if kind == "heap" {
                ok(&db, &mut s, &format!("INSERT INTO {t} VALUES {}", rows.join(", "))).await;
            } else {
                put(&db, &mut s, t, &rows, lie).await;
            }
            // Undone, the numbers are as they were and keys as before.
            ok(&db, &mut s, "BEGIN").await;
            ok(&db, &mut s, &format!("ALTER TABLE {t} ALTER COLUMN a TYPE INT")).await;
            ok(&db, &mut s, &format!("INSERT INTO {t} VALUES (6, 'six', 6)")).await;
            ok(&db, &mut s, "SAVEPOINT sp").await;
            assert_eq!(code_of(&db, &mut s, &format!("INSERT INTO {t} VALUES (2, 'x', 7)")).await, "23505", "{t}");
            ok(&db, &mut s, "ROLLBACK").await;
            assert_eq!(read(&db, &mut s, &all).await, "1.10|aa|1;1.90|ab|2;3.00|b|3;4.00||4;5.00||5", "{t}");
            assert_eq!(code_of(&db, &mut s, &format!("INSERT INTO {t} VALUES (1.9, 'x', 7)")).await, "23505", "{t}");
            ok(&db, &mut s, &format!("INSERT INTO {t} VALUES (2, 'x', 7)")).await;
            // 1.90 and 2.00 are one integer.
            assert_eq!(code_of(&db, &mut s, &format!("ALTER TABLE {t} ALTER COLUMN a TYPE INT")).await, "23505", "{t}");
            assert_eq!(read(&db, &mut s, &all).await, "1.10|aa|1;1.90|ab|2;3.00|b|3;4.00||4;5.00||5;2.00|x|7", "{t}");
            ok(&db, &mut s, &format!("DELETE FROM {t} WHERE v = 7")).await;
            ok(&db, &mut s, &format!("ALTER TABLE {t} ALTER COLUMN a TYPE INT")).await;
            assert_eq!(code_of(&db, &mut s, &format!("ALTER TABLE {t} ALTER COLUMN b TYPE TEXT USING left(b, 1)")).await, "23505", "{t}");
            ok(&db, &mut s, &format!("ALTER TABLE {t} ADD COLUMN g INT GENERATED ALWAYS AS (v * 2) STORED")).await;
            ok(&db, &mut s, &format!("ALTER TABLE {t} ALTER COLUMN a TYPE BIGINT USING v")).await;
            let rows = "1|aa|1|2;2|ab|2|4;3|b|3|6;4||4|8;5||5|10";
            assert_eq!(read(&db, &mut s, &all).await, rows, "{t}");
            for values in ["(3, 'z', 9)", "(9, 'b', 9)"] {
                assert_eq!(code_of(&db, &mut s, &format!("INSERT INTO {t} (a, b, v) VALUES {values}")).await, "23505", "{t}: {values}");
            }
            ok(&db, &mut s, &format!("INSERT INTO {t} (a, b, v) VALUES (3, 'z', 9) ON CONFLICT (a) DO UPDATE SET b = excluded.b")).await;
            ok(&db, &mut s, &format!("INSERT INTO {t} (a, b, v) VALUES (9, 'b', 9)")).await;
            assert_eq!(read(&db, &mut s, &all).await, "1|aa|1|2;2|ab|2|4;3|z|3|6;4||4|8;5||5|10;9|b|9|18", "{t}");
        }
    }
}

/// Two rows an `ALTER` gives one key are found however far apart they lie,
/// and the old table is there afterwards.
#[tokio::test(flavor = "multi_thread")]
async fn keys_made_equal_far_apart_are_found() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE far (id INT PRIMARY KEY, v INT) USING column_only").await;
    ok(&db, &mut s, "INSERT INTO far SELECT g, g % 10 FROM generate_series(1, 150000) g").await;
    ok(&db, &mut s, "INSERT INTO far VALUES (150001, 0)").await;
    let sums = "SELECT count(*), sum(id), sum(v) FROM far";
    let want = "150001|11250225001|675000";
    // 1 and 150001 become one.
    assert_eq!(code_of(&db, &mut s, "ALTER TABLE far ALTER COLUMN id TYPE BIGINT USING id % 150000").await, "23505");
    assert_eq!(read(&db, &mut s, sums).await, want);
    assert_eq!(code_of(&db, &mut s, "INSERT INTO far VALUES (75000, 0)").await, "23505");
    // Gone, it stands in nobody's way.
    ok(&db, &mut s, "DELETE FROM far WHERE id = 1").await;
    ok(&db, &mut s, "ALTER TABLE far ALTER COLUMN id TYPE BIGINT USING id % 150000").await;
    assert_eq!(read(&db, &mut s, "SELECT count(*), count(DISTINCT id), min(id), max(id) FROM far").await, "150000|150000|0|149999");
    assert_eq!(code_of(&db, &mut s, "INSERT INTO far VALUES (1, 0)").await, "23505");
}
