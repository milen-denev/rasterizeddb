//! Keys of column-only tables: each statement is given to a row table too,
//! and both answer as PostgreSQL 18 does. Rows lie in row groups, wait in the
//! row files, or both.

use super::columnar_marks_tests::{SWITCH, grouped, line, move_now, on_disk, stored};
use super::columnar_tests::{one, tag};
use super::owner_tests::{Session, ok, send, session};
use super::*;
use crate::core::columnar::store::rewrite;
use std::time::Duration;

/// The error of `sql`: its code, message and DETAIL.
async fn refused(db: &Arc<Database>, s: &mut Session, sql: &str) -> String {
    let text = tag(db, s, sql).await.expect_err(sql);
    let field = |f: char| text.split('\0').find_map(|p| p.strip_prefix(f)).unwrap_or_default().to_string();
    format!("{} {} | {}", field('C'), field('M'), field('D'))
}

/// `Ok` with the tag, or what [`refused`] says.
async fn said(db: &Arc<Database>, s: &mut Session, sql: &str) -> String {
    match tag(db, s, sql).await {
        Ok(tag) => tag,
        Err(text) => {
            let field = |f: char| text.split('\0').find_map(|p| p.strip_prefix(f)).unwrap_or_default().to_string();
            format!("{} {} | {}", field('C'), field('M'), field('D'))
        }
    }
}

fn twice(constraint: &str, detail: &str) -> String {
    format!("23505 duplicate key value violates unique constraint \"{constraint}\" | Key {detail} already exists.")
}

/// Every statement that writes a row, on a table whose key's rows are in row
/// groups, wait, and are half and half; and on a row table.
#[tokio::test(flavor = "multi_thread")]
async fn a_key_is_kept_by_every_statement() {
    let _on = SWITCH.read().await;
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    for t in ["h", "c", "d", "e"] {
        let using = if t == "h" { "" } else { " USING column_only" };
        ok(&db, &mut s, &format!("CREATE TABLE {t} (a INT PRIMARY KEY, b TEXT, c NUMERIC(5,2), UNIQUE (b, c)){using}")).await;
        for (from, to) in [(1, 20), (21, 40)] {
            for i in from..=to {
                // One by one: these wait.
                ok(&db, &mut s, &format!("INSERT INTO {t} VALUES ({i}, 'x{i}', {i} * 1.25)")).await;
            }
            if t == "c" || t == "e" && to == 20 {
                move_now(&db, t).await;
            }
        }
        let (pkey, both) = (format!("{t}_pkey"), format!("{t}_b_c_key"));
        for (sql, want) in [
            ("INSERT INTO {t} VALUES (7, 'n', 1)", twice(&pkey, "(a)=(7)")),
            ("INSERT INTO {t} VALUES (41, 'x4', 5.00)", twice(&both, "(b, c)=(x4, 5.00)")),
            ("INSERT INTO {t} VALUES (41, NULL, 5), (42, NULL, 5), (43, 'x4', NULL)", "INSERT 0 3".to_string()),
            ("INSERT INTO {t} VALUES (50, 'p', 1), (50, 'q', 1)", twice(&pkey, "(a)=(50)")),
            ("INSERT INTO {t} SELECT 60 + i % 2, 'z' || i, 1 FROM generate_series(1, 3) i", twice(&pkey, "(a)=(61)")),
            ("UPDATE {t} SET a = 3 WHERE a = 4", twice(&pkey, "(a)=(3)")),
            ("UPDATE {t} SET b = 'x5', c = 6.25 WHERE a = 6", twice(&both, "(b, c)=(x5, 6.25)")),
            ("UPDATE {t} SET a = a + 100 WHERE a > 30", "UPDATE 13".to_string()),
            ("MERGE INTO {t} USING (VALUES (8), (9)) v(k) ON {t}.a = v.k WHEN MATCHED THEN UPDATE SET a = 1", twice(&pkey, "(a)=(1)")),
            (
                "MERGE INTO {t} USING (VALUES (8, 'y')) v(k, s) ON {t}.a = v.k + 1000 WHEN NOT MATCHED THEN INSERT VALUES (v.k, v.s, 2)",
                twice(&pkey, "(a)=(8)"),
            ),
            ("DELETE FROM {t} WHERE a = 7", "DELETE 1".to_string()),
            ("INSERT INTO {t} VALUES (7, 'back', 2)", "INSERT 0 1".to_string()),
            ("INSERT INTO {t} VALUES (7, 'back2', 3) ON CONFLICT DO NOTHING", "INSERT 0 0".to_string()),
            ("INSERT INTO {t} VALUES (7, 'back2', 3) ON CONFLICT (a) DO UPDATE SET b = excluded.b", "INSERT 0 1".to_string()),
            ("INSERT INTO {t} VALUES (90, 'x9', 11.25) ON CONFLICT (b, c) DO UPDATE SET c = 0", "INSERT 0 1".to_string()),
            ("INSERT INTO {t} VALUES (90, 'x10', 12.5) ON CONFLICT (a) DO NOTHING", twice(&both, "(b, c)=(x10, 12.50)")),
            ("INSERT INTO {t} VALUES (91, 'n', 1), (91, 'm', 1) ON CONFLICT (a) DO NOTHING", "INSERT 0 1".to_string()),
            ("INSERT INTO {t} SELECT a, 'w', 9 FROM {t} WHERE a < 4 ON CONFLICT (a) DO NOTHING", "INSERT 0 0".to_string()),
            ("BEGIN", "BEGIN".to_string()),
            ("INSERT INTO {t} VALUES (200, 's', 1)", "INSERT 0 1".to_string()),
            ("SAVEPOINT p", "SAVEPOINT".to_string()),
            ("INSERT INTO {t} VALUES (201, 's2', 1)", "INSERT 0 1".to_string()),
            ("ROLLBACK TO p", "ROLLBACK".to_string()),
            ("INSERT INTO {t} VALUES (201, 's3', 1)", "INSERT 0 1".to_string()),
            ("INSERT INTO {t} VALUES (200, 's4', 1)", twice(&pkey, "(a)=(200)")),
            ("ROLLBACK", "ROLLBACK".to_string()),
            ("INSERT INTO {t} VALUES (200, 's5', 1)", "INSERT 0 1".to_string()),
        ] {
            let sql = sql.replace("{t}", t);
            assert_eq!(said(&db, &mut s, &sql).await, want, "{sql}");
        }
        assert_eq!(line(&db, &mut s, &format!("SELECT a, b, c FROM {t} WHERE a = 7")).await, "7|back2|2.00", "{t}");
        assert_eq!(line(&db, &mut s, &format!("SELECT count(*), sum(a), count(b), sum(c) FROM {t}")).await, "45|2537|43|1019.00", "{t}");
        // Moved and tidied up, the keys are the same.
        if t != "h" {
            move_now(&db, t).await;
            rewrite::pass(&*stored(&db, t), false).await.unwrap();
            ok(&db, &mut s, &format!("VACUUM {t}")).await;
        }
        for (a, want) in [(141, false), (41, true), (7, false), (6, false)] {
            let got = tag(&db, &mut s, &format!("INSERT INTO {t} VALUES ({a}, 'last' || {a}, 1)")).await;
            assert_eq!(got.is_ok(), want, "{t} {a}: {got:?}");
        }
    }
}

/// Loads: every group of one is looked at before it is added, against the
/// rows there and against those of the load itself.
#[tokio::test(flavor = "multi_thread")]
async fn a_load_keeps_the_key_and_a_failed_one_leaves_nothing() {
    let _on = SWITCH.read().await;
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE lk (a BIGINT PRIMARY KEY, v TEXT) USING column_only").await;
    ok(&db, &mut s, "INSERT INTO lk SELECT g, 'v' || g FROM generate_series(1, 200000) g").await;
    assert_eq!(line(&db, &mut s, "SELECT count(*), sum(a) FROM lk").await, "200000|20000100000");
    // Below, among and above the rows there; the last of them is there.
    for (sql, key) in [
        ("INSERT INTO lk SELECT g, 'x' FROM generate_series(200001, 350000) g UNION ALL SELECT 150000, 'x'", 150_000),
        ("INSERT INTO lk SELECT 300000 + g % 149999, 'x' FROM generate_series(1, 150000) g", 300_001),
    ] {
        assert_eq!(refused(&db, &mut s, sql).await, twice("lk_pkey", &format!("(a)=({key})")), "{sql}");
        assert_eq!(one(&db, &mut s, "SELECT count(*) FROM lk").await, "200000", "{sql}");
    }
    ok(&db, &mut s, "INSERT INTO lk SELECT g, 'x' FROM generate_series(200001, 350000) g").await;
    // Deleted and loaded again, in one transaction and undone.
    ok(&db, &mut s, "BEGIN").await;
    assert_eq!(tag(&db, &mut s, "DELETE FROM lk WHERE a > 100000").await.unwrap(), "DELETE 250000");
    ok(&db, &mut s, "INSERT INTO lk SELECT g, 'y' FROM generate_series(100001, 200000) g").await;
    ok(&db, &mut s, "ROLLBACK").await;
    assert_eq!(line(&db, &mut s, "SELECT count(*), count(*) FILTER (WHERE v = 'y') FROM lk").await, "350000|0");
    assert!(refused(&db, &mut s, "INSERT INTO lk VALUES (100001, 'z')").await.starts_with("23505"));
    assert_eq!(tag(&db, &mut s, "UPDATE lk SET a = -a WHERE a % 40 = 0").await.unwrap(), "UPDATE 8750");
    ok(&db, &mut s, "INSERT INTO lk SELECT g * 40, 'again' FROM generate_series(1, 8750) g").await;
    assert_eq!(line(&db, &mut s, "SELECT count(*), count(DISTINCT a) FROM lk").await, "358750|358750");
}

/// Two sessions with one key: the second waits for how the first ends, under
/// every isolation level, whether the first adds the key or takes it away.
#[tokio::test(flavor = "multi_thread")]
async fn a_key_another_session_has_not_settled_is_waited_for() {
    let _on = SWITCH.read().await;
    let db = crate::replication::test_support::in_memory_database().await;
    let (mut a, mut b) = (session(&db), session(&db));
    ok(&db, &mut a, "CREATE TABLE wh (a INT PRIMARY KEY, v INT)").await;
    ok(&db, &mut a, "INSERT INTO wh SELECT i, i FROM generate_series(1, 500) i").await;
    ok(&db, &mut a, "CREATE TABLE wc (a INT PRIMARY KEY, v INT) USING column_only").await;
    ok(&db, &mut a, "INSERT INTO wc SELECT i, i FROM generate_series(1, 500) i").await;
    move_now(&db, "wc").await;
    let mut key = 1000;
    for t in ["wh", "wc"] {
        for level in ["READ COMMITTED", "REPEATABLE READ", "SERIALIZABLE"] {
            for (first, there, end, taken) in [
                // Added, by a row and by a load.
                ("INSERT INTO {t} VALUES ({k}, 0)", false, "COMMIT", true),
                ("INSERT INTO {t} VALUES ({k}, 0)", false, "ROLLBACK", false),
                ("INSERT INTO {t} SELECT {k} + i, 0 FROM generate_series(0, 0) i", false, "COMMIT", true),
                // Taken away.
                ("DELETE FROM {t} WHERE a = {k}", true, "COMMIT", false),
                ("DELETE FROM {t} WHERE a = {k}", true, "ROLLBACK", true),
            ] {
                // (A row table reports a row another session is deleting as a
                // duplicate at once.)
                if t == "wh" && there {
                    continue;
                }
                key += 1;
                if there {
                    ok(&db, &mut a, &format!("INSERT INTO {t} VALUES ({key}, 0)")).await;
                }
                let first = first.replace("{t}", t).replace("{k}", &key.to_string());
                ok(&db, &mut a, "BEGIN").await;
                ok(&db, &mut a, &first).await;
                ok(&db, &mut b, &format!("BEGIN ISOLATION LEVEL {level}")).await;
                let begun = std::time::Instant::now();
                let second = format!("INSERT INTO {t} VALUES ({key}, 1)");
                let (got, ()) = tokio::join!(tag(&db, &mut b, &second), async {
                    tokio::time::sleep(Duration::from_millis(200)).await;
                    ok(&db, &mut a, end).await;
                });
                let case = format!("{level}: {first}; {end}; {second}");
                assert!(begun.elapsed() >= Duration::from_millis(200), "{case}: did not wait");
                match got {
                    Ok(done) => assert!(!taken && done == "INSERT 0 1", "{case}: {done}"),
                    Err(e) => assert!(taken && e.contains("23505"), "{case}: {e}"),
                }
                ok(&db, &mut b, if taken { "ROLLBACK" } else { "COMMIT" }).await;
                assert_eq!(one(&db, &mut a, &format!("SELECT count(*) FROM {t} WHERE a = {key}")).await, "1", "{case}");
            }
        }
    }
    // A load waits too, with the rows it brought.
    ok(&db, &mut a, "BEGIN").await;
    ok(&db, &mut a, "INSERT INTO wc VALUES (5050, 0)").await;
    let (got, ()) = tokio::join!(tag(&db, &mut b, "INSERT INTO wc SELECT i, 1 FROM generate_series(5001, 5100) i"), async {
        tokio::time::sleep(Duration::from_millis(200)).await;
        ok(&db, &mut a, "ROLLBACK").await;
    });
    assert_eq!(got.unwrap(), "INSERT 0 100");
}

/// Sessions that all want the same keys beside the mover and the tidying up:
/// each key is had by one.
#[tokio::test(flavor = "multi_thread")]
async fn one_of_many_sessions_has_the_key() {
    let _on = SWITCH.read().await;
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE mk (a INT PRIMARY KEY, by_whom INT) USING column_only").await;
    let mut writers = Vec::new();
    for who in 0..4 {
        let db = db.clone();
        writers.push(tokio::spawn(async move {
            let mut s = session(&db);
            let mut had = 0;
            for i in 0..150 {
                had += usize::from(send(&db, &mut s, &format!("INSERT INTO mk VALUES ({i}, {who})")).await.is_ok());
                if i % 10 == 9 {
                    // (Its key goes on to another row, and back.)
                    let _ = send(&db, &mut s, &format!("UPDATE mk SET a = a + 1000 WHERE a = {i} AND by_whom = {who}")).await;
                    let _ = send(&db, &mut s, &format!("UPDATE mk SET a = a - 1000 WHERE a = {i} + 1000 AND by_whom = {who}")).await;
                }
            }
            had
        }));
    }
    while writers.iter().any(|w| !w.is_finished()) {
        // (A row may be in a writer's hands: tried again.)
        let _ = crate::pgwire::declared_partition_statements::analytics::move_waiting(&db, "mk").await;
        let _ = rewrite::pass(&*stored(&db, "mk"), false).await;
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    let mut had = 0;
    for w in writers {
        had += w.await.unwrap();
    }
    let answer = line(&db, &mut s, "SELECT count(*), count(DISTINCT a) FROM mk").await;
    assert_eq!(answer, format!("{had}|{had}"));
    assert!(had >= 140, "{had}");
}

/// After a restart nothing is known of the keys but what the files say.
#[tokio::test(flavor = "multi_thread")]
async fn a_key_holds_after_a_restart_and_marks_the_directory() {
    let _on = SWITCH.read().await;
    let dir = tempfile::tempdir().unwrap();
    {
        let db = on_disk(dir.path(), "keys_again").await;
        let mut s = session(&db);
        ok(&db, &mut s, "CREATE TABLE bare (a INT) USING column_only").await;
        let marked = || crate::core::database::incompat::flags(dir.path()).unwrap().iter().any(|f| f == "column_only_keys_v1");
        assert!(!marked(), "a table without a key marks nothing");
        ok(&db, &mut s, "CREATE TABLE rk (a INT PRIMARY KEY, v TEXT UNIQUE) USING column_only").await;
        assert!(marked());
        ok(&db, &mut s, "INSERT INTO rk SELECT i, 'v' || i FROM generate_series(1, 1000) i").await;
        move_now(&db, "rk").await;
        ok(&db, &mut s, "DELETE FROM rk WHERE a = 5").await;
        ok(&db, &mut s, "INSERT INTO rk VALUES (1001, 'waits')").await;
    }
    let db = on_disk(dir.path(), "keys_again").await;
    let mut s = session(&db);
    for (sql, want) in [
        ("INSERT INTO rk VALUES (4, 'new')", twice("rk_pkey", "(a)=(4)")),
        ("INSERT INTO rk VALUES (2000, 'v9')", twice("rk_v_key", "(v)=(v9)")),
        ("INSERT INTO rk VALUES (1001, 'new')", twice("rk_pkey", "(a)=(1001)")),
        ("INSERT INTO rk VALUES (5, 'v5')", "INSERT 0 1".to_string()),
        ("UPDATE rk SET a = 1 WHERE a = 1001", twice("rk_pkey", "(a)=(1)")),
    ] {
        assert_eq!(said(&db, &mut s, sql).await, want, "{sql}");
    }
}

/// A key added to a table that holds rows, and dropped again.
#[tokio::test(flavor = "multi_thread")]
async fn a_key_is_added_to_rows_that_keep_it() {
    let _on = SWITCH.read().await;
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    for t in ["ag", "aw"] {
        ok(&db, &mut s, &format!("CREATE TABLE {t} (id INT, v INT) USING column_only")).await;
        ok(&db, &mut s, &format!("INSERT INTO {t} SELECT i, i % 100 FROM generate_series(1, 1000) i")).await;
        if t == "ag" {
            move_now(&db, t).await;
        }
        // The same number in a group and beside it.
        ok(&db, &mut s, &format!("INSERT INTO {t} VALUES (7, NULL)")).await;
        for sql in ["ADD PRIMARY KEY (id)", "ADD CONSTRAINT k UNIQUE (id)", "ADD UNIQUE (v)"] {
            let e = refused(&db, &mut s, &format!("ALTER TABLE {t} {sql}")).await;
            assert!(e.starts_with("23505"), "{t}: {sql}: {e}");
        }
        assert!(refused(&db, &mut s, &format!("CREATE UNIQUE INDEX {t}_i ON {t} (id)")).await.starts_with("23505"));
        assert!(refused(&db, &mut s, &format!("CREATE INDEX {t}_i ON {t} (id)")).await.starts_with("0A000"));
        assert!(refused(&db, &mut s, &format!("CREATE UNIQUE INDEX {t}_i ON {t} ((id + 1))")).await.starts_with("0A000"));
        ok(&db, &mut s, &format!("DELETE FROM {t} WHERE id = 7 AND v IS NULL")).await;
        ok(&db, &mut s, &format!("INSERT INTO {t} VALUES (NULL, 1)")).await;
        assert!(refused(&db, &mut s, &format!("ALTER TABLE {t} ADD PRIMARY KEY (id)")).await.starts_with("23502"));
        // NULLs repeat nothing.
        ok(&db, &mut s, &format!("INSERT INTO {t} VALUES (NULL, 2)")).await;
        ok(&db, &mut s, &format!("CREATE UNIQUE INDEX {t}_i ON {t} (id)")).await;
        assert_eq!(refused(&db, &mut s, &format!("INSERT INTO {t} VALUES (7, 0)")).await, twice(&format!("{t}_i"), "(id)=(7)"));
        let e = refused(&db, &mut s, &format!("ALTER TABLE {t} ADD CONSTRAINT k UNIQUE USING INDEX {t}_i")).await;
        assert!(e.starts_with("0A000") && e.contains("ADD UNIQUE (…)"), "{t}: {e}");
        ok(&db, &mut s, &format!("DROP INDEX {t}_i")).await;
        ok(&db, &mut s, &format!("DELETE FROM {t} WHERE id IS NULL")).await;
        // Undone with its block.
        ok(&db, &mut s, "BEGIN").await;
        ok(&db, &mut s, &format!("ALTER TABLE {t} ADD PRIMARY KEY (id)")).await;
        ok(&db, &mut s, "ROLLBACK").await;
        ok(&db, &mut s, &format!("INSERT INTO {t} VALUES (NULL, 1), (7, 7)")).await;
        ok(&db, &mut s, &format!("DELETE FROM {t} WHERE id IS NULL OR v = 7 AND id = 7")).await;
        ok(&db, &mut s, &format!("ALTER TABLE {t} ADD PRIMARY KEY (id)")).await;
        assert_eq!(refused(&db, &mut s, &format!("INSERT INTO {t} VALUES (8, 0)")).await, twice(&format!("{t}_pkey"), "(id)=(8)"));
        assert!(refused(&db, &mut s, &format!("INSERT INTO {t} VALUES (NULL, 0)")).await.starts_with("23502"));
        assert_eq!(line(&db, &mut s, &format!("SELECT count(*), sum(id) FROM {t}")).await, "999|500493", "{t}");
        assert_eq!(
            line(&db, &mut s, &format!("SELECT conname, contype, pg_get_constraintdef(oid) FROM pg_constraint WHERE conrelid = '{t}'::regclass AND contype = 'p'")).await,
            format!("{t}_pkey|p|PRIMARY KEY (id)")
        );
        ok(&db, &mut s, &format!("ALTER TABLE {t} DROP CONSTRAINT {t}_pkey")).await;
        ok(&db, &mut s, &format!("INSERT INTO {t} VALUES (8, 0)")).await;
        assert_eq!(one(&db, &mut s, &format!("SELECT count(*) FROM {t} WHERE id = 8")).await, "2", "{t}");
    }
}

/// A table with more keys than are looked at together is looked at part by
/// part, and a key that is there twice is found in whichever part it falls.
#[tokio::test(flavor = "multi_thread")]
async fn a_key_is_looked_for_in_parts_of_a_large_table() {
    use crate::core::columnar::store::keys::FEW_AT_ONCE;
    let _on = SWITCH.read().await;
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE many_parts (id INT, v TEXT) USING column_only").await;
    for from in [1, 10_001, 20_001] {
        ok(&db, &mut s, &format!("INSERT INTO many_parts SELECT i, 'v' || i FROM generate_series({from}, {}) i", from + 9_999)).await;
        move_now(&db, "many_parts").await;
    }
    FEW_AT_ONCE.lock().unwrap().push(("many_parts".to_string(), 3_000, 0));
    for id in [1, 2, 3, 4, 5, 6, 7, 8, 15_000, 30_000] {
        // Far from the first, or beside it.
        ok(&db, &mut s, &format!("INSERT INTO many_parts VALUES ({id}, 'twice')")).await;
        for add in ["ADD PRIMARY KEY (id)", "ADD UNIQUE (id)"] {
            assert!(refused(&db, &mut s, &format!("ALTER TABLE many_parts {add}")).await.starts_with("23505"), "{id}: {add}");
        }
        ok(&db, &mut s, "DELETE FROM many_parts WHERE v = 'twice'").await;
    }
    ok(&db, &mut s, "INSERT INTO many_parts VALUES (30001, 'v1')").await;
    assert!(refused(&db, &mut s, "ALTER TABLE many_parts ADD UNIQUE (v)").await.starts_with("23505"));
    ok(&db, &mut s, "ALTER TABLE many_parts ADD UNIQUE (id, v)").await;
    ok(&db, &mut s, "ALTER TABLE many_parts ADD PRIMARY KEY (id)").await;
    let parts = FEW_AT_ONCE.lock().unwrap().iter().find(|(name, ..)| name == "many_parts").map(|f| f.2);
    assert!(parts > Some(1), "{parts:?}");
    assert_eq!(refused(&db, &mut s, "INSERT INTO many_parts VALUES (15000, 'n')").await, twice("many_parts_pkey", "(id)=(15000)"));
    assert_eq!(line(&db, &mut s, "SELECT count(*), sum(id) FROM many_parts").await, "30001|450045001");
}

/// A change stream is told of a table with a key what it is told of a row
/// table: the old key where the key changed, the key of a row that went, and
/// in the order in which it was done.
#[cfg(feature = "logical_replication")]
#[tokio::test(flavor = "multi_thread")]
async fn a_change_stream_is_told_the_keys() {
    use super::feature_round_tests::ok as rows;
    let _on = SWITCH.read().await;
    let dir = tempfile::tempdir().unwrap();
    let db = on_disk(dir.path(), "keys_stream").await;
    let mut s = session(&db);
    for (t, using) in [("sh", ""), ("sc", " USING column_only")] {
        ok(&db, &mut s, &format!("CREATE TABLE {t} (id INT PRIMARY KEY, v INT, w TEXT UNIQUE){using}")).await;
        ok(&db, &mut s, &format!("INSERT INTO {t} SELECT i, i, 't' || i FROM generate_series(1, 30) i")).await;
    }
    move_now(&db, "sc").await;
    rows(&db, &mut s, "SELECT pg_create_logical_replication_slot('keys_stream', 'test_decoding', true)").await;
    for t in ["sh", "sc"] {
        for sql in [
            "INSERT INTO {t} VALUES (31, 31, 'new')",
            "UPDATE {t} SET v = 100 WHERE id = 5",
            "UPDATE {t} SET id = 105 WHERE id = 6",
            "DELETE FROM {t} WHERE id = 7",
            "BEGIN",
            "DELETE FROM {t} WHERE id = 8",
            "INSERT INTO {t} VALUES (8, 0, 'again')",
            "UPDATE {t} SET v = 1 WHERE id = 8",
            "COMMIT",
            "INSERT INTO {t} VALUES (9, 0, 'up') ON CONFLICT (id) DO UPDATE SET v = excluded.v",
            "INSERT INTO {t} VALUES (10, 0, 'up') ON CONFLICT DO NOTHING",
            "SELECT id FROM {t} WHERE id = 11 FOR UPDATE",
            // Two keys change places.
            "BEGIN",
            "UPDATE {t} SET id = -1 WHERE id = 13",
            "UPDATE {t} SET id = 13 WHERE id = 14",
            "UPDATE {t} SET id = 14 WHERE id = -1",
            "COMMIT",
            "BEGIN",
            "UPDATE {t} SET v = 0",
            "ROLLBACK",
        ] {
            ok(&db, &mut s, &sql.replace("{t}", t)).await;
        }
        assert!(refused(&db, &mut s, &format!("INSERT INTO {t} VALUES (12, 0, 'no')")).await.starts_with("23505"));
        assert!(refused(&db, &mut s, &format!("UPDATE {t} SET id = 1 WHERE id = 2")).await.starts_with("23505"));
    }
    // Rows that change their place, or are written again, are no changes.
    move_now(&db, "sc").await;
    ok(&db, &mut s, "ALTER TABLE sc ALTER COLUMN v TYPE BIGINT").await;
    ok(&db, &mut s, "VACUUM FULL sc").await;
    let changes = rows(&db, &mut s, "SELECT * FROM pg_logical_slot_get_changes('keys_stream', NULL, NULL)").await;
    let told = |t: &str| -> Vec<String> {
        let head = format!("table public.{t}: ");
        changes.iter().filter_map(|r| r.get(2).cloned().flatten()).filter_map(|d| d.strip_prefix(&head).map(str::to_string)).collect()
    };
    let of = told("sc");
    assert_eq!(of, told("sh"));
    assert_eq!(of.len(), 11, "{of:?}");
    assert_eq!(of[2], "UPDATE: old-key: id[integer]:6 new-tuple: id[integer]:105 v[integer]:6 w[text]:'t6'");
    assert_eq!(of[3], "DELETE: id[integer]:7");
    rows(&db, &mut s, "SELECT pg_drop_replication_slot('keys_stream')").await;
}

/// The key goes with the table from one access method to another.
#[tokio::test(flavor = "multi_thread")]
async fn a_key_outlives_a_change_of_access_method() {
    let _on = SWITCH.read().await;
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE am (a INT PRIMARY KEY, b TEXT UNIQUE)").await;
    ok(&db, &mut s, "INSERT INTO am SELECT i, 'b' || i FROM generate_series(1, 500) i").await;
    for method in ["column_only", "heap", "column_only"] {
        ok(&db, &mut s, &format!("ALTER TABLE am SET ACCESS METHOD {method}")).await;
        for moved in [false, true] {
            if moved && method == "column_only" {
                move_now(&db, "am").await;
            }
            assert_eq!(refused(&db, &mut s, "INSERT INTO am VALUES (3, 'n')").await, twice("am_pkey", "(a)=(3)"), "{method}");
            assert_eq!(refused(&db, &mut s, "INSERT INTO am VALUES (0, 'b3')").await, twice("am_b_key", "(b)=(b3)"), "{method}");
        }
        ok(&db, &mut s, "UPDATE am SET a = a + 500 WHERE a = 4").await;
        ok(&db, &mut s, "UPDATE am SET a = a - 500 WHERE a = 504").await;
        assert_eq!(line(&db, &mut s, "SELECT count(*), sum(a) FROM am").await, "500|125250", "{method}");
    }
}

/// A partition that becomes a column-only table keeps its part of the key.
#[tokio::test(flavor = "multi_thread")]
async fn the_key_of_a_parent_holds_in_its_column_only_partitions() {
    let _on = SWITCH.read().await;
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    ok(
        &db,
        &mut s,
        "CREATE ANALYTICS TABLE pk (ts TIMESTAMPTZ NOT NULL, id INT NOT NULL, n INT, PRIMARY KEY (id, ts)) \
         WITH (partition_interval = '1 month', column_only_after = '0')",
    )
    .await;
    ok(&db, &mut s, "INSERT INTO pk SELECT TIMESTAMPTZ '2026-01-10 00:00:00+00' + (i % 2) * interval '1 month', i, 1 FROM generate_series(1, 100) i").await;
    for id in [2, 3] {
        let row = format!("(TIMESTAMPTZ '2026-0{}-10 00:00:00+00', {id}, 1)", id - 1);
        assert!(refused(&db, &mut s, &format!("INSERT INTO pk VALUES {row}")).await.starts_with("23505"), "{row}");
        ok(&db, &mut s, &format!("INSERT INTO pk AS t VALUES {row} ON CONFLICT (id, ts) DO UPDATE SET n = t.n + excluded.n")).await;
    }
    assert_eq!(line(&db, &mut s, "SELECT count(*), sum(n) FROM pk").await, "100|102");
}

/// A row is found by its key in the groups that may hold it, whatever order
/// the keys were written in, and deleted and changed there.
#[tokio::test(flavor = "multi_thread")]
async fn a_read_by_the_key_leaves_out_the_groups_without_it() {
    use crate::core::columnar::store;
    let _on = SWITCH.read().await;
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    // (The groups stay as they are written until the end.)
    let stop = rewrite::hooks::stop_at("br");
    ok(&db, &mut s, "CREATE TABLE br (a INT PRIMARY KEY, b TEXT, c INT NOT NULL, v INT, UNIQUE (b, c)) USING column_only").await;
    // Every group's keys have the range of the others'.
    for part in 0..6 {
        ok(&db, &mut s, &format!("INSERT INTO br SELECT g * 6 + {part}, 'b' || g * 6 + {part}, g, 1 FROM generate_series(0, 499) g")).await;
        move_now(&db, "br").await;
    }
    let table = stored(&db, "br");
    let seen = table.visibility_for(db.transactions.begin());
    let groups: Vec<_> = store::groups_seen(&*table, &seen).await.unwrap().into_iter().map(|(g, _)| g).collect();
    assert!(groups.len() >= 6, "{}", groups.len());
    let field = |name: &str| table.schema.fields.iter().find(|f| f.name == name).unwrap();
    let left = async |key: &[&str], cells: Vec<Vec<u8>>| {
        let key: Vec<_> = key.iter().map(|k| field(k)).collect();
        store::keys::may_hold(&*table, &key, &cells, &groups).await.unwrap().into_iter().filter(|m| *m).count()
    };
    let (mut one_key, mut two) = (0, 0);
    for a in 0..100i32 {
        one_key += left(&["a"], vec![a.to_le_bytes().to_vec()]).await;
        two += left(&["b", "c"], vec![format!("b{a}").into_bytes(), (a / 6).to_le_bytes().to_vec()]).await;
    }
    // (Sixteen bits a key: next to none is looked for in vain.)
    assert!((100..110).contains(&one_key) && (100..110).contains(&two), "{one_key} {two}");
    assert_eq!(left(&["a"], vec![99_999i32.to_le_bytes().to_vec()]).await, 0);
    for (sql, want) in [
        ("SELECT b, v FROM br WHERE a = 1234", "b1234|1"),
        ("SELECT a FROM br WHERE b = 'b1235' AND c = 205", "1235"),
        ("SELECT count(*) FROM br WHERE a = 1234 AND v = 2", "0"),
        ("SELECT count(*) FROM br WHERE a = -5", "0"),
        ("SELECT count(*) FROM br WHERE a = 99999999999", "0"),
        ("SELECT count(*) FROM br x WHERE x.a = 7 OR x.a = 8", "2"),
    ] {
        assert_eq!(line(&db, &mut s, sql).await, want, "{sql}");
    }
    assert_eq!(tag(&db, &mut s, "UPDATE br SET v = 2 WHERE a = 1234").await.unwrap(), "UPDATE 1");
    assert_eq!(tag(&db, &mut s, "DELETE FROM br WHERE a = 1235").await.unwrap(), "DELETE 1");
    assert_eq!(line(&db, &mut s, "SELECT v FROM br WHERE a = 1234").await, "2");
    assert_eq!(line(&db, &mut s, "SELECT count(*), sum(v) FROM br").await, "2999|3000");
    stop.go_on.notify_one();
}

/// A foreign key references a key: a table without one is referenced by none
/// and written without a look at any.
#[tokio::test(flavor = "multi_thread")]
async fn a_table_without_a_key_checks_none() {
    let _on = SWITCH.read().await;
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE fp (a INT) USING column_only").await;
    let e = refused(&db, &mut s, "CREATE TABLE f1 (a INT REFERENCES fp (a))").await;
    assert!(e.starts_with("42830"), "{e}");
    let table = grouped(&db, &mut s, "fg", 10).await;
    assert!(!table.has_keys());
    ok(&db, &mut s, "INSERT INTO fg VALUES (1, 1)").await;
}

/// Locks, triggers, cursors and joined writes go by the rows of a table with
/// a key as by those of one without, and answer as over a row table.
#[tokio::test(flavor = "multi_thread")]
async fn a_table_with_a_key_is_locked_and_written_like_another() {
    let _on = SWITCH.read().await;
    let db = crate::replication::test_support::in_memory_database().await;
    let (mut s, mut b) = (session(&db), session(&db));
    ok(&db, &mut s, "CREATE TABLE r5 (id INT PRIMARY KEY, t TEXT)").await;
    ok(&db, &mut s, "INSERT INTO r5 SELECT i, 't' || i FROM generate_series(1, 40) i").await;
    ok(&db, &mut s, "CREATE FUNCTION lk5f() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN NEW.v = NEW.v + 100; RETURN NEW; END $$").await;
    for t in ["l5h", "l5c"] {
        let using = if t == "l5h" { "" } else { " USING column_only" };
        ok(&db, &mut s, &format!("CREATE TABLE {t} (a INT PRIMARY KEY, v INT){using}")).await;
        ok(&db, &mut s, &format!("INSERT INTO {t} SELECT i, i FROM generate_series(1, 40) i")).await;
        if t == "l5c" {
            move_now(&db, t).await;
        }
        ok(&db, &mut s, &format!("CREATE TRIGGER tr BEFORE UPDATE ON {t} FOR EACH ROW WHEN (NEW.a = 5) EXECUTE FUNCTION lk5f()")).await;
        assert_eq!(tag(&db, &mut s, &format!("UPDATE {t} SET v = 0 WHERE a IN (5, 6)")).await.unwrap(), "UPDATE 2");
        assert_eq!(line(&db, &mut s, &format!("SELECT v FROM {t} WHERE a = 5")).await, "100", "{t}");
        assert_eq!(line(&db, &mut s, &format!("SELECT v FROM {t} WHERE a = 6")).await, "0", "{t}");
        ok(&db, &mut s, "BEGIN").await;
        ok(&db, &mut s, &format!("DECLARE c CURSOR FOR SELECT a, v FROM {t} WHERE a IN (8, 30) ORDER BY a")).await;
        assert_eq!(line(&db, &mut s, "FETCH 1 FROM c").await, "8|8");
        assert_eq!(tag(&db, &mut s, &format!("UPDATE {t} SET v = 80 WHERE CURRENT OF c")).await.unwrap(), "UPDATE 1");
        assert_eq!(line(&db, &mut s, "FETCH 1 FROM c").await, "30|30");
        assert_eq!(tag(&db, &mut s, &format!("DELETE FROM {t} WHERE CURRENT OF c")).await.unwrap(), "DELETE 1");
        ok(&db, &mut s, "COMMIT").await;
        for (sql, want) in [
            ("UPDATE {t} x SET v = r.id * 2 FROM r5 r WHERE r.id = x.a AND x.a IN (9, 31)", "UPDATE 2"),
            (
                "MERGE INTO {t} x USING (VALUES (9, 1), (99, 2)) s(a, v) ON x.a = s.a \
                 WHEN MATCHED THEN UPDATE SET v = s.v WHEN NOT MATCHED THEN INSERT VALUES (s.a, s.v)",
                "MERGE 2",
            ),
            ("DELETE FROM {t} x USING r5 r WHERE r.id = x.a AND r.t = 't12'", "DELETE 1"),
        ] {
            assert_eq!(tag(&db, &mut s, &sql.replace("{t}", t)).await.unwrap(), want, "{t}: {sql}");
        }
        assert_eq!(line(&db, &mut s, &format!("SELECT count(*), sum(a), sum(v) FROM {t}")).await, "39|877|964", "{t}");
        // A lock, alone and in a join, holds the row and no other.
        for lock in ["SELECT a FROM {t} WHERE a = 3 FOR UPDATE", "SELECT x.a FROM {t} x JOIN r5 r ON r.id = x.a WHERE r.t = 't3' FOR UPDATE OF x"] {
            ok(&db, &mut s, "BEGIN").await;
            assert_eq!(line(&db, &mut s, &lock.replace("{t}", t)).await, "3", "{t}: {lock}");
            let e = refused(&db, &mut b, &format!("SELECT a FROM {t} WHERE a = 3 FOR UPDATE NOWAIT")).await;
            assert!(e.starts_with("55P03"), "{t}: {lock}: {e}");
            let skipped = format!("SELECT z.a FROM (SELECT a FROM {t} WHERE a IN (3, 4) FOR UPDATE SKIP LOCKED) z");
            assert_eq!(line(&db, &mut b, &skipped).await, "4", "{t}: {lock}");
            ok(&db, &mut s, "COMMIT").await;
        }
        // The lock wrote the row again: its key is held once.
        assert_eq!(refused(&db, &mut s, &format!("INSERT INTO {t} VALUES (3, 0)")).await, twice(&format!("{t}_pkey"), "(a)=(3)"));
        assert_eq!(line(&db, &mut s, &format!("SELECT count(*), sum(v) FROM {t} WHERE a = 3")).await, "1|3", "{t}");
    }
}

/// The catalogue tells of the keys as of a row table's.
#[tokio::test(flavor = "multi_thread")]
async fn the_catalogue_has_the_keys() {
    let _on = SWITCH.read().await;
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE ck (a INT PRIMARY KEY, b TEXT, c INT NOT NULL, UNIQUE (b, c)) USING column_only").await;
    ok(&db, &mut s, "CREATE UNIQUE INDEX ck_u ON ck (c)").await;
    for (sql, want) in [
        (
            "SELECT string_agg(conname || ' ' || contype || ' ' || pg_get_constraintdef(oid), '; ' ORDER BY conname) FROM pg_constraint \
             WHERE conrelid = 'ck'::regclass AND contype IN ('p', 'u')",
            "ck_b_c_key u UNIQUE (b, c); ck_pkey p PRIMARY KEY (a)",
        ),
        ("SELECT indisunique, indisprimary, indkey FROM pg_index WHERE indexrelid = 'ck_pkey'::regclass", "t|t|1"),
        ("SELECT indisunique, indisprimary, indkey FROM pg_index WHERE indexrelid = 'ck_b_c_key'::regclass", "t|f|2 3"),
        ("SELECT pg_get_indexdef('ck_u'::regclass)", "CREATE UNIQUE INDEX ck_u ON public.ck USING btree (c)"),
        ("SELECT count(*) FROM information_schema.table_constraints WHERE table_name = 'ck' AND constraint_type IN ('PRIMARY KEY', 'UNIQUE')", "2"),
        ("SELECT column_name FROM information_schema.key_column_usage WHERE constraint_name = 'ck_b_c_key' AND ordinal_position = 2", "c"),
        ("SELECT amname FROM pg_class c JOIN pg_am a ON a.oid = c.relam WHERE c.relname = 'ck'", "column_only"),
    ] {
        assert_eq!(line(&db, &mut s, sql).await, want, "{sql}");
    }
}

/// With row security: a key is kept against every row, and an upsert meets
/// the policies of the row it conflicts with. PostgreSQL 18.7's answers.
#[tokio::test(flavor = "multi_thread")]
async fn a_key_is_kept_with_row_security() {
    let _on = SWITCH.read().await;
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE ROLE ck_w").await;
    let twice = "23505 duplicate key value violates unique constraint \"kp_pkey\" | ";
    for grouped in [false, true] {
        ok(&db, &mut s, "CREATE TABLE kp (id INT PRIMARY KEY, who TEXT, v INT) USING column_only").await;
        ok(&db, &mut s, "INSERT INTO kp VALUES (1, 'ck_w', 1), (2, 'other', 2), (3, 'ck_w', 3)").await;
        if grouped {
            move_now(&db, "kp").await;
        }
        for sql in [
            "GRANT ALL ON kp TO ck_w",
            "ALTER TABLE kp ENABLE ROW LEVEL SECURITY",
            "CREATE POLICY kp_own ON kp USING (who = current_user) WITH CHECK (who = current_user)",
        ] {
            ok(&db, &mut s, sql).await;
        }
        let superuser = std::mem::replace(
            &mut s.state.principal,
            Principal { name: "ck_w".to_string(), superuser: false, authenticated: true },
        );
        for (sql, want) in [
            ("INSERT INTO kp VALUES (1, 'ck_w', 9)", twice),
            ("INSERT INTO kp VALUES (2, 'ck_w', 9)", twice),
            ("INSERT INTO kp VALUES (2, 'ck_w', 9) ON CONFLICT DO NOTHING", "INSERT 0 0"),
            ("INSERT INTO kp VALUES (1, 'ck_w', 9) ON CONFLICT (id) DO UPDATE SET v = excluded.v", "INSERT 0 1"),
            (
                "INSERT INTO kp VALUES (2, 'ck_w', 9) ON CONFLICT (id) DO UPDATE SET v = excluded.v",
                "42501 new row violates row-level security policy (USING expression) for table \"kp\" | ",
            ),
            ("INSERT INTO kp VALUES (4, 'ck_w', 4) ON CONFLICT (id) DO UPDATE SET v = excluded.v", "INSERT 0 1"),
            ("UPDATE kp SET id = 2 WHERE id = 3", twice),
            ("DELETE FROM kp WHERE id = 3", "DELETE 1"),
        ] {
            assert_eq!(said(&db, &mut s, sql).await, want, "{sql}, {grouped}");
        }
        assert_eq!(line(&db, &mut s, "SELECT count(*) FROM kp WHERE id = 2").await, "0", "{grouped}");
        s.state.principal = superuser;
        let all = "SELECT string_agg(id || ':' || who || ':' || v, ' ' ORDER BY id) FROM kp";
        assert_eq!(line(&db, &mut s, all).await, "1:ck_w:9 2:other:2 4:ck_w:4", "{grouped}");
        ok(&db, &mut s, "DROP TABLE kp").await;
    }
}

/// Upserts of the same rows from several sessions, with a trigger and with
/// a policy: each waits for the row and counts on from what it finds there,
/// as in a row table and in PostgreSQL. In REPEATABLE READ one that comes
/// second is refused.
#[tokio::test(flavor = "multi_thread")]
async fn upserts_with_triggers_or_policies_wait_for_the_row() {
    let _on = SWITCH.read().await;
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE ROLE up_w").await;
    ok(&db, &mut s, "CREATE FUNCTION up_f() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN NEW.seen = NEW.seen + 1; RETURN NEW; END $$").await;
    for (kind, using) in [("heap", ""), ("only", " USING column_only")] {
        for with in ["trigger", "policy"] {
            let t = format!("up_{kind}_{with}");
            ok(&db, &mut s, &format!("CREATE TABLE {t} (id INT PRIMARY KEY, n INT, seen INT){using}")).await;
            ok(&db, &mut s, &format!("INSERT INTO {t} SELECT i, 0, 0 FROM generate_series(1, 200) i")).await;
            if kind == "only" {
                move_now(&db, &t).await;
            }
            if with == "trigger" {
                ok(&db, &mut s, &format!("CREATE TRIGGER up BEFORE UPDATE ON {t} FOR EACH ROW EXECUTE FUNCTION up_f()")).await;
            } else {
                ok(&db, &mut s, &format!("GRANT ALL ON {t} TO up_w")).await;
                ok(&db, &mut s, &format!("ALTER TABLE {t} ENABLE ROW LEVEL SECURITY")).await;
                ok(&db, &mut s, &format!("CREATE POLICY up ON {t} USING (id > 0) WITH CHECK (id > 0)")).await;
            }
            let as_writer = |s: &mut Session| {
                if with == "policy" {
                    s.state.principal = Principal { name: "up_w".to_string(), superuser: false, authenticated: true };
                }
            };
            let mut writers = Vec::new();
            for w in 0..4 {
                let (db, t) = (db.clone(), t.clone());
                let mut s = session(&db);
                as_writer(&mut s);
                writers.push(tokio::spawn(async move {
                    for i in 0..30 {
                        // Two rows that are there and one that the first makes.
                        let id = [1, 2, 500][(i + w) % 3];
                        let sql = format!("INSERT INTO {t} AS x VALUES ({id}, 1, 0) ON CONFLICT (id) DO UPDATE SET n = x.n + excluded.n");
                        assert_eq!(said(&db, &mut s, &sql).await, "INSERT 0 1", "{sql}");
                    }
                }));
            }
            for w in writers {
                w.await.unwrap();
            }
            let sum = format!("SELECT sum(n), sum(seen), count(*) FROM {t}");
            // (The one insert fires no `UPDATE` trigger.)
            let want = if with == "trigger" { "120|119|201" } else { "120|0|201" };
            assert_eq!(line(&db, &mut s, &sum).await, want, "{t}");

            // One that has changed the row and not ended.
            let mut b = session(&db);
            as_writer(&mut b);
            for (level, end, want) in [
                ("READ COMMITTED", "COMMIT", "INSERT 0 1"),
                ("READ COMMITTED", "ROLLBACK", "INSERT 0 1"),
                ("REPEATABLE READ", "COMMIT", "40001"),
            ] {
                ok(&db, &mut b, &format!("BEGIN ISOLATION LEVEL {level}")).await;
                ok(&db, &mut b, &format!("SELECT count(*) FROM {t}")).await;
                ok(&db, &mut s, "BEGIN").await;
                ok(&db, &mut s, &format!("UPDATE {t} SET n = 1000 WHERE id = 7")).await;
                let sql = format!("INSERT INTO {t} AS x VALUES (7, 1, 0) ON CONFLICT (id) DO UPDATE SET n = x.n + excluded.n");
                let begun = std::time::Instant::now();
                let (got, ()) = tokio::join!(said(&db, &mut b, &sql), async {
                    tokio::time::sleep(Duration::from_millis(200)).await;
                    ok(&db, &mut s, end).await;
                });
                let case = format!("{t}, {level}, {end}: {got}");
                assert!(begun.elapsed() >= Duration::from_millis(200), "{case}: did not wait");
                assert!(got.starts_with(want), "{case}");
                ok(&db, &mut b, if want == "40001" { "ROLLBACK" } else { "COMMIT" }).await;
                let n = one(&db, &mut s, &format!("SELECT n FROM {t} WHERE id = 7")).await;
                assert_eq!(n, if want == "40001" { "1000" } else if end == "COMMIT" { "1001" } else { "1002" }, "{case}");
            }
        }
    }
}

/// `UPDATE`, `DELETE` and `MERGE` of rows another session has changed and not
/// ended, on a table with a row trigger and on one with a policy: each waits,
/// and goes on from what it finds there. Counted up by several sessions, no
/// step is lost and none is refused.
#[tokio::test(flavor = "multi_thread")]
async fn writes_with_triggers_or_policies_wait_for_the_row() {
    let _on = SWITCH.read().await;
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE ROLE wt_w").await;
    ok(&db, &mut s, "CREATE TABLE wt_s (id INT PRIMARY KEY, d INT)").await;
    ok(&db, &mut s, "INSERT INTO wt_s VALUES (1, 1), (2, 1), (7, 1)").await;
    ok(&db, &mut s, "GRANT ALL ON wt_s TO wt_w").await;
    ok(&db, &mut s, "CREATE FUNCTION wt_f() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN IF TG_OP = 'DELETE' THEN RETURN OLD; END IF; RETURN NEW; END $$").await;
    for key in [" PRIMARY KEY", ""] {
        for with in ["trigger", "policy"] {
            let t = format!("wt_{with}{}", key.len());
            ok(&db, &mut s, &format!("CREATE TABLE {t} (id INT{key}, n INT) USING column_only")).await;
            ok(&db, &mut s, &format!("INSERT INTO {t} SELECT i, 0 FROM generate_series(1, 200) i")).await;
            move_now(&db, &t).await;
            if with == "trigger" {
                ok(&db, &mut s, &format!("CREATE TRIGGER wt BEFORE UPDATE OR DELETE ON {t} FOR EACH ROW EXECUTE FUNCTION wt_f()")).await;
            } else {
                ok(&db, &mut s, &format!("GRANT ALL ON {t} TO wt_w")).await;
                ok(&db, &mut s, &format!("ALTER TABLE {t} ENABLE ROW LEVEL SECURITY")).await;
                ok(&db, &mut s, &format!("CREATE POLICY wt ON {t} USING (id > 0) WITH CHECK (id > 0)")).await;
            }
            let as_writer = |s: &mut Session| {
                if with == "policy" {
                    s.state.principal = Principal { name: "wt_w".to_string(), superuser: false, authenticated: true };
                }
            };
            let steps = |t: &str, id: usize| {
                [
                    format!("UPDATE {t} SET n = n + 1 WHERE id = {id}"),
                    format!("UPDATE {t} SET n = n + d FROM wt_s WHERE wt_s.id = {t}.id AND wt_s.id = {id}"),
                    format!("MERGE INTO {t} USING (SELECT * FROM wt_s WHERE id = {id}) x ON x.id = {t}.id WHEN MATCHED THEN UPDATE SET n = {t}.n + x.d"),
                ]
            };
            let mut writers = Vec::new();
            for w in 0..4 {
                let (db, t) = (db.clone(), t.clone());
                let mut s = session(&db);
                as_writer(&mut s);
                writers.push(tokio::spawn(async move {
                    for i in 0..24 {
                        let sql = &steps(&t, 1 + i % 2)[(i + w) % 3];
                        let got = said(&db, &mut s, sql).await;
                        assert!(got.ends_with(" 1"), "{sql}: {got}");
                    }
                }));
            }
            for w in writers {
                w.await.unwrap();
            }
            assert_eq!(line(&db, &mut s, &format!("SELECT sum(n), count(*) FROM {t}")).await, "96|200", "{t}");

            let mut b = session(&db);
            as_writer(&mut b);
            let mut cases: Vec<(String, &str, &str, i64)> = Vec::new();
            for sql in steps(&t, 7) {
                cases.push((sql.clone(), "READ COMMITTED", "COMMIT", 1001));
                cases.push((sql.clone(), "READ COMMITTED", "ROLLBACK", 1));
                cases.push((sql, "REPEATABLE READ", "COMMIT", -1));
            }
            for (sql, level, end, want) in cases {
                ok(&db, &mut s, &format!("UPDATE {t} SET n = 0 WHERE id = 7")).await;
                ok(&db, &mut b, &format!("BEGIN ISOLATION LEVEL {level}")).await;
                ok(&db, &mut b, &format!("SELECT count(*) FROM {t}")).await;
                ok(&db, &mut s, "BEGIN").await;
                ok(&db, &mut s, &format!("UPDATE {t} SET n = 1000 WHERE id = 7")).await;
                let begun = std::time::Instant::now();
                let (got, ()) = tokio::join!(said(&db, &mut b, &sql), async {
                    tokio::time::sleep(Duration::from_millis(200)).await;
                    ok(&db, &mut s, end).await;
                });
                let case = format!("{sql}, {level}, {end}: {got}");
                assert!(begun.elapsed() >= Duration::from_millis(200), "{case}: did not wait");
                if want < 0 {
                    assert!(got.starts_with("40001"), "{case}");
                    ok(&db, &mut b, "ROLLBACK").await;
                } else {
                    assert!(got.ends_with(" 1"), "{case}");
                    ok(&db, &mut b, "COMMIT").await;
                    assert_eq!(one(&db, &mut s, &format!("SELECT n FROM {t} WHERE id = 7")).await, want.to_string(), "{case}");
                }
            }

            // One whose condition the row no longer meets leaves it.
            for (sql, want) in [
                (format!("DELETE FROM {t} WHERE id = 7 AND n = 0"), "DELETE 0"),
                (format!("DELETE FROM {t} USING wt_s WHERE wt_s.id = {t}.id AND {t}.id = 7 AND n = 0"), "DELETE 0"),
                (format!("MERGE INTO {t} USING wt_s x ON x.id = {t}.id WHEN MATCHED AND n = 0 AND x.id = 7 THEN DELETE"), "MERGE 0"),
                (format!("DELETE FROM {t} WHERE id = 7"), "DELETE 1"),
            ] {
                ok(&db, &mut s, &format!("UPDATE {t} SET n = 0 WHERE id = 7")).await;
                ok(&db, &mut s, "BEGIN").await;
                ok(&db, &mut s, &format!("UPDATE {t} SET n = 5 WHERE id = 7")).await;
                let (got, ()) = tokio::join!(said(&db, &mut b, &sql), async {
                    tokio::time::sleep(Duration::from_millis(200)).await;
                    ok(&db, &mut s, "COMMIT").await;
                });
                assert_eq!(got, want, "{sql}");
            }
            assert_eq!(one(&db, &mut s, &format!("SELECT count(*) FROM {t}")).await, "199");
        }
    }
}

/// A triggered write whose `SET` or `WHERE` calls a function that reads a
/// table: its rows are locked apart from the search. Where the row executor may
/// not read the table no row is locked, and the write goes on as it did.
#[tokio::test(flavor = "multi_thread")]
async fn a_triggered_write_that_calls_a_function_locks_its_rows() {
    let _on = SWITCH.read().await;
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    for sql in [
        "CREATE TABLE cf_o (id INT PRIMARY KEY, w INT)",
        "INSERT INTO cf_o VALUES (1, 10), (2, 20)",
        "CREATE TABLE cf (id INT, n INT) USING column_only",
        "INSERT INTO cf VALUES (1, 0), (2, 0), (3, 0)",
        "CREATE FUNCTION cf_sql(int) RETURNS int LANGUAGE sql AS 'SELECT w FROM cf_o WHERE id = $1'",
        "CREATE FUNCTION cf_pl(int) RETURNS int LANGUAGE plpgsql AS $$ DECLARE r int; BEGIN SELECT w INTO r FROM cf_o WHERE id = $1; RETURN r; END $$",
        "CREATE FUNCTION cf_t() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN IF TG_OP = 'DELETE' THEN RETURN OLD; END IF; RETURN NEW; END $$",
        "CREATE TRIGGER cf_t BEFORE UPDATE OR DELETE ON cf FOR EACH ROW EXECUTE FUNCTION cf_t()",
    ] {
        ok(&db, &mut s, sql).await;
    }
    move_now(&db, "cf").await;
    let rows = "SELECT string_agg(id || ':' || n, ',' ORDER BY id) FROM cf";
    for (sql, tag, want) in [
        ("UPDATE cf SET n = cf_sql(id) WHERE id = 1", "UPDATE 1", "1:10,2:0,3:0"),
        ("UPDATE cf SET n = cf_pl(id) WHERE id = 2", "UPDATE 1", "1:10,2:20,3:0"),
        ("UPDATE cf SET n = n + 1 WHERE cf_pl(id) = 20", "UPDATE 1", "1:10,2:21,3:0"),
        ("DELETE FROM cf WHERE cf_sql(id) = 10", "DELETE 1", "2:21,3:0"),
    ] {
        assert_eq!(said(&db, &mut s, sql).await, tag, "{sql}");
        assert_eq!(one(&db, &mut s, rows).await, want, "{sql}");
    }
    let locked = || db.schema_view("cf").is_some_and(|view| super::trigger_exec::locked_by_values(view.schema()));
    assert!(locked());
    let refused = crate::core::columnar::exec::fallback::refused_for_tests;
    refused().lock().unwrap().insert("cf".to_string());
    assert!(!locked());
    refused().lock().unwrap().remove("cf");
}

/// A key over a column that was added with a `DEFAULT`: the row groups there
/// before have its value in memory alone, and hold their keys as others do.
#[tokio::test(flavor = "multi_thread")]
async fn a_key_over_a_column_added_with_a_default_is_kept() {
    let _on = SWITCH.read().await;
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    for t in ["dh", "dc"] {
        let using = if t == "dh" { "" } else { " USING column_only" };
        ok(&db, &mut s, &format!("CREATE TABLE {t} (a INT){using}")).await;
        ok(&db, &mut s, &format!("INSERT INTO {t} SELECT g FROM generate_series(1, 50) g")).await;
        if t == "dc" {
            move_now(&db, t).await;
        }
        ok(&db, &mut s, &format!("ALTER TABLE {t} ADD COLUMN z INT DEFAULT 5")).await;
        assert!(refused(&db, &mut s, &format!("ALTER TABLE {t} ADD UNIQUE (z)")).await.starts_with("23505"), "{t}");
        ok(&db, &mut s, &format!("ALTER TABLE {t} ADD CONSTRAINT {t}_u UNIQUE (a, z)")).await;
        let name = format!("{t}_u");
        for (sql, want) in [
            ("INSERT INTO {t} (a) VALUES (7)", twice(&name, "(a, z)=(7, 5)")),
            ("INSERT INTO {t} VALUES (7, 6)", "INSERT 0 1".to_string()),
            ("INSERT INTO {t} VALUES (7, NULL), (7, NULL)", "INSERT 0 2".to_string()),
            ("UPDATE {t} SET z = 5 WHERE a = 7 AND z = 6", twice(&name, "(a, z)=(7, 5)")),
            ("INSERT INTO {t} (a) VALUES (7) ON CONFLICT (a, z) DO NOTHING", "INSERT 0 0".to_string()),
            ("DELETE FROM {t} WHERE a = 7 AND z = 5", "DELETE 1".to_string()),
            ("INSERT INTO {t} (a) VALUES (7)", "INSERT 0 1".to_string()),
        ] {
            let sql = sql.replace("{t}", t);
            assert_eq!(said(&db, &mut s, &sql).await, want, "{sql}");
        }
        assert_eq!(line(&db, &mut s, &format!("SELECT count(*), sum(a), sum(z) FROM {t}")).await, "53|1296|256", "{t}");
    }
}
