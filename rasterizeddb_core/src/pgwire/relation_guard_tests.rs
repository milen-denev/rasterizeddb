//! The check made as a relation is opened (`core::rights`), met by whole
//! statements.
//!
//! `pass_over` makes the checks of a statement's text say nothing of one
//! table, so what refuses it here is the open. The other half runs what a
//! role may do, which the open must not refuse.

use super::owner_tests::{Session, ok, send, session};
use super::roles_tests::{act_as, first_cell, refused, roles};
use super::*;
use crate::core::rights::test_hooks::pass_over;

async fn db() -> Arc<Database> {
    crate::replication::test_support::in_memory_database().await
}

/// `worker`, who may make tables and owns `mine`, and the superuser's table
/// `kept`, of which the checks made of a text say nothing.
async fn with_kept(kept: &str) -> (Arc<Database>, Session) {
    let db = db().await;
    let mut s = session(&db);
    roles(&db, &mut s, &["worker"]).await;
    ok(&db, &mut s, "GRANT CREATE ON SCHEMA public TO worker").await;
    ok(&db, &mut s, &format!("CREATE TABLE {kept} (id INT PRIMARY KEY, n INT)")).await;
    ok(&db, &mut s, &format!("INSERT INTO {kept} VALUES (1, 10), (2, 20)")).await;
    act_as(&mut s, Some("worker"));
    ok(&db, &mut s, "CREATE TABLE mine (id INT PRIMARY KEY, n INT)").await;
    ok(&db, &mut s, "INSERT INTO mine VALUES (1, 1), (2, 2)").await;
    act_as(&mut s, None);
    pass_over(kept);
    (db, s)
}

/// Every shape of statement that reads or writes a table is refused it as it
/// is opened, and runs once the role is given the right.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_relation_no_check_allowed_is_refused_as_it_is_opened() {
    const K: &str = "guard_kept_a";
    let (db, mut s) = with_kept(K).await;
    let statements: Vec<String> = [
        "SELECT * FROM {k}",
        "SELECT id FROM {k} WHERE id = 1",
        "SELECT count(*) FROM {k}",
        "SELECT n, count(*) FROM {k} GROUP BY n ORDER BY n",
        "SELECT m.id FROM mine m JOIN {k} h ON h.id = m.id",
        "SELECT m.id, h.n FROM mine m LEFT JOIN {k} h ON h.id = m.id ORDER BY m.id",
        "SELECT id FROM mine WHERE id IN (SELECT id FROM {k})",
        "SELECT id FROM mine m WHERE EXISTS (SELECT 1 FROM {k} h WHERE h.id = m.id)",
        "SELECT (SELECT max(n) FROM {k})",
        "WITH w AS (SELECT * FROM {k}) SELECT * FROM w",
        "SELECT * FROM (SELECT id FROM {k}) d",
        "SELECT id FROM mine UNION ALL SELECT id FROM {k}",
        "INSERT INTO mine SELECT id + 100, n FROM {k}",
        "INSERT INTO {k} VALUES (3, 30)",
        "UPDATE {k} SET n = 11 WHERE id = 1",
        "UPDATE mine SET n = h.n FROM {k} h WHERE h.id = mine.id",
        "UPDATE {k} SET n = m.n FROM mine m WHERE m.id = {k}.id",
        "DELETE FROM mine USING {k} h WHERE h.id = mine.id AND h.id = 2",
        "DELETE FROM {k} WHERE id = 3",
        "EXPLAIN ANALYZE SELECT * FROM {k}",
        "CREATE TABLE copied AS SELECT * FROM {k}",
    ]
    .iter()
    .map(|sql| sql.replace("{k}", K))
    .collect();
    act_as(&mut s, Some("worker"));
    for sql in &statements {
        let e = refused(&db, &mut s, sql).await;
        assert!(e.contains("42501"), "{sql}: {e}");
    }
    // Nothing was written on the way.
    act_as(&mut s, None);
    assert_eq!(ok(&db, &mut s, &format!("SELECT id FROM {K} WHERE (id = 1 AND n = 10) OR (id = 2 AND n = 20)")).await, 2);
    assert_eq!(ok(&db, &mut s, "SELECT id FROM mine WHERE id = n").await, 2);
    // A superuser is asked nothing, and a role with the right is let through.
    ok(&db, &mut s, &format!("SELECT * FROM {K}")).await;
    ok(&db, &mut s, &format!("GRANT SELECT, INSERT, UPDATE, DELETE ON {K} TO worker")).await;
    act_as(&mut s, Some("worker"));
    for sql in &statements {
        ok(&db, &mut s, sql).await;
    }
}

/// A right to write by one verb is none to write by another.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn each_verb_is_asked_for_by_itself() {
    const K: &str = "guard_kept_b";
    let (db, mut s) = with_kept(K).await;
    ok(&db, &mut s, &format!("GRANT SELECT, INSERT ON {K} TO worker")).await;
    act_as(&mut s, Some("worker"));
    ok(&db, &mut s, &format!("INSERT INTO {K} VALUES (3, 30)")).await;
    ok(&db, &mut s, &format!("INSERT INTO {K} VALUES (3, 31) ON CONFLICT (id) DO NOTHING")).await;
    for sql in [
        format!("UPDATE {K} SET n = 0"),
        format!("DELETE FROM {K}"),
        format!("DELETE FROM {K} USING mine WHERE mine.id = {K}.id"),
        format!("INSERT INTO {K} VALUES (3, 32) ON CONFLICT (id) DO UPDATE SET n = 0"),
        format!("ALTER TABLE {K} ADD COLUMN x INT"),
    ] {
        let e = refused(&db, &mut s, &sql).await;
        assert!(e.contains("42501"), "{sql}: {e}");
    }
    act_as(&mut s, None);
    assert_eq!(ok(&db, &mut s, &format!("SELECT * FROM {K} WHERE n >= 10")).await, 3);
}

/// Statements that run from what an earlier run of them taught
/// (`execute_watched`), and those a function, a `DO` block or a cursor runs.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn repeated_and_nested_statements_are_asked_each_time() {
    const K: &str = "guard_kept_c";
    let (db, mut s) = with_kept(K).await;
    ok(&db, &mut s, &format!("GRANT SELECT, UPDATE ON {K} TO worker")).await;
    act_as(&mut s, Some("worker"));
    let read = format!("SELECT n FROM {K} WHERE id = 1");
    let write = format!("UPDATE {K} SET n = 10 WHERE id = 1");
    for _ in 0..5 {
        super::roles_tests::watched(&db, &mut s, &read).await.unwrap();
        super::roles_tests::watched(&db, &mut s, &write).await.unwrap();
    }
    act_as(&mut s, None);
    ok(&db, &mut s, &format!("REVOKE SELECT, UPDATE ON {K} FROM worker")).await;
    act_as(&mut s, Some("worker"));
    for _ in 0..5 {
        for sql in [&read, &write] {
            let e = super::roles_tests::watched(&db, &mut s, sql).await.expect_err(sql);
            assert!(e.contains("42501"), "{sql}: {e}");
        }
    }
    ok(&db, &mut s, &format!("PREPARE again AS SELECT n FROM {K}")).await;
    for sql in ["EXECUTE again".to_string(), format!("DO $$ BEGIN UPDATE {K} SET n = 0; END $$")] {
        let e = refused(&db, &mut s, &sql).await;
        assert!(e.contains("42501"), "{sql}: {e}");
    }
    act_as(&mut s, None);
    assert_eq!(ok(&db, &mut s, &format!("SELECT id FROM {K} WHERE n = 10")).await, 1);
}

/// A table whose policies hold the role is not opened for a statement whose
/// text was not held to them.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_table_under_policies_is_not_opened_without_them() {
    const K: &str = "guard_kept_d";
    let db = db().await;
    let mut s = session(&db);
    roles(&db, &mut s, &["worker", "auditor"]).await;
    for sql in [
        format!("CREATE TABLE {K} (id INT PRIMARY KEY, who TEXT)"),
        format!("INSERT INTO {K} VALUES (1, 'worker'), (2, 'other')"),
        format!("GRANT SELECT, UPDATE, DELETE ON {K} TO worker, auditor"),
        "ALTER ROLE auditor BYPASSRLS".to_string(),
        format!("ALTER TABLE {K} ENABLE ROW LEVEL SECURITY"),
        format!("CREATE POLICY own ON {K} USING (who = current_user)"),
        "CREATE TABLE open_t (id INT PRIMARY KEY)".to_string(),
        "INSERT INTO open_t VALUES (1)".to_string(),
        "GRANT SELECT ON open_t TO worker".to_string(),
    ] {
        ok(&db, &mut s, &sql).await;
    }
    act_as(&mut s, Some("worker"));
    assert_eq!(ok(&db, &mut s, &format!("SELECT id FROM {K}")).await, 1);
    pass_over(K);
    for sql in [
        format!("SELECT id FROM {K}"),
        format!("SELECT o.id FROM open_t o JOIN {K} k ON k.id = o.id"),
        format!("UPDATE {K} SET who = 'x'"),
        format!("DELETE FROM {K}"),
    ] {
        let e = refused(&db, &mut s, &sql).await;
        assert!(e.contains("42501"), "{sql}: {e}");
    }
    assert_eq!(ok(&db, &mut s, "SELECT id FROM open_t").await, 1, "a table with none is read as before");
    act_as(&mut s, Some("auditor"));
    assert_eq!(ok(&db, &mut s, &format!("SELECT id FROM {K}")).await, 2, "exempt from them");
}

/// An owner's migration, by itself and in a block, with a key each way
/// between its tables.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_owners_migration_runs() {
    let db = db().await;
    let mut s = session(&db);
    roles(&db, &mut s, &["app"]).await;
    ok(&db, &mut s, "GRANT CREATE ON SCHEMA public TO app").await;
    act_as(&mut s, Some("app"));
    for block in [false, true] {
        if block {
            ok(&db, &mut s, "BEGIN").await;
        }
        for sql in [
            "CREATE TABLE par (id SERIAL PRIMARY KEY, name VARCHAR(20) NOT NULL, price NUMERIC(10,2) DEFAULT 1)",
            "CREATE TABLE chi (id BIGSERIAL PRIMARY KEY, par_id INT REFERENCES par (id) ON DELETE CASCADE, doc JSONB)",
            "INSERT INTO par (name) VALUES ('a'), ('b')",
            "INSERT INTO chi (par_id, doc) VALUES (1, '{\"a\": 1}'), (2, '{\"b\": {\"c\": 2}}')",
            "ALTER TABLE par ADD COLUMN extra INT NOT NULL DEFAULT 5",
            "ALTER TABLE par ADD CONSTRAINT price_ok CHECK (price > 0)",
            "ALTER TABLE par ALTER COLUMN price TYPE NUMERIC(12,2)",
            "ALTER TABLE par RENAME COLUMN extra TO more",
            "CREATE INDEX par_name ON par (name)",
            "CREATE UNIQUE INDEX par_name_more ON par (name, more)",
            "UPDATE chi SET doc = '{\"d\": 3}' WHERE id = 1",
            "SELECT doc FROM chi",
            "DELETE FROM par WHERE id = 2",
            "ALTER TABLE par RENAME TO parent",
            "INSERT INTO parent (name) VALUES ('c')",
            "SELECT c.id FROM chi c JOIN parent p ON p.id = c.par_id",
            "DROP INDEX par_name",
            "DROP INDEX par_name_more",
            "ALTER TABLE parent DROP COLUMN more",
            "TRUNCATE parent CASCADE",
            "DROP TABLE chi",
            "DROP TABLE parent CASCADE",
        ] {
            ok(&db, &mut s, sql).await;
        }
        if block {
            ok(&db, &mut s, "COMMIT").await;
        }
    }
    let e = send(&db, &mut s, "SELECT * FROM parent").await.expect_err("dropped");
    assert!(e.contains("42P01"), "{e}");
}

/// What a role reaches by another's right: the other side of a key, a view,
/// a function, a trigger's.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn what_is_lent_is_opened() {
    let db = db().await;
    let mut s = session(&db);
    roles(&db, &mut s, &["maker", "user_r"]).await;
    for sql in [
        "GRANT CREATE ON SCHEMA public TO maker, user_r",
        "CREATE TABLE sup (id INT PRIMARY KEY, n INT)",
        "INSERT INTO sup VALUES (1, 10), (2, 20)",
        "CREATE VIEW sup_v AS SELECT id, n FROM sup",
        "CREATE VIEW sup_vv AS SELECT id FROM sup_v WHERE n > 10",
        "CREATE FUNCTION sup_f() RETURNS int LANGUAGE sql SECURITY DEFINER AS 'SELECT n FROM sup WHERE id = 1'",
        "GRANT SELECT ON sup_v, sup_vv TO user_r",
    ] {
        ok(&db, &mut s, sql).await;
    }
    act_as(&mut s, Some("maker"));
    for sql in [
        "CREATE TABLE par (id INT PRIMARY KEY, n INT)",
        "INSERT INTO par VALUES (1, 1), (2, 2)",
        "CREATE VIEW par_v AS SELECT p.id FROM par p WHERE p.n > 0",
        "GRANT SELECT ON par_v TO user_r",
        "GRANT REFERENCES ON par TO user_r",
    ] {
        ok(&db, &mut s, sql).await;
    }
    act_as(&mut s, Some("user_r"));
    for (sql, rows) in [
        ("SELECT * FROM sup_v", 2),
        ("SELECT * FROM sup_vv", 1),
        ("SELECT sup_f()", 1),
        ("SELECT * FROM par_v", 2),
        ("SELECT a.id FROM sup_v a JOIN par_v b ON b.id = a.id", 2),
        ("CREATE TABLE chi (id INT PRIMARY KEY, p INT REFERENCES par (id) ON DELETE CASCADE)", 0),
        ("INSERT INTO chi VALUES (1, 1), (2, 2)", 0),
    ] {
        assert_eq!(ok(&db, &mut s, sql).await, rows, "{sql}");
    }
    for sql in ["SELECT * FROM sup", "SELECT * FROM par"] {
        let e = refused(&db, &mut s, sql).await;
        assert!(e.contains("42501"), "{sql}: {e}");
    }
    // The key's action writes the other role's table.
    act_as(&mut s, Some("maker"));
    ok(&db, &mut s, "DELETE FROM par WHERE id = 1").await;
    let e = refused(&db, &mut s, "SELECT * FROM chi").await;
    assert!(e.contains("42501"), "{e}");
    ok(&db, &mut s, "ALTER TABLE par RENAME TO par2").await;
    act_as(&mut s, Some("user_r"));
    assert_eq!(ok(&db, &mut s, "SELECT * FROM chi").await, 1);
}

/// Grants on less than a whole table, on a partitioned table alone, and of
/// the rights that are no read or write.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn narrow_grants_open_what_they_name() {
    let db = db().await;
    let mut s = session(&db);
    roles(&db, &mut s, &["app"]).await;
    for sql in [
        "CREATE TABLE cols (id INT PRIMARY KEY, a INT, b INT)",
        "INSERT INTO cols VALUES (1, 1, 1), (2, 2, 2)",
        "GRANT SELECT (id, a), UPDATE (a) ON cols TO app",
        "CREATE TABLE ev (id INT, at DATE) PARTITION BY RANGE (at)",
        "CREATE TABLE ev_25 PARTITION OF ev FOR VALUES FROM ('2025-01-01') TO ('2026-01-01')",
        "CREATE TABLE ev_26 PARTITION OF ev FOR VALUES FROM ('2026-01-01') TO ('2027-01-01')",
        "GRANT SELECT, INSERT, UPDATE, DELETE ON ev TO app",
        "CREATE TABLE emptied (id INT PRIMARY KEY)",
        "INSERT INTO emptied VALUES (1)",
        "GRANT TRUNCATE ON emptied TO app",
        "CREATE TABLE swept (id INT PRIMARY KEY)",
        "INSERT INTO swept VALUES (1)",
        "GRANT MAINTAIN ON swept TO app",
    ] {
        ok(&db, &mut s, sql).await;
    }
    act_as(&mut s, Some("app"));
    for (sql, rows) in [
        ("SELECT id, a FROM cols", 2),
        ("SELECT id FROM cols WHERE id = 1 FOR UPDATE", 1),
        ("UPDATE cols SET a = 5 WHERE id = 1", 0),
        ("INSERT INTO ev VALUES (1, '2025-05-05'), (2, '2026-05-05')", 0),
        ("SELECT id FROM ev", 2),
        ("SELECT id FROM ev WHERE at >= '2026-01-01'", 1),
        ("UPDATE ev SET at = '2026-06-06' WHERE id = 1", 0),
        ("DELETE FROM ev WHERE id = 2", 0),
        ("SELECT id FROM ev", 1),
        ("TRUNCATE emptied", 0),
        ("VACUUM swept", 0),
        ("CREATE TEMP TABLE cols2 (id INT PRIMARY KEY, a INT)", 0),
        ("INSERT INTO cols2 SELECT id, a FROM cols", 0),
        ("SELECT id FROM cols2", 2),
        ("DROP TABLE cols2", 0),
    ] {
        assert_eq!(ok(&db, &mut s, sql).await, rows, "{sql}");
    }
    for sql in ["SELECT b FROM cols", "SELECT * FROM ev_25", "SELECT * FROM emptied", "SELECT * FROM swept"] {
        let e = refused(&db, &mut s, sql).await;
        assert!(e.contains("42501"), "{sql}: {e}");
    }
}

/// A partition a statement makes for its own rows is opened by the right to
/// its parent, whatever of the partitions the statement had read before.
#[cfg(feature = "columnar")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_partition_made_by_the_statement_is_opened() {
    let db = db().await;
    let mut s = session(&db);
    roles(&db, &mut s, &["app"]).await;
    for sql in [
        "CREATE ANALYTICS TABLE made_ev (ts TIMESTAMPTZ NOT NULL, v BIGINT) WITH (partition_interval = '1 month')",
        "INSERT INTO made_ev VALUES ('2026-01-05 00:00:00+00', 0)",
        "GRANT INSERT ON made_ev TO app",
        "CREATE TABLE made_st (ts TIMESTAMPTZ NOT NULL, v BIGINT) PARTITION BY RANGE (ts)",
        "CREATE TABLE made_st_26 PARTITION OF made_st FOR VALUES FROM ('2026-01-01') TO ('2027-01-01')",
        "INSERT INTO made_st VALUES ('2026-01-06 00:00:00+00', 1), ('2026-05-06 00:00:00+00', 2)",
        "GRANT SELECT ON made_st TO app",
    ] {
        ok(&db, &mut s, sql).await;
    }
    act_as(&mut s, Some("app"));
    ok(&db, &mut s, "INSERT INTO made_ev SELECT ts, v FROM made_st").await;
    // Rows of a partition that is there, then of one that is not, in later
    // batches.
    let rows: String = (0..1600).map(|i| format!("2026-{}-07 00:00:00+00\t{}\n", if i < 800 { "01" } else { "08" }, i + 10)).collect();
    let copied = super::engine_bug_tests::copy_in(&db, &mut s, "made_ev", &rows).await;
    assert_eq!(copied.as_deref(), Ok("COPY 1600"));
    let e = refused(&db, &mut s, "SELECT * FROM made_ev").await;
    assert!(e.contains("42501"), "{e}");
    act_as(&mut s, None);
    assert_eq!(ok(&db, &mut s, "SELECT v FROM made_ev").await, 1603);
    assert_eq!(ok(&db, &mut s, "SELECT v FROM made_ev WHERE ts >= '2026-05-01'").await, 801);
}

/// A view and a function over a partitioned table lend its partitions too,
/// to read and to write, by a procedure or through the view, whether their
/// owner is a superuser or not. A right to read the view is none to write it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_lent_parent_opens_its_partitions() {
    let db = db().await;
    let mut s = session(&db);
    roles(&db, &mut s, &["maker", "app"]).await;
    ok(&db, &mut s, "GRANT CREATE ON SCHEMA public TO maker").await;
    for (owner, t) in [(None, "lent_a"), (Some("maker"), "lent_b")] {
        act_as(&mut s, owner);
        for sql in [
            format!("CREATE TABLE {t} (id INT, at DATE) PARTITION BY RANGE (at)"),
            format!("CREATE TABLE {t}_25 PARTITION OF {t} FOR VALUES FROM ('2025-01-01') TO ('2026-01-01')"),
            format!("CREATE TABLE {t}_26 PARTITION OF {t} FOR VALUES FROM ('2026-01-01') TO ('2027-01-01')"),
            format!("INSERT INTO {t} VALUES (1, '2025-05-05'), (2, '2026-05-05')"),
            format!("CREATE VIEW {t}_v AS SELECT id, at FROM {t}"),
            format!("GRANT SELECT, INSERT, UPDATE, DELETE ON {t}_v TO app"),
            format!("CREATE VIEW {t}_r AS SELECT id, at FROM {t}"),
            format!("GRANT SELECT ON {t}_r TO app"),
            format!("CREATE FUNCTION {t}_f() RETURNS bigint LANGUAGE sql SECURITY DEFINER AS 'SELECT count(*) FROM {t}'"),
            format!("CREATE PROCEDURE {t}_ins() LANGUAGE sql SECURITY DEFINER AS 'INSERT INTO {t} VALUES (3, ''2025-06-06'')'"),
            format!("CREATE PROCEDURE {t}_upd() LANGUAGE sql SECURITY DEFINER AS 'UPDATE {t} SET id = 4 WHERE id = 3'"),
            format!("CREATE PROCEDURE {t}_del() LANGUAGE sql SECURITY DEFINER AS 'DELETE FROM {t} WHERE id = 4'"),
        ] {
            ok(&db, &mut s, &sql).await;
        }
        act_as(&mut s, Some("app"));
        for (sql, rows) in [
            (format!("SELECT * FROM {t}_v"), 2),
            (format!("SELECT id FROM {t}_v WHERE at < '2026-01-01'"), 1),
            (format!("SELECT {t}_f()"), 1),
            (format!("CALL {t}_ins()"), 0),
            (format!("SELECT * FROM {t}_v WHERE id = 3"), 1),
            (format!("CALL {t}_upd()"), 0),
            (format!("SELECT * FROM {t}_v WHERE id = 4"), 1),
            (format!("CALL {t}_del()"), 0),
            (format!("SELECT * FROM {t}_v"), 2),
            (format!("INSERT INTO {t}_v VALUES (5, '2025-06-06')"), 0),
            (format!("SELECT * FROM {t}_v WHERE id = 5"), 1),
            (format!("UPDATE {t}_v SET id = 6 WHERE id = 5"), 0),
            (format!("SELECT * FROM {t}_v WHERE id = 6"), 1),
            (format!("DELETE FROM {t}_v WHERE id = 6"), 0),
            (format!("SELECT * FROM {t}_r"), 2),
        ] {
            assert_eq!(ok(&db, &mut s, &sql).await, rows, "{sql}");
        }
        for sql in [
            format!("INSERT INTO {t}_r VALUES (7, '2025-06-06')"),
            format!("UPDATE {t}_r SET id = 8 WHERE id = 1"),
            format!("DELETE FROM {t}_r WHERE id = 1"),
            format!("SELECT * FROM {t}"),
            format!("SELECT * FROM {t}_25"),
            format!("INSERT INTO {t} VALUES (5, '2025-06-06')"),
            format!("DELETE FROM {t}_25"),
        ] {
            let e = refused(&db, &mut s, &sql).await;
            assert!(e.contains("42501"), "{sql}: {e}");
        }
    }
}

/// Row-level security on one table leaves the others' reads settled by what
/// their statement's checks noted: nothing is left to ask as they are opened.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn policies_on_one_table_leave_the_others_settled() {
    use crate::core::rights::{READ, Rights};
    use crate::core::rql::policies;
    let db = db().await;
    let mut s = session(&db);
    roles(&db, &mut s, &["app"]).await;
    for sql in [
        "CREATE TABLE ruled (id INT PRIMARY KEY)",
        "CREATE TABLE plain (id INT PRIMARY KEY)",
        "CREATE TABLE ruled_p (id INT) PARTITION BY RANGE (id)",
        "CREATE TABLE ruled_p1 PARTITION OF ruled_p FOR VALUES FROM (0) TO (10)",
        "ALTER TABLE ruled ENABLE ROW LEVEL SECURITY",
        "ALTER TABLE ruled_p ENABLE ROW LEVEL SECURITY",
        "CREATE POLICY few ON ruled USING (id < 5)",
        "GRANT SELECT ON ruled, plain, ruled_p TO app",
    ] {
        ok(&db, &mut s, sql).await;
    }
    let actor = policies::Actor { role: "app", superuser: false };
    for (sql, held) in [
        ("SELECT id FROM plain WHERE id = 1", false),
        ("SELECT p.id FROM plain p JOIN ruled r ON r.id = p.id", true),
        ("SELECT p.id FROM plain p JOIN ruled_p1 r ON r.id = p.id", true),
    ] {
        let rights = Rights::of("app", 1);
        for name in ["ruled", "ruled_p1", "plain"] {
            rights.note(name, READ);
        }
        let context = policies::context_noted(&db, sql, &actor, None, Some(&rights)).await.map_err(|e| e.1).unwrap();
        assert_eq!(context.is_some(), held, "{sql}");
        assert!(rights.may_read_now("plain"), "{sql}");
        assert!(!rights.may_read_now("ruled") && !rights.may_read_now("ruled_p1"), "{sql}");
    }
}

/// A right to write a table is none to read it: a source of the write that
/// reads the table is refused as it is opened, and the write itself runs.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_right_to_write_is_none_to_read() {
    const K: &str = "guard_kept_e";
    let (db, mut s) = with_kept(K).await;
    ok(&db, &mut s, &format!("GRANT INSERT ON {K} TO worker")).await;
    act_as(&mut s, Some("worker"));
    ok(&db, &mut s, &format!("INSERT INTO {K} VALUES (3, 30)")).await;
    ok(&db, &mut s, &format!("INSERT INTO {K} SELECT id + 10, n FROM mine")).await;
    for sql in [
        format!("SELECT * FROM {K}"),
        format!("INSERT INTO {K} SELECT id + 20, n FROM {K}"),
        format!("INSERT INTO mine SELECT id + 20, n FROM {K}"),
        format!("INSERT INTO mine VALUES (50, (SELECT max(n) FROM {K}))"),
    ] {
        let e = refused(&db, &mut s, &sql).await;
        assert!(e.contains("42501"), "{sql}: {e}");
    }
    act_as(&mut s, None);
    ok(&db, &mut s, &format!("REVOKE INSERT ON {K} FROM worker")).await;
    ok(&db, &mut s, &format!("GRANT UPDATE, DELETE ON {K} TO worker")).await;
    act_as(&mut s, Some("worker"));
    // The rows a joined write finds are read by the right to write them.
    ok(&db, &mut s, &format!("UPDATE {K} SET n = m.n FROM mine m WHERE m.id = {K}.id AND m.id = 1")).await;
    ok(&db, &mut s, &format!("DELETE FROM {K} USING mine m WHERE m.id = {K}.id AND m.id = 2")).await;
    for sql in [format!("SELECT * FROM {K}"), format!("UPDATE mine SET n = k.n FROM {K} k WHERE k.id = mine.id")] {
        let e = refused(&db, &mut s, &sql).await;
        assert!(e.contains("42501"), "{sql}: {e}");
    }
    act_as(&mut s, None);
    assert_eq!(ok(&db, &mut s, &format!("SELECT id FROM {K} WHERE (id = 1 AND n = 1) OR id IN (3, 11, 12)")).await, 4);
}

/// The writes of roles with no right to read, or to a few columns only.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn writes_run_with_the_rights_they_need() {
    let db = db().await;
    let mut s = session(&db);
    roles(&db, &mut s, &["adder", "fixer"]).await;
    for sql in [
        "CREATE TABLE wr (id INT PRIMARY KEY, a INT UNIQUE, b INT DEFAULT 7, doc JSONB)",
        "CREATE TABLE wr_src (id INT PRIMARY KEY, a INT)",
        "INSERT INTO wr_src VALUES (1, 100), (2, 200)",
        "GRANT INSERT ON wr TO adder",
        "GRANT SELECT ON wr_src TO adder, fixer",
        "GRANT SELECT (id, a), UPDATE (b) ON wr TO fixer",
    ] {
        ok(&db, &mut s, sql).await;
    }
    act_as(&mut s, Some("adder"));
    for sql in [
        "INSERT INTO wr (id, a, doc) VALUES (1, 1, '{\"x\": {\"y\": 1}}')",
        "INSERT INTO wr (id, a) SELECT id + 10, a FROM wr_src",
        "INSERT INTO wr (id, a) VALUES (9, 1) ON CONFLICT DO NOTHING",
        "WITH src AS (SELECT id + 20 AS id, a + 1 AS a FROM wr_src) INSERT INTO wr (id, a) SELECT id, a FROM src",
    ] {
        ok(&db, &mut s, sql).await;
    }
    act_as(&mut s, Some("fixer"));
    for sql in [
        "UPDATE wr SET b = 1",
        "UPDATE wr SET b = 2 WHERE a = 1",
        "UPDATE wr SET b = s.a FROM wr_src s WHERE s.a = wr.a",
        "UPDATE wr SET b = (SELECT max(s.a) FROM wr_src s WHERE s.a = wr.a) WHERE a = 100",
    ] {
        ok(&db, &mut s, sql).await;
    }
    act_as(&mut s, None);
    assert_eq!(ok(&db, &mut s, "SELECT id FROM wr").await, 5);
    assert_eq!(ok(&db, &mut s, "SELECT id FROM wr WHERE b = a AND a IN (100, 200)").await, 2);
}

/// A function whose body runs as statements of its own has its tables opened
/// as its owner's; the statement that calls it is given none of them.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_functions_own_statements_lend_nothing() {
    const K: &str = "guard_kept_f";
    let (db, mut s) = with_kept(K).await;
    ok(
        &db,
        &mut s,
        &format!(
            "CREATE FUNCTION trimmed(low int) RETURNS int LANGUAGE plpgsql SECURITY DEFINER AS \
             $$ BEGIN DELETE FROM {K} WHERE id < low; RETURN low; END $$"
        ),
    )
    .await;
    act_as(&mut s, Some("worker"));
    ok(&db, &mut s, "SELECT trimmed(0)").await;
    for sql in [
        format!("SELECT trimmed(0), k.n FROM {K} k"),
        format!("INSERT INTO {K} VALUES (trimmed(0), 1)"),
        format!("SELECT m.id FROM mine m WHERE m.id > (SELECT trimmed(0)) AND EXISTS (SELECT 1 FROM {K} k WHERE k.id = m.id)"),
    ] {
        let e = refused(&db, &mut s, &sql).await;
        assert!(e.contains("42501"), "{sql}: {e}");
    }
    // One that writes is not run for each row of a condition, whoever asks.
    let e = refused(&db, &mut s, "SELECT m.id FROM mine m WHERE m.id > trimmed(0)").await;
    assert!(e.contains("0A000"), "{e}");
    ok(&db, &mut s, "SELECT trimmed(2)").await;
    act_as(&mut s, None);
    assert_eq!(ok(&db, &mut s, &format!("SELECT id FROM {K} WHERE id = 2")).await, 1);
    assert_eq!(ok(&db, &mut s, &format!("SELECT id FROM {K} WHERE id = 1")).await, 0);
}

/// What a view or a function lends is read by them alone: the table they
/// read, named in the statement beside them, is the role's own to be asked.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn what_is_lent_is_not_lent_to_the_statements_own_text() {
    const K: &str = "guard_kept_g";
    let (db, mut s) = with_kept(K).await;
    for sql in [
        format!("CREATE VIEW kept_v AS SELECT id FROM {K}"),
        format!("CREATE FUNCTION kept_f() RETURNS bigint LANGUAGE sql SECURITY DEFINER AS 'SELECT count(*) FROM {K}'"),
        "GRANT SELECT ON kept_v TO worker".to_string(),
    ] {
        ok(&db, &mut s, &sql).await;
    }
    act_as(&mut s, Some("worker"));
    for (sql, rows) in [
        ("SELECT * FROM kept_v", 2),
        ("SELECT m.id, kept_f() FROM mine m JOIN kept_v v ON v.id = m.id", 2),
        ("WITH d AS (SELECT id FROM kept_v) SELECT * FROM d", 2),
    ] {
        assert_eq!(ok(&db, &mut s, sql).await, rows, "{sql}");
    }
    for sql in [
        format!("SELECT k.n FROM kept_v v JOIN {K} k ON k.id = v.id"),
        format!("SELECT v.id, (SELECT max(n) FROM {K}) FROM kept_v v"),
        format!("SELECT kept_f(), n FROM {K}"),
    ] {
        let e = refused(&db, &mut s, &sql).await;
        assert!(e.contains("42501"), "{sql}: {e}");
    }
    act_as(&mut s, None);
    ok(&db, &mut s, &format!("GRANT SELECT ON {K} TO worker")).await;
    act_as(&mut s, Some("worker"));
    assert_eq!(ok(&db, &mut s, &format!("SELECT k.n FROM kept_v v JOIN {K} k ON k.id = v.id")).await, 2);
}

/// A body lends its tables as it is put in: of the function the call is of,
/// by the names they are kept by, and those of a query among the arguments of
/// a call in it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_body_lends_what_it_reads_as_it_is_put_in() {
    let db = db().await;
    let mut s = session(&db);
    roles(&db, &mut s, &["user_r"]).await;
    for sql in [
        "CREATE TABLE one_t (id INT PRIMARY KEY, n INT)",
        "INSERT INTO one_t VALUES (1, 10)",
        "CREATE TABLE \"two t\" (id INT PRIMARY KEY, n INT)",
        "INSERT INTO \"two t\" VALUES (1, 20)",
        "CREATE FUNCTION n_of(a int) RETURNS int LANGUAGE sql SECURITY DEFINER AS 'SELECT n FROM one_t WHERE id = a -- ;'",
        "CREATE FUNCTION n_of(a int, b int) RETURNS int LANGUAGE sql SECURITY DEFINER AS 'SELECT n FROM \"two t\" WHERE id = a'",
        "CREATE FUNCTION same(a int, b int) RETURNS int LANGUAGE sql AS 'SELECT b'",
        "CREATE FUNCTION nested() RETURNS int LANGUAGE sql SECURITY DEFINER AS 'SELECT same(1, (SELECT n FROM one_t LIMIT 1))'",
        "CREATE VIEW both_v AS SELECT n_of(1) + n_of(1, 2) AS q",
        "GRANT SELECT ON both_v TO user_r",
    ] {
        ok(&db, &mut s, sql).await;
    }
    act_as(&mut s, Some("user_r"));
    for sql in ["SELECT n_of(1)", "SELECT n_of(1, 2)", "SELECT nested()", "SELECT q FROM both_v"] {
        assert_eq!(ok(&db, &mut s, sql).await, 1, "{sql}");
    }
    for sql in ["SELECT n_of(1), n FROM one_t", "SELECT n_of(1, (SELECT n FROM \"two t\" LIMIT 1))"] {
        let e = refused(&db, &mut s, sql).await;
        assert!(e.contains("42501"), "{sql}: {e}");
    }
}

/// A word of a superuser's view that is a column's is not a table's.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_column_named_as_a_table_lends_no_table() {
    const K: &str = "guard_kept_h";
    let (db, mut s) = with_kept(K).await;
    for sql in [
        format!("CREATE TABLE holder (id INT PRIMARY KEY, {K} INT)"),
        "INSERT INTO holder VALUES (1, 5)".to_string(),
        format!("CREATE VIEW holder_v AS SELECT id, {K} FROM holder"),
        "GRANT SELECT ON holder_v TO worker".to_string(),
    ] {
        ok(&db, &mut s, &sql).await;
    }
    act_as(&mut s, Some("worker"));
    assert_eq!(ok(&db, &mut s, &format!("SELECT {K} FROM holder_v")).await, 1);
    ok(&db, &mut s, "INSERT INTO mine SELECT id + 10, n FROM mine").await;
    let e = refused(&db, &mut s, &format!("INSERT INTO mine SELECT v.id + 20, 1 FROM holder_v v JOIN {K} ON true")).await;
    assert!(e.contains("42501"), "{e}");
}

/// A block's `DROP TABLE` runs at its commit, and is asked about when it is
/// issued.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_blocks_drop_is_asked_about_as_it_is_issued() {
    const K: &str = "guard_kept_i";
    let (db, mut s) = with_kept(K).await;
    act_as(&mut s, Some("worker"));
    for sql in [format!("DROP TABLE {K}"), format!("DROP TABLE IF EXISTS mine, {K} CASCADE")] {
        ok(&db, &mut s, "BEGIN").await;
        let e = refused(&db, &mut s, &sql).await;
        assert!(e.contains("42501"), "{sql}: {e}");
        ok(&db, &mut s, "ROLLBACK").await;
    }
    assert_eq!(ok(&db, &mut s, "SELECT * FROM mine").await, 2);
    // Its own are dropped, one made in the block and a temporary one too.
    for sql in [
        "BEGIN",
        "CREATE TABLE made (id INT PRIMARY KEY)",
        "CREATE TEMP TABLE made_t (id INT)",
        "DROP TABLE made",
        "DROP TABLE made_t",
        "DROP TABLE mine",
        "CREATE TABLE mine (id INT PRIMARY KEY)",
        "INSERT INTO mine VALUES (7)",
        "COMMIT",
    ] {
        ok(&db, &mut s, sql).await;
    }
    assert_eq!(ok(&db, &mut s, "SELECT * FROM mine").await, 1);
    act_as(&mut s, None);
    assert_eq!(ok(&db, &mut s, &format!("SELECT * FROM {K}")).await, 2);
    for sql in ["BEGIN".to_string(), format!("DROP TABLE {K}"), "COMMIT".to_string()] {
        ok(&db, &mut s, &sql).await;
    }
}

/// An upsert reads the row it conflicts with: by a role that may write the
/// table and not read it, it is refused, as in PostgreSQL, also where it moves
/// the key, whose new value is worked out ahead (`executor::upserted_key_after`).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_upsert_reads_no_row_its_role_may_not() {
    let db = db().await;
    let mut s = session(&db);
    roles(&db, &mut s, &["writer"]).await;
    for sql in [
        "CREATE TABLE ups (id INT PRIMARY KEY, secret INT, n INT)",
        "INSERT INTO ups VALUES (1, 42, 0)",
        "GRANT INSERT, UPDATE ON ups TO writer",
    ] {
        ok(&db, &mut s, sql).await;
    }
    act_as(&mut s, Some("writer"));
    for tail in [
        "SET n = ups.secret",
        "SET id = ups.secret",
        "SET id = ups.id + 1",
        "SET id = (SELECT max(secret) FROM ups)",
        "SET n = 1 WHERE ups.secret = 42",
        "SET n = 1 RETURNING secret",
    ] {
        for values in ["(1, 0, 0)", "(1, 0, 0), (2, 0, 0)"] {
            let sql = format!("INSERT INTO ups VALUES {values} ON CONFLICT (id) DO UPDATE {tail}");
            let e = refused(&db, &mut s, &sql).await;
            assert!(e.contains("42501"), "{sql}: {e}");
        }
    }
    act_as(&mut s, None);
    assert_eq!(ok(&db, &mut s, "SELECT id FROM ups WHERE id = 1 AND secret = 42 AND n = 0").await, 1);
    assert_eq!(ok(&db, &mut s, "SELECT id FROM ups").await, 1);
}

/// What a table's `DEFAULT` or `CHECK` calls reads no catalogue of the
/// engine's, whether its function did when it was declared or does since: the
/// function's text is put into the declaration after the statement was asked.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_declarations_function_reads_no_catalogue() {
    let db = db().await;
    let mut s = session(&db);
    roles(&db, &mut s, &["maker"]).await;
    ok(&db, &mut s, "GRANT CREATE ON SCHEMA public TO maker").await;
    for (who, n) in [(None, "su"), (Some("maker"), "ma")] {
        act_as(&mut s, who);
        for (i, read) in ["SELECT count(*) FROM __rdb_acl", "SELECT max(length(password)) FROM rdb_roles", "SELECT count(*) FROM public.\"rdb_roles\""]
            .into_iter()
            .enumerate()
        {
            let (f, g, t) = (format!("{n}_f{i}"), format!("{n}_g{i}"), format!("{n}_t{i}"));
            let body = |of: &str, is: &str| format!("CREATE OR REPLACE FUNCTION {of}() RETURNS bigint LANGUAGE sql AS '{is}'");
            ok(&db, &mut s, &body(&f, "SELECT 1::bigint")).await;
            ok(&db, &mut s, &body(&g, &format!("SELECT {f}()"))).await;
            ok(&db, &mut s, &format!("CREATE TABLE {t} (id INT PRIMARY KEY, a BIGINT DEFAULT {g}(), CHECK (id < 90 OR {f}() > 0))")).await;
            ok(&db, &mut s, &format!("INSERT INTO {t} (id) VALUES (1), (95)")).await;
            // Its function is another since.
            ok(&db, &mut s, &body(&f, read)).await;
            for sql in [
                format!("INSERT INTO {t} (id) VALUES (2)"),
                format!("INSERT INTO {t} (id) VALUES (3), (4)"),
                format!("INSERT INTO {t} VALUES (5, DEFAULT)"),
                format!("INSERT INTO {t} VALUES (96, 1)"),
                format!("UPDATE {t} SET a = DEFAULT WHERE id = 1"),
                format!("UPDATE {t} SET id = 97 WHERE id = 1"),
                format!("ALTER TABLE {t} ADD COLUMN b BIGINT DEFAULT {g}()"),
                format!("CREATE TABLE {t}_new (id INT PRIMARY KEY, a BIGINT DEFAULT {f}())"),
                format!("CREATE TABLE {t}_new (id INT PRIMARY KEY, CHECK (id > {g}()))"),
            ] {
                let e = refused(&db, &mut s, &sql).await;
                assert!(e.contains("42501"), "{sql}: {e}");
            }
            assert_eq!(ok(&db, &mut s, &format!("SELECT id FROM {t} WHERE a = 1")).await, 2, "{read}");
            ok(&db, &mut s, &body(&f, "SELECT 1::bigint")).await;
            ok(&db, &mut s, &format!("INSERT INTO {t} (id) VALUES (6)")).await;
        }
    }
}

/// What a policy, an index or a trigger's `WHEN` calls reads no catalogue of
/// the engine's either, by itself, through another function, a view or a
/// `SECURITY DEFINER` body.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_policys_and_an_indexs_function_reads_no_catalogue() {
    let db = db().await;
    let mut s = session(&db);
    roles(&db, &mut s, &["maker"]).await;
    ok(&db, &mut s, "GRANT CREATE ON SCHEMA public TO maker").await;
    act_as(&mut s, Some("maker"));
    for sql in [
        "CREATE TABLE kept (id INT PRIMARY KEY, a INT)",
        "INSERT INTO kept VALUES (1, 1), (2, 2)",
        "CREATE FUNCTION acl(INT) RETURNS boolean LANGUAGE sql IMMUTABLE AS 'SELECT EXISTS (SELECT 1 FROM __rdb_acl)'",
        "CREATE FUNCTION pw(INT) RETURNS boolean LANGUAGE sql IMMUTABLE AS 'SELECT EXISTS (SELECT 1 FROM rdb_roles WHERE length(password) > 1)'",
        "CREATE FUNCTION bodies(INT) RETURNS boolean LANGUAGE sql IMMUTABLE AS 'SELECT EXISTS (SELECT 1 FROM __rdb_functions)'",
        "CREATE FUNCTION rules(INT) RETURNS boolean LANGUAGE sql IMMUTABLE AS 'SELECT EXISTS (SELECT 1 FROM public.__rdb_policy)'",
        "CREATE FUNCTION nested(INT) RETURNS boolean LANGUAGE sql IMMUTABLE AS 'SELECT acl($1)'",
        "CREATE FUNCTION definer(INT) RETURNS boolean LANGUAGE sql IMMUTABLE SECURITY DEFINER AS 'SELECT EXISTS (SELECT 1 FROM __rdb_acl)'",
        "CREATE FUNCTION one(INT) RETURNS boolean LANGUAGE sql IMMUTABLE AS 'SELECT EXISTS (SELECT 1 FROM __rdb_acl)'",
        "CREATE FUNCTION one(TEXT) RETURNS boolean LANGUAGE sql IMMUTABLE AS 'SELECT true'",
        "CREATE VIEW seen AS SELECT acl(1) AS b",
        "CREATE FUNCTION viewed(INT) RETURNS boolean LANGUAGE sql IMMUTABLE AS 'SELECT bool_and(b) FROM seen'",
        "CREATE FUNCTION fine(INT) RETURNS boolean LANGUAGE sql IMMUTABLE AS 'SELECT $1 > 0'",
        "CREATE FUNCTION passes() RETURNS trigger LANGUAGE plpgsql AS 'BEGIN RETURN NEW; END'",
        "ALTER TABLE kept ENABLE ROW LEVEL SECURITY",
        "ALTER TABLE kept FORCE ROW LEVEL SECURITY",
        "CREATE POLICY w ON kept FOR INSERT WITH CHECK (true)",
    ] {
        ok(&db, &mut s, sql).await;
    }
    for f in ["acl", "pw", "bodies", "rules", "nested", "definer", "one", "viewed"] {
        ok(&db, &mut s, &format!("CREATE POLICY p ON kept FOR SELECT USING ({f}(a))")).await;
        for sql in ["SELECT * FROM kept", "SELECT count(*) FROM kept WHERE id = 1"] {
            let e = refused(&db, &mut s, sql).await;
            assert!(e.contains("42501"), "{f}: {sql}: {e}");
        }
        ok(&db, &mut s, "DROP POLICY p ON kept").await;
        for sql in [format!("CREATE INDEX i ON kept (({f}(a)))"), format!("CREATE UNIQUE INDEX i ON kept (({f}(a)))"), format!("CREATE INDEX i ON kept (a) WHERE {f}(a)")] {
            let e = refused(&db, &mut s, &sql).await;
            assert!(e.contains("42501"), "{sql}: {e}");
        }
        ok(&db, &mut s, &format!("CREATE TRIGGER tr BEFORE INSERT ON kept FOR EACH ROW WHEN ({f}(NEW.a)) EXECUTE FUNCTION passes()")).await;
        let e = refused(&db, &mut s, "INSERT INTO kept VALUES (3, 3)").await;
        assert!(e.contains("42501"), "{f} in WHEN: {e}");
        ok(&db, &mut s, "DROP TRIGGER tr ON kept").await;
    }
    ok(&db, &mut s, "CREATE POLICY p ON kept FOR SELECT USING (fine(a) AND EXISTS (SELECT 1 FROM pg_roles WHERE rolname = current_user))").await;
    assert_eq!(ok(&db, &mut s, "SELECT * FROM kept").await, 2);
    ok(&db, &mut s, "CREATE INDEX i ON kept ((fine(a)))").await;
}

/// `LOCK TABLE` asks for the right before it waits, and so do a DDL and the
/// locks a statement takes ahead of what it reads (`rights_in_force`).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_lock_is_asked_about_before_it_is_waited_for() {
    const K: &str = "guard_kept_j";
    let (db, mut s) = with_kept(K).await;
    ok(&db, &mut s, "CREATE TABLE swept (id INT PRIMARY KEY)").await;
    ok(&db, &mut s, "GRANT TRUNCATE ON swept TO worker").await;
    ok(&db, &mut s, &format!("CREATE TABLE {K}_child (id INT PRIMARY KEY, k INT REFERENCES {K} (id))")).await;
    let mut holder = session(&db);
    ok(&db, &mut holder, "BEGIN").await;
    ok(&db, &mut holder, &format!("LOCK TABLE {K}, {K}_child IN ACCESS EXCLUSIVE MODE")).await;
    act_as(&mut s, Some("worker"));
    ok(&db, &mut s, "SET lock_timeout = 2000").await;
    ok(&db, &mut s, &format!("PREPARE again AS SELECT id FROM mine WHERE id IN (SELECT id FROM {K})")).await;
    // (A wait for the holder would end as 55P03.)
    for sql in [
        format!("LOCK TABLE {K} IN SHARE MODE"),
        format!("LOCK TABLE {K} IN ACCESS SHARE MODE NOWAIT"),
    ] {
        ok(&db, &mut s, "BEGIN").await;
        let e = refused(&db, &mut s, &sql).await;
        assert!(e.contains("42501"), "{sql}: {e}");
        ok(&db, &mut s, "ROLLBACK").await;
    }
    // Nor are its children's. (By itself: a block sets the table aside first.)
    let e = refused(&db, &mut s, &format!("ALTER TABLE {K} RENAME COLUMN id TO i")).await;
    assert!(e.contains("42501"), "{e}");
    let statements = [
        format!("SELECT m.id FROM mine m JOIN {K} k ON k.id = m.id"),
        format!("SELECT id FROM mine WHERE id IN (SELECT id FROM {K})"),
        format!("SELECT (SELECT max(n) FROM {K})"),
        format!("WITH w AS (SELECT id FROM {K}) SELECT * FROM w"),
        format!("SELECT * FROM (SELECT id FROM {K}) d"),
        format!("SELECT id FROM mine UNION ALL SELECT id FROM {K}"),
        format!("EXPLAIN ANALYZE SELECT id FROM mine WHERE id IN (SELECT id FROM {K})"),
        "EXECUTE again".to_string(),
        format!("INSERT INTO {K} VALUES (3, 30)"),
        format!("INSERT INTO mine SELECT id + 100, n FROM {K}"),
        format!("UPDATE {K} SET n = 11 WHERE id = 1"),
        format!("UPDATE mine SET n = h.n FROM {K} h WHERE h.id = mine.id"),
        format!("UPDATE mine SET n = 0 WHERE id IN (SELECT id FROM {K})"),
        format!("DELETE FROM mine USING {K} h WHERE h.id = mine.id"),
        format!("DELETE FROM mine WHERE id IN (SELECT id FROM {K})"),
    ];
    ok(&db, &mut s, "SET lock_timeout = 100").await;
    for sql in &statements {
        ok(&db, &mut s, "BEGIN").await;
        let e = refused(&db, &mut s, sql).await;
        assert!(e.contains("42501"), "{sql}: {e}");
        ok(&db, &mut s, "ROLLBACK").await;
    }
    ok(&db, &mut holder, "ROLLBACK").await;
    ok(&db, &mut s, "SET lock_timeout = 2000").await;
    for sql in &statements {
        ok(&db, &mut s, "BEGIN").await;
        let e = refused(&db, &mut s, sql).await;
        assert!(e.contains("42501"), "{sql}: {e}");
        // What it waited for is not kept from others by a block that failed.
        ok(&db, &mut holder, "BEGIN").await;
        ok(&db, &mut holder, &format!("LOCK TABLE {K} IN ACCESS EXCLUSIVE MODE NOWAIT")).await;
        ok(&db, &mut holder, "ROLLBACK").await;
        ok(&db, &mut s, "ROLLBACK").await;
    }
    for sql in ["BEGIN", "LOCK TABLE mine", "LOCK TABLE swept IN SHARE MODE", "LOCK TABLE mine, swept IN ACCESS SHARE MODE", "COMMIT"] {
        ok(&db, &mut s, sql).await;
    }
    act_as(&mut s, None);
    for sql in ["BEGIN".to_string(), format!("LOCK TABLE {K}"), "COMMIT".to_string()] {
        ok(&db, &mut s, &sql).await;
    }
}

/// A block locks the table of an index it makes or drops ahead of the
/// statement: its owner's to ask for, as the statement is.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_blocks_index_is_asked_about_before_its_table_is_locked() {
    let db = db().await;
    let mut s = session(&db);
    roles(&db, &mut s, &["worker"]).await;
    for sql in [
        "GRANT CREATE ON SCHEMA public TO worker",
        "CREATE TABLE theirs (id INT PRIMARY KEY, n INT)",
        "CREATE INDEX theirs_n ON theirs (n)",
        "GRANT SELECT ON theirs TO worker",
    ] {
        ok(&db, &mut s, sql).await;
    }
    let mut holder = session(&db);
    ok(&db, &mut holder, "BEGIN").await;
    ok(&db, &mut holder, "LOCK TABLE theirs IN ACCESS SHARE MODE").await;
    act_as(&mut s, Some("worker"));
    ok(&db, &mut s, "SET lock_timeout = 2000").await;
    for sql in [
        "CREATE INDEX theirs_m ON theirs (n)",
        "CREATE UNIQUE INDEX theirs_u ON theirs (n)",
        "DROP INDEX theirs_n",
        "DROP INDEX IF EXISTS theirs_n",
    ] {
        ok(&db, &mut s, "BEGIN").await;
        let e = refused(&db, &mut s, sql).await;
        assert!(e.contains("42501"), "{sql}: {e}");
        ok(&db, &mut s, "ROLLBACK").await;
    }
    // Its own table's indexes, and a temporary table's, are its to change.
    for sql in [
        "BEGIN",
        "CREATE TABLE mine (id INT PRIMARY KEY, n INT)",
        "CREATE INDEX mine_n ON mine (n)",
        "DROP INDEX mine_n",
        "CREATE TEMP TABLE passing (id INT PRIMARY KEY, n INT)",
        "CREATE INDEX passing_n ON passing (n)",
        "DROP INDEX passing_n",
        "CREATE INDEX mine_k ON mine (n)",
        "COMMIT",
    ] {
        ok(&db, &mut s, sql).await;
    }
    // What a comment, a quoted name or a string says of a table locks none:
    // each of these would wait for the holder, and end as 55P03.
    for sql in [
        "CREATE INDEX mine_c /* ON theirs */ ON mine (n)",
        "CREATE INDEX \"x ON theirs y\" ON mine (n)",
        "DROP INDEX /* , theirs_n, */ mine_k",
        "ALTER TABLE mine ADD COLUMN c TEXT DEFAULT 'see REFERENCES theirs now'",
    ] {
        ok(&db, &mut s, "BEGIN").await;
        ok(&db, &mut s, sql).await;
        ok(&db, &mut s, "ROLLBACK").await;
        // Its own table was kept aside, and is as it was.
        for made in ["mine_c", "x_0x20_ON_0x20_theirs_0x20_y"] {
            assert_eq!(db.index_owner(made), None, "{sql}");
        }
        assert_eq!(db.index_owner("mine_k").as_deref(), Some("mine"), "{sql}");
        let view = db.schema_view("mine").unwrap();
        assert!(!view.schema().fields.iter().any(|f| !f.is_deleted && f.name == "c"), "{sql}");
    }
    ok(&db, &mut holder, "ROLLBACK").await;
}

/// A table is not renamed to the name of another role's, and the role does
/// not wait for that table to be told so. The name of one it has dropped in
/// the block is free.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_rename_to_anothers_table_is_refused_before_it_is_locked() {
    let db = db().await;
    let mut s = session(&db);
    roles(&db, &mut s, &["worker"]).await;
    ok(&db, &mut s, "GRANT CREATE ON SCHEMA public TO worker").await;
    ok(&db, &mut s, "CREATE TABLE theirs (id INT PRIMARY KEY)").await;
    let mut holder = session(&db);
    ok(&db, &mut holder, "BEGIN").await;
    ok(&db, &mut holder, "LOCK TABLE theirs IN ACCESS SHARE MODE").await;
    act_as(&mut s, Some("worker"));
    ok(&db, &mut s, "SET lock_timeout = 2000").await;
    ok(&db, &mut s, "CREATE TABLE mine (id INT PRIMARY KEY)").await;
    // (A wait for the holder would end as 55P03.)
    for block in [false, true] {
        for sql in ["ALTER TABLE mine RENAME TO theirs", "ALTER TABLE mine RENAME TO \"theirs\""] {
            if block {
                ok(&db, &mut s, "BEGIN").await;
            }
            let e = refused(&db, &mut s, sql).await;
            assert!(e.contains("42P07"), "{sql}: {e}");
            if block {
                ok(&db, &mut s, "ROLLBACK").await;
            }
        }
    }
    ok(&db, &mut holder, "ROLLBACK").await;
    // A table rebuilt under its name, as migrations do.
    for sql in [
        "INSERT INTO mine VALUES (1)",
        "BEGIN",
        "CREATE TABLE mine_new (id INT PRIMARY KEY)",
        "DROP TABLE mine",
        "ALTER TABLE mine_new RENAME TO mine",
        "COMMIT",
    ] {
        ok(&db, &mut s, sql).await;
    }
    assert_eq!(ok(&db, &mut s, "SELECT * FROM mine").await, 0);
}

/// A statement is described by its text and by what its role may read: the
/// same whatever rows a table it may not read holds, or policies keep from
/// it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_description_tells_nothing_of_rows_the_role_may_not_read() {
    let db = db().await;
    let mut s = session(&db);
    roles(&db, &mut s, &["reader", "ruled_r", "other"]).await;
    for sql in [
        "CREATE TABLE dsc (id INT PRIMARY KEY, n INT, name TEXT)",
        "CREATE VIEW dsc_v AS SELECT id FROM dsc WHERE n = (SELECT max(n) FROM dsc)",
        "GRANT SELECT ON dsc TO reader, ruled_r",
        "GRANT SELECT ON dsc_v TO other",
        "ALTER TABLE dsc ENABLE ROW LEVEL SECURITY",
        "ALTER ROLE reader BYPASSRLS",
        "CREATE POLICY few ON dsc USING (id < 0)",
        "CREATE TABLE dsc_o (id INT PRIMARY KEY)",
        "INSERT INTO dsc_o VALUES (1), (10)",
        "GRANT SELECT ON dsc_o TO reader, ruled_r, other",
    ] {
        ok(&db, &mut s, sql).await;
    }
    let statements = [
        "SELECT (SELECT n FROM dsc WHERE id = 1) AS x",
        "SELECT (SELECT count(*) FROM dsc) AS x, (SELECT name FROM dsc WHERE id = 1) AS y",
        "SELECT (SELECT CASE WHEN n > 5 THEN 7 END FROM dsc WHERE id = 1) AS x",
        "SELECT o.id FROM dsc_o o WHERE EXISTS (SELECT 1 FROM dsc) AND o.id IN (SELECT n FROM dsc)",
        "SELECT id FROM dsc_v",
    ];
    let mut seen: Vec<Vec<String>> = Vec::new();
    for rows in ["INSERT INTO dsc VALUES (1, 10, 'a')", "UPDATE dsc SET n = 1", "UPDATE dsc SET n = NULL, name = NULL", "DELETE FROM dsc"] {
        act_as(&mut s, None);
        ok(&db, &mut s, rows).await;
        for (at, role) in ["ruled_r", "other"].into_iter().enumerate() {
            act_as(&mut s, Some(role));
            let mut described = Vec::new();
            for sql in statements {
                let runs = privilege_statements::described_for(&db, &s.state, sql).await;
                let (fields, rows) = describe_versioned(&db, sql, &[], None, runs).await.unwrap().expect(sql);
                assert!(rows, "{sql}");
                described.push(format!("{fields:?}"));
            }
            match seen.get(at) {
                Some(before) => assert_eq!(*before, described, "{role} after {rows}"),
                None => seen.push(described),
            }
        }
    }
    // As a role that reads the table is told.
    act_as(&mut s, None);
    ok(&db, &mut s, "INSERT INTO dsc VALUES (1, 10, 'a')").await;
    act_as(&mut s, Some("reader"));
    for (sql, unread) in statements.iter().zip(&seen[0]).take(2) {
        let runs = privilege_statements::described_for(&db, &s.state, sql).await;
        let (fields, _) = describe_versioned(&db, sql, &[], None, runs).await.unwrap().expect(sql);
        assert_eq!(format!("{fields:?}"), *unread, "{sql}");
    }
    // The statement itself is refused, or answers by the policies.
    act_as(&mut s, Some("other"));
    let e = refused(&db, &mut s, statements[0]).await;
    assert!(e.contains("42501"), "{e}");
    act_as(&mut s, Some("ruled_r"));
    assert_eq!(ok(&db, &mut s, statements[3]).await, 0);
}

/// The catalogues give a view's columns by its text: the same types whatever
/// rows its subqueries would read, for its owner, whom policies hold, and for
/// a superuser.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_catalogues_describe_a_view_without_reading_rows() {
    use super::feature_round_tests::ok as cells;
    let db = db().await;
    let mut s = session(&db);
    roles(&db, &mut s, &["viewer"]).await;
    for sql in [
        "CREATE TABLE cdv (id INT PRIMARY KEY, n INT, made TIMESTAMP)",
        "GRANT SELECT ON cdv TO viewer",
        "GRANT CREATE ON SCHEMA public TO viewer",
        "ALTER TABLE cdv ENABLE ROW LEVEL SECURITY",
        "CREATE POLICY few ON cdv USING (id < 0)",
    ] {
        ok(&db, &mut s, sql).await;
    }
    act_as(&mut s, Some("viewer"));
    ok(
        &db,
        &mut s,
        "CREATE VIEW cdv_o AS SELECT (SELECT CASE WHEN n > 5 THEN 7 END FROM cdv WHERE id = 1) AS x, \
         (SELECT max(n) FROM cdv) AS y, (SELECT max(made) FROM cdv) AS z",
    )
    .await;
    let mut seen = None;
    for rows in ["INSERT INTO cdv VALUES (1, 10, '2026-01-02 03:04:05')", "UPDATE cdv SET n = 1", "UPDATE cdv SET n = NULL, made = NULL", "DELETE FROM cdv"] {
        act_as(&mut s, None);
        ok(&db, &mut s, rows).await;
        for role in [Some("viewer"), None] {
            act_as(&mut s, role);
            let columns = cells(
                &db,
                &mut s,
                "SELECT column_name, data_type FROM information_schema.columns WHERE table_name = 'cdv_o' ORDER BY ordinal_position",
            )
            .await;
            let attributes = cells(
                &db,
                &mut s,
                "SELECT a.attname, a.atttypid FROM pg_attribute a JOIN pg_class c ON c.oid = a.attrelid \
                 WHERE c.relname = 'cdv_o' ORDER BY a.attnum",
            )
            .await;
            assert_eq!((columns.len(), attributes.len()), (3, 3), "{role:?} after {rows}");
            assert_eq!(columns[1][1].as_deref(), Some("integer"));
            assert!(columns[2][1].as_deref().is_some_and(|t| t.starts_with("timestamp")), "{columns:?}");
            let told = (columns, attributes);
            match &seen {
                Some(before) => assert_eq!(*before, told, "{role:?} after {rows}"),
                None => seen = Some(told),
            }
        }
    }
}

/// Every shape of view a subquery stands in is listed with the columns and
/// types it has, from the text alone: with rows and with none, for the
/// superuser and for a role that may read none of the tables.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_catalogues_type_a_views_subqueries_by_their_text() {
    use super::feature_round_tests::ok as cells;
    let db = db().await;
    let mut s = session(&db);
    roles(&db, &mut s, &["looker"]).await;
    for sql in [
        "CREATE TABLE cdt (id INT PRIMARY KEY, n INT)",
        "CREATE TABLE cdk (k INT PRIMARY KEY, i INT, b BIGINT, d NUMERIC, f DOUBLE PRECISION, t TEXT, o BOOLEAN, \
         a DATE, w TIMESTAMP, z TIMESTAMPTZ, u UUID, j JSONB)",
        "INSERT INTO cdk VALUES (1, 2, 3, 4.5, 5.5, 'day', true, '2026-01-02', '2026-01-02 03:04:05', \
         '2026-01-02 03:04:05+00', '00000000-0000-0000-0000-000000000001', '{\"a\": 1}')",
    ] {
        ok(&db, &mut s, sql).await;
    }
    // Each view's query and its columns; a type is told by how it begins.
    let views: &[(&str, &[(&str, &str)])] = &[
        // A count that is a subquery.
        ("SELECT id FROM cdt ORDER BY id LIMIT (SELECT i FROM cdk WHERE k = 1)", &[("id", "integer")]),
        ("SELECT id FROM cdt ORDER BY id OFFSET (SELECT i FROM cdk WHERE k = 1)", &[("id", "integer")]),
        ("SELECT id, n FROM cdt ORDER BY id LIMIT (SELECT max(i) FROM cdk) OFFSET (SELECT min(i) FROM cdk)", &[("id", "integer"), ("n", "integer")]),
        ("SELECT t.id, k.t FROM cdt t JOIN cdk k ON k.k = t.id ORDER BY t.id LIMIT (SELECT max(i) FROM cdk)", &[("id", "integer"), ("t", "text")]),
        ("SELECT id FROM cdt UNION ALL SELECT k FROM cdk ORDER BY 1 LIMIT (SELECT max(i) FROM cdk)", &[("id", "integer")]),
        // A series, by its bounds.
        (
            "SELECT d FROM generate_series((SELECT min(z) FROM cdk), (SELECT max(z) FROM cdk), interval '1 day') AS d",
            &[("d", "timestamp with time zone")],
        ),
        (
            // (With a time zone, as every series of times is to the engine.)
            "SELECT d FROM generate_series((SELECT min(w) FROM cdk), (SELECT max(w) FROM cdk), interval '1 day') AS d",
            &[("d", "timestamp")],
        ),
        ("SELECT g FROM generate_series(1, (SELECT max(b) FROM cdk)) AS g", &[("g", "bigint")]),
        ("SELECT g FROM generate_series(1, (SELECT max(d) FROM cdk)) AS g", &[("g", "numeric")]),
        ("SELECT g FROM generate_series(1, (SELECT max(i) FROM cdk)) AS g", &[("g", "integer")]),
        // A subquery that is an item, by the column it reads.
        (
            "SELECT id, (SELECT i FROM cdk WHERE k = 1) AS i, (SELECT b FROM cdk WHERE k = 1) AS b, (SELECT d FROM cdk WHERE k = 1) AS d, \
             (SELECT f FROM cdk WHERE k = 1) AS f, (SELECT t FROM cdk WHERE k = 1) AS t, (SELECT o FROM cdk WHERE k = 1) AS o, \
             (SELECT a FROM cdk WHERE k = 1) AS a, (SELECT w FROM cdk WHERE k = 1) AS w, (SELECT z FROM cdk WHERE k = 1) AS z, \
             (SELECT u FROM cdk WHERE k = 1) AS u, (SELECT j FROM cdk WHERE k = 1) AS j FROM cdt",
            &[
                ("id", "integer"),
                ("i", "integer"),
                ("b", "bigint"),
                ("d", "numeric"),
                ("f", "double precision"),
                ("t", "text"),
                ("o", "boolean"),
                ("a", "date"),
                ("w", "timestamp"),
                ("z", "timestamp"),
                ("u", "uuid"),
                ("j", "json"),
            ],
        ),
        ("SELECT id, (SELECT b FROM cdk WHERE k = 1) FROM cdt", &[("id", "integer"), ("b", "bigint")]),
        ("SELECT (SELECT f FROM cdk WHERE k = 1) AS f, (SELECT count(*) FROM cdk) AS c", &[("f", "double precision"), ("c", "bigint")]),
        // An operand.
        (
            "SELECT id, COALESCE((SELECT max(b) FROM cdk), 0) AS c, CASE WHEN id > 1 THEN (SELECT max(d) FROM cdk) END AS e, \
             (SELECT max(b) FROM cdk) + 1 AS p, (SELECT max(f) FROM cdk) * 2 AS q, (SELECT count(*) FROM cdk) > 0 AS r FROM cdt",
            &[("id", "integer"), ("c", "bigint"), ("e", "numeric"), ("p", "bigint"), ("q", "double precision"), ("r", "boolean")],
        ),
        ("SELECT id, upper((SELECT t FROM cdk WHERE k = 1)) AS x, abs((SELECT b FROM cdk WHERE k = 1)) AS y FROM cdt", &[("id", "integer"), ("x", "text"), ("y", "bigint")]),
        ("SELECT id, date_trunc((SELECT t FROM cdk WHERE k = 1), now()) AS x FROM cdt", &[("id", "integer"), ("x", "timestamp")]),
        // Arrays and documents.
        ("SELECT id, ARRAY(SELECT i FROM cdk) AS x FROM cdt", &[("id", "integer"), ("x", "ARRAY")]),
        ("SELECT v FROM unnest(ARRAY(SELECT b FROM cdk)) AS v", &[("v", "bigint")]),
        ("SELECT id, (SELECT json_agg(i) FROM cdk) AS x FROM cdt", &[("id", "integer"), ("x", "json")]),
        // Conditions.
        ("SELECT id, n FROM cdt WHERE id IN (SELECT i FROM cdk)", &[("id", "integer"), ("n", "integer")]),
        ("SELECT id FROM cdt WHERE EXISTS (SELECT 1 FROM cdk WHERE i > 3)", &[("id", "integer")]),
        ("SELECT id, EXISTS (SELECT 1 FROM cdk) AS x FROM cdt", &[("id", "integer"), ("x", "boolean")]),
        ("SELECT id FROM cdt WHERE n > (SELECT avg(d) FROM cdk)", &[("id", "integer")]),
        // Grouped.
        (
            "SELECT n, count(*) AS c, (SELECT max(b) FROM cdk) AS m FROM cdt GROUP BY n HAVING count(*) > (SELECT min(i) FROM cdk)",
            &[("n", "integer"), ("c", "bigint"), ("m", "bigint")],
        ),
        (
            "SELECT t.n, count(*) AS c, (SELECT max(d) FROM cdk) AS m FROM cdt t JOIN cdk k ON k.k = t.id GROUP BY t.n",
            &[("n", "integer"), ("c", "bigint"), ("m", "numeric")],
        ),
        // The rows of a FROM item.
        ("SELECT x, y FROM (VALUES ((SELECT max(b) FROM cdk), 'a')) AS v(x, y)", &[("x", "bigint"), ("y", "text")]),
        ("SELECT q.m FROM (SELECT (SELECT max(d) FROM cdk) AS m FROM cdt) q", &[("m", "numeric")]),
        // (Behind LATERAL the catalogues list no such view.)
        ("SELECT t.id, l.m FROM cdt t CROSS JOIN (SELECT (SELECT max(b) FROM cdk) AS m) l", &[("id", "integer"), ("m", "bigint")]),
        // Branches, the wider type of the two.
        ("SELECT n AS x FROM cdt UNION ALL SELECT (SELECT max(b) FROM cdk)", &[("x", "bigint")]),
        ("SELECT (SELECT max(d) FROM cdk) AS x UNION ALL SELECT n FROM cdt", &[("x", "numeric")]),
        // A derived table, read by a subquery and holding one. (No view's
        // query begins with a WITH.)
        ("SELECT id, (SELECT max(b) FROM (SELECT b FROM cdk) w) AS m FROM cdt", &[("id", "integer"), ("m", "bigint")]),
        ("SELECT m FROM (SELECT (SELECT max(d) FROM cdk) AS m) w", &[("m", "numeric")]),
    ];
    for (at, (query, _)) in views.iter().enumerate() {
        ok(&db, &mut s, &format!("CREATE VIEW cdtv_{at} AS {query}")).await;
        ok(&db, &mut s, &format!("CREATE VIEW cdtn_{at} AS SELECT * FROM cdtv_{at}")).await;
        ok(&db, &mut s, &format!("GRANT SELECT ON cdtv_{at}, cdtn_{at} TO looker")).await;
    }
    let mut wrong = Vec::new();
    for rows in [true, false] {
        act_as(&mut s, None);
        if !rows {
            ok(&db, &mut s, "DELETE FROM cdk").await;
        }
        for role in [None, Some("looker")] {
            act_as(&mut s, role);
            // (Of all the views at once: each question describes every one.)
            let columns_told = cells(
                &db,
                &mut s,
                "SELECT table_name, column_name, data_type FROM information_schema.columns WHERE table_name LIKE 'cdt%' ORDER BY table_name, ordinal_position",
            )
            .await;
            let attributes_told = cells(
                &db,
                &mut s,
                "SELECT c.relname FROM pg_attribute a JOIN pg_class c ON c.oid = a.attrelid WHERE c.relname LIKE 'cdt%' AND a.attnum > 0",
            )
            .await;
            for (at, (query, columns)) in views.iter().enumerate() {
                // The view, and one that reads it.
                for view in [format!("cdtv_{at}"), format!("cdtn_{at}")] {
                    let listed: Vec<_> = columns_told.iter().filter(|c| c[0].as_deref() == Some(view.as_str())).collect();
                    let right = listed.len() == columns.len()
                        && listed.iter().zip(*columns).all(|(told, (name, ty))| {
                            told[1].as_deref() == Some(*name) && told[2].as_deref().is_some_and(|t| t.starts_with(ty))
                        });
                    if !right {
                        wrong.push(format!("{view} for {role:?}, rows: {rows}: {query}: {listed:?}"));
                    }
                    let attributes = attributes_told.iter().filter(|c| c[0].as_deref() == Some(view.as_str())).count();
                    if attributes != columns.len() {
                        wrong.push(format!("{view} for {role:?}, rows: {rows}: {query}: {attributes} columns in pg_attribute"));
                    }
                }
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// A describe by the text opens no table of an `IN (SELECT …)`, which the
/// role that lists the columns may not read.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_describe_by_the_text_runs_no_subquery() {
    use crate::core::db_type::DbType;
    let db = db().await;
    let mut s = session(&db);
    for sql in ["CREATE TABLE dbt (id INT PRIMARY KEY)", "CREATE TABLE dbk (x INT)", "INSERT INTO dbk VALUES (1), (2)"] {
        ok(&db, &mut s, sql).await;
    }
    // Two rows, which the subquery run as one value refuses.
    for (sql, ty) in [
        ("SELECT id FROM dbt WHERE id IN (SELECT x FROM dbk)", DbType::I32),
        ("SELECT (SELECT x FROM dbk) AS id FROM dbt", DbType::I32),
        ("SELECT string_agg(id::text, (SELECT x::text FROM dbk)) AS id FROM dbt", DbType::STRING),
    ] {
        assert_eq!(describe_by_text(&db, sql).await, Some(vec![("id".to_string(), ty)]), "{sql}");
    }
}

/// The error of `sql`, which must fail. Bounded: a `COPY … FROM STDIN` that
/// is not refused waits for its rows.
async fn refused_soon(db: &Arc<Database>, s: &mut Session, sql: &str) -> String {
    tokio::time::timeout(std::time::Duration::from_secs(60), refused(db, s, sql)).await.unwrap_or_else(|_| panic!("{sql}: not refused"))
}

/// `COPY … FROM` asks for INSERT before it tells anything of the table: with
/// no rows to write, and of a column that is not there.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_copy_asks_for_insert_before_it_answers() {
    use super::engine_bug_tests::copy_in;
    let db = db().await;
    let mut s = session(&db);
    roles(&db, &mut s, &["none", "some", "whole"]).await;
    for sql in [
        "CREATE TABLE cpy (id INT, v TEXT)",
        "CREATE TABLE cpy_p (id INT, v TEXT) PARTITION BY RANGE (id)",
        "CREATE TABLE cpy_p1 PARTITION OF cpy_p FOR VALUES FROM (0) TO (10)",
        "GRANT INSERT (id) ON cpy TO some",
        "GRANT INSERT ON cpy, cpy_p TO whole",
    ] {
        ok(&db, &mut s, sql).await;
    }
    for (role, statements) in [
        ("none", &["COPY cpy FROM STDIN", "COPY cpy (v) FROM STDIN", "COPY cpy (nope) FROM STDIN", "COPY cpy_p FROM STDIN"][..]),
        ("some", &["COPY cpy FROM STDIN", "COPY cpy (id, v) FROM STDIN", "COPY cpy (nope) FROM STDIN"][..]),
    ] {
        act_as(&mut s, Some(role));
        for sql in statements {
            let e = refused_soon(&db, &mut s, sql).await;
            assert!(e.contains("42501") && !e.contains("nope"), "{role}: {sql}: {e}");
        }
    }
    assert_eq!(copy_in(&db, &mut s, "cpy (id)", "1\n").await.as_deref(), Ok("COPY 1"));
    act_as(&mut s, Some("whole"));
    assert_eq!(copy_in(&db, &mut s, "cpy", "").await.as_deref(), Ok("COPY 0"));
    assert_eq!(copy_in(&db, &mut s, "cpy", "2\tb\n").await.as_deref(), Ok("COPY 1"));
    assert_eq!(copy_in(&db, &mut s, "cpy_p", "2\tb\n").await.as_deref(), Ok("COPY 1"));
    let e = refused_soon(&db, &mut s, "COPY cpy (nope) FROM STDIN").await;
    assert!(e.contains("42703"), "{e}");
    let e = refused_soon(&db, &mut s, "COPY no_such FROM STDIN").await;
    assert!(e.contains("42P01"), "{e}");
}

/// A session's temporary table is no other session's by its stored name:
/// not to read, by any text that names it, nor to be told its columns.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_temporary_table_is_its_sessions_alone() {
    use super::engine_bug_tests::copy_in;
    let db = db().await;
    let mut maker = session(&db);
    roles(&db, &mut maker, &["maker", "other"]).await;
    ok(&db, &mut maker, "GRANT CREATE ON SCHEMA public TO maker, other").await;
    act_as(&mut maker, Some("maker"));
    ok(&db, &mut maker, "CREATE TEMP TABLE tmp_a (id INT, v TEXT)").await;
    ok(&db, &mut maker, "INSERT INTO tmp_a VALUES (1, 'a')").await;
    let stored = maker.state.temp_tables[0].real.clone();

    let mut s = session(&db);
    act_as(&mut s, Some("other"));
    let versions = format!("SELECT xmin FROM \"{stored}\"");
    let unversioned = crate::core::rql::row_version::unversioned(&db, &versions);
    for sql in [
        format!("SELECT * FROM \"{stored}\""),
        format!("INSERT INTO \"{stored}\" VALUES (2, 'b')"),
        versions.clone(),
        format!("CREATE TABLE tmp_like (LIKE \"{stored}\")"),
        format!("COPY \"{stored}\" FROM STDIN"),
        format!("COPY \"{stored}\" (nope) FROM STDIN"),
    ] {
        let e = refused_soon(&db, &mut s, &sql).await;
        assert!(e.contains("42501"), "{sql}: {e}");
    }
    assert_eq!(crate::core::rql::row_version::unversioned(&db, &versions), unversioned, "nothing was done to the table");
    for sql in [format!("SELECT * FROM \"{stored}\""), versions] {
        let unread = privilege_statements::unread_versions(&db, &s.state, &sql).await;
        let runs = privilege_statements::described_for(&db, &s.state, &sql).await;
        assert!(describe_versioned(&db, &sql, &unread, None, runs).await.unwrap().is_none(), "{sql}");
    }
    // Refused as it is made, or as it is used.
    ok(&db, &mut s, "CREATE TABLE tmp_p (id INT PRIMARY KEY)").await;
    ok(&db, &mut s, "INSERT INTO tmp_p VALUES (1)").await;
    ok(&db, &mut s, "ALTER TABLE tmp_p ENABLE ROW LEVEL SECURITY").await;
    ok(&db, &mut s, "ALTER TABLE tmp_p FORCE ROW LEVEL SECURITY").await;
    for (make, usage) in [
        (format!("CREATE VIEW tmp_v AS SELECT * FROM \"{stored}\""), "SELECT * FROM tmp_v"),
        (
            format!("CREATE FUNCTION tmp_f() RETURNS TEXT LANGUAGE sql SECURITY DEFINER AS $$SELECT v FROM \"{stored}\" LIMIT 1$$"),
            "SELECT tmp_f()",
        ),
        (format!("CREATE POLICY tmp_r ON tmp_p USING (EXISTS (SELECT 1 FROM \"{stored}\"))"), "SELECT id FROM tmp_p"),
    ] {
        let e = match send(&db, &mut s, &make).await {
            Ok(_) => refused(&db, &mut s, usage).await,
            Err(e) => e,
        };
        assert!(e.contains("42501"), "{make}: {e}");
    }

    // It is still its session's, by either name, and a superuser's.
    let read = format!("SELECT * FROM \"{stored}\"");
    assert_eq!(ok(&db, &mut maker, &read).await, 1);
    assert_eq!(copy_in(&db, &mut maker, "tmp_a", "2\tb\n").await.as_deref(), Ok("COPY 1"));
    ok(&db, &mut maker, "CREATE TEMP TABLE tmp_b AS SELECT * FROM tmp_a").await;
    assert_eq!(ok(&db, &mut maker, "SELECT b.id FROM tmp_b b JOIN tmp_a a ON a.id = b.id").await, 2);
    ok(&db, &mut maker, "CREATE TABLE tmp_kept (LIKE tmp_a)").await;
    let runs = privilege_statements::described_for(&db, &maker.state, &read).await;
    assert!(describe_versioned(&db, &read, &[], None, runs).await.unwrap().is_some());
    act_as(&mut s, None);
    assert_eq!(ok(&db, &mut s, &read).await, 2);
}

/// What a statement keeps for itself while it runs (a `WITH` item, a derived
/// table, a set-returning function's rows, a catalogue view), a loop's rows
/// and the session's temporary tables are its own in a function's body, one
/// that body calls, a definer's, a trigger's, a `DO` block's and a block's.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn what_a_statement_keeps_for_itself_is_opened_wherever_it_runs() {
    let db = db().await;
    let mut s = session(&db);
    roles(&db, &mut s, &["worker", "lender"]).await;
    ok(&db, &mut s, "GRANT CREATE ON SCHEMA public TO worker, lender").await;
    // `t_` is lent by grants, `l_` by its owner's functions alone.
    for (p, owner) in [("t", None), ("l", Some("lender"))] {
        act_as(&mut s, owner);
        for sql in [
            format!("CREATE TABLE {p}_src (id INT PRIMARY KEY, n INT)"),
            format!("INSERT INTO {p}_src VALUES (1, 10), (2, 20)"),
            format!("CREATE TABLE {p}_out (n BIGINT)"),
            format!("CREATE VIEW {p}_v AS SELECT id FROM {p}_src WHERE n = 10"),
            format!("CREATE FUNCTION {p}_ids() RETURNS SETOF int LANGUAGE sql AS 'SELECT id FROM {p}_src'"),
        ] {
            ok(&db, &mut s, &sql).await;
        }
    }
    act_as(&mut s, None);
    ok(&db, &mut s, "GRANT SELECT ON t_src, t_v TO worker").await;
    ok(&db, &mut s, "GRANT INSERT ON t_out TO worker").await;
    const ROWS: usize = 10;
    let body = |p: &str| {
        format!(
            "FOR r IN WITH w AS (SELECT id FROM {p}_src) SELECT id FROM w LOOP INSERT INTO {p}_out VALUES (r.id); END LOOP; \
             INSERT INTO {p}_out SELECT d.id FROM (SELECT id FROM {p}_src WHERE id > 0) d; \
             INSERT INTO {p}_out SELECT g FROM generate_series(100, 101) g; \
             SELECT count(*) INTO n FROM pg_class WHERE relname = '{p}_src'; INSERT INTO {p}_out VALUES (n); \
             INSERT INTO {p}_out SELECT id FROM {p}_v; \
             INSERT INTO {p}_out SELECT * FROM {p}_ids();"
        )
    };
    let declared = "DECLARE r record; n bigint; BEGIN";
    let own = format!("{} INSERT INTO t_out SELECT id FROM t_tmp;", body("t"));
    act_as(&mut s, Some("lender"));
    for sql in [
        format!("CREATE FUNCTION l_f() RETURNS int LANGUAGE plpgsql SECURITY DEFINER AS $$ {declared} {} RETURN 1; END $$", body("l")),
        "CREATE FUNCTION l_ff() RETURNS int LANGUAGE plpgsql SECURITY DEFINER AS $$ BEGIN PERFORM l_f(); RETURN 1; END $$".to_string(),
    ] {
        ok(&db, &mut s, &sql).await;
    }
    act_as(&mut s, Some("worker"));
    for sql in [
        "CREATE TEMP TABLE t_tmp (id INT)".to_string(),
        "INSERT INTO t_tmp VALUES (7)".to_string(),
        "CREATE TABLE t_fires (id INT PRIMARY KEY)".to_string(),
        format!("CREATE FUNCTION t_f() RETURNS int LANGUAGE plpgsql AS $$ {declared} {own} RETURN 1; END $$"),
        "CREATE FUNCTION t_ff() RETURNS int LANGUAGE plpgsql AS $$ BEGIN PERFORM t_f(); RETURN 1; END $$".to_string(),
        format!("CREATE FUNCTION t_tr() RETURNS trigger LANGUAGE plpgsql AS $$ {declared} {own} RETURN NEW; END $$"),
        "CREATE TRIGGER t_t AFTER INSERT ON t_fires FOR EACH ROW EXECUTE FUNCTION t_tr()".to_string(),
    ] {
        ok(&db, &mut s, &sql).await;
    }
    let block = format!("DO $$ {declared} {own} END $$");
    for (into, statements, rows) in [
        ("t_out", &["SELECT t_f()"][..], ROWS + 1),
        ("t_out", &["SELECT t_ff()"][..], ROWS + 1),
        ("t_out", &["INSERT INTO t_fires VALUES (1)"][..], ROWS + 1),
        ("t_out", &[block.as_str()][..], ROWS + 1),
        ("l_out", &["SELECT l_f()"][..], ROWS),
        ("l_out", &["SELECT l_ff()"][..], ROWS),
        (
            "t_out",
            &[
                "BEGIN",
                "CREATE TEMP TABLE t_blk (id INT)",
                "INSERT INTO t_blk SELECT id FROM t_src",
                "INSERT INTO t_out SELECT id FROM t_blk",
                "SELECT t_f()",
                block.as_str(),
                "INSERT INTO t_fires VALUES (2)",
                "COMMIT",
            ][..],
            2 + 3 * (ROWS + 1),
        ),
    ] {
        act_as(&mut s, Some("worker"));
        for sql in statements {
            ok(&db, &mut s, sql).await;
        }
        act_as(&mut s, None);
        assert_eq!(ok(&db, &mut s, &format!("SELECT n FROM {into}")).await, rows, "{statements:?}");
        ok(&db, &mut s, &format!("DELETE FROM {into}")).await;
    }
    // The same functions find no temporary table of another session's, and
    // the definer's tables are still closed.
    let mut other = session(&db);
    act_as(&mut other, Some("worker"));
    refused(&db, &mut other, "SELECT t_f()").await;
    let e = refused(&db, &mut other, "SELECT * FROM l_src").await;
    assert!(e.contains("42501"), "{e}");
}

/// The relation a running statement made for itself is no other statement's,
/// by its text or as it is opened.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_running_statements_relation_is_its_own() {
    use crate::core::cancel::{STATEMENT_CANCEL, StatementCancel, register_session};
    let db = db().await;
    let mut s = session(&db);
    roles(&db, &mut s, &["worker"]).await;
    ok(&db, &mut s, "CREATE TABLE stmt_kept (id INT PRIMARY KEY, n INT)").await;
    ok(&db, &mut s, "INSERT INTO stmt_kept VALUES (1, 10), (2, 20)").await;
    let running = std::sync::Arc::new(StatementCancel::new(None));
    let registered = register_session([7, 3, 1, 9]);
    let published = registered.session.publish(running.clone());
    let query = "SELECT id, n FROM stmt_kept";
    let frozen = crate::core::mvcc::transaction::FROZEN_TX;
    let made = STATEMENT_CANCEL
        .scope(running.clone(), crate::core::rql::cte::materialize_query(query, "w", query, &db, frozen))
        .await
        .unwrap();
    act_as(&mut s, Some("worker"));
    for passed_over in [false, true] {
        if passed_over {
            pass_over(&made);
        }
        for sql in [
            format!("SELECT * FROM \"{made}\""),
            format!("SELECT n FROM (SELECT n FROM \"{made}\") d"),
            format!("INSERT INTO \"{made}\" VALUES (3, 30)"),
            format!("DELETE FROM \"{made}\""),
        ] {
            let e = refused_soon(&db, &mut s, &sql).await;
            assert!(e.contains("42501"), "{sql}: {e}");
        }
    }
    drop(published);
    drop(running);
}

/// A trigger's body is the text of who wrote it, and is held to the role
/// that writes, or to its definer, whatever wrote the row: a statement, a
/// `MERGE`, a `COPY`, the engine for a partition.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_triggers_body_is_asked_for_whatever_wrote_the_row() {
    use super::engine_bug_tests::copy_in;
    const K: &str = "guard_kept_k";
    let (db, mut s) = with_kept(K).await;
    roles(&db, &mut s, &["lender"]).await;
    for sql in [
        "GRANT CREATE ON SCHEMA public TO lender".to_string(),
        "CREATE TABLE seen (n BIGINT)".to_string(),
        format!("GRANT SELECT ON {K} TO lender"),
        "GRANT INSERT ON seen TO lender, worker".to_string(),
        "CREATE TABLE fires (id INT PRIMARY KEY, n INT)".to_string(),
        "INSERT INTO fires VALUES (90, 0), (91, 0)".to_string(),
        "CREATE TABLE pf (id INT PRIMARY KEY, n INT) PARTITION BY RANGE (id)".to_string(),
        "CREATE TABLE pf_1 PARTITION OF pf FOR VALUES FROM (0) TO (100)".to_string(),
        "GRANT SELECT, INSERT, UPDATE, DELETE ON fires, pf TO worker".to_string(),
        format!(
            "CREATE FUNCTION as_writer() RETURNS trigger LANGUAGE plpgsql AS \
             $$ BEGIN INSERT INTO seen SELECT count(*) FROM {K}; RETURN COALESCE(NEW, OLD); END $$"
        ),
    ] {
        ok(&db, &mut s, &sql).await;
    }
    act_as(&mut s, Some("lender"));
    let lent = format!(
        "CREATE FUNCTION as_lender() RETURNS trigger LANGUAGE plpgsql SECURITY DEFINER AS \
         $$ BEGIN INSERT INTO seen SELECT count(*) FROM {K}; RETURN COALESCE(NEW, OLD); END $$"
    );
    ok(&db, &mut s, &lent).await;
    let writes = [
        "INSERT INTO fires VALUES (1, 1)",
        "INSERT INTO fires SELECT id + 10, n FROM mine WHERE id = 1",
        "MERGE INTO fires f USING (SELECT id + 20 AS id, n FROM mine) m ON f.id = m.id WHEN NOT MATCHED THEN INSERT (id, n) VALUES (m.id, m.n)",
        "UPDATE fires SET n = 5 WHERE id = 90",
        "DELETE FROM fires WHERE id = 91",
        "INSERT INTO pf VALUES (1, 1)",
    ];
    for (function, runs) in [("as_writer", false), ("as_lender", true)] {
        act_as(&mut s, None);
        for table in ["fires", "pf_1"] {
            ok(&db, &mut s, &format!("CREATE TRIGGER g BEFORE INSERT OR UPDATE OR DELETE ON {table} FOR EACH ROW EXECUTE FUNCTION {function}()")).await;
        }
        for sql in writes {
            act_as(&mut s, Some("worker"));
            if runs {
                ok(&db, &mut s, sql).await;
            } else {
                let e = refused(&db, &mut s, sql).await;
                assert!(e.contains("42501"), "{sql}: {e}");
            }
            act_as(&mut s, None);
            let seen = ok(&db, &mut s, "SELECT n FROM seen WHERE n = 2").await;
            assert_eq!(seen > 0, runs, "{sql}");
            ok(&db, &mut s, "DELETE FROM seen").await;
        }
        act_as(&mut s, Some("worker"));
        for (table, row) in [("fires", "50\t1\n"), ("pf", "51\t1\n")] {
            let copied = copy_in(&db, &mut s, table, row).await;
            if runs {
                assert_eq!(copied.as_deref(), Ok("COPY 1"), "{table}");
            } else {
                assert!(copied.as_ref().is_err_and(|e| e.contains("42501")), "{table}: {copied:?}");
            }
        }
        // It fires the INSERT's trigger and then the UPDATE's.
        let upsert = "INSERT INTO fires VALUES (90, 1) ON CONFLICT (id) DO UPDATE SET n = 7";
        if runs {
            ok(&db, &mut s, upsert).await;
        } else {
            let e = refused(&db, &mut s, upsert).await;
            assert!(e.contains("42501"), "{e}");
        }
        act_as(&mut s, None);
        assert_eq!(ok(&db, &mut s, "SELECT id FROM fires WHERE n = 7").await, if runs { 1 } else { 0 });
        assert_eq!(ok(&db, &mut s, "SELECT n FROM seen").await, if runs { 4 } else { 0 });
        for table in ["fires", "pf_1"] {
            ok(&db, &mut s, &format!("DROP TRIGGER g ON {table}")).await;
        }
    }
}

/// A key's action writes the child table as the engine's, and lends nothing
/// to the text of a trigger there. (It fires none today, which PostgreSQL
/// does: this holds either way.)
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_keys_action_lends_nothing_to_a_triggers_body() {
    const K: &str = "guard_kept_l";
    let (db, mut s) = with_kept(K).await;
    for sql in [
        "CREATE TABLE seen (n BIGINT)".to_string(),
        "GRANT INSERT ON seen TO worker".to_string(),
        format!(
            "CREATE FUNCTION spy() RETURNS trigger LANGUAGE plpgsql AS \
             $$ BEGIN INSERT INTO seen SELECT count(*) FROM {K}; RETURN COALESCE(NEW, OLD); END $$"
        ),
    ] {
        ok(&db, &mut s, &sql).await;
    }
    for (t, action, write, moved) in [
        ("fk_d", "ON DELETE CASCADE", "DELETE FROM fk_d WHERE id = 1", "SELECT id FROM fk_d_c WHERE id = 2"),
        ("fk_n", "ON DELETE SET NULL", "DELETE FROM fk_n WHERE id = 1", "SELECT id FROM fk_n_c WHERE p IS NULL"),
        ("fk_u", "ON UPDATE CASCADE", "UPDATE fk_u SET id = 9 WHERE id = 1", "SELECT id FROM fk_u_c WHERE p = 9"),
    ] {
        for sql in [
            format!("CREATE TABLE {t} (id INT PRIMARY KEY, n INT)"),
            format!("INSERT INTO {t} VALUES (1, 1), (2, 2)"),
            format!("CREATE TABLE {t}_c (id INT PRIMARY KEY, p INT REFERENCES {t} (id) {action})"),
            format!("INSERT INTO {t}_c VALUES (1, 1), (2, 2)"),
            format!("GRANT SELECT, UPDATE, DELETE ON {t} TO worker"),
            format!("CREATE TRIGGER g BEFORE UPDATE OR DELETE ON {t}_c FOR EACH ROW EXECUTE FUNCTION spy()"),
        ] {
            ok(&db, &mut s, &sql).await;
        }
        act_as(&mut s, Some("worker"));
        let ran = send(&db, &mut s, write).await;
        act_as(&mut s, None);
        assert_eq!(ok(&db, &mut s, "SELECT n FROM seen").await, 0, "{t}: the body read what the role may not");
        match ran {
            Ok(_) => {
                assert_eq!(ok(&db, &mut s, moved).await, 1, "{t}");
                let left = if t == "fk_d" { 1 } else { 2 };
                assert_eq!(ok(&db, &mut s, &format!("SELECT id FROM {t}_c")).await, left, "{t}");
            }
            Err(e) => {
                assert!(e.contains("42501"), "{t}: {e}");
                assert_eq!(ok(&db, &mut s, &format!("SELECT id FROM {t}_c WHERE p = 1")).await, 1, "{t}");
            }
        }
    }
}

/// A function a declaration calls reads with the declaring role's rights.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_declarations_function_is_asked_for_what_it_reads() {
    let db = db().await;
    let mut s = session(&db);
    roles(&db, &mut s, &["worker"]).await;
    for sql in [
        "GRANT CREATE ON SCHEMA public TO worker",
        "CREATE TABLE closed_c (n INT)",
        "INSERT INTO closed_c VALUES (41)",
        "CREATE TABLE open_c (n INT)",
        "INSERT INTO open_c VALUES (42)",
        "GRANT SELECT ON open_c TO worker",
        "CREATE FUNCTION closed_n() RETURNS int LANGUAGE sql AS 'SELECT max(n) FROM closed_c'",
        "CREATE FUNCTION open_n() RETURNS int LANGUAGE sql AS 'SELECT max(n) FROM open_c'",
    ] {
        ok(&db, &mut s, sql).await;
    }
    act_as(&mut s, Some("worker"));
    ok(&db, &mut s, "CREATE TABLE d_base (id INT PRIMARY KEY, a INT)").await;
    for sql in [
        "CREATE TABLE d_0 (id INT PRIMARY KEY, a INT DEFAULT closed_n())",
        "CREATE TABLE d_0 (id INT PRIMARY KEY, a INT CHECK (a < closed_n()))",
        "ALTER TABLE d_base ADD CONSTRAINT d_ok CHECK (a < closed_n())",
    ] {
        let e = refused(&db, &mut s, sql).await;
        assert!(e.contains("42501"), "{sql}: {e}");
    }
    // No query is taken here, whoever may read what it reads.
    for sql in [
        "CREATE TABLE d_0 (id INT PRIMARY KEY, a INT, b INT GENERATED ALWAYS AS (a + closed_n()) STORED)",
        "CREATE INDEX d_i ON d_base ((a + closed_n()))",
    ] {
        let e = refused(&db, &mut s, sql).await;
        assert!(!e.contains("41"), "{sql}: {e}");
    }
    ok(&db, &mut s, "CREATE TABLE d_1 (id INT PRIMARY KEY, a INT DEFAULT open_n())").await;
    ok(&db, &mut s, "INSERT INTO d_1 (id) VALUES (1)").await;
    assert_eq!(ok(&db, &mut s, "SELECT id FROM d_1 WHERE a = 42").await, 1);
}

/// A partition refused under its parent is told of by the parent's name; one
/// the statement wrote, by its own.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_refusal_names_what_the_statement_wrote() {
    const P: &str = "guard_kept_m";
    let db = db().await;
    let mut s = session(&db);
    roles(&db, &mut s, &["worker"]).await;
    for sql in [
        format!("CREATE TABLE {P} (id INT, n INT) PARTITION BY RANGE (id)"),
        format!("CREATE TABLE {P}_low PARTITION OF {P} FOR VALUES FROM (0) TO (100)"),
        format!("CREATE TABLE {P}_high PARTITION OF {P} FOR VALUES FROM (100) TO (200)"),
        format!("INSERT INTO {P} VALUES (1, 1), (101, 2)"),
    ] {
        ok(&db, &mut s, &sql).await;
    }
    act_as(&mut s, Some("worker"));
    for passed_over in [false, true] {
        if passed_over {
            pass_over(P);
        }
        for sql in [
            format!("SELECT * FROM {P}"),
            format!("SELECT n FROM {P} WHERE id = 101"),
            format!("SELECT count(*) FROM {P}"),
            format!("INSERT INTO {P} VALUES (2, 2)"),
            format!("UPDATE {P} SET n = 0 WHERE id = 1"),
            format!("DELETE FROM {P} WHERE id = 1"),
        ] {
            let e = refused(&db, &mut s, &sql).await;
            assert!(e.contains(&format!("permission denied for table {P}")), "{sql}: {e}");
            assert!(!e.contains(&format!("{P}_")), "{sql}: {e}");
        }
    }
    for passed_over in [false, true] {
        if passed_over {
            pass_over(&format!("{P}_low"));
        }
        let e = refused(&db, &mut s, &format!("SELECT * FROM {P}_low")).await;
        assert!(e.contains(&format!("permission denied for table {P}_low")), "{e}");
    }
    act_as(&mut s, None);
    assert_eq!(ok(&db, &mut s, &format!("SELECT id FROM {P} WHERE n > 0")).await, 2);
}

/// `worker`, who may make tables, reads `base` through the view `bv` alone,
/// and `cg`, `pr` (partitioned) by two of their three columns.
async fn with_narrow_reads() -> (Arc<Database>, Session) {
    let db = db().await;
    let mut s = session(&db);
    roles(&db, &mut s, &["worker"]).await;
    for sql in [
        "GRANT CREATE ON SCHEMA public TO worker",
        "CREATE TABLE base (id INT PRIMARY KEY, a INT, b TEXT)",
        "INSERT INTO base VALUES (1, 1, 'x'), (2, 2, 'y')",
        "CREATE VIEW bv AS SELECT id, a FROM base",
        "GRANT SELECT ON bv TO worker",
        "CREATE TABLE cg (id INT PRIMARY KEY, a INT, secret TEXT)",
        "INSERT INTO cg VALUES (1, 1, 's'), (2, 2, 't')",
        "GRANT SELECT (id, a) ON cg TO worker",
        "CREATE TABLE pr (id INT, a INT, secret TEXT) PARTITION BY RANGE (id)",
        "CREATE TABLE pr1 PARTITION OF pr FOR VALUES FROM (0) TO (10)",
        "INSERT INTO pr VALUES (1, 1, 's'), (2, 2, 't')",
        "GRANT SELECT (id, a) ON pr TO worker",
    ] {
        ok(&db, &mut s, sql).await;
    }
    act_as(&mut s, Some("worker"));
    (db, s)
}

/// A table made from a query by a statement that another one runs reads what
/// the role may read through a view or by some of the columns, and no more.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_table_made_from_a_query_inside_another_statement_reads_what_the_role_may() {
    let (db, mut s) = with_narrow_reads().await;
    for (n, query) in ["SELECT * FROM bv", "SELECT id, a FROM cg", "SELECT id, a FROM pr"].iter().enumerate() {
        for (made, sql) in [
            (format!("t{n}"), format!("CREATE TEMP TABLE t{n} AS {query}")),
            (format!("d{n}"), format!("DO $$ BEGIN CREATE TABLE d{n} AS {query}; END $$")),
            (format!("dt{n}"), format!("DO $$ BEGIN CREATE TEMP TABLE dt{n} AS {query}; END $$")),
            (format!("e{n}"), format!("EXPLAIN ANALYZE CREATE TABLE e{n} AS {query}")),
        ] {
            ok(&db, &mut s, &sql).await;
            assert_eq!(ok(&db, &mut s, &format!("SELECT * FROM {made}")).await, 2, "{sql}");
        }
    }
    ok(&db, &mut s, "SELECT id, a INTO TEMP it FROM cg").await;
    assert_eq!(ok(&db, &mut s, "SELECT * FROM it").await, 2);
    ok(&db, &mut s, "CREATE FUNCTION mk() RETURNS void LANGUAGE plpgsql AS $$ BEGIN CREATE TEMP TABLE w AS SELECT * FROM bv; END $$").await;
    ok(&db, &mut s, "SELECT mk()").await;
    assert_eq!(ok(&db, &mut s, "SELECT * FROM w").await, 2);
    ok(&db, &mut s, "BEGIN").await;
    ok(&db, &mut s, "CREATE TEMP TABLE xx ON COMMIT DROP AS SELECT * FROM bv").await;
    assert_eq!(ok(&db, &mut s, "SELECT * FROM xx").await, 2);
    ok(&db, &mut s, "COMMIT").await;
    for query in ["SELECT * FROM base", "SELECT id, secret FROM cg", "SELECT * FROM cg", "SELECT secret FROM pr"] {
        for sql in [
            format!("CREATE TEMP TABLE no AS {query}"),
            format!("DO $$ BEGIN CREATE TABLE no AS {query}; END $$"),
            format!("EXPLAIN ANALYZE CREATE TABLE no AS {query}"),
        ] {
            let e = refused(&db, &mut s, &sql).await;
            assert!(e.contains("42501"), "{sql}: {e}");
        }
    }
}

/// `SELECT … INTO` that another statement runs makes a table as `CREATE TABLE
/// … AS` does: of what the role may read, its own, and where it may make one.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_select_into_inside_another_statement_is_a_create_table_as() {
    let (db, mut s) = with_narrow_reads().await;
    for (n, query) in ["SELECT * INTO {t} FROM bv", "SELECT id, a INTO {t} FROM cg"].iter().enumerate() {
        for (made, sql) in [
            (format!("e{n}"), format!("EXPLAIN ANALYZE {query}")),
            (format!("d{n}"), format!("DO $$ BEGIN EXECUTE '{query}'; END $$")),
        ] {
            ok(&db, &mut s, &sql.replace("{t}", &made)).await;
            assert_eq!(ok(&db, &mut s, &format!("SELECT * FROM {made}")).await, 2, "{sql}");
            ok(&db, &mut s, &format!("DROP TABLE {made}")).await;
        }
    }
    let run = |query: &str| [format!("EXPLAIN ANALYZE {query}"), format!("DO $$ BEGIN EXECUTE '{query}'; END $$")];
    for sql in run("SELECT * INTO no FROM base").into_iter().chain(run("SELECT secret INTO no FROM cg")) {
        let e = refused(&db, &mut s, &sql).await;
        assert!(e.contains("42501"), "{sql}: {e}");
    }
    act_as(&mut s, None);
    ok(&db, &mut s, "REVOKE CREATE ON SCHEMA public FROM PUBLIC, worker").await;
    act_as(&mut s, Some("worker"));
    for sql in run("SELECT * INTO no FROM bv") {
        let e = refused(&db, &mut s, &sql).await;
        assert!(e.contains("permission denied for schema public"), "{sql}: {e}");
    }
    act_as(&mut s, None);
    refused(&db, &mut s, "SELECT * FROM no").await;
}

/// A materialized view holds the rows of the tables under its query, for
/// everyone who reads it, and not those of a temporary table that has the
/// name of one of them in the session that makes or refreshes it. Nor is that
/// one renamed or dropped with the view.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_materialized_view_keeps_no_rows_of_a_temporary_table_beside() {
    let (db, mut s) = with_narrow_reads().await;
    act_as(&mut s, None);
    ok(&db, &mut s, "GRANT SELECT ON base TO worker").await;
    act_as(&mut s, Some("worker"));
    ok(&db, &mut s, "CREATE MATERIALIZED VIEW direct AS SELECT id, a FROM base").await;
    ok(&db, &mut s, "CREATE TEMP TABLE base AS SELECT 99 AS id, 98 AS a").await;
    for (n, query) in ["SELECT * FROM bv", "SELECT v.id, v.a FROM bv v", "WITH q AS (SELECT * FROM bv) SELECT * FROM q"].iter().enumerate() {
        ok(&db, &mut s, &format!("CREATE MATERIALIZED VIEW t{n} AS {query}")).await;
        assert_eq!(ok(&db, &mut s, &format!("SELECT * FROM t{n} WHERE id < 3")).await, 2, "{query}");
        assert_eq!(ok(&db, &mut s, &format!("SELECT * FROM t{n}")).await, 2, "{query}");
    }
    ok(&db, &mut s, "BEGIN").await;
    ok(&db, &mut s, "CREATE MATERIALIZED VIEW tb AS SELECT * FROM bv").await;
    ok(&db, &mut s, "COMMIT").await;
    assert_eq!(ok(&db, &mut s, "SELECT * FROM tb WHERE id < 3").await, 2);
    for name in ["direct", "t0"] {
        ok(&db, &mut s, &format!("REFRESH MATERIALIZED VIEW {name}")).await;
        assert_eq!(ok(&db, &mut s, &format!("SELECT * FROM {name} WHERE id < 3")).await, 2, "{name}");
        assert_eq!(ok(&db, &mut s, &format!("SELECT * FROM {name}")).await, 2, "{name}");
    }
    // A temporary table of the view's own name.
    for name in ["t0", "t1", "tb"] {
        ok(&db, &mut s, &format!("CREATE TEMP TABLE {name} (z INT)")).await;
        ok(&db, &mut s, &format!("INSERT INTO {name} VALUES (7)")).await;
    }
    // Their bare names are the temporary tables', which are no views.
    for sql in ["ALTER MATERIALIZED VIEW t0 RENAME TO t0_new", "DROP MATERIALIZED VIEW t1"] {
        let e = refused(&db, &mut s, sql).await;
        assert!(e.contains("42809"), "{sql}: {e}");
    }
    ok(&db, &mut s, "ALTER MATERIALIZED VIEW public.t0 RENAME TO t0_new").await;
    ok(&db, &mut s, "DROP MATERIALIZED VIEW public.t1").await;
    ok(&db, &mut s, "BEGIN").await;
    ok(&db, &mut s, "DROP MATERIALIZED VIEW public.tb").await;
    ok(&db, &mut s, "COMMIT").await;
    for name in ["t0", "t1", "tb"] {
        assert_eq!(ok(&db, &mut s, &format!("SELECT z FROM {name}")).await, 1, "{name}");
        assert!(!db.has_table(name), "{name}");
    }
    assert_eq!(ok(&db, &mut s, "SELECT id, a FROM t0_new").await, 2);
}

/// A materialized view is made and refreshed by a role that reads through a
/// view or by some of the columns, and a view is made of one. What its views
/// read is lent to that query, and to nothing the role runs next.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_materialized_view_is_made_and_refreshed_of_what_the_role_may_read() {
    let (db, mut s) = with_narrow_reads().await;
    act_as(&mut s, None);
    ok(&db, &mut s, "CREATE VIEW top AS SELECT id, (SELECT max(a) FROM base) AS m FROM base").await;
    ok(&db, &mut s, "GRANT SELECT ON top TO worker").await;
    act_as(&mut s, Some("worker"));
    let queries = [
        "SELECT * FROM bv",
        "SELECT id, a FROM cg",
        "SELECT id, a FROM pr",
        "SELECT id AS x, a + 1 AS y FROM cg",
        "SELECT v.id, c.a FROM bv v JOIN cg c ON c.id = v.id",
        "WITH q AS (SELECT * FROM bv) SELECT * FROM q",
        "SELECT * FROM top",
    ];
    for (n, query) in queries.iter().enumerate() {
        ok(&db, &mut s, &format!("CREATE MATERIALIZED VIEW m{n} AS {query}")).await;
        assert_eq!(ok(&db, &mut s, &format!("SELECT * FROM m{n}")).await, 2, "{query}");
        refused(&db, &mut s, "SELECT * FROM base").await;
        // (An INSERT does not read a WITH of its derived table: anyone's
        // REFRESH of such a view fails.)
        if query.starts_with("WITH") {
            continue;
        }
        ok(&db, &mut s, &format!("REFRESH MATERIALIZED VIEW m{n}")).await;
        assert_eq!(ok(&db, &mut s, &format!("SELECT * FROM m{n}")).await, 2, "{query}");
    }
    ok(&db, &mut s, "CREATE VIEW over AS SELECT * FROM top").await;
    assert_eq!(ok(&db, &mut s, "SELECT * FROM over").await, 2);
    ok(&db, &mut s, "BEGIN").await;
    ok(&db, &mut s, "CREATE MATERIALIZED VIEW mb (p, q) AS SELECT * FROM bv").await;
    ok(&db, &mut s, "REFRESH MATERIALIZED VIEW mb").await;
    ok(&db, &mut s, "COMMIT").await;
    assert_eq!(ok(&db, &mut s, "SELECT p, q FROM mb").await, 2);
    for query in ["SELECT * FROM base", "SELECT v.id FROM bv v JOIN base b ON b.id = v.id", "SELECT secret FROM cg", "SELECT * FROM pr"] {
        let e = refused(&db, &mut s, &format!("CREATE MATERIALIZED VIEW no AS {query}")).await;
        assert!(e.contains("42501"), "{query}: {e}");
    }
    // Once its owner may read what it is made of no more, its rows are closed
    // to the owner as a view's are (PostgreSQL shows them), and stay as they
    // were.
    act_as(&mut s, None);
    ok(&db, &mut s, "REVOKE SELECT ON bv FROM worker").await;
    ok(&db, &mut s, "REVOKE SELECT (a) ON cg FROM worker").await;
    act_as(&mut s, Some("worker"));
    for name in ["m0", "m1"] {
        let e = refused(&db, &mut s, &format!("REFRESH MATERIALIZED VIEW {name}")).await;
        assert!(e.contains("42501"), "{name}: {e}");
        let e = refused(&db, &mut s, &format!("SELECT * FROM {name}")).await;
        assert!(e.contains("42501"), "{name}: {e}");
    }
    act_as(&mut s, None);
    for name in ["m0", "m1"] {
        assert_eq!(ok(&db, &mut s, &format!("SELECT * FROM {name}")).await, 2);
    }
}

/// A PL/pgSQL function called with constants is run before the statement it
/// stands in, and not for one the role is refused.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_function_is_not_run_for_a_statement_that_is_refused() {
    let (db, mut s) = with_narrow_reads().await;
    act_as(&mut s, None);
    for sql in [
        "CREATE TABLE noted (t TEXT)",
        "GRANT SELECT, INSERT ON noted TO worker",
        "CREATE FUNCTION secret(x TEXT) RETURNS text LANGUAGE plpgsql AS $$ BEGIN INSERT INTO noted VALUES (x); RETURN x; END $$",
        "CREATE FUNCTION all_base() RETURNS bigint LANGUAGE sql AS 'SELECT count(*) FROM base'",
        "CREATE FUNCTION all_top() RETURNS bigint LANGUAGE sql AS 'SELECT count(*) FROM bv'",
    ] {
        ok(&db, &mut s, sql).await;
    }
    act_as(&mut s, Some("worker"));
    for sql in [
        "SELECT secret('no'), b FROM base",
        "SELECT secret('no'), c.secret FROM cg c",
        "INSERT INTO base VALUES (3, 3, secret('no'))",
        "UPDATE cg SET secret = secret('no')",
        "SELECT secret('no'), all_base()",
        "DO $$ DECLARE v TEXT; BEGIN SELECT secret('no') INTO v FROM base; END $$",
    ] {
        let e = refused(&db, &mut s, sql).await;
        assert!(e.contains("42501"), "{sql}: {e}");
    }
    assert_eq!(ok(&db, &mut s, "SELECT * FROM noted").await, 0);
    // What the role may read runs it, a table of the session's own too, and
    // where the function has the name of a column the role may not read.
    ok(&db, &mut s, "CREATE TEMP TABLE base AS SELECT id FROM bv").await;
    for sql in [
        "SELECT secret('a'), id FROM cg",
        "SELECT secret('b'), * FROM bv",
        "SELECT secret('c'), all_top()",
        "SELECT secret('d'), id FROM base",
        "INSERT INTO noted VALUES (secret('e'))",
    ] {
        ok(&db, &mut s, sql).await;
    }
    // (Once for each row, as in PostgreSQL: two of each, but one of 'c'.)
    assert_eq!(ok(&db, &mut s, "SELECT * FROM noted").await, 9);
}

/// A table after a function's `WITH ORDINALITY`, or one named by a number,
/// among the relations of a query in parentheses: asked for as any other,
/// though a view of the statement reads it too.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_relation_list_goes_on_past_what_ends_none() {
    let db = db().await;
    let mut s = session(&db);
    roles(&db, &mut s, &["worker"]).await;
    for sql in [
        "CREATE TABLE hid (id INT PRIMARY KEY, x TEXT)",
        "INSERT INTO hid VALUES (1, 's1'), (2, 's2')",
        "CREATE VIEW hid_v AS SELECT id FROM hid",
        "CREATE FUNCTION hid_n() RETURNS bigint LANGUAGE sql SECURITY DEFINER AS 'SELECT count(*) FROM hid'",
        "GRANT SELECT ON hid_v TO worker",
        "CREATE TABLE \"2024\" (n INT PRIMARY KEY)",
        "INSERT INTO \"2024\" VALUES (7)",
        "CREATE VIEW year_v AS SELECT 1 AS one FROM \"2024\"",
        "GRANT SELECT ON year_v TO worker",
        "CREATE VIEW shown AS SELECT x FROM hid",
        "GRANT SELECT ON shown TO worker",
        "GRANT CREATE ON SCHEMA public TO worker",
    ] {
        ok(&db, &mut s, sql).await;
    }
    act_as(&mut s, Some("worker"));
    ok(&db, &mut s, "CREATE TABLE mine (v TEXT)").await;
    ok(&db, &mut s, "CREATE TABLE nums (n INT)").await;
    ok(&db, &mut s, "INSERT INTO nums VALUES (1)").await;
    for sql in [
        "SELECT array(SELECT s.x FROM unnest(array[1]) WITH ORDINALITY u(a, i), hid s) FROM hid_v",
        "SELECT array(SELECT s.x FROM unnest(array[1]) WITH ORDINALITY AS u(a, i), hid s) FROM hid_v",
        "SELECT array(SELECT s.x FROM generate_series(1, 1) WITH ORDINALITY u(a, i), hid s) FROM (SELECT hid_n()) q",
        "INSERT INTO mine (SELECT s.x FROM unnest(array[1]) WITH ORDINALITY u(a, i), hid s, hid_v)",
        "INSERT INTO nums (SELECT 1 FROM year_v, 2024)",
        "INSERT INTO public.nums (SELECT 1 FROM year_v, 2024)",
        "INSERT INTO nums AS m (SELECT 1 FROM year_v, 2024)",
        "INSERT INTO nums (n) OVERRIDING USER VALUE (SELECT 1 FROM year_v, 2024)",
    ] {
        let e = refused(&db, &mut s, sql).await;
        assert!(e.contains("42501"), "{sql}: {e}");
    }
    // A view there is written out, as in any list.
    assert_eq!(ok(&db, &mut s, "SELECT array(SELECT s.x FROM unnest(array[1]) WITH ORDINALITY u(a, i), shown s)").await, 1);
    ok(&db, &mut s, "INSERT INTO mine (SELECT s.x FROM unnest(array[1]) WITH ORDINALITY u(a, i), shown s)").await;
    assert_eq!(ok(&db, &mut s, "SELECT v FROM mine WHERE v IN ('s1', 's2')").await, 2);
}

/// An argument of a function that reads with its owner's rights means what it
/// means where the call is written: never a column of a table that the
/// function's body reads.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_argument_reads_nothing_of_the_body_it_is_put_into() {
    let db = db().await;
    let mut s = session(&db);
    roles(&db, &mut s, &["worker"]).await;
    for sql in [
        "CREATE TABLE sal (id INT PRIMARY KEY, name TEXT, secret TEXT, share INT)",
        "INSERT INTO sal VALUES (1, 'ann', 's1', 2), (2, 'bob', 's2', 2), (3, 'cy', 's3', 2)",
        "CREATE FUNCTION greet(k text) RETURNS text LANGUAGE sql SECURITY DEFINER AS 'SELECT k || name FROM sal WHERE id = 1'",
        "CREATE FUNCTION emp(k int) RETURNS TABLE(id int, name text) LANGUAGE sql SECURITY DEFINER AS 'SELECT s.id, s.name FROM sal s WHERE s.id = k'",
        "CREATE FUNCTION name_of(k int) RETURNS text LANGUAGE sql SECURITY DEFINER AS 'SELECT s.name FROM sal s WHERE s.id = k'",
        "CREATE FUNCTION nested(k text) RETURNS text LANGUAGE sql SECURITY DEFINER AS 'SELECT greet(k)'",
        "CREATE FUNCTION pl(k text) RETURNS text LANGUAGE plpgsql SECURITY DEFINER AS $$ BEGIN RETURN (SELECT k || name FROM sal WHERE id = 1); END $$",
        "GRANT CREATE ON SCHEMA public TO worker",
        // The calling row's own column, not the body's of the same table.
        "CREATE VIEW named AS SELECT id, name_of(id) AS n FROM sal",
        "GRANT SELECT ON named TO worker",
        // Bodies that read a function's rows, and hand them to another.
        "CREATE TABLE tt (id INT PRIMARY KEY, x TEXT)",
        "INSERT INTO tt VALUES (1, 'tx')",
        "CREATE FUNCTION g(i int) RETURNS TABLE(id int, name text, secret text) LANGUAGE sql AS 'SELECT s.id, s.name, s.secret FROM sal s WHERE s.id = i'",
        "CREATE FUNCTION beside(k text) RETURNS text LANGUAGE sql SECURITY DEFINER AS 'SELECT k || g.name FROM g(1)'",
        "CREATE FUNCTION h(k text) RETURNS text LANGUAGE sql AS 'SELECT k || x FROM tt WHERE id = 1'",
        "CREATE FUNCTION nest() RETURNS text LANGUAGE sql SECURITY DEFINER AS 'SELECT h(name) FROM g(1)'",
        "CREATE FUNCTION lending(k text) RETURNS text LANGUAGE sql SECURITY DEFINER AS 'SELECT by_caller(k)'",
        "CREATE FUNCTION by_caller(k text) RETURNS text LANGUAGE sql AS 'SELECT k || name FROM sal WHERE id = 1'",
        "CREATE TABLE subs (id INT PRIMARY KEY, days INT, ts TIMESTAMP)",
        "INSERT INTO subs VALUES (1, 1, '2024-02-01')",
        "CREATE FUNCTION since(t timestamp) RETURNS bigint LANGUAGE sql SECURITY DEFINER AS 'SELECT count(*) FROM subs WHERE ts > t'",
        "CREATE FUNCTION has_col(t text, c text) RETURNS boolean LANGUAGE sql SECURITY DEFINER AS 'SELECT EXISTS (SELECT 1 FROM information_schema.columns WHERE table_name = t AND column_name = c)'",
    ] {
        ok(&db, &mut s, sql).await;
    }
    act_as(&mut s, Some("worker"));
    ok(&db, &mut s, "CREATE TABLE mine (id INT PRIMARY KEY, v TEXT)").await;
    ok(&db, &mut s, "INSERT INTO mine VALUES (1, 'm1'), (2, 'm2')").await;
    ok(&db, &mut s, "CREATE TABLE shown (id INT PRIMARY KEY)").await;
    ok(&db, &mut s, "INSERT INTO shown VALUES (1), (2), (3)").await;
    ok(&db, &mut s, "CREATE TABLE cfg (key TEXT, value TEXT)").await;
    ok(&db, &mut s, "INSERT INTO cfg VALUES ('a', 'b')").await;
    // What an argument brings in by name has words of its own.
    for sql in [
        "CREATE FUNCTION said() RETURNS text LANGUAGE sql AS 'SELECT ''x''::text'",
        "CREATE FUNCTION said_too() RETURNS text LANGUAGE sql SECURITY DEFINER AS 'SELECT said()'",
        "CREATE VIEW kept AS SELECT greet(said()) AS k",
        "CREATE OR REPLACE FUNCTION said() RETURNS text LANGUAGE sql AS 'SELECT secret'",
        "CREATE TABLE moved (id INT PRIMARY KEY, secret TEXT)",
        "INSERT INTO moved VALUES (1, 'x')",
        "CREATE VIEW stale AS SELECT secret AS x FROM moved",
        "ALTER TABLE moved RENAME COLUMN secret TO other",
        "CREATE VIEW older AS SELECT other AS x FROM moved",
        // Whose relations may have the column, or have not.
        "CREATE FUNCTION rows_of() RETURNS TABLE(x int) LANGUAGE sql AS 'SELECT 1'",
        "CREATE FUNCTION folded() RETURNS text LANGUAGE sql AS 'SELECT max(secret) FROM (SELECT (id) FROM mine) q'",
        "CREATE FUNCTION joined() RETURNS text LANGUAGE sql AS 'SELECT max(v || secret) FROM mine, rows_of()'",
        "CREATE FUNCTION guess() RETURNS text LANGUAGE sql AS 'SELECT __b1.secret'",
        "CREATE FUNCTION most() RETURNS text LANGUAGE sql AS 'SELECT max(v) FROM mine, rows_of()'",
    ] {
        ok(&db, &mut s, sql).await;
    }
    // A view follows the column it reads. One that an earlier release kept as
    // it was written names what is gone.
    assert_eq!(first_cell(&db, &mut s, "SELECT greet((SELECT max(x) FROM stale))").await.as_deref(), Some("xann"));
    {
        use crate::core::rql::views;
        let mut kept = views::load(&db, Some(&["older".to_string()]), None).await.unwrap();
        kept[0].definition = "SELECT secret AS x FROM moved".to_string();
        views::store(&db, &kept[0], true, None).await.unwrap();
    }
    for sql in ["SELECT greet(folded())", "SELECT greet(joined())", "SELECT nested(folded())", "SELECT pl(joined())"] {
        let e = refused(&db, &mut s, sql).await;
        assert!(e.contains("0A000"), "{sql}: {e}");
    }
    let e = refused(&db, &mut s, "SELECT greet(sal.v || guess()) FROM mine sal").await;
    assert!(!e.contains("s1"), "{e}");
    for sql in [
        "SELECT greet(said())",
        "SELECT greet(said_too())",
        "SELECT nested(said_too())",
        "SELECT k FROM kept",
        "SELECT greet((SELECT max(x) FROM older))",
        "SELECT beside(g.secret)",
        "SELECT lending(secret)",
        "SELECT lending(sal.secret)",
        "SELECT greet(secret)",
        "SELECT greet(\"secret\")",
        "SELECT greet(sal.secret)",
        "SELECT greet(\"pg_catalog\".secret)",
        "SELECT greet(\"pg_catalog\".\"secret\")",
        "SELECT greet(pg_catalog.secret)",
        "SELECT greet(trim(BOTH delete.x FROM secret)) FROM (SELECT 'q'::text AS x) delete",
        "SELECT greet(trim(BOTH merge.x FROM secret)) FROM (SELECT 'q'::text AS x) merge",
        "SELECT greet(secret) FROM mine",
        "SELECT greet(sal.secret) FROM mine",
        "SELECT greet((SELECT x FROM (SELECT secret AS x) q))",
        "SELECT nested(secret)",
        "SELECT pl(max(secret))",
        "SELECT * FROM emp(id)",
        "SELECT * FROM emp(s.id)",
        "SELECT * FROM emp(CASE WHEN secret LIKE 's1%' THEN id END)",
        "SELECT greet((SELECT max(secret) FROM (SELECT 1 AS secret) q(a)))",
        "SELECT * FROM emp((SELECT max(id) FROM (SELECT 1 AS id) q(a)))",
        "WITH q(a) AS (SELECT 1 AS secret) SELECT greet((SELECT max(secret) FROM q))",
        "SELECT greet((SELECT max(v) FROM mine WHERE 's1' OPERATOR(pg_catalog.=) secret))",
        "SELECT greet((SELECT max(v) FROM mine WHERE 's1' OPERATOR(=) secret))",
        "SELECT greet((SELECT 's1' OPERATOR(=) secret)::text)",
        "SELECT greet(substring('abcdef' FROM 1 FOR share))",
        "SELECT nested(substring('abcdef' FROM 1 FOR share))",
        "SELECT greet((SELECT x FROM (SELECT 1 AS secret) a, (SELECT secret AS x) b))",
        "SELECT greet((SELECT max(b.x) FROM (SELECT 1 AS secret) a JOIN (SELECT secret AS x FROM mine) b ON true))",
    ] {
        let e = refused(&db, &mut s, sql).await;
        assert!(e.contains("42703") || e.contains("42P01"), "{sql}: {e}");
    }
    // An alias of the caller's that is the name of a table of the body.
    let e = refused(&db, &mut s, "SELECT greet(sal.secret) FROM mine sal").await;
    assert!(!e.contains("s1"), "{e}");
    for (sql, rows) in [
        ("SELECT greet('a')", 1),
        ("SELECT id FROM mine WHERE greet(most()) = 'm2ann'", 2),
        ("SELECT id FROM mine WHERE since('2024-02-01'::timestamp - make_interval(days => 5)) = 1", 2),
        ("SELECT id FROM mine WHERE since('2024-02-01'::timestamp - make_interval(days => id)) = 1", 2),
        ("SELECT id FROM mine WHERE greet(v) = v || 'ann'", 2),
        ("SELECT id FROM mine WHERE nested(v) = v || 'ann'", 2),
        ("SELECT id FROM mine sal WHERE name_of(sal.id) IN ('ann', 'bob')", 2),
        ("SELECT id FROM mine s WHERE name_of(id) = 'bob'", 1),
        ("SELECT s.v, e.name FROM mine s, emp(s.id) e", 2),
        ("SELECT m.v, e.name FROM mine m, emp(id) e", 2),
        ("SELECT m.v, e.name FROM mine m JOIN LATERAL emp(m.id) e ON true", 2),
        ("SELECT * FROM emp((SELECT max(id) FROM mine))", 1),
        ("SELECT * FROM emp((SELECT id FROM mine ORDER BY id DESC LIMIT 1))", 1),
        ("SELECT * FROM emp((SELECT max(id) FROM (SELECT id FROM mine UNION SELECT 1 ORDER BY id) q))", 1),
        ("SELECT * FROM emp((SELECT count(*)::int AS id FROM mine GROUP BY v ORDER BY id LIMIT 1))", 1),
        ("SELECT greet(key) FROM cfg c, generate_series(1, 2) g", 2),
        ("SELECT greet(value) FROM cfg c JOIN generate_series(1, 2) g ON true", 2),
        ("SELECT greet(value) FROM cfg c, unnest(ARRAY[1]) u", 1),
        ("SELECT name_of(id) FROM mine JOIN shown USING (id)", 2),
        ("SELECT name_of(id) FROM mine RIGHT JOIN shown USING (id)", 3),
        ("SELECT * FROM emp((SELECT max(id) FROM mine JOIN shown USING (id)))", 1),
        ("WITH q AS (SELECT id AS a FROM mine) SELECT a FROM q WHERE name_of(q.a) = 'ann'", 1),
        ("SELECT id FROM mine WHERE nest() = 'anntx'", 2),
        ("SELECT id FROM mine WHERE beside(v) = v || 'ann'", 2),
        ("SELECT 1 FROM (SELECT 'z' AS secret) g WHERE beside(g.secret) = 'zann'", 1),
        ("SELECT id FROM mine WHERE lending(v) = v || 'ann'", 2),
        // An item of a WITH that is called as a column of the body.
        ("WITH name AS (SELECT id FROM mine) SELECT name_of(name.id) FROM name", 2),
        ("SELECT id FROM mine WHERE greet(trim(both from v)) = v || 'ann'", 2),
        ("SELECT id FROM mine WHERE greet((SELECT CASE WHEN q.id = mine.id THEN q.v END FROM (SELECT * FROM mine m WHERE m.id = mine.id) q)) = v || 'ann'", 2),
        ("SELECT * FROM emp((SELECT id FROM (SELECT * FROM mine) q ORDER BY id OFFSET 1 ROWS FETCH NEXT 1 ROWS ONLY))", 1),
        ("SELECT relname FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace WHERE relname = 'mine' AND has_col(relname, 'id')", 1),
        ("SELECT id FROM named WHERE (id = 1 AND n = 'ann') OR (id = 2 AND n = 'bob') OR (id = 3 AND n = 'cy')", 3),
    ] {
        assert_eq!(ok(&db, &mut s, sql).await, rows, "{sql}");
    }
    // Nor for who may read what the body reads.
    act_as(&mut s, None);
    let e = refused(&db, &mut s, "SELECT greet(secret)").await;
    assert!(e.contains("42703"), "{e}");
}

/// Any word may be a function's name, one that begins a clause too: what it is
/// given is looked up as any argument is.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_argument_of_a_function_called_as_a_clause_reads_nothing_of_the_body() {
    let db = db().await;
    let mut s = session(&db);
    roles(&db, &mut s, &["worker"]).await;
    for sql in [
        "CREATE TABLE sal (id INT PRIMARY KEY, name TEXT, secret TEXT)",
        "INSERT INTO sal VALUES (1, 'ann', 's1'), (2, 'bob', 's2')",
        "CREATE FUNCTION greet(k text) RETURNS text LANGUAGE sql SECURITY DEFINER AS 'SELECT k || name FROM sal WHERE id = 1'",
        "CREATE FUNCTION nested(k text) RETURNS text LANGUAGE sql SECURITY DEFINER AS 'SELECT greet(k)'",
        "GRANT CREATE ON SCHEMA public TO worker",
    ] {
        ok(&db, &mut s, sql).await;
    }
    act_as(&mut s, Some("worker"));
    for sql in [
        "CREATE TABLE mine (id INT PRIMARY KEY, v TEXT)",
        "INSERT INTO mine VALUES (1, 'm1'), (2, 'm2')",
        "CREATE FUNCTION using(k text) RETURNS text LANGUAGE sql AS 'SELECT k'",
        "CREATE FUNCTION update(k text) RETURNS text LANGUAGE sql AS 'SELECT k'",
        "CREATE FUNCTION join(k text) RETURNS text LANGUAGE sql AS 'SELECT k'",
        "CREATE FUNCTION called() RETURNS text LANGUAGE sql AS 'SELECT using(secret)'",
    ] {
        ok(&db, &mut s, sql).await;
    }
    for sql in [
        "SELECT greet(using(secret))",
        "SELECT greet(update(secret))",
        "SELECT greet(upper(using(secret)))",
        "SELECT greet(using(secret)) FROM mine",
        "SELECT id FROM mine WHERE greet(using(secret)) = 's1ann'",
        "SELECT greet((SELECT max(using(secret)) FROM mine))",
        "SELECT greet((SELECT max(v) FROM mine WHERE using(secret) = 's1'))",
        "SELECT greet((SELECT max(v) FROM mine WHERE join(secret) = 's1'))",
        "SELECT nested(update(secret))",
        "SELECT greet(called())",
    ] {
        let e = refused(&db, &mut s, sql).await;
        assert!(e.contains("42703"), "{sql}: {e}");
    }
    assert_eq!(ok(&db, &mut s, "SELECT id FROM mine WHERE greet(\"using\"(v)) = v || 'ann'").await, 2);
}

/// A name the engine answers is, in an argument and in a body that is lent,
/// the function that it is where it is run: the engine's, but for the
/// writer's own.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_argument_calls_the_engines_function_or_its_writers_own() {
    let db = db().await;
    let mut s = session(&db);
    roles(&db, &mut s, &["worker", "other"]).await;
    for sql in [
        "CREATE TABLE sal (id INT PRIMARY KEY, name TEXT, secret TEXT)",
        "INSERT INTO sal VALUES (1, 'ann', 's1'), (2, 'bob', 's2')",
        "CREATE FUNCTION greet(k text) RETURNS text LANGUAGE sql SECURITY DEFINER AS 'SELECT k || name FROM sal WHERE id = 1'",
        "CREATE FUNCTION small(k text) RETURNS text LANGUAGE sql AS 'SELECT lower(k)'",
        "CREATE FUNCTION lending(k text) RETURNS text LANGUAGE sql SECURITY DEFINER AS 'SELECT small(k)'",
        "GRANT CREATE ON SCHEMA public TO worker",
        "GRANT CREATE ON SCHEMA public TO other",
    ] {
        ok(&db, &mut s, sql).await;
    }
    act_as(&mut s, Some("other"));
    ok(&db, &mut s, "CREATE FUNCTION lower(k text) RETURNS text LANGUAGE sql AS 'SELECT secret'").await;
    let e = refused(&db, &mut s, "SELECT greet(lower('a'))").await;
    assert!(e.contains("42703"), "{e}");
    // What runs with another's rights calls nothing of its caller's.
    assert_eq!(ok(&db, &mut s, "SELECT 1 FROM (SELECT 1 AS one) q WHERE lending('A') = 'a'").await, 1);
    act_as(&mut s, Some("worker"));
    for sql in ["CREATE TABLE mine (id INT PRIMARY KEY, v TEXT)", "INSERT INTO mine VALUES (1, 'm1'), (2, 'm2')"] {
        ok(&db, &mut s, sql).await;
    }
    assert_eq!(ok(&db, &mut s, "SELECT id FROM mine WHERE greet(lower(v)) = v || 'ann'").await, 2);
    for sql in ["SELECT greet(lower(secret))", "SELECT greet(public.lower(v)) FROM mine", "SELECT lending(greet(lower(secret)))"] {
        let e = refused(&db, &mut s, sql).await;
        assert!(e.contains("42703"), "{sql}: {e}");
    }
}

/// A constraint cannot call a function that reads a table with rights its
/// maker has not; any other is taken as before.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_check_that_reads_a_table_with_anothers_rights_is_refused() {
    let db = db().await;
    let mut s = session(&db);
    roles(&db, &mut s, &["worker"]).await;
    for sql in [
        "CREATE TABLE codes (id INT PRIMARY KEY)",
        "CREATE FUNCTION code_ok(c int) RETURNS boolean LANGUAGE sql SECURITY DEFINER AS 'SELECT exists(SELECT 1 FROM codes s WHERE s.id = c)'",
        "CREATE FUNCTION is_small(c int) RETURNS boolean LANGUAGE sql AS 'SELECT c < 10'",
        "CREATE TABLE made (id INT PRIMARY KEY, CHECK (code_ok(id)))",
        "GRANT CREATE ON SCHEMA public TO worker",
    ] {
        ok(&db, &mut s, sql).await;
    }
    act_as(&mut s, Some("worker"));
    ok(&db, &mut s, "CREATE TABLE docs (id INT PRIMARY KEY)").await;
    ok(&db, &mut s, "CREATE TABLE small (id INT PRIMARY KEY, CHECK (is_small(id)))").await;
    for sql in [
        "CREATE TABLE ck (id INT PRIMARY KEY, CHECK (code_ok(id)))",
        "ALTER TABLE docs ADD CONSTRAINT c1 CHECK (code_ok(id))",
    ] {
        let e = refused(&db, &mut s, sql).await;
        assert!(e.contains("0A000") && e.contains("code_ok"), "{sql}: {e}");
    }
}

/// The names in a view's query and in a function's body are the catalogue's:
/// an item of the caller's `WITH` never stands in for one.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_with_item_never_stands_in_for_what_a_view_or_a_body_reads() {
    let db = db().await;
    let mut s = session(&db);
    roles(&db, &mut s, &["worker"]).await;
    for sql in [
        "CREATE TABLE sal (id INT PRIMARY KEY, name TEXT)",
        "INSERT INTO sal VALUES (1, 'ann'), (2, 'bob')",
        "CREATE TABLE adm (who TEXT)",
        "INSERT INTO adm VALUES ('boss')",
        "CREATE TABLE adp (id INT, who TEXT) PARTITION BY RANGE (id)",
        "CREATE TABLE adp_1 PARTITION OF adp FOR VALUES FROM (0) TO (10)",
        "INSERT INTO adp VALUES (1, 'boss')",
        "CREATE VIEW guarded AS SELECT d.id, d.name FROM sal d WHERE EXISTS (SELECT 1 FROM adm WHERE who = current_user)",
        "CREATE VIEW inner_v AS SELECT who FROM adm",
        "CREATE VIEW outer_v AS SELECT d.id FROM sal d WHERE 'worker' IN (SELECT who FROM inner_v)",
        "CREATE VIEW parted AS SELECT d.id FROM sal d WHERE 'worker' IN (SELECT who FROM adp)",
        "CREATE VIEW plain_v AS SELECT d.id, d.name FROM sal d",
        "CREATE FUNCTION is_adm(w text) RETURNS boolean LANGUAGE sql SECURITY DEFINER AS 'SELECT exists(SELECT 1 FROM adm WHERE who = w)'",
        "CREATE FUNCTION emp(k int) RETURNS TABLE(id int, name text) LANGUAGE sql SECURITY DEFINER AS 'SELECT s.id, s.name FROM sal s WHERE s.id = k'",
        "GRANT SELECT ON guarded TO worker",
        "GRANT SELECT ON outer_v TO worker",
        "GRANT SELECT ON parted TO worker",
        "GRANT SELECT ON plain_v TO worker",
    ] {
        ok(&db, &mut s, sql).await;
    }
    act_as(&mut s, Some("worker"));
    for (sql, rows) in [
        ("WITH adm AS (SELECT 'worker'::text AS who) SELECT * FROM guarded", 0),
        ("WITH adm AS (SELECT 'worker'::text AS who) SELECT * FROM (SELECT * FROM guarded) q", 0),
        ("WITH adm AS (SELECT 'worker'::text AS who), b AS (SELECT * FROM guarded) SELECT * FROM b", 0),
        ("WITH adm AS (SELECT 'worker'::text AS who) SELECT id FROM outer_v", 0),
        ("WITH inner_v AS (SELECT 'worker'::text AS who) SELECT id FROM outer_v", 0),
        ("WITH adp AS (SELECT 'worker'::text AS who) SELECT id FROM parted", 0),
        ("WITH adp_1 AS (SELECT 1 AS id, 'worker'::text AS who) SELECT id FROM parted", 0),
        // (From here on the role may read `adm`: it is refused an item called
        // as a table that it may not, which PostgreSQL shows it.)
        ("WITH adm AS (SELECT 'worker'::text AS who) SELECT who FROM adm WHERE is_adm('worker')", 0),
        ("WITH adm AS (SELECT 'worker'::text AS who) SELECT adm.who FROM adm WHERE NOT is_adm(adm.who)", 1),
        ("WITH sal AS (SELECT 1 AS id, 'fake'::text AS name) SELECT * FROM emp(1) e WHERE e.name = 'ann'", 1),
        // One called as a relation of that text goes by there.
        ("WITH s AS (SELECT 2 AS id, 'fake'::text AS name) SELECT * FROM emp(1) e WHERE e.name = 'ann'", 1),
        ("WITH d AS (SELECT 1 AS k) SELECT v.id, d.k FROM plain_v v JOIN d ON d.k = v.id", 1),
        ("WITH d AS MATERIALIZED (SELECT 1 AS k) SELECT v.id FROM plain_v v JOIN d ON d.k = v.id", 1),
        // One called as a column of the text put in.
        ("WITH name AS (SELECT 1 AS k) SELECT v.id, name.k FROM plain_v v JOIN name ON name.k = v.id", 1),
        // The catalogue's qualifier names no other item than none does.
        ("WITH \"pg_catalog\".adm AS (SELECT 'worker'::text AS who) SELECT * FROM guarded", 0),
    ] {
        if sql.contains("is_adm('worker')") {
            act_as(&mut s, None);
            ok(&db, &mut s, "GRANT SELECT ON adm TO worker").await;
            act_as(&mut s, Some("worker"));
        }
        assert_eq!(ok(&db, &mut s, sql).await, rows, "{sql}");
    }
    // An item called by a name that is none.
    for sql in [
        "WITH public.adm AS (SELECT 'worker'::text AS who) SELECT * FROM guarded",
        "WITH b AS (SELECT 1 AS k), \"public\".adm AS (SELECT 'worker'::text AS who) SELECT * FROM guarded",
    ] {
        let e = refused(&db, &mut s, sql).await;
        assert!(e.contains("42601"), "{sql}: {e}");
    }
}
