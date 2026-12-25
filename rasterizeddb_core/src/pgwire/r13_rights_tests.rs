//! What row security, roles and views used to refuse, or took, where
//! PostgreSQL 18 answers otherwise. The answers are its own for the same
//! statements.

use super::owner_tests::{Session, ok, session};
use super::view_write_tests::{act_as, said};
use super::*;

async fn all(db: &Arc<Database>, s: &mut Session, statements: &[&str]) {
    for sql in statements {
        ok(db, s, sql).await;
    }
}

/// A database with the roles `ra`, a member of `rg`, and `ro`, which owns.
async fn with_roles() -> (Arc<Database>, Session) {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    all(
        &db,
        &mut s,
        &["CREATE ROLE ra LOGIN PASSWORD 'pw'", "CREATE ROLE ro LOGIN PASSWORD 'pw'", "CREATE ROLE rg", "GRANT rg TO ra"],
    )
    .await;
    (db, s)
}

/// Each statement with its answer; one that ends in `…` begins it.
async fn answered(db: &Arc<Database>, s: &mut Session, asked: &[(&str, &str)]) {
    for (sql, wanted) in asked {
        let got = said(db, s, sql).await;
        match wanted.strip_suffix('…') {
            Some(begins) => assert!(got.starts_with(begins), "{sql}: {got}, not {wanted}"),
            None => assert_eq!(got, *wanted, "{sql}"),
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_privilege_function_knows_its_names() {
    let (db, mut s) = with_roles().await;
    all(&db, &mut s, &["CREATE TABLE t1 (id INT PRIMARY KEY, n INT, own TEXT)", "INSERT INTO t1 VALUES (1, 10, 'rg'), (2, 20, 'ro'), (3, 30, 'ra')"])
        .await;
    answered(
        &db,
        &mut s,
        &[
            ("SELECT pg_has_role('nobodyx', 'rg', 'member')", "42704 role \"nobodyx\" does not exist"),
            ("SELECT pg_has_role('ra', 'nobodyx', 'member')", "42704 role \"nobodyx\" does not exist"),
            ("SELECT pg_has_role('ra', 'rg', 'foo')", "22023 unrecognized privilege type: \"foo\""),
            ("SELECT pg_has_role('ra', 'rg', 'member'), pg_has_role('ra', 'ro', 'member')", "t|f; SELECT 1"),
            ("SELECT has_table_privilege('nobodyx', 't1', 'select')", "42704 role \"nobodyx\" does not exist"),
            ("SELECT has_table_privilege('t1', 'foo')", "22023 unrecognized privilege type: \"foo\""),
            ("SELECT has_table_privilege('nosuch', 'select')", "42P01 relation \"nosuch\" does not exist"),
            ("SELECT has_table_privilege('ra', 't1', 'select, insert')", "f; SELECT 1"),
            ("SELECT has_table_privilege('ra', 't1', 'usage')", "22023 unrecognized privilege type: \"usage\""),
            ("SELECT has_table_privilege('public', 't1', 'select')", "f; SELECT 1"),
            ("SELECT has_column_privilege('ra', 't1', 'nx', 'select')", "42703 column \"nx\" of relation \"t1\" does not exist"),
            ("SELECT has_column_privilege('ra', 't1', 'n', 'delete')", "22023 unrecognized privilege type: \"delete\""),
            ("SELECT has_schema_privilege('ra', 'public', 'select')", "22023 unrecognized privilege type: \"select\""),
            ("SELECT has_table_privilege('ra', 'pg_class', 'select'), has_table_privilege('ra', 'pg_authid', 'select')", "t|f; SELECT 1"),
            ("SELECT has_table_privilege('ra', 'pg_nosuch', 'select')", "42P01 relation \"pg_nosuch\" does not exist"),
            // The index of a key is a relation, and the roles PostgreSQL has
            // from the start are roles.
            ("SELECT has_table_privilege('ra', 't1_pkey', 'select')", "f; SELECT 1"),
            ("SELECT pg_has_role('ra', 'pg_monitor', 'member')", "f; SELECT 1"),
            ("SELECT has_schema_privilege('nobodyx', 'public', 'usage')", "42704 role \"nobodyx\" does not exist"),
        ],
    )
    .await;
}

/// The body runs as the reader, and what it is run for is read as the view's
/// owner reads it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_view_runs_a_function_for_each_of_its_rows() {
    let (db, mut s) = with_roles().await;
    all(
        &db,
        &mut s,
        &[
            "CREATE FUNCTION dbl(x INT) RETURNS SETOF INT LANGUAGE plpgsql AS $$ BEGIN RETURN NEXT x; RETURN NEXT x * 10; END $$",
            "CREATE TABLE p2t (id INT PRIMARY KEY, n INT, own TEXT)",
            "INSERT INTO p2t VALUES (1, 1, 'a'), (2, 2, 'b'), (3, 3, 'a')",
            "ALTER TABLE p2t OWNER TO ro",
            "CREATE VIEW p2v AS SELECT t.id, s.x FROM p2t t, dbl(t.n) s(x)",
            "ALTER VIEW p2v OWNER TO ro",
            "GRANT SELECT ON p2v TO ra",
            "ALTER TABLE p2t ENABLE ROW LEVEL SECURITY",
            "ALTER TABLE p2t FORCE ROW LEVEL SECURITY",
            "CREATE POLICY po ON p2t TO ro USING (own = 'a')",
            "CREATE TABLE p2s (id INT PRIMARY KEY, v INT)",
            "INSERT INTO p2s VALUES (1, 7), (3, 9)",
            "CREATE FUNCTION peek(x INT) RETURNS INT LANGUAGE sql STABLE AS $$ SELECT v FROM p2s WHERE id = x $$",
            "CREATE FUNCTION peeks(x INT) RETURNS SETOF INT LANGUAGE plpgsql AS $$ BEGIN RETURN QUERY SELECT v FROM p2s WHERE id = x; END $$",
            "CREATE VIEW p2w AS SELECT t.id, s.x FROM p2t t, dbl(peek(t.id)) s(x)",
            "CREATE VIEW p2x AS SELECT t.id, s.x FROM p2t t, peeks(t.id) s(x)",
            "ALTER VIEW p2w OWNER TO ro",
            "ALTER VIEW p2x OWNER TO ro",
            "GRANT SELECT ON p2w, p2x TO ra",
            "GRANT SELECT ON p2s TO ro",
        ],
    )
    .await;
    let (whole, w, x) = (
        "SELECT * FROM p2v ORDER BY 1, 2",
        "SELECT * FROM p2w ORDER BY 1, 2",
        "SELECT * FROM p2x ORDER BY 1, 2",
    );
    act_as(&mut s, Some("ra"));
    answered(
        &db,
        &mut s,
        &[
            (whole, "1|1; 1|10; 3|3; 3|30; SELECT 4"),
            ("SELECT * FROM p2v WHERE id = 3 ORDER BY 2", "3|3; 3|30; SELECT 2"),
            (
                "SELECT p.id, (SELECT count(*) FROM p2v WHERE p2v.id = p.id) FROM (VALUES (1), (2), (3)) p(id) ORDER BY 1",
                "1|2; 2|0; 3|2; SELECT 3",
            ),
            ("SELECT * FROM p2t", "42501 permission denied for table p2t"),
            // What the functions of the view read is asked of its reader.
            (w, "42501 permission denied for table p2s…"),
            (x, "42501 permission denied for table p2s…"),
        ],
    )
    .await;
    act_as(&mut s, None);
    all(&db, &mut s, &["GRANT SELECT ON p2s TO ra", "REVOKE EXECUTE ON FUNCTION dbl(INT) FROM PUBLIC"]).await;
    act_as(&mut s, Some("ra"));
    answered(&db, &mut s, &[(whole, "42501 permission denied for function dbl"), (x, "1|7; 3|9; SELECT 2")]).await;
    act_as(&mut s, None);
    ok(&db, &mut s, "GRANT EXECUTE ON FUNCTION dbl(INT) TO PUBLIC").await;
    act_as(&mut s, Some("ra"));
    answered(&db, &mut s, &[(w, "1|7; 1|70; 3|9; 3|90; SELECT 4")]).await;
    // Nothing of the view's leave is kept for what the session asks next.
    assert!(!s.state.partition_internal);
    act_as(&mut s, None);
    ok(&db, &mut s, "REVOKE SELECT ON p2t FROM ro").await;
    act_as(&mut s, Some("ra"));
    answered(&db, &mut s, &[(whole, "42501 permission denied for table p2t")]).await;
}

/// What is revoked from a table's owner it has no more, until it is granted
/// again; what the owner granted stays.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_owner_gives_up_a_privilege() {
    let (db, mut s) = with_roles().await;
    let setup = ["CREATE TABLE o1 (id INT PRIMARY KEY, n INT)", "INSERT INTO o1 VALUES (1, 1)", "ALTER TABLE o1 OWNER TO ro"];
    all(&db, &mut s, &setup).await;
    act_as(&mut s, Some("ro"));
    all(&db, &mut s, &["GRANT SELECT ON o1 TO ra", "REVOKE SELECT ON o1 FROM ro"]).await;
    let denied = "42501 permission denied for table o1";
    answered(
        &db,
        &mut s,
        &[
            ("SELECT * FROM o1", denied),
            ("INSERT INTO o1 VALUES (2, 2)", "INSERT 0 1"),
            ("SELECT has_table_privilege('ro', 'o1', 'select'), has_table_privilege('ro', 'o1', 'insert')", "f|t; SELECT 1"),
            ("SELECT relacl FROM pg_class WHERE relname = 'o1'", "{ro=awdDxtm/ro,ra=r/ro}; SELECT 1"),
            ("GRANT SELECT ON o1 TO ro", "GRANT"),
            ("SELECT * FROM o1 ORDER BY id", "1|1; 2|2; SELECT 2"),
            ("REVOKE ALL ON o1 FROM ro", "REVOKE"),
            ("SELECT * FROM o1", denied),
            ("TRUNCATE o1", denied),
            ("ALTER TABLE o1 ADD COLUMN z INT", "ALTER TABLE"),
        ],
    )
    .await;
    act_as(&mut s, None);
    // The next owner has what it was granted, and no more.
    ok(&db, &mut s, "ALTER TABLE o1 OWNER TO ra").await;
    act_as(&mut s, Some("ra"));
    answered(&db, &mut s, &[("SELECT id FROM o1 ORDER BY id", "1; 2; SELECT 2"), ("DELETE FROM o1", denied)]).await;
}

async fn a_partitioned_table(db: &Arc<Database>, s: &mut Session) {
    all(
        db,
        s,
        &[
            "CREATE TABLE pt (id INT PRIMARY KEY, g INT, own TEXT) PARTITION BY RANGE (id)",
            "CREATE TABLE pt1 PARTITION OF pt FOR VALUES FROM (0) TO (10)",
            "CREATE TABLE pt2 PARTITION OF pt FOR VALUES FROM (10) TO (20)",
            "INSERT INTO pt VALUES (1, 1, 'ra'), (2, 1, 'ro'), (11, 2, 'ra'), (12, 2, 'ro')",
        ],
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_with_writes_a_partitioned_table_under_policies() {
    let (db, mut s) = with_roles().await;
    a_partitioned_table(&db, &mut s).await;
    all(
        &db,
        &mut s,
        &[
            "ALTER TABLE pt ENABLE ROW LEVEL SECURITY",
            "CREATE POLICY pp ON pt USING (own = current_user)",
            "GRANT ALL ON pt TO ra",
        ],
    )
    .await;
    act_as(&mut s, Some("ra"));
    answered(
        &db,
        &mut s,
        &[
            (
                "WITH w AS (INSERT INTO pt VALUES (3, 1, 'ra'), (13, 2, 'ra') RETURNING *) SELECT * FROM w ORDER BY id",
                "3|1|ra; 13|2|ra; SELECT 2",
            ),
            (
                "WITH w AS (INSERT INTO pt VALUES (4, 1, 'ro') RETURNING *) SELECT * FROM w",
                "42501 new row violates row-level security policy…",
            ),
            (
                "WITH w AS (UPDATE pt SET g = g + 1 RETURNING *) SELECT * FROM w ORDER BY id",
                "1|2|ra; 3|2|ra; 11|3|ra; 13|3|ra; SELECT 4",
            ),
            (
                "WITH w AS (UPDATE pt SET g = g + 1 WHERE id = 1 RETURNING id, g) SELECT * FROM w, pt WHERE pt.id = w.id",
                "1|3|1|2|ra; SELECT 1",
            ),
            (
                "WITH w AS (UPDATE pt SET own = 'ro' WHERE id = 1 RETURNING id, g) SELECT * FROM w",
                "42501 new row violates row-level security policy…",
            ),
            ("WITH w AS (UPDATE pt SET id = 14 WHERE id = 3 RETURNING id, g) SELECT * FROM w", "14|2; SELECT 1"),
            ("WITH w AS (DELETE FROM pt WHERE id IN (1, 2, 11) RETURNING id) SELECT * FROM w ORDER BY id", "1; 11; SELECT 2"),
            (
                "WITH w AS (INSERT INTO pt VALUES (13, 9, 'ra') ON CONFLICT (id) DO UPDATE SET g = 99 RETURNING *) SELECT * FROM w",
                "13|99|ra; SELECT 1",
            ),
            // (PostgreSQL runs it: here one part would change what another wrote.)
            (
                "WITH w AS (UPDATE pt SET g = 5 WHERE id = 13 RETURNING id), x AS (UPDATE pt SET g = 6 WHERE id = 13 RETURNING id) SELECT count(*) FROM w, x",
                "0A000…",
            ),
            ("SELECT * FROM pt ORDER BY id", "13|99|ra; 14|2|ra; SELECT 2"),
        ],
    )
    .await;
    act_as(&mut s, None);
    answered(&db, &mut s, &[("SELECT * FROM pt ORDER BY id", "2|1|ro; 12|2|ro; 13|99|ra; 14|2|ra; SELECT 4")]).await;
}

/// A part reads what was there when the statement began, also where nothing in
/// the database has a trigger.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_part_does_not_read_what_another_wrote() {
    let (db, mut s) = with_roles().await;
    a_partitioned_table(&db, &mut s).await;
    all(
        &db,
        &mut s,
        &[
            "CREATE TABLE cnt (id INT PRIMARY KEY, n INT)",
            "INSERT INTO cnt VALUES (1, 0), (2, 0)",
            "ALTER TABLE pt ENABLE ROW LEVEL SECURITY",
            "CREATE POLICY pp ON pt USING (own = current_user)",
            "CREATE TABLE \"Mix\" (id INT PRIMARY KEY)",
            "CREATE VIEW \"MixV\" AS SELECT id FROM \"Mix\"",
            "GRANT ALL ON pt, cnt, \"Mix\", \"MixV\" TO ra",
        ],
    )
    .await;
    act_as(&mut s, Some("ra"));
    answered(
        &db,
        &mut s,
        &[
            (
                "WITH w AS (INSERT INTO pt VALUES (5, 1, 'ra') RETURNING id) UPDATE cnt SET n = (SELECT count(*) FROM pt) FROM w WHERE cnt.id = 1 RETURNING cnt.id, n",
                "1|2; UPDATE 1",
            ),
            (
                "WITH w AS (INSERT INTO pt VALUES (6, 1, 'ra') RETURNING id) INSERT INTO cnt SELECT pt.id + 20, w.id FROM pt, w RETURNING *",
                "21|6; 25|6; 31|6; INSERT 0 3",
            ),
            (
                "WITH w AS (DELETE FROM pt WHERE id = 6 RETURNING id) DELETE FROM cnt USING w WHERE cnt.id IN (SELECT id + 20 FROM pt) RETURNING cnt.id",
                "21; 25; 31; DELETE 3",
            ),
            (
                "WITH w AS (INSERT INTO \"Mix\" VALUES (7) RETURNING id) INSERT INTO pt SELECT 15, count(*), 'ra' FROM \"MixV\" RETURNING *",
                "15|0|ra; INSERT 0 1",
            ),
            ("SELECT * FROM cnt ORDER BY id", "1|2; 2|0; SELECT 2"),
        ],
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_with_writes_a_partitioned_table_beside_a_check_option() {
    let (db, mut s) = with_roles().await;
    a_partitioned_table(&db, &mut s).await;
    all(
        &db,
        &mut s,
        &["CREATE TABLE chk (id INT PRIMARY KEY, n INT)", "CREATE VIEW vchk AS SELECT * FROM chk WHERE n < 10 WITH CHECK OPTION"],
    )
    .await;
    answered(
        &db,
        &mut s,
        &[
            (
                "WITH w AS (INSERT INTO pt VALUES (5, 1, 'zz') RETURNING id) INSERT INTO vchk SELECT id, 5 FROM w RETURNING *",
                "5|5; INSERT 0 1",
            ),
            (
                "WITH w AS (INSERT INTO pt VALUES (6, 1, 'zz') RETURNING id) INSERT INTO vchk SELECT id, 50 FROM w RETURNING *",
                "44000 new row violates check option for view \"vchk\"",
            ),
            (
                "WITH w AS (INSERT INTO vchk VALUES (8, 8) RETURNING id) INSERT INTO pt SELECT id + 10, 1, 'q' FROM w RETURNING *",
                "18|1|q; INSERT 0 1",
            ),
            (
                "WITH w AS (INSERT INTO vchk VALUES (9, 88) RETURNING id) INSERT INTO pt SELECT id + 10, 1, 'q' FROM w RETURNING *",
                "44000 new row violates check option for view \"vchk\"",
            ),
            // What failed left nothing of its other part.
            ("SELECT id FROM pt WHERE id IN (5, 6, 18, 19) ORDER BY id", "5; 18; SELECT 2"),
            ("SELECT * FROM chk ORDER BY id", "5|5; 8|8; SELECT 2"),
        ],
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_merge_through_a_view_names_the_policy() {
    let (db, mut s) = with_roles().await;
    all(
        &db,
        &mut s,
        &[
            "CREATE TABLE b7 (id INT PRIMARY KEY, n INT, own TEXT)",
            "INSERT INTO b7 VALUES (1, 1, 'ra'), (2, 2, 'ro'), (30, 30, 'ra')",
            "ALTER TABLE b7 ENABLE ROW LEVEL SECURITY",
            "CREATE POLICY see7 ON b7 FOR SELECT USING (true)",
            "CREATE POLICY upd7 ON b7 FOR UPDATE USING (own = current_user)",
            "CREATE POLICY del7 ON b7 FOR DELETE USING (own = current_user)",
            "CREATE POLICY pu7 ON b7 AS RESTRICTIVE FOR UPDATE USING (n < 3) WITH CHECK (n < 50)",
            "CREATE POLICY pu8 ON b7 AS RESTRICTIVE FOR DELETE USING (n < 3)",
            "CREATE VIEW vb7 WITH (security_invoker = true) AS SELECT id, n, own FROM b7",
            "GRANT ALL ON b7, vb7 TO ra",
        ],
    )
    .await;
    act_as(&mut s, Some("ra"));
    answered(
        &db,
        &mut s,
        &[
            (
                "MERGE INTO vb7 USING (VALUES (30)) s(i) ON vb7.id = s.i WHEN MATCHED THEN UPDATE SET n = 1",
                "42501 target row violates row-level security policy \"pu7\" (USING expression) for table \"b7\"",
            ),
            (
                "MERGE INTO vb7 USING (VALUES (30)) s(i) ON vb7.id = s.i WHEN MATCHED THEN DELETE",
                "42501 target row violates row-level security policy \"pu8\" (USING expression) for table \"b7\"",
            ),
            (
                "MERGE INTO vb7 USING (VALUES (2)) s(i) ON vb7.id = s.i WHEN MATCHED THEN UPDATE SET n = 80",
                "42501 target row violates row-level security policy (USING expression) for table \"b7\"",
            ),
            ("MERGE INTO vb7 USING (VALUES (1)) s(i) ON vb7.id = s.i WHEN MATCHED THEN UPDATE SET n = 2", "MERGE 1"),
        ],
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_view_locks_the_rows_of_a_join() {
    let (db, mut s) = with_roles().await;
    all(
        &db,
        &mut s,
        &[
            "CREATE TABLE la (id INT PRIMARY KEY, n INT)",
            "CREATE TABLE lb (id INT PRIMARY KEY, m INT)",
            "INSERT INTO la VALUES (1, 10), (2, 20), (3, 30)",
            "INSERT INTO lb VALUES (1, 1), (2, 2)",
            "CREATE VIEW lj AS SELECT la.id, la.n, lb.m FROM la JOIN lb ON la.id = lb.id FOR UPDATE",
            "CREATE VIEW ld AS SELECT * FROM (SELECT id, n FROM la WHERE n < 25) q FOR SHARE",
        ],
    )
    .await;
    let join = "SELECT * FROM lj ORDER BY id";
    answered(
        &db,
        &mut s,
        &[
            (join, "1|10|1; 2|20|2; SELECT 2"),
            ("SELECT * FROM ld ORDER BY id", "1|10; 2|20; SELECT 2"),
            ("SELECT * FROM lj ORDER BY id LIMIT 1", "1|10|1; SELECT 1"),
            ("SELECT count(*) FROM ld", "2; SELECT 1"),
        ],
    )
    .await;
    // Another session waits for a row the view's query gave, and for no other.
    ok(&db, &mut s, "BEGIN").await;
    ok(&db, &mut s, join).await;
    let mut other = session(&db);
    ok(&db, &mut other, "BEGIN").await;
    assert_eq!(said(&db, &mut other, "SELECT id FROM la WHERE id = 3 FOR UPDATE NOWAIT").await, "3; SELECT 1");
    let held = said(&db, &mut other, "SELECT id FROM la WHERE id = 2 FOR UPDATE NOWAIT").await;
    assert!(held.starts_with("55P03"), "{held}");
    ok(&db, &mut other, "ROLLBACK").await;
    ok(&db, &mut s, "ROLLBACK").await;
    // Its owner has to be allowed to lock them.
    all(&db, &mut s, &["GRANT SELECT ON la, lb TO ro", "ALTER VIEW lj OWNER TO ro", "GRANT SELECT ON lj TO ra"]).await;
    for (grant, wanted) in [
        ("GRANT UPDATE ON la TO ro", "42501 permission denied for table la"),
        ("GRANT UPDATE ON lb TO ro", "42501 permission denied for table lb"),
    ] {
        act_as(&mut s, Some("ra"));
        assert_eq!(said(&db, &mut s, join).await, wanted);
        act_as(&mut s, None);
        ok(&db, &mut s, grant).await;
    }
    act_as(&mut s, Some("ra"));
    assert_eq!(said(&db, &mut s, join).await, "1|10|1; 2|20|2; SELECT 2");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_views_default_is_a_label_of_its_enum() {
    let (db, mut s) = with_roles().await;
    all(
        &db,
        &mut s,
        &["CREATE TYPE mood7 AS ENUM ('sad', 'ok')", "CREATE TABLE e7 (id INT PRIMARY KEY, m mood7)", "CREATE VIEW ve7 AS SELECT * FROM e7"],
    )
    .await;
    let bad = said(&db, &mut s, "ALTER VIEW ve7 ALTER COLUMN m SET DEFAULT 'nope'").await;
    assert_eq!(bad, "22P02 invalid input value for enum mood7: \"nope\"");
    ok(&db, &mut s, "ALTER VIEW ve7 ALTER COLUMN m SET DEFAULT 'ok'").await;
    assert_eq!(said(&db, &mut s, "INSERT INTO ve7 (id) VALUES (1) RETURNING *").await, "1|ok; INSERT 0 1");
}

/// A key declared in a block is asked of the rows the block wrote.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_key_added_in_a_block_sees_the_blocks_rows() {
    let (db, mut s) = with_roles().await;
    all(
        &db,
        &mut s,
        &["CREATE TABLE ap (id INT PRIMARY KEY, a TEXT)", "INSERT INTO ap VALUES (1, 'x'), (2, 'y')"],
    )
    .await;
    for (write, key, taken) in [
        ("UPDATE ap SET a = 'x'", "ALTER TABLE ap ADD UNIQUE (a)", true),
        ("UPDATE ap SET a = 'x'", "CREATE UNIQUE INDEX uap ON ap (a)", true),
        ("INSERT INTO ap VALUES (3, 'x')", "CREATE UNIQUE INDEX uap ON ap (lower(a))", true),
        ("UPDATE ap SET a = 'z' WHERE id = 1", "ALTER TABLE ap ADD UNIQUE (a)", false),
    ] {
        ok(&db, &mut s, "BEGIN").await;
        ok(&db, &mut s, write).await;
        let got = said(&db, &mut s, key).await;
        assert_eq!(got.starts_with("23505"), taken, "{write}; {key}: {got}");
        ok(&db, &mut s, "ROLLBACK").await;
    }
    ok(&db, &mut s, "BEGIN").await;
    all(&db, &mut s, &["DELETE FROM ap WHERE id = 2", "UPDATE ap SET a = 'y'", "ALTER TABLE ap ADD UNIQUE (a)", "COMMIT"]).await;
    let again = said(&db, &mut s, "INSERT INTO ap VALUES (4, 'y')").await;
    assert!(again.starts_with("23505"), "{again}");
}

/// An `ALTER` that becomes several is made whole or not at all for a caller
/// of the library too, which has no session.
#[cfg(any(feature = "columnar", feature = "sharding_raft"))]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_embedded_callers_alter_is_undone_whole() {
    let (db, mut s) = with_roles().await;
    all(&db, &mut s, &["CREATE TABLE al (id INT PRIMARY KEY, a TEXT)", "INSERT INTO al VALUES (1, 'x'), (2, 'y')"]).await;
    let run = |sql: &'static str| {
        let purpose = crate::core::rql::lexer_s1::recognize_query_purpose(sql).unwrap();
        crate::core::rql::executor::execute(purpose, db.clone())
    };
    let failed = Box::pin(run("ALTER TABLE al ADD COLUMN c TEXT COLLATE rdb_ci DEFAULT 'q' UNIQUE")).await;
    assert_eq!(failed.first(), Some(&3), "{}", String::from_utf8_lossy(&failed));
    assert_eq!(said(&db, &mut s, "SELECT * FROM al ORDER BY id").await, "1|x; 2|y; SELECT 2");
    let made = Box::pin(run("ALTER TABLE al ADD COLUMN c TEXT COLLATE rdb_ci DEFAULT 'q'")).await;
    assert_ne!(made.first(), Some(&3), "{}", String::from_utf8_lossy(&made));
    assert_eq!(said(&db, &mut s, "SELECT id FROM al WHERE c = 'Q' ORDER BY id").await, "1; 2; SELECT 2");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_field_of_a_row() {
    let (db, mut s) = with_roles().await;
    all(&db, &mut s, &["CREATE TABLE la (id INT PRIMARY KEY, n INT)", "INSERT INTO la VALUES (1, 10), (2, 20), (3, 30)"]).await;
    answered(
        &db,
        &mut s,
        &[
            ("SELECT (d).n FROM (SELECT x AS d FROM (SELECT id, n FROM la) x) q ORDER BY 1", "10; 20; 30; SELECT 3"),
            ("SELECT (r).f1 + 1 FROM (SELECT ROW(id::int, n) AS r FROM la) q ORDER BY 1", "2; 3; 4; SELECT 3"),
            ("SELECT (r).f3 FROM (SELECT ROW(1, 'b') AS r) q", "42703…"),
            (
                "WITH w AS (UPDATE la SET n = n + 1 RETURNING la AS r) SELECT (r).n, (r).id FROM w ORDER BY 2",
                "11|1; 21|2; 31|3; SELECT 3",
            ),
            (
                "WITH w AS (MERGE INTO la USING (VALUES (1, 5), (9, 9)) s(i, b) ON la.id = s.i WHEN MATCHED THEN UPDATE SET n = b \
                 WHEN NOT MATCHED THEN INSERT VALUES (i, b) RETURNING la AS r, s) SELECT (r).n, (s).b, (r).id FROM w ORDER BY 3",
                "5|5|1; 9|9|9; SELECT 2",
            ),
            ("SELECT (s).b, (s).i FROM (SELECT s FROM (VALUES (1, 'x'), (2.5, NULL)) s(i, b)) q ORDER BY 2", "x|1; NULL|2.5; SELECT 2"),
            // (PostgreSQL answers 2 and 2.5: refused here, not read as the first
            // part has it.)
            ("SELECT (s).b FROM (SELECT s FROM (VALUES (1, 2) UNION ALL VALUES (2, 2.5)) s(i, b)) q", "0A000…"),
        ],
    )
    .await;
}
