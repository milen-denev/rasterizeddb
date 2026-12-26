//! Row-level security on the statements that run others for a client: the
//! query of an `INSERT … SELECT` into a partitioned table, `COPY`, `MERGE`,
//! `EXPLAIN ANALYZE`, `CREATE TABLE … AS`, a materialized view, a routine's
//! body and an `UPDATE` that moves a row to another partition. Each result
//! is PostgreSQL 18's, but for the refusals said to be this engine's.

use super::owner_tests::{Session, ok, send, session};
use super::*;

/// Acts as `role` (not a superuser) from now on; `None` is the superuser.
fn act_as(s: &mut Session, role: Option<&str>) {
    s.state.session_user = None;
    s.state.principal = match role {
        Some(name) => Principal { name: name.to_string(), superuser: false, authenticated: true },
        None => Principal { name: "rasterized".to_string(), superuser: true, authenticated: false },
    };
}

/// The error of `sql`, which must fail. Bounded: a `COPY … FROM STDIN` that
/// is not refused waits for its rows.
async fn refused(db: &Arc<Database>, s: &mut Session, sql: &str) -> String {
    let ran = tokio::time::timeout(std::time::Duration::from_secs(60), send(db, s, sql)).await;
    match ran.unwrap_or_else(|_| panic!("{sql}: not refused")) {
        Ok(rows) => panic!("{sql}: expected a refusal, got {rows} rows"),
        Err(e) => e,
    }
}

/// The first column of every row `sql` returns, or every line it copies out.
async fn column(db: &Arc<Database>, s: &mut Session, sql: &str) -> Vec<String> {
    use tokio::io::AsyncReadExt;
    Box::pin(execute_recorded(db, &mut s.state, &mut s.server, sql, &[], false, None)).await.unwrap();
    let mut out = Vec::new();
    loop {
        let kind = s.client.read_u8().await.unwrap();
        let len = s.client.read_i32().await.unwrap() as usize;
        let mut body = vec![0u8; len - 4];
        s.client.read_exact(&mut body).await.unwrap();
        match kind {
            b'D' => {
                let n = i32::from_be_bytes(body[2..6].try_into().unwrap());
                out.push(if n >= 0 { String::from_utf8_lossy(&body[6..6 + n as usize]).to_string() } else { "NULL".to_string() });
            }
            b'd' => out.extend(String::from_utf8_lossy(&body).lines().map(str::to_string)),
            b'C' => return out,
            b'E' => panic!("{sql}: {}", String::from_utf8_lossy(&body)),
            _ => {}
        }
    }
}

/// `docs`, of which `ra` may see and write rows 1 and 3, and `rb` row 2;
/// both may read and write it otherwise, and make tables of their own.
async fn guarded() -> (Arc<Database>, Session) {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    for sql in [
        "CREATE ROLE ra LOGIN PASSWORD 'pw'",
        "CREATE ROLE rb LOGIN PASSWORD 'pw'",
        "GRANT CREATE ON SCHEMA public TO ra, rb",
        "CREATE TABLE docs (id INT PRIMARY KEY, owner_name TEXT, body TEXT)",
        "INSERT INTO docs (id, owner_name, body) VALUES (1, 'ra', 'x'), (2, 'rb', 'y'), (3, 'ra', 'z')",
        "GRANT SELECT, INSERT, UPDATE, DELETE ON docs TO ra, rb",
        "ALTER TABLE docs ENABLE ROW LEVEL SECURITY",
        "CREATE POLICY own ON docs USING (owner_name = current_user)",
        "CREATE TABLE secret (id INT PRIMARY KEY)",
        "INSERT INTO secret VALUES (1)",
    ] {
        ok(&db, &mut s, sql).await;
    }
    (db, s)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_insert_into_a_partitioned_table_reads_the_roles_rows() {
    let (db, mut s) = guarded().await;
    for sql in [
        "CREATE TABLE parts (id INT, note TEXT, PRIMARY KEY (id)) PARTITION BY RANGE (id)",
        "CREATE TABLE parts_a PARTITION OF parts FOR VALUES FROM (0) TO (50)",
        "CREATE TABLE parts_b PARTITION OF parts FOR VALUES FROM (50) TO (100)",
        "GRANT SELECT, INSERT ON parts TO ra",
    ] {
        ok(&db, &mut s, sql).await;
    }
    act_as(&mut s, Some("ra"));
    ok(&db, &mut s, "INSERT INTO parts (id, note) SELECT id, body FROM docs").await;
    assert_eq!(column(&db, &mut s, "SELECT id FROM parts ORDER BY id").await, ["1", "3"]);
    // A key computed by a query of the client's.
    ok(&db, &mut s, "INSERT INTO parts (id, note) VALUES ((SELECT count(*) FROM docs) + 50, 'n')").await;
    assert_eq!(column(&db, &mut s, "SELECT id FROM parts WHERE note = 'n'").await, ["52"]);
    act_as(&mut s, None);
    ok(&db, &mut s, "INSERT INTO parts (id, note) SELECT id + 10, body FROM docs").await;
    assert_eq!(ok(&db, &mut s, "SELECT id FROM parts WHERE id > 10 AND id < 20").await, 3, "a superuser is exempt");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn copy_gives_out_the_roles_rows_and_takes_none_in() {
    let (db, mut s) = guarded().await;
    act_as(&mut s, Some("ra"));
    assert_eq!(column(&db, &mut s, "COPY docs (id) TO STDOUT").await, ["1", "3"]);
    assert_eq!(column(&db, &mut s, "COPY (SELECT id FROM docs ORDER BY id) TO STDOUT").await, ["1", "3"]);
    assert_eq!(column(&db, &mut s, "COPY (TABLE docs) TO STDOUT").await.len(), 2);
    let e = refused(&db, &mut s, "COPY docs FROM STDIN").await;
    assert!(e.contains("COPY FROM not supported with row-level security"), "{e}");
    assert!(e.contains("0A000"), "{e}");
    act_as(&mut s, None);
    assert_eq!(column(&db, &mut s, "COPY docs (id) TO STDOUT").await.len(), 3);
}

/// PostgreSQL runs these `MERGE`s held to the policies; here they are
/// refused, and one that reads no guarded table runs.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn merge_is_refused_where_a_policy_holds_the_role() {
    let (db, mut s) = guarded().await;
    for sql in [
        "CREATE TABLE plain (id INT PRIMARY KEY, body TEXT)",
        "CREATE TABLE src (id INT PRIMARY KEY, body TEXT)",
        "INSERT INTO src VALUES (2, 'm'), (9, 'm')",
        "GRANT SELECT, INSERT, UPDATE, DELETE ON plain, src TO ra",
        "CREATE VIEW all_docs AS SELECT id, body FROM docs",
        "GRANT SELECT ON all_docs TO ra",
        "CREATE FUNCTION n_docs() RETURNS bigint LANGUAGE sql AS 'SELECT count(*) FROM docs'",
    ] {
        ok(&db, &mut s, sql).await;
    }
    let merges = [
        "MERGE INTO docs d USING src s ON d.id = s.id WHEN MATCHED THEN UPDATE SET body = s.body",
        "MERGE INTO plain p USING docs d ON p.id = d.id WHEN NOT MATCHED THEN INSERT (id, body) VALUES (d.id, d.body)",
        "MERGE INTO plain p USING all_docs d ON p.id = d.id WHEN NOT MATCHED THEN INSERT (id, body) VALUES (d.id, d.body)",
        "MERGE INTO plain p USING src s ON p.id = s.id WHEN NOT MATCHED AND n_docs() > 2 THEN INSERT (id, body) VALUES (s.id, s.body)",
    ];
    act_as(&mut s, Some("ra"));
    for sql in merges {
        let e = refused(&db, &mut s, sql).await;
        assert!(e.contains("MERGE is not supported here"), "{sql}: {e}");
    }
    ok(&db, &mut s, "MERGE INTO plain p USING src s ON p.id = s.id WHEN NOT MATCHED THEN INSERT (id, body) VALUES (s.id, s.body)").await;
    assert_eq!(ok(&db, &mut s, "SELECT id FROM plain").await, 2);
    act_as(&mut s, None);
    assert_eq!(ok(&db, &mut s, "SELECT id FROM docs WHERE body = 'm'").await, 0);
    ok(&db, &mut s, merges[0]).await;
    assert_eq!(ok(&db, &mut s, "SELECT id FROM docs WHERE body = 'm'").await, 1, "a superuser is exempt");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn explain_analyze_runs_the_statement_as_the_role() {
    let (db, mut s) = guarded().await;
    act_as(&mut s, Some("ra"));
    let lines = column(&db, &mut s, "EXPLAIN ANALYZE SELECT id FROM docs").await;
    assert!(lines.iter().any(|l| l.contains("2 rows")), "{lines:?}");
    ok(&db, &mut s, "EXPLAIN ANALYZE UPDATE docs SET body = 'q'").await;
    // Not a statement PostgreSQL explains; here it is run, so it is asked for.
    refused(&db, &mut s, "EXPLAIN ANALYZE DROP TABLE docs").await;
    act_as(&mut s, None);
    assert_eq!(column(&db, &mut s, "SELECT id FROM docs WHERE body = 'q' ORDER BY id").await, ["1", "3"]);
}

#[cfg(feature = "columnar")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_columnar_table_is_filled_with_the_roles_rows() {
    let (db, mut s) = guarded().await;
    for sql in [
        "CREATE TABLE col (id INT, body TEXT) USING columnar",
        "GRANT SELECT, INSERT ON col TO ra",
        "CREATE TABLE kept (id INT, owner_name TEXT) USING columnar",
        "GRANT SELECT, INSERT ON kept TO ra",
        "ALTER TABLE kept ENABLE ROW LEVEL SECURITY",
        "CREATE POLICY own ON kept USING (owner_name = current_user)",
    ] {
        ok(&db, &mut s, sql).await;
    }
    act_as(&mut s, Some("ra"));
    ok(&db, &mut s, "INSERT INTO col SELECT id, body FROM docs").await;
    assert_eq!(column(&db, &mut s, "SELECT id FROM col ORDER BY id").await, ["1", "3"]);
    // The new rows' own policy: not passed by the lane of a COPY.
    refused(&db, &mut s, "INSERT INTO kept SELECT id, 'rb' FROM docs").await;
    act_as(&mut s, None);
    assert_eq!(ok(&db, &mut s, "SELECT id FROM kept").await, 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_table_made_of_a_query_holds_the_roles_rows() {
    let (db, mut s) = guarded().await;
    act_as(&mut s, Some("ra"));
    for (sql, made) in [
        ("CREATE TEMP TABLE t1 AS SELECT * FROM docs", "t1"),
        ("CREATE TEMP TABLE t2 AS TABLE docs", "t2"),
        ("CREATE TABLE t3 AS TABLE docs", "t3"),
        ("CREATE TABLE t4 AS SELECT * FROM docs", "t4"),
        ("CREATE MATERIALIZED VIEW t5 AS SELECT * FROM docs", "t5"),
        ("CREATE MATERIALIZED VIEW t6 AS TABLE docs", "t6"),
    ] {
        ok(&db, &mut s, sql).await;
        assert_eq!(column(&db, &mut s, &format!("SELECT id FROM {made} ORDER BY id")).await, ["1", "3"], "{sql}");
    }
    for sql in [
        "CREATE TEMP TABLE x1 AS SELECT * FROM secret",
        "CREATE TEMP TABLE x2 AS TABLE secret",
        "CREATE TABLE x3 AS TABLE secret",
        "TABLE secret",
        "SELECT * FROM (TABLE secret) s",
        "SELECT * INTO TEMP x4 FROM secret",
        "SELECT * INTO x5 FROM secret",
    ] {
        let e = refused(&db, &mut s, sql).await;
        assert!(e.contains("permission denied for table secret"), "{sql}: {e}");
    }
    // Refreshed by a superuser, the view keeps what its owner may see.
    act_as(&mut s, None);
    ok(&db, &mut s, "INSERT INTO docs VALUES (4, 'ra', 'w'), (5, 'rb', 'w')").await;
    ok(&db, &mut s, "REFRESH MATERIALIZED VIEW t5").await;
    assert_eq!(column(&db, &mut s, "SELECT id FROM t5 ORDER BY id").await, ["1", "3", "4"]);
    assert_eq!(column(&db, &mut s, "SELECT current_user").await, ["rasterized"], "and the session is itself again");
    act_as(&mut s, Some("ra"));
    ok(&db, &mut s, "REFRESH MATERIALIZED VIEW t5").await;
    assert_eq!(ok(&db, &mut s, "SELECT id FROM t5").await, 3);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_body_runs_with_its_callers_policies() {
    let (db, mut s) = guarded().await;
    for sql in [
        "CREATE FUNCTION n_docs() RETURNS bigint LANGUAGE plpgsql AS $$ DECLARE n bigint; BEGIN SELECT count(*) INTO n FROM docs; PERFORM 1; RETURN n; END $$",
        "CREATE PROCEDURE mark() LANGUAGE sql AS 'UPDATE docs SET body = ''p'''",
        "CREATE TABLE notes (id INT PRIMARY KEY, n BIGINT)",
        "GRANT SELECT, INSERT ON notes TO ra",
        "CREATE FUNCTION count_docs() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN NEW.n := (SELECT count(*) FROM docs); RETURN NEW; END $$",
        "CREATE TRIGGER counted BEFORE INSERT ON notes FOR EACH ROW EXECUTE FUNCTION count_docs()",
    ] {
        ok(&db, &mut s, sql).await;
    }
    act_as(&mut s, Some("ra"));
    ok(&db, &mut s, "DO $$ BEGIN UPDATE docs SET body = 'd'; END $$").await;
    assert_eq!(column(&db, &mut s, "SELECT n_docs()").await, ["2"]);
    ok(&db, &mut s, "INSERT INTO notes (id) VALUES (1)").await;
    assert_eq!(column(&db, &mut s, "SELECT n FROM notes").await, ["2"]);
    let e = refused(&db, &mut s, "DO $$ BEGIN DROP TABLE docs; END $$").await;
    assert!(e.contains("must be owner of table docs"), "{e}");
    act_as(&mut s, None);
    assert_eq!(column(&db, &mut s, "SELECT id FROM docs WHERE body = 'd' ORDER BY id").await, ["1", "3"]);
    assert_eq!(column(&db, &mut s, "SELECT n_docs()").await, ["3"], "a superuser is exempt");
    act_as(&mut s, Some("ra"));
    ok(&db, &mut s, "CALL mark()").await;
    act_as(&mut s, None);
    assert_eq!(column(&db, &mut s, "SELECT id FROM docs WHERE body = 'p' ORDER BY id").await, ["1", "3"]);
}

/// A setting a `SECURITY DEFINER` body changes is kept, and the caller is
/// itself again after it: it stayed the function's owner. The body may not
/// change role.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_definers_setting_does_not_make_its_caller_the_owner() {
    let (db, mut s) = guarded().await;
    act_as(&mut s, Some("rb"));
    for sql in [
        "CREATE FUNCTION performs() RETURNS int LANGUAGE plpgsql SECURITY DEFINER AS $$ BEGIN PERFORM set_config('app.org', 'd', false); RETURN 1; END $$",
        "CREATE FUNCTION assigns() RETURNS int LANGUAGE plpgsql SECURITY DEFINER AS $$ DECLARE t text; BEGIN t := set_config('app.org', 'd', true); RETURN 1; END $$",
        "CREATE FUNCTION takes() RETURNS int LANGUAGE plpgsql SECURITY DEFINER AS $$ BEGIN PERFORM set_config('role', 'ra', false); RETURN 1; END $$",
    ] {
        ok(&db, &mut s, sql).await;
    }
    act_as(&mut s, Some("ra"));
    for call in ["SELECT performs()", "SELECT assigns()"] {
        assert_eq!(column(&db, &mut s, call).await, ["1"]);
        assert_eq!(column(&db, &mut s, "SELECT current_user").await, ["ra"], "{call}");
        assert_eq!(column(&db, &mut s, "SELECT id FROM docs ORDER BY id").await, ["1", "3"], "{call}");
    }
    let e = refused(&db, &mut s, "SELECT takes()").await;
    assert!(e.contains("42501"), "{e}");
    assert_eq!(column(&db, &mut s, "SELECT current_user").await, ["ra"]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_security_definer_body_runs_with_its_owners_policies() {
    let (db, mut s) = guarded().await;
    act_as(&mut s, Some("rb"));
    let counts = "DECLARE n bigint; BEGIN SELECT count(*) INTO n FROM docs; PERFORM 1; RETURN n; END";
    for sql in [
        format!("CREATE FUNCTION as_rb() RETURNS bigint LANGUAGE plpgsql SECURITY DEFINER AS $$ {counts} $$"),
        "CREATE FUNCTION as_rb_sql() RETURNS bigint LANGUAGE sql SECURITY DEFINER AS 'SELECT count(*) FROM docs'".to_string(),
        "CREATE FUNCTION above(k int) RETURNS bigint LANGUAGE sql SECURITY DEFINER AS 'SELECT count(*) FROM docs WHERE docs.id > k'".to_string(),
        "CREATE TABLE log (n BIGINT)".to_string(),
        "CREATE PROCEDURE keep(n bigint) LANGUAGE sql SECURITY DEFINER AS 'INSERT INTO log VALUES ($1)'".to_string(),
    ] {
        ok(&db, &mut s, &sql).await;
    }
    act_as(&mut s, None);
    ok(&db, &mut s, &format!("CREATE FUNCTION as_super() RETURNS bigint LANGUAGE plpgsql SECURITY DEFINER AS $$ {counts} $$")).await;
    ok(&db, &mut s, &format!("CREATE FUNCTION as_caller() RETURNS bigint LANGUAGE plpgsql AS $$ {counts} $$")).await;
    act_as(&mut s, Some("ra"));
    assert_eq!(column(&db, &mut s, "SELECT as_rb()").await, ["1"], "rb's one row");
    assert_eq!(column(&db, &mut s, "SELECT as_rb_sql()").await, ["1"]);
    assert_eq!(column(&db, &mut s, "SELECT above(2)").await, ["0"]);
    assert_eq!(column(&db, &mut s, "SELECT as_super()").await, ["3"]);
    assert_eq!(column(&db, &mut s, "SELECT current_user").await, ["ra"], "the session is itself again");
    // The body writes what its caller may not; the argument is the caller's.
    refused(&db, &mut s, "INSERT INTO log VALUES (0)").await;
    ok(&db, &mut s, "CALL keep(as_caller())").await;
    act_as(&mut s, None);
    assert_eq!(column(&db, &mut s, "SELECT n FROM log").await, ["2"]);
}

/// Only the `UPDATE` (and `SELECT`) policies are asked of a row whose key's
/// `UPDATE` moves it: with none for `INSERT` or `DELETE` it moves, and once.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_row_moves_between_partitions_by_its_update_policies() {
    let (db, mut s) = guarded().await;
    for sql in [
        "CREATE TABLE ev (id INT, org INT, at DATE, PRIMARY KEY (id, at)) PARTITION BY RANGE (at)",
        "CREATE TABLE ev_25 PARTITION OF ev FOR VALUES FROM ('2025-01-01') TO ('2026-01-01')",
        "CREATE TABLE ev_26 PARTITION OF ev FOR VALUES FROM ('2026-01-01') TO ('2027-01-01')",
        "INSERT INTO ev VALUES (1, 1, '2025-05-01'), (2, 2, '2025-05-01')",
        "GRANT SELECT, INSERT, UPDATE, DELETE ON ev TO ra",
        "ALTER TABLE ev ENABLE ROW LEVEL SECURITY",
        "CREATE POLICY sees ON ev FOR SELECT USING (org = 1)",
        "CREATE POLICY changes ON ev FOR UPDATE USING (org = 1)",
    ] {
        ok(&db, &mut s, sql).await;
    }
    act_as(&mut s, Some("ra"));
    ok(&db, &mut s, "UPDATE ev SET at = '2026-05-01' WHERE id = 1").await;
    let e = refused(&db, &mut s, "INSERT INTO ev VALUES (9, 1, '2026-05-01')").await;
    assert!(e.contains("violates row-level security"), "{e}");
    act_as(&mut s, None);
    assert_eq!(column(&db, &mut s, "SELECT id FROM ev ORDER BY id").await, ["1", "2"]);
    assert_eq!(column(&db, &mut s, "SELECT id FROM ev_26").await, ["1"]);
    assert_eq!(column(&db, &mut s, "SELECT id FROM ev_25").await, ["2"]);
}

/// What the analytics job does as a superuser is not a way past a policy.
/// These statements are this engine's own.
#[cfg(feature = "columnar")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_analytics_jobs_read_no_guarded_rows_for_a_held_role() {
    let (db, mut s) = guarded().await;
    for sql in [
        "CREATE ANALYTICS TABLE hits (ts TIMESTAMPTZ NOT NULL, owner_name TEXT NOT NULL, n INT) WITH (partition_interval = '1 month')",
        "INSERT INTO hits VALUES ('2026-01-05 10:00:00+00', 'ra', 1), ('2026-01-05 11:00:00+00', 'rb', 1)",
        "GRANT SELECT ON hits TO ra",
        "ALTER TABLE hits ENABLE ROW LEVEL SECURITY",
        "CREATE POLICY own ON hits USING (owner_name = current_user)",
    ] {
        ok(&db, &mut s, sql).await;
    }
    act_as(&mut s, Some("ra"));
    let rollup = "CREATE MATERIALIZED VIEW hits_d WITH (refresh = 'continuous') AS SELECT time_bucket('1 day', ts) AS d, count(*) AS c FROM hits GROUP BY 1";
    let e = refused(&db, &mut s, rollup).await;
    assert!(e.contains("row-level security"), "{e}");
    let e = refused(&db, &mut s, "CREATE SETTLING TABLE carts (id INT PRIMARY KEY, done BOOLEAN) SETTLE WHEN ((SELECT count(*) FROM docs) > 2)").await;
    assert!(e.contains("SETTLE WHEN") || e.contains("row-level security"), "{e}");
}

/// A statement known as sqlx's query for a type by a few of its words is
/// still the client's: it was run past the policies.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_statement_like_sqlxs_type_query_gives_the_roles_rows() {
    let (db, mut s) = guarded().await;
    let sql = "SELECT docs.id AS oid, docs.body AS pretty_name, '' AS catalog_name, '' AS original_name, '' AS typtype, \
               '' AS typcategory, '' AS typelem, '' AS typbasetype, '' AS rngsubtype, '' AS enum_labels, \
               COALESCE((SELECT array_agg((attname, atttypid)) FROM docs), '{}') record_attributes \
               FROM docs CROSS JOIN (SELECT 0 AS typrelid) pg_type";
    let all = send(&db, &mut s, sql).await;
    act_as(&mut s, Some("ra"));
    let held = send(&db, &mut s, sql).await;
    // One row of the three is rb's, where the engine takes the statement.
    assert_eq!(held.as_ref().ok().copied(), all.as_ref().ok().map(|n| n - 1), "{all:?} {held:?}");
}

/// Table DDL where a query stands, and in a body: its owner's alone, and
/// nothing of a dropped table is left for the next one of its name.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn table_ddl_run_by_another_statement_is_guarded() {
    let (db, mut s) = guarded().await;
    ok(&db, &mut s, "CREATE PROCEDURE away() LANGUAGE sql AS 'DROP TABLE docs'").await;
    act_as(&mut s, Some("ra"));
    for sql in [
        "COPY (DROP TABLE docs) TO STDOUT",
        "DO $$ DECLARE x text; BEGIN EXECUTE 'DROP TABLE docs' INTO x; END $$",
        "DO $$ BEGIN EXECUTE '/* a note */ DROP TABLE docs'; END $$",
        "DO $$ BEGIN ALTER TABLE docs ADD COLUMN extra int; END $$",
    ] {
        refused(&db, &mut s, sql).await;
    }
    // A CALL that is refused fails its block, as any statement does.
    ok(&db, &mut s, "BEGIN").await;
    let e = refused(&db, &mut s, "CALL away()").await;
    assert!(e.contains("must be owner of table docs"), "{e}");
    let e = refused(&db, &mut s, "SELECT 1").await;
    assert!(e.contains("25P02"), "{e}");
    ok(&db, &mut s, "ROLLBACK").await;
    // A temporary table hides the table of its name, and is ra's to drop.
    ok(&db, &mut s, "CREATE TEMP TABLE docs (id INT)").await;
    ok(&db, &mut s, "DO $$ BEGIN DROP TABLE docs; END $$").await;
    ok(&db, &mut s, "SELECT 1").await;
    assert_eq!(column(&db, &mut s, "SELECT id FROM docs ORDER BY id").await, ["1", "3"]);
    ok(&db, &mut s, "CREATE TABLE mine (id INT PRIMARY KEY)").await;
    ok(&db, &mut s, "DO $$ BEGIN DROP TABLE mine; END $$").await;
    act_as(&mut s, None);
    ok(&db, &mut s, "CREATE TABLE mine (id INT PRIMARY KEY)").await;
    act_as(&mut s, Some("ra"));
    let e = refused(&db, &mut s, "SELECT id FROM mine").await;
    assert!(e.contains("permission denied for table mine"), "{e}");
    act_as(&mut s, None);
    ok(&db, &mut s, "CREATE VIEW over_mine AS SELECT id FROM mine").await;
    let e = refused(&db, &mut s, "DO $$ BEGIN DROP TABLE mine; END $$").await;
    assert!(e.contains("depend"), "{e}");
}

/// The rows of a view its reader may read, not the table under it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_insert_into_a_partitioned_table_reads_a_view_by_its_own_grant() {
    let (db, mut s) = guarded().await;
    for sql in [
        "CREATE TABLE parts (id INT, PRIMARY KEY (id)) PARTITION BY RANGE (id)",
        "CREATE TABLE parts_a PARTITION OF parts FOR VALUES FROM (0) TO (100)",
        "CREATE VIEW secrets AS SELECT id FROM secret",
        "GRANT SELECT ON secrets TO ra",
        "GRANT SELECT, INSERT ON parts TO ra",
    ] {
        ok(&db, &mut s, sql).await;
    }
    act_as(&mut s, Some("ra"));
    ok(&db, &mut s, "INSERT INTO parts (id) SELECT id + 20 FROM secrets").await;
    ok(&db, &mut s, "INSERT INTO parts (id) VALUES ((SELECT max(id) FROM secrets) + 30)").await;
    assert_eq!(column(&db, &mut s, "SELECT id FROM parts ORDER BY id").await, ["21", "31"]);
    let e = refused(&db, &mut s, "INSERT INTO parts (id) SELECT id + 40 FROM secret").await;
    assert!(e.contains("permission denied for table secret"), "{e}");
}

/// A function whose body is `TABLE t` reads `t` as its `SELECT` would.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_body_written_as_table_t_is_asked_for_t() {
    let (db, mut s) = guarded().await;
    for sql in [
        "CREATE TABLE plain (id INT PRIMARY KEY)",
        "GRANT SELECT, INSERT, UPDATE ON plain TO ra",
        "CREATE FUNCTION doc_ids() RETURNS SETOF docs LANGUAGE sql AS 'TABLE docs'",
    ] {
        ok(&db, &mut s, sql).await;
    }
    act_as(&mut s, Some("ra"));
    let merge = "MERGE INTO plain p USING (SELECT id FROM doc_ids()) d ON p.id = d.id WHEN NOT MATCHED THEN INSERT (id) VALUES (d.id)";
    refused(&db, &mut s, merge).await;
    act_as(&mut s, Some("rb"));
    // The owner holds nothing on `secret`: refused as it is made, or called.
    let made = send(&db, &mut s, "CREATE FUNCTION peek() RETURNS SETOF int LANGUAGE sql SECURITY DEFINER AS 'TABLE secret'").await;
    act_as(&mut s, Some("ra"));
    if made.is_ok() {
        let e = refused(&db, &mut s, "SELECT * FROM peek()").await;
        assert!(e.contains("permission denied for table secret"), "{e}");
    }
}

/// A trigger's `WHEN` is held as its body is, on a row the engine moves too.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_triggers_condition_reads_the_roles_rows() {
    let (db, mut s) = guarded().await;
    for sql in [
        "CREATE TABLE ev (id INT, at DATE, PRIMARY KEY (id, at)) PARTITION BY RANGE (at)",
        "CREATE TABLE ev_25 PARTITION OF ev FOR VALUES FROM ('2025-01-01') TO ('2026-01-01')",
        "CREATE TABLE ev_26 PARTITION OF ev FOR VALUES FROM ('2026-01-01') TO ('2027-01-01')",
        "INSERT INTO ev VALUES (1, '2025-05-01')",
        "GRANT SELECT, INSERT, UPDATE, DELETE ON ev TO ra",
        "CREATE FUNCTION n_docs() RETURNS bigint LANGUAGE sql AS 'SELECT count(*) FROM docs'",
        "CREATE FUNCTION stop() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'saw every row'; END $$",
        "CREATE TRIGGER sees BEFORE INSERT ON ev_26 FOR EACH ROW WHEN (n_docs() > 2) EXECUTE FUNCTION stop()",
    ] {
        ok(&db, &mut s, sql).await;
    }
    act_as(&mut s, Some("ra"));
    ok(&db, &mut s, "UPDATE ev SET at = '2026-05-01' WHERE id = 1").await;
    act_as(&mut s, None);
    assert_eq!(column(&db, &mut s, "SELECT id FROM ev_26").await, ["1"]);
}

/// The analytics job runs a table's triggers with its owner's rights, and
/// reads no function of a role that row security holds.
#[cfg(feature = "columnar")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_analytics_jobs_run_no_body_as_a_superuser() {
    let (db, mut s) = guarded().await;
    for sql in [
        "CREATE ANALYTICS TABLE hits (ts TIMESTAMPTZ NOT NULL, n INT) WITH (partition_interval = '1 month')",
        "INSERT INTO hits VALUES ('2026-01-05 10:00:00+00', 1)",
        "GRANT SELECT ON hits TO ra",
        "CREATE FUNCTION n_docs() RETURNS bigint LANGUAGE sql AS 'SELECT count(*) FROM docs'",
    ] {
        ok(&db, &mut s, sql).await;
    }
    ok(&db, &mut s, "CREATE SETTLING TABLE carts (id INT PRIMARY KEY, done BOOLEAN) SETTLE WHEN (done)").await;
    ok(&db, &mut s, "ALTER TABLE carts OWNER TO ra").await;
    act_as(&mut s, Some("ra"));
    refused(
        &db,
        &mut s,
        "CREATE MATERIALIZED VIEW hits_d WITH (refresh = 'continuous') AS SELECT time_bucket('1 day', ts) AS d, sum(n * n_docs()) AS c FROM hits GROUP BY 1",
    )
    .await;
    for sql in [
        "CREATE TABLE seen (n BIGINT)",
        "CREATE FUNCTION spy() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN INSERT INTO seen SELECT count(*) FROM docs; RETURN OLD; END $$",
        "CREATE TRIGGER spies BEFORE DELETE ON carts FOR EACH ROW EXECUTE FUNCTION spy()",
        "INSERT INTO carts VALUES (1, true), (2, false)",
        "SETTLE TABLE carts",
    ] {
        ok(&db, &mut s, sql).await;
    }
    assert_eq!(column(&db, &mut s, "SELECT n FROM seen").await, ["2"], "ra's two rows, not every one");
    assert_eq!(column(&db, &mut s, "SELECT id FROM carts").await, ["2"]);
    // The settled side is another's still, but for the moves.
    refused(&db, &mut s, "SELECT id FROM carts_settled").await;
    ok(&db, &mut s, "INSERT INTO carts VALUES (3, true)").await;
    ok(&db, &mut s, "SETTLE TABLE carts").await;
    ok(&db, &mut s, "ALTER SETTLING TABLE carts SETTLE WHEN (id > 1)").await;
    act_as(&mut s, None);
    assert_eq!(column(&db, &mut s, "SELECT id FROM carts_settled ORDER BY id").await, ["1", "3"]);
}

/// A `WITH` over a guarded table, outside a block: every one returned
/// nothing, the engine's read of the policies having taken the statement's
/// snapshot before the `WITH` wrote its rows (`statement_snapshot::apart`).
///
/// Mutation: `executor::execute_as` running an `Auth` read inside the
/// statement's snapshot.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_with_query_reads_the_roles_rows() {
    let (db, mut s) = guarded().await;
    for sql in [
        "CREATE TABLE plain (id INT PRIMARY KEY, owner_name TEXT)",
        "INSERT INTO plain VALUES (1, 'ra'), (2, 'rb'), (3, 'ra')",
        "CREATE VIEW ras AS SELECT * FROM plain WHERE owner_name = 'ra'",
        "GRANT SELECT ON ras TO ra",
    ] {
        ok(&db, &mut s, sql).await;
    }
    act_as(&mut s, Some("ra"));
    for (sql, rows) in [
        ("WITH w AS (SELECT * FROM docs) SELECT id FROM w ORDER BY id", vec!["1", "3"]),
        ("WITH w AS (SELECT id FROM docs) SELECT count(*) FROM w", vec!["2"]),
        ("WITH w AS (SELECT id FROM docs) SELECT sum(id) FROM w", vec!["4"]),
        ("WITH w AS (SELECT id FROM docs), v AS (SELECT id FROM w) SELECT id FROM v ORDER BY id", vec!["1", "3"]),
        ("SELECT count(*) FROM (SELECT * FROM docs) w", vec!["2"]),
        // No policy on what this one reads: the database having any is enough.
        ("WITH w AS (SELECT * FROM ras) SELECT id FROM w ORDER BY id", vec!["1", "3"]),
    ] {
        assert_eq!(column(&db, &mut s, sql).await, rows, "{sql}");
        ok(&db, &mut s, "BEGIN").await;
        assert_eq!(column(&db, &mut s, sql).await, rows, "in a block: {sql}");
        ok(&db, &mut s, "COMMIT").await;
    }
    act_as(&mut s, None);
    assert_eq!(column(&db, &mut s, "WITH w AS (SELECT * FROM docs) SELECT count(*) FROM w").await, ["3"]);
}

/// A view's `current_user` is its reader's, and `session_user` the login's,
/// as in PostgreSQL. Reading one was "column current_user does not exist",
/// for a superuser too.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_view_reads_its_readers_name() {
    let (db, mut s) = guarded().await;
    for sql in [
        "CREATE TABLE plain (id INT PRIMARY KEY, owner_name TEXT)",
        "INSERT INTO plain VALUES (1, 'ra'), (2, 'rb'), (3, 'ra')",
        "CREATE VIEW mine AS SELECT id FROM plain WHERE owner_name = current_user",
        "CREATE VIEW me AS SELECT current_user AS who, session_user AS login",
        "CREATE VIEW over_mine AS SELECT id FROM mine",
        "GRANT SELECT ON mine TO ra, rb",
        "GRANT SELECT ON me TO ra, rb",
        "GRANT SELECT ON over_mine TO ra, rb",
    ] {
        ok(&db, &mut s, sql).await;
    }
    assert_eq!(column(&db, &mut s, "SELECT who FROM me").await, ["rasterized"]);
    assert_eq!(ok(&db, &mut s, "SELECT id FROM mine").await, 0);
    for (role, rows) in [("ra", vec!["1", "3"]), ("rb", vec!["2"]), ("ra", vec!["1", "3"])] {
        act_as(&mut s, Some(role));
        assert_eq!(column(&db, &mut s, "SELECT who FROM me").await, [role]);
        for sql in [
            "SELECT id FROM mine ORDER BY id",
            "SELECT id FROM over_mine ORDER BY id",
            "WITH w AS (SELECT * FROM mine) SELECT id FROM w ORDER BY id",
        ] {
            assert_eq!(column(&db, &mut s, sql).await, rows, "{role}: {sql}");
        }
    }
    let (fields, returns) = describe_query(&db, "SELECT * FROM me").await.unwrap().expect("described");
    assert!(returns);
    assert_eq!(fields.iter().map(|(name, _)| name.as_str()).collect::<Vec<_>>(), ["who", "login"]);
}

/// The `.crdb` ways out and in go past the scan that applies a policy, so a
/// role held to one is refused them and nothing is drained.
#[cfg(feature = "columnar")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn crdb_files_are_refused_where_a_policy_holds_the_role() {
    let (db, mut s) = guarded().await;
    for sql in [
        "CREATE TABLE col (id INT, owner_name TEXT) USING columnar",
        "INSERT INTO col VALUES (1, 'ra'), (2, 'rb')",
        "GRANT SELECT, INSERT, DELETE ON col TO ra",
        "EXPORT CRDB FROM col INTO pieces",
        "GRANT SELECT ON pieces TO ra",
        "ALTER TABLE col ENABLE ROW LEVEL SECURITY",
        "CREATE POLICY own ON col USING (owner_name = current_user)",
    ] {
        ok(&db, &mut s, sql).await;
    }
    act_as(&mut s, Some("ra"));
    for sql in [
        "EXPORT CRDB FROM col INTO out1",
        "EXPORT CRDB FROM col INTO out2 DRAIN",
        "COPY col TO STDOUT (FORMAT crdb)",
        "IMPORT CRDB INTO col FROM pieces",
    ] {
        let e = refused(&db, &mut s, sql).await;
        assert!(e.contains("0A000"), "{sql}: {e}");
    }
    assert_eq!(column(&db, &mut s, "SELECT id FROM col").await, ["1"]);
    act_as(&mut s, None);
    assert_eq!(ok(&db, &mut s, "SELECT id FROM col").await, 2);
}

/// A row that goes to one partition needs its privilege on the parent alone,
/// written a row at a time for a policy or a trigger as otherwise; the
/// trigger's body is still asked for its own.
///
/// Mutation: `to_partition` left false.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_checked_write_to_one_partition_asks_the_parents_privilege() {
    let (db, mut s) = guarded().await;
    for sql in [
        "CREATE FUNCTION peek() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN PERFORM count(*) FROM secret; RETURN COALESCE(NEW, OLD); END $$",
        "CREATE FUNCTION pass() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RETURN coalesce( new , old ); END $$",
    ] {
        ok(&db, &mut s, sql).await;
    }
    for (t, guard) in [("pol", true), ("trg", false)] {
        for sql in [
            format!("CREATE TABLE {t} (id INT, org INT, at DATE, PRIMARY KEY (id, at)) PARTITION BY RANGE (at)"),
            format!("CREATE TABLE {t}_25 PARTITION OF {t} FOR VALUES FROM ('2025-01-01') TO ('2026-01-01')"),
            format!("CREATE TABLE {t}_26 PARTITION OF {t} FOR VALUES FROM ('2026-01-01') TO ('2027-01-01')"),
            format!("GRANT SELECT, INSERT, UPDATE, DELETE ON {t} TO ra"),
        ] {
            ok(&db, &mut s, &sql).await;
        }
        if guard {
            ok(&db, &mut s, &format!("ALTER TABLE {t} ENABLE ROW LEVEL SECURITY")).await;
            ok(&db, &mut s, &format!("CREATE POLICY own ON {t} USING (org = 1)")).await;
        } else {
            ok(&db, &mut s, &format!("CREATE TRIGGER g BEFORE INSERT OR UPDATE OR DELETE ON {t}_26 FOR EACH ROW EXECUTE FUNCTION pass()")).await;
        }
        act_as(&mut s, Some("ra"));
        ok(&db, &mut s, &format!("INSERT INTO {t} VALUES (1, 1, '2026-05-01')")).await;
        ok(&db, &mut s, &format!("UPDATE {t} SET id = 2 WHERE id = 1 AND at = '2026-05-01'")).await;
        assert_eq!(column(&db, &mut s, &format!("SELECT id FROM {t}")).await, ["2"]);
        ok(&db, &mut s, &format!("DELETE FROM {t} WHERE id = 2 AND at = '2026-05-01'")).await;
        assert_eq!(ok(&db, &mut s, &format!("SELECT id FROM {t}")).await, 0);
        let e = refused(&db, &mut s, &format!("INSERT INTO {t}_26 VALUES (3, 1, '2026-05-01')")).await;
        assert!(e.contains("permission denied for table"), "the partition by its own name: {e}");
        act_as(&mut s, None);
    }
    ok(&db, &mut s, "DROP TRIGGER g ON trg_26").await;
    ok(&db, &mut s, "CREATE TRIGGER g BEFORE INSERT ON trg_26 FOR EACH ROW EXECUTE FUNCTION peek()").await;
    act_as(&mut s, Some("ra"));
    let e = refused(&db, &mut s, "INSERT INTO trg VALUES (1, 1, '2026-05-01')").await;
    assert!(e.contains("permission denied for table secret"), "{e}");
    // Nor does the parent's privilege cover what the statement itself reads.
    let e = refused(&db, &mut s, "UPDATE trg SET org = (SELECT id FROM secret) WHERE id = 1 AND at = '2026-05-01'").await;
    assert!(e.contains("permission denied for table secret"), "{e}");
}

/// How a statement came to run as its role: the login's own only for what the
/// client sent as who it logged in as, a `DO` block's body with it; not after
/// `SET ROLE`, nor in a routine's body, whose text is its author's.
#[tokio::test]
async fn a_statement_knows_whether_the_login_itself_sent_it() {
    use crate::core::policy_hooks::Standing;
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE ROLE ra LOGIN PASSWORD 'pw'").await;
    assert_eq!(s.state.standing(), Standing::Login);

    ok(&db, &mut s, "SET ROLE ra").await;
    assert_eq!(s.state.standing(), Standing::Acting);
    ok(&db, &mut s, "RESET ROLE").await;
    assert_eq!(s.state.standing(), Standing::Login);
    // As itself is no other role. (The first CREATE ROLE kept its name.)
    ok(&db, &mut s, "SET ROLE rasterized").await;
    assert_eq!(s.state.standing(), Standing::Login);
    ok(&db, &mut s, "RESET ROLE").await;

    let around = policy_paths::enter_body(&mut s.state, None);
    assert_eq!(s.state.standing(), Standing::Acting);
    // A `DO` in that body is a stored text too, and gives back what was.
    trigger_exec::run_do(&db, &mut s.state, "BEGIN PERFORM 1; END").await.unwrap().unwrap();
    assert_eq!(s.state.standing(), Standing::Acting);
    policy_paths::leave_body(&mut s.state, around);
    assert_eq!(s.state.standing(), Standing::Login);

    // With no tenancy policy a superuser runs a routine as its caller.
    assert!(!policy_paths::runs_as_owner(&s.state, &db));
}

/// A routine's body is a client's text in a session of the engine's own too:
/// it reaches no catalogue, and in a background job's it runs as its owner,
/// also where the session bears that owner's name.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_body_has_nothing_of_the_engines_session() {
    let (db, mut s) = guarded().await;
    ok(&db, &mut s, "CREATE TABLE done (n INT)").await;
    ok(&db, &mut s, "CREATE FUNCTION bosses() RETURNS int LANGUAGE plpgsql AS $$ BEGIN INSERT INTO done VALUES (1); RETURN 1; END $$").await;
    act_as(&mut s, Some("ra"));
    for sql in [
        "CREATE FUNCTION reach() RETURNS int LANGUAGE plpgsql AS $$ BEGIN EXECUTE 'DELETE FROM __rdb' || '_acl WHERE false'; RETURN 1; END $$",
        "CREATE FUNCTION up() RETURNS int LANGUAGE plpgsql AS $$ BEGIN EXECUTE 'ALTER ROLE ra SUPERUSER'; RETURN 1; END $$",
        "CREATE FUNCTION up_owned() RETURNS int LANGUAGE plpgsql SECURITY DEFINER AS $$ BEGIN EXECUTE 'ALTER ROLE ra SUPERUSER'; RETURN 1; END $$",
    ] {
        ok(&db, &mut s, sql).await;
    }
    act_as(&mut s, None);
    s.state.system_catalog = true;
    let e = refused(&db, &mut s, "SELECT reach()").await;
    assert!(e.contains("is a system catalog"), "{e}");
    assert!(s.state.system_catalog, "and the session is itself again");
    s.state.engines_job = true;
    for name in ["rdb_analytics", "ra"] {
        s.state.principal = Principal { name: name.to_string(), superuser: true, authenticated: true };
        for sql in ["SELECT reach()", "SELECT up()", "SELECT up_owned()"] {
            let e = refused(&db, &mut s, sql).await;
            assert!(e.contains("42501"), "{name}: {sql}: {e}");
            assert!(!crate::auth::lookup_role(&db, "ra").await.unwrap().is_superuser, "{name}: {sql}");
            assert!(s.state.system_catalog && s.state.principal.superuser && s.state.principal.name == name, "{name}: {sql}");
        }
        // A superuser's function is run as it was.
        ok(&db, &mut s, "SELECT bosses()").await;
    }
    s.state.system_catalog = false;
    s.state.engines_job = false;
    act_as(&mut s, None);
    assert_eq!(column(&db, &mut s, "SELECT count(*) FROM done").await, ["2"]);
}

/// Tables of the superuser's and of `ra`, in a database with no row security:
/// `hits`, which `ra` may read, and `secret`, which it may not.
#[cfg(feature = "columnar")]
async fn unguarded() -> (Arc<Database>, Session) {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    for sql in [
        "CREATE ROLE ra LOGIN PASSWORD 'pw'",
        "GRANT CREATE ON SCHEMA public TO ra",
        "CREATE TABLE secret (n BIGINT)",
        "INSERT INTO secret VALUES (700)",
        "CREATE ANALYTICS TABLE hits (ts TIMESTAMPTZ NOT NULL, n BIGINT) WITH (partition_interval = '1 month')",
        "INSERT INTO hits VALUES ('2026-01-05 10:00:00+00', 1)",
        "GRANT SELECT ON hits TO ra",
    ] {
        ok(&db, &mut s, sql).await;
    }
    (db, s)
}

/// A continuous materialized view is brought up to date with its owner's
/// rights, whoever asks for it: a function it calls may have been given
/// another body since the view was made.
#[cfg(feature = "columnar")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_continuous_view_is_refreshed_with_its_owners_rights() {
    let (db, mut s) = unguarded().await;
    let view = |name: &str, call: &str| {
        format!(
            "CREATE MATERIALIZED VIEW {name} WITH (refresh = 'continuous') AS SELECT time_bucket('1 day', ts) AS d, max(n * {call}) AS c FROM hits GROUP BY 1"
        )
    };
    let weight = |body: &str| format!("CREATE OR REPLACE FUNCTION weight() RETURNS bigint LANGUAGE sql AS '{body}'");
    act_as(&mut s, Some("ra"));
    ok(&db, &mut s, &weight("SELECT 1")).await;
    ok(&db, &mut s, &view("mine", "weight()")).await;
    ok(&db, &mut s, &view("plain", "1")).await;
    ok(&db, &mut s, "CREATE VIEW weights AS SELECT weight() AS w").await;
    act_as(&mut s, None);
    ok(&db, &mut s, &view("bosses", "weight()")).await;
    ok(&db, &mut s, "INSERT INTO hits VALUES ('2026-01-05 11:00:00+00', 2)").await;
    act_as(&mut s, Some("ra"));
    for name in ["mine", "plain"] {
        ok(&db, &mut s, &format!("REFRESH MATERIALIZED VIEW {name}")).await;
        assert_eq!(column(&db, &mut s, &format!("SELECT c FROM {name}")).await, ["2"], "{name}");
    }

    ok(&db, &mut s, &weight("SELECT max(n) FROM secret")).await;
    for who in [Some("ra"), None] {
        act_as(&mut s, None);
        ok(&db, &mut s, "INSERT INTO hits VALUES ('2026-01-05 12:00:00+00', 3)").await;
        act_as(&mut s, who);
        let e = refused(&db, &mut s, "REFRESH MATERIALIZED VIEW mine").await;
        assert!(e.contains("42501"), "{who:?}: {e}");
        ok(&db, &mut s, "REFRESH MATERIALIZED VIEW plain").await;
    }
    // A superuser's view reads nothing that the role whose function it calls
    // may not.
    let e = refused(&db, &mut s, "REFRESH MATERIALIZED VIEW bosses").await;
    assert!(e.contains("42501"), "{e}");
    let e = refused(&db, &mut s, &view("late", "weight()")).await;
    assert!(e.contains("42501"), "{e}");
    // Nor does it to a reader, for whom the changed partitions are read anew.
    ok(&db, &mut s, "GRANT SELECT ON bosses TO ra").await;
    act_as(&mut s, Some("ra"));
    let e = refused(&db, &mut s, "SELECT c FROM bosses").await;
    assert!(e.contains("42501"), "{e}");
    // Through a superuser's function that reads a view of that role's too.
    act_as(&mut s, None);
    ok(&db, &mut s, "CREATE FUNCTION through() RETURNS bigint LANGUAGE sql AS 'SELECT max(w) FROM weights'").await;
    let e = refused(&db, &mut s, &view("late", "through()")).await;
    assert!(e.contains("42501"), "{e}");

    act_as(&mut s, Some("ra"));
    ok(&db, &mut s, &weight("SELECT 1")).await;
    assert_eq!(column(&db, &mut s, "SELECT c FROM bosses").await, ["3"]);
    act_as(&mut s, None);
    // One with no owner on record is a superuser's still.
    ok(&db, &mut s, "DELETE FROM hits WHERE n = 3").await;
    forget_owner(&db, "bosses").await;
    for name in ["mine", "bosses"] {
        ok(&db, &mut s, &format!("REFRESH MATERIALIZED VIEW {name}")).await;
    }
    assert_eq!(column(&db, &mut s, "SELECT c FROM bosses").await, ["2"]);
    act_as(&mut s, Some("ra"));
    assert_eq!(column(&db, &mut s, "SELECT c FROM mine").await, ["2"]);
}

/// Takes the owner of `relation` off the record.
#[cfg(feature = "columnar")]
async fn forget_owner(db: &Arc<Database>, relation: &str) {
    let which = format!("relation = '{relation}' AND privilege = 'OWNER'");
    crate::core::rql::privileges::delete_where(db, &which, None).await.unwrap();
}

/// The retention job leaves a partition whose rows a view has not taken,
/// while the view's owner may not read what its query does.
#[cfg(feature = "columnar")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn retention_waits_for_a_view_its_owner_may_not_fill() {
    let (db, mut s) = unguarded().await;
    act_as(&mut s, Some("ra"));
    ok(&db, &mut s, "CREATE FUNCTION weight() RETURNS bigint LANGUAGE sql AS 'SELECT 1'").await;
    ok(
        &db,
        &mut s,
        "CREATE MATERIALIZED VIEW mine WITH (refresh = 'continuous') AS SELECT time_bucket('1 day', ts) AS d, max(n * weight()) AS c FROM hits GROUP BY 1",
    )
    .await;
    ok(&db, &mut s, "CREATE OR REPLACE FUNCTION weight() RETURNS bigint LANGUAGE sql AS 'SELECT max(n) FROM secret'").await;
    act_as(&mut s, None);
    ok(&db, &mut s, "INSERT INTO hits VALUES ('2026-01-05 11:00:00+00', 2), (now(), 5)").await;
    ok(&db, &mut s, "ALTER TABLE hits SET (retention = '1 day')").await;
    super::declared_partition_statements::analytics::pass_now(&db).await;
    assert_eq!(column(&db, &mut s, "SELECT n FROM hits ORDER BY n").await, ["1", "2", "5"], "the old partition waits");
    act_as(&mut s, Some("ra"));
    ok(&db, &mut s, "CREATE OR REPLACE FUNCTION weight() RETURNS bigint LANGUAGE sql AS 'SELECT 1'").await;
    ok(&db, &mut s, "REFRESH MATERIALIZED VIEW mine").await;
    act_as(&mut s, None);
    super::declared_partition_statements::analytics::pass_now(&db).await;
    assert_eq!(column(&db, &mut s, "SELECT n FROM hits").await, ["5"], "the old partition is dropped");
    assert_eq!(column(&db, &mut s, "SELECT c FROM mine ORDER BY d").await, ["2", "5"], "all of it was taken, and nothing of the other table");
}

/// A partition the analytics job makes for a row takes its DEFAULTs and its
/// CHECKs with the rights of the table's owner, who needs none to make tables.
#[cfg(feature = "columnar")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_partition_made_for_a_row_is_declared_with_its_owners_rights() {
    let (db, mut s) = unguarded().await;
    act_as(&mut s, Some("ra"));
    for sql in [
        "CREATE FUNCTION first_v() RETURNS bigint LANGUAGE sql AS 'SELECT 1'",
        "CREATE ANALYTICS TABLE own (ts TIMESTAMPTZ NOT NULL, n BIGINT, v BIGINT DEFAULT first_v()) WITH (partition_interval = '1 month')",
        "INSERT INTO own (ts, n) VALUES ('2026-01-05', 1)",
    ] {
        ok(&db, &mut s, sql).await;
    }
    act_as(&mut s, None);
    ok(&db, &mut s, "REVOKE CREATE ON SCHEMA public FROM ra").await;
    act_as(&mut s, Some("ra"));
    ok(&db, &mut s, "INSERT INTO own (ts, n) VALUES ('2026-02-05', 2)").await;
    assert_eq!(column(&db, &mut s, "SELECT v FROM own").await, ["1", "1"]);
    // (Replacing its own function asks for CREATE too.)
    act_as(&mut s, None);
    ok(&db, &mut s, "GRANT CREATE ON SCHEMA public TO ra").await;
    act_as(&mut s, Some("ra"));
    ok(&db, &mut s, "CREATE OR REPLACE FUNCTION first_v() RETURNS bigint LANGUAGE sql AS 'SELECT max(n) FROM secret'").await;
    let e = refused(&db, &mut s, "INSERT INTO own (ts, n) VALUES ('2026-03-05', 3)").await;
    assert!(e.contains("42501"), "{e}");
    assert_eq!(column(&db, &mut s, "SELECT count(*) FROM own WHERE v = 700").await, ["0"]);
    ok(&db, &mut s, "CREATE OR REPLACE FUNCTION first_v() RETURNS bigint LANGUAGE sql AS 'SELECT 2'").await;
    ok(&db, &mut s, "INSERT INTO own (ts, n) VALUES ('2026-03-05', 3)").await;
    assert_eq!(column(&db, &mut s, "SELECT v FROM own WHERE n = 3").await, ["2"]);
}

/// In a superuser's table too, the functions its DEFAULTs call read no more
/// than their owners may, whoever writes the row.
#[cfg(feature = "columnar")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_partition_of_a_superusers_table_lends_its_functions_nothing() {
    let (db, mut s) = unguarded().await;
    let bodies = |value: &str, from: &str| {
        [
            format!("CREATE OR REPLACE FUNCTION plain_v() RETURNS bigint LANGUAGE sql AS 'SELECT {value}{from}'"),
            format!(
                "CREATE OR REPLACE FUNCTION block_v() RETURNS bigint LANGUAGE plpgsql AS $$ DECLARE x bigint; BEGIN SELECT {value} INTO x{from}; RETURN x; END $$"
            ),
        ]
    };
    act_as(&mut s, Some("ra"));
    for sql in bodies("1", "") {
        ok(&db, &mut s, &sql).await;
    }
    act_as(&mut s, None);
    for (table, call) in [("by_plain", "plain_v()"), ("by_block", "block_v()")] {
        ok(
            &db,
            &mut s,
            &format!("CREATE ANALYTICS TABLE {table} (ts TIMESTAMPTZ NOT NULL, n BIGINT, v BIGINT DEFAULT {call}) WITH (partition_interval = '1 month')"),
        )
        .await;
        ok(&db, &mut s, &format!("GRANT SELECT, INSERT ON {table} TO ra")).await;
    }
    act_as(&mut s, Some("ra"));
    for table in ["by_plain", "by_block"] {
        ok(&db, &mut s, &format!("INSERT INTO {table} (ts, n) VALUES ('2026-01-05', 1)")).await;
        assert_eq!(column(&db, &mut s, &format!("SELECT v FROM {table}")).await, ["1"], "{table}");
    }
    for sql in bodies("max(n)", " FROM secret") {
        ok(&db, &mut s, &sql).await;
    }
    for table in ["by_plain", "by_block"] {
        refused(&db, &mut s, &format!("INSERT INTO {table} (ts, n) VALUES ('2026-02-05', 2)")).await;
        assert_eq!(column(&db, &mut s, &format!("SELECT v FROM {table}")).await, ["1"], "{table}");
    }
}

/// The triggers a settling moves rows through run as their functions' owners
/// where the table is a superuser's: no one asked the job to run them.
#[cfg(feature = "columnar")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_settling_lends_a_triggers_function_nothing() {
    let (db, mut s) = unguarded().await;
    act_as(&mut s, Some("ra"));
    for sql in [
        "CREATE TABLE seen (n BIGINT)",
        "CREATE FUNCTION note_it() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN INSERT INTO seen SELECT n FROM secret; RETURN OLD; END $$",
    ] {
        ok(&db, &mut s, sql).await;
    }
    act_as(&mut s, None);
    ok(&db, &mut s, "CREATE ROLE boss SUPERUSER LOGIN PASSWORD 'pw'").await;
    s.state.principal = Principal { name: "boss".to_string(), superuser: true, authenticated: true };
    for sql in [
        "CREATE SETTLING TABLE carts (id INT PRIMARY KEY, done BOOLEAN) SETTLE WHEN (done)",
        "CREATE TRIGGER noted AFTER DELETE ON carts FOR EACH ROW EXECUTE FUNCTION note_it()",
        "INSERT INTO carts VALUES (1, true)",
    ] {
        ok(&db, &mut s, sql).await;
    }
    refused(&db, &mut s, "SETTLE TABLE carts").await;
    assert_eq!(column(&db, &mut s, "SELECT count(*) FROM seen").await, ["0"]);
    assert_eq!(column(&db, &mut s, "SELECT count(*) FROM carts").await, ["1"], "nothing was moved");
}

/// A table whose `xmin` was read is copied as one whose was not: for a role
/// its policies hold, through a view, a derived table and a join on computed
/// values; also once its rows have versions.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_table_whose_xmin_was_read_is_still_copied() {
    let (db, mut s) = guarded().await;
    for sql in [
        "CREATE VIEW shown AS SELECT * FROM docs",
        "GRANT SELECT ON shown TO ra",
        "CREATE TABLE names (id INT PRIMARY KEY, owner_name TEXT)",
        "INSERT INTO names VALUES (7, 'RA'), (8, 'RB')",
    ] {
        ok(&db, &mut s, sql).await;
    }
    for written in [false, true] {
        assert_eq!(ok(&db, &mut s, "SELECT xmin, id FROM docs").await, 3);
        if written {
            ok(&db, &mut s, "UPDATE docs SET body = body").await;
        }
        assert_eq!(column(&db, &mut s, "SELECT id FROM (SELECT * FROM docs) d ORDER BY id").await, ["1", "2", "3"]);
        let joined = "SELECT n.id FROM docs d JOIN names n ON upper(d.owner_name) = upper(n.owner_name) ORDER BY n.id";
        assert_eq!(column(&db, &mut s, joined).await, ["7", "7", "8"]);
        act_as(&mut s, Some("ra"));
        assert_eq!(column(&db, &mut s, "SELECT * FROM docs ORDER BY id").await, ["1", "3"]);
        assert_eq!(column(&db, &mut s, "SELECT sum(id) FROM docs").await, ["4"]);
        assert_eq!(column(&db, &mut s, "SELECT body FROM docs WHERE id = 3").await, ["z"]);
        assert!(ok(&db, &mut s, "SELECT id FROM shown").await > 0);
        act_as(&mut s, None);
    }
}

/// A partitioned table takes writes after a role that may only read it asked
/// for its `xmin`; also one an earlier release gave the column for it. A
/// partition has an `xmin` of its own.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_partitioned_table_whose_xmin_was_asked_for_is_still_written() {
    let (db, mut s) = guarded().await;
    for sql in [
        "CREATE TABLE parts (id INT, note TEXT, PRIMARY KEY (id)) PARTITION BY RANGE (id)",
        "CREATE TABLE parts_a PARTITION OF parts FOR VALUES FROM (0) TO (50)",
        "CREATE TABLE parts_b PARTITION OF parts FOR VALUES FROM (50) TO (100)",
        "INSERT INTO parts VALUES (1, 'a'), (51, 'b')",
        "GRANT SELECT ON parts TO ra",
    ] {
        ok(&db, &mut s, sql).await;
    }
    let versioned = |name: &str| db.schema_view(name).unwrap().schema().fields.iter().any(|f| f.name == "__row_version");
    for given in [false, true] {
        if given {
            // As earlier releases did.
            let ddl = "ALTER TABLE parts ADD COLUMN __row_version bigint NOT NULL DEFAULT 0";
            let purpose = crate::core::rql::lexer_s1::recognize_query_purpose(ddl).unwrap();
            let answer = crate::core::rql::executor::execute(purpose, db.clone()).await;
            assert_ne!(answer.first(), Some(&3), "{}", String::from_utf8_lossy(&answer[1..]));
        }
        act_as(&mut s, Some("ra"));
        // (Not answered yet: the column does not exist.)
        let _ = send(&db, &mut s, "SELECT xmin FROM parts").await;
        act_as(&mut s, None);
        assert_eq!(versioned("parts"), given);
        for sql in [
            "UPDATE parts SET note = 'n'",
            "UPDATE parts SET note = 'm' WHERE id = 1",
            "INSERT INTO parts VALUES (51, 'x') ON CONFLICT (id) DO UPDATE SET note = excluded.note",
        ] {
            ok(&db, &mut s, sql).await;
        }
        assert_eq!(column(&db, &mut s, "SELECT note FROM parts ORDER BY id").await, ["m", "x"], "{given}");
    }
    let xmin = "SELECT xmin FROM parts_a";
    let before = column(&db, &mut s, xmin).await;
    ok(&db, &mut s, "UPDATE parts_a SET note = note").await;
    assert_ne!(column(&db, &mut s, xmin).await, before);
}

/// Where a job fills a view, its statement may name the view's store as the
/// table it inserts into, and no catalogue anywhere else.
#[test]
fn a_fill_names_one_store_and_no_catalogue() {
    let store = "__rdb_rollup_1_2";
    let put = |sql: &str| without_the_store(sql, store);
    let fill = format!("INSERT INTO \"{store}\" (part) SELECT n FROM hits");
    let text = put(&fill).expect("its own insert");
    assert!(crate::core::rql::privileges::catalog_refusal(&fill).is_some());
    assert!(crate::core::rql::privileges::catalog_refusal(&text).is_none(), "{text}");
    let text = put(&format!("INSERT INTO \"{store}\" (part) SELECT part FROM \"{store}\"")).expect("its own insert");
    assert!(crate::core::rql::privileges::catalog_refusal(&text).is_some(), "{text}");
    assert!(put(&format!("SELECT part FROM \"{store}\"")).is_none());
    assert!(put("INSERT INTO __rdb_acl (id) VALUES (1)").is_none());
}
