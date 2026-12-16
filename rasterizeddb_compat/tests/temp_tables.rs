//! `CREATE TEMP TABLE`, as PostgreSQL 17 answers it: a table only its
//! session sees, shadowing a permanent one of its name, gone with the session.
//! It was refused ("syntax error or unsupported query"); the MySQL and SQL
//! Server front ends emulated it with real tables.

use rasterizeddb_compat::TestServer;
use sqlx::{Executor, Row};
use tokio_postgres::SimpleQueryMessage;

async fn rows(c: &tokio_postgres::Client, sql: &str) -> Vec<String> {
    c.simple_query(sql)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"))
        .into_iter()
        .filter_map(|m| match m {
            SimpleQueryMessage::Row(r) => {
                Some((0..r.len()).map(|i| r.get(i).unwrap_or("NULL").to_string()).collect::<Vec<_>>().join("|"))
            }
            _ => None,
        })
        .collect()
}

async fn code(c: &tokio_postgres::Client, sql: &str) -> String {
    let e = c.simple_query(sql).await.expect_err(sql);
    e.code().map(|s| s.code().to_string()).unwrap_or_else(|| panic!("{sql}: {e}"))
}

async fn client(server: &TestServer) -> tokio_postgres::Client {
    let (c, conn) = tokio_postgres::connect(&server.url(), tokio_postgres::NoTls).await.expect("connect");
    tokio::spawn(conn);
    c
}

#[tokio::test(flavor = "multi_thread")]
async fn a_temp_table_is_its_sessions_alone() {
    let server = TestServer::start().await.expect("server");
    let c = client(&server).await;
    let other = client(&server).await;
    c.batch_execute(
        "CREATE TABLE tt (a INT); INSERT INTO tt VALUES (1); \
         CREATE TEMP TABLE tt (a INT, b TEXT); INSERT INTO tt VALUES (5, 'temp')",
    )
    .await
    .expect("setup");
    for (sql, expected) in [
        ("SELECT * FROM tt", &["5|temp"][..]),
        ("SELECT * FROM public.tt", &["1"]),
        ("SELECT * FROM pg_temp.tt", &["5|temp"]),
        ("SELECT t.b FROM tt t", &["temp"]),
    ] {
        assert_eq!(rows(&c, sql).await, expected, "{sql}");
    }
    // Another session sees the permanent table only.
    assert_eq!(rows(&other, "SELECT * FROM tt").await, ["1"]);
    other.batch_execute("CREATE TEMP TABLE tt (q TEXT); INSERT INTO tt VALUES ('mine')").await.expect("other temp");
    assert_eq!(rows(&other, "SELECT * FROM tt").await, ["mine"]);
    assert_eq!(rows(&c, "SELECT * FROM tt").await, ["5|temp"]);

    c.batch_execute("UPDATE tt SET b = 'changed' WHERE a = 5; CREATE TEMP TABLE agg AS SELECT a * 10 AS ten FROM public.tt")
        .await
        .expect("update and ctas");
    assert_eq!(rows(&c, "SELECT b FROM tt").await, ["changed"]);
    assert_eq!(rows(&c, "SELECT ten FROM agg").await, ["10"]);
    assert_eq!(code(&c, "CREATE TEMP TABLE tt (z INT)").await, "42P07");
    c.batch_execute("CREATE TEMP TABLE IF NOT EXISTS tt (z INT)").await.expect("if not exists");
    assert_eq!(code(&c, "CREATE TEMP TABLE public.x (z INT)").await, "42P16");

    // ON COMMIT DELETE ROWS and ON COMMIT DROP.
    c.batch_execute("CREATE TEMP TABLE odr (x INT) ON COMMIT DELETE ROWS").await.expect("odr");
    assert_eq!(rows(&c, "BEGIN; INSERT INTO odr VALUES (1); SELECT count(*) FROM odr").await, ["1"]);
    c.batch_execute("COMMIT").await.expect("commit");
    assert_eq!(rows(&c, "SELECT count(*) FROM odr").await, ["0"]);
    c.batch_execute("BEGIN; CREATE TEMP TABLE od (x INT) ON COMMIT DROP; INSERT INTO od VALUES (1); COMMIT")
        .await
        .expect("on commit drop");
    assert_eq!(code(&c, "SELECT * FROM od").await, "42P01");
    // A rolled-back create leaves nothing.
    c.batch_execute("BEGIN; CREATE TEMP TABLE rb (x INT); ROLLBACK").await.expect("rollback");
    assert_eq!(code(&c, "SELECT * FROM rb").await, "42P01");
    // Dropping the temporary table uncovers the permanent one.
    c.batch_execute("DROP TABLE tt").await.expect("drop temp");
    assert_eq!(rows(&c, "SELECT * FROM tt").await, ["1"]);
    // DISCARD TEMP drops the rest.
    c.batch_execute("DISCARD TEMP").await.expect("discard");
    assert_eq!(code(&c, "SELECT * FROM agg").await, "42P01");

    // A prepared statement over one, through the extended protocol.
    let pool = server.connect_sqlx().await.expect("sqlx");
    let mut conn = pool.acquire().await.expect("connection");
    conn.execute("CREATE TEMP TABLE p (id INT, v TEXT)").await.expect("create");
    sqlx::query("INSERT INTO p VALUES ($1, $2)").bind(1).bind("one").execute(&mut *conn).await.expect("insert");
    let v: String = sqlx::query("SELECT v FROM p WHERE id = $1").bind(1).fetch_one(&mut *conn).await.expect("select").get(0);
    assert_eq!(v, "one");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_temp_table_goes_with_its_session() {
    let server = TestServer::start().await.expect("server");
    let watcher = client(&server).await;
    {
        let c = client(&server).await;
        c.batch_execute("CREATE TEMP TABLE gone (x INT); INSERT INTO gone VALUES (1)").await.expect("temp");
    }
    // Once the session has closed, its table is gone from the engine (the
    // catalogue relations never list it, so ask the engine itself).
    let held = || server.database().table_names().into_iter().filter(|n| n.contains("tmp_") && n.ends_with("_gone")).count();
    let mut left = held();
    for _ in 0..100 {
        if left == 0 {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        left = held();
    }
    assert_eq!(left, 0);
    drop(watcher);
}

/// A block's ROLLBACK takes back the tables a statement makes for another:
/// a temporary table's, a materialized view's. Run as internal statements,
/// both survived it.
#[tokio::test(flavor = "multi_thread")]
async fn a_rolled_back_block_takes_back_internal_tables() {
    let server = TestServer::start().await.expect("server");
    let c = client(&server).await;
    c.batch_execute("CREATE TABLE base (a INT); INSERT INTO base VALUES (1)").await.expect("base");
    c.batch_execute("BEGIN; CREATE TEMP TABLE rb (x INT); CREATE MATERIALIZED VIEW mv AS SELECT a FROM base; ROLLBACK")
        .await
        .expect("rolled back");
    assert_eq!(code(&c, "SELECT * FROM rb").await, "42P01");
    assert_eq!(code(&c, "SELECT * FROM mv").await, "42P01");
    let created = server.database().table_names().into_iter().filter(|n| n == "mv" || n.ends_with("_rb")).count();
    assert_eq!(created, 0, "{:?}", server.database().table_names());
    c.batch_execute("CREATE MATERIALIZED VIEW mv AS SELECT a FROM base").await.expect("mv");
    c.batch_execute("BEGIN; DROP MATERIALIZED VIEW mv; ROLLBACK").await.expect("drop rolled back");
    assert_eq!(rows(&c, "SELECT * FROM mv").await, ["1"]);
}

/// A block drops a temporary table, as PostgreSQL does: at COMMIT it is
/// gone, after ROLLBACK it is back. The block's DROP looked the session's
/// name up as a permanent table and said 42P01.
#[tokio::test(flavor = "multi_thread")]
async fn a_block_drops_a_temp_table() {
    let server = TestServer::start().await.expect("server");
    let c = client(&server).await;
    c.batch_execute("BEGIN; CREATE TEMP TABLE bk (a INT); INSERT INTO bk VALUES (1); DROP TABLE bk; COMMIT")
        .await
        .expect("create and drop in one block");
    assert_eq!(code(&c, "SELECT * FROM bk").await, "42P01");

    c.batch_execute("CREATE TEMP TABLE kept (a INT); INSERT INTO kept VALUES (7)").await.expect("temp");
    c.batch_execute("BEGIN; DROP TABLE kept; ROLLBACK").await.expect("drop then roll back");
    assert_eq!(rows(&c, "SELECT * FROM kept").await, ["7"]);
    c.batch_execute("BEGIN; DROP TABLE kept; COMMIT").await.expect("drop at commit");
    assert_eq!(code(&c, "SELECT * FROM kept").await, "42P01");
    // The name is free again.
    c.batch_execute("CREATE TEMP TABLE kept (b TEXT); INSERT INTO kept VALUES ('again')").await.expect("recreate");
    assert_eq!(rows(&c, "SELECT * FROM kept").await, ["again"]);
}

/// A statement names its temporary table as it would any other: its target
/// in `UPDATE … FROM`, `DELETE … USING`, `RETURNING`, `DO UPDATE` and
/// `MERGE` ("missing FROM-clause entry for table" until 1.2.8).
#[tokio::test(flavor = "multi_thread")]
async fn a_write_names_its_temp_table() {
    let server = TestServer::start().await.expect("server");
    let c = client(&server).await;
    c.batch_execute("CREATE TEMP TABLE zz (id INT PRIMARY KEY, d TEXT NOT NULL, seen BIGINT); CREATE TABLE src (id INT PRIMARY KEY, n BIGINT); INSERT INTO src VALUES (1, 100), (9, 900)")
        .await
        .expect("setup");
    let mut wrong = Vec::new();
    for (write, expected) in [
        ("UPDATE zz SET seen = v.s FROM unnest('{1,2}'::int[], '{5,6}'::bigint[]) AS v(id, s) WHERE zz.d = 'd1' AND zz.id = v.id", "1:5 2:6 3:0"),
        ("UPDATE zz SET seen = v.s FROM (VALUES (1, 7), (3, 8)) AS v(id, s) WHERE zz.id = v.id", "1:7 2:0 3:8"),
        ("UPDATE zz SET seen = zz.seen + 1 WHERE zz.id = 1", "1:1 2:0 3:0"),
        ("UPDATE zz x SET seen = x.seen + 1 WHERE x.id = 1", "1:1 2:0 3:0"),
        ("UPDATE zz SET seen = 4 WHERE zz.id = 1 RETURNING zz.id, zz.seen", "1:4 2:0 3:0"),
        ("UPDATE zz SET seen = 3 WHERE EXISTS (SELECT 1 FROM src WHERE src.id = zz.id)", "1:3 2:0 3:0"),
        ("DELETE FROM zz USING src WHERE zz.id = src.id", "2:0 3:0"),
        ("DELETE FROM zz USING unnest('{2,3}'::int[]) AS v(id) WHERE zz.id = v.id RETURNING zz.id", "1:0"),
        ("DELETE FROM zz WHERE zz.id = 2 RETURNING zz.*", "1:0 3:0"),
        ("INSERT INTO zz VALUES (1, 'd1', 3) ON CONFLICT (id) DO UPDATE SET seen = zz.seen + excluded.seen RETURNING zz.seen", "1:3 2:0 3:0"),
        ("INSERT INTO zz (id, d, seen) SELECT zz.id + 10, zz.d, 1 FROM zz WHERE zz.id = 1", "1:0 2:0 3:0 11:1"),
        ("MERGE INTO zz USING src ON src.id = zz.id WHEN MATCHED THEN UPDATE SET seen = zz.seen + src.n WHEN NOT MATCHED THEN INSERT (id, d, seen) VALUES (src.id, 'm', src.n)", "1:100 2:0 3:0 9:900"),
        ("MERGE INTO src USING zz ON src.id = zz.id WHEN MATCHED THEN UPDATE SET n = src.n + zz.seen", "1:0 2:0 3:0"),
        ("SELECT zz.id FROM zz WHERE zz.id = 1 FOR UPDATE OF zz", "1:0 2:0 3:0"),
        ("WITH u AS (UPDATE zz SET seen = 2 WHERE zz.id = 2 RETURNING zz.id) SELECT count(*) FROM u", "1:0 2:2 3:0"),
    ] {
        c.batch_execute("TRUNCATE zz; INSERT INTO zz VALUES (1, 'd1', 0), (2, 'd1', 0), (3, 'd1', 0)").await.expect("fill");
        if let Err(e) = c.batch_execute(write).await {
            wrong.push(format!("{write}: {}", e.as_db_error().map_or_else(|| e.to_string(), |d| d.message().to_string())));
            continue;
        }
        let got = rows(&c, "SELECT id || ':' || seen FROM zz ORDER BY id").await.join(" ");
        if got != expected {
            wrong.push(format!("{write}: {got}, not {expected}"));
        }
    }
    // And prepared, as a driver sends it.
    let n = c
        .execute(
            "UPDATE zz SET seen = v.seen FROM unnest($1::int[], $2::bigint[]) AS v(id, seen) WHERE zz.d = $3 AND zz.id = v.id",
            &[&vec![1i32, 3], &vec![11i64, 13], &"d1"],
        )
        .await;
    if !matches!(n, Ok(2)) {
        wrong.push(format!("prepared: {n:?}"));
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// A subquery among a `FROM` function's arguments is its value, with its type.
#[tokio::test(flavor = "multi_thread")]
async fn a_from_function_takes_a_subquery() {
    let server = TestServer::start().await.expect("server");
    let c = client(&server).await;
    c.batch_execute(
        "CREATE TABLE us (id INT PRIMARY KEY, u UUID, t TEXT, at TIMESTAMPTZ, n NUMERIC); \
         INSERT INTO us VALUES (1, '00000000-0000-0000-0000-000000000001', 'a''b', '2026-01-02 03:04:05+00', 1.50), \
                               (2, '00000000-0000-0000-0000-000000000002', 'c', NULL, 2)",
    )
    .await
    .expect("setup");
    let mut wrong = Vec::new();
    for (sql, expected) in [
        ("SELECT x, pg_typeof(x) FROM unnest(ARRAY[(SELECT u FROM us WHERE id = 1), '00000000-0000-0000-0000-000000000009']) AS v(x)",
            "00000000-0000-0000-0000-000000000001|uuid 00000000-0000-0000-0000-000000000009|uuid"),
        ("SELECT x, pg_typeof(x) FROM unnest(ARRAY[1, '2']) AS v(x)", "1|integer 2|integer"),
        ("SELECT x FROM unnest(ARRAY[1, 'two']) AS v(x)", "invalid input syntax for type integer: \"two\""),
        ("SELECT x FROM unnest(ARRAY[1.5, '2.25']) AS v(x) WHERE x > 2", "2.25"),
        ("SELECT x FROM unnest(ARRAY[(SELECT t FROM us WHERE id = 1), 'z']) AS v(x)", "a'b z"),
        ("SELECT x FROM unnest(ARRAY[(SELECT id FROM us WHERE id = 7), 4]) AS v(x)", "NULL 4"),
        ("SELECT us.id, x FROM us JOIN unnest(ARRAY[(SELECT u FROM us WHERE id = 2)]) AS v(x) ON us.u = v.x", "2|00000000-0000-0000-0000-000000000002"),
        ("SELECT g FROM generate_series((SELECT min(id) FROM us), (SELECT max(id) + 1 FROM us)) g", "1 2 3"),
        ("SELECT a, b FROM (VALUES ((SELECT n FROM us WHERE id = 1), 2), (3.25, 4)) v(a, b)", "1.50|2 3.25|4"),
        ("SELECT x FROM unnest(ARRAY(SELECT u FROM us ORDER BY id)) AS v(x)",
            "00000000-0000-0000-0000-000000000001 00000000-0000-0000-0000-000000000002"),
        ("SELECT unnest(ARRAY[(SELECT max(id) FROM us), 9])", "2 9"),
        ("SELECT extract(year FROM x) FROM unnest(ARRAY[(SELECT at FROM us WHERE id = 1)]) AS v(x)", "2026"),
        ("SELECT x FROM unnest(ARRAY[(SELECT count(*) > 1 FROM us), false]) AS v(x)", "t f"),
    ] {
        let got = match c.simple_query(sql).await {
            Ok(_) => rows(&c, sql).await.join(" "),
            Err(e) => e.as_db_error().map_or_else(|| e.to_string(), |d| d.message().to_string()),
        };
        if got != expected {
            wrong.push(format!("{sql}\n   {got}\n   {expected}"));
        }
    }
    let typed = c.prepare("SELECT x FROM unnest(ARRAY[(SELECT u FROM us WHERE id = 1), $1]) AS v(x)").await;
    match typed {
        Ok(s) if s.columns().first().is_some_and(|c| *c.type_() == tokio_postgres::types::Type::UUID) => {}
        Ok(s) => wrong.push(format!("described as {:?}", s.columns())),
        Err(e) => wrong.push(format!("prepare: {e}")),
    }
    let wrote = "UPDATE us SET t = 'w' FROM unnest(ARRAY[(SELECT u FROM us WHERE id = 2)]) AS v(x) WHERE us.u = v.x";
    c.batch_execute(wrote).await.unwrap_or_else(|e| wrong.push(format!("{wrote}: {e}")));
    let got = rows(&c, "SELECT id FROM us WHERE t = 'w'").await.join(" ");
    if got != "2" {
        wrong.push(format!("the write changed {got:?}"));
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// A unique index with no name is made, under the name PostgreSQL gives it.
/// Until 1.2.8 it was answered `CREATE INDEX` and enforced nothing.
#[tokio::test(flavor = "multi_thread")]
async fn an_unnamed_unique_index_is_made() {
    let server = TestServer::start().await.expect("server");
    let c = client(&server).await;
    c.batch_execute("CREATE TABLE ui (a INT, b TEXT, c INT); INSERT INTO ui VALUES (1, 'x', 1), (2, 'y', 1)").await.expect("setup");
    c.batch_execute("CREATE UNIQUE INDEX ON ui (a)").await.expect("plain");
    c.batch_execute("CREATE UNIQUE INDEX CONCURRENTLY ON public.ui USING btree (a, b DESC)").await.expect("two columns");
    c.batch_execute("CREATE UNIQUE INDEX ON ui (lower(b))").await.expect("expression");
    assert_eq!(code(&c, "CREATE UNIQUE INDEX ON ui (c)").await, "23505");
    assert_eq!(
        rows(&c, "SELECT indexname FROM pg_indexes WHERE tablename = 'ui' ORDER BY 1").await,
        ["ui_a_b_idx", "ui_a_idx", "ui_lower_idx"]
    );
    assert_eq!(code(&c, "INSERT INTO ui VALUES (1, 'z', 2)").await, "23505");
    assert_eq!(code(&c, "INSERT INTO ui VALUES (3, 'X', 2)").await, "23505");
    assert_eq!(code(&c, "CREATE UNIQUE INDEX IF NOT EXISTS ON ui (b)").await, "42601");
    c.batch_execute("DROP INDEX ui_a_idx; INSERT INTO ui VALUES (1, 'q', 2)").await.expect("dropped");
}
