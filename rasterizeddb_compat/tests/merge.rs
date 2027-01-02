//! `MERGE`, as PostgreSQL 17 answers it (its `WHEN NOT MATCHED BY SOURCE`
//! and `merge_action()` included). It was "syntax error or unsupported
//! query"; the expected answers are PostgreSQL 17's (`.claude/reviews/pgdiff`).

use rasterizeddb_compat::TestServer;
use sqlx::Row;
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

#[tokio::test(flavor = "multi_thread")]
async fn merge_answers_as_postgresql_does() {
    let server = TestServer::start().await.expect("server");
    let (c, conn) = tokio_postgres::connect(&server.url(), tokio_postgres::NoTls).await.expect("connect");
    tokio::spawn(conn);
    c.batch_execute(
        "CREATE TABLE stock (id INT PRIMARY KEY, qty INT, note TEXT); \
         INSERT INTO stock VALUES (1, 10, NULL), (2, 20, NULL), (3, 30, NULL); \
         CREATE TABLE incoming (id INT, qty INT); INSERT INTO incoming VALUES (1, 5), (2, 0), (4, 7)",
    )
    .await
    .expect("setup");
    let merged = c
        .simple_query(
            "MERGE INTO stock t USING incoming s ON t.id = s.id \
             WHEN MATCHED AND s.qty = 0 THEN DELETE \
             WHEN MATCHED THEN UPDATE SET qty = t.qty + s.qty, note = 'added' \
             WHEN NOT MATCHED THEN INSERT (id, qty, note) VALUES (s.id, s.qty, 'new')",
        )
        .await
        .expect("merge");
    let tag = merged.iter().find_map(|m| match m {
        SimpleQueryMessage::CommandComplete(n) => Some(*n),
        _ => None,
    });
    assert_eq!(tag, Some(3), "MERGE 3");
    assert_eq!(rows(&c, "SELECT * FROM stock ORDER BY id").await, ["1|15|added", "3|30|NULL", "4|7|new"]);

    let mut returned = rows(
        &c,
        "MERGE INTO stock AS t USING (VALUES (1, 100), (9, 9)) AS s(id, qty) ON t.id = s.id \
         WHEN MATCHED THEN UPDATE SET qty = s.qty \
         WHEN NOT MATCHED BY TARGET THEN INSERT VALUES (s.id, s.qty, 'v') \
         WHEN NOT MATCHED BY SOURCE THEN UPDATE SET note = 'stale' \
         RETURNING merge_action(), t.id, t.qty, t.note",
    )
    .await;
    returned.sort();
    assert_eq!(returned, ["INSERT|9|9|v", "UPDATE|1|100|added", "UPDATE|3|30|stale", "UPDATE|4|7|stale"]);
    assert_eq!(rows(&c, "SELECT * FROM stock ORDER BY id").await, ["1|100|added", "3|30|stale", "4|7|stale", "9|9|v"]);

    // Unqualified, by table name, and a subquery source.
    c.batch_execute("MERGE INTO stock USING incoming ON stock.id = incoming.id WHEN MATCHED THEN UPDATE SET qty = incoming.qty")
        .await
        .expect("by name");
    assert_eq!(rows(&c, "SELECT qty FROM stock WHERE id = 1").await, ["5"]);
    c.batch_execute(
        "MERGE INTO stock t USING (SELECT id, qty FROM incoming WHERE id = 4) s ON t.id = s.id \
         WHEN MATCHED THEN DO NOTHING WHEN NOT MATCHED THEN DO NOTHING",
    )
    .await
    .expect("do nothing");

    for (sql, expected) in [
        ("MERGE INTO stock t USING (VALUES (1), (1)) AS s(id) ON t.id = s.id WHEN MATCHED THEN UPDATE SET qty = 0", "21000"),
        ("MERGE INTO stock t USING incoming s ON t.id = s.id WHEN NOT MATCHED THEN DELETE", "42601"),
        ("MERGE INTO nosuch t USING incoming s ON t.id = s.id WHEN MATCHED THEN DELETE", "42P01"),
        ("MERGE INTO stock t USING incoming s ON id = s.id WHEN MATCHED THEN DELETE", "42702"),
        ("MERGE INTO stock t USING incoming s ON t.id = s.id WHEN MATCHED THEN UPDATE SET nosuch = 1", "42703"),
    ] {
        assert_eq!(code(&c, sql).await, expected, "{sql}");
    }
    // One action fails: the whole MERGE is taken back.
    assert_eq!(
        code(
            &c,
            "MERGE INTO stock t USING (VALUES (1, 1), (50, NULL)) AS s(id, qty) ON t.id = s.id \
             WHEN MATCHED THEN UPDATE SET qty = 999 WHEN NOT MATCHED THEN INSERT (id, qty) VALUES (CAST(NULL AS integer), 1)",
        )
        .await,
        "23502"
    );
    assert_eq!(rows(&c, "SELECT qty FROM stock WHERE id = 1").await, ["5"]);

    // The extended protocol, with RETURNING in the client's formats.
    let pool = server.connect_sqlx().await.expect("sqlx");
    let row = sqlx::query(
        "MERGE INTO stock t USING (VALUES ($1::int, $2::int)) AS s(id, qty) ON t.id = s.id \
         WHEN MATCHED THEN UPDATE SET qty = s.qty RETURNING t.id, t.qty",
    )
    .bind(3)
    .bind(33)
    .fetch_one(&pool)
    .await
    .expect("bound merge");
    assert_eq!((row.get::<i32, _>(0), row.get::<i32, _>(1)), (3, 33));
}

/// A column in a subquery without its table's name was taken for the row's,
/// though the subquery's own table has one of the name: the condition held of
/// every row, and the `DELETE` took them all without an error. It is refused;
/// named, it is read.
#[tokio::test(flavor = "multi_thread")]
async fn a_bare_column_in_a_subquery_of_merge_is_the_subquerys() {
    let server = TestServer::start().await.expect("server should start");
    let pool = server.connect_sqlx().await.expect("sqlx");
    for sql in [
        "CREATE TABLE goods (id INT PRIMARY KEY, v INT)",
        "INSERT INTO goods VALUES (1, 0), (2, 0), (3, 0), (4, 0)",
        "CREATE TABLE came (sid INT PRIMARY KEY, w INT)",
        "INSERT INTO came VALUES (1, 1), (2, 2), (3, 3), (4, 4)",
        "CREATE TABLE held (id INT PRIMARY KEY, v INT, w INT)",
        "INSERT INTO held VALUES (1, 5, 1), (2, 0, 2), (4, 0, 9)",
    ] {
        sqlx::raw_sql(sql).execute(&pool).await.expect(sql);
    }
    let left = "SELECT string_agg(id::text || ':' || v::text, ',' ORDER BY id) FROM goods";
    let start = "MERGE INTO goods a USING came s ON a.id = s.sid WHEN MATCHED";
    for (rest, expected) in [
        // As PostgreSQL 18 answers.
        ("AND EXISTS (SELECT 1 FROM held h WHERE h.id = a.id AND h.v = a.v) THEN DELETE", Some("1:0,3:0")),
        ("AND (a.v = 0 AND (a.id > 3)) AND s.w IN (SELECT h.id FROM held h) THEN DELETE", Some("1:0,2:0,3:0")),
        ("AND id > 2 AND w < 4 THEN UPDATE SET v = (v + 1) * 2", Some("1:0,2:0,3:2,4:0")),
        // The target's names, the source's, and in an action: `held` has them.
        ("AND EXISTS (SELECT 1 FROM held WHERE id = a.id AND v = a.v) THEN DELETE", Some("1:0,3:0")),
        ("AND (EXISTS ((SELECT 1 FROM held WHERE held.id = a.id AND w = s.w))) THEN DELETE", Some("3:0,4:0")),
        ("THEN UPDATE SET v = (SELECT max(v) FROM held WHERE held.id = a.id)", Some("1:5,2:0,4:0")),
        // What a query in brackets gives is not known here: refused, not
        // taken for the row's.
        ("AND EXISTS (SELECT 1 FROM (SELECT id, v FROM held) h WHERE id = a.id AND v = a.v) THEN DELETE", None),
    ] {
        let sql = format!("{start} {rest}");
        let mut tx = pool.begin().await.expect("begin");
        let done = sqlx::raw_sql(sqlx::AssertSqlSafe(sql.as_str())).execute(&mut *tx).await;
        match expected {
            Some(expected) => {
                done.expect(&sql);
                let now: String = sqlx::query(left).fetch_one(&mut *tx).await.expect("left").get(0);
                assert_eq!(now, expected, "{sql}");
            }
            None => {
                let e = done.expect_err(&sql);
                assert_eq!(e.as_database_error().and_then(|e| e.code()).as_deref(), Some("0A000"), "{sql}: {e}");
            }
        }
        tx.rollback().await.expect("rollback");
    }
}
