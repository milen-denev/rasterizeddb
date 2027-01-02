//! Enum values ordered by their labels wherever a statement orders them:
//! comparisons with a cast label, a parameter or another column, `ORDER BY`
//! in a subquery, a window or an aggregate, `max`, `min` and `greatest`, and
//! columns read through a derived table, a `WITH` query or a view. They were
//! compared as text outside a statement's own `WHERE` and `ORDER BY`. The
//! answers are PostgreSQL 18's.

use rasterizeddb_compat::TestServer;
use tokio_postgres::{Client, SimpleQueryMessage};

async fn client(server: &TestServer) -> Client {
    let (client, conn) = tokio_postgres::connect(&server.url(), tokio_postgres::NoTls).await.expect("connect");
    tokio::spawn(conn);
    client
}

/// The rows of `sql`, without the number each is marked with.
async fn rows(c: &Client, sql: &str) -> Result<String, String> {
    let answer = c.simple_query(sql).await.map_err(|e| format!("{e} {:?}", e.as_db_error()))?;
    let rows: Vec<String> = answer
        .into_iter()
        .filter_map(|m| match m {
            SimpleQueryMessage::Row(r) => Some((1..r.len()).map(|i| r.get(i).unwrap_or("").to_string()).collect::<Vec<_>>().join("|")),
            _ => None,
        })
        .collect();
    Ok(rows.join(" "))
}

#[tokio::test(flavor = "multi_thread")]
async fn enum_values_are_ordered_by_their_labels_everywhere() {
    let server = TestServer::start().await.expect("server");
    let c = client(&server).await;
    let mut wrong = Vec::new();
    for (sql, expected) in STATEMENTS {
        match rows(&c, sql).await {
            Ok(got) if got == *expected => {}
            got => {
                wrong.push(format!("{sql}\n  expected {expected}\n  got      {got:?}"));
                let _ = c.simple_query("ROLLBACK").await;
            }
        }
    }
    assert!(wrong.is_empty(), "{} of {} differ:\n{}", wrong.len(), STATEMENTS.len(), wrong.join("\n"));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_bound_label_is_compared_by_its_place() {
    let server = TestServer::start().await.expect("server");
    let c = client(&server).await;
    c.batch_execute(
        "CREATE TYPE size AS ENUM ('small', 'medium', 'large'); CREATE TABLE s (id int PRIMARY KEY, z size);
         INSERT INTO s VALUES (1, 'small'), (2, 'medium'), (3, 'large')",
    )
    .await
    .expect("setup");
    let ids = |rows: Vec<tokio_postgres::Row>| rows.iter().map(|r| r.get::<_, i32>(0)).collect::<Vec<_>>();
    let sql = "SELECT id FROM s WHERE z < $1::text::size ORDER BY z DESC";
    assert_eq!(ids(c.query(sql, &[&"large"]).await.expect(sql)), [2, 1]);
    let sql = "SELECT id FROM (SELECT * FROM s) x WHERE x.z BETWEEN 'small'::size AND $1::text::size ORDER BY x.z";
    assert_eq!(ids(c.query(sql, &[&"medium"]).await.expect(sql)), [1, 2]);
    let e = c.simple_query("SELECT id FROM (SELECT * FROM s) x WHERE x.z < 'tiny'").await.expect_err("no label");
    assert_eq!(e.as_db_error().map(|d| d.code().code()), Some("22P02"));
}

/// Each statement and its rows.
const STATEMENTS: &[(&str, &str)] = &[
    (
        r#"CREATE TYPE mood AS ENUM ('lo','mid','hi');"#,
        "",
    ),
    (
        r#"CREATE TABLE t (id INT PRIMARY KEY, g INT, e mood); INSERT INTO t VALUES (1,1,'lo'),(2,1,'mid'),(3,1,'hi'),(4,2,'hi'),(5,2,'lo'),(6,2,NULL);"#,
        "",
    ),
    (
        r#"CREATE TABLE c (id INT PRIMARY KEY, m INT, e2 mood); INSERT INTO c VALUES (1,1,'mid'),(2,1,'mid'),(3,1,'lo'),(4,1,'hi');"#,
        "",
    ),
    (
        r#"SELECT '01', count(*) FROM t WHERE e < 'hi'::mood;"#,
        "3",
    ),
    (
        r#"SELECT '02', count(*) FROM t WHERE 'mid'::mood <= e;"#,
        "3",
    ),
    (
        r#"SELECT '03', count(*) FROM t WHERE e BETWEEN 'lo'::mood AND 'mid'::mood;"#,
        "3",
    ),
    (
        r#"SELECT '04', count(*) FROM t WHERE e >= CAST('mid' AS mood);"#,
        "3",
    ),
    (
        r#"SELECT '05', id FROM (SELECT id FROM t ORDER BY e, id LIMIT 2) x ORDER BY 2;"#,
        "1 5",
    ),
    (
        r#"SELECT '06', id FROM t WHERE id IN (SELECT id FROM t WHERE e IS NOT NULL ORDER BY e DESC, id LIMIT 1) ORDER BY 2;"#,
        "3",
    ),
    (
        r#"WITH w AS (SELECT id, e FROM t ORDER BY e, id LIMIT 3) SELECT '07', string_agg(id::text, ',' ORDER BY id) FROM w;"#,
        "1,2,5",
    ),
    (
        r#"SELECT '08', id, row_number() OVER (ORDER BY e, id) FROM t ORDER BY 2;"#,
        "1|1 2|3 3|4 4|5 5|2 6|6",
    ),
    (
        r#"SELECT '09', id, row_number() OVER (PARTITION BY g ORDER BY e DESC NULLS LAST, id) FROM t ORDER BY 2;"#,
        "1|3 2|2 3|1 4|1 5|2 6|3",
    ),
    (
        r#"SELECT '10', string_agg(id::text, ',' ORDER BY e, id) FROM t;"#,
        "1,5,2,3,4,6",
    ),
    (
        r#"SELECT '11', array_agg(e ORDER BY e) FROM t WHERE e IS NOT NULL;"#,
        "{lo,lo,mid,hi,hi}",
    ),
    (
        r#"SELECT '12', (SELECT x.e FROM t x WHERE x.g = 1 ORDER BY x.e LIMIT 1);"#,
        "lo",
    ),
    (
        r#"SELECT '13', count(*) FROM t JOIN c ON t.id=c.id AND t.e < c.e2;"#,
        "1",
    ),
    (
        r#"SELECT '14', count(*) FROM t a JOIN c ON a.id=c.id WHERE a.e >= 'mid'::mood;"#,
        "3",
    ),
    (
        r#"SELECT '15', g, min(e), max(e) FROM t GROUP BY g HAVING max(e) > 'mid'::mood ORDER BY 2;"#,
        "1|lo|hi 2|lo|hi",
    ),
    (
        r#"SELECT '16', greatest(e, 'mid'::mood) FROM t WHERE id < 4 ORDER BY id;"#,
        "mid mid hi",
    ),
    (
        r#"SELECT '17', count(*) FROM (SELECT * FROM t) x WHERE x.e < 'hi'::mood;"#,
        "3",
    ),
    (
        r#"SELECT '18', count(*) FROM (SELECT * FROM t) x WHERE x.e < 'hi';"#,
        "3",
    ),
    (
        r#"SELECT '19', id FROM (SELECT * FROM t) x ORDER BY x.e, id;"#,
        "1 5 2 3 4 6",
    ),
    (
        r#"WITH w AS (SELECT * FROM t) SELECT '20', id FROM w ORDER BY e, id;"#,
        "1 5 2 3 4 6",
    ),
    (
        r#"CREATE VIEW vt AS SELECT id, e FROM t;"#,
        "",
    ),
    (
        r#"SELECT '21', id FROM vt ORDER BY e, id;"#,
        "1 5 2 3 4 6",
    ),
    (
        r#"SELECT '22', count(*) FROM vt WHERE e < 'hi';"#,
        "3",
    ),
    (
        r#"SELECT '23', count(*) FILTER (WHERE e < 'hi'::mood) FROM t;"#,
        "3",
    ),
    (
        r#"SELECT '24', CASE WHEN e < 'hi'::mood THEN 'y' ELSE 'n' END FROM t ORDER BY id;"#,
        "y y n n y n",
    ),
    (
        r#"SELECT '25', first_value(id) OVER (ORDER BY e DESC NULLS LAST, id) FROM t WHERE id = 1 OR id = 3;"#,
        "3 3",
    ),
    (
        r#"SELECT DISTINCT ON (g) '26', g, id FROM t ORDER BY g, e DESC NULLS LAST, id;"#,
        "1|3 2|4",
    ),
    (
        r#"SELECT '27', x.e FROM (SELECT e FROM t WHERE id<3 UNION ALL SELECT e FROM t WHERE id=3) x ORDER BY x.e;"#,
        "lo mid hi",
    ),
    (
        r#"BEGIN; UPDATE t SET g=9 WHERE e > 'lo'::mood; SELECT '28', count(*) FROM t WHERE g=9; ROLLBACK;"#,
        "3",
    ),
    (
        r#"BEGIN; DELETE FROM t WHERE e < 'hi'::mood; SELECT '29', count(*) FROM t; ROLLBACK;"#,
        "3",
    ),
    (
        r#"BEGIN; DELETE FROM t WHERE id = (SELECT id FROM t ORDER BY e LIMIT 1); SELECT '30', string_agg(id::text,',' ORDER BY id) FROM t WHERE id IN (1,3); ROLLBACK;"#,
        "3",
    ),
    (
        r#"PREPARE p(mood) AS SELECT '31', count(*) FROM t WHERE e < $1; EXECUTE p('hi');"#,
        "3",
    ),
    (
        r#"PREPARE p2 AS SELECT '32', count(*) FROM t WHERE e < $1::mood; EXECUTE p2('hi');"#,
        "3",
    ),
    (
        r#"SELECT '33', count(*) FROM t a, t b WHERE a.e < b.e;"#,
        "8",
    ),
    (
        r#"SELECT '34', id FROM t WHERE e = ANY(ARRAY['lo','mid']::mood[]) ORDER BY 2;"#,
        "1 2 5",
    ),
    (
        r#"SELECT '35', 'lo'::mood < 'hi'::mood, 'mid'::mood > 'hi'::mood;"#,
        "t|f",
    ),
    (
        r#"CREATE INDEX ix ON t (e);"#,
        "",
    ),
    (
        r#"SELECT '36', count(*) FROM t WHERE e < 'hi'::mood;"#,
        "3",
    ),
    (
        r#"SELECT '40', max(e) FILTER (WHERE id <> 3 AND id <> 4), min(e) FROM t;"#,
        "mid|lo",
    ),
    (
        r#"SELECT '41', percentile_disc(0.5) WITHIN GROUP (ORDER BY e) FROM t;"#,
        "mid",
    ),
    (
        r#"SELECT '42', id, max(e) OVER (PARTITION BY g) AS top FROM t ORDER BY top, id;"#,
        "1|hi 2|hi 3|hi 4|hi 5|hi 6|hi",
    ),
    (
        r#"SELECT DISTINCT '43', e FROM t ORDER BY e DESC NULLS LAST;"#,
        "hi mid lo ",
    ),
    (
        r#"SELECT '44', e FROM t UNION SELECT '44', e2 FROM c ORDER BY 2 DESC NULLS LAST LIMIT 2;"#,
        "hi mid",
    ),
    (
        r#"SELECT '45', g, max(e) AS top FROM t GROUP BY g ORDER BY top DESC, g;"#,
        "1|hi 2|hi",
    ),
    (
        r#"SELECT '46', g FROM t GROUP BY g ORDER BY min(e), g;"#,
        "1 2",
    ),
    (
        r#"SELECT '47', rank() OVER w, id FROM t WINDOW w AS (ORDER BY e) ORDER BY 3;"#,
        "1|1 3|2 4|3 4|4 1|5 6|6",
    ),
    (
        r#"SELECT '48', id FROM t WHERE e >= ALL (SELECT e2 FROM c) ORDER BY id;"#,
        "3 4",
    ),
    (
        r#"SELECT '49', id FROM t WHERE e > (SELECT min(e2) FROM c) ORDER BY id;"#,
        "2 3 4",
    ),
    (
        r#"SELECT '50', id FROM t x WHERE EXISTS (SELECT 1 FROM c WHERE c.id = x.id AND c.e2 > x.e) ORDER BY id;"#,
        "1",
    ),
    (
        r#"SELECT '51', id, coalesce(e, 'lo') AS z FROM t ORDER BY z, id;"#,
        "1|lo 5|lo 6|lo 2|mid 3|hi 4|hi",
    ),
    (
        r#"SELECT '52', least(e, 'mid'), greatest('lo', e) FROM t WHERE id = 3;"#,
        "mid|hi",
    ),
    (
        r#"WITH RECURSIVE r(n, m) AS (SELECT id, e FROM t WHERE id = 1 UNION ALL SELECT n + 1, 'mid'::mood FROM r WHERE m < 'mid') SELECT '53', n, m FROM r ORDER BY m DESC;"#,
        "2|mid 1|lo",
    ),
    (
        r#"CREATE VIEW top AS SELECT g, max(e) AS best FROM t GROUP BY g;"#,
        "",
    ),
    (
        r#"SELECT '54', g, best FROM top WHERE best > 'mid' ORDER BY best, g;"#,
        "1|hi 2|hi",
    ),
    (
        r#"CREATE VIEW low AS SELECT id, e FROM t WHERE e < 'hi' ORDER BY e DESC, id LIMIT 2;"#,
        "",
    ),
    (
        r#"SELECT '55', id, e FROM low ORDER BY id;"#,
        "1|lo 2|mid",
    ),
    (
        r#"CREATE VIEW over_low AS SELECT * FROM low;"#,
        "",
    ),
    (
        r#"SELECT '56', max(e), min(e) FROM over_low;"#,
        "mid|lo",
    ),
    (
        r#"CREATE MATERIALIZED VIEW kept AS SELECT id, e FROM t WHERE e > 'lo';"#,
        "",
    ),
    (
        r#"SELECT '57', id FROM kept ORDER BY e DESC, id;"#,
        "3 4 2",
    ),
    (
        r#"BEGIN; UPDATE t SET g = 7 FROM c WHERE c.id = t.id AND t.e < c.e2; SELECT '58', id FROM t WHERE g = 7 ORDER BY id; ROLLBACK;"#,
        "1",
    ),
    (
        r#"BEGIN; WITH d AS (DELETE FROM t WHERE e > 'mid' RETURNING id, e) SELECT '59', count(*), min(e) FROM d; ROLLBACK;"#,
        "2|hi",
    ),
    (
        r#"BEGIN; MERGE INTO t USING c ON t.id = c.id WHEN MATCHED AND t.e < c.e2 THEN UPDATE SET e = greatest(t.e, c.e2); SELECT '60', id, e FROM t WHERE id < 5 ORDER BY id; ROLLBACK;"#,
        "1|mid 2|mid 3|hi 4|hi",
    ),
    (
        r#"BEGIN; INSERT INTO t VALUES (1, 1, 'hi') ON CONFLICT (id) DO UPDATE SET e = excluded.e WHERE excluded.e > t.e; SELECT '61', e FROM t WHERE id = 1; ROLLBACK;"#,
        "hi",
    ),
    (
        r#"SELECT '62', x.id FROM (SELECT * FROM t JOIN c USING (id)) x WHERE x.e < x.e2 ORDER BY x.e2 DESC, x.id;"#,
        "1",
    ),
    (
        r#"CREATE TABLE best AS SELECT g, max(e) AS m FROM t GROUP BY g; SELECT '63', g, m::text FROM best ORDER BY g;"#,
        "1|hi 2|hi",
    ),
    (
        r#"ALTER TYPE mood ADD VALUE 'top' AFTER 'hi';"#,
        "",
    ),
    (
        r#"UPDATE t SET e = 'top' WHERE id = 6;"#,
        "",
    ),
    (
        r#"SELECT '64', g, best FROM top ORDER BY best DESC;"#,
        "2|top 1|hi",
    ),
    (
        r#"SELECT '65', id FROM t ORDER BY e DESC, id LIMIT 2;"#,
        "6 3",
    ),
];
