//! Grouping sets wherever a query may stand, and binary values in the
//! functions that read bytes. Every expected answer is PostgreSQL's.

use rasterizeddb_compat::TestServer;
use tokio_postgres::{Client, NoTls};

async fn connect(url: &str) -> Client {
    let (c, conn) = tokio_postgres::connect(url, NoTls).await.expect("connect");
    tokio::spawn(conn);
    c
}

async fn rows(c: &Client, sql: &str) -> Vec<String> {
    c.simple_query(sql)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e:?}"))
        .iter()
        .filter_map(|m| match m {
            tokio_postgres::SimpleQueryMessage::Row(r) => {
                Some((0..r.len()).map(|i| r.get(i).unwrap_or("-")).collect::<Vec<_>>().join("|"))
            }
            _ => None,
        })
        .collect()
}

#[tokio::test(flavor = "multi_thread")]
async fn grouping_sets_answer_wherever_a_query_stands() {
    let server = TestServer::start().await.expect("server");
    let c = connect(&server.url()).await;
    c.batch_execute("CREATE TABLE t (a INT, b TEXT, v INT); INSERT INTO t VALUES (1,'x',10),(1,'y',20),(2,'x',30)").await.expect("table");
    let whole = ["1|30", "2|30", "-|60"];
    for sql in [
        "SELECT a, sum(v) FROM t GROUP BY ROLLUP(a) ORDER BY a",
        "SELECT * FROM (SELECT a, sum(v) AS s FROM t GROUP BY ROLLUP(a)) q ORDER BY a",
        "WITH q AS (SELECT a, sum(v) AS s FROM t GROUP BY ROLLUP(a)) SELECT * FROM q ORDER BY a",
    ] {
        assert_eq!(rows(&c, sql).await, whole, "{sql}");
    }
    c.batch_execute(
        "CREATE VIEW w AS SELECT a, sum(v) AS s FROM t GROUP BY CUBE(a); CREATE TABLE made AS SELECT a, sum(v) AS s FROM t GROUP BY ROLLUP(a); \
         CREATE TABLE filled (a INT, s BIGINT); INSERT INTO filled SELECT a, sum(v) FROM t GROUP BY ROLLUP(a)",
    )
    .await
    .expect("a view, a table from a query, an insert");
    for from in ["w", "made", "filled"] {
        assert_eq!(rows(&c, &format!("SELECT a, s FROM {from} ORDER BY a")).await, whole, "{from}");
    }
    assert_eq!(rows(&c, "SELECT count(*) FROM (SELECT a, b, sum(v) FROM t GROUP BY GROUPING SETS ((a, b), (b), ())) q").await, ["6"]);
    assert_eq!(rows(&c, "SELECT a FROM t GROUP BY ROLLUP(a) UNION ALL SELECT 5 ORDER BY 1").await, ["1", "2", "5", "-"]);
    assert_eq!(rows(&c, "SELECT a FROM t WHERE v > (SELECT min(s) FROM (SELECT sum(v) AS s FROM t GROUP BY ROLLUP(a)) q) - 1 ORDER BY 1").await, ["2"]);
    // Described as it answers.
    let bound = c.query("SELECT s FROM (SELECT a, sum(v) AS s FROM t WHERE v > $1 GROUP BY ROLLUP(a)) q ORDER BY s", &[&15i32]).await.expect("bound");
    assert_eq!(bound.iter().map(|r| r.get::<_, i64>(0)).collect::<Vec<_>>(), [20, 30, 50]);
}

#[tokio::test(flavor = "multi_thread")]
async fn binary_values_are_read_as_bytes() {
    let server = TestServer::start().await.expect("server");
    let c = connect(&server.url()).await;
    for (sql, want) in [
        (r"SELECT position('\x02'::bytea in '\x010203'::bytea)", "2"),
        (r"SELECT strpos('abcb', 'b')", "2"),
        (r"SELECT trim(both '\x00'::bytea from '\x000100'::bytea)", r"\x01"),
        (r"SELECT ltrim('\x000100'::bytea, '\x00'::bytea)", r"\x0100"),
        (r"SELECT rtrim('\x0000'::bytea, '\x00'::bytea)", r"\x"),
        (r"SELECT encode('\x00615cff'::bytea, 'escape')", r"\000a\\\377"),
        (r"SELECT decode('\000a\\\377', 'escape')", r"\x00615cff"),
        ("SELECT length(encode(decode(repeat('00', 100), 'hex'), 'base64'))", "137"),
        ("SELECT length(encode(decode(repeat('00', 57), 'hex'), 'base64'))", "77"),
        ("SELECT octet_length(decode(encode(decode(repeat('00', 100), 'hex'), 'base64'), 'base64'))", "100"),
    ] {
        assert_eq!(rows(&c, sql).await, [want], "{sql}");
    }
    let value: Vec<u8> = vec![0, 1, 2, 250];
    for (sql, want) in [
        ("SELECT length($1::bytea)", 4),
        ("SELECT octet_length($1::bytea)", 4),
        ("SELECT length($1::bytea || $1::bytea)", 8),
        ("SELECT length(coalesce($1::bytea, '')) WHERE $1::bytea IS NOT NULL", 4),
    ] {
        assert_eq!(c.query_one(sql, &[&value]).await.unwrap_or_else(|e| panic!("{sql}: {e:?}")).get::<_, i32>(0), want, "{sql}");
    }
    let digest = c.query_one("SELECT sha256($1), encode($1::bytea, 'hex')", &[&value]).await.expect("digest");
    assert_eq!(digest.get::<_, Vec<u8>>(0).len(), 32);
    assert_eq!(digest.get::<_, String>(1), "000102fa");
    // A stored value is written and compared as before.
    c.batch_execute("CREATE TABLE b (k INT PRIMARY KEY, v BYTEA)").await.expect("table");
    c.execute("INSERT INTO b VALUES ($1, $2::bytea)", &[&1i32, &value]).await.expect("insert");
    assert_eq!(c.query_one("SELECT k FROM b WHERE v = $1::bytea AND length(v) = length($1::bytea)", &[&value]).await.expect("found").get::<_, i32>(0), 1);
}
