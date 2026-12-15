//! A temporary table lives in a memory family of its own, and every reopen
//! of it must be handed that family. A new one each time reopened the table
//! as nothing: `CREATE TEMP TABLE` with a PRIMARY KEY (reopened to name its
//! index) failed whole, and an `ALTER TABLE` or `CREATE INDEX` on a
//! temporary table failed and took the table with it.

use rasterizeddb_compat::TestServer;
use tokio_postgres::{Client, NoTls, SimpleQueryMessage};

async fn rows(c: &Client, sql: &str) -> Result<Vec<String>, String> {
    match c.simple_query(sql).await {
        Ok(ms) => Ok(ms
            .iter()
            .filter_map(|m| match m {
                SimpleQueryMessage::Row(r) => Some((0..r.len()).map(|i| r.get(i).unwrap_or("NULL")).collect::<Vec<_>>().join("|")),
                _ => None,
            })
            .collect()),
        Err(e) => Err(e.code().map(|c| c.code().to_string()).unwrap_or_else(|| e.to_string())),
    }
}

async fn ok(c: &Client, sql: &str) -> Vec<String> {
    rows(c, sql).await.unwrap_or_else(|e| panic!("{sql}: {e}"))
}

#[tokio::test(flavor = "multi_thread")]
async fn a_temporary_table_survives_every_reopen() {
    let server = TestServer::start().await.expect("server");
    let (c, conn) = tokio_postgres::connect(&server.url(), NoTls).await.expect("connect");
    tokio::spawn(conn);

    // A permanent table of the name stays behind the temporary one.
    ok(&c, "CREATE TABLE a1 (k BIGINT PRIMARY KEY, n BIGINT NOT NULL, s TEXT)").await;
    ok(&c, "INSERT INTO a1 VALUES (9, 9, 'perm')").await;

    ok(&c, "CREATE TEMP TABLE a1 (k BIGINT PRIMARY KEY, n BIGINT NOT NULL, s TEXT)").await;
    ok(&c, "INSERT INTO a1 VALUES (1, 1, 'x'), (2, 2, 'y')").await;
    assert_eq!(rows(&c, "INSERT INTO a1 VALUES (1, 1, 'dup')").await, Err("23505".to_string()));
    ok(&c, "UPDATE a1 SET n = n + 1 WHERE k = 2").await;
    assert_eq!(ok(&c, "SELECT * FROM a1 ORDER BY k").await, vec!["1|1|x", "2|3|y"]);
    assert_eq!(ok(&c, "SELECT indexname FROM pg_indexes WHERE tablename = 'a1'").await, vec!["a1_pkey"]);

    ok(&c, "CREATE TEMP TABLE a2 (a INT, b INT, PRIMARY KEY (a, b))").await;
    ok(&c, "INSERT INTO a2 VALUES (1, 1), (1, 2)").await;
    assert_eq!(rows(&c, "INSERT INTO a2 VALUES (1, 2)").await, Err("23505".to_string()));
    ok(&c, "ALTER TABLE a2 ADD COLUMN c INT DEFAULT 3").await;
    assert_eq!(ok(&c, "SELECT * FROM a2 ORDER BY a, b").await, vec!["1|1|3", "1|2|3"]);
    ok(&c, "ALTER TABLE a2 DROP COLUMN c").await;
    assert_eq!(ok(&c, "SELECT * FROM a2 ORDER BY a, b").await, vec!["1|1", "1|2"]);
    assert_eq!(rows(&c, "INSERT INTO a2 VALUES (1, 2)").await, Err("23505".to_string()), "the key outlives the ALTERs");

    ok(&c, "CREATE TEMP TABLE a3 (a INT, b INT, UNIQUE (a, b))").await;
    ok(&c, "INSERT INTO a3 VALUES (1, 2), (3, 4)").await;
    ok(&c, "CREATE INDEX a3_b ON a3 (b)").await;
    assert_eq!(ok(&c, "SELECT * FROM a3 WHERE b = 4").await, vec!["3|4"]);
    assert_eq!(rows(&c, "INSERT INTO a3 VALUES (1, 2)").await, Err("23505".to_string()));

    // Dropped and made again under the name: it starts empty.
    ok(&c, "DROP TABLE a1").await;
    assert_eq!(ok(&c, "SELECT * FROM a1").await, vec!["9|9|perm"]);
    ok(&c, "CREATE TEMP TABLE a1 (k BIGINT PRIMARY KEY, n BIGINT NOT NULL, s TEXT)").await;
    assert!(ok(&c, "SELECT * FROM a1").await.is_empty());
    ok(&c, "INSERT INTO a1 VALUES (1, 1, 'again')").await;
    assert_eq!(ok(&c, "SELECT * FROM a1").await, vec!["1|1|again"]);

    // Another session sees none of it, and has its own.
    let (d, conn) = tokio_postgres::connect(&server.url(), NoTls).await.expect("connect");
    tokio::spawn(conn);
    assert_eq!(ok(&d, "SELECT * FROM a1").await, vec!["9|9|perm"]);
    ok(&d, "CREATE TEMP TABLE a2 (a INT PRIMARY KEY)").await;
    ok(&d, "INSERT INTO a2 VALUES (7)").await;
    assert_eq!(ok(&d, "SELECT * FROM a2").await, vec!["7"]);
    assert_eq!(ok(&c, "SELECT * FROM a2 ORDER BY a, b").await, vec!["1|1", "1|2"]);

    // A statement's own relations (a CTE's) still come and go.
    for i in 0..20 {
        assert_eq!(ok(&c, &format!("WITH w AS (SELECT k, n FROM a1) SELECT n + {i} FROM w")).await, vec![(1 + i).to_string()]);
    }
}
