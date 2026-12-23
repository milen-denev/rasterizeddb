//! A session's temporary table outlives the statement and the transaction
//! that wrote it, so it is not read as its last writer: rows of a rolled-back
//! block stay gone, and a write that reads its own table sees it as it was
//! before the statement. The answers are PostgreSQL 18's.

use rasterizeddb_compat::TestServer;
use tokio_postgres::SimpleQueryMessage;

#[tokio::test(flavor = "multi_thread")]
async fn a_temporary_table_is_not_read_as_its_last_writer() {
    let server = TestServer::start().await.expect("server");
    let (c, conn) = tokio_postgres::connect(&server.url(), tokio_postgres::NoTls).await.expect("connect");
    tokio::spawn(conn);
    let steps: &[(&str, &str)] = &[
        ("CREATE TEMP TABLE t (i int, v int); INSERT INTO t VALUES (1, 10), (2, 20);", ""),
        ("BEGIN; INSERT INTO t VALUES (3, 30); ROLLBACK;", ""),
        ("SELECT i, v FROM t ORDER BY i;", "1|10 2|20"),
        ("BEGIN; UPDATE t SET v = 0; DELETE FROM t WHERE i = 1; ROLLBACK;", ""),
        ("SELECT i, v FROM t ORDER BY i;", "1|10 2|20"),
        ("BEGIN; INSERT INTO t VALUES (4, 40); SAVEPOINT s; INSERT INTO t VALUES (5, 50); ROLLBACK TO s;", ""),
        ("SELECT i, v FROM t ORDER BY i;", "1|10 2|20 4|40"),
        ("COMMIT;", ""),
        ("INSERT INTO t SELECT i + 10, v FROM t;", ""),
        ("SELECT count(*), sum(v) FROM t;", "6|140"),
        ("UPDATE t SET v = (SELECT sum(o.v) FROM t o);", ""),
        ("SELECT min(v), max(v) FROM t;", "140|140"),
    ];
    let mut wrong = Vec::new();
    for (sql, expected) in steps {
        let got = c.simple_query(sql).await.map(|m| {
            m.into_iter()
                .filter_map(|m| match m {
                    SimpleQueryMessage::Row(r) => {
                        Some((0..r.len()).map(|i| r.get(i).unwrap_or("").to_string()).collect::<Vec<_>>().join("|"))
                    }
                    _ => None,
                })
                .collect::<Vec<_>>()
                .join(" ")
        });
        if got.as_deref().ok() != Some(*expected) {
            wrong.push(format!("{sql}\n  expected {expected}\n  got      {got:?}"));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}
