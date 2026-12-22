//! A comma of a FROM list beside a `RIGHT` or `FULL JOIN`: the comma binds
//! more loosely, so `a, b RIGHT JOIN c ON …` is every row of `a` with every
//! row of `(b RIGHT JOIN c)`. It was read as `(a, b) RIGHT JOIN c`, which gave
//! an unmatched row of `c` once, without `a`. Every expectation is PostgreSQL
//! 18's (`docker run --rm postgres:18`).

use rasterizeddb_compat::TestServer;
use tokio_postgres::{Client, SimpleQueryMessage};

async fn started() -> (TestServer, Client) {
    let server = TestServer::start().await.expect("server");
    let (c, conn) = tokio_postgres::connect(&server.url(), tokio_postgres::NoTls).await.expect("connect");
    tokio::spawn(conn);
    for sql in [
        "CREATE TABLE ca (id int, x int)",
        "CREATE TABLE cb (id int, y int)",
        "CREATE TABLE cc (id int, z int)",
        "INSERT INTO ca VALUES (1,10),(2,20)",
        "INSERT INTO cb VALUES (1,100),(3,300)",
        "INSERT INTO cc VALUES (1,7),(4,8)",
    ] {
        c.simple_query(sql).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
    (server, c)
}

/// The rows, columns by `|` and rows by a space.
async fn rows(c: &Client, sql: &str) -> String {
    c.simple_query(sql)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {:?}", e.as_db_error()))
        .into_iter()
        .filter_map(|m| match m {
            SimpleQueryMessage::Row(r) => {
                Some((0..r.len()).map(|i| r.get(i).unwrap_or("-").to_string()).collect::<Vec<_>>().join("|"))
            }
            _ => None,
        })
        .collect::<Vec<_>>()
        .join(" ")
}

#[tokio::test(flavor = "multi_thread")]
async fn a_comma_binds_more_loosely_than_an_outer_join() {
    let (_server, c) = started().await;
    for (sql, want) in [
        (
            "SELECT a.id, b.id, c.id FROM ca a, cb b RIGHT JOIN cc c ON c.id = b.id ORDER BY 1 NULLS LAST,2 NULLS LAST,3 NULLS LAST",
            "1|1|1 1|-|4 2|1|1 2|-|4",
        ),
        (
            "SELECT a.id, b.id, c.id FROM ca a, cb b FULL JOIN cc c ON c.id = b.id ORDER BY 1 NULLS LAST,2 NULLS LAST,3 NULLS LAST",
            "1|1|1 1|3|- 1|-|4 2|1|1 2|3|- 2|-|4",
        ),
        (
            "SELECT a.id, b.id, c.id FROM ca a, cb b LEFT JOIN cc c ON c.id = b.id ORDER BY 1 NULLS LAST,2 NULLS LAST,3 NULLS LAST",
            "1|1|1 1|3|- 2|1|1 2|3|-",
        ),
        (
            "SELECT a.id, b.id, c.id FROM ca a, cb b JOIN cc c ON c.id = b.id ORDER BY 1 NULLS LAST,2 NULLS LAST,3 NULLS LAST",
            "1|1|1 2|1|1",
        ),
        (
            "SELECT a.id, b.id, c.id FROM ca a CROSS JOIN cb b RIGHT JOIN cc c ON c.id = b.id ORDER BY 1 NULLS LAST,2 NULLS LAST,3 NULLS LAST",
            "1|1|1 2|1|1 -|-|4",
        ),
        (
            "SELECT a.id, b.id, c.id FROM ca a, (SELECT * FROM cb) b RIGHT JOIN cc c ON c.id = b.id ORDER BY 1 NULLS LAST,2 NULLS LAST,3 NULLS LAST",
            "1|1|1 1|-|4 2|1|1 2|-|4",
        ),
        (
            "SELECT a.id, b.id, c.id FROM ca a, (SELECT * FROM cb) b FULL JOIN cc c ON c.id = b.id ORDER BY 1 NULLS LAST,2 NULLS LAST,3 NULLS LAST",
            "1|1|1 1|3|- 1|-|4 2|1|1 2|3|- 2|-|4",
        ),
        (
            "SELECT a.id, b.id, c.id FROM ca a, cb b RIGHT JOIN cc c ON c.id = b.id WHERE a.id = 1 ORDER BY 1 NULLS LAST,2 NULLS LAST,3 NULLS LAST",
            "1|1|1 1|-|4",
        ),
        (
            "SELECT a.id, b.id, c.id FROM ca a, cb b RIGHT JOIN cc c ON c.id = b.id WHERE a.id = c.id ORDER BY 1 NULLS LAST,2 NULLS LAST,3 NULLS LAST",
            "1|1|1",
        ),
        (
            "SELECT count(*) FROM ca a, cb b RIGHT JOIN cc c ON c.id = b.id",
            "4",
        ),
        (
            "SELECT count(*), sum(a.x) FROM ca a, cb b FULL JOIN cc c ON c.id = b.id",
            "6|90",
        ),
        (
            "SELECT a.id, count(*) FROM ca a, cb b RIGHT JOIN cc c ON c.id = b.id GROUP BY a.id ORDER BY 1 NULLS LAST",
            "1|2 2|2",
        ),
        (
            "SELECT a.id, b.id, c.id FROM cb b RIGHT JOIN cc c ON c.id = b.id, ca a ORDER BY 1 NULLS LAST,2 NULLS LAST,3 NULLS LAST",
            "1|1|1 1|-|4 2|1|1 2|-|4",
        ),
        (
            "SELECT a.id, b.id, c.id FROM ca a, cb b LEFT JOIN cc c ON c.id = b.id WHERE a.id = b.id ORDER BY 1 NULLS LAST,2 NULLS LAST,3 NULLS LAST",
            "1|1|1",
        ),
        (
            "SELECT a.id, b.id, c.id FROM ca a, cc c RIGHT JOIN cb b USING (id) ORDER BY 1 NULLS LAST,2 NULLS LAST,3 NULLS LAST",
            "1|1|1 1|3|- 2|1|1 2|3|-",
        ),
        (
            "SELECT a.id, b.id, c.id FROM ca a, cb b RIGHT JOIN cc c ON true AND b.id = 1 ORDER BY 1 NULLS LAST,2 NULLS LAST,3 NULLS LAST",
            "1|1|1 1|1|4 2|1|1 2|1|4",
        ),
        (
            "SELECT * FROM ca a, cb b RIGHT JOIN cc c ON c.id = b.id ORDER BY c.id, a.id",
            "1|10|1|100|1|7 2|20|1|100|1|7 1|10|-|-|4|8 2|20|-|-|4|8",
        ),
        (
            "SELECT * FROM cb b RIGHT JOIN cc c ON c.id = b.id, ca a ORDER BY c.id, a.id",
            "1|100|1|7|1|10 1|100|1|7|2|20 -|-|4|8|1|10 -|-|4|8|2|20",
        ),
        (
            "SELECT a.*, b.*, c.* FROM cb b RIGHT JOIN cc c ON c.id = b.id, ca a ORDER BY c.id, a.id",
            "1|10|1|100|1|7 2|20|1|100|1|7 1|10|-|-|4|8 2|20|-|-|4|8",
        ),
        (
            "SELECT a.*, b.*, c.* FROM cb b FULL JOIN cc c ON c.id = b.id CROSS JOIN ca a ORDER BY c.id NULLS LAST, a.id",
            "1|10|1|100|1|7 2|20|1|100|1|7 1|10|-|-|4|8 2|20|-|-|4|8 1|10|3|300|-|- 2|20|3|300|-|-",
        ),
        (
            "SELECT x.n FROM (SELECT count(*) AS n FROM ca a, cb b RIGHT JOIN cc c ON c.id = b.id) x",
            "4",
        ),
        (
            "WITH w AS (SELECT a.id ai, c.id ci FROM ca a, cb b RIGHT JOIN cc c ON c.id = b.id) SELECT * FROM w ORDER BY 1 NULLS LAST, 2",
            "1|1 1|4 2|1 2|4",
        ),
        (
            "SELECT a.id, b.id, c.id, d.id FROM cb b RIGHT JOIN cc c ON c.id = b.id, ca a RIGHT JOIN cb d ON d.id = a.id ORDER BY 1 NULLS LAST,2 NULLS LAST,3,4",
            "1|1|1|1 1|-|4|1 -|1|1|3 -|-|4|3",
        ),
        (
            "SELECT a.id, b.id, c.id FROM cb b RIGHT JOIN cc c ON c.id = b.id, (SELECT * FROM ca) a ORDER BY 1 NULLS LAST,2 NULLS LAST,3",
            "1|1|1 1|-|4 2|1|1 2|-|4",
        ),
        (
            "SELECT a.id, b.id, c.id FROM cb b RIGHT JOIN cc c ON c.id = b.id, ca a WHERE a.id = c.id ORDER BY 1",
            "1|1|1",
        ),
        (
            "SELECT a.id, b.id, c.id FROM cb b FULL JOIN cc c ON c.id = b.id, ca a WHERE a.id = b.id OR c.id = 4 ORDER BY 1, 2 NULLS LAST",
            "1|1|1 1|-|4 2|-|4",
        ),
        (
            "SELECT a.id FROM ca a WHERE EXISTS (SELECT 1 FROM ca k, cb b RIGHT JOIN cc c ON c.id = b.id WHERE c.id = 4 AND k.id = a.id) ORDER BY 1",
            "1 2",
        ),
    ] {
        assert_eq!(rows(&c, sql).await, want, "{sql}");
    }
}

/// The extended protocol describes `*` in the order the clause is written,
/// and sends its rows in that order.
#[tokio::test(flavor = "multi_thread")]
async fn a_prepared_star_is_described_as_written() {
    let (_server, c) = started().await;
    for from in ["ca a, cb b RIGHT JOIN cc c ON c.id = b.id", "ca a, (SELECT * FROM cb) b RIGHT JOIN cc c ON c.id = b.id"] {
        let s = c.prepare(&format!("SELECT * FROM {from} ORDER BY c.id, a.id")).await.expect("prepare");
        let names: Vec<&str> = s.columns().iter().map(|c| c.name()).collect();
        assert_eq!(names, ["id", "x", "id", "y", "id", "z"], "{from}");
        let got: Vec<(i32, Option<i32>, i32)> =
            c.query(&s, &[]).await.expect("rows").iter().map(|r| (r.get(1), r.get(3), r.get(5))).collect();
        assert_eq!(got, [(10, Some(100), 7), (20, Some(100), 7), (10, None, 8), (20, None, 8)], "{from}");
    }
}

/// What names a relation the join does not reach, and two items that cannot
/// both be joined first, are refused, not answered.
#[tokio::test(flavor = "multi_thread")]
async fn what_the_join_cannot_read_is_refused() {
    let (_server, c) = started().await;
    for sql in [
        "SELECT a.id, b.id, c.id FROM ca a, cb b RIGHT JOIN cc c ON c.id = b.id AND a.id = 1",
        "SELECT count(*) FROM ca a FULL JOIN cb b ON a.id = b.id, cc c FULL JOIN cb d ON c.id = d.id",
    ] {
        c.simple_query(sql).await.expect_err(sql);
    }
}
