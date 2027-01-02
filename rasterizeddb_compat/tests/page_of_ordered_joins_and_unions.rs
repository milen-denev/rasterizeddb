//! The first rows of an ordered join or set operation: a page keeps only the
//! rows that can be on it, and is the slice the whole order has there. The
//! expected rows are PostgreSQL 18's.

use rasterizeddb_compat::TestServer;
use tokio_postgres::{Client, NoTls, SimpleQueryMessage};

async fn seeded() -> (TestServer, Client) {
    let server = TestServer::start().await.expect("server");
    let (client, connection) = tokio_postgres::connect(&server.url(), NoTls).await.expect("connect");
    tokio::spawn(connection);
    client
        .batch_execute(
            "CREATE TABLE pa (id INT PRIMARY KEY, k INT, g INT, t TEXT);
             CREATE TABLE pb (g INT PRIMARY KEY, name TEXT);
             INSERT INTO pa SELECT i, CASE WHEN i % 10 = 0 THEN NULL ELSE i * 37 % 101 END, i % 7, 'v' || (i * 31 % 503)
                 FROM generate_series(1, 6000) i;
             INSERT INTO pb SELECT i, 'g' || i FROM generate_series(0, 4) i;",
        )
        .await
        .expect("seed");
    (server, client)
}

async fn rows(client: &Client, sql: &str) -> Vec<String> {
    let messages = client.simple_query(sql).await.unwrap_or_else(|e| panic!("{sql}: {e:?}"));
    messages
        .iter()
        .filter_map(|m| match m {
            SimpleQueryMessage::Row(r) => {
                Some((0..r.len()).map(|i| r.get(i).unwrap_or("")).collect::<Vec<_>>().join("|"))
            }
            _ => None,
        })
        .collect()
}

#[tokio::test(flavor = "multi_thread")]
async fn a_page_has_the_rows_postgres_gives() {
    let (_server, client) = seeded().await;
    let cases: &[(&str, &[&str])] = &[
        (
            "SELECT a.id, b.name FROM pa a JOIN pb b ON b.g = a.g ORDER BY a.k, a.id LIMIT 4",
            &["101|g3", "303|g2", "505|g1", "606|g4"],
        ),
        (
            "SELECT a.id, b.name FROM pa a JOIN pb b ON b.g = a.g ORDER BY a.k DESC, a.id DESC LIMIT 3 OFFSET 2",
            &["5960|g3", "5950|g0", "5940|g4"],
        ),
        (
            "SELECT a.id, b.name FROM pa a LEFT JOIN pb b ON b.g = a.g ORDER BY b.name DESC NULLS LAST, a.k NULLS FIRST, a.id LIMIT 4",
            &["60|g4", "130|g4", "200|g4", "270|g4"],
        ),
        (
            "SELECT a.id, b.name FROM pa a LEFT JOIN pb b ON b.g = a.g ORDER BY b.name NULLS FIRST, a.id LIMIT 3 OFFSET 1000",
            &["3505|", "3506|", "3512|"],
        ),
        (
            "SELECT a.id, a.k + 1 FROM pa a JOIN pb b ON b.g = a.g ORDER BY a.k * -1 DESC NULLS LAST, a.id LIMIT 3 OFFSET 10",
            &["1717|1", "1919|1", "2121|1"],
        ),
        (
            "SELECT DISTINCT a.k, b.name FROM pa a JOIN pb b ON b.g = a.g ORDER BY a.k DESC NULLS LAST, b.name LIMIT 3 OFFSET 4",
            &["100|g4", "99|g0", "99|g1"],
        ),
        (
            "SELECT a.id, count(*) OVER () FROM pa a JOIN pb b ON b.g = a.g ORDER BY a.t, a.id LIMIT 2",
            &["1509|4286", "2012|4286"],
        ),
        (
            "SELECT id, k FROM pa UNION ALL SELECT id + 10000, k FROM pa ORDER BY k, id LIMIT 4 OFFSET 118",
            &["1182|1", "1283|1", "1384|1", "1485|1"],
        ),
        (
            "SELECT k, t FROM pa UNION SELECT k + 1, t FROM pa ORDER BY k DESC NULLS LAST, t LIMIT 4",
            &["101|v103", "101|v110", "101|v121", "101|v132"],
        ),
        (
            "SELECT t, id FROM pa UNION ALL SELECT t, -id FROM pa ORDER BY t DESC, id LIMIT 4 OFFSET 20",
            &["v99|4157", "v99|4660", "v99|5163", "v99|5666"],
        ),
        (
            "SELECT id, k::numeric / 4 AS q FROM pa UNION ALL SELECT id, k FROM pa ORDER BY q DESC NULLS LAST, id LIMIT 3",
            &["131|100", "232|100", "333|100"],
        ),
        (
            "SELECT a.id FROM pa a JOIN pb b ON b.g = a.g ORDER BY a.k NULLS FIRST, a.id DESC LIMIT 0",
            &[],
        ),
    ];
    for (sql, expected) in cases {
        assert_eq!(rows(&client, sql).await, *expected, "{sql}");
    }
    // A key that cannot be computed fails the statement, though its row would
    // not be on the page.
    let sql = "SELECT a.id FROM pa a JOIN pb b ON b.g = a.g ORDER BY 1 / (a.id - 4), a.id LIMIT 1";
    let e = client.simple_query(sql).await.expect_err("division by zero");
    assert_eq!(e.code().map(|s| s.code()), Some("22012"), "{e}");
}

/// Ties stay in the order the whole result has them in.
#[tokio::test(flavor = "multi_thread")]
async fn a_page_is_a_slice_of_the_whole_order() {
    let (_server, client) = seeded().await;
    for ordered in [
        "SELECT a.id, a.k, b.name FROM pa a JOIN pb b ON b.g = a.g ORDER BY a.k",
        "SELECT a.id, a.k, b.name FROM pa a LEFT JOIN pb b ON b.g = a.g ORDER BY b.name DESC",
        "SELECT a.id, a.k + 1 AS n, upper(b.name) FROM pa a JOIN pb b ON b.g = a.g ORDER BY a.k + 1 DESC NULLS LAST",
        "SELECT DISTINCT a.g, a.k FROM pa a JOIN pb b ON b.g = a.g ORDER BY a.k",
        "SELECT id, k FROM pa UNION ALL SELECT -id, k FROM pa ORDER BY k NULLS FIRST",
        "SELECT id, t FROM pa UNION SELECT id + 3000, t FROM pa ORDER BY t DESC",
        "SELECT id, k::bigint AS k FROM pa UNION ALL SELECT id, g FROM pa ORDER BY k",
        "SELECT id, ARRAY[k] AS a FROM pa UNION ALL SELECT id, ARRAY[g] FROM pa ORDER BY a",
        "SELECT id, k FROM pa EXCEPT SELECT id, k FROM pa WHERE id < 100 ORDER BY k",
    ] {
        let whole = rows(&client, ordered).await;
        for (limit, offset) in [(1usize, 0usize), (7, 40), (500, 2900), (2500, 10), (20, 1_000_000)] {
            let page = rows(&client, &format!("{ordered} LIMIT {limit} OFFSET {offset}")).await;
            let from = offset.min(whole.len());
            let to = (from + limit).min(whole.len());
            assert!(page == whole[from..to], "{ordered} LIMIT {limit} OFFSET {offset}: {:?}", &page[..page.len().min(5)]);
        }
    }
}
