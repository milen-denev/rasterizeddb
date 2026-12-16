//! Statements the planner answers by a shortcut, asked with it off and on:
//! the answers are the same, and the shortcut was taken.
//!
//! One test, because the switches are the process's.

use rasterizeddb_compat::TestServer;
use rasterizeddb_core::core::rql::{derived_pushdown, join_fold, key_set};
use tokio_postgres::{Client, NoTls, SimpleQueryMessage};

async fn rows(client: &Client, query: &str) -> Vec<String> {
    client
        .simple_query(query)
        .await
        .unwrap_or_else(|e| panic!("{query}: {e:?}"))
        .iter()
        .filter_map(|m| match m {
            SimpleQueryMessage::Row(row) => {
                Some((0..row.len()).map(|i| row.get(i).unwrap_or("~")).collect::<Vec<_>>().join("|"))
            }
            _ => None,
        })
        .collect()
}

async fn seeded() -> (TestServer, Client) {
    let server = TestServer::start().await.expect("start");
    let (client, connection) = tokio_postgres::connect(&server.url(), NoTls).await.expect("connect");
    tokio::spawn(connection);
    client
        .batch_execute(
            "CREATE TABLE fact (id BIGINT PRIMARY KEY, shop INT, item INT, qty INT, price NUMERIC(10,2), weight DOUBLE PRECISION, note TEXT);
             CREATE TABLE shop (id INT PRIMARY KEY, region TEXT, size INT);
             CREATE TABLE item (code INT, kind TEXT);
             INSERT INTO fact SELECT g, CASE WHEN g % 11 = 0 THEN NULL ELSE g % 17 END, g % 7, CASE WHEN g % 13 = 0 THEN NULL ELSE g % 50 END,
                 (g % 1000) / 4.0, g / 8.0, 'n' || (g % 5) FROM generate_series(1, 6000) g;
             INSERT INTO shop SELECT g, CASE WHEN g % 5 = 0 THEN NULL ELSE 'r' || (g % 3) END, g * 10 FROM generate_series(0, 12) g;
             INSERT INTO shop VALUES (90, 'r1', 5), (91, 'alone', 6), (92, NULL, 7);
             CREATE TABLE big (id INT PRIMARY KEY, n INT, m INT);
             INSERT INTO big SELECT g, CASE WHEN g % 101 = 100 THEN NULL ELSE g % 50 END, g % 9 FROM generate_series(0, 2499) g;
             CREATE TABLE keyed (id INT PRIMARY KEY, k BIGINT, near INT, m INT, note TEXT);
             INSERT INTO keyed SELECT g, CASE WHEN g % 500 = 7 THEN NULL ELSE g * 1000003::bigint * (CASE WHEN g % 2 = 0 THEN 1 ELSE -1 END) END,
                 CASE WHEN g % 300 = 1 THEN NULL ELSE g * 2 END, g % 9, 'n' || (g % 4) FROM generate_series(0, 2999) g;
             INSERT INTO item SELECT g % 5, 'k' || (g % 2) FROM generate_series(0, 8) g;",
        )
        .await
        .expect("seed");
    (server, client)
}

/// Each statement, and whether its fact is grouped before it is joined.
const JOINS: &[(&str, bool)] = &[
    ("SELECT s.region, sum(f.qty), count(*), count(f.qty) FROM fact f JOIN shop s ON s.id = f.shop GROUP BY s.region ORDER BY 1", true),
    ("SELECT s.region, avg(f.price), min(f.price), max(f.weight) FROM shop s JOIN fact f ON s.id = f.shop GROUP BY s.region ORDER BY 1", true),
    ("SELECT s.size, sum(f.price * f.qty), sum(f.qty) FILTER (WHERE f.item > 3) FROM fact f JOIN shop s ON s.id = f.shop GROUP BY s.size ORDER BY 1", true),
    ("SELECT s.region, sum(CASE WHEN f.item = 2 THEN f.qty ELSE 0 END) FROM fact f JOIN shop s ON s.id = f.shop GROUP BY s.region HAVING count(*) > 900 ORDER BY 1", true),
    // Rows with no partner, and a NULL key, kept.
    ("SELECT s.region, count(*), sum(f.qty) FROM fact f LEFT JOIN shop s ON s.id = f.shop GROUP BY s.region ORDER BY 1", true),
    // Keys that repeat in the small relation: a row counts once for each.
    ("SELECT i.kind, count(*), sum(f.price) FROM fact f JOIN item i ON i.code = f.item GROUP BY i.kind ORDER BY 1", true),
    ("SELECT f.item, s.region, sum(f.qty) FROM fact f JOIN shop s ON s.id = f.shop GROUP BY f.item, s.region ORDER BY 1, 2", true),
    ("SELECT s.region, i.kind, count(*), sum(f.qty) FROM fact f JOIN shop s ON s.id = f.shop JOIN item i ON i.code = f.item GROUP BY s.region, i.kind ORDER BY 1, 2", true),
    ("SELECT s.region, sum(f.qty) FROM fact f JOIN shop s ON s.id = f.shop WHERE f.weight > 100 AND s.size < 90 GROUP BY s.region ORDER BY 1", true),
    ("SELECT count(*), sum(f.qty) FROM fact f JOIN shop s ON s.id = f.shop", true),
    ("SELECT count(*), sum(f.qty) FROM fact f JOIN shop s ON s.id = f.shop WHERE s.size > 5000", false),
    ("SELECT stddev(f.qty), var_pop(f.qty) FROM fact f JOIN shop s ON s.id = f.shop", true),
    // Grouped by a column of the fact that holds NULLs.
    ("SELECT f.qty, count(*), sum(f.item) FROM fact f JOIN shop s ON s.id = f.shop GROUP BY f.qty ORDER BY 1", true),
    ("SELECT f.qty, s.region, count(*), min(f.price) FROM fact f LEFT JOIN shop s ON s.id = f.shop GROUP BY f.qty, s.region ORDER BY 1, 2", true),
    // Not folded ahead: what it reads tells the fact's rows apart.
    ("SELECT s.region, count(DISTINCT f.qty) FROM fact f JOIN shop s ON s.id = f.shop GROUP BY s.region ORDER BY 1", true),
    ("SELECT s.region, sum(f.qty * s.size) FROM fact f JOIN shop s ON s.id = f.shop GROUP BY s.region ORDER BY 1", false),
    ("SELECT f.note, count(*) FROM fact f JOIN shop s ON s.id = f.shop AND f.qty < s.size GROUP BY f.note ORDER BY 1", false),
    ("SELECT s.region, count(f.id) FROM shop s LEFT JOIN fact f ON s.id = f.shop GROUP BY s.region ORDER BY 1", false),
    ("SELECT s.region, count(*) FROM fact f RIGHT JOIN shop s ON s.id = f.shop GROUP BY s.region ORDER BY 1", false),
    ("SELECT s.region, count(*), sum(f.qty) FROM fact f FULL JOIN shop s ON s.id = f.shop GROUP BY s.region ORDER BY 1", false),
];

/// Each statement reads only the first rows of a ranking.
const RANKINGS: &[&str] = &[
    "SELECT * FROM (SELECT id, shop, row_number() OVER (PARTITION BY shop ORDER BY qty DESC, id) AS rn FROM fact) x WHERE rn <= 3 ORDER BY shop, rn",
    "SELECT * FROM (SELECT id, shop, qty, rank() OVER (PARTITION BY shop ORDER BY qty) AS r FROM fact) x WHERE x.r < 3 ORDER BY shop, r, id",
    "SELECT * FROM (SELECT id, item, dense_rank() OVER (PARTITION BY item ORDER BY qty DESC NULLS LAST) AS r FROM fact) x WHERE x.r <= 2 ORDER BY item, r, id",
    "SELECT * FROM (SELECT 'c' AS c, id, count(*) OVER (PARTITION BY shop) AS n, row_number() OVER (PARTITION BY shop ORDER BY id) AS rn, price FROM fact) x WHERE rn = 1 ORDER BY id",
    "SELECT * FROM (SELECT id, row_number() OVER (ORDER BY weight DESC) AS rn FROM fact WHERE qty > 10) x WHERE rn <= 5 ORDER BY rn",
    "SELECT * FROM (SELECT id, row_number() OVER (ORDER BY weight DESC) AS rn FROM fact) x WHERE rn < 1",
    "SELECT s.id, x.id, x.rn FROM shop s LEFT JOIN (SELECT id, shop, row_number() OVER (PARTITION BY shop ORDER BY id DESC) AS rn FROM fact) x ON x.shop = s.id AND x.rn = 1 ORDER BY s.id",
    "SELECT s.id, x.id, x.rn FROM shop s LEFT JOIN (SELECT id, shop, row_number() OVER (PARTITION BY shop ORDER BY id DESC) AS rn FROM fact) x ON x.shop = s.id WHERE x.rn <= 2 ORDER BY s.id, x.rn",
    "WITH r AS (SELECT id, shop, row_number() OVER (PARTITION BY shop ORDER BY price DESC, id) AS rn FROM fact) SELECT id, shop FROM r WHERE rn = 1 ORDER BY shop, id",
    "WITH r AS (SELECT id, shop, row_number() OVER (PARTITION BY shop ORDER BY price DESC, id) AS rn FROM fact) SELECT r.id, s.region FROM shop s JOIN r ON r.shop = s.id AND r.rn <= 2 ORDER BY r.id",
    "SELECT * FROM (SELECT s.region, f.id, row_number() OVER (PARTITION BY s.region ORDER BY f.weight DESC) AS rn FROM fact f JOIN shop s ON s.id = f.shop) x WHERE rn <= 2 ORDER BY region, rn",
    // Not cut, or the rows past the limit would be missed.
    "SELECT * FROM (SELECT id, row_number() OVER (ORDER BY id) AS rn FROM fact LIMIT 10) x WHERE rn <= 20 ORDER BY id",
    "SELECT count(*) FROM (SELECT id, row_number() OVER (ORDER BY id) AS rn FROM fact) x WHERE rn <= 20 OR id > 5990",
    "WITH r AS (SELECT id, row_number() OVER (ORDER BY id) AS rn FROM fact) SELECT (SELECT count(*) FROM r), id FROM r WHERE rn <= 2 ORDER BY id",
];

/// A list of 2 000 values and more, and whether it is kept as a set. `k`
/// is spread over the type and `near` is not; each has NULLs.
const LISTS: &[(&str, bool)] = &[
    ("SELECT count(*) FROM keyed WHERE k IN (SELECT k FROM keyed WHERE m < 8)", true),
    ("SELECT count(*) FROM keyed WHERE k NOT IN (SELECT k FROM keyed WHERE m < 8)", true),
    ("SELECT count(*), sum(id) FROM keyed WHERE k NOT IN (SELECT k FROM keyed WHERE m < 8 AND k IS NOT NULL)", true),
    ("SELECT count(*), sum(id) FROM keyed WHERE near IN (SELECT id FROM big)", true),
    ("SELECT count(*), sum(id) FROM keyed WHERE near NOT IN (SELECT id FROM big)", true),
    ("SELECT count(*), min(near) FROM keyed x WHERE NOT EXISTS (SELECT 1 FROM big b WHERE b.id = x.near)", true),
    ("SELECT count(*), max(k) FROM keyed x WHERE EXISTS (SELECT 1 FROM keyed b WHERE b.k = x.k AND b.m > 0)", true),
    ("SELECT id, k, note FROM keyed WHERE k IN (SELECT k FROM keyed WHERE m < 8) AND note = 'n2' AND id < 300 ORDER BY id", true),
    ("SELECT id FROM keyed WHERE (near IN (SELECT id FROM big) OR id % 1000 = 3) AND id > 1200 ORDER BY id LIMIT 700", true),
    ("SELECT count(*) FROM keyed WHERE NOT (near IN (SELECT id FROM big))", true),
    ("SELECT count(*) FROM keyed WHERE NOT (k IN (SELECT k FROM keyed WHERE m < 8) AND m = 3)", true),
    ("SELECT count(*) FROM keyed WHERE (near IN (SELECT id FROM big)) IS NOT TRUE", true),
    ("SELECT count(*) FROM keyed WHERE (k NOT IN (SELECT k FROM keyed WHERE m < 8)) IS NULL", true),
    ("SELECT note, count(*) FROM keyed WHERE m NOT IN (SELECT near FROM keyed WHERE near IS NOT NULL) GROUP BY note ORDER BY note", true),
    ("SELECT count(*) FROM keyed WHERE near IN (SELECT id FROM big) AND k IN (SELECT k FROM keyed)", true),
    ("SELECT count(*) FROM keyed WHERE near + 2 IN (SELECT id FROM big)", false),
    ("SELECT count(*) FROM keyed a JOIN shop s ON s.id = a.m WHERE a.near IN (SELECT id FROM big)", false),
    ("SELECT count(*) FROM keyed WHERE near IN (SELECT n FROM big)", true),
    ("SELECT count(*) FROM keyed WHERE near IN (SELECT id FROM big) UNION ALL SELECT 1 ORDER BY 1", false),
];

/// A statement answered by a shortcut that has no switch, and one that asks
/// the same another way.
const SAME: &[(&str, &str)] = &[
    ("SELECT count(*) FROM big WHERE EXISTS (SELECT 1 FROM big b WHERE b.n = big.id AND b.m > 3)",
     "SELECT count(*) FROM big WHERE id >= 0 AND id < 50 AND id IS NOT NULL"),
    // A NULL in the list: NOT IN is never true.
    ("SELECT count(*) FROM big WHERE id NOT IN (SELECT n FROM big)", "SELECT 0"),
    ("SELECT count(*) FROM big WHERE id NOT IN (SELECT n FROM big WHERE n IS NOT NULL)", "SELECT count(*) FROM big WHERE id >= 50"),
    ("SELECT count(*) FROM big WHERE NOT EXISTS (SELECT 1 FROM big b WHERE b.n = big.id)", "SELECT count(*) FROM big WHERE id >= 50"),
    ("SELECT count(*) FROM big x WHERE x.id IN (SELECT DISTINCT y.n FROM big AS y WHERE y.m = 1) AND x.id NOT IN (SELECT z.m FROM big z WHERE z.m < 4)",
     "SELECT count(*) FROM (SELECT DISTINCT n FROM big WHERE m = 1 AND n >= 4) q"),
    ("SELECT count(*) FROM (SELECT id, count(*) FROM big GROUP BY id) q", "SELECT count(*) FROM big"),
    ("SELECT count(*) AS n FROM (SELECT n, sum(m) FROM big GROUP BY n HAVING count(*) > 1) AS q", "SELECT 51"),
    ("SELECT count(*) FROM (SELECT DISTINCT n, m FROM big WHERE id < 10 ORDER BY 1 LIMIT 4) q", "SELECT 4"),
    ("SELECT count(*) FROM (SELECT * FROM (SELECT id FROM big WHERE id < 9 LIMIT 7) a) q", "SELECT 7"),
    ("SELECT count(*) FROM (SELECT id FROM big WHERE id < 0 GROUP BY id) q", "SELECT 0"),
    // Each side of a page of groups.
    ("SELECT id, count(*) FROM big GROUP BY id ORDER BY count(*) DESC, id LIMIT 3", "SELECT id, 1 FROM big WHERE id < 3 ORDER BY id"),
    ("SELECT id, max(m) FROM big GROUP BY id ORDER BY max(m) DESC, id DESC LIMIT 4 OFFSET 2", "SELECT id, m FROM big WHERE m = 8 ORDER BY id DESC LIMIT 4 OFFSET 2"),
    ("SELECT n, count(*) FROM big GROUP BY n ORDER BY n DESC LIMIT 2", "SELECT n, count(*) FROM big WHERE n IS NULL OR n = 49 GROUP BY n ORDER BY n DESC"),
    ("SELECT n FROM big GROUP BY n ORDER BY n LIMIT 0", "SELECT n FROM big WHERE id < 0"),
    ("SELECT n, count(*) FROM big GROUP BY n ORDER BY n LIMIT 500", "SELECT n, count(*) FROM big GROUP BY n ORDER BY n"),
];

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_shortcut_answers_what_the_long_way_does() {
    let (_server, client) = seeded().await;
    let mut wrong = Vec::new();
    // Written out, as it is with the sets off, a list of the real 20 000 keys
    // takes a debug build a minute.
    key_set::set_least(2000);

    for (query, folded) in JOINS {
        join_fold::set(false, 0);
        let plain = rows(&client, query).await;
        join_fold::set(true, 1000);
        let before = join_fold::folds();
        let quick = rows(&client, query).await;
        if plain != quick {
            wrong.push(format!("{query}\n   off {plain:?}\n    on {quick:?}"));
        }
        if (join_fold::folds() > before) != *folded {
            wrong.push(format!("{query}\n   grouped before the join: {}", !folded));
        }
    }
    for query in RANKINGS {
        derived_pushdown::set_first_rows(false);
        let plain = rows(&client, query).await;
        derived_pushdown::set_first_rows(true);
        let quick = rows(&client, query).await;
        if plain != quick {
            wrong.push(format!("{query}\n   off {plain:?}\n    on {quick:?}"));
        }
    }
    for (query, held) in LISTS {
        key_set::set_enabled(false);
        let plain = rows(&client, query).await;
        key_set::set_enabled(true);
        let before = key_set::built();
        let quick = rows(&client, query).await;
        if plain != quick {
            wrong.push(format!("{query}\n   off {plain:?}\n    on {quick:?}"));
        }
        if (key_set::built() > before) != *held {
            wrong.push(format!("{query}\n   kept as a set: {}", !held));
        }
    }
    // In a block, its own uncommitted rows are in the list and the table;
    // prepared once, each run has its own list.
    let list = "SELECT count(*) FROM keyed WHERE near NOT IN (SELECT id FROM big)";
    let prepared = client.prepare(list).await.expect("prepare");
    let count = |row: tokio_postgres::Row| row.get::<_, i64>(0);
    let before = count(client.query_one(&prepared, &[]).await.expect("asked"));
    client.batch_execute("BEGIN; INSERT INTO big SELECT g, 0, 0 FROM generate_series(2500, 3499) g").await.expect("insert");
    let inside = count(client.query_one(&prepared, &[]).await.expect("asked in the block"));
    client.batch_execute("ROLLBACK").await.expect("rollback");
    let after = count(client.query_one(&prepared, &[]).await.expect("asked after"));
    if inside >= before || after != before {
        wrong.push(format!("{list}: {before}, {inside} with 1000 more keys, {after} once they are gone"));
    }
    for (query, plainly) in SAME {
        let (quick, plain) = (rows(&client, query).await, rows(&client, plainly).await);
        if plain != quick {
            wrong.push(format!("{query}\n   got {quick:?}\n  want {plain:?}"));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}
