//! Upserts of many rows, correlated subqueries, collations given in a
//! statement, cursors and conditions, each with PostgreSQL 18's answer.
//! Driven as a client drives it.

use rclite::Arc;

use super::feature_round_tests::{db, ok, q};
use super::owner_tests::{Session, session};
use crate::core::database::Database;

/// The rows of `sql`, each as its cells with commas between.
async fn cells(db: &Arc<Database>, s: &mut Session, sql: &str) -> Vec<String> {
    ok(db, s, sql)
        .await
        .iter()
        .map(|r| r.iter().map(|c| c.clone().unwrap_or_else(|| "NULL".into())).collect::<Vec<_>>().join(","))
        .collect()
}

/// The code `sql` fails with.
async fn refused(db: &Arc<Database>, s: &mut Session, sql: &str) -> String {
    match q(db, s, sql).await {
        Err(e) => e.split('\0').find_map(|f| f.strip_prefix('C')).unwrap_or("").to_string(),
        Ok(rows) => panic!("{sql}: answered {rows:?}"),
    }
}

/// The conflicting rows of one `INSERT` are written many to an `UPDATE`: the
/// rows, the refusal of a row met twice and a `WHERE` are as row by row.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_upsert_of_many_rows_writes_them_together() {
    let db = db().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE hu (id INT PRIMARY KEY, v INT, n INT DEFAULT 7, w VARCHAR(5), m NUMERIC(6,2))").await;
    ok(&db, &mut s, "INSERT INTO hu SELECT g, g, 0, 'a', 0 FROM generate_series(1, 200) g").await;
    ok(
        &db,
        &mut s,
        "INSERT INTO hu (id, v, w, m) SELECT g, g * 10, 'w' || g, g / 7.0 FROM generate_series(101, 300) g \
         ON CONFLICT (id) DO UPDATE SET v = hu.v + excluded.v, w = excluded.w, n = excluded.n, \"m\" = excluded.m",
    )
    .await;
    assert_eq!(cells(&db, &mut s, "SELECT count(*), sum(v), sum(n), sum(m), min(w), max(w) FROM hu").await, ["300,421100,1400,5728.57,a,w300"]);
    assert_eq!(
        cells(&db, &mut s, "SELECT * FROM hu WHERE id IN (100, 101, 200, 201) ORDER BY id").await,
        ["100,100,0,a,0.00", "101,1111,7,w101,14.43", "200,2200,7,w200,28.57", "201,2010,7,w201,28.71"]
    );
    let odd = "INSERT INTO hu (id, v) SELECT g, 5 FROM generate_series(1, 302) g \
               ON CONFLICT (id) DO UPDATE SET v = excluded.v, w = coalesce(excluded.w, 'none') WHERE hu.v % 2 = 0";
    ok(&db, &mut s, odd).await;
    assert_eq!(cells(&db, &mut s, "SELECT count(*), sum(v), count(*) FILTER (WHERE w = 'none') FROM hu").await, ["302,86010,200"]);
    let first = "SELECT string_agg(v::text, ' ' ORDER BY id) FROM hu WHERE id < 5";
    // The second row for 3, which the statement has written or has declined.
    let twice = |last: &str| format!("INSERT INTO hu (id, v) VALUES (1, 1), (2, 2), (3, {last}) ON CONFLICT (id) DO UPDATE SET v = excluded.v");
    assert_eq!(refused(&db, &mut s, &twice("3), (4, 4), (3, 5")).await, "21000");
    assert_eq!(cells(&db, &mut s, first).await, ["1 5 3 5"]);
    ok(&db, &mut s, &format!("{} WHERE hu.v < excluded.v", twice("3), (4, 4), (3, 5"))).await;
    assert_eq!(cells(&db, &mut s, first).await, ["1 5 5 5"]);
    assert_eq!(refused(&db, &mut s, &format!("{} WHERE hu.v < excluded.v", twice("6), (4, 4), (3, 7"))).await, "21000");
    assert_eq!(cells(&db, &mut s, first).await, ["1 5 5 5"]);
    // A key whose blanks past the column's length are not stored.
    ok(&db, &mut s, "CREATE TABLE hb (k VARCHAR(3) PRIMARY KEY, v INT)").await;
    ok(&db, &mut s, "INSERT INTO hb VALUES ('abc', 1), ('b', 2), ('c', 3)").await;
    ok(&db, &mut s, "INSERT INTO hb VALUES ('b', 7), ('abc  ', 8), ('c', 9) ON CONFLICT (k) DO UPDATE SET v = excluded.v").await;
    assert_eq!(cells(&db, &mut s, "SELECT * FROM hb ORDER BY k").await, ["abc,8", "b,7", "c,9"]);
}

/// A `MERGE` on the target's whole number key reads what its source rows
/// match many to a query and inserts many to a statement; the rows are those
/// of a condition that is asked row by row.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_merge_on_a_key_is_as_one_row_by_row() {
    let db = db().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE ms (id BIGINT, v INT)").await;
    ok(&db, &mut s, "INSERT INTO ms SELECT g, g FROM generate_series(301, 1100) g").await;
    ok(&db, &mut s, "INSERT INTO ms VALUES (NULL, -1), (NULL, -2)").await;
    let mut left = Vec::new();
    for on in ["mt.id = s.id", "(s.id = mt.id)", "mt.id + 0 = s.id"] {
        ok(&db, &mut s, "DROP TABLE IF EXISTS mt").await;
        ok(&db, &mut s, "CREATE TABLE mt (id INT PRIMARY KEY, v INT CHECK (v <> -7), d INT DEFAULT 4, n SERIAL)").await;
        ok(&db, &mut s, "INSERT INTO mt (id, v) SELECT g, 0 FROM generate_series(1, 600) g").await;
        let merge = |source: &str, new: &str| {
            format!(
                "MERGE INTO mt USING {source} ON {on} WHEN MATCHED AND s.v % 3 = 0 THEN DELETE WHEN MATCHED THEN UPDATE SET v = s.v + mt.v \
                 WHEN NOT MATCHED AND s.id IS NULL THEN DO NOTHING WHEN NOT MATCHED THEN INSERT (id, v, d) VALUES ({new}, s.v, DEFAULT)"
            )
        };
        // The bad row is met past the first statement of inserts: none stays.
        assert_eq!(refused(&db, &mut s, &merge("(SELECT id, CASE WHEN id = 1050 THEN -7 ELSE v END AS v FROM ms) s", "s.id")).await, "23514", "{on}");
        assert_eq!(cells(&db, &mut s, "SELECT count(*), sum(v) FROM mt").await, ["600,0"], "{on}");
        ok(&db, &mut s, &merge("ms s", "s.id")).await;
        // One no INT can hold matches nothing.
        ok(&db, &mut s, &merge("(VALUES (5000000000, 2), (1, 2)) s(id, v)", "2000")).await;
        assert_eq!(refused(&db, &mut s, &merge("(SELECT * FROM ms WHERE v = 700 UNION ALL SELECT 700, 1) s", "s.id")).await, "21000", "{on}");
        left.push(cells(&db, &mut s, "SELECT id, v, d FROM mt ORDER BY id").await);
        assert_eq!(cells(&db, &mut s, "SELECT count(*) = count(DISTINCT n) FROM mt").await, ["t"], "{on}");
    }
    assert_eq!(left[0].len(), 1001);
    assert_eq!(left[0], left[2]);
    assert_eq!(left[1], left[2]);
    // A function in the values, or in a default, sees the rows before its own.
    ok(&db, &mut s, "CREATE TABLE mf (id INT PRIMARY KEY, n INT)").await;
    ok(&db, &mut s, "CREATE FUNCTION mf_rows() RETURNS INT LANGUAGE plpgsql AS $$ BEGIN RETURN (SELECT count(*) FROM mf); END $$").await;
    let merge = |new: &str| format!("MERGE INTO mf USING generate_series(1, 4) s(id) ON mf.id = s.id WHEN NOT MATCHED THEN INSERT {new}");
    let numbered = ["1,0", "2,1", "3,2", "4,3"];
    ok(&db, &mut s, &merge("VALUES (s.id, mf_rows())")).await;
    assert_eq!(cells(&db, &mut s, "SELECT * FROM mf ORDER BY id").await, numbered);
    ok(&db, &mut s, "DELETE FROM mf").await;
    ok(&db, &mut s, "ALTER TABLE mf ALTER n SET DEFAULT mf_rows()").await;
    ok(&db, &mut s, &merge("(id) VALUES (s.id)")).await;
    assert_eq!(cells(&db, &mut s, "SELECT * FROM mf ORDER BY id").await, numbered);
}

/// A row of the upsert's that another transaction is changing is waited for,
/// and the rows beside it are written once, not again as new ones. One the
/// transaction's snapshot does not show is 40001.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_upsert_of_many_rows_waits_for_one_of_them() {
    let db = db().await;
    let (mut a, mut b) = (session(&db), session(&db));
    let upsert = "INSERT INTO hw SELECT g, g FROM generate_series(1, 100) g ON CONFLICT (id) DO UPDATE SET v = hw.v + excluded.v";
    for block in [false, true] {
        ok(&db, &mut a, "DROP TABLE IF EXISTS hw").await;
        ok(&db, &mut a, "CREATE TABLE hw (id INT PRIMARY KEY, v INT)").await;
        ok(&db, &mut a, "INSERT INTO hw SELECT g, g FROM generate_series(1, 80) g").await;
        if block {
            ok(&db, &mut b, "BEGIN").await;
        }
        ok(&db, &mut a, "BEGIN").await;
        ok(&db, &mut a, "UPDATE hw SET v = 1000 WHERE id = 50").await;
        tokio::join!(ok(&db, &mut b, upsert), async {
            tokio::time::sleep(std::time::Duration::from_millis(300)).await;
            ok(&db, &mut a, "COMMIT").await;
        });
        if block {
            ok(&db, &mut b, "COMMIT").await;
        }
        let all = "SELECT count(*), count(DISTINCT id), sum(v) FROM hw";
        assert_eq!(cells(&db, &mut a, all).await, ["100,100,9240"], "in a block: {block}");
    }
    for rows in ["(101, 1)", "(102, 1), (103, 1), (101, 1), (104, 1)"] {
        ok(&db, &mut a, "DELETE FROM hw WHERE id > 100").await;
        ok(&db, &mut b, "BEGIN ISOLATION LEVEL REPEATABLE READ").await;
        ok(&db, &mut b, "SELECT count(*) FROM hw").await;
        ok(&db, &mut a, "INSERT INTO hw VALUES (101, 7)").await;
        let hidden = format!("INSERT INTO hw VALUES {rows} ON CONFLICT (id) DO UPDATE SET v = excluded.v");
        assert_eq!(refused(&db, &mut b, &hidden).await, "40001", "{rows}");
        ok(&db, &mut b, "ROLLBACK").await;
    }
}

/// An autocommit `UPDATE … FROM` or `DELETE … USING` waits for a row that
/// another transaction has, one past its first batch of rows too: that batch
/// had logged the statement's outcome, and it could not be run again.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_joined_write_waits_for_a_row_past_its_first_batch() {
    let db = db().await;
    let (mut a, mut b) = (session(&db), session(&db));
    ok(&db, &mut a, "CREATE TABLE ws (id INT PRIMARY KEY)").await;
    ok(&db, &mut a, "INSERT INTO ws SELECT g FROM generate_series(1, 300) g").await;
    for held in ["SELECT * FROM wt WHERE id = 250 FOR UPDATE", "UPDATE wt SET v = 1000 WHERE id = 250"] {
        for (write, left) in [("UPDATE wt SET v = wt.v + ws.id FROM ws WHERE ws.id = wt.id", "300"), ("DELETE FROM wt USING ws WHERE ws.id = wt.id", "0")] {
            ok(&db, &mut a, "DROP TABLE IF EXISTS wt").await;
            ok(&db, &mut a, "CREATE TABLE wt (id INT PRIMARY KEY, v INT)").await;
            ok(&db, &mut a, "INSERT INTO wt SELECT g, g FROM generate_series(1, 300) g").await;
            ok(&db, &mut a, "BEGIN").await;
            ok(&db, &mut a, held).await;
            tokio::join!(ok(&db, &mut b, write), async {
                tokio::time::sleep(std::time::Duration::from_millis(300)).await;
                ok(&db, &mut a, "COMMIT").await;
            });
            assert_eq!(cells(&db, &mut a, "SELECT count(*) FROM wt").await, [left], "{held}; {write}");
            let sum = if held.starts_with("UPDATE") { 91050 } else { 90300 };
            let of = format!("SELECT count(*) FROM wt HAVING count(*) = 0 OR sum(v) = {sum}");
            assert_eq!(cells(&db, &mut a, &of).await, [left], "{held}; {write}");
        }
    }
}

/// The same where the key is of several columns, where a later row's key is
/// one an earlier row's update gave up, and where one row breaks a CHECK.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_upsert_of_many_rows_by_other_keys() {
    let db = db().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE ht (d TEXT, at TIMESTAMPTZ, n BIGINT, PRIMARY KEY (d, at))").await;
    let rows = |from: u32, to: u32| {
        format!("INSERT INTO ht SELECT 'd''' || g % 3, '2026-01-01 00:00:00+00'::timestamptz + g * interval '1 min', g FROM generate_series({from}, {to}) g")
    };
    ok(&db, &mut s, &rows(1, 90)).await;
    ok(&db, &mut s, &format!("{} ON CONFLICT (d, at) DO UPDATE SET n = ht.n + excluded.n", rows(31, 120))).await;
    assert_eq!(cells(&db, &mut s, "SELECT count(*), sum(n), max(n) FROM ht").await, ["120,10890,180"]);
    ok(&db, &mut s, "CREATE TABLE hk (id INT PRIMARY KEY, u INT UNIQUE, n INT CHECK (n < 100))").await;
    ok(&db, &mut s, "INSERT INTO hk VALUES (1, 1, 1), (2, 2, 2), (3, 3, 3)").await;
    ok(&db, &mut s, "INSERT INTO hk VALUES (1, 11, 1), (2, 1, 2), (4, 2, 4) ON CONFLICT (id) DO UPDATE SET u = excluded.u").await;
    let all = "SELECT * FROM hk ORDER BY id";
    assert_eq!(cells(&db, &mut s, all).await, ["1,11,1", "2,1,2", "3,3,3", "4,2,4"]);
    let broken = "INSERT INTO hk VALUES (1, 0, 5), (2, 0, 6), (3, 0, 700) ON CONFLICT (id) DO UPDATE SET n = excluded.n";
    assert_eq!(refused(&db, &mut s, broken).await, "23514");
    assert_eq!(cells(&db, &mut s, all).await, ["1,11,1", "2,1,2", "3,3,3", "4,2,4"]);
}

/// The tables of the collation tests: `n` is case-insensitive, `t` is not.
async fn collated(db: &Arc<Database>, s: &mut Session) {
    for sql in [
        "CREATE TABLE q1 (id INT PRIMARY KEY, n TEXT COLLATE rdb_ci, t TEXT)",
        "CREATE TABLE q2 (id INT PRIMARY KEY, n TEXT COLLATE rdb_ci, t TEXT)",
        "INSERT INTO q1 VALUES (1, 'x', 'x'), (2, 'X', 'X'), (3, 'y', 'y'), (4, NULL, NULL)",
        "INSERT INTO q2 VALUES (1, 'X', 'X'), (2, 'z', 'z')",
    ] {
        ok(db, s, sql).await;
    }
}

/// An outer column with a case-insensitive collation is compared under it in
/// a correlated subquery, whatever it is compared with.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_outer_columns_collation_holds_in_a_subquery() {
    let db = db().await;
    let mut s = session(&db);
    collated(&db, &mut s).await;
    for (sql, rows) in [
        ("SELECT id FROM q1 WHERE EXISTS (SELECT 1 FROM q2 WHERE q2.id = 1 AND q1.n = 'X') ORDER BY id", &["1", "2"][..]),
        ("SELECT id FROM q1 WHERE NOT EXISTS (SELECT 1 FROM q2 WHERE q2.id = 1 AND q1.n <> 'X') ORDER BY id", &["1", "2", "4"]),
        ("SELECT id, (SELECT count(*) FROM q2 WHERE q1.n = 'X') FROM q1 ORDER BY id", &["1,2", "2,2", "3,0", "4,0"]),
        ("SELECT id, (SELECT count(*) FROM q2 WHERE q1.n LIKE 'X%') FROM q1 ORDER BY id", &["1,2", "2,2", "3,0", "4,0"]),
        ("SELECT id, (SELECT count(*) FROM q2 WHERE q1.n IN ('X', 'q')) FROM q1 ORDER BY id", &["1,2", "2,2", "3,0", "4,0"]),
        ("SELECT id, (SELECT count(*) FROM q2 WHERE q1.n BETWEEN 'X' AND 'X') FROM q1 ORDER BY id", &["1,2", "2,2", "3,0", "4,0"]),
        ("SELECT id, (SELECT count(*) FROM q2 WHERE q1.n || 'a' = 'XA') FROM q1 ORDER BY id", &["1,2", "2,2", "3,0", "4,0"]),
        ("SELECT id, (SELECT count(*) FROM q2 WHERE upper(q1.n) = 'x') FROM q1 ORDER BY id", &["1,2", "2,2", "3,0", "4,0"]),
        ("SELECT id, (SELECT count(*) FROM q2 WHERE q2.t = q1.n) FROM q1 ORDER BY id", &["1,1", "2,1", "3,0", "4,0"]),
        ("SELECT id, (SELECT count(*) FROM q2 WHERE q2.n = q1.n) FROM q1 ORDER BY id", &["1,1", "2,1", "3,0", "4,0"]),
        (
            "SELECT id, (SELECT CASE WHEN q1.n = 'X' THEN 1 ELSE 0 END FROM q2 WHERE q2.id = 1) FROM q1 ORDER BY id",
            &["1,1", "2,1", "3,0", "4,0"],
        ),
        (
            "SELECT id, (SELECT CASE q1.n WHEN 'X' THEN 1 ELSE 0 END FROM q2 WHERE q2.id = 1) FROM q1 ORDER BY id",
            &["1,1", "2,1", "3,0", "4,0"],
        ),
        ("SELECT q1.id, l.c FROM q1, LATERAL (SELECT q2.id AS c FROM q2 WHERE q1.n = 'X') l ORDER BY 1, 2", &["1,1", "1,2", "2,1", "2,2"]),
        (
            "SELECT x.id, (SELECT count(*) FROM q2 WHERE x.n = 'X') FROM (SELECT id, n FROM q1) x ORDER BY 1",
            &["1,2", "2,2", "3,0", "4,0"],
        ),
        ("SELECT id, (SELECT count(*) FROM q2 WHERE q2.t BETWEEN q1.n AND 'zz') FROM q1 ORDER BY id", &["1,2", "2,2", "3,1", "4,0"]),
        ("SELECT id, (SELECT count(*) FROM q2 WHERE q2.t NOT BETWEEN 'A' AND q1.n) FROM q1 ORDER BY id", &["1,1", "2,1", "3,1", "4,0"]),
        ("SELECT id, (SELECT count(*) FROM q2 WHERE nullif(q1.n, 'X') IS NULL) FROM q1 ORDER BY id", &["1,2", "2,2", "3,0", "4,2"]),
        // By its bytes, as `t` is.
        ("SELECT id, (SELECT count(*) FROM q2 WHERE q1.t = 'X') FROM q1 ORDER BY id", &["1,0", "2,2", "3,0", "4,0"]),
    ] {
        assert_eq!(cells(&db, &mut s, sql).await, rows, "{sql}");
    }
}

/// A column without a collation of its own is compared under that of the
/// column beside it: in its row, over a join, and in a subquery.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_comparison_takes_the_collation_of_either_side() {
    let db = db().await;
    let mut s = session(&db);
    collated(&db, &mut s).await;
    ok(&db, &mut s, "CREATE TABLE q3 (n TEXT COLLATE rdb_ci)").await;
    ok(&db, &mut s, "INSERT INTO q3 VALUES ('X')").await;
    for (sql, rows) in [
        ("SELECT id FROM q1 WHERE n = t ORDER BY id", &["1", "2", "3"][..]),
        ("SELECT id FROM q1 WHERE n > t ORDER BY id", &[]),
        ("SELECT id FROM q1 WHERE coalesce(n, '') = t ORDER BY id", &["1", "2", "3"]),
        ("SELECT id FROM q1 WHERE t LIKE n ORDER BY id", &["1", "2", "3"]),
        ("SELECT id FROM q1 WHERE n IN (t, 'q') ORDER BY id", &["1", "2", "3"]),
        ("SELECT id FROM q1 WHERE t IN (SELECT n FROM q2) ORDER BY id", &["1", "2"]),
        ("SELECT id FROM q1 WHERE t NOT IN (SELECT n FROM q2) ORDER BY id", &["3"]),
        ("SELECT id FROM q1 WHERE t = ANY (SELECT n FROM q2) ORDER BY id", &["1", "2"]),
        ("SELECT id FROM q1 WHERE t = (SELECT n FROM q2 WHERE id = 1) ORDER BY id", &["1", "2"]),
        ("SELECT id FROM q1 WHERE EXISTS (SELECT 1 FROM q2 WHERE q2.n = q1.t) ORDER BY id", &["1", "2"]),
        ("SELECT id, t IN (SELECT n FROM q2) FROM q1 WHERE id < 4 ORDER BY id", &["1,t", "2,t", "3,f"]),
        ("SELECT q1.id, q2.id FROM q1 JOIN q2 ON q1.n = q2.t ORDER BY 1, 2", &["1,1", "2,1"]),
        ("SELECT q1.id, q2.id FROM q1 LEFT JOIN q2 ON q2.n = q1.t ORDER BY 1, 2", &["1,1", "2,1", "3,NULL", "4,NULL"]),
        // By the bytes, on either side.
        ("SELECT q1.id, q2.id FROM q1 JOIN q2 ON q1.n = q2.n COLLATE \"C\" ORDER BY 1, 2", &["2,1"]),
        ("SELECT q1.id, q2.id FROM q1 JOIN q2 ON q1.n COLLATE \"C\" = q2.n ORDER BY 1, 2", &["2,1"]),
        ("SELECT id FROM q1 WHERE n COLLATE \"C\" IN (SELECT n FROM q2) ORDER BY id", &["2"]),
        ("SELECT id FROM q1 WHERE n COLLATE \"C\" = ANY (SELECT n FROM q2) ORDER BY id", &["2"]),
        ("SELECT id FROM q1 WHERE n COLLATE \"C\" = (SELECT n FROM q2 WHERE id = 1) ORDER BY id", &["2"]),
        ("SELECT id FROM q1 WHERE t IN (SELECT * FROM q3) ORDER BY id", &["1", "2"]),
        ("SELECT id FROM q1 WHERE t IN (SELECT n AS m FROM q2 ORDER BY m LIMIT 1) ORDER BY id", &["1", "2"]),
        ("SELECT id FROM q1 WHERE t <= ALL (SELECT n FROM q2) ORDER BY id", &["1", "2"]),
        ("SELECT id FROM q1 WHERE id > 1 AND t < ANY (SELECT n FROM q2) ORDER BY id", &["2", "3"]),
        ("SELECT (SELECT n FROM q2 WHERE id = 1) IN (SELECT t FROM q1 WHERE id = 1)", &["t"]),
    ] {
        assert_eq!(cells(&db, &mut s, sql).await, rows, "{sql}");
    }
    // A value a subquery gives is set as it is.
    ok(&db, &mut s, "UPDATE q1 SET t = (SELECT n FROM q2 WHERE id = 1) WHERE id = 3").await;
    assert_eq!(cells(&db, &mut s, "SELECT t FROM q1 WHERE id = 3").await, ["X"]);
    assert_eq!(refused(&db, &mut s, "SELECT id FROM q1 WHERE n IN (SELECT n COLLATE \"C\" FROM q2)").await, "42P22");
    assert_eq!(refused(&db, &mut s, "SELECT id FROM q1 WHERE n = ANY (SELECT n COLLATE \"C\" FROM q2)").await, "42P22");
}

/// `COLLATE` of a case-insensitive collation over a column that has none.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_collation_given_in_a_statement_is_followed() {
    let db = db().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE gp (id INT, t TEXT)").await;
    ok(&db, &mut s, "INSERT INTO gp VALUES (1, 'a'), (2, 'A'), (3, 'b')").await;
    for (sql, rows) in [
        ("SELECT id FROM gp WHERE t COLLATE rdb_ci = 'a' ORDER BY id", &["1", "2"][..]),
        ("SELECT id FROM gp WHERE t = 'A' COLLATE rdb_ci ORDER BY id", &["1", "2"]),
        ("SELECT id FROM gp WHERE id = 3 OR t COLLATE rdb_ci LIKE 'A%' ORDER BY id", &["1", "2", "3"]),
        ("SELECT id FROM gp WHERE t COLLATE rdb_ci NOT IN ('A', 'q') ORDER BY id", &["3"]),
        ("SELECT id FROM gp ORDER BY t COLLATE rdb_ci DESC, id", &["3", "1", "2"]),
        ("SELECT count(*) FROM gp GROUP BY t COLLATE rdb_ci ORDER BY 1", &["1", "2"]),
        ("SELECT a.id, b.id FROM gp a JOIN gp b ON a.t = b.t COLLATE rdb_ci AND a.id < b.id ORDER BY 1, 2", &["1,2"]),
    ] {
        assert_eq!(cells(&db, &mut s, sql).await, rows, "{sql}");
    }
    ok(&db, &mut s, "UPDATE gp SET id = id + 10 WHERE t COLLATE rdb_ci = 'A'").await;
    assert_eq!(cells(&db, &mut s, "SELECT id FROM gp ORDER BY id").await, ["3", "11", "12"]);
    assert_eq!(cells(&db, &mut s, "SELECT count(*) FROM (SELECT DISTINCT t COLLATE rdb_ci FROM gp) d").await, ["2"]);
    // One over a value that is only stored or shown changes nothing.
    ok(&db, &mut s, "INSERT INTO gp VALUES (20, 'q' COLLATE rdb_ci), (21, 'r')").await;
    ok(&db, &mut s, "INSERT INTO gp (t) VALUES ('m' COLLATE rdb_ci), ('n' COLLATE rdb_ci)").await;
    ok(&db, &mut s, "UPDATE gp SET t = 'z' COLLATE rdb_ci WHERE id = 21").await;
    assert_eq!(cells(&db, &mut s, "SELECT id, t COLLATE rdb_ci FROM gp WHERE id = 21").await, ["21,z"]);
    assert_eq!(cells(&db, &mut s, "SELECT string_agg(t, '' ORDER BY t) FROM gp WHERE t > 'k'").await, ["mnqz"]);
}

/// A condition compared with one of constants.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_condition_compared_with_a_constant_one() {
    let db = db().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE cc (id INT PRIMARY KEY, v INT)").await;
    ok(&db, &mut s, "INSERT INTO cc VALUES (6, 1), (7, 2), (8, 3), (9, NULL)").await;
    for (condition, ids) in [
        ("(id + 1 IN (7, 8)) = (1 = 2)", &["8", "9"][..]),
        ("(id + 1 = 8) = (1 = 1)", &["7"]),
        ("(1 = 1) = (id = 7)", &["7"]),
        ("(id = 7) <> (1 = 1)", &["6", "8", "9"]),
        ("(v = 2) = (2 > 1 AND 1 > 2)", &["6", "8"]),
        ("NOT ((v = 2) = (1 = 2))", &["7"]),
        ("(id = 7) = (1 = 2) AND v = 1", &["6"]),
    ] {
        assert_eq!(cells(&db, &mut s, &format!("SELECT id FROM cc WHERE {condition} ORDER BY id")).await, ids, "{condition}");
    }
}

/// Patterns that are cast, computed or put in parentheses, and constants that
/// are none.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn patterns_that_are_no_plain_literal() {
    let db = db().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE pv (id INT, v VARCHAR(9))").await;
    // Of a table without rows, PostgreSQL's planner reads the pattern of a
    // condition, and nobody that of an operand.
    for operand in ["(v ~ '*') IS NULL", "(v ~ '*') = (id > 3)", "coalesce(v ~ '*', true)"] {
        assert!(cells(&db, &mut s, &format!("SELECT id FROM pv WHERE {operand}")).await.is_empty(), "{operand}");
    }
    for condition in ["v ~ '*'", "(v ~ '*') IS NOT TRUE", "NOT (v ~ '*' AND id = 1)", "v SIMILAR TO ('(')", "v SIMILAR TO '('"] {
        assert_eq!(refused(&db, &mut s, &format!("SELECT id FROM pv WHERE {condition}")).await, "2201B", "{condition}");
    }
    ok(&db, &mut s, "INSERT INTO pv VALUES (6, 'x'), (7, 'ab'), (8, 'cab'), (9, 'ab   ')").await;
    assert_eq!(refused(&db, &mut s, "SELECT id FROM pv WHERE (v ~ '*') IS NULL").await, "2201B");
    for (condition, ids) in [
        ("v ~ 'ab'::char(5)", &["7", "8", "9"][..]),
        ("v ~ 'abc'::varchar(2)", &["7", "8", "9"]),
        ("v ~ 'ab'::text::varchar(5) AND id < 8", &["7"]),
        ("v !~* 'AB'::char(5) OR id = 9", &["6", "9"]),
        ("v SIMILAR TO ('ab')", &["7"]),
        ("v SIMILAR TO ('(' || 'ab)%')", &["7", "9"]),
        ("v NOT SIMILAR TO ('ab' || '%') AND id > 6", &["8"]),
        ("v SIMILAR TO v", &["6", "7", "8", "9"]),
        ("v SIMILAR TO ('ab#%') ESCAPE '#'", &[]),
    ] {
        assert_eq!(cells(&db, &mut s, &format!("SELECT id FROM pv WHERE {condition} ORDER BY id")).await, ids, "{condition}");
    }
}

/// A PL/pgSQL call is run for the row it is asked for, and for none where a
/// key names a row that is not there.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_call_for_a_row_that_is_not_there_is_not_run() {
    let db = db().await;
    let mut s = session(&db);
    for sql in [
        "CREATE TABLE bt (id INT PRIMARY KEY, v INT)",
        "INSERT INTO bt VALUES (1, 1), (2, 2)",
        "CREATE TABLE lg (n INT)",
        "CREATE FUNCTION f(a INT) RETURNS INT LANGUAGE plpgsql AS $$ BEGIN INSERT INTO lg VALUES (a); RETURN a + 1; END $$",
        "UPDATE bt SET v = f(1) WHERE id = 9",
        "UPDATE bt AS b SET v = f(1) WHERE b.id = 1 AND b.v = 9 -- none",
        "DELETE FROM bt WHERE id = 9 AND v = f(3)",
        "INSERT INTO bt SELECT 5, f(2) FROM bt WHERE id = 9",
    ] {
        ok(&db, &mut s, sql).await;
    }
    assert!(cells(&db, &mut s, "SELECT f(5) FROM bt WHERE id = 9").await.is_empty());
    assert!(cells(&db, &mut s, "UPDATE bt SET v = f(1) WHERE id = 9 RETURNING f(2)").await.is_empty());
    assert_eq!(cells(&db, &mut s, "SELECT count(*) FROM lg").await, ["0"]);
    // Of an aggregate there is a row without one read.
    assert_eq!(cells(&db, &mut s, "SELECT count(*), f(5) FROM bt WHERE id = 9").await, ["0,6"]);
    ok(&db, &mut s, "UPDATE bt SET v = f(7) WHERE id = 1").await;
    ok(&db, &mut s, "DELETE FROM bt WHERE id = 2 AND v = f(1)").await;
    assert_eq!(cells(&db, &mut s, "SELECT n FROM lg ORDER BY n").await, ["1", "5", "7"]);
    assert_eq!(cells(&db, &mut s, "SELECT id, v FROM bt").await, ["1,8"]);
}

/// A correlated subquery that may answer otherwise each time is run for each
/// row, not once for the rows that agree in what it reads.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_volatile_subquery_is_run_for_each_row() {
    let db = db().await;
    let mut s = session(&db);
    for sql in [
        "CREATE TABLE r1 (id INT PRIMARY KEY, k INT, v DOUBLE PRECISION)",
        "CREATE TABLE r2 (k INT)",
        "INSERT INTO r1 SELECT g, g % 2 FROM generate_series(1, 20) g",
        "INSERT INTO r2 VALUES (0), (1)",
        "CREATE SEQUENCE rs",
    ] {
        ok(&db, &mut s, sql).await;
    }
    for sql in [
        "SELECT count(DISTINCT x) FROM (SELECT (SELECT random() + r2.k FROM r2 WHERE r2.k = r1.k) x FROM r1) y",
        "SELECT count(DISTINCT x) FROM (SELECT (SELECT nextval('rs') + r2.k * 1000 FROM r2 WHERE r2.k = r1.k) x FROM r1) y",
        "SELECT count(DISTINCT c) FROM r1, LATERAL (SELECT random() + r2.k AS c FROM r2 WHERE r2.k = r1.k) l",
    ] {
        assert_eq!(cells(&db, &mut s, sql).await, ["20"], "{sql}");
    }
    ok(&db, &mut s, "UPDATE r1 SET v = (SELECT random() + r2.k FROM r2 WHERE r2.k = r1.k)").await;
    assert_eq!(cells(&db, &mut s, "SELECT count(DISTINCT v) FROM r1").await, ["20"]);
}

/// `VALUES` as an operand, `ARRAY(SELECT * …)`, and a column list after the
/// alias of a `WITH` item or of a function's columns.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn queries_whose_columns_are_not_written_out() {
    let db = db().await;
    let mut s = session(&db);
    for sql in [
        "CREATE TABLE mt (id INT PRIMARY KEY, a INT, b INT)",
        "CREATE TABLE one1 (x INT)",
        "INSERT INTO mt VALUES (1, 1, 1), (2, 2, 2)",
        "INSERT INTO one1 VALUES (1), (4)",
        "MERGE INTO mt USING (VALUES (1, 5)) s(k, v) ON mt.id = s.k WHEN MATCHED THEN UPDATE SET (a, b) = (VALUES (10, 20))",
        "MERGE INTO mt USING (VALUES (1, 5)) s(k, v) ON mt.id = s.k WHEN MATCHED THEN UPDATE SET (a, b) = (VALUES (s.v, 5))",
        "MERGE INTO mt USING (VALUES (1, 5)) s(k, v) ON mt.id = s.k WHEN MATCHED THEN UPDATE SET a = (VALUES (s.v + 1))",
        "UPDATE mt SET (a, b) = (VALUES (id, 7)) WHERE id = 2",
        "UPDATE mt SET a = (VALUES (id + 3)) WHERE id = 2 AND b = (VALUES (id + 5))",
    ] {
        ok(&db, &mut s, sql).await;
    }
    assert_eq!(cells(&db, &mut s, "SELECT * FROM mt ORDER BY id").await, ["1,6,5", "2,5,7"]);
    refused(&db, &mut s, "UPDATE mt SET (a, b) = (VALUES (1, 2), (3, 4)) WHERE id = 2").await;
    for (sql, rows) in [
        ("SELECT * FROM mt ORDER BY id", &["1,6,5", "2,5,7"][..]),
        ("SELECT ARRAY(SELECT * FROM (VALUES (1), (2)) v)", &["{1,2}"]),
        ("SELECT ARRAY(SELECT * FROM one1 ORDER BY x DESC)", &["{4,1}"]),
        ("SELECT ARRAY(SELECT * FROM one1 WHERE x < mt.id) FROM mt ORDER BY id", &["{}", "{1}"]),
        ("SELECT ARRAY(SELECT o.* FROM one1 o)", &["{1,4}"]),
        ("SELECT ARRAY(VALUES (1), (2))", &["{1,2}"]),
        ("SELECT ARRAY(TABLE one1)", &["{1,4}"]),
        ("SELECT ARRAY(SELECT DISTINCT a FROM mt ORDER BY a)", &["{5,6}"]),
        ("SELECT ARRAY(SELECT a + 1 AS q FROM mt ORDER BY q DESC)", &["{7,6}"]),
        ("SELECT ARRAY(SELECT a FROM mt UNION SELECT 9 ORDER BY a DESC)", &["{9,6,5}"]),
        ("SELECT id FROM mt WHERE id = ANY(ARRAY(SELECT * FROM one1))", &["1"]),
        ("WITH g AS (SELECT id, a FROM mt) SELECT x.g1 FROM g AS x(g1) ORDER BY 1", &["1", "2"]),
        ("WITH g AS (SELECT id, a FROM mt) SELECT g2 FROM g x(g1, g2) ORDER BY g1", &["6", "5"]),
        ("WITH g(p, q) AS (SELECT id, a FROM mt) SELECT g1, q FROM g AS x(g1) ORDER BY 1", &["1,6", "2,5"]),
        ("WITH g AS (SELECT id, a FROM mt) SELECT x.g1, y.h2 FROM g AS x(g1) JOIN g AS y(h1, h2) ON x.g1 = y.h1 ORDER BY 1", &["1,6", "2,5"]),
        ("WITH g AS (SELECT * FROM generate_series(1, 2)) SELECT z.q FROM g AS z(q)", &["1", "2"]),
        ("SELECT q FROM (SELECT * FROM generate_series(1, 2)) AS z(q)", &["1", "2"]),
    ] {
        assert_eq!(cells(&db, &mut s, sql).await, rows, "{sql}");
    }
    for (sql, code) in [
        ("SELECT ARRAY(SELECT * FROM mt)", "42601"),
        ("SELECT ARRAY(SELECT id, a FROM mt)", "42601"),
        ("SELECT ARRAY(SELECT * FROM nosuch)", "42P01"),
    ] {
        assert_eq!(refused(&db, &mut s, sql).await, code, "{sql}");
    }
}
