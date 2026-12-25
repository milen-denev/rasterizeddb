//! Forms of a query: clauses after its parentheses, column lists, what a
//! subquery reads of the rows around it, conditions, each with PostgreSQL 18's
//! answer. Driven as a client drives it.

use rclite::Arc;

use super::feature_round_tests::{db, ok, q};
use super::owner_tests::{Session, session};
#[cfg(not(feature = "enable_long_row"))]
use super::policy_paths_tests::act_as;
use crate::core::database::Database;

const SETUP: &[&str] = &[
    "CREATE TABLE rt (id INT PRIMARY KEY, g INT, v INT)",
    "INSERT INTO rt VALUES (1, 1, 10), (2, 1, 20), (3, 2, 30), (4, 2, 40), (5, 3, 50)",
    "CREATE TABLE ru (id INT PRIMARY KEY, rid INT, w INT)",
    "INSERT INTO ru VALUES (1, 1, 5), (2, 1, 25), (3, 3, 30), (4, 9, 99)",
    "CREATE FUNCTION pf(n INT) RETURNS TABLE (g1 INT, t1 TEXT) LANGUAGE plpgsql AS $$ BEGIN RETURN QUERY SELECT q, 'p' || q FROM generate_series(1, n) q; END $$",
    "CREATE TABLE nk (a INT, b INT)",
    "INSERT INTO nk VALUES (1, 0), (2, 0), (3, 0)",
    "CREATE TABLE c1 (id INT PRIMARY KEY, n TEXT COLLATE rdb_ci)",
    "CREATE TABLE c2 (id INT PRIMARY KEY, n TEXT COLLATE rdb_ci)",
    "INSERT INTO c1 VALUES (1, 'x'), (2, 'X'), (3, 'y')",
    "INSERT INTO c2 VALUES (1, 'X'), (2, 'z')",
];

/// The tables the tests read, `rt` and `ru` with `storage` after their columns.
async fn with_tables(storage: &str) -> (Arc<Database>, Session) {
    let db = db().await;
    let mut s = session(&db);
    for sql in SETUP {
        match sql.starts_with("CREATE TABLE r") {
            true => ok(&db, &mut s, &format!("{sql}{storage}")).await,
            false => ok(&db, &mut s, sql).await,
        };
    }
    (db, s)
}

/// The rows of `sql`, each as its cells with commas between.
async fn cells(db: &Arc<Database>, s: &mut Session, sql: &str) -> Vec<String> {
    let shown = |r: &Vec<Option<String>>| r.iter().map(|c| c.clone().unwrap_or_else(|| "NULL".into())).collect::<Vec<_>>().join(",");
    ok(db, s, sql).await.iter().map(shown).collect()
}

/// The code and the message `sql` fails with.
async fn refused(db: &Arc<Database>, s: &mut Session, sql: &str) -> (String, String) {
    match q(db, s, sql).await {
        Err(e) => {
            let field = |of: char| e.split('\0').find_map(|f| f.strip_prefix(of)).unwrap_or("").to_string();
            (field('C'), field('M'))
        }
        Ok(rows) => panic!("{sql}: answered {rows:?}"),
    }
}

async fn all_answer(db: &Arc<Database>, s: &mut Session, cases: &[(&str, &[&str])]) {
    for (sql, rows) in cases {
        assert_eq!(cells(db, s, sql).await, *rows, "{sql}");
    }
}

/// The storages a table may have, as what follows its columns.
fn storages() -> Vec<&'static str> {
    let mut all = vec!["", " PARTITION BY HASH (id) PARTITIONS 4"];
    if cfg!(feature = "columnar") {
        all.extend([" USING columnar", " USING column_only"]);
    }
    all
}

/// What stands after the parentheses around a query is the query's own, and
/// so are the locks it asks for.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn clauses_after_the_parentheses_are_the_querys_own() {
    let (db, mut s) = with_tables("").await;
    let cases: &[(&str, &[&str])] = &[
        ("(SELECT id FROM rt LIMIT 5) ORDER BY id DESC FOR UPDATE", &["5", "4", "3", "2", "1"]),
        ("(SELECT id FROM rt ORDER BY id) OFFSET 3 FOR UPDATE", &["4", "5"]),
        ("(SELECT id FROM rt LIMIT 5 FOR UPDATE) ORDER BY id DESC", &["5", "4", "3", "2", "1"]),
        ("(SELECT id FROM rt WHERE id < 3 ORDER BY id FOR SHARE) FOR UPDATE", &["1", "2"]),
        ("WITH q AS (SELECT 2 AS m) (SELECT id FROM rt WHERE id <= (SELECT m FROM q) ORDER BY id) FOR UPDATE", &["1", "2"]),
        ("WITH q AS (SELECT 2 AS m) SELECT rt.id FROM rt, q WHERE rt.id <= q.m ORDER BY rt.id FOR UPDATE", &["1", "2"]),
        ("WITH q AS (SELECT id FROM rt) SELECT id FROM q WHERE id IN (SELECT rid FROM ru) ORDER BY id FOR UPDATE", &["1", "3"]),
        ("SELECT rt.id, ru.id FROM rt JOIN ru ON ru.rid = rt.id ORDER BY ru.id DESC LIMIT 1 FOR UPDATE", &["3,3"]),
        ("SELECT rt.id FROM rt JOIN ru ON ru.rid = rt.id ORDER BY ru.id FOR SHARE FOR UPDATE OF ru", &["1", "1", "3"]),
        ("SELECT id FROM rt WHERE id IN ((SELECT rid FROM ru LIMIT 9) ORDER BY rid) ORDER BY id", &["1", "3"]),
    ];
    all_answer(&db, &mut s, cases).await;
}

/// The stronger of two locks is taken, and by the query in the parentheses.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_lock_after_the_parentheses_is_taken() {
    let (db, mut s) = with_tables("").await;
    let mut other = session(&db);
    for sql in [
        "(SELECT id FROM rt WHERE id = 1 FOR SHARE) FOR UPDATE",
        "SELECT id FROM rt WHERE id = 1 FOR SHARE FOR UPDATE",
        "(SELECT id FROM rt WHERE id = 1 LIMIT 5) ORDER BY id FOR UPDATE",
        "WITH q AS (SELECT 1 AS m) SELECT rt.id FROM rt, q WHERE rt.id = q.m FOR UPDATE",
        "SELECT rt.id FROM rt JOIN ru ON ru.rid = rt.id WHERE ru.id = 1 FOR SHARE OF ru FOR UPDATE OF rt",
    ] {
        ok(&db, &mut s, "BEGIN").await;
        assert_eq!(cells(&db, &mut s, sql).await, ["1"], "{sql}");
        let (code, _) = refused(&db, &mut other, "SELECT id FROM rt WHERE id = 1 FOR SHARE NOWAIT").await;
        assert_eq!(code, "55P03", "{sql}");
        ok(&db, &mut s, "ROLLBACK").await;
        assert_eq!(cells(&db, &mut other, "SELECT id FROM rt WHERE id = 1 FOR SHARE NOWAIT").await, ["1"], "{sql}");
    }
    // A write in the WITH happens once or not at all.
    let writes = "WITH d AS (INSERT INTO nk VALUES (9, 9) RETURNING a) SELECT rt.id FROM rt, d WHERE rt.id = 1 FOR UPDATE";
    let (code, message) = refused(&db, &mut s, writes).await;
    assert_eq!(code, "0A000", "{message}");
    assert_eq!(cells(&db, &mut s, "SELECT count(*) FROM nk WHERE a = 9").await, ["0"]);
}

/// Wherever the clause is written, a role is given the rows that the policies
/// for `UPDATE` show it.
#[cfg(not(feature = "enable_long_row"))]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_locked_row_is_one_the_update_policies_show() {
    let db = db().await;
    let mut s = session(&db);
    for sql in [
        "CREATE ROLE ra LOGIN PASSWORD 'pw'",
        "CREATE TABLE l1 (id INT PRIMARY KEY, v INT)",
        "INSERT INTO l1 VALUES (1, 1), (2, 2), (3, 3)",
        "ALTER TABLE l1 ENABLE ROW LEVEL SECURITY",
        "CREATE POLICY s ON l1 FOR SELECT USING (true)",
        "CREATE POLICY u ON l1 FOR UPDATE USING (id < 3)",
        "CREATE TABLE lx (id INT PRIMARY KEY)",
        "INSERT INTO lx VALUES (1), (3)",
        "GRANT ALL ON l1 TO ra",
        "GRANT ALL ON lx TO ra",
    ] {
        ok(&db, &mut s, sql).await;
    }
    act_as(&mut s, Some("ra"));
    let cases: &[(&str, &[&str])] = &[
        ("(SELECT id FROM l1 LIMIT 5) ORDER BY id DESC FOR UPDATE", &["2", "1"]),
        ("(SELECT id FROM l1 ORDER BY id) OFFSET 1 FOR UPDATE", &["2"]),
        ("(SELECT id FROM l1 LIMIT 5 FOR UPDATE) ORDER BY id", &["1", "2"]),
        ("(SELECT id FROM l1 ORDER BY id FOR SHARE) FOR UPDATE", &["1", "2"]),
        ("WITH q AS (SELECT 9 AS m) (SELECT id FROM l1 WHERE id < (SELECT m FROM q) ORDER BY id) FOR UPDATE", &["1", "2"]),
        ("WITH q AS (SELECT 9 AS m) SELECT l1.id FROM l1, q WHERE l1.id < q.m ORDER BY l1.id FOR UPDATE", &["1", "2"]),
        ("WITH q AS (SELECT id FROM l1) SELECT id FROM q WHERE id IN (SELECT id FROM lx) ORDER BY id FOR UPDATE", &["1", "3"]),
        ("SELECT l1.id FROM l1 JOIN lx ON lx.id = l1.id ORDER BY l1.id FOR SHARE FOR UPDATE OF lx", &["1"]),
        ("SELECT l1.id FROM l1 JOIN lx ON lx.id = l1.id ORDER BY l1.id FOR UPDATE OF lx", &["1", "3"]),
    ];
    all_answer(&db, &mut s, cases).await;
}

/// A column list on any item of a `FROM`, in every storage.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_column_list_names_what_an_item_gives() {
    let cases: &[(&str, &[&str])] = &[
        ("WITH w AS (SELECT id, v FROM rt) SELECT x.b FROM w AS x(a, b) WHERE x.a < 3 ORDER BY x.a", &["10", "20"]),
        ("WITH w AS (SELECT id, v FROM rt) SELECT * FROM w x(a) WHERE a = 1", &["1,10"]),
        ("SELECT x.g1, x.t FROM pf(2) AS x(g1, t) ORDER BY 1", &["1,p1", "2,p2"]),
        ("SELECT x.n FROM pf(2) AS x(n) ORDER BY 1", &["1", "2"]),
        ("SELECT * FROM (SELECT * FROM pf(2)) AS x(a, b) ORDER BY a", &["1,p1", "2,p2"]),
        ("SELECT * FROM (SELECT * FROM unnest(ARRAY[1, 2], ARRAY['p', 'q'])) AS x(a, b) ORDER BY a DESC", &["2,q", "1,p"]),
        ("SELECT x.a, x.b FROM unnest(ARRAY[1, 2], ARRAY['p', 'q']) AS x(a, b) ORDER BY 1", &["1,p", "2,q"]),
        ("SELECT x.a FROM rt AS x(a, b, c) WHERE x.c > 30 ORDER BY x.a", &["4", "5"]),
    ];
    for storage in storages() {
        let (db, mut s) = with_tables(storage).await;
        all_answer(&db, &mut s, cases).await;
        let (code, _) = refused(&db, &mut s, "SELECT * FROM rt AS x(a, b, c, d)").await;
        assert_eq!(code, "42P10", "{storage}");
    }
}

/// What a subquery reads of the rows around it, whatever these come from.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_subquery_reads_the_rows_around_it() {
    let (db, mut s) = with_tables("").await;
    let cases: &[(&str, &[&str])] = &[
        ("SELECT id, (SELECT max(l.x) FROM LATERAL (SELECT rt.v + 1 AS x) l) FROM rt ORDER BY id", &["1,11", "2,21", "3,31", "4,41", "5,51"]),
        ("SELECT id FROM rt WHERE EXISTS (SELECT 1 FROM LATERAL (SELECT w FROM ru WHERE ru.rid = rt.id) l WHERE l.w > 20) ORDER BY id", &["1", "3"]),
        ("SELECT rt.id, l.* FROM rt, LATERAL (SELECT max(x.g1) FROM pf(rt.g) x) l ORDER BY rt.id", &["1,1", "2,1", "3,2", "4,2", "5,3"]),
        ("SELECT q.id, x.g1 FROM (rt q JOIN rt r ON r.id = q.id AND r.id < 3), pf(q.g) x ORDER BY 1, 2", &["1,1", "2,1"]),
        ("SELECT s FROM generate_series(1, 6) s WHERE s IN (SELECT rid FROM ru WHERE ru.w > s * 9) ORDER BY s", &["1", "3"]),
        ("SELECT u.x FROM unnest(ARRAY[0, 2, 7]) AS u(x) WHERE u.x + 1 IN (SELECT rid FROM ru WHERE w > u.x) ORDER BY 1", &["0", "2"]),
        (
            "SELECT id, (SELECT max(e.n) FROM unnest(ARRAY[7, 8]) WITH ORDINALITY AS e(x, n) WHERE e.n <= g) FROM rt ORDER BY id",
            &["1,1", "2,1", "3,2", "4,2", "5,2"],
        ),
        ("SELECT rt.id, x.g1 FROM rt JOIN pf(2) x ON x.g1 = rt.g WHERE v > 10 ORDER BY 1, 2", &["2,1", "3,2", "4,2"]),
        ("SELECT rt.id, x.g1 FROM rt, pf(rt.g) x WHERE v = 50 ORDER BY 2", &["5,1", "5,2", "5,3"]),
        ("SELECT id FROM rt WHERE EXISTS (SELECT id UNION SELECT 1) ORDER BY id", &["1", "2", "3", "4", "5"]),
        ("SELECT id FROM rt WHERE EXISTS (SELECT id INTERSECT SELECT 2) ORDER BY id", &["2"]),
        ("SELECT id FROM rt WHERE NOT EXISTS (SELECT rid FROM ru WHERE rid = rt.id EXCEPT SELECT 1) ORDER BY id", &["1", "2", "4", "5"]),
        ("SELECT id, EXISTS (SELECT rid FROM ru WHERE rid = rt.id EXCEPT SELECT 1) FROM rt ORDER BY id", &["1,f", "2,f", "3,t", "4,f", "5,f"]),
        ("SELECT EXISTS (SELECT 1, 1 EXCEPT SELECT 1, 1), EXISTS (SELECT id, id FROM rt EXCEPT SELECT 1, 1)", &["f,t"]),
        ("SELECT id FROM rt WHERE EXISTS (SELECT rt.id, rt.id INTERSECT SELECT rid, rid FROM ru) ORDER BY id", &["1", "3"]),
    ];
    all_answer(&db, &mut s, cases).await;
    // A table without a key, whose rows the values are read for one by one.
    ok(&db, &mut s, "UPDATE nk SET b = (SELECT count(*) FROM generate_series(1, 5) s WHERE s > nk.a)").await;
    assert_eq!(cells(&db, &mut s, "SELECT a, b FROM nk ORDER BY a").await, ["1,4", "2,3", "3,2"]);
    // The aggregate is the outer query's (one row), and `ru` has three.
    let of_all: &[(&str, &[&str])] = &[("SELECT (SELECT max(rt.id) FROM ru WHERE ru.id = 1) FROM rt", &["5"])];
    all_answer(&db, &mut s, of_all).await;
    let (code, message) = refused(&db, &mut s, "SELECT (SELECT max(rt.id) FROM ru) FROM rt").await;
    assert_eq!(code, "21000", "{message}");
}

/// Conditions of one value, `DISTINCT` over what is computed, and collations.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn conditions_and_distinct_rows_are_as_written() {
    let cases: &[(&str, &[&str])] = &[
        ("SELECT id FROM rt WHERE (VALUES (true)) ORDER BY id", &["1", "2", "3", "4", "5"]),
        ("SELECT id FROM rt WHERE id = 1 OR (VALUES (id > 4)) ORDER BY id", &["1", "5"]),
        ("SELECT id, (VALUES (v + 1)) FROM rt WHERE id < 3 ORDER BY id", &["1,11", "2,21"]),
        ("SELECT x.v FROM (SELECT DISTINCT g + 1 AS v FROM rt ORDER BY g + 1 LIMIT 2) x ORDER BY 1", &["2", "3"]),
        ("SELECT DISTINCT g + 1 AS v FROM rt ORDER BY g + 1 DESC", &["4", "3", "2"]),
        ("SELECT DISTINCT count(*) FROM rt GROUP BY g ORDER BY count(*)", &["1", "2"]),
        ("SELECT DISTINCT count(*) + 1 AS n FROM rt GROUP BY g ORDER BY 1 DESC LIMIT 1", &["3"]),
        ("SELECT id FROM rt WHERE (id + 1 IN (5, 6)) = (1 = 2) ORDER BY id", &["1", "2", "3"]),
        ("SELECT id FROM rt WHERE (id + 1 = 2) = (1 = 1) ORDER BY id", &["1"]),
        ("SELECT array_length(ARRAY(SELECT * FROM (SELECT id FROM rt) q), 1)", &["5"]),
        ("SELECT ARRAY(SELECT * FROM (SELECT g AS x FROM rt WHERE id < 4 ORDER BY id) q)", &["{1,1,2}"]),
        ("SELECT c1.id, c2.id FROM c1 JOIN c2 ON c1.n = c2.n COLLATE \"C\" ORDER BY 1, 2", &["2,1"]),
        ("SELECT c1.id, c2.id FROM c1 JOIN c2 ON c1.n = c2.n ORDER BY 1, 2", &["1,1", "2,1"]),
        ("SELECT id FROM c1 WHERE n = 'X' COLLATE \"C\" ORDER BY id", &["2"]),
    ];
    for storage in storages() {
        let (db, mut s) = with_tables(storage).await;
        all_answer(&db, &mut s, cases).await;
    }
}

/// What PostgreSQL refuses is refused in its words.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn what_postgresql_refuses_is_refused_in_its_words() {
    let (db, mut s) = with_tables("").await;
    for (sql, code, message) in [
        ("(SELECT id FROM rt ORDER BY id) ORDER BY id", "42601", "multiple ORDER BY clauses not allowed"),
        ("(SELECT id FROM rt LIMIT 1) LIMIT 1", "42601", "multiple LIMIT clauses not allowed"),
        ("WITH q AS (SELECT 1) (WITH r AS (SELECT 2 AS x) SELECT x FROM r)", "42601", "multiple WITH clauses not allowed"),
        ("SELECT * FROM rt AS x(a, b, c, d)", "42P10", "table \"x\" has 3 columns available but 4 columns specified"),
        ("WITH w AS (SELECT id FROM rt) SELECT * FROM w AS x(a, b)", "42P10", "table \"x\" has 1 columns available but 2 columns specified"),
        ("SELECT * FROM pf(1) AS x(a, b, c)", "42P10", "table \"x\" has 2 columns available but 3 columns specified"),
        ("SELECT * FROM (SELECT id FROM rt) AS x(a, b)", "42P10", "table \"x\" has 1 columns available but 2 columns specified"),
        ("SELECT DISTINCT count(*) FROM rt GROUP BY g ORDER BY g", "42P10", "for SELECT DISTINCT, ORDER BY expressions must appear in select list"),
        ("SELECT DISTINCT g FROM rt ORDER BY v", "42P10", "for SELECT DISTINCT, ORDER BY expressions must appear in select list"),
    ] {
        assert_eq!(refused(&db, &mut s, sql).await, (code.to_string(), message.to_string()), "{sql}");
    }
    let (code, message) = refused(&db, &mut s, "CREATE TEMP VIEW tv AS SELECT id FROM rt").await;
    assert_eq!(code, "0A000", "{message}");
}

/// A row of values written by a `VALUES`, and a derived table's column in the
/// rows a write gives back.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_write_reads_a_row_of_values_and_a_derived_table() {
    let (db, mut s) = with_tables("").await;
    let cases: &[(&str, &[&str])] = &[
        (
            "MERGE INTO rt USING ru ON ru.id = rt.id AND rt.id = 1 WHEN MATCHED THEN UPDATE SET (g, v) = (VALUES (ru.w, rt.v + 1)) \
             RETURNING rt.id, rt.g, rt.v",
            &["1,5,11"],
        ),
        ("UPDATE rt SET (g, v) = (VALUES (v, g)) WHERE id = 2 RETURNING id, g, v", &["2,20,1"]),
        (
            "UPDATE rt SET v = d.w FROM (SELECT rid, w FROM ru WHERE id = 3) d WHERE d.rid = rt.id RETURNING rt.id, d.w, d.rid",
            &["3,30,3"],
        ),
    ];
    all_answer(&db, &mut s, cases).await;
}
