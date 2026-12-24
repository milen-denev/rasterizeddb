//! Query shapes the rewriting passes read: subqueries of every form in every
//! place, conditions moved into derived tables, quantified operators and
//! functions that give rows. Every answer and every refusal here is
//! PostgreSQL 18's.

use super::expression_shape_tests::{Answer, Refusal, answers, refusals};
use super::owner_tests::{ok, session};
use super::*;

/// The cases over a database on disk, filled by `setup`.
async fn check(name: &str, setup: &[&str], cases: &[Answer], refused: &[Refusal]) {
    let dir = tempfile::tempdir().unwrap();
    let db = Arc::new(Database::new_named(&dir.path().to_string_lossy(), false, name).await);
    let mut s = session(&db);
    for sql in setup {
        ok(&db, &mut s, sql).await;
    }
    answers(&db, &mut s, cases).await;
    refusals(&db, &mut s, refused).await;
}

const A_SUBQUERY_WITHOUT_FROM_READS_THE_ROW_AROUND_IT_SETUP: &[&str] = &[
    "CREATE TABLE cu (id int PRIMARY KEY, name text, v numeric(10,2))",
    "CREATE TABLE od (oid int PRIMARY KEY, cid int, total int)",
    "INSERT INTO cu VALUES (1, 'a', 1.50), (2, 'b', NULL), (3, NULL, 3)",
    "INSERT INTO od VALUES (10, 1, 5), (11, 1, 7), (12, 2, 9)",
    "CREATE FUNCTION f1(a int) RETURNS int LANGUAGE sql AS 'SELECT a * 2'",
];
const A_SUBQUERY_WITHOUT_FROM_READS_THE_ROW_AROUND_IT: &[Answer] = &[
    ("SELECT (SELECT cu.id) FROM cu ORDER BY 1", "1 / 2 / 3"),
    ("SELECT id, (SELECT v + 1), (SELECT cu.id > 1) FROM cu ORDER BY 1", "1|2.50|f / 2|NULL|t / 3|4.00|t"),
    ("SELECT id, (SELECT cu.id WHERE cu.id > 1) FROM cu ORDER BY 1", "1|NULL / 2|2 / 3|3"),
    ("SELECT id FROM cu WHERE id = (SELECT cu.id) ORDER BY 1", "1 / 2 / 3"),
    ("SELECT id FROM cu WHERE 1 IN (SELECT id)", "1"),
    ("SELECT id FROM cu WHERE v IN (SELECT id)", "3"),
    ("SELECT id FROM cu WHERE 1 NOT IN (SELECT id) ORDER BY 1", "2 / 3"),
    ("SELECT id FROM cu WHERE 1 NOT IN (SELECT v) ORDER BY 1", "1 / 3"),
    ("SELECT id FROM cu WHERE 2 NOT IN (SELECT id WHERE v IS NOT NULL) ORDER BY 1", "1 / 2 / 3"),
    ("SELECT id FROM cu WHERE 2 >= ALL (SELECT cu.id) ORDER BY 1", "1 / 2"),
    ("SELECT id FROM cu WHERE 2 = ANY (SELECT cu.id WHERE name = 'a') ORDER BY 1", ""),
    ("SELECT id FROM cu WHERE (id, v) IN (SELECT cu.id, 3)", "3"),
    ("SELECT id FROM cu WHERE (SELECT cu.id > 1) ORDER BY 1", "2 / 3"),
    ("SELECT cid, sum(total) FROM od GROUP BY cid HAVING cid = (SELECT od.cid) ORDER BY 1", "1|12 / 2|9"),
    ("SELECT cid, sum(total) FROM od GROUP BY cid HAVING sum(total) > (SELECT od.cid + 8) ORDER BY 1", "1|12"),
    ("SELECT cid, (SELECT cid + 1), (SELECT sum(od.total)) FROM od GROUP BY cid ORDER BY 1", "1|2|12 / 2|3|9"),
    ("SELECT (SELECT max(cu.id)) FROM cu", "3"),
    ("SELECT cu.id, od.oid FROM cu JOIN od ON od.cid = (SELECT cu.id) ORDER BY 1, 2", "1|10 / 1|11 / 2|12"),
    ("SELECT cu.id, od.oid FROM cu LEFT JOIN od ON od.cid = (SELECT cu.id) ORDER BY 1, 2", "1|10 / 1|11 / 2|12 / 3|NULL"),
    ("SELECT id, CASE WHEN (SELECT cu.id) = 2 THEN 'two' ELSE (SELECT name) END FROM cu ORDER BY 1", "1|a / 2|two / 3|NULL"),
    ("SELECT id FROM cu ORDER BY (SELECT -cu.id)", "3 / 2 / 1"),
    ("SELECT -id AS id FROM cu ORDER BY (SELECT cu.id)", "-1 / -2 / -3"),
    ("SELECT id, (SELECT o.total FROM od o WHERE o.cid = (SELECT cu.id) ORDER BY 1 LIMIT 1) FROM cu ORDER BY 1", "1|5 / 2|9 / 3|NULL"),
    ("SELECT id, (SELECT (SELECT max(oid) FROM od WHERE od.cid = cu.id)) FROM cu ORDER BY 1", "1|11 / 2|12 / 3|NULL"),
    ("SELECT id, (SELECT EXISTS (SELECT 1 FROM od WHERE od.cid = cu.id)) FROM cu ORDER BY 1", "1|t / 2|t / 3|f"),
    ("SELECT id, (SELECT f1(cu.id)), (SELECT count(*) + cu.id), (SELECT cu.id LIMIT 1) FROM cu ORDER BY 1", "1|2|2|1 / 2|4|3|2 / 3|6|4|3"),
    ("SELECT id FROM cu WHERE 2 IN (SELECT generate_series(1, cu.id)) ORDER BY 1", "2 / 3"),
    ("SELECT x.k FROM (SELECT (SELECT cu.id) AS k FROM cu) x ORDER BY 1", "1 / 2 / 3"),
    ("SELECT l.x FROM cu, LATERAL (SELECT cu.id + 1 AS x) l ORDER BY 1", "2 / 3 / 4"),
    ("UPDATE cu SET v = (SELECT cu.id + 20) WHERE id = (SELECT cu.id) AND id > 1 RETURNING id, (SELECT v)", "2|22.00 / 3|23.00"),
    ("UPDATE cu SET (name, v) = (SELECT cu.name || 'x', cu.id) WHERE id < 3 RETURNING id, name, v", "1|ax|1.00 / 2|bx|2.00"),
    ("INSERT INTO cu VALUES (1, 'zz', 9) ON CONFLICT (id) DO UPDATE SET name = (SELECT excluded.name || cu.name) RETURNING name", "zzax"),
    ("DELETE FROM cu WHERE id = (SELECT cu.id) AND 2 IN (SELECT id) RETURNING id", "2"),
];
const A_SUBQUERY_WITHOUT_FROM_READS_THE_ROW_AROUND_IT_REFUSED: &[Refusal] = &[
    ("SELECT (SELECT nosuch) FROM cu", "42703", "column \"nosuch\" does not exist"),
    ("SELECT (SELECT generate_series(1, cu.id)) FROM cu", "21000", "more than one row returned by a subquery used as an expression"),
    ("SELECT id FROM cu GROUP BY id HAVING v = (SELECT cu.v + od.total)", "42P01", "missing FROM-clause entry for table \"od\""),
];

#[tokio::test(flavor = "multi_thread")]
async fn a_subquery_without_from_reads_the_row_around_it() {
    check("a_subquery_without_from_reads_the_row_around_it", A_SUBQUERY_WITHOUT_FROM_READS_THE_ROW_AROUND_IT_SETUP, A_SUBQUERY_WITHOUT_FROM_READS_THE_ROW_AROUND_IT, A_SUBQUERY_WITHOUT_FROM_READS_THE_ROW_AROUND_IT_REFUSED).await;
}

