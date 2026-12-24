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

/// Conditions over a derived table, a view and a WITH item, taken into the body or left outside it.
const CONDITIONS_GO_INTO_A_DERIVED_TABLE_SETUP: &[&str] = &[
    "CREATE TABLE pd (id int primary key, g int, d date, s text, n numeric(8,2), f boolean)",
    "INSERT INTO pd SELECT i, i % 5, date '2026-01-01' + i, 's' || i, i * 1.5, i % 2 = 0 FROM generate_series(1, 60) i",
    "INSERT INTO pd VALUES (61, NULL, NULL, NULL, NULL, NULL)",
    "CREATE TABLE pw (id int primary key, k int, l int[])",
    "INSERT INTO pw VALUES (1, 3, NULL), (2, NULL, '{4,7,NULL}'), (3, 70, NULL), (4, NULL, NULL)",
    "CREATE TABLE nd (id int primary key, up int, k text)",
    "INSERT INTO nd VALUES (1, 0, 'd'), (2, 1, 'd'), (3, 2, 'd'), (4, 0, 'c')",
    "CREATE VIEW pv AS SELECT id, g, d, (SELECT count(*) FROM pw WHERE pw.k = pd.id) AS c FROM pd",
];
const CONDITIONS_GO_INTO_A_DERIVED_TABLE: &[Answer] = &[
    ("SELECT x.id, x.c FROM (SELECT id, g, (SELECT count(*) FROM pw WHERE pw.k = pd.id) AS c FROM pd) x WHERE x.id = ANY ('{3,5}'::int[]) ORDER BY 1", "3|1 / 5|0"),
    ("SELECT x.id FROM (SELECT id, g, d FROM pd) x WHERE x.d >= '2026-02-26' OR x.id < 3 ORDER BY 1", "1 / 2 / 56 / 57 / 58 / 59 / 60"),
    ("SELECT count(*) FROM (SELECT id, g, d FROM pd) x WHERE NOT (x.g = 1 OR x.id > 10)", "8"),
    ("SELECT x.id FROM (SELECT * FROM pd) x WHERE x.s LIKE 's1%' AND x.id BETWEEN 10 AND 12 ORDER BY 1", "10 / 11 / 12"),
    ("SELECT x.id FROM (SELECT id, n FROM pd) x WHERE x.n > 87.5 ORDER BY 1", "59 / 60"),
    ("SELECT v.id, v.c FROM pv v WHERE v.d < '2026-01-04' ORDER BY 1", "1|0 / 2|0"),
    ("SELECT x.a, x.t FROM (SELECT id AS a, 1 AS t FROM pd UNION ALL SELECT k, 2 FROM pw) x WHERE x.a = 3 ORDER BY 2", "3|1 / 3|2"),
    ("SELECT x.a FROM (SELECT id AS a FROM pd EXCEPT SELECT k FROM pw) x WHERE x.a < 5 ORDER BY 1", "1 / 2 / 4"),
    ("SELECT x.a FROM (SELECT id AS a FROM pd UNION SELECT 3 UNION SELECT 1000) x WHERE x.a > 59 ORDER BY 1", "60 / 61 / 1000"),
    ("SELECT x.a FROM (SELECT id AS a FROM pd UNION ALL (SELECT k FROM pw ORDER BY id LIMIT 1)) x WHERE x.a = 3", "3 / 3"),
    ("SELECT x.id FROM (SELECT id FROM pd ORDER BY id LIMIT 3) x WHERE x.id > 2", "3"),
    ("SELECT count(*) FROM (SELECT id, row_number() OVER (ORDER BY id) AS r FROM pd) x WHERE x.id > 58 AND x.r > 59", "2"),
    ("SELECT x.id, x.r FROM (SELECT id, g, row_number() OVER (PARTITION BY g ORDER BY id) AS r FROM pd) x WHERE x.g < 1 AND x.r < 3 ORDER BY 1", "5|1 / 10|2"),
    ("SELECT x.g, x.c FROM (SELECT g, count(*) AS c FROM pd GROUP BY g) x WHERE x.g >= 3 OR x.g = 0 ORDER BY 1", "0|12 / 3|12 / 4|12"),
    ("SELECT x.g, x.m FROM (SELECT DISTINCT ON (g) g, id AS m FROM pd ORDER BY g, id) x WHERE x.m > 3 ORDER BY 1", "0|5 / 4|4 / NULL|61"),
    ("SELECT w.id, x.id FROM pw w LEFT JOIN (SELECT id, g FROM pd) x ON x.id = w.k AND x.g < 2 ORDER BY 1", "1|NULL / 2|NULL / 3|NULL / 4|NULL"),
    ("SELECT w.id, x.id FROM pw w LEFT JOIN (SELECT id, g FROM pd) x ON x.id = w.k WHERE x.id IS NULL ORDER BY 1", "2|NULL / 3|NULL / 4|NULL"),
    ("SELECT w.id, x.id FROM pw w RIGHT JOIN (SELECT id, g FROM pd WHERE id < 5) x ON x.id = w.k AND x.g > 100 ORDER BY 2", "NULL|1 / NULL|2 / NULL|3 / NULL|4"),
    ("SELECT w.id, x.id FROM pw w JOIN (SELECT id, g FROM pd) x ON x.id = w.k OR x.id = ANY (w.l) ORDER BY 1, 2", "1|3 / 2|4 / 2|7"),
    ("SELECT x.id FROM (SELECT id, g FROM pd) x, pw w WHERE w.id = 1 AND w.k = x.id", "3"),
    ("SELECT a.id, b.id FROM (SELECT id, k FROM pw) a, (SELECT id, g FROM pd) b WHERE b.id = a.k ORDER BY 1", "1|3"),
    ("SELECT x.id FROM (SELECT id, g FROM pd) x LEFT JOIN pw a ON a.id = x.id JOIN pw b ON b.k = x.id WHERE b.id = 1", "3"),
    ("WITH w AS (SELECT id, d FROM pd) SELECT id FROM w WHERE d > '2026-02-27' ORDER BY id", "58 / 59 / 60"),
    ("WITH w AS (SELECT id, d FROM pd) SELECT count(*) FROM w a JOIN w b ON a.id = b.id WHERE a.d > '2026-02-27'", "3"),
    ("SELECT x.id FROM pw w JOIN (SELECT id, g FROM pd) x ON x.id = 3 AND left('ab', 1) = 'b' OR x.id = 5 WHERE w.id = 1", "5"),
    ("SELECT t.id, (WITH RECURSIVE tb(oid, depth) AS (SELECT t2.up AS oid, 0 AS depth FROM nd t2 WHERE t2.id = t.id UNION ALL SELECT t2.up, tb.depth + 1 FROM nd t2, tb WHERE tb.oid = t2.id AND t2.up != 0) SELECT oid FROM tb ORDER BY depth DESC LIMIT 1) AS b FROM nd t WHERE t.id = 3", "3|1"),
    ("SELECT t.id, CASE WHEN t.k = 'd' THEN (WITH RECURSIVE tb(oid, depth) AS (SELECT t2.up AS oid, 0 AS depth FROM nd t2 WHERE t2.id = t.id UNION ALL SELECT t2.up, tb.depth + 1 FROM nd t2, tb WHERE tb.oid = t2.id AND t2.up != 0) SELECT oid FROM tb ORDER BY depth DESC LIMIT 1) END AS b FROM nd t WHERE t.id = 4", "4|NULL"),
    ("WITH RECURSIVE r(id, l) AS (SELECT id, l FROM pw WHERE id = 2 UNION ALL SELECT x.id, NULL::int[] FROM r, (SELECT id, g FROM pd) x WHERE (r.l IS NOT NULL AND x.id = ANY (r.l)) OR (r.l IS NOT NULL AND x.id = r.id + 0 AND false)) SELECT id FROM r ORDER BY 1", "2 / 4 / 7"),
];
const CONDITIONS_GO_INTO_A_DERIVED_TABLE_REFUSED: &[Refusal] = &[
    ("SELECT x.id FROM (SELECT id FROM pd) x WHERE nosuch = 1", "42703", "column \"nosuch\" does not exist"),
    ("SELECT x.id FROM (SELECT id, d FROM pd) x WHERE x.d > 'pear'", "22007", "invalid input syntax for type date: \"pear\""),
];

#[tokio::test(flavor = "multi_thread")]
async fn conditions_go_into_a_derived_table() {
    check("conditions_go_into_a_derived_table", CONDITIONS_GO_INTO_A_DERIVED_TABLE_SETUP, CONDITIONS_GO_INTO_A_DERIVED_TABLE, CONDITIONS_GO_INTO_A_DERIVED_TABLE_REFUSED).await;
}

