//! Query shapes the rewriting passes read: subqueries of every form in every
//! place, conditions moved into derived tables, quantified operators and
//! functions that give rows. Every answer and every refusal here is
//! PostgreSQL 18's.

use super::expression_shape_tests::{Answer, Refusal, answers, refusals};
use super::correlated_subquery_tests::pg_rows;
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
    for case in cases {
        // Without an ORDER BY the rows have no order of their own.
        if case.0.contains("ORDER BY") {
            answers(&db, &mut s, std::slice::from_ref(case)).await;
            continue;
        }
        let sorted = |rows: Vec<String>| {
            let mut rows = rows;
            rows.sort();
            rows.join(" / ")
        };
        let rows = pg_rows(&db, &mut s, case.0).await;
        let got = rows.iter().map(|r| r.iter().map(|c| c.as_deref().unwrap_or("NULL")).collect::<Vec<_>>().join("|")).collect();
        assert_eq!(sorted(got), sorted(case.1.split(" / ").map(str::to_string).collect()), "{}", case.0);
    }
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
    ("SELECT id FROM cu WHERE 1 IN (SELECT id) = true", "1"),
    ("SELECT id FROM cu WHERE 1 NOT IN (SELECT id) = false", "1"),
    ("SELECT id FROM cu WHERE false = 1 + 0 IN (SELECT id) ORDER BY 1", "2 / 3"),
    ("SELECT id, 1 IN (SELECT id)::text FROM cu ORDER BY 1", "1|true / 2|false / 3|false"),
    ("SELECT id FROM cu WHERE -id IN (SELECT 0 - id WHERE v > 2)", "3"),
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
    ("UPDATE cu SET (v) = (SELECT cu.id) WHERE id < 3 RETURNING id, v", "1|1.00 / 2|2.00"),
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
    ("SELECT x.id FROM (SELECT id, g FROM pd) x WHERE x.id = ANY (ARRAY[1.6, 9]::int[]) ORDER BY 1", "2 / 9"),
    ("SELECT x.a FROM (SELECT id AS a FROM pd UNION SELECT 1.5) x WHERE x.a = '1.5'", "1.5"),
    ("SELECT x.a FROM (SELECT id AS a FROM pd UNION SELECT 1.5) x WHERE x.a = 1.5", "1.5"),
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

/// A match over an array, by its operator or its word, and an array in parentheses of its own.
const MATCHES_OVER_ARRAYS_SETUP: &[&str] = &[
    "CREATE TABLE q3 (id int primary key, a int, s text, ls text[], ci int[])",
    "INSERT INTO q3 VALUES (1, 1, 'abc', '{a%,z%}', '{1,2}'), (2, 5, 'xyz', '{b%}', '{7}'), (3, NULL, 'A-c', NULL, '{}'), (4, 9, NULL, '{%}', NULL)",
];
const MATCHES_OVER_ARRAYS: &[Answer] = &[
    ("SELECT id FROM q3 WHERE s ~ ANY ('{^a,z$}') ORDER BY 1", "1 / 2"),
    ("SELECT id FROM q3 WHERE s ~ ANY ('{^a,z$}'::text[]) ORDER BY 1", "1 / 2"),
    ("SELECT id FROM q3 WHERE s ~* ANY ('{^a}') ORDER BY 1", "1 / 3"),
    ("SELECT id FROM q3 WHERE s !~ ALL ('{^a,z$}') ORDER BY 1", "3"),
    ("SELECT id FROM q3 WHERE s !~* ALL (ARRAY['^a','z$']) ORDER BY 1", ""),
    ("SELECT id FROM q3 WHERE s ~~ ANY ('{a%,%z}') ORDER BY 1", "1 / 2"),
    ("SELECT id FROM q3 WHERE s !~~ ALL ('{a%,%z}') ORDER BY 1", "3"),
    ("SELECT id FROM q3 WHERE s ~~* ANY ('{a%,%z}') ORDER BY 1", "1 / 2 / 3"),
    ("SELECT id FROM q3 WHERE s !~~* ALL ('{a%}') ORDER BY 1", "2"),
    ("SELECT id FROM q3 WHERE s !~~ ANY ('{a%,%z}') ORDER BY 1", "1 / 2 / 3"),
    ("SELECT id FROM q3 WHERE s LIKE ANY (ARRAY['a' || '%', 'q%']) ORDER BY 1", "1"),
    ("SELECT id FROM q3 WHERE s LIKE ANY (ARRAY[lower('X') || '%', NULL]) ORDER BY 1", "2"),
    ("SELECT id FROM q3 WHERE s NOT LIKE ALL (ARRAY['a' || '%', 'x%']) ORDER BY 1", "3"),
    ("SELECT id FROM q3 WHERE s ILIKE ANY (ARRAY[left(s, 1) || '%']) ORDER BY 1", "1 / 2 / 3"),
    ("SELECT id FROM q3 WHERE a = ANY ((ARRAY[1, 9])::int[]) ORDER BY 1", "1 / 4"),
    ("SELECT id FROM q3 WHERE a = ANY ((ARRAY['1', '5'])::int[]) ORDER BY 1", "1 / 2"),
    ("SELECT id FROM q3 WHERE a = ANY (((ARRAY[1, 5])::bigint[])) ORDER BY 1", "1 / 2"),
    ("SELECT id FROM q3 WHERE a <> ALL ((ARRAY[1, 9])::int[]) ORDER BY 1", "2"),
    ("SELECT id FROM q3 WHERE a = ANY ((ARRAY[a, 9])) ORDER BY 1", "1 / 2 / 4"),
    ("SELECT id FROM q3 WHERE a > ANY ((ARRAY[1, 6])::int[]) ORDER BY 1", "2 / 4"),
    ("SELECT id FROM q3 WHERE (s)::text = ANY ((ARRAY['abc'::character varying, 'xyz'::character varying])::text[]) ORDER BY 1", "1 / 2"),
    ("SELECT id FROM q3 WHERE a = ANY (('{1,5}')::int[]) ORDER BY 1", "1 / 2"),
    // The planner has decided these before it reads the pattern.
    ("SELECT id FROM q3 WHERE '*' = '*' OR s ~ '*' ORDER BY 1", "1 / 2 / 3 / 4"),
    ("SELECT id FROM q3 WHERE id < 3 AND ('' <> '' OR a = 1 OR (1 = 0 AND s ~ '*')) ORDER BY 1", "1"),
    ("SELECT id FROM q3 WHERE a = ANY ((ci)) ORDER BY 1", "1"),
    ("SELECT id, s ~ ANY ('{^a}') AS m, s !~~ ALL ('{a%}') AS n FROM q3 ORDER BY 1", "1|t|f / 2|f|t / 3|f|t / 4|NULL|NULL"),
    ("SELECT id FROM q3 WHERE s ~ ANY ('{}') ORDER BY 1", ""),
    ("SELECT id FROM q3 WHERE s !~ ALL ('{}') ORDER BY 1", "1 / 2 / 3 / 4"),
    ("SELECT id FROM q3 WHERE s ~ ALL (ARRAY['c', NULL]) ORDER BY 1", ""),
    ("SELECT 'ab' ~ ANY ('{b}'), 'ab' LIKE ANY (ARRAY['a' || '%']), 1 = ANY ((ARRAY[1])::int[])", "t|t|t"),
    ("SELECT count(*) FILTER (WHERE s ~ ANY ('{^a}')) FROM q3", "1"),
    ("SELECT CASE WHEN s ~ ANY ('{^a}') THEN 1 ELSE 0 END FROM q3 ORDER BY id", "1 / 0 / 0 / 0"),
    ("SELECT x.id, y.id FROM q3 x JOIN q3 y ON x.s ~ ANY (ARRAY['^' || y.s]) ORDER BY 1", "1|1 / 2|2 / 3|3"),
    ("SELECT id FROM q3 WHERE NOT s ~ ANY ('{^a}') ORDER BY 1", "2 / 3"),
    ("SELECT id FROM q3 WHERE s LIKE ANY ('{\"a%\",\"x,%\"}') ORDER BY 1", "1"),
    ("UPDATE q3 SET a = 0 WHERE s ~ ANY ('{^a}') RETURNING id", "1"),
    ("DELETE FROM q3 WHERE s !~~ ALL ('{a%}') RETURNING id", "2 / 3"),
    ("SELECT id FROM q3 WHERE (s)::text ~~ 'x%'::text", ""),
];
const MATCHES_OVER_ARRAYS_REFUSED: &[Refusal] = &[
    ("SELECT id FROM q3 WHERE s ~ ANY (ARRAY['(', 'a'])", "2201B", "invalid regular expression: parentheses () not balanced"),
    // Whichever term decides a row, and with no row that reads it.
    ("SELECT id FROM q3 WHERE s ~ 'a' OR s ~ '('", "2201B", "invalid regular expression: parentheses () not balanced"),
    ("SELECT id FROM q3 WHERE id < 0 AND s ~ '('", "2201B", "invalid regular expression: parentheses () not balanced"),
];

#[tokio::test(flavor = "multi_thread")]
async fn matches_over_arrays() {
    check("matches_over_arrays", MATCHES_OVER_ARRAYS_SETUP, MATCHES_OVER_ARRAYS, MATCHES_OVER_ARRAYS_REFUSED).await;
}

/// LATERAL items: set operations and DISTINCT that read bare outer columns, DELETE ... USING, a RETURNING of every column.
const LATERAL_ITEMS_IN_EVERY_FORM_SETUP: &[&str] = &[
    "CREATE TABLE la (id int primary key, v int, k text)",
    "CREATE TABLE lb (id int primary key, aid int, w int)",
    "INSERT INTO la VALUES (1, 10, 'a'), (2, 20, 'b'), (3, NULL, 'c'), (4, 10, 'd')",
    "INSERT INTO lb VALUES (1, 1, 5), (2, 1, 7), (3, 2, 9), (4, 3, 1)",
];
const LATERAL_ITEMS_IN_EVERY_FORM: &[Answer] = &[
    ("SELECT la.id, l.v FROM la, LATERAL (SELECT DISTINCT v) l ORDER BY 1", "1|10 / 2|20 / 3|NULL / 4|10"),
    ("SELECT la.id, l.v FROM la, LATERAL (SELECT DISTINCT la.v) l ORDER BY 1", "1|10 / 2|20 / 3|NULL / 4|10"),
    ("SELECT la.id, l.* FROM la, LATERAL (SELECT DISTINCT v, k) l ORDER BY 1", "1|10|a / 2|20|b / 3|NULL|c / 4|10|d"),
    ("SELECT la.id, l.v FROM la, LATERAL (SELECT ALL v) l ORDER BY 1", "1|10 / 2|20 / 3|NULL / 4|10"),
    ("SELECT la.id, l.v FROM la, LATERAL (SELECT v) l ORDER BY 1", "1|10 / 2|20 / 3|NULL / 4|10"),
    ("SELECT la.id, l.x FROM la, LATERAL (SELECT DISTINCT v + 1 AS x) l ORDER BY 1", "1|11 / 2|21 / 3|NULL / 4|11"),
    ("SELECT la.id, l.w FROM la, LATERAL (SELECT DISTINCT w FROM lb WHERE aid = la.id) l ORDER BY 1, 2", "1|5 / 1|7 / 2|9 / 3|1"),
    ("SELECT la.id, l.x FROM la, LATERAL (SELECT v AS x UNION ALL SELECT w FROM lb WHERE aid = la.id) l ORDER BY 1, 2", "1|5 / 1|7 / 1|10 / 2|9 / 2|20 / 3|1 / 3|NULL / 4|10"),
    ("SELECT la.id, l.x FROM la, LATERAL (SELECT la.v AS x UNION ALL SELECT w FROM lb WHERE aid = la.id) l ORDER BY 1, 2", "1|5 / 1|7 / 1|10 / 2|9 / 2|20 / 3|1 / 3|NULL / 4|10"),
    ("SELECT la.id, l.x FROM la, LATERAL (SELECT w AS x FROM lb WHERE aid = v / 10 UNION SELECT v) l ORDER BY 1, 2", "1|5 / 1|7 / 1|10 / 2|9 / 2|20 / 3|NULL / 4|5 / 4|7 / 4|10"),
    ("SELECT la.id, l.x FROM la, LATERAL (SELECT v AS x UNION SELECT 10) l ORDER BY 1, 2", "1|10 / 2|10 / 2|20 / 3|10 / 3|NULL / 4|10"),
    ("SELECT la.id, l.x FROM la, LATERAL (SELECT v AS x INTERSECT SELECT 10) l ORDER BY 1, 2", "1|10 / 4|10"),
    ("SELECT la.id, l.x FROM la, LATERAL (SELECT 10 AS x EXCEPT SELECT v) l ORDER BY 1, 2", "2|10 / 3|10"),
    ("SELECT la.id, l.x FROM la LEFT JOIN LATERAL (SELECT w AS x FROM lb WHERE k = 'a' UNION ALL SELECT v FROM lb WHERE lb.id = 1) l ON true ORDER BY 1, 2", "1|1 / 1|5 / 1|7 / 1|9 / 1|10 / 2|20 / 3|NULL / 4|10"),
    ("SELECT la.id, l.x FROM la, LATERAL ((SELECT w AS x FROM lb WHERE aid = v / 10 ORDER BY w LIMIT 1) UNION ALL (SELECT v)) l ORDER BY 1, 2", "1|5 / 1|10 / 2|9 / 2|20 / 3|NULL / 4|5 / 4|10"),
    ("SELECT la.id, l.v FROM la, LATERAL (VALUES (v), (v + 1)) l(v) ORDER BY 1, 2", "1|10 / 1|11 / 2|20 / 2|21 / 3|NULL / 3|NULL / 4|10 / 4|11"),
    ("DELETE FROM la USING lb, LATERAL (SELECT lb.w + 1 AS x) l WHERE la.id = lb.aid AND l.x = 10 RETURNING la.id, l.x", "2|10"),
    ("DELETE FROM la USING lb b, LATERAL (SELECT max(c.w) AS m FROM lb c WHERE c.aid = b.aid) l WHERE la.id = b.aid AND l.m = 7 RETURNING la.id", "1"),
    ("DELETE FROM la USING lb b, LATERAL (SELECT b.w AS x) l WHERE la.id = b.aid AND l.x = 1", ""),
    ("SELECT id FROM la ORDER BY 1", "4"),
    ("DELETE FROM la USING lb b JOIN LATERAL (SELECT b.id + 3 AS x) l ON true WHERE la.id = l.x RETURNING la.id, b.id", "4|1"),
    ("UPDATE la SET v = l.x FROM lb b, LATERAL (SELECT b.w + 1 AS x) l WHERE la.id = b.id RETURNING la.id, la.v", ""),
    ("INSERT INTO la VALUES (1, 10, 'a'), (2, 20, 'b'), (3, NULL, 'c') ON CONFLICT (id) DO UPDATE SET v = excluded.v", ""),
    ("UPDATE la SET v = 1 FROM lb b, LATERAL (SELECT b.w AS x) l WHERE la.id = b.aid AND b.id > 1 RETURNING *", "1|1|a|2|1|7|7 / 2|1|b|3|2|9|9 / 3|1|c|4|3|1|1"),
    ("UPDATE la SET v = 2 FROM lb b, LATERAL (SELECT b.w AS x, 1 AS y) l WHERE la.id = b.aid AND b.id > 1 RETURNING la.id, l.*", "1|7|1 / 2|9|1 / 3|1|1"),
    ("DELETE FROM la USING lb b, LATERAL (SELECT w AS x) l WHERE la.id = b.aid AND l.x = 9 RETURNING *", "2|2|b|3|2|9|9"),
    ("SELECT x.id FROM ((SELECT id FROM lb ORDER BY id LIMIT 2) UNION ALL (SELECT w FROM lb ORDER BY w DESC LIMIT 1)) x ORDER BY 1", "1 / 2 / 9"),
    ("WITH x AS ((SELECT id FROM lb ORDER BY id LIMIT 2) UNION ALL (SELECT w FROM lb ORDER BY w DESC LIMIT 1)) SELECT * FROM x ORDER BY 1", "1 / 2 / 9"),
    ("SELECT id FROM lb WHERE id IN ((SELECT id FROM lb ORDER BY id LIMIT 2) UNION ALL (SELECT w FROM lb ORDER BY w DESC LIMIT 1)) ORDER BY 1", "1 / 2"),
    ("SELECT id FROM lb WHERE id IN (SELECT aid UNION SELECT 4) ORDER BY 1", "1 / 4"),
];
const LATERAL_ITEMS_IN_EVERY_FORM_REFUSED: &[Refusal] = &[
    ("DELETE FROM la USING lb b, LATERAL (SELECT nosuch AS x) l WHERE la.id = l.x", "42703", "column \"nosuch\" does not exist"),
];

#[tokio::test(flavor = "multi_thread")]
async fn lateral_items_in_every_form() {
    check("lateral_items_in_every_form", LATERAL_ITEMS_IN_EVERY_FORM_SETUP, LATERAL_ITEMS_IN_EVERY_FORM, LATERAL_ITEMS_IN_EVERY_FORM_REFUSED).await;
}

/// A series is made as far as a `LIMIT` reads it, and under aggregates a part at a time.
const LONG_SERIES_ARE_READ_IN_PARTS_SETUP: &[&str] = &[
    "CREATE TABLE sw (id int, v int)",
    "INSERT INTO sw VALUES (1, 1), (2, 40), (3, 90)",
];
const LONG_SERIES_ARE_READ_IN_PARTS: &[Answer] = &[
    ("SELECT g FROM generate_series(1, 10000) g LIMIT 3", "1 / 2 / 3"),
    ("SELECT g FROM generate_series(1, 1000000000000) g LIMIT 3", "1 / 2 / 3"),
    ("SELECT abs(g) + 1 AS x, 'k' FROM generate_series(5, -10000, -1) g LIMIT 2 OFFSET 7", "3|k / 4|k"),
    ("SELECT * FROM generate_series(timestamp '2026-01-31', '2099-01-01', '1 month') WITH ORDINALITY t(d, n) LIMIT 3", "2026-01-31 00:00:00|1 / 2026-02-28 00:00:00|2 / 2026-03-28 00:00:00|3"),
    ("SELECT x FROM generate_series(0.5, 10000, 0.25) x OFFSET 2 LIMIT 2", "1.00 / 1.25"),
    ("SELECT count(*) FROM generate_series(1, 100) g", "100"),
    ("SELECT count(*), count(g) AS n, sum(g), avg(g), min(g), max(g) FROM generate_series(1, 100) g", "100|100|5050|50.5000000000000000|1|100"),
    ("SELECT sum(g) AS s, avg(g * 3) AS a, max(g) - 0 AS m FROM generate_series(1::bigint, 100) g", "5050|151.5000000000000000|100"),
    ("SELECT sum(g), avg(g), max(g) FROM generate_series(1::bigint, 100, 3) g WHERE g % 2 = 0", "884|52.0000000000000000|100"),
    ("SELECT count(*), sum(g), avg(g), min(g) FROM generate_series(1, 100) g WHERE g > 500", "0|NULL|NULL|NULL"),
    ("SELECT count(*), min(d), max(d) FROM generate_series(date '2026-01-01', '2026-03-01', '1 day') d WHERE extract(dow FROM d) = 1", "8|2026-01-05 00:00:00+00|2026-02-23 00:00:00+00"),
    ("SELECT count(*), sum(n), max(g) FROM generate_series(1, 50) WITH ORDINALITY s(g, n) WHERE n > 10", "40|1220|50"),
    ("SELECT count(*), min(d) FROM generate_series(timestamp '2026-01-31', timestamp '2028-01-01', interval '1 month') d", "24|2026-01-31 00:00:00"),
    ("SELECT count(DISTINCT g % 3), sum(g) FILTER (WHERE g > 3) FROM generate_series(1, 30) g", "3|459"),
    ("SELECT sum(x), count(*) FROM generate_series(0.1, 5, 0.1) x", "127.5|50"),
    ("SELECT avg(x), min(x), max(x) FROM generate_series(0.1, 5, 0.1) x", "2.5500000000000000|0.1|5.0"),
    ("SELECT sum(g / 3) AS s, avg(g / 3) AS a, max(g + 0.001) AS m FROM generate_series(1.10, 30.7, 0.5) g WHERE g > 20", "185.9000000000000000|8.4500000000000000|30.601"),
    ("SELECT sum(g), avg(g), min(g) FROM generate_series(1.10, 30.7, 0.5) g WHERE g > 200", "NULL|NULL|NULL"),
    ("SELECT g % 3 AS k, count(*) FROM generate_series(1, 31) g GROUP BY k ORDER BY k", "0|10 / 1|11 / 2|10"),
    ("SELECT count(*), sum(sw.id) FROM generate_series(1, 60) g JOIN sw ON sw.v = g", "2|3"),
    ("SELECT (SELECT count(*) FROM generate_series(1, 40) g) + id AS c FROM sw ORDER BY id", "41 / 42 / 43"),
    ("SELECT count(*) FROM (SELECT g FROM generate_series(1, 33) g WHERE g > 3) q", "30"),
    ("SELECT * FROM generate_series('2026-01-01', timestamptz '2026-01-02', '12 hours') d", "2026-01-01 00:00:00+00 / 2026-01-01 12:00:00+00 / 2026-01-02 00:00:00+00"),
];
const LONG_SERIES_ARE_READ_IN_PARTS_REFUSED: &[Refusal] =
    &[("SELECT count(*) FROM generate_series(1, 5, 0) g", "22023", "step size cannot equal zero")];

#[tokio::test(flavor = "multi_thread")]
async fn long_series_are_read_in_parts() {
    let _small = crate::core::rql::long_series::SmallParts::new();
    check("long_series_are_read_in_parts", LONG_SERIES_ARE_READ_IN_PARTS_SETUP, LONG_SERIES_ARE_READ_IN_PARTS, LONG_SERIES_ARE_READ_IN_PARTS_REFUSED).await;
}

/// A `HAVING` with no `GROUP BY` or with a `CASE`, a query into variables after a `WITH`, and a function of one value in a `FROM` list.
const HAVING_AND_FUNCTIONS_AS_RELATIONS_SETUP: &[&str] = &[
    "CREATE TABLE h (id int, g int, v int, n text)",
    "INSERT INTO h VALUES (1, 1, 10, 'a'), (2, 1, 20, 'b'), (3, 2, 5, 'c'), (4, 2, NULL, 'd')",
    "CREATE SEQUENCE hs",
    "CREATE SEQUENCE hs2",
    "CREATE SEQUENCE hs3",
    "CREATE SEQUENCE hs4",
    "CREATE FUNCTION cp_into(k int) RETURNS text LANGUAGE plpgsql AS $$ DECLARE v int; w text; BEGIN WITH q AS (SELECT * FROM h WHERE id = k) SELECT q.v, q.n INTO v, w FROM q; RETURN v || w; END $$",
    "CREATE FUNCTION cp_into2(k int) RETURNS text LANGUAGE plpgsql AS $$ DECLARE r record; BEGIN WITH q AS (SELECT * FROM h WHERE id = k), z AS (SELECT count(*) AS c FROM q) SELECT * INTO r FROM q, z; RETURN r.n || r.c; END $$",
    "CREATE FUNCTION cp_into3(k int) RETURNS text LANGUAGE plpgsql AS $$ DECLARE v int; BEGIN WITH q AS (UPDATE h SET v = h.v + 0 WHERE id = k RETURNING h.v) SELECT q.v INTO STRICT v FROM q; RETURN v; END $$",
    "CREATE FUNCTION cp_into4(k int) RETURNS text LANGUAGE plpgsql AS $$ DECLARE v int; BEGIN WITH q AS (SELECT 5 AS x) SELECT x + k INTO v FROM q; IF FOUND THEN RETURN v; END IF; RETURN 'none'; END $$",
    "CREATE TABLE hn (id int, v int)",
    "CREATE FUNCTION cp_named(k int) RETURNS text LANGUAGE plpgsql AS $$ DECLARE v int := 77; w int; BEGIN INSERT INTO hn (id, v) VALUES (k, v); UPDATE hn SET id = id + 0, v = hn.v + 1 WHERE id = k RETURNING hn.v AS v INTO w; RETURN v || '|' || w; END $$",
];
const HAVING_AND_FUNCTIONS_AS_RELATIONS: &[Answer] = &[
    ("SELECT count(*) FROM h HAVING count(*) > 3", "4"),
    ("SELECT count(*) FROM h HAVING count(*) > 4", ""),
    ("SELECT sum(v), max(n) FROM h WHERE g = 1 HAVING min(v) = 10", "30|b"),
    ("SELECT 1 AS one FROM h HAVING count(*) > 1", "1"),
    ("SELECT 'x' AS one FROM h HAVING true", "x"),
    ("SELECT 'x' AS one FROM h HAVING false", ""),
    ("SELECT 1 AS one HAVING true", "1"),
    ("SELECT 1 AS one HAVING 1 > 2", ""),
    ("SELECT count(*) FROM h WHERE false HAVING count(*) = 0", "0"),
    ("SELECT count(*) + 1 AS c FROM h HAVING sum(v) IS NOT NULL AND max(id) = 4", "5"),
    ("SELECT count(*) AS c FROM h HAVING (SELECT max(id) FROM h) = max(id)", "4"),
    ("SELECT count(*) AS c FROM h a JOIN h b ON a.id = b.id HAVING count(b.v) = 3", "4"),
    ("SELECT g, count(*) FROM h GROUP BY g HAVING CASE WHEN g = 1 AND count(*) = 2 THEN true ELSE false END ORDER BY g", "1|2"),
    ("SELECT g FROM h GROUP BY g HAVING CASE WHEN g > 0 AND g < 2 THEN sum(v) ELSE 0 END > 5 ORDER BY g", "1"),
    ("SELECT g FROM h GROUP BY g HAVING CASE WHEN g > 0 AND g < 2 THEN sum(v) ELSE 0 END > 5 AND count(*) = 2 OR g = 2 ORDER BY g", "1 / 2"),
    ("SELECT g FROM h GROUP BY g HAVING sum(v) BETWEEN 1 AND 6 AND count(*) = 2 ORDER BY g", "2"),
    ("SELECT count(*) AS c FROM h HAVING CASE WHEN count(*) > 1 AND max(id) = 4 THEN true END", "4"),
    ("SELECT cp_into(1)", "10a"),
    ("SELECT cp_into2(2)", "b1"),
    ("SELECT cp_into3(3)", "5"),
    ("SELECT cp_into4(4)", "9"),
    ("SELECT cp_named(50)", "77|78"),
    ("SELECT h.id, x FROM h, nextval('hs') x ORDER BY h.id", "1|1 / 2|1 / 3|1 / 4|1"),
    ("SELECT x FROM nextval('hs2') x", "1"),
    ("SELECT x.x + 1 AS y, n.n FROM nextval('hs3') AS x, currval('hs3') n", "2|1"),
    ("SELECT h.id, s.v FROM h LEFT JOIN nextval('hs4') AS s(v) ON h.id = s.v ORDER BY h.id", "1|1 / 2|NULL / 3|NULL / 4|NULL"),
    ("SELECT count(*) FROM h WHERE EXISTS (SELECT 1 FROM h b HAVING count(*) > 3)", "4"),
    ("SELECT id FROM h WHERE v = (SELECT max(v) FROM h HAVING count(*) > 1)", "2"),
    ("SELECT id FROM h a WHERE 2 = (SELECT count(*) FROM h b WHERE b.g = a.g HAVING sum(b.v) > 10) ORDER BY id", "1 / 2"),
    ("SELECT * FROM (SELECT count(*) AS c FROM h HAVING count(*) > 1) q", "4"),
    ("SELECT count(*) FROM h HAVING count(*) > 1 UNION ALL SELECT 7", "4 / 7"),
    ("SELECT nextval('hs2') FROM h HAVING count(*) > 1", "2"),
    ("SELECT * FROM nextval('hs2') WITH ORDINALITY AS s(v, n)", "3|1"),
    ("SELECT x + 1 AS y FROM setval('hs', 7) x", "8"),
    ("SELECT h.id, x FROM h, upper(h.n) x ORDER BY h.id", "1|A / 2|B / 3|C / 4|D"),
];
const HAVING_AND_FUNCTIONS_AS_RELATIONS_REFUSED: &[Refusal] = &[
    ("SELECT id FROM h HAVING count(*) > 1", "42803", "must appear in the GROUP BY clause"),
    ("SELECT 1 FROM h HAVING id > 1", "42803", "must appear in the GROUP BY clause"),
    ("SELECT g FROM h GROUP BY g HAVING CASE WHEN v > 1 AND g > 0 THEN true END", "42803", "must appear in the GROUP BY clause"),
];

#[tokio::test(flavor = "multi_thread")]
async fn having_and_functions_as_relations() {
    check("having_and_functions_as_relations", HAVING_AND_FUNCTIONS_AS_RELATIONS_SETUP, HAVING_AND_FUNCTIONS_AS_RELATIONS, HAVING_AND_FUNCTIONS_AS_RELATIONS_REFUSED).await;
}

/// Correlated subqueries as operands in grouped queries, beside windows, in branches and beside a star.
const CORRELATED_SUBQUERIES_BESIDE_GROUPS_AND_WINDOWS_SETUP: &[&str] = &[
    "CREATE TABLE cu (id int, g int, v int)",
    "INSERT INTO cu VALUES (1, 1, 10), (2, 1, 20), (3, 2, 5), (4, 2, NULL)",
    "CREATE TABLE od (id int, cid int, a int)",
    "INSERT INTO od VALUES (1, 1, 7), (2, 1, 8), (3, 2, 9), (4, 4, 1)",
    "CREATE TABLE nt (id int, w int)",
    "INSERT INTO nt VALUES (1, 100), (3, 300)",
];
const CORRELATED_SUBQUERIES_BESIDE_GROUPS_AND_WINDOWS: &[Answer] = &[
    ("SELECT g, count(*) FROM cu WHERE (SELECT max(a) FROM od WHERE od.cid = cu.id) IN (SELECT a FROM od WHERE od.id = cu.id * 2) GROUP BY g ORDER BY g", "1|1"),
    ("SELECT g, count(*) FROM cu WHERE (SELECT max(a) FROM od WHERE od.cid = cu.id) IN (SELECT a FROM od) GROUP BY g ORDER BY g", "1|2 / 2|1"),
    ("SELECT g, count(*) FROM cu WHERE (SELECT max(a) FROM od) > ANY (SELECT a FROM od WHERE od.id = cu.id) GROUP BY g ORDER BY g", "1|2 / 2|1"),
    ("SELECT id FROM cu WHERE (SELECT max(a) FROM od WHERE od.cid = cu.id) IN (SELECT a FROM od WHERE od.id = cu.id * 2) UNION ALL SELECT 9 ORDER BY 1", "1 / 9"),
    ("SELECT 9 AS id UNION ALL SELECT id FROM cu WHERE (SELECT max(a) FROM od WHERE od.cid = cu.id) >= ALL (SELECT a FROM od WHERE od.cid = cu.g) ORDER BY 1", "1 / 2 / 9"),
    ("SELECT *, (SELECT max(a) FROM od WHERE od.cid = cu.id) IN (SELECT a FROM od WHERE od.id = cu.id * 2) AS x FROM cu ORDER BY id", "1|1|10|t / 2|1|20|f / 3|2|5|f / 4|2|NULL|f"),
    ("SELECT *, (SELECT max(a) FROM od WHERE od.cid = cu.id) > ANY (SELECT a FROM od WHERE od.cid = cu.g) AS x FROM cu ORDER BY id", "1|1|10|t / 2|1|20|t / 3|2|5|NULL / 4|2|NULL|f"),
    ("SELECT id FROM cu WHERE (SELECT max(a) FROM od WHERE od.cid = cu.id) + 1 IN (SELECT a + 1 FROM od WHERE od.id = cu.id * 2) ORDER BY id", "1"),
    ("SELECT id FROM cu WHERE v - (SELECT max(a) FROM od WHERE od.cid = cu.id) IN (SELECT a - 6 + cu.id FROM od WHERE od.cid = 1) ORDER BY id", "1"),
    ("SELECT id, v + (SELECT max(a) FROM od WHERE od.cid = cu.id) > ALL (SELECT a FROM od WHERE od.cid = cu.g) AS x FROM cu ORDER BY id", "1|t / 2|t / 3|NULL / 4|NULL"),
    ("SELECT g, count(*) IN (SELECT cid FROM od WHERE od.id = cu.g) AS x, rank() OVER (ORDER BY g DESC) AS r FROM cu GROUP BY g ORDER BY g", "1|f|2 / 2|f|1"),
    ("SELECT g, rank() OVER (ORDER BY count(*) DESC, g) IN (SELECT id FROM od WHERE od.cid = cu.g) AS x FROM cu GROUP BY g ORDER BY g", "1|t / 2|f"),
    ("SELECT id, sum(v) OVER (PARTITION BY g) > ANY (SELECT a FROM od WHERE od.cid = cu.id) AS x FROM cu ORDER BY id", "1|t / 2|t / 3|f / 4|t"),
    ("SELECT g, count(*) FROM cu GROUP BY g HAVING count(*) IN (SELECT id FROM od WHERE od.cid = cu.g) ORDER BY g", "1|2"),
    ("SELECT g, count(*) FROM cu GROUP BY g HAVING EXISTS (SELECT 1 FROM od WHERE od.cid = cu.g AND od.a > 8) ORDER BY g", "2|2"),
    ("SELECT g, count(*) FROM cu GROUP BY g HAVING sum(v) > (SELECT sum(a) FROM od WHERE od.cid = cu.g) OR g = 2 ORDER BY g", "1|2 / 2|2"),
    ("SELECT g, count(*) FROM cu GROUP BY g HAVING sum(v) > (SELECT sum(a) FROM od WHERE od.cid = g) ORDER BY g", "1|2"),
    ("SELECT g, count(*) FROM cu GROUP BY g HAVING NOT EXISTS (SELECT 1 FROM od WHERE od.id = cu.g AND od.a > 7) AND count(*) > 1 ORDER BY g", "1|2"),
    ("SELECT * FROM cu JOIN nt USING (id) WHERE cu.v IN (SELECT a + 3 FROM od WHERE od.cid = cu.id) ORDER BY id", "1|1|10|100"),
    ("SELECT * FROM cu NATURAL JOIN nt WHERE EXISTS (SELECT 1 FROM od WHERE od.cid = cu.id) ORDER BY id", "1|1|10|100"),
    ("SELECT *, cu.v > ANY (SELECT a FROM od WHERE od.cid = cu.id) AS x FROM cu JOIN nt USING (id) ORDER BY id", "1|1|10|100|t / 3|2|5|300|f"),
    ("SELECT *, (SELECT count(*) FROM od WHERE od.cid = id) AS n FROM cu JOIN nt USING (id) ORDER BY id", "1|1|10|100|2 / 3|2|5|300|2"),
    ("SELECT *, (SELECT max(a) FROM od WHERE od.cid = cu.id) + 1 AS n FROM nt FULL JOIN cu USING (id) ORDER BY id", "1|100|1|10|9 / 2|NULL|1|20|10 / 3|300|2|5|NULL / 4|NULL|2|NULL|2"),
    ("SELECT cu.*, (SELECT max(a) FROM od WHERE od.cid = cu.id) + 1 AS n FROM nt RIGHT JOIN cu USING (id) ORDER BY id", "1|1|10|9 / 2|1|20|10 / 3|2|5|NULL / 4|2|NULL|2"),
    ("SELECT id FROM cu WHERE id IN (SELECT cu.cid FROM od cu WHERE cu.a > 7) ORDER BY id", "1 / 2"),
    ("SELECT id FROM cu WHERE id IN (SELECT od.cid FROM od WHERE od.a > cu.v - 5 AND od.cid IN (SELECT cu.cid FROM od cu WHERE cu.a > 7)) ORDER BY id", "1"),
    ("SELECT id, (SELECT count(*) FROM od WHERE od.cid = cu.id AND od.a IN (SELECT cu.a FROM od cu WHERE cu.id > 1)) AS n FROM cu ORDER BY id", "1|1 / 2|1 / 3|0 / 4|1"),
    ("SELECT id FROM cu WHERE EXISTS (SELECT 1 FROM od, (SELECT cu.w FROM nt cu) q WHERE od.cid = cu.id AND q.w > 100) ORDER BY id", "1 / 2 / 4"),
    ("SELECT g, g IN (SELECT id FROM od WHERE od.cid = cu.g) AS e, count(*) FROM cu GROUP BY g ORDER BY g", "1|t|2 / 2|f|2"),
    ("SELECT g, coalesce((SELECT max(a) FROM od WHERE od.cid = cu.g), 0) + count(*) AS e FROM cu GROUP BY g ORDER BY (SELECT max(a) FROM od WHERE od.cid = cu.g) DESC", "2|11 / 1|10"),
    ("SELECT id, EXISTS (SELECT 1 FROM od WHERE od.cid = cu.id) AS e, sum(v) OVER (ORDER BY id) AS s FROM cu ORDER BY id", "1|t|10 / 2|t|30 / 3|f|35 / 4|t|35"),
    ("SELECT g, count(*) FROM cu WHERE (SELECT sum(a) FROM od WHERE od.cid = cu.id) > 5 GROUP BY g ORDER BY g", "1|2"),
    ("SELECT g, sum((SELECT sum(a) FROM od WHERE od.cid = cu.id)) AS s FROM cu GROUP BY g ORDER BY g", "1|24 / 2|1"),
    ("SELECT g, count(*) FROM cu WHERE (SELECT count(*) FROM od WHERE od.cid = cu.id) + 1 > 1 GROUP BY g ORDER BY g", "1|2 / 2|1"),
    ("SELECT g, count(*) FROM cu WHERE v > ANY (SELECT a FROM od WHERE od.cid = cu.id) GROUP BY g ORDER BY g", "1|2"),
    ("SELECT g, (SELECT count(*) FROM od WHERE od.cid = cu.g) AS n FROM cu GROUP BY g ORDER BY g", "1|2 / 2|1"),
    ("SELECT g, count(*) FROM cu GROUP BY g HAVING (SELECT count(*) FROM od WHERE od.cid = cu.g) > 1 ORDER BY g", "1|2"),
    ("SELECT g, count(*) FROM cu GROUP BY g HAVING count(*) = (SELECT count(*) FROM od WHERE od.cid = cu.g) ORDER BY g", "1|2"),
    ("SELECT g, count(*) FROM cu GROUP BY g HAVING g IN (SELECT cid FROM od WHERE od.cid = cu.g) ORDER BY g", "1|2 / 2|2"),
    ("SELECT id FROM cu WHERE (SELECT sum(a) FROM od WHERE od.cid = cu.id) > 5 UNION ALL SELECT 99 ORDER BY 1", "1 / 2 / 99"),
    ("SELECT id FROM cu WHERE (SELECT sum(a) FROM od WHERE od.cid = cu.id) IN (1, 9) UNION SELECT id FROM od WHERE (SELECT v FROM cu WHERE cu.id = od.cid) IN (20) ORDER BY 1", "2 / 3 / 4"),
    ("SELECT id, (SELECT count(*) FROM od WHERE od.cid = cu.id) FROM cu UNION ALL SELECT 9, 9 ORDER BY 1", "1|2 / 2|1 / 3|0 / 4|1 / 9|9"),
    ("SELECT id FROM cu WHERE v > (SELECT avg(a) FROM od WHERE od.cid = cu.id) EXCEPT SELECT 1 ORDER BY 1", "2"),
    ("SELECT *, (SELECT count(*) FROM od WHERE od.cid = cu.id) > 1 AS many FROM cu ORDER BY id", "1|1|10|t / 2|1|20|f / 3|2|5|f / 4|2|NULL|f"),
    ("SELECT *, EXISTS (SELECT 1 FROM od WHERE od.cid = cu.id) AS e FROM cu ORDER BY id", "1|1|10|t / 2|1|20|t / 3|2|5|f / 4|2|NULL|t"),
    ("SELECT *, id IN (SELECT cid FROM od WHERE od.a > cu.v) AS i FROM cu ORDER BY id", "1|1|10|f / 2|1|20|f / 3|2|5|f / 4|2|NULL|f"),
    ("SELECT *, (SELECT sum(a) FROM od WHERE od.cid = cu.id) IN (15, 9) AS i FROM cu ORDER BY id", "1|1|10|t / 2|1|20|t / 3|2|5|NULL / 4|2|NULL|f"),
    ("SELECT *, (SELECT sum(a) FROM od WHERE od.cid = cu.id) IS NULL AS i FROM cu ORDER BY id", "1|1|10|f / 2|1|20|f / 3|2|5|t / 4|2|NULL|f"),
    ("SELECT id FROM cu WHERE (SELECT sum(a) FROM od WHERE od.cid = cu.id) + 1 IN (16, 10) ORDER BY id", "1 / 2"),
    ("SELECT id FROM cu WHERE v + (SELECT sum(a) FROM od WHERE od.cid = cu.id) IN (25, 29) ORDER BY id", "1 / 2"),
    ("SELECT id FROM cu WHERE (SELECT sum(a) FROM od WHERE od.cid = cu.id) * 2 > ANY (SELECT a FROM od o2 WHERE o2.cid = cu.g) ORDER BY id", "1 / 2"),
    ("SELECT id, (SELECT sum(a) FROM od WHERE od.cid = cu.id) + v IN (SELECT 25) AS x FROM cu ORDER BY id", "1|t / 2|f / 3|NULL / 4|NULL"),
    ("SELECT id FROM cu WHERE (SELECT sum(a) FROM od WHERE od.cid = cu.id) + 1 BETWEEN 9 AND 16 ORDER BY id", "1 / 2"),
    ("SELECT g + 1 AS k, sum(v) IN (SELECT a FROM od) AS x FROM cu GROUP BY g + 1 ORDER BY k", "2|f / 3|f"),
    ("SELECT g, sum(v) > ANY (SELECT a FROM od WHERE od.cid = cu.g) AS x FROM cu GROUP BY g ORDER BY g", "1|t / 2|f"),
    ("SELECT g + 1 AS k, max(id) IN (SELECT id FROM od WHERE od.a > 7) AS x FROM cu GROUP BY g + 1 ORDER BY k", "2|t / 3|f"),
    ("SELECT id, rank() OVER (ORDER BY id) IN (SELECT id FROM od WHERE od.cid = cu.id) AS x FROM cu ORDER BY id", "1|t / 2|f / 3|f / 4|t"),
    ("SELECT id, rank() OVER (ORDER BY id DESC) AS r, (SELECT count(*) FROM od WHERE od.cid = cu.id) AS n FROM cu ORDER BY id", "1|4|2 / 2|3|1 / 3|2|0 / 4|1|1"),
    ("SELECT *, (SELECT count(*) FROM od WHERE od.cid = cu.id) AS n FROM cu JOIN nt USING (id) ORDER BY id", "1|1|10|100|2 / 3|2|5|300|0"),
    ("SELECT *, (SELECT count(*) FROM od WHERE od.cid = cu.id) AS n FROM cu NATURAL JOIN nt ORDER BY id", "1|1|10|100|2 / 3|2|5|300|0"),
    ("SELECT *, (SELECT count(*) FROM od WHERE od.cid = cu.id) AS n FROM cu LEFT JOIN nt USING (id) ORDER BY id", "1|1|10|100|2 / 2|1|20|NULL|1 / 3|2|5|300|0 / 4|2|NULL|NULL|1"),
    ("SELECT * FROM cu JOIN nt USING (id) WHERE (SELECT count(*) FROM od WHERE od.cid = cu.id) = 2", "1|1|10|100"),
    ("SELECT id, (SELECT count(*) FROM od cu WHERE cu.cid = 1) AS n FROM cu ORDER BY id", "1|2 / 2|2 / 3|2 / 4|2"),
    ("SELECT id, (SELECT (SELECT max(cu.a) FROM od cu WHERE cu.cid = od.cid) FROM od WHERE od.cid = cu.id LIMIT 1) AS n FROM cu ORDER BY id", "1|8 / 2|9 / 3|NULL / 4|1"),
    ("SELECT id FROM cu WHERE EXISTS (SELECT 1 FROM od WHERE od.cid = cu.id AND EXISTS (SELECT 1 FROM od cu WHERE cu.cid = od.cid AND cu.a > 8)) ORDER BY id", "2"),
    ("SELECT id, (SELECT sum(x.a) FROM (SELECT a FROM od cu WHERE cu.a > 7) x) AS n FROM cu ORDER BY id", "1|17 / 2|17 / 3|17 / 4|17"),
    ("SELECT id FROM cu c WHERE (SELECT count(*) FROM od JOIN (SELECT id AS k FROM nt c) q ON q.k = od.cid WHERE od.cid = c.id) > 0 ORDER BY id", "1"),
    ("SELECT id FROM cu WHERE 7 IN (SELECT a AS y FROM od WHERE od.cid = cu.id) ORDER BY id", "1"),
    ("SELECT id FROM cu WHERE v - 3 IN (SELECT a AS y FROM od WHERE od.cid = cu.id) ORDER BY id", "1"),
];
const CORRELATED_SUBQUERIES_BESIDE_GROUPS_AND_WINDOWS_REFUSED: &[Refusal] = &[
    (
        "SELECT g, count(*) FROM cu GROUP BY g HAVING sum(v) > (SELECT sum(a) FROM od WHERE od.cid = cu.v)",
        "42803",
        "subquery uses ungrouped column \"cu.v\" from outer query",
    ),
];

#[tokio::test(flavor = "multi_thread")]
async fn correlated_subqueries_beside_groups_and_windows() {
    check("correlated_subqueries_beside_groups_and_windows", CORRELATED_SUBQUERIES_BESIDE_GROUPS_AND_WINDOWS_SETUP, CORRELATED_SUBQUERIES_BESIDE_GROUPS_AND_WINDOWS, CORRELATED_SUBQUERIES_BESIDE_GROUPS_AND_WINDOWS_REFUSED).await;
}

/// The answers stay where fewer outer rows and fewer rows of a `WITH` item are read: before a `RIGHT` or `FULL` join, by a parenthesised `ON`, under a column list.
const CONDITIONS_THAT_NARROW_WHAT_A_SUBQUERY_OR_WITH_READS_SETUP: &[&str] = &[
    "CREATE TABLE ka (id int PRIMARY KEY, v int, d date, n numeric)",
    "INSERT INTO ka SELECT g, g % 7, date '2026-01-01' + g % 40, g % 9 + 0.5 FROM generate_series(1, 400) g",
    "CREATE TABLE kb (id int, a int, w int, d date)",
    "INSERT INTO kb SELECT g, g % 200, g % 11, date '2026-01-01' + g % 30 FROM generate_series(1, 600) g",
    "CREATE TABLE kc (id int, c int)",
    "INSERT INTO kc VALUES (3, 1), (5, 2), (900, 3), (NULL, 4)",
];
const CONDITIONS_THAT_NARROW_WHAT_A_SUBQUERY_OR_WITH_READS: &[Answer] = &[
    ("SELECT ka.id, (SELECT count(*) FROM kb x WHERE x.a = ka.id) AS n FROM ka RIGHT JOIN kc ON kc.id = ka.id WHERE ka.v = 5 ORDER BY 1, 2", "5|3"),
    ("SELECT ka.id, kc.c, (SELECT count(*) FROM kb x WHERE x.a = ka.id) AS n FROM ka RIGHT JOIN kc ON kc.id = ka.id WHERE ka.id IS NULL ORDER BY 1, 2", "NULL|3|0 / NULL|4|0"),
    ("SELECT ka.id, kc.c, (SELECT count(*) FROM kb x WHERE x.a = ka.id) AS n FROM ka RIGHT JOIN kc ON kc.id = ka.id WHERE ka.v = 5 OR ka.v IS NULL ORDER BY 1, 2", "5|2|3 / NULL|3|0 / NULL|4|0"),
    ("SELECT ka.id, kc.c, (SELECT max(x.w) FROM kb x WHERE x.a = ka.id) AS n FROM ka FULL JOIN kc ON kc.id = ka.id WHERE ka.id IN (3, 5, 7) ORDER BY 1, 2", "3|1|7 / 5|2|9 / 7|NULL|9"),
    ("SELECT ka.id, kc.c, (SELECT max(x.w) FROM kb x WHERE x.a = ka.id) AS n FROM ka FULL JOIN kc ON kc.id = ka.id WHERE 4 IN (4, ka.id) AND kc.c > 2 ORDER BY 1, 2", "NULL|3|NULL / NULL|4|NULL"),
    ("SELECT ka.id, kc.c, l.n FROM ka LEFT JOIN LATERAL (SELECT count(*) AS n FROM kb x WHERE x.a = ka.id) l ON true FULL JOIN kc ON kc.c = l.n WHERE ka.id BETWEEN 1 AND 3 ORDER BY 1, 2", "1|3|3 / 2|3|3 / 3|3|3"),
    ("SELECT ka.id, kb.w, (SELECT count(*) FROM kc WHERE kc.id = ka.v AND kc.c < kb.w) AS n FROM ka JOIN kb ON (ka.id = kb.a) WHERE ka.id = 3 ORDER BY 1, 2", "3|3|1 / 3|5|1 / 3|7|1"),
    ("SELECT ka.id, kb.w, (SELECT count(*) FROM kc WHERE kc.id = ka.v AND kc.c < kb.w) AS n FROM ka JOIN kb ON ((ka.id = kb.a) AND (kb.w IN (1, 2, 3))) WHERE ka.id < 9 ORDER BY 1, 2", "1|1|0 / 1|3|0 / 2|2|0 / 3|3|1 / 8|1|0"),
    ("SELECT ka.id, kb.w, (SELECT sum(kc.c) FROM kc WHERE kc.id = ka.v) AS n FROM ka JOIN kb ON (ka.id = abs(kb.a)) WHERE kb.w = 4 AND ka.id < 30 ORDER BY 1, 2", "2|4|NULL / 4|4|NULL / 11|4|NULL / 13|4|NULL / 15|4|NULL / 22|4|NULL / 24|4|1 / 26|4|2"),
    ("WITH w (k, x) AS (SELECT id, v FROM ka) SELECT x FROM w WHERE k = 7", "0"),
    ("WITH w (id, v) AS (SELECT v, id FROM ka) SELECT id, v FROM w WHERE id = 6 AND v < 20 ORDER BY v", "6|6 / 6|13"),
    ("WITH w (k) AS (SELECT a, w FROM kb) SELECT k, w FROM w WHERE k = 7 ORDER BY w", "7|0 / 7|7 / 7|9"),
    ("WITH w (k, m) AS (SELECT a, max(w) FROM kb GROUP BY a) SELECT m FROM w WHERE k = 7", "9"),
    ("WITH w (k, x) AS (SELECT id, v FROM ka UNION ALL SELECT id, w FROM kb) SELECT k, x FROM w WHERE k = 7 ORDER BY x", "7|0 / 7|7"),
    ("WITH w (k, r) AS (SELECT a, row_number() OVER (PARTITION BY a ORDER BY id) FROM kb) SELECT count(*), sum(k) FROM w WHERE r = 1", "200|19900"),
    ("WITH w (d, n) AS (SELECT d, count(*) FROM kb GROUP BY d) SELECT ka.id, w.n FROM ka JOIN w ON w.d = ka.d WHERE ka.d = '2026-01-05' AND ka.id < 90 ORDER BY 1", "4|20 / 44|20 / 84|20"),
    ("WITH w AS (SELECT d, a FROM kb) SELECT count(*) FROM w WHERE d = DATE '2026-01-05'", "20"),
    ("WITH w AS (SELECT n, id FROM ka) SELECT id FROM w WHERE n = 3.50 AND id < 40 ORDER BY id", "3 / 12 / 21 / 30 / 39"),
    ("SELECT s.d, x.n FROM (SELECT DISTINCT d FROM ka WHERE id < 4) s JOIN (SELECT d, count(*) AS n FROM kb GROUP BY d) x ON x.d = s.d ORDER BY 1", "2026-01-02|20 / 2026-01-03|20 / 2026-01-04|20"),
];
const CONDITIONS_THAT_NARROW_WHAT_A_SUBQUERY_OR_WITH_READS_REFUSED: &[Refusal] = &[];

#[tokio::test(flavor = "multi_thread")]
async fn conditions_that_narrow_what_a_subquery_or_with_reads() {
    check("conditions_that_narrow_what_a_subquery_or_with_reads", CONDITIONS_THAT_NARROW_WHAT_A_SUBQUERY_OR_WITH_READS_SETUP, CONDITIONS_THAT_NARROW_WHAT_A_SUBQUERY_OR_WITH_READS, CONDITIONS_THAT_NARROW_WHAT_A_SUBQUERY_OR_WITH_READS_REFUSED).await;
}

/// A bare name is the column of the join spelled so, where another relation has one that differs by case.
const COLUMNS_THAT_DIFFER_ONLY_BY_CASE_SETUP: &[&str] = &[
    "CREATE TABLE cx (id int, a int)",
    "INSERT INTO cx VALUES (1, 10), (2, 20)",
    "CREATE TABLE ct (\"Id\" int, b int)",
    "INSERT INTO ct VALUES (1, 100), (5, 200)",
    "CREATE TABLE cy (id int, \"A\" int)",
    "INSERT INTO cy VALUES (1, 7), (3, 8)",
];
const COLUMNS_THAT_DIFFER_ONLY_BY_CASE: &[Answer] = &[
    ("SELECT id FROM cx, ct ORDER BY id", "1 / 1 / 2 / 2"),
    ("SELECT id, b FROM cx JOIN ct ON true ORDER BY id, b", "1|100 / 1|200 / 2|100 / 2|200"),
    ("SELECT a FROM cx, cy ORDER BY a", "10 / 10 / 20 / 20"),
    ("SELECT \"A\" FROM cx, cy ORDER BY 1", "7 / 7 / 8 / 8"),
    ("SELECT a + 1 AS n, \"A\" * 2 AS m FROM cx, cy ORDER BY 1, 2", "11|14 / 11|16 / 21|14 / 21|16"),
    ("SELECT * FROM cx, ct ORDER BY id, b", "1|10|1|100 / 1|10|5|200 / 2|20|1|100 / 2|20|5|200"),
    ("SELECT * FROM cx JOIN cy USING (id) ORDER BY id", "1|10|7"),
    ("SELECT * FROM cx NATURAL JOIN cy ORDER BY id", "1|10|7"),
    ("SELECT * FROM cx NATURAL JOIN ct ORDER BY id, b", "1|10|1|100 / 1|10|5|200 / 2|20|1|100 / 2|20|5|200"),
    ("SELECT id, a, \"A\" FROM cx JOIN cy USING (id) ORDER BY id", "1|10|7"),
    ("SELECT id, count(*) FROM cx, ct GROUP BY id ORDER BY id", "1|2 / 2|2"),
    ("SELECT \"Id\", sum(a) FROM cx, ct GROUP BY \"Id\" ORDER BY \"Id\"", "1|30 / 5|30"),
    ("SELECT id FROM cx, ct WHERE id = 1 AND \"Id\" = 5", "1"),
    ("SELECT id, \"Id\" FROM cx JOIN ct ON \"Id\" = id", "1|1"),
    ("SELECT max(id), min(\"Id\") FROM cx, ct", "2|1"),
    ("SELECT max(a), min(\"A\") FROM cx JOIN cy USING (id)", "10|7"),
    ("SELECT cx.* FROM cx, ct WHERE b = 100 ORDER BY id", "1|10 / 2|20"),
    ("SELECT id FROM (SELECT id FROM cx) p, (SELECT \"Id\" FROM ct) q ORDER BY id", "1 / 1 / 2 / 2"),
    ("WITH p AS (SELECT * FROM cx), q AS (SELECT * FROM ct) SELECT id, b FROM p, q WHERE a = 10 ORDER BY b", "1|100 / 1|200"),
    ("SELECT id, (SELECT max(b) FROM ct WHERE \"Id\" = id) AS m FROM cx ORDER BY id", "1|100 / 2|NULL"),
    ("SELECT a FROM cx LEFT JOIN cy USING (id) ORDER BY a DESC", "20 / 10"),
    ("SELECT a, rank() OVER (ORDER BY a) FROM cx, cy WHERE \"A\" = 7 ORDER BY a", "10|1 / 20|2"),
];
const COLUMNS_THAT_DIFFER_ONLY_BY_CASE_REFUSED: &[Refusal] = &[
    ("SELECT * FROM cx JOIN ct USING (id)", "42703", "column \"id\" specified in USING clause does not exist in right table"),
    ("SELECT id FROM cx, cy", "42702", "is ambiguous"),
];

#[tokio::test(flavor = "multi_thread")]
async fn columns_that_differ_only_by_case() {
    check("columns_that_differ_only_by_case", COLUMNS_THAT_DIFFER_ONLY_BY_CASE_SETUP, COLUMNS_THAT_DIFFER_ONLY_BY_CASE, COLUMNS_THAT_DIFFER_ONLY_BY_CASE_REFUSED).await;
}

/// Calls that return rows: several beside one of a user's function, and beside the groups' values.
const CALLS_THAT_RETURN_ROWS_BESIDE_GROUPS_AND_EACH_OTHER_SETUP: &[&str] = &[
    "CREATE TABLE sr (id int, g int, a int)",
    "INSERT INTO sr VALUES (1, 1, 2), (2, 1, 3), (3, 2, 1), (4, 2, 4)",
    "CREATE FUNCTION sf(n int) RETURNS SETOF int LANGUAGE sql AS 'SELECT x * 10 FROM generate_series(1, n) x'",
];
const CALLS_THAT_RETURN_ROWS_BESIDE_GROUPS_AND_EACH_OTHER: &[Answer] = &[
    ("SELECT sf(2), generate_series(1, 3), sf(1)", "10|1|10 / 20|2|NULL / NULL|3|NULL"),
    ("SELECT generate_series(1, 2) AS a, sf(3) + 1 AS b, sf(1) AS c, unnest(ARRAY['x', 'y']) AS d", "1|11|10|x / 2|21|NULL|y / NULL|31|NULL|NULL"),
    ("SELECT sf(2) AS a, sf(1) AS b", "10|10 / 20|NULL"),
    ("SELECT g % 2 + generate_series(1, 2) * count(*) AS n FROM sr GROUP BY g % 2 ORDER BY max(a), 1", "3 / 5 / 2 / 4"),
    ("SELECT g + generate_series(1, 2) AS n FROM sr GROUP BY g ORDER BY 1, g", "2 / 3 / 3 / 4"),
    ("SELECT g, sum(a) + sf(2) AS n FROM sr GROUP BY g ORDER BY g, n", "1|15 / 1|25 / 2|15 / 2|25"),
    ("SELECT generate_series(1, g) AS x, generate_series(1, max(a)) AS y, g FROM sr GROUP BY g ORDER BY g, y", "1|1|1 / NULL|2|1 / NULL|3|1 / 1|1|2 / 2|2|2 / NULL|3|2 / NULL|4|2"),
    ("SELECT g, generate_series(1, 2) AS n FROM sr GROUP BY g ORDER BY sum(a) DESC, n, g", "1|1 / 2|1 / 1|2 / 2|2"),
    ("SELECT count(*) + generate_series(1, 2) AS n FROM sr", "5 / 6"),
    ("SELECT rank() OVER (ORDER BY id) * generate_series(1, 2) AS n FROM sr WHERE id < 3 ORDER BY id, n", "1 / 2 / 2 / 4"),
    ("SELECT g::text || generate_series(1, 2) AS n FROM sr GROUP BY g ORDER BY 1", "11 / 12 / 21 / 22"),
];
const CALLS_THAT_RETURN_ROWS_BESIDE_GROUPS_AND_EACH_OTHER_REFUSED: &[Refusal] = &[
    ("SELECT a + generate_series(1, 2) FROM sr GROUP BY g", "42803", "must appear in the GROUP BY clause"),
    ("SELECT CASE WHEN g = 1 THEN generate_series(1, 2) END FROM sr GROUP BY g", "0A000", "set-returning functions are not allowed in CASE"),
];

#[tokio::test(flavor = "multi_thread")]
async fn calls_that_return_rows_beside_groups_and_each_other() {
    check("calls_that_return_rows_beside_groups_and_each_other", CALLS_THAT_RETURN_ROWS_BESIDE_GROUPS_AND_EACH_OTHER_SETUP, CALLS_THAT_RETURN_ROWS_BESIDE_GROUPS_AND_EACH_OTHER, CALLS_THAT_RETURN_ROWS_BESIDE_GROUPS_AND_EACH_OTHER_REFUSED).await;
}

/// A PL/pgSQL function's rows for each row of the query around it, and in a `CREATE TABLE … AS`.
const PLPGSQL_ROWS_FOR_EACH_ROW_AROUND_THE_CALL_SETUP: &[&str] = &[
    "CREATE TABLE pt (id int, n int)",
    "INSERT INTO pt VALUES (1, 2), (2, 1), (3, 0), (4, NULL)",
    "CREATE FUNCTION pf(n int) RETURNS SETOF int LANGUAGE plpgsql AS 'BEGIN FOR i IN 1..coalesce(n, 0) LOOP RETURN NEXT i * 10; END LOOP; RETURN; END'",
    "CREATE TABLE pc AS SELECT id, x FROM pt, pf(pt.n) x",
    "CREATE TABLE pc2 AS SELECT id, pf(n) AS y FROM pt",
    "CREATE VIEW pv AS SELECT id, x FROM pt, pf(pt.n) x",
    "CREATE VIEW pv2 AS SELECT id, pf(n) AS y FROM pt",
    "CREATE VIEW pv3 AS SELECT id, x FROM pv WHERE x > 10",
];
const PLPGSQL_ROWS_FOR_EACH_ROW_AROUND_THE_CALL: &[Answer] = &[
    ("SELECT id, x FROM pt, pf(pt.n) x ORDER BY id, x", "1|10 / 1|20 / 2|10"),
    ("SELECT id, x FROM pc ORDER BY id, x", "1|10 / 1|20 / 2|10"),
    ("SELECT id, y FROM pc2 ORDER BY id, y", "1|10 / 1|20 / 2|10"),
    ("SELECT id, (SELECT sum(x) FROM pf(pt.n) x) AS s FROM pt ORDER BY id", "1|30 / 2|10 / 3|NULL / 4|NULL"),
    ("SELECT id, (SELECT count(*) FROM pt q, pf(q.n) x WHERE q.id = pt.id) AS s FROM pt ORDER BY id", "1|2 / 2|1 / 3|0 / 4|0"),
    ("SELECT id FROM pt WHERE EXISTS (SELECT 1 FROM pf(pt.n) x WHERE x > 10) ORDER BY id", "1"),
    ("SELECT id, ARRAY(SELECT x FROM pf(pt.n) x ORDER BY x DESC) AS a FROM pt ORDER BY id", "1|{20,10} / 2|{10} / 3|{} / 4|{}"),
    ("SELECT id, s FROM pt, LATERAL (SELECT max(x) AS s FROM pf(pt.n) x) l ORDER BY id", "1|20 / 2|10 / 3|NULL / 4|NULL"),
    ("SELECT id FROM pt WHERE 20 IN (SELECT x FROM pf(pt.n) x) ORDER BY id", "1"),
    ("SELECT id, (SELECT sum(x) FROM pf(id) x) AS s FROM pt ORDER BY id", "1|10 / 2|30 / 3|60 / 4|100"),
    ("SELECT id, (SELECT count(*) FROM pf(pt.n) x, pf(pt.id) y WHERE x < y) AS s FROM pt ORDER BY id", "1|0 / 2|1 / 3|0 / 4|0"),
    ("SELECT id FROM pt WHERE id > 1 AND (SELECT max(x) FROM pf(pt.id) x) = 30", "3"),
    // What is beside the call leaves none for some of the rows around it.
    ("SELECT id, (SELECT count(*) FROM pf(pt.n) x WHERE pt.id = 1) AS s FROM pt ORDER BY id", "1|2 / 2|0 / 3|0 / 4|0"),
    ("SELECT id, (SELECT count(*) FROM pt q, pf(pt.n) x WHERE q.id = pt.id AND q.id > 2) AS s FROM pt ORDER BY id", "1|0 / 2|0 / 3|0 / 4|0"),
    ("SELECT id, (SELECT count(*) FROM generate_series(1, pt.n) y, pf(pt.n) x) AS s FROM pt ORDER BY id", "1|4 / 2|1 / 3|0 / 4|0"),
    ("SELECT id, (SELECT count(*) FROM pt q LEFT JOIN pf(pt.n) x ON true WHERE q.id = pt.id) AS s FROM pt ORDER BY id", "1|2 / 2|1 / 3|1 / 4|1"),
    ("SELECT id FROM pt WHERE EXISTS (SELECT 1 FROM pt q, pf(pt.n) x WHERE q.id = pt.id AND q.id = 1) ORDER BY id", "1"),
    ("SELECT id, (SELECT count(*) FROM (SELECT pt.n AS z) q, pf(q.z) x) AS s FROM pt ORDER BY id", "1|2 / 2|1 / 3|0 / 4|0"),
    ("SELECT id, (SELECT count(*) FROM pf(pt.n) x, pf(x / 10) y) AS s FROM pt ORDER BY id", "1|3 / 2|1 / 3|0 / 4|0"),
    ("SELECT id, (SELECT count(*) FROM pf(id) x, pf(pt.id) y) AS s FROM pt ORDER BY id", "1|1 / 2|4 / 3|9 / 4|16"),
    ("SELECT id, (SELECT (SELECT count(*) FROM pf(pt.n) x) FROM pt q WHERE q.id = pt.id AND q.id > 2) AS s FROM pt ORDER BY id", "1|NULL / 2|NULL / 3|0 / 4|0"),
    ("SELECT id, (SELECT count(*) FROM pt q JOIN LATERAL pf(q.n + pt.n) x ON true WHERE q.id = pt.id AND pt.id < 3) AS s FROM pt ORDER BY id", "1|4 / 2|2 / 3|0 / 4|0"),
    ("SELECT id, x FROM pc WHERE x = 5", ""),
    ("SELECT id, x FROM pv ORDER BY id, x", "1|10 / 1|20 / 2|10"),
    ("SELECT id, y FROM pv2 ORDER BY id, y", "1|10 / 1|20 / 2|10"),
    ("SELECT id, x FROM pv3", "1|20"),
    ("SELECT pt.id, (SELECT count(*) FROM pv WHERE pv.id = pt.id) AS c FROM pt ORDER BY id", "1|2 / 2|1 / 3|0 / 4|0"),
];
const PLPGSQL_ROWS_FOR_EACH_ROW_AROUND_THE_CALL_REFUSED: &[Refusal] = &[];

/// A `character(n)` beside a query in a COALESCE keeps its blanks.
#[tokio::test(flavor = "multi_thread")]
async fn a_padded_value_beside_a_query_in_a_coalesce() {
    let setup = ["CREATE TABLE t (id int, c char(4), v text)", "INSERT INTO t VALUES (1, 'a', 'a'), (2, 'b', 'b')"];
    let cases: &[Answer] = &[
        ("SELECT coalesce((SELECT 'a'::char(3)), max(c)) FROM t", "a  "),
        ("SELECT coalesce((SELECT c FROM t WHERE id = 9), max(c)) FROM t", "b   "),
        ("SELECT coalesce((SELECT c FROM t WHERE id = 9), max(v), 'zz ') FROM t", "b"),
        ("SELECT coalesce((SELECT v FROM t WHERE id = 9), max(c)) FROM t", "b"),
        ("SELECT coalesce(max(c), (SELECT 'a'::char(3))) FROM t", "b   "),
    ];
    check("a_padded_value_beside_a_query_in_a_coalesce", &setup, cases, &[]).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn plpgsql_rows_for_each_row_around_the_call() {
    check("plpgsql_rows_for_each_row_around_the_call", PLPGSQL_ROWS_FOR_EACH_ROW_AROUND_THE_CALL_SETUP, PLPGSQL_ROWS_FOR_EACH_ROW_AROUND_THE_CALL, PLPGSQL_ROWS_FOR_EACH_ROW_AROUND_THE_CALL_REFUSED).await;
}

