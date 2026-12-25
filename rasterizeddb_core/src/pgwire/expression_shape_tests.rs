//! Expressions and query shapes in every place a statement takes one: over
//! no table, over each kind of table and over a join. Every answer and every
//! refusal here is PostgreSQL 18's. (A table's whole row is described with the
//! table's own type, `type_round_tests`.)

use super::correlated_subquery_tests::pg_rows;
use super::owner_tests::{Session, ok, send, session};
use super::param_type_tests::described;
use super::*;

/// The statement, and its rows: cells joined by `|`, rows by ` / `.
pub(super) type Answer = (&'static str, &'static str);
/// The statement, its SQLSTATE and a part of its message.
pub(super) type Refusal = (&'static str, &'static str, &'static str);
/// The statement, and its columns' types by their numbers.
type Types = (&'static str, &'static [i32]);

const T: &str = "CREATE TABLE t (id int, a int, b text, n numeric(10,2), js jsonb, d date, ok boolean, arr int[], ip inet)";
const ROWS: [&str; 4] = [
    r#"INSERT INTO t VALUES (1, 10, 'x', 1.50, '{"k":1,"a":[1,2]}', '2026-01-02', true, '{1,2,3}', '10.0.0.1/8'), (2, 20, 'y, "q"', 2.25, '{"k":2}', '2026-02-03', false, '{4}', '192.168.1.0/24'), (3, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL), (4, 10, '', 0, '[]', '2026-03-04', true, '{}', '::1')"#,
    "CREATE TABLE u (id int PRIMARY KEY, tid int, v int, w text)",
    "INSERT INTO u VALUES (1, 1, 5, 'p'), (2, 1, 6, 'q'), (3, 2, 7, 'r'), (4, 9, 8, 's')",
    "CREATE TABLE one (n int, t text)",
];

async fn fill(db: &Arc<Database>, s: &mut Session, table: &str, parts: &[&str]) {
    ok(db, s, &format!("{T}{table}")).await;
    for sql in parts.iter().chain(&ROWS) {
        ok(db, s, sql).await;
    }
    ok(db, s, "INSERT INTO one VALUES (1, 'one'), (2, 'two'), (3, 'three')").await;
}

pub(super) async fn answers(db: &Arc<Database>, s: &mut Session, cases: &[Answer]) {
    for (sql, want) in cases {
        let rows = pg_rows(db, s, sql).await;
        let got: Vec<String> = rows
            .iter()
            .map(|r| r.iter().map(|c| c.as_deref().unwrap_or("NULL")).collect::<Vec<_>>().join("|"))
            .collect();
        assert_eq!(got.join(" / "), *want, "{sql}");
    }
}

pub(super) async fn refusals(db: &Arc<Database>, s: &mut Session, cases: &[Refusal]) {
    for (sql, code, message) in cases {
        let error = send(db, s, sql).await.expect_err(sql);
        assert!(error.contains(message), "{sql}: {error}");
        assert!(error.contains(&format!("\0C{code}\0")), "{sql}: {error}");
    }
}

/// What a client that describes the statement first is told of its columns.
async fn types(db: &Arc<Database>, s: &mut Session, cases: &[Types]) {
    for (sql, want) in cases {
        let (_, columns) = described(db, s, sql).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
        let got: Vec<i32> = columns.unwrap_or_default().iter().map(|c| c.1).collect();
        assert_eq!(got, *want, "{sql}");
    }
}

/// The statements over a table of each kind.
async fn everywhere(name: &str, cases: &[Answer], refused: &[Refusal], described: &[Types]) {
    let mut kinds = vec![""];
    if cfg!(all(feature = "columnar", not(feature = "enable_long_row"))) {
        kinds.extend([" USING columnar", " USING column_only"]);
    }
    for kind in kinds {
        let db = crate::replication::test_support::in_memory_database().await;
        let mut s = session(&db);
        fill(&db, &mut s, kind, &[]).await;
        answers(&db, &mut s, cases).await;
        refusals(&db, &mut s, refused).await;
        types(&db, &mut s, described).await;
    }
    let dir = tempfile::tempdir().unwrap();
    let db = Arc::new(Database::new_named(&dir.path().to_string_lossy(), false, name).await);
    let mut s = session(&db);
    let parts = [
        "CREATE TABLE t1 PARTITION OF t FOR VALUES FROM (0) TO (2)",
        "CREATE TABLE t2 PARTITION OF t FOR VALUES FROM (2) TO (10)",
    ];
    fill(&db, &mut s, " PARTITION BY RANGE (id)", &parts).await;
    answers(&db, &mut s, cases).await;
    refusals(&db, &mut s, refused).await;
    types(&db, &mut s, described).await;
}

const BRACKETED: &[Answer] = &[
    ("SELECT n FROM one WHERE n = 1 UNION ALL SELECT ('5')", "1 / 5"),
    ("SELECT ('5') UNION ALL SELECT 1", "5 / 1"),
    ("SELECT (('5')) AS v UNION ALL SELECT 1 ORDER BY v", "1 / 5"),
    ("SELECT (NULL) UNION ALL SELECT 2", "NULL / 2"),
    ("SELECT n FROM one WHERE n = 2 UNION ALL SELECT (NULL)", "2 / NULL"),
    ("SELECT ((NULL)), 'a' UNION ALL SELECT 2, ('b')", "NULL|a / 2|b"),
    ("SELECT ('2024-01-01') UNION ALL SELECT DATE '2024-01-02'", "2024-01-01 / 2024-01-02"),
    ("SELECT ('5'), ('a') UNION ALL SELECT n, t FROM one WHERE n = 1", "5|a / 1|one"),
    ("SELECT count(*) FROM (SELECT ('1') AS n UNION SELECT n FROM one) q", "3"),
    ("SELECT ('x') UNION ALL SELECT ('y')", "x / y"),
    ("SELECT ('a)b') UNION ALL SELECT t FROM one WHERE n = 1", "a)b / one"),
    ("WITH c AS (SELECT ('7') AS n UNION ALL SELECT n FROM one) SELECT sum(n) FROM c", "13"),
    ("SELECT ('5' || '6') UNION ALL SELECT t FROM one WHERE n = 1", "56 / one"),
    ("SELECT a FROM t WHERE id = 1 UNION ALL SELECT ('5')", "10 / 5"),
];
const BRACKETED_REFUSED: &[Refusal] = &[
    ("SELECT ('x') UNION ALL SELECT 1", "22P02", "invalid input syntax for type integer: \"x\""),
    ("SELECT 1 UNION ALL SELECT '5'::text", "42804", "UNION types integer and text cannot be matched"),
];

#[tokio::test(flavor = "multi_thread")]
async fn constants_in_parentheses_take_the_type_of_the_other_branches() {
    everywhere("expression_shape_brackets", BRACKETED, BRACKETED_REFUSED, &[("SELECT (NULL) UNION ALL SELECT 2", &[23])]).await;
}

const CONSTANT_WINDOWS: &[Answer] = &[
    ("SELECT sum(1) OVER () FROM t", "4 / 4 / 4 / 4"),
    ("WITH c AS (SELECT n FROM one) SELECT sum(1) OVER () FROM c", "3 / 3 / 3"),
    ("SELECT sum(1) OVER () FROM (SELECT n FROM one) c", "3 / 3 / 3"),
    ("WITH c AS (SELECT n FROM one) SELECT max(1) OVER (), lag(1) OVER () FROM c", "1|NULL / 1|1 / 1|1"),
    ("SELECT max(-1) OVER (), sum(-1) OVER () FROM one", "-1|-3 / -1|-3 / -1|-3"),
    ("SELECT 1 FROM one UNION ALL SELECT count(*) FROM one", "1 / 1 / 1 / 3"),
];
const CONSTANT_TYPES: &[Types] = &[
    ("SELECT sum(1) OVER () FROM t", &[20]),
    ("WITH c AS (SELECT n FROM one) SELECT sum(1) OVER () FROM c", &[20]),
    ("WITH c AS (SELECT n FROM one) SELECT max(1) OVER (), first_value(1) OVER () FROM c", &[23, 23]),
    ("SELECT sum(x) FROM (SELECT 1 AS x FROM one) q", &[20]),
    ("SELECT id, 1, -1, 3000000000, 1.5 FROM t", &[23, 23, 23, 20, 1700]),
    ("SELECT count(*), 5 FROM t", &[20, 23]),
    ("SELECT (SELECT count(*) FROM one), (SELECT n FROM one LIMIT 1) FROM t", &[20, 23]),
    ("SELECT 1 FROM one UNION ALL SELECT count(*) FROM one", &[20]),
];

#[tokio::test(flavor = "multi_thread")]
async fn an_integer_constant_over_a_table_is_an_integer() {
    everywhere("expression_shape_constants", CONSTANT_WINDOWS, &[], CONSTANT_TYPES).await;
}

const NETWORKS: &[Answer] = &[
    ("SELECT inet '10.0.0.0/8' && inet '10.1.0.0/16'", "t"),
    ("SELECT '10.0.0.0/8'::inet << '10.0.0.0/8'::inet, '10.1.0.0/16'::inet << '10.0.0.0/8'::inet, '10.1.0.0/16'::inet <<= '10.0.0.0/8'::inet", "f|t|t"),
    ("SELECT '10.0.0.0/8'::inet >> '10.1.0.0/16'::inet, '10.0.0.0/8'::inet >>= '10.0.0.0/8'::inet", "t|t"),
    ("SELECT ~inet '192.168.1.6/24'", "63.87.254.249/24"),
    ("SELECT ip & inet '255.0.0.0' FROM t WHERE id < 3 ORDER BY id", "10.0.0.0 / 192.0.0.0"),
    ("SELECT ip | inet '0.0.0.255' FROM t WHERE id < 3 ORDER BY id", "10.0.0.255 / 192.168.1.255"),
    ("SELECT ~ip FROM t ORDER BY id", "245.255.255.254/8 / 63.87.254.255/24 / NULL / ffff:ffff:ffff:ffff:ffff:ffff:ffff:fffe"),
    ("SELECT ~ ip FROM t ORDER BY id", "245.255.255.254/8 / 63.87.254.255/24 / NULL / ffff:ffff:ffff:ffff:ffff:ffff:ffff:fffe"),
    ("SELECT ip + 5, ip - 1 FROM t ORDER BY id", "10.0.0.6/8|10.0.0.0/8 / 192.168.1.5/24|192.168.0.255/24 / NULL|NULL / ::6|::"),
    ("SELECT ip - inet '10.0.0.0' FROM t WHERE id = 1", "1"),
    ("SELECT 5 + ip FROM t ORDER BY id", "10.0.0.6/8 / 192.168.1.5/24 / NULL / ::6"),
    ("SELECT ip && '10.0.0.0/8' FROM t ORDER BY id", "t / f / NULL / f"),
    ("SELECT ip << '10.0.0.0/7' FROM t ORDER BY id", "t / f / NULL / f"),
    ("SELECT id FROM t WHERE ip && '10.0.0.0/8'", "1"),
    ("SELECT id FROM t WHERE ip && inet '10.0.0.0/8'", "1"),
    ("SELECT id FROM t WHERE ip << '10.0.0.0/7'", "1"),
    ("SELECT id FROM t WHERE ip <<= '10.0.0.0/8'", "1"),
    ("SELECT id FROM t WHERE ip >> '192.168.1.5'", "2"),
    ("SELECT id FROM t WHERE ip >>= '192.168.1.5'::inet", "2"),
    ("SELECT id FROM t WHERE '10.0.0.0/7' >> ip", "1"),
    ("SELECT id FROM t WHERE inet '10.0.0.0/7' >>= ip", "1"),
    ("SELECT id FROM t WHERE NOT ip && '10.0.0.0/8' ORDER BY 1", "2 / 4"),
    ("SELECT id FROM t WHERE host(~ip) = '245.255.255.254'", "1"),
    ("SELECT id FROM t WHERE ~ip = '245.255.255.254/8'", "1"),
    ("SELECT x.id, y.id FROM t x JOIN t y ON x.ip && y.ip ORDER BY 1, 2", "1|1 / 2|2 / 4|4"),
    ("SELECT x.id, y.id FROM t x JOIN u y ON y.tid = x.id WHERE x.ip << inet '10.0.0.0/7' ORDER BY 1, 2", "1|1 / 1|2"),
    ("SELECT x.id, x.ip && inet '10.0.0.0/7' FROM t x JOIN u y ON y.tid = x.id ORDER BY 1, 2", "1|t / 1|t / 2|f"),
    ("SELECT CASE WHEN ip && '10.0.0.0/8' THEN 1 ELSE 0 END FROM t ORDER BY id", "1 / 0 / 0 / 0"),
    ("SELECT ip && '10.0.0.0/8', count(*) FROM t GROUP BY 1 ORDER BY 1", "f|2 / t|1 / NULL|1"),
    ("SELECT id FROM t ORDER BY ip << '10.0.0.0/7', id", "2 / 4 / 1 / 3"),
    ("SELECT cidr '10.0.0.0/8' && cidr '10.1.0.0/16', cidr '10.0.0.0/8' >> inet '10.1.1.1'", "t|t"),
    ("SELECT id FROM t WHERE network(ip) && '10.0.0.0/8' ORDER BY 1", "1"),
    ("SELECT id FROM t WHERE '10.0.0.0/7' >> ip OR id = 3 ORDER BY 1", "1 / 3"),
    ("SELECT id FROM t WHERE NOT '10.0.0.0/7' >> ip ORDER BY 1", "2 / 4"),
    ("SELECT ~ inet '192.168.1.6'", "63.87.254.249"),
];
const NETWORKS_REFUSED: &[Refusal] = &[
    ("SELECT id FROM t WHERE (ip & '255.0.0.0') = '10.0.0.0/8'", "22023", "cannot AND inet values of different sizes"),
    ("SELECT id FROM t WHERE ip & '255.0.0.0' = '10.0.0.0/8'", "22023", "cannot AND inet values of different sizes"),
    ("SELECT inet '10.0.0.1' & inet '::1'", "22023", "cannot AND inet values of different sizes"),
    ("SELECT id FROM t WHERE ip && 'nonsense'", "22P02", r#"invalid input syntax for type inet: "nonsense""#),
    ("SELECT id FROM t WHERE ip << 'nonsense'", "22P02", r#"invalid input syntax for type inet: "nonsense""#),
];

#[tokio::test(flavor = "multi_thread")]
async fn operators_of_networks_answer_in_every_place() {
    everywhere("expression_shape_networks", NETWORKS, NETWORKS_REFUSED, &[]).await;
}

const SPELLINGS: &[Answer] = &[
    ("SELECT - a FROM t WHERE id=1", "-10"),
    ("SELECT - a AS x FROM t WHERE id=1", "-10"),
    ("SELECT - a, b FROM t WHERE id=1", "-10|x"),
    ("SELECT ~ a FROM t WHERE id=1", "-11"),
    ("SELECT 1 + - a FROM t WHERE id=1", "-9"),
    ("SELECT - (a) FROM t WHERE id=1", "-10"),
    ("SELECT + a FROM t WHERE id=1", "10"),
    ("SELECT @ a FROM t WHERE id=1", "10"),
    ("SELECT @a FROM t WHERE id=1", "10"),
    ("SELECT abs(- a) FROM t WHERE id=1", "10"),
    ("SELECT - 5 FROM t WHERE id=1", "-5"),
    ("SELECT - 5", "-5"),
    ("SELECT id FROM t WHERE - a = -10 ORDER BY 1", "1 / 4"),
    ("SELECT id FROM t WHERE @a = 10 ORDER BY 1", "1 / 4"),
    ("SELECT id FROM t WHERE a = @ -10 ORDER BY 1", "1 / 4"),
    ("SELECT id FROM t WHERE a > |/ 4 ORDER BY 1", "1 / 2 / 4"),
    ("SELECT |/ a FROM t WHERE id=1", "3.1622776601683795"),
    ("SELECT |/16.0", "4"),
    ("SELECT |/ 16 + 9", "5"),
    ("SELECT @ -5, @ -5.5, @(-3)", "5|5.5|3"),
    ("SELECT 2 + |/ 16", "6"),
    ("SELECT |/ 16 * 2", "5.656854249492381"),
    ("SELECT +(a) FROM t WHERE id=1", "10"),
    ("SELECT + a + 1 FROM t WHERE id=1", "11"),
    ("SELECT +a FROM t WHERE id=1", "10"),
    ("SELECT (- 5) FROM t WHERE id=1", "-5"),
    ("SELECT - 5 AS x FROM t WHERE id=1", "-5"),
    ("SELECT + 5 AS x FROM t WHERE id=1", "5"),
    ("SELECT - 5 + a FROM t WHERE id=1", "5"),
    ("SELECT string_agg(b,','ORDER BY id) FROM t", r#"x,y, "q","#),
    ("SELECT string_agg(b, ',' ORDER BY id) FROM t", r#"x,y, "q","#),
    ("SELECT count(*), - a FROM t GROUP BY a ORDER BY 2", "1|-20 / 2|-10 / 1|NULL"),
    ("SELECT ~ a x FROM t WHERE id=1", "-11"),
    ("SELECT - a x FROM t WHERE id=1", "-10"),
    (r#"SELECT U&'\0041b', U&'!0041' UESCAPE '!'"#, "Ab|A"),
    ("SELECT 1e3, .5, 1_000, 0x1F, 0b101, 0o17", "1000|0.5|1000|31|5|15"),
    ("SELECT id FROM t WHERE a = 0x14 OR a = 1_0 ORDER BY id", "1 / 2 / 4"),
    ("SELECT @ -5, |/16, ||/ 8, 2 + |/ 16", "5|4|2|6"),
    ("SELECT 'a'FROM one WHERE t = 'one'AND n = 1", "a"),
];
const SPELLINGS_REFUSED: &[Refusal] = &[
    ("SELECT |/ -4", "2201F", "cannot take square root of a negative number"),
    (r#"SELECT U&'\00'"#, "42601", "invalid Unicode escape"),
];

#[tokio::test(flavor = "multi_thread")]
async fn signs_prefix_operators_and_spellings_of_constants_are_read() {
    everywhere("expression_shape_spellings", SPELLINGS, SPELLINGS_REFUSED, &[]).await;
}

const CASES: &[Answer] = &[
    ("SELECT t.id FROM t LEFT JOIN u ON u.tid=t.id WHERE CASE WHEN u.v IS NULL THEN 0 ELSE 1 END = 0 ORDER BY 1", "3 / 4"),
    ("SELECT t.id FROM t LEFT JOIN u ON u.tid=t.id WHERE CASE WHEN u.v IS NOT NULL THEN 0 ELSE 1 END = 0 ORDER BY 1", "1 / 1 / 2"),
    ("SELECT t.id FROM t JOIN u ON u.tid=t.id WHERE CASE WHEN u.v IS NULL THEN 0 ELSE 1 END = 1 ORDER BY 1", "1 / 1 / 2"),
    ("SELECT t.id FROM t LEFT JOIN u ON u.tid=t.id WHERE CASE u.v WHEN 5 THEN 0 ELSE 1 END = 0 ORDER BY 1", "1"),
    ("SELECT t.id FROM t LEFT JOIN u ON u.tid=t.id WHERE CASE WHEN u.v IN (5,6) THEN 0 ELSE 1 END = 0 ORDER BY 1", "1 / 1"),
    ("SELECT t.id FROM t LEFT JOIN u ON u.tid=t.id WHERE CASE WHEN u.v BETWEEN 5 AND 6 THEN 0 ELSE 1 END = 0 ORDER BY 1", "1 / 1"),
    ("SELECT t.id FROM t LEFT JOIN u ON u.tid=t.id WHERE CASE WHEN u.w LIKE 'p%' THEN 0 ELSE 1 END = 0 ORDER BY 1", "1"),
    ("SELECT t.id FROM t LEFT JOIN u ON u.tid=t.id WHERE 0 = CASE WHEN u.v IS NULL THEN 0 ELSE 1 END ORDER BY 1", "3 / 4"),
    ("SELECT t.id FROM t LEFT JOIN u ON u.tid=t.id WHERE CASE WHEN u.v IS NULL THEN 0 ELSE 1 END IS NOT NULL ORDER BY 1", "1 / 1 / 2 / 3 / 4"),
    ("SELECT t.id FROM t LEFT JOIN u ON u.tid=t.id WHERE CASE WHEN u.v IS NULL THEN 0 ELSE 1 END IN (0, 2) ORDER BY 1", "3 / 4"),
    ("SELECT t.id FROM t LEFT JOIN u ON u.tid=t.id WHERE CASE WHEN u.v IS NULL THEN true ELSE false END ORDER BY 1", "3 / 4"),
    ("SELECT t.id FROM t LEFT JOIN u ON u.tid=t.id WHERE CASE WHEN u.v IS NULL THEN 0 ELSE 1 END = 0 AND t.id > 1 ORDER BY 1", "3 / 4"),
    ("SELECT t.id FROM t LEFT JOIN u ON u.tid=t.id WHERE CASE WHEN u.v IS NULL AND t.a = 10 THEN 0 ELSE 1 END = 0 ORDER BY 1", "4"),
    ("SELECT t.id FROM t LEFT JOIN u ON u.tid=t.id WHERE CASE WHEN u.v = 5 THEN 0 WHEN u.v IS NULL THEN 2 ELSE 1 END <> 1 ORDER BY 1", "1 / 3 / 4"),
    ("SELECT t.id FROM t LEFT JOIN u ON u.tid=t.id WHERE t.id + CASE WHEN u.v IS NULL THEN 0 ELSE 1 END = 2 ORDER BY 1", "1 / 1"),
    ("SELECT t.id FROM t LEFT JOIN u ON u.tid=t.id AND CASE WHEN u.v IS NULL THEN 0 ELSE 1 END = 1 ORDER BY 1", "1 / 1 / 2 / 3 / 4"),
    ("SELECT id FROM t WHERE CASE WHEN a IS NULL THEN 0 ELSE 1 END = 0", "3"),
    ("SELECT count(*) FILTER (WHERE CASE WHEN u.v IS NULL THEN 0 ELSE 1 END = 0) FROM t LEFT JOIN u ON u.tid=t.id", "2"),
    ("SELECT t.a FROM t LEFT JOIN u ON u.tid=t.id GROUP BY t.a HAVING CASE WHEN max(u.v) IS NULL THEN 0 ELSE 1 END = 0 ORDER BY 1", "NULL"),
    ("SELECT id, CASE WHEN a IS NULL THEN 0 ELSE 1 END = 0 FROM t ORDER BY id", "1|f / 2|f / 3|t / 4|f"),
    ("SELECT id, CASE WHEN a IS NULL THEN 0 ELSE 1 END + CASE WHEN b LIKE 'x%' THEN 1 ELSE 0 END > 1 AS x FROM t ORDER BY id", "1|t / 2|f / 3|f / 4|f"),
];

#[tokio::test(flavor = "multi_thread")]
async fn a_case_in_a_condition_is_one_operand() {
    everywhere("expression_shape_cases", CASES, &[], &[]).await;
}

const NAMES: &[Answer] = &[
    (r#"WITH c AS (SELECT 1 AS "a", 2 AS "A") SELECT "a", "A" FROM c"#, "1|2"),
    (r#"WITH c AS (SELECT 1 AS "a", 2 AS "A") SELECT * FROM c"#, "1|2"),
    (r#"SELECT "a", "A" FROM (SELECT 1 AS "a", 2 AS "A") s"#, "1|2"),
    (r#"SELECT "A" FROM (SELECT id AS "a", a AS "A" FROM t) s ORDER BY 1"#, "10 / 10 / 20 / NULL"),
    (r#"SELECT "A", "a" FROM (SELECT id AS "a", a AS "A" FROM t) s WHERE "A" = 10 ORDER BY 2"#, "10|1 / 10|4"),
    (r#"SELECT s."A" FROM (SELECT id AS "a", a AS "A" FROM t) s WHERE s."a" = 1"#, "10"),
    (r#"SELECT sum("A"), sum("a") FROM (SELECT id AS "a", a AS "A" FROM t) s"#, "40|10"),
    (r#"SELECT s."A", u.v FROM (SELECT id AS "a", a AS "A" FROM t) s JOIN u ON u.tid = s."a" ORDER BY 2"#, "10|5 / 10|6 / 20|7"),
    (r#"WITH c AS (SELECT id AS "a", a AS "A" FROM t) SELECT "A" FROM c WHERE "a" = 2"#, "20"),
    (r#"WITH c AS (SELECT id AS "a", a AS "A" FROM t) SELECT "A", count(*) FROM c GROUP BY "A" ORDER BY "A""#, "10|2 / 20|1 / NULL|1"),
    (r#"WITH c("x", "X") AS (SELECT id, a FROM t) SELECT "X", "x" FROM c ORDER BY "x""#, "10|1 / 20|2 / NULL|3 / 10|4"),
    (r#"WITH c("x", "X") AS (VALUES (1, 2)) SELECT "X", "x" FROM c"#, "2|1"),
    ("WITH c AS (SELECT 1 AS a, 2 AS b) SELECT A, B FROM c", "1|2"),
    (r#"SELECT "Id" FROM (SELECT id AS "Id" FROM t) s ORDER BY 1"#, "1 / 2 / 3 / 4"),
    (r#"WITH c AS (SELECT 1 AS "a", 2 AS "A") SELECT "A" FROM c"#, "2"),
    (r#"SELECT s."ID" FROM (SELECT t.*, a AS "ID" FROM t) s ORDER BY 1"#, "10 / 10 / 20 / NULL"),
    (r#"WITH c AS (SELECT * FROM t) SELECT s."ID", s.id FROM (SELECT *, a + 1 AS "ID" FROM c) s WHERE s.id = 2"#, "21|2"),
];

#[tokio::test(flavor = "multi_thread")]
async fn two_names_that_differ_only_by_case_are_told_apart() {
    everywhere("expression_shape_case_names", NAMES, &[], &[]).await;
}

/// One of the two is a table's own column; and a table made of such a query
/// keeps the names as they were written, or is refused.
#[tokio::test(flavor = "multi_thread")]
async fn a_tables_own_column_is_told_from_one_of_its_name_in_another_case() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    fill(&db, &mut s, "", &[]).await;
    ok(&db, &mut s, r#"CREATE TABLE x ("ID" int PRIMARY KEY, w text)"#).await;
    ok(&db, &mut s, "INSERT INTO x VALUES (71, 'one'), (72, 'two')").await;
    answers(
        &db,
        &mut s,
        &[
            (r#"SELECT s.id FROM (SELECT x."ID", one.n AS id FROM x JOIN one ON one.t = x.w) s ORDER BY 1"#, "1 / 2"),
            (r#"SELECT s."ID" FROM (SELECT one.n AS id, x."ID" FROM x JOIN one ON one.t = x.w) s ORDER BY 1"#, "71 / 72"),
            (
                r#"SELECT s."ID", s.id, x.w FROM (SELECT one.n AS id, x."ID" FROM x JOIN one ON one.t = x.w) s JOIN x ON x."ID" = s."ID" ORDER BY 1"#,
                "71|1|one / 72|2|two",
            ),
        ],
    )
    .await;
    ok(&db, &mut s, r#"CREATE TABLE made AS SELECT "A" FROM (SELECT 1 AS "a", 2 AS "A") q"#).await;
    answers(&db, &mut s, &[(r#"SELECT "A" FROM made"#, "2"), ("SELECT attname FROM pg_attribute WHERE attrelid = 'made'::regclass AND attnum = 1", "A")]).await;
    let refused = send(&db, &mut s, r#"CREATE TABLE both_of_them AS SELECT 1 AS "a", 2 AS "A""#).await.expect_err("two of one name");
    assert!(refused.contains("differ only in case"), "{refused}");
}

/// A view's two columns, which are one to a reader that takes a name in any
/// case: each keeps its values.
#[tokio::test(flavor = "multi_thread")]
async fn a_view_keeps_two_columns_whose_names_differ_only_by_case() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    fill(&db, &mut s, "", &[]).await;
    ok(&db, &mut s, r#"CREATE VIEW vv AS SELECT id AS "a", a AS "A" FROM t"#).await;
    ok(&db, &mut s, r#"CREATE VIEW listed ("x", "X") AS SELECT id, a FROM t"#).await;
    answers(
        &db,
        &mut s,
        &[
            (r#"SELECT "a", "A" FROM vv ORDER BY 1"#, "1|10 / 2|20 / 3|NULL / 4|10"),
            (r#"SELECT "A" FROM vv WHERE "a" = 2"#, "20"),
            ("SELECT * FROM vv ORDER BY 1", "1|10 / 2|20 / 3|NULL / 4|10"),
            (r#"SELECT "A" + "a" FROM vv ORDER BY "A" DESC, "a""#, "NULL / 22 / 11 / 14"),
            (r#"SELECT "X" FROM listed WHERE "x" = 2"#, "20"),
            ("SELECT column_name FROM information_schema.columns WHERE table_name = 'vv' ORDER BY ordinal_position", "a / A"),
        ],
    )
    .await;
}

const ASSIGNED: &[Answer] = &[
    ("UPDATE t SET js['z'] = '5' WHERE id = 1 RETURNING js", r#"{"a": [1, 2], "k": 1, "z": 5}"#),
    (r#"UPDATE t SET js['q']['r'] = '{"x":1}' WHERE id = 1 RETURNING js"#, r#"{"a": [1, 2], "k": 1, "q": {"r": {"x": 1}}, "z": 5}"#),
    ("UPDATE t SET js['a'][0] = '9' WHERE id = 1 RETURNING js", r#"{"a": [9, 2], "k": 1, "q": {"r": {"x": 1}}, "z": 5}"#),
    (r#"UPDATE t SET js['a'][5] = '"e"' WHERE id = 1 RETURNING js"#, r#"{"a": [9, 2, null, null, null, "e"], "k": 1, "q": {"r": {"x": 1}}, "z": 5}"#),
    (r#"UPDATE t SET js['a'][-1] = '"last"' WHERE id = 1 RETURNING js"#, r#"{"a": [9, 2, null, null, null, "last"], "k": 1, "q": {"r": {"x": 1}}, "z": 5}"#),
    ("UPDATE t SET js['n'] = '1' WHERE id = 3 RETURNING js", r#"{"n": 1}"#),
    ("UPDATE t SET js[0]['n'] = '1' WHERE id = 4 RETURNING js", r#"[{"n": 1}]"#),
    ("UPDATE t SET js[2] = '1' WHERE id = 4 RETURNING js", r#"[{"n": 1}, null, 1]"#),
    ("UPDATE t SET js['k'] = NULL WHERE id = 2 RETURNING js", r#"{"k": null}"#),
    ("UPDATE t SET js['k'] = to_jsonb(a), js['m'] = '2' WHERE id = 2 RETURNING js", r#"{"k": 20, "m": 2}"#),
    ("UPDATE t SET js['k'] = js['m'] WHERE id = 2 RETURNING js", r#"{"k": 2, "m": 2}"#),
    ("UPDATE t SET js[b] = to_jsonb(b), a = a + 1 WHERE id = 1 RETURNING js, a", r#"{"a": [9, 2, null, null, null, "last"], "k": 1, "q": {"r": {"x": 1}}, "x": "x", "z": 5}|11"#),
    ("UPDATE t SET js['v'] = (SELECT to_jsonb(max(v)) FROM u) WHERE id = 2 RETURNING js", r#"{"k": 2, "m": 2, "v": 8}"#),
    ("UPDATE t SET js['v'] = to_jsonb(u.w) FROM u WHERE u.tid = t.id AND u.id = 3 RETURNING t.js", r#"{"k": 2, "m": 2, "v": "r"}"#),
    ("UPDATE t SET arr[2] = 9 WHERE id = 1 RETURNING arr", "{1,9,3}"),
    ("UPDATE t SET arr[5] = 9 WHERE id = 1 RETURNING arr", "{1,9,3,NULL,9}"),
    ("UPDATE t SET arr[1:2] = '{7,8}' WHERE id = 1 RETURNING arr", "{7,8,3,NULL,9}"),
    ("UPDATE t SET arr[2:] = '{4,5,6,7}' WHERE id = 1 RETURNING arr", "{7,4,5,6,7}"),
    ("UPDATE t SET arr[1] = 9 WHERE id = 3 RETURNING arr", "{9}"),
    ("UPDATE t SET arr[1] = 2.6, arr[2] = a WHERE id = 1 RETURNING arr", "{3,11,5,6,7}"),
    ("UPDATE t SET (js['x'], arr[1]) = ('5', 3) WHERE id = 2 RETURNING js, arr", r#"{"k": 2, "m": 2, "v": "r", "x": 5}|{3}"#),
    ("SELECT id, js['a'][5], arr[1] FROM t ORDER BY id", r#"1|"last"|3 / 2|NULL|3 / 3|NULL|9 / 4|NULL|NULL"#),
    ("SELECT id FROM t WHERE js['m'] = '2'", "2"),
];
const ASSIGNED_REFUSED: &[Refusal] = &[
    (r#"UPDATE t SET js['a'][-9] = '"bad"' WHERE id = 1 RETURNING js"#, "22023", "path element at position 2 is out of range: -9"),
    ("UPDATE t SET js['k']['deep'] = '1' WHERE id = 1 RETURNING js", "22023", "cannot replace existing key"),
    ("UPDATE t SET js['a']['name'] = '1' WHERE id = 1 RETURNING js", "22P02", r#"path element at position 2 is not an integer: "name""#),
    ("UPDATE t SET js['k'] = 'nonsense' WHERE id = 2 RETURNING js", "22P02", "invalid input syntax for type json"),
    ("UPDATE t SET js['k'] = 5 WHERE id = 2 RETURNING js", "42804", r#"subscripted assignment to "js" requires type jsonb but expression is of type integer"#),
    ("UPDATE t SET js['k'] = b WHERE id = 2 RETURNING js", "42804", r#"subscripted assignment to "js" requires type jsonb but expression is of type text"#),
    ("UPDATE t SET js[1:2] = '5' WHERE id = 2 RETURNING js", "42804", "jsonb subscript does not support slices"),
    ("UPDATE t SET js[NULL] = '1' WHERE id = 1 RETURNING js", "22004", "jsonb subscript in assignment must not be null"),
    (r#"UPDATE t SET js = '{"k":1}', js['k'] = '1' WHERE id = 1"#, "42601", r#"multiple assignments to same column "js""#),
    ("UPDATE t SET a['k'] = 1 WHERE id = 1", "42804", "cannot subscript type integer because it does not support subscripting"),
    ("UPDATE t SET nope['k'] = '1' WHERE id = 1", "42703", r#"column "nope" of relation "t" does not exist"#),
    ("UPDATE t SET js['k'] = DEFAULT WHERE id = 1", "0A000", "cannot set an array element to DEFAULT"),
    ("UPDATE t SET arr[1] = 'q' WHERE id = 1", "22P02", r#"invalid input syntax for type integer: "q""#),
    ("UPDATE t SET arr[1:2] = '{7}' WHERE id = 1", "2202E", "source array too small"),
    ("UPDATE t SET arr[1][1] = 7 WHERE id = 1", "2202E", "wrong number of array subscripts"),
    ("UPDATE t SET arr[NULL] = 7 WHERE id = 1", "22004", "array subscript in assignment must not be null"),
    ("UPDATE t SET arr[:] = '{7}' WHERE id = 4", "2202E", "array slice subscript must provide both boundaries"),
];

/// An element of a document or an array, assigned; a column-only table keeps
/// no document.
#[tokio::test(flavor = "multi_thread")]
async fn an_update_assigns_elements_of_documents_and_arrays() {
    let mut kinds = vec![""];
    if cfg!(all(feature = "columnar", not(feature = "enable_long_row"))) {
        kinds.push(" USING columnar");
    }
    for kind in kinds {
        let db = crate::replication::test_support::in_memory_database().await;
        let mut s = session(&db);
        fill(&db, &mut s, kind, &[]).await;
        answers(&db, &mut s, ASSIGNED).await;
        refusals(&db, &mut s, ASSIGNED_REFUSED).await;
        // A client is told the element's type for its parameter.
        for (sql, want) in [
            ("UPDATE t SET js['k'] = $1, arr[1] = $2 WHERE id = 1", vec![3802, 23]),
            ("UPDATE t SET arr[1:2] = $1 WHERE js['k'] = $2", vec![1007, 3802]),
        ] {
            assert_eq!(described(&db, &mut s, sql).await.unwrap().0, want, "{sql}");
        }
        ok(&db, &mut s, "CREATE TABLE k (id int PRIMARY KEY, js jsonb)").await;
        ok(&db, &mut s, "INSERT INTO k VALUES (1, NULL)").await;
        ok(&db, &mut s, "INSERT INTO k VALUES (1, NULL) ON CONFLICT (id) DO UPDATE SET js['n'][1] = '7'").await;
        answers(&db, &mut s, &[("SELECT js FROM k", r#"{"n": [null, 7]}"#)]).await;
    }
    let dir = tempfile::tempdir().unwrap();
    let db = Arc::new(Database::new_named(&dir.path().to_string_lossy(), false, "expression_shape_assigned").await);
    let mut s = session(&db);
    let parts = [
        "CREATE TABLE t1 PARTITION OF t FOR VALUES FROM (0) TO (2)",
        "CREATE TABLE t2 PARTITION OF t FOR VALUES FROM (2) TO (10)",
    ];
    fill(&db, &mut s, " PARTITION BY RANGE (id)", &parts).await;
    answers(&db, &mut s, ASSIGNED).await;
    refusals(&db, &mut s, ASSIGNED_REFUSED).await;
}

/// A table without a key: its rows are named by all their values, whatever
/// their types, and none is written twice for the values another left it.
const UNKEYED: &[Answer] = &[
    ("INSERT INTO y1 VALUES (1), (2), (3), (3), (NULL)", ""),
    ("INSERT INTO y2 VALUES (1, '{\"a\": 1}')", ""),
    ("UPDATE y1 SET v = y1.v + 1 FROM y2 WHERE y2.k = 1 RETURNING y1.v", "2 / 3 / 4 / 4 / NULL"),
    ("SELECT v FROM y1 ORDER BY v", "2 / 3 / 4 / 4 / NULL"),
    ("UPDATE y1 SET v = 0 FROM y2 WHERE y2.k = 1 AND y1.v IS NULL", ""),
    ("SELECT v FROM y1 ORDER BY v", "0 / 2 / 3 / 4 / 4"),
    ("INSERT INTO y3 VALUES ('{\"k\": 1}', 0.1, '{1,NULL}', '10.0.0.1', 1), ('{\"k\": 1}', 0, '{}', '::1/64', 1), (NULL, NULL, NULL, NULL, 2)", ""),
    ("UPDATE y3 SET n = y3.n + y2.k, js = y2.js FROM y2 WHERE y2.k = 1", ""),
    ("SELECT * FROM y3 ORDER BY n, f", r#"{"a": 1}|0|{}|::1/64|2 / {"a": 1}|0.1|{1,NULL}|10.0.0.1|2 / {"a": 1}|NULL|NULL|NULL|3"#),
    ("DELETE FROM y3 USING y2 WHERE y3.js = y2.js AND y3.f > 0", ""),
    ("SELECT f, n FROM y3 ORDER BY n, f", "0|2 / NULL|3"),
    ("INSERT INTO y4 SELECT g FROM generate_series(1, 300) g", ""),
    ("UPDATE y4 SET v = y4.v + y2.k FROM y2 WHERE y2.k = 1", ""),
    ("SELECT count(*), count(DISTINCT v), min(v), max(v) FROM y4", "300|300|2|301"),
];

#[tokio::test(flavor = "multi_thread")]
async fn a_joined_write_names_the_rows_of_a_table_without_a_key() {
    let mut kinds = vec![""];
    if cfg!(all(feature = "columnar", not(feature = "enable_long_row"))) {
        kinds.push(" USING columnar");
    }
    for kind in kinds {
        let db = crate::replication::test_support::in_memory_database().await;
        let mut s = session(&db);
        ok(&db, &mut s, "CREATE TABLE y2 (k int, js jsonb)").await;
        for table in ["y1 (v int)", "y3 (js jsonb, f float8, a int[], ip inet, n int)", "y4 (v int)"] {
            ok(&db, &mut s, &format!("CREATE TABLE {table}{kind}")).await;
        }
        answers(&db, &mut s, UNKEYED).await;
    }
}

const TESTED: &[Answer] = &[
    ("SELECT id FROM t WHERE id = ANY (SELECT max(u.id) FROM u WHERE u.tid = t.id GROUP BY u.tid) ORDER BY 1", ""),
    ("SELECT id FROM t WHERE a > ALL (SELECT sum(u.v) FROM u WHERE u.tid = t.id GROUP BY u.w) ORDER BY 1", "1 / 2 / 3 / 4"),
    ("SELECT id FROM t WHERE a > ANY (SELECT u.v FROM u WHERE u.tid = t.id ORDER BY u.v LIMIT 1) ORDER BY 1", "1 / 2"),
    ("SELECT id FROM t WHERE id IN (SELECT u.tid FROM u WHERE u.tid = t.id GROUP BY u.tid HAVING count(*) > 1) ORDER BY 1", "1"),
    ("SELECT id FROM t WHERE id NOT IN (SELECT u.tid FROM u WHERE u.tid = t.id GROUP BY u.tid HAVING count(*) > 1) ORDER BY 1", "2 / 3 / 4"),
    ("SELECT id FROM t WHERE EXISTS (SELECT u.tid FROM u WHERE u.tid = t.id GROUP BY u.tid HAVING count(*) > 1) ORDER BY 1", "1"),
    ("SELECT id FROM t WHERE NOT EXISTS (SELECT 1 FROM u WHERE u.tid = t.id GROUP BY u.tid HAVING count(*) > 1) ORDER BY 1", "2 / 3 / 4"),
    ("SELECT id FROM t WHERE EXISTS (SELECT 1 FROM u WHERE u.tid = t.id HAVING count(*) > 1) ORDER BY 1", "1"),
    ("SELECT id FROM t WHERE EXISTS (SELECT 1 FROM u WHERE u.tid = t.id HAVING count(*) = 0) ORDER BY 1", "3 / 4"),
    ("SELECT id FROM t WHERE id IN (SELECT DISTINCT u.tid FROM u WHERE u.tid = t.id) ORDER BY 1", "1 / 2"),
    ("SELECT id FROM t WHERE id = ANY (SELECT DISTINCT u.id FROM u WHERE u.tid = t.id) ORDER BY 1", "1"),
    ("SELECT id FROM t WHERE id IN (SELECT u.id FROM u WHERE u.tid = t.id ORDER BY u.v DESC LIMIT 1) ORDER BY 1", ""),
    ("SELECT id FROM t WHERE id IN (SELECT u.id FROM u WHERE u.tid = t.id ORDER BY u.v LIMIT 1 OFFSET 1) ORDER BY 1", ""),
    ("SELECT id FROM t WHERE a <= ALL (SELECT u.v FROM u WHERE u.tid = t.id ORDER BY u.v LIMIT 1) ORDER BY 1", "3 / 4"),
    ("SELECT id FROM t WHERE EXISTS (SELECT 1 FROM u WHERE u.tid = t.id LIMIT 1) ORDER BY 1", "1 / 2"),
    ("SELECT id FROM t WHERE EXISTS (SELECT 1 FROM u WHERE u.tid = t.id LIMIT 0) ORDER BY 1", ""),
    ("SELECT id FROM t WHERE EXISTS (SELECT 1 FROM u WHERE u.tid = t.id OFFSET 1) ORDER BY 1", "1"),
    ("SELECT id FROM t WHERE EXISTS (SELECT DISTINCT u.w FROM u WHERE u.tid = t.id ORDER BY u.w) ORDER BY 1", "1 / 2"),
    ("SELECT id, a > ALL (SELECT sum(u.v) FROM u WHERE u.tid = t.id GROUP BY u.w) FROM t ORDER BY 1", "1|t / 2|t / 3|t / 4|t"),
    ("SELECT id, id IN (SELECT u.tid FROM u WHERE u.tid = t.id GROUP BY u.tid HAVING count(*) > 1) FROM t ORDER BY 1", "1|t / 2|f / 3|f / 4|f"),
    ("SELECT id, EXISTS (SELECT 1 FROM u WHERE u.tid = t.id GROUP BY u.tid HAVING sum(v) > 7) FROM t ORDER BY 1", "1|t / 2|f / 3|f / 4|f"),
    ("SELECT id, a = ANY (SELECT max(u.v) + 4 FROM u WHERE u.tid = t.id) FROM t ORDER BY 1", "1|t / 2|f / 3|NULL / 4|NULL"),
    ("SELECT id FROM t WHERE a = ANY (SELECT max(u.v) + 4 FROM u WHERE u.tid = t.id) ORDER BY 1", "1"),
    ("SELECT id FROM t WHERE a < ALL (SELECT max(u.v) FROM u WHERE u.tid = t.id) ORDER BY 1", ""),
    ("SELECT id FROM t WHERE a > ALL (SELECT max(u.v) FROM u WHERE u.tid > t.id GROUP BY u.tid) ORDER BY 1", "1 / 2 / 4"),
    ("SELECT id FROM t WHERE a > SOME (SELECT count(*) FROM u WHERE u.id > t.id GROUP BY u.tid ORDER BY 1 LIMIT 1) ORDER BY 1", "1 / 2"),
    ("SELECT id FROM t x WHERE id IN (SELECT max(u.id) FROM u WHERE u.id <= x.id) ORDER BY 1", "1 / 2 / 3 / 4"),
    ("SELECT id FROM t WHERE (id, a) IN (SELECT u.tid, max(u.v) + 4 FROM u WHERE u.tid = t.id GROUP BY u.tid) ORDER BY 1", "1"),
    ("SELECT u.id FROM u JOIN t ON t.id = u.tid WHERE u.v >= ALL (SELECT max(k.v) FROM u k WHERE k.tid = u.tid GROUP BY k.tid) ORDER BY 1", "2 / 3"),
    ("SELECT u.id FROM u JOIN t ON t.id = u.tid WHERE u.id IN (SELECT k.id FROM u k WHERE k.tid = t.id ORDER BY k.v DESC LIMIT 1) ORDER BY 1", "2 / 3"),
    ("SELECT id FROM t WHERE (SELECT count(*) = 0 FROM u WHERE u.tid = t.id) ORDER BY 1", "3 / 4"),
    ("SELECT id FROM t WHERE EXISTS (SELECT u.id FROM u WHERE u.tid = t.id UNION SELECT 9 WHERE t.id = 4) ORDER BY 1", "1 / 2 / 4"),
    ("SELECT id FROM t WHERE id IN (SELECT u.id FROM u WHERE u.tid = t.id UNION ALL SELECT u.tid FROM u WHERE u.tid = t.id) ORDER BY 1", "1 / 2"),
    ("SELECT id FROM t WHERE a > ALL (SELECT u.v FROM u WHERE u.tid = t.id) ORDER BY 1", "1 / 2 / 3 / 4"),
    ("SELECT id FROM t WHERE a <> ANY (SELECT DISTINCT u.v FROM u WHERE u.tid = t.id) ORDER BY 1", "1 / 2"),
    ("SELECT id FROM t WHERE a > ALL (SELECT u.v FROM u WHERE u.tid = t.id ORDER BY u.v) ORDER BY 1", "1 / 2 / 3 / 4"),
    ("SELECT id FROM t WHERE a > ALL (SELECT DISTINCT u.v FROM u WHERE u.tid = t.id ORDER BY u.v) ORDER BY 1", "1 / 2 / 3 / 4"),
    ("SELECT id FROM t WHERE id IN (SELECT rank() OVER (ORDER BY u.v) FROM u WHERE u.tid = t.id) ORDER BY 1", "1"),
    ("SELECT id FROM t WHERE id IN (SELECT DISTINCT ON (u.tid) u.id FROM u WHERE u.tid = t.id ORDER BY u.tid, u.v) ORDER BY 1", "1"),
    ("SELECT t.a, count(*) FROM t GROUP BY t.a HAVING t.a > ALL (SELECT max(u.v) FROM u WHERE u.v < t.a GROUP BY u.tid) ORDER BY 1", "10|2 / 20|1 / NULL|1"),
    ("SELECT id FROM t ORDER BY id IN (SELECT u.tid FROM u WHERE u.tid = t.id GROUP BY u.tid HAVING count(*) > 1), id", "2 / 3 / 4 / 1"),
    ("SELECT id FROM t WHERE id = ANY (SELECT u.tid FROM u WHERE u.tid = t.id GROUP BY u.tid) AND EXISTS (SELECT 1 FROM u WHERE u.id = t.id GROUP BY u.v) ORDER BY 1", "1 / 2"),
    ("SELECT id FROM t WHERE EXISTS (SELECT count(*) FROM u WHERE u.tid = t.id) ORDER BY 1", "1 / 2 / 3 / 4"),
    ("SELECT id FROM t WHERE NOT EXISTS (SELECT max(u.v) FROM u WHERE u.tid = t.id) ORDER BY 1", ""),
    ("SELECT id FROM t WHERE EXISTS (SELECT count(*) FROM u WHERE u.tid = t.id) OR a = 5 ORDER BY 1", "1 / 2 / 3 / 4"),
    ("SELECT id FROM t WHERE EXISTS (SELECT 1 FROM u WHERE u.tid = t.id OFFSET 2) ORDER BY 1", ""),
    ("SELECT id FROM t WHERE EXISTS (SELECT 1 FROM u WHERE u.tid = t.id LIMIT 1 OFFSET 1) OR a = 5 ORDER BY 1", "1"),
    ("SELECT id FROM t WHERE EXISTS (SELECT count(*) FROM u) ORDER BY 1", "1 / 2 / 3 / 4"),
    ("SELECT id FROM t WHERE EXISTS (SELECT count(*) FROM u WHERE v > 100) ORDER BY 1", "1 / 2 / 3 / 4"),
    ("SELECT id FROM t WHERE EXISTS (SELECT sum(v) FROM u WHERE v > 100 HAVING count(*) > 0) ORDER BY 1", ""),
    ("SELECT id FROM t WHERE NOT EXISTS (SELECT sum(v) FROM u WHERE v > 100) ORDER BY 1", ""),
    ("SELECT id FROM t WHERE a > ALL (SELECT u.v FROM u WHERE u.tid = t.id ORDER BY 1 LIMIT ALL) ORDER BY 1", "1 / 2 / 3 / 4"),
    ("SELECT id FROM t WHERE EXISTS (SELECT v, v FROM u WHERE tid = t.id GROUP BY v) ORDER BY 1", "1 / 2"),
    ("SELECT id FROM t WHERE a NOT IN (SELECT max(v) FROM u WHERE tid = t.id GROUP BY w) ORDER BY 1", "1 / 2 / 3 / 4"),
];

#[tokio::test(flavor = "multi_thread")]
async fn a_test_of_a_correlated_subquery_may_group_and_limit_its_rows() {
    everywhere("expression_shape_tested", TESTED, &[], &[]).await;
}

/// The same in the condition of a write, and the names the columns have.
#[tokio::test(flavor = "multi_thread")]
async fn a_write_tests_a_correlated_subquery_that_groups() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    fill(&db, &mut s, "", &[]).await;
    let sql = "SELECT id IN (SELECT max(v) FROM u WHERE u.tid = t.id), EXISTS (SELECT 1 FROM u WHERE u.tid = t.id GROUP BY v) FROM t";
    let (_, columns) = described(&db, &mut s, sql).await.unwrap();
    assert_eq!(columns.unwrap(), vec![("?column?".to_string(), 16), ("exists".to_string(), 16)]);
    ok(&db, &mut s, "DELETE FROM u WHERE v > ALL (SELECT sum(k.v) FROM u k WHERE k.tid = u.tid GROUP BY k.tid)").await;
    ok(&db, &mut s, "UPDATE u SET w = 'z' WHERE v >= ALL (SELECT max(k.v) FROM u k WHERE k.tid = u.tid GROUP BY k.tid)").await;
    answers(&db, &mut s, &[("SELECT id, w FROM u ORDER BY id", "1|p / 2|z / 3|z / 4|z")]).await;
    ok(&db, &mut s, "DELETE FROM u WHERE id IN (SELECT k.id FROM u k WHERE k.tid = u.tid ORDER BY k.v DESC LIMIT 1)").await;
    answers(&db, &mut s, &[("SELECT id FROM u ORDER BY id", "1")]).await;
    ok(&db, &mut s, "UPDATE u SET w = 'h' WHERE EXISTS (SELECT max(k.id) FROM u k WHERE k.tid = u.tid HAVING count(*) = 1)").await;
    answers(&db, &mut s, &[("SELECT id, w FROM u ORDER BY id", "1|h")]).await;
}

const COLLECTED: &[Answer] = &[
    ("SELECT id, json_agg(u) OVER (PARTITION BY tid ORDER BY id) FROM u ORDER BY id", r#"1|[{"id":1,"tid":1,"v":5,"w":"p"}] / 2|[{"id":1,"tid":1,"v":5,"w":"p"}, 
 {"id":2,"tid":1,"v":6,"w":"q"}] / 3|[{"id":3,"tid":2,"v":7,"w":"r"}] / 4|[{"id":4,"tid":9,"v":8,"w":"s"}]"#),
    ("SELECT id, jsonb_agg(u) OVER (ORDER BY id) FROM u ORDER BY id", r#"1|[{"v": 5, "w": "p", "id": 1, "tid": 1}] / 2|[{"v": 5, "w": "p", "id": 1, "tid": 1}, {"v": 6, "w": "q", "id": 2, "tid": 1}] / 3|[{"v": 5, "w": "p", "id": 1, "tid": 1}, {"v": 6, "w": "q", "id": 2, "tid": 1}, {"v": 7, "w": "r", "id": 3, "tid": 2}] / 4|[{"v": 5, "w": "p", "id": 1, "tid": 1}, {"v": 6, "w": "q", "id": 2, "tid": 1}, {"v": 7, "w": "r", "id": 3, "tid": 2}, {"v": 8, "w": "s", "id": 4, "tid": 9}]"#),
    ("SELECT id, array_agg(v) OVER (ORDER BY id) FROM u ORDER BY id", "1|{5} / 2|{5,6} / 3|{5,6,7} / 4|{5,6,7,8}"),
    ("SELECT id, array_agg(w) OVER (PARTITION BY tid) FROM u ORDER BY id", "1|{p,q} / 2|{p,q} / 3|{r} / 4|{s}"),
    ("SELECT id, array_agg(a) OVER (ORDER BY id) FROM t ORDER BY id", "1|{10} / 2|{10,20} / 3|{10,20,NULL} / 4|{10,20,NULL,10}"),
    ("SELECT id, array_agg(n) OVER (ORDER BY id ROWS 1 PRECEDING) FROM t ORDER BY id", "1|{1.50} / 2|{1.50,2.25} / 3|{2.25,NULL} / 4|{NULL,0.00}"),
    ("SELECT id, array_agg(ok) OVER (ORDER BY id DESC) FROM t ORDER BY id", "1|{t,NULL,f,t} / 2|{t,NULL,f} / 3|{t,NULL} / 4|{t}"),
    ("SELECT id, array_agg(d) OVER (ORDER BY id) FROM t ORDER BY id", "1|{2026-01-02} / 2|{2026-01-02,2026-02-03} / 3|{2026-01-02,2026-02-03,NULL} / 4|{2026-01-02,2026-02-03,NULL,2026-03-04}"),
    ("SELECT id, json_agg(v) OVER (ORDER BY id) FROM u ORDER BY id", "1|[5] / 2|[5, 6] / 3|[5, 6, 7] / 4|[5, 6, 7, 8]"),
    ("SELECT id, json_agg(n) OVER (ORDER BY id) FROM t ORDER BY id", "1|[1.50] / 2|[1.50, 2.25] / 3|[1.50, 2.25, null] / 4|[1.50, 2.25, null, 0.00]"),
    ("SELECT id, jsonb_agg(w) OVER (ORDER BY id) FROM u ORDER BY id", r#"1|["p"] / 2|["p", "q"] / 3|["p", "q", "r"] / 4|["p", "q", "r", "s"]"#),
    ("SELECT id, string_agg(w, ',') OVER (ORDER BY id) FROM u ORDER BY id", "1|p / 2|p,q / 3|p,q,r / 4|p,q,r,s"),
    ("SELECT id, string_agg(w || '!', NULL) OVER (ORDER BY id DESC) FROM u ORDER BY id", "1|s!r!q!p! / 2|s!r!q! / 3|s!r! / 4|s!"),
    ("SELECT id, array_agg(v + 1) OVER (PARTITION BY tid ORDER BY id DESC) FROM u ORDER BY id", "1|{7,6} / 2|{7} / 3|{8} / 4|{9}"),
    ("SELECT id, array_agg(v) FILTER (WHERE v > 5) OVER (ORDER BY id) FROM u ORDER BY id", "1|NULL / 2|{6} / 3|{6,7} / 4|{6,7,8}"),
    ("SELECT id, json_object_agg(w, v) OVER (ORDER BY id) FROM u ORDER BY id", r#"1|{ "p" : 5 } / 2|{ "p" : 5, "q" : 6 } / 3|{ "p" : 5, "q" : 6, "r" : 7 } / 4|{ "p" : 5, "q" : 6, "r" : 7, "s" : 8 }"#),
    ("SELECT id, jsonb_object_agg(w, v) OVER (PARTITION BY tid) FROM u ORDER BY id", r#"1|{"p": 5, "q": 6} / 2|{"p": 5, "q": 6} / 3|{"r": 7} / 4|{"s": 8}"#),
    ("SELECT u.id, array_agg(t.b) OVER (ORDER BY u.id) FROM u JOIN t ON t.id = u.tid ORDER BY 1", r#"1|{x} / 2|{x,x} / 3|{x,x,"y, \"q\""}"#),
    ("SELECT u.id, json_agg(k) OVER (ORDER BY u.id) FROM u LEFT JOIN (SELECT id, a FROM t) k ON k.id = u.tid ORDER BY 1", r#"1|[{"id":1,"a":10}] / 2|[{"id":1,"a":10}, 
 {"id":1,"a":10}] / 3|[{"id":1,"a":10}, 
 {"id":1,"a":10}, 
 {"id":2,"a":20}] / 4|[{"id":1,"a":10}, 
 {"id":1,"a":10}, 
 {"id":2,"a":20}, null]"#),
    ("SELECT id, (array_agg(v) OVER (ORDER BY id))[1] + 1, array_length(array_agg(v) OVER (ORDER BY id), 1) FROM u ORDER BY id", "1|6|1 / 2|6|2 / 3|6|3 / 4|6|4"),
    ("SELECT id, array_agg(v) OVER w, count(*) OVER w FROM u WINDOW w AS (ORDER BY id ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING EXCLUDE CURRENT ROW) ORDER BY id", "1|{6}|1 / 2|{5,7}|2 / 3|{6,8}|2 / 4|{7}|1"),
    ("SELECT id, array_agg(v) OVER (ORDER BY id ROWS BETWEEN 2 PRECEDING AND 1 PRECEDING) FROM u ORDER BY id", "1|NULL / 2|{5} / 3|{5,6} / 4|{6,7}"),
    ("SELECT id, array_agg(v) OVER (ORDER BY id ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING) FROM u ORDER BY id", "1|{5,6,7,8} / 2|{6,7,8} / 3|{7,8} / 4|{8}"),
    ("SELECT tid, array_agg(sum(v)) OVER (ORDER BY tid) FROM u GROUP BY tid ORDER BY tid", "1|{11} / 2|{11,7} / 9|{11,7,8}"),
    ("SELECT id, stddev(v) OVER (ORDER BY id), var_pop(v) OVER (ORDER BY id ROWS 1 PRECEDING) FROM u ORDER BY id", "1|NULL|0 / 2|0.70710678118654752440|0.25000000000000000000 / 3|1.00000000000000000000|0.25000000000000000000 / 4|1.2909944487358056|0.25000000000000000000"),
    ("SELECT id, variance(v) OVER (ORDER BY id) + 1 FROM u ORDER BY id", "1|NULL / 2|1.50000000000000000000 / 3|2.00000000000000000000 / 4|2.6666666666666667"),
    ("SELECT id, bit_or(v) OVER (ORDER BY id ROWS 1 PRECEDING), bit_and(v) OVER (), bit_xor(v) OVER (ORDER BY id) FROM u ORDER BY id", "1|5|0|5 / 2|7|0|3 / 3|7|0|4 / 4|15|0|12"),
    ("SELECT id, any_value(w) OVER (PARTITION BY tid ORDER BY id) FROM u ORDER BY id", "1|p / 2|p / 3|r / 4|s"),
    ("SELECT id, corr(v, id) OVER (ORDER BY id ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) FROM u ORDER BY id", "1|NULL / 2|1 / 3|1 / 4|1"),
    ("SELECT id, json_agg_strict(a) OVER (ORDER BY id) FROM t ORDER BY id", "1|[10] / 2|[10, 20] / 3|[10, 20] / 4|[10, 20, 10]"),
    ("SELECT id FROM u ORDER BY array_agg(v) OVER (ORDER BY id DESC) DESC, id", "1 / 2 / 3 / 4"),
];
const COLLECTED_REFUSED: &[Refusal] = &[
    ("SELECT id, array_agg(DISTINCT v) OVER () FROM u", "0A000", "DISTINCT is not implemented for window functions"),
    ("SELECT id, array_agg(v ORDER BY v) OVER () FROM u ORDER BY 1", "0A000", "aggregate ORDER BY is not implemented for window functions"),
    ("SELECT id, percentile_cont(0.5) WITHIN GROUP (ORDER BY v) OVER () FROM u", "0A000", "OVER is not supported for ordered-set aggregate percentile_cont"),
    ("SELECT id, string_agg(v, ',') OVER () FROM u", "42883", "function string_agg(integer, unknown) does not exist"),
];

const WINDOW_TYPES: &[Types] = &[
    ("SELECT array_agg(v) OVER (), json_agg(u) OVER (), jsonb_agg(v) OVER (), string_agg(w, ',') OVER () FROM u", &[1007, 114, 3802, 25]),
    ("SELECT ARRAY(SELECT id FROM u ORDER BY id), ARRAY(SELECT w FROM u), ARRAY(SELECT id FROM u WHERE id > 99)", &[1007, 1009, 1007]),
    ("SELECT (SELECT array_agg(id) FROM u WHERE id > 99), (SELECT array_agg(w) FROM u WHERE id > 99)", &[1007, 1009]),
    ("SELECT stddev(v) OVER (), bit_or(v) OVER (), any_value(w) OVER (), array_agg(n) OVER () FROM u, t", &[1700, 23, 25, 1231]),
];

#[tokio::test(flavor = "multi_thread")]
async fn lists_and_other_aggregates_are_made_over_a_window() {
    everywhere("expression_shape_windowed", COLLECTED, COLLECTED_REFUSED, WINDOW_TYPES).await;
}

const ROW_VALUES: &[Answer] = &[
    ("SELECT ROW(1, 'a')", "(1,a)"),
    ("SELECT (1, 'a')", "(1,a)"),
    ("SELECT ROW(a, b) FROM t ORDER BY id", r#"(10,x) / (20,"y, ""q""") / (,) / (10,"")"#),
    ("SELECT (a, b) FROM t ORDER BY id", r#"(10,x) / (20,"y, ""q""") / (,) / (10,"")"#),
    ("SELECT id, (a, b) AS p, n FROM t ORDER BY id", r#"1|(10,x)|1.50 / 2|(20,"y, ""q""")|2.25 / 3|(,)|NULL / 4|(10,"")|0.00"#),
    ("SELECT ROW(t.a, u.v) FROM t JOIN u ON u.tid = t.id ORDER BY u.id", "(10,5) / (10,6) / (20,7)"),
    ("SELECT ROW()", "()"),
    ("SELECT ROW(1)", "(1)"),
    ("SELECT ROW(NULL, NULL)", "(,)"),
    ("SELECT ROW(NULL, NULL) IS NULL", "t"),
    ("SELECT ROW(1, NULL) IS NULL, ROW(1, NULL) IS NOT NULL, ROW(1,2) IS NOT NULL", "f|f|t"),
    ("SELECT row_to_json(ROW(1,'a'))", r#"{"f1":1,"f2":"a"}"#),
    ("SELECT row_to_json(ROW(a, b)) FROM t ORDER BY id", r#"{"f1":10,"f2":"x"} / {"f1":20,"f2":"y, \"q\""} / {"f1":null,"f2":null} / {"f1":10,"f2":""}"#),
    ("SELECT to_jsonb(ROW(a, b)) FROM t ORDER BY id", r#"{"f1": 10, "f2": "x"} / {"f1": 20, "f2": "y, \"q\""} / {"f1": null, "f2": null} / {"f1": 10, "f2": ""}"#),
    ("SELECT to_json((a, b)) FROM t ORDER BY id", r#"{"f1":10,"f2":"x"} / {"f1":20,"f2":"y, \"q\""} / {"f1":null,"f2":null} / {"f1":10,"f2":""}"#),
    ("SELECT json_agg(ROW(a, b) ORDER BY id) FROM t", r#"[{"f1":10,"f2":"x"}, 
 {"f1":20,"f2":"y, \"q\""}, 
 {"f1":null,"f2":null}, 
 {"f1":10,"f2":""}]"#),
    ("SELECT jsonb_agg((a, b) ORDER BY id) FROM t", r#"[{"f1": 10, "f2": "x"}, {"f1": 20, "f2": "y, \"q\""}, {"f1": null, "f2": null}, {"f1": 10, "f2": ""}]"#),
    ("SELECT array_agg(ROW(a, b) ORDER BY id) FROM t", r#"{"(10,x)","(20,\"y, \"\"q\"\"\")","(,)","(10,\"\")"}"#),
    ("SELECT count(ROW(a, b)) FROM t", "4"),
    ("SELECT count(DISTINCT (a, b)) FROM t", "4"),
    ("SELECT count(DISTINCT ROW(a, ok)) FROM t", "3"),
    ("SELECT ROW(1, 'a')::text", "(1,a)"),
    ("SELECT (a, b)::text FROM t ORDER BY id", r#"(10,x) / (20,"y, ""q""") / (,) / (10,"")"#),
    ("SELECT ROW(a, b) = ROW(10, 'x') FROM t ORDER BY id", "t / f / NULL / f"),
    ("SELECT (a, b) = (10, 'x') FROM t ORDER BY id", "t / f / NULL / f"),
    ("SELECT id FROM t WHERE (a, b) = (10, 'x')", "1"),
    ("SELECT id FROM t WHERE ROW(a, b) IS NULL", "3"),
    ("SELECT id FROM t WHERE (a, b) IS NOT NULL ORDER BY 1", "1 / 2 / 4"),
    ("SELECT id, (a, b) IS NULL FROM t ORDER BY 1", "1|f / 2|f / 3|t / 4|f"),
    ("SELECT id, ROW(a, b) IS NOT NULL FROM t ORDER BY 1", "1|t / 2|t / 3|f / 4|t"),
    ("SELECT ROW(id, n, d, ok, arr, js, ip) FROM t ORDER BY id", r#"(1,1.50,2026-01-02,t,"{1,2,3}","{""a"": [1, 2], ""k"": 1}",10.0.0.1/8) / (2,2.25,2026-02-03,f,{4},"{""k"": 2}",192.168.1.0/24) / (3,,,,,,) / (4,0.00,2026-03-04,t,{},[],::1)"#),
    ("SELECT ROW(1, ROW(2, 3))", r#"(1,"(2,3)")"#),
    ("SELECT ((1, 2), 3)", r#"("(1,2)",3)"#),
    (r#"SELECT ROW('a b', 'c"d', 'e\f', '', ' ', 'g(h', 'x,y')"#, r#"("a b","c""d","e\\f",""," ","g(h","x,y")"#),
    ("SELECT pg_typeof(ROW(1,2))", "record"),
    ("SELECT pg_typeof((a, b)) FROM t WHERE id = 1", "record"),
    ("SELECT ROW(a + 1, upper(b)) FROM t ORDER BY id", r#"(11,X) / (21,"Y, ""Q""") / (,) / (11,"")"#),
    ("SELECT a, ROW(a, count(*)) FROM t GROUP BY a ORDER BY a", "10|(10,2) / 20|(20,1) / NULL|(,1)"),
    ("SELECT ROW(count(*), sum(a)) FROM t", "(4,40)"),
    ("SELECT ROW(a, b) FROM t WHERE id = 1 UNION ALL SELECT ROW(1, 'z')", "(10,x) / (1,z)"),
    ("SELECT DISTINCT ROW(a, ok) FROM t ORDER BY 1", "(10,t) / (20,f) / (,)"),
    ("SELECT ROW(a, b) FROM t ORDER BY ROW(a, b)", r#"(10,"") / (10,x) / (20,"y, ""q""") / (,)"#),
    ("SELECT id FROM t ORDER BY (a, b)", "4 / 1 / 2 / 3"),
    ("SELECT id FROM t ORDER BY ROW(a, b) DESC", "3 / 2 / 1 / 4"),
    ("SELECT s.r FROM (SELECT ROW(a, b) AS r FROM t WHERE id = 1) s", "(10,x)"),
    ("WITH c AS (SELECT (a, b) AS r FROM t) SELECT r FROM c ORDER BY r", r#"(10,"") / (10,x) / (20,"y, ""q""") / (,)"#),
    ("SELECT CASE WHEN a = 10 THEN ROW(a, b) END FROM t ORDER BY id", r#"(10,x) / NULL / NULL / (10,"")"#),
    ("SELECT coalesce(ROW(a, b), ROW(1, 'x')) FROM t WHERE id = 1", "(10,x)"),
    ("SELECT (SELECT ROW(max(v), min(w)) FROM u WHERE u.tid = t.id) FROM t ORDER BY id", "(6,p) / (7,r) / (,) / (,)"),
    ("SELECT id, ROW(t.*) FROM t WHERE id = 1", r#"1|(1,10,x,1.50,"{""a"": [1, 2], ""k"": 1}",2026-01-02,t,"{1,2,3}",10.0.0.1/8)"#),
    ("SELECT ROW(t.*, 5) FROM t WHERE id = 1", r#"(1,10,x,1.50,"{""a"": [1, 2], ""k"": 1}",2026-01-02,t,"{1,2,3}",10.0.0.1/8,5)"#),
    ("SELECT row_to_json(ROW(t.*)) FROM t WHERE id = 1", r#"{"f1":1,"f2":10,"f3":"x","f4":1.50,"f5":{"a": [1, 2], "k": 1},"f6":"2026-01-02","f7":true,"f8":[1,2,3],"f9":"10.0.0.1/8"}"#),
    ("SELECT ROW(a, b) FROM t LIMIT 0", ""),
    ("SELECT ROW(t.a, u.v) FROM t LEFT JOIN u ON u.tid = t.id ORDER BY t.id, u.id", "(10,5) / (10,6) / (20,7) / (,) / (10,)"),
    ("SELECT max(ROW(a, b)) FROM t", "(,)"),
    ("SELECT ROW(1, 2) < ROW(1, 3), (1, 2) <> (1, 2), ROW(1, NULL) = ROW(1, 2), (2, NULL) > (1, 2)", "t|f|NULL|t"),
    ("SELECT ROW(1,2) IS DISTINCT FROM ROW(1,3)", "t"),
    ("SELECT json_build_object('p', ROW(1, 'a'))", r#"{"p" : {"f1":1,"f2":"a"}}"#),
    ("SELECT jsonb_build_array(ROW(a, b)) FROM t ORDER BY id", r#"[{"f1": 10, "f2": "x"}] / [{"f1": 20, "f2": "y, \"q\""}] / [{"f1": null, "f2": null}] / [{"f1": 10, "f2": ""}]"#),
];

const ROW_USES: &[Answer] = &[
    ("SELECT array_agg((a, b) ORDER BY id) FROM t GROUP BY ok ORDER BY ok", r#"{"(20,\"y, \"\"q\"\"\")"} / {"(10,x)","(10,\"\")"} / {"(,)"}"#),
    ("SELECT ROW(a, b) || 'x' FROM t WHERE id = 1", "(10,x)x"),
    ("SELECT concat(ROW(a, b), 'x') FROM t ORDER BY id", r#"(10,x)x / (20,"y, ""q""")x / (,)x / (10,"")x"#),
    ("SELECT format('%s', ROW(1, 2))", "(1,2)"),
    ("SELECT ARRAY[ROW(1, 'a'), ROW(2, 'b c')]", r#"{"(1,a)","(2,\"b c\")"}"#),
    ("SELECT (ROW(1, 2)).f1", "1"),
    ("VALUES (ROW(1, 2)), (ROW(3, 4))", "(1,2) / (3,4)"),
    ("SELECT (a, b) IN ((10, 'x'), (20, 'z')) FROM t ORDER BY id", "t / f / NULL / f"),
    ("SELECT string_agg(ROW(a, b)::text, ';' ORDER BY id) FROM t", r#"(10,x);(20,"y, ""q""");(,);(10,"")"#),
    ("SELECT ROW (1, 2)", "(1,2)"),
    ("SELECT row(a) FROM t ORDER BY id", "(10) / (20) / () / (10)"),
    ("SELECT ROW(a, b) row, id FROM t WHERE id = 1", "(10,x)|1"),
    ("SELECT t FROM t ORDER BY id", r#"(1,10,x,1.50,"{""a"": [1, 2], ""k"": 1}",2026-01-02,t,"{1,2,3}",10.0.0.1/8) / (2,20,"y, ""q""",2.25,"{""k"": 2}",2026-02-03,f,{4},192.168.1.0/24) / (3,,,,,,,,) / (4,10,"",0.00,[],2026-03-04,t,{},::1)"#),
    ("SELECT t.* , t FROM t WHERE id=1", r#"1|10|x|1.50|{"a": [1, 2], "k": 1}|2026-01-02|t|{1,2,3}|10.0.0.1/8|(1,10,x,1.50,"{""a"": [1, 2], ""k"": 1}",2026-01-02,t,"{1,2,3}",10.0.0.1/8)"#),
    ("SELECT t::text FROM t WHERE id = 1", r#"(1,10,x,1.50,"{""a"": [1, 2], ""k"": 1}",2026-01-02,t,"{1,2,3}",10.0.0.1/8)"#),
    ("SELECT pg_typeof(t) FROM t WHERE id = 1", "t"),
    ("SELECT array_agg(u) FROM u", r#"{"(1,1,5,p)","(2,1,6,q)","(3,2,7,r)","(4,9,8,s)"}"#),
    ("SELECT array_agg(u ORDER BY id DESC) FROM u", r#"{"(4,9,8,s)","(3,2,7,r)","(2,1,6,q)","(1,1,5,p)"}"#),
    ("SELECT max(u) FROM u", "(4,9,8,s)"),
    ("SELECT s FROM (SELECT u FROM u) s", r#"("(1,1,5,p)") / ("(2,1,6,q)") / ("(3,2,7,r)") / ("(4,9,8,s)")"#),
    ("SELECT u FROM t LEFT JOIN u ON u.tid = t.id ORDER BY t.id, u.id", "(1,1,5,p) / (2,1,6,q) / (3,2,7,r) / NULL / NULL"),
    ("SELECT (u).v FROM u", "5 / 6 / 7 / 8"),
    ("SELECT DISTINCT u FROM u ORDER BY u", "(1,1,5,p) / (2,1,6,q) / (3,2,7,r) / (4,9,8,s)"),
    ("SELECT count(*), u FROM u GROUP BY u ORDER BY u", "1|(1,1,5,p) / 1|(2,1,6,q) / 1|(3,2,7,r) / 1|(4,9,8,s)"),
    ("SELECT concat(u) FROM u", "(1,1,5,p) / (2,1,6,q) / (3,2,7,r) / (4,9,8,s)"),
    ("SELECT u = u FROM u", "t / t / t / t"),
    ("SELECT id FROM u ORDER BY u", "1 / 2 / 3 / 4"),
    ("SELECT ROW(1.5, DATE '2026-01-01', NULL::int, true, 2.0::float8)", "(1.5,2026-01-01,,t,2)"),
    ("SELECT (u).id, (u).w FROM u WHERE (u).v > 6 ORDER BY 1", "3|r / 4|s"),
    ("SELECT (t).js->>'k' FROM t ORDER BY id", "1 / 2 / NULL / NULL"),
    ("SELECT u.id FROM u JOIN u AS x ON x = u ORDER BY 1", "1 / 2 / 3 / 4"),
    ("SELECT id, ROW(a, b) IS NOT DISTINCT FROM ROW(10, 'x'::text) FROM t ORDER BY id", "1|t / 2|f / 3|f / 4|f"),
    ("SELECT json_agg(DISTINCT u) FROM u", r#"[{"id":1,"tid":1,"v":5,"w":"p"}, 
 {"id":2,"tid":1,"v":6,"w":"q"}, 
 {"id":3,"tid":2,"v":7,"w":"r"}, 
 {"id":4,"tid":9,"v":8,"w":"s"}]"#),
    ("SELECT jsonb_agg(DISTINCT u) FROM u", r#"[{"v": 5, "w": "p", "id": 1, "tid": 1}, {"v": 6, "w": "q", "id": 2, "tid": 1}, {"v": 7, "w": "r", "id": 3, "tid": 2}, {"v": 8, "w": "s", "id": 4, "tid": 9}]"#),
    ("SELECT json_agg(DISTINCT ROW(ok, a) ORDER BY ROW(ok, a)) FROM t", r#"[{"f1":false,"f2":20}, 
 {"f1":true,"f2":10}, 
 {"f1":null,"f2":null}]"#),
    ("SELECT array_agg(u) OVER (ORDER BY id) FROM u ORDER BY id", r#"{"(1,1,5,p)"} / {"(1,1,5,p)","(2,1,6,q)"} / {"(1,1,5,p)","(2,1,6,q)","(3,2,7,r)"} / {"(1,1,5,p)","(2,1,6,q)","(3,2,7,r)","(4,9,8,s)"}"#),
    ("SELECT count(u) OVER () FROM u", "4 / 4 / 4 / 4"),
    ("SELECT to_json(ARRAY[ROW(1, 2), ROW(3, NULL)])", r#"[{"f1":1,"f2":2},{"f1":3,"f2":null}]"#),
    ("SELECT (array_agg(ROW(a, b) ORDER BY id))[1] FROM t", "(10,x)"),
    ("SELECT (array_agg(a ORDER BY id))[1] + 1, (ARRAY[1, 2] || 5)[3] + 1, (coalesce(ARRAY[1.5], '{}'))[1] * 2 FROM t", "11|6|3.0"),
    ("SELECT x FROM (SELECT array_agg(ROW(a, ok) ORDER BY id) AS x FROM t) s", r#"{"(10,t)","(20,f)","(,)","(10,t)"}"#),
    ("WITH c AS MATERIALIZED (SELECT array_agg(u ORDER BY id) AS x FROM u) SELECT x, to_json(x) FROM c", r#"{"(1,1,5,p)","(2,1,6,q)","(3,2,7,r)","(4,9,8,s)"}|[{"id":1,"tid":1,"v":5,"w":"p"},{"id":2,"tid":1,"v":6,"w":"q"},{"id":3,"tid":2,"v":7,"w":"r"},{"id":4,"tid":9,"v":8,"w":"s"}]"#),
    ("WITH c AS MATERIALIZED (SELECT id, u FROM u) SELECT u, to_json(c.u) FROM c ORDER BY id", r#"(1,1,5,p)|{"id":1,"tid":1,"v":5,"w":"p"} / (2,1,6,q)|{"id":2,"tid":1,"v":6,"w":"q"} / (3,2,7,r)|{"id":3,"tid":2,"v":7,"w":"r"} / (4,9,8,s)|{"id":4,"tid":9,"v":8,"w":"s"}"#),
    ("SELECT s.r, count(*) FROM (SELECT ROW(ok, a) AS r FROM t) s GROUP BY s.r ORDER BY s.r", "(f,20)|1 / (t,10)|2 / (,)|1"),
    ("SELECT ROW(a, count(*)) FROM t GROUP BY a ORDER BY a", "(10,2) / (20,1) / (,1)"),
    ("SELECT row_to_json(r) FROM (SELECT ROW(1, 2) AS r) s", r#"{"f1":1,"f2":2}"#),
    ("SELECT (SELECT u FROM u WHERE u.tid = t.id ORDER BY u.id LIMIT 1) FROM t ORDER BY id", "(1,1,5,p) / (3,2,7,r) / NULL / NULL"),
    ("SELECT t.id, u FROM t LEFT JOIN u ON u.tid = t.id WHERE u IS NULL ORDER BY 1", "3|NULL / 4|NULL"),
    ("SELECT length(ROW(a, b)::text) FROM t ORDER BY id", "6 / 15 / 3 / 7"),
    ("SELECT ROW(n, 1.50, avg(n) OVER ()) FROM t WHERE id < 3 ORDER BY id", "(1.50,1.50,1.8750000000000000) / (2.25,1.50,1.8750000000000000)"),
    ("SELECT concat(avg(a)), to_json(avg(a)), ROW(avg(a)) FROM t", "13.3333333333333333|13.3333333333333333|(13.3333333333333333)"),
    ("SELECT CASE WHEN id = 1 THEN (1, 2) ELSE (3, 4) END FROM t WHERE id < 3 ORDER BY id", "(1,2) / (3,4)"),
    ("SELECT nullif(ROW(1, 2), ROW(1, 2)), nullif(ROW(1, 2), ROW(1, 3))", "NULL|(1,2)"),
    ("SELECT ROW(1, 'a')::text || '!'", "(1,a)!"),
    ("SELECT v.x FROM (VALUES (ROW(1, 2)), (ROW(3, 4))) AS v(x)", "(1,2) / (3,4)"),
    ("SELECT (1, 2)::text = '(1,2)'", "t"),
    ("SELECT (ROW(1, 2)).*", "1|2"),
    ("SELECT ROW() IS DISTINCT FROM ROW()", "f"),
    ("SELECT ROW(1, 'x') IS DISTINCT FROM NULL, NULL IS NOT DISTINCT FROM ROW(NULL, NULL)", "t|f"),
    ("SELECT count(*) FROM u WHERE (id, id) IS DISTINCT FROM NULL AND u IS DISTINCT FROM NULL", "4"),
    ("SELECT u.id FROM u WHERE u IS DISTINCT FROM ROW(1, 1, 5, 'p'::text) ORDER BY 1", "2 / 3 / 4"),
    ("SELECT count(*) FROM u WHERE u = ROW(1, 1, 5, 'p'::text)", "1"),
    ("SELECT id FROM u WHERE u::text = '(1,1,5,p)'", "1"),
    ("SELECT id FROM u x WHERE id > 1 AND NOT (x)::text LIKE '(3%' ORDER BY id", "2 / 4"),
    ("SELECT a.id FROM u a JOIN u b ON a::text = b::text WHERE ROW(a.id, a.v)::text = '(2,6)'", "2"),
    ("SELECT (u).tableoid = 'u'::regclass FROM u WHERE id = 1", "t"),
    ("SELECT id FROM u WHERE u > ROW(2, 1, 5, 'p'::text) AND id < 9 ORDER BY id", "2 / 3 / 4"),
    ("SELECT id FROM u WHERE (u = ROW(1, 1, 5, 'p'::text)) IS TRUE", "1"),
    ("SELECT id FROM u WHERE NOT u = ROW(1, 1, 5, 'p'::text) OR id = 1 AND u = u ORDER BY id", "1 / 2 / 3 / 4"),
    ("SELECT id FROM u GROUP BY id, u HAVING u <> ROW(1, 1, 5, 'p'::text) ORDER BY id", "2 / 3 / 4"),
    ("SELECT ROW(id, w) FROM u WHERE id = 1 UNION SELECT ROW(1, 'p'::text) UNION SELECT ROW(2, 'z'::text) ORDER BY 1", "(1,p) / (2,z)"),
];
const ROWS_REFUSED: &[Refusal] = &[
    ("CREATE TABLE rx AS SELECT ROW(1, 2) AS r", "42P16", r#"column "r" has pseudo-type record"#),
    ("CREATE TABLE rx AS SELECT array_agg(ROW(id, 2)) AS r FROM u", "42P16", r#"column "r" has pseudo-type record[]"#),
    ("SELECT ROW(1, 2)::int", "42846", "cannot cast type record to integer"),
    ("SELECT ROW(a, b)::int FROM t", "42846", "cannot cast type record to integer"),
    ("SELECT DISTINCT ROW(js::json) FROM t", "42883", "could not identify"),
    ("SELECT ROW(1, 2) = ROW(1, 2, 3)", "42601", "unequal number of entries in row expressions"),
    ("SELECT (u).nope FROM u", "42703", "column u.nope does not exist"),
    ("SELECT (1, 2) IS DISTINCT FROM (1, 2, 3)", "42601", "unequal number of entries in row expressions"),
    ("SELECT id FROM u WHERE (id, 2) = (1, 2, 3)", "42601", "unequal number of entries in row expressions"),
    ("SELECT id FROM u WHERE (id, 2) IN ((1, 2, 3))", "42601", "unequal number of entries in row expressions"),
    ("SELECT (ROW(1, 2)).f3", "42703", r#"could not identify column "f3" in record data type"#),
    ("SELECT ROW() = ROW()", "0A000", "cannot compare rows of zero length"),
];
const ROW_TYPES: &[Types] = &[
    ("SELECT ROW(1, 'a'), (a, b), t::text FROM t", &[2249, 2249, 25]),
    ("SELECT json_agg(DISTINCT u), max(u), count(u) FROM u", &[114, 2249, 20]),
    ("SELECT x.r FROM (SELECT ROW(a, b) AS r FROM t) x", &[2249]),
    ("SELECT ARRAY[ROW(1, 2)], (ROW(1, 2)).f1", &[2287, 23]),
    ("SELECT v + NULL, NULL * v, v::smallint - NULL, v::real / NULL FROM u", &[23, 23, 21, 700]),
];

#[tokio::test(flavor = "multi_thread")]
async fn a_row_is_a_value() {
    everywhere("expression_shape_rows", ROW_VALUES, ROWS_REFUSED, ROW_TYPES).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_row_is_read_grouped_and_kept_as_any_value() {
    everywhere("expression_shape_row_uses", ROW_USES, &[], &[]).await;
}

/// An array picked by an aggregate keeps its elements' type.
#[tokio::test(flavor = "multi_thread")]
async fn an_element_of_a_picked_array_is_of_its_type() {
    const ARRAYS: &str = "FROM (SELECT array_agg(a ORDER BY id) AS p, array_agg((a, b) ORDER BY id) AS r FROM t WHERE id < 3) q";
    let cases = [
        ("SELECT (max(p))[1] + 1, (any_value(p))[2] + 1, (min(p) || 5)[3] + 1", "11|21|6"),
        ("SELECT (max(p))[2:2], (mode() WITHIN GROUP (ORDER BY p))[1] + 1", "{20}|11"),
        ("SELECT (any_value(r))[1], (array_cat(max(r), max(r)))[4]", "(10,x)|(20,\"y, \"\"q\"\"\")"),
    ];
    let cases: Vec<(String, &str)> = cases.iter().map(|(list, want)| (format!("{list} {ARRAYS}"), *want)).collect();
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    fill(&db, &mut s, "", &[]).await;
    for (sql, want) in &cases {
        let row = &pg_rows(&db, &mut s, sql).await[0];
        let got: Vec<&str> = row.iter().map(|c| c.as_deref().unwrap_or("NULL")).collect();
        assert_eq!(got.join("|"), *want, "{sql}");
    }
}

/// What `sql`, a `COPY … TO STDOUT`, sends.
async fn copied(db: &Arc<Database>, s: &mut Session, sql: &str) -> Vec<u8> {
    Box::pin(handle_simple_query(db, &mut s.state, &mut s.server, sql)).await.unwrap();
    let said = super::param_type_tests::frames(s, b"Z").await;
    said.into_iter().filter(|(kind, _)| *kind == b'd').flat_map(|(_, body)| body).collect()
}

#[tokio::test(flavor = "multi_thread")]
async fn a_row_is_copied_as_text_and_in_its_binary_form() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    fill(&db, &mut s, "", &[]).await;
    for (sql, want) in [
        ("COPY (SELECT id, ROW(a, b) FROM t ORDER BY id) TO STDOUT", "1\t(10,x)\n2\t(20,\"y, \"\"q\"\"\")\n3\t(,)\n4\t(10,\"\")\n"),
        (
            "COPY (SELECT id, (a, b) FROM t WHERE id < 3 ORDER BY id) TO STDOUT (FORMAT csv)",
            "1,\"(10,x)\"\n2,\"(20,\"\"y, \"\"\"\"q\"\"\"\"\"\")\"\n",
        ),
    ] {
        assert_eq!(String::from_utf8(copied(&db, &mut s, sql).await).unwrap(), want, "{sql}");
    }
    // `record_send`: the fields, each with its type, a NULL's too.
    let sent = copied(&db, &mut s, "COPY (SELECT ROW(id, 'p'::text, v + NULL) FROM u WHERE id = 1) TO STDOUT (FORMAT binary)").await;
    let row = b"\0\x01\0\0\0\x21\0\0\0\x03\0\0\0\x17\0\0\0\x04\0\0\0\x01\0\0\0\x19\0\0\0\x01p\0\0\0\x17\xff\xff\xff\xff";
    assert!(sent.windows(row.len()).any(|w| w == row), "{sent:?}");
}

const PLPGSQL_ROWS: &[Answer] = &[
    ("CREATE FUNCTION f1(k int) RETURNS text LANGUAGE plpgsql AS $$ DECLARE r t%ROWTYPE; BEGIN SELECT * INTO r FROM t WHERE id = k; RETURN r.id || ':' || coalesce(r.b, 'none') || ':' || coalesce(r.a, -1); END $$", ""),
    ("SELECT f1(1), f1(3), f1(99)", "1:x:10|3:none:-1|NULL"),
    ("CREATE FUNCTION f3() RETURNS int LANGUAGE plpgsql AS $$ DECLARE r t%ROWTYPE; s int := 0; BEGIN FOR r IN SELECT * FROM t LOOP s := s + coalesce(r.a, 0); END LOOP; RETURN s; END $$", ""),
    ("SELECT f3()", "40"),
    ("CREATE FUNCTION f4() RETURNS text LANGUAGE plpgsql AS $$ DECLARE r t; q t%ROWTYPE; BEGIN r.id := 77; r.b := 'zed'; r.a := r.id + 0.6; r.n := 1.239; q := r; RETURN q.id || q.b || q.a || q.n || (q.d IS NULL)::text; END $$", ""),
    ("SELECT f4()", "77zed781.24true"),
    ("CREATE FUNCTION f5() RETURNS text LANGUAGE plpgsql AS $$ DECLARE r u%ROWTYPE; s text; BEGIN s := (r IS NULL)::text || coalesce(r::text, '-'); r := ROW(1, 2, 3, 'x'::text); s := s || r::text; r := NULL; s := s || (r IS NULL)::text; r := (7, 8, 9, 'y'::text); RETURN s || r.w || to_json(r)::text; END $$", ""),
    ("SELECT f5()", r#"true-(1,2,3,x)truey{"id":7,"tid":8,"v":9,"w":"y"}"#),
    ("CREATE FUNCTION f6() RETURNS text LANGUAGE plpgsql AS $$ DECLARE r record; q u%ROWTYPE; BEGIN SELECT id, w INTO r FROM u WHERE id = 1; r.w := 'n, w'; q := ROW(1, 2); RETURN r::text || q::text; END $$", ""),
    ("SELECT f6()", r#"(1,"n, w")(1,2,,)"#),
    ("CREATE FUNCTION f7() RETURNS text LANGUAGE plpgsql AS $$ DECLARE x u.w%TYPE := 'init'; y x%TYPE; r u%ROWTYPE; q r%TYPE; n t.n%TYPE := 2.345; BEGIN y := x; q.w := y; q.id := 1; RETURN q || ' ' || n; END $$", ""),
    ("SELECT f7()", "(1,,,init) 2.35"),
    ("CREATE FUNCTION f8() RETURNS text LANGUAGE plpgsql AS $$ DECLARE r u%ROWTYPE; n int; BEGIN SELECT id, w INTO r.v, r.w FROM u WHERE id = 2; SELECT count(*) INTO n FROM u r; RETURN r || ' ' || n; END $$", ""),
    ("SELECT f8()", "(,,2,q) 4"),
    ("CREATE FUNCTION f9() RETURNS text LANGUAGE plpgsql AS $$ DECLARE r u%ROWTYPE; BEGIN SELECT * INTO STRICT r FROM u WHERE id = 77; RETURN 'x'; EXCEPTION WHEN no_data_found THEN RETURN 'none'; END $$", ""),
    ("SELECT f9()", "none"),
    ("CREATE FUNCTION f10() RETURNS text LANGUAGE plpgsql AS $$ DECLARE a text; b int; r record; o text := ''; BEGIN EXECUTE 'SELECT $1 || $2::text, $2 + 1' INTO a, b USING 'k', 4; FOR r IN EXECUTE 'SELECT id, w FROM u WHERE id <= $1 ORDER BY id' USING b - 3 LOOP o := o || r.w; END LOOP; EXECUTE 'UPDATE u SET w = w WHERE id = $1; SELECT w FROM u WHERE id = $1' USING 1 INTO a; RETURN a || b || o || '$1'; END $$", ""),
    ("SELECT f10()", "p5pq$1"),
    ("CREATE FUNCTION f11() RETURNS int LANGUAGE plpgsql AS $$ DECLARE n int; BEGIN EXECUTE 'CREATE TABLE zz (a int); INSERT INTO zz VALUES (4)'; EXECUTE 'SELECT a FROM zz' INTO n; EXECUTE 'DROP TABLE zz; '; EXECUTE ''; RETURN n; END $$", ""),
    ("SELECT f11()", "4"),
    ("CREATE FUNCTION f12(k int) RETURNS text LANGUAGE plpgsql AS $$ DECLARE x t.b%TYPE; BEGIN x := 'v' || k; RETURN x; END $$", ""),
    ("SELECT f12(id) FROM t ORDER BY id", "v1 / v2 / v3 / v4"),
    ("CREATE VIEW vv AS SELECT id, w FROM u", ""),
    ("CREATE FUNCTION f13() RETURNS text LANGUAGE plpgsql AS $$ DECLARE r vv%ROWTYPE; BEGIN SELECT * INTO r FROM vv WHERE id = 1; RETURN r; END $$", ""),
    ("SELECT f13()", "(1,p)"),
    ("CREATE TABLE au (id int, what text)", ""),
    ("CREATE FUNCTION tg() RETURNS trigger LANGUAGE plpgsql AS $$ DECLARE r u%ROWTYPE; BEGIN r := NEW; r.w := r.w || '!'; SELECT max(v) INTO NEW.v FROM u; r.v := NEW.v; INSERT INTO au (id, what) VALUES (r.id, NEW::text); RETURN r; END $$", ""),
    ("CREATE TRIGGER trg BEFORE INSERT ON u FOR EACH ROW EXECUTE FUNCTION tg()", ""),
    ("INSERT INTO u VALUES (50, 1, 1, 'new')", ""),
    ("SELECT * FROM u WHERE id = 50", "50|1|8|new!"),
    ("SELECT * FROM au", "50|(50,1,8,new)"),
    ("DROP TRIGGER trg ON u", ""),
    ("DO $$ DECLARE r u%ROWTYPE; BEGIN SELECT * INTO r FROM u WHERE id = 1; r.id := 60; INSERT INTO u VALUES (r.*); r.id := 61; INSERT INTO u SELECT r.*; END $$", ""),
    ("SELECT * FROM u WHERE id >= 60 ORDER BY id", "60|1|5|p / 61|1|5|p"),
    ("CREATE FUNCTION g1() RETURNS int LANGUAGE plpgsql AS $$ BEGIN EXECUTE 'UPDATE u SET v = 500 WHERE id = 1; SELECT 1/0'; RETURN 1; END $$", ""),
    ("DO $$ BEGIN BEGIN EXECUTE 'UPDATE u SET v = 500 WHERE id = 1; SELECT 1/0'; EXCEPTION WHEN division_by_zero THEN NULL; END; END $$", ""),
    ("SELECT v FROM u WHERE id = 1", "5"),
    ("CREATE FUNCTION g2() RETURNS text LANGUAGE plpgsql AS $$ DECLARE r u%ROWTYPE; BEGIN r.zork := 1; RETURN 1; END $$", ""),
    ("CREATE FUNCTION g3() RETURNS text LANGUAGE plpgsql AS $$ DECLARE r record; BEGIN r.a := 1; RETURN 1; END $$", ""),
    ("CREATE FUNCTION g4() RETURNS text LANGUAGE plpgsql AS $$ DECLARE r u%ROWTYPE; BEGIN SELECT * INTO STRICT r FROM u; RETURN 1; END $$", ""),
    ("CREATE FUNCTION g5() RETURNS text LANGUAGE plpgsql AS $$ DECLARE r record; BEGIN FOR r IN EXECUTE 'SELECT 1; SELECT 2' LOOP NULL; END LOOP; RETURN 1; END $$", ""),
    ("CREATE FUNCTION g6() RETURNS text LANGUAGE plpgsql AS $$ BEGIN EXECUTE 'SELECT $3' USING 1; RETURN 1; END $$", ""),
    ("CREATE FUNCTION g8() RETURNS text LANGUAGE plpgsql AS $$ DECLARE x varchar(3); BEGIN x := 'abcdef'; RETURN x; END $$", ""),
    ("CREATE FUNCTION g9() RETURNS int LANGUAGE plpgsql AS $$ DECLARE n int; BEGIN UPDATE u SET v = v WHERE id < 3 RETURNING id INTO n; RETURN n; END $$", ""),
];
const PLPGSQL_ROWS_REFUSED: &[Refusal] = &[
    ("SELECT g1()", "22012", "division by zero"),
    ("SELECT g2()", "42703", r#"record "r" has no field "zork""#),
    ("SELECT g3()", "55000", r#"record "r" is not assigned yet"#),
    ("SELECT g4()", "P0003", "query returned more than one row"),
    ("SELECT g5()", "42P11", "cannot open multi-query plan as cursor"),
    ("SELECT g6()", "42P02", "there is no parameter $3"),
    ("CREATE FUNCTION g7() RETURNS int LANGUAGE plpgsql AS $$ DECLARE r nosuch%ROWTYPE; BEGIN RETURN 1; END $$", "42P01", r#"relation "nosuch" does not exist"#),
    ("CREATE FUNCTION g7() RETURNS int LANGUAGE plpgsql AS $$ DECLARE x u.zork%TYPE; BEGIN RETURN 1; END $$", "42703", r#"column "zork" of relation "u" does not exist"#),
    ("CREATE FUNCTION g7() RETURNS int LANGUAGE plpgsql AS $$ DECLARE x nosuch%TYPE; BEGIN RETURN 1; END $$", "42704", r#"variable "nosuch" does not exist"#),
    ("SELECT g8()", "22001", "value too long for type character varying(3)"),
    ("SELECT g9()", "P0003", "query returned more than one row"),
];

#[tokio::test(flavor = "multi_thread")]
async fn a_plpgsql_variable_holds_a_row() {
    everywhere("expression_shape_plpgsql_rows", PLPGSQL_ROWS, PLPGSQL_ROWS_REFUSED, &[]).await;
}

const ELEMENTS: &[Answer] = &[
    ("CREATE FUNCTION e1() RETURNS text LANGUAGE plpgsql AS $$ DECLARE a int[]; i int := 2; o text; BEGIN a[1] := 5; a[i + 1] := 7.6; o := a::text; a[1:2] := ARRAY[8, 9]; o := o || a::text; a[i] := NULL; RETURN o || a::text || a[1]; END $$", ""),
    ("SELECT e1()", "{5,NULL,8}{8,9,8}{8,NULL,8}8"),
    (r#"CREATE FUNCTION e2() RETURNS jsonb LANGUAGE plpgsql AS $$ DECLARE j jsonb := '{"k":1}'; BEGIN j['k'] := '"z"'; j['Big']['x'] := to_jsonb(3); j['n'] := 5; RETURN j; END $$"#, ""),
    ("SELECT e2()", r#"{"k": "z", "n": 5, "Big": {"x": 3}}"#),
    ("CREATE FUNCTION e3(n int) RETURNS text LANGUAGE plpgsql AS $$ DECLARE t text[] := '{}'; r t%ROWTYPE; BEGIN FOR i IN 1..n LOOP t[i] := 'v' || i || ''''; END LOOP; r.arr[1] := 4; r.js['a'] := 'true'; RETURN array_to_string(t, ',') || r.arr::text || r.js::text; END $$", ""),
    ("SELECT e3(3)", r#"v1',v2',v3'{4}{"a": true}"#),
    ("CREATE TABLE je (id int, js jsonb)", ""),
    ("CREATE FUNCTION et() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN NEW.js['by'] := to_jsonb('me'::text); RETURN NEW; END $$", ""),
    ("CREATE TRIGGER et BEFORE INSERT ON je FOR EACH ROW EXECUTE FUNCTION et()", ""),
    ("INSERT INTO je VALUES (1, '{}'), (2, NULL)", ""),
    ("SELECT * FROM je ORDER BY id", r#"1|{"by": "me"} / 2|{"by": "me"}"#),
];
const ELEMENTS_REFUSED: &[Refusal] = &[
    ("DO $$ DECLARE a int[]; BEGIN a[1] := 'x'; END $$", "22P02", "invalid input syntax for type integer"),
    ("DO $$ DECLARE a int; BEGIN a[1] := 5; END $$", "42804", "cannot subscript type integer because it does not support subscripting"),
    ("DO $$ DECLARE a int[]; BEGIN a[NULL] := 5; END $$", "22004", "array subscript in assignment must not be null"),
    ("DO $$ BEGIN b[3] := 5; END $$", "42601", r#""b" is not a known variable"#),
];

#[tokio::test(flavor = "multi_thread")]
async fn a_plpgsql_assignment_sets_an_element() {
    everywhere("expression_shape_plpgsql_elements", ELEMENTS, ELEMENTS_REFUSED, &[]).await;
}

const RETURNED: &[Answer] = &[
    ("CREATE FUNCTION q1(k int) RETURNS TABLE(tid int, label text) LANGUAGE plpgsql AS $$ BEGIN RETURN QUERY SELECT t.id, t.b FROM t WHERE t.id <= k ORDER BY t.id; RETURN QUERY EXECUTE 'SELECT id, w FROM u WHERE id = $1' USING k; END $$", ""),
    ("SELECT * FROM q1(2)", r#"1|x / 2|y, "q" / 2|q"#),
    ("SELECT label, q.tid + 1 FROM q1(1) q WHERE label = 'x'", "x|2"),
    ("SELECT z.n, u.w FROM q1(1) AS z(n, s) JOIN u ON u.id = z.n AND z.s = 'p'", "1|p"),
    ("SELECT count(*), max(tid) FROM q1(3)", "4|3"),
    ("SELECT id FROM t WHERE id IN (SELECT tid FROM q1(1)) ORDER BY id", "1"),
    ("CREATE FUNCTION q2(n int) RETURNS TABLE(k int, sq numeric, tag text) LANGUAGE plpgsql AS $$ BEGIN FOR i IN 1..n LOOP k := i; sq := i * 1.005; tag := CASE WHEN i = 2 THEN NULL ELSE 'a\"b\\c''d' END; RETURN NEXT; END LOOP; END $$", ""),
    ("SELECT * FROM q2(3)", r#"1|1.005|a"b\c'd / 2|2.010|NULL / 3|3.015|a"b\c'd"#),
    ("SELECT * FROM q2(0)", ""),
    ("CREATE FUNCTION q3(k int) RETURNS SETOF u LANGUAGE plpgsql AS $$ DECLARE r u; BEGIN SELECT * INTO r FROM u WHERE id = k; RETURN NEXT r; r.w := 'new'; RETURN NEXT r; RETURN QUERY SELECT * FROM u WHERE id = 4; RETURN NEXT NULL; RETURN; END $$", ""),
    ("SELECT * FROM q3(1)", "1|1|5|p / 1|1|5|new / 4|9|8|s / NULL|NULL|NULL|NULL"),
    ("SELECT w FROM q3(1) x WHERE x.v = 8", "s"),
    ("CREATE FUNCTION q4(k int) RETURNS SETOF text LANGUAGE plpgsql STRICT AS $$ BEGIN RETURN NEXT k; IF k > 1 THEN RETURN; END IF; RETURN NEXT 'more'; END $$", ""),
    ("SELECT * FROM q4(1)", "1 / more"),
    ("SELECT q || '!' FROM q4(5) q", "5!"),
    ("SELECT * FROM q4(NULL)", ""),
    ("CREATE FUNCTION q5(k int) RETURNS u LANGUAGE plpgsql AS $$ DECLARE r u; BEGIN SELECT * INTO r FROM u WHERE id = k; RETURN r; END $$", ""),
    ("SELECT * FROM q5(2)", "2|1|6|q"),
    ("SELECT w FROM q5(3) one", "r"),
    ("CREATE FUNCTION q6(k int) RETURNS int LANGUAGE plpgsql AS $$ DECLARE n int; BEGIN SELECT v INTO n FROM u WHERE id = k; IF NOT FOUND THEN RETURN -1; END IF; RETURN n; END $$", ""),
    ("SELECT q6(1), q6(77)", "5|-1"),
    ("SELECT * FROM q6(1)", "5"),
    ("SELECT x + 1, u.id FROM q6(2) AS x, u WHERE u.v = x", "7|2"),
    ("CREATE FUNCTION q7() RETURNS text LANGUAGE plpgsql AS $$ DECLARE n int; m int; x int; o text := ''; BEGIN o := o || found; EXECUTE 'SELECT id FROM u' INTO x; GET DIAGNOSTICS n = ROW_COUNT; o := o || ' ' || n || found; SELECT id INTO x FROM u ORDER BY id; GET DIAGNOSTICS n = ROW_COUNT; o := o || ' ' || n || found; SELECT id INTO x FROM u WHERE id = 99; GET DIAGNOSTICS n := ROW_COUNT, m = ROW_COUNT; o := o || ' ' || n || m || found; PERFORM id FROM u; GET CURRENT DIAGNOSTICS n = ROW_COUNT; o := o || ' ' || n || found; UPDATE u SET w = w WHERE id = 99; o := o || ' ' || found; UPDATE u SET w = w WHERE id < 3; GET DIAGNOSTICS n = ROW_COUNT; EXECUTE 'DELETE FROM u WHERE id = 99'; o := o || ' ' || n || found; FOR x IN 3..1 LOOP NULL; END LOOP; o := o || ' ' || found; FOR x IN SELECT id FROM u LOOP NULL; END LOOP; RETURN o || ' ' || found; END $$", ""),
    ("SELECT q7()", "false 4false 1true 00false 4true false 2true false true"),
    ("CREATE FUNCTION q8() RETURNS text LANGUAGE plpgsql AS $$ DECLARE a text; b text; BEGIN PERFORM 1/0; RETURN ''; EXCEPTION WHEN others THEN GET STACKED DIAGNOSTICS a = RETURNED_SQLSTATE, b = MESSAGE_TEXT; RETURN a || ' ' || b; END $$", ""),
    ("SELECT q8()", "22012 division by zero"),
    ("CREATE TABLE fl (id int, found boolean)", ""),
    ("DO $$ BEGIN INSERT INTO fl (id, found) VALUES (1, true); PERFORM id FROM u WHERE id = 99; INSERT INTO fl (id, found) VALUES (2, found); END $$", ""),
    ("SELECT * FROM fl ORDER BY id", "1|t / 2|f"),
    ("CREATE FUNCTION q9() RETURNS TABLE(id int, total bigint) LANGUAGE plpgsql AS $$ BEGIN id := 5; total := 7; INSERT INTO fl (id) VALUES (id); RETURN NEXT; RETURN QUERY SELECT x.id AS id, count(*) AS total FROM u x GROUP BY x.id ORDER BY id LIMIT 1; END $$", ""),
    ("SELECT * FROM q9()", "5|7 / 1|1"),
    ("SELECT id FROM fl WHERE id = 5", "5"),
    ("CREATE FUNCTION s1(k int) RETURNS TABLE(tid int, label text) LANGUAGE sql AS 'SELECT id, w FROM u WHERE id >= k ORDER BY id'", ""),
    ("SELECT label, tid FROM s1(3)", "r|3 / s|4"),
    ("SELECT q.tid, t.a FROM s1(1) q JOIN t ON t.id = q.tid WHERE q.label = 'q'", "2|20"),
    ("CREATE FUNCTION w1() RETURNS SETOF int LANGUAGE plpgsql AS $$ BEGIN RETURN NEXT 1; RETURN QUERY SELECT 1, 2; END $$", ""),
    ("CREATE FUNCTION w2() RETURNS TABLE(id int, w text) LANGUAGE plpgsql AS $$ BEGIN RETURN QUERY SELECT id, 'x'::text FROM u; END $$", ""),
    ("CREATE FUNCTION w3() RETURNS TABLE(d date) LANGUAGE plpgsql AS $$ BEGIN RETURN QUERY SELECT TIMESTAMP '2026-01-02 10:00'; END $$", ""),
    ("CREATE FUNCTION w4() RETURNS u LANGUAGE plpgsql AS $$ BEGIN END $$", ""),
    ("CREATE FUNCTION w5() RETURNS SETOF int LANGUAGE plpgsql AS $$ BEGIN RETURN NEXT 1; RETURN NEXT 1/0; END $$", ""),
];
const RETURNED_REFUSED: &[Refusal] = &[
    ("SELECT * FROM w1()", "42804", "structure of query does not match function result type"),
    ("SELECT * FROM w2()", "42702", r#"column reference "id" is ambiguous"#),
    ("SELECT * FROM w3()", "42804", "structure of query does not match function result type"),
    ("SELECT * FROM w4()", "2F005", "control reached end of function without RETURN"),
    ("SELECT * FROM w5()", "22012", "division by zero"),
];
const RETURNED_TYPES: &[Types] = &[
    ("SELECT * FROM q1(2)", &[23, 25]),
    ("SELECT * FROM q2(1)", &[23, 1700, 25]),
    ("SELECT * FROM q3(1)", &[23, 23, 23, 25]),
    ("SELECT * FROM q4(1)", &[25]),
    ("SELECT * FROM q6(1)", &[23]),
    ("SELECT * FROM s1(1)", &[23, 25]),
];

#[tokio::test(flavor = "multi_thread")]
async fn a_plpgsql_function_returns_rows_and_knows_what_it_ran() {
    everywhere("expression_shape_plpgsql_returned", RETURNED, RETURNED_REFUSED, RETURNED_TYPES).await;
}

/// A statement sent as a client's simple query, with what the session has
/// learned of its text: its rows, or its error.
async fn asked(db: &Arc<Database>, s: &mut Session, sql: &str) -> Result<Vec<String>, String> {
    use tokio::io::AsyncReadExt;
    Box::pin(execute_text_statement(db, &mut s.state, &mut s.server, sql)).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
    let mut rows = Vec::new();
    loop {
        let kind = s.client.read_u8().await.unwrap();
        let len = s.client.read_i32().await.unwrap() as usize;
        let mut body = vec![0u8; len - 4];
        s.client.read_exact(&mut body).await.unwrap();
        match kind {
            b'D' => {
                let mut at = 2;
                let mut cells = Vec::new();
                while at < body.len() {
                    let n = i32::from_be_bytes(body[at..at + 4].try_into().unwrap());
                    at += 4;
                    let end = at + n.max(0) as usize;
                    cells.push(if n < 0 { "NULL".to_string() } else { String::from_utf8_lossy(&body[at..end]).into_owned() });
                    at = end;
                }
                rows.push(cells.join("|"));
            }
            b'C' => return Ok(rows),
            b'E' => return Err(String::from_utf8_lossy(&body).into_owned()),
            _ => {}
        }
    }
}

/// `UNION ALL` of reads by key: each answers from what the read learned
/// alone, and the statement is the same as ever: its order, a key twice, a
/// key that is not there, a change since, a block's own rows, a right taken
/// away, a column added.
#[tokio::test(flavor = "multi_thread")]
async fn a_union_of_point_reads_answers_as_the_reads_do() {
    let dir = tempfile::tempdir().unwrap();
    let db = Arc::new(Database::new_named(&dir.path().to_string_lossy(), false, "expression_shape_unions").await);
    let mut s = session(&db);
    let mut kinds = vec![("shape_union_heap", ""), ("shape_union_parts", " PARTITION BY HASH (id)")];
    if cfg!(all(feature = "columnar", not(feature = "enable_long_row"))) {
        kinds.extend([("shape_union_col", " USING columnar"), ("shape_union_only", " USING column_only")]);
    }
    for (table, kind) in kinds {
        // A column-only table takes no key.
        let key = if kind == " USING column_only" { "" } else { " PRIMARY KEY" };
        ok(&db, &mut s, &format!("CREATE TABLE {table} (id int{key}, v text, n numeric(10,2)){kind}")).await;
        ok(&db, &mut s, &format!("INSERT INTO {table} SELECT g, 'v' || g, g + 0.5 FROM generate_series(1, 50) g")).await;
        ok(&db, &mut s, &format!("INSERT INTO {table} VALUES (60, NULL, NULL)")).await;
        let two = |a: i32, b: i32| {
            format!("SELECT v, n FROM {table} WHERE id = {a} UNION ALL SELECT v, n FROM {table} WHERE id = {b}")
        };
        for round in 0..3 {
            for a in 1..=12 {
                let b = 40 - a;
                let want = vec![format!("v{a}|{a}.50"), format!("v{b}|{b}.50")];
                assert_eq!(asked(&db, &mut s, &two(a, b)).await.unwrap(), want, "{table}, round {round}");
            }
        }
        if table == "shape_union_heap" && crate::core::storage_providers::file_sync::MAPS_FILES {
            let before = crate::core::rql::express::test_counters::answered_on(table);
            assert_eq!(asked(&db, &mut s, &two(3, 4)).await.unwrap(), ["v3|3.50", "v4|4.50"]);
            assert_eq!(crate::core::rql::express::test_counters::answered_on(table), before + 2, "one read a branch");
        }
        assert_eq!(asked(&db, &mut s, &two(5, 5)).await.unwrap(), ["v5|5.50", "v5|5.50"], "{table}");
        assert_eq!(asked(&db, &mut s, &two(99, 7)).await.unwrap(), ["v7|7.50"], "{table}");
        assert!(asked(&db, &mut s, &two(98, 99)).await.unwrap().is_empty(), "{table}");
        assert_eq!(asked(&db, &mut s, &two(60, 7)).await.unwrap(), ["NULL|NULL", "v7|7.50"], "{table}");
        let three = format!("{} UNION ALL SELECT v, n FROM {table} WHERE id = 1;", two(2, 3));
        assert_eq!(asked(&db, &mut s, &three).await.unwrap(), ["v2|2.50", "v3|3.50", "v1|1.50"], "{table}");
        ok(&db, &mut s, &format!("DELETE FROM {table} WHERE id = 7")).await;
        ok(&db, &mut s, &format!("INSERT INTO {table} VALUES (7, 'new', 0)")).await;
        assert_eq!(asked(&db, &mut s, &two(7, 8)).await.unwrap(), ["new|0.00", "v8|8.50"], "{table}");
        ok(&db, &mut s, "BEGIN").await;
        ok(&db, &mut s, &format!("INSERT INTO {table} VALUES (70, 'mine', 1)")).await;
        assert_eq!(asked(&db, &mut s, &two(70, 8)).await.unwrap(), ["mine|1.00", "v8|8.50"], "{table}");
        ok(&db, &mut s, "ROLLBACK").await;
        assert_eq!(asked(&db, &mut s, &two(70, 8)).await.unwrap(), ["v8|8.50"], "{table}");
        let error = asked(&db, &mut s, &format!("SELECT v FROM {table} WHERE id = 1 UNION ALL SELECT v FROM {table} WHERE id = 'x'"))
            .await
            .expect_err("not a number");
        assert!(error.contains("22P02"), "{table}: {error}");
    }

    ok(&db, &mut s, "ALTER TABLE shape_union_heap ADD COLUMN w int DEFAULT 9").await;
    let all = "SELECT * FROM shape_union_heap WHERE id = 1 UNION ALL SELECT * FROM shape_union_heap WHERE id = 2";
    for _ in 0..4 {
        assert_eq!(asked(&db, &mut s, all).await.unwrap(), ["1|v1|1.50|9", "2|v2|2.50|9"]);
    }
    ok(&db, &mut s, "ALTER TABLE shape_union_heap DROP COLUMN w").await;
    assert_eq!(asked(&db, &mut s, all).await.unwrap(), ["1|v1|1.50", "2|v2|2.50"]);

    // A role without the right is refused what the session has learned.
    ok(&db, &mut s, "CREATE ROLE shape_union_reader").await;
    ok(&db, &mut s, "SET ROLE shape_union_reader").await;
    let error = asked(&db, &mut s, all).await.expect_err("no right to read");
    assert!(error.contains("42501"), "{error}");
    ok(&db, &mut s, "RESET ROLE").await;
    assert_eq!(asked(&db, &mut s, all).await.unwrap(), ["1|v1|1.50", "2|v2|2.50"]);
}
