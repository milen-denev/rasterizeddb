//! Forms of a query that were refused or read another way: names a query
//! gives twice, `ISNULL`, a `WITH` before `VALUES`, assignments that need a
//! cast, `character(n)` beside `varchar`. Every answer is PostgreSQL 18's.

use rclite::Arc;

use super::feature_round_tests::{Placed, db_for, ok, q};
use super::owner_tests::{Session, session};
use crate::core::database::Database;

const SETUP: &[&str] = &[
    "CREATE TABLE la (id INT PRIMARY KEY, v INT)",
    "INSERT INTO la VALUES (1, 10), (2, 20)",
    "CREATE TABLE lb (id INT PRIMARY KEY, v INT)",
    "INSERT INTO lb VALUES (1, 100), (2, 200)",
];

async fn with_tables() -> (Placed, Session) {
    let db = db_for("").await;
    let mut s = session(&db);
    for sql in SETUP {
        ok(&db, &mut s, sql).await;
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

async fn all_refused(db: &Arc<Database>, s: &mut Session, cases: &[(&str, &str, &str)]) {
    for (sql, code, message) in cases {
        let (c, m) = refused(db, s, sql).await;
        assert_eq!((c.as_str(), m.as_str()), (*code, *message), "{sql}");
    }
}

/// Two columns of one name in a derived table, a lateral item or a `WITH`
/// query are both kept; only the name that may mean either is refused.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_name_given_twice_is_two_columns() {
    let (db, mut s) = with_tables().await;
    all_answer(
        &db,
        &mut s,
        &[
            ("SELECT * FROM (SELECT la.id, lb.id FROM la, lb) q ORDER BY 1, 2", &["1,1", "1,2", "2,1", "2,2"]),
            ("SELECT * FROM (SELECT * FROM la JOIN lb ON la.id = lb.id) q ORDER BY 1", &["1,10,1,100", "2,20,2,200"]),
            ("WITH q AS (SELECT la.id, lb.id, lb.v AS w FROM la JOIN lb USING (id)) SELECT q.*, w FROM q ORDER BY w", &["1,1,100,100", "2,2,200,200"]),
            ("SELECT * FROM la, LATERAL (SELECT la.v, lb.v FROM lb WHERE lb.id = la.id) l ORDER BY 1", &["1,10,10,100", "2,20,20,200"]),
            ("SELECT count(*) FROM (SELECT la.id, lb.id FROM la, lb) q", &["4"]),
            // By the place of the second, whatever it is called.
            ("SELECT la.id AS id, lb.id AS id FROM la, lb ORDER BY 1, 2 DESC", &["1,2", "1,1", "2,2", "2,1"]),
        ],
    )
    .await;
    all_refused(
        &db,
        &mut s,
        &[
            ("SELECT id FROM (SELECT la.id, lb.id FROM la, lb) q", "42702", "column reference \"id\" is ambiguous"),
            ("SELECT sum(q.id) FROM (SELECT la.id, lb.id FROM la, lb) q", "42702", "column reference \"id\" is ambiguous"),
            ("SELECT * FROM (SELECT la.id, lb.id FROM la, lb) q ORDER BY id", "42702", "ORDER BY \"id\" is ambiguous"),
        ],
    )
    .await;
}

/// `ISNULL` and `NOTNULL` after a value.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_short_null_tests() {
    let (db, mut s) = with_tables().await;
    ok(&db, &mut s, "INSERT INTO la VALUES (3, NULL)").await;
    ok(&db, &mut s, "CREATE VIEW lv AS SELECT id FROM la WHERE v ISNULL").await;
    all_answer(
        &db,
        &mut s,
        &[
            ("SELECT id FROM la WHERE v ISNULL", &["3"]),
            ("SELECT id FROM la WHERE v NOTNULL ORDER BY id", &["1", "2"]),
            ("SELECT v = 10 ISNULL, v NOTNULL FROM la ORDER BY id", &["f,t", "f,t", "t,f"]),
            ("SELECT id FROM lv", &["3"]),
        ],
    )
    .await;
}

/// A `WITH` before `VALUES` or before a query in parentheses, of a statement,
/// a view, a table made of it and the rows of an `INSERT`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_with_before_any_query() {
    let (db, mut s) = with_tables().await;
    ok(&db, &mut s, "CREATE TABLE wt (a INT, b INT)").await;
    ok(&db, &mut s, "CREATE VIEW wv AS WITH q AS (SELECT 7 AS x) VALUES (3), ((SELECT x FROM q))").await;
    ok(&db, &mut s, "CREATE TABLE wc AS WITH q AS (SELECT 7 AS x) (SELECT x FROM q)").await;
    ok(&db, &mut s, "CREATE TABLE wd AS WITH q AS (SELECT 7 AS x) (VALUES (1), (2))").await;
    all_answer(
        &db,
        &mut s,
        &[
            ("WITH q AS (SELECT 7 AS x) (VALUES (2))", &["2"]),
            ("WITH q AS (SELECT 7 AS x) VALUES (2), ((SELECT x FROM q)) ORDER BY 1 DESC", &["7", "2"]),
            ("(VALUES (1), (2)) ORDER BY 1 DESC LIMIT 1", &["2"]),
            ("SELECT column1 FROM wv ORDER BY 1", &["3", "7"]),
            ("SELECT x FROM wc", &["7"]),
            ("SELECT column1 FROM wd ORDER BY 1", &["1", "2"]),
            ("INSERT INTO wt WITH q AS (SELECT 1 AS x) (SELECT x, x FROM q) RETURNING a, b", &["1,1"]),
            ("INSERT INTO wt (a) WITH q AS (SELECT 2 AS x) (VALUES ((SELECT x FROM q))) RETURNING a, b", &["2,NULL"]),
            ("INSERT INTO wt (WITH q AS (SELECT 3 AS x) SELECT x, x FROM q) RETURNING a", &["3"]),
            ("INSERT INTO wt (b, a) (WITH q AS (SELECT 4 AS x) SELECT x, x + 1 FROM q UNION ALL SELECT 6, 7) RETURNING a", &["5", "7"]),
            ("INSERT INTO wt (VALUES (8, 9)) RETURNING b", &["9"]),
            ("SELECT count(*) FROM wt", &["6"]),
            // One that has more after it, in parentheses.
            ("SELECT * FROM (VALUES (1, 2) UNION ALL VALUES (2, 3)) s ORDER BY 1", &["1,2", "2,3"]),
            ("SELECT * FROM (VALUES (1), (2) ORDER BY 1 DESC LIMIT 1) s(i)", &["2"]),
            ("WITH s(i, b) AS (VALUES (1, 2) UNION ALL VALUES (2, 3)) SELECT * FROM s ORDER BY 1", &["1,2", "2,3"]),
            ("SELECT 'y' WHERE EXISTS (VALUES (1) UNION VALUES (2)) AND 1 IN (VALUES (1) UNION VALUES (2))", &["y"]),
        ],
    )
    .await;
    all_refused(
        &db,
        &mut s,
        &[
            ("INSERT INTO wt WITH q AS (SELECT 1) (WITH r AS (SELECT 2 AS b) SELECT b, b FROM r)", "42601", "multiple WITH clauses not allowed"),
            ("SELECT * FROM ((SELECT 1 LIMIT 1) LIMIT 1) q", "42601", "multiple LIMIT clauses not allowed"),
        ],
    )
    .await;
}

/// `MERGE … USING a JOIN b`, whose tables' columns are read by their names.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_merge_reads_a_join() {
    let (db, mut s) = with_tables().await;
    ok(&db, &mut s, "INSERT INTO la VALUES (3, 30)").await;
    ok(&db, &mut s, "CREATE TABLE mt (k INT PRIMARY KEY, y INT)").await;
    ok(&db, &mut s, "INSERT INTO mt VALUES (1, 0)").await;
    all_answer(
        &db,
        &mut s,
        &[
            (
                "MERGE INTO mt USING la LEFT JOIN lb USING (id) ON mt.k = la.id WHEN MATCHED THEN UPDATE SET y = lb.v \
                 WHEN NOT MATCHED THEN INSERT (k, y) VALUES (id, la.v) RETURNING merge_action(), *",
                &["UPDATE,1,10,100,1,100", "INSERT,2,20,200,2,20", "INSERT,3,30,NULL,3,30"],
            ),
            (
                "MERGE INTO mt t USING (la a JOIN lb b ON a.id = b.id) ON t.k = a.id WHEN MATCHED AND b.v > 100 THEN DELETE \
                 WHEN MATCHED THEN UPDATE SET y = (SELECT max(la.v) FROM la) + b.v RETURNING k, a.v + b.v",
                &["1,110", "2,220"],
            ),
            ("MERGE INTO mt USING (SELECT 3 AS n) ON k = n WHEN MATCHED THEN UPDATE SET y = n RETURNING y", &["3"]),
            ("SELECT k, y FROM mt ORDER BY k", &["1,130", "3,3"]),
        ],
    )
    .await;
    all_refused(
        &db,
        &mut s,
        &[(
            "MERGE INTO mt USING la JOIN lb ON la.id = lb.id ON k = la.id WHEN MATCHED THEN UPDATE SET y = v",
            "42702",
            "column reference \"v\" is ambiguous",
        )],
    )
    .await;
}

/// Times beside intervals and dates, and addresses as text.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_type_beside_another() {
    let (db, mut s) = with_tables().await;
    ok(&db, &mut s, "CREATE TABLE ty (id INT, a TIME[], b INTERVAL[], i INET[], t TIME, d DATE, n INT[])").await;
    ok(&db, &mut s, "INSERT INTO ty VALUES (1, '{10:00}', '{1 day}', '{10.0.0.1,10.0.0.0/8,::1}', '10:00', '2020-01-01', '{4,5}')").await;
    ok(&db, &mut s, "INSERT INTO ty (id, b) VALUES (2, '{2 days}')").await;
    all_answer(
        &db,
        &mut s,
        &[
            // A `time[]` becomes an `interval[]`; a `time` and an `interval` are two types.
            ("SELECT a FROM ty WHERE id = 1 UNION ALL SELECT b FROM ty", &["{10:00:00}", "{\"1 day\"}", "{\"2 days\"}"]),
            ("SELECT coalesce(a, b) FROM ty ORDER BY id", &["{10:00:00}", "{\"2 days\"}"]),
            ("SELECT i::text[], i, array_to_string(i, '|') FROM ty WHERE id = 1", &[
                "{10.0.0.1/32,10.0.0.0/8,::1/128},{10.0.0.1,10.0.0.0/8,::1},10.0.0.1|10.0.0.0/8|::1",
            ]),
            ("SELECT id FROM ty WHERE '10.0.0.1/32' = ANY (i::text[])", &["1"]),
            ("SELECT q.unnest FROM (SELECT unnest(n)::text FROM ty) q ORDER BY 1", &["4", "5"]),
        ],
    )
    .await;
    all_refused(
        &db,
        &mut s,
        &[
            ("SELECT t FROM ty UNION SELECT d FROM ty", "42846", "UNION could not convert type date to time without time zone"),
            ("SELECT coalesce(t, d) FROM ty", "42846", "COALESCE could not convert type date to time without time zone"),
            ("SELECT CASE WHEN id = 1 THEN t ELSE d END FROM ty", "42846", "CASE/WHEN could not convert type time without time zone to date"),
            ("SELECT coalesce(t, '1 hour'::interval) FROM ty", "42804", "COALESCE types time without time zone and interval cannot be matched"),
            ("SELECT ARRAY['10:00'::time, '1 hour'::interval]", "42804", "ARRAY types time without time zone and interval cannot be matched"),
            ("SELECT ARRAY['2020-01-01'::date, '1 hour'::interval]", "42804", "ARRAY types date and interval cannot be matched"),
        ],
    )
    .await;
}

/// What a column does not take without a cast: an enum a text, a time a date,
/// in its `DEFAULT` too.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_assignment_makes_no_other_cast() {
    let (db, mut s) = with_tables().await;
    for sql in [
        "CREATE TYPE en AS ENUM ('x', 'y')",
        "CREATE TABLE te (id INT PRIMARY KEY, a en[], e en, t TEXT, ta TEXT[])",
        "INSERT INTO te VALUES (1, '{x}', 'x', 'y', '{y}')",
        "INSERT INTO te (id, a, e) VALUES (2, ARRAY['x']::en[], 'y'::en)",
        "UPDATE te SET a = ta::en[], e = t::en, t = e WHERE id = 1",
        "CREATE TABLE tm (id INT, a TIME DEFAULT now(), b INTERVAL DEFAULT '10:00'::time, d DATE DEFAULT now())",
        "CREATE TABLE tj (id INT PRIMARY KEY, j JSON, b JSONB, t TEXT)",
        "INSERT INTO tj VALUES (1, '{\"a\":  1}', '{\"q\":   2}')",
        "INSERT INTO tj VALUES (1, '{\"a\":  1}', '{\"q\":   3}') ON CONFLICT (id) DO UPDATE SET j = excluded.b, t = excluded.b, b = excluded.b",
    ] {
        ok(&db, &mut s, sql).await;
    }
    all_answer(
        &db,
        &mut s,
        &[
            ("SELECT a, e, t FROM te ORDER BY id", &["{y},y,x", "{x},y,NULL"]),
            ("SELECT j, t, b FROM tj", &["{\"q\": 3},{\"q\": 3},{\"q\": 3}"]),
        ],
    )
    .await;
    let array = "column \"a\" is of type en[] but expression is of type text[]";
    let time = "column \"a\" is of type time without time zone but default expression is of type date";
    all_refused(
        &db,
        &mut s,
        &[
            ("UPDATE te SET a = '{x}'::text[]", "42804", array),
            ("UPDATE te SET a = ta", "42804", array),
            ("INSERT INTO te VALUES (3, ARRAY['x'::text])", "42804", array),
            ("INSERT INTO te (id, a) SELECT 3, ta FROM te", "42804", array),
            ("UPDATE te SET e = t", "42804", "column \"e\" is of type en but expression is of type text"),
            ("CREATE TABLE td (a TIME DEFAULT current_date)", "42804", time),
            ("CREATE TABLE td (a TIME DEFAULT '2020-01-01'::date)", "42804", time),
            ("ALTER TABLE tm ALTER COLUMN a SET DEFAULT current_date", "42804", time),
            ("ALTER TABLE tm ADD COLUMN z DATE DEFAULT '10:00'::time", "42804", "column \"z\" is of type date but default expression is of type time without time zone"),
        ],
    )
    .await;
}

/// The blanks a `character varying` ends in count for nothing beside a
/// `character(n)`: in a row, an `IS DISTINCT FROM`, and a subquery that reads
/// the outer row, by whatever name.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_varying_text_beside_a_padded_one() {
    let (db, mut s) = with_tables().await;
    for sql in [
        "CREATE TABLE va (id INT PRIMARY KEY, v VARCHAR(10), c CHAR(5), s TEXT, u INT)",
        "INSERT INTO va VALUES (1,'ab','ab','ab',1), (2,'ab  ','ab','ab  ',2), (3,'q','zz','z',NULL)",
        "CREATE TABLE vb (id INT PRIMARY KEY, c CHAR(5), v VARCHAR(8), u INT)",
        "INSERT INTO vb VALUES (1,'ab','ab ',1), (2,'ab','zz',2)",
        "CREATE VIEW vw AS SELECT c, v FROM vb",
    ] {
        ok(&db, &mut s, sql).await;
    }
    for (condition, rows) in [
        ("(v, id) IN (SELECT c, 2 FROM vb)", &["2"][..]),
        ("(v, id) NOT IN (SELECT c, 2 FROM vb)", &["1", "3"]),
        ("(v, id) = ANY (SELECT c, 2 FROM vb)", &["2"]),
        ("(a.v, a.u) IN (SELECT c, u FROM vb)", &["1", "2"]),
        ("(v, id) IS NOT DISTINCT FROM (c, id)", &["1", "2"]),
        ("(v, id) IS DISTINCT FROM (c, id)", &["3"]),
        ("(c, id) IS NOT DISTINCT FROM ('ab', 1)", &["1"]),
        ("(u, id) IS NOT DISTINCT FROM ((SELECT 2), id)", &["2"]),
        ("v IS DISTINCT FROM 'ab'::bpchar", &["3"]),
        ("v IS NOT DISTINCT FROM c", &["1", "2"]),
        ("NOT (v IS NOT DISTINCT FROM c)", &["3"]),
        ("v = c::char(5)", &["1", "2"]),
        ("v IN (c::char(5), 'zz')", &["1", "2"]),
        ("v = (SELECT a.c::char(5))", &["1", "2"]),
        ("a.v IN (SELECT c FROM vb)", &["1", "2"]),
        ("v IN (SELECT b.c FROM vb b WHERE b.u = a.id)", &["1", "2"]),
        ("v NOT IN (SELECT b.c FROM vb b WHERE b.u = a.id)", &["3"]),
        ("v <= ANY (SELECT c FROM vb WHERE id = 1)", &["1", "2"]),
        ("EXISTS (SELECT 1 FROM vb b WHERE b.id = a.id AND b.c = a.v)", &["1", "2"]),
        // Out of a join, a view, a derived table or a `WITH` query.
        ("v IN (SELECT x.c FROM vb y JOIN vb x ON true)", &["1", "2"]),
        ("v IN (SELECT c FROM vw)", &["1", "2"]),
        ("v IN (SELECT x.c FROM (SELECT c FROM vb) x)", &["1", "2"]),
        ("v NOT IN (SELECT x.c FROM (SELECT c FROM vb) x)", &["3"]),
        ("v IN (WITH x AS (SELECT c FROM vb) SELECT c FROM x)", &["1", "2"]),
        ("c IN (SELECT x.v FROM (SELECT v FROM vb) x)", &["1", "2", "3"]),
        ("(v, id) IN (SELECT x.c, 2 FROM (SELECT c FROM vb) x)", &["2"]),
        ("v = ANY (SELECT x.c FROM (SELECT c FROM vb) x)", &["1", "2"]),
        ("v = (SELECT x.c FROM (SELECT c FROM vb WHERE id = 1) x)", &["1", "2"]),
        ("c = (SELECT x.v FROM (SELECT v FROM vb WHERE id = 1) x)", &["1", "2"]),
        ("EXISTS (SELECT 1 FROM vw WHERE vw.c = a.v)", &["1", "2"]),
        ("EXISTS (SELECT 1 FROM (SELECT c, u FROM vb) x WHERE x.c = a.v AND x.u <= a.id)", &["1", "2"]),
        // A text's count.
        ("a.s IN (SELECT c FROM vb)", &["1"]),
        ("a.s IN (SELECT x.c FROM (SELECT c FROM vb) x)", &["1"]),
        ("s IS NOT DISTINCT FROM c", &["1"]),
    ] {
        let sql = format!("SELECT id FROM va a WHERE {condition} ORDER BY id");
        assert_eq!(cells(&db, &mut s, &sql).await, rows, "{sql}");
    }
    all_answer(
        &db,
        &mut s,
        &[
            ("SELECT a.id, b.id FROM va a JOIN vb b ON a.v IS NOT DISTINCT FROM b.c ORDER BY 1, 2", &["1,1", "1,2", "2,1", "2,2"]),
            ("SELECT a.id, b.id FROM va a JOIN vb b ON a.id = b.id WHERE a.v IS DISTINCT FROM b.c", &[]),
            ("SELECT a.id, (SELECT count(*) FROM vb b WHERE b.c = a.v) FROM va a ORDER BY 1", &["1,2", "2,2", "3,0"]),
        ],
    )
    .await;
}

/// A table made of a query keeps the object identifiers it has, those out of
/// the catalogue too; and a view over the catalogue is described without
/// asking for itself.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_table_made_of_object_identifiers() {
    let (db, mut s) = with_tables().await;
    for sql in [
        "CREATE TABLE rr (id INT PRIMARY KEY, c REGCLASS, o OID, w TEXT)",
        "INSERT INTO rr VALUES (1, 'rr', 23, 'int4'), (2, NULL, 25, 'text')",
        "CREATE VIEW vv AS SELECT c.relname, n.nspname FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace",
        "CREATE TABLE t1 AS SELECT 'rr'::regclass",
        "CREATE TABLE t2 AS SELECT oid::regclass AS c, relname FROM pg_class WHERE relname = 'rr'",
        "CREATE TABLE t3 AS SELECT attrelid::regclass, atttypid::regtype FROM pg_attribute WHERE attrelid = 'rr'::regclass AND attname = 'w'",
        "CREATE TABLE t4 AS SELECT o::regtype AS t, count(*) FROM rr GROUP BY o::regtype",
        "CREATE TABLE t5 AS SELECT 5::oid, 'x'::name",
        // A column's own name and an alias stand.
        "CREATE TABLE t6 (text NAME, int8 OID)",
        "CREATE TABLE t7 AS SELECT *, relname AS varchar FROM t6, t2",
        "CREATE TABLE t8 AS SELECT text, 5::oid AS int8 FROM t6",
        // With no row, and with no value.
        "CREATE TABLE t9 AS SELECT c, w FROM rr WHERE id > 9",
        "CREATE TABLE tn AS SELECT c, w FROM rr WHERE id = 2",
    ] {
        ok(&db, &mut s, sql).await;
    }
    all_answer(
        &db,
        &mut s,
        &[
            ("SELECT * FROM t1", &["rr"]),
            ("SELECT * FROM tn", &["NULL,text"]),
            ("SELECT * FROM t2", &["rr,rr"]),
            ("SELECT * FROM t3", &["rr,text"]),
            ("SELECT * FROM t4 ORDER BY t", &["integer,1", "text,1"]),
            (
                "SELECT attrelid::regclass, attname, format_type(atttypid, atttypmod) FROM pg_attribute \
                 WHERE attrelid IN ('t1'::regclass, 't2'::regclass, 't3'::regclass, 't4'::regclass, 't5'::regclass) AND attnum > 0 \
                 ORDER BY attrelid::regclass::text, attnum",
                &[
                    "t1,regclass,regclass",
                    "t2,c,regclass",
                    "t2,relname,name",
                    "t3,attrelid,regclass",
                    "t3,atttypid,regtype",
                    "t4,t,regtype",
                    "t4,count,bigint",
                    "t5,oid,oid",
                    "t5,name,name",
                ],
            ),
            (
                "SELECT attrelid::regclass, attname, format_type(atttypid, atttypmod) FROM pg_attribute \
                 WHERE attrelid IN ('t7'::regclass, 't8'::regclass, 't9'::regclass, 'tn'::regclass) AND attnum > 0 ORDER BY attrelid::regclass::text, attnum",
                &[
                    "t7,text,name",
                    "t7,int8,oid",
                    "t7,c,regclass",
                    "t7,relname,name",
                    "t7,varchar,name",
                    "t8,text,name",
                    "t8,int8,oid",
                    "t9,c,regclass",
                    "t9,w,text",
                    "tn,c,regclass",
                    "tn,w,text",
                ],
            ),
            ("SELECT oid::regclass::oid = 'rr'::regclass::oid FROM pg_class WHERE relname = 'rr'", &["t"]),
            ("SELECT nspname FROM vv WHERE relname = 'rr'", &["public"]),
            ("SELECT w::regtype FROM rr ORDER BY id", &["integer", "text"]),
        ],
    )
    .await;
}

/// A `regclass` worked out of a text, or returned by a function that is run,
/// is shown as its name, as PostgreSQL 18 shows it.
#[tokio::test]
async fn object_identifiers_that_are_computed_are_shown_by_name() {
    let (db, mut s) = with_tables().await;
    for sql in [
        "CREATE TABLE rr1 (id int)",
        "INSERT INTO rr1 VALUES (1)",
        "CREATE FUNCTION k1() RETURNS TABLE(c regclass, t regtype) LANGUAGE plpgsql AS $$ BEGIN c := 'rr1'; t := 'int4'; RETURN NEXT; \
         RETURN QUERY SELECT 'rr1'::regclass, 'text'::regtype; END $$",
        "CREATE FUNCTION k2() RETURNS regclass LANGUAGE plpgsql AS $$ DECLARE n int := 0; BEGIN FOR i IN 1..2 LOOP n := n + 1; END LOOP; \
         RETURN 'rr1'::regclass; END $$",
        "CREATE FUNCTION k3() RETURNS SETOF regproc LANGUAGE plpgsql AS $$ BEGIN RETURN NEXT 'now'::regproc; RETURN QUERY SELECT 'now'::regproc; END $$",
    ] {
        ok(&db, &mut s, sql).await;
    }
    all_answer(
        &db,
        &mut s,
        &[
            ("SELECT ('rr' || id)::regclass FROM rr1", &["rr1"]),
            ("SELECT ('rr' || id)::regclass::text FROM rr1", &["rr1"]),
            ("SELECT 'a ' || ('rr' || id)::regclass FROM rr1", &["a rr1"]),
            ("SELECT id FROM rr1 WHERE ('rr' || id)::regclass = 'rr1'::regclass", &["1"]),
            ("SELECT * FROM k1()", &["rr1,integer", "rr1,text"]),
            ("SELECT c::text FROM k1()", &["rr1", "rr1"]),
            ("SELECT k2()", &["rr1"]),
            ("SELECT pg_typeof(k2())", &["regclass"]),
            ("SELECT * FROM k3()", &["now", "now"]),
        ],
    )
    .await;
    all_refused(&db, &mut s, &[("SELECT ('nosuch' || id)::regclass FROM rr1", "42P01", "relation \"nosuch1\" does not exist")]).await;
}

/// Where a locking clause is refused over an outer join, as PostgreSQL 18
/// does: a condition no row of NULLs passes makes the join an inner one.
#[tokio::test]
async fn an_outer_joins_nullable_side_is_locked_where_its_rows_are_there() {
    let (db, mut s) = with_tables().await;
    for sql in [
        "CREATE TABLE rt (id int PRIMARY KEY, v int, g int)",
        "CREATE TABLE ru (rid int PRIMARY KEY, id int, w int, g int)",
        "INSERT INTO rt VALUES (1, 7, 1), (2, 8, 2), (3, 7, 2)",
        "INSERT INTO ru VALUES (1, 1, 5, 2), (2, 2, 6, 1)",
    ] {
        ok(&db, &mut s, sql).await;
    }
    for sql in [
        "select rt.id from rt left join ru on rt.id=ru.id for update of rt",
        "select rt.id from rt left join ru on rt.id=ru.id where w = 5 for update",
        "select rt.id from rt left join ru on rt.id=ru.id where ru.w = 5 for update",
        "select rt.id from rt left join ru on rt.id=ru.id where ru.rid=1 or ru.rid=2 for update",
        "select rt.id from rt left join ru on rt.id=ru.id where abs(ru.w)=5 for update",
        "select rt.id from rt left join ru on rt.id=ru.id where (ru.id is null) = false for update",
        "select rt.id from rt left join ru on rt.id=ru.id where not (rt.v=7 or ru.id is null) for update",
        "select rt.id from rt left join ru on rt.id=ru.id where not (ru.id is null) for update",
        "select rt.id from rt left join ru on rt.id=ru.id where ru.id is not null for update",
        "select rt.id from rt left join ru on rt.id=ru.id where ru.id notnull for update",
        "select rt.id from rt left join ru on rt.id=ru.id where ru.w + 1 > 2 for update",
        "select rt.id from rt left join ru on rt.id=ru.id where ru.w between 5 and 5 for update",
        "select rt.id from rt left join ru on rt.id=ru.id where ru.w in (5,6) for update",
        "select rt.id from rt left join ru on rt.id=ru.id where ru.w not in (5) for update",
        "select rt.id from rt left join ru on rt.id=ru.id where ru.w = any(array[5]) for update",
        "select rt.id from rt left join ru on rt.id=ru.id where (ru.w=5) is true for update",
        "select rt.id from rt left join ru on rt.id=ru.id where (ru.w=5) is not unknown for update",
        "select rt.id from rt left join ru on rt.id=ru.id where rt.v = ru.w + 2 for update",
        "select rt.id from rt left join ru on rt.id=ru.id where ru.w::text like '5%' for update",
        "select rt.id from rt left join ru on rt.id=ru.id where ru.w in (select 5) for update",
        "select rt.id from rt left join ru on rt.id=ru.id where exists (select 1 where ru.w=5) for update",
        "select rt.id from rt left join ru on rt.id=ru.id where (ru.w, ru.g) = (5,2) for update",
        "select rt.id from rt left join ru on rt.id=ru.id where (ru.w, rt.g) is not null for update",
        "select rt.id from rt left join ru on rt.id=ru.id where ru.w=5 and rt.v=7 for update",
        "select rt.id from rt left join ru on rt.id=ru.id where (ru.w=5 and rt.v=7) or ru.w=6 for update",
        "select rt.id from ru full join rt on rt.id=ru.id where rt.v=7 for update of rt",
        "select rt.id from ru full join rt on rt.id=ru.id where rt.v=7 and ru.w=5 for update",
        "select rt.id from rt left join ru on rt.id=ru.id join ru r2 on r2.id=ru.id for update",
        "select rt.id from rt left join ru on rt.id=ru.id left join ru r2 on r2.id=ru.id where r2.w=5 for update",
        "select rt.id from rt left join ru using (id) where rid=1 for update",
        "select rt.id from rt left join (select * from ru) u on rt.id=u.id where u.w=5 for update",
        "select rt.id from rt left join ru on rt.id=ru.id where ru.w=5 for share of ru nowait",
        "select id from (select rt.id from rt left join ru on rt.id=ru.id where ru.w=5) d for update",
        "select rt.id from rt left join ru on rt.id=ru.id where not ru.w=5 for update",
        "select rt.id from rt left join ru on rt.id=ru.id where ru.w=ru.g for update",
        "select rt.id from rt left join ru on rt.id=ru.id where ru.w=5 or ru.g=1 for update",
    ] {
        q(&db, &mut s, sql).await.unwrap_or_else(|e| panic!("{sql}: {e:?}"));
    }
    let refused = [
        "select rt.id from rt left join ru on rt.id=ru.id for update",
        "select rt.id from rt left join ru on rt.id=ru.id for update of ru",
        "select rt.id from rt left join ru on rt.id=ru.id where v = 7 for update",
        "select rt.id from rt left join ru on rt.id=ru.id where ru.rid=1 or ru.rid is null for update",
        "select rt.id from rt left join ru on rt.id=ru.id where coalesce(ru.w,1)=5 for update",
        "select rt.id from rt left join ru on rt.id=ru.id where (ru.id is null) is false for update",
        "select rt.id from rt left join ru on rt.id=ru.id where not (rt.v=7 and ru.id is null) for update",
        "select rt.id from rt left join ru on rt.id=ru.id where case when ru.w=5 then true else false end for update",
        "select rt.id from rt left join ru on rt.id=ru.id where ru.w is distinct from 5 for update",
        "select rt.id from rt left join ru on rt.id=ru.id where ru.w is not distinct from 5 for update",
        "select rt.id from rt left join ru on rt.id=ru.id where (ru.w=5) is not true for update",
        "select rt.id from rt left join ru on rt.id=ru.id where (ru.w=5) is not false for update",
        "select rt.id from rt left join ru on rt.id=ru.id where (ru.w=5) is unknown for update",
        "select rt.id from rt left join ru on rt.id=ru.id where nullif(ru.w,1)=5 for update",
        "select rt.id from rt left join ru on rt.id=ru.id where greatest(ru.w,1)=5 for update",
        "select rt.id from rt left join ru on rt.id=ru.id where concat(ru.w,'')='5' for update",
        "select rt.id from rt left join ru on rt.id=ru.id where (ru.w=5 and rt.v=7) or rt.v=8 for update",
        "select rt.id from rt left join ru on rt.id=ru.id where ru.w=5 and false for update",
        "select rt.id from rt left join ru on rt.id=ru.id where false for update",
        "select rt.id from rt left join ru on rt.id=ru.id where null for update",
        "select rt.id from ru right join rt on rt.id=ru.id for update",
        "select rt.id from ru full join rt on rt.id=ru.id for update",
        "select rt.id from ru full join rt on rt.id=ru.id where rt.v=7 for update",
        "select rt.id from ru full join rt on rt.id=ru.id where rt.v=7 for update of ru",
        "select rt.id from rt left join ru using (id) where id=1 for update",
        "select rt.id from rt natural left join ru for update",
        "select rt.id from rt left join (select * from ru) u on rt.id=u.id for update",
        "select id from rt where exists (select 1 from rt a left join ru on a.id=ru.id for update)",
        "with q as (select a.id from rt a left join ru on a.id=ru.id for update) select * from q",
        "select rt.id from rt left join ru on rt.id=ru.id where ru is not null for update",
        "select rt.id from rt left join ru on rt.id=ru.id where ru is null for update",
        "select rt.id from rt left join ru on rt.id=ru.id where coalesce(ru.w=5,false) for update",
        "select rt.id from rt left join ru on rt.id=ru.id where ru.w=5 or rt.v=7 for update",
    ];
    let refused = refused.map(|sql| (sql, "0A000", "FOR UPDATE cannot be applied to the nullable side of an outer join"));
    all_refused(&db, &mut s, &refused).await;
}

/// A field of a row that a set operation or a recursive `WITH` gives has the
/// type its first part writes.
#[tokio::test]
async fn a_field_of_a_row_of_a_set_operation() {
    let (db, mut s) = with_tables().await;
    all_answer(
        &db,
        &mut s,
        &[
            ("SELECT (q.r).f1 FROM (SELECT ROW(1, 'a') AS r UNION ALL SELECT ROW(2, 'b')) q ORDER BY 1", &["1", "2"]),
            ("SELECT (r).f1 FROM (SELECT ROW(1, 'a') AS r UNION ALL SELECT NULL) q ORDER BY 1", &["1", "NULL"]),
            ("SELECT (q.u).i FROM (SELECT u FROM (SELECT 1 AS i, 2 AS j UNION ALL SELECT 3, 4) u) q ORDER BY 1", &["1", "3"]),
            ("SELECT (q.u).* FROM (SELECT u FROM (SELECT 1 AS i, 2 AS j UNION ALL SELECT 3, 4) u) q ORDER BY 1", &["1,2", "3,4"]),
            (
                "WITH RECURSIVE r AS (SELECT 1 AS i, 5 AS j UNION ALL SELECT i + 1, j FROM r WHERE i < 3) SELECT (q.r).i FROM (SELECT r FROM r) q ORDER BY 1",
                &["1", "2", "3"],
            ),
            ("SELECT (q.u).v FROM (SELECT la AS u FROM la UNION ALL SELECT la FROM la) q ORDER BY 1", &["10", "10", "20", "20"]),
            (
                "WITH RECURSIVE q(r, n) AS (SELECT ROW(1, 'a'::text), 1 UNION ALL SELECT ROW(n + 1, 'b'::text), n + 1 FROM q WHERE n < 3) \
                 SELECT (r).f1 + 1, (q.r).f2 FROM q ORDER BY 1",
                &["2,a", "3,b", "4,b"],
            ),
        ],
    )
    .await;
}

/// A case-insensitive column in the `HAVING` of a join, an element of an array
/// of its values, and a collation given in a `DISTINCT ON`.
#[tokio::test]
async fn a_case_insensitive_text_in_groups_of_a_join() {
    let (db, mut s) = with_tables().await;
    for sql in [
        "CREATE COLLATION ci (provider = icu, locale = 'und-u-ks-level2', deterministic = false)",
        "CREATE TABLE ca (id int PRIMARY KEY, n text COLLATE ci, g int)",
        "INSERT INTO ca VALUES (1, 'A', 1), (2, 'a', 1), (3, 'b', 2), (4, 'B', 2), (5, 'c', 3), (6, NULL, 3)",
        "CREATE TABLE cb (id int PRIMARY KEY, t text)",
        "INSERT INTO cb VALUES (1, 'a'), (2, 'b'), (3, 'B')",
    ] {
        ok(&db, &mut s, sql).await;
    }
    all_answer(
        &db,
        &mut s,
        &[
            ("SELECT g FROM ca GROUP BY g HAVING (array_agg(n ORDER BY id))[1] = 'B' ORDER BY 1", &["2"]),
            ("SELECT g, (array_agg(n ORDER BY id))[1] = 'B' FROM ca GROUP BY g ORDER BY 1", &["1,f", "2,t", "3,f"]),
            ("SELECT lower(a.n) FROM ca a JOIN cb b ON a.g = b.id GROUP BY a.n HAVING a.n = 'B'", &["b"]),
            ("SELECT lower(a.n) FROM ca a JOIN cb b ON a.g = b.id GROUP BY a.n HAVING count(a.n) > 1 ORDER BY 1", &["a", "b"]),
            ("SELECT a.g FROM ca a JOIN cb b ON a.g = b.id GROUP BY a.g HAVING bool_or(a.n = 'B') ORDER BY 1", &["2"]),
            ("SELECT a.g FROM ca a JOIN cb b ON a.g = b.id GROUP BY a.g HAVING count(DISTINCT a.n) = 1 ORDER BY 1", &["1", "2", "3"]),
            ("SELECT a.g FROM ca a JOIN cb b ON a.g = b.id GROUP BY a.g HAVING max(a.n) = 'B' ORDER BY 1", &["2"]),
            ("SELECT DISTINCT ON (t COLLATE ci) t COLLATE ci, id FROM cb ORDER BY t COLLATE ci, id", &["a,1", "b,2"]),
            ("SELECT DISTINCT ON (t COLLATE ci) id, t COLLATE ci FROM cb ORDER BY t COLLATE ci, id", &["1,a", "2,b"]),
            ("SELECT DISTINCT ON (id) t COLLATE ci FROM cb ORDER BY id", &["a", "b", "B"]),
            ("SELECT * FROM (SELECT id, t COLLATE ci FROM cb ORDER BY t COLLATE ci DESC, id) q", &["2,b", "3,B", "1,a"]),
        ],
    )
    .await;
}

/// A name there is none of is told before a pattern that is wrong.
#[tokio::test]
async fn an_undefined_name_is_told_before_a_wrong_pattern() {
    let (db, mut s) = with_tables().await;
    ok(&db, &mut s, "CREATE TABLE pt (id int PRIMARY KEY, w text)").await;
    ok(&db, &mut s, "INSERT INTO pt VALUES (1, 'a')").await;
    let wrong = "invalid regular expression: parentheses () not balanced";
    all_refused(
        &db,
        &mut s,
        &[
            ("SELECT id FROM pt WHERE w ~ '('", "2201B", wrong),
            ("SELECT nosuch FROM pt WHERE w ~ '('", "42703", "column \"nosuch\" does not exist"),
            ("SELECT id FROM pt WHERE nosuch ~ '('", "42703", "column \"nosuch\" does not exist"),
            ("SELECT id FROM pt WHERE w ~ '(' AND nosuch = 1", "42703", "column \"nosuch\" does not exist"),
        ],
    )
    .await;
}

/// A view's column list names columns by their place; a name kept twice is
/// refused, one a query leaves out too.
#[tokio::test]
async fn a_view_names_the_columns_of_a_query_that_repeats_them() {
    let (db, mut s) = with_tables().await;
    for sql in [
        "CREATE VIEW n1 (a, b) AS SELECT 1, 2",
        "CREATE VIEW n2 (a, b) AS WITH q AS (SELECT 1 AS x) SELECT x, x + 1 AS x FROM q ORDER BY 1",
        "CREATE VIEW n3 (a) AS SELECT 1, 2",
        "CREATE VIEW n4 (a, b) AS SELECT la.id, lb.id FROM la JOIN lb ON la.v * 10 = lb.v",
        "CREATE MATERIALIZED VIEW n5 (a, b) AS SELECT 1, 2",
        "CREATE TABLE n6 (a) AS SELECT 1, 2",
    ] {
        ok(&db, &mut s, sql).await;
    }
    all_answer(
        &db,
        &mut s,
        &[
            ("SELECT b, a FROM n1 WHERE a = 1", &["2,1"]),
            ("SELECT b FROM n2", &["2"]),
            ("SELECT a, \"?column?\" FROM n3", &["1,2"]),
            ("SELECT b FROM n4 ORDER BY a DESC", &["2", "1"]),
            ("SELECT b FROM n5", &["2"]),
            ("SELECT \"?column?\" FROM n6", &["2"]),
        ],
    )
    .await;
    let twice = "column \"?column?\" specified more than once";
    all_refused(
        &db,
        &mut s,
        &[
            ("CREATE VIEW n7 AS SELECT 1, 2", "42701", twice),
            ("CREATE VIEW n7 (a) AS SELECT 1, 2, 3", "42701", twice),
            ("CREATE TABLE n7 AS SELECT 1, 2", "42701", twice),
            ("SELECT 1, NULL INTO n7", "42701", twice),
            ("CREATE VIEW n7 (a, a) AS SELECT 1, 2", "42701", "column \"a\" specified more than once"),
        ],
    )
    .await;
}

/// A view written with `*` keeps its columns' enum types, as one that names
/// them does: it sorted them by their labels' spelling.
#[tokio::test]
async fn a_view_of_a_star_sorts_an_enum_by_its_order() {
    let (db, mut s) = with_tables().await;
    for sql in [
        "CREATE TYPE mood AS ENUM ('sad', 'ok', 'happy')",
        "CREATE TABLE tm (id INT PRIMARY KEY, m mood, n INT)",
        "INSERT INTO tm VALUES (1, 'happy', 1), (2, 'sad', 2), (3, 'ok', 3)",
        "CREATE VIEW m1 AS SELECT * FROM tm",
        "CREATE VIEW m2 AS SELECT tm.* FROM tm WHERE id > 0",
        "CREATE MATERIALIZED VIEW m3 AS SELECT * FROM tm",
        "CREATE VIEW m4 AS SELECT * FROM m1",
        "CREATE VIEW m5 (a, b, c) AS SELECT * FROM tm",
        "CREATE VIEW m6 AS SELECT la.v, tm.* FROM la JOIN tm ON tm.id = la.id",
    ] {
        ok(&db, &mut s, sql).await;
    }
    for view in ["m1", "m2", "m3", "m4"] {
        let sorted = format!("SELECT m FROM {view} ORDER BY m");
        let ends = format!("SELECT min(m), max(m) FROM {view}");
        let above = format!("SELECT m FROM {view} WHERE m > 'ok'");
        all_answer(&db, &mut s, &[(&sorted, &["sad", "ok", "happy"]), (&ends, &["sad,happy"]), (&above, &["happy"])]).await;
    }
    all_answer(
        &db,
        &mut s,
        &[
            ("SELECT b FROM m5 ORDER BY b DESC", &["happy", "ok", "sad"]),
            ("SELECT m, v FROM m6 ORDER BY m", &["sad,20", "happy,10"]),
            ("SELECT DISTINCT m FROM m1 ORDER BY m", &["sad", "ok", "happy"]),
        ],
    )
    .await;
    // A column the table is given later is not the view's.
    ok(&db, &mut s, "ALTER TABLE tm ADD COLUMN later INT").await;
    all_answer(&db, &mut s, &[("SELECT m FROM m1 ORDER BY m", &["sad", "ok", "happy"])]).await;
}
