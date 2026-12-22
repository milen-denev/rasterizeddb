//! A quoted literal compared with a date, a time, an interval, a UUID or a
//! document takes that type on whichever side it stands: written first it was
//! compared as text and was false. And shapes that were refused: `(a, b) IS
//! NULL`, a row equality in a join's `ON`, and a correlated subquery of any
//! shape in `UPDATE … FROM`. The answers are PostgreSQL 18's.

use rasterizeddb_compat::TestServer;
use tokio_postgres::{Client, SimpleQueryMessage};

async fn client(server: &TestServer) -> Client {
    let (client, conn) = tokio_postgres::connect(&server.url(), tokio_postgres::NoTls).await.expect("connect");
    tokio::spawn(conn);
    client
}

/// The rows of `sql`, each starting with the mark its statement gives it.
async fn rows(c: &Client, sql: &str) -> Result<String, String> {
    let answer = c.simple_query(sql).await.map_err(|e| format!("{e} {:?}", e.as_db_error()))?;
    let rows: Vec<String> = answer
        .into_iter()
        .filter_map(|m| match m {
            SimpleQueryMessage::Row(r) => Some((0..r.len()).map(|i| r.get(i).unwrap_or("").to_string()).collect::<Vec<_>>().join("|")),
            _ => None,
        })
        .collect();
    Ok(rows.join(" "))
}

async fn check(statements: &[(&str, &str)]) {
    let server = TestServer::start().await.expect("server");
    let c = client(&server).await;
    let mut wrong = Vec::new();
    for (sql, expected) in statements {
        match rows(&c, sql).await {
            Ok(got) if got == *expected => {}
            got => {
                wrong.push(format!("{sql}\n  expected {expected}\n  got      {got:?}"));
                let _ = c.simple_query("ROLLBACK").await;
            }
        }
    }
    assert!(wrong.is_empty(), "{} of {} differ:\n{}", wrong.len(), statements.len(), wrong.join("\n"));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_literal_takes_the_other_sides_type_on_either_side() {
    check(WITH_A_TABLE).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_literal_beside_a_typed_constant_is_read_as_its_type() {
    check(CONSTANTS).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn row_tests_and_correlated_conditions_answer() {
    check(ROWS_AND_SUBQUERIES).await;
}

const WITH_A_TABLE: &[(&str, &str)] = &[
    (
        r#"create table one(i int primary key, d date); insert into one values (1,'2026-02-01');"#,
        "",
    ),
    (
        r#"SELECT 'a', '2026-02-01' = '2026-02-01'::date;"#,
        "a|t",
    ),
    (
        r#"SELECT 'b', '10' > 9::int;"#,
        "b|t",
    ),
    (
        r#"SELECT 'd', CASE WHEN '2026-02-01' = d THEN 1 ELSE 0 END FROM one;"#,
        "d|1",
    ),
    (
        r#"SELECT 'e', CASE WHEN '2026-2-1' = d THEN 1 ELSE 0 END FROM one;"#,
        "e|1",
    ),
    (
        r#"SELECT 'f', CASE WHEN '2026-02-01' = d + 0 THEN 1 ELSE 0 END FROM one;"#,
        "f|1",
    ),
    (
        r#"SELECT 'g', '2026-2-1' = d, d = '2026-2-1' FROM one;"#,
        "g|t|t",
    ),
    (
        r#"SELECT 'h', i FROM one WHERE '2026-2-1' = d;"#,
        "h|1",
    ),
    (
        r#"SELECT 'i', i FROM one WHERE '2026-2-1' = d + 0;"#,
        "i|1",
    ),
    (
        r#"SELECT 'j', '2026-02-01' BETWEEN d AND d + 1 FROM one;"#,
        "j|t",
    ),
    (
        r#"SELECT 'k', '2026-02-01' IN (d, d + 1) FROM one;"#,
        "k|t",
    ),
    (
        r#"SELECT 'l', '2026-02-01' IS DISTINCT FROM d FROM one;"#,
        "l|f",
    ),
    (
        r#"SELECT 'm', i FROM one WHERE '2026-02-01' BETWEEN d AND d + 1;"#,
        "m|1",
    ),
    (
        r#"SELECT 'p', i FROM one WHERE '2026-02-01' <= current_date + 36500;"#,
        "p|1",
    ),
    (
        r#"SELECT 'q', '1 day' = '24:00'::interval, '10:00' = '10:00:00'::time, '{1,2}' = '{1, 2}'::int[];"#,
        "q|t|t|t",
    ),
    (
        r#"SELECT 'r', count(*) FROM one WHERE '2026-01-01' < d OR false;"#,
        "r|1",
    ),
    (
        r#"SELECT 's', '{"a": 1}' = '{"a":1}'::jsonb;"#,
        "s|t",
    ),
    (
        r#"SELECT 't', '2026-02-01 10:00+00' = '2026-02-01 12:00+02'::timestamptz;"#,
        "t|t",
    ),
    (
        r#"SELECT 'u', 'A0000000-0000-0000-0000-000000000001' = 'a0000000-0000-0000-0000-000000000001'::uuid;"#,
        "u|t",
    ),
];

const CONSTANTS: &[(&str, &str)] = &[
    ("CREATE TABLE one (i int PRIMARY KEY); INSERT INTO one VALUES (1);", ""),
    (
        r#"SELECT 'a', i FROM one WHERE '2026-02-01' = '2026-02-01'::date;"#,
        "a|1",
    ),
    (
        r#"SELECT 'b', i FROM one WHERE '2026-01-01' < '2026-02-01'::date;"#,
        "b|1",
    ),
    (
        r#"SELECT 'f' WHERE '10' > 9;"#,
        "f",
    ),
    (
        r#"SELECT 'g' WHERE '10' > 9::int;"#,
        "g",
    ),
    (
        r#"SELECT 'h' WHERE '2026-02-01' BETWEEN '2026-01-01'::date AND '2026-03-01'::date;"#,
        "h",
    ),
    (
        r#"SELECT 'i' WHERE '2026-02-01' IN ('2026-02-01'::date);"#,
        "i",
    ),
    (
        r#"SELECT 'j' WHERE 't' = true;"#,
        "j",
    ),
    (
        r#"SELECT 'k' WHERE 'yes' = 't'::boolean;"#,
        "k",
    ),
    (
        r#"SELECT 'l' WHERE '1 day' = '24:00'::interval;"#,
        "l",
    ),
    (
        r#"SELECT 'm' WHERE '10:00' = '10:00:00'::time;"#,
        "m",
    ),
    (
        r#"SELECT 'n' WHERE '2026-2-1' = '2026-02-01'::date;"#,
        "n",
    ),
    (
        r#"SELECT 'p' WHERE '10' > 9::bigint AND '3' < 10::smallint;"#,
        "p",
    ),
    (
        r#"SELECT 'q' WHERE '1.0' = 1::float8;"#,
        "q",
    ),
    (
        r#"SELECT 'r' WHERE '2026-02-01 10:00' = '2026-02-01 10:00:00'::timestamp;"#,
        "r",
    ),
    (
        r#"SELECT 's' WHERE 'A0000000-0000-0000-0000-000000000001' = 'a0000000-0000-0000-0000-000000000001'::uuid;"#,
        "s",
    ),
    (
        r#"SELECT 't' WHERE '2026-02-01 10:00+00' = '2026-02-01 12:00+02'::timestamptz;"#,
        "t",
    ),
    (
        r#"SELECT 'u' WHERE '2026-02-01 12:00+02'::timestamptz = '2026-02-01 10:00+00';"#,
        "u",
    ),
    (
        r#"SELECT 'v' WHERE '{"a": 1}' = '{"a":1}'::jsonb;"#,
        "v",
    ),
    (
        r#"SELECT 'w' WHERE '{1,2}' = '{1, 2}'::int[];"#,
        "w",
    ),
    (
        r#"SELECT 'x' WHERE '10' <> 10::int;"#,
        "",
    ),
    (
        r#"SELECT 'y' WHERE NOT ('2026-02-01' = '2026-02-01'::date);"#,
        "",
    ),
    (r#"SELECT 'na' WHERE '1.50' = 1.5;"#, "na"),
    (r#"SELECT 'nb' WHERE '1.55' = 1.5;"#, ""),
    (r#"SELECT 'nc' WHERE '1.45' < 1.5;"#, "nc"),
    (r#"SELECT 'nd', i FROM one WHERE '1.50' = 1.5;"#, "nd|1"),
    (r#"SELECT 'ne', '1.50' = 1.5;"#, "ne|t"),
    (r#"SELECT 'nf' WHERE '1.50' IN (1.5, 2);"#, "nf"),
    (r#"SELECT 'ng', i FROM one WHERE '1.50' = i + 0.5;"#, "ng|1"),
    (r#"SELECT 'nh' WHERE 1.5 BETWEEN '1.45' AND '1.55';"#, "nh"),
    (r#"SELECT 'ni' WHERE '-2.0' < 1.5 AND '100e-2' = 1.0;"#, "ni"),
    (r#"SELECT 'oa' WHERE '1.50' IN (2, 1.5);"#, "oa"),
    (r#"SELECT 'ob' WHERE '3000000000' IN (1, 3000000000);"#, "ob"),
    (r#"SELECT 'oc' WHERE '1.5' IN (1, 1.5::float8);"#, "oc"),
    (r#"SELECT 'od' WHERE '1.50' NOT IN (1.5, 2);"#, ""),
    (r#"SELECT 'oe' WHERE '2.0' IN (2, 1.5, NULL);"#, "oe"),
    (r#"SELECT 'of', '1.50' IN (1.5, 2);"#, "of|t"),
];

const ROWS_AND_SUBQUERIES: &[(&str, &str)] = &[
    (
        r#"CREATE TABLE a (id int PRIMARY KEY, x int, y int, s text); INSERT INTO a VALUES (1,1,1,'p'),(2,NULL,NULL,'q'),(3,3,NULL,NULL),(4,NULL,4,'r');"#,
        "",
    ),
    (
        r#"CREATE TABLE b (id int PRIMARY KEY, aid int, m int, s text); INSERT INTO b VALUES (1,1,10,'p'),(2,1,20,NULL),(3,2,5,'q'),(4,9,7,'zz');"#,
        "",
    ),
    (
        r#"SELECT '01', id FROM a WHERE (x, y) IS NULL ORDER BY 2;"#,
        "01|2",
    ),
    (
        r#"SELECT '02', id FROM a WHERE (x, y) IS NOT NULL ORDER BY 2;"#,
        "02|1",
    ),
    (
        r#"SELECT '03', id FROM a WHERE NOT ((x, y) IS NULL) ORDER BY 2;"#,
        "03|1 03|3 03|4",
    ),
    (
        r#"SELECT '04', a.id, b.id FROM a JOIN b ON a.id = b.aid AND (CASE WHEN b.s IS NULL THEN 1 ELSE 0 END) IS NOT NULL ORDER BY 2, 3;"#,
        "04|1|1 04|1|2 04|2|3",
    ),
    (
        r#"SELECT '05', a.id FROM a LEFT JOIN b ON a.id = b.aid WHERE CASE WHEN b.m > 10 THEN b.m END IS NULL ORDER BY 2;"#,
        "05|1 05|2 05|3 05|4",
    ),
    (
        r#"SELECT '09', id FROM a WHERE (s LIKE 'p%') IS NOT TRUE ORDER BY 2;"#,
        "09|2 09|3 09|4",
    ),
    (
        r#"SELECT '11', a.id FROM a WHERE a.id = (SELECT max(b.aid) FROM b WHERE b.m > a.id) ORDER BY 2;"#,
        "",
    ),
    (
        r#"SELECT '12', a.id, b.id FROM a JOIN b ON a.id = b.aid WHERE b.m = (SELECT max(m) FROM b b2 WHERE b2.aid = a.id) ORDER BY 2;"#,
        "12|1|2 12|2|3",
    ),
    (
        r#"SELECT '13', count(*) FROM a, b WHERE a.id = b.aid OR random() < 0;"#,
        "13|3",
    ),
    (
        r#"SELECT '14', count(*) FROM a JOIN b ON a.id = b.aid OR random() < 2;"#,
        "14|16",
    ),
    (
        r#"SELECT '15', id FROM a WHERE id IN (CAST('1' AS int), CAST('3' AS int)) ORDER BY 2;"#,
        "15|1 15|3",
    ),
    (
        r#"BEGIN; UPDATE a SET x = 100 FROM b WHERE b.aid = a.id AND b.m = (SELECT max(m) FROM b b2 WHERE b2.aid = a.id); SELECT '16', id, x FROM a ORDER BY 2; ROLLBACK;"#,
        "16|1|100 16|2|100 16|3|3 16|4|",
    ),
    (
        r#"BEGIN; UPDATE a SET x = 100 FROM b WHERE a.id = (SELECT min(aid) FROM b b2 WHERE b2.m > b.m) ; SELECT '17', id, x FROM a ORDER BY 2; ROLLBACK;"#,
        "17|1|100 17|2| 17|3|3 17|4|",
    ),
    (
        r#"BEGIN; UPDATE a SET x = x.m FROM (SELECT aid, m FROM b) x WHERE x.aid = a.id AND x.m < (SELECT max(m) FROM b) AND a.id = 2; SELECT '18', id, x FROM a ORDER BY 2; ROLLBACK;"#,
        "18|1|1 18|2|5 18|3|3 18|4|",
    ),
    (
        r#"BEGIN; DELETE FROM a USING b WHERE a.id = b.aid AND b.m = (SELECT min(m) FROM b b2 WHERE b2.aid = a.id); SELECT '19', id FROM a ORDER BY 2; ROLLBACK;"#,
        "19|3 19|4",
    ),
    (
        r#"BEGIN; UPDATE a SET x = q.m FROM b h JOIN b q ON q.id = h.id WHERE h.aid = a.id AND h.id <> 2; SELECT '21', id, x FROM a ORDER BY 2; ROLLBACK;"#,
        "21|1|10 21|2|5 21|3|3 21|4|",
    ),
    (
        r#"SELECT '22', 'ab'::char(4) || 'x', length('ab'::char(4)), octet_length('ab'::char(4));"#,
        "22|abx|2|4",
    ),
    (
        r#"SELECT '23', a.id FROM a JOIN b ON (a.x, a.y) = (b.aid, b.id) ORDER BY 2;"#,
        "23|1",
    ),
    (
        r#"SELECT '23b', a.id, b.id FROM a FULL JOIN b ON ROW(a.x, a.y) = (b.aid, b.id) ORDER BY 2, 3;"#,
        "23b|1|1 23b|2| 23b|3| 23b|4| 23b||2 23b||3 23b||4",
    ),
    (
        r#"SELECT '24', a.id FROM a WHERE (a.x, a.y) IN (SELECT aid, id FROM b) ORDER BY 2;"#,
        "24|1",
    ),
    (
        r#"SELECT '25', a.id FROM a WHERE (a.id, 2) > (2, 1) ORDER BY 2;"#,
        "25|2 25|3 25|4",
    ),
    (
        r#"SELECT '26', a.id FROM a WHERE x IS DISTINCT FROM y ORDER BY 2;"#,
        "26|3 26|4",
    ),
    (
        r#"SELECT '27', a.id FROM a LEFT JOIN b ON a.id = b.aid AND b.m > 5 WHERE b.id IS NULL ORDER BY 2;"#,
        "27|2 27|3 27|4",
    ),
    (
        r#"SELECT '28', a.id, (SELECT count(*) FROM b WHERE b.aid = a.id AND b.m > coalesce(a.x, 0)) FROM a ORDER BY 2;"#,
        "28|1|2 28|2|1 28|3|0 28|4|0",
    ),
    (
        r#"SELECT '29', a.id FROM a WHERE NOT EXISTS (SELECT 1 FROM b WHERE b.aid = a.id OR b.m = a.x) ORDER BY 2;"#,
        "29|3 29|4",
    ),
    (
        r#"SELECT '30', a.id FROM a WHERE a.x NOT IN (SELECT aid FROM b) ORDER BY 2;"#,
        "30|3",
    ),
    (
        r#"SELECT '31', a.id FROM a WHERE a.x <> ALL (SELECT aid FROM b WHERE aid < 3) ORDER BY 2;"#,
        "31|3",
    ),
    (
        r#"SELECT '32', x, count(*) FROM a GROUP BY x HAVING count(*) > 0 AND (x, 1) IS NOT NULL ORDER BY 2;"#,
        "32|1|1 32|3|1",
    ),
];
