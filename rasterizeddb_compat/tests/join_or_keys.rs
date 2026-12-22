//! Conditions with an `OR` or a `CASE` that a join or a correlated subquery
//! takes apart, against PostgreSQL 18's answers. An `OR` with a branch that is
//! never true, or whose branches repeat the key, still joins by it: 20,000
//! rows a side is refused where every pair is built.

use rasterizeddb_compat::TestServer;
use sqlx::{AssertSqlSafe, Row};

const SETUP: &str = "CREATE TABLE kd (id int PRIMARY KEY, a int, b int, s text);
    CREATE TABLE ko (id int PRIMARY KEY, x int, t text);
    CREATE TABLE kl (id int PRIMARY KEY, k int, s int, t text);
    INSERT INTO kd VALUES (1,1,0,'q'),(2,9,1,'z'),(3,2,0,'z'),(4,9,1,'q'),(5,5,1,'a  b'),(6,1,3,'a b');
    INSERT INTO ko VALUES (1,1,'q'),(2,2,'z'),(5,NULL,'a  b');
    INSERT INTO kl VALUES (1,1,1,'a  b'),(2,1,2,'a b'),(3,1,3,'x'),(4,2,1,'a  b'),(5,2,1,'a b'),(6,3,1,'a b'),(7,3,2,'a  b'),(8,3,3,'a  b');
    CREATE TABLE pa (id int PRIMARY KEY, k int, x int);
    CREATE TABLE pb (id int PRIMARY KEY, k int, x int);
    INSERT INTO pa SELECT g, g, g % 5 FROM generate_series(1, 20000) g;
    INSERT INTO pb SELECT g, g, g % 5 FROM generate_series(1, 20000) g;
    create table d(id int primary key, a int, b int, s text); insert into d values (1,1,0,'q'),(2,2,1,'z'),(3,1,0,NULL),(4,9,1,'q');
    create table o(id int primary key, x int, t text, j jsonb); insert into o values (1,1,'q','{\"k\":1}'),(2,2,NULL,NULL),(3,7,'z','{}');";

/// A self join by the bare name of the table, and null tests of a whole
/// condition on the side an outer join pads.
const NAMES_AND_NULLS: &[(&str, &[&str])] = &[
    ("select x.id, d.id from d x, d where x.a = d.id order by 1,2", &["1|1", "2|2", "3|1"]),
    ("select x.id, d.id from d x join d on x.a = d.id order by 1,2", &["1|1", "2|2", "3|1"]),
    ("select d.id, x.id from d join d x on x.a = d.id order by 1,2", &["1|1", "1|3", "2|2"]),
    ("select x.id, d.id from d x left join d on x.a = d.id where d.b = 0 order by 1,2", &["1|1", "3|1"]),
    ("select o.id, d.id from o d, o where d.id = o.id and d.x > 1 order by 1,2", &["2|2", "3|3"]),
    ("select count(*) from public.d, o where d.a = o.id", &["3"]),
    ("select d.id, o.id from d left join o on o.id = d.a where o.x between 1 and 2 is null order by 1", &["4|NULL"]),
    ("select d.id, o.id from d left join o on o.id = d.a where o.x = 1 is null order by 1", &["4|NULL"]),
    ("select d.id, o.id from d left join o on o.id = d.a where not o.id is null order by 1", &["1|1", "2|2", "3|1"]),
    ("select d.id, o.id from d left join o on o.id = d.a where o.x + 1 is null order by 1", &["4|NULL"]),
    ("select d.id, o.id from d left join o on o.id = d.a where (o.x between 1 and 2) is null order by 1", &["4|NULL"]),
    ("select d.id, o.id from d left join o on o.id = d.a where o.x in (1) is null order by 1", &["4|NULL"]),
    ("select d.id, o.id from d left join o on o.id = d.a where o.x between 1 and 2 is not null order by 1", &["1|1", "2|2", "3|1"]),
    ("select d.id, o.id from d left join o on o.id = d.a where o.t like 'q%' is null order by 1", &["2|2", "4|NULL"]),
    ("select d.id, o.id from d left join o on o.id = d.a where o.j @> '{\"k\":1}' is null order by 1", &["2|2", "4|NULL"]),
    ("select d.id, o.id from d left join o on o.id = d.a where o.j ? 'k' is null order by 1", &["2|2", "4|NULL"]),
    ("select d.id, o.id from d left join o on o.id = d.a where (o.x, o.id) is null order by 1", &["4|NULL"]),
    ("select d.id, o.id from d left join o on o.id = d.a where d.b = 1 and (o.t, o.id) is null order by 1", &["4|NULL"]),
    ("select d.id, o.id from d left join o on o.id = d.a where (o.t like 'q%') is null order by 1", &["2|2", "4|NULL"]),
    ("select d.id, o.id from d left join o on o.id = d.a where o.t || 'x' is null order by 1", &["2|2", "4|NULL"]),
];

const CASES: &[(&str, &[&str])] = &[
    ("SELECT l1.id FROM kl l1 WHERE (SELECT max(x.s) FROM kl x WHERE x.k = l1.k) <> l1.s AND (SELECT max(y.s) FROM kl y WHERE y.k = l1.k AND y.t = 'a  b') <> l1.s ORDER BY 1", &["2", "6", "7"]),
    ("SELECT l1.id FROM kl l1 WHERE EXISTS (SELECT 1 FROM kl l2 WHERE l2.k = l1.k AND l2.s <> l1.s) AND NOT EXISTS (SELECT 1 FROM kl l3 WHERE l3.k = l1.k AND l3.s <> l1.s AND l3.t = 'a  b') ORDER BY 1", &["1"]),
    ("SELECT d.id FROM kd d WHERE EXISTS (SELECT 1 FROM ko o WHERE o.id = d.a::int OR x IS NULL) ORDER BY 1", &["1", "2", "3", "4", "5", "6"]),
    ("SELECT d.id FROM kd d WHERE EXISTS (SELECT 1 FROM ko o WHERE o.id = d.a::int AND x IS NULL OR t IS NULL) ORDER BY 1", &["5"]),
    ("SELECT d.id FROM kd d WHERE NOT EXISTS (SELECT 1 FROM ko o WHERE o.id = d.a::int OR t IS NULL) ORDER BY 1", &["2", "4"]),
    ("SELECT d.id FROM kd d WHERE EXISTS (SELECT 1 FROM ko o WHERE o.id = d.a::int AND o.t = d.s OR o.x = d.b AND d.s = 'z') ORDER BY 1", &["1", "2", "3", "5"]),
    ("SELECT d.id, o.id FROM kd d LEFT JOIN ko o ON CASE WHEN d.a = o.id THEN true ELSE false END ORDER BY 1, 2", &["1|1", "2|NULL", "3|2", "4|NULL", "5|5", "6|1"]),
    ("SELECT d.id, o.id FROM kd d JOIN ko o ON CASE WHEN d.a = o.id THEN true ELSE false END ORDER BY 1, 2", &["1|1", "3|2", "5|5", "6|1"]),
    ("SELECT d.id, o.id FROM kd d LEFT JOIN ko o ON CASE WHEN d.b = 1 AND d.a = o.id THEN true ELSE false END ORDER BY 1, 2", &["1|NULL", "2|NULL", "3|NULL", "4|NULL", "5|5", "6|NULL"]),
    ("SELECT d.id, o.id FROM kd d JOIN ko o ON o.id + 0 = d.a AND CASE WHEN d.b = 1 THEN o.x = 1 ELSE d.s = o.t END ORDER BY 1, 2", &["1|1", "3|2"]),
    ("SELECT d.id, o.id FROM kd d LEFT JOIN ko o ON o.id = d.a AND d.s = 'a  b' OR o.id = d.a AND d.s = 'z' ORDER BY 1, 2", &["1|NULL", "2|NULL", "3|2", "4|NULL", "5|5", "6|NULL"]),
    ("SELECT d.id, o.id FROM kd d LEFT JOIN ko o ON o.id = d.a OR 1 = 0 ORDER BY 1, 2", &["1|1", "2|NULL", "3|2", "4|NULL", "5|5", "6|1"]),
    ("SELECT d.id, o.id FROM kd d FULL JOIN ko o ON o.id = d.a AND d.b = 0 OR FALSE ORDER BY 1, 2", &["1|1", "2|NULL", "3|2", "4|NULL", "5|NULL", "6|NULL", "NULL|5"]),
    ("SELECT d.id, o.id FROM kd d, ko o WHERE o.id = d.a AND d.b = 0 OR 'x' = 'y' AND o.x = 1 ORDER BY 1, 2", &["1|1", "3|2"]),
    ("SELECT d.id, o.id FROM kd d, ko o WHERE o.id = d.a OR 1 = 1 AND o.x = 1 ORDER BY 1, 2", &["1|1", "2|1", "3|1", "3|2", "4|1", "5|1", "5|5", "6|1"]),
    ("SELECT count(*) FROM pa a JOIN pb b ON a.k = b.k AND b.x = 1 OR 1 = 0", &["4000"]),
    ("SELECT count(*) FROM pa a LEFT JOIN pb b ON a.k = b.k AND b.x = 1 OR 1 = 0", &["20000"]),
    ("SELECT count(*) FROM pa a, pb b WHERE a.k = b.k AND b.x = 1 OR 1 = 0", &["4000"]),
    ("SELECT count(*) FROM pa a, pb b WHERE (a.k = b.k AND b.x = 1) OR (1 = 0)", &["4000"]),
    ("SELECT count(*) FROM pa a JOIN pb b ON a.k = b.k AND b.x = 1 OR a.k = b.k AND b.x = 2", &["8000"]),
    ("SELECT count(*), count(b.id) FROM pa a LEFT JOIN pb b ON (a.k = b.k AND b.x = 1) OR (a.k = b.k AND b.x = 2)", &["20000|8000"]),
    ("SELECT count(*) FROM pa a, pb b WHERE a.k = b.k AND b.x = 1 OR a.k = b.k AND b.x = 2", &["8000"]),
];

#[tokio::test(flavor = "multi_thread")]
async fn an_or_or_a_case_is_taken_apart_as_it_is_written() {
    let server = TestServer::start().await.expect("server should start");
    let pool = server.connect_sqlx().await.expect("should connect");
    sqlx::raw_sql(SETUP).execute(&pool).await.expect("setup");
    let mut wrong = Vec::new();
    for (sql, expected) in CASES.iter().chain(NAMES_AND_NULLS) {
        let answer = match sqlx::raw_sql(AssertSqlSafe(sql.to_string())).fetch_all(&pool).await {
            Ok(rows) => rows
                .iter()
                .map(|row| {
                    (0..row.len())
                        .map(|i| row.try_get_unchecked::<Option<String>, _>(i).expect("text").unwrap_or_else(|| "NULL".into()))
                        .collect::<Vec<_>>()
                        .join("|")
                })
                .collect::<Vec<_>>(),
            Err(e) => vec![e.to_string()],
        };
        if answer != *expected {
            wrong.push(format!("{sql}\n   got {answer:?}\n  want {expected:?}"));
        }
    }
    assert!(wrong.is_empty(), "{} of {} differ:\n{}", wrong.len(), CASES.len() + NAMES_AND_NULLS.len(), wrong.join("\n"));
}
