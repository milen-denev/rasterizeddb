//! `OR` and other non-key conditions in a join, against PostgreSQL 17's
//! answers.
//!
//! An `ON` holding `OR` anywhere (even inside a string) was refused, as was
//! any outer join whose condition was not a column equality: `LEFT JOIN b ON
//! a.x = b.x OR a.y = b.z`, `LEFT JOIN b ON a.id = b.id AND a.n < b.m`, `LEFT
//! JOIN b ON a.x < b.x`. Such a condition is now decided on each candidate
//! pair as the join makes it, so the rows an outer join preserves still come
//! out NULL-padded. And an inner join's keyless condition was applied after
//! every join, so a later `RIGHT JOIN` lost the rows it had padded; it is
//! decided at its own step when a later join can pad.

use rasterizeddb_compat::TestServer;
use sqlx::{AssertSqlSafe, Row};

async fn server() -> (TestServer, sqlx::PgPool) {
    let server = TestServer::start().await.expect("server should start");
    let pool = server.connect_sqlx().await.expect("should connect");
    sqlx::raw_sql(
        "CREATE TABLE ja (id int PRIMARY KEY, x int, y text);
         CREATE TABLE jb (id int PRIMARY KEY, x int, z text);
         INSERT INTO ja VALUES (1, 10, 'a'), (2, 20, 'b'), (3, NULL, 'c'), (4, 40, 'd');
         INSERT INTO jb VALUES (1, 20, 'a'), (2, 10, 'q'), (5, NULL, 'c'), (6, 99, 'zz');",
    )
    .execute(&pool)
    .await
    .expect("setup");
    (server, pool)
}

async fn rows(pool: &sqlx::PgPool, sql: &str) -> Vec<String> {
    let rows = sqlx::raw_sql(AssertSqlSafe(sql.to_string()))
        .fetch_all(pool)
        .await
        .unwrap_or_else(|e| panic!("`{sql}` should succeed: {e}"));
    rows.iter()
        .map(|row| {
            (0..row.len())
                .map(|i| row.try_get_unchecked::<Option<String>, _>(i).expect("text").unwrap_or_else(|| "NULL".into()))
                .collect::<Vec<_>>()
                .join("|")
        })
        .collect()
}

#[tokio::test(flavor = "multi_thread")]
async fn a_join_condition_that_is_no_key_answers_as_postgresql_does() {
    let (_s, pool) = server().await;
    let cases: &[(&str, &[&str])] = &[
        ("SELECT ja.id, jb.id FROM ja JOIN jb ON ja.x = jb.x OR ja.y = jb.z ORDER BY 1, 2", &["1|1", "1|2", "2|1", "3|5"]),
        ("SELECT ja.id, jb.id FROM ja LEFT JOIN jb ON ja.x = jb.x OR ja.y = jb.z ORDER BY 1, 2", &["1|1", "1|2", "2|1", "3|5", "4|NULL"]),
        ("SELECT ja.id, jb.id FROM ja RIGHT JOIN jb ON ja.x = jb.x OR ja.y = jb.z ORDER BY 1, 2", &["1|1", "1|2", "2|1", "3|5", "NULL|6"]),
        ("SELECT ja.id, jb.id FROM ja JOIN jb ON ja.id = jb.id OR (ja.x = jb.x AND ja.y <> jb.z) ORDER BY 1, 2", &["1|1", "1|2", "2|1", "2|2"]),
        ("SELECT ja.id, jb.id FROM ja JOIN jb ON (ja.x = jb.x OR ja.y = jb.z) AND ja.id < 3 ORDER BY 1, 2", &["1|1", "1|2", "2|1"]),
        ("SELECT ja.id, jb.id FROM ja JOIN jb ON ja.x < jb.x OR ja.id = jb.id ORDER BY 1, 2", &["1|1", "1|6", "2|2", "2|6", "4|6"]),
        ("SELECT ja.id, jb.id FROM ja, jb WHERE ja.x = jb.x OR ja.y = jb.z ORDER BY 1, 2", &["1|1", "1|2", "2|1", "3|5"]),
        ("SELECT count(*) FROM ja JOIN jb ON ja.x = jb.x OR ja.y = jb.z", &["4"]),
        ("SELECT ja.id, jb.id FROM ja JOIN jb ON ja.x = jb.x OR jb.id = 6 ORDER BY 1, 2", &["1|2", "1|6", "2|1", "2|6", "3|6", "4|6"]),
        ("SELECT ja.id, jb.id FROM ja LEFT JOIN jb ON ja.id = jb.id AND (ja.x = jb.x OR ja.y = jb.z) ORDER BY 1, 2", &["1|1", "2|NULL", "3|NULL", "4|NULL"]),
        ("SELECT ja.id, jb.id FROM ja LEFT JOIN jb ON ja.id = jb.id AND ja.x < jb.x + 100 ORDER BY 1, 2", &["1|1", "2|2", "3|NULL", "4|NULL"]),
        ("SELECT ja.id, jb.id FROM ja RIGHT JOIN jb ON ja.id = jb.id AND (ja.x = jb.x OR ja.y = jb.z) ORDER BY 1, 2", &["1|1", "NULL|2", "NULL|5", "NULL|6"]),
        ("SELECT ja.id, jb.id FROM ja LEFT JOIN jb ON ja.x < jb.x ORDER BY 1, 2", &["1|1", "1|6", "2|6", "3|NULL", "4|6"]),
        ("SELECT ja.id, jb.id FROM ja LEFT JOIN jb ON ja.x = jb.x OR ja.y = jb.z WHERE jb.id IS NULL ORDER BY 1, 2", &["4|NULL"]),
        ("SELECT ja.id, jb.id, jb.z FROM ja LEFT JOIN jb ON ja.x = jb.x OR ja.y = jb.z WHERE ja.id < 4 ORDER BY 1, 2", &["1|1|a", "1|2|q", "2|1|a", "3|5|c"]),
        ("SELECT ja.id, count(jb.id) FROM ja LEFT JOIN jb ON ja.x = jb.x OR ja.y = jb.z GROUP BY ja.id ORDER BY 1", &["1|2", "2|1", "3|1", "4|0"]),
        ("SELECT ja.id, jb.id, jc.id FROM ja LEFT JOIN jb ON ja.x = jb.x OR ja.y = jb.z LEFT JOIN jb jc ON jc.id = jb.id + 1 OR jc.z = ja.y ORDER BY 1, 2, 3", &["1|1|1", "1|1|2", "1|2|1", "2|1|2", "3|5|5", "3|5|6", "4|NULL|NULL"]),
        ("SELECT ja.id, jb.id FROM ja JOIN jb ON ja.x = jb.x OR ja.y = jb.z RIGHT JOIN jb jc ON jc.id = jb.id ORDER BY 1, 2", &["1|1", "1|2", "2|1", "3|5", "NULL|NULL"]),
        ("SELECT ja.id, jb.id FROM ja LEFT JOIN jb ON (ja.x = jb.x OR ja.y = jb.z) AND jb.id > 1 ORDER BY 1, 2", &["1|2", "2|NULL", "3|5", "4|NULL"]),
        ("SELECT ja.id, jb.id FROM ja LEFT JOIN jb ON (ja.x = jb.x OR ja.y = jb.z) AND ja.id > 1 ORDER BY 1, 2", &["1|NULL", "2|1", "3|5", "4|NULL"]),
        ("SELECT ja.id, jb.id, jc.id FROM ja JOIN jb ON ja.x < jb.x RIGHT JOIN jb jc ON jc.id = jb.id ORDER BY 3, 1, 2", &["1|1|1", "NULL|NULL|2", "NULL|NULL|5", "1|6|6", "2|6|6", "4|6|6"]),
        ("SELECT ja.id, jb.id, jc.id FROM ja JOIN jb ON ja.x = jb.x OR ja.y = jb.z FULL JOIN jb jc ON jc.id = jb.id ORDER BY 3, 1, 2", &["1|1|1", "2|1|1", "1|2|2", "3|5|5", "NULL|NULL|6"]),
        ("SELECT ja.id, jb.id, jc.id FROM ja CROSS JOIN jb RIGHT JOIN jb jc ON jc.id = jb.id AND jb.id < 2 ORDER BY 3, 1, 2", &["1|1|1", "2|1|1", "3|1|1", "4|1|1", "NULL|NULL|2", "NULL|NULL|5", "NULL|NULL|6"]),
    ];
    for (sql, want) in cases {
        assert_eq!(rows(&pool, sql).await, want.to_vec(), "{sql}");
    }
}

/// An `ON` term over this relation and an earlier one it is not keyed to:
/// decided on each pair too, not as a filter on this relation's scan.
#[tokio::test(flavor = "multi_thread")]
async fn a_term_spanning_this_and_an_earlier_relation_is_decided_on_each_pair() {
    let (_s, pool) = server().await;
    let cases: &[(&str, &[&str])] = &[
        (
            "SELECT ja.id, jb.id, jc.id FROM ja JOIN jb ON ja.id = jb.id LEFT JOIN jb jc ON jc.id = jb.id AND jc.x > ja.x \
             ORDER BY 1, 2, 3",
            &["1|1|1", "2|2|NULL"],
        ),
        (
            "SELECT ja.id, jb.id, jc.id FROM ja JOIN jb ON ja.id = jb.id LEFT JOIN jb jc ON jc.z = ja.y OR jc.x = jb.x + 10 \
             ORDER BY 1, 2, 3",
            &["1|1|1", "2|2|1"],
        ),
    ];
    for (sql, want) in cases {
        assert_eq!(rows(&pool, sql).await, want.to_vec(), "{sql}");
    }
}

/// PostgreSQL refuses a FULL JOIN on a condition it cannot merge or hash;
/// this answers it, as a full join means: every pair the condition accepts,
/// then each side's rows that found none.
#[tokio::test(flavor = "multi_thread")]
async fn a_full_join_on_an_or_condition_keeps_both_sides() {
    let (_s, pool) = server().await;
    assert_eq!(
        rows(&pool, "SELECT ja.id, jb.id FROM ja FULL JOIN jb ON ja.x = jb.x OR ja.y = jb.z ORDER BY 1, 2").await,
        vec!["1|1", "1|2", "2|1", "3|5", "4|NULL", "NULL|6"]
    );
}

/// `AND` binds tighter than `OR` in a join as anywhere. `WHERE a OR b AND c`
/// over a join was read as `(a OR b) AND c`, `ON a OR b WHERE c` as `a OR
/// (b AND c)`, and an `AND` inside a `CASE` cut it in two: rows were missing,
/// or too many. The answers are PostgreSQL 18's.
#[tokio::test(flavor = "multi_thread")]
async fn and_binds_tighter_than_or_in_a_join() {
    let server = TestServer::start().await.expect("server should start");
    let pool = server.connect_sqlx().await.expect("should connect");
    let setup = [
        "CREATE TABLE o (id INT PRIMARY KEY, x INT, t TEXT)",
        "INSERT INTO o VALUES (1, 1, 'q'), (2, 2, 'z')",
        "CREATE TABLE d (id INT PRIMARY KEY, a INT, b INT, s TEXT)",
        "INSERT INTO d VALUES (1, 1, 0, 'q'), (2, 9, 1, 'z'), (3, 2, 0, 'z'), (4, 9, 1, 'q')",
        "CREATE TABLE e (id INT PRIMARY KEY, d INT)",
        "INSERT INTO e VALUES (1, 1), (2, 2), (3, 3), (4, 4)",
    ];
    for sql in setup {
        sqlx::raw_sql(sql).execute(&pool).await.expect(sql);
    }
    let cases: &[(&str, &[&str])] = &[
        ("select d.id, o.id from d, o where d.b = 1 or d.a = 1 and d.s = 'q' order by 1,2", &["1|1", "1|2", "2|1", "2|2", "4|1", "4|2"]),
        ("select d.id, o.id from d join o on o.id = 1 where d.b = 1 or d.a = 1 and d.s = 'q' order by 1,2", &["1|1", "2|1", "4|1"]),
        ("select d.id, o.id from d join o on d.b = 1 or d.a = 1 where d.s = 'z' order by 1,2", &["2|1", "2|2"]),
        ("select d.id, o.id from d left join o on o.id = d.a and (o.x = 1 or o.x = 2 and d.s = 'z') order by 1,2", &["1|1", "2|NULL", "3|2", "4|NULL"]),
        ("select d.id, o.id from d left join o on o.id = d.a and o.x = 1 or o.x = 2 and d.s = 'z' order by 1,2", &["1|1", "2|2", "3|2", "4|NULL"]),
        ("select d.id from d, o where d.a = o.id and d.s = 'q' or d.b = 1 and o.id = 1 order by 1", &["1", "2", "4"]),
        ("select d.id from d, o where d.s = 'q' and d.b = 1 or d.a = o.id order by 1", &["1", "3", "4", "4"]),
        ("select d.id from d, o where not d.b = 1 and o.id = d.a or d.b between 1 and 1 and o.id = 2 order by 1", &["1", "2", "3", "4"]),
        ("select id from d where a in (select id from o) or b = 1 and s = 'z' order by 1", &["1", "2", "3"]),
        ("select id from d where b = 1 and s = 'z' or a in (select id from o) order by 1", &["1", "2", "3"]),
        ("select id from d where exists (select 1 from o where o.id = d.a or d.b = 1 and d.s = 'z') order by 1", &["1", "2", "3"]),
        ("select id from d where exists (select 1 from o where o.id = d.a and o.x = 1 or o.x = 2 and d.s = 'z') order by 1", &["1", "2", "3"]),
        ("select id from d where exists (select 1 from o where o.id = d.a) or b = 1 and s = 'z' order by 1", &["1", "2", "3"]),
        ("select id from d where s = 'q' and b = 1 or not exists (select 1 from o where o.id = d.a) and s = 'z' order by 1", &["2", "4"]),
        ("select id, (select max(x) from o where o.id = d.a or o.id = 2 and d.b = 1) from d order by 1", &["1|1", "2|2", "3|2", "4|2"]),
        ("select id from d where a = (select max(id) from o where o.id = d.a or o.id = 2 and d.b = 1) order by 1", &["1", "3"]),
        ("select id from (select id, a, b, s from d) q where a = 1 or b = 1 and s = 'z' order by 1", &["1", "2"]),
        ("select q.id from (select id, a, b, s from d) q join o on true where q.a = o.id or q.b = 1 and q.s = 'z' order by 1", &["1", "2", "2", "3"]),
        ("select q.id, n from (select a id, count(*) n from d group by a) q where id = 1 or id = 9 and n = 2 order by 1", &["1|1", "9|2"]),
        ("select d.id, l.x from d, lateral (select x from o where o.id = d.a or d.b = 1 and o.x = 2) l order by 1,2", &["1|1", "2|2", "3|2", "4|2"]),
        ("select d.id from d, o where case when d.b = 1 or d.a = 1 and d.s = 'q' then o.id else 0 end = 1 order by 1", &["1", "2", "4"]),
        ("select d.id from d, o where case when d.b = 1 and d.s = 'z' then o.id else 0 end = 1 and o.x = 1 order by 1", &["2"]),
        ("select d.s, count(*) from d, o where d.a = o.id or d.b = 1 and d.s = 'z' group by d.s order by 1", &["q|1", "z|3"]),
        ("select d.s, count(*) from d join o on o.id = d.a or d.b = 1 and o.id = 2 group by d.s order by 1", &["q|2", "z|2"]),
        ("select d.id, row_number() over (order by d.id) from d, o where o.id = d.a or d.b = 1 and d.s = 'z' order by 1", &["1|1", "2|2", "2|3", "3|4"]),
        ("select d.id, o.id from d join o on o.id = d.a or d.b = 1 where d.s = 'z' order by 1,2", &["2|1", "2|2", "3|2"]),
        ("select d.id, o.id from d join o on d.a = 1 or d.b = 1 where d.s = 'z' or o.x = 2 order by 1,2", &["1|2", "2|1", "2|2", "4|2"]),
        ("select d.id, o.id from d join o on o.x = 1 or o.x = 5 where o.t = 'z' or d.b = 1 order by 1,2", &["2|1", "4|1"]),
        ("select d.id, o.id, e.id from d join e on e.d = d.id join o on o.x = 1 or d.b = 1 where e.id = 1 or e.id = 2 order by 1,2,3", &["1|1|1", "2|1|2", "2|2|2"]),
        ("select d.id, o.id from d left join o on o.x = 1 or o.x = 2 where d.b = 1 or d.a = 1 order by 1,2", &["1|1", "1|2", "2|1", "2|2", "4|1", "4|2"]),
        ("select d.id, o.id from d left join o on o.id = d.a or o.x = 2 and d.b = 1 where d.s = 'z' order by 1,2", &["2|2", "3|2"]),
        ("select d.id, o.id from d right join o on o.id = d.a or d.b = 1 and o.x = 2 order by 2,1", &["1|1", "2|2", "3|2", "4|2"]),
        ("select d.id, o.id from d full join o on o.id = d.a where d.b = 1 or o.x = 1 and d.s = 'q' order by 1,2", &["1|1", "2|NULL", "4|NULL"]),
        ("select id from d where exists (select 1 from o where o.id = d.a or o.x = 9) order by 1", &["1", "3"]),
        ("select id from d where exists (select 1 from o join e on e.id = o.id or e.id = 4 where o.id = d.a) order by 1", &["1", "3"]),
        ("select id from d where exists (select 1 from o join e on e.d = d.id or e.id = 9 where o.id = d.a or o.x = 2) order by 1", &["1", "2", "3", "4"]),
        ("select id from d where not exists (select 1 from o join e on e.d = d.id or e.id = 9 where o.id = d.a and o.x = 1) order by 1", &["2", "3", "4"]),
        ("select id from d where not exists (select 1 from o where o.id = d.a and o.x = 1 or o.x = 2 and d.s = 'z') order by 1", &["4"]),
        ("select id from d where a in (select o.id from o join e on e.id = 1 or e.id = d.id where o.x = 1 or o.x = 2) order by 1", &["1", "3"]),
        ("select id from d where a not in (select o.id from o where o.x = d.b or o.t = d.s and o.x = 1) order by 1", &["2", "3", "4"]),
        ("select id, (select count(*) from o where o.t = d.s or d.b = 1) from d order by 1", &["1|1", "2|2", "3|1", "4|2"]),
        ("select id, (select count(*) from o where o.t = d.s and o.x = 1 or d.b = 1 and o.x = 2) from d order by 1", &["1|1", "2|1", "3|0", "4|2"]),
        ("select d.id, l.n from d, lateral (select count(*) n from o where o.id = d.a or d.b = 1) l order by 1", &["1|1", "2|2", "3|1", "4|2"]),
        ("select d.id, l.n from d left join lateral (select count(*) n from o where o.id = d.a and o.x = 1 or d.b = 1 and o.x = 2) l on true order by 1", &["1|1", "2|1", "3|0", "4|1"]),
        ("select d.id, l.id from d cross join lateral (select o.id from o where o.t = d.s or d.b = 1 and o.x = 1 order by o.id limit 1) l where d.b = 1 or d.a = 1 and d.s = 'q' order by 1", &["1|1", "2|1", "4|1"]),
        ("select * from (select a, count(*) n from d group by a) q join o on o.id = q.a or q.n = 2 and o.x = 1 order by 1,3", &["1|1|1|1|q", "2|1|2|2|z", "9|2|1|1|q"]),
        ("select * from (select a, count(*) n from d group by a) q, o where q.a = o.id or q.a = 9 and o.x = 1 order by 1,3", &["1|1|1|1|q", "2|1|2|2|z", "9|2|1|1|q"]),
        ("select q.id from (select d.id, o.x from d join o on o.id = d.a or d.b = 1) q where q.x = 1 or q.x = 2 and q.id > 2 order by 1", &["1", "2", "3", "4", "4"]),
        ("select id from (select id from d union select id + 10 from d) q where id = 1 or id > 11 and id < 13 order by 1", &["1", "12"]),
        ("select d.id from d, o where not (d.a = o.id or d.b = 1) and o.x = 1 or d.id = 4 and o.x = 2 order by 1", &["3", "4"]),
        ("select d.id from d, o where d.a = o.id or d.id between 2 and 4 and o.x between 2 and 9 order by 1", &["1", "2", "3", "4"]),
        ("select d.id from d, o where d.a = o.id or d.b = 1 and d.s = 'q' order by 1", &["1", "3", "4", "4"]),
        ("select d.id from d, o where d.s = 'a or b' or d.a = o.id and o.t = ' and ' or d.id = 4 order by 1", &["4", "4"]),
        ("select d.id from d, o where (d.a = o.id or d.b = 1) and (o.x = 1 or o.x = 2 and d.s = 'z') order by 1", &["1", "2", "2", "3", "4"]),
        ("select d.id from d, o where ((d.a = o.id and o.x = 1) or (d.a = o.id and o.x = 2)) and d.s = 'z' or d.id = 1 order by 1", &["1", "1", "3"]),
        ("select d.id from d, o, e where d.a = o.id and e.d = d.id or d.b = 1 and e.id = 1 and o.id = 1 order by 1", &["1", "2", "3", "4"]),
        ("select d.id from d join e using (id) where d.b = 1 or e.d = 1 and d.s = 'q' order by 1", &["1", "2", "4"]),
        ("select case when d.b = 1 and o.x = 1 then 'y' else 'n' end from d join o on o.id = 1 where case when d.a = 1 and d.b = 0 then true else d.b = 1 and d.s = 'z' end order by 1", &["n", "y"]),
        ("select d.id from d join o on case when d.a = 1 or d.b = 1 and d.s = 'z' then 1 else 2 end = o.id order by 1", &["1", "2", "3", "4"]),
    ];
    let mut wrong = Vec::new();
    for (sql, expected) in cases {
        let answer = sqlx::raw_sql(AssertSqlSafe(sql.to_string())).fetch_all(&pool).await;
        match answer {
            Err(e) => wrong.push(format!("{sql}: {e}")),
            Ok(_) => {
                let got = rows(&pool, sql).await;
                if got != *expected {
                    wrong.push(format!("{sql}: {got:?}, not {expected:?}"));
                }
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));

    let writes: &[(&str, &[&str])] = &[
        ("UPDATE d SET b = 5 FROM o WHERE o.id = d.a AND d.s = 'q' OR d.b = 1 AND o.id = 1", &["1|5", "2|5", "3|0", "4|5"]),
        ("DELETE FROM d USING o WHERE o.id = d.a AND d.s = 'q' OR d.b = 1 AND o.id = 1", &["3|0"]),
        ("DELETE FROM d WHERE NOT EXISTS (SELECT 1 FROM o WHERE o.id = d.a AND o.x = 1 OR o.x = 2 AND d.s = 'z')", &["1|0", "2|1", "3|0"]),
    ];
    for (sql, expected) in writes {
        sqlx::raw_sql("CREATE TABLE kept AS SELECT * FROM d").execute(&pool).await.expect("kept");
        sqlx::raw_sql(*sql).execute(&pool).await.expect(sql);
        assert_eq!(rows(&pool, "SELECT id, b FROM d ORDER BY 1").await, *expected, "{sql}");
        for undo in ["DELETE FROM d", "INSERT INTO d SELECT * FROM kept", "DROP TABLE kept"] {
            sqlx::raw_sql(undo).execute(&pool).await.expect(undo);
        }
    }
}

/// What the review of the rule above found beside it: an anti-join taken for
/// a condition that only ends in one, a string's spaces, a lateral body's
/// `OR`, what a `CASE` holds, and a joined write's condition on its source
/// alone. PostgreSQL 18's answers.
#[tokio::test(flavor = "multi_thread")]
async fn conditions_beside_an_or_and_inside_a_case() {
    let server = TestServer::start().await.expect("server should start");
    let pool = server.connect_sqlx().await.expect("should connect");
    for sql in [
        "create table d(id int primary key, a int, b int, s text)",
        "create table o(id int primary key, x int, t text, g bool, note text)",
        "create table e(id int primary key, d int)",
        "insert into d values (1,1,0,'q'),(2,2,1,'z'),(3,1,0,'z'),(4,9,1,'q')",
        "insert into o values (1,1,'q',true,'x  y'),(2,2,'z',false,'x y'),(3,7,null,null,null)",
        "insert into e values (1,1),(2,2),(3,4)",
    ] {
        sqlx::raw_sql(sql).execute(&pool).await.expect(sql);
    }
    let cases: &[(&str, &[&str])] = &[
        ("select d.id, o.id from d left join o on o.id = d.a where d.b = 1 or o.id is null order by 1,2", &["2|2", "4|NULL"]),
        ("select d.id, o.id from d left join o on o.id = d.a where not o.id is null order by 1,2", &["1|1", "2|2", "3|1"]),
        ("select d.id, o.id from d left join o on o.id = d.a where o.id is null order by 1,2", &["4|NULL"]),
        ("select d.id, o.id from d left join o on o.id = d.a and o.x = 2 where d.s = 'q' and o.id is null or d.id = 3 order by 1,2", &["1|NULL", "3|NULL", "4|NULL"]),
        ("select d.id, o.id from d join o on (o.id = d.a and o.note = 'x  y') or (o.id = d.a and o.note = 'zz') order by 1,2", &["1|1", "3|1"]),
        ("select d.id, o.id from d join o on (o.note = 'x  y' and d.b = 0) or (o.note = 'x  y' and d.b = 1) order by 1,2", &["1|1", "2|1", "3|1", "4|1"]),
        ("select d.id, l.x from d left join lateral (select o.x from o join e on e.id = o.id and e.d = d.id or o.id = 3 order by o.x limit 1) l on true order by 1", &["1|1", "2|2", "3|7", "4|7"]),
        ("select d.id, l.id from d, lateral (select o.id from o join e on o.id = e.id or e.d = d.a and o.x = 1 order by o.id limit 1) l order by 1", &["1|1", "2|1", "3|1", "4|1"]),
        ("select id from d where case when exists (select 1 from o where o.id = d.a and o.x = 1) and d.b = 0 then true else d.id = 4 end order by 1", &["1", "3", "4"]),
        ("select id from d where case when a in (select id from o where x = 2) then b = 1 else false end order by 1", &["2"]),
        ("select id from d where exists ((select 1 from o where (o.id = d.a)) union (select 1 from e where (e.d = d.id))) order by 1", &["1", "2", "3", "4"]),
        ("select id from d where exists (select 1 from o where (o.id = d.a) union select 1 from e where (e.d = d.id)) order by 1", &["1", "2", "3", "4"]),
    ];
    let mut wrong = Vec::new();
    for (sql, expected) in cases {
        match sqlx::raw_sql(*sql).fetch_all(&pool).await {
            Err(e) => wrong.push(format!("{sql}: {e}")),
            Ok(_) => {
                let got = rows(&pool, sql).await;
                if got != *expected {
                    wrong.push(format!("{sql}: {got:?}, not {expected:?}"));
                }
            }
        }
    }
    let writes: &[(&str, &str, &[&str])] = &[
        ("update d set b = 7 from o where d.a = o.id or d.b = 1 and t = 'q'", "select id, b from d order by 1", &["1|7", "2|7", "3|7", "4|7"]),
        ("update d set b = 7 from o where d.a = o.id or d.b = 1 and o.g", "select id, b from d order by 1", &["1|7", "2|7", "3|7", "4|7"]),
        ("update d set b = 7 from o where d.a = o.id and o.x = 1 or d.b = 1 and not o.g", "select id, b from d order by 1", &["1|7", "2|7", "3|7", "4|7"]),
        ("update d set b = 7 from o where (d.a = o.id or o.g) and (d.b = 1 or o.x in (7, 8))", "select id, b from d order by 1", &["1|0", "2|7", "3|0", "4|7"]),
        ("update d set b = 7 from o where d.b = 1 and (d.a = o.id or (o.t is null and (d.s = 'q' or o.x > 9)))", "select id, b from d order by 1", &["1|0", "2|7", "3|0", "4|7"]),
        ("delete from d using o where d.a = o.id and o.x = 2 or d.b = 1 and o.note = 'x  y' and d.s = 'q'", "select id, b from d order by 1", &["1|0", "3|0"]),
        ("delete from d using o where d.a = o.id or d.b = 1 and o.g is not true", "select id, b from d order by 1", &[]),
        ("delete from d using o where d.s = 'q' and (o.g or d.b = 1) and o.id = d.a", "select id, b from d order by 1", &["2|1", "3|0", "4|1"]),
        // A condition that another one guards from an error is not computed
        // for the rows that one rules out.
        ("update d set b = 7 from o where d.a = o.id or d.b = 1 and o.id = 9 and o.note::int > 5", "select id, b from d order by 1", &["1|7", "2|7", "3|7", "4|1"]),
        ("update d set b = 7 from o where d.a = o.id or d.b = 1\n and\n o.g", "select id, b from d order by 1", &["1|7", "2|7", "3|7", "4|7"]),
        ("update d set b = 7 from o where (d.a = o.id)or(d.b = 1 and(o.g))", "select id, b from d order by 1", &["1|7", "2|7", "3|7", "4|7"]),
        ("merge into d using o on case when d.a = o.id then true else false end when matched and case when o.x = 1 then true else false end then update set b = 7 when matched then delete", "select id, b from d order by 1", &["1|7", "3|7", "4|1"]),
        ("merge into d using o on d.a = o.id when matched and case when o.x = 1 then true else false end then update set b = 7 when not matched then insert values (o.id + 10, o.x, 0, 'n')", "select id, a, b from d order by 1", &["1|1|7", "2|2|1", "3|1|7", "4|9|1", "13|7|0"]),
    ];
    for (sql, read, expected) in writes {
        let mut tx = pool.begin().await.expect("begin");
        match sqlx::raw_sql(*sql).execute(&mut *tx).await {
            Err(e) => wrong.push(format!("{sql}: {e}")),
            Ok(_) => {
                let got: Vec<String> = sqlx::raw_sql(*read)
                    .fetch_all(&mut *tx)
                    .await
                    .expect(read)
                    .iter()
                    .map(|row| (0..row.len()).map(|i| row.try_get_unchecked::<String, _>(i).expect("text")).collect::<Vec<_>>().join("|"))
                    .collect();
                if got != *expected {
                    wrong.push(format!("{sql}: {got:?}, not {expected:?}"));
                }
            }
        }
        tx.rollback().await.expect("rollback");
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// A joined write with a subquery over a table that has columns of the
/// target's names: its recheck read the target's as that table's, held of no
/// row, and the write passed them all over without an error.
#[tokio::test(flavor = "multi_thread")]
async fn a_joined_write_with_a_correlated_subquery() {
    let server = TestServer::start().await.expect("server should start");
    let pool = server.connect_sqlx().await.expect("should connect");
    for sql in [
        "CREATE TABLE t (id INT PRIMARY KEY, v INT, tenant INT)",
        "INSERT INTO t SELECT g::int, 0, (g % 3)::int FROM generate_series(1, 300) AS g",
        "CREATE TABLE c (id INT PRIMARY KEY, pat TEXT, n TEXT, m INT)",
        "INSERT INTO c SELECT id, '(', 'select', 1 FROM t",
        "CREATE TABLE hold (id INT PRIMARY KEY, tenant INT, v INT)",
        "INSERT INTO hold VALUES (1, 0, 7), (2, 5, 7), (3, 0, 1)",
        "CREATE TABLE m (id INT PRIMARY KEY, v INT)",
        "INSERT INTO m VALUES (1, 0), (2, 7)",
    ] {
        sqlx::raw_sql(sql).execute(&pool).await.expect(sql);
    }
    let mut wrong = Vec::new();
    // As PostgreSQL 18 answers.
    for (condition, expected) in [
        ("a.id NOT IN (SELECT id FROM hold WHERE tenant = a.tenant)", 299),
        ("a.id IN (SELECT id FROM hold WHERE tenant = a.tenant)", 1),
        ("NOT EXISTS (SELECT 1 FROM hold WHERE hold.id = a.id)", 297),
        ("EXISTS (SELECT 1 FROM hold WHERE hold.id = a.id AND hold.tenant = a.tenant)", 1),
        ("EXISTS (SELECT 1 FROM t b WHERE b.tenant = a.tenant AND b.id = a.id)", 300),
        ("a.id NOT IN (SELECT id FROM hold) AND c.n = 'select'", 297),
        ("(a.id = 5 OR a.id IN (SELECT id FROM hold WHERE tenant = 0))", 3),
        // A pattern or a zone that is no constant is not read for the rows
        // another condition rules out.
        ("(a.v = 0 OR a.id = 1 AND c.m < 0 AND c.n LIKE c.pat)", 300),
        ("(a.id = 5 OR a.v = 0 AND c.n LIKE 'sel%' AND c.m = 1)", 300),
        ("(a.id = 5 OR a.v = 0 AND c.n ~* '^SEL' AND c.m = 1)", 300),
    ] {
        for sql in [
            format!("UPDATE t a SET v = 1 FROM c WHERE a.id = c.id AND {condition}"),
            format!("DELETE FROM t a USING c WHERE a.id = c.id AND {condition}"),
        ] {
            let mut tx = pool.begin().await.expect("begin");
            match sqlx::raw_sql(sqlx::AssertSqlSafe(sql.as_str())).execute(&mut *tx).await {
                Ok(done) if done.rows_affected() == expected => {}
                Ok(done) => wrong.push(format!("{sql}: {}, not {expected}", done.rows_affected())),
                Err(e) => wrong.push(format!("{sql}: {e}")),
            }
            tx.rollback().await.expect("rollback");
        }
    }
    // The target's own table as the source, by its name; and a query that
    // gives another table that name.
    for (from, condition, expected) in [
        ("t", "a.id = t.id + 1 AND EXISTS (SELECT 1 FROM hold WHERE hold.id = a.id AND hold.id <> t.id)", 2),
        ("t", "a.id = t.id + 1 AND NOT EXISTS (SELECT 1 FROM hold WHERE hold.id = a.id AND hold.tenant <> t.tenant)", 297),
        ("c", "a.id = c.id AND EXISTS (SELECT 1 FROM t x WHERE x.id = a.id AND x.v <> c.m)", 300),
        // Batches of every size around what one write takes, with a condition
        // all rows share beside each row's own.
        ("c", "a.id = c.id AND a.id <= 11 AND EXISTS (SELECT 1 FROM t x WHERE x.id = a.id AND x.v <> c.m) AND EXISTS (SELECT 1 FROM m WHERE m.v = a.v AND m.id <> a.id + 900)", 11),
        ("c", "a.id = c.id AND a.id <= 32 AND EXISTS (SELECT 1 FROM t x WHERE x.id = a.id AND x.v <> c.m) AND EXISTS (SELECT 1 FROM m WHERE m.v = a.v AND m.id <> a.id + 900)", 32),
        ("c", "a.id = c.id AND a.id <= 33 AND EXISTS (SELECT 1 FROM t x WHERE x.id = a.id AND x.v <> c.m) AND NOT EXISTS (SELECT 1 FROM m WHERE m.v = a.v AND m.id > a.id + 900)", 33),
        ("t b", "a.id = b.id AND EXISTS (SELECT 1 FROM hold WHERE hold.id = a.id AND hold.tenant <= b.tenant)", 2),
        ("t b", "a.id = b.id + 1 AND NOT EXISTS (SELECT 1 FROM hold WHERE hold.id = a.id AND hold.tenant <> b.tenant)", 297),
        // A query over the target reads none of what the statement wrote.
        ("c", "a.id = c.id AND EXISTS (SELECT 1 FROM t x WHERE x.id = 1 AND x.v < c.m)", 300),
        ("c", "a.id = c.id AND EXISTS (SELECT 1 FROM t x WHERE x.id = 1 AND x.v = 0 AND x.tenant <> a.tenant + 5)", 300),
        ("c", "a.id = c.id AND (SELECT count(*) FROM t x WHERE x.tenant = a.tenant AND x.v < c.m) = 100", 300),
        // The target's table in the query by its own name.
        ("c", "a.id = c.id AND EXISTS (SELECT 1 FROM t WHERE t.id = a.id + 1)", 299),
        ("t", "a.id = t.id AND a.id > 1 AND EXISTS (SELECT 1 FROM t WHERE t.id = a.id + 1)", 298),
        // A query in a query, both over the row being written: it was folded
        // into the same statement without end, and the server stopped.
        ("c", "a.id = c.id AND EXISTS (SELECT 1 FROM hold WHERE hold.id = a.id AND EXISTS (SELECT 1 FROM m WHERE m.id = a.id AND m.v < hold.v))", 1),
        ("c", "a.id = c.id AND EXISTS (SELECT 1 FROM hold WHERE hold.id = a.id AND NOT EXISTS (SELECT 1 FROM t WHERE t.id = a.id + 298))", 1),
        ("c", "a.id = c.id AND NOT EXISTS (SELECT 1 FROM hold WHERE hold.id = a.id AND EXISTS (SELECT 1 FROM m WHERE m.id = a.id AND m.v < hold.v))", 299),
        ("c", "a.id = c.id AND EXISTS (SELECT 1 FROM m t WHERE t.v = a.v AND t.id = c.id)", 1),
    ] {
        for sql in [
            format!("UPDATE t a SET v = 1 FROM {from} WHERE {condition}"),
            format!("DELETE FROM t a USING {from} WHERE {condition}"),
        ] {
            let mut tx = pool.begin().await.expect("begin");
            match sqlx::raw_sql(sqlx::AssertSqlSafe(sql.as_str())).execute(&mut *tx).await {
                Ok(done) if done.rows_affected() == expected => {}
                Ok(done) => wrong.push(format!("{sql}: {}, not {expected}", done.rows_affected())),
                Err(e) => wrong.push(format!("{sql}: {e}")),
            }
            tx.rollback().await.expect("rollback");
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// A joined write whose condition compares a value of its source with a
/// constant, beside one on the target: the value was written into the
/// recheck without its type, `'2024-02-29' = '2024-02-29'::date` held of no
/// row, and the write passed them all over without an error.
#[tokio::test(flavor = "multi_thread")]
async fn a_joined_write_rechecks_the_source_values_with_their_types() {
    let server = TestServer::start().await.expect("server should start");
    let pool = server.connect_sqlx().await.expect("should connect");
    for sql in [
        "CREATE TABLE t (id INT PRIMARY KEY, v INT)",
        "INSERT INTO t VALUES (1, 0), (2, 0), (3, 0)",
        "CREATE TABLE c (id INT PRIMARY KEY, d DATE, ts TIMESTAMP, tz TIMESTAMPTZ, h TIME, u UUID, bo BOOLEAN, m INT)",
        "INSERT INTO c VALUES (1, '2024-02-29', '2024-02-29 10:00', '2024-02-29 10:00+00', '10:00', '00000000-0000-0000-0000-000000000001', TRUE, 9), \
         (2, '2024-02-29', '2024-02-29 10:00', '2024-02-29 10:00+00', '10:00', '00000000-0000-0000-0000-000000000001', TRUE, 9), \
         (3, '2024-01-01', '2024-01-01 09:00', '2990-01-01 00:00+00', '09:00', '00000000-0000-0000-0000-000000000002', FALSE, 1)",
    ] {
        sqlx::raw_sql(sql).execute(&pool).await.expect(sql);
    }
    for sql in ["CREATE TABLE e (id INT PRIMARY KEY)", "INSERT INTO e VALUES (1), (2), (3)"] {
        sqlx::raw_sql(sql).execute(&pool).await.expect(sql);
    }
    let mut wrong = Vec::new();
    for condition in [
        "c.d = '2024-02-29'::date",
        "c.d = DATE '2024-02-29'",
        "c.d + 1 = '2024-03-01'::date",
        "c.d BETWEEN DATE '2024-02-29' AND DATE '2024-03-01'",
        "c.ts = '2024-02-29 10:00'",
        "c.ts >= TIMESTAMP '2024-02-29 10:00'",
        "c.ts + interval '1 day' > '2024-03-01'::timestamp",
        "c.tz = '2024-02-29 10:00+00'",
        "c.tz < now()",
        "c.h = TIME '10:00:00'",
        "c.u = '00000000-0000-0000-0000-000000000001'::uuid",
        "c.bo",
        "NOT (NOT c.bo)",
        "c.bo IS TRUE",
        "c.bo = 't'::boolean",
        "c.m * 2 = 18",
    ] {
        for write in [
            format!("UPDATE t a SET v = 1 FROM c WHERE a.id = c.id AND (a.v = 5 OR {condition})"),
            format!("DELETE FROM t a USING c WHERE a.id = c.id AND (a.v = 5 OR {condition})"),
            format!("UPDATE t a SET v = 1 FROM c WHERE a.id = c.id AND (a.v = 0 AND {condition})"),
            // Sources no schema gives the types of.
            format!("UPDATE t a SET v = 1 FROM (SELECT * FROM c) c WHERE a.id = c.id AND (a.v = 5 OR {condition})"),
            format!("DELETE FROM t a USING (SELECT * FROM c) c WHERE a.id = c.id AND (a.v = 5 OR {condition})"),
            format!("WITH c AS (SELECT * FROM c) UPDATE t a SET v = 1 FROM c WHERE a.id = c.id AND (a.v = 5 OR {condition})"),
            format!("UPDATE t a SET v = 1 FROM c JOIN e ON e.id = c.id WHERE a.id = c.id AND (a.v = 5 OR {condition})"),
        ] {
            let mut tx = pool.begin().await.expect("begin");
            match sqlx::raw_sql(AssertSqlSafe(write.clone())).execute(&mut *tx).await {
                Ok(done) if done.rows_affected() == 2 => {}
                Ok(done) => wrong.push(format!("{write}: {} rows", done.rows_affected())),
                Err(e) => wrong.push(format!("{write}: {e}")),
            }
            tx.rollback().await.expect("rollback");
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}
