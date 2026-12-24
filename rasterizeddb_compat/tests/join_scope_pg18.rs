//! What a column, a `*` and an `ON` read in a join: `USING` beside subqueries,
//! set operations and joined writes, `LATERAL`, and commas.
//!
//! Every answer here is PostgreSQL 18's, made by running the same text on it.

use rasterizeddb_compat::TestServer;

/// `sql` over the simple protocol: its rows as `a|b`, a NULL as `NULL`, or
/// `ERROR <sqlstate>` where it stops.
async fn answer(client: &tokio_postgres::Client, sql: &str) -> Vec<String> {
    match client.simple_query(sql).await {
        Ok(messages) => messages
            .iter()
            .filter_map(|m| match m {
                tokio_postgres::SimpleQueryMessage::Row(row) => Some(
                    (0..row.len()).map(|i| row.get(i).unwrap_or("NULL").to_string()).collect::<Vec<_>>().join("|"),
                ),
                _ => None,
            })
            .collect(),
        Err(e) => {
            let _ = client.simple_query("ROLLBACK").await;
            match e.code() {
                Some(code) => vec![format!("ERROR {}", code.code())],
                None => panic!("{sql}: {e}"),
            }
        }
    }
}

async fn connected() -> (TestServer, tokio_postgres::Client) {
    let server = TestServer::start().await.expect("server");
    let (client, connection) = tokio_postgres::connect(&server.url(), tokio_postgres::NoTls).await.expect("connect");
    tokio::spawn(async move {
        let _ = connection.await;
    });
    (server, client)
}

/// Each statement's answer beside PostgreSQL's, every difference shown.
async fn check(setup: &str, cases: &[(&str, &[&str])]) {
    let (_server, client) = connected().await;
    client.batch_execute(setup).await.expect("setup");
    let mut wrong = Vec::new();
    for (sql, expected) in cases {
        let got = answer(&client, sql).await;
        if got != *expected {
            wrong.push(format!("{sql}\n  got      {got:?}\n  expected {expected:?}"));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

const SETUP: &str = "CREATE TABLE ua (id int, p int); INSERT INTO ua VALUES (1,2),(3,4); CREATE TABLE ub (id int, q int); INSERT INTO ub VALUES (1,10),(4,40); CREATE TABLE uc (r int); INSERT INTO uc VALUES (7); CREATE TABLE sq (id int, m int); INSERT INTO sq VALUES (7,1),(4,2); CREATE TABLE ja (x int); INSERT INTO ja VALUES (1),(2); CREATE TABLE jb (y int); INSERT INTO jb VALUES (10),(20); CREATE TABLE jc (z int); INSERT INTO jc VALUES (10),(30); CREATE TABLE tt (id int PRIMARY KEY, v int); INSERT INTO tt VALUES (1,10),(3,30),(4,40)";

/// `id` in the subquery is `sq.id`, not the USING column of the query around it:
/// such a condition was silently true of the wrong rows.
#[tokio::test(flavor = "multi_thread")]
async fn a_subquery_reads_its_own_column_not_the_merged_one() {
    check(
        SETUP,
        &[
            (
                "SELECT * FROM ua JOIN ub USING (id) WHERE id IN (SELECT id FROM sq)",
                &[],
            ),
            (
                "SELECT id FROM ua RIGHT JOIN ub USING (id) WHERE id IN (SELECT id FROM sq)",
                &["4"],
            ),
            (
                "SELECT id, (SELECT max(id) FROM sq) FROM ua JOIN ub USING (id)",
                &["1|7"],
            ),
            (
                "SELECT * FROM ua JOIN ub USING (id) WHERE EXISTS (SELECT 1 FROM sq WHERE id = 7)",
                &["1|2|10"],
            ),
            (
                "SELECT * FROM ua JOIN ub USING (id) WHERE NOT EXISTS (SELECT 1 FROM sq WHERE id = 7)",
                &[],
            ),
            (
                "SELECT id, (SELECT count(*) FROM uc WHERE r > id) FROM ua JOIN ub USING (id)",
                &["1|1"],
            ),
            (
                "SELECT id, (SELECT count(*) FROM sq WHERE sq.m = id) FROM ua JOIN ub USING (id)",
                &["1|0"],
            ),
            (
                "SELECT id FROM ub LEFT JOIN ua USING (id) WHERE id IN (SELECT id FROM sq JOIN ub USING (id)) ORDER BY 1",
                &["4"],
            ),
            (
                "SELECT id /* id */, 'id' FROM ua JOIN ub USING (id) -- id",
                &["1|id"],
            ),
            (
                "WITH w AS (SELECT 1 AS n) SELECT * FROM ua JOIN ub USING (id) WHERE EXISTS (SELECT 1 FROM w WHERE n = id)",
                &["1|2|10"],
            ),
            (
                "SELECT (SELECT 7 AS id UNION SELECT 8 ORDER BY id LIMIT 1) FROM ua JOIN ub USING (id)",
                &["7"],
            ),
        ],
    )
    .await;
}

/// An output column's name wins over the merged column in `ORDER BY`.
#[tokio::test(flavor = "multi_thread")]
async fn order_by_reads_the_output_name_first() {
    check(
        SETUP,
        &[
            (
                "SELECT -ua.p AS id FROM ua LEFT JOIN ub USING (id) ORDER BY id",
                &["-4", "-2"],
            ),
            (
                "SELECT 5 - id AS id FROM ua LEFT JOIN ub USING (id) ORDER BY id",
                &["2", "4"],
            ),
            (
                "SELECT id FROM ua FULL JOIN ub USING (id) ORDER BY id DESC",
                &["4", "3", "1"],
            ),
            (
                "SELECT p FROM ua FULL JOIN ub USING (id) ORDER BY id",
                &["2", "4", "NULL"],
            ),
            (
                "SELECT ub.id, p FROM ua FULL JOIN ub USING (id) ORDER BY id",
                &["1|2", "4|NULL", "NULL|4"],
            ),
            (
                "SELECT ua.id, ub.id FROM ua LEFT JOIN ub USING (id) ORDER BY id",
                &["ERROR 42702"],
            ),
            (
                "SELECT DISTINCT ON (id) * FROM ua JOIN ub USING (id) ORDER BY id",
                &["1|2|10"],
            ),
        ],
    )
    .await;
}

/// A cast's type and an alias are not the column of that name; a later table's
/// `ON` may read it, and one with the name too makes it ambiguous.
#[tokio::test(flavor = "multi_thread")]
async fn what_a_merged_name_is() {
    check(
        &format!("{SETUP}; CREATE TABLE da (date date, a int); INSERT INTO da VALUES ('2024-01-02',1); CREATE TABLE db (date date, b int); INSERT INTO db VALUES ('2024-01-02',2)"),
        &[
            ("SELECT count(*) FROM da JOIN db USING (date) WHERE date = '2024-01-02'::date", &["1"]),
            ("SELECT p id FROM ua JOIN ub USING (id)", &["2"]),
            ("SELECT * FROM ua JOIN ub USING (id) JOIN jc ON z = id * 10", &["1|2|10|10"]),
            ("SELECT id FROM ua JOIN ub USING (id) JOIN sq ON sq.m = ub.id", &["ERROR 42702"]),
        ],
    )
    .await;
}

/// The query of an `INSERT` and of a `CREATE TABLE … AS`.
#[tokio::test(flavor = "multi_thread")]
async fn using_in_a_query_that_is_stored() {
    check(
        SETUP,
        &[
            ("INSERT INTO jc SELECT id FROM ua JOIN ub USING (id) RETURNING z", &["1"]),
            ("CREATE TABLE ct AS SELECT id, q FROM ua JOIN ub USING (id) WITH DATA; SELECT * FROM ct", &["1|10"]),
            ("CREATE MATERIALIZED VIEW cm AS SELECT id, q FROM ua NATURAL JOIN ub; SELECT * FROM cm", &["1|10"]),
        ],
    )
    .await;
}

/// `USING` was rewritten in the first branch alone.
#[tokio::test(flavor = "multi_thread")]
async fn using_in_every_branch_of_a_set_operation() {
    check(
        SETUP,
        &[
            (
                "SELECT id FROM ua JOIN ub USING (id) UNION SELECT id FROM sq ORDER BY id",
                &["1", "4", "7"],
            ),
            (
                "SELECT id FROM sq UNION ALL SELECT id FROM ua JOIN ub USING (id) ORDER BY id",
                &["1", "4", "7"],
            ),
            (
                "SELECT id FROM ua JOIN ub USING (id) UNION ALL SELECT id FROM ua NATURAL JOIN ub",
                &["1", "1"],
            ),
        ],
    )
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_joined_writes_source_may_be_joined_with_using() {
    check(
        SETUP,
        &[
            (
                "BEGIN; UPDATE tt SET v = q + 1 FROM ua JOIN ub USING (id) WHERE tt.id = ua.id; SELECT * FROM tt ORDER BY id; ROLLBACK",
                &["1|11", "3|30", "4|40"],
            ),
            (
                "BEGIN; UPDATE tt SET v = p + q FROM ua NATURAL JOIN ub WHERE tt.id = ub.id; SELECT * FROM tt ORDER BY id; ROLLBACK",
                &["1|12", "3|30", "4|40"],
            ),
            (
                "BEGIN; UPDATE tt SET v = coalesce(p, -1) FROM ua RIGHT JOIN ub USING (id) WHERE tt.id = ub.id; SELECT * FROM tt ORDER BY id; ROLLBACK",
                &["1|2", "3|30", "4|-1"],
            ),
            (
                "BEGIN; DELETE FROM tt USING ua JOIN ub USING (id) WHERE tt.id = ub.id; SELECT * FROM tt ORDER BY id; ROLLBACK",
                &["3|30", "4|40"],
            ),
            (
                "BEGIN; UPDATE tt SET v = q FROM ua JOIN ub USING (id) WHERE tt.id = ua.id RETURNING *; ROLLBACK",
                &["1|10|1|2|10"],
            ),
            (
                "BEGIN; DELETE FROM tt USING ua FULL JOIN ub USING (id) WHERE tt.id = ub.id AND q = 40 RETURNING *; ROLLBACK",
                &["4|40|4|NULL|40"],
            ),
        ],
    )
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn an_update_from_without_a_condition_writes_every_row_once() {
    check(
        SETUP,
        &[
            (
                "BEGIN; UPDATE tt SET v = r FROM uc; SELECT * FROM tt ORDER BY id; ROLLBACK",
                &["1|7", "3|7", "4|7"],
            ),
            (
                "BEGIN; UPDATE tt SET v = 9 FROM ja; SELECT * FROM tt ORDER BY id; ROLLBACK",
                &["1|9", "3|9", "4|9"],
            ),
            (
                "BEGIN; UPDATE tt SET v = 9 FROM (SELECT * FROM uc WHERE r = 0) z; SELECT * FROM tt ORDER BY id; ROLLBACK",
                &["1|10", "3|30", "4|40"],
            ),
        ],
    )
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_star_beside_a_lateral_item() {
    check(
        SETUP,
        &[
            (
                "SELECT * FROM ua, LATERAL (SELECT ua.p + 1 AS pp) l ORDER BY 1",
                &["1|2|3", "3|4|5"],
            ),
            (
                "SELECT * FROM ua JOIN ub USING (id), LATERAL (SELECT ua.p + 1 AS pp) l",
                &["1|2|10|3"],
            ),
            (
                "SELECT * FROM ua FULL JOIN ub USING (id) CROSS JOIN LATERAL (SELECT ub.q + 1 AS pp) l ORDER BY 1",
                &["1|2|10|11", "3|4|NULL|NULL", "4|NULL|40|41"],
            ),
            (
                "SELECT * FROM ua JOIN ub USING (id) LEFT JOIN LATERAL (SELECT ub.q + 1 AS pp WHERE ub.q > 100) l ON true",
                &["1|2|10|NULL"],
            ),
            (
                "SELECT * FROM uc, ua FULL JOIN ub USING (id) ORDER BY 2",
                &["7|1|2|10", "7|3|4|NULL", "7|4|NULL|40"],
            ),
        ],
    )
    .await;
}

/// A view, or a subquery with a quoted alias, before a comma: what follows the
/// comma was not joined, so the view's rows came alone and counted alone.
#[tokio::test(flavor = "multi_thread")]
async fn a_view_before_a_comma_is_joined_with_what_follows() {
    let setup = format!(
        "{SETUP}; CREATE VIEW va AS SELECT id, p FROM ua; CREATE VIEW \"my view\" AS SELECT id, p FROM ua; \
         CREATE VIEW \"order\" AS SELECT id, p FROM ua"
    );
    check(
        &setup,
        &[
            ("SELECT count(*) FROM va, ub", &["4"]),
            ("SELECT count(*) FROM va, ub b WHERE b.id = 1", &["2"]),
            ("SELECT * FROM va, ub b ORDER BY 1, 3", &["1|2|1|10", "1|2|4|40", "3|4|1|10", "3|4|4|40"]),
            ("SELECT va.p, b.q FROM va, ub b WHERE va.id = b.id", &["2|10"]),
            ("SELECT count(*) FROM va, ub, uc, va v2", &["8"]),
            ("SELECT x.q FROM (SELECT b.q FROM va, ub AS b WHERE va.id = 3) x ORDER BY 1", &["10", "40"]),
            ("SELECT \"s\".p, b.q FROM (SELECT p FROM ua) AS \"s\",ub b ORDER BY 1, 2", &["2|10", "2|40", "4|10", "4|40"]),
            ("SELECT count(*) FROM \"my view\", ub", &["4"]),
            ("SELECT \"my view\".p, ub.q FROM \"my view\" JOIN ub ON ub.id = \"my view\".id", &["2|10"]),
            ("SELECT count(*) FROM \"order\", ub", &["4"]),
            ("SELECT \"order\".p, ub.q FROM \"order\" JOIN ub ON ub.id = \"order\".id", &["2|10"]),
        ],
    )
    .await;
}

/// A `*` behind an alias that names columns, however it is spaced: the list was
/// a part of the alias, a syntax error, or left the columns their old names.
#[tokio::test(flavor = "multi_thread")]
async fn a_star_behind_an_alias_with_a_column_list() {
    let setup = format!("{SETUP}; CREATE VIEW va AS SELECT id, p FROM ua");
    check(
        &setup,
        &[
            ("SELECT count(*) FROM (SELECT * FROM ua) x(a)", &["2"]),
            ("SELECT count(*) FROM (SELECT * FROM ua) x (a)", &["2"]),
            ("SELECT count(*) FROM (SELECT * FROM ua) AS x(a, b)", &["2"]),
            ("SELECT count(*) FROM (SELECT * FROM ua WHERE id > 1) AS \"x\"(a)", &["1"]),
            ("SELECT count(*) FROM (SELECT * FROM ua) \"my x\"(\"a b\")", &["2"]),
            ("SELECT count(*) FROM (SELECT * FROM ua LIMIT 1) x(a)", &["1"]),
            ("SELECT count(*) FROM (SELECT * FROM generate_series(1,3)) x(a)", &["3"]),
            ("SELECT count(*) FROM (SELECT ua.* FROM ua JOIN ub ON true) x(a)", &["4"]),
            ("SELECT count(*) FROM (SELECT * FROM va) x(a)", &["2"]),
            ("SELECT count(*) FROM (SELECT * FROM ua) x(a), ub", &["4"]),
            // The list's names are the columns', not those inside.
            ("SELECT * FROM (SELECT * FROM ua) x(p, id) WHERE id = 2", &["1|2"]),
            ("SELECT * FROM (SELECT * FROM ua) x (p, id), ub WHERE x.id = 2 AND ub.id = 1", &["1|2|1|10"]),
            ("SELECT * FROM (SELECT * FROM ua) x(p, id), ub WHERE x.id = 2 AND ub.id = 1", &["1|2|1|10"]),
            ("SELECT count(*) FROM (SELECT * FROM ua) x(p, id) JOIN ub ON ub.id = x.id", &["1"]),
            ("SELECT count(*) FROM (SELECT * FROM ua LIMIT 5) x (p, id) WHERE id = 4", &["1"]),
            ("SELECT k, p FROM (SELECT * FROM ua) AS \"x\"(k) WHERE p = 2", &["1|2"]),
            ("SELECT sum(1) FROM (SELECT * FROM ua) x(a)", &["2"]),
            ("SELECT n FROM (SELECT * FROM generate_series(1,3)) x(n) WHERE n > 1 ORDER BY 1", &["2", "3"]),
        ],
    )
    .await;
    let (_server, client) = connected().await;
    client.batch_execute(SETUP).await.expect("setup");
    for sql in ["SELECT count(*) FROM (SELECT * FROM ua) x(a, b, c)", "SELECT count(*) FROM (SELECT * FROM ua WHERE id > 9) x (a, b, c)", "SELECT * FROM (SELECT * FROM ua) x(a, b, c)"] {
        let refused = client.simple_query(sql).await.expect_err(sql);
        let refused = refused.as_db_error().expect("a database error");
        assert_eq!(refused.code().code(), "42P10", "{sql}: {refused:?}");
        assert_eq!(refused.message(), "table \"x\" has 2 columns available but 3 columns specified", "{sql}");
    }
}

/// A comma binds looser than a join, so nothing left of it is in an ON's reach.
#[tokio::test(flavor = "multi_thread")]
async fn on_reads_its_own_join_alone() {
    check(
        SETUP,
        &[
            (
                "SELECT * FROM ja, jb JOIN jc ON jc.z = ja.x",
                &["ERROR 42P01"],
            ),
            (
                "SELECT * FROM ja, jb LEFT JOIN jc ON jc.z = ja.x * 10",
                &["ERROR 42P01"],
            ),
            (
                "SELECT * FROM ja CROSS JOIN jb JOIN jc ON jc.z = ja.x * 10 ORDER BY 1, 2, 3",
                &["1|10|10", "1|20|10"],
            ),
            (
                "SELECT * FROM ja, jb RIGHT JOIN jc ON y = z ORDER BY 1, 3",
                &["1|10|10", "1|NULL|30", "2|10|10", "2|NULL|30"],
            ),
            (
                "SELECT * FROM ja, jb FULL JOIN jc ON y = z ORDER BY 1, 2, 3",
                &["1|10|10", "1|20|NULL", "1|NULL|30", "2|10|10", "2|20|NULL", "2|NULL|30"],
            ),
            (
                "SELECT x, z FROM ja, (jb RIGHT JOIN jc ON y = z) ORDER BY 1, 2",
                &["1|10", "1|30", "2|10", "2|30"],
            ),
            (
                "SELECT x, z FROM ja CROSS JOIN (jb RIGHT JOIN jc ON y = z) ORDER BY 1, 2",
                &["1|10", "1|30", "2|10", "2|30"],
            ),
        ],
    )
    .await;
}

/// `tt.` is the second item, not the first one's `a`.
#[tokio::test(flavor = "multi_thread")]
async fn a_table_beside_its_own_alias() {
    check(
        SETUP,
        &[
            (
                "SELECT a.id, tt.id FROM tt a, tt WHERE a.id = 1 ORDER BY 2",
                &["1|1", "1|3", "1|4"],
            ),
            (
                "SELECT tt.* FROM tt a, tt WHERE a.id = 1 AND tt.id = 3",
                &["3|30"],
            ),
            (
                "SELECT sum(tt.v), sum(a.v) FROM tt a, tt WHERE a.id = 1",
                &["80|30"],
            ),
        ],
    )
    .await;
}

/// `s` is read through its policy wherever it stands in the source: `4` keeps
/// its value, since the role sees no row of `s` for it.
#[tokio::test(flavor = "multi_thread")]
async fn a_joined_source_under_a_row_policy() {
    check(
        "CREATE ROLE jw_u; CREATE TABLE t (id int PRIMARY KEY, v int, tenant int); INSERT INTO t VALUES (1,0,1),(2,0,1),(3,0,2),(4,0,2),(5,0,3); CREATE TABLE s (id int PRIMARY KEY, tid int, w int, tenant int); INSERT INTO s VALUES (1,1,10,1),(2,2,20,2),(3,3,30,1),(4,4,40,2),(5,5,50,1); CREATE TABLE h (id int PRIMARY KEY, tenant int); INSERT INTO h VALUES (1,1),(3,2),(4,2),(5,1); ALTER TABLE s ENABLE ROW LEVEL SECURITY; CREATE POLICY sp ON s USING (tenant = 1); GRANT SELECT, UPDATE, DELETE ON t, s, h TO jw_u; SET ROLE jw_u",
        &[
            (
                "BEGIN; UPDATE t SET v = s.w FROM h JOIN s ON s.tid = h.id WHERE t.id = h.id; SELECT * FROM t ORDER BY id; ROLLBACK",
                &["1|10|1", "2|0|1", "3|30|2", "4|0|2", "5|50|3"],
            ),
            (
                "BEGIN; UPDATE t SET v = b.w FROM s b JOIN h ON b.tid = h.id WHERE t.id = h.id; SELECT * FROM t ORDER BY id; ROLLBACK",
                &["1|10|1", "2|0|1", "3|30|2", "4|0|2", "5|50|3"],
            ),
            (
                "BEGIN; DELETE FROM t USING h JOIN s ON s.tid = h.id WHERE t.id = h.id; SELECT * FROM t ORDER BY id; ROLLBACK",
                &["2|0|1", "4|0|2"],
            ),
        ],
    )
    .await;
}
