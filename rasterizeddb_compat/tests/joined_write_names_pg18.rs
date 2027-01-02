//! `UPDATE … FROM`, `DELETE … USING` and `MERGE`: whose column each name is.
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

/// Refused while the recheck of a row read a source column as the target's
/// ("could not be rechecked … column "tid" does not exist").
#[tokio::test(flavor = "multi_thread")]
async fn a_bare_source_column_is_the_sources() {
    check(
        "CREATE TABLE t (id int PRIMARY KEY, v int, n text); INSERT INTO t VALUES (1,1,'a'),(2,2,'b'),(3,3,NULL); CREATE TABLE s (sid int PRIMARY KEY, tid int, w int); INSERT INTO s VALUES (1,1,10),(2,2,20); CREATE TABLE amb (id int, v int); INSERT INTO amb VALUES (1,9); CREATE TABLE nk (id int, v int); INSERT INTO nk VALUES (1,0),(2,0),(2,0); CREATE TABLE hold (id int, tenant int); INSERT INTO hold VALUES (2,2); CREATE TABLE lone (id int, tenant int, v int); INSERT INTO lone VALUES (1,1,0),(2,2,0),(3,1,0)",
        &[
            (
                "BEGIN; UPDATE t SET v = w FROM s WHERE id = tid; SELECT * FROM t ORDER BY id; ROLLBACK",
                &["1|10|a", "2|20|b", "3|3|NULL"],
            ),
            (
                "BEGIN; UPDATE t SET v = s.w FROM s WHERE t.id = tid AND w > 10; SELECT * FROM t ORDER BY id; ROLLBACK",
                &["1|1|a", "2|20|b", "3|3|NULL"],
            ),
            (
                "BEGIN; UPDATE t SET v = v + w FROM s WHERE t.id = tid; SELECT * FROM t ORDER BY id; ROLLBACK",
                &["1|11|a", "2|22|b", "3|3|NULL"],
            ),
            (
                "BEGIN; UPDATE t SET v = s.w FROM s WHERE t.id = s.tid AND (n = 'a' OR w = 20); SELECT * FROM t ORDER BY id; ROLLBACK",
                &["1|10|a", "2|20|b", "3|3|NULL"],
            ),
            (
                "BEGIN; DELETE FROM t USING s WHERE t.id = tid; SELECT * FROM t ORDER BY id; ROLLBACK",
                &["3|3|NULL"],
            ),
            (
                "BEGIN; UPDATE t SET v = g FROM generate_series(1,2) g WHERE g = t.id; SELECT * FROM t ORDER BY id; ROLLBACK",
                &["1|1|a", "2|2|b", "3|3|NULL"],
            ),
        ],
    )
    .await;
}

/// Breaks when a bare name is looked up in the target alone: the first wrote
/// the target's own `v`.
#[tokio::test(flavor = "multi_thread")]
async fn a_name_both_sides_have_is_ambiguous() {
    check(
        "CREATE TABLE t (id int PRIMARY KEY, v int, n text); INSERT INTO t VALUES (1,1,'a'),(2,2,'b'),(3,3,NULL); CREATE TABLE s (sid int PRIMARY KEY, tid int, w int); INSERT INTO s VALUES (1,1,10),(2,2,20); CREATE TABLE amb (id int, v int); INSERT INTO amb VALUES (1,9); CREATE TABLE nk (id int, v int); INSERT INTO nk VALUES (1,0),(2,0),(2,0); CREATE TABLE hold (id int, tenant int); INSERT INTO hold VALUES (2,2); CREATE TABLE lone (id int, tenant int, v int); INSERT INTO lone VALUES (1,1,0),(2,2,0),(3,1,0)",
        &[
            (
                "UPDATE t SET v = v + 1 FROM amb WHERE t.id = amb.id",
                &["ERROR 42702"],
            ),
            (
                "UPDATE t SET v = 7 FROM amb WHERE id = 1",
                &["ERROR 42702"],
            ),
            (
                "DELETE FROM t USING amb WHERE v = 9",
                &["ERROR 42702"],
            ),
            (
                "UPDATE t SET n = 'x' FROM amb WHERE t.id = amb.id RETURNING v",
                &["ERROR 42702"],
            ),
            (
                "SELECT * FROM t ORDER BY id",
                &["1|1|a", "2|2|b", "3|3|NULL"],
            ),
        ],
    )
    .await;
}

/// `RETURNING *` was the target alone, and a NUMERIC beside a source's column
/// was sent at another scale.
#[tokio::test(flavor = "multi_thread")]
async fn returning_reads_every_relation() {
    check(
        "CREATE TABLE t (id int PRIMARY KEY, v int, n text); INSERT INTO t VALUES (1,1,'a'),(2,2,'b'),(3,3,NULL); CREATE TABLE s (sid int PRIMARY KEY, tid int, w int); INSERT INTO s VALUES (1,1,10),(2,2,20); CREATE TABLE amb (id int, v int); INSERT INTO amb VALUES (1,9); CREATE TABLE nk (id int, v int); INSERT INTO nk VALUES (1,0),(2,0),(2,0); CREATE TABLE hold (id int, tenant int); INSERT INTO hold VALUES (2,2); CREATE TABLE lone (id int, tenant int, v int); INSERT INTO lone VALUES (1,1,0),(2,2,0),(3,1,0); CREATE TABLE money (id int PRIMARY KEY, p numeric(12,2), q numeric(10,3)); INSERT INTO money VALUES (1,7.25,1.5),(2,0.10,2); CREATE TABLE o (oid2 int PRIMARY KEY, arr int[], j jsonb, w int, ts text[]); INSERT INTO o VALUES (1,'{1,2}','{\"a\":1}',7,'{x}'),(2,NULL,NULL,8,NULL)",
        &[
            (
                "BEGIN; UPDATE t SET v = s.w FROM s WHERE t.id = s.tid RETURNING *; ROLLBACK",
                &["1|10|a|1|1|10", "2|20|b|2|2|20"],
            ),
            (
                "BEGIN; UPDATE t SET v = s.w FROM s WHERE t.id = s.tid RETURNING t.*; ROLLBACK",
                &["1|10|a", "2|20|b"],
            ),
            (
                "BEGIN; UPDATE t SET v = s.w FROM s WHERE t.id = s.tid RETURNING s.*; ROLLBACK",
                &["1|1|10", "2|2|20"],
            ),
            (
                "BEGIN; UPDATE t SET v = s.w FROM s WHERE t.id = s.tid RETURNING w; ROLLBACK",
                &["10", "20"],
            ),
            (
                "BEGIN; UPDATE t SET v = s.w FROM s WHERE t.id = s.tid RETURNING t.v + s.w AS z; ROLLBACK",
                &["20", "40"],
            ),
            (
                "BEGIN; DELETE FROM t USING s WHERE t.id = s.tid RETURNING *; ROLLBACK",
                &["1|1|a|1|1|10", "2|2|b|2|2|20"],
            ),
            (
                "BEGIN; UPDATE t SET v = s.w FROM s, nk WHERE s.tid = t.id AND nk.id = s.sid AND s.sid = 1 RETURNING t.*, s.w, nk.id; ROLLBACK",
                &["1|10|a|10|1"],
            ),
            (
                "BEGIN; UPDATE money m SET q = q FROM s WHERE m.id = s.sid RETURNING m.p, s.w, m.q; ROLLBACK",
                &["7.25|10|1.500", "0.10|20|2.000"],
            ),
            (
                "BEGIN; UPDATE t SET v = o.w FROM o WHERE t.id = o.oid2 RETURNING *; ROLLBACK",
                &["1|7|a|1|{1,2}|{\"a\": 1}|7|{x}", "2|8|b|2|NULL|NULL|8|NULL"],
            ),
            (
                "BEGIN; UPDATE t SET v = z.w FROM o AS z (k, a, j, w) WHERE t.id = z.k RETURNING t.id, z.w; ROLLBACK",
                &["1|7", "2|8"],
            ),
            (
                "BEGIN; DELETE FROM t USING o WHERE t.id = o.oid2 RETURNING t.id, o.*; ROLLBACK",
                &["1|1|{1,2}|{\"a\": 1}|7|{x}", "2|2|NULL|NULL|8|NULL"],
            ),
            (
                "BEGIN; UPDATE t SET v = 0 FROM o WHERE t.id = o.oid2 RETURNING t.v > o.w; ROLLBACK",
                &["f", "f"],
            ),
        ],
    )
    .await;
}

/// Arrays of the source, by their elements: text and jsonb ones record none,
/// and `DOUBLE[]` is no type a constant can be cast to.
#[tokio::test(flavor = "multi_thread")]
async fn returning_reads_a_sources_arrays() {
    check(
        "CREATE TABLE t (id int PRIMARY KEY, v int); INSERT INTO t VALUES (1,1); CREATE TABLE k (id int PRIMARY KEY, a text[], l jsonb[], m float8[], d date[]); INSERT INTO k VALUES (1, '{\"a b\",NULL,\"c,d\",\"q''s\"}', ARRAY['{\"a\":1}'::jsonb], '{1.5}', '{2026-01-01}')",
        &[(
            "BEGIN; UPDATE t SET v = 1 FROM k WHERE t.id = k.id RETURNING k.l, k.m, k.d, k.a; ROLLBACK",
            &["{\"{\\\"a\\\": 1}\"}|{1.5}|{2026-01-01}|{\"a b\",NULL,\"c,d\",q's}"],
        )],
    )
    .await;
}

/// A query in brackets after `USING`: its columns are of `RETURNING`, as an
/// UPDATE's are, and one it does not have is 42703.
#[tokio::test(flavor = "multi_thread")]
async fn a_delete_returns_a_derived_sources_columns() {
    check(
        "CREATE TABLE onl (id int PRIMARY KEY, v int); INSERT INTO onl VALUES (1,0),(2,0); CREATE TABLE ss (id int PRIMARY KEY, w int); INSERT INTO ss VALUES (1,5),(2,6)",
        &[
            ("BEGIN; DELETE FROM onl USING (SELECT id a, w b FROM ss) x WHERE onl.id = x.a RETURNING *; SELECT count(*) FROM onl; ROLLBACK", &["1|0|1|5", "2|0|2|6", "0"]),
            ("BEGIN; DELETE FROM onl USING(SELECT id a FROM ss)x WHERE onl.id = x.a AND a = 2 RETURNING x.a, onl.v; ROLLBACK", &["2|0"]),
            ("BEGIN; DELETE FROM onl USING (SELECT id a FROM ss) x WHERE onl.id = x.nob; ROLLBACK", &["ERROR 42703"]),
            ("BEGIN; WITH d AS (DELETE FROM onl USING ss x(a,b) WHERE onl.id = x.a RETURNING onl.id, x.b) SELECT * FROM d ORDER BY id; ROLLBACK", &["1|5", "2|6"]),
            ("BEGIN; UPDATE onl SET v = 1 FROM ss x(a,b,c) WHERE onl.id = x.b; ROLLBACK", &["ERROR 42P10"]),
            ("SELECT * FROM(SELECT 1 AS a)x", &["1"]),
            ("SELECT count(*) FROM ss WHERE EXISTS ((SELECT 1 FROM onl WHERE onl.id = ss.id AND ss.w = 5))", &["1"]),
        ],
    )
    .await;
}

/// Breaks when a comparison asks first whether each side is NULL: `nextval`
/// was called twice, and the second number compared.
#[tokio::test(flavor = "multi_thread")]
async fn a_comparison_computes_its_operands_once() {
    check(
        "CREATE SEQUENCE nq; CREATE TABLE two (id int); INSERT INTO two VALUES (1),(2)",
        &[
            ("SELECT nextval('nq') <= 1; SELECT currval('nq')", &["t", "1"]),
            ("SELECT NOT nextval('nq') > 2; SELECT currval('nq')", &["t", "2"]),
            ("SELECT nextval('nq') IN (3, 9); SELECT currval('nq')", &["t", "3"]),
            ("SELECT nextval('nq') > 0 FROM two; SELECT currval('nq')", &["t", "t", "5"]),
        ],
    )
    .await;
}

/// A joined source gave its first relation's name only.
#[tokio::test(flavor = "multi_thread")]
async fn a_source_may_be_an_outer_join() {
    check(
        "CREATE TABLE t (id int PRIMARY KEY, v int, n text); INSERT INTO t VALUES (1,1,'a'),(2,2,'b'),(3,3,NULL); CREATE TABLE s (sid int PRIMARY KEY, tid int, w int); INSERT INTO s VALUES (1,1,10),(2,2,20); CREATE TABLE amb (id int, v int); INSERT INTO amb VALUES (1,9); CREATE TABLE nk (id int, v int); INSERT INTO nk VALUES (1,0),(2,0),(2,0); CREATE TABLE hold (id int, tenant int); INSERT INTO hold VALUES (2,2); CREATE TABLE lone (id int, tenant int, v int); INSERT INTO lone VALUES (1,1,0),(2,2,0),(3,1,0)",
        &[
            (
                "BEGIN; UPDATE t SET v = s.w FROM s LEFT JOIN nk ON nk.id = s.sid WHERE s.tid = t.id AND nk.id = 1; SELECT * FROM t ORDER BY id; ROLLBACK",
                &["1|10|a", "2|2|b", "3|3|NULL"],
            ),
            (
                "BEGIN; UPDATE t SET v = s.w FROM s LEFT JOIN t z ON z.id = s.tid WHERE t.id = s.tid; SELECT * FROM t ORDER BY id; ROLLBACK",
                &["1|10|a", "2|20|b", "3|3|NULL"],
            ),
            (
                "BEGIN; UPDATE t SET v = s.w FROM s LEFT JOIN s z ON z.sid = s.sid WHERE t.id = s.tid AND z.w = 10; SELECT * FROM t ORDER BY id; ROLLBACK",
                &["1|10|a", "2|2|b", "3|3|NULL"],
            ),
            (
                "BEGIN; DELETE FROM t USING s LEFT JOIN amb ON amb.id = s.sid WHERE t.id = s.tid AND amb.id IS NULL; SELECT * FROM t ORDER BY id; ROLLBACK",
                &["1|1|a", "3|3|NULL"],
            ),
        ],
    )
    .await;
}

/// Breaks when a row is rechecked by asking `random()` or `nextval` again.
#[tokio::test(flavor = "multi_thread")]
async fn a_volatile_condition_is_asked_once_a_row() {
    check(
        "CREATE TABLE a (id int PRIMARY KEY, v int); CREATE TABLE s (id int PRIMARY KEY, w int); INSERT INTO a SELECT g, g%10 FROM generate_series(1,4000) g; INSERT INTO s SELECT g, 1 FROM generate_series(1,4000) g; CREATE SEQUENCE sq",
        &[
            (
                "BEGIN; UPDATE a SET v=100 FROM s WHERE a.id=s.id AND (a.v=5 OR random()<0.5); SELECT count(*) BETWEEN 2000 AND 2400 FROM a WHERE v=100; ROLLBACK",
                &["t"],
            ),
            (
                "BEGIN; UPDATE a SET v=100 FROM s WHERE a.id=s.id AND a.v < random()*10; SELECT count(*) BETWEEN 2000 AND 2400 FROM a WHERE v=100; ROLLBACK",
                &["t"],
            ),
            (
                "BEGIN; DELETE FROM a USING s WHERE a.id=s.id AND (a.v=5 OR random()<0.5); SELECT count(*) BETWEEN 1600 AND 2000 FROM a; ROLLBACK",
                &["t"],
            ),
            (
                "BEGIN; UPDATE a SET v=100 FROM s WHERE a.id=s.id AND (a.v=5 OR nextval('sq')%2=0); SELECT count(*) BETWEEN 2000 AND 2400 FROM a WHERE v=100; SELECT nextval('sq') <= 4001; ROLLBACK",
                &["t", "t"],
            ),
        ],
    )
    .await;
}

/// One pass of the operator rewrite lowered 64 and left the rest.
#[tokio::test(flavor = "multi_thread")]
async fn more_than_64_pattern_matches() {
    check(
        "CREATE TABLE t (id int PRIMARY KEY, name text, n int); CREATE TABLE p (id int PRIMARY KEY, pat text); INSERT INTO t SELECT g, 'name'||g, 0 FROM generate_series(1,300) g; INSERT INTO p SELECT g, '^name'||g||'$' FROM generate_series(1,300) g",
        &[
            (
                "BEGIN; UPDATE t SET n=1 FROM p WHERE t.id=p.id AND t.name ~ p.pat; SELECT count(*) FROM t WHERE n=1; ROLLBACK",
                &["300"],
            ),
            (
                "BEGIN; UPDATE t SET n=1 FROM p WHERE t.id=p.id AND t.name !~ p.pat; SELECT count(*) FROM t WHERE n=1; ROLLBACK",
                &["0"],
            ),
            (
                "BEGIN; DELETE FROM t USING p WHERE t.id=p.id AND t.name ~ p.pat; SELECT count(*) FROM t; ROLLBACK",
                &["0"],
            ),
            (
                "SELECT count(*) FROM t WHERE name ~ '^name1$' OR name ~ '^name2$' OR name ~ '^name3$' OR name ~ '^name4$' OR name ~ '^name5$' OR name ~ '^name6$' OR name ~ '^name7$' OR name ~ '^name8$' OR name ~ '^name9$' OR name ~ '^name10$' OR name ~ '^name11$' OR name ~ '^name12$' OR name ~ '^name13$' OR name ~ '^name14$' OR name ~ '^name15$' OR name ~ '^name16$' OR name ~ '^name17$' OR name ~ '^name18$' OR name ~ '^name19$' OR name ~ '^name20$' OR name ~ '^name21$' OR name ~ '^name22$' OR name ~ '^name23$' OR name ~ '^name24$' OR name ~ '^name25$' OR name ~ '^name26$' OR name ~ '^name27$' OR name ~ '^name28$' OR name ~ '^name29$' OR name ~ '^name30$' OR name ~ '^name31$' OR name ~ '^name32$' OR name ~ '^name33$' OR name ~ '^name34$' OR name ~ '^name35$' OR name ~ '^name36$' OR name ~ '^name37$' OR name ~ '^name38$' OR name ~ '^name39$' OR name ~ '^name40$' OR name ~ '^name41$' OR name ~ '^name42$' OR name ~ '^name43$' OR name ~ '^name44$' OR name ~ '^name45$' OR name ~ '^name46$' OR name ~ '^name47$' OR name ~ '^name48$' OR name ~ '^name49$' OR name ~ '^name50$' OR name ~ '^name51$' OR name ~ '^name52$' OR name ~ '^name53$' OR name ~ '^name54$' OR name ~ '^name55$' OR name ~ '^name56$' OR name ~ '^name57$' OR name ~ '^name58$' OR name ~ '^name59$' OR name ~ '^name60$' OR name ~ '^name61$' OR name ~ '^name62$' OR name ~ '^name63$' OR name ~ '^name64$' OR name ~ '^name65$' OR name ~ '^name66$' OR name ~ '^name67$' OR name ~ '^name68$' OR name ~ '^name69$' OR name ~ '^name70$'",
                &["70"],
            ),
            (
                "SELECT count(*) FROM t WHERE name !~ '^name1$' AND name !~ '^name2$' AND name !~ '^name3$' AND name !~ '^name4$' AND name !~ '^name5$' AND name !~ '^name6$' AND name !~ '^name7$' AND name !~ '^name8$' AND name !~ '^name9$' AND name !~ '^name10$' AND name !~ '^name11$' AND name !~ '^name12$' AND name !~ '^name13$' AND name !~ '^name14$' AND name !~ '^name15$' AND name !~ '^name16$' AND name !~ '^name17$' AND name !~ '^name18$' AND name !~ '^name19$' AND name !~ '^name20$' AND name !~ '^name21$' AND name !~ '^name22$' AND name !~ '^name23$' AND name !~ '^name24$' AND name !~ '^name25$' AND name !~ '^name26$' AND name !~ '^name27$' AND name !~ '^name28$' AND name !~ '^name29$' AND name !~ '^name30$' AND name !~ '^name31$' AND name !~ '^name32$' AND name !~ '^name33$' AND name !~ '^name34$' AND name !~ '^name35$' AND name !~ '^name36$' AND name !~ '^name37$' AND name !~ '^name38$' AND name !~ '^name39$' AND name !~ '^name40$' AND name !~ '^name41$' AND name !~ '^name42$' AND name !~ '^name43$' AND name !~ '^name44$' AND name !~ '^name45$' AND name !~ '^name46$' AND name !~ '^name47$' AND name !~ '^name48$' AND name !~ '^name49$' AND name !~ '^name50$' AND name !~ '^name51$' AND name !~ '^name52$' AND name !~ '^name53$' AND name !~ '^name54$' AND name !~ '^name55$' AND name !~ '^name56$' AND name !~ '^name57$' AND name !~ '^name58$' AND name !~ '^name59$' AND name !~ '^name60$' AND name !~ '^name61$' AND name !~ '^name62$' AND name !~ '^name63$' AND name !~ '^name64$' AND name !~ '^name65$' AND name !~ '^name66$' AND name !~ '^name67$' AND name !~ '^name68$' AND name !~ '^name69$' AND name !~ '^name70$'",
                &["230"],
            ),
            (
                "SELECT count(*) FROM t WHERE to_tsvector('simple', name) @@ to_tsquery('simple', 'name1') OR to_tsvector('simple', name) @@ to_tsquery('simple', 'name2') OR to_tsvector('simple', name) @@ to_tsquery('simple', 'name3') OR to_tsvector('simple', name) @@ to_tsquery('simple', 'name4') OR to_tsvector('simple', name) @@ to_tsquery('simple', 'name5') OR to_tsvector('simple', name) @@ to_tsquery('simple', 'name6') OR to_tsvector('simple', name) @@ to_tsquery('simple', 'name7') OR to_tsvector('simple', name) @@ to_tsquery('simple', 'name8') OR to_tsvector('simple', name) @@ to_tsquery('simple', 'name9') OR to_tsvector('simple', name) @@ to_tsquery('simple', 'name10') OR to_tsvector('simple', name) @@ to_tsquery('simple', 'name11') OR to_tsvector('simple', name) @@ to_tsquery('simple', 'name12') OR to_tsvector('simple', name) @@ to_tsquery('simple', 'name13') OR to_tsvector('simple', name) @@ to_tsquery('simple', 'name14') OR to_tsvector('simple', name) @@ to_tsquery('simple', 'name15') OR to_tsvector('simple', name) @@ to_tsquery('simple', 'name16') OR to_tsvector('simple', name) @@ to_tsquery('simple', 'name17') OR to_tsvector('simple', name) @@ to_tsquery('simple', 'name18') OR to_tsvector('simple', name) @@ to_tsquery('simple', 'name19') OR to_tsvector('simple', name) @@ to_tsquery('simple', 'name20') OR to_tsvector('simple', name) @@ to_tsquery('simple', 'name21') OR to_tsvector('simple', name) @@ to_tsquery('simple', 'name22') OR to_tsvector('simple', name) @@ to_tsquery('simple', 'name23') OR to_tsvector('simple', name) @@ to_tsquery('simple', 'name24') OR to_tsvector('simple', name) @@ to_tsquery('simple', 'name25') OR to_tsvector('simple', name) @@ to_tsquery('simple', 'name26') OR to_tsvector('simple', name) @@ to_tsquery('simple', 'name27') OR to_tsvector('simple', name) @@ to_tsquery('simple', 'name28') OR to_tsvector('simple', name) @@ to_tsquery('simple', 'name29') OR to_tsvector('simple', name) @@ to_tsquery('simple', 'name30') OR to_tsvector('simple', name) @@ to_tsquery('simple', 'name31') OR to_tsvector('simple', name) @@ to_tsquery('simple', 'name32') OR to_tsvector('simple', name) @@ to_tsquery('simple', 'name33') OR to_tsvector('simple', name) @@ to_tsquery('simple', 'name34') OR to_tsvector('simple', name) @@ to_tsquery('simple', 'name35') OR to_tsvector('simple', name) @@ to_tsquery('simple', 'name36') OR to_tsvector('simple', name) @@ to_tsquery('simple', 'name37') OR to_tsvector('simple', name) @@ to_tsquery('simple', 'name38') OR to_tsvector('simple', name) @@ to_tsquery('simple', 'name39') OR to_tsvector('simple', name) @@ to_tsquery('simple', 'name40') OR to_tsvector('simple', name) @@ to_tsquery('simple', 'name41') OR to_tsvector('simple', name) @@ to_tsquery('simple', 'name42') OR to_tsvector('simple', name) @@ to_tsquery('simple', 'name43') OR to_tsvector('simple', name) @@ to_tsquery('simple', 'name44') OR to_tsvector('simple', name) @@ to_tsquery('simple', 'name45') OR to_tsvector('simple', name) @@ to_tsquery('simple', 'name46') OR to_tsvector('simple', name) @@ to_tsquery('simple', 'name47') OR to_tsvector('simple', name) @@ to_tsquery('simple', 'name48') OR to_tsvector('simple', name) @@ to_tsquery('simple', 'name49') OR to_tsvector('simple', name) @@ to_tsquery('simple', 'name50') OR to_tsvector('simple', name) @@ to_tsquery('simple', 'name51') OR to_tsvector('simple', name) @@ to_tsquery('simple', 'name52') OR to_tsvector('simple', name) @@ to_tsquery('simple', 'name53') OR to_tsvector('simple', name) @@ to_tsquery('simple', 'name54') OR to_tsvector('simple', name) @@ to_tsquery('simple', 'name55') OR to_tsvector('simple', name) @@ to_tsquery('simple', 'name56') OR to_tsvector('simple', name) @@ to_tsquery('simple', 'name57') OR to_tsvector('simple', name) @@ to_tsquery('simple', 'name58') OR to_tsvector('simple', name) @@ to_tsquery('simple', 'name59') OR to_tsvector('simple', name) @@ to_tsquery('simple', 'name60') OR to_tsvector('simple', name) @@ to_tsquery('simple', 'name61') OR to_tsvector('simple', name) @@ to_tsquery('simple', 'name62') OR to_tsvector('simple', name) @@ to_tsquery('simple', 'name63') OR to_tsvector('simple', name) @@ to_tsquery('simple', 'name64') OR to_tsvector('simple', name) @@ to_tsquery('simple', 'name65') OR to_tsvector('simple', name) @@ to_tsquery('simple', 'name66') OR to_tsvector('simple', name) @@ to_tsquery('simple', 'name67') OR to_tsvector('simple', name) @@ to_tsquery('simple', 'name68') OR to_tsvector('simple', name) @@ to_tsquery('simple', 'name69') OR to_tsvector('simple', name) @@ to_tsquery('simple', 'name70')",
                &["70"],
            ),
        ],
    )
    .await;
}

/// The recheck of a row without a key was refused.
#[tokio::test(flavor = "multi_thread")]
async fn a_correlated_condition_needs_no_key() {
    check(
        "CREATE TABLE t (id int PRIMARY KEY, v int, n text); INSERT INTO t VALUES (1,1,'a'),(2,2,'b'),(3,3,NULL); CREATE TABLE s (sid int PRIMARY KEY, tid int, w int); INSERT INTO s VALUES (1,1,10),(2,2,20); CREATE TABLE amb (id int, v int); INSERT INTO amb VALUES (1,9); CREATE TABLE nk (id int, v int); INSERT INTO nk VALUES (1,0),(2,0),(2,0); CREATE TABLE hold (id int, tenant int); INSERT INTO hold VALUES (2,2); CREATE TABLE lone (id int, tenant int, v int); INSERT INTO lone VALUES (1,1,0),(2,2,0),(3,1,0)",
        &[
            (
                "BEGIN; UPDATE lone a SET v = 1 FROM s WHERE a.id = s.sid AND a.id NOT IN (SELECT id FROM hold WHERE tenant = a.tenant); SELECT id, tenant, v FROM lone ORDER BY id; ROLLBACK",
                &["1|1|1", "2|2|0", "3|1|0"],
            ),
            (
                "BEGIN; DELETE FROM lone a USING s WHERE a.id = s.sid AND a.id NOT IN (SELECT id FROM hold WHERE tenant = a.tenant); SELECT id, tenant, v FROM lone ORDER BY id; ROLLBACK",
                &["2|2|0", "3|1|0"],
            ),
        ],
    )
    .await;
}

/// A bare name of the inner table was refused, and so was a row two source
/// rows match though one or none writes it (21000 is for the second write).
#[tokio::test(flavor = "multi_thread")]
async fn merge_reads_a_subquerys_own_columns_and_writes_a_row_once() {
    check(
        "CREATE TABLE t (id int PRIMARY KEY, v int); INSERT INTO t VALUES (1,0),(2,0),(3,0); CREATE TABLE s (sid int PRIMARY KEY, w int); INSERT INTO s VALUES (1,1),(2,2),(4,4); CREATE TABLE h (id int, v int, z int); INSERT INTO h VALUES (1,5,1),(2,6,0); CREATE TABLE d (tid int, w int); INSERT INTO d VALUES (1,5),(1,7),(2,1)",
        &[
            (
                "BEGIN; MERGE INTO t USING s ON t.id=s.sid WHEN MATCHED AND EXISTS (SELECT 1 FROM h WHERE id=t.id AND z=0) THEN DELETE; SELECT * FROM t ORDER BY id; ROLLBACK",
                &["1|0", "3|0"],
            ),
            (
                "BEGIN; MERGE INTO t USING s ON t.id=s.sid WHEN MATCHED THEN UPDATE SET v=(SELECT max(v) FROM h); SELECT * FROM t ORDER BY id; ROLLBACK",
                &["1|6", "2|6", "3|0"],
            ),
            (
                "BEGIN; MERGE INTO t USING s ON t.id=s.sid WHEN MATCHED THEN UPDATE SET v=(SELECT z FROM h WHERE h.id=t.id); SELECT * FROM t ORDER BY id; ROLLBACK",
                &["1|1", "2|0", "3|0"],
            ),
            (
                "BEGIN; MERGE INTO t USING s ON t.id=s.sid WHEN NOT MATCHED THEN INSERT (id, v) VALUES (sid, (SELECT max(v) FROM h)); SELECT * FROM t ORDER BY id; ROLLBACK",
                &["1|0", "2|0", "3|0", "4|6"],
            ),
            (
                "BEGIN; MERGE INTO t USING s ON id=sid WHEN MATCHED THEN UPDATE SET v=v+w; SELECT * FROM t ORDER BY id; ROLLBACK",
                &["1|1", "2|2", "3|0"],
            ),
            (
                "BEGIN; MERGE INTO t USING d ON t.id=d.tid WHEN MATCHED AND d.w>6 THEN UPDATE SET v=d.w; SELECT * FROM t ORDER BY id; ROLLBACK",
                &["1|7", "2|0", "3|0"],
            ),
            (
                "BEGIN; MERGE INTO t USING d ON t.id=d.tid WHEN MATCHED THEN DO NOTHING; SELECT * FROM t ORDER BY id; ROLLBACK",
                &["1|0", "2|0", "3|0"],
            ),
            (
                "BEGIN; MERGE INTO t USING d ON t.id=d.tid WHEN MATCHED AND w = 7 THEN DELETE WHEN NOT MATCHED BY SOURCE THEN UPDATE SET v = -1; SELECT * FROM t ORDER BY id; ROLLBACK",
                &["2|0", "3|-1"],
            ),
            (
                "BEGIN; MERGE INTO t USING d ON t.id=d.tid WHEN MATCHED THEN UPDATE SET v=d.w; SELECT * FROM t ORDER BY id; ROLLBACK",
                &["ERROR 21000"],
            ),
        ],
    )
    .await;
}

/// 42P01 on both.
#[tokio::test(flavor = "multi_thread")]
async fn a_missing_relation_is_named() {
    check(
        "CREATE TABLE z (id int)",
        &[
            (
                "INSERT INTO nosuch VALUES (1)",
                &["ERROR 42P01"],
            ),
            (
                "UPDATE nosuch SET a = 1",
                &["ERROR 42P01"],
            ),
            (
                "DELETE FROM nosuch",
                &["ERROR 42P01"],
            ),
        ],
    )
    .await;
}

/// A joined write's RETURNING is described as the rows it sends, over the
/// extended protocol. Breaks when a source without a table (a derived table,
/// a function) leaves it described as no columns: the rows came with no
/// description, which ends the connection.
#[tokio::test(flavor = "multi_thread")]
async fn a_joined_returning_is_described_as_it_is_sent() {
    let (_server, client) = connected().await;
    client
        .batch_execute(
            "CREATE TABLE t (id int PRIMARY KEY, v int); INSERT INTO t VALUES (1,1),(2,2); \
             CREATE TABLE s (sid int PRIMARY KEY, w int); INSERT INTO s VALUES (1,10)",
        )
        .await
        .expect("setup");
    let cases: [(&str, &[&str], &[i32]); 3] = [
        ("UPDATE t SET v = s.w FROM s WHERE t.id = s.sid RETURNING *", &["id", "v", "sid", "w"], &[1, 10, 1, 10]),
        ("UPDATE t SET v = x.w FROM (SELECT sid, w FROM s) x WHERE t.id = x.sid RETURNING t.id, x.w", &["id", "w"], &[1, 10]),
        ("DELETE FROM t USING generate_series(1, 1) g WHERE t.id = g RETURNING t.id, t.v", &["id", "v"], &[1, 10]),
    ];
    for (sql, columns, row) in cases {
        let statement = client.prepare(sql).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
        let names: Vec<&str> = statement.columns().iter().map(|c| c.name()).collect();
        assert_eq!(names, columns, "{sql}");
        let rows = client.query(&statement, &[]).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
        let got: Vec<Vec<i32>> = rows.iter().map(|r| (0..r.len()).map(|i| r.get(i)).collect()).collect();
        assert_eq!(got, [row.to_vec()], "{sql}");
    }
}

/// A function's columns are of `RETURNING *`, which gave the target's alone;
/// `ONLY` was read as the table's name; and an alias's column list left the
/// source's columns unknown.
#[tokio::test(flavor = "multi_thread")]
async fn functions_only_and_column_lists() {
    check(
        "CREATE TABLE t4 (id int PRIMARY KEY, v int); INSERT INTO t4 VALUES (1,0),(2,0),(9,9); CREATE TABLE onl (id int PRIMARY KEY, v int); INSERT INTO onl VALUES (1,0),(2,0); CREATE TABLE ss (id int PRIMARY KEY, w int); INSERT INTO ss VALUES (1,5),(2,6)",
        &[
            ("BEGIN; UPDATE t4 SET v = g.g FROM generate_series(1,3) g WHERE t4.id = g.g RETURNING *; SELECT * FROM t4 ORDER BY id; ROLLBACK", &["1|1|1", "2|2|2", "1|1", "2|2", "9|9"]),
            ("BEGIN; UPDATE t4 SET v = g.g FROM generate_series(1,3) g WHERE t4.id = g.g RETURNING t4.*, g.g; SELECT * FROM t4 ORDER BY id; ROLLBACK", &["1|1|1", "2|2|2", "1|1", "2|2", "9|9"]),
            ("BEGIN; UPDATE t4 SET v = x FROM generate_series(1,3) g(x) WHERE id = x RETURNING *; SELECT * FROM t4 ORDER BY id; ROLLBACK", &["1|1|1", "2|2|2", "1|1", "2|2", "9|9"]),
            ("BEGIN; UPDATE t4 SET v = o FROM unnest(ARRAY['a','b']) WITH ORDINALITY u(s,o) WHERE id = o RETURNING *; SELECT * FROM t4 ORDER BY id; ROLLBACK", &["1|1|a|1", "2|2|b|2", "1|1", "2|2", "9|9"]),
            ("BEGIN; DELETE FROM t4 USING generate_series(9,9) g WHERE t4.id = g.g RETURNING *; SELECT * FROM t4 ORDER BY id; ROLLBACK", &["9|9|9", "1|0", "2|0"]),
            ("BEGIN; UPDATE ONLY onl SET v = 3; SELECT * FROM onl ORDER BY id; ROLLBACK", &["1|3", "2|3"]),
            ("BEGIN; UPDATE ONLY onl SET v = ss.w FROM ss WHERE onl.id = ss.id RETURNING *; SELECT * FROM onl ORDER BY id; ROLLBACK", &["1|5|1|5", "2|6|2|6", "1|5", "2|6"]),
            ("BEGIN; UPDATE ONLY onl AS o SET v = ss.w FROM ss WHERE o.id = ss.id RETURNING o.v; SELECT * FROM onl ORDER BY id; ROLLBACK", &["5", "6", "1|5", "2|6"]),
            ("BEGIN; DELETE FROM ONLY onl USING ss WHERE onl.id = ss.id AND ss.w = 6 RETURNING onl.id; SELECT * FROM onl ORDER BY id; ROLLBACK", &["2", "1|0"]),
            ("BEGIN; UPDATE onl SET v = x.b FROM ss AS x(a,b) WHERE onl.id = a RETURNING *; SELECT * FROM onl ORDER BY id; ROLLBACK", &["1|5|1|5", "2|6|2|6", "1|5", "2|6"]),
            ("BEGIN; UPDATE onl SET v = b + 1 FROM ss x(a,b) WHERE onl.id = x.a AND b > 5 RETURNING onl.id, b, x.a AS k; SELECT * FROM onl ORDER BY id; ROLLBACK", &["2|6|2", "1|0", "2|7"]),
            ("BEGIN; UPDATE onl SET v = x.w FROM ss x(a) WHERE onl.id = a RETURNING v; SELECT * FROM onl ORDER BY id; ROLLBACK", &["5", "6", "1|5", "2|6"]),
            ("BEGIN; UPDATE onl SET v = x.b FROM ss x(a) WHERE onl.id = a; SELECT * FROM onl ORDER BY id; ROLLBACK", &["ERROR 42703"]),
            ("BEGIN; DELETE FROM onl USING ss AS x(a,b) WHERE onl.id = a AND b = 6 RETURNING *, x.b; SELECT * FROM onl ORDER BY id; ROLLBACK", &["2|0|2|6|6", "1|0"]),
        ],
    )
    .await;
}
