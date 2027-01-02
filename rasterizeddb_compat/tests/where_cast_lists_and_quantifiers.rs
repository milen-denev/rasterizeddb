//! `WHERE` forms PostgreSQL runs that were refused: a cast constant in an `IN`
//! list (`id IN (CAST('…' AS uuid))`), an expression beside `ANY` over an array
//! literal (`id::text = ANY('{…}')`), a `timestamptz` literal with a zone and no
//! time, and an array column in an `IN` list. In SELECT, UPDATE and DELETE,
//! under row-level security and a row trigger, and in prepared statements run
//! several times. Every expected value is PostgreSQL 18's.

use rasterizeddb_compat::TestServer;
use tokio_postgres::{Client, SimpleQueryMessage};

const A: &str = "01a29cb2-2774-7d82-bb9a-6c64601f34fe";
const B: &str = "01a29cb2-2774-7d82-bb9a-6c64601f34ff";
const C: &str = "01a29cb2-2774-7d82-bb9a-6c64601f3400";

/// Cast constants beside a column of their type: in a list, a row, an array.
const CASTS: &[(&str, &str)] = &[
    (r#"id IN (CAST('<A>' AS uuid))"#, "1"),
    (r#"id IN (CAST('<A>' AS uuid), CAST('<B>' AS uuid))"#, "1,2"),
    (r#"id IN ('<A>'::uuid, '<B>'::uuid)"#, "1,2"),
    (r#"id IN (uuid '<A>')"#, "1"),
    (r#"f.id IN (CAST('<A>' AS uuid), f.u)"#, "1,3"),
    (r#"u NOT IN (CAST('<A>' AS uuid))"#, "3"),
    (r#"u NOT IN (CAST('<A>' AS uuid), NULL)"#, ""),
    (r#"u IN (CAST('<A>' AS uuid), CAST(NULL AS uuid))"#, "1"),
    (r#"u IN ('<A>'::uuid, NULL::uuid)"#, "1"),
    (r#"u IN (NULL::uuid)"#, ""),
    (r#"NOT (u IN (CAST('<A>' AS uuid)))"#, "3"),
    (r#"NOT (u IN (CAST('<A>' AS uuid), NULL))"#, ""),
    (r#"n = 2 OR id IN (CAST('<A>' AS uuid))"#, "1,2"),
    (r#"id = ANY(ARRAY['<A>'::uuid])"#, "1"),
    (r#"id = ANY(ARRAY['<A>'::uuid, '<B>', NULL])"#, "1,2"),
    (r#"u <> ALL(ARRAY['<A>'::uuid])"#, "3"),
    (r#"u <> ALL(ARRAY['<A>'::uuid, NULL])"#, ""),
    (r#"tm IN (CAST('10:00' AS time), CAST('11:30' AS time))"#, "1"),
    (r#"tm IN (NULL::time without time zone, '10:00'::time without time zone)"#, "1"),
    (r#"tm IN ('10 hours'::interval)"#, "1"),
    (r#"tz IN (CAST('10:00+00' AS timetz))"#, "1"),
    (r#"iv IN (CAST('24:00:00' AS interval))"#, "1"),
    (r#"j IN (CAST('{"a": 1}' AS jsonb))"#, "1"),
    (r#"ip IN (CAST('10.0.0.1/32' AS inet), CAST('10.0.0.2/32' AS cidr))"#, "1,2"),
    (r#"r IN (CAST('[1,4]' AS int4range))"#, "1"),
    (r#"n IN (2::int, NULL::int)"#, "2"),
    (r#"k IN ('risk'::text, NULL::character varying(3))"#, "1,3"),
    (r#"k IN ('audit'::character varying)"#, "2"),
    (r#"(id, n) IN ((CAST('<A>' AS uuid), 1), ('<B>'::uuid, 3))"#, "1"),
    (r#"(id, tm) = (CAST('<A>' AS uuid), '10:00'::time)"#, "1"),
    (r#"(id, u) NOT IN ((CAST('<A>' AS uuid), CAST('<A>' AS uuid)))"#, "2,3"),
    (r#"COALESCE(u, id) = '<A>'"#, "1"),
    (r#"COALESCE(u, id) NOT IN (CAST('<A>' AS uuid), '<B>')"#, "3"),
    (r#"CAST('<A>' AS uuid) IN (id)"#, "1"),
];

/// Quantifiers over an array literal, the left side an expression or a column.
const ANY: &[(&str, &str)] = &[
    (r#"id::text = ANY('{<A>}'::text[])"#, "1"),
    (r#"CAST(id AS text) = ANY('{<A>,<B>}')"#, "1,2"),
    (r#"id::text = SOME('{<A>}')"#, "1"),
    (r#"u::text = ANY('{<A>,NULL}'::text[])"#, "1"),
    (r#"u::text <> ALL('{<A>}'::text[])"#, "3"),
    (r#"u::text <> ALL('{<A>,NULL}'::text[])"#, ""),
    (r#"NOT (u::text = ANY('{<A>}'::text[]))"#, "3"),
    (r#"NOT k = ANY('{risk}')"#, "2"),
    (r#"n < 3 AND NOT k <> ALL('{risk}')"#, "1"),
    (r#"id = ANY(ARRAY['<A>','<B>']::uuid[])"#, "1,2"),
    (r#"u::text = ANY('{}'::text[])"#, ""),
    (r#"u::text <> ALL('{}'::text[])"#, "1,2,3"),
    (r#"id = ANY('{}'::uuid[])"#, ""),
    (r#"u = ANY('{<A>,NULL}'::uuid[])"#, "1"),
    (r#"u <> ALL('{<A>,NULL}'::uuid[])"#, ""),
    (r#"k = ANY('{"NULL",audit}')"#, "2"),
    (r#"k <> ALL('{risk,NULL}')"#, ""),
    (r#"lower(k) = ANY('{risk}') AND n > 1"#, "3"),
    (r#"n + 1 = ANY('{2,3}'::int[])"#, "1,2"),
    (r#"n::bigint <> ALL('{2,3}')"#, "1"),
    (r#"n > ANY('{1,2}')"#, "2,3"),
    (r#"2 = ANY('{2,3}') AND n = 1"#, "1"),
    (r#"j->>'a' = ANY('{1,NULL}')"#, "1"),
    (r#"n::text = ANY('{1}') OR k = 'audit'"#, "1,2"),
];

/// A `timestamptz` literal with a zone and no time.
const ZONES: &[(&str, &str)] = &[
    (r#"ts = '2026-01-01+00'"#, "1"),
    (r#"ts = '2026-01-01+02'"#, ""),
    (r#"ts >= '2026-01-01+02' AND ts < '2026-01-02+00'"#, "1"),
    (r#"ts IN ('2026-01-01+00', '2026-01-02 +00')"#, "1,2"),
    (r#"ts = '2026-01-01 +05:30'::timestamptz + interval '5:30'"#, "1"),
];

/// An array column in an `IN` list.
const ARRAYS: &[(&str, &str)] = &[
    (r#"v IN ('{a,b}', '{c}')"#, "1,2"),
    (r#"v IN ('{a,b}')"#, "1"),
    (r#"v NOT IN ('{a,b}')"#, "2"),
    (r#"v IN ('{a,b}'::text[], NULL)"#, "1"),
    (r#"v NOT IN ('{a,b}'::text[], NULL)"#, ""),
    (r#"v IN (ARRAY['a','b'], ARRAY['x'])"#, "1"),
    (r#"NOT (v IN ('{c}'))"#, "1"),
    (r#"a IN ('{1, 02}', '{4}')"#, "1"),
    (r#"(v, n) IN (('{a,b}', 1), ('{c}', 1))"#, "1"),
];

async fn client(server: &TestServer) -> Client {
    let (client, conn) = tokio_postgres::connect(&server.url(), tokio_postgres::NoTls).await.expect("connect");
    tokio::spawn(conn);
    client
}

async fn run(c: &Client, sql: &str) {
    c.simple_query(sql).await.unwrap_or_else(|e| panic!("{sql}: {e} {:?}", e.as_db_error()));
}

/// The first column of every row, sorted, joined by commas.
async fn firsts(c: &Client, sql: &str) -> String {
    let mut rows: Vec<String> = c
        .simple_query(sql)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e} {:?}", e.as_db_error()))
        .into_iter()
        .filter_map(|m| match m {
            SimpleQueryMessage::Row(r) => Some(r.get(0).unwrap_or("-").to_string()),
            _ => None,
        })
        .collect();
    rows.sort();
    rows.join(",")
}

async fn refused(c: &Client, sql: &str) -> (String, String) {
    let e = c.simple_query(sql).await.expect_err(sql);
    let db = e.as_db_error().unwrap_or_else(|| panic!("{sql}: not a server error: {e}"));
    (db.code().code().to_string(), db.message().to_string())
}

fn with_ids(sql: &str) -> String {
    sql.replace("<A>", A).replace("<B>", B)
}

async fn setup(c: &Client) {
    run(
        c,
        "CREATE TABLE f (id uuid PRIMARY KEY, n int, k text, u uuid, tm time, tz timetz, iv interval, j jsonb, ip inet, \
         r int4range, ts timestamptz, v text[], a int[])",
    )
    .await;
    run(
        c,
        &with_ids(
            r#"INSERT INTO f VALUES
            ('<A>', 1, 'risk', '<A>', '10:00', '10:00+00', '1 day', '{"a":1}', '10.0.0.1', '[1,5)', '2026-01-01 00:00+00', '{a,b}', '{1,2}'),
            ('<B>', 2, 'audit', NULL, '11:00', '11:00+00', '2 days', '{"a":2}', '10.0.0.2', '[2,5)', '2026-01-02 00:00+00', '{c}', '{3}')"#,
        ),
    )
    .await;
    run(c, &format!("INSERT INTO f (id, n, k, u) VALUES ('{C}', 3, 'risk', '{C}')")).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn each_form_keeps_postgresqls_rows() {
    let server = TestServer::start().await.expect("server");
    let c = client(&server).await;
    setup(&c).await;
    let mut wrong = Vec::new();
    for (condition, want) in CASTS.iter().chain(ANY).chain(ZONES).chain(ARRAYS) {
        let condition = with_ids(condition);
        for sql in [
            format!("SELECT n FROM f WHERE {condition}"),
            format!("UPDATE f SET n = n WHERE {condition} RETURNING n"),
            format!("DELETE FROM f WHERE {condition} RETURNING n"),
        ] {
            run(&c, "BEGIN").await;
            let got = match c.simple_query(&sql).await {
                Ok(messages) => {
                    let mut rows: Vec<&str> = messages
                        .iter()
                        .filter_map(|m| match m {
                            SimpleQueryMessage::Row(r) => r.get(0),
                            _ => None,
                        })
                        .collect();
                    rows.sort_unstable();
                    rows.join(",")
                }
                Err(e) => e.as_db_error().map_or_else(|| e.to_string(), |e| e.message().to_string()),
            };
            run(&c, "ROLLBACK").await;
            if got != *want {
                wrong.push(format!("{sql}\n    got {got:?}, PostgreSQL {want:?}"));
            }
        }
    }
    assert!(wrong.is_empty(), "{} wrong:\n{}", wrong.len(), wrong.join("\n"));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_constant_that_is_no_value_of_the_column_is_refused() {
    let server = TestServer::start().await.expect("server");
    let c = client(&server).await;
    setup(&c).await;
    for (condition, code, message) in [
        ("id IN (CAST('bad' AS uuid))", "22P02", "invalid input syntax for type uuid: \"bad\""),
        ("k IN (CAST('<A>' AS uuid))", "42883", "operator does not exist: text = uuid"),
        ("n IN (CAST('<A>' AS uuid))", "42883", "operator does not exist: integer = uuid"),
        ("v IN ('abc')", "22P02", "malformed array literal: \"abc\""),
    ] {
        let sql = with_ids(&format!("SELECT n FROM f WHERE {condition}"));
        assert_eq!(refused(&c, &sql).await, (code.to_string(), message.to_string()), "{sql}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_join_reads_them_too() {
    let server = TestServer::start().await.expect("server");
    let c = client(&server).await;
    setup(&c).await;
    run(&c, "CREATE TABLE w (id uuid, m int)").await;
    run(&c, &format!("INSERT INTO w VALUES ('{A}', 7), (NULL, 8)")).await;
    for (sql, want) in [
        ("SELECT w.m FROM f JOIN w ON w.id = f.id WHERE f.id IN (CAST('<A>' AS uuid))", "7"),
        ("SELECT f.n FROM f LEFT JOIN w ON w.id = f.id WHERE w.id IN (CAST('<A>' AS uuid)) OR f.n = 2", "1,2"),
        ("SELECT f.n FROM f LEFT JOIN w ON w.id = f.id WHERE w.id::text = ANY('{<A>}'::text[]) OR f.n = 2", "1,2"),
        ("SELECT w.m FROM f JOIN w ON w.id = f.id WHERE f.v IN ('{a,b}')", "7"),
        ("SELECT f.n FROM f LEFT JOIN w ON w.id = f.id WHERE f.v IN ('{c}') OR w.m = 7", "1,2"),
    ] {
        let sql = with_ids(sql);
        assert_eq!(firsts(&c, &sql).await, want, "{sql}");
    }
}

/// The rows of an UPDATE or a DELETE under a policy or a row trigger are read
/// by a statement of the server's own, with the client's condition in it.
#[tokio::test(flavor = "multi_thread")]
async fn under_row_security_and_a_row_trigger() {
    let server = TestServer::start().await.expect("server");
    let c = client(&server).await;
    setup(&c).await;
    run(&c, "CREATE ROLE forms_x LOGIN").await;
    run(&c, "ALTER TABLE f ENABLE ROW LEVEL SECURITY").await;
    run(&c, "CREATE POLICY f_p ON f USING (k = 'risk') WITH CHECK (k = 'risk')").await;
    run(&c, "GRANT SELECT, UPDATE, DELETE ON f TO forms_x").await;
    let conditions = [
        ("id IN (CAST('<A>' AS uuid), CAST('<B>' AS uuid))", "1"),
        ("id::text = ANY('{<A>,<B>}'::text[])", "1"),
        ("CAST(id AS text) = ANY('{<A>,<B>}')", "1"),
        ("u::text <> ALL('{<A>}'::text[])", "3"),
        ("v IN ('{a,b}', '{c}')", "1"),
        ("ts IN ('2026-01-01+00')", "1"),
    ];
    let check = async |stage: &str, owner: bool| {
        for (condition, want) in conditions {
            // The owner sees every row, so also the one the policy hides.
            let want = if owner && want == "1" && !condition.starts_with("ts") { "1,2" } else { want };
            for sql in [
                format!("SELECT n FROM f WHERE {condition}"),
                format!("UPDATE f SET n = n WHERE {condition} RETURNING n"),
                format!("DELETE FROM f WHERE {condition} RETURNING n"),
            ] {
                let sql = with_ids(&sql);
                run(&c, "BEGIN").await;
                assert_eq!(firsts(&c, &sql).await, want, "{stage}: {sql}");
                run(&c, "ROLLBACK").await;
            }
        }
    };
    run(&c, "SET ROLE forms_x").await;
    check("restricted", false).await;
    let ids = vec![A.to_string(), B.to_string()];
    let rows = c.query("UPDATE f SET n = n WHERE id::text = ANY($1::text[]) RETURNING n", &[&ids]).await.expect("bound array");
    assert_eq!(rows.iter().map(|r| r.get::<_, i32>(0)).collect::<Vec<_>>(), [1]);
    run(&c, "RESET ROLE").await;
    run(&c, "ALTER TABLE f DISABLE ROW LEVEL SECURITY").await;

    run(&c, "CREATE FUNCTION f_t() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN IF TG_OP = 'DELETE' THEN RETURN OLD; END IF; RETURN NEW; END $$").await;
    run(&c, "CREATE TRIGGER f_t BEFORE UPDATE OR DELETE ON f FOR EACH ROW EXECUTE FUNCTION f_t()").await;
    check("row trigger", true).await;
}

/// A statement prepared once is read again for each execution's values: the
/// second and later ones may run from what the first left behind.
#[tokio::test(flavor = "multi_thread")]
async fn prepared_and_run_several_times() {
    let server = TestServer::start().await.expect("server");
    let c = client(&server).await;
    setup(&c).await;
    let in_cast = c.prepare("SELECT n FROM f WHERE id IN (CAST($1::text AS uuid)) ORDER BY n").await.expect("prepare");
    let any_text = c.prepare("SELECT n FROM f WHERE id::text = ANY($1::text[]) ORDER BY n").await.expect("prepare");
    let numbers = |rows: Vec<tokio_postgres::Row>| rows.iter().map(|r| r.get::<_, i32>(0)).collect::<Vec<_>>();
    for _ in 0..3 {
        for (id, n) in [(A, 1), (B, 2), (C, 3)] {
            assert_eq!(numbers(c.query(&in_cast, &[&id]).await.expect("IN")), [n], "{id}");
            assert_eq!(numbers(c.query(&any_text, &[&vec![id]]).await.expect("ANY")), [n], "{id}");
        }
        assert_eq!(numbers(c.query(&any_text, &[&vec![B, A]]).await.expect("two")), [1, 2]);
        assert_eq!(numbers(c.query(&any_text, &[&Vec::<&str>::new()]).await.expect("none")), [0i32; 0]);
        assert_eq!(numbers(c.query(&any_text, &[&vec![Some(A), None]]).await.expect("with a NULL")), [1]);
    }
    run(&c, "PREPARE p(uuid, uuid) AS SELECT n FROM f WHERE id IN ($1::uuid, CAST($2 AS uuid)) ORDER BY n").await;
    for _ in 0..3 {
        assert_eq!(firsts(&c, &format!("EXECUTE p('{A}', '{B}')")).await, "1,2");
        assert_eq!(firsts(&c, &format!("EXECUTE p('{C}', NULL)")).await, "3");
        assert_eq!(firsts(&c, &format!("EXECUTE p('{B}', '{B}')")).await, "2");
    }
}
