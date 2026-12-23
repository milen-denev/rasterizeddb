//! Conditions, casts and constants: what a value is compared with decides
//! how it is read, wherever the condition stands. Every answer is
//! PostgreSQL 18's; a row's values are joined by `|`, the rows by ` / `.

use super::correlated_subquery_tests::pg_named;
use super::feature_round_tests::{Rows, db, ok, q};
use super::owner_tests::session;
use super::untyped_param_tests::{bound, kinds};

/// The tables of [`answers`]; `{u}` is the storage they are made with.
const TABLES: &[&str] = &[
    "CREATE TYPE mood AS ENUM ('sad', 'ok', 'happy')",
    "CREATE TABLE a (id int, ip inet){u}",
    "INSERT INTO a VALUES (1, '10.0.0.1'), (2, '::1')",
    "CREATE TABLE z (id int, t text, b boolean, i int, i8 bigint, n numeric(10,2)){u}",
    "INSERT INTO z VALUES (1, 'a(', true, 1, -7, 1), (2, 'b', false, 2, 5, 2), (3, NULL, NULL, NULL, NULL, NULL)",
    "CREATE TABLE v (id int, a int[], r int4range, f bit(4), j jsonb, w text[]){u}",
    "INSERT INTO v VALUES (1, '{1,2}', '[1,3)', '1010', '{\"k\": [3, null], \"n\": 5}', '{x,y}'), (2, '{3}', '[1,9)', '0001', '{}', '{z}'), (3, NULL, NULL, NULL, NULL, NULL)",
    "CREATE TABLE m (id int, e mood){u}",
    "INSERT INTO m VALUES (1, 'sad'), (2, 'ok'), (3, 'happy')",
    "CREATE TABLE d (id int, ts timestamp, d date){u}",
    "INSERT INTO d VALUES (1, '2024-02-15 10:15', '2024-01-01'), (2, NULL, NULL)",
    "CREATE TABLE q (id int, tz timestamptz, iv interval, tm time, bt bit(4)){u}",
    "INSERT INTO q VALUES (1, now(), '1 day', '00:00', '1010'), (2, now() - interval '3 days', '1 day', '01:00', '0110')",
    "CREATE TABLE u (id int, tz timestamptz){u}",
    "INSERT INTO u VALUES (1, '2024-01-01 00:00+00')",
    "CREATE TABLE nn (n numeric){u}",
    "INSERT INTO nn VALUES (5), (1.0000000001), (8)",
];

fn joined(rows: &Rows) -> String {
    let row = |r: &Vec<Option<String>>| r.iter().map(|v| v.as_deref().unwrap_or("NULL")).collect::<Vec<_>>().join("|");
    rows.iter().map(row).collect::<Vec<_>>().join(" / ")
}

/// Every statement on ordinary and columnar tables, over the simple and the
/// extended protocol. All that differ are reported, not the first alone.
async fn answers(cases: &[(&str, &str)]) {
    let mut wrong = Vec::new();
    for using in kinds() {
        let db = db().await;
        let mut s = session(&db);
        for sql in TABLES {
            ok(&db, &mut s, &sql.replace("{u}", using)).await;
        }
        for (sql, expected) in cases {
            let simple = q(&db, &mut s, sql).await;
            let extended = bound(&db, &mut s, sql, &[]).await;
            for (how, got) in [("simple", simple), ("extended", extended)] {
                let got = got.map_or_else(|e| format!("error: {e}"), |rows| joined(&rows));
                if got != *expected {
                    wrong.push(format!("[{how}{using}] {sql}\n  expected {expected}\n  got      {got}"));
                }
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_text_function_takes_an_inet_as_written() {
    answers(&[
        ("SELECT concat(ip, '-', id) FROM a ORDER BY id", "10.0.0.1-1 / ::1-2"),
        ("SELECT id FROM a WHERE concat(ip, '') = '10.0.0.1'", "1"),
    ])
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_bracket_inside_a_string_is_text() {
    answers(&[
        ("SELECT bool_or(t = 'a(') FROM z", "t"),
        ("SELECT b, bool_and(t LIKE '%(%') FROM z WHERE id < 3 GROUP BY b ORDER BY b", "f|f / t|t"),
        ("SELECT sum(CASE WHEN t = 'a(' THEN 1 ELSE 0 END) FROM z", "1"),
        ("SELECT b FROM z WHERE id < 3 GROUP BY b HAVING bool_or(t <> 'x IN (1') ORDER BY b", "f / t"),
    ])
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_constant_in_a_list_takes_the_columns_type() {
    answers(&[
        ("SELECT count(*) FROM z WHERE 'yes' IN (b, true)", "3"),
        ("SELECT count(*) FROM z WHERE '1' IN (n, 1.0)", "3"),
    ])
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_list_inside_a_case_or_a_call() {
    answers(&[
        ("SELECT id FROM z WHERE CASE WHEN b THEN i IN (1 + 1, 1) ELSE false END", "1"),
        ("SELECT id FROM z WHERE CASE WHEN b THEN i IN (10, 7) ELSE false END", ""),
        ("SELECT id FROM z WHERE coalesce(i IN (1 + 1, 5), false)", "2"),
        ("SELECT id, (a = ARRAY[1,2]) IS NULL FROM v ORDER BY id", "1|f / 2|f / 3|t"),
        ("SELECT id, CASE WHEN (a = ARRAY[1,2]) IS NULL THEN 'none' ELSE 'some' END FROM v ORDER BY id", "1|some / 2|some / 3|none"),
    ])
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_range_cast_before_the_column() {
    answers(&[
        ("SELECT id FROM v WHERE CAST('[1,5)' AS int4range) @> r", "1"),
        ("SELECT id FROM v WHERE CAST('[1,5)' AS int4range) && r ORDER BY id", "1 / 2"),
        ("SELECT id FROM v WHERE r <@ CAST('[1,5)' AS int4range)", "1"),
    ])
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_literal_before_a_scalar_subquery() {
    answers(&[
        ("SELECT id FROM v WHERE f | B'0001' = (SELECT B'1011')", "1"),
        ("SELECT id FROM v WHERE f & B'0001' = (SELECT '0001'::bit(4))", "2"),
        ("SELECT id FROM z WHERE coalesce(b, 'true'::boolean) = (SELECT true) ORDER BY id", "1 / 3"),
        ("SELECT count(*) FROM z WHERE least(b, 'false'::boolean) = (SELECT '0'::boolean)", "3"),
    ])
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_enum_in_any_all_and_a_row_goes_by_its_order() {
    answers(&[
        ("SELECT id FROM m WHERE e < ANY (ARRAY['happy']::mood[]) ORDER BY id", "1 / 2"),
        ("SELECT id FROM m WHERE e < ANY ('{happy}') ORDER BY id", "1 / 2"),
        ("SELECT id FROM m WHERE e >= ALL ('{ok}') ORDER BY id", "2 / 3"),
        ("SELECT id FROM m WHERE (e, id) >= ('happy'::mood, 1) ORDER BY id", "3"),
        ("SELECT id FROM m WHERE (e, id) < ('happy', 20) ORDER BY id", "1 / 2 / 3"),
    ])
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_date_beside_a_timestamp() {
    answers(&[
        ("SELECT id FROM d WHERE ts = '2024-02-15 10:15'::date", ""),
        ("SELECT id FROM d WHERE ts >= '2024-02-15 10:16'::date", "1"),
        ("SELECT id FROM d WHERE ts >= date '2024-02-15 10:16'", "1"),
        ("SELECT count(*) FROM d WHERE ts::date = timestamp '2024-02-15 10:15'", "0"),
        ("SELECT count(*) FROM d WHERE ts::date >= timestamp '2024-02-15 10:15'", "0"),
        ("SELECT count(*) FROM d WHERE d IN ('2024-01-01 10:00'::timestamp, '2024-03-31'::date)", "0"),
        ("SELECT id FROM d WHERE NOT (d = '2024-01-01 10:00'::timestamp)", "1"),
        ("SELECT max(ts) FROM d GROUP BY id HAVING max(ts) >= '2024-02-15 10:16'::date", "2024-02-15 10:15:00"),
    ])
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn now_beside_an_interval_column() {
    answers(&[
        ("SELECT id FROM q WHERE tz > now() - iv", "1"),
        ("SELECT id FROM q WHERE tz + iv > now()", "1"),
        ("SELECT id FROM q WHERE now() < tz + iv", "1"),
        ("SELECT id FROM q WHERE now() - tz > iv", "2"),
        ("SELECT id FROM q WHERE tz < now() - iv", "2"),
    ])
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_integer_less_a_quoted_number() {
    answers(&[
        ("SELECT count(*) FROM z WHERE i - '2' = 0", "1"),
        ("SELECT count(*) FROM z WHERE i8 - '0' <= -5", "1"),
        ("SELECT id FROM z WHERE 0 = i - '1'", "1"),
    ])
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_wide_number_in_a_range() {
    answers(&[
        ("SELECT count(*) FROM nn WHERE n <@ numrange(2, 8)", "1"),
        ("SELECT n <@ numrange(2, 8) FROM nn ORDER BY n", "f / t / f"),
        ("SELECT count(*) FROM nn WHERE numrange(1, 5, '[]') @> n", "2"),
    ])
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_subscript_and_a_path_in_a_condition() {
    answers(&[
        ("SELECT j['k'] FROM v WHERE id = 1", "[3, null]"),
        ("SELECT j['k'] ->> 0 FROM v WHERE id = 1", "3"),
        ("SELECT id FROM v WHERE j['k'] ->> 0 = '3'", "1"),
        ("SELECT id FROM v WHERE j['k'][0] = '3'", "1"),
        ("SELECT id FROM v WHERE j['k'][0] IN ('3', '4')", "1"),
        ("SELECT id FROM v WHERE j['k'][0] BETWEEN '2' AND '4'", "1"),
        ("SELECT id FROM v WHERE coalesce(j, j) = '{}'", "2"),
        ("SELECT id FROM v WHERE coalesce(j, j) NOT IN ('{}')", "1"),
        ("SELECT id FROM v WHERE coalesce(j, j) IS NULL", "3"),
        ("SELECT id FROM v WHERE (w)[2] = 'y'", "1"),
        ("SELECT id FROM v WHERE (j -> 'n')::int > 2", "1"),
    ])
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_array_of_a_typed_value_and_a_constant() {
    answers(&[
        ("SELECT ARRAY[tm, '10:15'] FROM q ORDER BY id", "{00:00:00,10:15:00} / {01:00:00,10:15:00}"),
        ("SELECT ARRAY[bt, '0000'] FROM q ORDER BY id", "{1010,0000} / {0110,0000}"),
        ("SELECT ARRAY[tz, '2024-01-01'::timestamptz] FROM u", "{\"2024-01-01 00:00:00+00\",\"2024-01-01 00:00:00+00\"}"),
        ("SELECT ARRAY[ts, '2024-01-01'] FROM d WHERE id = 1", "{\"2024-02-15 10:15:00\",\"2024-01-01 00:00:00\"}"),
        ("SELECT ARRAY[id, 7], pg_typeof(ARRAY[id, 7]) FROM z ORDER BY id", "{1,7}|integer[] / {2,7}|integer[] / {3,7}|integer[]"),
    ])
    .await;
}

/// `~` before an operand is no match: the value stays an integer.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_bitwise_not_is_a_value() {
    answers(&[
        ("SELECT CASE WHEN id = 1 THEN 6 & ~4 END FROM a ORDER BY id", "2 / NULL"),
        ("SELECT (6 & ~4), (id | ~ 1) FROM a ORDER BY id", "2|-1 / 2|-2"),
    ])
    .await;
}

/// `json` has no subscripts; `jsonb` has.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_json_value_has_no_subscript() {
    let db = db().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE js (j json)").await;
    ok(&db, &mut s, "INSERT INTO js VALUES ('{\"k\":1}')").await;
    let refused = q(&db, &mut s, "SELECT 1 FROM js WHERE j['k'] = '1'").await.expect_err("json has no subscripts");
    assert!(refused.contains("cannot subscript type json"), "{refused}");
}

/// A bound value with no type is read as the array's elements, or as the
/// column beside the operator.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_untyped_parameter_beside_a_bit_string() {
    let partitioned = [" PARTITION BY RANGE (id)"];
    for using in kinds().iter().chain(&partitioned) {
        let db = db().await;
        let mut s = session(&db);
        ok(&db, &mut s, &format!("CREATE TABLE bt (id int, f bit(4), t text, b boolean, d date, n int){using}")).await;
        if *using == partitioned[0] {
            ok(&db, &mut s, "CREATE TABLE bt_1 PARTITION OF bt FOR VALUES FROM (0) TO (10)").await;
            ok(&db, &mut s, "CREATE TABLE bt_2 PARTITION OF bt FOR VALUES FROM (10) TO (20)").await;
        }
        ok(&db, &mut s, "INSERT INTO bt VALUES (1, '1010', 'x', false, '2024-01-01', 4)").await;
        for (sql, values, expected) in [
            ("SELECT ARRAY[f, $1] FROM bt", &["0000"][..], "{1010,0000}"),
            ("SELECT ARRAY[$1, bt.f, $2] FROM bt", &["0000", "0001"], "{0000,1010,0001}"),
            ("SELECT ARRAY[f & f, $1] FROM bt", &["0010"], "{1010,0010}"),
            ("SELECT f & $1 FROM bt", &["0110"], "0010"),
            ("SELECT (f & $1)::text, ARRAY[$1 | f] FROM bt", &["0011"], "0010|{1011}"),
            ("SELECT f # $1 FROM bt", &["0010"], "1000"),
            ("SELECT f || $1 FROM bt", &["0010"], "10100010"),
            ("SELECT id FROM bt WHERE (f & $1) = B'0010'", &["0010"], "1"),
            ("SELECT ARRAY[t, $1], ARRAY[lower(t), $1], ARRAY[$1] FROM bt", &["007"], "{x,007}|{x,007}|{007}"),
            ("SELECT ARRAY['a', $1], ARRAY[NULL, $1] FROM bt", &["007"], "{a,007}|{NULL,007}"),
            ("SELECT ARRAY[ARRAY[t], ARRAY[$1]] FROM bt", &["007"], "{{x},{007}}"),
            ("SELECT ARRAY[$1, $2]::text[], ARRAY[$1]::bit(4)[], ARRAY[$1, $2]::int[] FROM bt", &["0010", "07"], "{0010,07}|{0010}|{10,7}"),
            ("SELECT id FROM bt WHERE t <> ALL (ARRAY[$1, $2])", &["007", "2"], "1"),
            ("SELECT ARRAY[b, $1], ARRAY[d, $2], ARRAY[n, $3] FROM bt", &["1", "20240102", "007"], "{f,t}|{2024-01-01,2024-01-02}|{4,7}"),
        ] {
            let rows = bound(&db, &mut s, sql, values).await.unwrap_or_else(|e| panic!("{using}: {sql}: {e}"));
            assert_eq!(joined(&rows), expected, "{using}: {sql}");
        }
    }
}

/// `UPDATE … FROM` computes with the source's columns under their own types.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_update_computes_with_the_sources_dates() {
    let db = db().await;
    let mut s = session(&db);
    for sql in [
        "CREATE TABLE s5 (id int, d date, ts timestamp)",
        "CREATE TABLE u5 (id int PRIMARY KEY, d date, ts timestamp)",
        "INSERT INTO s5 VALUES (1, '2024-01-01', '2024-01-01')",
        "INSERT INTO u5 VALUES (1, '2023-01-01', '2023-01-01')",
        "UPDATE u5 SET d = s.d + 1, ts = s.d + interval '1 day' FROM s5 s WHERE s.id = u5.id",
    ] {
        ok(&db, &mut s, sql).await;
    }
    assert_eq!(joined(&ok(&db, &mut s, "SELECT d, ts FROM u5").await), "2024-01-02|2024-01-02 00:00:00");
}

/// A generated column and a CHECK compute with the row's values under the
/// columns' types, on INSERT and on UPDATE.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_generated_column_computes_with_typed_values() {
    let db = db().await;
    let mut s = session(&db);
    ok(
        &db,
        &mut s,
        "CREATE TABLE g (id int, ip inet CHECK (ip << '10.0.0.0/8'), d date, \
         nx inet GENERATED ALWAYS AS (ip + 1) STORED, nd date GENERATED ALWAYS AS (d + 1) STORED)",
    )
    .await;
    ok(&db, &mut s, "INSERT INTO g (id, ip, d) VALUES (1, '10.0.0.1', '2024-01-01')").await;
    assert_eq!(joined(&ok(&db, &mut s, "SELECT ip, nx, nd FROM g").await), "10.0.0.1|10.0.0.2|2024-01-02");
    let refused = q(&db, &mut s, "INSERT INTO g (id, ip) VALUES (2, '11.0.0.1')").await.expect_err("outside the network");
    assert!(refused.contains("23514"), "{refused}");
    ok(&db, &mut s, "UPDATE g SET ip = '10.0.0.9', d = '2024-02-28'").await;
    assert_eq!(joined(&ok(&db, &mut s, "SELECT ip, nx, nd FROM g").await), "10.0.0.9|10.0.0.10|2024-02-29");
}

/// The names a client is sent: a name after an expression without `AS`, and
/// a scalar subquery's own column.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_items_name_reaches_the_client() {
    for using in kinds() {
        let db = db().await;
        let mut s = session(&db);
        ok(&db, &mut s, &format!("CREATE TABLE bp (k int, a int[], d date){using}")).await;
        ok(&db, &mut s, "INSERT INTO bp VALUES (1, '{4,5}', '2024-01-01')").await;
        ok(&db, &mut s, "CREATE TABLE c3 AS SELECT (SELECT a FROM bp), (SELECT max(d) FROM bp)").await;
        for (sql, names, expected) in [
            ("SELECT * FROM c3", "a,max", "{4,5}|2024-01-01"),
            ("SELECT 'x' || k v FROM bp", "v", "x1"),
            ("SELECT k = 1 v FROM bp", "v", "t"),
            ("SELECT b.k + c.k v FROM bp b JOIN bp c ON b.k = c.k", "v", "2"),
            ("SELECT g + 1 v FROM generate_series(1, 2) g", "v", "2 / 3"),
            ("SELECT k, (SELECT max(d) FROM bp) q FROM bp", "k,q", "1|2024-01-01"),
            ("SELECT (SELECT a FROM bp) UNION ALL SELECT (SELECT a FROM bp)", "a", "{4,5} / {4,5}"),
            // The first branch's names are what the `ORDER BY` reads.
            ("SELECT (SELECT max(k) FROM bp) FROM bp UNION ALL SELECT 3 ORDER BY max DESC", "max", "3 / 1"),
            ("SELECT k, (SELECT max(k) FROM bp) AS kk FROM bp UNION ALL SELECT 3, 0 ORDER BY kk", "k,kk", "3|0 / 1|1"),
            ("SELECT * FROM bp UNION ALL SELECT 0, a, d FROM bp ORDER BY k", "k,a,d", "0|{4,5}|2024-01-01 / 1|{4,5}|2024-01-01"),
        ] {
            let (got, rows) = pg_named(&db, &mut s, sql).await;
            assert_eq!((got.join(",").as_str(), joined(&rows).as_str()), (names, expected), "{using}: {sql}");
        }
        // A table made from a query has the names, whatever the values are.
        for (query, names, expected) in [
            ("SELECT (SELECT k FROM bp), (SELECT d FROM bp), (SELECT count(*) z FROM bp)", "k,d,z", "1|2024-01-01|1"),
            ("SELECT k, (SELECT max(d) FROM bp), ((SELECT a FROM bp)) FROM bp", "k,max,a", "1|2024-01-01|{4,5}"),
            ("SELECT DISTINCT (SELECT a FROM bp) FROM bp", "a", "{4,5}"),
            ("(SELECT (SELECT a FROM bp))", "a", "{4,5}"),
            ("SELECT (SELECT a FROM bp) UNION ALL SELECT (SELECT a FROM bp)", "a", "{4,5} / {4,5}"),
            ("SELECT (SELECT d + 1 FROM bp), (SELECT k FROM bp)::int8", "?column?,k", "2024-01-02|1"),
        ] {
            ok(&db, &mut s, &format!("CREATE TABLE c4 AS {query}")).await;
            let (got, rows) = pg_named(&db, &mut s, "SELECT * FROM c4").await;
            assert_eq!((got.join(",").as_str(), joined(&rows).as_str()), (names, expected), "{using}: {query}");
            ok(&db, &mut s, "DROP TABLE c4").await;
        }
        for query in ["SELECT (SELECT a FROM bp), (SELECT a FROM bp)", "SELECT k, (SELECT k FROM bp) FROM bp"] {
            let refused = q(&db, &mut s, &format!("CREATE TABLE c4 AS {query}")).await.expect_err(query);
            assert!(refused.contains("specified more than once"), "{using}: {query}: {refused}");
        }
    }
}

/// A scalar subquery over a `timestamptz` keeps the zone.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_scalar_subquery_keeps_the_time_zone() {
    for using in kinds() {
        let db = db().await;
        let mut s = session(&db);
        ok(&db, &mut s, &format!("CREATE TABLE a8 (id int, tz timestamptz){using}")).await;
        ok(&db, &mut s, "INSERT INTO a8 VALUES (1, '2024-01-01 00:00+00')").await;
        let (names, rows) = pg_named(&db, &mut s, "SELECT id, (SELECT max(tz) FROM a8) q FROM a8").await;
        assert_eq!((names.join(","), joined(&rows)), ("id,q".into(), "1|2024-01-01 00:00:00+00".into()), "{using}");
    }
}

/// `coalesce(y.r, 3)` in the `ON` of a later join is 3 where no `y` matched.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_join_operand_over_the_optional_side_has_its_value_for_no_row() {
    for using in kinds() {
        let db = db().await;
        let mut s = session(&db);
        for sql in ["CREATE TABLE jx (id int, g int)", "CREATE TABLE jy (id int, r int)", "CREATE TABLE jl (id int, t text)"] {
            ok(&db, &mut s, &format!("{sql}{using}")).await;
        }
        ok(&db, &mut s, "INSERT INTO jx VALUES (1, 1), (2, 2), (3, 9)").await;
        ok(&db, &mut s, "INSERT INTO jy VALUES (1, 1), (2, NULL)").await;
        ok(&db, &mut s, "INSERT INTO jl VALUES (1, 'a'), (3, 'c'), (4, NULL)").await;
        for (join, operand, expected) in [
            ("LEFT JOIN", "coalesce(y.r, 3)", "1|a / 2|c / 3|c"),
            ("JOIN", "coalesce(y.r, 3)", "1|a / 2|c / 3|c"),
            ("JOIN", "CASE WHEN y.id IS NULL THEN 4 ELSE y.id END", "1|a / 3|NULL"),
            ("JOIN", "y.r + 2", "1|c"),
        ] {
            let sql = format!("SELECT x.id, l.t FROM jx x LEFT JOIN jy y ON x.g = y.id {join} jl l ON l.id = {operand} ORDER BY 1");
            assert_eq!(joined(&ok(&db, &mut s, &sql).await), expected, "{using}: {sql}");
        }
    }
}
