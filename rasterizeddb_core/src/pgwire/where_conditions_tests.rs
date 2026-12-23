//! Conditions whose operands are computed, constant or turned round, driven as
//! a client drives them. Every expected answer is PostgreSQL 18's.

use super::feature_round_tests::{column, db, ok, q};
use super::owner_tests::{Session, session};
use super::untyped_param_tests::kinds;
use super::*;

const O: &str = "k int, l bigint, n numeric, ts timestamp, d date, t text, iv interval, b bit(4), vb bit varying, ia int[], na numeric[], ta text[], j jsonb, js json, bo boolean, ch char(5), r real, tm time";
const RG: &str = "id int, r int4range, tr tsrange, tz tstzrange, nr numrange, dr daterange, br int8range, k int";

const O_ROWS: &str = r#"(1, 9007199254740992, 1.5, '2024-02-01 10:00', '2024-02-01', 'a', '1 day', '1010', '101', '{1,2}', '{1.0}', '{a,b}', '{"a":1}', '{"a":1}', true, 'ab', 2.2, '10:00'), (2, 9007199254740993, 2.5, '2024-03-01 10:00', '2024-03-01', '10', '2 days', '0101', '1', '{1}', '{1}', '{c}', '{}', '[]', false, 'cd', 3.5, '11:00'), (3, 7, 10, NULL, NULL, '9', NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL)"#;
const RG_ROWS: &str = "(1, '[1,5)', '[2024-01-01,2024-02-01)', '[2026-01-01 00:00+00,2026-02-01 00:00+00)', '[1.5,3)', '[2024-01-01,2024-02-01)', '[1,5)', 3), (2, '[5,9)', '[2024-03-01,2024-04-01)', '[2024-01-01 00:00+00,2024-02-01 00:00+00)', '[3,4)', '[2024-03-01,2024-04-01)', '[5,9)', 3),(3,NULL,NULL,NULL,NULL,NULL,NULL,NULL)";

/// The tables the cases read, each of the kind `using`; one that is
/// partitioned is by its first column.
async fn tables(db: &Arc<Database>, s: &mut Session, using: &str) {
    for name in ["o", "rg", "e0"] {
        ok(db, s, &format!("DROP TABLE IF EXISTS {name}")).await;
    }
    let partitioned = using.contains("PARTITION");
    for (name, key, columns, rows) in [("o", "k", O, O_ROWS), ("rg", "id", RG, RG_ROWS)] {
        let kind = using.replace("KEY", key);
        ok(db, s, &format!("CREATE TABLE {name} ({columns}){kind}")).await;
        if partitioned {
            ok(db, s, &format!("CREATE TABLE {name}_1 PARTITION OF {name} FOR VALUES FROM (0) TO (2)")).await;
            ok(db, s, &format!("CREATE TABLE {name}_2 PARTITION OF {name} FOR VALUES FROM (2) TO (10)")).await;
        }
        ok(db, s, &format!("INSERT INTO {name} VALUES {rows}")).await;
    }
    ok(db, s, "CREATE TABLE e0 (a int)").await;
}

async fn all(cases: &[(&str, Result<&str, &str>)]) {
    let db = db().await;
    let mut s = session(&db);
    let mut wrong = Vec::new();
    for using in kinds().iter().copied().chain([" PARTITION BY RANGE (KEY)"]) {
        tables(&db, &mut s, using).await;
        for (sql, expected) in cases {
            let got = match q(&db, &mut s, sql).await {
                Ok(rows) => {
                    let cell = |c: &Option<String>| c.clone().unwrap_or_else(|| "NULL".to_string());
                    Ok(rows.iter().map(|r| r.iter().map(cell).collect::<Vec<_>>().join("|")).collect::<Vec<_>>().join(" / "))
                }
                Err(e) => Err(e.split('\0').find_map(|f| f.strip_prefix('C')).unwrap_or(&e).to_string()),
            };
            if got.as_deref().map_err(String::as_str) != *expected {
                wrong.push(format!("[{using}] {sql}: {got:?}, not {expected:?}"));
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// An item of an `IN` list that is arithmetic is one value.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_list_of_arithmetic_is_read_by_item() {
    all(&[
        (r#"SELECT k FROM o WHERE k IN (5.5, 1 + 1) ORDER BY k"#, Ok(r#"2"#)),
        (r#"SELECT k FROM o WHERE k IN (0.5 + 0.5, 7) ORDER BY k"#, Ok(r#"1"#)),
        (r#"SELECT k FROM o WHERE k NOT IN (5.5, 1 + 1) ORDER BY k"#, Ok(r#"1 / 3"#)),
        (r#"SELECT k FROM o WHERE k IN (-1, 4 - 2) ORDER BY k"#, Ok(r#"2"#)),
        (r#"SELECT k FROM o WHERE n IN (0.5 + 1, 7) ORDER BY k"#, Ok(r#"1"#)),
        (r#"SELECT k FROM o WHERE r IN (3 + 0.5, 7) ORDER BY k"#, Ok(r#"2"#)),
        (r#"SELECT k FROM o WHERE CASE WHEN k IN (5.5, 1 + 1) THEN true ELSE false END"#, Ok(r#"2"#)),
        (r#"SELECT k FROM o GROUP BY k HAVING k IN (5.5, 1 + 1)"#, Ok(r#"2"#)),
        (r#"SELECT 'x' WHERE 1 IN (5.5, 0 + 1)"#, Ok(r#"x"#)),
    ])
    .await;
}

/// An untyped constant takes the type of what it meets.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_quoted_constant_takes_the_computed_type() {
    all(&[
        (r#"SELECT k FROM o WHERE k + 0 = '0x2'"#, Ok(r#"2"#)),
        (r#"SELECT k FROM o WHERE k - '1' = 1"#, Ok(r#"2"#)),
        (r#"SELECT k FROM o WHERE ts - '2024-01-01' > '40 days'"#, Ok(r#"2"#)),
        (r#"SELECT k FROM o WHERE j - 'a' = '{}' ORDER BY k"#, Ok(r#"1 / 2"#)),
        (r#"SELECT k FROM o WHERE tm + '1 hour' = '11:00'"#, Ok(r#"1"#)),
        (r#"SELECT k FROM o WHERE ia IS DISTINCT FROM ARRAY[1] ORDER BY k"#, Ok(r#"1 / 3"#)),
        (r#"SELECT k FROM o WHERE t ~ ta[1]"#, Ok(r#"1"#)),
        (r#"SELECT k FROM o WHERE k BETWEEN 1 AND 'Infinity'::float8 ORDER BY k"#, Ok(r#"1 / 2 / 3"#)),
        (r#"SELECT k FROM o WHERE '{1}'::int[] <@ ia ORDER BY k"#, Ok(r#"1 / 2"#)),
        (r#"SELECT k FROM o WHERE '{1}' <@ ia ORDER BY k"#, Ok(r#"1 / 2"#)),
        (r#"SELECT k FROM o WHERE '{1}' <@ CAST(ia AS int[]) ORDER BY k"#, Ok(r#"1 / 2"#)),
        (r#"SELECT k FROM o WHERE '{"a":1}' <@ j ORDER BY k"#, Ok(r#"1"#)),
        (r#"SELECT k FROM o WHERE (k = 1) = bo ORDER BY k"#, Ok(r#"1 / 2"#)),
        (r#"SELECT k FROM o WHERE bo = (k = 1 OR (k = 2))"#, Ok(r#"1"#)),
        (r#"SELECT k FROM o WHERE ((k = 1)) = bo ORDER BY k"#, Ok(r#"1 / 2"#)),
        (r#"SELECT k FROM o WHERE (k > 1) = 'true' ORDER BY k"#, Ok(r#"2 / 3"#)),
        (r#"SELECT k FROM o WHERE (k > 1) = true ORDER BY k"#, Ok(r#"2 / 3"#)),
        (r#"SELECT k FROM o WHERE false = (k > 1)"#, Ok(r#"1"#)),
    ])
    .await;
}

/// A condition that is a constant, at the top, in a join and in a counted
/// derived table.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_constant_condition_is_read_everywhere() {
    all(&[
        (r#"SELECT count(*) FROM (SELECT k FROM o WHERE false) q"#, Ok(r#"0"#)),
        (r#"SELECT count(*) FROM (SELECT k FROM o WHERE NULL) q"#, Ok(r#"0"#)),
        (r#"SELECT count(*) FROM (SELECT k FROM o WHERE true) q"#, Ok(r#"3"#)),
        (r#"SELECT count(*) FROM (SELECT k FROM o WHERE NULL::boolean) q"#, Ok(r#"0"#)),
        (r#"SELECT count(*) FROM (SELECT a.k FROM o a JOIN o b ON a.k = b.k WHERE false) q"#, Ok(r#"0"#)),
        (r#"SELECT count(*) FROM (SELECT a.k FROM o a JOIN o b ON a.k = b.k WHERE true) q"#, Ok(r#"3"#)),
        (r#"SELECT a.k FROM o a JOIN o b ON a.k = b.k WHERE NULL::boolean"#, Ok(r#""#)),
        (r#"SELECT k FROM o WHERE NOT NULL::boolean"#, Ok(r#""#)),
        (r#"SELECT k FROM o WHERE 'true' ORDER BY k"#, Ok(r#"1 / 2 / 3"#)),
        (r#"SELECT k FROM o WHERE k = 1 AND CAST(NULL AS bool)"#, Ok(r#""#)),
        (r#"SELECT count(*) FROM o HAVING 1 = 0"#, Ok(r#""#)),
        (r#"SELECT max(k) FROM o HAVING true"#, Ok(r#"3"#)),
        (r#"SELECT k FROM o GROUP BY k HAVING k > 1 AND true ORDER BY k"#, Ok(r#"2 / 3"#)),
        (r#"SELECT a.k FROM o a JOIN o b ON a.k = b.k GROUP BY a.k HAVING 1 = 1 ORDER BY 1"#, Ok(r#"1 / 2 / 3"#)),
    ])
    .await;
}

/// `EXISTS` beside a comparison, a cast or arithmetic is its boolean.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn exists_is_a_value() {
    all(&[
        (r#"SELECT k FROM o WHERE bo = EXISTS (SELECT 1 FROM e0)"#, Ok(r#"2"#)),
        (r#"SELECT k FROM o WHERE EXISTS (SELECT 1 FROM rg) = bo"#, Ok(r#"1"#)),
        (r#"SELECT k FROM o WHERE bo = EXISTS (SELECT 1 FROM rg WHERE rg.id = o.k)"#, Ok(r#"1"#)),
        (r#"SELECT k FROM o WHERE (NOT EXISTS (SELECT 1 FROM rg WHERE rg.id = o.k)) = bo"#, Ok(r#"2"#)),
        (r#"SELECT k FROM o WHERE NOT EXISTS (SELECT 1 FROM e0) IS DISTINCT FROM bo"#, Ok(r#"2"#)),
        (r#"SELECT k FROM o WHERE NOT EXISTS (SELECT 1 FROM rg WHERE rg.id = o.k) < bo ORDER BY k"#, Ok(r#"1 / 2"#)),
        (r#"SELECT k FROM o WHERE (EXISTS (SELECT 1 FROM rg WHERE rg.k = o.k))::int = 1"#, Ok(r#"3"#)),
        (r#"SELECT k FROM o WHERE (NOT EXISTS (SELECT 1 FROM e0))::int + k = 2"#, Ok(r#"1"#)),
        (r#"SELECT k FROM o WHERE CAST(EXISTS (SELECT 1 FROM rg WHERE rg.id = o.k) AS int) = 1 ORDER BY k"#, Ok(r#"1 / 2 / 3"#)),
    ])
    .await;
}

/// A scalar subquery inside `extract`, and counts that are expressions.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn page_counts_and_extract_take_expressions() {
    all(&[
        (r#"SELECT extract(year FROM (SELECT max(ts) FROM o))"#, Ok(r#"2024"#)),
        (r#"SELECT k FROM o ORDER BY k LIMIT 1 + 1"#, Ok(r#"1 / 2"#)),
        (r#"SELECT k FROM o ORDER BY k LIMIT array_length((SELECT ia FROM o WHERE k = 1), 1)"#, Ok(r#"1 / 2"#)),
        (r#"SELECT k FROM o ORDER BY k LIMIT 1 OFFSET (SELECT 1) + 1"#, Ok(r#"3"#)),
        (r#"SELECT k FROM o ORDER BY k OFFSET 3 - 1"#, Ok(r#"3"#)),
        (r#"SELECT k FROM o ORDER BY k FETCH FIRST (1 + 1) ROWS ONLY"#, Ok(r#"1 / 2"#)),
        (r#"SELECT k FROM o ORDER BY k LIMIT NULL"#, Ok(r#"1 / 2 / 3"#)),
        (r#"SELECT k FROM o LIMIT 1 - 2"#, Err(r#"2201W"#)),
        (r#"SELECT k FROM o OFFSET 1 - 2"#, Err(r#"2201X"#)),
    ])
    .await;
}

/// A constant or a column on the left of a range's operator.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_range_contains_what_stands_left() {
    all(&[
        (r#"SELECT id FROM rg WHERE 3 <@ r"#, Ok(r#"1"#)),
        (r#"SELECT id FROM rg WHERE NOT 3 <@ r"#, Ok(r#"2"#)),
        (r#"SELECT id FROM rg WHERE id > 0 AND 6 <@ r AND k = 3"#, Ok(r#"2"#)),
        (r#"SELECT id FROM rg WHERE '2024-01-15'::timestamp <@ tr"#, Ok(r#"1"#)),
        (r#"SELECT id FROM rg WHERE '2026-01-05 12:00+00'::timestamptz <@ tz"#, Ok(r#"1"#)),
        (r#"SELECT id FROM rg WHERE '2024-01-15'::date <@ dr"#, Ok(r#"1"#)),
        (r#"SELECT id FROM rg WHERE 2.5 <@ nr"#, Ok(r#"1"#)),
        (r#"SELECT id FROM rg WHERE '[2,3)' <@ r"#, Ok(r#"1"#)),
        (r#"SELECT id FROM rg WHERE '[2,3)'::int4range <@ r"#, Ok(r#"1"#)),
        (r#"SELECT id FROM rg WHERE k <@ r"#, Ok(r#"1"#)),
        (r#"SELECT id FROM rg WHERE r @> 3"#, Ok(r#"1"#)),
        (r#"SELECT id FROM rg WHERE CASE WHEN 3 <@ r THEN true ELSE false END"#, Ok(r#"1"#)),
    ])
    .await;
}

/// The same conditions between two tables.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_join_reads_the_same_conditions() {
    all(&[
        (r#"SELECT a.k, b.id FROM o a JOIN rg b ON a.k <@ b.r ORDER BY 1, 2"#, Ok(r#"1|1 / 2|1 / 3|1"#)),
        (r#"SELECT a.k, b.id FROM o a JOIN rg b ON a.ts <@ b.tr ORDER BY 1, 2"#, Ok(r#"2|2"#)),
        (r#"SELECT a.k, b.k FROM o a JOIN o b ON a.k IN (b.k + 1, 0.5 + 0.5) ORDER BY 1, 2"#, Ok(r#"1|1 / 1|2 / 1|3 / 2|1 / 3|2"#)),
    ])
    .await;
}

/// A write finds the rows the query does.
#[tokio::test]
async fn a_write_reads_the_same_conditions() {
    let db = db().await;
    let mut s = session(&db);
    tables(&db, &mut s, "").await;
    ok(&db, &mut s, "UPDATE o SET t = 'z' WHERE k IN (5.5, 1 + 1)").await;
    ok(&db, &mut s, "DELETE FROM rg WHERE 3 <@ r").await;
    assert_eq!(column(&ok(&db, &mut s, "SELECT k FROM o WHERE t = 'z'").await), ["2"]);
    assert_eq!(column(&ok(&db, &mut s, "SELECT id FROM rg ORDER BY id").await), ["2", "3"]);
}
