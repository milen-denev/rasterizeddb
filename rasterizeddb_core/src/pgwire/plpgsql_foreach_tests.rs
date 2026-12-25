//! `FOREACH … IN ARRAY` in PL/pgSQL (`triggers::foreach_loop`): each element
//! in order, into one loop variable, as PostgreSQL's loop gives them.

use super::correlated_subquery_tests::pg_rows;
use super::owner_tests::{ok, send, session};

fn texts(rows: Vec<Vec<Option<String>>>) -> Vec<String> {
    rows.into_iter()
        .map(|r| r.into_iter().map(|c| c.unwrap_or_else(|| "NULL".into())).collect::<Vec<_>>().join("|"))
        .collect()
}

#[tokio::test(flavor = "multi_thread")]
async fn foreach_walks_an_array_in_order() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE log (n int, v text)").await;
    ok(
        &db,
        &mut s,
        "DO $$ DECLARE t text; i int := 0; BEGIN FOREACH t IN ARRAY ARRAY['b','a','c'] LOOP i := i + 1; \
         INSERT INTO log VALUES (i, t); END LOOP; END $$",
    )
    .await;
    assert_eq!(texts(pg_rows(&db, &mut s, "SELECT n, v FROM log ORDER BY n").await), ["1|b", "2|a", "3|c"]);
    // A dynamic statement per element, as a roles script revokes per table.
    ok(
        &db,
        &mut s,
        "DO $$ DECLARE t text; BEGIN FOREACH t IN ARRAY ARRAY['fe_one','fe_two'] LOOP \
         EXECUTE format('CREATE TABLE %I (x int)', t); END LOOP; END $$",
    )
    .await;
    ok(&db, &mut s, "INSERT INTO fe_one VALUES (1)").await;
    ok(&db, &mut s, "INSERT INTO fe_two VALUES (2)").await;
    // An integer array, a sum kept across iterations, EXIT and CONTINUE,
    // and SLICE 0 (the default).
    ok(
        &db,
        &mut s,
        "DO $$ DECLARE x int; total int := 0; BEGIN FOREACH x SLICE 0 IN ARRAY ARRAY[1,2,3,4,5] LOOP \
         CONTINUE WHEN x = 2; EXIT WHEN x = 5; total := total + x; END LOOP; INSERT INTO log VALUES (total, 'sum'); END $$",
    )
    .await;
    assert_eq!(texts(pg_rows(&db, &mut s, "SELECT n FROM log WHERE v = 'sum'").await), ["8"]);
}

#[tokio::test(flavor = "multi_thread")]
async fn foreach_slice_walks_the_parts_of_an_array() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    for (ty, name, slice, array) in [
        ("int[]", "ints", 1, "y"),
        ("int[]", "deep", 1, "'{{{1,2},{3,4}},{{5,6},{7,NULL}}}'::int[]"),
        ("int[]", "placed", 1, "'[2:3][4:5]={{1,2},{3,4}}'::int[]"),
        ("text[]", "texts", 2, "'{{{a,\"b, c\"}},{{c,d}}}'::text[]"),
        ("int[]", "whole", 1, "ARRAY[1, 2]"),
    ] {
        ok(
            &db,
            &mut s,
            &format!(
                "CREATE FUNCTION {name}(y int[]) RETURNS text LANGUAGE plpgsql AS $$ DECLARE x {ty}; o text := ''; BEGIN \
                 FOREACH x SLICE {slice} IN ARRAY {array} LOOP o := o || x::text || ';'; END LOOP; RETURN o || FOUND::text; END $$"
            ),
        )
        .await;
    }
    for (name, expected) in [
        ("ints", "{1,2};{3,4};true"),
        ("deep", "{1,2};{3,4};{5,6};{7,NULL};true"),
        ("placed", "[4:5]={1,2};[4:5]={3,4};true"),
        ("texts", "{{a,\"b, c\"}};{{c,d}};true"),
        ("whole", "{1,2};true"),
    ] {
        let sql = format!("SELECT {name}('{{{{1,2}},{{3,4}}}}')");
        assert_eq!(texts(pg_rows(&db, &mut s, &sql).await), [expected], "{name}");
    }
    for (ty, slice, array, message) in [
        ("int[]", 2, "ARRAY[1, 2]", "slice dimension (2) is out of the valid range 0..1"),
        ("int[]", 1, "'{}'::int[]", "slice dimension (1) is out of the valid range 0..0"),
        ("int[]", 1, "NULL::int[]", "FOREACH expression must not be null"),
        ("text", 1, "ARRAY[1, 2]", "FOREACH ... SLICE loop variable must be of an array type"),
    ] {
        let sql = format!("DO $$ DECLARE x {ty}; BEGIN FOREACH x SLICE {slice} IN ARRAY {array} LOOP NULL; END LOOP; END $$");
        let e = send(&db, &mut s, &sql).await.expect_err(message);
        assert!(e.contains(message), "{e}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn foreach_refuses_a_null_and_an_array_to_put_an_element_in() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    for (declared, array, message) in [
        ("x int; a int[]", "a", "FOREACH expression must not be null"),
        ("x int; a int[]", "NULL::int[]", "FOREACH expression must not be null"),
        ("x int[]; a int[] := '{1,2}'", "a", "FOREACH loop variable must not be of an array type"),
    ] {
        let sql = format!("DO $$ DECLARE {declared}; BEGIN FOREACH x IN ARRAY {array} LOOP NULL; END LOOP; END $$");
        let e = send(&db, &mut s, &sql).await.expect_err(message);
        assert!(e.contains(message), "{e}");
    }
    // An empty array is no NULL, and a query of the same text no FOREACH.
    ok(&db, &mut s, "DO $$ DECLARE x int; a int[] := '{}'; BEGIN FOREACH x IN ARRAY a LOOP RAISE 'never'; END LOOP; END $$").await;
    ok(&db, &mut s, "DO $$ DECLARE x int; a int[]; BEGIN FOR x IN SELECT unnest(a) LOOP RAISE 'never'; END LOOP; END $$").await;
}
