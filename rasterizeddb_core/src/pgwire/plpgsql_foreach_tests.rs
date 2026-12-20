//! `FOREACH … IN ARRAY` in PL/pgSQL (`triggers::foreach_loop`): each element
//! in order, into one loop variable, as PostgreSQL's loop gives them.

use super::correlated_subquery_tests::pg_rows;
use super::owner_tests::{ok, send, session};
use super::*;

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
    // A slice of a multidimensional array is refused by name.
    let e = send(&db, &mut s, "DO $$ DECLARE a int[]; BEGIN FOREACH a SLICE 1 IN ARRAY ARRAY[[1,2],[3,4]] LOOP NULL; END LOOP; END $$")
        .await
        .expect_err("slice");
    assert!(e.contains("SLICE"), "{e}");
}
