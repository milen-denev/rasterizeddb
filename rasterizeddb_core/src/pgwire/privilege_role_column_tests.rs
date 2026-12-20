//! A privilege function whose role is a column
//! (`has_table_privilege(r.rolname, c.oid, 'SELECT')`): the answer for each
//! row's role, as PostgreSQL gives it.

use super::correlated_subquery_tests::pg_rows;
use super::owner_tests::{ok, session};
use super::*;

fn texts(rows: Vec<Vec<Option<String>>>) -> Vec<String> {
    rows.into_iter()
        .map(|r| r.into_iter().map(|c| c.unwrap_or_else(|| "NULL".into())).collect::<Vec<_>>().join("|"))
        .collect()
}

#[tokio::test(flavor = "multi_thread")]
async fn a_role_read_from_a_column_is_asked_per_row() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE pr_event (id int)").await;
    ok(&db, &mut s, "CREATE TABLE pr_other (id int)").await;
    ok(&db, &mut s, "CREATE ROLE pr_reader").await;
    ok(&db, &mut s, "CREATE ROLE pr_none").await;
    ok(&db, &mut s, "GRANT SELECT ON pr_event TO pr_reader").await;
    let roles = "(VALUES ('pr_reader'), ('pr_none')) AS r(rolname)";
    // Over pg_class by oid, in WHERE.
    let q = format!(
        "SELECT r.rolname, c.relname FROM pg_class c CROSS JOIN {roles} \
         WHERE c.relname IN ('pr_event', 'pr_other') AND has_table_privilege(r.rolname, c.oid, 'SELECT') ORDER BY 1, 2"
    );
    assert_eq!(texts(pg_rows(&db, &mut s, &q).await), ["pr_reader|pr_event"]);
    // A named table, in WHERE and in the select list.
    let q = format!("SELECT r.rolname FROM {roles} WHERE has_table_privilege(r.rolname, 'pr_event', 'SELECT')");
    assert_eq!(texts(pg_rows(&db, &mut s, &q).await), ["pr_reader"]);
    let q = format!("SELECT r.rolname, has_table_privilege(r.rolname, 'pr_event', 'SELECT') FROM {roles} ORDER BY 1");
    assert_eq!(texts(pg_rows(&db, &mut s, &q).await), ["pr_none|f", "pr_reader|t"]);
    // A privilege nobody was granted.
    let q = format!("SELECT r.rolname FROM {roles} WHERE has_table_privilege(r.rolname, 'pr_event', 'DELETE')");
    assert!(pg_rows(&db, &mut s, &q).await.is_empty());
}
