//! A privilege function whose role is a column
//! (`has_table_privilege(r.rolname, c.oid, 'SELECT')`): the answer for each
//! row's role, as PostgreSQL gives it.

use super::correlated_subquery_tests::pg_rows;
use super::owner_tests::{ok, session};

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
    // A role that is a member of another, and the role itself.
    ok(&db, &mut s, "CREATE ROLE pr_group").await;
    ok(&db, &mut s, "GRANT pr_group TO pr_reader").await;
    let q = format!("SELECT r.rolname, pg_has_role(r.rolname, 'pr_group', 'MEMBER') FROM (VALUES ('pr_reader'), ('pr_none'), ('pr_group')) AS r(rolname) ORDER BY 1");
    assert_eq!(texts(pg_rows(&db, &mut s, &q).await), ["pr_group|t", "pr_none|f", "pr_reader|t"]);
    // The other role a column too, by name or by oid; or both.
    let of = "IN ('pr_reader', 'pr_none', 'pr_group')";
    for column in ["rolname", "oid"] {
        let q = format!("SELECT rolname, pg_has_role('pr_reader', {column}, 'member') FROM pg_roles WHERE rolname {of} ORDER BY 1");
        assert_eq!(texts(pg_rows(&db, &mut s, &q).await), ["pr_group|t", "pr_none|f", "pr_reader|t"], "{column}");
        let q = format!("SELECT rolname FROM pg_roles WHERE rolname {of} AND pg_has_role({column}, 'pr_group', 'usage') ORDER BY 1");
        assert_eq!(texts(pg_rows(&db, &mut s, &q).await), ["pr_group", "pr_reader"], "{column}");
        for other in ["rolname", "oid"] {
            let q = format!(
                "SELECT a.rolname, b.rolname FROM pg_roles a, pg_roles b WHERE a.rolname {of} AND b.rolname {of} \
                 AND pg_has_role(a.{column}, b.{other}, 'member') ORDER BY 1, 2"
            );
            let want = ["pr_group|pr_group", "pr_none|pr_none", "pr_reader|pr_group", "pr_reader|pr_reader"];
            assert_eq!(texts(pg_rows(&db, &mut s, &q).await), want, "{column} {other}");
        }
    }
    // A superuser holds every privilege.
    ok(&db, &mut s, "CREATE ROLE pr_super SUPERUSER").await;
    // Of every role too, named or not; USAGE wants inheritance, SET does not.
    ok(&db, &mut s, "CREATE ROLE pr_member").await;
    ok(&db, &mut s, "GRANT pr_group TO pr_member WITH INHERIT FALSE, SET FALSE").await;
    ok(&db, &mut s, "CREATE ROLE \"424242\"").await;
    for (q, want) in [
        ("SELECT pg_has_role('pr_super', 'pr_group', 'USAGE')", "t"),
        ("SELECT pg_has_role('pr_none', 'pr_group', 'USAGE')", "f"),
        ("SELECT pg_has_role('pr_member', 'pr_group', 'MEMBER')", "t"),
        ("SELECT pg_has_role('pr_member', 'pr_group', 'USAGE')", "f"),
        ("SELECT pg_has_role('pr_member', 'pr_group', 'SET')", "f"),
        ("SELECT pg_has_role('pr_super', oid, 'MEMBER') FROM pg_roles WHERE rolname = 'pr_group'", "t"),
        ("SELECT pg_has_role('pr_member', oid, 'MEMBER') FROM pg_roles WHERE rolname = 'pr_group'", "t"),
        ("SELECT pg_has_role('pr_member', oid, 'USAGE') FROM pg_roles WHERE rolname = 'pr_group'", "f"),
        ("SELECT pg_has_role('424242', rolname, 'MEMBER') FROM pg_roles WHERE rolname = '424242'", "t"),
    ] {
        assert_eq!(texts(pg_rows(&db, &mut s, q).await), [want], "{q}");
    }
    let q = "SELECT r.rolname FROM (VALUES ('pr_super'), ('pr_none')) AS r(rolname) WHERE has_table_privilege(r.rolname, 'pr_event', 'DELETE')";
    assert_eq!(texts(pg_rows(&db, &mut s, q).await), ["pr_super"]);
    // A privilege nobody was granted.
    let q = format!("SELECT r.rolname FROM {roles} WHERE has_table_privilege(r.rolname, 'pr_event', 'DELETE')");
    assert!(pg_rows(&db, &mut s, &q).await.is_empty());
}
