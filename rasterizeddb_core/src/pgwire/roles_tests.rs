//! The role system's R2/R3 surface, driven as a session runs it
//! (`execute_recorded`): a superuser sets things up, then the session acts
//! as an ordinary role. Each test checks a refusal and the grant that lifts
//! it, so a check that refused everything, or nothing, fails one half.

use super::owner_tests::{Session, ok, send, session};
use super::*;

async fn db() -> Arc<Database> {
    crate::replication::test_support::in_memory_database().await
}

/// Acts as `role` (not a superuser) from now on; `None` is the superuser.
pub(super) fn act_as(s: &mut Session, role: Option<&str>) {
    s.state.session_user = None;
    s.state.principal = match role {
        Some(name) => Principal { name: name.to_string(), superuser: false, authenticated: true },
        None => Principal { name: "rasterized".to_string(), superuser: true, authenticated: false },
    };
}

/// The error of `sql`, which must fail.
pub(super) async fn refused(db: &Arc<Database>, s: &mut Session, sql: &str) -> String {
    match send(db, s, sql).await {
        Ok(rows) => panic!("{sql}: expected a refusal, got {rows} rows"),
        Err(e) => e,
    }
}

/// The text of the first cell of the first row `sql` returns.
async fn first_cell(db: &Arc<Database>, s: &mut Session, sql: &str) -> Option<String> {
    use tokio::io::AsyncReadExt;
    Box::pin(execute_recorded(db, &mut s.state, &mut s.server, sql, &[], false, None)).await.unwrap();
    let mut cell = None;
    loop {
        let kind = s.client.read_u8().await.unwrap();
        let len = s.client.read_i32().await.unwrap() as usize;
        let mut body = vec![0u8; len - 4];
        s.client.read_exact(&mut body).await.unwrap();
        match kind {
            b'D' if cell.is_none() => {
                let n = i32::from_be_bytes(body[2..6].try_into().unwrap());
                cell = Some((n >= 0).then(|| String::from_utf8_lossy(&body[6..6 + n as usize]).to_string()));
            }
            b'C' => return cell.flatten(),
            b'E' => panic!("{sql}: {}", String::from_utf8_lossy(&body)),
            _ => {}
        }
    }
}

pub(super) async fn roles(db: &Arc<Database>, s: &mut Session, names: &[&str]) {
    for n in names {
        ok(db, s, &format!("CREATE ROLE {n} LOGIN PASSWORD 'pw'")).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn r2r3_reassign_owned_moves_ownership_and_drop_owned_needs_it_first() {
    let db = db().await;
    let mut s = session(&db);
    roles(&db, &mut s, &["alice", "bob"]).await;
    ok(&db, &mut s, "GRANT CREATE ON SCHEMA public TO alice").await;
    act_as(&mut s, Some("alice"));
    ok(&db, &mut s, "CREATE TABLE ta (id INT PRIMARY KEY)").await;
    act_as(&mut s, None);
    let e = refused(&db, &mut s, "DROP OWNED BY alice").await;
    assert!(e.contains("still own"), "{e}");
    let e = refused(&db, &mut s, "DROP ROLE alice").await;
    assert!(e.contains("objects depend on it"), "{e}");
    ok(&db, &mut s, "REASSIGN OWNED BY alice TO bob").await;
    ok(&db, &mut s, "DROP OWNED BY alice").await;
    ok(&db, &mut s, "DROP ROLE alice").await;
    // bob owns it now: bob may drop it.
    act_as(&mut s, Some("bob"));
    ok(&db, &mut s, "DROP TABLE ta").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn r2r3_drop_role_refuses_while_it_owns_a_function() {
    let db = db().await;
    let mut s = session(&db);
    roles(&db, &mut s, &["fowner"]).await;
    ok(&db, &mut s, "GRANT CREATE ON SCHEMA public TO fowner").await;
    act_as(&mut s, Some("fowner"));
    ok(&db, &mut s, "CREATE FUNCTION one() RETURNS int LANGUAGE sql AS 'SELECT 1'").await;
    act_as(&mut s, None);
    let e = refused(&db, &mut s, "DROP ROLE fowner").await;
    assert!(e.contains("function one"), "{e}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn r2r3_revoking_admin_option_keeps_the_membership() {
    let db = db().await;
    let mut s = session(&db);
    roles(&db, &mut s, &["grp", "member1"]).await;
    ok(&db, &mut s, "GRANT grp TO member1 WITH ADMIN OPTION").await;
    ok(&db, &mut s, "REVOKE ADMIN OPTION FOR grp FROM member1").await;
    act_as(&mut s, Some("member1"));
    assert_eq!(first_cell(&db, &mut s, "SELECT pg_has_role('grp', 'MEMBER')").await.as_deref(), Some("t"));
    // The ADMIN option itself is gone: member1 may no longer grant grp.
    roles_as_superuser(&db, &mut s, &["other"]).await;
    let e = refused(&db, &mut s, "GRANT grp TO other").await;
    assert!(e.contains("ADMIN OPTION"), "{e}");
}

async fn roles_as_superuser(db: &Arc<Database>, s: &mut Session, names: &[&str]) {
    let was = s.state.principal.clone();
    act_as(s, None);
    roles(db, s, names).await;
    s.state.principal = was;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn r2r3_revoke_with_dependents_needs_cascade() {
    let db = db().await;
    let mut s = session(&db);
    roles(&db, &mut s, &["u1", "u2"]).await;
    ok(&db, &mut s, "CREATE TABLE gt (id INT PRIMARY KEY)").await;
    ok(&db, &mut s, "GRANT SELECT ON gt TO u1 WITH GRANT OPTION").await;
    act_as(&mut s, Some("u1"));
    ok(&db, &mut s, "GRANT SELECT ON gt TO u2").await;
    act_as(&mut s, None);
    let e = refused(&db, &mut s, "REVOKE SELECT ON gt FROM u1").await;
    assert!(e.contains("dependent privileges"), "{e}");
    ok(&db, &mut s, "REVOKE SELECT ON gt FROM u1 CASCADE").await;
    act_as(&mut s, Some("u2"));
    refused(&db, &mut s, "SELECT id FROM gt").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn r2r3_column_privileges_allow_only_the_granted_columns() {
    let db = db().await;
    let mut s = session(&db);
    roles(&db, &mut s, &["cu"]).await;
    ok(&db, &mut s, "CREATE TABLE ct (id INT PRIMARY KEY, pub_col TEXT, secret TEXT)").await;
    ok(&db, &mut s, "INSERT INTO ct (id, pub_col, secret) VALUES (1, 'p', 's')").await;
    act_as(&mut s, Some("cu"));
    refused(&db, &mut s, "SELECT pub_col FROM ct").await;
    act_as(&mut s, None);
    ok(&db, &mut s, "GRANT SELECT (id, pub_col) ON ct TO cu").await;
    act_as(&mut s, Some("cu"));
    assert_eq!(ok(&db, &mut s, "SELECT pub_col FROM ct WHERE id = 1").await, 1);
    refused(&db, &mut s, "SELECT secret FROM ct").await;
    refused(&db, &mut s, "SELECT * FROM ct").await;
    refused(&db, &mut s, "SELECT DISTINCT * FROM ct").await;
    // count(*) reads no column.
    assert_eq!(ok(&db, &mut s, "SELECT count(*) FROM ct").await, 1);
}

/// A view's columns are granted as a table's are, and a column's grant is
/// what `has_column_privilege` tells.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_views_columns_are_granted_one_by_one() {
    let db = db().await;
    let mut s = session(&db);
    roles(&db, &mut s, &["vr"]).await;
    ok(&db, &mut s, "CREATE TABLE gt (a INT PRIMARY KEY, \"B\" INT, c TEXT)").await;
    ok(&db, &mut s, "INSERT INTO gt VALUES (1, 2, 'x')").await;
    ok(&db, &mut s, "CREATE VIEW gv AS SELECT a, \"B\", c AS \"my c\" FROM gt").await;
    for missing in ["nope", "c", "\"A\""] {
        let e = refused(&db, &mut s, &format!("GRANT SELECT ({missing}) ON gv TO vr")).await;
        assert!(e.contains(&format!("column \"{}\" of relation \"gv\" does not exist", missing.trim_matches('"'))), "{e}");
    }
    ok(&db, &mut s, "GRANT SELECT (\"a\") ON gv TO vr").await;
    ok(&db, &mut s, "GRANT SELECT (\"B\") ON gt TO vr").await;
    for (asked, want) in [
        ("has_column_privilege('vr', 'gv', 'a', 'select')", "t"),
        ("has_column_privilege('vr', 'gv', 'B', 'select')", "f"),
        ("has_column_privilege('vr', 'gv', 'a', 'update')", "f"),
        ("has_table_privilege('vr', 'gv', 'select')", "f"),
        ("has_column_privilege('vr', 'gt', 'B', 'select')", "t"),
        ("has_column_privilege('vr', 'gt', 'a', 'select')", "f"),
    ] {
        assert_eq!(first_cell(&db, &mut s, &format!("SELECT {asked}")).await.as_deref(), Some(want), "{asked}");
    }
    act_as(&mut s, Some("vr"));
    assert_eq!(ok(&db, &mut s, "SELECT a FROM gv WHERE a = 1").await, 1);
    assert_eq!(ok(&db, &mut s, "SELECT count(*) FROM gv").await, 1);
    for sql in ["SELECT * FROM gv", "SELECT gv FROM gv", "SELECT a FROM gv WHERE \"B\" = 2", "SELECT \"my c\" FROM gv", "DELETE FROM gv"] {
        let e = refused(&db, &mut s, sql).await;
        assert!(e.contains("permission denied for view gv"), "{sql}: {e}");
    }
    act_as(&mut s, None);
    ok(&db, &mut s, "GRANT SELECT (\"B\", \"my c\") ON gv TO vr").await;
    act_as(&mut s, Some("vr"));
    assert_eq!(ok(&db, &mut s, "SELECT * FROM gv").await, 1);
    act_as(&mut s, None);
    ok(&db, &mut s, "REVOKE SELECT (\"a\") ON gv FROM vr").await;
    act_as(&mut s, Some("vr"));
    assert_eq!(ok(&db, &mut s, "SELECT \"B\" FROM gv").await, 1);
    refused(&db, &mut s, "SELECT a FROM gv").await;
}

/// A column's grants go with it: one added under its name has none. Those on
/// the other columns stay, and so do all when nothing was dropped.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_columns_grants_go_with_it() {
    let db = db().await;
    let mut s = session(&db);
    roles(&db, &mut s, &["dr"]).await;
    ok(&db, &mut s, "CREATE TABLE gt (a INT, b INT, c INT)").await;
    ok(&db, &mut s, "GRANT SELECT (a, b, c) ON gt TO dr").await;
    ok(&db, &mut s, "GRANT UPDATE (b) ON gt TO dr").await;
    let asked = "SELECT concat(has_column_privilege('dr', 'gt', 'a', 'select'), has_column_privilege('dr', 'gt', 'b', 'select'), \
                 has_column_privilege('dr', 'gt', 'b', 'update'), has_column_privilege('dr', 'gt', 'c', 'select'))";
    refused(&db, &mut s, "ALTER TABLE gt DROP COLUMN nosuch").await;
    assert_eq!(first_cell(&db, &mut s, asked).await.as_deref(), Some("tttt"));
    ok(&db, &mut s, "BEGIN").await;
    ok(&db, &mut s, "ALTER TABLE gt DROP COLUMN b").await;
    ok(&db, &mut s, "ROLLBACK").await;
    assert_eq!(first_cell(&db, &mut s, asked).await.as_deref(), Some("tttt"));
    ok(&db, &mut s, "ALTER TABLE gt DROP COLUMN b").await;
    ok(&db, &mut s, "ALTER TABLE gt ADD COLUMN b INT").await;
    assert_eq!(first_cell(&db, &mut s, asked).await.as_deref(), Some("tfft"));
    ok(&db, &mut s, "ALTER TABLE gt DROP COLUMN c, ADD COLUMN d INT").await;
    ok(&db, &mut s, "ALTER TABLE gt RENAME COLUMN a TO c").await;
    let asked = "SELECT concat(has_column_privilege('dr', 'gt', 'c', 'select'), has_column_privilege('dr', 'gt', 'd', 'select'))";
    assert_eq!(first_cell(&db, &mut s, asked).await.as_deref(), Some("tf"));
    act_as(&mut s, Some("dr"));
    assert_eq!(ok(&db, &mut s, "SELECT c FROM gt").await, 0);
    refused(&db, &mut s, "SELECT b FROM gt").await;
}

/// `… WITH GRANT OPTION` asks who may grant the privilege, of a column by the
/// column's own grant too.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_grant_option_is_asked_for_by_itself() {
    let db = db().await;
    let mut s = session(&db);
    roles(&db, &mut s, &["ga", "gb", "gc"]).await;
    for sql in [
        "CREATE TABLE gt (a INT, b INT, c INT)",
        "GRANT SELECT (a) ON gt TO ga WITH GRANT OPTION",
        "GRANT SELECT (b) ON gt TO ga",
        "GRANT UPDATE ON gt TO gb WITH GRANT OPTION",
        "GRANT ga TO gc",
        "GRANT gb TO gc WITH ADMIN OPTION",
        "CREATE FUNCTION gf() RETURNS int LANGUAGE sql AS 'SELECT 1'",
    ] {
        ok(&db, &mut s, sql).await;
    }
    for (asked, want) in [
        ("has_column_privilege('ga', 'gt', 'a', 'SELECT WITH GRANT OPTION')", "t"),
        ("has_column_privilege('ga', 'gt', 'b', 'SELECT WITH GRANT OPTION')", "f"),
        ("has_column_privilege('ga', 'gt', 'a', 'SELECT')", "t"),
        ("has_column_privilege('ga', 'gt', 'c', 'SELECT WITH GRANT OPTION')", "f"),
        ("has_column_privilege('gb', 'gt', 'c', 'UPDATE WITH GRANT OPTION')", "t"),
        ("has_column_privilege('gc', 'gt', 'a', 'SELECT WITH GRANT OPTION')", "t"),
        ("has_column_privilege('ga', 'gt', 'a', 'UPDATE WITH GRANT OPTION, SELECT WITH GRANT OPTION')", "t"),
        ("has_table_privilege('ga', 'gt', 'SELECT WITH GRANT OPTION')", "f"),
        ("has_any_column_privilege('ga', 'gt', 'SELECT WITH GRANT OPTION')", "t"),
        ("has_any_column_privilege('ga', 'gt', 'UPDATE WITH GRANT OPTION')", "f"),
        ("has_any_column_privilege('gb', 'gt', 'UPDATE WITH GRANT OPTION')", "t"),
        ("has_function_privilege('ga', 'gf()', 'EXECUTE')", "t"),
        ("has_function_privilege('ga', 'gf()', 'EXECUTE WITH GRANT OPTION')", "f"),
        ("has_schema_privilege('ga', 'public', 'USAGE')", "t"),
        ("has_schema_privilege('ga', 'public', 'USAGE WITH GRANT OPTION')", "f"),
        ("has_database_privilege('ga', current_database(), 'CONNECT')", "t"),
        ("has_database_privilege('ga', current_database(), 'CONNECT WITH GRANT OPTION')", "f"),
        ("pg_has_role('gc', 'ga', 'MEMBER')", "t"),
        ("pg_has_role('gc', 'ga', 'MEMBER WITH ADMIN OPTION')", "f"),
        ("pg_has_role('gc', 'gb', 'MEMBER WITH ADMIN OPTION')", "t"),
        ("pg_has_role('gc', 'gc', 'USAGE WITH ADMIN OPTION')", "f"),
    ] {
        assert_eq!(first_cell(&db, &mut s, &format!("SELECT {asked}")).await.as_deref(), Some(want), "{asked}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn r2r3_sequence_calls_need_their_privileges() {
    let db = db().await;
    let mut s = session(&db);
    roles(&db, &mut s, &["su1"]).await;
    ok(&db, &mut s, "CREATE SEQUENCE sq").await;
    act_as(&mut s, Some("su1"));
    let e = refused(&db, &mut s, "SELECT nextval('sq')").await;
    assert!(e.contains("permission denied for sequence sq"), "{e}");
    act_as(&mut s, None);
    ok(&db, &mut s, "GRANT USAGE ON SEQUENCE sq TO su1").await;
    act_as(&mut s, Some("su1"));
    assert_eq!(ok(&db, &mut s, "SELECT nextval('sq')").await, 1);
    // setval needs UPDATE, which USAGE is not.
    refused(&db, &mut s, "SELECT setval('sq', 10)").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn r2r3_execute_revoked_from_public_and_granted_back() {
    let db = db().await;
    let mut s = session(&db);
    roles(&db, &mut s, &["eu"]).await;
    ok(&db, &mut s, "CREATE FUNCTION two() RETURNS int LANGUAGE sql AS 'SELECT 2'").await;
    act_as(&mut s, Some("eu"));
    assert_eq!(first_cell(&db, &mut s, "SELECT two()").await.as_deref(), Some("2"));
    act_as(&mut s, None);
    ok(&db, &mut s, "REVOKE EXECUTE ON FUNCTION two() FROM PUBLIC").await;
    act_as(&mut s, Some("eu"));
    let e = refused(&db, &mut s, "SELECT two()").await;
    assert!(e.contains("permission denied for function two"), "{e}");
    act_as(&mut s, None);
    ok(&db, &mut s, "GRANT EXECUTE ON FUNCTION two TO eu").await;
    act_as(&mut s, Some("eu"));
    assert_eq!(first_cell(&db, &mut s, "SELECT two()").await.as_deref(), Some("2"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn r2r3_security_definer_reads_with_its_owners_rights() {
    let db = db().await;
    let mut s = session(&db);
    roles(&db, &mut s, &["downer", "caller"]).await;
    ok(&db, &mut s, "CREATE TABLE vault (id INT PRIMARY KEY, v INT)").await;
    ok(&db, &mut s, "INSERT INTO vault (id, v) VALUES (1, 42)").await;
    ok(&db, &mut s, "GRANT SELECT ON vault TO downer").await;
    ok(&db, &mut s, "GRANT CREATE ON SCHEMA public TO downer").await;
    act_as(&mut s, Some("downer"));
    ok(&db, &mut s, "CREATE FUNCTION peek() RETURNS int LANGUAGE sql SECURITY DEFINER AS 'SELECT v FROM vault WHERE id = 1'").await;
    ok(&db, &mut s, "CREATE FUNCTION peek_invoker() RETURNS int LANGUAGE sql AS 'SELECT v FROM vault WHERE id = 1'").await;
    act_as(&mut s, Some("caller"));
    refused(&db, &mut s, "SELECT v FROM vault").await;
    refused(&db, &mut s, "SELECT peek_invoker()").await;
    assert_eq!(first_cell(&db, &mut s, "SELECT peek()").await.as_deref(), Some("42"));
    // Its owner losing the right closes it too.
    act_as(&mut s, None);
    ok(&db, &mut s, "REVOKE SELECT ON vault FROM downer").await;
    act_as(&mut s, Some("caller"));
    refused(&db, &mut s, "SELECT peek()").await;
}

async fn rls_table(db: &Arc<Database>, s: &mut Session) {
    roles(db, s, &["ra", "rb"]).await;
    ok(db, s, "CREATE TABLE docs (id INT PRIMARY KEY, owner_name TEXT, body TEXT)").await;
    ok(db, s, "INSERT INTO docs (id, owner_name, body) VALUES (1, 'ra', 'x')").await;
    ok(db, s, "INSERT INTO docs (id, owner_name, body) VALUES (2, 'rb', 'y')").await;
    ok(db, s, "INSERT INTO docs (id, owner_name, body) VALUES (3, 'ra', 'z')").await;
    ok(db, s, "GRANT SELECT, INSERT, UPDATE, DELETE ON docs TO ra, rb").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn r2r3_rls_shows_a_role_its_rows_only() {
    let db = db().await;
    let mut s = session(&db);
    rls_table(&db, &mut s).await;
    act_as(&mut s, Some("ra"));
    assert_eq!(ok(&db, &mut s, "SELECT id FROM docs").await, 3, "before RLS, every row");
    act_as(&mut s, None);
    ok(&db, &mut s, "ALTER TABLE docs ENABLE ROW LEVEL SECURITY").await;
    act_as(&mut s, Some("ra"));
    assert_eq!(ok(&db, &mut s, "SELECT id FROM docs").await, 0, "RLS on and no policy: nothing");
    act_as(&mut s, None);
    ok(&db, &mut s, "CREATE POLICY own ON docs USING (owner_name = current_user)").await;
    act_as(&mut s, Some("ra"));
    assert_eq!(ok(&db, &mut s, "SELECT id FROM docs").await, 2);
    assert_eq!(ok(&db, &mut s, "SELECT d.id FROM docs d WHERE d.id > 0").await, 2, "aliased");
    act_as(&mut s, Some("rb"));
    assert_eq!(ok(&db, &mut s, "SELECT id FROM docs").await, 1);
    // The owner (the superuser here) is exempt.
    act_as(&mut s, None);
    assert_eq!(ok(&db, &mut s, "SELECT id FROM docs").await, 3);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn r2r3_rls_checks_new_rows_and_limits_updates() {
    let db = db().await;
    let mut s = session(&db);
    rls_table(&db, &mut s).await;
    ok(&db, &mut s, "ALTER TABLE docs ENABLE ROW LEVEL SECURITY").await;
    ok(&db, &mut s, "CREATE POLICY own ON docs USING (owner_name = current_user)").await;
    act_as(&mut s, Some("rb"));
    let e = refused(&db, &mut s, "INSERT INTO docs (id, owner_name, body) VALUES (4, 'ra', 'forged')").await;
    assert!(e.contains("violates row-level security"), "{e}");
    ok(&db, &mut s, "INSERT INTO docs (id, owner_name, body) VALUES (5, 'rb', 'mine')").await;
    // rb's UPDATE of every row changes only rb's.
    ok(&db, &mut s, "UPDATE docs SET body = 'edited'").await;
    act_as(&mut s, None);
    assert_eq!(ok(&db, &mut s, "SELECT id FROM docs WHERE body = 'edited'").await, 2);
    assert_eq!(ok(&db, &mut s, "SELECT id FROM docs WHERE id = 4").await, 0, "the forged row was not kept");
    // An UPDATE may not move a row out of the policy.
    act_as(&mut s, Some("rb"));
    let e = refused(&db, &mut s, "UPDATE docs SET owner_name = 'ra' WHERE id = 2").await;
    assert!(e.contains("violates row-level security"), "{e}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn r2r3_privilege_functions_answer_from_the_acl() {
    let db = db().await;
    let mut s = session(&db);
    roles(&db, &mut s, &["pf"]).await;
    ok(&db, &mut s, "CREATE TABLE pt (id INT PRIMARY KEY)").await;
    act_as(&mut s, Some("pf"));
    assert_eq!(first_cell(&db, &mut s, "SELECT has_table_privilege('pt', 'SELECT')").await.as_deref(), Some("f"));
    act_as(&mut s, None);
    ok(&db, &mut s, "GRANT SELECT ON pt TO pf").await;
    act_as(&mut s, Some("pf"));
    assert_eq!(first_cell(&db, &mut s, "SELECT has_table_privilege('pt', 'SELECT')").await.as_deref(), Some("t"));
    assert_eq!(first_cell(&db, &mut s, "SELECT has_table_privilege('pt', 'INSERT')").await.as_deref(), Some("f"));
    assert_eq!(first_cell(&db, &mut s, "SELECT has_table_privilege('pf', 'pt', 'SELECT, INSERT')").await.as_deref(), Some("t"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn r2r3_createrole_manages_ordinary_roles_only() {
    let db = db().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE ROLE manager LOGIN CREATEROLE PASSWORD 'pw'").await;
    ok(&db, &mut s, "CREATE ROLE boss LOGIN SUPERUSER PASSWORD 'pw'").await;
    act_as(&mut s, Some("manager"));
    ok(&db, &mut s, "CREATE ROLE worker LOGIN PASSWORD 'pw'").await;
    ok(&db, &mut s, "ALTER ROLE worker CONNECTION LIMIT 3").await;
    refused(&db, &mut s, "CREATE ROLE escalate SUPERUSER").await;
    refused(&db, &mut s, "ALTER ROLE boss PASSWORD 'x'").await;
    refused(&db, &mut s, "ALTER ROLE worker BYPASSRLS").await;
    act_as(&mut s, Some("worker"));
    // Its own password, but not another's.
    ok(&db, &mut s, "ALTER ROLE worker PASSWORD 'new'").await;
    refused(&db, &mut s, "ALTER ROLE manager PASSWORD 'x'").await;
}

/// The rdb_roles escalation (reported on 1.0.1): a login role must not
/// write the role catalogue nor read a verifier, by any spelling or path.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn r2r3_rdb_roles_is_closed_to_every_path() {
    let db = db().await;
    let mut s = session(&db);
    roles(&db, &mut s, &["mallory", "victim"]).await;
    ok(&db, &mut s, "CREATE TABLE notes (id INT PRIMARY KEY)").await;
    ok(&db, &mut s, "GRANT SELECT, INSERT, UPDATE ON notes TO mallory").await;
    act_as(&mut s, Some("mallory"));
    for sql in [
        "UPDATE rdb_roles SET is_superuser = true WHERE name = 'mallory'",
        "UPDATE \"rdb_roles\" SET is_superuser = 1",
        "UPDATE public.rdb_roles SET is_superuser = 1",
        "DELETE FROM rdb_roles WHERE name = 'victim'",
        "INSERT INTO rdb_roles (name, password, can_login, is_superuser) VALUES ('evil', NULL, 1, 1)",
        "SELECT password FROM rdb_roles",
        "SELECT * FROM rdb_roles",
        "SELECT * FROM \"rdb_roles\"",
        "SELECT * FROM public.rdb_roles",
        "SELECT * FROM (SELECT password FROM rdb_roles) AS r",
        "WITH r AS (SELECT * FROM rdb_roles) SELECT * FROM r",
        "SELECT id FROM notes WHERE id IN (SELECT 1 FROM rdb_roles WHERE is_superuser = 1)",
        "INSERT INTO notes (id) SELECT 1 FROM rdb_roles",
        "COPY rdb_roles TO STDOUT",
        "CREATE VIEW leak AS SELECT * FROM rdb_roles",
        "PREPARE p AS SELECT password FROM rdb_roles",
        "SELECT * FROM __rdb_acl",
        "UPDATE __rdb_acl SET grantee = 'mallory'",
        "SELECT rolpassword FROM pg_authid",
    ] {
        let e = refused(&db, &mut s, sql).await;
        assert!(e.contains("42501") || e.contains("permission denied"), "{sql}: {e}");
    }
    // A prepared statement learned on a granted table, then pointed at
    // nothing new, keeps the guard: EXECUTE of a refused PREPARE has
    // nothing to run.
    refused(&db, &mut s, "EXECUTE p").await;
    act_as(&mut s, None);
    assert_eq!(first_cell(&db, &mut s, "SELECT rolsuper FROM pg_roles WHERE rolname = 'mallory'").await.as_deref(), Some("f"));
    assert_eq!(ok(&db, &mut s, "SELECT rolname FROM pg_roles WHERE rolname = 'victim'").await, 1);
    assert_eq!(ok(&db, &mut s, "SELECT rolname FROM pg_roles WHERE rolname = 'evil'").await, 0);
}

/// B4.2 on one shard: two tagged transactions, one waiting on the other's
/// row lock, are reported as a wait between their global ids; ending the
/// waiter fails its statement with 40P01.
#[cfg(feature = "sharding")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn b42_tagged_waits_are_reported_and_a_victim_ends_with_40p01() {
    let db = db().await;
    let mut a = session(&db);
    ok(&db, &mut a, "CREATE TABLE dl (id INT PRIMARY KEY, v INT)").await;
    ok(&db, &mut a, "INSERT INTO dl (id, v) VALUES (1, 0)").await;
    ok(&db, &mut a, "BEGIN").await;
    ok(&db, &mut a, "SET LOCAL rdb.global_txn = 'gw-1-1'").await;
    ok(&db, &mut a, "UPDATE dl SET v = 1 WHERE id = 1").await;

    let db2 = db.clone();
    let waiter = tokio::spawn(async move {
        // As a connection runs: inside its registered session, which is
        // what an abort stops.
        let registration = crate::core::cancel::register_session([7, 7, 7, 7]);
        SESSION_CANCEL
            .scope(registration.session.clone(), async move {
                let mut b = session(&db2);
                ok(&db2, &mut b, "BEGIN").await;
                ok(&db2, &mut b, "SET LOCAL rdb.global_txn = 'gw-1-2'").await;
                // Blocks on a's row lock until ended.
                send(&db2, &mut b, "UPDATE dl SET v = 2 WHERE id = 1").await
            })
            .await
    });

    let catalog = crate::core::database::catalog::DatabaseCatalog::single(db.clone());
    let mut edges = Vec::new();
    for _ in 0..100 {
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        edges = crate::core::shard::deadlock::waits(&catalog);
        if !edges.is_empty() {
            break;
        }
    }
    assert_eq!(edges, vec![("gw-1-2".to_string(), "gw-1-1".to_string())]);
    assert!(crate::core::shard::deadlock::abort("gw-1-2"));
    let ended = tokio::time::timeout(std::time::Duration::from_secs(10), waiter).await.expect("the waiter ended").unwrap();
    let e = ended.expect_err("the victim's statement fails");
    assert!(e.contains("40P01") || e.contains("deadlock detected"), "{e}");
    ok(&db, &mut a, "COMMIT").await;
}

/// A continuous materialized view is read with the view's grant, as
/// PostgreSQL reads a view: SELECT on the view alone is enough, and SELECT
/// on its table alone is not.
#[cfg(feature = "columnar")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_continuous_view_is_read_with_its_own_grant() {
    let db = db().await;
    let mut s = session(&db);
    roles(&db, &mut s, &["viewer", "tabler"]).await;
    ok(&db, &mut s, "CREATE ANALYTICS TABLE ev (ts TIMESTAMPTZ NOT NULL, tenant_id TEXT NOT NULL, n INT) WITH (partition_interval = '1 month', partition_by = 'tenant_id', partitions = 2, column_only_after = '0')").await;
    ok(&db, &mut s, "INSERT INTO ev SELECT TIMESTAMPTZ '2026-11-20 00:00:00+00' + (i || ' hours')::interval, 't' || (i % 3), i FROM generate_series(1, 2000) i").await;
    ok(&db, &mut s, "CREATE MATERIALIZED VIEW ev_d WITH (refresh = 'continuous') AS SELECT time_bucket('1 day', ts) AS d, tenant_id, count(*) AS c FROM ev GROUP BY 1, 2").await;
    ok(&db, &mut s, "REFRESH MATERIALIZED VIEW ev_d").await;
    ok(&db, &mut s, "GRANT SELECT ON ev_d TO viewer").await;
    ok(&db, &mut s, "GRANT SELECT ON ev TO tabler").await;
    act_as(&mut s, Some("viewer"));
    assert_eq!(first_cell(&db, &mut s, "SELECT sum(c) FROM ev_d").await.as_deref(), Some("2000"));
    let e = refused(&db, &mut s, "SELECT count(*) FROM ev").await;
    assert!(e.contains("42501"), "{e}");
    act_as(&mut s, Some("tabler"));
    let e = refused(&db, &mut s, "SELECT sum(c) FROM ev_d").await;
    assert!(e.contains("42501"), "{e}");
    assert_eq!(first_cell(&db, &mut s, "SELECT count(*) FROM ev").await.as_deref(), Some("2000"));
}

/// A policy's subquery is run with the querying role's rights: the table it
/// reads is held to its own policies.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rls_a_policys_subquery_is_held_to_the_policies_of_what_it_reads() {
    let db = db().await;
    let mut s = session(&db);
    roles(&db, &mut s, &["cy"]).await;
    for sql in [
        "CREATE TABLE a (id INT PRIMARY KEY, kind TEXT)",
        "CREATE TABLE b (id INT PRIMARY KEY)",
        "INSERT INTO a VALUES (1, 'risk'), (2, 'audit')",
        "INSERT INTO b VALUES (1), (2)",
        "GRANT SELECT, INSERT, UPDATE, DELETE ON a, b TO cy",
        "ALTER TABLE a ENABLE ROW LEVEL SECURITY",
        "CREATE POLICY p ON a FOR ALL TO cy USING (kind <> 'audit')",
        "ALTER TABLE b ENABLE ROW LEVEL SECURITY",
        "CREATE POLICY p ON b FOR ALL TO cy USING (EXISTS (SELECT 1 FROM a WHERE a.id = b.id))",
    ] {
        ok(&db, &mut s, sql).await;
    }
    act_as(&mut s, Some("cy"));
    assert_eq!(ok(&db, &mut s, "SELECT id FROM a").await, 1);
    assert_eq!(ok(&db, &mut s, "SELECT id FROM b").await, 1);
    refused(&db, &mut s, "INSERT INTO b VALUES (3)").await;
    ok(&db, &mut s, "DELETE FROM b AS x WHERE x.id > 0").await;
    act_as(&mut s, None);
    assert_eq!(ok(&db, &mut s, "SELECT id FROM b").await, 1, "the hidden row stays");
    // One that comes back to its own table is refused, as in PostgreSQL.
    ok(&db, &mut s, "CREATE POLICY q ON a FOR SELECT TO cy USING (EXISTS (SELECT 1 FROM b WHERE b.id = a.id))").await;
    act_as(&mut s, Some("cy"));
    let e = refused(&db, &mut s, "SELECT id FROM a").await;
    assert!(e.contains("infinite recursion detected in policy"), "{e}");
}

/// A parent's policies hold its partitions, those made later too, for reads
/// and writes, by the parent's name or the partition's own.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rls_on_a_partitioned_parent_holds_every_partition() {
    let db = db().await;
    let mut s = session(&db);
    roles(&db, &mut s, &["cy"]).await;
    for sql in [
        "CREATE TABLE ev (id INT, org INT, at DATE, PRIMARY KEY (id, at)) PARTITION BY RANGE (at)",
        "CREATE TABLE ev_25 PARTITION OF ev FOR VALUES FROM ('2025-01-01') TO ('2026-01-01')",
        "INSERT INTO ev VALUES (1, 1, '2025-05-01'), (2, 2, '2025-05-01')",
        "ALTER TABLE ev ENABLE ROW LEVEL SECURITY",
        "CREATE POLICY p ON ev TO cy USING (ev.org = 1)",
        "CREATE TABLE ev_26 PARTITION OF ev FOR VALUES FROM ('2026-01-01') TO ('2027-01-01')",
        "INSERT INTO ev VALUES (3, 1, '2026-05-01'), (4, 2, '2026-05-01')",
        "CREATE TABLE src (id INT PRIMARY KEY, org INT, at DATE)",
        "INSERT INTO src VALUES (7, 1, '2025-06-01'), (8, 1, '2026-06-01')",
        "GRANT SELECT, INSERT, UPDATE, DELETE ON ev, ev_25, ev_26, src TO cy",
        // A policy that reads a partitioned parent.
        "CREATE TABLE notes (id INT PRIMARY KEY)",
        "INSERT INTO notes VALUES (1), (2)",
        "GRANT SELECT ON notes TO cy",
        "ALTER TABLE notes ENABLE ROW LEVEL SECURITY",
        "CREATE POLICY n ON notes TO cy USING (EXISTS (SELECT 1 FROM ev WHERE ev.id = notes.id))",
    ] {
        ok(&db, &mut s, sql).await;
    }
    act_as(&mut s, Some("cy"));
    assert_eq!(ok(&db, &mut s, "SELECT id FROM ev").await, 2);
    assert_eq!(ok(&db, &mut s, "SELECT e.id FROM ev e WHERE e.at >= '2026-01-01'").await, 1);
    assert_eq!(ok(&db, &mut s, "SELECT id FROM ev_26").await, 1, "the partition by its own name");
    assert_eq!(ok(&db, &mut s, "SELECT id FROM notes").await, 1, "a policy reading a parent");
    ok(&db, &mut s, "INSERT INTO ev SELECT id, org, at FROM src").await;
    let e = refused(&db, &mut s, "INSERT INTO ev SELECT id + 10, id - 6, at FROM src").await;
    assert!(e.contains("violates row-level security"), "{e}");
    ok(&db, &mut s, "UPDATE ev SET id = id + 100").await;
    let e = refused(&db, &mut s, "UPDATE ev SET org = 2").await;
    assert!(e.contains("violates row-level security"), "{e}");
    ok(&db, &mut s, "DELETE FROM ev WHERE id > 0").await;
    act_as(&mut s, None);
    assert_eq!(ok(&db, &mut s, "SELECT id FROM ev WHERE org = 2").await, 2, "the other organisation's rows stay");
    assert_eq!(ok(&db, &mut s, "SELECT id FROM ev").await, 2);
}

/// `UPDATE … FROM`, `DELETE … USING` and a locking read under row security.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rls_joined_writes_and_locking_reads() {
    let db = db().await;
    let mut s = session(&db);
    rls_table(&db, &mut s).await;
    for sql in [
        "ALTER TABLE docs ENABLE ROW LEVEL SECURITY",
        "CREATE POLICY own ON docs USING (owner_name = current_user)",
        // The same column names as the target, and two rows for one of it.
        "CREATE TABLE edits (n INT PRIMARY KEY, id INT, owner_name TEXT, body TEXT)",
        "INSERT INTO edits VALUES (1, 1, 'ra', 'new'), (2, 2, 'ra', 'new'), (3, 1, 'ra', 'new')",
        "GRANT SELECT ON edits TO ra",
    ] {
        ok(&db, &mut s, sql).await;
    }
    act_as(&mut s, Some("ra"));
    assert_eq!(ok(&db, &mut s, "SELECT id FROM docs WHERE id > 0 ORDER BY id FOR UPDATE").await, 2);
    ok(&db, &mut s, "UPDATE docs SET body = e.body FROM edits e WHERE e.id = docs.id").await;
    act_as(&mut s, None);
    assert_eq!(ok(&db, &mut s, "SELECT id FROM docs WHERE body = 'new'").await, 1, "ra's row only");
    act_as(&mut s, Some("ra"));
    let e = refused(&db, &mut s, "UPDATE docs d SET owner_name = 'rb' FROM edits e WHERE e.id = d.id").await;
    assert!(e.contains("violates row-level security"), "{e}");
    ok(&db, &mut s, "DELETE FROM docs d USING edits e WHERE e.id = d.id").await;
    act_as(&mut s, None);
    assert_eq!(ok(&db, &mut s, "SELECT id FROM docs").await, 2, "rb's row stays");
}

/// A settling table is made, filled, settled, changed and dropped by an
/// ordinary role that may create tables, and by no other.
#[cfg(feature = "columnar")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_role_has_a_settling_table_of_its_own() {
    let db = db().await;
    let mut s = session(&db);
    roles(&db, &mut s, &["maker", "other"]).await;
    ok(&db, &mut s, "GRANT CREATE ON SCHEMA public TO maker").await;
    act_as(&mut s, Some("other"));
    refused(&db, &mut s, "CREATE SETTLING TABLE carts (id INT PRIMARY KEY, done BOOLEAN) SETTLE WHEN (done)").await;
    act_as(&mut s, Some("maker"));
    ok(&db, &mut s, "CREATE SETTLING TABLE carts (id INT PRIMARY KEY, done BOOLEAN) SETTLE WHEN (done)").await;
    ok(&db, &mut s, "INSERT INTO carts VALUES (1, true), (2, false)").await;
    ok(&db, &mut s, "SETTLE TABLE carts").await;
    assert_eq!(first_cell(&db, &mut s, "SELECT count(*) FROM carts_settled").await.as_deref(), Some("1"));
    assert_eq!(first_cell(&db, &mut s, "SELECT count(*) FROM carts_all").await.as_deref(), Some("2"));
    // The view made again over a new column is still its owner's.
    ok(&db, &mut s, "ALTER TABLE carts ADD COLUMN note TEXT").await;
    ok(&db, &mut s, "INSERT INTO carts VALUES (3, true, 'n')").await;
    ok(&db, &mut s, "SETTLE TABLE carts").await;
    assert_eq!(first_cell(&db, &mut s, "SELECT count(*) FROM carts_all WHERE note = 'n'").await.as_deref(), Some("1"));
    ok(&db, &mut s, "GRANT SELECT ON carts, carts_settled, carts_all TO other").await;
    act_as(&mut s, Some("other"));
    ok(&db, &mut s, "SELECT * FROM carts_all").await;
    act_as(&mut s, Some("maker"));
    ok(&db, &mut s, "REVOKE SELECT ON carts_all FROM other").await;
    ok(&db, &mut s, "ALTER SETTLING TABLE carts SETTLE WHEN (id > 1)").await;
    act_as(&mut s, Some("other"));
    for sql in ["SETTLE TABLE carts", "ALTER SETTLING TABLE carts SETTLE WHEN (id > 0)", "DROP SETTLING TABLE carts", "SELECT * FROM carts_all"] {
        refused(&db, &mut s, sql).await;
    }
    act_as(&mut s, Some("maker"));
    ok(&db, &mut s, "DROP SETTLING TABLE carts").await;
    // Its grants went with it: a new table of the name has none of them.
    ok(&db, &mut s, "CREATE SETTLING TABLE carts (id INT PRIMARY KEY, done BOOLEAN) SETTLE WHEN (done)").await;
    act_as(&mut s, Some("other"));
    for sql in ["SELECT * FROM carts", "SELECT * FROM carts_settled", "SELECT * FROM carts_all"] {
        refused(&db, &mut s, sql).await;
    }
}

/// A `.crdb` file is taken and written with the rights the role has on the
/// table it names, whatever kind of table that is: INSERT, SELECT, and
/// DELETE to drain. Any but a plain column-only table was a superuser's
/// alone (42501 on the statement's own table), and so were the pieces.
#[cfg(feature = "columnar")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_file_is_carried_with_the_rights_on_the_table_it_names() {
    let db = db().await;
    let mut s = session(&db);
    roles(&db, &mut s, &["maker", "loader", "reader", "drainer", "nobody"]).await;
    for r in ["maker", "loader", "reader", "drainer", "nobody"] {
        ok(&db, &mut s, &format!("GRANT CREATE ON SCHEMA public TO {r}")).await;
    }
    act_as(&mut s, Some("maker"));
    ok(&db, &mut s, "CREATE TABLE rt (ts TIMESTAMPTZ NOT NULL, v INT)").await;
    ok(&db, &mut s, "CREATE TABLE ct (ts TIMESTAMPTZ NOT NULL, v INT) USING column_only").await;
    ok(&db, &mut s, "CREATE ANALYTICS TABLE at (ts TIMESTAMPTZ NOT NULL, v INT) WITH (partition_interval = '1 day')").await;
    ok(&db, &mut s, "CREATE TABLE secret (ts TIMESTAMPTZ NOT NULL, v INT) USING column_only").await;
    ok(&db, &mut s, "INSERT INTO secret VALUES ('2026-01-01', 42)").await;
    for t in ["rt", "ct", "at"] {
        ok(&db, &mut s, &format!("INSERT INTO {t} VALUES ('2026-01-01', 1), ('2026-01-02', 2)")).await;
        // The owner, both ways; the pieces are its own.
        ok(&db, &mut s, &format!("EXPORT CRDB FROM {t} INTO own_{t}")).await;
        assert_eq!(first_cell(&db, &mut s, &format!("SELECT count(*) > 0 FROM own_{t}")).await.as_deref(), Some("t"));
        // As a file in one statement, a partitioned table's too.
        ok(&db, &mut s, &format!("COPY {t} TO STDOUT (FORMAT crdb)")).await;
        ok(&db, &mut s, &format!("IMPORT CRDB INTO {t} FROM own_{t} ONCE")).await;
        ok(&db, &mut s, &format!("IMPORT CRDB INTO {t} FROM own_{t} ONCE")).await;
        assert_eq!(first_cell(&db, &mut s, &format!("SELECT count(*) FROM {t}")).await.as_deref(), Some("4"), "{t}");
        ok(&db, &mut s, &format!("GRANT INSERT ON {t} TO loader")).await;
        ok(&db, &mut s, &format!("GRANT SELECT ON {t} TO reader")).await;
        ok(&db, &mut s, &format!("GRANT SELECT, DELETE ON {t} TO drainer")).await;
        ok(&db, &mut s, &format!("GRANT SELECT ON own_{t} TO loader, reader, nobody")).await;
    }
    for t in ["rt", "ct", "at"] {
        let import = format!("IMPORT CRDB INTO {t} FROM own_{t}");
        act_as(&mut s, Some("loader"));
        ok(&db, &mut s, &import).await;
        let e = refused(&db, &mut s, &format!("EXPORT CRDB FROM {t} INTO no_{t}")).await;
        assert!(e.contains("42501") && e.contains(&format!("for table {t}")), "{e}");
        act_as(&mut s, Some("reader"));
        ok(&db, &mut s, &format!("EXPORT CRDB FROM {t} INTO by_reader_{t}")).await;
        ok(&db, &mut s, &format!("DROP TABLE by_reader_{t}")).await;
        for sql in [import.clone(), format!("{import} ONCE"), format!("EXPORT CRDB FROM {t} INTO no_{t} DRAIN")] {
            let e = refused(&db, &mut s, &sql).await;
            assert!(e.contains("42501") && e.contains(&format!("for table {t}")), "{sql}: {e}");
        }
        act_as(&mut s, Some("nobody"));
        for sql in [
            import.clone(),
            format!("EXPORT CRDB FROM {t} INTO no_{t}"),
            // Not through a body run for the role either.
            format!("DO $$ BEGIN EXECUTE 'EXPORT CRDB FROM {t} INTO no_{t}'; END $$"),
            format!("DO $$ BEGIN EXECUTE 'IMPORT CRDB INTO {t} FROM own_{t}'; END $$"),
        ] {
            let e = refused(&db, &mut s, &sql).await;
            assert!(e.contains("permission denied for table"), "{sql}: {e}");
        }
        // Written out in a body, they are no statement PL/pgSQL knows.
        let e = refused(&db, &mut s, &format!("DO $$ BEGIN EXPORT CRDB FROM {t} INTO no_{t}; END $$")).await;
        assert!(e.contains("42601"), "{e}");
        act_as(&mut s, Some("drainer"));
        ok(&db, &mut s, &format!("EXPORT CRDB FROM {t} INTO drained_{t} DRAIN")).await;
        assert_eq!(first_cell(&db, &mut s, &format!("SELECT count(*) FROM {t}")).await.as_deref(), Some("0"), "{t}");
        // Pieces another role may not read.
        act_as(&mut s, Some("loader"));
        let e = refused(&db, &mut s, &format!("IMPORT CRDB INTO {t} FROM drained_{t}")).await;
        assert!(e.contains("42501") && e.contains("drained_"), "{e}");
    }
    // What the statement made is nobody's afterwards.
    assert!(s.state.own_tables.is_empty());
    // A policy holds the rows a role may see: a file is not a way past it.
    act_as(&mut s, Some("maker"));
    ok(&db, &mut s, "ALTER TABLE ct ENABLE ROW LEVEL SECURITY").await;
    ok(&db, &mut s, "INSERT INTO ct VALUES ('2026-01-01', 1)").await;
    ok(&db, &mut s, "EXPORT CRDB FROM ct INTO own_again").await;
    act_as(&mut s, Some("reader"));
    let e = refused(&db, &mut s, "EXPORT CRDB FROM ct INTO no_ct").await;
    assert!(e.contains("0A000") && e.contains("row-level security"), "{e}");
    // A session's temporary table is its role's to change and drop.
    ok(&db, &mut s, "CREATE TEMP TABLE tmp (a INT)").await;
    ok(&db, &mut s, "CREATE INDEX tmpa ON tmp (a)").await;
    ok(&db, &mut s, "ALTER TABLE tmp ADD COLUMN b INT").await;
    ok(&db, &mut s, "TRUNCATE tmp").await;
    ok(&db, &mut s, "DROP TABLE tmp").await;
    let e = refused(&db, &mut s, "SELECT * FROM secret").await;
    assert!(e.contains("42501"), "{e}");
}

/// A share lock holds up the table's writers, so it asks for `UPDATE`, on one
/// column at least, as `FOR UPDATE` does. Every answer is PostgreSQL 18's.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_row_lock_of_any_strength_needs_update() {
    let db = db().await;
    let mut s = session(&db);
    roles(&db, &mut s, &["lk_r"]).await;
    for sql in ["CREATE TABLE lk (a INT PRIMARY KEY, b INT)", "INSERT INTO lk VALUES (1, 1)", "GRANT SELECT, DELETE ON lk TO lk_r"] {
        ok(&db, &mut s, sql).await;
    }
    let locks = ["FOR UPDATE", "FOR NO KEY UPDATE", "FOR SHARE", "FOR KEY SHARE"];
    act_as(&mut s, Some("lk_r"));
    assert_eq!(ok(&db, &mut s, "SELECT * FROM lk").await, 1);
    for lock in locks {
        for sql in [format!("SELECT * FROM lk {lock}"), format!("SELECT 1 WHERE EXISTS (SELECT 1 FROM lk {lock})")] {
            let e = refused(&db, &mut s, &sql).await;
            assert!(e.contains("42501") && e.contains("permission denied for table lk"), "{sql}: {e}");
        }
    }
    act_as(&mut s, None);
    ok(&db, &mut s, "GRANT UPDATE (b) ON lk TO lk_r").await;
    act_as(&mut s, Some("lk_r"));
    for lock in locks {
        assert_eq!(ok(&db, &mut s, &format!("SELECT * FROM lk {lock}")).await, 1, "{lock}");
    }
}

/// A CREATE that failed made its role the owner of a name nobody had, and so
/// of what another made under it later: a `SECURITY DEFINER` function of the
/// superuser's was then the role's to rewrite.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_create_that_failed_owns_nothing() {
    let db = db().await;
    let mut s = session(&db);
    roles(&db, &mut s, &["app"]).await;
    ok(&db, &mut s, "GRANT CREATE ON SCHEMA public TO app").await;
    // What an older release kept of one that failed.
    ok(&db, &mut s, "CREATE FUNCTION seen() RETURNS int LANGUAGE sql AS 'SELECT 1'").await;
    for relation in ["@function:kept", "@type:keptt"] {
        let row = crate::core::rql::privileges::AclRow {
            relation: relation.to_string(),
            grantee: "app".to_string(),
            privilege: "OWNER".to_string(),
            grantor: "app".to_string(),
            grantable: false,
        };
        crate::core::rql::privileges::put(&db, &row, None).await.unwrap();
    }
    act_as(&mut s, Some("app"));
    for sql in [
        "CREATE TYPE ghost AS ENUM ('a', 'a')",
        "CREATE FUNCTION gf() RETURNS int LANGUAGE nosuch AS 'SELECT 1'",
        "CREATE DOMAIN gd AS nosuchtype",
    ] {
        refused(&db, &mut s, sql).await;
    }
    act_as(&mut s, None);
    for name in ["gf", "kept"] {
        ok(&db, &mut s, &format!("CREATE FUNCTION {name}() RETURNS int LANGUAGE sql SECURITY DEFINER AS 'SELECT 1'")).await;
    }
    ok(&db, &mut s, "CREATE TYPE ghost AS ENUM ('a')").await;
    ok(&db, &mut s, "CREATE TYPE keptt AS ENUM ('a')").await;
    ok(&db, &mut s, "CREATE DOMAIN gd AS int").await;
    act_as(&mut s, Some("app"));
    for sql in [
        "CREATE OR REPLACE FUNCTION gf() RETURNS int LANGUAGE sql SECURITY DEFINER AS 'SELECT 666'",
        "CREATE OR REPLACE FUNCTION kept() RETURNS int LANGUAGE sql SECURITY DEFINER AS 'SELECT 666'",
        "CREATE FUNCTION gf(a int) RETURNS int LANGUAGE sql AS 'SELECT 666'",
        "DROP FUNCTION gf()",
        "DROP FUNCTION kept()",
        "DROP TYPE ghost",
        "DROP TYPE keptt",
        "DROP DOMAIN gd",
    ] {
        let e = refused(&db, &mut s, sql).await;
        assert!(e.contains("must be owner"), "{sql}: {e}");
    }
    for sql in ["CREATE TYPE ghost AS ENUM ('z')", "CREATE DOMAIN gd AS int"] {
        let e = refused(&db, &mut s, sql).await;
        assert!(e.contains("already exists"), "{sql}: {e}");
    }
    assert_eq!(first_cell(&db, &mut s, "SELECT gf()").await.as_deref(), Some("1"));
    // What it does make is its own.
    ok(&db, &mut s, "CREATE FUNCTION mine() RETURNS int LANGUAGE sql AS 'SELECT 1'").await;
    ok(&db, &mut s, "CREATE OR REPLACE FUNCTION mine() RETURNS int LANGUAGE sql AS 'SELECT 2'").await;
    ok(&db, &mut s, "CREATE TYPE minet AS ENUM ('a')").await;
    ok(&db, &mut s, "CREATE DOMAIN mined AS int").await;
    ok(&db, &mut s, "DROP FUNCTION mine()").await;
    // Renamed, they are still.
    ok(&db, &mut s, "ALTER TYPE minet RENAME TO minet2").await;
    ok(&db, &mut s, "ALTER DOMAIN mined RENAME TO mined2").await;
    act_as(&mut s, None);
    ok(&db, &mut s, "CREATE TYPE minet AS ENUM ('a')").await;
    ok(&db, &mut s, "CREATE DOMAIN mined AS int").await;
    act_as(&mut s, Some("app"));
    refused(&db, &mut s, "DROP TYPE minet").await;
    refused(&db, &mut s, "DROP DOMAIN mined").await;
    ok(&db, &mut s, "DROP TYPE minet2").await;
    ok(&db, &mut s, "DROP DOMAIN mined2").await;
}

/// The grants are the name's: dropping one of two functions of it took them
/// from the other, and PUBLIC could call it again.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_dropped_overload_leaves_the_grants_of_the_others() {
    let db = db().await;
    let mut s = session(&db);
    roles(&db, &mut s, &["app"]).await;
    ok(&db, &mut s, "CREATE FUNCTION ov(a int) RETURNS int LANGUAGE sql AS 'SELECT 1'").await;
    ok(&db, &mut s, "CREATE FUNCTION ov(a int, b int) RETURNS int LANGUAGE sql AS 'SELECT 2'").await;
    ok(&db, &mut s, "REVOKE EXECUTE ON FUNCTION ov FROM PUBLIC").await;
    ok(&db, &mut s, "DROP FUNCTION ov(int)").await;
    act_as(&mut s, Some("app"));
    let e = refused(&db, &mut s, "SELECT ov(1, 2)").await;
    assert!(e.contains("permission denied"), "{e}");
}

/// Any role changed, renamed and dropped any sequence.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_sequence_is_its_owners_to_change() {
    let db = db().await;
    let mut s = session(&db);
    roles(&db, &mut s, &["app", "other"]).await;
    ok(&db, &mut s, "GRANT CREATE ON SCHEMA public TO app").await;
    ok(&db, &mut s, "CREATE SEQUENCE sq").await;
    ok(&db, &mut s, "GRANT USAGE, SELECT, UPDATE ON SEQUENCE sq TO app").await;
    act_as(&mut s, Some("app"));
    ok(&db, &mut s, "CREATE SEQUENCE own").await;
    for sql in ["DROP SEQUENCE sq", "DROP SEQUENCE own, sq", "DROP SEQUENCE IF EXISTS sq", "ALTER SEQUENCE sq RESTART WITH 50", "ALTER SEQUENCE sq RENAME TO own2"] {
        let e = refused(&db, &mut s, sql).await;
        assert!(e.contains("must be owner of sequence sq"), "{sql}: {e}");
    }
    assert_eq!(first_cell(&db, &mut s, "SELECT nextval('sq')").await.as_deref(), Some("1"));
    ok(&db, &mut s, "ALTER SEQUENCE own RESTART WITH 5").await;
    // The owner and the grants follow a rename, and leave the old name.
    ok(&db, &mut s, "GRANT USAGE ON SEQUENCE own TO other").await;
    ok(&db, &mut s, "ALTER SEQUENCE own RENAME TO moved").await;
    assert_eq!(first_cell(&db, &mut s, "SELECT nextval('moved')").await.as_deref(), Some("5"));
    act_as(&mut s, None);
    ok(&db, &mut s, "CREATE SEQUENCE own").await;
    act_as(&mut s, Some("other"));
    assert_eq!(first_cell(&db, &mut s, "SELECT nextval('moved')").await.as_deref(), Some("6"));
    refused(&db, &mut s, "SELECT nextval('own')").await;
    act_as(&mut s, Some("app"));
    refused(&db, &mut s, "DROP SEQUENCE own").await;
    ok(&db, &mut s, "DROP SEQUENCE moved").await;
}

/// A MySQL or SQL Server client's write returned any column of a table its
/// role may not read (`OUTPUT`). Only the id its own INSERT was given is told
/// without the right to read.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn what_a_write_reads_is_asked_of_every_front_end() {
    let db = db().await;
    let mut s = session(&db);
    roles(&db, &mut s, &["wo", "co"]).await;
    ok(&db, &mut s, "CREATE TABLE sec (id SERIAL PRIMARY KEY, a INT, secret TEXT)").await;
    ok(&db, &mut s, "INSERT INTO sec (a, secret) VALUES (1, 'x'), (2, 'y')").await;
    ok(&db, &mut s, "GRANT INSERT, UPDATE, DELETE ON sec TO wo").await;
    ok(&db, &mut s, "GRANT USAGE ON SEQUENCE sec_id_seq TO wo, co").await;
    ok(&db, &mut s, "GRANT INSERT (a, secret) ON sec TO co").await;
    crate::core::statement_clock::for_front_end(async {
        for role in ["wo", "co"] {
            act_as(&mut s, Some(role));
            ok(&db, &mut s, "INSERT INTO sec (a) VALUES (3) RETURNING id").await;
            for sql in [
                "INSERT INTO sec (a, secret) VALUES (3, 'z') RETURNING secret",
                "INSERT INTO sec (a) VALUES (3) RETURNING *",
                "INSERT INTO sec (a) SELECT id FROM sec",
                "UPDATE sec SET a = a WHERE id > 0 RETURNING id, secret",
                "UPDATE sec SET a = length(secret)",
                "UPDATE sec SET a = 1 WHERE secret LIKE 'x%'",
                "DELETE FROM sec WHERE id = 1 RETURNING secret",
                "DELETE FROM sec WHERE secret LIKE 'x%'",
            ] {
                let e = refused(&db, &mut s, sql).await;
                assert!(e.contains("permission denied for table sec"), "{role}: {sql}: {e}");
            }
        }
        // `ON DUPLICATE KEY UPDATE` changes a row, which INSERT alone may not.
        let e = refused(&db, &mut s, "INSERT INTO sec (a) VALUES (3) ON CONFLICT (id) DO UPDATE SET a = 9").await;
        assert!(e.contains("permission denied"), "{e}");
        act_as(&mut s, Some("wo"));
        ok(&db, &mut s, "UPDATE sec SET a = 1").await;
        // The id of a row that was there is not its own.
        let upsert = "INSERT INTO sec (id, a) VALUES (1, 3) ON CONFLICT (id) DO UPDATE SET a = 9 RETURNING id";
        let e = refused(&db, &mut s, upsert).await;
        assert!(e.contains("permission denied for table sec"), "{e}");
        ok(&db, &mut s, "INSERT INTO sec (a) VALUES (3) ON CONFLICT DO NOTHING RETURNING id").await;
        act_as(&mut s, None);
        ok(&db, &mut s, "GRANT SELECT (id) ON sec TO wo").await;
        act_as(&mut s, Some("wo"));
        ok(&db, &mut s, upsert).await;
    })
    .await;
    // A PostgreSQL client is asked for the id too, which wo may read by now
    // and co may not.
    ok(&db, &mut s, "INSERT INTO sec (a) VALUES (3) RETURNING id").await;
    act_as(&mut s, Some("co"));
    let e = refused(&db, &mut s, "INSERT INTO sec (a) VALUES (3) RETURNING id").await;
    assert!(e.contains("permission denied for table sec"), "{e}");
}

/// `COMMENT ON` is the owner's of what it names: after a `SET ROLE` the role
/// it names is asked, not the one that logged in.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_comment_asks_the_role_of_the_statement() {
    use crate::core::cancel::{VIEWER, Viewer};
    let db = super::feature_round_tests::db().await;
    let mut s = super::owner_tests::session(&db);
    let login = Viewer { user: s.state.principal.name.clone(), superuser: true };
    VIEWER
        .scope(login, Box::pin(async {
            for sql in ["CREATE ROLE cr_a", "CREATE TABLE cr_t (id int)", "SET ROLE cr_a"] {
                super::feature_round_tests::ok(&db, &mut s, sql).await;
            }
            let refused = super::feature_round_tests::q(&db, &mut s, "COMMENT ON TABLE cr_t IS 'x'").await;
            assert!(refused.is_err_and(|e| e.contains("42501")));
            super::feature_round_tests::ok(&db, &mut s, "RESET ROLE").await;
            super::feature_round_tests::ok(&db, &mut s, "COMMENT ON TABLE cr_t IS 'x'").await;
        }))
        .await;
}
