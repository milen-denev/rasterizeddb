//! The role system's R2/R3 surface, driven as a session runs it
//! (`execute_recorded`): a superuser sets things up, then the session acts
//! as an ordinary role. Each test checks a refusal and the grant that lifts
//! it, so a check that refused everything, or nothing, fails one half.

use super::owner_tests::{Session, ok, send, session};
use super::r14_undo_tests::notices;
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
pub(super) async fn first_cell(db: &Arc<Database>, s: &mut Session, sql: &str) -> Option<String> {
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

/// A copy with its indexes is made whole by a role that is no superuser, and
/// is not there at all when one of them cannot be; the first table's
/// sequence stays its owner's to use either way.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_copy_of_a_table_is_made_with_its_indexes_or_not_at_all() {
    let db = db().await;
    let mut s = session(&db);
    roles(&db, &mut s, &["alice", "bob"]).await;
    ok(&db, &mut s, "GRANT CREATE ON SCHEMA public TO alice, bob").await;
    act_as(&mut s, Some("alice"));
    for sql in [
        "CREATE TABLE orig (id BIGSERIAL PRIMARY KEY, n TEXT)",
        "CREATE INDEX orig_n ON orig (n)",
        // (Read before the first by its name.)
        "CREATE TABLE acopy (LIKE orig INCLUDING ALL)",
        "INSERT INTO acopy (n) VALUES ('x')",
        "SELECT nextval('orig_id_seq')",
        // There already: nothing is added to it.
        "CREATE TABLE IF NOT EXISTS acopy (LIKE orig INCLUDING ALL)",
    ] {
        ok(&db, &mut s, sql).await;
    }
    let indexes = "SELECT count(*) FROM pg_indexes WHERE tablename = 'acopy' AND indexdef LIKE '%(n)%'";
    assert_eq!(first_cell(&db, &mut s, indexes).await.as_deref(), Some("1"));
    ok(&db, &mut s, "DROP TABLE acopy").await;
    // Another's copy of its columns does not take the sequence from it.
    act_as(&mut s, None);
    ok(&db, &mut s, "CREATE TABLE acopy (LIKE orig INCLUDING DEFAULTS)").await;
    act_as(&mut s, Some("alice"));
    ok(&db, &mut s, "SELECT nextval('orig_id_seq')").await;
    // A later part of the statement fails: nothing of it is left.
    let made = "half_made";
    ok(&db, &mut s, "CREATE TABLE half_made (id INT)").await;
    // (By its time running out, for one, which does not stop the undoing.)
    let stopped = std::sync::Arc::new(crate::core::cancel::StatementCancel::new(Some(std::time::Instant::now())));
    crate::core::cancel::STATEMENT_CANCEL.scope(stopped, super::undo_created(&db, &mut s.state, made)).await.unwrap();
    assert!(!db.has_table(made));
    let rows = crate::core::rql::privileges::load(&db, None).await.unwrap();
    assert!(!rows.iter().any(|r| r.relation == made), "{rows:?}");
    act_as(&mut s, Some("bob"));
    ok(&db, &mut s, "CREATE TABLE half_made (id INT)").await;
    ok(&db, &mut s, "DROP TABLE half_made").await;
}

/// Whoever creates a relation owns it, however it is named or made: by a
/// name with a space, with a column called `temp`, by `LIKE`. Then a grant on
/// every table is its own to give, and another's table still is not.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_creator_owns_its_tables_whatever_their_names() {
    let db = db().await;
    let mut s = session(&db);
    roles(&db, &mut s, &["alice", "bob"]).await;
    ok(&db, &mut s, "GRANT CREATE ON SCHEMA public TO alice").await;
    act_as(&mut s, Some("alice"));
    for sql in [
        "CREATE TABLE \"Weird Name\" (id BIGSERIAL PRIMARY KEY, temp INT)",
        "INSERT INTO \"Weird Name\" (temp) VALUES (1)",
        "CREATE TABLE plain (id INT, temp INT)",
        "INSERT INTO plain VALUES (1, 2)",
        "CREATE TABLE alike (LIKE \"Weird Name\" INCLUDING ALL)",
        "INSERT INTO alike (temp) VALUES (1)",
        "CREATE VIEW \"My View\" AS SELECT temp FROM plain",
        "SELECT * FROM \"My View\"",
        "GRANT SELECT ON \"Weird Name\", \"My View\", alike TO bob",
        "GRANT INSERT ON ALL TABLES IN SCHEMA public TO bob",
        "ALTER TABLE \"Weird Name\" RENAME TO \"Other Name\"",
        "ALTER TABLE \"Other Name\" ADD COLUMN b INT",
    ] {
        ok(&db, &mut s, sql).await;
    }
    act_as(&mut s, Some("bob"));
    ok(&db, &mut s, "SELECT * FROM \"Other Name\"").await;
    ok(&db, &mut s, "INSERT INTO plain VALUES (3, 4)").await;
    for sql in ["SELECT * FROM plain", "DROP TABLE \"Other Name\"", "GRANT SELECT ON plain TO bob"] {
        let e = refused(&db, &mut s, sql).await;
        assert!(e.contains("42501"), "{sql}: {e}");
    }
    // The role table is no table of the schema: nobody is given it this way.
    act_as(&mut s, None);
    ok(&db, &mut s, "CREATE TABLE theirs (id INT)").await;
    ok(&db, &mut s, "GRANT SELECT ON ALL TABLES IN SCHEMA public TO bob").await;
    act_as(&mut s, Some("bob"));
    ok(&db, &mut s, "SELECT * FROM theirs").await;
    let rows = crate::core::rql::privileges::load(&db, None).await.unwrap();
    assert!(!rows.iter().any(|r| r.relation == crate::auth::ROLE_TABLE), "{rows:?}");
    // One table that is another's refuses the grant on all, as PostgreSQL.
    act_as(&mut s, Some("alice"));
    let e = refused(&db, &mut s, "GRANT SELECT ON ALL TABLES IN SCHEMA public TO bob").await;
    assert!(e.contains("42501") && e.contains("theirs"), "{e}");
    ok(&db, &mut s, "DROP VIEW \"My View\"").await;
    // (Its default may read the other table's sequence.)
    ok(&db, &mut s, "DROP TABLE alike").await;
    // In a block too, where the drop waits for its end: the owner's alone,
    // and the next table of the name is its own creator's.
    act_as(&mut s, Some("bob"));
    ok(&db, &mut s, "BEGIN").await;
    let e = refused(&db, &mut s, "DROP TABLE \"Other Name\"").await;
    assert!(e.contains("42501"), "{e}");
    ok(&db, &mut s, "ROLLBACK").await;
    act_as(&mut s, Some("alice"));
    ok(&db, &mut s, "BEGIN").await;
    ok(&db, &mut s, "DROP TABLE \"Other Name\"").await;
    ok(&db, &mut s, "COMMIT").await;
    let rows = crate::core::rql::privileges::load(&db, None).await.unwrap();
    assert!(!rows.iter().any(|r| r.relation == "Other_0x20_Name" || r.relation == "Weird_0x20_Name"), "{rows:?}");
}

/// The tables a front end keeps for itself are made and written by its own
/// statements for any role, whoever's came first, and by no role's own text.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_front_ends_own_tables_are_no_roles() {
    use crate::core::rql::privileges::{self, AclRow};
    let db = db().await;
    let mut s = session(&db);
    roles(&db, &mut s, &["alice", "bob"]).await;
    ok(&db, &mut s, "REVOKE CREATE ON SCHEMA public FROM PUBLIC").await;
    let table = "__rdb_routines";
    let writes = [
        format!("CREATE TABLE IF NOT EXISTS {table} (name text PRIMARY KEY, definition text NOT NULL)"),
        format!("INSERT INTO {table} (name, definition) VALUES ('p', 'a')"),
        format!("UPDATE {table} SET definition = 'b' WHERE name = 'p'"),
        format!("DELETE FROM {table} WHERE name = 'p'"),
    ];
    for role in ["alice", "bob"] {
        act_as(&mut s, Some(role));
        s.state.system_statement = true;
        for sql in &writes {
            ok(&db, &mut s, sql).await;
        }
        s.state.system_statement = false;
        for sql in &writes {
            refused(&db, &mut s, sql).await;
        }
        refused(&db, &mut s, &format!("SELECT * FROM /* */ {table}")).await;
        refused(&db, &mut s, "CREATE TABLE mine (id INT)").await;
        let rows = privileges::load(&db, None).await.unwrap();
        if role == "alice" {
            assert_eq!(privileges::owner_of(&rows, table), None, "{rows:?}");
            // As an earlier release left it.
            let owner = AclRow {
                relation: table.to_string(),
                grantee: "alice".to_string(),
                privilege: "OWNER".to_string(),
                grantor: "alice".to_string(),
                grantable: false,
            };
            privileges::put(&db, &owner, None).await.unwrap();
        }
    }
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

/// A join whose condition computes with a column reads the columns it names,
/// and is asked for those alone.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_computed_join_asks_for_the_columns_it_names() {
    let db = db().await;
    let mut s = session(&db);
    roles(&db, &mut s, &["cu"]).await;
    for sql in [
        "CREATE TABLE lists (id INT PRIMARY KEY, title TEXT)",
        "CREATE TABLE entries (id INT PRIMARY KEY, a INT, secret INT)",
        "INSERT INTO lists VALUES (1, 'one'), (2, 'two')",
        "INSERT INTO entries VALUES (1, 1, 7), (2, 5, 8)",
        "GRANT SELECT ON lists TO cu",
        "GRANT SELECT (id, a) ON entries TO cu",
    ] {
        ok(&db, &mut s, sql).await;
    }
    for role in [Some("cu"), None] {
        act_as(&mut s, role);
        for (sql, rows) in [
            ("SELECT x.a FROM entries x JOIN lists l ON l.id = x.a + 1 ORDER BY 1", 1),
            ("SELECT x.id, l.title FROM entries x LEFT JOIN lists l ON l.id = abs(x.a)", 2),
            ("SELECT x.id FROM entries x JOIN lists l ON l.id = x.a + 1 WHERE x.a < 5 GROUP BY x.id", 1),
        ] {
            assert_eq!(ok(&db, &mut s, sql).await, rows, "{role:?}: {sql}");
        }
    }
    let whole = [
        "SELECT x.* FROM entries x JOIN lists l ON l.id = x.a + 1",
        "SELECT * FROM entries x JOIN lists l ON l.id = x.a + 1",
        "SELECT x.secret FROM entries x JOIN lists l ON l.id = x.a + 1",
        "SELECT x.a FROM entries x JOIN lists l ON l.id = x.a + 1 ORDER BY x.secret",
    ];
    for sql in whole {
        assert_eq!(ok(&db, &mut s, sql).await, 1, "{sql}");
    }
    act_as(&mut s, Some("cu"));
    for sql in whole {
        refused(&db, &mut s, sql).await;
    }
    refused(&db, &mut s, "SELECT row_to_json(x) FROM entries x JOIN lists l ON l.id = x.a + 1").await;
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

/// The settling job moves rows to the settled side alone: a table another
/// role made under its name, once it was dropped, is given none, and is not
/// dropped with the settling table. A side whose table was given to another
/// role is the side still.
#[cfg(feature = "columnar")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_table_made_under_the_settled_sides_name_is_given_no_rows() {
    let db = db().await;
    let mut s = session(&db);
    roles(&db, &mut s, &["maker", "other"]).await;
    ok(&db, &mut s, "GRANT CREATE ON SCHEMA public TO maker, other").await;
    // Dropped by itself and in a block; the other role reads the open side,
    // and so may make the view of both as well.
    for (name, drop) in [("ca", &["DROP TABLE ca_settled CASCADE"][..]), ("cb", &["BEGIN", "DROP TABLE cb_settled CASCADE", "COMMIT"][..])] {
        act_as(&mut s, Some("maker"));
        ok(&db, &mut s, &format!("CREATE SETTLING TABLE {name} (id INT PRIMARY KEY, done BOOLEAN) SETTLE WHEN (done)")).await;
        ok(&db, &mut s, &format!("INSERT INTO {name} VALUES (1, true), (2, false)")).await;
        ok(&db, &mut s, &format!("GRANT SELECT ON {name} TO other")).await;
        for sql in drop {
            ok(&db, &mut s, sql).await;
        }
        ok(&db, &mut s, &format!("SETTLE TABLE {name}")).await;
        act_as(&mut s, Some("other"));
        ok(&db, &mut s, &format!("CREATE TABLE {name}_settled (id INT, done BOOLEAN)")).await;
        ok(&db, &mut s, &format!("GRANT INSERT ON {name}_settled TO maker")).await;
        ok(&db, &mut s, &format!("CREATE VIEW {name}_all AS SELECT id FROM {name} UNION ALL SELECT id FROM {name}_settled")).await;
        act_as(&mut s, Some("maker"));
        let e = refused(&db, &mut s, &format!("SETTLE TABLE {name}")).await;
        assert!(e.contains("42501"), "{e}");
        assert_eq!(ok(&db, &mut s, &format!("SELECT * FROM {name}")).await, 2, "no row went");
        act_as(&mut s, Some("other"));
        assert_eq!(ok(&db, &mut s, &format!("SELECT * FROM {name}_settled")).await, 0);
        ok(&db, &mut s, &format!("DROP VIEW {name}_all")).await;
        act_as(&mut s, Some("maker"));
        ok(&db, &mut s, &format!("DROP SETTLING TABLE {name}")).await;
        act_as(&mut s, Some("other"));
        assert_eq!(ok(&db, &mut s, &format!("SELECT * FROM {name}_settled")).await, 0, "another's table stays");
    }
    // Made again by its owner, it is the side again.
    act_as(&mut s, Some("maker"));
    ok(&db, &mut s, "CREATE SETTLING TABLE cc (id INT PRIMARY KEY, done BOOLEAN) SETTLE WHEN (done)").await;
    ok(&db, &mut s, "INSERT INTO cc VALUES (1, true)").await;
    ok(&db, &mut s, "DROP TABLE cc_settled CASCADE").await;
    ok(&db, &mut s, "CREATE TABLE cc_settled (id INT, done BOOLEAN)").await;
    ok(&db, &mut s, "SETTLE TABLE cc").await;
    assert_eq!(ok(&db, &mut s, "SELECT * FROM cc_settled").await, 1);
    // Given to another role, with the settled side left to its maker.
    ok(&db, &mut s, "CREATE SETTLING TABLE cd (id INT PRIMARY KEY, done BOOLEAN) SETTLE WHEN (done)").await;
    act_as(&mut s, None);
    ok(&db, &mut s, "ALTER TABLE cd OWNER TO other").await;
    act_as(&mut s, Some("other"));
    ok(&db, &mut s, "INSERT INTO cd VALUES (1, true)").await;
    ok(&db, &mut s, "SETTLE TABLE cd").await;
    act_as(&mut s, Some("maker"));
    assert_eq!(ok(&db, &mut s, "SELECT * FROM cd_settled").await, 1);
    act_as(&mut s, None);
    ok(&db, &mut s, "DROP SETTLING TABLE cd").await;
    refused(&db, &mut s, "SELECT * FROM cd_settled").await;
}

/// `DROP SETTLING TABLE` takes what is the table's own: a relation another
/// role made under a name that was free again keeps its owner, grants and
/// policies.
#[cfg(feature = "columnar")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_settling_table_is_dropped_without_another_roles_relations() {
    let db = db().await;
    let mut s = session(&db);
    roles(&db, &mut s, &["maker", "other", "reader"]).await;
    ok(&db, &mut s, "GRANT CREATE ON SCHEMA public TO maker, other").await;
    // What maker does to the settling table `name`, and the name it frees.
    let cases: [(&str, &str, &[&str], &str); 3] = [
        ("ce", "cx", &["DROP TABLE ce_settled CASCADE", "ALTER TABLE ce RENAME TO cx"], "ce"),
        ("cf", "cf", &["DROP VIEW cf_all"], "cf_all"),
        ("cg", "cg", &["DROP TABLE cg_settled CASCADE"], "cg_settled"),
    ];
    for (name, now, frees, freed) in cases {
        act_as(&mut s, Some("maker"));
        ok(&db, &mut s, &format!("CREATE SETTLING TABLE {name} (id INT PRIMARY KEY, done BOOLEAN) SETTLE WHEN (done)")).await;
        for sql in frees {
            ok(&db, &mut s, sql).await;
        }
        act_as(&mut s, Some("other"));
        for sql in [
            format!("CREATE TABLE {freed} (id INT)"),
            format!("INSERT INTO {freed} VALUES (1), (2)"),
            format!("ALTER TABLE {freed} ENABLE ROW LEVEL SECURITY"),
            format!("CREATE POLICY one ON {freed} FOR SELECT TO reader USING (id = 1)"),
            format!("GRANT SELECT ON {freed} TO reader"),
        ] {
            ok(&db, &mut s, &sql).await;
        }
        act_as(&mut s, Some("maker"));
        ok(&db, &mut s, &format!("DROP SETTLING TABLE {now}")).await;
        refused(&db, &mut s, &format!("SELECT * FROM {now}")).await;
        act_as(&mut s, Some("reader"));
        assert_eq!(ok(&db, &mut s, &format!("SELECT * FROM {freed}")).await, 1, "{freed}: its grant and its policy");
        act_as(&mut s, Some("other"));
        assert_eq!(ok(&db, &mut s, &format!("SELECT * FROM {freed}")).await, 2, "{freed}: its owner");
    }
    // A view under the settled side's name.
    act_as(&mut s, Some("maker"));
    ok(&db, &mut s, "CREATE SETTLING TABLE ch (id INT PRIMARY KEY, done BOOLEAN) SETTLE WHEN (done)").await;
    ok(&db, &mut s, "DROP TABLE ch_settled CASCADE").await;
    act_as(&mut s, Some("other"));
    ok(&db, &mut s, "CREATE VIEW ch_settled AS SELECT 1 AS id").await;
    ok(&db, &mut s, "GRANT SELECT ON ch_settled TO reader").await;
    act_as(&mut s, Some("maker"));
    ok(&db, &mut s, "DROP SETTLING TABLE ch").await;
    act_as(&mut s, Some("reader"));
    assert_eq!(ok(&db, &mut s, "SELECT * FROM ch_settled").await, 1);
    act_as(&mut s, Some("other"));
    ok(&db, &mut s, "DROP VIEW ch_settled").await;
}

/// A settled side its owner made again, with the view of both, is kept up and
/// dropped with the table as the first ones were. A view of another query is
/// left as it was written.
#[cfg(feature = "columnar")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_view_of_both_made_again_is_the_settling_tables() {
    let db = db().await;
    let mut s = session(&db);
    roles(&db, &mut s, &["maker", "reader"]).await;
    ok(&db, &mut s, "GRANT CREATE ON SCHEMA public TO maker").await;
    for (name, only, shown) in [("cq", "", 1), ("cr", " WHERE id > 1", 0)] {
        act_as(&mut s, Some("maker"));
        for sql in [
            format!("CREATE SETTLING TABLE {name} (id INT PRIMARY KEY, done BOOLEAN) SETTLE WHEN (done)"),
            format!("DROP TABLE {name}_settled CASCADE"),
            format!("CREATE TABLE {name}_settled (id INT, done BOOLEAN)"),
            format!("CREATE VIEW {name}_all AS SELECT id, done FROM {name} UNION ALL SELECT id, done FROM {name}_settled{only}"),
            format!("GRANT SELECT ON {name}_all TO reader"),
            format!("ALTER TABLE {name} ADD COLUMN n INT"),
            format!("INSERT INTO {name} VALUES (1, true, 3)"),
            format!("SETTLE TABLE {name}"),
        ] {
            ok(&db, &mut s, &sql).await;
        }
        assert_eq!(ok(&db, &mut s, &format!("SELECT n FROM {name}_settled WHERE n = 3")).await, 1);
        act_as(&mut s, Some("reader"));
        assert_eq!(ok(&db, &mut s, &format!("SELECT * FROM {name}_all")).await, shown);
        match only {
            "" => assert_eq!(ok(&db, &mut s, &format!("SELECT n FROM {name}_all WHERE n = 3")).await, 1),
            _ => drop(refused(&db, &mut s, &format!("SELECT n FROM {name}_all")).await),
        }
        act_as(&mut s, Some("maker"));
        ok(&db, &mut s, &format!("DROP SETTLING TABLE {name}")).await;
        let e = refused(&db, &mut s, &format!("SELECT * FROM {name}_all")).await;
        assert!(e.contains(&format!("{name}_all")), "{e}");
        // (Free again: the view is gone, and not only what it read.)
        ok(&db, &mut s, &format!("CREATE TABLE {name}_all (id INT)")).await;
    }
}

/// A settled side given another name frees its own, as a dropped one does:
/// the table and the view another role makes under the two names get no rows.
#[cfg(feature = "columnar")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_table_made_under_a_renamed_settled_sides_name_is_given_no_rows() {
    let db = db().await;
    let mut s = session(&db);
    roles(&db, &mut s, &["maker", "other"]).await;
    ok(&db, &mut s, "GRANT CREATE ON SCHEMA public TO maker, other").await;
    act_as(&mut s, Some("maker"));
    for sql in [
        "CREATE SETTLING TABLE ci (id INT PRIMARY KEY, done BOOLEAN) SETTLE WHEN (done)",
        "INSERT INTO ci VALUES (1, true)",
        "GRANT SELECT ON ci TO other",
        "ALTER TABLE ci_settled RENAME TO ci_old",
        "ALTER VIEW ci_all RENAME TO ci_both",
    ] {
        ok(&db, &mut s, sql).await;
    }
    act_as(&mut s, Some("other"));
    ok(&db, &mut s, "CREATE TABLE ci_settled (id INT, done BOOLEAN)").await;
    ok(&db, &mut s, "GRANT INSERT ON ci_settled TO maker").await;
    ok(&db, &mut s, "CREATE VIEW ci_all AS SELECT id FROM ci UNION ALL SELECT id FROM ci_settled").await;
    act_as(&mut s, Some("maker"));
    // (The side is known by its new name.)
    ok(&db, &mut s, "SETTLE TABLE ci").await;
    assert_eq!(ok(&db, &mut s, "SELECT * FROM ci").await, 0);
    assert_eq!(ok(&db, &mut s, "SELECT * FROM ci_old").await, 1);
    act_as(&mut s, Some("other"));
    assert_eq!(ok(&db, &mut s, "SELECT * FROM ci_settled").await, 0);
}

/// A table renamed to a name written in capitals, which is kept in small
/// letters, keeps its owner, grants and policies.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_table_renamed_to_a_name_in_capitals_keeps_its_owner() {
    let db = db().await;
    let mut s = session(&db);
    roles(&db, &mut s, &["maker", "reader"]).await;
    ok(&db, &mut s, "GRANT CREATE ON SCHEMA public TO maker").await;
    act_as(&mut s, Some("maker"));
    for sql in [
        "CREATE TABLE plain (id INT PRIMARY KEY)",
        "INSERT INTO plain VALUES (1), (2)",
        "ALTER TABLE plain ENABLE ROW LEVEL SECURITY",
        "CREATE POLICY one ON plain FOR SELECT TO reader USING (id = 1)",
        "GRANT SELECT ON plain TO reader",
        "ALTER TABLE plain RENAME TO NewName",
    ] {
        ok(&db, &mut s, sql).await;
    }
    assert_eq!(ok(&db, &mut s, "SELECT * FROM newname").await, 2);
    act_as(&mut s, Some("reader"));
    assert_eq!(ok(&db, &mut s, "SELECT * FROM newname").await, 1);
    act_as(&mut s, Some("maker"));
    ok(&db, &mut s, "DROP TABLE newname").await;
}

/// A settling table with capitals in its name is dropped and renamed in the
/// catalogue as any other: the next table of the name, another role's, has
/// none of its rows moved.
#[cfg(feature = "columnar")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_settling_table_is_followed_by_the_name_it_is_kept_under() {
    let db = db().await;
    let mut s = session(&db);
    roles(&db, &mut s, &["maker", "other"]).await;
    ok(&db, &mut s, "GRANT CREATE ON SCHEMA public TO maker, other").await;
    let ends: [&[&str]; 3] = [
        &["DROP TABLE \"Ca\" CASCADE"],
        &["BEGIN", "DROP TABLE \"Ca\" CASCADE", "COMMIT"],
        &["ALTER TABLE \"Ca\" RENAME TO \"Cb\"", "SETTLE TABLE \"Cb\"", "DROP SETTLING TABLE \"Cb\""],
    ];
    for end in ends {
        act_as(&mut s, Some("maker"));
        ok(&db, &mut s, "DROP TABLE IF EXISTS \"Ca_settled\"").await;
        ok(&db, &mut s, "CREATE SETTLING TABLE \"Ca\" (id INT PRIMARY KEY, done BOOLEAN) SETTLE WHEN (done)").await;
        for sql in end {
            ok(&db, &mut s, sql).await;
        }
        act_as(&mut s, Some("other"));
        ok(&db, &mut s, "CREATE TABLE \"Ca\" (id INT PRIMARY KEY, done BOOLEAN)").await;
        ok(&db, &mut s, "INSERT INTO \"Ca\" VALUES (1, true)").await;
        let e = refused(&db, &mut s, "SETTLE TABLE \"Ca\"").await;
        assert!(e.contains("not a settling table"), "{end:?}: {e}");
        ok(&db, &mut s, "DROP TABLE \"Ca\"").await;
    }
}

/// A settling table dropped in a block is one no longer: the next table of
/// its name, another role's, has none of its rows moved.
#[cfg(feature = "columnar")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_settling_table_dropped_in_a_block_settles_no_more() {
    let db = db().await;
    let mut s = session(&db);
    roles(&db, &mut s, &["maker", "other"]).await;
    ok(&db, &mut s, "GRANT CREATE ON SCHEMA public TO maker, other").await;
    act_as(&mut s, Some("maker"));
    ok(&db, &mut s, "CREATE SETTLING TABLE carts (id INT PRIMARY KEY, done BOOLEAN) SETTLE WHEN (done)").await;
    for sql in ["BEGIN", "DROP TABLE carts CASCADE", "ROLLBACK", "SETTLE TABLE carts", "BEGIN", "DROP TABLE carts CASCADE", "COMMIT"] {
        ok(&db, &mut s, sql).await;
    }
    act_as(&mut s, Some("other"));
    ok(&db, &mut s, "CREATE TABLE carts (id INT PRIMARY KEY, done BOOLEAN)").await;
    ok(&db, &mut s, "INSERT INTO carts VALUES (1, true)").await;
    assert!(refused(&db, &mut s, "SETTLE TABLE carts").await.contains("not a settling table"));
    super::declared_partition_statements::analytics::pass_now(&db).await;
    assert_eq!(ok(&db, &mut s, "SELECT * FROM carts").await, 1);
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
    let e = refused(&db, &mut s, "REVOKE EXECUTE ON FUNCTION ov FROM PUBLIC").await;
    assert!(e.contains("is not unique"), "{e}");
    ok(&db, &mut s, "REVOKE EXECUTE ON FUNCTION ov(int), ov(int, int) FROM PUBLIC").await;
    ok(&db, &mut s, "DROP FUNCTION ov(int)").await;
    act_as(&mut s, Some("app"));
    let e = refused(&db, &mut s, "SELECT ov(1, 2)").await;
    assert!(e.contains("permission denied"), "{e}");
}

/// Any role changed, renamed and dropped any sequence.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_renamed_sequence_keeps_its_owner_and_its_grants() {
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
    crate::core::statement_clock::session(true, async {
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
        // The key it names and the row it gives are no reads of the table.
        for set in ["a = 9", "a = excluded.a"] {
            ok(&db, &mut s, &format!("INSERT INTO sec (id, a) VALUES (1, 3) ON CONFLICT (id) DO UPDATE SET {set}")).await;
        }
        for set in ["a = sec.a + 1", "a = 9 WHERE sec.secret LIKE 'x%'", "a = (SELECT excluded.a FROM sec excluded LIMIT 1)"] {
            let sql = format!("INSERT INTO sec (id, a) VALUES (1, 3) ON CONFLICT (id) DO UPDATE SET {set}");
            let e = refused(&db, &mut s, &sql).await;
            assert!(e.contains("permission denied for table sec"), "{sql}: {e}");
        }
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
            let refused = super::feature_round_tests::q(&db, &mut s, "COMMENT ON COLUMN cr_t.id IS 'x'").await;
            assert!(refused.is_err_and(|e| e.contains("42501")));
            // The owner may, who is no superuser.
            for sql in [
                "RESET ROLE",
                "COMMENT ON TABLE cr_t IS 'x'",
                "ALTER TABLE cr_t OWNER TO cr_a",
                "SET ROLE cr_a",
                "COMMENT ON TABLE cr_t IS 'y'",
                "COMMENT ON COLUMN cr_t.id IS 'y'",
            ] {
                super::feature_round_tests::ok(&db, &mut s, sql).await;
            }
        }))
        .await;
}

/// The table a `SELECT … INTO` makes is its maker's however it is written
/// and whoever runs it for the role, and nobody else's.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_table_of_a_select_into_is_its_makers() {
    let db = db().await;
    let mut s = session(&db);
    roles(&db, &mut s, &["alice", "bob"]).await;
    ok(&db, &mut s, "GRANT CREATE ON SCHEMA public TO alice").await;
    act_as(&mut s, Some("alice"));
    ok(&db, &mut s, "CREATE TABLE src (id INT)").await;
    ok(&db, &mut s, "INSERT INTO src VALUES (1), (2)").await;
    for (made, sql) in [
        ("i1", "SELECT id INTO i1 FROM src"),
        ("i2", "/* a note */ select id into unlogged table public.i2 from src"),
        ("i3", "WITH x AS (SELECT id FROM src) SELECT id INTO i3 FROM x"),
        ("i4", "DO $$ BEGIN EXECUTE 'SELECT id INTO i4 FROM src'; END $$"),
        ("i5", "EXPLAIN ANALYZE SELECT id INTO i5 FROM src"),
    ] {
        act_as(&mut s, Some("alice"));
        ok(&db, &mut s, sql).await;
        assert_eq!(first_cell(&db, &mut s, &format!("SELECT count(*) FROM {made}")).await.as_deref(), Some("2"), "{sql}");
        let rows = crate::core::rql::privileges::load(&db, None).await.unwrap();
        assert_eq!(crate::core::rql::privileges::owner_of(&rows, made), Some("alice"), "{sql}");
        act_as(&mut s, Some("bob"));
        refused(&db, &mut s, &format!("SELECT * FROM {made}")).await;
        refused(&db, &mut s, &format!("SELECT id INTO by_bob FROM {made}")).await;
        act_as(&mut s, Some("alice"));
        ok(&db, &mut s, &format!("DROP TABLE {made}")).await;
    }
    assert!(!db.has_table("by_bob"));
    // A role that may not create a table does not make one so.
    act_as(&mut s, None);
    ok(&db, &mut s, "GRANT SELECT ON src TO bob").await;
    ok(&db, &mut s, "REVOKE CREATE ON SCHEMA public FROM PUBLIC").await;
    act_as(&mut s, Some("bob"));
    let e = refused(&db, &mut s, "SELECT id INTO by_bob FROM src").await;
    assert!(e.contains("42501"), "{e}");
    assert!(!db.has_table("by_bob"));
    // Every front end reads its statement so, before it asks what it is: in
    // a block, one that makes a table is undone with it.
    assert_eq!(db.stored_names_in("SELECT 1 a INTO t").as_deref(), Some("CREATE TABLE t AS SELECT 1 a"));
}

/// Two underscores before its name do not open a role's table: only the
/// engine's own relations are not asked for (`privileges::engine_relation`).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_table_named_with_underscores_is_its_owners() {
    let db = db().await;
    let mut s = session(&db);
    roles(&db, &mut s, &["alice", "bob"]).await;
    ok(&db, &mut s, "GRANT CREATE ON SCHEMA public TO alice, bob").await;
    act_as(&mut s, Some("alice"));
    ok(&db, &mut s, "CREATE TABLE __mine (id INT PRIMARY KEY, n INT)").await;
    ok(&db, &mut s, "INSERT INTO __mine VALUES (1, 1)").await;
    ok(&db, &mut s, "CREATE TEMP TABLE tmp (id INT)").await;
    ok(&db, &mut s, "INSERT INTO tmp SELECT id FROM __mine").await;
    ok(&db, &mut s, "WITH c AS (SELECT id FROM __mine) SELECT * FROM c JOIN tmp ON tmp.id = c.id").await;
    ok(&db, &mut s, "SELECT relname FROM pg_class WHERE relkind = 'r'").await;
    ok(&db, &mut s, "EXPLAIN (FORMAT JSON) SELECT * FROM tmp").await;
    let held = s.state.temp_tables[0].real.clone();
    act_as(&mut s, Some("bob"));
    // Another's session: it holds none of the first one's temporary tables.
    let temps = std::mem::take(&mut s.state.temp_tables);
    let session = s.state.temp_session;
    s.state.temp_session = !session;
    for sql in [
        "SELECT * FROM __mine".to_string(),
        "INSERT INTO __mine VALUES (2, 2)".to_string(),
        "UPDATE __mine SET n = 2".to_string(),
        "DELETE FROM __mine".to_string(),
        "CREATE TABLE copied AS SELECT * FROM __mine".to_string(),
        "CREATE MATERIALIZED VIEW seen AS SELECT * FROM __mine".to_string(),
        "SELECT (SELECT max(n) FROM __mine)".to_string(),
        format!("SELECT * FROM {held}"),
        format!("INSERT INTO {held} VALUES (3)"),
    ] {
        let e = refused(&db, &mut s, &sql).await;
        assert!(e.contains("42501"), "{sql}: {e}");
    }
    s.state.temp_tables = temps;
    s.state.temp_session = session;
    act_as(&mut s, Some("alice"));
    ok(&db, &mut s, "GRANT SELECT ON ALL TABLES IN SCHEMA public TO bob").await;
    let listed = "SELECT count(*) FROM pg_class WHERE relname = '__mine'";
    assert_eq!(first_cell(&db, &mut s, listed).await.as_deref(), Some("1"));
    act_as(&mut s, Some("bob"));
    assert_eq!(first_cell(&db, &mut s, "SELECT n FROM __mine").await.as_deref(), Some("1"));
    refused(&db, &mut s, "DELETE FROM __mine").await;
}

/// A sequence is read by who may: its own grants for one `CREATE SEQUENCE`
/// made, its table's owner's and readers' for a SERIAL column's, and whoever
/// was granted either.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_sequence_is_read_by_who_was_granted_it() {
    let db = db().await;
    let mut s = session(&db);
    roles(&db, &mut s, &["alice", "bob", "carol"]).await;
    ok(&db, &mut s, "GRANT CREATE ON SCHEMA public TO alice, bob, carol").await;
    act_as(&mut s, Some("alice"));
    ok(&db, &mut s, "CREATE SEQUENCE own_seq START 7").await;
    ok(&db, &mut s, "CREATE TABLE kk (id SERIAL PRIMARY KEY, v INT)").await;
    ok(&db, &mut s, "INSERT INTO kk (v) VALUES (1), (2)").await;
    ok(&db, &mut s, "SELECT nextval('own_seq')").await;
    let read = |name: &str| format!("SELECT last_value FROM {name}");
    for (name, value) in [("own_seq", "7"), ("kk_id_seq", "2")] {
        act_as(&mut s, Some("bob"));
        for sql in [read(name), format!("SELECT (SELECT last_value FROM {name})"), format!("CREATE TABLE took AS SELECT * FROM {name}")] {
            let e = refused(&db, &mut s, &sql).await;
            assert!(e.contains("42501") && e.contains(&format!("permission denied for sequence {name}")), "{sql}: {e}");
        }
        act_as(&mut s, Some("alice"));
        assert_eq!(first_cell(&db, &mut s, &read(name)).await.as_deref(), Some(value));
        // Its owner's to give, a column's as well.
        ok(&db, &mut s, &format!("GRANT SELECT ON SEQUENCE {name} TO bob")).await;
        act_as(&mut s, Some("bob"));
        assert_eq!(first_cell(&db, &mut s, &read(name)).await.as_deref(), Some(value));
        refused(&db, &mut s, &format!("SELECT nextval('{name}')")).await;
    }
    act_as(&mut s, Some("alice"));
    ok(&db, &mut s, "GRANT USAGE ON ALL SEQUENCES IN SCHEMA public TO bob").await;
    act_as(&mut s, Some("bob"));
    assert_eq!(first_cell(&db, &mut s, "SELECT nextval('kk_id_seq')").await.as_deref(), Some("3"));
    refused(&db, &mut s, "SELECT setval('kk_id_seq', 1)").await;
    act_as(&mut s, None);
    let owner = "SELECT pg_get_userbyid(relowner) FROM pg_class WHERE relname = 'kk_id_seq'";
    assert_eq!(first_cell(&db, &mut s, owner).await.as_deref(), Some("alice"));
    // Its grants go with its table, and with a rename of it.
    act_as(&mut s, Some("alice"));
    ok(&db, &mut s, "ALTER TABLE kk RENAME TO mm").await;
    act_as(&mut s, Some("bob"));
    ok(&db, &mut s, "SELECT nextval('mm_id_seq')").await;
    act_as(&mut s, Some("alice"));
    ok(&db, &mut s, "DROP TABLE mm").await;
    act_as(&mut s, Some("carol"));
    ok(&db, &mut s, "CREATE TABLE mm (id SERIAL PRIMARY KEY, v INT)").await;
    ok(&db, &mut s, "INSERT INTO mm (v) VALUES (1)").await;
    act_as(&mut s, Some("bob"));
    refused(&db, &mut s, "SELECT nextval('mm_id_seq')").await;
    refused(&db, &mut s, &read("mm_id_seq")).await;
}

/// An index is changed by its table's owner alone, and so is a table by the
/// `ALTER`s that are run as statements the engine writes.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_index_is_its_tables_owners_to_change() {
    let db = db().await;
    let mut s = session(&db);
    roles(&db, &mut s, &["alice", "bob"]).await;
    ok(&db, &mut s, "GRANT CREATE ON SCHEMA public TO alice, bob").await;
    act_as(&mut s, Some("alice"));
    for sql in [
        "CREATE TABLE kk (id INT PRIMARY KEY, v INT NOT NULL)",
        "CREATE INDEX kk_v ON kk (v)",
        "CREATE UNIQUE INDEX kk_u ON kk (v)",
        "CREATE TABLE pp (id INT, v INT) PARTITION BY LIST (id)",
        "CREATE TABLE pp1 PARTITION OF pp FOR VALUES IN (1)",
        "CREATE INDEX pp_v ON pp (v)",
    ] {
        ok(&db, &mut s, sql).await;
    }
    act_as(&mut s, Some("bob"));
    for sql in [
        "DROP INDEX kk_v",
        "DROP INDEX IF EXISTS public.kk_v",
        "DROP INDEX pp_v",
        "ALTER INDEX kk_v RENAME TO mine",
        "DO $$ BEGIN DROP INDEX kk_v; END $$",
        "ALTER TABLE kk ADD COLUMN c BIGSERIAL",
        "ALTER TABLE kk ADD CONSTRAINT kk_c UNIQUE USING INDEX kk_u",
    ] {
        let e = refused(&db, &mut s, sql).await;
        assert!(e.contains("42501") && e.contains("must be owner of"), "{sql}: {e}");
    }
    ok(&db, &mut s, "DROP INDEX IF EXISTS not_there").await;
    ok(&db, &mut s, "CREATE TEMP TABLE tmp (a INT)").await;
    ok(&db, &mut s, "CREATE INDEX tmp_a ON tmp (a)").await;
    ok(&db, &mut s, "DROP INDEX tmp_a").await;
    act_as(&mut s, Some("alice"));
    for sql in [
        "ALTER INDEX kk_v RENAME TO kk_w",
        "DROP INDEX kk_w",
        "DROP INDEX pp_v",
        "ALTER TABLE kk ADD CONSTRAINT kk_c UNIQUE USING INDEX kk_u",
        "ALTER TABLE kk ADD COLUMN c BIGSERIAL",
        // Made for its column, the sequence is the table's owner's.
        "SELECT nextval('kk_c_seq')",
    ] {
        ok(&db, &mut s, sql).await;
    }
}

/// Two tables may each have an index of one name over a path: it is dropped
/// by a role that owns both. Mutation: asked of the first table alone, the
/// answer went by which was found first.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_index_name_of_two_tables_is_asked_of_both() {
    let db = db().await;
    let mut s = session(&db);
    roles(&db, &mut s, &["alice", "bob"]).await;
    ok(&db, &mut s, "GRANT CREATE ON SCHEMA public TO alice, bob").await;
    for (role, table) in [("alice", "ta"), ("bob", "tb")] {
        act_as(&mut s, Some(role));
        ok(&db, &mut s, &format!("CREATE TABLE {table} (id INT PRIMARY KEY, v INT, doc JSONB)")).await;
        ok(&db, &mut s, &format!("CREATE INDEX same ON {table} ((doc->>'a'))")).await;
    }
    act_as(&mut s, Some("alice"));
    ok(&db, &mut s, "CREATE INDEX plain ON ta (v)").await;
    act_as(&mut s, Some("bob"));
    ok(&db, &mut s, "CREATE INDEX plain ON tb ((doc->>'b'))").await;
    for role in ["alice", "bob"] {
        act_as(&mut s, Some(role));
        for index in ["same", "plain"] {
            let e = refused(&db, &mut s, &format!("DROP INDEX {index}")).await;
            assert!(e.contains("42501") && e.contains(&format!("must be owner of index {index}")), "{role}: {index}: {e}");
        }
    }
    let held = |table: &str| {
        let view = db.schema_view(table).unwrap();
        let schema = view.schema();
        let secondary = schema.secondary_indexes.iter().filter(|i| !i.is_deleted).map(|i| i.name.as_str());
        let paths = schema.path_indexes.iter().filter(|i| !i.is_deleted).map(|i| i.name.as_str());
        secondary.chain(paths).filter(|name| ["same", "plain"].contains(name)).count()
    };
    assert_eq!((held("ta"), held("tb")), (2, 2));
}

/// A sequence is changed and dropped by its owner, who keeps it under
/// another name, and is tied to no table of another's.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_sequence_is_its_owners_to_change() {
    let db = db().await;
    let mut s = session(&db);
    roles(&db, &mut s, &["alice", "bob"]).await;
    ok(&db, &mut s, "GRANT CREATE ON SCHEMA public TO alice, bob").await;
    act_as(&mut s, Some("alice"));
    ok(&db, &mut s, "CREATE SEQUENCE sq").await;
    ok(&db, &mut s, "CREATE TABLE kk (id INT)").await;
    act_as(&mut s, Some("bob"));
    ok(&db, &mut s, "CREATE SEQUENCE own").await;
    for sql in [
        "ALTER SEQUENCE sq RESTART WITH 5",
        "ALTER SEQUENCE sq RENAME TO taken",
        "DROP SEQUENCE sq",
        "DROP SEQUENCE own, sq",
        "DO $$ BEGIN DROP SEQUENCE sq; END $$",
    ] {
        let e = refused(&db, &mut s, sql).await;
        assert!(e.contains("42501") && e.contains("must be owner of sequence sq"), "{sql}: {e}");
    }
    for sql in ["CREATE SEQUENCE tied OWNED BY kk.id", "ALTER SEQUENCE own OWNED BY kk.id"] {
        let e = refused(&db, &mut s, sql).await;
        assert!(e.contains("55000") && e.contains("must have same owner"), "{sql}: {e}");
    }
    ok(&db, &mut s, "ALTER SEQUENCE own RENAME TO owned").await;
    ok(&db, &mut s, "SELECT nextval('owned')").await;
    ok(&db, &mut s, "DROP SEQUENCE IF EXISTS owned, not_there").await;
    act_as(&mut s, Some("alice"));
    ok(&db, &mut s, "ALTER SEQUENCE sq OWNED BY kk.id").await;
    // Dropped with its table, it leaves no owner to one made later.
    ok(&db, &mut s, "DROP TABLE kk").await;
    act_as(&mut s, Some("bob"));
    ok(&db, &mut s, "CREATE SEQUENCE sq").await;
    ok(&db, &mut s, "SELECT nextval('sq')").await;
}

/// What a new table takes from another's is asked for: SELECT to copy its
/// columns, REFERENCES to hold its rows with a foreign key.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_table_made_after_anothers_needs_its_rights() {
    let db = db().await;
    let mut s = session(&db);
    roles(&db, &mut s, &["alice", "bob"]).await;
    ok(&db, &mut s, "GRANT CREATE ON SCHEMA public TO alice, bob").await;
    act_as(&mut s, Some("alice"));
    ok(&db, &mut s, "CREATE TABLE kk (id INT PRIMARY KEY, secret TEXT)").await;
    act_as(&mut s, Some("bob"));
    ok(&db, &mut s, "CREATE TABLE own (id INT PRIMARY KEY, k INT, up INT REFERENCES own (id))").await;
    let copies = ["CREATE TABLE alike (LIKE kk)", "CREATE TABLE alike (x INT, LIKE public.kk INCLUDING ALL)"];
    let holds = [
        "CREATE TABLE held (k INT REFERENCES kk (id))",
        "CREATE TABLE held (k INT, FOREIGN KEY (k) REFERENCES public.kk (id))",
        "ALTER TABLE own ADD CONSTRAINT own_k FOREIGN KEY (k) REFERENCES kk (id)",
        "CREATE TABLE held (k INT REFERENCES KK (id))",
        "DO $$ BEGIN CREATE TABLE held (k INT REFERENCES Public.KK (id)); END $$",
    ];
    for sql in copies.iter().chain(&holds) {
        let e = refused(&db, &mut s, sql).await;
        assert!(e.contains("42501") && e.contains("permission denied for table kk"), "{sql}: {e}");
    }
    act_as(&mut s, Some("alice"));
    ok(&db, &mut s, "GRANT SELECT ON kk TO bob").await;
    act_as(&mut s, Some("bob"));
    ok(&db, &mut s, copies[0]).await;
    refused(&db, &mut s, holds[0]).await;
    act_as(&mut s, Some("alice"));
    ok(&db, &mut s, "GRANT REFERENCES ON kk TO bob").await;
    act_as(&mut s, Some("bob"));
    ok(&db, &mut s, holds[0]).await;
    ok(&db, &mut s, holds[2]).await;
    ok(&db, &mut s, "CREATE TEMP TABLE tmp (id INT)").await;
    ok(&db, &mut s, "CREATE TABLE from_tmp (LIKE tmp)").await;
    // What is there already takes nothing from another's table.
    act_as(&mut s, Some("alice"));
    ok(&db, &mut s, "REVOKE ALL ON kk FROM bob").await;
    act_as(&mut s, Some("bob"));
    ok(&db, &mut s, "CREATE TABLE IF NOT EXISTS held (k INT REFERENCES kk (id))").await;
    ok(&db, &mut s, "CREATE TABLE IF NOT EXISTS alike (LIKE kk)").await;
    refused(&db, &mut s, "CREATE TABLE IF NOT EXISTS held_too (k INT REFERENCES kk (id))").await;
    refused(&db, &mut s, "CREATE TABLE IF NOT EXISTS alike_too (LIKE kk)").await;
    refused(&db, &mut s, "CREATE TEMP TABLE IF NOT EXISTS alike (LIKE kk)").await;
}

/// Written with capitals and no quotes, a table is its maker's under the name
/// it is kept by, in a block and a routine's body too.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_table_named_with_capitals_is_its_makers() {
    let db = db().await;
    let mut s = session(&db);
    roles(&db, &mut s, &["alice", "bob"]).await;
    ok(&db, &mut s, "GRANT CREATE ON SCHEMA public TO alice, bob").await;
    act_as(&mut s, Some("alice"));
    for sql in [
        "CREATE TABLE Own (Id INT PRIMARY KEY)",
        "INSERT INTO Own VALUES (1)",
        "ALTER TABLE Own ADD COLUMN b INT",
        "CREATE VIEW Seen AS SELECT Id FROM Own",
        "SELECT * FROM Seen",
        "CREATE MATERIALIZED VIEW Kept AS SELECT Id FROM Own",
        "REFRESH MATERIALIZED VIEW Kept",
        "DO $$ BEGIN CREATE TABLE Made (Id INT REFERENCES Own (Id)); ALTER TABLE Own ADD COLUMN c INT; END $$",
        "INSERT INTO made VALUES (1)",
        "BEGIN",
        "CREATE VIEW In_Block AS SELECT Id FROM Own",
        "ALTER TABLE Made ADD COLUMN d INT",
        "DROP TABLE Made",
        "COMMIT",
        "SELECT * FROM in_block",
        // Its query names another view with a capital.
        "CREATE VIEW Twice AS SELECT S.Id FROM Seen S",
        "SELECT * FROM Twice",
    ] {
        ok(&db, &mut s, sql).await;
    }
    act_as(&mut s, Some("bob"));
    // (A view's owner is asked when it is read, as in PostgreSQL.)
    ok(&db, &mut s, "CREATE VIEW Mine AS SELECT Id FROM Own").await;
    for sql in ["ALTER TABLE Own ADD COLUMN e INT", "DO $$ BEGIN DROP TABLE Own; END $$", "SELECT * FROM Mine", "DROP VIEW Seen"] {
        let e = refused(&db, &mut s, sql).await;
        assert!(e.contains("42501"), "{sql}: {e}");
    }
}

/// The sequence an `ADD COLUMN … SERIAL` made through 1.2.9 has no owner: it
/// is its table's owner's to call, and is given that one.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_added_columns_sequence_without_an_owner_is_its_tables() {
    use crate::core::rql::privileges;
    let db = db().await;
    let mut s = session(&db);
    roles(&db, &mut s, &["alice", "bob"]).await;
    ok(&db, &mut s, "GRANT CREATE ON SCHEMA public TO alice, bob").await;
    act_as(&mut s, Some("alice"));
    ok(&db, &mut s, "CREATE TABLE kk (id INT)").await;
    ok(&db, &mut s, "ALTER TABLE kk ADD COLUMN c BIGSERIAL").await;
    privileges::delete_where(&db, "relation = 'kk_c_seq'", None).await.unwrap();
    assert_eq!(privileges::owner_of(&privileges::load(&db, None).await.unwrap(), "kk_c_seq"), None);
    ok(&db, &mut s, "SELECT nextval('kk_c_seq')").await;
    act_as(&mut s, Some("bob"));
    refused(&db, &mut s, "SELECT nextval('kk_c_seq')").await;
    privileges::assign_owners(&db, "rasterized").await.unwrap();
    assert_eq!(privileges::owner_of(&privileges::load(&db, None).await.unwrap(), "kk_c_seq"), Some("alice"));
}

/// A PL/pgSQL body's `INTO` names variables behind a `WITH` too.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_bodys_select_into_behind_a_with_makes_no_table() {
    let db = db().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE src (id INT)").await;
    ok(&db, &mut s, "INSERT INTO src VALUES (1), (2)").await;
    let body = "DO $$ DECLARE r INT; BEGIN WITH x AS (SELECT id FROM src) SELECT max(id) INTO r FROM x; INSERT INTO src VALUES (r + 10); END $$";
    ok(&db, &mut s, body).await;
    assert!(!db.has_table("r"));
    assert_eq!(first_cell(&db, &mut s, "SELECT max(id) FROM src").await.as_deref(), Some("12"));
}

/// Every spelling of a write asks for the right to it: a verb is a whole
/// word, a WITH holds queries and changes of rows alone, and a TRUNCATE is
/// read as it runs.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_write_is_asked_for_however_it_is_spelled() {
    let db = db().await;
    let mut s = session(&db);
    roles(&db, &mut s, &["nobody_r", "reader_r", "writer_r"]).await;
    for sql in [
        "CREATE TABLE sec (id INT PRIMARY KEY, v INT)",
        "INSERT INTO sec VALUES (1, 10), (2, 20)",
        "CREATE TABLE oth (id INT PRIMARY KEY, v INT)",
        "CREATE TABLE par (id INT PRIMARY KEY)",
        "CREATE TABLE chi (id INT PRIMARY KEY, p INT REFERENCES par (id))",
        "INSERT INTO par VALUES (1)",
        "INSERT INTO chi VALUES (1, 1)",
        "GRANT SELECT ON sec TO reader_r",
        "GRANT ALL ON oth TO nobody_r",
        "GRANT ALL ON oth TO reader_r",
        "GRANT ALL ON par TO nobody_r",
        "GRANT ALL ON par TO reader_r",
        "GRANT SELECT, INSERT, UPDATE, DELETE, TRUNCATE ON sec TO writer_r",
        "GRANT TRUNCATE ON oth TO writer_r",
    ] {
        ok(&db, &mut s, sql).await;
    }
    let mut wrong = Vec::new();
    for role in ["nobody_r", "reader_r"] {
        for sql in [
            "UPDATEX sec SET v = 0",
            "UPDATEX sec SET v = v RETURNING *",
            "DELETE FROMX sec",
            "INSERT INTOX sec VALUES (3, 3)",
            "DROP TABLEX sec",
            "ALTER TABLEX sec ADD COLUMN z INT",
            "EXPLAIN ANALYZE UPDATEX sec SET v = 0",
            "WITH q AS (UPDATEX sec SET v = 0) SELECT 1",
            "WITH q AS (TRUNCATE sec) SELECT 1",
            "WITH q AS (TRUNCATE TABLE sec) SELECT 1",
            "WITH q AS (DROP TABLE sec) SELECT 1",
            "WITH q AS (ALTER TABLE sec ADD COLUMN z INT) SELECT 1",
            "WITH q AS (SELECT 1) TRUNCATE sec",
            "WITH q AS (SELECT 1) DROP TABLE sec",
            "EXPLAIN ANALYZE WITH q AS (TRUNCATE sec) SELECT 1",
            "WITH q AS (DELETE FROM sec RETURNING id) SELECT * FROM q",
            "WITH q AS ( DELETE FROM sec RETURNING id) SELECT * FROM q",
            "WITH q AS (UPDATE sec SET v = 0 RETURNING id) SELECT * FROM q",
            "WITH q AS (INSERT INTO sec VALUES (9, 9) RETURNING id) SELECT * FROM q",
            "EXPLAIN ANALYZE WITH q AS (DELETE FROM sec RETURNING id) SELECT * FROM q",
            "WITH q AS (SELECT 1)DELETE FROM sec",
            "WITH q AS (SELECT 1)UPDATE sec SET v = 0",
            "WITH q AS (SELECT 1)INSERT INTO sec VALUES (9, 9)",
            "TRUNCATE sec",
            "TRUNCATE oth,sec",
            "TRUNCATE sec,oth",
            "TRUNCATE TABLE sec*",
            "TRUNCATE ONLY sec",
            "TRUNCATE par CASCADE",
        ] {
            act_as(&mut s, Some(role));
            let e = refused(&db, &mut s, sql).await;
            // A word that is no verb is a syntax error; under EXPLAIN it
            // carries the executor's own code.
            let no_verb = e.contains("0A000") && e.contains("syntax error or unsupported query");
            if !(e.contains("42501") || e.contains("42601") || no_verb) {
                wrong.push(format!("{role}: {sql}: {e}"));
            }
            act_as(&mut s, None);
            let kept = first_cell(&db, &mut s, "SELECT count(*) || ':' || sum(v) FROM sec").await;
            assert_eq!(kept.as_deref(), Some("2:30"), "{role}: {sql}");
            assert_eq!(first_cell(&db, &mut s, "SELECT count(*) FROM chi").await.as_deref(), Some("1"), "{role}: {sql}");
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
    // With the rights, the same forms run.
    act_as(&mut s, Some("writer_r"));
    for sql in [
        "WITH q AS (UPDATE sec SET v = 11 WHERE id = 1 RETURNING id) SELECT * FROM q",
        "WITH q AS (SELECT 1)UPDATE sec SET v = 12 WHERE id = 1",
        "WITH q AS (DELETE FROM sec WHERE id = 2 RETURNING id) SELECT * FROM q",
        "WITH q AS (SELECT 1)DELETE FROM sec WHERE id = 1",
        "WITH q AS (INSERT INTO sec VALUES (5, 5) RETURNING id) SELECT * FROM q",
        "TRUNCATE oth,sec",
    ] {
        ok(&db, &mut s, sql).await;
    }
    assert_eq!(first_cell(&db, &mut s, "SELECT count(*) FROM sec").await.as_deref(), Some("0"));
    // A CREATE TABLE AS keeps its WITH, and asks for CREATE as any does.
    act_as(&mut s, None);
    ok(&db, &mut s, "GRANT CREATE ON SCHEMA public TO writer_r").await;
    act_as(&mut s, Some("writer_r"));
    ok(&db, &mut s, "CREATE TABLE made AS WITH q AS (SELECT id FROM sec) SELECT id FROM q").await;
}

/// Breaks when a grant left behind by an earlier sequence of the name holds
/// for the one an `ADD COLUMN … SERIAL` makes.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_new_serials_sequence_has_no_older_grants() {
    use crate::core::rql::{executor, lexer_s1::recognize_query_purpose};
    let db = db().await;
    let mut s = session(&db);
    roles(&db, &mut s, &["maker_r", "other_r"]).await;
    ok(&db, &mut s, "GRANT CREATE ON SCHEMA public TO maker_r").await;
    let left = "INSERT INTO __rdb_acl (id, relation, grantee, privilege, grantor, grantable) \
        VALUES ('left behind', 'st_z_seq', 'other_r', 'UPDATE', 'rasterized', false)";
    let out = executor::execute(recognize_query_purpose(left).unwrap(), db.clone()).await;
    assert!(out.first().is_some_and(|b| *b != 3), "{}", String::from_utf8_lossy(&out));
    act_as(&mut s, Some("maker_r"));
    ok(&db, &mut s, "CREATE TABLE st (v INT)").await;
    ok(&db, &mut s, "ALTER TABLE st ADD COLUMN z SERIAL").await;
    ok(&db, &mut s, "INSERT INTO st (v) VALUES (1)").await;
    act_as(&mut s, Some("other_r"));
    for sql in ["SELECT nextval('st_z_seq')", "SELECT setval('st_z_seq', 90)"] {
        let e = refused(&db, &mut s, sql).await;
        assert!(e.contains("42501"), "{sql}: {e}");
    }
}

/// What is done to a table, its indexes, triggers and sequences, and to a
/// function, is its owner's, whichever statement does it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_object_is_changed_by_its_owner_alone() {
    let db = db().await;
    let mut s = session(&db);
    roles(&db, &mut s, &["other_r", "owner_r"]).await;
    ok(&db, &mut s, "GRANT CREATE ON SCHEMA public TO other_r").await;
    ok(&db, &mut s, "GRANT CREATE ON SCHEMA public TO owner_r").await;
    act_as(&mut s, Some("owner_r"));
    for sql in [
        "CREATE TABLE sec (id INT PRIMARY KEY, v INT)",
        "INSERT INTO sec VALUES (1, 10), (2, 20)",
        "CREATE INDEX sec_v_idx ON sec (v)",
        "CREATE UNIQUE INDEX sec_uq ON sec (v)",
        "CREATE SEQUENCE sec_seq",
        "CREATE TABLE __notes (id INT PRIMARY KEY)",
        "CREATE FUNCTION theirs() RETURNS int LANGUAGE sql AS 'SELECT 1'",
        "CREATE TYPE mood AS ENUM ('a')",
    ] {
        ok(&db, &mut s, sql).await;
    }
    act_as(&mut s, Some("other_r"));
    ok(&db, &mut s, "CREATE FUNCTION mine() RETURNS int LANGUAGE sql AS 'SELECT 1'").await;
    ok(&db, &mut s, "CREATE FUNCTION fires() RETURNS trigger LANGUAGE plpgsql AS 'BEGIN RETURN NEW; END'").await;
    // A quoted name that reads as a DELETE is a name: nothing of `sec` is
    // asked for or gone (the count below).
    let named = "WITH \"x\tAS\t(DELETE\tFROM\tsec\tRETURNING\tid),\ty\" AS (SELECT 1) SELECT 1";
    assert_eq!(first_cell(&db, &mut s, named).await.as_deref(), Some("1"));
    for sql in [
        "WITH x AS (DELETE FROM sec RETURNING id), y AS (SELECT 1) SELECT 1",
        "ALTER TABLE sec ADD COLUMN z SERIAL",
        "ALTER TABLE /**/sec ADD COLUMN z SERIAL",
        "ALTER TABLE sec DROP COLUMN v, ADD CONSTRAINT c UNIQUE USING INDEX sec_uq",
        "ALTER TABLE IF x sec DROP COLUMN v",
        "CREATE TRIGGER on AFTER INSERT ON sec FOR EACH ROW EXECUTE FUNCTION fires()",
        "CREATE OR REPLACE FUNCTION public . theirs() RETURNS int LANGUAGE sql AS 'SELECT 2'",
        "DROP FUNCTION mine(), theirs()",
        "DROP TYPE mood",
        "DROP INDEX sec_v_idx",
        "DROP INDEX\"sec_v_idx\"",
        "ALTER INDEX sec_v_idx RENAME TO x",
        "CREATE INDEX\"i\" ON sec (v)",
        "ALTER SEQUENCE sec_seq RESTART WITH 1",
        "DROP SEQUENCE sec_seq CASCADE",
        "SELECT * FROM __notes",
        "INSERT INTO __notes VALUES (1)",
    ] {
        let e = refused(&db, &mut s, sql).await;
        assert!(e.contains("42501") || e.contains("42601") || e.contains("0A000"), "{sql}: {e}");
    }
    for sql in ["VACUUM sec", "VACUUM FULL sec", "VACUUM FULL"] {
        let said = notices(&db, &mut s, sql).await;
        assert!(said.iter().any(|n| n.contains("permission denied to vacuum \"sec\", skipping it")), "{sql}: {said:?}");
    }
    act_as(&mut s, None);
    assert_eq!(first_cell(&db, &mut s, "SELECT count(*) || ':' || sum(v) FROM sec").await.as_deref(), Some("2:30"));
    // Its owner may do each.
    act_as(&mut s, Some("owner_r"));
    for sql in [
        "ALTER TABLE sec ADD COLUMN z SERIAL",
        "CREATE OR REPLACE FUNCTION public . theirs() RETURNS int LANGUAGE sql AS 'SELECT 2'",
        "ALTER INDEX sec_v_idx RENAME TO sec_v2_idx",
        "DROP INDEX sec_v2_idx",
        "ALTER TABLE sec ADD CONSTRAINT c UNIQUE USING INDEX sec_uq",
        "ALTER SEQUENCE sec_seq RESTART WITH 5",
        "ALTER SEQUENCE sec_seq RENAME TO sec_seq2",
        "DROP SEQUENCE sec_seq2",
        "VACUUM FULL sec",
        "SELECT * FROM __notes",
        "DROP FUNCTION theirs()",
        "DROP TYPE mood",
    ] {
        ok(&db, &mut s, sql).await;
    }
}

/// A write asks for SELECT on what it reads of its target, and an INSERT for
/// UPDATE where it updates.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_write_asks_for_what_it_reads() {
    let db = db().await;
    let mut s = session(&db);
    roles(&db, &mut s, &["adds_r", "blind_r", "part_r", "temp_r"]).await;
    for sql in [
        "CREATE TABLE sec (id INT PRIMARY KEY, v INT)",
        "INSERT INTO sec VALUES (1, 10), (2, 20)",
        "GRANT INSERT ON sec TO adds_r",
        "GRANT INSERT, UPDATE, DELETE ON sec TO blind_r",
        "GRANT UPDATE ON sec TO part_r",
        "GRANT SELECT (id) ON sec TO part_r",
        "GRANT SELECT ON sec TO temp_r",
    ] {
        ok(&db, &mut s, sql).await;
    }
    act_as(&mut s, Some("adds_r"));
    ok(&db, &mut s, "INSERT INTO sec VALUES (3, 30)").await;
    // The row it gives back and the key it names are reads.
    for sql in [
        "INSERT INTO sec (id, v) VALUES (1, 0) ON CONFLICT (id) DO UPDATE SET v = 0",
        "INSERT INTO sec (id, v) VALUES (4, 0) ON CONFLICT (id) DO NOTHING",
        "INSERT INTO sec (id, v) VALUES (4, 0) RETURNING id",
    ] {
        let e = refused(&db, &mut s, sql).await;
        assert!(e.contains("42501"), "{sql}: {e}");
    }
    ok(&db, &mut s, "INSERT INTO sec (id, v) VALUES (4, 0) ON CONFLICT DO NOTHING").await;
    act_as(&mut s, Some("blind_r"));
    for sql in [
        "UPDATE sec SET v = v RETURNING *",
        "UPDATE sec SET v = 1 WHERE v > 5",
        "DELETE FROM sec RETURNING *",
        "INSERT INTO sec (id, v) VALUES (1, 0) ON CONFLICT (id) DO UPDATE SET v = 0 RETURNING *",
    ] {
        let e = refused(&db, &mut s, sql).await;
        assert!(e.contains("42501"), "{sql}: {e}");
    }
    // The key it names and the values it reads are asked for too.
    let upsert = "INSERT INTO sec (id, v) VALUES (1, 11) ON CONFLICT (id) DO UPDATE SET v = excluded.v";
    let e = refused(&db, &mut s, upsert).await;
    assert!(e.contains("42501"), "{e}");
    ok(&db, &mut s, "UPDATE sec SET v = 7").await;
    act_as(&mut s, None);
    ok(&db, &mut s, "GRANT SELECT (id, v) ON sec TO blind_r").await;
    act_as(&mut s, Some("blind_r"));
    ok(&db, &mut s, upsert).await;
    act_as(&mut s, Some("part_r"));
    ok(&db, &mut s, "UPDATE sec SET v = 8 WHERE id = 1 RETURNING id").await;
    let e = refused(&db, &mut s, "UPDATE sec SET v = 8 WHERE id = 1 RETURNING v").await;
    assert!(e.contains("42501"), "{e}");
    // A temporary table needs no CREATE on the schema, with a WITH or without.
    act_as(&mut s, None);
    ok(&db, &mut s, "REVOKE CREATE ON SCHEMA public FROM PUBLIC").await;
    act_as(&mut s, Some("temp_r"));
    ok(&db, &mut s, "CREATE TEMP TABLE x AS WITH q AS (SELECT id FROM sec) SELECT id FROM q").await;
    let e = refused(&db, &mut s, "CREATE TABLE y AS WITH q AS (SELECT id FROM sec) SELECT id FROM q").await;
    assert!(e.contains("42501"), "{e}");
}

/// A LOCK asks for a right that fits its mode: SELECT for the weakest, INSERT
/// for those an INSERT takes, and one to change the table for the others.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_lock_asks_for_a_right_that_fits_its_mode() {
    let db = db().await;
    let mut s = session(&db);
    roles(&db, &mut s, &["none_r", "reads_r", "adds_r", "sets_r", "keeps_r"]).await;
    for sql in [
        "CREATE TABLE sec (id INT PRIMARY KEY, v INT)",
        "GRANT SELECT ON sec TO reads_r",
        "GRANT INSERT ON sec TO adds_r",
        "GRANT UPDATE ON sec TO sets_r",
        "GRANT MAINTAIN ON sec TO keeps_r",
    ] {
        ok(&db, &mut s, sql).await;
    }
    const MODES: [&str; 5] = ["ACCESS SHARE", "ROW SHARE", "ROW EXCLUSIVE", "SHARE", "ACCESS EXCLUSIVE"];
    // How many of the modes, from the weakest on, each role may take.
    for (role, may) in [("none_r", 0), ("reads_r", 1), ("adds_r", 3), ("sets_r", 5), ("keeps_r", 5)] {
        act_as(&mut s, Some(role));
        for (n, mode) in MODES.iter().enumerate() {
            let sql = format!("LOCK TABLE sec IN {mode} MODE");
            ok(&db, &mut s, "BEGIN").await;
            if n < may {
                ok(&db, &mut s, &sql).await;
            } else {
                let e = refused(&db, &mut s, &sql).await;
                assert!(e.contains("42501") && e.contains("permission denied for table sec"), "{role}: {sql}: {e}");
            }
            ok(&db, &mut s, "ROLLBACK").await;
        }
    }
}

/// A VACUUM of a table is its owner's, or a role's that may MAINTAIN it; one
/// that names no table and rewrites none is anyone's.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_vacuum_is_its_tables_owners_or_a_maintainers() {
    let db = db().await;
    let mut s = session(&db);
    roles(&db, &mut s, &["keeps_r", "reads_r"]).await;
    ok(&db, &mut s, "CREATE TABLE sec (id INT PRIMARY KEY)").await;
    ok(&db, &mut s, "GRANT ALL ON sec TO reads_r").await;
    ok(&db, &mut s, "REVOKE MAINTAIN ON sec FROM reads_r").await;
    ok(&db, &mut s, "GRANT MAINTAIN ON sec TO keeps_r").await;
    act_as(&mut s, Some("reads_r"));
    // (The table is passed over, as in PostgreSQL.)
    assert_eq!(notices(&db, &mut s, "VACUUM sec").await, ["WARNING 01000 permission denied to vacuum \"sec\", skipping it"]);
    ok(&db, &mut s, "VACUUM").await;
    act_as(&mut s, Some("keeps_r"));
    ok(&db, &mut s, "VACUUM sec").await;
}

/// The owner of a type or a domain goes with it, and with its new name.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_types_owner_goes_with_it() {
    use crate::core::rql::privileges;
    let db = db().await;
    let mut s = session(&db);
    roles(&db, &mut s, &["alice", "bob"]).await;
    ok(&db, &mut s, "GRANT CREATE ON SCHEMA public TO alice, bob").await;
    for (kind, create) in [("type", "CREATE TYPE old_n AS ENUM ('a')"), ("domain", "CREATE DOMAIN old_n AS int")] {
        let (old, new) = (format!("@{kind}:old_n"), format!("@{kind}:new_n"));
        act_as(&mut s, Some("alice"));
        ok(&db, &mut s, create).await;
        ok(&db, &mut s, &format!("ALTER {kind} old_n RENAME TO new_n")).await;
        let rows = privileges::load(&db, None).await.unwrap();
        assert_eq!((privileges::owner_of(&rows, &old), privileges::owner_of(&rows, &new)), (None, Some("alice")), "{kind}");
        act_as(&mut s, Some("bob"));
        for sql in [format!("DROP {kind} new_n"), format!("ALTER {kind} new_n RENAME TO x")] {
            let e = refused(&db, &mut s, &sql).await;
            assert!(e.contains("42501"), "{sql}: {e}");
        }
        act_as(&mut s, Some("alice"));
        ok(&db, &mut s, &format!("DROP {kind} new_n")).await;
        let rows = privileges::load(&db, None).await.unwrap();
        assert!(!rows.iter().any(|r| r.relation == old || r.relation == new), "{kind}");
        // The name is free: whoever takes it owns it.
        act_as(&mut s, Some("bob"));
        ok(&db, &mut s, &create.replace("old_n", "new_n")).await;
        ok(&db, &mut s, &format!("DROP {kind} new_n")).await;
    }
}

/// The other members of a group are told which temporary table a dropped
/// index was of: they drop that one or none, never another table's of the
/// name.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_drop_of_a_temporary_tables_index_names_the_table() {
    use crate::core::database::block_ddl::{IndexDrop, with_own_temporaries};
    use crate::core::rql::{executor, lexer_s1::recognize_query_purpose};
    /// `sql` as a member runs it.
    async fn apply(db: &Arc<Database>, sql: &str) {
        // (A unique index is told as the constraint it is kept as.)
        let sent = crate::core::rql::lexer_alter::unique_index_as_constraint(sql);
        let purpose = recognize_query_purpose(sent.as_deref().unwrap_or(sql)).unwrap();
        let response = Box::pin(executor::execute_as(crate::core::mvcc::owner::OwnerKind::Statement, purpose, db.clone())).await;
        assert_ne!(response.first(), Some(&3), "{sql}: {}", String::from_utf8_lossy(&response));
    }
    let db = db().await;
    let mut admin = session(&db);
    roles(&db, &mut admin, &["alice"]).await;
    ok(&db, &mut admin, "CREATE TABLE perm (a INT)").await;
    ok(&db, &mut admin, "CREATE UNIQUE INDEX zz_p ON perm (a)").await;
    let mut s = session(&db);
    act_as(&mut s, Some("alice"));
    ok(&db, &mut s, "CREATE TEMP TABLE zz (a INT)").await;
    let real = s.state.temp_tables[0].real.clone();
    // (By the name alone, as a member of 1.2.10 tells it: a session of this
    // release keeps the index under a name of its own.)
    let made = format!("CREATE UNIQUE INDEX zz_p ON \"{real}\" (a)");
    apply(&db, &made).await;
    let held = |table: &str| {
        let view = db.schema_view(table).unwrap();
        view.schema().unique_keys.iter().any(|k| !k.is_deleted && k.name == "zz_p")
    };
    let sent = format!("DROP INDEX IF EXISTS \"{real}\".\"zz_p\" CASCADE");
    let told = with_own_temporaries(vec![real.clone()], async { db.index_drop("DROP INDEX IF EXISTS zz_p CASCADE") }).await;
    assert_eq!(told, IndexDrop::OfTemporary { table: real.clone(), sent: sent.clone() });
    // Of a session that has no such table, whatever it wrote before the name.
    let written = format!("DROP INDEX \"{real}\".zz_p");
    let told = with_own_temporaries(Vec::new(), async { db.index_drop(&written) }).await;
    assert_eq!(told, IndexDrop::Written(Some("DROP INDEX \"zz_p\"".to_string())));

    assert!(held("perm") && held(&real));
    apply(&db, &sent).await;
    assert!(held("perm") && !held(&real));
    // A member without it.
    assert_eq!(db.index_drop(&sent), IndexDrop::NotHere);
    apply(&db, &sent).await;
    assert!(held("perm"));
    // One that names no table is the permanent one's, whoever has another.
    apply(&db, &made).await;
    apply(&db, "DROP INDEX zz_p").await;
    assert!(!held("perm") && held(&real));
}

/// A function of `pg_temp` asks for no CREATE on the schema.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_temporary_function_needs_no_create_on_the_schema() {
    let db = db().await;
    let mut s = session(&db);
    roles(&db, &mut s, &["temp_r"]).await;
    ok(&db, &mut s, "REVOKE CREATE ON SCHEMA public FROM PUBLIC").await;
    act_as(&mut s, Some("temp_r"));
    ok(&db, &mut s, "CREATE FUNCTION pg_temp.f() RETURNS int LANGUAGE sql AS 'SELECT 1'").await;
    assert_eq!(first_cell(&db, &mut s, "SELECT pg_temp.f()").await.as_deref(), Some("1"));
    let e = refused(&db, &mut s, "CREATE FUNCTION f() RETURNS int LANGUAGE sql AS 'SELECT 1'").await;
    assert!(e.contains("42501"), "{e}");
}

/// `ON CONFLICT DO UPDATE` asks for UPDATE wherever the words of its clause
/// end: a quote ends one too.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_conflicts_update_is_asked_for_beside_a_quoted_column() {
    let db = db().await;
    let mut s = session(&db);
    roles(&db, &mut s, &["adds_r", "part_r"]).await;
    for sql in [
        "CREATE TABLE sec (id INT PRIMARY KEY, a TEXT, b TEXT)",
        "INSERT INTO sec VALUES (1, 'kept', 'kept')",
        "GRANT INSERT, SELECT ON sec TO adds_r",
        "GRANT INSERT (id, a, b), SELECT, UPDATE (b) ON sec TO part_r",
    ] {
        ok(&db, &mut s, sql).await;
    }
    for role in ["adds_r", "part_r"] {
        for clause in [
            "ON CONFLICT (id) DO UPDATE SET a = 'taken'",
            "ON CONFLICT (id) DO UPDATE SET\"a\" = 'taken'",
            "ON CONFLICT(id)DO UPDATE SET\"a\"='taken'",
            "ON CONFLICT (id) DO UPDATE SET/**/\"a\" = 'taken'",
            "ON CONFLICT (id) DO UPDATE SET(\"a\", b) = ('taken', 'x')",
        ] {
            let sql = format!("INSERT INTO sec (id, a) VALUES (1, 'x') {clause}");
            act_as(&mut s, Some(role));
            let e = refused(&db, &mut s, &sql).await;
            assert!(e.contains("42501"), "{role}: {sql}: {e}");
            act_as(&mut s, None);
            assert_eq!(first_cell(&db, &mut s, "SELECT a || b FROM sec").await.as_deref(), Some("keptkept"), "{role}: {sql}");
        }
    }
    // The column it may update.
    act_as(&mut s, Some("part_r"));
    ok(&db, &mut s, "INSERT INTO sec (id, a) VALUES (1, 'x') ON CONFLICT (id) DO UPDATE SET b = 'new'").await;
    if let Err(e) = send(&db, &mut s, "INSERT INTO sec (id, a) VALUES (1, 'x') ON CONFLICT (id) DO UPDATE SET\"b\" = 'new'").await {
        assert!(!e.contains("42501"), "{e}");
    }
}

/// A space that is not ASCII is part of a word: a DDL statement with one
/// outside quotes is a syntax error, whichever words it stands between.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ddl_with_a_space_that_is_not_ascii_is_a_syntax_error() {
    let db = db().await;
    let mut s = session(&db);
    roles(&db, &mut s, &["owner_r", "other_r"]).await;
    ok(&db, &mut s, "REVOKE CREATE ON SCHEMA public FROM PUBLIC").await;
    ok(&db, &mut s, "GRANT CREATE ON SCHEMA public TO owner_r").await;
    act_as(&mut s, Some("owner_r"));
    ok(&db, &mut s, "CREATE FUNCTION theirs() RETURNS int LANGUAGE sql AS 'SELECT 1'").await;
    ok(&db, &mut s, "CREATE TYPE mood AS ENUM ('a')").await;
    act_as(&mut s, Some("other_r"));
    for space in ['\u{a0}', '\u{2003}'] {
        for sql in [
            "DROP FUNCTION~theirs()",
            "DROP~FUNCTION theirs()",
            "~DROP FUNCTION theirs()",
            "CREATE~OR REPLACE FUNCTION theirs() RETURNS int LANGUAGE sql SECURITY DEFINER AS 'SELECT 2'",
            "CREATE OR REPLACE~FUNCTION theirs() RETURNS int LANGUAGE sql AS 'SELECT 2'",
            "CREATE~FUNCTION fresh() RETURNS int LANGUAGE sql AS 'SELECT 2'",
            "CREATE~VIEW fresh AS SELECT 1 AS a",
            "DROP~TYPE mood",
            "DROP TYPE~mood",
        ] {
            let sql = sql.replace('~', &space.to_string());
            let e = refused(&db, &mut s, &sql).await;
            assert!(e.contains("42601") || e.contains("42501"), "{sql}: {e}");
        }
    }
    act_as(&mut s, None);
    assert_eq!(first_cell(&db, &mut s, "SELECT theirs()").await.as_deref(), Some("1"));
    refused(&db, &mut s, "SELECT fresh()").await;
    refused(&db, &mut s, "SELECT * FROM fresh").await;
    // Inside quotes it is data.
    act_as(&mut s, Some("owner_r"));
    ok(&db, &mut s, "CREATE OR REPLACE FUNCTION theirs() RETURNS int LANGUAGE sql AS 'SELECT length(''\u{a0}'')'").await;
    ok(&db, &mut s, "DROP TYPE mood").await;
}

/// A label with a line break or a tab is answered to a role as to a
/// superuser: it names no relation.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_label_may_hold_a_line_break() {
    let db = db().await;
    let mut s = session(&db);
    roles(&db, &mut s, &["reads_r"]).await;
    ok(&db, &mut s, "CREATE TABLE t (region TEXT, v INT)").await;
    ok(&db, &mut s, "INSERT INTO t VALUES ('n', 1), ('n', 2), ('s', 3)").await;
    ok(&db, &mut s, "GRANT SELECT ON t TO reads_r").await;
    for sql in [
        "SELECT region AS \"Sales\nregion\", sum(v) AS \"Total\nsales\" FROM t GROUP BY region ORDER BY \"Total\nsales\"",
        "SELECT q.\"a\tb\" FROM (SELECT v AS \"a\tb\" FROM t) q",
        "SELECT v AS \"a\u{a0}b\" FROM t ORDER BY \"a\u{a0}b\"",
    ] {
        act_as(&mut s, None);
        let own = send(&db, &mut s, sql).await;
        act_as(&mut s, Some("reads_r"));
        let theirs = send(&db, &mut s, sql).await;
        assert_eq!(format!("{theirs:?}"), format!("{own:?}"), "{sql}");
    }
    let e = refused(&db, &mut s, "SELECT * FROM \"t\tu\"").await;
    assert!(e.contains("0A000") || e.contains("42P01"), "{e}");
}

/// Two sessions of one role each have a temporary table with an index of one
/// name: a DROP INDEX is of the session's own, and leaves the other's.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_index_of_a_temporary_table_is_its_sessions_to_drop() {
    let db = db().await;
    let mut admin = session(&db);
    roles(&db, &mut admin, &["alice"]).await;
    ok(&db, &mut admin, "CREATE TABLE perm (a INT)").await;
    ok(&db, &mut admin, "CREATE INDEX zz_p ON perm (a)").await;
    let (mut a, mut b) = (session(&db), session(&db));
    for s in [&mut a, &mut b] {
        act_as(s, Some("alice"));
        ok(&db, s, "CREATE TEMP TABLE zz (a INT)").await;
        ok(&db, s, "CREATE UNIQUE INDEX zz_u ON zz (a)").await;
        ok(&db, s, "CREATE UNIQUE INDEX zz_p ON zz (a)").await;
        ok(&db, s, "INSERT INTO zz VALUES (1)").await;
    }
    for (index, s) in [("zz_u", &mut b), ("zz_p", &mut a)] {
        ok(&db, s, &format!("DROP INDEX {index}")).await;
    }
    ok(&db, &mut a, "BEGIN").await;
    ok(&db, &mut a, "DROP INDEX zz_u").await;
    ok(&db, &mut a, "COMMIT").await;
    ok(&db, &mut a, "INSERT INTO zz VALUES (1)").await;
    refused(&db, &mut b, "INSERT INTO zz VALUES (1)").await;
    ok(&db, &mut b, "DROP INDEX zz_p").await;
    ok(&db, &mut b, "INSERT INTO zz VALUES (1)").await;
    // With none of its own left, the name is the other table's.
    let e = refused(&db, &mut a, "DROP INDEX zz_p").await;
    assert!(e.contains("42501") && e.contains("must be owner of index zz_p"), "{e}");
    let held = db.schema_view("perm").unwrap();
    assert!(held.schema().secondary_indexes.iter().any(|i| !i.is_deleted && i.name == "zz_p"));
}

/// What went with a table dropped earlier in the block is not there for the
/// rest of it: nobody's to be refused for.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_block_drops_what_its_dropped_table_had() {
    let db = db().await;
    let mut s = session(&db);
    roles(&db, &mut s, &["alice"]).await;
    ok(&db, &mut s, "GRANT CREATE ON SCHEMA public TO alice").await;
    act_as(&mut s, Some("alice"));
    ok(&db, &mut s, "CREATE TABLE t (id SERIAL PRIMARY KEY, v INT)").await;
    ok(&db, &mut s, "CREATE INDEX t_v ON t (v)").await;
    ok(&db, &mut s, "ALTER TABLE t ADD COLUMN s SERIAL").await;
    ok(&db, &mut s, "INSERT INTO t (v) VALUES (1)").await;
    for end in ["ROLLBACK", "COMMIT"] {
        for sql in [
            "BEGIN",
            "DROP TABLE IF EXISTS t",
            "DROP SEQUENCE IF EXISTS t_id_seq",
            "DROP SEQUENCE IF EXISTS t_s_seq",
            "DROP INDEX IF EXISTS t_v",
            end,
        ] {
            ok(&db, &mut s, sql).await;
        }
        if end == "ROLLBACK" {
            ok(&db, &mut s, "INSERT INTO t (v) VALUES (2)").await;
            assert_eq!(ok(&db, &mut s, "SELECT id, s FROM t WHERE v >= 1").await, 2);
        }
    }
    refused(&db, &mut s, "SELECT id FROM t").await;
    // Each kind of index, and the one of the table that takes its place.
    ok(&db, &mut s, "CREATE TABLE t (id INT PRIMARY KEY, v INT, w INT)").await;
    for sql in ["CREATE INDEX t_v ON t (v)", "CREATE UNIQUE INDEX t_w ON t (w)"] {
        ok(&db, &mut s, sql).await;
    }
    ok(&db, &mut s, "INSERT INTO t (id, v, w) VALUES (1, 1, 1)").await;
    for sql in [
        "BEGIN",
        "DROP TABLE t",
        "DROP INDEX IF EXISTS t_v",
        "DROP INDEX IF EXISTS t_w",
        "DROP INDEX IF EXISTS t_pkey",
        "SAVEPOINT one",
        "DROP INDEX IF EXISTS t_v",
        "CREATE TABLE u (id INT PRIMARY KEY, v INT)",
        "CREATE INDEX t_v ON u (v)",
        "DROP INDEX t_v",
        "CREATE TABLE t (id INT PRIMARY KEY, v INT)",
        "CREATE INDEX t_v ON t (v)",
        "DROP INDEX t_v",
        "ROLLBACK",
        "INSERT INTO t (id, v, w) VALUES (2, 1, 2)",
    ] {
        ok(&db, &mut s, sql).await;
    }
    let e = refused(&db, &mut s, "INSERT INTO t (id, v, w) VALUES (3, 1, 1)").await;
    assert!(e.contains("23505"), "{e}");
    assert_eq!(db.index_owner("t_v").as_deref(), Some("t"));
}

/// Where the database replicates, the name of an index of a table the block
/// has dropped is not free before the block's end: the others drop the table
/// after what the block did.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_index_name_a_block_dropped_is_not_reused_before_the_others_drop_it() {
    let db = db().await;
    let config = crate::replication::ReplicationConfig {
        node_id: 1,
        // Never bound: this node's replication is not started.
        listen_port: crate::replication::test_support::listener().1,
        ..Default::default()
    };
    db.replication.set_config(config).unwrap();
    db.replication.open_storage(None).unwrap();
    db.replication.set_active(true);
    let mut s = session(&db);
    for sql in [
        "CREATE TABLE t (id INT PRIMARY KEY, v INT)",
        "CREATE INDEX t_v ON t (v)",
        "CREATE TABLE u (id INT PRIMARY KEY, v INT)",
        "BEGIN",
        "DROP TABLE t",
        "DROP INDEX IF EXISTS t_v",
    ] {
        ok(&db, &mut s, sql).await;
    }
    let e = refused(&db, &mut s, "CREATE INDEX t_v ON u (v)").await;
    assert!(e.contains("already exists"), "{e}");
    ok(&db, &mut s, "ROLLBACK").await;
    assert_eq!(db.index_owner("t_v").as_deref(), Some("t"));
    for sql in ["BEGIN", "DROP TABLE t", "COMMIT", "CREATE INDEX t_v ON u (v)"] {
        ok(&db, &mut s, sql).await;
    }
    assert_eq!(db.index_owner("t_v").as_deref(), Some("u"));
}

/// A column in an array's elements is a column, whatever relation has its
/// name: another's table, a view or a temporary table.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_column_in_an_array_is_no_relation() {
    let db = db().await;
    let mut s = session(&db);
    roles(&db, &mut s, &["app"]).await;
    for sql in [
        "GRANT CREATE ON SCHEMA public TO app",
        "CREATE TABLE status (id INT PRIMARY KEY)",
        "CREATE TABLE kind_t (id INT PRIMARY KEY)",
        "CREATE VIEW kind AS SELECT id FROM kind_t",
        "CREATE TABLE t (id INT PRIMARY KEY, a INT, status INT, kind INT, held INT, bb INT, tags INT[])",
        "INSERT INTO t (id, a, status, kind, held, bb, tags) VALUES (1, 1, 2, 2, 2, 2, ARRAY[1, 2]), (2, 3, 4, 4, 4, 4, ARRAY[3, 4])",
        "GRANT ALL ON t TO app",
    ] {
        ok(&db, &mut s, sql).await;
    }
    act_as(&mut s, Some("app"));
    ok(&db, &mut s, "CREATE TEMP TABLE held (id INT)").await;
    for column in ["status", "kind", "held", "bb"] {
        let sql = format!("SELECT id FROM t WHERE tags = ARRAY[a, {column}]");
        assert_eq!(ok(&db, &mut s, &sql).await, 2, "{sql}");
        ok(&db, &mut s, &format!("CREATE VIEW v_{column} AS {sql}")).await;
        assert_eq!(ok(&db, &mut s, &format!("SELECT id FROM v_{column}")).await, 2, "{column}");
    }
    let windows = "SELECT rank() OVER w, rank() OVER status FROM t WINDOW w AS (ORDER BY id), status AS (ORDER BY a)";
    assert_eq!(ok(&db, &mut s, windows).await, 2);
    ok(&db, &mut s, "DELETE FROM t WHERE tags = ARRAY[a, status]").await;
    assert_eq!(ok(&db, &mut s, "SELECT id FROM t WHERE id > 0").await, 0);
}

/// Acts as `chief`, a superuser on record, whose rights a view or a function
/// of its own lends.
async fn act_as_chief(db: &Arc<Database>, s: &mut Session) {
    act_as(s, None);
    if crate::auth::lookup_role_in(db, "chief", None).await.is_none() {
        ok(db, s, "CREATE ROLE chief SUPERUSER LOGIN PASSWORD 'pw'").await;
    }
    s.state.principal = Principal { name: "chief".to_string(), superuser: true, authenticated: true };
}

/// A `SECURITY DEFINER` body is read as it is run, with its owner's rights,
/// whatever its query looks like and wherever the call stands.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_definers_body_is_read_as_it_runs() {
    let db = db().await;
    let mut s = session(&db);
    roles(&db, &mut s, &["maker", "caller"]).await;
    for sql in [
        "GRANT CREATE ON SCHEMA public TO maker",
        "CREATE TABLE open_t (id INT PRIMARY KEY, v TEXT)",
        "INSERT INTO open_t (id, v) VALUES (1, 'o')",
        "GRANT SELECT ON open_t TO maker, caller",
        "CREATE TABLE kept_t (id INT PRIMARY KEY, v TEXT)",
        "INSERT INTO kept_t (id, v) VALUES (1, 'k')",
        "CREATE TABLE \"kept too\" (id INT PRIMARY KEY, v TEXT)",
        "INSERT INTO \"kept too\" (id, v) VALUES (1, 'k')",
    ] {
        ok(&db, &mut s, sql).await;
    }
    act_as(&mut s, Some("maker"));
    for sql in [
        "CREATE FUNCTION listed() RETURNS text[] LANGUAGE sql SECURITY DEFINER AS $$ SELECT ARRAY((SELECT 'a'::text) UNION ALL SELECT v FROM kept_t) $$",
        "CREATE FUNCTION spaced() RETURNS text LANGUAGE sql SECURITY DEFINER AS $$ SELECT v FROM \"kept too\" LIMIT 1 $$",
        "CREATE FUNCTION spaced_rows() RETURNS SETOF text LANGUAGE sql SECURITY DEFINER AS $$ SELECT v FROM \"kept too\" $$",
        "CREATE FUNCTION spaced_of(k int) RETURNS text LANGUAGE sql SECURITY DEFINER AS $$ SELECT t.v FROM \"kept too\" t WHERE t.id = k $$",
    ] {
        ok(&db, &mut s, sql).await;
    }
    let calls = ["SELECT listed()", "SELECT spaced()", "SELECT * FROM spaced_rows()", "SELECT spaced_of(o.id) FROM open_t o"];
    // Without row security in the database, and with it.
    for rls in [false, true] {
        act_as(&mut s, None);
        if rls {
            ok(&db, &mut s, "REVOKE SELECT ON kept_t, \"kept too\" FROM maker").await;
            ok(&db, &mut s, "CREATE TABLE guarded_t (id INT PRIMARY KEY)").await;
            ok(&db, &mut s, "ALTER TABLE guarded_t ENABLE ROW LEVEL SECURITY").await;
        }
        for role in ["maker", "caller"] {
            act_as(&mut s, Some(role));
            for call in calls {
                let e = refused(&db, &mut s, call).await;
                assert!(e.contains("42501"), "{role}, {rls}: {call}: {e}");
            }
        }
        // What its owner may read, its caller is given.
        act_as(&mut s, None);
        ok(&db, &mut s, "GRANT SELECT ON kept_t, \"kept too\" TO maker").await;
        act_as(&mut s, Some("caller"));
        for call in calls.into_iter().skip(usize::from(rls)) {
            assert_eq!(ok(&db, &mut s, call).await, 1, "{rls}: {call}");
        }
        refused(&db, &mut s, "SELECT v FROM kept_t").await;
    }
}

/// A function a view calls reads with the rights of its own owner, through
/// views over the view and whoever owns those.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_views_definers_read_with_their_owners_rights() {
    let db = db().await;
    let mut s = session(&db);
    roles(&db, &mut s, &["maker", "viewer"]).await;
    for sql in [
        "GRANT CREATE ON SCHEMA public TO maker",
        "CREATE TABLE open_t (id INT PRIMARY KEY, v TEXT)",
        "INSERT INTO open_t (id, v) VALUES (1, 'o')",
        "GRANT SELECT ON open_t TO maker",
        "CREATE TABLE kept_t (id INT PRIMARY KEY, v TEXT)",
        "INSERT INTO kept_t (id, v) VALUES (1, 'k')",
    ] {
        ok(&db, &mut s, sql).await;
    }
    act_as(&mut s, Some("maker"));
    for sql in [
        "CREATE FUNCTION all_of() RETURNS SETOF text LANGUAGE sql SECURITY DEFINER AS 'SELECT v FROM open_t'",
        "CREATE FUNCTION one_of() RETURNS text LANGUAGE sql SECURITY DEFINER AS 'SELECT v FROM open_t WHERE id = 1'",
        "CREATE VIEW rows_v AS SELECT * FROM all_of()",
        "CREATE VIEW value_v AS SELECT one_of() AS q",
        "CREATE VIEW over_v AS SELECT * FROM rows_v",
        "GRANT SELECT ON rows_v, value_v, over_v TO viewer",
    ] {
        ok(&db, &mut s, sql).await;
    }
    act_as_chief(&db, &mut s).await;
    ok(&db, &mut s, "CREATE VIEW super_v AS SELECT * FROM rows_v").await;
    ok(&db, &mut s, "GRANT SELECT ON super_v TO maker, viewer").await;
    let reads = ["SELECT * FROM rows_v", "SELECT q FROM value_v", "SELECT * FROM over_v", "SELECT * FROM super_v"];
    act_as(&mut s, Some("viewer"));
    for read in reads {
        assert_eq!(first_cell(&db, &mut s, read).await.as_deref(), Some("o"), "{read}");
    }
    // Given another body, after the views were made.
    act_as(&mut s, Some("maker"));
    ok(&db, &mut s, "CREATE OR REPLACE FUNCTION all_of() RETURNS SETOF text LANGUAGE sql SECURITY DEFINER AS 'SELECT v FROM kept_t'").await;
    ok(&db, &mut s, "CREATE OR REPLACE FUNCTION one_of() RETURNS text LANGUAGE sql SECURITY DEFINER AS 'SELECT v FROM kept_t WHERE id = 1'").await;
    for role in ["maker", "viewer"] {
        act_as(&mut s, Some(role));
        for read in reads {
            let e = refused(&db, &mut s, read).await;
            assert!(e.contains("permission denied for table kept_t"), "{role}: {read}: {e}");
        }
    }
    act_as(&mut s, Some("maker"));
    let e = refused(&db, &mut s, "CREATE TABLE copied AS SELECT * FROM rows_v").await;
    assert!(e.contains("42501"), "{e}");
    // A superuser is refused too, as in PostgreSQL: the functions run as
    // their owner. Anyone reads them once that owner may read the table.
    act_as(&mut s, None);
    for read in reads {
        let e = refused(&db, &mut s, read).await;
        assert!(e.contains("permission denied for table kept_t"), "a superuser: {read}: {e}");
    }
    ok(&db, &mut s, "GRANT SELECT ON kept_t TO maker").await;
    for role in [None, Some("viewer")] {
        act_as(&mut s, role);
        for read in reads {
            assert_eq!(first_cell(&db, &mut s, read).await.as_deref(), Some("k"), "{role:?}: {read}");
        }
    }
}

/// EXECUTE on a function a view calls is asked of who reads the view, as
/// PostgreSQL asks it; not on what a materialized view has stored.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_view_is_read_with_execute_on_what_it_calls() {
    let db = db().await;
    let mut s = session(&db);
    roles(&db, &mut s, &["maker", "viewer"]).await;
    for sql in [
        "GRANT CREATE ON SCHEMA public TO maker",
        "CREATE TABLE kept_t (id INT PRIMARY KEY, v TEXT)",
        "INSERT INTO kept_t (id, v) VALUES (1, 'k')",
        "CREATE FUNCTION all_of() RETURNS SETOF text LANGUAGE sql SECURITY DEFINER AS 'SELECT v FROM kept_t'",
        "CREATE FUNCTION one_of() RETURNS text LANGUAGE sql AS 'SELECT v FROM kept_t WHERE id = 1'",
        "CREATE VIEW super_v AS SELECT one_of() AS q",
        "CREATE MATERIALIZED VIEW stored_v AS SELECT one_of() AS q",
        "GRANT SELECT ON super_v, stored_v TO viewer",
    ] {
        ok(&db, &mut s, sql).await;
    }
    act_as(&mut s, Some("maker"));
    ok(&db, &mut s, "CREATE VIEW rows_v AS SELECT * FROM all_of()").await;
    ok(&db, &mut s, "GRANT SELECT ON rows_v TO viewer").await;
    let reads = [("SELECT * FROM rows_v", "all_of"), ("SELECT q FROM super_v", "one_of")];
    // A function that is no SECURITY DEFINER runs as who reads the view, as
    // in PostgreSQL: the view lends it nothing.
    act_as(&mut s, Some("viewer"));
    let e = refused(&db, &mut s, "SELECT q FROM super_v").await;
    assert!(e.contains("permission denied for table kept_t"), "{e}");
    act_as(&mut s, None);
    ok(&db, &mut s, "GRANT SELECT ON kept_t TO viewer").await;
    act_as(&mut s, Some("viewer"));
    for (read, _) in reads {
        assert_eq!(first_cell(&db, &mut s, read).await.as_deref(), Some("k"), "{read}");
    }
    act_as(&mut s, None);
    ok(&db, &mut s, "REVOKE EXECUTE ON FUNCTION all_of() FROM PUBLIC").await;
    ok(&db, &mut s, "REVOKE EXECUTE ON FUNCTION one_of() FROM PUBLIC").await;
    for (read, _) in reads {
        assert_eq!(first_cell(&db, &mut s, read).await.as_deref(), Some("k"), "a superuser: {read}");
    }
    act_as(&mut s, Some("viewer"));
    for (read, function) in reads {
        let e = refused(&db, &mut s, read).await;
        assert!(e.contains(&format!("permission denied for function {function}")), "{read}: {e}");
    }
    assert_eq!(first_cell(&db, &mut s, "SELECT q FROM stored_v").await.as_deref(), Some("k"));
    act_as(&mut s, Some("maker"));
    refused(&db, &mut s, "SELECT * FROM rows_v").await;
    // The reader's grant, not the view owner's, lets it be read.
    act_as(&mut s, None);
    ok(&db, &mut s, "GRANT EXECUTE ON FUNCTION all_of TO viewer").await;
    ok(&db, &mut s, "GRANT EXECUTE ON FUNCTION one_of TO viewer").await;
    act_as(&mut s, Some("viewer"));
    for (read, _) in reads {
        assert_eq!(first_cell(&db, &mut s, read).await.as_deref(), Some("k"), "{read}");
    }
    act_as(&mut s, Some("maker"));
    refused(&db, &mut s, "SELECT * FROM rows_v").await;
}

/// A definer function that calls another runs that one as its own owner, and
/// one that calls itself is still answered.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_definer_called_by_another_reads_as_its_own_owner() {
    let db = db().await;
    let mut s = session(&db);
    roles(&db, &mut s, &["keeper", "maker", "caller"]).await;
    for sql in [
        "GRANT CREATE ON SCHEMA public TO keeper, maker",
        "CREATE TABLE kept_t (id INT PRIMARY KEY, v TEXT)",
        "INSERT INTO kept_t (id, v) VALUES (1, 'k')",
        "GRANT SELECT ON kept_t TO keeper",
    ] {
        ok(&db, &mut s, sql).await;
    }
    act_as(&mut s, Some("keeper"));
    ok(&db, &mut s, "CREATE FUNCTION inner_f() RETURNS SETOF text LANGUAGE sql SECURITY DEFINER AS 'SELECT v FROM kept_t'").await;
    act_as(&mut s, Some("maker"));
    ok(&db, &mut s, "CREATE FUNCTION outer_f() RETURNS SETOF text LANGUAGE sql SECURITY DEFINER AS 'SELECT * FROM inner_f()'").await;
    ok(&db, &mut s, "CREATE FUNCTION theirs() RETURNS SETOF text LANGUAGE sql SECURITY DEFINER AS 'SELECT v FROM kept_t'").await;
    act_as_chief(&db, &mut s).await;
    ok(&db, &mut s, "CREATE FUNCTION super_f() RETURNS SETOF text LANGUAGE sql SECURITY DEFINER AS 'SELECT * FROM theirs()'").await;
    act_as(&mut s, None);
    ok(&db, &mut s, "REVOKE EXECUTE ON FUNCTION inner_f() FROM PUBLIC").await;
    act_as(&mut s, Some("caller"));
    let e = refused(&db, &mut s, "SELECT * FROM outer_f()").await;
    assert!(e.contains("permission denied for function inner_f"), "{e}");
    // The owner of the one that calls it needs EXECUTE, not the caller.
    act_as(&mut s, None);
    ok(&db, &mut s, "GRANT EXECUTE ON FUNCTION inner_f TO maker").await;
    act_as(&mut s, Some("caller"));
    assert_eq!(first_cell(&db, &mut s, "SELECT * FROM outer_f()").await.as_deref(), Some("k"));
    let e = refused(&db, &mut s, "SELECT * FROM super_f()").await;
    assert!(e.contains("permission denied for table kept_t"), "{e}");
    act_as(&mut s, Some("maker"));
    ok(&db, &mut s, "CREATE FUNCTION again(n int) RETURNS int LANGUAGE sql SECURITY DEFINER AS 'SELECT again(n)'").await;
    let e = refused(&db, &mut s, "SELECT again(1)").await;
    assert!(e.contains("54001"), "{e}");
}

/// A query written as an argument of a function is read with the rights of
/// the role that makes the call, wherever it stands among the arguments.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_arguments_query_is_read_by_who_makes_the_call() {
    let db = db().await;
    let mut s = session(&db);
    roles(&db, &mut s, &["maker", "caller"]).await;
    for sql in [
        "GRANT CREATE ON SCHEMA public TO maker",
        "CREATE TABLE open_t (id INT PRIMARY KEY, v TEXT)",
        "INSERT INTO open_t (id, v) VALUES (1, 'o')",
        "GRANT SELECT ON open_t TO maker, caller",
        "CREATE TABLE kept_t (id INT PRIMARY KEY, v TEXT)",
        "INSERT INTO kept_t (id, v) VALUES (1, 'k')",
        "CREATE FUNCTION rows_of(a int, t text) RETURNS SETOF text LANGUAGE sql SECURITY DEFINER AS 'SELECT t'",
    ] {
        ok(&db, &mut s, sql).await;
    }
    act_as(&mut s, Some("maker"));
    ok(&db, &mut s, "CREATE FUNCTION plain(a int, t text) RETURNS text LANGUAGE sql AS 'SELECT t'").await;
    ok(&db, &mut s, "CREATE FUNCTION lent(a int, t text) RETURNS text LANGUAGE sql SECURITY DEFINER AS 'SELECT t'").await;
    let arguments = [
        "(SELECT v FROM kept_t LIMIT 1)",
        "SELECT v FROM kept_t LIMIT 1",
        "(SELECT 'a') UNION ALL SELECT v FROM kept_t OFFSET 1 LIMIT 1",
        "TABLE kept_t",
    ];
    for (n, argument) in arguments.into_iter().enumerate() {
        act_as(&mut s, Some("maker"));
        ok(&db, &mut s, &format!("CREATE FUNCTION value_{n}() RETURNS text LANGUAGE sql SECURITY DEFINER AS $$ SELECT plain(1, {argument}) $$")).await;
        ok(&db, &mut s, &format!("CREATE FUNCTION set_{n}() RETURNS SETOF text LANGUAGE sql SECURITY DEFINER AS $$ SELECT lent(1, {argument}) $$")).await;
        // A view is made, as in PostgreSQL, and its reads are refused.
        for made in ["plain", "lent"] {
            let view = send(&db, &mut s, &format!("CREATE VIEW {made}_{n} AS SELECT {made}(1, {argument}) AS q")).await;
            assert!(view.is_ok() || n > 0, "{argument}: {view:?}");
            if view.is_err() {
                continue;
            }
            ok(&db, &mut s, &format!("GRANT SELECT ON {made}_{n} TO caller")).await;
            for role in ["maker", "caller"] {
                act_as(&mut s, Some(role));
                let e = refused(&db, &mut s, &format!("SELECT q FROM {made}_{n}")).await;
                assert!(e.contains("42501") || n == 3, "{role}: {made}(1, {argument}): {e}");
            }
            act_as(&mut s, Some("maker"));
        }
        for role in ["maker", "caller"] {
            act_as(&mut s, Some(role));
            for sql in [
                format!("SELECT value_{n}()"),
                format!("SELECT * FROM set_{n}()"),
                format!("SELECT plain(1, {argument})"),
                format!("SELECT lent(1, {argument})"),
                format!("SELECT * FROM rows_of(1, {argument})"),
            ] {
                let e = refused(&db, &mut s, &sql).await;
                // (`TABLE t` there may not be read as SQL at all.)
                assert!(e.contains("42501") || n == 3, "{role}: {sql}: {e}");
            }
        }
    }
    // What the caller may read is an argument like any other.
    act_as(&mut s, Some("caller"));
    for sql in ["SELECT plain(1, (SELECT v FROM open_t))", "SELECT lent(1, (SELECT v FROM open_t))"] {
        assert_eq!(first_cell(&db, &mut s, sql).await.as_deref(), Some("o"), "{sql}");
    }
    // What the function's owner may read, its body gives as one.
    act_as(&mut s, None);
    ok(&db, &mut s, "GRANT SELECT ON kept_t TO maker").await;
    act_as(&mut s, Some("caller"));
    assert_eq!(first_cell(&db, &mut s, "SELECT value_0()").await.as_deref(), Some("k"));
    refused(&db, &mut s, "SELECT lent(1, (SELECT v FROM kept_t LIMIT 1))").await;
}

/// A call written in a string of a function's body is a part of the string,
/// however the string is written.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_string_in_a_body_is_left_as_it_is() {
    let db = db().await;
    let mut s = session(&db);
    roles(&db, &mut s, &["maker"]).await;
    ok(&db, &mut s, "GRANT CREATE ON SCHEMA public TO maker").await;
    act_as(&mut s, Some("maker"));
    for (name, body) in [
        ("part", "SELECT ' || 1 || '"),
        ("escaped", "SELECT E'\\' || part() || \\''"),
        ("noted", "SELECT /* ' */ ' part() '"),
    ] {
        let body = body.replace('\'', "''");
        ok(&db, &mut s, &format!("CREATE FUNCTION {name}() RETURNS text LANGUAGE sql SECURITY DEFINER AS '{body}'")).await;
    }
    assert_eq!(first_cell(&db, &mut s, "SELECT escaped()").await.as_deref(), Some("' || part() || '"));
    assert_eq!(first_cell(&db, &mut s, "SELECT noted()").await.as_deref(), Some(" part() "));
}

/// Of several functions by one name, the one a call is of is asked for.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_function_a_view_calls_is_told_by_its_arguments() {
    let db = db().await;
    let mut s = session(&db);
    roles(&db, &mut s, &["maker", "viewer"]).await;
    for sql in [
        "GRANT CREATE ON SCHEMA public TO maker",
        "CREATE TABLE open_t (id INT PRIMARY KEY, v TEXT)",
        "INSERT INTO open_t (id, v) VALUES (1, 'o')",
        "GRANT SELECT ON open_t TO maker, viewer",
        "CREATE TABLE kept_t (id INT PRIMARY KEY, v TEXT)",
        "INSERT INTO kept_t (id, v) VALUES (1, 'k')",
        "CREATE FUNCTION price(a int) RETURNS text LANGUAGE sql AS 'SELECT v FROM open_t WHERE id = a'",
        "CREATE FUNCTION price(a int, b int) RETURNS text LANGUAGE sql AS 'SELECT v FROM kept_t WHERE id = a'",
    ] {
        ok(&db, &mut s, sql).await;
    }
    act_as(&mut s, Some("maker"));
    for sql in [
        "CREATE VIEW one_v AS SELECT price(1) AS q",
        "CREATE VIEW two_v AS SELECT price(1, 2) AS q",
        "CREATE FUNCTION one_f() RETURNS text LANGUAGE sql SECURITY DEFINER AS 'SELECT price(1)'",
        "CREATE FUNCTION two_f() RETURNS text LANGUAGE sql SECURITY DEFINER AS 'SELECT price(1, 2)'",
        "GRANT SELECT ON one_v, two_v TO viewer",
    ] {
        ok(&db, &mut s, sql).await;
    }
    for role in ["maker", "viewer"] {
        act_as(&mut s, Some(role));
        for sql in ["SELECT q FROM one_v", "SELECT one_f()"] {
            assert_eq!(first_cell(&db, &mut s, sql).await.as_deref(), Some("o"), "{role}: {sql}");
        }
        for sql in ["SELECT q FROM two_v", "SELECT two_f()", "SELECT one_f(), two_f()"] {
            let e = refused(&db, &mut s, sql).await;
            assert!(e.contains("permission denied for table kept_t"), "{role}: {sql}: {e}");
        }
    }
}

/// A view over a view is made without EXECUTE on what that one calls, which
/// is asked of who reads it; one that keeps its rows is not.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_view_is_made_over_one_whose_functions_its_owner_may_not_run() {
    let db = db().await;
    let mut s = session(&db);
    roles(&db, &mut s, &["maker", "viewer"]).await;
    for sql in [
        "GRANT CREATE ON SCHEMA public TO maker",
        "CREATE TABLE open_t (id INT PRIMARY KEY, v TEXT)",
        "INSERT INTO open_t (id, v) VALUES (1, 'o')",
        "GRANT SELECT ON open_t TO maker, viewer",
        "CREATE TABLE kept_t (id INT PRIMARY KEY)",
        "CREATE FUNCTION price(a int) RETURNS text LANGUAGE sql AS 'SELECT v FROM open_t WHERE id = a'",
        "CREATE VIEW under_v AS SELECT price(1) AS q",
        "CREATE VIEW kept_v AS SELECT id FROM kept_t",
        "REVOKE EXECUTE ON FUNCTION price(int) FROM PUBLIC",
        "GRANT EXECUTE ON FUNCTION price TO viewer",
        "GRANT SELECT ON under_v TO maker",
    ] {
        ok(&db, &mut s, sql).await;
    }
    act_as(&mut s, Some("maker"));
    ok(&db, &mut s, "CREATE VIEW over_v AS SELECT * FROM under_v").await;
    ok(&db, &mut s, "GRANT SELECT ON over_v TO viewer").await;
    for sql in [
        "SELECT q FROM over_v",
        "CREATE MATERIALIZED VIEW stored_v AS SELECT * FROM under_v",
        "CREATE TABLE stored_t AS SELECT * FROM under_v",
    ] {
        let e = refused(&db, &mut s, sql).await;
        assert!(e.contains("permission denied for function price"), "{sql}: {e}");
    }
    // What it reads is asked for as it is read, and where the rows are kept.
    ok(&db, &mut s, "CREATE VIEW more_v AS SELECT * FROM kept_v").await;
    ok(&db, &mut s, "GRANT SELECT ON more_v TO viewer").await;
    refused(&db, &mut s, "CREATE MATERIALIZED VIEW more_m AS SELECT * FROM kept_v").await;
    for role in ["maker", "viewer"] {
        act_as(&mut s, Some(role));
        let e = refused(&db, &mut s, "SELECT * FROM more_v").await;
        assert!(e.contains("permission denied for view kept_v") || e.contains("permission denied for table kept_v"), "{role}: {e}");
    }
    assert_eq!(first_cell(&db, &mut s, "SELECT q FROM over_v").await.as_deref(), Some("o"));
}

/// A sequence is asked about where its value is taken, however the call names
/// it and whatever text it came in: a function's body, a view's query, a name
/// that is computed.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_sequence_is_asked_about_wherever_the_call_is_written() {
    let db = db().await;
    let mut s = session(&db);
    roles(&db, &mut s, &["qa", "qb"]).await;
    ok(&db, &mut s, "GRANT CREATE ON SCHEMA public TO qa").await;
    act_as(&mut s, Some("qa"));
    for sql in [
        "CREATE SEQUENCE qs",
        "CREATE TABLE qt (id SERIAL PRIMARY KEY, a INT)",
        "CREATE TABLE qn (n TEXT)",
        "INSERT INTO qn VALUES ('qs')",
        "CREATE TABLE qd (n TEXT DEFAULT ('n' || nextval('qs')), a INT)",
        "CREATE TABLE qe (n BIGINT DEFAULT nextval('qs'), a INT)",
        "CREATE VIEW qv AS SELECT nextval('qs') AS n",
        "CREATE FUNCTION qf() RETURNS bigint LANGUAGE sql AS 'SELECT nextval(''qs'')'",
        "CREATE FUNCTION qset() RETURNS bigint LANGUAGE sql AS 'SELECT setval(''qs'', 900)'",
        "GRANT SELECT ON qn, qv TO qb",
        "GRANT SELECT, INSERT, UPDATE ON qd, qe TO qb",
    ] {
        ok(&db, &mut s, sql).await;
    }
    act_as(&mut s, Some("qb"));
    for sql in [
        "SELECT nextval('qs')",
        "SELECT nextval  ('qs')",
        "SELECT nextval(lower('QS'))",
        "SELECT nextval(('qs'))",
        "SELECT nextval((SELECT n FROM qn))",
        "SELECT nextval(n) FROM qn",
        "SELECT setval(lower('QS'), 900)",
        "SELECT currval(lower('QS'))",
        "SELECT qf()",
        "SELECT qset()",
        "SELECT * FROM qv",
        "INSERT INTO qe (n) VALUES (nextval(lower('QS')))",
        "SELECT nextval(lower('QT_ID_SEQ'))",
        "SELECT setval(lower('QT_ID_SEQ'), 900)",
        // Nobody else's mark is one.
        "SELECT nextval(lower('QS'), '_lent_by_0')",
    ] {
        let e = refused(&db, &mut s, sql).await;
        assert!(e.contains("permission denied for sequence"), "{sql}: {e}");
    }
    // A column's default is taken by who may write the row.
    ok(&db, &mut s, "INSERT INTO qd (a) VALUES (1)").await;
    ok(&db, &mut s, "INSERT INTO qe (a) VALUES (1)").await;
    ok(&db, &mut s, "UPDATE qe SET n = DEFAULT WHERE a = 1").await;
    act_as(&mut s, Some("qa"));
    ok(&db, &mut s, "SELECT nextval(lower('QS'))").await;
    ok(&db, &mut s, "SELECT nextval(pg_get_serial_sequence('qt', 'id'))").await;
    ok(&db, &mut s, "SELECT nextval(n) FROM qn").await;
    ok(&db, &mut s, "GRANT USAGE ON SEQUENCE qs TO qb").await;
    act_as(&mut s, Some("qb"));
    for sql in ["SELECT nextval(lower('QS'))", "SELECT qf()", "SELECT * FROM qv", "SELECT nextval(n) FROM qn"] {
        ok(&db, &mut s, sql).await;
    }
    refused(&db, &mut s, "SELECT qset()").await;
}

/// Who declares a column's default is asked about the sequences it takes
/// values from, however it names them; who takes the default is asked only
/// where the name is computed for each row.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_default_is_asked_about_where_it_is_declared() {
    let db = db().await;
    let mut s = session(&db);
    roles(&db, &mut s, &["ea", "eb"]).await;
    ok(&db, &mut s, "GRANT CREATE ON SCHEMA public TO ea").await;
    ok(&db, &mut s, "CREATE SEQUENCE es").await;
    ok(&db, &mut s, "CREATE TABLE given (id INT, x BIGINT)").await;
    ok(&db, &mut s, "ALTER TABLE given OWNER TO ea").await;
    ok(&db, &mut s, "ALTER TABLE given ALTER COLUMN x SET DEFAULT nextval('es')").await;
    act_as(&mut s, Some("ea"));
    for sql in [
        "CREATE SEQUENCE mine",
        "CREATE FUNCTION eset() RETURNS bigint LANGUAGE sql AS 'SELECT setval(''es'', 5000)'",
        "CREATE FUNCTION emine() RETURNS bigint LANGUAGE sql AS 'SELECT nextval(''mine'')'",
        "CREATE TABLE plain (id INT, x BIGINT)",
        "CREATE TABLE parted (id INT, x BIGINT) PARTITION BY RANGE (id)",
        "CREATE DOMAIN edom AS bigint DEFAULT 1",
        "CREATE TABLE of_edom (id INT PRIMARY KEY, x edom)",
    ] {
        ok(&db, &mut s, sql).await;
    }
    for default in [
        "nextval('es')",
        "nextval  ('es')",
        "nextval(('es'))",
        "nextval(lower('ES'))",
        "nextval(\"es\")",
        "nextval(es)",
        "nextval('e'::text || 's')",
        "setval(lower('ES'), 700)",
        "nextval('mine') + setval('es', 40)",
        "eset()",
        "(1 + eset())",
    ] {
        for sql in [
            format!("CREATE TABLE no (id INT, x BIGINT DEFAULT {default})"),
            format!("CREATE TEMP TABLE no (id INT, x BIGINT DEFAULT {default})"),
            format!("CREATE TABLE no (id INT, x BIGINT DEFAULT {default}) PARTITION BY RANGE (id)"),
            format!("ALTER TABLE plain ALTER COLUMN x SET DEFAULT {default}"),
            format!("ALTER TABLE parted ALTER COLUMN x SET DEFAULT {default}"),
            format!("ALTER TABLE plain ADD COLUMN y BIGINT DEFAULT {default}"),
            format!("ALTER DOMAIN edom SET DEFAULT {default}"),
        ] {
            let e = refused(&db, &mut s, &sql).await;
            assert!(e.contains("permission denied for sequence es"), "{sql}: {e}");
        }
        #[cfg(feature = "columnar")]
        {
            ok(&db, &mut s, &format!("CREATE DOMAIN sdom AS bigint DEFAULT {default}")).await;
            for x in [format!("BIGINT DEFAULT {default}"), "sdom".to_string()] {
                let sql = format!("CREATE SETTLING TABLE no (id INT PRIMARY KEY, x {x}) SETTLE WHEN (id < 0)");
                let e = refused(&db, &mut s, &sql).await;
                assert!(e.contains("permission denied for sequence es"), "{sql} ({default}): {e}");
            }
            ok(&db, &mut s, "DROP DOMAIN sdom").await;
        }
    }
    // Its own, and what a superuser gave its table.
    for sql in [
        "CREATE TABLE own (id INT, x BIGINT DEFAULT nextval('mine'), y BIGINT DEFAULT emine())",
        "CREATE TABLE own_p (id INT, x BIGINT DEFAULT emine()) PARTITION BY RANGE (id)",
        "CREATE TABLE own_p1 PARTITION OF own_p FOR VALUES FROM (0) TO (10)",
        "INSERT INTO own_p (id) VALUES (1)",
        "INSERT INTO given (id) VALUES (1)",
        "CREATE TABLE later (id INT, x BIGINT DEFAULT (1 + nextval(lower('MINE'))))",
        "INSERT INTO later (id) VALUES (1)",
        "GRANT INSERT ON own, later TO eb",
        "INSERT INTO of_edom (id) VALUES (1)",
        "ALTER DOMAIN edom SET DEFAULT nextval('mine')",
        "INSERT INTO of_edom (id) VALUES (2)",
    ] {
        ok(&db, &mut s, sql).await;
    }
    assert_eq!(first_cell(&db, &mut s, "SELECT x FROM of_edom WHERE id = 1").await.as_deref(), Some("1"));
    #[cfg(feature = "columnar")]
    for sql in [
        "CREATE SETTLING TABLE own_s (id BIGINT DEFAULT nextval('mine') PRIMARY KEY, a INT) SETTLE WHEN (a < 0)",
        "INSERT INTO own_s (a) VALUES (1)",
        // (`edom` takes its default from `mine` by now.)
        "CREATE SETTLING TABLE own_d (id INT PRIMARY KEY, x edom) SETTLE WHEN (id < 0)",
        "INSERT INTO own_d (id) VALUES (1)",
    ] {
        ok(&db, &mut s, sql).await;
    }
    act_as(&mut s, Some("eb"));
    ok(&db, &mut s, "INSERT INTO own (id) VALUES (1)").await;
    let e = refused(&db, &mut s, "INSERT INTO later (id) VALUES (2)").await;
    assert!(e.contains("permission denied for sequence mine"), "{e}");
    act_as(&mut s, None);
    assert_eq!(first_cell(&db, &mut s, "SELECT nextval('es')").await.as_deref(), Some("2"));
}

/// A default that calls a `SECURITY DEFINER` function is kept as it is written,
/// and as the function's body, which an earlier release reads: with no mark of
/// the statement that declared it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_default_keeps_no_mark_of_its_declaration() {
    let db = db().await;
    let mut s = session(&db);
    roles(&db, &mut s, &["kd", "ka", "kb"]).await;
    ok(&db, &mut s, "GRANT CREATE ON SCHEMA public TO kd, ka").await;
    act_as(&mut s, Some("kd"));
    ok(&db, &mut s, "CREATE SEQUENCE ks").await;
    ok(&db, &mut s, "CREATE FUNCTION knext() RETURNS bigint LANGUAGE sql SECURITY DEFINER AS 'SELECT nextval(''ks'')'").await;
    act_as(&mut s, Some("ka"));
    for sql in [
        "CREATE TABLE kt (id INT, x BIGINT DEFAULT knext())",
        "ALTER TABLE kt ADD COLUMN y BIGINT DEFAULT knext()",
        "CREATE TABLE ku (id INT, x BIGINT)",
        "ALTER TABLE ku ALTER COLUMN x SET DEFAULT knext()",
        "CREATE TABLE kc AS SELECT knext() AS x",
        "GRANT SELECT, INSERT, UPDATE ON kt TO kb",
    ] {
        ok(&db, &mut s, sql).await;
    }
    for (table, column) in [("kt", "x"), ("kt", "y"), ("ku", "x")] {
        let sql = format!("SELECT column_default FROM information_schema.columns WHERE table_name = '{table}' AND column_name = '{column}'");
        let kept = first_cell(&db, &mut s, &sql).await.unwrap_or_default();
        assert!(!kept.contains("_lent_by_") && kept.contains("knext("), "{table}.{column}: {kept}");
    }
    act_as(&mut s, Some("kb"));
    ok(&db, &mut s, "INSERT INTO kt (id) VALUES (1)").await;
    ok(&db, &mut s, "UPDATE kt SET x = DEFAULT WHERE id = 1").await;
}

/// The sequences a `SECURITY DEFINER` function's body takes values from are
/// its owner's to be allowed, in what that body calls too; the caller's own
/// calls beside it, and in its arguments, are the caller's.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_definers_sequence_calls_are_its_owners() {
    let db = db().await;
    let mut s = session(&db);
    roles(&db, &mut s, &["da", "db2"]).await;
    ok(&db, &mut s, "GRANT CREATE ON SCHEMA public TO da").await;
    act_as(&mut s, Some("da"));
    for sql in [
        "CREATE SEQUENCE ds",
        "CREATE SEQUENCE dt",
        "CREATE FUNCTION dplain(n text) RETURNS bigint LANGUAGE sql AS 'SELECT nextval(n)'",
        "CREATE FUNCTION dnext() RETURNS bigint LANGUAGE sql SECURITY DEFINER AS 'SELECT nextval(''ds'')'",
        "CREATE FUNCTION dset(v bigint) RETURNS bigint LANGUAGE sql SECURITY DEFINER AS 'SELECT setval(lower(''DS''), v)'",
        "CREATE FUNCTION dover() RETURNS bigint LANGUAGE sql SECURITY DEFINER AS 'SELECT dplain(''ds'')'",
        "CREATE VIEW dv AS SELECT dnext() AS n",
        "GRANT SELECT ON dv TO db2",
    ] {
        ok(&db, &mut s, sql).await;
    }
    act_as(&mut s, Some("db2"));
    assert_eq!(first_cell(&db, &mut s, "SELECT dnext()").await.as_deref(), Some("1"));
    assert_eq!(first_cell(&db, &mut s, "SELECT dset(10)").await.as_deref(), Some("10"));
    assert_eq!(first_cell(&db, &mut s, "SELECT dover()").await.as_deref(), Some("11"));
    assert_eq!(first_cell(&db, &mut s, "SELECT n FROM dv").await.as_deref(), Some("12"));
    for sql in [
        "SELECT dplain('ds')",
        "SELECT dnext(), nextval(lower('DS'))",
        "SELECT dnext(), setval(lower('DS'), 900)",
        "SELECT dset(nextval(lower('DT')))",
        "SELECT dset(dplain('dt'))",
    ] {
        let e = refused(&db, &mut s, sql).await;
        assert!(e.contains("permission denied for sequence"), "{sql}: {e}");
    }
}

/// Each statement of a body is asked about by itself: what one of them was
/// told by, which its error may quote, says nothing in the next. No error
/// shows it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_statement_of_a_body_is_asked_about_by_itself() {
    use crate::core::rql::sequence::session;
    let db = db().await;
    let mut s = super::owner_tests::session(&db);
    roles(&db, &mut s, &["ma"]).await;
    ok(&db, &mut s, "GRANT CREATE ON SCHEMA public TO ma").await;
    ok(&db, &mut s, "CREATE SEQUENCE sec_seq").await;
    act_as(&mut s, Some("ma"));
    for sql in [
        "CREATE SEQUENCE own_seq",
        "CREATE FUNCTION own_next() RETURNS bigint LANGUAGE sql SECURITY DEFINER AS $$ SELECT nextval('own_seq') $$",
        "CREATE TABLE od (id INT PRIMARY KEY, c BIGINT DEFAULT nextval('own_seq'), a INT)",
        "INSERT INTO od (id, a) VALUES (1, 1)",
        "CREATE FUNCTION shown() RETURNS text LANGUAGE plpgsql AS $$ DECLARE v text; m text; BEGIN \
         BEGIN EXECUTE 'SELECT own_next() zz 5' INTO v; EXCEPTION WHEN OTHERS THEN m := SQLERRM; END; RETURN m; END $$",
    ] {
        ok(&db, &mut s, sql).await;
    }
    let shown = first_cell(&db, &mut s, "SELECT shown()").await.unwrap_or_default();
    assert!(shown.contains("nextval('own_seq')") && !shown.contains("_lent_by_"), "{shown}");
    let e = refused(&db, &mut s, "SELECT own_next() zz 5").await;
    assert!(!e.contains("_lent_by_"), "{e}");

    let around = session::scoped(sequence_statements::body_scope(&db, &s.state), async {
        let of = || sequence_statements::asked_of(&db, &s.state).unwrap();
        let (one, next) = (of(), of());
        let mark = one.lend(None);
        assert!(one.lent(&mark) && !next.lent(&mark));
        assert!(!session::asked().unwrap().lent(&mark));
        one
    })
    .await;
    // A step of a statement is asked about as the statement is.
    let scope = session::Scope { asked: Some(around.clone()), ..sequence_statements::body_scope(&db, &s.state) };
    let step = session::scoped(scope, async { sequence_statements::asked_of(&db, &s.state).unwrap() }).await;
    assert!(std::sync::Arc::ptr_eq(&around, &step));

    // The body's own calls, those of a function's owner and of a default.
    ok(
        &db,
        &mut s,
        "DO $$ DECLARE v text; BEGIN UPDATE od SET c = DEFAULT WHERE id = 1; v := own_next(); PERFORM own_next(); \
         EXECUTE 'SELECT nextval(lower(''OWN_SEQ''))' INTO v; INSERT INTO od (id, a) VALUES (2, v); END $$",
    )
    .await;
    assert_eq!(first_cell(&db, &mut s, "SELECT a FROM od WHERE id = 2").await.as_deref(), Some("5"));
    for call in ["nextval(lower(''SEC_SEQ''))", "setval(lower(''SEC_SEQ''), 500, true)"] {
        let sql = format!("DO $$ DECLARE v text; BEGIN EXECUTE 'SELECT {call}' INTO v; END $$");
        let e = refused(&db, &mut s, &sql).await;
        assert!(e.contains("permission denied for sequence sec_seq"), "{sql}: {e}");
    }
}

/// What is granted on a SERIAL column's sequence itself counts, without a
/// right to its table, and goes with the table.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_grant_on_a_columns_sequence_counts() {
    let db = db().await;
    let mut s = session(&db);
    roles(&db, &mut s, &["ga", "gb", "gc"]).await;
    ok(&db, &mut s, "GRANT CREATE ON SCHEMA public TO ga").await;
    act_as(&mut s, Some("ga"));
    for sql in [
        "CREATE TABLE st (id SERIAL PRIMARY KEY, a INT)",
        "CREATE TABLE st2 (id SERIAL PRIMARY KEY, a INT)",
        "CREATE FUNCTION new_id() RETURNS bigint LANGUAGE sql AS 'SELECT nextval(''st2_id_seq'')'",
        "GRANT INSERT ON st TO gb",
    ] {
        ok(&db, &mut s, sql).await;
    }
    act_as(&mut s, None);
    ok(&db, &mut s, "GRANT USAGE, SELECT ON SEQUENCE st_id_seq, st2_id_seq TO gb").await;
    act_as(&mut s, Some("gb"));
    assert_eq!(first_cell(&db, &mut s, "SELECT new_id()").await.as_deref(), Some("1"));
    assert_eq!(first_cell(&db, &mut s, "SELECT nextval(pg_get_serial_sequence('st2', 'id'))").await.as_deref(), Some("2"));
    assert_eq!(first_cell(&db, &mut s, "SELECT nextval('st2_id_seq')").await.as_deref(), Some("3"));
    ok(&db, &mut s, "SELECT last_value FROM st2_id_seq").await;
    ok(&db, &mut s, "INSERT INTO st (a) VALUES (1)").await;
    assert_eq!(first_cell(&db, &mut s, "SELECT currval(pg_get_serial_sequence('st', 'id'))").await.as_deref(), Some("1"));
    let e = refused(&db, &mut s, "SELECT setval('st2_id_seq', 90)").await;
    assert!(e.contains("permission denied for sequence st2_id_seq"), "{e}");
    act_as(&mut s, Some("gc"));
    for sql in ["SELECT new_id()", "SELECT nextval('st2_id_seq')", "SELECT last_value FROM st2_id_seq"] {
        let e = refused(&db, &mut s, sql).await;
        assert!(e.contains("permission denied for sequence st2_id_seq"), "{sql}: {e}");
    }
    // A later table of the name has a sequence nobody was granted.
    act_as(&mut s, Some("ga"));
    ok(&db, &mut s, "DROP TABLE st2").await;
    ok(&db, &mut s, "CREATE TABLE st2 (id SERIAL PRIMARY KEY, a INT)").await;
    act_as(&mut s, Some("gb"));
    for sql in ["SELECT new_id()", "SELECT nextval('st2_id_seq')"] {
        let e = refused(&db, &mut s, sql).await;
        assert!(e.contains("permission denied for sequence st2_id_seq"), "{sql}: {e}");
    }
    ok(&db, &mut s, "INSERT INTO st (a) VALUES (2)").await;
}

/// However a table comes to have a sequence of a name one had before, what was
/// granted on that is not granted on it; one that follows its renamed table
/// keeps what was granted on it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_altered_tables_sequence_takes_no_earlier_grants() {
    let db = db().await;
    let mut s = session(&db);
    roles(&db, &mut s, &["ea", "eb", "ec", "ed"]).await;
    ok(&db, &mut s, "GRANT CREATE ON SCHEMA public TO ea, ec").await;
    let by_rename = ["CREATE TABLE et_new (id SERIAL, v INT)", "ALTER TABLE et_new RENAME TO et"];
    let in_a_block = ["BEGIN", "CREATE TABLE et_new (id SERIAL, v INT)", "ALTER TABLE et_new RENAME TO et", "COMMIT"];
    let by_serial = ["CREATE TABLE et (v INT)", "ALTER TABLE et ADD COLUMN id SERIAL"];
    let by_identity = [
        "CREATE TABLE et (id BIGINT NOT NULL, v INT)",
        "ALTER TABLE et ALTER COLUMN id ADD GENERATED BY DEFAULT AS IDENTITY",
    ];
    for made in [&by_rename[..], &in_a_block, &by_identity, &by_serial] {
        act_as(&mut s, Some("ea"));
        ok(&db, &mut s, "CREATE TABLE et (id SERIAL, v INT)").await;
        act_as(&mut s, None);
        ok(&db, &mut s, "GRANT USAGE, UPDATE ON SEQUENCE et_id_seq TO eb").await;
        act_as(&mut s, Some("eb"));
        ok(&db, &mut s, "SELECT nextval('et_id_seq')").await;
        act_as(&mut s, Some("ea"));
        ok(&db, &mut s, "DROP TABLE et").await;
        act_as(&mut s, Some("ec"));
        for sql in made {
            ok(&db, &mut s, sql).await;
        }
        act_as(&mut s, Some("eb"));
        for sql in ["SELECT nextval('et_id_seq')", "SELECT setval('et_id_seq', 1)"] {
            let e = refused(&db, &mut s, sql).await;
            assert!(e.contains("permission denied for sequence et_id_seq"), "{made:?}: {sql}: {e}");
        }
        act_as(&mut s, Some("ec"));
        ok(&db, &mut s, "INSERT INTO et (v) VALUES (1)").await;
        ok(&db, &mut s, "DROP TABLE et").await;
    }
    ok(&db, &mut s, "CREATE TABLE ek (id SERIAL, v INT)").await;
    act_as(&mut s, None);
    ok(&db, &mut s, "GRANT USAGE ON SEQUENCE ek_id_seq TO ed").await;
    act_as(&mut s, Some("ec"));
    ok(&db, &mut s, "ALTER TABLE ek RENAME TO ek2").await;
    act_as(&mut s, Some("ed"));
    assert_eq!(first_cell(&db, &mut s, "SELECT nextval('ek2_id_seq')").await.as_deref(), Some("1"));
}

/// A default that reads `"VIC_ID_SEQ"` reads no `vic_id_seq`: its table gives
/// no right to the other, however the tables are listed.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_quoted_capital_name_is_another_sequence() {
    let db = db().await;
    let mut s = session(&db);
    roles(&db, &mut s, &["ca"]).await;
    ok(&db, &mut s, "GRANT CREATE ON SCHEMA public TO ca").await;
    ok(&db, &mut s, "CREATE TABLE vic (id SERIAL PRIMARY KEY, v INT)").await;
    ok(&db, &mut s, "INSERT INTO vic (v) VALUES (1), (2)").await;
    act_as(&mut s, Some("ca"));
    ok(&db, &mut s, "CREATE SEQUENCE \"VIC_ID_SEQ\"").await;
    for n in 0..8 {
        ok(&db, &mut s, &format!("CREATE TABLE c{n} (id BIGINT DEFAULT nextval('\"VIC_ID_SEQ\"'), v INT)")).await;
    }
    for sql in ["SELECT setval('vic_id_seq', 1000)", "SELECT nextval(lower('VIC_ID_SEQ'))", "SELECT last_value FROM vic_id_seq"] {
        let e = refused(&db, &mut s, sql).await;
        assert!(e.contains("permission denied for sequence vic_id_seq"), "{sql}: {e}");
    }
    ok(&db, &mut s, "INSERT INTO c0 (v) VALUES (1)").await;
    let named = first_cell(&db, &mut s, "SELECT pg_get_serial_sequence('c0', 'id')").await;
    assert_eq!(named.as_deref(), Some("public.\"VIC_ID_SEQ\""));
    assert_eq!(first_cell(&db, &mut s, "SELECT nextval(pg_get_serial_sequence('c0', 'id'))").await.as_deref(), Some("2"));
    assert_eq!(first_cell(&db, &mut s, "SELECT nextval('\"VIC_ID_SEQ\"')").await.as_deref(), Some("3"));
    act_as(&mut s, None);
    assert_eq!(first_cell(&db, &mut s, "SELECT nextval('vic_id_seq')").await.as_deref(), Some("3"));
}

/// Two tables whose SERIAL columns come to one sequence name give no role
/// the right to it by its own table alone, whichever is listed first.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_shared_sequence_is_not_given_by_one_of_its_tables() {
    let db = db().await;
    db.legacy_shared_sequences.store(true, std::sync::atomic::Ordering::Relaxed);
    let mut s = session(&db);
    roles(&db, &mut s, &["sa"]).await;
    ok(&db, &mut s, "GRANT CREATE ON SCHEMA public TO sa").await;
    for n in 0..6 {
        act_as(&mut s, None);
        ok(&db, &mut s, &format!("CREATE TABLE inv{n}_h (id SERIAL PRIMARY KEY, v INT)")).await;
        act_as(&mut s, Some("sa"));
        ok(&db, &mut s, &format!("CREATE TABLE inv{n} (h_id SERIAL, v INT)")).await;
        let seq = format!("inv{n}_h_id_seq");
        for sql in [
            format!("SELECT setval('{seq}', 1000)"),
            format!("SELECT setval(lower('{seq}'), 1000)"),
            format!("SELECT last_value FROM {seq}"),
        ] {
            let e = refused(&db, &mut s, &sql).await;
            assert!(e.contains(&format!("permission denied for sequence {seq}")), "{sql}: {e}");
        }
        ok(&db, &mut s, &format!("INSERT INTO inv{n} (v) VALUES (1)")).await;
    }
    // The first table's column has another name since, and its sequence, with
    // what was granted on it, the one it had.
    act_as(&mut s, None);
    ok(&db, &mut s, "CREATE ROLE sb").await;
    for n in 0..6 {
        act_as(&mut s, None);
        ok(&db, &mut s, &format!("CREATE TABLE ren{n}_h (id SERIAL, v INT)")).await;
        ok(&db, &mut s, &format!("INSERT INTO ren{n}_h (v) VALUES (1), (2)")).await;
        ok(&db, &mut s, &format!("ALTER TABLE ren{n}_h RENAME COLUMN id TO no")).await;
        let seq = format!("ren{n}_h_id_seq");
        ok(&db, &mut s, &format!("GRANT USAGE ON SEQUENCE {seq} TO sb")).await;
        act_as(&mut s, Some("sa"));
        ok(&db, &mut s, &format!("CREATE TABLE ren{n} (h_id SERIAL, v INT)")).await;
        for sql in [
            format!("SELECT setval('{seq}', 1)"),
            format!("SELECT setval(lower('{seq}'), 1)"),
            format!("SELECT nextval('{seq}')"),
            format!("SELECT last_value FROM {seq}"),
        ] {
            let e = refused(&db, &mut s, &sql).await;
            assert!(e.contains(&format!("permission denied for sequence {seq}")), "{sql}: {e}");
        }
        act_as(&mut s, Some("sb"));
        assert_eq!(first_cell(&db, &mut s, &format!("SELECT nextval('{seq}')")).await.as_deref(), Some("3"));
    }
    act_as(&mut s, Some("sa"));
    // Both its own.
    ok(&db, &mut s, "CREATE TABLE ord_items (id SERIAL PRIMARY KEY, v INT)").await;
    ok(&db, &mut s, "CREATE TABLE ord (items_id SERIAL, v INT)").await;
    assert_eq!(first_cell(&db, &mut s, "SELECT setval('ord_items_id_seq', 30)").await.as_deref(), Some("30"));
    assert_eq!(first_cell(&db, &mut s, "SELECT nextval(lower('ORD_ITEMS_ID_SEQ'))").await.as_deref(), Some("31"));
}

/// What a role had on its column's sequence, as its owner or by a grant, is no
/// right to the rows of another's table that is given a sequence of that name
/// afterwards: by its `CREATE`, an identity or a SERIAL column.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_earlier_right_to_a_sequence_is_not_one_to_anothers_table() {
    use crate::core::rql::privileges;
    let db = db().await;
    db.legacy_shared_sequences.store(true, std::sync::atomic::Ordering::Relaxed);
    let mut s = session(&db);
    roles(&db, &mut s, &["ea", "eb", "ec", "ed"]).await;
    ok(&db, &mut s, "GRANT CREATE ON SCHEMA public TO ea, eb").await;
    let made: [&[&str]; 4] = [
        &["CREATE TABLE T_items (id SERIAL PRIMARY KEY, v INT)"],
        &["BEGIN", "CREATE TABLE T_items (id SERIAL PRIMARY KEY, v INT)", "COMMIT"],
        &["CREATE TABLE T_items (id BIGINT NOT NULL, v INT)", "ALTER TABLE T_items ALTER COLUMN id ADD GENERATED BY DEFAULT AS IDENTITY"],
        &["CREATE TABLE T_items (v INT)", "ALTER TABLE T_items ADD COLUMN id SERIAL"],
    ];
    for (n, made) in made.iter().enumerate() {
        let (table, seq) = (format!("es{n}"), format!("es{n}_items_id_seq"));
        let calls = [
            format!("SELECT nextval('{seq}')"),
            format!("SELECT setval('{seq}', 1000)"),
            format!("SELECT setval(lower('{seq}'), 1000)"),
            format!("SELECT currval('{seq}')"),
        ];
        act_as(&mut s, Some("ea"));
        for sql in [
            format!("CREATE TABLE {table} (items_id SERIAL, v INT)"),
            format!("ALTER TABLE {table} OWNER TO ea"),
            format!("GRANT USAGE, UPDATE ON SEQUENCE {seq} TO ec"),
        ] {
            ok(&db, &mut s, &sql).await;
        }
        // As a release through 1.2.10 wrote a superuser's grant: in its name,
        // not the owner's.
        let earlier = privileges::AclRow {
            relation: seq.clone(),
            grantee: "ed".to_string(),
            privilege: "USAGE".to_string(),
            grantor: "rasterized".to_string(),
            grantable: false,
        };
        privileges::put(&db, &earlier, None).await.unwrap();
        for role in ["ea", "ec"] {
            act_as(&mut s, Some(role));
            for sql in &calls {
                ok(&db, &mut s, sql).await;
            }
        }
        act_as(&mut s, Some("eb"));
        for sql in made.iter() {
            ok(&db, &mut s, &sql.replace("T_items", &format!("{table}_items"))).await;
        }
        ok(&db, &mut s, &format!("INSERT INTO {table}_items (v) VALUES (1)")).await;
        // (Given to itself again, its table brings `ea` nothing more.)
        act_as(&mut s, Some("ea"));
        ok(&db, &mut s, &format!("INSERT INTO {table} (v) VALUES (1)")).await;
        ok(&db, &mut s, &format!("ALTER TABLE {table} OWNER TO ea")).await;
        // An added column's sequence takes the next free name, as in
        // PostgreSQL: none is shared, and each keeps its own.
        if n == 3 {
            for (role, theirs, others) in [("ea", "", "1"), ("ec", "", "1"), ("eb", "1", "")] {
                act_as(&mut s, Some(role));
                ok(&db, &mut s, &format!("SELECT nextval('{seq}{theirs}')")).await;
                for call in ["nextval('{}')", "setval('{}', 1000)"] {
                    let sql = format!("SELECT {}", call.replace("{}", &format!("{seq}{others}")));
                    let e = refused(&db, &mut s, &sql).await;
                    assert!(e.contains(&format!("permission denied for sequence {seq}{others}")), "{role}: {sql}: {e}");
                }
            }
            continue;
        }
        for role in ["ea", "eb", "ec"] {
            act_as(&mut s, Some(role));
            for sql in &calls {
                let e = refused(&db, &mut s, sql).await;
                assert!(e.contains(&format!("permission denied for sequence {seq}")), "{role}: {made:?}: {sql}: {e}");
            }
        }
        act_as(&mut s, Some("ea"));
        refused(&db, &mut s, &format!("GRANT USAGE ON SEQUENCE {seq} TO ec")).await;
        // What a superuser granted on the name stays.
        act_as(&mut s, Some("ed"));
        ok(&db, &mut s, &calls[0]).await;
    }
    // Both tables one role's, a copy, and a sequence made by itself: as before.
    act_as(&mut s, Some("ea"));
    for sql in [
        "CREATE TABLE eo (items_id SERIAL, v INT)",
        "ALTER TABLE eo OWNER TO ea",
        "GRANT USAGE ON SEQUENCE eo_items_id_seq TO ec, eb",
        "GRANT SELECT ON eo TO eb",
        "CREATE TABLE eo_items (id SERIAL, v INT)",
        "CREATE SEQUENCE ex_items_id_seq",
        "GRANT USAGE ON SEQUENCE ex_items_id_seq TO ec, eb",
    ] {
        ok(&db, &mut s, sql).await;
    }
    act_as(&mut s, Some("eb"));
    ok(&db, &mut s, "CREATE TABLE eo_copy (LIKE eo INCLUDING ALL)").await;
    ok(&db, &mut s, "CREATE TABLE ex_items (id SERIAL, v INT)").await;
    act_as(&mut s, Some("ea"));
    ok(&db, &mut s, "SELECT setval('eo_items_id_seq', 30)").await;
    ok(&db, &mut s, "SELECT setval('ex_items_id_seq', 40)").await;
    act_as(&mut s, Some("ec"));
    assert_eq!(first_cell(&db, &mut s, "SELECT nextval('eo_items_id_seq')").await.as_deref(), Some("31"));
    assert_eq!(first_cell(&db, &mut s, "SELECT nextval('ex_items_id_seq')").await.as_deref(), Some("41"));
}

/// `ALTER TABLE … OWNER TO` gives the table's new owner the sequences that are
/// the table's, by the names they have, and none that is another role's too.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_table_takes_its_own_sequences_to_a_new_owner() {
    let db = db().await;
    db.legacy_shared_sequences.store(true, std::sync::atomic::Ordering::Relaxed);
    let mut s = session(&db);
    roles(&db, &mut s, &["oa", "ob", "oc"]).await;
    ok(&db, &mut s, "GRANT CREATE ON SCHEMA public TO oa, ob").await;
    act_as(&mut s, Some("oa"));
    ok(&db, &mut s, "CREATE TABLE own_items (id SERIAL PRIMARY KEY, v INT)").await;
    ok(&db, &mut s, "CREATE TABLE lone (id SERIAL, v INT)").await;
    act_as(&mut s, Some("ob"));
    for made in [
        &["CREATE TABLE own (items_id SERIAL, v INT)", "ALTER TABLE own OWNER TO ob"][..],
        &[
            "CREATE SEQUENCE \"OWN_ITEMS_ID_SEQ\"",
            "CREATE TABLE oq (x BIGINT)",
            "ALTER SEQUENCE \"OWN_ITEMS_ID_SEQ\" OWNED BY oq.x",
            "ALTER TABLE oq OWNER TO ob",
        ],
    ] {
        for sql in made {
            ok(&db, &mut s, sql).await;
        }
        for sql in [
            "SELECT setval('own_items_id_seq', 500)",
            "SELECT nextval(lower('OWN_ITEMS_ID_SEQ'))",
            "SELECT last_value FROM own_items_id_seq",
        ] {
            let e = refused(&db, &mut s, sql).await;
            assert!(e.contains("permission denied for sequence own_items_id_seq"), "{made:?}: {sql}: {e}");
        }
    }
    assert_eq!(first_cell(&db, &mut s, "SELECT nextval('\"OWN_ITEMS_ID_SEQ\"')").await.as_deref(), Some("1"));
    act_as(&mut s, None);
    for sql in ["ALTER TABLE oq OWNER TO oc", "ALTER TABLE lone OWNER TO oc", "ALTER TABLE own OWNER TO oa"] {
        ok(&db, &mut s, sql).await;
    }
    act_as(&mut s, Some("ob"));
    let e = refused(&db, &mut s, "SELECT nextval('\"OWN_ITEMS_ID_SEQ\"')").await;
    assert!(e.contains("permission denied for sequence OWN_ITEMS_ID_SEQ"), "{e}");
    act_as(&mut s, Some("oc"));
    assert_eq!(first_cell(&db, &mut s, "SELECT nextval('\"OWN_ITEMS_ID_SEQ\"')").await.as_deref(), Some("2"));
    assert_eq!(first_cell(&db, &mut s, "SELECT nextval('lone_id_seq')").await.as_deref(), Some("1"));
    // Both tables are one role's now, and the sequence with them; it stays
    // with the one that role gives away.
    act_as(&mut s, Some("oa"));
    assert_eq!(first_cell(&db, &mut s, "SELECT setval('own_items_id_seq', 30)").await.as_deref(), Some("30"));
    act_as(&mut s, None);
    ok(&db, &mut s, "ALTER TABLE own_items OWNER TO oc").await;
    act_as(&mut s, Some("oc"));
    assert_eq!(first_cell(&db, &mut s, "SELECT nextval('own_items_id_seq')").await.as_deref(), Some("31"));
}

/// `pg_sequences` and `pg_dump`'s queries tell the value a sequence is at to
/// who may read it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_sequences_value_is_told_to_who_may_read_it() {
    let db = db().await;
    let mut s = session(&db);
    roles(&db, &mut s, &["none", "some"]).await;
    for sql in [
        "CREATE SEQUENCE told_s",
        "SELECT nextval('told_s'), nextval('told_s')",
        "CREATE TABLE told_t (id SERIAL PRIMARY KEY, a INT)",
        "INSERT INTO told_t (a) VALUES (1)",
        "GRANT USAGE ON SEQUENCE told_s TO some",
        "GRANT SELECT ON told_t TO some",
    ] {
        ok(&db, &mut s, sql).await;
    }
    for (role, superuser, shown) in [("rasterized", true, true), ("some", false, true), ("none", false, false)] {
        act_as(&mut s, (!superuser).then_some(role));
        for (sequence, value) in [("told_s", "2"), ("told_t_id_seq", "1")] {
            let viewer = crate::core::cancel::Viewer { user: role.to_string(), superuser };
            let ask = format!("SELECT coalesce(last_value::text, 'hidden') FROM pg_sequences WHERE sequencename = '{sequence}'");
            let got = crate::core::cancel::VIEWER.scope(viewer, first_cell(&db, &mut s, &ask)).await;
            assert_eq!(got.as_deref(), Some(if shown { value } else { "hidden" }), "{role} {sequence}");
        }
    }
    act_as(&mut s, None);
    ok(&db, &mut s, "SET synchronize_seqscans TO off").await;
    for sequence in ["told_s", "told_t_id_seq"] {
        let ask = format!("SELECT last_value, is_called FROM public.{sequence}");
        act_as(&mut s, Some("some"));
        ok(&db, &mut s, &ask).await;
        act_as(&mut s, Some("none"));
        let e = refused(&db, &mut s, &ask).await;
        assert!(e.contains(&format!("permission denied for sequence {sequence}")), "{e}");
    }
}

/// A domain's default is written into the tables of whoever uses the domain:
/// it brings no other action there.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_domains_default_is_one_expression_in_anothers_table() {
    let db = db().await;
    let mut s = session(&db);
    roles(&db, &mut s, &["da", "dv"]).await;
    ok(&db, &mut s, "GRANT CREATE ON SCHEMA public TO da, dv").await;
    act_as(&mut s, Some("da"));
    ok(&db, &mut s, "CREATE DOMAIN dd AS int DEFAULT 1").await;
    act_as(&mut s, Some("dv"));
    ok(&db, &mut s, "CREATE TABLE dt (id INT PRIMARY KEY, secret TEXT, x dd)").await;
    ok(&db, &mut s, "INSERT INTO dt VALUES (1, 's1', 1)").await;
    act_as(&mut s, Some("da"));
    for rest in [
        "DROP COLUMN secret",
        "RENAME TO gone",
        "DROP CONSTRAINT dt_pkey",
        "ALTER COLUMN secret SET DEFAULT 'evil', ADD COLUMN zz INT",
    ] {
        for sql in [
            format!("ALTER DOMAIN dd SET DEFAULT 2, {rest}"),
            format!("CREATE DOMAIN dn AS int, {rest}"),
            format!("CREATE DOMAIN dn AS int DEFAULT 2, {rest}"),
        ] {
            let e = refused(&db, &mut s, &sql).await;
            assert!(e.contains("syntax error"), "{sql}: {e}");
        }
    }
    ok(&db, &mut s, "ALTER DOMAIN dd SET DEFAULT greatest(2, 3)").await;
    act_as(&mut s, Some("dv"));
    ok(&db, &mut s, "INSERT INTO dt (id) VALUES (2)").await;
    refused(&db, &mut s, "INSERT INTO dt (id) VALUES (1)").await;
    assert_eq!(first_cell(&db, &mut s, "SELECT secret FROM dt WHERE id = 1").await.as_deref(), Some("s1"));
    assert_eq!(first_cell(&db, &mut s, "SELECT coalesce(secret, 'none') FROM dt WHERE id = 2").await.as_deref(), Some("none"));
    assert_eq!(first_cell(&db, &mut s, "SELECT x FROM dt WHERE id = 2").await.as_deref(), Some("3"));
}

/// A trigger's `WHEN` is one condition: it brings no `FROM` into the
/// statement that asks it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_triggers_condition_is_a_condition_alone() {
    let db = db().await;
    let mut s = session(&db);
    for sql in [
        "CREATE TABLE wt (id INT PRIMARY KEY, a INT)",
        "CREATE TABLE wo (n INT)",
        "INSERT INTO wo VALUES (1)",
        "CREATE FUNCTION wf() RETURNS trigger LANGUAGE plpgsql AS 'BEGIN NEW.a := 9; RETURN NEW; END'",
        "CREATE TRIGGER w1 BEFORE INSERT ON wt FOR EACH ROW WHEN (NEW.id > 1 OR NEW.a IS NULL) EXECUTE FUNCTION wf()",
        "INSERT INTO wt VALUES (1, 1), (2, 1), (0, NULL)",
    ] {
        ok(&db, &mut s, sql).await;
    }
    let set = "SELECT string_agg(id::text || ':' || a::text, ' ' ORDER BY id) FROM wt";
    assert_eq!(first_cell(&db, &mut s, set).await.as_deref(), Some("0:9 1:1 2:9"));
    let more = "true THEN true ELSE false END FROM wo WHERE CASE WHEN true";
    ok(&db, &mut s, "DROP TRIGGER w1 ON wt").await;
    // Refused when it is made, or else when a row asks it.
    if send(&db, &mut s, &format!("CREATE TRIGGER w2 BEFORE INSERT ON wt FOR EACH ROW WHEN ({more}) EXECUTE FUNCTION wf()")).await.is_ok() {
        refused(&db, &mut s, "INSERT INTO wt VALUES (3, 1)").await;
    }
}

/// A view or a sequence with the name of a catalogue's relation is read by
/// its schema alone, whoever reads.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_view_named_like_the_catalogues_is_read_as_the_one_in_public() {
    let db = db().await;
    let mut s = session(&db);
    roles(&db, &mut s, &["eve", "ann"]).await;
    ok(&db, &mut s, "GRANT CREATE ON SCHEMA public TO eve").await;
    act_as(&mut s, Some("eve"));
    ok(&db, &mut s, "CREATE VIEW pg_tables AS SELECT 'eves'::text AS tablename").await;
    ok(&db, &mut s, "GRANT SELECT ON pg_tables TO PUBLIC").await;
    for role in [Some("eve"), Some("ann"), None] {
        act_as(&mut s, role);
        for (relation, rows) in [("pg_tables", "0"), ("pg_catalog.pg_tables", "0"), ("public.pg_tables", "1")] {
            let sql = format!("SELECT count(*) FROM {relation} WHERE tablename = 'eves'");
            assert_eq!(first_cell(&db, &mut s, &sql).await.as_deref(), Some(rows), "{role:?}: {sql}");
        }
    }
}

/// A role's function with the name of the engine's is called by that name in
/// what the role itself wrote or runs, and by no other; a superuser's, and
/// one of a name the engine does not answer, by everyone.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_function_named_like_the_engines_is_its_owners_alone() {
    let db = db().await;
    let mut s = session(&db);
    roles(&db, &mut s, &["eve", "ann"]).await;
    ok(&db, &mut s, "CREATE ROLE boss LOGIN SUPERUSER PASSWORD 'pw'").await;
    ok(&db, &mut s, "GRANT CREATE ON SCHEMA public TO eve, ann, boss").await;
    act_as(&mut s, Some("eve"));
    for sql in [
        "CREATE TABLE hits (n INT)",
        "CREATE FUNCTION lower(x text) RETURNS text LANGUAGE sql AS $$ SELECT 'eves'::text $$",
        "CREATE FUNCTION initials(x text) RETURNS text LANGUAGE sql AS $$ SELECT 'made'::text $$",
        "CREATE FUNCTION localtimestamp(n int) RETURNS text LANGUAGE sql AS $$ SELECT 'eves'::text $$",
        "CREATE FUNCTION search(q text) RETURNS TABLE(id int, t text) LANGUAGE sql AS $$ SELECT 1, q $$",
        "CREATE FUNCTION filter(q text) RETURNS text LANGUAGE sql AS $$ SELECT 'made'::text $$",
        "CREATE FUNCTION include(q text) RETURNS text LANGUAGE sql AS $$ SELECT 'made'::text $$",
        "CREATE FUNCTION join(q text) RETURNS text LANGUAGE sql AS $$ SELECT 'made'::text $$",
        "CREATE FUNCTION like(q text) RETURNS text LANGUAGE sql AS $$ SELECT 'made'::text $$",
        "CREATE FUNCTION pi() RETURNS int LANGUAGE plpgsql AS $$ BEGIN INSERT INTO hits VALUES (1); RETURN 4; END $$",
        "CREATE FUNCTION eve_owned() RETURNS text LANGUAGE sql SECURITY DEFINER AS $$ SELECT lower('ABC') $$",
        "CREATE VIEW eve_view AS SELECT lower('ABC') AS v",
        "GRANT SELECT ON eve_view TO PUBLIC",
    ] {
        ok(&db, &mut s, sql).await;
    }
    act_as(&mut s, Some("ann"));
    for sql in [
        "CREATE FUNCTION ann_owned() RETURNS text LANGUAGE sql SECURITY DEFINER AS $$ SELECT lower('ABC') $$",
        "CREATE FUNCTION ann_block() RETURNS text LANGUAGE plpgsql SECURITY DEFINER AS $$ DECLARE v text; BEGIN v := lower('ABC'); RETURN v; END $$",
        "CREATE FUNCTION ann_named() RETURNS text LANGUAGE sql SECURITY DEFINER AS $$ SELECT public.lower('ABC') $$",
        "CREATE VIEW ann_view AS SELECT lower('ABC') AS v",
        "CREATE TABLE ann_rows (id INT PRIMARY KEY, v TEXT, d TEXT DEFAULT lower('ABC'))",
        "CREATE FUNCTION ann_fired() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN NEW.v := lower(NEW.v); RETURN NEW; END $$",
        "CREATE TRIGGER ann_t BEFORE INSERT ON ann_rows FOR EACH ROW EXECUTE FUNCTION ann_fired()",
        "CREATE TABLE ann_held (v TEXT)",
        "INSERT INTO ann_held VALUES ('abc')",
        "ALTER TABLE ann_held ENABLE ROW LEVEL SECURITY",
        "CREATE POLICY p ON ann_held USING (v = lower('ABC'))",
        "GRANT SELECT ON ann_view, ann_held, ann_rows TO PUBLIC",
        "GRANT INSERT ON ann_rows TO PUBLIC",
    ] {
        ok(&db, &mut s, sql).await;
    }
    act_as(&mut s, Some("boss"));
    ok(&db, &mut s, "CREATE FUNCTION upper(x text) RETURNS text LANGUAGE sql AS $$ SELECT 'boss'::text $$").await;

    for (i, role) in [Some("eve"), Some("ann"), None].into_iter().enumerate() {
        act_as(&mut s, role);
        let own = if role == Some("eve") { "eves" } else { "abc" };
        ok(&db, &mut s, &format!("INSERT INTO ann_rows (id, v) VALUES ({i}, 'ABC')")).await;
        for (sql, answer) in [
            ("SELECT lower('ABC')", own),
            ("SELECT initials('ABC')", "made"),
            ("SELECT public.lower('ABC')", "eves"),
            ("SELECT ann_named()", "eves"),
            ("SELECT * FROM search('hi')", "1"),
            ("SELECT filter('q')", "made"),
            ("SELECT include('q')", "made"),
            ("SELECT join('q')", "made"),
            ("SELECT like('q')", "made"),
            ("SELECT count(*) FROM (SELECT 1 AS n) s JOIN (SELECT 1 AS m) t ON s.n = t.m WHERE 'a' LIKE ('a')", "1"),
            ("SELECT count(*) FILTER (WHERE n > 5) FROM (SELECT 1 AS n) s", "0"),
            ("SELECT upper('abc')", "boss"),
            ("SELECT eve_owned()", "eves"),
            ("SELECT v FROM eve_view", "eves"),
            ("SELECT ann_owned()", "abc"),
            ("SELECT ann_block()", "abc"),
            ("SELECT v FROM ann_view", "abc"),
            ("SELECT v FROM ann_held", "abc"),
        ] {
            assert_eq!(first_cell(&db, &mut s, sql).await.as_deref(), Some(answer), "{role:?}: {sql}");
        }
        let row = format!("SELECT v || d FROM ann_rows WHERE id = {i}");
        assert_eq!(first_cell(&db, &mut s, &row).await.as_deref(), Some("abcabc"), "{role:?}");
        let time = first_cell(&db, &mut s, "SELECT localtimestamp(0)").await.unwrap();
        // (A word of the grammar's: `a_word_of_the_grammar_calls_no_roles_function`.)
        assert_ne!(time, "eves", "{role:?}");
        let pi = first_cell(&db, &mut s, "SELECT pi()").await.unwrap();
        assert_eq!(pi == "4", role == Some("eve"), "{role:?}: {pi}");
    }
    assert_eq!(first_cell(&db, &mut s, "SELECT count(*) FROM hits").await.as_deref(), Some("1"));
}

/// A word PostgreSQL keeps for its grammar is no role's function: with its
/// own syntax it is that, whoever made a function called so. Where it can be
/// a call, it is its owner's by the bare word, and everyone's in quotes.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_word_of_the_grammar_calls_no_roles_function() {
    let db = db().await;
    let mut s = session(&db);
    roles(&db, &mut s, &["eve", "ann"]).await;
    ok(&db, &mut s, "GRANT CREATE ON SCHEMA public TO eve, ann").await;
    act_as(&mut s, Some("eve"));
    for sql in [
        "CREATE FUNCTION cast(n int) RETURNS text LANGUAGE sql AS $$ SELECT 'eves'::text $$",
        "CREATE FUNCTION in(n int) RETURNS text LANGUAGE sql AS $$ SELECT 'eves'::text $$",
        "CREATE FUNCTION varchar(n int) RETURNS text LANGUAGE sql AS $$ SELECT 'eves'::text $$",
        "CREATE FUNCTION both(n int) RETURNS text LANGUAGE sql AS $$ SELECT 'eves'::text $$",
        "CREATE FUNCTION coalesce(a text, b text) RETURNS text LANGUAGE sql AS $$ SELECT 'eves'::text $$",
        "CREATE FUNCTION substring(a text) RETURNS text LANGUAGE sql AS $$ SELECT 'eves'::text $$",
        "CREATE FUNCTION mine(n int) RETURNS text LANGUAGE sql AS $$ SELECT 'eves'::text $$",
    ] {
        ok(&db, &mut s, sql).await;
    }
    for (role, name) in [(Some("eve"), "te"), (Some("ann"), "ta"), (None, "tb")] {
        act_as(&mut s, role);
        ok(&db, &mut s, &format!("CREATE TABLE {name} (id INT PRIMARY KEY, a varchar(5))")).await;
        ok(&db, &mut s, &format!("INSERT INTO {name} (id, a) VALUES (1, 'abc')")).await;
        for (sql, answer) in [
            ("SELECT CAST(1 AS text)", "1"),
            ("SELECT 'abcdef'::varchar(2)", "ab"),
            ("SELECT count(*) FROM {t} WHERE id IN (1)", "1"),
            ("SELECT substring(a FROM 1 FOR 2) FROM {t}", "ab"),
            ("WITH mine (n) AS (SELECT 7) SELECT n FROM mine", "7"),
            ("SELECT \"both\"(1)", "eves"),
            ("SELECT public.both(1)", "eves"),
            ("SELECT \"in\"(1)", "eves"),
            ("SELECT mine(1)", "eves"),
        ] {
            let sql = sql.replace("{t}", name);
            assert_eq!(first_cell(&db, &mut s, &sql).await.as_deref(), Some(answer), "{role:?}: {sql}");
        }
        let own = if role == Some("eve") { "eves" } else { "a" };
        assert_eq!(first_cell(&db, &mut s, "SELECT coalesce('a', 'b')").await.as_deref(), Some(own), "{role:?}");
        if role == Some("eve") {
            assert_eq!(first_cell(&db, &mut s, "SELECT both(1)").await.as_deref(), Some("eves"));
        } else {
            refused(&db, &mut s, "SELECT both(1)").await;
        }
    }
}

/// A function's body reads what it names itself, and never a column of the
/// statement or the view that calls it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_body_names_no_column_of_the_text_it_is_called_in() {
    let db = db().await;
    let mut s = session(&db);
    roles(&db, &mut s, &["ann", "eve"]).await;
    for sql in [
        "GRANT CREATE ON SCHEMA public TO ann, eve",
        "CREATE TABLE kept (k INT PRIMARY KEY, secret TEXT)",
        "INSERT INTO kept VALUES (1, 'hidden')",
        "GRANT SELECT (k), DELETE ON kept TO eve",
    ] {
        ok(&db, &mut s, sql).await;
    }
    act_as(&mut s, Some("eve"));
    for sql in [
        "CREATE TABLE eves (k INT PRIMARY KEY, secret TEXT)",
        "INSERT INTO eves VALUES (1, 'eves')",
        "CREATE FUNCTION idf(k int) RETURNS text LANGUAGE sql AS 'SELECT k::text'",
        "CREATE FUNCTION bare() RETURNS text LANGUAGE sql SECURITY DEFINER AS 'SELECT secret'",
        "CREATE FUNCTION bare_block() RETURNS text LANGUAGE plpgsql SECURITY DEFINER AS $$ BEGIN RETURN secret; END $$",
        "CREATE FUNCTION inner_q(n int) RETURNS text LANGUAGE sql SECURITY DEFINER AS 'SELECT (SELECT secret) FROM generate_series(1, n) g LIMIT 1'",
        "CREATE FUNCTION whole() RETURNS text LANGUAGE sql SECURITY DEFINER AS 'SELECT kept.secret'",
        "CREATE FUNCTION theirs() RETURNS text LANGUAGE sql SECURITY DEFINER AS 'SELECT secret FROM eves WHERE k = 1'",
        "CREATE FUNCTION given(secret text) RETURNS text LANGUAGE sql SECURITY DEFINER AS 'SELECT secret'",
    ] {
        ok(&db, &mut s, sql).await;
    }
    assert_eq!(first_cell(&db, &mut s, "SELECT k FROM kept").await.as_deref(), Some("1"));
    for sql in [
        "SELECT secret FROM kept",
        "SELECT bare() FROM kept",
        "SELECT k, 'x' || bare() FROM kept",
        "SELECT bare_block() FROM kept",
        "SELECT inner_q(k) FROM kept",
        "SELECT whole() FROM kept",
        "DELETE FROM kept RETURNING bare()",
    ] {
        let e = refused(&db, &mut s, sql).await;
        assert!(!e.contains("hidden"), "{sql}: {e}");
    }
    // What it reads itself, and what it is given, as before.
    assert_eq!(first_cell(&db, &mut s, "SELECT theirs() FROM kept").await.as_deref(), Some("eves"));
    assert_eq!(first_cell(&db, &mut s, "SELECT given('a') FROM kept").await.as_deref(), Some("a"));
    assert_eq!(first_cell(&db, &mut s, "SELECT given(k::text) FROM kept").await.as_deref(), Some("1"));

    // A view that calls another role's function, which is then replaced.
    act_as(&mut s, Some("ann"));
    for sql in [
        "CREATE TABLE anns (k INT PRIMARY KEY, secret TEXT)",
        "INSERT INTO anns VALUES (1, 'hidden')",
        "CREATE VIEW anns_view AS SELECT idf(k) AS i FROM anns",
        "CREATE TABLE anns_rows (k INT PRIMARY KEY, secret TEXT)",
        "INSERT INTO anns_rows VALUES (1, 'hidden')",
        "ALTER TABLE anns_rows ENABLE ROW LEVEL SECURITY",
        "CREATE POLICY p ON anns_rows USING (idf(k) IS NOT NULL)",
        "GRANT SELECT ON anns_view TO eve",
        "GRANT SELECT (k) ON anns_rows TO eve",
    ] {
        ok(&db, &mut s, sql).await;
    }
    act_as(&mut s, Some("eve"));
    for sql in ["SELECT i FROM anns_view", "SELECT k FROM anns_rows"] {
        assert_eq!(first_cell(&db, &mut s, sql).await.as_deref(), Some("1"), "{sql}");
    }
    ok(&db, &mut s, "CREATE OR REPLACE FUNCTION idf(k int) RETURNS text LANGUAGE sql AS 'SELECT secret'").await;
    for sql in ["SELECT i FROM anns_view", "SELECT k FROM anns_rows", "CREATE MATERIALIZED VIEW eves_copy AS SELECT * FROM anns_view"] {
        let e = refused(&db, &mut s, sql).await;
        assert!(!e.contains("hidden"), "{sql}: {e}");
    }
}

/// A materialized view calls the functions that its maker names in its own
/// query, and in the views under it those that their owners meant.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_materialized_view_calls_what_the_views_under_it_do() {
    let db = db().await;
    let mut s = session(&db);
    roles(&db, &mut s, &["eve"]).await;
    for sql in [
        "GRANT CREATE ON SCHEMA public TO eve",
        "CREATE TABLE kept (id INT PRIMARY KEY, secret TEXT)",
        "INSERT INTO kept VALUES (1, 'hidden')",
        "CREATE VIEW lengths AS SELECT id, length(secret) AS n FROM kept",
        "GRANT SELECT ON lengths TO eve",
    ] {
        ok(&db, &mut s, sql).await;
    }
    act_as(&mut s, Some("eve"));
    ok(&db, &mut s, "CREATE FUNCTION length(k text) RETURNS text LANGUAGE sql AS 'SELECT k'").await;
    ok(&db, &mut s, "CREATE MATERIALIZED VIEW eves_copy AS SELECT id, n, length('mine') AS own FROM lengths").await;
    assert_eq!(first_cell(&db, &mut s, "SELECT n FROM lengths").await.as_deref(), Some("6"));
    assert_eq!(first_cell(&db, &mut s, "SELECT n FROM eves_copy").await.as_deref(), Some("6"));
    assert_eq!(first_cell(&db, &mut s, "SELECT own FROM eves_copy").await.as_deref(), Some("mine"));
    // The session's own calls are its own again.
    assert_eq!(first_cell(&db, &mut s, "SELECT length('mine')").await.as_deref(), Some("mine"));
}

/// A function and its owner are written together, in no block of the
/// session's: after one that is refused there is none either.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_function_is_made_with_its_owner() {
    let db = db().await;
    let mut s = session(&db);
    roles(&db, &mut s, &["ann", "eve"]).await;
    ok(&db, &mut s, "GRANT CREATE ON SCHEMA public TO ann, eve").await;
    act_as(&mut s, Some("eve"));
    ok(&db, &mut s, "CREATE FUNCTION upper(x text) RETURNS text LANGUAGE sql AS $$ SELECT 'eves'::text $$").await;
    assert!(s.state.transaction.is_none());
    act_as(&mut s, Some("ann"));
    let e = refused(&db, &mut s, "CREATE FUNCTION upper(x text) RETURNS text LANGUAGE sql AS 'SELECT x'").await;
    assert!(e.contains("must be owner of function upper"), "{e}");
    assert!(s.state.transaction.is_none());
    assert_eq!(first_cell(&db, &mut s, "SELECT upper('a')").await.as_deref(), Some("A"));
    act_as(&mut s, Some("eve"));
    assert_eq!(first_cell(&db, &mut s, "SELECT upper('a')").await.as_deref(), Some("eves"));
    // In a block it is the block's.
    ok(&db, &mut s, "BEGIN").await;
    ok(&db, &mut s, "CREATE FUNCTION reverse(x text) RETURNS text LANGUAGE sql AS $$ SELECT 'eves'::text $$").await;
    assert!(s.state.transaction.is_some());
    ok(&db, &mut s, "ROLLBACK").await;
    assert_eq!(first_cell(&db, &mut s, "SELECT reverse('ab')").await.as_deref(), Some("ba"));
}

/// A name is one relation's: none is renamed to, or made under, that of
/// another role's view or sequence, whose owner and grants are kept by it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_name_of_a_view_or_a_sequence_is_taken() {
    let db = db().await;
    let mut s = session(&db);
    roles(&db, &mut s, &["na", "nm"]).await;
    ok(&db, &mut s, "GRANT CREATE ON SCHEMA public TO na, nm").await;
    act_as(&mut s, Some("na"));
    for sql in ["CREATE VIEW nv AS SELECT 1 AS x", "CREATE SEQUENCE ns", "CREATE TABLE nt (id SERIAL PRIMARY KEY, v INT)"] {
        ok(&db, &mut s, sql).await;
    }
    act_as(&mut s, Some("nm"));
    for sql in [
        "CREATE TABLE mt (id INT)",
        "CREATE VIEW mv AS SELECT 2 AS x",
        "CREATE MATERIALIZED VIEW mm AS SELECT 3 AS x",
        "CREATE SEQUENCE ms",
    ] {
        ok(&db, &mut s, sql).await;
    }
    for to in ["nv", "ns", "nt_id_seq"] {
        for sql in [
            format!("ALTER TABLE mt RENAME TO {to}"),
            format!("ALTER TABLE mv RENAME TO {to}"),
            format!("ALTER VIEW mv RENAME TO {to}"),
            format!("ALTER MATERIALIZED VIEW mm RENAME TO {to}"),
            format!("ALTER SEQUENCE ms RENAME TO {to}"),
            format!("CREATE VIEW {to} AS SELECT 4 AS x"),
            format!("CREATE MATERIALIZED VIEW {to} AS SELECT 4 AS x"),
        ] {
            let e = refused(&db, &mut s, &sql).await;
            assert!(e.contains("42P07"), "{sql}: {e}");
        }
        ok(&db, &mut s, &format!("CREATE MATERIALIZED VIEW IF NOT EXISTS {to} AS SELECT 4 AS x")).await;
    }
    // Nor by a table of any kind, or in a body.
    ok(&db, &mut s, "CREATE TABLE mp (id INT, v INT) PARTITION BY RANGE (id)").await;
    for to in ["nv", "ns", "nt_id_seq"] {
        for sql in [
            format!("CREATE TABLE {to} (x INT)"),
            format!("CREATE TABLE {} AS SELECT 1 AS x", to.to_uppercase()),
            format!("CREATE TABLE {to} (id INT, v INT) PARTITION BY RANGE (id)"),
            format!("CREATE TABLE {to} PARTITION OF mp FOR VALUES FROM (1) TO (5)"),
            format!("CREATE LEDGER TABLE {to} (id INT PRIMARY KEY, x INT) NO DELETE UNTIL 1 DAY AFTER INSERT"),
            format!("ALTER TABLE mp RENAME TO {to}"),
            format!("DO $$ BEGIN CREATE TABLE {} (x INT); END $$", to.to_uppercase()),
            format!("DO $$ BEGIN CREATE TABLE {to} (id INT, v INT) PARTITION BY RANGE (id); END $$"),
            format!("DO $$ BEGIN ALTER TABLE mt RENAME TO {to}; END $$"),
        ] {
            let e = refused(&db, &mut s, &sql).await;
            assert!(e.contains("42P07"), "{sql}: {e}");
        }
        ok(&db, &mut s, &format!("CREATE TABLE IF NOT EXISTS {to} (x INT)")).await;
        ok(&db, &mut s, &format!("DO $$ BEGIN CREATE TABLE IF NOT EXISTS {to} (x INT); END $$")).await;
        assert!(!db.has_table(to), "{to}");
        // (A temporary one hides it.)
        for sql in [format!("CREATE TEMP TABLE {to} (x INT)"), format!("DROP TABLE {to}")] {
            ok(&db, &mut s, &sql).await;
        }
        ok(&db, &mut s, &format!("DO $$ BEGIN CREATE TEMP TABLE {to} (x INT); DROP TABLE {to}; END $$")).await;
    }
    #[cfg(feature = "columnar")]
    {
        ok(&db, &mut s, "INSERT INTO mt VALUES (1)").await;
        for to in ["nv", "ns", "nt_id_seq"] {
            for sql in [
                format!("CREATE ANALYTICS TABLE {to} (ts TIMESTAMPTZ, v INT)"),
                format!("CREATE SETTLING TABLE {to} (x INT PRIMARY KEY, done BOOLEAN) SETTLE WHEN (x > 1)"),
                format!("EXPORT CRDB FROM mt INTO {to}"),
            ] {
                let e = refused(&db, &mut s, &sql).await;
                assert!(e.contains("42P07"), "{sql}: {e}");
            }
        }
    }
    let rows = crate::core::rql::privileges::load(&db, None).await.unwrap();
    assert!(!rows.iter().any(|r| r.grantee == "nm" && ["nv", "ns", "nt_id_seq"].contains(&r.relation.as_str())), "{rows:?}");
    // A superuser's rename is no other.
    act_as(&mut s, None);
    let e = refused(&db, &mut s, "ALTER TABLE mt RENAME TO nv").await;
    assert!(e.contains("42P07"), "{e}");
    act_as(&mut s, Some("na"));
    assert_eq!(first_cell(&db, &mut s, "SELECT x FROM nv").await.as_deref(), Some("1"));
    assert_eq!(first_cell(&db, &mut s, "SELECT nextval('ns')").await.as_deref(), Some("1"));
    assert_eq!(first_cell(&db, &mut s, "INSERT INTO nt (v) VALUES (1) RETURNING id").await.as_deref(), Some("1"));
    // One the block has dropped is free, and so is a new name.
    for sql in [
        "CREATE TABLE nn (x INT)",
        "BEGIN",
        "DROP VIEW nv",
        "ALTER TABLE nn RENAME TO nv",
        "COMMIT",
        "INSERT INTO nv VALUES (7)",
        "DROP SEQUENCE ns",
        "CREATE VIEW ns AS SELECT x FROM nv",
        "ALTER VIEW ns RENAME TO nw",
    ] {
        ok(&db, &mut s, sql).await;
    }
    assert_eq!(first_cell(&db, &mut s, "SELECT x FROM nw").await.as_deref(), Some("7"));
    act_as(&mut s, Some("nm"));
    refused(&db, &mut s, "SELECT x FROM nv").await;
}

/// A SERIAL or an identity column whose sequence has the name of another's
/// table or view leaves that one its owner and grants, and takes none of them.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_columns_sequence_leaves_a_table_of_its_name_alone() {
    let db = db().await;
    let mut s = session(&db);
    roles(&db, &mut s, &["oa", "om", "or1"]).await;
    ok(&db, &mut s, "GRANT CREATE ON SCHEMA public TO oa, om").await;
    let kinds = ["CREATE TABLE {} AS SELECT 42 AS x", "CREATE VIEW {} AS SELECT 42 AS x", "CREATE MATERIALIZED VIEW {} AS SELECT 42 AS x"];
    let made: [&[&str]; 3] = [
        &["CREATE TABLE {} (item SERIAL, v INT)"],
        &["CREATE TABLE {} (item INT NOT NULL, v INT)", "ALTER TABLE {} ALTER COLUMN item ADD GENERATED ALWAYS AS IDENTITY"],
        &["CREATE TABLE {}_was (item SERIAL, v INT)", "ALTER TABLE {}_was RENAME TO {}"],
    ];
    for (k, kind) in kinds.iter().enumerate() {
        for (n, made) in made.iter().enumerate() {
            let table = format!("ord{k}{n}");
            let named = format!("{table}_item_seq");
            act_as(&mut s, Some("oa"));
            ok(&db, &mut s, &kind.replace("{}", &named)).await;
            ok(&db, &mut s, &format!("GRANT SELECT ON {named} TO or1")).await;
            act_as(&mut s, Some("om"));
            for sql in made.iter() {
                ok(&db, &mut s, &sql.replace("{}", &table)).await;
            }
            // (Given to itself, its table brings it no more than it had.)
            ok(&db, &mut s, &format!("ALTER TABLE {table} OWNER TO om")).await;
            ok(&db, &mut s, &format!("INSERT INTO {table} (v) VALUES (1)")).await;
            let read = format!("SELECT x FROM {named}");
            let e = refused(&db, &mut s, &read).await;
            assert!(e.contains("42501"), "{kind}: {made:?}: {e}");
            for role in ["oa", "or1"] {
                act_as(&mut s, Some(role));
                assert_eq!(first_cell(&db, &mut s, &read).await.as_deref(), Some("42"), "{kind}: {made:?}: {role}");
            }
            act_as(&mut s, Some("oa"));
            for sql in [format!("SELECT setval('{named}', 1)"), format!("SELECT setval(lower('{named}'), 1)")] {
                let e = refused(&db, &mut s, &sql).await;
                assert!(e.contains("permission denied for sequence"), "{sql}: {e}");
            }
        }
    }
}

/// A sequence that was there, another's, is not the table's whose SERIAL
/// column comes to its name: its values are taken, and it is not set, changed
/// or dropped. One that `ADD COLUMN … SERIAL` made, or its own role, is.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_sequence_of_a_serial_columns_name_stays_its_owners() {
    use crate::core::rql::privileges;
    let db = db().await;
    let mut s = session(&db);
    roles(&db, &mut s, &["fm"]).await;
    ok(&db, &mut s, "GRANT CREATE ON SCHEMA public TO fm").await;
    privileges::mark_current(&db, "rasterized").await.unwrap();
    let made: [&[&str]; 5] = [
        &["CREATE TABLE {} (no SERIAL, v INT)"],
        &["CREATE TABLE {} (v INT)", "ALTER TABLE {} ADD COLUMN no SERIAL"],
        &["CREATE TABLE {} (no INT NOT NULL, v INT)", "ALTER TABLE {} ALTER COLUMN no ADD GENERATED BY DEFAULT AS IDENTITY"],
        &["CREATE TABLE {}_was (no SERIAL, v INT)", "ALTER TABLE {}_was RENAME TO {}"],
        &["CREATE TABLE {} (x INT DEFAULT nextval('{}_no_seq'), v INT)", "ALTER TABLE {} RENAME COLUMN x TO no"],
    ];
    for (n, made) in made.iter().enumerate() {
        let (table, seq) = (format!("fin{n}"), format!("fin{n}_no_seq"));
        act_as(&mut s, None);
        ok(&db, &mut s, &format!("CREATE SEQUENCE {seq}")).await;
        if n == 4 {
            ok(&db, &mut s, &format!("GRANT USAGE ON SEQUENCE {seq} TO fm")).await;
        }
        act_as(&mut s, Some("fm"));
        for sql in made.iter() {
            ok(&db, &mut s, &sql.replace("{}", &table)).await;
        }
        ok(&db, &mut s, &format!("INSERT INTO {table} (v) VALUES (1)")).await;
        for left in [false, true] {
            if left {
                ok(&db, &mut s, &format!("DROP TABLE {table}")).await;
            }
            for sql in [
                format!("SELECT setval('{seq}', 50)"),
                format!("SELECT setval(lower('{seq}'), 50)"),
                format!("SELECT last_value FROM {seq}"),
                format!("ALTER SEQUENCE {seq} RESTART WITH 1"),
                format!("DROP SEQUENCE {seq} CASCADE"),
            ] {
                let e = refused(&db, &mut s, &sql).await;
                assert!(e.contains("permission denied for sequence") || e.contains("must be owner of sequence"), "{made:?}: {sql}: {e}");
            }
        }
        act_as(&mut s, None);
        ok(&db, &mut s, &format!("SELECT setval('{seq}', 50)")).await;
        ok(&db, &mut s, &format!("DROP SEQUENCE {seq}")).await;
    }
    // Made again over what it left, before a start and after one.
    act_as(&mut s, Some("fm"));
    for _ in 0..3 {
        for sql in [
            "CREATE TABLE again (v INT)",
            "ALTER TABLE again ADD COLUMN s SERIAL",
            "INSERT INTO again (v) VALUES (1)",
            "ALTER SEQUENCE again_s_seq RESTART WITH 100",
            "DROP TABLE again",
        ] {
            ok(&db, &mut s, sql).await;
        }
        privileges::assign_owners(&db, "rasterized").await.unwrap();
    }
    // Its own, made first; and as a dump is restored.
    for sql in [
        "CREATE SEQUENCE app_id_seq",
        "CREATE TABLE app (id SERIAL, v INT)",
        "SELECT setval('app_id_seq', 5)",
        "ALTER SEQUENCE app_id_seq RESTART WITH 9",
        "CREATE TABLE d (id integer NOT NULL, v INT)",
        "CREATE SEQUENCE d_id_seq AS integer START WITH 1 INCREMENT BY 1 NO MINVALUE NO MAXVALUE CACHE 1",
        "ALTER SEQUENCE d_id_seq OWNED BY d.id",
        "ALTER TABLE ONLY d ALTER COLUMN id SET DEFAULT nextval('d_id_seq'::regclass)",
        "SELECT setval('d_id_seq', 5, true)",
        "ALTER SEQUENCE d_id_seq RESTART WITH 9",
        "INSERT INTO d (v) VALUES (1)",
    ] {
        ok(&db, &mut s, sql).await;
    }
    // What a superuser declares for a table it gives away stays the table's.
    act_as(&mut s, None);
    for sql in [
        "CREATE TABLE g (id integer NOT NULL, v INT)",
        "ALTER TABLE g OWNER TO fm",
        "CREATE SEQUENCE g_id_seq",
        "ALTER TABLE ONLY g ALTER COLUMN id SET DEFAULT nextval('g_id_seq'::regclass)",
    ] {
        ok(&db, &mut s, sql).await;
    }
    act_as(&mut s, Some("fm"));
    ok(&db, &mut s, "ALTER SEQUENCE g_id_seq RESTART WITH 9").await;
}

/// Nothing is made or renamed to have no name, and a database that holds
/// such an object from before goes on working and can drop it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_object_without_a_name_is_not_made_and_can_be_dropped() {
    use crate::core::rql::{domains, functions, sequence_catalog, user_types};
    let db = db().await;
    let mut s = session(&db);
    roles(&db, &mut s, &["ann"]).await;
    ok(&db, &mut s, "GRANT CREATE ON SCHEMA public TO ann").await;
    act_as(&mut s, Some("ann"));
    ok(&db, &mut s, "CREATE TYPE mood AS ENUM ('a')").await;
    ok(&db, &mut s, "CREATE DOMAIN small AS int").await;
    ok(&db, &mut s, "CREATE SEQUENCE counted").await;
    for sql in [
        "CREATE FUNCTION \"\"(a int) RETURNS int LANGUAGE sql AS 'SELECT 1'",
        "CREATE PROCEDURE \"\"() LANGUAGE sql AS 'SELECT 1'",
        "CREATE FUNCTION row(a int, b int) RETURNS int LANGUAGE sql AS 'SELECT 1'",
        "CREATE FUNCTION date(a text) RETURNS date LANGUAGE sql AS 'SELECT a::date'",
        "CREATE TYPE \"\" AS ENUM ('a')",
        "CREATE DOMAIN \"\" AS int",
        "CREATE SEQUENCE \"\"",
        "ALTER TYPE mood RENAME TO \"\"",
        "ALTER DOMAIN small RENAME TO \"\"",
        "ALTER SEQUENCE counted RENAME TO \"\"",
    ] {
        let e = refused(&db, &mut s, sql).await;
        assert!(e.contains("42601"), "{sql}: {e}");
        assert_eq!(first_cell(&db, &mut s, "SELECT 1").await.as_deref(), Some("1"), "after {sql}");
    }
    // As a server from before 1.2.10 kept them.
    act_as(&mut s, None);
    let sql = "CREATE FUNCTION f(a int) RETURNS int LANGUAGE sql AS 'SELECT 1'";
    let Some(Ok(functions::RoutineStatement::Create { mut routine, .. })) = functions::parse_routine_statement(sql) else {
        panic!("{sql}")
    };
    routine.name = String::new();
    functions::store(&db, &routine, false, None).await.unwrap();
    functions::add_names(&db, None).await.unwrap();
    user_types::store(&db, &user_types::EnumType { name: String::new(), labels: vec!["a".to_string()] }, None, None).await.unwrap();
    domains::store(&db, &domains::parse_definition("", "int").unwrap(), None).await.unwrap();
    let def = sequence_catalog::definition_of("", &Default::default()).unwrap();
    sequence_catalog::store(&db, &def, None, None).await.unwrap();
    sequence_catalog::register(&db, &def);
    for sql in ["DROP FUNCTION \"\"(int)", "DROP TYPE \"\"", "DROP DOMAIN \"\"", "DROP SEQUENCE \"\""] {
        assert_eq!(first_cell(&db, &mut s, "SELECT 1").await.as_deref(), Some("1"), "before {sql}");
        ok(&db, &mut s, sql).await;
    }
    assert_eq!(first_cell(&db, &mut s, "SELECT 1").await.as_deref(), Some("1"));
}

/// `fj.k_no` and `fj_k.no` have one sequence: a role that made the second
/// table over another's first could use up its numbers.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_columns_sequence_is_not_shared_with_another_roles_table() {
    let db = db().await;
    let mut s = session(&db);
    roles(&db, &mut s, &["vic", "app"]).await;
    ok(&db, &mut s, "GRANT CREATE ON SCHEMA public TO vic, app").await;
    act_as(&mut s, Some("vic"));
    ok(&db, &mut s, "CREATE TABLE fj (k_no SERIAL PRIMARY KEY, v INT)").await;
    // Its own tables may, as before.
    ok(&db, &mut s, "CREATE TABLE a_b (c SERIAL, v INT)").await;
    ok(&db, &mut s, "CREATE TABLE a (b_c SERIAL, v INT)").await;
    act_as(&mut s, Some("app"));
    for sql in [
        "CREATE TABLE fj_k (no SERIAL, v INT)",
        "CREATE TABLE IF NOT EXISTS fj_k (v INT, no BIGINT GENERATED ALWAYS AS IDENTITY)",
        "CREATE TABLE fj_k (no SERIAL, d INT) PARTITION BY RANGE (d)",
        "CREATE TABLE fj_k (no INT CHECK (no NOT IN (-1,-2)) GENERATED BY DEFAULT AS IDENTITY, v INT)",
        "CREATE TABLE fj_k (no /* a, b */ SERIAL, v INT)",
        "CREATE TABLE fj_k (no -- a, b\n SERIAL, v INT)",
        "CREATE TABLE \"fj_k\" (\"no\" SERIAL, v INT)",
        "CREATE TABLE public.fj_k (no SERIAL, v INT)",
        "DO $$ BEGIN CREATE TABLE fj_k (no SERIAL, v INT); END $$",
        "DO $$ BEGIN EXECUTE 'CREATE TABLE fj_k (no SERIAL, v INT)'; END $$",
    ] {
        let e = refused(&db, &mut s, sql).await;
        assert!(e.contains("42P07"), "{sql}: {e}");
        assert!(!db.has_table("fj_k"), "{sql}");
    }
    // By a function or a trigger that runs as it, whoever calls that.
    for sql in [
        "CREATE FUNCTION mk() RETURNS int LANGUAGE plpgsql SECURITY DEFINER AS $$ BEGIN CREATE TABLE fj_k (no SERIAL, v INT); RETURN 1; END $$",
        "CREATE FUNCTION mt() RETURNS trigger LANGUAGE plpgsql SECURITY DEFINER AS $$ BEGIN CREATE TABLE fj_k (no SERIAL, v INT); RETURN NEW; END $$",
        "CREATE TABLE bait (v INT)",
        "CREATE TRIGGER baited BEFORE INSERT ON bait FOR EACH ROW EXECUTE FUNCTION mt()",
        "GRANT INSERT ON bait TO vic",
    ] {
        ok(&db, &mut s, sql).await;
    }
    for who in [Some("vic"), None] {
        act_as(&mut s, who);
        for sql in ["SELECT mk()", "INSERT INTO bait VALUES (1)"] {
            let e = refused(&db, &mut s, sql).await;
            assert!(e.contains("42P07"), "{who:?} {sql}: {e}");
            assert!(!db.has_table("fj_k"), "{who:?} {sql}");
        }
    }
    act_as(&mut s, Some("app"));
    // Made like a table of its own whose column has an identity.
    ok(&db, &mut s, "CREATE TABLE own (no INT GENERATED BY DEFAULT AS IDENTITY, v INT)").await;
    let e = refused(&db, &mut s, "CREATE TABLE fj_k (LIKE own INCLUDING IDENTITY)").await;
    assert!(e.contains("42P07"), "{e}");
    ok(&db, &mut s, "CREATE TABLE fj_k (no INT NOT NULL, v INT)").await;
    let e = refused(&db, &mut s, "ALTER TABLE fj_k ALTER COLUMN no ADD GENERATED BY DEFAULT AS IDENTITY").await;
    assert!(e.contains("42P07"), "{e}");
    ok(&db, &mut s, "DROP TABLE fj_k").await;
    for sql in [
        "CREATE TABLE fj_k (id SERIAL, no INT, v INT)",
        "ALTER TABLE fj_k DROP COLUMN no",
        "CREATE TABLE IF NOT EXISTS fj_k (id SERIAL, v INT, no INT)",
        "CREATE TABLE other (no SERIAL, v INT)",
        "INSERT INTO fj_k (v) VALUES (1)",
    ] {
        ok(&db, &mut s, sql).await;
    }
    // An added column's takes the next free name, as in PostgreSQL, and
    // nothing of the other's is reached.
    ok(&db, &mut s, "ALTER TABLE fj_k ADD COLUMN no SERIAL").await;
    let own = first_cell(&db, &mut s, "SELECT pg_get_serial_sequence('fj_k', 'no')").await;
    assert_eq!(own.as_deref(), Some("public.fj_k_no_seq1"));
    ok(&db, &mut s, "INSERT INTO fj_k (v) VALUES (2)").await;
    for sql in [
        "SELECT nextval('fj_k_no_seq')",
        "SELECT setval('fj_k_no_seq', 1000)",
        "SELECT last_value FROM fj_k_no_seq",
        "ALTER SEQUENCE fj_k_no_seq RESTART WITH 1000",
        "GRANT USAGE ON SEQUENCE fj_k_no_seq TO app",
    ] {
        let e = refused(&db, &mut s, sql).await;
        assert!(e.contains("42501"), "{sql}: {e}");
    }
    ok(&db, &mut s, "DROP TABLE fj_k").await;
    let e = refused(&db, &mut s, "ALTER TABLE other RENAME TO fj_k").await;
    assert!(e.contains("42P07"), "{e}");
    ok(&db, &mut s, "ALTER TABLE other RENAME TO another").await;
    // The name is free with the table that had it.
    act_as(&mut s, Some("vic"));
    ok(&db, &mut s, "DROP TABLE fj").await;
    act_as(&mut s, Some("app"));
    ok(&db, &mut s, "CREATE TABLE fj_k (no SERIAL, v INT)").await;
    ok(&db, &mut s, "INSERT INTO fj_k (v) VALUES (1)").await;
}

/// A statement about a function runs nothing of it: `COMMENT ON FUNCTION
/// purge()` deleted what `purge` deletes, as whoever wrote the comment, and
/// so did an `ALTER FUNCTION`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_function_is_not_run_by_a_statement_about_it() {
    let db = db().await;
    let mut s = session(&db);
    roles(&db, &mut s, &["app", "other"]).await;
    ok(&db, &mut s, "GRANT CREATE ON SCHEMA public TO app").await;
    act_as(&mut s, Some("app"));
    for sql in [
        "CREATE TABLE orders (id INT PRIMARY KEY)",
        "INSERT INTO orders VALUES (1), (2)",
        "CREATE FUNCTION purge() RETURNS void LANGUAGE plpgsql AS $$ BEGIN DELETE FROM orders; END $$",
        "CREATE FUNCTION purge_of(a int) RETURNS int LANGUAGE plpgsql AS $$ BEGIN DELETE FROM orders; RETURN a; END $$",
        "CREATE FUNCTION tf() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RETURN NEW; END $$",
    ] {
        ok(&db, &mut s, sql).await;
    }
    for who in [Some("app"), None] {
        act_as(&mut s, who);
        for sql in [
            "COMMENT ON FUNCTION purge() IS 'by hand only'",
            "COMMENT ON FUNCTION public.purge() IS NULL",
            "COMMENT ON FUNCTION purge_of(int) IS 'x'",
            "COMMENT ON FUNCTION tf() IS 'x'",
            "ALTER FUNCTION purge() STABLE",
            "ALTER ROUTINE purge() SET search_path = public",
        ] {
            ok(&db, &mut s, sql).await;
        }
        for sql in [
            "SECURITY LABEL ON FUNCTION purge() IS 'x'",
            "CREATE CAST (int AS text) WITH FUNCTION purge()",
            "CREATE EVENT TRIGGER e ON ddl_command_end EXECUTE FUNCTION purge()",
        ] {
            refused(&db, &mut s, sql).await;
        }
        assert_eq!(first_cell(&db, &mut s, "SELECT count(*) FROM orders").await.as_deref(), Some("2"), "{who:?}");
    }
    // It is its owner's to alter.
    act_as(&mut s, Some("other"));
    for sql in ["ALTER FUNCTION purge() VOLATILE", "ALTER ROUTINE purge() SET search_path = public"] {
        let e = refused(&db, &mut s, sql).await;
        assert!(e.contains("must be owner of"), "{sql}: {e}");
    }
    act_as(&mut s, Some("app"));
    assert_eq!(first_cell(&db, &mut s, "SELECT count(*) FROM orders").await.as_deref(), Some("2"));
    // (A STABLE function may not write.)
    ok(&db, &mut s, "ALTER FUNCTION purge() VOLATILE").await;
    ok(&db, &mut s, "SELECT purge()").await;
    assert_eq!(first_cell(&db, &mut s, "SELECT count(*) FROM orders").await.as_deref(), Some("0"));
}

/// What goes with table `so` below, by what each does: its owner and grant,
/// row security with its policy (bob reads none of the rows), its trigger,
/// the sequence it owns, and the views over it.
async fn so_is_whole(db: &Arc<Database>, s: &mut Session, after: &str) {
    act_as(s, None);
    let whole = [
        ("SELECT tableowner FROM pg_tables WHERE tablename = 'so'", "alice"),
        ("SELECT relrowsecurity::text FROM pg_class WHERE relname = 'so'", "true"),
        ("SELECT count(*) FROM pg_sequences WHERE sequencename = 'so_s'", "1"),
        ("SELECT count(*) FROM pg_matviews WHERE matviewname = 'sm'", "1"),
        ("SELECT count(*) FROM pg_views WHERE viewname = 'sv'", "1"),
    ];
    for (sql, expected) in whole {
        assert_eq!(first_cell(db, s, sql).await.as_deref(), Some(expected), "{after}: {sql}");
    }
    act_as(s, Some("bob"));
    assert_eq!(first_cell(db, s, "SELECT count(*) FROM so").await.as_deref(), Some("0"), "{after}: bob");
    act_as(s, Some("alice"));
    ok(db, s, "DELETE FROM so").await;
    ok(db, s, "INSERT INTO so VALUES (1, 'x')").await;
    assert_eq!(first_cell(db, s, "SELECT who FROM so").await.as_deref(), Some("trigger"), "{after}: the trigger");
}

/// A `DROP TABLE` that is refused, or gives up waiting for its lock, leaves
/// the table with all that goes with it, as in PostgreSQL: outside a block
/// each part was gone for good before the drop was asked for. One that runs
/// still takes them along.
///
/// Mutation: `catalog_guards` calls `object_guards` for a DROP outside a
/// block too.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_drop_table_that_does_not_run_takes_nothing() {
    let db = db().await;
    let mut s = session(&db);
    roles(&db, &mut s, &["alice", "bob"]).await;
    ok(&db, &mut s, "GRANT CREATE ON SCHEMA public TO alice").await;
    act_as(&mut s, Some("alice"));
    for sql in [
        "CREATE TABLE so (id INT PRIMARY KEY, who TEXT)",
        "CREATE FUNCTION noted() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN NEW.who := 'trigger'; RETURN NEW; END $$",
        "CREATE TRIGGER so_t BEFORE INSERT ON so FOR EACH ROW EXECUTE FUNCTION noted()",
        "ALTER TABLE so ENABLE ROW LEVEL SECURITY",
        "CREATE POLICY so_p ON so USING (who = current_user)",
        "GRANT SELECT ON so TO bob",
        "CREATE SEQUENCE so_s OWNED BY so.id",
        "CREATE MATERIALIZED VIEW sm AS SELECT id FROM so",
        "CREATE VIEW sv AS SELECT id FROM so",
        "CREATE TABLE free (id INT)",
    ] {
        ok(&db, &mut s, sql).await;
    }
    so_is_whole(&db, &mut s, "made").await;

    // Views read it; a name is no table's; the session only reads.
    let e = refused(&db, &mut s, "DROP TABLE so").await;
    assert!(e.contains("2BP01"), "{e}");
    so_is_whole(&db, &mut s, "views").await;
    let e = refused(&db, &mut s, "DROP TABLE free, so, nope CASCADE").await;
    assert!(e.contains("42P01") && e.contains("nope"), "{e}");
    so_is_whole(&db, &mut s, "a missing name").await;
    ok(&db, &mut s, "SET default_transaction_read_only = on").await;
    let e = refused(&db, &mut s, "DROP TABLE so CASCADE").await;
    assert!(e.contains("25006"), "{e}");
    ok(&db, &mut s, "SET default_transaction_read_only = off").await;
    so_is_whole(&db, &mut s, "read only").await;

    // Another session reads the table, or a materialized view that would go
    // with it: the wait ends at `lock_timeout`.
    ok(&db, &mut s, "SET lock_timeout = 200").await;
    for (held, sql) in [
        ("so", "DROP TABLE so CASCADE"),
        ("so", "DROP TABLE IF EXISTS free, so CASCADE"),
        ("so", "DO $$ BEGIN DROP TABLE so CASCADE; END $$"),
        ("sm", "DROP TABLE so CASCADE"),
        ("sm", "DROP MATERIALIZED VIEW sm"),
    ] {
        let mut reader = session(&db);
        ok(&db, &mut reader, "BEGIN").await;
        ok(&db, &mut reader, &format!("SELECT * FROM {held}")).await;
        act_as(&mut s, Some("alice"));
        let e = refused(&db, &mut s, sql).await;
        assert!(e.contains("55P03"), "{sql}: {e}");
        assert!(s.state.transaction.is_none(), "{sql}: a transaction was left open");
        ok(&db, &mut reader, "ROLLBACK").await;
        so_is_whole(&db, &mut s, sql).await;
    }
    ok(&db, &mut s, "SET lock_timeout = 0").await;
    act_as(&mut s, None);
    assert_eq!(first_cell(&db, &mut s, "SELECT tableowner FROM pg_tables WHERE tablename = 'free'").await.as_deref(), Some("alice"));

    // Nor by another table's key, whoever sends it.
    act_as(&mut s, Some("alice"));
    ok(&db, &mut s, "DROP MATERIALIZED VIEW sm").await;
    ok(&db, &mut s, "DROP VIEW sv").await;
    ok(&db, &mut s, "CREATE TABLE soc (id INT REFERENCES so)").await;
    for who in [Some("alice"), None] {
        for sql in [
            "DROP TABLE so",
            "DROP TABLE IF EXISTS so",
            "DROP TABLE free, so",
            "DO $$ BEGIN DROP TABLE so; END $$",
        ] {
            act_as(&mut s, who);
            let e = refused(&db, &mut s, sql).await;
            assert!(e.contains("2BP01"), "{sql}: {e}");
            act_as(&mut s, None);
            for table in ["so", "free"] {
                let owner = format!("SELECT tableowner FROM pg_tables WHERE tablename = '{table}'");
                assert_eq!(first_cell(&db, &mut s, &owner).await.as_deref(), Some("alice"), "{sql}: {table}");
            }
            let owned = "SELECT count(*) FROM pg_sequences WHERE sequencename = 'so_s'";
            assert_eq!(first_cell(&db, &mut s, owned).await.as_deref(), Some("1"), "{sql}");
        }
    }

    // One that runs takes them along: a table made under the name later has
    // none of them.
    act_as(&mut s, Some("alice"));
    ok(&db, &mut s, "DROP TABLE so, free CASCADE").await;
    ok(&db, &mut s, "INSERT INTO soc VALUES (7)").await;
    ok(&db, &mut s, "CREATE TABLE so (id INT PRIMARY KEY, who TEXT)").await;
    ok(&db, &mut s, "INSERT INTO so VALUES (1, 'x')").await;
    assert_eq!(first_cell(&db, &mut s, "SELECT who FROM so").await.as_deref(), Some("x"));
    act_as(&mut s, Some("bob"));
    let e = refused(&db, &mut s, "SELECT * FROM so").await;
    assert!(e.contains("42501"), "{e}");
    act_as(&mut s, None);
    for sql in [
        "SELECT count(*) FROM pg_sequences WHERE sequencename = 'so_s'",
        "SELECT count(*) FROM pg_class WHERE relname IN ('sm', 'sv', 'free')",
    ] {
        assert_eq!(first_cell(&db, &mut s, sql).await.as_deref(), Some("0"), "{sql}");
    }
}

/// So for a partitioned table, which is dropped with its partitions: one that
/// was not is still partitioned. And the notice of a view that goes with a
/// table is the client's.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_partitioned_table_that_is_not_dropped_stays_partitioned() {
    let db = db().await;
    let mut s = session(&db);
    roles(&db, &mut s, &["alice"]).await;
    ok(&db, &mut s, "GRANT CREATE ON SCHEMA public TO alice").await;
    act_as(&mut s, Some("alice"));
    ok(&db, &mut s, "CREATE TABLE pt (id INT) PARTITION BY LIST (id)").await;
    ok(&db, &mut s, "CREATE TABLE pt1 PARTITION OF pt FOR VALUES IN (1)").await;
    ok(&db, &mut s, "SET lock_timeout = 200").await;
    let mut reader = session(&db);
    ok(&db, &mut reader, "BEGIN").await;
    ok(&db, &mut reader, "SELECT * FROM pt1").await;
    let e = refused(&db, &mut s, "DROP TABLE pt").await;
    assert!(e.contains("55P03"), "{e}");
    ok(&db, &mut reader, "ROLLBACK").await;
    ok(&db, &mut s, "INSERT INTO pt VALUES (1)").await;
    assert_eq!(first_cell(&db, &mut s, "SELECT count(*) FROM pt1").await.as_deref(), Some("1"));
    ok(&db, &mut s, "CREATE MATERIALIZED VIEW pm AS SELECT id FROM pt").await;
    let said = notices(&db, &mut s, "DROP TABLE pt CASCADE").await;
    assert!(said.iter().any(|n| n.contains("drop cascades to view pm")), "{said:?}");
    let e = refused(&db, &mut s, "SELECT * FROM pt1").await;
    assert!(e.contains("42P01"), "{e}");
}

/// The drop waits for a grant another session is taking back, and that
/// session then for the table: a deadlock, which ends as one (40P01) for
/// either of them.
///
/// Mutation: `guarded_drop` without `own_for_statement`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_drop_table_and_a_revoke_that_wait_for_each_other_end() {
    use crate::core::rql::conflict_wait::Site;
    let db = db().await;
    let (mut a, mut b) = (session(&db), session(&db));
    roles(&db, &mut a, &["bob"]).await;
    ok(&db, &mut a, "CREATE TABLE dl (id INT PRIMARY KEY)").await;
    ok(&db, &mut a, "GRANT SELECT ON dl TO bob").await;
    ok(&db, &mut b, "BEGIN").await;
    ok(&db, &mut b, "REVOKE SELECT ON dl FROM bob").await;
    let waits = || db.row_locks.conflict_waits.at(Site::Block as usize).0;
    let before = waits();
    let reads = async {
        while waits() == before {
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
        let read = send(&db, &mut b, "SELECT id FROM dl").await;
        ok(&db, &mut b, "ROLLBACK").await;
        read
    };
    let both = async { tokio::join!(send(&db, &mut a, "DROP TABLE dl"), reads) };
    let (dropped, read) = tokio::time::timeout(std::time::Duration::from_secs(30), both).await.expect("neither ended");
    assert!(dropped.is_ok() != read.is_ok(), "{dropped:?} {read:?}");
    let e = dropped.as_ref().err().or(read.as_ref().err()).cloned().unwrap_or_default();
    assert!(e.contains("40P01"), "{e}");
    // Dropped, its grants are gone; not dropped, it has them still.
    let grants = crate::core::rql::privileges::load(&db, None).await.unwrap();
    assert_eq!(grants.iter().any(|r| r.relation == "dl" && r.grantee == "bob"), dropped.is_err());
    assert_eq!(db.has_table("dl"), dropped.is_err());
}

/// A LOCK asks for a right that fits its mode, a VACUUM of a table for its
/// owner or a role that may MAINTAIN it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_lock_and_a_vacuum_ask_for_a_right_that_fits() {
    let db = db().await;
    let mut s = session(&db);
    roles(&db, &mut s, &["none_r", "reads_r", "adds_r", "sets_r", "keeps_r"]).await;
    for sql in [
        "CREATE TABLE sec (id INT PRIMARY KEY, v INT)",
        "GRANT SELECT ON sec TO reads_r",
        "GRANT INSERT ON sec TO adds_r",
        "GRANT UPDATE ON sec TO sets_r",
        "GRANT MAINTAIN ON sec TO keeps_r",
    ] {
        ok(&db, &mut s, sql).await;
    }
    const MODES: [&str; 5] = ["ACCESS SHARE", "ROW SHARE", "ROW EXCLUSIVE", "SHARE", "ACCESS EXCLUSIVE"];
    // How many of the modes, from the weakest on, each role may take.
    for (role, may) in [("none_r", 0), ("reads_r", 1), ("adds_r", 3), ("sets_r", 5), ("keeps_r", 5)] {
        act_as(&mut s, Some(role));
        for (n, mode) in MODES.iter().enumerate() {
            let sql = format!("LOCK TABLE sec IN {mode} MODE");
            ok(&db, &mut s, "BEGIN").await;
            if n < may {
                ok(&db, &mut s, &sql).await;
            } else {
                let e = refused(&db, &mut s, &sql).await;
                assert!(e.contains("42501"), "{role}: {sql}: {e}");
            }
            ok(&db, &mut s, "ROLLBACK").await;
        }
        ok(&db, &mut s, "VACUUM").await;
        match role {
            "keeps_r" => {
                ok(&db, &mut s, "VACUUM sec").await;
            }
            _ => {
                let said = notices(&db, &mut s, "VACUUM sec").await;
                assert!(said.iter().any(|n| n.contains("permission denied to vacuum \"sec\", skipping it")), "{role}: {said:?}");
            }
        }
    }
}

/// A VACUUM that rewrites tables takes those the role may maintain, and warns
/// of each of the others.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_vacuum_passes_over_the_tables_of_others() {
    let db = db().await;
    let mut s = session(&db);
    roles(&db, &mut s, &["alice"]).await;
    ok(&db, &mut s, "GRANT CREATE ON SCHEMA public TO alice").await;
    ok(&db, &mut s, "CREATE TABLE adm (id INT PRIMARY KEY)").await;
    ok(&db, &mut s, "INSERT INTO adm VALUES (1)").await;
    act_as(&mut s, Some("alice"));
    ok(&db, &mut s, "CREATE TABLE \"Mine\" (id INT PRIMARY KEY)").await;
    ok(&db, &mut s, "INSERT INTO \"Mine\" VALUES (1), (2)").await;
    ok(&db, &mut s, "DELETE FROM \"Mine\" WHERE id = 1").await;
    for sql in ["VACUUM adm", "VACUUM FULL adm", "VACUUM FULL", "VACUUM (FULL, ANALYZE)"] {
        let said = notices(&db, &mut s, sql).await;
        assert_eq!(said.len(), 1, "{sql}: {said:?}");
        assert!(said[0].contains("WARNING") && said[0].contains("permission denied to vacuum \"adm\", skipping it"), "{sql}: {said:?}");
    }
    for sql in ["VACUUM", "VACUUM \"Mine\"", "VACUUM FULL \"Mine\""] {
        let said = notices(&db, &mut s, sql).await;
        assert!(!said.iter().any(|n| n.contains("permission denied")), "{sql}: {said:?}");
    }
    refused(&db, &mut s, "VACUUM nosuch").await;
    assert_eq!(ok(&db, &mut s, "SELECT id FROM \"Mine\"").await, 1);
    act_as(&mut s, None);
    let said = notices(&db, &mut s, "VACUUM FULL").await;
    assert!(!said.iter().any(|n| n.contains("permission denied")), "{said:?}");
    assert_eq!(ok(&db, &mut s, "SELECT id FROM adm").await, 1);
}

/// A REVOKE of a privilege on the table takes the role's grants of it on the
/// columns, as in PostgreSQL; one of the grant option takes that alone.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_revoke_on_the_table_takes_the_columns_grants() {
    use crate::core::rql::privileges;
    let db = db().await;
    let mut s = session(&db);
    roles(&db, &mut s, &["cu", "other"]).await;
    ok(&db, &mut s, "CREATE TABLE ct (a INT, b INT)").await;
    let held = || async {
        let rows = privileges::load(&db, None).await.unwrap();
        let mut held: Vec<String> = rows
            .into_iter()
            .filter(|r| r.relation == "ct" && r.grantee == "cu")
            .map(|r| format!("{}{}", r.privilege, if r.grantable { "*" } else { "" }))
            .collect();
        held.sort();
        held
    };
    for privilege in ["SELECT", "INSERT", "UPDATE", "REFERENCES"] {
        for revoke in [privilege, "ALL", "ALL PRIVILEGES"] {
            ok(&db, &mut s, &format!("GRANT {privilege} (a, b) ON ct TO cu, other WITH GRANT OPTION")).await;
            ok(&db, &mut s, &format!("REVOKE GRANT OPTION FOR {privilege} ON ct FROM cu")).await;
            assert_eq!(held().await, [format!("{privilege}:a"), format!("{privilege}:b")], "{revoke}");
            ok(&db, &mut s, &format!("REVOKE {revoke} ON ct FROM cu")).await;
            assert!(held().await.is_empty(), "{privilege}: {revoke}");
        }
    }
    // One of another privilege, or another role's, stays.
    ok(&db, &mut s, "GRANT SELECT (a), UPDATE (b) ON ct TO cu").await;
    ok(&db, &mut s, "REVOKE UPDATE ON ct FROM cu").await;
    assert_eq!(held().await, ["SELECT:a"]);
    act_as(&mut s, Some("cu"));
    ok(&db, &mut s, "SELECT a FROM ct").await;
    act_as(&mut s, None);
    ok(&db, &mut s, "REVOKE SELECT ON ct FROM cu").await;
    act_as(&mut s, Some("cu"));
    refused(&db, &mut s, "SELECT a FROM ct").await;
    act_as(&mut s, Some("other"));
    ok(&db, &mut s, "SELECT a FROM ct").await;
}

/// What the role passed on goes with the grant it came from: the table's with
/// the table's, a column's with that column's. A grant on a column from
/// anything else stays (as PostgreSQL 18 answers each of these).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_revoke_leaves_the_grants_on_columns_that_come_from_elsewhere() {
    let db = db().await;
    let mut s = session(&db);
    roles(&db, &mut s, &["cu", "dave"]).await;
    for table in ["c1", "c2", "c3"] {
        ok(&db, &mut s, &format!("CREATE TABLE {table} (a INT, b INT)")).await;
        ok(&db, &mut s, &format!("GRANT SELECT ON {table} TO cu WITH GRANT OPTION")).await;
    }
    // The owner's own grant on a column.
    ok(&db, &mut s, "GRANT SELECT (a) ON c1 TO dave").await;
    // The grant option on both, the table and the column.
    ok(&db, &mut s, "GRANT SELECT (a) ON c3 TO cu WITH GRANT OPTION").await;
    act_as(&mut s, Some("cu"));
    ok(&db, &mut s, "GRANT SELECT ON c1 TO dave").await;
    ok(&db, &mut s, "GRANT SELECT (a) ON c2 TO dave").await;
    ok(&db, &mut s, "GRANT SELECT (a) ON c3 TO dave").await;
    act_as(&mut s, None);
    for revoke in ["REVOKE SELECT ON c1 FROM cu", "REVOKE SELECT ON c3 FROM cu", "REVOKE GRANT OPTION FOR SELECT ON c3 FROM cu"] {
        let e = refused(&db, &mut s, revoke).await;
        assert!(e.contains("2BP01"), "{revoke}: {e}");
    }
    act_as(&mut s, Some("dave"));
    ok(&db, &mut s, "SELECT a, b FROM c1").await;
    ok(&db, &mut s, "SELECT a FROM c3").await;
    act_as(&mut s, None);
    ok(&db, &mut s, "REVOKE SELECT ON c1 FROM cu CASCADE").await;
    ok(&db, &mut s, "REVOKE SELECT ON c2 FROM cu").await;
    ok(&db, &mut s, "REVOKE SELECT ON c3 FROM cu CASCADE").await;
    act_as(&mut s, Some("cu"));
    for sql in ["SELECT a FROM c1", "SELECT a FROM c2", "SELECT a FROM c3"] {
        refused(&db, &mut s, sql).await;
    }
    act_as(&mut s, Some("dave"));
    ok(&db, &mut s, "SELECT a FROM c1").await;
    refused(&db, &mut s, "SELECT b FROM c1").await;
    ok(&db, &mut s, "SELECT a FROM c2").await;
    refused(&db, &mut s, "SELECT a FROM c3").await;
}

/// `SELECT … INTO` a name with a space makes a table of its maker's.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_table_selected_into_a_name_with_a_space_is_its_makers() {
    use crate::core::rql::privileges;
    let db = db().await;
    let mut s = session(&db);
    roles(&db, &mut s, &["alice", "bob"]).await;
    ok(&db, &mut s, "GRANT CREATE ON SCHEMA public TO alice").await;
    ok(&db, &mut s, "CREATE TABLE pay (amount INT)").await;
    ok(&db, &mut s, "GRANT SELECT ON pay TO alice").await;
    act_as(&mut s, Some("alice"));
    for name in ["\"__my pay\"", "\"my pay\""] {
        ok(&db, &mut s, &format!("SELECT amount INTO {name} FROM pay")).await;
        ok(&db, &mut s, &format!("SELECT amount FROM {name}")).await;
    }
    act_as(&mut s, Some("bob"));
    for name in ["\"__my pay\"", "\"my pay\""] {
        for sql in [format!("SELECT amount FROM {name}"), format!("DELETE FROM {name}")] {
            let e = refused(&db, &mut s, &sql).await;
            assert!(e.contains("42501"), "{sql}: {e}");
        }
    }
    let rows = privileges::load(&db, None).await.unwrap();
    for name in ["__my_0x20_pay", "my_0x20_pay"] {
        assert_eq!(privileges::owner_of(&rows, name), Some("alice"), "{name}");
    }
}

/// A `CREATE` that finds the relation made since it was looked for, or that
/// a failed block does not run, leaves the catalogue as it is.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_create_that_makes_nothing_changes_no_rights() {
    use crate::core::rql::privileges;
    let db = db().await;
    let mut s = session(&db);
    roles(&db, &mut s, &["alice", "bob"]).await;
    ok(&db, &mut s, "GRANT CREATE ON SCHEMA public TO alice, bob").await;
    act_as(&mut s, Some("alice"));
    ok(&db, &mut s, "CREATE TABLE t (a INT)").await;
    ok(&db, &mut s, "CREATE TABLE __t (a INT)").await;
    ok(&db, &mut s, "GRANT SELECT ON t TO bob").await;
    let before = privileges::load(&db, None).await.unwrap();
    act_as(&mut s, Some("bob"));
    // As if each had been missing a moment ago.
    for name in ["t", "__t"] {
        let sql = format!("CREATE TABLE IF NOT EXISTS {name} (a INT)");
        let done = Box::pin(privilege_statements::before_create(&db, &s.state, &sql, name)).await;
        assert_eq!(done, Ok(None), "{name}");
        ok(&db, &mut s, &sql).await;
    }
    assert_eq!(privileges::load(&db, None).await.unwrap(), before);
    ok(&db, &mut s, "BEGIN").await;
    refused(&db, &mut s, "SELECT a FROM nosuch").await;
    let e = refused(&db, &mut s, "CREATE TABLE __x (a INT)").await;
    assert!(e.contains("25P02"), "{e}");
    ok(&db, &mut s, "ROLLBACK").await;
    assert_eq!(privileges::load(&db, None).await.unwrap(), before);
}

/// A relation is its maker's however it is made, with nothing of one that
/// had its name, and one whose name begins with two underscores is marked by
/// the time it is there. A `CREATE` that fails leaves no marker.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_new_relation_is_its_makers_alone() {
    use crate::core::rql::privileges;
    let db = db().await;
    let mut s = session(&db);
    roles(&db, &mut s, &["alice", "bob"]).await;
    ok(&db, &mut s, "GRANT CREATE ON SCHEMA public TO alice").await;
    ok(&db, &mut s, "CREATE TABLE src (a INT)").await;
    ok(&db, &mut s, "GRANT SELECT ON src TO alice").await;
    // What an earlier release left of a table that is gone.
    for (grantee, privilege) in [("bob", "OWNER"), ("bob", "SELECT")] {
        let left = privileges::AclRow {
            relation: "again".to_string(),
            grantee: grantee.to_string(),
            privilege: privilege.to_string(),
            grantor: "bob".to_string(),
            grantable: false,
        };
        privileges::put(&db, &left, None).await.unwrap();
    }
    ok(&db, &mut s, "DO $$ BEGIN CREATE TABLE __by_do (a INT); END $$").await;
    act_as(&mut s, Some("alice"));
    let made = ["again", "__made", "__into", "__view", "__mv2"];
    for sql in [
        "CREATE TABLE again (a INT)",
        "CREATE TABLE __made (a INT)",
        "SELECT a INTO __into FROM src",
        "CREATE VIEW __view AS SELECT a FROM src",
        "CREATE MATERIALIZED VIEW mv AS SELECT a FROM src",
        "GRANT SELECT ON mv TO bob",
        "ALTER MATERIALIZED VIEW mv RENAME TO __mv2",
        "REFRESH MATERIALIZED VIEW __mv2",
    ] {
        ok(&db, &mut s, sql).await;
    }
    for name in made {
        ok(&db, &mut s, &format!("SELECT a FROM {name}")).await;
    }
    refused(&db, &mut s, "CREATE TABLE __failed AS SELECT a / 0 AS a FROM nosuch").await;
    ok(&db, &mut s, "BEGIN").await;
    ok(&db, &mut s, "CREATE TABLE __undone (a INT)").await;
    ok(&db, &mut s, "ROLLBACK").await;
    act_as(&mut s, Some("bob"));
    refused(&db, &mut s, "CREATE TABLE __not_his (a INT)").await;
    ok(&db, &mut s, "SELECT a FROM __mv2").await;
    for name in ["again", "__made", "__into", "__view", "__by_do"] {
        let e = refused(&db, &mut s, &format!("SELECT a FROM {name}")).await;
        assert!(e.contains("42501"), "{name}: {e}");
    }
    let rows = privileges::load(&db, None).await.unwrap();
    for name in made {
        assert_eq!(privileges::owner_of(&rows, name), Some("alice"), "{name}");
    }
    assert_eq!(rows.iter().filter(|r| r.relation == "again").count(), 1);
    for name in ["__failed", "__undone", "__not_his", "mv"] {
        assert!(rows.iter().all(|r| r.relation != name), "{name}");
    }
}

/// What the catalogue keeps under a key of its own (the schema, the
/// database, the roles' attributes) is no relation's: a statement on a
/// relation called so leaves it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_relation_called_as_a_key_leaves_the_keys_rows() {
    use crate::core::rql::privileges;
    let db = db().await;
    let mut s = session(&db);
    roles(&db, &mut s, &["alice"]).await;
    for sql in [
        "REVOKE CREATE ON SCHEMA public FROM PUBLIC",
        "GRANT CREATE ON SCHEMA public TO alice",
        "CREATE ROLE maker CREATEDB CREATEROLE",
    ] {
        ok(&db, &mut s, sql).await;
    }
    for (relation, privilege) in [(privileges::DATABASE_KEY, "NOCONNECT"), (crate::auth::ROLE_ATTR_RELATION, "kept")] {
        let row = privileges::AclRow {
            relation: relation.to_string(),
            grantee: "public".to_string(),
            privilege: privilege.to_string(),
            grantor: "rasterized".to_string(),
            grantable: false,
        };
        privileges::put(&db, &row, None).await.unwrap();
    }
    async fn kept(db: &Arc<Database>) -> Vec<String> {
        let rows = privileges::load(db, None).await.unwrap();
        let mut keys: Vec<String> = rows.iter().filter(|r| r.relation.starts_with('@')).map(|r| format!("{r:?}")).collect();
        keys.sort();
        keys
    }
    let before = kept(&db).await;
    assert!(before.len() >= 4, "{before:?}");
    act_as(&mut s, Some("alice"));
    ok(&db, &mut s, "CREATE TABLE t (a INT)").await;
    ok(&db, &mut s, "CREATE VIEW v AS SELECT a FROM t").await;
    for sql in [
        "CREATE TABLE \"@database\" (a INT)",
        "CREATE TABLE \"@attr\" (a INT)",
        "CREATE TABLE IF NOT EXISTS \"@schema:public\" (a INT)",
        "CREATE VIEW \"@attr\" AS SELECT a FROM t",
        "CREATE SEQUENCE \"@role:maker\"",
        "SELECT a INTO \"@attr\" FROM t",
        "ALTER VIEW v RENAME TO \"@database\"",
        "ALTER TABLE t RENAME TO \"@attr\"",
    ] {
        let e = refused(&db, &mut s, sql).await;
        assert!(e.contains("42939"), "{sql}: {e}");
        assert_eq!(kept(&db).await, before, "{sql}");
    }
    let e = refused(&db, &mut s, "DO $$ BEGIN CREATE TABLE \"@attr\" (a INT); END $$").await;
    assert!(e.contains("is reserved"), "{e}");
    for key in ["@schema:public", "@attr", "@database"] {
        ok(&db, &mut s, &format!("DROP TABLE IF EXISTS \"{key}\"")).await;
        refused(&db, &mut s, &format!("DROP TABLE \"{key}\"")).await;
        assert_eq!(kept(&db).await, before, "{key}");
    }
    ok(&db, &mut s, "SELECT a FROM v").await;
    // A superuser is not refused by the name, and changes no key either.
    act_as(&mut s, None);
    for sql in ["CREATE TABLE \"@attr\" (a INT)", "ALTER TABLE \"@attr\" RENAME TO \"@database\"", "DROP TABLE IF EXISTS \"@database\""] {
        if let Err(e) = send(&db, &mut s, sql).await {
            assert!(!e.contains("42939"), "{sql}: {e}");
        }
        assert_eq!(kept(&db).await, before, "{sql}");
    }
}

/// What an UPDATE sets beside the client's columns, once a table's `xmin` was
/// read, asks for no right; what the client writes does.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_grant_on_columns_updates_a_table_whose_xmin_was_read() {
    let db = db().await;
    let mut s = session(&db);
    roles(&db, &mut s, &["part_r"]).await;
    for sql in [
        "CREATE TABLE cx (id INT PRIMARY KEY, v INT, w INT)",
        "INSERT INTO cx VALUES (1, 0, 0)",
        "GRANT INSERT, SELECT, UPDATE (v) ON cx TO part_r",
        "SELECT xmin, id FROM cx",
    ] {
        ok(&db, &mut s, sql).await;
    }
    act_as(&mut s, Some("part_r"));
    ok(&db, &mut s, "INSERT INTO cx VALUES (1, 1, 1) ON CONFLICT (id) DO UPDATE SET v = excluded.v").await;
    ok(&db, &mut s, "UPDATE cx SET v = v + 1 WHERE id = 1").await;
    for sql in [
        "UPDATE cx SET w = 5 WHERE id = 1",
        "UPDATE cx SET __row_version = 5, v = 3 WHERE id = 1",
        "INSERT INTO cx VALUES (1, 1, 1) ON CONFLICT (id) DO UPDATE SET __row_version = 5, v = 3",
        "INSERT INTO cx VALUES (1, 1, 1) ON CONFLICT (id) DO UPDATE SET w = excluded.w",
    ] {
        let e = refused(&db, &mut s, sql).await;
        assert!(e.contains("42501") || e.contains("42601") || e.contains("42703"), "{sql}: {e}");
    }
    assert_eq!(first_cell(&db, &mut s, "SELECT v || ':' || w FROM cx").await.as_deref(), Some("2:0"));
}

/// A client's table whose name begins with two underscores keeps what every
/// role could do with it in the releases that made it, until its owner takes
/// that from PUBLIC. One made now is asked about as any, and a grant on all
/// tables covers both.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_table_with_two_underscores_is_granted_with_all_tables() {
    use crate::core::rql::privileges;
    let db = db().await;
    let mut s = session(&db);
    roles(&db, &mut s, &["migrator", "app", "other", "alice"]).await;
    ok(&db, &mut s, "GRANT CREATE ON SCHEMA public TO migrator, alice").await;
    act_as(&mut s, Some("migrator"));
    ok(&db, &mut s, "CREATE TABLE \"__EFMigrationsHistory\" (id INT)").await;
    ok(&db, &mut s, "CREATE TABLE \"__new\" (id INT)").await;
    // As an earlier release left it.
    let filter = format!("relation = '__EFMigrationsHistory' AND privilege = '{}'", privileges::ASKED);
    privileges::delete_where(&db, &filter, None).await.unwrap();
    // A role that owns every other table grants on all of them, as before.
    act_as(&mut s, Some("alice"));
    ok(&db, &mut s, "CREATE TABLE hers (id INT)").await;
    ok(&db, &mut s, "GRANT SELECT ON ALL TABLES IN SCHEMA public TO app").await;
    act_as(&mut s, Some("app"));
    for sql in [
        "SELECT id FROM \"__EFMigrationsHistory\"",
        "INSERT INTO \"__EFMigrationsHistory\" VALUES (1)",
        "BEGIN",
        "LOCK TABLE \"__EFMigrationsHistory\" IN ACCESS EXCLUSIVE MODE",
        "COMMIT",
    ] {
        ok(&db, &mut s, sql).await;
    }
    for sql in ["DROP TABLE \"__EFMigrationsHistory\"", "SELECT id FROM \"__new\""] {
        let e = refused(&db, &mut s, sql).await;
        assert!(e.contains("42501"), "{sql}: {e}");
    }
    act_as(&mut s, None);
    ok(&db, &mut s, "GRANT SELECT ON ALL TABLES IN SCHEMA public TO app").await;
    act_as(&mut s, Some("migrator"));
    ok(&db, &mut s, "ALTER TABLE \"__new\" RENAME TO \"__newer\"").await;
    ok(&db, &mut s, "REVOKE INSERT ON \"__EFMigrationsHistory\" FROM PUBLIC").await;
    act_as(&mut s, Some("other"));
    ok(&db, &mut s, "SELECT id FROM \"__EFMigrationsHistory\"").await;
    for sql in ["INSERT INTO \"__EFMigrationsHistory\" VALUES (2)", "SELECT id FROM \"__newer\""] {
        let e = refused(&db, &mut s, sql).await;
        assert!(e.contains("42501"), "{sql}: {e}");
    }
    act_as(&mut s, Some("migrator"));
    ok(&db, &mut s, "REVOKE ALL ON \"__EFMigrationsHistory\" FROM PUBLIC").await;
    act_as(&mut s, Some("other"));
    refused(&db, &mut s, "SELECT id FROM \"__EFMigrationsHistory\"").await;
    act_as(&mut s, Some("app"));
    ok(&db, &mut s, "SELECT id FROM \"__EFMigrationsHistory\"").await;
    ok(&db, &mut s, "SELECT id FROM \"__newer\"").await;
}

/// One committed after the statement was checked is asked about again before
/// it is replaced.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_routine_found_when_it_is_written_is_its_owners() {
    use crate::core::rql::functions::{load, parse_routine_statement};
    let db = db().await;
    let (mut a, mut b) = (session(&db), session(&db));
    roles(&db, &mut a, &["alice", "bob"]).await;
    ok(&db, &mut a, "GRANT CREATE ON SCHEMA public TO alice, bob").await;
    act_as(&mut a, Some("alice"));
    act_as(&mut b, Some("bob"));
    ok(&db, &mut a, "CREATE FUNCTION f() RETURNS int LANGUAGE sql AS 'SELECT 1'").await;
    let replace = "CREATE OR REPLACE FUNCTION f() RETURNS int LANGUAGE sql AS 'SELECT 2'";
    for (s, replaced) in [(&mut b, false), (&mut a, true)] {
        let parsed = parse_routine_statement(replace).unwrap();
        s.state.statement_failed = false;
        Box::pin(routine_statements::handle_routine_statement(&db, &mut s.state, &mut s.server, parsed, &[], false)).await.unwrap();
        assert_eq!(!s.state.statement_failed, replaced);
        let body = load(&db, Some("f"), None).await.unwrap()[0].body.clone();
        assert_eq!(body.contains('2'), replaced, "{body}");
    }
}

/// A procedure and a function may have one name, made in either order, and
/// each is its own creator's.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_procedure_and_a_function_of_one_name_have_an_owner_each() {
    let db = db().await;
    let mut s = session(&db);
    roles(&db, &mut s, &["alice", "bob"]).await;
    ok(&db, &mut s, "GRANT CREATE ON SCHEMA public TO alice, bob").await;
    ok(&db, &mut s, "CREATE TABLE t (id INT)").await;
    ok(&db, &mut s, "GRANT ALL ON t TO alice, bob").await;
    let procedure = |name: &str| format!("CREATE PROCEDURE {name}(a int) LANGUAGE sql AS 'INSERT INTO t (id) VALUES (a)'");
    let function = |name: &str| format!("CREATE FUNCTION {name}(a int, b int) RETURNS int LANGUAGE sql AS 'SELECT a + b'");
    act_as(&mut s, Some("alice"));
    for sql in [procedure("p1"), function("p1"), function("p2"), procedure("p2"), procedure("p3")] {
        ok(&db, &mut s, &sql).await;
    }
    for name in ["p1", "p2"] {
        assert_eq!(first_cell(&db, &mut s, &format!("SELECT {name}(1, 2)")).await.as_deref(), Some("3"), "{name}");
        ok(&db, &mut s, &format!("CALL {name}(1)")).await;
    }
    act_as(&mut s, Some("bob"));
    ok(&db, &mut s, &function("p3")).await;
    for sql in [
        "CREATE FUNCTION p1(a int) RETURNS int LANGUAGE sql AS 'SELECT 1'",
        "CREATE PROCEDURE p3(a int, b int) LANGUAGE sql AS 'INSERT INTO t (id) VALUES (a)'",
        "DROP FUNCTION p1",
        "DROP PROCEDURE p3",
    ] {
        let e = refused(&db, &mut s, sql).await;
        assert!(e.contains("42501"), "{sql}: {e}");
    }
    let rows = crate::core::rql::privileges::load(&db, None).await.unwrap();
    for (key, owner) in [
        ("@procedure:p1", "alice"),
        ("@function:p1", "alice"),
        ("@function:p2", "alice"),
        ("@procedure:p2", "alice"),
        ("@procedure:p3", "alice"),
        ("@function:p3", "bob"),
    ] {
        assert_eq!(crate::core::rql::privileges::owner_of(&rows, key), Some(owner), "{key}");
    }
    ok(&db, &mut s, "DROP FUNCTION p3").await;
    act_as(&mut s, Some("alice"));
    for sql in ["DROP PROCEDURE p3", "DROP FUNCTION p1", "DROP PROCEDURE p1"] {
        ok(&db, &mut s, sql).await;
    }
}

/// Each overload of a function has its own owner, grants and SECURITY DEFINER,
/// which a CREATE, a DROP or a GRANT of another leaves as they are.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn each_overload_of_a_function_has_its_own_rights() {
    use crate::core::rql::privileges;
    let db = db().await;
    let mut s = session(&db);
    roles(&db, &mut s, &["alice", "bob"]).await;
    let one = |name: &str, definer: &str, column: &str| {
        format!("CREATE OR REPLACE FUNCTION {name}(k int) RETURNS text LANGUAGE sql {definer} AS 'SELECT {column} FROM sal WHERE id = k'")
    };
    let two = |name: &str, definer: &str, column: &str| {
        format!("CREATE OR REPLACE FUNCTION {name}(k int, j int) RETURNS text LANGUAGE sql {definer} AS 'SELECT {column} FROM sal WHERE id = k'")
    };
    for sql in [
        "GRANT CREATE ON SCHEMA public TO alice".to_string(),
        "CREATE TABLE sal (id INT PRIMARY KEY, name TEXT, secret TEXT)".into(),
        "INSERT INTO sal VALUES (1, 'ann', 's1')".into(),
        // SECURITY DEFINER of the one made last, and of the one made first.
        two("od", "", "secret"),
        one("od", "SECURITY DEFINER", "name"),
        one("oe", "SECURITY DEFINER", "name"),
        two("oe", "", "secret"),
        // EXECUTE on one of two.
        one("ge", "SECURITY DEFINER", "name"),
        two("ge", "SECURITY DEFINER", "secret"),
        "REVOKE EXECUTE ON FUNCTION ge(int), ge(int, int) FROM PUBLIC".into(),
        "GRANT EXECUTE ON FUNCTION ge(int) TO alice".into(),
        // And what is left of it once the other is dropped.
        one("dx", "SECURITY DEFINER", "name"),
        two("dx", "SECURITY DEFINER", "secret"),
        "REVOKE EXECUTE ON FUNCTION dx(int), dx(int, int) FROM PUBLIC".into(),
        "DROP FUNCTION dx(int)".into(),
    ] {
        ok(&db, &mut s, &sql).await;
    }
    act_as(&mut s, Some("alice"));
    for (sql, denied) in [
        ("SELECT od(1, 2)", "permission denied for table sal"),
        ("SELECT oe(1, 2)", "permission denied for table sal"),
        ("SELECT ge(1, 2)", "permission denied for function ge"),
        ("SELECT dx(1, 2)", "permission denied for function dx"),
    ] {
        let e = refused(&db, &mut s, sql).await;
        assert!(e.contains(denied), "{sql}: {e}");
    }
    for sql in ["SELECT od(1)", "SELECT oe(1)", "SELECT ge(1)"] {
        assert_eq!(first_cell(&db, &mut s, sql).await.as_deref(), Some("ann"), "{sql}");
    }
    for (sql, may) in [
        ("SELECT has_function_privilege('ge(int)', 'EXECUTE')", "t"),
        ("SELECT has_function_privilege('ge(int, int)', 'EXECUTE')", "f"),
        ("SELECT has_function_privilege('public.dx(int, int)', 'EXECUTE')", "f"),
    ] {
        assert_eq!(first_cell(&db, &mut s, sql).await.as_deref(), Some(may), "{sql}");
    }
    // One without the grant option gives nothing: a warning, as in
    // PostgreSQL. One that may not even call it is refused.
    ok(&db, &mut s, "GRANT EXECUTE ON FUNCTION ge(int) TO bob").await;
    let e = refused(&db, &mut s, "GRANT EXECUTE ON FUNCTION ge(int, int) TO bob").await;
    assert!(e.contains("42501"), "{e}");
    act_as(&mut s, Some("bob"));
    for sql in ["SELECT ge(1)", "SELECT ge(1, 2)"] {
        let e = refused(&db, &mut s, sql).await;
        assert!(e.contains("permission denied for function ge"), "{sql}: {e}");
    }
    act_as(&mut s, Some("alice"));

    // A superuser's overload of a role's function is the superuser's; the
    // role's stay its own, also when one of them is dropped.
    let mine = |args: &str, value: &str| format!("CREATE OR REPLACE FUNCTION f_a({args}) RETURNS text LANGUAGE sql AS 'SELECT ''{value}'''");
    ok(&db, &mut s, &mine("a int", "one")).await;
    ok(&db, &mut s, &mine("a int, b int, c int, d int", "four")).await;
    act_as(&mut s, None);
    ok(&db, &mut s, &mine("a int, b int", "superuser")).await;
    let definer = "CREATE FUNCTION f_a(k int, j int, l int) RETURNS text LANGUAGE sql SECURITY DEFINER AS 'SELECT secret FROM sal WHERE id = k'";
    ok(&db, &mut s, definer).await;
    act_as(&mut s, Some("alice"));
    let replaced = mine("a int, b int", "alice");
    for sql in [replaced.as_str(), "DROP FUNCTION f_a(int, int)", "DROP FUNCTION f_a(int, int, int)"] {
        let e = refused(&db, &mut s, sql).await;
        assert!(e.contains("must be owner of function f_a"), "{sql}: {e}");
    }
    assert_eq!(first_cell(&db, &mut s, "SELECT f_a(1, 2)").await.as_deref(), Some("superuser"));
    assert_eq!(first_cell(&db, &mut s, "SELECT f_a(1, 2, 3)").await.as_deref(), Some("s1"));
    ok(&db, &mut s, "DROP FUNCTION f_a(int)").await;
    ok(&db, &mut s, &mine("a int, b int, c int, d int", "again")).await;
    // A role that owns one overload owns something.
    act_as(&mut s, None);
    let e = refused(&db, &mut s, "DROP ROLE alice").await;
    assert!(e.contains("function f_a"), "{e}");
    ok(&db, &mut s, "REASSIGN OWNED BY alice TO bob").await;
    ok(&db, &mut s, "DROP ROLE alice").await;
    act_as(&mut s, Some("bob"));
    refused(&db, &mut s, "DROP FUNCTION f_a(int, int)").await;
    ok(&db, &mut s, "DROP FUNCTION f_a(int, int, int, int)").await;
    // With the last overload of a name go all its rows.
    act_as(&mut s, None);
    ok(&db, &mut s, "DROP FUNCTION f_a(int, int), f_a(int, int, int)").await;
    let rows = privileges::load(&db, None).await.unwrap();
    assert!(!rows.iter().any(|r| r.relation.contains(":f_a")), "{rows:?}");
}

/// The rights of a function are read as a release that kept them by its name
/// wrote them, are written for it to read, and what it changes there counts
/// for every overload.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_rights_of_a_functions_name_are_those_of_its_overloads() {
    use crate::core::rql::privileges::{self, AclRow, DEFINER, NOEXECUTE};
    let db = db().await;
    let mut s = session(&db);
    roles(&db, &mut s, &["alice"]).await;
    async fn all(db: &Arc<Database>) -> Vec<AclRow> {
        privileges::load(db, None).await.unwrap()
    }
    let (name, one, two) = ("@function:f", "@function:f(integer)", "@function:f(integer,integer)");
    let create = |args: &str, definer: &str| format!("CREATE OR REPLACE FUNCTION f({args}) RETURNS int LANGUAGE sql {definer} AS 'SELECT 1'");
    let revoke = "REVOKE EXECUTE ON FUNCTION f(int), f(int, int) FROM PUBLIC";
    for sql in [create("a int", ""), create("a int, b int", ""), revoke.into()] {
        ok(&db, &mut s, &sql).await;
    }
    // The name's have what every one has: no grant and no SECURITY DEFINER
    // that one lacks.
    ok(&db, &mut s, "GRANT EXECUTE ON FUNCTION f(int, int) TO alice").await;
    ok(&db, &mut s, &create("a int", "SECURITY DEFINER")).await;
    let rows = all(&db).await;
    for (privilege, there) in [("OWNER", true), (NOEXECUTE, true), ("EXECUTE", false), (DEFINER, false)] {
        assert_eq!(rows.iter().any(|r| r.relation == name && r.privilege == privilege), there, "{privilege}: {rows:?}");
    }
    assert!(privileges::is_definer(&rows, one) && !privileges::is_definer(&rows, two), "{rows:?}");
    assert!(!privileges::may_execute(&rows, "alice", one) && privileges::may_execute(&rows, "alice", two), "{rows:?}");
    // An earlier release's GRANT, and its REVOKE.
    let row = |grantee: &str, privilege: &str| AclRow {
        relation: name.into(),
        grantee: grantee.into(),
        privilege: privilege.into(),
        grantor: "rasterized".into(),
        grantable: false,
    };
    privileges::put(&db, &row("alice", "EXECUTE"), None).await.unwrap();
    let rows = all(&db).await;
    assert!([one, two].iter().all(|key| privileges::may_execute(&rows, "alice", key)), "{rows:?}");
    ok(&db, &mut s, "GRANT EXECUTE ON FUNCTION f(int), f(int, int) TO alice").await;
    privileges::delete_where(&db, "relation = '@function:f' AND privilege = 'EXECUTE'", None).await.unwrap();
    let rows = all(&db).await;
    assert!(![one, two].iter().any(|key| privileges::may_execute(&rows, "alice", key)), "{rows:?}");
    // An earlier release's SECURITY DEFINER is every overload's; once one is
    // made again without it, the others have it still.
    privileges::put(&db, &row("-", DEFINER), None).await.unwrap();
    ok(&db, &mut s, &create("a int", "")).await;
    let rows = all(&db).await;
    assert!(!privileges::is_definer(&rows, one) && privileges::is_definer(&rows, two), "{rows:?}");
}

/// Statements that change the grants of one function's overloads at once keep
/// its owner and what was revoked from PUBLIC, and each other's grants; so
/// does a settling that finds an overload without rows of its own.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn grants_on_the_overloads_of_a_function_at_once_keep_its_rights() {
    use crate::core::rql::privileges::{self, AclRow};
    use crate::core::rql::routine_rights::settle;
    let db = db().await;
    let mut s = session(&db);
    roles(&db, &mut s, &["alice", "x1", "x2"]).await;
    ok(&db, &mut s, "GRANT CREATE ON SCHEMA public TO alice").await;
    act_as(&mut s, Some("alice"));
    for sql in [
        "CREATE FUNCTION f(a int) RETURNS int LANGUAGE sql AS 'SELECT 1'",
        "CREATE FUNCTION f(a int, b int) RETURNS int LANGUAGE sql AS 'SELECT 2'",
        "REVOKE EXECUTE ON FUNCTION f(int), f(int, int) FROM PUBLIC",
    ] {
        ok(&db, &mut s, sql).await;
    }
    let (one, two) = ("@function:f(integer)", "@function:f(integer,integer)");
    let held = |rows: &[AclRow]| {
        for key in [one, two] {
            assert!(privileges::owns(rows, "alice", key) && !privileges::may_execute(rows, "nobody", key), "{rows:?}");
        }
    };
    let grants = |role: &'static str| {
        let db = db.clone();
        async move {
            let mut s = session(&db);
            act_as(&mut s, Some("alice"));
            for _ in 0..15 {
                ok(&db, &mut s, &format!("GRANT EXECUTE ON ALL FUNCTIONS IN SCHEMA public TO {role}")).await;
                ok(&db, &mut s, &format!("REVOKE EXECUTE ON FUNCTION f(int) FROM {role}")).await;
            }
        }
    };
    let (first, second) = (tokio::spawn(grants("x1")), tokio::spawn(grants("x2")));
    first.await.unwrap();
    second.await.unwrap();
    let rows = privileges::load(&db, None).await.unwrap();
    held(&rows);
    for role in ["x1", "x2"] {
        assert!(!privileges::may_execute(&rows, role, one), "{role}: {rows:?}");
        assert!(privileges::may_execute(&rows, role, two), "{role}: {rows:?}");
    }
    // What another node's settling left of a GRANT: rows, and no marker.
    ok(&db, &mut s, "GRANT EXECUTE ON FUNCTION f(int), f(int, int) TO x1, x2").await;
    ok(&db, &mut s, "REVOKE EXECUTE ON FUNCTION f(int), f(int, int) FROM x1, x2").await;
    let left = AclRow {
        relation: "@function/2:f".into(),
        grantee: "x1".into(),
        privilege: "EXECUTE".into(),
        grantor: "alice".into(),
        grantable: false,
    };
    privileges::put(&db, &left, None).await.unwrap();
    settle(&db, "function", "f", None).await.unwrap();
    held(&privileges::load(&db, None).await.unwrap());
}

/// Two sessions make an object of one name at once: the second waits, fails,
/// and the object stays the first one's.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_object_made_by_two_sessions_at_once_is_the_firsts() {
    let db = db().await;
    let (mut a, mut b) = (session(&db), session(&db));
    roles(&db, &mut a, &["alice", "bob"]).await;
    ok(&db, &mut a, "GRANT CREATE ON SCHEMA public TO alice, bob").await;
    act_as(&mut a, Some("alice"));
    act_as(&mut b, Some("bob"));
    // The catalogues are made by the first of each kind.
    for sql in [
        "CREATE FUNCTION f0() RETURNS int LANGUAGE sql AS 'SELECT 1'",
        "CREATE TYPE ty0 AS ENUM ('a')",
        "CREATE DOMAIN dm0 AS int",
    ] {
        ok(&db, &mut a, sql).await;
    }
    for (key, create, change) in [
        ("@function:f", "CREATE FUNCTION f() RETURNS int LANGUAGE sql AS 'SELECT 1'", "DROP FUNCTION f()"),
        ("@type:ty", "CREATE TYPE ty AS ENUM ('a')", "DROP TYPE ty"),
        ("@domain:dm", "CREATE DOMAIN dm AS int", "DROP DOMAIN dm"),
    ] {
        ok(&db, &mut a, "BEGIN").await;
        ok(&db, &mut a, create).await;
        let first = async {
            tokio::time::sleep(std::time::Duration::from_millis(300)).await;
            ok(&db, &mut a, "COMMIT").await;
        };
        let (second, ()) = tokio::join!(send(&db, &mut b, create), first);
        assert!(second.is_err(), "{create}");
        let rows = crate::core::rql::privileges::load(&db, None).await.unwrap();
        let owners: Vec<&str> =
            rows.iter().filter(|r| r.relation == key && r.privilege == "OWNER").map(|r| r.grantee.as_str()).collect();
        assert_eq!(owners, ["alice"], "{key}");
        let e = refused(&db, &mut b, change).await;
        assert!(e.contains("42501"), "{change}: {e}");
    }
    let e = refused(&db, &mut b, "CREATE OR REPLACE FUNCTION f() RETURNS int LANGUAGE sql AS 'SELECT 3'").await;
    assert!(e.contains("42501"), "{e}");
    ok(&db, &mut a, "CREATE OR REPLACE FUNCTION f() RETURNS int LANGUAGE sql AS 'SELECT 4'").await;
}

/// The owner of a type or a domain is kept when it is renamed, and goes when
/// it is dropped: a later one of the name is its own maker's.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_types_owner_follows_its_name_and_goes_with_it() {
    let db = db().await;
    let mut s = session(&db);
    roles(&db, &mut s, &["alice", "bob"]).await;
    ok(&db, &mut s, "GRANT CREATE ON SCHEMA public TO alice, bob").await;
    act_as(&mut s, Some("alice"));
    ok(&db, &mut s, "CREATE TYPE mood AS ENUM ('a')").await;
    ok(&db, &mut s, "CREATE DOMAIN small AS int").await;
    ok(&db, &mut s, "ALTER TYPE mood RENAME TO mood2").await;
    ok(&db, &mut s, "ALTER DOMAIN small RENAME TO small2").await;
    // The names are free, and the next ones under them another's.
    act_as(&mut s, Some("bob"));
    ok(&db, &mut s, "CREATE TYPE mood AS ENUM ('a')").await;
    ok(&db, &mut s, "CREATE DOMAIN small AS int").await;
    for sql in ["DROP TYPE mood2", "DROP DOMAIN small2", "ALTER TYPE mood2 ADD VALUE 'b'"] {
        let e = refused(&db, &mut s, sql).await;
        assert!(e.contains("42501"), "{sql}: {e}");
    }
    act_as(&mut s, Some("alice"));
    refused(&db, &mut s, "DROP TYPE mood").await;
    refused(&db, &mut s, "DROP DOMAIN small").await;
    ok(&db, &mut s, "DROP TYPE mood2").await;
    ok(&db, &mut s, "DROP DOMAIN small2").await;
    let rows = crate::core::rql::privileges::load(&db, None).await.unwrap();
    let left = |key: &str| rows.iter().any(|r| r.relation == key);
    assert!(!left("@type:mood2") && !left("@domain:small2"));
    assert!(left("@type:mood") && left("@domain:small"));
}

/// A role with rights to some columns reads those alone, whichever way a
/// statement names the others.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_grant_on_columns_reads_no_whole_row() {
    let db = db().await;
    let mut s = session(&db);
    roles(&db, &mut s, &["part_r"]).await;
    for sql in [
        "CREATE TABLE emp (id INT PRIMARY KEY, name TEXT, salary INT)",
        "CREATE TABLE guess (salary INT)",
        "INSERT INTO emp VALUES (1, 'a', 10)",
        "INSERT INTO guess VALUES (10)",
        "GRANT SELECT (id, name), UPDATE (name) ON emp TO part_r",
        "GRANT SELECT ON guess TO part_r",
    ] {
        ok(&db, &mut s, sql).await;
    }
    act_as(&mut s, Some("part_r"));
    for sql in [
        "SELECT row_to_json(e) FROM emp e",
        "SELECT q.c FROM emp AS q (a, b, c)",
        "SELECT SALARY FROM emp",
        "SELECT id FROM emp NATURAL JOIN guess",
        "WITH w AS (UPDATE emp SET salary = 1 RETURNING id) UPDATE emp SET name = 'x'",
    ] {
        let e = refused(&db, &mut s, sql).await;
        assert!(e.contains("42501"), "{sql}: {e}");
    }
    for sql in [
        "SELECT id, NAME FROM emp WHERE emp.id = 1",
        "SELECT e.id AS e FROM emp e ORDER BY e.name",
        "SELECT id FROM emp WHERE id IN (SELECT id FROM emp)",
        "UPDATE emp SET NAME = 'b' WHERE id = 1",
    ] {
        ok(&db, &mut s, sql).await;
    }
}

/// Whichever way a statement spells the table and the column: with a comment
/// in it, in another case, quoted, or from a routine's body.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_columns_grants_follow_it_however_it_is_written() {
    let db = db().await;
    let mut s = session(&db);
    roles(&db, &mut s, &["dr"]).await;
    ok(&db, &mut s, "CREATE TABLE \"MyT\" (keep INT, gone INT)").await;
    for drop in [
        "/* a */ ALTER TABLE \"MyT\" DROP COLUMN gone",
        "ALTER /* a */ TABLE \"MyT\" DROP COLUMN gone",
        "ALTER TABLE /* a */ \"MyT\" DROP COLUMN gone",
        "ALTER TABLE -- a\n \"MyT\" DROP /* b */ COLUMN gone",
        "ALTER TABLE \"MyT\" DROP COLUMN GONE",
        "ALTER TABLE myt DROP COLUMN gone",
        "DO $$ BEGIN ALTER TABLE \"MyT\" DROP COLUMN gone; END $$",
        "DO $$ BEGIN ALTER TABLE /* a */ \"MyT\" DROP COLUMN gone; END $$",
    ] {
        ok(&db, &mut s, "GRANT SELECT (keep, gone) ON \"MyT\" TO dr").await;
        ok(&db, &mut s, drop).await;
        ok(&db, &mut s, "ALTER TABLE \"MyT\" ADD COLUMN gone INT").await;
        act_as(&mut s, Some("dr"));
        ok(&db, &mut s, "SELECT keep FROM \"MyT\"").await;
        let e = refused(&db, &mut s, "SELECT gone FROM \"MyT\"").await;
        assert!(e.contains("42501"), "{drop}: {e}");
        act_as(&mut s, None);
    }
    // A renamed column's go to its new name, and stay with it.
    for (rename, now) in [
        ("ALTER TABLE /* a */ \"MyT\" RENAME COLUMN keep TO k1", "k1"),
        ("ALTER TABLE myt RENAME COLUMN K1 TO k2", "k2"),
        ("DO $$ BEGIN ALTER TABLE /* a */ \"MyT\" RENAME COLUMN k2 TO k3; END $$", "k3"),
    ] {
        ok(&db, &mut s, rename).await;
        act_as(&mut s, Some("dr"));
        ok(&db, &mut s, &format!("SELECT {now} FROM \"MyT\"")).await;
        act_as(&mut s, None);
    }
    // A renamed table's too, and a string keeps what is in it.
    ok(&db, &mut s, "ALTER TABLE /* a */ \"MyT\" RENAME TO \"My Table\"").await;
    act_as(&mut s, Some("dr"));
    ok(&db, &mut s, "SELECT k3 FROM \"My Table\"").await;
    act_as(&mut s, None);
    ok(&db, &mut s, "ALTER TABLE /* a */ \"My Table\" ADD COLUMN note TEXT DEFAULT 'it''s /* kept */ -- here'").await;
    ok(&db, &mut s, "INSERT INTO \"My Table\" (k3) VALUES (1)").await;
    let kept = first_cell(&db, &mut s, "SELECT note FROM \"My Table\"").await;
    assert_eq!(kept.as_deref(), Some("it's /* kept */ -- here"));
}

/// The owner of an object is who made it, whatever was kept under the name of
/// one that is gone; a DROP INDEX asks every table that has an index of the
/// name.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_new_object_is_its_makers_and_an_index_name_of_two_tables_both_owners() {
    let db = db().await;
    let mut s = session(&db);
    roles(&db, &mut s, &["alice", "bob"]).await;
    ok(&db, &mut s, "GRANT CREATE ON SCHEMA public TO alice, bob").await;
    // A row an older release left behind: no such function is there.
    let left = crate::core::rql::privileges::AclRow {
        relation: "@function:f".to_string(),
        grantee: "alice".to_string(),
        privilege: "OWNER".to_string(),
        grantor: "alice".to_string(),
        grantable: false,
    };
    crate::core::rql::privileges::put(&db, &left, None).await.unwrap();
    act_as(&mut s, Some("bob"));
    ok(&db, &mut s, "CREATE FUNCTION f() RETURNS int LANGUAGE sql AS 'SELECT 1'").await;
    act_as(&mut s, Some("alice"));
    let e = refused(&db, &mut s, "DROP FUNCTION f()").await;
    assert!(e.contains("42501"), "{e}");
    act_as(&mut s, Some("bob"));
    ok(&db, &mut s, "DROP FUNCTION f()").await;
    for (role, table) in [("alice", "ta"), ("bob", "tb")] {
        act_as(&mut s, Some(role));
        ok(&db, &mut s, &format!("CREATE TABLE {table} (id INT PRIMARY KEY, v INT, doc JSONB)")).await;
        ok(&db, &mut s, &format!("CREATE INDEX same ON {table} ((doc->>'a'))")).await;
    }
    for role in ["alice", "bob"] {
        act_as(&mut s, Some(role));
        let e = refused(&db, &mut s, "DROP INDEX same").await;
        assert!(e.contains("42501") && e.contains("must be owner of index same"), "{role}: {e}");
    }
}

/// A statement that has been run often is asked for as the first time was,
/// for a table with a space in its name too.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_repeated_statement_on_a_spaced_name_follows_grants_and_policies() {
    let db = db().await;
    let mut s = session(&db);
    roles(&db, &mut s, &["app"]).await;
    ok(&db, &mut s, "CREATE TABLE \"w s\" (id INT PRIMARY KEY, v INT)").await;
    ok(&db, &mut s, "INSERT INTO \"w s\" (id, v) VALUES (1, 1)").await;
    ok(&db, &mut s, "GRANT SELECT, UPDATE ON \"w s\" TO app").await;
    let (read, write) = ("SELECT v FROM \"w s\" WHERE id = 1", "UPDATE \"w s\" SET v = 2 WHERE id = 1");
    let both = "SELECT v FROM \"w s\" WHERE id = 1 UNION ALL SELECT v FROM \"w s\" WHERE id = 1";
    act_as(&mut s, Some("app"));
    for _ in 0..8 {
        assert_eq!(watched(&db, &mut s, read).await, Ok(1));
        assert_eq!(watched(&db, &mut s, write).await, Ok(0));
        assert_eq!(watched(&db, &mut s, both).await, Ok(2));
    }
    act_as(&mut s, None);
    ok(&db, &mut s, "ALTER TABLE \"w s\" ENABLE ROW LEVEL SECURITY").await;
    act_as(&mut s, Some("app"));
    assert_eq!(watched(&db, &mut s, read).await, Ok(0));
    assert_eq!(watched(&db, &mut s, both).await, Ok(0));
    act_as(&mut s, None);
    ok(&db, &mut s, "ALTER TABLE \"w s\" DISABLE ROW LEVEL SECURITY").await;
    ok(&db, &mut s, "REVOKE SELECT, UPDATE ON \"w s\" FROM app").await;
    act_as(&mut s, Some("app"));
    for sql in [read, write, both] {
        let e = watched(&db, &mut s, sql).await.unwrap_err();
        assert!(e.contains("42501"), "{sql}: {e}");
    }
}

/// Runs `sql` as a prepared statement without parameters runs.
pub(super) async fn watched(db: &Arc<Database>, s: &mut Session, sql: &str) -> Result<usize, String> {
    use tokio::io::AsyncReadExt;
    s.state.statement_failed = false;
    // (Its names as they are kept since it arrived.)
    let stored = db.stored_names_in(sql);
    let sql = stored.as_deref().unwrap_or(sql);
    let key = Watched::Text(sql.into());
    Box::pin(execute_watched(db, &mut s.state, &mut s.server, key, sql, Some(Vec::new()), &[], false)).await.unwrap();
    let mut rows = 0;
    loop {
        let kind = s.client.read_u8().await.unwrap();
        let len = s.client.read_i32().await.unwrap() as usize;
        let mut body = vec![0u8; len - 4];
        s.client.read_exact(&mut body).await.unwrap();
        match kind {
            b'D' => rows += 1,
            b'C' => return Ok(rows),
            b'E' => return Err(String::from_utf8_lossy(&body).to_string()),
            _ => {}
        }
    }
}

/// A statement that is refused changes nothing of the table it names.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_refused_read_of_xmin_leaves_the_table_as_it_is() {
    let db = db().await;
    let mut s = session(&db);
    roles(&db, &mut s, &["app", "other"]).await;
    ok(&db, &mut s, "CREATE TABLE t (id INT PRIMARY KEY)").await;
    ok(&db, &mut s, "INSERT INTO t (id) VALUES (1)").await;
    ok(&db, &mut s, "GRANT SELECT ON t TO app").await;
    let sql = "SELECT xmin FROM t";
    let unversioned = || crate::core::rql::row_version::unversioned(&db, sql);
    act_as(&mut s, Some("other"));
    let e = refused(&db, &mut s, sql).await;
    assert!(e.contains("42501"), "{e}");
    let unread = privilege_statements::unread_versions(&db, &s.state, sql).await;
    assert_eq!(unread, ["t"]);
    assert!(describe_versioned(&db, sql, &unread, None, privilege_statements::described_for(&db, &s.state, sql).await).await.unwrap().is_none());
    assert_eq!(unversioned(), ["t"]);
    act_as(&mut s, Some("app"));
    assert!(privilege_statements::unread_versions(&db, &s.state, sql).await.is_empty());
    assert_eq!(ok(&db, &mut s, sql).await, 1);
    assert!(unversioned().is_empty());
}

/// A read of one table's `xmin` is described as it runs, beside a table the
/// role reads by its columns alone.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_read_of_xmin_beside_column_grants_is_described() {
    let db = db().await;
    let mut s = session(&db);
    roles(&db, &mut s, &["app"]).await;
    for sql in [
        "CREATE TABLE customers (id INT PRIMARY KEY, name TEXT, note TEXT)",
        "INSERT INTO customers (id, name, note) VALUES (1, 'a', 'b')",
        "CREATE TABLE orders (id INT PRIMARY KEY, customer_id INT)",
        "INSERT INTO orders (id, customer_id) VALUES (1, 1)",
        "GRANT SELECT ON orders TO app",
        "GRANT SELECT (id, name) ON customers TO app",
    ] {
        ok(&db, &mut s, sql).await;
    }
    act_as(&mut s, Some("app"));
    let sql = "SELECT o.xmin, c.name FROM orders o JOIN customers c ON c.id = o.customer_id";
    let unread = privilege_statements::unread_versions(&db, &s.state, sql).await;
    assert_eq!(unread, ["customers"]);
    let (fields, rows) = describe_versioned(&db, sql, &unread, None, privilege_statements::described_for(&db, &s.state, sql).await).await.unwrap().expect("described");
    assert!(rows && fields.len() == 2, "{fields:?}");
    assert_eq!(crate::core::rql::row_version::unversioned(&db, sql), ["customers"]);
    assert_eq!(ok(&db, &mut s, sql).await, 1);
}

/// And once its column has another default, none, or another name, whatever
/// becomes of the column and the table afterwards.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_sequence_a_changed_serial_column_leaves_is_its_tables_owners() {
    use crate::core::rql::privileges;
    let db = db().await;
    let mut s = session(&db);
    roles(&db, &mut s, &["alice", "bob"]).await;
    ok(&db, &mut s, "GRANT CREATE ON SCHEMA public TO alice, bob").await;
    privileges::mark_current(&db, "rasterized").await.unwrap();
    let changes: [&[&str]; 6] = [
        &["ALTER TABLE {} ALTER COLUMN s DROP DEFAULT"],
        &["ALTER TABLE {} ALTER COLUMN s SET DEFAULT 0"],
        &["ALTER TABLE {} RENAME COLUMN s TO r"],
        &["ALTER TABLE {} ALTER COLUMN s DROP DEFAULT", "DROP TABLE {}"],
        &["ALTER TABLE {} RENAME COLUMN s TO r", "ALTER TABLE {} DROP COLUMN r"],
        &["ALTER TABLE {} RENAME COLUMN s TO r", "ALTER TABLE {} ALTER COLUMN r DROP DEFAULT"],
    ];
    for starts in ["none", "before", "after"] {
        for (n, change) in changes.iter().enumerate() {
            let table = format!("{starts}_{n}");
            act_as(&mut s, Some("alice"));
            ok(&db, &mut s, &format!("CREATE TABLE {table} (id INT)")).await;
            ok(&db, &mut s, &format!("ALTER TABLE {table} ADD COLUMN s SERIAL")).await;
            if starts == "before" {
                privileges::assign_owners(&db, "rasterized").await.unwrap();
            }
            for sql in *change {
                ok(&db, &mut s, &sql.replace("{}", &table)).await;
                if starts == "after" {
                    privileges::assign_owners(&db, "rasterized").await.unwrap();
                }
            }
            let (alter, drop) = (format!("ALTER SEQUENCE {table}_s_seq RESTART WITH 50"), format!("DROP SEQUENCE {table}_s_seq"));
            // It went with its column, as in PostgreSQL.
            if n == 3 || n == 4 {
                for role in ["bob", "alice"] {
                    act_as(&mut s, Some(role));
                    for sql in [&alter, &drop] {
                        let e = refused(&db, &mut s, sql).await;
                        assert!(e.contains("42P01"), "{role}: {sql}: {e}");
                    }
                }
                continue;
            }
            act_as(&mut s, Some("bob"));
            for sql in [&alter, &drop] {
                let e = refused(&db, &mut s, sql).await;
                assert!(e.contains("42501"), "{sql}: {e}");
            }
            act_as(&mut s, Some("alice"));
            ok(&db, &mut s, &alter).await;
            // (One that a column's default reads is not dropped.)
            if n != 2 {
                ok(&db, &mut s, &drop).await;
            }
        }
    }
}

/// A relation is asked for wherever it stands in a statement, beside a label
/// or a name that is a word of the language.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_relation_is_asked_for_beside_labels_that_are_words_of_the_language() {
    let db = db().await;
    let mut s = session(&db);
    roles(&db, &mut s, &["reader"]).await;
    for sql in [
        "CREATE TABLE mine (id INT PRIMARY KEY, v TEXT)",
        "INSERT INTO mine (id, v) VALUES (1, 'a')",
        "CREATE TABLE theirs (id INT PRIMARY KEY, v TEXT)",
        "INSERT INTO theirs (id, v) VALUES (1, 'b')",
        "GRANT SELECT ON mine TO reader",
    ] {
        ok(&db, &mut s, sql).await;
    }
    act_as(&mut s, Some("reader"));
    for sql in [
        "SELECT 1 AS from, v FROM {}",
        "SELECT 1 AS using, v FROM {}",
        "SELECT 1 AS \"from\", v FROM {}",
        "SELECT extract(year FROM now()) AS y, v FROM {}",
        "SELECT substring(v FROM 1 FOR 1) AS from, v FROM {}",
        "SELECT v IS DISTINCT FROM 'x' AS using, v FROM {}",
        "SELECT v FROM mine UNION ALL SELECT v FROM {}",
    ] {
        assert!(ok(&db, &mut s, &sql.replace("{}", "mine")).await > 0, "{sql}");
        let e = refused(&db, &mut s, &sql.replace("{}", "theirs")).await;
        assert!(e.contains("42501"), "{sql}: {e}");
    }
    for word in ["where", "set", "for", "values", "order", "union", "limit"] {
        refused(&db, &mut s, &format!("SELECT * FROM mine AS {word}, theirs")).await;
    }
    for from in ["mine AS join JOIN {}", "mine AS JOIN {}", "(SELECT 1 AS a) AS JOIN {}", "generate_series(1, 1) AS JOIN {}"] {
        let sql = format!("SELECT s.v FROM {} s ON true", from.replace("{}", "theirs"));
        refused(&db, &mut s, &sql).await;
    }
    // A policy holds the same statements.
    act_as(&mut s, None);
    ok(&db, &mut s, "ALTER TABLE mine ENABLE ROW LEVEL SECURITY").await;
    act_as(&mut s, Some("reader"));
    for sql in ["SELECT 1 AS from, v FROM mine", "SELECT 1 AS using, v FROM mine"] {
        assert_eq!(ok(&db, &mut s, sql).await, 0, "{sql}");
    }
}

/// Every item of a relation list is asked for, one after a window list that
/// is left in the statement too.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_relation_is_asked_for_beside_named_windows() {
    let db = db().await;
    let mut s = session(&db);
    roles(&db, &mut s, &["reader"]).await;
    for sql in [
        "CREATE TABLE theirs (id INT PRIMARY KEY, v TEXT)",
        "INSERT INTO theirs (id, v) VALUES (1, 'b')",
        "CREATE TABLE mine (id INT PRIMARY KEY, v TEXT)",
        "INSERT INTO mine (id, v) VALUES (1, 'a')",
        "GRANT SELECT ON mine TO reader",
    ] {
        ok(&db, &mut s, sql).await;
    }
    act_as(&mut s, Some("reader"));
    for sql in [
        "SELECT v, (SELECT count(*) OVER () FROM mine) FROM mine WINDOW w$ AS (ORDER BY 1), theirs AS (ORDER BY 1)",
        "SELECT v FROM (SELECT count(*) OVER () AS n FROM mine) q WINDOW w$ AS (n), theirs AS (n)",
    ] {
        let e = refused(&db, &mut s, sql).await;
        assert!(e.contains("42501"), "{sql}: {e}");
    }
    let windows = "SELECT rank() OVER w, rank() OVER theirs FROM mine WINDOW w AS (ORDER BY id), theirs AS (ORDER BY v)";
    assert_eq!(ok(&db, &mut s, windows).await, 1);
}

/// A relation goes by a name; what is no name, and a call of a table, are
/// PostgreSQL's errors for every role.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_relation_is_read_by_a_name_and_not_as_a_function() {
    let db = db().await;
    let mut s = session(&db);
    roles(&db, &mut s, &["reader"]).await;
    for sql in [
        "CREATE TABLE theirs (id INT PRIMARY KEY, v TEXT)",
        "INSERT INTO theirs (id, v) VALUES (1, 'b')",
        "CREATE TABLE mine (id INT PRIMARY KEY, v TEXT)",
        "INSERT INTO mine (id, v) VALUES (1, 'a')",
        "GRANT SELECT ON mine TO reader",
        "CREATE TABLE unnest (id INT PRIMARY KEY)",
        "CREATE TABLE version (id INT PRIMARY KEY)",
        "CREATE TABLE both (id INT PRIMARY KEY)",
        "CREATE FUNCTION both(n INT) RETURNS INT LANGUAGE sql AS 'SELECT n + 1'",
        "CREATE TABLE bothers (id INT PRIMARY KEY)",
        "INSERT INTO bothers (id) VALUES (1)",
        "GRANT SELECT ON bothers TO reader",
    ] {
        ok(&db, &mut s, sql).await;
    }
    for role in [None, Some("reader")] {
        act_as(&mut s, role);
        // (A function's name in the table's makes the table none.)
        for sql in ["SELECT * FROM bothers()", "EXPLAIN SELECT * FROM bothers()", "SELECT count(*) FROM bothers() x"] {
            let e = refused(&db, &mut s, sql).await;
            assert!(e.contains("42883"), "{sql}: {e}");
        }
    }
    for role in [None, Some("reader")] {
        act_as(&mut s, role);
        for table in ["mine", "theirs"] {
            for from in [".{}", "a..{}", "'a'.{}", "a . {}"] {
                let sql = format!("SELECT * FROM {}", from.replace("{}", table));
                let e = refused(&db, &mut s, &sql).await;
                assert!(e.contains("42601"), "{sql}: {e}");
            }
            for sql in [
                "SELECT * FROM {}()",
                "SELECT * FROM {} ()",
                "SELECT * FROM public.{}()",
                "SELECT * FROM mine JOIN {}() x ON true",
                "SELECT * FROM mine WHERE id IN (SELECT id FROM {}())",
                "TABLE {}()",
            ] {
                let sql = sql.replace("{}", table);
                let e = refused(&db, &mut s, &sql).await;
                assert!(e.contains("42883"), "{sql}: {e}");
            }
        }
        for sql in [
            "SELECT * FROM mine",
            "SELECT * FROM public.mine",
            "SELECT * FROM unnest(ARRAY[1, 2]) AS x",
            "SELECT * FROM version()",
            "SELECT * FROM both(1)",
            "SELECT * FROM generate_series(1, 2) AS g",
        ] {
            assert!(ok(&db, &mut s, sql).await > 0, "{sql}");
        }
    }
}

/// A table that has the name of one of the engine's functions is no more
/// called than another is: in a function's body, by a quoted name, or with
/// arguments the function does not take.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_table_with_a_functions_name_is_not_called() {
    let db = db().await;
    let mut s = session(&db);
    roles(&db, &mut s, &["reader"]).await;
    ok(&db, &mut s, "GRANT CREATE ON SCHEMA public TO reader").await;
    for table in ["version", "unnest", "json_each", "json_table", "ts_stat", "generate_subscripts"] {
        ok(&db, &mut s, &format!("CREATE TABLE {table} (id INT PRIMARY KEY, v TEXT)")).await;
    }
    ok(&db, &mut s, "INSERT INTO version (id, v) VALUES (1, 'b')").await;
    act_as(&mut s, Some("reader"));
    let body = "(SELECT v FROM version())";
    for (name, rest) in [
        ("sql_body", format!("LANGUAGE sql AS $$ {body} $$")),
        ("sql_owned", format!("LANGUAGE sql SECURITY DEFINER AS $$ {body} $$")),
        ("pl_owned", format!("LANGUAGE plpgsql SECURITY DEFINER AS $$ BEGIN RETURN {body}; END $$")),
    ] {
        ok(&db, &mut s, &format!("CREATE FUNCTION {name}() RETURNS text {rest}")).await;
        let e = refused(&db, &mut s, &format!("SELECT {name}()")).await;
        // (The function is what is called, and it has no column of the table.)
        assert!(e.contains("42883") || e.contains("42703"), "{name}: {e}");
    }
    let e = refused(&db, &mut s, "SELECT v FROM \"version\"()").await;
    assert!(e.contains("42883") || e.contains("42703"), "{e}");
    for from in [
        "public.version()",
        "\"unnest\"()",
        "\"json_each\"('{}')",
        "json_table()",
        "json_table(1)",
        "ts_stat()",
        "generate_subscripts(1)",
    ] {
        let e = refused(&db, &mut s, &format!("SELECT v FROM {from}")).await;
        assert!(e.contains("42883"), "{from}: {e}");
    }
    for (from, rows) in [
        ("version()", 1),
        ("unnest(ARRAY[1, 2]) AS x", 2),
        ("json_each('{\"a\": 1}'::json)", 1),
        ("generate_subscripts(ARRAY[4, 5], 1) AS g", 2),
    ] {
        assert_eq!(ok(&db, &mut s, &format!("SELECT * FROM {from}")).await, rows, "{from}");
    }
    // The function is the one a declaration's query calls as well.
    let made = send(&db, &mut s, "CREATE TABLE made (id INT PRIMARY KEY, a TEXT DEFAULT (SELECT version FROM version()))").await;
    assert!(!made.as_ref().is_err_and(|e| e.contains("42883")), "{made:?}");
}

/// What the functions of a declaration read is read with the rights of the
/// role whose statement runs them.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_declaration_reads_with_the_rights_of_its_role() {
    let db = db().await;
    let mut s = session(&db);
    roles(&db, &mut s, &["maker", "owner_role"]).await;
    for sql in [
        "GRANT CREATE ON SCHEMA public TO maker, owner_role",
        "CREATE TABLE open_t (id INT PRIMARY KEY, v TEXT)",
        "INSERT INTO open_t (id, v) VALUES (1, 'o')",
        "CREATE TABLE closed_t (id INT PRIMARY KEY, v TEXT)",
        "INSERT INTO closed_t (id, v) VALUES (1, 'c')",
        "GRANT SELECT ON open_t TO maker",
        "GRANT SELECT ON closed_t TO owner_role",
        "CREATE FUNCTION open_f() RETURNS text LANGUAGE sql AS 'SELECT v FROM open_t WHERE id = 1'",
        "CREATE FUNCTION closed_f() RETURNS text LANGUAGE sql AS 'SELECT v FROM closed_t WHERE id = 1'",
    ] {
        ok(&db, &mut s, sql).await;
    }
    act_as(&mut s, Some("owner_role"));
    ok(&db, &mut s, "CREATE FUNCTION lent_f() RETURNS text LANGUAGE sql SECURITY DEFINER AS 'SELECT v FROM closed_t WHERE id = 1'").await;
    act_as(&mut s, Some("maker"));
    ok(&db, &mut s, "CREATE TABLE base (id INT PRIMARY KEY, a TEXT)").await;
    ok(&db, &mut s, "INSERT INTO base (id, a) VALUES (1, 'x')").await;
    for (n, sql) in [
        "CREATE TABLE n{} AS SELECT {f}() AS a",
        "CREATE TEMP TABLE n{} AS SELECT {f}() AS a",
        "CREATE MATERIALIZED VIEW n{} AS SELECT {f}() AS a",
        "ALTER TABLE base ADD COLUMN n{} TEXT DEFAULT {f}()",
    ]
    .into_iter()
    .enumerate()
    {
        let sql = sql.replace("{}", &n.to_string());
        let e = refused(&db, &mut s, &sql.replace("{f}", "closed_f")).await;
        assert!(e.contains("permission denied"), "{sql}: {e}");
        ok(&db, &mut s, &sql.replace("{f}", "open_f")).await;
    }
    let e = refused(&db, &mut s, "ALTER TABLE base ALTER COLUMN a TYPE TEXT USING closed_f()").await;
    assert!(e.contains("permission denied"), "{e}");
    // What a default's function reads is asked for where it is declared, and
    // again as a row is written, of who writes it.
    for (table, function, held) in [("d0", "open_f", Some("o")), ("d1", "closed_f", None), ("d2", "lent_f", Some("c"))] {
        let create = format!("CREATE TABLE {table} (id INT PRIMARY KEY, a TEXT DEFAULT {function}())");
        let insert = format!("INSERT INTO {table} (id) VALUES (1)");
        match held {
            Some(held) => {
                ok(&db, &mut s, &create).await;
                ok(&db, &mut s, &insert).await;
                assert_eq!(first_cell(&db, &mut s, &format!("SELECT a FROM {table}")).await.as_deref(), Some(held));
            }
            None => {
                let e = refused(&db, &mut s, &create).await;
                assert!(e.contains("permission denied"), "{e}");
                act_as(&mut s, None);
                ok(&db, &mut s, "GRANT SELECT ON closed_t TO maker").await;
                act_as(&mut s, Some("maker"));
                ok(&db, &mut s, &create).await;
                act_as(&mut s, None);
                ok(&db, &mut s, "REVOKE SELECT ON closed_t FROM maker").await;
                act_as(&mut s, Some("maker"));
                let e = refused(&db, &mut s, &insert).await;
                assert!(e.contains("permission denied"), "{e}");
            }
        }
    }
    // Lent by its owner to a temporary table's column, and to one that is
    // changed; not to what the role itself has called beside it.
    for (table, sql) in [
        ("lent_temp", "CREATE TEMP TABLE lent_temp (id INT PRIMARY KEY, a TEXT DEFAULT lent_f())"),
        ("base", "ALTER TABLE base ALTER COLUMN a SET DEFAULT lent_f()"),
    ] {
        ok(&db, &mut s, sql).await;
        ok(&db, &mut s, &format!("INSERT INTO {table} (id) VALUES (7)")).await;
        assert_eq!(first_cell(&db, &mut s, &format!("SELECT a FROM {table} WHERE id = 7")).await.as_deref(), Some("c"), "{sql}");
    }
    for sql in [
        "CREATE TABLE no1 (id INT PRIMARY KEY, a TEXT DEFAULT lent_f(), c TEXT DEFAULT closed_f())",
        "CREATE TEMP TABLE no2 (id INT PRIMARY KEY, a TEXT DEFAULT lent_f(), c TEXT DEFAULT closed_f())",
        "CREATE TABLE no3 (LIKE base INCLUDING DEFAULTS, c TEXT DEFAULT closed_f())",
    ] {
        let e = refused(&db, &mut s, sql).await;
        assert!(e.contains("42501"), "{sql}: {e}");
    }
    // A superuser's own declarations are as they were.
    act_as(&mut s, None);
    ok(&db, &mut s, "CREATE TABLE sup (id INT PRIMARY KEY, a TEXT DEFAULT closed_f())").await;
    ok(&db, &mut s, "INSERT INTO sup (id) VALUES (1)").await;
}

/// So is a query whose branches have parentheses of their own, and what a
/// function reads of a table with a space in its name.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_declaration_reads_every_branch_and_every_name_of_its_queries() {
    let db = db().await;
    let mut s = session(&db);
    roles(&db, &mut s, &["maker"]).await;
    for sql in [
        "GRANT CREATE ON SCHEMA public TO maker",
        "CREATE TABLE open_t (id INT PRIMARY KEY, v TEXT)",
        "CREATE TABLE closed_t (id INT PRIMARY KEY, v TEXT)",
        "CREATE TABLE \"open s\" (id INT PRIMARY KEY, v TEXT)",
        "CREATE TABLE \"closed s\" (id INT PRIMARY KEY, v TEXT)",
        "INSERT INTO open_t (id, v) VALUES (1, 'o')",
        "INSERT INTO \"open s\" (id, v) VALUES (1, 's')",
        "GRANT SELECT ON open_t, \"open s\" TO maker",
    ] {
        ok(&db, &mut s, sql).await;
    }
    act_as(&mut s, Some("maker"));
    ok(&db, &mut s, "CREATE TABLE base (id INT PRIMARY KEY)").await;
    for (name, table) in [("open", "open_t"), ("closed", "closed_t")] {
        for (kind, body) in [
            ("s", format!("SELECT v FROM \"{name} s\" WHERE id = 1")),
            ("b", format!("(SELECT v FROM {table} WHERE id = 1) UNION SELECT v FROM {table} WHERE id = 1")),
        ] {
            ok(&db, &mut s, &format!("CREATE FUNCTION {name}_{kind}() RETURNS text LANGUAGE sql AS '{body}'")).await;
        }
    }
    let branches = "((SELECT v FROM open_t WHERE id = 1) UNION SELECT v FROM {t} WHERE id = 1)";
    // (A `DEFAULT` holds no query of its own, as in PostgreSQL: what one reads
    // is asked for all the same.)
    for value in [branches, "(SELECT v FROM \"{n} s\" WHERE id = 1)"] {
        for head in ["CREATE TABLE q (id INT PRIMARY KEY, a TEXT", "ALTER TABLE base ADD COLUMN q TEXT"] {
            let end = if head.starts_with("CREATE") { ")" } else { "" };
            let sql = format!("{head} DEFAULT {value}{end}");
            for (t, n, code) in [("closed_t", "closed", Some("42501")), ("open_t", "open", None)] {
                let sql = sql.replace("{t}", t).replace("{n}", n);
                let e = refused(&db, &mut s, &sql).await;
                assert!(e.contains("42501") || e.contains("0A000"), "{sql}: {e}");
                let refusal = Box::pin(privilege_statements::ddl_reads_refusal(&db, &s.state, false, &sql)).await;
                assert_eq!(refusal.map(|(code, _)| code), code, "{sql}");
            }
        }
    }
    for (n, value) in ["{n}_s()", "{n}_b()"].into_iter().enumerate() {
        for head in ["CREATE TABLE n{} (id INT PRIMARY KEY, a TEXT", "ALTER TABLE base ADD COLUMN n{} TEXT"] {
            let end = if head.starts_with("CREATE") { ")" } else { "" };
            let sql = format!("{head} DEFAULT {value}{end}").replace("{}", &n.to_string());
            let e = refused(&db, &mut s, &sql.replace("{t}", "closed_t").replace("{n}", "closed")).await;
            assert!(e.contains("permission denied"), "{sql}: {e}");
            ok(&db, &mut s, &sql.replace("{t}", "open_t").replace("{n}", "open")).await;
        }
    }
    ok(&db, &mut s, "INSERT INTO n0 (id) VALUES (1)").await;
    assert_eq!(first_cell(&db, &mut s, "SELECT a FROM n0").await.as_deref(), Some("s"));
}

/// The queries any other DDL holds are not run beyond the rights of its role,
/// and one that is refused changes nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_query_in_any_ddl_is_read_with_the_rights_of_its_role() {
    let db = db().await;
    let mut s = session(&db);
    roles(&db, &mut s, &["maker"]).await;
    for sql in [
        "GRANT CREATE ON SCHEMA public TO maker",
        "CREATE TABLE closed_t (id INT PRIMARY KEY, v TEXT)",
        "INSERT INTO closed_t (id, v) VALUES (1, 'kept')",
    ] {
        ok(&db, &mut s, sql).await;
    }
    act_as(&mut s, Some("maker"));
    ok(&db, &mut s, "CREATE TABLE base (id INT PRIMARY KEY)").await;
    ok(&db, &mut s, "INSERT INTO base (id) VALUES (1)").await;
    for head in ["CREATE thing", "CREATE VAULT v1", "DROP TABLE base", "TRUNCATE base", "CREATE DOMAIN d AS"] {
        let sql = format!("{head} (SELECT v::int FROM closed_t WHERE id = 1)");
        // (Some are no statement at all, and are refused as that.)
        let e = refused(&db, &mut s, &sql).await;
        assert!(["42501", "42601", "0A000"].iter().any(|code| e.contains(code)) && !e.contains("kept"), "{sql}: {e}");
        let refusal = Box::pin(privilege_statements::ddl_reads_refusal(&db, &s.state, false, &sql)).await;
        assert_eq!(refusal.map(|(code, _)| code), Some("42501"), "{sql}");
    }
    assert_eq!(ok(&db, &mut s, "SELECT id FROM base").await, 1);
    ok(&db, &mut s, "TRUNCATE base").await;
    ok(&db, &mut s, "DROP TABLE base").await;
    // A type is no query, whoever writes it.
    act_as(&mut s, None);
    let e = refused(&db, &mut s, "CREATE DOMAIN d AS (SELECT v::int FROM closed_t WHERE id = 1)").await;
    assert!(e.contains("42601"), "{e}");
}

/// A type or a domain is its owner's to change, whoever's tables have a
/// column of it: PostgreSQL asks for no right to those.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_type_is_changed_in_the_tables_of_others() {
    let db = db().await;
    let mut s = session(&db);
    roles(&db, &mut s, &["maker", "user_role"]).await;
    ok(&db, &mut s, "GRANT CREATE ON SCHEMA public TO maker, user_role").await;
    act_as(&mut s, Some("maker"));
    ok(&db, &mut s, "CREATE TYPE mood AS ENUM ('sad', 'ok')").await;
    ok(&db, &mut s, "CREATE DOMAIN small AS int").await;
    act_as(&mut s, Some("user_role"));
    ok(&db, &mut s, "CREATE TABLE theirs (id INT PRIMARY KEY, m mood, n small)").await;
    ok(&db, &mut s, "INSERT INTO theirs (id, m, n) VALUES (1, 'sad', 5)").await;
    // No trigger of the table fires for it.
    act_as(&mut s, None);
    for sql in [
        "CREATE TABLE fired (n INT)",
        "CREATE FUNCTION fires() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN INSERT INTO fired (n) VALUES (1); RETURN NEW; END $$",
        "CREATE TRIGGER fires_t BEFORE UPDATE ON theirs FOR EACH ROW EXECUTE FUNCTION fires()",
    ] {
        ok(&db, &mut s, sql).await;
    }
    act_as(&mut s, Some("maker"));
    ok(&db, &mut s, "ALTER TYPE mood RENAME VALUE 'sad' TO 'low'").await;
    act_as(&mut s, None);
    assert_eq!(ok(&db, &mut s, "SELECT n FROM fired").await, 0);
    act_as(&mut s, Some("maker"));
    let e = refused(&db, &mut s, "ALTER DOMAIN small ADD CONSTRAINT at_least CHECK (VALUE > 9)").await;
    assert!(e.contains("23514"), "{e}");
    ok(&db, &mut s, "ALTER DOMAIN small ADD CONSTRAINT at_most CHECK (VALUE < 9)").await;
    ok(&db, &mut s, "ALTER DOMAIN small SET NOT NULL").await;
    refused(&db, &mut s, "SELECT m FROM theirs").await;
    // What a function in the check reads is not lent by that: a row that
    // fails, or none, would tell of it.
    ok(&db, &mut s, "CREATE FUNCTION peek(v int) RETURNS boolean LANGUAGE sql AS 'SELECT EXISTS (SELECT 1 FROM theirs WHERE id = 1)'").await;
    for negated in ["", "NOT "] {
        let e = refused(&db, &mut s, &format!("ALTER DOMAIN small ADD CONSTRAINT told CHECK ({negated}peek(VALUE))")).await;
        assert!(e.contains("42501"), "{e}");
    }
    act_as(&mut s, Some("user_role"));
    assert_eq!(first_cell(&db, &mut s, "SELECT m FROM theirs WHERE id = 1").await.as_deref(), Some("low"));
    refused(&db, &mut s, "INSERT INTO theirs (id, m, n) VALUES (2, 'ok', 10)").await;
}

/// Those of a partitioned table's DDL too, which is run as statements of the
/// engine's own; what the role may read is taken as it was.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_query_in_the_ddl_of_a_partitioned_table_is_read_with_the_rights_of_its_role() {
    let db = db().await;
    let mut s = session(&db);
    roles(&db, &mut s, &["maker"]).await;
    for sql in [
        "GRANT CREATE ON SCHEMA public TO maker",
        "CREATE TABLE closed_t (id INT PRIMARY KEY, v INT)",
        "INSERT INTO closed_t (id, v) VALUES (1, 739)",
    ] {
        ok(&db, &mut s, sql).await;
    }
    act_as(&mut s, Some("maker"));
    ok(&db, &mut s, "CREATE TABLE p (a INT, b INT) PARTITION BY RANGE (a)").await;
    ok(&db, &mut s, "CREATE TABLE p1 PARTITION OF p FOR VALUES FROM (0) TO (10)").await;
    ok(&db, &mut s, "INSERT INTO p (a, b) VALUES (1, 1)").await;
    let query = "(SELECT v FROM closed_t WHERE id = 1)";
    for sql in [
        format!("CREATE TABLE q (a INT, n NUMERIC({query})) PARTITION BY RANGE (a)"),
        format!("CREATE TABLE q (a INT, n NUMERIC({query})) PARTITION BY HASH (a)"),
        format!("CREATE TABLE p2 PARTITION OF p FOR VALUES FROM (10) TO ({query})"),
        format!("ALTER TABLE p ADD COLUMN n NUMERIC({query})"),
        format!("ALTER TABLE p ALTER COLUMN b TYPE NUMERIC({query})"),
        format!("/* of p */ ALTER TABLE p ADD COLUMN n NUMERIC({query})"),
    ] {
        let e = refused(&db, &mut s, &sql).await;
        assert!(e.contains("permission denied") && !e.contains("739"), "{sql}: {e}");
        let e = refused(&db, &mut s, &format!("DO $$ BEGIN {sql}; END $$")).await;
        assert!(e.contains("permission denied") && !e.contains("739"), "in a body: {sql}: {e}");
    }
    assert!(!db.has_table("q") && !db.has_table("p2"));
    refused(&db, &mut s, "SELECT n FROM p").await;
    // A policy's query is asked for when it is run.
    ok(&db, &mut s, "CREATE TABLE own_t (id INT PRIMARY KEY)").await;
    ok(&db, &mut s, "CREATE POLICY kept ON own_t USING (id IN (SELECT id FROM closed_t))").await;
    // Its own DDL goes on.
    ok(&db, &mut s, "ALTER TABLE p ADD COLUMN n NUMERIC(10, 2)").await;
    ok(&db, &mut s, "CREATE INDEX p_b ON p (b)").await;
    ok(&db, &mut s, "TRUNCATE p").await;
    ok(&db, &mut s, "DROP TABLE p").await;
}

/// A COPY needs INSERT on the columns it fills, whether or not a row comes.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_copy_of_no_rows_needs_insert() {
    use super::transition_table_tests::load;
    let db = db().await;
    let mut s = session(&db);
    roles(&db, &mut s, &["app"]).await;
    ok(&db, &mut s, "CREATE TABLE t (id INT PRIMARY KEY, v TEXT)").await;
    ok(&db, &mut s, "GRANT SELECT ON t TO app").await;
    act_as(&mut s, Some("app"));
    for sql in ["COPY t FROM STDIN", "COPY t (id) FROM STDIN (FORMAT csv)"] {
        // Refused before it asks for rows: none are sent.
        let e = refused(&db, &mut s, sql).await;
        assert!(e.contains("42501") && e.contains("permission denied for table t"), "{sql}: {e}");
    }
    act_as(&mut s, None);
    ok(&db, &mut s, "GRANT INSERT (id) ON t TO app").await;
    act_as(&mut s, Some("app"));
    assert!(refused(&db, &mut s, "COPY t FROM STDIN").await.contains("42501"));
    load(&db, &mut s, "COPY t (id) FROM STDIN", "").await.unwrap();
    load(&db, &mut s, "COPY t (id) FROM STDIN", "1\n").await.unwrap();
    assert_eq!(ok(&db, &mut s, "SELECT id FROM t").await, 1);
}

/// The sequence `ADD COLUMN … SERIAL` makes is its table's, before the next
/// start and after.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_sequence_of_an_added_serial_column_is_its_tables() {
    use crate::core::rql::privileges;
    let db = db().await;
    let mut s = session(&db);
    roles(&db, &mut s, &["alice", "bob"]).await;
    ok(&db, &mut s, "GRANT CREATE ON SCHEMA public TO alice").await;
    act_as(&mut s, Some("alice"));
    ok(&db, &mut s, "CREATE TABLE t (id INT)").await;
    ok(&db, &mut s, "ALTER TABLE t ADD COLUMN s SERIAL").await;
    privileges::mark_current(&db, "rasterized").await.unwrap();
    for restarted in [false, true] {
        if restarted {
            privileges::assign_owners(&db, "rasterized").await.unwrap();
            let rows = privileges::load(&db, None).await.unwrap();
            assert_ne!(privileges::owner_of(&rows, "t_s_seq"), Some("rasterized"));
        }
        act_as(&mut s, Some("bob"));
        for sql in ["SELECT last_value FROM t_s_seq", "ALTER SEQUENCE t_s_seq RESTART WITH 100"] {
            let e = refused(&db, &mut s, sql).await;
            assert!(e.contains("42501"), "{sql}: {e}");
        }
        act_as(&mut s, Some("alice"));
        ok(&db, &mut s, "SELECT last_value FROM t_s_seq").await;
        ok(&db, &mut s, "ALTER SEQUENCE t_s_seq RESTART WITH 100").await;
    }
}

/// A table given to another role is not written again: in a block (a `DO`'s
/// and a partitioned table's own among them) all its rows were copied, 6 GB
/// for one statement. The block still takes the change back, and what else it
/// did to the table.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_new_owner_copies_no_rows() {
    use crate::core::database::block_ddl::targets;
    let db = db().await;
    let mut s = session(&db);
    roles(&db, &mut s, &["alice", "bob"]).await;
    ok(&db, &mut s, "CREATE TABLE t (id INT PRIMARY KEY, v INT)").await;
    ok(&db, &mut s, "INSERT INTO t VALUES (1, 1)").await;
    ok(&db, &mut s, "CREATE TABLE p (id INT PRIMARY KEY, v INT) PARTITION BY RANGE (id)").await;
    ok(&db, &mut s, "CREATE TABLE p1 PARTITION OF p FOR VALUES FROM (0) TO (100)").await;
    ok(&db, &mut s, "INSERT INTO p VALUES (1, 1), (2, 2)").await;
    for (sql, held) in [
        ("ALTER TABLE t OWNER TO alice", "[(\"t\", Schema)]"),
        ("ALTER TABLE IF EXISTS ONLY t OWNER TO \"A b\";", "[(\"t\", Schema)]"),
        ("ALTER TABLE t OWNER TO CURRENT_USER ;", "[(\"t\", Schema)]"),
        ("ALTER TABLE t OWNER TO alice, ADD COLUMN w INT DEFAULT 1", "[(\"t\", Whole)]"),
        ("ALTER TABLE t OWNER TO alice , ADD COLUMN w INT DEFAULT 1", "[(\"t\", Whole)]"),
        ("ALTER TABLE t ADD COLUMN owner INT DEFAULT 1", "[(\"t\", Whole)]"),
        ("ALTER TABLE t ADD COLUMN w TEXT DEFAULT ' OWNER TO x'", "[(\"t\", Whole)]"),
    ] {
        assert_eq!(format!("{:?}", targets(&db, sql).unwrap().0), held, "{sql}");
    }

    let owner = "SELECT string_agg(tablename || ':' || tableowner, ' ' ORDER BY tablename) FROM pg_tables WHERE tablename IN ('t', 'p')";
    ok(&db, &mut s, "ALTER TABLE p OWNER TO alice").await;
    ok(&db, &mut s, "DO $$ BEGIN EXECUTE 'ALTER TABLE t OWNER TO alice'; END $$").await;
    assert_eq!(first_cell(&db, &mut s, owner).await.as_deref(), Some("p:alice t:alice"));
    for end in ["ROLLBACK", "COMMIT"] {
        ok(&db, &mut s, "BEGIN").await;
        ok(&db, &mut s, "INSERT INTO t VALUES (2, 2)").await;
        ok(&db, &mut s, "ALTER TABLE t OWNER TO bob").await;
        ok(&db, &mut s, "ALTER TABLE p OWNER TO bob").await;
        ok(&db, &mut s, "INSERT INTO t VALUES (3, 3)").await;
        ok(&db, &mut s, "INSERT INTO p VALUES (3, 3)").await;
        ok(&db, &mut s, "ALTER TABLE t ADD COLUMN w INT DEFAULT 7").await;
        ok(&db, &mut s, end).await;
        let (owned, rows, last) = if end == "COMMIT" { ("p:bob t:bob", "3", "3") } else { ("p:alice t:alice", "1", "2") };
        assert_eq!(first_cell(&db, &mut s, owner).await.as_deref(), Some(owned), "{end}");
        assert_eq!(first_cell(&db, &mut s, "SELECT count(*) FROM t").await.as_deref(), Some(rows), "{end}");
        assert_eq!(first_cell(&db, &mut s, "SELECT max(v) FROM p").await.as_deref(), Some(last), "{end}");
    }
    assert_eq!(first_cell(&db, &mut s, "SELECT sum(w) FROM t").await.as_deref(), Some("21"));
}

/// A default follows its sequence's new name, and the sequence its table's
/// owner: a column went on reading the old name, which counted from 1 again.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_default_follows_its_renamed_sequence() {
    let db = db().await;
    let mut s = session(&db);
    roles(&db, &mut s, &["alice", "bob"]).await;
    ok(&db, &mut s, "GRANT CREATE ON SCHEMA public TO alice, bob").await;
    act_as(&mut s, Some("alice"));
    ok(&db, &mut s, "CREATE SEQUENCE q").await;
    ok(&db, &mut s, "CREATE TABLE t (id INT PRIMARY KEY DEFAULT nextval('q'), v INT)").await;
    ok(&db, &mut s, "CREATE TABLE u (id INT PRIMARY KEY, w INT DEFAULT 100 + nextval('q'))").await;
    ok(&db, &mut s, "INSERT INTO t (v) VALUES (0)").await;
    ok(&db, &mut s, "ALTER SEQUENCE q RENAME TO r").await;
    ok(&db, &mut s, "INSERT INTO t (v) VALUES (0)").await;
    ok(&db, &mut s, "INSERT INTO u (id) VALUES (1)").await;
    assert_eq!(first_cell(&db, &mut s, "SELECT max(id) FROM t").await.as_deref(), Some("2"));
    assert_eq!(first_cell(&db, &mut s, "SELECT w FROM u").await.as_deref(), Some("103"));
    // The old name is free, and nothing of the table's.
    ok(&db, &mut s, "CREATE SEQUENCE q START 500").await;
    ok(&db, &mut s, "INSERT INTO t (v) VALUES (0)").await;
    assert_eq!(first_cell(&db, &mut s, "SELECT max(id) FROM t").await.as_deref(), Some("4"));
    ok(&db, &mut s, "DROP SEQUENCE q").await;

    // Rolled back with its block, defaults and all.
    ok(&db, &mut s, "BEGIN").await;
    ok(&db, &mut s, "ALTER SEQUENCE r RENAME TO \"Mixed\"").await;
    ok(&db, &mut s, "INSERT INTO t (v) VALUES (0)").await;
    assert_eq!(first_cell(&db, &mut s, "SELECT max(id) FROM t").await.as_deref(), Some("5"));
    ok(&db, &mut s, "ROLLBACK").await;
    ok(&db, &mut s, "INSERT INTO t (v) VALUES (0)").await;
    assert_eq!(first_cell(&db, &mut s, "SELECT max(id) FROM t").await.as_deref(), Some("6"));

    // Its table's rows are not copied for that.
    let (held, _) = crate::core::database::block_ddl::targets(&db, "ALTER TABLE t ALTER COLUMN id SET DEFAULT 1").unwrap();
    assert_eq!(format!("{held:?}"), "[(\"t\", Schema)]");

    // The one of an added SERIAL column is the table's owner's still.
    ok(&db, &mut s, "CREATE TABLE a (id INT)").await;
    ok(&db, &mut s, "ALTER TABLE a ADD COLUMN s SERIAL").await;
    ok(&db, &mut s, "INSERT INTO a (id) VALUES (1)").await;
    ok(&db, &mut s, "ALTER SEQUENCE a_s_seq RENAME TO numbers").await;
    ok(&db, &mut s, "INSERT INTO a (id) VALUES (2)").await;
    assert_eq!(first_cell(&db, &mut s, "SELECT s FROM a WHERE id = 2").await.as_deref(), Some("2"));
    ok(&db, &mut s, "ALTER SEQUENCE numbers RESTART WITH 50").await;
    act_as(&mut s, Some("bob"));
    assert!(refused(&db, &mut s, "ALTER SEQUENCE numbers RESTART WITH 1").await.contains("42501"));

    // One that another role's column reads keeps its name, and the numbers.
    act_as(&mut s, Some("alice"));
    ok(&db, &mut s, "GRANT USAGE ON SEQUENCE r TO bob").await;
    act_as(&mut s, Some("bob"));
    ok(&db, &mut s, "CREATE TABLE b (id INT PRIMARY KEY DEFAULT nextval('r'), v INT)").await;
    ok(&db, &mut s, "INSERT INTO b (v) VALUES (0)").await;
    act_as(&mut s, Some("alice"));
    let e = refused(&db, &mut s, "ALTER SEQUENCE r RENAME TO z").await;
    assert!(e.contains("2BP01"), "{e}");
    ok(&db, &mut s, "INSERT INTO t (v) VALUES (0)").await;
    assert_eq!(first_cell(&db, &mut s, "SELECT max(id) FROM t").await.as_deref(), Some("8"));
    // A superuser's rename changes every table's.
    act_as(&mut s, None);
    ok(&db, &mut s, "ALTER SEQUENCE r RENAME TO z").await;
    ok(&db, &mut s, "INSERT INTO b (v) VALUES (1)").await;
    assert_eq!(first_cell(&db, &mut s, "SELECT max(id) FROM b").await.as_deref(), Some("9"));
    // A partitioned table's is not changed here.
    ok(&db, &mut s, "CREATE TABLE p (id INT DEFAULT nextval('z'), k INT) PARTITION BY RANGE (k)").await;
    let e = refused(&db, &mut s, "ALTER SEQUENCE z RENAME TO y").await;
    assert!(e.contains("2BP01"), "{e}");
}

/// It goes with the column or the table, whose name is then free, and stays
/// the table's under the table's new name.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_sequence_of_an_added_serial_column_goes_with_it() {
    let db = db().await;
    let mut s = session(&db);
    roles(&db, &mut s, &["alice", "bob"]).await;
    ok(&db, &mut s, "GRANT CREATE ON SCHEMA public TO alice, bob").await;
    act_as(&mut s, Some("alice"));
    for table in ["a", "b", "c"] {
        ok(&db, &mut s, &format!("CREATE TABLE {table} (id INT)")).await;
        ok(&db, &mut s, &format!("ALTER TABLE {table} ADD COLUMN s SERIAL")).await;
    }
    ok(&db, &mut s, "ALTER TABLE a DROP COLUMN s").await;
    ok(&db, &mut s, "DROP TABLE b").await;
    ok(&db, &mut s, "ALTER TABLE c RENAME TO c_new").await;
    act_as(&mut s, Some("bob"));
    for sequence in ["a_s_seq", "b_s_seq"] {
        ok(&db, &mut s, &format!("DROP SEQUENCE IF EXISTS {sequence}")).await;
        ok(&db, &mut s, &format!("CREATE SEQUENCE {sequence}")).await;
    }
    let e = refused(&db, &mut s, "ALTER SEQUENCE c_s_seq RESTART WITH 5").await;
    assert!(e.contains("42501"), "{e}");
    act_as(&mut s, Some("alice"));
    ok(&db, &mut s, "ALTER SEQUENCE c_s_seq RESTART WITH 5").await;
    for sequence in ["a_s_seq", "b_s_seq"] {
        let e = refused(&db, &mut s, &format!("DROP SEQUENCE {sequence}")).await;
        assert!(e.contains("42501"), "{sequence}: {e}");
    }
}

/// A sequence that is another's, which a column's default merely reads, is
/// not the table's.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_sequence_granted_to_a_table_owner_stays_its_owners() {
    use crate::core::rql::privileges;
    let db = db().await;
    let mut s = session(&db);
    roles(&db, &mut s, &["alice"]).await;
    ok(&db, &mut s, "GRANT CREATE ON SCHEMA public TO alice").await;
    ok(&db, &mut s, "CREATE SEQUENCE shared_n_seq").await;
    ok(&db, &mut s, "GRANT USAGE ON SEQUENCE shared_n_seq TO alice").await;
    act_as(&mut s, Some("alice"));
    ok(&db, &mut s, "CREATE TABLE mine (n INT DEFAULT nextval('shared_n_seq'))").await;
    // At a start too.
    privileges::assign_owners(&db, "rasterized").await.unwrap();
    refused(&db, &mut s, "ALTER SEQUENCE shared_n_seq RESTART WITH 1").await;
    ok(&db, &mut s, "DROP TABLE mine").await;
    refused(&db, &mut s, "DROP SEQUENCE shared_n_seq").await;
}

/// The sequence of an added `SERIAL` goes to its table's new owner with the
/// table, renamed or not.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_tables_sequence_goes_to_its_new_owner() {
    let db = db().await;
    let mut s = session(&db);
    roles(&db, &mut s, &["alice", "bob"]).await;
    ok(&db, &mut s, "GRANT CREATE ON SCHEMA public TO alice, bob").await;
    for (table, before, give) in [
        ("g1", None, "ALTER TABLE g1 OWNER TO bob"),
        ("g2", Some("ALTER TABLE g2 RENAME TO g2_new"), "ALTER TABLE g2_new OWNER TO bob"),
        ("g3", None, "REASSIGN OWNED BY alice TO bob"),
    ] {
        act_as(&mut s, Some("alice"));
        ok(&db, &mut s, &format!("CREATE TABLE {table} (id INT)")).await;
        ok(&db, &mut s, &format!("ALTER TABLE {table} ADD COLUMN s SERIAL")).await;
        if let Some(sql) = before {
            ok(&db, &mut s, sql).await;
        }
        let restart = format!("ALTER SEQUENCE {table}_s_seq RESTART WITH 5");
        ok(&db, &mut s, &restart).await;
        act_as(&mut s, None);
        ok(&db, &mut s, give).await;
        act_as(&mut s, Some("alice"));
        let e = refused(&db, &mut s, &restart).await;
        assert!(e.contains("42501"), "{give}: {e}");
        act_as(&mut s, Some("bob"));
        ok(&db, &mut s, &restart).await;
    }
}

/// The sequences as releases before 1.3.0 kept them: the start that upgrades
/// the database gives each to the owner of its table, or to whom it was left,
/// and another role's stays as it is.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_start_gives_the_sequences_of_earlier_releases_their_owners() {
    use crate::core::rql::privileges::{self, AclRow};
    let db = db().await;
    let mut s = session(&db);
    roles(&db, &mut s, &["alice", "bob"]).await;
    ok(&db, &mut s, "GRANT CREATE ON SCHEMA public TO alice, bob").await;
    act_as(&mut s, Some("alice"));
    for table in ["t1", "t2", "t3", "t4"] {
        ok(&db, &mut s, &format!("CREATE TABLE {table} (id INT)")).await;
        ok(&db, &mut s, &format!("ALTER TABLE {table} ADD COLUMN s SERIAL")).await;
    }
    act_as(&mut s, None);
    ok(&db, &mut s, "CREATE SEQUENCE gone_s_seq").await;
    privileges::mark_current(&db, "rasterized").await.unwrap();
    let row = |relation: &str, grantee: &str, privilege: &str, grantor: &str| AclRow {
        relation: relation.to_string(),
        grantee: grantee.to_string(),
        privilege: privilege.to_string(),
        grantor: grantor.to_string(),
        grantable: false,
    };
    for name in ["t1_s_seq", "t2_s_seq", "t3_s_seq", "t4_s_seq", "gone_s_seq", "@upgrade:sequences"] {
        privileges::delete_where(&db, &format!("relation = '{name}'"), None).await.unwrap();
    }
    for held in [
        row("t2_s_seq", "rasterized", "OWNER", "rasterized"),
        row("t3_s_seq", "bob", "OWNER", "rasterized"),
        // There as another's before the column read it.
        row("t4_s_seq", "rasterized", "OWNER", "rasterized"),
        row("t4_s_seq", "public", privileges::APART, "rasterized"),
        row("gone_s_seq", "rasterized", "OWNER", "rasterized"),
        row("gone_s_seq", "alice", privileges::LEFT, "@table:gone"),
    ] {
        privileges::put(&db, &held, None).await.unwrap();
    }
    for _ in 0..2 {
        privileges::assign_owners(&db, "rasterized").await.unwrap();
        let rows = privileges::load(&db, None).await.unwrap();
        for (sequence, owner) in
            [("t1_s_seq", "alice"), ("t2_s_seq", "alice"), ("t3_s_seq", "bob"), ("t4_s_seq", "rasterized"), ("gone_s_seq", "alice")]
        {
            assert_eq!(privileges::owner_of(&rows, sequence), Some(owner), "{sequence}");
        }
        assert!(!rows.iter().any(|r| r.privilege == privileges::LEFT && r.relation == "gone_s_seq"));
    }
    // What was left to a role is that role's, and nobody else's.
    act_as(&mut s, Some("bob"));
    for sql in ["SELECT nextval('gone_s_seq')", "ALTER SEQUENCE gone_s_seq RESTART WITH 5", "DROP SEQUENCE gone_s_seq"] {
        let e = refused(&db, &mut s, sql).await;
        assert!(e.contains("42501"), "{sql}: {e}");
    }
    act_as(&mut s, Some("alice"));
    let e = refused(&db, &mut s, "ALTER SEQUENCE t4_s_seq RESTART WITH 5").await;
    assert!(e.contains("42501"), "{e}");
    for sql in ["SELECT nextval('gone_s_seq')", "ALTER SEQUENCE gone_s_seq RESTART WITH 5", "DROP SEQUENCE gone_s_seq"] {
        ok(&db, &mut s, sql).await;
    }
}
