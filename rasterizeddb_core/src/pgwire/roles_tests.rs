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
    for sql in [
        "SELECT * FROM __mine".to_string(),
        "INSERT INTO __mine VALUES (2, 2)".to_string(),
        "UPDATE __mine SET n = 2".to_string(),
        "DELETE FROM __mine".to_string(),
        "CREATE TABLE copied AS SELECT * FROM __mine".to_string(),
        "CREATE VIEW seen AS SELECT * FROM __mine".to_string(),
        "SELECT (SELECT max(n) FROM __mine)".to_string(),
        format!("SELECT * FROM {held}"),
        format!("INSERT INTO {held} VALUES (3)"),
    ] {
        let e = refused(&db, &mut s, &sql).await;
        assert!(e.contains("42501"), "{sql}: {e}");
    }
    s.state.temp_tables = temps;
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
