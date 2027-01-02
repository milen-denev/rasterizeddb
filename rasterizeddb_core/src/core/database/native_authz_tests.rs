//! Who is allowed to issue what over the native protocol.
//!
//! The exchange that decides *who* a caller is lives in `crate::native_auth`
//! and is tested end to end there. What is tested here is the other half: that
//! having authenticated as an ordinary user does not let you rewrite the role
//! catalogue, and that the gate does not fire on a listener where nobody was
//! asked to authenticate at all — which would leave a fresh database with no
//! way to create its first account.

use super::*;
use std::sync::Arc as StdArc;

use rastcp::session::Principal;

async fn in_memory_db() -> Arc<Database> {
    let dir = std::env::temp_dir().join(format!(
        "rdb_authz_{}",
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("a clock after 1970")
            .as_nanos()
    ));
    Arc::new(Database::new_with_backend(&dir.to_string_lossy(), true).await)
}

fn text_of(response: &[u8]) -> String {
    String::from_utf8_lossy(&response[1..]).to_string()
}

/// What administers the server is refused however its words are written: the
/// KV reader takes a command in quotes, in hex and after `BINARY`, and the
/// parser drops a comment, so each of these ran for any role.
#[cfg(feature = "kv_cache")]
#[tokio::test]
async fn an_ordinary_user_cannot_hide_an_administrative_statement() {
    let context = NativeContext {
        database: in_memory_db().await,
        authentication_required: true,
        catalog: None,
        statement_timeout: None,
    };
    let send = |sql: &str| {
        process_incoming_queries(context.clone(), StdArc::new(Principal::new("bob", false)), sql.as_bytes().to_vec())
    };
    // A setting that does not exist, so that a gate that lets it through
    // changes nothing for the other tests of this process.
    for sql in [
        "KV CONFIG SET no-such-setting 1",
        "KV 'CONFIG' SET no-such-setting 1",
        "KV x'434f4e464947' SET no-such-setting 1",
        "KV BINARY CONFIG SET no-such-setting 1",
        "/* c */ KV CONFIG SET no-such-setting 1",
        "KV 'FLUSHALL';",
    ] {
        let response = send(sql).await;
        assert_eq!(response.first(), Some(&3), "{sql}");
        assert!(text_of(&response).contains("requires superuser"), "{sql}: {}", text_of(&response));
    }
    let response = send("KV 'SET' CONFIG 1").await;
    assert!(!text_of(&response).contains("requires superuser"), "an ordinary command: {}", text_of(&response));
}

#[tokio::test]
async fn an_ordinary_user_cannot_create_a_role() {
    let context = NativeContext {
        database: in_memory_db().await,
        authentication_required: true,
        catalog: None,
        statement_timeout: None,
    };

    let response = process_incoming_queries(
        context.clone(),
        StdArc::new(Principal::new("bob", false)),
        b"CREATE USER mallory PASSWORD 'letmein'".to_vec(),
    )
    .await;

    assert_eq!(
        response.first(),
        Some(&3),
        "must be refused: {}",
        text_of(&response)
    );
    assert!(
        text_of(&response).contains("not a superuser"),
        "{}",
        text_of(&response)
    );

    // And the refusal has to have been real, not merely reported.
    assert!(
        crate::auth::lookup_role(&context.database, "mallory")
            .await
            .is_none(),
        "the role must not exist"
    );
}

#[tokio::test]
async fn a_superuser_can_create_a_role_and_its_password_is_stored_as_a_verifier() {
    let context = NativeContext {
        database: in_memory_db().await,
        authentication_required: true,
        catalog: None,
        statement_timeout: None,
    };

    let response = process_incoming_queries(
        context.clone(),
        StdArc::new(Principal::new("root", true)),
        b"CREATE USER alice PASSWORD 'hunter2'".to_vec(),
    )
    .await;
    assert_eq!(response.first(), Some(&0), "{}", text_of(&response));

    let role = crate::auth::lookup_role(&context.database, "alice")
        .await
        .expect("the role should exist");
    assert!(role.can_login);
    assert!(!role.is_superuser);

    match role.verifier.expect("a password should have been stored") {
        crate::auth::Verifier::Scram { .. } => {}
        other => panic!("a password must never be stored as written: {:?}", other),
    }
}

/// On a listener that asks nobody to authenticate, every principal is
/// anonymous. Gating on `superuser` there would refuse the one statement an
/// operator needs to lock the database down.
#[tokio::test]
async fn the_gate_does_not_fire_when_nobody_was_asked_to_authenticate() {
    let context = NativeContext {
        database: in_memory_db().await,
        authentication_required: false,
        catalog: None,
        statement_timeout: None,
    };

    let response = process_incoming_queries(
        context.clone(),
        StdArc::new(Principal::anonymous()),
        b"CREATE USER first PASSWORD 'bootstrap'".to_vec(),
    )
    .await;

    assert_eq!(response.first(), Some(&0), "{}", text_of(&response));
    assert!(
        crate::auth::lookup_role(&context.database, "first")
            .await
            .is_some()
    );
}

/// Creating that first account is what makes the next start-up demand one.
#[tokio::test]
async fn creating_an_account_is_what_makes_authentication_required_next_time() {
    let context = NativeContext {
        database: in_memory_db().await,
        authentication_required: false,
        catalog: None,
        statement_timeout: None,
    };

    assert!(
        !crate::auth::has_login_role(&context.database).await,
        "a fresh database has nobody to demand a password from"
    );

    let response = process_incoming_queries(
        context.clone(),
        StdArc::new(Principal::anonymous()),
        b"CREATE USER first PASSWORD 'bootstrap'".to_vec(),
    )
    .await;
    assert_eq!(response.first(), Some(&0), "{}", text_of(&response));

    assert!(
        crate::auth::has_login_role(&context.database).await,
        "once an account holds a password, the listener must start requiring one"
    );
}

/// A role that cannot log in does not count: requiring authentication on its
/// account would lock everyone out.
#[tokio::test]
async fn a_role_that_cannot_log_in_does_not_make_authentication_required() {
    let context = NativeContext {
        database: in_memory_db().await,
        authentication_required: false,
        catalog: None,
        statement_timeout: None,
    };

    let response = process_incoming_queries(
        context.clone(),
        StdArc::new(Principal::anonymous()),
        b"CREATE ROLE reader NOLOGIN PASSWORD 'x'".to_vec(),
    )
    .await;
    assert_eq!(response.first(), Some(&0), "{}", text_of(&response));

    assert!(!crate::auth::has_login_role(&context.database).await);
}

/// Ordinary statements are unaffected by any of this.
#[tokio::test]
async fn an_ordinary_query_from_an_ordinary_user_still_runs() {
    let context = NativeContext {
        database: in_memory_db().await,
        authentication_required: true,
        catalog: None,
        statement_timeout: None,
    };

    let response = process_incoming_queries(
        context,
        StdArc::new(Principal::new("bob", false)),
        b"CREATE TABLE things (id INT)".to_vec(),
    )
    .await;

    assert_ne!(
        response.first(),
        Some(&3),
        "a non-superuser must still be able to work: {}",
        text_of(&response)
    );
}

/// The rdb_roles escalation (reported on 1.0.1), over the native protocol:
/// an ordinary role neither writes itself superuser nor reads a verifier.
#[tokio::test]
async fn r2r3_native_role_catalogue_is_closed_to_an_ordinary_user() {
    let context = NativeContext {
        database: in_memory_db().await,
        authentication_required: true,
        catalog: None,
        statement_timeout: None,
    };
    let admin = StdArc::new(Principal::new("admin", true));
    let created = process_incoming_queries(context.clone(), admin, b"CREATE USER bob PASSWORD 'pw'".to_vec()).await;
    assert_eq!(created.first(), Some(&0), "{}", text_of(&created));
    let bob = StdArc::new(Principal::new("bob", false));
    for sql in [
        "UPDATE rdb_roles SET is_superuser = 1 WHERE name = 'bob'",
        "UPDATE \"rdb_roles\" SET is_superuser = 1",
        "SELECT password FROM rdb_roles",
        "SELECT * FROM public.rdb_roles",
        "DELETE FROM rdb_roles",
    ] {
        let r = process_incoming_queries(context.clone(), bob.clone(), sql.as_bytes().to_vec()).await;
        assert_eq!(r.first(), Some(&3), "{sql} must be refused: {}", text_of(&r));
    }
    let role = crate::auth::lookup_role(&context.database, "bob").await.expect("bob still exists");
    assert!(!role.is_superuser, "bob made himself superuser");
}

/// What an integrity error tells of a key or a row, in a statement of its own
/// and in a block, is what a PostgreSQL client of the same role reads.
#[tokio::test(flavor = "multi_thread")]
async fn an_integrity_error_tells_a_role_what_it_may_read() {
    let context = NativeContext {
        database: in_memory_db().await,
        authentication_required: true,
        catalog: None,
        statement_timeout: None,
    };
    let admin = StdArc::new(Principal::new("admin", true));
    let admins = native_session_for(&context, &admin, false);
    for sql in [
        "CREATE USER ned PASSWORD 'pw'",
        "CREATE TABLE er (id int PRIMARY KEY, n int CONSTRAINT er_n CHECK (n > 0), t text DEFAULT 'd')",
        "INSERT INTO er VALUES (1, 1, 'y')",
        "GRANT INSERT ON er TO ned",
    ] {
        let r = process_native_request(context.clone(), admin.clone(), Some(&admins), sql.as_bytes().to_vec()).await;
        assert_ne!(r.first(), Some(&3), "{sql}: {}", text_of(&r));
    }
    let ned = StdArc::new(Principal::new("ned", false));
    let neds = native_session_for(&context, &ned, false);
    let (key, check) = ("duplicate key value violates unique constraint \"er_pkey\"", "new row for relation \"er\" violates check constraint \"er_n\"");
    for (who, session, twice, broken) in [
        (&admin, &admins, format!("{key}: key (id)=(1) already exists (SQLSTATE 23505)"), format!("{check}: failing row contains (2, -1, d) (SQLSTATE 23514)")),
        (&ned, &neds, format!("{key} (SQLSTATE 23505)"), format!("{check}: failing row contains (id, n) = (2, -1) (SQLSTATE 23514)")),
    ] {
        for in_a_block in [false, true] {
            for (sql, expected) in [("INSERT INTO er (id, n) VALUES (1, 1)", &twice), ("INSERT INTO er (id, n) VALUES (2, -1)", &broken)] {
                let send = |sql: &str| process_native_request(context.clone(), who.clone(), Some(session), sql.as_bytes().to_vec());
                if in_a_block {
                    send("BEGIN").await;
                }
                let said = text_of(&send(sql).await);
                if in_a_block {
                    send("ROLLBACK").await;
                }
                assert_eq!(said, *expected, "{} in a block {in_a_block}: {sql}", who.user);
            }
        }
    }
}
