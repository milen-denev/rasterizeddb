//! What a login says before it succeeds on a server whose databases belong to
//! different customers, and how long such a customer's statements may run.
//! The tenancy policy is one per process, so these tests ask for the quiet
//! login directly.

use super::*;
use crate::auth::{AuthMethod, ChannelBinding, ScramClient};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

/// The body of the server's next message.
async fn body(client: &mut tokio::io::DuplexStream) -> Vec<u8> {
    client.read_u8().await.unwrap();
    let length = client.read_i32().await.unwrap() as usize;
    let mut body = vec![0u8; length - 4];
    client.read_exact(&mut body).await.unwrap();
    body
}

async fn answer(client: &mut tokio::io::DuplexStream, payload: &[u8]) {
    client.write_u8(b'p').await.unwrap();
    client.write_i32(payload.len() as i32 + 4).await.unwrap();
    client.write_all(payload).await.unwrap();
    client.flush().await.unwrap();
}

/// Logs in as `user` with `password` to the database `name`: the salt and
/// iteration count shown, and the refusal's text or `None` when let in.
async fn login(catalog: &Arc<DatabaseCatalog>, name: &str, user: &str, password: &str) -> (String, Option<String>) {
    let config = AuthConfig { method: AuthMethod::ScramSha256, ..AuthConfig::default() };
    let parameters = HashMap::from([("user".to_string(), user.to_string())]);
    let database = catalog.get(name);
    let (mut server, mut client) = tokio::io::duplex(1 << 16);
    let serve = authenticate(catalog, name, database.as_ref(), &mut server, &parameters, &config, None, true);
    let ask = async {
        body(&mut client).await;
        let (mut scram, first) = ScramClient::start(user, password, ChannelBinding::None);
        let mut payload = b"SCRAM-SHA-256\0".to_vec();
        payload.extend_from_slice(&(first.len() as i32).to_be_bytes());
        payload.extend_from_slice(first.as_bytes());
        answer(&mut client, &payload).await;
        // The authentication code, then the server's first message.
        let shown = String::from_utf8(body(&mut client).await[4..].to_vec()).unwrap();
        let last = scram.respond(&shown).unwrap();
        answer(&mut client, last.as_bytes()).await;
        // Without the nonce, which is new at every attempt.
        shown.split(',').filter(|part| !part.starts_with("r=")).collect::<Vec<_>>().join(",")
    };
    let (served, shown) = tokio::join!(serve, ask);
    (shown, served.err().map(|e| format!("{:?}: {e}", e.kind())))
}

/// A database that is not there, a role that is not there and a wrong
/// password are one answer, and the operator's role shows one salt.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_refused_login_does_not_say_what_is_missing() {
    let _ = crate::MAX_PERMITS_THREADS.set(4);
    let _ = crate::BATCH_SIZE.set(10_000);
    let catalog = DatabaseCatalog::open(None, "postgres").await.expect("in-memory catalogue");
    let default = catalog.get("postgres").expect("the default database");
    crate::auth::ensure_role_catalogue(&default, "root", Some("rootpw"), AuthMethod::ScramSha256).await.expect("roles");
    catalog.create("quiet_tenant").await.expect("create");

    let (there, wrong) = login(&catalog, "quiet_tenant", "root", "guess").await;
    let (missing, no_database) = login(&catalog, "quiet_missing", "root", "guess").await;
    assert_eq!(there, missing, "the salt tells which databases there are");
    assert!(wrong.as_deref().is_some_and(|e| e.contains("password authentication failed")), "{wrong:?}");
    assert_eq!(wrong, no_database);
    // The right password opens the database that is there, and not another.
    assert_eq!(login(&catalog, "quiet_tenant", "root", "rootpw").await.1, None);
    assert_eq!(login(&catalog, "quiet_missing", "root", "rootpw").await.1, wrong);

    let (shown, no_role) = login(&catalog, "quiet_tenant", "ana", "guess").await;
    assert_eq!(shown, login(&catalog, "quiet_tenant", "ana", "guess").await.0, "a salt that changes is no role's");
    assert_eq!(no_role, wrong.map(|e| e.replace("root", "ana")));
}

/// Sends `password` as `user` where the password itself or its md5 is asked
/// for: the refusal, or `None` when let in.
async fn send_password(catalog: &Arc<DatabaseCatalog>, method: AuthMethod, quiet: bool, user: &str, password: &str) -> Option<String> {
    let config = AuthConfig { method, ..AuthConfig::default() };
    let parameters = HashMap::from([("user".to_string(), user.to_string())]);
    let database = catalog.get("postgres");
    let (mut server, mut client) = tokio::io::duplex(1 << 16);
    let serve = authenticate(catalog, "postgres", database.as_ref(), &mut server, &parameters, &config, None, quiet);
    let ask = async {
        let asked = body(&mut client).await;
        let mut sent = match method {
            AuthMethod::Md5 => {
                use md5::{Digest, Md5};
                // md5(md5(password || user) || salt), the salt after the code.
                let inner = crate::auth::md5_verifier(user, password).to_stored();
                let mut outer = Md5::new();
                outer.update(&inner.as_bytes()[3..]);
                outer.update(&asked[4..]);
                let digest: String = outer.finalize().iter().map(|b| format!("{b:02x}")).collect();
                format!("md5{digest}").into_bytes()
            }
            _ => password.as_bytes().to_vec(),
        };
        sent.push(0);
        answer(&mut client, &sent).await;
    };
    let (served, ()) = tokio::join!(serve, ask);
    served.err().map(|e| format!("{:?}: {e}", e.kind()))
}

/// A role with no password has none, not an empty one: it is refused as a
/// role that is not there and as a wrong password are.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_role_without_a_password_does_not_log_in_with_an_empty_one() {
    let _ = crate::MAX_PERMITS_THREADS.set(4);
    let _ = crate::BATCH_SIZE.set(10_000);
    for method in [AuthMethod::Password, AuthMethod::Md5] {
        let catalog = DatabaseCatalog::open(None, "postgres").await.expect("in-memory catalogue");
        let default = catalog.get("postgres").expect("the default database");
        crate::auth::ensure_role_catalogue(&default, "root", Some("rootpw"), method).await.expect("roles");
        for sql in ["CREATE ROLE bare LOGIN", "CREATE ROLE cleared LOGIN PASSWORD 'x'", "ALTER ROLE cleared PASSWORD NULL"] {
            let statement = crate::auth::parse_role_statement(sql).expect("a role statement").expect("parsed");
            crate::auth::execute_role_statement(&default, statement, method).await.expect(sql);
        }
        for quiet in [false, true] {
            assert_eq!(send_password(&catalog, method, quiet, "root", "rootpw").await, None, "{method:?}");
            for user in ["root", "bare", "cleared", "nobody"] {
                let refused = send_password(&catalog, method, quiet, user, "").await;
                let expected = format!("PermissionDenied: password authentication failed for user \"{user}\"");
                assert_eq!(refused, Some(expected), "{method:?}, quiet {quiet}");
            }
        }
    }
}

#[test]
fn a_session_cannot_ask_for_more_time_than_its_tenant_has() {
    assert_eq!(bounded_timeout(Some(500), Some(1000)), Some(500));
    assert_eq!(bounded_timeout(Some(5000), Some(1000)), Some(1000));
    assert_eq!(bounded_timeout(Some(0), Some(1000)), Some(1000), "0 asks for none");
    assert_eq!(bounded_timeout(None, Some(1000)), Some(1000));
    assert_eq!(bounded_timeout(Some(0), None), Some(0));
    assert_eq!(bounded_timeout(None, None), None);
}
