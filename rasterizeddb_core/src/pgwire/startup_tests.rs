//! What a session is told at its start.

/// The settings a driver reads values by are sent, `integer_datetimes` among
/// them: without it pgjdbc reads a binary timestamp as a float.
#[tokio::test]
async fn a_session_is_told_how_to_read_values() {
    let mut sent = Vec::new();
    super::send_startup_responses(&mut sent, 7, 9).await.unwrap();
    let mut told = Vec::new();
    let mut at = 0;
    while at < sent.len() {
        let length = u32::from_be_bytes(sent[at + 1..at + 5].try_into().unwrap()) as usize;
        let body = &sent[at + 5..at + 1 + length];
        if sent[at] == b'S' {
            let mut parts = body.split(|b| *b == 0).map(|p| String::from_utf8_lossy(p).into_owned());
            told.push((parts.next().unwrap(), parts.next().unwrap()));
        }
        at += 1 + length;
    }
    for (name, value) in [
        ("integer_datetimes", "on"),
        ("standard_conforming_strings", "on"),
        ("client_encoding", "UTF8"),
        ("DateStyle", "ISO, MDY"),
    ] {
        assert!(told.contains(&(name.to_string(), value.to_string())), "{name}: {told:?}");
    }
}

/// A `CancelRequest` inside TLS stops the statement, as one in cleartext
/// does: it was read as a `StartupMessage`, and stopped nothing.
#[tokio::test]
async fn a_cancel_request_inside_tls_stops_the_statement() {
    use super::*;
    use crate::core::cancel::{CancelReason, StatementCancel, register_session};
    use crate::core::database::DEFAULT_DATABASE_NAME;
    let _ = crate::MAX_PERMITS_THREADS.set(4);
    let _ = crate::BATCH_SIZE.set(10_000);
    let catalog = DatabaseCatalog::open(None, DEFAULT_DATABASE_NAME).await.expect("in-memory catalogue");
    let auth = AuthConfig { method: crate::auth::AuthMethod::Trust, ..AuthConfig::default() };
    let context = ConnectionContext {
        too_many: false,
        arriving: None,
        handshake_finished: StdArc::new(AtomicBool::new(false)),
        limits: ConnectionLimits::default(),
        peer_uid: None,
        peer_addr: None,
    };
    let running = register_session([1, 2, 3, 4]);
    let statement = StdArc::new(StatementCancel::new(None));
    let _published = running.session.publish(statement.clone());
    for (key, stopped) in [(running.key ^ 1, false), (running.key, true)] {
        // What the TLS layer hands over once it has decrypted it.
        let (mut server_end, mut client_end) = tokio::io::duplex(1024);
        for word in [16, CANCEL_REQUEST_CODE, running.pid, key] {
            client_end.write_all(&word.to_be_bytes()).await.unwrap();
        }
        let served = Box::pin(run_session_after_ssl(catalog.clone(), &mut server_end, &auth, &context));
        tokio::time::timeout(Duration::from_secs(15), served).await.expect("answered at once").unwrap();
        drop(server_end);
        let mut said = Vec::new();
        client_end.read_to_end(&mut said).await.unwrap();
        assert!(said.is_empty(), "a cancel is answered with nothing: {said:?}");
        assert_eq!(statement.tripped().is_some(), stopped);
    }
    assert!(matches!(statement.tripped(), Some(CancelReason::UserRequest)));
}

/// Logs in with `parameters`, runs `queries`, and leaves. What the session
/// said: the parameters reported at login, and each query's first value (or
/// its error).
async fn log_in(
    catalog: &rclite::Arc<super::DatabaseCatalog>,
    parameters: &[(&str, &str)],
    queries: &[&str],
) -> (Vec<(String, String)>, Vec<String>) {
    use super::*;
    let auth = AuthConfig { method: crate::auth::AuthMethod::Trust, ..AuthConfig::default() };
    let context = ConnectionContext {
        too_many: false,
        arriving: None,
        handshake_finished: StdArc::new(AtomicBool::new(false)),
        limits: ConnectionLimits::default(),
        peer_uid: None,
        peer_addr: None,
    };
    let (mut server_end, mut client_end) = tokio::io::duplex(1 << 18);
    let mut body = 196_608i32.to_be_bytes().to_vec();
    let database = ("database", crate::core::database::DEFAULT_DATABASE_NAME);
    for (name, value) in parameters.iter().chain([&database]) {
        body.extend_from_slice(name.as_bytes());
        body.push(0);
        body.extend_from_slice(value.as_bytes());
        body.push(0);
    }
    body.push(0);
    client_end.write_all(&(body.len() as i32 + 4).to_be_bytes()).await.unwrap();
    client_end.write_all(&body).await.unwrap();
    for query in queries {
        client_end.write_all(b"Q").await.unwrap();
        client_end.write_all(&(query.len() as i32 + 5).to_be_bytes()).await.unwrap();
        client_end.write_all(query.as_bytes()).await.unwrap();
        client_end.write_all(&[0]).await.unwrap();
    }
    client_end.write_all(&[b'X', 0, 0, 0, 4]).await.unwrap();
    let served = Box::pin(run_session_after_ssl(catalog.clone(), &mut server_end, &auth, &context));
    let _ = tokio::time::timeout(Duration::from_secs(30), served).await.expect("the session ends");
    drop(server_end);
    let mut sent = Vec::new();
    client_end.read_to_end(&mut sent).await.unwrap();
    let (mut told, mut answers, mut at) = (Vec::new(), Vec::new(), 0);
    while at < sent.len() {
        // AuthenticationOk and the rest have the one shape.
        let length = u32::from_be_bytes(sent[at + 1..at + 5].try_into().unwrap()) as usize;
        let body = &sent[at + 5..at + 1 + length];
        match sent[at] {
            b'S' => {
                let mut parts = body.split(|b| *b == 0).map(|p| String::from_utf8_lossy(p).into_owned());
                told.push((parts.next().unwrap(), parts.next().unwrap()));
            }
            // The first column's text: after the count and its length.
            b'D' => {
                let n = i32::from_be_bytes(body[2..6].try_into().unwrap()).max(0) as usize;
                answers.push(String::from_utf8_lossy(&body[6..6 + n]).into_owned());
            }
            b'E' => answers.push(String::from_utf8_lossy(body).replace('\0', " ")),
            _ => {}
        }
        at += 1 + length;
    }
    (told, answers)
}

/// A session starts with its role's settings, and with the database's where
/// the role has none; the client's own win over both. The zone and the
/// application name are reported at login, as PostgreSQL 18 reports them,
/// and `RESET` goes back to what the session started with.
#[tokio::test(flavor = "multi_thread")]
async fn a_login_starts_with_its_roles_and_its_databases_settings() {
    use super::owner_tests::session;
    use super::*;
    crate::replication::test_support::init_globals();
    let catalog = DatabaseCatalog::open(None, crate::core::database::DEFAULT_DATABASE_NAME).await.expect("in-memory catalogue");
    let db = catalog.get(crate::core::database::DEFAULT_DATABASE_NAME).expect("its default database");
    let mut s = session(&db);
    for sql in [
        "CREATE ROLE zoned LOGIN".to_string(),
        "CREATE ROLE plain LOGIN".to_string(),
        "ALTER ROLE zoned SET timezone = 'Europe/Athens'".to_string(),
        "ALTER ROLE zoned SET application_name = 'nightly'".to_string(),
        "ALTER ROLE zoned SET default_transaction_isolation = 'repeatable read'".to_string(),
        "ALTER ROLE zoned SET statement_timeout = '7s'".to_string(),
        format!("ALTER DATABASE \"{}\" SET TIME ZONE 'Asia/Tokyo'", db.name),
        format!("ALTER DATABASE \"{}\" SET idle_session_timeout = '1h'", db.name),
    ] {
        super::feature_round_tests::ok(&db, &mut s, &sql).await;
    }
    let of = |told: &[(String, String)], name: &str| told.iter().rev().find(|(n, _)| n == name).map(|(_, v)| v.clone()).unwrap_or_default();

    let shown = [
        "SHOW timezone",
        "SHOW application_name",
        "SHOW default_transaction_isolation",
        "SHOW statement_timeout",
        "SHOW idle_session_timeout",
        "SET default_transaction_isolation = 'serializable'",
        "SET statement_timeout = '1s'",
        "RESET default_transaction_isolation",
        "RESET statement_timeout",
        "SHOW default_transaction_isolation",
        "SHOW statement_timeout",
        "SELECT count(*) FROM pg_db_role_setting",
    ];
    let (told, answers) = log_in(&catalog, &[("user", "zoned")], &shown).await;
    assert_eq!((of(&told, "TimeZone").as_str(), of(&told, "application_name").as_str()), ("Europe/Athens", "nightly"));
    assert_eq!(answers, ["Europe/Athens", "nightly", "repeatable read", "7s", "1h", "repeatable read", "7s", "2"]);

    // The client's own, in the spelling drivers use.
    let (told, answers) = log_in(
        &catalog,
        &[("user", "zoned"), ("TimeZone", "UTC"), ("application_name", "psql"), ("options", "-c statement_timeout=3s")],
        &["SHOW timezone", "SHOW statement_timeout"],
    )
    .await;
    assert_eq!((of(&told, "TimeZone").as_str(), of(&told, "application_name").as_str()), ("UTC", "psql"));
    assert_eq!(answers, ["UTC", "3s"]);

    // A role with none of its own has the database's, and may not set them.
    let (told, answers) = log_in(
        &catalog,
        &[("user", "plain")],
        &["SHOW timezone", "SHOW statement_timeout", &format!("ALTER DATABASE \"{}\" RESET ALL", db.name)],
    )
    .await;
    assert_eq!(of(&told, "TimeZone"), "Asia/Tokyo");
    assert_eq!(answers[..2], ["Asia/Tokyo", "0"]);
    assert!(answers[2].contains("42501"), "{}", answers[2]);

    super::feature_round_tests::ok(&db, &mut s, &format!("ALTER DATABASE \"{}\" RESET ALL", db.name)).await;
    let (told, _) = log_in(&catalog, &[("user", "plain")], &[]).await;
    assert_eq!(of(&told, "TimeZone"), "UTC");
}
