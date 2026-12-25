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
        ("TimeZone", "UTC"),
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
