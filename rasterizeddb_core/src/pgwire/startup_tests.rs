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
