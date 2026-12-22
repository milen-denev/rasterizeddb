//! A console driven by a test: messages in, their tasks run to the end, as
//! the window would.

use std::time::Duration;

use futures_util::StreamExt;
use iced::Task;
use iced_test::runtime::{Action, task};
use rdb_studio::app::{Message, Studio};
use rdb_studio::model::{Connection, Flavor, NativeLogin, TlsMode, Transport};

/// Runs a task and every task its messages start, for as long as they answer.
pub async fn settle(studio: &mut Studio, first: Task<Message>) {
    let mut waiting = vec![first];
    while let Some(next) = waiting.pop() {
        let Some(mut stream) = task::into_stream(next) else { continue };
        while let Ok(Some(action)) = tokio::time::timeout(Duration::from_secs(20), stream.next()).await {
            if let Action::Output(message) = action {
                waiting.push(studio.update(message));
            }
        }
    }
}

pub async fn send(studio: &mut Studio, message: Message) {
    let task = studio.update(message);
    settle(studio, task).await;
}

pub fn profile(url: &str, flavor: Flavor) -> Connection {
    let rest = url.trim_start_matches("postgresql://").trim_start_matches("rdb://");
    let (credentials, rest) = rest.split_once('@').unwrap_or(("", rest));
    let (user, password) = credentials.split_once(':').unwrap_or((credentials, ""));
    let (host, tail) = rest.rsplit_once('/').unwrap_or((rest, "postgres"));
    let (host, port) = host.rsplit_once(':').unwrap_or((host, "5432"));
    Connection {
        name: "screens".into(),
        flavor,
        host: host.into(),
        port: port.parse().unwrap_or(5432),
        database: tail.split('?').next().unwrap_or("postgres").into(),
        user: user.into(),
        password: password.into(),
        save_password: false,
        password_store: None,
        // RasterizedDB refuses cleartext by default; a server without TLS is
        // reached all the same.
        tls: TlsMode::Prefer,
        transport: if url.starts_with("rdb://") { Transport::Native } else { Transport::Wire },
        login: if tail.contains("login=trust") { NativeLogin::Trust } else { NativeLogin::Password },
        verify_server: false,
        ca_file: String::new(),
    }
}

pub async fn connected(url: &str, flavor: Flavor) -> Studio {
    let form = profile(url, flavor);
    let session = rdb_studio::conn::connect(form.clone()).await.unwrap_or_else(|e| panic!("{url}: {e}"));
    let (mut studio, _) = Studio::new(None);
    studio.form = form;
    send(&mut studio, Message::Connected(Ok(session))).await;
    studio
}
