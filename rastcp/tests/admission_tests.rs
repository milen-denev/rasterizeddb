//! `TcpServerBuilder::admission`: who may begin a connection, and until when
//! its place is held.

use std::pin::Pin;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use rastcp::client::TcpClientBuilder;
use rastcp::net::Peer;
use rastcp::server::{Admission, Admitted, TcpServerBuilder};
use rastcp::tls::Trust;
use tokio::io::AsyncReadExt;
use tokio::net::TcpStream;
use tokio::sync::Notify;

/// Room for one connection that has not logged in.
#[derive(Default)]
struct One {
    held: Arc<AtomicUsize>,
    end: Mutex<Arc<Notify>>,
}

struct Place(Arc<AtomicUsize>, Arc<Notify>);

impl Drop for Place {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}

impl Admitted for Place {
    fn ended(&self) -> Pin<Box<dyn Future<Output = ()> + Send + '_>> {
        Box::pin(self.1.notified())
    }
}

impl Admission for One {
    fn admit(&self, peer: Peer) -> Option<Box<dyn Admitted>> {
        assert!(peer.socket_addr().is_some());
        if self.held.load(Ordering::SeqCst) > 0 {
            return None;
        }
        self.held.fetch_add(1, Ordering::SeqCst);
        let end: Arc<Notify> = Arc::default();
        *self.end.lock().unwrap() = end.clone();
        Some(Box::new(Place(self.held.clone(), end)))
    }
}

/// Whether the server closes `stream` within `time`.
async fn closed(stream: &mut TcpStream, time: Duration) -> bool {
    matches!(tokio::time::timeout(time, stream.read(&mut [0; 1])).await, Ok(Ok(0) | Err(_)))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_place_is_held_until_the_login_and_can_be_taken_back() {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let one = Arc::new(One::default());
    let server = TcpServerBuilder::from_listener(listener).unwrap().admission(one.clone()).build().await.unwrap();
    tokio::spawn(async move { server.run(|request: Vec<u8>| async move { request }).await });
    let long = Duration::from_secs(5);

    // One that says nothing holds the place, and the next is closed at once.
    let mut silent = TcpStream::connect(&addr).await.unwrap();
    let mut next = TcpStream::connect(&addr).await.unwrap();
    assert!(closed(&mut next, long).await);
    assert!(!closed(&mut silent, Duration::from_millis(200)).await);

    // Its place is needed: it ends, long before the handshake timeout.
    let end = one.end.lock().unwrap().clone();
    end.notify_one();
    assert!(closed(&mut silent, long).await);

    // Who is logged in holds none, and stays.
    let mut clients = Vec::new();
    for _ in 0..3 {
        let given_back = async {
            while one.held.load(Ordering::SeqCst) > 0 {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        };
        tokio::time::timeout(long, given_back).await.expect("the place is given back");
        let client = TcpClientBuilder::new(&addr).trust(Trust::AcceptAny).build_multiplexed().await.unwrap();
        assert_eq!(client.send(b"hello").await.unwrap(), b"hello");
        clients.push(client);
    }
    for client in &clients {
        assert_eq!(client.send(b"again").await.unwrap(), b"again");
    }
}
