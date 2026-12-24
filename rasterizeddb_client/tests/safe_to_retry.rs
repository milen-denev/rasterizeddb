//! What a failure says about whether the statement can be run again, against
//! an in-process rastcp server that answers as a gateway does.

use std::net::TcpListener;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use rastcp::server::TcpServerBuilder;
use rasterizeddb_client::{Client, Error, Executor, Options};

const NOTICES_SETUP: &[u8] = b"\x01NOTICES;";

/// `ParameterStatus rdb.refusals = exact`, then ReadyForQuery, as the
/// simple-form answer to the request for notices.
const EXACT: &[u8] = b"\x04S\0\0\0\x17rdb.refusals\0exact\0Z\0\0\0\x05I";
const NOTHING_SAID: &[u8] = b"\x04Z\0\0\0\x05I";

struct Gateway {
    addr: String,
    /// How many statements it is still to refuse with `57P03`.
    refuse: Arc<AtomicUsize>,
    /// The UPDATEs that arrived.
    updates: Arc<AtomicUsize>,
}

async fn gateway(exact: bool) -> Gateway {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = format!("127.0.0.1:{}", listener.local_addr().unwrap().port());
    let refuse = Arc::new(AtomicUsize::new(0));
    let updates = Arc::new(AtomicUsize::new(0));
    let server = TcpServerBuilder::from_listener(listener)
        .unwrap()
        .build()
        .await
        .unwrap();
    let (left, seen) = (refuse.clone(), updates.clone());
    tokio::spawn(async move {
        server
            .run(move |request| {
                let answer = if request == NOTICES_SETUP {
                    if exact { EXACT.to_vec() } else { NOTHING_SAID.to_vec() }
                } else if request.starts_with(b"UPDATE") {
                    seen.fetch_add(1, Ordering::SeqCst);
                    let refused = left
                        .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |n| n.checked_sub(1))
                        .is_ok();
                    if refused {
                        b"\x0357P03: the shard is being replaced".to_vec()
                    } else {
                        vec![0]
                    }
                } else {
                    vec![0]
                };
                async move { answer }
            })
            .await
            .unwrap();
    });
    Gateway { addr, refuse, updates }
}

fn options() -> Options {
    Options {
        connections: 1,
        timeout: Some(Duration::from_secs(10)),
        ..Options::default()
    }
}

async fn bounded<F: std::future::Future<Output = ()>>(f: F) {
    tokio::time::timeout(Duration::from_secs(60), f)
        .await
        .expect("the test did not finish within 60 s")
}

/// Catches a `57P03` of a gateway before 1.2.10, which may stand for a
/// statement that ran, being run a second time.
#[tokio::test(flavor = "multi_thread")]
async fn not_now_is_safe_only_from_a_gateway_that_promises_it() {
    bounded(async {
        for exact in [true, false] {
            let gateway = gateway(exact).await;
            let client = Client::connect(&gateway.addr, options()).await.unwrap();
            gateway.refuse.store(1, Ordering::SeqCst);
            let refused = client.run("UPDATE t SET a = 1").await.expect_err("refused");
            assert_eq!(refused.sqlstate(), Some("57P03"), "{refused}");
            assert_eq!(refused.is_safe_to_retry(), exact, "{refused:?}");
            assert_eq!(matches!(refused, Error::Refused(_)), exact, "{refused:?}");
            assert_eq!(gateway.updates.load(Ordering::SeqCst), 1, "the client does not repeat it");
        }
    })
    .await
}

/// A transaction refused before its COMMIT is run again as a whole, whatever
/// the gateway promises about a statement.
#[tokio::test(flavor = "multi_thread")]
async fn a_transaction_refused_before_its_commit_is_run_again() {
    bounded(async {
        let gateway = gateway(false).await;
        let client = Client::connect(&gateway.addr, options()).await.unwrap();
        gateway.refuse.store(1, Ordering::SeqCst);
        let first = Arc::new(AtomicBool::new(true));
        client
            .transaction(|tx| {
                let first = first.clone();
                Box::pin(async move {
                    let result = tx.run("UPDATE t SET a = 1").await;
                    assert_eq!(result.is_err(), first.swap(false, Ordering::SeqCst));
                    result.map(|_| ())
                })
            })
            .await
            .expect("the second run commits");
        assert_eq!(gateway.updates.load(Ordering::SeqCst), 2);
    })
    .await
}

#[tokio::test(flavor = "multi_thread")]
async fn a_connection_that_cannot_be_opened_has_run_nothing() {
    bounded(async {
        // Bound and dropped: nobody listens there.
        let port = TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port();
        let Err(error) = Client::connect(&format!("127.0.0.1:{port}"), options()).await else {
            panic!("connected to nobody");
        };
        assert!(matches!(error, Error::NotSent(_)), "{error:?}");
        assert!(error.is_safe_to_retry() && error.is_transport(), "{error}");
    })
    .await
}
