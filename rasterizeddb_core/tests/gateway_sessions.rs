//! A shard's sessions of a gateway's clients, for databases with limits of
//! their own (a tenancy policy is installed): who is refused is told as its
//! session is opened, with the code PostgreSQL has for it, and a limit the
//! operator changes counts from then on.
//!
//! In a file of its own because a policy is installed once per process. The
//! test is the gateway: it speaks rshard over a link of its own.

#![recursion_limit = "256"]
#![cfg(feature = "sharding")]

use std::path::Path;
use std::sync::atomic::{AtomicU32, AtomicU64, Ordering};
use std::time::Duration;

use rasterizeddb_core::auth::{AuthMethod, Role, build_scram_verifier, ensure_role_catalogue};
use rasterizeddb_core::core::database::catalog::DatabaseCatalog;
use rasterizeddb_core::core::policy_hooks::{PlacementPolicy, SessionContext, TenancyPolicy, TenantLimits, install_placement, install_tenancy};
use rasterizeddb_core::core::rql::{executor, lexer_s1::recognize_query_purpose};
use rasterizeddb_core::core::shard::{map_state, rshard};
use rasterizeddb_router::rshard::{Request, Response};
use rasterizeddb_router::shard_map::ShardMap;
use rasterizeddb_router::{ShardInfo, rshard as wire};
use rastcp::client::TcpClientBuilder;
use rastcp::mux::MuxClient;
use rastcp::tls::{ClientIdentity, Trust, fingerprint, format_fingerprint, load_certificates};

/// What `shop` may have; the operator changes it.
static CONNECTIONS: AtomicU32 = AtomicU32::new(1);
static STATEMENT_MS: AtomicU64 = AtomicU64::new(60_000);

struct Limited;

impl TenancyPolicy for Limited {
    fn is_process_admin(&self, ctx: &SessionContext<'_>) -> bool {
        ctx.superuser && ctx.database == "postgres"
    }
    fn limits(&self, database: &str) -> TenantLimits {
        match database {
            "shop" => TenantLimits {
                max_connections: Some(CONNECTIONS.load(Ordering::Relaxed)),
                statement_timeout_ms: Some(STATEMENT_MS.load(Ordering::Relaxed)),
                ..TenantLimits::default()
            },
            _ => TenantLimits::default(),
        }
    }
}

/// Every role is placed on this shard.
struct Hosted;

impl PlacementPolicy for Hosted {
    fn hosts_pinned_role(&self, _database: &str, _role: &str) -> bool {
        true
    }
}

struct Gateway {
    link: MuxClient,
    epoch: u64,
}

impl Gateway {
    async fn ask(&self, req: Request) -> Response {
        Response::decode(&self.link.send(&req.encode()).await.expect("an answer")).expect("a response")
    }

    /// `Ok`, or the refusal's SQLSTATE.
    async fn done(&self, req: Request) -> Result<(), String> {
        match self.ask(req).await {
            Response::Done | Response::SessionOpened { .. } | Response::Closed { .. } => Ok(()),
            Response::Refused(r) => Err(r.sqlstate_str().to_string()),
            other => panic!("answered with kind {:#04x}", other.kind()),
        }
    }

    async fn open(&self, session: u64, role: &str) -> Result<(), String> {
        self.done(Request::OpenSession { session, database: "shop".into(), role: role.into(), params: Vec::new(), gateway: "g".into(), pinned: true }).await
    }

    async fn open_native(&self, session: u64) -> Result<(), String> {
        self.done(Request::NativeOpen { session, database: "shop".into(), role: "clerk".into(), pinned: true, multiplexed: true }).await
    }

    async fn close(&self, session: u64) {
        self.done(Request::CloseSession { session }).await.expect("closed");
    }

    /// Its next client is there: a reservation of nothing.
    async fn next_client(&self, session: u64) -> Result<(), String> {
        self.done(Request::Reserve { session, bytes: 0 }).await
    }

    /// The SQLSTATE of the error `sql` ends with, if it does.
    async fn query(&self, session: u64, sql: &str) -> Option<String> {
        let mut msg = vec![b'Q'];
        msg.extend_from_slice(&((sql.len() + 5) as i32).to_be_bytes());
        msg.extend_from_slice(sql.as_bytes());
        msg.push(0);
        let mut req = Vec::new();
        Request::encode_pg(&mut req, session, self.epoch, &msg);
        let reply = self.link.send(&req).await.expect("an answer");
        let Ok(Response::PgReply { more: false, bytes, .. }) = Response::decode(&reply) else { panic!("{sql}: not one reply") };
        let mut at = 0;
        while at + 5 <= bytes.len() {
            let end = at + 1 + i32::from_be_bytes(bytes[at + 1..at + 5].try_into().unwrap()) as usize;
            if bytes[at] == b'E' {
                let fields = bytes[at + 5..end].split(|b| *b == 0);
                return fields.filter(|f| f.first() == Some(&b'C')).map(|f| String::from_utf8_lossy(&f[1..]).into_owned()).next();
            }
            at = end;
        }
        None
    }
}

/// A certificate and its key, in files.
fn certificate(dir: &Path, name: &str) -> (String, String) {
    let key = rcgen::KeyPair::generate().unwrap();
    let cert = rcgen::CertificateParams::new(vec!["localhost".to_string()]).unwrap().self_signed(&key).unwrap();
    let path = |end: &str| dir.join(format!("{name}.{end}")).to_str().unwrap().to_string();
    std::fs::write(path("crt"), cert.pem()).unwrap();
    std::fs::write(path("key"), key.serialize_pem()).unwrap();
    (path("crt"), path("key"))
}

async fn scenario(dir: &Path) {
    let catalog = DatabaseCatalog::open(None, "postgres").await.expect("a catalogue");
    ensure_role_catalogue(&catalog.get("postgres").unwrap(), "root", Some("rootpw"), AuthMethod::ScramSha256).await.unwrap();
    let shop = catalog.create("shop").await.unwrap();
    for (name, is_superuser) in [("clerk", false), ("owner", true)] {
        let role = Role { name: name.to_string(), verifier: Some(build_scram_verifier("pw")), can_login: true, is_superuser };
        let answer = executor::execute(recognize_query_purpose(&role.insert_statement()).unwrap(), shop.clone()).await;
        assert_ne!(answer.first(), Some(&3), "{name}: {}", String::from_utf8_lossy(&answer));
    }

    let port = std::net::TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port();
    let addr = format!("127.0.0.1:{port}");
    let map = ShardMap::initial(7, vec![ShardInfo { id: 0, addr: addr.clone(), standbys: vec![] }]).unwrap();
    let hello = Request::Hello { cluster_id: 7, gateway: "g".into(), map_epoch: map.epoch(), map_digest: map.digest() };
    let epoch = map.epoch();
    map_state::install(map, 0, None);
    let ((cert, key), (own_cert, own_key)) = (certificate(dir, "shard"), certificate(dir, "gateway"));
    let pin = format_fingerprint(&fingerprint(&load_certificates(&own_cert).unwrap()[0]));
    let config = rshard::RshardConfig {
        addr: "127.0.0.1".into(),
        port,
        cert,
        key,
        gateway_ca: None,
        gateway_pins: vec![pin],
        peer_ca: None,
        peer_compression: None,
    };
    tokio::spawn(rshard::serve(catalog.clone(), config));
    let began = std::time::Instant::now();
    while tokio::net::TcpStream::connect(&addr).await.is_err() {
        assert!(began.elapsed() < Duration::from_secs(20), "the shard does not listen");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let link = TcpClientBuilder::new(&addr)
        .trust(Trust::AcceptAny)
        .identity(ClientIdentity::load(&own_cert, &own_key).unwrap())
        .build_multiplexed()
        .await
        .unwrap();
    let g = Gateway { link, epoch };
    assert!(matches!(g.ask(hello).await, Response::HelloOk { .. }));
    let full = || Err("53300".to_string());

    // One connection: the second client is refused, and has the place once
    // the first one's session is only kept for its next client.
    assert_eq!(g.open(1, "clerk").await, Ok(()));
    assert_eq!(g.query(1, "SELECT 1").await, None);
    assert_eq!(g.next_client(1).await, Ok(()), "it has its place");
    assert_eq!(g.open(2, "clerk").await, full());
    assert_eq!(g.done(Request::ResetSession { session: 1 }).await, Ok(()));
    assert_eq!(g.open(2, "clerk").await, Ok(()));
    // The kept session's next client is told before it sends anything.
    assert_eq!(g.next_client(1).await, full());
    g.close(2).await;
    assert_eq!(g.next_client(1).await, Ok(()));
    assert_eq!(g.open(3, "clerk").await, full(), "the place is taken again");
    let gone = String::from_utf8(wire::SESSION_GONE.to_vec()).unwrap();
    assert_eq!(g.next_client(99).await, Err(gone));

    // A changed limit counts for the next login, and ends nobody.
    CONNECTIONS.store(2, Ordering::Relaxed);
    assert_eq!(g.open(3, "clerk").await, Ok(()));
    CONNECTIONS.store(1, Ordering::Relaxed);
    assert_eq!((g.query(1, "SELECT 1").await, g.query(3, "SELECT 1").await), (None, None));
    assert_eq!(g.open(4, "clerk").await, full());
    g.close(3).await;
    assert_eq!(g.open(4, "clerk").await, full(), "one is still there");

    // And for the next statement of a session that is open.
    STATEMENT_MS.store(200, Ordering::Relaxed);
    assert_eq!(g.query(1, "SELECT pg_sleep(5)").await.as_deref(), Some("57014"));
    STATEMENT_MS.store(60_000, Ordering::Relaxed);
    assert_eq!(g.query(1, "SELECT pg_sleep(0.4)").await, None);

    // A native client is one of them, from its login on.
    assert_eq!(g.open_native(5).await, full());
    g.close(1).await;
    assert_eq!(g.open_native(5).await, Ok(()));
    assert_eq!(g.open(6, "clerk").await, full());
    g.close(5).await;
    assert_eq!(g.open(6, "clerk").await, Ok(()));

    // A role without CONNECT is told that, also as the next client of a
    // session from before.
    assert_eq!(g.done(Request::ResetSession { session: 6 }).await, Ok(()));
    assert_eq!(g.open(7, "owner").await, Ok(()));
    assert_eq!(g.query(7, "REVOKE CONNECT ON DATABASE shop FROM PUBLIC").await, None);
    let denied = || Err("42501".to_string());
    assert_eq!(g.open(8, "clerk").await, denied());
    assert_eq!(g.open_native(8).await, denied());
    assert_eq!(g.next_client(6).await, denied());
    assert_eq!(g.query(7, "GRANT CONNECT ON DATABASE shop TO clerk").await, None);
    assert_eq!(g.next_client(6).await, Ok(()));
}

#[test]
fn a_gateways_client_is_refused_as_its_session_is_opened() {
    let _ = rasterizeddb_core::MAX_PERMITS_THREADS.set(4);
    let _ = rasterizeddb_core::BATCH_SIZE.set(1024);
    install_tenancy(Box::new(Limited)).expect("the only policy of this process");
    install_placement(Box::new(Hosted)).expect("the only policy of this process");
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().to_path_buf();
    std::thread::Builder::new()
        .stack_size(32 * 1024 * 1024)
        .spawn(move || {
            let runtime = tokio::runtime::Builder::new_multi_thread()
                .worker_threads(4)
                .thread_stack_size(32 * 1024 * 1024)
                .enable_all()
                .build()
                .unwrap();
            runtime.block_on(async {
                tokio::time::timeout(Duration::from_secs(120), scenario(&path)).await.expect("the test wedged")
            });
            runtime.shutdown_timeout(Duration::from_secs(2));
        })
        .unwrap()
        .join()
        .unwrap();
}
