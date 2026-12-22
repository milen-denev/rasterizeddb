//! A client connection: startup, TLS, CancelRequest, authentication, then
//! the session (§4.9 G9, R8).

use std::future::Future;
use std::io;
use std::pin::Pin;
use std::rc::Rc;
use std::sync::atomic::Ordering;
use std::task::{Context, Poll};

use rasterizeddb_router::rshard::{AuthKeys, Request, Response};
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::net::TcpStream;

use crate::config::{AuthMode, UserRoutingMode};
use crate::core::Core;
use crate::hooks::Pin as UserPin;
use crate::pg::{self, MsgReader};
use crate::scram;
use crate::session::{Login, Session};

/// Catches a panic in one session so it ends that session alone (R8).
struct CatchUnwind<F>(Pin<Box<F>>);

impl<F: Future> Future for CatchUnwind<F> {
    type Output = Result<F::Output, ()>;
    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let f = &mut self.0;
        match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| f.as_mut().poll(cx))) {
            Ok(Poll::Ready(v)) => Poll::Ready(Ok(v)),
            Ok(Poll::Pending) => Poll::Pending,
            Err(_) => Poll::Ready(Err(())),
        }
    }
}

/// Serves one accepted connection to its end.
pub async fn handle(core: Rc<Core>, stream: TcpStream, shutdown: tokio::sync::watch::Receiver<bool>) {
    let _ = stream.set_nodelay(true);
    let shared = core.shared.clone();
    if shared.sessions.fetch_add(1, Ordering::AcqRel) >= shared.cfg.max_sessions {
        shared.sessions.fetch_sub(1, Ordering::AcqRel);
        let mut s = stream;
        let mut out = Vec::new();
        pg::error(&mut out, "FATAL", "53300", "sorry, too many clients already");
        let _ = pg::write_all(&mut s, &out).await;
        return;
    }
    core.counters.borrow_mut().sessions_opened += 1;
    if let Err(e) = startup(core.clone(), stream, shutdown).await
        && e.kind() != io::ErrorKind::UnexpectedEof
    {
        log::debug!("connection ended: {e}");
    }
    core.counters.borrow_mut().sessions_closed += 1;
    shared.sessions.fetch_sub(1, Ordering::AcqRel);
}

async fn startup(core: Rc<Core>, mut stream: TcpStream, shutdown: tokio::sync::watch::Receiver<bool>) -> io::Result<()> {
    let peer_addr = stream.peer_addr().ok();
    let peer = peer_addr.map(|a| a.to_string()).unwrap_or_default();
    let mut reader = MsgReader::new(8 << 10, pg::MAX_LOGIN_MESSAGE);
    loop {
        let (code, rest) = reader.startup(&mut stream).await?;
        match code {
            pg::SSL_REQUEST => {
                #[cfg(feature = "tls")]
                if let Some(tls) = &core.shared.tls {
                    pg::write_all(&mut stream, b"S").await?;
                    // Bytes sent before the handshake would be read as if
                    // they had come over TLS (CVE-2021-23214's shape).
                    if !reader.is_empty() {
                        return Err(pg::protocol("data received before the TLS handshake"));
                    }
                    // The channel binding names the certificate the handshake
                    // used: one that straddled a renewal cannot tell which, and
                    // is ended for the client to connect again.
                    let (generation, end_point) = (tls.cert.generation(), tls.cert.end_point());
                    let tls_stream = tls.acceptor.accept(stream).await?;
                    if tls.cert.generation() != generation {
                        return Err(pg::protocol("the server certificate was renewed during the handshake; connect again"));
                    }
                    let mut s = tls_stream;
                    return after_tls(core, &mut s, Some(end_point), shutdown, peer, peer_addr).await;
                }
                pg::write_all(&mut stream, b"N").await?;
            }
            pg::GSSENC_REQUEST => pg::write_all(&mut stream, b"N").await?,
            pg::CANCEL_REQUEST => {
                cancel(&core, &rest).await;
                return Ok(());
            }
            pg::PROTOCOL_3 => return login(core, &mut stream, reader, rest, None, shutdown, peer, peer_addr).await,
            other => {
                let mut out = Vec::new();
                pg::error(&mut out, "FATAL", "08P01", &format!("unsupported frontend protocol {}.{}", other >> 16, other & 0xFFFF));
                pg::write_all(&mut stream, &out).await?;
                return Ok(());
            }
        }
    }
}

#[cfg(feature = "tls")]
async fn after_tls<S: AsyncRead + AsyncWrite + Unpin>(
    core: Rc<Core>,
    s: &mut S,
    cbind: Option<[u8; 32]>,
    shutdown: tokio::sync::watch::Receiver<bool>,
    peer: String,
    peer_addr: Option<std::net::SocketAddr>,
) -> io::Result<()> {
    let mut reader = MsgReader::new(8 << 10, pg::MAX_LOGIN_MESSAGE);
    loop {
        let (code, rest) = reader.startup(s).await?;
        match code {
            pg::PROTOCOL_3 => return login(core, s, reader, rest, cbind, shutdown, peer.clone(), peer_addr).await,
            pg::GSSENC_REQUEST | pg::SSL_REQUEST => pg::write_all(s, b"N").await?,
            // Encrypted as the session is: libpq since PostgreSQL 17, tokio-postgres.
            pg::CANCEL_REQUEST => {
                cancel(&core, &rest).await;
                return Ok(());
            }
            _ => return Err(pg::protocol("unexpected startup packet after TLS")),
        }
    }
}

/// A CancelRequest: every shard running a statement for that session is
/// asked to cancel it (B1a.7). `rest` is the request after its code.
async fn cancel(core: &Core, rest: &[u8]) {
    let word = |at: usize| rest.get(at..at + 4).map(|b| i32::from_be_bytes([b[0], b[1], b[2], b[3]]));
    let (Some(pid), Some(secret)) = (word(0), word(4)) else { return };
    for (shard, key) in core.shared.cancels.targets((pid, secret)) {
        if let Ok(link) = core.link(shard) {
            let _ = link.call(core, &Request::Cancel { backend_key: key }.encode()).await;
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn login<S: AsyncRead + AsyncWrite + Unpin>(
    core: Rc<Core>,
    s: &mut S,
    mut reader: MsgReader,
    rest: Vec<u8>,
    cbind: Option<[u8; 32]>,
    shutdown: tokio::sync::watch::Receiver<bool>,
    peer: String,
    peer_addr: Option<std::net::SocketAddr>,
) -> io::Result<()> {
    let shared = core.shared.clone();
    let mut out = Vec::new();
    if shared.draining.load(Ordering::Relaxed) {
        pg::error(&mut out, "FATAL", "57P03", "the gateway is shutting down");
        return pg::write_all(s, &out).await;
    }
    let all = pg::startup_params(&rest);
    let get = |k: &str| all.iter().find(|(n, _)| n == k).map(|(_, v)| v.clone());
    let Some(role) = get("user") else {
        pg::error(&mut out, "FATAL", "28000", "no PostgreSQL user name specified in startup packet");
        return pg::write_all(s, &out).await;
    };
    let database = get("database").unwrap_or_else(|| role.clone());
    // The firewall, as soon as the database is named: before any password
    // exchange or shard contact, worded the same whether or not it exists.
    #[cfg(feature = "firewall")]
    let firewall = {
        let fw = crate::firewall::global();
        let rx = fw.subscribe();
        let ip = peer_addr.map(|a| a.ip());
        if !fw.admit(&database, ip, "PostgreSQL") {
            pg::error(&mut out, "FATAL", "28000", &crate::firewall::refusal(&database));
            return pg::write_all(s, &out).await;
        }
        Some((rx, ip))
    };
    #[cfg(not(feature = "firewall"))]
    let _ = peer_addr;
    if get("replication").is_some_and(|v| v != "false" && v != "0") {
        pg::error(&mut out, "FATAL", "0A000", "replication connections are not supported through the gateway");
        return pg::write_all(s, &out).await;
    }

    // A login pinned to its shard (G11) proves itself against that shard's
    // roles: its database may live nowhere else. The pin is acted on (a
    // refusal included) only after the proof.
    let keys_from = match shared.cfg.user_routing {
        UserRoutingMode::Off => KeysFrom::Home,
        _ => match shared.hooks.user_routing.pin(&database, &role) {
            UserPin::Shard(id) | UserPin::Paused(id) => KeysFrom::Shard(id),
            // A refused role's shard is not known here: its keys are looked
            // for on every shard, so a right password hears the refusal and
            // not "password authentication failed".
            UserPin::Refuse(_) => KeysFrom::AnyShard,
            UserPin::None => KeysFrom::Home,
        },
    };
    if shared.cfg.auth == AuthMode::Scram {
        match authenticate(&core, s, &mut reader, &database, &role, cbind.as_ref(), keys_from).await? {
            Ok(()) => {}
            Err(msg) => {
                core.counters.borrow_mut().auth_failures += 1;
                pg::error(&mut out, "FATAL", if msg.starts_with("08006") { "08006" } else { "28P01" }, &msg);
                return pg::write_all(s, &out).await;
            }
        }
    }
    pg::put(&mut out, b'R', &0i32.to_be_bytes());

    // G11: the login's shard, once, and its route's handle: an edit of
    // that route (and of no other) ends the session once it is idle. A
    // paused route's login waits for it to open, on its shard or another;
    // the watch is taken before the pin is read, so an edit between the two
    // is seen at once.
    let mut route = None;
    let pinned = match shared.cfg.user_routing {
        UserRoutingMode::Off => None,
        mode => {
            let deadline = std::time::Instant::now() + shared.cfg.route_pause_wait;
            loop {
                let watch = shared.hooks.user_routing.watch(&database, &role);
                let seen = watch.as_ref().map(|w| w.subscribe());
                match shared.hooks.user_routing.pin(&database, &role) {
                    UserPin::Shard(id) => {
                        route = watch.zip(seen);
                        break Some(id);
                    }
                    UserPin::Paused(_) if std::time::Instant::now() < deadline => {
                        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
                    }
                    UserPin::Paused(_) => {
                        pg::error(&mut out, "FATAL", "57P03", &format!("database \"{database}\" is being moved or edited by the operator; retry shortly"));
                        return pg::write_all(s, &out).await;
                    }
                    UserPin::Refuse(m) => {
                        pg::error(&mut out, "FATAL", "28000", &m);
                        return pg::write_all(s, &out).await;
                    }
                    UserPin::None if mode == UserRoutingMode::Require => {
                        pg::error(&mut out, "FATAL", "28000", &format!("role \"{role}\" is not mapped to a shard on this gateway"));
                        return pg::write_all(s, &out).await;
                    }
                    UserPin::None => break None,
                }
            }
        }
    };

    // The database's fair share of this gateway (limits.rs): counted only
    // once the login is proven, so a client that cannot log in takes no
    // slot. The slot goes with the session, however it ends.
    let slot = match shared.hooks.limits.of(&database).session() {
        Ok(slot) => slot,
        Err(()) => {
            out.clear();
            pg::error(&mut out, "FATAL", "53300", &crate::limits::too_many_sessions(&database));
            return pg::write_all(s, &out).await;
        }
    };

    for (k, v) in [
        ("server_version", shared.cfg.server_version.as_str()),
        ("server_encoding", "UTF8"),
        ("client_encoding", get("client_encoding").as_deref().unwrap_or("UTF8")),
        ("DateStyle", "ISO, MDY"),
        ("IntervalStyle", "postgres"),
        ("TimeZone", get("TimeZone").as_deref().unwrap_or("UTC")),
        ("integer_datetimes", "on"),
        ("standard_conforming_strings", "on"),
        ("is_superuser", "off"),
        ("session_authorization", role.as_str()),
        ("application_name", get("application_name").as_deref().unwrap_or("")),
    ] {
        pg::parameter_status(&mut out, k, v);
    }
    let key_bytes = scram::random_bytes::<8>();
    let pid = i32::from_be_bytes(key_bytes[0..4].try_into().unwrap()) & 0x7FFF_FFFF;
    let secret = i32::from_be_bytes(key_bytes[4..8].try_into().unwrap());
    let mut kd = pid.to_be_bytes().to_vec();
    kd.extend_from_slice(&secret.to_be_bytes());
    pg::put(&mut out, b'K', &kd);
    pg::ready(&mut out, b'I');
    pg::write_all(s, &out).await?;

    let cancel = shared.cancels.register((pid, secret));
    let params: Vec<(String, String)> =
        all.into_iter().filter(|(k, _)| k != "user" && k != "database").collect();
    let application = params.iter().find(|(k, _)| k == "application_name").map(|(_, v)| v.clone()).unwrap_or_default();
    let client = crate::hooks::ClientInfo { session: pid, database: database.clone(), role: role.clone(), address: peer, application };
    let mut session = Session::new(
        core.clone(),
        Login {
            database,
            role,
            params,
            pinned,
            cancel,
            route,
            #[cfg(feature = "firewall")]
            firewall,
            slot,
        },
    );
    session.client = client;
    let result = CatchUnwind(Box::pin(session.serve(s, &mut reader, shutdown))).await;
    shared.cancels.remove((pid, secret));
    match result {
        Ok(r) => r,
        Err(()) => {
            core.counters.borrow_mut().panics += 1;
            log::error!("a session panicked; it alone was ended");
            let mut out = Vec::new();
            pg::error(&mut out, "FATAL", "XX000", "internal error in the gateway; the session was ended");
            let _ = pg::write_all(s, &out).await;
            Ok(())
        }
    }
}

/// SCRAM-SHA-256 against the role's keys. `Ok(Err(msg))` is a failed
/// login, already counted by the caller; `Err` is the connection failing.
async fn authenticate<S: AsyncRead + AsyncWrite + Unpin>(
    core: &Core,
    s: &mut S,
    reader: &mut MsgReader,
    database: &str,
    role: &str,
    cbind: Option<&[u8; 32]>,
    keys_from: KeysFrom,
) -> io::Result<Result<(), String>> {
    let shared = &core.shared;
    let keys = match shared.auth.get(database, role) {
        Some(k) => k,
        None => match fetch_keys(core, database, role, keys_from).await {
            Ok(k) => {
                shared.auth.put(database, role, k.clone());
                k
            }
            Err(e) => return Ok(Err(format!("08006: the home shard cannot be reached to authenticate: {e}"))),
        },
    };
    let verifier = if keys.found && keys.can_login {
        scram::Verifier {
            iterations: keys.iterations,
            salt: keys.salt.clone(),
            stored_key: keys.stored_key,
            server_key: keys.server_key,
            real: true,
        }
    } else {
        scram::Verifier::fake(role, &shared.secret)
    };

    // AuthenticationSASL: the mechanisms, -PLUS first over TLS.
    let mut body = 10i32.to_be_bytes().to_vec();
    if cbind.is_some() {
        body.extend_from_slice(scram::MECHANISM_PLUS.as_bytes());
        body.push(0);
    }
    body.extend_from_slice(scram::MECHANISM.as_bytes());
    body.extend_from_slice(&[0, 0]);
    let mut out = Vec::new();
    pg::put(&mut out, b'R', &body);
    pg::write_all(s, &out).await?;

    let (t, m) = reader.next(s).await?;
    if t != b'p' {
        return Ok(Err("expected a SASLInitialResponse".into()));
    }
    let b = pg::body(m);
    let Some((mech, rest)) = pg::cstr(b) else { return Ok(Err("malformed SASLInitialResponse".into())) };
    let mech = mech.to_string();
    let len = rest.get(0..4).map(|l| i32::from_be_bytes(l.try_into().unwrap())).unwrap_or(-1);
    if len < 0 || rest.len() < 4 + len as usize {
        return Ok(Err("malformed SASLInitialResponse".into()));
    }
    let Ok(client_first) = std::str::from_utf8(&rest[4..4 + len as usize]).map(str::to_string) else {
        return Ok(Err("SCRAM message is not UTF-8".into()));
    };
    let (ex, server_first) = match scram::server_first(&mech, &client_first, &verifier, cbind, &scram::nonce()) {
        Ok(v) => v,
        Err(e) => return Ok(Err(e)),
    };
    let mut body = 11i32.to_be_bytes().to_vec();
    body.extend_from_slice(server_first.as_bytes());
    out.clear();
    pg::put(&mut out, b'R', &body);
    pg::write_all(s, &out).await?;

    let (t, m) = reader.next(s).await?;
    if t != b'p' {
        return Ok(Err("expected a SASLResponse".into()));
    }
    let Ok(client_final) = std::str::from_utf8(pg::body(m)).map(str::to_string) else {
        return Ok(Err("SCRAM message is not UTF-8".into()));
    };
    match scram::server_final(&ex, &client_final, &verifier, cbind) {
        Ok(server_final) => {
            let mut body = 12i32.to_be_bytes().to_vec();
            body.extend_from_slice(server_final.as_bytes());
            out.clear();
            pg::put(&mut out, b'R', &body);
            pg::write_all(s, &out).await?;
            Ok(Ok(()))
        }
        Err(_) => {
            // A cached key may be stale: the next attempt fetches afresh.
            shared.auth.forget(database, role);
            Ok(Err(format!("password authentication failed for user \"{role}\"")))
        }
    }
}

/// Where a login's keys are read.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum KeysFrom {
    /// The home shard's roles.
    Home,
    /// The shard the login is pinned to.
    Shard(u32),
    /// The first shard, home first, that has the role (a refused pin).
    AnyShard,
}

async fn fetch_keys(core: &Core, database: &str, role: &str, from: KeysFrom) -> Result<AuthKeys, String> {
    let map = core.map();
    let home = core.shared.home(&map);
    match from {
        KeysFrom::Home => fetch_keys_on(core, database, role, home).await,
        KeysFrom::Shard(id) => fetch_keys_on(core, database, role, id).await,
        KeysFrom::AnyShard => {
            let mut order: Vec<u32> = map.shards().iter().map(|s| s.id).filter(|&id| id != home).collect();
            order.insert(0, home);
            let mut last = None;
            for id in order {
                match fetch_keys_on(core, database, role, id).await {
                    Ok(k) if k.found => return Ok(k),
                    other => last = Some(other),
                }
            }
            last.unwrap_or_else(|| Err("the map has no shards".to_string()))
        }
    }
}

async fn fetch_keys_on(core: &Core, database: &str, role: &str, home: u32) -> Result<AuthKeys, String> {
    let link = core.link(home)?;
    let req = Request::AuthFetch { database: database.to_string(), role: role.to_string() }.encode();
    match link.call(core, &req).await {
        Ok(Response::AuthKeys(k)) => Ok(k),
        Ok(Response::Refused(r)) => Err(format!("{} {}", r.sqlstate_str(), r.message)),
        Ok(other) => Err(format!("unexpected reply kind {:#04x} to AuthFetch", other.kind())),
        Err(e) => Err(format!("{e:?}")),
    }
}

#[cfg(all(test, feature = "firewall"))]
mod firewall_tests {
    use std::sync::Arc;
    use std::time::Duration;

    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    use crate::config::{AuthMode, Config};
    use crate::firewall::{self, Rule};

    fn startup(user: &str, database: &str) -> Vec<u8> {
        let mut body = 196608i32.to_be_bytes().to_vec();
        for (k, v) in [("user", user), ("database", database)] {
            body.extend_from_slice(k.as_bytes());
            body.push(0);
            body.extend_from_slice(v.as_bytes());
            body.push(0);
        }
        body.push(0);
        let mut m = ((body.len() + 4) as i32).to_be_bytes().to_vec();
        m.extend_from_slice(&body);
        m
    }

    /// One backend message: its type and body.
    async fn message(c: &mut tokio::net::TcpStream) -> Option<(u8, Vec<u8>)> {
        let t = c.read_u8().await.ok()?;
        let len = c.read_i32().await.ok()? as usize;
        let mut b = vec![0; len.saturating_sub(4)];
        c.read_exact(&mut b).await.ok()?;
        Some((t, b))
    }

    /// An ErrorResponse's SQLSTATE and message.
    fn fields(b: &[u8]) -> (String, String) {
        let (mut code, mut msg) = (String::new(), String::new());
        for f in b.split(|&x| x == 0).filter(|f| !f.is_empty()) {
            let v = String::from_utf8_lossy(&f[1..]).to_string();
            match f[0] {
                b'C' => code = v,
                b'M' => msg = v,
                _ => {}
            }
        }
        (code, msg)
    }

    /// A gateway core on loopback (its map's one shard unreachable), the
    /// test run against its address.
    fn with_gateway<F: std::future::Future<Output = ()>>(auth: AuthMode, test: impl FnOnce(std::net::SocketAddr) -> F) {
        let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        let local = tokio::task::LocalSet::new();
        local.block_on(&rt, async move {
            let mut cfg = Config::default();
            cfg.auth = auth;
            let core = std::rc::Rc::new(crate::core::Core::new(0, Arc::new(crate::probe_shared(cfg))));
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            let (_stop_tx, stop_rx) = tokio::sync::watch::channel(false);
            tokio::task::spawn_local(async move {
                while let Ok((s, _)) = listener.accept().await {
                    tokio::task::spawn_local(super::handle(core.clone(), s, stop_rx.clone()));
                }
            });
            tokio::time::timeout(Duration::from_secs(20), test(addr)).await.expect("the test finished in time");
        });
    }

    fn rule(mode: &str, cidrs: &[&str]) -> Rule {
        Rule::parse(mode, &cidrs.iter().map(|c| c.to_string()).collect::<Vec<_>>(), 0).unwrap()
    }

    #[test]
    fn a_refused_pg_login_hears_28000_before_any_authentication() {
        let fw = firewall::test_loaded();
        fw.set("fw_pg_refused", rule("allow", &["10.0.0.0/8"]));
        fw.set("fw_pg_empty", rule("allow", &[]));
        fw.set("fw_pg_denied", rule("deny", &["127.0.0.0/8"]));
        fw.set("fw_pg_v6_only", rule("deny", &["::/0"]));
        with_gateway(AuthMode::Scram, |addr| async move {
            for db in ["fw_pg_refused", "fw_pg_empty", "fw_pg_denied", "fw_pg_no_such_db_but_listed"] {
                if db == "fw_pg_no_such_db_but_listed" {
                    fw.set(db, rule("allow", &["192.0.2.1"]));
                }
                let mut c = tokio::net::TcpStream::connect(addr).await.unwrap();
                c.write_all(&startup("alice", db)).await.unwrap();
                let (t, b) = message(&mut c).await.expect("a reply");
                assert_eq!(t, b'E', "{db}: refused with an error, not an authentication request ({})", t as char);
                let (code, msg) = fields(&b);
                assert_eq!(code, "28000", "{db}: {msg}");
                assert_eq!(msg, format!("no access to database \"{db}\" from this address"));
                assert!(message(&mut c).await.is_none(), "{db}: the connection closes after the refusal");
                assert_eq!(fw.refused(db), 1, "{db}: counted");
            }
            // Open databases go on to authentication: the shard's keys are
            // fetched (and, its one shard unreachable, that fails 08006),
            // not refused here. An IPv6-only deny leaves IPv4 clients in.
            for db in ["fw_pg_open", "fw_pg_v6_only"] {
                let mut c = tokio::net::TcpStream::connect(addr).await.unwrap();
                c.write_all(&startup("alice", db)).await.unwrap();
                let (t, b) = message(&mut c).await.expect("a reply");
                let (code, msg) = fields(&b);
                assert!(t != b'E' || code != "28000", "{db} is not refused by the firewall: {code} {msg}");
                assert_eq!(fw.refused(db), 0);
            }
        });
    }

    #[test]
    fn an_open_pg_session_is_closed_when_a_rule_refuses_it() {
        let fw = firewall::test_loaded();
        fw.set("fw_pg_live", rule("allow", &["127.0.0.1"]));
        with_gateway(AuthMode::Trust, |addr| async move {
            let mut c = tokio::net::TcpStream::connect(addr).await.unwrap();
            c.write_all(&startup("alice", "fw_pg_live")).await.unwrap();
            loop {
                let (t, _) = message(&mut c).await.expect("the login's replies");
                if t == b'Z' {
                    break;
                }
                assert_ne!(t, b'E', "admitted");
            }
            // Another database's change leaves it open.
            fw.set("fw_pg_live_other", rule("deny", &["127.0.0.1"]));
            assert!(tokio::time::timeout(Duration::from_millis(200), message(&mut c)).await.is_err(), "still open");
            fw.set("fw_pg_live", rule("deny", &["127.0.0.0/8"]));
            let (t, b) = tokio::time::timeout(Duration::from_secs(5), message(&mut c)).await.expect("closed at once").expect("a FATAL");
            assert_eq!(t, b'E');
            let (code, msg) = fields(&b);
            assert_eq!(code, "28000", "{msg}");
            assert!(msg.contains("no access to database \"fw_pg_live\""), "{msg}");
            assert!(message(&mut c).await.is_none(), "and the connection closes");
        });
    }
}
