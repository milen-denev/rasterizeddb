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
use crate::login_keys::{self, KeysFrom};
use crate::pg::{self, MsgReader};
use crate::scram;
use crate::session::{Login, Session};
use crate::state::{LoggingIn, Logins};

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

/// What bounds a connection until it is logged in: its place among those
/// that are not (`Logins`), and when it has to be done
/// (`login_timeout_secs`, over everything from the accept on).
struct Gate {
    place: LoggingIn,
    due: Option<tokio::time::Instant>,
    /// Asks after the client's socket once TLS has the stream
    /// (`session::ClientWatch`).
    probe: Option<rastcp::peer::PeerProbe>,
}

/// A second handle on the client's socket, to ask whether it is still there.
fn probe_of(stream: &TcpStream) -> Option<rastcp::peer::PeerProbe> {
    #[cfg(unix)]
    {
        use std::os::fd::AsFd;
        rastcp::peer::PeerProbe::of(stream.as_fd())
    }
    #[cfg(not(unix))]
    {
        let _ = stream;
        None
    }
}

impl Gate {
    /// `io` with the client, while there is time for it, and until its place
    /// is needed for another (`Logins`).
    async fn within<T>(&self, io: impl Future<Output = io::Result<T>>) -> io::Result<T> {
        let _silent = self.place.silent();
        let timed = async {
            match self.due {
                None => io.await,
                Some(due) => tokio::time::timeout_at(due, io)
                    .await
                    .unwrap_or_else(|_| Err(io::Error::new(io::ErrorKind::TimedOut, "not logged in within login_timeout_secs"))),
            }
        };
        tokio::select! {
            biased;
            r = timed => r,
            _ = self.place.ended() => Err(io::Error::new(io::ErrorKind::TimedOut, "its place was given to another login")),
        }
    }

    /// The gateway's own work since `began`, a wait for a shard above all,
    /// does not count as the client's time.
    fn not_counting(&mut self, began: std::time::Instant) {
        self.due = self.due.map(|due| due + began.elapsed());
    }
}

/// Tells a client there is no room for it. Not waited for: one that does not
/// read would hold the place it was refused.
async fn too_many(mut stream: TcpStream) {
    let mut out = Vec::new();
    pg::error(&mut out, "FATAL", "53300", "sorry, too many clients already");
    let _ = tokio::time::timeout(std::time::Duration::from_secs(1), pg::write_all(&mut stream, &out)).await;
}

/// Serves one accepted connection to its end.
pub async fn handle(core: Rc<Core>, stream: TcpStream, shutdown: tokio::sync::watch::Receiver<bool>) {
    let _ = stream.set_nodelay(true);
    let shared = core.shared.clone();
    let due = (!shared.cfg.login_timeout.is_zero()).then(|| tokio::time::Instant::now() + shared.cfg.login_timeout);
    let Some(place) = Logins::enter(&shared, stream.peer_addr().ok().map(|a| a.ip())) else {
        return too_many(stream).await;
    };
    // `max_sessions` counts who is logged in: connections that are not have
    // a limit of their own, and cannot take the customers' places.
    if shared.sessions.fetch_add(1, Ordering::AcqRel) >= shared.cfg.max_sessions.saturating_add(shared.logins.among_sessions().saturating_sub(1)) {
        shared.sessions.fetch_sub(1, Ordering::AcqRel);
        return too_many(stream).await;
    }
    core.counters.borrow_mut().sessions_opened += 1;
    let gate = Gate { place, due, probe: probe_of(&stream) };
    if let Err(e) = startup(core.clone(), stream, shutdown, gate).await
        && e.kind() != io::ErrorKind::UnexpectedEof
    {
        log::debug!("connection ended: {e}");
    }
    core.counters.borrow_mut().sessions_closed += 1;
    shared.sessions.fetch_sub(1, Ordering::AcqRel);
}

async fn startup(core: Rc<Core>, mut stream: TcpStream, shutdown: tokio::sync::watch::Receiver<bool>, gate: Gate) -> io::Result<()> {
    let peer_addr = stream.peer_addr().ok();
    let peer = peer_addr.map(|a| a.to_string()).unwrap_or_default();
    let mut reader = MsgReader::new(8 << 10, pg::MAX_LOGIN_MESSAGE);
    loop {
        let (code, rest) = gate.within(reader.startup(&mut stream)).await?;
        match code {
            pg::SSL_REQUEST => {
                #[cfg(feature = "tls")]
                if let Some(tls) = &core.shared.tls {
                    gate.within(pg::write_all(&mut stream, b"S")).await?;
                    // Bytes sent before the handshake would be read as if
                    // they had come over TLS (CVE-2021-23214's shape).
                    if !reader.is_empty() {
                        return Err(pg::protocol("data received before the TLS handshake"));
                    }
                    // The channel binding names the certificate the handshake
                    // used: one that straddled a renewal cannot tell which, and
                    // is ended for the client to connect again.
                    let (generation, end_point) = (tls.cert.generation(), tls.cert.end_point());
                    let tls_stream = gate.within(tls.acceptor.accept(stream)).await?;
                    if tls.cert.generation() != generation {
                        return Err(pg::protocol("the server certificate was renewed during the handshake; connect again"));
                    }
                    let mut s = tls_stream;
                    return after_tls(core, &mut s, Some(end_point), shutdown, peer, peer_addr, gate).await;
                }
                gate.within(pg::write_all(&mut stream, b"N")).await?;
            }
            pg::GSSENC_REQUEST => gate.within(pg::write_all(&mut stream, b"N")).await?,
            pg::CANCEL_REQUEST => {
                cancel(&core, &rest).await;
                return Ok(());
            }
            pg::PROTOCOL_3 => return login(core, &mut stream, reader, rest, None, shutdown, peer, peer_addr, gate).await,
            other => {
                let mut out = Vec::new();
                pg::error(&mut out, "FATAL", "08P01", &format!("unsupported frontend protocol {}.{}", other >> 16, other & 0xFFFF));
                gate.within(pg::write_all(&mut stream, &out)).await?;
                return Ok(());
            }
        }
    }
}

#[cfg(feature = "tls")]
#[allow(clippy::too_many_arguments)]
async fn after_tls<S: AsyncRead + AsyncWrite + Unpin>(
    core: Rc<Core>,
    s: &mut S,
    cbind: Option<[u8; 32]>,
    shutdown: tokio::sync::watch::Receiver<bool>,
    peer: String,
    peer_addr: Option<std::net::SocketAddr>,
    gate: Gate,
) -> io::Result<()> {
    let mut reader = MsgReader::new(8 << 10, pg::MAX_LOGIN_MESSAGE);
    loop {
        let (code, rest) = gate.within(reader.startup(s)).await?;
        match code {
            pg::PROTOCOL_3 => return login(core, s, reader, rest, cbind, shutdown, peer.clone(), peer_addr, gate).await,
            pg::GSSENC_REQUEST | pg::SSL_REQUEST => gate.within(pg::write_all(s, b"N")).await?,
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
    let targets = core.shared.cancels.targets((pid, secret));
    // Perhaps a session's that stayed on the process this one took over from.
    #[cfg(feature = "config_api")]
    if targets.is_empty() {
        core.shared.drain.elsewhere.cancel((pid, secret));
    }
    for (shard, key) in targets {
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
    mut gate: Gate,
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
    if get("replication").is_some_and(|v| v != "false" && v != "0") {
        pg::error(&mut out, "FATAL", "0A000", "replication connections are not supported through the gateway");
        return pg::write_all(s, &out).await;
    }
    // The first answer is the same for every name, so it goes out before
    // any is looked up: its time says nothing about them.
    if shared.cfg.auth == AuthMode::Scram {
        gate.within(offer_scram(s, cbind.is_some())).await?;
    }
    // What the login is proven against is read after this: a drop of the
    // database from here on ends the session.
    let since = shared.ended.now();
    // The firewall. Only databases with a rule refuse anyone, so a refusal
    // said here would tell a stranger that this one exists: under SCRAM the
    // exchange goes on and ends as with a wrong password, whatever the
    // client proves.
    #[cfg(feature = "firewall")]
    let (firewall, admitted) = {
        let fw = crate::firewall::global();
        let rx = fw.subscribe();
        let ip = peer_addr.map(|a| a.ip());
        let admitted = fw.admit(&database, ip, "PostgreSQL");
        if !admitted && shared.cfg.auth != AuthMode::Scram {
            pg::error(&mut out, "FATAL", "28000", &crate::firewall::refusal(&database));
            return pg::write_all(s, &out).await;
        }
        (Some((rx, ip)), admitted)
    };
    #[cfg(not(feature = "firewall"))]
    let admitted = {
        let _ = peer_addr;
        true
    };

    let mut epoch = None;
    if shared.cfg.auth == AuthMode::Scram {
        match authenticate(&core, s, &mut reader, &database, &role, cbind.as_ref(), admitted, &mut gate).await? {
            Ok(proven) => epoch = shared.checks_identity().then_some(proven),
            Err(msg) => {
                core.counters.borrow_mut().auth_failures += 1;
                pg::error(&mut out, "FATAL", if msg.starts_with("08006") { "08006" } else { "28P01" }, &msg);
                return gate.within(pg::write_all(s, &out)).await;
            }
        }
    }
    // Logged in: a session from here on, if there is still a place for one.
    let probe = gate.probe.take();
    drop(gate);
    if shared.sessions.load(Ordering::Acquire) > shared.cfg.max_sessions.saturating_add(shared.logins.among_sessions()) {
        pg::error(&mut out, "FATAL", "53300", "sorry, too many clients already");
        return pg::write_all(s, &out).await;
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
    shared.count_elsewhere(&database).await;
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
        ("TimeZone", pg::startup_time_zone(&all).unwrap_or("UTC")),
        ("integer_datetimes", "on"),
        // (As a shard says at every login; a change is told by `strings`.)
        ("standard_conforming_strings", "on"),
        ("is_superuser", "off"),
        ("session_authorization", role.as_str()),
        ("application_name", get("application_name").as_deref().unwrap_or("")),
        pg::EXACT_REFUSALS,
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
            since,
            epoch,
        },
    );
    session.client = client;
    session.watch = crate::session::ClientWatch::new(probe);
    if let Some(shard) = pinned
        && let Some((code, message)) = Box::pin(session.open_at_login(shard)).await
    {
        if login_keys::ends_keys(&code) {
            shared.auth.forget(&session.login.database, &session.login.role);
        }
        shared.cancels.remove((pid, secret));
        out.clear();
        pg::error(&mut out, "FATAL", &code, &message);
        // Told first: a shard that does not answer holds up its close too.
        let told = pg::write_all(s, &out).await;
        let _ = tokio::time::timeout(std::time::Duration::from_secs(5), Box::pin(session.close_all())).await;
        return told;
    }
    if let Err(e) = pg::write_all(s, &out).await {
        Box::pin(session.close_all()).await;
        shared.cancels.remove((pid, secret));
        return Err(e);
    }
    let result = shared.drain.uncut(CatchUnwind(Box::pin(session.serve(s, &mut reader, shutdown)))).await;
    shared.cancels.remove((pid, secret));
    match result {
        // Closed as it is, a transaction with it: the gateway ends now, and
        // its links to the shards with it. The client is told, unless it is
        // in the middle of an answer.
        None => {
            if !session.writing {
                let mut out = Vec::new();
                pg::error(&mut out, "FATAL", "57P01", crate::drain::STOPPED);
                let _ = tokio::time::timeout(std::time::Duration::from_secs(1), pg::write_all(s, &out)).await;
            }
            Ok(())
        }
        Some(Ok(r)) => r,
        Some(Err(())) => {
            core.counters.borrow_mut().panics += 1;
            log::error!("a session panicked; it alone was ended");
            let mut out = Vec::new();
            pg::error(&mut out, "FATAL", "XX000", "internal error in the gateway; the session was ended");
            let _ = pg::write_all(s, &out).await;
            Ok(())
        }
    }
}

/// AuthenticationSASL: the mechanisms, -PLUS first over TLS.
async fn offer_scram<S: AsyncRead + AsyncWrite + Unpin>(s: &mut S, plus: bool) -> io::Result<()> {
    let mut body = 10i32.to_be_bytes().to_vec();
    if plus {
        body.extend_from_slice(scram::MECHANISM_PLUS.as_bytes());
        body.push(0);
    }
    body.extend_from_slice(scram::MECHANISM.as_bytes());
    body.extend_from_slice(&[0, 0]);
    let mut out = Vec::new();
    pg::put(&mut out, b'R', &body);
    pg::write_all(s, &out).await
}

/// SCRAM-SHA-256, offered already ([`offer_scram`]), against the role's
/// keys: their `role_epoch`. `Ok(Err(msg))` is a failed login, already
/// counted by the caller; `Err` is the connection failing. One that is not
/// `admitted` (the firewall) goes the same way with the same keys, and fails
/// whatever it proves.
#[allow(clippy::too_many_arguments)]
async fn authenticate<S: AsyncRead + AsyncWrite + Unpin>(
    core: &Core,
    s: &mut S,
    reader: &mut MsgReader,
    database: &str,
    role: &str,
    cbind: Option<&[u8; 32]>,
    admitted: bool,
    gate: &mut Gate,
) -> io::Result<Result<u64, String>> {
    let shared = &core.shared;
    let began = std::time::Instant::now();
    let from = KeysFrom::of(shared, &core.map(), database, role);
    let keys = from.read(shared, ask(core, &from)).await;
    gate.not_counting(began);
    // Read before a failure is told too: closing on a message that was not
    // read can cost the client the error.
    let (t, m) = gate.within(reader.next(s)).await?;
    let keys = match keys {
        Ok(k) => k,
        Err(e) => return Ok(Err(format!("08006: the home shard cannot be reached to authenticate: {e}"))),
    };
    let verifier = if keys.found && keys.can_login && !shared.cfg.hides_operator(database, role) {
        scram::Verifier {
            iterations: keys.iterations,
            salt: keys.salt.clone(),
            stored_key: keys.stored_key,
            server_key: keys.server_key,
            real: admitted,
        }
    } else {
        scram::Verifier::fake(database, role, &shared.salt_secret)
    };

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
    let mut out = Vec::new();
    pg::put(&mut out, b'R', &body);
    gate.within(pg::write_all(s, &out)).await?;

    let (t, m) = gate.within(reader.next(s)).await?;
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
            gate.within(pg::write_all(s, &out)).await?;
            Ok(Ok(keys.role_epoch))
        }
        Err(_) => {
            // A cached key may be stale: the next attempt fetches afresh.
            shared.auth.forget(database, role);
            Ok(Err(format!("password authentication failed for user \"{role}\"")))
        }
    }
}

/// What each of the shards `from` names answers.
async fn ask(core: &Core, from: &KeysFrom) -> Vec<Result<AuthKeys, String>> {
    let mut calls = Vec::with_capacity(from.shards.len());
    for &id in &from.shards {
        calls.push(fetch_keys_on(core, &from.ask, id));
    }
    login_keys::all(calls).await
}

async fn fetch_keys_on(core: &Core, req: &[u8], shard: u32) -> Result<AuthKeys, String> {
    let link = core.link(shard)?;
    match link.call(core, req).await {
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
    use crate::scram;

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

    fn with_gateway<F: std::future::Future<Output = ()>>(auth: AuthMode, test: impl FnOnce(std::net::SocketAddr) -> F) {
        let mut cfg = Config::default();
        cfg.auth = auth;
        with_gateway_of(cfg, |addr, _| test(addr));
    }

    /// A gateway core on loopback (its map's one shard unreachable), the
    /// test run against its address and state.
    fn with_gateway_of<F: std::future::Future<Output = ()>>(cfg: Config, test: impl FnOnce(std::net::SocketAddr, Arc<crate::state::Shared>) -> F) {
        with_gateway_on(crate::probe_shared(cfg), test);
    }

    fn with_gateway_on<F: std::future::Future<Output = ()>>(shared: crate::state::Shared, test: impl FnOnce(std::net::SocketAddr, Arc<crate::state::Shared>) -> F) {
        let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        let local = tokio::task::LocalSet::new();
        local.block_on(&rt, async move {
            let shared = Arc::new(shared);
            let core = std::rc::Rc::new(crate::core::Core::new(0, shared.clone()));
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            let (_stop_tx, stop_rx) = tokio::sync::watch::channel(false);
            tokio::task::spawn_local(async move {
                while let Ok((s, _)) = listener.accept().await {
                    tokio::task::spawn_local(super::handle(core.clone(), s, stop_rx.clone()));
                }
            });
            tokio::time::timeout(Duration::from_secs(20), test(addr, shared)).await.expect("the test finished in time");
        });
    }

    fn rule(mode: &str, cidrs: &[&str]) -> Rule {
        Rule::parse(mode, &cidrs.iter().map(|c| c.to_string()).collect::<Vec<_>>(), 0).unwrap()
    }

    /// The keys of `password`, one iteration, as a shard would give them.
    fn keys(password: &str) -> rasterizeddb_router::rshard::AuthKeys {
        let salted = salted(password, &[9; 16]);
        rasterizeddb_router::rshard::AuthKeys {
            role_epoch: 5,
            found: true,
            can_login: true,
            iterations: 1,
            salt: vec![9; 16],
            stored_key: scram::sha256(&scram::hmac(&salted, b"Client Key")),
            server_key: scram::hmac(&salted, b"Server Key"),
        }
    }

    fn salted(password: &str, salt: &[u8]) -> [u8; 32] {
        let mut first = salt.to_vec();
        first.extend_from_slice(&1u32.to_be_bytes());
        scram::hmac(password.as_bytes(), &first)
    }

    fn put(t: u8, body: &[u8]) -> Vec<u8> {
        let mut m = vec![t];
        m.extend_from_slice(&((body.len() + 4) as i32).to_be_bytes());
        m.extend_from_slice(body);
        m
    }

    /// A login with `password`: what the server sent, message by message
    /// (its random nonce taken out), and `None` when it logged in or the
    /// error's fields.
    async fn log_in(addr: std::net::SocketAddr, user: &str, database: &str, password: &str) -> (Vec<String>, Option<(String, String)>) {
        let mut c = tokio::net::TcpStream::connect(addr).await.unwrap();
        c.write_all(&startup(user, database)).await.unwrap();
        let mut said = Vec::new();
        loop {
            let (t, b) = message(&mut c).await.expect("a reply");
            let kind = i32::from_be_bytes(b.get(..4).and_then(|k| k.try_into().ok()).unwrap_or_default());
            match (t, kind) {
                (b'E', _) => {
                    assert!(message(&mut c).await.is_none(), "the connection closes after the refusal");
                    return (said, Some(fields(&b)));
                }
                (b'R', 0) => return (said, None),
                (b'R', 10) => {
                    said.push(String::from_utf8_lossy(&b[4..]).to_string());
                    let first = b"n,,n=,r=abc";
                    let mut body = b"SCRAM-SHA-256\0".to_vec();
                    body.extend_from_slice(&(first.len() as i32).to_be_bytes());
                    body.extend_from_slice(first);
                    c.write_all(&put(b'p', &body)).await.unwrap();
                }
                (b'R', 11) => {
                    let server_first = String::from_utf8_lossy(&b[4..]).to_string();
                    let part = |k: &str| server_first.split(',').find_map(|p| p.strip_prefix(k)).unwrap().to_string();
                    let (nonce, salt) = (part("r="), part("s="));
                    said.push(server_first.replace(&nonce, "nonce"));
                    let without = format!("c=biws,r={nonce}");
                    let salted = salted(password, &scram::b64_decode(&salt).unwrap());
                    let key = scram::hmac(&salted, b"Client Key");
                    let sig = scram::hmac(&scram::sha256(&key), format!("n=,r=abc,{server_first},{without}").as_bytes());
                    let proof: Vec<u8> = key.iter().zip(sig).map(|(a, b)| a ^ b).collect();
                    c.write_all(&put(b'p', format!("{without},p={}", scram::b64_encode(&proof)).as_bytes())).await.unwrap();
                }
                other => said.push(format!("{other:?}")),
            }
        }
    }

    #[test]
    fn a_login_the_firewall_refuses_is_answered_as_a_wrong_password() {
        let fw = firewall::test_loaded();
        fw.set("fw_pg_refused", rule("allow", &["10.0.0.0/8"]));
        fw.set("fw_pg_empty", rule("allow", &[]));
        fw.set("fw_pg_denied", rule("deny", &["127.0.0.0/8"]));
        fw.set("fw_pg_v6_only", rule("deny", &["::/0"]));
        let mut cfg = Config::default();
        cfg.auth = AuthMode::Scram;
        with_gateway_of(cfg, |addr, shared| async move {
            // Afresh for each login: a failed one forgets them.
            let known = |db: &str| shared.auth.put(db, "alice", keys("right"));
            known("fw_pg_open");
            let wrong = log_in(addr, "alice", "fw_pg_open", "wrong").await;
            assert_eq!(wrong.1.as_ref().unwrap().0, "28P01");
            for db in ["fw_pg_refused", "fw_pg_empty", "fw_pg_denied"] {
                known(db);
                assert_eq!(log_in(addr, "alice", db, "right").await, wrong, "{db}: the right password, from an address its rule refuses");
                assert_eq!(fw.refused(db), 1, "{db}: counted for its owner");
            }
            // An IPv6-only deny leaves IPv4 clients in.
            for db in ["fw_pg_open", "fw_pg_v6_only"] {
                known(db);
                assert_eq!(log_in(addr, "alice", db, "right").await.1, None, "{db}");
                assert_eq!(fw.refused(db), 0);
            }
            // With the shard away nobody's login goes on, and none of them
            // tells which database has a rule.
            shared.auth.clear();
            assert_eq!(log_in(addr, "alice", "fw_pg_refused", "right").await, log_in(addr, "alice", "fw_pg_open", "right").await);
        });
    }

    #[test]
    fn a_role_that_does_not_exist_is_answered_as_one_that_does() {
        let mut cfg = Config::default();
        cfg.auth = AuthMode::Scram;
        with_gateway_of(cfg, |addr, shared| async move {
            let none = || rasterizeddb_router::rshard::AuthKeys { found: false, can_login: false, ..keys("x") };
            let mut salts = Vec::new();
            for db in ["salt_a", "salt_b"] {
                let mut before = None;
                for _ in 0..2 {
                    shared.auth.put(db, "alice", none());
                    let (said, error) = log_in(addr, "alice", db, "x").await;
                    assert_eq!(error.unwrap().0, "28P01");
                    assert!(said[1].ends_with(",i=4096"), "a real role's iterations: {}", said[1]);
                    assert!(before.replace(said[1].clone()).is_none_or(|b| b == said[1]), "the same at each try");
                }
                salts.extend(before);
            }
            assert_ne!(salts[0], salts[1], "one role in two databases without it");
        });
    }

    #[test]
    fn the_first_answer_waits_for_no_shard_and_the_next_does_whatever_is_kept() {
        let mut cfg = Config::default();
        cfg.auth = AuthMode::Scram;
        with_gateway_of(cfg, |addr, shared| async move {
            // A shard that accepts and says nothing.
            let shard = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let info = rasterizeddb_router::ShardInfo { id: 0, addr: shard.local_addr().unwrap().to_string(), standbys: vec![] };
            shared.map.install(shared.map.get().with_shard_info(info).unwrap()).unwrap();
            shared.auth.put("kept_db", "alice", keys("right"));
            let first = b"n,,n=,r=abc";
            let mut initial = b"SCRAM-SHA-256\0".to_vec();
            initial.extend_from_slice(&(first.len() as i32).to_be_bytes());
            initial.extend_from_slice(first);
            let mut open = Vec::new();
            for db in ["kept_db", "made_up"] {
                let mut c = tokio::net::TcpStream::connect(addr).await.unwrap();
                c.write_all(&startup("alice", db)).await.unwrap();
                let (t, b) = tokio::time::timeout(Duration::from_secs(5), message(&mut c)).await.expect("said before the shard is asked").unwrap();
                assert_eq!((t, &b[..4]), (b'R', &[0, 0, 0, 10][..]), "{db}");
                c.write_all(&put(b'p', &initial)).await.unwrap();
                assert!(tokio::time::timeout(Duration::from_millis(200), c.read_u8()).await.is_err(), "{db}: the salt waits for the shard");
                open.push(c);
            }
        });
    }

    struct PinnedToZero;

    impl crate::hooks::UserRouting for PinnedToZero {
        fn pin(&self, _database: &str, _role: &str) -> crate::hooks::Pin {
            crate::hooks::Pin::Shard(0)
        }
    }

    /// Catches a session's place asked for at the first statement: a client
    /// past its database's connections was told that it is logged in.
    #[test]
    fn a_login_its_shard_has_no_place_for_is_refused_itself() {
        use rasterizeddb_router::rshard::{Refusal, Request, Response};
        use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
        for pooled in [false, true] {
            let mut cfg = Config::default();
            cfg.auth = AuthMode::Trust;
            cfg.user_routing = crate::config::UserRoutingMode::Require;
            cfg.session_pool = if pooled { 4 } else { 0 };
            let mut shared = crate::probe_shared(cfg);
            shared.hooks.user_routing = Arc::new(PinnedToZero);
            with_gateway_on(shared, |addr, shared| async move {
                let socket = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
                let info = rasterizeddb_router::ShardInfo { id: 0, addr: socket.local_addr().unwrap().to_string(), standbys: vec![] };
                shared.map.install(shared.map.get().with_shard_info(info).unwrap()).unwrap();
                // (it has no place, sessions opened and not closed)
                let state: Arc<(AtomicBool, AtomicUsize)> = Arc::default();
                let (seen, cluster_id) = (state.clone(), shared.map.get().cluster_id());
                let shard = rastcp::server::TcpServerBuilder::from_listener(socket).unwrap().build_sync().unwrap();
                tokio::spawn(async move {
                    let answer = move |req: Vec<u8>| {
                        let full = seen.0.load(Ordering::SeqCst);
                        let refused = || {
                            Response::Refused(Refusal {
                                sqlstate: *b"53300",
                                before_effect: true,
                                map_epoch: 0,
                                message: "too many connections for database \"acme\"".to_string(),
                            })
                        };
                        let reply = match Request::decode(&req).unwrap() {
                            Request::Hello { map_epoch, map_digest, .. } => {
                                Response::HelloOk { cluster_id, shard_id: 0, map_epoch, map_digest, schema_epoch: 1 }
                            }
                            Request::OpenSession { .. } if full => refused(),
                            Request::OpenSession { session, .. } => {
                                seen.1.fetch_add(1, Ordering::SeqCst);
                                Response::SessionOpened { session, backend_key: 7, map_epoch: 0, bytes: Vec::new() }
                            }
                            Request::Reserve { bytes: 0, .. } if full => refused(),
                            Request::CloseSession { session } => {
                                seen.1.fetch_sub(1, Ordering::SeqCst);
                                Response::Closed { session }
                            }
                            _ => Response::Done,
                        };
                        async move { reply.encode() }
                    };
                    let _ = shard.run(answer).await;
                });

                let login = || async move {
                    let mut c = tokio::net::TcpStream::connect(addr).await.unwrap();
                    c.write_all(&startup("alice", "acme")).await.unwrap();
                    loop {
                        match message(&mut c).await.expect("an answer") {
                            (b'E', b) => break Err(fields(&b)),
                            (b'Z', _) => break Ok(c),
                            _ => {}
                        }
                    }
                };
                let first = login().await.expect("there is a place");
                assert_eq!(state.1.load(Ordering::SeqCst), 1, "opened with the login");
                if pooled {
                    // Kept for the next client, whose place is asked for.
                    drop(first);
                    tokio::time::sleep(Duration::from_millis(300)).await;
                }
                state.0.store(true, Ordering::SeqCst);
                let (code, text) = login().await.expect_err("no place");
                assert_eq!((code.as_str(), text.contains("too many connections")), ("53300", true), "{text}");
                state.0.store(false, Ordering::SeqCst);
                let _again = login().await.expect("there is a place again");
            });
        }
    }

    #[test]
    fn a_connection_that_does_not_log_in_ends_and_one_that_did_stays() {
        let mut cfg = Config::default();
        cfg.auth = AuthMode::Scram;
        cfg.login_timeout = Duration::from_millis(1500);
        cfg.max_logins_per_address = 2;
        with_gateway_of(cfg, |addr, shared| async move {
            // Silent, and stopped in the middle of the exchange.
            let mut silent = tokio::net::TcpStream::connect(addr).await.unwrap();
            shared.auth.put("login_db", "alice", keys("right"));
            let mut half = tokio::net::TcpStream::connect(addr).await.unwrap();
            half.write_all(&startup("alice", "login_db")).await.unwrap();
            assert_eq!(message(&mut half).await.unwrap().0, b'R');
            // A third of the address finds no place.
            let mut third = tokio::net::TcpStream::connect(addr).await.unwrap();
            let (t, b) = message(&mut third).await.expect("told why");
            assert_eq!((t, fields(&b).0.as_str()), (b'E', "53300"));
            assert!(message(&mut silent).await.is_none() && message(&mut half).await.is_none(), "both ended");
            while shared.logins.count() > 0 {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        });
        // Logged in: as quiet as it likes, for longer than the login may take.
        let mut cfg = Config::default();
        cfg.auth = AuthMode::Trust;
        cfg.login_timeout = Duration::from_millis(200);
        with_gateway_of(cfg, |addr, shared| async move {
            let mut c = tokio::net::TcpStream::connect(addr).await.unwrap();
            c.write_all(&startup("alice", "login_db")).await.unwrap();
            while message(&mut c).await.expect("the login's replies").0 != b'Z' {}
            assert_eq!(shared.logins.count(), 0, "its place is free again");
            assert!(tokio::time::timeout(Duration::from_millis(600), message(&mut c)).await.is_err(), "still open");
            // A drop of its database ends it at once.
            shared.end_database("login_db_other");
            assert!(tokio::time::timeout(Duration::from_millis(100), message(&mut c)).await.is_err(), "another's does not");
            shared.end_database("login_db");
            let (t, b) = message(&mut c).await.expect("told why");
            assert_eq!((t, fields(&b).0.as_str()), (b'E', "57P01"));
            assert!(message(&mut c).await.is_none());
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

    /// Logs in as `alice` to `database`: the code and text it is refused
    /// with, or the connection.
    async fn enter(addr: std::net::SocketAddr, database: &str) -> Result<tokio::net::TcpStream, (String, String)> {
        let mut c = tokio::net::TcpStream::connect(addr).await.unwrap();
        c.write_all(&startup("alice", database)).await.unwrap();
        loop {
            match message(&mut c).await.expect("an answer") {
                (b'E', b) => return Err(fields(&b)),
                (b'Z', _) => return Ok(c),
                _ => {}
            }
        }
    }

    fn routed() -> crate::state::Shared {
        let mut cfg = Config::default();
        cfg.auth = AuthMode::Trust;
        cfg.user_routing = crate::config::UserRoutingMode::Require;
        cfg.max_in_flight = 8;
        let mut shared = crate::probe_shared(cfg);
        shared.hooks.user_routing = Arc::new(PinnedToZero);
        shared
    }

    #[test]
    fn a_login_its_shard_refuses_or_does_not_answer_ends() {
        use std::sync::atomic::Ordering;
        with_gateway_on(routed(), |addr, shared| async move {
            let shard = crate::test_shard::TestShard::serve(&shared);
            for code in [b"42501", b"28P01", b"28000", b"53300"] {
                shard.refuse(Some(code));
                let (told, text) = enter(addr, "acme").await.expect_err("refused");
                assert_eq!((told.as_bytes(), text.as_str()), (&code[..], "refused by the shard"));
            }
            // One that is no refusal of this client is not the login's.
            shard.refuse(Some(b"RDB01"));
            enter(addr, "acme").await.expect("it is logged in");
            shard.refuse(None);
            shard.mute.store(true, Ordering::SeqCst);
            let began = std::time::Instant::now();
            let (told, text) = enter(addr, "acme").await.expect_err("nobody answers");
            assert_eq!(told, "08006", "{text}");
            assert!(began.elapsed() < crate::login_keys::ANSWERED_IN + Duration::from_secs(2));
            shard.mute.store(false, Ordering::SeqCst);
            enter(addr, "acme").await.expect("it answers again");
        });
    }

    /// One customer's statements fill its part of the link to a shard, and
    /// the other's go on.
    #[test]
    fn a_customers_statements_leave_the_link_to_the_others() {
        use std::sync::atomic::Ordering;
        with_gateway_on(routed(), |addr, shared| async move {
            let shard = crate::test_shard::TestShard::serve(&shared);
            shard.busy.store(true, Ordering::SeqCst);
            let mut mine = Vec::new();
            for _ in 0..10 {
                let mut c = enter(addr, "acme").await.unwrap();
                c.write_all(&put(b'Q', b"SELECT 1\0")).await.unwrap();
                mine.push(c);
            }
            tokio::time::sleep(Duration::from_millis(200)).await;
            assert_eq!(shard.waiting.load(Ordering::SeqCst), 2, "a quarter of the link's eight");
            shard.busy.store(false, Ordering::SeqCst);
            let mut other = enter(addr, "globex").await.unwrap();
            other.write_all(&put(b'Q', b"SELECT 1\0")).await.unwrap();
            let (t, _) = tokio::time::timeout(Duration::from_secs(5), message(&mut other)).await.expect("not behind them").unwrap();
            assert_eq!(t, b'C');
            // And the ones that waited have their turn.
            shard.go.notify_waiters();
            for c in &mut mine {
                assert_eq!(message(c).await.unwrap().0, b'C');
            }
        });
    }

    /// A COPY outside a transaction block goes on while the customer's other
    /// statements fill its part of the link: they may wait for its locks. One
    /// that has no place even so ends with its session.
    #[test]
    fn a_running_copy_has_its_place_beside_the_others() {
        use std::sync::atomic::Ordering;
        let mut shared = routed();
        shared.cfg.session_pool = 8;
        with_gateway_on(shared, |addr, shared| async move {
            let shard = crate::test_shard::TestShard::serve(&shared);
            let copy = || async move {
                let mut c = enter(addr, "acme").await.unwrap();
                c.write_all(&put(b'Q', b"COPY t FROM STDIN\0")).await.unwrap();
                assert_eq!(message(&mut c).await.unwrap().0, b'G');
                c
            };
            let (mut first, mut second) = (copy().await, copy().await);
            shard.busy.store(true, Ordering::SeqCst);
            let mut others = Vec::new();
            for _ in 0..4 {
                let mut c = enter(addr, "acme").await.unwrap();
                c.write_all(&put(b'Q', b"SELECT 1\0")).await.unwrap();
                others.push(c);
            }
            tokio::time::sleep(Duration::from_millis(200)).await;
            assert_eq!(shard.waiting.load(Ordering::SeqCst), 2, "a quarter of the link's eight");
            for _ in 0..3 {
                first.write_all(&put(b'd', b"1\n")).await.unwrap();
            }
            first.write_all(&put(b'c', b"")).await.unwrap();
            let (t, _) = tokio::time::timeout(Duration::from_secs(5), message(&mut first)).await.expect("not behind them").unwrap();
            assert_eq!(t, b'C');
            assert_eq!(message(&mut first).await.unwrap().0, b'Z');

            shard.busy.store(false, Ordering::SeqCst);
            shard.go.notify_waiters();
            for c in &mut others {
                assert_eq!(message(c).await.unwrap().0, b'C');
            }

            // Four COPYs that wait have the half of the link's eight.
            shared.hooks.limits.set("acme", Some(crate::limits::Override { wait_ms: Some(50), ..Default::default() }));
            shard.copies_wait.store(true, Ordering::SeqCst);
            let mut copies = Vec::new();
            for _ in 0..4 {
                let mut c = copy().await;
                c.write_all(&put(b'd', b"1\n")).await.unwrap();
                copies.push(c);
            }
            tokio::time::sleep(Duration::from_millis(200)).await;
            assert_eq!(shard.waiting.load(Ordering::SeqCst), 4);
            let open = shard.open.load(Ordering::SeqCst);
            second.write_all(&put(b'd', b"1\n")).await.unwrap();
            let (t, b) = message(&mut second).await.unwrap();
            assert_eq!((t, fields(&b).0.as_str()), (b'E', "53400"));
            assert!(message(&mut second).await.is_none(), "and the connection closes");
            tokio::time::sleep(Duration::from_millis(200)).await;
            assert_eq!(shard.open.load(Ordering::SeqCst), open - 1, "with its session, which no other client gets");
            shard.copies_wait.store(false, Ordering::SeqCst);
            shard.go.notify_waiters();
        });
    }

    /// Each COPY of one Query is ended by its own CopyDone.
    #[test]
    fn two_copies_in_one_query_both_end() {
        with_gateway_on(routed(), |addr, shared| async move {
            let _shard = crate::test_shard::TestShard::serve(&shared);
            let mut c = enter(addr, "acme").await.unwrap();
            c.write_all(&put(b'Q', b"COPY t FROM STDIN; COPY t FROM STDIN\0")).await.unwrap();
            let mut told = Vec::new();
            loop {
                let (t, _) = tokio::time::timeout(Duration::from_secs(5), message(&mut c)).await.expect("an answer").unwrap();
                told.push(t);
                match t {
                    b'G' => {
                        c.write_all(&put(b'd', b"1\n")).await.unwrap();
                        c.write_all(&put(b'c', b"")).await.unwrap();
                    }
                    b'Z' => break,
                    _ => {}
                }
            }
            assert_eq!(told, [b'G', b'C', b'G', b'C', b'Z']);
        });
    }

    /// A customer's limits the operator changes while the gateway runs count
    /// from then on: for the next login, and the next statement.
    #[test]
    fn a_customers_changed_limits_count_from_then_on() {
        use crate::limits::Override;
        use std::sync::atomic::Ordering;
        with_gateway_on(routed(), |addr, shared| async move {
            let shard = crate::test_shard::TestShard::serve(&shared);
            let limits = &shared.hooks.limits;
            let first = enter(addr, "acme").await.expect("no limit");
            limits.set("acme", Some(Override { max_sessions: Some(1), ..Default::default() }));
            let (code, text) = enter(addr, "acme").await.expect_err("it has its one");
            assert_eq!((code.as_str(), text.as_str()), ("53300", "too many connections for database \"acme\""));
            let _other = enter(addr, "globex").await.expect("another customer's own");
            limits.set("acme", Some(Override { max_sessions: Some(2), max_in_flight: Some(1), wait_ms: Some(50) }));
            let mut second = enter(addr, "acme").await.expect("raised");
            shard.busy.store(true, Ordering::SeqCst);
            let mut first = first;
            first.write_all(&put(b'Q', b"SELECT 1\0")).await.unwrap();
            tokio::time::sleep(Duration::from_millis(100)).await;
            second.write_all(&put(b'Q', b"SELECT 1\0")).await.unwrap();
            let (t, b) = message(&mut second).await.unwrap();
            assert_eq!((t, fields(&b).0.as_str()), (b'E', "53400"));
            assert_eq!(message(&mut second).await.unwrap().0, b'Z', "and the session goes on");
            shard.busy.store(false, Ordering::SeqCst);
            shard.go.notify_waiters();
            assert_eq!(message(&mut first).await.unwrap().0, b'C');
            limits.set("acme", None);
            enter(addr, "acme").await.expect("no limit again");
        });
    }
}
