//! Port forwards: a port of this gateway carried to one shard's MySQL
//! (3306), SQL Server (1433), Redis (6379), broker (7171), Kafka (9092),
//! AMQP (5672) or MQTT (1883) listener. Those protocols carry the login
//! inside TLS, so the gateway cannot route by user as it does PostgreSQL and
//! native logins; a deployment gets a port of its own for each instead.
//!
//! A forward only ever reaches a shard of the map, on one of those ports:
//! never an open proxy. Kept in the store (`gateway_forwards`) and opened again at
//! start; managed through the configuration API (`/v1/forwards`).
//!
//! # TLS: `passthrough` or `terminate`
//!
//! Each forward has a mode ([`TlsMode`]), stored with it.
//!
//! `passthrough` (the default): the bytes are carried as they are. The
//! shard does the TLS and the login, with the shard's own certificate, so
//! a client sees a certificate that does not name the host it dialled (the
//! gateway's) and cannot verify it.
//!
//! `terminate`: the gateway does the client's TLS itself, so the client
//! sees, and can verify, the gateway's public certificate.
//!
//! - The client's handshake is taken by the very acceptor the PostgreSQL
//!   front end uses (`tls_cert` / `tls_key`: the same certificate, taken
//!   again when its files are renewed, TLS 1.2 or 1.3, no client
//!   certificate asked).
//! - The gateway then dials the target over TLS 1.3 and verifies the
//!   shard's certificate as the rshard link does: its chain against
//!   `shard_trust = ca:<file>` (the cluster CA), its validity, and its
//!   subject alternative names against the host of the forward's target,
//!   which [`check`] has found to be the host the map gives that shard, so
//!   the name checked is the one the rshard link checks. No client
//!   certificate is sent: those listeners authenticate by password inside
//!   the protocol.
//! - Plaintext is relayed between the two sessions, and only once both are
//!   up. A shard that fails verification, speaks no TLS, or does not finish
//!   its handshake in [`HANDSHAKE_TIMEOUT`] ends the client's connection
//!   (logged at warn) with nothing relayed: there is no fallback to an
//!   unverified or a plaintext hop.
//!
//! A `terminate` forward needs TLS from the first byte on its port (Redis
//! over TLS, amqps, MQTT over TLS, Kafka SSL / SASL_SSL, the broker's own
//! protocol). MySQL and SQL Server negotiate TLS inside their own protocol,
//! which a byte relay cannot take part in: targets 3306 and 1433 are
//! `passthrough` only ([`PASSTHROUGH_ONLY`]). It also needs the gateway to
//! have a client certificate (`tls_cert`) and to verify its shards by a CA
//! (`shard_trust = ca:`): without either it is refused when set and not
//! opened at start, never opened as `passthrough` instead.
//!
//! # A shard's restart
//!
//! A forwarded connection is tied to one TCP connection to the shard, so a
//! shard that stops ends the connections open through it, as it ends
//! direct ones; their clients connect again. What the gateway does is keep
//! those new connections from being refused while the shard restarts:
//!
//! - While the shard is held (`shard_hold`, `PUT /v1/shards/{id}/hold`),
//!   a new connection waits for the hold to end before the shard is dialled.
//! - With `shard_down_wait_secs` set, a dial the shard refuses (it is
//!   restarting) is tried again until that long has passed.
//!
//! In both cases the client's connection is accepted (and in `terminate`
//! mode its TLS is done) and then waits, with nothing sent to it, as a
//! statement waits. Open forwarded connections are not counted in the
//! hold's `busy`: they are long-lived (a consumer, a pub/sub subscriber),
//! and counting them would keep a hold from ever reaching zero.
//!
//! # Connections that may not have logged in
//!
//! The shard counts the connections that have not logged in by the address
//! they come from, and all of a forward's come from the gateway. What is
//! logged in only the shard knows, so the gateway counts the connections
//! younger than the time the shard gives a login ([`NEW_FOR`]): one client
//! address has at most 256 of them over all forwards (fewer with a smaller
//! `max_logins_per_address`; none are counted when that is 0), and one
//! forward at most [`NEW_ON_A_PORT`]. The next is closed.
//!
//! # The firewall
//!
//! A forward's `label` names the deployment's database: with the
//! `firewall` feature that database's rule is applied to every connection
//! at accept (a refused one is closed before a byte is read, a handshake is
//! begun or the shard is dialled), and each forwarded connection is closed
//! as soon as a changed rule no longer admits it, in either mode. A forward
//! without a label has no database and no rule.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

use crate::state::Shared;

/// The ports a forward may target on a shard.
pub const TARGET_PORTS: [u16; 7] = [3306, 1433, 6379, 7171, 9092, 5672, 1883];
/// The target ports whose protocol starts in plaintext and negotiates TLS
/// itself (MySQL, SQL Server): never terminated here.
pub const PASSTHROUGH_ONLY: [u16; 2] = [3306, 1433];
/// The ports a forward may listen on.
pub const LISTEN_RANGE: std::ops::RangeInclusive<u16> = 20_000..=39_999;
/// How long each TLS handshake of a `terminate` forward may take: the
/// client's, and the dial and handshake to the shard.
pub const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(10);

/// How long a forwarded connection counts as new: what a shard gives one to
/// log in where customers share it.
const NEW_FOR: Duration = Duration::from_secs(10);
/// New connections of one client address, and on one forward.
const NEW_OF_AN_ADDRESS: usize = 256;
const NEW_ON_A_PORT: usize = 1024;

/// The new connections, by address and by forward.
#[derive(Default)]
struct News {
    by_address: HashMap<std::net::IpAddr, usize>,
    by_port: HashMap<u16, usize>,
}

fn news() -> std::sync::MutexGuard<'static, News> {
    static NEWS: OnceLock<Mutex<News>> = OnceLock::new();
    NEWS.get_or_init(Default::default).lock().unwrap_or_else(|e| e.into_inner())
}

/// One new connection's place among them, given back when dropped.
struct New(Option<(std::net::IpAddr, u16)>);

impl New {
    /// `None` when `ip` or `port` has as many as it may; `each` is the
    /// configured number for an address, 0 for no counting.
    fn enter(ip: std::net::IpAddr, port: u16, each: usize) -> Option<New> {
        if each == 0 {
            return Some(New(None));
        }
        let ip = crate::state::Logins::counted(ip);
        let mut all = news();
        let of_address = all.by_address.get(&ip).copied().unwrap_or(0);
        let on_port = all.by_port.get(&port).copied().unwrap_or(0);
        if of_address >= each.min(NEW_OF_AN_ADDRESS) || on_port >= NEW_ON_A_PORT {
            return None;
        }
        all.by_address.insert(ip, of_address + 1);
        all.by_port.insert(port, on_port + 1);
        Some(New(Some((ip, port))))
    }

    /// Runs `relay`, which has reached the shard, to its end; the connection
    /// is new for the first `new_for` of it.
    async fn during<T>(self, new_for: Duration, relay: impl std::future::Future<Output = T>) -> T {
        tokio::pin!(relay);
        if let Ok(done) = tokio::time::timeout(new_for, relay.as_mut()).await {
            return done;
        }
        drop(self);
        relay.await
    }
}

impl Drop for New {
    fn drop(&mut self) {
        fn less<K: std::hash::Hash + Eq>(map: &mut HashMap<K, usize>, key: K) {
            if let Some(n) = map.get_mut(&key) {
                *n -= 1;
                if *n == 0 {
                    map.remove(&key);
                }
            }
        }
        if let Some((ip, port)) = self.0 {
            let mut all = news();
            less(&mut all.by_address, ip);
            less(&mut all.by_port, port);
        }
    }
}

/// The store's table. An older store's has no `tls` column: [`migrate`].
pub const TABLE: &str = "CREATE TABLE IF NOT EXISTS gateway_forwards (port BIGINT PRIMARY KEY, target TEXT NOT NULL, label TEXT NOT NULL, updated_at BIGINT NOT NULL, tls TEXT NOT NULL DEFAULT 'passthrough')";

/// Who does the TLS on a forward (module docs).
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum TlsMode {
    /// The bytes as they are: the shard does the TLS.
    Passthrough,
    /// The gateway does the client's TLS with its public certificate, and
    /// its own, verified, to the shard.
    Terminate,
}

impl TlsMode {
    /// Exactly `passthrough` or `terminate`: anything else is no mode (and
    /// never read as one).
    pub fn parse(s: &str) -> Option<TlsMode> {
        match s {
            "passthrough" => Some(TlsMode::Passthrough),
            "terminate" => Some(TlsMode::Terminate),
            _ => None,
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            TlsMode::Passthrough => "passthrough",
            TlsMode::Terminate => "terminate",
        }
    }
}

/// An open forward: its target, its label, its mode and its listener's task.
struct Open {
    target: String,
    label: String,
    tls: TlsMode,
    task: tokio::task::AbortHandle,
}

fn open() -> &'static Mutex<HashMap<u16, Open>> {
    static OPEN: OnceLock<Mutex<HashMap<u16, Open>>> = OnceLock::new();
    OPEN.get_or_init(|| Mutex::new(HashMap::new()))
}

/// The label (database) of the forward on `port` now.
pub fn label_of(port: u16) -> Option<String> {
    open().lock().unwrap_or_else(|e| e.into_inner()).get(&port).map(|o| o.label.clone())
}

/// The host of a target, `[ipv6]:port` or `host:port`, without brackets,
/// and its port.
fn host_port(target: &str) -> Result<(&str, u16), String> {
    let (host, tport) = target.rsplit_once(':').ok_or("the target is host:port")?;
    let tport: u16 = tport.parse().map_err(|_| "the target's port is a number")?;
    Ok((host.trim_start_matches('[').trim_end_matches(']'), tport))
}

/// The id of the shard of the map whose host is `target`'s.
fn shard_of(shared: &Shared, target: &str) -> Option<u32> {
    let (host, _) = host_port(target).ok()?;
    let map = shared.map.get();
    map.shards()
        .iter()
        .find(|s| {
            let a = s.addr.to_string();
            a.rsplit_once(':').map(|(h, _)| h).unwrap_or(&a).trim_start_matches('[').trim_end_matches(']') == host
        })
        .map(|s| s.id)
}

/// Whether a dial that failed with `e` met a shard that is down or
/// restarting (worth trying again), not a wrong address.
fn down(e: &std::io::Error) -> bool {
    use std::io::ErrorKind::*;
    matches!(e.kind(), ConnectionRefused | ConnectionReset | ConnectionAborted | TimedOut | HostUnreachable | NetworkUnreachable)
}

/// The TCP connection to the shard behind `target`: after any hold on that
/// shard has ended, and, with `shard_down_wait_secs`, tried again while the
/// shard refuses it (module docs, "A shard's restart").
async fn dial(shared: &Shared, port: u16, from: std::net::SocketAddr, target: &str) -> std::io::Result<tokio::net::TcpStream> {
    let started = std::time::Instant::now();
    let shard = shard_of(shared, target);
    if shared.cfg.shard_hold
        && let Some(id) = shard
    {
        shared.holds.pass(Some(id)).await;
    }
    let wait = shared.cfg.shard_down_wait;
    let deadline = std::time::Instant::now() + wait;
    let mut tried = false;
    loop {
        match tokio::net::TcpStream::connect(target).await {
            Ok(s) => {
                if tried || started.elapsed() >= Duration::from_millis(100) {
                    log::info!("forward {port} from {from}: {target} reached after a wait of {} ms", started.elapsed().as_millis());
                }
                return Ok(s);
            }
            Err(e) if down(&e) && !wait.is_zero() && std::time::Instant::now() < deadline && !shared.draining.load(std::sync::atomic::Ordering::Acquire) => {
                tried = true;
                tokio::time::sleep(Duration::from_millis(250).min(deadline.saturating_duration_since(std::time::Instant::now()))).await;
                // A hold set meanwhile (the portal holds, then restarts).
                if shared.cfg.shard_hold
                    && let Some(id) = shard
                {
                    shared.holds.pass(Some(id)).await;
                }
            }
            Err(e) => {
                return Err(if tried { std::io::Error::new(e.kind(), format!("{e} (waited {} ms)", started.elapsed().as_millis())) } else { e });
            }
        }
    }
}

/// Why `target` (`[ipv6]:port` or `host:port`) may not be forwarded to in
/// mode `tls`.
pub fn check(shared: &Shared, port: u16, target: &str, tls: TlsMode) -> Result<(), String> {
    if !LISTEN_RANGE.contains(&port) {
        return Err(format!("a forward listens on {} to {}", LISTEN_RANGE.start(), LISTEN_RANGE.end()));
    }
    let (host, tport) = host_port(target)?;
    if !TARGET_PORTS.contains(&tport) {
        return Err("a forward reaches a shard's MySQL (3306), SQL Server (1433), Redis (6379), broker (7171), Kafka (9092), AMQP (5672) or MQTT (1883) port only".into());
    }
    if tls == TlsMode::Terminate && PASSTHROUGH_ONLY.contains(&tport) {
        return Err(format!(
            "port {tport} (MySQL 3306, SQL Server 1433) negotiates TLS inside its own protocol and cannot be terminated here: its forward is \"tls\": \"passthrough\""
        ));
    }
    let map = shared.map.get();
    let known = map.shards().iter().any(|s| {
        let a = s.addr.to_string();
        let h = a.rsplit_once(':').map(|(h, _)| h).unwrap_or(&a).trim_start_matches('[').trim_end_matches(']').to_string();
        h == host
    });
    if !known {
        return Err(format!("{host} is no shard of the map"));
    }
    Ok(())
}

/// What a `terminate` forward relays with: the client-facing acceptor and
/// the verifying connector to its shard.
#[cfg(feature = "tls")]
#[derive(Clone)]
struct Terminator {
    /// The PostgreSQL front end's own: the certificate current at each
    /// handshake.
    acceptor: tokio_rustls::TlsAcceptor,
    connector: tokio_rustls::TlsConnector,
    /// The name the shard's certificate must carry: the target's host.
    name: rustls::pki_types::ServerName<'static>,
}
/// Without the `tls` feature nothing terminates: no value of this exists.
#[cfg(not(feature = "tls"))]
#[derive(Clone)]
enum Terminator {}

/// Why this gateway cannot terminate TLS on a forward to `target` now
/// (`Ok` when it can): no client certificate, or shards not verified by a
/// CA. Checked before a `terminate` forward is stored, and again when it
/// is opened.
pub fn can_terminate(shared: &Shared, target: &str) -> Result<(), String> {
    terminator(shared, target).map(|_| ())
}

#[cfg(not(feature = "tls"))]
fn terminator(_shared: &Shared, _target: &str) -> Result<Terminator, String> {
    Err("\"tls\": \"terminate\": this gateway was built without the tls feature".into())
}

#[cfg(feature = "tls")]
fn terminator(shared: &Shared, target: &str) -> Result<Terminator, String> {
    let Some(tls) = &shared.tls else {
        return Err("\"tls\": \"terminate\" needs the gateway's client certificate (tls_cert, tls_key): none is configured".into());
    };
    // The cluster CA and nothing else: `accept_any` verifies nothing, and a
    // pin list names the rshard certificates one by one where a CA names
    // the cluster. A forward is never opened on less than the CA.
    let crate::config::ShardTrust::RootCa(file) = &shared.cfg.shard_trust else {
        return Err("\"tls\": \"terminate\" verifies the shard's certificate against the cluster CA: it needs shard_trust = ca:<file>".into());
    };
    let mut roots = rustls::RootCertStore::empty();
    for cert in rastcp::tls::load_certificates(file).map_err(|e| e.to_string())? {
        roots.add(cert).map_err(|e| format!("{file}: not a usable authority certificate: {e}"))?;
    }
    if roots.is_empty() {
        return Err(format!("{file} holds no certificate"));
    }
    // As the rshard link: TLS 1.3, the chain to those roots, the name. No
    // client certificate, no early data (rustls's default is off).
    let config = rustls::ClientConfig::builder_with_protocol_versions(&[&rustls::version::TLS13])
        .with_root_certificates(roots)
        .with_no_client_auth();
    let (host, _) = host_port(target)?;
    let name = rustls::pki_types::ServerName::try_from(host.to_string()).map_err(|_| format!("{host:?} is not a server name"))?;
    Ok(Terminator { acceptor: tls.acceptor.clone(), connector: tokio_rustls::TlsConnector::from(Arc::new(config)), name })
}

/// A listener on every address, IPv4 and IPv6, on `port`. Dual stack is
/// asked for explicitly: Linux gives it to `[::]` by default, Windows does
/// not (IPV6_V6ONLY is on there), and its IPv4 clients were refused.
fn bind_dual_stack(port: u16) -> std::io::Result<std::net::TcpListener> {
    use socket2::{Domain, Protocol, Socket, Type};
    // The socket the gateway before this one listened on: what is queued on
    // it is served here.
    #[cfg(unix)]
    if let Some(l) = rastcp::handover::take_tcp(std::net::SocketAddr::from((std::net::Ipv6Addr::UNSPECIFIED, port))) {
        return Ok(l);
    }
    let socket = Socket::new(Domain::IPV6, Type::STREAM, Some(Protocol::TCP))?;
    socket.set_only_v6(false)?;
    // As tokio's own bind: a port in TIME_WAIT is taken again at once.
    #[cfg(unix)]
    socket.set_reuse_address(true)?;
    socket.bind(&std::net::SocketAddr::from((std::net::Ipv6Addr::UNSPECIFIED, port)).into())?;
    socket.listen(1024)?;
    socket.set_nonblocking(true)?;
    Ok(socket.into())
}

static FRONTS: std::sync::OnceLock<tokio::runtime::Handle> = std::sync::OnceLock::new();

/// The runtime forwards run on: the front ends' own, sized to the cores
/// (`run_with`). Not the side runtime's one thread, which every forward's
/// connections (their TLS included) would otherwise share.
pub fn set_runtime(h: tokio::runtime::Handle) {
    let _ = FRONTS.set(h);
}

fn runtime() -> tokio::runtime::Handle {
    FRONTS.get().cloned().unwrap_or_else(tokio::runtime::Handle::current)
}

/// By port, how often its connections were closed: each connection watches
/// from its accept on. Kept when the forward itself is gone, so that what
/// [`close_all`] left open can still be closed.
fn closings() -> std::sync::MutexGuard<'static, HashMap<u16, tokio::sync::watch::Sender<u64>>> {
    static CLOSINGS: OnceLock<Mutex<HashMap<u16, tokio::sync::watch::Sender<u64>>>> = OnceLock::new();
    CLOSINGS.get_or_init(Default::default).lock().unwrap_or_else(|e| e.into_inner())
}

/// Closes the connections open through the forward on `port`, in this process.
pub(crate) fn close_connections(port: u16) {
    if let Some(all) = closings().get(&port) {
        all.send_modify(|n| *n += 1);
    }
}

/// Returns when [`close_connections`] was called for the connection's port.
async fn closed(mut rx: tokio::sync::watch::Receiver<u64>) {
    if rx.changed().await.is_err() {
        std::future::pending::<()>().await;
    }
}

/// Opens (or re-targets, or re-labels, or changes the mode of) the forward
/// on `port`. One that gets another target or mode closes the connections it
/// has: they reach the old one. A `terminate` forward that cannot be one here
/// ([`can_terminate`]) is an error, and nothing is opened.
pub async fn start(shared: &Arc<Shared>, port: u16, target: String, label: String, tls: TlsMode) -> Result<(), String> {
    // Asked again for the same target and mode (a portal retrying, a
    // restart's replay): it is open, and stays so; a new label applies from
    // the next connection (and to the open ones at the next rule change).
    {
        let mut g = open().lock().unwrap_or_else(|e| e.into_inner());
        if let Some(o) = g.get_mut(&port)
            && o.target == target
            && o.tls == tls
        {
            o.label = label;
            return Ok(());
        }
    }
    // Before the old listener goes: a mode this gateway cannot serve
    // changes nothing.
    let term = match tls {
        TlsMode::Passthrough => None,
        TlsMode::Terminate => Some(terminator(shared, &target)?),
    };
    // A re-target or another mode: the old listener goes when its task is
    // next polled, not at `abort`, so the port is free a moment later.
    let is_open = open().lock().unwrap_or_else(|e| e.into_inner()).contains_key(&port);
    if is_open {
        stop(shared, port);
    }
    let closing = closings().entry(port).or_insert_with(|| tokio::sync::watch::Sender::new(0)).subscribe();
    let mut tries = 0;
    let listener = loop {
        match bind_dual_stack(port) {
            Ok(l) => break l,
            Err(e) if e.kind() == std::io::ErrorKind::AddrInUse && tries < 20 => {
                tries += 1;
                tokio::time::sleep(std::time::Duration::from_millis(100)).await;
            }
            Err(e) => return Err(format!("port {port}: {e}")),
        }
    };
    let t2 = target.clone();
    let shared = shared.clone();
    // The label given here until the forward is in the table (a connection
    // may be accepted before it is), then the table's.
    #[cfg(feature = "firewall")]
    let initial = label.clone();
    // Registered on the front ends' runtime, from inside it: a listener
    // (and what it accepts) is driven by the runtime it was made on.
    let task = runtime().spawn(async move {
        let listener = match tokio::net::TcpListener::from_std(listener) {
            Ok(l) => l,
            Err(e) => {
                log::error!("forward: port {port}: {e}");
                return;
            }
        };
        loop {
            let Ok((client, from)) = listener.accept().await else { continue };
            #[cfg(feature = "firewall")]
            let (label, fw_rx) = {
                let rx = crate::firewall::global().subscribe();
                let label = label_of(port).unwrap_or_else(|| initial.clone());
                if !label.is_empty() && !crate::firewall::global().admit(&label, Some(from.ip()), "forward") {
                    drop(client);
                    continue;
                }
                (label, rx)
            };
            let Some(new) = New::enter(from.ip(), port, shared.cfg.max_logins_per_address) else {
                log::debug!("forward {port}: closed a connection from {from}: too many new ones");
                drop(client);
                continue;
            };
            let t = t2.clone();
            let term = term.clone();
            let shared = shared.clone();
            let open = shared.drain.forwarded_connection(shard_of(&shared, &t));
            // Not `subscribe`: closed since the accept is closed too.
            let closing = closing.clone();
            tokio::spawn(async move {
                let _open = open;
                let relay = async {
                    tokio::select! {
                        _ = closed(closing) => log::debug!("forward {port}: closed the connection from {from}: the forward is closed"),
                        _ = async {
                            match &term {
                                None => passthrough(&shared, port, from, client, &t, new).await,
                                Some(term) => terminated(&shared, port, from, client, &t, term, new).await,
                            }
                        } => {}
                    }
                };
                // From accept on, handshakes included: a rule change that
                // no longer admits the client ends it.
                #[cfg(feature = "firewall")]
                tokio::select! {
                    _ = relay => {}
                    _ = refused_later(port, label.clone(), from.ip(), fw_rx) => {
                        log::info!("firewall: closed a forwarded connection (port {port}, database {label:?}) from {}: a rule changed", crate::firewall::normalise(from.ip()));
                    }
                }
                #[cfg(not(feature = "firewall"))]
                relay.await;
            });
        }
    });
    open().lock().unwrap_or_else(|e| e.into_inner()).insert(port, Open { target, label, tls, task: task.abort_handle() });
    Ok(())
}

/// One `passthrough` connection: the client's bytes to the shard and back.
async fn passthrough(shared: &Shared, port: u16, from: std::net::SocketAddr, mut client: tokio::net::TcpStream, target: &str, new: New) {
    match dial(shared, port, from, target).await {
        Ok(mut shard) => {
            let _ = client.set_nodelay(true);
            let _ = shard.set_nodelay(true);
            let _ = new.during(NEW_FOR, tokio::io::copy_bidirectional(&mut client, &mut shard)).await;
        }
        Err(e) => log::warn!("forward {port} from {from}: {target}: {e}"),
    }
}

#[cfg(not(feature = "tls"))]
async fn terminated(_shared: &Shared, _port: u16, _from: std::net::SocketAddr, _client: tokio::net::TcpStream, _target: &str, term: &Terminator, _new: New) {
    match *term {}
}

/// One `terminate` connection: the client's TLS, then the shard's
/// (verified), then plaintext between the two. Anything short of both
/// sessions ends it with nothing relayed.
#[cfg(feature = "tls")]
async fn terminated(shared: &Shared, port: u16, from: std::net::SocketAddr, client: tokio::net::TcpStream, target: &str, term: &Terminator, new: New) {
    use tokio::io::AsyncWriteExt;
    let _ = client.set_nodelay(true);
    // The client's side first: a scanner that speaks no TLS costs the
    // shard nothing.
    let mut client = match tokio::time::timeout(HANDSHAKE_TIMEOUT, term.acceptor.accept(client)).await {
        Ok(Ok(s)) => s,
        Ok(Err(e)) => return log::debug!("forward {port} from {from}: the client's TLS handshake: {e}"),
        Err(_) => return log::debug!("forward {port} from {from}: the client's TLS handshake took over {} s", HANDSHAKE_TIMEOUT.as_secs()),
    };
    // The wait for a held or restarting shard comes before the handshake's
    // time limit: only the handshake itself is held to it.
    let shard = dial(shared, port, from, target).await.map_err(|e| e.to_string());
    let handshake = async {
        let shard = shard?;
        let _ = shard.set_nodelay(true);
        term.connector.connect(term.name.clone(), shard).await.map_err(|e| format!("its TLS handshake: {e}"))
    };
    let mut shard = match tokio::time::timeout(HANDSHAKE_TIMEOUT, handshake).await {
        Ok(Ok(s)) => s,
        refused => {
            let why = match refused {
                Ok(Err(e)) => e,
                _ => format!("no TLS session within {} s", HANDSHAKE_TIMEOUT.as_secs()),
            };
            log::warn!("forward {port} from {from}: {target}: {why}; the client's connection is closed, nothing was relayed");
            let _ = client.shutdown().await;
            return;
        }
    };
    let _ = new.during(NEW_FOR, tokio::io::copy_bidirectional(&mut client, &mut shard)).await;
}

/// Until a rule change no longer admits `ip` to the forward's database
/// (its label now, or the one it was accepted under once it is gone).
#[cfg(feature = "firewall")]
async fn refused_later(port: u16, accepted_under: String, ip: std::net::IpAddr, mut rx: tokio::sync::watch::Receiver<u64>) {
    loop {
        if rx.changed().await.is_err() {
            return std::future::pending().await;
        }
        let label = label_of(port).unwrap_or_else(|| accepted_under.clone());
        if !label.is_empty() && !crate::firewall::global().allows(&label, Some(ip)) {
            return;
        }
    }
}

/// Closes the forward on `port` and the connections open through it, those of
/// the process this one took over from too (`linger`). Whether it was open.
pub fn stop(shared: &Shared, port: u16) -> bool {
    let was = open().lock().unwrap_or_else(|e| e.into_inner()).remove(&port);
    if let Some(o) = &was {
        o.task.abort();
    }
    close_connections(port);
    shared.drain.elsewhere.forward_closed(port);
    was.is_some()
}

/// Closes every forward's listener, at a stop and at a handover: the process
/// taking over opens them again from the store. Their open connections stay
/// until this process ends, or that one closes the forward.
pub fn close_all() {
    for (_, o) in open().lock().unwrap_or_else(|e| e.into_inner()).drain() {
        o.task.abort();
    }
}

/// The forwards open now: `(port, target, label, mode)`.
pub fn list() -> Vec<(u16, String, String, TlsMode)> {
    let mut v: Vec<(u16, String, String, TlsMode)> =
        open().lock().unwrap_or_else(|e| e.into_inner()).iter().map(|(p, o)| (*p, o.target.clone(), o.label.clone(), o.tls)).collect();
    v.sort();
    v
}

/// Gives a table made before forwards had a mode its `tls` column: every
/// forward it holds was, and stays, `passthrough`.
pub async fn migrate(store: &rasterizeddb_client::Client) -> Result<(), String> {
    if store.run("SELECT tls FROM gateway_forwards LIMIT 1").await.is_ok() {
        return Ok(());
    }
    store
        .run("ALTER TABLE gateway_forwards ADD COLUMN tls TEXT NOT NULL DEFAULT 'passthrough'")
        .await
        .map(|_| ())
        .map_err(|e| format!("gateway_forwards: adding the tls column: {e}"))
}

/// The stored forwards opened again (at start), each in its stored mode. A
/// `terminate` one this gateway cannot terminate, or a mode it does not
/// know, is not opened: never as `passthrough` instead.
pub async fn restore(store: &rasterizeddb_client::Client, shared: &Arc<Shared>) {
    let rows = match store.run("SELECT port, target, label, tls FROM gateway_forwards").await {
        Ok(rows) => rows,
        Err(e) => return log::warn!("the stored forwards cannot be read ({e}): none is opened"),
    };
    for r in rows.iter() {
        let (Ok(port), Ok(target)) = (r.get::<i64>(0), r.get::<String>(1)) else { continue };
        let label = r.get::<String>(2).unwrap_or_default();
        let Ok(port) = u16::try_from(port) else { continue };
        // A row from before the column (should a store hand one back
        // without the default) was a pass-through forward.
        let tls = match r.get::<Option<String>>(3) {
            Ok(None) => Some(TlsMode::Passthrough),
            Ok(Some(m)) => TlsMode::parse(&m),
            Err(_) => None,
        };
        let Some(tls) = tls else {
            log::warn!("forward {port} → {target} not opened: its stored tls mode is not one this gateway knows");
            continue;
        };
        if let Err(e) = check(shared, port, &target, tls) {
            log::warn!("forward {port} → {target} not opened: {e}");
            continue;
        }
        if let Err(e) = start(shared, port, target.clone(), label, tls).await {
            log::warn!("forward {port} → {target} ({}) not opened: {e}", tls.as_str());
        }
    }
}

#[cfg(test)]
mod new_tests {
    use super::*;

    /// One client's silent sockets are its own and its forward's to fill,
    /// not every customer's.
    #[tokio::test]
    async fn new_connections_are_bounded_by_address_and_by_forward() {
        let ip = |n: u32| std::net::IpAddr::from(std::net::Ipv4Addr::from(0xCB00_7100 + n));
        let one: Vec<New> = (0..2).map(|_| New::enter(ip(1), 1, 2).unwrap()).collect();
        assert!(New::enter(ip(1), 2, 2).is_none(), "an address's, over every forward");
        assert!(New::enter(ip(2), 1, 2).is_some(), "another's are its own");
        assert!(New::enter(ip(1), 1, 0).is_some(), "0: not counted");
        drop(one);
        let port: Vec<New> = (0..NEW_ON_A_PORT as u32).map(|i| New::enter(ip(10 + i / 200), 3, 1000).unwrap()).collect();
        assert!(New::enter(ip(9), 3, 1000).is_none(), "one forward's");
        assert!(New::enter(ip(9), 4, 1000).is_some(), "and no other's");
        drop(port);
        // A connection that lives past a login's time is not new.
        let new_for = Duration::from_millis(200);
        let relay = New::enter(ip(7), 5, 1).unwrap().during(new_for, tokio::time::sleep(new_for * 5));
        let later = async {
            assert!(New::enter(ip(7), 5, 1).is_none());
            tokio::time::sleep(new_for * 3).await;
            assert!(New::enter(ip(7), 5, 1).is_some());
        };
        tokio::join!(relay, later);
        assert!(!news().by_port.contains_key(&3), "nothing kept for nobody");
    }
}

#[cfg(all(test, feature = "firewall"))]
mod tests {
    use std::time::Duration;

    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    use crate::firewall::{self, Rule};

    fn rule(mode: &str, cidrs: &[&str]) -> Rule {
        Rule::parse(mode, &cidrs.iter().map(|c| c.to_string()).collect::<Vec<_>>(), 0).unwrap()
    }

    #[tokio::test]
    async fn a_forward_applies_its_databases_rule() {
        let fw = firewall::test_loaded();
        fw.set("fw_fwd", rule("allow", &["10.0.0.0/8"]));
        // The "shard": echoes what it reads.
        let shard = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let target = shard.local_addr().unwrap().to_string();
        let accepted = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let a2 = accepted.clone();
        tokio::spawn(async move {
            while let Ok((mut s, _)) = shard.accept().await {
                a2.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                tokio::spawn(async move {
                    let mut b = [0u8; 64];
                    while let Ok(n) = s.read(&mut b).await {
                        if n == 0 || s.write_all(&b[..n]).await.is_err() {
                            break;
                        }
                    }
                });
            }
        });
        // (One nobody has now: by the process's id, it was another's once.)
        let port = tokio::net::TcpListener::bind("[::]:0").await.unwrap().local_addr().unwrap().port();
        let shared = std::sync::Arc::new(crate::probe_shared(crate::config::Config::default()));
        super::start(&shared, port, target, "fw_fwd".into(), super::TlsMode::Passthrough).await.expect("the forward opens");
        // Over the dual-stack listener a 127.0.0.1 client is ::ffff:127.0.0.1,
        // matched as IPv4.
        let mut c = tokio::net::TcpStream::connect(("127.0.0.1", port)).await.unwrap();
        let mut b = [0u8; 8];
        let n = tokio::time::timeout(Duration::from_secs(5), c.read(&mut b)).await.expect("closed at once");
        assert!(matches!(n, Ok(0) | Err(_)), "refused: closed");
        assert_eq!(accepted.load(std::sync::atomic::Ordering::SeqCst), 0, "the shard was never dialled");
        assert_eq!(fw.refused("fw_fwd"), 1);

        fw.set("fw_fwd", rule("allow", &["127.0.0.1/32"]));
        let mut c = tokio::net::TcpStream::connect(("127.0.0.1", port)).await.unwrap();
        c.write_all(b"ping").await.unwrap();
        let mut got = [0u8; 4];
        tokio::time::timeout(Duration::from_secs(5), c.read_exact(&mut got)).await.unwrap().unwrap();
        assert_eq!(&got, b"ping", "admitted and relayed");
        // A rule that refuses it closes the open connection.
        fw.set("fw_fwd", rule("deny", &["::ffff:127.0.0.0/104"]));
        let n = tokio::time::timeout(Duration::from_secs(5), c.read(&mut b)).await.expect("closed at once");
        assert!(matches!(n, Ok(0) | Err(_)), "closed by the rule change");
        assert!(super::stop(&shared, port));
    }
}

/// A test cluster for the `terminate` mode: a "public" CA and the gateway's
/// certificate from it, a cluster CA and what it signs, shards on loopback.
#[cfg(all(test, feature = "tls", feature = "config_api"))]
pub(crate) mod test_kit {
    use std::net::SocketAddr;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex};

    use rcgen::{BasicConstraints, CertificateParams, DnType, IsCa, Issuer, KeyPair};
    use rustls::pki_types::{CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer, ServerName};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    use crate::state::Shared;

    /// The name the gateway's public certificate carries.
    pub const PUBLIC_NAME: &str = "fra.db.test";

    pub struct Ca {
        params: CertificateParams,
        key: KeyPair,
        pub der: CertificateDer<'static>,
        pub pem: String,
    }

    pub fn ca(name: &str) -> Ca {
        let key = KeyPair::generate().unwrap();
        let mut params = CertificateParams::new(Vec::<String>::new()).unwrap();
        params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
        params.distinguished_name.push(DnType::CommonName, name);
        let cert = params.self_signed(&key).unwrap();
        Ca { der: cert.der().clone(), pem: cert.pem(), params, key }
    }

    /// A certificate for `sans` (names or addresses) signed by `ca`.
    pub struct Leaf {
        pub der: CertificateDer<'static>,
        key: Vec<u8>,
        pub pem: String,
        pub key_pem: String,
    }

    impl Leaf {
        pub fn key(&self) -> PrivateKeyDer<'static> {
            PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(self.key.clone()))
        }
    }

    pub fn leaf(ca: &Ca, sans: &[&str]) -> Leaf {
        let key = KeyPair::generate().unwrap();
        let params = CertificateParams::new(sans.iter().map(|s| s.to_string()).collect::<Vec<_>>()).unwrap();
        let cert = params.signed_by(&key, &Issuer::from_params(&ca.params, &ca.key)).unwrap();
        Leaf { der: cert.der().clone(), key: key.serialize_der(), pem: cert.pem(), key_pem: key.serialize_pem() }
    }

    /// A gateway's state: one shard at `shard_ip` in its map, the cluster
    /// CA as its shard trust and, with `public`, a client certificate for
    /// [`PUBLIC_NAME`] from the public CA (in files, as configured ones are).
    pub struct Kit {
        dir: std::path::PathBuf,
        pub public_ca: Ca,
        pub cluster_ca: Ca,
        pub shared: Arc<Shared>,
    }

    impl Drop for Kit {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.dir);
        }
    }

    impl Kit {
        pub fn new(tag: &str, shard_ip: &str, public: bool) -> Kit {
            let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
            let dir = std::env::temp_dir().join(format!("rdb-gw-fwd-{}-{tag}", std::process::id()));
            std::fs::create_dir_all(&dir).unwrap();
            let (public_ca, cluster_ca) = (ca("a public CA"), ca("rasterizeddb cluster CA"));
            let path = |n: &str| dir.join(n).to_str().unwrap().to_string();
            std::fs::write(path("ca.pem"), &cluster_ca.pem).unwrap();
            let mut cfg = crate::config::Config::default();
            cfg.shard_trust = crate::config::ShardTrust::RootCa(path("ca.pem"));
            // Renewals are taken by hand in the tests (`renew`).
            cfg.tls_reload = std::time::Duration::ZERO;
            let kit = Kit { dir: dir.clone(), public_ca, cluster_ca, shared: Arc::new(crate::probe_shared(crate::config::Config::default())) };
            if public {
                kit.write_public(PUBLIC_NAME);
                cfg.tls_cert = Some(path("public.pem"));
                cfg.tls_key = Some(path("public.key"));
            }
            kit.with(cfg, shard_ip)
        }

        fn with(mut self, cfg: crate::config::Config, shard_ip: &str) -> Kit {
            let mut shared = crate::probe_shared(cfg);
            shared.tls = crate::client_tls(&shared.cfg).unwrap();
            let map = rasterizeddb_router::shard_map::ShardMap::initial(
                1,
                vec![rasterizeddb_router::ShardInfo { id: 0, addr: format!("{shard_ip}:7700"), standbys: vec![] }],
            )
            .unwrap();
            shared.map = crate::state::MapHolder::new(map, None).unwrap();
            self.shared = Arc::new(shared);
            self
        }

        fn write_public(&self, name: &str) {
            let l = leaf(&self.public_ca, &[name]);
            std::fs::write(self.dir.join("public.key"), &l.key_pem).unwrap();
            std::fs::write(self.dir.join("public.pem"), &l.pem).unwrap();
        }

        /// A renewal: the certificate files rewritten for `name`, and taken
        /// as the reload thread takes them.
        pub fn renew(&self, name: &str) {
            std::thread::sleep(std::time::Duration::from_millis(20));
            self.write_public(name);
            assert!(self.shared.tls.as_ref().unwrap().cert.reload_if_changed().unwrap(), "the renewal is taken");
        }
    }

    /// A listener standing in for a shard's: what it accepted and the
    /// plaintext it was sent.
    pub struct Shard {
        pub addr: SocketAddr,
        pub accepted: Arc<AtomicUsize>,
        pub got: Arc<Mutex<Vec<u8>>>,
    }

    impl Shard {
        pub fn accepted(&self) -> usize {
            self.accepted.load(Ordering::SeqCst)
        }
        pub fn got(&self) -> Vec<u8> {
            self.got.lock().unwrap().clone()
        }
    }

    /// A TLS listener on `bind` with `cert`: answers what it reads in upper
    /// case.
    pub async fn tls_shard(bind: &str, cert: &Leaf) -> Shard {
        let config = rustls::ServerConfig::builder().with_no_client_auth().with_single_cert(vec![cert.der.clone()], cert.key()).unwrap();
        let acceptor = tokio_rustls::TlsAcceptor::from(Arc::new(config));
        let listener = tokio::net::TcpListener::bind(bind).await.unwrap();
        let shard = Shard { addr: listener.local_addr().unwrap(), accepted: Arc::default(), got: Arc::default() };
        let (accepted, got) = (shard.accepted.clone(), shard.got.clone());
        tokio::spawn(async move {
            while let Ok((s, _)) = listener.accept().await {
                accepted.fetch_add(1, Ordering::SeqCst);
                let (acceptor, got) = (acceptor.clone(), got.clone());
                tokio::spawn(async move {
                    let Ok(mut s) = acceptor.accept(s).await else { return };
                    let mut b = [0u8; 256];
                    while let Ok(n) = s.read(&mut b).await {
                        if n == 0 {
                            break;
                        }
                        got.lock().unwrap().extend_from_slice(&b[..n]);
                        if s.write_all(&b[..n].to_ascii_uppercase()).await.is_err() {
                            break;
                        }
                    }
                });
            }
        });
        shard
    }

    /// A listener that speaks no TLS: with `greets` it sends a plaintext
    /// line first (as a broker's banner would), and it keeps what it reads.
    pub async fn plain_shard(greets: bool) -> Shard {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let shard = Shard { addr: listener.local_addr().unwrap(), accepted: Arc::default(), got: Arc::default() };
        let (accepted, got) = (shard.accepted.clone(), shard.got.clone());
        tokio::spawn(async move {
            while let Ok((mut s, _)) = listener.accept().await {
                accepted.fetch_add(1, Ordering::SeqCst);
                let got = got.clone();
                tokio::spawn(async move {
                    if greets {
                        let _ = s.write_all(b"+OK plaintext here\r\n").await;
                    }
                    let mut b = [0u8; 256];
                    while let Ok(n) = s.read(&mut b).await {
                        if n == 0 {
                            break;
                        }
                        got.lock().unwrap().extend_from_slice(&b[..n]);
                    }
                });
            }
        });
        shard
    }

    /// A client that verifies: TLS to the gateway's `port`, trusting only
    /// `ca`, expecting `name` in the certificate.
    pub async fn client(port: u16, ca: &Ca, name: &str) -> std::io::Result<tokio_rustls::client::TlsStream<tokio::net::TcpStream>> {
        connect(SocketAddr::from(([127, 0, 0, 1], port)), ca, name).await
    }

    pub async fn connect(addr: SocketAddr, ca: &Ca, name: &str) -> std::io::Result<tokio_rustls::client::TlsStream<tokio::net::TcpStream>> {
        let mut roots = rustls::RootCertStore::empty();
        roots.add(ca.der.clone()).unwrap();
        let config = rustls::ClientConfig::builder().with_root_certificates(roots).with_no_client_auth();
        let tcp = tokio::net::TcpStream::connect(addr).await?;
        tokio_rustls::TlsConnector::from(Arc::new(config)).connect(ServerName::try_from(name.to_string()).unwrap(), tcp).await
    }

    /// Sends `say` and reads as many bytes back, within 5 s.
    pub async fn exchange<S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin>(s: &mut S, say: &[u8]) -> Vec<u8> {
        s.write_all(say).await.unwrap();
        let mut got = vec![0u8; say.len()];
        tokio::time::timeout(std::time::Duration::from_secs(5), s.read_exact(&mut got)).await.expect("an answer in 5 s").unwrap();
        got
    }

    /// Whether the peer ends `s` within `secs` with nothing readable: what a
    /// refused connection looks like to its client.
    pub async fn closed_unanswered<S: tokio::io::AsyncRead + Unpin>(s: &mut S, secs: u64) -> bool {
        let mut b = [0u8; 64];
        matches!(tokio::time::timeout(std::time::Duration::from_secs(secs), s.read(&mut b)).await, Ok(Ok(0) | Err(_)))
    }

    /// A gateway port for test `n` of this process (tests run side by side).
    pub fn port(n: u16) -> u16 {
        20_000 + (std::process::id() % 9_000) as u16 + n
    }
}

#[cfg(all(test, feature = "tls", feature = "firewall"))]
mod terminate_tests {
    use tokio::io::AsyncWriteExt;

    use super::test_kit::*;
    use super::{TlsMode, start, stop};
    use crate::firewall::{self, Rule};

    const SECRET: &[u8] = b"AUTH app@db s3cret-payload\r\n";

    fn contains(hay: &[u8], needle: &[u8]) -> bool {
        hay.windows(needle.len()).any(|w| w == needle)
    }

    #[test]
    fn a_mode_is_one_of_two_words_and_mysql_and_sql_server_stay_pass_through() {
        assert_eq!(TlsMode::parse("passthrough"), Some(TlsMode::Passthrough));
        assert_eq!(TlsMode::parse("terminate"), Some(TlsMode::Terminate));
        for no in ["", "Terminate", "terminate ", "off", "tls", "true"] {
            assert_eq!(TlsMode::parse(no), None, "{no:?}");
        }
        let kit = Kit::new("check", "127.0.0.1", true);
        for tport in [3306, 1433] {
            let target = format!("127.0.0.1:{tport}");
            let e = super::check(&kit.shared, 20_001, &target, TlsMode::Terminate).unwrap_err();
            assert!(e.contains("cannot be terminated"), "{e}");
            super::check(&kit.shared, 20_001, &target, TlsMode::Passthrough).unwrap();
        }
        for tport in [6379, 7171, 9092, 5672, 1883] {
            super::check(&kit.shared, 20_001, &format!("127.0.0.1:{tport}"), TlsMode::Terminate).unwrap();
        }
        // Still only a shard of the map, in either mode.
        assert!(super::check(&kit.shared, 20_001, "127.0.0.9:6379", TlsMode::Terminate).is_err());
    }

    #[tokio::test]
    async fn a_client_verifies_the_public_certificate_and_bytes_go_both_ways() {
        let kit = Kit::new("ok", "127.0.0.1", true);
        let shard = tls_shard("127.0.0.1:0", &leaf(&kit.cluster_ca, &["127.0.0.1"])).await;
        let port = port(1);
        start(&kit.shared, port, shard.addr.to_string(), String::new(), TlsMode::Terminate).await.expect("the forward opens");
        assert_eq!(super::list().into_iter().find(|f| f.0 == port).map(|f| f.3), Some(TlsMode::Terminate));

        let mut c = client(port, &kit.public_ca, PUBLIC_NAME).await.expect("the public certificate verifies by name");
        assert_eq!(exchange(&mut c, b"ping one").await, b"PING ONE");
        assert_eq!(exchange(&mut c, b"and two").await, b"AND TWO");
        assert_eq!(shard.got(), b"ping oneand two", "the shard got the plaintext, inside its own TLS session");
        // The client's end of stream reaches the shard and the session ends.
        c.shutdown().await.unwrap();
        assert!(closed_unanswered(&mut c, 5).await);

        // It is the public certificate and no other: another name, or a
        // client that trusts the cluster CA instead, does not verify.
        assert!(client(port, &kit.public_ca, "other.db.test").await.is_err(), "the name is checked");
        assert!(client(port, &kit.cluster_ca, PUBLIC_NAME).await.is_err(), "not the shard's certificate");
        assert!(client(port, &kit.cluster_ca, "127.0.0.1").await.is_err());

        // A renewed certificate is the one the next handshake gets, as on
        // the PostgreSQL port: the acceptor is the same.
        kit.renew("renewed.db.test");
        let mut c = client(port, &kit.public_ca, "renewed.db.test").await.expect("the renewed certificate");
        assert_eq!(exchange(&mut c, b"again").await, b"AGAIN");
        assert!(client(port, &kit.public_ca, PUBLIC_NAME).await.is_err(), "the old one is gone");
        assert!(stop(&kit.shared, port));
    }

    #[tokio::test]
    async fn a_shard_that_does_not_verify_gets_nothing_and_the_client_is_closed() {
        let kit = Kit::new("bad", "127.0.0.1", true);
        let elsewhere = ca("someone else's CA");
        let self_signed = ca("self-signed");
        let cases = [
            ("signed by another CA", tls_shard("127.0.0.1:0", &leaf(&elsewhere, &["127.0.0.1"])).await),
            ("the cluster CA's, for another host", tls_shard("127.0.0.1:0", &leaf(&kit.cluster_ca, &["127.0.0.2", "shard9.internal"])).await),
            ("self-signed", tls_shard("127.0.0.1:0", &leaf(&self_signed, &["127.0.0.1"])).await),
            ("plaintext, greeting first", plain_shard(true).await),
        ];
        for (n, (what, shard)) in cases.iter().enumerate() {
            let port = port(2 + n as u16);
            start(&kit.shared, port, shard.addr.to_string(), String::new(), TlsMode::Terminate).await.expect("the forward opens");
            // The client's own handshake is with the gateway and succeeds;
            // what it then sends goes nowhere and it is closed.
            let mut c = client(port, &kit.public_ca, PUBLIC_NAME).await.expect(what);
            let _ = c.write_all(SECRET).await;
            assert!(closed_unanswered(&mut c, 5).await, "{what}: closed, nothing answered");
            assert_eq!(shard.accepted(), 1, "{what}: dialled once");
            assert!(!contains(&shard.got(), b"s3cret"), "{what}: nothing of the client's reached it");
            assert!(stop(&kit.shared, port));
        }
    }

    #[tokio::test]
    async fn a_shard_that_never_answers_the_handshake_is_given_up_on() {
        let kit = Kit::new("mute", "127.0.0.1", true);
        let shard = plain_shard(false).await;
        let port = port(6);
        start(&kit.shared, port, shard.addr.to_string(), String::new(), TlsMode::Terminate).await.unwrap();
        let mut c = client(port, &kit.public_ca, PUBLIC_NAME).await.unwrap();
        let _ = c.write_all(SECRET).await;
        let started = std::time::Instant::now();
        assert!(closed_unanswered(&mut c, super::HANDSHAKE_TIMEOUT.as_secs() + 5).await, "closed at the handshake timeout");
        assert!(started.elapsed() >= super::HANDSHAKE_TIMEOUT - std::time::Duration::from_secs(1), "not before it: {:?}", started.elapsed());
        assert!(!contains(&shard.got(), b"s3cret"), "it saw a TLS hello and nothing else");
        assert!(stop(&kit.shared, port));
    }

    #[tokio::test]
    async fn the_firewall_refuses_before_any_handshake_and_closes_on_a_rule_change() {
        let fw = firewall::test_loaded();
        let rule = |mode: &str, cidrs: &[&str]| Rule::parse(mode, &cidrs.iter().map(|c| c.to_string()).collect::<Vec<_>>(), 0).unwrap();
        fw.set("fw_term", rule("allow", &["10.0.0.0/8"]));
        let kit = Kit::new("fw", "127.0.0.1", true);
        let shard = tls_shard("127.0.0.1:0", &leaf(&kit.cluster_ca, &["127.0.0.1"])).await;
        let port = port(7);
        start(&kit.shared, port, shard.addr.to_string(), "fw_term".into(), TlsMode::Terminate).await.unwrap();

        // Refused: closed with not one byte sent (no ServerHello, no alert)
        // though the client has sent nothing either.
        let mut raw = tokio::net::TcpStream::connect(("127.0.0.1", port)).await.unwrap();
        let mut b = [0u8; 16];
        let n = tokio::time::timeout(std::time::Duration::from_secs(5), tokio::io::AsyncReadExt::read(&mut raw, &mut b)).await.expect("closed at once");
        assert!(matches!(n, Ok(0) | Err(_)), "closed before a handshake: {n:?}");
        assert!(client(port, &kit.public_ca, PUBLIC_NAME).await.is_err(), "no handshake for a refused address");
        assert_eq!(shard.accepted(), 0, "the shard was never dialled");
        assert_eq!(fw.refused("fw_term"), 2);

        fw.set("fw_term", rule("allow", &["127.0.0.1/32"]));
        let mut c = client(port, &kit.public_ca, PUBLIC_NAME).await.expect("admitted");
        assert_eq!(exchange(&mut c, b"ping").await, b"PING");
        fw.set("fw_term", rule("deny", &["::ffff:127.0.0.0/104"]));
        assert!(closed_unanswered(&mut c, 5).await, "closed by the rule change");
        assert!(stop(&kit.shared, port));
    }

    #[tokio::test]
    async fn a_gateway_that_cannot_terminate_opens_nothing_and_keeps_what_it_has() {
        let no_cert = Kit::new("nocert", "127.0.0.1", false);
        let shard = tls_shard("127.0.0.1:0", &leaf(&no_cert.cluster_ca, &["127.0.0.1"])).await;
        let target = shard.addr.to_string();
        let port = port(8);
        let e = start(&no_cert.shared, port, target.clone(), String::new(), TlsMode::Terminate).await.unwrap_err();
        assert!(e.contains("tls_cert"), "{e}");
        assert!(super::can_terminate(&no_cert.shared, &target).is_err());
        assert!(super::list().iter().all(|f| f.0 != port), "nothing was opened, in any mode");
        assert!(tokio::net::TcpStream::connect(("127.0.0.1", port)).await.is_err(), "nothing listens");

        // An open pass-through forward asked to terminate where that
        // cannot be done stays as it is.
        start(&no_cert.shared, port, target.clone(), String::new(), TlsMode::Passthrough).await.unwrap();
        assert!(start(&no_cert.shared, port, target.clone(), String::new(), TlsMode::Terminate).await.is_err());
        assert_eq!(super::list().into_iter().find(|f| f.0 == port).map(|f| f.3), Some(TlsMode::Passthrough));
        // Pass-through is the bytes as they are: the client's TLS is with
        // the shard itself, whose certificate is the cluster CA's.
        let mut c = client(port, &no_cert.cluster_ca, "127.0.0.1").await.expect("the shard's own certificate");
        assert_eq!(exchange(&mut c, b"through").await, b"THROUGH");
        assert!(stop(&no_cert.shared, port));

        // A certificate but shards not verified by a CA: no either.
        let kit = Kit::new("anytrust", "127.0.0.1", true);
        for trust in [crate::config::ShardTrust::AcceptAny, crate::config::ShardTrust::Pinned(vec!["00".repeat(32)])] {
            let mut cfg = kit.shared.cfg.clone();
            cfg.shard_trust = trust;
            let mut shared = crate::probe_shared(cfg);
            shared.tls = crate::client_tls(&shared.cfg).unwrap();
            let e = start(&std::sync::Arc::new(shared), port, target.clone(), String::new(), TlsMode::Terminate).await.unwrap_err();
            assert!(e.contains("shard_trust = ca:"), "{e}");
        }
        assert!(super::list().iter().all(|f| f.0 != port), "nothing was opened");
    }
}

#[cfg(test)]
mod restart_tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;

    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    use super::{TlsMode, start, stop};

    /// A gateway whose one shard is on 127.0.0.1, with these settings.
    fn shared(hold: bool, wait: Duration) -> Arc<crate::state::Shared> {
        let mut cfg = crate::config::Config::default();
        cfg.shard_hold = hold;
        cfg.shard_down_wait = wait;
        let mut shared = crate::probe_shared(cfg);
        let map = rasterizeddb_router::shard_map::ShardMap::initial(1, vec![rasterizeddb_router::ShardInfo { id: 0, addr: "127.0.0.1:7700".into(), standbys: vec![] }]).unwrap();
        shared.map = crate::state::MapHolder::new(map, None).unwrap();
        Arc::new(shared)
    }

    /// An echoing "shard" on `listener`; counts what it accepts.
    fn echo(listener: tokio::net::TcpListener) -> Arc<AtomicUsize> {
        let accepted = Arc::new(AtomicUsize::new(0));
        let a = accepted.clone();
        tokio::spawn(async move {
            while let Ok((mut s, _)) = listener.accept().await {
                a.fetch_add(1, Ordering::SeqCst);
                tokio::spawn(async move {
                    let mut b = [0u8; 64];
                    while let Ok(n) = s.read(&mut b).await {
                        if n == 0 || s.write_all(&b[..n]).await.is_err() {
                            break;
                        }
                    }
                });
            }
        });
        accepted
    }

    fn port(n: u16) -> u16 {
        // Apart from the other test modules' ports (theirs add up to ~10).
        20_000 + (std::process::id() % 9_000) as u16 + 500 + n
    }

    async fn ping(port: u16, secs: u64) -> Option<Vec<u8>> {
        let mut c = tokio::net::TcpStream::connect(("127.0.0.1", port)).await.ok()?;
        c.write_all(b"ping").await.ok()?;
        let mut got = [0u8; 4];
        match tokio::time::timeout(Duration::from_secs(secs), c.read_exact(&mut got)).await {
            Ok(Ok(_)) => Some(got.to_vec()),
            _ => None,
        }
    }

    /// A connection made while the shard is held waits, the shard is not
    /// dialled meanwhile, and it is relayed once the hold ends.
    #[tokio::test]
    async fn a_new_connection_waits_for_a_held_shard() {
        let shared = shared(true, Duration::ZERO);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let target = listener.local_addr().unwrap().to_string();
        let accepted = echo(listener);
        let p = port(1);
        start(&shared, p, target, String::new(), TlsMode::Passthrough).await.expect("the forward opens");
        shared.holds.hold(0, Duration::from_secs(30));
        let client = tokio::spawn(ping(p, 20));
        tokio::time::sleep(Duration::from_millis(600)).await;
        assert_eq!(accepted.load(Ordering::SeqCst), 0, "the shard is not dialled under a hold");
        assert_eq!(shared.holds.status(0).2, 1, "the connection is counted waiting");
        assert!(shared.holds.release(0));
        assert_eq!(client.await.unwrap().as_deref(), Some(&b"ping"[..]), "relayed once the hold ended");
        assert_eq!(accepted.load(Ordering::SeqCst), 1);
        assert!(stop(&shared, p));
    }

    /// A forward that is closed, or gets another target, closes what is open
    /// through it; one asked for again as it is does not.
    #[tokio::test]
    async fn a_closed_forward_closes_its_connections() {
        async fn over(c: &mut tokio::net::TcpStream) -> bool {
            matches!(tokio::time::timeout(Duration::from_secs(10), c.read(&mut [0u8; 8])).await, Ok(Ok(0) | Err(_)))
        }
        async fn echoed(c: &mut tokio::net::TcpStream) -> bool {
            let mut got = [0u8; 4];
            c.write_all(b"ping").await.is_ok() && matches!(tokio::time::timeout(Duration::from_secs(10), c.read_exact(&mut got)).await, Ok(Ok(_))) && &got == b"ping"
        }
        let shared = shared(false, Duration::ZERO);
        let mut targets = Vec::new();
        for _ in 0..2 {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            targets.push(listener.local_addr().unwrap().to_string());
            echo(listener);
        }
        let (p, other) = (port(4), port(5));
        for at in [p, other] {
            start(&shared, at, targets[0].clone(), String::new(), TlsMode::Passthrough).await.expect("the forward opens");
        }
        let connect = |at: u16| async move { tokio::net::TcpStream::connect(("127.0.0.1", at)).await.unwrap() };
        let (mut c, mut stays) = (connect(p).await, connect(other).await);
        assert!(echoed(&mut c).await && echoed(&mut stays).await);

        start(&shared, p, targets[0].clone(), "named".into(), TlsMode::Passthrough).await.unwrap();
        assert!(echoed(&mut c).await, "nothing changed");
        start(&shared, p, targets[1].clone(), "named".into(), TlsMode::Passthrough).await.unwrap();
        assert!(over(&mut c).await, "it reached the old target");
        let mut c = connect(p).await;
        assert!(echoed(&mut c).await);
        assert!(stop(&shared, p));
        assert!(over(&mut c).await);
        assert!(!stop(&shared, p));
        tokio::time::timeout(Duration::from_secs(10), async {
            while shared.drain.forwarded() != 1 {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("counted no more");
        // What the process taking over closes, once this one's listeners are gone.
        super::close_connections(p);
        assert!(echoed(&mut stays).await, "another forward's");
        super::close_connections(other);
        assert!(over(&mut stays).await);
        assert!(stop(&shared, other));
    }

    /// With `shard_down_wait_secs`, a shard that refuses (restarting) is
    /// dialled again until it answers; without it the client is closed.
    #[tokio::test]
    async fn a_new_connection_waits_for_a_restarting_shard() {
        // A port nothing listens on yet: the shard is "down".
        let target = {
            let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
            l.local_addr().unwrap().to_string()
        };

        let without = shared(false, Duration::ZERO);
        let p = port(2);
        start(&without, p, target.clone(), String::new(), TlsMode::Passthrough).await.expect("the forward opens");
        assert_eq!(ping(p, 5).await, None, "no wait: closed");
        assert!(stop(&without, p));

        let with = shared(false, Duration::from_secs(10));
        let p = port(3);
        start(&with, p, target.clone(), String::new(), TlsMode::Passthrough).await.expect("the forward opens");
        let client = tokio::spawn(ping(p, 20));
        tokio::time::sleep(Duration::from_millis(800)).await;
        let accepted = echo(tokio::net::TcpListener::bind(&target).await.unwrap());
        assert_eq!(client.await.unwrap().as_deref(), Some(&b"ping"[..]), "relayed once the shard came back");
        assert_eq!(accepted.load(Ordering::SeqCst), 1);
        assert!(stop(&with, p));
    }
}
