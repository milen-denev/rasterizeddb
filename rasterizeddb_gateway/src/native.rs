//! The native (rastcp) front end (B1a.8, `native_listen`).
//!
//! **Logins.** Under `auth = scram` each connection runs the native
//! protocol's own login (`docs/native-protocol.md`, Login): a hello naming
//! the role (and, version 2, the database), then SCRAM-SHA-256 bound to the
//! connection's TLS exporter, checked here against the role's keys from the
//! shard that holds the login, as a PostgreSQL login is. Under `auth = trust`
//! nobody logs in and every connection runs as `native_role` in
//! `native_database`.
//!
//! **Sessions.** Each client connection is one native session on its shard
//! (rshard `NativeOpen`): transaction blocks, temporary tables and sequence
//! state work as on a direct connection. A login with a per-user route
//! (G11) is locked to its shard, and its route is watched as a PostgreSQL
//! session's is: an edit ends the session once no block is open, and the
//! gateway then closes the client's connection (a request that slips in
//! first is answered `57P01`), so the client's reconnect lands wherever the
//! route now says; a paused route's new connections wait for it. A connection without a route is sent where each
//! request's `route=` option says (the home shard without one), with a
//! session per shard it reaches; a block there stays on one shard.
//!
//! **A shard's restart** is what it is for a PostgreSQL session (`session`,
//! `session_state_lost`): a new native session is given the settings and the
//! `PREPARE`d statements the client's had, and a connection whose temporary
//! tables, advisory locks or cursors are gone is ended (`57P01`), at once also
//! when idle: closed, as this protocol says nothing between two requests.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use rastcp::error::RastcpError;
use rastcp::mux::MuxClient;
use rastcp::server::TcpServerBuilder;
use rastcp::session::{AuthChannel, AuthFuture, Principal, ServerAuthenticator};
use rasterizeddb_router::key::shard_block;
use rasterizeddb_router::rshard::{self, AuthKeys, Request, Response};
use rasterizeddb_router::shard_map::ShardMap;
use rasterizeddb_router::{KeyFamily, KeyValue};

use crate::config::{AuthMode, UserRoutingMode};
use crate::drain::Stage;
use crate::hooks::{Pin, RouteWatch};
use crate::login_keys::{self, KeysFrom};
use crate::pg;
use crate::scram;
use crate::session::{STATE_LOST, Settings, reported_setting, says_setting};
use crate::state::{Identity, Shared};

/// The native error frame: `3 ‖ message` (`core::database::error_response`).
fn error(message: &str) -> Vec<u8> {
    let mut v = vec![3u8];
    v.extend_from_slice(message.as_bytes());
    v
}

/// What a connection's client has not read of its answers yet, all of them
/// together, in its database's part of the memory for them
/// (`database_reply_memory`).
struct Unread(Mutex<(usize, pg::Held)>);

/// An answer that takes no more than the error said in its place.
const SMALL: usize = 512;

impl Unread {
    fn new(held: pg::Held) -> Arc<Unread> {
        Arc::new(Unread(Mutex::new((0, held))))
    }

    /// `bytes`, counted until they are written to the client; `None` when
    /// there is no memory for them. One no longer than the error that would
    /// stand in for it is always given: a write's.
    fn answer(self: &Arc<Self>, bytes: Vec<u8>) -> Option<Answer> {
        {
            let mut unread = self.0.lock().unwrap_or_else(|e| e.into_inner());
            let all = unread.0 + bytes.len();
            if !unread.1.hold(all) {
                return (bytes.len() <= SMALL).then_some(Answer { bytes, of: None });
            }
            unread.0 = all;
        }
        Some(Answer { bytes, of: Some(self.clone()) })
    }
}

/// An answer on its way to the client. rastcp drops it once it is written, or
/// with the connection.
struct Answer {
    bytes: Vec<u8>,
    of: Option<Arc<Unread>>,
}

impl AsRef<[u8]> for Answer {
    fn as_ref(&self) -> &[u8] {
        &self.bytes
    }
}

impl Drop for Answer {
    fn drop(&mut self) {
        if let Some(of) = &self.of {
            let mut unread = of.0.lock().unwrap_or_else(|e| e.into_inner());
            let rest = unread.0.saturating_sub(self.bytes.len());
            unread.0 = rest;
            unread.1.hold(rest);
        }
    }
}

/// The shard of a request's `route=` option, if it has one.
fn route_of(req: &[u8], shared: &Shared) -> Result<Option<u32>, String> {
    let Some(rest) = req.strip_prefix(b"\x01SIMPLE:") else { return Ok(None) };
    let Some(end) = rest.iter().position(|&b| b == b';') else { return Ok(None) };
    let opts = std::str::from_utf8(&rest[..end]).map_err(|_| "native options are not UTF-8")?;
    for opt in opts.split(',') {
        let Some(v) = opt.strip_prefix("route=") else { continue };
        let map = shared.map.local();
        let block = if let Some(text) = rshard::parse_native_text_route(v) {
            let t = String::from_utf8(text).map_err(|_| "a text route key is not UTF-8")?;
            shard_block(KeyValue::Text(&t), KeyFamily::Text)?
        } else {
            let k = rshard::parse_native_route(v).ok_or_else(|| format!("malformed route option {v:?}"))?;
            shard_block(k, k.family())?
        };
        return Ok(Some(map.shard_of_block(block)));
    }
    Ok(None)
}

/// A request's statement text: after the `\x01SIMPLE[:options];` prefix, or
/// the whole request when it has none; None for a binary request.
fn statement_text(req: &[u8]) -> Option<&str> {
    let text = match req.strip_prefix(b"\x01SIMPLE") {
        Some(rest) => {
            let end = rest.iter().position(|&b| b == b';')?;
            &rest[end + 1..]
        }
        None if req.first().is_some_and(|&b| b < 0x09) => return None,
        None => req,
    };
    std::str::from_utf8(text).ok()
}

/// One link, with the address it was made for.
struct Link {
    addr: String,
    client: MuxClient,
    /// The number ([`MuxClient::connection`]) of the connection whose Hello
    /// the shard has answered; 0: of none. Until then nothing else is sent on
    /// one: the shard refuses it.
    greeted: AtomicU64,
    /// Whoever says Hello; the others wait for the answer.
    greeting: tokio::sync::Mutex<()>,
    /// The Hellos nobody answered: those that waited for one do not each
    /// try a shard that cannot be reached, one after the other.
    failed: AtomicUsize,
    /// As `core::Link`'s: the shard knows [`Request::Held`], as far as is
    /// known, and was sent it after every other request.
    rests: AtomicBool,
    resting: AtomicBool,
}

/// The front end's links to the shards, one mux connection each. A shard the
/// map moves (a placeholder taken over, a failover) gets a fresh link.
#[derive(Clone, Default)]
struct Links(Arc<Mutex<HashMap<u32, Arc<Link>>>>, Arc<Mutex<std::collections::HashSet<u32>>>, Arc<crate::limits::LinkShares>);

impl Links {
    /// One request to `shard`, saying Hello first on a fresh connection.
    /// Its bytes are the gateway's own (`hooks::GATEWAY_TRAFFIC`), or
    /// `database`'s, `statements` statements' (`on`), for an observer.
    ///
    /// With `shard_down_wait_secs`, a request of which nothing was sent
    /// (the shard could not be reached, or is stopping and refused it
    /// before effect) waits for the shard and goes again, as on the
    /// PostgreSQL front end (`core::Link::call`).
    async fn call(&self, shared: &Shared, shard: u32, req: &[u8], on: Option<(&str, u64)>) -> Result<Response, String> {
        let deadline = std::time::Instant::now() + shared.cfg.shard_down_wait;
        loop {
            match self.call_once(shared, shard, req, on).await {
                Err((true, _)) if std::time::Instant::now() < deadline && !shared.draining.load(Ordering::Acquire) => {
                    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
                }
                Ok(r) => return Ok(r),
                Err((_, e)) => return Err(e),
            }
        }
    }

    /// `Err((true, _))`: nothing of `req` was sent.
    async fn call_once(&self, shared: &Shared, shard: u32, req: &[u8], on: Option<(&str, u64)>) -> Result<Response, (bool, String)> {
        let map = shared.map.local();
        let link = {
            let info = map.shard(shard).ok_or_else(|| (false, format!("08006: shard {shard} is not in the map")))?;
            // One front end per core: this lock is the core's own.
            let mut g = self.0.lock().unwrap_or_else(|e| e.into_inner());
            match g.get(&shard) {
                Some(l) if l.addr == info.addr => l.clone(),
                _ => {
                    let client = crate::core::build_client(shared, &info.addr).map_err(|e| (false, format!("08006: {e}")))?;
                    let l = Arc::new(Link { addr: info.addr.clone(), client, greeted: AtomicU64::new(0), greeting: tokio::sync::Mutex::new(()), failed: AtomicUsize::new(0), rests: AtomicBool::new(true), resting: AtomicBool::new(false) });
                    g.insert(shard, l.clone());
                    l
                }
            }
        };
        let client = &link.client;
        // A shard that said it is stopping gets nothing more on that
        // connection (`core::Link::stopping`).
        {
            let mut stopping = self.1.lock().unwrap_or_else(|e| e.into_inner());
            if stopping.contains(&shard) {
                if client.is_connected() {
                    return Err((true, format!("08006: shard {shard} is restarting")));
                }
                stopping.remove(&shard);
            }
        }
        let (mut calls, mut in_bytes, mut out_bytes) = (0, 0, 0);
        let answer = loop {
            let connection = self.greet(shared, &map, shard, &link).await?;
            link.resting.store(false, Ordering::Release);
            let bytes = client.send(req).await.map_err(|e| (false, format!("08006: shard {shard}: {e}")))?;
            (calls, out_bytes, in_bytes) = (calls + 1, out_bytes + req.len() as u64, in_bytes + bytes.len() as u64);
            match Response::decode(&bytes) {
                // The connection was made anew under this request, and has
                // had no Hello: refused before effect, and sent once more.
                Ok(Response::Refused(r)) if r.before_effect && r.sqlstate == rshard::HELLO_FIRST && calls == 1 => {
                    // (Unless another request has greeted a newer one.)
                    let _ = link.greeted.compare_exchange(connection, 0, Ordering::AcqRel, Ordering::Acquire);
                }
                answer => break answer,
            }
        };
        // This front end's links are not compressed: plain is wire.
        match (on, &shared.hooks.observer) {
            (Some((database, statements)), Some(o)) => o.shard_traffic(
                database,
                &crate::meter::Traffic { calls, statements, out_plain: out_bytes, out_wire: out_bytes, in_plain: in_bytes, in_wire: in_bytes },
            ),
            _ => crate::meter::record_unmetered(out_bytes as usize, out_bytes as usize, in_bytes as usize, in_bytes as usize),
        }
        match answer.map_err(|e| (false, format!("08P01: shard {shard}: {e}")))? {
            Response::Refused(r) if r.before_effect && r.sqlstate == rshard::STOPPING => Err(self.stops(shard)),
            other => Ok(other),
        }
    }

    /// `shard` said that it is stopping: nothing more is sent on this
    /// connection to it.
    fn stops(&self, shard: u32) -> (bool, String) {
        self.1.lock().unwrap_or_else(|e| e.into_inner()).insert(shard);
        (true, format!("08006: shard {shard} is restarting"))
    }

    /// The connection of `link` that is open and has had its Hello; says it on
    /// one that has not, once for all the requests that wait for it. Nothing
    /// of a request was sent when it fails.
    async fn greet(&self, shared: &Shared, map: &ShardMap, shard: u32, link: &Link) -> Result<u64, (bool, String)> {
        let greeted = || link.client.connection().filter(|c| *c == link.greeted.load(Ordering::Acquire));
        if let Some(connection) = greeted() {
            return Ok(connection);
        }
        let failed = link.failed.load(Ordering::Acquire);
        let _greeting = link.greeting.lock().await;
        // Said by another request meanwhile.
        if let Some(connection) = greeted() {
            return Ok(connection);
        }
        if link.failed.load(Ordering::Acquire) != failed {
            return Err((true, format!("08006: shard {shard} cannot be reached")));
        }
        link.resting.store(false, Ordering::Release);
        let hello = Request::Hello {
            cluster_id: map.cluster_id(),
            gateway: shared.cfg.gateway_name.clone(),
            map_epoch: map.epoch(),
            map_digest: map.digest(),
        }
        .encode();
        let b = link.client.send(&hello).await.map_err(|e| {
            link.failed.fetch_add(1, Ordering::AcqRel);
            (true, format!("08006: shard {shard}: {e}"))
        })?;
        crate::meter::record_unmetered(hello.len(), hello.len(), b.len(), b.len());
        if let Ok(Response::Refused(r)) = Response::decode(&b)
            && r.before_effect
            && r.sqlstate == rshard::STOPPING
        {
            return Err(self.stops(shard));
        }
        link.rests.store(true, Ordering::Release);
        // Lost again already, it is no greeted one; replaced already, the
        // shard refuses the next request on it, which is then greeted again.
        let connection = link.client.connection().unwrap_or(0);
        link.greeted.store(connection, Ordering::Release);
        Ok(connection)
    }

    /// The connection to `shard` that is open now: the address it is to, and
    /// its number there.
    fn connection(&self, shard: u32) -> Option<(String, u64)> {
        let links = self.0.lock().unwrap_or_else(|e| e.into_inner());
        let link = links.get(&shard)?;
        Some((link.addr.clone(), link.client.connection()?))
    }
}

impl Links {
    /// As `core::Core::rest_on_holds`, for this front end's links.
    async fn rest_on_holds(self, shared: Arc<Shared>) {
        let mut changes = shared.holds.changes();
        loop {
            for shard in shared.holds.resting(&mut changes).await {
                self.rest(shard).await;
            }
        }
    }

    /// As `core::Link::rest`.
    async fn rest(&self, shard: u32) {
        let link = self.0.lock().unwrap_or_else(|e| e.into_inner()).get(&shard).cloned();
        let Some(link) = link else { return };
        let stopping = self.1.lock().unwrap_or_else(|e| e.into_inner()).contains(&shard);
        let greeted = link.client.connection().is_some_and(|c| c == link.greeted.load(Ordering::Acquire));
        if stopping || !greeted || !link.rests.load(Ordering::Acquire) || link.resting.swap(true, Ordering::AcqRel) {
            return;
        }
        let ask = Request::Held.encode();
        let Ok(Ok(bytes)) = tokio::time::timeout(Duration::from_secs(2), link.client.send(&ask)).await else {
            link.resting.store(false, Ordering::Release);
            return;
        };
        crate::meter::record_unmetered(ask.len(), ask.len(), bytes.len(), bytes.len());
        match Response::decode(&bytes) {
            Ok(Response::Refused(r)) if r.sqlstate == rshard::PROTOCOL => link.rests.store(false, Ordering::Release),
            Ok(Response::Refused(r)) if r.sqlstate == rshard::STOPPING => {
                self.1.lock().unwrap_or_else(|e| e.into_inner()).insert(shard);
            }
            Ok(Response::Refused(_)) => link.greeted.store(0, Ordering::Release),
            _ => {}
        }
    }
}

// --------------------------------------------------------------- login

const C_HELLO: u8 = 0x01;
const C_SASL_INITIAL: u8 = 0x02;
const C_SASL_FINAL: u8 = 0x03;
const S_OK: u8 = 0x00;
const S_SASL: u8 = 0x01;
const S_CONTINUE: u8 = 0x02;
const S_ERROR: u8 = 0xFF;

/// The native login, checked against the shards' roles.
struct NativeScram {
    shared: Arc<Shared>,
    links: Links,
    /// The database of a version-1 hello, which names none.
    default_database: String,
    /// The sessions of logins just done, by client, for their connections,
    /// which rastcp opens with the principal alone.
    ready: Ready,
}

type Ready = Arc<Mutex<HashMap<std::net::SocketAddr, Opened>>>;

/// How long a client may keep its login waiting, all its messages together.
const CLIENT_HAS: Duration = Duration::from_secs(10);

/// What is left of [`CLIENT_HAS`].
struct ClientTime(Duration);

impl ClientTime {
    async fn recv(&mut self, channel: &mut AuthChannel<'_>) -> Result<Vec<u8>, RastcpError> {
        let began = std::time::Instant::now();
        let read = tokio::time::timeout(self.0, channel.recv()).await;
        self.0 = self.0.saturating_sub(began.elapsed());
        read.unwrap_or_else(|_| Err(RastcpError::AuthenticationError("the client did not finish its login in time".into())))
    }

    async fn text(&mut self, channel: &mut AuthChannel<'_>, tag: u8) -> Result<String, RastcpError> {
        let m = self.recv(channel).await?;
        match m.split_first() {
            Some((t, rest)) if *t == tag => {
                String::from_utf8(rest.to_vec()).map_err(|_| RastcpError::AuthenticationError("a SCRAM message is not UTF-8".into()))
            }
            _ => Err(RastcpError::AuthenticationError("unexpected login message".into())),
        }
    }
}

/// While the gateway waits for a shard, a login is not one that keeps the
/// gateway waiting (`state::Logins`): its place is no other's.
struct Asking<'a>(&'a Shared, Option<std::net::SocketAddr>);

impl<'a> Asking<'a> {
    fn of(shared: &'a Shared, channel: &AuthChannel<'_>) -> Asking<'a> {
        let client = channel.peer().socket_addr();
        if let Some(client) = client {
            shared.logins.set_silent(client, false);
        }
        Asking(shared, client)
    }
}

impl Drop for Asking<'_> {
    fn drop(&mut self) {
        if let Some(client) = self.1 {
            self.0.logins.set_silent(client, true);
        }
    }
}

/// A session a login has opened on its client's shard, closed there unless
/// it is taken.
struct Opened {
    links: Links,
    shared: Arc<Shared>,
    shard: u32,
    session: Option<u64>,
}

impl Opened {
    fn take(mut self) -> u64 {
        self.session.take().expect("taken once")
    }
}

impl Drop for Opened {
    fn drop(&mut self) {
        if let Some(session) = self.session.take()
            && let Ok(rt) = tokio::runtime::Handle::try_current()
        {
            let (links, shared, shard) = (self.links.clone(), self.shared.clone(), self.shard);
            rt.spawn(async move {
                let close = Request::CloseSession { session }.encode();
                let _ = tokio::time::timeout(Duration::from_secs(5), links.call(&shared, shard, &close, None)).await;
            });
        }
    }
}

impl std::fmt::Debug for NativeScram {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("NativeScram")
    }
}

/// `[0x01][version][u16 user][user]` (version 1) or with `[u16
/// database][database]` after it (version 2), lengths little-endian.
fn parse_hello(m: &[u8]) -> Result<(String, Option<String>), String> {
    if m.len() < 4 || m[0] != C_HELLO {
        return Err("malformed hello".into());
    }
    let names_database = match m[1] {
        1 => false,
        2 => true,
        v => return Err(format!("unsupported authentication protocol version {v}")),
    };
    let field = |at: usize| -> Result<(String, usize), String> {
        let h = m.get(at..at + 2).ok_or("malformed hello")?;
        let end = at + 2 + u16::from_le_bytes([h[0], h[1]]) as usize;
        let text = std::str::from_utf8(m.get(at + 2..end).ok_or("malformed hello")?).map_err(|_| "a hello name is not UTF-8")?;
        Ok((text.to_string(), end))
    };
    let (user, end) = field(2)?;
    let (database, end) = if names_database {
        let (d, end) = field(end)?;
        if d.is_empty() {
            return Err("the hello names an empty database".into());
        }
        (Some(d), end)
    } else {
        (None, end)
    };
    if end != m.len() {
        return Err("malformed hello".into());
    }
    Ok((user, database))
}

impl NativeScram {
    async fn say_no(channel: &mut AuthChannel<'_>, message: &str) -> RastcpError {
        let mut m = vec![S_ERROR];
        m.extend_from_slice(message.as_bytes());
        let _ = channel.send(&m).await;
        RastcpError::AuthenticationError(message.to_string())
    }

    /// A wrong password, an unknown role and one that may not log in are
    /// told the same, after the same delay.
    async fn refuse(channel: &mut AuthChannel<'_>, user: &str) -> RastcpError {
        tokio::time::sleep(Duration::from_millis(250)).await;
        Self::say_no(channel, &format!("authentication failed for user \"{user}\"")).await
    }

    async fn keys(&self, database: &str, role: &str) -> Result<AuthKeys, String> {
        let from = KeysFrom::of(&self.shared, &self.shared.map.local(), database, role);
        from.read(&self.shared, self.ask(&from)).await
    }

    /// What each of the shards `from` names answers.
    async fn ask(&self, from: &KeysFrom) -> Vec<Result<AuthKeys, String>> {
        let mut calls = Vec::with_capacity(from.shards.len());
        for &id in &from.shards {
            calls.push(self.ask_shard(id, &from.ask));
        }
        login_keys::all(calls).await
    }

    async fn ask_shard(&self, shard: u32, req: &[u8]) -> Result<AuthKeys, String> {
        match self.links.call(&self.shared, shard, req, None).await? {
            Response::AuthKeys(k) => Ok(k),
            Response::Refused(r) => Err(format!("{}: {}", r.sqlstate_str(), r.message)),
            other => Err(format!("unexpected reply kind {:#04x} to AuthFetch", other.kind())),
        }
    }

    /// Opens the session of a login locked to its shard before the client is
    /// told that it is logged in, as the PostgreSQL port does
    /// (`Session::open_at_login`): `Err` is the login's answer. A shard that
    /// is away or held refuses nobody: the first request opens it then.
    async fn open_session(&self, database: &str, user: &str, multiplexed: bool) -> Result<Option<Opened>, String> {
        let shared = &self.shared;
        if shared.cfg.user_routing == UserRoutingMode::Off {
            return Ok(None);
        }
        let Pin::Shard(shard) = shared.hooks.user_routing.pin(database, user) else { return Ok(None) };
        if shared.holds.until(Some(shard)).is_some() || self.links.connection(shard).is_none() {
            return Ok(None);
        }
        let (links, shared, database, role, session) = (self.links.clone(), shared.clone(), database.to_string(), user.to_string(), session_id());
        let ask = Request::NativeOpen { session, database: database.clone(), role: role.clone(), pinned: true, multiplexed }.encode();
        // In a task of its own: what is opened once nobody waits for it any
        // more is closed again.
        let opening = tokio::spawn(async move {
            match links.call_once(&shared, shard, &ask, Some((&database, 0))).await {
                Ok(Response::Done) => Ok(Some(Opened { links, shared, shard, session: Some(session) })),
                Ok(Response::Refused(r)) if login_keys::is_refusal(r.sqlstate_str()) => {
                    if login_keys::ends_keys(r.sqlstate_str()) {
                        shared.auth.forget(&database, &role);
                    }
                    Err(format!("{}: {}", r.sqlstate_str(), r.message))
                }
                _ => Ok(None),
            }
        });
        match tokio::time::timeout(login_keys::ANSWERED_IN, opening).await {
            Ok(opened) => opened.unwrap_or(Ok(None)),
            Err(_) => Err(format!("08006: shard {shard} did not answer the login within {} s", login_keys::ANSWERED_IN.as_secs())),
        }
    }

    async fn run(&self, channel: &mut AuthChannel<'_>) -> Result<Principal, RastcpError> {
        let mut client = ClientTime(CLIENT_HAS);
        let hello = client.recv(channel).await?;
        let (user, named) = match parse_hello(&hello) {
            Ok(h) => h,
            Err(e) => return Err(Self::say_no(channel, &e).await),
        };
        if user.is_empty() {
            return Err(Self::refuse(channel, &user).await);
        }
        let database = named.unwrap_or_else(|| self.default_database.clone());
        // The same for every name, so said before any is looked up: its time
        // says nothing about them.
        channel.send(&[S_SASL]).await?;
        // Before the keys are read: a drop of the database from here on ends
        // the connection.
        let since = self.shared.ended.now();
        // The firewall. Only a database with a rule refuses anyone, so a
        // refusal said here would tell that it exists: the exchange goes on,
        // and fails as with a wrong password whatever the client proves.
        #[cfg(feature = "firewall")]
        let admitted = crate::firewall::global().admit(&database, channel.peer().socket_addr().map(|a| a.ip()), "native");
        #[cfg(not(feature = "firewall"))]
        let admitted = true;
        let asking = Asking::of(&self.shared, channel);
        let keys = self.keys(&database, &user).await;
        drop(asking);
        let client_first = client.text(channel, C_SASL_INITIAL).await?;
        let keys = match keys {
            Ok(k) => k,
            Err(e) => return Err(Self::say_no(channel, &format!("08006: the shard cannot be reached to authenticate: {e}")).await),
        };
        let verifier = if keys.found && keys.can_login && !self.shared.cfg.hides_operator(&database, &user) {
            scram::Verifier { iterations: keys.iterations, salt: keys.salt.clone(), stored_key: keys.stored_key, server_key: keys.server_key, real: admitted }
        } else {
            scram::Verifier::fake(&database, &user, &self.shared.salt_secret)
        };
        let binding: [u8; 32] = *channel.channel_binding();
        let (ex, server_first) = match scram::server_first_exporter(&client_first, &verifier, &scram::nonce()) {
            Ok(v) => v,
            Err(e) => return Err(Self::say_no(channel, &e).await),
        };
        let mut m = vec![S_CONTINUE];
        m.extend_from_slice(server_first.as_bytes());
        channel.send(&m).await?;
        let client_final = client.text(channel, C_SASL_FINAL).await?;
        let Ok(server_final) = scram::server_final(&ex, &client_final, &verifier, Some(&binding)) else {
            // A cached key may be stale: the next attempt fetches afresh.
            self.shared.auth.forget(&database, &user);
            return Err(Self::refuse(channel, &user).await);
        };
        // Told now, and not to the first request. Its places are taken when
        // rastcp opens the session, just after this.
        if let Err(why) = places(&self.shared, &database, &user) {
            return Err(Self::say_no(channel, &format!("53300: {why}")).await);
        }
        let asking = Asking::of(&self.shared, channel);
        let opened = match self.open_session(&database, &user, channel.multiplexed()).await {
            Ok(opened) => opened,
            Err(why) => return Err(Self::say_no(channel, &why).await),
        };
        // For the session, which rastcp opens with the principal alone.
        if let Some(client) = channel.peer().socket_addr() {
            self.shared.proven.keep(client, Identity { role_epoch: keys.role_epoch, since });
        }
        let mut m = vec![S_OK];
        m.extend_from_slice(server_final.as_bytes());
        // Its session is counted where nothing can be waited for.
        self.shared.count_elsewhere(&database).await;
        drop(asking);
        channel.send(&m).await?;
        // Last, with nothing waited for before the connection takes it.
        if let (Some(client), Some(opened)) = (channel.peer().socket_addr(), opened) {
            self.ready.lock().unwrap_or_else(|e| e.into_inner()).insert(client, opened);
        }
        Ok(Principal::new(user, false).in_database(database))
    }
}

impl ServerAuthenticator for NativeScram {
    fn authenticate<'a>(&'a self, channel: &'a mut AuthChannel<'_>) -> AuthFuture<'a, Principal> {
        Box::pin(self.run(channel))
    }
}

/// A connection that has not logged in yet, among those of the PostgreSQL
/// port (`state::Logins`): so many in all and from one address, and the
/// oldest ends when its place is needed.
struct Entering {
    place: crate::state::LoggingIn,
    shared: Arc<Shared>,
}

impl Drop for Entering {
    fn drop(&mut self) {
        self.shared.logins.native.fetch_sub(1, Ordering::AcqRel);
    }
}

impl rastcp::server::Admitted for Entering {
    fn ended(&self) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send + '_>> {
        Box::pin(self.place.ended())
    }
}

struct Entrance(Arc<Shared>);

impl rastcp::server::Admission for Entrance {
    fn admit(&self, peer: rastcp::net::Peer) -> Option<Box<dyn rastcp::server::Admitted>> {
        let place = crate::state::Logins::enter(&self.0, peer.socket_addr().map(|a| a.ip()))?;
        place.set_silent(true);
        if let Some(client) = peer.socket_addr() {
            place.is_of(client);
        }
        self.0.logins.native.fetch_add(1, Ordering::AcqRel);
        Some(Box::new(Entering { place, shared: self.0.clone() }))
    }
}

/// How many sessions the native port takes, on all cores: `max_sessions`,
/// and no more than half of the connections the process has files for. The
/// others are for the PostgreSQL port and for who logs in.
fn native_sessions(shared: &Shared) -> usize {
    let files = rastcp::server::connections_the_files_allow();
    // Off unix that is a number of its own, and not what a limit allows.
    let most = if cfg!(unix) { files / 2 } else { files };
    most.min(shared.cfg.max_sessions).max(1)
}

/// The places of a session of `role` in `database`: in the database's count
/// (limits.rs) and at the port. A gateway without routed logins has one
/// owner, who may have all of the port.
fn places(shared: &Shared, database: &str, role: &str) -> Result<(crate::limits::SessionSlot, crate::limits::Seat), String> {
    let slot = shared.hooks.limits.of(database).session().map_err(|()| crate::limits::too_many_sessions(database))?;
    let customer = shared.cfg.user_routing != UserRoutingMode::Off && !shared.cfg.is_operator(database, role);
    let seat = shared.native_port.seat(native_sessions(shared), customer.then_some(database))?;
    Ok((slot, seat))
}

/// How long a connection there was no place for stays open, to be told so at
/// its first request.
const NO_PLACE_STAYS: Duration = Duration::from_secs(1);

// ------------------------------------------------------------ sessions

static NEXT_SESSION: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);

/// A fresh native session id: the front end's own range, apart from the
/// cores' (`Core::session_id` puts the core id in the top 16 bits).
fn session_id() -> u64 {
    0xFFFF_0000_0000_0000 | NEXT_SESSION.fetch_add(1, Ordering::Relaxed)
}

enum Phase {
    /// No request yet: nothing is open on a shard.
    New,
    /// No request yet: the session its login has opened.
    Ready(Opened),
    Open {
        /// Locked to this shard by the login's route.
        pinned: Option<u32>,
        /// The native session on each shard the connection reached.
        sessions: HashMap<u32, u64>,
    },
    /// Ended (its route was edited, or the open was refused): every request
    /// is answered with this.
    Closed(String),
}

/// What the connection's shard sessions hold, as the shards last said
/// (`rshard`, "What a session holds"): the same as a PostgreSQL session keeps
/// (`session::Session`). The values are never logged.
#[derive(Default)]
struct Kept {
    settings: Settings,
    /// Each shard's `PREPARE`d statements.
    prepared: HashMap<u32, Settings>,
    /// The sessions no other can stand in for, and the connection each is on.
    bound: HashMap<u32, (u64, Option<(String, u64)>)>,
    been_on: std::collections::HashSet<u32>,
    /// There was no memory for some of it.
    kept_back: bool,
    /// Some of what the client had is gone.
    lost: bool,
    /// [`Inner::watch_state`] runs.
    watched: bool,
    /// The places of `bound` in a hold's `pinned`.
    counted: HashMap<u32, crate::drain::Counted>,
}

impl Kept {
    fn bytes(&self) -> usize {
        self.settings.bytes() + self.prepared.values().map(Settings::bytes).sum::<usize>()
    }

    /// Takes in what a shard said of `session`; `room` says whether so many
    /// bytes may be kept in all.
    fn take(&mut self, shard: u32, session: u64, at: Option<(String, u64)>, reports: Vec<(String, String)>, mut room: impl FnMut(usize) -> bool) {
        for (name, value) in reports {
            match name.as_str() {
                rshard::SESSION_STATE if value.is_empty() && !self.kept_back => {
                    self.bound.remove(&shard);
                }
                rshard::SESSION_STATE => {
                    self.bound.insert(shard, (session, at.clone()));
                }
                rshard::SESSION_SET => match reported_setting(&value) {
                    Some(Ok((name, msg))) => {
                        if room(self.bytes() + Settings::cost(name, &msg)) {
                            self.settings.put(name.to_string(), &msg);
                        } else {
                            self.settings.remove(name);
                            self.kept_back = true;
                        }
                    }
                    Some(Err(name)) => self.settings.forget(|n| says_setting(n, name)),
                    None => {}
                },
                rshard::SESSION_PREPARED => {
                    let Some((name, text)) = rshard::read_prepared_report(&value) else { continue };
                    let msg = crate::fanout::query_message(text);
                    if !text.is_empty() && room(self.bytes() + Settings::cost(name, &msg)) {
                        self.prepared.entry(shard).or_default().put(name.to_string(), &msg);
                    } else {
                        self.kept_back |= !text.is_empty();
                        if let Some(p) = self.prepared.get_mut(&shard) {
                            p.remove(name);
                        }
                    }
                }
                _ => {}
            }
        }
        if self.kept_back {
            self.bound.insert(shard, (session, at));
        }
        room(self.bytes());
    }

    /// The statements that give a new session on `shard` what the client's
    /// had there.
    fn texts(&self, shard: u32) -> Vec<String> {
        let mut msgs = self.settings.messages();
        if let Some(p) = self.prepared.get(&shard) {
            msgs.extend_from_slice(&p.messages());
        }
        pg::messages(&msgs).filter_map(|(_, m)| pg::parse_query(m)).map(str::to_string).collect()
    }
}

/// A client's request for notices, the first of its connection.
const NOTICES: &[u8] = b"\x01NOTICES;";

/// `answer`, one to [`NOTICES`], with this gateway's promise about `57P03` in
/// it (`pg::EXACT_REFUSALS`): what the PostgreSQL port says at login. An answer
/// of another form is an error, and stays as it is.
fn says_exact(mut answer: Vec<u8>) -> Vec<u8> {
    if answer.first() == Some(&4) {
        let mut said = Vec::new();
        pg::parameter_status(&mut said, pg::EXACT_REFUSALS.0, pg::EXACT_REFUSALS.1);
        drop(answer.splice(1..1, said));
    }
    answer
}

/// Whether `answer` is an error: in its own form, or as the ErrorResponse
/// among the messages that answer a `SIMPLE` request.
fn says_error(answer: &[u8]) -> bool {
    match answer.split_first() {
        Some((3, _)) => true,
        Some((4, said)) => pg::messages(said).any(|(t, _)| t == b'E'),
        _ => false,
    }
}

/// How soon a connection whose state is gone is closed.
const STATE_LOOKED_AT: Duration = Duration::from_millis(250);

struct Inner {
    shared: Arc<Shared>,
    links: Links,
    role: String,
    database: String,
    multiplexed: bool,
    phase: tokio::sync::Mutex<Phase>,
    /// The session its login opened has run nothing yet: another can stand in
    /// for it when its shard has restarted since.
    unused: AtomicBool,
    /// Requests forwarded and not answered yet.
    inflight: AtomicUsize,
    /// The pinned session holds an open block (counted in its route).
    in_block: AtomicBool,
    /// The client asked for notices: every session opened for it asks too.
    notices: AtomicBool,
    /// With `shard_hold`: an open block's place in the count of busy
    /// sessions (`state::Holds`).
    block_busy: std::sync::Mutex<Option<crate::state::Busy>>,
    /// ...and what a hold shows of its work, and may end.
    work: Option<crate::state::Working>,
    /// A request ended: what a route edit waits on.
    idle: tokio::sync::Notify,
    route: std::sync::OnceLock<Arc<RouteWatch>>,
    /// The connection ended.
    gone: AtomicBool,
    gone_notify: tokio::sync::Notify,
    watched: AtomicBool,
    /// Closes the client's connection (a drained route).
    closer: rastcp::server::ConnectionCloser,
    /// The `role_epoch` of the keys the login was proven against, where its
    /// shard is asked for it again (`Shared::checks_identity`).
    epoch: Option<u64>,
    /// Ends the watch for a drop of the database, and for the gateway's stop.
    drop_stop: Arc<tokio::sync::Notify>,
    /// The connection is closed at once: a running request is answered with
    /// why, its own answer not waited for.
    cut_off: tokio::sync::Notify,
    /// Counted among the native sessions (`drain`).
    _open: crate::drain::Counted,
    /// Ends the firewall's watch of this connection.
    #[cfg(feature = "firewall")]
    fw_stop: Arc<tokio::sync::Notify>,
    /// The connection's place in its database's count (limits.rs); `None`
    /// when the database held its cap (the connection is closed).
    slot: Option<crate::limits::SessionSlot>,
    /// Its place at the port.
    _seat: Option<crate::limits::Seat>,
    /// Its answers the client has not read.
    unread: Arc<Unread>,
    /// What its sessions hold, and the count of its memory.
    kept: Mutex<(Kept, pg::Held)>,
    /// The customer's part of the link to the shard it is locked to.
    link_share: std::sync::OnceLock<Arc<crate::limits::LinkShare>>,
}

/// One client connection (rastcp's `run_with_session`).
struct NativeConn(Arc<Inner>);

impl Drop for NativeConn {
    fn drop(&mut self) {
        // rastcp drops a session only once its last request has finished.
        let inner = self.0.clone();
        inner.gone.store(true, Ordering::Release);
        inner.drop_stop.notify_one();
        #[cfg(feature = "firewall")]
        inner.fw_stop.notify_one();
        if inner.watched.load(Ordering::Acquire) {
            inner.gone_notify.notify_one();
        } else if let Ok(rt) = tokio::runtime::Handle::try_current() {
            rt.spawn(async move {
                // What the login began may still run ([`Inner::settle`]), and
                // have the route watched.
                drop(inner.phase.lock().await);
                if inner.watched.load(Ordering::Acquire) {
                    inner.gone_notify.notify_one();
                } else {
                    inner.finish(None).await;
                }
            });
        }
    }
}

impl Inner {
    /// Resolves the login's place (waiting while its route is paused) and
    /// watches its route.
    async fn open(self: &Arc<Self>) -> Result<Option<u32>, String> {
        let shared = &self.shared;
        let mode = shared.cfg.user_routing;
        if mode == UserRoutingMode::Off {
            return Ok(None);
        }
        let deadline = std::time::Instant::now() + shared.cfg.route_pause_wait;
        loop {
            let watch = shared.hooks.user_routing.watch(&self.database, &self.role);
            let seen = watch.as_ref().map(|w| w.subscribe());
            match shared.hooks.user_routing.pin(&self.database, &self.role) {
                Pin::Shard(id) => {
                    if let (Some(w), Some(rx)) = (watch, seen) {
                        w.opened();
                        let _ = self.route.set(w);
                        self.watched.store(true, Ordering::Release);
                        let me = self.clone();
                        tokio::spawn(async move { me.watch(rx).await });
                    }
                    return Ok(Some(id));
                }
                Pin::Paused(_) if std::time::Instant::now() < deadline => tokio::time::sleep(Duration::from_millis(100)).await,
                Pin::Paused(_) => {
                    return Err(format!("57P03: database \"{}\" is being moved or edited by the operator; retry shortly", self.database));
                }
                Pin::Refuse(m) => return Err(format!("28000: {m}")),
                Pin::None if mode == UserRoutingMode::Require => {
                    return Err(format!("28000: role \"{}\" is not mapped to a shard on this gateway", self.role));
                }
                Pin::None => return Ok(None),
            }
        }
    }

    /// The connection's place, resolved at its first request or, where its
    /// login has opened its session, before that: that session, if it is on
    /// the shard the route names now.
    async fn begin(self: &Arc<Self>, phase: &mut Phase) -> Option<Opened> {
        if !matches!(phase, Phase::New | Phase::Ready(_)) {
            return None;
        }
        let was = std::mem::replace(phase, Phase::New);
        match self.open().await {
            Ok(pinned) => {
                *phase = Phase::Open { pinned, sessions: HashMap::new() };
                match was {
                    Phase::Ready(opened) if pinned == Some(opened.shard) => Some(opened),
                    _ => None,
                }
            }
            Err(e) => {
                *phase = Phase::Closed(e);
                None
            }
        }
    }

    /// Takes up the session the login has opened: its route is watched from
    /// here on, as it is for one that ran a request.
    async fn settle(self: Arc<Self>) {
        let mut phase = self.phase.lock().await;
        if self.gone.load(Ordering::Acquire) || !matches!(*phase, Phase::Ready(_)) {
            return;
        }
        if let Some(opened) = self.begin(&mut phase).await {
            let shard = opened.shard;
            // Where it cannot be used the next request opens another, or is
            // told why.
            let _ = self.session_on(phase, shard, Some(opened), false).await;
        }
    }

    /// The connection's session on `shard`, opened there if it has none
    /// (`ready`: its login has); `Err` is the request's answer.
    /// `asks_notices`: the request is the one for notices itself.
    async fn session_on<'a>(
        self: &Arc<Self>,
        mut phase: tokio::sync::MutexGuard<'a, Phase>,
        shard: u32,
        ready: Option<Opened>,
        asks_notices: bool,
    ) -> Result<(tokio::sync::MutexGuard<'a, Phase>, u64), Vec<u8>> {
        let (pinned, known) = match &*phase {
            Phase::Open { pinned, sessions } => (*pinned, sessions.get(&shard).copied()),
            Phase::Closed(m) => return Err(error(m)),
            Phase::New | Phase::Ready(_) => return Err(error("XX000: the connection was not begun")),
        };
        if let Some(id) = known {
            return Ok((phase, id));
        }
        let id = match ready {
            Some(opened) => opened.take(),
            None => {
                let id = session_id();
                let open = Request::NativeOpen {
                    session: id,
                    database: self.database.clone(),
                    role: self.role.clone(),
                    pinned: pinned.is_some(),
                    multiplexed: self.multiplexed,
                }
                .encode();
                match self.links.call(&self.shared, shard, &open, Some((&self.database, 0))).await {
                    Ok(Response::Done) => {}
                    Ok(Response::Refused(r)) => return Err(error(&format!("{}: {}", r.sqlstate_str(), r.message))),
                    Ok(_) => return Err(error("XX000: unexpected reply from the shard")),
                    Err(e) => return Err(error(&e)),
                }
                id
            }
        };
        let sessions = |phase: &mut Phase, with: Option<u64>| {
            if let Phase::Open { sessions, .. } = phase {
                match with {
                    Some(id) => sessions.insert(shard, id),
                    None => sessions.remove(&shard),
                };
            }
        };
        sessions(&mut phase, Some(id));
        // Checked on the shard whose keys they were.
        if let Some(epoch) = self.epoch
            && shard == pinned.unwrap_or_else(|| self.shared.home(&self.shared.map.local()))
        {
            match self.login_stands(shard, epoch).await {
                Ok(true) => {}
                Ok(false) => {
                    let message = format!("57P01: {}", crate::state::ended_message(&self.database));
                    self.shared.auth.forget(&self.database, &self.role);
                    let open = match std::mem::replace(&mut *phase, Phase::Closed(message.clone())) {
                        Phase::Open { sessions, .. } => sessions,
                        _ => HashMap::new(),
                    };
                    drop(phase);
                    self.close_sessions(open).await;
                    self.closer.close();
                    return Err(error(&message));
                }
                // Not known: no session, and the next request asks again.
                Err(e) => {
                    sessions(&mut phase, None);
                    self.close_sessions(HashMap::from([(shard, id)])).await;
                    return Err(error(&e));
                }
            }
        }
        if self.shared.cfg.end_lost_sessions
            && let Err(message) = self.give_again(shard, id).await
        {
            sessions(&mut phase, None);
            drop(phase);
            self.close_in_time(shard, id).await;
            if self.state_lost() {
                self.end_state_lost().await;
            }
            return Err(error(&message));
        }
        if self.notices.load(Ordering::Acquire) && !asks_notices {
            self.ask_notices_again(shard, id).await;
        }
        Ok((phase, id))
    }

    /// Until the route is edited (or the connection ends), then until no
    /// request is running and no block is open: the session ends there.
    async fn watch(self: Arc<Self>, mut rx: tokio::sync::watch::Receiver<u64>) {
        tokio::select! {
            _ = rx.changed() => {}
            _ = self.gone_notify.notified() => return self.finish(None).await,
        }
        let message = format!(
            "57P01: terminating connection: the operator is editing database \"{}\"; reconnect",
            self.database
        );
        loop {
            let notified = self.idle.notified();
            if self.gone.load(Ordering::Acquire) {
                break;
            }
            {
                let mut phase = self.phase.lock().await;
                if self.inflight.load(Ordering::Acquire) == 0 && !self.in_block.load(Ordering::Acquire) {
                    let sessions = match std::mem::replace(&mut *phase, Phase::Closed(message.clone())) {
                        Phase::Open { sessions, .. } => sessions,
                        _ => HashMap::new(),
                    };
                    drop(phase);
                    self.close_sessions(sessions).await;
                    self.closer.close();
                    break;
                }
            }
            tokio::select! {
                _ = notified => {}
                _ = self.gone_notify.notified() => break,
            }
        }
        self.finish(Some(())).await;
    }

    /// Until a firewall rule no longer admits the client (then its
    /// sessions are closed, an open block rolled back, and its connection
    /// closed at once) or the connection ends.
    #[cfg(feature = "firewall")]
    fn watch_firewall(this: &Arc<Self>, ip: Option<std::net::IpAddr>, mut rx: tokio::sync::watch::Receiver<u64>) {
        let Ok(rt) = tokio::runtime::Handle::try_current() else {
            // No runtime to watch on: closed rather than left unwatched.
            this.closer.close();
            return;
        };
        let (weak, stop, database) = (Arc::downgrade(this), this.fw_stop.clone(), this.database.clone());
        rt.spawn(async move {
            let refused = async {
                loop {
                    if rx.changed().await.is_err() {
                        std::future::pending::<()>().await;
                    }
                    if !crate::firewall::global().allows(&database, ip) {
                        return;
                    }
                }
            };
            tokio::select! {
                _ = refused => {}
                _ = stop.notified() => return,
            }
            let Some(me) = weak.upgrade() else { return };
            let who = ip.map(|i| crate::firewall::normalise(i).to_string()).unwrap_or_default();
            log::info!("firewall: closed a native connection of database {database:?} from {who}: a rule changed");
            me.cut(format!("28000: terminating connection: {}", crate::firewall::refusal(&database))).await;
        });
    }

    /// Until the database is dropped after the login (`since`), which ends
    /// the connection at once: the name may be another customer's next.
    fn watch_drop(this: &Arc<Self>, since: u64) {
        let Ok(rt) = tokio::runtime::Handle::try_current() else {
            // No runtime to watch on: closed rather than left unwatched.
            this.closer.close();
            return;
        };
        let (weak, stop, shared, database) = (Arc::downgrade(this), this.drop_stop.clone(), this.shared.clone(), this.database.clone());
        let place = shared.drain.place();
        rt.spawn(async move {
            let dropped = shared.ended.until_over(&database, since);
            tokio::pin!(dropped);
            let mut ends = shared.holds.ends();
            let stopped = tokio::select! {
                _ = &mut dropped => false,
                _ = ended_work(&weak, &mut ends) => {
                    let Some(me) = weak.upgrade() else { return };
                    log::info!("database {database}: a native session's transaction is ended for a restart of its shard");
                    return me.end_now(format!("57P01: {}", crate::state::ENDED_FOR_RESTART)).await;
                }
                _ = shared.drain.until_leaves(place) => true,
                _ = stop.notified() => return,
            };
            let Some(me) = weak.upgrade() else { return };
            let gone = format!("57P01: {}", crate::state::ended_message(&database));
            if !stopped {
                return me.cut(gone).await;
            }
            // The gateway stops: closed once nothing runs and no block is
            // open, and at the drain's end whatever does.
            let message = format!("57P01: {}", crate::drain::STOPPED);
            tokio::select! {
                _ = me.end_when_idle(&message) => {}
                _ = &mut dropped => me.cut(gone).await,
                // A block that is still open can be ended for a restart too.
                _ = ended_work(&weak, &mut ends) => {
                    log::info!("database {database}: a native session's transaction is ended for a restart of its shard");
                    me.end_now(format!("57P01: {}", crate::state::ENDED_FOR_RESTART)).await;
                }
                _ = shared.drain.reached(Stage::Cut) => {
                    me.cut_off.notify_waiters();
                    // Its sessions end with the gateway's links.
                    let _ = tokio::time::timeout(Duration::from_secs(1), me.cut(message.clone())).await;
                    me.closer.close();
                }
                _ = stop.notified() => {}
            }
        });
    }

    /// Ends the session as soon as no request is running and no block is
    /// open, and closes the client's connection.
    async fn end_when_idle(&self, message: &str) {
        loop {
            let notified = self.idle.notified();
            {
                let mut phase = self.phase.lock().await;
                if self.inflight.load(Ordering::Acquire) == 0 && !self.in_block.load(Ordering::Acquire) {
                    let sessions = match std::mem::replace(&mut *phase, Phase::Closed(message.to_string())) {
                        Phase::Open { sessions, .. } => sessions,
                        _ => HashMap::new(),
                    };
                    drop(phase);
                    self.closer.close();
                    self.close_sessions(sessions).await;
                    return;
                }
            }
            notified.await;
        }
    }

    /// Ends the session now: its sessions on the shards are closed first,
    /// which stops a query and lets a write finish within its limits, so a
    /// request that runs is answered with what became of it (for 10 s at
    /// most); an open block rolls back.
    async fn end_now(&self, message: String) {
        let sessions = match std::mem::replace(&mut *self.phase.lock().await, Phase::Closed(message)) {
            Phase::Open { sessions, .. } => sessions,
            _ => HashMap::new(),
        };
        self.close_sessions(sessions).await;
        let answered = async {
            loop {
                let notified = self.idle.notified();
                if self.inflight.load(Ordering::Acquire) == 0 {
                    return;
                }
                notified.await;
            }
        };
        let _ = tokio::time::timeout(Duration::from_secs(10), answered).await;
        self.block_busy.lock().unwrap_or_else(|e| e.into_inner()).take();
        if let Some(w) = &self.work {
            w.stop();
        }
        self.closer.close();
    }

    /// Ends the connection now, an open block rolled back with its sessions;
    /// a request that still comes is answered `message`.
    async fn cut(&self, message: String) {
        let sessions = match std::mem::replace(&mut *self.phase.lock().await, Phase::Closed(message)) {
            Phase::Open { sessions, .. } => sessions,
            _ => HashMap::new(),
        };
        self.close_sessions(sessions).await;
        self.closer.close();
    }

    /// Takes in what `shard` said of `session`.
    fn keep(self: &Arc<Self>, shard: u32, session: u64, reports: Vec<(String, String)>) {
        let at = self.links.connection(shard);
        let most = self.shared.cfg.session_memory;
        let mut g = self.kept.lock().unwrap_or_else(|e| e.into_inner());
        let (kept, held) = &mut *g;
        kept.take(shard, session, at, reports, |bytes| (most == 0 || bytes <= most) && held.hold(bytes));
        if kept.bound.contains_key(&shard) {
            kept.counted.entry(shard).or_insert_with(|| self.shared.drain.pinned_session(shard));
        } else {
            kept.counted.remove(&shard);
        }
        if !kept.bound.is_empty() && !std::mem::replace(&mut kept.watched, true) {
            self.watch_state();
        }
    }

    /// `session` on `shard` is gone, whatever its connection does: with it
    /// what no other session can be given.
    fn session_gone(&self, shard: u32, session: u64) {
        let mut g = self.kept.lock().unwrap_or_else(|e| e.into_inner());
        if g.0.bound.get(&shard).is_some_and(|(s, _)| *s == session) {
            g.0.lost = true;
        }
    }

    /// Whether something of the client's is gone that it has to be told of
    /// (`session::Session::state_lost`).
    fn state_lost(&self) -> bool {
        let g = self.kept.lock().unwrap_or_else(|e| e.into_inner());
        g.0.lost || g.0.bound.iter().any(|(shard, (_, at))| at.is_none() || self.links.connection(*shard) != *at)
    }

    /// While the connection holds what goes with a shard's restart: ends it
    /// soon after one, once nothing runs on it (a request that runs is
    /// answered, with this if it comes to that).
    fn watch_state(self: &Arc<Self>) {
        let weak = Arc::downgrade(self);
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(STATE_LOOKED_AT).await;
                let Some(me) = weak.upgrade() else { return };
                if me.gone.load(Ordering::Acquire) {
                    return;
                }
                {
                    let mut g = me.kept.lock().unwrap_or_else(|e| e.into_inner());
                    if g.0.bound.is_empty() && !g.0.lost {
                        g.0.watched = false;
                        return;
                    }
                }
                if me.inflight.load(Ordering::Acquire) == 0 && me.state_lost() {
                    return me.end_state_lost().await;
                }
            }
        });
    }

    /// Ends the connection for [`Self::state_lost`]: a request that still
    /// comes is answered why. Only shards that are there are told; the others
    /// have nothing of it left.
    async fn end_state_lost(&self) {
        let sessions = match std::mem::replace(&mut *self.phase.lock().await, Phase::Closed(format!("57P01: {STATE_LOST}"))) {
            Phase::Open { sessions, .. } => sessions,
            _ => HashMap::new(),
        };
        self.closer.close();
        for (shard, id) in sessions {
            if self.links.connection(shard).is_some() {
                self.close_in_time(shard, id).await;
            }
        }
    }

    /// Asks `shard` to say what the session just opened there holds, and
    /// gives it what the client's had: its settings, and the statements it
    /// had `PREPARE`d on that shard. `Err`, for the client, when it could not
    /// be given back: the session is not used.
    async fn give_again(self: &Arc<Self>, shard: u32, session: u64) -> Result<(), String> {
        // An older shard does not know the request, and says nothing.
        self.links.call(&self.shared, shard, &Request::ReportNative { session }.encode(), None).await?;
        let (again, texts) = {
            let mut g = self.kept.lock().unwrap_or_else(|e| e.into_inner());
            (!g.0.been_on.insert(shard), g.0.texts(shard))
        };
        for text in texts {
            let req = Request::Native { session, map_epoch: self.shared.map.epoch(), bytes: format!("\x01SIMPLE;{text}").into_bytes() }.encode();
            let bytes = match self.links.call(&self.shared, shard, &req, Some((&self.database, 0))).await? {
                Response::NativeReply { bytes, .. } => bytes,
                Response::NativeReported { reports, bytes, .. } => {
                    self.keep(shard, session, reports);
                    bytes
                }
                Response::Refused(r) => return Err(format!("{}: {}", r.sqlstate_str(), r.message)),
                _ => return Err("XX000: unexpected reply from the shard".to_string()),
            };
            if says_error(&bytes) {
                log::warn!("database {}: a native session's settings and prepared statements could not be replayed on shard {shard}", self.database);
                // It goes on nowhere without what it had, as under another
                // role or tenant setting.
                if again {
                    self.kept.lock().unwrap_or_else(|e| e.into_inner()).0.lost = true;
                    return Err(format!("57P01: {STATE_LOST}"));
                }
            }
        }
        Ok(())
    }

    /// Asks for the notices of the session just opened on `shard`: the client
    /// asked once, for its connection. An older shard refuses, as it did then.
    async fn ask_notices_again(self: &Arc<Self>, shard: u32, session: u64) {
        let req = Request::Native { session, map_epoch: self.shared.map.epoch(), bytes: NOTICES.to_vec() }.encode();
        match self.links.call(&self.shared, shard, &req, Some((&self.database, 0))).await {
            Ok(Response::NativeReported { reports, .. }) => self.keep(shard, session, reports),
            Ok(_) => {}
            Err(e) => log::debug!("database {}: shard {shard} was not asked for a session's notices: {e}", self.database),
        }
    }

    /// Whether the role on `shard`, where a session was just opened (which
    /// keeps its database from being dropped), still has the keys the login
    /// was proven against. In a database dropped and made again the role of
    /// the same name has others.
    async fn login_stands(&self, shard: u32, epoch: u64) -> Result<bool, String> {
        let req = Request::AuthFetch { database: self.database.clone(), role: self.role.clone() }.encode();
        match self.links.call(&self.shared, shard, &req, None).await? {
            Response::AuthKeys(k) => Ok(k.found && k.can_login && k.role_epoch == epoch),
            Response::Refused(r) => Err(format!("{}: {}", r.sqlstate_str(), r.message)),
            _ => Err("XX000: unexpected reply from the shard".to_string()),
        }
    }

    /// Closes `session` on `shard`, waiting for that a few seconds at most.
    async fn close_in_time(&self, shard: u32, session: u64) {
        let close = Request::CloseSession { session }.encode();
        let _ = tokio::time::timeout(Duration::from_secs(5), self.links.call(&self.shared, shard, &close, None)).await;
    }

    async fn close_sessions(&self, sessions: HashMap<u32, u64>) {
        for (shard, id) in sessions {
            let _ = self.links.call(&self.shared, shard, &Request::CloseSession { session: id }.encode(), Some((&self.database, 0))).await;
        }
    }

    /// The connection is done with its shards: what is still open is
    /// closed (an open block rolls back there), and its route told.
    /// `Some(())` when the watch already closed the sessions.
    async fn finish(&self, closed: Option<()>) {
        if closed.is_none() {
            let sessions = match std::mem::replace(&mut *self.phase.lock().await, Phase::Closed(String::new())) {
                Phase::Open { sessions, .. } => sessions,
                _ => HashMap::new(),
            };
            self.close_sessions(sessions).await;
        }
        if let Some(w) = self.route.get() {
            if self.in_block.swap(false, Ordering::AcqRel) {
                w.transaction(false);
            }
            w.closed();
        }
    }

    /// One request's answer, or why its connection was closed under it.
    async fn request(self: &Arc<Self>, req: Vec<u8>) -> Answer {
        // Made before the stage is read: a cut after that wakes it.
        let cut_off = self.cut_off.notified();
        if !self.shared.drain.is_cut() {
            tokio::select! {
                biased;
                answer = self.run(req) => return answer,
                _ = cut_off => {}
            }
        }
        Answer { bytes: error(&format!("57P01: {}", crate::drain::STOPPED)), of: None }
    }

    async fn run(self: &Arc<Self>, req: Vec<u8>) -> Answer {
        let in_block = self.in_block.load(Ordering::Acquire);
        let asks_notices = req == NOTICES;
        // A shard held for its restart (`state::Holds`): work that starts
        // outside a block waits for the release, and is counted while it
        // runs. This front end's sessions are counted on every shard.
        let mut busy = if self.shared.cfg.shard_hold && !in_block { Some(self.shared.holds.enter(None).await) } else { None };
        if let Some(w) = &self.work {
            w.start();
        }
        // Kept to send again when the shard dropped this session with a
        // restart: outside a block nothing was lost with it.
        let again = !self.shared.cfg.shard_down_wait.is_zero() || self.unused.load(Ordering::Acquire);
        let spare = (again && !in_block).then(|| req.clone());
        let answer = match self.request_once(req).await {
            Ok(a) => a,
            Err(gone) => match spare {
                Some(req) => match self.request_once(req).await {
                    Ok(a) | Err(a) => a,
                },
                None => gone,
            },
        };
        if self.shared.cfg.shard_hold {
            // An open block stays counted until it ends.
            let mut block = self.block_busy.lock().unwrap_or_else(|e| e.into_inner());
            if self.in_block.load(Ordering::Acquire) {
                if block.is_none() {
                    *block = busy.take();
                }
            } else {
                block.take();
                // Another request of a multiplexed connection may still run.
                if let Some(w) = &self.work
                    && self.inflight.load(Ordering::Acquire) == 0
                {
                    w.stop();
                }
            }
        }
        if asks_notices && !says_error(&answer) {
            self.notices.store(true, Ordering::Release);
        }
        let answer = if asks_notices { says_exact(answer) } else { answer };
        self.unread.answer(answer).unwrap_or_else(|| Answer {
            bytes: error(&format!(
                "53200: the gateway's memory for answers that clients of database \"{}\" have not read yet is in use; the statement ran, its answer is not kept: read the others, or fetch large values in parts",
                self.database
            )),
            of: None,
        })
    }

    /// One request's answer; `Err` (the error to give, if it is not sent
    /// again) when the shard no longer has this session and no block was
    /// open on it: a new session stands in on the next try.
    async fn request_once(self: &Arc<Self>, req: Vec<u8>) -> Result<Vec<u8>, Vec<u8>> {
        // The database's statement cap, for work that starts outside a
        // block (as on the PostgreSQL front end: a statement inside an
        // admitted block goes on).
        let _turn = match &self.slot {
            Some(slot) if !self.in_block.load(Ordering::Acquire) => match slot.limit().statement().await {
                Ok(t) => t,
                Err(refused) => return Ok(error(&format!("{}: {}", crate::limits::Refused::SQLSTATE, refused.message(&self.database)))),
            },
            _ => None,
        };
        if self.state_lost() {
            self.end_state_lost().await;
            return Ok(error(&format!("57P01: {STATE_LOST}")));
        }
        let (pinned, shard, session) = {
            let mut phase = self.phase.lock().await;
            let ready = self.begin(&mut phase).await;
            let pinned = match &*phase {
                Phase::Closed(m) => return Ok(error(m)),
                Phase::Open { pinned, .. } => *pinned,
                Phase::New | Phase::Ready(_) => unreachable!("begun above"),
            };
            // A login locked to its shard does not read the gateway, as on
            // the PostgreSQL front end (the shard would take it for a
            // setting).
            if pinned.is_some() && statement_text(&req).is_some_and(|t| matches!(crate::session::local_of(t), crate::session::Local::ShowGateway)) {
                return Ok(error("42501: SHOW GATEWAY is the operator's: this role is locked to its shard"));
            }
            let shard = match pinned {
                Some(s) => s,
                None => match route_of(&req, &self.shared) {
                    Ok(Some(s)) => s,
                    Ok(None) => self.shared.home(&self.shared.map.local()),
                    Err(e) => return Ok(error(&format!("0A000: {e}"))),
                },
            };
            let (_phase, session) = match self.session_on(phase, shard, ready, req == NOTICES).await {
                Ok(on) => on,
                Err(answer) => return Ok(answer),
            };
            self.inflight.fetch_add(1, Ordering::AcqRel);
            (pinned, shard, session)
        };
        // Its place among what the customer has in flight on the link
        // (`limits::LinkShare`).
        let share = (pinned.is_some() && self.shared.cfg.user_routing != UserRoutingMode::Off)
            .then(|| self.link_share.get_or_init(|| self.links.2.of(shard, &self.database, self.shared.cfg.max_in_flight)));
        let _place = match share {
            None => None,
            Some(share) => {
                let inside = self.in_block.load(Ordering::Acquire);
                let wait = self.slot.as_ref().map_or(Duration::from_millis(self.shared.cfg.database_in_flight_wait_ms), |s| s.limit().wait());
                match share.place(inside, wait).await {
                    Ok(place) => Some(place),
                    Err(refused) => {
                        let message = format!("{}: {}", crate::limits::Refused::SQLSTATE, refused.message(&self.database));
                        self.inflight.fetch_sub(1, Ordering::AcqRel);
                        self.idle.notify_waiters();
                        if inside {
                            // The block cannot go on without it: rolled back.
                            self.cut(message.clone()).await;
                        }
                        return Ok(error(&message));
                    }
                }
            }
        };
        let map_epoch = self.shared.map.epoch();
        let asks_notices = req == NOTICES;
        let native = Request::Native { session, map_epoch, bytes: req }.encode();
        // Nobody reads the client's socket while its request runs. For one
        // that left the session is closed there, which ends a query at once
        // and lets a write finish within its limits; that is waited for, so
        // that the turn is given back when it is over.
        let mut left = false;
        let answered = {
            let mut answer = std::pin::pin!(async {
                let call = self.links.call(&self.shared, shard, &native, Some((&self.database, 1)));
                match self.shared.cfg.shard_statement_timeout {
                    None => Some(call.await),
                    Some(limit) => tokio::time::timeout(limit, call).await.ok(),
                }
            });
            let first = tokio::select! {
                biased;
                answered = answer.as_mut() => Some(answered),
                _ = client_left() => None,
            };
            match first {
                Some(answered) => answered,
                None => {
                    left = true;
                    let (answered, _) = tokio::join!(answer, self.close_in_time(shard, session));
                    answered
                }
            }
        };
        let Some(answered) = answered.filter(|_| !left) else {
            // No answer in time (`shard_statement_timeout_secs`), or nobody
            // to give it to: the session is closed there and forgotten here,
            // so the turn is given back; the next request opens a new one.
            // An open block on it rolls back with it.
            let limit = self.shared.cfg.shard_statement_timeout.unwrap_or_default().as_secs();
            if let Phase::Open { sessions, .. } = &mut *self.phase.lock().await
                && sessions.get(&shard) == Some(&session)
            {
                sessions.remove(&shard);
            }
            self.session_gone(shard, session);
            if self.in_block.swap(false, Ordering::AcqRel)
                && let Some(w) = self.route.get()
            {
                w.transaction(false);
            }
            if left {
                log::debug!("database {}: a client left while shard {shard} ran its request; the native session was closed", self.database);
            } else {
                self.close_in_time(shard, session).await;
                log::warn!("database {}: shard {shard} gave no answer in {limit} s; the native session was closed", self.database);
            }
            self.inflight.fetch_sub(1, Ordering::AcqRel);
            self.idle.notify_waiters();
            if left {
                return Ok(error("57014: canceling statement because the client closed the connection"));
            }
            return Ok(error(&format!("57014: canceling statement: shard {shard} gave no answer within {limit} s (shard_statement_timeout_secs); a write in it may still take effect")));
        };
        let answered = match answered {
            Ok(Response::NativeReported { map_epoch, in_block, reports, bytes }) => {
                self.keep(shard, session, reports);
                Ok(Response::NativeReply { map_epoch, in_block, bytes })
            }
            Ok(Response::Refused(r)) => {
                if r.sqlstate == rshard::SESSION_GONE {
                    self.session_gone(shard, session);
                }
                Ok(Response::Refused(r))
            }
            other => other,
        };
        let answer = match answered {
            Ok(Response::NativeReply { bytes, in_block, .. }) => {
                // (The request for notices is made again on a new session.)
                if !asks_notices {
                    self.unused.store(false, Ordering::Release);
                }
                if self.in_block.swap(in_block, Ordering::AcqRel) != in_block
                    && let Some(w) = self.route.get()
                {
                    w.transaction(in_block);
                }
                bytes
            }
            Ok(Response::Refused(r)) if r.before_effect && r.sqlstate == rasterizeddb_router::rshard::SESSION_GONE && !self.in_block.load(Ordering::Acquire) => {
                if let Phase::Open { sessions, .. } = &mut *self.phase.lock().await
                    && sessions.get(&shard) == Some(&session)
                {
                    sessions.remove(&shard);
                }
                self.inflight.fetch_sub(1, Ordering::AcqRel);
                self.idle.notify_waiters();
                return Err(error(&format!("{}: {}", r.sqlstate_str(), r.message)));
            }
            Ok(Response::Refused(r)) => error(&format!("{}: {}", r.sqlstate_str(), r.message)),
            Ok(_) => error("XX000: unexpected reply from the shard"),
            Err(e) => error(&e),
        };
        self.inflight.fetch_sub(1, Ordering::AcqRel);
        self.idle.notify_waiters();
        Ok(answer)
    }
}

/// Returns once the operator ended the work of `of` (`state::Holds::end`);
/// never when it is gone.
async fn ended_work(of: &std::sync::Weak<Inner>, ends: &mut tokio::sync::watch::Receiver<u64>) {
    loop {
        if ends.changed().await.is_err() {
            std::future::pending::<()>().await;
        }
        if of.upgrade().is_some_and(|me| me.work.as_ref().is_some_and(|w| w.is_ended())) {
            return;
        }
    }
}

/// Returns once the client of the request being handled has closed its
/// connection; asked about once a second.
async fn client_left() {
    let Some(probe) = rastcp::peer::current() else { return std::future::pending().await };
    loop {
        tokio::time::sleep(Duration::from_secs(1)).await;
        if probe.gone() {
            return;
        }
    }
}

/// Serves native clients on `addr`: on `listener` where one was handed over,
/// else on the next one the gateway before this one left for the address,
/// else on a socket of its own.
pub async fn serve(shared: Arc<Shared>, addr: std::net::SocketAddr, listener: Option<std::net::TcpListener>, role: String, database: String) {
    let links = Links::default();
    let default_database = if database.is_empty() { shared.cfg.api_shard_database.clone() } else { database.clone() };
    let mut b = TcpServerBuilder::new(&addr.ip().to_string(), addr.port()).handler_timeout(None).reuse_port(cfg!(unix));
    // Not a number for each core, which one customer's connections could
    // fill: those not logged in have theirs, and sessions theirs.
    let most = shared.cfg.max_sessions.saturating_add(shared.cfg.max_logins).min(rastcp::server::connections_the_files_allow());
    b = b.admission(Arc::new(Entrance(shared.clone()))).max_connections(most);
    if let Some(l) = listener {
        b = b.with_listener(l);
    }
    // The same certificate as the PostgreSQL front end, renewed with it.
    #[cfg(feature = "tls")]
    let reloading = shared.tls.as_ref().map(|t| t.cert.clone());
    #[cfg(not(feature = "tls"))]
    let reloading: Option<Arc<rastcp::tls::ReloadingCert>> = None;
    match reloading {
        Some(cert) => b = b.with_reloading_cert(cert),
        None => {
            if let (Some(c), Some(k)) = (&shared.cfg.tls_cert, &shared.cfg.tls_key) {
                match (rastcp::tls::load_certificates(c), rastcp::tls::load_private_key(k)) {
                    (Ok(certs), Ok(key)) => b = b.with_certificates(certs, key),
                    _ => {
                        log::error!("native front end: the TLS certificate or key could not be loaded");
                        return;
                    }
                }
            }
        }
    }
    let scram = shared.cfg.auth == AuthMode::Scram;
    let ready = Ready::default();
    if scram {
        b = b.authenticator(Arc::new(NativeScram {
            shared: shared.clone(),
            links: links.clone(),
            default_database: default_database.clone(),
            ready: ready.clone(),
        }));
        // Over the whole exchange, the gateway's own waits for the shard
        // included; the client has [`CLIENT_HAS`] of it.
        b = b.auth_timeout(CLIENT_HAS + login_keys::ANSWERED_IN * 2 + shared.cfg.shard_down_wait + Duration::from_secs(5));
    }
    let server = match b.build().await {
        Ok(s) => s,
        Err(e) => {
            log::error!("native front end {addr}: {e}");
            return;
        }
    };
    shared.drain.native_server(server.shutdown_handle());
    if shared.cfg.shard_hold {
        tokio::spawn(links.clone().rest_on_holds(shared.clone()));
    }
    let open = {
        let shared = shared.clone();
        let links = links.clone();
        let ready = ready.clone();
        move |_: &(), principal: &Arc<Principal>, info: &rastcp::server::ConnectionInfo, closer: rastcp::server::ConnectionCloser| {
            // Under trust nobody proved anything: the configured account.
            let (role, database) = if scram {
                (principal.user.clone(), principal.database.clone().unwrap_or_else(|| default_database.clone()))
            } else {
                (role.clone(), default_database.clone())
            };
            #[cfg(feature = "firewall")]
            let ip = info.peer.socket_addr().map(|a| a.ip());
            // Under scram the login was checked already; under trust this
            // is the first the database is known.
            // Subscribed before the check, so a change after it is seen.
            #[cfg(feature = "firewall")]
            let fw_rx = crate::firewall::global().subscribe();
            #[cfg(feature = "firewall")]
            let refused = if scram {
                // A rule changed between the login and here.
                !crate::firewall::global().allows(&database, ip)
            } else {
                !crate::firewall::global().admit(&database, ip, "native")
            };
            #[cfg(feature = "firewall")]
            let phase = if refused { Phase::Closed(format!("28000: {}", crate::firewall::refusal(&database))) } else { Phase::New };
            #[cfg(not(feature = "firewall"))]
            let phase = Phase::New;
            // The database's fair share of this gateway (limits.rs), and of
            // this port. Under scram the login found them a moment ago.
            let (slot, seat, phase) = match places(&shared, &database, &role) {
                Ok((slot, seat)) => (Some(slot), Some(seat), phase),
                Err(why) => {
                    let closer = closer.clone();
                    tokio::spawn(async move {
                        tokio::time::sleep(NO_PLACE_STAYS).await;
                        closer.close();
                    });
                    (None, None, Phase::Closed(format!("53300: {why}")))
                }
            };
            // Whose keys the login was proven against. Under trust, nobody's.
            let who = if scram { info.peer.socket_addr().and_then(|a| shared.proven.take(a)) } else { None };
            let checks = shared.checks_identity();
            let phase = if checks && who.is_none() { Phase::Closed("28000: this login is no longer valid; reconnect".to_string()) } else { phase };
            // The session its login has opened, closed again where there is no
            // use for it.
            let opened = info.peer.socket_addr().and_then(|a| ready.lock().unwrap_or_else(|e| e.into_inner()).remove(&a));
            let phase = match (phase, opened) {
                (Phase::New, Some(opened)) => Phase::Ready(opened),
                (phase, _) => phase,
            };
            let settles = matches!(phase, Phase::Ready(_));
            let since = who.map_or_else(|| shared.ended.now(), |w| w.since);
            let unread = pg::Held::new(&shared.large).lasting();
            let unread = match &slot {
                Some(slot) => unread.sharing(slot.limit().replies()),
                None => unread,
            };
            let work = shared.cfg.shard_hold.then(|| shared.holds.work(&database, &role, None, None));
            let kept = pg::Held::new(&shared.large).lasting();
            let kept = match &slot {
                Some(slot) => kept.sharing(slot.limit().kept()),
                None => kept,
            };
            let inner = Arc::new(Inner {
                shared: shared.clone(),
                links: links.clone(),
                role,
                database,
                multiplexed: info.multiplexed,
                phase: tokio::sync::Mutex::new(phase),
                unused: AtomicBool::new(settles),
                inflight: AtomicUsize::new(0),
                in_block: AtomicBool::new(false),
                notices: AtomicBool::new(false),
                block_busy: std::sync::Mutex::new(None),
                work,
                idle: tokio::sync::Notify::new(),
                route: std::sync::OnceLock::new(),
                gone: AtomicBool::new(false),
                gone_notify: tokio::sync::Notify::new(),
                watched: AtomicBool::new(false),
                closer,
                epoch: who.filter(|_| checks).map(|w| w.role_epoch),
                drop_stop: Arc::new(tokio::sync::Notify::new()),
                cut_off: tokio::sync::Notify::new(),
                _open: shared.drain.native_session(),
                #[cfg(feature = "firewall")]
                fw_stop: Arc::new(tokio::sync::Notify::new()),
                slot,
                _seat: seat,
                unread: Unread::new(unread),
                kept: Mutex::new((Kept::default(), kept)),
                link_share: std::sync::OnceLock::new(),
            });
            if settles {
                tokio::spawn(inner.clone().settle());
            }
            #[cfg(feature = "firewall")]
            if refused {
                inner.closer.close();
            } else {
                Inner::watch_firewall(&inner, ip, fw_rx);
            }
            Inner::watch_drop(&inner, since);
            NativeConn(inner)
        }
    };
    let handler = |_: (), _principal: Arc<Principal>, conn: Arc<NativeConn>, req: Vec<u8>| async move { conn.0.request(req).await };
    if let Err(e) = server.run_with_closable_session((), open, handler).await {
        log::error!("native front end {addr}: {e}");
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_requests_statement_text() {
        assert_eq!(statement_text(b"\x01SIMPLE;SHOW GATEWAY"), Some("SHOW GATEWAY"));
        assert_eq!(statement_text(b"\x01SIMPLE:route=i42;show gateway;"), Some("show gateway;"));
        assert_eq!(statement_text(b"SELECT 1"), Some("SELECT 1"));
        assert_eq!(statement_text(b"\x02binary"), None);
        assert_eq!(statement_text(b"\x01SIMPLE"), None, "no statement after the options");
        assert!(matches!(crate::session::local_of("show gateway;"), crate::session::Local::ShowGateway));
    }

    /// The promise stands before the messages of an answer to the request for
    /// notices, and in no other answer.
    #[test]
    fn the_answer_to_a_request_for_notices_says_that_refusals_are_exact() {
        let mut done = vec![4u8];
        pg::put(&mut done, b'C', b"SET\0");
        pg::ready(&mut done, b'I');
        let said = says_exact(done.clone());
        let got: Vec<(u8, Vec<u8>)> = pg::messages(&said[1..]).map(|(t, m)| (t, m.to_vec())).collect();
        assert_eq!(got.iter().map(|(t, _)| *t).collect::<Vec<_>>(), b"SCZ");
        assert_eq!(&said[6..25], b"rdb.refusals\0exact\0", "as the clients look for it");
        assert_eq!(said[0], 4);
        assert_eq!(said[25..], done[1..]);
        assert_eq!(says_exact(error("08P01: no")), error("08P01: no"));
    }

    /// The same of a native session is kept as of a PostgreSQL one.
    #[test]
    fn what_a_native_session_holds_is_kept() {
        let mut k = Kept::default();
        let set = |v: &str| (rshard::SESSION_SET.to_string(), v.to_string());
        let state = |v: &str| (rshard::SESSION_STATE.to_string(), v.to_string());
        let prepared = |name: &str, text: &str| (rshard::SESSION_PREPARED.to_string(), rshard::prepared_report(name, text));
        let at = || Some(("a:1".to_string(), 3));
        k.take(0, 9, at(), vec![set("app.org=7"), prepared("q", "PREPARE \"q\" AS SELECT 1")], |_| true);
        assert_eq!(k.texts(0), ["SET app.org = '7'", "PREPARE \"q\" AS SELECT 1"]);
        assert_eq!(k.texts(1), ["SET app.org = '7'"], "a statement is on its shard alone");
        assert!(k.bound.is_empty(), "both can be given again");
        k.take(0, 9, at(), vec![state("l"), set("app.org")], |_| true);
        assert_eq!(k.bound[&0], (9, at()));
        k.take(0, 9, at(), vec![state(""), prepared("q", "")], |_| true);
        assert!(k.bound.is_empty() && k.texts(0).is_empty() && k.bytes() == 0);
        // One there is no memory for: no other session can stand in.
        k.take(0, 9, at(), vec![set("app.org=8")], |_| false);
        assert!(k.bound.contains_key(&0) && k.texts(0).is_empty());
    }

    /// Answers count from when they are here until they are dropped, a
    /// connection's together, and one there is no memory for is not kept.
    #[test]
    fn unread_answers_are_counted_in_their_databases_part() {
        const MIB: usize = 1 << 20;
        let memory = pg::LargeMemory::new(64 * MIB, Duration::ZERO);
        let share = Arc::new(pg::Share::new(4 * MIB));
        let connection = || Unread::new(pg::Held::new(&memory).sharing(&share).lasting());
        let (a, b) = (connection(), connection());

        let small = a.answer(vec![4; 100]).unwrap();
        assert_eq!((small.as_ref().len(), share.used()), (100, 0), "an ordinary one takes nothing");
        let first = a.answer(vec![4; MIB]).unwrap();
        let second = a.answer(vec![4; MIB]).unwrap();
        assert_eq!(share.used(), 2 * MIB + 100);
        assert!(b.answer(vec![4; 3 * MIB]).is_none(), "the database's clients hold too much");
        assert!(b.answer(vec![4; 100]).is_some(), "an ordinary answer is given all the same");
        assert_eq!(share.used(), 2 * MIB + 100, "the refused one holds nothing");
        let third = a.answer(vec![4; 2 * MIB - 100]).unwrap();
        assert!(a.answer(vec![4; 4096]).is_none(), "all of it is in use");
        assert!(a.answer(vec![4; 40]).is_some(), "a write is told that it was done");
        assert_eq!(share.used(), 4 * MIB, "and that one is not counted");
        drop(third);
        assert_eq!(share.used(), 2 * MIB + 100);

        drop(first);
        assert_eq!(share.used(), MIB + 100);
        assert!(b.answer(vec![4; 2 * MIB]).is_some());
        drop((second, small));
        assert_eq!(share.used(), 0);
        // Many small ones that nobody reads count as a large one does.
        let many: Vec<Answer> = (0..64).map(|_| a.answer(vec![4; 4096]).unwrap()).collect();
        assert_eq!(share.used(), 64 * 4096);
        drop(many);
        assert_eq!(share.used(), 0);
    }

    #[test]
    fn native_hello_versions() {
        let mut v1 = vec![C_HELLO, 1];
        v1.extend_from_slice(&3u16.to_le_bytes());
        v1.extend_from_slice(b"bob");
        assert_eq!(parse_hello(&v1).unwrap(), ("bob".to_string(), None));
        let mut v2 = v1.clone();
        v2[1] = 2;
        v2.extend_from_slice(&4u16.to_le_bytes());
        v2.extend_from_slice(b"acme");
        assert_eq!(parse_hello(&v2).unwrap(), ("bob".to_string(), Some("acme".to_string())));
        let mut empty_db = v1.clone();
        empty_db[1] = 2;
        empty_db.extend_from_slice(&0u16.to_le_bytes());
        assert!(parse_hello(&empty_db).is_err());
        let mut v9 = v1.clone();
        v9[1] = 9;
        assert!(parse_hello(&v9).is_err());
        assert!(parse_hello(&v1[..5]).is_err(), "cut short");
    }

    /// Catches a port one customer's connections fill, and one without a
    /// place left for the operator.
    #[test]
    fn a_customer_has_a_share_of_the_port() {
        let mut cfg = crate::config::Config::default();
        cfg.max_sessions = 20;
        cfg.user_routing = UserRoutingMode::Require;
        let operator = (cfg.api_shard_database.clone(), cfg.api_shard_role.clone());
        let shared = crate::probe_shared(cfg);
        assert_eq!(native_sessions(&shared), 20);
        let take = |database: &str| -> Vec<_> { std::iter::from_fn(|| places(&shared, database, "clerk").ok()).take(100).collect() };
        let acme = take("acme");
        assert_eq!(acme.len(), 15);
        assert!(places(&shared, "acme", "clerk").err().unwrap().contains("too many connections for database \"acme\""));
        let globex = take("globex");
        assert_eq!(globex.len(), 3, "all but the operator's last two");
        assert_eq!(places(&shared, "initech", "clerk").err().unwrap(), "sorry, too many clients already");
        let own = [places(&shared, &operator.0, &operator.1), places(&shared, &operator.0, &operator.1)];
        assert!(own.iter().all(Result::is_ok));
        assert!(places(&shared, &operator.0, &operator.1).is_err(), "full");
        drop((acme, globex, own));
        assert_eq!(take("initech").len(), 15, "given back");

        // One owner: no shares.
        let mut cfg = crate::config::Config::default();
        cfg.max_sessions = 20;
        let shared = crate::probe_shared(cfg);
        let all: Vec<_> = std::iter::from_fn(|| places(&shared, "app", "clerk").ok()).take(100).collect();
        assert_eq!(all.len(), 20);
    }

    /// Catches connections that never log in and hold the port: a third of
    /// one address is closed at once.
    #[test]
    fn who_does_not_log_in_has_a_number_for_each_address() {
        use tokio::io::AsyncReadExt;
        let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        let bounded = |test| async move { tokio::time::timeout(Duration::from_secs(30), test).await.expect("in time") };
        tokio::task::LocalSet::new().block_on(&rt, bounded(async {
            let mut cfg = crate::config::Config::default();
            cfg.auth = AuthMode::Scram;
            cfg.max_logins_per_address = 2;
            let shared = Arc::new(crate::probe_shared(cfg));
            let addr = std::net::TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap();
            tokio::task::spawn_local(serve(shared.clone(), addr, None, String::new(), String::new()));
            let mut open = Vec::new();
            while open.len() < 2 {
                match tokio::net::TcpStream::connect(addr).await {
                    Ok(c) => open.push(c),
                    Err(_) => tokio::time::sleep(Duration::from_millis(10)).await,
                }
            }
            while shared.logins.count() < 2 {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            let mut third = tokio::net::TcpStream::connect(addr).await.unwrap();
            let ended = tokio::time::timeout(Duration::from_secs(5), third.read(&mut [0; 1])).await.expect("closed at once");
            assert!(matches!(ended, Ok(0) | Err(_)));
            assert_eq!(shared.logins.count(), 2);
            assert_eq!(shared.logins.among_sessions(), 0, "max_sessions of the PostgreSQL port is not raised by them");
            drop(open);
            tokio::time::timeout(Duration::from_secs(5), async {
                while shared.logins.count() > 0 {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
            })
            .await
            .expect("their places are free again");
            assert_eq!(shared.logins.native.load(Ordering::Acquire), 0);
        }));
    }

    /// Catches a setting that a new shard session refused and that was taken
    /// for given: the client went on without it.
    #[test]
    fn a_refused_replay_is_an_error_in_either_form() {
        assert!(says_error(&error("42704: no such role")));
        let mut said = vec![4];
        pg::command_complete(&mut said, "SET");
        assert!(!says_error(&said));
        pg::error(&mut said, "ERROR", "42704", "no such role");
        assert!(says_error(&said));
        assert!(!says_error(&[]));
    }

    #[test]
    fn native_sessions_have_their_own_id_range() {
        let (a, b) = (session_id(), session_id());
        assert_ne!(a, b);
        assert_eq!(a >> 48, 0xFFFF);
    }

    struct PinnedToZero;

    impl crate::hooks::UserRouting for PinnedToZero {
        fn pin(&self, _database: &str, _role: &str) -> Pin {
            Pin::Shard(0)
        }
    }

    /// A client is told at its login what its shard refuses it for, and the
    /// session it is let in with is the one its requests run in.
    #[cfg(feature = "config_api")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_native_login_opens_its_session_on_the_shard() {
        use rasterizeddb_client::{Client, Login, Options};
        let mut cfg = crate::config::Config::default();
        (cfg.auth, cfg.user_routing) = (AuthMode::Scram, UserRoutingMode::Require);
        let mut shared = crate::probe_shared(cfg);
        shared.hooks.user_routing = Arc::new(PinnedToZero);
        let shared = Arc::new(shared);
        let shard = crate::test_shard::TestShard::serve(&shared);
        *shard.keys.lock().unwrap() = Some(crate::test_shard::keys("pw"));
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(serve(shared.clone(), addr, Some(listener), "x".into(), String::new()));
        let enter = || async move {
            let options = Options { connections: 1, login: Login::password("ana", "pw"), database: Some("acme".into()), ..Options::default() };
            Client::connect(&addr.to_string(), options).await.map_err(|e| e.to_string())
        };
        let open = |n: usize, why: &'static str| {
            let shard = shard.clone();
            async move {
                let began = std::time::Instant::now();
                while shard.open.load(Ordering::SeqCst) != n {
                    assert!(began.elapsed() < Duration::from_secs(5), "{why}: {} open", shard.open.load(Ordering::SeqCst));
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            }
        };

        // (The first one makes the link, and may be let in before it is there.)
        drop(enter().await.expect("let in"));
        open(0, "closed with its connection").await;
        for code in [b"53300", b"42501", b"28P01", b"28000"] {
            shard.refuse(Some(code));
            let text = enter().await.err().expect("refused");
            let code = std::str::from_utf8(code).unwrap();
            assert!(text.contains(code) && text.contains("refused by the shard"), "{text}");
        }
        shard.refuse(None);
        let client = enter().await.expect("let in");
        open(1, "with the login").await;
        client.simple_query("SELECT 1").await.expect("it runs");
        assert_eq!(shard.open.load(Ordering::SeqCst), 1, "in the session of the login");
        drop(client);
        open(0, "closed with its connection").await;

        // Its shard restarts before the first request, which runs in another
        // session; one that has run something is told, once.
        assert!(shared.cfg.shard_down_wait.is_zero());
        let client = enter().await.expect("let in");
        open(1, "with the login").await;
        shard.forget_sessions();
        client.simple_query("SELECT 1").await.expect("in a new session");
        assert_eq!(shard.open.load(Ordering::SeqCst), 1);
        shard.forget_sessions();
        let text = client.simple_query("SELECT 1").await.err().expect("its session is gone").to_string();
        assert!(text.contains("is gone"), "{text}");
        client.simple_query("SELECT 1").await.expect("in a new session");
        drop(client);
        open(0, "closed with its connection").await;

        shard.mute.store(true, Ordering::SeqCst);
        let began = std::time::Instant::now();
        let text = enter().await.err().expect("nobody answers");
        assert!(text.contains("08006"), "{text}");
        assert!(began.elapsed() < login_keys::ANSWERED_IN + Duration::from_secs(3));
    }
}
