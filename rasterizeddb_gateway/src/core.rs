//! One core's state (§4.9 G2): its own mux connection to every shard, its
//! own route-template cache, counters and buffers. Only its own thread
//! touches any of it, so none of it is atomic or locked.

use std::cell::{Cell, RefCell};
use std::collections::HashMap;
use std::rc::Rc;
use std::sync::Arc;
use std::time::{Duration, Instant};

use rastcp::client::TcpClientBuilder;
use rastcp::mux::MuxClient;
use rastcp::tls::{ClientIdentity, Trust};
use rasterizeddb_router::rshard::{self, Request, Response};
use rasterizeddb_router::shard_map::ShardMap;

use crate::config::ShardTrust;
use crate::counters::Counters;
use crate::route::Route;
use crate::state::Shared;

/// Why a call to a shard failed.
#[derive(Debug)]
pub enum CallError {
    /// Nothing was sent: the shard is down or could not be reached. Safe to
    /// report as `08006` and to retry later.
    Down(String),
    /// The request may have reached the shard: its outcome is unknown
    /// (`08007`, never retried, R2).
    Lost(String),
    /// The shard answered something this gateway cannot read.
    Bad(String),
}

#[derive(Clone, Copy, Debug)]
enum Circuit {
    Up,
    /// Requests fail fast until `until`; then one probes (R4).
    Down { until: Instant, backoff: Duration },
}

/// One core's connection to one shard.
pub struct Link {
    pub shard: u32,
    pub addr: String,
    client: MuxClient,
    circuit: Cell<Circuit>,
    /// Hello has been exchanged on the current connection.
    hello: Cell<bool>,
    /// The shard said on this connection that it is stopping: nothing more
    /// is sent on it (the shard closes it once every gateway knows, and a
    /// request that crossed the close would have an unknown outcome).
    stopping: Cell<bool>,
    /// The zstd level this connection's frames are compressed with, once
    /// the shard agreed (`shard_compression`, or the shard's own setting).
    compress: Cell<Option<i32>>,
    /// The [`crate::state::LinkCompression`] epoch `compress` was settled
    /// at: a call under another asks the shard again.
    compress_epoch: Cell<u64>,
    /// The shard's id as it said in Hello, checked against the map.
    pub schema_epoch: Cell<u64>,
    /// Another number at each Hello ([`Core::connections`]): a new
    /// connection, on which the shard holds none of the sessions opened on an
    /// earlier one.
    pub connection: Cell<u64>,
    /// The shard on this connection knows [`Request::Reserve`], as far as is
    /// known.
    reserves: Cell<bool>,
    /// The shard on this connection knows [`Request::PinSchema`], as far as
    /// is known.
    pub pins: Cell<bool>,
    /// The shard on this connection knows [`Request::Held`], as far as is
    /// known, and was sent it after every other request.
    rests: Cell<bool>,
    resting: Cell<bool>,
    /// When a request was last sent ([`Core::quiet_links`]).
    used: Cell<Instant>,
}

/// How long a link may go without a request before one is sent for its own
/// sake. A shard of an older version closes a link after 30 s without one,
/// and with it every transaction open there.
const LINK_QUIET: Duration = Duration::from_secs(10);

/// How long a link has been silent when the kernel asks after the shard
/// (`TcpClientBuilder::probe_when_quiet`): however busy this core is.
const LINK_PROBE: Duration = Duration::from_secs(15);

/// A call that waits for its shard, counted until it is dropped: a login
/// that has other keys stops waiting before the shard is back.
struct Waiting<'a> {
    core: &'a Core,
    since: Instant,
}

impl<'a> Waiting<'a> {
    fn begin(core: &'a Core) -> Waiting<'a> {
        core.counters.borrow_mut().shard_waits += 1;
        Waiting { core, since: Instant::now() }
    }
}

impl Drop for Waiting<'_> {
    fn drop(&mut self) {
        self.core.counters.borrow_mut().shard_waits_ended += 1;
    }
}

impl Link {
    /// Sends `req` and decodes the reply. Hello goes first on a new
    /// connection. A reply carrying a newer map epoch is reported to the
    /// caller through [`Core::observe_epoch`].
    ///
    /// With `shard_down_wait_secs` set, a call that found the shard down
    /// (nothing sent) waits for it and tries again until that long has
    /// passed: a restart of the shard is a pause for its callers. A
    /// transaction that was open on the shard is gone with it; its next
    /// statement gets the shard's "session is gone", as without the wait.
    pub async fn call(&self, core: &Core, req: &[u8]) -> Result<Response, CallError> {
        let wait = core.shared.cfg.shard_down_wait;
        if wait.is_zero() {
            return self.call_once(core, req).await;
        }
        let mut waiting: Option<Waiting> = None;
        loop {
            let down = match self.call_once(core, req).await {
                Err(CallError::Down(e)) => e,
                other => {
                    if let Some(w) = &waiting {
                        let since = w.since;
                        core.counters.borrow_mut().shard_wait_micros += since.elapsed().as_micros() as u64;
                        if other.is_ok() {
                            log::info!("shard {} answers again: a call waited {} ms for it", self.shard, since.elapsed().as_millis());
                        }
                    }
                    return other;
                }
            };
            let since = waiting.get_or_insert_with(|| Waiting::begin(core)).since;
            // A gateway that is stopping answers now: its drain is short.
            if since.elapsed() >= wait || core.shared.draining.load(std::sync::atomic::Ordering::Acquire) {
                return Err(CallError::Down(format!("{down} (waited {} ms)", since.elapsed().as_millis())));
            }
            // The circuit's own probe time, never past the wait's end and
            // never longer than a quarter second: the shard is expected back.
            let probe = match self.circuit.get() {
                Circuit::Down { until, .. } => until.saturating_duration_since(Instant::now()),
                Circuit::Up => Duration::ZERO,
            };
            let left = wait.saturating_sub(since.elapsed());
            tokio::time::sleep(probe.clamp(Duration::from_millis(20), Duration::from_millis(250)).min(left.max(Duration::from_millis(1)))).await;
            if let Circuit::Down { backoff, .. } = self.circuit.get() {
                self.circuit.set(Circuit::Down { until: Instant::now(), backoff });
            }
        }
    }

    /// [`Self::call`] without its wait for a shard that is down: a login is
    /// answered at once.
    pub async fn call_now(&self, core: &Core, req: &[u8]) -> Result<Response, CallError> {
        self.call_once(core, req).await
    }

    async fn call_once(&self, core: &Core, req: &[u8]) -> Result<Response, CallError> {
        match self.call_inner(core, req).await {
            // The shard is stopping and took nothing of this request: down,
            // for as long as its restart takes.
            Ok(Response::Refused(r)) if r.before_effect && r.sqlstate == rshard::STOPPING => {
                self.stopping.set(true);
                self.mark_down();
                Err(CallError::Down(format!("shard {} at {} is restarting", self.shard, self.addr)))
            }
            other => other,
        }
    }

    async fn call_inner(&self, core: &Core, req: &[u8]) -> Result<Response, CallError> {
        if self.stopping.get() {
            if self.client.is_connected() {
                return Err(CallError::Down(format!("shard {} at {} is restarting", self.shard, self.addr)));
            }
            self.stopping.set(false);
        }
        if let Circuit::Down { until, .. } = self.circuit.get()
            && Instant::now() < until
        {
            return Err(CallError::Down(format!("shard {} at {} is down", self.shard, self.addr)));
        }
        if !self.client.is_connected() {
            self.hello.set(false);
            if let Err(e) = self.client.connect().await {
                self.mark_down();
                return Err(CallError::Down(format!("shard {} at {}: {e}", self.shard, self.addr)));
            }
        }
        if !self.hello.get() {
            self.hello(core).await?;
        } else if self.compress_epoch.get() != core.shared.hooks.link_compression.epoch() {
            self.renegotiate(core).await?;
        }
        // A large message stays here until the shard has the memory for it.
        if let Some(ask) = Request::to_reserve(req).filter(|_| self.reserves.get())
            && let Some(refused) = self.reserve(&ask.encode()).await?
        {
            return Ok(refused);
        }
        let started = Instant::now();
        self.used.set(started);
        self.resting.set(false);
        let packed = self.pack(core, req);
        let bytes = match self.client.send(packed.as_deref().unwrap_or(req)).await {
            Ok(b) => b,
            Err(e) => {
                self.hello.set(false);
                if !self.client.is_connected() {
                    self.mark_down();
                }
                return Err(CallError::Lost(format!("shard {} at {}: {e}", self.shard, self.addr)));
            }
        };
        core.counters.borrow_mut().hop(started.elapsed().as_micros() as u64);
        self.circuit.set(Circuit::Up);
        let plain_reply = self.unpack_counted(core, &bytes).map_err(CallError::Bad)?;
        crate::meter::record(req.len(), packed.as_ref().map_or(req.len(), Vec::len), plain_reply.len(), bytes.len());
        let mut resp = Response::decode(&plain_reply).map_err(CallError::Bad)?;
        // The mux reconnected under this request, and the new connection
        // has had no Hello: the shard refused it before effect. Hello and
        // send once more.
        if let Response::Refused(r) = &resp
            && r.before_effect
            && r.sqlstate == rshard::HELLO_FIRST
        {
            self.hello.set(false);
            self.hello(core).await?;
            let packed = self.pack(core, req);
            let bytes = self.client.send(packed.as_deref().unwrap_or(req)).await.map_err(|e| {
                self.hello.set(false);
                CallError::Lost(format!("shard {} at {}: {e}", self.shard, self.addr))
            })?;
            resp = Response::decode(&self.unpack_counted(core, &bytes).map_err(CallError::Bad)?).map_err(CallError::Bad)?;
        }
        if let Some(e) = resp.map_epoch() {
            core.observe_epoch(self.shard, e);
        }
        core.take_told(&mut resp);
        Ok(resp)
    }

    /// Asks the shard for a large message's memory; its refusal, which is the
    /// message's answer. A shard that does not know the request, or has yet
    /// to be greeted, is sent the message as it is.
    async fn reserve(&self, ask: &[u8]) -> Result<Option<Response>, CallError> {
        let bytes = self.client.send(ask).await.map_err(|e| {
            self.hello.set(false);
            if !self.client.is_connected() {
                self.mark_down();
            }
            CallError::Lost(format!("shard {} at {}: {e}", self.shard, self.addr))
        })?;
        crate::meter::record_unmetered(ask.len(), ask.len(), bytes.len(), bytes.len());
        match Response::decode(&unpack(&bytes).map_err(CallError::Bad)?).map_err(CallError::Bad)? {
            Response::Refused(r) if r.sqlstate == rshard::PROTOCOL => {
                self.reserves.set(false);
                Ok(None)
            }
            Response::Refused(r) if r.sqlstate == rshard::HELLO_FIRST => Ok(None),
            r @ Response::Refused(_) => Ok(Some(r)),
            _ => Ok(None),
        }
    }

    /// `req` compressed, when this link compresses and that makes it
    /// smaller; `None` to send it as it is.
    fn pack(&self, core: &Core, req: &[u8]) -> Option<Vec<u8>> {
        #[cfg(feature = "shard_compression")]
        if let Some(level) = self.compress.get()
            && req.len() >= core.shared.cfg.shard_compression_min_bytes as usize
            && let Ok(z) = zstd::bulk::compress(req, level)
            && z.len() + 7 < req.len()
        {
            let mut c = core.counters.borrow_mut();
            c.compressed_out += 1;
            c.compression_saved_bytes += (req.len() - z.len() - 7) as u64;
            return Some(rshard::compressed_frame(rshard::CODEC_ZSTD, req.len(), &z));
        }
        let _ = (core, req);
        None
    }

    /// [`unpack`], counted.
    fn unpack_counted<'b>(&self, core: &Core, bytes: &'b [u8]) -> Result<std::borrow::Cow<'b, [u8]>, String> {
        let plain = unpack(bytes)?;
        if let std::borrow::Cow::Owned(p) = &plain {
            let mut c = core.counters.borrow_mut();
            c.compressed_in += 1;
            c.compression_saved_bytes += p.len().saturating_sub(bytes.len()) as u64;
        }
        Ok(plain)
    }

    /// The level this link is wanted at: the shard's own setting, else the
    /// gateway's `shard_compression`; `None` is off.
    fn wanted(&self, core: &Core) -> Option<i32> {
        #[cfg(feature = "shard_compression")]
        {
            core.shared.hooks.link_compression.effective(self.shard, core.shared.cfg.shard_compression)
        }
        #[cfg(not(feature = "shard_compression"))]
        {
            let _ = core;
            None
        }
    }

    /// After Hello: asks the shard to compress this connection when it is
    /// wanted. A shard that does not know the request (or refuses it)
    /// leaves the link uncompressed.
    async fn negotiate(&self, core: &Core) {
        self.compress.set(None);
        self.compress_epoch.set(core.shared.hooks.link_compression.epoch());
        let Some(level) = self.wanted(core) else { return };
        let ask = Request::Compression { codec: rshard::CODEC_ZSTD, level, min_bytes: core.shared.cfg.shard_compression_min_bytes }.encode();
        let reply = self.client.send(&ask).await;
        if let Ok(b) = &reply {
            crate::meter::record_unmetered(ask.len(), ask.len(), b.len(), b.len());
        }
        match reply.map(|b| Response::decode(&b)) {
            Ok(Ok(Response::Done)) => self.compress.set(Some(level)),
            other => log::warn!("shard {} at {} does not compress its link: {other:?}", self.shard, self.addr),
        }
    }

    /// The shard's wanted level moved (`LinkCompression`) on a live
    /// connection: asks the shard for the new one. Off is asked as a
    /// threshold no frame reaches ([`rshard::COMPRESSION_OFF`]), which every
    /// shard honours, so the connection and the sessions on it stay. This
    /// side stops compressing at once; the shard reads either kind of frame
    /// at any time, and so does this side.
    async fn renegotiate(&self, core: &Core) -> Result<(), CallError> {
        self.compress_epoch.set(core.shared.hooks.link_compression.epoch());
        let want = self.wanted(core);
        if want == self.compress.get() {
            return Ok(());
        }
        let ask = match want {
            Some(level) => Request::Compression { codec: rshard::CODEC_ZSTD, level, min_bytes: core.shared.cfg.shard_compression_min_bytes },
            None => {
                self.compress.set(None);
                Request::Compression { codec: rshard::CODEC_ZSTD, level: 1, min_bytes: rshard::COMPRESSION_OFF }
            }
        }
        .encode();
        let bytes = self.client.send(&ask).await.map_err(|e| {
            self.hello.set(false);
            if !self.client.is_connected() {
                self.mark_down();
            }
            CallError::Down(format!("shard {} at {}: compression: {e}", self.shard, self.addr))
        })?;
        crate::meter::record_unmetered(ask.len(), ask.len(), bytes.len(), bytes.len());
        match Response::decode(&bytes) {
            Ok(Response::Done) => {
                self.compress.set(want);
                log::info!("shard {} at {}: link compression now {}", self.shard, self.addr, want.map_or("off".to_string(), |l| format!("zstd:{l}")));
            }
            other => log::warn!("shard {} at {} kept its link compression: {other:?}", self.shard, self.addr),
        }
        Ok(())
    }

    async fn hello(&self, core: &Core) -> Result<(), CallError> {
        self.connection.set(core.next_connection());
        self.reserves.set(true);
        self.pins.set(true);
        self.rests.set(true);
        self.resting.set(false);
        let map = core.map();
        let req = Request::Hello {
            cluster_id: map.cluster_id(),
            gateway: core.shared.cfg.gateway_name.clone(),
            map_epoch: map.epoch(),
            map_digest: map.digest(),
        }
        .encode();
        let bytes = self.client.send(&req).await.map_err(|e| {
            self.mark_down();
            CallError::Down(format!("shard {} at {}: hello: {e}", self.shard, self.addr))
        })?;
        crate::meter::record_unmetered(req.len(), req.len(), bytes.len(), bytes.len());
        match Response::decode(&bytes).map_err(CallError::Bad)? {
            Response::HelloOk { cluster_id, shard_id, map_epoch, schema_epoch, .. } => {
                if cluster_id != map.cluster_id() {
                    self.client.close().await;
                    self.mark_down();
                    return Err(CallError::Down(format!(
                        "{} answers for cluster {cluster_id:032x}, not {:032x}",
                        self.addr,
                        map.cluster_id()
                    )));
                }
                if shard_id != self.shard {
                    self.client.close().await;
                    self.mark_down();
                    return Err(CallError::Down(format!(
                        "{} is shard {shard_id}, but the map says shard {} is there",
                        self.addr, self.shard
                    )));
                }
                self.schema_epoch.set(schema_epoch);
                core.shared.note_schema_epoch(schema_epoch);
                core.observe_epoch(self.shard, map_epoch);
                self.hello.set(true);
                self.negotiate(core).await;
                Ok(())
            }
            Response::Refused(r) => Err(CallError::Down(format!("shard {} refused hello: {} {}", self.shard, r.sqlstate_str(), r.message))),
            other => Err(CallError::Bad(format!("shard {} answered hello with kind {:#04x}", self.shard, other.kind()))),
        }
    }

    /// Keeps the link from being closed as idle: asks for more of a session
    /// there is none of (their ids start at 1), which every version of a
    /// shard refuses and nothing comes of. A link that is not open is left so.
    pub async fn keep_alive(&self, core: &Core) {
        if self.client.is_connected() && self.hello.get() && !self.stopping.get() {
            let _ = self.call_inner(core, &Request::Continue { session: 0 }.encode()).await;
        }
    }

    /// Tells the shard that nothing more is sent on this connection until it
    /// is back ([`Request::Held`]): its stop then does not wait to tell this
    /// one. Once after every other request; a link that is not open is left
    /// so, and a shard that does not know the request is not asked again.
    async fn rest(&self) {
        if !self.rests.get() || self.resting.get() || !self.hello.get() || self.stopping.get() || !self.client.is_connected() {
            return;
        }
        // First: a request sent meanwhile takes it back.
        self.resting.set(true);
        let ask = Request::Held.encode();
        let Ok(Ok(bytes)) = tokio::time::timeout(Duration::from_secs(2), self.client.send(&ask)).await else {
            self.resting.set(false);
            return;
        };
        crate::meter::record_unmetered(ask.len(), ask.len(), bytes.len(), bytes.len());
        match unpack(&bytes).and_then(|b| Response::decode(&b)) {
            Ok(Response::Refused(r)) if r.sqlstate == rshard::PROTOCOL => self.rests.set(false),
            Ok(Response::Refused(r)) if r.sqlstate == rshard::STOPPING => {
                self.stopping.set(true);
                self.mark_down();
            }
            Ok(Response::Refused(_)) => self.hello.set(false),
            _ => {}
        }
    }

    fn mark_down(&self) {
        let backoff = match self.circuit.get() {
            Circuit::Up => Duration::from_millis(100),
            Circuit::Down { backoff, .. } => (backoff * 2).min(Duration::from_secs(5)),
        };
        self.circuit.set(Circuit::Down { until: Instant::now() + backoff, backoff });
    }

    pub fn is_up(&self) -> bool {
        matches!(self.circuit.get(), Circuit::Up)
    }
}

/// Whose shard session an idle one may become: the shard, and everything a
/// session is opened with.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct SessionKey {
    pub shard: u32,
    pub database: String,
    pub role: String,
    pub pinned: bool,
    pub params: Vec<(String, String)>,
    /// The `role_epoch` of the keys the login was proven against
    /// (`Shared::checks_identity`): the role of the same name in the database
    /// that has the name now is another role, and is never handed it.
    pub epoch: Option<u64>,
}

/// A shard session no client holds, reset and kept for the next one
/// (`session_pool`).
pub struct IdleSession {
    pub id: u64,
    /// The link's connection it was opened on: gone with that connection.
    pub connection: u64,
    pub backend_key: u64,
    since: Instant,
    /// The route its client was pinned by: once that route is edited the
    /// session is never handed out again, and the sweep closes it.
    route: Option<IdleRoute>,
    /// [`crate::state::Ended::now`] at its client's login: likewise once its
    /// database was dropped since.
    login: u64,
}

/// A pooled session's route, as its client's login saw it.
pub type IdleRoute = (std::sync::Arc<crate::hooks::RouteWatch>, tokio::sync::watch::Receiver<u64>);

fn stale(route: &Option<IdleRoute>) -> bool {
    route.as_ref().is_some_and(|(_, rx)| rx.has_changed().unwrap_or(true))
}

/// A core's route-template cache: `database → shapes / parse texts`.
#[derive(Default)]
pub struct CoreTemplates {
    by_db: HashMap<String, (HashMap<String, Rc<Route>>, HashMap<String, Rc<Route>>)>,
    count: usize,
}

impl CoreTemplates {
    pub fn get(&self, database: &str, parse: bool, text: &str, min_epoch: u64, generation: u64) -> Option<&Rc<Route>> {
        let (s, p) = self.by_db.get(database)?;
        let e = if parse { p.get(text) } else { s.get(text) }?;
        (e.schema_epoch >= min_epoch && e.generation == generation).then_some(e)
    }

    pub fn put(&mut self, cap: usize, database: &str, parse: bool, text: &str, e: Rc<Route>) {
        if self.count >= cap {
            self.by_db.clear();
            self.count = 0;
        }
        if !self.by_db.contains_key(database) {
            self.by_db.insert(database.to_string(), Default::default());
        }
        let (s, p) = self.by_db.get_mut(database).unwrap();
        let m = if parse { p } else { s };
        if m.insert(text.to_string(), e).is_none() {
            self.count += 1;
        }
    }

    pub fn remove(&mut self, database: &str, parse: bool, text: &str) {
        if let Some((s, p)) = self.by_db.get_mut(database) {
            let m = if parse { p } else { s };
            if m.remove(text).is_some() {
                self.count -= 1;
            }
        }
    }
}

pub struct Core {
    pub id: usize,
    pub shared: Arc<Shared>,
    links: RefCell<HashMap<u32, Rc<Link>, foldhash::fast::RandomState>>,
    map: RefCell<Arc<ShardMap>>,
    pub templates: RefCell<CoreTemplates>,
    pub counters: RefCell<Counters>,
    pool: RefCell<Vec<Vec<u8>>>,
    next_session: Cell<u64>,
    /// A shard reported a map epoch above ours: fetch before routing more.
    stale_from: Cell<Option<(u32, u64)>>,
    /// Idle shard sessions (`session_pool`), and how many.
    idle: RefCell<HashMap<SessionKey, Vec<IdleSession>>>,
    idle_count: Cell<usize>,
    /// Raised each time a shard refutes a route template on this core: a
    /// template kept with a prepared statement is valid only under the
    /// count it was taken at.
    pub refuted: Cell<u64>,
    /// Wakes this core's sessions that wait for their client when something
    /// they watch changed: the gateway's shutdown, a firewall rule, a route.
    /// A session checks those itself (`watch::Receiver::has_changed`, one
    /// load of a line nobody writes until a change), and waits here, on its
    /// own core, rather than on the shared channels, whose waiter lists
    /// every core's sessions took locks on, twice per wait.
    pub wake: tokio::sync::Notify,
    /// How many connections to shards this core made: each has its own
    /// number, also when a shard has another address and so another link.
    connections: Cell<u64>,
    /// What shards said the sessions of this core's clients hold
    /// (`rshard`, "What a session holds"), by shard session, until each
    /// client's session takes it ([`Told`]); and how many have some waiting.
    told: RefCell<HashMap<u64, Vec<(String, String)>, foldhash::fast::RandomState>>,
    told_waiting: Cell<usize>,
    /// Sessions that hold what no other shard session can be given
    /// ([`Core::with_state`]), and the call for the task that follows the
    /// links for them, which rests while there are none.
    state_sessions: Cell<usize>,
    state_began: tokio::sync::Notify,
    /// What each customer has of this core's links.
    pub link_shares: crate::limits::LinkShares,
    /// The routes this core's sessions watch: how many sessions each, and
    /// the task relaying its changes to [`Core::wake`].
    route_relays: RefCell<HashMap<usize, (usize, tokio::task::AbortHandle), foldhash::fast::RandomState>>,
    /// The shutdown and firewall relays to `wake` run (started by the
    /// core's first session: whoever made the core, a worker or a test).
    relays: Cell<bool>,
}

/// What a shard says of one of its sessions, kept for the client's session
/// from here on, and forgotten with this ([`Core::told`]).
pub struct Told {
    core: Rc<Core>,
    session: u64,
}

impl Told {
    /// The last that waits to be taken of what the setting `name` is now;
    /// empty for its default.
    pub fn setting(&self, name: &str) -> Option<String> {
        let told = self.core.told.borrow();
        told.get(&self.session)?.iter().rev().find_map(|(said, report)| {
            let (setting, value) = report.split_once('=').unwrap_or((report.as_str(), ""));
            (said.as_str() == rshard::SESSION_SET && setting == name).then(|| value.to_string())
        })
    }

    pub fn take(&self) -> Vec<(String, String)> {
        let taken = self.core.told.borrow_mut().get_mut(&self.session).map(std::mem::take).unwrap_or_default();
        if !taken.is_empty() {
            self.core.told_waiting.set(self.core.told_waiting.get() - 1);
        }
        taken
    }
}

impl Drop for Told {
    fn drop(&mut self) {
        if self.core.told.borrow_mut().remove(&self.session).is_some_and(|left| !left.is_empty()) {
            self.core.told_waiting.set(self.core.told_waiting.get() - 1);
        }
    }
}

/// A session that ends with the connection its state is on
/// ([`Core::with_state`]).
pub struct WithState(Rc<Core>);

impl Drop for WithState {
    fn drop(&mut self) {
        self.0.state_sessions.set(self.0.state_sessions.get() - 1);
        self.0.counters.borrow_mut().state_sessions_ended += 1;
    }
}

/// How soon a lost connection to a shard is noticed for the sessions whose
/// state went with it.
const LINKS_LOOKED_AT: Duration = Duration::from_millis(250);

/// A session's interest in its route's changes ([`Core::watch_route`]).
pub struct RouteRelay {
    core: Rc<Core>,
    key: usize,
}

impl Drop for RouteRelay {
    fn drop(&mut self) {
        let mut relays = self.core.route_relays.borrow_mut();
        if let Some((n, task)) = relays.get_mut(&self.key) {
            *n -= 1;
            if *n == 0 {
                task.abort();
                relays.remove(&self.key);
            }
        }
    }
}

impl Core {
    pub fn new(id: usize, shared: Arc<Shared>) -> Core {
        let map = shared.map.own();
        Core {
            id,
            shared,
            links: RefCell::new(HashMap::default()),
            map: RefCell::new(map),
            templates: RefCell::new(CoreTemplates::default()),
            counters: RefCell::new(Counters::default()),
            pool: RefCell::new(Vec::new()),
            next_session: Cell::new(1),
            stale_from: Cell::new(None),
            refuted: Cell::new(0),
            idle: RefCell::new(HashMap::new()),
            idle_count: Cell::new(0),
            wake: tokio::sync::Notify::new(),
            connections: Cell::new(0),
            told: RefCell::new(HashMap::default()),
            told_waiting: Cell::new(0),
            state_sessions: Cell::new(0),
            state_began: tokio::sync::Notify::new(),
            link_shares: Default::default(),
            route_relays: RefCell::new(HashMap::default()),
            relays: Cell::new(false),
        }
    }

    /// Relays the gateway-wide channels a waiting session watches (its
    /// shutdown, dropped databases, the firewall's rules) to [`Core::wake`],
    /// once per core.
    pub fn ensure_relays(self: &Rc<Self>, shutdown: &tokio::sync::watch::Receiver<bool>) {
        if self.relays.replace(true) {
            return;
        }
        let (core, mut stop) = (self.clone(), shutdown.clone());
        tokio::task::spawn_local(async move {
            while stop.changed().await.is_ok() {
                core.wake.notify_waiters();
            }
        });
        let (core, mut ended) = (self.clone(), self.shared.ended.subscribe());
        tokio::task::spawn_local(async move {
            while ended.changed().await.is_ok() {
                core.wake.notify_waiters();
            }
        });
        let (core, mut leaving) = (self.clone(), self.shared.drain.leaving());
        tokio::task::spawn_local(async move {
            while leaving.changed().await.is_ok() {
                core.wake.notify_waiters();
            }
        });
        if self.shared.cfg.shard_hold {
            let (core, mut ends) = (self.clone(), self.shared.holds.ends());
            tokio::task::spawn_local(async move {
                while ends.changed().await.is_ok() {
                    core.wake.notify_waiters();
                }
            });
        }
        #[cfg(feature = "firewall")]
        {
            let (core, mut rx) = (self.clone(), crate::firewall::global().subscribe());
            tokio::task::spawn_local(async move {
                while rx.changed().await.is_ok() {
                    core.wake.notify_waiters();
                }
            });
        }
        // The links, for sessions whose state goes with theirs: an idle one
        // is told at once, and not at its next statement.
        if self.shared.cfg.end_lost_sessions {
            let core = self.clone();
            tokio::task::spawn_local(async move {
                let mut seen = HashMap::new();
                loop {
                    if core.state_sessions.get() == 0 {
                        seen.clear();
                        core.state_began.notified().await;
                        continue;
                    }
                    let now: HashMap<u32, (u64, bool)> =
                        core.links.borrow().iter().map(|(shard, l)| (*shard, (l.connection.get(), l.client.is_connected()))).collect();
                    if now != seen {
                        seen = now;
                        core.wake.notify_waiters();
                    }
                    tokio::time::sleep(LINKS_LOOKED_AT).await;
                }
            });
        }
    }

    fn next_connection(&self) -> u64 {
        self.connections.set(self.connections.get() + 1);
        self.connections.get()
    }

    /// Whether `connection` ([`Link::connection`]) to `shard` still stands,
    /// and with it the sessions opened on it.
    pub fn connection_lives(&self, shard: u32, connection: u64) -> bool {
        self.links.borrow().get(&shard).is_some_and(|l| l.connection.get() == connection && l.client.is_connected())
    }

    /// From here on keeps what the shard says of its session `session`.
    pub fn told(self: &Rc<Self>, session: u64) -> Told {
        self.told.borrow_mut().insert(session, Vec::new());
        Told { core: self.clone(), session }
    }

    /// Whether a shard said something no session has taken yet.
    pub fn has_told(&self) -> bool {
        self.told_waiting.get() > 0
    }

    /// Takes what a reply says of its session out of it: whoever asked, no
    /// reader of replies and no client sees it.
    fn take_told(&self, resp: &mut Response) {
        let (session, bytes) = match resp {
            Response::PgReply { session, bytes, .. } => (*session, bytes),
            Response::PartReply(p) => (p.session, &mut p.head),
            _ => return,
        };
        let said = rshard::take_reports(bytes);
        if !said.is_empty() {
            self.keep_told(session, said);
        }
    }

    fn keep_told(&self, session: u64, said: Vec<(String, String)>) {
        if let Some(waiting) = self.told.borrow_mut().get_mut(&session) {
            if waiting.is_empty() {
                self.told_waiting.set(self.told_waiting.get() + 1);
            }
            waiting.extend(said);
        }
    }

    /// What the shard would say of `session` with its next reply.
    #[cfg(test)]
    pub fn tell(&self, session: u64, reports: &[(&'static str, String)]) {
        if !reports.is_empty() {
            self.keep_told(session, reports.iter().map(|(n, v)| (n.to_string(), v.clone())).collect());
        }
    }

    /// Counts a session whose state goes with its shard's connection, while
    /// the returned guard lives. It is woken when a connection changes.
    pub fn with_state(self: &Rc<Self>) -> WithState {
        self.state_sessions.set(self.state_sessions.get() + 1);
        self.counters.borrow_mut().state_sessions += 1;
        self.state_began.notify_one();
        WithState(self.clone())
    }

    /// Wakes this core's waiting sessions on every change of `route`, while
    /// the returned guard lives (one relay task per route per core).
    pub fn watch_route(self: &Rc<Self>, route: &Arc<crate::hooks::RouteWatch>) -> RouteRelay {
        let key = Arc::as_ptr(route) as usize;
        let mut relays = self.route_relays.borrow_mut();
        match relays.get_mut(&key) {
            Some((n, _)) => *n += 1,
            None => {
                let (core, mut rx) = (self.clone(), route.subscribe());
                let task = tokio::task::spawn_local(async move {
                    while rx.changed().await.is_ok() {
                        core.wake.notify_waiters();
                    }
                });
                relays.insert(key, (1, task.abort_handle()));
            }
        }
        RouteRelay { core: self.clone(), key }
    }

    /// The current map: this core's `Arc`, refreshed when the shared epoch
    /// moved (one relaxed load otherwise).
    pub fn map(&self) -> Arc<ShardMap> {
        let epoch = self.shared.map.epoch();
        if self.map.borrow().epoch() != epoch {
            *self.map.borrow_mut() = self.shared.map.own();
            // A new map can move a shard's address: links are rebuilt.
            let map = self.map.borrow().clone();
            self.links.borrow_mut().retain(|id, l| map.shard(*id).is_some_and(|s| s.addr == l.addr));
        }
        self.map.borrow().clone()
    }

    /// A unique virtual-session id on this core's connections.
    pub fn session_id(&self) -> u64 {
        let n = self.next_session.get();
        self.next_session.set(n + 1);
        (self.id as u64) << 48 | n
    }

    pub fn observe_epoch(&self, shard: u32, epoch: u64) {
        if epoch > self.shared.map.epoch() {
            self.stale_from.set(Some((shard, epoch)));
        }
    }

    /// R7: before routing, a map newer than ours that a shard mentioned is
    /// fetched from that shard and installed. A failure leaves the old map,
    /// and the shards' ownership checks keep it safe (R1).
    pub async fn refresh_if_stale(&self) {
        let Some((shard, epoch)) = self.stale_from.take() else { return };
        if epoch <= self.shared.map.epoch() {
            return;
        }
        if let Err(e) = self.fetch_map(shard).await {
            log::warn!("map epoch {epoch} reported by shard {shard} could not be fetched: {e}");
        }
    }

    pub async fn fetch_map(&self, shard: u32) -> Result<bool, String> {
        let link = self.link(shard)?;
        match link.call(self, &Request::MapFetch.encode()).await {
            Ok(Response::MapBytes { map, .. }) => {
                let m = ShardMap::from_binary(&map)?;
                let changed = self.shared.map.install(m)?;
                if changed {
                    self.counters.borrow_mut().map_refreshes += 1;
                }
                Ok(changed)
            }
            Ok(Response::Refused(r)) => Err(format!("{} {}", r.sqlstate_str(), r.message)),
            Ok(other) => Err(format!("unexpected reply kind {:#04x} to MapFetch", other.kind())),
            Err(e) => Err(format!("{e:?}")),
        }
    }

    /// This core's link to `shard`, made on first use.
    pub fn link(&self, shard: u32) -> Result<Rc<Link>, String> {
        if let Some(l) = self.links.borrow().get(&shard) {
            return Ok(l.clone());
        }
        let map = self.map();
        let info = map.shard(shard).ok_or_else(|| format!("shard {shard} is not in the map"))?;
        if info.addr.is_empty() {
            return Err(format!("the map gives shard {shard} no address"));
        }
        // A core's links are used only by its own sessions, all tasks of
        // its `LocalSet`: the connection's task runs there with them.
        let client = build_client_with(&self.shared, &info.addr, true, LARGEST_REPLY)?;
        let link = Rc::new(Link {
            shard,
            addr: info.addr.clone(),
            client,
            circuit: Cell::new(Circuit::Up),
            hello: Cell::new(false),
            stopping: Cell::new(false),
            compress: Cell::new(None),
            compress_epoch: Cell::new(0),
            schema_epoch: Cell::new(0),
            connection: Cell::new(0),
            reserves: Cell::new(true),
            pins: Cell::new(true),
            rests: Cell::new(true),
            resting: Cell::new(false),
            used: Cell::new(Instant::now()),
        });
        self.links.borrow_mut().insert(shard, link.clone());
        Ok(link)
    }

    /// The open links nothing was sent on for a while, each given once in
    /// that time, for [`Link::keep_alive`].
    pub fn quiet_links(&self) -> Vec<Rc<Link>> {
        let now = Instant::now();
        let quiet: Vec<Rc<Link>> = self
            .links
            .borrow()
            .values()
            .filter(|l| l.hello.get() && now.saturating_duration_since(l.used.get()) >= LINK_QUIET)
            .cloned()
            .collect();
        for link in &quiet {
            link.used.set(now);
        }
        quiet
    }

    /// While a shard is held and nothing of this gateway runs on it, tells it
    /// so on this core's link ([`Link::rest`]). For as long as the core lives;
    /// it sleeps while no shard is held.
    pub async fn rest_on_holds(&self) {
        let mut changes = self.shared.holds.changes();
        loop {
            for shard in self.shared.holds.resting(&mut changes).await {
                let link = self.links.borrow().get(&shard).cloned();
                if let Some(link) = link {
                    link.rest().await;
                }
            }
        }
    }

    /// A pooled buffer (G8).
    pub fn buffer(&self) -> Vec<u8> {
        self.pool.borrow_mut().pop().unwrap_or_else(|| Vec::with_capacity(8 << 10))
    }

    /// Returns a buffer; one that grew past 256 KiB is dropped, not kept.
    pub fn give_back(&self, mut b: Vec<u8>) {
        if b.capacity() <= 256 << 10 {
            b.clear();
            let mut p = self.pool.borrow_mut();
            if p.len() < 256 {
                p.push(b);
            }
        }
    }

    /// An idle session for `key`, on the link's current `connection`. One
    /// opened on an earlier connection went with it, and is dropped here.
    pub fn take_idle(&self, key: &SessionKey, connection: u64) -> Option<IdleSession> {
        let mut idle = self.idle.borrow_mut();
        let list = idle.get_mut(key)?;
        let mut found = None;
        // An edited route's sessions, and a dropped database's, stay for the
        // sweep to close.
        let mut edited = Vec::new();
        while let Some(s) = list.pop() {
            if stale(&s.route) || self.shared.ended.is_over(&key.database, s.login) {
                edited.push(s);
                continue;
            }
            self.idle_count.set(self.idle_count.get() - 1);
            if let Some((w, _)) = &s.route {
                w.pool(false);
            }
            if s.connection == connection {
                found = Some(s);
                break;
            }
        }
        list.extend(edited);
        if list.is_empty() {
            idle.remove(key);
        }
        found
    }

    /// Keeps a reset session for the next client; `false` when the pool is
    /// full, or its database was dropped after its client's `login`
    /// (`Ended::now` then): the caller closes it.
    pub fn keep_idle(&self, key: SessionKey, id: u64, connection: u64, backend_key: u64, route: Option<IdleRoute>, login: u64) -> bool {
        if self.idle_count.get() >= self.shared.cfg.session_pool || stale(&route) || self.shared.ended.is_over(&key.database, login) {
            return false;
        }
        if let Some((w, _)) = &route {
            w.pool(true);
        }
        self.idle.borrow_mut().entry(key).or_default().push(IdleSession { id, connection, backend_key, since: Instant::now(), route, login });
        self.idle_count.set(self.idle_count.get() + 1);
        true
    }

    /// The idle sessions kept past `session_pool_idle`, and those of a route
    /// edited or a database dropped since, taken out: the caller closes them on their shards, then
    /// tells the route (`RouteWatch::pool`).
    pub fn expired_idle(&self) -> Vec<(u32, u64, Option<std::sync::Arc<crate::hooks::RouteWatch>>)> {
        if self.idle_count.get() == 0 {
            return Vec::new();
        }
        let ttl = self.shared.cfg.session_pool_idle;
        let mut out = Vec::new();
        self.idle.borrow_mut().retain(|key, list| {
            list.retain(|s| {
                let keep = s.since.elapsed() < ttl && !stale(&s.route) && !self.shared.ended.is_over(&key.database, s.login);
                if !keep {
                    out.push((key.shard, s.id, s.route.as_ref().map(|(w, _)| w.clone())));
                }
                keep
            });
            !list.is_empty()
        });
        self.idle_count.set(self.idle_count.get() - out.len());
        out
    }

    pub fn publish(&self) {
        self.shared.board.publish(self.id, &self.counters.borrow());
    }
}

/// A mux client to a shard, with the gateway's mTLS identity and the
/// configured trust.
pub fn build_client(shared: &Shared, addr: &str) -> Result<MuxClient, String> {
    build_client_with(shared, addr, false, LARGEST_REPLY)
}

/// [`build_client`] for one who takes no reply over `largest` bytes: one that
/// is longer is refused by its length, before any memory is taken for it.
pub fn build_client_for(shared: &Shared, addr: &str, largest: usize) -> Result<MuxClient, String> {
    build_client_with(shared, addr, false, largest)
}

/// A reply may be as large as a request: a row with one large value is one
/// frame, and one refused as too large would end the connection every session
/// of a core has to the shard.
const LARGEST_REPLY: usize = rshard::MAX_FIELD + 64;

/// [`build_client`]; `local`: its connection task runs on the caller's
/// `LocalSet` (`TcpClientBuilder::local_driver`).
fn build_client_with(shared: &Shared, addr: &str, local: bool, largest: usize) -> Result<MuxClient, String> {
    let cfg = &shared.cfg;
    let mut b = TcpClientBuilder::new(addr)
        .max_in_flight(cfg.max_in_flight)
        .max_message_size(largest)
        .probe_when_quiet(LINK_PROBE)
        .local_driver(local);
    b = match cfg.shard_timeout {
        Some(t) => b.timeout(t),
        // A statement may run as long as the client lets it: the
        // connection-level liveness is rastcp's own.
        None => b.no_timeout(),
    };
    b = match &cfg.shard_trust {
        ShardTrust::AcceptAny => b.trust(Trust::AcceptAny),
        ShardTrust::RootCa(f) => b.trust(Trust::RootCa(rastcp::tls::load_certificates(f).map_err(|e| e.to_string())?)),
        ShardTrust::Pinned(fps) => b.trust(Trust::Pinned(
            fps.iter().map(|f| rastcp::tls::parse_fingerprint(f).map_err(|e| e.to_string())).collect::<Result<_, _>>()?,
        )),
    };
    if let (Some(c), Some(k)) = (&cfg.shard_cert, &cfg.shard_key) {
        b = b.identity(ClientIdentity::load(c, k).map_err(|e| e.to_string())?);
    }
    // `build_multiplexed` does not dial and awaits nothing: one poll ends it.
    poll_once(b.build_multiplexed())
        .ok_or("internal: building a shard client did not complete at once")?
        .map_err(|e| e.to_string())
}

/// Polls a future once: `None` if it would wait.
fn poll_once<F: std::future::Future>(f: F) -> Option<F::Output> {
    use std::task::{Context, Poll, Waker};
    let mut f = std::pin::pin!(f);
    match f.as_mut().poll(&mut Context::from_waker(Waker::noop())) {
        Poll::Ready(v) => Some(v),
        Poll::Pending => None,
    }
}

/// A shard's reply, decompressed when it came compressed.
fn unpack(frame: &[u8]) -> Result<std::borrow::Cow<'_, [u8]>, String> {
    let Some((codec, len, body)) = rshard::split_compressed(frame) else {
        return Ok(std::borrow::Cow::Borrowed(frame));
    };
    #[cfg(feature = "shard_compression")]
    {
        if codec != rshard::CODEC_ZSTD {
            return Err(format!("a reply compressed with codec {codec}, which this gateway does not speak"));
        }
        if len > rshard::MAX_FIELD + 64 {
            return Err(format!("a compressed reply of {len} bytes is past the limit"));
        }
        let plain = zstd::bulk::decompress(body, len).map_err(|e| format!("a compressed reply does not decompress: {e}"))?;
        if plain.len() != len {
            return Err("a compressed reply's length is not what it says".to_string());
        }
        Ok(std::borrow::Cow::Owned(plain))
    }
    #[cfg(not(feature = "shard_compression"))]
    {
        let _ = (codec, len, body);
        Err("a compressed reply, and this gateway was built without shard_compression".to_string())
    }
}

#[cfg(test)]
mod idle_tests {
    use super::*;
    use crate::config::Config;

    fn key(database: &str, epoch: u64) -> SessionKey {
        SessionKey { shard: 0, database: database.into(), role: "owner".into(), pinned: true, params: Vec::new(), epoch: Some(epoch) }
    }

    #[test]
    fn a_dropped_databases_pooled_sessions_are_nobodys() {
        let mut cfg = Config::default();
        cfg.session_pool = 8;
        let core = Core::new(0, Arc::new(crate::probe_shared(cfg)));
        let login = core.shared.ended.now();
        assert!(core.keep_idle(key("shop", 1), 7, 1, 70, None, login));
        assert!(core.keep_idle(key("other", 1), 8, 1, 80, None, login));
        assert!(core.take_idle(&key("shop", 2), 1).is_none(), "the role of that name with other keys is another role");
        core.shared.end_database("shop");
        assert!(core.take_idle(&key("shop", 1), 1).is_none(), "its database is gone");
        assert!(!core.keep_idle(key("shop", 1), 9, 1, 90, None, login), "nor kept by a session that ends after the drop");
        assert_eq!(core.expired_idle().iter().map(|(_, id, _)| *id).collect::<Vec<_>>(), [7], "closed by the sweep");
        assert_eq!(core.take_idle(&key("other", 1), 1).map(|s| s.id), Some(8), "another database's is kept");
        // The name's next owner pools its own.
        let login = core.shared.ended.now();
        assert!(core.keep_idle(key("shop", 2), 10, 1, 100, None, login));
        assert_eq!(core.take_idle(&key("shop", 2), 1).map(|s| s.id), Some(10));
    }

    #[test]
    fn what_a_shard_says_of_a_session_reaches_that_session_alone() {
        let core = Rc::new(Core::new(0, Arc::new(crate::probe_shared(Config::default()))));
        let reply = |session: u64, letters: &str| {
            let mut bytes = b"C\0\0\0\x05\0".to_vec();
            rshard::put_reports(&[(rshard::SESSION_STATE, letters.to_string())], &mut bytes);
            let mut resp = Response::PgReply { session, map_epoch: 1, more: false, status: b'I', bytes };
            core.take_told(&mut resp);
            match resp {
                Response::PgReply { bytes, .. } => bytes,
                _ => unreachable!(),
            }
        };
        let (a, b) = (core.told(1), core.told(2));
        assert_eq!(reply(1, "t"), b"C\0\0\0\x05\0", "the reader of the reply sees none of it");
        assert_eq!(reply(1, "tl"), b"C\0\0\0\x05\0");
        assert_eq!(reply(9, "h"), b"C\0\0\0\x05\0", "nobody's: dropped");
        assert!(core.has_told() && b.take().is_empty());
        let said: Vec<String> = a.take().into_iter().map(|(_, v)| v).collect();
        assert_eq!(said, ["t", "tl"]);
        assert!(!core.has_told());
        reply(2, "l");
        drop(b);
        assert!(!core.has_told(), "gone with its session");
        assert!(core.told.borrow().contains_key(&1));
        drop(a);
        assert!(core.told.borrow().is_empty());
    }

    #[tokio::test]
    async fn a_quiet_link_is_spoken_on_once_in_a_while() {
        let shared = Arc::new(crate::probe_shared(Config::default()));
        let info = rasterizeddb_router::ShardInfo { id: 0, addr: "127.0.0.1:1".into(), standbys: vec![] };
        shared.map.install(shared.map.get().with_shard_info(info).unwrap()).unwrap();
        let core = Core::new(0, shared);
        let link = core.link(0).unwrap();
        let Some(before) = Instant::now().checked_sub(LINK_QUIET) else { return };
        link.used.set(before);
        assert!(core.quiet_links().is_empty(), "not open: it is not opened for this");
        link.hello.set(true);
        assert_eq!(core.quiet_links().len(), 1);
        assert!(core.quiet_links().is_empty(), "not again at once");
        // Well before a shard gives up on it.
        assert!(LINK_QUIET * 2 < Duration::from_secs(30));
        assert_ne!(core.session_id(), 0, "the session asked for is nobody's");
    }

    /// A shard that is down keeps its own closes waiting, and nothing else a
    /// core does each second.
    #[tokio::test]
    async fn a_shard_that_is_down_holds_up_no_other_work() {
        let mut cfg = Config::default();
        cfg.session_pool = 8;
        cfg.session_pool_idle = Duration::ZERO;
        cfg.shard_down_wait = Duration::from_secs(60);
        let shared = Arc::new(crate::probe_shared(cfg));
        let info = rasterizeddb_router::ShardInfo { id: 0, addr: "127.0.0.1:1".into(), standbys: vec![] };
        shared.map.install(shared.map.get().with_shard_info(info).unwrap()).unwrap();
        let core = Rc::new(Core::new(0, shared));
        let link = core.link(0).unwrap();
        link.circuit.set(Circuit::Down { until: Instant::now() + Duration::from_secs(60), backoff: Duration::from_secs(5) });
        let login = core.shared.ended.now();
        let route = crate::hooks::RouteWatch::new();
        let kept = |id: u64| {
            let seen = route.subscribe();
            assert!(core.keep_idle(key("shop", id), id, 1, id, Some((route.clone(), seen)), login));
        };
        let local = tokio::task::LocalSet::new();
        local
            .run_until(async {
                kept(7);
                crate::each_second(&core);
                tokio::time::sleep(Duration::from_millis(50)).await;
                assert_eq!(route.pooled(), 1, "its close waits for the shard");
                // The next second comes all the same.
                kept(8);
                crate::each_second(&core);
                assert!(core.expired_idle().is_empty(), "taken out, to be closed");
                assert_eq!(route.pooled(), 2);
            })
            .await;
    }

    #[tokio::test]
    async fn a_call_given_up_while_it_waits_is_counted_as_ended() {
        let mut cfg = Config::default();
        cfg.shard_down_wait = Duration::from_secs(60);
        let shared = Arc::new(crate::probe_shared(cfg));
        let info = rasterizeddb_router::ShardInfo { id: 0, addr: "127.0.0.1:1".into(), standbys: vec![] };
        shared.map.install(shared.map.get().with_shard_info(info).unwrap()).unwrap();
        let core = Core::new(0, shared);
        let link = core.link(0).unwrap();
        // Down for longer than the test: nothing is dialled.
        link.circuit.set(Circuit::Down { until: Instant::now() + Duration::from_secs(60), backoff: Duration::from_secs(5) });
        let ask = Request::MapFetch.encode();
        assert!(tokio::time::timeout(Duration::from_millis(5), link.call(&core, &ask)).await.is_err(), "it waits");
        let c = core.counters.borrow();
        assert_eq!((c.shard_waits, c.shard_waits_ended), (1, 1));
    }
}
