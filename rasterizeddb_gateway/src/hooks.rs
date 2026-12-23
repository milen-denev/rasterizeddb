//! The hooks a separately built crate can install (sharding-plan.md §10,
//! D12): the gateway itself is GPL and carries only the trait and the points
//! that enforce its answer.
//!
//! **Per-user shards (G11).** A [`UserRouting`] maps a login to the shard
//! its whole session is locked to. This crate has no implementation beyond
//! [`NoUserRouting`]: the mapping (its catalogue table, `ALTER USER … ROUTE
//! SHARD`, moves) belongs to the dual-licensed `rasterizeddb_gateway_enterprise`
//! crate, whose binary calls [`crate::run_with`] with its own hooks.
//!
//! What the gateway enforces for a pinned session, whoever pinned it:
//! - every statement goes to the pinned shard: no template lookup, no hash;
//! - `SET rdb.route_key`, `SET LOCAL rdb.route_key` and a native `route=`
//!   option are refused (`42501`);
//! - a statement without a key is never fanned out (`unrouted` is `refuse`
//!   for it, with no override);
//! - each virtual session opens with `pinned = 1`, so the shard checks its
//!   own placement list and refuses a stale mapping (`Moved`).

use std::sync::Arc;

/// A login's place.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Pin {
    /// Not mapped: statement routing.
    None,
    /// Locked to this shard for the session's life.
    Shard(u32),
    /// Refused at login with this message (`28000`).
    Refuse(String),
    /// Held while the operator edits it (a move, maintenance): a login
    /// waits (`route_pause_wait_secs`) for it to open again, on this shard
    /// or another. Only this route's logins wait.
    Paused(u32),
}

/// One route's live handle, which every session it pinned keeps: an edit
/// of that route moves its version, and only its own sessions see it. They
/// close (`57P01`) once idle, so a session's transaction always ends where
/// it began; nothing any other session does reads it.
pub struct RouteWatch {
    version: tokio::sync::watch::Sender<u64>,
    sessions: std::sync::atomic::AtomicUsize,
    in_transaction: std::sync::atomic::AtomicUsize,
    /// Shard sessions of this route kept idle in a gateway pool: they hold
    /// the database open on its shard until the pool closes them.
    pooled: std::sync::atomic::AtomicUsize,
}

impl RouteWatch {
    pub fn new() -> Arc<RouteWatch> {
        Arc::new(RouteWatch {
            version: tokio::sync::watch::Sender::new(0),
            sessions: Default::default(),
            in_transaction: Default::default(),
            pooled: Default::default(),
        })
    }

    /// The route was edited: its sessions drain.
    pub fn bump(&self) {
        self.version.send_modify(|v| *v += 1);
    }

    pub fn version(&self) -> u64 {
        *self.version.borrow()
    }

    pub fn subscribe(&self) -> tokio::sync::watch::Receiver<u64> {
        self.version.subscribe()
    }

    /// Sessions open under this route, and those of them inside a
    /// transaction (what an edit waits for before it moves the data).
    pub fn sessions(&self) -> usize {
        self.sessions.load(std::sync::atomic::Ordering::Acquire)
    }

    pub fn in_transaction(&self) -> usize {
        self.in_transaction.load(std::sync::atomic::Ordering::Acquire)
    }

    /// Pooled shard sessions of this route not closed yet.
    pub fn pooled(&self) -> usize {
        self.pooled.load(std::sync::atomic::Ordering::Acquire)
    }

    pub(crate) fn pool(&self, kept: bool) {
        if kept {
            self.pooled.fetch_add(1, std::sync::atomic::Ordering::AcqRel);
        } else {
            self.pooled.fetch_sub(1, std::sync::atomic::Ordering::AcqRel);
        }
    }

    pub(crate) fn opened(&self) {
        self.sessions.fetch_add(1, std::sync::atomic::Ordering::AcqRel);
    }

    pub(crate) fn closed(&self) {
        self.sessions.fetch_sub(1, std::sync::atomic::Ordering::AcqRel);
    }

    pub(crate) fn transaction(&self, open: bool) {
        if open {
            self.in_transaction.fetch_add(1, std::sync::atomic::Ordering::AcqRel);
        } else {
            self.in_transaction.fetch_sub(1, std::sync::atomic::Ordering::AcqRel);
        }
    }
}

/// Per-user shards (module docs). Called once per login, after the
/// client's proof is verified; never per statement.
pub trait UserRouting: Send + Sync {
    fn pin(&self, database: &str, role: &str) -> Pin;
    /// The role epoch this answer was made under; a change applies at the
    /// role's next login.
    fn epoch(&self) -> u64 {
        0
    }
    /// The shards some route names, each once and in id order. A login
    /// without a route is asked for on one of them, so that it takes the time
    /// of one that has a route (`login_keys`). Asked once per such login.
    fn shards(&self) -> Vec<u32> {
        Vec::new()
    }
    /// The handle of the route [`UserRouting::pin`] answers from, which the
    /// session keeps (`None`: nothing to watch, as for an unmapped login).
    fn watch(&self, _database: &str, _role: &str) -> Option<Arc<RouteWatch>> {
        None
    }
}

/// Nobody is pinned.
pub struct NoUserRouting;

impl UserRouting for NoUserRouting {
    fn pin(&self, _database: &str, _role: &str) -> Pin {
        Pin::None
    }
}

/// Who a session is, for an [`Observer`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ClientInfo {
    /// The session's backend id (its cancel key's pid).
    pub session: i32,
    pub database: String,
    pub role: String,
    /// The client's address, `ip:port`.
    pub address: String,
    /// Its `application_name` startup parameter.
    pub application: String,
}

/// One statement's measures, as the gateway took them: from its first
/// message read to its last reply byte written.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct StatementStats {
    pub latency_us: u64,
    /// The first error's SQLSTATE, if the statement failed.
    pub sqlstate: Option<String>,
    /// Bytes read from the client and written to it.
    pub client_bytes_in: u64,
    pub client_bytes_out: u64,
    /// Calls to shards, and the bytes exchanged with them: as framed
    /// (`plain`) and as sent on the wire (`wire`, after compression when
    /// the link compresses).
    pub shard_calls: u32,
    pub shard_bytes_out_plain: u64,
    pub shard_bytes_out_wire: u64,
    pub shard_bytes_in_plain: u64,
    pub shard_bytes_in_wire: u64,
}

/// A table an observer answers a statement with: column names and rows.
pub type Answer = Result<(Vec<String>, Vec<Vec<Option<String>>>), String>;

/// Sees every session and statement (per-client statistics, audit). Called
/// on the gateway's cores, after the reply is written: keep it short.
pub trait Observer: Send + Sync {
    fn session_opened(&self, _client: &ClientInfo) {}
    fn statement(&self, client: &ClientInfo, stats: &StatementStats);
    fn session_closed(&self, _client: &ClientInfo) {}
    /// Shard bytes of `database` that belong to no statement the observer
    /// was told of: a PostgreSQL session's COPY data and its close, the
    /// native front end's requests (each a statement), and the gateway's
    /// own calls (`database` = [`GATEWAY_TRAFFIC`]) when an observer asks
    /// for those ([`crate::meter::take_unmetered`]).
    fn shard_traffic(&self, _database: &str, _traffic: &crate::meter::Traffic) {}
    /// A statement the observer answers itself (`SHOW CLIENT STATS`), asked
    /// by `client`; `None` for every other.
    fn answer<'a>(&'a self, _client: &'a ClientInfo, _sql: &'a str) -> Option<std::pin::Pin<Box<dyn std::future::Future<Output = Answer> + Send + 'a>>> {
        None
    }
    /// Lines appended to the metrics endpoint (Prometheus text).
    fn metrics(&self) -> String {
        String::new()
    }
}

/// The database a traffic ledger books the gateway's own shard calls under
/// (Hello, map fetches, the configuration API's statements): never a real
/// database's name, which cannot hold parentheses unquoted.
pub const GATEWAY_TRAFFIC: &str = "(gateway)";

/// Several observers as one: each is told everything; the first that
/// answers a statement answers it; metrics are concatenated.
pub struct Observers(pub Vec<Arc<dyn Observer>>);

impl Observer for Observers {
    fn session_opened(&self, client: &ClientInfo) {
        self.0.iter().for_each(|o| o.session_opened(client));
    }
    fn statement(&self, client: &ClientInfo, stats: &StatementStats) {
        self.0.iter().for_each(|o| o.statement(client, stats));
    }
    fn session_closed(&self, client: &ClientInfo) {
        self.0.iter().for_each(|o| o.session_closed(client));
    }
    fn shard_traffic(&self, database: &str, traffic: &crate::meter::Traffic) {
        self.0.iter().for_each(|o| o.shard_traffic(database, traffic));
    }
    fn answer<'a>(&'a self, client: &'a ClientInfo, sql: &'a str) -> Option<std::pin::Pin<Box<dyn std::future::Future<Output = Answer> + Send + 'a>>> {
        self.0.iter().find_map(|o| o.answer(client, sql))
    }
    fn metrics(&self) -> String {
        self.0.iter().map(|o| o.metrics()).collect()
    }
}

/// Everything a hook crate can install.
#[derive(Clone)]
pub struct Hooks {
    pub user_routing: Arc<dyn UserRouting>,
    /// False for [`NoUserRouting`]: a configuration asking for per-user
    /// shards from a build without an implementation is refused at start.
    pub has_user_routing: bool,
    /// `None`: nothing is measured per statement beyond the counters.
    pub observer: Option<Arc<dyn Observer>>,
    /// Paths of the configuration API a hook crate serves.
    #[cfg(feature = "config_api")]
    pub api: Option<Arc<dyn crate::api::ApiExtension>>,
    /// Per-shard link compression, which a hook crate may set at run time
    /// (the enterprise API's `/v1/shards/{id}/compression`).
    pub link_compression: Arc<crate::state::LinkCompression>,
    /// Per-database fair use (limits.rs): the gateway sets its configured
    /// defaults at start, a hook crate each database's own values.
    pub limits: Arc<crate::limits::Limits>,
}

impl Default for Hooks {
    fn default() -> Self {
        Hooks {
            user_routing: Arc::new(NoUserRouting),
            has_user_routing: false,
            observer: None,
            #[cfg(feature = "config_api")]
            api: None,
            link_compression: Arc::default(),
            limits: Arc::new(crate::limits::Limits::new(crate::limits::Defaults { max_sessions: 0, max_in_flight: 0, wait_ms: 30_000 })),
        }
    }
}
