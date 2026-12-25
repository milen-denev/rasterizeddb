//! The gateway's configuration: a `key = value` file, then `--key=value`
//! flags over it (docs/gateway.md lists every key).

use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::time::Duration;

/// What a statement with no route key does (B1b, D8).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Unrouted {
    Refuse,
    FanOut,
}

/// What a write with no route key does (B1b). Never a gateway-wide default:
/// only a session's `SET rdb.unrouted_writes` turns it on.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum UnroutedWrites {
    Refuse,
    EachShard,
}

/// Per-user shards (G11).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum UserRoutingMode {
    Off,
    Prefer,
    Require,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AuthMode {
    /// SCRAM-SHA-256 (and -PLUS over TLS), verified by the gateway.
    Scram,
    /// No authentication: loopback benches only.
    Trust,
}

/// How the gateway trusts shard certificates.
#[derive(Clone, Debug)]
pub enum ShardTrust {
    AcceptAny,
    RootCa(String),
    Pinned(Vec<String>),
}

/// G0's floor bench.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Relay {
    Off,
    /// Byte-for-byte TCP relay to one address: no parsing at all.
    Tcp(String),
}

/// How a read that reaches several shards sees them (`rdb.consistent_fanout`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Consistent {
    /// Each shard at its own snapshot.
    Off,
    /// One snapshot, taken while the anchor holds commit decisions.
    Barrier,
    /// One snapshot, at a commit timestamp of the shards' hybrid logical
    /// clocks.
    Hlc,
}

#[derive(Clone, Debug)]
pub struct Config {
    pub listen: Vec<SocketAddr>,
    pub workers: usize,
    pub map_file: Option<String>,
    pub map_from: Option<String>,
    pub home_shard: Option<u32>,
    pub gateway_name: String,
    pub tls_cert: Option<String>,
    pub tls_key: Option<String>,
    pub shard_trust: ShardTrust,
    pub shard_cert: Option<String>,
    pub shard_key: Option<String>,
    pub auth: AuthMode,
    pub unrouted: Unrouted,
    pub user_routing: UserRoutingMode,
    /// Every session pinned to this shard (G0's mux floor: no routing).
    pub fixed_shard: Option<u32>,
    pub relay: Relay,
    pub max_sessions: usize,
    pub max_in_flight: usize,
    pub max_message_bytes: usize,
    pub max_batch_bytes: usize,
    /// The most the whole gateway holds of client messages and batches over
    /// 1 MiB, between their first byte and their shard's answer, of answers
    /// clients have not taken, and of what sessions keep. 0, the default:
    /// 1 GiB, or a quarter of what this process may use when that is less
    /// ([`Config::large_memory`]).
    pub large_message_memory: usize,
    /// How long a large message waits for that memory before it is refused.
    pub large_message_wait: std::time::Duration,
    /// The most one database's clients hold of `large_message_memory`, so
    /// one customer cannot keep the others' large statements out. 0, the
    /// default: half of it, or what one message of `max_message_bytes` needs
    /// when that is more, and an eighth of it is always left to others.
    pub database_large_message_memory: usize,
    /// As much for the answers one database's clients have not taken yet
    /// (`database_reply_memory`), and for what its sessions keep between
    /// statements (`database_session_memory`): prepared statements, settings,
    /// names listened on, waiting notifications. 0, the default: what
    /// `database_large_message_memory` comes to.
    pub database_reply_memory: usize,
    pub database_session_memory: usize,
    /// The most one session keeps of prepared statements, settings and names
    /// it listens on (`session_memory`).
    pub session_memory: usize,
    /// The most that waits of notifications for one session that takes none
    /// (`listener_queue_memory`).
    pub listener_queue_memory: usize,
    /// How long a message whose first byte arrived may go without another
    /// one before its connection is ended (`message_stall_secs`, 0 = never).
    /// Between messages a client may stay quiet for as long as it likes.
    pub message_stall: Duration,
    /// How long a connection may take from its accept to the end of its
    /// login (`login_timeout_secs`, 0 = no limit), and how many may be
    /// logging in at once: in all, and from one address (0 = no limit).
    /// They are counted apart from `max_sessions`.
    pub login_timeout: Duration,
    pub max_logins: usize,
    pub max_logins_per_address: usize,
    /// How many of `max_logins` are kept for addresses with only a few
    /// unfinished logins (at most half of them).
    pub max_logins_kept: usize,
    /// A file whose contents key the salt an unknown role is answered with.
    /// Give every gateway of a cluster the same one. Without it the salt is
    /// keyed by the configuration API's token, and without that by the
    /// cluster's id, which is no secret (`scram::salt_secret`).
    pub login_salt_secret_file: Option<String>,
    /// Whether the operator's role (`api_shard_role`) may log in to a
    /// customer's database through a gateway with `user_routing = require`.
    /// Off: it is answered as a role that does not exist, since the same
    /// verifier in every database would tell which databases there are.
    pub operator_logins: bool,
    pub gather_max_bytes: usize,
    /// The most a join's global tables may hold to be copied to every shard
    /// (`RouteTemplate::Broadcast`) rather than its sharded table gathered
    /// onto the home shard; 0 never copies.
    pub broadcast_max_bytes: usize,
    /// Whether a read no one shard can answer is gathered onto the home
    /// shard (B4.5) rather than refused.
    pub gather: bool,
    pub template_cache_per_core: usize,
    /// Statements routed by a template are refused by a shard whose schema
    /// has moved since, and routed again ([`crate::schema`]). On; off is
    /// what gateways did before 1.2.10.
    pub schema_check: bool,
    pub template_cache_shared: usize,
    pub auth_cache_secs: u64,
    pub admin: Option<SocketAddr>,
    /// The configuration API (`api`): where it listens, the file holding
    /// its bearer token, and the directory of the local store it keeps the
    /// configuration in.
    pub api_listen: Option<SocketAddr>,
    pub api_token_file: Option<std::path::PathBuf>,
    /// `POST /v1/sql` on the API's port (api_sql.rs): statements run for a
    /// database role that proves itself with its password. Off unless set.
    pub api_sql: bool,
    pub config_dir: Option<std::path::PathBuf>,
    /// Rebalancing from a client (`crate::rebalance`): the `rdb-shard`
    /// binary, the roles that may plan and run it, its login on the shards
    /// (the password in the environment variable named), each shard's native
    /// address when the map names rshard listeners, more flags for it, and
    /// the planner's tolerance and moves per run.
    pub rebalance_tool: Option<String>,
    pub rebalance_roles: Vec<String>,
    pub rebalance_user: String,
    pub rebalance_password_env: String,
    pub rebalance_native: Vec<String>,
    pub rebalance_extra: Vec<String>,
    pub rebalance_tolerance: f64,
    pub rebalance_max_moves: usize,
    pub native_listen: Option<SocketAddr>,
    /// The Redis protocol, routed by key (`kv`): where it listens, and each
    /// shard's Redis address.
    pub kv_listen: Option<SocketAddr>,
    pub kv_shards: BTreeMap<u32, String>,
    /// Two-phase commit for a transaction that writes on several shards
    /// (sharding-plan.md B5). Off: a transaction stays on its first shard.
    pub two_phase: bool,
    /// `balance_cores` (off by default): a core that accepted a connection
    /// hands it to the least loaded core when it holds more than one more.
    /// Off: the kernel's `SO_REUSEPORT` hash alone places connections, which
    /// for a handful of busy long-lived connections can leave cores idle;
    /// on, a lightly loaded gateway pays more wake-ups per statement (its
    /// sessions are spread thin), so it is for a gateway whose cores fill.
    pub balance_cores: bool,
    /// How `SET rdb.consistent_fanout = on` takes one snapshot across the
    /// shards: `barrier` (the default) holds commit decisions on the anchor
    /// while the parts begin; `hlc` reads every shard at one commit
    /// timestamp and holds nobody up, which needs `--commit-timestamps` on
    /// every shard. A session names either itself as well.
    pub consistent_fanout_mode: Consistent,
    /// Whether two-phase commits carry one commit timestamp to every part
    /// (on by default). A shard that gives none leaves the commit without.
    pub commit_clock: bool,
    /// The lock timeout every part of a multi-shard transaction runs under
    /// (ms), so a deadlock across shards, which no shard's own detector
    /// sees whole, ends in an error instead of a hang (B6).
    pub two_phase_lock_timeout_ms: u64,
    /// How often the deadlock detector reads every shard's waits between
    /// two-phase transactions (B4.2); 0 turns it off.
    pub deadlock_check_ms: u64,
    pub native_role: String,
    pub native_database: String,
    /// How long a stopping gateway waits for what is still open
    /// (`drain_secs`): then it is closed with `57P01`.
    pub drain: Duration,
    /// How long a new process started by a running gateway waits for that
    /// one to close the configuration store, counted from its last sign of
    /// life (`handover_store_wait_secs`).
    pub handover_store_wait: Duration,
    /// How long the process a new one took over from keeps the sessions it
    /// has (`handover_linger_secs`, [`crate::linger`]); zero: it drains at
    /// once. The new process's value counts.
    pub handover_linger: Duration,
    /// Over how long it closes its idle sessions after that
    /// (`handover_linger_spread_secs`).
    pub handover_linger_spread: Duration,
    /// `--check-config`: what this configuration names is read, as at a
    /// start, and the process ends ([`crate::check_config`]).
    pub check_only: bool,
    pub shard_timeout: Option<Duration>,
    /// How long one statement waits for its shard's answer before the
    /// gateway cancels it there and frees its turn under the database's
    /// cap (`shard_statement_timeout_secs`, default 900; 0: no limit). A
    /// shard that stops answering otherwise holds every turn it was given
    /// until it is restarted, and the database refuses everything (53400).
    pub shard_statement_timeout: Option<Duration>,
    pub server_version: String,
    pub retries: u32,
    /// How long a login of a paused route waits for it to open again
    /// before it is refused (`57P03`, retry).
    pub route_pause_wait: Duration,
    /// How long a call to a shard that cannot be reached waits for it to
    /// come back before it fails (`08006`): the length of a shard restart
    /// a client sees as a pause. Zero (the default): it fails at once.
    /// Only a call of which nothing was sent waits.
    pub shard_down_wait: Duration,
    /// Whether a shard can be held for a planned restart (`PUT
    /// /v1/shards/{id}/hold`). On, every session counts itself while it
    /// runs a statement or a transaction, which a hold reads. Off (the
    /// default): a hold is refused and nothing is counted.
    pub shard_hold: bool,
    /// `session_state_lost = end | keep`. `end` (the default): shards are
    /// asked what a session holds, a new shard session is given the settings
    /// and prepared statements the client's had, and a client whose
    /// temporary tables or sequences, advisory locks or cursors went with its shard's
    /// restart is told so (`57P01`) and disconnected. `keep`: nothing is
    /// asked and the session goes on without them, as before 1.2.10.
    pub end_lost_sessions: bool,
    /// Per-database fair use (limits.rs), the defaults every database gets
    /// unless the configuration API gave it its own: client sessions on
    /// this gateway (`database_max_sessions`), statements in flight
    /// (`database_max_in_flight`), and how long a statement over that cap
    /// waits for a turn before it is refused (`database_in_flight_wait_ms`).
    /// 0 = unlimited (the default).
    pub database_max_sessions: usize,
    pub database_max_in_flight: usize,
    pub database_in_flight_wait_ms: u64,
    /// How often the client certificate files are checked for a renewal
    /// (`tls_reload_secs`, 0 = never): a new pair is taken by new
    /// handshakes, open sessions keep theirs.
    pub tls_reload: Duration,
    /// The role and database the configuration API runs shard statements
    /// as (`SHARD MAP INSTALL`, tenants, hosting): a superuser of the
    /// shards' operator database.
    pub api_shard_role: String,
    /// The role the enterprise gateway's `--api-shard-role` names: the
    /// operator's as `api_shard_role` is, and hidden as it is.
    pub also_operator_role: Option<String>,
    pub api_shard_database: String,
    /// zstd level for the links to the shards (`shard_compression = zstd` or
    /// `zstd:LEVEL`); `None`: uncompressed, the default.
    pub shard_compression: Option<i32>,
    /// Frames shorter than this go uncompressed.
    pub shard_compression_min_bytes: u32,
    /// How many idle shard sessions each core keeps for its next clients
    /// (`session_pool`); 0, the default, keeps none. A client that
    /// disconnects leaves its shard sessions, reset, to the next client of
    /// the same database, role and startup parameters, which then opens
    /// none: for clients that connect per request.
    pub session_pool: usize,
    /// How long an idle shard session is kept before it is closed.
    pub session_pool_idle: Duration,
}

impl Default for Config {
    fn default() -> Self {
        Config {
            listen: vec!["0.0.0.0:6432".parse().unwrap()],
            workers: 0,
            map_file: None,
            map_from: None,
            home_shard: None,
            gateway_name: "rasterizeddb_gateway".to_string(),
            tls_cert: None,
            tls_key: None,
            shard_trust: ShardTrust::AcceptAny,
            shard_cert: None,
            shard_key: None,
            auth: AuthMode::Scram,
            unrouted: Unrouted::Refuse,
            user_routing: UserRoutingMode::Off,
            fixed_shard: None,
            relay: Relay::Off,
            max_sessions: 100_000,
            max_in_flight: 4096,
            max_message_bytes: 256 << 20,
            max_batch_bytes: 256 << 20,
            large_message_memory: 0,
            large_message_wait: std::time::Duration::from_secs(30),
            database_large_message_memory: 0,
            database_reply_memory: 0,
            database_session_memory: 0,
            session_memory: 64 << 20,
            listener_queue_memory: crate::notify::DEFAULT_QUEUE,
            message_stall: Duration::from_secs(60),
            login_timeout: Duration::from_secs(30),
            max_logins: 10_000,
            max_logins_per_address: 1_000,
            max_logins_kept: 2_500,
            login_salt_secret_file: None,
            operator_logins: false,
            gather_max_bytes: 256 << 20,
            broadcast_max_bytes: 16 << 20,
            template_cache_per_core: 4096,
            schema_check: true,
            template_cache_shared: 65_536,
            auth_cache_secs: 60,
            admin: None,
            api_listen: None,
            api_token_file: None,
            api_sql: false,
            config_dir: None,
            rebalance_tool: None,
            rebalance_roles: Vec::new(),
            rebalance_user: String::new(),
            rebalance_password_env: "RDB_PASSWORD".to_string(),
            rebalance_native: Vec::new(),
            rebalance_extra: Vec::new(),
            rebalance_tolerance: 0.10,
            rebalance_max_moves: 4,
            native_listen: None,
            kv_listen: None,
            kv_shards: BTreeMap::new(),
            two_phase: false,
            consistent_fanout_mode: Consistent::Barrier,
            commit_clock: true,
            balance_cores: false,
            two_phase_lock_timeout_ms: 5000,
            deadlock_check_ms: 1000,
            gather: true,
            native_role: String::new(),
            native_database: String::new(),
            drain: Duration::from_secs(30),
            handover_store_wait: Duration::from_secs(120),
            handover_linger: Duration::from_secs(3600),
            handover_linger_spread: Duration::from_secs(300),
            check_only: false,
            shard_timeout: None,
            shard_statement_timeout: Some(Duration::from_secs(900)),
            server_version: "17.0".to_string(),
            retries: 3,
            route_pause_wait: Duration::from_secs(30),
            shard_down_wait: Duration::ZERO,
            shard_hold: false,
            end_lost_sessions: true,
            database_max_sessions: 0,
            database_max_in_flight: 0,
            database_in_flight_wait_ms: 30_000,
            tls_reload: Duration::from_secs(60),
            api_shard_role: "rasterized".to_string(),
            also_operator_role: None,
            api_shard_database: "postgres".to_string(),
            shard_compression: None,
            shard_compression_min_bytes: 1024,
            session_pool: 0,
            session_pool_idle: Duration::from_secs(30),
        }
    }
}

const USAGE: &str = "usage: rasterizeddb_gateway [--config <file>] [--<key>=<value> ...]\n\
see docs/gateway.md for the keys";

impl Config {
    /// The configuration from the command line: `--config <file>` (or
    /// `--config=<file>`) is read first, then every other `--key=value`
    /// overrides it.
    pub fn from_args(args: impl Iterator<Item = String>) -> Result<Config, String> {
        let args: Vec<String> = args.collect();
        let mut pairs: Vec<(String, String)> = Vec::new();
        let mut file: Option<String> = None;
        let mut i = 0;
        let mut check_only = false;
        while i < args.len() {
            let a = &args[i];
            if a == "--check-config" {
                check_only = true;
                i += 1;
                continue;
            }
            if a == "--help" || a == "-h" {
                return Err(USAGE.to_string());
            }
            let Some(flag) = a.strip_prefix("--") else {
                return Err(format!("unexpected argument {a:?}\n{USAGE}"));
            };
            let (k, v) = match flag.split_once('=') {
                Some((k, v)) => (k.to_string(), v.to_string()),
                None => {
                    i += 1;
                    let v = args.get(i).ok_or_else(|| format!("--{flag} needs a value\n{USAGE}"))?;
                    (flag.to_string(), v.clone())
                }
            };
            let k = k.replace('-', "_");
            if k == "config" {
                file = Some(v);
            } else {
                pairs.push((k, v));
            }
            i += 1;
        }
        let mut entries: BTreeMap<String, String> = BTreeMap::new();
        if let Some(path) = &file {
            let text = std::fs::read_to_string(path).map_err(|e| format!("{path}: {e}"))?;
            for (n, line) in text.lines().enumerate() {
                let line = line.split('#').next().unwrap_or("").trim();
                if line.is_empty() {
                    continue;
                }
                let (k, v) = line
                    .split_once('=')
                    .ok_or_else(|| format!("{path}:{}: expected key = value", n + 1))?;
                entries.insert(k.trim().replace('-', "_"), v.trim().to_string());
            }
        }
        for (k, v) in pairs {
            entries.insert(k, v);
        }
        let mut c = Config::default();
        for (k, v) in &entries {
            c.set(k, v).map_err(|e| format!("{k}: {e}"))?;
        }
        c.validate()?;
        c.check_only = check_only;
        Ok(c)
    }

    /// Sets `k` to `v` as a config file line does (the API's settings use
    /// it too, so a value it stores is one the gateway reads).
    pub fn set(&mut self, k: &str, v: &str) -> Result<(), String> {
        let num = |v: &str| v.parse::<u64>().map_err(|_| format!("{v:?} is not a number"));
        let opt = |v: &str| (!v.is_empty() && v != "off" && v != "none").then(|| v.to_string());
        // A comma- or space-separated list.
        let list = |v: &str| v.split([',', ' ']).map(str::trim).filter(|x| !x.is_empty()).map(str::to_string).collect::<Vec<String>>();
        match k {
            "listen" => {
                self.listen = v
                    .split(',')
                    .map(|a| a.trim().parse::<SocketAddr>().map_err(|_| format!("{a:?} is not host:port")))
                    .collect::<Result<_, _>>()?;
            }
            "workers" => self.workers = num(v)? as usize,
            "map" | "map_file" => self.map_file = opt(v),
            "map_from" => self.map_from = opt(v),
            "home_shard" => self.home_shard = Some(num(v)? as u32),
            "gateway_name" => self.gateway_name = v.to_string(),
            "tls_cert" => self.tls_cert = opt(v),
            "tls_key" => self.tls_key = opt(v),
            "shard_cert" => self.shard_cert = opt(v),
            "shard_key" => self.shard_key = opt(v),
            "shard_trust" => {
                self.shard_trust = if v == "accept_any" {
                    ShardTrust::AcceptAny
                } else if let Some(f) = v.strip_prefix("ca:") {
                    ShardTrust::RootCa(f.to_string())
                } else if let Some(fps) = v.strip_prefix("pinned:") {
                    ShardTrust::Pinned(fps.split(',').map(|s| s.trim().to_string()).collect())
                } else {
                    return Err("expected accept_any, ca:<file> or pinned:<fp>[,<fp>…]".into());
                }
            }
            "auth" => {
                self.auth = match v {
                    "scram" => AuthMode::Scram,
                    "trust" => AuthMode::Trust,
                    _ => return Err("expected scram or trust".into()),
                }
            }
            "unrouted" => {
                self.unrouted = match v {
                    "refuse" => Unrouted::Refuse,
                    "fan_out" => Unrouted::FanOut,
                    _ => return Err("expected refuse or fan_out".into()),
                }
            }
            "unrouted_writes" => {
                if v != "refuse" {
                    return Err("each_shard is never a gateway-wide default (sharding-plan.md B1b); set it per session with SET rdb.unrouted_writes".into());
                }
            }
            "user_routing" => {
                self.user_routing = match v {
                    "off" => UserRoutingMode::Off,
                    "prefer" => UserRoutingMode::Prefer,
                    "require" => UserRoutingMode::Require,
                    _ => return Err("expected off, prefer or require".into()),
                }
            }
            "fixed_shard" => self.fixed_shard = opt(v).map(|s| s.parse::<u32>()).transpose().map_err(|_| "not a shard id")?,
            "relay" => {
                self.relay = match v.strip_prefix("tcp:") {
                    Some(a) => Relay::Tcp(a.to_string()),
                    None if v == "off" => Relay::Off,
                    None => return Err("expected off or tcp:<host:port>".into()),
                }
            }
            "max_sessions" => self.max_sessions = num(v)? as usize,
            "max_in_flight" => self.max_in_flight = num(v)?.max(1) as usize,
            "max_message_bytes" => self.max_message_bytes = num(v)? as usize,
            "max_batch_bytes" => self.max_batch_bytes = num(v)? as usize,
            "large_message_memory" => self.large_message_memory = num(v)? as usize,
            "large_message_wait_secs" => self.large_message_wait = std::time::Duration::from_secs(num(v)?),
            "database_large_message_memory" => self.database_large_message_memory = num(v)? as usize,
            "database_reply_memory" => self.database_reply_memory = num(v)? as usize,
            "database_session_memory" => self.database_session_memory = num(v)? as usize,
            "session_memory" => self.session_memory = num(v)? as usize,
            "listener_queue_memory" => self.listener_queue_memory = num(v)? as usize,
            "message_stall_secs" => self.message_stall = Duration::from_secs(num(v)?),
            "login_timeout_secs" => self.login_timeout = Duration::from_secs(num(v)?),
            "max_logins" => self.max_logins = num(v)? as usize,
            "max_logins_per_address" => self.max_logins_per_address = num(v)? as usize,
            "max_logins_kept" => self.max_logins_kept = num(v)? as usize,
            "login_salt_secret_file" => self.login_salt_secret_file = opt(v),
            "operator_logins" => {
                self.operator_logins = match v.to_ascii_lowercase().as_str() {
                    "on" | "true" | "1" => true,
                    "off" | "false" | "0" => false,
                    _ => return Err("on or off".into()),
                }
            }
            "gather_max_bytes" => self.gather_max_bytes = num(v)? as usize,
            "broadcast_max_bytes" => self.broadcast_max_bytes = num(v)? as usize,
            "template_cache_per_core" => self.template_cache_per_core = num(v)?.max(16) as usize,
            "schema_check" => {
                self.schema_check = match v.to_ascii_lowercase().as_str() {
                    "on" | "true" | "1" => true,
                    "off" | "false" | "0" => false,
                    _ => return Err(format!("schema_check is on or off, not {v:?}")),
                }
            }
            "template_cache_shared" => self.template_cache_shared = num(v)?.max(16) as usize,
            "auth_cache_secs" => self.auth_cache_secs = num(v)?,
            "admin" => self.admin = opt(v).map(|a| a.parse()).transpose().map_err(|_| "not host:port")?,
            "native_listen" => self.native_listen = opt(v).map(|a| a.parse()).transpose().map_err(|_| "not host:port")?,
            "two_phase_lock_timeout_ms" => self.two_phase_lock_timeout_ms = num(v)?,
            "deadlock_check_ms" => self.deadlock_check_ms = num(v)?,
            "session_pool" => self.session_pool = num(v)? as usize,
            "session_pool_idle_secs" => self.session_pool_idle = Duration::from_secs(num(v)?.max(1)),
            "gather" => self.gather = matches!(v, "on" | "true" | "1"),
            "balance_cores" => {
                self.balance_cores = match v.to_ascii_lowercase().as_str() {
                    "on" | "true" | "1" => true,
                    "off" | "false" | "0" => false,
                    _ => return Err("on or off".into()),
                }
            }
            "two_phase" => {
                self.two_phase = match v.to_ascii_lowercase().as_str() {
                    "on" | "true" | "1" => true,
                    "off" | "false" | "0" => false,
                    _ => return Err("on or off".into()),
                }
            }
            "consistent_fanout_mode" => {
                self.consistent_fanout_mode = match v.to_ascii_lowercase().as_str() {
                    "barrier" => Consistent::Barrier,
                    "hlc" => Consistent::Hlc,
                    _ => return Err("barrier or hlc".into()),
                }
            }
            "commit_clock" => {
                self.commit_clock = match v.to_ascii_lowercase().as_str() {
                    "on" | "true" | "1" => true,
                    "off" | "false" | "0" => false,
                    _ => return Err("on or off".into()),
                }
            }
            "kv_listen" => self.kv_listen = opt(v).map(|a| a.parse()).transpose().map_err(|_| "not host:port")?,
            "kv_shards" => {
                for item in v.split(',').map(str::trim).filter(|s| !s.is_empty()) {
                    let (id, addr) = item.split_once('=').ok_or("write ID=ADDR:PORT[,ID=ADDR:PORT…]")?;
                    let id: u32 = id.trim().parse().map_err(|_| "not a shard id")?;
                    self.kv_shards.insert(id, addr.trim().to_string());
                }
            }
            "native_role" => self.native_role = v.to_string(),
            "native_database" => self.native_database = v.to_string(),
            "drain_secs" => self.drain = Duration::from_secs(num(v)?),
            // A month at most: what is added to a time must not overflow it.
            "handover_linger_secs" => self.handover_linger = Duration::from_secs(num(v)?.min(30 * 86_400)),
            "handover_linger_spread_secs" => self.handover_linger_spread = Duration::from_secs(num(v)?.min(86_400)),
            "handover_store_wait_secs" => self.handover_store_wait = Duration::from_secs(num(v)?.max(1)),
            "shard_timeout_ms" => {
                let ms = num(v)?;
                self.shard_timeout = (ms > 0).then(|| Duration::from_millis(ms));
            }
            "shard_statement_timeout_secs" => {
                let secs = num(v)?;
                self.shard_statement_timeout = (secs > 0).then(|| Duration::from_secs(secs));
            }
            "server_version" => self.server_version = v.to_string(),
            "route_pause_wait_secs" => self.route_pause_wait = Duration::from_secs(num(v)?),
            "shard_down_wait_secs" => self.shard_down_wait = Duration::from_secs(num(v)?),
            "shard_hold" => {
                self.shard_hold = match v {
                    "on" | "true" | "1" => true,
                    "off" | "false" | "0" => false,
                    _ => return Err("on or off".into()),
                }
            }
            "session_state_lost" => {
                self.end_lost_sessions = match v.trim().to_ascii_lowercase().as_str() {
                    "end" => true,
                    "keep" => false,
                    _ => return Err("end or keep".into()),
                }
            }
            "database_max_sessions" => self.database_max_sessions = num(v)? as usize,
            "database_max_in_flight" => self.database_max_in_flight = num(v)? as usize,
            "database_in_flight_wait_ms" => self.database_in_flight_wait_ms = num(v)?,
            "tls_reload_secs" => self.tls_reload = Duration::from_secs(num(v)?),
            "api_shard_role" => self.api_shard_role = v.trim().to_string(),
            "api_shard_database" => self.api_shard_database = v.trim().to_string(),
            "retries" => self.retries = num(v)?.min(10) as u32,
            "shard_compression" => {
                self.shard_compression = match v.trim().to_ascii_lowercase().as_str() {
                    "off" | "none" | "" => None,
                    "zstd" => Some(3),
                    other => match other.strip_prefix("zstd:").map(|l| l.parse::<i32>()) {
                        Some(Ok(l)) if (-7..=22).contains(&l) && l != 0 => Some(l),
                        _ => return Err("off, zstd or zstd:LEVEL (-7 to 22, not 0)".into()),
                    },
                };
                if self.shard_compression.is_some() && !cfg!(feature = "shard_compression") {
                    return Err("this gateway was built without the shard_compression feature".into());
                }
            }
            "shard_compression_min_bytes" => self.shard_compression_min_bytes = num(v)?.clamp(64, u32::MAX as u64) as u32,
            "api_listen" => self.api_listen = opt(v).map(|a| a.parse()).transpose().map_err(|_| "not host:port")?,
            "api_token_file" => self.api_token_file = opt(v).map(std::path::PathBuf::from),
            "api_sql" => {
                self.api_sql = match v.to_ascii_lowercase().as_str() {
                    "on" | "true" | "1" => true,
                    "off" | "false" | "0" => false,
                    _ => return Err("on or off".into()),
                }
            }
            "config_dir" => self.config_dir = opt(v).map(std::path::PathBuf::from),
            "rebalance_tool" => self.rebalance_tool = opt(v),
            "rebalance_roles" => self.rebalance_roles = list(v),
            "rebalance_user" => self.rebalance_user = v.trim().to_string(),
            "rebalance_password_env" => self.rebalance_password_env = v.trim().to_string(),
            "rebalance_native" => {
                let specs = list(v);
                if let Some(bad) = specs.iter().find(|s| s.split_once('=').is_none_or(|(id, addr)| id.parse::<u32>().is_err() || addr.is_empty())) {
                    return Err(format!("{bad:?}: write ID=HOST:PORT"));
                }
                self.rebalance_native = specs;
            }
            "rebalance_extra" => self.rebalance_extra = v.split_whitespace().map(str::to_string).collect(),
            "rebalance_tolerance" => {
                self.rebalance_tolerance = v.trim().parse::<f64>().ok().filter(|t| *t > 0.0 && *t < 1.0).ok_or("a fraction between 0 and 1")?
            }
            "rebalance_max_moves" => self.rebalance_max_moves = num(v)?.max(1) as usize,
            _ => return Err("unknown key".into()),
        }
        Ok(())
    }

    fn validate(&self) -> Result<(), String> {
        if self.relay == Relay::Off && self.map_file.is_none() && self.map_from.is_none() {
            return Err("one of map = <file> or map_from = <shard host:port> is needed".into());
        }
        if self.tls_cert.is_some() != self.tls_key.is_some() {
            return Err("tls_cert and tls_key go together".into());
        }
        if self.shard_cert.is_some() != self.shard_key.is_some() {
            return Err("shard_cert and shard_key go together".into());
        }
        #[cfg(not(feature = "tls"))]
        if self.tls_cert.is_some() {
            return Err("tls_cert: this gateway was built without the tls feature".into());
        }
        #[cfg(not(feature = "native"))]
        if self.native_listen.is_some() {
            return Err("native_listen: this gateway was built without the native feature".into());
        }
        // Under SCRAM each native login proves its own role; under trust
        // every request runs as the one configured.
        if self.native_listen.is_some() && self.auth == AuthMode::Trust && self.native_role.is_empty() {
            return Err("native_listen with auth = trust runs every request as native_role: name one (or use auth = scram)".into());
        }
        if self.max_message_bytes < 1024 || self.max_batch_bytes < self.max_message_bytes.min(1 << 20) {
            return Err("max_message_bytes must be at least 1024 and max_batch_bytes at least 1 MiB".into());
        }
        // What a frame to a shard may carry (`rshard::MAX_FIELD`), with room
        // for what the gateway puts in front of a batch.
        const FRAME: usize = 1000 << 20;
        if self.max_message_bytes > FRAME || self.max_batch_bytes > FRAME {
            return Err("max_message_bytes and max_batch_bytes may be at most 1000 MiB".into());
        }
        Ok(())
    }

    /// The memory for large messages, unread answers and what sessions keep.
    pub fn large_memory(&self) -> usize {
        match self.large_message_memory {
            0 => automatic_memory(process_memory()),
            n => n,
        }
    }

    /// What one database's clients may hold of [`Self::large_memory`] with
    /// their messages.
    pub fn database_large_share(&self) -> usize {
        self.share_of(self.database_large_message_memory)
    }

    /// With the answers they have not taken.
    pub fn database_reply_share(&self) -> usize {
        match self.database_reply_memory {
            0 => self.database_large_share(),
            n => self.share_of(n),
        }
    }

    /// And with what their sessions keep.
    pub fn database_session_share(&self) -> usize {
        match self.database_session_memory {
            0 => self.database_large_share(),
            n => self.share_of(n),
        }
    }

    /// One database's share, as configured (0: automatic). By itself never
    /// under what one message of the largest size needs, or a database alone
    /// on the gateway could not send it, unless that left nothing to others.
    fn share_of(&self, configured: usize) -> usize {
        // Messages under 1 MiB count in it too and are always to be had,
        // however little the gateway holds of larger ones.
        const LEAST: usize = 16 << 20;
        let whole = self.large_memory();
        match configured {
            0 => (whole / 2).max(self.max_message_bytes.saturating_add(5)).min(whole - whole / 8),
            n => n.min(whole),
        }
        .max(LEAST)
    }

    /// Whether `role` may log in to `database` here, as far as the
    /// operator's own role goes (`operator_logins`).
    pub fn hides_operator(&self, database: &str, role: &str) -> bool {
        self.user_routing == UserRoutingMode::Require && !self.operator_logins && self.operators_role(role) && database != self.api_shard_database
    }

    fn operators_role(&self, role: &str) -> bool {
        role == self.api_shard_role || self.also_operator_role.as_deref() == Some(role)
    }

    /// Whether a login of `role` to `database` is the operator's: in its own
    /// database, and in the others where it logs in to those.
    #[cfg(feature = "native")]
    pub(crate) fn is_operator(&self, database: &str, role: &str) -> bool {
        self.operators_role(role) && (self.operator_logins || database == self.api_shard_database)
    }

    /// Worker threads: the configured count, or one per available core.
    /// The per-database defaults (limits.rs).
    pub fn database_limits(&self) -> crate::limits::Defaults {
        crate::limits::Defaults {
            max_sessions: self.database_max_sessions,
            max_in_flight: self.database_max_in_flight,
            wait_ms: self.database_in_flight_wait_ms,
        }
    }

    pub fn worker_count(&self) -> usize {
        if self.workers > 0 {
            return self.workers;
        }
        std::thread::available_parallelism().map(|n| n.get()).unwrap_or(1)
    }
}

/// The memory for large messages when none is configured. A message is counted
/// once, and is there up to three times while it is sent to its shard (as it
/// came, as a request, and in the link's buffer); the rest of the process needs
/// room too, or the system ends it for everybody.
fn automatic_memory(process: Option<u64>) -> usize {
    const MOST: u64 = 1 << 30;
    process.map_or(MOST, |p| (p / 4).min(MOST)) as usize
}

/// The memory this process may use: the cgroup's limit (a systemd unit's
/// `MemoryMax`, a container's), else the machine's memory. `None` where
/// neither is known.
fn process_memory() -> Option<u64> {
    static FOUND: std::sync::OnceLock<Option<u64>> = std::sync::OnceLock::new();
    *FOUND.get_or_init(|| {
        let total = std::fs::read_to_string("/proc/meminfo")
            .ok()?
            .lines()
            .find_map(|l| l.strip_prefix("MemTotal:"))
            .and_then(|v| v.trim().trim_end_matches("kB").trim().parse::<u64>().ok())
            .map(|kb| kb * 1024)?;
        let cgroup = std::fs::read_to_string("/proc/self/cgroup")
            .ok()
            .and_then(|s| s.lines().find_map(|l| l.strip_prefix("0::")).map(str::to_string))
            .and_then(|path| std::fs::read_to_string(format!("/sys/fs/cgroup{}/memory.max", path.trim())).ok())
            .and_then(|v| v.trim().parse::<u64>().ok());
        Some(cgroup.map_or(total, |c| c.min(total)))
    })
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::{Config, UserRoutingMode};

    #[test]
    fn one_database_has_a_part_of_the_large_message_memory_that_fits_its_largest_message() {
        let mut c = Config::default();
        c.set("large_message_memory", "1073741824").unwrap();
        assert_eq!(c.database_large_share(), 512 << 20, "half of it");
        c.set("large_message_memory", "402653184").unwrap();
        assert_eq!(c.database_large_share(), (256 << 20) + 5, "the largest message still fits");
        assert_eq!((c.database_reply_share(), c.database_session_share()), ((256 << 20) + 5, (256 << 20) + 5));
        c.set("large_message_memory", "268435456").unwrap();
        assert_eq!(c.database_large_share(), 224 << 20, "one database never has it all");
        c.set("large_message_memory", "402653184").unwrap();
        c.set("database_reply_memory", "50000000").unwrap();
        c.set("database_session_memory", "60000000").unwrap();
        assert_eq!((c.database_reply_share(), c.database_session_share()), (50_000_000, 60_000_000));
        c.set("database_large_message_memory", "90000000").unwrap();
        assert_eq!(c.database_large_share(), 90_000_000);
        c.set("large_message_memory", "1000").unwrap();
        assert_eq!(c.database_large_share(), 16 << 20, "statements of ordinary size always fit");
    }

    #[test]
    fn the_memory_for_large_messages_leaves_the_process_room() {
        assert_eq!(super::automatic_memory(None), 1 << 30);
        assert_eq!(super::automatic_memory(Some(64 << 30)), 1 << 30);
        assert_eq!(super::automatic_memory(Some(1 << 30)), 256 << 20, "a unit with MemoryMax=1G");
        let c = Config::default();
        assert!(c.large_memory() > 0 && c.large_memory() <= 1 << 30);
    }

    #[test]
    fn the_operators_role_is_hidden_in_customers_databases_only() {
        let mut c = Config::default();
        assert!(!c.hides_operator("shop", "rasterized"), "one owner: nothing to hide");
        c.user_routing = UserRoutingMode::Require;
        assert!(c.hides_operator("shop", "rasterized"));
        assert!(!c.hides_operator("postgres", "rasterized") && !c.hides_operator("shop", "ana"));
        c.also_operator_role = Some("root".into());
        assert!(c.hides_operator("shop", "root") && c.hides_operator("shop", "rasterized"), "however it is named");
        c.set("operator_logins", "on").unwrap();
        assert!(!c.hides_operator("shop", "rasterized"));
    }

    #[test]
    fn a_statement_waits_fifteen_minutes_for_its_shard_by_default_and_zero_means_no_limit() {
        let mut c = Config::default();
        assert_eq!(c.shard_statement_timeout, Some(Duration::from_secs(900)));
        c.set("shard_statement_timeout_secs", "30").unwrap();
        assert_eq!(c.shard_statement_timeout, Some(Duration::from_secs(30)));
        c.set("shard_statement_timeout_secs", "0").unwrap();
        assert_eq!(c.shard_statement_timeout, None);
        assert!(c.set("shard_statement_timeout_secs", "soon").is_err());
    }
}
