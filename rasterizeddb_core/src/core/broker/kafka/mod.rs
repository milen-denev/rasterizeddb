//! The Kafka protocol on `--kafka-port` (feature `broker_kafka`,
//! docs/broker.md §7).
//!
//! The server presents itself as a one-broker cluster, node 1, and serves the
//! non-flexible versions of the APIs a producer, a consumer group and an admin
//! client use ([`versions`]). That is the protocol level of Kafka 2.1, which is
//! the floor that current clients (Kafka 4.x, librdkafka 2.x) still require
//! (KIP-896). A client asks ApiVersions first and keeps to what it is told.
//!
//! - A Kafka topic is a topic, and a partition is a partition.
//! - A produced RecordBatch is rebuilt as a native batch ([`codec`]). Its
//!   producer id, epoch and sequence carry over, so idempotent producers are
//!   deduplicated by the partition's own check.
//! - A fetch rebuilds Kafka batches from stored ones.
//! - A consumer group's committed offsets are an ordered subscription named
//!   after the group, one per topic, made at the first commit. The group
//!   rounds run in [`group`].
//!
//! As on a Kafka broker, a connection's requests are answered in order, one at
//! a time. A JoinGroup or a long-poll fetch therefore holds up only its own
//! connection.

pub mod codec;
pub mod group;

use std::io;
use std::sync::Arc;
use std::sync::atomic::{AtomicI64, Ordering};
use std::time::Duration;

use rasterizeddb_mq::wire::{Code, Durability, SubConfig, SubMode, TopicConfig};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

use self::codec::{In, Out};
use self::group::Groups;
use super::acl::{self, Access, Kind, Need};
use super::{Broker, BrokerError, DdlPolicy, ddl_policy};
use crate::core::database::Database;
use crate::core::listen::{self, Listeners, Sock, SocketSpec};

/// The node id this server is in its one-node cluster.
const NODE: i32 = 1;
const CLUSTER_ID: &str = "rasterizeddb";

/// `(api key, lowest version, highest version)` served.
pub const VERSIONS: &[(i16, i16, i16)] = &[
    (PRODUCE, 3, 8),
    (FETCH, 4, 11),
    (LIST_OFFSETS, 1, 5),
    (METADATA, 1, 8),
    (OFFSET_COMMIT, 2, 7),
    (OFFSET_FETCH, 1, 5),
    (FIND_COORDINATOR, 0, 2),
    (JOIN_GROUP, 2, 5),
    (HEARTBEAT, 0, 3),
    (LEAVE_GROUP, 0, 3),
    (SYNC_GROUP, 0, 3),
    (DESCRIBE_GROUPS, 0, 4),
    (LIST_GROUPS, 0, 2),
    (SASL_HANDSHAKE, 0, 1),
    (API_VERSIONS, 0, 2),
    (CREATE_TOPICS, 2, 4),
    (DELETE_TOPICS, 1, 3),
    (INIT_PRODUCER_ID, 0, 1),
    (DESCRIBE_CONFIGS, 0, 2),
    (SASL_AUTHENTICATE, 0, 1),
    (DELETE_GROUPS, 0, 1),
    (OFFSET_DELETE, 0, 0),
];

/// The versions table, for docs and tests.
pub fn versions() -> &'static [(i16, i16, i16)] {
    VERSIONS
}

const PRODUCE: i16 = 0;
const FETCH: i16 = 1;
const LIST_OFFSETS: i16 = 2;
const METADATA: i16 = 3;
const OFFSET_COMMIT: i16 = 8;
const OFFSET_FETCH: i16 = 9;
const FIND_COORDINATOR: i16 = 10;
const JOIN_GROUP: i16 = 11;
const HEARTBEAT: i16 = 12;
const LEAVE_GROUP: i16 = 13;
const SYNC_GROUP: i16 = 14;
const DESCRIBE_GROUPS: i16 = 15;
const LIST_GROUPS: i16 = 16;
const SASL_HANDSHAKE: i16 = 17;
const API_VERSIONS: i16 = 18;
const CREATE_TOPICS: i16 = 19;
const DELETE_TOPICS: i16 = 20;
const INIT_PRODUCER_ID: i16 = 22;
const DESCRIBE_CONFIGS: i16 = 32;
const SASL_AUTHENTICATE: i16 = 36;
const DELETE_GROUPS: i16 = 42;
const OFFSET_DELETE: i16 = 47;

// Error codes.
const E_NONE: i16 = 0;
const E_OFFSET_OUT_OF_RANGE: i16 = 1;
const E_CORRUPT: i16 = 2;
const E_UNKNOWN_TOPIC: i16 = 3;
const E_TOPIC_AUTH: i16 = 29;
const E_GROUP_AUTH: i16 = 30;
const E_MESSAGE_TOO_LARGE: i16 = 10;
const E_INVALID_TOPIC: i16 = 17;
const E_UNSUPPORTED_SASL: i16 = 33;
const E_ILLEGAL_SASL_STATE: i16 = 34;
const E_UNSUPPORTED_VERSION: i16 = 35;
const E_TOPIC_EXISTS: i16 = 36;
const E_INVALID_PARTITIONS: i16 = 37;
const E_INVALID_CONFIG: i16 = 40;
const E_INVALID_REQUEST: i16 = 42;
const E_OUT_OF_ORDER_SEQUENCE: i16 = 45;
const E_INVALID_PRODUCER_EPOCH: i16 = 47;
const E_TRANSACTIONAL_ID_AUTH: i16 = 53;
const E_SASL_FAILED: i16 = 58;
const E_KAFKA_STORAGE: i16 = 56;
const E_NON_EMPTY_GROUP: i16 = 68;
const E_GROUP_ID_NOT_FOUND: i16 = 69;
const E_INVALID_RECORD: i16 = 87;
const E_UNKNOWN: i16 = -1;

/// How Kafka clients prove who they are.
#[derive(Clone, Debug)]
pub enum KafkaAuth {
    /// No SASL: only on loopback, or a socket only its owner and group reach.
    Trust,
    /// SASL PLAIN against the database's roles (use TLS: PLAIN sends the
    /// password as it is).
    Sasl,
}

#[derive(Clone)]
pub struct KafkaConfig {
    pub addr: String,
    pub port: Option<u16>,
    pub socket: Option<SocketSpec>,
    /// The host clients are told to connect to (Metadata, FindCoordinator).
    pub advertised_host: String,
    pub advertised_port: Option<u16>,
    pub auth: KafkaAuth,
    pub threads: Option<usize>,
    pub tls: Option<tokio_rustls::TlsAcceptor>,
    /// Create a topic a client names in Metadata or Produce, as Kafka's
    /// `auto.create.topics.enable`.
    pub auto_create: bool,
    pub default_partitions: u32,
}

impl std::fmt::Debug for KafkaConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("KafkaConfig")
            .field("addr", &self.addr)
            .field("port", &self.port)
            .field("advertised_host", &self.advertised_host)
            .field("auth", &self.auth)
            .field("tls", &self.tls.is_some())
            .finish()
    }
}

/// Binds the listeners, refusing an unauthenticated one anyone can reach.
pub async fn bind(config: &KafkaConfig) -> io::Result<Listeners> {
    if config.port.is_none() && config.socket.is_none() {
        return Err(io::Error::new(io::ErrorKind::InvalidInput, "the Kafka protocol needs --kafka-port"));
    }
    if matches!(config.auth, KafkaAuth::Trust) && config.port.is_some() && !listen::is_loopback(&config.addr) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!(
                "--kafka-auth trust on {} would let anyone on the network read and write every topic; \
                 bind 127.0.0.1 or use --kafka-auth sasl",
                config.addr
            ),
        ));
    }
    listen::bind(&config.addr, config.port, config.socket.as_ref()).await
}

/// One database's Kafka: its broker and its consumer groups. Two databases'
/// groups of the same name are two groups.
struct Tenant {
    database: rclite::Arc<Database>,
    broker: Arc<Broker>,
    groups: Groups,
}

struct Shared {
    served: listen::Served,
    /// The default database's, held for the server's life.
    default: Arc<Tenant>,
    /// Every other database's, while a connection uses it.
    tenants: listen::PerDatabase<Tenant>,
    config: KafkaConfig,
    port: u16,
    main: tokio::runtime::Handle,
    next_producer: AtomicI64,
}

/// Serves the Kafka protocol until a listener fails.
///
/// A SASL PLAIN user `role@database` works on that database's broker; a
/// plain `role` (and every connection under `trust`) on the default
/// database's.
pub async fn serve(listeners: Listeners, served: impl Into<listen::Served>, config: KafkaConfig) -> io::Result<()> {
    let served = served.into();
    let database = served.default.clone();
    let broker = database.broker.get().map_err(|e| io::Error::other(e.to_string()))?;
    if matches!(config.auth, KafkaAuth::Sasl) && config.tls.is_none() && !listen::is_loopback(&config.addr) {
        log::warn!(
            "kafka: SASL PLAIN on {} without --kafka-tls on: passwords cross the network in the clear",
            config.addr
        );
    }
    let port = config.advertised_port.or_else(|| listeners.tcp_port()).unwrap_or(9092);
    log::info!(
        "broker: Kafka protocol on {}:{} (advertised as {}:{port}, {})",
        config.addr,
        listeners.tcp_port().unwrap_or(0),
        config.advertised_host,
        match config.auth {
            KafkaAuth::Trust => "no authentication",
            KafkaAuth::Sasl => "SASL PLAIN, database roles",
        }
    );
    // Producer ids must not repeat across restarts, or a new producer could
    // inherit an old one's sequence: start from the clock.
    let start = (super::now_us().max(1) << 8) & i64::MAX;
    let shared = Arc::new(Shared {
        served,
        default: Arc::new(Tenant { database, broker, groups: Groups::default() }),
        tenants: listen::PerDatabase::default(),
        port,
        main: tokio::runtime::Handle::current(),
        next_producer: AtomicI64::new(start),
        config,
    });
    {
        let weak = Arc::downgrade(&shared);
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(Duration::from_secs(1)).await;
                let Some(s) = weak.upgrade() else { return };
                s.default.groups.tick();
                for t in s.tenants.live() {
                    t.groups.tick();
                }
            }
        });
    }
    let threads = listen::default_threads(shared.config.threads);
    listen::serve_per_core(listeners, "kafka", threads, move |socket, peer| {
        let shared = shared.clone();
        async move {
            let Some(socket) = listen::tls_accept(socket, shared.config.tls.as_ref(), &peer, "kafka").await else {
                return;
            };
            if let Some(Err(e)) = listen::until_ended(connection(socket, shared, client_host(&peer))).await {
                if !matches!(e.kind(), io::ErrorKind::ConnectionReset | io::ErrorKind::BrokenPipe | io::ErrorKind::UnexpectedEof) {
                    log::warn!("kafka: connection from {peer} ended: {e}");
                }
            }
        }
    })
    .await
}

/// The largest request accepted.
const MAX_REQUEST: usize = 100 << 20;
/// A request before SASL may be at most this big.
const UNAUTH_REQUEST: usize = 64 << 10;

/// The host part of a peer's address, written as Kafka writes a member's
/// (`/10.0.0.7`).
fn client_host(peer: &str) -> String {
    match peer.parse::<std::net::SocketAddr>() {
        Ok(a) => format!("/{}", a.ip()),
        Err(_) => peer.to_string(),
    }
}

struct Conn {
    shared: Arc<Shared>,
    /// Where the client connects from, for DescribeGroups.
    host: String,
    /// The database the connection works on: the default one's until a
    /// SASL login names another.
    t: Arc<Tenant>,
    _session: listen::Attached,
    authed: bool,
    /// Who the connection is and what it may use (`acl`).
    access: Access,
    /// Topics this request created (`true`) or deleted; recorded before
    /// its response is sent.
    acl_effects: Vec<(Kind, String, bool)>,
    /// SaslHandshake v0 was asked: the next frame is a bare SASL token.
    raw_sasl: bool,
    mechanism_ok: bool,
}

async fn connection(mut sock: Sock, shared: Arc<Shared>, host: String) -> io::Result<()> {
    let trust = matches!(shared.config.auth, KafkaAuth::Trust);
    if trust {
        listen::logged_in();
    }
    let mut conn = Conn {
        authed: trust,
        access: if trust { Access::unrestricted("") } else { Access::new("", false) },
        acl_effects: Vec::new(),
        t: shared.default.clone(),
        _session: listen::Attached::default(),
        shared,
        host,
        raw_sasl: false,
        mechanism_ok: false,
    };
    let mut buf: Vec<u8> = Vec::with_capacity(64 * 1024);
    let mut out: Vec<u8> = Vec::with_capacity(64 * 1024);
    let mut receiving = crate::core::receive::Receiving::default();
    let login_by = tokio::time::Instant::now() + listen::login_time();
    loop {
        while buf.len() < 4 {
            // Until it has logged in, a connection has a deadline: one that
            // sends nothing, or a byte at a time, does not hold its slot.
            let n = if conn.authed {
                sock.read_buf(&mut buf).await?
            } else {
                match tokio::time::timeout_at(login_by, sock.read_buf(&mut buf)).await {
                    Ok(r) => r?,
                    Err(_) => return Ok(()),
                }
            };
            if n == 0 {
                return Ok(());
            }
        }
        let size = i32::from_be_bytes(buf[0..4].try_into().unwrap());
        let limit = if conn.authed { MAX_REQUEST } else { UNAUTH_REQUEST };
        if size < 0 || size as usize > limit {
            return Err(io::Error::new(io::ErrorKind::InvalidData, format!("request of {size} bytes")));
        }
        let total = 4 + size as usize;
        while buf.len() < total {
            // A step at a time: the size is the client's claim until its
            // bytes arrive.
            let left = total - buf.len();
            if buf.capacity() - buf.len() < left.min(64 * 1024) {
                receiving
                    .reserve_in(&conn.t.database.name, &mut buf, left.min(8 << 20))
                    .map_err(|e| io::Error::new(io::ErrorKind::OutOfMemory, e))?;
            }
            // Until it has logged in, a connection has a deadline: one that
            // sends nothing, or a byte at a time, does not hold its slot.
            let n = if conn.authed {
                receiving.wait(sock.read_buf(&mut buf)).await?
            } else {
                match tokio::time::timeout_at(login_by, sock.read_buf(&mut buf)).await {
                    Ok(r) => r?,
                    Err(_) => return Ok(()),
                }
            };
            if n == 0 {
                return Ok(());
            }
        }
        out.clear();
        let keep_going = conn.request(&buf[4..total], &mut out).await;
        buf.drain(..total);
        receiving.shrink(&mut buf, 64 * 1024);
        if !out.is_empty() {
            sock.write_all(&out).await?;
        }
        if !keep_going {
            return Ok(());
        }
    }
}

/// The response frame being built: size, correlation id, body.
fn begin(out: &mut Vec<u8>, corr: i32) -> usize {
    let at = out.len();
    out.extend_from_slice(&[0; 4]);
    out.extend_from_slice(&corr.to_be_bytes());
    at
}

fn end(out: &mut [u8], at: usize) {
    let n = (out.len() - at - 4) as i32;
    out[at..at + 4].copy_from_slice(&n.to_be_bytes());
}

fn code_of(e: &BrokerError) -> i16 {
    match e.code {
        Code::NoTopic | Code::NoPartition => E_UNKNOWN_TOPIC,
        Code::OffsetOutOfRange => E_OFFSET_OUT_OF_RANGE,
        Code::BadBatch => E_CORRUPT,
        Code::TooLarge => E_MESSAGE_TOO_LARGE,
        Code::Fenced => E_INVALID_PRODUCER_EPOCH,
        Code::OutOfOrder => E_OUT_OF_ORDER_SEQUENCE,
        Code::TopicExists => E_TOPIC_EXISTS,
        Code::Invalid => E_INVALID_REQUEST,
        Code::Storage => E_KAFKA_STORAGE,
        Code::Permission => E_TOPIC_AUTH,
        _ => E_UNKNOWN,
    }
}

impl Conn {
    /// Handles one request. `false` closes the connection.
    async fn request(&mut self, req: &[u8], out: &mut Vec<u8>) -> bool {
        if self.raw_sasl {
            // SaslHandshake v0: a bare token, answered with a bare frame.
            self.raw_sasl = false;
            let ok = self.sasl_plain(req).await.is_ok();
            if ok {
                out.extend_from_slice(&0i32.to_be_bytes());
            }
            return ok;
        }
        let mut r = In::new(req);
        let parsed = (|| -> codec::R<(i16, i16, i32, String)> {
            let key = r.i16()?;
            let version = r.i16()?;
            let corr = r.i32()?;
            let client = r.nstr()?.unwrap_or("").to_string();
            Ok((key, version, corr, client))
        })();
        let Ok((key, version, corr, client)) = parsed else { return false };
        let supported = VERSIONS.iter().find(|(k, _, _)| *k == key);
        if key == API_VERSIONS {
            // Answered in the v0 layout whatever was asked when the version
            // is not served, so a newer client learns what to ask instead.
            let v = if supported.is_some_and(|(_, lo, hi)| version >= *lo && version <= *hi) { version } else { 0 };
            let err = if v != version { E_UNSUPPORTED_VERSION } else { E_NONE };
            let at = begin(out, corr);
            let mut w = Out(out);
            w.i16(err);
            w.array(VERSIONS.len());
            for (k, lo, hi) in VERSIONS {
                w.i16(*k);
                w.i16(*lo);
                w.i16(*hi);
            }
            if v >= 1 {
                w.i32(0);
            }
            end(out, at);
            return true;
        }
        let Some(&(_, lo, hi)) = supported else {
            log::debug!("kafka: {client} asked for API {key}, which is not served");
            return false;
        };
        if version < lo || version > hi {
            log::debug!("kafka: {client} asked for API {key} v{version}; v{lo}-v{hi} are served");
            return false;
        }
        if !self.authed && !matches!(key, SASL_HANDSHAKE | SASL_AUTHENTICATE) {
            return false;
        }
        if !matches!(key, SASL_HANDSHAKE | SASL_AUTHENTICATE)
            && let Err(e) = self.access.refresh(&self.t.database, &self.shared.main).await
        {
            log::warn!("kafka: closing a connection of {}: {}", self.access.user(), e.message);
            return false;
        }
        let body = r;
        let at = begin(out, corr);
        let result = match key {
            PRODUCE => self.produce(version, body, out).await,
            FETCH => self.fetch(version, body, out).await,
            LIST_OFFSETS => self.list_offsets(version, body, out),
            METADATA => self.metadata(version, body, out),
            OFFSET_COMMIT => self.offset_commit(version, body, out),
            OFFSET_FETCH => self.offset_fetch(version, body, out),
            FIND_COORDINATOR => self.find_coordinator(version, body, out),
            JOIN_GROUP => self.join_group(version, body, out, &client).await,
            HEARTBEAT => self.heartbeat(version, body, out),
            LEAVE_GROUP => self.leave_group(version, body, out),
            SYNC_GROUP => self.sync_group(version, body, out).await,
            DESCRIBE_GROUPS => self.describe_groups(version, body, out),
            LIST_GROUPS => self.list_groups(version, out),
            DELETE_GROUPS => self.delete_groups(body, out),
            OFFSET_DELETE => self.offset_delete(body, out),
            SASL_HANDSHAKE => self.sasl_handshake(version, body, out),
            SASL_AUTHENTICATE => self.sasl_authenticate(version, body, out).await,
            CREATE_TOPICS => self.create_topics(version, body, out),
            DELETE_TOPICS => self.delete_topics(version, body, out),
            INIT_PRODUCER_ID => self.init_producer_id(version, body, out),
            DESCRIBE_CONFIGS => self.describe_configs(version, body, out),
            _ => Err(codec::Malformed("unserved API")),
        };
        // Before the response leaves: a client told its topic was made may
        // use it at once.
        for (kind, name, created) in std::mem::take(&mut self.acl_effects) {
            if created {
                acl::created(&self.t.database, &self.shared.main, kind, &name, self.access.user()).await;
            } else {
                acl::removed(&self.t.database, &self.shared.main, kind, &name).await;
            }
        }
        match result {
            Ok(Reply::Send) => {
                end(out, at);
                true
            }
            // A produce with acks=0 has no response at all.
            Ok(Reply::Silent) => {
                out.truncate(at);
                true
            }
            Ok(Reply::Close) => {
                end(out, at);
                false
            }
            Err(e) => {
                log::debug!("kafka: malformed request {key} v{version} from {client}: {}", e.0);
                false
            }
        }
    }

    // -----------------------------------------------------------------------
    // Topics
    // -----------------------------------------------------------------------

    /// The topic, created when the server auto-creates topics and the role
    /// may create (its creator then owns it).
    fn topic_or_create(&mut self, name: &str) -> Result<Arc<super::Topic>, BrokerError> {
        match self.t.broker.topic(name) {
            Some(t) => Ok(t),
            None if self.shared.config.auto_create && self.may_create() => {
                let (t, created) = self.t.broker.create_topic_reporting(
                    name,
                    TopicConfig { partitions: self.shared.config.default_partitions.max(1), ..TopicConfig::default() },
                    true,
                )?;
                if created {
                    self.acl_effects.push((Kind::Topic, name.to_string(), true));
                }
                Ok(t)
            }
            None => Err(BrokerError::no_topic(name)),
        }
    }

    /// Whether this role may create topics (`--broker-ddl`).
    fn may_create(&self) -> bool {
        ddl_policy() == DdlPolicy::Any || self.access.is_superuser()
    }

    /// `need` on topic `name`; one this request created is its creator's
    /// already, before its owner row is written.
    fn check_topic(&mut self, name: &str, need: Need) -> Result<(), BrokerError> {
        if self.acl_effects.iter().any(|(k, n, c)| *c && *k == Kind::Topic && n == name) {
            return Ok(());
        }
        self.access.topic(name, need)
    }

    /// Whether the role may see topic `name` (Kafka's DESCRIBE): any
    /// privilege on it.
    fn sees_topic(&mut self, name: &str) -> bool {
        self.acl_effects.iter().any(|(k, n, c)| *c && *k == Kind::Topic && n == name) || self.access.sees(Kind::Topic, name)
    }

    fn metadata(&mut self, v: i16, mut r: In<'_>, out: &mut Vec<u8>) -> codec::R<Reply> {
        let names: Option<Vec<String>> = match r.narray()? {
            None => None,
            Some(n) => {
                let mut v = Vec::with_capacity(n.min(1024));
                for _ in 0..n {
                    v.push(r.str()?.to_string());
                }
                Some(v)
            }
        };
        let allow_create = if v >= 4 { r.bool()? } else { true };
        // v0 asked for every topic with an empty list. A name asked twice is
        // answered once: the answer has a block per partition per name, so a
        // list of one name repeated would be answered a thousandfold.
        let names = names.filter(|n| !n.is_empty()).map(|mut n| {
            let mut seen = std::collections::HashSet::new();
            n.retain(|name| seen.insert(name.clone()));
            n
        });
        // As Kafka answers a role without DESCRIBE: every topic leaves out
        // those it may not see, and one asked by name is refused.
        let topics: Vec<(String, Result<Arc<super::Topic>, BrokerError>)> = match names {
            None => {
                let mut all = self.t.broker.topics();
                all.retain(|t| self.access.sees(Kind::Topic, &t.name));
                all.into_iter().map(|t| (t.name.clone(), Ok(t))).collect()
            }
            Some(list) => {
                let mut out = Vec::with_capacity(list.len());
                for n in list {
                    let t = if allow_create { self.topic_or_create(&n) } else { self.t.broker.require_topic(&n) };
                    let t = match t {
                        Ok(_) if !self.sees_topic(&n) => {
                            Err(BrokerError::new(Code::Permission, format!("permission denied for topic {n}")))
                        }
                        t => t,
                    };
                    out.push((n, t));
                }
                out
            }
        };
        let mut w = Out(out);
        if v >= 3 {
            w.i32(0);
        }
        w.array(1);
        w.i32(NODE);
        w.str(&self.shared.config.advertised_host);
        w.i32(self.shared.port as i32);
        if v >= 1 {
            w.nstr(None);
        }
        if v >= 2 {
            w.nstr(Some(CLUSTER_ID));
        }
        if v >= 1 {
            w.i32(NODE);
        }
        w.array(topics.len());
        for (name, t) in &topics {
            match t {
                Ok(t) => {
                    w.i16(E_NONE);
                    w.str(name);
                    if v >= 1 {
                        w.bool(false);
                    }
                    w.array(t.partitions.len());
                    for p in &t.partitions {
                        w.i16(E_NONE);
                        w.i32(p.index as i32);
                        w.i32(NODE);
                        if v >= 7 {
                            w.i32(0);
                        }
                        w.array(1);
                        w.i32(NODE);
                        w.array(1);
                        w.i32(NODE);
                        if v >= 5 {
                            w.array(0);
                        }
                    }
                }
                Err(e) => {
                    w.i16(match e.code {
                        Code::Invalid => E_INVALID_TOPIC,
                        Code::Permission => E_TOPIC_AUTH,
                        _ => E_UNKNOWN_TOPIC,
                    });
                    w.str(name);
                    if v >= 1 {
                        w.bool(false);
                    }
                    w.array(0);
                }
            }
            if v >= 8 {
                w.i32(i32::MIN);
            }
        }
        if v >= 8 {
            w.i32(i32::MIN);
        }
        Ok(Reply::Send)
    }

    fn create_topics(&mut self, v: i16, mut r: In<'_>, out: &mut Vec<u8>) -> codec::R<Reply> {
        let n = r.array()?;
        let mut asked = Vec::with_capacity(n.min(1024));
        for _ in 0..n {
            let name = r.str()?.to_string();
            let partitions = r.i32()?;
            let _replication = r.i16()?;
            let assignments = r.array()?;
            let mut explicit = 0;
            for _ in 0..assignments {
                let _p = r.i32()?;
                let brokers = r.array()?;
                for _ in 0..brokers {
                    r.i32()?;
                }
                explicit += 1;
            }
            let mut config = TopicConfig::default();
            let mut refused = None;
            let configs = r.array()?;
            for _ in 0..configs {
                let k = r.str()?.to_string();
                let val = r.nstr()?.map(str::to_string);
                if let Err(e) = apply_config(&mut config, &k, val.as_deref()) {
                    refused.get_or_insert(e);
                }
            }
            config.partitions = if partitions > 0 {
                partitions as u32
            } else if explicit > 0 {
                explicit
            } else {
                self.shared.config.default_partitions.max(1)
            };
            asked.push((name, config, refused));
        }
        let _timeout = r.i32()?;
        let validate_only = r.bool()?;
        let mut w = Out(out);
        if v >= 2 {
            w.i32(0);
        }
        w.array(asked.len());
        for (name, config, refused) in asked {
            let (code, message) = if !self.may_create() {
                (E_TOPIC_AUTH, Some("creating topics needs a superuser here".to_string()))
            } else if config.partitions == 0 || config.partitions > super::engine::MAX_PARTITIONS {
                (E_INVALID_PARTITIONS, Some(format!("partitions must be 1 to {}", super::engine::MAX_PARTITIONS)))
            } else if self.t.broker.topic(&name).is_some() {
                (E_TOPIC_EXISTS, Some(format!("topic \"{name}\" already exists")))
            } else if let Some(why) = refused {
                (E_INVALID_CONFIG, Some(why))
            } else if validate_only {
                (E_NONE, None)
            } else {
                match self.t.broker.create_topic_reporting(&name, config, false) {
                    Ok((_, created)) => {
                        if created {
                            self.acl_effects.push((Kind::Topic, name.clone(), true));
                        }
                        (E_NONE, None)
                    }
                    Err(e) if e.code == Code::Invalid => (E_INVALID_TOPIC, Some(e.message)),
                    Err(e) => (code_of(&e), Some(e.message)),
                }
            };
            w.str(&name);
            w.i16(code);
            if v >= 1 {
                w.nstr(message.as_deref());
            }
        }
        Ok(Reply::Send)
    }

    fn delete_topics(&mut self, v: i16, mut r: In<'_>, out: &mut Vec<u8>) -> codec::R<Reply> {
        let n = r.array()?;
        let mut names = Vec::with_capacity(n.min(1024));
        for _ in 0..n {
            names.push(r.str()?.to_string());
        }
        let _timeout = r.i32()?;
        let mut w = Out(out);
        if v >= 1 {
            w.i32(0);
        }
        w.array(names.len());
        for name in names {
            let allowed = self.t.broker.topic(&name).is_none() || self.access.topic(&name, Need::Own).is_ok();
            let code = if !allowed || !self.may_create() {
                E_TOPIC_AUTH
            } else {
                match self.t.broker.delete_topic(&name, false) {
                    Ok(_) => {
                        self.acl_effects.push((Kind::Topic, name.clone(), false));
                        E_NONE
                    }
                    Err(e) => code_of(&e),
                }
            };
            w.str(&name);
            w.i16(code);
        }
        Ok(Reply::Send)
    }

    fn describe_configs(&mut self, v: i16, mut r: In<'_>, out: &mut Vec<u8>) -> codec::R<Reply> {
        let n = r.array()?;
        let mut resources = Vec::with_capacity(n.min(1024));
        for _ in 0..n {
            let kind = r.i8()?;
            let name = r.str()?.to_string();
            if let Some(k) = r.narray()? {
                for _ in 0..k {
                    r.str()?;
                }
            }
            resources.push((kind, name));
        }
        let mut w = Out(out);
        w.i32(0);
        w.array(resources.len());
        for (kind, name) in resources {
            // Resource type 2 is a topic; brokers (4) get an empty list.
            // Only of a topic the role may see, as Metadata answers.
            let topic = if kind == 2 && self.sees_topic(&name) { self.t.broker.topic(&name) } else { None };
            let configs: Vec<(&str, String)> = match &topic {
                Some(t) => {
                    let c = t.config();
                    vec![
                        ("cleanup.policy", "delete".into()),
                        ("retention.ms", c.retention_ms.to_string()),
                        ("retention.bytes", c.retention_bytes.to_string()),
                        ("segment.bytes", c.segment_bytes.to_string()),
                        ("max.message.bytes", c.max_batch_bytes.to_string()),
                    ]
                }
                None => Vec::new(),
            };
            let (code, msg) = if kind == 2 && topic.is_none() {
                (E_UNKNOWN_TOPIC, Some("unknown topic"))
            } else {
                (E_NONE, None)
            };
            w.i16(code);
            w.nstr(msg);
            w.i8(kind);
            w.str(&name);
            w.array(configs.len());
            for (k, val) in configs {
                w.str(k);
                w.nstr(Some(&val));
                // Read only: AlterConfigs is not served.
                w.bool(true);
                if v == 0 {
                    w.bool(false);
                } else {
                    w.i8(1); // DYNAMIC_TOPIC_CONFIG
                }
                w.bool(false);
                if v >= 1 {
                    w.array(0);
                }
            }
        }
        Ok(Reply::Send)
    }

    // -----------------------------------------------------------------------
    // Producing
    // -----------------------------------------------------------------------

    fn init_producer_id(&mut self, _v: i16, mut r: In<'_>, out: &mut Vec<u8>) -> codec::R<Reply> {
        let transactional = r.nstr()?;
        let _timeout = r.i32()?;
        let mut w = Out(out);
        w.i32(0);
        if transactional.is_some() {
            w.i16(E_TRANSACTIONAL_ID_AUTH);
            w.i64(-1);
            w.i16(-1);
        } else {
            w.i16(E_NONE);
            w.i64(self.shared.next_producer.fetch_add(1, Ordering::Relaxed));
            w.i16(0);
        }
        Ok(Reply::Send)
    }

    async fn produce(&mut self, v: i16, mut r: In<'_>, out: &mut Vec<u8>) -> codec::R<Reply> {
        let _transactional = r.nstr()?;
        let acks = r.i16()?;
        let timeout = r.i32()?;
        struct PartOut {
            index: i32,
            code: i16,
            base: i64,
            start: i64,
            message: Option<String>,
        }
        let mut results: Vec<(String, Vec<PartOut>)> = Vec::new();
        let mut waits: Vec<(Arc<super::partition::Partition>, u64)> = Vec::new();
        let topics = r.array()?;
        for _ in 0..topics {
            let name = r.str()?.to_string();
            let parts = r.array()?;
            let topic = self.topic_or_create(&name).and_then(|t| self.check_topic(&name, Need::Produce).map(|()| t));
            let topic = topic.and_then(|t| self.t.broker.takes_messages().map(|()| t));
            let mut outs = Vec::with_capacity(parts.min(1024));
            for _ in 0..parts {
                let index = r.i32()?;
                let records = r.nbytes()?.unwrap_or(&[]);
                let mut po = PartOut { index, code: E_NONE, base: -1, start: -1, message: None };
                let t = match &topic {
                    Ok(t) => t,
                    Err(e) => {
                        po.code = code_of(e);
                        outs.push(po);
                        continue;
                    }
                };
                let Ok(part) = u32::try_from(index).map_err(|_| ()).and_then(|i| t.partition(i).cloned().map_err(|_| ())) else {
                    po.code = E_UNKNOWN_TOPIC;
                    outs.push(po);
                    continue;
                };
                let max = t.config().max_batch_bytes as usize;
                match codec::decode_record_set(records, max) {
                    Err(b) => {
                        po.code = b.code;
                        po.message = Some(b.message);
                    }
                    Ok(batches) => {
                        for (mut native, info) in batches {
                            if info.transactional || info.control {
                                po.code = E_INVALID_RECORD;
                                po.message = Some("transactions are not supported by this server".into());
                                break;
                            }
                            match self.t.broker.produce(t, part.index, &mut native, false) {
                                Ok((p, a)) => {
                                    if po.base < 0 {
                                        po.base = a.base_offset as i64;
                                    }
                                    if !a.duplicate && p.durability == Durability::Sync {
                                        waits.push((p, a.next_offset));
                                    }
                                }
                                Err(e) => {
                                    po.code = code_of(&e);
                                    po.message = Some(e.message);
                                    break;
                                }
                            }
                        }
                    }
                }
                po.start = part.log_start() as i64;
                outs.push(po);
            }
            results.push((name, outs));
        }
        if acks == 0 {
            return Ok(Reply::Silent);
        }
        if acks == -1 && !waits.is_empty() {
            // acks=all: as durable as each topic promises.
            let deadline = Duration::from_millis(timeout.clamp(1, 600_000) as u64);
            let waited = tokio::time::timeout(deadline, async {
                for (p, upto) in &waits {
                    let mut rx = p.subscribe_durable();
                    let _ = rx.wait_for(|d| *d >= *upto || p.is_poisoned()).await;
                }
            })
            .await;
            if waited.is_err() || waits.iter().any(|(p, u)| p.durable_offset() < *u) {
                for (_, outs) in results.iter_mut() {
                    for po in outs.iter_mut().filter(|po| po.code == E_NONE) {
                        po.code = 7; // REQUEST_TIMED_OUT
                    }
                }
            }
        }
        let mut w = Out(out);
        w.array(results.len());
        for (name, outs) in &results {
            w.str(name);
            w.array(outs.len());
            for po in outs {
                w.i32(po.index);
                w.i16(po.code);
                w.i64(po.base);
                w.i64(-1); // log_append_time
                if v >= 5 {
                    w.i64(po.start);
                }
                if v >= 8 {
                    w.array(0);
                    w.nstr(po.message.as_deref());
                }
            }
        }
        w.i32(0);
        Ok(Reply::Send)
    }

    // -----------------------------------------------------------------------
    // Fetching
    // -----------------------------------------------------------------------

    async fn fetch(&mut self, v: i16, mut r: In<'_>, out: &mut Vec<u8>) -> codec::R<Reply> {
        let _replica = r.i32()?;
        let max_wait = r.i32()?;
        let min_bytes = r.i32()?;
        let max_bytes = r.i32()?;
        let _isolation = r.i8()?;
        if v >= 7 {
            let _session = r.i32()?;
            let _epoch = r.i32()?;
        }
        struct Want {
            topic: String,
            parts: Vec<(i32, i64, i32)>,
        }
        let n = r.array()?;
        let mut wants = Vec::with_capacity(n.min(1024));
        for _ in 0..n {
            let topic = r.str()?.to_string();
            let pn = r.array()?;
            let mut parts = Vec::with_capacity(pn.min(1024));
            for _ in 0..pn {
                let p = r.i32()?;
                if v >= 9 {
                    let _leader_epoch = r.i32()?;
                }
                let offset = r.i64()?;
                if v >= 5 {
                    let _log_start = r.i64()?;
                }
                let max = r.i32()?;
                parts.push((p, offset, max));
            }
            wants.push(Want { topic, parts });
        }
        // forgotten_topics_data (v7+) and rack_id (v11) are not needed.

        // A topic the role may not read answers TOPIC_AUTHORIZATION_FAILED
        // and is neither waited on nor read.
        let allowed: Vec<bool> = wants.iter().map(|w| self.access.topic(&w.topic, Need::Consume).is_ok()).collect();
        let resolve = |i: usize, w: &Want| if allowed[i] { self.t.broker.topic(&w.topic) } else { None };
        let has_data = || {
            wants.iter().enumerate().any(|(i, w)| {
                resolve(i, w).is_some_and(|t| {
                    w.parts.iter().any(|(p, off, _)| t.partition(*p as u32).is_ok_and(|x| x.next_offset() as i64 > *off))
                })
            })
        };
        if !has_data() && max_wait > 0 && min_bytes > 0 {
            let mut rxs = Vec::new();
            for (i, w) in wants.iter().enumerate() {
                if let Some(t) = resolve(i, w) {
                    for (p, _, _) in &w.parts {
                        if let Ok(part) = t.partition(*p as u32) {
                            rxs.push(part.subscribe_appends());
                        }
                    }
                }
            }
            if !rxs.is_empty() {
                let changed = futures::future::select_all(rxs.iter_mut().map(|r| Box::pin(r.changed())));
                let _ = tokio::time::timeout(Duration::from_millis(max_wait.clamp(0, 60_000) as u64), changed).await;
            }
        }

        let mut w = Out(out);
        w.i32(0); // throttle
        if v >= 7 {
            w.i16(E_NONE);
            w.i32(0); // session id: no fetch sessions, every fetch is full
        }
        w.array(wants.len());
        let mut budget = (max_bytes.max(1) as usize).min(64 << 20);
        for (i, want) in wants.iter().enumerate() {
            let topic = resolve(i, want);
            let w = &mut Out(&mut *w.0);
            w.str(&want.topic);
            w.array(want.parts.len());
            for &(p, offset, pmax) in &want.parts {
                w.i32(p);
                let part = topic.as_ref().and_then(|t| t.partition(p as u32).ok().cloned());
                let Some(part) = part else {
                    w.i16(if allowed[i] { E_UNKNOWN_TOPIC } else { E_TOPIC_AUTH });
                    w.i64(-1);
                    w.i64(-1);
                    if v >= 5 {
                        w.i64(-1);
                    }
                    w.i32(-1); // aborted transactions: null
                    if v >= 11 {
                        w.i32(-1);
                    }
                    w.i32(-1); // records: null
                    continue;
                };
                let next = part.next_offset() as i64;
                let start = part.log_start() as i64;
                let in_range = offset >= start && offset <= next;
                w.i16(if in_range { E_NONE } else { E_OFFSET_OUT_OF_RANGE });
                w.i64(next);
                w.i64(next); // last stable offset: no transactions
                if v >= 5 {
                    w.i64(start);
                }
                w.i32(-1); // aborted transactions: null
                if v >= 11 {
                    w.i32(-1); // preferred read replica
                }
                let len_at = w.0.len();
                w.i32(0);
                if in_range && offset < next && budget > 0 {
                    let want_bytes = (pmax.max(1) as usize).min(budget);
                    if let Ok(stored) = part.read(offset as u64, want_bytes) {
                        let n = codec::encode_fetch(&stored.bytes, w.0, want_bytes);
                        budget = budget.saturating_sub(n);
                        let n = (w.0.len() - len_at - 4) as i32;
                        w.0[len_at..len_at + 4].copy_from_slice(&n.to_be_bytes());
                    }
                }
            }
        }
        Ok(Reply::Send)
    }

    fn list_offsets(&mut self, v: i16, mut r: In<'_>, out: &mut Vec<u8>) -> codec::R<Reply> {
        let _replica = r.i32()?;
        if v >= 2 {
            let _isolation = r.i8()?;
        }
        let n = r.array()?;
        let mut asked = Vec::with_capacity(n.min(1024));
        for _ in 0..n {
            let name = r.str()?.to_string();
            let pn = r.array()?;
            let mut parts = Vec::with_capacity(pn.min(1024));
            for _ in 0..pn {
                let p = r.i32()?;
                if v >= 4 {
                    let _epoch = r.i32()?;
                }
                parts.push((p, r.i64()?));
            }
            asked.push((name, parts));
        }
        let mut w = Out(out);
        if v >= 2 {
            w.i32(0);
        }
        w.array(asked.len());
        for (name, parts) in asked {
            let allowed = self.access.topic(&name, Need::Consume).is_ok();
            let topic = self.t.broker.topic(&name).filter(|_| allowed);
            w.str(&name);
            w.array(parts.len());
            for (p, at) in parts {
                w.i32(p);
                let part = topic.as_ref().and_then(|t| t.partition(p as u32).ok());
                let found = part.map(|part| match at {
                    -1 => Ok((part.next_offset() as i64, -1)),
                    -2 => Ok((part.log_start() as i64, -1)),
                    // The record's own time comes with its offset, and -1
                    // for both says that no record is that late.
                    t => part
                        .offset_for_time(t.saturating_mul(1000))
                        .map(|found| found.map_or((-1, -1), |(offset, time_us)| (offset as i64, time_us.div_euclid(1000)))),
                });
                match found {
                    Some(Ok((offset, time_ms))) => {
                        w.i16(E_NONE);
                        w.i64(time_ms);
                        w.i64(offset);
                    }
                    Some(Err(e)) => {
                        w.i16(code_of(&e));
                        w.i64(-1);
                        w.i64(-1);
                    }
                    None => {
                        w.i16(if allowed { E_UNKNOWN_TOPIC } else { E_TOPIC_AUTH });
                        w.i64(-1);
                        w.i64(-1);
                    }
                }
                if v >= 4 {
                    w.i32(0);
                }
            }
        }
        Ok(Reply::Send)
    }

    // -----------------------------------------------------------------------
    // Groups
    // -----------------------------------------------------------------------

    fn find_coordinator(&mut self, v: i16, mut r: In<'_>, out: &mut Vec<u8>) -> codec::R<Reply> {
        let _key = r.str()?;
        if v >= 1 {
            let _key_type = r.i8()?;
        }
        let mut w = Out(out);
        if v >= 1 {
            w.i32(0);
        }
        w.i16(E_NONE);
        if v >= 1 {
            w.nstr(None);
        }
        w.i32(NODE);
        w.str(&self.shared.config.advertised_host);
        w.i32(self.shared.port as i32);
        Ok(Reply::Send)
    }

    async fn join_group(&mut self, v: i16, mut r: In<'_>, out: &mut Vec<u8>, client: &str) -> codec::R<Reply> {
        let group = r.str()?.to_string();
        let session = r.i32()?;
        let rebalance = if v >= 1 { r.i32()? } else { session };
        let member = r.str()?.to_string();
        if v >= 5 {
            let _instance = r.nstr()?;
        }
        let protocol_type = r.str()?.to_string();
        let n = r.array()?;
        let mut protocols = Vec::with_capacity(n.min(1024));
        for _ in 0..n {
            let name = r.str()?.to_string();
            let meta = r.nbytes()?.unwrap_or(&[]).to_vec();
            protocols.push((name, meta));
        }
        let g = self.t.groups.get(&group);
        let joined = g
            .join(
                &member,
                group::Client { id: client, host: &self.host, user: self.access.user() },
                Duration::from_millis(session.max(0) as u64),
                Duration::from_millis(rebalance.max(0) as u64),
                &protocol_type,
                protocols,
                v >= 4,
            )
            .await;
        let mut w = Out(out);
        if v >= 2 {
            w.i32(0);
        }
        w.i16(joined.error);
        w.i32(joined.generation);
        w.str(&joined.protocol);
        w.str(&joined.leader);
        w.str(&joined.member_id);
        w.array(joined.members.len());
        for (id, meta) in &joined.members {
            w.str(id);
            if v >= 5 {
                w.nstr(None);
            }
            w.bytes(meta);
        }
        Ok(Reply::Send)
    }

    async fn sync_group(&mut self, v: i16, mut r: In<'_>, out: &mut Vec<u8>) -> codec::R<Reply> {
        let group = r.str()?.to_string();
        let generation = r.i32()?;
        let member = r.str()?.to_string();
        if v >= 3 {
            let _instance = r.nstr()?;
        }
        let n = r.array()?;
        let mut assignments = Vec::with_capacity(n.min(1024));
        for _ in 0..n {
            let id = r.str()?.to_string();
            let a = r.nbytes()?.unwrap_or(&[]).to_vec();
            assignments.push((id, a));
        }
        let (code, assignment) = match self.t.groups.existing(&group) {
            Some(g) => g.sync(&member, generation, assignments).await,
            None => (group::UNKNOWN_MEMBER_ID, Vec::new()),
        };
        let mut w = Out(out);
        if v >= 1 {
            w.i32(0);
        }
        w.i16(code);
        w.bytes(&assignment);
        Ok(Reply::Send)
    }

    fn heartbeat(&mut self, v: i16, mut r: In<'_>, out: &mut Vec<u8>) -> codec::R<Reply> {
        let group = r.str()?.to_string();
        let generation = r.i32()?;
        let member = r.str()?.to_string();
        if v >= 3 {
            let _instance = r.nstr()?;
        }
        let code = match self.t.groups.existing(&group) {
            Some(g) => g.heartbeat(&member, generation),
            None => group::UNKNOWN_MEMBER_ID,
        };
        let mut w = Out(out);
        if v >= 1 {
            w.i32(0);
        }
        w.i16(code);
        Ok(Reply::Send)
    }

    fn leave_group(&mut self, v: i16, mut r: In<'_>, out: &mut Vec<u8>) -> codec::R<Reply> {
        let group = r.str()?.to_string();
        let mut members = Vec::new();
        if v >= 3 {
            let n = r.array()?;
            for _ in 0..n {
                let id = r.str()?.to_string();
                let _instance = r.nstr()?;
                members.push(id);
            }
        } else {
            members.push(r.str()?.to_string());
        }
        let g = self.t.groups.existing(&group);
        let codes: Vec<i16> = members
            .iter()
            .map(|m| g.as_ref().map_or(group::UNKNOWN_MEMBER_ID, |g| g.leave(m)))
            .collect();
        let mut w = Out(out);
        if v >= 1 {
            w.i32(0);
        }
        if v >= 3 {
            w.i16(E_NONE);
            w.array(members.len());
            for (m, c) in members.iter().zip(&codes) {
                w.str(m);
                w.nstr(None);
                w.i16(*c);
            }
        } else {
            w.i16(codes.first().copied().unwrap_or(E_NONE));
        }
        Ok(Reply::Send)
    }

    /// The ordered subscription that holds `group`'s offsets on `topic`.
    fn offsets_sub(&self, topic: &Arc<super::Topic>, group: &str, create_at: Option<u64>) -> Option<Arc<super::sub::Subscription>> {
        if let Some(s) = topic.subscription(group) {
            return Some(s);
        }
        let at = create_at?;
        let config = SubConfig {
            mode: SubMode::Ordered,
            start: rasterizeddb_mq::wire::Start::Offset(at),
            ..SubConfig::default()
        };
        self.t.broker.subscription(topic, group, config).ok()
    }

    fn offset_commit(&mut self, v: i16, mut r: In<'_>, out: &mut Vec<u8>) -> codec::R<Reply> {
        let group = r.str()?.to_string();
        let generation = r.i32()?;
        let member = r.str()?.to_string();
        if (2..=4).contains(&v) {
            let _retention = r.i64()?;
        }
        if v >= 7 {
            let _instance = r.nstr()?;
        }
        // A commit from a group member is checked against its generation; a
        // commit without one (generation -1) is a standalone consumer's.
        let gate = if generation >= 0 {
            self.t.groups.existing(&group).map_or(group::UNKNOWN_MEMBER_ID, |g| g.check_member(&member, generation))
        } else {
            E_NONE
        };
        let n = r.array()?;
        let mut results = Vec::with_capacity(n.min(1024));
        for _ in 0..n {
            let name = r.str()?.to_string();
            let pn = r.array()?;
            let allowed = self.access.topic(&name, Need::Consume).is_ok();
            let topic = self.t.broker.topic(&name);
            let mut parts = Vec::with_capacity(pn.min(1024));
            for _ in 0..pn {
                let p = r.i32()?;
                let offset = r.i64()?;
                if v >= 6 {
                    let _epoch = r.i32()?;
                }
                let _meta = r.nstr()?;
                let code = if gate != E_NONE {
                    gate
                } else if !allowed {
                    E_TOPIC_AUTH
                } else {
                    match &topic {
                        None => E_UNKNOWN_TOPIC,
                        Some(t) if u32::try_from(p).map_or(true, |p| t.partition(p).is_err()) => E_UNKNOWN_TOPIC,
                        Some(t) => match self.offsets_sub(t, &group, Some(offset.max(0) as u64)) {
                            Some(s) => match s.commit(p as u32, offset.max(0) as u64) {
                                Ok(()) => E_NONE,
                                Err(e) => code_of(&e),
                            },
                            None => E_UNKNOWN,
                        },
                    }
                };
                parts.push((p, code));
            }
            results.push((name, parts));
        }
        let mut w = Out(out);
        if v >= 3 {
            w.i32(0);
        }
        w.array(results.len());
        for (name, parts) in results {
            w.str(&name);
            w.array(parts.len());
            for (p, code) in parts {
                w.i32(p);
                w.i16(code);
            }
        }
        Ok(Reply::Send)
    }

    fn offset_fetch(&mut self, v: i16, mut r: In<'_>, out: &mut Vec<u8>) -> codec::R<Reply> {
        let group = r.str()?.to_string();
        let asked: Option<Vec<(String, Vec<i32>)>> = match r.narray()? {
            None => None,
            Some(n) => {
                let mut v = Vec::with_capacity(n.min(1024));
                for _ in 0..n {
                    let name = r.str()?.to_string();
                    let pn = r.array()?;
                    let mut parts = Vec::with_capacity(pn.min(1024));
                    for _ in 0..pn {
                        parts.push(r.i32()?);
                    }
                    v.push((name, parts));
                }
                Some(v)
            }
        };
        // A null list (v2+) asks for every topic the group has offsets on.
        let asked = asked.unwrap_or_else(|| {
            self.t
                .broker
                .topics()
                .into_iter()
                .filter(|t| t.subscription(&group).is_some_and(|s| s.config.mode == SubMode::Ordered))
                .map(|t| (t.name.clone(), (0..t.partition_count() as i32).collect()))
                .collect::<Vec<_>>()
        });
        let asked: Vec<(String, Vec<i32>, bool)> =
            asked.into_iter().map(|(n, p)| { let ok = self.access.topic(&n, Need::Consume).is_ok(); (n, p, ok) }).collect();
        let mut w = Out(out);
        if v >= 3 {
            w.i32(0);
        }
        w.array(asked.len());
        for (name, parts, allowed) in asked {
            let topic = self.t.broker.topic(&name).filter(|_| allowed);
            let sub = topic.as_ref().and_then(|t| self.offsets_sub(t, &group, None));
            w.str(&name);
            w.array(parts.len());
            for p in parts {
                w.i32(p);
                let committed = sub.as_ref().and_then(|s| s.committed(p as u32));
                w.i64(committed.map_or(-1, |c| c as i64));
                if v >= 5 {
                    w.i32(-1);
                }
                w.nstr(Some(""));
                w.i16(if allowed { E_NONE } else { E_TOPIC_AUTH });
            }
        }
        if v >= 2 {
            w.i16(E_NONE);
        }
        Ok(Reply::Send)
    }

    // -----------------------------------------------------------------------
    // Listing and deleting groups
    // -----------------------------------------------------------------------

    /// The topics `group` has offsets on.
    fn topics_of_group(&self, group: &str) -> Vec<Arc<super::Topic>> {
        self.t
            .broker
            .topics()
            .into_iter()
            .filter(|t| t.subscription(group).is_some_and(|s| s.config.mode == SubMode::Ordered))
            .collect()
    }

    /// The group, when it exists and this role may see it: one it is a member
    /// of, or one with offsets on a topic it may consume. A group it may not
    /// see reads as one that does not exist.
    fn seen_group(&mut self, group: &str) -> Option<group::Description> {
        let live = self.t.groups.existing(group).map(|g| g.describe());
        let topics = self.topics_of_group(group);
        if topics.is_empty() && live.as_ref().is_none_or(|d| d.members.is_empty()) {
            return None;
        }
        let member = live.as_ref().is_some_and(|d| d.members.iter().any(|m| m.user == self.access.user()));
        let seen = self.access.is_superuser()
            || member
            || topics.iter().any(|t| self.access.topic(&t.name, Need::Consume).is_ok());
        seen.then(|| live.unwrap_or(group::Description { state: "Empty", ..Default::default() }))
    }

    fn list_groups(&mut self, v: i16, out: &mut Vec<u8>) -> codec::R<Reply> {
        let mut names: std::collections::BTreeSet<String> =
            self.t.groups.active().into_iter().map(|g| g.id.clone()).collect();
        for t in self.t.broker.topics() {
            names.extend(t.subscriptions().iter().filter(|s| s.config.mode == SubMode::Ordered).map(|s| s.name.clone()));
        }
        let groups: Vec<(String, String)> =
            names.into_iter().filter_map(|n| self.seen_group(&n).map(|d| (n, d.protocol_type))).collect();
        let mut w = Out(out);
        if v >= 1 {
            w.i32(0);
        }
        w.i16(E_NONE);
        w.array(groups.len());
        for (name, protocol_type) in groups {
            w.str(&name);
            w.str(&protocol_type);
        }
        Ok(Reply::Send)
    }

    fn describe_groups(&mut self, v: i16, mut r: In<'_>, out: &mut Vec<u8>) -> codec::R<Reply> {
        let n = r.array()?;
        let mut asked = Vec::with_capacity(n.min(1024));
        for _ in 0..n {
            asked.push(r.str()?.to_string());
        }
        let mut w = Out(out);
        if v >= 1 {
            w.i32(0);
        }
        w.array(asked.len());
        for name in asked {
            // Kafka's answer for a group that is not there.
            let d = self
                .seen_group(&name)
                .unwrap_or(group::Description { state: "Dead", ..Default::default() });
            w.i16(E_NONE);
            w.str(&name);
            w.str(d.state);
            w.str(&d.protocol_type);
            w.str(&d.protocol);
            w.array(d.members.len());
            for m in &d.members {
                w.str(&m.id);
                if v >= 4 {
                    w.nstr(None);
                }
                w.str(&m.client_id);
                w.str(&m.host);
                w.bytes(&m.metadata);
                w.bytes(&m.assignment);
            }
            if v >= 3 {
                // Authorized operations: not told.
                w.i32(i32::MIN);
            }
        }
        Ok(Reply::Send)
    }

    /// Deletes groups without members: their offsets on every topic.
    fn delete_groups(&mut self, mut r: In<'_>, out: &mut Vec<u8>) -> codec::R<Reply> {
        let n = r.array()?;
        let mut asked = Vec::with_capacity(n.min(1024));
        for _ in 0..n {
            asked.push(r.str()?.to_string());
        }
        let mut w = Out(out);
        w.i32(0);
        w.array(asked.len());
        for name in asked {
            let code = self.delete_group(&name);
            w.str(&name);
            w.i16(code);
        }
        Ok(Reply::Send)
    }

    fn delete_group(&mut self, name: &str) -> i16 {
        let Some(found) = self.seen_group(name) else { return E_GROUP_ID_NOT_FOUND };
        let topics = self.topics_of_group(name);
        // What committing an offset needs, on every topic it has offsets on.
        if topics.iter().any(|t| self.access.topic(&t.name, Need::Consume).is_err()) {
            return E_GROUP_AUTH;
        }
        // The native protocol's members of the same subscription count too.
        if !found.members.is_empty() || topics.iter().any(|t| t.subscription(name).is_some_and(|s| s.member_count() > 0)) {
            return E_NON_EMPTY_GROUP;
        }
        if !self.t.groups.forget(name) {
            return E_NON_EMPTY_GROUP;
        }
        for t in topics {
            if let Err(e) = self.t.broker.delete_subscription(&t, name, true) {
                return code_of(&e);
            }
        }
        E_NONE
    }

    /// Forgets a group's offsets on whole topics. A topic's offsets are kept
    /// together here, so a request that names only some of its partitions is
    /// refused for that topic.
    fn offset_delete(&mut self, mut r: In<'_>, out: &mut Vec<u8>) -> codec::R<Reply> {
        let name = r.str()?.to_string();
        let n = r.array()?;
        let mut asked: Vec<(String, Vec<i32>)> = Vec::with_capacity(n.min(1024));
        for _ in 0..n {
            let topic = r.str()?.to_string();
            let pn = r.array()?;
            let mut parts = Vec::with_capacity(pn.min(1024));
            for _ in 0..pn {
                parts.push(r.i32()?);
            }
            asked.push((topic, parts));
        }
        let gate = match self.seen_group(&name) {
            None => E_GROUP_ID_NOT_FOUND,
            // Kafka asks whether a member reads the topic; the members'
            // subscriptions are not read here, so any member is enough.
            Some(d) if !d.members.is_empty() => E_NON_EMPTY_GROUP,
            Some(_) => E_NONE,
        };
        let mut w = Out(out);
        w.i16(gate);
        w.i32(0);
        if gate != E_NONE {
            w.array(0);
            return Ok(Reply::Send);
        }
        w.array(asked.len());
        for (topic_name, parts) in asked {
            let code = if self.access.topic(&topic_name, Need::Consume).is_err() {
                E_TOPIC_AUTH
            } else {
                match self.t.broker.topic(&topic_name) {
                    None => E_UNKNOWN_TOPIC,
                    Some(t) => {
                        let sub = t.subscription(&name).filter(|s| s.config.mode == SubMode::Ordered);
                        let whole = (0..t.partition_count() as i32)
                            .filter(|p| sub.as_ref().is_some_and(|s| s.committed(*p as u32).is_some()))
                            .all(|p| parts.contains(&p));
                        match sub {
                            // Nothing to forget is what was asked for.
                            None => E_NONE,
                            Some(s) if s.member_count() > 0 => E_NON_EMPTY_GROUP,
                            Some(_) if !whole => E_INVALID_REQUEST,
                            Some(_) => match self.t.broker.delete_subscription(&t, &name, true) {
                                Ok(_) => E_NONE,
                                Err(e) => code_of(&e),
                            },
                        }
                    }
                }
            };
            w.str(&topic_name);
            w.array(parts.len());
            for p in parts {
                w.i32(p);
                w.i16(code);
            }
        }
        Ok(Reply::Send)
    }

    // -----------------------------------------------------------------------
    // SASL
    // -----------------------------------------------------------------------

    fn sasl_handshake(&mut self, v: i16, mut r: In<'_>, out: &mut Vec<u8>) -> codec::R<Reply> {
        let mechanism = r.str()?;
        let ok = mechanism.eq_ignore_ascii_case("PLAIN");
        self.mechanism_ok = ok;
        let mut w = Out(out);
        w.i16(if ok { E_NONE } else { E_UNSUPPORTED_SASL });
        w.array(1);
        w.str("PLAIN");
        if ok && v == 0 {
            self.raw_sasl = true;
        }
        Ok(Reply::Send)
    }

    async fn sasl_authenticate(&mut self, _v: i16, mut r: In<'_>, out: &mut Vec<u8>) -> codec::R<Reply> {
        let token = r.nbytes()?.unwrap_or(&[]).to_vec();
        let (code, message, close) = if !self.mechanism_ok {
            (E_ILLEGAL_SASL_STATE, Some("SaslHandshake first".to_string()), true)
        } else {
            match self.sasl_plain(&token).await {
                Ok(()) => (E_NONE, None, false),
                Err(m) => (E_SASL_FAILED, Some(m), true),
            }
        };
        let mut w = Out(out);
        w.i16(code);
        w.nstr(message.as_deref());
        w.bytes(&[]);
        if _v >= 1 {
            w.i64(0); // session lifetime: none
        }
        Ok(if close { Reply::Close } else { Reply::Send })
    }

    /// `authzid \0 user \0 password`, checked against the database's roles.
    async fn sasl_plain(&mut self, token: &[u8]) -> Result<(), String> {
        let mut parts = token.split(|b| *b == 0);
        let _authz = parts.next();
        let (Some(user), Some(pass)) = (parts.next(), parts.next()) else {
            return Err("malformed PLAIN token".into());
        };
        let user = std::str::from_utf8(user).map_err(|_| "user name is not UTF-8")?.to_string();
        let pass = std::str::from_utf8(pass).map_err(|_| "password is not UTF-8")?.to_string();
        match listen::login(&self.shared.served, &self.shared.main, &user, &pass, "kafka", None).await {
            Ok(login) => {
                if !rclite::Arc::ptr_eq(&login.database, &self.t.database) {
                    let database = login.database.clone();
                    let t = self.shared.tenants.get_or_make(
                        &database.name,
                        |t| rclite::Arc::ptr_eq(&t.database, &database),
                        || -> Result<Tenant, BrokerError> {
                            Ok(Tenant { broker: database.broker.get()?, database: database.clone(), groups: Groups::default() })
                        },
                    );
                    match t {
                        Ok(t) => self.t = t,
                        Err(e) => {
                            log::warn!("kafka: could not open {}'s broker: {e}", database.name);
                            return Err("authentication failed".into());
                        }
                    }
                }
                self._session = login.session;
                self.authed = true;
                self.access = Access::new(&login.role, login.superuser);
                Ok(())
            }
            Err(listen::LoginError::Denied) => Err("authentication failed".into()),
            Err(listen::LoginError::NotAdmitted(e)) => Err(e),
        }
    }
}

enum Reply {
    Send,
    Silent,
    Close,
}

/// A Kafka topic config, where the broker has a matching setting. One it
/// cannot keep is refused (`INVALID_CONFIG`): a topic made with a setting
/// that is dropped without a word loses data later, as a `compact` topic did
/// when its records were deleted by age.
fn apply_config(c: &mut TopicConfig, key: &str, value: Option<&str>) -> Result<(), String> {
    let Some(v) = value.map(str::trim) else {
        return Err(format!("null value for topic config {key}"));
    };
    let bad = || format!("invalid value {v} for configuration {key}");
    let num = |least: i64| v.parse::<i64>().ok().filter(|n| *n >= least).ok_or_else(bad);
    let one_of = |values: &[&str]| if values.contains(&v) { Ok(()) } else { Err(bad()) };
    let fixed = |only: &str| {
        if v.eq_ignore_ascii_case(only) { Ok(()) } else { Err(format!("{key}={v} is not supported here, only {only}")) }
    };
    match key {
        "retention.ms" => c.retention_ms = num(-1)?,
        "retention.bytes" => c.retention_bytes = num(-1)?,
        "segment.bytes" => c.segment_bytes = num(14)?.max(1 << 20) as u64,
        "max.message.bytes" => {
            let n = num(0)?;
            let most = rasterizeddb_mq::batch::MAX_BATCH as i64;
            if n > most {
                return Err(format!("{key}={v} is more than the largest batch, {most} bytes"));
            }
            c.max_batch_bytes = n.max(1024) as u32;
        }
        // Not Kafka's own: how the topic is synced (sync, async, memory).
        "rasterizeddb.durability" => c.durability = Durability::parse(v).ok_or_else(bad)?,
        // Settings with one behaviour here: that one is taken.
        "cleanup.policy" => fixed("delete")?,
        "message.timestamp.type" => fixed("CreateTime")?,
        "min.insync.replicas" => fixed("1")?,
        "remote.storage.enable" => fixed("false")?,
        // Settings that change no record a consumer reads: how a segment is
        // rolled, indexed, flushed and stored, and what only a compacted
        // topic uses. Checked, and then not needed.
        "compression.type" => one_of(&["producer", "uncompressed", "gzip", "snappy", "lz4", "zstd"])?,
        "preallocate" | "unclean.leader.election.enable" | "message.downconversion.enable" => one_of(&["true", "false"])?,
        "min.cleanable.dirty.ratio" => {
            v.parse::<f64>().ok().filter(|r| (0.0..=1.0).contains(r)).ok_or_else(bad)?;
        }
        "segment.ms"
        | "segment.jitter.ms"
        | "segment.index.bytes"
        | "index.interval.bytes"
        | "flush.messages"
        | "flush.ms"
        | "file.delete.delay.ms"
        | "delete.retention.ms"
        | "min.compaction.lag.ms"
        | "max.compaction.lag.ms" => {
            num(0)?;
        }
        _ => return Err(format!("unknown or unsupported topic config {key}")),
    }
    Ok(())
}
